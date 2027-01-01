package datagateway

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log"
	"sync"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/datuplet/datuplet/pkg/datagateway/format"
	pb "github.com/datuplet/datuplet/pkg/datagateway/proto/v2"
	"github.com/datuplet/datuplet/pkg/datagateway/schema"
	"github.com/datuplet/datuplet/pkg/pipeline/iospec"
)

// defaultReadChunkBytes is the chunk boundary (uncompressed Arrow bytes) when
// the config sets no chunk_size.
const defaultReadChunkBytes = 32 << 20

var errReaderClosed = errors.New("reader is closed")

// readerState is one open table reader: the parts of a plane TableReader
// served chunk by chunk over HTTP GET /data/read/{id} and gRPC ReadChunk. A
// raw part is exactly one chunk; a decoded (Records) part is cut into chunks
// of about chunk_size uncompressed bytes. A chunk never spans two parts.
type readerState struct {
	inputName string
	increment bool // the input is in read.mode new, so Commit checks acked
	reader    TableReader
	schema    *arrow.Schema // the table's current schema
	wire      *arrow.Schema // SDK wire schema (FORMAT_ARROW_IPC only)
	format    format.DataFormat
	adapter   format.FormatAdapter // CSV/JSON/JSONL only
	stats     *readStats           // one summary log line per read

	// ctx is the reader's lifetime, owned by the server and cancelled only
	// by close: NextPart, Next and raw Open always run on it, never on an
	// RPC or HTTP request ctx.
	ctx    context.Context
	cancel context.CancelFunc

	// serving, held by lockServe, serializes whole chunk deliveries (including
	// streaming a raw body after nextChunk returned), so chunks reach the client
	// in order. close does not take it. An acknowledgement does, so it waits for
	// the delivery in progress. It is taken before ServerV2.mu, and that before
	// mu. A client that stops receiving holds it until its connection is closed.
	serving chan struct{}
	waiting func() // tests: called before lockServe waits

	// acked is set, under ServerV2.mu, when the component said that it processed
	// every row the reader has. That a chunk was sent does not say that it was
	// received.
	acked bool

	// mu guards the fields below.
	mu      sync.Mutex
	started bool // the first lookahead ran
	// Lookahead (what follows the chunk served last), filled by lookahead:
	// at most one of pending (the next batch of cur), nextRaw (the next
	// part, raw) and pendingErr (a NextPart/Next failure; the next chunk
	// returns it) is set; partsEOF means the plane has no more parts.
	cur        RecordStream
	pending    arrow.RecordBatch
	nextRaw    *RawFile
	pendingErr error
	partsEOF   bool
	// err is the reader's first failure (a Next while filling a chunk, a raw
	// open or stream, an encode, or pendingErr once returned); every later
	// chunk returns it, so a retried read never skips the failed chunk's rows.
	err       error
	done      bool // the last chunk was produced
	delivered bool // and sent whole, without an error
	closed    bool

	closeOnce sync.Once
}

// readChunk is one chunk: encoded bytes, or a raw Parquet file body.
type readChunk struct {
	data    []byte
	raw     io.ReadCloser // raw part body; the receiver closes it
	rawSize int64         // raw body length in bytes
	rows    int64
	last    bool
}

func (s *ServerV2) OpenReader(ctx context.Context, req *pb.OpenReaderRequest) (*pb.OpenReaderResponse, error) {
	if req.Table == "" {
		return nil, status.Error(codes.InvalidArgument, "table is required for reads")
	}
	in, bucket, table, err := iospec.ResolveInput(s.config.Inputs, req.Bucket, req.Table)
	if err != nil {
		return nil, resolveStatus(err)
	}

	outputFormat := protoToDataFormat(req.OutputFormat)
	if outputFormat == format.FormatUnknown {
		outputFormat = format.FormatCSV
	}
	var adapter format.FormatAdapter
	switch outputFormat {
	case format.FormatArrowIPC, format.FormatParquet:
	default:
		if adapter, err = s.registry.Get(outputFormat); err != nil {
			return nil, fmt.Errorf("unsupported output format: %s", outputFormat)
		}
	}

	window, err := readWindow(in, s.config.RunTime)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}

	if s.isCancelled() {
		return nil, errRunCancelled
	}
	spec := ReaderSpec{
		Namespace:  bucket,
		Table:      table,
		RawParquet: outputFormat == format.FormatParquet,
		Window:     window,
	}
	var tr TableReader
	var inc *increment
	var plan *incrementPlan
	if s.readsIncrement(bucket, table) {
		tr, inc, plan, err = s.openPinned(ctx, in, spec)
	} else {
		tr, err = s.plane.OpenTableReader(ctx, spec)
	}
	if status.Code(err) == codes.FailedPrecondition {
		return nil, err
	}
	if errors.Is(err, ErrInvalidWindow) {
		return nil, status.Errorf(codes.InvalidArgument, "table %s.%s: %v", bucket, table, err)
	}
	if err != nil {
		return nil, fmt.Errorf("failed to open reader for %s.%s: %w", bucket, table, err)
	}
	sch := tr.Schema()
	if window != nil {
		log.Printf("Reading %s.%s where %s", bucket, table, windowCondition(window, sch))
	}
	protoSchema := arrowSchemaToProto(sch)

	var wire *arrow.Schema
	if outputFormat == format.FormatArrowIPC {
		wire, err = sdkWireSchema(protoSchema)
		if err == nil {
			err = checkWireCasts(sch, wire)
		}
		if err != nil {
			if cerr := tr.Close(); cerr != nil {
				log.Printf("Warning: close reader %s.%s: %v", bucket, table, cerr)
			}
			return nil, status.Errorf(codes.InvalidArgument, "table %s.%s cannot be read as Arrow IPC: %v", bucket, table, err)
		}
	}

	rctx, cancel := context.WithCancel(context.Background())
	rs := &readerState{
		inputName: bucket + "." + table,
		increment: inc != nil,
		reader:    tr,
		schema:    sch,
		wire:      wire,
		format:    outputFormat,
		adapter:   adapter,
		stats:     newReadStats(bucket, table, outputFormat.String()),
		ctx:       rctx,
		cancel:    cancel,
		serving:   make(chan struct{}, 1),
	}

	// Publish under s.mu, the lock the cancel watcher sets s.cancelled and
	// snapshots open readers under: either the watcher sees this reader and
	// closes it, or this sees the cancel and closes it here. Commit checks the
	// readers of increments under it too, so none is added after that.
	s.mu.Lock()
	if s.cancelled {
		s.mu.Unlock()
		rs.close()
		return nil, errRunCancelled
	}
	if inc != nil {
		if err := s.readRefusal(rs.inputName); err != nil {
			s.mu.Unlock()
			rs.close()
			return nil, err
		}
	}
	readerID := newReaderID()
	s.readers[readerID] = rs
	if inc != nil {
		inc.readers = append(inc.readers, rs)
	}
	s.mu.Unlock()

	resp := &pb.OpenReaderResponse{
		ReaderId:     readerID,
		Schema:       protoSchema,
		HttpEndpoint: s.getHTTPEndpoint(fmt.Sprintf("/data/read/%s", readerID)),
		Bucket:       bucket,
		Table:        table,
	}
	if inc != nil {
		resp.Range = &pb.SnapshotRange{FromSnapshotId: inc.from, ToSnapshotId: inc.pin.SnapshotID()}
		resp.FullRefresh = plan.refresh
	}
	return resp, nil
}

// newReaderID returns a random id: one that a client got from another gateway,
// or guessed, names no reader of this one.
func newReaderID() string {
	var id [16]byte
	_, _ = rand.Read(id[:]) // never fails
	return hex.EncodeToString(id[:])
}

// readRefusal returns why the session takes no more reader of an increment and
// no acknowledgement, nil while it is open: Commit has checked them. The caller
// holds s.mu.
func (s *ServerV2) readRefusal(input string) error {
	if s.session == sessionOpen {
		return nil
	}
	return status.Errorf(codes.FailedPrecondition, "Commit was already called; read %s to the end before it", input)
}

// readWindow returns the window of an input entry, or nil if it reads every
// row. The cutoff depends only on the run's trigger time, so every stage and
// every retry of a run reads the same window.
func readWindow(in *iospec.Input, runTime time.Time) (*ReadWindow, error) {
	if in.ReadMode() != iospec.ReadModeWindow {
		return nil, nil
	}
	if runTime.IsZero() {
		return nil, errors.New("read.mode window needs the run's trigger time (run_time_ms), which the gateway config does not have")
	}
	from, err := in.Read.Cutoff(runTime)
	if err != nil {
		return nil, err
	}
	return &ReadWindow{Column: in.Read.Column, From: from}, nil
}

// windowCondition renders w as it is compared with its column of sch: a day
// for a date column.
func windowCondition(w *ReadWindow, sch *arrow.Schema) string {
	layout := time.RFC3339Nano
	if f, ok := sch.FieldsByName(w.Column); ok && f[0].Type.ID() == arrow.DATE32 {
		layout = time.DateOnly
	}
	return w.Column + " >= " + w.From.UTC().Format(layout)
}

// arrowSchemaToProto describes a plane reader's schema; a column whose Arrow
// type has no gateway type, or is a variant (the frozen SDK has no variant
// type), is reported as string. FieldId and Nullable are
// not catalog-sourced on this path: FieldId is 0 (unknown; the Iceberg field
// ids are not read) and Nullable is the plane's Arrow flag, not the Iceberg
// required flag.
func arrowSchemaToProto(sch *arrow.Schema) *pb.Schema {
	out := &pb.Schema{Columns: make([]*pb.ColumnDef, sch.NumFields())}
	for i, f := range sch.Fields() {
		dt, err := schema.FromArrowType(f.Type)
		if err != nil {
			dt = schema.TypeString
		}
		if dt == schema.TypeVariant {
			dt = schema.TypeString
		}
		out.Columns[i] = &pb.ColumnDef{Name: f.Name, Type: dt.String(), Nullable: f.Nullable}
	}
	return out
}

// readChunkSize is the chunk boundary in uncompressed Arrow bytes.
func (s *ServerV2) readChunkSize() int64 {
	if s.config.ChunkSize > 0 {
		return s.config.ChunkSize
	}
	return defaultReadChunkBytes
}

// lockServe takes rs.serving. It waits for the delivery in progress, but not
// longer than ctx or the reader lasts.
func (rs *readerState) lockServe(ctx context.Context) error {
	select {
	case rs.serving <- struct{}{}:
		return nil
	default:
	}
	if rs.waiting != nil {
		rs.waiting()
	}
	select {
	case rs.serving <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-rs.ctx.Done():
		return errReaderClosed
	}
}

func (rs *readerState) unlockServe() { <-rs.serving }

// nextChunk produces the next chunk. A raw part is one chunk whose body is
// opened here (the receiver streams and closes it); a decoded part yields
// batches until the chunk holds at least limit uncompressed bytes or the
// part ends. The lookahead after each chunk decides whether it was the last;
// an empty table is one last chunk with zero rows. nil (no error) means the
// last chunk was already served.
func (rs *readerState) nextChunk(limit int64, mem memory.Allocator) (*readChunk, error) {
	rs.mu.Lock()
	defer rs.mu.Unlock()
	if rs.closed {
		return nil, errReaderClosed
	}
	if rs.err != nil {
		return nil, rs.err
	}
	if rs.done {
		return nil, nil
	}
	if !rs.started {
		rs.started = true
		rs.lookahead()
	}

	switch {
	case rs.nextRaw != nil:
		return rs.rawChunk()
	case rs.pending != nil:
		return rs.recordsChunk(limit, mem)
	case rs.pendingErr != nil:
		return nil, rs.fail(rs.pendingErr)
	default: // no parts at all: an empty table
		data, err := encodeChunk(rs.format, rs.adapter, rs.schema, rs.wire, nil, mem)
		if err != nil {
			return nil, rs.fail(fmt.Errorf("serialize %s chunk: %w", rs.format, err))
		}
		rs.done = true
		rs.stats.addChunk(int64(len(data)), 0)
		return &readChunk{data: data, last: true}, nil
	}
}

// rawChunk opens the raw part in nextRaw as one chunk; the caller holds rs.mu.
func (rs *readerState) rawChunk() (*readChunk, error) {
	rf := rs.nextRaw
	rs.nextRaw = nil
	if rs.format != format.FormatParquet {
		return nil, rs.fail(fmt.Errorf("data plane returned a raw part for a %s read", rs.format))
	}
	body, err := rf.Open(rs.ctx)
	if err != nil {
		return nil, rs.fail(fmt.Errorf("open data file %s: %w", rf.Path, err))
	}
	rs.lookahead()
	last := rs.exhausted()
	rs.done = last
	rs.stats.rawFiles++
	rs.stats.addChunk(rf.Size, rf.Rows)
	return &readChunk{raw: body, rawSize: rf.Size, rows: rf.Rows, last: last}, nil
}

// recordsChunk encodes pending plus the following batches of cur, up to
// limit bytes or the end of the part; the caller holds rs.mu.
func (rs *readerState) recordsChunk(limit int64, mem memory.Allocator) (*readChunk, error) {
	var batches []arrow.RecordBatch
	defer func() {
		for _, b := range batches {
			b.Release()
		}
	}()
	var size, rows int64
	add := func(b arrow.RecordBatch) {
		batches = append(batches, b)
		size += batchBytes(b)
		rows += b.NumRows()
	}
	add(rs.pending)
	rs.pending = nil
	for size < limit && rs.cur != nil {
		b, err := rs.cur.Next(rs.ctx)
		switch {
		case errors.Is(err, io.EOF):
			rs.closeCur()
		case err != nil:
			return nil, rs.fail(err)
		default:
			add(b)
		}
	}
	rs.lookahead()

	data, err := encodeChunk(rs.format, rs.adapter, rs.schema, rs.wire, batches, mem)
	if err != nil {
		return nil, rs.fail(fmt.Errorf("serialize %s chunk: %w", rs.format, err))
	}
	last := rs.exhausted()
	rs.done = last
	rs.stats.addChunk(int64(len(data)), rows)
	return &readChunk{data: data, rows: rows, last: last}, nil
}

// lookahead finds what follows the current position: the next batch of the
// current part, else the next part (a decoded part is peeked to its first
// batch, so an empty decoded part is skipped). A failure is kept in
// pendingErr for the next chunk; the caller holds rs.mu.
func (rs *readerState) lookahead() {
	for {
		if rs.cur != nil {
			b, err := rs.cur.Next(rs.ctx)
			switch {
			case errors.Is(err, io.EOF):
				rs.closeCur()
				continue
			case err != nil:
				rs.pendingErr = err
			default:
				rs.pending = b
			}
			return
		}
		if rs.partsEOF {
			return
		}
		part, err := rs.reader.NextPart(rs.ctx)
		switch {
		case errors.Is(err, io.EOF):
			rs.partsEOF = true
			return
		case err != nil:
			rs.pendingErr = err
			return
		case part.Raw != nil:
			rs.nextRaw = part.Raw
			return
		case part.Records != nil:
			rs.cur = part.Records
			if part.Started != nil {
				rs.stats.decodedStarts = append(rs.stats.decodedStarts, part.Started)
			}
		default:
			rs.pendingErr = errors.New("data plane returned an empty read part")
			return
		}
	}
}

// exhausted reports that nothing follows the chunk just produced; the caller
// holds rs.mu.
func (rs *readerState) exhausted() bool {
	return rs.partsEOF && rs.cur == nil && rs.pending == nil && rs.nextRaw == nil && rs.pendingErr == nil
}

// closeCur closes the current decoded part; the caller holds rs.mu.
func (rs *readerState) closeCur() {
	if rs.cur == nil {
		return
	}
	if err := rs.cur.Close(); err != nil {
		log.Printf("Warning: close read part of %s: %v", rs.inputName, err)
	}
	rs.cur = nil
}

// fail records err as the reader's sticky failure and drops the lookahead;
// the caller holds rs.mu.
func (rs *readerState) fail(err error) error {
	rs.err, rs.delivered = err, false
	rs.stats.finishLocked(rs.failOutcome())
	if rs.pending != nil {
		rs.pending.Release()
		rs.pending = nil
	}
	rs.nextRaw = nil
	rs.closeCur()
	return err
}

// failOutcome is the summary outcome for a sticky failure: a failure caused by
// the reader's own cancellation is "cancelled"; the caller holds rs.mu.
func (rs *readerState) failOutcome() string {
	if rs.ctx.Err() != nil {
		return "cancelled"
	}
	return "error"
}

// finishOK ends the read after the last chunk was delivered whole. The caller
// holds rs.serving.
func (rs *readerState) finishOK() {
	rs.mu.Lock()
	defer rs.mu.Unlock()
	rs.delivered = rs.err == nil
	rs.stats.finishLocked("ok")
}

// acknowledge records that the component processed the whole read, in which it
// counted rows rows. The caller holds rs.serving and ServerV2.mu. The error does
// not tell the right count, which would only help to send it without the rows.
func (rs *readerState) acknowledge(rows int64) error {
	rs.mu.Lock()
	defer rs.mu.Unlock()
	switch {
	case rs.err != nil:
		return fmt.Errorf("the read of %s failed: %w", rs.inputName, rs.err)
	case !rs.delivered:
		return fmt.Errorf("%s was not read to the end", rs.inputName)
	case rows != rs.stats.rows:
		return fmt.Errorf("the component received %d rows of %s, which is not what was sent", rows, rs.inputName)
	}
	rs.acked = true
	return nil
}

// failServed records a failure met while delivering an already produced
// chunk (a raw body that could not be streamed whole).
func (rs *readerState) failServed(err error) {
	rs.mu.Lock()
	defer rs.mu.Unlock()
	if rs.err == nil && !rs.closed {
		rs.fail(err)
	}
}

// readRawFull reads a raw chunk body whole (gRPC carries a chunk in one
// message) and closes it; a failure is the reader's sticky failure.
func (rs *readerState) readRawFull(c *readChunk) ([]byte, error) {
	defer c.raw.Close()
	data, err := io.ReadAll(io.LimitReader(c.raw, c.rawSize+1))
	if err == nil && int64(len(data)) != c.rawSize {
		err = fmt.Errorf("data file is %d bytes, manifest says %d", len(data), c.rawSize)
	}
	if err != nil {
		err = fmt.Errorf("read data file: %w", err)
		rs.failServed(err)
		return nil, err
	}
	return data, nil
}

// close ends the reader: it cancels the lifetime ctx (interrupting a running
// NextPart, Next or raw read), drops the lookahead and closes the plane
// reader, which closes its open part streams and raw bodies. Idempotent.
func (rs *readerState) close() {
	rs.closeOnce.Do(func() {
		rs.cancel()
		rs.mu.Lock()
		rs.closed = true
		rs.stats.finishLocked("cancelled")
		if rs.pending != nil {
			rs.pending.Release()
			rs.pending = nil
		}
		rs.nextRaw = nil
		rs.cur = nil // closed by the reader's Close
		rs.mu.Unlock()
		if err := rs.reader.Close(); err != nil {
			log.Printf("Warning: close reader %s: %v", rs.inputName, err)
		}
	})
}

func (s *ServerV2) lookupReader(id string) (*readerState, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	rs, ok := s.readers[id]
	return rs, ok
}

func (s *ServerV2) ReadChunk(req *pb.ReadChunkRequest, stream pb.DataGateway_ReadChunkServer) error {
	rs, ok := s.lookupReader(req.ReaderId)
	if !ok {
		return fmt.Errorf("unknown reader: %s", req.ReaderId)
	}
	for {
		last, err := s.sendNextChunk(rs, stream)
		if err != nil || last {
			return err
		}
	}
}

// sendNextChunk sends one chunk over gRPC; last is true when there is
// nothing more to send.
func (s *ServerV2) sendNextChunk(rs *readerState, stream pb.DataGateway_ReadChunkServer) (bool, error) {
	if err := rs.lockServe(stream.Context()); err != nil {
		return true, fmt.Errorf("read error: %w", err)
	}
	defer rs.unlockServe()
	chunk, err := rs.nextChunk(s.readChunkSize(), s.allocator)
	if err != nil {
		return true, fmt.Errorf("read error: %w", err)
	}
	if chunk == nil {
		return true, nil
	}
	data := chunk.data
	if chunk.raw != nil {
		if data, err = rs.readRawFull(chunk); err != nil {
			return true, fmt.Errorf("read error: %w", err)
		}
	}
	if err := stream.Send(&pb.DataChunk{
		Data:        data,
		Format:      dataFormatToProto(rs.format),
		RowsInChunk: chunk.rows,
		IsLast:      chunk.last,
	}); err != nil {
		err = fmt.Errorf("send chunk: %w", err)
		rs.failServed(err)
		return true, err
	}
	if chunk.last {
		rs.finishOK()
	}
	return chunk.last, nil
}

// AckReader records that the component processed everything a reader has. It
// waits for a chunk that is being delivered: the client may have all of it
// before the gateway knows. The wait ends with the call or the reader, and then
// nothing is recorded. For an input in read.mode new it is admitted only until
// Commit, like a write call.
func (s *ServerV2) AckReader(ctx context.Context, req *pb.AckReaderRequest) (*pb.AckReaderResponse, error) {
	rs, ok := s.lookupReader(req.ReaderId)
	if !ok {
		return nil, status.Errorf(codes.NotFound, "unknown reader: %s", req.ReaderId)
	}
	switch err := rs.lockServe(ctx); {
	case err == nil:
		defer rs.unlockServe()
	case !errors.Is(err, errReaderClosed): // that is told below
		return nil, status.FromContextError(err).Err()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, status.FromContextError(err).Err()
	}
	if s.cancelled {
		return nil, status.Error(codes.Canceled, errRunCancelled.Error())
	}
	if s.readers[req.ReaderId] != rs || rs.ctx.Err() != nil {
		return nil, status.Errorf(codes.NotFound, "reader %s was closed", req.ReaderId)
	}
	if rs.increment {
		if err := s.readRefusal(rs.inputName); err != nil {
			return nil, err
		}
	}
	if err := rs.acknowledge(req.Rows); err != nil {
		return nil, status.Error(codes.FailedPrecondition, err.Error())
	}
	return &pb.AckReaderResponse{}, nil
}

func (s *ServerV2) CloseReader(ctx context.Context, req *pb.CloseReaderRequest) (*pb.CloseReaderResponse, error) {
	s.mu.Lock()
	rs, ok := s.readers[req.ReaderId]
	if ok {
		delete(s.readers, req.ReaderId)
	}
	s.mu.Unlock()

	if ok {
		rs.close()
	}
	return &pb.CloseReaderResponse{}, nil
}
