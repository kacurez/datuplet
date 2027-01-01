package datagateway

import (
	"bufio"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/iceberg-go"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/datuplet/datuplet/pkg/datagateway/format"
	pb "github.com/datuplet/datuplet/pkg/datagateway/proto/v2"
	"github.com/datuplet/datuplet/pkg/datagateway/schema"
)

// httpWriteResponse is the JSON body returned by the HTTP write endpoint.
type httpWriteResponse struct {
	RowsAccepted    int64      `json:"rows_accepted"`
	BufferSizeBytes int64      `json:"buffer_size_bytes"`
	InferredSchema  *pb.Schema `json:"inferred_schema,omitempty"`
	LimitReached    bool       `json:"limit_reached,omitempty"`
}

// httpErrorResponse is the JSON error envelope returned by the HTTP data plane.
type httpErrorResponse struct {
	Error string `json:"error"`
	Code  string `json:"code,omitempty"`
}

func (s *ServerV2) handleWrite(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		s.httpError(w, http.StatusMethodNotAllowed, "method not allowed", "METHOD_NOT_ALLOWED")
		return
	}

	// Extract writerID from path: /data/write/{writerID}
	path := strings.TrimPrefix(r.URL.Path, "/data/write/")
	writerID := strings.TrimSuffix(path, "/")
	if writerID == "" {
		s.httpError(w, http.StatusBadRequest, "missing writer ID", "MISSING_WRITER_ID")
		return
	}

	// Process the chunk. Pass the request's context through so a
	// cancellation at the HTTP layer short-circuits the deferred
	// lakekeeper round-trip.
	//
	body := &bodyReader{r: r.Body}
	resp, err := s.writeChunk(r.Context(), writerID, func(ctx context.Context, ws *writerState) (*pb.WriteChunkResponse, error) {
		defer interruptBody(ctx, w, r)()
		resp, err := s.processBody(ctx, ws, body)
		if body.err != nil { // what the parser made of the cut-off body does not matter
			return nil, fmt.Errorf("failed to read body: %w", cmp.Or(context.Cause(ctx), body.err))
		}
		return resp, err
	})
	if body.err != nil {
		s.httpError(w, http.StatusBadRequest, err.Error(), "READ_ERROR")
		return
	}
	if err != nil {
		if errors.Is(err, errUnknownWriter) {
			s.httpError(w, http.StatusNotFound, err.Error(), "WRITER_NOT_FOUND")
			return
		}
		if isInvalidArgument(err) {
			s.httpError(w, http.StatusBadRequest, err.Error(), "INVALID_ARGUMENT")
			return
		}
		if status.Code(err) == codes.FailedPrecondition {
			s.httpError(w, http.StatusBadRequest, err.Error(), "FAILED_PRECONDITION")
			return
		}
		s.httpError(w, http.StatusInternalServerError, err.Error(), "PROCESS_ERROR")
		return
	}

	// Return JSON response
	w.Header().Set("Content-Type", "application/json")
	if resp.LimitReached {
		w.Header().Set("X-Datuplet-Limit-Reached", "true")
	}
	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(httpWriteResponse{
		LimitReached:    resp.LimitReached,
		RowsAccepted:    resp.RowsAccepted,
		BufferSizeBytes: resp.BufferSizeBytes,
		InferredSchema:  resp.InferredSchema,
	})
}

// processWriteChunk processes a data chunk (shared between gRPC and HTTP).
//
// `ctx` carries the originating request's deadline / cancellation. It bounds
// the deferred lakekeeper.LoadOrCreateForWrite call and the blocking of the
// plane writer's Write, never the writer itself.
func (s *ServerV2) processWriteChunk(ctx context.Context, ws *writerState, data []byte) (*pb.WriteChunkResponse, error) {
	// Per-chunk debug log: the SINGLE most useful signal for diagnosing
	// whether SDK batching is in effect. Batched calls deliver ~1 MiB;
	// row-at-a-time calls deliver tens of bytes. Gated by DATUPLET_GATEWAY_DEBUG.
	Debugf("processWriteChunk: writer=%s bytes=%d format=%s", ws.writerID, len(data), ws.inputFormat)

	in, done, err := s.chunkSchema(ctx, ws)
	if err != nil {
		return nil, err
	}
	defer done()
	record, inferredSchema, err := parseChunk(ws, data, in)
	if err != nil {
		return nil, invalidInput{fmt.Errorf("failed to parse input: %w", err)}
	}
	defer record.Release()

	return s.processParsedRecord(ctx, ws, record, inferredSchema)
}

// bodyReader keeps the error that ended r before its end.
type bodyReader struct {
	r   io.Reader
	err error
}

func (b *bodyReader) Read(p []byte) (int, error) {
	n, err := b.r.Read(p)
	if err != nil && err != io.EOF {
		b.err = err
	}
	return n, err
}

// interruptBody makes a blocked read of r's body return when ctx ends. The
// caller calls stop before it answers the request.
func interruptBody(ctx context.Context, w http.ResponseWriter, r *http.Request) (stop func()) {
	done := make(chan struct{})
	notCalled := context.AfterFunc(ctx, func() {
		defer close(done)
		// Body.Close would wait for the read, an expired deadline ends it.
		if err := http.NewResponseController(w).SetReadDeadline(time.Now()); err != nil {
			r.Body.Close()
		}
	})
	return func() {
		if !notCalled() {
			<-done
			w.Header().Set("Connection", "close")
		}
	}
}

// knownSchema returns the schema ws's chunks are parsed with, nil while none
// was supplied or inferred.
func (s *ServerV2) knownSchema(ws *writerState) *schema.Schema {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return cmp.Or(ws.parseSchema, ws.schema)
}

// chunkSchema returns the schema ws's next chunk is parsed with, nil to infer
// it. The caller calls done when the chunk is processed: until then a chunk
// whose schema is inferred keeps the writer's other chunks waiting, each at
// most until its ctx ends. Inferred in parallel, their schemas could differ.
func (s *ServerV2) chunkSchema(ctx context.Context, ws *writerState) (in *schema.Schema, done func(), err error) {
	if in = s.knownSchema(ws); in != nil {
		return in, func() {}, nil
	}
	select {
	case ws.inferring <- struct{}{}:
	case <-ctx.Done():
		return nil, nil, context.Cause(ctx)
	}
	done = func() { <-ws.inferring }
	if in = s.knownSchema(ws); in != nil {
		done()
		return in, func() {}, nil
	}
	return nil, done, nil
}

// parseChunk parses data with the input schema in. A first chunk of a text
// format whose inferred schema does not type a variant, date or timestamp
// column as the writer needs it is parsed again with it, so JSON keeps its
// JSON-native values (spec C4) and dates are parsed strictly.
func parseChunk(ws *writerState, data []byte, in *schema.Schema) (arrow.Record, *schema.Schema, error) {
	record, inferred, err := ws.adapter.Parse(data, in)
	if err != nil || in != nil || inferred == nil || !isTextFormat(ws.inputFormat) {
		return record, inferred, err
	}
	over, changed, err := overlayColumns(inferred, ws.variantCols, ws.parseCols)
	if err != nil || !changed {
		if err != nil {
			record.Release()
			return nil, nil, err
		}
		return record, inferred, nil
	}
	record.Release()
	return ws.adapter.Parse(data, over)
}

// unparsedHead is how much of its body a chunk reads before it waits for the
// writer's schema: enough for a small chunk to be complete, and so to give the
// schema itself and to notice a client that goes away.
const unparsedHead = 64 << 10

// processBody processes a chunk off the HTTP request body. Formats that can be
// parsed from a stream are, without a copy of the whole chunk: Arrow IPC, and
// JSONL once the schema is known. The others are buffered.
//
// Until the schema is known a writer buffers the body of one chunk at a time.
// Those that arrive meanwhile hold unparsedHead bytes, and the rest stays unread
// until some chunk gave the schema or it is their turn to.
func (s *ServerV2) processBody(ctx context.Context, ws *writerState, body io.Reader) (*pb.WriteChunkResponse, error) {
	in := s.knownSchema(ws)
	if in == nil && ws.inputFormat != format.FormatArrowIPC {
		buf := bufio.NewReaderSize(body, unparsedHead)
		head, err := buf.Peek(unparsedHead)
		if err == io.EOF {
			return s.processWriteChunk(ctx, ws, head)
		}
		if err != nil {
			return nil, err
		}
		select {
		case <-ws.opened:
		case ws.reading <- struct{}{}:
			defer func() { <-ws.reading }()
		case <-ctx.Done():
			return nil, context.Cause(ctx)
		}
		in, body = s.knownSchema(ws), buf
	}
	sa, ok := ws.adapter.(format.StreamingAdapter)
	if ok && (in != nil || ws.inputFormat == format.FormatArrowIPC) {
		return s.processStream(ctx, ws, body, sa, in)
	}
	data, err := io.ReadAll(body)
	if err != nil {
		return nil, err
	}
	return s.processWriteChunk(ctx, ws, data)
}

// processStream is the streaming sibling of processWriteChunk. A chunk decoded
// without the writer's schema, because it was not known yet, has its own; if
// another chunk gave the writer's meanwhile, it is matched to that afterwards.
func (s *ServerV2) processStream(ctx context.Context, ws *writerState, r io.Reader, sa format.StreamingAdapter, in *schema.Schema) (*pb.WriteChunkResponse, error) {
	Debugf("processStream: writer=%s format=%s", ws.writerID, ws.inputFormat)
	record, parsed, err := sa.ParseReader(r, in)
	if err != nil {
		return nil, invalidInput{fmt.Errorf("failed to parse input: %w", err)}
	}
	defer func() { record.Release() }()
	if in == nil {
		known, done, err := s.chunkSchema(ctx, ws)
		if err != nil {
			return nil, err
		}
		defer done()
		if known != nil {
			record.Retain() // MatchRecord consumes it
			matched, err := format.MatchRecord(record, known)
			if err != nil {
				return nil, invalidInput{fmt.Errorf("failed to parse input: %w", err)}
			}
			record.Release()
			record, parsed = matched, known
		}
	}
	return s.processParsedRecord(ctx, ws, record, parsed)
}

// processParsedRecord holds the post-parse write path shared by the
// buffered (processWriteChunk) and streaming (processStream)
// entry points: first-chunk setup (deferred create, plane writer open),
// normalizing the record to the destination schema (variant columns, spec
// C4; date and timestamp columns), today's record-type acceptance check and the
// plane Write. The first chunk's types are checked before any create or
// open, so a rejected first chunk fails with the "buffer error" class.
func (s *ServerV2) processParsedRecord(ctx context.Context, ws *writerState, record arrow.Record, inferredSchema *schema.Schema) (*pb.WriteChunkResponse, error) {
	outputRecord := record

	// Without rows a text format tells no types, so the chunk neither creates
	// the table nor fixes the writer's schema; the first one with rows does.
	if inferredSchema == nil {
		return &pb.WriteChunkResponse{}, nil
	}
	if record.NumRows() == 0 && isTextFormat(ws.inputFormat) && s.knownSchema(ws) == nil {
		return &pb.WriteChunkResponse{}, checkHeader(inferredSchema, ws.tableSchema)
	}

	// Preview row cap: decided before the writer opens, so a table that is
	// already full is never created by a later writer.
	allowed, limitReached := s.rowCap.take(ws.bucket, ws.table, outputRecord.NumRows())
	if allowed == 0 && outputRecord.NumRows() > 0 {
		return &pb.WriteChunkResponse{RowsAccepted: 0, LimitReached: true}, nil
	}
	if allowed < outputRecord.NumRows() {
		sliced := outputRecord.NewSlice(0, allowed)
		defer sliced.Release()
		outputRecord = sliced
	}

	tw, dest, responseSchema, err := s.ensureTableWriter(ctx, ws, inferredSchema, outputRecord.Schema())
	if err != nil {
		return nil, err
	}
	rec, err := normalizeRecord(outputRecord, dest, s.allocator)
	if err != nil {
		return nil, invalidInput{fmt.Errorf("write error: %w", err)}
	}
	defer rec.Release()
	if err := acceptRecordTypes(rec.Schema(), dest); err != nil {
		return nil, err
	}
	if err := tw.Write(ctx, rec); err != nil {
		return nil, fmt.Errorf("write error: %w", err)
	}

	return &pb.WriteChunkResponse{
		RowsAccepted:    rec.NumRows(),
		BufferSizeBytes: tw.QueuedBytes(),
		InferredSchema:  responseSchema,
		LimitReached:    limitReached,
	}, nil
}

// acceptFirstRecord checks the first chunk's schema recSchema,
// normalized, against the destination schema dest.
func acceptFirstRecord(recSchema *arrow.Schema, dest *schema.Schema) error {
	norm, err := normalizedSchema(recSchema, dest.ArrowSchema())
	if err != nil {
		return invalidInput{fmt.Errorf("buffer error: %w", err)}
	}
	return acceptRecordTypes(norm, dest.ArrowSchema())
}

// checkHeader checks the columns of a chunk or writer schema against those of
// the existing table (nil: not known). Only optional ones may be missing.
func checkHeader(chunk *schema.Schema, table *iceberg.Schema) error {
	if table == nil {
		return nil
	}
	var problems []string
	for _, c := range chunk.Columns() {
		if _, ok := tableColumn(table, c.Name); !ok {
			problems = append(problems, fmt.Sprintf("unknown: %q", c.Name))
		}
	}
	for _, f := range table.Fields() {
		if f.Required && chunk.ColumnIndex(f.Name) < 0 {
			problems = append(problems, fmt.Sprintf("missing: %q", f.Name))
		}
	}
	if len(problems) > 0 {
		return fmt.Errorf("%w (the existing table): %s", format.ErrColumns, strings.Join(problems, "; "))
	}
	return nil
}

// ensureTableWriter returns ws's plane writer and its (destination) schema,
// opening it on the first chunk: the input schema is the component's or the
// first chunk's inferred one; the destination schema is that schema with the declared and the table's variant columns (spec C4); the table
// (when not created at OpenWriter) is created with the destination schema,
// which is then re-resolved against the table as the catalog returned it (an
// existing table, or one a concurrent create won the race with); the writer
// is opened with that destination schema. The first chunk's
// schema recSchema is checked before any create or open. Serialized under
// ws.initMu so parallel first chunks open one writer. Fails once the run is
// cancelled or the Commit failed; a writer opened across that is aborted. The inferred
// schema is returned (for the response) only by the call that adopted it.
func (s *ServerV2) ensureTableWriter(ctx context.Context, ws *writerState, inferred *schema.Schema, recSchema *arrow.Schema) (TableWriter, *arrow.Schema, *pb.Schema, error) {
	ws.initMu.Lock()
	defer ws.initMu.Unlock()
	if ws.tw != nil {
		return ws.tw, ws.outputSchema.ArrowSchema(), nil, nil
	}

	inSchema, fromInference := ws.schema, false
	if inSchema == nil {
		inSchema, fromInference = inferred, true
	}
	if inSchema == nil {
		return nil, nil, nil, fmt.Errorf("cannot create table %s.%s: no schema (request didn't supply one and inference failed)", ws.bucket, ws.table)
	}
	dest, err := destinationSchema(inSchema, ws.variantCols, ws.temporalCols, ws.tableSchema, ws.formatVersion)
	if err != nil {
		return nil, nil, nil, err
	}
	if err := checkUndeclaredVariant(ws, inSchema, dest); err != nil {
		return nil, nil, nil, err
	}
	if err := checkHeader(inSchema, ws.tableSchema); err != nil {
		return nil, nil, nil, err
	}
	if err := acceptFirstRecord(recSchema, dest); err != nil {
		return nil, nil, nil, err
	}
	s.mu.RLock()
	err = s.openRefusal()
	s.mu.RUnlock()
	if err != nil {
		return nil, nil, nil, err
	}

	if ws.basePath == "" {
		if s.lakekeeperResolver == nil {
			return nil, nil, nil, fmt.Errorf("no write target for %s.%s", ws.bucket, ws.table)
		}
		if err := checkUpsert(ws.output, ws.bucket, ws.table, dest); err != nil {
			return nil, nil, nil, err
		}
		createSchema := dest
		sp := func(context.Context) (*schema.Schema, error) { return createSchema, nil }
		target, lkErr := s.lakekeeperResolver.LoadOrCreateForWrite(ctx, ws.bucket, ws.table, sp, declaredLayout(ws.output))
		if lkErr != nil {
			return nil, nil, nil, fmt.Errorf("lakekeeper deferred create %s.%s: %w", ws.bucket, ws.table, lkErr)
		}
		if err := checkLayout(ws.output, ws.bucket, ws.table, target); err != nil {
			return nil, nil, nil, err
		}
		adoptTarget(ws, target)
		if err := checkDeclaredTarget(ws.output.Columns, ws.tableSchema); err != nil {
			return nil, nil, nil, err
		}
		if dest, err = destinationSchema(inSchema, ws.variantCols, ws.temporalCols, ws.tableSchema, ws.formatVersion); err != nil {
			return nil, nil, nil, err
		}
		if err := checkUndeclaredVariant(ws, inSchema, dest); err != nil {
			return nil, nil, nil, err
		}
		if err := checkHeader(inSchema, ws.tableSchema); err != nil {
			return nil, nil, nil, err
		}
		if err := acceptFirstRecord(recSchema, dest); err != nil {
			return nil, nil, nil, err
		}
	}

	var onFile func(WrittenFile) error
	if s.config.Preview == nil { // a preview's commit is not recorded
		sc, spec := ws.tableSchema, ws.partSpec
		onFile = func(f WrittenFile) error { return s.recordSize.add(f, sc, spec) }
	}
	keys, err := s.keySet(ws)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("open table writer %s.%s: %w", ws.bucket, ws.table, err)
	}
	tw, err := s.plane.OpenTableWriter(ctx, WriterSpec{
		DataPrefix:      ws.basePath,
		FilePrefix:      filePrefix(s.config.GetRunID(), s.attempt, ws.writerID),
		Schema:          dest.ArrowSchema(),
		Creds:           ws.creds,
		TargetFileBytes: s.config.TargetFileSize,
		RowGroupRows:    s.config.RowGroupSize,
		BufferBytes:     s.config.BufferSize,
		Table:           ws.bucket + "." + ws.table,
		PartitionSpec:   ws.partSpec,
		TableSchema:     ws.tableSchema,
		ClusterBy:       ws.clusterBy,
		SortOrderID:     ws.sortOrderID,
		Keys:            keys,
		OnFile:          onFile,
	})
	if err != nil {
		return nil, nil, nil, fmt.Errorf("open table writer %s.%s: %w", ws.bucket, ws.table, err)
	}

	// Publish under s.mu, the lock the cancel watcher and a failing Commit end
	// the session and snapshot the unfinished writers under: either they see
	// this writer and abort it, or this sees the refusal and aborts it here.
	s.mu.Lock()
	if err := s.openRefusal(); err != nil {
		s.mu.Unlock()
		tw.Abort()
		return nil, nil, nil, err
	}
	ws.schema = inSchema
	ws.outputSchema = dest
	ws.tw = tw
	close(ws.opened)
	s.mu.Unlock()

	var responseSchema *pb.Schema
	if fromInference {
		responseSchema = schemaToProto(inSchema)
		logWriterSchema(ws, "gateway-inferred")
	}
	return tw, dest.ArrowSchema(), responseSchema, nil
}

// handleRead serves the next chunk of a reader. The request ctx does not
// bound producing the chunk: a client that goes away mid-request does not
// cancel the read. A write of the chunk that fails while the handler runs
// fails the reader for good (a sticky error, so a retry never skips the
// chunk). The body is flushed to the connection before the handler counts it as
// delivered; what the kernel then fails to transmit is not seen here.
func (s *ServerV2) handleRead(w http.ResponseWriter, r *http.Request) {
	if id, ok := strings.CutSuffix(strings.TrimPrefix(r.URL.Path, "/data/read/"), "/ack"); ok {
		s.handleAck(w, r, id)
		return
	}
	if r.Method != http.MethodGet {
		s.httpError(w, http.StatusMethodNotAllowed, "method not allowed", "METHOD_NOT_ALLOWED")
		return
	}

	// Extract readerID from path: /data/read/{readerID}
	path := strings.TrimPrefix(r.URL.Path, "/data/read/")
	readerID := strings.TrimSuffix(path, "/")
	if readerID == "" {
		s.httpError(w, http.StatusBadRequest, "missing reader ID", "MISSING_READER_ID")
		return
	}

	rs, ok := s.lookupReader(readerID)
	if !ok {
		s.httpError(w, http.StatusNotFound, fmt.Sprintf("unknown reader: %s", readerID), "READER_NOT_FOUND")
		return
	}

	if err := rs.lockServe(r.Context()); err != nil {
		s.httpError(w, http.StatusInternalServerError, fmt.Sprintf("read error: %v", err), "READ_ERROR")
		return
	}
	defer rs.unlockServe()
	chunk, err := rs.nextChunk(s.readChunkSize(), s.allocator)
	if err != nil {
		s.httpError(w, http.StatusInternalServerError, fmt.Sprintf("read error: %v", err), "READ_ERROR")
		return
	}
	if chunk == nil {
		// The last chunk was already served.
		w.Header().Set("X-Datuplet-Is-Last", "true")
		w.Header().Set("X-Datuplet-Rows", "0")
		w.WriteHeader(http.StatusOK)
		return
	}

	size := int64(len(chunk.data))
	if chunk.raw != nil {
		defer chunk.raw.Close()
		size = chunk.rawSize
	}
	w.Header().Set("Content-Type", dataFormatToContentType(rs.format))
	w.Header().Set("Content-Length", strconv.FormatInt(size, 10))
	w.Header().Set("X-Datuplet-Rows", strconv.FormatInt(chunk.rows, 10))
	w.Header().Set("X-Datuplet-Is-Last", strconv.FormatBool(chunk.last))
	w.WriteHeader(http.StatusOK)
	if chunk.raw == nil {
		n, err := w.Write(chunk.data)
		if err == nil && n != len(chunk.data) {
			err = io.ErrShortWrite
		}
		if err == nil {
			err = flushBody(w)
		}
		if err != nil {
			err = fmt.Errorf("write chunk: %w", err)
			log.Printf("Warning: reader %s: %v", readerID, err)
			rs.failServed(err)
			return
		}
		if chunk.last {
			rs.finishOK()
		}
		return
	}
	// A raw part streams straight from storage, never buffered whole. Past
	// the headers a failure can only cut the body short (the client sees
	// fewer bytes than Content-Length); the reader fails for good so a retry
	// never skips this chunk.
	n, err := io.Copy(w, io.LimitReader(chunk.raw, size))
	if err == nil && n != size {
		err = fmt.Errorf("data file ended after %d of %d bytes", n, size)
	}
	if err == nil {
		err = flushBody(w)
	}
	if err != nil {
		err = fmt.Errorf("stream data file: %w", err)
		log.Printf("Warning: reader %s: %v", readerID, err)
		rs.failServed(err)
		return
	}
	if chunk.last {
		rs.finishOK()
	}
}

// flushBody sends what net/http still buffers of a response, whose failure it
// would otherwise not report.
func flushBody(w http.ResponseWriter) error {
	if err := http.NewResponseController(w).Flush(); !errors.Is(err, http.ErrNotSupported) {
		return err
	}
	return nil
}

// handleAck is AckReader over HTTP: POST /data/read/{readerID}/ack with the body
// {"rows": N}. It answers 204, or 409 when the read is not complete
// or Commit was called.
func (s *ServerV2) handleAck(w http.ResponseWriter, r *http.Request, readerID string) {
	if r.Method != http.MethodPost {
		s.httpError(w, http.StatusMethodNotAllowed, "method not allowed", "METHOD_NOT_ALLOWED")
		return
	}
	var ack struct {
		Rows *int64 `json:"rows"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 4096)).Decode(&ack); err != nil || ack.Rows == nil {
		s.httpError(w, http.StatusBadRequest, `the body must be {"rows": <number of rows received>}`, "INVALID_ACK")
		return
	}
	_, err := s.AckReader(r.Context(), &pb.AckReaderRequest{ReaderId: readerID, Rows: *ack.Rows})
	switch msg := status.Convert(err).Message(); status.Code(err) {
	case codes.OK:
		w.WriteHeader(http.StatusNoContent)
	case codes.NotFound:
		s.httpError(w, http.StatusNotFound, msg, "READER_NOT_FOUND")
	default:
		s.httpError(w, http.StatusConflict, msg, "READ_INCOMPLETE")
	}
}

// httpError sends an HTTP error response.
func (s *ServerV2) httpError(w http.ResponseWriter, status int, message, code string) {
	writeHTTPError(w, status, message, code)
}

// writeHTTPError writes the httpErrorResponse envelope with status.
func writeHTTPError(w http.ResponseWriter, status int, message, code string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(httpErrorResponse{
		Error: message,
		Code:  code,
	})
}

// dataFormatToContentType converts DataFormat to HTTP Content-Type.
func dataFormatToContentType(f format.DataFormat) string {
	switch f {
	case format.FormatCSV:
		return "text/csv"
	case format.FormatJSON:
		return "application/json"
	case format.FormatJSONL:
		return "application/x-ndjson"
	case format.FormatParquet:
		return "application/vnd.apache.parquet"
	case format.FormatArrowIPC:
		return "application/vnd.apache.arrow.stream"
	default:
		return "application/octet-stream"
	}
}

// getHTTPEndpoint returns the HTTP endpoint URL for a given path.
func (s *ServerV2) getHTTPEndpoint(path string) string {
	// Extract host part from httpAddr (remove leading colon if present)
	host := s.httpAddr
	if strings.HasPrefix(host, ":") {
		host = "localhost" + host
	}
	return fmt.Sprintf("http://%s%s", host, path)
}
