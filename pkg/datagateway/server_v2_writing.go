package datagateway

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log"
	"slices"
	"strings"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/iceberg-go"
	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/datuplet/datuplet/pkg/catalogwriter"
	"github.com/datuplet/datuplet/pkg/datagateway/format"
	dglakekeeper "github.com/datuplet/datuplet/pkg/datagateway/lakekeeper"
	pb "github.com/datuplet/datuplet/pkg/datagateway/proto/v2"
	"github.com/datuplet/datuplet/pkg/datagateway/schema"
	"github.com/datuplet/datuplet/pkg/icebergjob"
	"github.com/datuplet/datuplet/pkg/pipeline/iospec"
)

// isSchemaDeferred reports whether a lakekeeper resolve failure is the
// EXPECTED "table doesn't exist yet and we have no schema for it" case, which
// is not an error at all: the table is created on first write once the first
// chunk's schema is known. Matches the message raised by
// pkg/datagateway/lakekeeper.
func isSchemaDeferred(err error) bool {
	return err != nil && strings.Contains(err.Error(), "missing and no schema available")
}

// maxLoggedSchemaColumns caps how many columns logWriterSchema prints. Wide
// tables exist (a live GBIF occurrence table has 100 columns); the point of
// the line is to make a schema mismatch legible, and the leading columns plus
// an exact total achieve that without emitting a 4 KB log line.
const maxLoggedSchemaColumns = 30

// logWriterSchema records the schema a writer will actually emit, once per
// writer. Without this, a commit rejected on an Iceberg schema mismatch left
// NO record anywhere of what schema was sent — diagnosing one meant reading
// table metadata straight out of object storage. `source` distinguishes a
// component-supplied schema from one the gateway inferred from the first chunk.
func logWriterSchema(ws *writerState, source string) {
	if ws.schema == nil {
		return
	}
	cols := ws.schema.Columns()
	shown := cols
	if len(shown) > maxLoggedSchemaColumns {
		shown = shown[:maxLoggedSchemaColumns]
	}
	parts := make([]string, 0, len(shown))
	for _, c := range shown {
		null := ""
		if c.Nullable {
			null = "?"
		}
		parts = append(parts, fmt.Sprintf("%s:%s%s", c.Name, c.Type, null))
	}
	truncated := ""
	if len(cols) > len(shown) {
		truncated = fmt.Sprintf(", +%d more", len(cols)-len(shown))
	}
	log.Printf("writer schema: writer=%s table=%s.%s source=%s columns=%d [%s%s]",
		ws.writerID, ws.bucket, ws.table, source, len(cols), strings.Join(parts, ", "), truncated)
}

// invalidInput marks an error the data of a chunk caused: it does not parse, or
// has other columns or types than the writer.
type invalidInput struct{ error }

func (e invalidInput) Unwrap() error { return e.error }

// isInvalidArgument reports whether err is a layout, input data, column name or
// type failure the caller must fix (gRPC InvalidArgument, HTTP 400).
func isInvalidArgument(err error) bool {
	var in invalidInput
	return errors.As(err, &in) || errors.Is(err, ErrInvalidPartition) || errors.Is(err, ErrInvalidClustering) || errors.Is(err, ErrInvalidKey) || errors.Is(err, ErrInvalidVariant) || errors.Is(err, ErrInvalidTemporal) || errors.Is(err, format.ErrColumns)
}

// partitionStatus returns a partitioning or variant failure as gRPC
// InvalidArgument (spec decision 2, C2); other errors pass through.
func partitionStatus(err error) error {
	if err != nil && isInvalidArgument(err) {
		return status.Error(codes.InvalidArgument, err.Error())
	}
	return err
}

// partitionFields returns the configured partitionBy of an output entry.
func partitionFields(out *iospec.Output) []dglakekeeper.PartitionField {
	fields := make([]dglakekeeper.PartitionField, len(out.PartitionBy))
	for i, f := range out.PartitionBy {
		fields[i] = dglakekeeper.PartitionField{SourceColumn: f.Column, Transform: f.EffectiveTransform()}
	}
	return fields
}

func declaredLayout(out *iospec.Output) dglakekeeper.Layout {
	return dglakekeeper.Layout{PartitionBy: partitionFields(out), ClusterBy: out.ClusterBy, Replace: out.WriteMode() == iospec.WriteModeReplace}
}

// adoptTarget records a resolved write target on ws.
func adoptTarget(ws *writerState, target *dglakekeeper.WriterTarget) {
	ws.basePath = target.BasePath
	ws.tableUUID = target.TableUUID
	ws.creds = credsSource(target.VendedCreds)
	spec := target.Spec
	ws.partSpec = &spec
	ws.tableSchema = target.Schema
	ws.formatVersion = target.FormatVersion
	ws.layout = target.Plan.Layout
	ws.clusterBy, ws.sortOrderID = target.ClusterBy, target.SortOrderID
}

// checkLayout fails an output whose layout its table does not have and its
// write mode cannot change: only replace rewrites every file. Files under
// another spec than the declared one would be misplaced, and with days declared
// over months replace_partitions would replace whole months. An output without a
// declared layout takes the table's, but replace_partitions needs a partitioned
// table. target is nil while the table does not exist and waits for the first
// chunk's schema: it will get the declared layout.
func checkLayout(out *iospec.Output, bucket, table string, target *dglakekeeper.WriterTarget) error {
	mode := out.WriteMode()
	if mode == iospec.WriteModeReplacePartitions {
		partitioned := out.DeclaresPartitions()
		if target != nil {
			partitioned = !target.Spec.IsUnpartitioned()
		}
		if !partitioned {
			return fmt.Errorf("%w: table %s.%s is not partitioned, and write.mode replace_partitions needs a partitioned table; use write.mode replace, or write to a new table with partitionBy", ErrInvalidPartition, bucket, table)
		}
	}
	if target != nil && target.Plan.Mismatch != "" {
		return status.Errorf(codes.FailedPrecondition, "table %s.%s: %s; write.mode %s cannot change a table's layout: declare the one it has, or change it with write.mode replace", bucket, table, target.Plan.Mismatch, mode)
	}
	return checkUpsertTarget(out, bucket, table, target)
}

// resolveStatus maps a name resolution failure to its gRPC status.
func resolveStatus(err error) error {
	if errors.Is(err, iospec.ErrNotDeclared) {
		return status.Error(codes.PermissionDenied, err.Error())
	}
	return status.Error(codes.InvalidArgument, err.Error())
}

func (s *ServerV2) OpenWriter(ctx context.Context, req *pb.OpenWriterRequest) (*pb.OpenWriterResponse, error) {
	resp, err := s.openWriter(ctx, req)
	return resp, partitionStatus(err)
}

func (s *ServerV2) openWriter(ctx context.Context, req *pb.OpenWriterRequest) (*pb.OpenWriterResponse, error) {
	// Checked again when the writer is registered: this keeps a call after
	// Commit from creating the table.
	s.mu.RLock()
	err := s.refusal()
	s.mu.RUnlock()
	if err != nil {
		return nil, err
	}
	if req.Table == "" {
		return nil, status.Error(codes.InvalidArgument, "table is required")
	}
	out, bucket, table, err := iospec.ResolveOutput(s.config.Outputs, req.Bucket, req.Table)
	if err != nil {
		return nil, resolveStatus(err)
	}

	// Get format adapter
	inputFormat := protoToDataFormat(req.InputFormat)
	if inputFormat == format.FormatUnknown {
		inputFormat = format.FormatCSV // Default to CSV
	}

	adapter, err := s.registry.Get(inputFormat)
	if err != nil {
		return nil, fmt.Errorf("unsupported input format: %s", inputFormat)
	}

	// Convert proto schema if provided. Records are parsed with it, and the
	// table is created with it.
	var sch *schema.Schema
	if req.Schema != nil && len(req.Schema.Columns) > 0 {
		sch, err = protoToSchema(req.Schema)
		if err != nil {
			return nil, status.Errorf(codes.InvalidArgument, "invalid schema: %v", err)
		}
	}

	if err := checkUpsert(out, bucket, table, sch); err != nil {
		return nil, err
	}

	// Resolve the per-table write target. Two paths only:
	//
	//   1. Lakekeeper resolver (production): ask lakekeeper for the
	//      writable target. The resolver creates the table now when the
	//      component supplied a schema, otherwise on the first chunk from the
	//      inferred schema.
	//   2. LocalDataDir (tests): <LocalDataDir>/<bucket>/<table>/data/.
	//
	// Declared variant columns (spec C3a, C3c) are in the created table's
	// schema; an existing table's types win (C3b).
	variantCols := configuredVariantColumns(out)
	temporalCols := configuredTemporalColumns(out)
	var target *dglakekeeper.WriterTarget
	var localBase string
	var localUUID uuid.UUID
	switch {
	case s.lakekeeperResolver != nil:
		var sp dglakekeeper.SchemaProvider
		if sch != nil {
			createSchema, schErr := destinationSchema(sch, variantCols, temporalCols, nil, 0)
			if schErr != nil {
				return nil, schErr
			}
			sp = func(context.Context) (*schema.Schema, error) { return createSchema, nil }
		}
		var lkErr error
		target, lkErr = s.lakekeeperResolver.LoadOrCreateForWrite(ctx, bucket, table, sp, declaredLayout(out))
		if lkErr != nil {
			if sp != nil || !isSchemaDeferred(lkErr) {
				return nil, fmt.Errorf("lakekeeper open writer: %w", lkErr)
			}
			// Schema-deferred: processParsedRecord creates the table once
			// the first chunk's inferred schema is in hand.
			target = nil
		}
	case s.config.LocalDataDir != "":
		localBase = joinStoragePath(s.config.LocalDataDir, bucket+"/"+table+"/data/")
		localUUID = uuid.NewSHA1(uuid.NameSpaceURL, []byte(localBase))
	default:
		return nil, fmt.Errorf("no storage backend configured (need lakekeeper resolver or local data dir)")
	}

	if err := checkLayout(out, bucket, table, target); err != nil {
		return nil, err
	}

	var tableSchema *iceberg.Schema
	if target != nil {
		tableSchema = target.Schema
		if err := checkDeclaredTarget(out.Columns, target.Schema); err != nil {
			return nil, err
		}
		// Writer resolution fails before any upload on a variant column the
		// table cannot take (spec C2, C3b).
		if sch != nil {
			if _, err := destinationSchema(sch, variantCols, temporalCols, target.Schema, target.FormatVersion); err != nil {
				return nil, err
			}
		} else if err := checkVariantTarget(sortedNames(variantCols), target.Schema, target.FormatVersion); err != nil {
			return nil, err
		}
		addTableVariantColumns(variantCols, target.Schema)
	}
	// Text formats parse declared variant columns as variant, so JSON keeps
	// its JSON-native values (spec C4).
	// Date and timestamp columns are parsed as strings and converted by the
	// gateway's strict parser; sch keeps their types for the destination.
	parseCols := textTemporalColumns(temporalCols, sch, tableSchema)
	var parseSchema *schema.Schema
	if sch != nil && isTextFormat(inputFormat) {
		if sch, _, err = overlayColumns(sch, variantCols, nil); err != nil {
			return nil, fmt.Errorf("invalid schema: %w", err)
		}
		if parseSchema, _, err = overlayColumns(sch, variantCols, parseCols); err != nil {
			return nil, fmt.Errorf("invalid schema: %w", err)
		}
	}

	ws := &writerState{
		outputName:     table, // Use table name as output name
		bucket:         bucket,
		table:          table,
		output:         out,
		basePath:       localBase,
		tableUUID:      localUUID,
		inputFormat:    inputFormat,
		adapter:        adapter,
		schema:         sch,
		schemaInferred: sch == nil,
		variantCols:    variantCols,
		temporalCols:   temporalCols,
		parseCols:      parseCols,
		parseSchema:    parseSchema,
		inferring:      make(chan struct{}, 1),
		reading:        make(chan struct{}, 1),
		opened:         make(chan struct{}),
	}
	if target != nil {
		adoptTarget(ws, target)
	}
	if err := s.registerWriter(ws); err != nil {
		return nil, err
	}

	// A component-supplied schema is known now; an inferred one is logged by
	// processParsedRecord once the first chunk resolves it.
	logWriterSchema(ws, "component")

	// Build HTTP endpoint URL
	httpEndpoint := s.getHTTPEndpoint(fmt.Sprintf("/data/write/%s", ws.writerID))

	return &pb.OpenWriterResponse{
		WriterId:     ws.writerID,
		HttpEndpoint: httpEndpoint,
		Bucket:       bucket,
		Table:        table,
	}, nil
}

// refusal returns why the session takes no write call, nil while it is open.
// The caller holds s.mu.
func (s *ServerV2) refusal() error {
	switch s.session {
	case sessionOpen:
		return nil
	case sessionFailed:
		return status.Errorf(codes.FailedPrecondition, "the Commit of this session failed (%s); nothing more is written or committed", s.commitFailure)
	}
	return status.Error(codes.FailedPrecondition, "Commit was already called; open, write and close every writer before it")
}

// openRefusal returns why no plane writer may be opened or published any more,
// nil while it may. The caller holds s.mu.
func (s *ServerV2) openRefusal() error {
	if s.cancelled {
		return errRunCancelled
	}
	return s.refusal()
}

// registerWriter gives ws its id and adds it to the session. The writers of
// one table, whichever output entry they came from, share its commit and so
// its write mode.
func (s *ServerV2) registerWriter(ws *writerState) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.refusal(); err != nil {
		return err
	}
	mode := commitMode(ws.output)
	i := slices.IndexFunc(s.outputs, func(t *outputTable) bool { return t.bucket == ws.bucket && t.table == ws.table })
	if i < 0 {
		i = len(s.outputs)
		s.outputs = append(s.outputs, &outputTable{bucket: ws.bucket, table: ws.table, mode: mode, key: ws.output.Key(), strategy: ws.output.Strategy()})
	}
	t := s.outputs[i]
	if t.mode != mode {
		return status.Errorf(codes.FailedPrecondition, "table %s.%s already has a writer with another write.mode than %s in this component: two outputs entries cover the table; give them the same write.mode, or write through one of them", ws.bucket, ws.table, ws.output.WriteMode())
	}
	if !slices.Equal(t.key, ws.output.Key()) {
		return status.Errorf(codes.FailedPrecondition, "table %s.%s already has a writer with another write.key in this component: two outputs entries cover the table; give them the same write.key, or write through one of them", ws.bucket, ws.table)
	}
	if t.strategy != ws.output.Strategy() {
		return status.Errorf(codes.FailedPrecondition, "table %s.%s already has a writer with another write.strategy in this component: two outputs entries cover the table; give them the same write.strategy, or write through one of them", ws.bucket, ws.table)
	}
	s.writerCounter++
	ws.writerID = fmt.Sprintf("w%d", s.writerCounter)
	s.writers[ws.writerID] = ws
	t.writers = append(t.writers, ws)
	return nil
}

// errUnknownWriter fails calls for a writer id that was never handed out.
var errUnknownWriter = errors.New("unknown writer")

func (s *ServerV2) WriteChunk(ctx context.Context, req *pb.WriteChunkRequest) (*pb.WriteChunkResponse, error) {
	resp, err := s.writeChunk(ctx, req.WriterId, func(ctx context.Context, ws *writerState) (*pb.WriteChunkResponse, error) {
		return s.processWriteChunk(ctx, ws, req.Data)
	})
	return resp, partitionStatus(err)
}

// writeChunk admits one chunk (gRPC or HTTP) of a writer, runs process on it
// and records its failure. The writer cannot be closed while the chunk is
// processed, nor after it failed or was refused, so Commit never misses it. The
// ctx of process ends with ctx and with s.writes.
func (s *ServerV2) writeChunk(ctx context.Context, writerID string, process func(context.Context, *writerState) (*pb.WriteChunkResponse, error)) (*pb.WriteChunkResponse, error) {
	ws, err := s.admitChunk(writerID)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	defer context.AfterFunc(s.writes, func() { cancel(context.Cause(s.writes)) })()
	resp, err := process(ctx, ws)
	if errors.Is(err, context.Canceled) && s.writes.Err() != nil {
		err = context.Cause(s.writes)
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	ws.pendingWrites--
	if err != nil && ws.err == nil {
		ws.err = fmt.Errorf("a chunk was not written: %w", err)
	}
	return resp, err
}

func (s *ServerV2) admitChunk(writerID string) (*writerState, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.refusal(); err != nil {
		return nil, err
	}
	ws, ok := s.writers[writerID]
	if !ok {
		return nil, fmt.Errorf("%w: %s", errUnknownWriter, writerID)
	}
	if ws.closing {
		err := status.Errorf(codes.FailedPrecondition, "writer %s is closed", writerID)
		if ws.err == nil {
			ws.err = fmt.Errorf("a chunk was not written: %w", err)
		}
		return nil, err
	}
	ws.pendingWrites++
	return ws, nil
}

// CloseWriter ends the writer's files and records them for Commit. It commits
// nothing: the response counts what was uploaded.
func (s *ServerV2) CloseWriter(ctx context.Context, req *pb.CloseWriterRequest) (*pb.CloseWriterResponse, error) {
	if len(req.GetExternalFiles()) > 0 {
		return nil, fmt.Errorf("external data files are not supported (writer %s)", req.WriterId)
	}
	files, err := s.closeWriter(ctx, req.WriterId)
	if err != nil {
		return nil, partitionStatus(fmt.Errorf("failed to close writer: %w", err))
	}
	resp := &pb.CloseWriterResponse{FilesWritten: int32(len(files))}
	for _, f := range files {
		resp.TotalRows += f.Rows
		resp.TotalBytes += f.Bytes
	}
	return resp, nil
}

// closeWriter closes the plane writer and records its files. A writer that
// never received a chunk has no plane writer and no files. Closing a closed
// writer returns the recorded files.
func (s *ServerV2) closeWriter(ctx context.Context, writerID string) ([]WrittenFile, error) {
	ws, err := s.admitClose(writerID)
	if err != nil {
		return nil, err
	}
	ws.initMu.Lock()
	defer ws.initMu.Unlock()
	var files []WrittenFile
	if ws.tw != nil {
		files, err = ws.tw.Close(ctx) // idempotent
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if ws.closed {
		return ws.files, nil
	}
	if ws.err != nil { // a chunk was refused meanwhile
		return nil, ws.err
	}
	// A Commit that found the writer open failed, and aborted it.
	if err = cmp.Or(s.refusal(), err); err != nil {
		ws.err = err
		return nil, err
	}
	ws.files, ws.closed = files, true
	return files, nil
}

func (s *ServerV2) admitClose(writerID string) (*writerState, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.refusal(); err != nil {
		return nil, err
	}
	ws, ok := s.writers[writerID]
	switch {
	case !ok:
		return nil, fmt.Errorf("%w: %s", errUnknownWriter, writerID)
	case ws.err != nil:
		return nil, ws.err
	case ws.pendingWrites > 0:
		return nil, status.Errorf(codes.FailedPrecondition, "a chunk of writer %s is still being written", writerID)
	}
	ws.closing = true
	return ws, nil
}

// credsSource keeps a nil *VendedCreds (file:// prefixes) from becoming a
// non-nil CredsSource interface.
func credsSource(vc *catalogwriter.VendedCreds) CredsSource {
	if vc == nil {
		return nil
	}
	return vc
}

// filePrefix is the file name prefix part-<run8>-<attempt>-<writerID>. The
// attempt is random per gateway process, so that no other run and no retry of
// this one writes a file of the same name to the table's data directory.
func filePrefix(runID, attempt, writerID string) string {
	if len(runID) > 8 {
		runID = runID[:8]
	}
	return fmt.Sprintf("part-%s-%s-%s", runID, attempt, writerID)
}

// acceptRecordTypes checks the schema got of a record before the plane sees it:
// its columns have the types of the writer's output schema want (names,
// nullability and metadata do not matter), and the plane can write them.
func acceptRecordTypes(got, want *arrow.Schema) error {
	if got.NumFields() != want.NumFields() {
		return invalidInput{fmt.Errorf("buffer error: %d columns, want %d", got.NumFields(), want.NumFields())}
	}
	for i, f := range got.Fields() {
		if t := want.Field(i).Type; !arrow.TypeEqual(f.Type, t) {
			return invalidInput{fmt.Errorf("buffer error: column %q: expected type %s, got %s", f.Name, t, f.Type)}
		}
		if !writableArrowType(f.Type) {
			return invalidInput{fmt.Errorf("buffer error: column %q: unsupported Arrow type %s", f.Name, f.Type)}
		}
	}
	return nil
}

// writableArrowType reports whether today's write path accepted a column of
// this type (large_string / large_binary and nested types were rejected),
// or it is the canonical variant layout.
func writableArrowType(dt arrow.DataType) bool {
	switch dt.ID() {
	case arrow.EXTENSION:
		return format.IsCanonicalVariant(dt)
	case arrow.INT8, arrow.INT16, arrow.INT32, arrow.INT64,
		arrow.UINT8, arrow.UINT16, arrow.UINT32, arrow.UINT64,
		arrow.FLOAT32, arrow.FLOAT64, arrow.BOOL, arrow.STRING, arrow.BINARY,
		arrow.TIMESTAMP, arrow.DATE32, arrow.DATE64:
		return true
	}
	return false
}

// commitMode returns the commit mode of an output entry.
func commitMode(out *iospec.Output) icebergjob.WriteMode {
	switch out.WriteMode() {
	case iospec.WriteModeAppend:
		return icebergjob.WriteModeAppend
	case iospec.WriteModeReplacePartitions:
		return icebergjob.WriteModeReplacePartitions
	case iospec.WriteModeUpsert:
		return icebergjob.WriteModeUpsert
	}
	return icebergjob.WriteModeFullLoad
}
