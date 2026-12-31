package datagateway

import (
	"context"
	"errors"
	"fmt"
	"log"
	"strings"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/iceberg-go"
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

// isInvalidArgument reports whether err is a partitioning or variant
// failure the caller must fix (gRPC InvalidArgument, HTTP 400).
func isInvalidArgument(err error) bool {
	return errors.Is(err, ErrInvalidPartition) || errors.Is(err, ErrInvalidVariant) || errors.Is(err, ErrInvalidTemporal)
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

// adoptTarget records a resolved write target on ws and logs, once per
// writer, a configured partitioning the existing table does not have.
func adoptTarget(ws *writerState, target *dglakekeeper.WriterTarget) {
	ws.basePath = target.BasePath
	ws.creds = credsSource(target.VendedCreds)
	spec := target.Spec
	ws.partSpec = &spec
	ws.tableSchema = target.Schema
	ws.formatVersion = target.FormatVersion
	if target.SpecWarning != "" {
		log.Printf("warning: writer=%s table=%s.%s: %s", ws.writerID, ws.bucket, ws.table, target.SpecWarning)
	}
}

// checkReplacePartitions fails a write.mode replace_partitions output on an
// unpartitioned table, and on one whose spec is not the declared partitionBy:
// the commit replaces the partitions the table has, so with days declared over
// months it would replace whole months. target is nil while the table does not
// exist and waits for the first chunk's schema: it will get the declared
// partitionBy.
func checkReplacePartitions(out *iospec.Output, bucket, table string, target *dglakekeeper.WriterTarget) error {
	if out.WriteMode() != iospec.WriteModeReplacePartitions {
		return nil
	}
	partitioned := out.DeclaresPartitions()
	if target != nil {
		partitioned = !target.Spec.IsUnpartitioned()
	}
	if partitioned {
		if target == nil || len(out.PartitionBy) == 0 {
			return nil
		}
		if diff := dglakekeeper.SpecDiffers(target.Spec, target.Schema, partitionFields(out)); diff != "" {
			return status.Errorf(codes.FailedPrecondition, "table %s.%s: %s, and write.mode replace_partitions would replace the partitions the table has; declare the table's spec, or drop the table to change it", bucket, table, diff)
		}
		return nil
	}
	return fmt.Errorf("%w: table %s.%s is not partitioned, and write.mode replace_partitions needs a partitioned table; use write.mode replace, or write to a new table with partitionBy", ErrInvalidPartition, bucket, table)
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
			return nil, fmt.Errorf("invalid schema: %w", err)
		}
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
		target, lkErr = s.lakekeeperResolver.LoadOrCreateForWrite(ctx, bucket, table, sp, partitionFields(out))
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
	default:
		return nil, fmt.Errorf("no storage backend configured (need lakekeeper resolver or local data dir)")
	}

	if err := checkReplacePartitions(out, bucket, table, target); err != nil {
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

	// Generate writer ID and store state
	s.mu.Lock()
	// Each writer commits on its own, so a replace would erase the files of
	// another writer of the table, whichever output entry that one came from.
	key, replaces := bucket+"."+table, commitMode(out) != icebergjob.WriteModeAppend
	if exclusive, open := s.written[key]; open && (exclusive || replaces) {
		s.mu.Unlock()
		if replaces {
			return nil, status.Errorf(codes.FailedPrecondition, "table %s already has a writer in this component: a table with write.mode %s takes one writer; write all rows through it, or use write.mode append", key, out.WriteMode())
		}
		return nil, status.Errorf(codes.FailedPrecondition, "table %s already has a writer in this component that replaces its data, so it takes no other writer; write all rows through that one, or use write.mode append for both", key)
	}
	s.written[key] = replaces
	s.writerCounter++
	writerID := fmt.Sprintf("w%d", s.writerCounter)
	s.writers[writerID] = &writerState{
		writerID:       writerID,
		outputName:     table, // Use table name as output name
		bucket:         bucket,
		table:          table,
		output:         out,
		basePath:       localBase,
		inputFormat:    inputFormat,
		adapter:        adapter,
		schema:         sch,
		schemaInferred: sch == nil,
		variantCols:    variantCols,
		temporalCols:   temporalCols,
		parseCols:      parseCols,
		parseSchema:    parseSchema,
	}
	ws := s.writers[writerID]
	if target != nil {
		adoptTarget(ws, target)
	}
	s.mu.Unlock()

	// A component-supplied schema is known now; an inferred one is logged by
	// processParsedRecord once the first chunk resolves it.
	logWriterSchema(ws, "component")

	// Build HTTP endpoint URL
	httpEndpoint := s.getHTTPEndpoint(fmt.Sprintf("/data/write/%s", writerID))

	return &pb.OpenWriterResponse{
		WriterId:     writerID,
		HttpEndpoint: httpEndpoint,
		Bucket:       bucket,
		Table:        table,
	}, nil
}

func (s *ServerV2) WriteChunk(ctx context.Context, req *pb.WriteChunkRequest) (*pb.WriteChunkResponse, error) {
	s.mu.RLock()
	ws, ok := s.writers[req.WriterId]
	s.mu.RUnlock()

	if !ok {
		return nil, fmt.Errorf("unknown writer: %s", req.WriterId)
	}

	// Use shared processing logic
	resp, err := s.trackWrite(ws, func() (*pb.WriteChunkResponse, error) {
		return s.processWriteChunk(ctx, ws, req.Data)
	})
	return resp, partitionStatus(err)
}

func (s *ServerV2) CloseWriter(ctx context.Context, req *pb.CloseWriterRequest) (*pb.CloseWriterResponse, error) {
	s.mu.Lock()
	ws, ok := s.writers[req.WriterId]
	// Don't delete writer from map here - Commit needs to process it later.
	s.mu.Unlock()

	if !ok {
		return nil, fmt.Errorf("unknown writer: %s", req.WriterId)
	}

	if len(req.GetExternalFiles()) > 0 {
		return nil, fmt.Errorf("external data files are not supported (writer %s, table %s.%s)", req.WriterId, ws.bucket, ws.table)
	}

	// Close the plane writer (the writer stays in the map for Commit).
	files, err := s.closeTableWriter(ctx, ws)
	if err != nil {
		return nil, fmt.Errorf("failed to close writer: %w", err)
	}

	// Dispatch the inline commit for the files just written. A writer without
	// files is left to Commit: a component closes its writers on failure too,
	// and that must not empty a replace table.
	if len(files) > 0 {
		if err := s.finalizeAndDispatch(ctx, ws, s.config.GetRunID()); err != nil {
			return nil, err
		}
	}

	var totalRows, totalBytes int64
	for _, f := range files {
		totalRows += f.Rows
		totalBytes += f.Bytes
	}
	return &pb.CloseWriterResponse{
		TotalRows:    totalRows,
		TotalBytes:   totalBytes,
		FilesWritten: int32(len(files)),
	}, nil
}

// closeTableWriter closes ws's plane writer and records its files. A writer
// that never received a chunk has no plane writer and no files. A writer with
// a failed or unfinished chunk is not closed: its rows are incomplete. Safe to
// call again (TableWriter.Close is idempotent): the Commit sweep relies on
// that.
func (s *ServerV2) closeTableWriter(ctx context.Context, ws *writerState) ([]WrittenFile, error) {
	s.mu.Lock()
	err := ws.incomplete()
	if err == nil {
		ws.closing = true
	}
	s.mu.Unlock()
	if err != nil {
		return nil, err
	}

	ws.initMu.Lock()
	defer ws.initMu.Unlock()
	var files []WrittenFile
	if ws.tw != nil {
		if files, err = ws.tw.Close(ctx); err != nil {
			return nil, err
		}
	}
	s.mu.Lock()
	ws.files = files
	ws.closed = true
	s.mu.Unlock()
	return files, nil
}

// incomplete returns why ws does not hold every chunk sent to it, nil when it
// does. The caller holds s.mu.
func (ws *writerState) incomplete() error {
	if ws.writeErr != nil {
		return fmt.Errorf("a chunk was not written: %w", ws.writeErr)
	}
	if ws.pendingWrites > 0 {
		return errors.New("a chunk is still being written")
	}
	return nil
}

// notCommittable returns why Commit must not commit ws, nil when it may. Only
// an append writer with rows may be left open. An open replace writer may lack
// rows, and committing it would lose the table's data. The caller holds s.mu.
func (ws *writerState) notCommittable() error {
	if err := ws.incomplete(); err != nil {
		return err
	}
	if ws.closed || ws.tw != nil && commitMode(ws.output) == icebergjob.WriteModeAppend {
		return nil
	}
	return errors.New("the writer was not closed")
}

// needsCommit reports whether a closed writer has something to commit: files,
// or a replace of an existing table, which empties it. A replace without rows
// and without a schema has no table (basePath is empty) and creates none.
func (ws *writerState) needsCommit() bool {
	return len(ws.files) > 0 || commitMode(ws.output) == icebergjob.WriteModeFullLoad && ws.basePath != ""
}

// finalizeAndDispatch dispatches a closed writer's parquet files to the
// commit pool. Zero files: a replace of an existing table is dispatched and
// empties it; otherwise nothing is (the table result is SKIPPED).
//
// Claims the writer under s.mu (sets ws.committed) then releases the lock for
// the dispatch. MUST be called WITHOUT s.mu held. No-op when the writer is
// already claimed. When s.commitPool is nil (tests) the writer is still
// claimed but no commit is dispatched.
func (s *ServerV2) finalizeAndDispatch(ctx context.Context, ws *writerState, runID string) error {
	s.mu.Lock()
	if ws.committed {
		s.mu.Unlock()
		return nil
	}
	ws.committed = true
	files := ws.files
	s.mu.Unlock()

	mode := commitMode(ws.output)
	if s.commitPool == nil {
		return nil
	}
	if !ws.needsCommit() {
		if ws.basePath == "" {
			log.Printf("writer=%s table=%s.%s closed without rows and without a schema: the table does not exist and is not created", ws.writerID, ws.bucket, ws.table)
		}
		return nil
	}
	paths := make([]string, len(files))
	for i, f := range files {
		paths[i] = f.Path
	}
	var part *icebergjob.PartitionedFiles
	if len(files) > 0 && files[0].Partition != nil {
		part = &icebergjob.PartitionedFiles{SpecID: files[0].SpecID, Tuples: make([]map[int]any, len(files))}
		for i, f := range files {
			part.Tuples[i] = f.Partition
		}
	}
	if err := s.commitPool.Dispatch(ctx, CommitJob{
		WriterID: ws.writerID, Namespace: ws.bucket, Table: ws.table,
		DataPaths: paths, Partition: part, Mode: mode, RunID: runID, Component: s.config.ComponentName,
	}); err != nil {
		return fmt.Errorf("dispatch commit %s.%s: %w", ws.bucket, ws.table, err)
	}
	log.Printf("dispatched inline commit: writer=%s table=%s.%s files=%d mode=%s", ws.writerID, ws.bucket, ws.table, len(paths), mode)
	return nil
}

// credsSource keeps a nil *VendedCreds (file:// prefixes) from becoming a
// non-nil CredsSource interface.
func credsSource(vc *catalogwriter.VendedCreds) CredsSource {
	if vc == nil {
		return nil
	}
	return vc
}

// filePrefix is the run-scoped file name prefix part-<run8>-<writerID>, so
// writers of different runs never collide in a shared data/ directory.
func filePrefix(runID, writerID string) string {
	if len(runID) > 8 {
		runID = runID[:8]
	}
	return fmt.Sprintf("part-%s-%s", runID, writerID)
}

// acceptRecordTypes is today's record-type acceptance check (formerly in
// BufferManager.Add: structural schema equality, then the column types its
// copy path supported), applied to the record before the plane sees it. want is the writer's output schema.
func acceptRecordTypes(got, want *arrow.Schema) error {
	if !schemasCompatible(got, want) {
		return errors.New("record schema does not match buffer manager schema")
	}
	for i, f := range got.Fields() {
		if !writableArrowType(f.Type) {
			return fmt.Errorf("col %d (%q): unsupported Arrow type %s", i, f.Name, f.Type)
		}
	}
	return nil
}

// schemasCompatible reports whether two Arrow schemas have the same field
// count and structurally equal field types (names, nullability and metadata
// do not matter).
func schemasCompatible(a, b *arrow.Schema) bool {
	if a == nil || b == nil {
		return a == b
	}
	if a.NumFields() != b.NumFields() {
		return false
	}
	for i := 0; i < a.NumFields(); i++ {
		if !arrow.TypeEqual(a.Field(i).Type, b.Field(i).Type) {
			return false
		}
	}
	return true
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
	}
	return icebergjob.WriteModeFullLoad
}
