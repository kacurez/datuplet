// Package sdk provides a thin SDK for Datuplet components.
// It communicates with the Data Gateway sidecar via gRPC using v2 protocol.
package sdk

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	pb "github.com/datuplet/datuplet/pkg/datagateway/proto/v2"
)

// maxCallRecvMsgSize is the gRPC receive cap used for both production and
// test clients. Sized so a 32-MiB IPC-encoded row group fits with headroom.
const maxCallRecvMsgSize = 64 << 20

// gatewayBootWait bounds how long New waits for the gateway sidecar to start.
// Kubernetes may start the component container first, and the gateway answers
// only once no other run holds the component, for which it waits up to 5 minutes,
// and the unfinished commit of an earlier attempt or run is carried out.
const gatewayBootWait = 15 * time.Minute

// Client connects to the Data Gateway and provides access to inputs/outputs.
type Client struct {
	conn        *grpc.ClientConn
	client      pb.DataGatewayClient
	config      *pb.ComponentConfig
	httpClient  *http.Client
	gatewayHost string // Hostname of gateway (for HTTP endpoint rewriting)
}

// Config holds the component configuration.
type Config struct {
	ExecutionID   string
	DefaultBucket string           // Default bucket for writes (if configured)
	InputBuckets  []string         // Buckets available for reading
	OutputBuckets []string         // Buckets available for writing
	InputTables   []TableRef       // Specific input tables
	OutputTables  []OutputTableRef // Specific output tables (declared in CRD)
	Raw           json.RawMessage  // Component-specific configuration

	// DefaultedModeOutputs names the output entries that leave write.mode to
	// the default. SetState is refused while there is one.
	DefaultedModeOutputs []string

	// PreviewRowLimit is the per-output-table row cap of a preview run, 0
	// outside previews. Producers that know it up front can stop early
	// instead of waiting for the gateway's Writer.LimitReached signal.
	PreviewRowLimit int64

	// Legacy fields (deprecated)
	Inputs  []string
	Outputs []string
}

// TableRef identifies a table by bucket and name. Alias is the name the
// pipeline doc gives the input (`alias`); empty when the user did not set it.
// Components that need a single name to register the input under should fall
// back to Table.
type TableRef struct {
	Bucket string
	Table  string
	Alias  string
}

// OutputTableRef identifies a table entry of the component's `outputs`.
// `Name` is the name the component uses (the `alias` when set, otherwise the
// table name); `Bucket` / `Table` is the iceberg target.
type OutputTableRef struct {
	Name      string
	Bucket    string
	Table     string
	WriteMode string // append, replace, replace_partitions or upsert

	// Columns is the table's explicit column mapping, when declared via
	// the entry's `columns` in the pipeline doc. Empty means no explicit
	// mapping was declared — the producer infers columns from the data.
	Columns []ColumnRef
}

// ColumnRef identifies a single column's name and type in an explicit
// output table column mapping (see OutputTableRef.Columns).
type ColumnRef struct {
	Name string
	Type string
}

// New creates a new Datuplet client. It connects to the gateway using
// DATUPLET_GATEWAY_ADDR environment variable (default: localhost:50051).
//
// It fails with ErrAlreadyCommitted when there is nothing left to do. End the
// component with ExitStartError on any error.
func New(ctx context.Context) (*Client, error) {
	addr := os.Getenv("DATUPLET_GATEWAY_ADDR")
	if addr == "" {
		addr = "localhost:50051"
	}

	// Extract host from address (for HTTP endpoint rewriting)
	// Address format: "host:port" or just "host"
	gatewayHost := addr
	if idx := strings.LastIndex(addr, ":"); idx != -1 {
		gatewayHost = addr[:idx]
	}

	conn, err := grpc.NewClient(addr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(maxCallRecvMsgSize)),
	)
	if err != nil {
		return nil, fmt.Errorf("failed to connect to gateway: %w", err)
	}

	client := pb.NewDataGatewayClient(conn)

	cfgCtx, cancel := context.WithTimeout(ctx, gatewayBootWait)
	defer cancel()
	config, err := client.GetConfig(cfgCtx, &pb.GetConfigRequest{}, grpc.WaitForReady(true))
	if err != nil {
		conn.Close()
		if status.Code(err) == codes.AlreadyExists {
			return nil, fmt.Errorf("%w: %s", ErrAlreadyCommitted, status.Convert(err).Message())
		}
		return nil, fmt.Errorf("failed to get config: %w", err)
	}

	return &Client{
		conn:        conn,
		client:      client,
		config:      config,
		httpClient:  &http.Client{},
		gatewayHost: gatewayHost,
	}, nil
}

// Config returns the component configuration.
func (c *Client) Config() Config {
	// Legacy inputs/outputs for backward compatibility
	inputs := make([]string, 0, len(c.config.Inputs))
	for name := range c.config.Inputs {
		inputs = append(inputs, name)
	}
	outputs := make([]string, 0, len(c.config.Outputs))
	for name := range c.config.Outputs {
		outputs = append(outputs, name)
	}

	// Build input tables from proto
	inputTables := make([]TableRef, 0, len(c.config.InputTables))
	for _, t := range c.config.InputTables {
		inputTables = append(inputTables, TableRef{
			Bucket: t.Bucket,
			Table:  t.Table,
			Alias:  t.Alias,
		})
	}

	// Get default bucket + explicit output tables from output config
	var defaultBucket string
	var outputTables []OutputTableRef
	if c.config.OutputConfig != nil {
		defaultBucket = c.config.OutputConfig.DefaultBucket
		outputTables = make([]OutputTableRef, 0, len(c.config.OutputConfig.Tables))
		for _, t := range c.config.OutputConfig.Tables {
			sdkName := t.Alias
			if sdkName == "" {
				sdkName = t.Name
			}
			var columns []ColumnRef
			for _, col := range t.Columns {
				columns = append(columns, ColumnRef{Name: col.Name, Type: col.Type})
			}
			outputTables = append(outputTables, OutputTableRef{
				Name:      sdkName, // alias when set, otherwise the table name
				Bucket:    t.Bucket,
				Table:     t.Name, // Iceberg target table
				WriteMode: t.WriteMode,
				Columns:   columns,
			})
		}
	}

	return Config{
		ExecutionID:   c.config.ExecutionId,
		DefaultBucket: defaultBucket,
		InputBuckets:  c.config.InputBuckets,
		OutputBuckets: c.config.OutputBuckets,
		InputTables:   inputTables,
		OutputTables:  outputTables,
		Raw:           c.config.Config,

		DefaultedModeOutputs: c.config.DefaultedModeOutputs,

		PreviewRowLimit: c.config.PreviewRowLimit,
		// Legacy fields
		Inputs:  inputs,
		Outputs: outputs,
	}
}

// ParseConfig unmarshals the component config into the provided struct.
func (c *Client) ParseConfig(v any) error {
	return json.Unmarshal(c.config.Config, v)
}

// StorageBootstrap returns the storage bootstrap data for components with native S3 access.
// Returns nil if no bootstrap data is provided (component uses standard SDK streaming).
func (c *Client) StorageBootstrap() *pb.StorageBootstrap {
	return c.config.StorageBootstrap
}

// RawConfig returns the raw proto ComponentConfig for advanced use cases.
// Most components should use Config() instead.
func (c *Client) RawConfig() *pb.ComponentConfig {
	return c.config
}

// fixHTTPEndpoint rewrites the HTTP endpoint to use the correct gateway host.
// The gateway returns "http://localhost:50052/..." but in Docker the component
// needs to connect to the gateway container's hostname.
func (c *Client) fixHTTPEndpoint(endpoint string) string {
	if endpoint == "" {
		return ""
	}

	u, err := url.Parse(endpoint)
	if err != nil {
		return endpoint // Return as-is if parsing fails
	}

	// Replace host with gateway host, keeping the port
	port := u.Port()
	if port == "" {
		port = "50052" // Default HTTP port
	}
	u.Host = c.gatewayHost + ":" + port

	return u.String()
}

// =============================================================================
// Writer Options
// =============================================================================

// WriterOption configures a Writer.
type WriterOption func(*writerOptions)

type writerOptions struct {
	format    pb.DataFormat
	schema    *pb.Schema
	batchSize int64 // 0 = use defaultBatchSize; <0 = disable batching
}

// defaultBatchSize is the Write-call accumulator threshold. Sized so a
// row-at-a-time caller emitting ~100 B JSONL rows triggers a flush every
// ~10K rows — bounds HTTP roundtrips while keeping each flush's parse
// cost on the gateway side modest.
const defaultBatchSize = 1024 * 1024 // 1 MiB

// WithFormat sets the input format for the writer.
// This tells the gateway what format the data chunks will be in.
func WithFormat(f pb.DataFormat) WriterOption {
	return func(o *writerOptions) {
		o.format = f
	}
}

// WithSchema sets an explicit schema for the writer.
// If not provided, schema is inferred from the first chunk.
func WithSchema(s *pb.Schema) WriterOption {
	return func(o *writerOptions) {
		o.schema = s
	}
}

// WithBatchSize controls the Write() accumulator's flush threshold (in bytes).
//
// Row-at-a-time callers (e.g. data-generator) issue one Write() per row.
// Without batching that's one HTTP roundtrip per row — transport-bound,
// minutes of wall clock for millions of rows. With batching, Write() appends
// the bytes to an internal per-writer buffer and only flushes to the gateway
// when the buffer reaches `n` bytes, on the next WriteChunk() (to preserve
// call order), on Flush(), or on Close().
//
//   - n > 0: use exactly `n` bytes as the threshold.
//   - n == 0: use the default (1 MiB).
//   - n  < 0: disable batching entirely; every Write becomes one immediate
//     WriteChunk (legacy v0.2.x behavior).
//
// Has no effect on WriteChunk() — that path always sends immediately and
// returns a result.
func WithBatchSize(n int64) WriterOption {
	return func(o *writerOptions) {
		o.batchSize = n
	}
}

// =============================================================================
// Writer
// =============================================================================

// Writer provides chunked writing to an output.
type Writer struct {
	client         pb.DataGatewayClient
	httpClient     *http.Client
	writerID       string
	httpEndpoint   string // HTTP endpoint for data transfer (empty = use gRPC)
	bucket         string // Resolved bucket name
	table          string // Table name
	inputFormat    pb.DataFormat
	inferredSchema *pb.Schema
	totalRows      int64
	limitReached   bool // sticky: some response said the table's preview cap is full

	// Write-call batching state. See WithBatchSize for semantics.
	// `batchThreshold == 0` means batching is disabled (legacy behavior:
	// every Write becomes one immediate WriteChunk).
	batchBuffer    []byte
	batchThreshold int64

	// Per-writer accounting for debug reporting. Surfaced via WriterStats
	// so components can log a one-liner at Close confirming batching was
	// active and at what amplification factor.
	statsWriteCalls      int64 // user-visible Write() calls
	statsWriteChunkCalls int64 // user-visible WriteChunk() calls
	statsUnderlyingPosts int64 // actual HTTP/gRPC roundtrips dispatched
	statsBytesIn         int64 // total bytes received via Write/WriteChunk
	statsBytesOutOnFlush int64 // total bytes shipped via underlying writes
}

// WriterStats is a snapshot of SDK-side activity for one Writer. Cheap
// to obtain at any time; intended for end-of-run logging in components.
// The writes/underlying_posts ratio is the headline tell for whether
// batching activated (writes >> posts when threshold > 0).
type WriterStats struct {
	WriteCalls        int64 // number of Write() calls
	WriteChunkCalls   int64 // number of WriteChunk() calls
	UnderlyingPosts   int64 // actual HTTP/gRPC roundtrips dispatched
	BytesAccepted     int64 // total bytes the caller submitted
	BytesShipped      int64 // total bytes shipped to the gateway
	BatchThreshold    int64 // configured batch flush threshold (0 = disabled)
	PendingBatchBytes int64 // bytes still buffered, not yet shipped
}

// Stats returns a snapshot of this writer's per-call accounting. Safe to
// call concurrently with single-goroutine usage of the writer; the SDK
// does not add a mutex for these counters (matches the existing
// no-mutex convention).
func (w *Writer) Stats() WriterStats {
	return WriterStats{
		WriteCalls:        w.statsWriteCalls,
		WriteChunkCalls:   w.statsWriteChunkCalls,
		UnderlyingPosts:   w.statsUnderlyingPosts,
		BytesAccepted:     w.statsBytesIn,
		BytesShipped:      w.statsBytesOutOnFlush,
		BatchThreshold:    w.batchThreshold,
		PendingBatchBytes: int64(len(w.batchBuffer)),
	}
}

// OpenWriter opens a writer for a declared output. table is the alias of an
// outputs entry, <bucket>.<table>, or a table name that names one output: the
// only table entry of that name without an alias, else a table of the only
// bucket entry.
func (c *Client) OpenWriter(ctx context.Context, table string, opts ...WriterOption) (*Writer, error) {
	return c.OpenWriterToBucket(ctx, "", table, opts...)
}

// OpenWriterToBucket opens a writer for a table of a specific bucket. With an
// empty bucket it is OpenWriter.
func (c *Client) OpenWriterToBucket(ctx context.Context, bucket, table string, opts ...WriterOption) (*Writer, error) {
	// Apply options
	options := &writerOptions{
		format: pb.DataFormat_FORMAT_CSV, // Default to CSV
	}
	for _, opt := range opts {
		opt(options)
	}

	// Resolve the batch threshold. See WithBatchSize for the encoding.
	var batchThreshold int64
	switch {
	case options.batchSize == 0:
		batchThreshold = defaultBatchSize // batching ON, default size
	case options.batchSize > 0:
		batchThreshold = options.batchSize // batching ON, custom size
	default:
		batchThreshold = 0 // batching OFF (legacy behavior)
	}
	// Hard override for self-framing formats: Arrow IPC chunks each
	// carry a schema header + record + EOS marker. Concatenating two
	// IPC streams into one HTTP body produces invalid IPC — the
	// gateway's ArrowIPCAdapter.Parse reads the first stream's records,
	// stops at the first EOS, and silently discards everything after.
	// On the gen-big-pipeline write benchmark this dropped exactly half
	// the rows (5M generated → 2,501,440 committed) because the
	// 1 MiB default batchSize fit ~2 IPC chunks per POST.
	//
	// Other formats are append-safe (JSONL: newline-separated; CSV:
	// row-separated text; raw parquet bytes get one-chunk-per-Write
	// from typical callers). For Arrow IPC, force batching off
	// regardless of WithBatchSize so callers can't accidentally
	// re-enable it.
	if options.format == pb.DataFormat_FORMAT_ARROW_IPC {
		batchThreshold = 0
	}

	req := &pb.OpenWriterRequest{
		Bucket:      bucket,
		Table:       table,
		InputFormat: options.format,
		Schema:      options.schema,
	}

	resp, err := c.client.OpenWriter(ctx, req)
	if err != nil {
		return nil, fmt.Errorf("failed to open writer: %w", err)
	}

	w := &Writer{
		client:         c.client,
		httpClient:     c.httpClient,
		writerID:       resp.WriterId,
		httpEndpoint:   c.fixHTTPEndpoint(resp.HttpEndpoint),
		bucket:         resp.Bucket,
		table:          resp.Table,
		inputFormat:    options.format,
		inferredSchema: resp.InferredSchema,
		batchThreshold: batchThreshold,
	}
	if batchThreshold > 0 {
		// Pre-size the accumulator at the threshold so we don't pay
		// growth-by-doubling overhead during normal operation.
		w.batchBuffer = make([]byte, 0, batchThreshold)
	}
	return w, nil
}

// Bucket returns the resolved bucket name.
func (w *Writer) Bucket() string {
	return w.bucket
}

// Table returns the table name.
func (w *Writer) Table() string {
	return w.table
}

// HTTPEndpoint returns the writer's HTTP write endpoint, or empty string
// when only gRPC is available (no HTTP server attached to this gateway
// instance, e.g. unit tests). Components that can use HTTP directly
// (e.g. DuckDB COPY TO) prefer the HTTP endpoint over the gRPC chunked
// path.
func (w *Writer) HTTPEndpoint() string {
	return w.httpEndpoint
}

// WriteResult holds the result of a write operation.
type WriteResult struct {
	RowsAccepted   int64
	BufferSize     int64
	InferredSchema *pb.Schema
	// LimitReached is true when the gateway reports the table's preview row
	// cap is full; later chunks are dropped (rows_accepted 0).
	LimitReached bool
}

// LimitReached reports whether any response so far said this table's preview
// row cap is full. Sticky. It is an accessor, not an error, so Arrow sinks
// don't treat it as a failed write; a producer should stop and exit 0.
func (w *Writer) LimitReached() bool { return w.limitReached }

// WriteChunk writes a chunk of data immediately and returns the gateway's
// per-call result (rows accepted, buffer size, inferred schema).
//
// If a Write() batch is pending, it is flushed first so the gateway sees
// chunks in the order they were submitted. The result returned describes
// only THIS WriteChunk's data, not the pending-batch flush.
//
// If HTTP endpoint is available, uses HTTP for data transfer (no size limit).
// Falls back to gRPC if HTTP endpoint is empty.
func (w *Writer) WriteChunk(ctx context.Context, data []byte) (*WriteResult, error) {
	w.statsWriteChunkCalls++
	w.statsBytesIn += int64(len(data))
	// Preserve call order: any data the caller already gave us via
	// Write() must reach the gateway before this explicit chunk.
	if err := w.flushBatchLocked(ctx); err != nil {
		return nil, fmt.Errorf("flush pending Write batch: %w", err)
	}
	return w.writeChunkImmediate(ctx, data)
}

// writeChunkImmediate sends data without consulting the batch buffer.
// Used by WriteChunk (after flushing) and by flushBatchLocked itself.
func (w *Writer) writeChunkImmediate(ctx context.Context, data []byte) (*WriteResult, error) {
	w.statsUnderlyingPosts++
	w.statsBytesOutOnFlush += int64(len(data))
	if w.httpEndpoint != "" {
		return w.writeChunkHTTP(ctx, data)
	}
	return w.writeChunkGRPC(ctx, data)
}

// writeChunkHTTP writes data via HTTP POST (no size limit).
func (w *Writer) writeChunkHTTP(ctx context.Context, data []byte) (*WriteResult, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, w.httpEndpoint, bytes.NewReader(data))
	if err != nil {
		return nil, fmt.Errorf("failed to create HTTP request: %w", err)
	}

	// Set Content-Type based on input format
	req.Header.Set("Content-Type", dataFormatToContentType(w.inputFormat))

	resp, err := w.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("HTTP write failed: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, err := io.ReadAll(resp.Body)
		if err != nil {
			// A cut-off answer says nothing about the data: retry.
			return nil, fmt.Errorf("HTTP write failed: %s, reading the answer: %w", resp.Status, err)
		}
		return nil, fmt.Errorf("HTTP write failed: %w", &refusedChunk{status: resp.StatusCode, text: resp.Status, body: body})
	}

	// Parse JSON response
	var httpResp struct {
		RowsAccepted    int64      `json:"rows_accepted"`
		BufferSizeBytes int64      `json:"buffer_size_bytes"`
		InferredSchema  *pb.Schema `json:"inferred_schema,omitempty"`
		LimitReached    bool       `json:"limit_reached,omitempty"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&httpResp); err != nil {
		return nil, fmt.Errorf("failed to parse HTTP response: %w", err)
	}

	w.totalRows += httpResp.RowsAccepted
	if httpResp.LimitReached {
		w.limitReached = true
	}

	// Update inferred schema if provided
	if httpResp.InferredSchema != nil && w.inferredSchema == nil {
		w.inferredSchema = httpResp.InferredSchema
	}

	return &WriteResult{
		RowsAccepted:   httpResp.RowsAccepted,
		BufferSize:     httpResp.BufferSizeBytes,
		InferredSchema: httpResp.InferredSchema,
		LimitReached:   httpResp.LimitReached,
	}, nil
}

// writeChunkGRPC writes data via gRPC (4MB limit).
func (w *Writer) writeChunkGRPC(ctx context.Context, data []byte) (*WriteResult, error) {
	resp, err := w.client.WriteChunk(ctx, &pb.WriteChunkRequest{
		WriterId: w.writerID,
		Data:     data,
	})
	if err != nil {
		return nil, fmt.Errorf("write chunk failed: %w", err)
	}

	w.totalRows += resp.RowsAccepted
	if resp.LimitReached {
		w.limitReached = true
	}

	// Update inferred schema if provided
	if resp.InferredSchema != nil && w.inferredSchema == nil {
		w.inferredSchema = resp.InferredSchema
	}

	return &WriteResult{
		RowsAccepted:   resp.RowsAccepted,
		BufferSize:     resp.BufferSizeBytes,
		InferredSchema: resp.InferredSchema,
		LimitReached:   resp.LimitReached,
	}, nil
}

// dataFormatToContentType converts DataFormat to HTTP Content-Type.
func dataFormatToContentType(f pb.DataFormat) string {
	switch f {
	case pb.DataFormat_FORMAT_CSV:
		return "text/csv"
	case pb.DataFormat_FORMAT_JSON:
		return "application/json"
	case pb.DataFormat_FORMAT_JSONL:
		return "application/x-ndjson"
	case pb.DataFormat_FORMAT_PARQUET:
		return "application/vnd.apache.parquet"
	case pb.DataFormat_FORMAT_ARROW_IPC:
		return "application/vnd.apache.arrow.stream"
	default:
		return "application/octet-stream"
	}
}

// Write is the row-at-a-time / streaming convenience method. It does not
// return per-call results; callers that need them should use WriteChunk.
//
// By default Write batches: bytes are appended to a per-writer accumulator
// and the gateway only sees a WriteChunk when the accumulator reaches the
// batch threshold (1 MiB by default; see WithBatchSize). This collapses
// row-at-a-time HTTP traffic by ~1000x for the common case of one row per
// Write call. To opt out, open the writer with `WithBatchSize(-1)` — every
// Write becomes one immediate WriteChunk (the legacy v0.2.x behavior).
//
// The accumulator is drained on every:
//   - threshold cross (this method)
//   - WriteChunk call (to preserve call order)
//   - Flush call (explicit)
//   - Close call (final flush)
func (w *Writer) Write(ctx context.Context, data []byte) error {
	w.statsWriteCalls++
	w.statsBytesIn += int64(len(data))
	if w.batchThreshold <= 0 {
		// Batching disabled — legacy semantics.
		_, err := w.writeChunkImmediate(ctx, data)
		return err
	}

	w.batchBuffer = append(w.batchBuffer, data...)
	if int64(len(w.batchBuffer)) >= w.batchThreshold {
		return w.flushBatchLocked(ctx)
	}
	return nil
}

// Flush forces any pending Write-batched data to the gateway immediately.
// No-op when batching is disabled or the accumulator is empty. Useful for
// callers that want to checkpoint progress without closing the writer.
func (w *Writer) Flush(ctx context.Context) error {
	return w.flushBatchLocked(ctx)
}

// flushBatchLocked sends the currently-buffered Write payload as a single
// WriteChunk. Name reflects the intent that the writer is single-threaded —
// the SDK does not add a mutex (matches the existing convention). If a
// component shares a Writer across goroutines it must serialize access
// externally (same requirement as before this PR).
func (w *Writer) flushBatchLocked(ctx context.Context) error {
	if len(w.batchBuffer) == 0 {
		return nil
	}
	// Hand the underlying slice to writeChunkImmediate; the HTTP/gRPC
	// path makes a copy (gRPC marshaler does, http.NewRequest's bytes.Reader
	// holds a reference until response). We zero-length the slice header
	// after the call so the next Write reuses the same allocation.
	if _, err := w.writeChunkImmediate(ctx, w.batchBuffer); err != nil {
		return err
	}
	w.batchBuffer = w.batchBuffer[:0]
	return nil
}

// CloseResult holds the result of closing a writer.
type CloseResult struct {
	TotalRows    int64
	TotalBytes   int64
	FilesWritten int32
}

// Close flushes the writer and uploads the last of its files. It commits
// nothing: the rows become visible with Client.Commit, which fails unless
// every writer was closed without an error. Close every writer before Commit,
// also one that wrote no rows (with write mode replace it empties the table).
// The counts returned are of the files uploaded, not committed.
func (w *Writer) Close(ctx context.Context) (*CloseResult, error) {
	return w.CloseWithExternalFiles(ctx, nil)
}

// ExternalFile describes a data file written directly to storage by the component.
type ExternalFile struct {
	// Path is either:
	//   - a relative filename (e.g. "data.parquet") — DataGateway joins it with the
	//     production table's basePath to form the full storage URL, or
	//   - an absolute storage URL (e.g. "s3://bucket/prefix/data.parquet",
	//     "file:///path/to/data.parquet") — DataGateway uses it verbatim. Use this
	//     when the file lives at a different location than the production prefix
	//     (e.g. a workspace scratch prefix for sql-transform).
	Path      string
	RowCount  int64 // Number of rows in this file
	SizeBytes int64 // File size in bytes (0 if unknown)
}

// CloseWithExternalFiles closes the writer and provides metadata for files written directly to storage.
// This is used when components bypass the DataGateway's buffering and write files directly (e.g., DuckDB).
func (w *Writer) CloseWithExternalFiles(ctx context.Context, externalFiles []ExternalFile) (*CloseResult, error) {
	// Drain any pending Write-batched data before closing. Otherwise the
	// gateway would finish the files without seeing the tail of the stream.
	if err := w.flushBatchLocked(ctx); err != nil {
		return nil, fmt.Errorf("flush pending Write batch on close: %w", err)
	}

	req := &pb.CloseWriterRequest{
		WriterId: w.writerID,
	}

	// Convert external files to proto format
	if len(externalFiles) > 0 {
		req.ExternalFiles = make([]*pb.ExternalDataFile, len(externalFiles))
		for i, ef := range externalFiles {
			req.ExternalFiles[i] = &pb.ExternalDataFile{
				Path:      ef.Path,
				RowCount:  ef.RowCount,
				SizeBytes: ef.SizeBytes,
			}
		}
	}

	resp, err := w.client.CloseWriter(ctx, req)
	if err != nil {
		return nil, fmt.Errorf("close writer failed: %w", err)
	}

	return &CloseResult{
		TotalRows:    resp.TotalRows,
		TotalBytes:   resp.TotalBytes,
		FilesWritten: resp.FilesWritten,
	}, nil
}

// Schema returns the schema (inferred or provided).
func (w *Writer) Schema() *pb.Schema {
	return w.inferredSchema
}

// =============================================================================
// Reader Options
// =============================================================================

// ReaderOption configures a Reader.
type ReaderOption func(*readerOptions)

type readerOptions struct {
	format pb.DataFormat
}

// WithOutputFormat sets the output format for the reader.
// This tells the gateway what format to convert the data to.
func WithOutputFormat(f pb.DataFormat) ReaderOption {
	return func(o *readerOptions) {
		o.format = f
	}
}

// =============================================================================
// Reader
// =============================================================================

// Reader provides chunked reading from an input. Read it until io.EOF: asking for
// more after the last chunk says that every chunk was processed, and only then
// does an input in read.mode new count as read. Chunk.IsLast is not enough, nor
// is Close.
type Reader struct {
	client       pb.DataGatewayClient
	httpClient   *http.Client
	readerID     string
	httpEndpoint string // HTTP endpoint for data transfer (empty = use gRPC)
	bucket       string // Bucket name
	table        string // Table name
	stream       pb.DataGateway_ReadChunkClient
	schema       *pb.Schema
	snapshots    *pb.SnapshotRange // read.mode new only
	refresh      bool
	isLast       bool  // Track if last chunk received via HTTP
	rows         int64 // of the chunks received
}

// OpenReader opens a reader for a declared input table. With an empty bucket,
// table is resolved against the inputs the way OpenWriter resolves its table
// against the outputs, so it can be an alias.
func (c *Client) OpenReader(ctx context.Context, bucket, table string, opts ...ReaderOption) (*Reader, error) {
	// Apply options
	options := &readerOptions{
		format: pb.DataFormat_FORMAT_CSV, // Default to CSV
	}
	for _, opt := range opts {
		opt(options)
	}

	req := &pb.OpenReaderRequest{
		Bucket:       bucket,
		Table:        table,
		OutputFormat: options.format,
	}

	resp, err := c.client.OpenReader(ctx, req)
	if err != nil {
		return nil, fmt.Errorf("failed to open reader: %w", err)
	}

	httpEndpoint := c.fixHTTPEndpoint(resp.HttpEndpoint)
	reader := &Reader{
		client:       c.client,
		httpClient:   c.httpClient,
		readerID:     resp.ReaderId,
		httpEndpoint: httpEndpoint,
		bucket:       resp.Bucket,
		table:        resp.Table,
		schema:       resp.Schema,
		snapshots:    resp.Range,
		refresh:      resp.FullRefresh,
	}

	// Only start gRPC stream if no HTTP endpoint available
	if httpEndpoint == "" {
		stream, err := c.client.ReadChunk(ctx, &pb.ReadChunkRequest{ReaderId: resp.ReaderId})
		if err != nil {
			return nil, fmt.Errorf("failed to start reading: %w", err)
		}
		reader.stream = stream
	}

	return reader, nil
}

// Bucket returns the bucket name.
func (r *Reader) Bucket() string {
	return r.bucket
}

// Table returns the table name.
func (r *Reader) Table() string {
	return r.table
}

// Range returns which of the table's snapshots an input in read.mode new reads:
// the rows added after from, which is 0 for the whole table, up to and with to.
// ok is false for an input in another mode.
func (r *Reader) Range() (from, to int64, ok bool) {
	return r.snapshots.GetFromSnapshotId(), r.snapshots.GetToSnapshotId(), r.snapshots != nil
}

// Refresh reports that the component starts over: its inputs in read.mode new
// are read in full again and its append outputs are replaced. Drop whatever was
// kept from earlier runs. It is false on the first run.
//
// Read every reader of an input in read.mode new to io.EOF: Commit fails
// otherwise.
func (r *Reader) Refresh() bool { return r.refresh }

// HTTPEndpoint returns the reader's HTTP read endpoint, or empty string
// when only gRPC is available. Note: each GET to the endpoint returns
// ONE chunk (the gateway's reader-id is server-stateful), so callers
// cannot point engines like DuckDB's httpfs at the endpoint as if it
// were a single static parquet URL — use NextChunk() instead.
func (r *Reader) HTTPEndpoint() string {
	return r.httpEndpoint
}

// Schema returns the data schema.
func (r *Reader) Schema() *pb.Schema {
	return r.schema
}

// ColumnNames returns the column names for convenience.
func (r *Reader) ColumnNames() []string {
	if r.schema == nil {
		return nil
	}
	names := make([]string, len(r.schema.Columns))
	for i, col := range r.schema.Columns {
		names[i] = col.Name
	}
	return names
}

// Chunk represents a chunk of data.
type Chunk struct {
	Data   []byte
	Format pb.DataFormat
	Rows   int64
	IsLast bool
}

// NextChunk reads the next chunk of data. Returns io.EOF when done, which also
// tells the gateway that all chunks before were processed.
func (r *Reader) NextChunk() (*Chunk, error) {
	// Use HTTP if endpoint is available
	if r.httpEndpoint != "" {
		return r.nextChunkHTTP()
	}

	// Fall back to gRPC
	return r.nextChunkGRPC()
}

// nextChunkHTTP reads next chunk via HTTP GET.
func (r *Reader) nextChunkHTTP() (*Chunk, error) {
	var data bytes.Buffer
	chunk, err := r.fetchChunk(context.Background(), &data)
	if err != nil {
		return nil, err
	}
	chunk.Data = data.Bytes()
	return chunk, nil
}

// NextChunkTo is NextChunk that writes the chunk's data to w, without holding it
// in memory when the gateway serves HTTP, and returns its size. Call it again
// only once what was written is safe: at the end that returns io.EOF and tells
// the gateway so. An empty last chunk is io.EOF at once.
func (r *Reader) NextChunkTo(ctx context.Context, w io.Writer) (int64, error) {
	if r.httpEndpoint == "" {
		chunk, err := r.nextChunkGRPC()
		if err != nil {
			return 0, err
		}
		n, err := w.Write(chunk.Data)
		if err != nil {
			r.rows -= chunk.Rows // lost: the read cannot be acknowledged
		}
		return int64(n), err
	}
	n := &countingWriter{w: w}
	_, err := r.fetchChunk(ctx, n)
	return n.n, err
}

type countingWriter struct {
	w io.Writer
	n int64
}

func (c *countingWriter) Write(p []byte) (int, error) {
	n, err := c.w.Write(p)
	c.n += int64(n)
	return n, err
}

// fetchChunk GETs the next chunk and copies its data to w. After the last one,
// and when that has no data, it acknowledges the read and returns io.EOF.
func (r *Reader) fetchChunk(ctx context.Context, w io.Writer) (*Chunk, error) {
	if r.isLast {
		return nil, r.eof(ctx)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, r.httpEndpoint, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to create HTTP request: %w", err)
	}

	resp, err := r.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("HTTP read failed: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return nil, fmt.Errorf("HTTP read failed: %s - %s", resp.Status, string(body))
	}

	chunk := &Chunk{IsLast: resp.Header.Get("X-Datuplet-Is-Last") == "true"}
	fmt.Sscanf(resp.Header.Get("X-Datuplet-Rows"), "%d", &chunk.Rows)

	n, err := io.Copy(w, resp.Body)
	if err != nil {
		return nil, fmt.Errorf("failed to read HTTP response body: %w", err)
	}

	r.rows += chunk.Rows
	r.isLast = chunk.IsLast
	if n == 0 && chunk.IsLast {
		return nil, r.eof(ctx)
	}
	return chunk, nil
}

// ackTimeout bounds the acknowledgement of a read.
const ackTimeout = 30 * time.Second

// eof ends the read: it tells the gateway that every chunk was received and
// processed, and returns io.EOF, or why the read does not count. Only an input in
// read.mode new needs that.
func (r *Reader) eof(ctx context.Context) error {
	if r.snapshots == nil {
		return io.EOF
	}
	ctx, cancel := context.WithTimeout(ctx, ackTimeout)
	defer cancel()
	if _, err := r.client.AckReader(ctx, &pb.AckReaderRequest{ReaderId: r.readerID, Rows: r.rows}); err != nil {
		return fmt.Errorf("acknowledge the read: %w", err)
	}
	return io.EOF
}

// nextChunkGRPC reads next chunk via gRPC stream.
func (r *Reader) nextChunkGRPC() (*Chunk, error) {
	chunk, err := r.stream.Recv()
	if err == io.EOF {
		return nil, r.eof(context.Background())
	}
	if err != nil {
		return nil, fmt.Errorf("read error: %w", err)
	}
	r.rows += chunk.RowsInChunk

	return &Chunk{
		Data:   chunk.Data,
		Format: chunk.Format,
		Rows:   chunk.RowsInChunk,
		IsLast: chunk.IsLast,
	}, nil
}

// Close closes the reader. It does not acknowledge the read, see Reader.
func (r *Reader) Close(ctx context.Context) error {
	_, err := r.client.CloseReader(ctx, &pb.CloseReaderRequest{ReaderId: r.readerID})
	return err
}

// =============================================================================
// Commit
// =============================================================================

// CommitResult holds the result of a commit operation.
type CommitResult struct {
	Success bool
	Error   string
	Buckets []BucketResult
}

// BucketResult holds the result for a single bucket.
type BucketResult struct {
	Bucket  string
	Success bool
	Tables  []TableResult
	Error   string
}

// TableResult holds the result for a single table.
type TableResult struct {
	Bucket     string
	Table      string
	Success    bool
	SnapshotID int64
	FilesAdded int32
	RowsAdded  int64
	BytesAdded int64
	Error      string
}

// FailureDetail renders every error the gateway reported for a failed commit
// into one actionable line, so a component never has to say just "commit
// returned failure" and leave the operator with nothing to act on.
//
// Why this walks all three levels: the top-level Error names the tables that
// failed and those already committed; the real reason (an iceberg schema
// conflict, a 409, a credential error) is only in the per-table error. The
// gateway leaves the per-bucket Error empty.
//
// Returns "" only when nothing failed and nothing was reported; callers should
// treat an empty string as "no detail available" rather than "no failure".
func (r *CommitResult) FailureDetail() string {
	if r == nil {
		return ""
	}
	var parts []string
	if r.Error != "" {
		parts = append(parts, r.Error)
	}
	for _, b := range r.Buckets {
		if b.Error != "" {
			parts = append(parts, fmt.Sprintf("bucket %s: %s", b.Bucket, b.Error))
		}
		for _, t := range b.Tables {
			if t.Error != "" {
				parts = append(parts, fmt.Sprintf("%s.%s: %s", t.Bucket, t.Table, t.Error))
			}
		}
	}
	return strings.Join(parts, "; ")
}

// Commit ends the writing and commits everything written, one snapshot per
// table; nothing is committed before it. It returns when every table is
// committed or has failed. Call it once, after closing every writer: a writer
// that was not closed or that lost a chunk fails it (FailedPrecondition) and
// nothing is committed. Afterwards the gateway takes no more writes.
//
// Tables are committed independently. When some fail, Success is false and
// Buckets tells which were committed; exit non-zero then. A component that
// fails earlier must exit without calling Commit.
func (c *Client) Commit(ctx context.Context) (*CommitResult, error) {
	resp, err := c.client.Commit(ctx, &pb.CommitRequest{})
	if err != nil {
		return nil, fmt.Errorf("commit failed: %w", err)
	}

	result := &CommitResult{
		Success: resp.Success,
		Error:   resp.Error,
	}

	for _, b := range resp.Buckets {
		bucketResult := BucketResult{
			Bucket:  b.Bucket,
			Success: b.Status == pb.BucketCommitResult_STATUS_COMMITTED,
			Error:   b.Error,
		}
		for _, t := range b.Tables {
			bucketResult.Tables = append(bucketResult.Tables, TableResult{
				Bucket:     t.Bucket,
				Table:      t.Table,
				Success:    t.Status == pb.TableCommitResult_STATUS_COMMITTED,
				SnapshotID: t.SnapshotId,
				FilesAdded: t.FilesAdded,
				RowsAdded:  t.RowsAdded,
				BytesAdded: t.BytesAdded,
				Error:      t.Error,
			})
		}
		result.Buckets = append(result.Buckets, bucketResult)
	}
	return result, nil
}

// =============================================================================
// Compaction
// =============================================================================

// CompactOptions tunes Compact. Zero values take the gateway defaults
// (TargetFileSizeBytes: the pipeline's gateway target_file_size).
type CompactOptions struct {
	TargetFileSizeBytes int64
	MinInputFiles       int
	MaxInputFiles       int
	DryRun              bool
}

// CompactResult reports one compaction. Status is COMPACTED,
// ALREADY_COMMITTED, NOTHING_TO_DO, SUPERSEDED or DRY_RUN.
type CompactResult struct {
	Status                                            string
	FilesBefore, FilesRemoved, FilesAdded, FilesAfter int
	FilesSkipped, FilesDeferred, Groups               int
	BytesBefore, BytesAfter                           int64
	SnapshotBefore, SnapshotAfter                     int64
	Duration                                          time.Duration
}

// Compact compacts bucket.table, which must be one of the component's
// explicitly declared output tables. It can run for a long time and sets no
// deadline of its own; the returned error carries the gRPC status code.
func (c *Client) Compact(ctx context.Context, bucket, table string, opts CompactOptions) (*CompactResult, error) {
	resp, err := c.client.CompactTable(ctx, &pb.CompactTableRequest{
		Bucket:              bucket,
		Table:               table,
		TargetFileSizeBytes: opts.TargetFileSizeBytes,
		MinInputFiles:       int32(opts.MinInputFiles),
		MaxInputFiles:       int32(opts.MaxInputFiles),
		DryRun:              opts.DryRun,
	})
	if err != nil {
		return nil, fmt.Errorf("compact %s.%s failed: %w", bucket, table, err)
	}
	return &CompactResult{
		Status:         resp.Status,
		FilesBefore:    int(resp.FilesBefore),
		FilesRemoved:   int(resp.FilesRemoved),
		FilesAdded:     int(resp.FilesAdded),
		FilesAfter:     int(resp.FilesAfter),
		FilesSkipped:   int(resp.FilesSkipped),
		FilesDeferred:  int(resp.FilesDeferred),
		Groups:         int(resp.Groups),
		BytesBefore:    resp.BytesBefore,
		BytesAfter:     resp.BytesAfter,
		SnapshotBefore: resp.SnapshotBefore,
		SnapshotAfter:  resp.SnapshotAfter,
		Duration:       time.Duration(resp.DurationMs) * time.Millisecond,
	}, nil
}

// RewriteManifestsOptions tunes RewriteManifests. Zero TargetManifestSizeBytes
// takes the gateway default (8 MiB).
type RewriteManifestsOptions struct {
	TargetManifestSizeBytes int64
	DryRun                  bool
}

// RewriteManifestsResult reports one manifest rewrite. Status is REWRITTEN,
// NOTHING_TO_DO or DRY_RUN.
type RewriteManifestsResult struct {
	Status          string
	ManifestsBefore int
	ManifestsAfter  int
	SnapshotBefore  int64
	SnapshotAfter   int64
	Duration        time.Duration
}

// RewriteManifests merges the manifests of one explicitly declared output
// table. Only iceberg-maintenance stages are served; others get
// PermissionDenied.
func (c *Client) RewriteManifests(ctx context.Context, bucket, table string, opts RewriteManifestsOptions) (*RewriteManifestsResult, error) {
	resp, err := c.client.RewriteManifests(ctx, &pb.RewriteManifestsRequest{
		Bucket:                  bucket,
		Table:                   table,
		TargetManifestSizeBytes: opts.TargetManifestSizeBytes,
		DryRun:                  opts.DryRun,
	})
	if err != nil {
		return nil, fmt.Errorf("rewrite manifests %s.%s failed: %w", bucket, table, err)
	}
	return &RewriteManifestsResult{
		Status:          resp.Status,
		ManifestsBefore: int(resp.ManifestsBefore),
		ManifestsAfter:  int(resp.ManifestsAfter),
		SnapshotBefore:  resp.SnapshotBefore,
		SnapshotAfter:   resp.SnapshotAfter,
		Duration:        time.Duration(resp.DurationMs) * time.Millisecond,
	}, nil
}

// ExpireOptions tunes ExpireSnapshots. Zero values take the gateway defaults
// (OlderThanHours 168, RetainLast 10); the gateway enforces floors.
type ExpireOptions struct {
	OlderThanHours int
	RetainLast     int
	DryRun         bool
}

// ExpireResult reports one snapshot expiry. Status is EXPIRED,
// EXPIRED_PARTIAL, NOTHING_TO_DO, DRY_RUN or "SKIPPED: <reason>". FilesLeft is
// -1 when unknown.
type ExpireResult struct {
	Status           string
	SnapshotsExpired int
	FilesDeleted     int
	BytesDeleted     int64
	FilesLeft        int
	CurrentSnapshot  int64
	Duration         time.Duration
}

// ExpireSnapshots expires old snapshots of one explicitly declared output
// table and deletes the files only they referenced.
func (c *Client) ExpireSnapshots(ctx context.Context, bucket, table string, opts ExpireOptions) (*ExpireResult, error) {
	resp, err := c.client.ExpireSnapshots(ctx, &pb.ExpireSnapshotsRequest{
		Bucket:         bucket,
		Table:          table,
		OlderThanHours: int32(opts.OlderThanHours),
		RetainLast:     int32(opts.RetainLast),
		DryRun:         opts.DryRun,
	})
	if err != nil {
		return nil, fmt.Errorf("expire snapshots %s.%s failed: %w", bucket, table, err)
	}
	return &ExpireResult{
		Status:           resp.Status,
		SnapshotsExpired: int(resp.SnapshotsExpired),
		FilesDeleted:     int(resp.FilesDeleted),
		BytesDeleted:     resp.BytesDeleted,
		FilesLeft:        int(resp.FilesLeft),
		CurrentSnapshot:  resp.CurrentSnapshot,
		Duration:         time.Duration(resp.DurationMs) * time.Millisecond,
	}, nil
}

// OrphanOptions tunes DeleteOrphanFiles. Zero values take the gateway
// defaults (OlderThanHours 72, MaxFiles 10000); the gateway enforces floors.
type OrphanOptions struct {
	OlderThanHours int
	MaxFiles       int
	DryRun         bool
}

// OrphanResult reports one orphan cleanup. Status is DELETED, NOTHING_TO_DO
// or DRY_RUN.
type OrphanResult struct {
	Status       string
	OrphanFiles  int
	OrphanBytes  int64
	FilesDeleted int
	Duration     time.Duration
}

// DeleteOrphanFiles deletes unreferenced files under one explicitly declared
// output table's location.
func (c *Client) DeleteOrphanFiles(ctx context.Context, bucket, table string, opts OrphanOptions) (*OrphanResult, error) {
	resp, err := c.client.DeleteOrphanFiles(ctx, &pb.DeleteOrphanFilesRequest{
		Bucket:         bucket,
		Table:          table,
		OlderThanHours: int32(opts.OlderThanHours),
		MaxFiles:       int32(opts.MaxFiles),
		DryRun:         opts.DryRun,
	})
	if err != nil {
		return nil, fmt.Errorf("delete orphan files %s.%s failed: %w", bucket, table, err)
	}
	return &OrphanResult{
		Status:       resp.Status,
		OrphanFiles:  int(resp.OrphanFiles),
		OrphanBytes:  resp.OrphanBytes,
		FilesDeleted: int(resp.FilesDeleted),
		Duration:     time.Duration(resp.DurationMs) * time.Millisecond,
	}, nil
}

// =============================================================================
// Logging
// =============================================================================

// Log sends a log message to the gateway.
func (c *Client) Log(ctx context.Context, level, message string) error {
	_, err := c.client.Log(ctx, &pb.LogRequest{
		Level:   level,
		Message: message,
	})
	return err
}

// LogFields sends a log message with structured fields to the gateway.
func (c *Client) LogFields(ctx context.Context, level, message string, fields map[string]string) error {
	_, err := c.client.Log(ctx, &pb.LogRequest{
		Level:   level,
		Message: message,
		Fields:  fields,
	})
	return err
}

// Convenience log methods

// Debug logs a debug message.
func (c *Client) Debug(ctx context.Context, message string) error {
	return c.Log(ctx, "DEBUG", message)
}

// Info logs an info message.
func (c *Client) Info(ctx context.Context, message string) error {
	return c.Log(ctx, "INFO", message)
}

// Warn logs a warning message.
func (c *Client) Warn(ctx context.Context, message string) error {
	return c.Log(ctx, "WARN", message)
}

// Error logs an error message.
func (c *Client) Error(ctx context.Context, message string) error {
	return c.Log(ctx, "ERROR", message)
}

// =============================================================================
// Lifecycle
// =============================================================================

// Close closes the client connection.
func (c *Client) Close() error {
	return c.conn.Close()
}

// =============================================================================
// Testing helpers
// =============================================================================

// TestingT is a minimal subset of *testing.T used by NewWithDialer so the
// SDK can stay test-framework-agnostic. *testing.T satisfies it.
type TestingT interface {
	Fatalf(format string, args ...interface{})
}

// NewWithDialer is like New but uses the provided dialer (typically a
// bufconn listener) and skips the GetConfig fetch. Production callers
// should use New() instead — this is intended for in-process tests of
// SDK plumbing (the sdk/go/arrow sub-module wraps a bufconn-backed
// gateway in tests, for example).
func NewWithDialer(t TestingT, dialer func(ctx context.Context, addr string) (net.Conn, error)) *Client {
	// grpc.NewClient is stricter about target syntax than the legacy
	// grpc.Dial — bufconn-style targets must include an explicit
	// resolver scheme, hence "passthrough:///bufnet".
	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(dialer),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(maxCallRecvMsgSize)),
	)
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	return &Client{
		conn:       conn,
		client:     pb.NewDataGatewayClient(conn),
		httpClient: &http.Client{},
	}
}

// OpenGRPCReadChunk opens a gRPC server-streaming ReadChunk. Used by the
// sdk/go/arrow sub-module. Always uses gRPC (ignoring any HTTP endpoint),
// because the arrow IPC stream isn't compatible with the HTTP one-chunk-per-GET
// shape. If OpenReader already pre-opened a stream (httpEndpoint == ""),
// hand that one over rather than opening a redundant second stream. The end of
// the stream acknowledges the read, as in NextChunk: call Recv again only once
// the chunk before is processed.
func (r *Reader) OpenGRPCReadChunk(ctx context.Context) (pb.DataGateway_ReadChunkClient, error) {
	if r.stream != nil {
		s := r.stream
		r.stream = nil
		return &ackedStream{s, r}, nil
	}
	s, err := r.client.ReadChunk(ctx, &pb.ReadChunkRequest{ReaderId: r.readerID})
	if err != nil {
		return nil, err
	}
	return &ackedStream{s, r}, nil
}

// ackedStream acknowledges the read when the stream ends.
type ackedStream struct {
	pb.DataGateway_ReadChunkClient
	r *Reader
}

func (s *ackedStream) Recv() (*pb.DataChunk, error) {
	chunk, err := s.DataGateway_ReadChunkClient.Recv()
	if err == io.EOF {
		return nil, s.r.eof(context.Background())
	}
	if err == nil {
		s.r.rows += chunk.RowsInChunk
	}
	return chunk, err
}

// =============================================================================
// Exit Helpers
// =============================================================================

const statusMessagePrefix = "DUPLET_STATUS_MESSAGE:"

// StatusMessage prints a status message to stdout using the DUPLET_STATUS_MESSAGE protocol.
// The K8s controller extracts this message and stores it in the CRD status.
// Call this before exiting to report a summary (e.g., "extracted 100 rows from data.csv").
func StatusMessage(message string) {
	fmt.Printf("%s%s\n", statusMessagePrefix, message)
}

// ExitUserError prints a status message and exits with code 1 (FailedUser).
// Use this for user-caused errors: bad config, invalid input, schema mismatch.
func ExitUserError(message string) {
	StatusMessage(message)
	os.Exit(1)
}

// ExitAppError prints a status message and exits with code 20 (FailedApplication).
// Use this for infrastructure/application errors: connection failures, OOM, internal bugs.
func ExitAppError(message string) {
	StatusMessage(message)
	os.Exit(20)
}

// ExitStartError ends the component for an error of New: with 0 and a status
// message when an earlier attempt of the run already committed it, so that a
// retry does not do the work again, with ExitUserError when the user has to act
// (IsUserError), and with ExitAppError otherwise.
func ExitStartError(err error) {
	switch message := "failed to connect to gateway: " + err.Error(); {
	case errors.Is(err, ErrAlreadyCommitted):
		StatusMessage(err.Error())
		os.Exit(0)
	case IsUserError(err):
		ExitUserError(message)
	default:
		ExitAppError(message)
	}
}
