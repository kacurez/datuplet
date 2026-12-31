package format

import (
	"bytes"
	"errors"
	"fmt"
	"io"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/extensions"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/apache/arrow-go/v18/arrow/memory"

	"github.com/datuplet/datuplet/pkg/datagateway/schema"
)

// ArrowIPCAdapter converts between Arrow IPC format and Arrow RecordBatches.
// Arrow IPC is the native Arrow serialization format, providing zero-copy
// deserialization when possible.
//
// This adapter is useful for components written in Python (PyArrow) or Rust
// that can produce/consume Arrow data natively, avoiding the overhead of
// text format parsing.
type ArrowIPCAdapter struct {
	allocator memory.Allocator
}

// Compile-time assertions: ArrowIPCAdapter is both a FormatAdapter and a
// (streaming-capable) StreamingAdapter.
var (
	_ FormatAdapter    = (*ArrowIPCAdapter)(nil)
	_ StreamingAdapter = (*ArrowIPCAdapter)(nil)
)

// NewArrowIPCAdapter creates a new Arrow IPC adapter.
// If allocator is nil, uses the default Go allocator.
func NewArrowIPCAdapter(allocator memory.Allocator) *ArrowIPCAdapter {
	if allocator == nil {
		allocator = memory.NewGoAllocator()
	}
	return &ArrowIPCAdapter{
		allocator: allocator,
	}
}

// Format returns FormatArrowIPC.
func (a *ArrowIPCAdapter) Format() DataFormat {
	return FormatArrowIPC
}

// Parse converts Arrow IPC bytes to an Arrow RecordBatch.
// The schema parameter is optional - if nil, the schema is read from the IPC stream.
// If schema is provided, the stream must have its columns, by name and type,
// and the record gets them in the schema's order.
func (a *ArrowIPCAdapter) Parse(data []byte, s *schema.Schema) (arrow.Record, *schema.Schema, error) {
	if len(data) == 0 {
		return nil, nil, fmt.Errorf("empty Arrow IPC data")
	}
	return a.parseFromReader(bytes.NewReader(data), s)
}

// ParseReader implements StreamingAdapter: it decodes the Arrow IPC stream
// directly off r without buffering the whole payload first. The arrow-go
// ipc.Reader is natively streaming (single forward pass over the message
// frames), so this is a zero-extra-copy path — the HTTP data-plane uses it
// to avoid io.ReadAll of the request body.
//
// Unlike Parse, there is no upfront len==0 guard: an empty stream surfaces
// as an ipc.NewReader error ("failed to create Arrow IPC reader") which is
// the functionally-equivalent failure.
func (a *ArrowIPCAdapter) ParseReader(r io.Reader, s *schema.Schema) (arrow.Record, *schema.Schema, error) {
	return a.parseFromReader(r, s)
}

// parseFromReader is the shared core behind Parse and ParseReader.
func (a *ArrowIPCAdapter) parseFromReader(r io.Reader, s *schema.Schema) (arrow.Record, *schema.Schema, error) {
	reader, err := ipc.NewReader(r, ipc.WithAllocator(a.allocator))
	if err != nil {
		return nil, nil, fmt.Errorf("failed to create Arrow IPC reader: %w", err)
	}
	defer reader.Release()

	// Get schema from IPC stream
	ipcSchema := reader.Schema()

	// If schema provided, validate it matches
	var order []int
	if s != nil {
		if order, err = matchSchema(s.ArrowSchema(), ipcSchema); err != nil {
			return nil, nil, fmt.Errorf("schema mismatch: %w", err)
		}
	} else {
		// Convert IPC schema to our schema
		var err error
		s, err = schema.NewSchemaFromArrow(ipcSchema)
		if err != nil {
			return nil, nil, fmt.Errorf("failed to convert Arrow schema: %w", err)
		}
	}

	// Read all records and concatenate them
	// Most IPC messages contain a single RecordBatch, but we handle multiple
	var records []arrow.Record
	for reader.Next() {
		rec := reader.Record()
		rec.Retain() // Retain before appending
		records = append(records, rec)
	}

	if err := reader.Err(); err != nil && err != io.EOF {
		for _, rec := range records {
			rec.Release()
		}
		return nil, nil, fmt.Errorf("error reading Arrow IPC: %w", err)
	}

	// The ipc.Reader stops exactly at the stream's EOS marker: arrow-go's
	// messageReader only ever io.ReadFull's the exact byte counts each
	// message frame declares (see arrow/ipc/message.go), with no read-ahead
	// buffering — so r is positioned exactly one byte past EOS here, for
	// both in-memory (*bytes.Reader, via Parse) and streaming, non-seekable
	// readers alike (the HTTP request body, via ParseReader). Anything r
	// still yields past that point is trailing data — a second concatenated
	// IPC stream, or garbage — that must fail the parse rather than being
	// silently discarded: today only the row count of the FIRST stream
	// would be reported, with no error (see cmd/mock-datagateway/main.go's
	// ingest for the equivalent dev-mock check this mirrors).
	var trailing [1]byte
	n, trailingErr := r.Read(trailing[:])
	if n > 0 {
		for _, rec := range records {
			rec.Release()
		}
		return nil, nil, fmt.Errorf("Arrow IPC payload is not a single self-contained stream: found trailing byte(s) after the stream's EOS marker (concatenated streams are not supported — exactly one IPC stream per payload)")
	}
	if trailingErr != nil && !errors.Is(trailingErr, io.EOF) {
		for _, rec := range records {
			rec.Release()
		}
		return nil, nil, fmt.Errorf("checking Arrow IPC payload for trailing bytes: %w", trailingErr)
	}

	if len(records) == 0 {
		// Return an empty record with the schema
		return emptyRecord(s.ArrowSchema(), a.allocator), s, nil
	}

	if len(records) == 1 {
		return orderColumns(records[0], order), s, nil
	}

	// Concatenate multiple records into one (reuse function from parquet.go)
	concatenated, err := concatenateRecords(records, a.allocator)
	// Release the original records
	for _, rec := range records {
		rec.Release()
	}
	if err != nil {
		return nil, nil, fmt.Errorf("failed to concatenate records: %w", err)
	}

	return orderColumns(concatenated, order), s, nil
}

// Serialize converts an Arrow RecordBatch to Arrow IPC bytes.
func (a *ArrowIPCAdapter) Serialize(record arrow.Record) ([]byte, error) {
	var buf bytes.Buffer

	writer := ipc.NewWriter(&buf, ipc.WithSchema(record.Schema()), ipc.WithAllocator(a.allocator))

	if err := writer.Write(record); err != nil {
		return nil, fmt.Errorf("failed to write Arrow IPC: %w", err)
	}

	if err := writer.Close(); err != nil {
		return nil, fmt.Errorf("failed to close Arrow IPC writer: %w", err)
	}

	return buf.Bytes(), nil
}

// matchSchema matches the columns of actual to those of expected by name (see
// columnOrder) and checks that their types are the same.
func matchSchema(expected, actual *arrow.Schema) ([]int, error) {
	order, err := columnOrder(fieldNames(actual), expected)
	if err != nil {
		return nil, err
	}
	for i, want := range expected.Fields() {
		from := i
		if order != nil {
			from = order[i]
		}
		if got := actual.Field(from).Type; !arrow.TypeEqual(want.Type, got) && !bothVariant(want.Type, got) {
			return nil, fmt.Errorf("field %q type mismatch: expected %v, got %v", want.Name, want.Type, got)
		}
	}
	return order, nil
}

// MatchRecord returns rec with its columns in the order of s, as Parse with s
// does. It consumes rec.
func MatchRecord(rec arrow.Record, s *schema.Schema) (arrow.Record, error) {
	order, err := matchSchema(s.ArrowSchema(), rec.Schema())
	if err != nil {
		rec.Release()
		return nil, fmt.Errorf("schema mismatch: %w", err)
	}
	return orderColumns(rec, order), nil
}

// bothVariant reports whether a and b are both variant types, whatever their
// layouts: the write path converts every layout to the canonical one.
func bothVariant(a, b arrow.DataType) bool {
	_, aok := a.(*extensions.VariantType)
	_, bok := b.(*extensions.VariantType)
	return aok && bok
}
