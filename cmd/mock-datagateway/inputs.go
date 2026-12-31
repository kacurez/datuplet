package main

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/datuplet/datuplet/pkg/datagateway/format"
	pb "github.com/datuplet/datuplet/pkg/datagateway/proto/v2"
	"github.com/datuplet/datuplet/pkg/pipeline/iospec"
)

// mockInput is an entry of the config's inputs. Its rows are inline or in a CSV,
// JSON, JSONL, Parquet or Arrow file. With a range it is served as an input in
// read.mode new.
type mockInput struct {
	Table string          `json:"table"` // <bucket>.<table>
	Alias string          `json:"alias"`
	File  string          `json:"file"`
	Rows  json.RawMessage `json:"rows"` // array of objects
	Range *struct {
		From int64 `json:"from"`
		To   int64 `json:"to"`
	} `json:"range"`
	Refresh bool `json:"refresh"`

	record arrow.Record
	schema *pb.Schema
}

func (in *mockInput) name() string {
	_, table, _ := strings.Cut(in.Table, ".")
	return cmp.Or(in.Alias, table)
}

func (in *mockInput) load() error {
	data, f := []byte(in.Rows), format.FormatJSON
	if in.File != "" {
		var err error
		if data, err = os.ReadFile(in.File); err != nil {
			return err
		}
		f = format.ParseDataFormat(strings.TrimPrefix(filepath.Ext(in.File), "."))
	}
	a, err := format.DefaultRegistry().Get(f)
	if err != nil {
		return err
	}
	rec, sc, err := a.Parse(data, nil)
	if err != nil {
		return err
	}
	if sc == nil {
		return fmt.Errorf("no rows, which tell the columns")
	}
	in.record, in.schema = rec, &pb.Schema{}
	for i := range sc.NumColumns() {
		c := sc.Column(i)
		in.schema.Columns = append(in.schema.Columns, &pb.ColumnDef{Name: c.Name, Type: c.Type.String(), Nullable: c.Nullable, FieldId: int32(i + 1)})
	}
	return nil
}

func loadInputs(inputs []*mockInput) error {
	for _, in := range inputs {
		if err := in.load(); err != nil {
			return fmt.Errorf("input %q: %w", in.Table, err)
		}
	}
	return nil
}

// serialize encodes rec; the format adapters do not write Parquet.
func serialize(rec arrow.Record, f format.DataFormat) ([]byte, error) {
	if f == format.FormatParquet {
		var buf bytes.Buffer
		tbl := array.NewTableFromRecords(rec.Schema(), []arrow.Record{rec})
		defer tbl.Release()
		err := pqarrow.WriteTable(tbl, &buf, max(rec.NumRows(), 1), nil, pqarrow.DefaultWriterProps())
		return buf.Bytes(), err
	}
	a, err := format.DefaultRegistry().Get(f)
	if err != nil {
		return nil, err
	}
	return a.Serialize(rec)
}

// readerState is a reader of an input, whose rows are one chunk.
type readerState struct {
	in           *mockInput
	format       pb.DataFormat
	data         []byte
	served, done bool // done: acknowledged
}

func (g *mockGateway) inputTables() (out []*pb.InputTableConfig) {
	for _, in := range g.inputs {
		bucket, table, _ := strings.Cut(in.Table, ".")
		out = append(out, &pb.InputTableConfig{Bucket: bucket, Table: table, Alias: in.Alias})
	}
	return out
}

func (g *mockGateway) OpenReader(_ context.Context, req *pb.OpenReaderRequest) (*pb.OpenReaderResponse, error) {
	declared := make([]iospec.Input, len(g.inputs))
	for i, in := range g.inputs {
		declared[i] = iospec.Input{Table: in.Table, Alias: in.Alias}
	}
	entry, bucket, table, err := iospec.ResolveInput(declared, req.Bucket, req.Table)
	if err != nil {
		return nil, status.Error(codes.PermissionDenied, err.Error())
	}
	var in *mockInput
	for i := range declared {
		if entry == &declared[i] {
			in = g.inputs[i]
		}
	}
	rs := &readerState{in: in, format: req.OutputFormat}
	if rs.format == pb.DataFormat_FORMAT_UNSPECIFIED {
		rs.format = pb.DataFormat_FORMAT_CSV
	}
	if rs.data, err = serialize(in.record, format.ParseDataFormat(strings.TrimPrefix(rs.format.String(), "FORMAT_"))); err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "input %q as %s: %v", in.name(), rs.format, err)
	}

	g.mu.Lock()
	defer g.mu.Unlock()
	g.nextID++
	id := fmt.Sprintf("r%d", g.nextID)
	g.readers[id] = rs
	log.Printf("mock-dg: OpenReader id=%s table=%s format=%s rows=%d", id, in.Table, rs.format, in.record.NumRows())
	resp := &pb.OpenReaderResponse{ReaderId: id, Schema: in.schema, TotalRowsEstimate: in.record.NumRows(), TotalSizeEstimate: int64(len(rs.data)),
		HttpEndpoint: g.httpBase + "/data/read/" + id, Bucket: bucket, Table: table}
	if in.Range != nil {
		resp.Range = &pb.SnapshotRange{FromSnapshotId: in.Range.From, ToSnapshotId: in.Range.To}
		resp.FullRefresh = in.Refresh
	}
	return resp, nil
}

// nextChunk returns the only chunk of a reader, and an empty one after it.
func (g *mockGateway) nextChunk(id string) (*pb.DataChunk, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	rs, ok := g.readers[id]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "unknown reader: %s", id)
	}
	chunk := &pb.DataChunk{Format: rs.format, IsLast: true}
	if !rs.served {
		chunk.Data, chunk.RowsInChunk = rs.data, rs.in.record.NumRows()
	}
	rs.served = true
	return chunk, nil
}

func (g *mockGateway) ReadChunk(req *pb.ReadChunkRequest, stream pb.DataGateway_ReadChunkServer) error {
	chunk, err := g.nextChunk(req.ReaderId)
	if err != nil {
		return err
	}
	return stream.Send(chunk)
}

func (g *mockGateway) AckReader(_ context.Context, req *pb.AckReaderRequest) (*pb.AckReaderResponse, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	rs, ok := g.readers[req.ReaderId]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "unknown reader: %s", req.ReaderId)
	}
	if want := rs.in.record.NumRows(); !rs.served || req.Rows != want {
		return nil, status.Errorf(codes.FailedPrecondition, "input %q: the component received %d of %d rows", rs.in.name(), req.Rows, want)
	}
	rs.done = true
	return &pb.AckReaderResponse{}, nil
}

// CloseReader keeps the reader for Commit, which checks that it was read.
func (g *mockGateway) CloseReader(context.Context, *pb.CloseReaderRequest) (*pb.CloseReaderResponse, error) {
	return &pb.CloseReaderResponse{}, nil
}

// unread names an input with a range that was opened and not read to the end, ""
// if there is none. The caller holds g.mu.
func (g *mockGateway) unread() string {
	for _, rs := range g.readers {
		if rs.in.Range != nil && !rs.done {
			return rs.in.name()
		}
	}
	return ""
}

func (g *mockGateway) handleHTTPRead(w http.ResponseWriter, r *http.Request) {
	id, isAck := strings.CutSuffix(strings.TrimPrefix(r.URL.Path, "/data/read/"), "/ack")
	fail := func(code int, err error) { http.Error(w, fmt.Sprintf(`{"error":%q}`, err.Error()), code) }
	if isAck {
		var ack struct {
			Rows *int64 `json:"rows"`
		}
		if r.Method != http.MethodPost {
			fail(http.StatusMethodNotAllowed, errors.New("method not allowed"))
		} else if err := json.NewDecoder(r.Body).Decode(&ack); err != nil || ack.Rows == nil {
			fail(http.StatusBadRequest, errors.New("the body must be {rows: <number of rows received>}"))
		} else if _, err := g.AckReader(r.Context(), &pb.AckReaderRequest{ReaderId: id, Rows: *ack.Rows}); err != nil {
			fail(http.StatusConflict, err)
		} else {
			w.WriteHeader(http.StatusNoContent)
		}
		return
	}
	chunk, err := g.nextChunk(id)
	if err != nil {
		fail(http.StatusNotFound, err)
		return
	}
	w.Header().Set("X-Datuplet-Rows", strconv.FormatInt(chunk.RowsInChunk, 10))
	w.Header().Set("X-Datuplet-Is-Last", "true")
	_, _ = w.Write(chunk.Data)
}
