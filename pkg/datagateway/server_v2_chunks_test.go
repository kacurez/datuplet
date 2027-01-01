package datagateway

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/apache/iceberg-go"
	icebergtable "github.com/apache/iceberg-go/table"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/datuplet/datuplet/pkg/datagateway/proto/v2"
	"github.com/datuplet/datuplet/pkg/pipeline/iospec"
)

// namedBatch is one row of string columns, each holding value(name), or no row
// when value is nil.
func namedBatch(t *testing.T, value func(string) string, names ...string) arrow.RecordBatch {
	t.Helper()
	fields := make([]arrow.Field, len(names))
	for i, n := range names {
		fields[i] = arrow.Field{Name: n, Type: arrow.BinaryTypes.String, Nullable: true}
	}
	b := array.NewRecordBuilder(memory.NewGoAllocator(), arrow.NewSchema(fields, nil))
	defer b.Release()
	if value != nil {
		for i, n := range names {
			b.Field(i).(*array.StringBuilder).Append(value(n))
		}
	}
	return b.NewRecordBatch()
}

// parquetPayload is a Parquet file of rec, or of rec's schema without any row
// group when write is false.
func parquetPayload(t *testing.T, rec arrow.RecordBatch, write bool) []byte {
	t.Helper()
	var buf bytes.Buffer
	w, err := pqarrow.NewFileWriter(rec.Schema(), &buf, nil, pqarrow.DefaultWriterProps())
	if err != nil {
		t.Fatal(err)
	}
	if write {
		if err := w.Write(rec); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func rowGroups(t *testing.T, data []byte) int {
	t.Helper()
	r, err := file.NewParquetReader(bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	return r.NumRowGroups()
}

type zeroRowChunk struct {
	name    string
	format  pb.DataFormat
	data    []byte
	columns []string // of the table created from it; nil: none is
}

func zeroRowChunks(t *testing.T) []zeroRowChunk {
	t.Helper()
	// COPY (SELECT 1 AS id, 'a' AS name WHERE false) TO ... (FORMAT PARQUET)
	duck, err := os.ReadFile("testdata/duckdb_zero_rows.parquet")
	if err != nil {
		t.Fatal(err)
	}
	cols := []string{"id", "name"}
	empty := namedBatch(t, nil, cols...)
	var noBatch bytes.Buffer
	if err := ipc.NewWriter(&noBatch, ipc.WithSchema(empty.Schema())).Close(); err != nil {
		t.Fatal(err)
	}
	noGroup, oneGroup := parquetPayload(t, empty, false), parquetPayload(t, empty, true)
	if d, n, o := rowGroups(t, duck), rowGroups(t, noGroup), rowGroups(t, oneGroup); d != 0 || n != 0 || o != 1 {
		t.Fatalf("row groups: duckdb %d, no write %d, empty write %d; want 0, 0, 1", d, n, o)
	}
	return []zeroRowChunk{
		{"parquet duckdb", pb.DataFormat_FORMAT_PARQUET, duck, cols},
		{"parquet without row groups", pb.DataFormat_FORMAT_PARQUET, noGroup, cols},
		{"parquet with an empty row group", pb.DataFormat_FORMAT_PARQUET, oneGroup, cols},
		{"ipc without batches", pb.DataFormat_FORMAT_ARROW_IPC, noBatch.Bytes(), cols},
		{"ipc with an empty batch", pb.DataFormat_FORMAT_ARROW_IPC, ipcPayload(t, empty), cols},
		{"csv header", pb.DataFormat_FORMAT_CSV, []byte("id,name\n"), nil},
		{"jsonl", pb.DataFormat_FORMAT_JSONL, nil, nil},
		{"jsonl blank line", pb.DataFormat_FORMAT_JSONL, []byte("\n"), nil},
		{"json", pb.DataFormat_FORMAT_JSON, []byte("[]"), nil},
	}
}

func openFormat(t *testing.T, s *ServerV2, table string, f pb.DataFormat, sch *pb.Schema) string {
	t.Helper()
	open, err := s.OpenWriter(context.Background(), &pb.OpenWriterRequest{Table: table, InputFormat: f, Schema: sch})
	if err != nil {
		t.Fatal(err)
	}
	return open.WriterId
}

// A chunk without rows is valid. It creates a missing table when it has typed
// columns, and writes nothing: replace empties the table, append does nothing.
func TestZeroRowChunk(t *testing.T) {
	ctx := context.Background()
	for _, c := range zeroRowChunks(t) {
		for endpoint, write := range chunkWriters {
			for _, mode := range []string{"replace", "append"} {
				for _, exists := range []bool{false, true} {
					t.Run(fmt.Sprintf("%s/%s/%s/exists=%v", c.name, endpoint, mode, exists), func(t *testing.T) {
						s, p, cat := partitionedServer(t)
						s.config.Outputs = []iospec.Output{{Table: "raw.t", Write: &iospec.Write{Mode: mode}}}
						commits := recordCommits(s)
						ident := icebergtable.Identifier{"raw", "t"}
						if exists {
							if err := cat.CreateNamespace(ctx, ident[:1], nil); err != nil {
								t.Fatal(err)
							}
							sc := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.String},
								iceberg.NestedField{ID: 2, Name: "name", Type: iceberg.PrimitiveTypes.String})
							if _, err := cat.CreateTable(ctx, ident, sc); err != nil {
								t.Fatal(err)
							}
						}
						id := openFormat(t, s, "t", c.format, nil)
						if code := write(s, id, c.data); code != codes.OK {
							t.Fatalf("chunk = %v", code)
						}
						for _, w := range p.writers {
							for _, rec := range w.recorded() {
								if int(rec.NumCols()) != rec.Schema().NumFields() {
									t.Errorf("record has %d columns, its schema %d", rec.NumCols(), rec.Schema().NumFields())
								}
							}
						}
						if _, err := closeWriter(s, id); err != nil {
							t.Fatal(err)
						}
						resp, err := commit(s)
						if err != nil || !resp.Success {
							t.Fatalf("Commit = %+v, %v", resp, err)
						}

						tbl, err := cat.LoadTable(ctx, ident)
						if created := err == nil; created != (exists || c.columns != nil) {
							t.Fatalf("table exists = %v (%v)", created, err)
						} else if created {
							var got []string
							for _, f := range tbl.Schema().Fields() {
								got = append(got, f.Name)
							}
							if !slices.Equal(got, []string{"id", "name"}) {
								t.Errorf("table columns = %q", got)
							}
						}
						var want []string
						if mode == "replace" && (exists || c.columns != nil) {
							want = []string{"raw.t FULL_LOAD "}
						}
						if got := commits(); !slices.Equal(got, want) {
							t.Errorf("commits = %q, want %q", got, want)
						}
					})
				}
			}
		}
	}
}

// Without rows a text chunk does not fix the types of an existing table's
// writer: the next chunk is inferred.
func TestZeroRowTextChunkLeavesTypesOpen(t *testing.T) {
	for _, tc := range []struct {
		format      pb.DataFormat
		empty, rows string
	}{
		{pb.DataFormat_FORMAT_CSV, "id\n", "id\n7\n"},
		{pb.DataFormat_FORMAT_JSONL, "", `{"id":7}`},
	} {
		s, p := newWriteTestServer(t, &Config{}) // a local prefix counts as existing
		id := openFormat(t, s, "t", tc.format, nil)
		for _, data := range []string{tc.empty, tc.rows, tc.empty} {
			if w := httpWrite(s, id, []byte(data)); w.Code != http.StatusOK {
				t.Fatalf("%v: chunk %q: %s", tc.format, data, w.Body)
			}
		}
		if typ := p.writers[0].spec.Schema.Field(0).Type; typ.ID() != arrow.INT64 {
			t.Errorf("%v: id is %s, want int64", tc.format, typ)
		}
	}
}

// chunkFormats encode one row of string columns.
var chunkFormats = map[pb.DataFormat]func(t *testing.T, value func(string) string, names ...string) []byte{
	pb.DataFormat_FORMAT_CSV: func(t *testing.T, value func(string) string, names ...string) []byte {
		row := make([]string, len(names))
		for i, n := range names {
			row[i] = value(n)
		}
		return []byte(strings.Join(names, ",") + "\n" + strings.Join(row, ",") + "\n")
	},
	pb.DataFormat_FORMAT_PARQUET: func(t *testing.T, value func(string) string, names ...string) []byte {
		return parquetPayload(t, namedBatch(t, value, names...), true)
	},
	pb.DataFormat_FORMAT_ARROW_IPC: func(t *testing.T, value func(string) string, names ...string) []byte {
		return ipcPayload(t, namedBatch(t, value, names...))
	},
}

func upper(s string) string { return strings.ToUpper(s) + "x" }

// checkNamed checks that every written value is the one of its column.
func checkNamed(t *testing.T, p *fakeDataPlane, rows int) {
	t.Helper()
	n := 0
	want := p.writers[0].spec.Schema
	for _, rec := range p.writers[0].recorded() {
		n += int(rec.NumRows())
		for i := range int(rec.NumCols()) {
			if got, name := rec.Column(i).(*array.String).Value(0), want.Field(i).Name; got != upper(name) {
				t.Errorf("column %q holds %q", name, got)
			}
		}
	}
	if n != rows {
		t.Errorf("%d rows, want %d", n, rows)
	}
}

// Chunks are matched to the writer's schema by name, whether the component or
// the first chunk gave it. Other columns are the caller's error.
func TestChunkColumnsMatchByName(t *testing.T) {
	supplied := &pb.Schema{Columns: []*pb.ColumnDef{{Name: "a", Type: "string", Nullable: true}, {Name: "b", Type: "string", Nullable: true}, {Name: "c", Type: "string", Nullable: true}}}
	for f, encode := range chunkFormats {
		for _, sch := range []*pb.Schema{nil, supplied} {
			t.Run(fmt.Sprintf("%v/supplied=%v", f, sch != nil), func(t *testing.T) {
				s, p := newWriteTestServer(t, &Config{})
				id := openFormat(t, s, "t", f, sch)
				if sch == nil {
					if w := httpWrite(s, id, encode(t, upper, "a", "b", "c")); w.Code != http.StatusOK {
						t.Fatal(w.Body)
					}
				}
				for _, names := range [][]string{{"c", "a", "b"}, {"b", "a", "c"}, {"a", "b", "c"}} {
					if w := httpWrite(s, id, encode(t, upper, names...)); w.Code != http.StatusOK {
						t.Fatalf("columns %q: %s", names, w.Body)
					}
				}
				rows := 3
				if sch == nil {
					rows = 4
				}
				checkNamed(t, p, rows)

				for _, bad := range []struct {
					names []string
					want  []string
				}{
					{[]string{"a", "b"}, []string{"missing", "c"}},
					{[]string{"a", "b", "c", "extra"}, []string{"unknown", "extra"}},
					{[]string{"a", "b", "other"}, []string{"missing", "c", "unknown", "other"}},
				} {
					data := encode(t, upper, bad.names...)
					w := httpWrite(s, id, data)
					_, err := s.WriteChunk(context.Background(), &pb.WriteChunkRequest{WriterId: id, Data: data})
					if w.Code != http.StatusBadRequest || status.Code(err) != codes.InvalidArgument {
						t.Errorf("columns %q: HTTP %d, gRPC %v; want 400, InvalidArgument", bad.names, w.Code, err)
					}
					for _, word := range bad.want {
						if e := decodeHTTPError(t, w); !strings.Contains(e.Error, word) {
							t.Errorf("columns %q: error %q does not name %q", bad.names, e.Error, word)
						}
					}
				}
			})
		}
	}
}

// Parallel first chunks with different column orders share the schema one of
// them gives, by name.
func TestParallelFirstChunksMatchByName(t *testing.T) {
	for f, encode := range chunkFormats {
		t.Run(f.String(), func(t *testing.T) {
			for range 20 {
				s, p := newWriteTestServer(t, &Config{})
				id := openFormat(t, s, "t", f, nil)
				var wg sync.WaitGroup
				for i := range 8 {
					names := [][]string{{"a", "b"}, {"b", "a"}}[i%2]
					data := encode(t, upper, names...)
					wg.Go(func() {
						if c := chunkWriters[[]string{"grpc", "http"}[i/2%2]](s, id, data); c != codes.OK {
							t.Errorf("chunk %q = %v", names, c)
						}
					})
				}
				wg.Wait()
				if len(p.writers) != 1 {
					t.Fatalf("%d plane writers", len(p.writers))
				}
				checkNamed(t, p, 8)
			}
		})
	}
}

// chunkServer serves s's data plane and returns the URL of writer id.
func chunkServer(t *testing.T, s *ServerV2, id string) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	gate := NewBootGate()
	gate.Ready(s)
	go gate.ServeDataHTTP(lis) //nolint:errcheck // ends with s.Close
	return "http://" + lis.Addr().String() + "/data/write/" + id
}

func pendingChunks(s *ServerV2, id string) int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.writers[id].pendingWrites
}

func waitPending(t *testing.T, s *ServerV2, id string, n int) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); pendingChunks(s, id) != n; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("%d chunks pending, want %d", pendingChunks(s, id), n)
		}
	}
}

// stall posts a body that stops after its first bytes, and returns the status
// of the answer.
func stall(t *testing.T, url string, start []byte) <-chan string {
	t.Helper()
	pr, pw := io.Pipe()
	t.Cleanup(func() { pw.Close() })
	go pw.Write(start) //nolint:errcheck
	done := make(chan string, 1)
	go func() {
		resp, err := http.Post(url, "", pr)
		if err != nil {
			done <- err.Error()
			return
		}
		defer resp.Body.Close()
		body, _ := io.ReadAll(resp.Body)
		done <- string(body)
	}()
	return done
}

func within[T any](t *testing.T, what string, c <-chan T) (v T) {
	t.Helper()
	select {
	case v = <-c:
	case <-time.After(5 * time.Second):
		t.Fatalf("%s did not return", what)
	}
	return v
}

// A client that stalls in the body of a chunk blocks no other chunk, and a
// failed Commit, the cancel of the run and Close end its request.
func TestStalledUpload(t *testing.T) {
	type stallCase struct {
		first, big bool // big: the client stalls past what is read before waiting for the schema
		end        string
	}
	var cases []stallCase
	for _, end := range []string{"commit", "close", "cancel"} {
		cases = append(cases, stallCase{true, false, end}, stallCase{true, true, end}, stallCase{false, false, end})
	}
	for _, tc := range cases {
		first, end := tc.first, tc.end
		t.Run(fmt.Sprintf("first=%v/big=%v/%s", first, tc.big, end), func(t *testing.T) {
			annotations := filepath.Join(t.TempDir(), "annotations")
			s, _ := newWriteTestServer(t, &Config{Outputs: barrierOutputs(), PodAnnotationsPath: annotations, CancelPollInterval: 5 * time.Millisecond})
			commits := recordCommits(s)
			id := openFormat(t, s, "append", pb.DataFormat_FORMAT_JSONL, nil)
			url := chunkServer(t, s, id)
			row := []byte("{\"id\":1}\n")
			if !first {
				if w := httpWrite(s, id, row); w.Code != http.StatusOK {
					t.Fatal(w.Body)
				}
			}
			start := []byte(`{"id":`)
			if tc.big {
				start = append(slices.Clone(bigJSONL), start...)
			}
			stalled := stall(t, url, start)
			waitPending(t, s, id, 1)

			other := make(chan int, 1)
			go func() { other <- httpWrite(s, id, row).Code }()
			if code := within(t, "a chunk beside the stalled one", other); code != http.StatusOK {
				t.Errorf("chunk beside the stalled one = %d", code)
			}

			ended := make(chan error, 1)
			want := "Commit of this session failed"
			go func() {
				switch end {
				case "close":
					ended <- s.Close()
				case "cancel": // as the kubelet projects it; s's own watcher sees it
					err := os.WriteFile(annotations, []byte(CancelAnnotationKey+"=\"true\"\n"), 0o644)
					if err == nil {
						<-s.cancelCtx.Done()
					}
					ended <- err
				default:
					_, err := commit(s)
					ended <- err
				}
			}()
			err := within(t, end, ended)
			switch {
			case end == "close":
				want = "shutting down"
			case end == "cancel":
				want = errRunCancelled.Error()
			case status.Code(err) != codes.FailedPrecondition:
				t.Errorf("Commit = %v, want FailedPrecondition", err)
			}
			if body := within(t, "the stalled request", stalled); !strings.Contains(body, want) {
				t.Errorf("stalled request: %q, want %q", body, want)
			}
			waitPending(t, s, id, 0)
			if got := commits(); len(got) != 0 {
				t.Errorf("commits = %q", got)
			}
		})
	}
}

// A chunk that waits for the first one's schema returns when its request ends,
// also when the client just disconnects.
func TestWaitingChunkIsCancelled(t *testing.T) {
	s, _, _ := barrierServer(t)
	fr := &fakeResolver{entered: make(chan struct{}), release: make(chan struct{})}
	s.lakekeeperResolver = fr
	id := openIPCWriter(t, s, "append")
	url := chunkServer(t, s, id)
	payload := ipcPayload(t, rowCapBatch(t, 1))
	first := make(chan codes.Code, 1)
	go func() { first <- chunkWriters["grpc"](s, id, payload) }()
	<-fr.entered // the first chunk holds the inference while it creates the table

	ctx, cancel := context.WithCancel(context.Background())
	grpcDone, httpDone := make(chan error, 1), make(chan error, 1)
	go func() {
		_, err := s.WriteChunk(ctx, &pb.WriteChunkRequest{WriterId: id, Data: payload})
		grpcDone <- err
	}()
	go func() {
		req, _ := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(payload))
		_, err := http.DefaultClient.Do(req)
		httpDone <- err
	}()
	waitPending(t, s, id, 3)
	cancel()
	if err := within(t, "cancelled gRPC chunk", grpcDone); err == nil {
		t.Error("cancelled gRPC chunk succeeded")
	}
	within(t, "cancelled HTTP chunk", httpDone)
	waitPending(t, s, id, 1) // the handler returned too
	if resp, err := commit(s); status.Code(err) != codes.FailedPrecondition {
		t.Errorf("Commit = %+v, %v", resp, err)
	}
	close(fr.release)
	within(t, "first chunk", first)
}
