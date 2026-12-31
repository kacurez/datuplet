package datagateway

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/iceberg-go"
	icebergtable "github.com/apache/iceberg-go/table"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/datuplet/datuplet/pkg/datagateway/format"
	pb "github.com/datuplet/datuplet/pkg/datagateway/proto/v2"
	"github.com/datuplet/datuplet/pkg/datagateway/schema"
	"github.com/datuplet/datuplet/pkg/pipeline/iospec"
)

// writeBoth sends the chunks to a new writer of each endpoint. All but the last
// must be accepted. The last must be too when words is nil; otherwise it is the
// caller's error (InvalidArgument, HTTP 400) and its message has the words.
func writeBoth(t *testing.T, f pb.DataFormat, sch *pb.Schema, words []string, chunks ...[]byte) {
	t.Helper()
	for endpoint := range chunkWriters {
		s, _ := newWriteTestServer(t, &Config{})
		id := openFormat(t, s, "t", f, sch)
		for i, data := range chunks {
			var code codes.Code
			var msg string
			if endpoint == "http" {
				w := httpWrite(s, id, data)
				msg = w.Body.String()
				switch {
				case w.Code == http.StatusBadRequest && strings.Contains(msg, `"INVALID_ARGUMENT"`):
					code = codes.InvalidArgument
				case w.Code != http.StatusOK:
					code = codes.Unknown
				}
				if code != codes.OK {
					msg = decodeHTTPError(t, w).Error
				}
			} else {
				_, err := s.WriteChunk(context.Background(), &pb.WriteChunkRequest{WriterId: id, Data: data})
				code, msg = status.Code(err), fmt.Sprint(err)
			}
			want := codes.OK
			if i == len(chunks)-1 && words != nil {
				want = codes.InvalidArgument
			}
			if code != want {
				t.Fatalf("%s: chunk %d = %v (%s), want %v", endpoint, i, code, msg, want)
			}
			if want == codes.OK {
				continue
			}
			for _, word := range words {
				if !strings.Contains(msg, word) {
					t.Errorf("%s: error %q does not have %q", endpoint, msg, word)
				}
			}
			if _, err := closeWriter(s, id); status.Code(err) != codes.InvalidArgument {
				t.Errorf("%s: CloseWriter = %v, want InvalidArgument", endpoint, err)
			}
		}
	}
}

func pbSchema(typ string, names ...string) *pb.Schema {
	s := &pb.Schema{}
	for _, n := range names {
		s.Columns = append(s.Columns, &pb.ColumnDef{Name: n, Type: typ, Nullable: true})
	}
	return s
}

// Only an array of objects (JSON) or lines of objects (JSONL) are rows. A null
// is neither no rows nor a row of nulls: taken for one, it would empty a table.
func TestJSONRowsAreObjects(t *testing.T) {
	const js, jsl = pb.DataFormat_FORMAT_JSON, pb.DataFormat_FORMAT_JSONL
	for _, tc := range []struct {
		format pb.DataFormat
		data   string
		words  []string
	}{
		{js, `[]`, nil},
		{js, ` [ ] `, nil},
		{js, `null`, []string{"null", "array"}},
		{js, `7`, []string{"number"}},
		{js, `"x"`, []string{"string"}},
		{js, `{"id":"1"}`, []string{"object"}},
		{js, ``, []string{"JSON"}},
		{js, `[null]`, []string{"null", "row 0"}},
		{js, `[{"id":"1"},null]`, []string{"null", "row 1"}},
		{js, `[3]`, []string{"number"}},
		{jsl, ``, nil},
		{jsl, " \n\n\t\n", nil},
		{jsl, "\n{\"id\":\"1\"}\n\n", nil},
		{jsl, `null`, []string{"null", "line 1"}},
		{jsl, "{\"id\":\"1\"}\nnull\n", []string{"null", "line 2"}},
		{jsl, `7`, []string{"number"}},
		{jsl, `[]`, []string{"array"}},
	} {
		for _, sch := range []*pb.Schema{nil, pbSchema("string", "id")} {
			t.Run(fmt.Sprintf("%v/%q/supplied=%v", tc.format, tc.data, sch != nil), func(t *testing.T) {
				writeBoth(t, tc.format, sch, tc.words, []byte(tc.data))
			})
		}
	}
}

// A column name twice is the caller's error in every format, in the first chunk
// and in later ones, and in a supplied schema. Names that differ in case are
// different columns, as they are in the catalog.
func TestDuplicateColumns(t *testing.T) {
	encoders := map[pb.DataFormat]func(t *testing.T, value func(string) string, names ...string) []byte{
		pb.DataFormat_FORMAT_JSON: func(_ *testing.T, value func(string) string, names ...string) []byte {
			return append(append([]byte(`[{"nested":{"a":{"x":1},"b":[{"a":"\":"}]}},`), jsonRow(value, names)...), ']')
		},
		pb.DataFormat_FORMAT_JSONL: func(_ *testing.T, value func(string) string, names ...string) []byte {
			return append([]byte("{\"nested\":{\"a\":{\"x\":1},\"b\":[{\"a\":\"\\\":\"}]}}\n"), jsonRow(value, names)...)
		},
	}
	for f, encode := range chunkFormats {
		encoders[f] = encode
	}
	words := []string{`"a"`}
	for f, encode := range encoders {
		t.Run(f.String(), func(t *testing.T) {
			good, twice := encode(t, upper, "a", "b"), encode(t, upper, "a", "b", "a")
			writeBoth(t, f, nil, words, twice)
			writeBoth(t, f, nil, words, good, twice)
			writeBoth(t, f, pbSchema("string", "a", "b"), words, twice)
			writeBoth(t, f, nil, nil, encode(t, upper, "a", "A"), encode(t, upper, "A", "a"))

			s, _ := newWriteTestServer(t, &Config{})
			_, err := s.OpenWriter(context.Background(), &pb.OpenWriterRequest{Table: "t", InputFormat: f, Schema: pbSchema("string", "a", "b", "a")})
			if status.Code(err) != codes.InvalidArgument || !strings.Contains(err.Error(), `"a"`) {
				t.Errorf("OpenWriter = %v, want InvalidArgument naming the column", err)
			}
		})
	}
	// Without rows, and escaped so that only the decoded names are the same.
	writeBoth(t, pb.DataFormat_FORMAT_CSV, nil, words, []byte("a,b,a\n"))
	writeBoth(t, pb.DataFormat_FORMAT_JSONL, nil, words, []byte(`{"a":1,"\u0061":2}`))
}

func jsonRow(value func(string) string, names []string) []byte {
	fields := make([]string, len(names))
	for i, n := range names {
		fields[i] = fmt.Sprintf("%q: %q", n, value(n))
	}
	return []byte("{" + strings.Join(fields, ",") + "}")
}

// A value or column of the wrong type is the caller's error, which names the
// column, the wanted type and what came.
func TestTypeMismatchIsUserError(t *testing.T) {
	ints := func(typ arrow.DataType, js string) arrow.RecordBatch {
		arr, _, err := array.FromJSON(memory.NewGoAllocator(), typ, strings.NewReader(js))
		if err != nil {
			t.Fatal(err)
		}
		return array.NewRecordBatch(arrow.NewSchema([]arrow.Field{{Name: "id", Type: typ, Nullable: true}}, nil), []arrow.Array{arr}, int64(arr.Len()))
	}
	number, text := ints(arrow.PrimitiveTypes.Int64, `[1]`), ints(arrow.BinaryTypes.String, `["abc"]`)
	for _, tc := range []struct {
		format    pb.DataFormat
		good, bad []byte
		actual    string
	}{
		{pb.DataFormat_FORMAT_ARROW_IPC, ipcPayload(t, number), ipcPayload(t, text), "utf8"},
		{pb.DataFormat_FORMAT_PARQUET, parquetPayload(t, number, true), parquetPayload(t, text, true), "utf8"},
		{pb.DataFormat_FORMAT_CSV, []byte("id\n1\n"), []byte("id\nabc\n"), "abc"},
		{pb.DataFormat_FORMAT_JSON, []byte(`[{"id":1}]`), []byte(`[{"id":"abc"}]`), "abc"},
		{pb.DataFormat_FORMAT_JSON, []byte(`[{"id":1}]`), []byte(`[{"id":{"x":1}}]`), "object"},
		{pb.DataFormat_FORMAT_JSONL, []byte(`{"id":1}`), []byte(`{"id":"abc"}`), "abc"},
		{pb.DataFormat_FORMAT_JSONL, []byte(`{"id":1}`), []byte(`{"id":[1]}`), "array"},
		{pb.DataFormat_FORMAT_JSONL, []byte(`{"id":1}`), []byte(`{"id":true}`), "boolean"},
	} {
		words := []string{"id", "int64", tc.actual}
		t.Run(fmt.Sprintf("%v/%s", tc.format, tc.actual), func(t *testing.T) {
			writeBoth(t, tc.format, nil, words, tc.good, tc.bad)
			writeBoth(t, tc.format, pbSchema("int64", "id"), words, tc.bad)
		})
	}
	for f, data := range map[pb.DataFormat]string{
		pb.DataFormat_FORMAT_ARROW_IPC: "not an ipc stream", pb.DataFormat_FORMAT_PARQUET: "not parquet",
		pb.DataFormat_FORMAT_CSV: "a,b\n\"x", pb.DataFormat_FORMAT_JSON: "[{", pb.DataFormat_FORMAT_JSONL: "{",
	} {
		writeBoth(t, f, nil, []string{"failed to parse input"}, []byte(data))
	}
}

// Text without rows tells no types, so it creates no table: the next run, with
// rows, creates it with theirs.
func TestEmptyThenTypedRun(t *testing.T) {
	ctx := context.Background()
	ident := icebergtable.Identifier{"raw", "t"}
	for _, tc := range []struct {
		format      pb.DataFormat
		empty, rows string
	}{
		{pb.DataFormat_FORMAT_CSV, "id,name\n", "id,name\n7,x\n"},
		{pb.DataFormat_FORMAT_JSONL, "", `{"id":7,"name":"x"}`},
		{pb.DataFormat_FORMAT_JSON, "[]", `[{"id":7,"name":"x"}]`},
	} {
		for endpoint, write := range chunkWriters {
			t.Run(tc.format.String()+"/"+endpoint, func(t *testing.T) {
				_, _, cat := partitionedServer(t)
				run := func(data string) (*fakeDataPlane, []string) {
					s, p := newWriteTestServer(t, &Config{Outputs: []iospec.Output{{Table: "raw.t"}}})
					s.lakekeeperResolver = &catalogResolver{cat: cat}
					commits := recordCommits(s)
					id := openFormat(t, s, "t", tc.format, nil)
					if c := write(s, id, []byte(data)); c != codes.OK {
						t.Fatalf("chunk %q = %v", data, c)
					}
					if resp, err := closeWriter(s, id); err != nil || (resp.TotalRows == 0) != (data == tc.empty) {
						t.Fatalf("CloseWriter = %+v, %v", resp, err)
					}
					if resp, err := commit(s); err != nil || !resp.Success {
						t.Fatalf("Commit = %+v, %v", resp, err)
					}
					return p, commits()
				}
				if p, commits := run(tc.empty); len(p.writers) != 0 || len(commits) != 0 {
					t.Errorf("empty run: %d plane writers, commits %q", len(p.writers), commits)
				}
				if tbl, err := cat.LoadTable(ctx, ident); err == nil {
					t.Fatalf("the empty run created %s", tbl.Schema())
				}
				run(tc.rows)
				tbl, err := cat.LoadTable(ctx, ident)
				if err != nil {
					t.Fatal(err)
				}
				if f, _ := tbl.Schema().FindFieldByName("id"); f.Type != iceberg.PrimitiveTypes.Int64 {
					t.Errorf("id is %s, want long", f.Type)
				}
			})
		}
	}
}

// A CSV header must name columns the existing table has, and those it requires,
// whether the writer's schema is inferred from it or supplied.
func TestCSVHeaderAgainstExistingTable(t *testing.T) {
	ctx := context.Background()
	for header, words := range map[string][]string{
		"id,name\n": nil, "name,id\n": nil, "id\n": nil,
		"id,nme\n": {"unknown", "nme"}, "name\n": {"missing", "id"}, "ID,name\n": {"unknown", "ID"},
	} {
		names := strings.Split(strings.TrimSpace(header), ",")
		row := strings.Repeat("1,", len(names)-1) + "1\n"
		for _, tc := range []struct {
			endpoint, data string
			supplied       bool
		}{
			{"grpc", header, false}, {"http", header, false},
			{"grpc", header, true}, {"http", header, true},
			{"grpc", header + row, true}, {"http", header + row, true},
		} {
			s, p, cat := partitionedServer(t)
			sc := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
				iceberg.NestedField{ID: 2, Name: "name", Type: iceberg.PrimitiveTypes.String})
			if err := cat.CreateNamespace(ctx, icebergtable.Identifier{"raw"}, nil); err != nil {
				t.Fatal(err)
			}
			if _, err := cat.CreateTable(ctx, icebergtable.Identifier{"raw", "t"}, sc); err != nil {
				t.Fatal(err)
			}
			var sch *pb.Schema
			if tc.supplied {
				sch = pbSchema("string", names...)
				for _, c := range sch.Columns {
					if c.Name == "id" {
						c.Type, c.Nullable = "int64", false
					}
				}
			}
			id := openFormat(t, s, "t", pb.DataFormat_FORMAT_CSV, sch)
			name := fmt.Sprintf("%s: %q supplied=%v", tc.endpoint, tc.data, tc.supplied)
			var msg string
			if tc.endpoint == "http" {
				w := httpWrite(s, id, []byte(tc.data))
				msg = w.Body.String()
				want := http.StatusOK
				if words != nil {
					want = http.StatusBadRequest
				}
				if w.Code != want {
					t.Errorf("%s: status %d (%s), want %d", name, w.Code, msg, want)
				}
			} else {
				_, err := s.WriteChunk(ctx, &pb.WriteChunkRequest{WriterId: id, Data: []byte(tc.data)})
				msg = fmt.Sprint(err)
				want := codes.OK
				if words != nil {
					want = codes.InvalidArgument
				}
				if status.Code(err) != want {
					t.Errorf("%s: %v, want %v", name, err, want)
				}
			}
			for _, word := range words {
				if !strings.Contains(msg, word) {
					t.Errorf("%s: error %q does not have %q", name, msg, word)
				}
			}
			if words != nil && len(p.writers) != 0 {
				t.Errorf("%s: opened a plane writer", name)
			}
		}
	}
}

// countedBody counts the bytes read from it.
type countedBody struct {
	io.Reader
	n atomic.Int64
}

func (b *countedBody) Read(p []byte) (int, error) {
	n, err := b.Reader.Read(p)
	b.n.Add(int64(n))
	return n, err
}

var (
	jsonlRow = []byte("{\"id\":0}\n")
	bigJSONL = sequentialJSONL(30_000) // 390 kB
)

// sequentialJSONL returns n rows with the ids 0 to n-1.
func sequentialJSONL(n int) []byte {
	var b bytes.Buffer
	for i := range n {
		fmt.Fprintf(&b, "{\"id\":%d}\n", i)
	}
	return b.Bytes()
}

// While the first chunk is read for its schema, the bodies of the others stay
// unread but for a prefix. Any chunk that gives the schema lets them go on.
func TestChunksWaitForSchemaWithoutTheirBodies(t *testing.T) {
	for _, tc := range []struct {
		name  string
		small bool // the schema comes from a small chunk, the first stays stalled
	}{{"first", false}, {"small", true}} {
		t.Run(tc.name, func(t *testing.T) {
			s, p, _ := barrierServer(t)
			id := openFormat(t, s, "append", pb.DataFormat_FORMAT_JSONL, nil)
			post := func(ctx context.Context, body io.Reader) <-chan int {
				done := make(chan int, 1)
				go func() {
					w := httptest.NewRecorder()
					s.handleWrite(w, httptest.NewRequestWithContext(ctx, http.MethodPost, "/data/write/"+id, body))
					done <- w.Code
				}()
				return done
			}
			pr, pw := io.Pipe()
			first := post(context.Background(), pr)
			if _, err := pw.Write(bigJSONL); err != nil { // returns once it is read
				t.Fatal(err)
			}

			const waiters = 4
			var bodies [waiters]*countedBody
			var done [waiters]<-chan int
			for i := range bodies {
				bodies[i] = &countedBody{Reader: bytes.NewReader(bigJSONL)}
				done[i] = post(context.Background(), bodies[i])
			}
			ctx, cancel := context.WithCancel(context.Background())
			gone := post(ctx, bytes.NewReader(bigJSONL))
			waitPending(t, s, id, waiters+2)
			time.Sleep(50 * time.Millisecond)
			for i, b := range bodies {
				if n := b.n.Load(); n > 64<<10 {
					t.Errorf("waiting chunk %d has read %d bytes", i, n)
				}
			}
			cancel()
			if code := within(t, "a waiting chunk whose request ended", gone); code == http.StatusOK {
				t.Error("cancelled chunk succeeded")
			}

			if tc.small {
				if code := within(t, "a small chunk", post(context.Background(), bytes.NewReader(jsonlRow))); code != http.StatusOK {
					t.Fatalf("small chunk = %d", code)
				}
			} else {
				pw.Close()
			}
			for i := range done {
				if code := within(t, "a waiting chunk", done[i]); code != http.StatusOK {
					t.Errorf("waiting chunk %d = %d", i, code)
				}
			}
			pw.Close()
			if code := within(t, "the first chunk", first); code != http.StatusOK {
				t.Errorf("first chunk = %d", code)
			}
			rows := int64(0)
			for _, rec := range p.writers[0].recorded() {
				rows += rec.NumRows()
				ids := rec.Column(0).(*array.Int64)
				for i := range ids.Len() {
					if ids.Value(i) != int64(i) {
						t.Fatalf("row %d of %d has id %d", i, ids.Len(), ids.Value(i))
					}
				}
			}
			want := int64((waiters + 1) * 30_000)
			if tc.small {
				want++
			}
			if len(p.writers) != 1 || rows != want {
				t.Errorf("%d plane writers, %d rows, want 1 and %d", len(p.writers), rows, want)
			}
		})
	}
}

// streamOnly fails when a body is buffered to be parsed.
type streamOnly struct {
	*format.ArrowIPCAdapter
	t *testing.T
}

func (a streamOnly) Parse([]byte, *schema.Schema) (arrow.Record, *schema.Schema, error) {
	a.t.Error("the body was buffered")
	return nil, nil, io.ErrUnexpectedEOF
}

// Arrow IPC is decoded off the body before the chunk waits for the writer's
// schema, and is matched to that schema afterwards.
func TestSchemalessIPCIsStreamed(t *testing.T) {
	s, p, _ := barrierServer(t)
	id := openIPCWriter(t, s, "append")
	ws := s.writers[id]
	ws.adapter = streamOnly{format.NewArrowIPCAdapter(nil), t}

	ws.inferring <- struct{}{} // another chunk gives the schema
	bodies := map[string]*countedBody{}
	done := map[string]chan int{}
	for _, order := range []string{"a,b", "b,a", "a,c"} {
		data := ipcPayload(t, namedBatch(t, upper, strings.Split(order, ",")...))
		bodies[order], done[order] = &countedBody{Reader: bytes.NewReader(data)}, make(chan int, 1)
		go func() {
			w := httptest.NewRecorder()
			s.handleWrite(w, httptest.NewRequest(http.MethodPost, "/data/write/"+id, bodies[order]))
			done[order] <- w.Code
		}()
		for deadline := time.Now().Add(5 * time.Second); bodies[order].n.Load() < int64(len(data)); time.Sleep(time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatalf("%s: read %d of %d bytes while waiting", order, bodies[order].n.Load(), len(data))
			}
		}
	}
	rec := namedBatch(t, upper, "a", "b")
	sch, err := schema.NewSchemaFromArrow(rec.Schema())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.processParsedRecord(context.Background(), ws, rec, sch); err != nil {
		t.Fatal(err)
	}
	<-ws.inferring
	got := []int{within(t, "a,b", done["a,b"]), within(t, "b,a", done["b,a"]), within(t, "a,c", done["a,c"])}
	if want := []int{http.StatusOK, http.StatusOK, http.StatusBadRequest}; !slices.Equal(got, want) {
		t.Errorf("status = %d, want %d", got, want)
	}
	checkNamed(t, p, 3)
}
