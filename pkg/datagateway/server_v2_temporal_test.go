package datagateway

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net/http"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/iceberg-go"
	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	dglakekeeper "github.com/datuplet/datuplet/pkg/datagateway/lakekeeper"
	pb "github.com/datuplet/datuplet/pkg/datagateway/proto/v2"
	"github.com/datuplet/datuplet/pkg/datagateway/schema"
	"github.com/datuplet/datuplet/pkg/pipeline/iospec"
)

func temporalInput(t *testing.T, fields []arrow.Field, json string) (arrow.RecordBatch, *schema.Schema) {
	t.Helper()
	sc := arrow.NewSchema(fields, nil)
	rec, _, err := array.RecordFromJSON(memory.DefaultAllocator, sc, strings.NewReader(json))
	if err != nil {
		t.Fatal(err)
	}
	s, err := schema.NewSchemaFromArrow(sc)
	if err != nil {
		t.Fatal(err)
	}
	return rec, s
}

// Declared columns take strings and other units; the result has the declared
// types.
func TestTemporalDestinationAndCast(t *testing.T) {
	declared := map[string]schema.DataType{"d": schema.TypeDate, "local": schema.TypeTimestamp, "zoned": schema.TypeTimestampTz}
	rec, s := temporalInput(t, []arrow.Field{
		{Name: "d", Type: arrow.BinaryTypes.String, Nullable: true},
		{Name: "local", Type: &arrow.TimestampType{Unit: arrow.Millisecond, TimeZone: "UTC"}, Nullable: true},
		{Name: "zoned", Type: arrow.BinaryTypes.String, Nullable: true},
		{Name: "other", Type: &arrow.TimestampType{Unit: arrow.Millisecond}, Nullable: true},
	}, `[{"d":"2026-01-02","local":1500,"zoned":"2026-01-02T14:00:00+02:00","other":1},{}]`)
	defer rec.Release()

	dest, err := temporalDestination(s, declared, nil)
	if err != nil {
		t.Fatal(err)
	}
	out, err := normalizeRecord(rec, dest.ArrowSchema(), memory.DefaultAllocator)
	if err != nil {
		t.Fatal(err)
	}
	defer out.Release()
	want := []arrow.DataType{
		arrow.FixedWidthTypes.Date32,
		&arrow.TimestampType{Unit: arrow.Microsecond},
		arrow.FixedWidthTypes.Timestamp_us,
		&arrow.TimestampType{Unit: arrow.Millisecond},
	}
	for i, w := range want {
		if got := out.Column(i).DataType(); !arrow.TypeEqual(got, w) {
			t.Errorf("column %d: type %s, want %s", i, got, w)
		}
	}
	if d := out.Column(0).(*array.Date32).Value(0); d != 20455 {
		t.Errorf("date = %d", d)
	}
	if v := out.Column(1).(*array.Timestamp).Value(0); v != 1_500_000 {
		t.Errorf("local = %d", v)
	}
	if v := out.Column(2).(*array.Timestamp).Value(0); v != 1767355200_000000 {
		t.Errorf("zoned = %d", v)
	}
	if !out.Column(0).IsNull(1) || !out.Column(2).IsNull(1) {
		t.Error("nulls were not kept")
	}
}

func TestTemporalRejections(t *testing.T) {
	rec, s := temporalInput(t, []arrow.Field{{Name: "d", Type: arrow.BinaryTypes.String}}, `[{"d":"yesterday"}]`)
	defer rec.Release()
	declared := map[string]schema.DataType{"d": schema.TypeDate}
	dest, err := temporalDestination(s, declared, nil)
	if err != nil {
		t.Fatal(err)
	}
	_, err = normalizeRecord(rec, dest.ArrowSchema(), memory.DefaultAllocator)
	if !errors.Is(err, ErrInvalidTemporal) || !strings.Contains(err.Error(), `column "d"`) || !strings.Contains(err.Error(), `row 0: value "yesterday"`) {
		t.Errorf("bad value: %v", err)
	}

	table := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "d", Type: iceberg.PrimitiveTypes.String})
	if _, err := temporalDestination(s, declared, table); !errors.Is(err, ErrInvalidTemporal) {
		t.Errorf("table conflict: %v", err)
	}

	num, numSchema := temporalInput(t, []arrow.Field{{Name: "d", Type: arrow.PrimitiveTypes.Int64}}, `[{"d":1}]`)
	defer num.Release()
	if _, err := temporalDestination(numSchema, declared, nil); !errors.Is(err, ErrInvalidTemporal) {
		t.Errorf("number into date: %v", err)
	}
}

// fixedSchemaResolver resolves every write to an existing table of schema table.
type fixedSchemaResolver struct {
	fakeResolver
	table *iceberg.Schema
}

func (r *fixedSchemaResolver) LoadOrCreateForWrite(_ context.Context, ns, tbl string, _ dglakekeeper.SchemaProvider, _ dglakekeeper.Layout) (*dglakekeeper.WriterTarget, error) {
	return &dglakekeeper.WriterTarget{BasePath: "s3://warehouse/" + ns + "/" + tbl + "/data/", TableUUID: uuid.New(), Schema: r.table}, nil
}

func temporalServer(t *testing.T, table *iceberg.Schema, cols ...iospec.Column) (*ServerV2, *fakeDataPlane) {
	t.Helper()
	s, p := newWriteTestServer(t, &Config{Outputs: []iospec.Output{{Table: "raw.orders", Columns: cols}}})
	if table != nil {
		s.lakekeeperResolver = &fixedSchemaResolver{table: table}
	}
	return s, p
}

func openText(t *testing.T, s *ServerV2, f pb.DataFormat, cols ...*pb.ColumnDef) string {
	t.Helper()
	req := &pb.OpenWriterRequest{Bucket: "raw", Table: "orders", InputFormat: f}
	if len(cols) > 0 {
		req.Schema = &pb.Schema{Columns: cols}
	}
	open, err := s.OpenWriter(context.Background(), req)
	if err != nil {
		t.Fatalf("OpenWriter: %v", err)
	}
	return open.WriterId
}

// Text written into a date or timestamp column takes only the strict string
// grammar and null, whether the column is declared by the output entry, typed
// by the writer's schema or the existing table's, and whether the schema is
// explicit or inferred.
func TestTemporalTextIsStrict(t *testing.T) {
	declared := []iospec.Column{{Name: "at", Type: "timestamptz"}, {Name: "d", Type: "date"}}
	writer := []*pb.ColumnDef{{Name: "at", Type: "timestamptz", Nullable: true}, {Name: "d", Type: "date", Nullable: true}}
	table := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "at", Type: iceberg.PrimitiveTypes.TimestampTz},
		iceberg.NestedField{ID: 2, Name: "d", Type: iceberg.PrimitiveTypes.Date})
	setups := []struct {
		name     string
		declared []iospec.Column
		writer   []*pb.ColumnDef
		table    *iceberg.Schema
	}{
		{"declared, explicit schema", declared, writer, nil},
		{"declared, inferred schema", declared, nil, nil},
		{"writer schema only", nil, writer, nil},
		{"table only, inferred schema", nil, nil, table},
	}
	const good = `{"at":"2026-01-02T12:00:00Z","d":"2026-01-02"}`
	jsonRows := map[string]int{
		good:                                 http.StatusOK,
		`{"at":null,"d":null}`:               http.StatusOK,
		`{"at":1700000000,"d":"2026-01-02"}`: http.StatusBadRequest,
		`{"at":1.5,"d":"2026-01-02"}`:        http.StatusBadRequest,
		`{"at":"2026-01-02 12:00:00","d":"2026-01-02"}`:       http.StatusBadRequest,
		`{"at":"2026-01-02T12:00:00+24:00","d":"2026-01-02"}`: http.StatusBadRequest,
		`{"at":"2026-01-02T12:00:00Z","d":"01/02/2026"}`:      http.StatusBadRequest,
		`{"at":"2026-01-02T12:00:00Z","d":20455}`:             http.StatusBadRequest,
	}
	csvRows := map[string]int{
		"at,d\n2026-01-02T12:00:00Z,2026-01-02\n": http.StatusOK,
		"at,d\n1700000000,2026-01-02\n":           http.StatusBadRequest,
		"at,d\n2026-01-02T12:00:00Z,01/02/2026\n": http.StatusBadRequest,
	}
	for _, st := range setups {
		for format, rows := range map[pb.DataFormat]map[string]int{
			pb.DataFormat_FORMAT_JSONL: jsonRows, pb.DataFormat_FORMAT_CSV: csvRows,
		} {
			for row, want := range rows {
				s, _ := temporalServer(t, st.table, st.declared...)
				got := httpWrite(s, openText(t, s, format, st.writer...), []byte(row))
				if got.Code != want {
					t.Errorf("%s %s %q = %d %s, want %d", st.name, format, row, got.Code, got.Body.String(), want)
				}
			}
		}
	}
}

// A declaration differing from the existing table's column type fails the
// writer, so the table's type never converts it silently.
func TestDeclaredColumnConflictsWithTable(t *testing.T) {
	table := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "at", Type: iceberg.PrimitiveTypes.TimestampTz},
		iceberg.NestedField{ID: 2, Name: "n", Type: iceberg.PrimitiveTypes.Int64})
	for _, col := range []iospec.Column{
		{Name: "at", Type: "string"}, {Name: "at", Type: "timestamp"}, {Name: "n", Type: "string"}, {Name: "n", Type: "date"},
	} {
		for _, writer := range [][]*pb.ColumnDef{nil, {{Name: col.Name, Type: "string", Nullable: true}}} {
			s, _ := temporalServer(t, table, col)
			req := &pb.OpenWriterRequest{Bucket: "raw", Table: "orders", InputFormat: pb.DataFormat_FORMAT_JSON}
			if writer != nil {
				req.Schema = &pb.Schema{Columns: writer}
			}
			_, err := s.OpenWriter(context.Background(), req)
			want := fmt.Sprintf("column %q is declared %s but the existing table has it as", col.Name, col.Type)
			if status.Code(err) != codes.InvalidArgument || !strings.Contains(err.Error(), want) {
				t.Errorf("%v writer=%v: %v", col, writer, err)
			}
		}
	}
	s, _ := temporalServer(t, table, iospec.Column{Name: "at", Type: "timestamptz"}, iospec.Column{Name: "n", Type: "int"})
	openText(t, s, pb.DataFormat_FORMAT_JSON)
}

func TestDate64Range(t *testing.T) {
	const day = int64(86_400_000)
	for _, tc := range []struct {
		ms   int64
		want int64 // days
		ok   bool
	}{
		{-1, -1, true},
		{math.MaxInt32 * day, math.MaxInt32, true},
		{(math.MaxInt32+1)*day - 1, math.MaxInt32, true},
		{(math.MaxInt32 + 1) * day, 0, false},
		{math.MinInt32 * day, math.MinInt32, true},
		{math.MinInt32*day - 1, 0, false},
	} {
		ms, ok := tc.ms, tc.ok
		b := array.NewDate64Builder(memory.DefaultAllocator)
		b.Append(arrow.Date64(ms))
		in := b.NewArray()
		b.Release()
		out, err := toTemporal(in, arrow.FixedWidthTypes.Date32, memory.DefaultAllocator)
		in.Release()
		if !ok {
			if !errors.Is(err, ErrInvalidTemporal) {
				t.Errorf("%d: %v, want ErrInvalidTemporal", ms, err)
			}
			continue
		}
		if err != nil {
			t.Errorf("%d: %v", ms, err)
			continue
		}
		if got := int64(out.(*array.Date32).Value(0)); got != tc.want {
			t.Errorf("%d = day %d, want %d", ms, got, tc.want)
		}
		out.Release()
	}
}

// Timestamps of other units reach the plane as microseconds: nanoseconds are
// floored, nulls kept and seconds or milliseconds out of range rejected.
func TestTemporalUnitsAtTheGateway(t *testing.T) {
	cases := []struct {
		unit arrow.TimeUnit
		in   int64
		want int64
		code int
	}{
		{arrow.Nanosecond, -1, -1, http.StatusOK},
		{arrow.Nanosecond, -1001, -2, http.StatusOK},
		{arrow.Nanosecond, 1999, 1, http.StatusOK},
		{arrow.Second, math.MaxInt64 / 1000, 0, http.StatusBadRequest},
		{arrow.Millisecond, math.MinInt64 / 10, 0, http.StatusBadRequest},
	}
	for _, tc := range cases {
		sc := arrow.NewSchema([]arrow.Field{{Name: "at", Type: &arrow.TimestampType{Unit: tc.unit}, Nullable: true}}, nil)
		b := array.NewRecordBuilder(memory.DefaultAllocator, sc)
		b.Field(0).(*array.TimestampBuilder).Append(arrow.Timestamp(tc.in))
		b.Field(0).AppendNull()
		rec := b.NewRecordBatch()
		b.Release()
		s, p := temporalServer(t, nil, iospec.Column{Name: "at", Type: "timestamp"})
		resp := httpWrite(s, openIPCWriter(t, s, "orders"), ipcPayload(t, rec))
		rec.Release()
		if resp.Code != tc.code {
			t.Errorf("%s %d = %d %s, want %d", tc.unit, tc.in, resp.Code, resp.Body.String(), tc.code)
			continue
		}
		if tc.code != http.StatusOK {
			continue
		}
		_, batches := writtenBatches(t, p)
		col := batches[0].Column(0).(*array.Timestamp)
		if col.DataType().(*arrow.TimestampType).Unit != arrow.Microsecond || int64(col.Value(0)) != tc.want || !col.IsNull(1) {
			t.Errorf("%s %d: wrote %s", tc.unit, tc.in, col)
		}
	}
}
