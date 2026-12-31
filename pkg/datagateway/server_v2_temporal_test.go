package datagateway

import (
	"errors"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/iceberg-go"

	"github.com/datuplet/datuplet/pkg/datagateway/schema"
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
