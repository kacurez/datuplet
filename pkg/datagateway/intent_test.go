package datagateway

import (
	"bytes"
	"encoding/json"
	"math"
	"reflect"
	"strings"
	"testing"

	"github.com/apache/iceberg-go"
	icebergtable "github.com/apache/iceberg-go/table"
	"github.com/google/uuid"

	"github.com/datuplet/datuplet/pkg/commitproto"
	"github.com/datuplet/datuplet/pkg/icebergjob"
)

// Every value the partitioner makes comes back from the stored intent with the
// same Go type, which the manifest is written with.
func TestPartitionValueRoundTrip(t *testing.T) {
	tests := []struct {
		v    any
		typ  iceberg.Type
		want string // type and JSON
	}{
		{nil, iceberg.PrimitiveTypes.Int64, `long null`},
		{int32(-7), iceberg.PrimitiveTypes.Int32, `int -7`},
		{int64(math.MinInt64), iceberg.PrimitiveTypes.Int64, `long -9223372036854775808`},
		{float32(0.1), iceberg.PrimitiveTypes.Float32, `float 0.1`},
		{math.Copysign(0, -1), iceberg.PrimitiveTypes.Float64, `double -0`},
		{math.Inf(-1), iceberg.PrimitiveTypes.Float64, `double "-Infinity"`},
		{float32(math.Inf(1)), iceberg.PrimitiveTypes.Float32, `float "Infinity"`},
		{true, iceberg.PrimitiveTypes.Bool, `boolean true`},
		{"a/\"ž\x00", iceberg.PrimitiveTypes.String, `string "a/\"ž\u0000"`},
		{[]byte{0, 0xab}, iceberg.PrimitiveTypes.Binary, `binary "00AB"`},
		{[]byte{1, 2}, iceberg.FixedTypeOf(2), `fixed[2] "0102"`},
		{iceberg.Date(-1), iceberg.PrimitiveTypes.Date, `date "1969-12-31"`},
		{iceberg.Date(math.MaxInt32), iceberg.PrimitiveTypes.Date, `date "5881580-07-11"`},
		{iceberg.Date(math.MinInt32), iceberg.PrimitiveTypes.Date, `date "-5877641-06-23"`},
		{iceberg.Timestamp(-1), iceberg.PrimitiveTypes.Timestamp, `timestamp "1969-12-31T23:59:59.999999"`},
		{iceberg.Timestamp(1), iceberg.PrimitiveTypes.TimestampTz, `timestamptz "1970-01-01T00:00:00.000001+00:00"`},
		{iceberg.Timestamp(math.MaxInt64), iceberg.PrimitiveTypes.TimestampTz, `timestamptz "294247-01-10T04:00:54.775807+00:00"`},
		{iceberg.Timestamp(math.MinInt64), iceberg.PrimitiveTypes.Timestamp, `timestamp "-290308-12-21T19:59:05.224192"`},
	}
	for _, tc := range tests {
		enc, err := encodePartitionValue(tc.v, tc.typ)
		if err != nil {
			t.Errorf("%v: %v", tc.v, err)
			continue
		}
		if got := enc.Type + " " + string(enc.Value); got != tc.want {
			t.Errorf("%v is stored as %s, want %s", tc.v, got, tc.want)
		}
		if got, err := decodePartitionValue(enc); err != nil || !reflect.DeepEqual(got, tc.v) {
			t.Errorf("%s = %T %v, %v; want %T %v", tc.want, got, got, err, tc.v, tc.v)
		}
	}
	nan, err := encodePartitionValue(math.NaN(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := decodePartitionValue(nan); err != nil || !math.IsNaN(got.(float64)) {
		t.Errorf("NaN = %v, %v", got, err)
	}
	if _, err := encodePartitionValue("\xff", nil); err == nil {
		t.Error("a string that JSON would change is accepted")
	}
	if _, err := decodePartitionValue(commitproto.PartitionValue{Type: "uuid", Value: json.RawMessage(`"x"`)}); err == nil {
		t.Error("an unsupported type is accepted")
	}
}

// The commit is the same after the intent went to pipeline-api and back.
func TestCommitJobFromStoredIntent(t *testing.T) {
	sc := iceberg.NewSchema(3,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64},
		iceberg.NestedField{ID: 2, Name: "ts", Type: iceberg.PrimitiveTypes.TimestampTz})
	spec := iceberg.NewPartitionSpecID(4,
		iceberg.PartitionField{SourceIDs: []int{2}, FieldID: 1001, Name: "ts_day", Transform: iceberg.DayTransform{}},
		iceberg.PartitionField{SourceIDs: []int{1}, FieldID: 1002, Name: "id_bucket", Transform: iceberg.BucketTransform{NumBuckets: 8}})
	order, err := icebergtable.NewSortOrder(2, []icebergtable.SortField{{SourceIDs: []int{1}, Transform: iceberg.IdentityTransform{}, Direction: icebergtable.SortASC, NullOrder: icebergtable.NullsFirst}})
	if err != nil {
		t.Fatal(err)
	}
	layout := &icebergjob.Layout{PartitionSpec: spec, SortOrder: order, DeclaresSpec: true, DeclaresOrder: true}
	tuples := []map[int]any{{1001: iceberg.Date(20000), 1002: int32(3)}, {1001: nil, 1002: int32(0)}}
	ws := &writerState{tableUUID: uuid.New(), basePath: "s3://b/t/data/", layout: layout, partSpec: &spec, tableSchema: sc, files: []WrittenFile{
		{Path: "s3://b/t/data/a.parquet", Rows: 5, Bytes: 50, SpecID: 4, Partition: tuples[0], SortOrderID: 2},
		{Path: "s3://b/t/data/b.parquet", Rows: 6, Bytes: 60, SpecID: 4, Partition: tuples[1]},
	}}
	table, ok, err := (&outputTable{bucket: "raw", table: "t", mode: icebergjob.WriteModeFullLoad, writers: []*writerState{ws}}).intent()
	if err != nil || !ok {
		t.Fatalf("intent = %v, %v", ok, err)
	}
	intent := commitproto.Intent{Tables: []commitproto.TableIntent{table}}
	if err := intent.Validate(); err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(commitproto.NewPreparedIntent(uuid.New(), uuid.New(), 1, intent))
	if err != nil {
		t.Fatal(err)
	}
	var stored commitproto.PreparedIntent
	if err := commitproto.Decode(bytes.NewReader(raw), &stored); err != nil {
		t.Fatal(err)
	}
	jobs, err := commitJobs(&stored)
	if err != nil || len(jobs) != 1 {
		t.Fatalf("jobs = %+v, %v", jobs, err)
	}
	j := jobs[0]
	if j.Namespace != "raw" || j.Table != "t" || j.TableUUID != ws.tableUUID || j.SchemaID != 3 || j.Mode != icebergjob.WriteModeFullLoad || j.Rows != 11 ||
		j.Key != stored.CommitKeys["raw.t"] || strings.Join(j.DataPaths, " ") != "s3://b/t/data/a.parquet s3://b/t/data/b.parquet" {
		t.Errorf("job = %+v", j)
	}
	p := j.Partition
	if p.SpecID != 4 || !reflect.DeepEqual(p.Tuples, tuples) || !reflect.DeepEqual(p.SortOrderIDs, []int{2, 0}) ||
		!p.Layout.PartitionSpec.Equals(spec) || !p.Layout.SortOrder.Equals(order) || !p.Layout.DeclaresSpec || !p.Layout.DeclaresOrder {
		t.Errorf("partition = %+v, layout %+v", p, p.Layout)
	}
	if table.SchemaID != 3 {
		t.Errorf("schema id = %d", table.SchemaID)
	}
}

// Writers that found different tables under one name do not share a commit.
func TestIntentRefusesRecreatedTable(t *testing.T) {
	ws := func() *writerState { return &writerState{tableUUID: uuid.New(), basePath: "x"} }
	_, _, err := (&outputTable{bucket: "raw", table: "t", mode: icebergjob.WriteModeFullLoad, writers: []*writerState{ws(), ws()}}).intent()
	if err == nil || !strings.Contains(err.Error(), "the table raw.t changed") {
		t.Errorf("err = %v", err)
	}
}

// Neither do writers that found different schemas of one table.
func TestIntentRefusesMixedSchemas(t *testing.T) {
	id := uuid.New()
	ws := func(schema int) *writerState {
		return &writerState{tableUUID: id, basePath: "x", tableSchema: iceberg.NewSchema(schema, iceberg.NestedField{ID: 1, Name: "a", Type: iceberg.PrimitiveTypes.Int64})}
	}
	out := func(schemas ...int) error {
		o := &outputTable{bucket: "raw", table: "t", mode: icebergjob.WriteModeFullLoad}
		for _, s := range schemas {
			o.writers = append(o.writers, ws(s))
		}
		_, _, err := o.intent()
		return err
	}
	if err := out(2, 2); err != nil {
		t.Error(err)
	}
	if err := out(2, 3); err == nil || !strings.Contains(err.Error(), "the schema of table raw.t changed") {
		t.Errorf("err = %v", err)
	}
}
