package datagateway

import (
	"bytes"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/iceberg-go"
	"github.com/google/uuid"

	"github.com/datuplet/datuplet/pkg/commitproto"
	dglakekeeper "github.com/datuplet/datuplet/pkg/datagateway/lakekeeper"
	"github.com/datuplet/datuplet/pkg/datagateway/schema"
	"github.com/datuplet/datuplet/pkg/icebergjob"
	"github.com/datuplet/datuplet/pkg/pipeline/iospec"
)

func upsertOutput(key ...string) *iospec.Output {
	return &iospec.Output{Table: "raw.t", Write: &iospec.Write{Mode: iospec.WriteModeUpsert, Key: key}}
}

func TestCheckUpsert(t *testing.T) {
	rows, err := schema.NewSchemaFromArrow(arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
		{Name: "day", Type: arrow.FixedWidthTypes.Date32, Nullable: true},
		{Name: "price", Type: arrow.PrimitiveTypes.Float64, Nullable: true},
	}, nil))
	if err != nil {
		t.Fatal(err)
	}
	with := func(out *iospec.Output, change func(*iospec.Output)) *iospec.Output { change(out); return out }
	parts := func(fields ...iospec.PartitionField) func(*iospec.Output) {
		return func(o *iospec.Output) { o.PartitionBy = fields }
	}
	for name, tc := range map[string]struct {
		out  *iospec.Output
		want string // "" for a valid one
	}{
		"key":             {upsertOutput("id", "day"), ""},
		"not an upsert":   {&iospec.Output{Table: "raw.t"}, ""},
		"no key":          {upsertOutput(), "needs write.key"},
		"column twice":    {upsertOutput("id", "id"), `"id" is in write.key twice`},
		"no such column":  {upsertOutput("nope"), `no column "nope"`},
		"float":           {upsertOutput("id", "price"), `column "price" has type`},
		"copy_on_write":   {with(upsertOutput("id"), func(o *iospec.Output) { o.Write.Strategy = iospec.StrategyCopyOnWrite }), ""},
		"other strategy":  {with(upsertOutput("id"), func(o *iospec.Output) { o.Write.Strategy = "merge" }), `unknown write.strategy "merge"`},
		"partition":       {with(upsertOutput("id", "day"), parts(iospec.PartitionField{Column: "day", Transform: "month"})), ""},
		"other partition": {with(upsertOutput("id"), parts(iospec.PartitionField{Column: "id", Transform: "bucket[4]"}, iospec.PartitionField{Column: "day", Transform: "month"})), "partitioned by day, which write.key does not have"},
	} {
		err := checkUpsert(tc.out, "raw", "t", rows)
		if tc.want == "" && err != nil || tc.want != "" && (err == nil || !strings.Contains(err.Error(), tc.want)) {
			t.Errorf("%s: err = %v, want %q", name, err, tc.want)
		}
	}
}

func TestCheckUpsertTarget(t *testing.T) {
	target := func(version int, fields ...iceberg.PartitionField) *dglakekeeper.WriterTarget {
		return &dglakekeeper.WriterTarget{FormatVersion: version, Spec: iceberg.NewPartitionSpecID(1, fields...), Schema: iceberg.NewSchema(0,
			iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64},
			iceberg.NestedField{ID: 2, Name: "day", Type: iceberg.PrimitiveTypes.Date},
			iceberg.NestedField{ID: 3, Name: "uuid", Type: iceberg.PrimitiveTypes.UUID})}
	}
	field := func(source int, tr iceberg.Transform) iceberg.PartitionField {
		return iceberg.PartitionField{SourceIDs: []int{source}, FieldID: 1000 + source, Name: "p", Transform: tr}
	}
	for name, tc := range map[string]struct {
		out    *iospec.Output
		target *dglakekeeper.WriterTarget
		want   string
	}{
		"flat":             {upsertOutput("id"), target(2), ""},
		"partition in key": {upsertOutput("id", "day"), target(3, field(2, iceberg.DayTransform{})), ""},
		"void partition":   {upsertOutput("id"), target(3, field(2, iceberg.VoidTransform{})), ""},
		"other partition":  {upsertOutput("id"), target(3, field(2, iceberg.DayTransform{})), "partitioned by day"},
		"format version 1": {upsertOutput("id"), target(1), "format version 1"},
		"no such column":   {upsertOutput("nope"), target(2), `no column "nope"`},
		"type":             {upsertOutput("uuid"), target(2), "type uuid"},
		"not an upsert":    {&iospec.Output{Table: "raw.t"}, target(1), ""},
	} {
		err := checkUpsertTarget(tc.out, "raw", "t", tc.target)
		if tc.want == "" && err != nil || tc.want != "" && (!errors.Is(err, ErrInvalidKey) || !strings.Contains(err.Error(), tc.want)) {
			t.Errorf("%s: err = %v, want %q", name, err, tc.want)
		}
	}
}

// The commit is the same after the intent went to pipeline-api and back.
func TestUpsertJobFromStoredIntent(t *testing.T) {
	for strategy, content := range map[string]string{"equality_delete": "equality_delete", "copy_on_write": "keys"} {
		t.Run(strategy, func(t *testing.T) { testUpsertJobFromStoredIntent(t, strategy, content) })
	}
}

func testUpsertJobFromStoredIntent(t *testing.T, strategy, content string) {
	sc := iceberg.NewSchema(3, iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64})
	spec := iceberg.NewPartitionSpecID(4, iceberg.PartitionField{SourceIDs: []int{1}, FieldID: 1001, Name: "b", Transform: iceberg.BucketTransform{NumBuckets: 8}})
	tuple := map[int]any{1001: int32(3)}
	ws := &writerState{tableUUID: uuid.New(), basePath: "x", partSpec: &spec, tableSchema: sc,
		files: []WrittenFile{{Path: "s3://b/t/a.parquet", Rows: 5, Bytes: 50, SpecID: 4, Partition: tuple}}}
	table, _, err := (&outputTable{bucket: "raw", table: "t", mode: icebergjob.WriteModeUpsert, key: []string{"id"}, strategy: strategy, writers: []*writerState{ws}}).intent()
	if err != nil {
		t.Fatal(err)
	}
	deletes, err := intentFile(WrittenFile{Path: "s3://b/t/d.parquet", Rows: 5, Bytes: 9, SpecID: 4, Partition: tuple, EqualityIDs: []int{1}}, sc, &spec)
	if err != nil {
		t.Fatal(err)
	}
	deletes.Content = keyContents[strategy]
	table.Files = append(table.Files, deletes)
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
	if in := stored.Intent.Tables[0]; in.Strategy != strategy || in.Files[1].Content != content || !reflect.DeepEqual(in.Key, []string{"id"}) {
		t.Errorf("intent %+v", in)
	}
	jobs, err := commitJobs(&stored)
	if err != nil || len(jobs) != 1 {
		t.Fatalf("jobs = %+v, %v", jobs, err)
	}
	j := jobs[0]
	if j.Mode != icebergjob.WriteModeUpsert || j.Strategy != strategy || j.Rows != 5 || len(j.DataPaths) != 2 || !reflect.DeepEqual(j.Partition.EqualityIDs, [][]int{nil, {1}}) ||
		!reflect.DeepEqual(j.Partition.Tuples, []map[int]any{tuple, tuple}) {
		t.Errorf("job = %+v, partition %+v", j, j.Partition)
	}

	for other := range keyContents {
		stored.Intent.Tables[0].Strategy = other
		if _, err := commitJobs(&stored); (err == nil) != (other == strategy) {
			t.Errorf("as an intent by %s: %v", other, err)
		}
	}
	stored.Intent.Tables[0].Strategy = "merge"
	if _, err := commitJobs(&stored); err == nil {
		t.Error("an intent of an unknown strategy became a job")
	}
	stored.Intent.Tables[0].Mode, stored.Intent.Tables[0].Strategy = "append", ""
	if _, err := commitJobs(&stored); err == nil {
		t.Error("an append with equality deletes became a job")
	}
}

func TestWritersOfOneUpsert(t *testing.T) {
	writer := func(key, strategy string) *writerState {
		out := upsertOutput(key)
		out.Write.Strategy = strategy
		return &writerState{bucket: "raw", table: "t", output: out}
	}
	s := &ServerV2{writers: map[string]*writerState{}}
	for _, step := range []struct{ key, strategy, want string }{
		{"id", "copy_on_write", ""},
		{"id", "copy_on_write", ""},
		{"id", "equality_delete", "another write.strategy"},
		{"id", "", "another write.strategy"},
		{"day", "copy_on_write", "another write.key"},
	} {
		if err := s.registerWriter(writer(step.key, step.strategy)); step.want == "" && err != nil || step.want != "" && (err == nil || !strings.Contains(err.Error(), step.want)) {
			t.Errorf("%+v: %v", step, err)
		}
	}
}
