package iospec

import (
	"math"
	"strconv"
	"strings"
	"testing"

	"github.com/apache/iceberg-go"
)

// want is an expected finding: its path under "io" and a part of its message.
type want struct{ path, msg string }

func checkFindings(t *testing.T, got []Finding, wants []want) {
	t.Helper()
	if len(got) != len(wants) {
		t.Fatalf("findings = %+v, want %+v", got, wants)
	}
	for i, w := range wants {
		if got[i].Path != "io"+w.path || !strings.Contains(got[i].Message, w.msg) || got[i].Severity != "error" {
			t.Errorf("finding %d = %+v, want %+v", i, got[i], w)
		}
	}
}

func TestValidateInputs(t *testing.T) {
	read := func(mode string) *Read { return &Read{Mode: mode} }
	window := func(column, last string) *Read { return &Read{Mode: "window", Column: column, Last: last} }
	for _, tc := range []struct {
		name  string
		in    []Input
		wants []want
	}{
		{"none", nil, nil},
		{"valid", wantInputs, nil},
		{"neither table nor bucket", []Input{{Alias: "a"}}, []want{{"[0]", "one of table or bucket is required"}}},
		{"both table and bucket", []Input{{Table: "raw.a", Bucket: "raw"}}, []want{{"[0]", "mutually exclusive"}}},
		{"no dot", []Input{{Table: "orders"}}, []want{{"[0].table", "must be <bucket>.<table>"}}},
		{"two dots", []Input{{Table: "raw.a.b"}}, []want{{"[0].table", `table name "a.b" is invalid`}}},
		{"empty bucket part", []Input{{Table: ".a"}}, []want{{"[0].table", "bucket name is required"}}},
		{"empty table part", []Input{{Table: "raw."}}, []want{{"[0].table", "table name is required"}}},
		{"bad bucket part", []Input{{Table: "Raw.a"}}, []want{{"[0].table", `bucket name "Raw" is invalid`}}},
		{"short bucket", []Input{{Bucket: "ab"}}, []want{{"[0].bucket", `bucket name "ab" is invalid`}}},
		{"dotted bucket", []Input{{Bucket: "raw.a"}}, []want{{"[0].bucket", "cannot contain dots"}}},
		{"uppercase table", []Input{{Table: "raw.Orders"}}, []want{{"[0].table", `table name "Orders" is invalid`}}},
		{"table starting with a digit", []Input{{Table: "raw.1a"}}, []want{{"[0].table", "is invalid"}}},
		{"table with underscore and digit", []Input{{Table: "raw._a1"}}, nil},
		{"bad alias", []Input{{Table: "raw.a", Alias: "A-b"}}, []want{{"[0].alias", `alias "A-b" is invalid`}}},

		{"alias on bucket", []Input{{Bucket: "raw", Alias: "a"}}, []want{{"[0].alias", "belongs to table entries"}}},
		{"default read on bucket", []Input{{Bucket: "raw", Read: read("all")}}, []want{{"[0].read", "belongs to table entries"}}},
		{"empty read on bucket", []Input{{Bucket: "raw", Read: &Read{}}}, []want{{"[0].read", "belongs to table entries"}}},
		{"other read on bucket", []Input{{Bucket: "raw", Read: read("window")}}, []want{
			{"[0].read", "belongs to table entries"},
		}},

		{"window", []Input{{Table: "raw.a", Read: window("ts", "7d")}, {Table: "raw.b", Read: window("ts", "36h")}}, nil},
		{"window without fields", []Input{{Table: "raw.a", Read: read("window")}}, []want{
			{"[0].read.column", "read.column is required with read.mode window"},
			{"[0].read.last", "read.last is required with read.mode window"},
		}},
		{"window on a nested column", []Input{{Table: "raw.a", Read: window("meta.ts", "7d")}}, []want{{"[0].read.column", `read.column "meta.ts" must be a top-level column`}}},
		{"window without unit", []Input{{Table: "raw.a", Read: window("ts", "7")}}, []want{{"[0].read.last", `invalid read.last "7"`}}},
		{"window fields with all", []Input{{Table: "raw.a", Read: &Read{Mode: "all", Column: "ts", Last: "7d"}}}, []want{
			{"[0].read.column", "read.column belongs to read.mode window"},
			{"[0].read.last", "read.last belongs to read.mode window"},
		}},
		{"window fields with the default mode", []Input{{Table: "raw.a", Read: &Read{Last: "7d"}}}, []want{{"[0].read.last", "read.last belongs to read.mode window"}}},
		{"new", []Input{{Table: "raw.a", Read: read("new")}, {Table: "raw.b", Read: &Read{Mode: "new", OnRewrite: "fail"}}, {Table: "raw.c", Read: &Read{Mode: "new", OnRewrite: "rebuild"}}}, nil},
		{"new with window fields", []Input{{Table: "raw.a", Read: &Read{Mode: "new", Column: "ts", Last: "7d"}}}, []want{
			{"[0].read.column", "read.column belongs to read.mode window"},
			{"[0].read.last", "read.last belongs to read.mode window"},
		}},
		{"unknown onRewrite", []Input{{Table: "raw.a", Read: &Read{Mode: "new", OnRewrite: "skip"}}}, []want{{"[0].read.onRewrite", `invalid read.onRewrite "skip" (supported: fail, rebuild)`}}},
		{"onRewrite with the default mode", []Input{{Table: "raw.a", Read: &Read{OnRewrite: "fail"}}}, []want{{"[0].read.onRewrite", "read.onRewrite belongs to read.mode new"}}},
		{"onRewrite with window", []Input{{Table: "raw.a", Read: &Read{Mode: "window", Column: "ts", Last: "7d", OnRewrite: "fail"}}}, []want{{"[0].read.onRewrite", "read.onRewrite belongs to read.mode new"}}},
		{"unknown mode", []Input{{Table: "raw.a", Read: read("ALL")}}, []want{{"[0].read.mode", `invalid read.mode "ALL" (supported: all, window, new)`}}},

		{"duplicate alias", []Input{{Table: "raw.a", Alias: "x"}, {Table: "raw.b", Alias: "x"}},
			[]want{{"[1].alias", `name "x" is already used at io[0]`}}},
		{"same table twice", []Input{{Table: "raw.a"}, {Table: "raw.a"}},
			[]want{{"[1].table", `name "a" is already used at io[0]`}}},
		{"same table name in two buckets", []Input{{Table: "raw.a"}, {Table: "staging.a"}},
			[]want{{"[1].table", `name "a" is already used at io[0]; set an alias`}}},
		{"same table name told apart by alias", []Input{{Table: "raw.a"}, {Table: "staging.a", Alias: "staged"}}, nil},
		{"same table under two names", []Input{{Table: "raw.a", Alias: "a"}, {Table: "raw.a", Alias: "prev"}}, nil},
		{"same table, alias repeats its name", []Input{{Table: "raw.a"}, {Table: "raw.a", Alias: "a"}},
			[]want{{"[1].alias", `name "a" is already used at io[0]`}}},
		{"alias is a later table's name", []Input{{Table: "raw.a", Alias: "b"}, {Table: "raw.b"}},
			[]want{{"[0].alias", `alias "b" is the name of table "raw.b" at io[1]`}}},
		{"alias is an aliased table's name", []Input{{Table: "raw.b", Alias: "x"}, {Table: "raw.a", Alias: "b"}},
			[]want{{"[1].alias", `alias "b" is the name of table "raw.b" at io[0]`}}},
		{"alias is its own table's name", []Input{{Table: "raw.a", Alias: "a"}, {Table: "raw.b"}}, nil},
		{"same bucket twice", []Input{{Bucket: "raw"}, {Bucket: "raw"}},
			[]want{{"[1].bucket", `bucket "raw" is already listed at io[0]`}}},
		{"table inside a listed bucket", []Input{{Bucket: "raw"}, {Table: "raw.a"}}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			checkFindings(t, ValidateInputs("io", tc.in), tc.wants)
		})
	}
}

func TestValidateOutputs(t *testing.T) {
	write := func(mode string) *Write { return &Write{Mode: mode} }
	for _, tc := range []struct {
		name  string
		out   []Output
		wants []want
	}{
		{"none", nil, nil},
		{"valid", wantOutputs, nil},
		{"neither table nor bucket", []Output{{}}, []want{{"[0]", "one of table or bucket is required"}}},
		{"both table and bucket", []Output{{Table: "raw.a", Bucket: "raw"}}, []want{{"[0]", "mutually exclusive"}}},
		{"bad table", []Output{{Table: "raw.A"}}, []want{{"[0].table", "is invalid"}}},

		{"bucket with table-only fields",
			[]Output{{
				Bucket: "raw", Alias: "a", Write: write("append"),
				PartitionBy: []PartitionField{{Column: "c"}},
				Columns:     []Column{{Name: "c", Type: "int"}},
			}},
			[]want{
				{"[0].alias", "belongs to table entries"},
				{"[0].partitionBy", "belongs to table entries"},
				{"[0].columns", "belongs to table entries"},
			}},

		{"replace", []Output{{Table: "raw.a", Write: write("replace")}}, nil},
		{"replace_partitions",
			[]Output{{Table: "raw.a", Write: write("replace_partitions"), PartitionBy: []PartitionField{{Column: "v", Transform: "void"}, {Column: "c"}}}}, nil},
		{"replace_partitions without partitionBy", []Output{{Table: "raw.a", Write: write("replace_partitions")}},
			[]want{{"[0].partitionBy", "needs partitionBy with at least one field that is not void"}}},
		{"replace_partitions with void fields only",
			[]Output{{Table: "raw.a", Write: write("replace_partitions"), PartitionBy: []PartitionField{{Column: "c", Transform: "void"}}}},
			[]want{{"[0].partitionBy", "needs partitionBy with at least one field that is not void"}}},
		{"replace_partitions on a bucket", []Output{{Bucket: "raw", Write: write("replace_partitions")}},
			[]want{{"[0].write.mode", "replace_partitions belongs to table entries"}}},
		{"upsert", []Output{{Table: "raw.a", Write: &Write{Mode: "upsert", Key: []string{"id"}}}}, nil},
		{"upsert with strategy, partitions and columns", []Output{{
			Table:       "raw.a",
			Write:       &Write{Mode: "upsert", Key: []string{"id", "day"}, Strategy: "equality_delete"},
			PartitionBy: []PartitionField{{Column: "day", Transform: "month"}, {Column: "x", Transform: "void"}},
			Columns:     []Column{{Name: "id", Type: "long"}, {Name: "day", Type: "date"}},
		}}, nil},
		{"upsert without key", []Output{{Table: "raw.a", Write: write("upsert")}},
			[]want{{"[0].write.key", "needs write.key"}}},
		{"upsert with empty key", []Output{{Table: "raw.a", Write: &Write{Mode: "upsert", Key: []string{}}}},
			[]want{{"[0].write.key", "needs write.key"}}},
		{"upsert on a bucket", []Output{{Bucket: "raw", Write: &Write{Mode: "upsert", Key: []string{"id"}}}},
			[]want{{"[0].write.mode", "upsert belongs to table entries"}}},
		{"upsert key names", []Output{{Table: "raw.a", Write: &Write{Mode: "upsert", Key: []string{"id", "", "a.b", "id"}}}},
			[]want{
				{"[0].write.key[1]", "column is required"},
				{"[0].write.key[2]", "without dots"},
				{"[0].write.key[3]", `duplicate key column "id"`},
			}},
		{"upsert key and columns", []Output{{
			Table:   "raw.a",
			Write:   &Write{Mode: "upsert", Key: []string{"price", "nope"}},
			Columns: []Column{{Name: "price", Type: "double"}},
		}}, []want{
			{"[0].write.key[0]", "of type double cannot be in write.key"},
			{"[0].write.key[1]", `"nope" is not in columns`},
		}},
		{"upsert without the partition columns", []Output{{
			Table:       "raw.a",
			Write:       &Write{Mode: "upsert", Key: []string{"id"}},
			PartitionBy: []PartitionField{{Column: "day", Transform: "month"}, {Column: "id", Transform: "bucket[4]"}, {Column: "day"}},
		}}, []want{{"[0].write.key", "missing: day)"}}},
		// The next task, which implements copy_on_write, makes this one valid.
		{"upsert copy_on_write", []Output{{Table: "raw.a", Write: &Write{Mode: "upsert", Key: []string{"id"}, Strategy: "copy_on_write"}}},
			[]want{{"[0].write.strategy", "copy_on_write is not available yet"}}},
		{"upsert unknown strategy", []Output{{Table: "raw.a", Write: &Write{Mode: "upsert", Key: []string{"id"}, Strategy: "merge"}}},
			[]want{{"[0].write.strategy", `invalid write.strategy "merge"`}}},
		{"key and strategy of another mode", []Output{{Table: "raw.a", Write: &Write{Mode: "append", Key: []string{"id"}, Strategy: "copy_on_write"}}},
			[]want{
				{"[0].write.key", "write.key belongs to write.mode upsert"},
				{"[0].write.strategy", "write.strategy belongs to write.mode upsert"},
			}},
		{"key without mode", []Output{{Table: "raw.a", Write: &Write{Key: []string{"id"}}}},
			[]want{{"[0].write.key", "write.key belongs to write.mode upsert"}}},
		{"old mode name", []Output{{Bucket: "raw", Write: write("FULL_LOAD")}},
			[]want{{"[0].write.mode", `invalid write.mode "FULL_LOAD" (supported: append, replace, replace_partitions, upsert)`}}},

		{"same table twice", []Output{{Table: "raw.a", Alias: "x"}, {Table: "raw.a", Alias: "y"}},
			[]want{{"[1].table", `table "raw.a" is already listed at io[0]`}}},
		{"same bucket twice", []Output{{Bucket: "raw"}, {Bucket: "raw"}},
			[]want{{"[1].bucket", `bucket "raw" is already listed at io[0]`}}},
		{"duplicate alias", []Output{{Table: "raw.a", Alias: "x"}, {Table: "raw.b", Alias: "x"}},
			[]want{{"[1].alias", `name "x" is already used at io[0]`}}},
		{"alias is another table's name", []Output{{Table: "raw.a", Alias: "b"}, {Table: "raw.b"}},
			[]want{{"[0].alias", `alias "b" is the name of table "raw.b" at io[1]`}}},
		{"same table name in two buckets", []Output{{Table: "raw.a"}, {Table: "staging.a"}}, nil},
		{"table inside a listed bucket", []Output{{Bucket: "raw"}, {Table: "raw.a"}}, nil},

		{"partition field and column paths",
			[]Output{{
				Table:       "raw.a",
				PartitionBy: []PartitionField{{Transform: "week"}},
				Columns:     []Column{{Type: "int"}, {Name: "c", Type: "decimal"}, {Name: "c", Type: "variant"}},
			}},
			[]want{
				{"[0].partitionBy[0].column", "column is required"},
				{"[0].partitionBy[0].transform", `invalid transform "week"`},
				{"[0].columns[0].name", "name is required"},
				{"[0].columns[1].type", `invalid type "decimal"`},
				{"[0].columns[2].name", `duplicate column name "c"`},
			}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			checkFindings(t, ValidateOutputs("io", tc.out), tc.wants)
		})
	}
}

func TestValidateComponent(t *testing.T) {
	all := Input{Table: "raw.b"}
	window := func(last string) Input {
		return Input{Table: "raw.a", Read: &Read{Mode: ReadModeWindow, Column: "ts", Last: last}}
	}
	output := func(mode string, transforms ...string) Output {
		out := Output{Table: "mart.a", Write: &Write{Mode: mode}}
		for _, tr := range transforms {
			out.PartitionBy = append(out.PartitionBy, PartitionField{Column: "ts", Transform: tr})
		}
		return out
	}
	for _, tc := range []struct {
		name  string
		in    []Input
		out   Output
		wants []want
	}{
		{"days into day", []Input{window("7d")}, output("replace_partitions", "day"), nil},
		{"days into hour", []Input{window("7d")}, output("replace_partitions", "hour"), nil},
		{"days into month", []Input{all, window("7d")}, output("replace_partitions", "bucket[4]", "month"),
			[]want{{".outputs[1].partitionBy[1].transform", "a window in days cannot safely replace monthly partitions"}}},
		{"days into year", []Input{window("400d")}, output("replace_partitions", "year"),
			[]want{{".outputs[1].partitionBy[0].transform", "a window in days cannot safely replace yearly partitions"}}},
		{"hours into hour", []Input{window("36h")}, output("replace_partitions", "hour"), nil},
		{"hours into day", []Input{window("36h")}, output("replace_partitions", "day"),
			[]want{{".outputs[1].partitionBy[0].transform", "a window in hours cannot safely replace daily partitions"}}},
		{"hours and days into day", []Input{window("36h"), window("7d")}, output("replace_partitions", "day"),
			[]want{{".outputs[1].partitionBy[0].transform", "a window in hours"}}},
		{"hours into month", []Input{window("36h")}, output("replace_partitions", "month"),
			[]want{{".outputs[1].partitionBy[0].transform", "a window in hours cannot safely replace monthly partitions"}}},
		{"days into bucket only", []Input{window("7d")}, output("replace_partitions", "bucket[4]"),
			[]want{{".outputs[1].partitionBy", "needs a day or hour partition field"}}},
		{"days into identity and truncate", []Input{window("7d")}, output("replace_partitions", "", "truncate[4]"),
			[]want{{".outputs[1].partitionBy", "needs a day or hour partition field"}}},
		{"hours into bucket only", []Input{window("36h")}, output("replace_partitions", "bucket[4]"),
			[]want{{".outputs[1].partitionBy", "needs an hour partition field"}}},
		{"days into bucket and day", []Input{window("7d")}, output("replace_partitions", "bucket[4]", "day"), nil},
		{"days without partitionBy", []Input{window("7d")}, output("replace_partitions"), nil}, // ValidateOutputs reports it
		{"no window", []Input{all}, output("replace_partitions", "bucket[4]", "month"), nil},
		{"append", []Input{window("7d")}, output("append", "bucket[4]"), nil},
		{"replace", []Input{window("7d")}, output("replace", "month"), nil},
		{"invalid last", []Input{window("7w")}, output("replace_partitions", "month"), nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			checkFindings(t, ValidateComponent("io", tc.in, []Output{{Bucket: "raw"}, tc.out}), tc.wants)
		})
	}
}

// The window column and the partition's time column may have different names
// (the SQL can rename it), which is worth a warning.
func TestValidateComponentWindowColumn(t *testing.T) {
	window := func(column string) Input {
		return Input{Table: "raw." + column, Read: &Read{Mode: ReadModeWindow, Column: column, Last: "7d"}}
	}
	day := func(column string) PartitionField { return PartitionField{Column: column, Transform: "day"} }
	for _, tc := range []struct {
		name   string
		in     []Input
		fields []PartitionField
		want   []string
	}{
		{"same", []Input{window("ts")}, []PartitionField{{Column: "id"}, day("ts")}, nil},
		{"one of two time fields", []Input{window("ts")}, []PartitionField{day("other"), day("ts")}, nil},
		{"different", []Input{window("updated_at")}, []PartitionField{{Column: "id"}, day("order_ts")},
			[]string{"window column updated_at, partition time column order_ts: make sure order_ts is derived from updated_at"}},
		{"one window of two, repeated", []Input{window("ts"), window("seen"), window("seen")}, []PartitionField{{Column: "id"}, day("ts")},
			[]string{"window column seen, partition time column ts"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := ValidateComponent("io", tc.in, []Output{{Table: "mart.a", Write: &Write{Mode: WriteModeReplacePartitions}, PartitionBy: tc.fields}})
			if len(got) != len(tc.want) {
				t.Fatalf("findings = %+v, want %q", got, tc.want)
			}
			for i, f := range got {
				if f.Severity != "warning" || f.Path != "io.outputs[0].partitionBy[1].column" || !strings.Contains(f.Message, tc.want[i]) {
					t.Errorf("finding = %+v, want a warning with %q", f, tc.want[i])
				}
			}
		})
	}
}

// A component with an input in mode new sets every mode explicitly.
func TestValidateComponentIncrement(t *testing.T) {
	read := func(mode string) Input { return Input{Table: "raw.t" + mode, Read: &Read{Mode: mode}} }
	partitions := Output{Table: "mart.p", Write: &Write{Mode: WriteModeReplacePartitions}, PartitionBy: []PartitionField{{Column: "id"}}}
	appended := Output{Table: "mart.a", Write: &Write{Mode: WriteModeAppend}}
	for _, tc := range []struct {
		name  string
		in    []Input
		out   []Output
		wants []want
	}{
		{"explicit", []Input{read("new"), read("all"), {Bucket: "raw"}}, []Output{appended, {Bucket: "mart", Write: &Write{Mode: "replace"}}}, nil},
		{"no outputs", []Input{read("new")}, nil, nil},
		{"defaulted input", []Input{read("new"), {Table: "raw.b"}, {Table: "raw.c", Read: &Read{}}}, []Output{appended}, []want{
			{".inputs[1].read.mode", "read.mode is required"}, {".inputs[2].read.mode", "read.mode is required"}}},
		{"defaulted outputs", []Input{read("new")}, []Output{{Table: "mart.a"}, {Bucket: "mart"}}, []want{
			{".outputs[0].write.mode", "write.mode is required"}, {".outputs[1].write.mode", "write.mode is required"}}},
		{"defaults without new", []Input{{Table: "raw.b"}}, []Output{{Table: "mart.a"}}, nil},
		{"replace_partitions, all new", []Input{read("new")}, []Output{partitions}, []want{
			{".outputs[0].write.mode", "write.mode replace_partitions needs an input that reads whole partitions"}}},
		{"replace_partitions, new and all", []Input{read("new"), read("all")}, []Output{partitions}, nil},
		{"replace_partitions, new and bucket", []Input{read("new"), {Bucket: "raw"}}, []Output{partitions}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			checkFindings(t, ValidateComponent("io", tc.in, tc.out), tc.wants)
		})
	}
}

func TestValidateColumnTypes(t *testing.T) {
	for _, typ := range []string{"int", "long", "float", "double", "boolean", "string", "variant", "date", "timestamp", "timestamptz"} {
		checkFindings(t, validateColumns("io", []Column{{Name: "c", Type: typ}}), nil)
	}
	checkFindings(t, validateColumns("io", []Column{{Name: "c"}}), []want{{"[0].type", `invalid type ""`}})
}

func TestValidatePartitionByColumnTypes(t *testing.T) {
	for _, tc := range []struct {
		transform, typ string
		ok             bool
	}{
		{"day", "timestamptz", true},
		{"hour", "timestamp", true},
		{"month", "date", true},
		{"hour", "date", false},
		{"day", "string", false},
		{"bucket[4]", "date", true},
		{"bucket[4]", "double", false},
		{"truncate[4]", "string", true},
		{"truncate[4]", "timestamp", false},
		{"identity", "variant", false},
		{"identity", "boolean", true},
		{"void", "variant", true},
	} {
		got := validatePartitionBy("io", []PartitionField{{Column: "c", Transform: tc.transform}}, []Column{{Name: "c", Type: tc.typ}})
		if (len(got) == 0) != tc.ok {
			t.Errorf("%s(%s): findings %v, want ok=%v", tc.transform, tc.typ, got, tc.ok)
		}
	}
}

func TestValidatePartitionBy(t *testing.T) {
	pf := func(pairs ...string) []PartitionField {
		var out []PartitionField
		for i := 0; i < len(pairs); i += 2 {
			out = append(out, PartitionField{Column: pairs[i], Transform: pairs[i+1]})
		}
		return out
	}
	for _, tc := range []struct {
		name   string
		fields []PartitionField
		wants  []want
	}{
		{"default transform", pf("c", ""), nil},
		{"bucket and truncate on one column", pf("c", "bucket[16]", "c", "truncate[4]"), nil},
		{"identity and day on one column", pf("c", "identity", "c", "day"), nil},
		{"year on two columns", pf("a", "year", "b", "year"), nil},
		{"year and day on one column", pf("c", "year", "c", "day"), []want{{"[1].transform", "year(c) and day(c) are redundant"}}},
		{"exact duplicate", pf("c", "bucket[4]", "c", "bucket[4]"), []want{{"[1]", "duplicate partition field bucket[4](c)"}}},
		{"duplicate time transform", pf("c", "day", "c", "day"), []want{{"[1]", "duplicate partition field day(c)"}}},
		{"default repeats identity", pf("c", "", "c", "identity"), []want{{"[1]", "duplicate partition field identity(c)"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			checkFindings(t, validatePartitionBy("io", tc.fields, nil), tc.wants)
		})
	}
}

func TestValidateClusterBy(t *testing.T) {
	cols := []Column{{Name: "id", Type: "long"}, {Name: "v", Type: "variant"}}
	for _, tc := range []struct {
		name string
		out  Output
		want []want
	}{
		{"with partitionBy", Output{Table: "raw.a", PartitionBy: []PartitionField{{Column: "id"}}, ClusterBy: []string{"id", "undeclared"}, Columns: cols}, nil},
		{"empty column", Output{Table: "raw.a", ClusterBy: []string{"a", ""}}, []want{{"[0].clusterBy[1]", "column is required"}}},
		{"nested column", Output{Table: "raw.a", ClusterBy: []string{"a.b"}}, []want{{"[0].clusterBy[0]", `cluster column "a.b" must be a top-level column, without dots`}}},
		{"repeated column", Output{Table: "raw.a", ClusterBy: []string{"a", "b", "a"}}, []want{{"[0].clusterBy[2]", `duplicate cluster column "a"`}}},
		{"variant", Output{Table: "raw.a", ClusterBy: []string{"v"}, Columns: cols}, []want{{"[0].clusterBy[0]", `cannot cluster by column "v" of type variant`}}},
		{"bucket entry", Output{Bucket: "raw", ClusterBy: []string{"a"}}, []want{{"[0].clusterBy", "clusterBy belongs to table entries"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			checkFindings(t, ValidateOutputs("io", []Output{tc.out}), tc.want)
		})
	}
}

// parseTransform accepts exactly the canonical spellings that iceberg-go,
// which the Data Gateway uses, knows.
func TestParseTransformMatchesIceberg(t *testing.T) {
	names := []string{
		"identity", "year", "month", "day", "hour", "void",
		"", "week", "days", "Day", " day", "BUCKET[4]", "bucket", "bucket[", "bucket[]", "bucket[x]", "bucket[4",
		"bucket4]", "bucket[4]]", "bucket[ 4]", "bucket[+4]", "bucket[-1]", "bucket[04]", "truncate[]", "truncate[01]", "void[1]",
	}
	for _, w := range []int64{0, 1, 4, 16, 100, math.MaxInt32, math.MaxInt32 + 1, 9999999999, 10000000000} {
		names = append(names, "bucket["+strconv.FormatInt(w, 10)+"]", "truncate["+strconv.FormatInt(w, 10)+"]")
	}
	valid := 0
	for _, s := range names {
		tr, err := iceberg.ParseTransform(s)
		wantOK := err == nil && tr.String() == s
		if wantOK {
			_, unknown := tr.(iceberg.UnknownTransform)
			wantOK = !unknown
		}
		wantTime := false
		switch tr.(type) {
		case iceberg.YearTransform, iceberg.MonthTransform, iceberg.DayTransform, iceberg.HourTransform:
			wantTime = wantOK
		}
		if isTime, ok := parseTransform(s); ok != wantOK || isTime != wantTime {
			t.Errorf("parseTransform(%q) = %v, %v, want %v, %v", s, isTime, ok, wantTime, wantOK)
		}
		if wantOK {
			valid++
		}
	}
	if valid != 16 { // six names, five widths for bucket and truncate
		t.Errorf("%d valid transforms, want 16", valid)
	}
}
