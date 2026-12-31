package iospec

import (
	"reflect"
	"strings"
	"testing"

	yamlv3 "gopkg.in/yaml.v3"
)

const inputsYAML = `
- table: staging.orders
  alias: orders
  read: { mode: window, column: order_ts, last: 7d }
- table: staging.customers
- bucket: raw
`

const inputsJSON = `[
  {"table": "staging.orders", "alias": "orders", "read": {"mode": "window", "column": "order_ts", "last": "7d"}},
  {"table": "staging.customers"},
  {"bucket": "raw"}
]`

const outputsYAML = `
- table: marts.orders_daily
  alias: daily
  write: { mode: append }
  partitionBy:
    - { column: order_ts, transform: day }
    - { column: region }
  columns:
    - { name: id, type: long }
    - { name: payload, type: variant }
- bucket: raw
`

const outputsJSON = `[
  {"table": "marts.orders_daily", "alias": "daily", "write": {"mode": "append"},
   "partitionBy": [{"column": "order_ts", "transform": "day"}, {"column": "region"}],
   "columns": [{"name": "id", "type": "long"}, {"name": "payload", "type": "variant"}]},
  {"bucket": "raw"}
]`

var (
	wantInputs = []Input{
		{Table: "staging.orders", Alias: "orders", Read: &Read{Mode: "window", Column: "order_ts", Last: "7d"}},
		{Table: "staging.customers"},
		{Bucket: "raw"},
	}
	wantOutputs = []Output{
		{
			Table:       "marts.orders_daily",
			Alias:       "daily",
			Write:       &Write{Mode: "append"},
			PartitionBy: []PartitionField{{Column: "order_ts", Transform: "day"}, {Column: "region"}},
			Columns:     []Column{{Name: "id", Type: "long"}, {Name: "payload", Type: "variant"}},
		},
		{Bucket: "raw"},
	}
)

func checkParse[T Input | Output](t *testing.T, yamlDoc, jsonDoc string, want []T) {
	t.Helper()
	got, err := ParseYAML[T]([]byte(yamlDoc))
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Errorf("ParseYAML = %+v, %v, want %+v", got, err, want)
	}
	got, err = ParseJSON[T]([]byte(jsonDoc))
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Errorf("ParseJSON = %+v, %v, want %+v", got, err, want)
	}

	// The yaml tags are used by consumers that decode with yaml.v3.
	got = nil
	dec := yamlv3.NewDecoder(strings.NewReader(yamlDoc))
	dec.KnownFields(true)
	if err := dec.Decode(&got); err != nil || !reflect.DeepEqual(got, want) {
		t.Errorf("yaml.v3 = %+v, %v, want %+v", got, err, want)
	}
}

func TestParse(t *testing.T) {
	checkParse(t, inputsYAML, inputsJSON, wantInputs)
	checkParse(t, outputsYAML, outputsJSON, wantOutputs)
}

func TestParseRejectsUnknownFields(t *testing.T) {
	parseIn := func(doc string) (yamlErr, jsonErr error) {
		_, yamlErr = ParseYAML[Input]([]byte(doc))
		_, jsonErr = ParseJSON[Input]([]byte(doc))
		return
	}
	parseOut := func(doc string) (yamlErr, jsonErr error) {
		_, yamlErr = ParseYAML[Output]([]byte(doc))
		_, jsonErr = ParseJSON[Output]([]byte(doc))
		return
	}
	const window = ` was replaced by read: {mode: window, column: <column>, last: <N>d or <N>h}`
	for _, tc := range []struct {
		parse func(string) (error, error)
		doc   string // JSON, which is also YAML
		want  string
	}{
		{parseIn, `[{"table": "raw.a", "Alias": "x"}]`, `unknown field "Alias"`},
		{parseOut, `[{"table": "raw.a", "write": {"Mode": "append"}}]`, `unknown field "Mode"`},
		{parseIn, `[{"table": "raw.a", "write": {"mode": "append"}}]`, `unknown field "write"`},

		{parseIn, `[{"table": "raw.a", "as": "x"}]`, `"as" was replaced by alias`},
		{parseIn, `[{"table": "raw.a", "logicalName": "x"}]`, `"logicalName" was replaced by alias`},
		{parseIn, `[{"table": "raw.a", "since": "7d"}]`, `"since"` + window},
		{parseIn, `[{"table": "raw.a", "sinceDays": 7}]`, `"sinceDays"` + window},
		{parseIn, `[{"table": "raw.a", "timestampColumn": "ts"}]`, `"timestampColumn"` + window},
		{parseOut, `[{"table": "raw.a", "as": "x"}]`, `"as" was replaced by alias`},
		{parseOut, `[{"table": "raw.a", "logicalName": "x"}]`, `"logicalName" was replaced by alias`},
		{parseOut, `[{"name": "a", "bucket": "raw"}]`, `"name" was replaced by table: <bucket>.<table>, or bucket: <name>`},
		{parseOut, `[{"table": "raw.a", "writeMode": "APPEND"}]`, `"writeMode" was replaced by write.mode (append or replace)`},
		{parseOut, `[{"table": "raw.a", "partitionSpec": []}]`, `"partitionSpec" was replaced by partitionBy`},
		{parseOut, `[{"table": "raw.a", "partitionFields": []}]`, `"partitionFields" was replaced by partitionBy`},
		{parseOut, `[{"table": "raw.a", "partitionBy": [{"source_column": "c"}]}]`, `"source_column" was replaced by column`},
		{parseOut, `[{"table": "raw.a", "partitionBy": [{"sourceColumn": "c"}]}]`, `"sourceColumn" was replaced by column`},

		// Reserved names are "not available yet" only where they will belong.
		{parseIn, `[{"table": "raw.a", "sinceSnapshot": 1}]`, `"sinceSnapshot" is not available yet`},
		{parseIn, `[{"table": "raw.a", "read": {"onRewrite": "fail"}}]`, `"onRewrite" is not available yet`},
		{parseOut, `[{"table": "raw.a", "clusterBy": ["c"]}]`, `"clusterBy" is not available yet`},
		{parseOut, `[{"table": "raw.a", "write": {"key": ["id"]}}]`, `"key" is not available yet`},
		{parseOut, `[{"table": "raw.a", "write": {"strategy": "copy_on_write"}}]`, `"strategy" is not available yet`},
		{parseIn, `[{"table": "raw.a", "column": "ts"}]`, `unknown field "column"`},
		{parseIn, `[{"table": "raw.a", "clusterBy": ["c"]}]`, `unknown field "clusterBy"`},
		{parseIn, `[{"table": "raw.a", "read": {"key": ["id"]}}]`, `unknown field "key"`},
		{parseOut, `[{"table": "raw.a", "strategy": "copy_on_write"}]`, `unknown field "strategy"`},
		{parseOut, `[{"table": "raw.a", "write": {"last": "7d"}}]`, `unknown field "last"`},
	} {
		yamlErr, jsonErr := tc.parse(tc.doc)
		if yamlErr == nil || yamlErr.Error() != "parse entries: line 1: "+tc.want {
			t.Errorf("ParseYAML(%s) error = %v, want %q", tc.doc, yamlErr, tc.want)
		}
		if jsonErr == nil || jsonErr.Error() != "parse entries: "+tc.want {
			t.Errorf("ParseJSON(%s) error = %v, want %q", tc.doc, jsonErr, tc.want)
		}
	}
}

func TestParseRejectsOldMappingShape(t *testing.T) {
	_, err := ParseYAML[Input]([]byte("tables:\n- raw.a\n"))
	want := "parse entries: line 1: inputs is a list of entries: `- table: <bucket>.<table>` or `- bucket: <name>`; " +
		"inputs.tables and inputs.buckets were replaced by it"
	if err == nil || err.Error() != want {
		t.Errorf("inputs: error = %v, want %q", err, want)
	}
	_, err = ParseYAML[Output]([]byte("defaultBucket: raw\n"))
	want = "parse entries: line 1: outputs is a list of entries: `- table: <bucket>.<table>` or `- bucket: <name>`; " +
		"outputs.tables, outputs.buckets and outputs.defaultBucket were replaced by it, outputs.processors was removed"
	if err == nil || err.Error() != want {
		t.Errorf("outputs: error = %v, want %q", err, want)
	}
}

func TestParseRejectsMalformed(t *testing.T) {
	if _, err := ParseYAML[Input]([]byte("- table: raw.a\n  table: raw.b\n")); err == nil {
		t.Error("ParseYAML accepted a repeated key")
	}
	if _, err := ParseJSON[Input]([]byte(`{"tables": []}`)); err == nil {
		t.Error("ParseJSON accepted an object")
	}
	for _, doc := range []string{`[] []`, `[]]`, `[] x`} {
		if _, err := ParseJSON[Input]([]byte(doc)); err == nil {
			t.Errorf("ParseJSON accepted trailing data in %q", doc)
		}
	}
}

func TestParseYAMLKeepsSpelling(t *testing.T) {
	for _, s := range []string{"yes", "no", "off", "on"} {
		in, err := ParseYAML[Input]([]byte("- bucket: " + s + "\n- {table: raw.a, alias: " + s + "}\n"))
		if err != nil || len(in) != 2 || in[0].Bucket != s || in[1].Alias != s {
			t.Errorf("%s: inputs = %+v, %v", s, in, err)
		}
		out, err := ParseYAML[Output]([]byte("- table: raw.a\n  columns: [{name: " + s + ", type: string}]\n"))
		if err != nil || len(out) != 1 || len(out[0].Columns) != 1 || out[0].Columns[0].Name != s {
			t.Errorf("%s: outputs = %+v, %v", s, out, err)
		}
	}
}

func TestParseRejectsDuplicateKeys(t *testing.T) {
	for _, doc := range []string{
		`[{"table": "raw.a", "table": "raw.b"}]`,
		`[{"table": "raw.a", "write": {"mode": "append", "mode": "replace"}}]`,
		`[{"table": "raw.a", "columns": [{"name": "a", "name": "b", "type": "int"}]}]`,
	} {
		if _, err := ParseYAML[Output]([]byte(doc)); err == nil {
			t.Errorf("ParseYAML accepted %s", doc)
		}
		if _, err := ParseJSON[Output]([]byte(doc)); err == nil || !strings.Contains(err.Error(), "duplicate key") {
			t.Errorf("ParseJSON(%s) error = %v", doc, err)
		}
	}
}

func TestParseYAMLRejectsSecondDocument(t *testing.T) {
	for _, doc := range []string{"- table: raw.a\n---\n- table: raw.b\n", "- table: raw.a\n---\n: [\n"} {
		if _, err := ParseYAML[Input]([]byte(doc)); err == nil {
			t.Errorf("ParseYAML accepted %q", doc)
		}
	}
	if got, err := ParseYAML[Input](nil); err != nil || got != nil {
		t.Errorf("ParseYAML(empty) = %+v, %v", got, err)
	}
}

func TestInputHelpers(t *testing.T) {
	for _, tc := range []struct {
		in                  Input
		isBucket            bool
		bucket, table, name string
		mode                string
	}{
		{Input{Table: "raw.orders"}, false, "raw", "orders", "orders", "all"},
		{Input{Table: "raw.orders", Alias: "o", Read: &Read{}}, false, "raw", "orders", "o", "all"},
		{Input{Table: "raw.orders", Read: &Read{Mode: "window"}}, false, "raw", "orders", "orders", "window"},
		{Input{Bucket: "raw"}, true, "raw", "", "", "all"},
	} {
		bucket, table := tc.in.BucketAndTable()
		if tc.in.IsBucket() != tc.isBucket || bucket != tc.bucket || table != tc.table || tc.in.Name() != tc.name || tc.in.ReadMode() != tc.mode {
			t.Errorf("%+v: got %v %q %q %q %q", tc.in, tc.in.IsBucket(), bucket, table, tc.in.Name(), tc.in.ReadMode())
		}
	}
}

func TestOutputHelpers(t *testing.T) {
	for _, tc := range []struct {
		out                 Output
		isBucket            bool
		bucket, table, name string
		mode                string
		explicit            bool
	}{
		{Output{Table: "raw.orders"}, false, "raw", "orders", "orders", "replace", false},
		{Output{Table: "raw.orders", Alias: "o", Write: &Write{}}, false, "raw", "orders", "o", "replace", false},
		{Output{Table: "raw.orders", Write: &Write{Mode: "replace"}}, false, "raw", "orders", "orders", "replace", true},
		{Output{Bucket: "raw", Write: &Write{Mode: "append"}}, true, "raw", "", "", "append", true},
	} {
		bucket, table := tc.out.BucketAndTable()
		if tc.out.IsBucket() != tc.isBucket || bucket != tc.bucket || table != tc.table || tc.out.Name() != tc.name ||
			tc.out.WriteMode() != tc.mode || tc.out.ModeExplicit() != tc.explicit {
			t.Errorf("%+v: got %v %q %q %q %q %v", tc.out, tc.out.IsBucket(), bucket, table, tc.out.Name(), tc.out.WriteMode(), tc.out.ModeExplicit())
		}
	}
}

func TestDeepCopy(t *testing.T) {
	in := wantInputs[0]
	in.Read = &Read{Mode: "all"}
	inCopy := in.DeepCopy()
	if !reflect.DeepEqual(*inCopy, in) {
		t.Fatalf("copy = %+v, want %+v", *inCopy, in)
	}
	inCopy.Read.Mode = "changed"
	if in.Read.Mode != "all" {
		t.Error("changing the copy's read changed the original")
	}

	out := Output{
		Table:       "marts.a",
		Write:       &Write{Mode: "append"},
		PartitionBy: []PartitionField{{Column: "c", Transform: "day"}},
		Columns:     []Column{{Name: "c", Type: "string"}},
	}
	outCopy := out.DeepCopy()
	if !reflect.DeepEqual(*outCopy, out) {
		t.Fatalf("copy = %+v, want %+v", *outCopy, out)
	}
	outCopy.Write.Mode = "changed"
	outCopy.PartitionBy[0].Column = "changed"
	outCopy.Columns[0].Name = "changed"
	if out.Write.Mode != "append" || out.PartitionBy[0].Column != "c" || out.Columns[0].Name != "c" {
		t.Errorf("changing the copy changed the original: %+v", out)
	}

	field, col := out.PartitionBy[0], out.Columns[0]
	if got := field.DeepCopy(); got == &field || *got != field {
		t.Errorf("PartitionField copy = %+v", got)
	}
	if got := col.DeepCopy(); got == &col || *got != col {
		t.Errorf("Column copy = %+v", got)
	}

	if (&Output{}).DeepCopy().PartitionBy != nil {
		t.Error("nil slice became non-nil")
	}
	if (*Input)(nil).DeepCopy() != nil || (*Output)(nil).DeepCopy() != nil || (*Read)(nil).DeepCopy() != nil ||
		(*Write)(nil).DeepCopy() != nil || (*PartitionField)(nil).DeepCopy() != nil || (*Column)(nil).DeepCopy() != nil {
		t.Error("the copy of nil is not nil")
	}
}
