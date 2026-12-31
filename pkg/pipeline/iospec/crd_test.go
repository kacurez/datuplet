package iospec

import (
	"math"
	"os"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"

	"sigs.k8s.io/yaml"
)

// crdEntry returns the schema of an entry of the given list ("inputs",
// "outputs") in the Pipeline CRD.
func crdEntry(t *testing.T, list string) map[string]any {
	t.Helper()
	raw, err := os.ReadFile("../../../charts/datuplet-app/crds/datuplet.io_pipelines.yaml")
	if err != nil {
		t.Fatal(err)
	}
	var doc any
	if err := yaml.Unmarshal(raw, &doc); err != nil {
		t.Fatal(err)
	}
	var find func(any) map[string]any
	find = func(node any) map[string]any {
		switch n := node.(type) {
		case map[string]any:
			if l, ok := n[list].(map[string]any); ok && l["type"] == "array" {
				return l["items"].(map[string]any)
			}
			for _, v := range n {
				if e := find(v); e != nil {
					return e
				}
			}
		case []any:
			for _, v := range n {
				if e := find(v); e != nil {
					return e
				}
			}
		}
		return nil
	}
	e := find(doc)
	if e == nil {
		t.Fatalf("no %s list in the Pipeline CRD", list)
	}
	return e
}

// prop walks properties (and list items) of a schema.
func prop(t *testing.T, schema map[string]any, path ...string) map[string]any {
	t.Helper()
	for _, name := range path {
		if items, ok := schema["items"].(map[string]any); ok {
			schema = items
		}
		next, ok := schema["properties"].(map[string]any)[name].(map[string]any)
		if !ok {
			t.Fatalf("no property %q in the CRD at %v", name, path)
		}
		schema = next
	}
	return schema
}

func sortedEnum(schema map[string]any) []string {
	var out []string
	enum, _ := schema["enum"].([]any)
	for _, v := range enum {
		out = append(out, v.(string))
	}
	slices.Sort(out)
	return out
}

func crdPattern(t *testing.T, schema map[string]any) *regexp.Regexp {
	t.Helper()
	p, ok := schema["pattern"].(string)
	if !ok {
		t.Fatalf("no pattern in %v", schema)
	}
	return regexp.MustCompile(p)
}

// The CRD schema of an entry has exactly the fields of the Go type.
func TestCRDFieldsMatchTypes(t *testing.T) {
	var check func(name string, typ reflect.Type, schema map[string]any)
	check = func(name string, typ reflect.Type, schema map[string]any) {
		for typ.Kind() == reflect.Pointer || typ.Kind() == reflect.Slice {
			if typ.Kind() == reflect.Slice {
				schema = schema["items"].(map[string]any)
			}
			typ = typ.Elem()
		}
		if typ.Kind() != reflect.Struct {
			return
		}
		props, _ := schema["properties"].(map[string]any)
		if len(props) != typ.NumField() {
			t.Errorf("%s: CRD has %d fields, %s has %d", name, len(props), typ, typ.NumField())
		}
		for i := range typ.NumField() {
			field, _, _ := strings.Cut(typ.Field(i).Tag.Get("json"), ",")
			sub, ok := props[field].(map[string]any)
			if !ok {
				t.Errorf("%s.%s is not in the CRD", name, field)
				continue
			}
			check(name+"."+field, typ.Field(i).Type, sub)
		}
	}
	check("inputs", reflect.TypeFor[Input](), crdEntry(t, "inputs"))
	check("outputs", reflect.TypeFor[Output](), crdEntry(t, "outputs"))
}

func TestCRDEnumsMatchValidator(t *testing.T) {
	available := func(modes []mode) []string {
		var out []string
		for _, m := range modes {
			if m.available {
				out = append(out, m.name)
			}
		}
		slices.Sort(out)
		return out
	}
	var types []string
	for typ := range validColumnTypes {
		types = append(types, typ)
	}
	slices.Sort(types)
	in, out := crdEntry(t, "inputs"), crdEntry(t, "outputs")
	for _, tc := range []struct {
		name      string
		got, want []string
	}{
		{"read.mode", sortedEnum(prop(t, in, "read", "mode")), available(readModes)},
		{"write.mode", sortedEnum(prop(t, out, "write", "mode")), available(writeModes)},
		{"columns.type", sortedEnum(prop(t, out, "columns", "type")), types},
	} {
		if !slices.Equal(tc.got, tc.want) {
			t.Errorf("%s: CRD enum %v, validator %v", tc.name, tc.got, tc.want)
		}
	}
}

func TestCRDNamePatternsMatchValidator(t *testing.T) {
	names := []string{
		"", "raw", "ra", "Raw", "raw_x", "-raw", "raw-", "raw-1", "1raw", strings.Repeat("a", 63), strings.Repeat("a", 64),
		"raw.a", "raw.A", "raw.a-b", "raw.a.b", "raw._a1", "raw.1a", "ra.a", "raw.", ".a", "_a", "a1", "a-b",
	}
	for _, list := range []string{"inputs", "outputs"} {
		e := crdEntry(t, list)
		table, bucket, alias := crdPattern(t, prop(t, e, "table")), crdPattern(t, prop(t, e, "bucket")), crdPattern(t, prop(t, e, "alias"))
		for _, n := range names {
			if got, want := table.MatchString(n), n != "" && len(validateRef(ref{table: n})) == 0; got != want {
				t.Errorf("%s: table %q: CRD %v, validator %v", list, n, got, want)
			}
			if got, want := bucket.MatchString(n), n != "" && len(validateRef(ref{bucket: n})) == 0; got != want {
				t.Errorf("%s: bucket %q: CRD %v, validator %v", list, n, got, want)
			}
			if got, want := alias.MatchString(n), n != "" && len(validateRef(ref{table: "raw.a", alias: n})) == 0; got != want {
				t.Errorf("%s: alias %q: CRD %v, validator %v", list, n, got, want)
			}
		}
	}
}

// The CRD's transform pattern admits exactly what the validator accepts, so
// a PipelineDoc that passes PUT/validate is never rejected by the API server
// (and vice versa).
func TestCRDTransformPatternMatchesValidator(t *testing.T) {
	re := crdPattern(t, prop(t, crdEntry(t, "outputs"), "partitionBy", "transform"))
	names := []string{
		"identity", "year", "month", "day", "hour", "void", "week", "days", "Day", " day", "",
		"bucket[x]", "bucket[-1]", "truncate[]", "BUCKET[4]", "bucket[04]", "bucket[01]", "truncate[01]",
	}
	// Widths across every digit count and around every bound of the
	// 10-digit alternatives; the validator admits exactly 1..MaxInt32.
	widths := []int64{0, 1, 9, 10, 99, 100}
	for p := int64(1000); p <= 100_000_000_000; p *= 10 {
		widths = append(widths, p-1, p, p+1)
	}
	widths = append(widths,
		1_999_999_999, 2_000_000_000, 2_099_999_999, 2_100_000_000, 2_139_999_999, 2_140_000_000,
		2_146_999_999, 2_147_000_000, 2_147_399_999, 2_147_400_000, 2_147_479_999, 2_147_480_000,
		2_147_482_999, 2_147_483_000, 2_147_483_599, 2_147_483_600, 2_147_483_639, 2_147_483_640,
		2_147_483_646, 2_147_483_647, 2_147_483_648, 2_147_483_649, 2_147_483_650, 2_147_483_700,
		2_147_484_000, 2_147_490_000, 2_147_500_000, 2_148_000_000, 2_150_000_000, 2_200_000_000,
		3_000_000_000, 9_999_999_999,
	)
	for w := int64(1_000_000_000); w < 10_000_000_000; w += 7_919_993 {
		widths = append(widths, w)
	}
	for _, w := range widths {
		for _, tr := range []string{"bucket", "truncate"} {
			s := tr + "[" + strconv.FormatInt(w, 10) + "]"
			names = append(names, s)
			if _, ok := parseTransform(s); ok != (w >= 1 && w <= math.MaxInt32) {
				t.Errorf("parseTransform(%q) = %v", s, ok)
			}
		}
	}
	for _, s := range names {
		if _, ok := parseTransform(s); re.MatchString(s) != ok {
			t.Errorf("%q: CRD pattern match %v, validator %v", s, re.MatchString(s), ok)
		}
	}
}
