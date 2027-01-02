package validate

import (
	"reflect"
	"strings"
	"testing"

	datupletv1 "github.com/datuplet/datuplet/pkg/k8s/api/v1"
	"github.com/datuplet/datuplet/pkg/pipeline/iospec"
)

// validYAML is a minimal, fully-valid pipeline used as the baseline for the
// table cases. It exercises nested component config and a whole-scalar secret
// reference deep inside that config.
const validYAML = `apiVersion: datuplet.io/v1
kind: Pipeline
metadata:
  name: test-pipeline
spec:
  stages:
    - name: extract
      components:
        - name: extractor
          component: extractor
          config:
            url: "https://example.com"
            nested:
              token: "$[api_token]"
          outputs:
            - bucket: raw
`

func TestValidatePipeline_TableCases(t *testing.T) {
	cases := []struct {
		name        string
		yaml        string
		wantZero    bool
		msgContains string
	}{
		{
			name:     "valid nested config",
			yaml:     validYAML,
			wantZero: true,
		},
		{
			name: "valid whole-scalar secret ref deep in nested config",
			yaml: `apiVersion: datuplet.io/v1
kind: Pipeline
metadata:
  name: test-pipeline
spec:
  stages:
    - name: extract
      components:
        - name: extractor
          component: extractor
          config:
            a:
              b:
                c:
                  token: "$[api_token]"
          outputs:
            - bucket: raw
`,
			wantZero: true,
		},
		{
			name: "unknown field writeMod",
			yaml: `apiVersion: datuplet.io/v1
kind: Pipeline
metadata:
  name: test-pipeline
spec:
  stages:
    - name: extract
      components:
        - name: extractor
          component: extractor
          outputs:
            - table: curated.summary
              writeMod: append
`,
			msgContains: "writeMod",
		},
		{
			name: "deleted field configJSON",
			yaml: `apiVersion: datuplet.io/v1
kind: Pipeline
metadata:
  name: test-pipeline
spec:
  stages:
    - name: extract
      components:
        - name: extractor
          component: extractor
          configJSON: "{}"
          outputs:
            - bucket: raw
`,
			msgContains: "configJSON",
		},
		{
			name: "bad bucket name RAW!",
			yaml: `apiVersion: datuplet.io/v1
kind: Pipeline
metadata:
  name: test-pipeline
spec:
  stages:
    - name: extract
      components:
        - name: extractor
          component: extractor
          outputs:
            - bucket: "RAW!"
`,
			msgContains: "RAW!",
		},
		{
			name: "one entry with table and bucket",
			yaml: `apiVersion: datuplet.io/v1
kind: Pipeline
metadata:
  name: test-pipeline
spec:
  stages:
    - name: extract
      components:
        - name: extractor
          component: extractor
          outputs:
            - bucket: raw
              table: curated.summary
`,
			msgContains: "exclusive",
		},
		{
			name: "mid-string secret ref inside nested config",
			yaml: `apiVersion: datuplet.io/v1
kind: Pipeline
metadata:
  name: test-pipeline
spec:
  stages:
    - name: extract
      components:
        - name: extractor
          component: extractor
          config:
            nested:
              url: "x-$[a]-y"
          outputs:
            - bucket: raw
`,
			msgContains: "whole-scalar",
		},
		{
			name: "empty metadata.name",
			yaml: `apiVersion: datuplet.io/v1
kind: Pipeline
metadata:
  name: ""
spec:
  stages:
    - name: extract
      components:
        - name: extractor
          component: extractor
          outputs:
            - bucket: raw
`,
			msgContains: "metadata.name is required",
		},
		{
			name: "upsert without a key",
			yaml: `apiVersion: datuplet.io/v1
kind: Pipeline
metadata:
  name: test-pipeline
spec:
  stages:
    - name: extract
      components:
        - name: extractor
          component: extractor
          outputs:
            - table: curated.summary
              write:
                mode: upsert
`,
			msgContains: `write.mode upsert needs write.key`,
		},
		{
			name: "old mapping shape",
			yaml: `apiVersion: datuplet.io/v1
kind: Pipeline
metadata:
  name: test-pipeline
spec:
  stages:
    - name: extract
      components:
        - name: extractor
          component: extractor
          outputs:
            defaultBucket: raw
`,
			msgContains: "cannot unmarshal object",
		},
		{
			name: "invalid partition transform week",
			yaml: `apiVersion: datuplet.io/v1
kind: Pipeline
metadata:
  name: test-pipeline
spec:
  stages:
    - name: extract
      components:
        - name: extractor
          component: extractor
          outputs:
            - table: curated.summary
              partitionBy:
                - column: created
                  transform: week
`,
			msgContains: "week",
		},
		{
			name: "valid explicit column mapping",
			yaml: `apiVersion: datuplet.io/v1
kind: Pipeline
metadata:
  name: test-pipeline
spec:
  stages:
    - name: extract
      components:
        - name: extractor
          component: extractor
          outputs:
            - table: curated.summary
              columns:
                - name: id
                  type: int
                - name: note
                  type: string
`,
			wantZero: true,
		},
		{
			name: "invalid column type varchar",
			yaml: `apiVersion: datuplet.io/v1
kind: Pipeline
metadata:
  name: test-pipeline
spec:
  stages:
    - name: extract
      components:
        - name: extractor
          component: extractor
          outputs:
            - table: curated.summary
              columns:
                - name: id
                  type: varchar
`,
			msgContains: "invalid type",
		},
		{
			name: "duplicate column name",
			yaml: `apiVersion: datuplet.io/v1
kind: Pipeline
metadata:
  name: test-pipeline
spec:
  stages:
    - name: extract
      components:
        - name: extractor
          component: extractor
          outputs:
            - table: curated.summary
              columns:
                - name: id
                  type: int
                - name: id
                  type: string
`,
			msgContains: "duplicate column name",
		},
		{
			name: "empty column name",
			yaml: `apiVersion: datuplet.io/v1
kind: Pipeline
metadata:
  name: test-pipeline
spec:
  stages:
    - name: extract
      components:
        - name: extractor
          component: extractor
          outputs:
            - table: curated.summary
              columns:
                - name: ""
                  type: int
`,
			msgContains: "name is required",
		},
		{
			name: "read.mode new with a defaulted write mode",
			yaml: `apiVersion: datuplet.io/v1
kind: Pipeline
metadata:
  name: test-pipeline
spec:
  stages:
    - name: extract
      components:
        - name: extractor
          component: extractor
          inputs:
            - table: raw.orders
              read:
                mode: new
          outputs:
            - table: mart.orders
`,
			msgContains: `component extractor: write.mode is required`,
		},
		{
			name: "duplicate component name in same stage",
			yaml: `apiVersion: datuplet.io/v1
kind: Pipeline
metadata:
  name: test-pipeline
spec:
  stages:
    - name: extract
      components:
        - name: c1
          component: extractor
          outputs:
            - bucket: raw
        - name: c1
          component: extractor
          outputs:
            - bucket: raw2
`,
			msgContains: "not unique",
		},
		{
			name: "duplicate component name across stages",
			yaml: `apiVersion: datuplet.io/v1
kind: Pipeline
metadata:
  name: test-pipeline
spec:
  stages:
    - name: extract
      components:
        - name: c1
          component: extractor
          outputs:
            - bucket: raw
    - name: transform
      components:
        - name: c1
          component: transformer
          inputs:
            - bucket: raw
          outputs:
            - bucket: curated
`,
			msgContains: "not unique",
		},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, findings, err := ValidatePipeline([]byte(c.yaml), nil, nil, nil)
			if err != nil {
				t.Fatalf("ValidatePipeline returned unexpected error: %v", err)
			}
			if c.wantZero {
				if len(findings) != 0 {
					t.Fatalf("want 0 findings, got %d: %+v", len(findings), findings)
				}
				return
			}
			if len(findings) == 0 {
				t.Fatalf("want >=1 finding, got 0")
			}
			for _, f := range findings {
				if f.Severity != "error" {
					t.Errorf("want severity %q, got %q (finding %+v)", "error", f.Severity, f)
				}
			}
			if c.msgContains != "" {
				found := false
				for _, f := range findings {
					if strings.Contains(f.Message, c.msgContains) {
						found = true
						break
					}
				}
				if !found {
					t.Fatalf("no finding message contains %q; findings=%+v", c.msgContains, findings)
				}
			}
		})
	}
}

// TestValidateTyped_Direct proves controllers can call ValidateTyped on an
// already-decoded object (no YAML round-trip).
func TestValidateTyped_Direct(t *testing.T) {
	p := &datupletv1.Pipeline{
		Spec: datupletv1.PipelineSpec{
			Stages: []datupletv1.StageSpec{{
				Name: "extract",
				Components: []datupletv1.ComponentSpec{{
					Name:      "extractor",
					Component: "extractor",
					Outputs:   []iospec.Output{{Bucket: "raw"}},
				}},
			}},
		},
	}
	// Empty metadata.name is the only violation.
	findings := ValidateTyped(p, nil, nil, nil)
	if len(findings) != 1 {
		t.Fatalf("want exactly 1 finding, got %d: %+v", len(findings), findings)
	}
	if !strings.Contains(findings[0].Message, "metadata.name is required") {
		t.Fatalf("unexpected finding: %+v", findings[0])
	}
	if findings[0].Severity != "error" {
		t.Fatalf("want severity error, got %q", findings[0].Severity)
	}

	// Filling the name yields zero findings.
	p.Name = "ok"
	if findings := ValidateTyped(p, nil, nil, nil); len(findings) != 0 {
		t.Fatalf("want 0 findings for valid typed pipeline, got %+v", findings)
	}

	t.Run("nil pipeline", func(t *testing.T) {
		findings := ValidateTyped(nil, nil, nil, nil)
		if len(findings) == 0 {
			t.Fatal("want a non-empty findings slice for a nil pipeline, got none")
		}
	})
}

// TestValidatePipelineDocEffectiveName is a regression test for the bug where
// effectiveName (contextName when the body omits name) was used only for the
// DNS-1123 check and never written back onto doc.Name before config.DocToCR,
// so a body-omits-name PUT/validate/trigger request produced a CR with an
// empty ObjectMeta.Name and spuriously failed the "metadata.name is required"
// check in ValidateTyped.
func TestValidatePipelineDocEffectiveName(t *testing.T) {
	validBody := func(nameLine string) []byte {
		return []byte(nameLine + `stages:
  - name: a
    components:
      - {name: c1, component: x, outputs: [{bucket: raw}]}
`)
	}

	t.Run("name absent, contextName supplies it", func(t *testing.T) {
		cr, fs := ValidatePipelineDoc(validBody(""), "my-pipeline", nil, nil, nil)
		forbidFinding(t, fs, "metadata.name is required")
		if cr == nil || cr.Name != "my-pipeline" {
			t.Fatalf("want cr.Name == %q, got %+v", "my-pipeline", cr)
		}
	})

	t.Run("name present and matches contextName", func(t *testing.T) {
		cr, fs := ValidatePipelineDoc(validBody("name: my-pipeline\n"), "my-pipeline", nil, nil, nil)
		forbidFinding(t, fs, "metadata.name is required")
		forbidFinding(t, fs, "does not match")
		if cr == nil || cr.Name != "my-pipeline" {
			t.Fatalf("want cr.Name == %q, got %+v", "my-pipeline", cr)
		}
	})

	t.Run("name present and mismatches contextName still flagged", func(t *testing.T) {
		_, fs := ValidatePipelineDoc(validBody("name: other\n"), "my-pipeline", nil, nil, nil)
		requireFinding(t, fs, "error", `name "other" does not match`)
	})

	// Empty context (POST /validate, no name): the equality check is skipped.
	t.Run("empty contextName skips equality check", func(t *testing.T) {
		_, fs := ValidatePipelineDoc(validBody("name: other\n"), "", nil, nil, nil)
		forbidFinding(t, fs, "does not match")
	})
}

func TestUpstreamInputDemotedToWarning(t *testing.T) {
	body := []byte(`name: p
stages:
  - name: a
    components:
      - {name: c1, component: x, outputs: [{bucket: raw}]}
  - name: b
    components:
      - name: c2
        component: y
        inputs: [{table: staging.preexisting}]
        outputs: [{bucket: out}]
`)
	_, fs := ValidatePipelineDoc(body, "p", nil, nil, nil)
	f := findByPath(t, fs, "stages[1].components[0].inputs[0]")
	if f.Severity != "warning" || !strings.Contains(f.Message, "assumed to pre-exist in storage") {
		t.Fatalf("want warning about pre-existing storage table, got %+v", f)
	}
}

// TestIOFindingPaths: entry findings keep the component's path, name the
// component, and a broken entry is not also reported as unavailable.
func TestIOFindingPaths(t *testing.T) {
	_, fs := ValidatePipelineDoc([]byte(`stages:
  - name: a
    components:
      - {name: c1, component: x, outputs: [{table: raw.t}]}
  - name: b
    components:
      - name: c2
        component: y
        inputs: [{table: raw.other}, {bucket: raw}, {bucket: nope}, {table: nodot}]
        outputs: [{bucket: out}, {table: out.T}]
      - name: c3
        component: y
        inputs: [{table: raw.t, read: {mode: window, column: ts, last: 7d}}]
        outputs: [{table: out.m, write: {mode: replace_partitions}, partitionBy: [{column: ts, transform: month}]}]
`), "p", nil, nil, nil)
	want := []Finding{
		{Path: "stages[1].components[0].inputs[3].table", Message: `component c2: table "nodot" must be <bucket>.<table>`, Severity: "error"},
		{Path: "stages[1].components[0].outputs[1].table", Message: `component c2: table name "T" is invalid: must match ^[a-z_][a-z0-9_]{0,127}$`, Severity: "error"},
		{Path: "stages[1].components[0].inputs[2]", Message: `component c2: input bucket "nope" not available from previous stages`, Severity: "error"},
		{Path: "stages[1].components[1].outputs[0].partitionBy[0].transform", Message: `component c3: a window in days cannot safely replace monthly partitions: the first one can begin before the window, and its older rows would be lost`, Severity: "error"},
	}
	if !reflect.DeepEqual(fs, want) {
		t.Fatalf("findings = %+v, want %+v", fs, want)
	}
}

// requireFinding fails unless fs contains a finding with the given severity
// whose message contains substr.
func requireFinding(t *testing.T, fs []Finding, severity, substr string) {
	t.Helper()
	for _, f := range fs {
		if f.Severity == severity && strings.Contains(f.Message, substr) {
			return
		}
	}
	t.Fatalf("want %s finding containing %q, got %+v", severity, substr, fs)
}

// forbidFinding fails if any finding's message contains substr.
func forbidFinding(t *testing.T, fs []Finding, substr string) {
	t.Helper()
	for _, f := range fs {
		if strings.Contains(f.Message, substr) {
			t.Fatalf("did not want a finding containing %q, got %+v", substr, f)
		}
	}
}

// findByPath returns the first finding at the exact path, failing if none.
func findByPath(t *testing.T, fs []Finding, path string) Finding {
	t.Helper()
	for _, f := range fs {
		if f.Path == path {
			return f
		}
	}
	t.Fatalf("no finding at path %q, got %+v", path, fs)
	return Finding{}
}

func columnsPipelineYAML(typ string) string {
	return `apiVersion: datuplet.io/v1
kind: Pipeline
metadata:
  name: test-pipeline
spec:
  stages:
    - name: extract
      components:
        - name: extractor
          component: extractor
          outputs:
            - table: curated.summary
              columns:
                - name: payload
                  type: ` + typ + `
`
}

func TestValidateColumnsVariant(t *testing.T) {
	_, findings, err := ValidatePipeline([]byte(columnsPipelineYAML("variant")), nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(findings) != 0 {
		t.Fatalf("variant column type: want no findings, got %+v", findings)
	}

	_, findings, err = ValidatePipeline([]byte(columnsPipelineYAML("json")), nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(findings) != 1 || !strings.Contains(findings[0].Message, "variant") {
		t.Fatalf("invalid type message must list variant, got %+v", findings)
	}
}

func TestValidateComponentName_DNSLabel(t *testing.T) {
	path := "stages[0].components[0].name"
	cases := []struct {
		name    string
		wantBad bool
	}{
		{"Load_Customers", true},
		{"load customers", true},
		{"a.b", true},
		{"-x", true},
		{"x-", true},
		{strings.Repeat("a", 64), true},
		{"c1", false},
		{"http-json-extractor-2", false},
		{strings.Repeat("a", 63), false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := &datupletv1.Pipeline{
				Spec: datupletv1.PipelineSpec{
					Stages: []datupletv1.StageSpec{{
						Name: "extract",
						Components: []datupletv1.ComponentSpec{{
							Name:      tc.name,
							Component: "extractor",
							Outputs:   []iospec.Output{{Bucket: "raw"}},
						}},
					}},
				},
			}
			p.Name = "ok"
			var got []Finding
			for _, f := range ValidateTyped(p, nil, nil, nil) {
				if f.Path == path {
					got = append(got, f)
				}
			}
			if tc.wantBad {
				if len(got) == 0 {
					t.Fatalf("want a name finding for %q, got none", tc.name)
				}
				for _, f := range got {
					if f.Severity != "error" {
						t.Fatalf("want severity error, got %+v", f)
					}
				}
			} else if len(got) != 0 {
				t.Fatalf("want no name finding for %q, got %+v", tc.name, got)
			}
		})
	}

	t.Run("empty name only required", func(t *testing.T) {
		p := &datupletv1.Pipeline{Spec: datupletv1.PipelineSpec{Stages: []datupletv1.StageSpec{{
			Name: "extract",
			Components: []datupletv1.ComponentSpec{{
				Component: "extractor",
				Outputs:   []iospec.Output{{Bucket: "raw"}},
			}},
		}}}}
		p.Name = "ok"
		var got []Finding
		for _, f := range ValidateTyped(p, nil, nil, nil) {
			if f.Path == path {
				got = append(got, f)
			}
		}
		if len(got) != 1 || !strings.Contains(got[0].Message, "name is required") {
			t.Fatalf("want only the required finding, got %+v", got)
		}
	})
}

func TestValidateIncrementSources(t *testing.T) {
	input := func(onRewrite string) iospec.Input {
		return iospec.Input{Table: "raw.orders", Read: &iospec.Read{Mode: "new", OnRewrite: onRewrite}}
	}
	output := func(table, bucket, mode string) iospec.Output {
		return iospec.Output{Table: table, Bucket: bucket, Write: &iospec.Write{Mode: mode}}
	}
	for _, tc := range []struct {
		name      string
		component string
		in        iospec.Input
		outs      []iospec.Output
		want      string // severity, "" for none
	}{
		{"append", "load", input(""), []iospec.Output{output("raw.orders", "", "append")}, ""},
		{"replace", "load", input(""), []iospec.Output{output("raw.orders", "", "replace")}, "error"},
		{"replace, rebuild", "load", input("rebuild"), []iospec.Output{output("raw.orders", "", "replace")}, ""},
		{"replace of another table", "load", input(""), []iospec.Output{output("raw.users", "", "replace")}, ""},
		{"replace of the bucket", "load", input(""), []iospec.Output{output("", "raw", "replace")}, "warning"},
		{"append of the bucket", "load", input(""), []iospec.Output{output("", "raw", "append")}, ""},
		{"maintenance", "iceberg-maintenance", input(""), []iospec.Output{{Table: "raw.orders"}}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := &datupletv1.Pipeline{}
			p.Name = "p"
			p.Spec.Stages = []datupletv1.StageSpec{
				{Name: "a", Components: []datupletv1.ComponentSpec{{Name: "load", Component: tc.component, Outputs: tc.outs}}},
				{Name: "b", Components: []datupletv1.ComponentSpec{{Name: "sum", Component: "sql", Inputs: []iospec.Input{tc.in},
					Outputs: []iospec.Output{output("mart.sums", "", "append")}}}},
			}
			got := ""
			for _, f := range ValidateTyped(p, nil, nil, nil) {
				if strings.Contains(f.Path, "read.mode") {
					got += f.Severity
				}
			}
			if got != tc.want {
				t.Errorf("findings %q, want %q", got, tc.want)
			}
		})
	}
}

// A component that may start over replaces its append outputs, so no other
// component may write them.
func TestValidateSoleWriter(t *testing.T) {
	table := func(name, mode string) iospec.Output {
		return iospec.Output{Table: name, Write: &iospec.Write{Mode: mode}}
	}
	bucket := func(mode string) iospec.Output {
		return iospec.Output{Bucket: "mart", Write: &iospec.Write{Mode: mode}}
	}
	for _, tc := range []struct {
		name  string
		mode  string // read.mode of the component
		out   iospec.Output
		by    string // component type of the other
		other iospec.Output
		want  string // severity, "" for none
	}{
		{"append", "new", table("mart.sums", "append"), "sql", table("mart.sums", "append"), "error"},
		{"replace", "new", table("mart.sums", "append"), "sql", table("mart.sums", "replace"), "error"},
		{"replace partitions", "new", table("mart.sums", "append"), "sql", table("mart.sums", "replace_partitions"), "error"},
		{"another table", "new", table("mart.sums", "append"), "sql", table("mart.users", "append"), ""},
		{"the bucket", "new", table("mart.sums", "append"), "sql", bucket("append"), "warning"},
		{"a table of its bucket", "new", bucket("append"), "sql", table("mart.sums", "append"), "warning"},
		{"both the bucket", "new", bucket("append"), "sql", bucket("replace"), "warning"},
		{"its output is replaced", "new", table("mart.sums", "replace"), "sql", table("mart.sums", "append"), ""},
		{"it reads everything", "all", table("mart.sums", "append"), "sql", table("mart.sums", "append"), ""},
		{"maintenance", "new", table("mart.sums", "append"), "iceberg-maintenance", iospec.Output{Table: "mart.sums"}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := &datupletv1.Pipeline{}
			p.Name = "p"
			p.Spec.Stages = []datupletv1.StageSpec{{Name: "a", Components: []datupletv1.ComponentSpec{
				{Name: "other", Component: tc.by, Outputs: []iospec.Output{tc.other}},
				{Name: "sum", Component: "sql", Outputs: []iospec.Output{tc.out},
					Inputs: []iospec.Input{{Table: "raw.orders", Read: &iospec.Read{Mode: tc.mode}}}},
			}}}
			got := ""
			for _, f := range ValidateTyped(p, nil, nil, nil) {
				if f.Path == "stages[0].components[1].outputs[0]" {
					got += f.Severity
				}
			}
			if got != tc.want {
				t.Errorf("findings %q, want %q", got, tc.want)
			}
		})
	}
}

func TestUpsertWarnings(t *testing.T) {
	const noCompaction, rewrite = "nothing in this pipeline compacts", "read.mode new fails after component load"
	upsert := func(reader, maintenance string) string {
		return `
name: p
stages:
  - name: load
    components:
      - name: load
        component: data-generator
        outputs: [{table: raw.orders, write: {mode: upsert, key: [id]}}]
` + reader + maintenance
	}
	reader := func(read string) string {
		return `  - name: read
    components:
      - name: sums
        component: sql-transform
        inputs: [{table: raw.orders, read: ` + read + `}]
        outputs: [{table: mart.sums, write: {mode: append}}]
`
	}
	maintain := func(table, config string) string {
		return `  - name: maintain
    components:
      - name: maintain
        component: iceberg-maintenance
        config: ` + config + `
        outputs: [{table: ` + table + `}]
`
	}
	for _, tc := range []struct {
		name, doc string
		want      []string
	}{
		{"no compaction", upsert("", ""), []string{noCompaction}},
		{"compacted", upsert("", maintain("raw.orders", "{}")), nil},
		{"compacted explicitly", upsert("", maintain("raw.orders", "{compact: {enabled: true}}")), nil},
		{"another table compacted", upsert("", maintain("raw.items", "{}")), []string{noCompaction}},
		{"compaction off", upsert("", maintain("raw.orders", "{compact: {enabled: false}, expire_snapshots: {enabled: true}}")), []string{noCompaction}},
		{"dry run", upsert("", maintain("raw.orders", "{dry_run: true}")), []string{noCompaction}},
		{"new reader", upsert(reader("{mode: new}"), maintain("raw.orders", "{}")), []string{rewrite}},
		{"new reader that rebuilds", upsert(reader("{mode: new, onRewrite: rebuild}"), maintain("raw.orders", "{}")), nil},
		{"reader of all", upsert(reader("{mode: all}"), maintain("raw.orders", "{}")), nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, findings := ValidatePipelineDoc([]byte(tc.doc), "", nil, nil, nil)
			if len(findings) != len(tc.want) {
				t.Fatalf("findings = %+v, want %q", findings, tc.want)
			}
			for _, want := range tc.want {
				requireFinding(t, findings, "warning", want)
			}
		})
	}

	for _, tc := range []struct {
		name, gateway string
		limits        *Limits
		want          string
	}{
		{"the document's", "gateway: {maxPendingDeleteKeys: 4000}\n", &Limits{UpsertMaxKeys: 10, MaxPendingDeleteKeys: 5000}, "past 4000 pending"},
		{"the ceiling", "", &Limits{UpsertMaxKeys: 10, MaxPendingDeleteKeys: 5000}, "past 5000 pending"},
		{"the default", "", nil, "past 2000000 pending"},
	} {
		t.Run("limit is "+tc.name, func(t *testing.T) {
			_, findings := ValidatePipelineDoc([]byte(tc.gateway+upsert("", "")), "", nil, nil, tc.limits)
			requireFinding(t, findings, "warning", tc.want)
		})
	}
}
