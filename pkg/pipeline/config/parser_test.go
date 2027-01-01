package config

import (
	"reflect"
	"strings"
	"testing"
)

// TestParseNestedConfig proves nested component config survives the strict
// decode: a nested YAML list lands in the runtime Config map as a []any.
func TestParseNestedConfig(t *testing.T) {
	yaml := `
name: nested-ok
stages:
  - name: s1
    components:
      - name: c1
        component: foo:latest
        config:
          tables:
            - name: t1
              columns: [a, b]
        outputs:
          - bucket: raw
`
	cfg, err := Parse([]byte(yaml))
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	got := cfg.Stages[0].Components[0].Config["tables"]
	if _, ok := got.([]any); !ok {
		t.Fatalf("Config[\"tables\"] = %#v, want []any", got)
	}
}

// TestParseRejectsUnknownField proves the decode is strict at every level: an
// unknown field (nested component field or top level) is an error naming the
// key, not a silently-dropped value.
func TestParseRejectsUnknownField(t *testing.T) {
	cases := []struct {
		name    string
		yaml    string
		wantKey string
	}{
		{
			name: "component field",
			yaml: `
name: legacy
stages:
  - name: s1
    components:
      - name: c1
        component: foo:latest
        configJSON: "{}"
        outputs:
          - bucket: raw
`,
			wantKey: "configJSON",
		},
		{
			name:    "top-level field",
			yaml:    "name: x\nbogus: 1\nstages: []\n",
			wantKey: "bogus",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Parse([]byte(tc.yaml))
			if err == nil {
				t.Fatalf("expected unknown-field error for %s", tc.wantKey)
			}
			if !strings.Contains(err.Error(), tc.wantKey) {
				t.Errorf("error does not mention the unknown field %q: %v", tc.wantKey, err)
			}
		})
	}
}

func TestParseGatewaySettings(t *testing.T) {
	p, err := Parse([]byte("name: x\ngateway: {chunkSize: 1, targetFileSize: 2, bufferSize: 3, rowGroupSize: 4}\nstages: []\n"))
	if want := (GatewayConfig{ChunkSize: 1, TargetFileSize: 2, BufferSize: 3, RowGroupSize: 4}); err != nil || p.Gateway != want {
		t.Errorf("gateway = %+v, %v, want %+v", p.Gateway, err, want)
	}
}

func TestParseRejectsLegacyEnvelope(t *testing.T) {
	body := []byte("apiVersion: datuplet.io/v1\nkind: Pipeline\nmetadata:\n  name: x\nspec:\n  stages: []\n")
	_, err := Parse(body)
	if err == nil || !strings.Contains(err.Error(), "legacy Kubernetes CR format") {
		t.Fatalf("want legacy-format error, got %v", err)
	}
}

// TestParseOldIOShapeRejected: the pre-iospec shape is an error that names
// what replaced it.
func TestParseOldIOShapeRejected(t *testing.T) {
	doc := func(io string) []byte {
		return []byte("name: x\nstages:\n- name: s\n  components:\n  - name: c\n    component: k\n" + io)
	}
	for _, tc := range []struct{ io, want string }{
		{"    inputs: {buckets: [raw]}\n", "inputs.tables and inputs.buckets were replaced"},
		{"    outputs: {defaultBucket: raw}\n", "`- table: <bucket>.<table>` or `- bucket: <name>`"},
		{"    outputs: {tables: [{name: t, bucket: raw}]}\n", "outputs.tables, outputs.buckets and outputs.defaultBucket were replaced"},
		{"    outputs: [{name: t, bucket: raw}]\n", `"name" was replaced by table`},
		{"    outputs: [{table: raw.t, writeMode: APPEND}]\n", `"writeMode" was replaced by write.mode`},
		{"    inputs: [{table: raw.t, as: x}]\n", `"as" was replaced by alias`},
	} {
		if _, err := Parse(doc(tc.io)); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("Parse(%q) error = %v, want %q", tc.io, err, tc.want)
		}
	}
}

// TestParseKeepsScalarText: names keep their spelling, and config values that
// JSON has no form for keep their source text.
func TestParseKeepsScalarText(t *testing.T) {
	p, err := Parse([]byte(`
name: yes
stages:
  - name: off
    components:
      - name: on
        component: x
        version: 1.10
        config:
          flag: true
          word: no
          day: 2026-01-02
          at: 2026-01-02T03:04:05Z
          n: 7
          1: one
          nested: [{2026-01-02: x, true: y}]
`))
	if err != nil {
		t.Fatal(err)
	}
	c := p.Stages[0].Components[0]
	if p.Name != "yes" || p.Stages[0].Name != "off" || c.Name != "on" || c.Version != "1.10" {
		t.Errorf("name = %q, stage = %q, component = %q, version = %q", p.Name, p.Stages[0].Name, c.Name, c.Version)
	}
	want := map[string]any{
		"flag": true, "word": "no", "day": "2026-01-02", "at": "2026-01-02T03:04:05Z", "n": float64(7), "1": "one",
		"nested": []any{map[string]any{"2026-01-02": "x", "true": "y"}},
	}
	if !reflect.DeepEqual(c.Config, want) {
		t.Errorf("config = %#v, want %#v", c.Config, want)
	}
}

func TestParseRejectsSecondDocument(t *testing.T) {
	for _, doc := range []string{"name: a\n---\nname: b\n", "name: a\n---\n: [\n"} {
		if _, err := Parse([]byte(doc)); err == nil || !strings.Contains(err.Error(), "unexpected data after the first YAML document") {
			t.Errorf("Parse(%q) error = %v", doc, err)
		}
	}
}

func TestParseRejectsConfigWithoutJSONForm(t *testing.T) {
	_, err := Parse([]byte("name: a\nstages: [{name: s, components: [{name: c, component: x, config: {n: .nan}}]}]\n"))
	if err == nil || !strings.Contains(err.Error(), "stages[0].components[0].config") {
		t.Errorf("error = %v", err)
	}
}

// An explicit zero is not the same as unset: validation refuses it.
func TestParseKeepsExplicitZeroUpsertLimits(t *testing.T) {
	p, err := Parse([]byte("name: x\ngateway: {upsertMaxKeys: 0, maxPendingDeleteKeys: 0}\nstages: []\n"))
	if err != nil {
		t.Fatal(err)
	}
	g := DocToCR(p).Spec.Gateway
	if g.UpsertMaxKeys == nil || *g.UpsertMaxKeys != 0 || g.MaxPendingDeleteKeys == nil || *g.MaxPendingDeleteKeys != 0 {
		t.Errorf("gateway = %+v, want both set to 0", g)
	}
}
