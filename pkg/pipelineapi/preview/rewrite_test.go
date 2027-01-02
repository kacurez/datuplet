package preview

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"

	"github.com/google/uuid"

	"github.com/datuplet/datuplet/pkg/pipeline/config"
	"github.com/datuplet/datuplet/pkg/pipeline/iospec"
	"github.com/datuplet/datuplet/pkg/pipeline/validate"
)

var testID = uuid.MustParse("ab12cd34-0000-0000-0000-000000000000")

func twoStageDoc() *config.Pipeline {
	return &config.Pipeline{
		Name: "orig",
		Stages: []config.Stage{
			{Name: "extract", Components: []config.Component{{
				Name: "gen", Component: "data-generator",
				Outputs: []iospec.Output{{Bucket: "raw"}},
			}}},
			{Name: "transform", Components: []config.Component{{
				Name: "sql", Component: "sql-transform",
				Inputs:  []iospec.Input{{Bucket: "raw"}, {Table: "raw.data", Alias: "d"}, {Table: "ref.countries"}},
				Outputs: []iospec.Output{{Table: "curated.s", Alias: "out", Write: &iospec.Write{Mode: "replace"}}},
			}}},
		},
	}
}

func TestScratchBucket(t *testing.T) {
	if got := ScratchBucket(testID, "raw"); got != "pv-ab12cd34-raw" {
		t.Fatalf("got %q", got)
	}
	long := strings.Repeat("a", 59) + "-b"
	got := ScratchBucket(testID, long)
	if len(got) > 63 || !strings.HasPrefix(got, "pv-ab12cd34-") || strings.HasSuffix(got, "-") {
		t.Fatalf("bad scratch %q (len %d)", got, len(got))
	}
	long2 := strings.Repeat("a", 50) + "-" + strings.Repeat("b", 9)
	got = ScratchBucket(testID, long2)
	if len(got) != 62 || strings.HasSuffix(got, "-") {
		t.Fatalf("trailing dash not trimmed: %q (len %d)", got, len(got))
	}
}

func TestRewrite_ExplicitAndDynamic(t *testing.T) {
	res, err := Rewrite(twoStageDoc(), testID, "")
	if err != nil {
		t.Fatal(err)
	}
	d := res.Doc
	if d.Name != "preview-ab12cd34" {
		t.Fatalf("name %q", d.Name)
	}
	if got := d.Stages[0].Components[0].Outputs[0]; got.Bucket != "pv-ab12cd34-raw" || got.Table != "" {
		t.Fatalf("bucket output %+v", got)
	}
	tb := d.Stages[1].Components[0].Outputs[0]
	if tb.Table != "pv-ab12cd34-curated.s" || tb.Bucket != "" || tb.Alias != "out" || !tb.ModeExplicit() || tb.WriteMode() != "replace" {
		t.Fatalf("table %+v", tb)
	}
	want := []string{"pv-ab12cd34-curated", "pv-ab12cd34-raw"}
	if strings.Join(res.Namespaces, ",") != strings.Join(want, ",") {
		t.Fatalf("namespaces %v", res.Namespaces)
	}
	if res.Logical["pv-ab12cd34-raw"] != "raw" || res.Logical["pv-ab12cd34-curated"] != "curated" {
		t.Fatalf("logical %v", res.Logical)
	}
}

func TestRewrite_ExplicitBuckets(t *testing.T) {
	doc := &config.Pipeline{Stages: []config.Stage{{Name: "a", Components: []config.Component{{
		Name: "c", Component: "x",
		Outputs: []iospec.Output{{Bucket: "b1", Write: &iospec.Write{Mode: "append"}}, {Bucket: "b2"}},
	}}}}}
	res, err := Rewrite(doc, testID, "")
	if err != nil {
		t.Fatal(err)
	}
	got := res.Doc.Stages[0].Components[0].Outputs
	if got[0].Bucket != "pv-ab12cd34-b1" || got[0].WriteMode() != "append" || got[1].Bucket != "pv-ab12cd34-b2" || got[1].ModeExplicit() {
		t.Fatalf("%+v", got)
	}
}

func TestRewrite_CrossStageInputs(t *testing.T) {
	res, err := Rewrite(twoStageDoc(), testID, "")
	if err != nil {
		t.Fatal(err)
	}
	in := res.Doc.Stages[1].Components[0].Inputs
	want := []iospec.Input{{Bucket: "pv-ab12cd34-raw"}, {Table: "pv-ab12cd34-raw.data", Alias: "d"}, {Table: "ref.countries"}}
	if !reflect.DeepEqual(in, want) {
		t.Fatalf("inputs %+v, want %+v", in, want)
	}
	for _, ns := range res.Namespaces {
		if ns == "ref" || strings.Contains(ns, "ref") {
			t.Fatalf("ref leaked into namespaces: %v", res.Namespaces)
		}
	}
}

func TestRewrite_InternalAndExternalTablesOfOneBucket(t *testing.T) {
	doc := &config.Pipeline{Name: "orig", Stages: []config.Stage{
		{Name: "s0", Components: []config.Component{{Name: "a", Component: "x",
			Outputs: []iospec.Output{{Table: "raw.made"}, {Bucket: "stage"}}}}},
		{Name: "s1", Components: []config.Component{{Name: "b", Component: "x",
			Inputs: []iospec.Input{{Table: "raw.made"}, {Table: "raw.existing"}, {Table: "stage.any"}, {Bucket: "raw"}, {Bucket: "ref"}}}}},
	}}
	res, err := Rewrite(doc, testID, "")
	if err != nil {
		t.Fatal(err)
	}
	want := []iospec.Input{{Table: "pv-ab12cd34-raw.made"}, {Table: "raw.existing"}, {Table: "pv-ab12cd34-stage.any"}, {Bucket: "pv-ab12cd34-raw"}, {Bucket: "ref"}}
	if got := res.Doc.Stages[1].Components[0].Inputs; !reflect.DeepEqual(got, want) {
		t.Fatalf("inputs %+v, want %+v", got, want)
	}
}

func TestRewrite_UntilStage(t *testing.T) {
	doc := twoStageDoc()
	doc.Stages = append(doc.Stages, config.Stage{Name: "load", Components: []config.Component{{
		Name: "w", Component: "x", Outputs: []iospec.Output{{Bucket: "final"}},
	}}})
	res, err := Rewrite(doc, testID, "extract")
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Doc.Stages) != 1 || res.Doc.Stages[0].Name != "extract" {
		t.Fatalf("stages %+v", res.Doc.Stages)
	}
	if len(res.Namespaces) != 1 || res.Namespaces[0] != "pv-ab12cd34-raw" {
		t.Fatalf("namespaces %v", res.Namespaces)
	}
	if _, err := Rewrite(doc, testID, "nope"); err == nil || !strings.Contains(err.Error(), `until_stage "nope" is not a stage of this pipeline`) {
		t.Fatalf("err %v", err)
	}
}

func TestRewrite_CollisionAfterTruncation(t *testing.T) {
	base := strings.Repeat("a", 55)
	b1, b2 := base+"1", base+"2"
	doc := &config.Pipeline{Stages: []config.Stage{{Name: "a", Components: []config.Component{{
		Name: "c", Component: "x",
		Outputs: []iospec.Output{{Bucket: b1}, {Table: b2 + ".t"}},
	}}}}}
	_, err := Rewrite(doc, testID, "")
	if err == nil || !strings.Contains(err.Error(), b1) || !strings.Contains(err.Error(), b2) {
		t.Fatalf("err %v", err)
	}
}

func TestRewrite_DoesNotMutateInput(t *testing.T) {
	doc := twoStageDoc()
	before, _ := json.Marshal(doc)
	if _, err := Rewrite(doc, testID, "extract"); err != nil {
		t.Fatal(err)
	}
	after, _ := json.Marshal(doc)
	if string(before) != string(after) {
		t.Fatalf("input mutated:\n%s\n%s", before, after)
	}
}

func TestRewrite_OutputValidates(t *testing.T) {
	res, err := Rewrite(twoStageDoc(), testID, "")
	if err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(res.Doc)
	if err != nil {
		t.Fatal(err)
	}
	_, findings := validate.ValidatePipelineDoc(raw, "preview-ab12cd34", nil, nil, nil)
	for _, f := range findings {
		if f.Severity == "error" {
			t.Fatalf("finding: %+v", f)
		}
	}
}

// Create validates the rewritten document without limits, because the handler
// has checked the settings that the rewrite keeps.
func TestRewrite_KeepsGatewaySettings(t *testing.T) {
	doc := twoStageDoc()
	doc.Gateway.MaxPendingDeleteKeys = new(int64(3_000_000))
	res, err := Rewrite(doc, testID, "")
	if err != nil {
		t.Fatal(err)
	}
	if n := res.Doc.Gateway.MaxPendingDeleteKeys; n == nil || *n != 3_000_000 {
		t.Errorf("maxPendingDeleteKeys = %v, want 3000000", n)
	}
	raw, err := json.Marshal(res.Doc)
	if err != nil {
		t.Fatal(err)
	}
	if _, findings := validate.ValidatePipelineDoc(raw, res.Doc.Name, nil, nil, nil); hasError(findings) {
		t.Errorf("findings = %+v", findings)
	}
}

// The validator registers each component's outputs as soon as it is checked,
// so a later component of the same stage may read them; the rewrite must map
// that input onto scratch too, but never a component's own outputs.
func TestRewrite_SameStageInputs(t *testing.T) {
	for _, stages := range [][]config.Stage{
		{{Name: "s0", Components: []config.Component{
			{Name: "a", Component: "x", Outputs: []iospec.Output{{Bucket: "raw"}}},
			{Name: "b", Component: "x", Inputs: []iospec.Input{{Bucket: "raw"}, {Table: "raw.t"}},
				Outputs: []iospec.Output{{Bucket: "out"}}},
		}}},
		{{Name: "s0", Components: []config.Component{{Name: "g", Component: "x", Outputs: []iospec.Output{{Bucket: "seed"}}}}},
			{Name: "s1", Components: []config.Component{
				{Name: "a", Component: "x", Outputs: []iospec.Output{{Bucket: "raw"}}},
				{Name: "b", Component: "x", Inputs: []iospec.Input{{Bucket: "raw"}, {Table: "raw.t"}},
					Outputs: []iospec.Output{{Bucket: "out"}}},
			}}},
	} {
		doc := &config.Pipeline{Name: "orig", Stages: stages}
		raw, _ := json.Marshal(doc)
		_, findings := validate.ValidatePipelineDoc(raw, "orig", nil, nil, nil)
		for _, f := range findings {
			if f.Severity == "error" {
				t.Fatalf("original doc should validate: %+v", f)
			}
		}
		res, err := Rewrite(doc, testID, "")
		if err != nil {
			t.Fatal(err)
		}
		last := res.Doc.Stages[len(stages)-1]
		in := last.Components[1].Inputs
		if in[0].Bucket != "pv-ab12cd34-raw" || in[1].Table != "pv-ab12cd34-raw.t" {
			t.Errorf("%d stage(s): same-stage input not mapped: %+v", len(stages), in)
		}
		rewritten, _ := json.Marshal(res.Doc)
		_, findings = validate.ValidatePipelineDoc(rewritten, res.Doc.Name, nil, nil, nil)
		for _, f := range findings {
			if f.Severity == "error" {
				t.Errorf("%d stage(s): rewritten doc invalid: %+v", len(stages), f)
			}
		}
	}

	self := &config.Pipeline{Name: "orig", Stages: []config.Stage{{Name: "s0", Components: []config.Component{{
		Name: "a", Component: "x",
		Inputs:  []iospec.Input{{Bucket: "raw"}},
		Outputs: []iospec.Output{{Bucket: "raw"}},
	}}}}}
	res, err := Rewrite(self, testID, "")
	if err != nil {
		t.Fatal(err)
	}
	if got := res.Doc.Stages[0].Components[0].Inputs[0].Bucket; got != "raw" {
		t.Errorf("a component's own output must not feed its input: got %q", got)
	}
}
