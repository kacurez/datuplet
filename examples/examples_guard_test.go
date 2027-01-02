package examples_test

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	datupletv1 "github.com/datuplet/datuplet/pkg/k8s/api/v1"
	"github.com/datuplet/datuplet/pkg/pipeline/iospec"
	"github.com/datuplet/datuplet/pkg/pipeline/validate"
	"sigs.k8s.io/yaml"
)

// Guards RFC 027 §3/E1: every example is an envelope-free PipelineDoc that
// passes validate.ValidatePipelineDoc, the check behind pipeline-api's save and
// validate routes and `datuplet pipeline validate`, against the built-in
// components, with no error and no warning. A legacy Kubernetes CR body
// (apiVersion/kind/metadata) is rejected too, so this also guards against
// examples silently drifting back to the old envelope shape.
func TestExamplesAreValid(t *testing.T) {
	files, err := filepath.Glob("pipelines/*.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if len(files) == 0 {
		t.Fatal("no example YAMLs found under examples/pipelines/")
	}
	reg := builtinRegistry(t)
	// The ceilings of an installation that sets none.
	defaultLimits := &validate.Limits{UpsertMaxKeys: iospec.DefaultMaxPendingDeleteKeys, MaxPendingDeleteKeys: iospec.DefaultMaxPendingDeleteKeys}
	for _, f := range files {
		t.Run(filepath.Base(f), func(t *testing.T) {
			raw, err := os.ReadFile(f)
			if err != nil {
				t.Fatal(err)
			}
			_, findings := validate.ValidatePipelineDoc(raw, "", reg, nil, defaultLimits)
			for _, finding := range findings {
				t.Errorf("%s: %s: %s", finding.Severity, finding.Path, finding.Message)
			}
		})
	}
}

// builtinRegistry registers the built-ins as charts/datuplet does: the chart's
// ComponentDefinitions, rendered with the values and schemas they use.
func builtinRegistry(t *testing.T) validate.StaticRegistry {
	t.Helper()
	read := func(path string) []byte {
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}
	var values struct {
		Components struct {
			Registry string `json:"registry"`
			Tag      string `json:"tag"`
		} `json:"components"`
	}
	if err := yaml.Unmarshal(read("../charts/datuplet/values.yaml"), &values); err != nil {
		t.Fatal(err)
	}
	if values.Components.Registry == "" || values.Components.Tag == "" {
		t.Fatal("charts/datuplet/values.yaml: no components.registry or components.tag")
	}
	schemas, err := filepath.Glob("../components/*/schema.json")
	if err != nil {
		t.Fatal(err)
	}
	// What is left of the template once these are gone has to be plain YAML.
	comment := regexp.MustCompile(`(?s)\{\{-? */\*.*?\*/ *-?\}\}`)
	control := regexp.MustCompile(`(?m)^[ \t]*\{\{-? *(if|end|include)\b.*\n?`)
	schemaLine := regexp.MustCompile(`(?m)^\{\{ *\.Files\.Get .*\n`)
	reg := validate.StaticRegistry{}
	for _, path := range schemas {
		name := filepath.Base(filepath.Dir(path))
		doc := string(read("../charts/datuplet/templates/components/" + name + ".yaml"))
		doc = control.ReplaceAllString(comment.ReplaceAllString(doc, ""), "")
		doc = strings.NewReplacer(
			"{{ .Values.components.registry }}", values.Components.Registry,
			"{{ .Values.components.tag }}", values.Components.Tag,
		).Replace(doc)
		schema := "        " + strings.ReplaceAll(string(read(path)), "\n", "\n        ") + "\n"
		doc = schemaLine.ReplaceAllLiteralString(doc, schema)
		var def datupletv1.ComponentDefinition
		if err := yaml.UnmarshalStrict([]byte(doc), &def); err != nil {
			t.Fatalf("%s: the chart's ComponentDefinition: %v", name, err)
		}
		v, ok := def.Spec.FindVersion(values.Components.Tag)
		if def.Name != name || !ok || v.ConfigSchema == "" || v.Resources == nil || len(v.Resources.Max) == 0 {
			t.Fatalf("%s: the chart's ComponentDefinition lacks its name, version, schema or resource maxima", name)
		}
		reg[name] = def
	}
	return reg
}
