package examples_test

import (
	"os"
	"path/filepath"
	"regexp"
	"testing"

	datupletv1 "github.com/datuplet/datuplet/pkg/k8s/api/v1"
	"github.com/datuplet/datuplet/pkg/pipeline/validate"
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
	for _, f := range files {
		t.Run(filepath.Base(f), func(t *testing.T) {
			raw, err := os.ReadFile(f)
			if err != nil {
				t.Fatal(err)
			}
			_, findings := validate.ValidatePipelineDoc(raw, "", reg, nil)
			for _, finding := range findings {
				t.Errorf("%s: %s: %s", finding.Severity, finding.Path, finding.Message)
			}
		})
	}
}

// builtinRegistry registers the built-ins as charts/datuplet does: the IO
// declaration of the chart's ComponentDefinition and the component's schema.
func builtinRegistry(t *testing.T) validate.StaticRegistry {
	t.Helper()
	schemas, err := filepath.Glob("../components/*/schema.json")
	if err != nil {
		t.Fatal(err)
	}
	ioRe := regexp.MustCompile(`(?m)^  io:\n    inputs: (\w+)\n    outputs: (\w+)$`)
	reg := validate.StaticRegistry{}
	for _, path := range schemas {
		name := filepath.Base(filepath.Dir(path))
		schema, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		definition, err := os.ReadFile("../charts/datuplet/templates/components/" + name + ".yaml")
		if err != nil {
			t.Fatal(err)
		}
		io := ioRe.FindSubmatch(definition)
		if io == nil {
			t.Fatalf("%s: no io declaration in the chart's ComponentDefinition", name)
		}
		reg[name] = datupletv1.ComponentDefinition{Spec: datupletv1.ComponentDefinitionSpec{
			IO:             &datupletv1.ComponentIO{Inputs: string(io[1]), Outputs: string(io[2])},
			DefaultVersion: "v0.0.0",
			Versions:       []datupletv1.VersionSpec{{Version: "v0.0.0", ConfigSchema: string(schema)}},
		}}
	}
	return reg
}
