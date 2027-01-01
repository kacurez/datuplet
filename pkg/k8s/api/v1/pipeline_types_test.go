package v1

import (
	"reflect"
	"testing"

	"sigs.k8s.io/yaml"

	"github.com/datuplet/datuplet/pkg/pipeline/iospec"
)

func TestComponentSpecStructuredConfig(t *testing.T) {
	in := []byte(`
name: gen
component: x
config:
  sql: |
    SELECT 1;
  threads: 4
  tables:
    - name: t1
      random: {schema: {id: int}}
`)
	var c ComponentSpec
	if err := yaml.UnmarshalStrict(in, &c); err != nil {
		t.Fatalf("strict decode: %v", err)
	}
	m, err := c.ConfigMap()
	if err != nil {
		t.Fatalf("ConfigMap: %v", err)
	}
	if m["threads"].(float64) != 4 {
		t.Errorf("threads = %v", m["threads"])
	}
	if _, ok := m["tables"].([]any); !ok {
		t.Errorf("tables not a list: %T", m["tables"])
	}
	cp := c.DeepCopy()
	if string(cp.Config.Raw) != string(c.Config.Raw) {
		t.Error("DeepCopy lost config")
	}
}

func TestComponentSpecEmptyConfig(t *testing.T) {
	var c ComponentSpec
	m, err := c.ConfigMap()
	if err != nil || m != nil {
		t.Fatalf("want (nil,nil), got (%v,%v)", m, err)
	}
}

// TestComponentSpec_DeepCopy_IOIsolation proves DeepCopy gives the input and
// output entries their own memory: changing the copy must not leak back.
func TestComponentSpec_DeepCopy_IOIsolation(t *testing.T) {
	orig := &ComponentSpec{
		Inputs: []iospec.Input{{Table: "b.in", Read: &iospec.Read{Mode: "all"}}},
		Outputs: []iospec.Output{{
			Table:       "b.t",
			Write:       &iospec.Write{Mode: "append"},
			PartitionBy: []iospec.PartitionField{{Column: "id"}},
			Columns:     []iospec.Column{{Name: "id", Type: "int"}},
		}},
	}
	want := orig.DeepCopy()
	if !reflect.DeepEqual(orig, want) {
		t.Fatalf("copy = %+v, want %+v", want, orig)
	}

	cp := orig.DeepCopy()
	cp.Inputs[0].Table = "mutated"
	cp.Inputs[0].Read.Mode = "mutated"
	cp.Outputs[0].Table = "mutated"
	cp.Outputs[0].Write.Mode = "mutated"
	cp.Outputs[0].PartitionBy[0].Column = "mutated"
	cp.Outputs[0].Columns[0].Name = "mutated"
	if !reflect.DeepEqual(orig, want) {
		t.Errorf("changing the copy changed the original: %+v", orig)
	}
}

func TestGatewaySpecDeepCopy(t *testing.T) {
	in := &PipelineSpec{Gateway: GatewaySpec{UpsertMaxKeys: new(int64(1)), MaxPendingDeleteKeys: new(int64(2))}}
	out := in.DeepCopy()
	*out.Gateway.UpsertMaxKeys, *out.Gateway.MaxPendingDeleteKeys = 3, 4
	if *in.Gateway.UpsertMaxKeys != 1 || *in.Gateway.MaxPendingDeleteKeys != 2 {
		t.Errorf("the copy shares the limits: %d, %d", *in.Gateway.UpsertMaxKeys, *in.Gateway.MaxPendingDeleteKeys)
	}
}
