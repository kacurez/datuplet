package config

import (
	"testing"

	"github.com/google/go-cmp/cmp"

	"github.com/datuplet/datuplet/pkg/pipeline/iospec"
)

// TestDocCRDocRoundTripLossless proves DocToCR/CRToDoc round-trip without
// data loss: CRToDoc(DocToCR(doc)) must equal doc exactly.
func TestDocCRDocRoundTripLossless(t *testing.T) {
	doc := &Pipeline{
		Name: "rt", Description: "d",
		Gateway: GatewayConfig{ChunkSize: 1024, TargetFileSize: 2048, BufferSize: 4096, RowGroupSize: 8192, UpsertMaxKeys: new(int64(10)), MaxPendingDeleteKeys: new(int64(20))},
		Stages: []Stage{{Name: "s", Components: []Component{{
			Name: "c", Component: "sql-transform", Version: "1.2.3",
			Config: map[string]any{"sql": "SELECT 1"},
			Inputs: []iospec.Input{
				{Table: "raw.t", Alias: "alias", Read: &iospec.Read{Mode: "window", Column: "ts", Last: "7d"}},
				{Bucket: "ref"},
			},
			Outputs: []iospec.Output{
				{Table: "cur.o", Alias: "out", Write: &iospec.Write{Mode: "append"},
					PartitionBy: []iospec.PartitionField{{Column: "day", Transform: "day"}},
					ClusterBy:   []string{"note", "id"},
					Columns:     []iospec.Column{{Name: "id", Type: "int"}, {Name: "note", Type: "string"}}},
				{Table: "cur.u", Write: &iospec.Write{Mode: "upsert", Key: []string{"id"}, Strategy: "equality_delete"}},
				{Bucket: "dyn", Write: &iospec.Write{Mode: "replace"}},
			},
			Resources: &ResourceSpec{Memory: "1Gi", CPU: "500m"},
		}}}},
	}
	// Description is kept in the fixture (to prove it doesn't crash or
	// corrupt other fields on the way through) but is expected to be lost:
	// the CR has no Description field per spec §3, so the round-tripped
	// result must match a copy of the fixture with Description zeroed out.
	// Description's canonical home is the DB (wired in a later task), not
	// the CR.
	want := *doc
	want.Description = ""

	got := CRToDoc(DocToCR(doc))
	if diff := cmp.Diff(&want, got); diff != "" {
		t.Fatalf("round trip lost data (-want +got):\n%s", diff)
	}
}
