//go:build integration

package goplane

import (
	"context"
	"slices"
	"testing"

	"github.com/apache/iceberg-go/catalog"

	"github.com/datuplet/datuplet/pkg/commitproto"
	pb "github.com/datuplet/datuplet/pkg/datagateway/proto/v2"
	"github.com/datuplet/datuplet/pkg/pipeline/iospec"
)

// TestIntegrationCommitProtocol: a commit through the real pipeline-api is
// recorded with the snapshots that carry the keys of its intent.
func TestIntegrationCommitProtocol(t *testing.T) {
	h := newCommitHarness(t)
	const ns = "gw-proto"
	run := h.newRun()
	srv, err := h.gateway(run, stopPoint{}, iospec.Output{Bucket: ns, Write: &iospec.Write{Mode: "append"}})
	if err != nil {
		t.Fatal(err)
	}
	uploadThroughServer(t, srv, "a", partitionBatch([]partitionEvent{{0, "a", 0}, {1, "b", 1}}))
	uploadThroughServer(t, srv, "b", partitionBatch([]partitionEvent{{2, "c", 0}}))
	resp, err := srv.Commit(context.Background(), &pb.CommitRequest{})
	if err != nil || !resp.Success {
		t.Fatalf("Commit = %+v, %v", resp, err)
	}
	rec := h.committed(run)
	if rec == nil || len(rec.Tables) != 2 || h.unresolved() != nil {
		t.Fatalf("record = %+v, unresolved %+v", rec, h.unresolved())
	}
	r := resolver(t, h.fx)
	for i, table := range []string{"a", "b"} {
		snap := loadLK(t, r, ns, table).CurrentSnapshot()
		props := snap.Summary.Properties
		if got := rec.Tables[i]; got.Table != ns+"."+table || got.SnapshotID != snap.SnapshotID || got.Rows != int64(2-i) {
			t.Errorf("result = %+v, snapshot %d", got, snap.SnapshotID)
		}
		for k, v := range map[string]string{"commit-key": commitproto.CommitKey(rec.IntentID, ns+"."+table), "run-id": run.String(),
			"pipeline": "daily", "component": harnessComponent, "write-mode": "append", "intent-id": rec.IntentID.String()} {
			if props["datuplet."+k] != v {
				t.Errorf("%s: datuplet.%s = %q, want %q", table, k, props["datuplet."+k], v)
			}
		}
	}
}

// TestIntegrationCommitBlocked: a table that is dropped after it was written
// blocks the intent, which holds the component's next run too.
func TestIntegrationCommitBlocked(t *testing.T) {
	h := newCommitHarness(t)
	const ns = "gw-proto"
	run := h.newRun()
	out := iospec.Output{Bucket: ns, Write: &iospec.Write{Mode: "append"}}
	srv, err := h.gateway(run, stopPoint{}, out)
	if err != nil {
		t.Fatal(err)
	}
	uploadThroughServer(t, srv, "dropped", partitionBatch([]partitionEvent{{0, "a", 0}}))
	cat, err := resolver(t, h.fx).Catalog(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if err := cat.DropTable(context.Background(), catalog.ToIdentifier(ns, "dropped")); err != nil {
		t.Fatal(err)
	}
	if resp, err := srv.Commit(context.Background(), &pb.CommitRequest{}); err != nil || resp.Success {
		t.Fatalf("Commit = %+v, %v", resp, err)
	}
	if in := h.unresolved(); in == nil || in.BlockedReason == "" {
		t.Fatalf("intent = %+v, want it blocked", in)
	}
	if _, err := h.gateway(h.newRun(run), stopPoint{}, out); commitproto.KindOf(err) != commitproto.KindIntentBlocked {
		t.Errorf("the next run: %v", err)
	}
}

func scanIDs(t *testing.T, h *commitHarness, ns, tbl string) []int64 {
	t.Helper()
	_, ids := lkScan(t, loadLK(t, resolver(t, h.fx), ns, tbl), nil)
	slices.Sort(ids)
	return ids
}
