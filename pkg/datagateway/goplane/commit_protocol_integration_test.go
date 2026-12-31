//go:build integration

package goplane

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/apache/iceberg-go/catalog"
	"github.com/minio/minio-go/v7"

	"github.com/datuplet/datuplet/pkg/commitproto"
	"github.com/datuplet/datuplet/pkg/datagateway"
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

// TestIntegrationRecovery: a gateway that dies around the commit is followed by
// another one, of the same run or the next, which carries the commit out from
// the stored intent. Every row lands once, in every write mode.
func TestIntegrationRecovery(t *testing.T) {
	h := newCommitHarness(t)
	const ns = "gw-recovery"
	ctx := context.Background()
	outputs := []iospec.Output{
		{Table: ns + ".append", Write: &iospec.Write{Mode: "append"}},
		{Table: ns + ".replace", ClusterBy: []string{"id"}},
		{Table: ns + ".partitions", Write: &iospec.Write{Mode: "replace_partitions"}, PartitionBy: []iospec.PartitionField{{Column: "ts", Transform: "day"}}},
		{Table: ns + ".emptied"},
	}
	all := []string{"append", "replace", "partitions", "emptied"}
	write := func(srv *datagateway.ServerV2, id int64) {
		t.Helper()
		for _, tbl := range all[:3] {
			uploadThroughServer(t, srv, tbl, partitionBatch([]partitionEvent{{id, "a", 0}, {id + 1, "b", 1}}))
		}
	}

	// The tables have rows before; one of them is emptied by the runs below.
	last := h.newRun()
	srv, err := h.gateway(last, stopPoint{}, outputs...)
	if err != nil {
		t.Fatal(err)
	}
	write(srv, 0)
	uploadThroughServer(t, srv, "emptied", partitionBatch([]partitionEvent{{0, "a", 0}}))
	if resp, err := srv.Commit(ctx, &pb.CommitRequest{}); err != nil || !resp.Success {
		t.Fatalf("Commit = %+v, %v", resp, err)
	}

	appended := []int64{0, 1}
	next := int64(10)
	for _, stop := range []stopPoint{{"prepare", true}, {"complete", false}, {"complete", true}} {
		for _, retry := range []bool{true, false} {
			name := fmt.Sprintf("%+v retry=%v", stop, retry)
			run := h.newRun(last)
			last = run
			srv, err := h.gateway(run, stop, outputs...)
			if err != nil {
				t.Fatalf("%s: %v", name, err)
			}
			write(srv, next)
			openCloseEmpty(t, srv, "emptied")
			if resp, err := srv.Commit(ctx, &pb.CommitRequest{}); err == nil && resp.Success {
				t.Fatalf("%s: Commit = %+v, want a failure", name, resp)
			}
			appended = append(appended, next, next+1)

			if !retry {
				last = h.newRun(run)
			}
			srv, err = h.gateway(last, stopPoint{}, outputs...)
			if retry {
				if !datagateway.IsAlreadyCommitted(err) {
					t.Fatalf("%s: the retry got %v", name, err)
				}
			} else if err != nil {
				t.Fatalf("%s: the next run got %v", name, err)
			}
			if in := h.unresolved(); in != nil {
				t.Errorf("%s: unresolved %+v", name, in)
			}
			var records int
			if err := h.db.QueryRow(ctx, "SELECT count(*) FROM component_commits WHERE run_id = $1", run).Scan(&records); err != nil || records != 1 {
				t.Errorf("%s: %d records of the run's commit, %v", name, records, err)
			}
			var rec *commitproto.CommitRecord
			if retry { // else the run is finished and cannot ask
				if rec = h.committed(run); rec == nil || len(rec.Tables) != len(all) {
					t.Fatalf("%s: record %+v", name, rec)
				}
			}
			for i, tbl := range all {
				want := []int64{next, next + 1}
				switch tbl {
				case "append":
					want = appended
				case "emptied":
					want = nil
				}
				table := loadLK(t, resolver(t, h.fx), ns, tbl)
				if _, ids := lkScan(t, table, nil); !slices.Equal(ids, want) {
					t.Errorf("%s: %s has %v, want %v", name, tbl, ids, want)
				}
				keys := map[string]int{}
				for _, snap := range table.Metadata().Snapshots() {
					keys[snap.Summary.Properties["datuplet.commit-key"]]++
				}
				for key, n := range keys {
					if n != 1 {
						t.Errorf("%s: %s has %d snapshots with the key %q", name, tbl, n, key)
					}
				}
				snap := table.CurrentSnapshot()
				if got := snap.Summary.Properties["datuplet.run-id"]; tbl != "emptied" && got != run.String() {
					t.Errorf("%s: %s: datuplet.run-id = %s, want %s", name, tbl, got, run)
				}
				if rec != nil && tbl != "emptied" && rec.Tables[i].SnapshotID != snap.SnapshotID {
					t.Errorf("%s: result %+v, snapshot %d", name, rec.Tables[i], snap.SnapshotID)
				}
			}
			next += 10
		}
	}
}

// TestIntegrationRecoveryMissingFile: a data file of the intent is gone, so
// the commit can never be made.
func TestIntegrationRecoveryMissingFile(t *testing.T) {
	h := newCommitHarness(t)
	const ns = "gw-missing"
	run := h.newRun()
	out := iospec.Output{Bucket: ns, Write: &iospec.Write{Mode: "append"}}
	srv, err := h.gateway(run, stopPoint{"prepare", true}, out)
	if err != nil {
		t.Fatal(err)
	}
	uploadThroughServer(t, srv, "t", partitionBatch([]partitionEvent{{0, "a", 0}}))
	if resp, err := srv.Commit(context.Background(), &pb.CommitRequest{}); err == nil {
		t.Fatalf("Commit = %+v", resp)
	}
	key := strings.TrimPrefix(h.unresolved().Intent.Tables[0].Files[0].Path, "s3://"+siloBucket+"/")
	if err := h.fx.siloCore(t).RemoveObject(context.Background(), siloBucket, key, minio.RemoveObjectOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := h.gateway(run, stopPoint{}, out); err == nil || !strings.Contains(err.Error(), "is gone") {
		t.Errorf("the retry got %v", err)
	}
	if in := h.unresolved(); in == nil || !strings.Contains(in.BlockedReason, "is gone") {
		t.Errorf("intent = %+v, want it blocked", in)
	}
}

// openCloseEmpty closes a writer without rows.
func openCloseEmpty(t *testing.T, srv *datagateway.ServerV2, tbl string) {
	t.Helper()
	open, err := srv.OpenWriter(context.Background(), &pb.OpenWriterRequest{Table: tbl, InputFormat: pb.DataFormat_FORMAT_ARROW_IPC})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := srv.CloseWriter(context.Background(), &pb.CloseWriterRequest{WriterId: open.WriterId}); err != nil {
		t.Fatal(err)
	}
}
