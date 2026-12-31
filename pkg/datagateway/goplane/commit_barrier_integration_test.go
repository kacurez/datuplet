//go:build integration

package goplane

import (
	"context"
	"testing"

	"github.com/apache/iceberg-go/catalog"

	pb "github.com/datuplet/datuplet/pkg/datagateway/proto/v2"
)

// TestIntegrationCommitBarrier: closed writers commit nothing; Commit makes one
// snapshot for the two writers of a table; and when the commit of another
// table fails, because it was dropped, Commit fails and tells which table is
// committed.
func TestIntegrationCommitBarrier(t *testing.T) {
	fx := sharedFixture(t)
	const ns = "gw_barrier"
	ctx := context.Background()
	srv := startPartitionServer(t, fx, "0123456789abcdef-server-barrier", ns, "kept", nil)
	uploadThroughServer(t, srv, "kept", partitionBatch([]partitionEvent{{0, "a", 0}}))
	uploadThroughServer(t, srv, "dropped", partitionBatch([]partitionEvent{{1, "b", 0}}))
	uploadThroughServer(t, srv, "kept", partitionBatch([]partitionEvent{{2, "c", 0}}))

	r := resolver(t, fx)
	for _, tbl := range []string{"kept", "dropped"} {
		if snap := loadLK(t, r, ns, tbl).CurrentSnapshot(); snap != nil {
			t.Fatalf("%s has snapshot %d before Commit", tbl, snap.SnapshotID)
		}
	}
	cat, err := r.Catalog(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := cat.DropTable(ctx, catalog.ToIdentifier(ns, "dropped")); err != nil {
		t.Fatal(err)
	}

	resp, err := srv.Commit(ctx, &pb.CommitRequest{})
	if err != nil || resp.Success || len(resp.Buckets) != 1 || len(resp.Buckets[0].Tables) != 2 {
		t.Fatalf("Commit = %+v, %v; want a failure with two tables", resp, err)
	}
	kept, dropped := resp.Buckets[0].Tables[0], resp.Buckets[0].Tables[1]
	if dropped.Table != "dropped" || dropped.Status != pb.TableCommitResult_STATUS_FAILED || dropped.Error == "" {
		t.Errorf("dropped = %+v, want FAILED", dropped)
	}
	tb := loadLK(t, r, ns, "kept")
	if n := len(tb.Metadata().Snapshots()); n != 1 {
		t.Fatalf("kept has %d snapshots, want 1", n)
	}
	if kept.Status != pb.TableCommitResult_STATUS_COMMITTED || kept.RowsAdded != 2 || kept.SnapshotId != tb.CurrentSnapshot().SnapshotID {
		t.Errorf("kept = %+v, want COMMITTED, 2 rows, snapshot %d", kept, tb.CurrentSnapshot().SnapshotID)
	}
	if _, ids := lkScan(t, tb, nil); len(ids) != 2 || ids[0] != 0 || ids[1] != 2 {
		t.Errorf("kept ids = %v, want [0 2]", ids)
	}
}
