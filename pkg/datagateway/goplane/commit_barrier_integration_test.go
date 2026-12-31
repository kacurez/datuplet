//go:build integration

package goplane

import (
	"context"
	"slices"
	"testing"

	"github.com/apache/iceberg-go/catalog"

	"github.com/datuplet/datuplet/pkg/datagateway/lakekeeper"
	pb "github.com/datuplet/datuplet/pkg/datagateway/proto/v2"
	"github.com/datuplet/datuplet/pkg/pipeline/iospec"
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

// TestIntegrationReplacePartitionsTwoWriters: two writers of a table replace
// the partitions they cover together, in one snapshot: neither replaces the
// other's rows in the partition both wrote, and the rest of the table stays.
func TestIntegrationReplacePartitionsTwoWriters(t *testing.T) {
	fx := sharedFixture(t)
	r := resolver(t, fx)
	p := New(Config{})
	defer p.Close()
	const ns, tbl = "gw_barrier", "two_writers"
	old := lkAppend(t, r, p, ns, tbl, []lakekeeper.PartitionField{{SourceColumn: "ts", Transform: "day"}},
		windowRow{10, jan(1, 0)}, windowRow{20, jan(2, 0)}, windowRow{30, jan(3, 0)}, windowRow{40, jan(4, 0)})
	before := len(loadLK(t, r, ns, tbl).Metadata().Snapshots())

	srv, _ := startReadServer(t, fx, "0123456789abcdef-two-writers", iospec.Input{Table: ns + "." + tbl},
		iospec.Output{Table: ns + "." + tbl, Write: &iospec.Write{Mode: iospec.WriteModeReplacePartitions},
			PartitionBy: []iospec.PartitionField{{Column: "ts", Transform: "day"}}})
	uploadThroughServer(t, srv, tbl, windowBatch(windowRow{11, jan(1, 1)}, windowRow{21, jan(2, 1)}))
	uploadThroughServer(t, srv, tbl, windowBatch(windowRow{22, jan(2, 2)}, windowRow{31, jan(3, 1)}))
	resp, err := srv.Commit(context.Background(), &pb.CommitRequest{})
	if err != nil || !resp.Success || resp.Buckets[0].Tables[0].RowsAdded != 4 {
		t.Fatalf("Commit = %+v, %v; want 4 rows committed", resp, err)
	}

	if n := len(loadLK(t, r, ns, tbl).Metadata().Snapshots()); n != before+1 {
		t.Errorf("%d snapshots after %d, want one more", n, before)
	}
	want := formatRows(windowRow{11, jan(1, 1)}, windowRow{21, jan(2, 1)}, windowRow{22, jan(2, 2)}, windowRow{31, jan(3, 1)}, windowRow{40, jan(4, 0)})
	if got := tableRows(t, r, ns, tbl); !slices.Equal(got, want) {
		t.Errorf("rows %v, want %v", got, want)
	}
	live := livePaths(t, r, ns, tbl)
	kept := 0
	for _, f := range old {
		if live[f.Path] {
			kept++
		}
	}
	if len(live) != 5 || kept != 1 {
		t.Errorf("%d live files, %d of them old; want 5 and 1", len(live), kept)
	}
}
