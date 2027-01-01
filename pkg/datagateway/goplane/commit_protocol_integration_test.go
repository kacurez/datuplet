//go:build integration

package goplane

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	icebergtable "github.com/apache/iceberg-go/table"
	"github.com/google/uuid"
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
	ns := "gw-recovery-" + uuid.NewString()[:8] // -count repeats it
	ctx := context.Background()
	outputs := []iospec.Output{
		{Table: ns + ".append", Write: &iospec.Write{Mode: "append"}},
		{Table: ns + ".replace", ClusterBy: []string{"id"}},
		{Table: ns + ".partitions", Write: &iospec.Write{Mode: "replace_partitions"}, PartitionBy: []iospec.PartitionField{{Column: "ts", Transform: "day"}}},
		{Table: ns + ".emptied"},
	}
	all := []string{"append", "replace", "partitions", "emptied"}
	var names []string
	for _, tbl := range all {
		names = append(names, ns+"."+tbl)
	}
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
	for _, stop := range []stopPoint{stopPrepareResponse, stopCheck, stopBeforeTable(1), stopAfterTable(1), stopBeforeTable(3),
		stopAfterTable(4), stopCompleteRequest, stopCompleteResponse} {
		for _, retry := range []bool{true, false} {
			name := fmt.Sprintf("%s retry=%v", stop, retry)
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
			h.stopped(run, names...)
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

// TestIntegrationStopBeforePrepare: a gateway that dies before its commit is
// recorded leaves nothing, and the retry of the run makes its own commit.
func TestIntegrationStopBeforePrepare(t *testing.T) {
	h := newCommitHarness(t)
	ns := "gw-unprepared-" + uuid.NewString()[:8]
	out := iospec.Output{Bucket: ns, Write: &iospec.Write{Mode: "append"}}
	run := h.newRun()
	if srv, err := h.gateway(run, stopBegin, out); err == nil {
		t.Fatalf("gateway = %v", srv)
	}
	h.stopped(run, ns+".t")
	for i, stop := range []stopPoint{stopPrepareRequest, {}} {
		srv, err := h.gateway(run, stop, out)
		if err != nil {
			t.Fatal(err)
		}
		uploadThroughServer(t, srv, "t", partitionBatch([]partitionEvent{{int64(i), "a", 0}}))
		resp, err := srv.Commit(context.Background(), &pb.CommitRequest{})
		if stop != (stopPoint{}) {
			if err == nil {
				t.Fatalf("Commit = %+v", resp)
			}
			h.stopped(run, ns+".t")
		} else if err != nil || !resp.Success {
			t.Fatalf("Commit = %+v, %v", resp, err)
		}
	}
	if _, ids := lkScan(t, loadLK(t, resolver(t, h.fx), ns, "t"), nil); !slices.Equal(ids, []int64{1}) {
		t.Errorf("rows = %v, want [1]", ids)
	}
}

// TestIntegrationRecoveryStops: the gateway that carries a commit out dies
// between two tables itself, and the next one finishes it.
func TestIntegrationRecoveryStops(t *testing.T) {
	h := newCommitHarness(t)
	ns := "gw-recovery-stops-" + uuid.NewString()[:8]
	out := iospec.Output{Bucket: ns, Write: &iospec.Write{Mode: "append"}}
	names := []string{ns + ".a", ns + ".b", ns + ".c"}
	run := h.newRun()
	srv, err := h.gateway(run, stopAfterTable(1), out)
	if err != nil {
		t.Fatal(err)
	}
	for _, tbl := range []string{"a", "b", "c"} {
		uploadThroughServer(t, srv, tbl, partitionBatch([]partitionEvent{{1, "a", 0}}))
	}
	if resp, err := srv.Commit(context.Background(), &pb.CommitRequest{}); err == nil && resp.Success {
		t.Fatalf("Commit = %+v", resp)
	}
	h.stopped(run, names...)
	next := h.newRun(run)
	if _, err := h.gateway(next, stopAfterTable(2), out); err == nil {
		t.Fatal("the recovery did not stop")
	}
	h.stopped(run, names...)
	if _, err := h.gateway(next, stopPoint{}, out); err != nil {
		t.Fatal(err)
	}
	if in := h.unresolved(); in != nil {
		t.Errorf("unresolved %+v", in)
	}
	for _, tbl := range []string{"a", "b", "c"} {
		table := loadLK(t, resolver(t, h.fx), ns, tbl)
		if _, ids := lkScan(t, table, nil); !slices.Equal(ids, []int64{1}) || snapshotsWith(table, "datuplet.run-id", run.String()) != 1 {
			t.Errorf("%s: rows %v", tbl, ids)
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
	srv, err := h.gateway(run, stopPrepareResponse, out)
	if err != nil {
		t.Fatal(err)
	}
	uploadThroughServer(t, srv, "t", partitionBatch([]partitionEvent{{0, "a", 0}}))
	if resp, err := srv.Commit(context.Background(), &pb.CommitRequest{}); err == nil {
		t.Fatalf("Commit = %+v", resp)
	}
	key := strings.TrimPrefix(h.unresolved().Intent.Tables[0].Files[0].Path, "s3://"+storeBucket+"/")
	if err := h.fx.storeCore(t).RemoveObject(context.Background(), storeBucket, key, minio.RemoveObjectOptions{}); err != nil {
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

// TestIntegrationStaleGatewayKeepsLaterAppend: gateway A prepares a replace
// without rows of an empty table and stalls. B, a retry of the run, carries the
// commit out, and the next run appends rows. When A goes on, right after its
// prepare or right after it asked whether the intent is still its own, the rows
// stay.
func TestIntegrationStaleGatewayKeepsLaterAppend(t *testing.T) {
	ctx := context.Background()
	h := newCommitHarness(t)
	const ns = "gw-stale"
	last := h.newRun()
	for _, tc := range []struct {
		op        string // the first answer that A gets late
		snapshots bool   // the table was emptied, else it never had rows
		expired   bool   // B's snapshot, and with it the commit key, before A goes on
	}{{"prepare", false, false}, {"prepare", true, false}, {"check", false, false}, {"check", true, false}, {"prepare", true, true}} {
		t.Run(fmt.Sprintf("%s/snapshots=%v/expired=%v", tc.op, tc.snapshots, tc.expired), func(t *testing.T) {
			tbl := fmt.Sprintf("t_%s_%v_%v", tc.op, tc.snapshots, tc.expired)
			replace := iospec.Output{Bucket: ns}
			session := func(run uuid.UUID, out iospec.Output, write func(*datagateway.ServerV2)) {
				t.Helper()
				srv, err := h.gateway(run, stopPoint{}, out)
				if err != nil {
					t.Fatal(err)
				}
				write(srv)
				if resp, err := srv.Commit(ctx, &pb.CommitRequest{}); err != nil || !resp.Success {
					t.Fatalf("Commit = %+v, %v", resp, err)
				}
			}
			next := func() uuid.UUID { last = h.newRun(last); return last }
			rows := func(srv *datagateway.ServerV2) {
				uploadThroughServer(t, srv, tbl, partitionBatch([]partitionEvent{{1, "a", 0}, {2, "b", 1}}))
			}
			if tc.snapshots {
				session(next(), replace, rows)
				session(next(), replace, func(srv *datagateway.ServerV2) { openCloseEmpty(t, srv, tbl) })
			} else {
				cat, err := resolver(t, h.fx).Catalog(ctx)
				if err != nil {
					t.Fatal(err)
				}
				if ok, err := cat.CheckNamespaceExists(ctx, icebergtable.Identifier{ns}); err != nil {
					t.Fatal(err)
				} else if !ok {
					if err := cat.CreateNamespace(ctx, icebergtable.Identifier{ns}, nil); err != nil {
						t.Fatal(err)
					}
				}
				if _, err := cat.CreateTable(ctx, icebergtable.Identifier{ns, tbl}, iceberg.NewSchema(0,
					iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64},
					iceberg.NestedField{ID: 2, Name: "name", Type: iceberg.PrimitiveTypes.String},
					iceberg.NestedField{ID: 3, Name: "ts", Type: iceberg.PrimitiveTypes.TimestampTz})); err != nil {
					t.Fatal(err)
				}
			}

			run := next()
			stalled, resume := make(chan struct{}), make(chan struct{})
			var once sync.Once
			release := sync.OnceFunc(func() { close(resume) })
			defer release()
			h.hold = func(op string) {
				if op == tc.op {
					once.Do(func() { close(stalled); <-resume })
				}
			}
			a, err := h.gateway(run, stopPoint{}, replace)
			h.hold = nil
			if err != nil {
				t.Fatal(err)
			}
			openCloseEmpty(t, a, tbl)
			done := make(chan string, 1)
			go func() {
				resp, err := a.Commit(ctx, &pb.CommitRequest{})
				done <- fmt.Sprintf("%+v, %v", resp, err)
			}()
			select {
			case <-stalled:
			case got := <-done:
				t.Fatalf("A did not stall: %s", got)
			}

			if _, err := h.gateway(run, stopPoint{}, replace); !datagateway.IsAlreadyCommitted(err) {
				t.Fatalf("B = %v", err)
			}
			session(next(), iospec.Output{Bucket: ns, Write: &iospec.Write{Mode: "append"}}, rows)
			if tc.expired {
				txn := loadLK(t, resolver(t, h.fx), ns, tbl).NewTransaction()
				if err := txn.ExpireSnapshots(icebergtable.WithOlderThan(0), icebergtable.WithRetainLast(1)); err != nil {
					t.Fatal(err)
				}
				if tb, err := txn.Commit(ctx); err != nil || len(tb.Metadata().Snapshots()) != 1 {
					t.Fatalf("expire: %v", err)
				}
			}

			release()
			got := <-done
			if want := map[bool]string{false: "success:true", true: "was carried out by another attempt"}[tc.expired]; !strings.Contains(got, want) {
				t.Errorf("A: %s, want %q", got, want)
			}
			table := loadLK(t, resolver(t, h.fx), ns, tbl)
			if _, ids := lkScan(t, table, nil); !slices.Equal(ids, []int64{1, 2}) {
				t.Errorf("rows = %v, want [1 2]", ids)
			}
			if in := h.unresolved(); in != nil {
				t.Errorf("unresolved %+v", in)
			}
		})
	}
}

// TestIntegrationRecoveryOtherSchema: the table's schema changed after the
// files were written for it, so the commit is not made.
func TestIntegrationRecoveryOtherSchema(t *testing.T) {
	ctx := context.Background()
	h := newCommitHarness(t)
	const ns = "gw-schema"
	run := h.newRun()
	out := iospec.Output{Bucket: ns, Write: &iospec.Write{Mode: "append"}}
	srv, err := h.gateway(run, stopPrepareResponse, out)
	if err != nil {
		t.Fatal(err)
	}
	uploadThroughServer(t, srv, "t", partitionBatch([]partitionEvent{{0, "a", 0}}))
	if resp, err := srv.Commit(ctx, &pb.CommitRequest{}); err == nil {
		t.Fatalf("Commit = %+v", resp)
	}
	txn := loadLK(t, resolver(t, h.fx), ns, "t").NewTransaction()
	if err := txn.UpdateSchema(true, false).AddColumn([]string{"added"}, iceberg.PrimitiveTypes.String, "", false, nil).Commit(); err != nil {
		t.Fatal(err)
	}
	if _, err := txn.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := h.gateway(run, stopPoint{}, out); err == nil || !strings.Contains(err.Error(), "schema") {
		t.Errorf("the retry got %v", err)
	}
	if in := h.unresolved(); in == nil || !strings.Contains(in.BlockedReason, "schema") {
		t.Errorf("intent = %+v, want it blocked", in)
	}
}
