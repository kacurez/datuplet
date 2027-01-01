//go:build integration

package goplane

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/datuplet/datuplet/pkg/datagateway"
	pb "github.com/datuplet/datuplet/pkg/datagateway/proto/v2"
	"github.com/datuplet/datuplet/pkg/pipeline/iospec"
)

// TestIntegrationReplaceChangesPartitioning: a replace gives an existing table
// the declared partitionBy, with rows and without; an append cannot.
func TestIntegrationReplaceChangesPartitioning(t *testing.T) {
	fx := sharedFixture(t)
	r := resolver(t, fx)
	p := New(Config{Tables: ResolverTables{Resolver: r}})
	defer p.Close()
	ctx := context.Background()
	const ns, tbl = "gw-layout", "events"
	rows := []windowRow{{1, jan(1, 3)}, {2, jan(1, 9)}, {3, jan(2, 1)}}
	lkAppend(t, r, p, ns, tbl, nil, rows...)
	first := loadLK(t, r, ns, tbl)

	n := 0
	server := func(mode string, by ...iospec.PartitionField) *datagateway.ServerV2 {
		n++
		srv, _ := startReadServer(t, fx, fmt.Sprintf("layout%02d-replace", n), iospec.Input{Table: ns + "." + tbl},
			iospec.Output{Table: ns + "." + tbl, Write: &iospec.Write{Mode: mode}, PartitionBy: by})
		return srv
	}
	day, bucket, void := iospec.PartitionField{Column: "ts", Transform: "day"}, iospec.PartitionField{Column: "id", Transform: "bucket[4]"},
		iospec.PartitionField{Column: "id", Transform: "void"}
	open := &pb.OpenWriterRequest{Table: tbl, InputFormat: pb.DataFormat_FORMAT_ARROW_IPC}
	if _, err := server(iospec.WriteModeAppend, day).OpenWriter(ctx, open); status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), "partitionBy [day(ts)]") {
		t.Fatalf("append with another partitionBy: %v, want FailedPrecondition", err)
	}

	check := func(step, spec string, files int, want []windowRow) {
		t.Helper()
		tb := loadLK(t, r, ns, tbl)
		current := tb.Spec()
		var fields []string
		for _, f := range current.Fields() {
			fields = append(fields, f.Transform.String())
		}
		if got := strings.Join(fields, ","); got != spec {
			t.Fatalf("%s: spec %s, want %s", step, got, spec)
		}
		tasks, err := tb.Scan().PlanFiles(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if len(tasks) != files {
			t.Fatalf("%s: %d live files, want %d", step, len(tasks), files)
		}
		for _, task := range tasks {
			if int(task.File.SpecID()) != current.ID() {
				t.Fatalf("%s: file of spec %d, current %d", step, task.File.SpecID(), current.ID())
			}
		}
		if got := tableRows(t, r, ns, tbl); !slices.Equal(got, formatRows(want...)) {
			t.Fatalf("%s: rows %v, want %v", step, got, want)
		}
	}
	writeThroughServer(t, server(iospec.WriteModeReplace, day), tbl, windowBatch(rows...))
	check("partition", "day", 2, rows)
	tasks, err := loadLK(t, r, ns, tbl).Scan(table.WithRowFilter(iceberg.GreaterThanEqual(iceberg.Reference("ts"), "2026-01-02T00:00:00.000000+00:00"))).PlanFiles(ctx)
	if err != nil || len(tasks) != 1 {
		t.Fatalf("a filter on the new partition plans %d files (%v), want 1", len(tasks), err)
	}

	writeThroughServer(t, server(iospec.WriteModeReplace, bucket, day), tbl, windowBatch(rows[:2]...))
	files := len(livePaths(t, r, ns, tbl))
	check("other fields", "bucket[4],day", files, rows[:2])

	// An entry without partitionBy takes the table's.
	writeThroughServer(t, server(iospec.WriteModeAppend), tbl, windowBatch(rows[2]))
	check("append", "bucket[4],day", files+1, rows)
	writeThroughServer(t, server(iospec.WriteModeReplace), tbl, windowBatch(rows[2]))
	check("replace without partitionBy", "bucket[4],day", 1, rows[2:])

	// Without a chunk the layout changes and the table is emptied.
	srv := server(iospec.WriteModeReplace, day)
	w, err := srv.OpenWriter(ctx, open)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := srv.CloseWriter(ctx, &pb.CloseWriterRequest{WriterId: w.WriterId}); err != nil {
		t.Fatal(err)
	}
	if resp, err := srv.Commit(ctx, &pb.CommitRequest{}); err != nil || !resp.Success || resp.Buckets[0].Tables[0].Status != pb.TableCommitResult_STATUS_COMMITTED {
		t.Fatalf("Commit = %+v, %v", resp, err)
	}
	check("no rows", "day", 0, nil)

	writeThroughServer(t, server(iospec.WriteModeReplace, void), tbl, windowBatch(rows...))
	check("unpartitioned", "void", 1, rows)

	old, err := loadLK(t, r, ns, tbl).Scan(table.WithSnapshotID(first.CurrentSnapshot().SnapshotID)).ToArrowTable(ctx)
	if err != nil {
		t.Fatalf("read the first snapshot: %v", err)
	}
	defer old.Release()
	if old.NumRows() != 3 {
		t.Fatalf("the first snapshot has %d rows, want 3", old.NumRows())
	}
}
