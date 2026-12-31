//go:build integration

package goplane

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"slices"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"

	"github.com/datuplet/datuplet/pkg/datagateway"
	"github.com/datuplet/datuplet/pkg/datagateway/lakekeeper"
	pb "github.com/datuplet/datuplet/pkg/datagateway/proto/v2"
	"github.com/datuplet/datuplet/pkg/icebergjob"
	"github.com/datuplet/datuplet/pkg/pipeline/iospec"
)

// tableRows returns "<id> <ts>" of every row of ns.tbl, sorted.
func tableRows(t *testing.T, r *lakekeeper.Resolver, ns, tbl string) []string {
	t.Helper()
	at, err := loadLK(t, r, ns, tbl).Scan().ToArrowTable(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer at.Release()
	tr := array.NewTableReader(at, 0)
	defer tr.Release()
	var out []string
	for tr.Next() {
		rec := tr.RecordBatch()
		ids, ts := rec.Column(0).(*array.Int64), rec.Column(3).(*array.Timestamp)
		for i := range int(rec.NumRows()) {
			at := "null"
			if ts.IsValid(i) {
				at = ts.Value(i).ToTime(arrow.Microsecond).UTC().Format(time.RFC3339)
			}
			out = append(out, fmt.Sprintf("%d %s", ids.Value(i), at))
		}
	}
	slices.Sort(out)
	return out
}

// livePaths returns the data files of ns.tbl's current snapshot.
func livePaths(t *testing.T, r *lakekeeper.Resolver, ns, tbl string) map[string]bool {
	t.Helper()
	tasks, err := loadLK(t, r, ns, tbl).Scan().PlanFiles(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]bool{}
	for _, task := range tasks {
		out[task.File.FilePath()] = true
	}
	return out
}

func formatRows(rows ...windowRow) []string {
	var out []string
	for _, r := range rows {
		at := "null"
		if !r.at.IsZero() {
			at = r.at.Format(time.RFC3339)
		}
		out = append(out, fmt.Sprintf("%d %s", r.id, at))
	}
	slices.Sort(out)
	return out
}

func TestIntegrationReplacePartitionsByDay(t *testing.T) {
	fx := sharedFixture(t)
	r := resolver(t, fx)
	p := New(Config{})
	defer p.Close()
	const ns, tbl = "gw_replace_part", "by_day"
	byDay := []lakekeeper.PartitionField{{SourceColumn: "ts", Transform: "day"}}
	day1 := lkAppend(t, r, p, ns, tbl, byDay, windowRow{10, jan(1, 0)}, windowRow{11, jan(1, 23)})
	lkAppend(t, r, p, ns, tbl, byDay, windowRow{20, jan(2, 0)}, windowRow{21, jan(2, 23)})
	lkAppend(t, r, p, ns, tbl, byDay, windowRow{22, jan(2, 5)})
	day3 := lkAppend(t, r, p, ns, tbl, byDay, windowRow{30, jan(3, 0)}, windowRow{31, time.Time{}})

	day2 := lkWrite(t, r, p, ns, tbl, icebergjob.WriteModeReplacePartitions, byDay, windowRow{25, jan(2, 1)}, windowRow{26, jan(2, 2)})
	want := []string{day1[0].Path, day2[0].Path, day3[0].Path, day3[1].Path}
	if live := livePaths(t, r, ns, tbl); len(live) != 4 || slices.ContainsFunc(want, func(p string) bool { return !live[p] }) {
		t.Fatalf("live files %v, want %v", live, want)
	}
	if got, want := tableRows(t, r, ns, tbl), formatRows(windowRow{10, jan(1, 0)}, windowRow{11, jan(1, 23)},
		windowRow{25, jan(2, 1)}, windowRow{26, jan(2, 2)}, windowRow{30, jan(3, 0)}, windowRow{31, time.Time{}}); !slices.Equal(got, want) {
		t.Fatalf("rows %v, want %v", got, want)
	}

	null := lkWrite(t, r, p, ns, tbl, icebergjob.WriteModeReplacePartitions, byDay, windowRow{32, time.Time{}})
	if live := livePaths(t, r, ns, tbl); len(live) != 4 || !live[null[0].Path] || !live[day1[0].Path] || !live[day2[0].Path] {
		t.Fatalf("live files %v after replacing the null partition", live)
	}
}

// Every transform's tuple must match the one a manifest read returns.
func TestIntegrationReplacePartitionsTransforms(t *testing.T) {
	fx := sharedFixture(t)
	r := resolver(t, fx)
	p := New(Config{})
	defer p.Close()
	const ns = "gw_replace_part"
	for name, fields := range map[string][]lakekeeper.PartitionField{
		"identity_bucket": {{SourceColumn: "d", Transform: "identity"}, {SourceColumn: "id", Transform: "bucket[4]"}},
		"identity_ts":     {{SourceColumn: "local", Transform: "identity"}, {SourceColumn: "ts", Transform: "identity"}},
		"truncate_hour":   {{SourceColumn: "id", Transform: "truncate[10]"}, {SourceColumn: "ts", Transform: "hour"}},
		"month_void":      {{SourceColumn: "ts", Transform: "month"}, {SourceColumn: "d", Transform: "void"}},
	} {
		t.Run(name, func(t *testing.T) {
			// Per transform the two rows are in different partitions, and
			// each write has one file per partition.
			a, b := windowRow{100, jan(5, 3)}, windowRow{207, time.Date(2026, 2, 6, 4, 0, 0, 0, time.UTC)}
			first := lkAppend(t, r, p, ns, name, fields, a, b)
			if len(first) != 2 {
				t.Fatalf("precondition: %d files, want 2", len(first))
			}
			second := lkWrite(t, r, p, ns, name, icebergjob.WriteModeReplacePartitions, fields, a)
			live := livePaths(t, r, ns, name)
			if len(live) != 2 || !live[second[0].Path] {
				t.Fatalf("live files %v, want %s and the file of row %d", live, second[0].Path, b.id)
			}
			if got, want := tableRows(t, r, ns, name), formatRows(a, b); !slices.Equal(got, want) {
				t.Fatalf("rows %v, want %v", got, want)
			}
		})
	}
}

// A run that reads a window and replaces the partitions it covers gives the
// same table when it runs again.
func TestIntegrationWindowReplacePartitionsRerun(t *testing.T) {
	fx := sharedFixture(t)
	r := resolver(t, fx)
	p := New(Config{})
	defer p.Close()
	ctx := context.Background()
	const ns, src, dst = "gw_replace_part", "rerun_src", "rerun_dst"
	byDay := []lakekeeper.PartitionField{{SourceColumn: "ts", Transform: "day"}}
	rowOf := func(id int64) windowRow { return windowRow{id, jan(int(id/10), int(id%10))} }
	var source []windowRow
	for day := int64(6); day <= 10; day++ {
		source = append(source, rowOf(day*10), rowOf(day*10+1))
	}
	lkAppend(t, r, p, ns, src, nil, append(source, windowRow{999, time.Time{}})...)
	old := lkAppend(t, r, p, ns, dst, byDay, rowOf(60), rowOf(75), rowOf(85), rowOf(95), windowRow{998, time.Time{}})

	run := func(n int) {
		srv, _ := startReadServer(t, fx, fmt.Sprintf("rerun%03d-window-replace", n),
			iospec.Input{Table: ns + "." + src, Read: &iospec.Read{Mode: iospec.ReadModeWindow, Column: "ts", Last: "2d"}},
			iospec.Output{Table: ns + "." + dst, Write: &iospec.Write{Mode: iospec.WriteModeReplacePartitions},
				PartitionBy: []iospec.PartitionField{{Column: "ts", Transform: "day"}}})
		var rows []windowRow
		for id := range serverReadIDs(t, srv, ns, src) {
			rows = append(rows, rowOf(id))
		}
		writeThroughServer(t, srv, dst, windowBatch(rows...))
	}
	want := formatRows(append([]windowRow{rowOf(60), rowOf(75), {998, time.Time{}}}, source[4:]...)...)
	for n := 1; n <= 2; n++ {
		run(n)
		if got := tableRows(t, r, ns, dst); !slices.Equal(got, want) {
			t.Fatalf("run %d: rows %v, want %v", n, got, want)
		}
	}
	kept := 0
	for path := range livePaths(t, r, ns, dst) {
		if slices.ContainsFunc(old, func(f datagateway.WrittenFile) bool { return f.Path == path }) {
			kept++
		}
	}
	if kept != 3 {
		t.Fatalf("%d of the old files live, want those of days 6 and 7 and the null one", kept)
	}

	// The same mode on an unpartitioned table is the user's error.
	srv, _ := startReadServer(t, fx, "rerun003-unpartitioned", iospec.Input{Table: ns + "." + dst},
		iospec.Output{Table: ns + "." + src, Write: &iospec.Write{Mode: iospec.WriteModeReplacePartitions},
			PartitionBy: []iospec.PartitionField{{Column: "ts", Transform: "day"}}})
	if _, err := srv.OpenWriter(ctx, &pb.OpenWriterRequest{Table: src, InputFormat: pb.DataFormat_FORMAT_ARROW_IPC}); err == nil {
		t.Fatal("OpenWriter accepted replace_partitions on an unpartitioned table")
	}
}

func writeThroughServer(t *testing.T, srv *datagateway.ServerV2, tbl string, rec arrow.RecordBatch) {
	t.Helper()
	uploadThroughServer(t, srv, tbl, rec)
	if commit, err := srv.Commit(context.Background(), &pb.CommitRequest{}); err != nil || !commit.Success {
		t.Fatalf("Commit = %+v, %v", commit, err)
	}
}

// uploadThroughServer writes rec through one closed writer, without a Commit.
func uploadThroughServer(t *testing.T, srv *datagateway.ServerV2, tbl string, rec arrow.RecordBatch) {
	t.Helper()
	defer rec.Release()
	ctx := context.Background()
	open, err := srv.OpenWriter(ctx, &pb.OpenWriterRequest{Table: tbl, InputFormat: pb.DataFormat_FORMAT_ARROW_IPC})
	if err != nil {
		t.Fatalf("OpenWriter: %v", err)
	}
	resp, err := http.Post(open.HttpEndpoint, "application/vnd.apache.arrow.stream", bytes.NewReader(serverIPCBytes(t, rec)))
	if err != nil {
		t.Fatal(err)
	}
	msg, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("write: HTTP %d: %s", resp.StatusCode, msg)
	}
	if _, err := srv.CloseWriter(ctx, &pb.CloseWriterRequest{WriterId: open.WriterId}); err != nil {
		t.Fatalf("CloseWriter: %v", err)
	}
}
