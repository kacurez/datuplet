package goplane

import (
	"context"
	"fmt"
	"testing"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"

	"github.com/datuplet/datuplet/pkg/datagateway/lakekeeper"
	"github.com/datuplet/datuplet/pkg/icebergjob"
)

// The scan plans a large file as several tasks. A compaction takes all of them or
// none: it removes the whole file.
func TestCompactSplitFile(t *testing.T) {
	for _, files := range []int{1, 0} { // 0 is the default
		t.Run(fmt.Sprint("at most ", files), func(t *testing.T) {
			pt := newPartTable(t, eventSchema)
			txn := pt.tbl.NewTransaction()
			if err := txn.SetProperties(iceberg.Properties{table.ReadSplitTargetSizeKey: "1"}); err != nil {
				t.Fatal(err)
			}
			if _, err := txn.Commit(context.Background()); err != nil {
				t.Fatal(err)
			}
			pt.tbl = pt.reload()
			var rows, want []evRow
			for id := range int64(400) {
				rows = append(rows, evRow{id, "a", id})
			}
			spec := pt.spec()
			spec.RowGroupRows = 100
			pt.commit(pt.write(spec, events(rows...)), icebergjob.WriteModeAppend)
			tasks, err := pt.reload().Scan().PlanFiles(context.Background())
			if err != nil || len(tasks) < 2 {
				t.Fatalf("precondition: %d tasks for one file, %v", len(tasks), err)
			}
			pt.upsert([]string{"id"}, events(evRow{5, "a", 1000}, evRow{350, "a", 1000}))
			for _, r := range rows {
				if r.id == 5 || r.id == 350 {
					r.ts = 1000
				}
				want = append(want, r)
			}
			pt.checkRows("upserted", want...)
			res := pt.compact(icebergjob.CompactOpts{MaxInputFiles: files, TargetFileSizeBytes: 1})
			if res.Status != icebergjob.CompactCompacted || res.FilesBefore != 2 || res.FilesRemoved != 1 {
				t.Errorf("CompactTable = %+v", res)
			}
			pt.checkRows("compacted", want...)
			pt.files(0)
		})
	}
}

// Files with deletes come first within the cap on the input files, and need no
// others to be rewritten: the deletes would stay for ever.
func TestCompactCapKeepsDeletesFirst(t *testing.T) {
	pt := newPartTable(t, eventSchema)
	var want []evRow
	for id := range int64(6) {
		pt.appendRows(evRow{10 * id, "a", 0}, evRow{10*id + 1, "a", 0})
		want = append(want, evRow{10*id + 1, "a", 0})
	}
	pt.upsert([]string{"id"}, events(evRow{20, "a", 1}, evRow{30, "a", 1})) // of two files in one bin of 7
	want = append(want, evRow{0, "a", 0}, evRow{10, "a", 0}, evRow{20, "a", 1}, evRow{30, "a", 1}, evRow{40, "a", 0}, evRow{50, "a", 0})
	for run, pending := range []int64{2, 0} {
		res := pt.compact(icebergjob.CompactOpts{MaxInputFiles: 1})
		if res.Status != icebergjob.CompactCompacted || res.FilesRemoved != 1 || res.Groups != 1 {
			t.Fatalf("run %d = %+v", run, res)
		}
		pt.checkRows(fmt.Sprint("run ", run), want...)
		pt.files(pending)
	}
	if res := pt.compact(icebergjob.CompactOpts{MaxInputFiles: 1}); res.Status != icebergjob.CompactNothingToDo {
		t.Errorf("without deletes = %+v", res)
	}
}

// Files with deletes come first within the cap across all groups: files without
// any only get what the ones with deletes leave.
func TestCompactCapReservesForDeletesOfAllGroups(t *testing.T) {
	pt := newPartTable(t, eventSchema, lakekeeper.PartitionField{SourceColumn: "name", Transform: "identity"})
	for _, name := range []string{"a", "b"} {
		pt.appendRows(evRow{1, name, 0})
		pt.appendRows(evRow{2, name, 0}, evRow{3, name, 0})
	}
	pt.upsert(nameKey, events(evRow{2, "a", 1}, evRow{2, "b", 1})) // of one of the files of each
	want := []evRow{{1, "a", 0}, {2, "a", 1}, {3, "a", 0}, {1, "b", 0}, {2, "b", 1}, {3, "b", 0}}
	res := pt.compact(icebergjob.CompactOpts{MaxInputFiles: 2})
	if res.Status != icebergjob.CompactCompacted || res.Groups != 2 || res.FilesRemoved != 2 || res.FilesDeferred != 4 {
		t.Errorf("CompactTable = %+v", res)
	}
	pt.checkRows("compacted", want...)
	pt.files(0)
}
