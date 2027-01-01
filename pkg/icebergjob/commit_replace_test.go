package icebergjob

import (
	"context"
	"iter"
	"slices"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	icebergtable "github.com/apache/iceberg-go/table"
)

func mustLoad(t *testing.T, cat catalog.Catalog, ident icebergtable.Identifier) *icebergtable.Table {
	t.Helper()
	tbl, err := cat.LoadTable(context.Background(), ident)
	if err != nil {
		t.Fatal(err)
	}
	return tbl
}

// scanIDs returns the ids of tbl's current rows, deletes applied.
func scanIDs(t *testing.T, tbl *icebergtable.Table, opts ...icebergtable.ScanOption) []int64 {
	t.Helper()
	at, err := tbl.Scan(opts...).ToArrowTable(context.Background())
	if err != nil {
		t.Fatalf("scan: %v", err)
	}
	defer at.Release()
	var ids []int64
	for _, ch := range at.Column(0).Data().Chunks() {
		ids = append(ids, ch.(*array.Int64).Int64Values()...)
	}
	slices.Sort(ids)
	return ids
}

// equalityDelete commits an equality delete file for the row (id, name).
func equalityDelete(t *testing.T, cat catalog.Catalog, ident icebergtable.Identifier, id int64, name string) {
	t.Helper()
	ctx := context.Background()
	b := array.NewRecordBuilder(memory.DefaultAllocator, partArrowSchema)
	defer b.Release()
	b.Field(0).(*array.Int64Builder).Append(id)
	b.Field(1).(*array.StringBuilder).Append(name)
	rec := b.NewRecordBatch()
	defer rec.Release()
	var recs iter.Seq2[arrow.RecordBatch, error] = func(yield func(arrow.RecordBatch, error) bool) { yield(rec, nil) }

	txn := mustLoad(t, cat, ident).NewTransaction()
	files, err := txn.WriteEqualityDeletes(ctx, []int{1, 2}, recs)
	if err != nil {
		t.Fatalf("WriteEqualityDeletes: %v", err)
	}
	if err := txn.NewRowDelta(nil).AddDeletes(files...).Commit(ctx); err != nil {
		t.Fatalf("RowDelta: %v", err)
	}
	if _, err := txn.Commit(ctx); err != nil {
		t.Fatalf("commit equality delete: %v", err)
	}
}

// positionDelete deletes the row id with a position delete file (v2) or a
// deletion vector (v3).
func positionDelete(t *testing.T, cat catalog.Catalog, ident icebergtable.Identifier, id int64) {
	t.Helper()
	ctx := context.Background()
	txn := mustLoad(t, cat, ident).NewTransaction()
	if err := txn.Delete(ctx, iceberg.EqualTo(iceberg.Reference("id"), id), nil); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if _, err := txn.Commit(ctx); err != nil {
		t.Fatalf("commit delete: %v", err)
	}
}

func liveCounts(t *testing.T, tbl *icebergtable.Table) (data, deletes int) {
	t.Helper()
	d, del, err := currentSnapshotFiles(context.Background(), tbl)
	if err != nil {
		t.Fatal(err)
	}
	return len(d), len(del)
}

// checkReplace runs FULL_LOADs against ident, whose files write creates:
// with rows, over delete files, without rows, and without rows again.
func checkReplace(t *testing.T, cat catalog.Catalog, ident icebergtable.Identifier, partitioned bool, write func(file string, ids []int64, name string) string) {
	t.Helper()
	ctx := context.Background()
	commit := func(mode WriteMode, key, name string, paths ...string) *CommitResult {
		t.Helper()
		var part *PartitionedFiles
		if partitioned && len(paths) > 0 {
			part = &PartitionedFiles{SpecID: mustLoad(t, cat, ident).Metadata().DefaultPartitionSpec(),
				Tuples: tuples(name).Tuples}
		}
		res, err := CommitTableFiles(ctx, cat, ident, paths, part, mode, nil, key)
		if err != nil {
			t.Fatalf("%s %s: %v", mode, key, err)
		}
		return res
	}

	if res := commit(WriteModeFullLoad, "", ""); res.SnapshotIDAfter != "" || mustLoad(t, cat, ident).CurrentSnapshot() != nil {
		t.Fatalf("empty FULL_LOAD without a key of a table without snapshots = %+v, want no snapshot", res)
	}

	commit(WriteModeAppend, "seed", "a", write("name=a/seed.parquet", []int64{1, 2, 3, 4}, "a"))
	positionDelete(t, cat, ident, 2)
	equalityDelete(t, cat, ident, 3, "a")
	tbl := mustLoad(t, cat, ident)
	if _, deletes := liveCounts(t, tbl); deletes != 2 || !slices.Equal(scanIDs(t, tbl), []int64{1, 4}) {
		t.Fatalf("setup: %d delete files, rows %v; want 2 and [1 4]", deletes, scanIDs(t, tbl))
	}
	next := tbl.Metadata().NextRowID()

	// Rows 2 and 3 are written again: a surviving delete could hide them.
	commit(WriteModeFullLoad, "rows", "a", write("name=a/rows.parquet", []int64{2, 3, 9}, "a"))
	tbl = mustLoad(t, cat, ident)
	if data, deletes := liveCounts(t, tbl); data != 1 || deletes != 0 || !slices.Equal(scanIDs(t, tbl), []int64{2, 3, 9}) {
		t.Fatalf("after replace: %d data and %d delete files, rows %v", data, deletes, scanIDs(t, tbl))
	}
	if tbl.Metadata().Version() >= 3 {
		checkLineage(t, tbl, next, 3, next+3)
	}

	equalityDelete(t, cat, ident, 9, "a")
	empty := commit(WriteModeFullLoad, "empty", "")
	tbl = mustLoad(t, cat, ident)
	if data, deletes := liveCounts(t, tbl); data != 0 || deletes != 0 || len(scanIDs(t, tbl)) != 0 {
		t.Fatalf("after empty replace: %d data and %d delete files", data, deletes)
	}
	if empty.SnapshotIDAfter == "" || findSnapshotByCommitKey(tbl, "empty") != empty.SnapshotIDAfter {
		t.Fatalf("empty replace = %+v, want a snapshot with its commit key", empty)
	}

	// The key wins over the table's state: a retry must not remove later rows.
	commit(WriteModeAppend, "later", "b", write("name=b/later.parquet", []int64{7}, "b"))
	if res := commit(WriteModeFullLoad, "empty", ""); !res.IdempotencyHit || res.SnapshotIDAfter != empty.SnapshotIDAfter {
		t.Fatalf("retry = %+v, want an idempotency hit on %s", res, empty.SnapshotIDAfter)
	}
	if got := scanIDs(t, mustLoad(t, cat, ident)); !slices.Equal(got, []int64{7}) {
		t.Fatalf("rows after retry = %v, want [7]", got)
	}

	commit(WriteModeFullLoad, "empty-2", "")
	n := len(mustLoad(t, cat, ident).Metadata().Snapshots())
	if res := commit(WriteModeFullLoad, "", ""); res.SnapshotIDAfter != "" || res.IdempotencyHit {
		t.Fatalf("replace of an empty table without a key = %+v, want no snapshot", res)
	}
	if got := len(mustLoad(t, cat, ident).Metadata().Snapshots()); got != n {
		t.Fatalf("%d snapshots after replacing an empty table, want %d", got, n)
	}
}

// TestFullLoadReplacesEverything: FULL_LOAD leaves only its own files, no
// delete files, and an empty table when it has none.
func TestFullLoadReplacesEverything(t *testing.T) {
	for _, version := range []string{"2", "3"} {
		for _, partitioned := range []bool{false, true} {
			name := "v" + version + map[bool]string{false: "_unpart", true: "_part"}[partitioned]
			t.Run(name, func(t *testing.T) {
				fx := newCommitSharedFixture(t, icebergtable.Identifier{"ns1", "base"})
				ident := partTable(t, fx, name, partitioned, iceberg.Properties{
					icebergtable.PropertyFormatVersion: version,
					icebergtable.CommitNumRetriesKey:   "0",
					icebergtable.WriteDeleteModeKey:    icebergtable.WriteModeMergeOnRead,
				})
				checkReplace(t, fx.cat, ident, partitioned, func(file string, ids []int64, name string) string {
					return writeRows(t, fx, ident, file, ids, name)
				})
			})
		}
	}
}
