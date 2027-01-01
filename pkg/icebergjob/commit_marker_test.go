package icebergjob

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	icebergtable "github.com/apache/iceberg-go/table"
)

// checkMarker: an empty FULL_LOAD of an empty table is found by its key. A
// gateway that makes the same commit again, however late, must not remove the
// rows another writer appended meanwhile.
func checkMarker(t *testing.T, cat catalog.Catalog, ident icebergtable.Identifier, part *PartitionedFiles, add func()) {
	t.Helper()
	ctx := context.Background()
	replace := func(key string, part *PartitionedFiles) *CommitResult {
		t.Helper()
		res, err := CommitTableFiles(ctx, cat, ident, nil, part, WriteModeFullLoad, nil, key)
		if err != nil {
			t.Fatalf("empty replace %s: %v", key, err)
		}
		return res
	}
	for _, key := range []string{"no-snapshot", "empty-snapshot"} {
		before := len(mustLoad(t, cat, ident).Metadata().Snapshots())
		first := replace(key, nil)
		tbl := mustLoad(t, cat, ident)
		if first.SnapshotIDAfter == "" || first.IdempotencyHit || findSnapshotByCommitKey(tbl, key) != first.SnapshotIDAfter ||
			len(tbl.Metadata().Snapshots()) != before+1 {
			t.Fatalf("%s: %+v, want a snapshot with the key", key, first)
		}
		if data, deletes := liveCounts(t, tbl); data+deletes != 0 || len(scanIDs(t, tbl)) != 0 {
			t.Fatalf("%s: %d data and %d delete files", key, data, deletes)
		}
	}
	add()
	want := scanIDs(t, mustLoad(t, cat, ident))
	for _, key := range []string{"no-snapshot", "empty-snapshot"} {
		if late := replace(key, nil); !late.IdempotencyHit || late.SnapshotIDAfter == "" {
			t.Errorf("%s made again: %+v, want an idempotency hit", key, late)
		}
	}
	if got := scanIDs(t, mustLoad(t, cat, ident)); len(want) == 0 || !slices.Equal(got, want) {
		t.Errorf("rows = %v, want %v", got, want)
	}

	// So is one that changes only the layout, in the same catalog commit.
	replace("empty", nil)
	if res := replace("layout", part); !res.LayoutChanged || res.SnapshotIDAfter == "" {
		t.Errorf("layout change = %+v", res)
	}
	add()
	if res := replace("layout", part); !res.IdempotencyHit {
		t.Errorf("layout change made again = %+v", res)
	}
	if got := scanIDs(t, mustLoad(t, cat, ident)); !slices.Equal(got, want) {
		t.Errorf("rows = %v, want %v", got, want)
	}
}

func TestEmptyReplaceLeavesItsKey(t *testing.T) {
	for _, version := range []string{"2", "3"} {
		t.Run("v"+version, func(t *testing.T) {
			fx := newCommitSharedFixture(t, icebergtable.Identifier{"ns1", "base"})
			ident := partTable(t, fx, "marker", false, iceberg.Properties{icebergtable.PropertyFormatVersion: version, icebergtable.CommitNumRetriesKey: "0"})
			checkMarkerAppending(t, fx.cat, ident, func(file string, ids []int64, name string) string {
				return writeRows(t, fx, ident, file, ids, name)
			})
		})
	}
}

func checkMarkerAppending(t *testing.T, cat catalog.Catalog, ident icebergtable.Identifier, write func(string, []int64, string) string) {
	t.Helper()
	n := 0
	checkMarker(t, cat, ident, &PartitionedFiles{Layout: &Layout{SortOrder: sortedBy(t, 1), DeclaresOrder: true}}, func() {
		n++
		key := string(rune('a' + n))
		tbl := mustLoad(t, cat, ident)
		part := &PartitionedFiles{SpecID: tbl.Metadata().DefaultPartitionSpec()}
		if _, err := CommitTableFiles(context.Background(), cat, ident, []string{write(key+".parquet", []int64{1, 2}, "a")}, part, WriteModeAppend, nil, key); err != nil {
			t.Fatal(err)
		}
	})
}

func addColumn(t *testing.T, cat catalog.Catalog, ident icebergtable.Identifier, name string) {
	t.Helper()
	ctx := context.Background()
	txn := mustLoad(t, cat, ident).NewTransaction()
	if err := txn.UpdateSchema(true, false).AddColumn([]string{name}, iceberg.PrimitiveTypes.String, "", false, nil).Commit(); err != nil {
		t.Fatal(err)
	}
	if _, err := txn.Commit(ctx); err != nil {
		t.Fatal(err)
	}
}

// checkSchemaCondition: a commit prepared for another schema than the table's is
// not made, not even an empty replace, also when the schema changes between the
// attempt's load and its commit. The key still answers first.
func checkSchemaCondition(t *testing.T, cat catalog.Catalog, ident icebergtable.Identifier, write func(string, []int64, string) string) {
	t.Helper()
	ctx := context.Background()
	schemaID := mustLoad(t, cat, ident).Schema().ID
	flat := &PartitionedFiles{SpecID: mustLoad(t, cat, ident).Metadata().DefaultPartitionSpec()}
	seed := []string{write("seed.parquet", []int64{1, 2}, "a")}
	if _, err := CommitTableFiles(ctx, cat, ident, seed, flat, WriteModeAppend, nil, "seed", WithSchemaID(schemaID)); err != nil {
		t.Fatal(err)
	}

	racing := &unknownCatalog{Catalog: cat, before: func(n int) {
		if n == 1 {
			addColumn(t, cat, ident, "raced")
		}
	}}
	_, err := CommitTableFiles(ctx, racing, ident, nil, nil, WriteModeFullLoad, nil, "raced", WithSchemaID(schemaID))
	if !IsNotApplicable(err) || !strings.Contains(err.Error(), "schema") || racing.commits != 1 {
		t.Errorf("schema changed during the commit: %v after %d commits", err, racing.commits)
	}
	for mode, paths := range map[WriteMode][]string{WriteModeFullLoad: nil, WriteModeAppend: {write("late.parquet", []int64{3}, "a")}} {
		if _, err := CommitTableFiles(ctx, cat, ident, paths, flat, mode, nil, "late", WithSchemaID(schemaID)); !IsNotApplicable(err) {
			t.Errorf("%s for an old schema: %v", mode, err)
		}
	}
	if res, err := CommitTableFiles(ctx, cat, ident, seed, flat, WriteModeAppend, nil, "seed", WithSchemaID(schemaID)); err != nil || !res.IdempotencyHit {
		t.Errorf("a commit made before the change = %+v, %v; want an idempotency hit", res, err)
	}
	if got := scanIDs(t, mustLoad(t, cat, ident)); !slices.Equal(got, []int64{1, 2}) {
		t.Errorf("rows = %v, want [1 2]", got)
	}
}

func TestCommitForAnotherSchema(t *testing.T) {
	fx := newCommitSharedFixture(t, icebergtable.Identifier{"ns1", "base"})
	ident := partTable(t, fx, "schema", false, iceberg.Properties{icebergtable.CommitNumRetriesKey: "0"})
	checkSchemaCondition(t, fx.cat, ident, func(file string, ids []int64, name string) string { return writeRows(t, fx, ident, file, ids, name) })
}

// BeforeCommit is asked right before every attempt's commit and can stop it.
func TestBeforeCommit(t *testing.T) {
	ctx := context.Background()
	ident := icebergtable.Identifier{"ns1", "before"}
	fx := newCommitSharedFixture(t, ident)
	path := []string{fx.writeParquet("data/a.parquet", 1)}
	stale := errors.New("a later attempt took over")
	calls, failAt := 0, 2
	cat := &raceCatalog{Catalog: fx.cat, race: func() { // answers the first commit with a conflict
		if calls != 1 {
			t.Errorf("%d calls before the first commit", calls)
		}
	}}
	before := BeforeCommit(func(context.Context) error {
		if calls++; calls == failAt {
			return stale
		}
		return nil
	})
	if _, err := CommitTableFiles(ctx, cat, ident, path, nil, WriteModeAppend, nil, "k", before); !errors.Is(err, stale) || IsNotApplicable(err) || cat.commits != 1 {
		t.Errorf("err = %v after %d commits, want the error of the second call", err, cat.commits)
	}
	if mustLoad(t, fx.cat, ident).CurrentSnapshot() != nil {
		t.Error("the commit was made")
	}
	failAt = 0
	if _, err := CommitTableFiles(ctx, fx.cat, ident, path, nil, WriteModeAppend, nil, "k", before); err != nil {
		t.Fatal(err)
	}
	// Nothing is asked for a commit that is found by its key.
	n := calls
	if res, err := CommitTableFiles(ctx, fx.cat, ident, path, nil, WriteModeAppend, nil, "k", before); err != nil || !res.IdempotencyHit || calls != n {
		t.Errorf("repeated = %+v, %v, %d calls more", res, err, calls-n)
	}
}
