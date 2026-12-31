package icebergjob

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	icebergtable "github.com/apache/iceberg-go/table"
)

var (
	layoutByName = iceberg.PartitionField{SourceIDs: []int{2}, Name: "n", Transform: iceberg.IdentityTransform{}}
	layoutByTens = iceberg.PartitionField{SourceIDs: []int{1}, Name: "t", Transform: iceberg.TruncateTransform{Width: 10}}
	layoutVoid   = iceberg.PartitionField{SourceIDs: []int{2}, Name: "v", Transform: iceberg.VoidTransform{}}
)

// layoutRows is one file: rows of one name and one ten of ids.
type layoutRows struct {
	name string
	ids  []int64
}

// layoutJob plans, like OpenWriter, the change of ident to fields and writes
// files for it.
func layoutJob(t *testing.T, cat catalog.Catalog, ident icebergtable.Identifier, write func(file string, ids []int64, name string) string,
	key string, fields []iceberg.PartitionField, files ...layoutRows) ([]string, *PartitionedFiles) {
	t.Helper()
	layout := &Layout{PartitionSpec: iceberg.NewPartitionSpec(fields...)}
	_, staged, err := layout.Stage(mustLoad(t, cat, ident))
	if err != nil {
		t.Fatalf("%s: Stage: %v", key, err)
	}
	layout.PartitionSpec = staged.Spec()
	part := &PartitionedFiles{SpecID: layout.PartitionSpec.ID(), Layout: layout}
	var paths []string
	for i, f := range files {
		tuple := map[int]any{}
		for _, field := range layout.PartitionSpec.Fields() {
			switch field.Transform.(type) {
			case iceberg.IdentityTransform:
				tuple[field.FieldID] = f.name
			case iceberg.TruncateTransform:
				tuple[field.FieldID] = f.ids[0] / 10 * 10
			default:
				tuple[field.FieldID] = nil
			}
		}
		paths = append(paths, write(fmt.Sprintf("%s-%d.parquet", key, i), f.ids, f.name))
		part.Tuples = append(part.Tuples, tuple)
	}
	return paths, part
}

// checkLayout checks that the table's default spec is fields, in order, that
// its live files are all under it, and its rows.
func checkLayout(t *testing.T, tbl *icebergtable.Table, step string, fields []iceberg.PartitionField, want []int64) {
	t.Helper()
	spec := tbl.Spec()
	if got := specFields(spec); !slices.EqualFunc(got, fields, samePartitionField) {
		t.Fatalf("%s: spec %v, want fields %v", step, spec, fields)
	}
	data, deletes, err := currentSnapshotFiles(context.Background(), tbl)
	if err != nil {
		t.Fatal(err)
	}
	if len(deletes) != 0 {
		t.Fatalf("%s: %d delete files left", step, len(deletes))
	}
	for _, f := range data {
		if int(f.SpecID()) != spec.ID() || len(f.Partition()) != spec.NumFields() {
			t.Fatalf("%s: file %s has spec %d and tuple %v, want spec %d", step, f.FilePath(), f.SpecID(), f.Partition(), spec.ID())
		}
	}
	if got := scanIDs(t, tbl); !slices.Equal(got, want) {
		t.Fatalf("%s: rows %v, want %v", step, got, want)
	}
}

// checkLayoutChange takes ident, an unpartitioned v3 table without snapshots,
// through layouts, one FULL_LOAD each.
func checkLayoutChange(t *testing.T, cat catalog.Catalog, ident icebergtable.Identifier, write func(file string, ids []int64, name string) string) {
	t.Helper()
	ctx := context.Background()
	seed := write("seed.parquet", []int64{1, 2, 3}, "a")
	if _, err := CommitTableFiles(ctx, cat, ident, []string{seed}, nil, WriteModeAppend, nil, "seed"); err != nil {
		t.Fatal(err)
	}
	equalityDelete(t, cat, ident, 2, "a")

	type fields = []iceberg.PartitionField
	history := map[int64][]int64{mustLoad(t, cat, ident).CurrentSnapshot().SnapshotID: {1, 3}}
	for i, step := range []struct {
		name   string
		fields fields
		files  []layoutRows
	}{
		{"partition", fields{layoutByName}, []layoutRows{{"a", []int64{1, 2}}, {"b", []int64{3}}}},
		{"field in front", fields{layoutByTens, layoutByName}, []layoutRows{{"a", []int64{1, 2}}, {"a", []int64{11}}, {"b", []int64{12}}}},
		{"reorder", fields{layoutByName, layoutByTens}, []layoutRows{{"a", []int64{4}}, {"b", []int64{25}}}},
		{"same layout", fields{layoutByName, layoutByTens}, []layoutRows{{"a", []int64{5}}}},
		{"unpartition with void", fields{layoutVoid}, []layoutRows{{"a", []int64{6, 7}}}},
		{"back to an old layout", fields{layoutByName}, []layoutRows{{"c", []int64{8}}}},
		{"no rows", fields{layoutByTens}, nil},
		{"no rows into an empty table", fields{layoutByName}, nil},
		{"rows into an empty table", fields{layoutByTens}, []layoutRows{{"a", []int64{31, 32}}}},
	} {
		before := mustLoad(t, cat, ident)
		key := fmt.Sprintf("step%d", i)
		paths, part := layoutJob(t, cat, ident, write, key, step.fields, step.files...)
		counted := &raceCatalog{Catalog: cat}
		res, err := CommitTableFiles(ctx, counted, ident, paths, part, WriteModeFullLoad, nil, key)
		if err != nil {
			t.Fatalf("%s: %v", step.name, err)
		}
		if counted.commits != 1 {
			t.Fatalf("%s: %d catalog commits, want 1", step.name, counted.commits)
		}
		if res.LayoutChanged != (step.name != "same layout") {
			t.Fatalf("%s: LayoutChanged = %v", step.name, res.LayoutChanged)
		}
		var ids []int64
		for _, f := range step.files {
			ids = append(ids, f.ids...)
		}
		slices.Sort(ids)
		tbl := mustLoad(t, cat, ident)
		checkLayout(t, tbl, step.name, step.fields, ids)
		if len(ids) > 0 {
			next := before.Metadata().NextRowID()
			checkLineage(t, tbl, next, int64(len(ids)), next+int64(len(ids)))
		}
		for id, want := range history {
			at, err := tbl.Scan(icebergtable.WithSnapshotID(id)).ToArrowTable(ctx)
			if err != nil {
				t.Fatalf("%s: read old snapshot: %v", step.name, err)
			}
			if at.NumRows() != int64(len(want)) {
				t.Fatalf("%s: old snapshot has %d rows, want %v", step.name, at.NumRows(), want)
			}
			at.Release()
		}
		history[tbl.CurrentSnapshot().SnapshotID] = ids
	}

	// The next write uses the new layout.
	paths, part := layoutJob(t, cat, ident, write, "after", fields{layoutByTens}, layoutRows{"b", []int64{41}})
	part.Layout = nil
	if _, err := CommitTableFiles(ctx, cat, ident, paths, part, WriteModeAppend, nil, "after"); err != nil {
		t.Fatal(err)
	}
	checkLayout(t, mustLoad(t, cat, ident), "append", fields{layoutByTens}, []int64{31, 32, 41})
}

// checkSortOrderChange changes the sort order of ident, an unpartitioned v3
// table, with and without the partitioning, against a commit that adds another
// sort order first.
func checkSortOrderChange(t *testing.T, cat catalog.Catalog, ident icebergtable.Identifier, write func(file string, ids []int64, name string) string) {
	t.Helper()
	ctx := context.Background()
	by := func(column int) *icebergtable.SortOrder {
		order, err := icebergtable.NewSortOrder(1, []icebergtable.SortField{{SourceIDs: []int{column}, Transform: iceberg.IdentityTransform{},
			Direction: icebergtable.SortASC, NullOrder: icebergtable.NullsFirst}})
		if err != nil {
			t.Fatal(err)
		}
		return &order
	}
	replace := func(cat catalog.Catalog, key string, order *icebergtable.SortOrder, fields []iceberg.PartitionField, files ...layoutRows) {
		t.Helper()
		paths, part := layoutJob(t, cat, ident, write, key, fields, files...)
		part.Layout.SortOrder = order
		_, staged, err := part.Layout.Stage(mustLoad(t, cat, ident))
		if err != nil {
			t.Fatal(err)
		}
		for i := range files { // every second file is not sorted
			part.SortOrderIDs = append(part.SortOrderIDs, (i+1)%2*staged.Metadata().DefaultSortOrder())
		}
		res, err := CommitTableFiles(ctx, cat, ident, paths, part, WriteModeFullLoad, nil, key)
		if err != nil {
			t.Fatalf("%s: %v", key, err)
		}
		if !res.LayoutChanged {
			t.Fatalf("%s: LayoutChanged is false", key)
		}
	}
	check := func(step string, column int, fields []iceberg.PartitionField, ids ...int64) {
		t.Helper()
		tbl := mustLoad(t, cat, ident)
		checkLayout(t, tbl, step, fields, ids)
		order := tbl.SortOrder()
		if order.Len() != 1 || order.Field(0).SourceID() != column {
			t.Fatalf("%s: sort order %s, want column %d", step, order, column)
		}
		data, _, err := currentSnapshotFiles(ctx, tbl)
		if err != nil {
			t.Fatal(err)
		}
		for _, f := range data {
			want := order.OrderID()
			if strings.HasSuffix(f.FilePath(), "-1.parquet") {
				want = 0
			}
			got := 0
			if id := f.SortOrderID(); id != nil {
				got = *id
			}
			if got != want {
				t.Fatalf("%s: %s has sort order id %d, want %d", step, f.FilePath(), got, want)
			}
		}
	}
	replace(cat, "order", by(1), nil, layoutRows{"a", []int64{1, 2}}, layoutRows{"a", []int64{4, 3}})
	check("order", 1, nil, 1, 2, 3, 4)
	race := &raceCatalog{Catalog: cat, race: func() { replace(cat, "theirs", by(2), nil, layoutRows{"b", []int64{99}}) }}
	both := []iceberg.PartitionField{layoutByName}
	replace(race, "both", by(2), both, layoutRows{"a", []int64{5}})
	check("race for the same order", 2, both, 5)
	replace(cat, "back", by(1), both, layoutRows{"a", []int64{6}}, layoutRows{"b", []int64{7}})
	check("an old order", 1, both, 6, 7)

	// An append names the order its files follow.
	paths, part := layoutJob(t, cat, ident, write, "append", both, layoutRows{"c", []int64{8}})
	tbl := mustLoad(t, cat, ident)
	part.Layout, part.SortOrderIDs = nil, []int{tbl.Metadata().DefaultSortOrder()}
	if _, err := CommitTableFiles(ctx, cat, ident, paths, part, WriteModeAppend, nil, "append"); err != nil {
		t.Fatal(err)
	}
	check("append", 1, both, 6, 7, 8)
}

// checkLayoutRace changes the layout of ident, which has never been
// partitioned, against a commit that changes it to another one first. Then the
// new field gets another id than planned.
func checkLayoutRace(t *testing.T, cat catalog.Catalog, ident icebergtable.Identifier, write func(file string, ids []int64, name string) string) {
	t.Helper()
	ctx := context.Background()
	paths, part := layoutJob(t, cat, ident, write, "ours", []iceberg.PartitionField{layoutByTens}, layoutRows{"a", []int64{1, 2}}, layoutRows{"a", []int64{11}})
	planned := part.Layout.PartitionSpec.Field(0).FieldID
	race := &raceCatalog{Catalog: cat, race: func() {
		p, theirs := layoutJob(t, cat, ident, write, "theirs", []iceberg.PartitionField{layoutByName}, layoutRows{"b", []int64{99}})
		if _, err := CommitTableFiles(ctx, cat, ident, p, theirs, WriteModeFullLoad, nil, "theirs"); err != nil {
			t.Fatal(err)
		}
	}}
	if _, err := CommitTableFiles(ctx, race, ident, paths, part, WriteModeFullLoad, nil, "ours"); err != nil {
		t.Fatal(err)
	}
	tbl := mustLoad(t, cat, ident)
	checkLayout(t, tbl, "race", []iceberg.PartitionField{layoutByTens}, []int64{1, 2, 11})
	checkLineage(t, tbl, 1, 3, 4)
	spec := tbl.Spec()
	id := spec.Field(0).FieldID
	if id == planned || race.commits != 2 {
		t.Fatalf("field id %d, planned %d, %d commits; want another id after one retry", id, planned, race.commits)
	}
	data, _, err := currentSnapshotFiles(ctx, tbl)
	if err != nil {
		t.Fatal(err)
	}
	var values []string
	for _, f := range data {
		values = append(values, fmt.Sprint(f.Partition()[id]))
	}
	if slices.Sort(values); !slices.Equal(values, []string{"0", "10"}) {
		t.Fatalf("partition values %v, want 0 and 10", values)
	}
}

func TestLayoutChange(t *testing.T) {
	fx := newCommitSharedFixture(t, icebergtable.Identifier{"ns1", "base"})
	for name, check := range map[string]func(*testing.T, catalog.Catalog, icebergtable.Identifier, func(string, []int64, string) string){
		"chain": checkLayoutChange, "race": checkLayoutRace, "order": checkSortOrderChange,
	} {
		t.Run(name, func(t *testing.T) {
			ident := partTable(t, fx, name, false, v3Props)
			check(t, fx.cat, ident, func(file string, ids []int64, name string) string { return writeRows(t, fx, ident, file, ids, name) })
		})
	}
}

// A sorted file of an unpartitioned v3 table commits whatever the table's
// commit.retry.num-retries: another engine may have created the table.
func TestSortedAppendUnpartitioned(t *testing.T) {
	fx := newCommitSharedFixture(t, icebergtable.Identifier{"ns1", "base"})
	ident := partTable(t, fx, "sorted", false, iceberg.Properties{icebergtable.PropertyFormatVersion: "3", icebergtable.CommitNumRetriesKey: "4"})
	race := &raceCatalog{Catalog: fx.cat, race: func() {
		if _, err := CommitTableFiles(context.Background(), fx.cat, ident, []string{writeRows(t, fx, ident, "theirs.parquet", []int64{9}, "b")}, nil, WriteModeAppend, nil, "theirs"); err != nil {
			t.Fatal(err)
		}
	}}
	part := &PartitionedFiles{Tuples: []map[int]any{nil}, SortOrderIDs: []int{0}}
	if _, err := CommitTableFiles(context.Background(), race, ident, []string{writeRows(t, fx, ident, "ours.parquet", []int64{1, 2}, "a")}, part, WriteModeAppend, nil, "ours"); err != nil {
		t.Fatal(err)
	}
	tbl := mustLoad(t, fx.cat, ident)
	checkLineage(t, tbl, 1, 2, 3)
	if race.commits != 2 {
		t.Errorf("%d commits, want a retry", race.commits)
	}
}

// Only FULL_LOAD rewrites every file, and a table recreated without a
// partition column cannot take the layout.
func TestLayoutChangeRefused(t *testing.T) {
	fx := newCommitSharedFixture(t, icebergtable.Identifier{"ns1", "base"})
	ident := partTable(t, fx, "refused", false, v3Props)
	write := func(file string, ids []int64, name string) string { return writeRows(t, fx, ident, file, ids, name) }
	paths, part := layoutJob(t, fx.cat, ident, write, "k", []iceberg.PartitionField{layoutByName}, layoutRows{"a", []int64{1}})
	for _, mode := range []WriteMode{WriteModeAppend, WriteModeReplacePartitions} {
		if _, err := CommitTableFiles(context.Background(), fx.cat, ident, paths, part, mode, nil, "k"); err == nil || !strings.Contains(err.Error(), "only FULL_LOAD changes a table's layout") {
			t.Errorf("%s: err = %v", mode, err)
		}
	}
	missing := &Layout{PartitionSpec: iceberg.NewPartitionSpec(iceberg.PartitionField{SourceIDs: []int{9}, Name: "x", Transform: iceberg.IdentityTransform{}})}
	if _, _, err := missing.Stage(mustLoad(t, fx.cat, ident)); err == nil || !strings.Contains(err.Error(), "no column with id 9") {
		t.Errorf("missing column: err = %v", err)
	}
}
