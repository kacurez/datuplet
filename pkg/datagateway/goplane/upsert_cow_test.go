package goplane

import (
	"context"
	"fmt"
	"io/fs"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/table"

	"github.com/datuplet/datuplet/pkg/datagateway"
	"github.com/datuplet/datuplet/pkg/datagateway/lakekeeper"
	"github.com/datuplet/datuplet/pkg/icebergjob"
)

// commitCOW commits files, of upsertFiles, by copy-on-write through cat, as a
// gateway that has only the files does.
func (pt *ptab) commitCOW(cat catalog.Catalog, files []datagateway.WrittenFile) error {
	part := &icebergjob.PartitionedFiles{SpecID: files[0].SpecID}
	var paths []string
	for _, f := range files {
		paths = append(paths, f.Path)
		part.Tuples = append(part.Tuples, f.Partition)
		part.SortOrderIDs = append(part.SortOrderIDs, f.SortOrderID)
		part.EqualityIDs = append(part.EqualityIDs, f.EqualityIDs)
	}
	p := New(Config{Tables: &testTables{cat: pt.cat}})
	defer p.Close()
	_, err := icebergjob.CommitTableFiles(context.Background(), cat, pt.ident, paths, part, icebergjob.WriteModeUpsert, nil, files[0].Path,
		icebergjob.WithRewriter(p.OpenRewriter("ns", "tbl")))
	return err
}

func (pt *ptab) upsertCOW(key []string, recs ...arrow.RecordBatch) {
	pt.t.Helper()
	data, keys := pt.upsertFiles(key, recs...)
	if err := pt.commitCOW(pt.cat, append(data, keys...)); err != nil {
		pt.t.Fatal(err)
	}
}

// survivors returns the names of the files that rewrites have written.
func (pt *ptab) survivors() []string {
	pt.t.Helper()
	var names []string
	err := filepath.WalkDir(strings.TrimPrefix(pt.tbl.Location(), "file://"), func(path string, d fs.DirEntry, err error) error {
		if err == nil && strings.HasPrefix(d.Name(), "part-cow-") {
			names = append(names, d.Name())
		}
		return err
	})
	if err != nil {
		pt.t.Fatal(err)
	}
	return names
}

// lineage returns _row_id and _last_updated_sequence_number of the rows, by id
// and name.
func (pt *ptab) lineage() map[string][2]int64 {
	pt.t.Helper()
	at, err := pt.reload().Scan(table.WithRowLineage()).ToArrowTable(context.Background())
	if err != nil {
		pt.t.Fatal(err)
	}
	defer at.Release()
	out := map[string][2]int64{}
	tr := array.NewTableReader(at, 0)
	defer tr.Release()
	for tr.Next() {
		rec := tr.RecordBatch()
		col := func(name string) arrow.Array { return rec.Column(rec.Schema().FieldIndices(name)[0]) }
		id, seq := col(iceberg.RowIDColumnName).(*array.Int64), col(iceberg.LastUpdatedSequenceNumberColumnName).(*array.Int64)
		for i := range int(rec.NumRows()) {
			out[col("id").ValueStr(i)+col("name").ValueStr(i)] = [2]int64{id.Value(i), seq.Value(i)}
		}
	}
	return out
}

func TestCopyOnWriteUpsert(t *testing.T) {
	eachUpsertTable(t, func(t *testing.T, pt *ptab) {
		check := func(op table.Operation, want ...evRow) {
			t.Helper()
			pt.checkRows(string(op), want...)
			if _, deletes := pt.files(0); len(deletes) != 0 {
				t.Errorf("delete files %v", deletes)
			}
			if got := pt.reload().CurrentSnapshot().Summary; got.Operation != op || got.Properties["datuplet.commit-key"] == "" {
				t.Errorf("snapshot %v, want operation %s and a commit key", got, op)
			}
		}
		pt.upsertCOW(nameKey, events(evRow{1, "a", 1}, evRow{2, "a", 1}, evRow{1, "b", 1}))
		check(table.OpAppend, evRow{1, "a", 1}, evRow{2, "a", 1}, evRow{1, "b", 1})
		pt.upsertCOW(nameKey, events(evRow{9, "c", 1}))
		check(table.OpAppend, evRow{1, "a", 1}, evRow{2, "a", 1}, evRow{1, "b", 1}, evRow{9, "c", 1})
		v3 := pt.reload().Metadata().Version() >= 3
		var before map[string][2]int64
		if v3 {
			before = pt.lineage()
		}
		untouched, _ := pt.files(0)

		pt.upsertCOW(nameKey, events(evRow{1, "a", 2}, evRow{3, "a", 2}))
		check(table.OpOverwrite, evRow{1, "a", 2}, evRow{2, "a", 1}, evRow{1, "b", 1}, evRow{9, "c", 1}, evRow{3, "a", 2})
		pt.upsertCOW(nameKey, events(evRow{3, "a", 3}))
		want := []evRow{{1, "a", 2}, {2, "a", 1}, {1, "b", 1}, {9, "c", 1}, {3, "a", 3}}
		check(table.OpOverwrite, want...)
		now, _ := pt.files(0)
		if kept := slices.DeleteFunc(untouched, func(p string) bool { return !slices.Contains(now, p) }); len(kept) == 0 {
			t.Error("every file was rewritten")
		}
		if v3 {
			after := pt.lineage()
			ids := map[int64]bool{}
			for row, l := range after {
				if ids[l[0]] {
					t.Errorf("row id %d twice: %v", l[0], after)
				}
				ids[l[0]] = true
				if _, replaced := map[string]bool{"1a": true, "3a": true}[row]; !replaced && l != before[row] {
					t.Errorf("row %s has the lineage %v, had %v", row, l, before[row])
				}
			}
		}

		// All rows of the files with 1 a and 2 a: nothing is written for them.
		written := len(pt.survivors())
		pt.upsertCOW(nameKey, events(evRow{1, "a", 4}, evRow{2, "a", 4}, evRow{3, "a", 4}, evRow{1, "b", 4}, evRow{9, "c", 4}))
		check(table.OpOverwrite, evRow{1, "a", 4}, evRow{2, "a", 4}, evRow{3, "a", 4}, evRow{1, "b", 4}, evRow{9, "c", 4})
		if n := len(pt.survivors()); n != written {
			t.Errorf("%d files written for no row", n-written)
		}
		data, _ := pt.files(0)
		if pt.reload().Spec().IsUnpartitioned() && len(data) != 1 {
			t.Errorf("data files %v", data)
		}
		pt.compact(icebergjob.CompactOpts{})
		pt.checkRows("compacted", evRow{1, "a", 4}, evRow{2, "a", 4}, evRow{3, "a", 4}, evRow{1, "b", 4}, evRow{9, "c", 4})
	})
}

// Only files that have one of the keys are rewritten, and those keep the layout.
func TestCopyOnWritePlanning(t *testing.T) {
	pt := newPartTable(t, eventSchema)
	pt.recreate("3", lakekeeper.Layout{PartitionBy: []lakekeeper.PartitionField{{SourceColumn: "name", Transform: "identity"}}, ClusterBy: []string{"id"}})
	add := func(rows ...evRow) string {
		pt.appendRows(rows...)
		tasks, err := pt.reload().Scan().PlanFiles(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		return slices.MaxFunc(tasks, func(a, b table.FileScanTask) int { return int(*a.DataSequenceNumber - *b.DataSequenceNumber) }).File.FilePath()
	}
	below := add(evRow{1, "a", 1}, evRow{2, "a", 1})
	around := add(evRow{3, "a", 1}, evRow{7, "a", 1}) // the bounds have 5
	has := add(evRow{6, "a", 1}, evRow{5, "a", 1}, evRow{4, "a", 1})
	other := add(evRow{5, "b", 1}, evRow{6, "b", 1})

	data, keyFiles := pt.upsertFiles(nameKey, events(evRow{5, "a", 2}))
	p := New(Config{Tables: &testTables{cat: pt.cat}})
	defer p.Close()
	tbl := pt.reload()
	r, err := p.openReader(context.Background(), datagateway.ReaderSpec{Namespace: "ns", Table: "tbl"}, &pinnedTable{p: p, t: tbl})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	key := func(f datagateway.WrittenFile) iceberg.DataFile {
		b, err := iceberg.NewDataFileBuilder(tbl.Spec(), iceberg.EntryContentEqDeletes, f.Path, iceberg.ParquetFile, f.Partition, nil, nil, f.Rows, f.Bytes)
		if err != nil {
			t.Fatal(err)
		}
		return b.EqualityFieldIDs(f.EqualityIDs).Build()
	}
	keys, err := loadRunKeys(context.Background(), r, tbl, []iceberg.DataFile{key(keyFiles[0])})
	if err != nil {
		t.Fatal(err)
	}
	for _, task := range r.tasks {
		path := task.File.FilePath()
		if may, err := keys.mayHave(tbl, task.File); err != nil || may != (path == around || path == has) {
			t.Errorf("mayHave(%s) = %v, %v", path, may, err)
		}
		if in, err := keys.in(context.Background(), tbl, []table.FileScanTask{task}); err != nil || in != (path == has) {
			t.Errorf("in(%s) = %v, %v", path, in, err)
		}
	}

	if err := pt.commitCOW(pt.cat, append(data, keyFiles...)); err != nil {
		t.Fatal(err)
	}
	live, _ := pt.files(0)
	for path, kept := range map[string]bool{below: true, around: true, has: false, other: true} {
		if slices.Contains(live, path) != kept {
			t.Errorf("%s kept: %v, want %v", path, !kept, kept)
		}
	}
	for _, df := range dataFiles(t, pt.reload()) {
		if strings.Contains(df.FilePath(), "part-cow-") && (df.SortOrderID() == nil || *df.SortOrderID() != pt.reload().SortOrder().OrderID() || df.Partition() == nil) {
			t.Errorf("survivor %s has the sort order %v and the partition %v", df.FilePath(), df.SortOrderID(), df.Partition())
		}
	}
}

func dataFiles(t *testing.T, tbl *table.Table) (files []iceberg.DataFile) {
	t.Helper()
	tasks, err := tbl.Scan().PlanFiles(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	for _, task := range tasks {
		files = append(files, task.File)
	}
	return files
}

// Whatever changes the table between the plan and the commit, the next attempt
// plans again, with the files that are still as they were.
func TestCopyOnWriteReplans(t *testing.T) {
	seed := []evRow{{1, "a", 1}, {2, "a", 1}}
	next := evRow{1, "a", 9}
	for name, tc := range map[string]struct {
		between func(pt *ptab)
		want    []evRow
		written int // files, over both attempts
	}{
		"a file of other keys": {func(pt *ptab) { pt.appendRows(evRow{5, "a", 1}) }, []evRow{{2, "a", 1}, {5, "a", 1}}, 1},
		"a file with a key":    {func(pt *ptab) { pt.appendRows(evRow{1, "a", 5}, evRow{4, "a", 5}) }, []evRow{{2, "a", 1}, {4, "a", 5}}, 2},
		"a compaction": {func(pt *ptab) {
			if res := pt.compact(icebergjob.CompactOpts{MinInputFiles: 2}); res.Status != icebergjob.CompactCompacted {
				pt.t.Fatalf("CompactTable = %+v", res)
			}
		}, []evRow{{2, "a", 1}, {8, "a", 1}}, 2},
		"an equality delete": {func(pt *ptab) { pt.upsert(nameKey, events(evRow{2, "a", 6})) }, []evRow{{2, "a", 6}}, 1},
		"the same strategy":  {func(pt *ptab) { pt.upsertCOW(nameKey, events(evRow{1, "a", 6})) }, []evRow{{2, "a", 1}}, 2},
		"the file is replaced": {func(pt *ptab) {
			pt.commit(pt.write(pt.spec(), events(evRow{7, "a", 1})), icebergjob.WriteModeFullLoad)
		}, []evRow{{7, "a", 1}}, 1},
	} {
		t.Run(name, func(t *testing.T) {
			eachUpsertTable(t, func(t *testing.T, pt *ptab) {
				pt.appendRows(seed...)
				want := tc.want
				if name == "a compaction" {
					pt.appendRows(evRow{8, "a", 1})
				}
				data, keys := pt.upsertFiles(nameKey, events(next))
				cat := pt.cat
				hook := &commitHook{Catalog: cat, before: func() { tc.between(pt) }}
				if err := pt.commitCOW(hook, append(data, keys...)); err != nil || hook.commits != 2 {
					t.Fatalf("commit = %v after %d attempts", err, hook.commits)
				}
				pt.checkRows(name, append(slices.Clone(want), next)...)
				if got := pt.survivors(); len(got) != tc.written {
					t.Errorf("wrote %d files %v, want %d", len(got), got, tc.written)
				}
			})
		})
	}
}

// Random upserts by both strategies, appends, position deletes and compactions,
// against a model of the table.
func TestCopyOnWriteMixed(t *testing.T) {
	eachUpsertTable(t, func(t *testing.T, pt *ptab) {
		rng := rand.New(rand.NewPCG(3, uint64(pt.reload().Metadata().Version())))
		txn := pt.reload().NewTransaction()
		if err := txn.SetProperties(iceberg.Properties{table.WriteDeleteModeKey: table.WriteModeMergeOnRead}); err != nil {
			t.Fatal(err)
		}
		if _, err := txn.Commit(context.Background()); err != nil {
			t.Fatal(err)
		}
		var model []evRow
		batch := func(n int) (rows []evRow) {
			for range n {
				r := evRow{rng.Int64N(30), string(rune('a' + rng.IntN(3))), rng.Int64N(1 << 40)}
				if !slices.ContainsFunc(rows, func(o evRow) bool { return o.id == r.id && o.name == r.name }) {
					rows = append(rows, r)
				}
			}
			return rows
		}
		for step := range 16 {
			op := rng.IntN(6)
			switch {
			case step == 0 || op == 0:
				rows := batch(20)
				pt.appendRows(rows...)
				model = append(model, rows...)
			case step == 1: // iceberg-go's Delete is unsafe after an upsert by equality deletes
				id := model[0].id
				if _, err := pt.reload().Delete(context.Background(), iceberg.EqualTo(iceberg.Reference("id"), id), nil); err != nil {
					t.Fatal(err)
				}
				model = slices.DeleteFunc(model, func(r evRow) bool { return r.id == id })
			case op == 1:
				pt.compact(icebergjob.CompactOpts{MinInputFiles: 2})
			default:
				rows := batch(8)
				if op < 4 {
					pt.upsertCOW(nameKey, events(rows...))
				} else {
					pt.upsert(nameKey, events(rows...))
				}
				model = slices.DeleteFunc(model, func(r evRow) bool {
					return slices.ContainsFunc(rows, func(n evRow) bool { return n.id == r.id && n.name == r.name })
				})
				model = append(model, rows...)
			}
			pt.checkRows(fmt.Sprintf("step %d, op %d", step, op), model...)
		}
	})
}

// A rewrite applies the position deletes and deletion vectors of its files and
// removes those that no other file needs; no deleted row comes back.
func TestCopyOnWritePositionDeletes(t *testing.T) {
	eachUpsertTable(t, func(t *testing.T, pt *ptab) {
		pt.appendRows(evRow{1, "a", 1}, evRow{2, "a", 1}, evRow{3, "a", 1})
		pt.appendRows(evRow{1, "b", 1}, evRow{2, "b", 1}, evRow{3, "b", 1})
		untouched := dataFiles(t, pt.reload())
		pt.deleteRowOne()
		want := []evRow{{2, "a", 1}, {3, "a", 1}, {2, "b", 1}, {3, "b", 1}}
		pt.checkRows("deleted", want...)

		pt.upsertCOW(nameKey, events(evRow{2, "a", 2}))
		want[0].ts = 2
		pt.checkRows("a rewritten", want...)
		deletes := deleteFiles(t, pt.reload())
		if len(deletes) != 1 {
			t.Fatalf("delete files %v, want the one that b needs", deletes)
		}
		now, _ := pt.files(0)
		untouched = slices.DeleteFunc(untouched, func(df iceberg.DataFile) bool { return !slices.Contains(now, df.FilePath()) })
		if len(untouched) != 1 || pt.reload().Metadata().Version() >= 3 && *deletes[0].ReferencedDataFile() != untouched[0].FilePath() {
			t.Errorf("%v is not the delete of the files that were not rewritten, %v", deletes, untouched)
		}

		pt.upsertCOW(nameKey, events(evRow{2, "b", 2}))
		want[2].ts = 2
		pt.checkRows("b rewritten", want...)
		if deletes := deleteFiles(t, pt.reload()); len(deletes) != 0 {
			t.Errorf("left delete files %v", deletes)
		}
	})
}

// Files of an older partition spec, which equality deletes do not reach, are
// rewritten to the current one.
func TestCopyOnWriteOlderSpec(t *testing.T) {
	pt := newPartTable(t, eventSchema)
	pt.appendRows(evRow{1, "a", 1}, evRow{2, "b", 1}, evRow{3, "c", 1})
	pt.appendRows(evRow{4, "a", 1})
	txn := pt.reload().NewTransaction()
	if err := txn.UpdateSpec(true).AddField("name", iceberg.IdentityTransform{}, "").Commit(); err != nil {
		t.Fatal(err)
	}
	var err error
	if pt.tbl, err = txn.Commit(context.Background()); err != nil {
		t.Fatal(err)
	}
	pt.upsertCOW(nameKey, events(evRow{1, "a", 2}))
	pt.checkRows("upserted", evRow{1, "a", 2}, evRow{2, "b", 1}, evRow{3, "c", 1}, evRow{4, "a", 1})
	specs := map[int32]int{}
	for _, df := range dataFiles(t, pt.reload()) {
		specs[df.SpecID()]++
	}
	if current := int32(pt.tbl.Metadata().DefaultPartitionSpec()); specs[current] != 3 || len(specs) != 2 {
		t.Errorf("files by spec %v, want 3 of %d and 1 other", specs, current)
	}
}

// A file with ints in a long column, whose bounds are ints too.
func TestCopyOnWritePromotedKey(t *testing.T) {
	longs := arrow.NewSchema([]arrow.Field{{Name: "k", Type: arrow.PrimitiveTypes.Int64, Nullable: true}}, nil)
	ints := arrow.NewSchema([]arrow.Field{{Name: "k", Type: arrow.PrimitiveTypes.Int32, Nullable: true}}, nil)
	pt := newPartTable(t, longs)
	b := array.NewInt32Builder(memory.DefaultAllocator)
	b.AppendValues([]int32{1, 2}, nil)
	b.AppendNull()
	spec := pt.spec()
	spec.Schema = ints
	pt.commit(pt.write(spec, array.NewRecordBatch(ints, []arrow.Array{b.NewArray()}, 3)), icebergjob.WriteModeAppend)
	pt.upsertCOW([]string{"k"}, jsonBatch(t, longs, `[{"k":1}]`))
	if got := pt.rows(); !slices.Equal(got, []string{"(null)", "1", "2"}) {
		t.Errorf("rows %v", got)
	}
	if files := dataFiles(t, pt.reload()); len(files) != 2 {
		t.Errorf("%d files, want the survivors' and the new one", len(files))
	}
}

// The key files are in no snapshot, so orphan cleanup removes them. Without them
// the commit cannot be made.
func TestCopyOnWriteKeyFiles(t *testing.T) {
	pt := newPartTable(t, eventSchema)
	pt.appendRows(evRow{1, "a", 1})
	data, keys := pt.upsertFiles(nameKey, events(evRow{1, "a", 2}))
	path := strings.TrimPrefix(keys[0].Path, "file://")
	if err := pt.commitCOW(pt.cat, append(data, keys...)); err != nil {
		t.Fatal(err)
	}
	if res, err := icebergjob.DeleteTableOrphanFiles(context.Background(), pt.cat, pt.ident, icebergjob.OrphanOpts{OlderThan: 1, MaxFiles: 100}); err != nil || res.FilesDeleted != 1 {
		t.Fatalf("DeleteTableOrphanFiles = %+v, %v", res, err)
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Errorf("the key file is still there: %v", err)
	}
	pt.checkRows("cleaned", evRow{1, "a", 2})

	data, keys = pt.upsertFiles(nameKey, events(evRow{1, "a", 3}))
	if err := os.Remove(strings.TrimPrefix(keys[0].Path, "file://")); err != nil {
		t.Fatal(err)
	}
	if err := pt.commitCOW(pt.cat, append(data, keys...)); !icebergjob.IsNotApplicable(err) || !strings.Contains(err.Error(), "is gone") {
		t.Errorf("without the key file: %v", err)
	}
	pt.checkRows("unchanged", evRow{1, "a", 2})
}

// The rows that stay keep their variant and nested columns, also those that the
// upserting run does not write.
func TestCopyOnWriteOtherColumns(t *testing.T) {
	t.Run("variant", func(t *testing.T) {
		pt := newPartTable(t, variantArrowSchema)
		pt.commit(pt.write(pt.spec(), variantRowsBatch(t, 0, 4)), icebergjob.WriteModeAppend)
		before := pt.rows()
		pt.upsertCOW([]string{"id"}, variantRowsBatch(t, 1, 1))
		if got := pt.rows(); len(got) != 4 || !slices.Equal(got, before) || len(pt.survivors()) != 1 {
			t.Errorf("rows %v, were %v", got, before)
		}
	})
	for _, version := range []string{"2", "3"} {
		t.Run("nested v"+version, func(t *testing.T) {
			sc := iceberg.NewSchema(0,
				iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64},
				iceberg.NestedField{ID: 2, Name: "tags", Type: &iceberg.ListType{ElementID: 4, Element: iceberg.PrimitiveTypes.String}},
				iceberg.NestedField{ID: 3, Name: "at", Type: &iceberg.StructType{FieldList: []iceberg.NestedField{{ID: 5, Name: "x", Type: iceberg.PrimitiveTypes.Int32}}}})
			pt := newPartTable(t, eventSchema)
			var err error
			if err = pt.cat.DropTable(context.Background(), pt.ident); err != nil {
				t.Fatal(err)
			}
			if pt.tbl, err = pt.cat.CreateTable(context.Background(), pt.ident, sc, catalog.WithProperties(iceberg.Properties{table.PropertyFormatVersion: version})); err != nil {
				t.Fatal(err)
			}
			as, err := table.SchemaToArrowSchema(sc, nil, false, false)
			if err != nil {
				t.Fatal(err)
			}
			rows := array.NewTableFromRecords(as, []arrow.RecordBatch{jsonBatch(t, as, `[{"id":1,"tags":["a","b"],"at":{"x":1}},{"id":2,"tags":["c"],"at":{"x":2}},{"id":3}]`)})
			if _, err := pt.tbl.AppendTable(context.Background(), rows, 100, nil); err != nil {
				t.Fatal(err)
			}
			ids := arrow.NewSchema(as.Fields()[:1], nil)
			pt.upsertCOW([]string{"id"}, jsonBatch(t, ids, `[{"id":1}]`))
			if got, want := pt.rows(), []string{`1|(null)|(null)`, `2|["c"]|{"x":2}`, `3|(null)|(null)`}; !slices.Equal(got, want) {
				t.Errorf("rows %v, want %v", got, want)
			}
		})
	}
}
