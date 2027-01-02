package goplane

import (
	"bytes"
	"compress/flate"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/catalog/rest"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/table"
	"github.com/apache/iceberg-go/table/dv"

	"github.com/datuplet/datuplet/pkg/datagateway"
	"github.com/datuplet/datuplet/pkg/datagateway/lakekeeper"
	"github.com/datuplet/datuplet/pkg/icebergjob"
)

var nameKey = []string{"id", "name"}

// eachUpsertTable runs fn for tables of both format versions, flat and
// partitioned by name.
func eachUpsertTable(t *testing.T, fn func(t *testing.T, pt *ptab)) {
	byName := []lakekeeper.PartitionField{{SourceColumn: "name", Transform: "identity"}}
	for _, version := range []string{"2", "3"} {
		for name, layout := range map[string]lakekeeper.Layout{"flat": {}, "partitioned": {PartitionBy: byName}} {
			t.Run("v"+version+"/"+name, func(t *testing.T) {
				pt := newPartTable(t, eventSchema)
				pt.recreate(version, layout)
				fn(t, pt)
			})
		}
	}
}

func (pt *ptab) appendRows(rows ...evRow) {
	pt.t.Helper()
	pt.commit(pt.write(pt.spec(), events(rows...)), icebergjob.WriteModeAppend)
}

func (pt *ptab) compact(opts icebergjob.CompactOpts) *icebergjob.CompactResult {
	pt.t.Helper()
	return pt.compactOn(pt.cat, opts)
}

func (pt *ptab) compactOn(cat catalog.Catalog, opts icebergjob.CompactOpts) *icebergjob.CompactResult {
	pt.t.Helper()
	pt.n++
	res, err := icebergjob.CompactTable(context.Background(), cat, pt.ident, opts, nil, fmt.Sprint("compact-", pt.n))
	if err != nil {
		pt.t.Fatal(err)
	}
	return res
}

func (pt *ptab) checkRows(step string, want ...evRow) {
	pt.t.Helper()
	rows := []string{}
	if len(want) > 0 {
		rows = allRows([]arrow.RecordBatch{events(want...)})
	}
	if got := pt.rows(); !slices.Equal(got, rows) {
		pt.t.Fatalf("%s: rows\n%v\nwant\n%v", step, got, rows)
	}
}

// files returns the paths of the live data and delete files, and checks how many
// records the equality deletes have.
func (pt *ptab) files(pending int64) (data, deletes []string) {
	pt.t.Helper()
	tbl := pt.reload()
	data, deletes, n := liveFiles(pt.t, tbl)
	if total := tbl.CurrentSnapshot().Summary.Properties["total-equality-deletes"]; n != pending || total != fmt.Sprint(pending) {
		pt.t.Errorf("%d pending deletes, %s in the summary; want %d", n, total, pending)
	}
	return data, deletes
}

func deleteFiles(t *testing.T, tbl *table.Table) (files []iceberg.DataFile) {
	t.Helper()
	eachLiveFile(t, tbl, func(df iceberg.DataFile) {
		if df.ContentType() != iceberg.EntryContentData {
			files = append(files, df)
		}
	})
	return files
}

func liveFiles(t *testing.T, tbl *table.Table) (data, deletes []string, pending int64) {
	t.Helper()
	eachLiveFile(t, tbl, func(df iceberg.DataFile) {
		switch df.ContentType() {
		case iceberg.EntryContentData:
			data = append(data, df.FilePath())
		case iceberg.EntryContentEqDeletes:
			pending += df.Count()
			fallthrough
		default:
			deletes = append(deletes, df.FilePath())
		}
	})
	slices.Sort(data)
	slices.Sort(deletes)
	return data, deletes, pending
}

func eachLiveFile(t *testing.T, tbl *table.Table, fn func(iceberg.DataFile)) {
	t.Helper()
	fs, err := tbl.FS(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	manifests, err := tbl.CurrentSnapshot().Manifests(fs)
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range manifests {
		for e, err := range m.Entries(fs, true) {
			if err != nil {
				t.Fatal(err)
			}
			fn(e.DataFile())
		}
	}
}

// Compaction rewrites the files that deletes apply to, however few and whatever
// their size, and removes the deletes; for a consumer of the new rows it changes
// nothing.
func TestCompactUpserted(t *testing.T) {
	eachUpsertTable(t, func(t *testing.T, pt *ptab) {
		pt.appendRows(evRow{1, "a", 1}, evRow{2, "a", 1}, evRow{1, "b", 1})
		before := pt.reload().CurrentSnapshot().SnapshotID
		pt.upsert(nameKey, events(evRow{1, "a", 2}, evRow{3, "b", 2}))
		pt.upsert(nameKey, events(evRow{1, "a", 3}))
		want := []evRow{{1, "a", 3}, {2, "a", 1}, {1, "b", 1}, {3, "b", 2}}
		pt.checkRows("upserted", want...)
		pt.files(3)
		upserted := pt.reload().CurrentSnapshot().SnapshotID

		small := icebergjob.CompactOpts{TargetFileSizeBytes: 1} // every file is large enough
		dry := small
		dry.DryRun = true
		if res := pt.compact(dry); res.Status != icebergjob.CompactDryRun || res.DeletesRemoved == 0 || pt.reload().CurrentSnapshot().SnapshotID != upserted {
			t.Fatalf("dry run = %+v", res)
		}
		res := pt.compact(small)
		if res.Status != icebergjob.CompactCompacted || res.FilesRemoved != 2 || res.DeletesRemoved == 0 {
			t.Fatalf("CompactTable = %+v", res)
		}
		pt.checkRows("compacted", want...)
		if _, deletes := pt.files(0); len(deletes) != 0 {
			t.Errorf("left delete files %v", deletes)
		}
		if op := pt.reload().CurrentSnapshot().Summary.Operation; op != table.OpReplace {
			t.Errorf("operation %s", op)
		}
		if res := pt.compact(small); res.Status != icebergjob.CompactNothingToDo {
			t.Errorf("a second run = %+v", res)
		}

		pt.appendRows(evRow{9, "a", 4})
		p := New(Config{Tables: &testTables{cat: pt.cat}})
		defer p.Close()
		pinned, err := p.PinTable(context.Background(), "ns", "tbl")
		if err != nil {
			t.Fatal(err)
		}
		if unusable, err := pinned.CheckIncrement(context.Background(), upserted); unusable != nil || err != nil {
			t.Errorf("the rows since the upsert: %v, %v", unusable, err)
		}
		if unusable, err := pinned.CheckIncrement(context.Background(), before); unusable == nil || err != nil {
			t.Errorf("the rows since before the upsert: %v, %v; want them refused", unusable, err)
		}
		pt.upsert(nameKey, events(evRow{1, "a", 5}))
		pt.checkRows("upserted again", evRow{1, "a", 5}, evRow{2, "a", 1}, evRow{1, "b", 1}, evRow{3, "b", 2}, evRow{9, "a", 4})
	})
}

// Upserts of new keys leave deletes that apply to nothing. They count as pending,
// so compaction removes them though there is nothing to rewrite.
func TestCompactRemovesUnneededDeletes(t *testing.T) {
	pt := newPartTable(t, eventSchema)
	pt.appendRows(evRow{1, "a", 1})
	pt.upsert([]string{"id"}, events(evRow{2, "a", 1}))
	pt.upsert([]string{"id"}, events(evRow{3, "a", 1}))
	data, deletes := pt.files(2)
	if len(deletes) != 2 {
		t.Fatalf("delete files %v", deletes)
	}
	res := pt.compact(icebergjob.CompactOpts{})
	if res.Status != icebergjob.CompactCompacted || res.FilesRemoved != 0 || res.FilesAdded != 0 || res.DeletesRemoved != 2 {
		t.Fatalf("CompactTable = %+v", res)
	}
	if now, deletes := pt.files(0); !slices.Equal(now, data) || len(deletes) != 0 {
		t.Errorf("data files %v, were %v; delete files %v", now, data, deletes)
	}
	if op := pt.reload().CurrentSnapshot().Summary.Operation; op != table.OpReplace {
		t.Errorf("operation %s", op)
	}
	pt.checkRows("compacted", evRow{1, "a", 1}, evRow{2, "a", 1}, evRow{3, "a", 1})
}

// A delete stays while a file that was not rewritten needs it, and a file of
// which no row is left is replaced by none.
func TestCompactKeepsNeededDeletes(t *testing.T) {
	pt := newPartTable(t, eventSchema)
	pt.appendRows(evRow{1, "a", 1})
	pt.appendRows(evRow{1, "a", 2}, evRow{2, "a", 2})
	pt.upsert([]string{"id"}, events(evRow{1, "a", 3}))
	want := []evRow{{2, "a", 2}, {1, "a", 3}}
	one := icebergjob.CompactOpts{TargetFileSizeBytes: 1, MaxInputFiles: 1}
	for i, pending := range []int64{1, 0} {
		res := pt.compact(one)
		if res.Status != icebergjob.CompactCompacted || res.FilesRemoved != 1 || res.DeletesRemoved != 1-int(pending) {
			t.Fatalf("run %d = %+v", i, res)
		}
		pt.checkRows(fmt.Sprint("run ", i), want...)
		pt.files(pending)
	}
	if data, _ := pt.files(0); len(data) != 2 {
		t.Errorf("data files %v, want 2", data)
	}
}

// The rows of a v3 table keep their ids when deletes are applied to their files.
func TestCompactUpsertedKeepsRowIDs(t *testing.T) {
	pt := newPartTable(t, eventSchema)
	pt.recreate("3", lakekeeper.Layout{})
	rowIDs := func() []string {
		t.Helper()
		_, recs, err := pt.reload().Scan(table.WithRowLineage()).ToArrowRecords(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		var out []string
		for rec, err := range recs {
			if err != nil {
				t.Fatal(err)
			}
			for _, name := range []string{"id", "_row_id", "_last_updated_sequence_number"} {
				if len(rec.Schema().FieldIndices(name)) != 1 {
					t.Fatalf("columns %v", rec.Schema())
				}
			}
			for i := range int(rec.NumRows()) {
				row := ""
				for _, name := range []string{"id", "_row_id", "_last_updated_sequence_number"} {
					row += name + "=" + rec.Column(rec.Schema().FieldIndices(name)[0]).ValueStr(i) + " "
				}
				out = append(out, row)
			}
			rec.Release()
		}
		slices.Sort(out)
		return out
	}
	pt.appendRows(evRow{1, "a", 1}, evRow{2, "a", 1}, evRow{3, "a", 1})
	pt.upsert([]string{"id"}, events(evRow{2, "a", 2}, evRow{4, "a", 2}))
	before := rowIDs()
	if len(before) != 4 || strings.Contains(fmt.Sprint(before), "null") {
		t.Fatalf("precondition: %v", before)
	}
	if res := pt.compact(icebergjob.CompactOpts{}); res.Status != icebergjob.CompactCompacted {
		t.Fatalf("CompactTable = %+v", res)
	}
	if got := rowIDs(); !slices.Equal(got, before) {
		t.Errorf("after the compaction\n%v\nwant\n%v", got, before)
	}
}

func TestCompactRefusesKeysOfOtherType(t *testing.T) {
	longs := arrow.NewSchema([]arrow.Field{{Name: "k", Type: arrow.PrimitiveTypes.Int64, Nullable: true}}, nil)
	ints := arrow.NewSchema([]arrow.Field{{Name: "k", Type: arrow.PrimitiveTypes.Int32, Nullable: true}}, nil)
	pt := newPartTable(t, longs)
	ib := array.NewInt32Builder(memory.DefaultAllocator)
	ib.Append(1)
	spec := pt.spec()
	spec.Schema = ints
	pt.commit(pt.write(spec, array.NewRecordBatch(ints, []arrow.Array{ib.NewArray()}, 1)), icebergjob.WriteModeAppend)
	pt.upsert([]string{"k"}, jsonBatch(t, longs, `[{"k":1}]`))
	before := pt.reload().CurrentSnapshot().SnapshotID
	_, err := icebergjob.CompactTable(context.Background(), pt.cat, pt.ident, icebergjob.CompactOpts{}, nil, "k")
	if !icebergjob.IsNotApplicable(err) || !strings.Contains(err.Error(), `key column "k" has type int32`) || pt.reload().CurrentSnapshot().SnapshotID != before {
		t.Errorf("err = %v, want a refusal", err)
	}
}

// commitHook runs before at the first commit through it, which ends in a 409:
// that of the catalog with forward, for the test's own catalog has none.
type commitHook struct {
	catalog.Catalog
	before  func()
	forward bool
	commits int
}

func (c *commitHook) CommitTable(ctx context.Context, ident table.Identifier, reqs []table.Requirement, updates []table.Update) (table.Metadata, string, error) {
	if c.commits++; c.commits == 1 {
		c.before()
		if !c.forward {
			return nil, "", rest.ErrCommitFailed
		}
	}
	return c.Catalog.CommitTable(ctx, ident, reqs, updates)
}

// Whichever of a compaction and an upsert commits first, no row that the upsert
// replaced comes back.
func TestCompactRacesUpsert(t *testing.T) {
	eachUpsertTable(t, func(t *testing.T, pt *ptab) {
		pt.appendRows(evRow{1, "a", 1}, evRow{2, "a", 1}, evRow{3, "b", 1})
		pt.upsert(nameKey, events(evRow{1, "a", 2}))
		opts := icebergjob.CompactOpts{TargetFileSizeBytes: 1}

		// The upsert replaces row 2, which is in the file that was rewritten.
		hook := &commitHook{Catalog: pt.cat, before: func() { pt.upsert(nameKey, events(evRow{2, "a", 3}, evRow{4, "a", 3})) }}
		res := pt.compactOn(hook, opts)
		want := []evRow{{1, "a", 2}, {2, "a", 3}, {3, "b", 1}, {4, "a", 3}}
		if res.Status != icebergjob.CompactSuperseded || res.DeletesRemoved != 0 || !strings.Contains(res.Reason, "delete file") || hook.commits != 1 {
			t.Fatalf("upsert first: %+v after %d commits", res, hook.commits)
		}
		pt.checkRows("upsert first", want...)
		pt.files(3)

		// The compaction commits between the upsert's plan and its commit.
		data, deletes := pt.upsertFiles(nameKey, events(evRow{2, "a", 4}, evRow{3, "b", 4}))
		cat := pt.cat
		hook = &commitHook{Catalog: cat, before: func() {
			if res := pt.compactOn(cat, opts); res.Status != icebergjob.CompactCompacted {
				t.Fatalf("compaction first: %+v", res)
			}
			pt.files(0)
			pt.checkRows("compacted", want...)
		}}
		if err := pt.commitUpsertOn(hook, append(data, deletes...)); err != nil || hook.commits != 2 {
			t.Fatalf("upsert after %d commits: %v", hook.commits, err)
		}
		want = []evRow{{1, "a", 2}, {2, "a", 4}, {3, "b", 4}, {4, "a", 3}}
		pt.checkRows("compaction first", want...)
		pt.files(2)

		// An upsert of another partition does not reach the rewritten files.
		if !pt.reload().Spec().IsUnpartitioned() {
			hook = &commitHook{Catalog: pt.cat, before: func() { pt.upsert(nameKey, events(evRow{7, "c", 5})); pt.upsert(nameKey, events(evRow{7, "c", 6})) }}
			if res := pt.compactOn(hook, opts); res.Status != icebergjob.CompactCompacted || hook.commits != 2 {
				t.Fatalf("upsert of another partition: %+v after %d commits", res, hook.commits)
			}
			pt.files(1) // the first applied to nothing
			want = append(want, evRow{7, "c", 6})
			pt.checkRows("upsert of another partition", want...)
		}
		if res := pt.compact(opts); res.Status != icebergjob.CompactCompacted {
			t.Fatalf("the last run: %+v", res)
		}
		pt.checkRows("at last", want...)
		pt.files(0)
	})
}

func (pt *ptab) commitUpsertOn(cat catalog.Catalog, files []datagateway.WrittenFile) error {
	part := &icebergjob.PartitionedFiles{SpecID: files[0].SpecID}
	var names []string
	for _, f := range files {
		names = append(names, f.Path)
		part.Tuples = append(part.Tuples, f.Partition)
		part.EqualityIDs = append(part.EqualityIDs, f.EqualityIDs)
	}
	_, err := icebergjob.CommitTableFiles(context.Background(), cat, pt.ident, names, part, icebergjob.WriteModeUpsert, nil, files[0].Path)
	return err
}

// An upsert of several partitions, then the modes that replace rows: they remove
// the deletes of what they replace and keep those that other rows need.
func TestReplaceAfterUpsert(t *testing.T) {
	eachUpsertTable(t, func(t *testing.T, pt *ptab) {
		pt.appendRows(evRow{1, "a", 1}, evRow{2, "a", 1}, evRow{1, "b", 1}, evRow{2, "b", 1}, evRow{1, "c", 1})
		pt.upsert(nameKey, events(evRow{1, "a", 2}, evRow{1, "b", 2}, evRow{1, "c", 2}))
		if !pt.reload().Spec().IsUnpartitioned() {
			pt.files(3)
			pt.commit(pt.write(pt.spec(), events(evRow{1, "a", 3}, evRow{5, "a", 3})), icebergjob.WriteModeReplacePartitions)
			pt.checkRows("replace_partitions", evRow{1, "a", 3}, evRow{5, "a", 3}, evRow{2, "b", 1}, evRow{1, "b", 2}, evRow{1, "c", 2})
			if _, deletes := pt.files(2); len(deletes) != 2 || slices.ContainsFunc(deletes, func(p string) bool { return strings.Contains(p, "name=a") }) {
				t.Errorf("delete files %v", deletes)
			}
		}
		pt.commit(pt.write(pt.spec(), events(evRow{1, "a", 4}, evRow{1, "b", 4})), icebergjob.WriteModeFullLoad)
		pt.checkRows("replace", evRow{1, "a", 4}, evRow{1, "b", 4})
		if _, deletes := pt.files(0); len(deletes) != 0 {
			t.Errorf("replace left delete files %v", deletes)
		}
	})
}

// A delete of the whole table goes with the last partition that needs it.
func TestReplacePartitionsGlobalDelete(t *testing.T) {
	pt := newPartTable(t, eventSchema)
	txn := pt.tbl.NewTransaction()
	if err := txn.UpdateSpec(true).AddField("name", iceberg.IdentityTransform{}, "").Commit(); err != nil {
		t.Fatal(err)
	}
	if _, err := txn.Commit(context.Background()); err != nil {
		t.Fatal(err)
	}
	pt.tbl = pt.reload()
	pt.appendRows(evRow{1, "a", 1}, evRow{2, "a", 1}, evRow{1, "b", 1}, evRow{2, "b", 1})
	pt.foreignDelete(jsonBatch(t, arrow.NewSchema(eventSchema.Fields()[:1], nil), `[{"id":1}]`))
	pt.checkRows("deleted", evRow{2, "a", 1}, evRow{2, "b", 1})
	pt.commit(pt.write(pt.spec(), events(evRow{1, "a", 2})), icebergjob.WriteModeReplacePartitions)
	pt.checkRows("a replaced", evRow{1, "a", 2}, evRow{2, "b", 1})
	pt.files(1)
	pt.commit(pt.write(pt.spec(), events(evRow{1, "b", 2})), icebergjob.WriteModeReplacePartitions)
	pt.checkRows("b replaced", evRow{1, "a", 2}, evRow{1, "b", 2})
	pt.files(0)
}

// Orphan cleanup and expiry remove delete files that no snapshot has, and no
// others.
func TestDeleteFilesCleanup(t *testing.T) {
	ctx := context.Background()
	pt := newPartTable(t, eventSchema)
	exists := func(p string) bool {
		_, err := os.Stat(strings.TrimPrefix(p, "file://"))
		return err == nil
	}
	// The first upsert is an append: its delete files are in no snapshot.
	data, orphans := pt.upsertFiles([]string{"id"}, events(evRow{1, "a", 1}, evRow{2, "a", 1}))
	if err := pt.commitUpsert(append(data, orphans...)); err != nil {
		t.Fatal(err)
	}
	pt.upsert([]string{"id"}, events(evRow{1, "a", 2}))
	_, live := pt.files(1)
	clean := func(want int) {
		t.Helper()
		time.Sleep(2 * time.Millisecond)
		res, err := icebergjob.DeleteTableOrphanFiles(ctx, pt.cat, pt.ident, icebergjob.OrphanOpts{OlderThan: time.Nanosecond, MaxFiles: 100})
		if err != nil || res.FilesDeleted != want {
			t.Fatalf("DeleteTableOrphanFiles = %+v, %v; want %d deleted", res, err, want)
		}
	}
	clean(1)
	if exists(orphans[0].Path) || !exists(live[0]) {
		t.Errorf("orphan %v, live %v", exists(orphans[0].Path), exists(live[0]))
	}
	expire := func() {
		t.Helper()
		if _, err := icebergjob.ExpireTableSnapshots(ctx, pt.cat, pt.ident, icebergjob.ExpireOpts{OlderThan: time.Hour, RetainLast: 1,
			Now: func() time.Time { return time.Now().Add(200 * time.Hour) }}); err != nil {
			t.Fatal(err)
		}
	}
	expire()
	if !exists(live[0]) {
		t.Fatal("expiry removed a live delete file")
	}
	want := []evRow{{2, "a", 1}, {1, "a", 2}}
	pt.checkRows("expired", want...)

	pt.compact(icebergjob.CompactOpts{})
	pt.files(0)
	clean(0) // an older snapshot still has it
	if !exists(live[0]) {
		t.Fatal("orphan cleanup removed the delete file of an older snapshot")
	}
	expire()
	if exists(live[0]) {
		t.Error("the delete file of the expired snapshot is still there")
	}
	pt.checkRows("expired after the compaction", want...)
}

// vectors commits one Puffin file with a deletion vector for each of files,
// which deletes its first row.
func (pt *ptab) vectors(files ...iceberg.DataFile) {
	pt.t.Helper()
	ctx := context.Background()
	tbl := pt.reload()
	fs, err := tbl.FS(ctx)
	if err != nil {
		pt.t.Fatal(err)
	}
	w := dv.NewDVWriter(fs.(iceio.WriteFileIO), func(id int32) *iceberg.PartitionSpec {
		return tbl.Metadata().PartitionSpecByID(int(id))
	})
	for _, f := range files {
		if err := w.Add(f.FilePath(), []int64{0}, f.SpecID(), f.Partition()); err != nil {
			pt.t.Fatal(err)
		}
	}
	pt.n++
	vectors, err := w.Flush(ctx, fmt.Sprintf("%s/data/vectors-%d.puffin", tbl.Location(), pt.n))
	if err != nil {
		pt.t.Fatal(err)
	}
	if len(vectors) != len(files) || vectors[0].FilePath() != vectors[len(vectors)-1].FilePath() {
		pt.t.Fatalf("%d vectors, want %d in one file", len(vectors), len(files))
	}
	txn := tbl.NewTransaction()
	if err := txn.NewRowDelta(nil).AddDeletes(vectors...).Commit(ctx); err != nil {
		pt.t.Fatal(err)
	}
	if _, err := txn.Commit(ctx); err != nil {
		pt.t.Fatal(err)
	}
}

// vectorTargets returns the data files that the live deletion vectors name.
func (pt *ptab) vectorTargets() (targets []string) {
	pt.t.Helper()
	for _, df := range deleteFiles(pt.t, pt.reload()) {
		if !table.IsDeletionVector(df) {
			pt.t.Fatalf("%s is no deletion vector", df.FilePath())
		}
		targets = append(targets, *df.ReferencedDataFile())
	}
	return targets
}

// iceberg-go removes one of the deletion vectors of a Puffin file by both of the
// calls that commits here make.
func TestRemoveOneOfTwoVectorsInAPuffinFile(t *testing.T) {
	ctx := context.Background()
	for name, remove := range map[string]func(txn *table.Transaction, vector iceberg.DataFile) error{
		"rewrite": func(txn *table.Transaction, vector iceberg.DataFile) error {
			return txn.NewRewrite(nil).DeleteFile(vector).Commit(ctx)
		},
		"replace files": func(txn *table.Transaction, vector iceberg.DataFile) error {
			return txn.ReplaceFiles(ctx, nil, nil, []iceberg.DataFile{vector}, nil)
		},
	} {
		t.Run(name, func(t *testing.T) {
			pt := newPartTable(t, eventSchema)
			pt.recreate("3", lakekeeper.Layout{})
			pt.appendRows(evRow{1, "a", 1}, evRow{2, "a", 1})
			pt.appendRows(evRow{3, "a", 1}, evRow{4, "a", 1})
			pt.vectors(dataFiles(t, pt.reload())...)
			pt.checkRows("deleted", evRow{2, "a", 1}, evRow{4, "a", 1})

			tbl := pt.reload()
			vectors := deleteFiles(t, tbl)
			txn := tbl.NewTransaction()
			if err := remove(txn, vectors[0]); err != nil {
				t.Fatal(err)
			}
			if _, err := txn.Commit(ctx); err != nil {
				t.Fatal(err)
			}
			if got, want := pt.vectorTargets(), *vectors[1].ReferencedDataFile(); !slices.Equal(got, []string{want}) {
				t.Errorf("vectors of %v, want that of %s", got, want)
			}
			// Which file the first vector is of is not fixed.
			back := []evRow{{1, "a", 1}, {2, "a", 1}, {4, "a", 1}}
			for _, df := range dataFiles(t, tbl) {
				if df.FilePath() == *vectors[0].ReferencedDataFile() && *df.FirstRowID() != 0 {
					back[0].id = 3
				}
			}
			pt.checkRows("one vector removed", back...)
		})
	}
}

// deleteRowOne deletes the first row of every data file, which must have the id
// 1: with position delete files, one per partition, or in a v3 table with
// deletion vectors, all in one Puffin file.
func (pt *ptab) deleteRowOne() {
	pt.t.Helper()
	if pt.reload().Metadata().Version() >= 3 {
		pt.vectors(dataFiles(pt.t, pt.reload())...)
		return
	}
	ctx := context.Background()
	txn := pt.reload().NewTransaction()
	if err := txn.SetProperties(iceberg.Properties{table.WriteDeleteModeKey: table.WriteModeMergeOnRead}); err != nil {
		pt.t.Fatal(err)
	}
	if err := txn.Delete(ctx, iceberg.EqualTo(iceberg.Reference("id"), int64(1)), nil); err != nil {
		pt.t.Fatal(err)
	}
	if _, err := txn.Commit(ctx); err != nil {
		pt.t.Fatal(err)
	}
}

// swapFile replaces the data file old by one with rows and leaves its deletes in
// the table, as another engine can.
func (pt *ptab) swapFile(old string, rows ...evRow) {
	pt.t.Helper()
	ctx := context.Background()
	txn := pt.reload().NewTransaction()
	var added []string
	for _, f := range pt.write(pt.spec(), events(rows...)) {
		added = append(added, f.Path)
	}
	if err := txn.ReplaceDataFiles(ctx, []string{old}, added, nil); err != nil {
		pt.t.Fatal(err)
	}
	if _, err := txn.Commit(ctx); err != nil {
		pt.t.Fatal(err)
	}
}

func TestCompactRemovesDeadPositionDelete(t *testing.T) {
	for name, tc := range map[string]struct {
		metrics   string // of the path bounds of the delete file
		rewritten int
	}{
		"bounds of one file": {"full", 1},
		"bounds of all":      {"truncate(16)", 2},
	} {
		t.Run(name, func(t *testing.T) {
			pt := newPartTable(t, eventSchema)
			pt.recreate("2", lakekeeper.Layout{})
			txn := pt.reload().NewTransaction()
			if err := txn.SetProperties(iceberg.Properties{table.DefaultWriteMetricsModeKey: tc.metrics}); err != nil {
				t.Fatal(err)
			}
			if _, err := txn.Commit(context.Background()); err != nil {
				t.Fatal(err)
			}
			pt.appendRows(evRow{1, "a", 1}, evRow{2, "a", 1})
			pt.appendRows(evRow{3, "a", 1}, evRow{4, "a", 1})
			pt.deleteRowOne()
			want := []evRow{{2, "a", 1}, {3, "a", 1}, {4, "a", 1}}
			pt.checkRows("deleted", want...)
			if deletes := deleteFiles(t, pt.reload()); len(deletes) != 1 || deletes[0].ContentType() != iceberg.EntryContentPosDeletes || table.IsDeletionVector(deletes[0]) {
				t.Fatalf("precondition: delete files %v", deletes)
			}
			res := pt.compact(icebergjob.CompactOpts{TargetFileSizeBytes: 1})
			if res.Status != icebergjob.CompactCompacted || res.FilesRemoved != tc.rewritten || res.DeletesRemoved != 1 {
				t.Fatalf("CompactTable = %+v", res)
			}
			if deletes := deleteFiles(t, pt.reload()); len(deletes) != 0 {
				t.Errorf("left delete files %v", deletes)
			}
			pt.checkRows("compacted", want...)
		})
	}
}

// What an earlier compaction or another engine left goes without a rewrite.
func TestCompactRemovesLeftoverPositionDelete(t *testing.T) {
	for _, version := range []string{"2", "3"} {
		t.Run("v"+version, func(t *testing.T) {
			pt := newPartTable(t, eventSchema)
			pt.recreate(version, lakekeeper.Layout{})
			pt.appendRows(evRow{1, "a", 1}, evRow{2, "a", 1})
			pt.deleteRowOne()
			data, _ := pt.files(0)
			pt.swapFile(data[0], evRow{1, "a", 2}, evRow{2, "a", 1})
			want := []evRow{{1, "a", 2}, {2, "a", 1}}
			pt.checkRows("swapped", want...)
			data, deletes := pt.files(0)
			if len(deletes) != 1 {
				t.Fatalf("precondition: delete files %v", deletes)
			}
			res := pt.compact(icebergjob.CompactOpts{})
			if res.Status != icebergjob.CompactCompacted || res.FilesRemoved != 0 || res.FilesAdded != 0 || res.DeletesRemoved != 1 {
				t.Fatalf("CompactTable = %+v", res)
			}
			if now, deletes := pt.files(0); !slices.Equal(now, data) || len(deletes) != 0 {
				t.Errorf("data files %v, were %v; delete files %v", now, data, deletes)
			}
			pt.checkRows("compacted", want...)
			if res := pt.compact(icebergjob.CompactOpts{}); res.Status != icebergjob.CompactNothingToDo {
				t.Errorf("a second run = %+v", res)
			}
		})
	}
}

func TestCompactRemovesOneVectorOfAPuffinFile(t *testing.T) {
	pt := newPartTable(t, eventSchema)
	pt.recreate("3", lakekeeper.Layout{})
	pt.appendRows(evRow{1, "a", 1}, evRow{2, "a", 1})
	pt.appendRows(evRow{1, "b", 1}, evRow{2, "b", 1})
	pt.deleteRowOne()
	want := []evRow{{2, "a", 1}, {2, "b", 1}}
	pt.checkRows("deleted", want...)
	before, _ := pt.files(0)
	for left := 1; left >= 0; left-- {
		res := pt.compact(icebergjob.CompactOpts{MaxInputFiles: 1})
		if res.Status != icebergjob.CompactCompacted || res.FilesRemoved != 1 || res.DeletesRemoved != 1 {
			t.Fatalf("CompactTable = %+v", res)
		}
		pt.checkRows(fmt.Sprint(left, " left"), want...)
		now, _ := pt.files(0)
		kept := slices.DeleteFunc(slices.Clone(before), func(p string) bool { return !slices.Contains(now, p) })
		if got := pt.vectorTargets(); len(kept) != left || !slices.Equal(got, kept) {
			t.Errorf("vectors of %v, want those of %v", got, kept)
		}
	}
}

// replace_partitions removes the deletes of the partition it replaces and those
// that no file needs, and keeps those of other partitions, also if all are
// vectors in one Puffin file.
func TestReplacePartitionsPositionDeletes(t *testing.T) {
	for _, version := range []string{"2", "3"} {
		t.Run("v"+version, func(t *testing.T) {
			pt := newPartTable(t, eventSchema)
			pt.recreate(version, lakekeeper.Layout{PartitionBy: []lakekeeper.PartitionField{{SourceColumn: "name", Transform: "identity"}}})
			pt.appendRows(evRow{1, "a", 1}, evRow{2, "a", 1}, evRow{1, "b", 1}, evRow{2, "b", 1}, evRow{1, "c", 1}, evRow{2, "c", 1})
			pt.deleteRowOne()
			pt.checkRows("deleted", evRow{2, "a", 1}, evRow{2, "b", 1}, evRow{2, "c", 1})
			in := func(name string) string {
				t.Helper()
				data, _ := pt.files(0)
				i := slices.IndexFunc(data, func(p string) bool { return strings.Contains(p, "name="+name) })
				if i < 0 {
					t.Fatalf("no file of %s in %v", name, data)
				}
				return data[i]
			}
			pt.swapFile(in("c"), evRow{1, "c", 2})
			pt.checkRows("c swapped", evRow{2, "a", 1}, evRow{2, "b", 1}, evRow{1, "c", 2})
			if deletes := deleteFiles(t, pt.reload()); len(deletes) != 3 {
				t.Fatalf("precondition: delete files %v", deletes)
			}

			pt.commit(pt.write(pt.spec(), events(evRow{1, "a", 2})), icebergjob.WriteModeReplacePartitions)
			pt.checkRows("a replaced", evRow{1, "a", 2}, evRow{2, "b", 1}, evRow{1, "c", 2})
			deletes := deleteFiles(t, pt.reload())
			if len(deletes) != 1 || deletes[0].Partition()[iceberg.PartitionDataIDStart] != "b" {
				t.Fatalf("delete files %v, want that of b", deletes)
			}
			if version == "3" && *deletes[0].ReferencedDataFile() != in("b") {
				t.Errorf("the vector is of %s", *deletes[0].ReferencedDataFile())
			}
			pt.commit(pt.write(pt.spec(), events(evRow{1, "b", 2})), icebergjob.WriteModeReplacePartitions)
			pt.checkRows("b replaced", evRow{1, "a", 2}, evRow{1, "b", 2}, evRow{1, "c", 2})
			if deletes := deleteFiles(t, pt.reload()); len(deletes) != 0 {
				t.Errorf("left delete files %v", deletes)
			}
		})
	}
}

// deleteManifest returns the only delete manifest of tbl and its live entries.
func deleteManifest(t *testing.T, tbl *table.Table) (iceberg.ManifestFile, []iceberg.ManifestEntry) {
	t.Helper()
	fs, err := tbl.FS(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	manifests, err := tbl.CurrentSnapshot().Manifests(fs)
	if err != nil {
		t.Fatal(err)
	}
	manifests = slices.DeleteFunc(manifests, func(m iceberg.ManifestFile) bool { return m.ManifestContent() != iceberg.ManifestContentDeletes })
	if len(manifests) != 1 {
		t.Fatalf("%d delete manifests, want 1", len(manifests))
	}
	entries, err := manifests[0].FetchEntries(fs, true)
	if err != nil {
		t.Fatal(err)
	}
	return manifests[0], entries
}

// editDeletes writes the delete manifest again in place, with EXISTING entries
// that have the data sequence number seq and the files that edit returns. For -1
// the first entry has none, and the others keep theirs.
func (pt *ptab) editDeletes(seq int64, edit func(iceberg.DataFile) iceberg.DataFile) {
	pt.t.Helper()
	tbl := pt.reload()
	m, entries := deleteManifest(pt.t, tbl)
	var buf bytes.Buffer
	w, err := iceberg.NewManifestWriter(tbl.Metadata().Version(), &buf, *tbl.Metadata().PartitionSpecByID(int(m.PartitionSpecID())), tbl.Schema(),
		m.SnapshotID(), iceberg.WithManifestWriterContent(iceberg.ManifestContentDeletes))
	if err != nil {
		pt.t.Fatal(err)
	}
	var want []int64
	for i, e := range entries {
		id, num, df := e.SnapshotID(), seq, edit(e.DataFile())
		if seq < 0 && i > 0 {
			num = e.SequenceNum()
		}
		if want = append(want, num); num < 0 {
			err = w.Add(iceberg.NewManifestEntry(iceberg.EntryStatusADDED, &id, nil, nil, df))
		} else {
			err = w.Existing(iceberg.NewManifestEntry(iceberg.EntryStatusEXISTING, &id, &num, &num, df))
		}
		if err != nil {
			pt.t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		pt.t.Fatal(err)
	}
	manifest := buf.Bytes()
	if seq < 0 {
		manifest = addedToExisting(pt.t, manifest)
	}
	fs, err := tbl.FS(context.Background())
	if err != nil {
		pt.t.Fatal(err)
	}
	if err := fs.(iceio.WriteFileIO).WriteFile(m.FilePath(), manifest); err != nil {
		pt.t.Fatal(err)
	}
	_, entries = deleteManifest(pt.t, pt.reload())
	for i, e := range entries {
		if e.Status() != iceberg.EntryStatusEXISTING || e.SequenceNum() != want[i] {
			pt.t.Fatalf("precondition: status %v, sequence number %d, want %d", e.Status(), e.SequenceNum(), want[i])
		}
	}
}

// addedToExisting changes the status of the first entry of a manifest, an Avro
// file of one deflated block. iceberg-go writes no EXISTING entry without a
// sequence number.
func addedToExisting(t *testing.T, manifest []byte) []byte {
	t.Helper()
	sync := manifest[len(manifest)-16:]
	at := bytes.Index(manifest, sync) + len(sync) // the block: count, size, data, sync
	count, n := binary.Varint(manifest[at:])
	_, m := binary.Varint(manifest[at+n:])
	entries, err := io.ReadAll(flate.NewReader(bytes.NewReader(manifest[at+n+m : len(manifest)-len(sync)])))
	if err != nil || count < 1 || entries[0] != byte(iceberg.EntryStatusADDED)<<1 {
		t.Fatalf("%d entries, the first of %x: %v", count, entries, err)
	}
	entries[0] = byte(iceberg.EntryStatusEXISTING) << 1
	var data bytes.Buffer
	w, _ := flate.NewWriter(&data, flate.DefaultCompression)
	_, _ = w.Write(entries)
	_ = w.Close()
	out := binary.AppendVarint(slices.Clone(manifest[:at+n]), int64(data.Len()))
	return slices.Concat(out, data.Bytes(), sync)
}

// withReference returns a copy of the position delete df, without bounds, that
// names the data file ref, or for "" none.
func withReference(t *testing.T, tbl *table.Table, df iceberg.DataFile, ref string) iceberg.DataFile {
	t.Helper()
	b, err := iceberg.NewDataFileBuilder(*tbl.Metadata().PartitionSpecByID(int(df.SpecID())), df.ContentType(), df.FilePath(), df.FileFormat(),
		df.Partition(), nil, nil, df.Count(), df.FileSizeBytes())
	if err != nil {
		t.Fatal(err)
	}
	if ref != "" {
		b.ReferencedDataFile(ref)
	}
	if table.IsDeletionVector(df) {
		b.ContentOffset(*df.ContentOffset()).ContentSizeInBytes(*df.ContentSizeInBytes())
	}
	return b.Build()
}

// iceberg-go fails a commit that removes a delete without a sequence number, or a
// vector that names no data file, or any delete of a manifest in which an entry
// without a sequence number stays. No cleanup does: the rest of the commit is made
// and the entries stay.
func TestCleanupKeepsUnremovableDelete(t *testing.T) {
	same := func(_ *ptab, df iceberg.DataFile) iceberg.DataFile { return df }
	noReference := func(pt *ptab, df iceberg.DataFile) iceberg.DataFile { return withReference(pt.t, pt.reload(), df, "") }
	for _, tc := range []struct {
		name, version string
		seq           int64
		edit          func(*ptab, iceberg.DataFile) iceberg.DataFile
		shared        bool // with a dead delete that has a sequence number
		refusal       string
	}{
		{"position delete without sequence number", "2", -1, same, false, "has no data sequence number"},
		{"vector without sequence number", "3", -1, same, false, "has no data sequence number"},
		{"vector without data file", "3", 2, noReference, false, "referenced"},
		{"position delete beside one without sequence number", "2", -1, same, true, "found unassigned sequence number"},
		{"vector beside one without sequence number", "3", -1, same, true, "found unassigned sequence number"},
	} {
		for caller, rewrite := range map[string]func(*testing.T, *ptab) []evRow{
			"compaction": func(t *testing.T, pt *ptab) []evRow {
				res := pt.compact(icebergjob.CompactOpts{MinInputFiles: 2})
				if res.Status != icebergjob.CompactCompacted || res.FilesRemoved != 2 || res.DeletesRemoved != 0 {
					t.Fatalf("CompactTable = %+v", res)
				}
				return []evRow{{1, "b", 1}, {2, "b", 1}}
			},
			"replace_partitions": func(t *testing.T, pt *ptab) []evRow {
				pt.commit(pt.write(pt.spec(), events(evRow{1, "b", 2})), icebergjob.WriteModeReplacePartitions)
				return []evRow{{1, "b", 2}}
			},
			"copy_on_write": func(t *testing.T, pt *ptab) []evRow {
				pt.upsertCOW(nameKey, events(evRow{1, "b", 2}))
				return []evRow{{1, "b", 2}, {2, "b", 1}}
			},
		} {
			t.Run(tc.name+"/"+caller, func(t *testing.T) {
				pt := newPartTable(t, eventSchema)
				pt.recreate(tc.version, lakekeeper.Layout{PartitionBy: []lakekeeper.PartitionField{{SourceColumn: "name", Transform: "identity"}}})
				names := []string{"a"}
				if tc.shared {
					names = append(names, "c")
				}
				var old, swapped []evRow
				for _, n := range names {
					old = append(old, evRow{1, n, 1}, evRow{2, n, 1})
					swapped = append(swapped, evRow{1, n, 2})
				}
				pt.appendRows(old...)
				pt.deleteRowOne()
				data, _ := pt.files(0)
				for i, row := range swapped {
					pt.swapFile(data[i], row)
				}
				pt.editDeletes(tc.seq, func(df iceberg.DataFile) iceberg.DataFile { return tc.edit(pt, df) })
				pt.appendRows(evRow{1, "b", 1})
				pt.appendRows(evRow{2, "b", 1})
				pt.checkRows("appended", append([]evRow{{1, "b", 1}, {2, "b", 1}}, swapped...)...)
				tbl := pt.reload()
				_, before := deleteManifest(t, tbl)
				if len(before) != len(names) {
					t.Fatalf("precondition: %d delete entries, want %d", len(before), len(names))
				}
				last := before[len(before)-1].DataFile()
				if err := tbl.NewTransaction().ReplaceFiles(context.Background(), nil, nil, []iceberg.DataFile{last}, nil); err == nil || !strings.Contains(err.Error(), tc.refusal) {
					t.Fatalf("iceberg-go's removal: %v, want %q", err, tc.refusal)
				}

				pt.checkRows("rewritten", append(rewrite(t, pt), swapped...)...)
				_, after := deleteManifest(t, pt.reload())
				if !slices.EqualFunc(after, before, func(a, b iceberg.ManifestEntry) bool {
					return a.DataFile().FilePath() == b.DataFile().FilePath() && a.SequenceNum() == b.SequenceNum()
				}) {
					t.Errorf("delete entries %v, want %v", after, before)
				}
			})
		}
	}
}

// A commit attempt after a conflict removes the deletes that are dead then, not
// those that were when the run planned.
func TestCompactSelectsDeadDeletesAgain(t *testing.T) {
	for _, version := range []string{"2", "3"} {
		t.Run("v"+version, func(t *testing.T) {
			pt := newPartTable(t, eventSchema)
			pt.recreate(version, lakekeeper.Layout{})
			pt.appendRows(evRow{1, "a", 1}, evRow{2, "a", 1})
			// dead leaves a delete in the table whose data file is gone.
			dead := func(ts int64) string {
				pt.deleteRowOne()
				data, _ := pt.files(0)
				pt.swapFile(data[0], evRow{1, "a", ts}, evRow{2, "a", ts})
				_, deletes := pt.files(0)
				if len(deletes) != 1 {
					t.Fatalf("precondition: delete files %v", deletes)
				}
				return deletes[0]
			}
			planned := dead(2)
			hook := &commitHook{Catalog: pt.cat, before: func() {
				if res := pt.compact(icebergjob.CompactOpts{}); res.DeletesRemoved != 1 {
					t.Fatalf("the other compaction = %+v", res)
				}
				if now := dead(3); now == planned {
					t.Fatal("precondition: the same delete file")
				}
			}}
			res := pt.compactOn(hook, icebergjob.CompactOpts{})
			if res.Status != icebergjob.CompactCompacted || res.FilesRemoved != 0 || res.DeletesRemoved != 1 || hook.commits != 2 {
				t.Fatalf("CompactTable = %+v after %d commits", res, hook.commits)
			}
			if deletes := deleteFiles(t, pt.reload()); len(deletes) != 0 {
				t.Errorf("left delete files %v", deletes)
			}
			pt.checkRows("compacted", evRow{1, "a", 3}, evRow{2, "a", 3})
		})
	}
}

// A position delete that names its data file, and has no bounds, stays as long as
// that file does, and no other file needs it. iceberg-go writes the name to v3
// manifests only, and the delete file in v2.
func TestCompactFileScopedPositionDelete(t *testing.T) {
	pt := newPartTable(t, eventSchema)
	pt.recreate("2", lakekeeper.Layout{})
	pt.appendRows(evRow{1, "a", 1}, evRow{2, "a", 1})
	first, _ := pt.files(0)
	pt.appendRows(evRow{3, "a", 1}, evRow{4, "a", 1})
	pt.deleteRowOne()
	deleted := pt.reload().CurrentSnapshot().SequenceNumber
	txn := pt.reload().NewTransaction()
	if err := txn.UpgradeFormatVersion(3); err != nil {
		t.Fatal(err)
	}
	if _, err := txn.Commit(context.Background()); err != nil {
		t.Fatal(err)
	}
	pt.appendRows(evRow{5, "a", 1}) // with a v3 manifest list
	pt.editDeletes(deleted, func(df iceberg.DataFile) iceberg.DataFile { return withReference(t, pt.reload(), df, first[0]) })
	deletes := deleteFiles(t, pt.reload())
	if ref := deletes[0].ReferencedDataFile(); ref == nil || *ref != first[0] || len(deletes[0].LowerBoundValues()) != 0 {
		t.Fatalf("precondition: delete of %v with bounds %v", ref, deletes[0].LowerBoundValues())
	}
	pt.checkRows("deleted", evRow{2, "a", 1}, evRow{3, "a", 1}, evRow{4, "a", 1}, evRow{5, "a", 1})

	pt.upsertCOW(nameKey, events(evRow{5, "a", 2}))
	pt.checkRows("another file rewritten", evRow{2, "a", 1}, evRow{3, "a", 1}, evRow{4, "a", 1}, evRow{5, "a", 2})
	if _, now := pt.files(0); !slices.Equal(now, []string{deletes[0].FilePath()}) {
		t.Fatalf("delete files %v, want %s", now, deletes[0].FilePath())
	}

	pt.swapFile(first[0], evRow{1, "a", 2})
	res := pt.compact(icebergjob.CompactOpts{})
	if res.Status != icebergjob.CompactCompacted || res.FilesRemoved != 0 || res.DeletesRemoved != 1 {
		t.Fatalf("CompactTable = %+v", res)
	}
	pt.checkRows("compacted", evRow{1, "a", 2}, evRow{3, "a", 1}, evRow{4, "a", 1}, evRow{5, "a", 2})
}

// A position delete or vector applies to a file with its own sequence number, so
// it stays as long as the file does.
func TestCompactKeepsDeleteOfEqualSequence(t *testing.T) {
	for _, version := range []string{"2", "3"} {
		t.Run("v"+version, func(t *testing.T) {
			pt := newPartTable(t, eventSchema)
			pt.recreate(version, lakekeeper.Layout{PartitionBy: []lakekeeper.PartitionField{{SourceColumn: "name", Transform: "identity"}}})
			pt.appendRows(evRow{1, "a", 1}, evRow{2, "a", 1}, evRow{1, "b", 1}, evRow{2, "b", 1})
			added := pt.reload().CurrentSnapshot().SequenceNumber
			pt.deleteRowOne()
			pt.editDeletes(added, func(df iceberg.DataFile) iceberg.DataFile { return df })
			want := []evRow{{2, "a", 1}, {2, "b", 1}}
			pt.checkRows("deleted", want...)
			for left := 1; left >= 0; left-- {
				res := pt.compact(icebergjob.CompactOpts{MaxInputFiles: 1})
				if res.Status != icebergjob.CompactCompacted || res.FilesRemoved != 1 || res.DeletesRemoved != 1 {
					t.Fatalf("CompactTable = %+v", res)
				}
				if deletes := deleteFiles(t, pt.reload()); len(deletes) != left {
					t.Errorf("delete files %v, want %d", deletes, left)
				}
				pt.checkRows(fmt.Sprint(left, " left"), want...)
			}
		})
	}
}
