package goplane

import (
	"context"
	"fmt"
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
	"github.com/apache/iceberg-go/table"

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

func liveFiles(t *testing.T, tbl *table.Table) (data, deletes []string, pending int64) {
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
			switch df := e.DataFile(); df.ContentType() {
			case iceberg.EntryContentData:
				data = append(data, df.FilePath())
			case iceberg.EntryContentEqDeletes:
				pending += df.Count()
				fallthrough
			default:
				deletes = append(deletes, df.FilePath())
			}
		}
	}
	slices.Sort(data)
	slices.Sort(deletes)
	return data, deletes, pending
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
