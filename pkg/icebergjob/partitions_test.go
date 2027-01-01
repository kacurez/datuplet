package icebergjob

import (
	"context"
	"fmt"
	"math"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	icebergtable "github.com/apache/iceberg-go/table"
	"github.com/google/uuid"
)

func TestPartitionKey(t *testing.T) {
	one := iceberg.NewPartitionSpecID(1, iceberg.PartitionField{SourceIDs: []int{1}, FieldID: 1000, Name: "p", Transform: iceberg.IdentityTransform{}})
	key := func(v any) string {
		t.Helper()
		k, err := partitionKey(one, map[int]any{1000: v})
		if err != nil {
			t.Fatal(err)
		}
		return k
	}
	id := uuid.New()
	for _, same := range [][2]any{
		{iceberg.Date(20000), int32(20000)},
		{int32(7), int64(7)},
		{iceberg.Timestamp(5), int64(5)},
		{math.NaN(), math.Float64frombits(math.Float64bits(math.NaN()) ^ 1<<63)},
		{id, id[:]},
	} {
		if key(same[0]) != key(same[1]) {
			t.Errorf("%T(%v) and %T(%v) have different keys", same[0], same[0], same[1], same[1])
		}
	}
	seen := map[string]any{}
	for _, v := range []any{nil, "", "null", "1", int64(1), int64(0), false, true, 1.0, 0.0, math.Copysign(0, -1), []byte{}, []byte("1")} {
		k := key(v)
		if prev, dup := seen[k]; dup {
			t.Errorf("%T(%v) and %T(%v) share a key", prev, prev, v, v)
		}
		seen[k] = v
	}
	if k, err := partitionKey(one, map[int]any{}); err != nil || k != key(nil) {
		t.Errorf("missing value: %q, %v; want the key of null", k, err)
	}
	if _, err := partitionKey(one, map[int]any{1000: struct{}{}}); err == nil {
		t.Error("no error for an unknown value type")
	}

	two := iceberg.NewPartitionSpecID(1,
		iceberg.PartitionField{SourceIDs: []int{1}, FieldID: 1000, Name: "p", Transform: iceberg.IdentityTransform{}},
		iceberg.PartitionField{SourceIDs: []int{2}, FieldID: 1001, Name: "q", Transform: iceberg.IdentityTransform{}})
	a, _ := partitionKey(two, map[int]any{1000: "a|s1:b", 1001: "c"})
	b, _ := partitionKey(two, map[int]any{1000: "a", 1001: "b|s1:c"})
	if a == b {
		t.Error("the separator in a value makes two tuples equal")
	}
}

func TestFilesOfPartitions(t *testing.T) {
	spec := iceberg.NewPartitionSpecID(1,
		iceberg.PartitionField{SourceIDs: []int{2}, FieldID: 1000, Name: "name", Transform: iceberg.IdentityTransform{}},
		iceberg.PartitionField{SourceIDs: []int{1}, FieldID: 1001, Name: "b", Transform: iceberg.BucketTransform{NumBuckets: 4}})
	older := iceberg.NewPartitionSpecID(2, spec.Field(0))
	tuple := func(name, bucket any) map[int]any { return map[int]any{1000: name, 1001: bucket} }
	file := func(spec iceberg.PartitionSpec, content iceberg.ManifestEntryContent, path string, tuple map[int]any, ref string) iceberg.DataFile {
		b, err := iceberg.NewDataFileBuilder(spec, content, path, iceberg.ParquetFile, tuple, nil, nil, 1, 1)
		if err != nil {
			t.Fatal(err)
		}
		if ref != "" {
			b.ReferencedDataFile(ref)
		}
		return b.Build()
	}
	// bounded is a position delete file without a reference whose file_path
	// bounds are lower and upper.
	bounded := func(path string, tuple map[int]any, lower, upper string) iceberg.DataFile {
		b, err := iceberg.NewDataFileBuilder(spec, iceberg.EntryContentPosDeletes, path, iceberg.ParquetFile, tuple, nil, nil, 1, 1)
		if err != nil {
			t.Fatal(err)
		}
		return b.LowerBoundValues(map[int][]byte{deleteFilePathID: []byte(lower)}).UpperBoundValues(map[int][]byte{deleteFilePathID: []byte(upper)}).Build()
	}
	const isData, pos, eq = iceberg.EntryContentData, iceberg.EntryContentPosDeletes, iceberg.EntryContentEqDeletes
	data := []iceberg.DataFile{
		file(spec, isData, "a0", tuple("a", int32(0)), ""),
		file(spec, isData, "a0-2", tuple("a", int32(0)), ""),
		file(spec, isData, "a1", tuple("a", int32(1)), ""),
		file(spec, isData, "null0", tuple(nil, int32(0)), ""),
		file(spec, isData, "empty0", tuple("", int32(0)), ""),
	}
	deletes := []iceberg.DataFile{
		file(spec, pos, "pos-a0", tuple("a", int32(0)), ""),
		file(spec, eq, "eq-a0", tuple("a", int32(0)), ""),
		file(spec, eq, "eq-a1", tuple("a", int32(1)), ""),
		file(*iceberg.UnpartitionedSpec, eq, "global", nil, ""),
		file(*iceberg.UnpartitionedSpec, pos, "ref-a0", nil, "a0"),
		file(*iceberg.UnpartitionedSpec, pos, "ref-a1", nil, "a1"),
		file(older, eq, "older-a", map[int]any{1000: "a"}, ""),
		file(spec, pos, "a0-ref-a1", tuple("a", int32(0)), "a1"),
		file(spec, pos, "a1-ref-a0", tuple("a", int32(1)), "a0"),
		bounded("a0-bound-a1", tuple("a", int32(0)), "a1", "a1"),
		bounded("a0-bounds", tuple("a", int32(0)), "a0", "a0-2"),
	}
	paths := func(files []iceberg.DataFile) string {
		var out []string
		for _, f := range files {
			out = append(out, f.FilePath())
		}
		return strings.Join(out, " ")
	}
	for _, tc := range []struct {
		tuples               []map[int]any
		wantData, wantDelete string
	}{
		{[]map[int]any{tuple("a", int32(0)), tuple("a", int32(0)), tuple("z", int32(0))}, "a0 a0-2", "pos-a0 eq-a0 ref-a0 a1-ref-a0 a0-bounds"},
		{[]map[int]any{tuple(nil, int32(0))}, "null0", ""},
		{[]map[int]any{tuple("", int32(0)), tuple("a", int32(1))}, "a1 empty0", "eq-a1 ref-a1 a0-ref-a1 a0-bound-a1"},
		{nil, "", ""},
	} {
		oldData, oldDeletes, err := filesOfPartitions(spec, tc.tuples, data, deletes)
		if err != nil || paths(oldData) != tc.wantData || paths(oldDeletes) != tc.wantDelete {
			t.Errorf("%v: data %q deletes %q err %v, want %q and %q", tc.tuples, paths(oldData), paths(oldDeletes), err, tc.wantData, tc.wantDelete)
		}
	}

	_, _, err := filesOfPartitions(spec, nil, append(data, file(older, isData, "old", map[int]any{1000: "z"}, "")), nil)
	if err == nil || !strings.Contains(err.Error(), "older partition spec (spec id 2, current 1); run a replace first") {
		t.Errorf("file of another spec: err = %v", err)
	}
}

// checkReplacePartitions runs REPLACE_PARTITIONS commits against ident,
// partitioned by identity(name). racing wraps a catalog so that its first
// table commit runs the given function first and ends in a 409.
func checkReplacePartitions(t *testing.T, cat catalog.Catalog, ident icebergtable.Identifier,
	write func(file string, ids []int64, name string) string, racing func(race func()) catalog.Catalog) {
	t.Helper()
	ctx := context.Background()
	n := 0
	// add writes one file per name (empty: null) with the given ids and
	// commits them.
	add := func(cat catalog.Catalog, mode WriteMode, key string, rows map[string][]int64) (*CommitResult, map[string]string) {
		t.Helper()
		var paths []string
		part := &PartitionedFiles{SpecID: mustLoad(t, cat, ident).Metadata().DefaultPartitionSpec()}
		byName := map[string]string{}
		for name, ids := range rows {
			n++
			byName[name] = write(fmt.Sprintf("name=%s/f-%d.parquet", name, n), ids, name)
			paths = append(paths, byName[name])
			var v any
			if name != "" {
				v = name
			}
			part.Tuples = append(part.Tuples, map[int]any{iceberg.PartitionDataIDStart: v})
		}
		res, err := CommitTableFiles(ctx, cat, ident, paths, part, mode, nil, key)
		if err != nil {
			t.Fatalf("%s %s: %v", mode, key, err)
		}
		return res, byName
	}
	check := func(step string, deletes int, want ...int64) {
		t.Helper()
		tbl := mustLoad(t, cat, ident)
		if got := scanIDs(t, tbl); !slices.Equal(got, want) {
			t.Fatalf("%s: rows %v, want %v", step, got, want)
		}
		if _, got := liveCounts(t, tbl); got != deletes {
			t.Fatalf("%s: %d delete files, want %d", step, got, deletes)
		}
	}
	live := func(path string) bool {
		t.Helper()
		data, err := snapshotDataPaths(ctx, mustLoad(t, cat, ident))
		if err != nil {
			t.Fatal(err)
		}
		return slices.Contains(data, path)
	}

	add(cat, WriteModeReplacePartitions, "first", map[string][]int64{"a": {1, 2}})
	_, seeded := add(cat, WriteModeAppend, "seed", map[string][]int64{"b": {3, 4, 7}, "": {5, 6}})
	check("seed", 0, 1, 2, 3, 4, 5, 6, 7)
	positionDelete(t, cat, ident, 1)
	positionDelete(t, cat, ident, 3)
	equalityDelete(t, cat, ident, 2, "a")
	equalityDelete(t, cat, ident, 4, "b")
	check("deletes", 4, 5, 6, 7)

	// Rows 1 and 2 are written again: a surviving delete could hide them.
	next := mustLoad(t, cat, ident).Metadata().NextRowID()
	rows := map[string][]int64{"a": {1, 2, 8}}
	res, a := add(cat, WriteModeReplacePartitions, "k1", rows)
	check("replace a", 2, 1, 2, 5, 6, 7, 8)
	if !live(seeded["b"]) || !live(seeded[""]) {
		t.Fatal("replacing partition a removed files of other partitions")
	}
	if tbl := mustLoad(t, cat, ident); tbl.Metadata().Version() >= 3 {
		checkLineage(t, tbl, next, 3, next+3)
	}

	add(cat, WriteModeReplacePartitions, "k2", map[string][]int64{"": {6, 9}})
	check("replace null", 2, 1, 2, 6, 7, 8, 9)
	if live(seeded[""]) || !live(a["a"]) || !live(seeded["b"]) {
		t.Fatal("replacing the null partition did not replace exactly its files")
	}

	// The retry of k1 must not touch what came after it.
	add(cat, WriteModeAppend, "later", map[string][]int64{"a": {10}})
	again, err := CommitTableFiles(ctx, cat, ident, []string{a["a"]}, tuples("a"), WriteModeReplacePartitions, nil, "k1")
	if err != nil || !again.IdempotencyHit || again.SnapshotIDAfter != res.SnapshotIDAfter {
		t.Fatalf("retry = %+v, %v; want an idempotency hit on %s", again, err, res.SnapshotIDAfter)
	}
	check("retry", 2, 1, 2, 6, 7, 8, 9, 10)

	snapshots := len(mustLoad(t, cat, ident).Metadata().Snapshots())
	if res, err := CommitTableFiles(ctx, cat, ident, nil, nil, WriteModeReplacePartitions, nil, "none"); err != nil || res.SnapshotIDAfter != "" {
		t.Fatalf("commit without files = %+v, %v; want no snapshot", res, err)
	}
	if got := len(mustLoad(t, cat, ident).Metadata().Snapshots()); got != snapshots {
		t.Fatalf("%d snapshots after a commit without files, want %d", got, snapshots)
	}

	// A concurrent append to another partition is kept; one to the replaced
	// partition is replaced, also when the partition was empty at planning.
	raced := false
	add(racing(func() {
		raced = true
		add(cat, WriteModeAppend, "race", map[string][]int64{"b": {11}, "new": {12}})
	}), WriteModeReplacePartitions, "k3", map[string][]int64{"new": {13}})
	if !raced {
		t.Fatal("no concurrent append happened")
	}
	check("race", 2, 1, 2, 6, 7, 8, 9, 10, 11, 13)
}

func TestReplacePartitions(t *testing.T) {
	// With retries left on the table iceberg-go would replay the v2 commit
	// after a conflict, without selecting the files again.
	for version, retries := range map[string]string{"2": "4", "3": "0"} {
		t.Run("v"+version, func(t *testing.T) {
			fx := newCommitSharedFixture(t, icebergtable.Identifier{"ns1", "base"})
			ident := partTable(t, fx, "rp", true, iceberg.Properties{
				icebergtable.PropertyFormatVersion: version,
				icebergtable.CommitNumRetriesKey:   retries,
				icebergtable.WriteDeleteModeKey:    icebergtable.WriteModeMergeOnRead,
			})
			checkReplacePartitions(t, fx.cat, ident, func(file string, ids []int64, name string) string {
				return writeRows(t, fx, ident, file, ids, name)
			}, func(race func()) catalog.Catalog { return &raceCatalog{Catalog: fx.cat, race: race} })
		})
	}
}

func TestReplacePartitionsRejected(t *testing.T) {
	ctx := context.Background()
	fx := newCommitSharedFixture(t, icebergtable.Identifier{"ns1", "base"})
	flat := partTable(t, fx, "flat", false, nil)
	path := writeRows(t, fx, flat, "f.parquet", []int64{1}, "a")
	if _, err := CommitTableFiles(ctx, fx.cat, flat, []string{path}, nil, WriteModeReplacePartitions, nil, "k"); err == nil || !strings.Contains(err.Error(), "unpartitioned") {
		t.Fatalf("unpartitioned table: err = %v", err)
	}

	// Partition metadata of a spec that partitions nothing: every file has
	// the same tuple, so the commit would replace the whole table.
	void := icebergtable.Identifier{"ns1", "void"}
	id := iceberg.PartitionDataIDStart
	voidSpec, err := iceberg.NewPartitionSpecOpts(iceberg.AddPartitionFieldByName("name", "name_void", iceberg.VoidTransform{}, partIceSchema, &id))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fx.cat.CreateTable(ctx, void, partIceSchema, catalog.WithPartitionSpec(&voidSpec)); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		ident icebergtable.Identifier
		tuple map[int]any
	}{{flat, map[int]any{}}, {void, map[int]any{id: nil}}} {
		part := &PartitionedFiles{SpecID: mustLoad(t, fx.cat, tc.ident).Metadata().DefaultPartitionSpec(), Tuples: []map[int]any{tc.tuple}}
		seed := writeRows(t, fx, tc.ident, "seed.parquet", []int64{1}, "a")
		if _, err := CommitTableFiles(ctx, fx.cat, tc.ident, []string{seed}, part, WriteModeAppend, nil, "seed"); err != nil {
			t.Fatal(err)
		}
		next := writeRows(t, fx, tc.ident, "next.parquet", []int64{2}, "b")
		if _, err := CommitTableFiles(ctx, fx.cat, tc.ident, []string{next}, part, WriteModeReplacePartitions, nil, "next"); err == nil || !strings.Contains(err.Error(), "is unpartitioned") {
			t.Errorf("%v with partition metadata: err = %v", tc.ident, err)
		}
		if got := scanIDs(t, mustLoad(t, fx.cat, tc.ident)); !slices.Equal(got, []int64{1}) {
			t.Errorf("%v: rows %v, want [1]", tc.ident, got)
		}
	}

	ident := partTable(t, fx, "part", true, nil)
	a := writeRows(t, fx, ident, "name=a/f-0.parquet", []int64{1}, "a")
	if _, err := CommitTableFiles(ctx, fx.cat, ident, []string{a}, tuples("a"), WriteModeAppend, nil, "k"); err != nil {
		t.Fatal(err)
	}
	txn := mustLoad(t, fx.cat, ident).NewTransaction()
	if err := txn.UpdateSpec(true).AddField("id", iceberg.BucketTransform{NumBuckets: 4}, "id_bucket_4").Commit(); err != nil {
		t.Fatal(err)
	}
	if _, err := txn.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	part := &PartitionedFiles{SpecID: mustLoad(t, fx.cat, ident).Metadata().DefaultPartitionSpec(),
		Tuples: []map[int]any{{iceberg.PartitionDataIDStart: "a", iceberg.PartitionDataIDStart + 1: int32(0)}}}
	b := writeRows(t, fx, ident, "name=a/f-1.parquet", []int64{2}, "a")
	if _, err := CommitTableFiles(ctx, fx.cat, ident, []string{b}, part, WriteModeReplacePartitions, nil, "k2"); err == nil || !strings.Contains(err.Error(), "older partition spec") {
		t.Fatalf("files of an older spec: err = %v", err)
	}
	if got := scanIDs(t, mustLoad(t, fx.cat, ident)); !slices.Equal(got, []int64{1}) {
		t.Fatalf("rows %v, want [1]", got)
	}
}

// writePositionDelete commits a v2 position delete file tagged with the
// partition name=tag that deletes row 0 of the data file target, which only
// its equal file_path bounds name (iceberg-go writes no referenced_data_file
// into v2 manifests).
func writePositionDelete(t *testing.T, fx *commitSharedFixture, ident icebergtable.Identifier, file, tag, target string) {
	t.Helper()
	tbl := mustLoad(t, fx.cat, ident)
	sc, err := icebergtable.SchemaToArrowSchema(iceberg.PositionalDeleteSchema, nil, true, false)
	if err != nil {
		t.Fatal(err)
	}
	b := array.NewRecordBuilder(memory.NewGoAllocator(), sc)
	defer b.Release()
	b.Field(0).(*array.StringBuilder).Append(target)
	b.Field(1).(*array.Int64Builder).Append(0)
	rec := b.NewRecordBatch()
	defer rec.Release()
	path := strings.TrimRight(tbl.Location(), "/") + "/data/" + file
	out, err := os.Create(strings.TrimPrefix(path, "file://"))
	if err != nil {
		t.Fatal(err)
	}
	w, err := pqarrow.NewFileWriter(sc, out, nil, pqarrow.DefaultWriterProps())
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Write(rec); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(strings.TrimPrefix(path, "file://"))
	if err != nil {
		t.Fatal(err)
	}
	df, err := iceberg.NewDataFileBuilder(tbl.Spec(), iceberg.EntryContentPosDeletes, path, iceberg.ParquetFile,
		map[int]any{iceberg.PartitionDataIDStart: tag}, nil, nil, 1, info.Size())
	if err != nil {
		t.Fatal(err)
	}
	bound := map[int][]byte{deleteFilePathID: []byte(target)}
	addDelete(t, fx, ident, df.LowerBoundValues(bound).UpperBoundValues(bound).Build())
}

func addDelete(t *testing.T, fx *commitSharedFixture, ident icebergtable.Identifier, df iceberg.DataFile) {
	t.Helper()
	ctx := context.Background()
	txn := mustLoad(t, fx.cat, ident).NewTransaction()
	if err := txn.NewRowDelta(nil).AddDeletes(df).Commit(ctx); err != nil {
		t.Fatalf("RowDelta: %v", err)
	}
	if _, err := txn.Commit(ctx); err != nil {
		t.Fatalf("commit delete file: %v", err)
	}
}

// retagDeletionVector deletes the row id with a deletion vector tagged with
// the partition name=tag: it commits the delete, rolls it back and adds the
// written vector again under that tuple.
func retagDeletionVector(t *testing.T, fx *commitSharedFixture, ident icebergtable.Identifier, tag string, id int64) {
	t.Helper()
	ctx := context.Background()
	before := mustLoad(t, fx.cat, ident)
	_, had, err := currentSnapshotFiles(ctx, before)
	if err != nil {
		t.Fatal(err)
	}
	positionDelete(t, fx.cat, ident, id)
	tbl := mustLoad(t, fx.cat, ident)
	_, deletes, err := currentSnapshotFiles(ctx, tbl)
	if err != nil {
		t.Fatal(err)
	}
	i := slices.IndexFunc(deletes, func(df iceberg.DataFile) bool {
		return !slices.ContainsFunc(had, func(h iceberg.DataFile) bool { return h.FilePath() == df.FilePath() })
	})
	if i < 0 || deletes[i].ReferencedDataFile() == nil {
		t.Fatalf("no new deletion vector among %d delete files", len(deletes))
	}
	dv := deletes[i]
	txn := tbl.NewTransaction()
	if err := txn.RollbackToSnapshot(before.CurrentSnapshot().SnapshotID); err != nil {
		t.Fatal(err)
	}
	if _, err := txn.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	b, err := iceberg.NewDataFileBuilder(tbl.Spec(), dv.ContentType(), dv.FilePath(), dv.FileFormat(),
		map[int]any{iceberg.PartitionDataIDStart: tag}, nil, nil, dv.Count(), dv.FileSizeBytes())
	if err != nil {
		t.Fatal(err)
	}
	addDelete(t, fx, ident, b.ReferencedDataFile(*dv.ReferencedDataFile()).
		ContentOffset(*dv.ContentOffset()).ContentSizeInBytes(*dv.ContentSizeInBytes()).Build())
}

// A position delete file that names one data file goes with that file, not
// with the partition it is tagged with.
func TestReplacePartitionsKeepsDeletesOfOtherPartitions(t *testing.T) {
	ctx := context.Background()
	for version, name := range map[string]string{"2": "bounds", "3": "reference"} {
		t.Run(name, func(t *testing.T) {
			fx := newCommitSharedFixture(t, icebergtable.Identifier{"ns1", "base"})
			ident := partTable(t, fx, "cross", true, iceberg.Properties{
				icebergtable.PropertyFormatVersion: version,
				icebergtable.CommitNumRetriesKey:   "0",
				icebergtable.WriteDeleteModeKey:    icebergtable.WriteModeMergeOnRead,
			})
			commit := func(mode WriteMode, key string, paths []string, part *PartitionedFiles) {
				t.Helper()
				if _, err := CommitTableFiles(ctx, fx.cat, ident, paths, part, mode, nil, key); err != nil {
					t.Fatalf("%s: %v", key, err)
				}
			}
			a := writeRows(t, fx, ident, "name=a/0.parquet", []int64{1, 2}, "a")
			b := writeRows(t, fx, ident, "name=b/0.parquet", []int64{3, 4}, "b")
			commit(WriteModeAppend, "seed", []string{a, b}, tuples("a", "b"))
			if version == "3" {
				retagDeletionVector(t, fx, ident, "a", 3)
				retagDeletionVector(t, fx, ident, "b", 1)
			} else {
				writePositionDelete(t, fx, ident, "tag-a-of-b.parquet", "a", b)
				writePositionDelete(t, fx, ident, "tag-b-of-a.parquet", "b", a)
			}
			if got := scanIDs(t, mustLoad(t, fx.cat, ident)); !slices.Equal(got, []int64{2, 4}) {
				t.Fatalf("setup: rows %v, want [2 4]", got)
			}

			commit(WriteModeReplacePartitions, "replace", []string{writeRows(t, fx, ident, "name=a/1.parquet", []int64{1, 5}, "a")}, tuples("a"))
			tbl := mustLoad(t, fx.cat, ident)
			if got := scanIDs(t, tbl); !slices.Equal(got, []int64{1, 4, 5}) {
				t.Errorf("rows %v, want [1 4 5]: row 3 of partition b was deleted", got)
			}
			if _, deletes := liveCounts(t, tbl); deletes != 1 {
				t.Errorf("%d delete files, want only the one of partition b's file", deletes)
			}
		})
	}
}
