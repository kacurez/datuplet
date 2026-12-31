package goplane

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"path"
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

func (pt *ptab) openKeys(maxKeys int64, key ...string) (datagateway.KeySet, error) {
	spec := pt.tbl.Spec()
	pt.n++
	return pt.p.OpenKeySet(datagateway.KeySetSpec{Key: key, MaxKeys: maxKeys, Table: "ns.tbl", PartitionSpec: &spec, TableSchema: pt.tbl.Schema(),
		DataPrefix: strings.TrimRight(pt.tbl.Location(), "/") + "/data/", FilePrefix: fmt.Sprintf("part-unit-deletes%d", pt.n)})
}

// upsertFiles writes each of recs with a writer of its own and returns the data
// files and the delete files.
func (pt *ptab) upsertFiles(key []string, recs ...arrow.RecordBatch) (data, deletes []datagateway.WrittenFile) {
	pt.t.Helper()
	keys, err := pt.openKeys(1000, key...)
	if err != nil {
		pt.t.Fatal(err)
	}
	for _, rec := range recs {
		spec := pt.spec()
		spec.Schema, spec.Keys = rec.Schema(), keys
		data = append(data, pt.write(spec, rec)...)
	}
	if deletes, err = keys.WriteDeletes(context.Background()); err != nil {
		pt.t.Fatal(err)
	}
	return data, deletes
}

func (pt *ptab) commitUpsert(files []datagateway.WrittenFile) error {
	part := &icebergjob.PartitionedFiles{SpecID: files[0].SpecID}
	var paths []string
	for _, f := range files {
		paths = append(paths, f.Path)
		part.Tuples = append(part.Tuples, f.Partition)
		part.SortOrderIDs = append(part.SortOrderIDs, f.SortOrderID)
		part.EqualityIDs = append(part.EqualityIDs, f.EqualityIDs)
	}
	_, err := icebergjob.CommitTableFiles(context.Background(), pt.cat, pt.ident, paths, part, icebergjob.WriteModeUpsert, nil, files[0].Path)
	return err
}

func (pt *ptab) upsert(key []string, recs ...arrow.RecordBatch) {
	pt.t.Helper()
	data, deletes := pt.upsertFiles(key, recs...)
	if err := pt.commitUpsert(append(data, deletes...)); err != nil {
		pt.t.Fatal(err)
	}
}

// rows returns the table's rows as iceberg-go's scan reads them, after checking
// that the gateway's reader returns the same.
func (pt *ptab) rows() []string {
	pt.t.Helper()
	at, err := pt.reload().Scan().ToArrowTable(context.Background())
	if err != nil {
		pt.t.Fatal(err)
	}
	defer at.Release()
	tr := array.NewTableReader(at, 0)
	defer tr.Release()
	var recs []arrow.RecordBatch
	for tr.Next() {
		rec := tr.RecordBatch()
		rec.Retain()
		recs = append(recs, rec)
	}
	want := allRows(recs)
	got, err := pt.gatewayRows()
	if err != nil {
		pt.t.Fatal(err)
	}
	if !slices.Equal(got, want) {
		pt.t.Errorf("the gateway reads\n%v\niceberg-go\n%v", got, want)
	}
	return want
}

func (pt *ptab) gatewayRows() ([]string, error) {
	p := New(Config{Tables: &testTables{cat: pt.cat}})
	defer p.Close()
	tr, err := p.OpenTableReader(context.Background(), datagateway.ReaderSpec{Namespace: "ns", Table: "tbl"})
	if err != nil {
		return nil, err
	}
	defer tr.Close()
	var recs []arrow.RecordBatch
	for {
		part, err := tr.NextPart(context.Background())
		if err != nil {
			break // io.EOF
		}
		for {
			rec, err := part.Records.Next(context.Background())
			if rec == nil {
				if !strings.Contains(err.Error(), "EOF") {
					return nil, err
				}
				break
			}
			recs = append(recs, rec)
		}
	}
	return allRows(recs), nil
}

func allRows(recs []arrow.RecordBatch) (rows []string) {
	for _, rec := range recs {
		for i := range int(rec.NumRows()) {
			var row []string
			for _, c := range rec.Columns() {
				row = append(row, c.ValueStr(i))
			}
			rows = append(rows, strings.Join(row, "|"))
		}
	}
	slices.Sort(rows)
	return rows
}

func fieldIDs(t *testing.T, path string) (ids []string) {
	t.Helper()
	f := readFooter(t, path)
	for i, name := range f.names {
		ids = append(ids, fmt.Sprintf("%s=%d", name, f.fieldIDs[i]))
	}
	return ids
}

func TestUpsertFiles(t *testing.T) {
	pt := newPartTable(t, eventSchema, identityDay()...)
	data, deletes := pt.upsertFiles([]string{"ts", "id", "name"},
		events(evRow{1, "a", 0}, evRow{2, "b", 0}, evRow{3, "a", 1}), events(evRow{4, "a", 2}, evRow{1, "a", dayMicros}))
	got := map[string]int64{}
	for _, f := range deletes {
		got[tupleString(pt.tbl, f.Partition)] += f.Rows
		if dir := path.Dir(f.Path); !slices.ContainsFunc(data, func(d datagateway.WrittenFile) bool { return path.Dir(d.Path) == dir }) {
			t.Errorf("%s is not next to data files", f.Path)
		}
		if ids := fieldIDs(t, localPath(f.Path)); !slices.Equal(ids, []string{"ts=3", "id=1", "name=2"}) || !slices.Equal(f.EqualityIDs, []int{3, 1, 2}) {
			t.Errorf("delete file has the columns %v, equality ids %v", ids, f.EqualityIDs)
		}
		if f.SortOrderID != 0 || f.SpecID != pt.tbl.Metadata().DefaultPartitionSpec() {
			t.Errorf("delete file %+v", f)
		}
	}
	want := map[string]int64{}
	for _, r := range []evRow{{1, "a", 0}, {2, "b", 0}, {3, "a", 1}, {4, "a", 2}, {1, "a", dayMicros}} {
		want[expectedTuple(r)]++
	}
	if len(deletes) != 3 || fmt.Sprint(got) != fmt.Sprint(want) {
		t.Errorf("%d delete files with the keys %v, want %v", len(deletes), got, want)
	}
	for _, f := range data {
		if ids := fieldIDs(t, localPath(f.Path)); !slices.Equal(ids, []string{"id=1", "name=2", "ts=3"}) || f.EqualityIDs != nil {
			t.Errorf("data file has the columns %v, equality ids %v", ids, f.EqualityIDs)
		}
	}
	// Any other writer still leaves the ids out.
	if ids := fieldIDs(t, localPath(pt.write(pt.spec(), events(evRow{1, "a", 0}))[0].Path)); !slices.Equal(ids, []string{"id=-1", "name=-1", "ts=-1"}) {
		t.Errorf("an append has the columns %v", ids)
	}
}

func TestUpsertNoRows(t *testing.T) {
	pt := newPartTable(t, eventSchema)
	if data, deletes := pt.upsertFiles([]string{"id"}, events()); len(data)+len(deletes) != 0 {
		t.Errorf("files without rows: %v, %v", data, deletes)
	}
}

func TestUpsertRefusesKeys(t *testing.T) {
	for name, tc := range map[string]struct {
		key  []string
		max  int64
		recs []arrow.RecordBatch
		want string
	}{
		"in one batch":   {[]string{"id"}, 10, []arrow.RecordBatch{events(evRow{7, "a", 0}, evRow{7, "b", 0})}, "the key (id=7) was written twice"},
		"in two writers": {[]string{"id", "name"}, 10, []arrow.RecordBatch{events(evRow{7, "a", 0}), events(evRow{7, "b", 0}, evRow{7, "a", 1})}, `the key (id=7, name="a") was written twice`},
		"null":           {[]string{"id", "name"}, 10, []arrow.RecordBatch{events(evRow{7, "", 0})}, `no value in column "name"`},
		"too many":       {[]string{"id"}, 2, []arrow.RecordBatch{events(evRow{1, "a", 0}, evRow{2, "a", 0}), events(evRow{3, "a", 0})}, "more than 2 keys in one run (gateway.upsertMaxKeys), which are kept in memory; split the rows into smaller runs"},
		"no column":      {[]string{"nope"}, 2, nil, `no column "nope"`},
	} {
		for _, fields := range [][]lakekeeper.PartitionField{nil, {{SourceColumn: "id", Transform: "bucket[4]"}}} {
			pt := newPartTable(t, eventSchema, fields...)
			keys, err := pt.openKeys(tc.max, tc.key...)
			for _, rec := range tc.recs {
				if err != nil {
					break
				}
				spec := pt.spec()
				spec.Keys = keys
				w := openWriter(t, pt.p, spec)
				rec.Retain() // write releases it, and there are two layouts
				write(t, w, rec)
				_, err = w.Close(context.Background())
			}
			if !errors.Is(err, datagateway.ErrInvalidKey) || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("%s: err = %v, want %q", name, err, tc.want)
			}
		}
	}
	pt := newPartTable(t, eventSchema)
	keys, err := pt.openKeys(1, "id")
	if err != nil {
		t.Fatal(err)
	}
	spec := pt.spec()
	spec.Keys, spec.Schema = keys, arrow.NewSchema(eventSchema.Fields()[1:], nil)
	if _, err := pt.p.OpenTableWriter(context.Background(), spec); !errors.Is(err, datagateway.ErrInvalidKey) {
		t.Errorf("rows without the key column: %v", err)
	}
}

// Keys with the same hash are different keys.
func TestUpsertHashCollision(t *testing.T) {
	pt := newPartTable(t, eventSchema, lakekeeper.PartitionField{SourceColumn: "id", Transform: "bucket[2]"})
	write := func(recs ...arrow.RecordBatch) ([]datagateway.WrittenFile, error) {
		keys, err := pt.openKeys(100, "id", "name")
		if err != nil {
			t.Fatal(err)
		}
		keys.(*keySet).hash = func([]byte) uint64 { return math.MaxUint64 }
		for _, rec := range recs {
			spec := pt.spec()
			spec.Keys = keys
			w := openWriter(t, pt.p, spec)
			write(t, w, rec)
			if _, err := w.Close(context.Background()); err != nil {
				return nil, err
			}
		}
		return keys.WriteDeletes(context.Background())
	}
	files, err := write(events(evRow{1, "a", 0}, evRow{2, "a", 0}, evRow{1, "ab", 0}), events(evRow{3, "a", 0}, evRow{1, "b", 0}))
	if err != nil {
		t.Fatal(err)
	}
	var rows int64
	for _, f := range files {
		rows += f.Rows
	}
	if rows != 5 {
		t.Errorf("%d keys, want 5", rows)
	}
	_, err = write(events(evRow{1, "a", 0}, evRow{2, "a", 0}), events(evRow{3, "a", 0}, evRow{2, "a", 1}))
	if !errors.Is(err, datagateway.ErrInvalidKey) || !strings.Contains(err.Error(), `the key (id=2, name="a") was written twice`) {
		t.Errorf("a repeated key: %v", err)
	}
}

// Wide keys: a batch of a delete file is bounded in bytes, and so are all keys of
// the table together.
func TestUpsertWideKeys(t *testing.T) {
	const width = 1 << 20
	pt := newPartTable(t, eventSchema)
	keys, err := pt.openKeys(1000, "name", "id")
	if err != nil {
		t.Fatal(err)
	}
	k := keys.(*keySet)
	if k.maxBytes != 512<<20 {
		t.Errorf("maxBytes = %d", k.maxBytes)
	}
	k.maxBytes = 21 << 20
	add := func(id int64) error {
		spec := pt.spec()
		spec.Keys = keys
		w := openWriter(t, pt.p, spec)
		write(t, w, events(evRow{id, strings.Repeat("x", width), 0}))
		_, err := w.Close(context.Background())
		return err
	}
	for id := range int64(20) { // each with a writer of its own
		if err := add(id); err != nil {
			t.Fatal(err)
		}
	}
	if err := add(20); !errors.Is(err, datagateway.ErrInvalidKey) || !strings.Contains(err.Error(), "take more than 21 MiB") || !strings.Contains(err.Error(), "smaller runs") {
		t.Errorf("over the budget: %v", err)
	}
	p := *k.order[0]
	p.chunks = slices.Clone(p.chunks)
	var ids []int64
	if err := k.batches(&p, func(rec arrow.RecordBatch) error {
		size := 0
		for i := range int(rec.NumRows()) {
			size += len(rec.Column(0).(*array.String).Value(i))
			ids = append(ids, rec.Column(1).(*array.Int64).Value(i))
		}
		if size > keyBatchBytes+width {
			t.Errorf("a batch with %d bytes of keys", size)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(ids) != 20 || !slices.IsSorted(ids) {
		t.Errorf("ids %v", ids)
	}
	if files, err := keys.WriteDeletes(context.Background()); err != nil || len(files) != 1 || files[0].Rows != 20 {
		t.Errorf("delete files %+v, %v", files, err)
	}
}

func TestUpsertReplacesRows(t *testing.T) {
	for _, version := range []string{"2", "3"} {
		for name, layout := range map[string]lakekeeper.Layout{
			"flat":        {},
			"clustered":   {ClusterBy: []string{"name", "id"}},
			"partitioned": {PartitionBy: []lakekeeper.PartitionField{{SourceColumn: "id", Transform: "bucket[3]"}, {SourceColumn: "name", Transform: "identity"}}, ClusterBy: []string{"ts"}},
		} {
			t.Run("v"+version+"/"+name, func(t *testing.T) {
				pt := newPartTable(t, eventSchema)
				pt.recreate(version, layout)
				want := map[string]string{}
				add := func(rows ...evRow) arrow.RecordBatch {
					rec := events(rows...)
					for i, r := range rows {
						want[fmt.Sprint(r.id, r.name)] = allRows([]arrow.RecordBatch{rec.NewSlice(int64(i), int64(i+1))})[0]
					}
					return rec
				}
				check := func(operation, pending string) {
					t.Helper()
					var rows []string
					for _, r := range want {
						rows = append(rows, r)
					}
					slices.Sort(rows)
					if got := pt.rows(); !slices.Equal(got, rows) {
						t.Fatalf("rows\n%v\nwant\n%v", got, rows)
					}
					sum := pt.reload().CurrentSnapshot().Summary
					if string(sum.Operation) != operation || sum.Properties["total-equality-deletes"] != pending {
						t.Errorf("snapshot %+v, want an %s with %s deletes in total", sum, operation, pending)
					}
				}
				key := []string{"id", "name"}
				pt.upsert(key, add(evRow{1, "a", 1}, evRow{2, "a", 1}, evRow{3, "b", 1}))
				check("append", "0")
				pt.upsert(key, add(evRow{2, "a", 2}, evRow{4, "b", 2}), add(evRow{3, "b", 2}))
				check("overwrite", "3")
				pt.upsert(key, add(evRow{2, "a", 3}, evRow{1, "b", 3}))
				check("overwrite", "5")
				if n, err := icebergjob.CheckPendingDeletes(context.Background(), pt.reload(), 100); err != nil || n != 5 {
					t.Errorf("CheckPendingDeletes = %d, %v", n, err)
				}
			})
		}
	}
}

// recreate replaces pt's table by one with the format version and the layout.
func (pt *ptab) recreate(version string, layout lakekeeper.Layout) {
	pt.t.Helper()
	sc := pt.tbl.Schema()
	spec, err := lakekeeper.BuildPartitionSpec(layout.PartitionBy, sc)
	if err != nil {
		pt.t.Fatal(err)
	}
	order, err := lakekeeper.BuildSortOrder(layout.ClusterBy, sc)
	if err != nil {
		pt.t.Fatal(err)
	}
	if err := pt.cat.DropTable(context.Background(), pt.ident); err != nil {
		pt.t.Fatal(err)
	}
	pt.tbl, err = pt.cat.CreateTable(context.Background(), pt.ident, sc, catalog.WithPartitionSpec(&spec), catalog.WithSortOrder(order),
		catalog.WithProperties(iceberg.Properties{table.PropertyFormatVersion: version, table.CommitNumRetriesKey: "0"}))
	if err != nil {
		pt.t.Fatal(err)
	}
	if got := pt.tbl.Metadata().Version(); fmt.Sprint(got) != version {
		pt.t.Fatalf("format version %d, want %s", got, version)
	}
}

// Every type a key can have, with rows whose Arrow type is not the table's.
func TestUpsertKeyTypes(t *testing.T) {
	us, ms := &arrow.TimestampType{Unit: arrow.Microsecond}, &arrow.TimestampType{Unit: arrow.Millisecond}
	usz := &arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: "UTC"}
	for name, tc := range map[string]struct {
		table, rows arrow.DataType
		old, next   string // JSON of the key column; next replaces the first of old
	}{
		"int":         {arrow.PrimitiveTypes.Int32, arrow.PrimitiveTypes.Int32, `[-5,6]`, `[-5]`},
		"long":        {arrow.PrimitiveTypes.Int64, arrow.PrimitiveTypes.Int64, `[-5,6]`, `[-5]`},
		"int to long": {arrow.PrimitiveTypes.Int64, arrow.PrimitiveTypes.Int32, `[-5,6]`, `[-5]`},
		"string":      {arrow.BinaryTypes.String, arrow.BinaryTypes.String, `["","b"]`, `[""]`},
		"boolean":     {arrow.FixedWidthTypes.Boolean, arrow.FixedWidthTypes.Boolean, `[false,true]`, `[false]`},
		"date":        {arrow.FixedWidthTypes.Date32, arrow.FixedWidthTypes.Date32, `["1960-01-02","2026-01-01"]`, `["1960-01-02"]`},
		"timestamp":   {us, us, `["1960-01-02 00:00:00.000001","2026-01-01"]`, `["1960-01-02 00:00:00.000001"]`},
		"ms to us":    {us, ms, `["1960-01-02 00:00:00.001","2026-01-01"]`, `["1960-01-02 00:00:00.001"]`},
		"timestamptz": {usz, usz, `["1960-01-02 00:00:00.000001Z","2026-01-01 00:00:00Z"]`, `["1960-01-02 00:00:00.000001Z"]`},
	} {
		t.Run(name, func(t *testing.T) {
			batch := func(dt arrow.DataType, values string, n int32) arrow.RecordBatch {
				k, _, err := array.FromJSON(memory.DefaultAllocator, dt, strings.NewReader(values))
				if err != nil {
					t.Fatal(err)
				}
				b := array.NewInt32Builder(memory.DefaultAllocator)
				for range k.Len() {
					b.Append(n)
				}
				sch := arrow.NewSchema([]arrow.Field{{Name: "k", Type: dt, Nullable: true}, {Name: "n", Type: arrow.PrimitiveTypes.Int32, Nullable: true}}, nil)
				return array.NewRecordBatch(sch, []arrow.Array{k, b.NewArray()}, int64(k.Len()))
			}
			for strategy, upsert := range map[string]func(*ptab, []string, ...arrow.RecordBatch){"equality_delete": (*ptab).upsert, "copy_on_write": (*ptab).upsertCOW} {
				pt := newPartTable(t, batch(tc.table, `[]`, 0).Schema())
				upsert(pt, []string{"k"}, batch(tc.table, tc.old, 1))
				upsert(pt, []string{"k"}, batch(tc.rows, tc.next, 2))
				upsert(pt, []string{"k"}, batch(tc.table, tc.next, 3))
				got := pt.rows()
				if len(got) != 2 || !slices.ContainsFunc(got, func(r string) bool { return strings.HasSuffix(r, "|1") }) ||
					!slices.ContainsFunc(got, func(r string) bool { return strings.HasSuffix(r, "|3") }) {
					t.Errorf("%s: rows %q", strategy, got)
				}
			}
		})
	}
	pt := newPartTable(t, arrow.NewSchema([]arrow.Field{{Name: "k", Type: arrow.PrimitiveTypes.Float64, Nullable: true}}, nil))
	if _, err := pt.openKeys(1, "k"); !errors.Is(err, datagateway.ErrInvalidKey) || !strings.Contains(err.Error(), "type double") {
		t.Errorf("a float key: %v", err)
	}
}

// An append of ints to a long column leaves a file whose keys iceberg-go does
// not match with those of a delete file.
func TestReadRefusesKeysOfOtherType(t *testing.T) {
	longs := arrow.NewSchema([]arrow.Field{{Name: "k", Type: arrow.PrimitiveTypes.Int64, Nullable: true}}, nil)
	ints := arrow.NewSchema([]arrow.Field{{Name: "k", Type: arrow.PrimitiveTypes.Int32, Nullable: true}}, nil)
	pt := newPartTable(t, longs)
	ib := array.NewInt32Builder(memory.DefaultAllocator)
	ib.Append(1)
	spec := pt.spec()
	spec.Schema = ints
	pt.commit(pt.write(spec, array.NewRecordBatch(ints, []arrow.Array{ib.NewArray()}, 1)), icebergjob.WriteModeAppend)
	lb := array.NewInt64Builder(memory.DefaultAllocator)
	lb.Append(1)
	pt.upsert([]string{"k"}, array.NewRecordBatch(longs, []arrow.Array{lb.NewArray()}, 1))
	if rows, err := pt.gatewayRows(); err == nil || !strings.Contains(err.Error(), `key column "k" has type int32`) {
		t.Errorf("rows %v, err = %v, want a refusal", rows, err)
	}
}

func TestUpsertCommitChecks(t *testing.T) {
	pt := newPartTable(t, eventSchema, lakekeeper.PartitionField{SourceColumn: "id", Transform: "bucket[2]"})
	pt.upsert([]string{"id"}, events(evRow{1, "a", 0}))

	// A delete file whose columns have no field ids.
	data, deletes := pt.upsertFiles([]string{"id"}, events(evRow{1, "b", 0}))
	spec := pt.spec()
	spec.Schema = arrow.NewSchema(eventSchema.Fields()[:1], nil)
	bare := pt.write(spec, array.NewRecordBatch(spec.Schema, events(evRow{1, "b", 0}).Columns()[:1], 1))[0]
	bare.EqualityIDs = deletes[0].EqualityIDs
	if err := pt.commitUpsert(append(slices.Clone(data), bare)); !icebergjob.IsNotApplicable(err) || !strings.Contains(err.Error(), "field ids [-1]") {
		t.Errorf("a delete file without field ids: %v", err)
	}
	if err := pt.commitUpsert(data); err == nil {
		t.Error("an upsert without delete files was committed")
	}

	// Files of an older spec, which the deletes do not reach.
	txn := pt.reload().NewTransaction()
	if err := txn.UpdateSpec(true).AddField("name", iceberg.IdentityTransform{}, "").Commit(); err != nil {
		t.Fatal(err)
	}
	if _, err := txn.Commit(context.Background()); err != nil {
		t.Fatal(err)
	}
	pt.tbl = pt.reload()
	data, deletes = pt.upsertFiles([]string{"id", "name"}, events(evRow{1, "a", 0}))
	if err := pt.commitUpsert(append(data, deletes...)); !icebergjob.IsNotApplicable(err) || !strings.Contains(err.Error(), "older partition spec") {
		t.Errorf("an upsert over files of an older spec: %v", err)
	}
}

// The files of an upsert are served raw while no delete applies to them, also with
// a variant column.
func TestUpsertVariantRaw(t *testing.T) {
	rec := variantRowsBatch(t, 0, 3)
	pt := newPartTable(t, rec.Schema())
	pt.upsert([]string{rec.Schema().Field(0).Name}, rec)
	raw := func() (n int) {
		p := New(Config{Tables: &testTables{cat: pt.cat}})
		defer p.Close()
		tr, err := p.OpenTableReader(context.Background(), datagateway.ReaderSpec{Namespace: "ns", Table: "tbl", RawParquet: true})
		if err != nil {
			t.Fatal(err)
		}
		defer tr.Close()
		for {
			part, err := tr.NextPart(context.Background())
			if errors.Is(err, io.EOF) {
				return n
			}
			if err != nil {
				t.Fatal(err)
			}
			if part.Raw != nil {
				n++
			}
		}
	}
	if n := raw(); n != 1 {
		t.Errorf("%d raw files, want 1", n)
	}
	pt.upsert([]string{rec.Schema().Field(0).Name}, variantRowsBatch(t, 1, 1))
	if n := raw(); n != 1 {
		t.Errorf("%d raw files, want the new one of 2", n)
	}
	if rows := pt.rows(); len(rows) != 3 {
		t.Errorf("rows %v", rows)
	}
}

// The other modes on a table with equality deletes: these do not apply to rows
// that are written later, and still apply to the older ones that stay.
func TestOtherModesAfterUpsert(t *testing.T) {
	bucket := func(id int64) any {
		return iceberg.BucketTransform{NumBuckets: 2}.Apply(iceberg.Optional[iceberg.Literal]{Valid: true, Val: iceberg.NewLiteral(id)}).Val.Any()
	}
	version := func(name string, ids ...int64) arrow.RecordBatch {
		var out []evRow
		for _, id := range ids {
			out = append(out, evRow{id, name, 0})
		}
		return events(out...)
	}
	for _, fields := range [][]lakekeeper.PartitionField{nil, {{SourceColumn: "id", Transform: "bucket[2]"}}} {
		for _, mode := range []icebergjob.WriteMode{icebergjob.WriteModeAppend, icebergjob.WriteModeFullLoad, icebergjob.WriteModeReplacePartitions} {
			if mode == icebergjob.WriteModeReplacePartitions && fields == nil {
				continue
			}
			pt := newPartTable(t, eventSchema, fields...)
			pt.upsert([]string{"id"}, version("a", 1, 2, 3, 4, 5, 6))
			pt.upsert([]string{"id"}, version("b", 1, 2, 3, 4))
			live := map[int64]string{1: "b", 2: "b", 3: "b", 4: "b", 5: "a", 6: "a"}
			pt.commit(pt.write(pt.spec(), version("c", 1)), mode)
			recs := []arrow.RecordBatch{version("c", 1)}
			stay := 0
			for id, name := range live {
				if mode == icebergjob.WriteModeAppend || mode == icebergjob.WriteModeReplacePartitions && bucket(id) != bucket(1) {
					recs = append(recs, version(name, id))
					stay++
				}
			}
			if mode == icebergjob.WriteModeReplacePartitions && (stay == 0 || stay == len(live)) {
				t.Fatalf("%d of %d rows are in the other bucket", stay, len(live))
			}
			if got, want := pt.rows(), allRows(recs); !slices.Equal(got, want) {
				t.Errorf("%s of %v: rows\n%v\nwant\n%v", mode, fields, got, want)
			}
		}
	}
}
