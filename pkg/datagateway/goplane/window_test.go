package goplane

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/extensions"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/apache/iceberg-go"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/table"

	"github.com/datuplet/datuplet/pkg/datagateway"
	"github.com/datuplet/datuplet/pkg/icebergjob"
)

// windowSchema has a column of every type a window can filter on.
var windowSchema = arrow.NewSchema([]arrow.Field{
	{Name: "id", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
	{Name: "d", Type: arrow.FixedWidthTypes.Date32, Nullable: true},
	{Name: "local", Type: &arrow.TimestampType{Unit: arrow.Microsecond}, Nullable: true},
	{Name: "ts", Type: tsUTC, Nullable: true},
}, nil)

var windowColumns = []string{"d", "local", "ts"}

// jan is an hour of a day in January 2026.
func jan(day, hour int) time.Time { return time.Date(2026, 1, day, hour, 0, 0, 0, time.UTC) }

type windowRow struct {
	id int64
	at time.Time // zero is null in all three columns
}

func windowBatch(rows ...windowRow) arrow.RecordBatch {
	b := array.NewRecordBuilder(memory.NewGoAllocator(), windowSchema)
	defer b.Release()
	for _, r := range rows {
		b.Field(0).(*array.Int64Builder).Append(r.id)
		if r.at.IsZero() {
			for c := 1; c < 4; c++ {
				b.Field(c).AppendNull()
			}
			continue
		}
		b.Field(1).(*array.Date32Builder).Append(arrow.Date32FromTime(r.at))
		b.Field(2).(*array.TimestampBuilder).Append(arrow.Timestamp(r.at.UnixMicro()))
		b.Field(3).(*array.TimestampBuilder).Append(arrow.Timestamp(r.at.UnixMicro()))
	}
	return b.NewRecordBatch()
}

// recordOpens records the data files opened through the plane's read IO.
func recordOpens(p *Plane) func() []string {
	rec := &openRecorder{}
	p.loadIO = func(ctx context.Context, props map[string]string, location string) (iceio.IO, error) {
		fsys, err := iceio.LoadFS(ctx, props, location)
		return openRecordingFS{IO: fsys, rec: rec}, err
	}
	return func() []string {
		rec.mu.Lock()
		defer rec.mu.Unlock()
		slices.Sort(rec.paths)
		return slices.Compact(slices.Clone(rec.paths))
	}
}

type openRecorder struct {
	mu    sync.Mutex
	paths []string
}

type openRecordingFS struct {
	iceio.IO
	rec *openRecorder
}

func (fs openRecordingFS) Open(name string) (iceio.File, error) {
	if strings.HasSuffix(name, ".parquet") {
		fs.rec.mu.Lock()
		fs.rec.paths = append(fs.rec.paths, name)
		fs.rec.mu.Unlock()
	}
	return fs.IO.Open(name)
}

func TestNewRowWindow(t *testing.T) {
	sc := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "d", Type: iceberg.PrimitiveTypes.Date},
		iceberg.NestedField{ID: 2, Name: "local", Type: iceberg.PrimitiveTypes.Timestamp},
		iceberg.NestedField{ID: 3, Name: "ts", Type: iceberg.PrimitiveTypes.TimestampTz},
		iceberg.NestedField{ID: 4, Name: "n", Type: iceberg.PrimitiveTypes.Int64},
		iceberg.NestedField{ID: 5, Name: "ns", Type: iceberg.PrimitiveTypes.TimestampNs},
		iceberg.NestedField{ID: 6, Name: "s", Type: &iceberg.StructType{FieldList: []iceberg.NestedField{
			{ID: 7, Name: "ts", Type: iceberg.PrimitiveTypes.TimestampTz}}}},
	)
	from := jan(8, 7)
	micros := iceberg.Timestamp(from.UnixMicro())
	for _, tc := range []struct {
		column string
		from   time.Time
		want   iceberg.BooleanExpression
	}{
		{"d", from, iceberg.GreaterThanEqual(iceberg.Reference("d"), iceberg.Date(from.Unix()/86400))},
		{"d", time.Date(1969, 12, 31, 7, 0, 0, 0, time.UTC), iceberg.GreaterThanEqual(iceberg.Reference("d"), iceberg.Date(-1))},
		{"local", from, iceberg.GreaterThanEqual(iceberg.Reference("local"), micros)},
		{"ts", from, iceberg.GreaterThanEqual(iceberg.Reference("ts"), micros)},
	} {
		w, err := newRowWindow(sc, datagateway.ReadWindow{Column: tc.column, From: tc.from})
		if err != nil {
			t.Errorf("%s: %v", tc.column, err)
			continue
		}
		if got := w.filter(); !got.Equals(tc.want) {
			t.Errorf("%s: filter = %s, want %s", tc.column, got, tc.want)
		}
		if _, err := iceberg.BindExpr(sc, w.filter(), true); err != nil {
			t.Errorf("%s: bind: %v", tc.column, err)
		}
	}
	for column, want := range map[string]string{
		"n":    `column "n" has type long, want date, timestamp or timestamptz`,
		"ns":   `column "ns" has type timestamp_ns`,
		"s":    `column "s" has type struct`,
		"s.ts": `no column "s.ts"`,
		"TS":   `no column "TS"`,
	} {
		_, err := newRowWindow(sc, datagateway.ReadWindow{Column: column, From: from})
		if !errors.Is(err, datagateway.ErrInvalidWindow) || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: err = %v, want ErrInvalidWindow with %q", column, err, want)
		}
	}
}

func TestWindowCoversFile(t *testing.T) {
	const id = 3
	from := jan(8, 0)
	bound := func(lit iceberg.Literal) map[int][]byte {
		b, err := lit.MarshalBinary()
		if err != nil {
			t.Fatal(err)
		}
		return map[int][]byte{id: b}
	}
	ts := func(at time.Time) map[int][]byte { return bound(iceberg.TimestampLiteral(at.UnixMicro())) }
	day := func(at time.Time) map[int][]byte { return bound(iceberg.DateLiteral(at.Unix() / 86400)) }
	none, one := map[int]int64{id: 0}, map[int]int64{id: 1}
	tsType, dateType := iceberg.Type(iceberg.PrimitiveTypes.TimestampTz), iceberg.Type(iceberg.PrimitiveTypes.Date)
	partial := iceberg.GreaterThanEqual(iceberg.Reference("c"), iceberg.Timestamp(from.UnixMicro()))

	for _, tc := range []struct {
		name     string
		typ      iceberg.Type
		residual iceberg.BooleanExpression
		lower    map[int][]byte
		nulls    map[int]int64
		want     bool
	}{
		{"proven by the partition", tsType, iceberg.AlwaysTrue{}, nil, nil, true},
		{"proven by statistics", tsType, nil, ts(from), none, true},
		{"proven by statistics, unproven residual", tsType, partial, ts(from), none, true},
		{"date proven by statistics", dateType, nil, day(from), none, true},
		{"straddling", tsType, nil, ts(from.Add(-time.Microsecond)), none, false},
		{"date straddling", dateType, nil, day(from.AddDate(0, 0, -1)), none, false},
		{"no statistics", tsType, nil, nil, nil, false},
		{"no lower bound", tsType, nil, nil, none, false},
		{"lower bound of another column", tsType, nil, map[int][]byte{9: ts(from)[id]}, none, false},
		{"undecodable lower bound", tsType, nil, day(from), none, false},
		{"null in the column", tsType, nil, ts(from), one, false},
		{"no null count", tsType, nil, ts(from), nil, false},
	} {
		b, err := iceberg.NewDataFileBuilder(*iceberg.UnpartitionedSpec, iceberg.EntryContentData, "f.parquet", iceberg.ParquetFile, nil, nil, nil, 10, 100)
		if err != nil {
			t.Fatal(err)
		}
		if tc.lower != nil {
			b.LowerBoundValues(tc.lower)
		}
		if tc.nulls != nil {
			b.NullValueCounts(tc.nulls)
		}
		w, err := newRowWindow(iceberg.NewSchema(0, iceberg.NestedField{ID: id, Name: "c", Type: tc.typ}), datagateway.ReadWindow{Column: "c", From: from})
		if err != nil {
			t.Fatal(err)
		}
		if got := w.coversFile(table.FileScanTask{File: b.Build(), Residual: tc.residual}); got != tc.want {
			t.Errorf("%s: coversFile = %v, want %v", tc.name, got, tc.want)
		}
	}
}

// Only rows in the window come back, in both request formats: the file before
// it is never opened, the one inside is raw, and the straddling one and the
// one with a null are filtered row by row.
func TestReadWindowUnpartitioned(t *testing.T) {
	pt := newPartTable(t, windowSchema)
	p := New(Config{Tables: &testTables{cat: pt.cat}})
	defer p.Close()
	opened := recordOpens(p)
	add := func(rows ...windowRow) string {
		files := pt.write(pt.spec(), windowBatch(rows...))
		pt.commit(files, icebergjob.WriteModeAppend)
		return files[0].Path
	}
	before := add(windowRow{1, jan(6, 0)}, windowRow{2, jan(7, 23)})
	inside := add(windowRow{3, jan(8, 0)}, windowRow{4, jan(9, 5)})
	add(windowRow{5, jan(7, 23)}, windowRow{6, jan(8, 0)}, windowRow{7, jan(10, 0)})
	add(windowRow{8, jan(9, 0)}, windowRow{9, time.Time{}})

	open := func(column string, from time.Time, raw bool) datagateway.TableReader {
		t.Helper()
		tr, err := p.OpenTableReader(context.Background(), datagateway.ReaderSpec{Namespace: "ns", Table: "tbl", RawParquet: raw,
			Window: &datagateway.ReadWindow{Column: column, From: from}})
		if err != nil {
			t.Fatalf("%s: %v", column, err)
		}
		t.Cleanup(func() { _ = tr.Close() })
		return tr
	}
	for _, column := range windowColumns {
		parts := readParts(t, open(column, jan(8, 0), true))
		raws := 0
		for _, part := range parts {
			if part.kind == "raw" {
				raws++
				if part.path != inside {
					t.Errorf("%s: raw part %s, want %s", column, part.path, inside)
				}
			}
		}
		if raws != 1 || !equalIDs(allIDs(parts), []int64{3, 4, 6, 7, 8}) {
			t.Errorf("%s: parts %s ids %v", column, kinds(parts), allIDs(parts))
		}
		parts = readParts(t, open(column, jan(8, 0), false))
		if kinds(parts) != "decoded" || !equalIDs(allIDs(parts), []int64{3, 4, 6, 7, 8}) {
			t.Errorf("%s, not raw: parts %s ids %v", column, kinds(parts), allIDs(parts))
		}
		empty := open(column, jan(20, 0), true)
		if parts := readParts(t, empty); len(allIDs(parts)) != 0 || empty.Schema().NumFields() != windowSchema.NumFields() {
			t.Errorf("%s, empty window: ids %v, schema %s", column, allIDs(parts), empty.Schema())
		}
	}
	if slices.Contains(opened(), before) {
		t.Error("the file before the window was opened")
	}
}

func TestOpenReaderWindowColumnError(t *testing.T) {
	f := newTable(t, readSchema, nil)
	_, err := f.p.OpenTableReader(context.Background(), datagateway.ReaderSpec{Namespace: "ns", Table: "tbl",
		Window: &datagateway.ReadWindow{Column: "name", From: jan(8, 0)}})
	if !errors.Is(err, datagateway.ErrInvalidWindow) || !strings.Contains(err.Error(), `column "name" has type string`) {
		t.Fatalf("err = %v", err)
	}
}

// writeWithFieldIDs writes one file at path with the table's Iceberg field ids
// in the Parquet schema, as other engines do (the gateway's writer does not),
// and one row group per batch.
func writeWithFieldIDs(t *testing.T, tbl *table.Table, path string, rowGroups ...[]windowRow) {
	t.Helper()
	sch, err := table.SchemaToArrowSchema(tbl.Schema(), nil, true, false)
	if err != nil {
		t.Fatal(err)
	}
	fsys, err := tbl.FS(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	f, err := fsys.(iceio.WriteFileIO).Create(path)
	if err != nil {
		t.Fatal(err)
	}
	w, err := pqarrow.NewFileWriter(sch, f, nil, pqarrow.NewArrowWriterProperties(pqarrow.WithStoreSchema()))
	if err != nil {
		t.Fatal(err)
	}
	for _, rows := range rowGroups {
		b := windowBatch(rows...)
		rec := array.NewRecordBatch(sch, b.Columns(), b.NumRows())
		if err := w.Write(rec); err != nil {
			t.Fatal(err)
		}
		rec.Release()
		b.Release()
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
}

// iceberg-go's row-group pruning takes a row group with as many nulls as
// values for an all-null one; a window read must not lose its rows.
func TestReadWindowRowGroupWithNulls(t *testing.T) {
	pt := newPartTable(t, windowSchema)
	p := New(Config{Tables: &testTables{cat: pt.cat}})
	defer p.Close()
	path := pt.spec().DataPrefix + "foreign.parquet"
	writeWithFieldIDs(t, pt.reload(), path,
		[]windowRow{{1, time.Time{}}, {2, jan(9, 0)}},
		[]windowRow{{3, time.Time{}}, {4, jan(7, 0)}, {5, time.Time{}}, {6, jan(8, 0)}},
		[]windowRow{{7, jan(6, 0)}},
		[]windowRow{{8, time.Time{}}})
	pt.commit([]datagateway.WrittenFile{{Path: path}}, icebergjob.WriteModeAppend)
	for _, column := range windowColumns {
		for _, raw := range []bool{true, false} {
			tr, err := p.OpenTableReader(context.Background(), datagateway.ReaderSpec{Namespace: "ns", Table: "tbl", RawParquet: raw,
				Window: &datagateway.ReadWindow{Column: column, From: jan(8, 0)}})
			if err != nil {
				t.Fatal(err)
			}
			parts := readParts(t, tr)
			_ = tr.Close()
			if kinds(parts) != "decoded" || !equalIDs(allIDs(parts), []int64{2, 6}) {
				t.Errorf("%s, raw=%v: parts %s ids %v, want ids [2 6]", column, raw, kinds(parts), allIDs(parts))
			}
		}
	}
}

// Every column type goes through the row filter, variant included.
func TestWindowApply(t *testing.T) {
	base := variantRowsBatch(t, 0, 4)
	defer base.Release()
	db := array.NewDate32Builder(memory.NewGoAllocator())
	defer db.Release()
	db.AppendValues([]arrow.Date32{-2, -1, 0, 1}, []bool{true, true, false, true})
	days := db.NewArray()
	defer days.Release()
	sch := arrow.NewSchema(append(variantArrowSchema.Fields(), arrow.Field{Name: "d", Type: arrow.FixedWidthTypes.Date32, Nullable: true}), nil)
	for from, want := range map[int64][]int64{-3: {0, 1, 3}, -1: {1, 3}, 2: nil} {
		w := &rowWindow{field: iceberg.NestedField{Name: "d", Type: iceberg.PrimitiveTypes.Date}, index: 2, from: from}
		got, err := w.apply(context.Background(), array.NewRecordBatch(sch, append(base.Columns(), days), 4))
		if err != nil {
			t.Fatal(err)
		}
		if !got.Schema().Equal(sch) {
			t.Errorf("from %d: schema %s", from, got.Schema())
		}
		for i := range got.Column(1).Len() {
			v, err := got.Column(1).(*extensions.VariantArray).Value(i)
			if err != nil {
				t.Fatal(err)
			}
			if js, _ := v.MarshalJSON(); string(js) != fmt.Sprintf(`{"i":%d,"s":"x"}`, want[i]) {
				t.Errorf("from %d: row %d v = %s, want id %d", from, i, js, want[i])
			}
		}
		if s := summarize(t, "", []arrow.RecordBatch{got}); !equalIDs(s.ids, want) {
			t.Errorf("from %d: ids %v, want %v", from, s.ids, want)
		}
	}
}
