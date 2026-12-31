package goplane

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"slices"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/metadata"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/apache/iceberg-go"

	"github.com/datuplet/datuplet/pkg/datagateway"
	"github.com/datuplet/datuplet/pkg/datagateway/lakekeeper"
)

// clusterRun writes recs to an unpartitioned table (columns sc) clustered by
// columns, sort order 7.
func clusterRun(t *testing.T, p *Plane, sc *iceberg.Schema, columns []string, set func(*datagateway.WriterSpec), recs ...arrow.RecordBatch) []datagateway.WrittenFile {
	t.Helper()
	spec := datagateway.WriterSpec{DataPrefix: localPrefix(t), Schema: recs[0].Schema(), TableSchema: sc, ClusterBy: columns, SortOrderID: 7}
	if set != nil {
		set(&spec)
	}
	w := openWriter(t, p, spec)
	for _, rec := range recs {
		write(t, w, rec)
	}
	files, err := w.Close(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return files
}

func readTable(t *testing.T, path string) arrow.Table {
	t.Helper()
	rdr, err := file.OpenParquetFile(localPath(path), false)
	if err != nil {
		t.Fatal(err)
	}
	defer rdr.Close()
	fr, err := pqarrow.NewFileReader(rdr, pqarrow.ArrowReadProperties{}, memory.NewGoAllocator())
	if err != nil {
		t.Fatal(err)
	}
	tbl, err := fr.ReadTable(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return tbl
}

// values returns column c of tbl, a null as "null".
func values(tbl arrow.Table, c int) []string {
	var out []string
	for _, chunk := range tbl.Column(c).Data().Chunks() {
		for i := range chunk.Len() {
			if chunk.IsNull(i) {
				out = append(out, "null")
				continue
			}
			out = append(out, chunk.ValueStr(i))
		}
	}
	return out
}

// Each column type sorts ascending with nulls first, and rows stay together.
func TestClusterSortsEveryType(t *testing.T) {
	inf := math.Inf(1)
	utc := &arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: "UTC"}
	for _, tc := range []struct {
		at     arrow.DataType
		it     iceberg.Type
		sorted []string // ascending
	}{
		{arrow.PrimitiveTypes.Int8, iceberg.PrimitiveTypes.Int32, []string{"-128", "-1", "0", "127"}},
		{arrow.PrimitiveTypes.Int16, iceberg.PrimitiveTypes.Int32, []string{"-300", "0", "300"}},
		{arrow.PrimitiveTypes.Int32, iceberg.PrimitiveTypes.Int32, []string{"-70000", "9", "10", "70000"}},
		{arrow.PrimitiveTypes.Int64, iceberg.PrimitiveTypes.Int64, []string{"-9223372036854775808", "9", "10", "9223372036854775807"}},
		{arrow.PrimitiveTypes.Uint8, iceberg.PrimitiveTypes.Int32, []string{"0", "127", "255"}},
		{arrow.PrimitiveTypes.Uint16, iceberg.PrimitiveTypes.Int32, []string{"0", "9", "65535"}},
		{arrow.PrimitiveTypes.Uint32, iceberg.PrimitiveTypes.Int64, []string{"0", "9", "4294967295"}},
		{arrow.PrimitiveTypes.Uint64, iceberg.PrimitiveTypes.Int64, []string{"0", "9", "9223372036854775807"}},
		{arrow.PrimitiveTypes.Float32, iceberg.PrimitiveTypes.Float32, []string{"-Inf", "-1.5", "-0", "0", "1.5", "+Inf", "NaN"}},
		{arrow.PrimitiveTypes.Float64, iceberg.PrimitiveTypes.Float64, []string{"-Inf", "-1.5", "-0", "0", "1.5", "+Inf", "NaN"}},
		{arrow.FixedWidthTypes.Boolean, iceberg.PrimitiveTypes.Bool, []string{"false", "true"}},
		{arrow.BinaryTypes.String, iceberg.PrimitiveTypes.String, []string{"", "Z", "a", "aa", "b", "é"}},
		{arrow.BinaryTypes.Binary, iceberg.PrimitiveTypes.Binary, []string{"AA==", "AAA=", "fw==", "gA=="}}, // 00, 0000, 7f, 80
		{arrow.FixedWidthTypes.Date32, iceberg.PrimitiveTypes.Date, []string{"1969-12-31", "1970-01-01", "2026-01-02"}},
		{arrow.FixedWidthTypes.Date64, iceberg.PrimitiveTypes.Date, []string{"1969-12-31", "1970-01-01", "2026-01-02"}},
		{&arrow.TimestampType{Unit: arrow.Microsecond}, iceberg.PrimitiveTypes.Timestamp, []string{"1969-12-31 23:59:59", "2026-01-02 03:04:05", "2026-01-02 03:04:06"}},
		{utc, iceberg.PrimitiveTypes.TimestampTz, []string{"1969-12-31 23:59:59Z", "2026-01-02 03:04:05Z", "2026-01-02 03:04:06Z"}},
	} {
		t.Run(tc.at.String(), func(t *testing.T) {
			sc := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "c", Type: tc.it}, iceberg.NestedField{ID: 2, Name: "row", Type: iceberg.PrimitiveTypes.Int64})
			if _, err := lakekeeper.BuildSortOrder([]string{"c"}, sc); err != nil {
				t.Fatal(err)
			}
			schema := arrow.NewSchema([]arrow.Field{{Name: "c", Type: tc.at, Nullable: true}, {Name: "row", Type: arrow.PrimitiveTypes.Int64}}, nil)
			input := append([]string{"null", "null"}, tc.sorted...)
			input = append(input, tc.sorted...)
			rand.New(rand.NewSource(1)).Shuffle(len(input), func(i, j int) { input[i], input[j] = input[j], input[i] })
			build := func(from, to int) arrow.RecordBatch {
				b := array.NewRecordBuilder(memory.NewGoAllocator(), schema)
				defer b.Release()
				for i, v := range input[from:to] {
					if v == "null" {
						b.Field(0).AppendNull()
					} else if fb, ok := b.Field(0).(*array.Float64Builder); ok && strings.HasSuffix(v, "Inf") {
						fb.Append(math.Copysign(inf, map[bool]float64{true: -1, false: 1}[v[0] == '-']))
					} else if err := b.Field(0).AppendValueFromString(v); err != nil {
						t.Fatal(err)
					}
					b.Field(1).(*array.Int64Builder).Append(int64(from + i))
				}
				return b.NewRecordBatch()
			}
			p := New(Config{})
			defer p.Close()
			files := clusterRun(t, p, sc, []string{"c"}, nil, build(0, 3), build(3, len(input)))
			if len(files) != 1 || files[0].SortOrderID != 7 {
				t.Fatalf("files %+v, want one with sort order 7", files)
			}
			tbl := readTable(t, files[0].Path)
			defer tbl.Release()
			nulls, rows := values(tbl, 0), values(tbl, 1)
			if len(rows) != len(input) {
				t.Fatalf("%d rows, want %d", len(rows), len(input))
			}
			// row is unique, so it tells which input value it had; nulls are -1.
			rank := func(i int) (value, row int) {
				fmt.Sscan(rows[i], &row)
				return slices.Index(tc.sorted, input[row]), row
			}
			for i := range rows {
				v, row := rank(i)
				if (nulls[i] == "null") != (v < 0) {
					t.Fatalf("row %d is %s, was %s", row, nulls[i], input[row])
				}
				if i == 0 {
					continue
				}
				if pv, prev := rank(i - 1); pv > v || pv == v && prev > row {
					t.Fatalf("row %d (%s) before row %d (%s)", prev, input[prev], row, input[row])
				}
			}
		})
	}
}

var clusterSchema = arrow.NewSchema([]arrow.Field{
	{Name: "id", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
	{Name: "k", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
	{Name: "name", Type: arrow.BinaryTypes.String, Nullable: true},
}, nil)

var clusterIceberg = iceberg.NewSchema(0,
	iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64},
	iceberg.NestedField{ID: 2, Name: "k", Type: iceberg.PrimitiveTypes.Int64},
	iceberg.NestedField{ID: 3, Name: "name", Type: iceberg.PrimitiveTypes.String},
	iceberg.NestedField{ID: 4, Name: "absent", Type: iceberg.PrimitiveTypes.String},
)

// clusterBatch is n rows from id start: k is random in 0-4 or null, name random.
func clusterBatch(rng *rand.Rand, start, n int) arrow.RecordBatch {
	b := array.NewRecordBuilder(memory.NewGoAllocator(), clusterSchema)
	defer b.Release()
	for i := range n {
		b.Field(0).(*array.Int64Builder).Append(int64(start + i))
		if k := rng.Int63n(6); k == 5 {
			b.Field(1).AppendNull()
		} else {
			b.Field(1).(*array.Int64Builder).Append(k)
		}
		b.Field(2).(*array.StringBuilder).Append(fmt.Sprintf("name-%06d", rng.Intn(1000)))
	}
	return b.NewRecordBatch()
}

// Later columns break the ties of earlier ones, equal rows keep their order,
// and a column the writer does not have changes nothing.
func TestClusterByColumns(t *testing.T) {
	p := New(Config{})
	defer p.Close()
	rng := rand.New(rand.NewSource(3))
	files := clusterRun(t, p, clusterIceberg, []string{"k", "absent", "name"}, nil, clusterBatch(rng, 0, 700), clusterBatch(rng, 700, 300))
	tbl := readTable(t, files[0].Path)
	defer tbl.Release()
	ids, ks, names := values(tbl, 0), values(tbl, 1), values(tbl, 2)
	rows := make([]int, len(ids))
	for i := range rows {
		rows[i] = i
	}
	num := func(s string) (n int) {
		if s == "null" {
			return -1
		}
		fmt.Sscan(s, &n)
		return n
	}
	if !slices.IsSortedFunc(rows, func(a, b int) int {
		return cmp.Or(cmp.Compare(num(ks[a]), num(ks[b])), cmp.Compare(names[a], names[b]), cmp.Compare(num(ids[a]), num(ids[b])))
	}) || len(ids) != 1000 {
		t.Fatalf("%d rows, not in order", len(ids))
	}

	// Only absent columns: the rows keep their order.
	files = clusterRun(t, p, clusterIceberg, []string{"absent"}, nil, clusterBatch(rng, 0, 100))
	if got := readIDs(t, files[0].Path); !slices.IsSorted(got) || len(got) != 100 || files[0].SortOrderID != 7 {
		t.Fatalf("ids %v, sort order %d", got, files[0].SortOrderID)
	}
}

type keyRange struct{ rows, min, max int64 }

// keyRanges returns the statistics of column c, an int64, per row group.
func keyRanges(t *testing.T, path string, c int) []keyRange {
	t.Helper()
	rdr, err := file.OpenParquetFile(localPath(path), false)
	if err != nil {
		t.Fatal(err)
	}
	defer rdr.Close()
	return rangesOf(t, rdr, c)
}

func rangesOf(t *testing.T, rdr *file.Reader, c int) []keyRange {
	t.Helper()
	var out []keyRange
	for i := range rdr.NumRowGroups() {
		rg := rdr.MetaData().RowGroup(i)
		chunk, err := rg.ColumnChunk(c)
		if err != nil {
			t.Fatal(err)
		}
		stats, err := chunk.Statistics()
		if err != nil {
			t.Fatal(err)
		}
		s := stats.(*metadata.Int64Statistics)
		out = append(out, keyRange{rg.NumRows(), s.Min(), s.Max()})
	}
	return out
}

// checkFlushes checks that the row groups fall into flushes runs of ordered
// ranges that share at most a boundary value.
func checkFlushes(t *testing.T, ranges []keyRange, flushes int) {
	t.Helper()
	runs := 1
	for i := 1; i < len(ranges); i++ {
		if ranges[i].min < ranges[i-1].max {
			runs++
		}
	}
	if runs != flushes {
		t.Fatalf("%d ordered runs, want %d: %v", runs, flushes, ranges)
	}
}

func shuffled(n int) arrow.RecordBatch {
	b := array.NewRecordBuilder(memory.NewGoAllocator(), clusterSchema)
	defer b.Release()
	for _, id := range rand.New(rand.NewSource(int64(n))).Perm(n) {
		b.Field(0).(*array.Int64Builder).Append(int64(id))
		b.Field(1).(*array.Int64Builder).Append(int64(id % 3))
		b.Field(2).(*array.StringBuilder).Append("x")
	}
	return b.NewRecordBatch()
}

// A buffer is sorted as a whole and cut into row groups; only a file of one
// buffer claims the sort order.
func TestClusterRowGroupsPerBuffer(t *testing.T) {
	p := New(Config{})
	defer p.Close()
	size := recordBytes(shuffled(1000))
	for _, tc := range []struct {
		name            string
		batches         int
		buffer          int64
		groups, flushes int
		order           int
	}{
		{"one buffer", 4, 0, 14, 1, 7}, // 4000 rows in 300s
		{"two batches a buffer", 4, 2 * size, 14, 2, 0},
		{"a batch a buffer and a rest", 3, 1, 12, 3, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			recs := make([]arrow.RecordBatch, tc.batches)
			for i := range recs {
				recs[i] = shuffled(1000)
			}
			files := clusterRun(t, p, clusterIceberg, []string{"id"}, func(s *datagateway.WriterSpec) { s.RowGroupRows, s.BufferBytes = 300, tc.buffer }, recs...)
			if len(files) != 1 || files[0].Rows != int64(1000*tc.batches) || files[0].SortOrderID != tc.order {
				t.Fatalf("files = %+v, want sort order %d", files, tc.order)
			}
			ranges := keyRanges(t, files[0].Path, 0)
			if len(ranges) != tc.groups {
				t.Fatalf("%d row groups, want %d: %v", len(ranges), tc.groups, ranges)
			}
			checkFlushes(t, ranges, tc.flushes)
		})
	}

	t.Run("rotation", func(t *testing.T) {
		files := clusterRun(t, p, clusterIceberg, []string{"id"}, func(s *datagateway.WriterSpec) { s.TargetFileBytes = size / 2 }, shuffled(1000), shuffled(1000), shuffled(1000))
		if len(files) != 2 || files[0].SortOrderID != 7 || files[1].SortOrderID != 7 || files[0].Rows+files[1].Rows != 3000 {
			t.Fatalf("files = %+v, want two sorted ones", files)
		}
	})
}

// Without clusterBy the buffer and row group sizes only cut row groups.
func TestRowGroupSettingsUnclustered(t *testing.T) {
	p := New(Config{})
	defer p.Close()
	size := recordBytes(shuffled(1000))
	for _, tc := range []struct {
		name         string
		buffer, rows int64
		want         []int64
	}{
		{"defaults", 0, 0, []int64{4000}},
		{"rows", 0, 1500, []int64{1500, 1500, 1000}},
		{"buffer", 2 * size, 0, []int64{2000, 2000}},
		{"both", 2 * size, 1500, []int64{1500, 1500, 1000}},
		{"rows on a batch boundary", 3 * size, 2000, []int64{2000, 2000}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			files := clusterRun(t, p, clusterIceberg, nil, func(s *datagateway.WriterSpec) { s.BufferBytes, s.RowGroupRows = tc.buffer, tc.rows },
				shuffled(1000), shuffled(1000), shuffled(1000), shuffled(1000))
			if got := readFooter(t, files[0].Path).rowGroups; !slices.Equal(got, tc.want) || files[0].SortOrderID != 0 {
				t.Fatalf("row groups %v, sort order %d, want %v", got, files[0].SortOrderID, tc.want)
			}
		})
	}
}

// The buffers of all open partitions stay within half of the budget.
func TestClusterPartitionBudget(t *testing.T) {
	const tuples, perTuple, batches = 8, 100, 60
	spec := wideSpec(t)
	rng := rand.New(rand.NewSource(5))
	perBatch := recordBytes(wideBatch(rng, 0, interleave(tuples, perTuple)))
	budget := 8 * perBatch
	log := &budgetLog{}
	p := New(Config{PartitionBufferBytes: budget})
	defer p.Close()
	p.budgetHook = log.hook
	w := openWriter(t, p, datagateway.WriterSpec{DataPrefix: localPrefix(t), Schema: wideSchema, PartitionSpec: &spec, TableSchema: wideIceberg,
		ClusterBy: []string{"id"}, SortOrderID: 7})
	for b := range batches {
		var keys []int64
		for k := range int64(tuples) {
			keys = append(keys, repeatKey(k, perTuple)...)
		}
		write(t, w, wideBatch(rng, b*len(keys), keys))
	}
	files, err := w.Close(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	for _, ev := range log.all() {
		if ev.site == "enforced" && ev.sum > budget/2 {
			t.Fatalf("%d bytes buffered, over half of the budget %d", ev.sum, budget)
		}
	}
	if log.count("largest") == 0 || len(files) != tuples {
		t.Fatalf("%d flushes for the budget, %d files; want some and %d", log.count("largest"), len(files), tuples)
	}
	rows := int64(0)
	for _, f := range files {
		rows += f.Rows
		if f.SortOrderID != 0 {
			t.Errorf("%s: sort order %d on a file of several buffers", f.Path, f.SortOrderID)
		}
	}
	if rows != tuples*perTuple*batches {
		t.Fatalf("%d rows, want %d", rows, tuples*perTuple*batches)
	}
}

// A partition's batch does not keep the batch it was split from.
func TestClusterPartitionRowsAreCopied(t *testing.T) {
	rec := shuffled(100)
	g := &rowGroup{rows: []int{10, 11, 12}}
	sub, _, err := subBatch(context.Background(), rec, g, recordBytes(rec), true)
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Release()
	if got := recordBytes(sub); sub.NumRows() != 3 || got > recordBytes(rec)/10 {
		t.Fatalf("%d rows in %d bytes of %d", sub.NumRows(), got, recordBytes(rec))
	}
}

func TestClusterBufferCappedByBudget(t *testing.T) {
	size := recordBytes(shuffled(1000)) + 1000*sortRowBytes
	p := New(Config{PartitionBufferBytes: 2 * size})
	defer p.Close()
	log := captureLog(t)
	files := clusterRun(t, p, clusterIceberg, []string{"id"}, func(s *datagateway.WriterSpec) { s.BufferBytes = 100 * size }, shuffled(1000), shuffled(1000))
	checkFlushes(t, keyRanges(t, files[0].Path, 0), 2)
	if !strings.Contains(log.String(), "gateway.bufferSize") {
		t.Errorf("no warning in %q", log.String())
	}
}

func TestClusterVariantColumn(t *testing.T) {
	rec := variantRowsBatch(t, 0, 50)
	sc := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: rec.ColumnName(0), Type: iceberg.PrimitiveTypes.Int64})
	p := New(Config{})
	defer p.Close()
	files := clusterRun(t, p, sc, []string{rec.ColumnName(0)}, func(s *datagateway.WriterSpec) { s.RowGroupRows = 20 }, rec)
	if got := readFooter(t, files[0].Path).rowGroups; !slices.Equal(got, []int64{20, 20, 10}) {
		t.Fatalf("row groups %v", got)
	}
}

func TestClusterRejectsColumnType(t *testing.T) {
	p := New(Config{})
	defer p.Close()
	sc := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "name", Type: iceberg.PrimitiveTypes.Int64})
	_, err := p.OpenTableWriter(context.Background(), datagateway.WriterSpec{DataPrefix: localPrefix(t), FilePrefix: "f", Schema: clusterSchema, TableSchema: sc, ClusterBy: []string{"name"}})
	if !errors.Is(err, datagateway.ErrInvalidClustering) || !strings.Contains(err.Error(), "utf8") || !strings.Contains(err.Error(), "long") {
		t.Fatalf("err = %v", err)
	}
}

// The rows of one sort are limited by the memory it needs, not only by the
// bytes of the buffer: a boolean takes a bit, its place in the order 16 bytes.
func TestClusterSortMemoryWithinBudget(t *testing.T) {
	const budget = 1 << 20
	batch := func(at arrow.DataType, n int) arrow.RecordBatch {
		b := array.NewRecordBuilder(memory.NewGoAllocator(), arrow.NewSchema([]arrow.Field{{Name: "c", Type: at}}, nil))
		defer b.Release()
		for i := range n {
			if fb, ok := b.Field(0).(*array.Float64Builder); ok {
				fb.Append(float64(i % 7))
			} else {
				b.Field(0).(*array.BooleanBuilder).Append(i%3 == 0)
			}
		}
		return b.NewRecordBatch()
	}
	for _, tc := range []struct {
		name   string
		at     arrow.DataType
		it     iceberg.Type
		perRow float64 // a row's value, its copy, the order and the scratch, a float's key
	}{
		{"boolean", arrow.FixedWidthTypes.Boolean, iceberg.PrimitiveTypes.Bool, 2./8 + 16},
		{"double", arrow.PrimitiveTypes.Float64, iceberg.PrimitiveTypes.Float64, 2*8 + 16 + 9},
	} {
		for _, batches := range []int{1, 100} {
			t.Run(fmt.Sprintf("%s in %d", tc.name, batches), func(t *testing.T) {
				const rows = 200_000
				p := New(Config{PartitionBufferBytes: budget})
				defer p.Close()
				sc := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "c", Type: tc.it})
				recs := make([]arrow.RecordBatch, batches)
				for i := range recs {
					recs[i] = batch(tc.at, rows/batches)
				}
				files := clusterRun(t, p, sc, []string{"c"}, nil, recs...)
				if len(files) != 1 || files[0].Rows != rows || files[0].SortOrderID != 0 {
					t.Fatalf("files = %+v", files)
				}
				groups := readFooter(t, files[0].Path).rowGroups // one per sort: they are below RowGroupRows
				if most := slices.Max(groups); float64(most)*tc.perRow > budget {
					t.Fatalf("%d rows sorted at once need %.0f bytes, over the budget %d", most, float64(most)*tc.perRow, budget)
				}
				if want := int(rows*tc.perRow*2/budget) + 2; len(groups) > want {
					t.Fatalf("%d sorts, want at most %d", len(groups), want)
				}
			})
		}
	}
}

// Every NaN is one value, the greatest, and -0 is before 0.
func TestClusterNaNOrder(t *testing.T) {
	schema := arrow.NewSchema([]arrow.Field{{Name: "d", Type: arrow.PrimitiveTypes.Float64}, {Name: "f", Type: arrow.PrimitiveTypes.Float32}, {Name: "k", Type: arrow.PrimitiveTypes.Int64}}, nil)
	sc := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "d", Type: iceberg.PrimitiveTypes.Float64},
		iceberg.NestedField{ID: 2, Name: "f", Type: iceberg.PrimitiveTypes.Float32}, iceberg.NestedField{ID: 3, Name: "k", Type: iceberg.PrimitiveTypes.Int64})
	inf, negZero := math.Inf(1), math.Copysign(0, -1)
	rows := []struct { // k is the wanted position
		d float64
		f float32
		k int64
	}{
		{math.Float64frombits(0x7ff8000000000001), math.Float32frombits(0x7fc00001), 5},
		{0, 0, 3},
		{math.Float64frombits(0xfff8000000000000), math.Float32frombits(0xffc00000), 7},
		{inf, float32(inf), 4},
		{math.Float64frombits(0xffffffffffffffff), math.Float32frombits(0xffffffff), 6},
		{-inf, float32(-inf), 0},
		{math.Float64frombits(0x7ff8000000000000), math.Float32frombits(0x7fc00000), 8},
		{negZero, float32(negZero), 2},
		{-1, -1, 1},
	}
	b := array.NewRecordBuilder(memory.NewGoAllocator(), schema)
	defer b.Release()
	for _, r := range rows {
		b.Field(0).(*array.Float64Builder).Append(r.d)
		b.Field(1).(*array.Float32Builder).Append(r.f)
		b.Field(2).(*array.Int64Builder).Append(r.k)
	}
	rec := b.NewRecordBatch()
	p := New(Config{})
	defer p.Close()
	defer rec.Release()
	for _, column := range []string{"d", "f"} {
		rec.Retain() // for the write
		files := clusterRun(t, p, sc, []string{column, "k"}, nil, rec)
		tbl := readTable(t, files[0].Path)
		if got := values(tbl, 2); !slices.IsSorted(got) || len(got) != len(rows) {
			t.Errorf("%s: order %v", column, got)
		}
		tbl.Release()
	}
}
