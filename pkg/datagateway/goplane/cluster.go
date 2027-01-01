package goplane

import (
	"context"
	"fmt"
	"math"
	"sort"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/bitutil"
	"github.com/apache/arrow-go/v18/arrow/compute"
	"github.com/apache/arrow-go/v18/arrow/memory"

	"github.com/datuplet/datuplet/pkg/datagateway"
)

// sorter orders the rows of a clustered table's write buffer: ascending, nulls
// first, floats as Iceberg orders them.
type sorter struct {
	cols     []int // writer columns, in cluster order
	rowBytes int64 // what sorting one row takes beside its data
}

// Sorting a buffer takes, beside the buffer,
//
//	bytes + rows * (16 + 9 * float columns)
//
// bytes for the copies of its columns, 8 bytes a row for the permutation and 8
// for the scratch the kernel needs with nulls or several columns (always
// counted), and per float column a key of 8 bytes and a validity bit. All open
// buffers of a writer get one half of Config.PartitionBufferBytes and a sort the
// other, so a buffer ends when its sort would take more, and others are flushed
// before a piece that they leave no room for (see bufferSorted).
const (
	sortRowBytes      = 16
	sortFloatKeyBytes = 9
)

// newSorter resolves spec.ClusterBy against the columns that are written, or returns nil for a table that is not
// clustered. A column the writer does not have is null in every row and has no
// effect on the order.
func newSorter(spec datagateway.WriterSpec, columns *arrow.Schema) (*sorter, error) {
	if len(spec.ClusterBy) == 0 {
		return nil, nil
	}
	if spec.TableSchema == nil {
		return nil, fmt.Errorf("%w: clustered writer without a table schema", datagateway.ErrInvalidClustering)
	}
	s := &sorter{}
	for _, name := range spec.ClusterBy {
		idx := columns.FieldIndices(name)
		if len(idx) == 0 {
			continue
		}
		at := columns.Field(idx[0]).Type
		column, ok := spec.TableSchema.FindFieldByName(name)
		if !ok || converter(at, column.Type) == nil {
			return nil, fmt.Errorf("%w: cannot cluster by column %q: the writer has Arrow type %s, the table type %s", datagateway.ErrInvalidClustering, name, at, column.Type)
		}
		s.cols = append(s.cols, idx[0])
		if at.ID() == arrow.FLOAT32 || at.ID() == arrow.FLOAT64 {
			s.rowBytes += sortFloatKeyBytes
		}
	}
	if len(s.cols) > 0 {
		s.rowBytes += sortRowBytes
	}
	return s, nil
}

// indices returns the positions of the rows of cols in cluster order.
func (s *sorter) indices(ctx context.Context, cols []arrow.Array) (arrow.Array, error) {
	fields := make([]arrow.Field, len(s.cols))
	keys := make([]arrow.Array, len(s.cols))
	order := make([]compute.SortKey, len(s.cols))
	for i, c := range s.cols {
		keys[i] = sortKey(cols[c])
		defer keys[i].Release()
		fields[i] = arrow.Field{Type: keys[i].DataType(), Nullable: true}
		order[i] = compute.SortKey{ColumnIndex: i, Order: compute.SortOrderAscending, NullPlacement: compute.SortNullsAtStart}
	}
	rec := array.NewRecordBatch(arrow.NewSchema(fields, nil), keys, int64(cols[0].Len()))
	defer rec.Release()
	return compute.SortIndicesRecordBatch(ctx, rec, order)
}

// sortKey returns an array that sorts like col. The kernel puts NaN next to the
// nulls and does not order -0 and 0. Here -0 is before 0, as in the Iceberg spec
// and its bounds, and every NaN is the same greatest value: the spec takes the
// order of Java's comparisons, which know one NaN. (Its text also has a -NaN
// before -Infinity, which they never yield.) Bounds leave NaN out, so its place
// does not affect pruning.
func sortKey(col arrow.Array) arrow.Array {
	var value func(i int) float64
	switch col := col.(type) {
	case *array.Float32:
		value = func(i int) float64 { return float64(col.Value(i)) }
	case *array.Float64:
		value = col.Value
	default:
		col.Retain()
		return col
	}
	b := array.NewInt64Builder(memory.DefaultAllocator)
	defer b.Release()
	b.Resize(col.Len()) // Reserve would round up to a power of two
	for i := range col.Len() {
		if col.IsNull(i) {
			b.UnsafeAppendBoolToBitmap(false)
			continue
		}
		v := value(i)
		key := int64(math.Float64bits(v))
		switch {
		case math.IsNaN(v):
			key = math.MaxInt64
		case key < 0:
			key ^= math.MaxInt64
		}
		b.UnsafeAppend(key)
	}
	return b.NewArray()
}

// bufferSorted adds rec, whose buffers take size bytes, to f's buffer and
// flushes the buffer when it holds BufferBytes, or when sorting more rows would
// take over half of the memory budget; rec is split there. Every piece is
// charged what its buffers take, and the largest open buffers are flushed before
// it is added, so that all of them stay within the other half.
//
// A row that alone takes more than that cannot be split: it is buffered when all
// other buffers are empty, and flushed at once.
func (w *writer) bufferSorted(f *dataFile, rec arrow.RecordBatch, size int64) error {
	for rows, first := rec.NumRows(), int64(0); first < rows; {
		free := w.budget - f.buffered - f.bufferedRows*w.sorter.rowBytes
		whole := first == 0 && size+rows*w.sorter.rowBytes <= free
		n, bytes := rows, size
		if !whole {
			if n = w.rowsWithin(rec, first, free); n == 0 && f.bufferedRows > 0 {
				if err := w.flushSorted(f); err != nil {
					return err
				}
				continue
			}
			n = max(n, 1)
			bytes = rowsBytes(rec, first, n)
		}
		if err := w.makeRoom(f.path, bytes); err != nil {
			return err
		}
		part := rec
		if whole {
			rec.Retain()
		} else {
			var err error
			if part, err = copyRows(rec, first, first+n); err != nil {
				return fmt.Errorf("goplane: split batch for %s: %w", f.path, err)
			}
			bytes = recordBytes(part)
		}
		f.buffer = append(f.buffer, part)
		f.buffered += bytes
		f.bufferedRows += n
		first += n
		full := f.buffered >= w.spec.BufferBytes || f.buffered+f.bufferedRows*w.sorter.rowBytes > w.budget
		if first < rows || full {
			if err := w.flushSorted(f); err != nil {
				return err
			}
		}
	}
	return nil
}

// rowsWithin returns how many rows of rec from first on can be buffered and
// sorted in free bytes.
func (w *writer) rowsWithin(rec arrow.RecordBatch, first, free int64) int64 {
	return int64(sort.Search(int(rec.NumRows()-first), func(i int) bool {
		n := int64(i) + 1
		return rowsBytes(rec, first, n)+n*w.sorter.rowBytes > free
	}))
}

// rowsBytes is the size of the buffers copyRows makes for the n rows of rec from
// first on.
func rowsBytes(rec arrow.RecordBatch, first, n int64) int64 {
	var bytes int64
	for _, col := range rec.Columns() {
		bytes += rangeBytes(col.Data(), first, n)
	}
	return bytes
}

// rangeBytes is rowsBytes of one column: exact for the types the format adapters yield, and the share of
// the rows in d's buffers for others.
func rangeBytes(d arrow.ArrayData, first, n int64) int64 {
	bufs, at := d.Buffers(), int64(d.Offset())+first
	bits := bitutil.BytesForBits(n)
	var bytes int64
	if len(bufs) > 0 && bufs[0] != nil && d.NullN() != 0 {
		bytes = bits
	}
	dt := d.DataType()
	if ext, ok := dt.(arrow.ExtensionType); ok {
		dt = ext.StorageType()
	}
	switch dt := dt.(type) {
	case *arrow.NullType:
		return 0
	case *arrow.BooleanType:
		return bytes + bits
	case *arrow.StringType, *arrow.BinaryType, *arrow.ListType, *arrow.MapType:
		if n == 0 { // offsets may have no buffer
			return 4
		}
		offsets := arrow.Int32Traits.CastFromBytes(bufs[1].Bytes())
		return bytes + 4*(n+1) + valueBytes(d, int64(offsets[at]), int64(offsets[at+n]))
	case *arrow.LargeStringType, *arrow.LargeBinaryType, *arrow.LargeListType:
		if n == 0 { // offsets may have no buffer
			return 8
		}
		offsets := arrow.Int64Traits.CastFromBytes(bufs[1].Bytes())
		return bytes + 8*(n+1) + valueBytes(d, offsets[at], offsets[at+n])
	case *arrow.FixedSizeListType:
		size := int64(dt.Len())
		return bytes + rangeBytes(d.Children()[0], at*size, n*size)
	case *arrow.StructType:
		for _, c := range d.Children() {
			bytes += rangeBytes(c, at, n)
		}
		return bytes
	case *arrow.DictionaryType:
		return bytes + n*int64(dt.IndexType.(arrow.FixedWidthDataType).Bytes())
	case arrow.FixedWidthDataType:
		return bytes + n*int64(dt.Bytes())
	}
	return dataBytes(d) * n / int64(max(d.Len(), 1))
}

// valueBytes is the size of the values from to to of d, which has offsets into
// its bytes or its child.
func valueBytes(d arrow.ArrayData, from, to int64) int64 {
	if len(d.Children()) == 0 {
		return to - from
	}
	return rangeBytes(d.Children()[0], from, to-from)
}

// copyRows returns rows first to last of rec in buffers of their own; a slice
// would keep all of rec in memory.
func copyRows(rec arrow.RecordBatch, first, last int64) (arrow.RecordBatch, error) {
	cols := make([]arrow.Array, 0, rec.NumCols())
	defer func() {
		for _, c := range cols {
			c.Release()
		}
	}()
	for _, col := range rec.Columns() {
		part := array.NewSlice(col, first, last)
		own, err := array.Concatenate([]arrow.Array{part}, memory.DefaultAllocator)
		part.Release()
		if err != nil {
			return nil, err
		}
		cols = append(cols, own)
	}
	return array.NewRecordBatch(rec.Schema(), cols, last-first), nil
}

// flushSorted sorts what f buffers and writes it as row groups. The rows are
// copied one column at a time.
func (w *writer) flushSorted(f *dataFile) error {
	if len(f.buffer) == 0 {
		return nil
	}
	if w.hook != nil {
		w.hook(w.sortEvent(f))
	}
	cols, err := takeColumns(f)
	defer func() {
		for _, c := range cols {
			c.Release()
		}
	}()
	if err != nil {
		return fmt.Errorf("goplane: sort %s: %w", f.path, err)
	}
	f.flushes++
	var order arrow.Array
	if len(w.sorter.cols) > 0 {
		if order, err = w.sorter.indices(w.ctx, cols); err != nil {
			return fmt.Errorf("goplane: sort %s: %w", f.path, err)
		}
		defer order.Release()
	}
	rows := int64(cols[0].Len())
	for first := int64(0); first < rows; first += w.spec.RowGroupRows {
		if err := f.fw.NewRowGroupChecked(); err != nil {
			return fmt.Errorf("goplane: encode %s: %w", f.path, err)
		}
		last := min(first+w.spec.RowGroupRows, rows)
		for _, col := range cols {
			if err := writeRows(w.ctx, f, col, order, first, last); err != nil {
				return fmt.Errorf("goplane: encode %s: %w", f.path, err)
			}
		}
	}
	return nil
}

// sortEvent is the budget as the sort of f's buffer starts. f may have left
// w.open already.
func (w *writer) sortEvent(f *dataFile) budgetEvent {
	ev := budgetEvent{site: "sort", path: f.path, sum: f.buffered, budget: w.budget, open: len(w.open), charged: f.buffered}
	for _, o := range w.open {
		if o != f {
			ev.sum += o.buffered
		}
	}
	for _, rec := range f.buffer {
		ev.bytes += recordBytes(rec)
		ev.rows += rec.NumRows()
	}
	return ev
}

// takeColumns empties f's buffer into one array per column.
func takeColumns(f *dataFile) ([]arrow.Array, error) {
	recs := f.buffer
	chunks := make([][]arrow.Array, recs[0].NumCols())
	for c := range chunks {
		for _, rec := range recs {
			rec.Column(c).Retain()
			chunks[c] = append(chunks[c], rec.Column(c))
		}
	}
	f.dropBuffer()
	var cols []arrow.Array
	var failed error
	for _, parts := range chunks {
		if failed == nil {
			var col arrow.Array
			if col, failed = array.Concatenate(parts, memory.DefaultAllocator); failed == nil {
				cols = append(cols, col)
			}
		}
		for _, a := range parts {
			a.Release()
		}
	}
	return cols, failed
}

// writeRows writes the rows at positions first to last of order (nil: of col)
// to f's row group.
func writeRows(ctx context.Context, f *dataFile, col, order arrow.Array, first, last int64) error {
	if order == nil {
		part := array.NewSlice(col, first, last)
		defer part.Release()
		return f.fw.WriteColumnData(part)
	}
	idx := array.NewSlice(order, first, last)
	defer idx.Release()
	part, err := compute.TakeArray(ctx, col, idx)
	if err != nil {
		return err
	}
	defer part.Release()
	return f.fw.WriteColumnData(part)
}
