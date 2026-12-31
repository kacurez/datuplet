package goplane

import (
	"context"
	"fmt"
	"math"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/compute"
	"github.com/apache/arrow-go/v18/arrow/memory"

	"github.com/datuplet/datuplet/pkg/datagateway"
)

// sorter orders the rows of a clustered table's write buffer: ascending, nulls
// first, floats as Iceberg orders them.
type sorter struct {
	cols []int // writer columns, in cluster order
}

// newSorter resolves spec.ClusterBy, or returns nil for a table that is not
// clustered. A column the writer does not have is null in every row and has no
// effect on the order.
func newSorter(spec datagateway.WriterSpec) (*sorter, error) {
	if len(spec.ClusterBy) == 0 {
		return nil, nil
	}
	if spec.TableSchema == nil {
		return nil, fmt.Errorf("%w: clustered writer without a table schema", datagateway.ErrInvalidClustering)
	}
	s := &sorter{}
	for _, name := range spec.ClusterBy {
		idx := spec.Schema.FieldIndices(name)
		if len(idx) == 0 {
			continue
		}
		at := spec.Schema.Field(idx[0]).Type
		column, ok := spec.TableSchema.FindFieldByName(name)
		if !ok || converter(at, column.Type) == nil {
			return nil, fmt.Errorf("%w: cannot cluster by column %q: the writer has Arrow type %s, the table type %s", datagateway.ErrInvalidClustering, name, at, column.Type)
		}
		s.cols = append(s.cols, idx[0])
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
// nulls and does not order -0 and 0; Iceberg has -0 before 0 and NaN last,
// which is the order of the bits as sign and magnitude.
func sortKey(col arrow.Array) arrow.Array {
	var bits func(i int) int64
	switch col := col.(type) {
	case *array.Float32:
		bits = func(i int) int64 { return int64(math.Float64bits(float64(col.Value(i)))) }
	case *array.Float64:
		bits = func(i int) int64 { return int64(math.Float64bits(col.Value(i))) }
	default:
		col.Retain()
		return col
	}
	b := array.NewInt64Builder(memory.DefaultAllocator)
	defer b.Release()
	b.Reserve(col.Len())
	for i := range col.Len() {
		if col.IsNull(i) {
			b.UnsafeAppendBoolToBitmap(false)
			continue
		}
		v := bits(i)
		if v < 0 {
			v ^= math.MaxInt64
		}
		b.UnsafeAppend(v)
	}
	return b.NewArray()
}

// flushSorted sorts what f buffers and writes it as row groups. The rows are
// copied one column at a time, so the copies hold at most the largest column
// beside the buffer.
func (w *writer) flushSorted(f *dataFile) error {
	if len(f.buffer) == 0 {
		return nil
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
