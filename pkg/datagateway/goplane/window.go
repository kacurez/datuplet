package goplane

import (
	"context"
	"fmt"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/compute"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"

	"github.com/datuplet/datuplet/pkg/datagateway"
)

// rowWindow is a ReadWindow typed for its table column.
type rowWindow struct {
	field iceberg.NestedField
	index int   // position of field in the table schema
	from  int64 // days (date) or microseconds (timestamp, timestamptz) since the epoch
}

func newRowWindow(sc *iceberg.Schema, w datagateway.ReadWindow) (*rowWindow, error) {
	for i, f := range sc.Fields() {
		if f.Name != w.Column {
			continue
		}
		switch f.Type.(type) {
		case iceberg.DateType:
			return &rowWindow{field: f, index: i, from: w.From.UTC().Truncate(24*time.Hour).Unix() / 86400}, nil
		case iceberg.TimestampType, iceberg.TimestampTzType:
			return &rowWindow{field: f, index: i, from: w.From.UnixMicro()}, nil
		}
		return nil, fmt.Errorf("%w: column %q has type %s, want date, timestamp or timestamptz", datagateway.ErrInvalidWindow, w.Column, f.Type)
	}
	return nil, fmt.Errorf("%w: the table has no column %q", datagateway.ErrInvalidWindow, w.Column)
}

// filter is the window as a scan filter, for planning only. Reading with it
// loses rows: iceberg-go v0.7.0 takes a Parquet statistic's NumValues, which
// excludes nulls, for the row group's total value count, so it skips a row
// group with as many nulls as values as if the column were all null. apply
// filters the rows instead.
func (w *rowWindow) filter() iceberg.BooleanExpression {
	ref := iceberg.Reference(w.field.Name)
	if _, ok := w.field.Type.(iceberg.DateType); ok {
		return iceberg.GreaterThanEqual(ref, iceberg.Date(w.from))
	}
	return iceberg.GreaterThanEqual(ref, iceberg.Timestamp(w.from))
}

// coversFile reports whether every row of the task's file is provably in the
// window: by the file's partition (the residual iceberg-go leaves is
// AlwaysTrue; it leaves none when the partition proves nothing), or by the
// file's column statistics, which iceberg-go does not use for this.
func (w *rowWindow) coversFile(task table.FileScanTask) bool {
	if _, ok := task.Residual.(iceberg.AlwaysTrue); ok {
		return true
	}
	if nulls, ok := task.File.NullValueCounts()[w.field.ID]; !ok || nulls != 0 {
		return false
	}
	lit, err := iceberg.LiteralFromBytes(w.field.Type, task.File.LowerBoundValues()[w.field.ID])
	if err != nil {
		return false
	}
	switch lower := lit.Any().(type) {
	case iceberg.Date:
		return int64(lower) >= w.from
	case iceberg.Timestamp:
		return int64(lower) >= w.from
	}
	return false
}

// apply returns the rows of rec, a batch under the table's schema, that are in
// the window. It takes over the caller's reference to rec.
func (w *rowWindow) apply(ctx context.Context, rec arrow.RecordBatch) (arrow.RecordBatch, error) {
	defer rec.Release()
	var at func(i int) int64
	col := rec.Column(w.index)
	switch c := col.(type) {
	case *array.Date32:
		at = func(i int) int64 { return int64(c.Value(i)) }
	case *array.Timestamp:
		at = func(i int) int64 { return int64(c.Value(i)) }
	default:
		return nil, fmt.Errorf("goplane: window column %q decoded as %s", w.field.Name, col.DataType())
	}
	b := array.NewBooleanBuilder(compute.GetAllocator(ctx))
	defer b.Release()
	b.Reserve(col.Len())
	kept := 0
	for i := range col.Len() {
		keep := col.IsValid(i) && at(i) >= w.from
		if keep {
			kept++
		}
		b.UnsafeAppend(keep)
	}
	if kept == col.Len() {
		rec.Retain()
		return rec, nil
	}
	mask := b.NewBooleanArray()
	defer mask.Release()
	return compute.FilterRecordBatch(ctx, rec, mask, compute.DefaultFilterOptions())
}
