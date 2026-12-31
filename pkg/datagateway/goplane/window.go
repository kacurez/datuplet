package goplane

import (
	"fmt"
	"time"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"

	"github.com/datuplet/datuplet/pkg/datagateway"
)

// rowWindow is a ReadWindow typed for its table column.
type rowWindow struct {
	field iceberg.NestedField
	from  int64 // days (date) or microseconds (timestamp, timestamptz) since the epoch
}

func newRowWindow(sc *iceberg.Schema, w datagateway.ReadWindow) (*rowWindow, error) {
	for _, f := range sc.Fields() {
		if f.Name != w.Column {
			continue
		}
		switch f.Type.(type) {
		case iceberg.DateType:
			return &rowWindow{field: f, from: w.From.UTC().Truncate(24*time.Hour).Unix() / 86400}, nil
		case iceberg.TimestampType, iceberg.TimestampTzType:
			return &rowWindow{field: f, from: w.From.UnixMicro()}, nil
		}
		return nil, fmt.Errorf("%w: column %q has type %s, want date, timestamp or timestamptz", datagateway.ErrInvalidWindow, w.Column, f.Type)
	}
	return nil, fmt.Errorf("%w: the table has no column %q", datagateway.ErrInvalidWindow, w.Column)
}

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
