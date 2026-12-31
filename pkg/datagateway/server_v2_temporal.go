package datagateway

import (
	"errors"
	"fmt"
	"math"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/iceberg-go"

	"github.com/datuplet/datuplet/pkg/datagateway/schema"
	"github.com/datuplet/datuplet/pkg/lib/temporal"
	"github.com/datuplet/datuplet/pkg/pipeline/iospec"
)

// ErrInvalidTemporal marks a date, timestamp or timestamptz column the
// gateway cannot write: a declaration conflicting with the table's column
// type, or a value that does not convert. The server returns it as gRPC
// InvalidArgument (HTTP 400).
var ErrInvalidTemporal = errors.New("invalid date or timestamp column")

func invalidTemporal(format string, args ...any) error {
	return fmt.Errorf("%w: "+format, append([]any{ErrInvalidTemporal}, args...)...)
}

// configuredTemporalColumns returns the columns of an output entry declared
// with type date, timestamp or timestamptz.
func configuredTemporalColumns(out *iospec.Output) map[string]schema.DataType {
	cols := map[string]schema.DataType{}
	for _, c := range out.Columns {
		switch dt := schema.ParseDataType(c.Type); dt {
		case schema.TypeDate, schema.TypeTimestamp, schema.TypeTimestampTz:
			cols[c.Name] = dt
		}
	}
	return cols
}

// icebergTemporal returns the gateway type of a temporal Iceberg type.
func icebergTemporal(t iceberg.Type) (schema.DataType, bool) {
	switch t.(type) {
	case iceberg.DateType:
		return schema.TypeDate, true
	case iceberg.TimestampType:
		return schema.TypeTimestamp, true
	case iceberg.TimestampTzType:
		return schema.TypeTimestampTz, true
	}
	return schema.TypeUnknown, false
}

// checkTemporalTarget rejects a declared column that the table already has
// with another type.
func checkTemporalTarget(declared map[string]schema.DataType, table *iceberg.Schema) error {
	for name, want := range declared {
		if f, ok := tableColumn(table, name); ok {
			if have, _ := icebergTemporal(f.Type); have != want {
				return invalidTemporal("column %q is declared %s but the existing table has it as %s", name, want, f.Type)
			}
		}
	}
	return nil
}

// convertibleToTemporal reports whether a column of type from can be written
// into a column of the date or timestamp type to.
func convertibleToTemporal(from, to arrow.DataType) bool {
	switch from.ID() {
	case arrow.STRING, arrow.LARGE_STRING:
		return true
	case arrow.DATE32, arrow.DATE64:
		return to.ID() == arrow.DATE32
	case arrow.TIMESTAMP:
		return to.ID() == arrow.TIMESTAMP
	}
	return false
}

// temporalDestination returns s with its declared date and timestamp columns,
// and those the table has as such, in the canonical Arrow types (date32,
// microsecond timestamps). Every other column keeps its input type. A declared
// column whose input cannot be converted is an error.
func temporalDestination(s *schema.Schema, declared map[string]schema.DataType, table *iceberg.Schema) (*schema.Schema, error) {
	if err := checkTemporalTarget(declared, table); err != nil {
		return nil, err
	}
	fields := s.ArrowSchema().Fields()
	changed := false
	for i, f := range fields {
		want, isDeclared := declared[f.Name]
		if !isDeclared {
			tf, inTable := tableColumn(table, f.Name)
			if !inTable {
				continue
			}
			var ok bool
			if want, ok = icebergTemporal(tf.Type); !ok {
				continue
			}
		}
		to, err := schema.ToArrowType(want)
		if err != nil {
			return nil, err
		}
		if !convertibleToTemporal(f.Type, to) {
			if isDeclared {
				return nil, invalidTemporal("column %q: cannot write %s into a %s column", f.Name, f.Type, want)
			}
			continue
		}
		if !arrow.TypeEqual(f.Type, to) {
			fields[i].Type = to
			changed = true
		}
	}
	if !changed {
		return s, nil
	}
	md := s.ArrowSchema().Metadata()
	return schema.NewSchemaFromArrow(arrow.NewSchema(fields, &md))
}

// toTemporal converts arr, of a type convertibleToTemporal accepts, to the
// date32 or microsecond timestamp type to. Text is parsed (package temporal).
func toTemporal(arr arrow.Array, to arrow.DataType, mem memory.Allocator) (arrow.Array, error) {
	b := array.NewBuilder(mem, to)
	defer b.Release()
	for i := range arr.Len() {
		if arr.IsNull(i) {
			b.AppendNull()
			continue
		}
		var err error
		switch bb := b.(type) {
		case *array.Date32Builder:
			var days int32
			switch a := arr.(type) {
			case *array.Date32:
				days = int32(a.Value(i))
			case *array.Date64:
				days = int32(a.Value(i).ToTime().Unix() / 86400)
			case array.StringLike:
				days, err = temporal.Date(a.Value(i))
			}
			bb.Append(arrow.Date32(days))
		case *array.TimestampBuilder:
			var micros int64
			switch a := arr.(type) {
			case *array.Timestamp:
				micros, err = toMicros(int64(a.Value(i)), a.DataType().(*arrow.TimestampType).Unit)
			case array.StringLike:
				micros, err = temporal.Timestamp(a.Value(i))
			}
			bb.Append(arrow.Timestamp(micros))
		}
		if err != nil {
			v := arr.ValueStr(i)
			if len(v) > 80 {
				v = v[:80] + "...(truncated)"
			}
			return nil, invalidTemporal("row %d: value %q is not a valid %s", i, v, to)
		}
	}
	return b.NewArray(), nil
}

// toMicros converts a timestamp value of the given unit to microseconds.
func toMicros(v int64, unit arrow.TimeUnit) (int64, error) {
	mul := int64(1)
	switch unit {
	case arrow.Second:
		mul = 1_000_000
	case arrow.Millisecond:
		mul = 1_000
	case arrow.Nanosecond:
		q := v / 1_000
		if v%1_000 < 0 {
			q--
		}
		return q, nil
	}
	if v > math.MaxInt64/mul || v < math.MinInt64/mul {
		return 0, errors.New("out of range")
	}
	return v * mul, nil
}
