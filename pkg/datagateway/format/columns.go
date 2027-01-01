package format

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
)

// ErrColumns marks a chunk whose columns are not those of the writer's schema.
var ErrColumns = errors.New("the chunk's columns do not match the writer's schema")

// columnOrder matches the columns of a chunk, named have, to the schema want by
// name: element i of the result is the position in have of want's column i. It
// is nil when both have the same order.
func columnOrder(have []string, want *arrow.Schema) ([]int, error) {
	names := fieldNames(want)
	if slices.Equal(have, names) {
		return nil, nil
	}
	at := make(map[string]int, len(have))
	var twice, missing, unknown []string
	for i, n := range have {
		if _, ok := at[n]; ok {
			twice = append(twice, n)
		} else if !want.HasField(n) {
			unknown = append(unknown, n)
		}
		at[n] = i
	}
	order := make([]int, len(names))
	for i, n := range names {
		var ok bool
		if order[i], ok = at[n]; !ok {
			missing = append(missing, n)
		}
	}
	var problems []string
	for _, p := range []struct {
		what  string
		names []string
	}{{"missing", missing}, {"unknown", unknown}, {"repeated", twice}} {
		if len(p.names) > 0 {
			problems = append(problems, fmt.Sprintf("%s: %q", p.what, p.names))
		}
	}
	if len(problems) == 0 && len(have) != len(names) { // the schema itself repeats a name
		problems = append(problems, fmt.Sprintf("%d columns, want %d", len(have), len(names)))
	}
	if len(problems) > 0 {
		return nil, fmt.Errorf("%w: %s", ErrColumns, strings.Join(problems, "; "))
	}
	return order, nil
}

func fieldNames(s *arrow.Schema) []string {
	names := make([]string, s.NumFields())
	for i := range names {
		names[i] = s.Field(i).Name
	}
	return names
}

// orderColumns returns rec with its columns in the order columnOrder gave. It
// consumes rec.
func orderColumns(rec arrow.Record, order []int) arrow.Record {
	if order == nil {
		return rec
	}
	defer rec.Release()
	fields := make([]arrow.Field, len(order))
	cols := make([]arrow.Array, len(order))
	for i, from := range order {
		fields[i], cols[i] = rec.Schema().Field(from), rec.Column(from)
	}
	md := rec.Schema().Metadata()
	return array.NewRecord(arrow.NewSchema(fields, &md), cols, rec.NumRows())
}

// emptyRecord returns a record of s without rows. It still has every column.
func emptyRecord(s *arrow.Schema, mem memory.Allocator) arrow.Record {
	b := array.NewRecordBuilder(mem, s)
	defer b.Release()
	return b.NewRecord()
}

// noRecord is the record of a chunk without rows whose schema is not known.
func noRecord() arrow.Record { return array.NewRecord(arrow.NewSchema(nil, nil), nil, 0) }
