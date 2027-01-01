package lakekeeper

import (
	"errors"
	"fmt"
	"strings"

	"github.com/apache/iceberg-go"
	icebergtable "github.com/apache/iceberg-go/table"

	"github.com/datuplet/datuplet/pkg/icebergjob"
)

// ErrInvalidClustering marks a clusterBy the gateway cannot write; the server
// returns it as InvalidArgument.
var ErrInvalidClustering = errors.New("invalid clustering")

// BuildSortOrder returns the sort order of clusterBy columns: ascending, nulls
// first. No columns is the unsorted order. Errors wrap ErrInvalidClustering.
func BuildSortOrder(columns []string, sc *iceberg.Schema) (icebergtable.SortOrder, error) {
	if len(columns) == 0 {
		return icebergtable.UnsortedSortOrder, nil
	}
	fields := make([]icebergtable.SortField, len(columns))
	for i, name := range columns {
		f, ok := topLevelField(sc, name)
		if !ok {
			return icebergtable.SortOrder{}, fmt.Errorf("%w: column %q is not in the table schema", ErrInvalidClustering, name)
		}
		if !sortable(f.Type) {
			return icebergtable.SortOrder{}, fmt.Errorf("%w: cannot cluster by column %q of type %s", ErrInvalidClustering, name, f.Type)
		}
		fields[i] = icebergtable.SortField{SourceIDs: []int{f.ID}, Transform: iceberg.IdentityTransform{}, Direction: icebergtable.SortASC, NullOrder: icebergtable.NullsFirst}
	}
	order, err := icebergtable.NewSortOrder(icebergtable.InitialSortOrderID, fields)
	if err != nil {
		return icebergtable.SortOrder{}, fmt.Errorf("%w: %w", ErrInvalidClustering, err)
	}
	return order, nil
}

// sortable reports whether the gateway's writer sorts columns of type t.
func sortable(t iceberg.Type) bool {
	switch t.(type) {
	case iceberg.BooleanType, iceberg.Int32Type, iceberg.Int64Type, iceberg.Float32Type, iceberg.Float64Type,
		iceberg.DateType, iceberg.TimestampType, iceberg.TimestampTzType, iceberg.StringType, iceberg.BinaryType:
		return true
	}
	return false
}

// ClusterColumns returns the clusterBy columns that give t its sort order and
// the id of that order. A table without an order, or with one that clusterBy
// cannot declare (another engine's), has none: its files are written unsorted
// and claim no order.
func ClusterColumns(t *icebergtable.Table) (columns []string, orderID int) {
	order := t.SortOrder()
	for _, f := range order.Fields() {
		name, _ := t.Schema().FindColumnName(f.SourceID())
		column, ok := topLevelField(t.Schema(), name)
		if _, identity := f.Transform.(iceberg.IdentityTransform); !ok || !identity || !sortable(column.Type) ||
			f.Direction != icebergtable.SortASC || f.NullOrder != icebergtable.NullsFirst {
			return nil, 0
		}
		columns = append(columns, name)
	}
	if len(columns) == 0 {
		return nil, 0
	}
	return columns, order.OrderID()
}

// orderDiffers names the declared cluster columns and t's sort order, or
// returns "" when they are the same: by column id, transform, direction and null
// order. A column the gateway cannot sort by is an error, also when t's order
// has it.
func orderDiffers(t *icebergtable.Table, columns []string) (string, error) {
	declared, err := BuildSortOrder(columns, t.Schema())
	if err != nil {
		return "", err
	}
	order := t.SortOrder()
	if icebergjob.SameOrder(declared, order) {
		return "", nil
	}
	have := make([]string, 0, order.Len())
	for _, f := range order.Fields() {
		name, _ := t.Schema().FindColumnName(f.SourceID())
		if _, identity := f.Transform.(iceberg.IdentityTransform); !identity {
			name = f.Transform.String() + "(" + name + ")"
		}
		have = append(have, fmt.Sprintf("%s %s %s", name, f.Direction, f.NullOrder))
	}
	return fmt.Sprintf("clusterBy [%s] differs from the existing table's sort order [%s]", strings.Join(columns, ", "), strings.Join(have, ", ")), nil
}
