package icebergjob

import (
	"fmt"
	"slices"

	"github.com/apache/iceberg-go"
	icebergtable "github.com/apache/iceberg-go/table"
)

// Layout is the layout a FULL_LOAD gives a table. The commit that replaces the
// files changes the table to it, since every file of the old layout goes.
type Layout struct {
	// PartitionSpec is the spec the new files are written under. Its fields
	// name columns by id; its own id and field ids are those Stage gave it on
	// the table it was planned on, and are assigned again on each commit
	// attempt.
	PartitionSpec iceberg.PartitionSpec
	// SortOrder is the table's new sort order; nil leaves the one it has.
	SortOrder *icebergtable.SortOrder
}

// Stage returns a transaction on tbl that changes it to l, and tbl as that
// transaction would leave it.
func (l *Layout) Stage(tbl *icebergtable.Table) (*icebergtable.Transaction, *icebergtable.Table, error) {
	txn := tbl.NewTransaction()
	if err := stageSpec(txn, tbl, l.PartitionSpec); err != nil {
		return nil, nil, fmt.Errorf("change the partition spec: %w", err)
	}
	if l.SortOrder != nil {
		if err := txn.ReplaceSortOrder(*l.SortOrder); err != nil {
			return nil, nil, fmt.Errorf("change the sort order: %w", err)
		}
	}
	staged, err := txn.StagedTable()
	if err != nil {
		return nil, nil, fmt.Errorf("change the layout: %w", err)
	}
	return txn, staged.Table, nil
}

// stageSpec gives the table a spec with the fields of want, in their order.
func stageSpec(txn *icebergtable.Transaction, tbl *icebergtable.Table, want iceberg.PartitionSpec) error {
	spec := tbl.Spec()
	current, wanted := specFields(spec), specFields(want)
	// An update keeps the fields that stay in front of the new ones. When that
	// is not the wanted order, one update removes all fields and another adds
	// them.
	kept := slices.DeleteFunc(slices.Clone(current), func(f iceberg.PartitionField) bool {
		return !slices.ContainsFunc(wanted, func(w iceberg.PartitionField) bool { return samePartitionField(f, w) })
	})
	inOrder := len(kept) <= len(wanted) && slices.EqualFunc(kept, wanted[:min(len(kept), len(wanted))], samePartitionField)
	if !inOrder {
		kept = nil
	}
	update := txn.UpdateSpec(true)
	for _, f := range current {
		if !slices.ContainsFunc(kept, func(k iceberg.PartitionField) bool { return samePartitionField(f, k) }) {
			update.RemoveField(f.Name)
		}
	}
	if !inOrder {
		if err := update.Commit(); err != nil {
			return err
		}
		update = txn.UpdateSpec(true)
	}
	for _, f := range wanted[len(kept):] {
		column, ok := tbl.Schema().FindColumnName(f.SourceID())
		if !ok {
			return fmt.Errorf("partition field %s: the table has no column with id %d", f.Name, f.SourceID())
		}
		update.AddField(column, f.Transform, "")
	}
	return update.Commit()
}

func specFields(spec iceberg.PartitionSpec) []iceberg.PartitionField {
	out := make([]iceberg.PartitionField, 0, spec.NumFields())
	for _, f := range spec.Fields() {
		out = append(out, f)
	}
	return out
}

func samePartitionField(a, b iceberg.PartitionField) bool {
	return a.SourceID() == b.SourceID() && a.Transform.Equals(b.Transform)
}

// tuplesUnder returns tuples of l.PartitionSpec with the field ids of spec,
// which has the same fields: a concurrent spec change can shift the ids.
func (l *Layout) tuplesUnder(spec iceberg.PartitionSpec, tuples []map[int]any) ([]map[int]any, error) {
	from, to := specFields(l.PartitionSpec), specFields(spec)
	if !slices.EqualFunc(from, to, samePartitionField) {
		return nil, fmt.Errorf("partition spec changed during the run (%v → %v)", l.PartitionSpec, spec)
	}
	out := make([]map[int]any, len(tuples))
	for i, t := range tuples {
		out[i] = make(map[int]any, len(to))
		for j, f := range to {
			out[i][f.FieldID] = t[from[j].FieldID]
		}
	}
	return out, nil
}
