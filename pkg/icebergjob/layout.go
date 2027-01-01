package icebergjob

import (
	"fmt"
	"slices"
	"strings"

	"github.com/apache/iceberg-go"
	icebergtable "github.com/apache/iceberg-go/table"
)

// Layout is the table layout a set of files was written for, and which parts of
// it the output declares. A commit makes sure of the declared parts on every
// attempt: FULL_LOAD changes the table to them, since every file of an old
// layout goes, and the other modes fail when the table no longer has them. A
// part that is not declared is never changed.
type Layout struct {
	// PartitionSpec is the spec the files are written under. Its fields name
	// columns by id; its own id and field ids are those of the table it was
	// planned on, and can be others when the commit is made.
	PartitionSpec iceberg.PartitionSpec
	// SortOrder is the table's sort order the files were planned with. The sort
	// order ids of the files are its id, or 0.
	SortOrder icebergtable.SortOrder

	DeclaresSpec, DeclaresOrder bool
}

// Merge returns the layout for the files of both l and o; ok is false when they
// were written for different ones. It declares what either of them does.
func (l *Layout) Merge(o *Layout) (merged *Layout, ok bool) {
	if l == nil || o == nil {
		return nil, l == o
	}
	m := *l
	m.DeclaresSpec, m.DeclaresOrder = l.DeclaresSpec || o.DeclaresSpec, l.DeclaresOrder || o.DeclaresOrder
	return &m, l.PartitionSpec.Equals(o.PartitionSpec) && l.SortOrder.Equals(o.SortOrder)
}

// Stage returns a transaction on tbl that changes it to what l declares, and
// tbl as that transaction would leave it.
func (l *Layout) Stage(tbl *icebergtable.Table) (*icebergtable.Transaction, *icebergtable.Table, error) {
	txn := tbl.NewTransaction()
	if l.DeclaresSpec {
		if err := stageSpec(txn, tbl, l.PartitionSpec); err != nil {
			return nil, nil, notApplicable("change the partition spec: %w", err)
		}
	}
	if l.DeclaresOrder {
		if err := txn.ReplaceSortOrder(l.SortOrder); err != nil {
			return nil, nil, notApplicable("change the sort order: %w", err)
		}
	}
	staged, err := txn.StagedTable()
	if err != nil {
		return nil, nil, fmt.Errorf("change the layout: %w", err)
	}
	return txn, staged.Table, nil
}

// check fails when tbl does not have what l declares.
func (l *Layout) check(tbl *icebergtable.Table) error {
	if spec := tbl.Spec(); l.DeclaresSpec && !SameSpec(l.PartitionSpec, spec) {
		return specChanged(l.PartitionSpec, spec)
	}
	if order := tbl.SortOrder(); l.DeclaresOrder && !SameOrder(l.SortOrder, order) {
		return notApplicable("the table's sort order changed during the run (%s → %s); run it again", orderText(l.SortOrder), orderText(order))
	}
	return nil
}

func specChanged(from, to iceberg.PartitionSpec) error {
	return notApplicable("partition spec changed during the run (%s → %s); run it again", specText(from), specText(to))
}

// specIDChanged is specChanged for files of which only the spec id is known.
func specIDChanged(from int, tbl *icebergtable.Table) error {
	return notApplicable("partition spec changed during the run (spec id %d → %d %s); run it again", from, tbl.Metadata().DefaultPartitionSpec(), specText(tbl.Spec()))
}

// specText is spec on one line, columns by id: [bucket[4](1), day(2)].
func specText(spec iceberg.PartitionSpec) string {
	var fields []string
	for _, f := range specFields(spec) {
		fields = append(fields, fmt.Sprintf("%s(%d)", f.Transform, f.SourceID()))
	}
	return "[" + strings.Join(fields, ", ") + "]"
}

func orderText(order icebergtable.SortOrder) string {
	var fields []string
	for i := range order.Len() {
		f := order.Field(i)
		fields = append(fields, f.String())
	}
	return "[" + strings.Join(fields, ", ") + "]"
}

// requirements are what the catalog must still have as in tbl for a commit of
// files written under its spec: the snapshot alone does not show a change of the
// table's layout.
func (l *Layout) requirements(tbl *icebergtable.Table) []icebergtable.Requirement {
	reqs := []icebergtable.Requirement{icebergtable.AssertDefaultSpecID(tbl.Metadata().DefaultPartitionSpec())}
	if l != nil && l.DeclaresOrder {
		reqs = append(reqs, icebergtable.AssertDefaultSortOrderID(tbl.Metadata().DefaultSortOrder()))
	}
	return reqs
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
	return slices.Equal(a.SourceIDs, b.SourceIDs) && a.Transform.Equals(b.Transform)
}

// SameSpec reports whether a and b partition alike: the same transforms of the
// same columns, by id, in the same order. Names and field ids do not count.
func SameSpec(a, b iceberg.PartitionSpec) bool {
	return slices.EqualFunc(specFields(a), specFields(b), samePartitionField)
}

// SameOrder reports whether a and b sort alike, whatever their ids.
func SameOrder(a, b icebergtable.SortOrder) bool {
	if a.Len() != b.Len() {
		return false
	}
	for i := range a.Len() {
		if !a.Field(i).Equals(b.Field(i)) {
			return false
		}
	}
	return true
}

// tuplesUnder returns tuples of l.PartitionSpec with the field ids of spec,
// which must have the same fields: a concurrent change can shift the ids.
func (l *Layout) tuplesUnder(spec iceberg.PartitionSpec, tuples []map[int]any) ([]map[int]any, error) {
	if len(tuples) == 0 {
		return nil, nil
	}
	if !SameSpec(l.PartitionSpec, spec) {
		return nil, specChanged(l.PartitionSpec, spec)
	}
	from, to := specFields(l.PartitionSpec), specFields(spec)
	out := make([]map[int]any, len(tuples))
	for i, t := range tuples {
		if err := checkTuple(l.PartitionSpec, t); err != nil {
			return nil, err
		}
		out[i] = make(map[int]any, len(to))
		for j, f := range to {
			out[i][f.FieldID] = t[from[j].FieldID]
		}
	}
	return out, nil
}

// checkTuple fails unless tuple has a value, nil for a null, for every field of
// spec and no other: a missing one must not be taken for a null.
func checkTuple(spec iceberg.PartitionSpec, tuple map[int]any) error {
	known := make(map[int]bool, spec.NumFields())
	for _, f := range spec.Fields() {
		known[f.FieldID] = true
		if _, ok := tuple[f.FieldID]; !ok {
			return notApplicable("the partition tuple %v of a file has no value for field %d (%s)", tuple, f.FieldID, f.Name)
		}
	}
	for id := range tuple {
		if !known[id] {
			return notApplicable("the partition tuple %v of a file has a value for the unknown field %d", tuple, id)
		}
	}
	return nil
}
