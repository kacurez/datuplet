package lakekeeper

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	icebergtable "github.com/apache/iceberg-go/table"

	"github.com/datuplet/datuplet/pkg/datagateway/manifest"
	"github.com/datuplet/datuplet/pkg/icebergjob"
)

// ErrInvalidPartition marks a partitionBy or table partition spec the
// gateway cannot write (spec decision 3); the server returns it as gRPC
// InvalidArgument (HTTP 400).
var ErrInvalidPartition = errors.New("invalid partitioning")

// PartitionField is one configured partition field
// (iospec.PartitionField).
type PartitionField struct {
	SourceColumn string
	Transform    string
}

func (f PartitionField) String() string { return f.Transform + "(" + f.SourceColumn + ")" }

func invalidPartition(format string, args ...any) error {
	return fmt.Errorf("%w: "+format, append([]any{ErrInvalidPartition}, args...)...)
}

// Layout is the table layout an output entry declares.
type Layout struct {
	PartitionBy []PartitionField // empty: whatever the table has
	ClusterBy   []string         // empty: whatever the table has
	// Replace: the commit replaces the table's files (write.mode replace), so
	// it can change the layout of an existing table.
	Replace bool
}

// LayoutPlan is what comes of a declared layout and an existing table's.
type LayoutPlan struct {
	// Mismatch names both layouts. It is set when they differ and the write
	// mode cannot change the table's; then there is no Layout.
	Mismatch string
	// Layout is the layout to write files for, which the commit makes sure of:
	// the declared one, and the table's where none is declared.
	Layout *icebergjob.Layout
}

// LoadOrCreateTable loads (ns, tbl) from cat or, when it is missing, creates
// it from the schema provider's schema with the declared layout. It
// returns the table as the catalog has it (the catalog may reassign field
// ids) and checks that table's current spec for writing. When the commit has to
// change the table's layout, the table is returned as the change will leave it:
// files are written for that spec and sort order. Spec decisions 3–5.
func LoadOrCreateTable(ctx context.Context, cat catalog.Catalog, ns, tbl string, sp SchemaProvider, layout Layout) (t *icebergtable.Table, plan LayoutPlan, err error) {
	ident := catalog.ToIdentifier(ns, tbl)
	t, err = cat.LoadTable(ctx, ident)
	created := false
	if err != nil {
		if !errors.Is(err, catalog.ErrNoSuchTable) {
			return nil, plan, fmt.Errorf("lakekeeper: load %s.%s: %w", ns, tbl, err)
		}
		if sp == nil {
			return nil, plan, fmt.Errorf("lakekeeper: table %s.%s missing and no schema available to create it", ns, tbl)
		}
		gwSchema, schErr := sp(ctx)
		if schErr != nil {
			return nil, plan, fmt.Errorf("lakekeeper: schema provider for %s.%s: %w", ns, tbl, schErr)
		}
		if gwSchema == nil {
			return nil, plan, fmt.Errorf("lakekeeper: schema provider returned nil for %s.%s", ns, tbl)
		}
		icSchema, convErr := manifest.SchemaToIceberg(gwSchema)
		if convErr != nil {
			return nil, plan, fmt.Errorf("lakekeeper: cannot convert gateway schema for %s.%s: %w", ns, tbl, convErr)
		}
		spec, specErr := BuildPartitionSpec(layout.PartitionBy, icSchema)
		if specErr != nil {
			return nil, plan, fmt.Errorf("table %s.%s: %w", ns, tbl, specErr)
		}
		order, orderErr := BuildSortOrder(layout.ClusterBy, icSchema)
		if orderErr != nil {
			return nil, plan, fmt.Errorf("table %s.%s: %w", ns, tbl, orderErr)
		}
		if err := ensureNamespace(ctx, cat, ns); err != nil {
			return nil, plan, err
		}
		// No iceberg-go internal commit retry: it re-bases the snapshot's
		// first-row-id but not the explicit per-file row ids of a
		// partitioned v3 commit (spec decision B3).
		t, err = cat.CreateTable(ctx, ident, icSchema, catalog.WithPartitionSpec(&spec), catalog.WithSortOrder(order), catalog.WithProperties(iceberg.Properties{
			icebergtable.PropertyFormatVersion: "3",
			icebergtable.CommitNumRetriesKey:   "0",
		}))
		switch {
		case err == nil:
			created = true
		case errors.Is(err, catalog.ErrTableAlreadyExists):
			// Concurrent committer race: the table exists after all.
			if t, err = cat.LoadTable(ctx, ident); err != nil {
				return nil, plan, fmt.Errorf("lakekeeper: load %s.%s after race: %w", ns, tbl, err)
			}
		default:
			return nil, plan, fmt.Errorf("lakekeeper: create %s.%s: %w", ns, tbl, err)
		}
	}
	if !created {
		if plan.Mismatch, err = layoutDiffers(t, layout); err != nil {
			return nil, LayoutPlan{}, fmt.Errorf("table %s.%s: %w", ns, tbl, err)
		}
	}
	if plan.Mismatch != "" && layout.Replace {
		if t, err = changeLayout(t, layout); err != nil {
			return nil, LayoutPlan{}, fmt.Errorf("table %s.%s: %w", ns, tbl, err)
		}
		plan.Mismatch = ""
	}
	if err := CheckWriteSpec(t); err != nil {
		return nil, LayoutPlan{}, fmt.Errorf("table %s.%s: %w", ns, tbl, err)
	}
	if plan.Mismatch == "" {
		plan.Layout = &icebergjob.Layout{PartitionSpec: t.Spec(), SortOrder: t.SortOrder(),
			DeclaresSpec: len(layout.PartitionBy) > 0, DeclaresOrder: len(layout.ClusterBy) > 0}
	}
	return t, plan, nil
}

// layoutDiffers names the declared and the table's layout, or returns "" when
// the table has everything layout declares. The error is that of a layout t's
// columns cannot have.
func layoutDiffers(t *icebergtable.Table, layout Layout) (string, error) {
	var diffs []string
	if len(layout.PartitionBy) > 0 {
		d, err := SpecDiffers(t.Spec(), t.Schema(), layout.PartitionBy)
		if err != nil {
			return "", err
		}
		if d != "" {
			diffs = append(diffs, d)
		}
	}
	if len(layout.ClusterBy) > 0 {
		d, err := orderDiffers(t, layout.ClusterBy)
		if err != nil {
			return "", err
		}
		if d != "" {
			diffs = append(diffs, d)
		}
	}
	return strings.Join(diffs, "; "), nil
}

// changeLayout returns t as a commit that gives it the declared layout will
// leave it. What layout does not declare stays.
func changeLayout(t *icebergtable.Table, layout Layout) (*icebergtable.Table, error) {
	change := &icebergjob.Layout{DeclaresSpec: len(layout.PartitionBy) > 0, DeclaresOrder: len(layout.ClusterBy) > 0}
	var err error
	if change.PartitionSpec, err = BuildPartitionSpec(layout.PartitionBy, t.Schema()); err != nil {
		return nil, err
	}
	if change.SortOrder, err = BuildSortOrder(layout.ClusterBy, t.Schema()); err != nil {
		return nil, err
	}
	_, staged, err := change.Stage(t)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidPartition, err)
	}
	// A format version 1 table keeps the removed fields as void ones.
	diff, err := layoutDiffers(staged, layout)
	if err != nil {
		return nil, err
	}
	if diff != "" {
		return nil, invalidPartition("%s, and a format version %d table cannot change to it; drop the table", diff, t.Metadata().Version())
	}
	return staged, nil
}

// BuildPartitionSpec builds the spec a new table is created with from the
// configured fields, bound to sc (the destination schema). Field names follow
// iceberg.GeneratePartitionFieldName; partition field ids start at 1000 as
// Iceberg assigns them. Every error wraps ErrInvalidPartition.
func BuildPartitionSpec(fields []PartitionField, sc *iceberg.Schema) (iceberg.PartitionSpec, error) {
	opts := make([]iceberg.PartitionOption, 0, len(fields))
	for i, f := range fields {
		src, tr, err := resolveField(f, sc)
		if err != nil {
			return iceberg.PartitionSpec{}, err
		}
		name, err := iceberg.GeneratePartitionFieldName(sc, iceberg.PartitionField{SourceIDs: []int{src.ID}, Transform: tr})
		if err != nil {
			return iceberg.PartitionSpec{}, invalidPartition("partition field %s: %v", f, err)
		}
		id := iceberg.PartitionDataIDStart + i
		opts = append(opts, iceberg.AddPartitionFieldByName(src.Name, name, tr, sc, &id))
	}
	spec, err := iceberg.NewPartitionSpecOpts(opts...)
	if err != nil {
		return iceberg.PartitionSpec{}, fmt.Errorf("%w: partitionBy %v: %w", ErrInvalidPartition, fields, err)
	}
	return spec, nil
}

// resolveField returns the column of sc and the transform f names.
func resolveField(f PartitionField, sc *iceberg.Schema) (iceberg.NestedField, iceberg.Transform, error) {
	src, ok := topLevelField(sc, f.SourceColumn)
	if !ok {
		return src, nil, invalidPartition("partition field %s: source column %q is not in the table schema", f, f.SourceColumn)
	}
	tr, err := parseTransform(f.Transform)
	if err != nil {
		return src, nil, invalidPartition("partition field %s: %v", f, err)
	}
	// iceberg-go rejects a variant source itself (NewPartitionSpecOpts);
	// its error is the one surfaced.
	_, isVariant := src.Type.(iceberg.VariantType)
	if !isVariant && !tr.CanTransform(src.Type) {
		return src, nil, invalidPartition("partition field %s: transform %s cannot be applied to column %q of type %s", f, tr, src.Name, src.Type)
	}
	return src, tr, nil
}

// parseTransform parses a configured transform string; an unknown transform
// (which iceberg.ParseTransform returns without an error, e.g. "days" or
// "bucket[-1]") is an error.
func parseTransform(s string) (iceberg.Transform, error) {
	tr, err := iceberg.ParseTransform(s)
	if err != nil {
		return nil, err
	}
	if _, ok := tr.(iceberg.UnknownTransform); ok {
		return nil, fmt.Errorf("unknown transform %q (want identity, year, month, day, hour, bucket[N], truncate[W] or void)", s)
	}
	return tr, nil
}

// CheckWriteSpec checks that the gateway can write t partitioned by its
// current spec: no unknown transform, every source column in the table schema,
// and, for a v3 table, an effective commit.retry.num-retries of 0 (partitioned
// v3 commits assign explicit first_row_ids, which iceberg-go's internal retry
// does not re-base). Errors wrap ErrInvalidPartition.
func CheckWriteSpec(t *icebergtable.Table) error {
	spec := t.Spec()
	if spec.NumFields() == 0 {
		return nil
	}
	if v := t.Metadata().Version(); v >= 3 {
		if n := t.Properties().GetUInt64(icebergtable.CommitNumRetriesKey, icebergtable.CommitNumRetriesDefault); n > 0 {
			return invalidPartition("partitioned format-version %d table has %s=%d; the gateway needs it 0 or unset", v, icebergtable.CommitNumRetriesKey, n)
		}
	}
	sc := t.Schema()
	for _, f := range spec.Fields() {
		if _, ok := f.Transform.(iceberg.UnknownTransform); ok {
			return invalidPartition("partition field %s uses unknown transform %s", f.Name, f.Transform)
		}
		if _, isVoid := f.Transform.(iceberg.VoidTransform); isVoid {
			continue
		}
		name, ok := sc.FindColumnName(f.SourceID())
		if !ok {
			return invalidPartition("partition field %s: source field id %d is not in the table schema", f.Name, f.SourceID())
		}
		if _, top := topLevelField(sc, name); !top {
			return invalidPartition("partition field %s: source column %q is a nested field; only top-level columns can be written", f.Name, name)
		}
	}
	return nil
}

// topLevelField returns the top-level column of sc named name; a nested
// field ("a.b") is not one.
func topLevelField(sc *iceberg.Schema, name string) (iceberg.NestedField, bool) {
	for _, f := range sc.Fields() {
		if f.Name == name {
			return f, true
		}
	}
	return iceberg.NestedField{}, false
}

// SpecDiffers compares a table's partition spec with the configured fields, by
// source column id (names are those of sc, the table's current schema) and
// transform, in order. It returns a message naming both, or "" when they match.
func SpecDiffers(spec iceberg.PartitionSpec, sc *iceberg.Schema, fields []PartitionField) (string, error) {
	declared, want := make([]iceberg.PartitionField, len(fields)), make([]string, len(fields))
	for i, f := range fields {
		src, tr, err := resolveField(f, sc)
		if err != nil {
			return "", err
		}
		declared[i] = iceberg.PartitionField{SourceIDs: []int{src.ID}, Transform: tr}
		want[i] = f.String()
	}
	if icebergjob.SameSpec(iceberg.NewPartitionSpec(declared...), spec) {
		return "", nil
	}
	have := make([]string, 0, spec.NumFields())
	for _, f := range spec.Fields() {
		col, _ := sc.FindColumnName(f.SourceID())
		have = append(have, f.Transform.String()+"("+col+")")
	}
	return fmt.Sprintf("partitionBy [%s] differs from the existing table's partition spec [%s]",
		strings.Join(want, ", "), strings.Join(have, ", ")), nil
}
