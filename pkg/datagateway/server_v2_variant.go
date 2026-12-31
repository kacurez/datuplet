package datagateway

import (
	"errors"
	"fmt"
	"sort"
	"strings"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/extensions"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/iceberg-go"

	"github.com/datuplet/datuplet/pkg/datagateway/format"
	"github.com/datuplet/datuplet/pkg/datagateway/schema"
	"github.com/datuplet/datuplet/pkg/pipeline/iospec"
)

// ErrInvalidVariant marks a variant column the gateway cannot write: a
// declaration conflicting with the table's column type, or a variant column
// bound for a table below format v3. The server returns it as gRPC
// InvalidArgument (HTTP 400), before anything is uploaded (spec C2, C4).
var ErrInvalidVariant = errors.New("invalid variant column")

func invalidVariant(format string, args ...any) error {
	return fmt.Errorf("%w: "+format, append([]any{ErrInvalidVariant}, args...)...)
}

// configuredVariantColumns returns the columns of an output entry declared
// with type variant (spec C3c).
func configuredVariantColumns(out *iospec.Output) map[string]bool {
	cols := map[string]bool{}
	for _, c := range out.Columns {
		if c.Type == "variant" {
			cols[c.Name] = true
		}
	}
	return cols
}

// tableColumn returns the top-level column of sc named name.
func tableColumn(sc *iceberg.Schema, name string) (iceberg.NestedField, bool) {
	if sc == nil {
		return iceberg.NestedField{}, false
	}
	for _, f := range sc.Fields() {
		if f.Name == name {
			return f, true
		}
	}
	return iceberg.NestedField{}, false
}

func isIcebergVariant(t iceberg.Type) bool {
	_, ok := t.(iceberg.VariantType)
	return ok
}

// addTableVariantColumns adds sc's top-level variant columns to cols.
func addTableVariantColumns(cols map[string]bool, sc *iceberg.Schema) {
	if sc == nil {
		return
	}
	for _, f := range sc.Fields() {
		if isIcebergVariant(f.Type) {
			cols[f.Name] = true
		}
	}
}

// checkVariantTarget checks variant columns names against the resolved
// table: a column the table already has must be variant there (the table
// wins; a conflicting declaration is an error), and a variant column needs a
// format v3 table (formatVersion 0 = unknown, not checked).
func checkVariantTarget(names []string, table *iceberg.Schema, formatVersion int) error {
	for _, n := range names {
		if f, ok := tableColumn(table, n); ok && !isIcebergVariant(f.Type) {
			return invalidVariant("column %q is declared variant but the existing table has it as %s", n, f.Type)
		}
	}
	if len(names) > 0 && formatVersion > 0 && formatVersion < 3 {
		return invalidVariant("variant column(s) %s need an Iceberg format v3 table; the existing table is format v%d", strings.Join(names, ", "), formatVersion)
	}
	return nil
}

// variantDestination returns the destination schema of the input schema
// out (spec C4): a column is variant when out has it as variant
// (C3a), it is in declared (C3c) or the table has it as variant (C3b). Every
// other column keeps its input type. Variant columns use the canonical
// layout.
func variantDestination(out *schema.Schema, declared map[string]bool, table *iceberg.Schema, formatVersion int) (*schema.Schema, error) {
	var names []string
	fields := out.ArrowSchema().Fields()
	changed := false
	for i, f := range fields {
		col := out.Column(i)
		tf, inTable := tableColumn(table, col.Name)
		if !(col.Type == schema.TypeVariant || declared[col.Name] || (inTable && isIcebergVariant(tf.Type))) {
			continue
		}
		names = append(names, col.Name)
		if !format.IsCanonicalVariant(f.Type) {
			fields[i].Type = extensions.NewDefaultVariantType()
			changed = true
		}
	}
	if err := checkVariantTarget(names, table, formatVersion); err != nil {
		return nil, err
	}
	if !changed {
		return out, nil
	}
	md := out.ArrowSchema().Metadata()
	return schema.NewSchemaFromArrow(arrow.NewSchema(fields, &md))
}

// checkUndeclaredVariant fails a first chunk whose destination has a
// variant column this writer neither declared nor parsed as variant (the
// table was created concurrently after OpenWriter): its values were parsed
// without the variant hint (a JSON string "42" would turn into the number
// 42), so the chunk is rejected rather than reinterpreted. Table variant
// columns known at OpenWriter are in ws.variantCols and pass.
func checkUndeclaredVariant(ws *writerState, out, dest *schema.Schema) error {
	for i := 0; i < out.NumColumns(); i++ {
		col := out.Column(i)
		if dest.Column(i).Type == schema.TypeVariant && col.Type != schema.TypeVariant && !ws.variantCols[col.Name] {
			return invalidVariant("column %q: table %s.%s has it as variant (created concurrently) but this writer did not declare it variant; declare it in the output columns or the component schema", col.Name, ws.bucket, ws.table)
		}
	}
	return nil
}

// isTextFormat reports whether f's adapter builds records from a gateway
// schema (CSV, JSON, JSONL), so a variant column can be parsed as variant.
func isTextFormat(f format.DataFormat) bool {
	return f == format.FormatCSV || f == format.FormatJSON || f == format.FormatJSONL
}

// destinationSchema applies variantDestination, then temporalDestination.
func destinationSchema(in *schema.Schema, variantCols map[string]bool, temporalCols map[string]schema.DataType, table *iceberg.Schema, formatVersion int) (*schema.Schema, error) {
	dest, err := variantDestination(in, variantCols, table, formatVersion)
	if err != nil {
		return nil, err
	}
	return temporalDestination(dest, temporalCols, table)
}

// overlayColumns returns s with the columns in variantCols typed variant and
// those in temporalCols typed string, so that their text reaches
// normalizeRecord unconverted. changed is false (and s returned) when s
// already has them so.
func overlayColumns(s *schema.Schema, variantCols map[string]bool, temporalCols map[string]schema.DataType) (*schema.Schema, bool, error) {
	if len(variantCols) == 0 && len(temporalCols) == 0 {
		return s, false, nil
	}
	defs := s.Columns()
	changed := false
	for i := range defs {
		want := defs[i].Type
		if _, ok := temporalCols[defs[i].Name]; ok {
			want = schema.TypeString
		}
		if variantCols[defs[i].Name] {
			want = schema.TypeVariant
		}
		if want != defs[i].Type {
			defs[i].Type = want
			changed = true
		}
	}
	if !changed {
		return s, false, nil
	}
	over, err := schema.NewSchema(defs)
	if err != nil {
		return nil, false, err
	}
	return over, true, nil
}

// sortedNames returns the keys of cols in order.
func sortedNames(cols map[string]bool) []string {
	names := make([]string, 0, len(cols))
	for n := range cols {
		names = append(names, n)
	}
	sort.Strings(names)
	return names
}

// normalizedSchema is the schema normalizeRecord turns a record of schema
// in into for dest. A date or timestamp destination column takes any input
// convertibleToTemporal accepts. A variant destination column whose input cannot be
// converted is an error; any other mismatch is left to acceptRecordTypes.
func normalizedSchema(in, dest *arrow.Schema) (*arrow.Schema, error) {
	if in.NumFields() != dest.NumFields() {
		return in, nil
	}
	fields := in.Fields()
	changed := false
	for i, f := range fields {
		dt := dest.Field(i).Type
		if (dt.ID() == arrow.TIMESTAMP || dt.ID() == arrow.DATE32) && !arrow.TypeEqual(f.Type, dt) && convertibleToTemporal(f.Type, dt) {
			fields[i].Type = dt
			changed = true
			continue
		}
		if !format.IsCanonicalVariant(dt) || format.IsCanonicalVariant(f.Type) {
			continue
		}
		if !format.CanConvertToVariant(f.Type) {
			return nil, fmt.Errorf("column %q: cannot write %s into a variant column", f.Name, f.Type)
		}
		fields[i].Type = dt
		changed = true
	}
	if !changed {
		return in, nil
	}
	md := in.Metadata()
	return arrow.NewSchema(fields, &md), nil
}

// normalizeRecord converts rec's variant destination columns to the
// canonical variant layout (spec C4): other variant layouts are rebuilt and
// text is parsed as JSON text. Date and timestamp destination columns are
// converted by toTemporal. Other columns are left as they are. The caller
// releases the result.
func normalizeRecord(rec arrow.RecordBatch, dest *arrow.Schema, mem memory.Allocator) (arrow.RecordBatch, error) {
	sch, err := normalizedSchema(rec.Schema(), dest)
	if err != nil {
		return nil, err
	}
	if sch == rec.Schema() {
		rec.Retain()
		return rec, nil
	}
	cols := make([]arrow.Array, rec.NumCols())
	defer func() {
		for _, c := range cols {
			if c != nil {
				c.Release()
			}
		}
	}()
	for i := range cols {
		if arrow.TypeEqual(sch.Field(i).Type, rec.Column(i).DataType()) {
			cols[i] = rec.Column(i)
			cols[i].Retain()
			continue
		}
		if format.IsCanonicalVariant(sch.Field(i).Type) {
			cols[i], err = format.ToCanonicalVariant(rec.Column(i), mem)
		} else {
			cols[i], err = toTemporal(rec.Column(i), sch.Field(i).Type, mem)
		}
		if err != nil {
			return nil, fmt.Errorf("column %q: %w", sch.Field(i).Name, err)
		}
	}
	return array.NewRecordBatch(sch, cols, rec.NumRows()), nil
}
