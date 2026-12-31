package goplane

import (
	"context"
	"fmt"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"

	"github.com/datuplet/datuplet/pkg/icebergjob"
)

// rawEligible reports whether task may be served as the data file's bytes
// (spec, Read path 2): a whole-file Parquet task without delete files whose
// footer schema equals the table's current schema in names, Arrow types and
// field identity. A read with a window also needs every row of the file to be
// in it. The footer is read through IO built from current
// credentials.
func (r *reader) rawEligible(ctx context.Context, task table.FileScanTask) (bool, error) {
	if !wholeFileTask(task) || hasDeletes(task) || task.File.FileFormat() != iceberg.ParquetFile {
		return false, nil
	}
	if r.window != nil && !r.window.coversFile(task) {
		return false, nil
	}
	fileSchema, err := r.footerSchema(ctx, task.File.FilePath())
	if err != nil {
		return false, err
	}
	return fileMatchesTable(fileSchema, r.schema, r.tableSchema, r.nameMapping), nil
}

func wholeFileTask(t table.FileScanTask) bool {
	return t.Start == 0 && t.Length == t.File.FileSizeBytes()
}

func hasDeletes(t table.FileScanTask) bool {
	return len(t.DeleteFiles) > 0 || len(t.EqualityDeleteFiles) > 0 || len(t.DeletionVectorFiles) > 0
}

// footerSchema reads a Parquet footer and converts it with pqarrow (field
// ids, when the file carries them, become PARQUET:field_id metadata).
func (r *reader) footerSchema(ctx context.Context, path string) (*arrow.Schema, error) {
	fsys, err := r.openIO(ctx, path)
	if err != nil {
		return nil, err
	}
	sch, err := icebergjob.ParquetSchema(fsys, path)
	if err != nil {
		return nil, fmt.Errorf("goplane: %w", err)
	}
	return sch, nil
}

// fileMatchesTable is the schema part of raw eligibility: the file's Arrow
// fields equal the table's in order (names and Arrow types; nullability and
// metadata ignored), and every file column resolves to the same Iceberg
// field id as the table column — through the file's field ids when it has
// them, else through the table's name mapping, which must be complete and
// unambiguous.
func fileMatchesTable(fileSchema, tableArrow *arrow.Schema, tableSchema *iceberg.Schema, nm iceberg.NameMapping) bool {
	if !sameNamesAndTypes(fileSchema, tableArrow) {
		return false
	}
	opts := table.ArrowToIcebergOptions{}
	if !icebergjob.AllFieldIDs(fileSchema.Fields()) {
		if nm == nil || !mappingUsable(nm) {
			return false
		}
		opts.NameMapping = nm
	}
	resolved, ok := icebergjob.ResolveFieldIDs(fileSchema, opts)
	return ok && sameFieldIDs(resolved.Fields(), tableSchema.Fields())
}

func sameNamesAndTypes(a, b *arrow.Schema) bool {
	if a.NumFields() != b.NumFields() {
		return false
	}
	for i := range a.NumFields() {
		fa, fb := a.Field(i), b.Field(i)
		if fa.Name != fb.Name || !arrow.TypeEqual(fa.Type, fb.Type) {
			return false
		}
	}
	return true
}

// mappingUsable rejects a name mapping with an entry without a field id or
// a name mapped twice on one level (ambiguous).
func mappingUsable(fields []iceberg.MappedField) bool {
	seen := map[string]bool{}
	for _, f := range fields {
		if f.FieldID == nil {
			return false
		}
		for _, n := range f.Names {
			if seen[n] {
				return false
			}
			seen[n] = true
		}
		if !mappingUsable(f.Fields) {
			return false
		}
	}
	return true
}

func sameFieldIDs(a, b []iceberg.NestedField) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].ID != b[i].ID || !sameNestedIDs(a[i].Type, b[i].Type) {
			return false
		}
	}
	return true
}

func sameNestedIDs(a, b iceberg.Type) bool {
	switch at := a.(type) {
	case *iceberg.StructType:
		bt, ok := b.(*iceberg.StructType)
		return ok && sameFieldIDs(at.FieldList, bt.FieldList)
	case *iceberg.ListType:
		bt, ok := b.(*iceberg.ListType)
		return ok && at.ElementID == bt.ElementID && sameNestedIDs(at.Element, bt.Element)
	case *iceberg.MapType:
		bt, ok := b.(*iceberg.MapType)
		return ok && at.KeyID == bt.KeyID && at.ValueID == bt.ValueID &&
			sameNestedIDs(at.KeyType, bt.KeyType) && sameNestedIDs(at.ValueType, bt.ValueType)
	}
	switch b.(type) {
	case *iceberg.StructType, *iceberg.ListType, *iceberg.MapType:
		return false
	}
	return true
}

// checkEqualityKeys fails a task whose equality deletes cannot be matched with
// its rows: the stored forms of the key values are compared, so a file with ints, from before the column became a long or written by an append of ints,
// would keep the rows that a delete of longs replaced.
func (r *reader) checkEqualityKeys(ctx context.Context, task table.FileScanTask) error {
	for _, d := range task.EqualityDeleteFiles {
		ids := d.EqualityFieldIDs()
		for _, path := range []string{task.File.FilePath(), d.FilePath()} {
			checked := fmt.Sprint(path, ids)
			if _, ok := r.keyFiles.Load(checked); ok {
				continue
			}
			if err := r.checkKeyTypes(ctx, path, ids); err != nil {
				return err
			}
			r.keyFiles.Store(checked, nil)
		}
	}
	return nil
}

func (r *reader) checkKeyTypes(ctx context.Context, path string, ids []int) error {
	fileSchema, err := r.footerSchema(ctx, path)
	if err != nil {
		return err
	}
	if err := icebergjob.CheckKeyTypes(fileSchema, ids, r.tableSchema, r.nameMapping); err != nil {
		return fmt.Errorf("goplane: read %s: %w", path, err)
	}
	return nil
}
