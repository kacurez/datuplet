package icebergjob

import (
	"context"
	"fmt"
	"slices"
	"strconv"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/apache/iceberg-go"
	iceio "github.com/apache/iceberg-go/io"
	icebergtable "github.com/apache/iceberg-go/table"
)

// deadDeletes returns the delete files of tbl's current snapshot, of any kind,
// that no data file needs once those of removed are gone. A file needs a delete
// that iceberg-go's scan plan gives it, as every reader here does: a position
// delete stays while a file that its path bounds can name does, and one of a file
// with a deletion vector, which has all its positions, is not needed for that
// file. Data files that a later commit adds have higher sequence numbers and need
// none of them.
func deadDeletes(ctx context.Context, tbl *icebergtable.Table, removed map[string]bool) ([]iceberg.DataFile, error) {
	deletes, err := removableDeletes(ctx, tbl)
	if err != nil {
		return nil, err
	}
	if len(deletes) == 0 {
		return nil, nil
	}
	tasks, err := tbl.Scan().PlanFiles(ctx)
	if err != nil {
		return nil, fmt.Errorf("plan files: %w", err)
	}
	needed := map[deleteID]bool{}
	for _, t := range tasks {
		if removed[t.File.FilePath()] {
			continue
		}
		for _, files := range [][]iceberg.DataFile{t.EqualityDeleteFiles, t.DeleteFiles, t.DeletionVectorFiles} {
			for _, d := range files {
				needed[deleteIDOf(d)] = true
			}
		}
	}
	return slices.DeleteFunc(deletes, func(df iceberg.DataFile) bool { return needed[deleteIDOf(df)] }), nil
}

// deleteID tells the delete files of a snapshot apart: by path, and deletion
// vectors, of which one Puffin file can have several, also by their data file.
type deleteID struct {
	path, dataFile string
}

func deleteIDOf(df iceberg.DataFile) deleteID {
	id := deleteID{path: df.FilePath()}
	if ref := df.ReferencedDataFile(); ref != nil && icebergtable.IsDeletionVector(df) {
		id.dataFile = *ref
	}
	return id
}

// removableDeletes returns the live delete files of tbl's current snapshot,
// without those that iceberg-go fails a commit for if it removes them: position
// deletes and deletion vectors of a manifest that has an entry without a data
// sequence number, which it can neither remove nor write to a new manifest, and
// vectors that name no data file. It reads only the delete manifests.
func removableDeletes(ctx context.Context, tbl *icebergtable.Table) ([]iceberg.DataFile, error) {
	snap := tbl.CurrentSnapshot()
	if snap == nil {
		return nil, nil
	}
	fs, err := tbl.FS(ctx)
	if err != nil {
		return nil, fmt.Errorf("open table FS: %w", err)
	}
	manifests, err := snap.Manifests(fs)
	if err != nil {
		return nil, fmt.Errorf("read manifest list: %w", err)
	}
	var out []iceberg.DataFile
	for _, m := range manifests {
		if m.ManifestContent() != iceberg.ManifestContentDeletes {
			continue
		}
		entries, err := m.FetchEntries(fs, true)
		if err != nil {
			return nil, fmt.Errorf("read delete manifest: %w", err)
		}
		unsequenced := slices.ContainsFunc(entries, func(e iceberg.ManifestEntry) bool { return e.SequenceNum() < 0 })
		for _, e := range entries {
			df := e.DataFile()
			if df.ContentType() == iceberg.EntryContentPosDeletes && unsequenced || icebergtable.IsDeletionVector(df) && df.ReferencedDataFile() == nil {
				continue
			}
			out = append(out, df)
		}
	}
	return out, nil
}

func filePaths(files []iceberg.DataFile) map[string]bool {
	paths := make(map[string]bool, len(files))
	for _, f := range files {
		paths[f.FilePath()] = true
	}
	return paths
}

// ParquetSchema returns the Arrow schema of the Parquet file at path.
func ParquetSchema(fsys iceio.IO, path string) (*arrow.Schema, error) {
	f, err := fsys.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open %s: %w", path, err)
	}
	pr, err := file.NewParquetReader(f)
	if err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("footer of %s: %w", path, err)
	}
	defer pr.Close() // closes f
	md := pr.MetaData()
	sch, err := pqarrow.FromParquet(md.Schema, &pqarrow.ArrowReadProperties{}, md.KeyValueMetadata())
	if err != nil {
		return nil, fmt.Errorf("arrow schema of %s: %w", path, err)
	}
	return sch, nil
}

// CheckKeyTypes fails for a file, of data or of equality deletes by the columns
// ids, whose key columns have another type than the table's. Deletes are matched
// by the stored forms of the values, so the rows that a delete of longs replaced
// would be kept in a file with ints. mapping is as in ResolveFile.
func CheckKeyTypes(fileSchema *arrow.Schema, ids []int, sc *iceberg.Schema, mapping iceberg.NameMapping) error {
	resolved, ok := ResolveFile(fileSchema, sc, mapping)
	if !ok {
		return notApplicable("its columns cannot be matched with the table's, and the table has equality deletes")
	}
	want, err := icebergtable.SchemaToArrowSchema(sc, nil, false, false)
	if err != nil {
		return err
	}
	for i, f := range resolved.Fields() {
		if !slices.Contains(ids, f.ID) {
			continue
		}
		at := slices.IndexFunc(sc.Fields(), func(c iceberg.NestedField) bool { return c.ID == f.ID })
		if at < 0 || !sameStoredValues(fileSchema.Field(i).Type, want.Field(at).Type) {
			return notApplicable("its key column %q has type %s, not that of the table: rows that an upsert replaced could not be told from current ones; load the table again with write.mode replace",
				f.Name, fileSchema.Field(i).Type)
		}
	}
	return nil
}

// ResolveFile converts the schema of a file of a table with the schema sc to
// Iceberg: by its field ids, or without them by mapping, the table's, or without
// one by the names of sc. ok is false if a column cannot be resolved.
func ResolveFile(fileSchema *arrow.Schema, sc *iceberg.Schema, mapping iceberg.NameMapping) (resolved *iceberg.Schema, ok bool) {
	opts := icebergtable.ArrowToIcebergOptions{}
	if !AllFieldIDs(fileSchema.Fields()) {
		if opts.NameMapping = mapping; mapping == nil {
			opts.NameMapping = sc.NameMapping()
		}
	}
	return ResolveFieldIDs(fileSchema, opts)
}

// sameStoredValues reports whether equal values of the types are stored alike.
func sameStoredValues(a, b arrow.DataType) bool {
	if ta, ok := a.(*arrow.TimestampType); ok {
		tb, ok := b.(*arrow.TimestampType)
		return ok && ta.Unit == tb.Unit
	}
	return arrow.TypeEqual(a, b)
}

// AllFieldIDs reports whether every field, nested ones included, carries a
// positive Parquet field id — the condition under which iceberg-go's reader
// uses the file's ids instead of the name mapping (pqarrow reports a missing
// id as -1).
func AllFieldIDs(fields []arrow.Field) bool {
	for _, f := range fields {
		if !hasFieldID(f) {
			return false
		}
		switch t := f.Type.(type) {
		case *arrow.StructType:
			if !AllFieldIDs(t.Fields()) {
				return false
			}
		case *arrow.MapType:
			if !AllFieldIDs([]arrow.Field{t.KeyField(), t.ItemField()}) {
				return false
			}
		case arrow.ListLikeType:
			if !AllFieldIDs([]arrow.Field{t.ElemField()}) {
				return false
			}
		}
	}
	return true
}

func hasFieldID(f arrow.Field) bool {
	v, ok := f.Metadata.GetValue("PARQUET:field_id")
	if !ok {
		return false
	}
	id, err := strconv.Atoi(v)
	return err == nil && id > 0
}

// ResolveFieldIDs converts the file schema to Iceberg the way iceberg-go's reader
// does; any failure (a column missing from the mapping, a partial set of
// field ids) means "not raw".
func ResolveFieldIDs(s *arrow.Schema, opts icebergtable.ArrowToIcebergOptions) (out *iceberg.Schema, ok bool) {
	defer func() {
		if recover() != nil {
			out, ok = nil, false
		}
	}()
	sc, err := icebergtable.ArrowSchemaToIcebergWithOptions(s, opts)
	return sc, err == nil && sc != nil
}
