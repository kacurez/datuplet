package icebergjob

import (
	"context"
	"fmt"

	"github.com/apache/iceberg-go"
	icebergtable "github.com/apache/iceberg-go/table"
)

// Rewriter rewrites the data files of a table for an UPSERT by copy-on-write.
type Rewriter interface {
	// Rewrite returns the live data files of tbl that have a row with a key of
	// keys, each with the files that have its other rows. keys are Parquet files
	// like equality delete files, one per partition of tbl's current spec. Every
	// attempt of a commit calls it with the table as it is then; it can return
	// files it wrote for an earlier one.
	Rewrite(ctx context.Context, tbl *icebergtable.Table, keys []iceberg.DataFile) ([]Rewritten, error)
}

// Rewritten is a data file that others replace.
type Rewritten struct {
	Source iceberg.DataFile
	// Files have the rows that stay, under the current spec, schema and sort order
	// of the table; none if no row stays.
	Files []SurvivorFile
	// Lineage is set if Files have the row lineage columns of a v3 table.
	Lineage bool
}

// SurvivorFile is one Parquet file with rows of a Rewritten.
type SurvivorFile struct {
	Path        string
	Partition   map[int]any // as PartitionedFiles.Tuples
	SortOrderID int
}

// WithRewriter makes an UPSERT replace the rows with its keys by rewriting the
// files they are in. The equality delete files among its paths are then only read
// for the keys, and are not committed.
func WithRewriter(r Rewriter) CommitOption {
	return func(c *commitConditions) { c.rewriter = r }
}

// PartitionKey returns a string that two tuples of spec share only if they are
// the same partition, whether they were computed or read from a manifest.
func PartitionKey(spec iceberg.PartitionSpec, tuple map[int]any) (string, error) {
	return partitionKey(spec, tuple)
}

// copyOnWrite stages an UPSERT by copy-on-write. It keeps what it built of the
// survivors' files for the next attempt.
type copyOnWrite struct {
	rewriter Rewriter
	files    map[string]iceberg.DataFile // by path
	builders map[string]*iceberg.DataFileBuilder
}

// stage plans the rewrite on tbl, which is as the attempt loaded it, and adds it
// to txn: one overwrite that removes the files with a key of keys, and adds rows
// and the survivors. Without such a file it is an append. The catalog refuses the
// commit if the table has another snapshot by then.
//
// All added files get the sequence number of the new snapshot, as those of a
// compaction do. The deletes that apply to a source are applied in the rewrite
// and are older than that, so none is applied twice.
func (c *copyOnWrite) stage(ctx context.Context, tbl *icebergtable.Table, txn *icebergtable.Transaction, rows []iceberg.DataFile, builders []*iceberg.DataFileBuilder, keys []iceberg.DataFile, props iceberg.Properties) error {
	rewritten, err := c.rewriter.Rewrite(ctx, tbl, keys)
	if err != nil {
		return fmt.Errorf("rewrite the files with replaced rows: %w", err)
	}
	if len(rewritten) == 0 {
		return txn.AddDataFiles(ctx, rows, props)
	}
	if err := c.build(ctx, tbl, rewritten); err != nil {
		return err
	}
	added, addedBuilders := append([]iceberg.DataFile(nil), rows...), append([]*iceberg.DataFileBuilder(nil), builders...)
	removed := make([]iceberg.DataFile, len(rewritten))
	for i, r := range rewritten {
		removed[i] = r.Source
		for _, f := range r.Files {
			added, addedBuilders = append(added, c.files[f.Path]), append(addedBuilders, c.builders[f.Path])
		}
	}
	if tbl.Metadata().Version() >= 3 {
		assignFirstRowIDs(addedBuilders, added, tbl.Metadata().NextRowID())
	}
	dead, err := deadEqualityDeletes(ctx, tbl, filePaths(removed))
	if err != nil {
		return fmt.Errorf("list equality deletes: %w", err)
	}
	return txn.ReplaceFiles(ctx, removed, added, dead, props)
}

// build makes the DataFiles of the survivors that no earlier attempt made.
func (c *copyOnWrite) build(ctx context.Context, tbl *icebergtable.Table, rewritten []Rewritten) error {
	for _, lineage := range []bool{false, true} {
		var paths []string
		var tuples []map[int]any
		var orderIDs []int
		for _, r := range rewritten {
			for _, f := range r.Files {
				if r.Lineage == lineage && c.files[f.Path] == nil {
					paths, tuples, orderIDs = append(paths, f.Path), append(tuples, f.Partition), append(orderIDs, f.SortOrderID)
				}
			}
		}
		if len(paths) == 0 {
			continue
		}
		sc := tbl.Schema()
		if lineage {
			sc = iceberg.SchemaWithRowLineage(sc)
		}
		files, builders, err := buildDataFiles(ctx, tbl, sc, tbl.Spec(), paths, tuples, orderIDs, nil)
		if err != nil {
			return fmt.Errorf("rewritten files: %w", err)
		}
		for i, path := range paths {
			c.files[path], c.builders[path] = files[i], builders[i]
		}
	}
	return nil
}
