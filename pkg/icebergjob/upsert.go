package icebergjob

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync/atomic"

	"github.com/apache/arrow-go/v18/parquet/schema"
	"github.com/apache/iceberg-go"
	icebergtable "github.com/apache/iceberg-go/table"
	"golang.org/x/sync/errgroup"
)

// split returns the data files and the equality delete files of files, which are
// parallel to p's lists, and the builders of the data files.
func (p *PartitionedFiles) split(files []iceberg.DataFile, builders []*iceberg.DataFileBuilder) (data []iceberg.DataFile, dataBuilders []*iceberg.DataFileBuilder, deletes []iceberg.DataFile) {
	if p.EqualityIDs == nil {
		return files, builders, nil
	}
	for i, f := range files {
		if p.EqualityIDs[i] != nil {
			deletes = append(deletes, f)
			continue
		}
		data, dataBuilders = append(data, f), append(dataBuilders, builders[i])
	}
	return data, dataBuilders, deletes
}

// checkUpsertFiles checks that p has the data files and the equality delete
// files of an UPSERT.
func (p *PartitionedFiles) checkUpsertFiles(files int) error {
	if p == nil || len(p.EqualityIDs) != files {
		return errors.New("an upsert needs to know its equality delete files")
	}
	isData := func(ids []int) bool { return ids == nil }
	if !slices.ContainsFunc(p.EqualityIDs, isData) || !slices.ContainsFunc(p.EqualityIDs, func(ids []int) bool { return ids != nil }) {
		return errors.New("an upsert needs data files and equality delete files")
	}
	return nil
}

// stageUpsert adds data and deletes as one row delta: the rows of data, and the
// removal of the rows with the same keys that the table had before. The deletes
// get the sequence number of the new snapshot, so they also remove rows that a
// concurrent commit added since the run began. A table without rows gets only
// data: deletes would remove nothing, and count as pending.
func stageUpsert(ctx context.Context, tbl *icebergtable.Table, txn *icebergtable.Transaction, data, deletes []iceberg.DataFile, props iceberg.Properties) error {
	hasData, err := CheckUpsert(ctx, tbl)
	if err != nil {
		return err
	}
	if !hasData {
		return txn.AddDataFiles(ctx, data, props)
	}
	return txn.NewRowDelta(props).AddRows(data...).AddDeletes(deletes...).Commit(ctx)
}

// CheckUpsert reports whether tbl has data files that an upsert may have to
// delete rows of. It fails when equality deletes cannot reach some of them: those
// of a partitioned spec apply only to files of the same spec and partition. That
// error is IsNotApplicable.
func CheckUpsert(ctx context.Context, tbl *icebergtable.Table) (hasData bool, err error) {
	snap := tbl.CurrentSnapshot()
	if snap == nil {
		return false, nil
	}
	fs, err := tbl.FS(ctx)
	if err != nil {
		return false, fmt.Errorf("open table FS: %w", err)
	}
	manifests, err := snap.Manifests(fs)
	if err != nil {
		return false, fmt.Errorf("read manifest list: %w", err)
	}
	spec := tbl.Spec()
	for _, m := range manifests {
		if m.ManifestContent() != iceberg.ManifestContentData || !m.HasAddedFiles() && !m.HasExistingFiles() {
			continue
		}
		if int(m.PartitionSpecID()) != spec.ID() && !spec.IsUnpartitioned() {
			return false, notApplicable("table has files under an older partition spec (spec id %d, current %d), whose rows an upsert cannot replace; run a replace first", m.PartitionSpecID(), spec.ID())
		}
		hasData = true
	}
	return hasData, nil
}

// PendingEqualityDeletes returns how many records the live equality delete files
// of tbl have: what every reader has to load until compaction removes them. It
// reads the delete manifests. The total in the snapshot summary can be too small:
// iceberg-go counts from zero when the parent snapshot has none.
func PendingEqualityDeletes(ctx context.Context, tbl *icebergtable.Table) (int64, error) {
	snap := tbl.CurrentSnapshot()
	if snap == nil {
		return 0, nil
	}
	fs, err := tbl.FS(ctx)
	if err != nil {
		return 0, fmt.Errorf("open table FS: %w", err)
	}
	manifests, err := snap.Manifests(fs)
	if err != nil {
		return 0, fmt.Errorf("read manifest list: %w", err)
	}
	var total atomic.Int64
	g, ctx := errgroup.WithContext(ctx)
	g.SetLimit(deleteManifestReaders)
	for _, m := range manifests {
		if m.ManifestContent() != iceberg.ManifestContentDeletes {
			continue
		}
		g.Go(func() error {
			if err := ctx.Err(); err != nil {
				return err
			}
			entries, err := m.FetchEntries(fs, true)
			if err != nil {
				return fmt.Errorf("read delete manifest: %w", err)
			}
			for _, e := range entries {
				if f := e.DataFile(); f.ContentType() == iceberg.EntryContentEqDeletes {
					total.Add(f.Count())
				}
			}
			return nil
		})
	}
	if err := g.Wait(); err != nil {
		return 0, err
	}
	return total.Load(), nil
}

const deleteManifestReaders = 8 // at a time

// keySchema returns the columns ids of sc, which is what an equality delete file
// has.
func keySchema(sc *iceberg.Schema, ids []int) (*iceberg.Schema, error) {
	var fields []iceberg.NestedField
	for _, id := range ids {
		i := slices.IndexFunc(sc.Fields(), func(f iceberg.NestedField) bool { return f.ID == id })
		if i < 0 {
			return nil, notApplicable("the table has no column with the id %d of a key", id)
		}
		fields = append(fields, sc.Field(i))
	}
	return iceberg.NewSchema(sc.ID, fields...), nil
}

// checkFieldIDs fails unless the Parquet columns of an equality delete file
// carry the field ids want: some readers take a delete file without them for one
// that deletes nothing.
func checkFieldIDs(sc *schema.Schema, want []int) error {
	root := sc.Root()
	got := make([]int, root.NumFields())
	for i := range got {
		got[i] = int(root.Field(i).FieldID())
	}
	if !slices.Equal(got, want) {
		return notApplicable("its columns have the field ids %v, the key has %v", got, want)
	}
	return nil
}
