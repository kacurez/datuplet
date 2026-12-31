package icebergjob

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"

	"github.com/apache/arrow-go/v18/parquet/schema"
	"github.com/apache/iceberg-go"
	icebergtable "github.com/apache/iceberg-go/table"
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
// of a partitioned spec apply only to files of the same spec and partition.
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
			return false, fmt.Errorf("table has files under an older partition spec (spec id %d, current %d), whose rows an upsert cannot replace; run a replace first", m.PartitionSpecID(), spec.ID())
		}
		hasData = true
	}
	return hasData, nil
}

// PendingEqualityDeletes returns how many records the live equality delete files
// of tbl have: what every reader has to load until compaction removes them.
func PendingEqualityDeletes(ctx context.Context, tbl *icebergtable.Table) (int64, error) {
	snap := tbl.CurrentSnapshot()
	if snap == nil {
		return 0, nil
	}
	if snap.Summary != nil {
		if n, err := strconv.ParseInt(snap.Summary.Properties["total-equality-deletes"], 10, 64); err == nil {
			return n, nil
		}
	}
	_, deletes, err := currentSnapshotFiles(ctx, tbl)
	if err != nil {
		return 0, err
	}
	var n int64
	for _, f := range deletes {
		if f.ContentType() == iceberg.EntryContentEqDeletes {
			n += f.Count()
		}
	}
	return n, nil
}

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
