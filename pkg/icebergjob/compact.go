package icebergjob

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"iter"
	"log/slog"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/catalog/rest"
	iceio "github.com/apache/iceberg-go/io"
	icebergtable "github.com/apache/iceberg-go/table"
	"github.com/apache/iceberg-go/table/compaction"

	"github.com/datuplet/datuplet/pkg/catalogwriter"
	"github.com/datuplet/datuplet/pkg/gatewaylimits"
)

const (
	commitKeyProp = "datuplet.commit-key"

	defaultCompactTargetFileSize = 128 << 20
	defaultCompactMaxInputFiles  = 2000
	compactArrowBatchSize        = 32768
	compactReloadTimeout         = 30 * time.Second

	// DefaultCompactDeletedKeyBytes has room for 16.8 million deletes of any key.
	DefaultCompactDeletedKeyBytes int64 = 1536 << 20
	// CompactDeletedKeyBytesEnv is the gateway's setting of
	// CompactOpts.DeletedKeyBytes.
	CompactDeletedKeyBytesEnv = gatewaylimits.CompactDeletedKeyBytesEnv
)

// CompactOpts tunes CompactTable. Zero values take the defaults: 128 MiB
// target, 5 input files per group, 2000 input files per run, 1536 MiB of deleted
// keys.
type CompactOpts struct {
	TargetFileSizeBytes int64
	MinInputFiles       uint
	MaxInputFiles       int
	DryRun              bool
	// DeletedKeyBytes is the memory that the equality deletes needed at one time
	// can take: those of one partition, and those of the whole table.
	DeletedKeyBytes int64
}

// CompactStatus is the outcome of a CompactTable call that returned no error.
type CompactStatus string

const (
	CompactCompacted        CompactStatus = "COMPACTED"
	CompactAlreadyCommitted CompactStatus = "ALREADY_COMMITTED"
	CompactNothingToDo      CompactStatus = "NOTHING_TO_DO"
	CompactSuperseded       CompactStatus = "SUPERSEDED"
	CompactDryRun           CompactStatus = "DRY_RUN"
)

// CompactResult reports one CompactTable call. Files* and Bytes* before/after
// count the table's live data files; in a dry run FilesAdded, FilesAfter and
// BytesAfter are the planner's estimates.
type CompactResult struct {
	Status CompactStatus
	// Reason says why the status is SUPERSEDED; empty for any other.
	Reason                                            string
	FilesBefore, FilesRemoved, FilesAdded, FilesAfter int
	FilesSkipped, FilesDeferred, Groups               int
	BytesBefore, BytesAfter                           int64
	DeletesRemoved                                    int // delete files of any kind
	SnapshotBefore, SnapshotAfter                     int64
	Duration                                          time.Duration
}

var (
	// ErrHistoryUnverifiable: the changes committed since planning could
	// not be read, so whether the rewrite is still safe is unknown. Nothing
	// was committed and the written files were deleted.
	ErrHistoryUnverifiable = errors.New("icebergjob: could not verify concurrent changes")
	// ErrCommitOutcomeUnknown: a commit was submitted, failed without a
	// definitive rejection, and the operation key is not on the table.
	// The written files are kept.
	ErrCommitOutcomeUnknown = errors.New("icebergjob: commit outcome unknown; written files kept")
	// ErrUnsupportedFile: a data file selected for rewrite is in a format
	// iceberg-go cannot read (e.g. ORC, Avro). Nothing was committed.
	ErrUnsupportedFile = errors.New("icebergjob: unsupported data file format")
	// ErrDeletedKeyBudget: the deleted keys that apply to one partition take more
	// than CompactOpts.DeletedKeyBytes. Nothing was committed.
	ErrDeletedKeyBudget = errors.New("a compaction holds those of one partition at a time: raise " + CompactDeletedKeyBytesEnv + " of the gateway, and its memory with it")

	errSuperseded = errors.New("icebergjob: superseded")
)

// supersededHistory is the reason when the snapshot a compaction was planned
// on is not in the table's history any more.
const supersededHistory = "the planned snapshot is no longer an ancestor of the current one (rollback, branch reset or snapshot expiry); run the compaction again"

// CompactOperationKey is the idempotency key of one compaction: stable
// across Job retries of a run, distinct per component and table.
func CompactOperationKey(runID, componentName, bucket, tableName string) string {
	h := sha256.New()
	for _, s := range []string{runID, componentName, bucket, tableName} {
		h.Write([]byte(strconv.Itoa(len(s))))
		h.Write([]byte{':'})
		h.Write([]byte(s))
	}
	return hex.EncodeToString(h.Sum(nil))
}

// CompactTable bin-packs the small live data files of ident's current
// snapshot per partition, rewrites every data file that delete files apply to
// without its deleted rows, whatever its size, and commits them as one replace
// snapshot carrying auditProps, operationKey (as datuplet.commit-key) and the
// datuplet.compaction.* counters (spec 2026-11-08-table-compaction §5, §6).
// The same snapshot removes the delete files that no data file needs any more
// (deadDeletes), also when there is nothing to rewrite.
//
// The new files get the sequence number of the new snapshot, so that no delete
// already applied is applied again. A delete committed since planning would miss
// them too: it makes the result SUPERSEDED.
//
// A snapshot already carrying operationKey yields ALREADY_COMMITTED. Before
// every commit attempt the table is reloaded: when a planned input is no
// longer live (another file at its path does not count), a delete file that
// can apply to one was added since planning, or the planned snapshot is not
// in the history any more, the result is SUPERSEDED with a Reason. Written
// files are deleted only when no commit was submitted or every submission was
// rejected with a 409.
func CompactTable(ctx context.Context, cat catalog.Catalog, ident icebergtable.Identifier, opts CompactOpts, auditProps iceberg.Properties, operationKey string) (*CompactResult, error) {
	start := time.Now()
	res, err := compactTable(ctx, cat, ident, opts, auditProps, operationKey)
	if res != nil {
		res.Duration = time.Since(start)
	}
	return res, err
}

func compactTable(ctx context.Context, cat catalog.Catalog, ident icebergtable.Identifier, opts CompactOpts, auditProps iceberg.Properties, operationKey string) (*CompactResult, error) {
	if operationKey == "" {
		return nil, errors.New("CompactTable: empty operation key")
	}
	if _, ok := auditProps[commitKeyProp]; ok {
		return nil, fmt.Errorf("CompactTable: auditProps must not set %s", commitKeyProp)
	}
	target := opts.TargetFileSizeBytes
	if target <= 0 {
		target = defaultCompactTargetFileSize
	}
	minInputs := opts.MinInputFiles
	if minInputs == 0 {
		minInputs = compaction.DefaultMinInputFiles
	}
	maxInputs := opts.MaxInputFiles
	if maxInputs <= 0 {
		maxInputs = defaultCompactMaxInputFiles
	}

	tbl, err := cat.LoadTable(ctx, ident)
	if err != nil {
		return nil, fmt.Errorf("CompactTable: load table %v: %w", ident, err)
	}
	if s := snapshotByCommitKey(tbl, operationKey); s != nil {
		return alreadyCommitted(s), nil
	}
	base := tbl.CurrentSnapshot()
	if base == nil {
		return &CompactResult{Status: CompactNothingToDo}, nil
	}
	res := &CompactResult{SnapshotBefore: base.SnapshotID, SnapshotAfter: base.SnapshotID}

	tasks, err := tbl.Scan().PlanFiles(ctx)
	if err != nil {
		return nil, fmt.Errorf("CompactTable: plan files: %w", err)
	}
	tasks = wholeFiles(tasks)
	res.FilesBefore = len(tasks)
	for _, t := range tasks {
		res.BytesBefore += t.File.FileSizeBytes()
	}
	cfg := compaction.Config{
		TargetFileSizeBytes:  target,
		MinFileSizeBytes:     target * 3 / 4,
		MaxFileSizeBytes:     target * 9 / 5,
		MinInputFiles:        1, // see below
		DeleteFileThreshold:  1,
		DeleteRatioThreshold: 0,
		PackingLookback:      compaction.DefaultPackingLookback,
	}
	plan, err := cfg.PlanCompaction(tasks)
	if err != nil {
		return nil, fmt.Errorf("CompactTable: plan compaction: %w", err)
	}
	res.FilesSkipped = plan.SkippedFiles
	plan.Groups = slices.DeleteFunc(plan.Groups, func(g compaction.Group) bool {
		skip := g.DeleteFileCount == 0 && len(g.Tasks) < int(minInputs)
		if skip {
			res.FilesSkipped += len(g.Tasks)
		}
		return skip
	})
	groups, deferred := capGroups(plan.Groups, maxInputs, int(minInputs))
	res.FilesDeferred = deferred
	res.Groups = len(groups)
	res.FilesAfter, res.BytesAfter = res.FilesBefore, res.BytesBefore
	rewritten := map[string]bool{}
	for _, g := range groups {
		for _, t := range g.Tasks {
			rewritten[t.File.FilePath()] = true
		}
	}
	dead, err := deadDeletes(ctx, tbl, rewritten)
	if err != nil {
		return nil, fmt.Errorf("CompactTable: list delete files: %w", err)
	}
	if len(groups) == 0 && len(dead) == 0 {
		res.Status = CompactNothingToDo
		return res, nil
	}
	if opts.DryRun {
		res.Status = CompactDryRun
		for _, g := range groups {
			res.FilesRemoved += len(g.Tasks)
			res.FilesAdded += int((g.TotalSizeBytes + target - 1) / target)
		}
		res.FilesAfter = res.FilesBefore - res.FilesRemoved + res.FilesAdded
		res.DeletesRemoved = len(dead)
		return res, nil
	}
	if err := checkKeyTypes(ctx, tbl, groups); err != nil {
		return nil, fmt.Errorf("CompactTable: %w", err)
	}

	planned, err := plannedEntries(ctx, tbl, groups)
	if err != nil {
		return nil, fmt.Errorf("CompactTable: list planned files: %w", err)
	}

	var results []icebergtable.CompactionGroupResult
	cleanup := func() { deleteWritten(ctx, tbl, results) }
	in, err := withOneIO(ctx, tbl)
	if err != nil {
		return nil, fmt.Errorf("CompactTable: %w", err)
	}
	keyBytes := opts.DeletedKeyBytes
	if keyBytes <= 0 {
		keyBytes = DefaultCompactDeletedKeyBytes
	}
	deletes := NewDeletedKeys(in, keyBytes)
	deletes.full = ErrDeletedKeyBudget
	// Partition by partition, so that the keys of one can be released before those
	// of the next are loaded.
	slices.SortStableFunc(groups, func(a, b compaction.Group) int { return strings.Compare(a.PartitionKey, b.PartitionKey) })
	unneeded, err := lastUses(deletes, groups)
	if err != nil {
		return nil, fmt.Errorf("CompactTable: %w", err)
	}
	for i, g := range groups {
		gr, err := rewriteGroup(ctx, in, g, target, deletes)
		// Not iceberg-go's lists, which can have a position delete that a file
		// outside the group needs: every commit attempt makes its own, with
		// deadDeletes.
		gr.SafePosDeletes, gr.SafeDeletionVectors = nil, nil
		results = append(results, gr)
		if err != nil {
			cleanup()
			return nil, fmt.Errorf("CompactTable: %w", classifyUnsupported(err))
		}
		deletes.release(unneeded[i])
	}
	var removed, added int
	var bytesRemoved, bytesAdded int64
	for _, gr := range results {
		removed += len(gr.OldDataFiles)
		added += len(gr.NewDataFiles)
		bytesRemoved += gr.BytesBefore
		bytesAdded += gr.BytesAfter
	}
	res.FilesRemoved, res.FilesAdded = removed, added

	var (
		submitted, all409 = false, true
		hit, committed    *icebergtable.Snapshot
		supersededAt      int64
	)
	runErr := catalogwriter.RetryOnConflict(ctx, catalogwriter.RetryOpts{}, func(ctx context.Context) error {
		fresh, err := cat.LoadTable(ctx, ident)
		if err != nil {
			return fmt.Errorf("%w: reload table: %w", ErrHistoryUnverifiable, err)
		}
		if s := snapshotByCommitKey(fresh, operationKey); s != nil {
			hit = s
			return errIdempotencyHit
		}
		var reason string
		if len(planned) > 0 {
			if reason, err = planSuperseded(ctx, fresh, base, planned); err != nil {
				return fmt.Errorf("%w: %w", ErrHistoryUnverifiable, err)
			}
		}
		dead, err := deadDeletes(ctx, fresh, rewritten)
		if err != nil {
			return fmt.Errorf("%w: list delete files: %w", ErrHistoryUnverifiable, err)
		}
		if len(planned)+len(dead) == 0 {
			reason = "another commit removed the delete files that nothing needed"
		}
		if reason != "" {
			res.Reason = reason
			supersededAt = snapshotIDOf(fresh)
			return errSuperseded
		}
		filesBefore, bytesBefore := liveTotals(fresh, res.FilesBefore, res.BytesBefore)
		props := iceberg.Properties{}
		for k, v := range auditProps {
			props[k] = v
		}
		props[commitKeyProp] = operationKey
		res.FilesBefore, res.BytesBefore = filesBefore, bytesBefore
		res.FilesAfter, res.BytesAfter = filesBefore-removed+added, bytesBefore-bytesRemoved+bytesAdded
		props["datuplet.compaction.files-before"] = strconv.Itoa(res.FilesBefore)
		props["datuplet.compaction.files-after"] = strconv.Itoa(res.FilesAfter)
		props["datuplet.compaction.bytes-before"] = strconv.FormatInt(res.BytesBefore, 10)
		props["datuplet.compaction.bytes-after"] = strconv.FormatInt(res.BytesAfter, 10)

		txn := noReplay(fresh, cat).NewTransaction()
		rw := txn.NewRewrite(props)
		for _, gr := range results {
			rw.ApplyResult(gr)
		}
		for _, df := range dead {
			rw.DeleteFile(df)
		}
		res.DeletesRemoved = len(dead)
		if err := rw.Commit(ctx); err != nil {
			if isMissingInput(err) {
				res.Reason = err.Error()
				supersededAt = snapshotIDOf(fresh)
				return errSuperseded
			}
			return fmt.Errorf("stage rewrite: %w", err)
		}
		submitted = true
		out, err := txn.Commit(ctx)
		if err != nil {
			if !catalogwriter.IsCommitConflict(err) {
				all409 = false
			}
			return err
		}
		committed = out.CurrentSnapshot()
		return nil
	})

	switch {
	case runErr == nil:
		res.Status = CompactCompacted
		res.SnapshotAfter = committed.SnapshotID
		return res, nil
	case errors.Is(runErr, errIdempotencyHit):
		cleanup()
		return alreadyCommitted(hit), nil
	case errors.Is(runErr, errSuperseded):
		cleanup()
		res.Status = CompactSuperseded
		res.SnapshotAfter = supersededAt
		res.FilesRemoved, res.FilesAdded, res.DeletesRemoved = 0, 0, 0
		res.FilesAfter, res.BytesAfter = res.FilesBefore, res.BytesBefore
		return res, nil
	case !submitted || all409:
		cleanup()
		return nil, fmt.Errorf("CompactTable: %w", runErr)
	}

	// A submission ended without a definitive answer: keep the files and
	// look for the operation key.
	rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), compactReloadTimeout)
	defer cancel()
	fresh, err := cat.LoadTable(rctx, ident)
	if err != nil {
		return nil, fmt.Errorf("CompactTable: %w: %w (reload: %v)", ErrCommitOutcomeUnknown, runErr, err)
	}
	s := snapshotByCommitKey(fresh, operationKey)
	if s == nil {
		return nil, fmt.Errorf("CompactTable: %w: %w", ErrCommitOutcomeUnknown, runErr)
	}
	res.Status = CompactCompacted
	res.SnapshotAfter = s.SnapshotID
	return res, nil
}

// classifyUnsupported tags iceberg-go's not-implemented errors as ErrUnsupportedFile.
func classifyUnsupported(err error) error {
	if errors.Is(err, iceberg.ErrNotImplemented) {
		return fmt.Errorf("%w: %w", ErrUnsupportedFile, err)
	}
	return err
}

// wholeFiles returns one task per data file of tasks. The scan splits large
// files, but a rewrite removes whole ones: with some of its parts it would lose
// the rows of the others.
func wholeFiles(tasks []icebergtable.FileScanTask) []icebergtable.FileScanTask {
	var out []icebergtable.FileScanTask
	at := map[string]int{}
	for _, t := range tasks {
		path := t.File.FilePath()
		i, ok := at[path]
		if !ok {
			at[path] = len(out)
			t.Start, t.Length = 0, t.File.FileSizeBytes()
			out = append(out, t)
			continue
		}
		w := &out[i]
		w.DeleteFiles = unionFiles(w.DeleteFiles, t.DeleteFiles)
		w.EqualityDeleteFiles = unionFiles(w.EqualityDeleteFiles, t.EqualityDeleteFiles)
		w.DeletionVectorFiles = unionFiles(w.DeletionVectorFiles, t.DeletionVectorFiles)
	}
	return out
}

// unionFiles returns a and the delete files of b that are not in it. Deletion
// vectors can share a path.
func unionFiles(a, b []iceberg.DataFile) []iceberg.DataFile {
	same := func(x, y iceberg.DataFile) bool {
		ox, oy := x.ContentOffset(), y.ContentOffset()
		return x.FilePath() == y.FilePath() && (ox == nil) == (oy == nil) && (ox == nil || *ox == *oy)
	}
	a = slices.Clip(a)
	for _, df := range b {
		if !slices.ContainsFunc(a, func(have iceberg.DataFile) bool { return same(have, df) }) {
			a = append(a, df)
		}
	}
	return a
}

func hasDeletes(t icebergtable.FileScanTask) bool {
	return len(t.DeleteFiles)+len(t.EqualityDeleteFiles)+len(t.DeletionVectorFiles) > 0
}

// capGroups takes at most maxInputs input files: first those with deletes, of all
// groups, then the others, those of groups with deletes first. A group without
// deletes is truncated only to minInputs files or more.
func capGroups(groups []compaction.Group, maxInputs, minInputs int) ([]compaction.Group, int) {
	room := maxInputs
	var withDeletes, without []int // groups
	take := make([]int, len(groups))
	for i, g := range groups {
		for _, t := range g.Tasks {
			if hasDeletes(t) {
				take[i]++
			}
		}
		if take[i] == 0 {
			without = append(without, i)
			continue
		}
		withDeletes = append(withDeletes, i)
		take[i] = min(take[i], room)
		room -= take[i]
	}
	var out []compaction.Group
	deferred := 0
	for n, i := range append(withDeletes, without...) {
		g := groups[i]
		more := min(len(g.Tasks)-take[i], room)
		if n >= len(withDeletes) && more < min(len(g.Tasks), minInputs) {
			more = 0
		}
		room -= more
		take[i] += more
		deferred += len(g.Tasks) - take[i]
		if take[i] == 0 {
			continue
		}
		if take[i] < len(g.Tasks) {
			var first, rest []icebergtable.FileScanTask
			for _, t := range g.Tasks {
				if hasDeletes(t) {
					first = append(first, t)
				} else {
					rest = append(rest, t)
				}
			}
			g.Tasks = append(first, rest...)[:take[i]]
			g.TotalSizeBytes = 0
			for _, t := range g.Tasks {
				g.TotalSizeBytes += t.File.FileSizeBytes()
			}
		}
		out = append(out, g)
	}
	return out, deferred
}

// lastUses returns, for each group, the names of the key tables of deletes that
// no later group needs.
func lastUses(deletes *DeletedKeys, groups []compaction.Group) ([][]string, error) {
	last := map[string]int{}
	for i, g := range groups {
		for _, t := range g.Tasks {
			for _, df := range t.EqualityDeleteFiles {
				name, err := deletes.tableName(df)
				if err != nil {
					return nil, err
				}
				last[name] = i
			}
		}
	}
	out := make([][]string, len(groups))
	for name, i := range last {
		out[i] = append(out[i], name)
	}
	return out, nil
}

// withOneIO returns tbl with one IO for all its files. A table opens another for
// every scan task, each with connections of its own.
func withOneIO(ctx context.Context, tbl *icebergtable.Table) (*icebergtable.Table, error) {
	fsys, err := tbl.FS(ctx)
	if err != nil {
		return nil, fmt.Errorf("open table FS: %w", err)
	}
	return icebergtable.New(tbl.Identifier(), tbl.Metadata(), tbl.MetadataLocation(),
		func(context.Context) (iceio.IO, error) { return fsys, nil }, nil), nil
}

// rewriteGroup writes the rows of g's data files that are not deleted to new
// files. On an error the result has the files written so far.
func rewriteGroup(ctx context.Context, tbl *icebergtable.Table, g compaction.Group, target int64, deletes *DeletedKeys) (icebergtable.CompactionGroupResult, error) {
	if !slices.ContainsFunc(g.Tasks, func(t icebergtable.FileScanTask) bool { return len(t.EqualityDeleteFiles) > 0 }) {
		return icebergtable.ExecuteCompactionGroup(ctx, tbl,
			icebergtable.CompactionTaskGroup{PartitionKey: g.PartitionKey, Tasks: g.Tasks, TotalSizeBytes: g.TotalSizeBytes},
			icebergtable.WithCompactionTargetFileSize(target),
			icebergtable.WithCompactionScanConcurrency(1),
			icebergtable.WithCompactionArrowBatchSize(compactArrowBatchSize))
	}

	// As ExecuteCompactionGroup does, but with DeletedKeys: iceberg-go would hold
	// the values of all deleted keys, and again those of every combination of
	// delete files that applies to a data file.
	res := icebergtable.CompactionGroupResult{PartitionKey: g.PartitionKey, BytesBefore: g.TotalSizeBytes}
	scanOpts := []icebergtable.ScanOption{icebergtable.WithMaxConcurrency(1), icebergtable.WithArrowBatchSize(compactArrowBatchSize)}
	writeOpts := []icebergtable.WriteRecordOption{icebergtable.WithClusteredWrite(), icebergtable.WithTargetFileSize(target)}
	schema := tbl.Schema()
	if tbl.Metadata().Version() >= 3 && !slices.ContainsFunc(g.Tasks, func(t icebergtable.FileScanTask) bool { return t.FirstRowID == nil }) {
		schema = iceberg.SchemaWithRowLineage(schema)
		scanOpts = append(scanOpts, icebergtable.WithRowLineage())
		writeOpts = append(writeOpts, icebergtable.WithPreserveRowLineage(schema))
	}
	arrowSchema, err := icebergtable.SchemaToArrowSchemaWithOptions(schema, icebergtable.ArrowSchemaOptions{
		IncludeFieldIDs: true, TableProperties: tbl.Metadata().Properties()})
	if err != nil {
		return res, fmt.Errorf("arrow schema: %w", err)
	}
	scan := tbl.Scan(scanOpts...)
	rows := func(yield func(arrow.RecordBatch, error) bool) {
		for _, t := range g.Tasks {
			for rec, err := range undeletedRows(ctx, scan, t, deletes) {
				if err != nil {
					err = fmt.Errorf("read %s: %w", t.File.FilePath(), err)
				}
				if !yield(rec, err) || err != nil {
					return
				}
			}
		}
	}
	for df, err := range icebergtable.WriteRecords(ctx, tbl, arrowSchema, rows, writeOpts...) {
		if err != nil {
			return res, fmt.Errorf("write compacted files of partition %q: %w", g.PartitionKey, err)
		}
		res.NewDataFiles = append(res.NewDataFiles, df)
		res.BytesAfter += df.FileSizeBytes()
	}
	for _, t := range g.Tasks {
		res.OldDataFiles = append(res.OldDataFiles, t.File)
	}
	return res, nil
}

// undeletedRows returns the rows of one data file that are not deleted.
func undeletedRows(ctx context.Context, scan *icebergtable.Scan, t icebergtable.FileScanTask, deletes *DeletedKeys) iter.Seq2[arrow.RecordBatch, error] {
	return func(yield func(arrow.RecordBatch, error) bool) {
		filter, err := deletes.Take(ctx, &t)
		if err != nil {
			yield(nil, err)
			return
		}
		_, recs, err := scan.ReadTasks(ctx, []icebergtable.FileScanTask{t})
		if err != nil {
			yield(nil, err)
			return
		}
		for rec, err := range recs {
			if err == nil && filter != nil {
				if rec, err = filter.Apply(ctx, rec); err == nil && rec.NumRows() == 0 {
					rec.Release() // a writer would make a file without rows
					continue
				}
			}
			if !yield(rec, err) || err != nil {
				return
			}
		}
	}
}

// checkKeyTypes checks the files of the groups with CheckKeyTypes, where
// equality deletes apply.
func checkKeyTypes(ctx context.Context, tbl *icebergtable.Table, groups []compaction.Group) error {
	checked := map[string]bool{}
	var fsys iceio.IO
	for _, g := range groups {
		for _, t := range g.Tasks {
			for _, d := range t.EqualityDeleteFiles {
				for _, path := range []string{t.File.FilePath(), d.FilePath()} {
					name := fmt.Sprint(path, d.EqualityFieldIDs())
					if checked[name] {
						continue
					}
					checked[name] = true
					var err error
					if fsys == nil {
						if fsys, err = tbl.FS(ctx); err != nil {
							return fmt.Errorf("open table FS: %w", err)
						}
					}
					sch, err := ParquetSchema(fsys, path)
					if err != nil {
						return err
					}
					if err := CheckKeyTypes(sch, d.EqualityFieldIDs(), tbl.Schema(), tbl.NameMapping()); err != nil {
						return fmt.Errorf("read %s: %w", path, err)
					}
				}
			}
		}
	}
	return nil
}

// plannedEntries returns the manifest entries of the groups' data files in
// tbl's current snapshot.
func plannedEntries(ctx context.Context, tbl *icebergtable.Table, groups []compaction.Group) ([]iceberg.ManifestEntry, error) {
	paths := map[string]bool{}
	for _, g := range groups {
		for _, t := range g.Tasks {
			paths[t.File.FilePath()] = true
		}
	}
	entries, err := currentSnapshotEntries(ctx, tbl)
	if err != nil {
		return nil, err
	}
	var out []iceberg.ManifestEntry
	for _, e := range entries {
		if df := e.DataFile(); df.ContentType() == iceberg.EntryContentData && paths[df.FilePath()] {
			out = append(out, e)
		}
	}
	return out, nil
}

// fileIdentity tells a data file from another one written to the same path
// later. Manifest rewrites keep all of it.
type fileIdentity struct {
	dataSeq, fileSeq, records, size int64
}

func identityOf(e iceberg.ManifestEntry) fileIdentity {
	id := fileIdentity{dataSeq: e.SequenceNum(), fileSeq: -1, records: e.DataFile().Count(), size: e.DataFile().FileSizeBytes()}
	if seq := e.FileSequenceNum(); seq != nil {
		id.fileSeq = *seq
	}
	return id
}

// planSuperseded returns why a rewrite of the planned files, read at base,
// must not be committed on tbl: one of them is no longer live, or a delete
// file that can apply to one was added since. It is empty when the rewrite is
// still valid. base must be an ancestor of the current snapshot: after a
// rollback or a branch reset the deletes applied at base may be undone. An
// expiry that removed a snapshot between the two looks the same and is
// treated the same.
func planSuperseded(ctx context.Context, tbl *icebergtable.Table, base *icebergtable.Snapshot, planned []iceberg.ManifestEntry) (string, error) {
	cur := tbl.CurrentSnapshot()
	if cur == nil {
		return supersededHistory, nil
	}
	between, found := icebergtable.AncestorsBetween(cur.SnapshotID, base.SnapshotID, tbl.Metadata().SnapshotByID)
	if !found {
		return supersededHistory, nil
	}
	if len(between) == 0 {
		return "", nil
	}
	entries, err := currentSnapshotEntries(ctx, tbl)
	if err != nil {
		return "", err
	}
	return plannedChanged(entries, planned, base.SequenceNumber, tbl.Metadata().PartitionSpecs())
}

// plannedChanged is planSuperseded's check of a snapshot's live entries. Of
// the delete files newer than baseSeq only those of one other partition or
// one other data file are harmless.
func plannedChanged(entries, planned []iceberg.ManifestEntry, baseSeq int64, specs []iceberg.PartitionSpec) (string, error) {
	specByID := make(map[int]iceberg.PartitionSpec, len(specs))
	for _, spec := range specs {
		specByID[spec.ID()] = spec
	}
	partitionOf := func(df iceberg.DataFile) (string, error) {
		spec, ok := specByID[int(df.SpecID())]
		if !ok {
			return "", fmt.Errorf("file %s has unknown partition spec id %d", df.FilePath(), df.SpecID())
		}
		key, err := partitionKey(spec, df.Partition())
		if err != nil {
			return "", fmt.Errorf("file %s: %w", df.FilePath(), err)
		}
		return key, nil
	}

	files, partitions := make(map[string]fileIdentity, len(planned)), map[string]bool{}
	for _, e := range planned {
		key, err := partitionOf(e.DataFile())
		if err != nil {
			return "", err
		}
		files[e.DataFile().FilePath()], partitions[key] = identityOf(e), true
	}
	live := 0
	for _, e := range entries {
		df := e.DataFile()
		if df.ContentType() == iceberg.EntryContentData {
			if id, ok := files[df.FilePath()]; ok {
				if id != identityOf(e) {
					return fmt.Sprintf("planned file %s was replaced by another file at the same path", df.FilePath()), nil
				}
				live++
			}
			continue
		}
		if seq := e.FileSequenceNum(); seq != nil && *seq <= baseSeq {
			continue
		}
		if path := singleDataFile(df); path != "" {
			if _, ok := files[path]; ok {
				return fmt.Sprintf("delete file %s was added for planned file %s", df.FilePath(), path), nil
			}
			continue
		}
		key, err := partitionOf(df)
		if err != nil {
			return "", err
		}
		if spec := specByID[int(df.SpecID())]; spec.IsUnpartitioned() || partitions[key] {
			return fmt.Sprintf("delete file %s, which can apply to a planned file, was added", df.FilePath()), nil
		}
	}
	if live != len(files) {
		return fmt.Sprintf("%d of the %d planned files are live", live, len(files)), nil
	}
	return "", nil
}

// isMissingInput recognises iceberg-go's staging error for a file to delete
// that is no longer in the table (table/transaction.go, v0.7.0).
func isMissingInput(err error) bool {
	return strings.Contains(err.Error(), "do not belong to the table")
}

// liveTotals returns the data file count and size of tbl's current snapshot
// from its summary, or the fallbacks when the summary lacks them.
func liveTotals(tbl *icebergtable.Table, files int, bytes int64) (int, int64) {
	s := tbl.CurrentSnapshot()
	if s == nil || s.Summary == nil {
		return files, bytes
	}
	if v, err := strconv.Atoi(s.Summary.Properties["total-data-files"]); err == nil {
		files = v
	}
	if v, err := strconv.ParseInt(s.Summary.Properties["total-files-size"], 10, 64); err == nil {
		bytes = v
	}
	return files, bytes
}

func alreadyCommitted(s *icebergtable.Snapshot) *CompactResult {
	res := &CompactResult{Status: CompactAlreadyCommitted, SnapshotAfter: s.SnapshotID}
	if s.ParentSnapshotID != nil {
		res.SnapshotBefore = *s.ParentSnapshotID
	}
	if s.Summary == nil {
		return res
	}
	p := s.Summary.Properties
	res.FilesBefore, _ = strconv.Atoi(p["datuplet.compaction.files-before"])
	res.FilesAfter, _ = strconv.Atoi(p["datuplet.compaction.files-after"])
	res.BytesBefore, _ = strconv.ParseInt(p["datuplet.compaction.bytes-before"], 10, 64)
	res.BytesAfter, _ = strconv.ParseInt(p["datuplet.compaction.bytes-after"], 10, 64)
	res.FilesRemoved, _ = strconv.Atoi(p["deleted-data-files"])
	res.FilesAdded, _ = strconv.Atoi(p["added-data-files"])
	return res
}

// deleteWritten removes the files the executed groups wrote, also after
// cancellation. Failures leave orphans and are only logged.
func deleteWritten(ctx context.Context, tbl *icebergtable.Table, results []icebergtable.CompactionGroupResult) {
	var paths []string
	for _, gr := range results {
		for _, df := range gr.NewDataFiles {
			paths = append(paths, df.FilePath())
		}
	}
	if len(paths) == 0 {
		return
	}
	ctx = context.WithoutCancel(ctx)
	fs, err := tbl.FS(ctx)
	if err != nil {
		slog.Warn("compaction: cannot open table FS to delete written files", "files", len(paths), "err", err)
		return
	}
	for _, p := range paths {
		if err := removeFile(ctx, fs, p); err != nil {
			slog.Warn("compaction: delete written file", "path", p, "err", err)
		}
	}
}

func snapshotIDOf(tbl *icebergtable.Table) int64 {
	if s := tbl.CurrentSnapshot(); s != nil {
		return s.SnapshotID
	}
	return 0
}

// noReplay rebinds tbl to a catalog that turns iceberg-go's internal
// refresh-and-replay after a 409 into the 409 itself, whatever the table's
// commit.retry.num-retries: every retry must check the table's files again.
// Its commits also carry reqs.
func noReplay(tbl *icebergtable.Table, cat catalog.Catalog, reqs ...icebergtable.Requirement) *icebergtable.Table {
	return icebergtable.New(tbl.Identifier(), tbl.Metadata(), tbl.MetadataLocation(), tbl.FS, &noReplayCatalog{Catalog: cat, reqs: reqs})
}

type noReplayCatalog struct {
	catalog.Catalog
	reqs       []icebergtable.Requirement
	conflicted bool
}

func (c *noReplayCatalog) LoadTable(ctx context.Context, ident icebergtable.Identifier) (*icebergtable.Table, error) {
	if c.conflicted {
		return nil, fmt.Errorf("%w: the commit must be planned again", rest.ErrCommitFailed)
	}
	return c.Catalog.LoadTable(ctx, ident)
}

func (c *noReplayCatalog) CommitTable(ctx context.Context, ident icebergtable.Identifier, reqs []icebergtable.Requirement, updates []icebergtable.Update) (icebergtable.Metadata, string, error) {
	for _, r := range c.reqs {
		// A change of the layout already requires its base.
		if !slices.ContainsFunc(reqs, func(have icebergtable.Requirement) bool { return have.GetType() == r.GetType() }) {
			reqs = append(slices.Clip(reqs), r)
		}
	}
	md, loc, err := c.Catalog.CommitTable(ctx, ident, reqs, updates)
	if errors.Is(err, rest.ErrCommitFailed) {
		c.conflicted = true
	}
	return md, loc, err
}
