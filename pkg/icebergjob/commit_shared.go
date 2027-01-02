// Package icebergjob — shared CommitTable function.
//
// CommitTable is the manifest-path variant retained for out-of-band
// files.json consumers; it has no in-repo production caller since RFC 021
// (the DG commit pool calls CommitTableFiles directly).
//
// CommitTable is a *pure consumer* of the `files.json` wire shape — it
// does not assume the writer was DG, and does not couple to any
// caller-side mode plumbing beyond the WriteMode argument.
//
// Manifest-reading responsibility lives INSIDE CommitTable: the
// signature accepts an opaque `manifestPath string`, and CommitTable
// reads through iceberg-go's per-table `Table.FS()` handle so reads use
// the same lakekeeper-vended STS creds the writer used. (Production
// `manifestPath` is an absolute URL — `s3://…` or `file://…` — derived
// by the caller from `Table.Location()` via FilesManifestPath.)
package icebergjob

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	iofs "io/fs"
	"runtime"
	"slices"
	"sync"
	"time"

	"github.com/apache/arrow-go/v18/parquet/file"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	iceio "github.com/apache/iceberg-go/io"
	icebergtable "github.com/apache/iceberg-go/table"

	"github.com/datuplet/datuplet/pkg/catalogwriter"
)

// WriteMode specifies how data should be written to the table.
//
// Every mode is implemented end-to-end against lakekeeper; CommitTable /
// CommitTableFiles own the actual dispatch. CommitTable does not take UPSERT.
type WriteMode string

const (
	// WriteModeAppend adds new data files to the table.
	WriteModeAppend WriteMode = "APPEND"
	// WriteModeFullLoad replaces the table's content: every data and
	// delete file of the current snapshot goes.
	WriteModeFullLoad WriteMode = "FULL_LOAD"
	// WriteModeReplacePartitions replaces the content of every partition the
	// new files are in; other partitions keep theirs.
	WriteModeReplacePartitions WriteMode = "REPLACE_PARTITIONS"
	// WriteModeUpsert adds new data files, and equality delete files that remove
	// the older rows with the same keys, or rewrites the files that have them (see
	// WithRewriter).
	WriteModeUpsert WriteMode = "UPSERT"
)

// ErrManifestEmpty signals that the manifest exists but its DataPaths
// list is empty. CommitTable catches this internally and returns nil
// (success-zero) — exposed here for callers that want to introspect a
// returned wrapped error if they ever bypass the success-zero behavior.
var ErrManifestEmpty = errors.New("icebergjob: manifest empty")

// ErrManifestMissing signals that the manifest file does not exist.
// CommitTable catches this internally and returns nil (success-zero) —
// matches the existing post-stage behavior where a stage that produced
// no parquet for a target table is a no-op rather than an error.
var ErrManifestMissing = errors.New("icebergjob: manifest missing")

// CommitResult captures observability data for one CommitTable call.
// Empty fields (e.g. SnapshotIDBefore on a fresh table) are valid; the
// caller surfaces this in structured logs.
type CommitResult struct {
	// SnapshotIDBefore is the table's current snapshot ID before the
	// commit, formatted as a decimal string. Empty when the table had
	// no current snapshot (initial commit).
	SnapshotIDBefore string

	// SnapshotIDAfter is the table's current snapshot ID after the
	// commit, formatted as a decimal string. Empty when no commit
	// happened: nothing to append, or an empty FULL_LOAD of an already
	// empty table without an idempotency key.
	SnapshotIDAfter string

	// DataFilesAdded is the number of parquet paths added by this
	// commit (manifest.DataPaths len). Zero on success-zero.
	DataFilesAdded int

	// LayoutChanged is true when the commit changed the table's layout.
	LayoutChanged bool

	// WriteMode echoes the mode the caller selected, preserved for
	// downstream observability.
	WriteMode WriteMode

	// IdempotencyHit is true when the commit was skipped because a
	// snapshot with the same commit-key already existed.
	IdempotencyHit bool
}

// errIdempotencyHit is an internal sentinel that short-circuits the
// RetryOnConflict envelope when a prior attempt's snapshot is found via
// commit-key. It is neither a commit conflict nor an unknown outcome, so
// RetryOnConflict returns it immediately without retrying. Do not change this
// coupling without updating the retry predicate.
var errIdempotencyHit = errors.New("icebergjob: idempotency hit")

// filesManifest is the on-the-wire shape of the per-table `files.json`
// manifest, supporting both v1 (`paths`) and v2 (`data_paths` +
// `delete_paths` for future UPSERT).
//
// The reader auto-migrates v1 to v2 internally: when SchemaVersion is
// absent (v1), Paths is copied into DataPaths. Downstream callers see
// only the v2 shape via DataPaths / DeletePaths.
type filesManifest struct {
	SchemaVersion int      `json:"schema_version,omitempty"`
	RunID         string   `json:"run_id"`
	Namespace     string   `json:"namespace"`
	Table         string   `json:"table"`
	Paths         []string `json:"paths,omitempty"`        // v1
	DataPaths     []string `json:"data_paths,omitempty"`   // v2
	DeletePaths   []string `json:"delete_paths,omitempty"` // v2 (UPSERT)
}

// CommitTable reads files.json from manifestPath, opens an iceberg-go
// transaction against (cat, ident), applies AddFiles/ReplaceDataFiles
// according to mode (and AddDeletes for UPSERT once that lands), and
// commits via the catalog. Pure consumer of the manifest format —
// indifferent to which writer produced it.
//
// snapshotProps is forwarded verbatim as the snapshotProps argument to
// txn.AddFiles / txn.ReplaceDataFiles. Pass nil to write no extra keys.
// Pass the result of BuildSnapshotSummary to emit the four datuplet.*
// audit keys.
//
// Errors:
//   - ErrManifestEmpty (manifestPath exists but data_paths==[]) →
//     CommitTable returns nil (success-zero, no-op commit).
//   - ErrManifestMissing (manifestPath not present) → CommitTable
//     returns nil (success-zero; the run produced no parquet for this
//     target).
//   - All other errors propagate.
//
// The retry envelope: catalogwriter.RetryOnConflict wraps the txn open
// + commit so iceberg-go's REST 409 (rest.ErrCommitFailed, surfaced
// when a concurrent commit lands between attempts) is retried with
// exponential backoff.
func CommitTable(
	ctx context.Context,
	cat catalog.Catalog,
	ident icebergtable.Identifier,
	manifestPath string,
	mode WriteMode,
	snapshotProps iceberg.Properties,
) (*CommitResult, error) {
	tbl, err := cat.LoadTable(ctx, ident)
	if err != nil {
		return nil, fmt.Errorf("CommitTable: load table %v: %w", ident, err)
	}
	m, err := readManifestFromTableFS(ctx, tbl, manifestPath)
	if errors.Is(err, ErrManifestMissing) || errors.Is(err, ErrManifestEmpty) {
		return &CommitResult{WriteMode: mode}, nil
	}
	if err != nil {
		return nil, fmt.Errorf("CommitTable: read manifest %s: %w", manifestPath, err)
	}
	return CommitTableFiles(ctx, cat, ident, m.DataPaths, nil, mode, snapshotProps, "")
}

// PartitionedFiles carries the spec id a commit's files were written under and,
// parallel to the data paths, each file's partition tuple (spec decision 11;
// partition field id -> value, nil for a null; an entry for every field of the
// spec and no other). Files of a spec without fields that carry no sort order
// and no layout need no Tuples.
type PartitionedFiles struct {
	SpecID int
	Tuples []map[int]any
	// SortOrderIDs, when set, is parallel to the data paths too: the table's
	// sort order that all rows of the file follow, 0 for none.
	SortOrderIDs []int
	// EqualityIDs, only of an UPSERT, is parallel to the data paths too: the
	// field ids of the key if the file is an equality delete file, nil if it is a
	// data file.
	EqualityIDs [][]int
	// Layout, when set, is the layout the files were written for, with the
	// parts the output declares. A FULL_LOAD applies it without files too.
	Layout *Layout
}

// flat reports whether p carries only the spec id of files without partitions.
func (p *PartitionedFiles) flat() bool {
	return p.Tuples == nil && p.SortOrderIDs == nil && p.EqualityIDs == nil && p.Layout == nil
}

// txnAddFiles is the unpartitioned APPEND commit (a seam for tests).
var txnAddFiles = func(ctx context.Context, txn *icebergtable.Transaction, paths []string, props iceberg.Properties) error {
	return txn.AddFiles(ctx, paths, props, false)
}

// addEmptySnapshot stages a snapshot that changes no file and carries props.
// Of iceberg-go's operations only AddFiles makes one without files: ReplaceFiles
// and AddDataFiles return without a snapshot then.
func addEmptySnapshot(ctx context.Context, txn *icebergtable.Transaction, props iceberg.Properties) error {
	return txn.AddFiles(ctx, nil, props, true)
}

// CommitOption is a condition of a CommitTableFiles.
type CommitOption func(*commitConditions)

type commitConditions struct {
	schemaID *int
	before   func(context.Context) error
	rewriter Rewriter
}

// WithSchemaID is for files that were written for the table schema id. An
// attempt that finds the table with another current one, and no snapshot with
// the key, is not applicable (IsNotApplicable), also without files: an empty
// FULL_LOAD must not empty a table that was changed for other data. The catalog
// refuses the commit when the schema changes after the attempt read it.
func WithSchemaID(id int) CommitOption {
	return func(c *commitConditions) { c.schemaID = &id }
}

// BeforeCommit has every attempt call fn right before it sends the commit to the
// catalog. An error of fn ends CommitTableFiles.
func BeforeCommit(fn func(context.Context) error) CommitOption {
	return func(c *commitConditions) { c.before = fn }
}

func (c *commitConditions) checkSchema(tbl *icebergtable.Table) error {
	if c.schemaID == nil {
		return nil
	}
	if got := tbl.Metadata().CurrentSchema().ID; got != *c.schemaID {
		return notApplicable("the schema of table %v changed: its schema id is %d, the commit was prepared for %d", tbl.Identifier(), got, *c.schemaID)
	}
	return nil
}

// assignFirstRowIDs sets each file's first_row_id to next plus the record
// counts of the files before it, in CommitJob path order (a seam for tests).
var assignFirstRowIDs = func(builders []*iceberg.DataFileBuilder, files []iceberg.DataFile, next int64) {
	for i, b := range builders {
		b.FirstRowID(next)
		next += files[i].Count()
	}
}

// CommitTableFiles is the in-memory-paths variant of CommitTable: the
// caller supplies dataPaths directly instead of via a files.json URL.
// Used by Data Gateway's inline commit path (RFC 021).
//
// Files of an unpartitioned spec have a part with only the SpecID: APPEND uses
// AddFiles and FULL_LOAD ReplaceDataFiles, while that is the table's default
// spec. A nil part stands for the default spec of the table as first loaded,
// which must have no fields. Otherwise the DataFiles are built
// once from each file's footer plus its explicit tuple, and every attempt
// checks that the table's default spec is still part.SpecID before
// AddDataFiles / ReplaceFiles. On a v3 table every attempt then assigns each
// file first_row_id from the fresh table's next-row-id; with a partitioned spec
// it fails, unretried, when the fresh table's commit.retry.num-retries is above
// 0. Files that carry a sort order id are committed like this for an
// unpartitioned spec too.
//
// FULL_LOAD removes the current snapshot's data and delete files. Only
// ReplaceFiles removes delete files, and it takes DataFiles, so a table that
// has some commits as a partitioned one does. Without dataPaths FULL_LOAD
// empties the table; if it is empty already, the commit makes a snapshot without
// changes, only for its idempotencyKey, and none without one.
//
// With part.Layout FULL_LOAD changes the table's layout to what it declares and
// replaces the files in one catalog commit. Every attempt plans the change on
// the fresh table, also when the table had the layout before: the ids of the
// new spec, and the tuples keyed by them, follow from the specs the table has
// then. The other modes fail on an attempt that finds the table without the
// declared layout. When the spec is not declared and has other fields now, the
// tuples of the files are invalid and every mode fails.
//
// With files the commit also requires that the catalog's default spec, and with
// a declared sort order its default sort order, are the ones the attempt saw:
// a change of only these conflicts, and the next attempt sees it.
//
// REPLACE_PARTITIONS needs part and a table whose current spec has a field
// that is not void. Every attempt selects the files to remove
// from the fresh snapshot (filesOfPartitions), so files that a concurrent
// commit added to a replaced partition go too. Without dataPaths nothing is
// replaced.
//
// UPSERT needs part with the EqualityIDs of the files, some of which are data
// files and some equality delete files. See stageUpsert, and WithRewriter.
//
// idempotencyKey, when non-empty, is (a) checked against existing
// snapshot summaries (key "datuplet.commit-key") on every attempt — a
// match short-circuits to success-zero (protects against
// committed-server-side-but-client-missed-the-response), and (b) written
// into the new snapshot summary, atomically with the change: a FULL_LOAD with
// a key always makes a snapshot. A match is a snapshot the table still has,
// whether or not it is an ancestor of the current one. Once expiry removed it the
// key is forgotten, so the caller must know by other means that the commit is
// still to be made (see BeforeCommit). Callers must NOT also place
// "datuplet.commit-key" in snapshotProps.
//
// IsNotApplicable tells the errors that repeating the commit cannot mend.
//
// With a key, an attempt the catalog answers with a 5xx
// (rest.ErrCommitStateUnknown) is retried like a conflict: the next attempt
// finds the snapshot if the first one landed, and otherwise commits again on
// the snapshot it saw, so that one of the two fails if the first lands late.
// An error that wraps rest.ErrCommitStateUnknown means that the table has no
// snapshot with the key, or could not be read, after the last attempt, and an
// attempt may still land.
func CommitTableFiles(
	ctx context.Context,
	cat catalog.Catalog,
	ident icebergtable.Identifier,
	dataPaths []string,
	part *PartitionedFiles,
	mode WriteMode,
	snapshotProps iceberg.Properties,
	idempotencyKey string,
	opts ...CommitOption,
) (*CommitResult, error) {
	var conds commitConditions
	for _, o := range opts {
		o(&conds)
	}
	if len(dataPaths) == 0 && mode != WriteModeFullLoad {
		return &CommitResult{WriteMode: mode}, nil // success-zero
	}
	switch mode {
	case WriteModeAppend, WriteModeFullLoad:
	case WriteModeReplacePartitions:
		if part == nil || part.flat() {
			return nil, fmt.Errorf("CommitTableFiles: %s needs the files' partitions; table %v was written as unpartitioned", mode, ident)
		}
	case WriteModeUpsert:
		if err := part.checkUpsertFiles(len(dataPaths)); err != nil {
			return nil, fmt.Errorf("CommitTableFiles: unsupported write mode %q for the files of table %v: %w", mode, ident, err)
		}
	default:
		return nil, fmt.Errorf("CommitTableFiles: unsupported write mode %q", mode)
	}

	if part != nil && part.EqualityIDs != nil && mode != WriteModeUpsert {
		return nil, fmt.Errorf("CommitTableFiles: %s takes no equality delete files", mode)
	}

	var layout *Layout
	if part != nil {
		layout = part.Layout
	}

	props := iceberg.Properties{}
	for k, v := range snapshotProps {
		if k == "datuplet.commit-key" {
			return nil, fmt.Errorf("CommitTableFiles: caller must not set snapshotProps[datuplet.commit-key]; pass idempotencyKey")
		}
		props[k] = v
	}
	if idempotencyKey != "" {
		props["datuplet.commit-key"] = idempotencyKey
	}

	tbl, err := cat.LoadTable(ctx, ident)
	if err != nil {
		return nil, fmt.Errorf("CommitTableFiles: load table %v: %w", ident, err)
	}
	result := CommitResult{WriteMode: mode, SnapshotIDBefore: snapshotIDOrEmpty(tbl), DataFilesAdded: len(dataPaths)}
	if mode == WriteModeUpsert {
		for _, ids := range part.EqualityIDs {
			if ids != nil {
				result.DataFilesAdded--
			}
		}
	}
	if idempotencyKey != "" {
		// Before anything is read of the files: once they are committed, they
		// can be compacted and deleted.
		if sid := findSnapshotByCommitKey(tbl, idempotencyKey); sid != "" {
			result.SnapshotIDAfter, result.IdempotencyHit = sid, true
			return &result, nil
		}
	}
	if err := conds.checkSchema(tbl); err != nil {
		return nil, err
	}

	// The spec id of files that are added by path, which part then leaves out.
	var flatSpecID *int
	if len(dataPaths) > 0 && (part == nil || part.flat()) {
		id := tbl.Metadata().DefaultPartitionSpec()
		if part != nil {
			id = part.SpecID
		}
		flatSpecID, part = &id, nil
	}

	var dataFiles []iceberg.DataFile
	var builders []*iceberg.DataFileBuilder
	if part != nil && layout == nil {
		spec := tbl.Metadata().PartitionSpecByID(part.SpecID)
		if spec == nil {
			return nil, specIDChanged(part.SpecID, tbl)
		}
		if dataFiles, builders, err = buildDataFiles(ctx, tbl, tbl.Schema(), *spec, dataPaths, part.Tuples, part.SortOrderIDs, part.EqualityIDs); err != nil {
			return nil, missingFile(ctx, tbl, dataPaths, err)
		}
	}
	// What dataFiles were built for, with a layout.
	var builtSpec *iceberg.PartitionSpec
	var builtOrder int
	var tuples []map[int]any // by the field ids of the spec they are built for
	if part != nil {
		tuples = part.Tuples
	}

	cow := copyOnWrite{rewriter: conds.rewriter, files: map[string]iceberg.DataFile{}, builders: map[string]*iceberg.DataFileBuilder{}}
	var unknown error // the last attempt the catalog answered with a 5xx
	retry := catalogwriter.RetryOpts{Retryable: func(err error) bool {
		return catalogwriter.IsCommitConflict(err) || idempotencyKey != "" && catalogwriter.IsCommitStateUnknown(err)
	}}
	runErr := catalogwriter.RetryOnConflict(ctx, retry, func(ctx context.Context) error {
		fresh, err := cat.LoadTable(ctx, ident)
		if err != nil {
			if unknown != nil {
				return fmt.Errorf("%w; reload table: %w", unknown, err)
			}
			return err
		}
		if idempotencyKey != "" {
			if sid := findSnapshotByCommitKey(fresh, idempotencyKey); sid != "" {
				result.SnapshotIDAfter = sid
				return errIdempotencyHit
			}
		}
		if err := conds.checkSchema(fresh); err != nil {
			return err
		}
		if flatSpecID != nil && (*flatSpecID != fresh.Metadata().DefaultPartitionSpec() || !flatSpec(fresh)) {
			return specIDChanged(*flatSpecID, fresh)
		}
		var oldData, oldDeletes []iceberg.DataFile
		if mode == WriteModeFullLoad {
			if oldData, oldDeletes, err = currentSnapshotFiles(ctx, fresh); err != nil {
				return fmt.Errorf("list current snapshot files: %w", err)
			}
			if part == nil && len(dataPaths) > 0 && len(oldDeletes) > 0 {
				spec := fresh.Spec()
				flat := &PartitionedFiles{SpecID: spec.ID(), Tuples: make([]map[int]any, len(dataPaths))}
				if dataFiles, builders, err = buildDataFiles(ctx, fresh, fresh.Schema(), spec, dataPaths, flat.Tuples, nil, nil); err != nil {
					return err
				}
				part = flat
			}
		}
		// Every retry must look for the key and check the table again: iceberg-go
		// must not replay the commit by itself.
		var reqs []icebergtable.Requirement
		if part != nil || flatSpecID != nil {
			reqs = layout.requirements(fresh)
		}
		if conds.schemaID != nil {
			reqs = append(reqs, icebergtable.AssertCurrentSchemaID(*conds.schemaID))
		}
		fresh = noReplay(fresh, cat, reqs...)
		var txn *icebergtable.Transaction
		layoutChanges := false
		if layout != nil {
			staged := fresh
			if mode == WriteModeFullLoad {
				if txn, staged, err = layout.Stage(fresh); err != nil {
					return err
				}
			}
			if err := layout.check(staged); err != nil {
				return err
			}
			spec, orderIDs, orderID := staged.Spec(), part.SortOrderIDs, staged.Metadata().DefaultSortOrder()
			if builtSpec == nil || !builtSpec.Equals(spec) || builtOrder != orderID {
				if tuples, err = layout.tuplesUnder(spec, part.Tuples); err != nil {
					return err
				}
				if layout.DeclaresOrder {
					orderIDs = slices.Clone(orderIDs)
					for i, id := range orderIDs {
						if id != 0 {
							orderIDs[i] = orderID
						}
					}
				}
				if dataFiles, builders, err = buildDataFiles(ctx, fresh, fresh.Schema(), spec, dataPaths, tuples, orderIDs, part.EqualityIDs); err != nil {
					return err
				}
				builtSpec, builtOrder = &spec, orderID
			}
			if fresh.Metadata().Version() >= 3 {
				rows, rowBuilders, _ := part.split(dataFiles, builders)
				assignFirstRowIDs(rowBuilders, rows, fresh.Metadata().NextRowID())
			}
			layoutChanges = spec.ID() != fresh.Metadata().DefaultPartitionSpec() || orderID != fresh.Metadata().DefaultSortOrder()
			result.LayoutChanged = unknown != nil && result.LayoutChanged || layoutChanges
		} else if part != nil {
			if fresh.Metadata().DefaultPartitionSpec() != part.SpecID {
				return specIDChanged(part.SpecID, fresh)
			}
			if fresh.Metadata().Version() >= 3 {
				if n := fresh.Properties().GetUInt64(icebergtable.CommitNumRetriesKey, icebergtable.CommitNumRetriesDefault); n > 0 && !flatSpec(fresh) {
					return fmt.Errorf("table %v has %s=%d: this v3 commit assigns explicit first_row_ids, which iceberg-go's internal retry does not re-base; set it to 0",
						ident, icebergtable.CommitNumRetriesKey, n)
				}
				rows, rowBuilders, _ := part.split(dataFiles, builders)
				assignFirstRowIDs(rowBuilders, rows, fresh.Metadata().NextRowID())
			}
		}
		noFiles := len(dataPaths)+len(oldData)+len(oldDeletes) == 0
		if noFiles && !layoutChanges && idempotencyKey == "" {
			return nil
		}
		if mode == WriteModeReplacePartitions {
			// All files of such a table have the same tuple, so the commit
			// would replace the whole table.
			if spec := fresh.Spec(); spec.IsUnpartitioned() {
				return notApplicable("CommitTableFiles: %s needs a partitioned table; %v is unpartitioned (spec id %d)", mode, ident, spec.ID())
			}
			data, deletes, err := currentSnapshotFiles(ctx, fresh)
			if err != nil {
				return fmt.Errorf("list current snapshot files: %w", err)
			}
			if oldData, oldDeletes, err = filesOfPartitions(fresh.Spec(), tuples, data, deletes); err != nil {
				return err
			}
			// Such as one of the whole table that only applied to the replaced files.
			dead, err := deadDeletes(ctx, fresh, filePaths(oldData))
			if err != nil {
				return fmt.Errorf("list delete files: %w", err)
			}
			known := make(map[deleteID]bool, len(oldDeletes))
			for _, df := range oldDeletes {
				known[deleteIDOf(df)] = true
			}
			for _, df := range dead {
				if !known[deleteIDOf(df)] {
					oldDeletes = append(oldDeletes, df)
				}
			}
		}
		if txn == nil {
			txn = fresh.NewTransaction()
		}
		switch mode {
		case WriteModeAppend:
			if part != nil {
				if err := txn.AddDataFiles(ctx, dataFiles, props); err != nil {
					return err
				}
			} else if err := txnAddFiles(ctx, txn, dataPaths, props); err != nil {
				return err
			}
		case WriteModeUpsert:
			rows, rowBuilders, deletes := part.split(dataFiles, builders)
			if conds.rewriter != nil {
				if err := cow.stage(ctx, fresh, txn, rows, rowBuilders, deletes, props); err != nil {
					return err
				}
				break
			}
			if err := stageUpsert(ctx, fresh, txn, rows, deletes, props); err != nil {
				return err
			}
		case WriteModeReplacePartitions:
			if err := txn.ReplaceFiles(ctx, oldData, dataFiles, oldDeletes, props); err != nil {
				return err
			}
		case WriteModeFullLoad:
			if noFiles {
				if idempotencyKey != "" {
					if err := addEmptySnapshot(ctx, txn, props); err != nil {
						return err
					}
				}
				break
			}
			if part != nil || len(dataPaths) == 0 {
				if err := txn.ReplaceFiles(ctx, oldData, dataFiles, oldDeletes, props); err != nil {
					return err
				}
				break
			}
			oldPaths := make([]string, len(oldData))
			for i, df := range oldData {
				oldPaths[i] = df.FilePath()
			}
			if err := txn.ReplaceDataFiles(ctx, oldPaths, dataPaths, props); err != nil {
				return err
			}
		}
		if conds.before != nil {
			if err := conds.before(ctx); err != nil {
				return fmt.Errorf("the commit was not sent: %w", err)
			}
		}
		committed, err := txn.Commit(ctx)
		if err != nil {
			if catalogwriter.IsCommitStateUnknown(err) {
				unknown = err
			}
			return err
		}
		result.SnapshotIDAfter = snapshotIDOrEmpty(committed)
		return nil
	})
	if runErr != nil {
		if errors.Is(runErr, errIdempotencyHit) {
			result.IdempotencyHit = true
			return &result, nil // success-zero, SnapshotIDAfter populated
		}
		if unknown != nil && idempotencyKey != "" {
			if tbl, err := cat.LoadTable(ctx, ident); err == nil {
				if sid := findSnapshotByCommitKey(tbl, idempotencyKey); sid != "" {
					result.SnapshotIDAfter, result.IdempotencyHit = sid, true
					return &result, nil
				}
			}
			if !catalogwriter.IsCommitStateUnknown(runErr) {
				runErr = fmt.Errorf("%w; then: %w", unknown, runErr)
			}
			return nil, runErr
		}
		return nil, missingFile(ctx, tbl, dataPaths, runErr)
	}
	return &result, nil
}

// findSnapshotByCommitKey scans ALL snapshots newest-to-oldest for a
// matching "datuplet.commit-key" summary value. Returns the snapshot ID
// (decimal string) or "". Full scan — no windowing. POC tables have few
// snapshots; bound it later if it ever becomes hot.
func findSnapshotByCommitKey(tbl *icebergtable.Table, key string) string {
	if s := snapshotByCommitKey(tbl, key); s != nil {
		return fmt.Sprintf("%d", s.SnapshotID)
	}
	return ""
}

// snapshotByCommitKey is findSnapshotByCommitKey returning the snapshot.
func snapshotByCommitKey(tbl *icebergtable.Table, key string) *icebergtable.Snapshot {
	snaps := tbl.Metadata().Snapshots()
	for i := len(snaps) - 1; i >= 0; i-- {
		s := snaps[i]
		if s.Summary != nil && s.Summary.Properties != nil && s.Summary.Properties["datuplet.commit-key"] == key {
			return &s
		}
	}
	return nil
}

// readManifestFromTableFS reads the per-table files.json blob via the
// table's iceberg-go FS handle (so the read uses lakekeeper-vended
// STS creds, mirroring the writer side). Returns ErrManifestMissing
// when the file is proven to be absent (isGone). Returns
// ErrManifestEmpty when the manifest's DataPaths slice is empty after
// v1→v2 migration.
func readManifestFromTableFS(ctx context.Context, tbl *icebergtable.Table, manifestPath string) (*filesManifest, error) {
	if tbl == nil {
		return nil, errors.New("readManifestFromTableFS: nil table")
	}
	if manifestPath == "" {
		return nil, errors.New("readManifestFromTableFS: empty manifestPath")
	}
	fs, err := tbl.FS(ctx)
	if err != nil {
		return nil, fmt.Errorf("open table FS: %w", err)
	}
	rdr, err := fs.Open(manifestPath)
	if err != nil {
		if isGone(ctx, fs, manifestPath, err) {
			return nil, ErrManifestMissing
		}
		return nil, fmt.Errorf("open manifest %s: %w", manifestPath, err)
	}
	defer rdr.Close()
	body, err := io.ReadAll(io.LimitReader(rdr, maxFilesManifestBytes))
	if err != nil {
		return nil, fmt.Errorf("read manifest body: %w", err)
	}
	return parseFilesManifest(body)
}

// parseFilesManifest decodes the bytes into a v2-shaped filesManifest,
// auto-migrating v1 (`paths`) to v2 (`data_paths`).
// Returns ErrManifestEmpty when the resulting DataPaths is empty so
// the caller can short-circuit to success-zero.
func parseFilesManifest(body []byte) (*filesManifest, error) {
	m := &filesManifest{}
	if err := json.Unmarshal(body, m); err != nil {
		return nil, fmt.Errorf("decode files manifest: %w", err)
	}
	// v1 → v2 migration: SchemaVersion absent (==0) and Paths populated
	// → copy Paths into DataPaths so the rest of the function sees only
	// the v2 shape. This is a no-op for v2 manifests where Paths is
	// already absent.
	if m.SchemaVersion == 0 && len(m.Paths) > 0 && len(m.DataPaths) == 0 {
		m.DataPaths = m.Paths
	}
	if len(m.DataPaths) == 0 {
		return nil, ErrManifestEmpty
	}
	return m, nil
}

// flatSpec reports whether tbl's current spec has no fields.
func flatSpec(tbl *icebergtable.Table) bool {
	spec := tbl.Spec()
	return spec.NumFields() == 0
}

// buildDataFiles builds the DataFile of each path, which the commit attempts
// share while spec stays the same: metrics from the file's footer, read by sc,
// the schema of the files
// (table.FileToDataFile with the unpartitioned spec, as AddFiles computes them)
// plus the file's explicit tuple under spec. Tuples are never
// inferred from statistics (FileToDataFile panics for bucket; truncated
// string bounds are unsafe). The builders are returned too: Build returns the
// builder's own DataFile, so a v3 commit sets first_row_id on each attempt.
func buildDataFiles(ctx context.Context, tbl *icebergtable.Table, sc *iceberg.Schema, spec iceberg.PartitionSpec, paths []string, tuples []map[int]any, sortOrderIDs []int, equalityIDs [][]int) ([]iceberg.DataFile, []*iceberg.DataFileBuilder, error) {
	if len(tuples) != len(paths) {
		return nil, nil, fmt.Errorf("CommitTableFiles: %d partition tuples for %d files", len(tuples), len(paths))
	}
	for i, tuple := range tuples {
		if err := checkTuple(spec, tuple); err != nil {
			return nil, nil, fmt.Errorf("data file %s: %w", paths[i], err)
		}
	}
	if sortOrderIDs != nil && len(sortOrderIDs) != len(paths) {
		return nil, nil, fmt.Errorf("CommitTableFiles: %d sort order ids for %d files", len(sortOrderIDs), len(paths))
	}
	fs, err := tbl.FS(ctx)
	if err != nil {
		return nil, nil, fmt.Errorf("open table FS: %w", err)
	}
	props := iceberg.Properties{}
	for k, v := range tbl.Properties() {
		props[k] = v
	}
	if _, ok := props[icebergtable.DefaultNameMappingKey]; !ok {
		// As AddFiles: footers without field ids map by name.
		m, err := json.Marshal(sc.NameMapping())
		if err != nil {
			return nil, nil, err
		}
		props[icebergtable.DefaultNameMappingKey] = string(m)
	}
	logical := partitionLogicalTypes(spec, sc)

	out := make([]iceberg.DataFile, len(paths))
	builders := make([]*iceberg.DataFileBuilder, len(paths))
	errs := make([]error, len(paths))
	sem := make(chan struct{}, runtime.GOMAXPROCS(0))
	var wg sync.WaitGroup
	for i, path := range paths {
		wg.Add(1)
		sem <- struct{}{}
		go func() {
			defer func() { <-sem; wg.Done() }()
			content, columns := iceberg.EntryContentData, sc
			var key []int
			if equalityIDs != nil && equalityIDs[i] != nil {
				content, key = iceberg.EntryContentEqDeletes, equalityIDs[i]
				if columns, errs[i] = keySchema(sc, key); errs[i] != nil {
					return
				}
			}
			stats, size, err := footerMetrics(ctx, fs, path, columns, props, key...)
			if err != nil {
				errs[i] = fmt.Errorf("read footer of %s: %w", path, err)
				return
			}
			b, err := iceberg.NewDataFileBuilder(spec, content, path, iceberg.ParquetFile,
				tuples[i], logical, nil, stats.Count(), size)
			if err != nil {
				errs[i] = fmt.Errorf("data file %s: %w", path, err)
				return
			}
			if lb := stats.LowerBoundValues(); len(lb) > 0 {
				b.LowerBoundValues(lb)
			}
			if ub := stats.UpperBoundValues(); len(ub) > 0 {
				b.UpperBoundValues(ub)
			}
			b.ColumnSizes(stats.ColumnSizes()).ValueCounts(stats.ValueCounts()).
				NullValueCounts(stats.NullValueCounts()).NaNValueCounts(stats.NaNValueCounts()).
				SplitOffsets(stats.SplitOffsets())
			if key != nil {
				b.EqualityFieldIDs(key)
			}
			if sortOrderIDs != nil && sortOrderIDs[i] != 0 {
				b.SortOrderID(sortOrderIDs[i])
			}
			out[i] = b.Build()
			builders[i] = b
		}()
	}
	wg.Wait()
	if err := errors.Join(errs...); err != nil {
		return nil, nil, err
	}
	return out, builders, nil
}

// footerMetrics returns table.FileToDataFile's metrics (unpartitioned spec)
// for the Parquet file at path, computed over its non-empty row groups only,
// and the file's size. A 0-row row group (the gateway's partitioned writer
// can end a file with one after a budget flush) has no column statistics,
// and iceberg-go would then drop every column's bounds and null counts for
// the whole file. The footer is read once; FileToDataFile runs on a copy of
// it, without the empty row groups, served from memory. key is set for an equality
// delete file: its columns must carry these field ids.
func footerMetrics(ctx context.Context, fs iceio.IO, path string, sc *iceberg.Schema, props iceberg.Properties, key ...int) (df iceberg.DataFile, size int64, err error) {
	// A malformed footer must fail this file, never the commit worker.
	defer func() {
		if r := recover(); r != nil {
			df, size, err = nil, 0, fmt.Errorf("parquet footer: %v", r)
		}
	}()
	f, err := fs.Open(path)
	if err != nil {
		return nil, 0, err
	}
	// Closed once, also when the reader constructor panics (the reader's
	// Close only closes f).
	defer f.Close()
	rdr, err := file.NewParquetReader(f)
	if err != nil {
		return nil, 0, err
	}
	md := rdr.MetaData()
	// An encrypted file with a plaintext footer opens without keys; its
	// footer cannot be re-serialized without an encryptor.
	if md.IsSetEncryptionAlgorithm() || md.FileDecryptor != nil {
		return nil, 0, errors.New("unsupported encrypted parquet file")
	}
	if len(key) > 0 {
		if err := checkFieldIDs(md.Schema, key); err != nil {
			return nil, 0, err
		}
	}
	size = md.GetSourceFileSize()
	keep := make([]int, 0, md.NumRowGroups())
	for i := 0; i < md.NumRowGroups(); i++ {
		if md.RowGroup(i).NumRows() > 0 {
			keep = append(keep, i)
		}
	}
	if len(keep) < md.NumRowGroups() {
		if md, err = md.Subset(keep); err != nil {
			return nil, 0, err
		}
	}
	var footer bytes.Buffer
	footer.WriteString("PAR1")
	n, err := md.WriteTo(&footer, nil)
	if err != nil {
		return nil, 0, fmt.Errorf("serialize footer: %w", err)
	}
	footer.Write(binary.LittleEndian.AppendUint32(nil, uint32(n)))
	footer.WriteString("PAR1")
	stats, err := icebergtable.FileToDataFile(ctx, footerIO{path: path, data: footer.Bytes()}, path, sc, *iceberg.UnpartitionedSpec, 0, props)
	if err != nil {
		return nil, 0, err
	}
	return stats, size, nil
}

// footerIO serves one Parquet footer (no column data) as the file at path;
// FileToDataFile reads nothing else.
type footerIO struct {
	path string
	data []byte
}

func (o footerIO) Open(name string) (iceio.File, error) {
	if name != o.path {
		return nil, &iofs.PathError{Op: "open", Path: name, Err: iofs.ErrNotExist}
	}
	return &footerFile{Reader: bytes.NewReader(o.data), name: name, size: int64(len(o.data))}, nil
}

func (o footerIO) Remove(name string) error {
	return &iofs.PathError{Op: "remove", Path: name, Err: iofs.ErrPermission}
}

type footerFile struct {
	*bytes.Reader
	name string
	size int64
}

func (f *footerFile) Stat() (iofs.FileInfo, error) { return footerInfo{f.name, f.size}, nil }
func (f *footerFile) Close() error                 { return nil }

type footerInfo struct {
	name string
	size int64
}

func (i footerInfo) Name() string        { return i.name }
func (i footerInfo) Size() int64         { return i.size }
func (i footerInfo) Mode() iofs.FileMode { return 0o444 }
func (i footerInfo) ModTime() time.Time  { return time.Time{} }
func (i footerInfo) IsDir() bool         { return false }
func (i footerInfo) Sys() any            { return nil }

// partitionLogicalTypes maps each partition field whose result type is
// encoded as an Avro logical type to that type, as iceberg-go's own
// DataFile construction does.
func partitionLogicalTypes(spec iceberg.PartitionSpec, sc *iceberg.Schema) map[int]string {
	out := map[int]string{}
	for _, f := range spec.Fields() {
		src, ok := sc.FindFieldByID(f.SourceID())
		if !ok {
			continue
		}
		switch f.Transform.ResultType(src.Type).(type) {
		case iceberg.DateType:
			out[f.FieldID] = "date"
		case iceberg.TimeType:
			out[f.FieldID] = "time-micros"
		case iceberg.TimestampType, iceberg.TimestampTzType:
			out[f.FieldID] = "timestamp-micros"
		case iceberg.DecimalType:
			out[f.FieldID] = "decimal"
		case iceberg.UUIDType:
			out[f.FieldID] = "uuid"
		}
	}
	return out
}

// currentSnapshotFiles returns the live data files and the live delete files
// (position, equality, deletion vectors) of the table's current snapshot:
// what FULL_LOAD replaces, and REPLACE_PARTITIONS selects from.
//
// Returns none when the table has no current snapshot (initial FULL_LOAD
// into a fresh table) — iceberg-go's ReplaceDataFiles / ReplaceFiles handle
// the empty-delete + non-empty-add case by delegating to an append.
func currentSnapshotFiles(ctx context.Context, tbl *icebergtable.Table) (data, deletes []iceberg.DataFile, err error) {
	if tbl == nil {
		return nil, nil, errors.New("currentSnapshotFiles: nil table")
	}
	entries, err := currentSnapshotEntries(ctx, tbl)
	if err != nil {
		return nil, nil, err
	}
	for _, entry := range entries {
		if df := entry.DataFile(); df.ContentType() == iceberg.EntryContentData {
			data = append(data, df)
		} else {
			deletes = append(deletes, df)
		}
	}
	return data, deletes, nil
}

// currentSnapshotEntries returns the live manifest entries of the table's
// current snapshot, none when it has no snapshot.
func currentSnapshotEntries(ctx context.Context, tbl *icebergtable.Table) ([]iceberg.ManifestEntry, error) {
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
	var out []iceberg.ManifestEntry
	for _, mf := range manifests {
		// discardDeleted=true: skip manifest entries marked DELETED so a
		// previous overwrite-style commit's tombstones don't get
		// surfaced as live data files. Mirrors iceberg-go's own
		// existingManifests() walk in snapshot_producers.go.
		entries, err := mf.FetchEntries(fs, true)
		if err != nil {
			return nil, fmt.Errorf("fetch manifest entries: %w", err)
		}
		out = append(out, entries...)
	}
	return out, nil
}

// snapshotIDOrEmpty returns the table's current snapshot ID as a
// decimal string, or "" when the table has no current snapshot.
func snapshotIDOrEmpty(tbl *icebergtable.Table) string {
	if tbl == nil {
		return ""
	}
	if s := tbl.CurrentSnapshot(); s != nil {
		return fmt.Sprintf("%d", s.SnapshotID)
	}
	return ""
}
