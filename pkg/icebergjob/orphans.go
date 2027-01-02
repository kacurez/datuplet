package icebergjob

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"strings"
	"sync/atomic"
	"time"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/io/gocloud/blobfs"
	icebergtable "github.com/apache/iceberg-go/table"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"gocloud.dev/gcerrors"
)

const (
	OrphanDeleted     = "DELETED"
	OrphanNothingToDo = "NOTHING_TO_DO"
	OrphanDryRun      = "DRY_RUN"

	orphanDeleteConcurrency = 8
	maxReportedDeleteErrors = 10
)

// DeleteTableOrphanFiles loads ident and deletes its orphan files; see
// DeleteOrphansOnTable.
func DeleteTableOrphanFiles(ctx context.Context, cat catalog.Catalog, ident icebergtable.Identifier, opts OrphanOpts) (*OrphanResult, error) {
	tbl, err := cat.LoadTable(ctx, ident)
	if err != nil {
		return nil, fmt.Errorf("DeleteTableOrphanFiles %v: load table: %w", ident, err)
	}
	res, err := DeleteOrphansOnTable(ctx, tbl, opts)
	if err != nil {
		return nil, fmt.Errorf("DeleteTableOrphanFiles %v: %w", ident, err)
	}
	return res, nil
}

// DeleteOrphansOnTable deletes files under the table's own location that no
// metadata references and that are older than opts.OlderThan.
//
// Nothing is deleted when: gc.enabled is false (ErrRefused); the plan holds
// more than opts.MaxFiles files (ErrRefused with the count); a planned path is
// not literally under the table location (prefix check, ErrRefused); a planned
// path is referenced by table metadata, compared by object key (live-file
// guard, ErrRefused); the S3 object of a planned or a referenced path cannot be
// told (objectNames); opts.DryRun is set (DRY_RUN); or ctx is done before the
// delete. iceberg-go plans with PrefixMismatchError, and the delete runs
// exactly that plan. A partial delete returns an error carrying the counts;
// re-running is safe.
func DeleteOrphansOnTable(ctx context.Context, tbl *icebergtable.Table, opts OrphanOpts) (*OrphanResult, error) {
	start := time.Now()
	if opts.OlderThan <= 0 || opts.MaxFiles < 1 {
		return nil, fmt.Errorf("orphan cleanup: older-than must be > 0 and max-files >= 1 (got %s, %d)", opts.OlderThan, opts.MaxFiles)
	}
	if v, ok := tbl.Properties()[icebergtable.GCEnabledKey]; ok && !strings.EqualFold(v, "true") {
		return nil, fmt.Errorf("%w: table has gc.enabled=%s", ErrRefused, v)
	}

	plan, err := tbl.PlanOrphanFiles(ctx, icebergtable.WithFilesOlderThan(opts.OlderThan))
	if err != nil {
		return nil, fmt.Errorf("plan orphan files: %w", err)
	}
	planned := plan.Files()
	res := &OrphanResult{OrphanFiles: len(planned), OrphanBytes: plan.TotalSizeBytes()}
	if len(planned) == 0 {
		res.Status = OrphanNothingToDo
		res.Duration = time.Since(start)
		return res, nil
	}
	if len(planned) > opts.MaxFiles {
		return nil, fmt.Errorf("%w: %d orphan files exceed max_files %d; nothing deleted", ErrRefused, len(planned), opts.MaxFiles)
	}

	if err := prefixCheck(planned, tbl.Location()); err != nil {
		return nil, err
	}
	live, err := liveFiles(ctx, tbl)
	if err != nil {
		return nil, fmt.Errorf("deleted 0 of %d orphan files: live files: %w", len(planned), err)
	}
	fsys, err := tbl.FS(ctx)
	if err != nil {
		return nil, fmt.Errorf("table io: %w", err)
	}
	nameOf := orphanNames(ctx, fsys)
	names := make([]string, len(planned))
	for i, p := range planned {
		if names[i], err = nameOf(p); err != nil {
			return nil, fmt.Errorf("deleted 0 of %d orphan files: planned orphan %s: %w", len(planned), p, err)
		}
	}
	if err := liveFileGuard(names, live); err != nil {
		return nil, err
	}

	if opts.DryRun {
		res.Status = OrphanDryRun
		res.Duration = time.Since(start)
		return res, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("cancelled before deleting %d orphan files: %w", len(planned), err)
	}

	var deleted atomic.Int64
	_, err = tbl.ExecuteOrphanCleanup(ctx, plan,
		icebergtable.WithCleanupMaxConcurrency(orphanDeleteConcurrency),
		icebergtable.WithDeleteFunc(func(p string) error {
			if err := removeFile(ctx, fsys, p); err != nil {
				return err
			}
			deleted.Add(1)
			return nil
		}))
	res.FilesDeleted = int(deleted.Load())
	if err != nil {
		return nil, fmt.Errorf("deleted %d of %d orphan files: %w", res.FilesDeleted, len(planned), capErrors(err, maxReportedDeleteErrors))
	}
	res.Status = OrphanDeleted
	res.Duration = time.Since(start)
	return res, nil
}

// capErrors keeps the first n errors of the joined delete error inside err
// and summarises the rest, so a mass delete failure stays a short status
// message.
func capErrors(err error, n int) error {
	for e := err; e != nil; e = errors.Unwrap(e) {
		j, ok := e.(interface{ Unwrap() []error })
		if !ok {
			continue
		}
		errs := j.Unwrap()
		if len(errs) <= n {
			return err
		}
		return fmt.Errorf("%w; and %d more errors", errors.Join(errs[:n]...), len(errs)-n)
	}
	return err
}

// objectKey reduces a storage path to its object key: it strips
// "scheme://authority/" and any leading "/", so the same object compares
// equal however a listing spells it (s3://, s3a://, gs://, bare key).
func objectKey(p string) string {
	if _, rest, ok := strings.Cut(p, "://"); ok {
		if _, key, ok := strings.Cut(rest, "/"); ok {
			p = key
		} else {
			p = ""
		}
	}
	return strings.TrimLeft(p, "/")
}

// liveFiles reads, independently of the orphan planner, the object keys of
// every file the table metadata references: the current metadata file, every
// metadata-log entry, statistics and partition-statistics files, and for
// every retained snapshot its manifest list, its manifests and every
// non-DELETED entry (data and delete files). It is an error when the object of
// one of them cannot be told (objectNames).
func liveFiles(ctx context.Context, tbl *icebergtable.Table) (map[string]struct{}, error) {
	md := tbl.Metadata()
	fsys, err := tbl.FS(ctx)
	if err != nil {
		return nil, fmt.Errorf("table io: %w", err)
	}
	paths := map[string]struct{}{tbl.MetadataLocation(): {}}
	for e := range md.PreviousFiles() {
		paths[e.MetadataFile] = struct{}{}
	}
	for sf := range md.Statistics() {
		if sf.StatisticsPath != "" {
			paths[sf.StatisticsPath] = struct{}{}
		}
	}
	for sf := range md.PartitionStatistics() {
		if sf.StatisticsPath != "" {
			paths[sf.StatisticsPath] = struct{}{}
		}
	}
	seen := map[string]struct{}{}
	for _, snap := range md.Snapshots() {
		if snap.ManifestList != "" {
			paths[snap.ManifestList] = struct{}{}
		}
		mfs, err := snap.Manifests(fsys)
		if err != nil {
			return nil, fmt.Errorf("snapshot %d manifests: %w", snap.SnapshotID, err)
		}
		for _, m := range mfs {
			if _, ok := seen[m.FilePath()]; ok {
				continue
			}
			seen[m.FilePath()] = struct{}{}
			paths[m.FilePath()] = struct{}{}
			for e, err := range m.Entries(fsys, false) {
				if err != nil {
					return nil, fmt.Errorf("read manifest %s: %w", m.FilePath(), err)
				}
				if e.Status() != iceberg.EntryStatusDELETED {
					paths[e.DataFile().FilePath()] = struct{}{}
				}
			}
		}
	}
	nameOf := orphanNames(ctx, fsys)
	live := make(map[string]struct{}, len(paths))
	for p := range paths {
		name, err := nameOf(p)
		if err != nil {
			return nil, fmt.Errorf("referenced file %s: %w", p, err)
		}
		live[name] = struct{}{}
	}
	return live, nil
}

// prefixCheck refuses a plan with any path that does not literally start
// with the table location plus "/". Listings that respell paths (bare keys,
// bucket/key, another scheme, percent-encoding, interior "//") or reach a
// sibling table whose location shares the prefix string all fail here.
// Outside S3, where objectNames resolves them, this check is the only defence
// against `bucket/key` spellings, which objectKey does not normalise. Do not
// relax it without extending objectKey.
func prefixCheck(planned []string, location string) error {
	prefix := strings.TrimSuffix(location, "/") + "/"
	for _, p := range planned {
		if !strings.HasPrefix(p, prefix) {
			return fmt.Errorf("%w: prefix check: planned orphan %s is not under table location %s; nothing deleted", ErrRefused, p, prefix)
		}
	}
	return nil
}

// orphanNames is objectNames for the guards of orphan cleanup. A key that S3
// resolved is compared as it is: it may itself hold "://". Elsewhere the path
// is reduced with objectKey.
func orphanNames(ctx context.Context, fsys iceio.IO) func(path string) (string, error) {
	nameOf := objectNames(ctx, fsys)
	var client *s3.Client
	blobs, ok := fsys.(*blobfs.FileIO)
	onS3 := ok && blobs.As(&client)
	return func(path string) (string, error) {
		name, err := nameOf(path)
		if err != nil || onS3 {
			return name, err
		}
		return objectKey(name), nil
	}
}

// liveFileGuard refuses a plan that names any live file. planned and live must
// both hold the names of orphanNames.
func liveFileGuard(planned []string, live map[string]struct{}) error {
	for _, p := range planned {
		if _, ok := live[p]; ok {
			return fmt.Errorf("%w: live-file guard: planned orphan %s is referenced by table metadata; nothing deleted", ErrRefused, p)
		}
	}
	return nil
}

// isNotFound reports whether a Remove error means the object is already gone
// (local/S3 fs.ErrNotExist or a gocloud NotFound from gcsIO).
func isNotFound(err error) bool {
	return errors.Is(err, fs.ErrNotExist) || gcerrors.Code(err) == gcerrors.NotFound
}
