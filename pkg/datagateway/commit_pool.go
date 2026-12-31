// Package datagateway — iceberg-commit worker pool (RFC 021).
//
// The session Commit runs its jobs, one per table, with Run. At most Workers
// commits run at a time; the others wait for a free worker and never start
// once the Commit's ctx or the pool is cancelled. A commit in flight cannot be
// recalled: it runs on the pool's context, and Run waits for it.
package datagateway

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"strings"
	"time"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	icebergtable "github.com/apache/iceberg-go/table"
	"github.com/google/uuid"

	"github.com/datuplet/datuplet/pkg/catalogwriter"
	"github.com/datuplet/datuplet/pkg/icebergjob"
	"github.com/datuplet/datuplet/pkg/pipeline/iospec"
)

// commitGrace is how long a cancelled Commit, and Close, wait for the commits
// in flight.
const commitGrace = 30 * time.Second

// Time one commit may take, all its catalog and storage requests and conflict
// retries together: default and the bounds of DATUPLET_GATEWAY_COMMIT_TIMEOUT.
const (
	defaultCommitTimeout = 5 * time.Minute
	minCommitTimeout     = 10 * time.Second
	maxCommitTimeout     = time.Hour
	commitTimeoutEnv     = "DATUPLET_GATEWAY_COMMIT_TIMEOUT"
	// rewriteTimeout is the least time a copy-on-write upsert gets: its commit
	// rewrites data files, and one that never ends in time could never be made.
	rewriteTimeout = 30 * time.Minute
)

// commitTimeoutFromEnv reads DATUPLET_GATEWAY_COMMIT_TIMEOUT: a Go duration in
// 10s-1h; unset means the default, anything else the default and a warning.
func commitTimeoutFromEnv() time.Duration {
	v := strings.TrimSpace(os.Getenv(commitTimeoutEnv))
	if v == "" {
		return defaultCommitTimeout
	}
	d, err := time.ParseDuration(v)
	if err != nil || d < minCommitTimeout || d > maxCommitTimeout {
		log.Printf("warning: %s=%q is not a duration in %s-%s; using %s", commitTimeoutEnv, v, minCommitTimeout, maxCommitTimeout, defaultCommitTimeout)
		return defaultCommitTimeout
	}
	return d
}

// errCommitUnknown is the result of a commit that was cancelled in flight,
// outlived the grace or its timeout, or that the catalog answered with a 5xx
// without the table showing it afterwards: the catalog may have made it.
var errCommitUnknown = errors.New("the outcome of the commit is unknown")

// CommitJob is the one commit of a physical table. It is made from the table's
// intent alone (see commitJobs).
type CommitJob struct {
	Namespace, Table string
	TableUUID        uuid.UUID
	SchemaID         int // the table's schema the files were written for
	Mode             icebergjob.WriteMode
	Strategy         string   // of an upsert
	DataPaths        []string // with the key files of an upsert
	Rows             int64    // of the data files
	// Partition carries the files' spec id, per-file tuples (parallel to
	// DataPaths) for a partitioned table, the files' sort order ids, the
	// equality ids of key files and the
	// layout an output declares; nil without files and a declared layout.
	Partition *icebergjob.PartitionedFiles
	// Key is the commit key: a snapshot of the table that carries it is this
	// commit.
	Key string
	// Props are added to the snapshot summary.
	Props iceberg.Properties
	// Before, if set, is asked right before every attempt's commit; an error
	// keeps it from being made.
	Before func(context.Context) error
}

type CommitResult struct {
	Namespace, Table                  string
	Err                               error
	SnapshotIDBefore, SnapshotIDAfter string
	DataFilesAdded                    int
	LayoutChanged                     bool
	IdempotencyHit                    bool
	Duration                          time.Duration
}

// CommitFunc is the test seam (prod adapter calls icebergjob.CommitTableFiles).
type CommitFunc func(ctx context.Context, cat catalog.Catalog, job CommitJob) (*icebergjob.CommitResult, error)

type CommitPoolConfig struct {
	Workers   int           // <=0 → 4
	Grace     time.Duration // <=0 → commitGrace
	Timeout   time.Duration // of one commit; <=0 → defaultCommitTimeout
	CatalogFn func(ctx context.Context) (catalog.Catalog, error)
	CommitFn  CommitFunc
}

type CommitPool struct {
	cfg    CommitPoolConfig
	ctx    context.Context
	cancel context.CancelFunc
	// workers holds one element per commit in flight.
	workers chan struct{}
}

func NewCommitPool(cfg CommitPoolConfig) *CommitPool {
	if cfg.Workers <= 0 {
		cfg.Workers = 4
	}
	if cfg.Grace <= 0 {
		cfg.Grace = commitGrace
	}
	if cfg.Timeout <= 0 {
		cfg.Timeout = defaultCommitTimeout
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &CommitPool{cfg: cfg, ctx: ctx, cancel: cancel, workers: make(chan struct{}, cfg.Workers)}
}

// Run commits jobs and returns one result per job, in order. It blocks until
// every commit has ended. Cancelling ctx or the pool keeps the jobs that wait
// for a worker from starting, and bounds the wait for those in flight to the
// grace; one that takes longer fails with errCommitUnknown.
func (p *CommitPool) Run(ctx context.Context, jobs []CommitJob) []CommitResult {
	commitQueueDepth.Add(float64(len(jobs)))
	type outcome struct {
		job    int
		result CommitResult
	}
	ended := make(chan outcome, len(jobs)) // never blocks a commit that outlives Run
	results := make([]CommitResult, len(jobs))
	inFlight := 0
	for i, j := range jobs {
		results[i] = CommitResult{Namespace: j.Namespace, Table: j.Table, Err: errCommitUnknown}
		if err := p.acquireWorker(ctx); err != nil {
			results[i].Err = fmt.Errorf("the commit was not started: %w", err)
			commitQueueDepth.Dec()
			continue
		}
		inFlight++
		go func() {
			r := p.commit(ctx, j)
			<-p.workers
			commitQueueDepth.Dec()
			ended <- outcome{i, r}
		}()
	}

	ctxDone, poolDone := ctx.Done(), p.ctx.Done()
	var expired <-chan time.Time
	for inFlight > 0 {
		select {
		case o := <-ended:
			results[o.job] = o.result
			inFlight--
			continue
		case <-expired:
			return results
		case <-ctxDone:
		case <-poolDone:
		}
		ctxDone, poolDone = nil, nil
		expired = time.After(p.cfg.Grace)
	}
	return results
}

// acquireWorker blocks until a worker is free, or no commit may start any more.
func (p *CommitPool) acquireWorker(ctx context.Context) error {
	select {
	case p.workers <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	case <-p.ctx.Done():
		return p.ctx.Err()
	}
	// A worker can become free together with a cancel.
	if err := p.stopped(ctx); err != nil {
		<-p.workers
		return err
	}
	return nil
}

// stopped returns why a job of a Run with ctx must not start its commit.
func (p *CommitPool) stopped(ctx context.Context) error {
	return cmp.Or(ctx.Err(), p.ctx.Err())
}

func (p *CommitPool) commit(ctx context.Context, j CommitJob) CommitResult {
	start := time.Now()
	cr := CommitResult{Namespace: j.Namespace, Table: j.Table}

	// Not derived from ctx: a cancelled Commit waits for the commits in flight.
	timeout := p.cfg.Timeout
	if j.Strategy == iospec.StrategyCopyOnWrite {
		timeout = max(timeout, rewriteTimeout)
	}
	jobCtx, cancel := context.WithTimeout(p.ctx, timeout)
	defer cancel()
	cat, err := p.cfg.CatalogFn(jobCtx)
	if err == nil {
		err = cmp.Or(p.stopped(ctx), jobCtx.Err()) // CatalogFn may have blocked
	}
	if err != nil {
		err = fmt.Errorf("the commit was not started: %w", err)
	}
	var res *icebergjob.CommitResult
	if err == nil {
		res, err = p.cfg.CommitFn(jobCtx, cat, j)
		if err != nil {
			// Its last request may have reached the catalog.
			switch {
			case errors.Is(jobCtx.Err(), context.DeadlineExceeded):
				err = fmt.Errorf("%w: it did not end within %s (%s): %w", errCommitUnknown, timeout, commitTimeoutEnv, err)
			case jobCtx.Err() != nil:
				err = fmt.Errorf("%w: it was cancelled: %w", errCommitUnknown, err)
			case catalogwriter.IsCommitStateUnknown(err):
				err = fmt.Errorf("%w: %w", errCommitUnknown, err)
			default:
				// The outcome is known, whatever becomes of this lookup. It
				// must not hold up a cancelled Commit.
				stop := context.AfterFunc(ctx, cancel)
				logCatalogSchemaOnMismatch(jobCtx, cat, j.Namespace, j.Table, err)
				stop()
			}
		}
	}
	cr.Duration = time.Since(start)
	if err != nil {
		cr.Err = err
	} else if res != nil {
		cr.SnapshotIDBefore = res.SnapshotIDBefore
		cr.SnapshotIDAfter = res.SnapshotIDAfter
		cr.DataFilesAdded = res.DataFilesAdded
		cr.LayoutChanged = res.LayoutChanged
		cr.IdempotencyHit = res.IdempotencyHit
	}
	mode := string(j.Mode)
	switch {
	case cr.Err != nil:
		commitErrors.WithLabelValues(classifyCommitError(cr.Err)).Inc()
		commitDuration.WithLabelValues(mode, "err").Observe(cr.Duration.Seconds())
	case cr.IdempotencyHit:
		commitIdempotencySkips.Inc()
		commitDuration.WithLabelValues(mode, "idempotent").Observe(cr.Duration.Seconds())
	default:
		commitDuration.WithLabelValues(mode, "ok").Observe(cr.Duration.Seconds())
	}
	return cr
}

// looksLikeSchemaMismatch reports whether a commit error is plausibly an
// Iceberg schema-compatibility rejection, so the extra catalog round-trip in
// logCatalogSchemaOnMismatch is only paid when it can actually help. Kept a
// text heuristic deliberately: iceberg-go returns these as plain errors with
// no distinguishable type, and being wrong here costs one logged line, not
// correctness.
func looksLikeSchemaMismatch(err error) bool {
	if err == nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	msg := strings.ToLower(err.Error())
	for _, needle := range []string{"schema", "field", "incompatible", "type mismatch"} {
		if strings.Contains(msg, needle) {
			return true
		}
	}
	return false
}

// logCatalogSchemaOnMismatch logs the table's CURRENT catalog schema when a
// commit fails in a way that looks like a schema conflict. Paired with the
// gateway's "writer schema:" line, this puts the emitted schema and the
// existing one in the same log stream — the two facts needed to diagnose the
// mismatch, which previously required pulling iceberg metadata out of object
// storage by hand.
//
// Strictly best-effort: every failure to fetch is swallowed, and the original
// commit error is never modified.
func logCatalogSchemaOnMismatch(ctx context.Context, cat catalog.Catalog, ns, table string, commitErr error) {
	if cat == nil || !looksLikeSchemaMismatch(commitErr) {
		return
	}
	// Bounded: this runs on a failure path, possibly during shutdown.
	lookupCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	tbl, err := cat.LoadTable(lookupCtx, icebergtable.Identifier{ns, table})
	if err != nil {
		log.Printf("commit failed for %s.%s and the existing schema could not be read for comparison: %v", ns, table, err)
		return
	}
	sch := tbl.Schema()
	if sch == nil {
		return
	}
	fields := sch.Fields()
	shown := fields
	if len(shown) > maxLoggedSchemaColumns {
		shown = shown[:maxLoggedSchemaColumns]
	}
	parts := make([]string, 0, len(shown))
	for _, f := range shown {
		null := "?"
		if f.Required {
			null = ""
		}
		parts = append(parts, fmt.Sprintf("%s:%s%s", f.Name, f.Type, null))
	}
	truncated := ""
	if len(fields) > len(shown) {
		truncated = fmt.Sprintf(", +%d more", len(fields)-len(shown))
	}
	log.Printf("existing catalog schema for %s.%s: columns=%d [%s%s] "+
		"(compare with the \"writer schema:\" line above; a type or required/nullable difference fails the commit)",
		ns, table, len(fields), strings.Join(parts, ", "), truncated)
}

// Cancel keeps further commits from starting and cancels the context of those
// in flight. Terminal: used at shutdown and on the cancel annotation.
func (p *CommitPool) Cancel() { p.cancel() }

// Drain waits until no commit is in flight, at most the grace. Call it after
// Cancel, which keeps new ones from starting.
func (p *CommitPool) Drain() {
	expired := time.After(p.cfg.Grace)
	for range p.cfg.Workers {
		select {
		case p.workers <- struct{}{}:
			defer func() { <-p.workers }()
		case <-expired:
			return
		}
	}
}
