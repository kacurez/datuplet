package datagateway

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/iceberg-go/catalog"
	icebergtable "github.com/apache/iceberg-go/table"

	"github.com/datuplet/datuplet/pkg/icebergjob"
)

func okCatalogFn(context.Context) (catalog.Catalog, error) { return nil, nil }

// testPool returns a pool whose commits run commit with the table's name.
func testPool(t *testing.T, workers int, commit func(ctx context.Context, table string) error) *CommitPool {
	t.Helper()
	p := NewCommitPool(CommitPoolConfig{Workers: workers, CatalogFn: okCatalogFn,
		CommitFn: func(ctx context.Context, _ catalog.Catalog, ident icebergtable.Identifier,
			paths []string, _ *icebergjob.PartitionedFiles, _ icebergjob.WriteMode, _ string) (*icebergjob.CommitResult, error) {
			if err := commit(ctx, ident[1]); err != nil {
				return nil, err
			}
			return &icebergjob.CommitResult{DataFilesAdded: len(paths), SnapshotIDAfter: "1"}, nil
		}})
	t.Cleanup(p.Cancel)
	return p
}

func poolJobs(tables ...string) []CommitJob {
	jobs := make([]CommitJob, len(tables))
	for i, table := range tables {
		jobs[i] = CommitJob{Namespace: "ns", Table: table, DataPaths: []string{"p"}, Mode: icebergjob.WriteModeAppend, RunID: "r"}
	}
	return jobs
}

// Any number of jobs is accepted, at most Workers run at once, and results
// come back in job order.
func TestCommitPool_RunBlocksForWorkers(t *testing.T) {
	var running, peak, n atomic.Int32
	pool := testPool(t, 2, func(_ context.Context, table string) error {
		if r := running.Add(1); r > peak.Load() {
			peak.Store(r)
		}
		defer running.Add(-1)
		n.Add(1)
		if table == "t7" {
			return errors.New("synthetic")
		}
		return nil
	})
	var tables []string
	for i := range 300 {
		tables = append(tables, fmt.Sprintf("t%d", i))
	}
	res := pool.Run(context.Background(), poolJobs(tables...))
	if len(res) != 300 || n.Load() != 300 || peak.Load() > 2 {
		t.Fatalf("results=%d commits=%d peak=%d, want 300/300/<=2", len(res), n.Load(), peak.Load())
	}
	for i, r := range res {
		if r.Table != tables[i] || (r.Err != nil) != (i == 7) {
			t.Errorf("result %d = %+v", i, r)
		}
	}
}

// Cancelling Run's ctx drops the jobs that wait for a worker, and Run still
// reports how the commit in flight ended.
func TestCommitPool_CancelledRun(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	var ran []string // one worker
	pool := testPool(t, 1, func(commitCtx context.Context, table string) error {
		ran = append(ran, table)
		cancel()
		return commitCtx.Err() // not cancelled with ctx
	})
	res := pool.Run(ctx, poolJobs("a", "b", "c"))
	if !slices.Equal(ran, []string{"a"}) || res[0].Err != nil {
		t.Errorf("ran %q, first result %+v; want only a, committed", ran, res[0])
	}
	for _, r := range res[1:] {
		if !errors.Is(r.Err, context.Canceled) {
			t.Errorf("result of a dropped job = %+v", r)
		}
	}
}

// A commit that outlives the grace of a cancelled Run is a failure.
func TestCommitPool_UnknownOutcomeFails(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	never := make(chan struct{})
	defer close(never)
	pool := testPool(t, 1, func(context.Context, string) error {
		cancel()
		<-never
		return nil
	})
	pool.cfg.Grace = 10 * time.Millisecond
	if res := pool.Run(ctx, poolJobs("a")); !errors.Is(res[0].Err, errCommitUnknown) {
		t.Errorf("result = %+v, want errCommitUnknown", res[0])
	}
	pool.Cancel()
	pool.Drain() // bounded too
}

// Cancel ends the commits in flight and keeps the others from starting, also
// when a worker becomes free at the same moment.
func TestCommitPool_Cancel(t *testing.T) {
	for range 50 {
		var n atomic.Int32
		var pool *CommitPool
		pool = testPool(t, 1, func(ctx context.Context, _ string) error {
			n.Add(1)
			pool.Cancel()
			<-ctx.Done()
			return ctx.Err()
		})
		for i, r := range pool.Run(context.Background(), poolJobs("a", "b", "c")) {
			if r.Err == nil || errors.Is(r.Err, errCommitUnknown) != (i == 0) {
				t.Errorf("job %s of a cancelled pool: %v; only the outcome of the one in flight is unknown", r.Table, r.Err)
			}
		}
		if res := pool.Run(context.Background(), poolJobs("d")); res[0].Err == nil {
			t.Error("Run after Cancel succeeded")
		}
		if n.Load() != 1 {
			t.Fatalf("%d commits started, want 1", n.Load())
		}
		pool.Drain()
	}
}

// The key does not depend on the order of the paths, and tells runs,
// components and path sets apart. Empty commits have no paths to differ by.
func TestComputeIdempotencyKey(t *testing.T) {
	key := func(run, component string, paths ...string) string {
		return ComputeIdempotencyKey(run, component, "ns", "t", paths)
	}
	if k := key("r", "c", "a", "b"); k != key("r", "c", "b", "a") || len(k) != 64 {
		t.Errorf("key %q is not order-stable", k)
	}
	seen := map[string]bool{}
	for _, k := range []string{
		key("r", "c", "a", "b|c"), key("r", "c", "a|b", "c"), key("r2", "c", "a", "b|c"), key("r", "c2", "a", "b|c"),
		key("r", "c"), key("r", "c2"),
	} {
		if seen[k] {
			t.Error("key collision")
		}
		seen[k] = true
	}
}

// Every request of a commit has a deadline. One that expires before the commit
// starts leaves no doubt about the outcome.
func TestCommitPool_Timeout(t *testing.T) {
	pool := testPool(t, 1, func(context.Context, string) error { t.Error("commit started"); return nil })
	pool.cfg.Timeout = 10 * time.Millisecond
	pool.cfg.CatalogFn = func(ctx context.Context) (catalog.Catalog, error) { <-ctx.Done(); return nil, ctx.Err() }
	res := pool.Run(context.Background(), poolJobs("a", "b"))
	for _, r := range res {
		if !errors.Is(r.Err, context.DeadlineExceeded) || errors.Is(r.Err, errCommitUnknown) {
			t.Errorf("result = %+v, want a deadline error with a known outcome", r)
		}
	}
}

func TestCommitTimeoutFromEnv(t *testing.T) {
	for v, want := range map[string]time.Duration{
		"": defaultCommitTimeout, "90s": 90 * time.Second, " 10m ": 10 * time.Minute,
		"300": defaultCommitTimeout, "1s": defaultCommitTimeout, "2h": defaultCommitTimeout, "x": defaultCommitTimeout,
	} {
		t.Setenv(commitTimeoutEnv, v)
		if got := commitTimeoutFromEnv(); got != want {
			t.Errorf("%q: %s, want %s", v, got, want)
		}
	}
}
