package e2e

import (
	"context"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/apache/iceberg-go"

	"github.com/datuplet/datuplet/tests/e2e/framework"
)

// ioSuite is the backend and query target of one scenario below.
func ioSuite(t *testing.T) (run func(fixture string) *framework.RunResult, target framework.QueryTarget) {
	t.Helper()
	h := framework.SharedHarness()
	if h == nil {
		framework.SkipOrFail(t, "K8s e2e requires E2E_K8S=1 and SetupFGABootstrap to have run in TestMain — see framework/bootstrap.go")
	}
	if err := framework.PreCheck(); err != nil {
		framework.SkipOrFail(t, "precheck failed: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
	t.Cleanup(cancel)
	kb, err := framework.NewK8sBackend(h, runPrefix)
	if err != nil {
		t.Fatalf("init K8s backend: %v", err)
	}
	t.Cleanup(func() { kb.Cleanup(context.Background()) })
	target = framework.NewK8sQueryTarget(ctx, t, h)
	run = func(fixture string) *framework.RunResult {
		t.Helper()
		rendered, err := framework.RenderPipeline(filepath.Join("pipelines", "k8s", fixture), framework.TemplateVars{RunPrefix: runPrefix})
		if err != nil {
			t.Fatalf("render %s: %v", fixture, err)
		}
		defer os.Remove(rendered)
		res, err := kb.RunPipeline(ctx, rendered, framework.RunOpts{StorageType: "s3", Timeout: 5 * time.Minute})
		if err != nil {
			t.Fatalf("run %s: %v", fixture, err)
		}
		return res
	}
	return run, target
}

func mustSucceed(t *testing.T, fixture string, res *framework.RunResult) {
	t.Helper()
	if !res.Success {
		t.Fatalf("run %s failed (exit %d, %s): %s\nlogs:\n%s", fixture, res.ExitCode, res.FailureType, res.StatusMessage, res.Logs)
	}
}

// TestIncremental_WindowReplacePartitionsIsIdempotent runs a windowed
// replace_partitions transform twice over unchanging input. The first run
// replaces the window's day partitions and leaves the older one; the second
// commits again and leaves the same rows.
func TestIncremental_WindowReplacePartitionsIsIdempotent(t *testing.T) {
	run, target := ioSuite(t)
	ns := runPrefix + "-window"

	mustSucceed(t, "incremental-window-seed.yaml", run("incremental-window-seed.yaml"))
	framework.AssertRowCount(t, target, ns, "events", 10)

	daily := func() []map[string]any {
		t.Helper()
		return framework.QueryRows(t, target, ns, "events_daily", "SELECT id, ts::VARCHAR AS ts FROM {{TABLE}} ORDER BY id, ts")
	}
	// Ids 1-5 from the window, 915 kept; the stale 902 went with its partition.
	wantIDs := []string{"1", "2", "3", "4", "5", "915"}

	mustSucceed(t, "incremental-window.yaml", run("incremental-window.yaml"))
	first := daily()
	var ids []string
	for _, r := range first {
		id, ok := r["id"].(float64)
		if !ok {
			t.Fatalf("events_daily id is %T %v", r["id"], r["id"])
		}
		ids = append(ids, strconv.FormatFloat(id, 'f', -1, 64))
	}
	if !reflect.DeepEqual(ids, wantIDs) {
		t.Fatalf("events_daily ids after the first run = %v, want %v", ids, wantIDs)
	}
	snapshots := framework.SnapshotCount(t, target, ns, "events_daily")

	mustSucceed(t, "incremental-window.yaml", run("incremental-window.yaml"))
	if second := daily(); !reflect.DeepEqual(second, first) {
		t.Fatalf("rerun changed events_daily:\n first  %v\n second %v", first, second)
	}
	if n := framework.SnapshotCount(t, target, ns, "events_daily"); n <= snapshots {
		t.Errorf("events_daily has %d snapshots after the rerun, had %d: the rerun did not commit", n, snapshots)
	}
}

// TestWrite_ReplaceWithZeroRowsEmptiesTable fills two tables, then writes zero
// rows to both: replace empties its table and keeps the schema, append leaves
// its table unchanged.
func TestWrite_ReplaceWithZeroRowsEmptiesTable(t *testing.T) {
	run, target := ioSuite(t)
	ns := runPrefix + "-empty"
	columns := map[string]iceberg.Type{
		"id":   iceberg.PrimitiveTypes.Int64,
		"name": iceberg.PrimitiveTypes.String,
	}

	mustSucceed(t, "replace-empty-fill.yaml", run("replace-empty-fill.yaml"))
	framework.AssertRowCount(t, target, ns, "replaced", 3)
	framework.AssertRowCount(t, target, ns, "appended", 3)
	framework.AssertIcebergColumnTypes(t, target, ns, "replaced", columns)

	mustSucceed(t, "replace-empty.yaml", run("replace-empty.yaml"))
	framework.AssertRowCount(t, target, ns, "replaced", 0)
	framework.AssertIcebergColumnTypes(t, target, ns, "replaced", columns)
	framework.AssertRowCount(t, target, ns, "appended", 3)
}

// TestGateway_UndeclaredTableRefused checks that a component writing a table
// outside its outputs fails as a user error that names the table.
func TestGateway_UndeclaredTableRefused(t *testing.T) {
	run, _ := ioSuite(t)
	res := run("undeclared-table.yaml")
	if res.Success || res.FailureType != "FailedUser" {
		t.Fatalf("success=%v failure=%q, want FailedUser: %s\nlogs:\n%s", res.Success, res.FailureType, res.StatusMessage, res.Logs)
	}
	for _, want := range []string{"not_declared", "is not declared in outputs"} {
		if !strings.Contains(res.Logs, want) {
			t.Errorf("logs lack %q:\n%s", want, res.Logs)
		}
	}
}
