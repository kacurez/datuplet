package e2e

import (
	"context"
	"encoding/json"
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
func ioSuite(t *testing.T) (run func(fixture string, opts ...func(*framework.RunOpts)) *framework.RunResult, target framework.QueryTarget) {
	t.Helper()
	_, run, target = ioSuiteBackend(t)
	return run, target
}

// ioSuiteBackend is ioSuite for a scenario that also asks pipeline-api.
func ioSuiteBackend(t *testing.T) (kb *framework.K8sBackend, run func(fixture string, opts ...func(*framework.RunOpts)) *framework.RunResult, target framework.QueryTarget) {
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
	run = func(fixture string, opts ...func(*framework.RunOpts)) *framework.RunResult {
		t.Helper()
		rendered, err := framework.RenderPipeline(filepath.Join("pipelines", "k8s", fixture), framework.TemplateVars{RunPrefix: runPrefix})
		if err != nil {
			t.Fatalf("render %s: %v", fixture, err)
		}
		defer os.Remove(rendered)
		runOpts := framework.RunOpts{StorageType: "s3", Timeout: 5 * time.Minute}
		for _, o := range opts {
			o(&runOpts)
		}
		res, err := kb.RunPipeline(ctx, rendered, runOpts)
		if err != nil {
			t.Fatalf("run %s: %v", fixture, err)
		}
		return res
	}
	return kb, run, target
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

// TestIncremental_NewReadsOnlyNewRows runs a transform with a read.mode new
// input and an append output after each of two seeds, then with nothing new,
// then as a full refresh. Every id is in the output exactly once after each
// run; refreshed records getvariable('datuplet_refresh') of the run that wrote
// the row.
func TestIncremental_NewReadsOnlyNewRows(t *testing.T) {
	run, target := ioSuite(t)
	ns := runPrefix + "-new"

	// ids and the refreshed values of events_copy.
	copied := func() (ids []string, refreshed map[string]int) {
		t.Helper()
		refreshed = map[string]int{}
		for _, r := range framework.QueryRows(t, target, ns, "events_copy", "SELECT id::VARCHAR AS id, refreshed::VARCHAR AS refreshed FROM {{TABLE}} ORDER BY id::BIGINT") {
			ids = append(ids, r["id"].(string))
			refreshed[r["refreshed"].(string)]++
		}
		return ids, refreshed
	}
	check := func(step string, wantIDs []string, wantRefreshed map[string]int) {
		t.Helper()
		ids, refreshed := copied()
		if !reflect.DeepEqual(ids, wantIDs) || !reflect.DeepEqual(refreshed, wantRefreshed) {
			t.Fatalf("%s: events_copy ids %v (refreshed %v), want %v (%v)", step, ids, refreshed, wantIDs, wantRefreshed)
		}
	}
	transform := func(opts ...func(*framework.RunOpts)) {
		t.Helper()
		mustSucceed(t, "incremental-new.yaml", run("incremental-new.yaml", opts...))
	}
	first := []string{"1", "2", "3", "4", "5"}
	all := []string{"1", "2", "3", "4", "5", "6", "7", "8"}

	mustSucceed(t, "incremental-new-seed.yaml", run("incremental-new-seed.yaml"))
	transform()
	check("first run", first, map[string]int{"false": 5})

	mustSucceed(t, "incremental-new-seed-more.yaml", run("incremental-new-seed-more.yaml"))
	transform()
	check("second run", all, map[string]int{"false": 8})

	snapshots := framework.SnapshotCount(t, target, ns, "events_copy")
	transform()
	check("run with nothing new", all, map[string]int{"false": 8})
	if n := framework.SnapshotCount(t, target, ns, "events_copy"); n != snapshots {
		t.Errorf("events_copy has %d snapshots after a run with nothing new, had %d", n, snapshots)
	}

	transform(func(o *framework.RunOpts) { o.FullRefresh = true })
	check("full refresh", all, map[string]int{"true": 8})
}

// TestIncremental_ExtractorCursorRequestsOnlyNewer runs an http-json-extractor
// with a cursor on id and an append output three times against /cursor-events,
// which answers ids 1-5 without since, 6-8 with since=5 and nothing otherwise.
// A run that did not send the stored value would append ids 1-5 again.
func TestIncremental_ExtractorCursorRequestsOnlyNewer(t *testing.T) {
	kb, run, target := ioSuiteBackend(t)
	ns := runPrefix + "-cursor"
	const fixture = "cursor-extract.yaml"

	steps := []struct {
		request string // what the run logs of its request; the cursor value is never logged
		rows    int
		cursor  string // the stored value after the run
	}{
		{"/cursor-events", 5, "5"},
		{"/cursor-events?since=REDACTED", 8, "8"},
		{"/cursor-events?since=REDACTED", 8, "8"}, // nothing new keeps the value
	}
	for i, step := range steps {
		res := run(fixture)
		mustSucceed(t, fixture, res)
		if want := "Fetching JSON from: http://e2e-http-fixture.datuplet-e2e.svc.cluster.local" + step.request; !strings.Contains(res.Logs, want+"\n") {
			t.Errorf("run %d: logs lack %q:\n%s", i+1, want, res.Logs)
		}

		var ids, want []string
		for _, r := range framework.QueryRows(t, target, ns, "cursor_events", "SELECT id::VARCHAR AS id FROM {{TABLE}} ORDER BY id::BIGINT") {
			ids = append(ids, r["id"].(string))
		}
		for id := 1; id <= step.rows; id++ {
			want = append(want, strconv.Itoa(id))
		}
		if !reflect.DeepEqual(ids, want) {
			t.Fatalf("run %d: cursor_events ids = %v, want %v", i+1, ids, want)
		}

		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		state, err := kb.ComponentState(ctx, runPrefix+"-cursor-extract", "events")
		cancel()
		if err != nil {
			t.Fatalf("run %d: %v", i+1, err)
		}
		var got struct {
			Cursor struct{ Field, Value string }
		}
		if err := json.Unmarshal(state, &got); err != nil {
			t.Fatalf("run %d: state %s: %v", i+1, state, err)
		}
		if got.Cursor.Field != "id" || got.Cursor.Value != step.cursor {
			t.Fatalf("run %d: state = %s, want the cursor on id at %s", i+1, state, step.cursor)
		}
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

// checkUpserted compares upsert_t in ns with want, each "<id>=<val>", and its
// pending equality deletes.
func checkUpserted(t *testing.T, target framework.QueryTarget, ns, step string, deletes bool, want ...string) {
	t.Helper()
	var got []string
	for _, r := range framework.QueryRows(t, target, ns, "upsert_t", "SELECT id::VARCHAR AS id, val FROM {{TABLE}} ORDER BY id::BIGINT, val") {
		got = append(got, r["id"].(string)+"="+r["val"].(string))
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("%s: upsert_t = %v, want %v", step, got, want)
	}
	framework.AssertRowCount(t, target, ns, "upsert_t", len(want))

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	tbl, err := target.Resolver.LoadTable(ctx, ns, "upsert_t")
	if err != nil {
		t.Fatalf("%s: load upsert_t: %v", step, err)
	}
	if n := tbl.CurrentSnapshot().Summary.Properties["total-equality-deletes"]; (n != "" && n != "0") != deletes {
		t.Errorf("%s: upsert_t has %q pending equality deletes, want some: %v", step, n, deletes)
	}
}

// TestWrite_UpsertKeepsLatestPerKey upserts ids 1-5 into a new table and then
// ids 3-7 with another value: the table has one row per id, with the latest
// value. The second run commits equality deletes, which DuckDB has to apply. A
// compaction removes them and changes no row.
func TestWrite_UpsertKeepsLatestPerKey(t *testing.T) {
	run, target := ioSuite(t)
	ns := runPrefix + "-upsert"
	want := []string{"1=a", "2=a", "3=b", "4=b", "5=b", "6=b", "7=b"}

	mustSucceed(t, "upsert-first.yaml", run("upsert-first.yaml"))
	checkUpserted(t, target, ns, "first run", false, "1=a", "2=a", "3=a", "4=a", "5=a")
	mustSucceed(t, "upsert-second.yaml", run("upsert-second.yaml"))
	checkUpserted(t, target, ns, "second run", true, want...)
	mustSucceed(t, "upsert-compact.yaml", run("upsert-compact.yaml"))
	checkUpserted(t, target, ns, "compaction", false, want...)
	framework.AssertLatestSnapshotReplaceWithCommitKey(t, target, ns, "upsert_t")
}

// TestWrite_UpsertCopyOnWriteKeepsLatestPerKey is the same by copy_on_write: the
// second run rewrites the file of the first and leaves no deletes.
func TestWrite_UpsertCopyOnWriteKeepsLatestPerKey(t *testing.T) {
	run, target := ioSuite(t)
	ns := runPrefix + "-upsert-cow"

	mustSucceed(t, "upsert-cow-first.yaml", run("upsert-cow-first.yaml"))
	checkUpserted(t, target, ns, "first run", false, "1=a", "2=a", "3=a", "4=a", "5=a")
	mustSucceed(t, "upsert-cow-second.yaml", run("upsert-cow-second.yaml"))
	checkUpserted(t, target, ns, "second run", false, "1=a", "2=a", "3=b", "4=b", "5=b", "6=b", "7=b")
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
