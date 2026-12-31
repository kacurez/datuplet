package store_test

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/datuplet/datuplet/pkg/commitproto"
	"github.com/datuplet/datuplet/pkg/pipelineapi/store"
)

var (
	ordersUUID = uuid.MustParse("aaaaaaaa-0000-0000-0000-000000000001")
	martUUID   = uuid.MustParse("aaaaaaaa-0000-0000-0000-000000000002")
)

type commitFixture struct {
	t        *testing.T
	pool     *pgxpool.Pool
	app      string // application_name of the pool's sessions
	project  uuid.UUID
	pipeline uuid.UUID
}

func newCommitFixture(t *testing.T) *commitFixture {
	t.Helper()
	base, cleanup := testStore(t)
	t.Cleanup(cleanup)
	app := "commit-test-" + uuid.NewString()
	pool := poolWith(t, base, "application_name", app)
	ctx := context.Background()
	proj, err := store.CreateProject(ctx, pool, "proj")
	if err != nil {
		t.Fatal(err)
	}
	pl, err := store.CreatePipeline(ctx, pool, proj.ID, "etl", "",
		[]byte(`{"name":"etl","stages":[{"name":"s","components":[{"name":"load"},{"name":"other"}]}]}`))
	if err != nil {
		t.Fatal(err)
	}
	return &commitFixture{t: t, pool: pool, app: app, project: proj.ID, pipeline: pl.ID}
}

// poolWith opens a pool like base whose sessions have param set to value.
func poolWith(t *testing.T, base *pgxpool.Pool, param, value string) *pgxpool.Pool {
	t.Helper()
	cfg := base.Config()
	cfg.ConnConfig.RuntimeParams[param] = value
	pool, err := pgxpool.NewWithConfig(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return pool
}

func (f *commitFixture) run() uuid.UUID {
	f.t.Helper()
	id := uuid.New()
	if _, err := store.CreateRun(context.Background(), f.pool, store.CreateRunOpts{ID: id, ProjectID: f.project, PipelineID: f.pipeline}); err != nil {
		f.t.Fatal(err)
	}
	return id
}

func (f *commitFixture) setPhase(run uuid.UUID, phase string) {
	f.t.Helper()
	if _, err := store.UpdateRunPhase(context.Background(), f.pool, run, store.UpdateRunPhaseOpts{Phase: phase}); err != nil {
		f.t.Fatal(err)
	}
}

func (f *commitFixture) begin(run uuid.UUID) *commitproto.BeginResponse {
	f.t.Helper()
	b, err := store.BeginComponent(context.Background(), f.pool, run, "load")
	if err != nil {
		f.t.Fatalf("begin: %v", err)
	}
	return b
}

func (f *commitFixture) prepare(run uuid.UUID, epoch int64, in commitproto.Intent) *commitproto.PreparedIntent {
	f.t.Helper()
	p, err := store.PrepareCommit(context.Background(), f.pool, run, "load", epoch, in)
	if err != nil {
		f.t.Fatalf("prepare: %v", err)
	}
	return p
}

func (f *commitFixture) complete(run uuid.UUID, epoch int64, intent uuid.UUID) error {
	return store.CompleteCommit(context.Background(), f.pool, run, "load", epoch, intent, martResult)
}

func (f *commitFixture) wantErr(got, want error) {
	f.t.Helper()
	if !errors.Is(got, want) {
		f.t.Fatalf("err = %v, want %v", got, want)
	}
}

var martResult = []commitproto.TableResult{{Table: "mart.orders", SnapshotID: 77, Files: 1, Rows: 3}}

// intentTo reads raw.orders up to snapshot to and appends one file. The state
// and the partition value hold a NUL, which jsonb would refuse.
func intentTo(to int64) commitproto.Intent {
	return commitproto.Intent{
		Inputs: []commitproto.InputRange{{Name: "orders", Table: "raw.orders", TableUUID: ordersUUID, ToSnapshotID: to}},
		State:  json.RawMessage(`{"cursor":"a\u0000"}`),
		Tables: []commitproto.TableIntent{{
			Namespace: "mart", Table: "orders", TableUUID: martUUID, Mode: "append",
			Files: []commitproto.File{{Path: "s3://b/1.parquet", Content: commitproto.ContentData, Rows: 3, Bytes: 9,
				Partition: []commitproto.PartitionValue{{FieldID: 1000, Type: "string", Value: json.RawMessage(`"\u0000"`)}}}},
		}},
	}
}

func TestComponentCommit_HappyPathAndReplays(t *testing.T) {
	f := newCommitFixture(t)
	ctx := context.Background()
	run := f.run()

	b := f.begin(run)
	if b.Epoch != 1 || len(b.Checkpoints) != 0 || string(b.State) != "{}" || b.Recover != nil || b.AlreadyCommitted != nil {
		t.Fatalf("first begin = %+v", b)
	}
	in := intentTo(9007199254740993)
	p := f.prepare(run, b.Epoch, in)
	if p.CommitKeys["mart.orders"] != commitproto.CommitKey(p.IntentID, "mart.orders") {
		t.Errorf("commit keys = %v", p.CommitKeys)
	}
	if again := f.prepare(run, b.Epoch, in); !reflect.DeepEqual(again, p) {
		t.Errorf("repeated prepare = %+v, want %+v", again, p)
	}
	_, err := store.PrepareCommit(ctx, f.pool, run, "load", b.Epoch, intentTo(5))
	f.wantErr(err, store.ErrIntentMismatch)

	for name, results := range map[string][]commitproto.TableResult{
		"none":        nil,
		"no snapshot": {{Table: "mart.orders"}},
		"extra table": {martResult[0], {Table: "mart.other", SnapshotID: 1}},
	} {
		if err := store.CompleteCommit(ctx, f.pool, run, "load", b.Epoch, p.IntentID, results); !errors.Is(err, store.ErrInvalidResults) {
			t.Fatalf("complete with results %q: %v", name, err)
		}
		var checkpoints string
		if err := f.pool.QueryRow(ctx, `SELECT checkpoints::text FROM component_state`).Scan(&checkpoints); err != nil || checkpoints != "{}" {
			t.Fatalf("checkpoints after a refused complete = %s (%v)", checkpoints, err)
		}
		if again := f.prepare(run, b.Epoch, in); !reflect.DeepEqual(again, p) {
			t.Fatalf("intent after a refused complete = %+v, want %+v", again, p)
		}
	}
	for range 2 {
		if err := f.complete(run, b.Epoch, p.IntentID); err != nil {
			t.Fatalf("complete: %v", err)
		}
	}
	_, err = store.PrepareCommit(ctx, f.pool, run, "load", b.Epoch, in)
	f.wantErr(err, store.ErrAlreadyCommitted)

	// A pod retry of the same run.
	again := f.begin(run)
	if again.AlreadyCommitted == nil || again.AlreadyCommitted.IntentID != p.IntentID ||
		!reflect.DeepEqual(again.AlreadyCommitted.Tables, martResult) {
		t.Fatalf("begin after complete = %+v", again)
	}

	f.setPhase(run, "Succeeded")
	next := f.begin(f.run())
	want := map[string]commitproto.Checkpoint{"orders": {Table: "raw.orders", TableUUID: ordersUUID, SnapshotID: 9007199254740993}}
	if next.Epoch != 2 || !reflect.DeepEqual(next.Checkpoints, want) || string(next.State) != string(in.State) {
		t.Errorf("next begin = %+v", next)
	}
	var version int
	if err := f.pool.QueryRow(ctx, `SELECT version FROM component_state`).Scan(&version); err != nil || version != 1 {
		t.Errorf("version = %d (%v), want 1: a replay must not advance it", version, err)
	}
}

func TestComponentCommit_KeepsWhatTheIntentLeavesOut(t *testing.T) {
	f := newCommitFixture(t)
	a := f.run()
	e := f.begin(a).Epoch
	if err := f.complete(a, e, f.prepare(a, e, intentTo(1)).IntentID); err != nil {
		t.Fatal(err)
	}
	f.setPhase(a, "Succeeded")

	b := f.run()
	e = f.begin(b).Epoch
	in := intentTo(4)
	in.Inputs[0].Name, in.State = "customers", nil
	if err := f.complete(b, e, f.prepare(b, e, in).IntentID); err != nil {
		t.Fatal(err)
	}
	f.setPhase(b, "Succeeded")

	got := f.begin(f.run())
	if got.Checkpoints["orders"].SnapshotID != 1 || got.Checkpoints["customers"].SnapshotID != 4 || string(got.State) != string(intentTo(1).State) {
		t.Errorf("begin = %+v", got)
	}
}

func TestComponentCommit_Refusals(t *testing.T) {
	f := newCommitFixture(t)
	ctx := context.Background()
	run := f.run()

	_, err := store.PrepareCommit(ctx, f.pool, run, "load", 0, intentTo(1))
	f.wantErr(err, store.ErrStaleEpoch) // never begun
	_, err = store.BeginComponent(ctx, f.pool, run, "nope")
	f.wantErr(err, store.ErrUnknownComponent)
	_, err = store.BeginComponent(ctx, f.pool, uuid.New(), "load")
	f.wantErr(err, store.ErrRunNotFound)

	old := f.begin(run).Epoch
	f.wantErr(f.complete(run, old, uuid.New()), store.ErrIntentNotFound) // never prepared
	cur := f.begin(run).Epoch
	_, err = store.PrepareCommit(ctx, f.pool, run, "load", old, intentTo(1))
	f.wantErr(err, store.ErrStaleEpoch)

	other := f.run()
	_, err = store.BeginComponent(ctx, f.pool, other, "load")
	f.wantErr(err, store.ErrComponentHeld)
	_, err = store.PrepareCommit(ctx, f.pool, other, "load", cur, intentTo(1))
	f.wantErr(err, store.ErrStaleEpoch) // the epoch is another run's
	if _, err := store.BeginComponent(ctx, f.pool, other, "other"); err != nil {
		t.Errorf("begin of another component: %v", err)
	}

	f.setPhase(run, "Cancelled")
	_, err = store.PrepareCommit(ctx, f.pool, run, "load", cur, intentTo(1))
	f.wantErr(err, store.ErrRunFinished)
	_, err = store.BeginComponent(ctx, f.pool, run, "load")
	f.wantErr(err, store.ErrRunFinished)
	f.begin(other) // released
}

// A later run recovers the intent of one that stopped after prepare.
func TestComponentCommit_Recovery(t *testing.T) {
	f := newCommitFixture(t)
	ctx := context.Background()
	a := f.run()
	ea := f.begin(a).Epoch
	p := f.prepare(a, ea, intentTo(7))
	f.setPhase(a, "FailedApplication")

	b := f.run()
	bb := f.begin(b)
	if bb.Recover == nil || !reflect.DeepEqual(bb.Recover, p) || len(bb.Checkpoints) != 0 {
		t.Fatalf("begin = %+v, want intent %+v and no advanced checkpoint", bb, p)
	}
	_, err := store.PrepareCommit(ctx, f.pool, b, "load", bb.Epoch, intentTo(8))
	f.wantErr(err, store.ErrIntentUnresolved)
	f.wantErr(f.complete(a, ea, p.IntentID), store.ErrStaleEpoch)
	if err := f.complete(b, bb.Epoch, p.IntentID); err != nil {
		t.Fatal(err)
	}
	if err := f.complete(a, ea, p.IntentID); err != nil {
		t.Errorf("late complete of a resolved intent: %v", err)
	}

	// Run b still holds the checkpoints from before the recovered commit.
	_, err = store.PrepareCommit(ctx, f.pool, b, "load", bb.Epoch, intentTo(8))
	f.wantErr(err, store.ErrStaleEpoch)
	for range 2 {
		if err := f.complete(b, bb.Epoch, p.IntentID); err != nil {
			t.Fatalf("repeated complete: %v", err)
		}
	}

	// The commit counts for run a, so run b may still make its own.
	again := f.begin(b)
	if again.Epoch != bb.Epoch+2 {
		t.Errorf("epoch after recovery = %d, want %d: one complete fences once", again.Epoch, bb.Epoch+2)
	}
	if again.AlreadyCommitted != nil || again.Checkpoints["orders"].SnapshotID != 7 {
		t.Fatalf("begin after recovery = %+v", again)
	}
	f.prepare(b, again.Epoch, intentTo(8))
}

// CheckCommit accepts exactly what CompleteCommit would, except for what is
// completed already, and changes nothing.
func TestCheckCommit(t *testing.T) {
	f := newCommitFixture(t)
	ctx := context.Background()
	check := func(run uuid.UUID, component string, epoch int64, intent uuid.UUID, want error) {
		t.Helper()
		if err := store.CheckCommit(ctx, f.pool, run, component, epoch, intent); !errors.Is(err, want) {
			t.Errorf("check = %v, want %v", err, want)
		}
	}
	a := f.run()
	check(a, "load", 0, uuid.New(), store.ErrIntentNotFound) // never begun
	ea := f.begin(a).Epoch
	p := f.prepare(a, ea, intentTo(7))
	check(a, "load", ea, p.IntentID, nil)
	check(a, "load", ea-1, p.IntentID, store.ErrStaleEpoch)
	check(a, "load", ea+1, p.IntentID, store.ErrStaleEpoch)
	check(a, "load", ea, uuid.New(), store.ErrIntentNotFound)
	check(a, "other", ea, p.IntentID, store.ErrIntentNotFound)
	check(uuid.New(), "load", ea, p.IntentID, store.ErrRunNotFound)
	pl, err := store.CreatePipeline(ctx, f.pool, f.project, "second", "", []byte(`{"name":"second","stages":[{"name":"s","components":[{"name":"load"}]}]}`))
	if err != nil {
		t.Fatal(err)
	}
	second := uuid.New()
	if _, err := store.CreateRun(ctx, f.pool, store.CreateRunOpts{ID: second, ProjectID: f.project, PipelineID: pl.ID}); err != nil {
		t.Fatal(err)
	}
	check(second, "load", f.begin(second).Epoch, p.IntentID, store.ErrIntentNotFound) // of another pipeline

	f.setPhase(a, "Cancelled") // does not undo a prepared commit
	check(a, "load", ea, p.IntentID, nil)

	// The recovering run asks with its own epoch, which is not the intent's.
	b := f.run()
	eb := f.begin(b).Epoch
	check(b, "load", eb, p.IntentID, nil)
	check(b, "load", ea, p.IntentID, store.ErrStaleEpoch)
	check(a, "load", ea, p.IntentID, store.ErrStaleEpoch)
	check(a, "load", eb, p.IntentID, store.ErrStaleEpoch) // begun by b

	if err := f.complete(b, eb, p.IntentID); err != nil {
		t.Fatalf("complete after the checks: %v", err)
	}
	check(b, "load", eb, p.IntentID, store.ErrIntentCompleted)
	check(a, "load", ea, p.IntentID, store.ErrIntentCompleted)

	eb = f.begin(b).Epoch
	p = f.prepare(b, eb, intentTo(8))
	if err := store.BlockIntent(ctx, f.pool, b, "load", eb, p.IntentID, "mart.orders was recreated"); err != nil {
		t.Fatal(err)
	}
	check(b, "load", eb, p.IntentID, store.ErrIntentBlocked)
	if err := store.CheckCommit(ctx, f.pool, b, "load", eb, p.IntentID); !strings.Contains(err.Error(), "run "+b.String()+": mart.orders was recreated") {
		t.Errorf("check = %v", err)
	}
}

func TestComponentCommit_CancelAfterPrepare(t *testing.T) {
	f := newCommitFixture(t)
	run := f.run()
	e := f.begin(run).Epoch
	p := f.prepare(run, e, intentTo(7))
	f.setPhase(run, "Cancelled")
	f.prepare(run, e, intentTo(7)) // a lost response is still answered
	if err := f.complete(run, e, p.IntentID); err != nil {
		t.Errorf("complete after cancel: %v", err)
	}
}

func TestComponentCommit_BlockAndAbandon(t *testing.T) {
	f := newCommitFixture(t)
	ctx := context.Background()
	a := f.run()
	e := f.begin(a).Epoch
	p := f.prepare(a, e, intentTo(7))

	f.wantErr(store.BlockIntent(ctx, f.pool, a, "load", e-1, p.IntentID, "x"), store.ErrStaleEpoch)
	f.wantErr(store.BlockIntent(ctx, f.pool, a, "load", e, uuid.New(), "x"), store.ErrIntentNotFound)
	for _, reason := range []string{"mart.orders was recreated", "second"} {
		if err := store.BlockIntent(ctx, f.pool, a, "load", e, p.IntentID, reason); err != nil {
			t.Fatal(err)
		}
	}
	f.wantErr(f.complete(a, e, p.IntentID), store.ErrIntentBlocked)
	_, err := store.PrepareCommit(ctx, f.pool, a, "load", e, intentTo(7))
	f.wantErr(err, store.ErrIntentBlocked)
	f.wantErr(store.AbandonIntent(ctx, f.pool, f.unresolved()), store.ErrComponentHeld)

	f.setPhase(a, "FailedUser")
	b := f.run()
	_, err = store.BeginComponent(ctx, f.pool, b, "load")
	f.wantErr(err, store.ErrIntentBlocked)
	if !strings.Contains(err.Error(), "mart.orders was recreated") {
		t.Errorf("message %q lacks the first reason", err)
	}

	seen := f.unresolved()
	if !seen.Blocked || seen.Component != "load" || !reflect.DeepEqual(seen.PreparedIntent, *p) {
		t.Fatalf("unresolved = %+v", seen)
	}
	other, unblocked := *seen, *seen
	other.IntentID, unblocked.Blocked = uuid.New(), false
	f.wantErr(store.AbandonIntent(ctx, f.pool, &other), store.ErrIntentChanged)
	f.wantErr(store.AbandonIntent(ctx, f.pool, &unblocked), store.ErrIntentChanged)
	if err := store.CheckAbandon(ctx, f.pool, seen); err != nil {
		t.Fatal(err)
	}
	if err := store.AbandonIntent(ctx, f.pool, seen); err != nil {
		t.Fatal(err)
	}
	f.wantErr(store.AbandonIntent(ctx, f.pool, seen), store.ErrIntentChanged)
	f.wantErr(f.complete(a, e, p.IntentID), store.ErrIntentNotFound)
	if got := f.begin(b); got.Recover != nil || len(got.Checkpoints) != 0 {
		t.Errorf("begin after abandon = %+v, want nothing advanced", got)
	}
}

func (f *commitFixture) unresolved() *store.UnresolvedIntent {
	f.t.Helper()
	list, err := store.ListUnresolvedIntents(context.Background(), f.pool, f.pipeline)
	if err != nil || len(list) != 1 {
		f.t.Fatalf("unresolved intents = %+v, %v; want one", list, err)
	}
	return list[0]
}

// Every run that was given the intent must have stopped, not only the one that
// holds the component now. A later run that never began it does not matter.
func TestAbandonIntent_WaitsForStoppedRuns(t *testing.T) {
	f := newCommitFixture(t)
	ctx := context.Background()
	grants := func(run uuid.UUID) {
		t.Helper()
		if err := store.RecordRunTuples(ctx, f.pool, run, nil); err != nil {
			t.Fatal(err)
		}
	}
	runs := []uuid.UUID{f.run(), f.run(), f.run()}
	p := f.prepare(runs[0], f.begin(runs[0]).Epoch, intentTo(7))
	for i, run := range runs {
		grants(run)
		if i > 0 {
			if got := f.begin(run); got.Recover == nil || got.Recover.IntentID != p.IntentID {
				t.Fatalf("begin of run %d = %+v, want the intent to recover", i, got)
			}
		}
		f.setPhase(run, "Cancelled")
	}
	late := f.run()
	grants(late)
	f.setPhase(late, "FailedUser")

	seen := f.unresolved()
	for i := len(runs) - 1; i >= 0; i-- {
		for _, op := range []func(context.Context, *pgxpool.Pool, *store.UnresolvedIntent) error{store.CheckAbandon, store.AbandonIntent} {
			err := op(ctx, f.pool, seen)
			f.wantErr(err, store.ErrRunNotStopped)
			if !strings.Contains(err.Error(), runs[i].String()) {
				t.Errorf("message %q does not name run %d, %s", err, i, runs[i])
			}
		}
		if err := store.DeleteRunTuples(ctx, f.pool, runs[i]); err != nil {
			t.Fatal(err)
		}
	}
	if err := store.AbandonIntent(ctx, f.pool, seen); err != nil {
		t.Errorf("abandon once every run has stopped: %v", err)
	}
}

func TestResetComponentState(t *testing.T) {
	f := newCommitFixture(t)
	ctx := context.Background()
	a := f.run()
	e := f.begin(a).Epoch
	p := f.prepare(a, e, intentTo(7))
	for _, c := range []string{"", "load"} {
		_, err := store.ResetComponentState(ctx, f.pool, f.pipeline, c)
		f.wantErr(err, store.ErrIntentUnresolved)
	}
	if n, err := store.ResetComponentState(ctx, f.pool, f.pipeline, "other"); err != nil || n != 0 {
		t.Errorf("reset of a component without state = %d, %v", n, err)
	}
	if err := f.complete(a, e, p.IntentID); err != nil {
		t.Fatal(err)
	}
	f.setPhase(a, "Succeeded")

	b := f.run()
	stale := f.begin(b).Epoch
	if n, err := store.ResetComponentState(ctx, f.pool, f.pipeline, ""); err != nil || n != 1 {
		t.Fatalf("reset = %d, %v", n, err)
	}
	_, err := store.PrepareCommit(ctx, f.pool, b, "load", stale, intentTo(9))
	f.wantErr(err, store.ErrStaleEpoch)
	if got := f.begin(b); len(got.Checkpoints) != 0 || string(got.State) != "{}" {
		t.Errorf("begin after reset = %+v", got)
	}
}

func TestUnresolvedIntents(t *testing.T) {
	f := newCommitFixture(t)
	ctx := context.Background()
	run := f.run()
	e := f.begin(run).Epoch
	p := f.prepare(run, e, intentTo(7))

	list, err := store.ListUnresolvedIntents(ctx, f.pool, f.pipeline)
	if err != nil || len(list) != 1 || list[0].IntentID != p.IntentID || list[0].PipelineName != "etl" {
		t.Fatalf("list = %+v, %v", list, err)
	}
	for _, c := range []struct {
		project   uuid.UUID
		namespace string
		want      int
	}{{f.project, "mart", 1}, {f.project, "raw", 0}, {uuid.New(), "mart", 0}} {
		got, err := store.UnresolvedIntentsForTable(ctx, f.pool, c.project, c.namespace, "orders")
		if err != nil || len(got) != c.want {
			t.Errorf("for table %s.orders of %s: %d intents, %v; want %d", c.namespace, c.project, len(got), err, c.want)
		}
	}
	if err := f.complete(run, e, p.IntentID); err != nil {
		t.Fatal(err)
	}
	if list, err := store.ListUnresolvedIntents(ctx, f.pool, f.pipeline); err != nil || len(list) != 0 {
		t.Errorf("list after complete = %+v, %v", list, err)
	}
}

// race runs fn n times at once and returns the errors.
func race(n int, fn func(i int) error) []error {
	errs := make([]error, n)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			errs[i] = fn(i)
		}()
	}
	close(start)
	wg.Wait()
	return errs
}

func succeeded(errs []error) (n int) {
	for _, err := range errs {
		if err == nil {
			n++
		}
	}
	return n
}

func TestComponentCommit_ConcurrentRuns(t *testing.T) {
	f := newCommitFixture(t)
	ctx := context.Background()
	for range 10 {
		runs := []uuid.UUID{f.run(), f.run()}
		errs := race(2, func(i int) error {
			b, err := store.BeginComponent(ctx, f.pool, runs[i], "load")
			if err != nil {
				return err
			}
			p, err := store.PrepareCommit(ctx, f.pool, runs[i], "load", b.Epoch, intentTo(1))
			if err != nil {
				return err
			}
			return f.complete(runs[i], b.Epoch, p.IntentID)
		})
		if succeeded(errs) != 1 {
			t.Fatalf("errs = %v, want exactly one run to commit", errs)
		}
		for i, err := range errs {
			if err != nil {
				f.wantErr(err, store.ErrComponentHeld)
			}
			f.setPhase(runs[i], "Succeeded")
		}
	}
}

// Two pods of one run: whichever began last is the only one that prepares.
func TestComponentCommit_ConcurrentAttempts(t *testing.T) {
	f := newCommitFixture(t)
	ctx := context.Background()
	for range 10 {
		run := f.run()
		epochs := make([]int64, 2)
		if errs := race(2, func(i int) error {
			b, err := store.BeginComponent(ctx, f.pool, run, "load")
			if err == nil {
				epochs[i] = b.Epoch
			}
			return err
		}); succeeded(errs) != 2 || epochs[0] == epochs[1] {
			t.Fatalf("begin: errs = %v, epochs = %v", errs, epochs)
		}
		ids := make([]uuid.UUID, 2)
		errs := race(2, func(i int) error {
			p, err := store.PrepareCommit(ctx, f.pool, run, "load", epochs[i], intentTo(int64(i+1)))
			if err == nil {
				ids[i] = p.IntentID
			}
			return err
		})
		last := 0
		if epochs[1] > epochs[0] {
			last = 1
		}
		if errs[last] != nil || !errors.Is(errs[1-last], store.ErrStaleEpoch) {
			t.Fatalf("prepare: errs = %v, epochs = %v", errs, epochs)
		}
		if errs := race(4, func(int) error { return f.complete(run, epochs[last], ids[last]) }); succeeded(errs) != 4 {
			t.Fatalf("complete: errs = %v", errs)
		}
		f.setPhase(run, "Succeeded")
	}
	var version, commits int
	if err := f.pool.QueryRow(ctx, `SELECT version, (SELECT count(*) FROM component_commits) FROM component_state`).Scan(&version, &commits); err != nil {
		t.Fatal(err)
	}
	if version != 10 || commits != 10 {
		t.Errorf("version = %d, commits = %d, want 10 each", version, commits)
	}
}

func TestComponentCommit_DeletedWithProject(t *testing.T) {
	f := newCommitFixture(t)
	ctx := context.Background()
	run := f.run()
	e := f.begin(run).Epoch
	if err := f.complete(run, e, f.prepare(run, e, intentTo(1)).IntentID); err != nil {
		t.Fatal(err)
	}
	f.setPhase(run, "Succeeded")
	run = f.run()
	e = f.begin(run).Epoch
	p := f.prepare(run, e, intentTo(2))
	if err := store.DeleteProject(ctx, f.pool, f.project); err == nil {
		t.Fatal("a project with an unresolved intent was deleted")
	}
	if err := f.complete(run, e, p.IntentID); err != nil {
		t.Fatal(err)
	}

	if err := store.DeleteProject(ctx, f.pool, f.project); err != nil {
		t.Fatal(err)
	}
	var left int
	if err := f.pool.QueryRow(ctx,
		`SELECT (SELECT count(*) FROM component_state) + (SELECT count(*) FROM commit_intents) + (SELECT count(*) FROM component_commits)`,
	).Scan(&left); err != nil || left != 0 {
		t.Errorf("%d rows left (%v)", left, err)
	}
}

const (
	docWithLoad    = `{"name":"etl","stages":[{"name":"s","components":[{"name":"load"},{"name":"other"}]}]}`
	docWithoutLoad = `{"name":"etl","stages":[{"name":"s","components":[{"name":"other"}]}]}`
)

func (f *commitFixture) save(doc string) error {
	return store.UpdatePipeline(context.Background(), f.pool, f.project, "etl", "", []byte(doc))
}

// A save that drops the component and a first begin of it never both succeed.
func TestUpdatePipeline_ConcurrentWithBegin(t *testing.T) {
	f := newCommitFixture(t)
	ctx := context.Background()
	for range 20 {
		run := f.run()
		errs := race(2, func(i int) error {
			if i == 0 {
				return f.save(docWithoutLoad)
			}
			_, err := store.BeginComponent(ctx, f.pool, run, "load")
			return err
		})
		switch {
		case errs[1] == nil:
			f.wantErr(errs[0], store.ErrComponentHeld)
		case errs[0] == nil:
			f.wantErr(errs[1], store.ErrUnknownComponent)
		default:
			t.Fatalf("errs = %v", errs)
		}
		f.setPhase(run, "Succeeded")
		for _, doc := range []string{docWithoutLoad, docWithLoad} { // back to a component that never began
			if err := f.save(doc); err != nil {
				t.Fatal(err)
			}
		}
	}
}

func TestUpdatePipeline_RemovedComponent(t *testing.T) {
	f := newCommitFixture(t)
	a := f.run()
	e := f.begin(a).Epoch
	p := f.prepare(a, e, intentTo(1))
	f.wantErr(f.save(docWithoutLoad), store.ErrIntentUnresolved)
	if err := f.complete(a, e, p.IntentID); err != nil {
		t.Fatal(err)
	}
	f.wantErr(f.save(docWithoutLoad), store.ErrComponentHeld) // a pod retry of a would not find it
	if err := f.save(docWithLoad); err != nil {
		t.Errorf("save that keeps the component: %v", err)
	}
	f.setPhase(a, "Succeeded")

	b := f.run() // has not begun the component yet, but will
	f.wantErr(f.save(docWithoutLoad), store.ErrComponentHeld)
	f.setPhase(b, "Cancelled")

	// The component comes back without the checkpoints and the state it had.
	for _, doc := range []string{docWithoutLoad, docWithLoad} {
		if err := f.save(doc); err != nil {
			t.Fatal(err)
		}
	}
	if got := f.begin(f.run()); len(got.Checkpoints) != 0 || string(got.State) != "{}" {
		t.Errorf("begin of the re-added component = %+v, want no old state", got)
	}
}

// repeatableRead makes the fixture's pool start transactions as a database
// with default_transaction_isolation = 'repeatable read' would.
func (f *commitFixture) repeatableRead() {
	f.t.Helper()
	f.pool = poolWith(f.t, f.pool, "default_transaction_isolation", "repeatable read")
}

// waitBlocked waits until n sessions of the fixture wait for a lock.
func (f *commitFixture) waitBlocked(n int) {
	f.t.Helper()
	var got int
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		if err := f.pool.QueryRow(context.Background(),
			`SELECT count(*) FROM pg_stat_activity
			  WHERE datname = current_database() AND application_name = $1 AND wait_event_type = 'Lock'`, f.app).Scan(&got); err != nil {
			f.t.Fatal(err)
		}
		if got == n {
			return
		}
	}
	f.t.Fatalf("%d sessions of the fixture wait for a lock, want %d", got, n)
}

// An operation that waits for a prepare sees the intent it stored, whatever
// the default isolation of the database is.
func TestPipelineChanges_WaitForPrepare(t *testing.T) {
	for name, change := range map[string]func(f *commitFixture) error{
		"save": func(f *commitFixture) error { return f.save(docWithoutLoad) },
		"delete": func(f *commitFixture) error {
			return store.DeletePipeline(context.Background(), f.pool, f.project, "etl")
		},
		"reset": func(f *commitFixture) error {
			_, err := store.ResetComponentState(context.Background(), f.pool, f.pipeline, "")
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			f := newCommitFixture(t)
			ctx := context.Background()
			f.repeatableRead()
			run := f.run()
			e := f.begin(run).Epoch

			// The prepare stops at the state row, holding the pipeline's lock.
			gate, err := f.pool.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = gate.Rollback(ctx) }()
			if _, err := gate.Exec(ctx, `SELECT 1 FROM component_state FOR UPDATE`); err != nil {
				t.Fatal(err)
			}
			prepared, changed := make(chan error, 1), make(chan error, 1)
			go func() {
				_, err := store.PrepareCommit(ctx, f.pool, run, "load", e, intentTo(1))
				prepared <- err
			}()
			f.waitBlocked(1)
			go func() { changed <- change(f) }()
			f.waitBlocked(2)
			if err := gate.Rollback(ctx); err != nil {
				t.Fatal(err)
			}
			if err := <-prepared; err != nil {
				t.Fatalf("prepare: %v", err)
			}
			f.wantErr(<-changed, store.ErrIntentUnresolved)
		})
	}
}

// The deletion of a project either sees the intent of a concurrent prepare, or
// makes that prepare refuse.
func TestStartProjectDeletion_ConcurrentWithPrepare(t *testing.T) {
	for name, c := range map[string]struct {
		gate                 string // stops the first operation after it has the project's lock
		deletionFirst        bool
		prepared, deleted    error
		thenBegin, thenAgain error
	}{
		"prepare first": {gate: `SELECT 1 FROM component_state FOR UPDATE`,
			deleted: store.ErrIntentUnresolved, thenAgain: store.ErrIntentUnresolved},
		"deletion first": {gate: `LOCK TABLE commit_intents`, deletionFirst: true,
			prepared: store.ErrProjectDeleting, thenBegin: store.ErrProjectDeleting},
	} {
		t.Run(name, func(t *testing.T) {
			f := newCommitFixture(t)
			ctx := context.Background()
			f.repeatableRead()
			run := f.run()
			e := f.begin(run).Epoch
			gate, err := f.pool.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = gate.Rollback(ctx) }()
			if _, err := gate.Exec(ctx, c.gate); err != nil {
				t.Fatal(err)
			}
			prepared, deleted := make(chan error, 1), make(chan error, 1)
			ops := []func(){
				func() {
					_, err := store.PrepareCommit(ctx, f.pool, run, "load", e, intentTo(1))
					prepared <- err
				},
				func() { deleted <- store.StartProjectDeletion(ctx, f.pool, f.project) },
			}
			if c.deletionFirst {
				ops[0], ops[1] = ops[1], ops[0]
			}
			for i, op := range ops {
				go op()
				f.waitBlocked(i + 1)
			}
			if err := gate.Rollback(ctx); err != nil {
				t.Fatal(err)
			}
			f.wantErr(<-prepared, c.prepared)
			f.wantErr(<-deleted, c.deleted)

			// A refused deletion leaves no mark; one that started can be repeated.
			_, err = store.BeginComponent(ctx, f.pool, run, "load")
			f.wantErr(err, c.thenBegin)
			f.wantErr(store.StartProjectDeletion(ctx, f.pool, f.project), c.thenAgain)
		})
	}
	f := newCommitFixture(t)
	f.wantErr(store.StartProjectDeletion(context.Background(), f.pool, uuid.New()), store.ErrProjectNotFound)
}

// A reset that meets the first begin of a component, which has no state row to
// lock yet, waits for it and fences it.
func TestResetComponentState_WaitsForFirstBegin(t *testing.T) {
	f := newCommitFixture(t)
	ctx := context.Background()
	run := f.run()
	gate, err := f.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = gate.Rollback(ctx) }()
	// The begin stops at its insert, holding the pipeline's lock.
	if _, err := gate.Exec(ctx, `INSERT INTO component_state(pipeline_id, component) VALUES ($1, 'load')`, f.pipeline); err != nil {
		t.Fatal(err)
	}
	var epoch, reset int64
	begun, done := make(chan error, 1), make(chan error, 1)
	go func() {
		b, err := store.BeginComponent(ctx, f.pool, run, "load")
		if err == nil {
			epoch = b.Epoch
		}
		begun <- err
	}()
	f.waitBlocked(1)
	go func() {
		var err error
		reset, err = store.ResetComponentState(ctx, f.pool, f.pipeline, "")
		done <- err
	}()
	f.waitBlocked(2)
	if err := gate.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if err := errors.Join(<-begun, <-done); err != nil {
		t.Fatal(err)
	}
	if reset != 1 {
		t.Errorf("reset %d components, want the one that was beginning", reset)
	}
	_, err = store.PrepareCommit(ctx, f.pool, run, "load", epoch, intentTo(1))
	f.wantErr(err, store.ErrStaleEpoch)
}

// A pod retry of a run finds the intent its first attempt prepared: it recovers
// it, and then learns that the run has committed.
func TestComponentCommit_PodRetryRecoversOwnIntent(t *testing.T) {
	f := newCommitFixture(t)
	run := f.run()
	first := f.begin(run).Epoch
	p := f.prepare(run, first, intentTo(7))
	retry := f.begin(run)
	if retry.Epoch != first+1 || retry.Recover == nil || retry.Recover.IntentID != p.IntentID {
		t.Fatalf("begin of the retry = %+v", retry)
	}
	f.wantErr(f.complete(run, first, p.IntentID), store.ErrStaleEpoch)
	if err := f.complete(run, retry.Epoch, p.IntentID); err != nil {
		t.Fatal(err)
	}
	if err := f.complete(run, first, p.IntentID); err != nil {
		t.Errorf("late complete of the first attempt: %v", err)
	}
	if got := f.begin(run); got.AlreadyCommitted == nil || got.AlreadyCommitted.IntentID != p.IntentID {
		t.Errorf("begin after the recovery = %+v", got)
	}
}

// The replay of a complete is recognized by the intent, not by the run alone.
func TestComponentCommit_ReplayOfAnotherIntent(t *testing.T) {
	f := newCommitFixture(t)
	ctx := context.Background()
	run := f.run()
	e := f.begin(run).Epoch
	p := f.prepare(run, e, intentTo(7))
	if err := f.complete(run, e, p.IntentID); err != nil {
		t.Fatal(err)
	}
	f.wantErr(f.complete(run, e, uuid.New()), store.ErrIntentNotFound)
	f.wantErr(store.CompleteCommit(ctx, f.pool, run, "other", e, p.IntentID, martResult), store.ErrIntentNotFound)
}

// The run that prepared an intent is cancelled, and so is the one that recovers
// it. The commit is recorded under the first.
func TestComponentCommit_CancelledRecovery(t *testing.T) {
	f := newCommitFixture(t)
	ctx := context.Background()
	a := f.run()
	p := f.prepare(a, f.begin(a).Epoch, intentTo(7))
	f.setPhase(a, "Cancelled")
	b := f.run()
	eb := f.begin(b).Epoch
	f.setPhase(b, "Cancelled")
	c := f.run()
	bc := f.begin(c)
	if bc.Recover == nil || !reflect.DeepEqual(bc.Recover, p) {
		t.Fatalf("begin = %+v, want %+v", bc, p)
	}
	f.wantErr(f.complete(b, eb, p.IntentID), store.ErrStaleEpoch)
	if err := f.complete(c, bc.Epoch, p.IntentID); err != nil {
		t.Fatal(err)
	}
	var owner uuid.UUID
	if err := f.pool.QueryRow(ctx, `SELECT run_id FROM component_commits WHERE intent_id = $1`, p.IntentID).Scan(&owner); err != nil || owner != a {
		t.Errorf("commit recorded under %s (%v), want the preparing run %s", owner, err, a)
	}
}

func TestCommitIntents_TablesIndexed(t *testing.T) {
	f := newCommitFixture(t)
	var n int
	if err := f.pool.QueryRow(context.Background(),
		`SELECT count(*) FROM pg_indexes WHERE tablename = 'commit_intents' AND indexdef LIKE '%USING gin (tables)%'`).Scan(&n); err != nil || n != 1 {
		t.Errorf("%d GIN indexes on tables (%v), want 1", n, err)
	}
}
