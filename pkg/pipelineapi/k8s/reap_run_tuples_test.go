package k8s_test

import (
	"context"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/datuplet/datuplet/pkg/pipelineapi/authz"
	"github.com/datuplet/datuplet/pkg/pipelineapi/authz/authztest"
	pipelineapidb "github.com/datuplet/datuplet/pkg/pipelineapi/db"
	pkg8s "github.com/datuplet/datuplet/pkg/pipelineapi/k8s"
	"github.com/datuplet/datuplet/pkg/pipelineapi/store"
)

// testReapDB sets up a fresh schema-migrated Postgres pool. Skips when
// TEST_DATABASE_URL isn't set so `go test ./...` stays green on a
// laptop without a live Postgres.
func testReapDB(t *testing.T) (*pgxpool.Pool, func()) {
	t.Helper()
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("TEST_DATABASE_URL not set; skipping DB-backed reaper test")
	}
	pool, err := pgxpool.New(context.Background(), dsn)
	if err != nil {
		t.Fatalf("pgx pool: %v", err)
	}
	if _, err := pool.Exec(context.Background(), "DROP SCHEMA public CASCADE; CREATE SCHEMA public;"); err != nil {
		pool.Close()
		t.Fatalf("reset: %v", err)
	}
	if err := pipelineapidb.Migrate(context.Background(), pool); err != nil {
		pool.Close()
		t.Fatalf("migrate: %v", err)
	}
	return pool, func() { pool.Close() }
}

// seedProjectPipeline creates a project + pipeline pair so we can
// INSERT runs rows the run_tuples table CASCADEs from. Returns the
// project ID + pipeline ID for use in CreateRun.
func seedProjectPipeline(t *testing.T, pool *pgxpool.Pool) (projectID, pipelineID uuid.UUID) {
	t.Helper()
	ctx := context.Background()
	p, err := store.CreateProject(ctx, pool, "reaper-project")
	if err != nil {
		t.Fatalf("create project: %v", err)
	}
	pp, err := store.CreatePipeline(ctx, pool, p.ID, "p", "", []byte(`{}`))
	if err != nil {
		t.Fatalf("create pipeline: %v", err)
	}
	return p.ID, pp.ID
}

// terminalRun seeds a Succeeded run that holds its recorded grant.
func terminalRun(t *testing.T, pool *pgxpool.Pool, az *authztest.Fake) (uuid.UUID, authz.Tuple) {
	t.Helper()
	ctx := context.Background()
	projectID, pipelineID := seedProjectPipeline(t, pool)
	runID := uuid.New()
	if _, err := store.CreateRun(ctx, pool, store.CreateRunOpts{
		ID: runID, ProjectID: projectID, PipelineID: pipelineID,
	}); err != nil {
		t.Fatalf("create run: %v", err)
	}
	if _, err := store.UpdateRunPhase(ctx, pool, runID, store.UpdateRunPhaseOpts{
		Phase: "Succeeded", Message: "done",
	}); err != nil {
		t.Fatalf("update run phase: %v", err)
	}
	tup := authz.Tuple{
		User:     authz.UserObject(runID.String()).String(),
		Relation: "create",
		Object:   authz.ProjectObject("lk-proj-1"),
	}
	if err := store.RecordRunTuples(ctx, pool, runID, []authz.Tuple{tup}); err != nil {
		t.Fatalf("record run tuples: %v", err)
	}
	az.Allow(tup.User, tup.Relation, tup.Object)
	return runID, tup
}

// tupleRow reports whether the run_tuples row exists and is marked swept.
func tupleRow(t *testing.T, pool *pgxpool.Pool, runID uuid.UUID) (exists, swept bool) {
	t.Helper()
	if err := pool.QueryRow(context.Background(),
		`SELECT count(*) > 0, count(swept_at) > 0 FROM run_tuples WHERE run_id = $1`, runID).Scan(&exists, &swept); err != nil {
		t.Fatal(err)
	}
	return exists, swept
}

func elapseGrace(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	if _, err := pool.Exec(context.Background(),
		`UPDATE run_tuples SET swept_at = swept_at - $1::interval`, authz.FinalSweepGrace); err != nil {
		t.Fatal(err)
	}
}

func TestMarkRunTuplesSwept_KeepsFirstTime(t *testing.T) {
	pool, done := testReapDB(t)
	defer done()
	ctx := context.Background()
	runID, _ := terminalRun(t, pool, authztest.New())
	sweptAt := func() (at time.Time) {
		t.Helper()
		if err := store.MarkRunTuplesSwept(ctx, pool, runID); err != nil {
			t.Fatal(err)
		}
		if err := pool.QueryRow(ctx, `SELECT swept_at FROM run_tuples WHERE run_id = $1`, runID).Scan(&at); err != nil {
			t.Fatal(err)
		}
		return at
	}
	if first, second := sweptAt(), sweptAt(); !second.Equal(first) {
		t.Errorf("swept_at moved from %v to %v", first, second)
	}
}

func holds(t *testing.T, az *authztest.Fake, tup authz.Tuple) bool {
	t.Helper()
	ok, err := az.Check(context.Background(), tup.User, tup.Relation, tup.Object)
	if err != nil {
		t.Fatal(err)
	}
	return ok
}

func TestReapRunTuples_TerminalRunIsSweptTwice(t *testing.T) {
	pool, done := testReapDB(t)
	defer done()
	ctx := context.Background()
	az := authztest.New()
	runID, grant := terminalRun(t, pool, az)
	owned := authz.Tuple{User: grant.User, Relation: "ownership", Object: authz.NamespaceObject("ns1")}
	az.Allow(owned.User, owned.Relation, owned.Object)
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Name: "p", Namespace: "ns", Labels: map[string]string{"datuplet.io/run-id": runID.String()},
	}}
	c := fake.NewClientBuilder().WithScheme(pkg8s.Scheme()).WithObjects(pod).Build()
	reap := func() (exists, swept bool) {
		t.Helper()
		if err := pkg8s.ReapRunTuples(ctx, pool, c, az); err != nil {
			t.Fatalf("ReapRunTuples: %v", err)
		}
		return tupleRow(t, pool, runID)
	}

	if exists, swept := reap(); !exists || !swept || holds(t, az, grant) || holds(t, az, owned) {
		t.Fatalf("first sweep: exists=%v swept=%v grant=%v owned=%v", exists, swept, holds(t, az, grant), holds(t, az, owned))
	}

	late := authz.Tuple{User: grant.User, Relation: "ownership", Object: authz.NamespaceObject("late")}
	az.Allow(late.User, late.Relation, late.Object)
	elapseGrace(t, pool)
	if exists, _ := reap(); !exists {
		t.Fatal("row dropped while a pod of the run exists")
	}

	if err := c.Delete(ctx, pod); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `UPDATE run_tuples SET swept_at = now()`); err != nil {
		t.Fatal(err)
	}
	if exists, _ := reap(); !exists {
		t.Fatal("row dropped within the grace period")
	}

	elapseGrace(t, pool)
	if exists, _ := reap(); exists || holds(t, az, late) {
		t.Errorf("final sweep: row exists=%v late tuple=%v, want both gone", exists, holds(t, az, late))
	}
}

// uncleanAuthz never reaches an empty read.
type uncleanAuthz struct{ *authztest.Fake }

func (uncleanAuthz) SweepSubject(context.Context, string) (bool, error) { return false, nil }

type downAuthz struct{ *authztest.Fake }

func (downAuthz) DeleteTuples(context.Context, []authz.Tuple) error { return authz.ErrAuthzUnavailable }

func TestReapRunTuples_KeepsRowUntilClean(t *testing.T) {
	az := authztest.New()
	for name, a := range map[string]authz.Authorizer{
		"no authorizer": nil, "openfga down": downAuthz{az}, "not clean": uncleanAuthz{az},
	} {
		t.Run(name, func(t *testing.T) {
			pool, done := testReapDB(t)
			defer done()
			ctx := context.Background()
			runID, _ := terminalRun(t, pool, az)
			c := fake.NewClientBuilder().WithScheme(pkg8s.Scheme()).Build()

			if err := pkg8s.ReapRunTuples(ctx, pool, c, a); err != nil {
				t.Fatal(err)
			}
			if exists, swept := tupleRow(t, pool, runID); !exists || swept {
				t.Errorf("before a clean sweep: exists=%v swept=%v", exists, swept)
			}
			if _, err := pool.Exec(ctx, `UPDATE run_tuples SET swept_at = now() - interval '1 hour'`); err != nil {
				t.Fatal(err)
			}
			if err := pkg8s.ReapRunTuples(ctx, pool, c, a); err != nil {
				t.Fatal(err)
			}
			if exists, _ := tupleRow(t, pool, runID); !exists {
				t.Error("row dropped without a clean final sweep")
			}
		})
	}
}

func TestReapOnceWith_SweepsTuplesWhenGCFails(t *testing.T) {
	for name, list := range map[string]func(context.Context) error{
		"error": func(context.Context) error { return errors.New("apiserver down") },
		"stall": func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() },
	} {
		t.Run(name, func(t *testing.T) {
			pool, done := testReapDB(t)
			defer done()
			az := authztest.New()
			// A stale orphan: probing it needs the API too.
			orphanID := uuid.New()
			if _, err := pool.Exec(context.Background(),
				`INSERT INTO run_tuples (run_id, tuples, created_at) VALUES ($1, '[]', now() - interval '1 hour')`, orphanID); err != nil {
				t.Fatal(err)
			}
			runID, _ := terminalRun(t, pool, az)
			var probeDeadline time.Time
			c := fake.NewClientBuilder().WithScheme(pkg8s.Scheme()).WithInterceptorFuncs(interceptor.Funcs{
				List: func(ctx context.Context, _ client.WithWatch, _ client.ObjectList, opts ...client.ListOption) error {
					sel := (&client.ListOptions{}).ApplyOptions(opts).LabelSelector
					if sel != nil && strings.Contains(sel.String(), orphanID.String()) {
						probeDeadline, _ = ctx.Deadline()
					}
					return list(ctx)
				},
			}).Build()

			ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
			defer cancel()
			err := pkg8s.ReapOnceWith(ctx, c, time.Hour, nil, pkg8s.ReapOnceOpts{Pool: pool, Authorizer: az})
			if err == nil {
				t.Error("GC error not returned")
			}
			parentDeadline, _ := ctx.Deadline()
			if probeDeadline.IsZero() || !probeDeadline.Before(parentDeadline) {
				t.Errorf("orphan probe deadline = %v, want one before %v", probeDeadline, parentDeadline)
			}
			if ctx.Err() != nil {
				t.Errorf("parent context done on return: %v", ctx.Err())
			}
			if _, swept := tupleRow(t, pool, runID); !swept {
				t.Error("tuples not swept")
			}
		})
	}
}

func TestReapRunTuples_NonTerminalRunIsLeftAlone(t *testing.T) {
	pool, done := testReapDB(t)
	defer done()
	ctx := context.Background()

	projectID, pipelineID := seedProjectPipeline(t, pool)
	runID := uuid.New()
	if _, err := store.CreateRun(ctx, pool, store.CreateRunOpts{
		ID: runID, ProjectID: projectID, PipelineID: pipelineID,
	}); err != nil {
		t.Fatalf("create run: %v", err)
	}
	// Default phase is Pending — non-terminal.

	tup := authz.Tuple{
		User:     authz.UserObject(runID.String()).String(),
		Relation: "create",
		Object:   authz.ProjectObject("lk-proj-2"),
	}
	if err := store.RecordRunTuples(ctx, pool, runID, []authz.Tuple{tup}); err != nil {
		t.Fatalf("record: %v", err)
	}

	az := authztest.New()
	az.Allow(tup.User, tup.Relation, tup.Object)

	c := fake.NewClientBuilder().WithScheme(pkg8s.Scheme()).Build()
	if err := pkg8s.ReapRunTuples(ctx, pool, c, az); err != nil {
		t.Fatalf("ReapRunTuples: %v", err)
	}

	// Tuple stays — primary path owns this run.
	allowed, _ := az.Check(ctx, tup.User, tup.Relation, tup.Object)
	if !allowed {
		t.Errorf("FGA tuple was deleted from in-flight run; should be left alone")
	}
	rec, _ := store.GetRunTuples(ctx, pool, runID)
	if rec == nil {
		t.Errorf("run_tuples row was deleted from in-flight run")
	}
}

// TestReapRunTuples_OrphanRows: a run_tuples row with NO matching runs row is
// only reaped once it is older than 30m (a crash between RecordRunTuples and
// CreateRun); a younger one is a slow trigger and is left alone.
func TestReapRunTuples_OrphanRows(t *testing.T) {
	cases := []struct {
		name       string
		age        time.Duration
		wantReaped bool
	}{
		{"stale_orphan_is_cleaned_up", time.Hour, true},
		{"fresh_orphan_is_left_alone", time.Minute, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pool, done := testReapDB(t)
			defer done()
			ctx := context.Background()

			// Migration 009 dropped run_tuples' FK to runs, so the orphan row
			// inserts directly (no FK to violate). We bypass
			// store.RecordRunTuples because that would require a runs row;
			// we want the orphan precondition.
			orphanID := uuid.New()
			tup := authz.Tuple{
				User:     authz.UserObject(orphanID.String()).String(),
				Relation: "create",
				Object:   authz.ProjectObject("lk-proj-orphan"),
			}
			tuplesJSON := []byte(`[{"user":"` + tup.User + `","relation":"` + tup.Relation + `","object":"` + tup.Object.String() + `"}]`)
			if _, err := pool.Exec(ctx,
				`INSERT INTO run_tuples (run_id, tuples, committed, created_at) VALUES ($1, $2, false, $3)`,
				orphanID, tuplesJSON, time.Now().Add(-tc.age),
			); err != nil {
				t.Fatalf("insert orphan: %v", err)
			}

			az := authztest.New()
			az.Allow(tup.User, tup.Relation, tup.Object)

			c := fake.NewClientBuilder().WithScheme(pkg8s.Scheme()).Build()
			for range 2 {
				if err := pkg8s.ReapRunTuples(ctx, pool, c, az); err != nil {
					t.Fatalf("ReapRunTuples: %v", err)
				}
				elapseGrace(t, pool)
			}

			allowed, _ := az.Check(ctx, tup.User, tup.Relation, tup.Object)
			if allowed == tc.wantReaped {
				t.Errorf("FGA tuple present = %v, want %v", allowed, !tc.wantReaped)
			}
			rec, _ := store.GetRunTuples(ctx, pool, orphanID)
			if (rec == nil) != tc.wantReaped {
				t.Errorf("run_tuples row present = %v, want %v", rec != nil, !tc.wantReaped)
			}
		})
	}
}
