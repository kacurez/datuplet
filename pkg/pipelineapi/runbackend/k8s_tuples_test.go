package runbackend_test

import (
	"context"
	"errors"
	"os"
	"reflect"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/datuplet/datuplet/pkg/pipeline/config"
	"github.com/datuplet/datuplet/pkg/pipelineapi/authz"
	"github.com/datuplet/datuplet/pkg/pipelineapi/authz/authztest"
	pipelineapidb "github.com/datuplet/datuplet/pkg/pipelineapi/db"
	pkg8s "github.com/datuplet/datuplet/pkg/pipelineapi/k8s"
	"github.com/datuplet/datuplet/pkg/pipelineapi/runbackend"
	"github.com/datuplet/datuplet/pkg/pipelineapi/store"
)

type timedOutWrites struct {
	*authztest.Fake
	tuples []authz.Tuple
}

func (a *timedOutWrites) WriteTuples(_ context.Context, ts []authz.Tuple) error {
	a.tuples = ts
	return context.DeadlineExceeded
}

// A timed-out write may still have landed, so the recorded intent must survive
// for the reaper.
func TestK8sBackendTriggerRun_WriteTuplesTimeoutKeepsRunTuples(t *testing.T) {
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("TEST_DATABASE_URL not set; skipping DB-backed test")
	}
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatalf("pgx pool: %v", err)
	}
	t.Cleanup(pool.Close)
	if _, err := pool.Exec(ctx, "DROP SCHEMA public CASCADE; CREATE SCHEMA public;"); err != nil {
		t.Fatalf("reset: %v", err)
	}
	if err := pipelineapidb.Migrate(ctx, pool); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	proj, err := store.CreateProject(ctx, pool, "proj")
	if err != nil {
		t.Fatal(err)
	}
	if err := store.SetLakekeeperProjectID(ctx, pool, proj.ID, "lk-project"); err != nil {
		t.Fatal(err)
	}
	doc, err := config.Parse(minimalPipelineDoc())
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	az := &timedOutWrites{Fake: authztest.New()}
	be := runbackend.NewK8sBackend(runbackend.K8sOpts{
		Client:      fake.NewClientBuilder().WithScheme(pkg8s.Scheme()).Build(),
		RunInserter: stubInserter{},
		ProjectNS:   stubProjectNS{},
		Minter:      stubMinter{},
		DB:          pool,
		Authorizer:  az,
	})

	_, err = be.TriggerRun(ctx, runbackend.TriggerRequest{ProjectID: proj.ID, PipelineName: "p", Doc: doc})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("TriggerRun err = %v, want context.DeadlineExceeded", err)
	}
	if len(az.tuples) == 0 {
		t.Fatal("no tuples attempted")
	}
	var runID uuid.UUID
	if err := pool.QueryRow(ctx, "SELECT run_id FROM run_tuples").Scan(&runID); err != nil {
		t.Fatalf("run_tuples row: %v", err)
	}
	rec, err := store.GetRunTuples(ctx, pool, runID)
	if err != nil || rec == nil {
		t.Fatalf("GetRunTuples = %v, %v", rec, err)
	}
	if rec.Committed || !reflect.DeepEqual(rec.Tuples, az.tuples) {
		t.Errorf("record = %+v, want uncommitted with %+v", rec, az.tuples)
	}
}
