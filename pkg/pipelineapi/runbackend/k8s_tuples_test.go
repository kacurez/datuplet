package runbackend_test

import (
	"context"
	"errors"
	"os"
	"reflect"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/datuplet/datuplet/pkg/pipeline/config"
	"github.com/datuplet/datuplet/pkg/pipeline/iospec"
	"github.com/datuplet/datuplet/pkg/pipelineapi/authz"
	"github.com/datuplet/datuplet/pkg/pipelineapi/authz/authztest"
	pipelineapidb "github.com/datuplet/datuplet/pkg/pipelineapi/db"
	pkg8s "github.com/datuplet/datuplet/pkg/pipelineapi/k8s"
	"github.com/datuplet/datuplet/pkg/pipelineapi/lakekeeper"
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

func tuplePool(t *testing.T) (*pgxpool.Pool, uuid.UUID) {
	t.Helper()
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
	return pool, proj.ID
}

// A timed-out write may still have landed, so the recorded intent must survive
// for the reaper.
func TestK8sBackendTriggerRun_WriteTuplesTimeoutKeepsRunTuples(t *testing.T) {
	pool, projectID := tuplePool(t)
	ctx := context.Background()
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

	_, err = be.TriggerRun(ctx, runbackend.TriggerRequest{ProjectID: projectID, PipelineName: "p", Doc: doc, Warehouse: lakekeeper.Warehouse{Name: "wh", ID: "wh-id"}})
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

func TestRunTuples(t *testing.T) {
	in := []iospec.Input{{Bucket: "raw"}}
	out := []iospec.Output{{Bucket: "raw"}}
	doc := func(in []iospec.Input, out []iospec.Output) *config.Pipeline {
		return &config.Pipeline{Stages: []config.Stage{{Components: []config.Component{{Inputs: in, Outputs: out}}}}}
	}
	wh := lakekeeper.Warehouse{Name: "wh", ID: "wh-id"}
	for _, tc := range []struct {
		name, project string
		warehouse     lakekeeper.Warehouse
		doc           *config.Pipeline
		want          []string
		wantErr       bool
	}{
		{name: "writes", project: "lk", warehouse: wh, doc: doc(nil, out), want: []string{"create", "write"}},
		{name: "reads and writes", project: "lk", warehouse: wh, doc: doc(in, out), want: []string{"create", "write"}},
		{name: "reads only", project: "lk", warehouse: wh, doc: doc(in, nil), want: []string{"select"}},
		{name: "no tables", project: "lk", doc: doc(nil, nil)},
		{name: "no lakekeeper project", doc: doc(in, out)},
		{name: "no warehouse id", project: "lk", warehouse: lakekeeper.Warehouse{Name: "wh"}, doc: doc(in, nil), wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := runbackend.RunTuples("run-1", tc.project, tc.warehouse, tc.doc)
			if (err != nil) != tc.wantErr {
				t.Fatalf("err = %v, wantErr %v", err, tc.wantErr)
			}
			var want []authz.Tuple
			for _, rel := range tc.want {
				want = append(want, authz.Tuple{User: "user:oidc~run-1", Relation: rel, Object: authz.WarehouseObject("wh-id")})
			}
			if !reflect.DeepEqual(got, want) {
				t.Errorf("got %+v, want %+v", got, want)
			}
		})
	}
}

func TestK8sBackendTriggerRun_NoWarehouseIDWritesNothing(t *testing.T) {
	pool, projectID := tuplePool(t)
	ctx := context.Background()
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
	_, err = be.TriggerRun(ctx, runbackend.TriggerRequest{ProjectID: projectID, PipelineName: "p", Doc: doc})
	if err == nil || !strings.Contains(err.Error(), "no warehouse id") {
		t.Fatalf("TriggerRun err = %v, want a missing-id error", err)
	}
	var rows int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM run_tuples").Scan(&rows); err != nil {
		t.Fatal(err)
	}
	if rows != 0 || az.tuples != nil {
		t.Errorf("run_tuples rows = %d, tuples written = %v; want none", rows, az.tuples)
	}
}
