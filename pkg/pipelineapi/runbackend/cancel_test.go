package runbackend_test

import (
	"context"
	"os"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/datuplet/datuplet/pkg/pipelineapi/authz"
	"github.com/datuplet/datuplet/pkg/pipelineapi/authz/authztest"
	pipelineapidb "github.com/datuplet/datuplet/pkg/pipelineapi/db"
	pkg8s "github.com/datuplet/datuplet/pkg/pipelineapi/k8s"
	"github.com/datuplet/datuplet/pkg/pipelineapi/runbackend"
	"github.com/datuplet/datuplet/pkg/pipelineapi/store"
)

func TestCancelRun_SweepsOwnedObjectsAndKeepsRow(t *testing.T) {
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("TEST_DATABASE_URL not set")
	}
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	if _, err := pool.Exec(ctx, "DROP SCHEMA public CASCADE; CREATE SCHEMA public;"); err != nil {
		t.Fatal(err)
	}
	if err := pipelineapidb.Migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	proj, err := store.CreateProject(ctx, pool, "p")
	if err != nil {
		t.Fatal(err)
	}
	pl, err := store.CreatePipeline(ctx, pool, proj.ID, "p", "", []byte(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	runID := uuid.New()
	if _, err := store.CreateRun(ctx, pool, store.CreateRunOpts{ID: runID, ProjectID: proj.ID, PipelineID: pl.ID}); err != nil {
		t.Fatal(err)
	}
	user := authz.UserObject(runID.String()).String()
	grant := authz.Tuple{User: user, Relation: authz.RelationCreate, Object: authz.WarehouseObject("wh-id")}
	if err := store.RecordRunTuples(ctx, pool, runID, []authz.Tuple{grant}); err != nil {
		t.Fatal(err)
	}
	az := authztest.New()
	az.Allow(user, grant.Relation, grant.Object)
	az.Allow(user, "ownership", authz.NamespaceObject("ns1"))

	be := runbackend.NewK8sBackend(runbackend.K8sOpts{
		Client: fake.NewClientBuilder().WithScheme(pkg8s.Scheme()).Build(), DB: pool, Authorizer: az,
	})
	if err := be.CancelRun(ctx, runbackend.CancelRequest{ProjectID: proj.ID, RunID: runID}); err != nil {
		t.Fatalf("CancelRun: %v", err)
	}
	for rel, obj := range map[string]authz.Object{grant.Relation: grant.Object, "ownership": authz.NamespaceObject("ns1")} {
		if ok, _ := az.Check(ctx, user, rel, obj); ok {
			t.Errorf("%s on %s still held", rel, obj)
		}
	}
	var swept bool
	if err := pool.QueryRow(ctx, `SELECT swept_at IS NOT NULL FROM run_tuples WHERE run_id = $1`, runID).Scan(&swept); err != nil || !swept {
		t.Errorf("row swept = %v, %v; want it kept and marked", swept, err)
	}
}
