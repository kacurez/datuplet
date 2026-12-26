// Run-identity authorization scenarios: what a run holds in OpenFGA while it
// lives, and that cancel and the reaper take all of it away.
package e2e

import (
	"context"
	"errors"
	"net/http"
	"os"
	"os/exec"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	"github.com/google/uuid"

	"github.com/datuplet/datuplet/pkg/catalogwriter"
	"github.com/datuplet/datuplet/pkg/pipelineapi/authz"
	"github.com/datuplet/datuplet/tests/e2e/framework"
)

// TestAuthz_CancelledRunLosesAccess cancels a run after it has created a table
// and checks that the run's own token is refused for that table and that the
// run identity holds no tuple at all, ownership included.
func TestAuthz_CancelledRunLosesAccess(t *testing.T) {
	h := registrySkipUnlessReady(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()

	kb, err := framework.NewK8sBackend(h, runPrefix)
	if err != nil {
		t.Fatalf("init K8s backend: %v", err)
	}
	defer kb.Cleanup(context.Background())

	runIDCh := make(chan uuid.UUID, 1)
	type outcome struct {
		res *framework.RunResult
		err error
	}
	done := make(chan outcome, 1)
	rendered := renderRegistryFixture(t, "authz-cancel.yaml")
	go func() {
		res, err := kb.RunPipeline(ctx, rendered, framework.RunOpts{
			StorageType: "s3",
			Timeout:     8 * time.Minute,
			OnRunID:     func(id uuid.UUID) { runIDCh <- id },
		})
		done <- outcome{res, err}
	}()
	var runID uuid.UUID
	select {
	case runID = <-runIDCh:
	case o := <-done:
		t.Fatalf("run ended before its id was observed: %v", o.err)
	}
	user := authz.UserObject(runID.String()).String()

	// The second stage's Job exists only once the first stage has committed.
	waitForComponentJob(t, kb.Namespace, runID, "holder", 5*time.Minute)
	waitForRunningPod(t, kb.Namespace, runID, "holder", 2*time.Minute)

	token, err := kb.RunToken(ctx, runID)
	if err != nil {
		t.Fatal(err)
	}
	ns := runPrefix + "-cancel"
	prefix, status, err := framework.CatalogPrefix(ctx, h, token, h.WarehouseName)
	if err != nil || status != http.StatusOK {
		t.Fatalf("catalog config with the live run token: HTTP %d, %v", status, err)
	}
	if status := loadStatus(t, ctx, h, token, prefix, ns, "seed"); status != http.StatusOK {
		t.Fatalf("the live run cannot load the table it created: HTTP %d", status)
	}
	held := subjectTuples(t, ctx, h, user)
	if !slices.ContainsFunc(held, func(tu authz.Tuple) bool { return tu.Relation == "ownership" }) {
		t.Fatalf("run holds no ownership tuple after creating a table: %v", held)
	}

	if err := kb.CancelRun(ctx, runID); err != nil {
		t.Fatal(err)
	}

	waitSubjectEmpty(t, ctx, h, user, 90*time.Second)

	deadline := time.Now().Add(60 * time.Second)
	for {
		status := loadStatus(t, ctx, h, token, prefix, ns, "seed")
		if status == http.StatusNotFound {
			break
		}
		if status != http.StatusOK {
			t.Fatalf("load with the cancelled run's token: HTTP %d, want 404", status)
		}
		if time.Now().After(deadline) {
			t.Fatal("the cancelled run's token still loads the table it created")
		}
		time.Sleep(2 * time.Second)
	}

	// Control: the table is still there, so the refusal is about the identity.
	if status := loadStatus(t, ctx, h, aliceToken(t, ctx, h), prefix, ns, "seed"); status != http.StatusOK {
		t.Fatalf("control load as alice: HTTP %d", status)
	}

	select {
	case o := <-done:
		if o.err != nil {
			t.Fatalf("cancelled run: %v", o.err)
		}
		if o.res.FailureType != "Cancelled" {
			t.Errorf("run ended as %q (success=%v), want Cancelled: %s", o.res.FailureType, o.res.Success, o.res.StatusMessage)
		}
	case <-ctx.Done():
		t.Error("cancelled run never reached a terminal phase")
	}
}

// TestAuthz_FinishedRunHoldsNoTuples runs a pipeline to success and checks that
// a reaper cycle leaves the run identity with no tuple.
func TestAuthz_FinishedRunHoldsNoTuples(t *testing.T) {
	h := registrySkipUnlessReady(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
	defer cancel()

	runID := authzRun(t, ctx, h, runPrefix+"-reaped", func(_ *framework.K8sBackend, runID uuid.UUID) {
		user := authz.UserObject(runID.String()).String()
		grants := subjectTuples(t, ctx, h, user)
		for _, rel := range []string{authz.RelationCreate, authz.RelationWrite} {
			if !slices.ContainsFunc(grants, func(tu authz.Tuple) bool {
				return tu.Relation == rel && tu.Object.Type() == authz.TypeWarehouse
			}) {
				t.Fatalf("live run holds no %s grant on a warehouse: %v", rel, grants)
			}
		}
	})

	jobName := "e2e-reap-" + runID.String()[:8]
	deleteJob, err := framework.TriggerReaper(ctx, jobName)
	if err != nil {
		t.Fatal(err)
	}
	defer deleteJob()
	waitCtx, waitCancel := context.WithTimeout(ctx, 5*time.Minute)
	defer waitCancel()
	if err := framework.WaitReaper(waitCtx, jobName); err != nil {
		t.Fatal(err)
	}

	user := authz.UserObject(runID.String()).String()
	if held := subjectTuples(t, ctx, h, user); len(held) != 0 {
		t.Fatalf("%s holds tuples after a completed reaper Job: %v", user, held)
	}
}

// TestAuthz_RunCannotReadSecondWarehouse checks that a live run's token is
// refused, with 404, a table of another warehouse of the same project. The
// warehouse is created after the trigger, so pipeline-api's first-warehouse
// resolver cannot pick it for this run, and is deleted when the test ends.
func TestAuthz_RunCannotReadSecondWarehouse(t *testing.T) {
	h := registrySkipUnlessReady(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()

	prefix := runPrefix + "-wh"
	kb, err := framework.NewK8sBackend(h, prefix)
	if err != nil {
		t.Fatalf("init K8s backend: %v", err)
	}
	defer kb.Cleanup(context.Background())

	templatePath, err := findPipelineTemplate("k8s/authz-cancel.yaml")
	if err != nil {
		t.Fatal(err)
	}
	rendered, err := framework.RenderPipeline(templatePath, framework.TemplateVars{RunPrefix: prefix})
	if err != nil {
		t.Fatalf("render pipeline: %v", err)
	}
	defer os.Remove(rendered)

	// The holder stage keeps the run live, so no reaper takes its grants away.
	runIDCh := make(chan uuid.UUID, 1)
	done := make(chan error, 1)
	go func() {
		_, err := kb.RunPipeline(ctx, rendered, framework.RunOpts{
			StorageType: "s3",
			Timeout:     8 * time.Minute,
			OnRunID:     func(id uuid.UUID) { runIDCh <- id },
		})
		done <- err
	}()
	var runID uuid.UUID
	select {
	case runID = <-runIDCh:
	case err := <-done:
		t.Fatalf("run ended before its id was observed: %v", err)
	}
	defer func() {
		if err := kb.CancelRun(context.Background(), runID); err != nil {
			t.Error(err)
		}
		<-done
	}()

	waitForComponentJob(t, kb.Namespace, runID, "holder", 5*time.Minute)
	waitForRunningPod(t, kb.Namespace, runID, "holder", 2*time.Minute)

	token, err := kb.RunToken(ctx, runID)
	if err != nil {
		t.Fatal(err)
	}
	second := "e2e-second-" + runID.String()[:8]
	secondPrefix := seedSecondWarehouse(t, ctx, h, second, "seed", "seed")

	if status := loadStatus(t, ctx, h, aliceToken(t, ctx, h), secondPrefix, "seed", "seed"); status != http.StatusOK {
		t.Fatalf("control load as alice: HTTP %d", status)
	}
	if status := loadStatus(t, ctx, h, token, secondPrefix, "seed", "seed"); status != http.StatusNotFound {
		t.Errorf("load in the second warehouse with the run token: HTTP %d, want 404", status)
	}
	if _, status, err := framework.CatalogPrefix(ctx, h, token, second); err != nil || status != http.StatusNotFound {
		t.Errorf("config of the second warehouse with the run token: HTTP %d, %v, want 404", status, err)
	}
	// Control: the token is good, so the refusals are about the warehouse.
	if _, status, err := framework.CatalogPrefix(ctx, h, token, h.WarehouseName); err != nil || status != http.StatusOK {
		t.Errorf("config of the run's own warehouse: HTTP %d, %v", status, err)
	}
}

// seedSecondWarehouse provisions the warehouse name, creates namespace.table in
// it as alice and returns its catalog prefix. All of it is removed at cleanup.
func seedSecondWarehouse(t *testing.T, ctx context.Context, h *framework.FGAHarness, name, namespace, tableName string) string {
	t.Helper()
	remove, err := framework.ProvisionWarehouse(ctx, h, name)
	if err != nil {
		t.Fatalf("provision warehouse %s: %v", name, err)
	}
	t.Cleanup(func() {
		if err := remove(context.Background()); err != nil {
			t.Errorf("remove warehouse %s: %v", name, err)
		}
	})

	aliceCatalog := func(ctx context.Context) (catalog.Catalog, error) {
		cli, err := catalogwriter.NewClient(ctx, catalogwriter.ClientConfig{
			Name:      "datuplet-e2e-second",
			URI:       h.CatalogURI(),
			Warehouse: name,
			ProjectID: h.LakekeeperProjectID,
			TokenProvider: func(ctx context.Context) (string, error) {
				tok, err := framework.MintTestUserImpersonation(ctx, h.Signer, framework.AliceID)
				if err != nil {
					return "", err
				}
				return tok.Reveal(), nil
			},
		})
		if err != nil {
			return nil, err
		}
		return cli.Catalog, nil
	}
	cat, err := aliceCatalog(ctx)
	if err != nil {
		t.Fatalf("open warehouse %s as alice: %v", name, err)
	}
	ident := catalog.ToIdentifier(namespace, tableName)
	if err := cat.CreateNamespace(ctx, catalog.ToIdentifier(namespace), nil); err != nil {
		t.Fatalf("create namespace %s: %v", namespace, err)
	}
	t.Cleanup(func() {
		// A fresh client: the first one's token has expired by now.
		cat, err := aliceCatalog(context.Background())
		if err != nil {
			t.Errorf("open warehouse %s for cleanup: %v", name, err)
			return
		}
		if err := cat.DropTable(context.Background(), ident); err != nil && !errors.Is(err, catalog.ErrNoSuchTable) {
			t.Errorf("drop table %s.%s: %v", namespace, tableName, err)
		}
		if err := cat.DropNamespace(context.Background(), catalog.ToIdentifier(namespace)); err != nil {
			t.Errorf("drop namespace %s: %v", namespace, err)
		}
	})
	schema := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64})
	if _, err := cat.CreateTable(ctx, ident, schema); err != nil {
		t.Fatalf("create table %s.%s: %v", namespace, tableName, err)
	}

	prefix, status, err := framework.CatalogPrefix(ctx, h, aliceToken(t, ctx, h), name)
	if err != nil || status != http.StatusOK {
		t.Fatalf("catalog config of %s as alice: HTTP %d, %v", name, status, err)
	}
	return prefix
}

// authzRun runs http-json-extract under prefix to success. whileLive is called
// right after the trigger, when the run's grants are written and nothing has
// swept them.
func authzRun(t *testing.T, ctx context.Context, h *framework.FGAHarness, prefix string, whileLive func(*framework.K8sBackend, uuid.UUID)) uuid.UUID {
	t.Helper()
	kb, err := framework.NewK8sBackend(h, prefix)
	if err != nil {
		t.Fatalf("init K8s backend: %v", err)
	}
	t.Cleanup(func() { _ = kb.Cleanup(context.Background()) })

	templatePath, err := findPipelineTemplate("k8s/http-json-extract.yaml")
	if err != nil {
		t.Fatal(err)
	}
	rendered, err := framework.RenderPipeline(templatePath, framework.TemplateVars{RunPrefix: prefix})
	if err != nil {
		t.Fatalf("render pipeline: %v", err)
	}
	defer os.Remove(rendered)
	res, err := kb.RunPipeline(ctx, rendered, framework.RunOpts{
		StorageType: "s3",
		Timeout:     3 * time.Minute,
		OnRunID:     func(id uuid.UUID) { whileLive(kb, id) },
	})
	if err != nil {
		t.Fatalf("run pipeline: %v", err)
	}
	if !res.Success {
		t.Fatalf("run failed (exit %d, %s): %s\n%s", res.ExitCode, res.FailureType, res.StatusMessage, res.Logs)
	}
	return res.RunID
}

func aliceToken(t *testing.T, ctx context.Context, h *framework.FGAHarness) string {
	t.Helper()
	tok, err := framework.MintTestUserImpersonation(ctx, h.Signer, framework.AliceID)
	if err != nil {
		t.Fatal(err)
	}
	return tok.Reveal()
}

func loadStatus(t *testing.T, ctx context.Context, h *framework.FGAHarness, token, prefix, namespace, table string) int {
	t.Helper()
	status, err := framework.LoadTableStatus(ctx, h, token, prefix, namespace, table)
	if err != nil {
		t.Fatalf("load %s.%s: %v", namespace, table, err)
	}
	return status
}

func waitForRunningPod(t *testing.T, ns string, runID uuid.UUID, componentName string, timeout time.Duration) {
	t.Helper()
	sel := "datuplet.io/run-id=" + runID.String() + ",datuplet.io/component=" + componentName
	deadline := time.Now().Add(timeout)
	for {
		out, err := exec.Command("kubectl", "get", "pods", "-n", ns, "-l", sel,
			"--field-selector=status.phase=Running", "-o", "name").Output()
		if err == nil && strings.TrimSpace(string(out)) != "" {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("no running pod matching %q in namespace %s after %s", sel, ns, timeout)
		}
		time.Sleep(2 * time.Second)
	}
}

func subjectTuples(t *testing.T, ctx context.Context, h *framework.FGAHarness, user string) []authz.Tuple {
	t.Helper()
	tuples, err := framework.SubjectTuples(ctx, h, user)
	if err != nil {
		t.Fatalf("read tuples of %s: %v", user, err)
	}
	return tuples
}

func waitSubjectEmpty(t *testing.T, ctx context.Context, h *framework.FGAHarness, user string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		tuples := subjectTuples(t, ctx, h, user)
		if len(tuples) == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s still holds tuples after %s: %v", user, timeout, tuples)
		}
		time.Sleep(5 * time.Second)
	}
}
