// Run-identity authorization scenarios: what a run holds in OpenFGA while it
// lives, and that cancel and the reaper take all of it away.
package e2e

import (
	"context"
	"errors"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"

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
	done := make(chan error, 1)
	rendered := renderRegistryFixture(t, "authz-cancel.yaml")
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
	user := authz.UserObject(runID.String()).String()

	// The second stage's Job exists only once the first stage has committed.
	waitForComponentJob(t, kb.Namespace, runID, "holder", 5*time.Minute)

	token, err := kb.RunToken(ctx, runID)
	if err != nil {
		t.Fatal(err)
	}
	ns := runPrefix + "-cancel"
	asRun := authzVerifier(t, ctx, h, func(context.Context) (string, error) { return token, nil })
	if _, err := asRun.LoadTable(ctx, ns, "seed"); err != nil {
		t.Fatalf("the live run cannot load the table it created: %v", err)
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
		_, err = asRun.LoadTable(ctx, ns, "seed")
		if err != nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the cancelled run's token still loads the table it created")
		}
		time.Sleep(2 * time.Second)
	}
	if errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("load with the run token timed out instead of being refused: %v", err)
	}
	t.Logf("cancelled run refused: %v", err)

	// Control: the table is still there, so the refusal is about the identity.
	asAlice := authzVerifier(t, ctx, h, func(ctx context.Context) (string, error) {
		tok, err := framework.MintTestUserImpersonation(ctx, h.Signer, framework.AliceID)
		if err != nil {
			return "", err
		}
		return tok.Reveal(), nil
	})
	if _, err := asAlice.LoadTable(ctx, ns, "seed"); err != nil {
		t.Fatalf("control load as alice: %v", err)
	}

	select {
	case err := <-done:
		if err != nil {
			t.Errorf("cancelled run: %v", err)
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

	runID := authzRun(t, ctx, h, runPrefix+"-reaped", func(user string) {
		grants := subjectTuples(t, ctx, h, user)
		for _, rel := range []string{authz.RelationCreate, authz.RelationWrite} {
			if !slices.ContainsFunc(grants, func(tu authz.Tuple) bool {
				return tu.Relation == rel && tu.Object.Type() == authz.TypeWarehouse
			}) {
				t.Fatalf("live run holds no %s grant on a warehouse: %v", rel, grants)
			}
		}
	})

	deleteJob, err := framework.TriggerReaper(ctx, "e2e-reap-"+runID.String()[:8])
	if err != nil {
		t.Fatal(err)
	}
	defer deleteJob()

	// Longer than the CronJob's 5 minute schedule, in case the manual Job fails.
	waitSubjectEmpty(t, ctx, h, authz.UserObject(runID.String()).String(), 8*time.Minute)
}

// TestAuthz_RunCannotReadSecondWarehouse checks that a run's warehouse grants
// give it nothing on another warehouse of the same project. The second
// warehouse exists only in OpenFGA, linked to the project by the two structural
// tuples Lakekeeper writes: a real one would become a candidate for
// pipeline-api's first-warehouse resolver and need its own bucket.
func TestAuthz_RunCannotReadSecondWarehouse(t *testing.T) {
	h := registrySkipUnlessReady(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	second := authz.WarehouseObject(uuid.NewString())
	project := authz.ProjectObject(h.LakekeeperProjectID)
	links := []authz.Tuple{
		{User: project.String(), Relation: "project", Object: second},
		{User: second.String(), Relation: "warehouse", Object: project},
	}
	if err := h.Authorizer.WriteTuples(ctx, links); err != nil {
		t.Fatalf("link second warehouse: %v", err)
	}
	defer func() {
		if err := h.Authorizer.DeleteTuples(context.Background(), links); err != nil {
			t.Errorf("unlink second warehouse: %v", err)
		}
	}()

	check := func(user, relation string, obj authz.Object, want bool) {
		t.Helper()
		got, err := h.Authorizer.Check(ctx, user, relation, obj)
		if err != nil {
			t.Fatalf("check %s %s %s: %v", user, relation, obj, err)
		}
		if got != want {
			t.Errorf("check %s %s %s = %v, want %v", user, relation, obj, got, want)
		}
	}
	// Control: the link is effective, a project admin reaches the second warehouse.
	check(authz.UserObject(framework.AliceID.String()).String(), "select_effective", second, true)

	authzRun(t, ctx, h, runPrefix+"-wh", func(user string) {
		var first authz.Object
		for _, tu := range subjectTuples(t, ctx, h, user) {
			if tu.Object.Type() == authz.TypeWarehouse {
				first = tu.Object
			}
		}
		if first.ID() == "" {
			t.Fatal("live run holds no warehouse grant")
		}
		check(user, "select_effective", first, true)
		for _, rel := range []string{"select_effective", "write_effective", "create_effective", "can_get_metadata"} {
			check(user, rel, second, false)
		}
	})
}

// authzRun runs http-json-extract under prefix to success. whileLive is called
// with the run's "user:..." string right after the trigger, when its grants are
// written and nothing has swept them.
func authzRun(t *testing.T, ctx context.Context, h *framework.FGAHarness, prefix string, whileLive func(user string)) uuid.UUID {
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
		OnRunID:     func(id uuid.UUID) { whileLive(authz.UserObject(id.String()).String()) },
	})
	if err != nil {
		t.Fatalf("run pipeline: %v", err)
	}
	if !res.Success {
		t.Fatalf("run failed (exit %d, %s): %s\n%s", res.ExitCode, res.FailureType, res.StatusMessage, res.Logs)
	}
	return res.RunID
}

func authzVerifier(t *testing.T, ctx context.Context, h *framework.FGAHarness, token func(context.Context) (string, error)) *framework.LakekeeperVerifier {
	t.Helper()
	v, err := framework.NewVerifier(ctx, h, token)
	if err != nil {
		t.Fatal(err)
	}
	return v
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
