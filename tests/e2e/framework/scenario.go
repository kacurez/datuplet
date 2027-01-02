package framework

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/datuplet/datuplet/pkg/catalogwriter"
)

// sharedHarness is the per-process FGAHarness wired up at TestMain.
// SetSharedHarness is the single setter; RunScenario reads it lazily
// per scenario. Stays nil when E2E_K8S=1 was not set.
var (
	sharedHarnessMu sync.RWMutex
	sharedHarness   *FGAHarness
)

// SetSharedHarness installs the per-process FGAHarness. Called once
// from TestMain after SetupFGABootstrap returns. Calling it twice in
// the same process replaces the existing pointer (mostly useful for
// testing the harness itself).
func SetSharedHarness(h *FGAHarness) {
	sharedHarnessMu.Lock()
	defer sharedHarnessMu.Unlock()
	sharedHarness = h
}

// SharedHarness returns the per-process FGAHarness or nil if
// SetSharedHarness hasn't been called. Scenarios skip when it's nil
// — the dev's missing the bootstrap step.
func SharedHarness() *FGAHarness {
	sharedHarnessMu.RLock()
	defer sharedHarnessMu.RUnlock()
	return sharedHarness
}

// The object store of charts/datuplet-dev, with its default credentials.
const (
	storeAccessKey    = "datuplet"
	storeSecretKey    = "datuplet-dev"
	storeBucket       = "datuplet"
	storeLocalAddress = "localhost:30900"
)

// Scenario defines an end-to-end test scenario.
type Scenario struct {
	Name        string
	Description string
	K8sPipeline string // relative path to K8s pipeline YAML template (empty = skip)
	RunTwice    bool   // for write-mode tests
	ExpectError bool
	Assertions  []Assertion

	// User, when non-nil, overrides which TestUser identity the K8s backend
	// mints the per-run JWT for. Defaults to AliceID (project_admin) when
	// zero. Used by FGA-grant-matrix scenarios that need to assert
	// per-user authorization outcomes.
	User uuid.UUID

	// SkipReason, when non-empty, causes RunScenario to t.Skip the scenario
	// with the given message. Used to mark scenarios blocked on upstream-library
	// or component-redesign work that's tracked separately.
	SkipReason string

	// Timeout overrides the default per-scenario outer context (5 min) and
	// the K8s backend's per-pipeline wait deadline (3 min). When zero, the
	// existing defaults stand. Used by long-running proofs that need a
	// larger budget than the regression suite's small scenarios.
	Timeout time.Duration
}

// Assertion defines a single check to run after pipeline execution.
type Assertion struct {
	Type string // "row_count", "schema", "table_exists", "browse_table_succeeds", "exit_code", "failure_type"

	Bucket string // bucket name (may contain {{.RunPrefix}})
	Table  string

	ExpectedCount    int
	ExpectedColumns  map[string]string // for schema
	ExpectedExitCode int               // for exit_code
	ExpectedFailure  string            // for failure_type
}

// RunScenario is the main test runner for an e2e scenario.
// It executes the scenario against the K8s backend, rendering pipeline
// templates, executing pipelines, and checking assertions.
func RunScenario(t *testing.T, sc Scenario, runPrefix string, pipelinesDir string) {
	t.Helper()

	// Per-scenario skip. Surfaced via Scenario.SkipReason for tests blocked
	// on upstream-library or component-redesign work.
	if sc.SkipReason != "" {
		t.Skip(sc.SkipReason)
		return
	}

	h := SharedHarness()
	if h == nil {
		SkipOrFail(t, "K8s e2e requires E2E_K8S=1 and SetupFGABootstrap to have run in TestMain — see framework/bootstrap.go")
		return
	}

	if err := PreCheck(); err != nil {
		SkipOrFail(t, "precheck failed: %v", err)
		return
	}

	if sc.K8sPipeline == "" {
		t.Skipf("no K8s pipeline template defined for scenario %s", sc.Name)
		return
	}

	outerTimeout := 5 * time.Minute
	if sc.Timeout > 0 {
		outerTimeout = sc.Timeout
	}
	ctx, cancel := context.WithTimeout(context.Background(), outerTimeout)
	defer cancel()

	kb, err := NewK8sBackend(h, runPrefix)
	if err != nil {
		t.Fatalf("init K8s backend: %v", err)
	}
	// Override RunAsUser when the scenario declares a specific
	// test identity (FGA-matrix scenarios). Zero UUID falls
	// through to the default AliceID set by NewK8sBackend.
	if sc.User != uuid.Nil {
		kb.RunAsUser = sc.User
	}

	defer kb.Cleanup(ctx)

	// Before the run, so that a scenario whose data cannot be checked fails at
	// once. The lakekeeper-vended Resolver makes assertions hit
	// lakekeeper-allocated UUID-keyed paths.
	var queryTarget QueryTarget
	if readsData(sc.Assertions) {
		queryTarget = NewK8sQueryTarget(ctx, t, h)
	}

	vars := TemplateVars{RunPrefix: runPrefix}

	// Render the pipeline template.
	templatePath := pipelinesDir + "/" + sc.K8sPipeline
	rendered, err := RenderPipeline(templatePath, vars)
	if err != nil {
		t.Fatalf("render pipeline template %s: %v", templatePath, err)
	}
	defer os.Remove(rendered)

	// Run the pipeline (optionally twice for append/full-load tests).
	runs := 1
	if sc.RunTwice {
		runs = 2
	}

	var lastResult *RunResult
	for i := 0; i < runs; i++ {
		result, err := kb.RunPipeline(ctx, rendered, RunOpts{
			StorageType: "s3",
			Timeout:     sc.Timeout,
		})
		if err != nil {
			t.Fatalf("run pipeline (attempt %d/%d): %v", i+1, runs, err)
		}
		lastResult = result

		if sc.ExpectError && result.Success {
			t.Fatalf("expected pipeline to fail but it succeeded (attempt %d/%d)\n  logs: %s", i+1, runs, result.Logs)
		}
		if !sc.ExpectError && !result.Success {
			t.Fatalf("expected pipeline to succeed but it failed (attempt %d/%d, exit code %d, type %s)\n  message: %s\n  logs: %s",
				i+1, runs, result.ExitCode, result.FailureType, result.StatusMessage, result.Logs)
		}
	}

	// On assertion failure, dump the run's gateway + component logs. A run
	// can reach Succeeded (component exit 0) yet leave nothing committed —
	// e.g. the Data Gateway's inline commit never lands the table, so a
	// read-back assertion fails with lakekeeper NoSuchTable. RunPipeline
	// captured those logs into lastResult.Logs at Succeeded, *before* the
	// deferred kb.Cleanup deletes the per-project pods; the
	// end-of-job workflow dump runs after that cleanup and finds nothing, so
	// this is the only place the commit-path evidence survives. Registered
	// after the run loop so it does not double-dump run failures (those
	// already print logs via t.Fatalf above); as a defer (LIFO before
	// Cleanup) it still fires when an assertion calls t.Fatalf.
	defer func() {
		if t.Failed() && lastResult != nil {
			t.Logf("run diagnostics (run_id=%s, namespace=%s) — gateway + component logs captured at Succeeded:\n%s",
				lastResult.RunID, kb.Namespace, lastResult.Logs)
		}
	}()

	// Run assertions.
	for _, a := range sc.Assertions {
		bucket := strings.ReplaceAll(a.Bucket, "{{.RunPrefix}}", runPrefix)

		switch a.Type {
		case "exit_code":
			if lastResult.ExitCode != a.ExpectedExitCode {
				t.Errorf("exit code mismatch: got %d, want %d", lastResult.ExitCode, a.ExpectedExitCode)
			}

		case "failure_type":
			if lastResult.FailureType != a.ExpectedFailure {
				t.Errorf("failure type mismatch: got %q, want %q", lastResult.FailureType, a.ExpectedFailure)
			}

		case "table_exists":
			AssertTableExists(t, queryTarget, bucket, a.Table)

		case "browse_table_succeeds":
			AssertBrowseTableSucceeds(t, queryTarget, bucket, a.Table)

		case "row_count":
			AssertRowCount(t, queryTarget, bucket, a.Table, a.ExpectedCount)

		case "schema":
			AssertSchema(t, queryTarget, bucket, a.Table, a.ExpectedColumns)

		default:
			t.Errorf("unknown assertion type: %q", a.Type)
		}
	}
}

// readsData reports whether one of the assertions reads a table, and so needs a
// query target.
func readsData(assertions []Assertion) bool {
	return slices.ContainsFunc(assertions, func(a Assertion) bool {
		return a.Type != "exit_code" && a.Type != "failure_type"
	})
}

// NewK8sQueryTarget is the query target scenario assertions read through: the
// object store at storeLocalAddress plus a lakekeeper resolver as alice. It fails
// the test when either, or the duckdb CLI, is unavailable: a scenario that gets
// here runs against a cluster, and must not pass without its data assertions.
func NewK8sQueryTarget(ctx context.Context, t *testing.T, h *FGAHarness) QueryTarget {
	t.Helper()
	if _, err := exec.LookPath("duckdb"); err != nil {
		t.Fatalf("the data assertions need the duckdb CLI: %v", err)
	}
	ns := os.Getenv("DATUPLET_E2E_NAMESPACE")
	if ns == "" {
		ns = "datuplet-e2e"
	}
	stop, err := reachStore(storeLocalAddress, ns, 30*time.Second)
	if err != nil {
		t.Fatalf("the data assertions need the object store: %v", err)
	}
	t.Cleanup(stop)
	resolver, err := buildK8sVerifier(ctx, h)
	if err != nil {
		t.Fatalf("build lakekeeper verifier: %v", err)
	}
	return QueryTarget{
		S3Endpoint:  storeLocalAddress,
		S3AccessKey: storeAccessKey,
		S3SecretKey: storeSecretKey,
		S3Bucket:    storeBucket,
		Resolver:    resolver,
	}
}

// buildK8sVerifier opens a lakekeeper REST catalog connection scoped
// to the harness's per-suite Project. Uses the alice impersonation
// token so the verifier itself has read access (alice is project_admin
// in the FGA matrix). FGA-matrix scenarios can override the token via
// NewVerifier directly.
//
// The token is minted fresh each scenario rather than cached because
// MintImpersonation has a 60-second TTL — a long-running suite will
// otherwise hit an expired token mid-assertion.
func buildK8sVerifier(ctx context.Context, h *FGAHarness) (*LakekeeperVerifier, error) {
	tp := func(ctx context.Context) (string, error) {
		tok, err := MintTestUserImpersonation(ctx, h.Signer, AliceID)
		if err != nil {
			return "", err
		}
		return tok.Reveal(), nil
	}
	// LakekeeperVerifier holds the tokenProvider closure and invokes it
	// per LocationFor call so tokens never expire on long pipeline runs.
	return NewVerifier(ctx, h, catalogwriter.TokenProvider(tp))
}

// reachStore makes sure that the object store answers at addr, localhost:<port>.
// scripts/e2e-port-forward.sh forwards that port for the whole suite; when
// nothing listens there, reachStore starts a port-forward of its own, which stop
// ends, and waits for it.
func reachStore(addr, namespace string, wait time.Duration) (stop func(), err error) {
	listening := func() bool {
		conn, err := net.DialTimeout("tcp", addr, 2*time.Second)
		if err != nil {
			return false
		}
		conn.Close()
		return true
	}
	if listening() {
		return func() {}, nil
	}

	_, port, err := net.SplitHostPort(addr)
	if err != nil {
		return nil, err
	}
	var output bytes.Buffer
	cmd := exec.Command("kubectl", "port-forward", "-n", namespace, "svc/datuplet-dev-object-store", port+":9000")
	cmd.Stdout, cmd.Stderr = &output, &output
	what := fmt.Sprintf("nothing listens on %s and `%s`", addr, strings.Join(cmd.Args, " "))
	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("%s did not start: %w", what, err)
	}
	stop = func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
	}
	// Also after kubectl ended: the script's port-forward can have taken the port.
	for deadline := time.Now().Add(wait); time.Now().Before(deadline); time.Sleep(500 * time.Millisecond) {
		if listening() {
			return stop, nil
		}
	}
	stop()
	return nil, fmt.Errorf("%s did not change that within %s: %s", what, wait, strings.TrimSpace(output.String()))
}
