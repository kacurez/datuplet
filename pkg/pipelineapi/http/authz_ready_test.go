package http_test

import (
	"context"
	"encoding/json"
	"io"
	stdhttp "net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/datuplet/datuplet/pkg/pipelineapi/apps"
	"github.com/datuplet/datuplet/pkg/pipelineapi/authz"
	"github.com/datuplet/datuplet/pkg/pipelineapi/authz/authztest"
	apihttp "github.com/datuplet/datuplet/pkg/pipelineapi/http"
	"github.com/datuplet/datuplet/pkg/pipelineapi/preview"
	"github.com/datuplet/datuplet/pkg/pipelineapi/projectgate"
	"github.com/datuplet/datuplet/pkg/pipelineapi/queryproxy"
	"github.com/datuplet/datuplet/pkg/pipelineapi/runbackend"
	"github.com/datuplet/datuplet/pkg/pipelineapi/storage"
)

// The embedded nil interfaces panic if a handler gets past authorization.
type (
	unreachedPipelines struct{ apihttp.PipelineStore }
	unreachedRuns      struct{ apihttp.RunReader }
	unreachedBackend   struct{ runbackend.Backend }
	unreachedRegistry  struct {
		apihttp.ComponentRegistryWriter
	}
)

type loginResolver struct{ stubResolver }

func (loginResolver) SupportsLogin() bool { return true }

// TestServer_AuthzGuard starts a fully wired server before the model pin
// exists, then writes the pin: guarded routes go from 503 to their handler's
// own answer on the same server.
func TestServer_AuthzGuard(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	fga := authztest.NewOpenFGA(t)
	deferred := authz.NewDeferred()
	go deferred.Run(ctx, func(ctx context.Context) (*authz.OpenFGAAuthorizer, error) {
		return authz.Connect(ctx, fga.URL, "", authztest.StoreName, authztest.ModelVersion, 5*time.Second)
	}, time.Millisecond, 10*time.Millisecond)

	signer := testSignerAndKey(t)
	gate := &projectgate.Gate{
		LakekeeperProjectIDFor: func(context.Context, uuid.UUID) (string, error) { return "lk", nil },
		Authorizer:             deferred,
	}
	core, err := queryproxy.NewCore(queryproxy.Config{WorkerURL: "http://127.0.0.1:1", Gate: gate}, signer)
	if err != nil {
		t.Fatal(err)
	}
	tokenFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokenFile, []byte("service"), 0o400); err != nil {
		t.Fatal(err)
	}
	serviceToken, err := apps.LoadServiceToken(tokenFile)
	if err != nil {
		t.Fatal(err)
	}
	uiDir := t.TempDir()
	const index = "<!doctype html><title>ui fixture</title>"
	if err := os.WriteFile(filepath.Join(uiDir, "index.html"), []byte(index), 0o600); err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(apihttp.NewServer(nil).
		WithSigner(signer).
		WithPublicURL("http://pipeline-api").
		WithStaticDir(uiDir).
		WithUserResolver(loginResolver{}).
		WithAuthorizer(deferred).
		WithAuthzReady(deferred.Ready()).
		WithServerAdmin(deferred).
		WithComponentAdmin(unreachedRegistry{}).
		WithProjectReader(stubProjects{}).
		WithPipelineStore(unreachedPipelines{}).
		WithRunReader(unreachedRuns{}).
		WithRunBackend(unreachedBackend{}).
		WithPreviews(preview.New(preview.Deps{})).
		WithSecrets(fake.NewClientBuilder().Build(), time.Now).
		WithStorage(&storage.Service{}).
		WithProjectGate(gate).
		WithQueryService(core.HTTPHandler()).
		WithQueryCore(core).
		WithLocalQueryMint(apihttp.NewLocalQueryMintHandler(signer, false)).
		WithApps(apps.NewStore(nil), &apps.RecorderIdentity{}).
		WithAppsInternal(serviceToken).
		Handler())
	defer ts.Close()

	request := func(method, path string) (int, string) {
		t.Helper()
		req, err := stdhttp.NewRequest(method, ts.URL+path, nil)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := stdhttp.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("%s %s: %v", method, path, err)
		}
		defer resp.Body.Close()
		var body struct{ Kind string }
		_ = json.NewDecoder(resp.Body).Decode(&body)
		return resp.StatusCode, body.Kind
	}

	p := "/api/v1/projects/" + uuid.NewString()
	id := uuid.NewString()
	st := "/api/v1/storage/projects/" + uuid.NewString() + "/tables"
	guarded := []struct {
		method, path string
		ready        int
	}{
		{"GET", "/api/v1/auth/me", 200},
		{"POST", "/api/v1/query/token", 403},
		{"GET", "/api/v1/projects", 200},
		{"GET", p, 403},
		{"POST", p + "/pipelines/validate", 403},
		{"PUT", p + "/pipelines/x", 403},
		{"GET", p + "/pipelines", 403},
		{"GET", p + "/pipelines/x", 403},
		{"DELETE", p + "/pipelines/x", 403},
		{"POST", p + "/pipelines/x/runs", 403},
		{"GET", p + "/runs", 403},
		{"GET", p + "/runs/" + id, 403},
		{"POST", p + "/runs/" + id + "/cancel", 403},
		{"POST", p + "/previews", 403},
		{"GET", p + "/previews", 403},
		{"DELETE", p + "/previews", 403},
		{"GET", p + "/previews/" + id, 403},
		{"DELETE", p + "/previews/" + id, 403},
		{"POST", p + "/previews/" + id + "/cancel", 403},
		{"GET", p + "/secrets", 403},
		{"PUT", p + "/secrets/k", 403},
		{"DELETE", p + "/secrets/k", 403},
		{"GET", p + "/apps", 403},
		{"PUT", p + "/apps/a", 403},
		{"POST", p + "/apps/a/tokens", 403},
		{"PUT", "/api/v1/admin/components/c", 403},
		{"DELETE", "/api/v1/admin/components/c", 403},
		{"GET", st, 403},
		{"GET", st + "/n/t/info", 403},
		{"GET", st + "/n/t/schema", 403},
		{"GET", st + "/n/t/preview", 403},
		{"GET", st + "/n/t/snapshots", 403},
		{"DELETE", st + "/n/t", 403},
		{"POST", st + "/n/t/compact", 403},
		{"POST", p + "/query", 403},
		{"POST", "/internal/v1/projects/" + id + "/query", 401},
		{"POST", "/internal/v1/impersonate", 401},
		{"POST", "/internal/v1/sessions/verify", 401},
		{"GET", "/internal/v1/apps/" + id + "/a/resolve", 401},
	}

	for _, g := range guarded {
		if code, kind := request(g.method, g.path); code != 503 || kind != "authz_not_ready" {
			t.Errorf("before ready: %s %s = %d kind %q, want 503 authz_not_ready", g.method, g.path, code, kind)
		}
	}
	for _, path := range []string{"/healthz", "/.well-known/openid-configuration", "/api/v1/auth/jwks.json"} {
		if code, _ := request("GET", path); code != 200 {
			t.Errorf("before ready: GET %s = %d, want 200", path, code)
		}
	}
	for _, c := range []struct {
		method, path string
		code         int
		body         string
	}{
		{"POST", "/api/v1/auth/login", 400, "invalid request body"},
		{"GET", "/ui/", 200, index},
	} {
		req, err := stdhttp.NewRequest(c.method, ts.URL+c.path, nil)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := stdhttp.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("%s %s: %v", c.method, c.path, err)
		}
		body, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		if err != nil {
			t.Fatal(err)
		}
		if resp.StatusCode != c.code || !strings.Contains(string(body), c.body) {
			t.Errorf("before ready: %s %s = %d %q, want %d containing %q", c.method, c.path, resp.StatusCode, body, c.code, c.body)
		}
	}
	if code, _ := request("GET", "/healthz/authz"); code != 503 {
		t.Errorf("before ready: /healthz/authz = %d, want 503", code)
	}

	fga.Pinned.Store(true)
	select {
	case <-deferred.Ready():
	case <-time.After(10 * time.Second):
		t.Fatal("authorization never became ready")
	}

	for _, g := range guarded {
		code, kind := request(g.method, g.path)
		if kind == "authz_not_ready" || code != g.ready {
			t.Errorf("after ready: %s %s = %d kind %q, want %d", g.method, g.path, code, kind, g.ready)
		}
	}
	if code, _ := request("GET", "/healthz/authz"); code != 200 {
		t.Errorf("after ready: /healthz/authz = %d, want 200", code)
	}
}

func TestServer_HealthzAuthz_Disabled(t *testing.T) {
	rec := httptest.NewRecorder()
	apihttp.NewServer(nil).Handler().ServeHTTP(rec, httptest.NewRequest("GET", "/healthz/authz", nil))
	if rec.Code != 200 || rec.Body.String() != "{\"authz\":\"disabled\"}\n" {
		t.Errorf("got %d %s", rec.Code, rec.Body)
	}
}
