//go:build integration

package goplane

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/pem"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/datuplet/datuplet/pkg/commitproto"
	"github.com/datuplet/datuplet/pkg/datagateway"
	"github.com/datuplet/datuplet/pkg/pipeline/iospec"
	"github.com/datuplet/datuplet/pkg/pipelineapi/auth"
	pipelineapidb "github.com/datuplet/datuplet/pkg/pipelineapi/db"
	apihttp "github.com/datuplet/datuplet/pkg/pipelineapi/http"
	"github.com/datuplet/datuplet/pkg/pipelineapi/store"
	"github.com/datuplet/datuplet/pkg/pipelineapi/tokens"
)

const (
	harnessComponent = "loader"
	jwksPath         = "/api/v1/auth/jwks.json"
)

// commitHarness runs gateways of one pipeline's component against the shared
// Lakekeeper and the real pipeline-api handlers on a Postgres database of its
// own.
type commitHarness struct {
	t        *testing.T
	fx       *fixture
	db       *pgxpool.Pool
	api      *url.URL
	signer   *tokens.Signer
	project  uuid.UUID
	pipeline uuid.UUID

	// hold, if set, is called for each request to pipeline-api of the gateways
	// started from then on, after it took effect and before its answer.
	hold func(op string)

	// inputs, and the preview if one is set, are of the gateways started from
	// then on.
	inputs  []iospec.Input
	preview *datagateway.PreviewConfig
}

func newCommitHarness(t *testing.T) *commitHarness {
	t.Helper()
	h := &commitHarness{t: t, fx: sharedFixture(t)}
	ctx := context.Background()
	dsn := func(db string) string {
		return fmt.Sprintf("postgres://postgres:%s@127.0.0.1:%d/%s?sslmode=disable", pgPassword, h.fx.pgPort, db)
	}
	admin, err := pgxpool.New(ctx, dsn("postgres"))
	h.must(err)
	defer admin.Close()
	name := "harness_" + uuid.NewString()[:8]
	_, err = admin.Exec(ctx, "CREATE DATABASE "+name)
	h.must(err)
	h.db, err = pgxpool.New(ctx, dsn(name))
	h.must(err)
	t.Cleanup(h.db.Close)
	h.must(pipelineapidb.Migrate(ctx, h.db))

	key, err := rsa.GenerateKey(rand.Reader, 2048)
	h.must(err)
	der, err := x509.MarshalPKCS8PrivateKey(key)
	h.must(err)
	keyPath := filepath.Join(t.TempDir(), "key.pem")
	h.must(os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}), 0o600))
	h.signer, err = tokens.LoadPrivateKeyFromPEMFile(keyPath, "harness")
	h.must(err)
	api := httptest.NewServer(apihttp.NewServer(h.db).WithSigner(h.signer).Handler())
	t.Cleanup(api.Close)
	h.api, err = url.Parse(api.URL)
	h.must(err)

	project, err := store.CreateProject(ctx, h.db, "harness")
	h.must(err)
	h.must(store.SetLakekeeperProjectID(ctx, h.db, project.ID, h.fx.projectID))
	doc := `{"name":"daily","stages":[{"name":"s","components":[{"name":"` + harnessComponent + `","component":"x:1","outputs":[{"bucket":"raw"}]}]}]}`
	pipeline, err := store.CreatePipeline(ctx, h.db, project.ID, "daily", "", []byte(doc))
	h.must(err)
	h.project, h.pipeline = project.ID, pipeline.ID
	return h
}

func (h *commitHarness) must(err error) {
	h.t.Helper()
	if err != nil {
		h.t.Fatal(err)
	}
}

// newRun returns a run of the pipeline, after finishing the one before it.
func (h *commitHarness) newRun(finished ...uuid.UUID) uuid.UUID {
	h.t.Helper()
	for _, run := range finished {
		_, err := store.UpdateRunPhase(context.Background(), h.db, run, store.UpdateRunPhaseOpts{Phase: "Failed"})
		h.must(err)
	}
	id := uuid.New()
	_, err := store.CreateRun(context.Background(), h.db, store.CreateRunOpts{ID: id, ProjectID: h.project, PipelineID: h.pipeline})
	h.must(err)
	return id
}

// stopPoint is where a gateway dies: around a request of the commit protocol,
// before pipeline-api gets it or after it took effect. The gateway gets no
// useful answer to it or to a later one. The zero value is no stop.
type stopPoint struct {
	op    string // begin, prepare, complete or block
	after bool
}

// gateway starts a gateway of run that dies at stop. It fails like NewServerV2.
func (h *commitHarness) gateway(run uuid.UUID, stop stopPoint, outputs ...iospec.Output) (*datagateway.ServerV2, error) {
	h.t.Helper()
	proxy := httputil.NewSingleHostReverseProxy(h.api)
	hold := h.hold
	stopped := false // the gateway makes one request at a time
	front := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if path.Base(r.URL.Path) == stop.op && !stopped {
			if stopped = true; stop.after {
				proxy.ServeHTTP(httptest.NewRecorder(), r)
			}
		}
		if stopped {
			http.Error(w, "the gateway is dead", http.StatusGone) // not retried
			return
		}
		if hold != nil {
			answer := httptest.NewRecorder()
			proxy.ServeHTTP(answer, r)
			hold(path.Base(r.URL.Path))
			w.WriteHeader(answer.Code)
			w.Write(answer.Body.Bytes()) //nolint:errcheck
			return
		}
		proxy.ServeHTTP(w, r)
	}))
	h.t.Cleanup(front.Close)

	token, err := tokens.MintRunToken(auth.WithCtxUser(context.Background(), &store.User{ID: uuid.New()}), h.signer,
		tokens.RunSpec{RunID: run.String(), ProjectID: h.fx.projectID, Warehouse: h.fx.warehouseName, Lifetime: time.Hour})
	h.must(err)
	tokenPath := filepath.Join(h.t.TempDir(), "token")
	h.must(os.WriteFile(tokenPath, []byte(token), 0o600))
	h.t.Setenv("RUN_ID", run.String())
	httpAddr := fmt.Sprintf("127.0.0.1:%d", freePort(h.t))
	srv, err := datagateway.NewServerV2(&datagateway.Config{
		RunID: run.String(), PipelineName: "daily", ComponentName: harnessComponent, Outputs: outputs,
		Inputs: h.inputs, Preview: h.preview,
		LakekeeperURL: h.fx.catalogURL(), PipelineAPIJWKSURL: front.URL + jwksPath, RunTokenPath: tokenPath, HTTPAddr: httpAddr,
	}, Factory)
	if err != nil {
		return nil, err
	}
	served := make(chan error, 1)
	go func() { served <- srv.ServeWithHTTP(fmt.Sprintf("127.0.0.1:%d", freePort(h.t))) }()
	h.t.Cleanup(func() {
		srv.Close()
		<-served
	})
	waitHTTP(context.Background(), h.t, "http://"+httpAddr+"/health")
	return srv, nil
}

// unresolved returns the component's stored intent, nil if it has none.
func (h *commitHarness) unresolved() *store.UnresolvedIntent {
	h.t.Helper()
	intents, err := store.ListUnresolvedIntents(context.Background(), h.db, h.pipeline)
	h.must(err)
	if len(intents) == 0 {
		return nil
	}
	return intents[0]
}

// committed returns the result pipeline-api has of the run's commit, nil
// without one.
func (h *commitHarness) committed(run uuid.UUID) *commitproto.CommitRecord {
	h.t.Helper()
	resp, err := store.BeginComponent(context.Background(), h.db, run, harnessComponent)
	h.must(err)
	return resp.AlreadyCommitted
}
