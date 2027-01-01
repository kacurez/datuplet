//go:build integration

package goplane

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/apache/iceberg-go/catalog"
	icebergtable "github.com/apache/iceberg-go/table"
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

	// front is the one of the gateway started last.
	front *gatewayFront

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

// stopPoint is where a gateway dies: from then on it reaches neither
// pipeline-api nor the catalog, and gets the answer to nothing in flight. The
// zero value is no stop. A commit passes them in this order, a recovery from
// check on.
type stopPoint struct {
	op    string
	table int // of before-table and after-table
}

var (
	stopBegin            = stopPoint{op: "begin"}             // the attempt has begun, its answer is lost
	stopPrepareRequest   = stopPoint{op: "prepare-request"}   // pipeline-api does not get it
	stopPrepareResponse  = stopPoint{op: "prepare-response"}  // the intent is stored, the answer is lost
	stopCheck            = stopPoint{op: "check"}             // the first check is not answered
	stopCompleteRequest  = stopPoint{op: "complete-request"}  // pipeline-api does not get it
	stopCompleteResponse = stopPoint{op: "complete-response"} // the intent is completed, the answer is lost
)

// stopBeforeTable stops when the commit of the intent's n-th table, from 1, is
// about to reach the catalog, stopAfterTable once the catalog made it and before
// its answer. Tables are committed in the intent's order then: exactly the ones
// before it are committed.
func stopBeforeTable(n int) stopPoint { return stopPoint{"before-table", n} }
func stopAfterTable(n int) stopPoint  { return stopPoint{"after-table", n} }

func (p stopPoint) String() string {
	if p.table > 0 {
		return fmt.Sprintf("%s-%d", p.op, p.table)
	}
	return p.op
}

// The stop points around a request to pipeline-api, by its operation.
var (
	stopRequests  = map[string]stopPoint{"prepare": stopPrepareRequest, "check": stopCheck, "complete": stopCompleteRequest}
	stopResponses = map[string]stopPoint{"begin": stopBegin, "prepare": stopPrepareResponse, "complete": stopCompleteResponse}
)

// gatewayFront is what a gateway reaches pipeline-api and Lakekeeper through.
// It serves requests concurrently.
type gatewayFront struct {
	h    *commitHarness
	stop stopPoint
	hold func(op string)
	cat  catalog.Catalog // not through the front

	mu   sync.Mutex
	dead bool
	open map[string]int // commits per table whose answer, and so the stop, is not decided
}

// deciding counts a commit of the named table as undecided until the returned
// function is called.
func (f *gatewayFront) deciding(name string) (decided func()) {
	add := func(n int) {
		f.mu.Lock()
		defer f.mu.Unlock()
		f.open[name] += n
	}
	add(1)
	return func() { add(-1) }
}

func (f *gatewayFront) undecided(name string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.open[name] > 0
}

// dies kills the gateway if p is its stop point, and reports whether it is dead.
func (f *gatewayFront) dies(p stopPoint) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	if p != (stopPoint{}) && p == f.stop {
		f.dead = true
	}
	return f.dead
}

func (f *gatewayFront) isDead() bool { return f.dies(stopPoint{}) }

// serve passes a request on, unless the gateway is dead before it or after it.
// answered, if set, is called in between.
func (f *gatewayFront) serve(w http.ResponseWriter, r *http.Request, to http.Handler, before, after stopPoint, answered func()) {
	const gone = "the gateway is dead" // 410 is not retried
	if f.dies(before) {
		http.Error(w, gone, http.StatusGone)
		return
	}
	answer := httptest.NewRecorder()
	to.ServeHTTP(answer, r)
	if answered != nil {
		answered()
	}
	if answer.Code >= 300 {
		after = stopPoint{} // it had no effect
	}
	if f.dies(after) {
		http.Error(w, gone, http.StatusGone)
		return
	}
	maps.Copy(w.Header(), answer.Header())
	w.WriteHeader(answer.Code)
	w.Write(answer.Body.Bytes()) //nolint:errcheck
}

func (f *gatewayFront) pipelineAPI() http.Handler {
	proxy := httputil.NewSingleHostReverseProxy(f.h.api)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		op := path.Base(r.URL.Path)
		f.serve(w, r, proxy, stopRequests[op], stopResponses[op], func() {
			if f.hold != nil {
				f.hold(op)
			}
		})
	})
}

var tablePath = regexp.MustCompile(`/namespaces/([^/]+)/tables/([^/]+)$`)

func (f *gatewayFront) lakekeeper() http.Handler {
	to, err := url.Parse(f.h.fx.lakekeeperBase())
	f.h.must(err)
	proxy := httputil.NewSingleHostReverseProxy(to)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var before, after stopPoint
		// A commit is a POST to the table.
		if m := tablePath.FindStringSubmatch(r.URL.Path); m != nil && r.Method == http.MethodPost && f.stop.table > 0 {
			n, err := f.turn(r.Context(), m[1]+"."+m[2])
			if err != nil {
				f.h.t.Errorf("%s: commit of %s.%s: %v", f.stop, m[1], m[2], err)
			}
			if n > 0 {
				before, after = stopBeforeTable(n), stopAfterTable(n)
				defer f.deciding(m[1] + "." + m[2])()
			}
		}
		f.serve(w, r, proxy, before, after, nil)
	})
}

// turn waits until the tables before the named one in the stored intent are
// committed and it is decided whether the gateway died at that, or it is dead. A
// table can have its snapshot a while before the front has the answer. It returns
// the table's number, 0 if no stored intent has it.
func (f *gatewayFront) turn(ctx context.Context, name string) (int, error) {
	intents, err := store.ListUnresolvedIntents(ctx, f.h.db, f.h.pipeline)
	if err != nil || len(intents) == 0 {
		return 0, err
	}
	in := intents[0]
	n := 1 + slices.IndexFunc(in.Intent.Tables, func(t commitproto.TableIntent) bool { return t.Name() == name })
	for i := range max(n-1, 0) {
		t := &in.Intent.Tables[i]
		for deadline := time.Now().Add(30 * time.Second); !f.isDead(); time.Sleep(20 * time.Millisecond) {
			tbl, err := f.cat.LoadTable(ctx, catalog.ToIdentifier(t.Namespace, t.Table))
			if err != nil {
				return n, err
			}
			// In this order: a commit of this gateway is undecided from before its
			// snapshot exists.
			if snapshotsWith(tbl, "datuplet.commit-key", in.CommitKeys[t.Name()]) > 0 && !f.undecided(t.Name()) {
				break
			}
			if time.Now().After(deadline) {
				return n, fmt.Errorf("%s, which is before it, was not committed", t.Name())
			}
		}
	}
	return n, nil
}

// snapshotsWith counts the snapshots of tbl whose summary has the property.
func snapshotsWith(tbl *icebergtable.Table, key, value string) (n int) {
	for _, s := range tbl.Metadata().Snapshots() {
		if s.Summary != nil && s.Summary.Properties[key] == value {
			n++
		}
	}
	return n
}

// stopped checks that the gateway started last died at its stop point, and what
// it left in the catalog and in the database. run prepared the commit, or would
// have, of tables, which are <bucket>.<table> in the intent's order.
func (h *commitHarness) stopped(run uuid.UUID, tables ...string) {
	h.t.Helper()
	stop := h.front.stop
	if stop == (stopPoint{}) || !h.front.isDead() {
		h.t.Fatalf("the gateway did not get to its stop point %q", stop)
	}
	prepared, recorded, committed := true, false, 0
	switch stop.op {
	case "begin", "prepare-request":
		prepared = false
	case "before-table":
		committed = stop.table - 1
	case "after-table":
		committed = stop.table
	case "complete-request":
		committed = len(tables)
	case "complete-response":
		prepared, recorded, committed = false, true, len(tables)
	}
	in := h.unresolved()
	if (in != nil) != prepared || in != nil && (in.Blocked || in.RunID != run || len(in.Intent.Tables) != len(tables)) {
		h.t.Fatalf("%s: intent %+v, want one: %v", stop, in, prepared)
	}
	var records int
	h.must(h.db.QueryRow(context.Background(), "SELECT count(*) FROM component_commits WHERE run_id = $1", run).Scan(&records))
	if (records == 1) != recorded || records > 1 {
		h.t.Fatalf("%s: %d records of the commit, want one: %v", stop, records, recorded)
	}
	cat, err := resolver(h.t, h.fx).Catalog(context.Background())
	h.must(err)
	for i, name := range tables {
		if in != nil && in.Intent.Tables[i].Name() != name {
			h.t.Fatalf("%s: table %d of the intent is %s, want %s", stop, i+1, in.Intent.Tables[i].Name(), name)
		}
		ns, tbl, _ := strings.Cut(name, ".")
		n := 0
		got, err := cat.LoadTable(context.Background(), catalog.ToIdentifier(ns, tbl))
		if !errors.Is(err, catalog.ErrNoSuchTable) {
			h.must(err)
			n = snapshotsWith(got, "datuplet.run-id", run.String())
		}
		if want := map[bool]int{true: 1}[i < committed]; n != want {
			h.t.Fatalf("%s: %s has %d commits of the run, want %d", stop, name, n, want)
		}
	}
}

// gateway starts a gateway of run that dies at stop. It fails like NewServerV2.
func (h *commitHarness) gateway(run uuid.UUID, stop stopPoint, outputs ...iospec.Output) (*datagateway.ServerV2, error) {
	h.t.Helper()
	cat, err := resolver(h.t, h.fx).Catalog(context.Background())
	h.must(err)
	h.front = &gatewayFront{h: h, stop: stop, hold: h.hold, cat: cat, open: map[string]int{}}
	front := httptest.NewServer(h.front.pipelineAPI())
	h.t.Cleanup(front.Close)
	lakekeeper := httptest.NewServer(h.front.lakekeeper())
	h.t.Cleanup(lakekeeper.Close)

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
		LakekeeperURL: lakekeeper.URL + "/catalog", PipelineAPIJWKSURL: front.URL + jwksPath, RunTokenPath: tokenPath, HTTPAddr: httpAddr,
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
	// waitHTTP sleeps a second between its tries, and there are many gateways.
	for range 100 {
		if conn, err := net.Dial("tcp", httpAddr); err == nil {
			conn.Close()
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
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
