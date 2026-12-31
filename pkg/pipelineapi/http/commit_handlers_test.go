package http_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	stdhttp "net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/datuplet/datuplet/pkg/commitproto"
	"github.com/datuplet/datuplet/pkg/pipelineapi/auth"
	"github.com/datuplet/datuplet/pkg/pipelineapi/authz"
	"github.com/datuplet/datuplet/pkg/pipelineapi/authz/authztest"
	apihttp "github.com/datuplet/datuplet/pkg/pipelineapi/http"
	"github.com/datuplet/datuplet/pkg/pipelineapi/store"
	"github.com/datuplet/datuplet/pkg/pipelineapi/tokens"
)

type commitServer struct {
	t       *testing.T
	pool    *pgxpool.Pool
	signer  *tokens.Signer
	url     string
	project uuid.UUID
	cookie  *stdhttp.Cookie
	fga     *authztest.Fake
}

// newCommitServer serves a project with the pipeline etl (component c1).
func newCommitServer(t *testing.T) *commitServer {
	t.Helper()
	base, pool, cleanup := freshCLITokenServer(t, true)
	base.Close()
	t.Cleanup(cleanup)
	s := &commitServer{t: t, pool: pool, signer: mustNewSigner(t), fga: authztest.New()}
	ts := s.serve(nil)
	cookie, user, proj := seedProject(t, ts, pool, s.fga, "lk-commit", "data_admin")
	// The fake authorizer does not inherit: the editor reads with its own tuple.
	s.fga.Allow(authz.UserObject(user.ID.String()).String(), "describe_effective", authz.ProjectObject("lk-commit"))
	if _, err := store.CreatePipeline(context.Background(), pool, proj.ID, "etl", "", []byte(validPipelineYAML)); err != nil {
		t.Fatal(err)
	}
	s.url, s.project, s.cookie = ts.URL, proj.ID, cookie
	return s
}

func (s *commitServer) serve(probe apihttp.CommitProbe) *httptest.Server {
	s.t.Helper()
	ts := httptest.NewServer(apihttp.NewServer(s.pool).
		WithSigner(s.signer).
		WithUserResolver(auth.NewPostgresResolver(s.pool, false)).
		WithAuthorizer(s.fga).
		WithProjectReader(apihttp.NewPgxProjectReader(s.pool, s.fga)).
		WithPipelineStore(apihttp.NewPgxPipelineStore(s.pool)).
		WithRunReader(apihttp.NewPgxRunReader(s.pool)).
		WithCommitProbe(probe).
		Handler())
	s.t.Cleanup(ts.Close)
	return ts
}

// withProbe is s with a second server on the same database that has the probe.
func (s *commitServer) withProbe(probe apihttp.CommitProbe) *commitServer {
	s.t.Helper()
	other := *s
	other.url = s.serve(probe).URL
	return &other
}

func (s *commitServer) run() uuid.UUID {
	s.t.Helper()
	return s.runOf("etl")
}

func (s *commitServer) runOf(pipeline string) uuid.UUID {
	s.t.Helper()
	pl, err := store.GetPipelineByName(context.Background(), s.pool, s.project, pipeline)
	if err != nil {
		s.t.Fatal(err)
	}
	id := uuid.New()
	if _, err := store.CreateRun(context.Background(), s.pool, store.CreateRunOpts{ID: id, ProjectID: s.project, PipelineID: pl.ID}); err != nil {
		s.t.Fatal(err)
	}
	return id
}

func (s *commitServer) finish(run uuid.UUID, phase string) {
	s.t.Helper()
	if _, err := store.UpdateRunPhase(context.Background(), s.pool, run, store.UpdateRunPhaseOpts{Phase: phase}); err != nil {
		s.t.Fatal(err)
	}
}

func (s *commitServer) token(run uuid.UUID, lifetime time.Duration) string {
	s.t.Helper()
	ctx := auth.WithCtxUser(context.Background(), &store.User{ID: uuid.New()})
	tok, err := tokens.MintRunToken(ctx, s.signer, tokens.RunSpec{RunID: run.String(), Lifetime: lifetime})
	if err != nil {
		s.t.Fatal(err)
	}
	return tok
}

// post calls an operation of the run's component c1 with the bearer token.
func (s *commitServer) post(token string, run uuid.UUID, component, op string, body any) (int, []byte) {
	s.t.Helper()
	raw, err := json.Marshal(body)
	if err != nil {
		s.t.Fatal(err)
	}
	if text, ok := body.(string); ok {
		raw = []byte(text)
	}
	return s.do("POST", commitproto.RoutePrefix+"/"+run.String()+"/components/"+component+"/"+op, raw, token)
}

func (s *commitServer) do(method, path string, body []byte, token string) (int, []byte) {
	s.t.Helper()
	req, err := stdhttp.NewRequest(method, s.url+path, bytes.NewReader(body))
	if err != nil {
		s.t.Fatal(err)
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	} else {
		req.AddCookie(s.cookie)
	}
	if json.Valid(body) {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := stdhttp.DefaultClient.Do(req)
	if err != nil {
		s.t.Fatal(err)
	}
	defer resp.Body.Close()
	out, err := io.ReadAll(resp.Body)
	if err != nil {
		s.t.Fatal(err)
	}
	return resp.StatusCode, out
}

// call posts as the run itself and decodes a 200 into dst.
func (s *commitServer) call(run uuid.UUID, op string, body, dst any) {
	s.t.Helper()
	status, out := s.post(s.token(run, time.Hour), run, "c1", op, body)
	if status != stdhttp.StatusOK {
		s.t.Fatalf("%s: %d %s", op, status, out)
	}
	if err := commitproto.Decode(bytes.NewReader(out), dst); err != nil {
		s.t.Fatalf("%s: decode %s: %v", op, out, err)
	}
}

func (s *commitServer) refused(run uuid.UUID, op string, body any, wantStatus int, wantKind string) {
	s.t.Helper()
	status, out := s.post(s.token(run, time.Hour), run, "c1", op, body)
	wantRefusal(s.t, op, status, out, wantStatus, wantKind)
}

func wantRefusal(t *testing.T, what string, status int, body []byte, wantStatus int, wantKind string) {
	t.Helper()
	var e commitproto.ErrorResponse
	if err := json.Unmarshal(body, &e); err != nil || status != wantStatus || e.Kind != wantKind || e.Error == "" {
		t.Errorf("%s: %d %s, want %d %s", what, status, body, wantStatus, wantKind)
	}
}

func testIntent() *commitproto.Intent {
	return &commitproto.Intent{
		Inputs: []commitproto.InputRange{{Name: "orders", Table: "raw.orders", TableUUID: uuid.MustParse("aaaaaaaa-0000-0000-0000-000000000001"), ToSnapshotID: 7}},
		Tables: []commitproto.TableIntent{{Namespace: "mart", Table: "orders", TableUUID: uuid.MustParse("aaaaaaaa-0000-0000-0000-000000000002"), Mode: "append",
			Files: []commitproto.File{{Path: "s3://b/1.parquet", Content: commitproto.ContentData, Rows: 1, Bytes: 9}}}},
	}
}

func completeRequest(epoch int64, id uuid.UUID) commitproto.CompleteRequest {
	return commitproto.CompleteRequest{Epoch: epoch, IntentID: id, Tables: []commitproto.TableResult{{Table: "mart.orders", SnapshotID: 11, Files: 1, Rows: 1}}}
}

func TestCommitRoutes_Auth(t *testing.T) {
	s := newCommitServer(t)
	run, other := s.run(), s.run()
	ctx := auth.WithCtxUser(context.Background(), &store.User{ID: run})
	impersonation, err := tokens.MintImpersonation(ctx, s.signer)
	if err != nil {
		t.Fatal(err)
	}
	expired := jwt.NewWithClaims(jwt.SigningMethodRS256, jwt.MapClaims{
		"iss": "datuplet-api", "aud": tokens.TableTokenAudience, "token_kind": tokens.TokenKindRun,
		"sub": run.String(), "run_id": run.String(), "exp": time.Now().Add(-5 * time.Minute).Unix(),
	})
	expired.Header["kid"] = s.signer.KeyID
	expiredToken, err := expired.SignedString(s.signer.Private())
	if err != nil {
		t.Fatal(err)
	}
	for name, c := range map[string]struct {
		token  string
		status int
	}{
		"expired":             {expiredToken, 401},
		"session cookie only": {"", 401},
		"garbage":             {"x", 401},
		"other run":           {s.token(other, time.Hour), 403},
		"other kind":          {impersonation.Reveal(), 401},
	} {
		for _, op := range []string{"begin", "prepare", "check", "complete", "block", "unresolved"} {
			status, out := s.post(c.token, run, "c1", op, map[string]any{})
			wantRefusal(t, name+" "+op, status, out, c.status, commitproto.KindUnauthorized)
		}
	}
	var epochs int
	if err := s.pool.QueryRow(context.Background(), `SELECT count(*) FROM component_state`).Scan(&epochs); err != nil || epochs != 0 {
		t.Errorf("%d components begun by refused calls (%v)", epochs, err)
	}

	status, out := s.post(s.token(run, time.Hour), run, "nope", "begin", nil)
	wantRefusal(t, "component of no pipeline", status, out, 404, commitproto.KindUnknownComponent)
	s.refused(uuid.New(), "begin", nil, 404, commitproto.KindUnknownRun)
	s.finish(run, "Cancelled")
	s.refused(run, "begin", nil, 409, commitproto.KindRunFinished)
}

func TestCommitRoutes_HappyPathAndReplays(t *testing.T) {
	s := newCommitServer(t)
	run := s.run()
	var b commitproto.BeginResponse
	s.call(run, "begin", nil, &b)
	if b.Epoch != 1 || b.Recover != nil || b.AlreadyCommitted != nil || b.Preview {
		t.Fatalf("begin = %+v", b)
	}
	prepare := commitproto.PrepareRequest{Epoch: b.Epoch, Intent: testIntent()}
	var p, p2 commitproto.PrepareResponse
	s.call(run, "prepare", prepare, &p)
	s.call(run, "prepare", prepare, &p2)
	if p.IntentID != p2.IntentID || p.Epoch != b.Epoch || p.CommitKeys["mart.orders"] == "" {
		t.Fatalf("prepare = %+v, repeated %+v", p, p2)
	}

	s.refused(run, "prepare", `{"epoch":1,"nope":1}`, 400, commitproto.KindInvalidRequest)
	bad := testIntent()
	bad.Tables = append(bad.Tables, bad.Tables[0])
	s.refused(run, "prepare", commitproto.PrepareRequest{Epoch: b.Epoch, Intent: bad}, 400, commitproto.KindInvalidRequest)
	raw, err := json.Marshal(prepare)
	if err != nil {
		t.Fatal(err)
	}
	for _, member := range []string{`"table_uuid":"aaaaaaaa-0000-0000-0000-000000000002",`, `"mode":"append",`, `"schema_id":0,`, `"spec_id":0,`} {
		body := strings.Replace(string(raw), member, "", 1)
		if body == string(raw) {
			t.Fatalf("%s is not in %s", member, raw)
		}
		s.refused(run, "prepare", body, 400, commitproto.KindInvalidRequest)
	}
	s.refused(run, "complete", commitproto.CompleteRequest{Epoch: 1, IntentID: p.IntentID}, 400, commitproto.KindInvalidRequest)
	s.refused(run, "complete", completeRequest(1, uuid.New()), 409, commitproto.KindUnknownIntent)

	var ok commitproto.OKResponse
	for range 2 {
		s.call(run, "complete", completeRequest(b.Epoch, p.IntentID), &ok)
	}
	s.refused(run, "prepare", prepare, 409, commitproto.KindAlreadyCommitted)
	var again commitproto.BeginResponse
	s.call(run, "begin", nil, &again)
	if again.AlreadyCommitted == nil || again.AlreadyCommitted.Tables[0].SnapshotID != 11 {
		t.Errorf("begin of a pod retry = %+v", again)
	}
}

func TestCommitRoutes_OverlapAndRecovery(t *testing.T) {
	s := newCommitServer(t)
	a, b := s.run(), s.run()
	var ba, bb commitproto.BeginResponse
	s.call(a, "begin", nil, &ba)
	s.refused(b, "begin", nil, 409, commitproto.KindComponentHeld)
	var p commitproto.PrepareResponse
	s.call(a, "prepare", commitproto.PrepareRequest{Epoch: ba.Epoch, Intent: testIntent()}, &p)
	s.finish(a, "Cancelled")

	s.call(b, "begin", nil, &bb)
	if bb.Recover == nil || bb.Recover.IntentID != p.IntentID || bb.Recover.CommitKeys["mart.orders"] != p.CommitKeys["mart.orders"] || len(bb.Recover.Intent.Tables) != 1 {
		t.Fatalf("begin = %+v", bb)
	}
	s.refused(a, "complete", completeRequest(ba.Epoch, p.IntentID), 409, commitproto.KindStaleEpoch)
	s.refused(b, "prepare", commitproto.PrepareRequest{Epoch: bb.Epoch, Intent: testIntent()}, 409, commitproto.KindIntentUnresolved)
	s.refused(b, "block", commitproto.BlockRequest{Epoch: bb.Epoch, IntentID: p.IntentID}, 400, commitproto.KindInvalidRequest)
	var ok commitproto.OKResponse
	s.call(b, "block", commitproto.BlockRequest{Epoch: bb.Epoch, IntentID: p.IntentID, Reason: "mart.orders was dropped"}, &ok)
	s.refused(b, "begin", nil, 409, commitproto.KindIntentBlocked)
}

// A check is answered with ok only while the commit is the gateway's to make.
func TestCommitRoutes_Check(t *testing.T) {
	s := newCommitServer(t)
	run := s.run()
	var b commitproto.BeginResponse
	s.call(run, "begin", nil, &b)
	var p commitproto.PrepareResponse
	s.call(run, "prepare", commitproto.PrepareRequest{Epoch: b.Epoch, Intent: testIntent()}, &p)
	check := commitproto.CheckRequest{Epoch: b.Epoch, IntentID: p.IntentID}
	for range 2 {
		if status, out := s.post(s.token(run, time.Hour), run, "c1", "check", check); status != 200 || strings.TrimSpace(string(out)) != `{"ok":true}` {
			t.Errorf("check: %d %s", status, out)
		}
	}
	s.refused(run, "check", `{"epoch":1,"nope":1}`, 400, commitproto.KindInvalidRequest)
	s.refused(run, "check", commitproto.CheckRequest{Epoch: b.Epoch, IntentID: uuid.New()}, 409, commitproto.KindUnknownIntent)
	s.refused(run, "check", commitproto.CheckRequest{Epoch: b.Epoch + 1, IntentID: p.IntentID}, 409, commitproto.KindStaleEpoch)
	s.refused(uuid.New(), "check", check, 404, commitproto.KindUnknownRun)
	s.call(run, "complete", completeRequest(b.Epoch, p.IntentID), &commitproto.OKResponse{})
	s.refused(run, "check", check, 409, commitproto.KindIntentCompleted)
}

func TestCommitRoutes_Preview(t *testing.T) {
	s := newCommitServer(t)
	ctx := context.Background()
	run := s.run()
	var b commitproto.BeginResponse
	s.call(run, "begin", nil, &b)
	var p commitproto.PrepareResponse
	var ok commitproto.OKResponse
	s.call(run, "prepare", commitproto.PrepareRequest{Epoch: b.Epoch, Intent: testIntent()}, &p)
	s.call(run, "complete", completeRequest(b.Epoch, p.IntentID), &ok)
	s.finish(run, "Succeeded")
	// The pipeline has a holder and an unresolved intent again.
	run = s.run()
	s.call(run, "begin", nil, &b)
	s.call(run, "prepare", commitproto.PrepareRequest{Epoch: b.Epoch, Intent: testIntent()}, &p)

	preview := func(name string) uuid.UUID {
		id := uuid.New()
		doc := strings.Replace(validPipelineYAML, `"etl"`, `"`+name+`"`, 1)
		if err := store.InsertPreview(ctx, s.pool, &store.Preview{ID: id, ProjectID: s.project, Workspace: "w", Doc: []byte(doc), K8sNamespace: "ns"}, store.PreviewCaps{}); err != nil {
			t.Fatal(err)
		}
		return id
	}
	saved := preview("etl")
	var got commitproto.BeginResponse
	s.call(saved, "begin", nil, &got)
	if !got.Preview || got.Epoch != 0 || got.Recover != nil || got.Checkpoints["orders"].SnapshotID != 7 {
		t.Errorf("begin of a preview = %+v", got)
	}
	got = commitproto.BeginResponse{}
	s.call(preview("draft"), "begin", nil, &got)
	if !got.Preview || len(got.Checkpoints) != 0 {
		t.Errorf("begin of a preview of no saved pipeline = %+v", got)
	}
	s.refused(saved, "prepare", commitproto.PrepareRequest{Intent: testIntent()}, 409, commitproto.KindPreviewIsReadOnly)
	s.refused(saved, "check", commitproto.CheckRequest{Epoch: b.Epoch, IntentID: p.IntentID}, 409, commitproto.KindPreviewIsReadOnly)
	s.refused(saved, "complete", completeRequest(b.Epoch, p.IntentID), 409, commitproto.KindPreviewIsReadOnly)
	s.refused(saved, "block", commitproto.BlockRequest{Epoch: b.Epoch, IntentID: p.IntentID, Reason: "x"}, 409, commitproto.KindPreviewIsReadOnly)

	s.call(run, "complete", completeRequest(b.Epoch, p.IntentID), &ok) // the previews moved no epoch
	if _, err := store.UpdatePreviewPhase(ctx, s.pool, saved, store.UpdatePreviewPhaseOpts{Phase: "Cancelled"}); err != nil {
		t.Fatal(err)
	}
	s.refused(saved, "begin", nil, 409, commitproto.KindRunFinished)
}

func TestPipelineChangesWhileIntentUnresolved(t *testing.T) {
	s := newCommitServer(t)
	run := s.run()
	var b commitproto.BeginResponse
	s.call(run, "begin", nil, &b)
	var p commitproto.PrepareResponse
	s.call(run, "prepare", commitproto.PrepareRequest{Epoch: b.Epoch, Intent: testIntent()}, &p)

	path := "/api/v1/projects/" + s.project.String() + "/pipelines/etl"
	renamed := []byte(strings.Replace(validPipelineYAML, `"c1"`, `"c2"`, 1))
	for _, c := range []struct {
		method string
		body   []byte
	}{{"PUT", renamed}, {"DELETE", nil}} {
		status, out := s.do(c.method, path, c.body, "")
		if status != 409 || !strings.Contains(string(out), "datuplet pipeline state etl --component c1 --abandon") {
			t.Errorf("%s: %d %s, want 409", c.method, status, out)
		}
	}
	edited := []byte(strings.Replace(validPipelineYAML, `"append"`, `"replace"`, 1))
	if status, out := s.do("PUT", path, edited, ""); status != 204 {
		t.Errorf("PUT that keeps the component: %d %s", status, out)
	}

	var ok commitproto.OKResponse
	s.call(run, "complete", completeRequest(b.Epoch, p.IntentID), &ok)
	if status, out := s.do("PUT", path, renamed, ""); status != 409 || !strings.Contains(string(out), run.String()) {
		t.Errorf("PUT while the run is unfinished: %d %s, want 409", status, out)
	}
	s.finish(run, "Succeeded")
	if status, out := s.do("PUT", path, renamed, ""); status != 204 {
		t.Errorf("PUT after the run: %d %s", status, out)
	}
	s.refused(s.run(), "begin", nil, 404, commitproto.KindUnknownComponent)
	if status, out := s.do("DELETE", path, nil, ""); status != 204 {
		t.Errorf("DELETE after complete: %d %s", status, out)
	}
}

// A malformed prepare must not become an empty commit; an explicit one is a
// commit that a pod retry finds done.
func TestCommitRoutes_IntentIsExplicit(t *testing.T) {
	s := newCommitServer(t)
	run := s.run()
	var b commitproto.BeginResponse
	s.call(run, "begin", nil, &b)
	for _, body := range []string{`{"epoch":1}`, `{"epoch":1,"intent":null}`, `{"epoch":1,"Intent":{}}`, `{"epoch":1,"intent":[]}`} {
		s.refused(run, "prepare", body, 400, commitproto.KindInvalidRequest)
	}
	var p commitproto.PrepareResponse
	s.call(run, "prepare", `{"epoch":1,"intent":{}}`, &p)
	var ok commitproto.OKResponse
	s.call(run, "complete", commitproto.CompleteRequest{Epoch: 1, IntentID: p.IntentID}, &ok)
	b = commitproto.BeginResponse{}
	s.call(run, "begin", nil, &b)
	if b.AlreadyCommitted == nil {
		t.Errorf("begin after an empty commit = %+v", b)
	}
}

// The largest intent that is accepted, with the longest names, is completed;
// one more table is refused before anything is stored.
func TestCommitRoutes_AcceptedIntentCanComplete(t *testing.T) {
	s := newCommitServer(t)
	run := s.run()
	var b commitproto.BeginResponse
	s.call(run, "begin", nil, &b)
	in := &commitproto.Intent{}
	var results []commitproto.TableResult
	for i := range commitproto.MaxTables + 1 {
		tbl := commitproto.TableIntent{Namespace: strings.Repeat("b", 63), Table: fmt.Sprintf("t%0127d", i), TableUUID: uuid.New(), Mode: "append", Files: []commitproto.File{}}
		in.Tables = append(in.Tables, tbl)
		results = append(results, commitproto.TableResult{Table: tbl.Name(), SnapshotID: math.MinInt64, Files: math.MaxInt64, Rows: math.MaxInt64})
	}
	s.refused(run, "prepare", commitproto.PrepareRequest{Epoch: b.Epoch, Intent: in}, 413, commitproto.KindInvalidRequest)
	in.Tables, results = in.Tables[:commitproto.MaxTables], results[:commitproto.MaxTables]
	var p commitproto.PrepareResponse
	s.call(run, "prepare", commitproto.PrepareRequest{Epoch: b.Epoch, Intent: in}, &p)
	var ok commitproto.OKResponse
	s.call(run, "complete", commitproto.CompleteRequest{Epoch: b.Epoch, IntentID: p.IntentID, Tables: results}, &ok)
}

func TestCommitRoutes_HostileText(t *testing.T) {
	s := newCommitServer(t)
	run := s.run()
	var b commitproto.BeginResponse
	s.call(run, "begin", nil, &b)
	for name, change := range map[string]func(*commitproto.Intent){
		"input name": func(in *commitproto.Intent) { in.Inputs[0].Name = "a\x00b" },
		"namespace":  func(in *commitproto.Intent) { in.Tables[0].Namespace = "ma\x00rt" },
		"path":       func(in *commitproto.Intent) { in.Tables[0].Files[0].Path = "s3://b/\x00" },
		"null files": func(in *commitproto.Intent) { in.Tables[0].Mode, in.Tables[0].Files = "replace", nil },
	} {
		in := testIntent()
		change(in)
		status, out := s.post(s.token(run, time.Hour), run, "c1", "prepare", commitproto.PrepareRequest{Epoch: b.Epoch, Intent: in})
		wantRefusal(t, name, status, out, 400, commitproto.KindInvalidRequest)
	}

	// State is user data: a NUL in it survives a whole commit.
	in := testIntent()
	in.State = json.RawMessage(`{"cursor":"a\u0000"}`)
	var p commitproto.PrepareResponse
	var ok commitproto.OKResponse
	s.call(run, "prepare", commitproto.PrepareRequest{Epoch: b.Epoch, Intent: in}, &p)
	s.call(run, "complete", completeRequest(b.Epoch, p.IntentID), &ok)
	s.finish(run, "Succeeded")

	run = s.run()
	s.call(run, "begin", nil, &b)
	if string(b.State) != string(in.State) {
		t.Errorf("state = %s", b.State)
	}
	s.call(run, "prepare", commitproto.PrepareRequest{Epoch: b.Epoch, Intent: testIntent()}, &p)
	reason := "bad\x00 " + strings.Repeat("é", 10_000)
	s.call(run, "block", commitproto.BlockRequest{Epoch: b.Epoch, IntentID: p.IntentID, Reason: reason}, &ok)
}

func TestCommitRoutes_ProjectBeingDeleted(t *testing.T) {
	s := newCommitServer(t)
	run := s.run()
	var b commitproto.BeginResponse
	s.call(run, "begin", nil, &b)
	if err := store.StartProjectDeletion(context.Background(), s.pool, s.project); err != nil {
		t.Fatal(err)
	}
	s.refused(run, "begin", nil, 409, commitproto.KindRunFinished)
	s.refused(run, "prepare", commitproto.PrepareRequest{Epoch: b.Epoch, Intent: testIntent()}, 409, commitproto.KindRunFinished)
}

func TestCommitRoutes_HeldIsRetryable(t *testing.T) {
	s := newCommitServer(t)
	a, b := s.run(), s.run()
	var resp commitproto.BeginResponse
	s.call(a, "begin", nil, &resp)
	s.refused(b, "begin", nil, 409, commitproto.KindComponentHeld)
	req, err := stdhttp.NewRequest("POST", s.url+commitproto.RoutePrefix+"/"+b.String()+"/components/c1/begin", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+s.token(b, time.Hour))
	held, err := stdhttp.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	held.Body.Close()
	if held.Header.Get("Retry-After") == "" {
		t.Error("component_held without Retry-After")
	}
	s.finish(a, "Succeeded") // the observer catches up
	s.call(b, "begin", nil, &resp)
}

// The deepest state that a prepare accepts comes back to the gateway that
// recovers the intent, and to the one that begins after it.
func TestCommitRoutes_DeepStateRoundTrips(t *testing.T) {
	s := newCommitServer(t)
	a, b := s.run(), s.run()
	var ba, bb commitproto.BeginResponse
	s.call(a, "begin", nil, &ba)
	in := testIntent()
	deep := func(levels int) json.RawMessage {
		return json.RawMessage(`{"a":` + strings.Repeat("[", levels-1) + "1" + strings.Repeat("]", levels-1) + `}`)
	}
	in.State = deep(201)
	s.refused(a, "prepare", commitproto.PrepareRequest{Epoch: ba.Epoch, Intent: in}, 400, commitproto.KindInvalidRequest)
	in.State = deep(200)
	var p commitproto.PrepareResponse
	s.call(a, "prepare", commitproto.PrepareRequest{Epoch: ba.Epoch, Intent: in}, &p)
	s.finish(a, "FailedApplication")

	s.call(b, "begin", nil, &bb)
	if bb.Recover == nil || string(bb.Recover.Intent.State) != string(in.State) {
		t.Fatalf("begin = %+v", bb)
	}
	bad := completeRequest(bb.Epoch, p.IntentID)
	bad.Tables[0].SnapshotID = 0
	s.refused(b, "complete", bad, 400, commitproto.KindInvalidRequest)
	var ok commitproto.OKResponse
	s.call(b, "complete", completeRequest(bb.Epoch, p.IntentID), &ok)
	s.refused(b, "prepare", commitproto.PrepareRequest{Epoch: bb.Epoch, Intent: testIntent()}, 409, commitproto.KindStaleEpoch)
	bb = commitproto.BeginResponse{}
	s.call(b, "begin", nil, &bb)
	if string(bb.State) != string(in.State) || bb.Checkpoints["orders"].SnapshotID != 7 {
		t.Errorf("begin after the recovery = %+v", bb)
	}
}

// maintainYAML maintains the table that etl writes, and two that it does not.
const maintainYAML = `{"name": "maintain", "stages": [{"name": "s", "components": [
  {"name": "sweep", "component": "iceberg-maintenance", "outputs": [{"table": "mart.orders"}, {"table": "mart.other", "alias": "x"}]},
  {"name": "loader", "component": "x", "inputs": [{"table": "mart.orders"}], "outputs": [{"bucket": "mart"}]}
]}]}`

// Maintenance asks with its own run's token, about the tables it declares.
func TestCommitRoutes_Unresolved(t *testing.T) {
	s := newCommitServer(t)
	ctx := context.Background()
	if _, err := store.CreatePipeline(ctx, s.pool, s.project, "maintain", "", []byte(maintainYAML)); err != nil {
		t.Fatal(err)
	}
	writer, maintainer := s.run(), s.runOf("maintain")
	ask := func(run uuid.UUID, component, namespace, table string) (int, []byte) {
		t.Helper()
		return s.post(s.token(run, time.Hour), run, component, "unresolved", commitproto.UnresolvedRequest{Namespace: namespace, Table: table})
	}
	prepare := func() (int64, uuid.UUID) {
		t.Helper()
		var begun commitproto.BeginResponse
		s.call(writer, "begin", nil, &begun)
		var prepared commitproto.PrepareResponse
		s.call(writer, "prepare", commitproto.PrepareRequest{Epoch: begun.Epoch, Intent: testIntent()}, &prepared)
		return begun.Epoch, prepared.IntentID
	}
	want := func(body string) {
		t.Helper()
		if status, out := ask(maintainer, "sweep", "mart", "orders"); status != 200 || strings.TrimSpace(string(out)) != body {
			t.Errorf("mart.orders: %d %s, want %s", status, out, body)
		}
		// Only the tables the intent writes are held back.
		if status, out := ask(maintainer, "sweep", "mart", "other"); status != 200 || strings.TrimSpace(string(out)) != `{"clear":true}` {
			t.Errorf("mart.other: %d %s", status, out)
		}
	}

	want(`{"clear":true}`)
	epoch, intent := prepare()
	// The answer names no run: it is another pipeline's.
	want(`{"clear":false,"state":"prepared"}`)
	s.call(writer, "block", commitproto.BlockRequest{Epoch: epoch, IntentID: intent, Reason: "table dropped"}, &commitproto.OKResponse{})
	want(`{"clear":false,"state":"blocked"}`)

	for _, c := range []struct{ what, component, namespace, table, kind string }{
		{"undeclared table", "sweep", "raw", "orders", commitproto.KindTableNotDeclared},
		{"only an input or in a bucket entry", "loader", "mart", "orders", commitproto.KindTableNotDeclared},
		{"component of another pipeline", "c1", "mart", "orders", commitproto.KindUnknownComponent},
	} {
		status, out := ask(maintainer, c.component, c.namespace, c.table)
		wantStatus := 403
		if c.kind == commitproto.KindUnknownComponent {
			wantStatus = 404
		}
		wantRefusal(t, c.what, status, out, wantStatus, c.kind)
	}
	preview := uuid.New()
	if err := store.InsertPreview(ctx, s.pool, &store.Preview{ID: preview, ProjectID: s.project, Workspace: "w", Doc: []byte(maintainYAML), K8sNamespace: "ns"}, store.PreviewCaps{}); err != nil {
		t.Fatal(err)
	}
	status, out := ask(preview, "sweep", "mart", "orders")
	wantRefusal(t, "preview", status, out, 409, commitproto.KindPreviewIsReadOnly)

	status, out = ask(maintainer, "sweep", "", "orders")
	wantRefusal(t, "no namespace", status, out, 400, commitproto.KindInvalidRequest)
	status, out = s.post(s.token(maintainer, time.Hour), writer, "sweep", "unresolved", commitproto.UnresolvedRequest{Namespace: "mart", Table: "orders"})
	wantRefusal(t, "other run", status, out, 403, commitproto.KindUnauthorized)
}
