package http_test

import (
	"context"
	"encoding/json"
	"io"
	stdhttp "net/http"
	"strings"
	"testing"

	"github.com/google/uuid"

	"github.com/datuplet/datuplet/pkg/commitproto"
	"github.com/datuplet/datuplet/pkg/pipelineapi/authz"
	apihttp "github.com/datuplet/datuplet/pkg/pipelineapi/http"
	"github.com/datuplet/datuplet/pkg/pipelineapi/store"
)

type stateBody struct {
	Components []struct {
		Component   string                            `json:"component"`
		Epoch       int64                             `json:"epoch"`
		Checkpoints map[string]commitproto.Checkpoint `json:"checkpoints"`
		ActiveRunID *uuid.UUID                        `json:"active_run_id"`
		LastCommit  *struct {
			RunID  uuid.UUID                 `json:"run_id"`
			Tables []commitproto.TableResult `json:"tables"`
		} `json:"last_commit"`
		Unresolved *struct {
			State  string   `json:"state"`
			Reason string   `json:"reason"`
			Tables []string `json:"tables"`
		} `json:"unresolved"`
	} `json:"components"`
}

func (s *commitServer) state(method, suffix, body string) (int, []byte) {
	s.t.Helper()
	return s.do(method, "/api/v1/projects/"+s.project.String()+"/pipelines/etl/state"+suffix, []byte(body), "")
}

func (s *commitServer) getState() stateBody {
	s.t.Helper()
	status, out := s.state("GET", "", "")
	var b stateBody
	if err := json.Unmarshal(out, &b); status != 200 || err != nil {
		s.t.Fatalf("get state: %d %s %v", status, out, err)
	}
	return b
}

func TestStateRoutes(t *testing.T) {
	s := newCommitServer(t)
	if c := s.getState().Components; len(c) != 1 || c[0].Component != "c1" || c[0].Epoch != 0 || c[0].LastCommit != nil || c[0].Unresolved != nil {
		t.Fatalf("state before any run = %+v", c)
	}

	run := s.run()
	var b commitproto.BeginResponse
	s.call(run, "begin", nil, &b)
	var p commitproto.PrepareResponse
	s.call(run, "prepare", commitproto.PrepareRequest{Epoch: b.Epoch, Intent: testIntent()}, &p)

	c := s.getState().Components[0]
	if c.Unresolved == nil || c.Unresolved.State != "prepared" || c.Unresolved.Tables[0] != "mart.orders" ||
		c.ActiveRunID == nil || *c.ActiveRunID != run {
		t.Errorf("state with a prepared commit = %+v", c)
	}
	if status, out := s.state("POST", "/reset", `{"all":true}`); status != 409 || !strings.Contains(string(out), "--component c1 --abandon") {
		t.Errorf("reset with an unresolved commit: %d %s", status, out)
	}
	if status, out := s.state("POST", "/abandon", `{"component":"c1"}`); status != 409 || !strings.Contains(string(out), run.String()) {
		t.Errorf("abandon while the run is unfinished: %d %s", status, out)
	}
	for body, want := range map[string]int{`{}`: 400, `null`: 400, `{"all":true}`: 400, `{"component":"nope"}`: 404, `{"nope":1}`: 400} {
		if status, out := s.state("POST", "/abandon", body); status != want {
			t.Errorf("abandon %q: %d %s, want %d", body, status, out, want)
		}
	}

	s.call(run, "block", commitproto.BlockRequest{Epoch: b.Epoch, IntentID: p.IntentID, Reason: "table gone"}, &commitproto.OKResponse{})
	s.recordGrants(run)
	s.finish(run, "FailedUser")
	if c := s.getState().Components[0]; c.Unresolved == nil || c.Unresolved.State != "blocked" || c.Unresolved.Reason != "table gone" || c.ActiveRunID != nil {
		t.Errorf("state with a blocked commit = %+v", c)
	}
	// The run is over, but its gateway may still have a commit under way until
	// the reaper has seen the pods gone and dropped the run's grants.
	if status, out := s.state("POST", "/abandon", `{"component":"c1"}`); status != 409 ||
		!strings.Contains(string(out), run.String()) || !strings.Contains(string(out), "try again") {
		t.Errorf("abandon before the run's grants are gone: %d %s", status, out)
	}
	if c := s.getState().Components[0]; c.Unresolved == nil {
		t.Error("a refused abandon dropped the commit")
	}
	if err := store.DeleteRunTuples(context.Background(), s.pool, run); err != nil {
		t.Fatal(err)
	}
	status, out := s.state("POST", "/abandon", `{"component":"c1"}`)
	var abandoned struct {
		State   string
		Tables  []struct{ Table, Status string }
		Warning string
	}
	if err := json.Unmarshal(out, &abandoned); status != 200 || err != nil {
		t.Fatalf("abandon: %d %s %v", status, out, err)
	}
	// No probe is wired, so the tables are unknown.
	if abandoned.State != "blocked" || len(abandoned.Tables) != 1 || abandoned.Tables[0].Status != "unknown" ||
		!strings.Contains(abandoned.Warning, run.String()) {
		t.Errorf("abandon = %s", out)
	}
	if c := s.getState().Components[0]; c.Unresolved != nil || len(c.Checkpoints) != 0 || c.LastCommit != nil {
		t.Errorf("state after abandon = %+v", c)
	}
	if status, out := s.state("POST", "/abandon", `{"component":"c1"}`); status != 404 {
		t.Errorf("abandon twice: %d %s", status, out)
	}

	run = s.run()
	s.call(run, "begin", nil, &b)
	s.call(run, "prepare", commitproto.PrepareRequest{Epoch: b.Epoch, Intent: testIntent()}, &p)
	s.call(run, "complete", completeRequest(b.Epoch, p.IntentID), &commitproto.OKResponse{})
	s.finish(run, "Succeeded")
	c = s.getState().Components[0]
	if c.Checkpoints["orders"].SnapshotID != 7 || c.LastCommit == nil || c.LastCommit.RunID != run || c.LastCommit.Tables[0].SnapshotID != 11 {
		t.Errorf("state after a commit = %+v", c)
	}
	if status, out := s.state("POST", "/reset", `{"component":"nope"}`); status != 404 {
		t.Errorf("reset of an unknown component: %d %s", status, out)
	}
	epoch := c.Epoch
	if status, out := s.state("POST", "/reset", `{"component":"c1"}`); status != 200 || !strings.Contains(string(out), `"reset":1`) {
		t.Errorf("reset: %d %s", status, out)
	}
	if c := s.getState().Components[0]; len(c.Checkpoints) != 0 || c.Epoch <= epoch || c.LastCommit == nil {
		t.Errorf("state after reset = %+v", c)
	}

	// A viewer reads and changes nothing.
	viewer, user := seedUserAndLogin(t, s.pool, s.url, "viewer@example.com", "x")
	s.fga.Allow(authz.UserObject(user.ID.String()).String(), "describe_effective", authz.ProjectObject("lk-commit"))
	editor := s.cookie
	s.cookie = viewer
	s.getState()
	for _, op := range []string{"/reset", "/abandon"} {
		if status, out := s.state("POST", op, `{"component":"c1"}`); status != stdhttp.StatusForbidden {
			t.Errorf("viewer %s: %d %s, want 403", op, status, out)
		}
	}
	outsider, _ := seedUserAndLogin(t, s.pool, s.url, "outsider@example.com", "x")
	s.cookie = outsider
	if status, out := s.state("GET", "", ""); status != stdhttp.StatusForbidden {
		t.Errorf("outsider get: %d %s, want 403", status, out)
	}
	s.cookie = editor
	if status, out := s.do("GET", "/api/v1/projects/"+s.project.String()+"/pipelines/nope/state", nil, ""); status != 404 {
		t.Errorf("unknown pipeline: %d %s", status, out)
	}
}

// recordGrants gives the run the run_tuples row that a trigger writes.
func (s *commitServer) recordGrants(run uuid.UUID) {
	s.t.Helper()
	tuples := []authz.Tuple{{User: authz.UserObject(run.String()).String(), Relation: "write", Object: authz.ProjectObject("lk-commit")}}
	if err := store.RecordRunTuples(context.Background(), s.pool, run, tuples); err != nil {
		s.t.Fatal(err)
	}
}

// change sends a state change as a browser with the session cookie would.
func (s *commitServer) change(op, contentType, body string, header map[string]string) (int, string) {
	s.t.Helper()
	req, err := stdhttp.NewRequest("POST", s.url+"/api/v1/projects/"+s.project.String()+"/pipelines/etl/state/"+op, strings.NewReader(body))
	if err != nil {
		s.t.Fatal(err)
	}
	req.AddCookie(s.cookie)
	req.Header.Set("Content-Type", contentType)
	for k, v := range header {
		req.Header.Set(k, v)
	}
	resp, err := stdhttp.DefaultClient.Do(req)
	if err != nil {
		s.t.Fatal(err)
	}
	defer resp.Body.Close()
	out, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(out)
}

func TestStateChanges_ExplicitAndSameOrigin(t *testing.T) {
	s := newCommitServer(t)
	var b commitproto.BeginResponse
	s.call(s.run(), "begin", nil, &b)

	const js, all = "application/json", `{"all":true}`
	for _, c := range []struct {
		what, contentType, body string
		header                  map[string]string
		want                    int
	}{
		{"form", "application/x-www-form-urlencoded", "component=", nil, 415},
		{"text form that spells JSON", "text/plain", all, nil, 415},
		{"no body", js, "", nil, 400},
		{"null", js, "null", nil, 400},
		{"empty object", js, "{}", nil, 400},
		{"empty component", js, `{"component":""}`, nil, 400},
		{"both", js, `{"component":"c1","all":true}`, nil, 400},
		{"unknown field", js, `{"all":true,"x":1}`, nil, 400},
		{"trailing data", js, `{"all":true} {}`, nil, 400},
		{"cross-site", js, all, map[string]string{"Sec-Fetch-Site": "cross-site"}, 403},
		{"same-site", js, all, map[string]string{"Sec-Fetch-Site": "same-site"}, 403},
		{"other origin", js, all, map[string]string{"Origin": "https://evil.example"}, 403},
		{"null origin", js, all, map[string]string{"Origin": "null"}, 403},
	} {
		if status, out := s.change("reset", c.contentType, c.body, c.header); status != c.want {
			t.Errorf("reset, %s: %d %s, want %d", c.what, status, out, c.want)
		}
		if c.want == 400 {
			continue
		}
		if status, out := s.change("abandon", c.contentType, `{"component":"c1"}`, c.header); status != c.want {
			t.Errorf("abandon, %s: %d %s, want %d", c.what, status, out, c.want)
		}
	}
	if got := s.getState().Components[0].Epoch; got != b.Epoch {
		t.Fatalf("a refused reset moved the epoch %d to %d", b.Epoch, got)
	}
	for what, header := range map[string]map[string]string{
		"no browser":        nil,
		"same origin":       {"Origin": s.url},
		"same origin fetch": {"Origin": s.url, "Sec-Fetch-Site": "same-origin"},
	} {
		if status, out := s.change("reset", js+"; charset=utf-8", all, header); status != 200 || !strings.Contains(out, `"reset":1`) {
			t.Errorf("reset, %s: %d %s", what, status, out)
		}
	}
}

// The tables are looked up while the intent still keeps maintenance away from
// them, and only what was looked at is dropped.
func TestAbandon_ProbesFirst(t *testing.T) {
	s := newCommitServer(t)
	run := s.run()
	var b commitproto.BeginResponse
	s.call(run, "begin", nil, &b)
	var p commitproto.PrepareResponse
	s.call(run, "prepare", commitproto.PrepareRequest{Epoch: b.Epoch, Intent: testIntent()}, &p)
	s.finish(run, "Cancelled")

	during := func() {}
	probed := s.withProbe(func(_ context.Context, _ string, _ *commitproto.PreparedIntent, out []apihttp.TableOutcome) {
		if s.getState().Components[0].Unresolved == nil {
			t.Error("the commit was dropped before its tables were looked up")
		}
		out[0].Status = apihttp.TableCommitted
		during()
	})

	// A run recovers the commit during the probe: first it only holds the
	// component, then it completes.
	next := s.run()
	during = func() { s.call(next, "begin", nil, &b) }
	if status, out := probed.state("POST", "/abandon", `{"component":"c1"}`); status != 409 || !strings.Contains(string(out), next.String()) {
		t.Errorf("abandon while a run recovers the commit: %d %s", status, out)
	}
	s.finish(next, "FailedApplication")
	during = func() { s.call(next, "complete", completeRequest(b.Epoch, p.IntentID), &commitproto.OKResponse{}) }
	if status, out := probed.state("POST", "/abandon", `{"component":"c1"}`); status != 409 || !strings.Contains(string(out), "resolved") {
		t.Errorf("abandon of a commit completed meanwhile: %d %s", status, out)
	}
	if c := s.getState().Components[0]; c.LastCommit == nil || c.Checkpoints["orders"].SnapshotID != 7 {
		t.Errorf("the completed commit was lost: %+v", c)
	}

	// Abandon wins: the gateway is told that its commit is gone.
	run = s.run()
	s.call(run, "begin", nil, &b)
	s.call(run, "prepare", commitproto.PrepareRequest{Epoch: b.Epoch, Intent: testIntent()}, &p)
	s.finish(run, "Cancelled")
	during = func() {}
	if status, out := probed.state("POST", "/abandon", `{"component":"c1"}`); status != 200 || !strings.Contains(string(out), `"committed"`) {
		t.Errorf("abandon: %d %s", status, out)
	}
	s.refused(run, "complete", completeRequest(b.Epoch, p.IntentID), 409, commitproto.KindUnknownIntent)
}

type runCommitsBody struct {
	Components []struct {
		Component string `json:"component"`
		Inputs    []struct {
			Name           string `json:"name"`
			Table          string `json:"table"`
			Bucket         string `json:"bucket"`
			Mode           string `json:"mode"`
			FromSnapshotID int64  `json:"from_snapshot_id,string"`
			ToSnapshotID   int64  `json:"to_snapshot_id,string"`
		} `json:"inputs"`
		Commit *struct {
			IntentID uuid.UUID                 `json:"intent_id"`
			Tables   []commitproto.TableResult `json:"tables"`
		} `json:"commit"`
	} `json:"components"`
}

func TestRunCommits(t *testing.T) {
	s := newCommitServer(t)
	path := "/api/v1/projects/" + s.project.String()
	const doc = `{"name":"etl","stages":[{"name":"s","components":[{"name":"c1","component":"x",
		"inputs":[{"table":"raw.orders"},{"table":"raw.events","alias":"ev","read":{"mode":"window","column":"at","last":"7d"}},{"bucket":"lake"}],
		"outputs":[{"table":"mart.orders"}]}, {"name":"c2","component":"x"}]}]}`
	if err := store.UpdatePipeline(context.Background(), s.pool, s.project, "etl", "", []byte(doc)); err != nil {
		t.Fatal(err)
	}

	commit := func(snapshot int64) uuid.UUID {
		run := s.run()
		var b commitproto.BeginResponse
		s.call(run, "begin", nil, &b)
		var p commitproto.PrepareResponse
		s.call(run, "prepare", commitproto.PrepareRequest{Epoch: b.Epoch, Intent: testIntent()}, &p)
		req := completeRequest(b.Epoch, p.IntentID)
		req.Tables[0].SnapshotID = snapshot
		s.call(run, "complete", req, &commitproto.OKResponse{})
		s.finish(run, "Succeeded")
		return run
	}
	get := func(run uuid.UUID) runCommitsBody {
		t.Helper()
		status, out := s.do("GET", path+"/runs/"+run.String()+"/commits", nil, "")
		var b runCommitsBody
		if err := json.Unmarshal(out, &b); status != 200 || err != nil {
			t.Fatalf("commits: %d %s %v", status, out, err)
		}
		if len(b.Components) != 2 || b.Components[0].Component != "c1" || b.Components[1].Component != "c2" || b.Components[1].Commit != nil {
			t.Fatalf("components = %s", out)
		}
		return b
	}

	first, second, third := commit(11), commit(12), s.run()
	for run, snapshot := range map[uuid.UUID]int64{first: 11, second: 12} {
		c := get(run).Components[0]
		if c.Commit == nil || len(c.Commit.Tables) != 1 || c.Commit.Tables[0].SnapshotID != snapshot {
			t.Errorf("commit of run %s = %+v, want snapshot %d", run, c.Commit, snapshot)
		}
		if len(c.Inputs) != 3 || c.Inputs[0].Name != "orders" || c.Inputs[0].Mode != "new" || c.Inputs[0].ToSnapshotID != 7 ||
			c.Inputs[1].Name != "ev" || c.Inputs[1].Table != "raw.events" || c.Inputs[1].Mode != "window" || c.Inputs[1].ToSnapshotID != 0 ||
			c.Inputs[2].Bucket != "lake" || c.Inputs[2].Mode != "all" {
			t.Errorf("inputs of run %s = %+v", run, c.Inputs)
		}
	}
	if c := get(third).Components[0]; c.Commit != nil || c.Inputs[0].Mode != "all" || c.Inputs[0].ToSnapshotID != 0 {
		t.Errorf("run without a commit = %+v", c)
	}

	if status, _ := s.do("GET", path+"/runs/"+uuid.NewString()+"/commits", nil, ""); status != 404 {
		t.Errorf("unknown run: %d, want 404", status)
	}
	s.cookie, _ = seedUserAndLogin(t, s.pool, s.url, "outsider@example.com", "x")
	if status, _ := s.do("GET", path+"/runs/"+first.String()+"/commits", nil, ""); status != 403 {
		t.Errorf("outsider: %d, want 403", status)
	}
}
