package http_test

import (
	"context"
	"encoding/json"
	stdhttp "net/http"
	"strings"
	"testing"

	"github.com/google/uuid"

	"github.com/datuplet/datuplet/pkg/commitproto"
	"github.com/datuplet/datuplet/pkg/pipelineapi/authz"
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
	me, err := store.GetUserByEmail(context.Background(), s.pool, "a@example.com")
	if err != nil {
		t.Fatal(err)
	}
	// The fake authorizer does not inherit: the editor reads with its own tuple.
	s.fga.Allow(authz.UserObject(me.ID.String()).String(), "describe_effective", authz.ProjectObject("lk-commit"))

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
	if status, out := s.state("POST", "/reset", ""); status != 409 || !strings.Contains(string(out), "--component c1 --abandon") {
		t.Errorf("reset with an unresolved commit: %d %s", status, out)
	}
	if status, out := s.state("POST", "/abandon", `{"component":"c1"}`); status != 409 || !strings.Contains(string(out), run.String()) {
		t.Errorf("abandon while the run is unfinished: %d %s", status, out)
	}
	for body, want := range map[string]int{``: 400, `{"component":"nope"}`: 404, `{"nope":1}`: 400} {
		if status, out := s.state("POST", "/abandon", body); status != want {
			t.Errorf("abandon %q: %d %s, want %d", body, status, out, want)
		}
	}

	s.call(run, "block", commitproto.BlockRequest{Epoch: b.Epoch, IntentID: p.IntentID, Reason: "table gone"}, &commitproto.OKResponse{})
	s.finish(run, "FailedUser")
	if c := s.getState().Components[0]; c.Unresolved == nil || c.Unresolved.State != "blocked" || c.Unresolved.Reason != "table gone" || c.ActiveRunID != nil {
		t.Errorf("state with a blocked commit = %+v", c)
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
