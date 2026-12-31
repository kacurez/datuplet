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
	"github.com/datuplet/datuplet/pkg/pipelineapi/store"
)

func TestTriggerRun_FullRefresh(t *testing.T) {
	ts, pool, fakeAuthz, cleanup := freshServerWithK8s(t)
	defer cleanup()
	ctx := context.Background()

	cookie, alice := seedUserAndLogin(t, pool, ts.URL, "a@example.com", "x")
	proj, _ := store.CreateProject(ctx, pool, "proj")
	seedProjectAuthz(t, pool, fakeAuthz, alice.ID, proj.ID, "editor")
	pl, err := store.CreatePipeline(ctx, pool, proj.ID, "etl", "", []byte(validPipelineYAML))
	if err != nil {
		t.Fatal(err)
	}

	trigger := func(body string) (int, map[string]string) {
		t.Helper()
		req, _ := stdhttp.NewRequest("POST", ts.URL+"/api/v1/projects/"+proj.ID.String()+"/pipelines/etl/runs", strings.NewReader(body))
		req.AddCookie(cookie)
		resp, err := stdhttp.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		out := map[string]string{}
		raw, _ := io.ReadAll(resp.Body)
		_ = json.Unmarshal(raw, &out)
		return resp.StatusCode, out
	}
	stored := func(id string) bool {
		t.Helper()
		full, err := store.RunFullRefresh(ctx, pool, uuid.MustParse(id))
		if err != nil {
			t.Fatal(err)
		}
		return full
	}

	for body, want := range map[string]bool{"": false, "{}": false, `{"fullRefresh":false}`: false, `{"fullRefresh":true}`: true} {
		status, out := trigger(body)
		if status != 201 || stored(out["id"]) != want {
			t.Errorf("body %q: status %d, %v, want full refresh %v", body, status, out, want)
		}
		// The pipeline has no input in read.mode new.
		if (out["warning"] != "") != want {
			t.Errorf("body %q: warning %q", body, out["warning"])
		}
	}
	for _, body := range []string{`{"full_refresh":true}`, `{"fullRefresh":"yes"}`, `{} {}`, `[`} {
		if status, out := trigger(body); status != 400 {
			t.Errorf("body %q: status %d %v, want 400", body, status, out)
		}
	}

	if _, err := pool.Exec(ctx, `INSERT INTO component_state(pipeline_id, component, state) VALUES ($1, 'c1', '{"cursor":1}')`, pl.ID); err != nil {
		t.Fatal(err)
	}
	if status, out := trigger(`{"fullRefresh":true}`); status != 201 || out["warning"] != "" {
		t.Errorf("with a component state: status %d, %v, want no warning", status, out)
	}

	doc := `{"name":"etl","stages":[{"name":"s","components":[{"name":"c1","component":"sql-transform","version":"dev",
		"inputs":[{"table":"raw.events","read":{"mode":"new"}}],"outputs":[{"table":"mart.events","write":{"mode":"append"}}],
		"config":{"sql":"SELECT 1"}}]}]}`
	if err := store.UpdatePipeline(ctx, pool, proj.ID, "etl", "", []byte(doc)); err != nil {
		t.Fatal(err)
	}
	if status, out := trigger(`{"fullRefresh":true}`); status != 201 || out["warning"] != "" {
		t.Errorf("with a new input: status %d, %v, want no warning", status, out)
	}
}

func TestFullRefreshRun(t *testing.T) {
	s := newCommitServer(t)
	pl, err := store.GetPipelineByName(context.Background(), s.pool, s.project, "etl")
	if err != nil {
		t.Fatal(err)
	}
	for _, full := range []bool{true, false} {
		run := uuid.New()
		if _, err := store.CreateRun(context.Background(), s.pool, store.CreateRunOpts{ID: run, ProjectID: s.project, PipelineID: pl.ID, FullRefresh: full}); err != nil {
			t.Fatal(err)
		}
		var b commitproto.BeginResponse
		s.call(run, "begin", nil, &b)
		if b.FullRefresh != full {
			t.Errorf("begin of a run with full refresh %v: %v", full, b.FullRefresh)
		}
		path := "/api/v1/projects/" + s.project.String() + "/runs"
		for _, p := range []string{path + "/" + run.String(), path + "/" + run.String() + "/commits", path} {
			status, out := s.do("GET", p, nil, "")
			// The list holds the earlier, full-refresh run too.
			if want := full || p == path; status != 200 || strings.Contains(string(out), `"full_refresh":true`) != want {
				t.Errorf("GET %s: %d %s, want full refresh %v", p, status, out, want)
			}
		}
		s.finish(run, "Succeeded")
	}
}
