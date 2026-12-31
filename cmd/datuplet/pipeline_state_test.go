package main

import (
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
)

const stateBody = `{"pipeline":"etl","components":[
 {"component":"load","version":2,"state":{"cursor":"9"},
  "checkpoints":{"orders":{"table":"raw.orders","snapshot_id":"9007199254740993"}},
  "last_commit":{"run_id":"run-1","completed_at":"2026-12-01T10:00:00Z","tables":[{"table":"mart.a","snapshot_id":"5"}]},
  "unresolved":{"state":"blocked","reason":"table mart.a was dropped","run_id":"run-2","tables":["mart.a"],"prepared_at":"2026-12-02T10:00:00Z"}},
 {"component":"report","version":41,"checkpoints":{},"state":{}}
]}`

func stateServer(t *testing.T, calls *[]string) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		*calls = append(*calls, r.Method+" "+r.URL.Path+" "+string(body))
		switch {
		case strings.HasSuffix(r.URL.Path, "/state"):
			_, _ = io.WriteString(w, stateBody)
		case strings.HasSuffix(r.URL.Path, "/reset"):
			_, _ = io.WriteString(w, `{"reset":2}`)
		case strings.Contains(string(body), "held"):
			w.WriteHeader(http.StatusConflict)
			_, _ = io.WriteString(w, `{"error":"another run is not finished"}`)
		default:
			_, _ = io.WriteString(w, `{"tables":[{"table":"mart.a","mode":"append","status":"committed","snapshot_id":"7"}],"warning":"check mart.a"}`)
		}
	}))
	t.Cleanup(srv.Close)
	setHeadlessEnv(t, srv.URL)
	return srv
}

func TestPipelineStateShow(t *testing.T) {
	var calls []string
	stateServer(t, &calls)
	var err error
	out := captureStdout(t, func() { err = runPipelineState([]string{"etl", "--project", "p1"}) })
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"load", "orders", "9007199254740993", "run-1", "2026-12-01T10:00:00Z", "blocked",
		"reason: table mart.a was dropped", `{"cursor":"9"}`, "datuplet pipeline state etl --component load --abandon", "report"} {
		if !strings.Contains(out, want) {
			t.Errorf("output lacks %q:\n%s", want, out)
		}
	}
	// Every component shows its version, one without state too.
	for component, version := range map[string]string{"load": "2", "report": "41"} {
		shown := false
		for _, line := range strings.Split(out, "\n") {
			f := strings.Fields(line)
			shown = shown || len(f) > 2 && f[0] == component && f[1] == version
		}
		if !shown {
			t.Errorf("no row of %s with version %s:\n%s", component, version, out)
		}
	}
	if calls[0] != "GET /api/v1/projects/p1/pipelines/etl/state " {
		t.Errorf("call = %q", calls[0])
	}

	out = captureStdout(t, func() { err = runPipelineState([]string{"etl", "--project", "p1", "--component", "report"}) })
	if err != nil || strings.Contains(out, "load") || !strings.Contains(out, "report") {
		t.Errorf("--component: %v\n%s", err, out)
	}
	out = captureStdout(t, func() { err = runPipelineState([]string{"etl", "--project", "p1", "--json"}) })
	if err != nil || out != stateBody {
		t.Errorf("--json is not the server's body: %v\n%s", err, out)
	}
	if err := runPipelineState([]string{"etl", "--project", "p1", "--component", "nope"}); err == nil {
		t.Error("an unknown component is not an error")
	}
}

func TestPipelineStateChange(t *testing.T) {
	var calls []string
	stateServer(t, &calls)
	for _, args := range [][]string{
		{"etl", "--reset"},
		{"etl", "--abandon"},
		{"etl", "--abandon", "--all"},
		{"etl", "--reset", "--all", "--component", "load"},
		{"etl", "--reset", "--abandon", "--component", "load"},
	} {
		if err := runPipelineState(args); err == nil {
			t.Errorf("%v: no error", args)
		}
	}

	// Without --yes, no answer on stdin means no.
	devNull, err := os.Open(os.DevNull)
	if err != nil {
		t.Fatal(err)
	}
	defer devNull.Close()
	orig := os.Stdin
	os.Stdin = devNull
	defer func() { os.Stdin = orig }()
	_, prompt := captureStdoutAndStderr(t, func() {
		err = runPipelineState([]string{"etl", "--reset", "--all", "--project", "p1"})
	})
	if err == nil || !strings.Contains(err.Error(), "--yes") {
		t.Errorf("unconfirmed reset: %v", err)
	}
	// With the remote and the token from the environment only the id is known.
	if !strings.Contains(prompt, `in project "p1"`) {
		t.Errorf("the prompt does not name the project: %q", prompt)
	}
	if len(calls) != 0 {
		t.Fatalf("calls before confirmation: %v", calls)
	}

	out := captureStdout(t, func() { err = runPipelineState([]string{"etl", "--reset", "--all", "-y", "--project", "p1"}) })
	if err != nil || !strings.Contains(out, "reset 2") || calls[0] != `POST /api/v1/projects/p1/pipelines/etl/state/reset {"all":true}` {
		t.Errorf("reset: %v %q %q", err, out, calls)
	}
	stdout, stderr := captureStdoutAndStderr(t, func() {
		err = runPipelineState([]string{"etl", "--abandon", "--component", "load", "--yes", "--project", "p1"})
	})
	if err != nil || !strings.Contains(stdout, "committed") || !strings.Contains(stderr, "check mart.a") ||
		calls[1] != `POST /api/v1/projects/p1/pipelines/etl/state/abandon {"component":"load"}` {
		t.Errorf("abandon: %v %q %q %q", err, stdout, stderr, calls)
	}
	err = runPipelineState([]string{"etl", "--abandon", "--component", "held", "--yes", "--project", "p1"})
	if err == nil || !strings.Contains(err.Error(), "HTTP 409: another run is not finished") {
		t.Errorf("refusal: %v", err)
	}
}
