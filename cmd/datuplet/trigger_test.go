package main

import (
	"context"
	"encoding/json"
	"flag"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// --- pure helper tests ---

// TestPhaseTerminalAndExitCode pins which phases are terminal and the exit-code
// contract's zero/non-zero split: Succeeded exits 0, every other terminal phase
// (FailedUser, FailedApplication, Cancelled, Expired) exits non-zero.
func TestPhaseTerminalAndExitCode(t *testing.T) {
	const (
		notChecked = iota
		zero
		nonZero
	)
	tests := []struct {
		phase        string
		wantTerminal bool
		wantExit     int // notChecked | zero | nonZero
	}{
		{"Pending", false, notChecked},
		{"Running", false, notChecked},
		{"Succeeded", true, zero},
		{"FailedUser", true, nonZero},
		{"FailedApplication", true, nonZero},
		{"Cancelled", true, nonZero},
		{"Expired", true, nonZero},
		{"", false, notChecked},
		{"Unknown", false, notChecked},
	}
	for _, tc := range tests {
		t.Run(tc.phase, func(t *testing.T) {
			if got := isTerminalPhase(tc.phase); got != tc.wantTerminal {
				t.Errorf("isTerminalPhase(%q) = %v, want %v", tc.phase, got, tc.wantTerminal)
			}
			got := exitCodeForPhase(tc.phase)
			switch tc.wantExit {
			case zero:
				if got != 0 {
					t.Errorf("exitCodeForPhase(%q) = %d, want 0", tc.phase, got)
				}
			case nonZero:
				if got == 0 {
					t.Errorf("exitCodeForPhase(%q) = 0, want non-zero", tc.phase)
				}
			}
		})
	}
}

// --- HTTP-layer tests ---

// fakeServer returns an httptest.Server that responds to the three
// endpoints triggerRun / getRun / cancelRun call. Tests configure the
// behaviour via the passed closures.
type fakeBehaviour struct {
	onTrigger func(w http.ResponseWriter, r *http.Request)
	onGet     func(w http.ResponseWriter, r *http.Request)
	onCancel  func(w http.ResponseWriter, r *http.Request)
}

func newFakeServer(t *testing.T, b fakeBehaviour) *httptest.Server {
	t.Helper()
	mux := http.NewServeMux()
	mux.HandleFunc("/api/v1/projects/", func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/runs"):
			if b.onTrigger != nil {
				b.onTrigger(w, r)
			} else {
				http.Error(w, "onTrigger not configured", http.StatusInternalServerError)
			}
		case r.Method == http.MethodGet && strings.Contains(r.URL.Path, "/runs/"):
			if b.onGet != nil {
				b.onGet(w, r)
			} else {
				http.Error(w, "onGet not configured", http.StatusInternalServerError)
			}
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/cancel"):
			if b.onCancel != nil {
				b.onCancel(w, r)
			} else {
				http.Error(w, "onCancel not configured", http.StatusInternalServerError)
			}
		default:
			http.NotFound(w, r)
		}
	})
	return httptest.NewServer(mux)
}

func TestTriggerRunDecodesCreateResponseShape(t *testing.T) {
	srv := newFakeServer(t, fakeBehaviour{
		onTrigger: func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]string{
				"id":     "00000000-0000-0000-0000-00000000abcd",
				"status": "Pending",
				"k8s_ns": "datuplet",
			})
		},
	})
	defer srv.Close()
	created, err := triggerRun(context.Background(), srv.URL, "proj-1", "gen-big-pipeline", "tok", false)
	if err != nil {
		t.Fatalf("triggerRun: %v", err)
	}
	if created.ID != "00000000-0000-0000-0000-00000000abcd" {
		t.Errorf("id = %q, want fixture", created.ID)
	}
}

func TestTriggerRunBody(t *testing.T) {
	for want, full := range map[string]bool{`{}`: false, `{"fullRefresh":true}`: true} {
		var got string
		srv := newFakeServer(t, fakeBehaviour{
			onTrigger: func(w http.ResponseWriter, r *http.Request) {
				b, _ := io.ReadAll(r.Body)
				got = string(b)
				w.WriteHeader(http.StatusCreated)
				_, _ = io.WriteString(w, `{"id":"r1","warning":"changes nothing"}`)
			},
		})
		created, err := triggerRun(context.Background(), srv.URL, "proj-1", "p", "tok", full)
		srv.Close()
		if err != nil || got != want || created.Warning != "changes nothing" {
			t.Errorf("full=%v: body %q, want %q; resp %+v, %v", full, got, want, created, err)
		}
	}
}

func TestParseInterspersed(t *testing.T) {
	for _, args := range [][]string{{"--full-refresh", "p", "--wait"}, {"p", "--full-refresh", "--wait"}} {
		fs := flag.NewFlagSet("trigger", flag.ContinueOnError)
		full, wait := fs.Bool("full-refresh", false, ""), fs.Bool("wait", false, "")
		got := parseInterspersed(fs, args)
		if !*full || !*wait || len(got) != 1 || got[0] != "p" {
			t.Errorf("%v: full=%v wait=%v positional=%v", args, *full, *wait, got)
		}
	}
}

// Everything after -- is positional, also what looks like a flag.
func TestParseInterspersedTerminator(t *testing.T) {
	for _, tc := range []struct{ args, want []string }{
		{[]string{"--", "p", "--full-refresh"}, []string{"p", "--full-refresh"}},
		{[]string{"p", "--", "--full-refresh"}, []string{"p", "--full-refresh"}},
		{[]string{"--wait", "--", "p", "--", "--full-refresh"}, []string{"p", "--", "--full-refresh"}},
		{[]string{"--wait", "--", "p"}, []string{"p"}},
	} {
		fs := flag.NewFlagSet("trigger", flag.ContinueOnError)
		full, _ := fs.Bool("full-refresh", false, ""), fs.Bool("wait", false, "")
		if got := parseInterspersed(fs, tc.args); *full || !slices.Equal(got, tc.want) {
			t.Errorf("%q: full=%v positional=%q, want %q", tc.args, *full, got, tc.want)
		}
	}
}

// A run that is not the full refresh asked for is an error that names it.
func TestTriggerRefreshMismatch(t *testing.T) {
	srv := newFakeServer(t, fakeBehaviour{
		onTrigger: func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusCreated)
			_, _ = io.WriteString(w, `{"id":"run-7"}`)
		},
		onGet: func(w http.ResponseWriter, _ *http.Request) {
			_, _ = io.WriteString(w, `{"id":"run-7","phase":"Succeeded","created_at":"2026-05-20T22:01:00Z"}`)
		},
	})
	defer srv.Close()
	t.Setenv(envAPIToken, "tok")
	err := runTrigger(srv.URL, "", "proj-1", "p", true, false, time.Minute, true)
	if err == nil || !strings.Contains(err.Error(), "run-7") {
		t.Errorf("runTrigger = %v, want an error naming run-7", err)
	}
}

func TestPollUntilTerminalReturnsOnSucceeded(t *testing.T) {
	var hits int32
	srv := newFakeServer(t, fakeBehaviour{
		onGet: func(w http.ResponseWriter, _ *http.Request) {
			n := atomic.AddInt32(&hits, 1)
			phase := "Running"
			if n >= 2 {
				phase = "Succeeded"
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]string{
				"id":         "r1",
				"phase":      phase,
				"created_at": "2026-05-20T22:01:00Z",
			})
		},
	})
	defer srv.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	run, err := pollUntilTerminal(ctx, srv.URL, "proj-1", "r1", "tok")
	if err != nil {
		t.Fatalf("pollUntilTerminal: %v", err)
	}
	if run.Phase != "Succeeded" {
		t.Errorf("phase = %q, want Succeeded", run.Phase)
	}
}

func TestPollUntilTerminalAbortsOnPermanentClientError(t *testing.T) {
	srv := newFakeServer(t, fakeBehaviour{
		onGet: func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusUnauthorized)
		},
	})
	defer srv.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err := pollUntilTerminal(ctx, srv.URL, "proj-1", "r1", "tok")
	if err == nil {
		t.Fatal("expected error on 401, got nil")
	}
	if !strings.Contains(err.Error(), "401") {
		t.Errorf("expected 401 in error, got %v", err)
	}
}

func TestCancelRunPostsToCancelEndpoint(t *testing.T) {
	var called int32
	srv := newFakeServer(t, fakeBehaviour{
		onCancel: func(w http.ResponseWriter, _ *http.Request) {
			atomic.StoreInt32(&called, 1)
			w.WriteHeader(http.StatusNoContent)
		},
	})
	defer srv.Close()
	if err := cancelRun(context.Background(), srv.URL, "proj-1", "r1", "tok"); err != nil {
		t.Fatalf("cancelRun: %v", err)
	}
	if atomic.LoadInt32(&called) != 1 {
		t.Error("expected cancel endpoint to be hit")
	}
}
