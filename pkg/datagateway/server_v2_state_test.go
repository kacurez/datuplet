package datagateway

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/datuplet/datuplet/pkg/commitproto"
	"github.com/datuplet/datuplet/pkg/commitproto/memproto"
	pb "github.com/datuplet/datuplet/pkg/datagateway/proto/v2"
	"github.com/datuplet/datuplet/pkg/icebergjob"
	"github.com/datuplet/datuplet/pkg/pipeline/iospec"
)

// stateAttempt is an attempt whose outputs all set their write mode, begun.
func stateAttempt(t *testing.T, store *memproto.Store, run string, tables *fakeTables) *ServerV2 {
	t.Helper()
	s, _ := attempt(t, store, run, tables.commit)
	explicitModes(s)
	if err := s.begin(context.Background()); err != nil {
		t.Fatal(err)
	}
	return s
}

func explicitModes(s *ServerV2) {
	for i := range s.config.Outputs {
		if out := &s.config.Outputs[i]; out.Write == nil {
			out.Write = &iospec.Write{Mode: iospec.WriteModeReplace}
		}
	}
}

func getState(t *testing.T, s *ServerV2) string {
	t.Helper()
	resp, err := s.GetState(context.Background(), &pb.GetStateRequest{})
	if err != nil {
		t.Fatal(err)
	}
	return string(resp.State)
}

func setState(s *ServerV2, key, value string) error {
	_, err := s.SetState(context.Background(), &pb.SetStateRequest{Key: key, Value: []byte(value)})
	return err
}

// State is stored by the Commit, also one without any table, and the next run
// gets it. A run that does not commit keeps what it started with.
func TestStateStoredByCommit(t *testing.T) {
	store, tables := memproto.New(), &fakeTables{}
	s := stateAttempt(t, store, run1, tables)
	if got := getState(t, s); got != `{}` {
		t.Errorf("state of the first run = %s", got)
	}
	for _, v := range []string{`1`, `12345678901234567890`} { // the latest set wins
		if err := setState(s, "cursor", v); err != nil {
			t.Fatal(err)
		}
	}
	if got := string(store.State("loader")); got != `{}` {
		t.Errorf("stored before Commit: %s", got)
	}
	resp, err := commit(s)
	if err != nil || !resp.Success || len(tables.commits) != 0 {
		t.Fatalf("Commit = %+v, %v", resp, err)
	}
	const want = `{"cursor":12345678901234567890}`
	if got := string(store.State("loader")); got != want {
		t.Errorf("stored = %s", got)
	}
	if err := setState(s, "cursor", `2`); status.Code(err) != codes.FailedPrecondition {
		t.Errorf("SetState after Commit = %v", err)
	}
	store.FinishRun(run1)

	s = stateAttempt(t, store, run2, tables) // fails: no Commit
	if err := setState(s, "cursor", `3`); err != nil {
		t.Fatal(err)
	}
	if got := getState(t, s); got != `{"cursor":3}` {
		t.Errorf("state after SetState = %s", got)
	}
	s = stateAttempt(t, store, run2, tables)
	if got := getState(t, s); got != want {
		t.Errorf("state of the next attempt = %s", got)
	}
	// A Commit without SetState keeps the state.
	writeAndClose(t, s, "append")
	if resp, err := commit(s); err != nil || !resp.Success || string(store.State("loader")) != want {
		t.Errorf("Commit = %+v, %v, state %s", resp, err, store.State("loader"))
	}
}

func TestStateFullRefresh(t *testing.T) {
	store, tables := memproto.New(), &fakeTables{}
	store.SetState("loader", json.RawMessage(`{"cursor":7,"other":1}`))
	s := stateAttempt(t, store, run1, tables)
	s.begun.FullRefresh = true
	if got := getState(t, s); got != `{}` {
		t.Errorf("state in a full refresh = %s", got)
	}
	if err := setState(s, "cursor", `9`); err != nil {
		t.Fatal(err)
	}
	if _, err := commit(s); err != nil {
		t.Fatal(err)
	}
	if got := string(store.State("loader")); got != `{"cursor":9}` {
		t.Errorf("stored = %s", got)
	}
}

// A refused SetState also fails the Commit, so that no rows land without the
// state that describes them.
func TestSetStateRefused(t *testing.T) {
	big := `"` + strings.Repeat("x", commitproto.MaxStateBytes) + `"`
	for name, tc := range map[string]struct {
		key, value string
		defaulted  bool
		code       codes.Code
		message    string
	}{
		"too big":        {"cursor", big, false, codes.InvalidArgument, "the limit is 65536"},
		"defaulted mode": {"cursor", `1`, true, codes.FailedPrecondition, "set write: {mode: append}"},
		"not JSON":       {"cursor", `{`, false, codes.InvalidArgument, "not JSON"},
		"no key":         {"", `1`, false, codes.InvalidArgument, "key is required"},
	} {
		t.Run(name, func(t *testing.T) {
			store, tables := memproto.New(), &fakeTables{}
			s := stateAttempt(t, store, run1, tables)
			if tc.defaulted {
				for i := range s.config.Outputs {
					s.config.Outputs[i].Write = nil
				}
				cfg, err := s.GetConfig(context.Background(), &pb.GetConfigRequest{})
				if err != nil || len(cfg.DefaultedModeOutputs) != len(s.config.Outputs) {
					t.Errorf("GetConfig defaulted outputs = %v, %v", cfg.GetDefaultedModeOutputs(), err)
				}
			}
			writeAndClose(t, s, "append")
			err := setState(s, tc.key, tc.value)
			if status.Code(err) != tc.code || !strings.Contains(err.Error(), tc.message) {
				t.Fatalf("SetState = %v", err)
			}
			_ = setState(s, "cursor", `1`) // does not make up for it
			if _, err := commit(s); status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), "SetState was refused") {
				t.Errorf("Commit = %v", err)
			}
			if len(tables.commits) != 0 {
				t.Errorf("commits = %+v", tables.commits)
			}
		})
	}
}

// What the gateway keeps of the requests is bounded: neither the whitespace of
// a value nor refused requests stay in memory.
func TestSetStateBounded(t *testing.T) {
	s := stateAttempt(t, memproto.New(), run1, &fakeTables{})
	if err := setState(s, "a", strings.Repeat(" ", commitproto.MaxStateBytes/2)+`[1, 2]`); err != nil {
		t.Fatal(err)
	}
	if got := string(s.state.values["a"]); got != `[1,2]` {
		t.Errorf("kept %d bytes", len(got))
	}
	first := setState(s, "b", strings.Repeat(" ", 1<<20)+`1`)
	if status.Code(first) != codes.InvalidArgument {
		t.Errorf("a value of 1 MiB: %v", first)
	}
	for i := range 3 {
		if setState(s, strings.Repeat("k", 1<<20+i), `1`) == nil {
			t.Error("a key of 1 MiB was set")
		}
	}
	if s.state.refused != first || len(s.state.values) != 1 {
		t.Errorf("kept %v and %d keys", s.state.refused, len(s.state.values))
	}
}

// refreshAttempt is an attempt of a full refresh. raw.append has rows of other,
// if not "".
func refreshAttempt(t *testing.T, store *memproto.Store, run string, tables *fakeTables, other string) *ServerV2 {
	t.Helper()
	s := stateAttempt(t, store, run, tables)
	s.begun.FullRefresh = true
	s.plane.(*fakeDataPlane).pins = map[string]fakePin{"raw.append": {uuid: uuid.New(), snapshot: 1, other: other}}
	return s
}

// A full refresh ignores the state that the append outputs were built from, so
// it replaces them, unless another writer's rows would be lost.
func TestStateFullRefreshReplaces(t *testing.T) {
	for name, tc := range map[string]struct {
		stored, set, other string
		mode               icebergjob.WriteMode // of the commit, "" if it is refused
		want               string               // stored afterwards
	}{
		"state":           {`{"cursor":7}`, `9`, "", icebergjob.WriteModeFullLoad, `{"cursor":9}`},
		"state, none set": {`{"cursor":7}`, "", "", icebergjob.WriteModeFullLoad, `{}`},
		"other writer":    {`{"cursor":7}`, `9`, `component "other"`, "", `{"cursor":7}`},
		"no state":        {`{}`, `9`, `component "other"`, icebergjob.WriteModeAppend, `{"cursor":9}`},
	} {
		t.Run(name, func(t *testing.T) {
			store, tables := memproto.New(), &fakeTables{}
			store.SetState("loader", json.RawMessage(tc.stored))
			s := refreshAttempt(t, store, run1, tables, tc.other)
			writeAndClose(t, s, "append")
			if tc.set != "" {
				if err := setState(s, "cursor", tc.set); err != nil {
					t.Fatal(err)
				}
			}
			resp, err := commit(s)
			if tc.mode == "" {
				if status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), `raw.append, but the table also has rows of component "other"`) || len(tables.commits) != 0 {
					t.Errorf("Commit = %+v, %v, commits %+v", resp, err, tables.commits)
				}
			} else if err != nil || !resp.Success || len(tables.commits) != 1 || tables.commits[0].Mode != tc.mode {
				t.Errorf("Commit = %+v, %v, commits %+v; want mode %s", resp, err, tables.commits, tc.mode)
			}
			if got := string(store.State("loader")); got != tc.want {
				t.Errorf("stored = %s, want %s", got, tc.want)
			}
		})
	}

	// The old state goes with the commit, even one that writes no output.
	store := memproto.New()
	store.SetState("loader", json.RawMessage(`{"cursor":7}`))
	if resp, err := commit(refreshAttempt(t, store, run1, &fakeTables{}, "")); err != nil || !resp.Success {
		t.Fatalf("Commit = %+v, %v", resp, err)
	}
	if got := string(store.State("loader")); got != `{}` {
		t.Errorf("stored = %s", got)
	}
}

// A full refresh of an empty source empties a replace output. The next run
// starts from no cursor, or it would skip what the output no longer has.
func TestStateFullRefreshReplaceOutput(t *testing.T) {
	store, tables := memproto.New(), &fakeTables{}
	store.SetState("loader", json.RawMessage(`{"cursor":7}`))
	s := refreshAttempt(t, store, run1, tables, "")
	for i := range s.config.Outputs {
		s.config.Outputs[i].Write = &iospec.Write{Mode: iospec.WriteModeReplace}
	}
	writeAndClose(t, s, "replace")
	if resp, err := commit(s); err != nil || !resp.Success || len(tables.commits) != 1 || tables.commits[0].Mode != icebergjob.WriteModeFullLoad {
		t.Fatalf("Commit = %+v, %v, commits %+v", resp, err, tables.commits)
	}
	store.FinishRun(run1)
	if got := getState(t, stateAttempt(t, store, run2, tables)); got != `{}` {
		t.Errorf("state of the next run = %s", got)
	}
}

// The state of an unfinished commit is stored by the run that carries it out,
// which then starts from it.
func TestRecoveryStoresState(t *testing.T) {
	store, tables := memproto.New(), &fakeTables{}
	tables.err = map[string]error{"append": context.DeadlineExceeded}
	s := stateAttempt(t, store, run1, tables)
	writeAndClose(t, s, "append")
	if err := setState(s, "cursor", `"2026-01-02T00:00:00Z"`); err != nil {
		t.Fatal(err)
	}
	if resp, err := commit(s); err != nil || resp.Success {
		t.Fatalf("Commit = %+v, %v", resp, err)
	}
	if got := string(store.State("loader")); got != `{}` {
		t.Fatalf("stored before the commit is complete: %s", got)
	}
	store.FinishRun(run1)
	tables.err = nil

	s = stateAttempt(t, store, run2, tables)
	if got := getState(t, s); got != `{"cursor":"2026-01-02T00:00:00Z"}` {
		t.Errorf("state after recovery = %s", got)
	}
}
