package datagateway

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/apache/iceberg-go/catalog"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/datuplet/datuplet/pkg/commitproto"
	"github.com/datuplet/datuplet/pkg/commitproto/memproto"
	"github.com/datuplet/datuplet/pkg/icebergjob"
)

const (
	run1 = "11111111-1111-4111-8111-111111111111"
	run2 = "22222222-2222-4222-8222-222222222222"
)

// attempt is a barrierServer of run whose tables are committed by commitFn,
// before it begins.
func attempt(t *testing.T, store *memproto.Store, run string, commitFn CommitFunc) (*ServerV2, *testProtocol) {
	t.Helper()
	s, _, _ := barrierServer(t)
	p := &testProtocol{commitProtocol: store.Session(run, "loader", false)}
	s.config.RunID, s.config.ComponentName, s.config.PipelineName, s.protocol = run, "loader", "daily", p
	s.begun = nil
	s.auditProps = map[string]string{"datuplet.actor": "actor of " + run, "datuplet.run-id": run}
	s.setCommitPoolForTest(NewCommitPool(CommitPoolConfig{Workers: 1, CatalogFn: okCatalogFn, CommitFn: commitFn}))
	return s, p
}

// fakeTables is a catalog of commit keys: like CommitTableFiles, it commits a
// key once. err fails the commits of a table instead.
type fakeTables struct {
	commits []CommitJob
	err     map[string]error
}

func (f *fakeTables) commit(_ context.Context, _ catalog.Catalog, job CommitJob) (*icebergjob.CommitResult, error) {
	if err := f.err[job.Table]; err != nil {
		return nil, err
	}
	i := slices.IndexFunc(f.commits, func(j CommitJob) bool { return j.Key == job.Key })
	hit := i >= 0
	if !hit {
		i = len(f.commits)
		f.commits = append(f.commits, job)
	}
	return &icebergjob.CommitResult{DataFilesAdded: len(job.DataPaths), SnapshotIDAfter: fmt.Sprint(100 + i), IdempotencyHit: hit}, nil
}

// unfinished leaves the intent of run1 behind: replace is committed, append is
// not. It returns the intent.
func unfinished(t *testing.T, store *memproto.Store, tables *fakeTables) *commitproto.PreparedIntent {
	t.Helper()
	tables.err = map[string]error{"append": errors.New("connection refused")}
	s, _ := attempt(t, store, run1, tables.commit)
	if err := s.begin(context.Background()); err != nil {
		t.Fatal(err)
	}
	writeAndClose(t, s, "replace")
	writeAndClose(t, s, "append")
	if resp, err := commit(s); err != nil || resp.Success {
		t.Fatalf("Commit = %+v, %v", resp, err)
	}
	in, reason := store.Unresolved("loader")
	if in == nil || reason != "" || len(tables.commits) != 1 {
		t.Fatalf("intent %+v, blocked %q, commits %+v", in, reason, tables.commits)
	}
	tables.err = nil
	return in
}

// A retry of the run finishes the commit of the attempt before, each table once,
// and has nothing left to do.
func TestRetryRecoversOwnCommit(t *testing.T) {
	store, tables := memproto.New(), &fakeTables{}
	in := unfinished(t, store, tables)
	s, _ := attempt(t, store, run1, tables.commit)
	err := s.beginSession()
	if !IsAlreadyCommitted(err) || !strings.Contains(err.Error(), "raw.replace (1 rows), raw.append (1 rows)") {
		t.Errorf("begin = %v", err)
	}
	if len(tables.commits) != 2 || tables.commits[1].Key != in.CommitKeys["raw.append"] {
		t.Errorf("commits = %+v", tables.commits)
	}
	rec := store.Committed(run1, "loader")
	if rec == nil || rec.IntentID != in.IntentID || rec.Tables[0].SnapshotID != 100 || rec.Tables[1].SnapshotID != 101 {
		t.Errorf("record = %+v", rec)
	}
	if props := tables.commits[1].Props; props["datuplet.actor"] == "" || props["datuplet.recovered-by"] != "" {
		t.Errorf("props = %v", props)
	}
	// The next attempt does not commit again either.
	s, p := attempt(t, store, run1, tables.commit)
	if err := s.beginSession(); !IsAlreadyCommitted(err) || len(tables.commits) != 2 || p.completes != 0 {
		t.Errorf("begin = %v, %d commits", err, len(tables.commits))
	}
}

// The next run finishes the commit, recorded under the run that prepared it,
// and then makes its own.
func TestNextRunRecovers(t *testing.T) {
	store, tables := memproto.New(), &fakeTables{}
	in := unfinished(t, store, tables)
	store.FinishRun(run1)
	s, _ := attempt(t, store, run2, tables.commit)
	if err := s.beginSession(); err != nil {
		t.Fatal(err)
	}
	if rec := store.Committed(run1, "loader"); rec == nil || rec.IntentID != in.IntentID {
		t.Errorf("record of the first run = %+v", rec)
	}
	props := tables.commits[1].Props
	if props["datuplet.run-id"] != run1 || props["datuplet.recovered-by"] != run2 || props["datuplet.actor"] != "" || props["datuplet.intent-id"] != in.IntentID.String() {
		t.Errorf("props = %v", props)
	}
	writeAndClose(t, s, "append")
	if resp, err := commit(s); err != nil || !resp.Success || len(tables.commits) != 3 {
		t.Errorf("Commit = %+v, %v; %d commits", resp, err, len(tables.commits))
	}
	if got := tables.commits[2].Props; got["datuplet.run-id"] != run2 || got["datuplet.recovered-by"] != "" {
		t.Errorf("props = %v", got)
	}
}

// A commit that cannot be made any more is blocked for the user to resolve; any
// other failure leaves it for the next attempt.
func TestRecoveryFails(t *testing.T) {
	for name, tc := range map[string]struct {
		err     error
		blocked bool
		code    codes.Code
	}{
		"not applicable": {notApplicable(), true, codes.FailedPrecondition},
		"passing error":  {errors.New("connection refused"), false, codes.Unavailable},
		"unknown":        {fmt.Errorf("%w: %w", errCommitUnknown, notApplicable()), false, codes.Unavailable},
	} {
		store, tables := memproto.New(), &fakeTables{}
		unfinished(t, store, tables)
		tables.err = map[string]error{"append": tc.err}
		s, p := attempt(t, store, run1, tables.commit)
		err := s.beginSession()
		if err == nil || bootCode(err) != tc.code || !strings.Contains(err.Error(), "raw.append") || s.begun != nil {
			t.Errorf("%s: begin = %v (%v), want %v", name, err, bootCode(err), tc.code)
		}
		if in, reason := store.Unresolved("loader"); in == nil || (reason != "") != tc.blocked || p.completes != 0 {
			t.Errorf("%s: intent %+v, blocked %q", name, in, reason)
		}
		// A blocked intent stops the next attempt before it commits anything.
		s, _ = attempt(t, store, run1, tables.commit)
		if err := s.beginSession(); tc.blocked && (commitproto.KindOf(err) != commitproto.KindIntentBlocked || bootCode(err) != codes.FailedPrecondition) {
			t.Errorf("%s: next begin = %v", name, err)
		}
	}
}

// Another attempt that began meanwhile ends this one's recovery.
func TestRecoveryIsFenced(t *testing.T) {
	store, tables := memproto.New(), &fakeTables{}
	unfinished(t, store, tables)
	s, p := attempt(t, store, run1, func(ctx context.Context, cat catalog.Catalog, job CommitJob) (*icebergjob.CommitResult, error) {
		if _, err := store.Session(run1, "loader", false).Begin(ctx); err != nil {
			t.Error(err)
		}
		return tables.commit(ctx, cat, job)
	})
	if err := s.beginSession(); commitproto.KindOf(err) != commitproto.KindStaleEpoch || p.completes != 1 {
		t.Errorf("begin = %v", err)
	}
	if in, _ := store.Unresolved("loader"); in == nil || len(tables.commits) != 2 {
		t.Errorf("intent %+v, %d commits", in, len(tables.commits))
	}
}

// The component is told by the code of its first call.
func TestBootGateAlreadyCommitted(t *testing.T) {
	gate := NewBootGate()
	gate.Fail(SanitizeBootError(fmt.Errorf("data gateway: %w", bootError{errors.New("done before"), codes.AlreadyExists}), ""))
	if err := gate.wait(context.Background()); status.Code(err) != codes.AlreadyExists || strings.Contains(err.Error(), "failed") {
		t.Errorf("err = %v", err)
	}
}
