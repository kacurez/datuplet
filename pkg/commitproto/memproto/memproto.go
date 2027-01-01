// Package memproto is the commit protocol of pkg/commitproto in memory. It
// follows the rules of pkg/pipelineapi/store, for tests, cmd/mock-datagateway
// and a gateway without a run token, which has no pipeline-api and no catalog.
package memproto

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"strings"
	"sync"

	"github.com/google/uuid"

	"github.com/datuplet/datuplet/pkg/commitproto"
)

// Store holds the components of one pipeline.
type Store struct {
	mu         sync.Mutex
	components map[string]*component
	finished   map[string]bool // runs
	previews   map[string]bool // ids that are previews
}

type component struct {
	epoch       int64
	holder      string // the run that began last
	checkpoints map[string]commitproto.Checkpoint
	state       json.RawMessage
	intent      *commitproto.PreparedIntent
	preparedBy  string // the run of intent
	blocked     string // why intent is blocked
	commits     map[string]*commitproto.CommitRecord
}

func New() *Store {
	return &Store{components: map[string]*component{}, finished: map[string]bool{}, previews: map[string]bool{}}
}

// FinishRun marks a run as finished: it holds its components no longer.
func (s *Store) FinishRun(run string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.finished[run] = true
}

// State returns the stored state of a component, {} if it has none.
func (s *Store) State(name string) json.RawMessage {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.component(name).state
}

// SetState replaces the stored state of a component, to start a store from what
// an earlier one had.
func (s *Store) SetState(name string, state json.RawMessage) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.component(name).state = state
}

// Unresolved returns the unresolved intent of a component, nil if it has none,
// and why it is blocked, empty if it is not.
func (s *Store) Unresolved(name string) (*commitproto.PreparedIntent, string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	c := s.component(name)
	return c.intent, c.blocked
}

// Committed returns the commit of a run's component, nil if it has none.
func (s *Store) Committed(run, name string) *commitproto.CommitRecord {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.component(name).commits[run]
}

// Session is the protocol as the gateway of one run's component speaks it.
type Session struct {
	store          *Store
	run, component string
}

// Session returns the session of a run's component. A preview only begins.
func (s *Store) Session(run, component string, preview bool) *Session {
	s.mu.Lock()
	defer s.mu.Unlock()
	if preview {
		s.previews[run] = true
	}
	return &Session{store: s, run: run, component: component}
}

func (s *Store) component(name string) *component {
	c := s.components[name]
	if c == nil {
		c = &component{checkpoints: map[string]commitproto.Checkpoint{}, state: json.RawMessage(`{}`), commits: map[string]*commitproto.CommitRecord{}}
		s.components[name] = c
	}
	return c
}

func refuse(kind, format string, args ...any) error {
	return &commitproto.Refusal{Kind: kind, Message: fmt.Sprintf(format, args...)}
}

func (s *Session) Begin(context.Context) (*commitproto.BeginResponse, error) {
	s.store.mu.Lock()
	defer s.store.mu.Unlock()
	c := s.store.component(s.component)
	resp := &commitproto.BeginResponse{Checkpoints: maps.Clone(c.checkpoints), State: c.state}
	switch {
	case s.store.finished[s.run]:
		return nil, refuse(commitproto.KindRunFinished, "the run is finished or cancelled")
	case s.store.previews[s.run]:
		resp.Preview = true
		return resp, nil
	case c.commits[s.run] != nil:
		return &commitproto.BeginResponse{AlreadyCommitted: c.commits[s.run]}, nil
	case c.holder != "" && c.holder != s.run && !s.store.finished[c.holder]:
		return nil, refuse(commitproto.KindComponentHeld, "another run of the pipeline is not finished: run %s holds component %q", c.holder, s.component)
	case c.blocked != "":
		return nil, refuse(commitproto.KindIntentBlocked, "an earlier commit cannot be carried out: %s", c.blocked)
	}
	c.epoch++
	c.holder = s.run
	resp.Epoch, resp.Recover = c.epoch, c.intent
	return resp, nil
}

// checkEpoch refuses a preview and an attempt that a later one replaced.
func (s *Session) checkEpoch(c *component, epoch int64) error {
	switch {
	case s.store.previews[s.run]:
		return refuse(commitproto.KindPreviewIsReadOnly, "a preview commits to its scratch tables without this protocol")
	case c.epoch != epoch || c.holder != s.run:
		return refuse(commitproto.KindStaleEpoch, "a later attempt or a state reset replaced this one")
	}
	return nil
}

func (s *Session) Prepare(_ context.Context, req commitproto.PrepareRequest) (*commitproto.PrepareResponse, error) {
	if req.Intent == nil {
		return nil, refuse(commitproto.KindInvalidRequest, "intent is required")
	}
	if err := req.Intent.Validate(); err != nil {
		return nil, refuse(commitproto.KindInvalidRequest, "intent: %v", err)
	}
	s.store.mu.Lock()
	defer s.store.mu.Unlock()
	c := s.store.component(s.component)
	if c.commits[s.run] != nil {
		return nil, refuse(commitproto.KindAlreadyCommitted, "this run already committed this component")
	}
	if err := s.checkEpoch(c, req.Epoch); err != nil {
		return nil, err
	}
	switch {
	case c.blocked != "":
		return nil, refuse(commitproto.KindIntentBlocked, "an earlier commit cannot be carried out: %s", c.blocked)
	case c.intent != nil && c.intent.Epoch != req.Epoch:
		return nil, refuse(commitproto.KindIntentUnresolved, "a commit is unresolved: carry out intent %s first", c.intent.IntentID)
	case c.intent != nil && !sameJSON(c.intent.Intent, *req.Intent):
		return nil, refuse(commitproto.KindIntentMismatch, "a different commit is stored for this attempt")
	case c.intent == nil && s.store.finished[s.run]:
		return nil, refuse(commitproto.KindRunFinished, "the run is finished or cancelled")
	case c.intent == nil:
		c.intent, c.preparedBy = commitproto.NewPreparedIntent(uuid.New(), runUUID(s.run), req.Epoch, *req.Intent), s.run
	}
	return &commitproto.PrepareResponse{IntentID: c.intent.IntentID, Epoch: c.intent.Epoch, CommitKeys: c.intent.CommitKeys}, nil
}

func (s *Session) Check(_ context.Context, req commitproto.CheckRequest) error {
	s.store.mu.Lock()
	defer s.store.mu.Unlock()
	c := s.store.component(s.component)
	if c.intent == nil || c.intent.IntentID != req.IntentID {
		for _, done := range c.commits {
			if done.IntentID == req.IntentID {
				return refuse(commitproto.KindIntentCompleted, "the commit was carried out by another attempt")
			}
		}
		return refuse(commitproto.KindUnknownIntent, "no such commit is prepared")
	}
	if err := s.checkEpoch(c, req.Epoch); err != nil {
		return err
	}
	if c.blocked != "" {
		return refuse(commitproto.KindIntentBlocked, "an earlier commit cannot be carried out: %s", c.blocked)
	}
	return nil
}

func (s *Session) Complete(_ context.Context, req commitproto.CompleteRequest) error {
	s.store.mu.Lock()
	defer s.store.mu.Unlock()
	c := s.store.component(s.component)
	if c.intent == nil || c.intent.IntentID != req.IntentID {
		for _, done := range c.commits {
			if done.IntentID == req.IntentID {
				return nil
			}
		}
		return refuse(commitproto.KindUnknownIntent, "no such commit is prepared")
	}
	if err := s.checkEpoch(c, req.Epoch); err != nil {
		return err
	}
	if c.blocked != "" {
		return refuse(commitproto.KindIntentBlocked, "an earlier commit cannot be carried out: %s", c.blocked)
	}
	in := &c.intent.Intent
	if err := in.ValidateResults(req.Tables); err != nil {
		return refuse(commitproto.KindInvalidRequest, "%v", err)
	}
	for _, i := range in.Inputs {
		c.checkpoints[i.Name] = commitproto.Checkpoint{Table: i.Table, TableUUID: i.TableUUID, SnapshotID: i.ToSnapshotID}
	}
	if len(in.State) > 0 {
		c.state = in.State
	}
	if c.intent.Epoch != req.Epoch {
		c.epoch++ // a recovered intent ends the epoch that began before it
	}
	c.commits[c.preparedBy] = &commitproto.CommitRecord{IntentID: req.IntentID, Inputs: in.Inputs, Tables: req.Tables}
	c.intent = nil
	return nil
}

func (s *Session) Block(_ context.Context, req commitproto.BlockRequest) error {
	s.store.mu.Lock()
	defer s.store.mu.Unlock()
	c := s.store.component(s.component)
	if err := s.checkEpoch(c, req.Epoch); err != nil {
		return err
	}
	switch {
	case s.store.finished[s.run]:
		return refuse(commitproto.KindRunFinished, "the run is finished or cancelled")
	case c.intent == nil || c.intent.IntentID != req.IntentID:
		return refuse(commitproto.KindUnknownIntent, "no such commit is prepared")
	case c.blocked == "":
		c.blocked = req.Reason
	}
	return nil
}

// Unresolved answers for the components of this store, which is one pipeline.
func (s *Session) Unresolved(_ context.Context, req commitproto.UnresolvedRequest) (*commitproto.UnresolvedResponse, error) {
	s.store.mu.Lock()
	defer s.store.mu.Unlock()
	resp := &commitproto.UnresolvedResponse{Clear: true}
	for _, c := range s.store.components {
		if c.intent == nil {
			continue
		}
		if _, ok := c.intent.CommitKeys[req.Namespace+"."+req.Table]; !ok {
			continue
		}
		resp.Clear = false
		if resp.State != commitproto.TableBlocked {
			resp.State = commitproto.TablePrepared
		}
		if c.blocked != "" {
			resp.State = commitproto.TableBlocked
		}
	}
	return resp, nil
}

func sameJSON(a, b commitproto.Intent) bool {
	x, errX := json.Marshal(a)
	y, errY := json.Marshal(b)
	return errX == nil && errY == nil && bytes.Equal(x, y)
}

// runUUID returns run, or a UUID derived from it: tests name runs freely.
func runUUID(run string) uuid.UUID {
	if id, err := uuid.Parse(run); err == nil {
		return id
	}
	return uuid.NewSHA1(uuid.NameSpaceOID, []byte(run))
}

// ServeHTTP serves the routes as pipeline-api does, without authentication.
func (s *Store) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	parts := strings.Split(strings.TrimPrefix(r.URL.Path, commitproto.RoutePrefix+"/"), "/")
	if r.Method != http.MethodPost || len(parts) != 4 || parts[1] != "components" {
		http.NotFound(w, r)
		return
	}
	session, ctx := &Session{store: s, run: parts[0], component: parts[2]}, r.Context()
	var (
		resp any = commitproto.OKResponse{OK: true}
		err  error
	)
	switch parts[3] {
	case "begin":
		resp, err = session.Begin(ctx)
	case "prepare":
		var req commitproto.PrepareRequest
		if err = decode(r.Body, &req); err == nil {
			resp, err = session.Prepare(ctx, req)
		}
	case "check":
		var req commitproto.CheckRequest
		if err = decode(r.Body, &req); err == nil {
			err = session.Check(ctx, req)
		}
	case "complete":
		var req commitproto.CompleteRequest
		if err = decode(r.Body, &req); err == nil {
			err = session.Complete(ctx, req)
		}
	case "block":
		var req commitproto.BlockRequest
		if err = decode(r.Body, &req); err == nil {
			err = session.Block(ctx, req)
		}
	case "unresolved":
		var req commitproto.UnresolvedRequest
		if err = decode(r.Body, &req); err == nil {
			resp, err = session.Unresolved(ctx, req)
		}
	default:
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	if err != nil {
		w.WriteHeader(http.StatusConflict)
		resp = commitproto.ErrorResponse{Error: err.Error(), Kind: commitproto.KindOf(err)}
	}
	json.NewEncoder(w).Encode(resp) //nolint:errcheck // the client sees a cut answer
}

func decode(r io.Reader, v any) error {
	if err := commitproto.Decode(r, v); err != nil {
		return refuse(commitproto.KindInvalidRequest, "request body: %v", err)
	}
	return nil
}
