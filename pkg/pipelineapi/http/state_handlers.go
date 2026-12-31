package http

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"time"

	"github.com/google/uuid"

	"github.com/datuplet/datuplet/pkg/commitproto"
	"github.com/datuplet/datuplet/pkg/pipelineapi/store"
)

// The /api/v1/projects/{pid}/pipelines/{name}/state routes: what a pipeline's
// components have stored between runs, and the two ways an operator changes it.

// Statuses of a table of an abandoned commit.
const (
	TableCommitted    = "committed"
	TableNotCommitted = "not_committed"
	TableUnknown      = "unknown"
)

// TableOutcome says whether one table of a commit reached the catalog.
type TableOutcome struct {
	Table      string `json:"table"`
	Mode       string `json:"mode"`
	Status     string `json:"status"`
	SnapshotID int64  `json:"snapshot_id,string,omitempty"`
}

const (
	abandonWarning = "The commit is dropped and nothing advances: checkpoints and component state stay as they were before that run. " +
		"Tables shown as committed keep its data and are not rolled back. The next run processes the same input again, " +
		"so a committed table written with `append` gets those rows twice: check and repair it before the next run " +
		"(replace and replace_partitions tables are simply written again). Check an unknown table with " +
		"`datuplet storage history <bucket>.<table>`, looking for run %s. Files of tables that were not committed are left for orphan cleanup."
	resetRunningWarning = "A run of the pipeline is not finished: its commit of a reset component will be refused."
)

type unresolvedJSON struct {
	IntentID   uuid.UUID `json:"intent_id"`
	State      string    `json:"state"` // prepared or blocked
	Reason     string    `json:"reason,omitempty"`
	RunID      uuid.UUID `json:"run_id"`
	Tables     []string  `json:"tables"`
	PreparedAt time.Time `json:"prepared_at"`
}

type lastCommitJSON struct {
	RunID       uuid.UUID                 `json:"run_id"`
	CompletedAt time.Time                 `json:"completed_at"`
	Tables      []commitproto.TableResult `json:"tables"`
	Inputs      []commitproto.InputRange  `json:"inputs,omitempty"`
}

type componentStateJSON struct {
	Component   string                            `json:"component"`
	Epoch       int64                             `json:"epoch"`
	Version     int64                             `json:"version"`
	Checkpoints map[string]commitproto.Checkpoint `json:"checkpoints"`
	State       json.RawMessage                   `json:"state"`
	UpdatedAt   *time.Time                        `json:"updated_at,omitempty"`
	// ActiveRunID is the unfinished run that holds the component.
	ActiveRunID *uuid.UUID      `json:"active_run_id,omitempty"`
	LastCommit  *lastCommitJSON `json:"last_commit,omitempty"`
	Unresolved  *unresolvedJSON `json:"unresolved,omitempty"`
}

type pipelineStateJSON struct {
	Pipeline   string               `json:"pipeline"`
	Components []componentStateJSON `json:"components"`
}

// statePipeline authorizes the caller for relation and loads the pipeline.
func (s *Server) statePipeline(w http.ResponseWriter, r *http.Request, relation string) (userID, projectID uuid.UUID, pl *store.Pipeline, ok bool) {
	userID, projectID, ok = s.mustHaveRelation(w, r, relation)
	if !ok {
		return
	}
	pl, err := store.GetPipelineByName(r.Context(), s.db, projectID, r.PathValue("name"))
	if errors.Is(err, store.ErrPipelineNotFound) {
		writeError(w, http.StatusNotFound, "pipeline not found")
		return userID, projectID, nil, false
	}
	if err != nil {
		stateError(w, r, err)
		return userID, projectID, nil, false
	}
	return userID, projectID, pl, true
}

func stateError(w http.ResponseWriter, r *http.Request, err error) {
	log.Printf("pipeline state: %s %s: %v", r.Method, r.URL.Path, err)
	writeError(w, http.StatusInternalServerError, "pipeline state")
}

func (s *Server) handleGetPipelineState(w http.ResponseWriter, r *http.Request) {
	_, _, pl, ok := s.statePipeline(w, r, "describe_effective")
	if !ok {
		return
	}
	states, err := store.PipelineState(r.Context(), s.db, pl.ID)
	if err != nil {
		stateError(w, r, err)
		return
	}
	out := pipelineStateJSON{Pipeline: pl.Name, Components: []componentStateJSON{}}
	for _, st := range states {
		c := componentStateJSON{
			Component: st.Component, Epoch: st.Epoch, Version: st.Version,
			Checkpoints: st.Checkpoints, State: st.State, UpdatedAt: st.UpdatedAt,
		}
		if st.HolderActive {
			c.ActiveRunID = st.Holder
		}
		if l := st.LastCommit; l != nil {
			c.LastCommit = &lastCommitJSON{RunID: l.RunID, CompletedAt: l.CompletedAt, Tables: l.Tables, Inputs: l.Inputs}
		}
		if u := st.Unresolved; u != nil {
			c.Unresolved = &unresolvedJSON{
				IntentID: u.IntentID, State: intentState(u), Reason: u.BlockedReason,
				RunID: u.RunID, PreparedAt: u.CreatedAt, Tables: []string{},
			}
			for i := range u.Intent.Tables {
				c.Unresolved.Tables = append(c.Unresolved.Tables, u.Intent.Tables[i].Name())
			}
		}
		out.Components = append(out.Components, c)
	}
	writeJSON(w, http.StatusOK, out)
}

func intentState(u *store.UnresolvedIntent) string {
	if u.Blocked {
		return "blocked"
	}
	return "prepared"
}

type stateChangeRequest struct {
	Component string `json:"component"`
}

// readStateChange reads the body of a reset or abandon; an empty body names no
// component.
func readStateChange(w http.ResponseWriter, r *http.Request) (req stateChangeRequest, ok bool) {
	r.Body = http.MaxBytesReader(w, r.Body, 4<<10)
	if err := readJSON(r, &req); err != nil && !errors.Is(err, io.EOF) {
		writeError(w, http.StatusBadRequest, "invalid request body: "+err.Error())
		return req, false
	}
	return req, true
}

func (s *Server) handleResetPipelineState(w http.ResponseWriter, r *http.Request) {
	userID, projectID, pl, ok := s.statePipeline(w, r, "data_admin")
	if !ok {
		return
	}
	req, ok := readStateChange(w, r)
	if !ok {
		return
	}
	states, err := store.PipelineState(r.Context(), s.db, pl.ID)
	if err != nil {
		stateError(w, r, err)
		return
	}
	found, running := req.Component == "", false
	for _, st := range states {
		if req.Component == "" || st.Component == req.Component {
			found = true
			running = running || st.HolderActive
		}
	}
	if !found {
		writeError(w, http.StatusNotFound, fmt.Sprintf("the pipeline has no component %q", req.Component))
		return
	}
	n, err := store.ResetComponentState(r.Context(), s.db, pl.ID, req.Component)
	switch {
	case errors.Is(err, store.ErrIntentUnresolved):
		writeError(w, http.StatusConflict, err.Error())
		return
	case errors.Is(err, store.ErrPipelineNotFound):
		writeError(w, http.StatusNotFound, "pipeline not found")
		return
	case err != nil:
		stateError(w, r, err)
		return
	}
	log.Printf("pipeline state: user %s reset project %s pipeline %q component %q (%d reset)",
		userID, projectID, pl.Name, req.Component, n)
	resp := map[string]any{"reset": n}
	if running {
		resp["warning"] = resetRunningWarning
	}
	writeJSON(w, http.StatusOK, resp)
}

type abandonResponse struct {
	Component string         `json:"component"`
	IntentID  uuid.UUID      `json:"intent_id"`
	RunID     uuid.UUID      `json:"run_id"`
	State     string         `json:"state"`
	Reason    string         `json:"reason,omitempty"`
	Tables    []TableOutcome `json:"tables"`
	Warning   string         `json:"warning"`
}

func (s *Server) handleAbandonPipelineState(w http.ResponseWriter, r *http.Request) {
	userID, projectID, pl, ok := s.statePipeline(w, r, "data_admin")
	if !ok {
		return
	}
	req, ok := readStateChange(w, r)
	if !ok {
		return
	}
	if req.Component == "" {
		writeError(w, http.StatusBadRequest, "component is required")
		return
	}
	intents, err := store.ListUnresolvedIntents(r.Context(), s.db, pl.ID)
	if err != nil {
		stateError(w, r, err)
		return
	}
	var intent *store.UnresolvedIntent
	for _, i := range intents {
		if i.Component == req.Component {
			intent = i
		}
	}
	if intent != nil {
		intent, err = store.AbandonIntent(r.Context(), s.db, pl.ID, intent.IntentID)
	}
	switch {
	case intent == nil && (err == nil || errors.Is(err, store.ErrIntentNotFound)):
		writeError(w, http.StatusNotFound, fmt.Sprintf("component %q has no unresolved commit", req.Component))
		return
	case errors.Is(err, store.ErrComponentHeld):
		writeError(w, http.StatusConflict, err.Error())
		return
	case err != nil:
		stateError(w, r, err)
		return
	}
	log.Printf("pipeline state: user %s abandoned intent %s of run %s: project %s pipeline %q component %q",
		userID, intent.IntentID, intent.RunID, projectID, pl.Name, req.Component)
	writeJSON(w, http.StatusOK, abandonResponse{
		Component: req.Component, IntentID: intent.IntentID, RunID: intent.RunID,
		State: intentState(intent), Reason: intent.BlockedReason,
		Tables:  s.tableOutcomes(r.Context(), projectID, intent),
		Warning: fmt.Sprintf(abandonWarning, intent.RunID),
	})
}

// tableOutcomes asks the catalog which tables of an abandoned commit were
// committed. Without a probe, or an answer, a table is unknown.
func (s *Server) tableOutcomes(ctx context.Context, projectID uuid.UUID, intent *store.UnresolvedIntent) []TableOutcome {
	out := make([]TableOutcome, len(intent.Intent.Tables))
	for i := range intent.Intent.Tables {
		t := &intent.Intent.Tables[i]
		out[i] = TableOutcome{Table: t.Name(), Mode: t.Mode, Status: TableUnknown}
	}
	if s.commitProbe == nil {
		return out
	}
	proj, err := s.projects.GetByID(ctx, projectID)
	if err != nil {
		log.Printf("pipeline state: probe abandoned intent %s: %v", intent.IntentID, err)
		return out
	}
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	s.commitProbe(ctx, proj.LakekeeperProjectID, &intent.PreparedIntent, out)
	return out
}
