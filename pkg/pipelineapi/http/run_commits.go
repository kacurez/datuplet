package http

import (
	"errors"
	"log"
	"maps"
	"net/http"
	"slices"
	"time"

	"github.com/google/uuid"

	"github.com/datuplet/datuplet/pkg/commitproto"
	"github.com/datuplet/datuplet/pkg/pipeline/config"
	"github.com/datuplet/datuplet/pkg/pipelineapi/store"
)

type runInputJSON struct {
	Name   string `json:"name,omitempty"`   // of a table entry: what the component calls it
	Table  string `json:"table,omitempty"`  // <bucket>.<table>
	Bucket string `json:"bucket,omitempty"` // of a bucket entry
	Mode   string `json:"mode"`
	Last   string `json:"last,omitempty"` // of mode window
	// What the run read of an input of mode new. Without FromSnapshotID it read
	// the whole table.
	FromSnapshotID int64 `json:"from_snapshot_id,string,omitempty"`
	ToSnapshotID   int64 `json:"to_snapshot_id,string,omitempty"`
}

type runCommitJSON struct {
	IntentID    uuid.UUID                 `json:"intent_id"`
	CompletedAt time.Time                 `json:"completed_at"`
	Tables      []commitproto.TableResult `json:"tables"`
}

type runComponentJSON struct {
	Component string         `json:"component"`
	Inputs    []runInputJSON `json:"inputs"`
	// Commit is absent when the component committed nothing in the run.
	Commit *runCommitJSON `json:"commit,omitempty"`
}

// handleGetRunCommits is GET /api/v1/projects/{pid}/runs/{id}/commits: per
// component, how the run read each input and what it committed.
func (s *Server) handleGetRunCommits(w http.ResponseWriter, r *http.Request) {
	_, projectID, ok := s.mustHaveRelation(w, r, "describe_effective")
	if !ok {
		return
	}
	rid, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid run id")
		return
	}
	run, err := s.runs.GetByID(r.Context(), projectID, rid)
	if errors.Is(err, errStoreNotFound) {
		writeError(w, http.StatusNotFound, "run not found")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "get run")
		return
	}
	commits, err := store.RunCommits(r.Context(), s.db, rid)
	if err != nil {
		log.Printf("run commits: run %s: %v", rid, err)
		writeError(w, http.StatusInternalServerError, "run commits")
		return
	}
	// As with the timeline, a pipeline document that cannot be read leaves out
	// what it declares.
	var doc *config.Pipeline
	if raw, err := s.pipelines.GetDocByID(r.Context(), run.PipelineID.String()); err == nil {
		doc, _ = config.Parse(raw)
	}
	writeJSON(w, http.StatusOK, map[string]any{"full_refresh": run.FullRefresh, "components": runComponents(doc, commits)})
}

// runComponents joins the components of the current document with what a run
// committed. A run does not store its document, so an input's mode is the one
// declared now, unless the run recorded what it read of it.
func runComponents(doc *config.Pipeline, commits map[string]*store.ComponentCommit) []runComponentJSON {
	out := []runComponentJSON{}
	add := func(name string, inputs []runInputJSON) {
		c := runComponentJSON{Component: name, Inputs: inputs}
		if done := commits[name]; done != nil {
			c.Commit = &runCommitJSON{IntentID: done.IntentID, CompletedAt: done.CompletedAt, Tables: done.Tables}
			for _, rg := range done.Inputs {
				in := runInputJSON{Name: rg.Name, Table: rg.Table, Mode: "new", FromSnapshotID: rg.FromSnapshotID, ToSnapshotID: rg.ToSnapshotID}
				if i := slices.IndexFunc(c.Inputs, func(i runInputJSON) bool { return i.Name == rg.Name }); i >= 0 {
					c.Inputs[i] = in
				} else {
					c.Inputs = append(c.Inputs, in)
				}
			}
		}
		out = append(out, c)
	}
	declared := map[string]bool{}
	if doc != nil {
		for _, st := range doc.Stages {
			for _, c := range st.Components {
				inputs := []runInputJSON{}
				for i := range c.Inputs {
					in := &c.Inputs[i]
					j := runInputJSON{Name: in.Name(), Table: in.Table, Bucket: in.Bucket, Mode: in.ReadMode()}
					if in.Read != nil {
						j.Last = in.Read.Last
					}
					inputs = append(inputs, j)
				}
				declared[c.Name] = true
				add(c.Name, inputs)
			}
		}
	}
	for _, name := range slices.Sorted(maps.Keys(commits)) {
		if !declared[name] {
			add(name, []runInputJSON{})
		}
	}
	return out
}
