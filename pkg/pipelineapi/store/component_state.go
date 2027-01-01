package store

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/datuplet/datuplet/pkg/commitproto"
)

// ComponentState is what is stored for one component of a pipeline, for an
// operator to look at. A component that never ran has only its name.
type ComponentState struct {
	Component   string
	Epoch       int64
	Version     int64
	Checkpoints map[string]commitproto.Checkpoint
	State       json.RawMessage
	UpdatedAt   *time.Time
	// Holder is the run that began the component last; HolderActive says it is
	// unfinished.
	Holder       *uuid.UUID
	HolderActive bool
	LastCommit   *ComponentCommit
	Unresolved   *UnresolvedIntent
}

// ComponentCommit is a completed commit of a component.
type ComponentCommit struct {
	RunID       uuid.UUID
	CompletedAt time.Time
	commitproto.CommitRecord
}

// PipelineState returns the state of every component of the pipeline's saved
// document, in document order, as of one moment.
func PipelineState(ctx context.Context, pool *pgxpool.Pool, pipelineID uuid.UUID) ([]*ComponentState, error) {
	var out []*ComponentState
	err := pgx.BeginTxFunc(ctx, pool, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}, func(tx pgx.Tx) error {
		doc, err := pipelineDoc(ctx, tx, pipelineID)
		if err != nil {
			return err
		}
		names, err := componentNames(doc)
		if err != nil {
			return err
		}
		out = make([]*ComponentState, len(names))
		byName := map[string]*ComponentState{}
		for i, n := range names {
			out[i] = &ComponentState{Component: n, Checkpoints: map[string]commitproto.Checkpoint{}, State: json.RawMessage(`{}`)}
			byName[n] = out[i]
		}

		rows, err := tx.Query(ctx,
			`SELECT s.component, s.epoch, s.version, s.checkpoints, s.state, s.updated_at, s.run_id,
			        COALESCE(r.phase IN `+activeRunPhases+`, false)
			   FROM component_state s LEFT JOIN runs r ON r.id = s.run_id
			  WHERE s.pipeline_id = $1`, pipelineID)
		if err != nil {
			return fmt.Errorf("query component state: %w", err)
		}
		var s ComponentState
		if _, err := pgx.ForEachRow(rows, []any{&s.Component, &s.Epoch, &s.Version, &s.Checkpoints, &s.State, &s.UpdatedAt, &s.Holder, &s.HolderActive}, func() error {
			if c := byName[s.Component]; c != nil {
				*c = s
			}
			s = ComponentState{}
			return nil
		}); err != nil {
			return fmt.Errorf("scan component state: %w", err)
		}

		rows, err = tx.Query(ctx,
			`SELECT DISTINCT ON (c.component) c.component, c.run_id, c.completed_at, c.result
			   FROM component_commits c JOIN runs r ON r.id = c.run_id
			  WHERE r.pipeline_id = $1
			  ORDER BY c.component, c.completed_at DESC`, pipelineID)
		if err != nil {
			return fmt.Errorf("query component commits: %w", err)
		}
		var (
			name string
			last ComponentCommit
			raw  []byte
		)
		if _, err := pgx.ForEachRow(rows, []any{&name, &last.RunID, &last.CompletedAt, &raw}, func() error {
			c := last
			if err := json.Unmarshal(raw, &c.CommitRecord); err != nil {
				return fmt.Errorf("decode component commit: %w", err)
			}
			if s := byName[name]; s != nil {
				s.LastCommit = &c
			}
			return nil
		}); err != nil {
			return fmt.Errorf("scan component commits: %w", err)
		}

		intents, err := queryIntents(ctx, tx, `WHERE i.pipeline_id = $1`, pipelineID)
		if err != nil {
			return err
		}
		for _, i := range intents {
			if s := byName[i.Component]; s != nil {
				s.Unresolved = i
			}
		}
		return nil
	})
	return out, err
}

// RunCommits returns what the components of a run committed, by component name.
func RunCommits(ctx context.Context, pool *pgxpool.Pool, runID uuid.UUID) (map[string]*ComponentCommit, error) {
	rows, err := pool.Query(ctx,
		`SELECT component, completed_at, result FROM component_commits WHERE run_id = $1`, runID)
	if err != nil {
		return nil, fmt.Errorf("query run commits: %w", err)
	}
	var (
		out  = map[string]*ComponentCommit{}
		name string
		at   time.Time
		raw  []byte
	)
	if _, err := pgx.ForEachRow(rows, []any{&name, &at, &raw}, func() error {
		c := &ComponentCommit{RunID: runID, CompletedAt: at}
		if err := json.Unmarshal(raw, &c.CommitRecord); err != nil {
			return fmt.Errorf("decode component commit: %w", err)
		}
		out[name] = c
		return nil
	}); err != nil {
		return nil, fmt.Errorf("scan run commits: %w", err)
	}
	return out, nil
}

func pipelineDoc(ctx context.Context, tx pgx.Tx, pipelineID uuid.UUID) ([]byte, error) {
	var doc []byte
	if err := tx.QueryRow(ctx, `SELECT doc FROM pipelines WHERE id = $1`, pipelineID).Scan(&doc); err != nil {
		return nil, fmt.Errorf("select pipeline: %w", err)
	}
	return doc, nil
}

// componentNames returns the component names of a stored PipelineDoc in order.
func componentNames(doc []byte) ([]string, error) {
	var d struct {
		Stages []struct {
			Components []struct {
				Name string `json:"name"`
			} `json:"components"`
		} `json:"stages"`
	}
	if err := json.Unmarshal(doc, &d); err != nil {
		return nil, fmt.Errorf("decode pipeline doc: %w", err)
	}
	var names []string
	for _, s := range d.Stages {
		for _, c := range s.Components {
			names = append(names, c.Name)
		}
	}
	return names, nil
}
