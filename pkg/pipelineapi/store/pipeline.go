package store

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Pipeline is the in-memory view of a pipelines row. Doc is the
// envelope-free PipelineDoc, stored canonically as JSON in the jsonb
// `doc` column (RFC 027 §5.1).
type Pipeline struct {
	ID          uuid.UUID
	ProjectID   uuid.UUID
	Name        string
	Description string
	Doc         []byte
	System      bool
	CreatedAt   time.Time
	UpdatedAt   time.Time
}

// ErrPipelineAlreadyExists is returned by CreatePipeline on unique-constraint
// violation on (project_id, name).
var ErrPipelineAlreadyExists = errors.New("pipeline already exists")

// ErrPipelineNotFound is returned when no pipeline matches the lookup.
var ErrPipelineNotFound = errors.New("pipeline not found")

// CreatePipeline inserts a new pipeline. doc must already have been
// validated by the caller (pipeline-api handlers run it through
// validate.ValidatePipelineDoc before calling this) and must be valid
// JSON — the `doc` column is jsonb.
func CreatePipeline(ctx context.Context, pool *pgxpool.Pool, projectID uuid.UUID, name, description string, doc []byte) (*Pipeline, error) {
	p := &Pipeline{ProjectID: projectID, Name: name, Description: description, Doc: doc}
	err := pool.QueryRow(ctx,
		`INSERT INTO pipelines(project_id, name, description, doc) VALUES ($1, $2, $3, $4)
		 RETURNING id, created_at, updated_at`,
		projectID, name, description, doc,
	).Scan(&p.ID, &p.CreatedAt, &p.UpdatedAt)
	if err != nil {
		if strings.Contains(err.Error(), "pipelines_project_id_name_key") {
			return nil, ErrPipelineAlreadyExists
		}
		return nil, fmt.Errorf("insert pipeline: %w", err)
	}
	return p, nil
}

// GetPipelineByName returns the pipeline with the given name in the project,
// or ErrPipelineNotFound.
func GetPipelineByName(ctx context.Context, pool *pgxpool.Pool, projectID uuid.UUID, name string) (*Pipeline, error) {
	p := &Pipeline{}
	err := pool.QueryRow(ctx,
		`SELECT id, project_id, name, description, doc, system, created_at, updated_at
		   FROM pipelines WHERE project_id = $1 AND name = $2`,
		projectID, name,
	).Scan(&p.ID, &p.ProjectID, &p.Name, &p.Description, &p.Doc, &p.System, &p.CreatedAt, &p.UpdatedAt)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrPipelineNotFound
		}
		return nil, fmt.Errorf("select pipeline: %w", err)
	}
	return p, nil
}

// GetDocByID returns the stored doc (canonical JSON) for a pipeline, or
// ErrPipelineNotFound.
func GetDocByID(ctx context.Context, pool *pgxpool.Pool, id uuid.UUID) ([]byte, error) {
	var doc []byte
	err := pool.QueryRow(ctx, `SELECT doc FROM pipelines WHERE id = $1`, id).Scan(&doc)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrPipelineNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("select pipeline doc: %w", err)
	}
	return doc, nil
}

// ListPipelines returns every non-system pipeline in the project sorted by name.
func ListPipelines(ctx context.Context, pool *pgxpool.Pool, projectID uuid.UUID) ([]*Pipeline, error) {
	rows, err := pool.Query(ctx,
		`SELECT id, project_id, name, description, doc, created_at, updated_at
		   FROM pipelines WHERE project_id = $1 AND NOT system ORDER BY name`, projectID)
	if err != nil {
		return nil, fmt.Errorf("query pipelines: %w", err)
	}
	defer rows.Close()
	var out []*Pipeline
	for rows.Next() {
		p := &Pipeline{}
		if err := rows.Scan(&p.ID, &p.ProjectID, &p.Name, &p.Description, &p.Doc, &p.CreatedAt, &p.UpdatedAt); err != nil {
			return nil, fmt.Errorf("scan: %w", err)
		}
		out = append(out, p)
	}
	return out, rows.Err()
}

// UpsertSystemPipeline creates or replaces a system pipeline and returns its
// id. It never takes over a user pipeline of the same name.
func UpsertSystemPipeline(ctx context.Context, pool *pgxpool.Pool, projectID uuid.UUID, name, description string, doc []byte) (uuid.UUID, error) {
	var id uuid.UUID
	err := pool.QueryRow(ctx,
		`INSERT INTO pipelines(project_id, name, description, doc, system) VALUES ($1, $2, $3, $4, true)
		 ON CONFLICT (project_id, name) DO UPDATE
		   SET description = EXCLUDED.description, doc = EXCLUDED.doc, updated_at = now()
		   WHERE pipelines.system
		 RETURNING id`,
		projectID, name, description, doc,
	).Scan(&id)
	if errors.Is(err, pgx.ErrNoRows) {
		return uuid.Nil, fmt.Errorf("pipeline %q exists and is not a system pipeline", name)
	}
	if err != nil {
		return uuid.Nil, fmt.Errorf("upsert system pipeline: %w", err)
	}
	return id, nil
}

// UpdatePipeline replaces the doc + description of an existing pipeline. It
// returns ErrIntentUnresolved when doc removes or renames a component whose
// commit is unresolved.
func UpdatePipeline(ctx context.Context, pool *pgxpool.Pool, projectID uuid.UUID, name, description string, doc []byte) error {
	keep, err := docComponents(doc)
	if err != nil {
		return err
	}
	return pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		// The lock keeps a prepare from storing an intent before the update.
		var id uuid.UUID
		err := tx.QueryRow(ctx,
			`SELECT id FROM pipelines WHERE project_id = $1 AND name = $2 FOR NO KEY UPDATE`,
			projectID, name).Scan(&id)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrPipelineNotFound
		}
		if err != nil {
			return fmt.Errorf("lock pipeline: %w", err)
		}
		unresolved, err := unresolvedComponents(ctx, tx, id)
		if err != nil {
			return err
		}
		for _, c := range unresolved {
			if !keep[c] {
				return unresolvedError(c, name)
			}
		}
		if _, err := tx.Exec(ctx,
			`UPDATE pipelines SET description = $2, doc = $3, updated_at = now() WHERE id = $1`,
			id, description, doc); err != nil {
			return fmt.Errorf("update: %w", err)
		}
		return nil
	})
}

// ErrSystemPipeline is returned by DeletePipeline for a system pipeline.
var ErrSystemPipeline = errors.New("system pipeline")

// DeletePipeline removes a non-system pipeline row, or returns
// ErrIntentUnresolved while a commit of it is unresolved. The CASCADE on runs.pipeline_id
// takes care of in-flight run rows; the corresponding Pipeline CRD in
// K8s is NOT deleted by this call (operators can kubectl delete manually
// once Plan C3 makes this a routine operation).
func DeletePipeline(ctx context.Context, pool *pgxpool.Pool, projectID uuid.UUID, name string) error {
	return pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		var (
			id     uuid.UUID
			system bool
		)
		err := tx.QueryRow(ctx,
			`SELECT id, system FROM pipelines WHERE project_id = $1 AND name = $2 FOR UPDATE`,
			projectID, name).Scan(&id, &system)
		switch {
		case errors.Is(err, pgx.ErrNoRows):
			return ErrPipelineNotFound
		case err != nil:
			return fmt.Errorf("lock pipeline: %w", err)
		case system:
			return ErrSystemPipeline
		}
		unresolved, err := unresolvedComponents(ctx, tx, id)
		if err != nil {
			return err
		}
		if len(unresolved) > 0 {
			return unresolvedError(unresolved[0], name)
		}
		if _, err := tx.Exec(ctx, `DELETE FROM pipelines WHERE id = $1`, id); err != nil {
			return fmt.Errorf("delete: %w", err)
		}
		return nil
	})
}
