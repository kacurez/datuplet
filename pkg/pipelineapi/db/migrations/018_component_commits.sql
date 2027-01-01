-- Checkpoints and the commit protocol of pipeline components. A component is
-- identified by its pipeline and its name; the pipeline implies the project.

-- Set when the deletion of a project starts, before anything outside this
-- database is deleted, and never cleared: begin and prepare refuse from then on.
ALTER TABLE projects ADD COLUMN deleting_at TIMESTAMPTZ NULL;

-- One row per component that ever began. epoch increases with every begin and
-- fences a stale gateway out; run_id is the run that began last and holds the
-- component until it is finished. checkpoints maps an input name to
-- {table, table_uuid, snapshot_id}. The columns that hold state and partition
-- values are json, not jsonb: they are user data, which may contain the \u0000
-- that jsonb refuses. The names in checkpoints are validated and cannot.
CREATE TABLE component_state (
    pipeline_id  UUID NOT NULL REFERENCES pipelines(id) ON DELETE CASCADE,
    component    TEXT NOT NULL,
    epoch        BIGINT NOT NULL DEFAULT 0,
    version      BIGINT NOT NULL DEFAULT 0,
    run_id       UUID NULL REFERENCES runs(id) ON DELETE SET NULL,
    checkpoints  JSONB NOT NULL DEFAULT '{}',
    state        JSON NOT NULL DEFAULT '{}',
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (pipeline_id, component)
);

-- The write-ahead record of a commit, only while it is unresolved: complete and
-- abandon delete the row. Neither the run nor the pipeline, nor so its project,
-- can be deleted while the intent is unresolved. tables lists the output tables
-- as <bucket>.<table>; payload is the commitproto.Intent, compared byte by byte
-- when a prepare is repeated.
CREATE TABLE commit_intents (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    pipeline_id     UUID NOT NULL REFERENCES pipelines(id),
    component       TEXT NOT NULL,
    run_id          UUID NOT NULL REFERENCES runs(id),
    epoch           BIGINT NOT NULL,
    status          TEXT NOT NULL DEFAULT 'prepared' CHECK (status IN ('prepared', 'blocked')),
    blocked_reason  TEXT NOT NULL DEFAULT '',
    tables          TEXT[] NOT NULL,
    payload         JSON NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (pipeline_id, component)
);
CREATE INDEX idx_commit_intents_tables ON commit_intents USING gin (tables);

-- What a run's component committed (a commitproto.CommitRecord); at most once
-- per run and component.
CREATE TABLE component_commits (
    run_id        UUID NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
    component     TEXT NOT NULL,
    intent_id     UUID NOT NULL UNIQUE,
    result        JSON NOT NULL,
    completed_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (run_id, component)
);
