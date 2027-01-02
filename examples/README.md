# Datuplet Pipeline Examples

This directory contains runnable pipeline examples demonstrating Datuplet's core capabilities.

## Available Examples

| File | What it Demonstrates | Components |
|------|----------------------|-----------|
| `pipelines/simple-http-extract.yaml` | Basic extraction: fetch JSON from public API and write to table | `http-json-extractor` |
| `pipelines/full-etl.yaml` | Full ETL: extract JSON, then SQL-transform into curated table | `http-json-extractor`, `sql-transform` |
| `pipelines/etl-duckdb.yaml` | Extract JSON, then aggregate with DuckDB SQL transform | `http-json-extractor`, `sql-transform` |
| `pipelines/drop-columns.yaml` | Generate data, then drop columns in a SQL transform | `data-generator`, `sql-transform` |
| `pipelines/incremental-window.yaml` | Recompute the last 7 days on every run: a `window` input and a `replace_partitions` output | `data-generator`, `sql-transform` |
| `pipelines/upsert.yaml` | Keep one row per key: `write.mode: upsert`, then compaction | `data-generator`, `iceberg-maintenance` |
| `pipelines/api-cursor.yaml` | Fetch only newer records from an API (a cursor) and append them | `http-json-extractor` |
| `pipelines/incremental-new.yaml` | Process each row once: a `new` input and an `append` output | `data-generator`, `sql-transform` |
| `pipelines/incremental-merge.yaml` | Merge the new rows of a growing table into one row per key, then compact | `data-generator`, `sql-transform`, `iceberg-maintenance` |
| `pipelines/secrets-http-auth.yaml` | HTTP extraction authenticated with a secret-backed header | `http-json-extractor` |

`inputs` and `outputs` are lists of entries (`table: <bucket>.<table>` or
`bucket: <name>`). The default write mode is `replace`; examples that accumulate
set `write: {mode: append}`. See
[`docs/pipeline-api.md`](../docs/pipeline-api.md#inputs-and-outputs).

To choose between the incremental examples, see
[`docs/pipeline-patterns.md`](../docs/pipeline-patterns.md).

## How to Run

Every file in this directory is envelope-free (RFC 027 §3 — no `apiVersion`/`kind`/`metadata`,
just `name`/`description`/`gateway`/`stages` at the top level) and validated by the CI guard
(`examples/examples_guard_test.go`), which checks that each one validates against the built-in
components with no error and no warning.

You can run a pipeline using any of these methods:

### 1. CLI
```bash
datuplet pipeline put -f examples/pipelines/<example-file>
datuplet trigger <pipeline-name>
```
`pipeline put` upserts the doc (the name is taken from the file's top-level `name` unless you
pass one explicitly); `trigger` starts a run. See `datuplet pipeline help` and `datuplet help`
for the full flag reference (`--remote`, `--project`, `--wait`, etc).

### 2. UI (Pipeline Management Portal)
1. Navigate to **Pipelines** → **New**
2. Paste the entire YAML content from an example file
3. Click **Save**
4. Click **Trigger** to start a run

### 3. REST API
See [`docs/pipeline-api.md`](../docs/pipeline-api.md) for:
- **Upload a pipeline** — `PUT /api/v1/projects/{pid}/pipelines/{name}` with the YAML
- **Trigger a run** — `POST /api/v1/projects/{pid}/pipelines/{name}/runs`

## Prerequisites

All examples require a running Datuplet installation. See [`docs/install.md`](../docs/install.md) for setup instructions.
