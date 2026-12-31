# Plan: incremental processing, one I/O model, partitioning and clustering

Design: [2026-12-27-incremental-io-design.md](../specs/2026-12-27-incremental-io-design.md).
Status: phase 0 (spike) done 2026-12-31; phase A started on the maintainer's
go. Revised after a Codex review of the plan (design section 15).

## Rules

- One subagent per task, with the model in the table. Codex reviews each
  task; Important findings go to the maintainer before any fix; fixes get a
  narrow Codex re-review of the fix commits.
- One pull request for the whole plan (decided); the phases are its commit
  groups. **Every task ends with `go build ./...` and `go test ./...` green
  for every module it touched**, and the whole tree green.
- No migration or compatibility code. Old spellings are rejected.
- **No new inert settings.** A mode or field is accepted by the validator
  only from the task that implements it; before that it is rejected with
  "not available yet".
- `make tidy`, never a bare `go mod tidy`. A schema change and
  `make sync-component-schemas` go in the same commit. CRD changes: types,
  `DeepCopyInto` and `charts/datuplet-app/crds/` together.
- Wire changes (proto, SDK, `cmd/mock-datagateway`) belong to the task that
  needs them and are named there.

## Phase 0: spike (done)

Results in design section 14.

## Phase A: the I/O model (design section 3)

| # | Task | Model |
|---|---|---|
| A1 | New package `pkg/pipeline/iospec`: input and output entry types (table or bucket, `alias`, `read.mode: all`, `write.mode: append\|replace`, `partitionBy`, `columns`), strict parse, hand-written deep copy, validation (one table-name pattern, duplicates, the explicit-mode rule), unit tests. Nothing uses it yet. | opus |
| A2 | **The switch, in one commit.** `pkg/pipeline/config`, `validate`, CRD types and manifests, `DocToCR`/`CRToDoc`, controller, gateway config (strict parse; plus project id, pipeline, component, trigger time), proto and SDK field names, mock gateway, the four components and their schemas (synced), preview rewrite and `preview/result.go`, `storage/compact_table.go` generated documents, token tests, every example, `tests/e2e/pipelines`, the documents embedded in `tests/e2e/scenarios_*_test.go`, `framework/components_bootstrap.go` and `framework/v3_variant.go`. Existing partitioning keeps working as `partitionBy`. Default write mode `replace`. Old shape rejected with a message naming the new field. | opus |
| A3 | Gateway enforcement: `OpenReader`/`OpenWriter` reject tables no entry covers; name resolution as designed; `alias` reaches the component and sql-transform names views by it; `gateway.bufferSize`/`rowGroupSize` rejected until C2. | opus |
| A4 | Remove dead surface: proto `IncrementalReadSpec`, `TransformSpec`, `GetSchema`, `GetSample`; SDK options that do nothing; `outputs.processors` and its example (rewritten with sql-transform). Regenerate checked-in Go. | sonnet |
| A5 | UI: list editors for inputs and outputs (table or bucket, alias, mode, `partitionBy`); hidden-subtree preservation holds. | sonnet |
| A6 | Docs, both skills, CLAUDE.md, known-limitations. | sonnet |

Exit (unit and integration): old shape fails validation; a write to an
undeclared table fails; an alias names the sql-transform view. Cluster
check deferred to kind CI.

## Phase B: stateless incremental (design 4.1, 5.2, 5.3, 5.5)

| # | Task | Model |
|---|---|---|
| B1 | Column types `date`, `timestamp`, `timestamptz`; http-json-extractor parses ISO 8601 into them; schema sync. | sonnet |
| B2 | `window` read: validator; cutoff from the trigger time with rounding; goplane row filter; raw serving only on an `AlwaysTrue` residual or the statistics check (decoded temporal lower bound at or after the cutoff, null count recorded as zero), on top of the existing eligibility rules; column type check. | opus |
| B3 | `replace`: empty result empties the table; `ReplaceFiles` removes delete files; only tables with an opened writer; the extractor opens a writer for an empty response. | opus |
| B4 | `replace_partitions` in `pkg/icebergjob` and the commit pool; validator rules (partitioned table; rejected with all-`new` inputs; rejected for day or hour windows into month or year partitions). | opus |
| B5 | Compaction proceeds when its planned files are live and have no new delete files. | opus |
| B6 | Integration tests on real Lakekeeper for B2 to B5; e2e pipeline (window plus `replace_partitions`, run twice, same table); one example; docs. | sonnet |

Exit: integration tests green. The e2e rerun is checked in kind CI.

## Phase C: layout (design 7)

| # | Task | Model |
|---|---|---|
| C1 | Layout mismatch is a user error outside `replace`; under `replace` the writer encodes for the declared layout and the commit changes spec, sort order and files in one transaction. | opus |
| C2 | `clusterBy` accepted: sort order on create; writer sorts each write buffer and cuts row groups; `bufferSize` and `rowGroupSize` take effect; memory within the partition writer budget. | opus |
| C3 | UI fields, docs, known-limitations; integration test asserting ordered first-column row-group ranges that share at most a boundary value; a benchmark of the real goplane writer with and without `clusterBy` (time, peak RSS) recorded in the pull request. | sonnet |

## Phase D: checkpoints and the commit protocol (design 4.2, 6)

| # | Task | Model |
|---|---|---|
| D1 | Migrations and store for `component_state`, `commit_intents`, `component_commits`; epoch, idempotent prepare and complete, blocked state; DB-backed tests. | opus |
| D2 | Internal routes begin, prepare, complete with run-token auth; overlap guard; preview begin is read-only and uses the original pipeline identity; save, delete and reset refused while an intent is unresolved. | opus |
| D3 | Gateway commit barrier: `CloseWriter` records, `Commit` freezes, finishes writers, prepares, commits with blocking submission, completes. Commit key from the intent; attempt-unique file names; snapshot summary additions; `snapshot_id` in the result. Preview commits to scratch without prepare. Confirm the extractor's two `Commit` call sites are exclusive. | opus |
| D4 | Recovery at begin; at most one commit per run; the SDK's clean exit on "already committed"; mock gateway follows. | opus |
| D5a | `new` read in gateway and goplane: pin per input, append scan, rewrite and ancestry checks, `onRewrite`, advance only on a full read. Reader range and refresh flag in proto, SDK and mock. Validator accepts `new`. | opus |
| D5b | `--full-refresh` through trigger API, CRD, controller and gateway; sql-transform keeps columns for an empty input and exposes the refresh flag. | sonnet |
| D6 | Snapshot expiry and orphan cleanup skip tables named in an unresolved intent. | sonnet |
| D7 | `datuplet pipeline state` (show, `--reset`, `--abandon`), their API routes, UI run detail. | sonnet |
| D8a | Failure-injection integration tests on real Lakekeeper, exactly-once group: stop after prepare, after some tables, after all tables, after complete; a process killed mid-commit; two gateways on one intent for `append`, `replace` and `replace_partitions`; pod retry after complete; empty replace interleaved with another writer's append; consecutive populated and empty increments. | opus |
| D8b | Blocked-intent group: dropped or recreated table, layout changed under an intent, abandon. e2e: second run reads only new rows. Docs, including cancel after prepare. | sonnet |

Exit: every D8a case ends with each row present exactly once and the
checkpoint matching the data; every D8b case ends blocked with nothing
advanced.

## Phase E: component state (design 6.6)

| # | Task | Model |
|---|---|---|
| E1 | Proto, gateway, SDK and mock `State()` / `SetState()`; size limit; state in begin and complete; `Commit` fails when state is set and an output mode was defaulted. | sonnet |
| E2 | http-json-extractor cursor option; schema, sync, tests with the hermetic HTTP fixture; refuses to start with a cursor and a defaulted mode. | sonnet |
| E3 | e2e: second run requests only newer records; component-author skill and docs. | sonnet |

## Phase F: upsert (design 5.4, 5.5)

| # | Task | Model |
|---|---|---|
| F1 | goplane writes equality-delete files with Parquet field ids, one per touched partition; key collection across writers, non-null and duplicate-key checks, key cap. | opus |
| F2 | `equality_delete` commit as one row delta; intent contents for upsert; recovery re-reads footers; pending-delete limit checked before prepare. | opus |
| F3 | Gateway reader loads delete files once per read; measured memory budget. | opus |
| F4 | Compaction selects files with attached deletes and removes dead equality-delete files; `replace` and `replace_partitions` remove the right delete files. | opus |
| F5a | `copy_on_write` rewrite (never `Transaction.Delete`): lineage kept, existing deletes applied, key-value confirmation. | opus |
| F5b | `copy_on_write` commit: replan on conflict and on recovery. | opus |
| F6 | Validator (key, strategy, partition columns in key, compaction warning), UI, docs, known-limitations. | sonnet |
| F7 | Integration tests on real Lakekeeper for both strategies: read back through iceberg-go, the gateway and DuckDB (`-tags duckdb_arrow`); an upsert spanning several partitions followed by `replace_partitions` and by `replace`; a concurrent append; compaction racing an upsert; recovery races for both strategies, with intervening writes; expiry and orphan cleanup with equality deletes. e2e upsert pipeline. | opus |

Exit: an upserted table reads the same through all three readers, before
and after compaction.

## Final gate

`make lint`; `go test ./...` with `TEST_DATABASE_URL` set; the
integration-tagged tests including new packages added to
`.github/workflows/pr.yml`; the `duckdb_arrow` module tests; schema sync and
chart render check; green PR CI including the kind e2e job. Not possible
here and left to the maintainer: `make e2e-k8s` on OrbStack,
`/code-review max` and `/security-review` (High tier: the commit path).
