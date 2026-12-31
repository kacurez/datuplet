# Plan: incremental processing, one I/O model, partitioning and clustering

Design: [2026-12-27-incremental-io-design.md](../specs/2026-12-27-incremental-io-design.md).
Status: phase 0 (spike) done 2026-12-31; results in design section 14. Decisions
in section 11 of the design are made. Later phases start on a further go.

## Rules

- One subagent per task, with the model in the table. Codex reviews each
  task; Important findings go to the maintainer before any fix; fixes get a
  narrow Codex re-review of the fix commits.
- One pull request for the whole plan (decided); the phases are its commit
  groups, and each phase ends with the tree building and tests green.
- No migration or compatibility code. Old spellings are rejected.
- **No new inert settings.** A mode or field is accepted by the validator
  only from the phase that implements it. Until then it is rejected with
  "not available yet".
- Before every commit: `go build ./... && go test ./...` for touched
  modules; `make tidy`, never a bare `go mod tidy`. Before every pull
  request: `make lint`, the integration-tagged tests, schema sync, chart
  render check. The kind e2e job in CI is the cluster check; `make e2e-k8s`
  on OrbStack stays with the maintainer.
- CRD changes: update types, `DeepCopyInto`, and the manifests in
  `charts/datuplet-app/crds/` together.

## Phase 0: spike

| # | Task | Model |
|---|---|---|
| 0.1 | Against a real Lakekeeper v0.15.3 with the pinned iceberg-go: run design section 9 items 1 to 5 and 7; investigate item 6: upsert by equality deletes and by copy-on-write, both, since the strategy is configurable (cost, memory, effect on every reader and on compaction). No product code. Append results to the design (section 9 table, and a final section 5.4). | opus |

Exit: every row of section 9 is "run" with a result, or the design is
changed. Phase F does not start before section 5.4 is final.

## Phase A: the I/O model (design section 3)

| # | Task | Model |
|---|---|---|
| A1 | New package `pkg/pipeline/iospec`: input and output entry types, strict parse, hand-written deep copy. `pkg/pipeline/config` uses them; the old shape is rejected. `pkg/pipeline/validate`: entry is a table or a bucket, one table-name pattern, duplicate aliases and outputs, modes `all`, `append`, `replace` only. Remove the duplicated duration parser. | opus |
| A2 | `pkg/k8s/api/v1` and the CRD manifests use the same types; `DocToCR`/`CRToDoc` stop renaming. Controller writes project id, pipeline, component and the run's trigger time into the gateway config, and stops computing cutoffs. | sonnet |
| A3 | Gateway: strict config parse; `OpenReader`/`OpenWriter` reject tables no entry covers; name resolution as designed; `alias` reaches the component; one write-mode default. Decide from the writer code whether `gateway.bufferSize` and `rowGroupSize` are wired now or removed until phase C. | opus |
| A4 | Proto, Go SDK and `cmd/mock-datagateway`: `alias` and `column` names; remove `IncrementalReadSpec`, `TransformSpec`, `GetSchema`, `GetSample`, and the SDK options that do nothing. Regenerate checked-in Go. | sonnet |
| A5 | The four components: schemas and parsers to the new names and table pattern; `make sync-component-schemas`; sql-transform names views by alias; iceberg-maintenance ignores `write`. | sonnet |
| A6 | Preview rewrite on the new shape (scratch remapping kept); pipeline-api validate and save paths; tests for the rewrite. | sonnet |
| A7 | UI: list editors for inputs and outputs (table or bucket, alias, mode); hidden-subtree preservation still holds; the wrong default label goes. | sonnet |
| A8 | Examples, `tests/e2e/pipelines`, docs, both skills, CLAUDE.md. `outputs.processors` per decision 1. | sonnet |

Exit: every example and e2e pipeline is in the new shape; an input alias
changes the view name in sql-transform (e2e); a write to an undeclared table
fails; the old shape fails validation with a message that names the new
field.

## Phase B: stateless incremental (design 4.1, 5.2, 5.3, 5.5)

| # | Task | Model |
|---|---|---|
| B1 | `window` read: validator fields; cutoff from the trigger time with rounding; goplane scan with a row filter; raw passthrough only on an `AlwaysTrue` residual or our own statistics check (lower bound at or after the cutoff, no nulls); column type check. | opus |
| B2 | Column types `date`, `timestamp`, `timestamptz` in declared columns; http-json-extractor parses ISO 8601 into them. | sonnet |
| B3 | `replace`: empty result empties the table; `ReplaceFiles` removes delete files; only tables with an opened writer; the extractor opens a writer for an empty response. | sonnet |
| B4 | `replace_partitions` in `pkg/icebergjob` and the commit pool; validator: partitioned table required, rejected with all-`new` inputs (accepted from phase D), rejected for a day or hour window into month or year partitions. | opus |
| B5 | Compaction proceeds when its planned files are live and have no new delete files, instead of requiring pure appends. | opus |
| B6 | e2e: a window plus `replace_partitions` pipeline run twice gives the same table; integration tests for B1, B3, B4 on real Lakekeeper; one example pipeline; docs. | sonnet |

Exit: the rerun e2e passes; a zero-row `replace` leaves an empty table.

## Phase C: layout (design 7)

| # | Task | Model |
|---|---|---|
| C1 | `partitionBy` and `clusterBy` in entries and validator; a layout mismatch is a user error outside `replace`; under `replace` the writer encodes for the declared layout and the commit changes spec, sort order and files in one transaction. | opus |
| C2 | Sort order set on create; the writer sorts each write buffer and cuts row groups; `bufferSize` and `rowGroupSize` take effect; sort-order stamp only for single-buffer files; memory stays within the partition writer budget. | opus |
| C3 | UI fields, docs, known-limitations; integration test that row-group ranges from one buffer are disjoint; e2e for a layout change by `replace`. | sonnet |

Exit: peak gateway memory with `clusterBy` measured with
`make extractor-local` and recorded in the pull request.

## Phase D: checkpoints and the commit protocol (design 4.2, 6)

| # | Task | Model |
|---|---|---|
| D1 | Migrations and store for `component_state`, `commit_intents`, `component_commits`; epoch, idempotent prepare and complete, blocked state; DB-backed tests. | opus |
| D2 | Internal routes begin, prepare, complete with run-token auth; overlap guard; saving, deleting and resetting refused while an intent is unresolved; network policy if one applies. | opus |
| D3 | Gateway commit barrier: `CloseWriter` records, `Commit` freezes, finishes writers, prepares, commits with blocking submission, completes. Commit key from the intent. Attempt-unique file names. Snapshot summary additions. `snapshot_id` in the result. Confirm the extractor's two `Commit` call sites are exclusive. | opus |
| D4 | Recovery at begin; at most one commit per run; the SDK's clean exit on "already committed"; mock gateway follows. | opus |
| D5 | `new` read: pin per input, append scan, rewrite and ancestry checks, `onRewrite`, advance only on a full read, `--full-refresh`; sql-transform keeps columns for an empty input and exposes the refresh flag. Validator accepts `new` and its pairing rules. | opus |
| D6 | Snapshot expiry and orphan cleanup skip tables named in an unresolved intent. | sonnet |
| D7 | `datuplet pipeline state` (show, `--reset`, `--abandon`), `trigger --full-refresh`, their API routes, UI run detail. | sonnet |
| D8 | Failure-injection integration tests on real Lakekeeper: stop after prepare, after some tables, after all tables, after complete; two gateways carrying out one intent; pod retry after complete; dropped table gives a blocked intent. The spike ran the two-gateway race for append and equality-delete upsert only; cover `replace`, `replace_partitions` and a process killed mid-commit here. e2e: two runs, the second reads only new rows. Docs, including cancel after prepare. | opus |

Exit: every D8 case ends with each row present exactly once and the
checkpoint matching the data.

## Phase E: component state (design 6.6)

| # | Task | Model |
|---|---|---|
| E1 | Proto, gateway and SDK `State()` / `SetState()`; size limit; state in begin and complete. | sonnet |
| E2 | http-json-extractor cursor option; schema, sync, tests with the hermetic HTTP fixture. | sonnet |
| E3 | e2e: second run requests only newer records; component-author skill and docs. | sonnet |

## Phase F: upsert (design 5.4, 5.5)

| # | Task | Model |
|---|---|---|
| F1 | goplane writes equality-delete files with Parquet field ids; key collection, non-null and duplicate-key checks, key cap. | opus |
| F2 | `equality_delete` commit in `pkg/icebergjob` as one row delta; intent records content type and key field ids; recovery re-reads footers. | opus |
| F3 | Gateway reader loads delete files once per read; pending-delete-key limit. | opus |
| F4 | Compaction selects files with attached deletes and removes dead equality-delete files. | opus |
| F5 | `copy_on_write` as our own rewrite (never `Transaction.Delete`): lineage kept, existing deletes applied, replan on conflict and on recovery. | opus |
| F6 | Validator (key, strategy, partition columns in key, compaction warning), UI, docs, known-limitations. | sonnet |
| F7 | Integration tests on real Lakekeeper for both strategies: read back through iceberg-go, the gateway and DuckDB; a concurrent append; compaction racing an upsert; expiry and orphan cleanup on a table with equality deletes; a partitioned table. e2e upsert pipeline. | opus |

Exit: an upserted table reads the same through all three readers, before
and after compaction.

## Final gate

`make lint`; integration-tagged tests; green PR CI including the kind e2e
job; pull request description with risk tier and what was not run. Phases B,
D and F touch the commit path and are High tier under REVIEW.md:
`/code-review max` and `/security-review` are the maintainer's.
