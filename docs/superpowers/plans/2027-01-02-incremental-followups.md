# Plan: follow-ups of the incremental I/O model

Design: [2027-01-02-incremental-followups-design.md](../specs/2027-01-02-incremental-followups-design.md)
("spec" below). Status: written 2027-01-02, in progress.

**Started 2027-01-02 on the maintainer's go, as one stacked pull request.** The maintainer asked for
the implementation on top of PR 60 (`kacurez/fervent-babbage-w78889`) as one new PR: branch
`claude/incremental-followups`, based on that branch, not five PRs off `main`. The rows of "Pull
requests" below are now groups of commits in that one PR; their tiers and hand checks still hold, and
the PR as a whole is **High** tier because task 3 edits `.github/workflows/`. Line numbers here are
those of `3c9ffe8`; find the symbol, not the line.

## Rules

- One subagent per task, with the model in the table. Each subagent gets its task section, the spec
  section it names, and these rules.
- Codex reviews each task (brief, report, diff). Important findings go to the maintainer before any
  fix; approved fixes get a narrow Codex re-review of the fix commits. Nits go to a ledger for the final
  gate. After three review rounds, stop and ask.
- One feature branch and one **draft** PR per row of "Pull requests". Nobody pushes to `main` or tags.
- One logical commit per task. Before each: `go build ./... && go test ./...`. Before each PR:
  `make lint` (`deadcode` and the chart golden diff run nowhere else).
- Chart, operator and controller changes need `make e2e-k8s` on OrbStack. The maintainer runs it. What
  an agent can show is the kind job of `e2e.yml`, green on the head commit.
- `make tidy`, never a bare `go mod tidy`. No task needs a new module, a CRD change or a component
  schema change; if one turns out to, stop and report. (CRD: types, manual `DeepCopyInto`,
  `charts/datuplet/crds/`, `make k8s-reload-crds`, High tier. Schema: `make sync-component-schemas`.)
- No migration or compatibility code. A statement in `docs/` or `CLAUDE.md` that a task makes untrue is
  corrected in that task.
- User-visible changes get one bullet under `[Unreleased]` in `CHANGELOG.md`.

## Decisions this plan follows (spec section 13; the maintainer accepted each on 2027-01-02)

| Question | Assumed | If decided otherwise |
|---|---|---|
| 1. UI unit tests in PR CI | yes, own PR | task 3 is dropped, and the wrong comment in `pr.yml` stays |
| 2. Above the operator's ceiling | error | task 8: severity and its tests; task 9: one sentence in `docs/pipeline-api.md` |
| 3. Spike thresholds | no slower than raw, at most 20% of the bytes | task 10: the verdict only |

## Pull requests, in this order

| PR | Tasks | Tier | Merges after |
|---|---|---|---|
| P1 UI | 1, 2 | Medium | the hand checks of tasks 1 and 2 |
| P2 UI tests in CI | 3 | **High** (`.github/workflows/`) | P1, so that it runs the new tests; the maintainer's `make e2e-k8s` or an explicit exception |
| P3 Patterns page | 4 | Medium (`CLAUDE.md` and a skill file are not on the Low list) | P1, because the text names the "Advanced" disclosure; validation of the three examples |
| P4 Gateway cleanup | 5, 6 | Medium | — |
| P5 Limits | 7, 8, 9 | Medium | the maintainer's `make e2e-k8s` |
| — Spike | 10 | no code merged | — |

## Tasks

| # | Task | Spec | Size | Model |
|---|---|---|---|---|
| 1 | Full refresh on the trigger page; heading of warnings | 2, 3 | S | sonnet |
| 2 | "Advanced" disclosure for `strategy` and `onRewrite` | 4 | S | sonnet |
| 3 | UI unit tests in PR CI | 13 | S | sonnet |
| 4 | `docs/pipeline-patterns.md` and three examples | 6 | S | sonnet |
| 5 | Remove dead position deletes and deletion vectors | 8 | M | opus |
| 6 | Create-only survivor files on GCS | 9 | S | sonnet |
| 7 | `pkg/gatewaylimits`; operator and sidecar | 5.2, 5.3 | M | opus |
| 8 | Ceilings in validation and pipeline-api | 5.4 | M | opus |
| 9 | Chart values, refusals, placeholders, docs | 5.2, 5.5, 5.6 | M | sonnet |
| 10 | Column projection spike | 7.4 | M | opus |

**Parallel work.** Tasks 1, 2, 4, 5, 6, 7 and 10 can start at once, each in its own worktree; the
commits of one PR are then put on its branch. 7 → 8 → 9 is a chain. 3 comes after 1 and 2. Files that
several tasks edit (reconcile them before a branch is merged):

| File | Tasks |
|---|---|
| `CHANGELOG.md` | 1, 2, 4, 5, 6, 9 (own bullet; resolve by keeping both) |
| `docs/incremental.md` | 1 (Full refresh), 4 (link at the top), 9 (Limits) |
| `docs/pipeline-api.md` | 4 (inputs), 8 (errors), 9 (gateway settings) |
| `docs/known-limitations.md` | 5; 10 after a "stop" |
| `CLAUDE.md` | 3 (CI contract), 4 (feature docs), 6 (fake GCS), 7 (key directories) |
| `pkg/icebergjob/compact.go` | 5 (dead deletes), 7 (the variable's name) |

## Task 1 — full refresh on the trigger page, heading of warnings (P1)

**Files.** New: `ui/product/lib/trigger.js`, `ui/product/lib/trigger.test.mjs`. Edit:
`ui/product/pages/pipeline-trigger.js`, `ui/product/lib/findings.js`, `docs/incremental.md` ("Full
refresh": one sentence), `CHANGELOG.md`.

1. `trigger.js`, pure, no imports: `triggerBody(fullRefresh)` returns the JSON string, `{}` without the
   tick; `afterTrigger(out)` returns `{action: 'open', id}`, `{action: 'stay', id, warning}` or
   `{action: 'done'}` (no `id` in the answer, as today).
2. The page: checkbox and text of spec 3.2, word for word. On `stay`, a callout with the escaped warning
   and the link "Open run". Today's `finally` always enables the button again; do so only after an error
   or `done`. Correct the comment at the top of the file ("with an empty body").
3. `findings.js:34`: "1 warning" / "N warnings". The save path prints "Saved with warnings." itself.

**Tests** in `trigger.test.mjs`: `body is {} unless full refresh is asked for`; `no warning opens the
run`; `a warning stays and keeps the run id`; `no id is done`. The heading is checked by hand: Node
cannot import `findings.js`, which imports `/ui/api.js` by URL.

**Command.** `node --test ui/product/lib/*.test.mjs` (Node 22, nothing to install; 23 tests today).
**Proof.** PR CI: none before task 3. By hand against `make deploy-local`, required before merge: no tick;
a tick on a pipeline with a `new` input; a tick on one without (stays, link works); an error; Validate and
Save with warnings.

**Done when**

- [ ] Every hand check was done. One the agent cannot do is an open "Maintainer hand-off" item in the PR,
      which stays draft until the maintainer has done it.
- [ ] The text says that the run replaces the pipeline's `append` outputs and that those tables should
      have no other writer. No text says that a second writer makes the run fail.
- [ ] After a warning the button cannot start a second run.

## Task 2 — "Advanced" disclosure on an entry (P1)

**Files.** `ui/product/lib/io-entries.js`, `ui/product/lib/io-entries.test.mjs`,
`ui/product/lib/io-editor.js`, `CHANGELOG.md`; `ui/product/style.css` only if the card needs it.

1. `advancedOpen(e, list, findings)` in `io-entries.js`; `findings` is what `placeFindings(...).row(e)`
   returns. True for a value other than the default (also an unsupported one), and for a finding whose
   path ends in `.read.mode`, `.read.onRewrite` or `.write.strategy`.
2. In `io-editor.js`, move the `strategy` select out of `upsertHTML` and the `onRewrite` select out of
   `readHTML`, into one `<details class="sform-group sform-advanced">` as in
   `ui/product/pages/pipeline-detail.js:348-353`, only for a `new` input or an `upsert` output.
3. Keep `data-f="strategy"` and `data-f="onRewrite"`: the change handler finds the fields by them.

**Tests** in `io-entries.test.mjs`: `advanced is closed for defaults` (absent, and both explicit
defaults); `advanced is open for other values` (`copy_on_write`, `rebuild`, `strategy: nope`); `advanced
is open for its findings` (the three paths; one on `write.key` leaves it closed).

**Command, proof.** As task 1. By hand: `strategy: equality_delete` from YAML survives YAML → Form → YAML;
a pipeline that upserts a table and reads it with `new` shows `onRewrite` after Validate (before merge).

**Done when**

- [ ] `write.key`, `read.column`, `read.last` and `partitionBy` are where they were.
- [ ] No `<details>` on entries without an advanced field.
- [ ] Both hand checks were done, or are an open "Maintainer hand-off" item that keeps the PR in draft.

## Task 3 — UI unit tests in PR CI (P2, High, question 1)

**Files.** `.github/workflows/pr.yml`: a job `ui-unit` with checkout, `actions/setup-node` (Node 22) and
`node --test ui/product/lib/*.test.mjs`. Also correct the comment at lines 73-76: no fake-gcs-server
test runs (see "Out of scope / noticed"). `CLAUDE.md` ("CI contract"): add the job.

**Tests, proof.** The job, on the reviewed draft PR (`pr.yml` skips a branch push without a PR).

**Done when**

- [ ] The job is green on the head commit of the draft PR, and its log shows that the tests ran.
- [ ] The maintainer's `make e2e-k8s` on OrbStack is green, or the maintainer granted an explicit
      exception; the PR records which. It may say that the run exercises nothing this task changes.
- [ ] The maintainer has read the diff.
- [ ] The PR says that the maintainer may add the job to the required checks; the agent does not touch
      the ruleset.

## Task 4 — patterns page and examples (P3)

**Files.** New: `docs/pipeline-patterns.md`, `examples/pipelines/api-cursor.yaml`,
`examples/pipelines/incremental-new.yaml`, `examples/pipelines/incremental-merge.yaml`. Edit, for links:
`docs/incremental.md`, `docs/pipeline-api.md` (inputs section), `README.md`, `examples/README.md`,
`.claude/skills/datuplet-operator/references/pipeline-doc-format.md`, `CLAUDE.md` ("Feature docs"),
`CHANGELOG.md`.

1. The page as in spec section 6. Link to `incremental.md`, do not repeat it.
2. Examples with the header comment of `examples/pipelines/upsert.yaml`. Start from
   `tests/e2e/pipelines/k8s/cursor-extract.yaml` and `tests/e2e/pipelines/k8s/incremental-new.yaml`.
   `incremental-merge.yaml` ends in an `iceberg-maintenance` stage that lists the table.
3. State for every `append` output that the component is its only writer.

**Tests, commands.** `go test ./examples/ -v`: `TestExamplesAreValid` picks the new files up, but only
parses them. Before merge, with a server: `datuplet pipeline validate -f <file>` for all three.

**Proof.** Only an install proves that they fit the component schemas and that the second run does what
the page says.

**Done when**

- [ ] Every row of the table links to an example or has its snippet; no link is broken.
- [ ] `pipeline validate` gives no error and no warning for all three. Without a server, this is an open
      "Maintainer hand-off" item, and the PR stays draft.

## Task 5 — dead position deletes and deletion vectors (P4)

**Files.** `pkg/icebergjob/equality_deletes.go`, `pkg/icebergjob/compact.go`,
`pkg/icebergjob/commit_shared.go`, `pkg/icebergjob/upsert_cow.go`, `pkg/icebergjob/compact_test.go`,
`pkg/datagateway/goplane/compact_deletes_test.go`, `pkg/datagateway/goplane/upsert_cow_test.go`,
`docs/known-limitations.md` ("Deletes" under compaction; M5c), `docs/components.md` (`compact.enabled`),
`CHANGELOG.md`.

**Step 1, an experiment before any production change, not committed while it fails:**
`TestRemoveOneOfTwoVectorsInAPuffinFile` in `compact_deletes_test.go` (temporary directory, no Docker).
On a v3 table with two data files, write one Puffin file with a vector for each
(`table/dv.NewDVWriter`, then a `RowDelta`). Remove **one** in both ways our code does it:
`NewRewrite(...).DeleteFile`, as compaction, and `ReplaceFiles`, as `replace_partitions` and
`copy_on_write`. The other vector must still be live and applied. If it passes, the test stays, in the
task's one commit.

**Stop rule.** If either way removes both vectors or is refused, do not work around it. Drop the test,
record the result in the report and the PR, and do the position deletes only: `deadDeletes` skips
deletion vectors, step 3 is not needed, `TestCompactRemovesOneVectorOfAPuffinFile` and the vector cases
of the other tests are omitted, and the sentence on vectors in known-limitations stays. If position
deletes cannot be removed either, stop the task.

2. `deadEqualityDeletes` becomes `deadDeletes`: list every live delete file; "needed" also takes
   `t.DeleteFiles` and `t.DeletionVectorFiles` of the scan tasks. The identity is the path, and for
   `table.IsDeletionVector` the path plus `ReferencedDataFile()`.
3. `commit_shared.go:544-549` merges the dead files with those of the replaced partitions **by path**.
   Use the same identity, or the second vector of a Puffin file is lost from the list.
4. `compact.go`: comments, error texts and the SUPERSEDED reason say "delete files". `SafePosDeletes` and
   `SafeDeletionVectors` stay nil; correct the comment that gives the reason.
5. Docs: dead ones are now removed (`components.md` names equality deletes only). M5c says "every file of the table"; it is the files with the same or
   a lower sequence number, of the partition, within the path bounds. Promise no raw reads.

| Test | Asserts |
|---|---|
| `TestCompactRemovesDeadPositionDelete` | v2, delete in one file: afterwards no delete file is live, `DeletesRemoved` is 1 |
| `TestCompactRemovesLeftoverPositionDelete` | a position delete no data file needs goes without a rewrite (`FilesRemoved` 0) |
| `TestCompactRemovesOneVectorOfAPuffinFile` | v3, `MaxInputFiles: 1`: the vector of the rewritten file goes, the other still hides its row |
| `TestCompactTable_SharedPositionDeleteKept` (exists, integration) | extended: the delete is live after the first compaction, gone after the second |
| `TestReplacePartitionsPositionDeletes` | the deletes of the replaced partition go, those of another stay; v2, and v3 with both vectors in one Puffin file |
| `TestCopyOnWritePositionDeletes` | the same for a `copy_on_write` upsert; no deleted row comes back |

**Commands.** `go test ./pkg/icebergjob/... ./pkg/datagateway/...`, and with Docker
`go test -tags=integration -count=1 -timeout 25m ./pkg/icebergjob/... ./pkg/datagateway/goplane/...`

**Proof.** PR CI runs both. Not proven anywhere: delete files written by Spark or Trino.

**Done when**

- [ ] The result of step 1 is in the report.
- [ ] Every test compares the rows before and after.
- [ ] No path-only comparison of delete files is left in `pkg/icebergjob`, or the report justifies it.
- [ ] No doc says that the RPC answer or the CLI shows the number: it is in the gateway log only.

## Task 6 — create-only survivor files on GCS (P4)

**Files.** `pkg/datupleticeio/gcs_factory.go`, `pkg/datupleticeio/gcs_factory_test.go`,
`pkg/datagateway/goplane/storage.go`, `pkg/datagateway/goplane/storage_test.go`, `CLAUDE.md` (the test
gates name fake-gcs-server), `CHANGELOG.md`.

1. An exported interface in `pkg/datupleticeio`, `ExclusiveCreator` with
   `CreateExclusive(name string) (iceio.FileWriter, error)`. `*gcsIO` implements it with
   `blob.WriterOptions{IfNotExist: true}` and shares the body with `Create`; compile-time assertion.
2. `createUpload` calls it for a file with `survivorPrefix` on an IO that has it. The S3 branch does not
   change. The comment says what a 412 means: the attempt fails, the object is not taken for ours, the
   intent stays recoverable.

**Tests.**

- `TestGcsIOCreateExclusive` (in-memory bucket) — the second write of a name fails at `Close` with
  `gcerrors.FailedPrecondition`, the first content is unchanged; `Create` still overwrites.
- `TestCreateUploadExclusiveIO` (fake IO, `gs://` paths) — a survivor name calls `CreateExclusive`, an
  ordinary one `Create`.
- `TestSurvivorConflictIsRecoverable` — that error, wrapped as the writer wraps it, is neither
  `icebergjob.IsNotApplicable` (blocks the intent) nor `catalogwriter.IsCommitConflict` (retried in place).
- `TestCreateUploadSurvivorOnce` (exists, S3) passes unchanged.

**Command.** `go test ./pkg/datupleticeio/... ./pkg/datagateway/goplane/...`
**Proof.** PR CI proves the option down to gocloud. fake-gcs-server proves nothing today: our factory has
no endpoint setting, and Lakekeeper cannot register such a warehouse (`.github/workflows/e2e.yml:158-166`).
**Real bucket, by the maintainer on GKE, not a merge condition.** Two separate pieces of evidence:

- *The precondition is sent:* run a `copy_on_write` upsert twice (as
  `tests/e2e/pipelines/k8s/upsert-cow-first.yaml` and `upsert-cow-second.yaml`). Both succeed with one row
  per key, and with the bucket's data access log on, the insert of a `part-cow-*` object carries
  `ifGenerationMatch=0`. The names are fresh UUIDs, so this says nothing about a refusal.
- *A same-name create is refused:* write one name twice with `CreateExclusive` (a throwaway program, not
  committed) to a disposable object of a real bucket. The second fails with
  `gcerrors.FailedPrecondition` and the content is unchanged. Without this, the 412 mapping stays
  unverified.

**Done when**

- [ ] The PR says for each of the two who checked it, or that it is unverified.
- [ ] `CLAUDE.md` no longer says that the integration tests use fake-gcs-server.

## Task 7 — `pkg/gatewaylimits`, operator and sidecar (P5)

**Files.** New: `pkg/gatewaylimits/limits.go`, `pkg/gatewaylimits/limits_test.go`. Edit:
`pkg/datagateway/upsert_limits.go`, `pkg/datagateway/deleted_keys.go`, `pkg/datagateway/commit_pool.go`,
`pkg/icebergjob/compact.go` (the variable's name), `cmd/pipeline-operator/main.go` and `main_test.go`,
`pkg/k8s/controllers/pipelinerun_controller.go`, `pkg/k8s/controllers/pipelinerun_jobs.go` and
`pipelinerun_jobs_test.go`, `CLAUDE.md` (key directories). Each step builds:

1. The leaf package: the five names, their ranges, and one strict parser per kind (keys, bytes,
   duration). It imports only the standard library and `pkg/pipeline/iospec`.
2. The gateway uses it. Its behaviour does not change: an invalid value is a log line and the default.
   `max(1536 MiB, 4 × read budget)` and the 30 minutes of `copy_on_write` stay where they are.
3. The operator reads the five at start, in a function that can be tested. An invalid one logs the
   variable and exits, like `DATUPLET_RUNTIME_PULL_POLICY`.
4. A field `GatewayLimits []corev1.EnvVar` on the reconciler; `buildGatewaySidecarEnv` appends it.

**Tests.**

- `TestParse` — per variable: unset, both ends of the range, one beyond each, text, `2e+06`, spaces.
- `TestGatewayLimitsFromEnv` (operator) — the set ones in a fixed order; an invalid one is an error that
  names its variable.
- `TestBuildGatewaySidecarEnv_Limits` — set ones are there, unset ones absent.
- `TestUpsertLimitsAreTheOperators`, `TestCommitTimeoutFromEnv` and the `CompactDeletedKeyBudget` table in
  `server_v2_compact_test.go` keep their expectations. They pin the effective defaults of spec 5.2.

**Commands.** `go test ./pkg/gatewaylimits/... ./pkg/datagateway/... ./pkg/icebergjob/...
./pkg/k8s/controllers/... ./cmd/pipeline-operator/...` **Proof.** PR CI: parsing and the pod spec. Only
a cluster proves that a sidecar starts with the values.

**Done when**

- [ ] The names and ranges exist once in the repository.
- [ ] `go list -deps ./cmd/pipeline-operator | grep -E 'pkg/(datagateway|icebergjob)'` prints nothing.
- [ ] Without the variables, the sidecar's environment is the same as before.

## Task 8 — ceilings in validation and pipeline-api (P5)

**Files.** `policy.go`, `validate.go` and their tests in `pkg/pipeline/validate/`; `server.go`,
`pipeline_handlers.go`, `preview_handlers.go` and their tests in `pkg/pipelineapi/http/`;
`cmd/pipeline-api/main.go`; `docs/pipeline-api.md` (which errors are a 403). Callers that get a nil
argument: `pkg/pipelineapi/http/run_handlers.go`, `pkg/pipelineapi/preview/service.go`,
`pkg/pipelineapi/storage/compact_table.go`, `pkg/k8s/controllers/pipeline_controller.go`,
`pkg/k8s/controllers/pipelinerun_controller.go`, and tests in `validate`, `preview` and `registry`.
Each step builds:

1. `Finding.OverPolicy bool` with `json:"-"`, set only by `checkGatewayBounds`. The `PUT` and preview
   handlers test it instead of the path prefix. `policy.go:96` converts with `Finding(f)`; that stops
   compiling, so name the fields.
2. `type Limits struct{ UpsertMaxKeys, MaxPendingDeleteKeys int64 }` and the argument `limits *Limits` on
   `ValidateTyped`, `ValidatePipelineDoc` and `ValidatePipeline`. **Nil is "not enforced"**; zero never
   means 2000000. All callers pass nil in this step.
3. `checkGatewayCeilings`: an error with the text of spec 5.4, not for a value that already has the
   fixed-range finding. `checkUpserts` quotes the document's number, else the ceiling, else 2000000.
4. `Server.WithGatewayLimits(*validate.Limits)`, passed in the first **and** the second call of the
   validate, `PUT` and preview handlers. `storedPipelineSpec` keeps nil.
5. `cmd/pipeline-api/main.go` builds the limits with the parser of task 7 and 2000000 for an unset
   variable. An invalid one is an error at start.

Trigger, the controllers, the compaction document and the rewritten preview document stay at nil. A short
comment at trigger and in `preview/service.go` says why.

| Test | Asserts |
|---|---|
| `TestGatewayCeilings` | at and below: nothing; above: an error at the path that names the chart value; nil limits: nothing; above 100000000: one finding |
| `TestUpsertWarnings` (exists, extended) | the three sources of the quoted number |
| `TestPolicy_GatewayBounds` (exists, extended) | only policy findings have `OverPolicy`; it is not in the JSON |
| `TestPostPreview_OverCeiling400` | superadmin and not: 400 with the finding, nothing created |
| `TestPostPreview_WithinCeiling` | superadmin and not, at and below each of the two ceilings, and with nil limits: 202 |
| `TestPutPipeline_WithinCeiling` (**DB**) | the same cases: the document is stored |
| `TestPostPreview_OverPolicy403` | `chunkSize` above the policy, not superadmin |
| `TestPostPreview_RaisedCeiling202` | 3000000 with a ceiling of 5000000 |
| `TestRewrite_KeepsGatewaySettings` | the rewritten preview document has the 3000000 and validates with nil |
| `TestCreate_AboveDefaultCeiling` (preview service, **DB**) | `Create` accepts that document |
| `TestPutPipeline_OverCeiling400` (**DB**) | as for preview; the document is not stored |
| `TestPutPipeline_BufferSizeOutOfRange400` (**DB**) | a fixed bound is a 400 for a non-superadmin, not today's 403 |
| `TestPutPipeline_NonSuperadmin_OverGatewayBound_Forbidden` (exists, **DB**) | still 403 |
| `TestValidatePipeline_OverCeiling` (**DB**) | 200 for both kinds of user: the error finding above each ceiling, none at, below, or with nil limits |
| `TestTriggerRun_StoredAboveCeiling` (**DB**) | a stored document above a lowered ceiling still starts |

**Commands.** `-p 1`, because the packages reset the schema of one shared database:

```
docker run -d --name dt-pg -e POSTGRES_PASSWORD=test -e POSTGRES_DB=test -p 55432:5432 postgres:16
until docker exec dt-pg pg_isready -h 127.0.0.1 -U postgres; do sleep 1; done
TEST_DATABASE_URL='postgres://postgres:test@localhost:55432/test?sslmode=disable' \
  go test -v -p 1 -count=1 ./pkg/pipelineapi/... ./cmd/pipeline-api/...
go test ./pkg/pipeline/... ./pkg/k8s/controllers/...
```

**Proof.** PR CI runs only the tests without **DB**: no CI workflow sets `TEST_DATABASE_URL`, so **DB**
tests run only where the implementer or maintainer provides a Postgres.

**Done when**

- [ ] The `-v` output in the PR shows each **DB** test by name as run, not skipped. If the agent has no
      Postgres, this is an open "Maintainer hand-off" item and the PR stays draft.
- [ ] A ceiling error is the same for a superadmin and another user on all three routes.
- [ ] `grep -rn 'HasPrefix(f.Path, "gateway' pkg/` finds nothing.

## Task 9 — chart values, refusals, placeholders, docs (P5)

**Files.** In `charts/datuplet/`: `values.yaml`, `templates/_helpers.tpl`, `templates/validate.yaml`,
`templates/pipeline-operator/deployment.yaml`, `templates/pipeline-api/deployment.yaml`. New:
`tests/charttmpl/gateway_limits_test.go`. `ui/product/lib/gateway.js`. Docs: `docs/incremental.md`
(Limits), `docs/pipeline-api.md` (gateway settings), `docs/troubleshooting.md` ("is more than this
gateway allows"), `docs/install.md`, `components/iceberg-maintenance/README.md`, `CHANGELOG.md`.

1. The `gatewayLimits` block of spec 5.2, all empty. The comments give the effective default, the memory
   that a raise costs, and the advice of twice the minimum for `deletedKeyBytes`.
2. One helper decides "set": neither null nor an empty string. `with` and `if` would skip `0`.
3. Operator: the five variables; pipeline-api: the two key limits; only when set, numbers through
   `int64 | quote`.
4. `validate.yaml`: the two refusals of spec 5.5, with the gateway's defaults for empty values.
5. `gateway.js:9-10`: "the operator's limit" without a number; the default of `upsertMaxKeys` is the
   lower of it and the pending limit.
6. Docs: `gatewayLimits` is how an operator sets them, with the effective defaults of spec 5.2. The
   sentences that the chart sets neither variable and that validation does not know them go.

**Tests** (`gateway_limits_test.go`).

- `TestGatewayLimitsUnset` — no such variable on any pod, also for null.
- `TestGatewayLimitsRendered` — all five on the operator, the two key limits on pipeline-api; `50000000`
  is not `5e+07`; `0` is rendered.
- `TestGatewayLimitsRefused` — pending × 96 above the read budget, also with one of the two at its
  default; the compaction budget below the read budget. Each message names both values.
- `TestGatewayLimitsAccepted` — pending at exactly the budget; `upsertMaxKeys` above the pending limit.
- `TestGatewayLimitsConstants` — the edge computed from `icebergjob.DeletedKeyBytes`,
  `datagateway.DefaultDeletedKeyBytes` and `iospec.DefaultMaxPendingDeleteKeys` is the edge of the chart.

**Commands.** `helm dependency build charts/datuplet`; `helm lint charts/datuplet`;
`go test ./tests/charttmpl/... -v` (skips without helm: check that it ran); `node --test
ui/product/lib/*.test.mjs`; `make lint`. The goldens in `charts/datuplet/_render/` cover only Lakekeeper;
if they change, stop.

**Proof.** PR CI: rendering and refusals. The kind e2e job: an install with all values empty. A set value
is proven only by the maintainer on OrbStack. First `duckdb --version`, then `make e2e-k8s
E2E_REQUIRE=1`. A successful run uninstalls both releases and deletes the namespace, so deploy a stack
that stays (`make deploy-local`) for the checks: (a) `helm upgrade` with
`gatewayLimits.maxPendingDeleteKeys=1000000`, run the `upsert` example, read the environment of the
`gateway` container; (b) save a document with 1500000, as superadmin and as another user: the same 400;
(c) set `gatewayLimits.commitTimeout=1s`: the operator fails at start and names the variable.

**Done when**

- [ ] `helm template` with default values is the same as on `main` (diffed).
- [ ] No doc says any more that nothing sets or knows these limits.
- [ ] Before the PR leaves draft, it records the maintainer's green e2e run, the sidecar's environment
      values (a), both 400 responses (b) and the startup failure (c).

## Task 10 — column projection spike (no code PR)

A throwaway branch, `spike/column-projection`. No document, CRD or production change; only the report is
kept.

1. In `pkg/datagateway/goplane/reader.go`, a hardcoded list for the decoded path
   (`table.WithSelectedFields`), switched by an environment variable. The selection alone changes neither
   raw eligibility nor the output schema: with the list set, `rawEligible` must answer no and `r.schema`
   must be the projected schema. Assert the number of returned columns before any timing.
2. An integration benchmark on the existing fixture (Lakekeeper and RustFS), in the form of
   `pkg/datagateway/goplane/cluster_bench_test.go`: about 1 GiB, 50 columns of mixed types, several files.
3. 3, 10 and 25 columns and raw, each at least five times, in alternating order. Measure bytes and
   requests to the object store (with a proxy in front of it), gateway CPU and peak RSS, wall time until
   the component has all files, temporary disk. Give median, spread, machine, file and row-group sizes.

| Result at 3 of 50 columns | Verdict |
|---|---|
| wall time at most that of raw **and** at most 20% of raw's bytes | **go** |
| at most 20% of the bytes, time up to 1.5 × raw | repeat on a real bucket (from the maintainer), then the first row decides |
| anything else | **stop** |

**Output.** `docs/superpowers/specs/<date>-column-projection-spike.md`, in the form of
[the object store spike](../specs/2027-01-01-object-store-spike.md), in a docs-only PR (Low). After a
"stop" the same PR adds the numbers to `docs/known-limitations.md`. **Done when** the report says with
byte counts whether iceberg-go fetches only the needed column chunks, what was not measured, and how to
repeat the run (the patch, or a link to it).

**Placeholder: B1 itself.** After a "go" it gets its own spec and plan (High tier, CRD), starting from
spec 7.3: `read.columns` through `ReaderSpec` for the ordinary and the pinned reader, round-trip and
rejection tests in the three strict parsers, a deep copy of the slice, and column positions of the scan
schema in the equality-delete and window code. No B1 implementation task exists here.

## Final gate, per PR

Whole-branch Codex review, then push and `gh pr create --draft`. `make lint` and the full test run; for P4
also the integration packages, for P5 also the DB-backed tests. PR CI and the kind e2e job green on the
head commit. Medium: one local `/code-review`, and the maintainer reads the diff. High (P2): the same
with `/code-review max`, plus the maintainer's `make e2e-k8s` or explicit exception. The PR lists what was
**not** proven, from the "Proof" parts, and stays draft while a "Maintainer hand-off" item is open.

## Unverified assumptions

| Assumption | Source | Settled by |
|---|---|---|
| One of two vectors in a Puffin file can be removed through our two calls | spec 8.3; iceberg-go's own test of the automatic removal passes at v0.7.0 | task 5, step 1 |
| The GCS precondition is on the wire | spec 9.2; read only | task 6, upsert with the data access log |
| A refused same-name create (412) arrives as `FailedPrecondition` | spec 9.2; read only | task 6, same-name write to a real object |
| The GCS client repeats an upload whose answer was lost, and then gets a 412 | spec 9.3; read only | not settled; the design holds either way |
| iceberg-go fetches only the needed column chunks; decoding few columns is as fast as raw | spec 7.4 | task 10 |
| A sidecar in a real pod gets and uses the chart's values | spec 5.3 | task 9, maintainer's cluster |

## Out of scope / noticed (each needs its own decision)

- **Trigger answers 500 to any validation error** of the stored document
  (`pkg/pipelineapi/http/run_handlers.go:115-121`). Task 8 only avoids adding a cause.
- **The fake-GCS test always skips.** `TestDatupletGCSFactoryEndToEnd` skips without `INTEGRATION=1`, and
  skips again with it, because the harness was never written. It also needs an endpoint setting in our
  factory. Tasks 3 and 6 only correct the texts that claim otherwise.
- **No workflow sets `TEST_DATABASE_URL`**, so the DB-backed tests of pipeline-api never run in CI.
- **`DeletesRemoved` is not in `CompactTableResponse`.** Showing it to the component is a proto change.
