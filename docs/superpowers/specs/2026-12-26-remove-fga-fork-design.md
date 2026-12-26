# Remove the FGA model fork and move to Lakekeeper v0.15.3 — design

Status: draft for maintainer review, 2026-12-26. No code is changed by this
document. Implementation starts only on the maintainer's go.

Sources: [architecture review](2026-12-26-architecture-product-review.md)
(decision D4, defect 13), [authorization spike](2026-12-26-lakekeeper-authz-spike.md),
a second opinion from Codex (gpt-6.3-astra, 2026-12-26), and the checks in
section 3, run for this design.

## 1. Intent

Datuplet stops shipping its own copy of Lakekeeper's authorization model.
Lakekeeper installs and upgrades its model in the OpenFGA store; Datuplet
uses that model as it is, in the same store. In the same change Lakekeeper
moves from v0.14.2 (model 4.13) to v0.15.3 (model 4.15).

Three things improve beyond the fork going away:

- A run can no longer touch other warehouses, create warehouses, or drop and
  rename tables it does not own.
- A cancelled or finished run keeps no access at all (defect 13).
- A Lakekeeper upgrade no longer needs a model re-fork.

## 2. Goals, non-goals

**Goals**

1. No model files, model upload or pin writing in Datuplet.
2. Every relation Datuplet checks or writes exists in upstream model 4.15.
3. People keep exactly the access they have today.
4. Runs, previews and apps get the narrowest grant that still works.
5. Grant and cleanup paths are correct with more than one tuple per run.
6. Install works in the current chart order, with no manual step.
7. Lakekeeper v0.15.3 everywhere: charts, test fixtures, docs.

**Non-goals** (each can follow later without undoing this work)

- Making Lakekeeper and OpenFGA prerequisites instead of bundled charts.
  Still undecided in D4. This design removes the last reason they had to be
  bundled, and section 6 keeps the start-up order independent of bundling.
- Granting through Lakekeeper's permissions API. Direct OpenFGA writes stay:
  Datuplet needs OpenFGA for checks and for the cleanup sweep anyway.
- A second Datuplet-only store or a superset model for finer permissions.
- One token for both Datuplet and Lakekeeper.
- An upgrade path for existing installs. There is no production install.
  This ships as fresh-install only, like every other model change so far.

## 3. Verified facts this relies on

Run on 2026-12-26 against Lakekeeper v0.15.3, OpenFGA v1.22.1, Postgres 16
and an S3-compatible store, with authentication on and Lakekeeper's own
model. Raw HTTP calls, no Datuplet code and no Kubernetes.

| # | Fact | Result |
|---|---|---|
| V1 | `lakekeeper migrate` creates the store, model 4.15 and the pin with the token issuer down | exit 0, pin `model_version:collaboration-4.15` written |
| V2 | One OpenFGA write with two tuples fails as a whole when one already exists; a two-tuple delete fails as a whole when one is missing and leaves the other | reproduced, `create` stayed behind |
| V3 | `on_duplicate: ignore` and `on_missing: ignore` make both idempotent, from any half-written state | 200, end state correct |
| V4 | A run with `create` + `write` on its warehouse only | config, list and create namespace, create table, load, commit to own and others' tables: all 200 |
| V5 | The same run cannot | drop or rename others' tables, drop others' namespace, create a warehouse, grant roles: all 403 |
| V6 | The same run and a second warehouse in the same project | every call 404 |
| V7 | Storage credentials for that run | read and write inside the table, write outside it 403 |
| V8 | A run with `select` on its warehouse only | load 200, read-only credentials, commit and create 403, second warehouse 404 |
| V9 | Membership as `data_admin` or `select` or `security_admin` on the project | true for project admin, security admin, editor, viewer; false for `describe`, `create`, `write`, `modify`, no grant |
| V10 | After its grants are revoked, a run still reads, commits and creates tables in a namespace it created | reproduced |
| V11 | Sweep: read every tuple the run identity holds, delete, repeat until a read is empty | clean after 2 passes; every call by the run then 404 |
| V12 | After the sweep, an editor uses and drops the run's tables and namespace | all succeed, no Lakekeeper errors logged |
| V13 | A client still naming model 4.13 after Lakekeeper migrated the store to 4.15 | checks on relations in both models keep working; granting `write` is refused; deleting works |
| V14 | Who can list warehouses in a project | viewer, editor, and a run with a warehouse grant (its own warehouse only) |

Earlier results still relied on: the role matrix and revoke-on-next-request
(spike sections 3 and 8); Lakekeeper exits if the token issuer is
unreachable at start (spike Q4); the three integration test packages pass on
a v0.15.3 fixture, with authentication off (spike section 8).

Not verified, and called out where it matters: anything on Kubernetes or
Helm, GCS on v0.15.3, the preview sweeper's grant (section 5.3), and any
Datuplet handler end to end.

## 4. Roles

### 4.1 Mapping

Model 4.15 project roles used: `project_admin`, `security_admin`,
`data_admin`, `select`; warehouse roles used: `create`, `write`, `select`,
`modify`; server `admin`. Nothing else.

| Today (fork) | After | Object |
|---|---|---|
| `project_admin` | unchanged | project |
| `editor` (people) | `data_admin` | project |
| `viewer` (people) | `select` | project |
| `datuplet_member` check | `data_admin` or `select` or `security_admin`, one batch check | project |
| `datuplet_member` list | union of three `ListObjects` calls | project |
| `data_admin` check (write handlers) | unchanged | project |
| `describe_effective` check (read handlers) | unchanged | project |
| server `admin` | unchanged | server |
| `explicit_reader` | deleted, no Go code uses it | — |

The CLI keeps `--role=admin|editor|viewer`; only the relation behind each
name changes (`pkg/pipelineapi/authz/types.go:118-123`,
`cmd/pipeline-api/admin.go:600-615`, `authz/reconciler.go:128`).

### 4.2 Membership is not `describe_effective`

The spike proposed `describe_effective` for the member check. Codex showed
it widens access: anyone given catalog-only `describe`, `write` or `modify`
would pass Datuplet's gates for project listing, secret names, storage
browse and query. The union in 4.1 matches today's set exactly (V9).

One accepted difference: a person granted `select` or `data_admin` directly
in Lakekeeper, not through Datuplet, is a Datuplet member. That is the point
of using one model.

Read handlers keep `describe_effective`. In 4.15 a `create`-only principal
no longer passes it; Datuplet never gives people `create` alone.

### 4.3 Synthetic identities

| Identity | Today | After |
|---|---|---|
| Run with outputs | `editor` on project | `create` + `write` on the run's warehouse |
| Read-only run | `viewer` on project | `select` on the run's warehouse |
| Preview execution | `editor` on project | same as a run |
| Preview sweeper | `editor` on project while purging | `modify` on the warehouse while purging (to verify, see 5.3) |
| App | `viewer` on project | `select` on project (it must pass the member gate) |

No pipeline operation needs more than `create` + `write`: FULL_LOAD replaces
data files in a transaction, and compaction, manifest rewrite, snapshot
expiry and orphan deletion are commits plus file writes (Codex's audit of
the call sites, and V4).

What a run can still do, stated plainly: it can commit to and overwrite
files of every table in its own warehouse. Narrowing to namespaces or tables
is possible later with the same mechanism.

## 5. Grants and cleanup

### 5.1 The warehouse id

Warehouse grants need the Lakekeeper warehouse id; Datuplet knows only the
name today. The list call both resolvers already make returns the id
(`pkg/pipelineapi/storage/warehouse_resolver.go:64-102`,
`lakekeeper/manager.go:428-461`); decode it there. No new database column:
`run_tuples` stores full tuples, so cleanup never needs to look it up again.

### 5.2 Writing and deleting tuples

- `WriteTuples` and `DeleteTuples` use the OpenFGA conflict options
  (`on_duplicate: ignore`, `on_missing: ignore`; go-sdk v0.8.0, server
  v1.10.0 or newer). Both become idempotent (V2, V3).
- Remove the error-text matching that stood in for this:
  `authz/openfga.go:219`, `authz/reconciler.go:93-96,171-181`,
  `k8s/reap_run_tuples.go:234-244`.
- Trigger: on a failed or timed-out write, keep the `run_tuples` row and
  fail the run. Today the row is deleted, so a write that landed but timed
  out is never cleaned up (`runbackend/k8s.go:262-269`).
- `authztest/fake.go` follows the new semantics so unit tests stay honest.

### 5.3 One cleanup routine for cancel, completion and the reaper

1. Delete the recorded grants. The run is denied on its next request to
   anything it does not own.
2. Sweep: for each object type in the model, read the tuples the run
   identity holds, with higher consistency, paginated; delete them in
   batches; repeat until one full read is empty. Cap at five passes.
3. Drop the `run_tuples` row only after an empty read. Otherwise keep it for
   the next attempt.

The loop is needed because after step 1 a run can still create tables in a
namespace it owns (V10). An empty read ends that: with no tuples, nothing
can be created.

Callers:

- **Cancel** runs it at once, then again after the pods are gone.
- **Completion**: `CompleteRun` has no caller today, and the reaper CronJob
  ships suspended, so by default a finished run keeps its grant forever
  (review defect 1). This design enables the reaper by default and makes it
  the completion path. The observer stays free of OpenFGA access.
- **Reaper** skips the tuple sweep when OpenFGA cannot be reached and keeps
  the rows. Today it drops them (`cmd/pipeline-api/reap.go:92-104`,
  `k8s/reap_run_tuples.go:163-175`).

Previews use the same routine in place of their single delete
(`preview/service.go:356-371`). The sweeper's own grant is the one unverified
piece: it lists tables, purges them and drops the namespace
(`preview/sweep.go:260-315`), which by the model needs `modify` on the
warehouse. Confirm in the implementation's first task; fall back to
`data_admin` on the project, as today, if it does not hold.

Not promised: storage credentials already handed out stay valid until they
expire, and the gateway keeps using them after a failed refresh
(`pkg/catalogwriter/vended_creds.go:168-174`). Cancel still stops the pods.

## 6. Model resolution and start-up

### 6.1 Which model

- `fgaModel.version` in the app chart stays and becomes `"4.15"`. It now
  means "the Lakekeeper model version this Datuplet release is tested
  with". `platform.fgaModelVersion` in the Lakekeeper chart goes, with the
  cross-chart check in `scripts/verify-versions.sh`.
- Lakekeeper's model override settings stay unset.
- pipeline-api resolves that one pin and passes its model id on every call,
  including the ones that omit it today (`authz/changes.go:19-68`,
  `cmd/pipeline-api/admin_lakekeeper.go:542-577,619-689`).
- After resolving, it reads the model once and refuses to enable
  authorization if a relation from section 4.1 is missing, naming it.
- `ResolveStoreAndModel` gets pagination and status checks
  (`authz/resolve.go:17-94`).

For later Lakekeeper upgrades this gives a safe order (V13): upgrade
Lakekeeper first, Datuplet keeps working on the older model id, then ship
the Datuplet release that names the new version. A Datuplet release that
names a version Lakekeeper has not installed yet simply waits (6.2).

### 6.2 Start-up order

Today pipeline-api exits if the pin is missing, and Datuplet's bootstrap Job
writes the pin first. Without that Job the pin appears only when Lakekeeper
migrates, which is a later chart; and Lakekeeper will not serve until
pipeline-api answers token discovery. That is a cycle.

Design: pipeline-api starts without the pin.

- It serves token discovery, JWKS, health and login at once.
- It resolves the model in the background, retrying with backoff.
- Until then every route that needs authorization answers 503. Never open.
- Readiness does not wait for it, so `helm --wait` on the app chart returns.
  A separate status field and a log line say whether authorization is ready.
- `scripts/register.sh` waits for authorization before its first admin call.

The resulting order needs no change to `scripts/install.sh`: OpenFGA
(infra), pipeline-api (app), Lakekeeper migrate then serve (lakekeeper),
register. V1 shows migrate needs no token issuer. The same behaviour works
unchanged if Lakekeeper later becomes a prerequisite.

Rejected: running Lakekeeper's migrate from the app chart. It keeps
fail-fast start-up but ties Datuplet's chart to running Lakekeeper's
binary, against the direction of D4.

### 6.3 What is deleted

- `charts/datuplet-app/files/fga/` (12 files), the model ConfigMap, the
  bootstrap Job and its RBAC (`templates/authz/`), the `fga-config` Secret
  and the sentinel ConfigMap, `openfgaCli` values and the renovate rule.
- Lakekeeper chart: the `wait-for-fga-pin` Job and RBAC, the
  `wait-for-fga-store` init container, `DATUPLET_FGA_MODEL_VERSION`. The
  `wait-for-pipeline-api` init container stays.
- `.github/workflows/fga-version-check.yml`, the CODEOWNERS line for the
  model, `scripts/upgrade.sh` `fga_sync_warn`.
- `pkg/pipelineapi/authz/model_test.go` and the fork cases of
  `openfga_integration_test.go`.
- `docs/fga-model-upgrades.md`, replaced by a short section on Lakekeeper
  upgrades in `docs/dependency-upgrades.md`.

The store name stays configurable through `platform.openfgaStoreName`; the
hardcoded `datuplet` copies go with the Jobs that held them.

## 7. Lakekeeper v0.15.3

- Image tag `v0.15.3` (`charts/datuplet-lakekeeper/values.yaml:59`). The
  upstream chart's newest version, 0.16.0, ships app 0.15.1, so the tag
  override stays; move the subchart from 0.13.0 to 0.16.0 and regenerate
  the golden renders.
- Fixture images: `pkg/icebergjob/lakekeeper_fixture_test.go:39`,
  `pkg/datagateway/goplane/fixture_test.go:33`.
- `serve` now refuses to start before `migrate`. The chart already orders
  them through the `check-db` init container; confirm on a cluster.
- S3: v0.15.2 turned object tagging off by default. Datuplet's writer sets
  no tags; confirm on silo and on AWS.
- GCS: v0.15 moved to Google's SDK. Not tested here. Needs a run on real
  GCS with both credential types before release.

## 8. Testing

Unit and integration (CI):

- Role mapping and the member union, on the real 4.15 model. The integration
  test loads the model the way production gets it: from a Lakekeeper
  `migrate` container, not from files in this repository.
- Conflict options against real OpenFGA: every half-written state for a
  two-tuple grant.
- The cleanup routine: sweep with more than one page, tuples appearing
  between passes, OpenFGA down (row must stay).
- Start-up: no pin, pin appears later, missing relation, wrong version.
- A fixture with authentication on, for grant scope: V4 to V8 as Go tests.

End to end (`make e2e-k8s`, High tier requires it):

- Fresh install in chart order with no manual step.
- Existing scenarios with the new roles; `tests/e2e/framework/bootstrap.go`
  resolves the pin written by Lakekeeper and seeds the new relation names.
- New: cancel a run mid-write, then prove its token is refused for a table
  it created. New: a finished run holds no tuples after one reaper cycle.
- New: a run cannot read a second warehouse.

Manual before release: GCS with both credential types; AWS S3.

## 9. Docs to update

`docs/auth-flow.md` (roles, run grants, cancellation, completion),
`docs/install.md`, `docs/known-limitations.md`, `docs/troubleshooting.md`,
`docs/dependency-upgrades.md`, `docs/pipeline-api.md`, `docs/architecture.md`,
`README.md`, `CLAUDE.md` (FGA model versioning, cancellation, authz
paragraphs), `REVIEW.md` (the High-tier path `charts/datuplet-app/files/fga/`
goes; the authz package and the Lakekeeper chart should take its place).
Stale references to remove on the way: `pkg/pipelineapi/authz/fga_model.fga`,
`admin authz-bootstrap`, "collaboration-4.3".

## 10. Delivery

One feature branch, one draft PR, High tier. The Lakekeeper upgrade cannot
ship first on its own: v0.15.3 looks for model 4.15, so upgrading with the
fork in place would mean re-forking a model that is about to be deleted.

Suggested task order, each reviewed by Codex:

1. Tuple write and delete semantics, fake, tests (5.2).
2. Warehouse id in the resolvers; preview sweeper grant check (5.1, 5.3).
3. Role constants, member union, handlers, admin CLI (4).
4. Run, preview and app grants (4.3).
5. Cleanup routine; cancel, reaper, completion; reaper enabled (5.3).
6. Model resolution, relation check, lazy start-up (6.1, 6.2).
7. Charts: delete the bootstrap and wait Jobs, Lakekeeper v0.15.3, goldens (6.3, 7).
8. e2e framework and new scenarios (8).
9. Docs (9).

## 11. Decisions for the maintainer

Decided 2026-12-26: the maintainer accepts the recommendations for Q1 to Q4
("whatever works for not forking the model") and confirms there is nothing
to migrate: change everything directly, no compatibility shims. Q5 stays
open. Plan execution: one subagent per task, each on a model chosen for the
task.

| # | Question | Recommendation |
|---|---|---|
| Q1 | Member check: exact union (4.2), or the simpler `describe_effective` that also admits catalog-only grants? | Union |
| Q2 | Run grants on the warehouse (4.3), or on the project as today? | Warehouse |
| Q3 | Enable the reaper by default as the completion path (5.3)? | Yes; without it finished runs keep access |
| Q4 | pipeline-api starts without the pin and fails closed (6.2), or keep fail-fast and run Lakekeeper's migrate from the app chart? | Start without the pin |
| Q5 | Bundled or prerequisite for Lakekeeper and OpenFGA (D4)? | Decide after this lands; nothing here depends on it |

## 12. Findings folded in

From the Codex second opinion: membership widening (4.2), two-tuple recovery
(5.2), install cycle (6.2), run grant breadth (4.3, 5.1), model version
compatibility (6.1), preview grants (4.3, 5.3), ownership after revocation
(5.3), reaper dropping records when OpenFGA is down (5.3). One correction to
it: the reaper does not run every five minutes by default, it ships
suspended.

Out of scope, noted for the ledger: `delete-project` removes tuples only for
the named creator (`cmd/pipeline-api/admin.go:424`); `register.sh` job-mode
pods may not match the OpenFGA ingress policy (inferred, not tested);
`authz/types.go` has unused type constants, one of them wrong
(`TypeTable = "table"`).

## 13. Design review round 1 (Codex, 2026-12-26)

Verdict: needs changes, 8 Important. The maintainer approved folding them in
as below. Where this section and an earlier one disagree, this section wins.

1. **Cleanup is two-phase (replaces 5.3 step 3).** Lakekeeper authorizes a
   create first and writes the ownership tuple later, so an empty read is not
   final. The `run_tuples` row is kept after the first clean sweep and marked
   swept; the reaper sweeps the identity again once the run's pods are gone
   and a grace period (default 2 minutes) has passed, and only then drops the
   row. Same for previews and finished runs.
2. **Previews store the warehouse id** in a new `previews.warehouse_id`
   column, written before any grant. The preview sweeper uses it; it has no
   user to resolve with.
3. **Start without the pin (refines 6.2).** All routes are registered at
   start behind a guard that answers 503 until authorization is ready; the
   authorizer is a concurrency-safe delegate filled in by the background
   resolver. Guarded: project, pipeline, run, preview, secret, storage,
   component-admin, app, both query surfaces and the internal routes.
   `/auth/me` and `/api/v1/query/token` answer 503 too. Background loops that
   touch tuples (preview sweeper) start only after authorization is ready.
4. **One resolve-and-validate helper** is used by serve, the reaper and
   every admin command that touches OpenFGA; `admin migrate` stays
   independent. `register.sh` waits, bounded, for authorization. Correction
   to 6.1: OpenFGA `Read` and `ReadChanges` take no model id; only Check,
   BatchCheck, ListObjects and Write are pinned. Validation covers the
   warehouse relations as well.
5. **Not in scope:** a run row with no PipelineRun is skipped by the reaper
   forever (`k8s/reap_run_tuples.go:127-131`). Exists today; ledger.
6. **Resolve the warehouse once** per operation and carry name and id
   through (`storage/compact_table.go:95-105,205-211`,
   `runbackend/k8s.go:240-251`).
7. **Task order (replaces section 10's list):** upstream-model test fixture
   first; model-independent work next; then one cutover of roles, grants,
   charts and e2e. See the plan.
8. **Tests and versions:** authz integration tests join PR CI. Also update
   `components/queryengine/integration_test.go:284-285`,
   `components/queryengine/cmd/datuplet-query/integration_test.go:246-247`,
   `tests/e2e/values-app.yaml:2`, `tests/e2e/framework/users.go:50`.

Nits folded in: delete `datuplet-app.fgaModelComponents`
(`charts/datuplet-app/templates/_helpers.tpl:18-33`) and the obsolete
selectors in `charts/datuplet-infra/templates/networkpolicy/openfga-ingress.yaml:40-55`;
duplicate-error matching also goes at `authz/reconciler.go:61-65,162-168`
and `cmd/pipeline-api/admin_lakekeeper.go:573,685`.

Ledger (pre-existing, not fixed here): finding 5 above; `register.sh`
job-mode pods carry no label matching the OpenFGA ingress policy.
