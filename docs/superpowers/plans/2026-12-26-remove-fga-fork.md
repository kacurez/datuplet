# Remove the FGA model fork, Lakekeeper v0.15.3 — implementation plan

Spec: [../specs/2026-12-26-remove-fga-fork-design.md](../specs/2026-12-26-remove-fga-fork-design.md).
Section 13 of the spec overrides earlier sections where they differ.

Rules for every task:

- One subagent per task, one commit per task, on the feature branch.
- No migration or compatibility code: there is no install to migrate.
- `go build ./... && go vet ./... && go test ./...` green before the commit;
  `make tidy` if a `go.mod` changes; never a bare `go mod tidy`.
- Codex reviews each task (brief, report, diff). Critical or Important
  findings stop for the maintainer.
- Minimal diffs. No comments that restate code.

| # | Task | Model | Depends on the new model |
|---|---|---|---|
| 1 | Upstream-model fixture for authz integration tests; add them to PR CI | sonnet | no |
| 2 | Idempotent tuple writes and deletes | sonnet | no |
| 3 | Warehouse id: resolvers, resolve once, `previews.warehouse_id` | sonnet | no |
| 4 | Shared model resolution, validation, start without the pin | opus | no |
| 5 | Cleanup routine: sweep, two-phase, reaper | opus | no |
| 6 | Cutover, Go: roles, member union, grants | opus | yes |
| 7 | Cutover, charts, scripts, CI: delete the fork, Lakekeeper v0.15.3 | sonnet | yes |
| 8 | Cutover, e2e framework and scenarios | sonnet | yes |
| 9 | Docs | sonnet | — |

## Task 1 — upstream-model fixture

- New integration helper in `pkg/pipelineapi/authz` (build tag
  `integration`): Postgres + OpenFGA v1.22.1 + `quay.io/lakekeeper/catalog:v0.15.3 migrate`
  (testcontainers), returning OpenFGA URL, store id and the model id from the
  `collaboration-4.15` pin. Follow `pkg/icebergjob/lakekeeper_fixture_test.go`.
- One test proving the fixture: the pin resolves and the model has the
  relations of spec 4.1.
- Existing fork tests stay untouched and green in this task.
- `.github/workflows/pr.yml`: add `./pkg/pipelineapi/authz/...` to the
  integration step.

## Task 2 — idempotent tuple writes

Spec 5.2 and review nit 10.

- `WriteTuples` / `DeleteTuples` use the SDK conflict options.
- Delete every error-text match for duplicate or missing tuples
  (`authz/openfga.go`, `authz/reconciler.go`, `k8s/reap_run_tuples.go`,
  `cmd/pipeline-api/admin_lakekeeper.go` raw calls use `on_duplicate`).
- `authztest/fake.go` matches: duplicates and missing deletes succeed.
- Trigger keeps the `run_tuples` row when the write fails or times out.
- Integration test on the task 1 fixture: every half-written two-tuple state.

## Task 3 — warehouse id

Spec 5.1, review 2 and 6.

- Resolvers return name and id (`storage/warehouse_resolver.go`,
  `lakekeeper/manager.go`).
- Each operation resolves once and passes the pair on (compaction, trigger).
- Migration: `previews.warehouse_id`; written at preview create.
- No grant changes in this task.

## Task 4 — model resolution and start-up

Spec 6.1, 6.2, review 3 and 4.

- One helper: resolve store (paginated, status-checked), resolve the pin,
  read the model, validate a required-relations list. The list is a package
  variable; in this task it holds the relations used today.
- Used by serve, `reap-once`, and the admin commands that touch OpenFGA.
  Supported raw calls pass the model id.
- Serve: delegate authorizer, background resolve with backoff, all routes
  registered behind a 503 guard, tuple-touching loops start after ready,
  status field and log line. Readiness does not wait.
- Tests: no pin, pin later, missing relation, routes 503 then 200 without
  restart.

## Task 5 — cleanup routine

Spec 5.3, review 1.

- `SweepSubject` in `authz`: types from the model, paginated higher-
  consistency reads, batched deletes, loop to an empty read, cap 5.
- One routine (delete recorded grants, sweep) used by cancel, the reaper and
  previews. Two-phase: mark swept, final sweep after pods are gone plus
  grace, then drop the row.
- Reaper: skip tuple work and keep rows when OpenFGA is unavailable; tuple
  reconciliation runs even if Kubernetes GC fails. CronJob not suspended by
  default.
- Remove `CompleteRun` if it stays without a caller.
- Tests incl. a tuple that appears after an empty read.

## Task 6 — cutover, Go

Spec 4, review 8.

- Relation constants: editor → `data_admin`, viewer → `select`; member check
  = batch check union; member list = three `ListObjects`.
- Run and preview execution: `create` + `write`, or `select`, on the
  warehouse. Preview sweeper: `modify` on the warehouse (verify on the
  fixture with Lakekeeper serving; else `data_admin` on the project). Apps:
  `select` on the project.
- Required-relations list updated to spec 4.1.
- Delete `authz/model_test.go` and the fork cases in
  `openfga_integration_test.go`; port the access matrix to the task 1
  fixture. Fixture images to v0.15.3 (icebergjob, goplane, queryengine x2).
- All unit tests updated.

## Task 7 — cutover, charts, scripts, CI

Spec 6.3, 7, review nits.

- Delete: `charts/datuplet-app/files/fga/`, `templates/authz/`, helper
  `fgaModelComponents`, `openfgaCli` values, renovate rule,
  `fga-version-check.yml`, CODEOWNERS line, `fga_sync_warn`, cross-chart
  check, Lakekeeper chart `wait-for-fga-pin` Job + RBAC, `wait-for-fga-store`,
  `DATUPLET_FGA_MODEL_VERSION`, `platform.fgaModelVersion`, obsolete network
  policy selectors.
- `fgaModel.version: "4.15"`; Lakekeeper image `v0.15.3`, subchart 0.16.0;
  regenerate goldens (`make chart-render-check`).
- `register.sh`: bounded wait for authorization.
- `helm lint` + `helm template` for all four charts; `make lint`.

## Task 8 — e2e

- `tests/e2e/framework`: new relation names, version "4.15", pin written by
  Lakekeeper. `values-app.yaml`.
- New scenarios: cancelled run is refused on a table it created; finished
  run holds no tuples after a reaper cycle; a run cannot read a second
  warehouse.
- Must compile and SKIP cleanly without `E2E_K8S`. The suite itself needs a
  cluster: run by the maintainer on OrbStack before merge (High tier).

## Task 9 — docs

Spec section 9. Delete `docs/fga-model-upgrades.md`.

## Final gate

`make lint`, full unit and integration run, Codex whole-branch review, then
a draft PR. `make e2e-k8s` and the GCS check are the maintainer's.
