# Plan: one chart, Postgres and object store as prerequisites

Design: [2027-01-01-single-chart-prerequisites-design.md](../specs/2027-01-01-single-chart-prerequisites-design.md).
Status: written 2027-01-01. Execution starts only on the maintainer's go.

## Rules

- One subagent per task, with the model in the table. Codex reviews each
  task; Important findings go to the maintainer before any fix; fixes get a
  narrow Codex re-review of the fix commits.
- One branch, one draft pull request. Tier: High (charts, release).
- **CI is green after every task.** A task that changes what e2e installs
  also changes how e2e installs it. The old charts are deleted last.
- No migration or compatibility code: fresh install only. Removed values are
  removed, not aliased.
- Every task that touches a chart ends with `helm dependency build`,
  `helm lint` and `helm template` for each chart it touched, the
  `tests/charttmpl` tests, and `make lint`.
- This session has no Kubernetes cluster. Convergence and e2e are proven by
  the CI e2e job on kind; a task whose exit depends on it is not done until
  that job is green on its commit.
- Third-party chart versions and images stay as pinned today. No upgrades
  ride along.
- `CLAUDE.md` statements that a task makes untrue are corrected in that
  task, not saved for the docs task.

## Tasks

| # | Task | Model |
|---|---|---|
| 1 | **Prototype the single release.** Create `charts/datuplet` by moving `charts/datuplet-app` (chart name, helper prefix, CRDs, component-schema files) and adding OpenFGA 0.3.19 and Lakekeeper 0.16.0 as subcharts, each behind `enabled` (default true), with a committed `Chart.lock`. Move in from `datuplet-lakekeeper`: the config Secret, ServiceAccount, Workload Identity values, the `wait-for-pipeline-api` init container, `helmWait: true`. Move in from `datuplet-infra`: the OpenFGA values and its ingress NetworkPolicy. `datuplet-infra` keeps Postgres, MinIO, keygen and the OpenFGA DSN Job, with its own OpenFGA subchart switched off. Switch the e2e deploy path (`Makefile` `e2e-k8s-deploy`, `e2e.yml`, `tests/e2e/framework`) and `install.sh` to operators, infra, `datuplet`. Update every path that named `charts/datuplet-app` so CI stays green (`sync-component-schemas`, `pr.yml`, `verify-versions.sh`, `bump-version`, Go tests, `chart-render-check` goldens moved to the new chart). Delete `charts/datuplet-app` and `charts/datuplet-lakekeeper`. | opus |
| 2 | **Postgres as a prerequisite, and the dev bundle.** `charts/datuplet-dev`: one Postgres StatefulSet (three databases and roles at first start, fixed dev passwords), the three `uri` Secrets under the default names, MinIO as configured today, `values-for-datuplet.yaml`. In `charts/datuplet`: `DATABASE_URL` from `postgres.pipelineApi.existingSecret` for pipeline-api, observer, reaper and the migrate Job; `openfga.datastore.uriSecret`; globals for Lakekeeper's Postgres Secret and the OpenFGA key Secret, referenced from the subchart's `extraEnv`; keygen moved in and reduced (signing key, app-worker Secret, OpenFGA key when bundled), hook RBAC at weight -10 without CNPG rules, keygen and the prerequisite check at 0, migrate at 5; `pipelineApi.signingKey.existingSecret` made effective; NetworkPolicy values of design 5.3. Switch e2e, `install.sh` (`--with-dev-deps`) and `deploy-local*` to `datuplet-dev` then `datuplet`. Delete `charts/datuplet-infra` and `charts/datuplet-operators` with the CNPG CRD file. | opus |
| 3 | **External mode.** `external.openfga.{httpUrl,grpcUrl,storeName}`, `external.lakekeeper.url` (replacing `warehouse.lakekeeperUrl`), the `fail` rules of design 6.1, one store name everywhere, conditional rendering of the Lakekeeper config Secret, ServiceAccount, OpenFGA ingress policy and OpenFGA key generation. Template tests in `tests/charttmpl` for: all bundled, external OpenFGA with bundled Lakekeeper, both external, and each refused combination with its message. | opus |
| 4 | **Registration.** `register.sh` exec and Job modes read the OpenFGA and Lakekeeper endpoints, the database Secret reference and the signing and OpenFGA key Secret names from the pipeline-api Deployment; `/catalog` stripped for management calls; Job pods labelled for the bundled OpenFGA ingress policy; MinIO defaults still resolve against the dev bundle. Shell-level test with `--dry-run` for both modes and for external mode. | sonnet |
| 5 | **Scripts, Makefile, release.** `install.sh` and `upgrade.sh` final shape (no phases, no CNPG repo, StorageClass check only with dev deps, `--wait --wait-for-jobs`); `undeploy-local`, `k8s-reload-crds`, `k8s-smoke`; `release.yml` tag check and chart-releaser over the two charts; `release-verify.yml` on the new chart with dev deps; `cli-prerelease-smoke.yml` if it installs charts; `.github/CODEOWNERS`. | sonnet |
| 6 | **Docs.** `install.md` (prerequisites, the SQL for three databases, role rights and `pgcrypto`, external mode and what an external Lakekeeper needs), both quickstarts, `architecture.md`, `warehouse-setup.md`, `postgres-migrations.md`, `dependency-upgrades.md`, `known-limitations.md`, `troubleshooting.md`, `ad-hoc-query.md`, `components.md`, `pipeline-api.md`, `user-apps.md`, `README.md`, `CLAUDE.md` (chart count, key directories, conventions naming infra Secrets and CNPG), CHANGELOG. | sonnet |
| 7 | **Object store: RustFS, and the fixes it needs** (added 2027-01-01 on the maintainer's decision; basis: [object store spike](../specs/2027-01-01-object-store-spike.md)). (a) The missing-file check treats a 403 on a missing object under scoped credentials like a 404, so a commit whose file is lost is blocked instead of retried; with a test that reproduces the 403. (b) Integration fixtures (`goplane`, `icebergjob`, `preview`, `queryengine`) move from `pgsty/silo` to a pinned RustFS image, with `RUSTFS_REGION=local-01` and whatever bucket creation it needs. (c) `charts/datuplet-dev` runs RustFS instead of the MinIO subchart: its own Deployment or the upstream chart, a bucket-creation Job, Service and Secret names that `register.sh` and `tests/e2e` resolve, egress values updated. (d) Docs and CHANGELOG. Done last so tasks 1 to 6 are not re-tested on a new store. | opus |

The design listed eight work items; they are regrouped here so that each
task leaves CI green: the old charts go in tasks 1 and 2 with the paths that
named them, rather than in a separate removal task.

## Exit per task

| # | Done when |
|---|---|
| 1 | `helm template` of `datuplet` renders pipeline-api, OpenFGA and Lakekeeper in one release; golden renders (Workload Identity on and off) match after an intentional, reviewed regeneration; CI e2e green, with the Lakekeeper migration Job completed and `GET /healthz/authz` reporting the model resolved before the suite starts. **If the release does not converge, stop and report; no later task starts.** |
| 2 | No file in the repository refers to CNPG, `cluster.postgresql.cnpg.io` or the old infra Secret names outside `docs/superpowers` and CHANGELOG; a render with a missing prerequisite Secret is caught by the pre-install check with a message naming the Secret; CI e2e green on `datuplet-dev` + `datuplet`. |
| 3 | Every combination in the task's list renders or fails as specified; bundled-mode golden renders unchanged from task 2. |
| 4 | Both modes pass their dry-run tests; CI e2e (which registers) green. |
| 5 | `install.sh --dry-run` prints two helm installs and the registration; `verify-versions.sh` and `make lint` green; `release-verify.yml` passes on a prerelease tag cut by the maintainer, or is reported as not run. |
| 6 | `grep` for the four old chart names finds nothing outside `docs/superpowers` and CHANGELOG. |
| 7 | The integration packages CI runs pass on RustFS with no test skipped or weakened; CI e2e green on the RustFS dev bundle; no reference to `pgsty/silo` or the MinIO subchart remains outside `docs/superpowers` and CHANGELOG. **If a failure cannot be fixed on Datuplet's side, stop and report; the fallback is the current image at its latest release.** |

## Final gate

Whole-branch Codex review, `make lint`, `go test ./...`, the integration
tags CI runs, CI e2e green on the head commit. The maintainer runs
`make e2e-k8s` on OrbStack. Not verified by anything in this plan and stated
in the PR: both-external mode against a Lakekeeper and OpenFGA that Datuplet
did not install.

## Not in this plan

- Replacing `register.sh` with an init Job.
- Any change to what the GKE quickstart uses for Postgres beyond making it
  work; the choice is design open point 3.
