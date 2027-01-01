# One chart, Postgres and object store as prerequisites — design

Status: draft for maintainer review, 2027-01-01; revised the same day after
a Codex review (12 findings, all folded in). No code is changed by this
document. Implementation starts only on the maintainer's go.

Sources: [architecture review](2026-12-26-architecture-product-review.md)
(section 5.3, work items 8 and 10, decision D4),
[fork removal design](2026-12-26-remove-fga-fork-design.md), and a read of the
charts, scripts and workflows on `main` at `7f4b12c`.

Decision taken (maintainer, 2027-01-01): Lakekeeper and OpenFGA stay bundled
by default, and each can be switched off and replaced by an external one.

## 1. Intent

Datuplet ships one Helm chart, `datuplet`. It holds Datuplet's own workloads
and, as optional subcharts, Lakekeeper and OpenFGA. Postgres and the object
store are things the user brings. A default install is: have Postgres and a
bucket, then one `helm install`.

## 2. Today

Four charts in five phases, driven by `scripts/install.sh`:

| Chart | Datuplet's own content | Third-party charts |
|---|---|---|
| `datuplet-operators` | none | CloudNativePG 0.29.0, and a 1.2 MB copy of its CRDs |
| `datuplet-infra` | keygen Job, Postgres `Cluster`, init SQL, a Job that builds OpenFGA's DSN, two NetworkPolicies | OpenFGA 0.3.19, MinIO 5.4.0 |
| `datuplet-app` | every Datuplet workload, three CRDs | none |
| `datuplet-lakekeeper` | a config Secret, a ServiceAccount | Lakekeeper 0.16.0 (image v0.15.3) |

What makes this heavier than it needs to be:

1. Two charts exist only to wrap other charts, and a third mostly does.
2. The app chart cannot run without the bundle. The OpenFGA URL, the Postgres
   Secret names and `sslmode=disable` are fixed in templates, and a
   pre-install Job fails unless a CNPG `Cluster` named `pg` is healthy.
3. The keygen Job generates both Datuplet's secrets (signing key, app-worker
   tokens) and the bundle's (Postgres passwords, init SQL, OpenFGA key).
4. The release publishes a Postgres operator and an object store, the second
   from a third-party fork image (`pgsty/silo`), at Datuplet's version.
5. The phases exist because of ordering between charts: operator before
   `Cluster`, Postgres before everything, pipeline-api before Lakekeeper.

## 3. Goals, non-goals

**Goals**

1. One published chart for Datuplet, installed in one Helm release.
2. Postgres and the object store are prerequisites, described by values and
   Secrets, with TLS to Postgres possible.
3. Lakekeeper and OpenFGA are subcharts, on by default. Either can be off,
   with Datuplet pointed at an external one.
4. No CNPG operator, CRDs or `Cluster` in anything Datuplet releases.
5. A dev bundle gives kind, OrbStack and CI a Postgres and an object store
   with one command, so the local loop stays as short as today.
6. `make e2e-k8s` and the CI e2e job pass on the new layout.

**Non-goals**

- Replacing `register.sh` with an `admin init` Job (review item 9). It stays
  as the second step after `helm install`; only the parts that name removed
  charts change.
- Migrating an existing four-chart install. There is no production install;
  this is fresh-install only.
- A supported version range for external Lakekeeper and OpenFGA. The chart
  names the one pair it is tested with (section 6.3).
- High availability or backups for Postgres. Those now belong to whoever runs
  the Postgres.

## 4. Target layout

```
charts/
  datuplet/            published   Datuplet workloads + CRDs
    charts/openfga     subchart    openfga.enabled (default true)
    charts/lakekeeper  subchart    lakekeeper.enabled (default true)
  datuplet-dev/        published, marked dev only
                                   one Postgres, one MinIO, the Secrets the
                                   main chart expects
```

`datuplet-operators`, `datuplet-infra`, `datuplet-app` and
`datuplet-lakekeeper` are removed. `datuplet-app` becomes `datuplet`; its
helper prefix is renamed with it.

Install becomes:

```bash
# dev only: a Postgres and a bucket
helm install datuplet-dev charts/datuplet-dev -n datuplet --create-namespace --wait
# everyone
helm install datuplet charts/datuplet -n datuplet --wait
scripts/register.sh --namespace datuplet ...
```

`scripts/install.sh` keeps its preflight and wraps these steps; `--with-dev-deps`
adds the first one. `scripts/upgrade.sh` loses its phases: it applies the
three CRDs, then upgrades the one release.

## 5. Prerequisites

### 5.1 Postgres

Three databases, each with its own role: one for pipeline-api, one for
OpenFGA, one for Lakekeeper. `docs/install.md` gets the SQL to create them
(today's init SQL, without the CNPG parts).

Each consumer reads one Secret with a single key `uri`, a full connection
URL. TLS is then the user's choice in the URL (`sslmode=verify-full` and so
on); nothing in the chart assembles a URL or sets `sslmode`.

| Consumer | Value | Default Secret name |
|---|---|---|
| pipeline-api, observer, reaper, migrate Job | `postgres.pipelineApi.existingSecret` | `datuplet-pg-pipeline-api` |
| OpenFGA subchart | `openfga.datastore.uriSecret` | `datuplet-pg-openfga` |
| Lakekeeper subchart | `global.datuplet.postgres.lakekeeperSecret` | `datuplet-pg-lakekeeper` |

The four Datuplet consumers take `DATABASE_URL` straight from the Secret; the
binaries already read it (`pkg/pipelineapi/config.go`,
`cmd/pipeline-api/admin_migrate.go`). OpenFGA's pinned chart already reads a
`uri` key. Lakekeeper's pinned chart evaluates `catalog.extraEnv` in the
subchart's scope, where the parent's values are invisible, so the two names
it needs (its Postgres Secret and the OpenFGA key Secret) are Helm globals,
referenced from `secretKeyRef`s in the subchart's values. The rendered
result must be right in all four Lakekeeper containers that take these
variables (catalog and migration, each with its init container); the golden
renders cover that.

The install docs also state what pipeline-api's role needs: rights to run
its migrations, and the `pgcrypto` extension available
(`pkg/pipelineapi/db/migrations/001_init.sql`).

An external OpenFGA or Lakekeeper needs no Secret here; it has its own
database.

Removed with this: the `Cluster`, the three connection Secrets built from it,
the init-SQL Secret, the OpenFGA DSN Job, the Postgres NetworkPolicy, and the
CNPG check in the pre-install Job. The Job itself stays, reduced to one
check: each prerequisite Secret the enabled parts need exists and has a
`uri` key. Without it a missing Secret leaves the migrate Job's container
uncreated until Helm times out, with no message.

### 5.2 Object store

The main chart refers to an object store in one place, the query-worker
NetworkPolicy, which names MinIO's pod label.

### 5.3 NetworkPolicies

Three policies in the app chart name pods that will no longer be there, and
would block a supported install:

| Policy | Today | Becomes |
|---|---|---|
| observer egress | pods labelled `cnpg.io/cluster: pg`, port 5432 | `networkPolicy.postgresEgress`: a list of standard egress peers and ports |
| query-worker egress | local Lakekeeper and MinIO pod selectors | bundled Lakekeeper selector only when `lakekeeper.enabled`; `networkPolicy.catalogEgress` and `networkPolicy.objectStoreEgress` otherwise |
| OpenFGA ingress (infra chart) | pipeline-api, Lakekeeper, its migration Job, registration Jobs | moves into `datuplet`, rendered only when `openfga.enabled`, same peers |

The existing `extraEgress` values are kept. The Postgres ingress policy goes
with the `Cluster`. Two Helm releases cannot read each other's values, so the
dev bundle ships a values file for the main chart
(`charts/datuplet-dev/values-for-datuplet.yaml`) carrying the egress rules
for its Postgres and MinIO; `install.sh --with-dev-deps` passes it.

The bucket and its credentials are given to `register.sh`, as now. Its
defaults that read a Secret named `minio` keep working with the dev bundle.

## 6. Bundled and external

### 6.1 Values

```yaml
openfga:
  enabled: true            # false: use external.openfga
lakekeeper:
  enabled: true            # false: use external.lakekeeper
external:
  openfga:
    httpUrl: ""            # pipeline-api and the reaper use HTTP (8080 when bundled)
    grpcUrl: ""            # bundled Lakekeeper uses gRPC (8081 when bundled)
  lakekeeper:
    url: ""                # .../catalog
global:
  datuplet:
    openfga:
      apiKeySecret: openfga-api-key   # key "keys"; a global so Lakekeeper sees it
```

The store name is `platform.openfgaStoreName`.

Rules the templates enforce with `fail`:

- `openfga.enabled=false` needs `external.openfga.httpUrl`, and `grpcUrl`
  too while Lakekeeper is bundled. The key Secret is then the user's.
- `lakekeeper.enabled=false` needs `external.lakekeeper.url`, and also
  `openfga.enabled=false`: Datuplet writes grants into the store Lakekeeper
  reads, and an external Lakekeeper does not use the bundled OpenFGA.
- Bundled Lakekeeper with external OpenFGA is allowed; Lakekeeper is pointed
  at the external gRPC URL and key. It also needs
  `lakekeeper.catalog.dbMigrations.extraInitContainers: []`, because the
  subchart renders that list without templating.

One store name is used everywhere: pipeline-api, the reaper and the
Lakekeeper config Secret all take it from the same value. The Lakekeeper
config Secret and ServiceAccount render only when `lakekeeper.enabled`.

The existing `warehouse.lakekeeperUrl` override is replaced by
`external.lakekeeper.url`.

### 6.2 What an external Lakekeeper must be configured with

Documented in `docs/install.md`, checked by nothing at install time:

- authorization backend OpenFGA, on the store Datuplet is given;
- OpenID provider: pipeline-api's public URL; additional issuer
  `datuplet-api`; audience `datuplet-catalog`;
- it must be able to reach pipeline-api, and it must start after pipeline-api
  serves OIDC discovery, because it exits when the issuer does not answer.

That last point is the one thing the bundle does for the user and an external
install has to do in a runbook.

### 6.3 Versions

The chart pins OpenFGA chart 0.3.19 and Lakekeeper chart 0.16.0 with image
v0.15.3, as today. `fgaModel.version` keeps naming the model the release is
tested with. With an external pair, `GET /healthz/authz` is where a model
Datuplet cannot use shows up; pipeline-api does not crash on it.

## 7. Start order inside one release

Helm applies everything in a release at once, so ordering has to come from
the workloads. This is what each one needs and how it waits:

| Workload | Needs | How it waits today |
|---|---|---|
| hook RBAC (ServiceAccount, Role, binding) | nothing | pre-install and pre-upgrade hook, weight -10 |
| prerequisite check, keygen | hook RBAC | hooks at weight 0 |
| pipeline-api migrate | Postgres Secret | hook at weight 5 |
| OpenFGA | its Postgres | migration runs as an init container |
| pipeline-api | Postgres, signing key; OpenFGA and the model later | starts without the model, answers 503 on authorized routes until it resolves it |
| Lakekeeper migration Job | its Postgres, OpenFGA | a plain Job, retried by Kubernetes |
| Lakekeeper | migration done, pipeline-api OIDC | upstream `check-db` init container; our `wait-for-pipeline-api` init container |

There is no cycle: pipeline-api does not wait for Lakekeeper, and Lakekeeper
waits for pipeline-api. pipeline-api's readiness probe is `/healthz`, which
answers 200 unconditionally (`pkg/pipelineapi/http/server.go`), so its Service
routes before the authorization model exists.

The hook weights are today's, kept. The keygen Role loses its CNPG rules.
Generated keys exist before any ordinary workload because hooks finish first.

Two settings are kept because `--wait` alone does not cover Jobs:
`lakekeeper.helmWait=true`, which stops the upstream chart from deadlocking
after install, and `--wait --wait-for-jobs` on every install and upgrade, as
`install.sh` does today.

One thing is not verified and makes the prototype (section 10, task 1) the
first piece of work: that the release converges inside the default timeout on
kind, with the Lakekeeper migration Job retrying against an OpenFGA that is
still starting. The prototype's pass condition is the migration Job
completed and `GET /healthz/authz` reporting the model resolved, not only
pods Ready.

The fork-removal work measured that `lakekeeper migrate` succeeds with the
token issuer down (its fact V1), which is what lets the migration Job run
before pipeline-api is up.

## 8. Secrets the chart generates

The keygen Job moves into the `datuplet` chart as a pre-install hook, reduced
to what Datuplet owns:

| Secret | Generated when | Override |
|---|---|---|
| `signing-key` | absent | `pipelineApi.signingKey.existingSecret`. The value exists today but nothing honours it: the Job and the helper both hard-code `signing-key`. This work makes it effective, with a template test. |
| `datuplet-app-worker` | absent | none |
| `openfga-api-key` | absent, and only with `openfga.enabled=true` | with external OpenFGA the user supplies it |

It keeps its rule of never overwriting an existing Secret, so upgrades do not
rotate keys. Postgres passwords and init SQL leave it.

A hook Job is kept over Helm `lookup` with generated values, because `lookup`
returns nothing under `helm template` and GitOps tools, which would rotate
the signing key on every sync.

## 9. Dev bundle

`charts/datuplet-dev`: a single-replica Postgres StatefulSet on the upstream
image with the three databases and roles created at first start, fixed dev
passwords, the three `uri` Secrets under the default names, and MinIO with
the `datuplet` bucket. Marked "development only" in its description, README
and NOTES.

It is published with the main chart so that the kind quickstart works from
the Helm repo without a checkout. The cost is that the release still carries
the MinIO fork image, now in a chart that says it is not for production. The
alternative is to keep it unpublished under `tests/` and have the quickstart
clone the repo; that is the maintainer's call (section 12).

## 9a. Registration

`register.sh` stays, but both of its modes break as written: it hard-codes
the in-cluster OpenFGA and Lakekeeper endpoints, and its Job mode rebuilds a
Postgres DSN from Secrets that will no longer exist and reads fixed signing
and OpenFGA Secret names. Both modes change to take endpoints and Secret
references from the pipeline-api Deployment (its environment and volumes),
stripping the `/catalog` suffix for Lakekeeper management calls as
`admin_lakekeeper.go` expects. Registration Jobs carry the label the bundled
OpenFGA ingress policy admits.

## 10. Work, in order

Each task is one subagent task with a Codex review, on one branch and one
draft PR, per the repo's plan workflow. Tier: High (charts, release).

1. **Prototype the single release.** New `charts/datuplet` from
   `datuplet-app` with the two subcharts, bundled mode only. Postgres and
   MinIO still come from the old infra chart, with its OpenFGA subchart and
   OpenFGA key generation switched off so that each resource has one owner;
   its DSN Job keeps producing OpenFGA's URI. The e2e deploy path
   (`Makefile` `e2e-k8s-deploy`, `e2e.yml`) is switched to this layout in the
   same task, so CI proves section 7. Stop and report if it does not
   converge.
2. **Postgres as a prerequisite, and the dev bundle.** One task, because CI
   needs a Postgres the moment the `Cluster` goes: the `uri` Secrets for all
   consumers including the reaper, the globals for Lakekeeper, the reduced
   pre-install check and keygen with their hook RBAC, the effective
   signing-key override, `charts/datuplet-dev` with its values file for the
   main chart, and the NetworkPolicy values of section 5.3. e2e keeps its
   MinIO credentials and Service names (`tests/e2e/framework/scenario.go`).
3. **External mode.** The `external.*` values, the `fail` rules, conditional
   rendering, template tests for each allowed and refused combination.
4. **Registration.** Section 9a, both modes.
5. **Scripts and Makefile.** `install.sh` (StorageClass check only with dev
   deps, no CNPG repo), `upgrade.sh`, `deploy-local*`, `undeploy-local`,
   `k8s-reload-crds`, `sync-component-schemas` target paths,
   `chart-render-check` and its golden files, `bump-version`.
6. **Tests and CI that name chart paths.** `pkg/pipeline/iospec/crd_test.go`,
   `pkg/pipeline/validate/policy_test.go`, `tests/charttmpl/*`, the chart
   loop and schema-drift step in `pr.yml`, `verify-versions.sh`; chart
   dependencies built before the chart-render Go tests on a clean checkout.
7. **Release.** The tag check and chart-releaser step in `release.yml`;
   `release-verify.yml`, which resolves the old chart name and installs
   without prerequisites, switched to the new chart with dev deps.
8. **Remove the four old charts** and the CNPG CRD file. Only after 5 to 7,
   so nothing still points at them.
9. **Docs.** `install.md`, both quickstarts, `architecture.md`,
   `warehouse-setup.md`, `postgres-migrations.md`, `dependency-upgrades.md`,
   `known-limitations.md`, `troubleshooting.md`, `ad-hoc-query.md`,
   `components.md`, `pipeline-api.md`, `user-apps.md`, `README.md`,
   `CLAUDE.md`, `.github/CODEOWNERS`, CHANGELOG.

CI stays green after every task: tasks 1 and 2 move the e2e path as they
change what it installs, and the old charts are deleted last.

## 11. Verification

- `helm lint` and `helm template` for `datuplet` in four modes: all bundled,
  external OpenFGA, both external, and each refused combination failing with
  its message.
- Golden renders for the Lakekeeper subchart with Workload Identity on and
  off, as today.
- CI e2e on kind with the dev bundle: the full suite, unchanged scenarios.
- `make e2e-k8s` on OrbStack by the maintainer.
- Not testable in CI and stated as such in the docs: both-external mode
  against a Lakekeeper and OpenFGA that Datuplet did not install. Task 3 adds
  one e2e variant only if it fits the job's time budget: the dev bundle's
  cluster with OpenFGA installed from its upstream chart as a separate
  release.

## 12. Open points

1. **Publish the dev bundle or keep it in the repo only?** Proposed:
   publish, clearly marked.
2. **Namespaces.** Subchart Service names stay fixed (`openfga`,
   `lakekeeper`), so one install per namespace, as today. Not proposed to
   change.
4. **Which object store the dev bundle runs.** It starts with today's pinned
   `pgsty/silo` image. Upstream MinIO's open-source server is no longer
   maintained, so a replacement is worth a separate spike. The requirement
   that decides it is STS `AssumeRole` with a session policy, which
   Lakekeeper's vended credentials use; candidates to test are RustFS,
   SeaweedFS and Ceph RGW (Garage has no STS as far as found). Because the
   store moves out of the main chart, swapping it later touches only the dev
   bundle and the test fixtures.
3. **GKE quickstart.** It uses Workload Identity for Lakekeeper and today's
   CNPG Postgres. It will need a Postgres step (Cloud SQL or the dev bundle);
   which one the quickstart shows is a docs decision for task 9.

## 13. Risks

| Risk | Mitigation |
|---|---|
| Single release does not converge (section 7) | Task 1 is the prototype; nothing else starts before it passes |
| Upstream subchart values cannot express what the parent needs (namespace in URLs) | Keep today's parent-rendered config Secret, which already solves it for Lakekeeper |
| A user's Postgres needs TLS settings a URL cannot carry (client certificates) | Out of scope; documented as a limitation |
| Quickstart gets longer for a first-time user | `install.sh --with-dev-deps` keeps it one command |
