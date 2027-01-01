# One chart, Postgres and object store as prerequisites — design

Status: draft for maintainer review, 2027-01-01. No code is changed by this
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
| pipeline-api, observer, migrate Job | `postgres.pipelineApi.existingSecret` | `datuplet-pg-pipeline-api` |
| OpenFGA subchart | `openfga.datastore.uriSecret` | `datuplet-pg-openfga` |
| Lakekeeper subchart | `postgres.lakekeeper.existingSecret` | `datuplet-pg-lakekeeper` |

An external OpenFGA or Lakekeeper needs no Secret here; it has its own
database.

Removed with this: the `Cluster`, the three connection Secrets built from it,
the init-SQL Secret, the OpenFGA DSN Job, the Postgres NetworkPolicy, and the
CNPG check in the pre-install Job. That Job goes away entirely: a missing
Secret already fails the migrate Job with a clear Kubernetes event.

### 5.2 Object store

Nothing in the main chart refers to an object store today except the
query-worker NetworkPolicy, which names MinIO's pod label. That rule becomes
a value (`queryWorker.egress.objectStore`), empty by default, set by the dev
bundle's values file.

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
    url: ""                # http(s)://host:port
    apiKeySecret: ""       # Secret with key "keys"
    storeName: datuplet
  lakekeeper:
    url: ""                # .../catalog
```

Rules the templates enforce with `fail`:

- `openfga.enabled=false` needs `external.openfga.url` and `apiKeySecret`.
- `lakekeeper.enabled=false` needs `external.lakekeeper.url`, and also
  `openfga.enabled=false`: Datuplet writes grants into the store Lakekeeper
  reads, and an external Lakekeeper does not use the bundled OpenFGA.
- Bundled Lakekeeper with external OpenFGA is allowed; Lakekeeper is pointed
  at the external URL and key.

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
| keygen hook | nothing | pre-install hook |
| pipeline-api migrate hook | Postgres Secret | pre-install hook, fails if the Secret is missing |
| OpenFGA | its Postgres | migration runs as an init container |
| pipeline-api | Postgres, signing key; OpenFGA and the model later | starts without the model, answers 503 on authorized routes until it resolves it |
| Lakekeeper migration Job | its Postgres, OpenFGA | a plain Job, retried by Kubernetes |
| Lakekeeper | migration done, pipeline-api OIDC | upstream `check-db` init container; our `wait-for-pipeline-api` init container |

There is no cycle: pipeline-api does not wait for Lakekeeper, and Lakekeeper
waits for pipeline-api. pipeline-api's readiness probe is `/healthz`, which
answers 200 unconditionally (`pkg/pipelineapi/http/server.go`), so its Service
routes before the authorization model exists.

One thing is not verified and makes the prototype (section 10, task 1) the
first piece of work: that `helm install --wait` converges inside the default
timeout on kind, with the Lakekeeper migration Job retrying against an
OpenFGA that is still starting.

The fork-removal work measured that `lakekeeper migrate` succeeds with the
token issuer down (its fact V1), which is what lets the migration Job run
before pipeline-api is up.

## 8. Secrets the chart generates

The keygen Job moves into the `datuplet` chart as a pre-install hook, reduced
to what Datuplet owns:

| Secret | Generated when | Override |
|---|---|---|
| `signing-key` | absent | `pipelineApi.signingKey.existingSecret` (exists today) |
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

## 10. Work, in order

Each task is one subagent task with a Codex review, on one branch and one
draft PR, per the repo's plan workflow. Tier: High (charts, release).

1. **Prototype the single release.** New `charts/datuplet` from
   `datuplet-app` with the two subcharts, bundled mode only, Postgres and
   MinIO still from the old infra chart. Prove section 7 on kind through the
   CI e2e job. Stop and report if it does not converge.
2. **Postgres as a prerequisite.** The `uri` Secrets, removal of the CNPG
   pieces and the pre-install check, keygen reduced and moved.
3. **Dev bundle.** `charts/datuplet-dev`; object-store egress value.
4. **External mode.** The `external.*` values, the `fail` rules, template
   tests for each allowed and refused combination.
5. **Scripts and Makefile.** `install.sh`, `upgrade.sh`, `register.sh`
   defaults, `deploy-local*`, `undeploy-local`, `e2e-k8s*`, `k8s-reload-crds`,
   `chart-render-check` and its golden files, `bump-version`.
6. **CI and release.** `pr.yml` chart loop, `e2e.yml`, `verify-versions.sh`,
   the tag check and chart-releaser step in `release.yml`.
7. **Remove the four old charts** and the CNPG CRD file.
8. **Docs.** `install.md`, both quickstarts, `architecture.md`,
   `warehouse-setup.md`, `postgres-migrations.md`, `dependency-upgrades.md`,
   `known-limitations.md`, `troubleshooting.md`, `README.md`, `CLAUDE.md`,
   CHANGELOG.

## 11. Verification

- `helm lint` and `helm template` for `datuplet` in four modes: all bundled,
  external OpenFGA, both external, and each refused combination failing with
  its message.
- Golden renders for the Lakekeeper subchart with Workload Identity on and
  off, as today.
- CI e2e on kind with the dev bundle: the full suite, unchanged scenarios.
- `make e2e-k8s` on OrbStack by the maintainer.
- Not testable in CI and stated as such in the docs: both-external mode
  against a Lakekeeper and OpenFGA that Datuplet did not install. Task 4 adds
  one e2e variant only if it fits the job's time budget: the dev bundle's
  cluster with OpenFGA installed from its upstream chart as a separate
  release.

## 12. Open points

1. **Publish the dev bundle or keep it in the repo only?** Proposed:
   publish, clearly marked.
2. **Namespaces.** Subchart Service names stay fixed (`openfga`,
   `lakekeeper`), so one install per namespace, as today. Not proposed to
   change.
3. **GKE quickstart.** It uses Workload Identity for Lakekeeper and today's
   CNPG Postgres. It will need a Postgres step (Cloud SQL or the dev bundle);
   which one the quickstart shows is a docs decision for task 8.

## 13. Risks

| Risk | Mitigation |
|---|---|
| Single release does not converge (section 7) | Task 1 is the prototype; nothing else starts before it passes |
| Upstream subchart values cannot express what the parent needs (namespace in URLs) | Keep today's parent-rendered config Secret, which already solves it for Lakekeeper |
| A user's Postgres needs TLS settings a URL cannot carry (client certificates) | Out of scope; documented as a limitation |
| Quickstart gets longer for a first-time user | `install.sh --with-dev-deps` keeps it one command |
