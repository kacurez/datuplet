# Architecture and product review: a compact Datuplet

Date: 2026-12-26. Status: reviewed with the maintainer on 2026-12-26;
decisions D1 to D3 are recorded in section 7, D4 to D6 are open. No code was
changed.
Reviewed at `6b3ecda` (v0.21.0).
Follows: the 2026-10-28 simplification pass
(`docs/superpowers/plans/2026-10-28-simplify-remove-python-finnhub-stdout-and-trim-tests.md`)
and RFC 024 (`docs/superpowers/specs/2026-07-04-rfc-024-deployment-simplification-design.md`).

## 1. Summary

The core loop is sound and already compact in design: author a pipeline,
trigger a run, components read and write Iceberg tables through one Data
Gateway data plane, observe the run. Components hold no credentials, there is
one catalog of record, and there is one data-plane implementation. I would not
change any of that.

The weight sits around the core. Five findings drive the recommendations:

1. **One satellite feature is 14% of the Go code and nothing depends on it.**
   User apps is about 9.7k of 71k non-test Go lines, plus 14k test lines, 3.2k
   lines of JS, a 1.3 MB committed WASM binary and a two-replica Deployment.
   It has had no feature work since August.
2. **About 3,000 lines are unreachable in production or are user-facing
   settings that do nothing.** Examples: the storage directory walker,
   `bufferSize`, `rowGroupSize`, and the incremental-read settings (`since`,
   `sinceDays`), which are validated and then ignored.
3. **Run cleanup is off on a default install.** The reaper CronJob is
   hard-coded `suspend: true` and the in-process completion hook has no
   caller. Finished runs keep their FGA grant, token Secret and PipelineRun.
4. **The install is four charts in five phases, and the dependencies are not
   equally separable.** Postgres and the object store can become
   prerequisites cleanly. Lakekeeper cannot: it needs an exact version,
   Datuplet's OpenFGA store, and a start slot between two Datuplet steps.
5. **ETL basics are missing while satellites are finished.** There is no
   scheduling, no run-logs API, no run retry, and incremental reads are
   wired but inert.

Recommended direction, in order:

- Fix the defects in section 4.1 that affect correctness or security.
- Delete dead code and inert settings (no product decision needed for most).
- Remove user apps and the laptop query binary; keep query-worker, preview
  mode and table maintenance.
- Make Postgres and the object store prerequisites; keep Lakekeeper and
  OpenFGA bundled and pinned. That takes the install from four charts and
  five phases to two charts and three steps, with a single chart as a
  follow-up prototype.

Estimated effect of the removals: 13k to 15k non-test Go lines (roughly a
fifth),
about 17k test lines, one Deployment (two pods), one image, five database
tables, and two direct Go dependencies (`wazero`, `minio-go`).

The decisions that are yours are listed in section 7.

**After the maintainer's decisions (section 7):** user apps stays, so the
removal estimate drops to about 3.5k to 5k non-test Go lines, with no
workload, image or table removed. Incremental processing becomes a
cornerstone feature with its own design (section 5.6), and the Lakekeeper and
OpenFGA question was reopened as a decoupling spike (section 5.5). The spike
ran on 2026-12-26: the FGA model fork can be removed, and the choice of how
is open.

## 2. Method and limits

- Read-only review. Four parallel inventories (data gateway and SDK;
  pipeline-api and CLI; apps, query and UI; charts, release and operator),
  then spot checks of every claim that drives a recommendation.
- Run in this session: `go build ./...` (clean), `go vet ./...` (clean),
  `go test ./...` in the root module (48 packages pass), `deadcode` with and
  without `-test` (4 and 63 findings).
- Not run: any cluster, Helm render, e2e, integration-tagged tests, or the
  component modules' tests. Nothing below was reproduced at runtime.
- The clone is shallow, so git-history statements are lower bounds.
- There is no usage data. Every product verdict is my reading of cost and
  coupling, not of who uses what.

Evidence labels used in the tables: **read** means I read the cited lines
myself; **tool** means a tool run in this session shows it; **reported**
means an inventory reported it and I did not re-check.

## 3. What exists today

### 3.1 Size by feature

Non-test Go, comments included. Total is about 71k lines, with 86k lines of
tests.

| Feature | Go lines | Also carries |
|---|---|---|
| User apps (RFC 028) | ~9,700 | 14.1k test lines, 1.6k e2e, 3.2k JS, 886 KB vendored JS, 1.3 MB `engine.wasm`, 5 tables, Deployment x2, PDB, Secret |
| Ad-hoc query (worker, proxy, console, CLI, laptop binary) | ~4,500 | 8.3k test lines, Deployment x1, a large CGO image |
| Pipeline preview mode | ~3,100 | CLI and API only, no UI |
| Iceberg maintenance | ~2,400 | one component image |
| Everything else (core) | ~51,000 | |

### 3.2 What a default install runs

| Kind | Items |
|---|---|
| Datuplet workloads | pipeline-api x2, pipeline-operator x1, pipeline-observer x1, query-worker x1, app-worker x2, reaper CronJob (suspended) |
| Datuplet Jobs | keygen, openfga-dsn, wait-for-platform, migrate, authz-bootstrap, wait-for-fga-pin |
| Dependencies | CNPG operator, Postgres x1, OpenFGA, MinIO (a third-party fork image), Lakekeeper and its migration Job |
| Install | 4 charts, 5 phases, then `scripts/register.sh` (510 lines) |
| Release | 10 images x 2 architectures, 4 charts, CLI binaries |

### 3.3 Dependency chain between features

- User apps needs query-worker (the chart fails to render otherwise,
  `charts/datuplet-app/templates/app-worker/deployment.yaml:35-37`).
- Storage table preview and pipeline preview samples also use query-worker,
  and degrade when it is off.
- `sql-transform` shares no code with the query engine, only the DuckDB
  version pin.
- Nothing in the core loop depends on user apps.

## 4. Findings

### 4.1 Defects found on the way

These are independent of any product decision.

| # | Finding | Evidence | Check |
|---|---|---|---|
| 1 | **Run cleanup is off by default.** The reaper CronJob is `suspend: true` as a literal with no value to change it. `K8sBackend.CompleteRun`, the hook for normal completion, has no caller. Run grants are otherwise revoked only on cancel or by the reaper. A finished run therefore keeps its `editor` grant on the project, its `run_tuples` row, its PipelineRun and its token Secret, whose JWT stays valid for up to 24 h. | `charts/datuplet-app/templates/reaper/cronjob.yaml:41`; `pkg/pipelineapi/runbackend/k8s.go:409-442`; `cmd/pipeline-api/main.go:589` | read |
| 2 | **The gateway drops the input alias.** The operator writes `as` for an input table; the gateway's config struct has no such field and the YAML parse is not strict, so the logical name is always empty and `sql-transform` falls back to the table name. | `pkg/k8s/controllers/pipelinerun_jobs.go:612-642`; `pkg/datagateway/gatewayconfig.go:79-84,184-191`; `pkg/datagateway/server_v2.go:565` | read |
| 3 | **`OpenReader` does not check declared inputs.** `OpenWriter` rejects undeclared output buckets; the read side has no equivalent, so read access rests on the run identity's project-wide `editor` grant. | `pkg/datagateway/server_v2_reading.go:82-124`; `pkg/datagateway/server_v2_writing.go:113-136` | read |
| 4 | **Session cookie is never `Secure` under the chart.** `PIPELINE_API_COOKIE_SECURE` is read by code and set by no template or value. | `pkg/pipelineapi/config.go:81` | read |
| 5 | **`POST /api/v1/auth/login` has no rate limit.** Only the CLI token route has one, in memory per replica. Expired sessions are never swept. | `pkg/pipelineapi/http/server.go:51-53,129` | read (limit); reported (sweep) |
| 6 | **Postgres connections use `sslmode=disable`**, hard-coded in four templates. | `charts/datuplet-app/templates/{pipeline-api,pipeline-observer}/deployment.yaml`, `reaper/cronjob.yaml`, `bootstrap/pipeline-api-migrate-job.yaml` | read |
| 7 | **`sql-transform` holds each output whole in memory, twice.** It reads the staged Parquet file with `os.ReadFile` into one chunk, and the gateway buffers Parquet bodies whole. This contradicts the bounded-memory goal for outputs. | `components/sql-transform/io.go:347-376`; `pkg/datagateway/server_v2_http.go:62-80` | read (component); reported (gateway) |
| 8 | **Gateway metrics are registered and never served.** There is no metrics handler in the gateway. The partition tuning variables that `docs/troubleshooting.md:286-292` tells users to change are not injectable. | `pkg/datagateway/commit_metrics.go`; no `promhttp` under `pkg/datagateway` or `cmd/gateway` | tool (grep) |
| 9 | **Local and kind installs likely miss images.** `tests/local/values-local-app.yaml` overrides the query-worker image and not the app-worker one, which is on by default; the README `kind load` list omits app-worker and iceberg-maintenance. | `tests/local/values-local-app.yaml`; `README.md:43-49` | read (values); reported (README) |
| 10 | **`datuplet login` stores a 24 h catalog token nothing uses.** It served `datuplet run --remote`, which was removed. | `cmd/datuplet/login.go:145-158`; `pkg/pipelineapi/tokens/cli.go` | reported |
| 11 | **Operator `replicas` is a value and there is no leader election.** | `cmd/pipeline-operator/main.go` | tool (grep) |
| 12 | **Minimum Kubernetes version may be wrong.** The gateway is a native sidecar, on by default from 1.29; `scripts/install.sh:83` accepts 1.28. | `pkg/k8s/controllers/pipelinerun_jobs.go:219-243` | reported |
| 13 | **A cancelled run keeps access to the tables it created.** Lakekeeper makes the creating identity the owner of each namespace and table; Datuplet's cleanup deletes only the run's project role. Until the 24 h token expires, the run can still load those tables with vended credentials and commit to them. | [Spike report](2026-12-26-lakekeeper-authz-spike.md) section 4; `pkg/pipelineapi/runbackend/k8s.go:506-514` | run on upstream Lakekeeper; inferred for Datuplet, not reproduced on an install |

Smaller items: `bitnami/kubectl:latest` in one template; the gateway,
pipeline-api and observer images set no non-root user (the operator forces
the gateway to a non-root UID at runtime); `/internal/v1/*` routes share the public port (they are
authenticated); `datuplet-query` looks broken as shipped (the server sends an
empty warehouse name that the binary rejects, reported, not run).

### 4.2 Dead code and inert settings

| Item | Lines | Evidence | Check |
|---|---|---|---|
| Storage directory walker, its local branches, and `pkg/lib/datalake` (the only importer of `minio-go`). Production uses `NewForLakekeeper`; `NewFromEnv` has no caller outside tests. | 1,000 to 1,300 plus 546 of fixtures | `pkg/pipelineapi/storage/service.go:108`; `deadcode` | tool |
| `icebergjob.CommitTable`, the `files.json` manifest loader, `runtoken.go` | ~250 | `pkg/icebergjob/commit_shared.go:150,387,417`; `deadcode` | tool |
| Second copy of the generated gateway proto, with no importer | generated | `api/proto/gateway/v2/*.pb.go` | tool (grep) |
| RPCs `Shutdown` (no-op), `GetSchema`, `GetSample` (always `Unimplemented`) | ~60 plus proto | `pkg/datagateway/server_v2_reading.go:541,546` | reported |
| Proto and SDK surface the server ignores: `TransformSpec`, `StorageBootstrap`, external files, `best_effort`, legacy inputs and outputs | ~320 | `api/proto/gateway/v2/gateway.proto:286-333` | reported |
| Gateway flags `--local`, `--minio`, `--data-dir` and unused config shapes; the operator still passes `--minio` | ~110 | `cmd/gateway/gateway.go:45-79` | reported |
| **`bufferSize` and `rowGroupSize`**: carried from the pipeline document to the gateway config and read by nothing. The UI offers both and pipeline-api enforces a policy cap on one. | ~40 | `pkg/datagateway/gatewayconfig.go:128-167` | tool (grep) |
| **`since`, `sinceDays`, `sinceSnapshot`, `timestampColumn`**: validated, then every read is a full read with a log warning. | ~100 | `pkg/datagateway/server_v2_reading.go:92-99` | reported |
| `TableCommits` status fields in the PipelineRun CRD | ~40 plus CRD | `pkg/k8s/api/v1/pipelinerun_types.go:118-123` | reported |
| Admin subcommands nothing invokes: `delete-project`, `ensure-project-authz`, `component register/list/deprecate`; admin component routes with no client | ~400 | `cmd/pipeline-api/admin.go` | reported |
| Chart values and Secrets nothing reads: `warehouse.name/type/s3/gcs`, `pipelineApi.initAdmin`, `fga-config`, `pg-openfga` | values | `charts/datuplet-app/templates/_helpers.tpl:86-87` | read (values); reported (Secrets) |
| Functions reachable only from tests | 63 functions | `deadcode ./...` without `-test` | tool |

`make lint` runs `deadcode -test`, which reports only 4 functions. The gap is
that test-only reachability hides production-dead code.

### 4.3 Operability

- **Phases exist for three reasons**: the CNPG webhook must be up before the
  Postgres `Cluster` is admitted; Datuplet's forked FGA model must be pinned
  before Lakekeeper's migration runs; and Lakekeeper exits at boot if it
  cannot fetch pipeline-api's OIDC discovery. Removing CNPG removes only the
  first.
- **The app chart cannot use an external Postgres today**: hard-coded
  `sslmode=disable`, a CNPG health gate in `wait-for-platform`, fixed Secret
  names, and an observer NetworkPolicy that selects CNPG pods.
- **`register.sh` does five admin steps after install**, creates the admin
  user with a default password and prints it. Every step already runs from
  the pipeline-api image and is idempotent.
- **Upgrades are fresh-install only** for this release and for any FGA model
  change. No backups, no alert rules, no ServiceMonitor ship.
- **Tenancy is half-built.** Isolation works end to end (per-project
  namespace, FGA, vended credentials, e2e denial tests). Provisioning is
  operator-only: no API or UI for users, projects or members, and no revoke.
  The price of isolation is a pipeline-api ClusterRole with namespace create
  and role `escalate`/`bind`.

### 4.4 Product gaps

Missing pieces that matter more to an ETL user than anything on the cut list:

- **Scheduling.** Runs start only by hand or API call.
- **Run logs.** There is no log route; component Jobs are deleted an hour
  after they finish.
- **Incremental reads.** Present in the pipeline format, inert in the
  gateway.
- **Retry policy** for runs.
- **CLI for secrets**, and any UI for preview mode.

## 5. Recommendations

### 5.1 Feature verdicts

| Feature | Verdict | Reason |
|---|---|---|
| Pipeline authoring, trigger, runs, operator, gateway, Lakekeeper catalog, FGA, secrets, storage browse | Keep | The core loop. |
| `http-json-extractor`, `sql-transform`, `data-generator` | Keep | The only extractor, the only transform, and the fixture every e2e scenario uses. |
| Iceberg maintenance | Keep | Tables are unusable long-term without it; it is new and tested. |
| Pipeline preview mode | Keep | Central to the CLI and agent workflow. Cost is 3.1k lines and a sweeper. |
| query-worker, query console, `datuplet query` | Keep as read infrastructure | It serves storage preview, preview samples and verification. Removing it would move Parquet bytes and vended credentials back into pipeline-api. |
| **User apps** | Recommended: remove. **Decided: keep as is (D1).** | Largest cost, a leaf, a different product (dashboard hosting), idle since August. |
| **`datuplet-query` laptop binary and `/api/v1/query/token`** | **Remove** | Not released, off by default, and looks broken. About 700 lines plus an image and an e2e test. |
| **Inert settings** | **Remove or reject** | Delete `bufferSize` and `rowGroupSize`. Make validation reject the `since*` settings until incremental reads are built as a real feature. |
| **`drop` processor** | Remove | The only processor type, used by one example; SQL does the same. About 250 lines and one concept in the format. |
| CSV and JSON-array adapters, gRPC chunk transfer | Decide with the Python component | Nothing in the repo uses CSV, yet it is the default format. A scripting-language component would want JSONL or Arrow IPC over HTTP, so settle the format set once. |
| `mock-datagateway` | Keep | It is the only cluster-free component loop, and cloud sessions cannot run a cluster. |
| Pyroscope profiling | Keep unless unused | About 220 lines; your call. |

### 5.2 Target shape

| | Today | Target |
|---|---|---|
| Datuplet workloads | pipeline-api, operator, observer, query-worker, app-worker, reaper CronJob | pipeline-api (with one in-process cleanup loop), operator, observer, query-worker, app-worker (kept, D1) |
| Charts | operators, infra, app, lakekeeper | `datuplet` (with OpenFGA as a subchart) and `datuplet-lakekeeper`; a dev-only bundle for kind and e2e |
| Install steps | 5 phases plus `register.sh` | 2 Helm installs plus one init Job |
| Prerequisites | none | Postgres (three databases) and an object-store bucket with credentials |
| Released images | 10 | 10 (8 if pipeline-api, observer and operator share one image) |

Three structural changes get there:

1. **One cleanup loop in pipeline-api** under a Postgres advisory lock, the
   pattern the preview sweeper already uses. It revokes a run's grant soon
   after the run reaches a terminal phase and deletes old PipelineRuns. This
   fixes defect 1, removes the CronJob, and shortens the window in which a
   finished run's token still works from 24 h to about a minute. pipeline-api
   already holds every permission this needs.
2. **One idempotent `pipeline-api admin init` Job** in place of
   `register.sh`, reading the admin password and warehouse credentials from
   Secrets. This removes the default password and the plaintext credentials
   in Job environments.
3. **Fail fast on required dependencies** in pipeline-api instead of the
   roughly twenty nil-gated `With*` branches kept for a local mode that no
   longer exists.

I would leave the observer as a separate workload for now. Folding it into
the operator would give the operator database credentials, which the current
split deliberately avoids. Revisit after the cleanup loop lands.

### 5.3 Prerequisites

| Dependency | Recommendation | Why |
|---|---|---|
| Postgres | **Prerequisite** | Removes the operators chart, a 19.6k-line CRD file, the `Cluster`, and phase 1. The user supplies three databases and roles (a SQL snippet in the docs) and owns backups and HA. Needs: connection Secrets as values, TLS, no CNPG gate. |
| Object store | **Prerequisite** | Already nearly true. MinIO stays only in the dev bundle, which also retires the third-party fork image from the release. |
| OpenFGA | **Keep bundled, as a subchart of the app chart**, with an external URL as an option | Datuplet owns the store and the model and needs the preshared key either way. |
| Lakekeeper | **Keep bundled and pinned** | It must be an exact version, share Datuplet's FGA store, start after the model pin and after pipeline-api serves OIDC, and be bootstrapped by Datuplet. An existing shared Lakekeeper will not work. Making it a prerequisite moves that ordering into the user's runbook. |

A single chart is the natural end state. RFC 024 rejected an umbrella chart
because Helm gives no ordering between subcharts. That can be solved by
having Lakekeeper's pods wait for the model pin and for OIDC themselves; its
server already does, its migration Job does not. This needs a prototype
before it is promised, because it depends on what the upstream subchart lets
us inject.

One consequence to plan for: once users bring their own Postgres they will
expect upgrades in place. The fresh-install-only rule for FGA model changes
becomes a real limitation and needs its own design.

### 5.4 What I would not change

- The gateway sidecar and credentials-free components.
- Lakekeeper as the catalog of record and vended short-lived credentials.
- OpenFGA for authorization and cancellation by tuple deletion.
- The pure-Go data plane.
- The envelope-free pipeline format and authored component schemas.
- A UI without a build step. It is 5.4k lines and works; a framework rewrite
  buys nothing until the scope is settled.

### 5.5 Open: decoupling from Lakekeeper's authorization model

The maintainer asked whether Lakekeeper and OpenFGA must be shipped by
Datuplet for future rolling upgrades, and would drop them otherwise.

Bundling is not what makes upgrades work. What ties the two together is the
forked FGA model (`docs/fga-model-upgrades.md`): Datuplet's model must carry
exactly the version the Lakekeeper image hard-codes, Lakekeeper skips its own
model upload when it finds Datuplet's pin, and any model change is
fresh-install only. As long as the fork exists, Datuplet has to dictate the
Lakekeeper version and the upgrade order whether or not it ships the chart.
With an external Lakekeeper under today's design, a user who upgrades
Lakekeeper past the pinned model version gets the upstream model uploaded and
Datuplet's `editor`, `viewer` and `datuplet_member` relations disappear.

So there are three options:

| Option | What it means | Upgrades |
|---|---|---|
| A. Keep the fork, ship Lakekeeper and OpenFGA | Section 5.3 as written | Datuplet sequences them; model changes stay fresh-install only until a migration path is built |
| B. Keep the fork, make both prerequisites | Not viable | A Lakekeeper upgrade on the user's side can replace the model |
| C. Remove the fork, then make both prerequisites | Datuplet stops writing into Lakekeeper's FGA store. Run and user grants go through Lakekeeper's permissions API using upstream relations. Datuplet's own checks need a new home (below). | Lakekeeper and OpenFGA upgrade on their own schedule within a supported version range; the pin ordering, the model fork and the fresh-install rule all go away |

**Datuplet is an OpenFGA client in its own right.** It uses the shared store
for two things at once: its own API authorization (a `Check` on every
pipeline, run, secret, storage, query and app request, and `ListObjects` for
the project list) and Lakekeeper's data access (the same tuples are what
Lakekeeper evaluates for run and impersonation tokens). One tuple governs
both, which is why cancelling a run is a single tuple delete.

Every Datuplet check is a role on a `project` object or `admin` on the
`server` object; no pipeline, run or table objects are used
(`pkg/pipelineapi/authz/types.go`, call sites counted by grep). Under option
C that small role set has to live somewhere other than Lakekeeper's store:

| Variant | Datuplet's own roles live in | OpenFGA is then | Trade-off |
|---|---|---|---|
| C1 | Postgres (a membership table; one existed until migration 005) | Lakekeeper's private dependency | Simplest for Datuplet, and makes member listing and revoke plain SQL. Two places hold "who can do what" and must be kept in sync; no room for finer-grained sharing later. |
| C2 | Datuplet's own OpenFGA store with its own small model | A prerequisite both use, with separate stores and no shared model | Keeps finer-grained sharing possible. Same sync problem; OpenFGA stays a Datuplet dependency. |
| C3 | Nowhere: Datuplet asks Lakekeeper's permission-check endpoint | Lakekeeper's private dependency | One source of truth. Every Datuplet API check becomes an HTTP call to Lakekeeper, and Datuplet's roles must map onto upstream relations. |

What removes the upgrade lock is ending the shared store and forked model,
which all three variants do. Whether Datuplet still talks to OpenFGA is a
separate, smaller choice.

In C1 and C2 a grant is written twice: once for Datuplet and once in
Lakekeeper through its API. For runs this happens on every trigger and
completion; the `run_tuples` recovery table already exists for the
equivalent crash case today.

**Spike result (2026-12-26).** The spike ran; the full report is
[2026-12-26-lakekeeper-authz-spike.md](2026-12-26-lakekeeper-authz-spike.md).
The questions it was given, with the answers:

1. Can pipeline-api assign and revoke a project role for a synthetic run
   identity (`oidc~<run-uuid>`, which never logs in) through Lakekeeper's
   permissions API in v0.14.2? **Yes.** The caller needs `project_admin` on
   the project.
2. Do upstream relations cover the four extensions? **Yes.** `editor` is
   upstream `data_admin`, `viewer` is `select`, the `datuplet_member` check
   is `describe_effective`, and `explicit_reader` is unused.
3. How long from revoke to denied? **The next request**, for objects the
   identity did not create (defect 13 covers the rest).
4. Can Lakekeeper start while pipeline-api's OIDC discovery is unreachable?
   **No.** That ordering stays, bundled or not.
5. What does Datuplet need on a Lakekeeper it did not bootstrap? An issuer
   entry for pipeline-api, a service identity with `project_admin`, and a
   warehouse with vended credentials. Nothing has to be loaded into OpenFGA.

The spike also showed a fourth way to drop the fork that the table above
does not list: keep the one shared store and use Lakekeeper's own model in
it. Datuplet's handlers already check upstream relation names, so only the
two written relations and one check change. The report recommends that
option; the choice is the maintainer's (D4).

The checks were repeated on Lakekeeper v0.15.3, the newest release, with the
same results (report section 8). Its model adds a `write` privilege that
suits run identities better than `data_admin`.

### 5.6 Incremental processing (to be designed)

The maintainer wants incremental fetching and incremental load to be a
cornerstone feature. Today:

- **Reads are always full snapshots.** The gateway scans with no filter and
  no snapshot selection (`pkg/datagateway/goplane/reader.go:116`); an
  incremental request logs a warning and reads everything
  (`pkg/datagateway/server_v2_reading.go:92-99`).
- **Writes are `APPEND` or `FULL_LOAD` only.** No upsert, no overwrite of a
  time range or partition.
- **Nothing persists between runs.** There is no checkpoint for "what I read
  last time" and no cursor store for extractors.

The pinned iceberg-go (v0.7.0) already has the building blocks, unused by the
gateway: `WithRowFilter`, `WithSnapshotID`, `WithSnapshotAsOf`,
`NewIncrementalAppendScan`, and `Transaction.Overwrite` and `Delete` with a
filter.

Proposed scope for a dedicated spec, in build order:

1. **Window read**: "rows where column C is within the last N days", as a
   pushed-down row filter. Stateless.
2. **Replace-where write**: overwrite the rows matching a filter (typically
   the same window or a partition) in one commit. Together with 1 this gives
   incremental pipelines that are idempotent on rerun, with no stored state.
3. **Since-last-run read**: rows appended since the consumer's last
   successful run, from a per-input checkpoint the platform stores on run
   success. Must define what happens when the range holds a `FULL_LOAD` or a
   delete.
4. **Component state**: a small key-value cursor an extractor reads at start
   and writes atomically with its commit, for incremental fetching from
   external sources.
5. **Upsert by key.**

Until that spec lands, the inert `since*` settings are rejected (D3).

## 6. Proposed work order

Each line is one PR. Tiers are from `REVIEW.md`.

| # | Work | Needs a decision | Tier |
|---|---|---|---|
| 1 | Run cleanup loop in pipeline-api; remove the reaper CronJob | no | High (token and authz path) |
| 2 | Carry the input alias through the gateway, with a test | no | Medium |
| 3 | Cookie `Secure` value, login rate limit, session sweep | no | High |
| 4 | Dead-code removal: storage walker and `pkg/lib/datalake`, icebergjob remnants, proto leftovers, legacy gateway flags, unused admin subcommands, dead chart values, unused catalog token | no | Medium |
| 5 | Remove `bufferSize` and `rowGroupSize`; reject `since*` | D3 | High (CRD) |
| 6 | ~~Remove user apps~~ Not doing (D1). Instead: fix the local and kind image gap for app-worker and iceberg-maintenance (defect 9) | decided | Low |
| 7 | Remove `datuplet-query` and the token route | D2 | Medium |
| 8 | Postgres and object store as prerequisites; retire the operators chart; dev bundle | D4 (this half holds under options A and C) | High |
| 9 | `admin init` Job replaces `register.sh` | D4 | High |
| 10 | Single-chart prototype | after 8 and 9 | High |
| 11 | Docs sweep (the inventories found dozens of stale references) | no | Low |
| 12 | ~~Spike: decoupling from Lakekeeper's authorization model (section 5.5)~~ Done, see the spike report. Follow-up once D4 is decided: remove the FGA fork | D4 | High (FGA model) |
| 13 | Spec: incremental processing (section 5.6) | D3 | none (spec) |

Items 1 to 4 can start immediately. Item 4 also makes `deadcode` without
`-test` a useful lint.

## 7. Decisions for the maintainer

| # | Decision | My recommendation | Maintainer, 2026-12-26 |
|---|---|---|---|
| D1 | User apps: remove, default off, or keep | Remove. Tag the last commit that has it. | **Keep as is.** |
| D2 | Laptop query binary: remove or repair | Remove. | **Remove.** |
| D3 | Inert settings: delete and reject now, or implement incremental reads now | Delete and reject now; build incremental reads later as its own feature. | **Delete and reject, and redesign incremental fetching and loading as a cornerstone feature** (section 5.6). |
| D4 | Prerequisites: Postgres and object store external, Lakekeeper and OpenFGA bundled | Yes. | **Open.** Drop Lakekeeper and OpenFGA too unless they are needed for rolling upgrades; decide after the rethink in section 5.5. Spike done 2026-12-26: the fork can be removed and neither is needed for rolling upgrades afterwards. **Decided 2026-12-26: remove the fork by option 1 of the spike report** (one shared store, Lakekeeper's own model), together with the upgrade to Lakekeeper v0.15.3. Codex (gpt-6.3-astra) reviewed the decision on 2026-12-26 and agrees conditionally: six Important findings to settle in the spec (membership check parity, two-tuple run grants and recovery, install order without the bootstrap Job, run grant scope, model version compatibility, preview grants). Design: [remove-fga-fork-design](2026-12-26-remove-fga-fork-design.md). Bundled or prerequisite is still to be confirmed. |
| D5 | `drop` processor and the format set | Remove the processor; settle formats with the Python component design. | Open. |
| D6 | Tenancy and identity: build user and member management, or keep operator provisioning and move human login to an external OIDC provider | Decide together with the CLI login topic; an external provider would retire password storage, reset flows and login rate limiting in one step. | Open. |

## 8. Implications for the other open topics

- **Security audit.** Start from defects 1, 3, 4, 5 and 6, the pipeline-api
  ClusterRole, the root images, and the absence of any NetworkPolicy on run
  pods. Do it after the removals so deleted code is not audited.
- **Python component.** The Python SDK and `pandas-transform` were removed on
  2026-10-28 at your request. Bringing Python back as a public second SDK
  reverses that. A single generic `python` component with a small client
  inside its image would add the capability without a second public API.
  Defect 3 matters more once arbitrary user code runs in a component.
- **Generic extractor.** `http-json-extractor` is the only real source.
  Widening it to CSV, NDJSON and Parquet over HTTP is smaller than a new
  component.
- **CLI login.** pipeline-api has no OAuth endpoints; see D6.
- **E2E from a cloud session.** Docker works there; a kind cluster does not
  start (nested `runc` fails). The loop available today is pushing a branch
  and reading the Actions e2e result, plus `mock-datagateway` locally.

## 9. Not covered or not verified

- No runtime reproduction of any defect.
- Line counts for removals are estimates; nothing was compile-checked.
- Whether anyone outside this repository uses the unused SDK surface, the
  CSV format, the admin component routes or user apps.
- Why the reaper was shipped suspended; history shows no reason.
- Whether the Lakekeeper subchart accepts an extra init container on its
  migration Job, which the single-chart end state depends on.
- GCS behaviour, the integration-tagged tests and the component modules'
  own test suites.
