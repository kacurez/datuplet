# Architecture

Datuplet is a K8s-native streaming ETL platform. Pipeline components run as
ordinary containers; a Data Gateway sidecar handles all storage I/O. Apache
Iceberg is the table format; Lakekeeper is the catalog. No component ever holds
long-lived cloud credentials — Lakekeeper vends short-lived STS tokens per run.

---

## System overview

```mermaid
graph LR
    U[User / Browser] -->|REST + UI| PA[pipeline-api]
    PA -->|Creates CRD| K8s[Kubernetes API]
    K8s -->|Reconcile| PO[pipeline-operator]
    PO -->|Schedules| Pod[Component Pod]

    subgraph Pod [Component Pod]
        C[Component container]
        DG[Data Gateway sidecar]
        C <-->|gRPC + HTTP| DG
    end

    DG -->|STS vended creds| S3[(S3 / GCS / MinIO)]
    DG -->|LoadOrCreate table| LK[Lakekeeper]
    LK -->|Vend STS| DG
    DG -->|AddFiles + Commit| LK

    PA -->|Check| FGA[OpenFGA]
    PO -->|Check| FGA

    PA --- PG[(Postgres, yours)]
    LK --- PG
    FGA --- PG

    PB[pipeline-observer] -->|Watch CRDs| K8s
    PB -->|Mirror status| PG
```

---

## Credential flow

How short-lived storage credentials reach the Data Gateway sidecar. Two parallel
paths depending on warehouse type.

### S3 leg (AWS STS)

```mermaid
sequenceDiagram
    participant DG as Data Gateway sidecar
    participant LK as Lakekeeper
    participant STS as AWS STS

    DG->>LK: LoadOrCreate table (run-token JWT)
    LK->>STS: AssumeRole (scoped to table prefix)
    STS-->>LK: temporary credentials (≤15 min)
    LK-->>DG: vended S3 credentials
    DG->>S3: PutObject with vended credentials
```

### GCS leg (Credential Access Boundary — WIF or SA key)

```mermaid
sequenceDiagram
    participant DG as Data Gateway sidecar
    participant LK as Lakekeeper
    participant GKE as GKE metadata server (WIF)
    participant IAM as GCP IAM / STS
    participant GCS as GCS bucket

    Note over LK,GKE: Mode A only (Workload Identity)
    LK->>GKE: obtain GSA access token via metadata server
    GKE-->>LK: short-lived GSA token

    Note over LK,IAM: Both modes: downscope via CAB
    LK->>IAM: exchange GSA token for CAB-scoped token<br/>(restricted to table prefix)
    IAM-->>LK: downscoped OAuth2 token (≤1 h)

    LK-->>DG: vended GCS OAuth2 token (gcs.oauth2.token)
    DG->>GCS: object writes with vended token
```

In Mode B (static SA key), Lakekeeper holds the key in its Postgres store and
uses it directly to obtain the initial GSA token — the GKE metadata server step
is skipped. The CAB downscope step is identical in both modes.

The Data Gateway renews credentials at 50 % of their issued TTL (minimum 60 s
interval). Each uploaded file and each raw open or decoded read task starts with
credentials that have at least `max(2 min, 25 % of the TTL)` left; otherwise
they are re-fetched once, and the operation fails if they are still too short.
On cancellation, FGA tuple deletion prevents renewal; the credential
expires within the STS / CAB TTL (≤15 min for STS, ≤1 h for GCS CAB tokens).

---

## Components

### pipeline-api

HTTP control plane and browser UI. Defaults to 2 replicas (stateless; DB writes
go through the observer).

Responsibilities:

- User login via session cookie (HttpOnly, 24 h sliding).
- Project + pipeline + run CRUD. Per-project FGA authorization on every write and read.
- Run trigger: mints a per-run RS256 JWT (`token_kind=run`, audience
  `datuplet-catalog`, 24 h) and creates the PipelineRun CRD + run-token Secret.
- OIDC discovery (`/.well-known/openid-configuration`) and JWKS publication.
  Lakekeeper polls this to validate run-token JWTs.
- Storage browse proxy at `/api/v1/storage/*` — forwards requests to Lakekeeper
  with a short-lived (60 s) impersonation JWT.
- Browser SPA at `/ui/*` (vanilla ES modules, no build step).
- Pipeline previews at `/api/v1/projects/{P}/previews`: runs a PipelineDoc for real
  with outputs (and inputs read from earlier stages) rewritten onto per-preview
  scratch namespaces, so nothing real is written. A per-preview run identity is
  minted as for a run; a sweeper in pipeline-api purges scratch tables and
  namespaces after the TTL. See [pipeline-api.md](pipeline-api.md#previews).
- Commit protocol for the Data Gateway:
  `POST /internal/v1/runs/{run_id}/components/{component}/{begin,prepare,check,complete,block,unresolved}`,
  authenticated with the run token of that run. `begin` returns the component's input
  checkpoints, its state and a new epoch, and refuses while another unfinished run holds
  the component (409 `component_held` with `Retry-After`: the observer may not have
  recorded the end of that run yet). `prepare` stores the whole commit as an intent before any catalog commit;
  a stored intent is carried out by this gateway or a later one, also after a cancel.
  `check` says, without changing anything, whether a prepared intent is still this
  gateway's to carry out. `complete` advances the checkpoints and records the commit in one transaction. `block`
  marks an intent that cannot be carried out. `unresolved` says whether an
  unfinished intent of the project names a table, which maintenance then leaves alone.
  A preview can only `begin`, which changes
  nothing. The shapes are in `pkg/commitproto`, the tables in Postgres
  (`component_state`, `commit_intents`, `component_commits`).

### pipeline-observer

Single-replica K8s informer. Watches PipelineRun CRDs and mirrors their status into
the Postgres `runs` table. Kept at 1 replica intentionally — multiple writers on the
status mirror cause data races. If the observer Pod is down, UI run-status rows go
stale until it recovers; actual pipeline execution is unaffected.

Metrics (`:8081/metrics`): `pipelineapi_observer_lag_seconds`,
`pipelineapi_db_updates_total`, `pipelineapi_informer_cache_size`.

### pipeline-operator

controller-runtime reconciler. Watches PipelineRun CRDs and drives the execution
lifecycle:

1. Creates per-stage component Pods (one Pod per component per stage).
2. Injects the Data Gateway sidecar + run-token Secret into every Pod.
3. Propagates cancellation via pod annotation `datuplet.io/cancel=true`.

Iceberg commits are not the operator's job: since RFC 021 the Data Gateway
sidecar commits tables inline (see below).

### Data Gateway sidecar

Runs alongside every component container in the same Pod. The component never
touches S3 directly; it talks to the gateway over gRPC (port 50051, control) and
HTTP (port 50052, data).

Responsibilities at boot:
- Reads the run-token JWT from `/var/run/secrets/datuplet-runtoken/token`.
- Validates the JWT against pipeline-api's JWKS (RS256 signature, expiry, claims).
- Resolves the warehouse from the JWT `warehouse` claim.

Responsibilities per write:
- Calls Lakekeeper `LoadOrCreate` to get (or create) the table and STS credentials.
  A new table is created with an Iceberg partition spec built from the
  output's `partitionBy` and a sort order from `clusterBy`. When a declared one
  differs from an existing table's, `replace` writes for the declared one and
  changes the table in its commit; the other modes fail.
- Encodes incoming Arrow records to Parquet (ZSTD) with arrow-go `pqarrow` and
  streams each file to the table's data prefix as a multipart upload through
  iceberg-go IO, using STS-vended credentials (`pkg/datagateway/goplane`). A
  file rotates at about 512 MiB of uncompressed Arrow input (4 x the 128 MiB
  target file size). Nothing is staged on local disk.
- For a partitioned table the writer splits each batch by partition tuple and
  keeps one open file per tuple under `<data>/<field>=<value>/...`, at most
  `DATUPLET_GATEWAY_MAX_OPEN_PARTITIONS` (default 16) at once, sharing a
  `DATUPLET_GATEWAY_PARTITION_BUFFER_BYTES` (default 256 MiB) row-group budget;
  every file holds exactly one tuple.
- With a sort order that `clusterBy` can declare, the writer collects rows up to
  `gateway.bufferSize`, sorts them and writes them as row groups. The buffers of
  one writer hold at most half of `DATUPLET_GATEWAY_PARTITION_BUFFER_BYTES`,
  partitioned or not. A file carries the sort order id only when all its rows
  came from one buffer.
- Writes no `files.json` or other marker object; the commit carries the audit
  properties.

Component state:
- `GetState` returns the JSON object `begin` answered, with what `SetState`
  changed since; empty in a full refresh. `SetState` sets one key, up to 64 KiB
  for the whole object, and is refused when an output has no explicit
  `write.mode` (the `Commit` then fails too).
- The state is not written on its own. `Commit` puts it into the intent, and
  `complete` stores it in the transaction that advances the checkpoints. A
  preview never prepares, so it stores nothing.

Responsibilities per commit (RFC 021 — inline, no separate Job):
- Nothing is committed before the session `Commit` RPC. `CloseWriter` finishes
  the uploads and records the writer's files.
- `Commit` is a barrier. From then on the gateway refuses new writers, chunks
  and closes. If a writer was not closed, or lost a chunk, the call fails and
  nothing is committed. Otherwise pipeline-api stores the commit (see the commit
  protocol below), and the gateway makes one commit per table, with the files
  of all the table's writers, in a worker pool
  (`pkg/datagateway/commit_pool.go`) and waits for every result. Cancelling the
  call or the run keeps waiting commits from starting. A commit whose outcome
  is unknown is a failure.
  `DATUPLET_GATEWAY_COMMIT_TIMEOUT` (default 5m, 10s-1h) bounds each commit; an
  `upsert` by `copy_on_write`, which rewrites files in it, gets at least 30m. A repeated `Commit` returns the first result, or is
  refused when the first failed.
- Each commit opens an Iceberg transaction at Lakekeeper via the
  `pkg/icebergjob` library: `txn.AddFiles` (`append`) or
  `txn.ReplaceDataFiles` (`replace`, the default), retried on 409 conflict with exponential backoff, with the
  intent's commit key stamped into the snapshot summary. A partitioned table's
  files are committed with their explicit tuples through `txn.AddDataFiles` /
  `txn.ReplaceFiles`, after checking that the table's spec did not change
  since the write. `replace` also removes the table's delete files (through
  `txn.ReplaceFiles` when there are any), and empties the table when its
  writers had no rows. When the declared `partitionBy` or `clusterBy`
  differs from the table's, the same transaction changes the table.
  `replace_partitions` uses `txn.ReplaceFiles` with the data and delete files
  of the partitions the new files are in, selected again on every attempt.
  `upsert` adds the rows and equality delete files with their keys as one row
  delta. By `copy_on_write` those files are only stored in the intent: every
  attempt finds the live data files with one of the keys, has the data plane
  write their other rows to new files (`goplane/upsert_cow.go`), and swaps them
  with `txn.ReplaceFiles`.
- New tables are created as Iceberg format-version 3 (existing tables keep
  their version). On v3, partitioned commits assign each file's `first_row_id`
  per attempt and require `commit.retry.num-retries` of 0, so iceberg-go's
  internal retry cannot overlap row-id ranges. A VARIANT column is written
  unshredded in v3 tables only (see
  [known-limitations.md](known-limitations.md)).

**Commit protocol.** A gateway coordinates its component's commit with
pipeline-api (`pkg/commitproto`, `POST
/internal/v1/runs/{run}/components/{component}/{begin,prepare,check,complete,block,unresolved}`,
authenticated with the run token; the URL is that of the JWKS endpoint):

1. **begin**, before the gateway serves anything. It claims the component for the
   run and returns an epoch, which ends that of any earlier attempt. While another
   unfinished run holds the component the gateway waits up to 5 minutes. A failed
   begin fails the gateway's boot: as a user error for a blocked intent and for a
   component the pipeline no longer has, else as an application error.
2. **prepare**, in `Commit`, once all writers are valid. It stores the intent:
   per table its UUID, write mode, schema id, declared partition spec and sort
   order, and every file with its partition values, rows and size. If it is
   refused, nothing is committed. Once it is stored, the commit is final.
3. The commits at Lakekeeper. A table's commit key is derived from the intent id
   and the table (`commitproto.CommitKey`). Every attempt first looks for a
   snapshot with the key, so a table never gets the same commit twice. Right
   before it is sent, the gateway asks pipeline-api (**check**) whether the intent
   is still prepared and the epoch current, and stops without a clear yes.
4. **complete**, with the snapshot of each table. Only then does `Commit`
   succeed.

When a table can no longer take its files (it was dropped or recreated, its
schema or layout changed, a file is gone), the gateway **blocks** the intent, and
an operator has to drop it. After any other failure the intent stays prepared.
Before maintenance deletes from a table, the gateway asks **unresolved**.
See [incremental.md](incremental.md#how-a-commit-works).

*Recovery.* When begin returns a prepared intent, of an earlier attempt or of an
earlier run, the gateway carries it out before anything else, from the intent
alone and with its own run's credentials: per table it looks for the commit key,
and commits the files if no snapshot has it. Then it completes the intent, which is
recorded for the run that prepared it, and begins again. Such a snapshot has the
original run in `datuplet.run-id` and the other one in `datuplet.recovered-by`.

*One commit per component and run.* When the run already committed the component
(its Pod was retried after the commit), begin says so, and the gateway answers
every call with `ALREADY_EXISTS`. The SDK's `New` then returns
`sdk.ErrAlreadyCommitted`, and the component exits 0 without repeating the work.

Previews only begin: they commit to their scratch tables without an intent.

Snapshot summaries carry `datuplet.run-id`, `datuplet.pipeline`,
`datuplet.component`, `datuplet.write-mode`, `datuplet.intent-id` and
`datuplet.commit-key`. Data files are named
`part-<run8>-<attempt>-<writer>-NNNNN.parquet`; the attempt is random per gateway
process, so a retry never writes over a file of the attempt before.

The gateway only opens readers and writers for tables the component's `inputs`
and `outputs` cover. Entry types, validation and name resolution live in
`pkg/pipeline/iospec`; see [pipeline-api.md](pipeline-api.md#inputs-and-outputs).

Responsibilities per read:
- Loads the table through Lakekeeper and plans the current snapshot with
  iceberg-go (`Scan.PlanFiles`). For `read.mode: window` the plan has a row
  filter, so files outside the window are skipped by partition and by column
  statistics. The cutoff comes from the run's trigger time (`run_time_ms` in the
  gateway config).
- For `read.mode: new` loads each such table once per attempt, checks that every
  snapshot since the checkpoint from `begin` only appended rows or compacted
  files, and plans the files those snapshots added. The commit's intent carries
  the ranges whose readers the component all acknowledged (`AckReader`, or `POST
  /data/read/<id>/ack`) with the number of rows that were sent.
- Serves each data file either **raw** or **decoded**. A file is raw (its bytes
  are the `FORMAT_PARQUET` chunk, streamed straight from storage over HTTP)
  only when Iceberg semantics would not change it: whole file, no delete files
  or deletion vectors, Parquet, the same Arrow schema as the table's current
  schema, and the same field ids. Everything else (files partly outside a read
  window, deletes, added, dropped or renamed columns, widened types, split
  ranges, non-Parquet) is decoded by iceberg-go (`Scan.ReadTasks`) and re-encoded
  per chunk. Non-Parquet request formats (Arrow IPC, CSV, JSON) always decode.

**Compaction.** The gateway also serves a `CompactTable` RPC that bin-packs a
table's small data files with iceberg-go's compaction library (scan
concurrency 1, Parquet written by iceberg-go's compaction writer streaming to
object storage) and commits one `replace` snapshot in its own conflict-retry
loop with the same `datuplet.commit-key` idempotency lookup, keyed by a hash of
run/component/bucket/table. It is exposed through the
`iceberg-maintenance` component (an ordinary pipeline stage whose declared output
is the table to compact, so FGA and the exact-table check apply unchanged) and
through the on-demand storage route, which runs that component under a hidden
`sys-compact-*` pipeline. Compaction alone never reclaims storage.

**Maintenance.** The same component also drives three more gateway RPCs,
`RewriteManifests`, `ExpireSnapshots` and `DeleteOrphanFiles`, which are served
only to `iceberg-maintenance` stages (the controller writes `table_maintenance:
true` into that component's gateway config). Expiry and orphan deletion remove
objects using the vended STS credentials; see
[components.md](components.md#iceberg-maintenance) and
[known-limitations.md](known-limitations.md#table-maintenance).

### Lakekeeper

Iceberg REST catalog. The single source of truth for table schemas, snapshots, and
warehouse credentials. Stores state in its own Postgres database.

- Holds the warehouse credentials (S3 key / GCS SA key) passed at bootstrap time.
- Vends short-lived STS credentials scoped to each run's token (≤15 min lifetime,
  renewed at 50% elapsed by the Data Gateway).
- Validates run-token JWTs (RS256, issued by pipeline-api's JWKS) on every catalog
  API call.
- Enforces per-project FGA authorization via OpenFGA.

### OpenFGA

Fine-grained authorization store, holding Lakekeeper's own model (installed by
`lakekeeper migrate`). Every pipeline-api write and every Lakekeeper catalog
call checks FGA. People hold project roles (`project_admin`, `data_admin`,
`select`). Synthetic run identities (`user:oidc~<run-uuid>`) are granted
`create` + `write` (read-only: `select`) on their warehouse at trigger time and
lose every tuple when the run is cancelled or, via the reaper, completes.

### Postgres and the object store

Both are prerequisites: the chart installs neither. Postgres holds three logical
databases, each with its own role and connection Secret: pipeline-api (runs,
projects, users, sessions), OpenFGA and Lakekeeper. The object store holds the
Iceberg data. `datuplet-dev` provides both for development only.

### Deployment

One Helm chart, `datuplet`, with OpenFGA and Lakekeeper as subcharts (on by
default). Either can be replaced by an external one; see
[install.md](install.md#external-openfga-and-lakekeeper).

---

## Data flow

A complete pipeline run from trigger to committed Iceberg table:

1. **Trigger.** User POSTs to `/api/v1/projects/{P}/runs`. pipeline-api checks FGA
   (`data_admin` on project), mints a run-token JWT (RS256, 24 h), writes FGA tuple
   `(user:oidc~<run-uuid>, create + write, warehouse:<id>)`, creates the PipelineRun CRD
   and a run-token K8s Secret.

2. **Schedule.** pipeline-operator reconciles the PipelineRun; creates component
   Pods with the DG sidecar and the run-token Secret projected at
   `/var/run/secrets/datuplet-runtoken/token`.

3. **Boot.** DG sidecar validates the JWT against pipeline-api's JWKS, parses
   `warehouse` and `project_id` claims, and waits for the component to connect via
   gRPC.

4. **Write.** Component calls `OpenWriter` → DG calls Lakekeeper `LoadOrCreate`
   table, receives STS credentials, and streams each chunk through the Go
   writer (pqarrow, ZSTD) into a multipart upload of the current parquet file;
   the file rotates at the size cap.

5. **Finalize.** Component closes each writer → DG completes the last upload and
   records the writer's files. Nothing is committed yet.

6. **Commit.** Component calls `Commit` once → DG checks that every writer was
   closed and lost no chunk, then opens one iceberg-go transaction per table
   against Lakekeeper and commits (retrying on 409 conflict). The call returns
   when every table is committed or has failed, before the component exits, so
   the next stage reads committed data.

7. **Cancel.** If the run is cancelled, pipeline-api deletes the FGA tuples (blast
   radius: next STS renewal after ≤15 s will fail). Operator sets
   `datuplet.io/cancel=true` on all component Pods; DG polls the annotation and
   calls `GracefulStop`.

---

## Auth flow

Four token types in descending lifetime:

| Token | Who holds it | Lifetime | Purpose |
|---|---|---|---|
| Session cookie | Browser / API client | 24 h sliding | Authenticate to pipeline-api |
| Run-token JWT | DG sidecar | 24 h | Authenticate to Lakekeeper catalog and to pipeline-api's commit protocol |
| Impersonation JWT | pipeline-api storage proxy | 60 s | Interactive storage browse |
| STS credential | DG sidecar (in-memory) | ≤15 min | S3 / GCS object writes |

For the full token lifecycle, see [docs/auth-flow.md](auth-flow.md).

---

## Storage abstraction

Lakekeeper owns all long-lived warehouse credentials. For S3 this is an IAM
access key; for GCS it is either a service-account key (Mode B) or the ambient
Workload Identity Federation token from the GKE metadata server (Mode A — no
static key stored). Credentials are passed as flags to
`pipeline-api admin lakekeeper-bootstrap` at install time and forwarded to
Lakekeeper; pipeline-api keeps no record. No Datuplet Deployment (pipeline-api,
observer, operator) mounts a warehouse credential at runtime.

Every runtime storage operation uses short-lived vended credentials scoped to
the requesting run's token: AWS STS for S3, Google Credential Access Boundary
(CAB) downscoped tokens for GCS. The Data Gateway renews credentials at 50% of
their issued TTL, with a 60 s minimum renewal interval. On cancellation, FGA
tuple deletion prevents renewal; the credential expires within the STS / CAB TTL
(≤15 min for STS; ≤1 h for GCS CAB tokens). See the [Credential flow](#credential-flow)
section above for the per-backend sequence diagrams.

Storage paths are opaque strings throughout the system. Lakekeeper allocates
UUID-keyed paths (`s3://<warehouse>/<storage-uuid>/<table-uuid>/`); the Data
Gateway passes these verbatim. Only Lakekeeper interprets them.

---

## What this is good for

- Experimental streaming ETL pipelines writing to Apache Iceberg on K8s.
- Multi-tenant projects with strong tenant isolation (per-project FGA, per-run
  STS credentials, separate K8s namespaces).
- Greenfield setups where you want a K8s-native control plane with a browser UI,
  without running a full Airflow or Prefect cluster.
- Component development using a thin Go SDK without direct S3 access.

## What this is not good for (v0.1)

- Production-critical workloads. This is a 0.x release; APIs and CRD shapes
  will change between minor versions.
- Pipelines requiring sub-second SLAs. Pod scheduling + DG sidecar boot adds
  seconds of latency per stage.
- Non-Kubernetes deployments. The Helm chart is the only supported install
  surface.
- EKS or AKS deployments. Only GKE is validated for v0.1.
- Incremental processing beyond time windows. A read returns the whole table or
  the rows of a time window; nothing remembers what an earlier run read.
