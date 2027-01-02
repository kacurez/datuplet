# Known Limitations

Known limitations for the v0.1 experimental release. These are acknowledged
trade-offs, not oversights. Items marked "follow-up" are expected to improve in
later releases.

---

## Infrastructure

**Postgres and the object store are yours.** The chart installs neither, so
backups, high availability and upgrades of both are outside it. Back up the
`lakekeeper-postgres-encryption` Secret with the Lakekeeper database: without it
the stored warehouse credentials cannot be read. The Iceberg parquet files in
S3/GCS are independently durable.

**Single-replica defaults.** pipeline-observer runs at 1 replica. `pipeline-api`
defaults to 2 replicas (HTTP-only, stateless). A leader-elected observer is
follow-up work.

**Postgres authentication and TLS are what the URL can carry.** Each consumer
gets one connection URL. The chart mounts no CA or client certificate, so client
certificates are not supported and a private CA cannot be added for
`sslmode=verify-ca` / `verify-full`. There is no OIDC-based database auth.

## Development bundle

`datuplet-dev` is for development only: fixed Postgres passwords, one instance,
no TLS, no backups.

**A narrow window at the first Postgres start.** If the Postgres container is
killed after the image created the data directory but before it wrote
`pg_hba.conf`'s rules for other hosts, later starts skip initialization. The pod
can then become Ready (its checks connect over `127.0.0.1`) while refusing other
pods with `no pg_hba.conf entry`. Fix: delete the volume claim
`data-datuplet-dev-postgres-0` and the pod, so the database is created again.

## Registration

**Credentials are command arguments in exec mode.** `register.sh` (default
`--mode exec`) passes the admin password and S3 keys as `kubectl exec` arguments,
visible in the local process list and in the API server's exec request. Reading
them from stdin is not implemented. `--mode job` keeps them out of Job specs.

**GCS service-account keys are not copied for you.** `--gcs-sa-key-file` is passed
through to the command running in the cluster, so it names a path inside the
pipeline-api pod, not a local file. In exec mode, copy the key to that path in
every pipeline-api pod first
([warehouse-setup.md](warehouse-setup.md#mode-b--static-service-account-key-works-anywhere)).
Job mode has no way to provide the file.

**S3 warehouses always use STS-vended credentials.** `register.sh` refuses
`--no-sts` for S3: `attach-warehouse`, which registers the project's warehouse,
turns STS on whatever it is told. The flag works for GCS with a
service-account key.

## Installation

**No upgrade path from the four-chart layout.** Install fresh.

**External OpenFGA / Lakekeeper and NetworkPolicy rules are template-tested
only.** CI runs the all-bundled layout with the development bundle on kind; it
does not run against an external OpenFGA or Lakekeeper, and does not prove the
egress rules on an enforcing CNI.

**A never-ready OpenFGA ends in a Helm timeout.** The Lakekeeper migration Job
waits for OpenFGA for at most 600 s per attempt and is retried, so the install
fails at Helm's timeout rather than with a clear Job failure.

## Operations

**Secret rotation requires manual steps.** The signing key, app-worker tokens and
OpenFGA API key are generated once by the keygen hook. Rotating one means
`kubectl delete secret <name>`, `helm upgrade`, and restarting the pods that use
it. No rotation subcommand exists today.

**Admin password rotation.** `register.sh` does not change the password of an
existing user. No rotation flow exists in v0.1.

**No alerting or observability templates.** No `ServiceMonitor` or `PrometheusRule`
templates ship with the charts. Recommended manual alert:
`pipelineapi_observer_lag_seconds > 300` for 5 minutes (observer is behind).

**runtimeDefaults.tolerations on a live cluster.** Operators changing
`runtimeDefaults.tolerations` after the operator is already running must delete
any Pending per-run Pods (PipelineRun components) so the
operator rebuilds them with the new tolerations. K8s Pods are immutable; the
operator doesn't re-template in-place. See RFC 019 §12.6 R1.

---

## GCS

## GCS inline-commit transaction TTL ceiling

`pkg/datupleticeio/`'s `loadTableRefresh` (the default refresh strategy)
is currently an unimplemented stub — the factory's vended OAuth bearer
expires after the lakekeeper-issued TTL (~15 min default; ~1 hour on
some warehouses) and any in-flight inline commit transaction (in the DG
sidecar) that exceeds that window fails with `loadTableRefresh: caller
did not inject a refresh closure`. RFC 019 §4.5.3 describes the planned
wiring; v0.2 ships the latent code path with a hard-error stub. Typical
inline commit transactions complete in seconds to a few minutes, so the
ceiling is rarely hit in practice. Sufficiently large commits
(e.g., ReplaceDataFiles on a 100GB+ partition) may exceed the window —
in which case the run must be retried with a smaller batch.

**GCS audit attribution.** Lakekeeper vends GCS tokens scoped to the per-table
prefix (via Credential Access Boundaries). However, GCP Cloud Audit Logs record
the *GSA* (Lakekeeper's Google service account) as the actor, not the Datuplet
run-id. Per-run attribution requires a two-log join (Lakekeeper audit log + GCP
audit log, joined on timestamp + table prefix). RFC 019 §5.3 describes the
procedure.

Additionally, querying GCS audit logs requires `roles/logging.viewer` (or
broader) on the GCP project. The lakekeeper GSA's IAM role does NOT include
this — operators need a separate log-reader SA (or to grant the role explicitly
to a human/automation account) to retrieve audit entries.

---

## Upgrade

**Upgrade support statement (0.x).** There is no in-place upgrade path to
this release: it is installed fresh (one chart, Lakekeeper v0.15.3, OpenFGA
v1.22.1, Lakekeeper's own model 4.15). Upgrades are forward-only: `upgrade.sh`
uses no `--atomic` and there is no rollback path for hook Jobs, CRD
applies, or DB migrations — recovery is fix-and-re-run. See
[docs/dependency-upgrades.md](dependency-upgrades.md) for the per-dependency
upgrade checklist.

**Snapshot before upgrades.** Back up your Postgres databases before an upgrade;
the charts configure no backups.

---

## Chart structure

**One install per cluster.** The built-in ComponentDefinitions (and the CRDs) are
cluster-scoped, so a second install would collide with the first one's.

**Reaper ServiceAccount is shared with pipeline-api.** The reaper CronJob uses
pipeline-api's ServiceAccount, which has broader verbs than the reaper needs. A
dedicated narrower ServiceAccount is follow-up work.

**Chart-values write access ≈ operator-level cluster access.** Anyone who can
modify `runtimeDefaults.tolerations` (or any other chart value injected as an
env var on the operator) can schedule pods onto nodes that the operator's regular
RBAC wouldn't normally permit. Treat helm-chart-values write access with the
same scrutiny as ClusterRoleBinding write access.

---

## Observer

**Status DB lag on observer failure.** The observer runs at exactly 1 replica.
If the observer Pod is down, the UI shows stale run-phase data until it recovers.
Actual pipeline execution continues; only status reporting is affected. Recommended
alert: `pipelineapi_observer_lag_seconds > 300` for 5 minutes.

**`runAsNonRoot` not set on observer.** The alpine base image runs as root by
default. Defense-in-depth via `capabilities.drop: [ALL]`, `allowPrivilegeEscalation:
false`, and `seccompProfile: RuntimeDefault` applies. A `USER` directive is
follow-up work.

---

## Authorization

**A run can write to every table in its own warehouse.** Run grants are per
warehouse, so a run can commit to and overwrite files of any table there,
declared in its pipeline or not.

**Revocation does not recall storage credentials.** Credentials Lakekeeper
already vended stay valid until they expire. Cancel stops the pods.

**A finished run's cleanup record lives until its pods are gone.** The reaper
revokes its access on its next tick (5 minutes), but the final sweep waits for
the pods, which component Jobs keep for 1 hour.

**Lakekeeper v0.15.3 is not verified end to end.** The e2e suite has not been
run on a cluster for this change, and neither GCS (either credential type) nor
AWS S3 has been tried with v0.15.3.

---

## Pipeline operator + inline commits

**Cold-start tables fail.** Tables not yet registered in Lakekeeper fail with
"table not found in catalog" on first read. The Data Gateway creates tables on
first write via `LoadOrCreate`, so this path is rare in practice. Creating tables
at inline-commit time (in the DG sidecar's commit pool) rather than at write
time is follow-up work.

---

## Data Gateway data plane (pure Go, iceberg-go v0.7.0)

**GCS is unverified on the Go data plane.** Writes and reads go through
`pkg/datupleticeio`'s `gs://` factory with vended OAuth tokens. There is no GCS
environment in CI; prove it on GKE before relying on it.

**Gateway rejects undeclared tables.** A component that reads a table its
`inputs` do not cover, or writes one its `outputs` do not cover, gets
PermissionDenied and the run fails. An entry covers its `table`, or every table
of its `bucket`.

**The default write mode is `replace`.** An output without `write.mode` replaces
the table's data on every run. Set `write: {mode: append}` to accumulate.

**Only `replace` changes the partitioning or sort order of an existing table.**
Its commit changes the table and replaces the files in one step. Under `append`
and `replace_partitions` a `partitionBy` or `clusterBy` that differs from the
table's fails the write with an error naming both. A removed `clusterBy` leaves
the table's sort order, and the gateway keeps sorting by it if `clusterBy` could declare it (otherwise it writes unsorted files). An output without `partitionBy` takes the
table's, so removing `partitionBy` does not unpartition a table; drop it, or
declare only a `void` field. A format version 1 table keeps its old fields, so
`replace` refuses to change it too.

**`clusterBy` sorts per write buffer, not globally.** Ranges from different
buffers and files overlap, and compaction does not sort. At most half of the
partition buffer budget (128 MiB by default) is sorted at a time, whatever
`gateway.bufferSize` says. `decimal`, `uuid`, `time`, `variant` and nested
columns cannot be cluster columns.

**The chart's pipeline policy does not cap `gateway.bufferSize` or
`gateway.rowGroupSize`.** `pipelinePolicy.gateway` limits `chunkSize` and
`targetFileSize` only; these two have the fixed bounds of
[pipeline-api.md](pipeline-api.md#output-clustering-clusterby).

**Iceberg v3 is the default for new tables.** The gateway creates every new
table as format-version 3, and Lakekeeper warehouses default to v3. Existing v2
tables are loaded and written as they are. v3 readers see deletion vectors as
deletes: only the file a deletion vector applies to is decoded, and the other
files stay raw (M5c below concerns position-delete files, not deletion vectors).

**Partitioned v3 commits need `commit.retry.num-retries` of 0.** The gateway
assigns each file's `first_row_id` itself; iceberg-go's internal commit retry
would not re-base those values and row-id ranges could overlap. Gateway-created
tables set the property to 0. A partitioned v3 table with a larger value fails
the writer at resolve with InvalidArgument, and a value set between resolve and
commit fails the commit (FailedApplication, not retried). Set it back to 0.

**VARIANT columns.** Declare them with `type: variant` in the output `columns`
(see [pipeline-api.md](pipeline-api.md#raw-json-into-variant)).
- Stored unshredded, v3 tables only, and not usable as a partition source. The
  column has no column metrics (iceberg-go `AddFiles` skips variant stats).
- Text input (a column the component sends as string, or CSV) is parsed as one
  strict JSON value. A bare `null` becomes SQL NULL; a quoted `"null"` is
  stored as the variant string "null". CSV null tokens (for example `""`, `NA`,
  `null`, `\N`; configurable) become SQL NULL. An encoded variant null arriving
  as Arrow/Parquet stays a variant null.
- JSON/JSONL (JSON-native) input stores each value as it is: a JSON `null`
  becomes SQL NULL, strings stay variant strings (`"42"` and `"null"` stay
  strings), and numbers, booleans, objects and arrays keep their JSON values.
- Integer and decimal literals keep their exact value up to 38 significant
  digits; more than 38 significant or fractional digits fails the write naming
  the row and column. Exponent literals (`1.5e300`) are stored as double and can
  lose precision; `-0.0` loses its sign.
- JSON decoding keeps exact number text, so nested JSON in a *string* column
  also keeps `1.0` as `1.0` and large integers exact.
- If a concurrent create gives the table a variant column this writer did not
  declare, the write fails with InvalidArgument / HTTP 400 naming the column.
  Declare the column (or re-`OpenWriter`).
- Reads render a variant as JSON text (Arrow IPC, CSV) or embedded JSON (JSON,
  JSONL); `FORMAT_PARQUET` returns a real VARIANT. Empty arrays and objects
  render exactly in the text formats.
- Queries return a clear error for a top-level VARIANT or JSON result column;
  use `col::JSON::VARCHAR` for VARIANT, `col::VARCHAR` for JSON. Nested ones (`STRUCT(a VARIANT)`, `VARIANT[]`,
  `JSON[]`) still get the driver's opaque error or `map[...]` text. Storage
  preview does the cast itself and loads the table schema first, so a missing
  table is a 404.

**Open partition files cost memory.** A partitioned table writer keeps up to
`DATUPLET_GATEWAY_MAX_OPEN_PARTITIONS` files open (default 16, 1-1024). Without
a limit each open file buffers a full row group (measured ~82 MiB per file:
`bucket[8]` peaked at 1 174 MiB against 517 MiB unpartitioned). The open files
of one writer therefore share a row-group budget,
`DATUPLET_GATEWAY_PARTITION_BUFFER_BYTES` (default 256 MiB, 16 MiB-8 GiB):
a file ends its row group early once it holds its share of the budget, and the
largest one does while the sum is over it, so row groups get smaller as more
files are open. The budget counts encoded pages only (not encoder state,
dictionaries or upload buffers, at least 5 MiB per open S3 upload), so it is a
flush trigger, not a hard memory bound. Unpartitioned writers are unaffected.

**High partition cardinality makes many small files.** When a batch spreads
over more distinct tuples than the open-file cap, the writer finishes the least
recently written file early (one warning per writer). Every tuple then becomes
its own small file and the commit reads one footer per file: `bucket[200]` over
the same data wrote 48 324 files of ~41 rows in 532 s, 43 s of it commit. A
writer that ends with more than 4 files per distinct tuple logs a summary
warning. Cluster (sort) the input by the partition column(s) or use a coarser
transform; raising the cap only helps while the pod has memory for it.

**Partition paths are limited to 1 024-byte object keys.** An identity value
is URL-escaped into the file path. A key over S3's 1 024-byte limit fails the
write with an error naming the partition field; it is never truncated.

**External data files are unsupported.** `external_files` fails the writer with
`external data files are not supported`.

**No `files.json` breadcrumb.** The per-table `files.json`, `_schema-*.json` and
`_manifest-*.json` objects are no longer written; commits are inline and carry
the audit properties in the snapshot summary. Tooling that listed them must read
the snapshot instead.

**The tables of a component do not change at the same moment.** `Commit` makes one
snapshot per table, so a reader can see some of the tables before and others after
the commit. But they all change in the end: the commit is recorded at pipeline-api
first, and when a run dies or fails in the middle, its retry or the pipeline's
next run finishes the commit before it does anything else. Until then the tables
stay as they are; cancelling the run does not undo the recorded commit.

**A recorded commit can become impossible.** When a table of it was dropped,
recreated or got another layout or schema before the commit was finished, or a data file is
gone, the component's runs fail with `FailedUser` until an operator drops the
commit. Tables that were already committed keep their new data.

**A lost data file is not always recognised.** On S3 neither a 404 nor a 403,
which S3 can answer instead, proves that a data file is lost. The gateway then
lists the file with the same credentials, and blocks the commit only if it gets
the complete listing of that name, to the last page, without the file. The
answers must name the bucket and the prefix and carry `KeyCount` and
`IsTruncated`. If the listing is denied, for example because the role behind the
warehouse lacks `s3:ListBucket`, fails or is not such an answer, and for any 403
from GCS, the gateway cannot tell: the commit is not blocked, and each run fails
on it with the storage's error. Fix the permission or the store, or abandon the
commit. `expire_snapshots` and `delete_orphan_files` use the same check before
they count a file that they failed to delete as gone.

**The object store must list what was just written.** The check above trusts the
listing, and its verdict is permanent. The store must give strong
read-after-write consistency for LIST, as AWS S3, GCS, MinIO and RustFS do. On a
store with delayed listings, a file that exists but could not be read could be
judged missing and its commit blocked for good. Datuplet does not detect such a
store ([requirement](warehouse-setup.md#part-1--s3-bucket-preparation)).

**An unfinished commit pauses cleanup of its tables.** The gateway knows that a
table already has a commit from the key in the snapshot's summary, and the files
not committed yet are referenced by no snapshot. So `expire_snapshots` and
`delete_orphan_files` skip every table of an unfinished or blocked commit until
it is finished or abandoned. Only Datuplet's maintenance does this: expiry or
orphan cleanup by another engine or by the catalog can make the next run commit
the same data again, or fail for a missing file.

**One commit has a size limit.** One component can commit 1 000 tables in a run.
Over all of them it
can write 100 000 files with 400 000 partition values (files times partition
fields), and the record of them, mostly file names and partition values, can have
16 MiB. The write that passes a limit on files or bytes fails with a user error
that names it (too many tables fails the `Commit`): write fewer tables, files or
partitions in one run.

**A component that ends without `Commit` leaves orphan files.** Nothing is
committed before `Commit`, so a failed or cancelled component changes no table's
data (a table it was the first to write may exist, empty). The files it uploaded
stay in storage until the `delete_orphan_files` task of `iceberg-maintenance`
removes them.

**All writers of a table need the same `write.mode`.** They share one commit. A
second `OpenWriter` that reaches the table through an output entry with another
mode fails with a user error.

**`replace_partitions` does not empty partitions.** A partition the run writes
no rows to keeps its data, so rows deleted upstream stay until a `replace`.

**`replace_partitions` refuses a table with files under an older partition
spec.** Only another engine leaves such files. The commit fails with
`table has files under an older partition spec`; run a `replace` first.

**Replacing a v3 table with delete files needs `commit.retry.num-retries` 0.**
The gateway sets it on the tables it creates. On a table created by another
engine, whose delete files `replace` must remove, the commit fails with an
error naming the property.

**Raw passthrough falls back to decode for non-canonical types.** A data file is
served as-is only when its Parquet-derived Arrow schema equals the table's
current schema. Files with int8/int16/uint\*, ms/ns timestamps, or any schema
change since they were written are decoded and re-encoded: correct, but slower.

**Writer failure after rotation leaves orphans (R3b).** If a writer fails after
rotating, the files from its earlier rotations stay in storage as uncommitted
objects (as before). They are not referenced by any snapshot.

**Some types do not round-trip through iceberg-go v0.7.0 (R3c).** `AddFiles`
rejects nanosecond timestamps, and uint64 values above `MaxInt64` cannot be
read. The read failure surfaces when that chunk is served, not at `OpenReader`.

**A merge-on-read delete makes files decode that it does not touch (M5c).**
iceberg-go v0.7.0 matches a position-delete file that names no single data file
to the data files of its partition, or of an unpartitioned table, that have the
same or a lower sequence number and a path within its `file_path` bounds. Under
the default `truncate(16)` metrics those bounds usually cover all of them, so one
delete file sends every older data file there through the decoded path instead of
raw. Results stay correct; reads are slower. The workaround is the table property
`write.metadata.metrics.default=full`.

**Cancel-path abort is unbounded for non-S3 sinks (M4b).** On the
cancel-annotation path, aborting an open upload has no overall time bound for
non-S3 sinks. S3 aborts are bounded at 30 s each.

**Inputs are read with all their columns.** Selecting columns in the gateway
was measured and not built: 3 of 50 columns transferred 7% of the bytes but
took 2.9 times as long as passing the files through, with the object store on
the same host
([spike report](superpowers/specs/2027-01-02-column-projection-spike.md)).

**Empty `FORMAT_ARROW_IPC` reads return one zero-row batch.** The chunk is the
single last chunk, with the SDK wire schema.

---

## JWT handling

**The commit protocol accepts the same token as Lakekeeper.** pipeline-api's
`/internal/v1` routes and Lakekeeper both take the run token
(`aud=datuplet-catalog`); those routes have no audience of their own. Whatever
sees the token, Lakekeeper included, can drive the commit protocol for that run,
for example advance a checkpoint or block a commit.

**pipeline-api key rotation drops in-flight run tokens.** Run tokens carry a 24 h
`exp`. On a pipeline-api Deployment rollout, the signing key changes; any run token
signed by the previous key will fail validation at Data Gateway boot once the new
key takes effect. The `kid`-based JWKS client re-fetches once on a `kid` miss, but
key retention across restarts is not guaranteed in v0.1. Avoid rolling pipeline-api
during active runs.

**No NetworkPolicy restricting Data Gateway egress.** A compromised DG sidecar has
no cluster-level egress restriction. Adding a NetworkPolicy (allow only Lakekeeper +
pipeline-api + DNS) is recommended for production use.

---

## Ad-hoc SQL query

**BYO-local (`datuplet-query`) requires live pipeline-api connectivity.** The
CLI calls `POST /api/v1/query/token` on every invocation to mint a short-lived
query JWT. There is no offline mode — queries fail when pipeline-api is
unreachable. The feature is also operator-gated (`allowClientSideQuery: false`
by default); when the gate is off, the server returns 403 and the CLI refuses.

**BYO-local audit is mint-level only.** The server records `principal` +
timestamp when it issues a query JWT. The statement the CLI runs is never sent
to the server — no statement-level audit is available for off-cluster queries.
Lakekeeper's own access logs (storage-layer attribution) are the only downstream
record.

**Result caps are return-side, not scan-side.** The server's `max_rows` /
`max_bytes` caps limit the rows returned to the caller (`truncated: true`), not
the underlying DuckDB scan. The browser UI adds a separate client-side display
cap of 2 000 rows on top of the server cap. A capped result is a prefix of the
full answer; it may not be representative.

**`datuplet-query` is a separate binary from the root `datuplet` CLI.** It must
be built with `-tags duckdb_arrow` (CGO). The root `datuplet` binary is
duckdb-free. Install and version them independently.

**NetworkPolicy on the query-worker requires a policy-enforcing CNI.** The
query-worker's Kubernetes NetworkPolicy (allow egress only to lakekeeper + object
store + DNS) is enforced only when the cluster runs a policy-capable CNI such as
GKE Dataplane V2 or Calico. Clusters without such a CNI (e.g. a local OrbStack
dev cluster) do not enforce the policy — the query-worker has unrestricted egress
in those environments.

**Storage preview depends on the query service (RFC 025).** Table preview now
runs inside the query-worker sandbox instead of pipeline-api reading parquet
in-process. The query service is on by default (`queryWorker.enabled: true`);
when disabled, `GET .../preview` returns `501 {"kind":"query_disabled"}` and the
UI shows an "enable the query service" hint.

**Preview column types are DuckDB type names, not Iceberg/Arrow names (RFC 025
v3 change).** A column that previously showed `utf8`/`int64` now shows
`VARCHAR`/`INTEGER` — the type strings come from the query-worker's DuckDB
result schema, not iceberg-go's Arrow schema.

**Wide-table preview errors instead of trimming columns (RFC 025).** The old
in-process path silently dropped trailing columns when a row exceeded the
preview byte cap. The query-worker never trims: a table whose schema exceeds the
cap returns `413 {"kind":"result_too_large"}` ("table too wide to preview")
rather than a partial row.

**Info row/file counts come from the snapshot summary (RFC 025).** The Info tab's
`row_count` and `data_file_count` are read from the current snapshot's
`total-records` / `total-data-files` summary properties instead of an in-process
manifest walk. A table written by a foreign writer that omits those properties
reports `null` for both (the UI renders "—"); the `data_files[]` list is no
longer returned.

**Async read-ahead shares `memory_limit`.** DuckDB 2.0 keeps multiple object-storage reads in flight; the read-ahead budget is bounded by the same `memory_limit` the worker sets, so read-ahead can make a wide scan reach `memory_limit` sooner than on 1.5. Because the locked engine cannot spill to disk, the query then fails (reported as a local-file-access policy error) rather than slowing down; raise the worker's memory limit for such scans. No separate knob is exposed.

**Statically linked `tpch`/`tpcds` are reachable post-lock.** DuckDB 2.0.0 links the benchmark generators into the engine (`dbgen`, `dsdgen`, `tpch_queries()`, `tpcds_queries()`). The generators write into the CURRENT catalog, which is the attached lakekeeper catalog; because it is attached read-only, `CALL dbgen()` / `dsdgen()` against it fail before any catalog write request (binding may still read catalog metadata). Aimed at the in-memory `memory` catalog they still generate data in RAM, bounded by `memory_limit` and the request timeout; a statically linked extension has no runtime off-switch. `TestStaticallyLinkedExtensions` pins the exact set of statically linked extensions that `duckdb_extensions()` lists, and `TestLockdownDenyAttachedReadOnly` proves the refusal. That pin cannot see everything `libduckdb` links: v0.20000.0 links and registers nine components, and the two capability-style ones, `duckdb_httplib` and `duckdb_loadable_extensions`, are never listed by `duckdb_extensions()` and no API exposes them, so a change to them on a bindings bump goes unnoticed by the test.

**A refused `iceberg_rewrite_data_files` can leave orphan files.** The engine's read-only catalog proxy refuses the commit, so table state never changes, but the extension writes manifests and a manifest list before committing and does not delete them on failure. For a principal with read-write vended credentials (editor and above) a rewrite attempt therefore leaves unreferenced metadata files in the table's storage prefix; a viewer's read-only credentials cannot write them.

---

## Pipeline config (schema-first, RFC 027)

**`read.mode: new` sees appended rows only.** An update or delete in the input is
not an increment: it is a rewrite, which fails the run or, with `onRewrite:
rebuild`, makes it read everything again
([incremental.md](incremental.md#only-new-rows-readmode-new)). So does the expiry
of the snapshot the component last read. An `upsert` into the input is a rewrite
too.

**`upsert` has limits** ([incremental.md](incremental.md#upsert)):

- The keys of a run are held in gateway memory (512 MiB at most), and with
  `strategy: equality_delete` a run is
  refused when the table's pending deletes plus its keys would pass
  `gateway.maxPendingDeleteKeys` (2 million, the most unless the operator raises
  `gatewayLimits.maxPendingDeleteKeys`), even into an empty table. Load more than
  that with `replace`.
- `strategy: copy_on_write` rewrites whole files for one changed row, inside the
  commit. A rewrite that takes longer than 30 minutes, or than
  `gatewayLimits.commitTimeout` if that is more, fails, and so does every
  later run that carries the commit out, until the operator raises the timeout.
  Rewritten files that a repeated attempt does not use stay behind until orphan
  cleanup, as do the files with the run's keys. In a table of format version 3
  rewritten files keep the row lineage in columns of their own, so the gateway
  decodes them instead of passing them through.
- With `equality_delete` and without compaction, deletes pile up: reads get
  slower, then upserts are refused. The validator only sees the pipeline being
  validated.
- Row counts from snapshot metadata include rows replaced by `equality_delete`
  until compaction.
- A key column cannot be a float, decimal, binary or nested type.
- Other engines must support Iceberg equality deletes to read a table upserted by
  `equality_delete` correctly.

**A component with a `read.mode: new` input must own its `append` outputs.** A
rebuild or a full refresh replaces them, which loses rows of any other writer.
The same goes for a full refresh of a component that keeps state, such as an
extractor with a cursor. Validation rejects a second writer only within the
pipeline, and only for a component with a `new` input. For the others the gateway
refuses the replace if the output's snapshots show one, but not if
those snapshots have expired or if the other commit lands at the same moment
([incremental.md](incremental.md#only-new-rows-readmode-new)).

**`window` with `append` writes the whole window again on every run.** A 7-day
window that runs daily appends each row about seven times. With `replace` the
output holds only the current window. `replace_partitions` replaces just the
partitions a run writes, but the component must write them whole
([pipeline-api.md](pipeline-api.md#inputs-and-outputs)).

**A window never returns rows whose column is null,** and it only filters on
top-level `date`, `timestamp` and `timestamptz` columns.

**The old `inputs`/`outputs` shape is rejected, with no migration shim.** Stored
pipelines in the old shape have to be rewritten as entry lists
([pipeline-api.md](pipeline-api.md#inputs-and-outputs)).

**PUT is last-write-wins.** There is no optimistic concurrency control (no
ETag / version check) on `PUT /api/v1/projects/{pid}/pipelines/{name}`. Two
concurrent editors saving the same pipeline silently overwrite each other —
the second write wins with no conflict signal. Out of scope for this RFC.

**Component-internal semantic invariants fail at runtime, not at PUT/validate.**
Schema validation (the Form Subset, see [docs/components.md](components.md))
deliberately excludes `oneOf`/`if`-`then`-`else`, so invariants like
data-generator's "exactly one of `random`/`literal`" cannot be expressed in
`schema.json` and are not caught by `PUT` or `POST .../validate`. A pipeline
that passes validation can still fail at run time with `FailedUser` and a
`DUPLET_STATUS_MESSAGE:`-prefixed explanation from the component itself.

**Legacy Kubernetes CR envelope format is rejected, with no migration shim.**
Datuplet is a POC/greenfield project: a pipeline body carrying a top-level
`apiVersion`, `kind`, or `metadata` key (the pre-RFC-027 format) fails strict
decoding with a pointed finding. There is no server-side conversion path —
see the "RFC 027 upgrade notes" section below for the manual conversion.

---

## RFC 027 upgrade notes

Upgrading to the release that ships schema-first pipeline config (RFC 027) is
**destructive** for stored pipelines and run history. Read this before
upgrading.

- **Migration 012 truncates the `pipelines` table** (`TRUNCATE pipelines
  CASCADE`) as part of retyping the stored column from a YAML-text blob to a
  canonical `doc jsonb`. There is no conversion code — every stored pipeline
  is dropped. **`runs.pipeline_id` references `pipelines(id) ON DELETE
  CASCADE`, so run history is wiped too.** Take a `pg_dump` first if you care
  about either.
- **Cancel active runs before upgrading.** The migration does not touch the
  Kubernetes side: any in-flight `PipelineRun` CRs/Jobs survive the DB reset
  as inert cluster objects (Postgres no longer has a matching row). The
  reaper CronJob eventually sweeps them, but cancelling first
  avoids a window of orphaned, unobservable runs.
- **API field rename: `yaml` → `doc`.** `GET .../pipelines/{name}` returns
  `{"id","name","doc","created_at","updated_at"}` instead of the old
  `{"id","name","yaml",...}` shape. This is a breaking API change with no
  version negotiation — any script/integration reading the old `yaml` field
  needs updating in lockstep with the upgrade.
- **Legacy envelope bodies are rejected**, not converted. A stored or
  submitted pipeline in the old Kubernetes-CR-envelope shape
  (`apiVersion`/`kind`/`metadata`/`spec`) fails strict decoding with a
  pointed finding. Manual conversion (mechanical, ~5 lines):

  ```diff
  -apiVersion: datuplet.io/v1
  -kind: Pipeline
  -metadata:
  -  name: my-pipeline
  -spec:
  +name: my-pipeline
     stages:
       - name: extract
         components: [...]
  ```

  i.e. delete `apiVersion`/`kind`, hoist `metadata.name` to top-level `name`,
  and hoist everything under `spec:` to the top level.
- **No automated backout.** Rolling back means redeploying the previous
  chart version and restoring the pre-upgrade `pg_dump` — there is no
  `down` migration for 012, and `upgrade.sh` runs with no `--atomic` flag
  (see "Upgrade support statement" above).

---

## User apps (RFC 028)

**Project-wide read grant, not row-scoped (spec §5.4).** An app's synthetic
identity gets an FGA `viewer` (read-only) tuple on the **whole project** —
there is no per-namespace/per-table scoping in v1. "Install an app and hand
out its viewer tokens" is equivalent to "expose anything that app's queries
can read from this project." Per-app scoped grants (per-namespace/table FGA
tuples) are follow-up work.

**Promote is eventually consistent across replicas.** app-worker replicas
cache slug→version resolution for up to ≤15 s, so different replicas may
briefly serve different versions after a promote/rollback. Versions are
immutable and any version is safe to serve, so the window is cosmetic, not a
correctness risk — but a viewer refreshing during that window can observe
the old version.

**The chart's `/apps` Ingress is off by default, and `/apps` must be routed onto
the SAME host as `/ui`.** `charts/datuplet` ships an optional Ingress for `/apps`
only (`appWorker.ingress.enabled`, default `false`; requires
`appWorker.ingress.host`;
`charts/datuplet/templates/app-worker/ingress.yaml`). It renders none for `/ui`
or `/api`: front those with your own Ingress + TLS. The shared host is
load-bearing, not cosmetic:

- The management UI's draft-preview iframe (`/ui/apps/<name>` embedding
  `/apps/{pid}/{name}@draft`) renders only same-origin — the app shell's CSP
  ships `frame-ancestors 'self'`, which the browser evaluates against the
  *embedding* page's origin. If `/apps` sits on a different host than `/ui`,
  the browser blocks the iframe outright.
- That draft preview authenticates with the viewer's **existing platform
  session cookie** (no viewer token involved) — a cookie is only sent to the
  host it was set for. A separate `/apps` host would never receive it.
- The viewer session cookie the `?token=` exchange sets is `Path`-scoped
  (`Path=/apps/{pid}/{name}`), which only disambiguates paths **within one
  host** — it provides no cross-host isolation by itself.

Front both `/ui/*` and `/apps/*` with one Ingress/reverse-proxy on one
hostname. `appWorker.trustedProxies` / `.trustedProxyHops` (`values.yaml`)
tell app-worker which hop to trust for the real client IP once you do — both
are empty by default because the trustworthy CIDR space is unknowable at
chart-authoring time. A dedicated `apps.<domain>` for origin-level isolation
from `/ui` is documented as an optional future hardening, not the v1
default.

**No writebacks, no Python authoring, no SSO at the viewer edge yet.** v1
apps are read-only (a modal may set a param and re-render, never a
side-effectful submit); the guest runtime is JS-only (QuickJS — no
Python/WASM-Python runtime); viewer authentication is opaque bearer tokens
only (no SAML/OIDC login for viewers — an app's *authors* already
authenticate with the normal platform session/api-token). All three are
named future work in the design spec (§10), not oversights.

---

## Table compaction

- **No storage reclaim by compaction alone.** Compaction adds a `replace`
  snapshot; the old files stay in the bucket until the `expire_snapshots` task of
  the `iceberg-maintenance` component removes the snapshots that reference them
  (see [Table maintenance](#table-maintenance)).
- **Sidecar memory.** The gateway sidecar has no resource limits. The spike
  measured a peak of about 1357 MiB (1.38 GiB process max RSS) on a skewed
  input: one 90 MiB ZSTD file that decodes to about 1.25 GiB, among small
  files. Expect peak memory of roughly the largest candidate file's decoded
  size plus about 100 MiB. Lowering the writer batch buffer (463 MiB on the same
  input) is a follow-up.
- **Vended-credential TTL.** A compaction runs on credentials vended once. It is
  bounded only by `max_input_files` (default 2000); there is no TTL-based
  cutoff in v1.
- **Orphaned files.** A crash, a cancel, or an unknown commit outcome can leave
  written Parquet files unreferenced; they are kept rather than risk deleting
  committed data. The `delete_orphan_files` task of `iceberg-maintenance`
  removes them (see [Table maintenance](#table-maintenance)).
- **Duplicate work.** A concurrent commit that removes a file the compaction is
  rewriting, or adds a delete file that could apply to one (a delete file of an
  unpartitioned spec always counts), makes the whole run end `SUPERSEDED`: a
  `replace`, or a `replace_partitions` of one partition it compacts. After
  appends and changes to other partitions the compaction re-stages and commits.
  A compaction planned before a snapshot expiry or a rollback also ends
  `SUPERSEDED` when its snapshot is cut off from the current history; the gateway
  log gives the reason, and the next compaction does the work. The `409 compaction_running` gate covers
  on-demand runs only; a pipeline-stage compactor is not serialised against
  other runs of the same table.
- **Mixed row lineage.** Compacting files with mixed row lineage drops the
  `_row_id` column.
- **v3 tables.** Compacted files materialize the lineage columns, so they are
  served decoded rather than raw: reads are correct but slower.
- **Deletes.** Data files that delete files apply to are rewritten whatever their
  size, and the same commit removes the delete files that no data file needs any
  more: equality deletes, and the position-delete files and deletion vectors that
  only other engines write. It leaves a deletion vector that names no data file,
  and every position delete and vector of a manifest that has an entry without
  a sequence number, which the library cannot rewrite. A position-delete file stays until every data file it
  matches is rewritten (M5c above), which can take several runs on a table with
  more than `max_input_files` of them. The number removed is only in the gateway
  log (`deletes_removed=`). An upsert of rows that a running compaction rewrites
  makes the compaction end `SUPERSEDED`.
- **Preview.** A preview whose only stage is a compactor ends `FailedUser`
  ("table not found"), because preview redirects outputs to empty scratch
  namespaces.

---

## Table maintenance

`iceberg-maintenance` (rewrite manifests, expire snapshots, delete orphan files)
deletes data permanently, so its safety rests on these assumptions.

- **25 h assumption.** Orphan deletion needs `older_than_hours >= 25` and expiry
  `>= 24`, on the assumption that no writer holds a snapshot or an uncommitted
  file for longer than a pipeline run (run tokens last 24 h). This covers
  pipeline runs only. Catalog tokens from `datuplet login` last up to 30 days and
  foreign writers (other engines writing the same table) are not protected.
- **Retention drift.** Retention comes from the stage config, not from Iceberg
  table properties (`history.expire.*` are not read). Two pipelines maintaining
  one table with different values: the last run wins. Table-level retention is a
  follow-up.
- **Unauthenticated gateway port.** The gateway's `:50051` is unauthenticated and
  run pods have no NetworkPolicy (pre-existing). The maintenance RPCs are gated
  by the gateway's `table_maintenance` flag, which the controller sets only for
  the `iceberg-maintenance` component, but a pod that can reach another stage's
  gateway port is not otherwise stopped.
- **Concurrent maintenance stages.** Two maintenance stages on one table can
  conflict; the loser ends `>=20` (FailedApplication) and is safe to re-run.
- **Skewed writer clock.** Snapshot commit times that are not monotone (a writer
  with a skewed clock) can make iceberg-go expire a snapshot that the
  reader-protection keep set retains; the keep-set guard then refuses the whole
  expiry (exit 1) and nothing is committed. The same happens when another engine
  wrote per-ref retention that overrides the call options.
- **`rewrite_manifests` dry run.** It writes temporary manifests and then
  deletes them, so a dry run is not read-only.
- **Operator IAM (S3).** Grant the Lakekeeper STS role `s3:DeleteObject` and
  `s3:ListBucket` on the warehouse prefix. The vended policy limits
  `ListBucket` to the table's prefix. Tested on S3-compatible stores, not on AWS.
- **GCS.** Deletion and listing rely on the documented downscoped
  `roles/storage.objectUser` token; documented, not live-verified.

## Previews

- **Input reads are not capped.** `row_limit` caps what components write per
  output table; inputs read from real tables are read as the pipeline declares
  them, so a preview over a large table with `read.mode: all` costs a full read.
- **`append` vs `replace` is not observable** in a preview: scratch tables
  start empty.
- **Log tails are short-lived.** A failed component's `log_tail` /
  `gateway_log_tail` exist only while the stage's Job pods exist, up to 1 h after it finishes;
  after that they are `null` with a warning. A component that timed out keeps
  its last log line in its `message`.
- **Cancel discards the running stage's output.** Tables committed by earlier
  stages stay until the preview's TTL.
- **Row samples need the query worker.** Without it, `sample` is `null` and the
  document carries the warning `samples unavailable: query service disabled`.
- **Scratch namespaces are visible to project members.** `pv-<id8>-<bucket>`
  namespaces show up in `datuplet storage tables` and the storage UI for
  anyone with access to the project until the preview is deleted or swept.
- **Stuck previews are retried every 5 minutes.** A preview whose pods cannot
  be removed (e.g. after node loss) is retried every 5 minutes and does not
  block cleanup of others.
- **First read can be slow.** The first `GET` after a preview ends assembles the
  result (up to ~30 s per table).

---

## http-json-extractor

**Late-arriving fields are dropped when neither `fields` nor a declared
column mapping is set (Arrow-IPC output).** Still true in both schema-typing
modes (`schema_inference: typed`, the default, and `schema_inference:
strings`): without an explicit `fields` projection or an
`columns` mapping on the output entry, the output schema is the sorted union of
top-level keys seen across the first 8192 records, fixed for the rest of the
run — the component never buffers the whole HTTP response. A field that
first appears in a later record is outside that fixed schema, so its value
is **not written** into the Arrow output, with a run-level WARN after
finish; the old buffer-everything path did include it. This is the
deliberate cost of bounded memory, not a bug.

Mitigation: the run logs one `WARN` naming the dropped field(s) — capped at
64 distinct names, though the affected-record count is always exact — via
the sink's `UnknownKeys()`. If the response's shape is not uniform within its
first 8192 records (e.g. optional fields that only start appearing later),
set `fields` explicitly (or declare `columns`) so every
column you need is guaranteed from record one, instead of relying on schema
inference. See [docs/components.md](components.md#http-json-extractor).

**A later type violation fails the run (typed inference and declared
columns only).** Once a column's Arrow type is fixed — by first-batch
inference under the default `schema_inference: typed`, or by an
`columns` declaration — a later value that no longer fits
it (e.g. a numeric column followed later by a non-numeric string) fails the
run with exit code 1, naming the offending column; it is not coerced,
truncated, or silently dropped, and it is not the `strings` mode's escape
hatch working — this is a distinct failure mode. Mitigation: declare
`columns` with `string` for any column whose values are not
reliably one JSON kind, or set `schema_inference: strings` so every column
is a string unconditionally and no value can ever violate a numeric/boolean
type. See [docs/components.md](components.md#http-json-extractor).

**Tables created before 0.12.0 may carry a schema this component can no
longer produce.** Before 0.12.0 the component emitted untyped JSONL and the
**gateway** decided the schema, coercing date-like and numeric-looking
*strings* into `timestamptz` / `long` / `double` and marking a column
`required` whenever its sample contained no nulls
(`pkg/datagateway/schema/inference.go`). From 0.12.0 the component sends an
explicit Arrow schema, so no coercion happens: a JSON string stays a
`string`, integral numbers are always `Int64`, and every column is nullable.

Whether a legacy table is still writable depends on what that old inference
produced. Check with `datuplet storage schema <ns>.<table>`:

- **All columns `string` and nullable** → still writable via
  `schema_inference: strings`, or by declaring every column as `string`.
- **Any `timestamptz`/`date` column, any `required` column, or a numeric
  column fed from JSON strings** → not reproducible. `schema_inference:
  strings` reproduces the component's old *wire* output but not the coerced
  *table* schema, and the `columns` vocabulary has no
  timestamp/date type and no way to mark a column `required`. **Mitigation:
  write to a new table name, or delete the table
  (`datuplet storage delete <ns>.<table> --confirm <ns>.<table>`, or the UI's
  table page) and let the next run recreate it.**

The failure surfaces as an Iceberg schema error under both `append` and
`replace`, in the component's status message and the gateway sidecar log.

**A cursor can miss records that tie with the stored value.** The component
sends the largest `cursor.field` it has seen and leaves the filtering to the API.
If the API returns only records *strictly* greater, one that appears in the source
later with that same value is never fetched. If it returns greater *or equal*,
nothing is missed, but the records at that value are fetched and, under `append`,
written again on every run. A record that appears later with a smaller value, for
example a late update stamped in the past, is missed either way. Within one run,
`max_records` and `max_pages` never cut between records of the same value.

## Component state

**Keys cannot be deleted.** A component can set a key, also to `null`, but not
remove it. `datuplet pipeline state <pipeline> --component <c> --reset` clears
all of its state, together with its checkpoints. The commit of a full
refresh replaces the whole stored object with what that run set.

---

## Validated deployment targets

GKE is the only validated cloud target for v0.1. EKS and AKS quickstarts are
expected in a later release.
