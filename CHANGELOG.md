# Changelog

All notable changes to Datuplet are documented in this file. The format is
based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this
project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Changed (breaking)

- **One `datuplet` chart, installed as one Helm release.** It holds Datuplet's
  workloads, with OpenFGA and Lakekeeper as subcharts (on by default). There is
  **no upgrade path from the four-chart layout**: install fresh.
- **Postgres and the object store are prerequisites**, no longer installed by
  the chart. Each Postgres consumer needs its own database and one Secret, key
  `uri` (a full connection URL): `datuplet-pg-pipeline-api`, and, while they
  are bundled, `datuplet-pg-openfga` and `datuplet-pg-lakekeeper`. A
  pre-install check names a missing one.
- **Egress to the prerequisites is set in `networkPolicy.postgresEgress`,
  `objectStoreEgress` and `catalogEgress`.** `objectStoreEgress` is empty by
  default, so on a cluster that enforces NetworkPolicies ad-hoc queries cannot
  read data until you set it.
- `warehouse.lakekeeperUrl` is replaced by `external.lakekeeper.url`. Two combinations are supported: external OpenFGA
  with the bundled Lakekeeper (also set
  `lakekeeper.catalog.dbMigrations.extraInitContainers: []`), or both external.
- `scripts/install.sh` and `upgrade.sh`: `-f-app` is renamed to `-f-datuplet`;
  `-f-infra`, `-f-operators` and `-f-lakekeeper` are gone; `--with-dev-deps`
  installs the development Postgres and object store. On a namespace that has them,
  a run with values files and without that flag is refused.
- **New shape for `inputs` and `outputs` in the pipeline document.** Both are
  flat lists of entries: `table: <bucket>.<table>` or `bucket: <name>`, with
  `alias`, `write.mode`, `partitionBy` (`column`, `transform`) and `columns`.
  The CRD, gateway config and SDK use the same shape and names. The old shape
  is rejected with no migration; rewrite stored pipelines (see
  `docs/troubleshooting.md`).
- **The default write mode is now `replace`.** Appending needs
  `write: {mode: append}`.
- **`replace` with no rows empties the table.** It kept the old data before.
  `http-json-extractor` does this for an empty response. `replace` also removes
  the table's delete files.
- **Nothing is committed before the component calls `Commit`.** Tables used to
  be committed as their writers closed. A component that fails before `Commit`
  now changes no data. `Commit` makes one snapshot per table, with the files of
  all its writers, and fails without committing anything if a writer was not
  closed (open `append` writers used to be closed for the component) or lost a
  chunk. After `Commit` the gateway refuses further writes; all writers of a
  table need the same write mode. `TableCommitResult.snapshot_id` is now filled.
- **The Data Gateway records every commit at pipeline-api before it makes it**
  and calls pipeline-api when it starts, so component Pods must reach it. Data
  file names contain a random part per attempt, and snapshot summaries name the
  pipeline, the component, the write mode and the intent.
- **An unfinished commit is finished by the retry or by the pipeline's next run**,
  before it does anything else, and a component commits at most once per run: a Pod
  retried after its commit no longer appends the rows twice. It exits 0 with the
  status message `already committed`. Components end a failed `sdk.New` with the
  new `sdk.ExitStartError`.
- **The Data Gateway refuses reads and writes of tables no entry covers.**
- **`replace` changes an existing table's partitioning and sort order to the
  declared `partitionBy` and `clusterBy`**, in the same commit as the data. Under
  `append` a different `partitionBy` now fails the write; it was ignored with a
  warning.
- Existing clusters need `make k8s-reload-crds` (or the equivalent
  `kubectl apply` of the chart CRDs): helm does not upgrade CRDs.

### Added

- `charts/datuplet-dev`, **for development only**: one Postgres and one
  RustFS object store (in place of MinIO) with fixed passwords, their Secrets,
  and `values-for-datuplet.yaml` with the matching egress rules. `register.sh`
  reads the S3 credentials and the bucket from the Secret
  `datuplet-dev-object-store`, keys `accessKey`, `secretKey` and `bucket`.
- External OpenFGA and Lakekeeper: `openfga.enabled=false` /
  `lakekeeper.enabled=false` with `external.openfga.{httpUrl,grpcUrl}` and
  `external.lakekeeper.url`.
- `pipelineApi.signingKey.existingSecret` now takes effect.
- After `helm upgrade` or `helm rollback`, a `lakekeeper-restart` hook restarts
  the bundled Lakekeeper when the settings in its `lakekeeper-config` Secret
  changed.
- The chart's new `gatewayLimits` values (`upsertMaxKeys`,
  `maxPendingDeleteKeys`, `deletedKeyBytes`, `compactDeletedKeyBytes`,
  `commitTimeout`) set the limits of every Data Gateway; the chart refuses
  limits that contradict each other. `validate`, save and preview now refuse a
  document above the installation's key ceilings, for every user. A setting
  outside its fixed bounds is now a 400 with findings for non-superadmins, not
  a 403.
- The pipeline trigger page has a **Full refresh** checkbox, and the builder's
  warnings list is headed "1 warning" / "N warnings" instead of "Saved with
  warnings", which also showed after Validate.
- UI: `write.strategy` of an upsert output and `read.onRewrite` of a `new`
  input are under an "Advanced" disclosure on the entry, open when the value is
  not the default or a finding is about it.
- Docs: a new page, `docs/pipeline-patterns.md`, says which read and write
  modes to combine, with three new example pipelines (`api-cursor`,
  `incremental-new`, `incremental-merge`).
- Compaction now also removes position-delete files and deletion vectors
  (written by other engines) that no data file needs any more, not only
  equality deletes; so do `replace_partitions` and `copy_on_write` upserts.
- On GCS, the files a copy-on-write upsert rewrites are now created only if no
  object has their name, as on S3; a taken name fails the commit attempt, and a
  recovery writes under a new name.
- PR CI runs the UI unit tests (`node --test ui/product/lib/*.test.mjs`).

### Removed

- The charts `datuplet-operators`, `datuplet-infra`, `datuplet-app` and
  `datuplet-lakekeeper`, with the CloudNativePG operator.
- `outputs.defaultBucket`/`defaultWriteMode`, `inputs.tables`/`buckets`,
  `outputs.tables`/`buckets`, `logicalName`, `as`, `partitionSpec`, `since*`,
  `timestampColumn`, the `APPEND`/`FULL_LOAD` spellings,
  the chart values `pipelineApi.initAdmin.*` and `warehouse.*`, which no
  template read (give the admin account and the warehouse to `register.sh`),
  `outputs.processors` (the `drop` processor; use `sql-transform`), the gateway
  RPCs `GetSchema` and `GetSample`, the SDK options `WithIncrementalSince*` and
  `WithReadTransforms`, `DeltaInfo`, and the proto `TransformSpec`.

### Fixed

- **A commit whose data file is gone is blocked also when the store answers 403
  instead of 404 for it**, as S3 can for credentials that may not list the whole
  bucket. The commit was retried without end. The gateway now lists the file
  with the same credentials and blocks only when the listing does not have it.
  Snapshot expiry and orphan cleanup count such a file as deleted.
- **Endpoint URLs with credentials, a query or a fragment are refused** by the
  chart and by `register.sh`. The chart also refuses bundled OpenFGA settings it
  cannot work with.
- **Large table metadata no longer breaks gateway reads/writes (0.20.2,
  #55).** The Data Gateway truncated Lakekeeper's loadTable response at
  1 MiB when fetching vended credentials; tables with ~1,000+ snapshots
  failed with `catalogwriter: unmarshal response: unexpected end of JSON
  input`. The response is now stream-decoded (only `config` is kept in
  memory) with a 256 MiB cap that fails with an explicit "exceeds" error.
- **Query-worker external storage egress (0.20.1).** The app chart accepts
  opt-in `queryWorker.extraEgress` NetworkPolicy rules for GCS and external
  S3 endpoints. Defaults remain locked down; warehouse/GCS guides show
  explicit HTTPS and restricted endpoint examples and their security scope.

### Added

- **`write.mode: upsert`** with `write.key`: a row replaces the row with the same
  key, by Iceberg equality deletes or, with `write.strategy: copy_on_write`, by
  rewriting the files that have it. New `gateway.upsertMaxKeys` and
  `gateway.maxPendingDeleteKeys` settings (default 2 million), which can only
  lower the gateway's `DATUPLET_GATEWAY_UPSERT_MAX_KEYS` and
  `DATUPLET_GATEWAY_MAX_PENDING_DELETE_KEYS`. The pipeline
  builder edits the key and strategy.
- **Component state**: a JSON object of at most 64 KiB per pipeline and
  component, stored together with the commit. The SDK has `State` and
  `SetState`; `SetState` needs an explicit `write.mode` on every output. A full
  refresh starts from no state and replaces the `append` outputs of a component
  that had some; a preview stores nothing.
- **`cursor` option of `http-json-extractor`** (`field`, `param`, `initial`):
  each run asks the API only for records newer than the last committed run saw.
  With `max_records` or `max_pages` the records must come in ascending order.
- `make extractor-local` takes `WRITE_MODE` and `STATE_FILE`, to try state and
  cursors against the mock gateway.
- **Component checkpoints and `datuplet pipeline state`** (show, `--reset`,
  `--abandon`), with `…/pipelines/{name}/state` API routes and a read-only view
  in the UI. A commit that can no longer be made, such as after a table was
  dropped, is blocked until abandoned; cancelling a run does not undo a recorded
  commit. See `docs/incremental.md`.
- **`clusterBy` on table outputs** sets the table's sort order, and the gateway
  sorts each write buffer by it. `gateway.bufferSize` (bytes) and
  `gateway.rowGroupSize` now take effect; `rowGroupSize` counts rows, it was
  documented as bytes.
- **Pipeline builder fields** for `read.mode: window` and `new`, `clusterBy`,
  `gateway.bufferSize` and `gateway.rowGroupSize`.
- **`read.mode: window`** reads only the rows whose `column` is within `last`
  (`7d`, `36h`) of the run's trigger time.
- **`read.mode: new`** reads only the rows added to the input since the
  component's last successful run. `read.onRewrite` says what happens when the
  table was rewritten in between: `fail` (default), or `rebuild`, which reads
  everything again and replaces the `append` outputs. Such a component must set
  every `read.mode` and `write.mode`. The SDK's `Reader` has `Range()` and
  `Refresh()`; see `docs/incremental.md`. Reload the CRDs. The component must be
  the only writer of its `append` outputs: validation rejects another one in the
  pipeline, and a rebuild refuses to replace rows of a writer outside it. A reader
  counts as read once the component acknowledged it (`AckReader`), which the SDK
  does at `io.EOF`.
- **`datuplet trigger --full-refresh`** (`{"fullRefresh": true}` on the trigger
  API) reads every `read.mode: new` input of the run in full again and replaces
  the `append` outputs of those components. Run JSON and `…/runs/{id}/commits`
  report `full_refresh`, and the run page shows it. Migration 019. The trigger
  API now rejects a body with unknown fields, and `datuplet trigger` accepts
  flags after the pipeline name.
- **`sql-transform`** keeps an input's columns when it has no rows, and sets the
  `datuplet_refresh`, `datuplet_from_snapshot_<name>` and
  `datuplet_to_snapshot_<name>` variables for `getvariable()`.
- **`write.mode: replace_partitions`.** Replaces the partitions a run writes to
  and leaves the others alone. The component must write each of them whole. With
  a `window` input it gives pipelines that recompute the last days and can be
  rerun; see `examples/pipelines/incremental-window.yaml`.
- **Iceberg maintenance (0.21.0).** A new `iceberg-maintenance` component (new image)
  runs up to four tasks per declared output table as a pipeline stage:
  compaction (on by default), manifest rewrite, snapshot expiry
  (`expire_snapshots`) and orphan-file cleanup (`delete_orphan_files`); the
  last three are opt-in. Compaction bin-packs a table's small data files into
  a single `replace` snapshot via the gateway `CompactTable` RPC. `expire_snapshots`
  reclaims storage by deleting the files only expired snapshots referenced, and
  `delete_orphan_files` removes unreferenced files under the table location.
  The Compact button, `POST /api/v1/storage/projects/{pid}/tables/{ns}/{t}/compact`
  and `datuplet storage compact` are unchanged; on-demand runs use hidden
  `sys-compact-*` system pipelines (reserved `sys-` prefix). See
  `docs/components.md` for the config reference and `docs/known-limitations.md`
  for what it does not do.
- **Iceberg v3 tables.** The Data Gateway creates every new table as
  format-version 3, and new Lakekeeper warehouses default to v3. Partitioned
  v3 tables are supported (the gateway assigns each file's `first_row_id`),
  and reads apply v3 deletion vectors. Existing v2 tables stay v2.
- **VARIANT columns.** Declare an output column with `type: variant` in
  `columns` (v3 tables only). Values are stored unshredded. `FORMAT_PARQUET`
  reads return a real VARIANT; the other read formats and storage preview
  serve them as JSON.
- **Read-only catalog proxy in the query engine.** `query-worker` and
  `datuplet-query` reach Lakekeeper through an in-process loopback proxy that
  allows only GET/HEAD and refuses every other catalog request, so user SQL
  cannot commit even through an iceberg function that skips the `READ_ONLY`
  attach check.
- **Pipeline preview mode.** `datuplet preview -f pipeline.yaml` runs a
  PipelineDoc for real with every output redirected to per-preview scratch
  namespaces (`pv-<id8>-<bucket>`), so nothing real is written, and returns a
  result document with stage status, failed-component log tails, per-table
  rows, schema, a row sample and a `columns_hint` ready to paste into
  `columns:`. Supports `--until-stage`, `--rows`, workspaces
  (`$DATUPLET_WORKSPACE`) that isolate agents, and `preview list|get|cancel|delete`.
  Backed by `POST/GET/DELETE /api/v1/projects/{pid}/previews`, with caps set
  by the `previews.*` chart values. See `docs/agent-quickstart.md` Step 3b.

### Changed

- **Compaction tolerates changes to files it does not rewrite.** It ends
  `SUPERSEDED` only when an input is gone, a new delete file could apply to one,
  or a rollback or snapshot expiry cut off the planned snapshot, no longer
  after every concurrent commit that is not an append.
- **BREAKING: Datuplet no longer ships an OpenFGA model; Lakekeeper v0.15.3;
  fresh install required.** `lakekeeper migrate` installs Lakekeeper's own
  model 4.15 (this replaces the 4.13 fork below), with Lakekeeper subchart
  0.16.0. Roles admin/editor/viewer are `project_admin`/`data_admin`/`select`.
  Runs and previews are granted only on their warehouse. pipeline-api starts
  without the model and answers 503 `authz_not_ready` on authorized routes until
  Lakekeeper has installed it (`GET /healthz/authz`). The authz-bootstrap and
  wait-for-fga-pin Jobs and `platform.fgaModelVersion` are gone.
- **Cancelled and finished runs keep no access.** Cancel and the reaper delete
  every tuple a run holds, ownership included. The reaper CronJob is now enabled
  by default.
- **Gateway rejects writes to undeclared buckets.** A component that opens a writer for a bucket not in its `outputs` now gets PermissionDenied and the run fails, instead of the gateway creating that table.
- **The Go SDK waits up to 60 s for the gateway sidecar at startup** before `GetConfig`, so a gateway that fails at boot now surfaces as `failed to get config` after up to 60 s instead of immediately.

- **BREAKING: Lakekeeper v0.14.2, OpenFGA v1.22.1, FGA model 4.13; fresh
  install required.** There is no in-place upgrade path from an earlier
  release. The FGA model is re-forked from Lakekeeper's 4.13 model, and
  pipeline-api's read checks use `describe_effective`.
- **BREAKING: editors can no longer grant `data_admin`.** Upstream 4.13
  restricts that grant to `security_admin` (for example a project admin).
- **BREAKING: query results with a VARIANT or JSON column fail.**
  `datuplet query` and app queries return an error naming the column and the
  cast to use: `<col>::JSON::VARCHAR` for VARIANT, `<col>::VARCHAR` for JSON.
- **DuckDB 2.0.0 LTS** in `sql-transform`, `query-worker` and `datuplet-query`
  (`duckdb-go/v2 v2.20000.0`, was 1.5.3). The e2e DuckDB CLI is pinned to
  2.0.0, and both DuckDB images now prove at build time that the baked
  `iceberg`/`httpfs` extensions load offline. `query-worker` and
  `datuplet-query` now attach the lakekeeper catalog `READ_ONLY` and drop its
  bearer secret before locking the engine, so the tested writes — including
  DuckDB 2.0's `iceberg_rollback_to_snapshot` /
  `set_iceberg_table_properties`, the statically linked `dbgen` / `dsdgen`,
  and a second writable ATTACH with the stored token — are refused by the
  engine before any catalog write request (binding may still read); lakekeeper's
  FGA grant remains the authorization of record. User-visible SQL dialect
  changes, per the
  [DuckDB 2.0 migration guide](https://duckdb.org/docs/2.0/operations_manual/migration.html):
  `~`/`!~` now match partially; `!` (factorial) binds tighter; the
  single-arrow lambda `x -> …` is disabled (use `lambda x : …`); by-zero
  integer `//` and `%`, DECIMAL `//` and `%`, and FLOAT/DOUBLE `//` raise
  instead of returning NULL (DOUBLE `%` by zero returns NaN); an untyped `NULL`
  column keeps type `NULL` instead of `INTEGER` (sql-transform now rejects
  such an output column before the write with a FailedUser message naming the
  cast to apply; on 1.5 it silently became INTEGER); `X'…'`/`B'…'` literals are
  BLOB/BITSTRING; `MERGE INTO` raises when one target row matches twice;
  S3 settings in URL query parameters are ignored (use secrets). No
  compatibility flags are set in either engine.
- Unit and e2e test suites consolidated into table-driven tests; the e2e
  suite keeps one scenario per deployment behaviour.
- **Bundled object store image is now `docker.io/pgsty/silo`** (Pigsty's
  maintained AGPL-3.0 fork of the MinIO server, pinned by tag + digest in
  `charts/datuplet-infra/values.yaml` for both `minio.image` and
  `minio.mcImage`). MinIO Inc. removed the community `minio/minio` and
  `minio/mc` images from Docker Hub (2026-09-11) and closed quay.io to
  anonymous pulls (2026-09-24), which broke every fresh install, `deploy-local`
  and e2e. Same S3 API and on-disk format; existing MinIO volumes are read in
  place.

### Removed

- **The `upgrade-e2e` CI lane** (`.github/workflows/upgrade-e2e.yml`,
  `tests/upgrade-e2e/`). Datuplet is installed fresh; there is no in-place
  upgrade path to test.

- **`datuplet run --remote`, `datuplet sample`, `datuplet test-component`.**
  All local-Docker execution is gone; `datuplet trigger` (cluster-side runs)
  is the supported path. The local runner had been broken since the run-token
  hardening + RFC 021 (gateway boot validation + inline commits).
- **iceberg-job image and `datuplet iceberg-job` subcommand.** Dead since
  RFC 021 moved commits into the Data Gateway sidecar; the operator chart no
  longer sets `ICEBERG_JOB_IMAGE` and `image.icebergJob` values are removed.
- **`pkg/lib/orchestrator` and `pkg/pipeline` runner** (internal packages);
  `pkg/pipeline/config` (the YAML spec parser) is unchanged.
- **Python SDK (`sdk/python`, `sdk/python-sandbox`).** The Go SDK
  (`sdk/go`, `sdk/go/arrow`) is the only supported component SDK.
- **`pandas-transform`, `finnhub-extractor`, `stdout-writer` built-in
  components** (images, ComponentDefinitions, chart schemas). The remaining
  built-ins are `data-generator`, `http-json-extractor`, `sql-transform`.
  `helm upgrade` removes the chart-owned ComponentDefinitions; ones registered
  outside the chart (e.g. with `components.builtins=false`) stay on an
  existing cluster until
  `kubectl delete componentdefinition finnhub-extractor stdout-writer pandas-transform`.
- **`tests/integration/`** (the parked integration-test module).

## [0.2.1] — 2026-05-19

### Fixed

- **`pipeline-api admin lakekeeper-bootstrap` 403 on non-default projects.**
  Bootstrap now grants the service identity (`oidc~pipeline-api-bootstrap`)
  `project_admin` on the target project via a check-then-write FGA tuple
  before issuing the warehouse-create POST. Without this, Lakekeeper rejected
  the create as forbidden because the bootstrap JWT had no project-scoped
  tuple. Idempotent: re-runs skip the write when the tuple already exists.
  Block is skipped entirely for the default project (`00000000-...`) and
  when `OPENFGA_URL` is empty (local-mode-without-FGA).
- **`lakekeeperWarehouseExists` probe now scopes by `--lakekeeper-project-id`.**
  Adds the `x-project-id` HTTP header to the existence probe so bootstrap
  no longer false-positives "warehouse already exists" when the warehouse
  name happens to exist in a different project. Error messages on probe
  failure now include the project ID for diagnostics.
- **`gcsSpec.Validate` rejects `--gcs-credential-type=system-identity` +
  `--sts-enabled=false` up front.** Previously surfaced ~15 min later as
  a confusing runtime "lakekeeper response missing gcs.oauth2.token" at
  the first TableCommit. Service-account-key mode + `--sts-enabled=false`
  remains valid (Lakekeeper returns the static key fields without STS
  downscoping).
- **`pipeline-api admin attach-warehouse --type=gcs` now works.** The
  v0.2.0 stub returned `"not yet supported"`; the canonical 5-step
  bootstrap (`lakekeeper-bootstrap` → `create-user` → `create-project` →
  `attach-warehouse` → `grant`) is now usable for GCS warehouses.
  Implementation: `pkg/pipelineapi/lakekeeper/manager.go` gains
  `GCSWarehouseProfile` + `EnsureGCSWarehouseInProject` siblings to the
  existing `S3WarehouseProfile` + `EnsureS3WarehouseInProject` (renamed
  from `EnsureWarehouseInProject`).
- **TableCommit panic on first GCS write.** `*datupleticeio.gcsIO` now
  implements `iceio.WriteFileIO` (Create + WriteFile + ReadFrom on the
  returned writer), unblocking iceberg-go's snapshot-manifest +
  metadata.json write path. Latent v0.2.0 bug — no GCS `PipelineRun`
  could ever reach a successful TableCommit before this. Surfaced by
  live deploy on 2026-05-19; root-cause confirmed via deepwiki against
  iceberg-go upstream.
- **Observer silently dropped run-status updates on clusters with large
  resourceVersions.** `store.UpdateRunPhase` SQL now casts the
  `observed_rv` parameter as `$7::bigint`, forcing pgx's protocol-level
  Describe to type it as bigint instead of inferring int4 from the
  `$7 = 0` literal comparison. Latent v0.2.0 bug — manifested on GKE
  clusters whose etcd hybrid-clock RVs exceed 2^31 (effectively all
  long-running clusters). Effect was silent failure: `pipeline-observer`
  ran fine but UI showed runs stuck in `Pending` forever.
- **OpenFGA connection-pool default starved CNPG.** Capped
  `openfga.datastore.maxOpenConns=10` / `maxIdleConns=5` in
  `charts/datuplet-infra/values.yaml`. Upstream OpenFGA chart defaults
  to 30 open conns per replica; at 3 replicas that's 90 of CNPG's 97
  non-superuser slots, starving migrations and lakekeeper. New caps
  keep cluster-wide OpenFGA usage at ≤30 across replicas, leaving room
  for the rest of the datuplet stack.
- **`scripts/register.sh` handles `--warehouse-type=gcs`.** New
  `--gcs-bucket`, `--gcs-credential-type`, `--gcs-key-prefix`, and
  `--gcs-sa-key-file` flags; fail-fast validation rejects missing
  bucket, unknown credential types, `service-account-key` without a key
  file, and `system-identity` + `--no-sts` (mirrors the in-binary
  validator).

### Changed

- `pkg/pipelineapi/lakekeeper.EnsureWarehouseInProject` renamed to
  `EnsureS3WarehouseInProject`. New `EnsureGCSWarehouseInProject`
  sibling. No compat alias kept — callers in `cmd/pipeline-api/` and
  `tests/e2e/framework/` were updated in the same change.
- `cmd/pipeline-api admin attach-warehouse` accepts a new
  `--gcs-credential-type` flag (default: `system-identity`); existing
  S3 invocations are unaffected.

## [0.2.0] — 2026-05-18

### Added

- **Native GCS warehouse support.** DataGateway writes Parquet directly
  to `gs://` warehouses; TableCommit performs iceberg-go transactions
  against `gs://` table locations; storage browser renders `gs://`.
- **GCS Workload Identity mode.** Bootstrap with
  `--gcs-credential-type=system-identity` to register a Lakekeeper
  warehouse without static service-account keys (chart values
  `workloadIdentity.enabled=true` + `gcpServiceAccount` required).
  Both system-identity and the existing service-account-key modes are
  fully supported; system-identity is the default.
- **Helm-driven per-run tolerations.** New chart value
  `runtimeDefaults.tolerations` on `charts/datuplet-app` flows into
  operator-spawned PipelineRun + TableCommit Pods. Empty default is a no-op.

### Changed

- `pkg/catalogwriter.Creds` is now a sealed interface (`S3Creds`,
  `GCSCreds`) instead of a flat struct. Downstream consumers type-switch
  at one boundary.
- `pkg/catalogwriter.VendedCreds.Get(ctx)` returns the `Creds` interface;
  callers must set `ExpectedCredsType` for scheme-aware fail-closed
  parsing.

### Internal

- New `pkg/datupleticeio/` package centralizes iceberg-go IO scheme
  registration; overrides the upstream `gs://` factory with one that
  consumes `gcs.oauth2.token` from props + a refreshing TokenSource.
- New `tools/lint/notokenlog/` CI analyzer rejects fmt-verb formatting
  of bearer-credential types.
- See `docs/tmp/rfc/019-gcs-backend.md` for the full design.

## [0.1.0] — TBD

Initial public release. Datuplet is experimental — APIs, CRD shapes, and chart
values may change between 0.x releases.

### Added

- Four-chart Helm install for Kubernetes deployment:
  `datuplet-operators`, `datuplet-infra`, `datuplet-app`, `datuplet-lakekeeper`.
- Streaming ETL via a Data Gateway sidecar that handles all storage I/O for
  thin component containers (~300 LOC per SDK).
- Apache Iceberg as the table format on top of S3 / GCS / bundled MinIO.
- `pipeline-api` HTTP control plane with a browser UI at `/ui/*` for
  pipelines, runs, secrets, and storage browse.
- `pipeline-observer` (single-replica) that mirrors `PipelineRun` status into
  Postgres via a K8s informer.
- `pipeline-operator` that reconciles `PipelineRun` CRDs into per-stage
  component Pods and per-table iceberg commit Jobs.
- Lakekeeper as the Iceberg REST catalog of record, with OIDC validation
  against pipeline-api's JWKS and STS-vended credentials for all runtime
  S3 access. No long-lived warehouse credentials on any Datuplet Deployment.
- OpenFGA-backed fine-grained authorization on projects, runs, and tables.
- Built-in component images: `data-generator`, `http-json-extractor`,
  `finnhub-extractor`, `sql-transform` (embedded DuckDB), and
  `stdout-writer`.

### Known limitations

See [docs/known-limitations.md](docs/known-limitations.md) for the full list.
Headline items for 0.1:

- GKE is the only validated cloud target. EKS / AKS quickstarts come in a
  later release.
- Single-replica defaults for everything except `pipeline-api` (2 replicas).
- No CNPG backup configuration shipped with the chart — operators should
  configure WAL archival themselves before any production use.
- Base image is `alpine:3.19`. Distroless / Wolfi variants are future work.
