# Troubleshooting

Common failure modes and how to fix them.

PipelineRuns and their component pods live in the project namespace
`datuplet-<project-uuid>`, not in the install namespace `datuplet`. Find a run's
pods and their namespace with
`kubectl get pods -A -l datuplet.io/run-id=<run-id>`. Finished pods are removed
after an hour.

---

## 1. `ImagePullBackOff` on component pods

**Symptom.** `kubectl get pods -A -l datuplet.io/run-id=<run-id>` shows a component pod with
`ImagePullBackOff` or `ErrImagePull`.

**Diagnosis.**

```bash
kubectl describe pod <pod-name> -n datuplet-<project-uuid>
# Look at the Events section at the bottom.
```

**Causes and fixes.**

- Wrong image tag. The pipeline YAML references an image tag that does not exist
  in the registry. Update `spec.stages[*].components[*].image` to a valid tag.
- Private registry not authenticated. If using `ghcr.io/kacurez/*` images with
  a private fork, add an `imagePullSecret` to the Pipeline spec or to the
  `datuplet` ServiceAccount.
- Network policy blocking egress to the registry. Check cluster egress rules.

---

## 2. Authorized routes answer 503 `authz_not_ready`

**Symptom.** API calls return 503 with `"kind": "authz_not_ready"`, or
`register.sh` times out waiting for authorization. pipeline-api pods are Ready
(readiness does not wait for authorization).

**Diagnosis.**

```bash
curl -i http://localhost:30081/healthz/authz   # 200 {"authz":"ready"} or 503 {"authz":"not_ready"}
kubectl logs -n datuplet -l app.kubernetes.io/name=pipeline-api --tail=200 | grep 'authz:'
```

pipeline-api retries in the background and logs `authz: not ready, retrying:
<reason>` when the reason changes; no restart is needed once it is fixed.

**Causes and fixes.**

- Lakekeeper's `migrate` has not run (store or pin not found). Check the
  migration Job:
  `kubectl get jobs -n datuplet -l app.kubernetes.io/component=db-migration`.
  With an external Lakekeeper, run `lakekeeper migrate` on your side.
- Wrong `fgaModel.version` (pin not found, or `lacks required relations`). It
  must name a model version the deployed Lakekeeper installed (4.15 for
  v0.15.3).
- Wrong store name (`FGA store "..." not found`). `platform.openfgaStoreName`
  names the one store; an external Lakekeeper must use the same name.
- OpenFGA is not reachable or rejects the API key.

While this lasts the reaper skips tuple cleanup and keeps its rows.

---

## 3. Pipeline stuck in `Pending`

**Symptom.** A PipelineRun stays in `Pending` or the component pods never
appear.

**Diagnosis.**

```bash
kubectl logs -n datuplet deploy/pipeline-operator
kubectl describe pipelinerun <name> -n datuplet-<project-uuid>
```

**Causes and fixes.**

- RBAC missing on the project namespace. The operator creates a namespace per
  project; the operator's ServiceAccount must have `create`, `list`, `watch` on
  pods + jobs in that namespace. Check the ClusterRole bound to the operator SA:
  ```bash
  kubectl get clusterrolebinding -l app.kubernetes.io/name=pipeline-operator
  ```
- Operator Pod crashed. Restart it:
  ```bash
  kubectl rollout restart deploy/pipeline-operator -n datuplet
  ```
- Lakekeeper is not Ready. The operator resolves the warehouse from the run-token
  JWT; if lakekeeper is down, pods won't boot cleanly.

---

## 4. Component fails with "Missing Authorization Header"

**Symptom.** Component pod exits with error mentioning missing authorization or
JWT, or the Data Gateway sidecar logs `failed to validate run token`.

**Diagnosis.**

```bash
kubectl logs -n datuplet-<project-uuid> <pod-name> -c gateway
```

**Causes and fixes.**

- `spec.runTokenRef` not set on the PipelineRun. The run-token Secret must be
  referenced. If you created the PipelineRun manually (not through the API), add:
  ```yaml
  spec:
    runTokenRef:
      name: <run-token-secret-name>
  ```
- The run-token Secret was deleted before the pod read it. Secrets are
  auto-created by pipeline-api at trigger time; deleting them manually breaks
  in-flight runs.
- pipeline-api rolled out mid-run, rotating the signing key. The new JWKS key
  ID (`kid`) won't match the run token's `kid`. This is a known POC limitation;
  avoid rolling pipeline-api during active runs.

---

## 5. `scripts/register.sh` fails on `lakekeeper-bootstrap`

**Symptom.** `register.sh` exits with an error on Step 1
(`lakekeeper-bootstrap`).

**Diagnosis.**

```bash
# Check lakekeeper pod health
kubectl get pods -n datuplet -l app.kubernetes.io/name=lakekeeper

# Check pipeline-api OIDC discovery (lakekeeper polls this at startup)
kubectl exec -n datuplet deploy/pipeline-api -- \
  wget -qO- http://localhost:8081/.well-known/openid-configuration
```

**Causes and fixes.**

- Lakekeeper pod is not Ready. Wait for it to finish its database migration init
  container:
  ```bash
  kubectl describe pod -n datuplet -l app.kubernetes.io/name=lakekeeper
  ```
- Pipeline-api OIDC discovery not reachable. Lakekeeper's init container polls
  this before starting; if pipeline-api is unhealthy, lakekeeper won't start.
  Check pipeline-api logs: `kubectl logs -n datuplet deploy/pipeline-api`.
- `bootstrap: already done`. Lakekeeper returns this after the first bootstrap.
  All `register.sh` steps are idempotent — this is not an error. The script will
  continue.

---

## 6. Postgres is unreachable or refuses a connection

**Symptom.** The `pipeline-api-migrate` Job fails, or OpenFGA or Lakekeeper pods
stay in `Init` or crash-loop.

**Diagnosis.**

```bash
kubectl logs -n datuplet job/pipeline-api-migrate
kubectl logs -n datuplet deploy/openfga --all-containers
kubectl logs -n datuplet -l app.kubernetes.io/component=db-migration --all-containers
kubectl get secret -n datuplet datuplet-pg-pipeline-api -o jsonpath='{.data.uri}' | base64 -d
```

The last command prints the password; do not paste it into tickets.

**Causes and fixes.**

- Wrong host, database, role or password in the `uri` Secret, or a password with
  special characters that is not percent-encoded.
- `sslmode` does not match the server. TLS is set only in the URL.
- The role cannot create objects or extensions in its database (see
  [prerequisites](install.md#postgres)).
- With the development bundle, check
  `kubectl get pods -n datuplet -l app.kubernetes.io/name=datuplet-dev-postgres`
  and `kubectl logs -n datuplet statefulset/datuplet-dev-postgres -c provision`.
  `no pg_hba.conf entry` while the pod is Ready: see
  [known-limitations.md](known-limitations.md#development-bundle).

---

## 7. The install fails in the `prerequisite-check` hook

**Symptom.** `helm install` fails with a failed pre-install hook.

**Diagnosis.**

```bash
kubectl logs -n datuplet job/prerequisite-check
```

**Fix.** Create or correct the Secret it names (see
[prerequisites](install.md#prerequisites)). If the failed release was a first
install, run `helm uninstall datuplet -n datuplet` before installing again.

---

## 8. Browser UI shows "401 Unauthorized"

**Symptom.** Navigating to `/ui/` redirects to `/ui/login`, or the API returns
401 on every request.

**Cause.** Session cookie expired (24 h sliding) or the cookie was cleared.

**Fix.** Log in again at `/ui/login`. Sessions slide on every request; you'll
only be logged out if no request is made for 24 hours. If the issue persists
after login, check browser cookie settings (the cookie is HttpOnly + SameSite=Lax
— it requires the same origin, so port-forwarding with a different hostname can
cause issues).

---

## 9. Table commit fails / no data committed

**Symptom.** A PipelineRun completes with `FailedApplication`; the component
Pod's gateway sidecar log contains a commit error (e.g. "commit failed" or a
lakekeeper 409 after retries exhausted).

**Diagnosis.** Since RFC 021 the Data Gateway sidecar commits Iceberg tables
inline when the component calls `Commit` — there is no separate TableCommit
Job/Pod to inspect. Check the gateway sidecar container logs of the component Pod:

```bash
kubectl logs -n datuplet-<project-uuid> <component-pod-name> -c gateway
```

**Causes and fixes.**

- `nothing was committed: table <ns>.<table>: a writer was not closed`, or
  `… a chunk was not written: …`. The component did not close every writer
  before `Commit`, or went on after a failed write. No table was changed.
- `commit failed for <tables>; already committed: <tables>`. Tables are
  committed independently; the error of each failed table follows. With `the next
  attempt or run of this component carries out commit <id>` run the pipeline
  again: it finishes that commit first.
- `gateway boot failed: … another run of the pipeline is not finished`. See
  [14](#14-a-component-is-held-by-another-run).
- `commit <id> cannot be carried out` or `gateway boot failed: … an earlier commit
  cannot be carried out`. A table of an unfinished commit was dropped, recreated or
  got another schema or layout, or a data file is gone. See
  [13](#13-a-component-fails-with-an-earlier-commit-cannot-be-carried-out).
- The gateway logs `commit protocol …: pipeline-api did not answer`. Component Pods
  must reach pipeline-api at the URL the operator has as `PIPELINE_API_URL`.
- No rows were produced for a table. This is expected when an upstream stage
  produced zero rows: an `append` or `replace_partitions` skips the commit, and a `replace` empties the
  table (or skips when it is empty already or does not exist). If you see this
  as a failure, check that the component actually produced output.
- Lakekeeper returned a 409 conflict and the retry budget
  (`catalogwriter.RetryOnConflict`) was exhausted. This happens when multiple
  runs write to the same table concurrently; retries are automatic, but a
  persistent conflict surfaces as a failed commit in the gateway log.
- There is no `files.json` (or `.run-state/`) breadcrumb any more; don't look
  for one. The commit-pool error in the gateway log is the place to start.
- A read is slow on a table with merge-on-read deletes or an evolved schema.
  Each read logs one summary line in the gateway container when it ends:
  `read summary: table=<ns>.<table> format=<fmt> raw_files=N decoded_files=N
  rows=N bytes=N chunks=N outcome=<ok|error|cancelled> duration=<d>`.
  A high `decoded_files` means the slower decoded path ran. A file is served raw
  only when it has no deletes and matches the table's current schema (see
  [architecture.md](architecture.md)), so a table with delete files,
  renamed/added/dropped columns or non-canonical types decodes. `rows` and
  `bytes` are what the gateway produced, not what the client confirmed.
  `decoded_files` counts decoded scan tasks that were actually started, so it
  can exceed the number of distinct files when a large file is split into
  several tasks that are not coalesced. `outcome=error` includes a failed write
  or send to the client; `outcome=cancelled` means the reader was closed (or
  the run cancelled) before the last chunk was delivered. Expected, not a failure — see
  [known-limitations.md](known-limitations.md) for the delete-metrics
  workaround. Non-Parquet request formats always decode.
- The commit fails with `partition spec changed during the run (X → Y)`, `sort
  order changed during the run` or `the layout of table ... changed while it was
  written`. Another client changed the table's partitioning or sort order
  between the write and the commit. The files were written for the old one and
  are not committed; re-run the pipeline. This error is not retried. A `replace`
  that declares the changed part does not fail: it sets the declared one again.
- A chunk fails with InvalidArgument (HTTP 400), and the built-in components end
  `FailedUser`: it does not parse, names a column twice, has other columns than
  the writer's schema, or a column or value of another type; the message names
  the column and the types. JSON must be an array of objects, and a JSONL line
  an object: `null` is neither. Column names that differ in case are different.
- A run without rows did not create its table. A CSV header, an empty JSONL body
  and `[]` tell no column types, so the table is created by the first run with
  rows, or when the component supplies a schema. Parquet and Arrow IPC without
  rows do create it.
- `OpenWriter` or the first chunk fails with InvalidArgument (HTTP 400) and an
  `invalid partitioning` message. An output's `partitionBy` names a column
  the table does not have, uses an unknown transform (`days`, `bucket[-1]`), a
  transform the column type does not allow, two time transforms on one column,
  or a partition name that collides with another column; or the existing table
  is a partitioned format-version 3 table with `commit.retry.num-retries` above
  0, or its spec partitions by a nested (struct) field. Fix `partitionBy` (see
  [known-limitations.md](known-limitations.md)).
- The first chunk fails with InvalidArgument (HTTP 400): `column "<c>" has Arrow
  type <X>, which cannot be converted to the table type <Y>`. The existing
  table partitions by `<c>`, and the component writes that column with a type
  the partition value cannot be computed from (e.g. a string into a `long`
  column). Write the column with the table's type, or drop and recreate the
  table.
- The gateway log shows `goplane: warning: table <ns>.<table>: 16 partition
  files open (DATUPLET_GATEWAY_MAX_OPEN_PARTITIONS); finishing the least
  recently written one after N distinct partition tuples`, and at close
  `wrote F files for N distinct partition tuples`. The batches spread over more
  distinct partition tuples than the open-file cap, so the writer writes many
  small files and commits get slower (measured: `bucket[200]` wrote 48 324
  files of ~41 rows, 532 s, 43 s of it commit). Cluster (sort) the input by the
  partition column(s), or choose a coarser transform (e.g. `month` instead of
  `day`, fewer buckets). Raise `DATUPLET_GATEWAY_MAX_OPEN_PARTITIONS` (up to
  1024) only if the pod has memory for it: each open file keeps upload buffers
  (at least 5 MiB per S3 multipart part).
- A partitioned write uses more gateway memory than expected. The open files of
  one writer share `DATUPLET_GATEWAY_PARTITION_BUFFER_BYTES` (default 256 MiB,
  16 MiB-8 GiB) of buffered row groups; lower it, or lower
  `DATUPLET_GATEWAY_MAX_OPEN_PARTITIONS`, to shrink row groups and the peak.
  The budget is a flush trigger on encoded pages, not a hard bound (without it
  each open file held ~82 MiB: `bucket[8]` peaked at 1 174 MiB against 517 MiB
  unpartitioned).
- `OpenWriter` or the first chunk fails with `partitionBy [...] differs from the
  existing table's partition spec [...]` or `clusterBy [...] differs from the
  existing table's sort order [...]`. `append` and `replace_partitions`
  cannot change a table's layout: declare the table's, or run
  once with `write.mode: replace`, which changes it and replaces all data.

- An `upsert` output fails. Nothing was committed:
  - `the key (...) was written twice in this run`: the rows have two with the
    same `write.key`. Keep one per key in the component.
  - `a row has no value in column ..., which is in the key`: filter out or fill
    null keys.
  - `the rows have no column ..., which is in write.key`, or `column ... has type
    ..., which cannot be in write.key`: fix `write.key`.
  - `table ... is partitioned by ..., which write.key does not have`: add the
    partition columns to the key.
  - `more than N keys in one run (gateway.upsertMaxKeys)` or `the keys of one run
    take more than 512 MiB`: write in smaller runs, or use a shorter key. Raising
    `upsertMaxKeys` above `maxPendingDeleteKeys` helps only a `copy_on_write`
    upsert, which leaves no pending deletes.
    What counts is the memory allocated for the keys, a little more than they are
    long.
  - `is more than this gateway allows`: lower the setting in the pipeline, or
    have the operator raise the chart value `gatewayLimits.upsertMaxKeys` or
    `gatewayLimits.maxPendingDeleteKeys`, which sets the environment variable the
    message names (see [limits](incremental.md#limits)).
  - `has at least N pending equality deletes, and this run would add M: the limit
    is L`: compact the table with `iceberg-maintenance` and run again, or use
    `write.strategy: copy_on_write`.
  - `this run would add M keys, more than the L that can be pending`: use
    `write.strategy: copy_on_write`, split the rows into smaller runs, or load
    with `replace`.
  - `table has files under an older partition spec`: run once with
    `write.mode: replace` or upsert with `write.strategy: copy_on_write`, then
    upsert again. A commit already recorded is marked
    blocked and has to be abandoned (section 13).

---

## 10. Run completes but no data appears in storage

**Symptom.** PipelineRun phase is `Succeeded` but the Storage browse tab shows
no new data (or the table doesn't exist).

**Diagnosis.**

```bash
# Check the gateway sidecar logs for each component Pod in the run
kubectl get pods -A -l datuplet.io/run-id=<run-id>
kubectl logs -n datuplet-<project-uuid> <component-pod-name> -c gateway
```

**Causes and fixes.**

- The commit failed silently in the gateway sidecar's commit pool. Check the
  gateway logs for `FailedUser` or `FailedApplication` exit codes on the
  component Pod.
- Lakekeeper returned a 409 conflict and the retry budget was exhausted. This
  happens when multiple runs write to the same table concurrently. The next run
  will succeed; the failed run's data is orphaned in S3 but not committed.
- The data files were written but never committed. List the table's data prefix
  directly in S3 and compare with the table's snapshot (files from a failed
  writer stay in storage uncommitted):
  ```bash
  # For the development bundle's RustFS:
  kubectl exec -n datuplet statefulset/datuplet-dev-object-store -- sh -c \
    'RC_CONFIG_DIR=/tmp/.rc RC_HOST_dev="http://$RUSTFS_ACCESS_KEY:$RUSTFS_SECRET_KEY@127.0.0.1:9000" \
     rc ls dev/datuplet/<table-uuid>/data/'
  ```
- The Pipeline's output bucket does not match a registered Lakekeeper namespace.
  Check that the namespace exists in Lakekeeper: open the Storage tab in the UI
  and verify the namespace is listed.

---

## 11. `table "..." is not declared` or `is ambiguous`

**Symptom.** A run fails and the component or gateway log shows one of:

```
table "orders" is not declared in outputs (declared: curated.summary); add `- table: <bucket>.orders` to outputs, or use a declared name
table "orders" is ambiguous: inputs list raw.orders, staging.orders; use <bucket>.<table>
```

The same messages occur for `inputs` and `outputs`.

**Fix.** For "not declared", add the entry to the component's `inputs` or
`outputs` (a `- bucket: <name>` entry covers every table in the bucket), or use
a name that is already listed. An entry with an `alias` is not matched by its
bare table name: pass the alias or `<bucket>.<table>`. For "ambiguous", pass
`<bucket>.<table>`, or set an `alias` on the entries and use it. A name that is
not a valid table name fails with `table name "..." is invalid`. See
[pipeline-api.md](pipeline-api.md#inputs-and-outputs).

---

## 12. Validation says `outputs is a list of entries`

**Symptom.** `PUT`, `validate` or a preview rejects the document with a message
such as:

```
outputs is a list of entries: `- table: <bucket>.<table>` or `- bucket: <name>`; outputs.tables, outputs.buckets and outputs.defaultBucket were replaced by it, outputs.processors was removed
```

or names a removed field, for example `"writeMode" was replaced by write.mode`.

**Cause.** The document uses the old `inputs`/`outputs` shape.

**Fix.** Rewrite it as entry lists:

| Old | New |
|---|---|
| `inputs.tables: [{bucket: raw, table: events}]` | `inputs: [{table: raw.events}]` |
| `inputs.buckets: [raw]` | `inputs: [{bucket: raw}]` |
| `outputs.defaultBucket: raw` | `outputs: [{bucket: raw}]` |
| `outputs.tables: [{name: t, bucket: b}]` | `outputs: [{table: b.t}]` |
| `writeMode: APPEND` / `FULL_LOAD` | `write: {mode: append}` / `replace` |
| `logicalName`, `as` | `alias` |
| `partitionSpec: [{source_column, transform}]` | `partitionBy: [{column, transform}]` |

`sinceDays`, `since` and `timestampColumn` became
`read: {mode: window, column: order_ts, last: 7d}`. `outputs.processors` and
`sinceSnapshot` have no replacement; delete them. To drop columns, use
`sql-transform`. `gateway.bufferSize` and `gateway.rowGroupSize` now take
effect, and `rowGroupSize` counts rows, not bytes. An entry without `write.mode` now replaces the table, so set
`append` where you relied on appending. On an existing cluster, run
`make k8s-reload-crds` (helm does not upgrade CRDs).

---

## 13. A component fails with `an earlier commit cannot be carried out`

**Symptom.** The component fails at start with that message, or saving or
deleting the pipeline answers `409` with `a commit is unresolved`.

**Cause.** A run stopped between recording its commit and finishing it. The next
run normally carries it out. A *blocked* commit cannot be: a table in it was
dropped, recreated or got another schema, partitioning or sort order, or a data
file is gone ([blocked commits](incremental.md#how-a-commit-works)).

**Fix.** Look at it, then drop it:

```bash
datuplet pipeline state <pipeline>                       # reason, run, tables
datuplet pipeline state <pipeline> --component <c> --abandon
```

Abandon answers `409` until the pods of the finished run are gone and its access
is revoked, which can take a little over an hour after it ended: try again then.

Abandon rolls nothing back. Check the tables it reports as `committed`: an
`append` table will get the same rows again on the next run. A commit that is
only `prepared` needs no action but another run. See
[incremental.md](incremental.md#state-and-recovery).

## 14. A component is held by another run

**Symptom.** A component waits at start and fails after 5 minutes with `another
run of the pipeline is not finished: run <id> holds component "<c>"`.

**Cause.** Two runs of a pipeline cannot run the same component at once. The
holder counts as unfinished until its status reaches pipeline-api.

**Fix.** Wait for that run, or cancel it (from its page in the UI), then
trigger again. If the run is over but still shows as running, check the
`pipeline-observer` Deployment.

## 15. A component exits 0 with `already committed`

**Symptom.** A run succeeds, and a retried component Pod logs `already committed:
an earlier attempt of this run already committed this component`.

**Cause and fix.** The first Pod committed and then died, for example by
eviction. The retry does no work, so nothing is written twice. Nothing to fix.
`datuplet pipeline state <pipeline>` shows what was committed.

## 16. Rewrite detected (`read.mode: new`, `onRewrite`)

**Symptom.** A run fails with `FailedUser`:

- `input "<name>": the new rows of table <t> cannot be told from those already
  read: …`: the table was rewritten since the last run. With `onRewrite: fail`
  (default) set `read.onRewrite: rebuild`, or run once with
  `datuplet trigger <pipeline> --full-refresh`; both replace the component's
  `append` outputs. `datuplet pipeline state <pipeline> --component <c> --reset`
  also reads everything again, but `append` outputs get the old rows twice.
- `the component starts over, which replaces its append output <t>, but the table
  also has rows of …`: another writer's rows would be lost. Give each producer its
  own table; if those rows may go, run once with `write.mode: replace` on it.

What counts as a rewrite: [incremental.md](incremental.md#only-new-rows-readmode-new).

## 17. State and cursor errors

**Symptom.** A component that keeps state (`http-json-extractor` with `cursor`,
or your own using `SetState`) fails with `FailedUser`:

- `config.cursor needs an explicit write mode …` or `the component keeps state,
  so every output needs an explicit write.mode …`: set
  `write: {mode: append}` (or another mode) on the outputs it names. The default,
  `replace`, would wipe what earlier runs wrote.
- `state: <n> bytes, the limit is 65536` or `state: a key and value of <n>
  bytes, …`: the whole state object of a component
  is limited to 64 KiB. Store a position (a cursor, a watermark), not data.
  `Commit` then fails with `nothing was committed: SetState was refused: …`.
- `cursor field "<f>": a record has no value, want a number or an RFC 3339
  timestamp`, or `… a value is neither a number nor an RFC 3339 timestamp`: point
  `cursor.field` at a field every record has. Messages and logs never show the
  value itself. Numbers may have 128 characters, timestamps 9 digits after the
  second.
- `cursor field "<f>": the values are a mix of numbers and timestamps …`: the field changed
  kind, or `cursor.initial` or the stored value is of the other kind. If it is
  the stored value, reset the component:
  `datuplet pipeline state <pipeline> --component <c> --reset`.
- `cursor: the run stopped at max_records or max_pages, and the records are not
  in ascending order of "<f>" …`: going on would skip the records not written.
  Ask the API to sort ascending, or remove the limit.
- `cursor: the run stopped at max_records or max_pages before the cursor could
  advance …`: all records within the limit have one value and more follow with
  it, or the API ignores `cursor.param`. Raise the limit.
- `cursor: only empty pages came after max_records or max_pages …`: the source may
  go on after them with the same value. If an empty page is its end, set
  `page_size` or `stop_when_empty: true`; otherwise raise the limit.
- `cursor: more than 10000 records or 16 MiB share one value of "<f>" …`: remove
  the limit, or use a field with fewer records per value.

Nothing is committed and the stored state is unchanged.

**Rows appear twice after `--reset`.** The next run of a cursor extractor fetches
everything again and `append` adds it to what is there. `datuplet trigger
<pipeline> --full-refresh` replaces the `append` output instead; run it before a
reset, since a component without stored state appends.
