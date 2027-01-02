# pipeline-api

The pipeline-api is Datuplet's central product REST service. It owns:
- User session auth (cluster mode) + single-user local mode
- Project + pipeline + run management
- JWT minting for run tokens + impersonation tokens (for lakekeeper)
- OIDC discovery + JWKS publication (lakekeeper polls this)
- Browser UI at `/ui/*`
- Storage browse proxy at `/api/v1/storage/*` (lakekeeper-backed)
- FGA authorization (OpenFGA) — per-project grants enforced on every write and read

For the end-to-end token lifecycle (session cookie → run JWT → impersonation JWT → FGA legs), see [`docs/auth-flow.md`](auth-flow.md).

For the `datuplet` CLI's agent-facing loop over this API (components → validate → put → trigger → storage sample, headless auth included), see [`docs/agent-quickstart.md`](agent-quickstart.md).

## PipelineDoc format

RFC 027 replaced the Kubernetes-CR envelope (`apiVersion`/`kind`/`metadata`/`spec`)
with an envelope-free document: everything that used to live under `spec:` is
hoisted to the top level. The validated example from the RFC 027 design spec, §3:

```yaml
name: events-etl          # optional in body; must equal the URL/CLI name when present
description: Generate demo events and aggregate revenue per country.  # optional
gateway:                  # optional: chunkSize, targetFileSize, bufferSize (bytes), rowGroupSize (rows),
                          # upsertMaxKeys, maxPendingDeleteKeys (keys, see incremental.md)
  chunkSize: 33554432
stages:                   # sequential; components within a stage run in parallel
  - name: generate
    components:
      - name: gen                     # instance name, unique across the pipeline
        component: data-generator     # registry reference
        # version: v0.12.1            # optional; omit to use the registry default
        config:                       # validated against the version's configSchema
          tables:
            - name: events
              rowInsertSpeed: 1000
              random:
                schema: { id: uuid, created: timestamp, amount: double, country: string }
                limit: { rowsCount: 100000 }
        outputs:
          - bucket: raw               # any table in this bucket; the component names it
  - name: transform
    components:
      - name: daily-summary
        component: sql-transform
        inputs:
          - table: raw.events
        config:
          sql: |
            CREATE TABLE daily_summary AS
            SELECT country, count(*) AS events, sum(amount) AS revenue
            FROM events GROUP BY country;
        outputs:
          - table: curated.daily_summary
            write: {mode: replace}    # the default
```

`resources` changes are gated to superadmins (RFC 026 §4.4). Parsing is **strict**: unknown fields
are findings (error), and a top-level `apiVersion`, `kind`, or `metadata` key
yields a single pointed finding — **the legacy Kubernetes CR envelope is
rejected outright, with no conversion shim.** The CRD types (`Pipeline`,
`PipelineRun`) and the operator contract are unchanged; the CR simply stops
being a user-facing format — `kubectl apply` is no longer how you author a
pipeline (see the [PUT example](#upload-a-pipeline) below).

### Inputs and outputs

`inputs` and `outputs` are flat lists. Each entry names one table or one whole
bucket. Which modes to combine: [pipeline-patterns.md](pipeline-patterns.md).

```yaml
name: io-example
stages:
  - name: transform
    components:
      - name: join
        component: sql-transform
        inputs:
          - table: raw.orders         # <bucket>.<table>
          - table: raw.products
            alias: prod               # the name the component sees
          - bucket: reference         # may read any table in this bucket
        outputs:
          - table: curated.order_details
            alias: details
          - table: curated.order_log
            write: {mode: append}
            partitionBy:
              - {column: order_ts, transform: day}
          - bucket: scratch           # may write any table in this bucket
        config:
          sql: |
            CREATE TABLE details AS
              SELECT o.*, prod.name AS product_name
              FROM orders o JOIN prod ON o.product_id = prod.id;
            CREATE TABLE order_log AS SELECT * FROM orders;
```

| Field | In | Entry | Meaning |
|---|---|---|---|
| `table` | inputs, outputs | table | `<bucket>.<table>`. |
| `bucket` | inputs, outputs | bucket | Any table in the bucket. Set `table` or `bucket`, not both. |
| `alias` | inputs, outputs | table | Name the component sees. Default: the table name. |
| `read.mode` | inputs | table | `all` (the default) reads the whole table; `window` reads the rows of a time window; `new` reads the rows added since the component's last successful run. |
| `read.column`, `read.last` | inputs | table | The window, see below. Required with `window`, not allowed otherwise. |
| `read.onRewrite` | inputs | table | With `new` only: `fail` (the default) or `rebuild`, see below. |
| `write.mode` | outputs | both | `replace` (the default), `append`, `replace_partitions` or `upsert` (the last two: table entries only). |
| `write.key` | outputs | table | With `upsert` only, and required there: the columns that identify a row, see [incremental.md](incremental.md#upsert). |
| `write.strategy` | outputs | table | With `upsert` only: `equality_delete` (the default) or `copy_on_write`, which rewrites the files with replaced rows. |
| `partitionBy` | outputs | table | Partition spec, see [Output partitioning](#output-partitioning-partitionby). |
| `clusterBy` | outputs | table | Sort order, see [Output clustering](#output-clustering-clusterby). |
| `columns` | outputs | table | Column mapping, see [Output column mapping](#output-column-mapping-columns). |

**Write modes.** `replace` replaces the table's data with what this run writes.
`append` adds to it. **Appending is an explicit choice:** an entry without
`write.mode` replaces. A `replace` with no rows empties the table. A declared
table the component did not write is untouched.

`upsert` replaces the rows that have the same `key` values and adds the others:

```yaml
outputs:
  - table: curated.orders
    write: {mode: upsert, key: [order_id]}
```

The key columns are top-level, non-null, of an integer, string, boolean, date or
timestamp type, unique within a run, and include the `partitionBy` source columns.
An upserted table needs compaction. Rules and limits:
[incremental.md](incremental.md#upsert).

`replace_partitions` replaces, in a partitioned table, every partition this run
writes at least one row to. Other partitions keep their data. It replaces
**whole partitions, so the component must write every row of each partition it
touches**; rows it leaves out are lost, and Datuplet cannot check that. With a
`window` input this holds when the window column is the column the output is
partitioned on, the partitions are days (or hours), and the SQL drops no row it
should keep:

```yaml
inputs:
  - table: staging.orders
    read: {mode: window, column: order_ts, last: 7d}
outputs:
  - table: marts.orders
    write: {mode: replace_partitions}
    partitionBy:
      - {column: order_ts, transform: day}
```

Each run recomputes the last seven days and today, and replaces those days; a
rerun over the same input gives the same table. A window on another column is
wrong: with `updated_at` as the window column, every day with one updated order
would lose its orders that were not updated.

- The entry needs `partitionBy` with at least one field that is not `void`. An
  existing table must be partitioned by exactly these fields, in this order, or
  the write fails.
- With a `window` input, `partitionBy` must contain a `day` or `hour` field, or
  an `hour` field when the window is in hours; other fields, such as
  `bucket[N]`, are fine in addition. Without one, or with a coarser time field
  (`month`, `year`, or `day` with a window in hours), the pipeline is rejected:
  such a partition can hold rows older than the window. When that field's column
  is not named like the window column, validation warns; make sure it is derived
  from the window column.
- A partition the run writes no rows to is not emptied, and a run without rows
  changes nothing.

**Read modes.** `window` reads only the rows whose `column` is at or after a
cutoff:

```yaml
inputs:
  - table: staging.orders
    read: {mode: window, column: order_ts, last: 7d}
```

- `last` is a whole number of days or hours, 1 to 99999: `7d`, `36h`.
- The cutoff is the run's trigger time, rounded down to the start of the UTC day
  (`d`) or UTC hour (`h`), minus `last`. A run triggered on January 10 at 15:04
  UTC with `last: 7d` reads from January 3, 00:00 UTC. Every stage and every
  retry of a run uses the same cutoff.
- `column` is a top-level `date`, `timestamp` or `timestamptz` column. Any other
  column fails the read. A `date` is compared with the UTC day of the cutoff.
- Rows with a null in `column` are not read. There is no upper bound, so rows
  dated after the trigger time are.
- With `write.mode: append` each run appends its whole window again. Use
  `replace_partitions` to replace the days it covers.

A worked example is in [incremental.md](incremental.md).

`new` reads only the rows added since the component's last successful run, and the
whole table the first time:

```yaml
inputs:
  - table: raw.orders
    read: {mode: new, onRewrite: rebuild}
outputs:
  - table: curated.orders_enriched
    write: {mode: append}
```

- A component with a `new` input must set `read.mode` on every table it reads and
  `write.mode` on every output. `replace_partitions` is rejected if all its inputs
  are `new`.
- When rows that were already read may have changed (the table was replaced,
  updated, recreated, or its history expired; not compaction), `onRewrite: fail`
  fails the run and `rebuild` reads everything again and replaces the `append`
  outputs in that run.
- A table that a component of the same pipeline writes with `replace` or
  `replace_partitions` needs `onRewrite: rebuild`. An `upsert` into a table with
  rows is a rewrite too; validation warns about it.
- The component must be the only writer of its `append` outputs, because starting
  over replaces them. An output of another component for the same table is an
  error; one for the bucket is a warning.

What advances the position, and how to go back:
[incremental.md](incremental.md#only-new-rows-readmode-new).

**Names.** Table names and aliases match `^[a-z_][a-z0-9_]{0,127}$`. Bucket
names are 3-63 lowercase letters, digits or hyphens, starting and ending with a
letter or digit. A bucket is listed at most once per list, and an alias must
not be the name of another listed table.

- **Inputs:** each table entry's name (its alias, else its table name) must be
  unique. `raw.orders` and `mart.orders` need an alias on at least one; one
  table may be listed twice under different aliases.
- **Outputs:** each `<bucket>.<table>` is listed only once, and aliases are
  unique. `raw.orders` and `mart.orders` without aliases are valid; the bare
  name `orders` is then ambiguous, so the component must use the qualified
  name.

**Name resolution.** A component opens a reader by a name checked against
`inputs`, and a writer by a name checked against `outputs`.

A qualified name (`<bucket>.<table>`) names the table entry of that table, else
a table of that bucket's entry. A table listed under several aliases is
ambiguous, unless one of those entries has no alias.

A bare name resolves in this order:

1. An alias names its entry.
2. A table name names the table entry of that name that has no alias. An entry
   with an alias never matches by its bare table name. Several such entries
   are ambiguous.
3. Otherwise it is a table of the only bucket entry.

The Data Gateway refuses a table that no entry covers (PermissionDenied), and
an ambiguous or invalid name (InvalidArgument). The run fails.

### Output column mapping (`columns`)

A table entry under `outputs` can optionally declare its column set up front
instead of leaving the producing component to infer one:

```yaml
outputs:
  - table: raw.nyc_311_requests
    columns:                          # optional; omit to let the producer infer columns from the data
      - { name: request_id, type: string }
      - { name: latitude, type: double }
      - { name: longitude, type: double }
```

`columns` is `[]{name, type}` (`pkg/pipeline/iospec.Column`, carried
through the CRD and the Data Gateway's `ComponentConfig.OutputConfig` to the
SDK as `sdk.OutputTableRef.Columns`); `type` is one of `int`, `long`,
`float`, `double`, `boolean`, `string`, `variant`, `date`, `timestamp`,
`timestamptz` — the vocabulary
`sdk/go/arrow.ArrowTypeFor` resolves as follows (all nullable):

| declared | Arrow / Iceberg | notes |
|---|---|---|
| `int` | Int32 | 32-bit. A value beyond ±2³¹ fails the run as a user error (never truncated) |
| `long` | Int64 | 64-bit — use this when values may exceed int32 |
| `float`, `double` | Float64 | |
| `boolean` | Boolean | |
| `string` | String (utf8) | keeps the value's exact source text |
| `date` | Date32 / date | `YYYY-MM-DD` strings |
| `timestamp` | Timestamp (µs, no zone) / timestamp | RFC 3339 strings |
| `timestamptz` | Timestamp (µs, UTC) / timestamptz | RFC 3339 strings |
| `variant` | Iceberg v3 VARIANT | the gateway stores the column as VARIANT (the table is created as format v3). The component is told the column is `string` and sends JSON text, which the gateway parses; invalid JSON fails the write naming the row and column. Scalar caveat for components told `string`: see [Raw JSON into VARIANT](#raw-json-into-variant) |

**Date and timestamp parsing.** Text for these columns is strict: `date` is
`YYYY-MM-DD`; `timestamp` and `timestamptz` are
`YYYY-MM-DDTHH:MM:SS[.fraction][Z|±HH:MM]`: RFC 3339 with an uppercase `T` and
`Z` only (no space separator), offset hours `00`–`23` and minutes `00`–`59`,
and at most 9 fraction digits, truncated to microseconds. A value without a
zone is taken as UTC; a value with an offset is converted to UTC, and `timestamp` then drops
the zone. Null stays null. Numbers (epoch seconds) are not accepted, and any
other value fails the run naming the column, row and value. Arrow or Parquet
dates and timestamps in another unit are converted to the declared type. The
same strictness applies to text written into a column that the writer's schema
or the existing table types as date or timestamp.

A declared column type, of any kind, that differs from the existing table's
column type fails the write. Exceptions: `int` into a `long` column, `float`
into a `double` column, and a column the table has as `variant`. An undeclared DuckDB `DATE`, `TIMESTAMP` or `TIMESTAMPTZ` column from
`sql-transform` creates `date`, `timestamp` or `timestamptz`.

A partition source column that is declared here must have a type its transform
applies to (`year`/`month`/`day` need a date or timestamp type, `hour` a
timestamp type).

Narrowing to 32-bit is only offered for a **declared** `int` because the
declaration is your assertion about the range; type *inference* never chooses
Int32, since it cannot know from a sample that a later value will still fit.

When set, the producing component writes **exactly these
columns, with these types, for this table, and infers nothing** — a source
field not in the list is silently excluded, and a mapped column missing
from a given record is written as null. When omitted (the default), the
producer infers its own output schema from the data — see each producing
component's docs, e.g.
[http-json-extractor](components.md#http-json-extractor).

`columns`' **shape** is validated at `PUT`/`validate` time by the pipeline-doc
layer (`pkg/pipeline/iospec/validate.go`): an empty
or duplicate `name`, or a `type` outside this vocabulary, is a
`severity: "error"` finding — the same 400-blocks-the-save contract as any
other PUT-time validation failure (see [API contract](#api-contract) above).
The CRD's own OpenAPI schema carries the identical `type` enum as a second
gate for anything applied directly via `kubectl` rather than through the
API. What the doc layer does **not**, and cannot, check is the mapping
against actual **data** — that is the producing **component/SDK**'s job, at
run time: it writes exactly the mapped columns (a source field not in the
list is silently excluded), writes null for a mapped column missing from a
given record, and fails the run (exit code 1, `TypeViolationError` naming
the offending column) when a value does not fit its declared type — a
class of problem no doc-time check could ever catch, since it depends on
the data the run actually sees.

#### Raw JSON into VARIANT

To land nested JSON objects as a VARIANT column, declare the column as
`variant`. Declared `columns` select the columns for components that honour
them (such as http-json-extractor), so **declare every column the table
needs**, including partition sources: a field that is not declared is not
written.

```yaml
outputs:
  - table: raw.events
    write: {mode: append}
    partitionBy:
      - { column: category }                 # transform defaults to identity
      - { column: id, transform: "bucket[4]" }
    columns:
      - { name: category, type: string }
      - { name: id, type: long }
      - { name: payload, type: variant }     # nested objects/arrays stored as VARIANT
```

**Scalar payloads.** A component that is told the column is `string` (for
example http-json-extractor) sends the value as JSON text, which the gateway
parses. Objects, arrays, numbers and `null` are stored as-is. Boolean values
fail the run as a type violation (exit code 1, the message names the column
as `string`). Plain string values (`"hello"`) fail the write as invalid JSON.
Strings that look like numbers or booleans (`"42"`, `"true"`) are stored as
the parsed JSON value (the number `42`, the boolean `true`), not as a string,
and the string `"null"` becomes SQL NULL.
Components that write Arrow or Parquet variant, or JSON-quoted text, are not
affected.

CRDs are hand-maintained: on a running cluster, `make k8s-reload-crds` is
needed for the CRD's `variant` enum value.

### Output partitioning (`partitionBy`)

A table entry under `outputs` can declare an Iceberg partition spec: a list of
`{column, transform}` entries. `transform` (default `identity`) is one of `identity`,
`year`, `month`, `day`, `hour`, `void`, `bucket[N]` or `truncate[W]` (N and W
integers 1-2147483647, written exactly so). One column may appear in several
entries (e.g. `bucket[16]` and `truncate[4]`), but not twice with the same
transform, and with at most one of `year`/`month`/`day`/`hour`. These rules are
checked at `PUT`/`validate` time; the CRD carries the same transform pattern.
The Data Gateway creates a new table with this spec and writes one file per
partition tuple. Whether the column exists and the transform suits its type is
checked when the writer opens (an InvalidArgument from the writer). When an
existing table is partitioned differently, `replace` changes its partitioning
together with its data, and the other modes fail. An entry without
`partitionBy` takes the table's; see
[known-limitations.md](known-limitations.md).

### Output clustering (`clusterBy`)

`clusterBy: [customer_id, order_ts]` on a table entry sets the table's Iceberg
sort order (ascending, nulls first) and sorts what the gateway writes, so that
row group statistics can skip data. `partitionBy` can be set too.

- **Columns** are top-level columns of type `int`, `long`, `float`, `double`,
  `boolean`, `string`, `binary`, `date`, `timestamp` or `timestamptz`. Any other
  type (`variant`, `decimal`, nested types, …) fails the write. Validation
  rejects an empty or repeated name, a name with a dot and a column declared
  `variant`; whether a
  column exists and can be sorted is checked when the writer opens.
- **Sorting is per write buffer, not per file or table.** The gateway collects
  `gateway.bufferSize` bytes of rows for a file, sorts them and writes them as
  row groups. Ranges from different buffers overlap. A file is marked with the
  sort order only when all its rows came from one buffer.
- **An existing table** with a different sort order: as for `partitionBy`,
  `replace` changes it in the same commit as the data, and `append` and
  `replace_partitions` fail. An entry without `clusterBy` keeps the table's
  order, and the gateway sorts by it if `clusterBy` can express it (ascending,
  nulls first, no transforms, types above); otherwise it writes unsorted files.

The two settings are under the pipeline's top-level `gateway`:

| Setting | Unit | Bounds | Default |
|---|---|---|---|
| `bufferSize` | uncompressed bytes | 1048576 - 1073741824 (1 MiB - 1 GiB) | 67108864 (64 MiB) when the writer sorts; otherwise unset, and row groups end by rows only |
| `rowGroupSize` | rows | 1024 - 1048576 | 229376 |
| `upsertMaxKeys` | keys per run and table | 1 - 100000000, and the operator's ceiling | the smaller of its ceiling (2000000) and the effective `maxPendingDeleteKeys` |
| `maxPendingDeleteKeys` | delete records per table | 1 - 100000000, and the operator's ceiling | the ceiling (2000000) |

The last two can only lower the ceilings of the gateway, the chart values
`gatewayLimits.upsertMaxKeys` and `gatewayLimits.maxPendingDeleteKeys` (default
2000000, see [incremental.md](incremental.md#limits)). pipeline-api gets the same
two values (`DATUPLET_GATEWAY_UPSERT_MAX_KEYS`,
`DATUPLET_GATEWAY_MAX_PENDING_DELETE_KEYS`): `validate`, `PUT` and preview report a larger value as an
error, to every user. A trigger does not check it, so after an operator lowers a
ceiling, a document saved above it starts a run that fails when the gateway
starts.

Both also cut the row groups of outputs without `clusterBy`.

**Memory.** The sort buffers of one table writer together hold at most half of
the partition buffer budget (`DATUPLET_GATEWAY_PARTITION_BUFFER_BYTES`, default
256 MiB); the other half is for a sort: a copy of the buffer, 16 bytes per row
and 9 more per row and `float` or `double` cluster column. A larger `bufferSize`
is lowered to that with a warning in the gateway log, so with the default budget
at most 128 MiB is sorted at a time. A buffer of very short rows ends before
`bufferSize`, when its sort would need more than the other half. The chart has
no value for the budget.

### API contract

| Endpoint | Behavior |
|---|---|
| `PUT /api/v1/projects/{pid}/pipelines/{name}` | Body is the doc, as `application/json` or YAML (any other Content-Type, or none, parsed as YAML). 1 MiB cap. `204` clean save / `200` + warning findings / `400` + error findings / `403` (see below) / `409` when it removes or renames a component whose commit is unresolved, or one that has run before while a run of the pipeline is unfinished. The checkpoints and state of a removed component are deleted. |
| `GET /api/v1/projects/{pid}/pipelines/{name}` | Returns `{"id", "name", "doc", "created_at", "updated_at"}` — `doc` is the canonical-JSON PipelineDoc. `?format=yaml` returns `text/yaml` instead, deterministically rendered (struct field order; sorted map keys). |
| `GET /api/v1/projects/{pid}/pipelines` | List items are `{"name", "description", "created_at", "updated_at"}` (timestamps omitted when zero). |
| `POST /api/v1/projects/{pid}/pipelines/validate` | **New.** Body = doc (JSON or YAML); `?name=` optional — when given, diffs against the stored doc for the resources/gateway gate (mirrors PUT's update semantics); when absent, validates with create semantics. Runs the full PUT-time validation (structure, registry resolution, configSchema, secret refs, IO capability, resource gate) without persisting. |
| `DELETE /api/v1/projects/{pid}/pipelines/{name}` | `204`, or `409` for a system pipeline and while a commit of the pipeline is unresolved. |
| Admin endpoints | Unchanged. |

**System pipelines.** On-demand table compaction (see [Compact table](#compact-table)) runs through a hidden saved pipeline named `sys-compact-<hex16>` (`system = true`). The `sys-` prefix is reserved: system pipelines are omitted from `GET …/pipelines` but readable via `GET …/pipelines/{name}`; `PUT …/pipelines/sys-…` returns `400 reserved_name`; `DELETE` and `POST …/pipelines/{sys-name}/runs` return `409 system_pipeline`. Run JSON carries `pipeline_description`.

`POST …/validate` status contract: `200 {"findings": [...]}` for **any**
readable body — validation outcomes, both errors and warnings, are findings,
never HTTP errors. `400`/`413` are reserved for a body that can't be read or
decoded as a PipelineDoc at all (including the legacy envelope) or exceeds the
size cap. `5xx` is reserved for infrastructure failures (e.g. the store read
backing the resource gate). Same authz as PUT (`data_admin` on the project).

A finding looks like:

```json
{"findings":[{"path":"stages[0].components[0].config.tables[0].random","message":"missing property 'limit'","severity":"error"}]}
```

`PUT` and preview answer `403` instead of findings in two cases, both only for a
user who is not a superadmin: the doc adds, changes or removes a `resources`
block, or `gateway.chunkSize` or `gateway.targetFileSize` is above the bound of
the pipeline policy. `validate` reports both as findings. Every other error is a
`400` with findings, the same for every user: the fixed bounds of the gateway
settings, the operator's ceilings (`gatewayLimits`) and `resources.max` hold for
superadmins too.

`path` is a dotted/indexed pointer into the doc, `message` is human-readable,
`severity` is `"error"` or `"warning"`. `PUT` and `validate` share the exact
same finding shape.

A legacy envelope body (`apiVersion`/`kind`/`metadata`/`spec`) fails strict
decoding — both `PUT` and `validate` return `400` with a pointed finding
naming the offending key ("legacy Kubernetes CR format — Datuplet pipelines
are envelope-free now; see docs/pipeline-api.md").

**Concurrency:** `PUT` is last-write-wins — there is no optimistic locking
(no ETag / version check). A concurrent editor's save silently overwrites
yours. See [docs/known-limitations.md](known-limitations.md).

## Previews

A preview runs a PipelineDoc for real, with outputs redirected to per-preview
scratch namespaces, and returns a result document. Nothing is saved as a
pipeline and no real table is written. The CLI front end is
`datuplet preview` ([agent-quickstart](agent-quickstart.md), Step 3b). All
routes need `data_admin` on the project and are registered only when the
deployment has K8s, the DB, the signer and `DATUPLET_LAKEKEEPER_URL`
(otherwise they return 404).

| Endpoint | Behavior |
|---|---|
| `POST /api/v1/projects/{pid}/previews` | Create. Body `{"doc": <PipelineDoc>, "workspace", "row_limit", "timeout_seconds", "ttl_seconds", "until_stage"}`; only `doc` is required. `202 {"id","workspace","phase","scratch_namespaces","expires_at"}`. `400 {"error","findings"}` for validation findings (same gates as `PUT`, same finding shape, and the same `403`) or a bad request (unknown `until_stage`, out-of-range value). `409 {"error":"too_many_previews","running_in_workspace","running_in_project","live_in_project"}` past a cap. |
| `GET /api/v1/projects/{pid}/previews?workspace=W` | List one workspace (default `default`; `*` = all), newest first. `{"previews":[{"id","workspace","phase","doc_name","until_stage","created_at","expires_at"}],"next_cursor"}`; `?limit=` and `?cursor=` page. |
| `GET /api/v1/projects/{pid}/previews/{id}[?resample=true]` | The result document (below). `404` if unknown. After cleanup it still returns `200` until the row is evicted: the cached document if it was assembled before the purge, otherwise stages only with the warning `outputs purged before the result was assembled`. |
| `POST /api/v1/projects/{pid}/previews/{id}/cancel` | `202`. Cancels a running preview; the running stage's output is discarded, tables committed by earlier stages stay until TTL. |
| `DELETE /api/v1/projects/{pid}/previews/{id}` | Cancel if running, purge scratch tables and namespaces now (synchronous), `204`. Idempotent. `502 purge_failed` leaves the row for the sweeper. |
| `DELETE /api/v1/projects/{pid}/previews?workspace=W` | Purge every preview in a workspace (the `workspace` parameter is required). `202 {"deleted":[ids],"failed":{id: message}}`. |

**Request bounds** (defaults in parentheses): `row_limit` 1..100000 (1000), a
per-output-table row cap; `timeout_seconds` 30..3600 (300); `ttl_seconds`
60..86400 (3600), how long the preview is kept after it finishes;
`workspace` matches `^[a-z0-9][a-z0-9-]{0,62}$` (`default`); `until_stage`
names a stage of the doc and drops every later stage.

**Caps.** Exceeding any cap returns `409 too_many_previews`. Set `0` to disable
a cap.

| Cap | Chart value | Env var | Default |
|---|---|---|---|
| Pending/Running previews per workspace | `previews.maxRunningPerWorkspace` | `DATUPLET_PREVIEW_MAX_RUNNING_PER_WORKSPACE` | 2 |
| Pending/Running previews per project | `previews.maxRunningPerProject` | `DATUPLET_PREVIEW_MAX_RUNNING_PER_PROJECT` | 8 |
| Previews not yet cleaned up, per project | `previews.maxPerProject` | `DATUPLET_PREVIEW_MAX_PER_PROJECT` | 50 |

**Lifecycle.** `Pending` -> `Running` -> a terminal phase (`Succeeded`,
`FailedUser`, `FailedApplication`, `Cancelled`, `Expired`). A preview's `expires_at` starts at
`created + timeout + ttl`; once it reaches a terminal phase it resets to
`completed_at + ttl_seconds`; a sweeper in pipeline-api cancels, purges the scratch
tables, drops the namespaces and deletes the PipelineRun.

**Result document.** Top level: `id`, `workspace`, `phase`, `message`,
`created_at`, `started_at`, `completed_at`, `expires_at`, `row_limit`,
`until_stage`, `doc_name`, `stages`, `outputs`, `warnings`, `result_ready`.
The first `GET` after a terminal phase assembles the document (reads table
info, a row sample per table through the query worker, and the log tails) and
caches it; this can take up to ~30 s per table. Until then `result_ready` is
`false`; clients should stop polling on a terminal `phase` plus
`result_ready: true`. `?resample=true` retries the samples that are missing.

- `stages[]`: `name`, `phase`, `duration_ms`, `message`, `components[]` with
  `name`, `phase`, `exit_code`, `message`, `log_tail` (component container) and
  `gateway_log_tail` (gateway sidecar), both last 200 lines, filled only for failed
  components (`null` otherwise, or when the tail is empty or could not be fetched). Log tails exist only while the Job pods do (up to 1 h after the stage finishes). A
  component that hit the preview timeout carries its last log line in `message`.
- `outputs[]`: `stage`, `component`, `bucket` and `table` (logical, as in the
  doc), `scratch_table` (`<scratch namespace>.<table>`, queryable with
  `datuplet query` or `POST .../query`), `rows`, `at_cap` (`rows >= row_limit`,
  so the data was truncated), `schema` (`name`, `type`, `nullable`),
  `columns_hint` (the schema in the doc's `columns:` vocabulary; a type with no
  equivalent is hinted `string` plus a warning), `sample` (`columns`, `rows`,
  `truncated`; up to 20 rows, `null` if sampling failed).
- `warnings[]`: non-fatal notes: skipped samples, unavailable log tails,
  `samples unavailable: query service disabled`, `outputs purged before the
  result was assembled`.

**How the doc is rewritten (where a preview diverges from a run).** The scratch
namespace for bucket `B` is `pv-<id8>-B` (`id8` = first 8 characters of the
preview id; cut to 63 characters). Every output bucket is rewritten to its
scratch namespace, and so is every input that reads a bucket an *earlier stage*
of the same doc produces: a bucket that exists for real and is also produced
earlier in the doc is read from scratch in a preview. Inputs that read
buckets no earlier stage produces read the real tables, and those reads are not
capped. Table names are never rewritten. The synthesized pipeline name is
`preview-<id8>`. Because every preview starts from empty scratch tables,
`append` and `replace` write modes are indistinguishable in a preview.
Separately from previews, the gateway fails a component that reads a table
its `inputs` do not cover, or writes one its `outputs` do not cover.

## Run locally

### 1. Start Postgres

```bash
docker run -d --name datuplet-pg -e POSTGRES_PASSWORD=dev \
  -p 5432:5432 postgres:16
export DATABASE_URL="postgres://postgres:dev@localhost:5432/postgres?sslmode=disable"
```

### 2. Build

```bash
make build-pipeline-api
```

### 3. Seed an admin user and project

```bash
./bin/pipeline-api admin create-user --email=you@example.com --password=changeme
./bin/pipeline-api admin create-project --name=acme
./bin/pipeline-api admin grant --user=you@example.com --project=acme --role=admin
```

### 4. Run the server

```bash
SIGNING_KEY_FILE=/path/to/priv.pem \
./bin/pipeline-api serve --addr=:8081
```

### 5. Try the API

```bash
# login → sets cookie in /tmp/cookies
curl -sS -c /tmp/cookies -X POST -H 'Content-Type: application/json' \
  -d '{"email":"you@example.com","password":"changeme"}' \
  http://127.0.0.1:8081/api/v1/auth/login -i

# whoami
curl -sS -b /tmp/cookies http://127.0.0.1:8081/api/v1/auth/me

# list your projects
curl -sS -b /tmp/cookies http://127.0.0.1:8081/api/v1/projects

# logout
curl -sS -b /tmp/cookies -X POST http://127.0.0.1:8081/api/v1/auth/logout
```

## Config

| Variable | Default | Purpose |
|---|---|---|
| `PIPELINE_API_ADDR` | `:8081` | HTTP listen address |
| `DATABASE_URL` | (required in cluster mode) | Postgres DSN |
| `PIPELINE_API_COOKIE_SECURE` | `false` | Require HTTPS for session cookie (set `true` in prod) |
| `SIGNING_KEY_FILE` | — | Path to RS256 private key PEM. Required for run-token minting and OIDC discovery. |
| `PIPELINE_API_PUBLIC_URL` | — | Public base URL advertised in OIDC discovery doc (`/.well-known/openid-configuration`). Lakekeeper polls this. |
| `OPENFGA_URL` | `http://openfga.openfga.svc.cluster.local:8080` | OpenFGA HTTP address. |
| `OPENFGA_API_KEY` | — | OpenFGA preshared key. |
| `OPENFGA_STORE_NAME` | `datuplet` | OpenFGA store to resolve by name. |
| `OPENFGA_MODEL_VERSION` | — | Lakekeeper model version to pin (chart: `fgaModel.version`). Unset disables authorization and the routes that need it. |
| `DATUPLET_LAKEKEEPER_URL` | — | Lakekeeper REST catalog base URL. Required for storage browse proxy. |
| `PIPELINE_API_UI_DIR` | — | Filesystem path to the `ui/product/` directory. Set to `/app/ui/product` in the Docker image. |

When `DATABASE_URL` is unset the server runs in reduced mode exposing only `/healthz` and (when `SIGNING_KEY_FILE` is set) `/api/v1/auth/jwks.json` and `/.well-known/openid-configuration` (plus `/healthz/authz`, `/api/v1/version` and `/metrics`).

### Authorization readiness

pipeline-api starts without the authorization model, which Lakekeeper installs later, and
resolves it in the background. Pod readiness (`/healthz`) does not wait for it.

`GET /healthz/authz` (no auth) answers `200 {"authz":"ready"}`, `503 {"authz":"not_ready"}`,
or `200 {"authz":"disabled"}`. It reports that the model has been resolved; it does not probe
OpenFGA afterwards.

Until ready, every route that needs authorization (projects, pipelines, runs, previews,
secrets, storage, component admin, apps, both query surfaces, `/internal/v1/*`
except `/internal/v1/runs/*`,
`/api/v1/auth/me` and `/api/v1/query/token`) answers 503:

```json
{"error": "authorization is not ready yet, retry later", "kind": "authz_not_ready"}
```

## Auth

Three token types are in play. See [`docs/auth-flow.md`](auth-flow.md) for the full lifecycle.

| Token | Minted by | Lifetime | Used by |
|-------|-----------|----------|---------|
| Session cookie | `POST /api/v1/auth/login` | 24 h sliding | Browser — all human-facing API routes |
| Run JWT (RS256) | `tokens.MintRunToken` at trigger | 24 h | DG sidecar + TableCommit; lakekeeper verifies |
| Impersonation JWT (RS256) | `tokens.MintImpersonation` per storage request | 5 min | Storage browse proxy → lakekeeper |

**No `revoked_tokens` denylist.** Cancellation revokes the FGA tuples of the synthetic run identity (blast radius ≤ 15 s from cancel to DG stopping storage I/O).

## JWT + JWKS

pipeline-api publishes its RS256 public key at `GET /api/v1/auth/jwks.json`. Lakekeeper fetches the OIDC discovery doc at `/.well-known/openid-configuration` and from there the JWKS endpoint.

### Generating a keypair

```bash
pipeline-api admin keygen --private-out priv.pem --public-out pub.pem
```

Writes a 2048-bit RSA keypair. `priv.pem` is mode 0400, `pub.pem` is mode 0444. Pass `--bits 4096` for a larger key; `--force` to overwrite existing files.

### Enabling JWKS

```bash
SIGNING_KEY_FILE=/etc/pipeline-api/priv.pem \
PIPELINE_API_PUBLIC_URL=https://pipeline-api.example.com \
  ./bin/pipeline-api serve --addr=:8081
```

```bash
curl -s http://127.0.0.1:8081/api/v1/auth/jwks.json
# → {"keys":[{"kty":"RSA","use":"sig","alg":"RS256","kid":"key-1","n":"...","e":"AQAB"}]}

curl -s http://127.0.0.1:8081/.well-known/openid-configuration
# → {"issuer":"https://…","jwks_uri":"https://…/api/v1/auth/jwks.json","…"}
```

When `SIGNING_KEY_FILE` is unset, both endpoints return 404.

### Key rotation

To rotate without downtime:
1. Write the new PEM to the `signing-key` Secret under a fresh key.
2. Update `SIGNING_KEY_FILE` + `SIGNING_KEY_ID` in the Deployment; `kubectl rollout restart`.
3. Lakekeeper re-fetches the JWKS at its configured polling interval.
4. Tokens minted by the old key remain valid until they expire (24 h for run tokens). Schedule rotations so the old key is advertised at least `RunTokenLifetime` past the switchover.

## Admin CLI

```bash
pipeline-api admin create-user --email EMAIL --password PW
pipeline-api admin create-project --name NAME
pipeline-api admin grant --user EMAIL --project NAME --role admin|user
pipeline-api admin keygen --private-out priv.pem --public-out pub.pem
pipeline-api admin lakekeeper-bootstrap  # bootstrap lakekeeper warehouse (cluster deploy)
```

All admin commands (except `keygen`) require `DATABASE_URL`. `create-user` and `create-project` error on re-run (unique constraint); `grant` upserts the role.

## Runs

### Create a project with its K8s namespace + lakekeeper Project

```bash
./bin/pipeline-api admin create-project --name=acme
./bin/pipeline-api admin grant --user=you@example.com --project=acme --role=admin
```

Project provisioning creates the `datuplet-<uuid>` K8s namespace (labelled `datuplet.io/project-id`), creates the lakekeeper Project, and writes FGA tuples for the admin user.

### Upload a pipeline

The example files under `examples/pipelines/` are plain PipelineDocs (no
envelope, no bundled `PipelineRun`) — `PUT` stores the doc as-is; runs are
triggered separately via the `POST .../runs` call below.

```bash
PID=<project-uuid>
curl -sS -b /tmp/cookies -X PUT \
  --data-binary @examples/pipelines/simple-http-extract.yaml \
  -H 'Content-Type: application/yaml' \
  http://127.0.0.1:8081/api/v1/projects/$PID/pipelines/simple-pipeline -i
```

Or, using the CLI (see [docs/agent-quickstart.md](agent-quickstart.md) for the
full loop):

```bash
datuplet pipeline put -f examples/pipelines/simple-http-extract.yaml
datuplet trigger simple-pipeline
```

### Trigger a run

```bash
curl -sS -b /tmp/cookies -X POST \
  http://127.0.0.1:8081/api/v1/projects/$PID/pipelines/simple-pipeline/runs \
  -H 'Content-Type: application/json' -d '{}'
# → 201 {"id":"…","status":"Pending","k8s_ns":"…"}
```

The body may be empty. Its only field is `fullRefresh` (boolean, default
`false`); an unknown field or anything after the object is a `400`. With
`{"fullRefresh": true}` every component reads its `read.mode: new` inputs in
full again and its `append` outputs are replaced
([incremental.md](incremental.md#full-refresh)). Every component also starts
from no [state](incremental.md#cursors-and-component-state), and the `append`
outputs of one that had state are replaced too. If no input of the
pipeline has `read.mode: new` and no component has stored state, the run starts
all the same and the answer has a `warning`.
Run objects of such a run have `"full_refresh": true`.

What happens behind the scenes (see `K8sBackend.TriggerRun`):

1. FGA check: `mustHaveRelation("data_admin")` on the project.
2. `INSERT run_tuples (committed=false)` — crash-recovery breadcrumb.
3. `authzr.WriteTuples(...)` — grants the synthetic run identity `create` + `write` on the run's warehouse (`select` if the pipeline has no outputs).
4. Mint RS256 run JWT (`sub=<run-uuid>`, `aud=datuplet-catalog`, 24 h). Create K8s Secret + PipelineRun CR.
5. `UPDATE run_tuples (committed=true)` — best-effort observability marker.
6. The pipeline-operator picks up the PipelineRun, launches one Job per component. DG sidecar mounts the run JWT at `/var/run/secrets/datuplet-runtoken/token` and uses it for every lakekeeper call.
7. The pipeline-api observer mirrors PipelineRun status into the `runs` Postgres table.
8. On cancel, or on the reaper tick after completion, every FGA tuple of the synthetic run identity is deleted (see `docs/auth-flow.md` Leg 5).

### List + inspect runs

```bash
curl -sS -b /tmp/cookies http://127.0.0.1:8081/api/v1/projects/$PID/runs
curl -sS -b /tmp/cookies http://127.0.0.1:8081/api/v1/projects/$PID/runs/<id>
```

`GET /api/v1/projects/{pid}/runs` returns a paged envelope, not a bare array:

```json
{
  "runs": [
    {
      "id": "…", "project_id": "…", "pipeline_id": "…", "pipeline_name": "daily-sync",
      "phase": "Succeeded", "current_stage": "load", "message": "",
      "created_at": "2026-07-05T12:00:00Z",
      "started_at": "2026-07-05T12:00:01Z",
      "completed_at": "2026-07-05T12:03:44Z"
    }
  ],
  "next_cursor": "eyJ0IjoiMjAyNi0wNy0wNVQxMjowMDowMFoiLCJpIjoiLi4uIn0="
}
```

Each run object gains `started_at`, `completed_at` (both omitted until set), and `pipeline_name` (joined from the pipeline row).

Query parameters (all optional):

| Param | Meaning |
|-------|---------|
| `limit` | Page size, clamped to 1..200 (default 50). |
| `cursor` | Opaque keyset cursor copied from a prior response's `next_cursor`. Omit for page 1. An invalid/tampered cursor returns 400. |
| `pipeline` | Case-insensitive substring match on pipeline name. |
| `pipeline_id` | Exact pipeline UUID. Invalid UUID returns 400. |
| `phase` | One of `Pending`, `Running`, `Succeeded`, `FailedUser`, `FailedApplication`, `Cancelled`, `Expired`. Unknown value returns 400. |

Pages are ordered newest-first. `next_cursor` is `null` (JSON) once there are no more rows.

`GET /api/v1/projects/{pid}/runs/{id}` returns the same run object plus a `timeline` array reconstructed from the persisted stage-status snapshot:

```json
{
  "id": "…", "phase": "Succeeded", "…": "…",
  "timeline": [
    {
      "name": "extract", "phase": "Succeeded",
      "started_at": "2026-07-05T12:00:01Z", "completed_at": "2026-07-05T12:01:10Z",
      "duration_ms": 69000, "message": "",
      "imported": [{ "kind": "table", "bucket": "raw", "table": "orders", "label": "raw.orders" }],
      "exported": [{ "kind": "bucket", "bucket": "staging", "label": "staging" }]
    }
  ]
}
```

`imported`/`exported` entries describe tables or buckets declared in the pipeline YAML for that stage; `kind` is `"table"` or `"bucket"`. `timeline` is `null` when no stage-status snapshot has been recorded yet for the run.

`GET /api/v1/projects/{pid}/runs/{id}/commits` returns, per component, how that run read each input and what it committed:

```json
{
  "full_refresh": false,
  "components": [
    {
      "component": "load",
      "inputs": [
        { "name": "orders", "table": "raw.orders", "mode": "new", "from_snapshot_id": "41", "to_snapshot_id": "57" },
        { "name": "events", "table": "raw.events", "mode": "window", "last": "7d" },
        { "bucket": "lake", "mode": "all" }
      ],
      "commit": {
        "intent_id": "…", "completed_at": "2026-07-05T12:01:09Z",
        "tables": [{ "table": "mart.orders", "snapshot_id": "912", "files": 1, "rows": 250 }]
      }
    }
  ]
}
```

`commit` is absent when the component committed nothing in that run. Snapshot ids are strings. Only inputs of mode `new` have a range: without `from_snapshot_id` the run read the whole table (a full refresh). The other inputs come from the pipeline document as it is now, since a run does not store its own. Same permission as the run itself.

### Cancel a run

```bash
curl -sS -b /tmp/cookies -X POST \
  http://127.0.0.1:8081/api/v1/projects/$PID/runs/<id>/cancel
```

Cancel order: the run's FGA tuples deleted first → pod annotated `datuplet.io/cancel=true` → PipelineRun CR deleted → Postgres phase set to Cancelled. DG's next lakekeeper call is refused within ≤15 s.

## Component state

What a pipeline's components keep between runs. See
[incremental.md](incremental.md#state-and-recovery) for the terms. All routes are
under `/api/v1/projects/{pid}/pipelines/{name}`.

| Endpoint | Needs | Behavior |
|---|---|---|
| `GET …/state` | `describe_effective` | `{"pipeline", "components": [...]}`, every component of the saved document in order: `component`, `epoch`, `version`, `checkpoints` (by input: `table`, `table_uuid`, `snapshot_id` as a string), `state`, `updated_at`, `active_run_id` (the unfinished run that holds it), `last_commit` (`run_id`, `completed_at`, `tables` with `table`, `snapshot_id`, `files`, `rows`; `inputs`) and `unresolved` (`intent_id`, `state` `prepared` or `blocked`, `reason`, `run_id`, `tables`, `prepared_at`). |
| `POST …/state/reset` | `data_admin` | Body `{"component": "<name>"}` or `{"all": true}`; anything else is `400`. Clears checkpoints and state. `200 {"reset": n}`, with a `warning` when a run is in progress. `404` unknown component, `409` while a commit is unresolved. |
| `POST …/state/abandon` | `data_admin` | Body `{"component": "<name>"}`. Drops the unresolved commit without advancing anything. `200` with `component`, `intent_id`, `run_id`, `state`, `reason`, `tables` (`table`, `mode`, `status` `committed` / `not_committed` / `unknown`, `snapshot_id`) and `warning`. `404` no unresolved commit. `409` while the run holding the component is unfinished, while a finished run that had begun the component may still be committing (its pods must be gone and its access revoked, see [incremental.md](incremental.md#state-and-recovery)), and when a run resolved the commit meanwhile. |

Reset and abandon need `Content-Type: application/json` (`415` otherwise), and
refuse a request with the session cookie that a browser marks as coming from
another origin (`403`). They are logged with the user's id.

## Config additions (K8s cluster mode)

| Variable | Default | Purpose |
|---|---|---|
| `KUBECONFIG` | — | Path to kubeconfig. Ignored in-cluster. |
| `PIPELINE_API_IN_CLUSTER` | `false` | Set `true` when running as a K8s Pod (uses in-cluster config). |

## Browser UI

`ui/product/` is the browser UI, served by pipeline-api at `/ui/*` when `PIPELINE_API_UI_DIR` is set. The Docker image COPYs the directory to `/app/ui/product`; the K8s Deployment sets the env var accordingly. Leaving the env var unset makes `/ui/` return 404.

### Pages

| Path | Purpose |
|------|---------|
| `/ui/login` | Email + password → `POST /api/v1/auth/login` (session cookie) |
| `/ui/pipelines` | List the active project's pipelines |
| `/ui/pipelines/_new` | Create a new pipeline (registry-driven builder or raw YAML) |
| `/ui/pipelines/:name` | View / edit / delete a pipeline; registry-driven builder (schema form or raw YAML) |
| `/ui/pipelines/:name/trigger` | `POST .../runs` and jump to run detail |
| `/ui/runs` | 100 most-recent runs; refreshes every 5s |
| `/ui/runs/:id` | Live run detail; polls every 2s until terminal; Cancel |
| `/ui/storage` | Browse Iceberg tables in the data lake |
| `/ui/components` | Component catalog: registered components, versions table, and config-schema docs |
| `/ui/settings/secrets` | Write-only project secret management (key names + timestamps; values never shown) |

### Registry-driven UI

The catalog and the pipeline builder are driven by the component registry
(the `GET /api/v1/components` endpoints below).

- **Component catalog** (`/ui/components`) lists every registered component,
  with a deprecated badge where applicable. Opening one
  (`/ui/components?name=<n>`) shows a versions table (version, image,
  prerelease flag) and the rendered config-schema documentation for one
  version — the `defaultVersion` if set, else the first non-prerelease version,
  else the first listed.
- **Pipeline builder** (`/ui/pipelines/:name` and `/ui/pipelines/_new`,
  RFC 027 §6) is a **form-first builder over the full stored PipelineDoc** —
  left outline (stages → component cards), a main editor panel for the
  selected component, and a topbar mode toggle `[Form | YAML]`. The form is a
  recursive renderer over the component's `configSchema` (the "Form Subset",
  see [docs/components.md](components.md)); an out-of-subset node (third-party
  schemas only — built-ins always lint clean) falls back to a JSON sub-editor
  for that node alone, never the whole form.
- **YAML mode is two-way**, over the same in-memory doc — not a one-way
  emitter. `[Form → YAML]` serializes the live doc via a vendored `js-yaml`;
  `[YAML → Form]` parses the textarea back onto the doc. A parse error keeps
  you in YAML mode with the message shown inline; nothing is lost or silently
  dropped. Save sends JSON from form mode and the raw YAML text from YAML mode
  (the server validates either way).
- **Hidden-subtree preservation**: the form renders and mutates only the paths
  it has controls for. Anything else — notably each component's `resources`
  block, and any config subtree shown as a JSON fallback — rides along
  untouched and survives a form-mode save byte-for-byte.
- **Secret fields** — config properties flagged `x-datuplet-secret` — render as
  a picker of `$[<key>]` references. The key names come from the project's
  write-only secrets API (`GET /api/v1/projects/{pid}/secrets`); a **manage
  secrets** link points to `/ui/settings/secrets`. A plaintext secret cannot be
  entered.
- **Inputs and Outputs sections** (each hidden when the component declares
  `io.inputs` / `io.outputs: none`) — list editors over the entries: table or
  bucket, alias, write mode, `partitionBy` and `columns`. **+ Add input
  table…** opens a modal picker with two groups: tables **produced upstream**
  (earlier stages' `outputs` entries, plus names resolved via the
  `x-datuplet-produces` schema-root annotation) and tables **in storage**
  (`GET /api/v1/storage/projects/{pid}/tables`), searchable and multi-select.
  Validation findings are shown on the row they are about.
- The **`resources` field is YAML-only** — the builder never renders a control
  for it and never emits a change to it via the form. Changing any component's
  `resources` requires superadmin: on save, the diff-gate rejects (403) a
  non-superadmin whose save *adds or modifies* a `resources` block (an
  unchanged resubmission passes), and any value over the registry
  `resources.max` is rejected (400).

### Architecture notes

- **No build step.** Vanilla HTML + native ES modules. Editing the UI is one save-and-refresh.
- **Server-side routing**: `mux.Handle("GET /ui/", …)`. `pkg/pipelineapi/http/static_handler.go` serves files; missing paths fall back to `index.html` (client-side router handles shapes like `/ui/pipelines/foo`). A traversal guard rejects requests escaping the configured root.
- **Auth** is the session cookie. The UI never touches a JWT. Pages never hold a password past the login POST.
- **Polling**: `pages/runs.js` refreshes every 5s; `pages/run-detail.js` polls every 2s, auto-stops on terminal phases. Interval handles are stashed on `window.__datupletPoller`; `app.js` clears on every navigation.

### Access

- In-cluster: `http://pipeline-api.datuplet.svc.cluster.local:8081/ui/`
- OrbStack host: `http://localhost:30081/ui/` via the NodePort service.
- Production: front the pipeline-api Service with an Ingress + TLS; disable the NodePort.

### Full K8s bootstrap (OrbStack)

**Prerequisites:** OrbStack with Kubernetes enabled (the `orbstack` kubectl context must resolve). `make deploy-local` builds images straight into OrbStack's Docker daemon (no registry push) and installs the charts with `image.pullPolicy=IfNotPresent`; plain `kind` isn't supported unless you separately `kind load docker-image` every built image. Postgres and the object store come from the development-only `datuplet-dev` chart; their data lives on PVCs and does not survive `make undeploy-local`.

```bash
make deploy-local
```

What it does (see the `deploy-local` / `deploy-local-helm` Makefile targets):

1. Builds every service image (`datuplet/<name>:latest`) and the built-in component images, which `build-components-local` also re-tags as `datuplet/<name>:$(COMPONENT_TAG)` (the chart's `components.tag`, e.g. `v0.12.1`) so the ComponentDefinitions resolve (`docker-build-k8s` + `build-components-local`).
2. Runs `scripts/install.sh --with-dev-deps`, which installs `datuplet-dev` (one Postgres, one RustFS object store and their Secrets) and then the `datuplet` chart (pipeline-api, pipeline-operator, pipeline-observer, OpenFGA, Lakekeeper and the rest) with `tests/local/values-local-datuplet.yaml`, which sets `image.pullPolicy=IfNotPresent` and `components.registry=datuplet` so the built-in ComponentDefinitions point at the locally-built images.
3. Runs `./scripts/register.sh --namespace datuplet`, which `kubectl exec`s into the `pipeline-api` Pod and runs five idempotent `pipeline-api admin` steps: `lakekeeper-bootstrap` (creates the warehouse + server-admin FGA tuple), `create-user` (default admin `admin@datuplet.local` / `changeme`), `create-project` (default project `default`), `attach-warehouse`, and `grant --role admin`.

`register.sh` already seeds a default admin user + project (printed at the end of its output). To create an additional user/project instead:

```bash
kubectl -n datuplet exec deploy/pipeline-api -- pipeline-api admin create-user \
  --email you@example.com --password 'CHANGEME'
kubectl -n datuplet exec deploy/pipeline-api -- pipeline-api admin create-project \
  --name demo --creator-email you@example.com
kubectl -n datuplet exec deploy/pipeline-api -- pipeline-api admin grant \
  --user you@example.com --project demo --role admin
```

Open `http://localhost:30081/ui/` and log in.

### Undeploy / redeploy

`make undeploy-local` helm-uninstalls both releases, removes the cluster-scoped ComponentDefinitions, and deletes the `datuplet` namespace — taking the object store and Postgres PVCs, the signing-key Secret, and the CRD instances with it. It is a full teardown: the object store and database are wiped, so a subsequent `make deploy-local` starts from an empty data lake.

## Components endpoints

The component registry (RFC 026) backs the catalog page and the pipeline
builder. Both routes are behind `auth.WithUser` only — any authenticated user
can read the catalog (it *is* the shared component picker); there is no
project-scoped authz check. They register when the registry is wired. Handlers:
`pkg/pipelineapi/http/component_handlers.go`.

### List components

`GET /api/v1/components`

Returns the registered components (deprecated ones stay listed, flagged):

```json
[
  {
    "name": "sql-transform",
    "displayName": "SQL Transform",
    "description": "Run user SQL in an embedded DuckDB engine.",
    "deprecated": false,
    "defaultVersion": "1.2.0",
    "io": { "inputs": "required", "outputs": "required" },
    "versions": [
      { "version": "1.2.0", "prerelease": false, "image": "ghcr.io/datuplet/sql-transform:1.2.0" }
    ]
  }
]
```

`io` (RFC 027 §4.3) is always present with resolved mode strings — `"none"`,
`"optional"`, or `"required"` for `inputs`/`outputs` — and drives the UI's
section gating (a component declaring `inputs: none` gets no Inputs section
at all). It lives at the component-definition level, not per version.

### Get one component

`GET /api/v1/components/{name}`

Same shape as a list entry, plus `configSchema` on each version — a JSON-Schema
(draft 2020-12) string the UI renders as config docs and as the
schema-generated builder form:

```json
{
  "name": "sql-transform",
  "displayName": "SQL Transform",
  "description": "Run user SQL in an embedded DuckDB engine.",
  "deprecated": false,
  "defaultVersion": "1.2.0",
  "io": { "inputs": "required", "outputs": "required" },
  "versions": [
    {
      "version": "1.2.0",
      "prerelease": false,
      "image": "ghcr.io/datuplet/sql-transform:1.2.0",
      "configSchema": "{\"type\":\"object\",\"properties\":{ ... }}"
    }
  ]
}
```

## Storage endpoints

Browse Iceberg tables produced by pipeline runs. When `DATUPLET_LAKEKEEPER_URL` is set, storage browse routes through the lakekeeper proxy (`pkg/pipelineapi/storage/catalog_proxy.go`) using a 5-minute impersonation JWT minted per request (see `docs/auth-flow.md` Leg 4). Without it, the endpoints fall back to a directory walker (`pkg/lib/datalake`) — filesystem and MinIO warehouses both supported.

The read routes sit behind `auth.WithUser` (session-cookie auth, cluster mode) + `resolveProject()` (project membership check, see `docs/auth-flow.md`) before forwarding. The one **destructive** route (`DELETE .../tables/{ns}/{t}`) requires FGA **`data_admin`** instead — see [Delete table](#delete-table).

Identifier rules: `{ns}` and `{t}` must match `^[A-Za-z0-9_][A-Za-z0-9_.-]{0,127}$`; `{pid}` must be a UUID. The resolved table path must not escape the warehouse root (symlink rejection, canonical containment check).

### List tables

`GET /api/v1/storage/projects/{pid}/tables`

Returns every directory under the project's `tables/` prefix that contains a valid Iceberg `metadata/` subtree. Unknown projects return 200 with an empty array.

```json
{
  "tables": [
    { "namespace": "raw", "name": "products", "current_snapshot_id": 1777057648904 }
  ]
}
```

### Table info

`GET /api/v1/storage/projects/{pid}/tables/{ns}/{t}/info`

```json
{
  "metadata_location": "s3://datuplet/…/metadata/v1.metadata.json",
  "current_snapshot_id": 1777057648904,
  "snapshots": [
    { "id": 1777057648904, "timestamp_ms": 1777057648904, "operation": "append" }
  ],
  "row_count": 10,
  "data_file_count": 1
}
```

`row_count` and `data_file_count` come from the current snapshot's summary
totals (`total-records` / `total-data-files`) — no manifest walk. Both are
`null` when the snapshot summary lacks these properties (e.g. a foreign
writer that didn't populate them).

### Table schema

`GET /api/v1/storage/projects/{pid}/tables/{ns}/{t}/schema`

```json
{
  "columns": [
    { "id": 1, "name": "id", "type": "long", "nullable": false },
    { "id": 2, "name": "name", "type": "string", "nullable": false }
  ]
}
```

### Preview

`GET /api/v1/storage/projects/{pid}/tables/{ns}/{t}/preview`

Returns up to 100 rows / 1 MiB. Sets `truncated: true` if either cap is hit.
The read runs as `SELECT * FROM lk."{ns}"."{t}" LIMIT 100` inside the
query-worker sandbox (RFC 025 §4.1) — pipeline-api never touches parquet
bytes for this endpoint. Column `type` values are DuckDB type names (e.g.
`"INTEGER"`, `"VARCHAR"`), not Iceberg/Arrow ones — a v3 change from the
prior in-process Arrow scan.

```json
{
  "columns": [{ "name": "id", "type": "INTEGER" }, { "name": "name", "type": "VARCHAR" }],
  "rows": [[1, "Laptop Pro"], [2, "Wireless Mouse"]],
  "truncated": false
}
```

Preview requires the query service (`queryWorker.enabled=true`); when it
isn't configured, the endpoint returns 501 with `{"error": "...", "kind":
"query_disabled"}`. Query-service preview errors carry this
`{error, kind}` envelope, with `kind` one of: `query_disabled` (query
service not wired), `rate_limited` (a preview is already running for this
user — the per-principal preview gate caps at 1 concurrent preview),
`capacity` (query-worker is busy), `result_too_large` (schema/rows exceed
the preview byte cap), `sql_error` (lakekeeper/DuckDB rejected the
generated statement), `timeout` (query exceeded its time budget). The
shared request prologue's own errors — invalid project id (400),
unauthenticated (401), forbidden (403), and backend-not-configured (503) —
return a bare `{"error": "..."}` without a `kind`.

### Delete table

`DELETE /api/v1/storage/projects/{pid}/tables/{ns}/{t}`

Permanently deletes the table: catalog metadata **and its underlying data
files** (lakekeeper `purgeRequested=true`, via
`catalogwriter.PurgeTable`). There is no undo and no trash.

Purge rather than a metadata-only drop is deliberate — dropping metadata alone
would leave every parquet file the table wrote stranded in the bucket, still
billed and no longer reachable through any catalog.

Three ways this route differs from its read-only siblings:

- **Authorization requires FGA `data_admin`**, not just membership. That is
  the same relation gating pipeline `PUT` and run triggers, held by the
  `editor` and `admin` roles, so a project **viewer who can browse a table cannot
  delete it** (403).
- **Lakekeeper only.** The directory-walker fallback has no delete path, so an
  instance without `DATUPLET_LAKEKEEPER_URL` returns **501** rather than
  attempting deletion by path arithmetic.
- **No server-side confirmation parameter.** Confirmation belongs in the
  client, so that an API caller cannot satisfy it by hardcoding a magic value:
  the CLI requires `--confirm <ns>.<table>` and the UI requires typing the
  table reference.

```json
{ "deleted": true, "namespace": "raw", "table": "gbif_occurrences_sk" }
```

Every successful delete writes an audit line to the pipeline-api log naming
the table, project, warehouse, and acting user.

Deleting a table that no longer exists returns **404**, including when a retry
follows a request that actually succeeded — so a client that times out can
safely retry.

> **⚠️ Do not delete a table while a pipeline is writing to it.** A Data
> Gateway writer resolves its data prefix and storage credentials once when the
> writer opens and holds them for the run, so a purge does not stop it: the run
> keeps writing parquet under the old prefix and then **fails at commit**,
> where the commit re-loads the table from the catalog and finds it gone. You
> are left with a failed run *and* the files it wrote after the purge orphaned
> in the bucket (still billed, unreachable from any catalog).
>
> This is intentionally not blocked server-side. The `runs` table carries no
> output-table column, so a pre-flight check would mean reading PipelineRun
> CRDs and scanning `resolvedSpec` — and it still could not close the window,
> because a run can be triggered immediately after the check passes. A guard
> that looks authoritative but isn't would be worse than a documented
> constraint. Check for active runs before deleting — `datuplet runs list`
> (newest first, project-wide) and look for **`Pending` as well as `Running`**:
> a Pending run has not opened its writer yet but is about to, and `--phase`
> takes only one value so filtering on `Running` alone would miss it.

CLI equivalent (the `--confirm` value must exactly match the reference):

```bash
datuplet storage --remote <url> delete raw.gbif_occurrences_sk --confirm raw.gbif_occurrences_sk
```

### Compact table

`POST /api/v1/storage/projects/{pid}/tables/{ns}/{t}/compact`

Starts an on-demand bin-pack rewrite of the table's small data files, run by
the `iceberg-maintenance` component under a hidden `sys-compact-<hex16>` system
pipeline. Requires FGA `data_admin`, like delete, and a lakekeeper catalog.
Optional body: `{"target_file_size_mb": N}` (N in 16-2048, MiB). Answers `202`:

```json
{ "run_id": "<uuid>", "pipeline": "sys-compact-0123456789abcdef", "target": "raw.events" }
```

Poll the run through the regular run endpoints. Per partition, the compactor
rewrites groups of at least 5 small files; the commit is a single `replace`
snapshot.

| Status | Meaning |
|--------|---------|
| 400 | Bad identifier, unknown body key, or `target_file_size_mb` outside 16-2048 (`{"error": "validation failed", "findings": [...]}`) |
| 403 | Caller lacks `data_admin` |
| 404 | Unknown table |
| 409 `compaction_running` | A compaction for this table is Pending/Running; the body carries its `run_id` only when that run row already exists (a concurrent request holding the lock gets just `{"error":"compaction_running"}`) |
| 413 | Body over 64 KiB |
| 501 | No lakekeeper catalog configured |
| 503 | Not configured (no DB / run backend) |
| 503 `compaction_busy` | This replica's admission limit (half the DB pool, at least 1) is full; retry later |
| 503 `compactor_unavailable` | The `iceberg-maintenance` component is not registered |

The same component also works as an ordinary pipeline stage (declare the
table as the stage's output). CLI: `datuplet storage --remote <url> compact <ns>.<table>`
with `--wait` (block until the run is terminal), `--timeout` (cap on `--wait`,
default 1h; the run keeps going after expiry), `--json` and
`--target-file-size-mb`. The storage UI offers it on the table page.

### Errors

| Status | Meaning |
|--------|---------|
| 400 | Invalid project UUID, `ns`/`t` fails identifier regex, resolved path escapes the warehouse root, or (preview only) `sql_error` — lakekeeper/DuckDB rejected the statement |
| 401 | No valid session cookie (cluster mode only) |
| 403 | Not a member of the requested project — or, for `DELETE`, a member lacking `data_admin` |
| 404 | Table or its metadata not found |
| 408 | Preview only: `timeout` — query exceeded its time budget |
| 413 | Preview only: `result_too_large` — table too wide/large to preview |
| 429 | Preview only: `rate_limited` — a preview is already running for this user |
| 500 | Unexpected error reading warehouse or scanning table |
| 501 | Preview: `query_disabled` — query service not configured. `DELETE`: no lakekeeper catalog configured, or the catalog does not support purge |
| 503 | Storage service disabled (missing env config), OpenFGA unreachable, or (preview only) query-worker `capacity` |

## Observer + reaper split

The pipeline-observer process runs as a separate Deployment (single replica). It hosts a PipelineRun controller backed by an in-memory coalesce layer (`coalesce.go`), and the reaper runs as its own `pipeline-api-reaper` CronJob.

**Observer.** One `manager.Manager` hosts a PipelineRun controller filtered by the `datuplet.io/run-id` label. On every change the reconciler parses `metadata.resourceVersion`, builds a `RunStatus`, and hands it to the coalesce decorator. Coalesce drops identity writes. Writes that make it through hit `store.UpdateRunPhase`, gated on `($rv = 0 OR $rv > observed_rv)`. The DELETE event handler calls `coalesce.Forget(key)` synchronously.

`runServe` blocks on `obs.WaitForCacheSync(ctx)` (2-minute timeout) before opening the HTTP listener.

**Reaper CronJob.** `pipeline-api reap-once` is a subcommand that opens the DB pool + in-cluster client, runs `k8s.ReapOnce`, and exits. It exits with code 2 on schema-version mismatch. The CronJob (`charts/datuplet/templates/reaper/cronjob.yaml`) runs every 5 minutes with `concurrencyPolicy: Forbid`. `ReapOnce` deletes stale PipelineRuns (listed cluster-wide via the ClusterRole) and sweeps orphaned run Secrets by iterating project namespaces (`namespaces: list`). Secret deletion needs per-project-namespace Secret access, which the Helm chart provides by running the reaper under the `pipeline-api` ServiceAccount — project provisioning binds that SA to the per-namespace `datuplet-secrets` Role (RFC 026 §4.9; no cluster-wide Secret verbs).

The same tick revokes the FGA tuples of finished runs (`docs/auth-flow.md` Leg 5), even if the Kubernetes cleanup failed. It is the only thing that does so for a run that completes normally; while the CronJob is suspended, finished runs keep their grants. If OpenFGA is unavailable it keeps the `run_tuples` rows for the next tick.

**Deploy order.** Always roll pipeline-api first (it owns migrations), then apply the CronJob. On rollback, suspend the CronJob first:

```bash
kubectl -n datuplet patch cronjob pipeline-api-reaper \
  -p '{"spec":{"suspend":true}}'
# …roll pipeline-api back…
kubectl -n datuplet patch cronjob pipeline-api-reaper \
  -p '{"spec":{"suspend":false}}'
```

**Metrics.** `/metrics` on :8081:

- `pipelineapi_reconcile_events_total`
- `pipelineapi_db_updates_total{outcome=applied|coalesced|stale|error}`
- `pipelineapi_informer_cache_size`
- `pipelineapi_reconcile_duration_seconds`

## What's NOT here yet

- Secrets management REST API (placeholder kubectl recipe in the UI)
- YAML editor with syntax highlighting (plain textarea for MVP)
- NetworkPolicy isolating per-project namespaces
- Per-project S3 buckets (single shared bucket today)

See `docs/auth-flow.md` for the current token lifecycle.
