# sql-transform

A Datuplet component that runs user-supplied SQL inside an embedded DuckDB engine, reading inputs and writing outputs through the DataGateway sidecar. RFC 010 v3 — DG-mediated I/O. The component holds zero S3 / lakekeeper credentials; DG owns the data plane.

## Quick start

```yaml
- name: transform
  components:
    - name: sql-transform
      component: sql-transform
      inputs:
        - table: raw.orders
        - table: raw.customers
      outputs:
        - table: curated.order_summary
      config:
        sql: |
          CREATE TABLE order_summary AS
          SELECT
            c.country,
            SUM(o.total) AS total_revenue,
            COUNT(*) AS order_count
          FROM orders o
          JOIN customers c ON o.customer_id = c.id
          GROUP BY c.country;
```

The SQL string contains zero environment-specific values: no S3 URLs, no bucket prefixes, no run IDs. Inputs and outputs are referenced by their declared names only.

## DuckDB engine

The component embeds DuckDB **2.0.0** (`duckdb-go/v2 v2.20000.0`). Engine
resources are set from `config` (all optional): `memory` (DuckDB
`memory_limit`, default `1GB`), `max_temp_size` (`max_temp_directory_size`,
default `6GB`, a hard cap on spill), `threads` (default `2`), `temp_directory`
(default `/tmp/duckdb-spill`). No other DuckDB settings are exposed and no
compatibility flags are set, so the 2.0 dialect applies as documented in the
[migration guide](https://duckdb.org/docs/2.0/operations_manual/migration.html):
`~`/`!~` match partially; `!` binds tighter; `x -> …` lambdas are disabled
(`lambda x : …`); by-zero integer `//` and `%`, DECIMAL `//` and `%`, and
FLOAT/DOUBLE `//` raise (DOUBLE `%` by zero returns NaN); an untyped `NULL`
column keeps type `NULL`; `X'…'`/`B'…'` literals are BLOB/BITSTRING;
`MERGE INTO` raises on a doubly matched target row. ICU collations and
time-zone functions work without `LOAD icu`; the extension is statically
linked into the engine. An output declared as a VIEW evaluates lazily during
the write, so a by-zero error there fails the run as an application error
(exit 20) rather than a SQL error; materialize with `CREATE TABLE … AS` or
guard with `TRY(…)` / `NULLIF`.
An output column whose type is `NULL` (an untyped `SELECT NULL AS x`, which 1.5 silently made INTEGER) is rejected as a user error that names the column and the cast to apply (`CAST(NULL AS VARCHAR) AS x`); Iceberg has no NULL type. The check runs for all outputs before any is written. A nested column containing NULL (e.g. `[NULL]`) gets a different message with no cast hint, because nested types are not supported as output columns.

## How inputs and outputs map to SQL

The component is a thin shell around DuckDB. Before your SQL runs, the component pre-registers each declared input as a **DuckDB view**. After your SQL completes, the component reads back each declared output by **selecting from a DuckDB table or view your SQL created** and streams the rows to DG.

**Inputs → DuckDB views.** Each declared input is registered as a DuckDB view. `<view_name>` is `alias` if set, otherwise the table name. Inputs are fetched from DataGateway as parquet and staged on the component's ephemeral disk; only one HTTP read buffer is in memory at a time. Internally:

1. Component opens an `OpenReader(FORMAT_PARQUET)` on the input and takes the gateway's HTTP read endpoint from the reply (gRPC's 64 MiB message cap rules it out for large source files).
2. It `GET`s the stream chunk by chunk, streaming each response body to its own parquet file under the work dir (`io.Copy`, ~32 KiB resident), until the gateway sets `X-Datuplet-Is-Last`. Once all files are written it acknowledges a `new` input as read.
3. It runs `CREATE VIEW <view_name> AS SELECT * FROM read_parquet([<chunk files>])` and then the user SQL; DuckDB scans the staged files lazily, row group by row group.

Your SQL then uses `<view_name>` directly:

```yaml
inputs:
  - table: raw.orders              # → DuckDB view  orders
  - table: raw.products
    alias: prod                    # → DuckDB view  prod   (NOT products)
config:
  sql: |
    -- Note: FROM uses the alias or table name, NEVER the bucket.
    -- "FROM raw.orders" or "FROM raw.products" would fail to resolve.
    SELECT o.*, prod.name AS product_name
    FROM orders o
    JOIN prod ON o.product_id = prod.id;
```

Each input's parquet chunks are staged on the component's local ephemeral disk and read lazily through `read_parquet`; nothing beyond one HTTP read buffer is resident in memory.

**Outputs → DuckDB CREATE TABLE.** For each table entry in `outputs`, the component runs (roughly):

```sql
COPY <sdk_name> TO '<staged>.parquet' (FORMAT PARQUET, COMPRESSION SNAPPY);
```

`<sdk_name>` is `alias` if set, otherwise the table name. You're responsible for **creating a DuckDB table or view by that exact name** somewhere in your SQL:

```yaml
outputs:
  - table: curated.order_details   # → component does  COPY order_details TO ...
    write: {mode: append}
  - table: curated.revenue_by_country
    alias: revenue                 # → component does  COPY revenue TO ...
config:
  sql: |
    -- Output #1: must produce a DuckDB table/view named `order_details`.
    CREATE TABLE order_details AS
    SELECT o.id AS order_id, c.name AS customer_name, o.total
    FROM orders o
    JOIN customers c ON o.customer_id = c.id;

    -- Output #2: the alias is `revenue`, so create `revenue` (NOT revenue_by_country).
    CREATE TABLE revenue AS
    SELECT c.country, SUM(o.total) AS total_revenue
    FROM orders o
    JOIN customers c ON o.customer_id = c.id
    GROUP BY c.country;
```

Iceberg-side: each entry's `table` is the **physical** target (lakekeeper namespace + table). `alias` only changes what the user writes inside the SQL string.

**What if I forget to create an output table?** The `COPY <sdk_name> TO ...` fails with a DuckDB error and the component exits with `FailedUser`.

**What if I create extra DuckDB tables that aren't declared as outputs?** They're discarded when the component exits — DuckDB is in-memory (with optional spill to `/tmp/duckdb-spill`). Use them freely as intermediates.

**What if an input has zero rows?** The view has the input's columns and no rows, so the same SQL runs. See [Empty-input semantics](#empty-input-semantics).

## Inputs

Each table entry in `inputs` is a DuckDB view registered before the SQL runs. A
`bucket` entry creates no view.

| Field | Required | Description |
|---|---|---|
| `table` | yes | `<bucket>.<table>`. |
| `alias` | no | Name of the view. Defaults to the table name. Needed when two inputs have the same table name in different buckets. |

An input is read in full unless its entry sets `read.mode: window` or `new`
([incremental.md](../../docs/incremental.md)).

## What the SQL is told

`getvariable('datuplet_refresh')` is `true` when the component starts over (a
full refresh): its `new` inputs are read in full and its `append` outputs are
replaced. For each input in `read.mode: new`,
`getvariable('datuplet_from_snapshot_<view_name>')` (`0` for the whole table)
and `getvariable('datuplet_to_snapshot_<view_name>')` give the snapshots read.
See [incremental.md](../../docs/incremental.md#what-the-sql-is-told).

## Outputs

Each table entry in `outputs` is one Iceberg target. The SQL must `CREATE TABLE <name>` (or `CREATE OR REPLACE TABLE`) for it, where `<name>` is the alias or table name. A `bucket` entry writes nothing: the component writes only the listed tables.

| Field | Required | Description |
|---|---|---|
| `table` | yes | `<bucket>.<table>`. |
| `alias` | no | Name the SQL uses in `CREATE TABLE`. Defaults to the table name. |
| `write.mode` | no | `replace` (default) or `append`. `replace` replaces the table's data; concurrent runs follow last-writer-wins-with-409-retry. |
| `partitionBy` | no | List of `{column, transform}`; applied when the table is created. |

See [pipeline-api.md](../../docs/pipeline-api.md#inputs-and-outputs) for the full entry format.

## Empty-input semantics

An input with no rows for the current run (an empty table, a window without
rows, or a `new` input with nothing new) is a view with the input's columns and
no rows. The gateway sends it as a Parquet file without rows; if it sends no
file, the component builds the view from the columns the reader reports, where a
type it does not know is `VARCHAR`.

## Architecture (for the curious)

The component is intentionally creds-clean. Per-step:

1. **Inputs.** For each declared input the component opens `OpenReader(FORMAT_PARQUET)`, drains the gateway's HTTP read endpoint chunk by chunk into local parquet files, and registers `CREATE VIEW … AS SELECT * FROM read_parquet([...])`. **Parquet bytes are staged on the component's ephemeral disk; nothing but one HTTP read buffer is resident.**
2. **SQL.** The user's SQL string runs verbatim against the view set. DuckDB executes it in-process; intermediate `CREATE TABLE …` statements stay in DuckDB local memory or spill to `/tmp/duckdb-spill` (configurable via `config.temp_directory`).
3. **Outputs.** For each declared output, the component runs `COPY <sdk-name> TO '<staged>.parquet' (FORMAT PARQUET, COMPRESSION SNAPPY)`, reads the whole staged file into memory (`os.ReadFile`) and sends it to DG in a single `WriteChunk` (`OpenWriterToBucket` + `WriteChunk` + `Close`) — over the gateway's HTTP endpoint when the gateway advertises one; without it, outputs up to 3 MiB fall back to gRPC and larger ones fail clearly. **The upload needs RAM proportional to the compressed output size, outside DuckDB's `memory_limit`.** DG re-emits the parquet to the iceberg target prefix using lakekeeper-vended STS creds and commits it when the component calls `Commit` (step 4), which creates a Lakekeeper snapshot whose summary carries `datuplet.run-id` and `datuplet.commit-key` as the audit record. There is no `files.json` breadcrumb.
4. **Commit.** The component calls `Commit` once, after closing the writers of all outputs; before that nothing is committed. The DG sidecar then runs `icebergjob.CommitTableFiles` per table: it opens an iceberg transaction, calls `txn.AddFiles` (`append`) or `txn.ReplaceDataFiles` / `txn.ReplaceFiles` (`replace`), and commits via lakekeeper. There is no separate commit Job. 409 conflicts retry via `catalogwriter.RetryOnConflict`. When the run already committed the component, a retried Pod exits 0 without running the SQL.

The component process never holds production S3 credentials; DG's `pkg/catalogwriter/VendedCreds` handles per-table STS scoping + auto-refresh at 50%-elapsed TTL.

## DuckDB tuning

```yaml
config:
  sql: |
    …
  threads: 4                  # DuckDB SET threads=N (default 2)
  temp_directory: /tmp/spill  # DuckDB spill-to-disk dir (default /tmp/duckdb-spill)
```

`threads` and `temp_directory` are POC-level escape hatches — most users won't set them. K8s components have bounded ephemeral storage; very large intermediates can OOM the pod. Size pod resource requests accordingly.

## Failure semantics

- **Bad SQL / missing column** → component exits 1 (`FailedUser`); operator marks the run failed; no commit happens.
- **DG / lakekeeper unavailable, transient network failure** → component exits ≥20 (`FailedApplication`); same teardown.
- **Identifier rejected** (alias or table name doesn't match `^[A-Za-z_][A-Za-z0-9_]*$`) → `FailedUser` at component startup.
- **Run cancelled** → DG's gateway sidecar's annotation watcher fires; in-flight writers close cleanly; partial parquet at target prefixes are orphans (sweepable later).

## Limitations (POC)

- No `MERGE` or partial updates. To replace rows by key, set `write: {mode: upsert, key: [...]}` on the output entry and return one row per key.
- Schema evolution: an output `CREATE TABLE` whose schema diverges from the existing iceberg target's schema fails the commit. No auto-evolve.
- Memory: input parquet chunks are staged on the component's ephemeral disk (not held in RAM), and DuckDB's spill (configurable via `temp_directory`) shares that disk; only one HTTP read buffer is resident for input data. Each output, however, is read back whole (`os.ReadFile`) before its single `WriteChunk`, so budget RAM for the largest compressed output on top of `memory`. POC posture; size pod resource requests and ephemeral storage accordingly.
