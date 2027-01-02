# The PipelineDoc format

A PipelineDoc is **envelope-free**: top-level `name`, `description`, `gateway`,
`stages`. There is no `apiVersion`, `kind`, `metadata`, or `spec` — those are
the old Kubernetes-CR envelope and the server rejects them. Canonical form is
JSON; YAML is just a human rendering (the CLI accepts either).

## Top level

```yaml
name: my-pipeline            # required — the pipeline's identity (used by put/trigger)
description: "…"             # optional — free text
gateway: { … }               # optional — Data Gateway tuning (see below)
stages: [ … ]                # required — ordered list; each stage runs, then the next
```

## gateway (optional)

Tuning for the storage sidecar. Omit it entirely to accept
defaults; set only what you need.

```yaml
gateway:
  chunkSize: 33554432        # component<->gateway streaming chunk (default 32MB)
  targetFileSize: 134217728  # Parquet file rotation size (default 128MB)
  bufferSize: 67108864       # bytes buffered before row groups are written, 1 MiB-1 GiB
                             # (default 64 MiB when sorting by clusterBy, else unset)
  rowGroupSize: 229376       # ROWS per row group, 1024-1048576
```

## stages and components

Stages run **in order**. Components **within a stage** run in parallel. A later
stage reads (via `inputs`) tables that an earlier stage wrote (via `outputs`) —
that's how you chain extract → transform → load.

```yaml
stages:
  - name: extract                 # required — stage label
    components:
      - name: json-extractor      # required — INSTANCE name, unique in the pipeline
        component: http-json-extractor   # required — registry reference (a catalog name)
        version: v0.9.1            # optional — omit for the registry default version
        config: { … }             # component config — MUST match `components get <c> --schema`
        inputs: [ … ]             # optional — tables this component reads
        outputs: [ … ]            # optional — tables/buckets this component writes
        resources: { … }          # optional — cpu/memory limits (usually omit; registry defaults apply)
```

- `component` is the catalog name (what `datuplet components list` shows).
  `name` is your instance label for it in this pipeline.
- `config` is validated against that component version's JSON Schema. Discover
  it with `datuplet components get <component> --schema` and conform exactly.
- `version` omitted → the registry's default (highest stable) version. Pin it
  only when you need a specific one.

## inputs and outputs

Which read and write modes to combine: `docs/pipeline-patterns.md`.

Both are flat lists. Each entry names one `table` (`<bucket>.<table>`) or one
whole `bucket`.

```yaml
inputs:
  - table: raw.posts
  - table: raw.users
    alias: authors          # optional — the name the component sees
```

An input table must already exist — either produced by an earlier stage in the
same pipeline, or a pre-existing table in storage.

```yaml
outputs:
  - table: etl.user_summary   # one table
    write: {mode: replace}    # replace (default) | append | replace_partitions | upsert
  - bucket: raw               # any table in this bucket (the component names it)
    write: {mode: append}
```

`alias`, `partitionBy`, `clusterBy` and `columns` belong to `table` entries only. An
input table is read whole unless its entry sets a time window, e.g.
`read: {mode: window, column: order_ts, last: 7d}` (whole days `d` or hours `h`;
a `date`, `timestamp` or `timestamptz` column). The cutoff is the run's trigger
time rounded down to the UTC day or hour, minus `last`.

`read: {mode: new}` reads only the rows added since the component's last
successful run (the first run reads everything). Then `read.mode` is required on
every table input and `write.mode` on every output of the component; normally
`append`, never `replace_partitions` when all inputs are `new`. If the input was
replaced, updated, recreated or its snapshot expired, the run fails, or with
`onRewrite: rebuild` reads everything again and replaces the `append` outputs. A
table that this pipeline writes with `replace` needs `rebuild`, and an upsert into
a table with rows is a rewrite as well. No other component
or pipeline may write the `append` outputs of such a component: they are lost when
it starts over. To process
everything again and replace the `append` outputs: `datuplet trigger <name>
--full-refresh` (`docs/incremental.md`, "Full refresh"). `sql-transform` SQL can
read `getvariable('datuplet_refresh')` and, per `new` input,
`datuplet_from_snapshot_<name>` / `datuplet_to_snapshot_<name>`.

Table names and aliases match
`^[a-z_][a-z0-9_]{0,127}$`.

The gateway refuses a table no entry covers. A component may use an alias or
`<bucket>.<table>`, or a bare table name when it is unambiguous and the entry
has no alias (see `docs/pipeline-api.md`).

### Write modes

- `replace` — **the default**. Replaces the table's data (idempotent rebuilds);
  a run that opens the output and writes no rows empties the table (an output
  the component never opens is left untouched).
- `append` — adds rows. Set it explicitly when runs should accumulate.
- `replace_partitions` — replaces the partitions the run writes rows to; table
  entries with `partitionBy` only. The component must write **every** row of
  those partitions. A run without rows changes nothing. With a `window` input
  `partitionBy` needs a `day` or `hour` field (`hour` for a window in hours) and
  no coarser time field; put it on the window column
  (`examples/pipelines/incremental-window.yaml`, `docs/incremental.md`).

- `upsert` — `write: {mode: upsert, key: [id]}`, table entries only. A row
  replaces the one with the same key. Key columns: top-level, non-null, int,
  long, string, boolean, date or timestamp; one row per key per run; the
  `partitionBy` columns must be in the key. Add an `iceberg-maintenance`
  component for the table (`examples/pipelines/upsert.yaml`), or deletes pile
  up. A run takes at most 2 million keys by default; load more with `replace`.
  `strategy` defaults to `equality_delete`; `copy_on_write` rewrites the files
  with replaced rows instead: a slower commit, no deletes and no need to compact.

Nothing is visible before the component's `Commit`.

## Secret references

Any `config` field the component schema marks `x-datuplet-secret` must be a
**whole-scalar reference**, never a literal:

```yaml
config:
  token: $[api_token]     # resolved from the project secret store at run time
```

`$[key]` is resolved from the managed per-project secret store. A referenced key
that isn't set surfaces as a `warning` at validate time and a `FailedUser` at
run time — set the secret (project secrets API/UI) before triggering.

## Partitioning

A table entry under `outputs` may declare `partitionBy`: a list of
`{column, transform}`. `transform` is `identity` (default) | `year` | `month` |
`day` | `hour` | `void` | `bucket[N]` | `truncate[W]`, N and W positive
integers. One column may appear in several fields (e.g. `bucket[16]` and
`truncate[4]`), but not twice with the same transform, and with at most one of
`year`/`month`/`day`/`hour`. The spec applies when the gateway creates the
table and when `replace` rewrites it; under the other modes it must match an
existing table's:

```yaml
outputs:
  - table: curated.events
    write: {mode: append}
    partitionBy:
      - {column: created_at, transform: day}
```

`clusterBy: [customer_id]` sets the table's sort order (ascending, nulls first)
in the same way; the gateway sorts each write buffer by it, not the whole table,
and sorts at most 128 MiB at a time by default. Columns: int, long, float,
double, boolean, string, binary, date, timestamp, timestamptz. Cluster by the
key you look rows up by.

## The definitive check

Whatever you write, `datuplet pipeline validate -f <file> --json` is the oracle.
If it exits 0, the shape and semantics are accepted. If not, the finding `path`
tells you the exact field to fix.
