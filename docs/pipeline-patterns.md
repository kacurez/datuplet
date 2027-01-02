# Pick your pattern

Which read and write modes do I combine? [incremental.md](incremental.md) explains
the modes; the fields are in [pipeline-api.md](pipeline-api.md#inputs-and-outputs).

Ask three questions:

1. **Does the source give everything, or can it give only the changes?** An API
   that filters by time or id, or a table that only grows, can give changes.
2. **Does a row change after it is written?** Events that never change can be
   appended once.
3. **Is there a key** that identifies a row?

| You have | Read | Write | Example |
|---|---|---|---|
| [a small source, or one that always gives everything](#everything-every-run) | `all` | `replace` | [`etl-duckdb.yaml`](../examples/pipelines/etl-duckdb.yaml) |
| [an API that can filter by time or id](#an-api-that-filters) | component cursor | `append` | [`api-cursor.yaml`](../examples/pipelines/api-cursor.yaml) |
| [events that never change, processed once](#events-processed-once) | `new` | `append` | [`incremental-new.yaml`](../examples/pipelines/incremental-new.yaml) |
| [late rows within a known period](#late-rows) | `window` | `replace_partitions` | [`incremental-window.yaml`](../examples/pipelines/incremental-window.yaml) |
| [rows that change and have a key](#rows-that-change) | `all` or a cursor | `upsert`, with compaction | [`upsert.yaml`](../examples/pipelines/upsert.yaml) |
| [a growing raw table, merged into one row per key](#merge-a-raw-table) | `new` | `upsert`, with compaction | [`incremental-merge.yaml`](../examples/pipelines/incremental-merge.yaml) |
| [as above, but read much more often than written](#read-much-more-often-than-written) | as above | `upsert`, `strategy: copy_on_write` | [snippet](#read-much-more-often-than-written) |

The YAML below is a part of a component's entry. Wherever a component appends and
may start over (a `new` input, or a cursor), it must be the
[only writer](incremental.md#only-new-rows-readmode-new) of that output.

## Everything, every run

```yaml
inputs:
  - table: raw.data            # read.mode all is the default
outputs:
  - table: etl.user_summary
    write: {mode: replace}     # the default
```

**Second run:** reads everything again and replaces the output's data.

**Avoid:** writing no rows by accident. A `replace` output whose writer was opened
and closed without rows [empties the table](incremental.md#the-contract).

## An API that filters

[Cursor](incremental.md#cursors-and-component-state) of `http-json-extractor`
([options](components.md#http-json-extractor)):

```yaml
config:
  url: https://api.github.com/repositories
  table_name: github_repositories
  cursor: {field: id, param: since}
outputs:
  - table: raw.github_repositories
    write: {mode: append}
```

**Second run:** sends the largest `id` of the last committed run as `since` and
appends what the API returns. With nothing newer, the value stays.

**Avoid:** an API filter that is not strictly "newer than". An inclusive one
returns the last record again, and `append` duplicates it.

**Starting over:** the example makes one request, so one page, per run. After
several runs, a full refresh replaces everything accumulated with only the first
page, and after a [state reset](incremental.md#state-and-recovery) the runs
append the old pages again, one per run.

## Events processed once

[`read.mode: new`](incremental.md#only-new-rows-readmode-new):

```yaml
inputs:
  - table: raw.events
    read: {mode: new}
outputs:
  - table: curated.events_seen
    write: {mode: append}
```

**Second run:** reads only the rows added to `raw.events` since the component's
last successful run.

**Avoid:** another producer writing `curated.events_seen`. A full refresh or a
rebuild replaces the table; the gateway refuses that commit if the table's
retained snapshots show another writer, but rows behind expired snapshots or a
concurrent write can escape the check and be lost, so keep
[one writer](incremental.md#only-new-rows-readmode-new).

## Late rows

A [time window](incremental.md#the-contract) with
[partition replacement](incremental.md#write-modes):

```yaml
inputs:
  - table: raw.orders
    read: {mode: window, column: created_at, last: 7d}
outputs:
  - table: curated.orders_taxed
    write: {mode: replace_partitions}
    partitionBy:
      - {column: created_at, transform: day}
```

**Second run:** recomputes the window and replaces the days it writes rows to.
Older days are neither read nor rewritten.

**Avoid:** writing only some rows of a day, for example with a filter on another
column that changes between runs. The rows left out are lost.

## Rows that change

[Upsert](incremental.md#upsert) by key, and compact the table:

```yaml
- name: load
  components:
    - name: data-generator
      component: data-generator
      config: {tables: [{name: orders, literal: {columns: [order_id, status], rows: [[1, open]]}}]}
      outputs:
        - table: curated.orders
          write: {mode: upsert, key: [order_id]}
- name: maintain
  components:
    - name: maintain
      component: iceberg-maintenance
      outputs:
        - table: curated.orders
```

**Second run:** a row with a known key replaces the old row, a new key is added,
and all other rows stay, including those whose source is gone.

**Avoid:** leaving out compaction. Each upsert makes
[reads slower](incremental.md#what-readers-see-and-compaction), until upserts are
refused. A run also has [limits](incremental.md#limits); do a large first load
with `replace`.

## Merge a raw table

`read.mode: new` into [upsert](incremental.md#with-readmode-new). The raw table is
only appended to:

```yaml
inputs:
  - table: raw.order_changes
    read: {mode: new}
outputs:
  - table: curated.order_status
    write: {mode: upsert, key: [order_id]}
config:
  sql: |
    CREATE TABLE order_status AS SELECT * FROM order_changes
    QUALIFY row_number() OVER (PARTITION BY order_id ORDER BY revision DESC) = 1;
```

Add the `iceberg-maintenance` stage of the previous pattern.

**Second run:** merges only the new changes into the output by key.

**Avoid:** leaving out the deduplication. A run that writes a key twice is
refused, and the new rows often hold several changes of one key.

## Read much more often than written

The same pipelines, with another
[strategy](incremental.md#upsert):

```yaml
outputs:
  - table: curated.order_status
    write: {mode: upsert, key: [order_id], strategy: copy_on_write}
```

In the pipeline builder, `strategy` is under **Advanced** on the output entry.

**Second run:** rewrites every data file that holds one of the keys and creates no
new deletes. Deletes left by earlier `equality_delete` upserts
[still apply](incremental.md#upsert) to the files it does not rewrite, until
compaction.

**Avoid:** using it for a table that is written often with keys spread over many
files. One matching row is enough to rewrite a file.

## When it goes wrong

- **Process everything again:** `datuplet trigger <pipeline> --full-refresh`, or
  the **Full refresh** checkbox on the trigger page. It
  [replaces the `append` outputs](incremental.md#full-refresh) that a run opens in
  components with a `new` input or stored state; such a component starts from no
  state, so the replacement holds only what this run fetches. `upsert` outputs of
  a `new` input are upserted again, not replaced, so rows whose source is gone
  stay.
- **Reset a component's position:**
  `datuplet pipeline state <pipeline> --component <c> --reset`. The next run reads
  everything again, but `append` outputs
  [get the old rows a second time](incremental.md#state-and-recovery).
- **Errors:** [rewrite detected](troubleshooting.md#16-rewrite-detected-readmode-new-onrewrite),
  [state and cursor errors](troubleshooting.md#17-state-and-cursor-errors),
  [a commit that cannot be carried out](troubleshooting.md#13-a-component-fails-with-an-earlier-commit-cannot-be-carried-out).
