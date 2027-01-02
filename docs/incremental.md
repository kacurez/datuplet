# Incremental pipelines

To choose a combination of modes, start with
[pipeline-patterns.md](pipeline-patterns.md).

Two ways to avoid reading everything in every run: recompute only recent data (read
a time window, replace the partitions it covers), or process only the
[new rows](#only-new-rows-readmode-new). To keep one row per key instead of
rewriting a table, write it with [`upsert`](#upsert).
The field reference and name rules are in
[pipeline-api.md](pipeline-api.md#inputs-and-outputs).

## Example

[`examples/pipelines/incremental-window.yaml`](../examples/pipelines/incremental-window.yaml)
appends new orders to `raw.orders`, then recomputes the last seven days:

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

Running it again over the same input gives the same `curated.orders_taxed`.
Older days are neither read nor rewritten.

## Layout

Partition by time and cluster by the key you look rows up by: the example has
`partitionBy` on the day of `created_at`, which is what `replace_partitions`
replaces, and `clusterBy: [id]`, so that a query for one `id` can skip row
groups inside each day. See
[Output clustering](pipeline-api.md#output-clustering-clusterby) for its limits.

## The contract

- **Cutoff.** A window reads rows with `column >= cutoff`, where the cutoff is
  the run's trigger time, rounded down to the UTC day (`d`) or hour (`h`), minus
  `last`. It is the same for every stage and retry of a run. There is no upper
  bound, and rows with a null `column` are not read.
- **Whole partitions.** `replace_partitions` replaces every partition the run
  writes at least one row to. The component must write *all* rows of each such
  partition; rows it leaves out are lost, and Datuplet cannot check that.
- **What the validator enforces.** `replace_partitions` needs a table entry whose
  `partitionBy` has a field other than `void`. With a `d` window it needs a
  `day` or `hour` field, with an `h` window an `hour` field, and no coarser time
  field. A time field not named like the window column is only a warning.
- **Empty results.** A `replace` output whose writer was opened and closed with
  no rows empties the table; an output the component never opened a writer for
  is left untouched. `append` with no rows, and `replace_partitions` with no
  rows, change nothing, so a partition that should now be empty keeps its old
  rows.
- **Commit.** No data is visible until the component calls `Commit`, after
  closing every writer; a new table can appear in the catalog, empty, as soon
  as its writer is opened. Each table is then committed separately; there is no
  transaction across tables.
- **`window` with `append`** appends the whole window again on every run.

## Write modes

| `write.mode` | What the run's rows do | A run without rows |
|---|---|---|
| `replace` (default) | become the table's data | empties the table |
| `append` | are added | changes nothing |
| `replace_partitions` | replace the partitions they fall in | changes nothing |
| `upsert` | replace the rows with the same key; the rest stay | changes nothing |

`replace` and `replace_partitions` also remove the delete files that upserts left
in what they replace. `append` after upserts adds rows without looking at keys;
a later upsert of such a key removes every old copy.

## Upsert

```yaml
outputs:
  - table: curated.orders
    write: {mode: upsert, key: [order_id]}   # strategy: equality_delete (default)
```

A row replaces the whole row of the table that has the same values in the `key`
columns; a row with a new key is added. There is no partial update of columns.
[`examples/pipelines/upsert.yaml`](../examples/pipelines/upsert.yaml) also
compacts the table.

- **Table entries only.** A `bucket` entry cannot upsert.
- **Key columns** are top-level columns of type `int`, `long`, `string`,
  `boolean`, `date`, `timestamp` or `timestamptz`, without null values.
- **One row per key in a run.** The gateway refuses a key written twice, also by
  two writers of the table. Deduplicate in the component, for example keep the
  latest row per key in SQL.
- **Partitioned tables** need every `partitionBy` source column (except `void`
  fields) in `key`: a row that moved to another partition would otherwise exist
  twice. This also holds for the partitioning an existing table has.
- **An existing table** must be of format version 2 or later (tables the gateway
  creates are). If it is partitioned, `equality_delete` also needs all its data
  files under its current partition spec: after a change of partitioning, run a
  `replace` first.
- **`strategy: equality_delete`** commits, in one snapshot, the new rows and
  delete files with their keys. Nothing is rewritten, so a small upsert into a
  large table is cheap to write; readers pay for it until compaction.
- **`strategy: copy_on_write`** rewrites every data file that has one of the keys,
  without those rows, and adds the new rows in the same snapshot. It leaves no
  deletes, so reads stay fast and any engine can read the table. The cost is in
  the commit: files are first ruled out by partition and column bounds, then by
  reading their key columns, and one matching row is enough to rewrite a file.
  Choose it for tables read much more often than written, or when the keys fall
  into few files.
- **The strategy can change between runs.** `copy_on_write` applies the deletes
  that earlier upserts left in the files it rewrites, and removes those nothing
  needs any more; the others wait for compaction. Two `outputs` entries that write
  one table in the same run need the same strategy.

### Limits

| Limit | Default |
|---|---|
| Keys one run writes to a table (`gateway.upsertMaxKeys`) | the smaller of the upsert ceiling and the effective `maxPendingDeleteKeys` |
| Pending equality deletes of a table after the commit (`gateway.maxPendingDeleteKeys`) | 2 000 000 |
| Memory of the keys a table's writers hold: what is allocated for the encoded keys plus 64 bytes each for the index | 512 MiB, fixed |

The keys are kept in memory, so the operator sets the most. A document can only
lower the two settings: `validate`, save and preview refuse a larger value, and
so does the gateway at start.

The operator sets this and the other gateway limits with the chart's
`gatewayLimits` values, which become environment variables of every gateway:

| Value | Variable `DATUPLET_GATEWAY_…` | Range | Default |
|---|---|---|---|
| `upsertMaxKeys` | `UPSERT_MAX_KEYS` | 1 - 100000000 | 2 000 000 |
| `maxPendingDeleteKeys` | `MAX_PENDING_DELETE_KEYS` | 1 - 100000000 | 2 000 000 |
| `deletedKeyBytes` | `DELETED_KEY_BYTES` | 1 MiB - 64 GiB | 384 MiB |
| `compactDeletedKeyBytes` | `COMPACT_DELETED_KEY_BYTES` | 1 MiB - 64 GiB | the larger of 1536 MiB and 4 × `deletedKeyBytes` |
| `commitTimeout` | `COMMIT_TIMEOUT` | 10s - 1h | 5m; a `copy_on_write` commit gets at least 30m |

Byte counts are plain integers. An invalid value stops pipeline-operator at
start, and an invalid one of the first two stops pipeline-api as well. The chart
also refuses a value of these, except `commitTimeout`, that is not a whole
number, `maxPendingDeleteKeys` above 100000000 or, × 96, above
`deletedKeyBytes`, and a `compactDeletedKeyBytes` below `deletedKeyBytes`. The gateway sidecar has no memory limit, so a
raise is memory taken from the node. Running pods keep their limits; the next run
gets the new ones.

The keys of a run are held in gateway memory. The pending limit counts the delete
records the table has plus the keys of the run, also when the table is still
empty, so **an upsert of more than 2 million rows is refused** by default. For a
first load that large use `write.mode: replace`, then switch to `upsert`. Two
concurrent upserts may overshoot the pending limit together. `copy_on_write`
leaves no deletes, so only the limits on the keys of a run apply to it.

The commit of a `copy_on_write` upsert may take 30 minutes (longer if
`gatewayLimits.commitTimeout` is). If another commit changed the table
meanwhile, it plans again and rewrites only the files that are new to it; after
five attempts it fails, and the next run carries it out.

### What readers see, and compaction

This section is about `equality_delete`. After the commit a reader sees one row
per upserted key. The gateway and the
query engine (DuckDB) apply the delete files; another engine must support Iceberg
equality deletes. Every read loads the pending deletes and can no longer pass the
affected files through unchanged, so reads get slower with each upsert. Row
counts taken from snapshot metadata (the table page of the UI) still include the
replaced rows.

A gateway holds each deleted key once per read, in at most 96 bytes whatever its
length. `gatewayLimits.deletedKeyBytes` (default 384 MiB, 1 MiB - 64 GiB)
limits their sum, by default to 4.19 million keys. An upsert that would leave more
than a read can load is refused, so an operator who raises
`maxPendingDeleteKeys` above that has to raise this too, to the same value for all
gateways that share tables. The pages being decoded come on top.

Compaction is the way out for a table over that limit, so it has a larger one of
its own: `gatewayLimits.compactDeletedKeyBytes` (default 1536 MiB, or four
times the limit for reads if that is more; 1 MiB - 64 GiB). It works partition by
partition and drops the keys of each before the next, so the limit is on the keys
deleted in one partition, not in the table (deletes written while the table was
unpartitioned count for all). Above it the compaction fails without a commit;
raise the value and make sure the node has the memory.

**Compact upserted tables.** `iceberg-maintenance` compaction rewrites the files
that have deleted rows and removes the delete files nothing needs any more. Run
it in the pipeline or on a schedule; validation warns when a pipeline upserts
into a table that none of its components compacts. A compaction that runs while
an upsert commits to the same rows ends `SUPERSEDED`; the next one does the work.

### With `read.mode: new`

An upsert into a table that has rows is a [rewrite](#only-new-rows-readmode-new):
a `new` consumer of that table fails, or with `onRewrite: rebuild` reads it all
again. Read an upserted table with `all` or `window` instead. Validation warns
about it within a pipeline. Compaction is not a rewrite.

Upserting the *output* of a `new` input works well: the component processes only
new rows and merges them by key. When it starts over (rebuild, full refresh) its
`upsert` outputs are upserted again, not replaced, so rows whose source is gone
stay.

## Only new rows: `read.mode: new`

A `new` input reads the rows added to the table since the component's last
successful run. The first run reads the whole table.

```yaml
inputs:
  - table: raw.orders
    read: {mode: new}               # onRewrite: fail (default) | rebuild
  - table: raw.customers
    read: {mode: all}
outputs:
  - table: curated.orders_enriched
    write: {mode: append}
```

> **The component must be the only writer of its `append` outputs.** When it
> starts over (`onRewrite: rebuild` or a full refresh), it **replaces** them with
> what it writes in that run. Rows that another component, another pipeline or
> another engine wrote there would be lost, and nothing writes them again. Give
> each producer its own table.
>
> - Within a pipeline, validation rejects another component with an output entry
>   for the same table, and warns if one covers only its bucket.
> - Across pipelines nothing is checked when a pipeline is saved. When the
>   component starts over, the gateway looks for commits of another writer in the
>   output's snapshots since the component last replaced it, and `Commit` fails
>   without changing anything if there is one. It does not see snapshots that
>   expired, nor a commit made at the same moment.
> - A renamed component or pipeline counts as another writer. If the table may be
>   replaced, run once with `write.mode: replace` on that output.

- **What is new.** The gateway remembers the snapshot of the table that the
  component consumed, its *checkpoint*, and reads the files that later snapshots
  appended. The first open of a `new` input fixes the end of the range for
  the whole attempt: every reader of that table then sees the same rows, and rows
  that arrive later are for the next run.
- **Nothing new** gives an input with the table's columns and no rows (see
  [Empty increments](#empty-increments)).
- **Every mode is explicit.** A component with a `new` input must set `read.mode`
  on every table it reads and `write.mode` on every output. If all its inputs are
  `new`, `replace_partitions` is rejected: a partition would keep only the new
  rows.
- **A rewritten table has no new rows that can be told.** Reading only appended
  files is right only if nothing already read was changed. Any of these since the
  checkpoint is a *rewrite*: a commit that replaced or deleted rows (`replace`,
  `replace_partitions`, `upsert`, an update or delete by another engine), an expired
  checkpoint snapshot or one no longer in the table's history (rollback), and a
  table that was dropped and created again. Compaction and manifest rewrites
  change no rows and are not.
- **`onRewrite`** says what happens then:
  - `fail`, the default: the run fails with a user error that names the input, the
    table and the snapshot.
  - `rebuild`: the component starts over. **All** its `new` inputs are read in
    full, the component is told so (`Reader.Refresh()` in the SDK), and its
    `append` outputs are **replaced** in this run, since appending would
    duplicate every row. With an `append` output it must read all its `new`
    inputs, or the commit fails.
    `replace_partitions` outputs keep the partitions that are gone from the
    input.
- **A table the pipeline itself writes with `replace` or `replace_partitions`**
  is rewritten by every run. Validation rejects it as a `new` input without
  `onRewrite: rebuild`, and warns if only an output entry for its bucket could
  write it. Use `window` on a column with the time of the update instead.
- **What advances a checkpoint.** The component's `Commit`, together with its
  tables, and only for inputs read to the end, which the component acknowledges
  (the SDK does it when the reader returns `io.EOF`). An input the component did
  not open keeps its checkpoint. If any reader of an input was opened but not
  read to the end, `Commit` fails. A run that fails before `Commit` advances nothing, so the next
  one reads the same rows and more. `Commit` advances checkpoints also when no
  output was written. The checkpoint of a table that has no snapshot yet is `0`:
  the next run reads whatever the table has then.
- **Previews** read what the next run would read, and advance nothing. An input
  that an earlier stage of the preview wrote is read in full.
- **Snapshot expiry.** Keep snapshots longer than the longest pause between two
  runs of the component (`expire_snapshots` of `iceberg-maintenance`), or the
  checkpoint expires.

### Empty increments

A run with nothing new succeeds. In `sql-transform` the input is a view with its
columns and no rows, so the same SQL runs; an `append` output then commits
nothing. A `replace` output whose writer is opened empties its table, so join a
`new` input only into outputs written with `append`.

### Full refresh

```bash
datuplet trigger daily-orders --full-refresh
```

In the UI it is the **Full refresh** checkbox on the pipeline's trigger page.

The run does for every component what `onRewrite: rebuild` does after a rewrite:
all its `new` inputs are read in full, it is told so, and its `append` outputs
are **replaced**. Every component also starts from no
[state](#cursors-and-component-state). One that had stored state, such as an
extractor with a cursor, fetches from the beginning, and its `append` outputs are
**replaced** too, unless they have rows of [another writer](#only-new-rows-readmode-new):
then `Commit` fails. A component with neither writes as usual. If no input is
`new` and no component keeps state, the flag changes nothing (the trigger says
so). The checkpoints then advance as in any run. Previews are never a full
refresh. The run shows as a full refresh in the UI, as `full_refresh: true` in
[the API](pipeline-api.md#trigger-a-run), and its inputs have no
`from_snapshot_id` in `…/runs/{id}/commits`.

### What the SQL is told

`sql-transform` sets these variables before it runs your SQL; read them with
`getvariable()`:

| Variable | Type | Value |
|---|---|---|
| `datuplet_refresh` | `BOOLEAN` | The component starts over (full refresh or `rebuild`). `false` otherwise, also on the first run. |
| `datuplet_from_snapshot_<name>` | `BIGINT` | The rows read were added after this snapshot; `0` for the whole table. |
| `datuplet_to_snapshot_<name>` | `BIGINT` | The last snapshot read; `0` while the table has none. |

`<name>` is the input's alias, else its table name. The snapshot variables exist
for `new` inputs only; `getvariable()` of any other is `NULL`. Other components
get the same from the SDK's `Reader.Range()` and `Reader.Refresh()`.

```sql
CREATE TABLE orders_enriched AS
SELECT *, getvariable('datuplet_to_snapshot_orders') AS source_snapshot FROM orders;
```

**Resetting** a component
(`datuplet pipeline state <pipeline> --component <c> --reset`) also makes the
next run read its `new` inputs in full, but as a first run: `append` outputs get
the old rows a second time. Use `--full-refresh` to replace them. Checkpoints are kept by component name and
input name (the alias, else the table name), so renaming either has the same
effect.

## Cursors and component state

A component can also keep a small JSON object of its own between runs, at most
64 KiB, for example the newest value it has fetched from a source that is not a
table. `http-json-extractor` does this with its
[`cursor` option](components.md#http-json-extractor); your own component uses
`State` and `SetState` of the SDK
([Writing your own component](components.md#writing-your-own-component)).

- The state is stored with the component's commit, in the same transaction as
  its checkpoints. A run that fails before [prepare](#how-a-commit-works) keeps the
  old state; after it, the recovery completes the commit and the state advances
  with it.
- A component that sets state needs an explicit `write.mode` on every output.
- A full refresh starts from no state. If the component had some, the `append`
  outputs it writes are replaced, since they were built from that state. Whatever the
  write modes, the commit leaves exactly the state that the run sets (none, if it
  sets nothing). An output it does not open keeps its rows.
- A preview reads the state and stores nothing.
- It is kept by pipeline and component name; renaming either starts from none.

## How a commit works

Each component of a run commits once, in four steps:

1. **Begin**, when the Data Gateway starts. It claims the component for the run
   and gets its checkpoints. While another unfinished run holds the component,
   the gateway waits up to 5 minutes and then fails.
2. **Prepare**, in the component's `Commit`. The gateway records at pipeline-api
   what it is about to commit: every table, its data files, the input ranges and
   the component's state.
   This is the point of no return.
3. **Commit**, one table after the other or in parallel. Each snapshot carries a
   key of the record, so no table gets the same commit twice.
4. **Complete.** pipeline-api advances the checkpoints, stores the state, keeps
   the result and drops the record, in one transaction.

The retry of the Pod, or else the component's next run, goes on from where a run
stopped:

| The run dies | What happens next |
|---|---|
| before prepare | No table changed and nothing advanced; the input is read again. Uploaded files are orphans. |
| after prepare, at any table | The recorded commit is carried out first: tables that have it are skipped, the others get it. Then the component runs normally. |
| after the last table, before complete | The same; every table is skipped and the record is completed. |
| after complete | A retry of the Pod is told the component already committed and exits 0 without doing the work again. |

The recovery works from the record alone, not from the pipeline as saved now,
with the recovering run's credentials. A catalog or storage that does not answer
leaves the record as it is, and a later attempt tries again.

**Blocked commits.** A recorded commit that can never be made is marked blocked,
and the component cannot start until an operator abandons it. Causes, for any
table of the commit:

- it was dropped, or dropped and created again;
- its schema changed;
- its partitioning changed. A `replace` output with `partitionBy` changes it back
  instead;
- its sort order changed, for an output with `clusterBy` in `append` or
  `replace_partitions`;
- a data file of the commit is gone.

Tables committed before the block keep their data; nothing else advances.

**Cancel after prepare does not undo the commit.** Cancel stops the run's gateway
and revokes its access, so commits it has not made yet normally fail. The record
stays, and the component's next run, however much later, commits those tables
before it does anything else. Tables already committed stay committed. To keep
the data from landing, abandon the commit before the next run starts.

## State and recovery

Datuplet stores, per pipeline and component, what a run leaves behind:

- **Checkpoints**: per input, the table and the snapshot the component last
  consumed. Only `read.mode: new` inputs have them.
- **State**: the component's own key-value data.
- **The last commit**: the run, the time and the snapshot written per table.
- **An unresolved commit**, if a run stopped in the middle of one. Before it
  writes to the catalog the gateway records what it is about to commit
  (`prepared`); the record is dropped when every table is committed.

A **prepared** commit of a running run is a commit in progress. If the run is
over, the next run of the component carries the commit out first, table by
table, and skips tables that already have it. If that cannot work
([blocked commits](#how-a-commit-works)), the commit is **blocked**:
the component cannot run until an operator drops it. While a commit is
unresolved the pipeline cannot be deleted, the component cannot be removed or
renamed, and its state cannot be reset.

```bash
datuplet pipeline state daily-orders                      # [--component c] [--json]
datuplet pipeline state daily-orders --component load --reset
datuplet pipeline state daily-orders --reset --all
datuplet pipeline state daily-orders --component load --abandon
```

The pipeline page of the UI shows the same, read-only, and the page of a run
shows how that run read each input and what it committed. Reading needs the right
to read the pipeline; reset and abandon need the right to save it
(`data_admin`). Both prompt; `--yes` (`-y`) skips the prompt and is needed when
there is no one to answer.

**Reset** clears checkpoints and state, so the next run reads everything again.
Outputs written with `append` then get the old rows a second time. A run that is
in progress while you reset fails at its commit.

**Abandon** drops the unresolved commit. It is refused while the run that holds
the component is unfinished (wait, or cancel it), and after that until no run
that had begun the component can still commit: its pods must be gone and its
access to the catalog revoked. That is checked every five minutes and takes
about ten minutes after a cancel. The pods of a run that ended by itself stay for
an hour, so there it takes a little longer than that. Nothing advances and nothing
is rolled back: the answer lists each table as `committed`, `not_committed` or
`unknown` (the table is gone or could not be loaded; check `datuplet storage
history <bucket>.<table>` for the run's id). Because the next run processes the
same input again, a committed `append` table gets those rows twice: repair it
before running again. `replace`, `replace_partitions` and `upsert` tables are just written
again. A replace with no rows still leaves a snapshot carrying the commit key,
so it reads as `committed` too.

See [known-limitations.md](known-limitations.md) and the
[design](superpowers/specs/2026-12-27-incremental-io-design.md).
