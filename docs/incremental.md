# Incremental pipelines

Recompute only recent data: read a time window, replace the partitions it covers.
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

## State and recovery

Datuplet stores, per pipeline and component, what a run leaves behind:

- **Checkpoints**: per input, the table and the snapshot the component last
  consumed. Only `read.mode: new` inputs have them, so there are none until that
  mode is available.
- **State**: the component's own key-value data.
- **The last commit**: the run, the time and the snapshot written per table.
- **An unresolved commit**, if a run stopped in the middle of one. Before it
  writes to the catalog the gateway records what it is about to commit
  (`prepared`); the record is dropped when every table is committed.

A **prepared** commit of a running run is a commit in progress. If the run is
over, the next run of the component carries the commit out first, table by
table, and skips tables that already have it. If that cannot work, because a
table was dropped, recreated or changed its layout, the commit is **blocked**:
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
before running again. `replace` and `replace_partitions` tables are just written
again. A replace with no rows still leaves a snapshot carrying the commit key,
so it reads as `committed` too.

## Not available yet

- `read.mode: new` (only rows added since the last run) and the checkpoints it
  needs.
- `write.mode: upsert`.

See [known-limitations.md](known-limitations.md) and the
[design](superpowers/specs/2026-12-27-incremental-io-design.md).
