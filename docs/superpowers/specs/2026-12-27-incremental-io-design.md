# Incremental processing, one I/O model, partitioning and clustering

Date: 2026-12-27. Status: design, not approved. Revised once after a Codex
design review (section 13). Follows decision D3 and
section 5.6 of
[the architecture review](2026-12-26-architecture-product-review.md).

## 1. Summary

Three changes, designed together because they touch the same surface:

1. **One I/O model.** `inputs` and `outputs` become flat lists with the same
   field names in the pipeline document, the CRD, the gateway config and the
   SDK. Everything that is accepted today but does nothing is removed.
2. **Incremental processing.** An input says how much to read: everything, a
   time window, or what is new since this component last succeeded. An output
   says how to write: append, replace, replace the partitions it touches, or
   upsert by key. The platform stores what each component has consumed and
   advances it only together with the component's commits.
3. **Layout.** Outputs declare `partitionBy` and `clusterBy`. Time types are
   added so a time partition has a source column.

There is nothing to migrate (no production install), so old spellings are
rejected, not translated.

The two riskiest parts are the commit protocol in section 6 and upsert in
section 5.4. Both are proposed with a spike before any code depends on them.

## 2. What is wrong today

Facts from a code inventory at `3c4410e`. Paths are relative to the repo.

**Accepted, then ignored**

| Setting | What happens |
|---|---|
| input `since`, `sinceDays`, `sinceSnapshot` | a warning is logged and the whole table is read (`pkg/datagateway/server_v2_reading.go:92-99`). With `APPEND` downstream this duplicates data on every run. |
| input `timestampColumn`, input `as` | the gateway's config struct has no such fields, and it parses YAML non-strictly, so both vanish (`pkg/datagateway/gatewayconfig.go:79-84`) |
| `outputs.buckets[].writeMode` | dropped by the controller; the bucket is always `APPEND` |
| SDK `WithIncrementalSince`, `WithIncrementalSinceTime`, `WithReadTransforms`, `DeltaInfo()` | public, no effect; the component-author skill presents the first as working |
| proto `IncrementalReadSpec`, `DeltaInfo`, `TransformSpec`, `GetSchema`, `GetSample` | defined, never served |

**One concept, several spellings**

| Concept | Spellings |
|---|---|
| alias | `as` (doc), `logicalName` (CRD, and outputs in the doc), `logical_name` (proto) |
| table | `table` on inputs, `name` on outputs |
| partition column | `source_column`, `sourceColumn` |
| write mode default | `FULL_LOAD` in the config package and for `defaultBucket`; `APPEND` for explicit tables; the UI says `FULL_LOAD` for both |
| table name pattern | three different patterns in the validator, the CRD and the data-generator schema |

**Missing**

- Reads are the full current snapshot, with no filter and no snapshot choice
  (`pkg/datagateway/goplane/reader.go:109-117`).
- Write modes are `APPEND` and `FULL_LOAD`. `FULL_LOAD` with zero rows keeps
  the old data.
- No state survives a run: no record of what was read, no cursor for
  extractors. The gateway is not told the pipeline name, and the snapshot it
  reads or writes is reported to no one.
- No sort order is ever set. Declared columns have no date or timestamp type.
- A declared partition spec that differs from the table's is only a log line.
- `OpenReader` does not check the table against the declared inputs.

**Hazards an incremental design must remove**

- Each table commits when its writer closes, before the component has
  finished. A component that fails later leaves some tables committed.
- A pod retry (`backoffLimit: 1`) writes the same file names again, over
  objects a committed snapshot may reference.
- Nothing stops two runs of one pipeline at the same time.

## 3. The I/O model

```yaml
stages:
  - components:
      - name: orders_daily
        component: sql-transform
        config: { ... }
        inputs:
          - table: staging.orders          # <bucket>.<table>
            alias: orders                  # optional; the name the component sees
            read:                          # mode: all | window | new
              mode: window
              column: order_ts
              last: 7d
          - table: staging.customers       # read.mode defaults to all
        outputs:
          - table: marts.orders_daily
            write:
              mode: replace_partitions     # append | replace | replace_partitions | upsert
            partitionBy:
              - { column: order_ts, transform: day }
            clusterBy: [customer_id]
            columns: [ ... ]               # unchanged
          - bucket: raw                    # any table in this bucket
            write: { mode: append }
```

Rules:

- An entry names either a `table` (`<bucket>.<table>`) or a whole `bucket`.
  A bucket entry on the output side is today's "dynamic" output; on the input
  side it allows reading any table in the bucket. `partitionBy`, `clusterBy`,
  `columns`, `alias` and `read` belong to table entries only.
- `write.mode` defaults to `replace`, everywhere (decided, section 11).
  `read.mode` defaults to `all`.
- One table-name pattern, `^[a-z_][a-z0-9_]*$`, in the validator, the CRD and
  the built-in component schemas. Bucket names keep their pattern.
- Removed outright: `inputs.tables/buckets`, `outputs.defaultBucket`,
  `defaultWriteMode`, `outputs.tables/buckets`, `logicalName`, `as`,
  `partitionSpec`, `since*`, `timestampColumn`, the uppercase mode names, and
  the unused SDK options and proto messages listed in section 2.
  `gateway.bufferSize` and `rowGroupSize` either reach the writer or go; the
  plan picks one after reading the writer.
- **One definition.** The entry types live in one Go package and are used by
  the document parser, the CRD types and the gateway config. All three parse
  strictly, so a field one layer does not know is an error, not a silent
  loss. The proto and SDK use the same names (`alias`, `column`).
- **Enforced.** `OpenReader` and `OpenWriter` reject a table that no entry
  covers. Duplicate aliases and duplicate outputs are validation errors.
- **Resolving a name a component passes.** An alias or `<bucket>.<table>`
  that matches a table entry wins. A bare table name goes to the only bucket
  entry if there is exactly one; otherwise it is an error. Today a bare name
  resolves by physical name only
  (`pkg/datagateway/server_v2_writing.go:161-174`).
- **Preview** keeps remapping output buckets, and inputs produced earlier in
  the same pipeline, to the scratch bucket; the rewrite works on the bucket
  part of `table`.
- The gateway config also gains the project id, pipeline name, component name
  and the run's trigger time; section 4 and 6 need them.

`outputs.processors` has no place in a list of entries. It is used: the
example `examples/pipelines/processors-drop.yaml` drops columns with it.
Section 11 asks whether to remove it and rewrite that example with
sql-transform (recommended in the review as D5), or keep it per entry.

`iceberg-maintenance` keeps declaring its targets as outputs and ignores
`write`.

## 4. Read modes

| Mode | Reads | State | Fields |
|---|---|---|---|
| `all` | the current snapshot | none | |
| `window` | rows where `column` is at or after a cutoff | none | `column`, `last` |
| `new` | rows added since this component's last successful run | checkpoint | `onRewrite` |

The snapshot is pinned when the reader opens, as today, for every mode.

### 4.1 `window`

```yaml
read: { mode: window, column: order_ts, last: 7d }
```

- The cutoff is the run's trigger time minus `last`, rounded down to the
  start of the UTC day when `last` is in days and to the start of the hour
  when it is in hours.
- The trigger time is fixed for the run, so every stage and every pod retry
  sees the same cutoff. Today the cutoff is computed when the controller
  writes the config.
- `column` must be a `date`, `timestamp` or `timestamptz` column of the
  table; otherwise the reader fails with a user error.
- The filter is given to iceberg-go as a row filter, which prunes files by
  partition and by column statistics. A file is served raw only when
  iceberg-go proves that every row matches (the residual is `AlwaysTrue`); a
  missing residual is not proof. Every other file is decoded and filtered.

**`window` with `replace_partitions` is a contract the platform cannot
check.** `replace_partitions` replaces whole partitions, so the component
must write every row of every partition it touches. That holds only if the
window column is the column the output is partitioned on, the partition is
no coarser than the rounding, and the component does not drop rows it should
keep. A window on `updated_at` written into partitions by `order_ts` would
erase orders that were not updated. The validator rejects what it can see:
`replace_partitions` in a component whose inputs are all `new`, and a window
in days or hours feeding a table partitioned by month or year. The rest is
documented with the mode, with one correct example.

### 4.2 `new`

Reads the files appended between the component's checkpoint for this input
and one pinned snapshot, using iceberg-go's incremental append scan.

- **One pin per input per attempt.** The first open of the input pins the
  table's current snapshot; later opens in the same attempt reuse it. An
  input fed by an earlier stage of the same run is pinned when the component
  starts, after that stage has committed.
- **First run, or no checkpoint:** the whole table.
- **Nothing new** (the checkpoint is the pinned snapshot): an empty reader
  with the table's schema, without calling the scan, which rejects equal
  endpoints. sql-transform today builds a view without columns for an empty
  input; that is fixed here.
- **A rewrite in the range.** The append scan silently skips snapshots that
  replace or delete data. Compaction is safe to skip. Anything else is not:
  `replace`, `replace_partitions` and `upsert` change rows the component has
  already consumed. The gateway walks the snapshots in the range itself. It
  also checks that the checkpoint snapshot still exists and is an ancestor
  of the pin, because the scan accepts some expired start points. In any of
  these cases the increment is not usable and `onRewrite` decides:
  - `fail` (default): the run stops with a user error that names the table
    and the snapshot.
  - `rebuild`: the whole table is read, the component is told
    `full_refresh: true`, and for this run the component's `append` outputs
    are committed as `replace`. Appending a full re-read would duplicate
    every row already written.
- `datuplet trigger --full-refresh` forces the `rebuild` behaviour for every
  `new` input of the run.
- **The component is told** the snapshot range and whether it is a full
  refresh. sql-transform exposes it as a variable.
- **When a checkpoint advances.** Only for an input that was opened and read
  to the end. An input the component did not open keeps its checkpoint. An
  input opened and closed early makes `Commit` fail, since part of the range
  was not consumed.
- **Consequence to state plainly:** a `new` input over a table written with
  `replace`, `replace_partitions` or `upsert` is never an increment. Within
  one pipeline the validator rejects that pairing unless `onRewrite:
  rebuild` is set. Reading row-level changes from such tables (a changelog
  scan) is out of scope; use `window` on an update-time column instead.

Checkpoints are stored per project, pipeline, component and input, together
with the table's Iceberg UUID. A recreated table has a new UUID and resets
the checkpoint. Renaming a component resets its checkpoints.

## 5. Write modes

All modes commit files the gateway has already written. One commit per table
per component run.

### 5.1 `append`

As today.

### 5.2 `replace`

Today's `FULL_LOAD`, with two fixes: zero rows produce an empty table, and
delete files are removed with the data files (`ReplaceFiles`). What is
replaced is whatever the table holds when the commit lands.

A table is replaced only if the component opened a writer for it, even one
that wrote no rows. A declared table the component never touched is left
alone. `http-json-extractor` today opens no writer for an empty response
(`components/http-json-extractor/main.go:237-252`); it will open one.

`replace` is also the only mode that may change a table's layout
(section 7).

### 5.3 `replace_partitions`

Every partition that receives at least one new file has its old files
replaced; other partitions are untouched. Built on
`ReplaceDataFilesWithDataFiles` by selecting old files by partition tuple at
commit time.

- Requires a partitioned table; a validation error otherwise.
- With a `window` input, and under the contract in 4.1, this gives pipelines
  that are idempotent on rerun and need no stored state: recompute the last
  N days, replace those days.
- A partition for which the component writes no rows is not emptied, so rows
  deleted upstream stay until a `replace`.

### 5.4 `upsert`

```yaml
write: { mode: upsert, key: [order_id] }
```

A new row replaces the existing row with the same key; other rows stay.

- **Copy-on-write.** The gateway finds existing data files that may contain a
  key from the new rows (partition, then key statistics), rewrites those
  files without the matching rows, and commits the rewritten and new files in
  one overwrite. The alternative, equality-delete files, is cheaper to write
  but every reader must apply the deletes: it would end raw-file passthrough
  for such tables and depends on each engine's delete support.
- **What the rewrite must get right** on these format-v3 tables: surviving
  rows keep their row ids and sequence numbers; delete files that already
  apply to a rewritten file are applied, and removed only when nothing else
  needs them; fresh row ids are allocated on every commit attempt; a match
  is confirmed on the key values, never on a hash alone. On a conflict the
  plan is recomputed against the new table state, checking both that the
  files are still live and that no delete file was added for them.
- The keys of the new rows are held in memory. A cap
  (`gateway.upsertMaxKeys`, default 5 million) fails the commit with a
  message that points to partitioning.
- On a partitioned table the partition source columns must be part of the
  key; otherwise a row whose partition changes would exist twice.
- Two new rows with the same key in one run is a user error.

iceberg-go already has a copy-on-write `Delete` that handles lineage
(`table/transaction.go:2901-2989`). The spike decides whether upsert can be
that delete plus an append in one transaction, or needs its own rewrite.
This section is finalised after the spike, before phase F starts.

### 5.5 Compaction

Compaction is abandoned today unless every snapshot since planning is a pure
append (`pkg/icebergjob/compact.go:98-102`). Frequent `replace_partitions` or
`upsert` commits would starve it. The check becomes per file: compaction
proceeds if every file it planned to rewrite is still live and no delete
file was added for any of them.

## 6. Commit protocol and stored state

### 6.1 What is stored

Three tables in the pipeline-api database:

- `component_state`: one row per project, pipeline and component. Holds the
  input checkpoints (`alias → table UUID, snapshot id`), the component's own
  key-value state, a version, and an **epoch** that increases every time a
  gateway begins.
- `commit_intents`: at most one unresolved row per project, pipeline and
  component. The write-ahead record of a commit.
- `component_commits`: one row per run and component that has completed a
  commit, with its result. Pruned with run retention.

### 6.2 The protocol

The gateway calls internal pipeline-api routes, authenticated with the run
token it already holds. The token never reaches the component container.
The gateway already needs pipeline-api at start for the signing keys; it now
also needs it at commit.

1. **Begin**, at gateway start. pipeline-api increments the epoch and returns
   it with the checkpoints and the state. It refuses if another run that is
   not finished holds the component. Outcomes other than "go":
   - this run already completed a commit for this component: see 6.4;
   - an intent is unresolved: the gateway recovers first (6.3).
2. `CloseWriter` no longer commits. It records the writer's files.
3. **`Commit` is a barrier.** The gateway stops accepting new writers and
   writes, finishes every open writer, and fails if any `new` input was
   closed early. Only then:
4. **Prepare.** The gateway sends the intent, and pipeline-api stores it if
   the epoch is still current. The intent is self-contained:
   - for each `new` input: table UUID, from and to snapshot;
   - the component's next state;
   - for each output table: table UUID, write mode and key, the partition
     spec and schema the files were written against, and every file with its
     typed partition values, row count and size.
5. The gateway commits every table and waits for every result. Submission
   blocks when the commit queue is full, where today it fails. The commit
   key in the snapshot summary is derived from the intent id and the table.
6. **Complete.** In one transaction pipeline-api advances the checkpoints,
   stores the state, increments the version, records the commit in
   `component_commits` and resolves the intent. Prepare and complete are
   idempotent on the intent id.

A component that fails before prepare commits nothing and advances nothing.
**Prepare is the decision point**: once an intent is stored, it will be
carried out, by this gateway or by a later one. It is never dropped
automatically.

`iceberg-maintenance` opens no writers and calls no `Commit`; its
maintenance calls stay outside this protocol.

### 6.3 Recovery

An unresolved intent means a gateway stopped between prepare and complete,
with an unknown number of tables committed. The next gateway that begins for
the component, in a pod retry or a later run, carries the intent out: for
each table it commits the recorded files unless a snapshot already carries
the intent's commit key, then calls complete. Then the component runs
normally from the resulting state.

Why this is safe against a late or duplicate commit:

- **In the catalog.** The key check and the commit are made against the same
  loaded table metadata, and Lakekeeper rejects a commit whose base has
  moved. A gateway that lost a race reloads, finds the key and skips. Two
  gateways carrying out one intent therefore commit each table once. The
  commit is recomputed from the intent and the current table state on every
  attempt, including which files a `replace` or `upsert` removes and the
  row ids.
- **In the database.** The epoch fences a stale gateway out of prepare. A
  second complete for the same intent is a no-op.

Recovery uses only the intent, not the current pipeline document, and the
new run's own credentials.

When recovery cannot proceed, because a table in the intent was dropped or
recreated (its UUID differs) or its layout no longer matches the recorded
files, the intent is marked **blocked** and begin fails with a user error.
An operator resolves it with `datuplet pipeline state <name> --abandon`,
which drops the intent without advancing anything and says which tables had
already been committed.

Things that must not undermine recovery:

- **Editing.** Saving a pipeline that removes or renames a component with an
  unresolved intent is refused, as are deleting the pipeline and resetting
  its state, each with the same pointer: run it once, or abandon.
- **Snapshot expiry and orphan-file deletion** skip any table named in an
  unresolved intent. Files written but not yet prepared are protected by the
  orphan cleanup's age threshold, as today.
- **The reaper** may delete a run mid-commit. That is the crash case above.
- **Cancel** after prepare does not stop the data from landing: the grants
  are revoked, the gateway's own commits fail, and the next run carries the
  intent out. This is documented with cancel.
- **The overlap guard** releases when the holding run is finished according
  to the `runs` table; a run stuck as running is released by cancelling it.

### 6.4 At most one commit per component per run

A pod retry (`backoffLimit: 1`) can start a component again after its commit
completed, for example when the pod is evicted before it exits. Running it
again would append the same data twice. So begin answers "already committed"
when `component_commits` has this run and component. The gateway then
refuses reads and writes, and the SDK turns the answer into a clean exit
with the stored result. A component that ignores it fails, which is
harmless: data and state already agree.

For the same reason a component may call `Commit` once. The extractor has
two call sites; the plan checks they are exclusive.

### 6.5 Smaller changes that come with it

- File names include a per-attempt random part, so a pod retry never
  overwrites an object.
- Snapshot summaries gain the pipeline, the component, the write mode and the
  input ranges, which gives lineage for free.
- `TableCommitResult.snapshot_id` is filled.
- Preview runs call begin read-only and never prepare: they read from the
  stored checkpoint, ignore unresolved intents and advance nothing.

### 6.6 Component state

The SDK gains `State()` and `SetState(key, value)`. State is returned by
begin and stored by complete, so a cursor moves only with the data it
describes. Limit: 64 KiB per component.

`http-json-extractor` gains a cursor option as the first user: remember the
largest value of a response field and send it as a request parameter next
time.

### 6.7 Operating it

- `datuplet pipeline state <name>` shows checkpoints, state, version and any
  unresolved or blocked intent, per component.
- `datuplet pipeline state <name> --reset [--component c]` clears
  checkpoints and state. `--abandon` drops an intent (6.3).
- `datuplet trigger --full-refresh` (4.2) also ignores component state for
  the run.
- The run detail in the UI shows, per input, the mode and whether it was an
  increment or a full refresh.

## 7. Partitioning and clustering

- **`partitionBy`**: a list of `{column, transform}`; `transform` defaults to
  `identity`. Same transforms as today.
- **Column types** gain `date`, `timestamp` and `timestamptz`.
  `http-json-extractor` parses ISO 8601 strings into them when a column is
  declared so.
- **`clusterBy`**: a list of column names, ascending, nulls first. It does
  two things. The table's sort order is set. The writer sorts each write
  buffer (`gateway.bufferSize`) as a whole and then cuts it into row groups
  of `gateway.rowGroupSize`, so the row groups that come from one buffer
  cover disjoint ranges and their statistics can prune. Sorting inside a
  single row group would not change its minimum and maximum. Both settings
  are accepted and ignored today; this gives them an effect. Ranges from
  different buffers still overlap, so the benefit is local. A file is
  stamped with the sort order only when it came from one buffer. Sorting
  during compaction would give order per partition and is left for later.
  Arrow has the sort (`compute.SortRecordBatch`).
- **Changing the layout of an existing table.** Today a mismatch is a log
  line. New rule: under `replace` the writer encodes files for the declared
  layout, and the commit changes the partition spec and sort order and
  replaces the files in one transaction, since every old file goes. Under
  any other mode a mismatch is a user error when the writer opens.
- Bucket entries cannot declare a layout.

## 8. What changes where

| Area | Change |
|---|---|
| `pkg/pipeline/iospec` (new) | the entry types, shared |
| `pkg/pipeline/config`, `validate` | new shape; old shape rejected; new checks |
| `pkg/k8s/api/v1`, CRD manifests, controller | same types; pipeline, component and trigger time into the gateway config |
| `pkg/datagateway` | strict config; enforced inputs and outputs; commit barrier at `Commit`; begin, prepare, complete; recovery; one commit per run |
| `pkg/datagateway/goplane` | row filter, incremental scan, row-group sort, attempt-unique file names |
| `pkg/icebergjob` | `replace` fixes, `replace_partitions`, `upsert`, layout change on replace, per-file compaction check |
| `pkg/pipelineapi` | three tables, internal begin/prepare/complete routes, state API, guards on edit and delete, trigger `--full-refresh` |
| `api/proto`, `sdk/go`, `cmd/mock-datagateway` | names, reader delta info, state calls; dead surface removed |
| components | all four schemas and parsers; sql-transform empty input and refresh variable; extractor cursor and time types |
| `ui/product` | list editors for inputs and outputs with mode, key, partition and cluster fields |
| preview | rewrite rules for the new shape |
| docs, examples, skills, e2e pipelines | rewritten to the new shape; an incremental example |

## 9. To confirm in a spike before building

The review answered several of these from the iceberg-go v0.7.0 source.
"Read" means found in the source and not yet run.

| # | Question | State |
|---|---|---|
| 1 | A row filter prunes files and filters rows; a file is provably all-matching when its residual is `AlwaysTrue` | read (`table/scanner.go:1808-1814`, `table/partition_residual.go:276-283`) |
| 2 | The append scan returns exactly the appended files; the snapshots in a range can be walked | read (`table/incremental_append_scan.go:212-277`, `table/snapshot_ancestry.go:103`) |
| 3 | `ReplaceFiles` empties a table and removes delete files | read (`table/transaction.go:1772-1819`) |
| 4 | A spec change, a sort-order change and a replace fit in one transaction | read (`table/update_spec.go:290-304`, `table/transaction.go:589-611`) |
| 5 | A sort for an Arrow record batch exists | read (arrow-go `compute.SortRecordBatch`) |
| 6 | Upsert by copy-on-write: which mechanism, and its cost and memory on a table of realistic size | open |
| 7 | Rebuilding a commit from recorded paths and partition values on a partitioned format-v3 table, in another process | supported on paper; open |

The spike runs 1 to 5 and 7 once against a real Lakekeeper, as in the
previous change, and investigates 6.

## 10. Order of work

Each phase is one pull request and leaves `main` working.

| Phase | Content | Depends on |
|---|---|---|
| 0 | Spike (section 9); findings appended to this spec | |
| A | The I/O model (section 3): shape, one definition, strict parsing, enforcement, dead surface removed | |
| B | `window` read, `replace` fixes, `replace_partitions`, time types, compaction check | A, 0 |
| C | `partitionBy` and `clusterBy` rules, layout change on replace, row-group sort | A, 0 |
| D | Commit protocol, `new` read, operating commands | A, 0 |
| E | Component state, extractor cursor | D |
| F | `upsert` | B, C, D |

After B, stateless incremental pipelines work. After D, checkpointed ones.

## 11. Decisions for the maintainer

1. **`outputs.processors`** (the `drop` processor): remove and rewrite its
   example with sql-transform, or keep as a field of an output entry.
   Recommended: remove.
2. **Default write mode `append`.** The alternative is no default, with
   `write.mode` required. Recommended: `append`.
3. **Upsert by copy-on-write**, not equality deletes. Recommended as written;
   the spike can overturn it.
4. **pipeline-api becomes necessary at commit time**, not only at gateway
   start. The alternative keeps checkpoints in Iceberg snapshot summaries,
   which avoids the dependency but cannot cover several output tables or
   components with no table output, and is lost to snapshot expiry.
   Recommended: as written.
5. **One pull request per phase** rather than one for the whole plan, which
   is what the contributor guide prescribes. Recommended: per phase; the
   whole is too large to review at once.
6. **`onRewrite` defaults to `fail`.** The alternative default, `rebuild`,
   keeps pipelines running but silently replaces append outputs.
   Recommended: `fail`.
7. **Prepare is final.** Once a component has called `Commit`, a cancel or a
   crash delays its data, it does not undo it. The alternative, dropping an
   intent when no table was committed yet, cannot be made safe against a
   commit that lands late. Recommended: as written.

**Decided 2026-12-31** (maintainer):

1. Remove `outputs.processors`. Accepted.
2. **The default write mode is `replace`** (full load), everywhere. This
   overrides "defaults to `append`" in section 3: a rerun is then idempotent
   by default, and appending is an explicit choice.
3. **Upsert is configurable**: `write.strategy: equality_delete |
   copy_on_write`. Equality deletes are preferred as the default, because
   upsert matters most on very large tables where rewriting files is
   expensive. The spike compares both and may argue for the other default.
   This overrides the single-mechanism text in section 5.4, which is
   rewritten after the spike.
4. pipeline-api at commit time. Accepted.
5. **One pull request** for the whole plan, with the phases as its commits;
   there is no production install and iteration speed matters more.
6. `onRewrite` defaults to `fail`. Accepted.
7. Prepare is final. Accepted.

## 12. Out of scope

- Row-level change reads from tables that are rewritten (changelog scan).
- `replace_where` with an arbitrary filter. `replace_partitions` covers the
  aligned case.
- Column projection and general filters on inputs.
- Global sort during compaction; partition spec evolution without `replace`.
- Backfill by overriding the run's trigger time.
- Resuming a failed run from the failed stage.

## 13. Design review round 1

Codex reviewed sections 3 to 7 narrowly and returned "needs changes" with
ten findings. All are folded in above.

| # | Finding | Change |
|---|---|---|
| 1 | Dropping an intent when no table looked committed can race a commit that lands late; a stale pod of the same run is not excluded | Intents are never dropped automatically; epoch fencing; safety argued from the catalog's own conflict check (6.2, 6.3) |
| 2 | A pod retry after a completed commit runs the component again and duplicates output | At most one commit per component per run (6.4) |
| 3 | The intent did not hold enough to rebuild a commit, and recovery depended on the current pipeline | Self-contained intent; blocked state; edits, deletes and resets refused while unresolved (6.2, 6.3) |
| 4 | Expiry, orphan cleanup and the reaper can remove what recovery needs | Maintenance skips tables in an unresolved intent; reaper and lease release stated (6.3) |
| 5 | Moving the commit needs a real barrier; maintenance and empty outputs need rules | Barrier defined; maintenance outside the protocol; `replace` applies only to opened writers (5.2, 6.2) |
| 6 | Checkpoint advance was under-specified; a full re-read into an append output duplicates rows | One pin per input; advance only on a full read; equal endpoints; `onRewrite: fail` by default, `rebuild` replaces append outputs (4.2) |
| 7 | Rounding the window does not make `replace_partitions` safe | Stated as a contract; the checkable cases are rejected; example corrected (3, 4.1) |
| 8 | Copy-on-write upsert must keep row lineage and handle delete files | Requirements listed; mechanism left to the spike; compaction check extended (5.4, 5.5) |
| 9 | Sorting inside a row group does not tighten its statistics | Sort a whole write buffer, then cut row groups (7) |
| 10 | The `drop` processor is used by an example; bare-name resolution and preview remapping were undefined | Stated (3, 11) |

Not re-reviewed after these changes.
