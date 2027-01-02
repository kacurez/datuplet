# Follow-ups of the incremental I/O model — design

Status: draft, 2027-01-02, revised after one Codex design review; the maintainer accepted the three recommendations of §13 on 2027-01-02
(section 13). Plan: [2027-01-02-incremental-followups.md](../plans/2027-01-02-incremental-followups.md).
Implementation starts only on the maintainer's go.

Sources: [incremental I/O design](2026-12-27-incremental-io-design.md),
[incremental.md](../../incremental.md), [known-limitations.md](../../known-limitations.md), and a
read of the code at `3c9ffe8` and of iceberg-go v0.7.0 and gocloud v0.46.0 as pinned in `go.mod`.
What was not checked is marked **not verified**.

## 1. Intent

The incremental model works, but it has many settings. Group **A, usability**: a user sees fewer
choices and is told what a choice does, and an operator can set the limits the docs talk about. Group
**B, gaps**: three things the first version left out of the gateway. Every design is the smallest one
that closes the gap. There is no production instance, so nothing carries migration code.

| Item | Today | Decision | Size | Tier |
|---|---|---|---|---|
| A1 validator warnings | in the CLI, the API and the UI | done; fix one wrong heading | S | Medium |
| A2 full refresh in the UI | API and CLI only | a checkbox on the trigger page | S | Medium |
| A3 advanced I/O fields | always visible | `strategy` and `onRewrite` under "Advanced" | S | Medium |
| A4 gateway limits in the chart | not settable | five values, checked against each other | M | Medium |
| A5 "pick your pattern" page | missing | one page, three new examples | S | Medium (it also edits a skill file) |
| B1 column projection | every column is read | `read.columns`, after a spike | M | High |
| B2 dead position deletes and DVs | never removed from the table | extend the equality-delete rule to them | S | Medium |
| B3 create-only survivors on GCS | S3 only | the same condition on GCS | S | Medium |

Tiers: [REVIEW.md](../../../REVIEW.md).

## 2. A1 — validator warnings

**Done, nothing to build.** Both warnings exist (`checkUpserts`,
`pkg/pipeline/validate/validate.go:317-366`): an `equality_delete` upsert that nothing in the
pipeline compacts, and `read.mode: new` on a table the same pipeline upserts.

They reach the user in `datuplet pipeline validate`, in the validate endpoint and the 200 answer of
`PUT` (`pkg/pipelineapi/http/pipeline_handlers.go:281-290`), and in the builder after Validate and Save,
also on the entry itself (`ui/product/pages/pipeline-detail.js:914-980`).

One defect: the heading is "Saved with warnings" also after Validate, which saves nothing
(`ui/product/lib/findings.js:34`). It becomes "1 warning" / "N warnings", like the heading for
errors. This goes with A2 and A3.

## 3. A2 — full refresh on the trigger page

### 3.1 Today

The page has one button. It posts `{}` and goes to the run page as soon as the answer has an `id`
(`ui/product/pages/pipeline-trigger.js:38-52`).

The API accepts `{"fullRefresh": true}`. When the refresh can have no effect, the 201 answer has a
`warning` and the run starts anyway (`pkg/pipelineapi/http/run_handlers.go:151-160`). The CLI has
`--full-refresh`, and the run page shows a "full refresh" chip.

### 3.2 Design

One checkbox above the button, not checked when the page opens. The text under it is always visible:

> ☐ **Full refresh**
> Reads every `read.mode: new` input from the start and starts components without their stored state.
> The run replaces the pipeline's `append` outputs. Those tables should have no other writer: its rows
> would be lost.

With `id` and no `warning` in the answer the page goes to the run, as today; an error shows as today.
With a `warning` it stays, and shows the warning and a link "Open run", because the run page does not
have that text. The button stays disabled then: a second click would start a second run.

The text has to carry the warning, because nothing else reliably does. The gateway refuses the commit
only when the output's snapshots still show another writer; it does not see expired snapshots or a
commit made at the same moment ([incremental.md](../../incremental.md#only-new-rows-readmode-new)).
It says "the pipeline's `append` outputs" although a component with neither a `new` input nor stored
state writes as usual: the page does not know which ones those are.

Not done: a confirmation dialog (the checkbox is the deliberate act), and hiding the checkbox.

### 3.3 Tests, risk

The request body and the choice between "navigate" and "stay" move to a pure module,
`ui/product/lib/trigger.js`, with `trigger.test.mjs` next to it, as for the other UI logic: `node
--test ui/product/lib/*.test.mjs` runs 23 tests today and all pass. **No CI job runs them**
(question 1). There are no DOM tests, so the page itself is checked by hand.

Risk: a user ticks the box without reading, and a table with a second writer loses its rows.

## 4. A3 — advanced I/O fields

### 4.1 Today

An upsert output shows `strategy`, and a `new` input shows "if the table was rewritten"
(`onRewrite`), next to the required fields (`ui/product/lib/io-editor.js:191-208`). Both have a
default that is right for most users.

### 4.2 Design

Both selects move into an "Advanced" disclosure on the entry. It reuses the markup of the gateway
settings, `<details class="sform-group sform-advanced">`
(`ui/product/pages/pipeline-detail.js:348-353`).

It is rendered only when it has a field: a `new` input or an `upsert` output. It is open when the entry
has a value other than the default (`copy_on_write`, `rebuild`, or an unsupported value from YAML), or a
finding on `read.mode`, `read.onRewrite` or `write.strategy`: the A1 warning on `read.mode` tells the
user to set `read.onRewrite`. A stored explicit default, such as `strategy: equality_delete`, leaves it
closed and is kept in the document.

### 4.3 What stays first-class

`write.key`, `read.column`, `read.last` and `partitionBy` are required by their modes. `clusterBy` and
`columns` are optional, but one line each when empty; moving them is a second layout change without a
complaint behind it. The YAML does not change.

### 4.4 Tests, risk

`advancedOpen(entry, list, findings)` is a pure function in `io-entries.js`, with cases in
`io-entries.test.mjs`: default, explicit default, non-default, unsupported value, each finding path.
Risk: a user does not find `copy_on_write`. The patterns page (A5) has a row for it.

## 5. A4 — gateway limits in the chart

### 5.1 Today

The gateway reads its limits from its environment. The operator builds that environment and sets
only the run id, debug, profiling and the iteration (`buildGatewaySidecarEnv`,
`pkg/k8s/controllers/pipelinerun_jobs.go:617`), so "have the operator raise the environment variable"
([troubleshooting.md](../../troubleshooting.md)) cannot be followed without a code change. Also, the
gateway only logs an invalid value and uses the default, and validation does not know the ceilings: a
document above one is saved, and the run fails when the gateway starts.

### 5.2 Values

A top-level block, because two workloads use it:

```yaml
# Limits of every Data Gateway sidecar. Empty: the gateway's default.
gatewayLimits:
  upsertMaxKeys: ""              # most keys one run may upsert into a table
  maxPendingDeleteKeys: ""       # most equality deletes a table may have
  deletedKeyBytes: ""            # memory for the deleted keys of a read
  compactDeletedKeyBytes: ""     # the same for one partition of a compaction
  commitTimeout: ""              # one table's commit, such as 10m
```

| Value | Variable `DATUPLET_GATEWAY_…` | Range | Effective default |
|---|---|---|---|
| `upsertMaxKeys` | `UPSERT_MAX_KEYS` | 1 - 100000000 | ceiling 2000000 |
| `maxPendingDeleteKeys` | `MAX_PENDING_DELETE_KEYS` | 1 - 100000000 | ceiling 2000000 |
| `deletedKeyBytes` | `DELETED_KEY_BYTES` | 1 MiB - 64 GiB | 384 MiB |
| `compactDeletedKeyBytes` | `COMPACT_DELETED_KEY_BYTES` | 1 MiB - 64 GiB | the larger of 1536 MiB and 4 × the effective `deletedKeyBytes` |
| `commitTimeout` | `COMMIT_TIMEOUT` | 10s - 1h | 5m; a `copy_on_write` commit always gets at least 30m |

The first two are ceilings; a document can only go lower. A document without `maxPendingDeleteKeys`
gets that ceiling. One without `upsertMaxKeys` gets the lesser of its ceiling and the effective
pending limit, so raising only `gatewayLimits.upsertMaxKeys` changes nothing for such a document.

Left out: `MAX_OPEN_PARTITIONS` and `PARTITION_BUFFER_BYTES`. They trade memory for file size, and the
better fix is a coarser partition or sorted input.

### 5.3 The path of a value

1. The chart renders a variable on the operator Deployment only when the value is set, under the
   gateway's own name. `0` counts as set, so that it is refused and not ignored. Numbers go through
   `int64`, as in the pipeline-api template; otherwise Helm prints `2e+06`.
2. The operator parses the five at start, with the gateway's ranges. An invalid one stops it with an
   error that names the variable. It already does this for the pull policy
   (`cmd/pipeline-operator/main.go:199-206`).
3. `buildGatewaySidecarEnv` copies the set ones to every sidecar.
4. The chart renders the two key limits on pipeline-api too, for validation. pipeline-api parses them
   with the same code and also stops on an invalid one.

The names, ranges and parsers move to a leaf package, `pkg/gatewaylimits`, so that the operator does
not pull in the data plane. Running pods keep their limits; the next run gets the new ones.

### 5.4 Validation quotes the real limit

`ValidatePipelineDoc` and `ValidateTyped` get a `limits *Limits` argument,
`Limits{UpsertMaxKeys, MaxPendingDeleteKeys}`. It is not part of `Policy`, which is nil for
superadmins: a ceiling the gateway enforces holds for everyone.

- **nil: not enforced.** No ceiling finding at all.
- **Not nil: both fields are the effective ceilings.** pipeline-api builds it once at start, with
  2000000 filled in for an unset variable. A zero field never means "default".

The validate, `PUT` and preview handlers pass the configured limits, both in the first pass and in the
second one with `Policy`. All others pass nil:

- Trigger, both controllers, and the stored document read for the resources gate. Trigger answers 500
  to any error finding (`run_handlers.go:115-121`), so a document saved before the operator lowered a
  ceiling would get an opaque answer. Without the check the gateway refuses with its own message.
- The rewritten document of a preview (`preview/service.go:167`) and the compaction document. The
  preview handler has already checked the document, and the rewrite does not touch `gateway`; enforcing
  a default here would refuse what the handler just allowed.

Above the ceiling is an **error** on validate, `PUT` and preview:

```
gateway.maxPendingDeleteKeys: 5000000 is more than this installation allows
(2000000); lower it, or ask the operator to raise gatewayLimits.maxPendingDeleteKeys
```

**Who sees it.** For a non-superadmin, `PUT` and preview turn every error whose path starts with
`gateway.` into a 403 that says superadmin privileges would help
(`pipeline_handlers.go:267-273`, `preview_handlers.go:118-124`). That is false for a ceiling, and
already today for the fixed bounds, such as `bufferSize`. `Finding` gets a field that is not
serialized, `OverPolicy bool` with `json:"-"`, which only `checkGatewayBounds` sets, and the two
handlers test it instead of the path. Every other `gateway.` error then is an ordinary 400 with
findings, the same for every user. The JSON, the CLI and the UI do not change.

The A1 compaction warning quotes the effective pending limit: the document's, else the ceiling, else
(nil limits) 2000000. The UI placeholders hardcode 2000000 (`ui/product/lib/gateway.js:9-10`); they
become "the operator's limit", without a number.

### 5.5 Values that contradict each other

A reader holds at most 96 bytes per deleted key (`icebergjob.DeletedKeyBytes`). If
`maxPendingDeleteKeys` × 96 is more than `deletedKeyBytes`, the pending limit can never be reached:
the gateway refuses the upsert earlier, with a different message.

`charts/datuplet/templates/validate.yaml` refuses, with defaults filled in for empty values,
`maxPendingDeleteKeys` × 96 > `deletedKeyBytes`, and a set `compactDeletedKeyBytes` below
`deletedKeyBytes`:

```
gatewayLimits.maxPendingDeleteKeys 10000000 needs gatewayLimits.deletedKeyBytes
of at least 960000000 (96 bytes per key); it is 402653184
```

The operator and pipeline-api check the ranges, not the chart. `upsertMaxKeys` above `maxPendingDeleteKeys` is allowed: it
is useful for `copy_on_write`, which leaves no deletes. The comment in `values.yaml` recommends twice
the minimum, as the defaults have, because two concurrent upserts may pass the pending limit together.

### 5.6 Memory, tests, docs, tier

The sidecar has no memory request or limit ([known-limitations.md](../../known-limitations.md),
"Sidecar memory"). Raising `deletedKeyBytes` raises what a read may use on the node, and raising
`upsertMaxKeys` what a run may use, up to a fixed 512 MiB per table. The `values.yaml` comments say
so. Risk: an operator raises a limit and the node runs out of memory.

Tests: `tests/charttmpl` for the rendering and both refusals (the golden renders cover only Lakekeeper
and do not change); the operator's parsing and sidecar environment; validator and handlers above, at and
below the ceiling, as superadmin and not, and with nil limits; a policy violation is still a 403; a
preview between 2000000 and a raised ceiling is created. Docs: the sentences that say nobody sets or
knows these limits, in [incremental.md](../../incremental.md#limits),
[pipeline-api.md](../../pipeline-api.md) and [troubleshooting.md](../../troubleshooting.md), and
[install.md](../../install.md).

Tier: Medium. No CRD and no CODEOWNERS path is touched. CLAUDE.md still asks for `make e2e-k8s`
because the operator changes.

## 6. A5 — "pick your pattern"

A new page, `docs/pipeline-patterns.md`. It answers one question: which modes do I combine? It
explains nothing that [incremental.md](../../incremental.md) already explains; each row links there.

It starts with three questions: does the source give everything or only changes, does a row change after
it is written, and is there a key? Then this table:

| You have | Read | Write | Example |
|---|---|---|---|
| a small source, or one that always gives everything | `all` | `replace` | `etl-duckdb.yaml` |
| an API that can filter by time or id | component cursor | `append` | **new:** `api-cursor.yaml` |
| events that never change, processed once | `new` | `append` | **new:** `incremental-new.yaml` |
| late rows within a known period | `window` | `replace_partitions` | `incremental-window.yaml` |
| rows that change and have a key | `all` or a cursor | `upsert`, with compaction | `upsert.yaml` |
| a growing raw table, merged into one row per key | `new` | `upsert`, with compaction | **new:** `incremental-merge.yaml` |
| as above, but read much more often than written | as above | `upsert`, `strategy: copy_on_write` | a snippet on the page |

Each pattern gets five to ten lines of YAML, what the second run does, and the one mistake to avoid. The
page ends with "when it goes wrong": full refresh, state reset, and links to troubleshooting.

It is linked from `docs/incremental.md`, `docs/pipeline-api.md` (inputs), `README.md`,
`examples/README.md` and the pipeline format reference of the `datuplet-operator` skill.

`examples/examples_guard_test.go` only parses the examples, so the three new ones are also checked
once by hand with `datuplet pipeline validate`. Not done: a wizard or templates in the builder.

## 7. B1 — column projection

### 7.1 Today

A reader plans and serves all columns (`pkg/datagateway/goplane/reader.go:126`). Nothing in the
document, the gateway config or `OpenReaderRequest` (`api/proto/gateway/v2/gateway.proto:227-233`)
names columns.

`sql-transform` writes every input file to the pod's local disk and builds a `read_parquet` view
over the files (`components/sql-transform/io.go:20-45`), so a query on 3 of 50 columns downloads and
stores all 50. Gateway and component share a pod; what costs is object store to gateway, the pod's
disk, and CPU.

A file without deletes and with the current schema is passed through **raw**. Decoding was measured
at about 15 times slower ([gateway verification](2026-11-01-all-go-gateway-verification.md)). A
projected read must decode, or at least rewrite, each file. So projection can make a read slower, and
this decides the design.

### 7.2 Options

| | (a) columns in the document | (b) range reads from DuckDB | (c) columns derived from the SQL |
|---|---|---|---|
| User writes | `read.columns` | nothing | nothing |
| Needs | projected scan in the gateway | HTTP ranges, `httpfs` in the image, a new acknowledgement protocol | a reliable column list from DuckDB, then (a) |
| Files with deletes | yes | no, the gateway decodes them | yes |
| Other components | yes | only those with DuckDB | no |

(b) is best for the user, but it replaces the read protocol, in which a `GET` returns one whole chunk
and acknowledges the one before it. (c) is fragile: several statements, `SELECT *`, views on views.

**Decision: (a).** It is the only one that works for every component and every file, and (c) can
later fill in the same field.

### 7.3 Design

```yaml
inputs:
  - table: raw.events
    read: {mode: new, columns: [event_id, customer_id, amount]}
```

- `columns` is under `read`, because on an output `columns` is already a list of names and types. It is
  a list of top-level column names; empty or absent means all. It works with every mode, and not on a
  `bucket` entry. The component sees only these columns, in the order of the table.
- An unknown name fails at open as a user error that lists the table's columns. Validation checks
  only form and duplicates; it does not know the table.
- The gateway scans the listed columns plus those it needs itself, the window column and the keys of
  equality deletes, and drops the extra ones at the end.
- When the list is set, every file is decoded, also one that could be raw: the files of one input
  must have one schema. A list of all columns behaves as if it were not set.

Changes: `pkg/pipeline/iospec` (type, validation), the DeepCopy code, the hand-written CRD, the
gateway, the builder (one text field under "Advanced"), docs. No proto change: the gateway has the
entry in its config. `OpenReader` copies the resolved `read.columns` into `ReaderSpec`
(`pkg/datagateway/server_v2_reading.go:122`), which both the ordinary and the pinned (`new`) reader
get.

Tests the later plan must have: round trip and rejection (unknown key, duplicate, on a `bucket` entry,
on an output) in all three strict parsers, the document, the CRD and the gateway config; the slice of
a deep copy is its own (`Read.DeepCopyInto` is a plain assignment today); both reader paths.

The equality-delete and window code finds columns by **position** in the table schema
(`pkg/icebergjob/deleted_keys.go:132`). It has to use positions in the scan schema instead. This is
the part most likely to go wrong, and wrong means deleted rows come back.

### 7.4 Spike first

The value depends on two things that are **not verified**: whether iceberg-go v0.7.0 fetches only
the needed column chunks from the object store, and whether the decoded path is fast enough with few
columns.

The spike is a branch that is thrown away: a hardcoded column list in the reader. One table of about
1 GiB with 50 columns, on the integration fixture; 3, 10 and 25 columns, and raw as the baseline.
Measured: bytes and requests to the object store, gateway CPU and peak RSS, wall time until the
component has all files, temporary disk.

- **Go** if 3 of 50 columns take no longer than raw and read at most 20% of the bytes.
- **Stop** otherwise, and record the numbers in known-limitations. A fixture on the same host hides
  network time, so a narrow miss is repeated against a real bucket before stopping.

The result is a report, `docs/superpowers/specs/<date>-column-projection-spike.md`. After a "go", B1
gets its own short spec and plan. The CRD makes it High tier.

## 8. B2 — dead position deletes and deletion vectors

### 8.1 Today

Compaction rewrites every data file a delete applies to, and then removes the equality delete files
nothing needs (`deadEqualityDeletes`, `pkg/icebergjob/equality_deletes.go:17-45`). Dead position
deletes and deletion vectors stay: compaction drops iceberg-go's lists of them
(`pkg/icebergjob/compact.go:267`), because a listed position-delete file may also cover files outside
the rewrite. Datuplet never writes either kind; another engine on the same table does.

The results are correct, and the rewritten files are not slowed down: they have a higher sequence
number than the old delete, so the planner no longer attaches it. What remains is the cost of the dead
entries: every scan plan reads their manifests, and because the current snapshot lists the files,
expiry and orphan cleanup never delete them.

Which files a live position delete matches: those with the same or a lower sequence number that it
names (`referenced_data_file`), or else those of its partition whose path is within its `file_path`
bounds. On an unpartitioned table with the default truncated bounds that is often every older file
(known-limitations, M5c, which says "every file of the table"; that is corrected).

### 8.2 Design

Use the rule we have for all delete files. `deadEqualityDeletes` becomes `deadDeletes`:

- **needed**: every equality delete, position delete and deletion vector that the scan plan attaches
  to a data file that stays;
- **dead**: every other live delete file of the snapshot.

The rule asks the same planner that readers use, so "dead" means that no reader would load the file.
A position delete shared with a file outside the rewrite is attached to that file and stays. One
left over from an earlier compaction goes the next time, also when there is nothing to rewrite.

A Puffin file can hold several deletion vectors, so a vector is identified by path **and**
referenced data file, not by path alone; this includes the merge with the deletes of the replaced
partitions (`commit_shared.go:544-549`), which compares paths today. Only the entry in the manifest
is removed; no Puffin file is rewritten. The file itself goes when no snapshot lists it any more.

The set is computed again on every commit attempt, as today. The same function serves
`replace_partitions` (`pkg/icebergjob/commit_shared.go:540`) and `copy_on_write`
(`pkg/icebergjob/upsert_cow.go:89`). They get the wider rule too. `replace` already removes every
delete file.

What is visible: `DeletesRemoved` of the internal result counts all delete files. It reaches the
gateway log (`deletes_removed=`), also for a run of `iceberg-maintenance` with `dry_run: true`. It is
not in the RPC response, so neither the component nor the CLI shows it, and that stays so. Nothing
promises raw reads: a file is raw only without deletes, with the current schema, and not a compacted
file of a v3 table, which carries lineage columns.

### 8.3 Tests, risk

iceberg-go's `Table.Delete` with `write.delete.mode=merge-on-read` writes position deletes on a v2 table
and deletion vectors on a v3 table, so no foreign engine is needed. Cases: a position delete of one
rewritten file; one shared with a file that stays, until a later compaction rewrites that file too; a
delete left without any data file; two vectors in one Puffin file, one dead; `replace_partitions` and
`copy_on_write` on a table with position deletes. After each, the rows are the same as before.

Risk: removing a delete that is still needed brings deleted rows back. The rule is conservative when
the planner is: it over-attaches, as with M5c. Then a delete stays until every file it matches is
rewritten, which on a table above `max_input_files` takes several runs.

iceberg-go identifies a removed vector by referenced data file and path
(`table/transaction.go:1858-1868,1960-1973`), so one of two vectors in a Puffin file can go. Its own
test of this passes at v0.7.0 (`TestRewriteDataFilesPreservesSiblingDeletionVector`), but through the
automatic removal. Our path, an explicit `DeleteFile`, is **not run** yet. That test comes first; if
it fails, vectors stay out and the docs keep saying so.

## 9. B3 — create-only survivors on GCS

### 9.1 What can go wrong

A `copy_on_write` upsert writes the surviving rows of a file to a new "survivor" file. On S3 the
upload carries `If-None-Match: *`, so it fails if the name is taken (`createUpload`,
`pkg/datagateway/goplane/storage.go:82-92`). On GCS the condition is not sent: our GCS IO opens the
writer without options (`pkg/datupleticeio/gcs_factory.go:458-470`).

If two writers chose the same name, the later upload would replace the earlier object, and a table that
already referenced it would have wrong rows or fail to read.

**This is not a live bug.** The name has a random UUID (version 4) per commit and per recovery, plus
a counter per file (`pkg/datagateway/goplane/upsert_cow.go:51`). Every fresh upload, also of a conflict
retry or a recovery, has a new name. Only a transport retry inside the storage client sends a name
again, with the same bytes. So only a UUID collision or a future naming bug could cause the overwrite.
The condition is a second line of defence, and GCS should have the one S3 has.

### 9.2 Design

- `gcsIO` gets a method that creates a file with gocloud's `IfNotExist`, next to `Create`, behind a
  small exported interface of `pkg/datupleticeio`.
- `createUpload` uses that interface for a survivor file. The S3 branch stays as it is: iceberg-go's
  blob IO has another signature, and its upload tuning is for S3 only.
- gocloud turns `IfNotExist` into the GCS precondition `DoesNotExist`, and a 412 into
  `FailedPrecondition`.

**A 412 fails the commit attempt**, and nothing else. It does not say whose object is there: another
writer's, or ours from an upload whose answer was lost. Comparing sizes would not settle it and could
hide the bug the condition is there to find. So the gateway never adopts the object. The intent stays
prepared and recoverable (a 412 is not `IsNotApplicable`, so it does not block it), and the recovery
uploads under a new name. An object of ours that was left behind is an orphan.

### 9.3 Tests, risk

A unit test with gocloud's in-memory bucket, which honours `IfNotExist`, behind `gcsIO`: the second
write of a name fails, and the first object is unchanged. `TestCreateUploadSurvivorOnce` does this for
S3. **There is no fake-gcs-server test to extend.** The comment in `.github/workflows/pr.yml:73-76` and
CLAUDE.md mention one, but `TestDatupletGCSFactoryEndToEnd` always skips
(`pkg/datupleticeio/gcs_factory_test.go:322-327`). The condition on the wire is proven only by an
upsert on a real bucket, by hand, on GKE.

Risk: if the answer to a successful upload is lost and the client repeats the request, it gets a 412
and a good commit attempt fails; the recovery then succeeds. S3 has the same behaviour today. On GCS
the precondition marks the upload as idempotent, which allows the client to retry it
(`storage@v1.66.0/writer.go:471`, `http_client.go:1212-1236`; read, **not run**).

## 10. Out of scope

DOM or browser tests for the UI; CPU and memory requests or limits for the gateway sidecar; new read or
write modes and general filters; rewriting or merging delete files; a fake-gcs-server fixture;
create-only uploads for ordinary data files; any change to existing YAML (B1 adds one optional field,
if the spike passes).

## 11. Verification

Every PR: `go build ./... && go test ./...`, `make lint`, and the UI tests when it touches `ui/`.

| Item | Unit tests (PR CI) | Docker integration (PR CI) | By hand |
|---|---|---|---|
| A1-A3 | `node --test`, **not in CI today** | — | builder and trigger page against `make deploy-local`: no warning, warning, error |
| A4 | validator, operator, `tests/charttmpl` | — | `make e2e-k8s` on OrbStack; then set a value and read the sidecar's environment in a run's pod |
| A5 | the examples parse | — | `datuplet pipeline validate` on the new examples |
| B1 | after the spike | the spike runs on this fixture | a real bucket if the result is close |
| B2 | the needed/dead rule, both Puffin cases | `pkg/icebergjob`, goplane | — |
| B3 | in-memory bucket | S3 test unchanged | on a real bucket: two `copy_on_write` upserts (the condition is sent), and a same-name create-only write of a disposable object (it is refused) |

PR CI does not prove: the UI (until question 1 is decided), the `PUT` and validate handler tests (they
need `TEST_DATABASE_URL`, which no workflow sets), the GCS condition against the real service, and
`deadcode`, which only `make lint` runs. `e2e.yml` runs the cluster suite on every PR, but on
S3-compatible storage only.

## 12. Pull requests and order

1. **UI** — the A1 heading, A2, A3. S. Next to it, as its own High-tier PR, the CI step of question 1.
2. **Docs** — A5. S. It can run next to PR 1; its text names the "Advanced" disclosure, so it merges
   after it.
3. **Gateway cleanup** — B2 and B3, two commits. S. Independent of the others.
4. **Limits** — A4. M. It waits for the e2e run on OrbStack.
5. **B1 spike** — no code is merged, only the report; the numbers decide.

## 13. Questions for the maintainer (decided)

The maintainer accepted all three recommendations on 2027-01-02.

Codex agreed with each, and the plan follows them.

1. **Should PR CI run the UI unit tests?** One step, `node --test ui/product/lib/*.test.mjs`.
   *Decided, as recommended:* yes, as its own small PR, because `.github/workflows/` makes
   whatever carries it High tier. "No" drops plan task 3.
2. **Should a document above the operator's limit be an error or a warning?** *Decided, as
   recommended:* error, the same for all users (5.4). Such a run can only fail. "Warning" changes the
   severity in plan task 8 and a sentence in task 9.
3. **Is the B1 threshold right** (no slower than raw at 3 of 50 columns, at most 20% of the bytes)?
   *Decided, as recommended:* yes. If pod disk is the real pain, accept slower reads and say so
   before the spike. Another threshold changes only plan task 10.
