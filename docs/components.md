# Component schemas

RFC 027 made each built-in component's config shape a first-class, versioned
artifact instead of a shape hand-copied into the Helm chart. This page
documents the authoring rules; for the config shape of a specific component,
read its `schema.json` directly (pointers below) or fetch it live:

```bash
datuplet components get <name> --schema
```

Datuplet ships four built-in components (`data-generator`,
`http-json-extractor`, `sql-transform`, `iceberg-maintenance`). Each runs as an ordinary
container alongside the Data Gateway sidecar; the component communicates with
the sidecar via gRPC and HTTP — it never touches S3 directly.

Image registry: `ghcr.io/kacurez/<name>:<components.tag>` — the tag tracks the
chart's `components.tag` (the release version; `v0.12.1` in this release).

---

## Source of truth + sync

- `components/<name>/schema.json` — JSON Schema draft 2020-12, one per
  component, next to the code that parses the config. Schema and parser are
  authored and updated together, in the same commit.
- `make sync-component-schemas` copies each into
  `charts/datuplet/files/component-schemas/<name>.json`; the
  ComponentDefinition templates read them via `.Files.Get` rather than
  embedding an inline blob (Helm can only read files inside the chart
  directory, hence the synced copy). CI runs the sync target and
  `git diff --exit-code charts/` to catch drift.

## The Form Subset (normative)

The browser UI's pipeline builder renders component config as a **form**,
recursively, at any depth — no separate "advanced mode" needed for a
schema that stays within this subset:

| Construct | Control |
|---|---|
| `object` + `properties`/`required` | field group (nested groups collapsible) |
| `array` of objects | repeater cards with add/remove |
| `array` of scalars | list editor |
| `additionalProperties: {type: string [enum: …]}` | key→value map rows (e.g. data-generator's `random.schema: column→type`) |
| scalar `string`/`integer`/`number` | input (numeric where typed) |
| `boolean` | checkbox; tri-state select when `default` is present (unset / true / false) |
| `enum` | select |
| `x-datuplet-secret: true` | secret picker (`$[key]` reference, RFC 026 semantics unchanged) |
| `x-datuplet-multiline: "<lang>"` | code textarea (e.g. `"sql"`) |
| `x-datuplet-advanced: true` | property grouped into one collapsed **Advanced** section |
| `x-datuplet-produces` (schema root only) | dynamic-output table-name resolution for the inputs picker |
| `title`, `description`, `default`, `examples` | display metadata (below) |
| `minimum`/`maximum`/`minLength`/`minItems`/`pattern` | advisory client-side checks; server + component stay authoritative |

**Out of subset:** `oneOf`, `anyOf`, `allOf`, `not`, `$ref`, `$defs`, `if`,
`then`, `else`, `patternProperties`, `const`. A node using one of these
renders as a JSON sub-editor for that node only — never a whole-form
fallback. This fallback path exists for **third-party / operator-registered**
component schemas only; built-ins must lint clean and never exercise it.

### Schema lint

`pkg/pipeline/schemalint` walks every `components/*/schema.json` (enforced in
CI via `pkg/pipeline/schemalint/schemalint_test.go`) and fails on:

1. **Invalid or out-of-subset schema** — every node must be valid JSON with a
   `type`, and must not use any of the forbidden keywords above.
2. **Missing description** — every property must have a non-empty
   `description`.
3. **`required` + `default` contradiction** — a property cannot be both
   required and carry a `default` (see below for why).
4. **Unknown or misplaced annotation** — every `x-datuplet-*` key must be one
   of the five below, and `x-datuplet-produces` is only allowed at the schema
   root.

### The five `x-datuplet-*` annotations

| Annotation | Effect |
|---|---|
| `x-datuplet-secret: true` | Property renders as a `$[key]` secret picker instead of a plain text input. A plaintext secret can never be entered through the form. |
| `x-datuplet-multiline: "<lang>"` | Property renders as a code textarea (e.g. `"sql"` for `sql-transform`'s `sql` field). |
| `x-datuplet-advanced: true` | Property is grouped into one collapsed **Advanced** section instead of appearing inline. |
| `x-datuplet-doc` | Optional long-form help, shown on hover. Ships to agents alongside `description` via `datuplet components get --schema`, since both live in the schema itself. |
| `x-datuplet-produces` | **Schema root only.** A dot/wildcard path into the component's own config that yields its runtime output table names (e.g. data-generator's `"tables[*].name"`). Lets the pipeline builder's inputs picker resolve "produced upstream" tables automatically. UI-only sugar — the server never resolves it; a dynamic-bucket output whose names can't be resolved this way shows as `<bucket> (dynamic)` and isn't selectable. |

### Descriptions and defaults

- `description` is the always-visible one-line hint and is lint-mandatory.
- `default` is **display metadata only** — rendered as placeholder text or an
  empty-option label (e.g. `— default (1GB) —`). An untouched field
  stores nothing in the saved doc; the component applies its own default at
  runtime. This is also why `required` + `default` on the same property is a
  lint error: a required field can never be left unfilled, so a display-only
  default on it is a contradiction. Dynamic defaults ("all CPUs granted to
  the container") belong in `description` or `x-datuplet-doc`, never in
  `default`.

## IO capability

Each component definition declares whether it consumes and/or produces
tables, via `spec.io` on the `ComponentDefinition` CRD
(`pkg/k8s/api/v1/component_types.go`):

```go
IO *ComponentIO `json:"io,omitempty"`

type ComponentIO struct {
    Inputs  string `json:"inputs,omitempty"`  // none | optional | required (default optional)
    Outputs string `json:"outputs,omitempty"` // none | optional | required (default optional)
}
```

- `inputs`/`outputs`, each one of `none`, `optional`, or `required` (empty
  string / omitted defaults to `optional`).
- The catalog API (`GET /api/v1/components(/{name})`) always returns a
  resolved, never-empty `io: {inputs, outputs}` object per component.
- UI gating: `inputs: none` hides the Inputs section entirely (extractors,
  data-generator); `outputs: none` hides the Outputs section.
- Validation: declaring `inputs` on an `inputs: none` component is an error;
  omitting inputs on an `inputs: required` component is an error; symmetric
  for outputs.
- `io` lives at the **definition** level, not per version — it declares what
  kind of component this is (extractor / transform / writer), which is
  identity, not per-version behavior.
- Built-in IO declarations: data-generator / http-json-extractor
  are `{none, required}`; sql-transform
  is `{required, required}`.

## What schema validation cannot catch

The Form Subset deliberately excludes `oneOf`/`if`-`then`-`else`, so
component-internal semantic invariants — e.g. data-generator's "exactly one
of `random`/`literal`, and `random.limit` must be non-empty" — cannot be
expressed in `schema.json` and are **not** caught by `validate` or `PUT`.
These stay component-enforced: the component fails fast at start with exit 1
(`FailedUser`) and a `DUPLET_STATUS_MESSAGE:`-prefixed explanation. See
[docs/known-limitations.md](known-limitations.md).

---

## data-generator

Generates random or literal rows inline from pipeline YAML — useful for
testing pipelines without an external data source.

**Image:** `ghcr.io/kacurez/data-generator:v0.12.1` · **Registry name:**
`data-generator` · **IO:** `{inputs: none, outputs: required}`

**Config schema:** [`components/data-generator/schema.json`](../components/data-generator/schema.json)
(`x-datuplet-produces: "tables[*].name"`). Two mutually-exclusive generation
modes per table — `random` (column-to-type schema + stop limit) or `literal`
(explicit columns + rows) — enforced by the component at start, not by the
schema (see "What schema validation cannot catch" above).

**Supported column types (random mode):** `string`, `int`, `long`, `float`,
`double`, `boolean`, `date`, `timestamp`, `now`, `uuid`.

**Fault injection:** `random.userErrorMessage` simulates a user-error exit at
a random row — a first-class platform-test tool for exercising pipeline
failure paths.

**Reproducibility:** Same `run_id` + `table_name` → same row sequence (PCG
seeded from SHA-256 of the pair).

---

## http-json-extractor

Fetches JSON from an HTTP endpoint and writes it as an Iceberg table. Supports
single-request and paginated modes.

**Image:** `ghcr.io/kacurez/http-json-extractor:v0.12.1` · **Registry name:**
`http-json-extractor` · **IO:** `{inputs: none, outputs: required}`

**Config schema:** [`components/http-json-extractor/schema.json`](../components/http-json-extractor/schema.json)
(`x-datuplet-produces: "table_name"`).

For API keys, use `$[name]` in the `headers` map and set the value in the
project's managed secrets. See [docs/secrets.md](secrets.md).

**Field projection:** the optional `fields` config is an array of
`{path, name}` objects. `path` is a dot-path into the (possibly nested) source
record, e.g. `country.value`; `name` is the output column name. When `fields`
is set, only the listed fields are emitted, renamed to `name` — anything not
listed is dropped. Omit `fields` entirely to emit every field of the source
record unchanged.

```yaml
config:
  url: https://api.example.com/users
  array_path: results
  fields:
    - path: id
      name: user_id
    - path: address.country.value
      name: country
```

**Cursor:** `cursor` makes each run fetch only what is newer than the last
committed run saw.

```yaml
- name: events
  component: http-json-extractor
  config:
    url: https://api.example.com/events?order=asc
    table_name: events
    cursor:
      field: updated_at              # dot-path in the record
      param: since                   # query parameter sent with each request
      initial: "2026-01-01T00:00:00Z"  # optional, used while nothing is stored
  outputs:
    - table: raw.events
      write: { mode: append }        # required: a defaulted mode is refused
```

- The stored value is the largest `field` among the records written, sent as
  `param` on every request (every page) of the next run. It is stored together
  with the rows: a run that fails before its commit is
  [recorded](incremental.md#how-a-commit-works) fetches the same records again; a
  recorded commit is completed later, and the value advances with it. A run
  without newer records keeps it.
- Values are numbers (compared by value) or RFC 3339 timestamps (compared by
  instant), and are sent back as the API wrote them. A record without the field,
  or with another kind of value, fails the run. Numbers may have 128 characters,
  timestamps 9 digits after the second. Changing `field` starts again from
  `initial`. Logs and messages never show the values.
- The API does the filtering: the component writes every record it gets back.
  The API should return records *strictly* newer than `param`. An inclusive
  filter returns the last record again, which `append` duplicates. With an
  exclusive one, a record that arrives in the source later with the same value as
  the last one is missed.
- A run that `pagination.max_records` or `max_pages` cuts needs records in
  ascending order of `field`, else it fails: what it did not write would be
  skipped for good. It never stops between records of the same value: it leaves
  all of them to the next run, and fails if the limit holds no other value. To
  see the record after the limit it may request one page more, or up to three if
  they are empty and neither `page_size` nor `stop_when_empty` makes an empty page
  the end. If all three are empty, it leaves the last value to the next run too.
  The records of the last value are kept in memory until the next value; more than
  10,000 of them, or about 16 MiB, fail the run.
- `datuplet trigger --full-refresh` ignores the stored value and fetches
  everything again. If there was one, the `append` output is **replaced**.
- `write.mode: replace` keeps only the latest run's records (none, if nothing is
  new).
- A preview sends the stored value of the saved pipeline, so it shows what the
  next run would fetch, and stores nothing.
- The stored value is [component state](incremental.md#cursors-and-component-state):
  `datuplet pipeline state <name>` shows it and `--reset` clears it.

To try two runs locally:

```bash
make extractor-local CONFIG=cursor.json WRITE_MODE=append STATE_FILE=/tmp/cursor-state.json
```

**Output format:** the component streams **Arrow IPC** to the Data Gateway —
not JSONL. The 64 KiB JSONL per-line limit from earlier releases no longer
applies to this component.

**Column typing — typed inference by default.** Each output column gets its
own Arrow type: joining the kind (integer / float / boolean / string /
nested) of every value sampled across the first 8192 records, per column,
resolves it to Int64, Float64, Boolean, or String — an all-integer column
infers Int64, mixing in a float widens the column to Float64, and any other
mismatch (or a nested object/array) degrades it to String. A `string`
column — declared or inferred — keeps a value's **exact source text**
rather than re-parsing it (`5938028332` stays `5938028332`, `1.50` stays
`1.50` — no float round-tripping); downstream consumers that need numeric
operations on a string column (e.g. `sql-transform`) must `CAST` it
explicitly. Set `schema_inference: strings` to make every column
unconditionally a string — the escape hatch for a feed too irregular for
typed inference to fit reliably.

> `strings` mode is **not** a compatibility mode for tables created before
> 0.12.0. It reproduces what the *component* used to put on the wire, not the
> table schema that used to result: pre-0.12.0 the component emitted untyped
> JSONL and the **gateway** inferred the schema, coercing strings into
> `timestamptz`, `long`, and `double` and marking most columns `required`.
> Nothing the component can emit today reproduces that. See the compatibility
> caveat below.

**Declared output columns.** A pipeline doc can declare, for this
component's output table, an explicit `{name, type}` column mapping under
the `columns` of its `outputs` entry (`int`/`long`/`float`/`double`/`boolean`/`string`/`variant`/`date`/`timestamp`/`timestamptz`
— see [docs/pipeline-api.md](pipeline-api.md#output-column-mapping-columns); for `variant`, including how scalar values behave, see [Raw JSON into VARIANT](pipeline-api.md#raw-json-into-variant)). When
present it overrides `schema_inference` and column inference entirely: only
the mapped columns are written, with the mapped types, from every record —
no sampling, no inference for that table. `fields` still composes with a
declared mapping: `fields` selects/renames from the source record first, and
the mapping then types the resulting (already-renamed) columns by name.

`date`, `timestamp` and `timestamptz` columns take JSON **strings only**
(`YYYY-MM-DD`; `YYYY-MM-DDTHH:MM:SS[.fraction]` with or without `Z`/`±HH:MM`); null stays null. A value
with an offset is converted to UTC (a `timestamp` column then drops the zone),
and one without a zone is taken as UTC. Epoch numbers and unparseable strings
fail the run as a user error naming the column, row index and value. Rules:
[pipeline-api.md](pipeline-api.md#output-column-mapping-columns).

Note `int` is **32-bit** (Iceberg's `int`) and `long` is 64-bit — declare
`long` for anything that may exceed ±2³¹, such as an epoch-millis timestamp
or a large surrogate key. A value that doesn't fit a declared `int` fails the
run as a user error rather than being truncated. Inference, by contrast,
always chooses Int64 for integers: it cannot know from the first batch that a
later value will still fit 32 bits, so narrowing there would turn a
late large value into a failed run.

**Schema:** with a declared `columns` mapping, the output
columns are exactly the mapped names, in mapped order and type — regardless
of `fields`/`schema_inference`. Otherwise, with `fields` set, the output
columns are the projected names, in declared order (typed per
`schema_inference`). Without either, the schema is the sorted union of
top-level keys seen across the first 8192 records, fixed for the rest of the
run (also typed per `schema_inference`).

**Late-column limitation.** Without `fields` or a declared column mapping,
because the schema is fixed after the first 8192 records, a field that first
appears later in the response is **not written** — the old buffer-everything
path did include it. This is the deliberate cost of bounded memory: the
component never buffers the whole response, only up to one batch's worth of
records while it infers columns. Mitigation: the run logs one `WARN` naming
the dropped field(s) (capped at 64 distinct names — the affected-record
count itself is always exact) and the number of affected records. If the
response's shape is not uniform within its first 8192 records, set `fields`
explicitly (or declare `columns` on the output entry) so every column you need
is guaranteed from record one. See
[docs/known-limitations.md](known-limitations.md).

**Late-type-violation limitation (typed inference and declared columns
only).** A later value that no longer fits its column's already-fixed Arrow
type — e.g. a column of `1, 2, 3` followed later by `"n/a"` — fails the run
(exit code 1) naming the offending column, rather than being coerced or
silently dropped. Mitigation: declare that column as `string` in
the output entry's `columns`, or set `schema_inference: strings` to sidestep
type-fit failures entirely. See [docs/known-limitations.md](known-limitations.md).

**Compatibility caveat.** Writing into a **pre-existing table whose emitted
schema does not match it** — a different column set, or the same column
name now inferred/declared with a different Arrow type than the table
already has — fails Iceberg's schema check, for both `append` and
`replace` — `replace` replaces the table's data and delete files, not its
catalog schema. Use a fresh table name, declare
`columns` to pin a stable schema across runs, or drop the
old table first.

**Tables created before 0.12.0 may carry a schema this component can no
longer produce.** Pre-0.12.0, schema decisions were made gateway-side from
untyped JSONL, and that path did things the component-side path deliberately
does not:

| pre-0.12.0 (gateway inference) | 0.12.0+ (component/SDK) |
|---|---|
| parsed date-like **strings** into `timestamptz` / `date` | a JSON string stays `string` |
| numeric-looking **strings** became `long` / `double` | a JSON string stays `string` |
| integers could land as `double` | integral values are always `Int64` |
| most columns `required` (non-nullable) | every column is nullable |

Whether a given legacy table is still writable depends on what the old
inference produced for it. Check its current schema first —
`datuplet storage schema <ns>.<table>`:

- **All columns `string` and nullable** → still writable: set
  `schema_inference: strings` (or declare every column as `string`) to emit a
  matching schema. Gateway-side inference marked a column nullable whenever
  its sample contained a null, so this case is real, not hypothetical.
- **Any `timestamptz` / `date` column, any `required` (non-nullable) column,
  or a numeric column whose values arrive as JSON strings** → not
  reproducible. The declared-column vocabulary has no timestamp/date type and
  no way to mark a column `required`, so neither a `columns` mapping nor
  `schema_inference` can match it. Write to a new table name, or delete the
  table and let the next run recreate it:

  ```bash
  datuplet storage --remote <url> delete raw.my_table --confirm raw.my_table
  ```

  That deletes the data files too and cannot be undone; the UI's table page
  has the same action behind a typed confirmation.

A run that hits the unreproducible case fails at commit with an Iceberg schema
error naming the table (visible in the component's status message and the
gateway sidecar log).

**Local debugging.** `make extractor-local
CONFIG=cmd/mock-datagateway/example-nyc311.json` builds and runs the real
binary against a mock Data Gateway, reporting rows written and peak RSS. The
target's default ports (`GRPC_ADDR=localhost:50051`, `HTTP_ADDR=localhost:50052`)
can already be bound by something else — on macOS, Canonical Multipass commonly
holds port 50051 via launchd. The target detects this and aborts fast (rather
than hanging) with a suggested override; pass your own, e.g.:

```bash
make extractor-local CONFIG=cmd/mock-datagateway/example-nyc311.json \
  GRPC_ADDR=localhost:51051 HTTP_ADDR=localhost:51052
```

Real measured example: 200,000 rows streamed in 25 batches at roughly 94 MB
peak RSS.

---

## sql-transform

Runs user-supplied SQL inside an embedded DuckDB engine. Inputs arrive from the
Data Gateway as parquet chunks over its HTTP read endpoint, are staged on the
component's ephemeral disk and exposed to the SQL as `read_parquet` views.
Outputs are written back through the Data Gateway; no S3 credentials touch the
component.

**Image:** `ghcr.io/kacurez/sql-transform:v0.12.1` · **Registry name:**
`sql-transform` · **IO:** `{inputs: required, outputs: required}`

**Config schema:** [`components/sql-transform/schema.json`](../components/sql-transform/schema.json)
(`sql` is `x-datuplet-multiline: "sql"`; `threads`/`memory`/`max_temp_size`/
`temp_directory` are `x-datuplet-advanced`).

**Key points:**

- Inputs arrive from the Data Gateway as parquet chunks over its HTTP read
  endpoint, are staged on the component's ephemeral disk and exposed to the user
  SQL as `read_parquet` views (bounded RAM; a one-shot stream cannot be scanned
  twice, so nothing is materialized in memory).
- Each input table entry is a view named after its `alias`, else its table name.
  A bucket entry in `inputs` creates no view.
- The SQL `CREATE TABLE <name>` must match the output entry's `alias`, else its
  table name. Only table entries in `outputs` are written.
- `write.mode: replace` (the default) replaces the table's data; `append` adds rows;
  `replace_partitions` replaces the partitions the SQL writes rows to, so the SQL
  must write each of them whole; `upsert` replaces the rows with the same
  `write.key`, so the SQL must return one row per key
  ([incremental.md](incremental.md#upsert)).
- The component is credentials-clean: it holds no S3 or Lakekeeper credentials.

**Limitations:**

- Every input is read in full, unless its entry sets `read: {mode: window, ...}`;
  the SQL then sees only the rows of the window.
- Schema evolution: if your SQL creates an output table with a different schema than
  the existing Iceberg target, the commit fails with `FailedUser`.

---

## iceberg-maintenance

Runs Iceberg table maintenance on each declared output table. Four tasks run per
table in a fixed order: `compact`, `rewrite_manifests`, `expire_snapshots`,
`delete_orphan_files`. Only `compact` is on by default. The component does no
data I/O itself: it calls the Data Gateway's maintenance RPCs once per output
table, and the gateway (which holds the vended storage credentials) does the work.
A failed task skips the remaining tasks for that table only.

**Image:** `ghcr.io/kacurez/iceberg-maintenance:<components.tag>` · **Registry
name:** `iceberg-maintenance` · **IO:** `{inputs: none, outputs: required}`

**Config schema:** [`components/iceberg-maintenance/schema.json`](../components/iceberg-maintenance/schema.json)
(`min_input_files`, `max_input_files`, `target_manifest_size_mb` and `max_files`
are `x-datuplet-advanced`).

| Key | Default | Floor / range | Meaning |
|-----|---------|---------------|---------|
| `dry_run` | `false` | | Plan only: every enabled task reports what it would do and changes nothing. |
| `compact.enabled` | `true` | | Bin-pack small files, and rewrite files with deleted rows, into one atomic `replace` snapshot that also removes the delete files (equality deletes, position deletes, deletion vectors) nothing needs any more. |
| `compact.target_file_size_mb` | pipeline `gateway.targetFileSize` | 16-2048 | Target compacted file size. |
| `compact.min_input_files` | 5 | >= 2 | Small files needed in a partition before it is rewritten. |
| `compact.max_input_files` | 2000 | >= 1 | Input files rewritten per run; the rest waits for a later run. |
| `rewrite_manifests.enabled` | `false` | | Merge small manifests into fewer larger ones. |
| `rewrite_manifests.target_manifest_size_mb` | 8 | >= 1 | Target manifest size. |
| `expire_snapshots.enabled` | `false` | | Expire old snapshots and delete the files only they reference. |
| `expire_snapshots.older_than_hours` | 168 | 24-87600 | Expire snapshots older than this. |
| `expire_snapshots.retain_last` | 10 | >= 1 | Always keep this many newest snapshots. |
| `delete_orphan_files.enabled` | `false` | | Delete files under the table location that no snapshot references. |
| `delete_orphan_files.older_than_hours` | 72 | 25-87600 | Only files older than this are deleted. |
| `delete_orphan_files.max_files` | 10000 | >= 1 | Cap on files deleted per run. |

The gateway enforces the `older_than_hours` floors for expiry and orphan
cleanup, the 87600 h maximum, and `retain_last` (`InvalidArgument`, exit 1).
Every other bound in the table is validated by the config schema only.
`retain_last` has no explicit "0 = default": the schema minimum is 1, so the
default of 10 applies only when the field is omitted.

```yaml
- name: maintain
  component: iceberg-maintenance
  config:
    compact: { target_file_size_mb: 128 }
    rewrite_manifests: { enabled: true }
    expire_snapshots: { enabled: true, older_than_hours: 168, retain_last: 10 }
    delete_orphan_files: { enabled: true, older_than_hours: 72 }
  outputs:
    - table: raw.events
```

**Key points:**

- List each table as `- table: <bucket>.<table>`; outputs with only `bucket`
  entries exit 1. `write` is ignored.
- With every task disabled (`compact.enabled: false` and nothing else on) the
  run exits 1 with `no maintenance task enabled`.
- Statuses, per task: `compact` `COMPACTED`, `ALREADY_COMMITTED`,
  `NOTHING_TO_DO`, `SUPERSEDED`, `DRY_RUN`; `rewrite_manifests` `REWRITTEN`,
  `NOTHING_TO_DO`, `DRY_RUN`; `expire_snapshots` `EXPIRED`, `EXPIRED_PARTIAL`,
  `NOTHING_TO_DO`, `DRY_RUN`; `delete_orphan_files` `DELETED`, `NOTHING_TO_DO`,
  `DRY_RUN`. All exit 0. One `DUPLET_STATUS_MESSAGE:` line (prefix
  `maintenance: `) summarises every table and task. `files_left unknown` in the
  expire summary means the expiry committed but the deletion set could not be
  computed; the files are left for `delete_orphan_files`.
- `expire_snapshots` and `delete_orphan_files` (dry runs too) leave a table alone
  while a commit that writes it is unfinished or blocked: the summary says
  `SKIPPED: unresolved commit intent (prepared)` or `(blocked)`. Find the
  pipeline that writes the table with `datuplet pipeline state <name>`, then run
  it again, or abandon the commit. If the gateway cannot ask pipeline-api, it skips as well
  and says so. Both exit 0; the other tasks and tables run as usual.
- gRPC `NotFound`, `PermissionDenied`, `InvalidArgument`, `FailedPrecondition`
  exit 1 (FailedUser); anything else (conflict exhaustion, storage/catalog
  errors, cancellation) exits 20. With several tables the worst outcome wins.
- Compaction alone does not reclaim space: old files stay until
  `expire_snapshots` removes the snapshots that reference them. Without
  `expire_snapshots` the summary says so.
- `expire_snapshots` refuses (exit 1) and commits nothing when its keep-set
  guard sees iceberg-go would remove a snapshot that must be kept, for example
  under a skewed writer clock or foreign per-ref retention.
- A `dry_run` of `rewrite_manifests` writes temporary manifests and then deletes
  them.
- The maintenance RPCs are served only to this component (the controller sets
  `table_maintenance` on its gateway); any other component gets
  `PermissionDenied`.
- Retention comes from the stage config, not from Iceberg table properties, so
  two pipelines maintaining one table with different values race: the last run
  wins.

**Limitations:**

- In a preview run the output tables are redirected to a scratch namespace, so
  the component only does something if an earlier stage of the same preview
  wrote the table; otherwise it ends `FailedUser` (table not found).
- See [known-limitations.md](known-limitations.md#table-maintenance) for the
  safety assumptions behind snapshot expiry and orphan deletion.

---

## Writing your own component

Use the Go SDK (`sdk/go/`) to build a component.
The SDK is ~200–300 LOC and exposes three operations: `OpenWriter`,
`WriteChunk` / `Write`, and `Close`. The SDK handles gRPC connection, config
resolution, and secret delivery from the Data Gateway sidecar.

Go components can opt into writer-side Arrow output via the `sdk/go/arrow`
module: `StringSink` batches records into self-contained IPC streams as an
all-String `RecordBuilder`, with optional first-batch schema inference when
you don't supply explicit columns. `InferringSink` is the typed sibling —
it infers one Arrow type per column from the first batch, or writes an
exact declared column set (name + type, via the module's `ArrowTypeFor`
vocabulary) with `WithTypedColumns`. Either sink's `Add`/`Finish` can return
a `TypeViolationError` for a value that no longer fits its column's type —
a user-error condition (map it to `sdk.ExitUserError`, not `ExitAppError`).
Both are the writer-side counterpart of that module's existing Arrow reader;
base `sdk/go` stays Arrow-free.

**End with `sdk.ExitStartError(err)` when `sdk.New` fails.** On a retry of a run
that already committed the component, the error is `sdk.ErrAlreadyCommitted` and the
component exits 0 with the status message `already committed`; the gateway would
refuse all its reads and writes. `New` waits up to 15 minutes: the gateway may first
wait for another run or finish the commit of an earlier one.

**Close every writer, then call `Commit` once.** Nothing is committed before
it, and a writer that was not closed, or lost a chunk, fails it with no table
changed. On any earlier failure exit without `Commit`.

**Read every `read.mode: new` input you open to the end**, or `Commit` fails: it
records the input as consumed. The end is the `io.EOF` of `NextChunk` (or
`NextChunkTo`, which streams a chunk to a writer), not `Chunk.IsLast`: with that
call the SDK acknowledges the read, so make it only when all chunks before are
processed. Without the SDK, call `AckReader` or `POST <http_endpoint>/ack` with
`{"rows": N}`, the sum of the chunks' rows. `Reader.Range()` returns the table snapshots such an
input covers, and `Reader.Refresh()` whether the component starts over and has to
drop what it kept from earlier runs. See
[incremental.md](incremental.md#only-new-rows-readmode-new).

**Keep what a later run needs in the component state.** `State()` returns a
small JSON object that is kept per pipeline and component, and
`SetState(key, value)` changes one key of it, for example a cursor. Set it
before `Commit`: the state is stored only together with what that call commits. A
run that fails before its commit is [recorded](incremental.md#how-a-commit-works)
keeps the old state; a recorded commit is completed by the next attempt or run,
and the state advances with it. The state is limited to 64 KiB,
and every output needs an explicit `write.mode` (`SetState` is refused
otherwise, see `Config().DefaultedModeOutputs`). It is empty in a full refresh
(`datuplet trigger --full-refresh`), which replaces the `append` outputs of a
component that had state and leaves only the state that run sets; a preview reads it but stores nothing.

**Always check `Commit`'s result, not just its error.** A per-table commit
failure (an Iceberg schema conflict, a 409, a credential problem) comes back
as a *successful* RPC carrying `Success: false` — so `if _, err :=
client.Commit(ctx); err != nil` alone reports the component as having
succeeded while its outputs were never committed. Check `result.Success`, and
on failure use `result.FailureDetail()` for the message: `result.Error`
only names the tables that failed and those already committed; the real reason
is in the **per-table** `Error`. Commit failures are `ExitAppError` (≥20) per the exit-code
contract.

Write a `schema.json` next to your parser, following the Form Subset rules
above, and register it as a `ComponentDefinition` with the appropriate `io`
capability — see any built-in's chart template under
`charts/datuplet/templates/components/` for the shape.

See [`sdk/go/client.go`](../sdk/go/client.go) for the entry points.
