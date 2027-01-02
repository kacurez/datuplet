# Custom Go component (`go-code`) — design

Status: draft, 2027-01-02, revised after the Codex design review (12 Important findings). Nothing is built.
Implementation starts only on the maintainer's go, with the spike of section 3.

Sources: the code at `7459b7d`, [incremental.md](../../incremental.md), [pipeline-api.md](../../pipeline-api.md),
[known-limitations.md](../../known-limitations.md), and the source of the Go 1.27.5 toolchain. What was not checked is
marked **not verified**. No compile time, memory or throughput was measured: every such number is a proposed threshold.

## 1. Intent

A generic built-in component that runs Go code written in the pipeline document. It covers what `http-json-extractor`
cannot fetch and what SQL cannot express, without authoring, building and registering a component. The main user is an
agent that iterates on an ETL pipeline with previews.

Decided by the maintainer, not reopened here: the language is Go; the libraries are a fixed set baked into the image,
and no module is fetched at run time; one component may read tables, write tables and call external APIs; the code
stands inline in the component config only.

Decided by this design: the code is compiled in the component container at start, by a launcher that runs it as a child
(4). The user writes one Go file and gets the `etl` package, not the SDK client (6). Column types come from a Go struct
or declared `columns`, never from data (6.3). The wrapper commits, not the user (7.2). The component is off by default,
for deployments whose pipeline editors are trusted with native code and cluster egress, and cannot be enabled before
prerequisite P1 is rolled out (8.1).

## 2. What exists and constrains the design

1. **The config reaches the component only through the gateway**, with secrets resolved (`sdk.Client.ParseConfig`). On
   the way the code is stored in the Pipeline and PipelineRun objects and in the gateway's ConfigMap. Request bodies are
   capped at 1 MiB (`pkg/pipelineapi/http/pipeline_handlers.go:187`).
2. **Exit codes**: 1 is a user failure, every other non-zero code an application failure. A Go panic exits 2 and would
   be reported as Datuplet's fault.
3. **The status message** is taken from the *last* line that contains `DUPLET_STATUS_MESSAGE:`, whoever printed it, and
   cut at 1,024 bytes (`pkg/lib/status/status.go:44-60`). It is all a run shows; only a failed preview also returns log
   tails.
4. **A failed pod is retried once** (`backoffLimit` 1), a preview never. A cancel deletes the PipelineRun
   (`pkg/pipelineapi/runbackend/k8s.go:384`), so nothing is retried after it.
5. **Only superadmins may set `resources`** in a document. A set block replaces the component's defaults as a whole
   (`pkg/k8s/controllers/resource_clamp.go:21`). Project namespaces have a LimitRange with a default of 1 CPU and 512Mi
   for a container that sets no limit, and none for disk (`pkg/pipelineapi/k8s/limitrange.go`).
6. **There is no validation hook per component.** The precedent is a check by component name (`maintenanceComponent`,
   `pkg/pipeline/validate/validate.go:394`).
7. **`$[` anywhere in a config string is refused** unless the whole string is a secret reference. A reference is allowed
   in every string field, not only in those marked secret (`pkg/pipeline/validate/schema.go:70-105`).
8. **A preview renames buckets**, not tables or aliases (`pkg/pipelineapi/preview/rewrite.go`).
9. **Every reader of a `new` input must be read to its end**, or the commit is refused
   (`pkg/datagateway/increment.go:235`). This includes one that was opened only for its schema.
10. **Opening a writer does not tell the types of an existing table** (`pkg/datagateway/server_v2_writing.go:310`), and
    the SDK's `Sink` opens no writer if no row came (`sdk/go/arrow/typed_sink.go:246`).

## 3. Spike first

One throwaway image and one Go test program, in Docker or on a cluster, **under the component's default limits**
(section 4.4) and with no network during the compile. Report as `2027-01-XX-custom-go-component-spike.md`. The
thresholds are for the maintainer to confirm before the spike runs.

**Method.** The program has 100 lines and imports `etl` stubs, Arrow and pgx. For each of 20 runs a new container starts
and the source is *changed*, so that the user's package and the link are never in the cache. The worst run counts. All
rows are measured on **amd64 and arm64**, on native machines; emulated numbers do not count. If no arm64 machine is at
hand, a CI runner on a throwaway branch is used.

| # | Measured | Go | Maintainer decides | Stop |
|---|---|---|---|---|
| S1 | Changed source compiles and runs offline, as UID 1000, from the read-only cache | all 20, both | — | any failure that is not fixed in the spike |
| S2 | Container start to user `main`, image on the node | ≤ 10 s | 10–30 s | > 30 s |
| S3 | Peak memory of the container while compiling | ≤ 768 MiB | ≤ 1.5 GiB | > 1.5 GiB |
| S4 | Disk written by one compile | ≤ 512 MiB | ≤ 1 GiB | > 1 GiB |
| S5 | Compressed image | ≤ 400 MB | ≤ 800 MB | > 800 MB |
| S6 | Arrow path, 3 of 50 columns, wall time against `sql-transform` | ≤ 1.5 × | ≤ 3 × | > 3 × |
| S7 | Row path, same work, against the Arrow path | ≤ 4 × | > 4 × | — |

**What a band decides.** The worse architecture counts.

- **Go** in every row: task 2 starts, with the defaults that were measured.
- **Stop** in any row: no implementation. The report says which alternative of section 4.1 would avoid the cause.
- **Maintainer decides**: work waits for a recorded decision on one named change, then the row is measured again with
  it. A compile that runs out of memory or disk counts under S3 or S4, measured with that limit doubled. S2: accept the
  wait for previews, or call compiler and linker directly with a prepared import config. S3: raise the default memory
  limit to 2Gi; a compile above 1 GiB *fails* under the present default, so a "go" without this decision is impossible.
  S4: raise the default disk limit. S5: drop libraries, pgx first. S6: find the cost in the reader before task 3. S7:
  ship rows with a documented size limit, or the Arrow level alone.

Also recorded, without a threshold: S2 with cache files dated six days back, since Go trims entries unused for five days
(`cmd/go/internal/cache/cache.go`), and what the pod reports when the compiler, or the user's program, exceeds the
memory limit, and when the disk is full.

## 4. Execution model

### 4.1 Alternatives

**Compile in the pod: chosen.** It adds no service, keeps the whole language and any pure Go library at native speed,
and leaves the run's shape in the operator as it is. Its price is a compile per pod start. Against it:

- **yaegi (interpreter)**: no compile, but interpreted, a subset of Go (lag behind new versions **not verified**), and
  generated symbol tables for every package.
- **WASM on wazero**: a real sandbox, but no ordinary sockets in `wasip1`, so HTTP and gRPC need host functions we would
  write; it still compiles, runs slower, and copies all data across the boundary.
- **Compile at save**: no cost at run time, but a build service on user input and an artifact store with its own
  authorization. It stays possible later, keyed by the hash of code, image and architecture. A cache shared between
  projects would be a way to run code in another project.

### 4.2 The launcher

The compile runs **in the component container**, not in an init container: the code comes from the gateway, which is
itself a sidecar, and a second container would need a shared volume and a second place that reports errors.

1. Connect with `sdk.New`. If the run already committed, end with exit 0 and **no compile** (`ErrAlreadyCommitted`).
2. Parse the config and check the code (section 9.1), again, as a document can reach a run without the API.
3. Write the file to a new directory under `/tmp` and build it (4.3).
4. Run the binary as a **child in its own process group**, not by `exec`: a panic in a goroutine that user code started
   cannot be recovered by the wrapper, so somebody must be left to see it. On SIGTERM or SIGINT, signal the group, and
   after 10 s kill it; Kubernetes allows 30 s by default. When the child has ended, kill what is left of its group.
5. Drain the output, map the result to an exit code (7.1), and print the status message as the last line.

**Output.** The launcher reads stdout and stderr by line. It replaces secret values (8.3) and breaks the prefix
`DUPLET_STATUS_MESSAGE:` in the child's lines, so that only the launcher sets the status. After 10 MiB it prints one
line that says so, **keeps reading and discards**, so that the child never blocks on a full pipe. The status line does
not count against that limit. If a grandchild holds the pipe open, the launcher waits 5 s and goes on.

### 4.3 The build

- **Contents**: the Go toolchain; the module in `/opt/go-code/src`; the cache in `/opt/go-code/cache`. The module has a
  generated `main.go` that calls `etl.Main(Run)`, and a package `internal/deps` with a blank import of every allowed
  package, which `main` does not import. It exists **before** `go mod vendor` runs, since vendoring copies only packages
  that something imports, and building it warms the cache.
- **One environment** for the warm-up and the run, set in one file that both read, with absolute paths:
  `GOCACHE=/opt/go-code/cache`, `GOFLAGS=-mod=vendor -trimpath -buildvcs=false`, `CGO_ENABLED=0`, `GOPROXY=off`,
  `GOSUMDB=off`, `GOTOOLCHAIN=local`, `GOENV=off`, `GOTELEMETRY=off`, `GOWORK=off`, `HOME=/tmp`. Go derives the cache
  path from the home directory if it is not set; any difference in flags makes the cache miss.
- **Permissions**: toolchain, module and cache belong to root and can be read, not written, by UID 1000, which builds
  and runs. The user's file is added with `-overlay`. S1 proves both; if Go needs to write to the cache, the remedy is a
  copy of its index in `/tmp`, measured again.
- **Writable space**: `GOTMPDIR` and the binary are in `/tmp/go-code`, which must allow execution. The launcher runs a
  small test program from there first; if that fails, it ends with exit 20 and says so. Nothing else is written, so the
  design survives a later read-only root filesystem with a volume on `/tmp`.
- **Time limit** 120 s, then exit 20. The compile counts against a preview's timeout (300 s by default), as does the
  image pull.

### 4.4 Resources

| | Requests | Default limits | Maximum |
|---|---|---|---|
| CPU | 100m | 2 | 2 |
| Memory | 256Mi | 1Gi | 4Gi |
| Ephemeral storage | 1Gi | 2Gi | 10Gi |

- **A partial override keeps the other limits.** `applyDefaultsThenClamp` changes for every component: a limit that the
  document does not set comes from the component's default, or is the document's request if that is higher.
- **Minimum.** For `go-code` the validator and the operator's admission refuse a memory limit below the compile's need
  (768Mi until S3 says otherwise) or a disk limit below 1Gi, with a message that gives the minimum.
- **The launcher reads the actual limit** from the cgroup (`memory.max`, or the v1 file) and sets `GOMEMLIMIT` of the
  child to 80% of it. Without a limit, as in a local `docker run`, it sets none and logs that. It does not trust a
  number from the config.
- **The gateway** gets explicit limits too. A new chart value `gatewayResources` is passed by the operator to the
  gateway container of every run pod; empty, the default, leaves it as today. The chart **refuses**
  `components.goCode.enabled` unless it has limits for CPU, memory and ephemeral storage. Starting point for
  `docs/install.md`: 1 CPU, 2Gi, 10Gi. Together both containers of a pod are bounded in all three.

## 5. Configuration

`components/go-code/schema.json`, within the Form Subset:

| Field | Type | |
|---|---|---|
| `code` | string, required, `maxLength` 65536, `x-datuplet-multiline: go` | the Go file |
| `params` | object, `additionalProperties: {type: string}` | plain settings, read with `job.Param` |
| `secrets` | object, `additionalProperties: {type: string, x-datuplet-secret: true}` | each value must be `$[name]` |

- **64 KiB of code.** The server-side check counts bytes, as `maxLength` counts characters. Longer code belongs in a
  real component.
- **Secrets only in `secrets`.** The validator already refuses a literal there. For `go-code` it also refuses a
  reference anywhere else in the config: the launcher must know every secret value to keep it out of the logs.
- `io`: inputs `optional`, outputs `required`. Without an output there is no commit, hence no protection against running
  twice.
- **At most one `bucket:` entry** among the inputs and one among the outputs; the validator refuses more (6.2).

## 6. What the user writes

### 6.1 The file

One complete Go file, `package main`, with its imports and `func Run(ctx context.Context, job *etl.Job) error`. Other
functions, types, generics and goroutines are allowed. `func main` is not: the image adds it. `gofmt` and editors work
on a whole file, and line numbers need no translation. Nothing is imported implicitly. The language version is the `go`
line of the image's module, today 1.27.3 as in `go.mod`. Nothing depends on Go 1.28, which exists only as a release
candidate.

### 6.2 The `etl` package

New module `sdk/go/etl`, next to `sdk/go/arrow`, which it builds on. `sdk/go` itself stays free of Arrow.

```go
package etl

type Row map[string]any
type Date struct{ Year int; Month time.Month; Day int }

// Job and Table are safe for concurrent use.
func (j *Job) Param(name string) string            // "" if not set
func (j *Job) Secret(name string) (string, error)  // error if config.secrets has no such key
func (j *Job) Log() *slog.Logger                   // to the gateway's log, without secret values
func (j *Job) Status(message string)               // the run's message on success
func (j *Job) Preview() bool
func (j *Job) Full() bool                          // preview only: every output used so far has its rows
func (j *Job) IdempotencyKey(operation string) string
func (j *Job) HTTP() *HTTP

func GetState[T any](ctx context.Context, j *Job, key string) (value T, found bool, err error)
func SetState[T any](ctx context.Context, j *Job, key string, value T) error

// Read yields the rows of an input. T is a struct or Row.
func Read[T any](ctx context.Context, j *Job, input string) iter.Seq2[T, error]
func Refresh(ctx context.Context, j *Job, input string) (bool, error) // the input is read in full again

// Output returns a typed writer. T is a struct or Row. The wrapper closes it.
func Output[T any](j *Job, output string) (*Table[T], error)
func (t *Table[T]) Emit(ctx context.Context, row T) error

// The Arrow level. A batch is valid until the next iteration. Without columns: all.
func InputSchema(ctx context.Context, j *Job, input string, columns ...string) (*arrow.Schema, error)
func ReadBatches(ctx context.Context, j *Job, input string, columns ...string) iter.Seq2[arrow.RecordBatch, error]
func OutputBatches(j *Job, output string, schema *arrow.Schema) (*BatchTable, error)
func (t *BatchTable) Write(ctx context.Context, batch arrow.RecordBatch) error

func (h *HTTP) GetJSON(ctx context.Context, url string, into any, opts ...RequestOption) error
func (h *HTTP) Do(req *http.Request, opts ...RequestOption) (*http.Response, error)
func Pages[T any](ctx context.Context, j *Job, first string,
	next func(page T, header http.Header) (url string, err error), opts ...RequestOption) iter.Seq2[T, error]
func Bearer(token string) RequestOption
func Header(name, value string) RequestOption
func AllowOrigin(origin string) RequestOption // send Bearer and Header there too
func InPreview() RequestOption                // also send a method other than GET or HEAD in a preview
```

- **No SDK client.** `etl` has no accessor for it, and `sdk/go`, `sdk/go/arrow` and the protocol package are not on the
  import list. What the helpers lack is added to `etl`.
- **Names** are bare: an alias, a table name, or a table of the only `bucket:` entry. A name with a dot is refused with
  the advice to set an alias. A preview renames only the buckets, so the same code finds its scratch tables there; a
  bucket written in the code would not.
- **One reader per input.** `InputSchema` and `Refresh` open the input's reader and keep it; the first `Read` or
  `ReadBatches` takes over the same reader. Neither leaves a second, unread reader behind. A further `Read` of the same
  input opens a new one. If a `new` input was opened and not read to its end, also by leaving the loop early, the run
  fails with a message that names the input. `ReadBatches` picks columns in the component; the gateway still sends all
  ([projection spike](2027-01-02-column-projection-spike.md)).
- **State** is the SDK's: at most 64 KiB, stored with the commit, empty on a full refresh, read but not stored by a
  preview. It requires `write.mode` on every output. `etl.GetState` checks this on first use, so that the run fails
  before the API is called, as `http-json-extractor` does.

**HTTP.** GET and HEAD are retried up to 5 times with growing waits on a network error, 429, 502, 503 and 504;
`Retry-After` is honoured up to 60 s. Other methods are never retried. One attempt takes at most 60 s, and `GetJSON`
reads at most 64 MiB. Error texts leave out query and headers.

- **Keys stay on their origin.** `Bearer` and `Header` values go only to the scheme, host and port of the first URL. If
  `next` returns another origin, `Pages` fails unless `AllowOrigin` names it. A redirect to another origin is followed
  without these headers, one from HTTPS to HTTP is refused.
- **Previews.** `Do` refuses other methods than GET and HEAD in a preview, unless the call has `InPreview()`, which is
  right for an API that is queried by POST.
- `Pages` stops when `next` returns an empty URL, or when `Full()` is true.
- User code may use `net/http` directly and then has none of this.

### 6.3 Columns and types

The schema of an output is fixed before the first row, in this order:

1. **Declared `columns`** of the output entry win. A struct field that is not declared is left out, with one warning. A
   declared column without a struct field fails before the first row. In a `Row`, an undeclared key is left out with a
   warning and a missing key is null.
2. **The struct**: its exported fields in order. The name comes from the `etl` tag, else the `json` tag, else the field
   name; `-` leaves a field out. One struct can thus decode the API's answer and define the table.
3. A `Row` without declared columns is a user error that says to declare them. Nothing is inferred from data.

| Go type in the struct | Written as | Read from |
|---|---|---|
| `int32` | `int` | `int` |
| `int`, `int64` | `long`; `int` only if the column is declared so, and the value fits | `int`, `long` |
| `float64` | `double` | `float`, `double` |
| `bool`, `string` | `boolean`, `string` | the same |
| `time.Time` | `timestamptz`, in UTC, microseconds | `timestamptz`, `timestamp` |
| `etl.Date` | `date` | `date` |
| struct, slice, map, `json.RawMessage` | `string` with JSON text; stored as `variant` if so declared | JSON text in both |
| `*T` | as `T`, nil is null | as `T`, null is nil |

- **The types of an existing table are not looked up** (section 2, point 10). If it has an `int` column where the struct
  says `int64`, the gateway refuses the first chunk; the run fails as a user failure, and the helper adds: declare the
  column, or use `int32`. Nothing is narrowed silently.
- A null read into a field that is not a pointer is an error that names the column. Silent zeros corrupt sums.
- Every created column is nullable, as with the SDK's sinks. A value that does not fit a declared type fails the run,
  naming column and value.
- `decimal` arrives as `string` if Arrow has that cast (**not verified**), and cannot be written. `binary` can be read
  as `[]byte`; writing it is refused in v1.

### 6.4 Memory

- **Reading** holds one chunk per open reader. The gateway ends a chunk at 32 MiB by default, but only after a whole
  batch, so a chunk can be larger by one batch. The client refuses a message above 64 MiB. Then the run fails as a user
  failure that names the input and says: lower `gateway.chunkSize`, or use `sql-transform`.
- **Writing** holds one batch per output: at most 8,192 rows or 16 MiB, whichever comes first. **All outputs together
  hold at most 64 MiB**: above it, the largest batch is sent first. This budget is new; the SDK's sink counts rows only.
- **Large rows.** A row above 16 MiB is sent alone; above 32 MiB `Emit` fails and names the table and the row number.
  `BatchTable.Write` cuts a large batch by rows under the same limits.
- Everything else is the user's. For joins and large aggregates the docs point to `sql-transform`, which can spill.

### 6.5 Examples

Package clause and imports are left out, and `// check err` stands for the usual three lines. The complete files are the
pipelines in section 10, and CI compiles all three.

**(a) A paged API with a cursor**, `raw.orders` with `write: {mode: append}`, `secrets: {token: "$[orders_token]"}`:

```go
type Order struct {
	ID       int64   `json:"id"`
	Customer string  `json:"customer"`
	Amount   float64 `json:"amount"`
}

func Run(ctx context.Context, job *etl.Job) error {
	token, err := job.Secret("token")
	// check err
	after, _, err := etl.GetState[int64](ctx, job, "after") // 0 on the first run
	// check err
	out, err := etl.Output[Order](job, "orders")
	// check err
	const api = "https://api.example.com/orders?sort=id&after=%d"
	next := func(page []Order, _ http.Header) (string, error) {
		if len(page) == 0 {
			return "", nil
		}
		return fmt.Sprintf(api, page[len(page)-1].ID), nil
	}
	for page, err := range etl.Pages(ctx, job, fmt.Sprintf(api, after), next, etl.Bearer(token)) {
		// check err
		for _, order := range page {
			err := out.Emit(ctx, order)
			// check err
			after = order.ID
		}
	}
	return etl.SetState(ctx, job, "after", after)
}
```

The cursor and the rows are committed together: after a failed run the next one asks for the same pages again.

**(b) An incremental transform.** Input `raw.order_changes` with `read: {mode: new}`, output `curated.order_status` with
`write: {mode: upsert, key: [order_id]}`. `Change` has the order's ID, a revision and the status.

```go
const maxOrders = 1_000_000 // about 200 MB; more belongs in sql-transform

latest := map[int64]Change{} // one entry per order changed since the last run
for c, err := range etl.Read[Change](ctx, job, "order_changes") {
	// check err
	old, seen := latest[c.OrderID]
	if !seen && len(latest) == maxOrders {
		return fmt.Errorf("more than %d changed orders: use sql-transform for this load", maxOrders)
	}
	if !seen || c.Revision > old.Revision {
		latest[c.OrderID] = c
	}
}
// then one Emit per entry of latest into etl.Output[Change](job, "order_status")
```

The gateway refuses a key written twice in a run, hence the map; the limit makes its memory bounded, also on a full
refresh, which reads all rows. The size per entry is an estimate that the example's test checks.

**(c) The Arrow level.** `InputSchema` and `ReadBatches` with three column names, `OutputBatches` with that schema, and
one `Write` per batch pass three columns of `raw.events` on without touching a row.

## 7. Contract

**Scope.** What this section promises holds for *cooperative* code that uses the helpers. Code that opens its own
connection to the gateway or writes to the launcher's pipes can get around all of it. It then harms its own run and
declared tables; it gains no access beyond those.

### 7.1 Exit codes and messages

**The compile.** The launcher reads `go build -json` and takes the first rule that applies:

| # | What happened | Exit | Status message |
|---|---|---|---|
| 1 | The launcher was told to stop, or the time limit passed | 20 | `stopped` or `compile timed out` |
| 2 | A tool was killed, the disk is full, a file of the image is missing or unreadable | 20 | which, and the limit |
| 3 | At least one diagnostic has a position in the user's file | 1 | `code:12:5: undefined: foo (and 3 more errors)` |
| 4 | Anything else | 20 | the last line of the output |

A code that fails the check of 9.1 ends with 1 before that.

**The run.** The wrapper reports its result over one inherited pipe. Go's `debug.SetCrashOutput` writes an unhandled
panic to a second one: exit 2 alone does not tell a panic from `os.Exit(2)`. Again the first rule applies:

| # | What the launcher sees | Exit | Status message |
|---|---|---|---|
| 1 | Result: committed | 0 | `job.Status`, else the rows per output |
| 2 | Result: `Run` returned an error, or a helper recorded one | 1; 20 if a gateway call failed and not `sdk.IsUserError` | its text |
| 3 | The launcher was told to stop | 20 | `stopped` |
| 4 | The child was killed by a signal | 20 | `out of memory` if the cgroup counted an OOM kill, else the signal |
| 5 | Crash output with a frame in the user's file | 1 | `panic: …` and that line |
| 6 | Crash output without one | 20 | `panic: …` |
| 7 | No result | 1 | `the code ended the process; return from Run instead` |

- If the kernel kills the whole container (137), nobody is left to write a message.
- The full compiler output and stack trace go to the log. The launcher cuts the message to 1,024 bytes at a character.
- A failing external API is a user failure, as in `http-json-extractor`. A compile error is retried once like every
  failure; that is accepted.

### 7.2 Commit

After `Run` returned nil the wrapper finishes every output, checks for a recorded failure, calls `Commit` **once** and
checks `Success`. **Errors stick**: a failed read or write through a helper is recorded in the job, and the commit does
not happen even if user code ignores it. The wrapper never repeats a failed `Commit`, which the gateway would refuse
(`pkg/datagateway/server_v2_commit.go:31`).

`CompactTable` changes a table outside this commit, and the gateway serves it for every declared output. It is **gated
like the maintenance calls**: only for stages for which the controller sets `table_maintenance`, which is
`iceberg-maintenance`, the only built-in that calls it.

**When a run is cancelled or fails**, the moment decides:

| | Tables | Afterwards |
|---|---|---|
| Before the commit is recorded | unchanged; a new table can exist, empty | a failed pod is retried once, a cancelled run is not |
| After it is recorded, before it is complete | none, some or all are committed | the record stays. The retry, or else the component's next run, carries it out **before any user code**. Only `pipeline state --abandon` drops it |
| After it is complete | committed | a retry ends with exit 0 and no compile |

So "Cancelled" does not mean "nothing was written" ([incremental.md](../../incremental.md)). Only the gateway sees the
cancel annotation. The component learns of it at its next gateway call or by SIGTERM when the pod is deleted; until then
it goes on calling its API.

**At most once applies to tables, not to the outside.** After a failure the pod starts once more, so a POST can be sent
twice. `job.IdempotencyKey(operation)` is a hash of run ID, component name and `operation`:

- It is the same in the retry of a run and differs between operations. The author puts what makes the call unique into
  `operation`, such as `"invoice/" + id`, not a counter, whose order can change.
- It differs between runs, and a preview is a run of its own. So a preview and the real run do send twice, as do two
  runs that process the same rows after a failure. Where that matters, the key must come from the data alone, or the
  code checks `job.Preview()`.

### 7.3 Zero rows, refresh, preview

- **Zero rows**: a writer is opened at the first batch. For an output that was obtained and got no row, the wrapper
  opens one **explicitly with the schema** after `Run` returned nil, and closes it, since the SDK's `Sink` would skip
  it. `replace` then empties the table, the other modes change nothing, and a missing table is created. An output that
  the code never obtained is left as it is, with a warning in the log.
- **Full refresh**: `new` inputs yield all rows, `GetState` finds nothing, `append` outputs are replaced. `upsert`
  outputs keep rows whose keys do not come back. Code needs no branch; `Refresh` exists for the cases that do.
- **Preview**: a real run with outputs in scratch tables. `Emit` beyond the row limit returns nil and drops the row.
  `Read` does not stop early, because an aggregate needs its whole input; `Pages` does. **External calls really
  happen**, except what 6.2 refuses. The docs say so next to the preview command.

## 8. Security

### 8.1 Who may enable it, and what must be in place

**The component is off by default** (`components.goCode.enabled: false`). Whoever may save a pipeline (`data_admin`, the
editor role) gets native code execution in a run pod with the network access of that pod. It is for deployments whose
editors are trusted with both. An installation whose editors do not trust each other should not enable it.

- **P1: gateway hardening.** Tracked separately, and to be merged and rolled out before this component can be enabled.
  This spec depends on its outcome: the sidecar's endpoints are reachable only from its own pod, and the component
  environment carries no credentials. Rolled out means that no run pod from before the change is left.
- **P2: the cluster's network.** Before enabling, the operator makes sure that the cluster's own policy lets run pods
  reach only what they need, and that it is enforced. Needed are DNS, Lakekeeper, pipeline-api, the object store, and
  the external APIs and databases that pipelines may use. Instance metadata, the Kubernetes API, node and management
  networks and internal services not meant for editors should be blocked. Such a policy holds for the whole pod, so it
  must keep the gateway's own destinations open. Workload identity on GKE needs a check of its own.
- **P3: resources.** `gatewayResources` is set (4.4). The chart enforces this one.
- `docs/install.md` has this list next to the switch, and the chart's notes print it when the component is on.

### 8.2 What the code can reach

| | With the other built-ins | With `go-code` |
|---|---|---|
| Storage credentials, run token, service account token | none in the component container | the same |
| Secrets | the values of the component's own config | the same; the code can send them anywhere |
| Tables | those declared, through the gateway | the same |
| Network | HTTP requests from the config | **any protocol**, within P2 |
| Processes | none | any binary in the image, including the toolchain |

**The boundary is the pod**: its own namespaces, no capabilities, no privilege escalation, the default seccomp profile,
the limits of 4.4, no service account token, and a gateway that enforces declared tables. Project namespaces have no
ResourceQuota, so the number of pods is not bounded.

### 8.3 What is not a boundary

**The import check** keeps code within what the image supports and catches mistakes early. A determined author gets
around it. No text may call it a sandbox.

| Checked | Rule | Why |
|---|---|---|
| Imports outside the standard library | allowlist | the compile would fail with a worse message, or bypass `etl` |
| `C` | refused | cgo is off |
| `unsafe`, `syscall`, `plugin`, `os/exec` | refused | no ETL use; also removes `//go:linkname` |
| `embed`, `//go:embed`, `//go:build` and other `//go:` directives | refused | no files; a constraint could drop the file from the build |
| Package not `main`, no `Run` or a wrong signature, a `main` function | refused | a clear message instead of a linker error |

**Redaction** guards against accidents. Every value of `config.secrets` is replaced by `***` in three places: in the
wrapper before `job.Log()` sends a message or field, as this goes to the gateway's log and never passes the launcher; in
the status message and error texts; and in the launcher for everything printed. Values shorter than 6 bytes are left
alone, with a warning, as replacing them would garble the log. An encoded or split value is not found.

## 9. Validation and feedback

### 9.1 The check at save

New package `pkg/gocode`, used by the validator and the launcher: `Check(code string) []Problem`, with line and column.
It uses `go/parser` and `go/ast` from the standard library, no toolchain, and applies the table of 8.3 and the size
limit. It stops at ten problems. The list of allowed imports is a Go variable there; a test compares it with what the
image vendors.

It is called from `ValidateTyped` by component name, as for maintenance, together with the rules on secret references,
bucket entries (5) and minimum resources (4.4). This covers the validate endpoint, `PUT`, previews, the operator's
admission and the CLI. Findings have the path `stages[i].components[j].config.code` and a message such as `code:12:5:
import "github.com/x/y" is not available; allowed: …`.

**`$[` in code** is refused by the validation of secrets, which runs on every string. For this field the message names
the line and the way out: write `"$" + "["` or `\x24[`. Exempting the field is no alternative, since the gateway applies
the same rule at boot.

### 9.2 Type errors and the UI

Type errors appear when the code is compiled, in a run or a preview, before any user code runs, so nothing external has
happened yet. `datuplet preview --until-stage` is the normal loop; its log tail has the last 200 lines. Without a
cluster, the image checks and compiles a file: `docker run --rm -i <image> check < code.go`. Type checking in
pipeline-api needs export data from exactly the image's Go version, and is left for later.

The form shows `code` as a plain text area, as for SQL (`ui/product/lib/schema-form.js:778-808`). For fields with a
language, the Tab key inserts a tab and line numbers are shown, without which `code:12:5` is of little use. There is no
highlighting and no editor library.

## 10. Delivery

- **Image.** `components/go-code/Dockerfile`: a builder that vendors, builds the launcher and warms the cache, and a
  final image with CA certificates, toolchain, module and cache, user 1000. Size is **unknown until the spike**; an
  unpacked Go 1.27.5 alone takes 283 MB, some of which can be left out. The release workflow already builds each
  architecture natively, which the cache needs.
- **Allowed libraries**, proposed (question 2): the standard library except section 8.3; `sdk/go/etl`; `arrow-go`
  (`arrow`, `array`, `memory`, `compute`); `google/uuid`; `shopspring/decimal`; `golang.org/x/sync/errgroup`,
  `golang.org/x/time/rate`, `golang.org/x/text`, `golang.org/x/oauth2`; `gopkg.in/yaml.v3`; `jackc/pgx/v5`, since a
  Postgres source is the likeliest extractor after HTTP. Adding one is easy, removing one breaks pipelines.
- **Pins.** `components/go-code/runtime/go.mod` fixes libraries and language. The Dockerfile names a full patch version
  of Go. `scripts/verify-versions.sh` gets a check: the Dockerfile's Go version is not older than the `go` line, and
  `arrow-go` equals the version of the root module. [dependency-upgrades.md](../../dependency-upgrades.md) gets a
  section: a Go or library update changes what compiles for users, so it goes into the changelog. A fix for a vulnerable
  library reaches users only with a new image.
- **Chart.** `templates/components/go-code.yaml` like `sql-transform.yaml`. It renders only if `components.builtins`
  **and** `components.goCode.enabled` are true: the first keeps its meaning for installations that register definitions
  themselves, the second is the switch of 8.1. `templates/validate.yaml` enforces P3. `config` is free-form in the CRDs,
  so **no CRD changes**.
- **Docs and skills.** `docs/install.md` (8.1), `docs/components.md`, `docs/pipeline-patterns.md`,
  `docs/known-limitations.md` (doubled external calls, cancel), the operator skill's catalog and the component-author
  skill's "before you build". The rule for an agent: `http-json-extractor` for an HTTP API that returns JSON and fits
  its schema; `sql-transform` for joins, aggregates and reshaping; otherwise `go-code`, if `datuplet components` lists
  it: signed or multi-step APIs, other formats, a database source. A component of its own only for other libraries, more
  than one file, or reuse across pipelines.
- **Examples.** `go-api-cursor.yaml`, `go-incremental-upsert.yaml` and `go-arrow-columns.yaml`: the complete versions of
  6.5 (a), (b) and (c). A test takes the code out of each, runs `gocode.Check` and compiles it against the runtime
  module.
- **Out of scope.** Other modules or versions; code from a repository; several files; other languages; shared snippets;
  a debugger; cached binaries; type checking at save; components without outputs.

## 11. Verification

| Part | How |
|---|---|
| `etl` tables | unit tests against a fake gateway (`sdk.NewWithDialer`): each type both ways, nulls, declared columns, an existing `int` column, zero rows in each mode, ignored errors, row limit, `InputSchema` then `ReadBatches` on a `new` input, names in a preview |
| HTTP, redaction | no secret from a `job.Log` field, the status, an error text or stdout in any log; a test server: retries, limits, next page and redirect on another origin, POST in a preview, idempotency key across a retry |
| `pkg/gocode` | table tests per rule with line numbers; a fuzz test that the parser never panics or hangs |
| Launcher | the built image with a mock gateway: each row of both tables in 7.1, output above the limit without a hang, a status line printed by user code, signals with a grandchild, already committed without a compile |
| Build | changed source compiled with the network off, as UID 1000, under the default limits; in the release build on **both** architectures |
| Resources | an override of CPU only keeps memory and disk limits; below the minimum is refused; the chart refuses to enable without gateway limits; default renders have no `go-code`; compaction is refused for it and still served to `iceberg-maintenance` |
| Memory | a table far larger than the limit; 500 columns with 20 KB cells; ten outputs written concurrently; peak recorded and below the limit |
| Existing tables | append and upsert into tables made by `sql-transform` and by `data-generator`, whose columns are **not nullable**; appends from nullable fields to them are **not verified** |
| Cancel | cancelled before and after the commit is recorded: tables and the next run as in 7.2 |

**End to end.** The suite sets `components.builtins: false` and registers components itself, by default with a
permissive schema and the mutable `latest` image. `go-code` needs, as `data-generator` has, a **stable version with the
real schema and the real resources** from the chart's files, or the defaults would never be tested. This touches the
Makefile (`build-components-e2e`), the image list of `.github/workflows/e2e.yml`, and `components_bootstrap.go`.
Scenarios: pages from the HTTP fixture with a cursor, run twice, then `new` and `upsert`, values checked; a compile
error that ends as `FailedUser` with the line in the message; one full refresh.

## 12. Questions for the maintainer

| # | Question | Recommendation |
|---|---|---|
| 1 | Name | `go-code`. `go-transform` hides that it extracts |
| 2 | Allowed libraries | the list in section 10, including pgx; no other database driver until someone needs it |
| 3 | Thresholds of the spike | confirm the table in section 3 |
| 4 | Gateway limits: only required for `go-code`, or a default for everyone | required only, for now: a wrong default would end runs that work today. Set a default after measuring real runs |
| 5 | Gate `CompactTable`, which would break a registered third-party component that calls it | gate it, with a changelog entry: maintenance has its own component |

## 13. Tasks and order

Overall tier: **High**, because the release parts touch CODEOWNERS paths ([REVIEW.md](../../../REVIEW.md)). P1 is its
own work and not in this list; tasks 2 to 10 can be built before it, but the component is not enabled anywhere until P1
is rolled out. Nothing after task 1 starts before the spike's bands allow it.

| # | Task | Tier | Reviewer looks at |
|---|---|---|---|
| 1 | **Spike** and report; code not merged | Low (report only) | default limits, both architectures, changed source; is anything claimed that was not measured |
| 2 | Partial overrides keep default limits; `gatewayResources`; `CompactTable` only for maintenance stages. Own PR | Medium | other components' resources; the frozen spec; `iceberg-maintenance` still works |
| 3 | `sdk/go/etl`: types, read, write, state, commit wrapper | Medium | no commit after any recorded error; budgets; reader reuse; nulls and ranges |
| 4 | `etl` HTTP helper, idempotency key | Medium | what is retried; keys across origins, in errors and logs |
| 5 | `pkg/gocode` and the `go-code` rules in the validator | Medium | wrong refusals; cost on hostile input; same result in API and operator |
| 6 | Launcher, runtime module, Dockerfile, schema | Medium | the tables of 7.1; process group; draining; one build environment; offline build |
| 7 | Chart definition and switch, Makefile, release and PR workflows, `verify-versions.sh` | High | off by default; both switches; both architectures; schema sync |
| 8 | UI: Tab key and line numbers | Medium | `sql-transform`'s field still works; value unchanged by editing |
| 9 | e2e: image loading, registration with real schema and resources, scenarios | High (workflow) | no skipped scenario; the defaults are the chart's |
| 10 | Examples, docs, skills | Medium (skills) | do all three compile; P1 to P3 next to the switch; no sandbox claim |

Tasks 3 to 10 are one feature branch and one draft PR, with a Codex review after each task. Size: about L. The largest
parts are tasks 3 and 6.
