# Spike report: column projection in the gateway's read path (B1)

Date: 2027-01-02. Repository at `3a6457d`, iceberg-go v0.7.0, arrow-go v18.8.0, RustFS 1.1.0, Lakekeeper
v0.15.3. Task 10 of [the follow-ups plan](../plans/2027-01-02-incremental-followups.md), section 7 of
[its spec](2027-01-02-incremental-followups-design.md). The prototype is not merged.

## 1. Result

**Stop**, for the design in spec 7.3.

| Threshold, 3 of 50 columns | Measured | |
|---|---|---|
| at most 20% of raw's bytes | **6.8%** (34.2 of 503.3 MB) | met |
| no slower than raw | **2.9 × raw** (1.16 s against 0.40 s) | **missed** |

The plan repeats a run on a real bucket only up to 1.5 × raw. 2.9 × is past that, so its table says stop.

- **iceberg-go fetches only the needed column chunks.** That assumption is now settled, with byte ranges
  (section 4).
- **The time goes into writing, not reading.** About 70% of the gateway's CPU is the ZSTD Parquet it
  encodes for the component in the same pod.
- **The stop depends on the fixture's network.** The store is on the same host, so raw copies 1.25 GB/s. With
  a simulated 1 Gbit/s link, the same 3 columns took 0.36 × raw. That is a simulation, not a real bucket, and
  does not change the verdict.
- **A cheaper encoding was tried afterwards, outside the plan:** 1.2 × raw with 3 columns. Still slower than
  raw, but in the range where the plan asks for a real bucket (section 5).

## 2. What was built

About 20 lines in `pkg/datagateway/goplane`, switched by an environment variable:

- `reader.init` scans with `table.WithSelectedFields`, and `r.schema` is the Arrow form of
  `scan.Projection()`.
- `rawEligible` answers no when the list is set.

Everything behind it is the production path: `ServerV2`, chunks of 32 MiB Arrow, `encodeParquet`, HTTP. No
document, CRD or proto change, and no support for windows or equality deletes.

## 3. Setup

| | |
|---|---|
| Machine | VM, 4 vCPU Xeon 2.1 GHz, 15 GiB RAM, Linux 6.18, Go 1.27.5. About 0.2 CPUs at most were busy before any read. |
| Table | 2,500,000 rows, 50 columns, **501 MB** in 3 files (196, 196 and 109 MB), written by the gateway's writer with its defaults: ZSTD, row groups of 229,376 rows |
| Column types | 18 int64, 10 float64, 4 timestamptz, 3 boolean, 2 date, 13 string (7 with 20 values, 4 random codes, 2 texts of 8 words) |
| Gateway | its own process for each read, real run token, vended credentials, no memory or CPU limit |
| Component | a Go client that does what `sql-transform` does: opens the reader and writes each chunk to a local file |
| Runs | one discarded warm-up, then 7 per case, one process per read, order rotated and reversed each round |

The table is **half the 1 GiB of the plan**, because disk was limited.

**Checks before any timing.** Names and types of the columns in every staged file, row counts, and the values
of every 97th row against the generator. Columns and row counts were checked in the timed runs too.

| Case | Columns | Share of the file |
|---|---|---|
| **3** (the verdict) | `event_id`, `customer_id`, `amount`, as in the spec's example | 6.4% |
| 3 light | a sequence, a small integer, a category | 1.9% |
| 3 heavy | a sequence, a random code, a text | 11.8% |
| 10, 25 | every 5th, every 2nd column | 19%, 49% |
| 50 decoded | all, through the decoded path | 100% |

**Three ways to the store**

- **Direct**: no proxy. All times in section 1 are from here.
- **Counting proxy**: an HTTP proxy in front of the store records each request and the bytes it sent.
- **Simulated network**: the same proxy with 15 ms before each answer and 1 Gbit/s over all connections.

## 4. Numbers

Median (minimum–maximum) of 7 runs. Wall time is from `OpenReader` until the component has closed its last
file. CPU and peak memory are the gateway's. The ratio is the median of the ratios within each round.

**Direct**

| Case | Wall, s | × raw | CPU, s | Peak RSS, MiB | Component's disk, MB |
|---|---|---|---|---|---|
| raw | 0.40 (0.39–0.46) | 1 | 0.30 | 171 | 501 |
| **3** | **1.16 (1.11–1.35)** | **2.8 (2.6–3.4)** | 1.38 | 384 | 24 |
| 3 light | 0.74 (0.70–0.77) | 1.9 | 0.93 | 371 | 7 |
| 3 heavy | 2.39 (2.24–2.46) | 6.0 | 3.13 | 488 | 56 |
| 10 | 4.23 (4.13–4.33) | 10.6 | 5.23 | 707 | 87 |
| 25 | 12.2 (12.0–12.3) | 31 | 15.2 | 1,346 | 269 |
| 50 decoded | 22.7 (22.3–23.1) | 57 | 28.1 | 2,436 | 552 |

The ratio of the medians at 3 columns is 2.9, the median of the ratios 2.8. The fastest projected read (1.11 s)
is 2.4 × the slowest raw read, so noise does not explain the result. With `GOMAXPROCS=1` for the gateway it was
3.2 (2.9–3.4).

**Requests and bytes from the store** (counting proxy)

| Case | GETs | MB | % of raw | Wall, s |
|---|---|---|---|---|
| raw | 14 | 503.3 | 100 | 0.50 |
| **3** | 50 | **34.2** | **6.8** | 1.15 |
| 3 light | 50 | 11.8 | 2.3 | 0.75 |
| 3 heavy | 50 | 61.0 | 12.1 | 2.32 |
| 10 | 141 | 99.5 | 19.8 | 4.13 |
| 25 | 336 | 248.9 | 49.5 | 12.2 |
| 50 decoded | 661 | 503.2 | 100 | 23.0 |

The byte counts varied by less than 0.5% between runs. For 3 columns they are:

- **32.2 MB in range requests**: two per file for the footer, and exactly one per column chunk.
- **2.0 MB wasted.** iceberg-go's `Open` starts a GET of the whole object, which a Parquet reader never uses and
  drops. The proxy's send buffer was limited to 256 KiB; with a real store the waste depends on the connection.
  Raw pays the same once per file, for its footer check.

**Simulated network**, 15 ms and 1 Gbit/s

| Case | Wall, s | × raw |
|---|---|---|
| raw | 4.29 (4.26–4.29) | 1 |
| 3 | 1.54 (1.43–1.62) | 0.36 |
| 3 light | 1.11 | 0.26 |
| 3 heavy | 2.83 | 0.66 |
| 10 | 4.82 | 1.12 |
| 25 | 13.4 | 3.1 |

Estimated from both tables, 3 columns break even with raw at about 400 MB/s (3 Gbit/s) between gateway and
store. Below that they win, above it they lose. Ten columns do not win even at 1 Gbit/s.

## 5. Where the time goes, and a cheaper encoding

CPU profile of one read of 3 columns (1.4 s of samples, so the shares are rough):

| Part | Share |
|---|---|
| `encodeParquet`, the file for the component | 69% |
| of it, ZSTD compression | 44% |
| Reading and decoding the store's file | 20% |

The gateway compresses data that only crosses the pod's loopback. A second run changed only that encoding, on
the same machine and data shape.

| Encoding, direct, 7 runs | 3 columns | 3 light | 3 heavy | 10 | Component's disk, 3 columns |
|---|---|---|---|---|---|
| ZSTD, as today | 3.0 × raw | 1.9 | 6.2 | 11.1 | 24 MB |
| Snappy | 2.2 | 1.7 | 4.7 | 8.3 | 40 MB |
| **uncompressed, no dictionary** | **1.2 (1.1–1.2)** | 1.3 | 2.5 | 3.4 | 60 MB |

On the simulated network, uncompressed took 0.20 × raw with 3 columns and 0.45 × with 10 (4 or 5 runs, because
a time limit ended that part early).

**This is not a go.** It is still slower than raw on this fixture, and above 1.5 × when the 3 columns are wide. It
was also chosen after seeing the first result. It does show that the cost is mostly our own encoding, which every
decoded read pays today: tables with deletes, windows that cut a file, and old schemas.

## 6. What an implementation would need

Only if the maintainer reopens B1.

| Part | Work |
|---|---|
| Encoding | Cheaper Parquet for decoded chunks in `pkg/datagateway/read_serialize.go`. Without it the time threshold is out of reach here. Costs disk in the component's pod: 50 columns would be larger there than raw. |
| Gateway read path | `read.columns` in `ReaderSpec`, for the ordinary reader and for `openPinned`. Scan the listed columns plus those below, and drop the extra ones last. |
| Raw or decoded | One schema per input, so every file is decoded when a list is set. A list of all columns must stay raw: decoding all 50 was 57 × slower. The same holds for most wide lists, which a user cannot see. |
| Window reads | `rowWindow.index` is a position in the table schema, and `apply` uses it on the batch. It must be the position in the scan schema, and the window column must be scanned. |
| `new` reads | The pinned reader plans through `NewIncrementalAppendScan` but reads through `r.scan`, so the projection carries over. By reading only; not run. |
| Equality deletes | `DeletedKeys.keyColumns` returns positions in the table schema, and `RowFilter.Apply` uses them on the batch. A wrong position means deleted rows come back. The gateway takes these deletes away from iceberg-go, so iceberg-go does not add their key columns to the scan. |
| Position deletes, deletion vectors | iceberg-go applies them by row position, independent of the columns. By reading only. |
| Schema evolution | iceberg-go selects by field id, so renamed and added columns should work. Needs tests, and the unknown-name error must list the current schema. |
| Document | `iospec.Read` and its validation, a real deep copy of the slice (`Read.DeepCopyInto` is a plain assignment), the CRD by hand, and rejection tests in the three strict parsers |
| Builder | One text field under "Advanced", and help that says when it makes a read slower |
| SDK, `sql-transform` | No change for the data. `SELECT *` and the empty-input view then see only the listed columns. |

**An alternative that was not tried:** fetch the needed column chunks and write a new footer around them,
without decoding. It would avoid nearly all CPU, but works only for files that can be raw today, and we would own
code that writes Parquet metadata.

## 7. Risks

- **A setting that can make a read slower.** From 10 columns on, it lost in every run with today's encoding, also
  on the simulated network.
- **Memory.** Peak RSS went from 171 to 384 MiB with 3 columns, and to 1.3 GiB with 25, without a memory limit.
- **Wrong rows.** The position-based code for deletes and windows fails silently if it is missed.
- **More requests.** 50 instead of 14, which grows with files × row groups × columns. Small row groups make it
  worse.

## 8. Recommendation

1. **Do not build B1 as specified.** Record the numbers in `docs/known-limitations.md`, as the plan asks.
2. **Decide separately** whether to make decoded chunks cheaper to encode. It helps reads that exist today and
   needs no new setting.
3. **If that is done, repeat this spike on a real bucket**, with the thresholds unchanged. The result here says
   that the outcome then depends on the real network.

Proposed text for known-limitations:

> **Inputs are read with all their columns.** Selecting columns in the gateway was measured and not built: 3 of 50
> columns transferred 7% of the bytes but took 2.9 times as long as passing the files through, with the object store on
> the same host (`docs/superpowers/specs/2027-01-02-column-projection-spike.md`).

## 9. Not measured

- **A real bucket**, on S3 or GCS. The 1 Gbit/s figures are a simulation with one rate and one delay.
- The planned 1 GiB. A single trial run with 62 MB in one file gave 3.3 × raw with 3 columns, so the ratio did not
  come from the size alone.
- A pod with CPU and memory limits, and the gateway and component competing for them.
- Tables with deletes, `window` and `new` reads, evolved schemas, partitions, v3 or nested columns. The prototype
  would be wrong for equality deletes and windows.
- Files written by other engines, and other row-group sizes.
- DuckDB's own query time on the staged files, for any encoding.
- `sql-transform` itself: the client only copies its staging loop.
- Arrow IPC readers, which are always decoded, and so should only gain from fewer columns.
- Several readers at the same time.

## 10. How to repeat

The gateway part of the prototype, without error handling:

```go
// pkg/datagateway/goplane/reader.go, init, after r.scan is set
cols := strings.Split(os.Getenv("DATUPLET_SPIKE_COLUMNS"), ",")
r.scan = tbl.Scan(table.WithMaxConcurrency(1), table.WithSelectedFields(cols...))
sc, err := r.scan.Projection()
r.schema, err = table.SchemaToArrowSchema(sc, nil, false, false)
// eligibility.go, rawEligible: return false, nil when the list is set

// pkg/datagateway/read_serialize.go, encodeParquet, "uncompressed, no dictionary"
parquet.WithCompression(compress.Codecs.Uncompressed), parquet.WithDictionaryDefault(false), parquet.WithStats(false)
```

The benchmark is an integration test on the existing fixture. The warehouse's endpoint is a reverse proxy in front
of the store that keeps the signed `Host` header; for direct runs the gateway replaces the endpoint. Each read starts
the test binary again as the gateway and takes CPU and `VmHWM` from `/proc`.

```bash
git am prototype.patch
SPIKE=1 SPIKE_ROWS=2500000 SPIKE_ROUNDS=7 SPIKE_MODES=direct,proxy,net,direct-1cpu \
  go test -count=1 -tags=integration -run TestIntegrationSpikeProjection -v -timeout 100m ./pkg/datagateway/goplane/
# section 5: the same with SPIKE_ENCODINGS=1 SPIKE_MODES=direct,net
```

The prototype is kept next to this report as `2027-01-02-column-projection-spike.patch` (not applied, not
maintained). The logs of both runs were not kept.

The Docker daemon, containers and test data of this spike were its own, and are removed.
