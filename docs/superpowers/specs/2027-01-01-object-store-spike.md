# Spike report: replacing `pgsty/silo` as the development and test object store

Date: 2027-01-01. Lakekeeper v0.15.3, repository at `7f4b12c`.
Decides nothing: the choice stays with the maintainer. Nothing was committed.

## 1. Result

**RustFS 1.1.0 can replace silo, after one fix in Datuplet.** STS
`AssumeRole` with an inline session policy works, and the credentials
Lakekeeper vends are really limited to one table.

- **One real incompatibility.** When an object does not exist, RustFS answers
  table-scoped credentials with **403**; silo answers **404**. Datuplet
  recognises "data file is gone" only from a 404, so a commit whose file was
  lost is retried instead of blocked. Seven `goplane` integration tests fail
  for this reason and no other.
- **This may also affect real AWS S3.** AWS documents 403 for callers without
  `s3:ListBucket`. Lakekeeper grants it only under an `s3:prefix` condition.
  Whether AWS counts that as having the permission was not tested.
- **The pinned silo image is behind on security fixes**, whatever is decided
  (section 5).

Recommended order: bump silo now, fix the missing-file check, then move the
fixtures and the chart to RustFS.

## 2. What Datuplet needs

| Operation | Needed by | Reference |
|---|---|---|
| STS `AssumeRole`, inline `Policy`, no `RoleArn` | Lakekeeper credential vending | `cmd/pipeline-api/admin_lakekeeper.go:127-139`, `pkg/pipelineapi/lakekeeper/manager.go:300-306` (`sts-enabled`, `s3-compat`) |
| Session policy enforced, including `s3:prefix` on `ListBucket` | Table isolation | policy below |
| SigV4 with a session token | Gateway, DuckDB | `pkg/datagateway/goplane/storage.go:185-202`, `components/queryengine/attach.go:152` |
| Path-style addressing | All clients on a non-AWS endpoint | `goplane/storage.go:193-202`, `scripts/register.sh:44` |
| Custom region `local-01` | Warehouse and bucket creation | `admin_lakekeeper.go:229`, `register.sh:43`, `goplane/fixture_test.go` |
| `PutObject`, multipart create / upload / complete / abort | Streamed Parquet upload | `goplane/storage.go:60-140` |
| `If-None-Match: *` on `PutObject` and `CompleteMultipartUpload` | Copy-on-write survivor files | `goplane/storage.go:30-32, 80-91`; `goplane/upsert_cow.go:51` |
| `GetObject` with ranges, `HeadObject` | iceberg-go and DuckDB httpfs reads | `goplane/reader.go`, `components/queryengine/attach.go:81-96` |
| `ListObjectsV2`, `DeleteObject` under a table prefix | Maintenance | `pkg/icebergjob/orphans.go`, `expire.go:372` |
| A recognisable "not found" answer | Blocking a commit whose file is gone; snapshot expiry | `pkg/icebergjob/applicable.go:91-127`, `orphans.go:237` |
| `CreateBucket`, `mc mb`, `mc rb --force` | Fixtures, chart bucket job, e2e | `tests/e2e/framework/warehouse_probe.go:53-66`, `components/queryengine/integration_test.go` |

Datuplet itself never calls STS. Lakekeeper does. This request was recorded
between Lakekeeper v0.15.3 and the store (`DurationSeconds=3600`, empty
`RoleArn`):

```json
{"Version":"2012-10-17","Statement":[
 {"Sid":"TableAccess","Effect":"Allow",
  "Action":["s3:GetObject","s3:GetObjectVersion","s3:PutObject","s3:DeleteObject",
            "s3:AbortMultipartUpload","s3:ListMultipartUploadParts"],
  "Resource":"arn:aws:s3:::zz-scope/<table-uuid>/*"},
 {"Sid":"ListBucketForFolder","Effect":"Allow","Action":"s3:ListBucket",
  "Resource":"arn:aws:s3:::zz-scope",
  "Condition":{"StringLike":{"s3:prefix":"<table-uuid>/*"}}},
 {"Sid":"GetBucketLocation","Effect":"Allow","Action":"s3:GetBucketLocation",
  "Resource":"arn:aws:s3:::zz-scope"}]}
```

This answers the open point in `2026-11-10-iceberg-maintenance-creds-check.md`:
`ListBucket` does carry an `s3:prefix` condition.

## 3. RustFS

### 3.1 Measured

Image `rustfs/rustfs:1.1.0@sha256:2b7ab5b9…2620`, compared with the pinned
silo image on the same host.

**Repository integration tests.** Counts are test result lines, subtests
included.

| Package | silo | RustFS 1.1.0 |
|---|---|---|
| `pkg/datagateway/goplane` | 670 pass, 0 fail, 5 skip | 650 pass, 20 fail, 5 skip (8 top-level) |
| `pkg/icebergjob` | 171 pass | 171 pass |
| `pkg/pipelineapi/preview`, the two `RealLakekeeper` tests | 2 pass | 2 pass |
| `components/queryengine` (DuckDB reads) | 280 pass | 280 pass |
| `components/queryengine/cmd/datuplet-query` | 29 pass | 29 pass |

The other `preview` tests need `TEST_DATABASE_URL` and were skipped.

The fixtures needed these changes for RustFS:

- `RUSTFS_ACCESS_KEY` / `RUSTFS_SECRET_KEY` instead of `MINIO_ROOT_*`, and
  `RUSTFS_ADDRESS` instead of the `server /data --address` arguments.
- `RUSTFS_REGION=local-01`. The first run failed without it: RustFS rejects a
  `CreateBucket` whose location is not its own region ("The specified location
  constraint does not match this server's region"); silo accepts any.
- `RUSTFS_CONSOLE_ADDRESS`, because port 9001 is opened by default.

`/minio/health/live` works unchanged, and so did the `mc` from the silo image
(alias, `mb`, `ls`, `cat`, `admin info`).

**The eight top-level `goplane` failures**

| Tests | Cause |
|---|---|
| `BlockedIntents`, `Abandon`, `RecoveryMissingFile`, `CopyOnWrite`, `UpsertMissingDeletes`, `UpsertRecovery`, `UpsertMaintenance` (all `TestIntegration…`) | 403 instead of 404 for a missing object |
| `TestCompactReleasesPartitionKeys/heap` | Not the store. It measures heap size, and passed in a run where no store was up. Six repeats on each build stayed between 11 and 16 MiB; the failure was a single 25 MiB reading. |

The cause was isolated with a small client:

| Session policy | RustFS GET / HEAD | silo | SeaweedFS 4.60 |
|---|---|---|---|
| no `ListBucket` | 403 / 403 | 404 / 404 | 404 / 404 |
| `ListBucket` with `s3:prefix` (Lakekeeper's form) | **403 / 403** | 404 / 404 | 404 / 404 |
| `ListBucket` without condition | 404 / 404 | 404 / 404 | 404 / 404 |

As a counter-check, a throwaway patch that counted 403 as "missing" made all
seven tests pass on RustFS. That patch is not the fix: it would report a real
permission error as a lost file.

Effect in production: the intent stays unblocked, so each attempt fails again
and the operator never gets the `--abandon` instruction. Snapshot expiry
reports `EXPIRED_PARTIAL` for files that are already gone.

**Are vended credentials scoped?** Yes, on both stores. Credentials that
Lakekeeper issued for table A:

| Target | put | stat | list | delete |
|---|---|---|---|---|
| Table A | ok | ok | ok | ok |
| Table B, same warehouse | denied | denied | denied | denied |
| Bucket root | denied | denied | denied | denied |

With hand-written policies, RustFS and silo also both denied: copying from
another prefix, multipart and bulk delete outside the prefix, a sibling prefix
(`wh/ab` against `wh/a`), writing with a read-only policy, use without the
session token, and using scoped credentials to obtain wider ones.

**Other operations**, same result on both stores:

| Check | Result |
|---|---|
| `If-None-Match: *`, second writer, single PUT and multipart | `PreconditionFailed` |
| 8 concurrent conditional writers, 20 rounds, both upload kinds | exactly one winner every round |
| Range read across a part boundary; multipart abort | correct |
| Keys with spaces, `=`, `+`, `%2F`, non-ASCII | ok |

RustFS still served its data after one `kill -9` and restart. That is a smoke
test, not a durability test.

**Footprint**

| | RustFS 1.1.0 | silo (pinned) |
|---|---|---|
| Memory shortly after start, no data | 38 MiB | 81 MiB |
| Image, compressed / on disk (as Docker reports) | 286 MB / 1.1 GB | 58 MB / 230 MB |
| Runs as | uid 10001 | not checked |
| Client in the image | `rc`, no `mc` | `mc` |

### 3.2 Read, not measured

Compatibility matrix, relevant rows:

| Need | Row |
|---|---|
| Multipart | "Multipart upload create/upload/complete/abort … \| Supported" |
| Range reads | "Range and conditional reads \| Supported" |
| Conditional create | "**Selected** versioning, object-lock, checksum, CORS, raw request, and conditional write behavior \| Supported" |
| Listing | "ListObjects/ListObjectsV2 prefix, delimiter, marker, max-keys \| Supported" |
| STS, session policies | **no row**. The matrix does not cover STS. |

The matrix also says that keys with `//`, `.` or `..` segments are refused
with 400, as in MinIO. It does not mention the 403 behaviour above.

- **Licence:** Apache 2.0 (silo: AGPL-3.0).
- **Maturity:** past 1.0. Images: 1.0.1 on 2026-10-03, then 1.0.2 to 1.0.7,
  then 1.1.0 on 2026-12-18. A new release every one to three weeks.
- **Security:** the advisory list has six pages of ten. The 30 read include
  many High ones in authorization. Closest to our use is GHSA-5w3q-7xwp-p66h
  (High, 8.1): a bucket policy could override an explicit deny in a session
  policy, up to 1.0.7, fixed in 1.1.0. **Do not use anything older than 1.1.0.**
- **Data integrity, both closed:**
  - #8236: new buckets skipped a disk sync by default, and a power loss could
    lose objects. Fix merged 2026-09-30.
  - #9820: an intact shard from another object was accepted in a distributed
    erasure-coded cluster. The fix's release was not confirmed.
- **STS bugs, both closed:** #9279 (root `AssumeRole` returned 500 in 1.0.5)
  and #10245 (KMS ARNs rejected).
- **Known 1.1.0 limit:** a 1,000-key bulk delete timed out on one cluster,
  cause still under investigation.
- **Helm chart:** official, 1.1.0, with a standalone mode. Rendered here, not
  installed. It differs from the MinIO chart we use:
  - distributed mode is the default;
  - it has no job that creates buckets;
  - it refuses to render without explicit credentials, where ours generates them;
  - the Service is `<name>-svc`, and the Secret is `<name>-secret` with keys
    `RUSTFS_ACCESS_KEY` / `RUSTFS_SECRET_KEY`;
  - defaults: storage class `local-path`, 256 Mi volumes, region `us-east-1`.
- **Migration:** the README says default builds read unencrypted MinIO data
  one way. Not tried.

## 4. Other candidates

| | STS with session policy | Conditional create | Maintenance and licence | Fit |
|---|---|---|---|---|
| **SeaweedFS 4.60** | Yes. Measured with the small client, including scoping. Needs an IAM file with a signing key. | Yes, measured, including the race | Very frequent releases; Apache 2.0 | **Fallback.** Returns 404 as silo does. 328 MiB idle. Repository tests not run; not tested with Lakekeeper, whose empty `RoleArn` the client did not reproduce. |
| **Ceph RGW** | Documented; needs a role, `rgw_sts_key` and `rgw_s3_auth_use_sts` | Red Hat notes list it for 19.2.1; not confirmed in upstream docs | Mature; licence not checked | Too heavy for a development store |
| **Garage** | Not mentioned in its compatibility page; no bucket or IAM policies | Not mentioned | Licence not checked | **No.** Without STS, credentials cannot be limited per table. |
| **Stay on silo** | Yes, measured | Yes, measured | Pigsty; AGPL-3.0; about monthly releases | Works today |

About silo: it is an independent fork published by Pigsty. Release tags are
signed by one person, its lead, and outside contributors are credited. There
is little left to track upstream: `minio/minio` states "THIS REPOSITORY IS NO
LONGER MAINTAINED". Silo makes its own fixes, publishes advisories, and commits
to a release at least every quarter. So it is maintained; the risk is how few
people it depends on, plus the AGPL.

## 5. The pinned silo image is out of date

We pin `RELEASE.2026-10-26`. Release `20261112` fixed SN-2026-020 to
SN-2026-025, two of them rated Critical. SN-2026-020 is a path traversal in
`DeleteObjects` on **single-pool** servers, which is the layout our chart
deploys. The newest release is `RELEASE.2026-12-26`. A bump touches
`charts/datuplet-infra/values.yaml` and the five test constants. The newer
image was not tested here.

## 6. Recommendation

1. **Now:** bump silo. Independent of everything else.
2. **Fix the missing-file check.** On a 403 for a file the commit names, list
   that exact key with the same credentials; treat it as gone only if the
   listing succeeds and is empty. Listing inside the table prefix is allowed by
   Lakekeeper's policy and worked on RustFS. Worth doing even without RustFS,
   because of AWS. The fix itself was not written or tested.
3. **Move the fixtures to RustFS 1.1.0 or later**, pinned by digest. Small.
4. **Move the chart.** Medium; do it with the planned work on the bundled,
   optional object store.

Why RustFS over silo: Apache 2.0, an active project, lower idle memory, and
every required operation measured working. Why not immediately: step 2, and it
is a young project with many recent authorization advisories. That is acceptable
for a development and test store. This report does not recommend it for
production data.

If step 2 is not wanted, staying on a bumped silo is the sound choice. Try
SeaweedFS next if RustFS disappoints.

### Files to touch

| Step | Files |
|---|---|
| Missing-file check | `pkg/icebergjob/applicable.go`, `orphans.go`, `expire.go`, and their tests |
| Fixtures | `goplane/fixture_test.go`, `icebergjob/lakekeeper_fixture_test.go`, `preview/sweep_integration_test.go`, `components/queryengine/integration_test.go`, `components/queryengine/cmd/datuplet-query/integration_test.go`. The last two use `mc` from the silo image; create the bucket with minio-go or `rc`. |
| Chart | `charts/datuplet-infra/Chart.yaml`, `Chart.lock`, `values.yaml`. Our own small template may be simpler than the RustFS chart: one Deployment, Service, PVC, generated Secret and bucket job. |
| Names and labels | `scripts/register.sh` (Secret `minio`, keys `rootUser` / `rootPassword`, Service `minio`), `charts/datuplet-app/templates/query-worker/networkpolicy.yaml:106`. Keeping the Service, label and Secret keys as they are avoids most of this. |
| e2e | `tests/e2e/values-infra.yaml`, `tests/e2e/framework/warehouse_probe.go` (runs `mc` inside the store's pod), `scenario.go`, `tests/charttmpl/` |
| Helm repo | `Makefile`, `scripts/install.sh`, `upgrade.sh`, `verify-versions.sh`, `.github/workflows/pr.yml`, `release.yml` |
| Docs | `dependency-upgrades.md`, `install.md`, `troubleshooting.md`, `warehouse-setup.md`, `quickstart-kind.md` |

Existing installs would need their data moved, or a fresh install.

## 7. Not verified

- **AWS S3's answer for a missing key under Lakekeeper's policy.** Worth a
  two-minute check with a real bucket; it decides how urgent step 2 is.
- Kubernetes, Helm installation and the e2e suite on RustFS.
- RustFS durability under power loss, large data, long runs, arm64, or more
  than one drive.
- Reading existing silo or MinIO data with RustFS.
- The actual lifetime of short STS sessions.
- SeaweedFS with Lakekeeper or the repository tests; Ceph and Garage were only
  read about.
- RustFS advisory pages 4 to 6, and the full issue list.
- GitHub's API was not available for these repositories, so release, issue and
  advisory facts come from summarised web pages.

## 8. How it was run

The host had rebooted and its Docker daemon was not running. It was left
alone. The tests used a separate temporary daemon with its own data directory
and socket, host networking only.

- `preview` needed a throwaway change to `lakekeepertest/stack.go`, because
  that daemon had no default network. Both stores were run with the same
  change.
- Some runs overlapped with others on the same host; this affects timings, not
  the results above.
- Everything was removed afterwards and the worktree is clean. Logs, and the
  scoping test, are in
  `/tmp/claude-0/s/646375507575/scratchpad/osd-logs/`.

## 9. Sources

RustFS:
- https://github.com/rustfs/rustfs/blob/main/docs/architecture/s3-compatibility-matrix.md
- https://github.com/rustfs/rustfs (README, CHANGELOG), https://github.com/rustfs/rustfs/releases
- https://github.com/rustfs/rustfs/security/advisories, https://github.com/rustfs/rustfs/security/advisories/GHSA-5w3q-7xwp-p66h
- Issues https://github.com/rustfs/rustfs/issues/8236 and /9820, /9279, /10245; fix https://github.com/rustfs/rustfs/pull/8253
- https://charts.rustfs.com/, https://hub.docker.com/r/rustfs/rustfs

Others:
- https://github.com/pgsty/silo, https://github.com/pgsty/silo/releases, https://silo.pgsty.com/release/silo/20261112/
- https://github.com/minio/minio
- https://github.com/seaweedfs/seaweedfs/wiki/Lakekeeper-Iceberg-Integration, https://github.com/seaweedfs/seaweedfs/wiki/S3-Conditional-Operations
- https://docs.ceph.com/en/latest/radosgw/STS/, https://bugzilla.redhat.com/show_bug.cgi?id=2375000 and neighbours (conditional PUT; seen in search results only)
- https://garagehq.deuxfleurs.fr/documentation/reference-manual/s3-compatibility/
- https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetObject.html (403 or 404 for a missing object)
- https://docs.lakekeeper.io/docs/latest/storage/
