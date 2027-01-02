# Auth-token lifecycle — Datuplet pipeline-api

This document walks the end-to-end token lifecycle from a user creating a
pipeline through data being committed to a table. Each section covers one
*leg* of the journey: who acts, what token they carry, where the trust
boundary sits, which FGA relation is checked, and what can go wrong.

Datuplet ships no authorization model. Lakekeeper installs its own into the
OpenFGA store during `lakekeeper migrate` (model 4.15 with v0.15.3), and
Datuplet checks and writes relations of that model. `fgaModel.version` in the
`datuplet` chart names the version the release is tested with.

pipeline-api resolves that model in the background after it starts. Until it
has, every route that needs authorization answers 503 `authz_not_ready`;
`GET /healthz/authz` reports the state.

---

## Background — identities and objects

Datuplet manages two classes of identity:

- **Human users** — Alice, Bob. They authenticate to pipeline-api with a
  session cookie (cluster) or are the single hard-coded user (local mode).
  Their UUID is stored in the `users` table.
- **Synthetic run users** — one ephemeral identity per pipeline run. Its
  UUID is the run UUID. It never signs in; its only credential is the
  run-token JWT minted at trigger time.

Both classes carry the `oidc~` prefix when pipeline-api writes FGA tuples —
matching the normalization lakekeeper hard-codes for OIDC subjects. Example:

```
user:oidc~<alice-uuid>    (Alice's FGA identity)
user:oidc~<run-uuid>      (synthetic run identity)
```

FGA grants target a *lakekeeper* object, never the Datuplet project UUID:
people and apps are granted on the lakekeeper project (`project:<lkP>`, mapped
in `projects.lakekeeper_project_id`), runs and previews on their warehouse
(`warehouse:<id>`).

| Who | Relation | Object |
|-----|----------|--------|
| Person with role `admin` | `project_admin` | project |
| Person with role `editor` | `data_admin` | project |
| Person with role `viewer` | `select` | project |
| Run or preview with outputs | `create` + `write` | its warehouse |
| Read-only run or preview | `select` | its warehouse |
| Preview sweeper, while purging | `modify` | the warehouse |
| App | `select` | project |

A **member** of a project holds `data_admin`, `select` or `security_admin` on
it (one batch check). Catalog-only grants such as `describe` or `create` do not
make a member. A grant made directly in Lakekeeper with one of those three
relations does.

---

## Leg 1 — Pipeline creation

`PUT /api/v1/projects/{P}/pipelines/{name}`

```
Alice (browser)                         pipeline-api
       |                                     |
       |-- PUT /projects/{P}/pipelines/foo   |
       |   Cookie: session=<opaque>          |
       |                                     |
       |   auth.WithUser resolves cookie --> user record
       |                                     |
       |   mustHaveRelation("data_admin")    |
       |           |--> OpenFGA Check -----> FGA store
       |           |    (user:oidc~<alice>,  |
       |           |     data_admin,         |
       |           |     project:<lkP>)      |
       |           |<-- allowed=true --------+
       |                                     |
       |<-- 200 (pipeline stored) -----------|
```

**Actor:** Alice. In cluster mode her identity is the session cookie resolved
by `auth.WithUser` middleware. In local mode the server hard-codes a single
user (no login).

**Token shape:** HTTP session cookie (cluster) or identity derived from
`pkg/pipelineapi/localmode` constants (local). No JWT on this leg.

**Trust boundary:** `mustHaveRelation` in `pkg/pipelineapi/http/pipeline_handlers.go`.
It parses `{P}`, fetches `projects.lakekeeper_project_id`, then calls
`authzr.Check(user, "data_admin", authz.ProjectObject(lkP))`.

**FGA check:** `(user:oidc~<alice>, data_admin, project:<lkP>)`.
The `editor` role is the `data_admin` relation; `project_admin` implies it.
A `viewer` (`select`) does NOT satisfy `data_admin`.

**Result:** Pipeline YAML stored in Postgres (`pipelines` table) in cluster
mode, or written to `<dir>/pipelines/<name>.yaml` in local mode.

**Failure modes:**

| Status | Cause |
|--------|-------|
| 401 | No session cookie or expired session |
| 403 | Alice has only `viewer` — `data_admin` check returns false |
| 404 | Project not found in `projects` table |
| 503 | OpenFGA unreachable (`authz.ErrAuthzUnavailable`) |
| 503 | `lakekeeper_project_id` not yet populated for this project |

---

## Leg 2 — Pipeline trigger

`POST /api/v1/projects/{P}/pipelines/{name}/runs`

```
Alice                         pipeline-api                    Postgres / K8s / OpenFGA
  |                               |                                  |
  |-- POST .../runs               |                                  |
  |   Cookie: session=<opaque>    |                                  |
  |                               |                                  |
  |   mustHaveRelation("data_admin") --> FGA Check(alice, data_admin)
  |                               |<-- allowed                       |
  |                               |                                  |
  |   Step 1: INSERT run_tuples (committed=false) ------------------>|
  |   Step 2: WriteTuples(oidc~<run>, create+write, warehouse) ---->|
  |   Step 3: INSERT runs row + create K8s Secret + PipelineRun CR ->|
  |       + MintRunToken(sub=<run-uuid>, aud=datuplet-catalog, 24h)  |
  |   Step 4: UPDATE run_tuples (committed=true) ------------------->|
  |                               |                                  |
  |<-- 202 {run_id: <uuid>} ------|                                  |
```

**Actor:** Alice (same as Leg 1).

**Token shape:** Session cookie inbound. The outbound run-token JWT carries:
- `sub = <run-uuid>` (raw UUID; lakekeeper prepends `oidc~` when normalising)
- `actor = <alice-uuid>` (the triggering user; derived from ctx by
  `tokens.MintRunToken` — never passed as a parameter)
- `iss = datuplet-api`
- `aud = datuplet-catalog`
- `exp = now + 24h`

**Trust boundary:** same `mustHaveRelation` as Leg 1, then the four-step
compensating write in `K8sBackend.TriggerRun`
(`pkg/pipelineapi/runbackend/k8s.go`).

**FGA check (pipeline-api side):** same `data_admin` on `project:<lkP>` for
Alice.

**Compensating write ordering (crash safety):**

The four steps are NOT an ACID transaction — OpenFGA is an HTTP service, not
a Postgres participant. The ordering is:

1. `INSERT run_tuples (committed=false)` — recovery breadcrumb before any
   side-effects. The reaper uses this row to sweep orphaned tuples.
2. `authzr.WriteTuples(...)` — grants the synthetic run identity `create` +
   `write` on the run's warehouse (`select` only, if the pipeline declares no
   outputs). From this point the run user can call lakekeeper.
3. `INSERT runs row` + mint run JWT + create K8s Secret + PipelineRun CR. If
   this fails, the reaper revokes the grant (see Leg 5).
4. `UPDATE run_tuples (committed=true)` — observability marker; best-effort.

**Failure modes:**

| Stage | Failure | Recovery |
|-------|---------|----------|
| Step 1 | Postgres down | Returns error to Alice; no side-effects |
| Step 2 | OpenFGA down or write times out | Returns error; the run_tuples row stays, because the write may have landed. The reaper revokes it at age > 30 min |
| Step 3 | K8s API down | `MarkFailed` flips the run to FailedApplication; the reaper revokes the grant |
| Step 4 | Postgres flake | Non-fatal log; cleanup does not depend on the flag |

---

## Leg 3 — Run executes (DG sidecar)

```
DG sidecar (run identity)             lakekeeper REST          OpenFGA (lakekeeper-embedded)
       |                                    |                         |
       | LoadOrCreateForWrite("raw","tbl")  |                         |
       |-- Authorization: Bearer <run-jwt> ->                         |
       |                                    | verify JWT:             |
       |                                    |  sig + iss + aud + exp  |
       |                                    |-- FGA Check ----------> |
       |                                    |   (oidc~<run>,          |
       |                                    |    write on the table,  |
       |                                    |    table:<uuid>)        |
       |                                    |<-- allowed ------------ |
       |<-- Table.Location() + /credentials |                         |
       |    STS creds scoped to table prefix|                         |
       |                                    |                         |
       | write parquet via STS creds        |                         |
```

**Actor:** Synthetic run user (`user:oidc~<run-uuid>`).

**Token shape:** The run-token JWT is mounted at
`/var/run/secrets/datuplet-runtoken/token` on the DG sidecar container only
(never on the component container). The DG sidecar reads it at startup and
validates it against pipeline-api's JWKS before proceeding.

**Trust boundary:** Lakekeeper validates the JWT locally using a cached
public key polled from pipeline-api's JWKS endpoint:
`${PIPELINE_API_PUBLIC_URL}/api/v1/auth/jwks.json`
(discovery doc at `/.well-known/openid-configuration`).
Lakekeeper verifies: RS256 signature + `iss=datuplet-api` (allow-listed via
`LAKEKEEPER__OPENID_ADDITIONAL_ISSUERS`) + `aud=datuplet-catalog` + `exp`.

**FGA check (lakekeeper side):** Lakekeeper's model passes the warehouse grant
from Leg 2 down to the warehouse's namespaces and tables:
```
(user:oidc~<run>, create, warehouse:<id>)   → create namespaces and tables
(user:oidc~<run>, write,  warehouse:<id>)   → load, read, write and commit
(user:oidc~<run>, select, warehouse:<id>)   → load and read (read-only run)
```
The run has no access to other warehouses, cannot create warehouses, and cannot
drop or rename tables it did not create. Lakekeeper also records the run as
owner of what it creates, which is why cleanup (Leg 5) removes every tuple the
identity holds, not only the recorded grants. The run **can** commit to and
overwrite files of every table in its own warehouse.

**Vended credentials:** Lakekeeper's `/v1/credentials` returns STS credentials
scoped to the table's storage prefix (`<warehouse>/<storage-uuid>/<table-uuid>/`).
`pkg/catalogwriter.VendedCreds` caches them and renews when 50% of the issued
TTL has elapsed (hard floor: 60 s between renewals). DG holds zero long-lived
MinIO/S3 credentials on the data path.

**Failure modes:**

| Cause | DG behaviour |
|-------|-------------|
| JWT expired (> 24h) | lakekeeper returns 401; DG fails the writer RPC |
| FGA denies (cancel in progress) | lakekeeper refuses the call; DG fails within ≤15 s of cancel |
| Vended-creds renewal failure | Cached creds keep working until expiry, then S3 writes fail with 403 |
| lakekeeper unreachable | DG fails the writer RPC with retryable error |

---

## Leg 4 — Browse data (storage proxy)

`GET /api/v1/storage/projects/{P}/tables`
`GET /api/v1/storage/projects/{P}/tables/{ns}/{tbl}/preview`

```
Alice (browser)                pipeline-api storage proxy          lakekeeper
       |                               |                               |
       |-- GET /storage/projects/{P}/tables                           |
       |   Cookie: session=<opaque>    |                               |
       |                               |                               |
       |  resolveProject(): is alice a member of project:<lkP>?
       |                               |<-- allowed                    |
       |                               |                               |
       |   MintImpersonation(ctx)      |                               |
       |   sub=<alice-uuid>, 60 sec    |                               |
       |                               |                               |
       |                               |-- GET /v1/namespaces          |
       |                               |   Authorization: Bearer <imp-jwt>
       |                               |   x-project-id: <lkP>        |
       |                               |                               |
       |                               |  lakekeeper: FGA Check(       |
       |                               |    oidc~<alice>,              |
       |                               |    describe, project:<lkP>)   |
       |                               |<-- 200 + namespace list ------|
       |<-- 200 {tables: [...]} -------|                               |
```

**Actor:** Alice (NOT the synthetic run identity).

**Token shape — inbound:** Session cookie, resolved by `auth.WithUser`.

**Token shape — to lakekeeper:** `MintImpersonation(ctx, signer)` in
`pkg/pipelineapi/tokens` produces a short-lived impersonation JWT:
- `sub = <alice-uuid>` (raw UUID; lakekeeper normalises to `oidc~<alice>`)
- `actor = <alice-uuid>` (same — Alice is acting on her own behalf)
- `iss = datuplet-api`
- `aud = datuplet-catalog`
- `exp = now + 60 sec` (`tokens.ImpersonationLifetime`)

`ImpersonationToken` is a redacting wrapper — `String()` and `%v` return
`[REDACTED]`; the raw JWT is only accessible via `tok.Reveal()`.

**Trust boundary (pipeline-api side):** `resolveProject()` in
`pkg/pipelineapi/storage/handlers.go` calls:
```
authz.IsProjectMember(ctx, authorizer, user, lkP)
```
This is a broad membership gate — it blocks users who have no relation at all
on the project from reaching lakekeeper. Membership is `data_admin`, `select`
or `security_admin` (see Background).

**Trust boundary (lakekeeper side):** Lakekeeper validates the impersonation
JWT the same way it validates run-token JWTs (JWKS + iss + aud + exp), then
runs its own FGA checks from its model. This means authorization is checked
twice — first pipeline-api's membership gate, then lakekeeper on the catalog
object. Both start from Alice's project role tuple.

**`x-project-id` header:** Every catalog request from the proxy carries
`x-project-id: <lkP>`. Without this header lakekeeper applies grants on its
*default* project rather than the Datuplet-owned lakekeeper Project. The
header is how per-project FGA isolation is achieved.

**Failure modes:**

| Cause | Response |
|-------|----------|
| Alice has no relation on `lkP` | 403 from the membership check |
| OpenFGA unreachable | 503 from `resolveProject` |
| Impersonation JWT expired (60 sec) | lakekeeper returns 401; unlikely due to short hop |
| lakekeeper 403 (FGA mismatch) | proxy surfaces 403 to Alice |

---

## Leg 5 — Run completion and cancel

### One cleanup routine

Cancel, the reaper and previews revoke an identity the same way
(`authz.RevokeSubject`): delete the recorded grants, then read and delete every
tuple the identity still holds (ownership tuples included) until a full read is
empty. Writes and deletes are idempotent, so repeating it is safe.

It runs in two phases, because Lakekeeper authorizes a create before it writes
the ownership tuple, so one clean sweep is not final:

1. **First sweep** — the `run_tuples` row is marked swept.
2. **Final sweep** — by the reaper, at least 2 minutes later and once no pod of
   the run is left. Only then is the row dropped.

### Normal completion

The observer mirrors the run's phase to Postgres and does not touch OpenFGA.
The `pipeline-api-reaper` CronJob (every 5 minutes, enabled by default) does
both sweeps for runs in a terminal phase. Component Jobs are kept for 1 hour
after they finish, so the row usually outlives the access by about that long.
While the reaper is suspended (`pipelineApi.reaper.suspend=true`), finished
runs keep their grants.

### Cancel path

```
Alice                    pipeline-api                      K8s / OpenFGA
  |                           |                                |
  |-- POST .../runs/{id}/cancel                               |
  |   Cookie: session=<opaque>|                               |
  |                           |-- revoke + sweep ----------> OpenFGA
  |                           |   (FIRST — before K8s delete) |
  |                           |-- mark run_tuples swept ----->Postgres
  |                           |-- annotate pods cancel=true ->K8s
  |                           |-- delete PipelineRun CR ----->K8s
  |                           |-- UPDATE runs.phase=Cancelled >Postgres
  |                           |                               |
  |<-- 200 OK ----------------|                               |
```

**Why revocation is first:** DG polls lakekeeper every ~5–15 s (STS renewal
cadence + catalog REST polls). After the sweep, lakekeeper refuses the synthetic
run user. The DG sidecar's next lakekeeper call fails, it exits on the cancel
signal, and any in-progress parquet write is aborted. **Blast radius ≤ 15 s**
from cancel to DG stopping new storage I/O. Storage credentials already handed
out stay valid until they expire.

The reaper does the final sweep, and retries the first one if cancel could not.
`pipelineapi_reaper_run_tuples_terminal_with_tuples_total` counts runs whose
first sweep the reaper did, which includes every normally completed run.

**Failure modes:**

| Stage | Failure | Recovery |
|-------|---------|----------|
| Revocation fails | Log + continue; grants remain active | Reaper retries (every 5 min) |
| K8s delete fails | Cancel returns an error | Retry the cancel |
| Postgres update fails | `runs.phase` stale | Observer's next reconcile corrects it |
| OpenFGA unavailable to the reaper | Rows are kept | Next tick |

---

## Trust boundaries — at-a-glance

| Boundary | Verifier | Identity carrier | Check | Failure mode |
|----------|----------|-----------------|-------|--------------|
| pipeline-api ingress (browser) | `auth.WithUser` — session cookie or local-mode hardcode | Cookie / local constant | `mustHaveRelation` → FGA Check via `authzr` | 401 no session / 403 FGA denied |
| pipeline-api storage proxy | `resolveProject()` — same session | Cookie | member of `project:<lkP>` | 403 FGA denied / 503 OpenFGA down |
| lakekeeper REST (run identity) | JWKS-cached pubkey (`datuplet-api` allow-listed issuer) | Run JWT `sub=<run-uuid>` | Table read / write — from `create`+`write` or `select` on the warehouse | 401 expired / refused (cancel) |
| lakekeeper REST (storage proxy) | Same JWKS | Impersonation JWT `sub=<alice-uuid>` | Lakekeeper's model, from Alice's project role | 401 expired / 403 FGA denied |
| OpenFGA | Preshared API key (lakekeeper, pipeline-api, reaper) | Tuple inputs | Tuple-graph reachability | 503 from pipeline-api |
| S3 / MinIO data path | STS policy attached to vended creds | STS credentials (scoped to `<table-uuid>/`) | S3 bucket policy on path prefix | 403 stale creds (renewed at 50% TTL) |

---

## Where to read more

- **`pkg/pipelineapi/authz/`** — relation names (`types.go`), membership
  (`member.go`), cleanup (`sweep.go`) and model resolution (`resolve.go`,
  `deferred.go`). The model itself is Lakekeeper's.
- **`pkg/pipelineapi/runbackend/k8s.go::TriggerRun`** — the four-step
  compensating write implementation, including step comments and reaper
  invariants.
- **`pkg/pipelineapi/storage/handlers.go::resolveProject`** — membership
  check + `x-project-id` plumbing for the storage browse leg.
- **`pkg/pipelineapi/tokens/mint.go`** — `MintRunToken` + `MintImpersonation`
  source, including the redacting `ImpersonationToken` wrapper.
