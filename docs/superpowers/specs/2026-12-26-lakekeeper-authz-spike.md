# Spike report: running Datuplet on Lakekeeper's unforked authorization model

Date: 2026-12-26. Follows section 5.5 of
[the architecture and product review](2026-12-26-architecture-product-review.md).
Decides nothing: decision D4 stays with the maintainer.

## 1. Result

**The fork can go.** Everything Datuplet needs from Lakekeeper's
authorization works on Lakekeeper v0.14.2 with the model Lakekeeper uploads
itself:

- A project role can be granted to and revoked from a run identity that
  never logged in, through Lakekeeper's permissions API. Revocation is
  enforced on the next request.
- Datuplet's three roles map one to one onto upstream roles, and the
  relations Datuplet's handlers already check (`data_admin`,
  `describe_effective`) exist upstream. The four Datuplet extensions are not
  needed.
- Lakekeeper creates and pins its own model during `migrate`. No Datuplet
  step has to run before it.

Two things do not go away:

- Lakekeeper still refuses to start when the token issuer (pipeline-api) is
  unreachable. This boot ordering, not the model, is what remains in the way
  of treating Lakekeeper as a plain prerequisite.
- **A cancelled run keeps access to the tables it created.** Lakekeeper
  makes the creating identity the owner of each namespace and table, and
  revoking the project role does not remove that. This is not caused by
  removing the fork; see section 4.

## 2. What was run

A throwaway stack in Docker on one host: Postgres 16, OpenFGA v1.22.1
(in-memory store), the pinned `pgsty/silo` object store, Lakekeeper
`quay.io/lakekeeper/catalog:v0.14.2` with `LAKEKEEPER__AUTHZ_BACKEND=openfga`
and an empty OpenFGA, and a stub that serves OIDC discovery and a JWKS in
place of pipeline-api. Tokens were RS256 with `iss=datuplet-api`,
`aud=datuplet-catalog` and a UUID `sub`, the shape pipeline-api mints.
Lakekeeper was configured as the chart configures it
(`OPENID_PROVIDER_URI`, `OPENID_ADDITIONAL_ISSUERS=datuplet-api`,
`OPENID_AUDIENCE=datuplet-catalog`).

Not involved: any Datuplet binary, Kubernetes, GCS, a Postgres-backed
OpenFGA, more than one Lakekeeper replica, or a Lakekeeper version upgrade.
Timings are from one local machine and show the absence of a cache delay,
not production latency.

## 3. Answers to the five questions

### Q1. Grant and revoke for a synthetic run identity: yes

`POST /management/v1/permissions/project/{project_id}/assignments` with
`{"writes":[{"type":"data_admin","user":"oidc~<run-uuid>"}]}`, called by a
service identity, returned 204 for an identity Lakekeeper had never seen.
The run token then read the catalog config, created a namespace and a table,
and loaded the table with vended S3 credentials. `deletes` revokes.

- The caller needs only `project_admin` on that project. No server role is
  required to grant, revoke, list assignments or check other identities. An
  identity with only `data_admin` gets 403 when it tries to grant.
- The calls are not idempotent: a second identical write returns 409, and
  deleting a grant that is not there returns 404. A caller has to treat both
  as success.
- Server `admin` can be granted and revoked the same way through
  `/management/v1/permissions/server/assignments`.

### Q2. Upstream roles cover Datuplet's roles: yes

What each upstream project role allowed on the catalog (a fresh identity per
row):

| Role | List and load | Vended credentials | Create namespace or table | Commit |
|---|---|---|---|---|
| `describe` | yes | no | no | no |
| `select` | yes | yes | no | no |
| `create` | yes | no | yes | no |
| `modify` | yes | yes | no | yes |
| `data_admin` | yes | yes | yes | yes |

Mapping:

| Datuplet today | Upstream | Note |
|---|---|---|
| `project_admin` | `project_admin` | unchanged |
| `editor` | `data_admin` | the fork defines `data_admin` as `... or editor`, so this is the same set of rights |
| `viewer` | `select` | the fork adds `viewer` to `select_effective` |
| `datuplet_member` (a check, never written) | `describe_effective` | true for `project_admin`, `security_admin`, `data_admin`, `select` and `describe`; false for an identity with no role |
| `lakekeeper_table.explicit_reader` | none | no Go code references it |

Datuplet's handlers already check `data_admin` and `describe_effective` by
name. In Go, the change is the two written relation names and the
`datuplet_member` check (`pkg/pipelineapi/authz/types.go:120-122`,
`pkg/pipelineapi/projectgate/gate.go:44`,
`pkg/pipelineapi/http/secret_handlers.go:100`, `stores_pgx.go:47`,
`cmd/pipeline-api/admin.go:600-605`).

### Q3. Revoke to denied: the next request

Five rounds for a run identity that held only the project role: the revoke
call took 9 to 14 ms, and the first catalog request after it returned 404
(20 to 24 ms after the revoke returned, which is one request). A grant took
11 to 12 ms. There was no delay in either direction.

This holds only for objects the identity did not create. See section 4.

### Q4. Lakekeeper without the issuer at start: no

| Situation | Result |
|---|---|
| Issuer stops after Lakekeeper started | Tokens kept validating, including a newly minted one. Tested for a few seconds only. |
| Lakekeeper starts while the issuer is down | Exits with `Failed to create required OIDC authenticator` |
| Same, issuer declared under `LAKEKEEPER__OPENID_PROVIDERS__<ID>__` with `REQUIRE_CONNECTED_ON_STARTUP=false`, as the only issuer | Exits: `All 1 configured OIDC provider(s) failed to initialize. Refusing to start with authentication disabled.` |
| Same, alongside a second issuer that is reachable | Starts. The skipped issuer's tokens get 401 and it was not retried in the 60 s watched, with the issuer back up. A restart is needed. |

So pipeline-api must be serving discovery before Lakekeeper starts, or
Lakekeeper must be restarted afterwards. On Kubernetes a crash-looping
Lakekeeper pod recovers by itself once pipeline-api is up; today the chart
uses an init container instead.

### Q5. What Datuplet needs from a Lakekeeper it did not install

1. Lakekeeper trusts pipeline-api as a token issuer, with the ordering from
   Q4.
2. Lakekeeper is bootstrapped, and pipeline-api's service identity holds
   `project_admin` on each project Datuplet manages. To let Datuplet create
   projects itself, it needs a server role instead (the bootstrap identity
   had `operator`; a plain `project_admin` got 403 on project create).
3. A warehouse with vended credentials (STS for S3) in that project.
4. Nothing in OpenFGA from Datuplet's side: `migrate` on an empty OpenFGA
   created the store, uploaded model `collaboration-4.13` and pinned it.
5. Depending on the option in section 5: access to Lakekeeper's OpenFGA
   store, or none.

## 4. Finding: a revoked run still owns what it created

Lakekeeper writes an `ownership` tuple for the creating identity on every
namespace and table. After the project role was revoked, the run identity
that had created a namespace and a table could still:

- load that table with vended credentials, and commit to it;
- create further tables in the namespace it created.

It could not reach tables created by others or create new namespaces.

Datuplet records and deletes exactly one tuple per run, the project role
(`pkg/pipelineapi/runbackend/k8s.go:506-514`, `cleanupRunTuples`). The fork
keeps `ownership` in the table's `select_effective`
(`charts/datuplet-app/files/fga/components/lakekeeper_table.fga:22`). So the
same gap should exist on a Datuplet install today: cancelling a run does not
cut it off from tables that run created, until its 24 h token expires. This
was observed on upstream Lakekeeper and inferred for Datuplet from the code;
it was not reproduced on a Datuplet install.

Two clean-ups were tested. Both left the identity with no access. After the
first, a project editor could still load, commit to and drop the tables (not
re-checked after the second):

| Clean-up | How | Needs |
|---|---|---|
| Lakekeeper API, per object | `deletes: [{"type":"ownership", ...}]` on `/permissions/namespace/{id}/assignments` and `/permissions/warehouse/{wid}/table/{tid}/assignments` | The list of objects the run created. The gateway creates them, so it could report them. |
| OpenFGA, by identity | Read all tuples of `user:oidc~<run-uuid>` per object type, delete them in one write | Direct access to Lakekeeper's store |

Lakekeeper's user record is not a lever here: the run identity above never
had one (records are created on the first `/config` call) and had access
regardless.

## 5. Options now

All three remove the fork, the pin ordering between Datuplet's bootstrap and
Lakekeeper's migration, `docs/fga-model-upgrades.md`, and the fresh-install
rule for model changes.

| | Option 1: one shared store, Lakekeeper's model | Option 2: Lakekeeper's API only | Option 3: Datuplet's own role store |
|---|---|---|---|
| In review 5.5 | not listed there | C3 | C2 (OpenFGA) or C1 (Postgres table) |
| Datuplet's own checks | OpenFGA `Check` and `ListObjects` on upstream relations, as today | `POST /management/v1/permissions/check`; project list from `/management/v1/project-list` | Own store or table |
| Grants | Lakekeeper's API, or direct tuple writes of upstream relations (both tested) | Lakekeeper's API | Written twice for people: own store and Lakekeeper's API. Once for runs (Lakekeeper only). |
| One grant governs Datuplet and the catalog | yes | yes | no |
| OpenFGA for Datuplet | shared with Lakekeeper | not used | own store, or not used (C1) |
| Tested here | direct write, check and list; API grants | API grants; check for other identities; project list per token | second store with a small model beside Lakekeeper's on one OpenFGA server |
| Size of change | smallest | medium: every check becomes an HTTP call and maps a role to an action | largest: new model or table, double write, drift repair |
| Remaining coupling | Lakekeeper's store name, tuple format and five relation names (`project_admin`, `data_admin`, `select`, `describe_effective`, server `admin`); Lakekeeper must use OpenFGA | Lakekeeper's management API | Lakekeeper's management API |

Notes on the cells:

- Option 1, direct writes: a tuple `user:oidc~<id> data_admin project:<id>`
  written straight into Lakekeeper's store took effect on the next request.
  Datuplet must then use the model Lakekeeper pinned; it is discoverable
  from the tuple `auth_model_id:<id> openfga_id
  model_version:collaboration-4.13`, which Lakekeeper writes.
- Option 2, checks: the endpoint takes actions, not roles. A service
  identity with `project_admin` got correct answers for other identities,
  including never-seen ones (viewer: `list_namespaces` yes,
  `create_namespace` no). An ordinary identity gets 403 when asking about
  someone else.
- Option 3 with OpenFGA keeps an OpenFGA server in Datuplet's requirements
  for three roles on one object type.

**Recommendation: Option 1.** It matches the stated preference (OpenFGA
stays, the model is Lakekeeper's own and unforked, one grant and one issuer
serve both), it is the smallest change, and it does not block moving to
Option 2 or 3 later if Lakekeeper has to become a black box.

- First step: keep direct tuple writes and change the two relation names.
  That alone removes the fork.
- Then move grants to Lakekeeper's API, so writes use its public contract
  and Datuplet only reads the store.
- Add a start-up check that the five relations exist in the pinned model,
  so an incompatible Lakekeeper fails fast.

### One token for both

Lakekeeper accepts a list in `LAKEKEEPER__OPENID_AUDIENCE`. With
`datuplet-catalog,datuplet-api` it accepted tokens with either audience and
rejected a third; with the current setting it accepted a token whose `aud`
is the array `[datuplet-api, datuplet-catalog]`. So a user's API token can
be made valid at the catalog by configuration alone. Today the two
audiences are separate on purpose: a run token works at the catalog and
nowhere else.

Lakekeeper v0.14.2 also runs several issuers side by side. A second issuer
`corp` produced identities `corp~<sub>`, which could be granted roles and
use the catalog; the id `oidc` is reserved for the primary issuer. In this
test the audience list was not enforced for the second issuer. This matters
for decision D6 (external identity provider): people could come from an
organisation's provider while runs keep pipeline-api tokens.

## 6. What this means for D4

- Rolling upgrades: with the fork gone, a Datuplet release no longer carries
  a model that has to match the Lakekeeper image. Lakekeeper and OpenFGA are
  not needed in the release for upgrade reasons.
- Making them prerequisites is then possible. The cost moves to the person
  installing: the issuer ordering (Q4), a Lakekeeper identity for Datuplet
  with the right role (Q5), and for Option 1 access to Lakekeeper's OpenFGA
  store.
- Not tested: a Lakekeeper upgrade with the unforked model, which is the
  case the change is meant to make routine.

## 7. Reproducing

Lakekeeper environment, beyond the database settings:

```
LAKEKEEPER__AUTHZ_BACKEND=openfga
LAKEKEEPER__OPENFGA__ENDPOINT=http://127.0.0.1:18081
LAKEKEEPER__OPENFGA__STORE_NAME=lakekeeper
LAKEKEEPER__OPENID_PROVIDER_URI=http://127.0.0.1:18090
LAKEKEEPER__OPENID_ADDITIONAL_ISSUERS=datuplet-api
LAKEKEEPER__OPENID_AUDIENCE=datuplet-catalog
```

Order: `migrate`, `serve`, `POST /management/v1/bootstrap` with
`{"accept-terms-of-use":true,"is-operator":true}` as the service identity,
`POST /management/v1/project`, `POST /management/v1/warehouse`. The API
description used is the one Lakekeeper serves at
`/api-docs/management/v1/openapi.json`. The multi-issuer settings
(`LAKEKEEPER__OPENID_PROVIDERS__<ID>__URI`, `__ADDITIONAL_ISSUERS`,
`__REQUIRE_CONNECTED_ON_STARTUP`) were found in the binary and confirmed by
running it, not taken from documentation. The scripts were not committed.

## 8. Recheck on Lakekeeper v0.15.3

The newest release is v0.15.3 (2026-12-11); Datuplet pins v0.14.2. Its
OpenFGA model is `collaboration-4.15`, up from 4.13. The checks from
sections 3 and 4 were repeated on it, plus an in-place upgrade.

### Model changes, 4.13 to 4.15

Compared file by file from Lakekeeper's repository (`authz/openfga/v4.13`
at tag v0.14.2 against `v4.15` at v0.15.3):

| Change | Effect for Datuplet |
|---|---|
| New privilege `write` on project, warehouse, namespace, table and view, between `select` and `modify`. Commits and file writes need `write`; drop, rename and protection still need `modify`. | A narrower grant for runs than `data_admin`. Tested: `create` plus `write` could create namespaces and tables, commit and write files, and got 403 on dropping or renaming a table it did not create. |
| `create` no longer implies `describe`. | `describe_effective` is now false for a `create`-only identity. It is still true for every role Datuplet assigns, so the mapping in Q2 is unchanged. |
| New actions: `can_register_table` (warehouse), `can_change_security_mode` (view), `can_grant_write`, `can_revoke_write`. | None used by Datuplet. |

`project_admin`, `data_admin`, `select`, `describe_effective`, `ownership`
and server `admin` are defined as before.

Related behaviour change in v0.15.0: vended credentials follow the caller's
rights. A `select` identity got storage credentials that could read the
table's files and got 403 on writing them; `write`, `modify` and
`data_admin` could write inside the table location and nowhere else.

### Model selection is now a setting

v0.15.0 added `LAKEKEEPER__OPENFGA__AUTHORIZATION_MODEL_VERSION` and
`..._MODEL_PREFIX`. Unset, Lakekeeper installs and uses its own model, as
before. Set, `migrate` leaves OpenFGA alone and the server uses the named
model, which may be managed outside Lakekeeper and may contain more than
Lakekeeper's own, as long as every type and relation the server uses is
present by name.

Tested on v0.15.3: Lakekeeper's 4.15 model plus one extra type
`datuplet_pipeline`, written to the same store and pinned as
`datuplet-4.15`.

- Lakekeeper started on it and the catalog and permissions API behaved as
  before. `migrate` logged that it skips OpenFGA.
- The extra type could inherit from project roles: a project `data_admin`
  could edit the pipeline, a project `select` holder could only view it, and
  a grant on that one pipeline made the viewer an editor of it without
  changing what the catalog allowed.
- A model missing relations is refused at start with the list of missing
  names.
- The version value has to be quoted (`"4.15"`); unquoted it is read as a
  number and Lakekeeper exits.

This is a supported form of what the fork does today. It gives a second
answer to "where would finer Datuplet permissions go later": the same store,
with a superset model, instead of a second store. The cost is the one the
fork has now, made explicit: the superset has to be rebuilt from Lakekeeper's
model for each Lakekeeper release that adds relations, or Lakekeeper will
not start.

### Upgrade with the unforked model

A v0.14.2 stack with a project, a warehouse, three grants and a table was
upgraded in place:

| Step | Result |
|---|---|
| Start v0.15.3 `serve` without `migrate` | Exits: `Database is not up to date with binary` (new in v0.15.0) |
| v0.15.3 `migrate` | Found model 4.13, wrote 4.15, pinned it. No Datuplet step involved. |
| Grants made on v0.14.2 | All still effective: editor commits and creates, viewer reads only, the run identity still owns its table |

With Datuplet's fork in the store instead, the same `migrate` would write
Lakekeeper's own 4.15 and make it the active model, which has no `editor`,
`viewer` or `datuplet_member`. Keeping the fork across this upgrade means
re-forking to 4.15 and selecting it with the new settings. This is inferred
from the migration log above and the missing-relations check; Datuplet's
fork itself was not loaded.

### Everything else repeated

| Check | v0.15.3 |
|---|---|
| Fresh install on an empty OpenFGA | Store created, model 4.15 pinned |
| Grant and revoke through the permissions API | Works; `write` is a new assignment type; no management path was removed (138 before and after) |
| Revoke to denied | Next request (revoke call 12 to 13 ms) |
| Direct tuple write into Lakekeeper's store | Effective on the next request, also when no model id is given |
| Issuer unreachable at start | Still exits |
| Leftover ownership (section 4) | Still there: after losing `create` and `write`, the run could read, write, commit to and drop the table it created |
| Datuplet integration tests with the fixture image set to v0.15.3 (`pkg/icebergjob`, `pkg/datagateway/goplane`, `pkg/datupleticeio`, tag `integration`) | 183 passed, 0 failed, 0 skipped. These run Lakekeeper with authentication off. The fixture change was not committed. |

Not tested on v0.15.3: GCS (v0.15.0 moved Lakekeeper to another GCS SDK),
Kubernetes and Helm (Datuplet pins Lakekeeper chart 0.13.0; the newest chart
is 0.16.0 and ships app 0.15.1), and the e2e suite.

One lead not followed: Lakekeeper's model notes say that deleting a
principal deletes its tuples. If that holds for a registered run identity,
deleting it at cancel would be a third clean-up for section 4.

### Does this change the recommendation

No. Option 1 holds on v0.15.3 and the upgrade test is the case it was meant
to make routine. Two refinements:

- Grant runs `create` plus `write` (or `select` for read-only runs) instead
  of `data_admin`. People with the editor role keep `data_admin`.
- If Datuplet later needs permissions on its own objects, the superset
  model in the same store is now available alongside a separate store. That
  choice can wait until the need exists.
