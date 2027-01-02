# Contributing to Datuplet

Contributor's guide. Users deploying Datuplet should start at
[README.md](README.md) and [docs/install.md](docs/install.md).

Datuplet is **experimental**. APIs, CRD shapes, and chart values may change
between 0.x releases.

## Project overview

Datuplet is a streaming ETL platform for pipelines with limited local disk.
Components process data in chunks via Apache Iceberg on object storage
(MinIO / S3 / GCS). A **Data Gateway sidecar** handles all storage I/O on
behalf of each component, so component SDKs stay ~300 LOC per language. The
gateway's data plane (`pkg/datagateway/goplane`) is pure Go on arrow-go
`pqarrow` and iceberg-go v0.7.0: writes encode Parquet and stream it to
storage, reads plan the Iceberg snapshot and serve each data file raw or
decoded.

**Key architectural principle:** storage paths flow through the system as
**opaque strings**. Lakekeeper allocates the per-table data prefix; the
Data Gateway passes whatever URL it gets back verbatim; only the data plane
(`goplane` and iceberg-go IO) interprets URLs.

Primary languages: Go (backend, operators, CLI), YAML (K8s manifests),
Shell (automation). TypeScript only in
the browser UI.

## Commands

`make help` lists every target. The ones that matter day to day:

| Task | Command |
|------|---------|
| Build binaries | `make build` (→ `bin/datuplet`), `make build-pipeline-api`, `make build-operators` |
| Unit tests | `make test` (`go test -v ./...`) |
| One test | `go test ./pkg/datagateway/ -run TestName -v` |
| Lint | `make lint` — `go vet` + `deadcode` + Lakekeeper golden-render diff |
| Tidy all modules | `make tidy` (never a bare `go mod tidy`; see Non-obvious conventions) |
| Schema sync | `make sync-component-schemas`, `make sync-appshell-schema` (both CI drift-checked) |
| Full e2e | `make e2e-k8s` — build images, helm-install into `datuplet-e2e`, run suite, tear down |
| Release prep | `make bump-version VERSION=X.Y.Z` (maintainer only) |

Test gates — `go test ./...` must stay green on a bare machine:

- DB-backed tests under `pkg/pipelineapi/{apps,auth,db,http,k8s,store}` skip
  unless `TEST_DATABASE_URL` points at a Postgres, e.g.
  `postgres://postgres:test@localhost:55432/test?sslmode=disable`. No CI
  workflow sets `TEST_DATABASE_URL`, so these tests run only where a Postgres
  is provided.
- `//go:build integration` tests need Docker (testcontainers). CI runs
  `go test -tags=integration ./pkg/datagateway/goplane/... ./pkg/icebergjob/... ./pkg/datupleticeio/... ./pkg/pipelineapi/authz/... ./pkg/pipelineapi/preview/...`
  (Postgres + Lakekeeper + RustFS fixtures, OpenFGA).
- `tests/charttmpl` renders `charts/datuplet` and skips until its subcharts
  are built: `helm dependency build charts/datuplet` (CI does, and fails
  without them).
- The e2e suite (`tests/e2e/`, its own module) gates on `E2E_K8S=1`; without
  it every scenario SKIPs. `E2E_REQUIRE=1` turns a bootstrap failure into a
  hard fail. Assertions shell out to the `duckdb` CLI — a missing binary once
  produced fake-green CI, so check `duckdb --version` first.
  `make e2e-k8s-deploy` skips the image build when images are already on the
  cluster. `scripts/e2e-port-forward.sh <ns>` is what actually runs the suite
  (sets `E2E_K8S=1` + the three `DATUPLET_*_URL`s, then `go test ./...`);
  copy that invocation and add `-run TestName` to rerun one scenario against
  a deployed e2e stack.

OrbStack dev loop (namespace `datuplet`; `K8S_NS=datuplet-e2e` retargets):

- `make deploy-local` builds every image, installs `datuplet-dev` and
  `datuplet`, and runs `scripts/register.sh`; `make deploy-local-helm` skips the image build;
  `make undeploy-local` removes it all.
- After code changes: `make k8s-rebuild-services` (gateway image),
  `make k8s-rebuild-operators` (operator image + CRDs + rollout restart),
  `make k8s-rebuild-all`. After a CRD change always `make k8s-reload-crds`
  — helm installs CRDs on first install only and never upgrades them.
- `make k8s-retry-simple|k8s-retry-duckdb|k8s-retry-full` delete all
  PipelineRuns and re-run an example pipeline; `make k8s-smoke` probes
  health + OIDC via NodePort 30081.
- Component work without a cluster:
  `make extractor-local CONFIG=cmd/mock-datagateway/example-nyc311.json`
  runs http-json-extractor against `cmd/mock-datagateway` and reports rows +
  peak RSS.
- `make engine-wasm` rebuilds the committed `pkg/appengine/embed/engine.wasm`.

## CI contract

`.github/workflows/pr.yml` runs on every PR and push to `main`:

1. `go vet ./...`, `go test -count=1 ./...`, then the `integration`-tagged
   goplane/datupleticeio/authz/preview tests.
2. `helm dependency build` + `helm lint` + `helm template`, once per chart.
3. `scripts/verify-versions.sh` — chart versions and component tag in sync.
4. `make sync-component-schemas` + `git diff --exit-code` on the chart copies.
5. `make sync-appshell-schema` + `git diff --exit-code ui/appshell/vegaspec.schema.json`.
6. `duckdb-modules` — `go test -tags duckdb_arrow` for `components/queryengine`
   and `components/sql-transform` (warmed lockdown probes skip in CI).
7. `ui-unit` — `node --test ui/product/lib/*.test.mjs` (Node 22).

Not in PR CI, so run them yourself before a PR: `deadcode` and the chart
golden-render diff (both only in `make lint`). The e2e suite runs in `e2e.yml`
on the same triggers; `release*.yml` is maintainer territory.

## Working style

- Sketch a 2-3 bullet plan before non-trivial changes; explore with
  `grep` / `find`, don't guess at paths.
- One logical commit per task. `go build ./... && go test ./...` (or at
  least the touched package) before every commit; `make lint` before opening
  a PR (CI runs vet + test only, not `deadcode`).
- Keep diffs minimal — no scope creep, no premature abstraction, no
  comments that restate the code.
- Chart/operator/controller changes need `make e2e-k8s` against an
  OrbStack cluster too — unit tests don't catch deployment-behaviour bugs.

## Branch + release discipline

- All work lands via PR off a feature branch. Never push directly to `main`.
- **Agents must never `git push origin main` or `git tag`.** Push the
  feature branch, open a draft PR with `gh pr create --draft`, mention
  the PR number in the response. The maintainer reviews, merges, and cuts
  release tags (`v0.x.y`) — the tag triggers the release workflow.
  Release prep: `make bump-version VERSION=X.Y.Z` → commit → tag `vX.Y.Z`
  (the release workflow fails on tag/chart-version mismatch, and charts
  publish exactly as committed).
- Applies to partial-progress checkpoints too: land via PR, not direct push.

## Code reviews + plan workflow

- **[REVIEW.md](REVIEW.md) steers every review** — human, local
  `/code-review`, or Codex: failure modes per area, paths to skip,
  Important/Nit/Pre-existing labels, the three-round cap, and the risk
  tiers that decide how much checking a PR gets before merge.
- **Codex is the reviewer** for every review gate — per-task and the final
  whole-branch gate — never a generic Claude subagent. Run it in-session via
  the codex plugin's companion runner (the `codex:codex-cli-runtime` skill
  has the call); give it the task brief, the implementer's report and a diff.
- **Findings are presented, not auto-fixed.** On Critical/Important findings
  stop and show them to the maintainer; no fix is dispatched without
  approval, and Codex re-reviews after approved fixes. A clean review
  proceeds without a check-in; Minors go to a ledger rolled up at the final
  gate. The final gate runs before `git push` / `gh pr create`.
- **Specs and plans are committed** under `docs/superpowers/specs/` and
  `docs/superpowers/plans/` as `YYYY-MM-DD-<slug>.md` (brainstorm → spec →
  plan). Plan execution is subagent-driven — one task per subagent, Codex
  review after each — on one feature branch ending in one draft PR, and it
  starts only on the maintainer's explicit go.

## Documentation pointers

- User-facing entries: [README.md](README.md), [docs/install.md](docs/install.md),
  [docs/quickstart-kind.md](docs/quickstart-kind.md),
  [docs/quickstart-gke.md](docs/quickstart-gke.md).
- Reference: [docs/architecture.md](docs/architecture.md),
  [docs/pipeline-api.md](docs/pipeline-api.md),
  [docs/auth-flow.md](docs/auth-flow.md),
  [docs/warehouse-setup.md](docs/warehouse-setup.md).
- Upgrade discipline: [docs/postgres-migrations.md](docs/postgres-migrations.md).
- Dependency bumps, Lakekeeper upgrades included: [docs/dependency-upgrades.md](docs/dependency-upgrades.md).
- Honesty list: [docs/known-limitations.md](docs/known-limitations.md).
- Operating + debugging: [docs/agent-quickstart.md](docs/agent-quickstart.md)
  (the CLI agent loop, written for scripts and agents),
  [docs/troubleshooting.md](docs/troubleshooting.md).
- Feature docs: [docs/secrets.md](docs/secrets.md),
  [docs/user-apps.md](docs/user-apps.md) (RFC 028),
  [docs/ad-hoc-query.md](docs/ad-hoc-query.md),
  [docs/incremental.md](docs/incremental.md) (window reads, write modes),
  [docs/pipeline-patterns.md](docs/pipeline-patterns.md) (which modes to combine).
- Project skills (committed in `.claude/skills/`): `datuplet-operator` for
  building, running and debugging pipelines from the CLI, and
  `datuplet-component-author` for adding a new component — use the skill
  rather than hand-rolling either.
- Proto definitions: `api/proto/`; main service is
  `api/proto/gateway/v2/gateway.proto`. Generated Go is checked in alongside.

## Non-obvious conventions

These are conventions a new contributor wouldn't infer from the code:

- **Never use `filepath.Join` or `path.Join` for storage paths** — they
  corrupt URLs (e.g., `s3://bucket` becomes `s3:/bucket`). Use the
  package-local `joinStoragePath()` helper (defined in
  `pkg/datagateway/server_v2.go`); `pkg/datagateway/goplane` concatenates the
  lakekeeper-allocated data prefix with the file name.
- **`pkg/lib/datalake/` is metadata-only fallback I/O** (Read / Write / List),
  used by the pipeline-api storage walker fallback. **`pkg/datagateway/goplane/`**
  is the full data plane (Parquet encode + streamed upload, snapshot planning,
  raw/decoded reads). Don't confuse the two.
- **The Go writer outputs Parquet only** (`pqarrow`, ZSTD). The read path
  serves a data file raw (its bytes are the `FORMAT_PARQUET` chunk) only when
  Iceberg semantics would not change it (no deletes, current schema, same
  field ids); otherwise iceberg-go decodes it. Other formats on read go
  through the `pkg/datagateway/format/` adapters.
- **Exit code contract**: `0=Succeeded`, `1=FailedUser`, `>=20=FailedApplication`.
  Status messages use the `DUPLET_STATUS_MESSAGE:` prefix in stdout.
- **CRD manifests are manually maintained** in `charts/datuplet/crds/`
  — not auto-generated. CRD type changes require updating `DeepCopyInto`
  for pointer fields.
- **`UseSSL` and `UsePathStyle`** are independent storage-credential
  concerns — never infer one from the other.
- **Secret references use `$[name]`** (whole-scalar only) inside
  `component.config`. Secrets are stored in a managed per-project Secret
  named `datuplet-project-secrets` (written via the project secrets API/UI).
  The Data Gateway sidecar resolves `$[name]` values at boot from the
  per-run snapshot Secret mounted at `/var/run/secrets/datuplet/`.
- **Run-token references** use `PipelineRun.spec.runTokenRef.name`. The
  named Secret carries a `token` key projected at
  `/var/run/secrets/datuplet-runtoken/token` **on the gateway sidecar
  only**, never on the component container. Pod hardening is unconditional:
  `automountServiceAccountToken: false` on every Pod; the component
  container drops all Linux capabilities and runs with
  `seccompProfile: RuntimeDefault`.
- **K8s is the only supported deployment surface.** No local-file mode,
  no docker-compose. A new feature is complete when it works on K8s:
  update CRD types in `pkg/k8s/api/v1/`, update controllers in
  `pkg/k8s/controllers/`, update CRD manifests in
  `charts/datuplet/crds/`, and exercise via the pipeline-api REST
  handlers.
- **Lakekeeper is the catalog of record.** Data Gateway calls lakekeeper
  for table create/load + STS-vended credentials
  (`pkg/datagateway/lakekeeper/`); the Data Gateway's inline commit pool
  posts metadata commits to lakekeeper REST via the `pkg/icebergjob/`
  library (RFC 021); pipeline-api's `/api/v1/storage`
  handlers proxy lakekeeper via a service-account JWT
  (`pkg/pipelineapi/storage/catalog_proxy.go`) when
  `DATUPLET_LAKEKEEPER_URL` is set, falling back to a directory walker
  for tests + local-mode-without-lakekeeper.
- **Commits are inline in the Data Gateway; there is no files.json.** The
  per-table `files.json` breadcrumb and `_schema-*`/`_manifest-*` files were
  removed with the Go data plane. Nothing is committed before the session
  `Commit` RPC. `CloseWriter` only closes the goplane writer and records its
  files; `Commit` ends the session for writes, fails without committing anything
  unless every writer was closed and lost no chunk, has pipeline-api store the
  intent (`pkg/commitproto`: begin at boot, prepare, commits, complete), and then
  makes one commit per physical table, with the files of all its writers, from the
  intent alone. A prepared intent is final: a later gateway that gets it from
  begin carries it out first (`recoverIntent`), a commit that can never be made is
  blocked for an operator, and a run commits a component at most once
  (`sdk.ErrAlreadyCommitted`, exit 0). The commit pool
  (`pkg/datagateway/commit_pool.go`) runs them through
  `icebergjob.CommitTableFiles`: 409-conflict retry, the intent's commit key in
  the snapshot summary. `append` uses `txn.AddFiles`; `replace` (the default)
  `txn.ReplaceDataFiles`, or `txn.ReplaceFiles` when the table has delete
  files; `replace_partitions` `txn.ReplaceFiles` on the partitions of the new
  files. Partitioned tables (spec from `partitionBy` on create; `replace` changes
  an existing table's in its commit, `icebergjob.Layout`; other modes refuse a
  mismatch) get one file per partition tuple and commit with explicit
  tuples via `txn.AddDataFiles` / `txn.ReplaceFiles`. Zero rows: `replace`
  empties the table, the other modes commit nothing. There is no atomicity
  across tables.
- **Per-run JWT**: pipeline-api mints **one RS256 JWT per run** via
  `tokens.MintRunToken`. Audience is `datuplet-catalog` (lakekeeper). The
  gateway also authenticates to pipeline-api's commit protocol with it. The
  K8s run-token Secret carries a single `token` key.
- **Cancellation is OpenFGA tuple deletion** (not a denylist). Cancel revokes
  the run's recorded grants and sweeps every tuple it holds first
  (`authz.RevokeSubject`) so the blast radius is ≤15 s (the STS-credential
  renewal cadence). The reaper is the completion path and does the final sweep
  once pods are gone plus a 2 min grace; only then is the `run_tuples` row
  dropped. The pipeline-api cancel path also patches `datuplet.io/cancel=true`
  on every component pod; the Data Gateway watches the downward-API annotation
  file and exits cleanly.
- **Browser UI** lives at `ui/product/` (vanilla ES modules, no build step).
  Pipeline-api serves it at `/ui/*` when `PIPELINE_API_UI_DIR` is set; the
  K8s Deployment sets this to `/app/ui/product`. On 401 the fetch wrapper
  redirects to `/ui/login`. Includes a registry-driven component catalog
  (`/ui/components`) and a form-first pipeline builder (`/ui/pipelines/:name`,
  RFC 027 §6) over the full stored PipelineDoc, with a two-way `[Form | YAML]`
  mode toggle (both directions parse/serialize the same in-memory doc — not a
  one-way emitter); `$[key]` secret + storage-catalog pickers; unrendered
  subtrees (notably `resources`) ride along untouched (hidden-subtree
  preservation).
- **Pipeline config is envelope-free (RFC 027).** No `apiVersion`/`kind`/
  `metadata` — a PipelineDoc is `{name, description, gateway, stages}` at the
  top level (`pkg/pipeline/config.Pipeline`). The legacy Kubernetes-CR
  envelope is rejected outright (POC greenfield, no migration shim); the
  `Pipeline`/`PipelineRun` CRDs and operator contract are unchanged — only the
  user-facing authoring format changed. `docs/pipeline-api.md` documents the
  format and the `PUT`/`GET`/`validate` API contracts.
- **One I/O model.** `inputs` and `outputs` are flat lists of entries
  (`table: <bucket>.<table>` or `bucket:`), defined once in
  `pkg/pipeline/iospec` and used by the document, the CRD and the gateway
  config. All three parse strictly. The Data Gateway refuses tables no entry
  covers, and the default write mode is `replace`.
- **Component config schemas are authored files, not chart blobs
  (RFC 027).** Each component's config shape lives at
  `components/<name>/schema.json` (JSON Schema draft 2020-12), next to the
  parser it validates against, and is synced into
  `charts/datuplet/files/component-schemas/<name>.json` via
  `make sync-component-schemas` (CI enforces no drift). Schemas must stay
  within the "Form Subset" — no `oneOf`/`anyOf`/`allOf`/`not`/`$ref`/`$defs`/
  `if`/`then`/`else`/`patternProperties`/`const` — so the UI can render them
  as a form, never falling back to a raw JSON editor; `pkg/pipeline/schemalint`
  enforces this plus mandatory `description`s and the five `x-datuplet-*`
  annotations (`x-datuplet-secret`, `x-datuplet-multiline`,
  `x-datuplet-advanced`, `x-datuplet-doc`, `x-datuplet-produces` — root only).
  See `docs/components.md`.
- **`pipeline-observer` runs in its own Deployment** (single replica,
  single-writer to the `runs` table). Pipeline-api defaults to 2 replicas
  (HTTP-only). The 24h reaper lives in a separate CronJob with a narrower
  ServiceAccount.
- **Storage UI security**: strict identifier validation,
  canonical-containment check, symlink rejection, no SQL surface, ≤100
  rows / 1 MiB preview cap. Exact regex in `pkg/pipelineapi/storage/`.
- **Fine-grained authz via OpenFGA**: people roles admin/editor/viewer are
  `project_admin`/`data_admin`/`select` on the project; a member holds
  `data_admin`, `select` or `security_admin`. Synthetic run identities are
  `user:oidc~<run-uuid>`; trigger grants `create` + `write` (read-only:
  `select`) on the run's warehouse, previews the same, apps get `select` on the
  project. Each run gets one RS256 JWT (`aud=datuplet-catalog`, 24h).
  Interactive storage browse uses 60-second impersonation JWTs
  (`tokens.MintImpersonation`).
- **JWT-driven warehouse routing**: Data Gateway sidecars validate the
  mounted run-token JWT against pipeline-api's JWKS at boot. The validator checks signature (RS256 only), `iss=datuplet-api`,
  `aud=datuplet-catalog`, exp/nbf with ±60 s skew, `token_kind=run`,
  required non-empty `project_id`/`warehouse`/`run_id`/`sub`,
  `sub == run_id`, and `run_id == $RUN_ID` (Secret-swap defence). On any
  failure, the binary fails fast at boot.
- **Zero long-lived storage credentials at runtime — for S3 and GCS.**
  Lakekeeper holds warehouse credentials; all runtime access uses
  lakekeeper-vended STS (S3) / OAuth-bearer (GCS) credentials. The
  `pipeline-api admin lakekeeper-bootstrap` subcommand registers
  credentials once per warehouse, then never reads them again. For GCS,
  both `--gcs-credential-type=system-identity` (Workload Identity
  Federation; default) and `--gcs-credential-type=service-account-key`
  are first-class.
- **`pkg/datupleticeio/`** centralizes Datuplet's iceberg-go IO scheme
  registrations. It overrides iceberg-go's default `gs://` factory with
  one that consumes `gcs.oauth2.token` from props and wraps it in a
  refreshing `oauth2.TokenSource`. Every binary that calls into
  iceberg-go must blank-import this package — registration is
  load-bearing at process init time. See RFC 019 §4.5.
- **Bearer-credential redaction (RFC 019 §4.10)** is enforced via
  `String()` Stringer methods on `pkg/catalogwriter.{S3Creds, GCSCreds}`
  and the `*vendedTokenSource` / `*refreshingTokenSource` types. They
  redact secret fields under `%v` / `%+v` / `%s`. `%#v` deliberately
  bypasses Stringer — reviewers catch that one.
- **`sql-transform` component**: runs user SQL inside an embedded DuckDB
  engine and is **credentials-clean** — it never holds S3, GCS, or
  lakekeeper credentials. Inputs arrive from Data Gateway as parquet chunks
  over its HTTP read endpoint, are streamed to local temp files and exposed to
  user SQL as `read_parquet` views (bounded RAM; a one-shot stream cannot be
  scanned twice). Outputs run `COPY <name> TO '<staged>.parquet'` and stream
  the file back via the SDK.
- **Authorization model is Lakekeeper's**: Datuplet ships and uploads none;
  `lakekeeper migrate` installs it (4.15 for v0.15.3). `fgaModel.version` in
  `charts/datuplet/values.yaml` names the version the release is tested with.
  Relation names live in `pkg/pipelineapi/authz/types.go`, and any new one
  must be added to `authz.RequiredRelations`. pipeline-api starts without the
  model, answers 503 on authorized routes until it resolves it
  (`GET /healthz/authz`), and never crashes on a wrong version.
- **Postgres and the object store are prerequisites.** `charts/datuplet`
  installs neither. Each Postgres consumer reads one Secret, key `uri`, a full
  connection URL: `datuplet-pg-pipeline-api`, `datuplet-pg-openfga`,
  `datuplet-pg-lakekeeper`; the chart never assembles a URL or sets `sslmode`.
  The Lakekeeper subchart gets its Secret names from `global.datuplet.*`,
  the only parent values its `tpl`-rendered `catalog.extraEnv` can see.
  `charts/datuplet-dev` (development only) supplies all of it, plus
  `values-for-datuplet.yaml` with the egress rules the main chart needs.
- **OpenFGA and Lakekeeper can be external**: `openfga.enabled` /
  `lakekeeper.enabled` = false plus `external.*`. An external Lakekeeper needs
  an external OpenFGA. `templates/validate.yaml` refuses every other
  combination; templates take the URLs from the `datuplet.openfgaHttpUrl`,
  `openfgaGrpcUrl` and `lakekeeperUrl` helpers, never a Service name.
- **Install hooks of `charts/datuplet`**, by weight: RBAC (-10),
  `prerequisite-check` (-5), `keygen` (0), `pipeline-api-migrate` (5). keygen
  creates `signing-key`, `datuplet-app-worker` and, with bundled OpenFGA,
  `openfga-api-key`, and never overwrites an existing Secret.
- **`pkg/appengine/embed/engine.wasm` is a committed build artifact**,
  produced by `make engine-wasm` (`utils/docker/engine-wasm.Dockerfile`,
  wasi-sdk) — not built by `go build` or CI. Regenerate and commit it
  whenever the QuickJS host/guest shim changes; a stale binary silently
  serves old engine behavior. **app-worker holds zero storage credentials**:
  `pkg/appworker/` never talks to S3/GCS/lakekeeper directly — the only host
  capability a render gets is `datuplet.query(...)`, forwarded to
  pipeline-api's query route under a per-render `token_kind="app"`
  impersonation JWT (RFC 028 §5.4, `tokens.MintAppToken`). **Shared
  service-token wiring**: the `datuplet-app-worker` Secret (generated once by
  the `datuplet` chart's keygen hook; `datuplet.appWorkerSecret` helper)
  carries two keys — `service-token` (the SAME value mounted into both
  app-worker's `DATUPLET_APPWORKER_SERVICE_TOKEN_FILE` and pipeline-api's
  `DATUPLET_APPS_INTERNAL_TOKEN_FILE`, authenticating app-worker's calls to
  pipeline-api's `/internal/v1/*` routes) and `cookie-hmac-key` (app-worker
  only, signs viewer session cookies).
- **Monorepo `go mod tidy`**: the repo has multiple Go modules
  (`./`, `tests/e2e/`, `components/*/`, `sdk/go/`, `sdk/go/arrow/`,
  `utils/docker/install-duckdb-ext/`).
  Tidying root in isolation drifts the others —
  their Docker builds + e2e enforce parity and fail CI. Always run
  `make tidy` (covers every module).

## Key directories

| Directory | Purpose |
|-----------|---------|
| `pkg/pipeline/config/` | Envelope-free PipelineDoc parser (shared by operator + pipeline-api; RFC 027). |
| `pkg/pipeline/iospec/` | Input/output entry types, validation and name resolution (document, CRD, gateway config). |
| `pkg/pipeline/schemalint/` | Form-Subset linter for `components/*/schema.json` (RFC 027). |
| `pkg/datagateway/` | Data Gateway service (format conversion, commit pool, `DataPlane` interface). |
| `pkg/datagateway/goplane/` | Pure-Go data plane: pqarrow writer with streamed upload, iceberg-go read planning (raw / decoded). |
| `pkg/datagateway/lakekeeper/` | Data Gateway's lakekeeper resolver. |
| `pkg/datupleticeio/` | iceberg-go `gs://` IO factory override (vended OAuth tokens). |
| `pkg/icebergjob/` | Shared iceberg-commit library (`CommitTableFiles` / `CommitTable`); used by the DG commit pool. |
| `pkg/commitproto/` | Commit protocol between the Data Gateway and pipeline-api (begin / prepare / complete / block): JSON shapes, strict decoding, commit keys. |
| `pkg/gatewaylimits/` | Names, ranges and parsers of the gateway limits an operator sets; used by the gateway, pipeline-operator (passes them to the sidecar) and pipeline-api (ceilings in validation). |
| `pkg/catalogwriter/` | Shared lakekeeper REST client + VendedCreds. |
| `pkg/k8s/api/v1/` | CRD types (Pipeline, PipelineRun). |
| `pkg/k8s/controllers/` | PipelineRun controller; builds per-stage component Jobs. |
| `cmd/pipeline-operator/` | Operator binary. |
| `cmd/pipeline-observer/` | Standalone informer; mirrors PipelineRun status to DB. |
| `cmd/pipeline-api/` | HTTP server + admin subcommands. |
| `cmd/gateway/` | Data Gateway sidecar binary (image entrypoint `gateway`). |
| `cmd/datuplet/` | CLI (`login`, `pipeline`, `trigger`, `runs`, `components`, `storage`, `query`, `apps`); `docs/agent-quickstart.md` is built on it. |
| `cmd/app-worker/` | app-worker binary (RFC 028). |
| `cmd/mock-datagateway/` | In-process fake gateway for `make extractor-local`; example configs alongside. |
| `pkg/pipelineapi/` | HTTP handlers, auth, authz, runbackend, store, storage UI. |
| `pkg/appengine/` | WASM render engine — wazero host + QuickJS guest (`embed/engine.wasm`), OutputDoc/Vega-Lite-subset schema validation (RFC 028). |
| `pkg/appworker/` | app-worker HTTP service: viewer/platform auth, render dispatch via `pkg/appengine`, render logs, rate limits (RFC 028). |
| `pkg/lib/datalake/` | Metadata-only fallback I/O. NOT the data plane. |
| `sdk/go/` | Thin Go SDK (~200 LOC). |
| `components/` | The three built-ins (`data-generator`, `http-json-extractor`, `sql-transform`) plus `queryengine` (the DuckDB engine behind query-worker and `datuplet-query`, not a pipeline component). |
| `ui/product/` | Browser SPA (vanilla ES modules). |
| `ui/appshell/` | Viewer-facing shell app-worker serves alongside a render (OutputDoc → DOM, Vega-Lite embed, DOMPurify/marked) — distinct from `ui/product/`'s author-facing SPA (RFC 028). |
| `charts/` | Two Helm charts: `datuplet` (OpenFGA and Lakekeeper are its subcharts) and `datuplet-dev`, a development-only Postgres + RustFS object store installed before it. |
| `utils/docker/` | Dockerfiles for all services. |
| `examples/pipelines/` | Example PipelineDocs, envelope-free (CI-guarded; RFC 027). |
| `scripts/` | `install.sh` / `upgrade.sh` (the single install path), `register.sh`, `verify-versions.sh` (CI), `e2e-port-forward.sh`. |
| `tests/e2e/` | K8s e2e suite (own module); `framework/` bootstraps ComponentDefinitions + FGA, `manifests/` is the hermetic HTTP fixture. |
| `charts/datuplet/_render/` | Golden `helm template` outputs diffed by `make chart-render-check`. |
| `docs/superpowers/` | Committed design specs + implementation plans (see Code reviews + plan workflow). |
