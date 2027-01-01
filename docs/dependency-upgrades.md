# Dependency Upgrades

How to take a dependency bump (Renovate PR or manual). Mechanical
validation = CI (unit + helm lint + e2e). This page is the judgment
checklist per dependency — what CI cannot see.

## Lakekeeper (charts/datuplet, dep `lakekeeper`)
1. Read the upstream release notes for: Iceberg REST API changes, authz
   (OpenFGA) model/config changes, STS/vended-credentials behavior, chart
   value renames.
2. Re-check the three datuplet touchpoints compile-and-pass against it:
   - `pkg/datagateway/lakekeeper/` (resolver: table create/load + vended creds)
   - `pkg/catalogwriter/` (REST client + VendedCreds)
   - `pkg/pipelineapi/storage/catalog_proxy.go` (catalog proxy)
3. Follow "Lakekeeper upgrades" below for the authorization model.
4. Gate: `make e2e-k8s` (full suite exercises catalog + STS + authz paths).

### Lakekeeper upgrades

Lakekeeper installs and migrates its own authorization model; Datuplet ships
none. `fgaModel.version` (`charts/datuplet/values.yaml`) names the model
version a Datuplet release is tested with.

1. Upgrade Lakekeeper first (the `lakekeeper` image tag or subchart). pipeline-api
   keeps working on the older model id. Until step 3, cleanup sweeps only the object types of
   that older model.
2. Check the release notes for removed or renamed relations against
   `authz.RequiredRelations` (`pkg/pipelineapi/authz/resolve.go`).
3. Release Datuplet naming the new model version. A release that names a
   version Lakekeeper has not installed answers 503 until it has.

Move together: `lakekeeper.catalog.image.tag` in `charts/datuplet/values.yaml`,
`fgaModel.version` (also `tests/e2e/values-datuplet.yaml` and the default in
`tests/e2e/framework/bootstrap.go`), and the fixture images in the
`integration` tests (`grep -rn lakekeeper/catalog: --include='*_test.go'`).

## iceberg-go / arrow-go (root, `components/queryengine`, `tests/e2e`)
1. Pinned at iceberg-go v0.7.0 with arrow-go v18.8.0 (MVS pulls the arrow-go
   floor); keep every module that imports iceberg-go on the same version
   (`make tidy` covers all modules).
2. Re-check the touchpoints: `pkg/datagateway/goplane/` (write path:
   pqarrow + `io.LoadFS` upload; read path: `Scan.PlanFiles` / `ReadTasks`),
   `pkg/icebergjob/` (`AddFiles` / `ReplaceDataFiles`), `pkg/catalogwriter/`,
   `pkg/datupleticeio/` (`gs://` factory) and `pkg/datagateway/lakekeeper/`.
3. The raw-read eligibility rule depends on iceberg-go's task splitting
   (`read.split.target-size`), delete-file matching and name-mapping
   behaviour; the known v0.7.0 quirks are listed in known-limitations.md.
   Re-run the `integration`-tagged goplane tests after a bump.
4. Gate: `go test -tags=integration ./pkg/datagateway/goplane/...
   ./pkg/datupleticeio/...` + `make e2e-k8s`.

## OpenFGA (charts/datuplet, dep `openfga`)
1. Diff the chart's values surface (datastore config keys have moved
   between chart minors before).
2. The authorization model is Lakekeeper's, pinned by id; an engine bump does
   not change it.
3. Gate: the `integration`-tagged `./pkg/pipelineapi/authz/...` tests + e2e.
4. Current pins: OpenFGA v1.22.1 (chart 0.3.19). The `pkg/pipelineapi/authz` integration test image (`openfga_integration_test.go`) is pinned by hand to the same engine version.

## MinIO and Postgres (charts/datuplet-dev, dep `minio`, `postgres.image`)
1. Development/e2e only; production brings its own. Diff root-credential and
   persistence value names; `tests/e2e/values-dev.yaml` pins
   rootUser/rootPassword for the framework. A Postgres major bump changes the
   data directory: delete the PVC.
2. Gate: e2e.

## Third-party chart dependencies
`charts/datuplet` and `charts/datuplet-dev` commit a `Chart.lock`; after a
version bump run `helm dependency update` for the chart and commit it. Run
`make lint` for the golden renders of the Lakekeeper part.

## Helper images (chart values: kubectl helper = alpine/k8s)
1. Bumps arrive via the Renovate custom regex manager, which scans
   `charts/*/values.yaml` for the `kubectl:` keys and inline
   `image: alpine/k8s:...` lines (both in `charts/datuplet/values.yaml`).
   The kubectl toolbox minor should stay within one minor of the cluster
   versions we target (K8s 1.28+).
2. Gate: e2e (the values-driven hook Jobs use these images).

## Go modules / Dockerfile bases / GitHub Actions
Grouped weekly Renovate PRs; `make tidy` discipline applies (multi-module
repo). Gate: PR suite + e2e.

- DuckDB (duckdb-go/v2): since 2.0 the static libraries resolve from the `go.duckdb.org/libduckdb/*` module path; a GOPROXY allowlist must include it. Bump `components/sql-transform`, `components/queryengine` and `utils/docker/install-duckdb-ext` together, PR CI's DuckDB module job runs both modules' unit tests, but the warmed lockdown probes skip there, so also run `CGO_ENABLED=1 QE_REQUIRE_WARMED=1 go test -tags duckdb_arrow -count=1 -v ./...` in `components/queryengine` locally and confirm zero `--- SKIP` lines (`scripts/verify-versions.sh` enforces that the three pins match), and let the images' `verify` stage prove the baked extensions still load offline.
