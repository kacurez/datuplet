# Enable Docker BuildKit for cache mounts and improved performance
export DOCKER_BUILDKIT=1

.PHONY: \
	build build-pipeline-api build-gateway \
	build-components build-components-e2e build-components-local build-component-data-generator build-operators \
	build-component-sql-transform build-component-iceberg-maintenance build-component-datuplet-query \
	engine-wasm \
	extractor-local \
	docker-build-operators docker-build-pipeline-api docker-build-pipeline-observer docker-build-app-worker docker-build-k8s \
	clean clean-go-git-cache \
	test test-authz-integration e2e e2e-k8s e2e-k8s-gcs e2e-all \
	deploy-local deploy-local-helm undeploy-local k8s-smoke \
	k8s-reload-crds k8s-rebuild-operators k8s-rebuild-services \
	k8s-retry-simple k8s-retry-duckdb k8s-retry-full \
	k8s-rebuild-retry-simple k8s-rebuild-all \
	port-forward-minio-k8s kill-port-forward-minio-k8s \
	prune-images prune-docker-cache \
	sync-component-schemas sync-appshell-schema \
	lint chart-render-check tidy all help

# =============================================================================
# Help
# =============================================================================

help: ## Show this help
	@awk 'BEGIN {FS = ":.*?## "} /^[a-zA-Z][a-zA-Z0-9_-]*:.*?## / {printf "  %-35s %s\n", $$1, $$2}' $(MAKEFILE_LIST)

# =============================================================================
# Build
# =============================================================================

BUILDINFO_PKG := github.com/datuplet/datuplet/pkg/buildinfo
LDFLAGS := -X $(BUILDINFO_PKG).Version=$(shell sed -n 's/^version: *//p' charts/datuplet/Chart.yaml) \
	-X $(BUILDINFO_PKG).Commit=$(shell git rev-parse --short HEAD 2>/dev/null || echo none) \
	-X $(BUILDINFO_PKG).Date=$(shell date -u +%Y-%m-%dT%H:%M:%SZ)

build: ## Build CLI binary (datuplet)
	go build -ldflags "$(LDFLAGS)" -o bin/datuplet ./cmd/datuplet

build-pipeline-api: ## Build pipeline-api binary
	go build -o bin/pipeline-api ./cmd/pipeline-api

build-operators: ## Build pipeline-operator binary
	go build -o bin/pipeline-operator ./cmd/pipeline-operator

# RFC 028 Part 0: builds the committed quickjs-ng-in-WASI engine artifact
# (pinned versions + build recipe: utils/docker/engine-wasm.Dockerfile). CI
# does not rebuild this — see contract-and-constraints.md "Engine ABI".
engine-wasm: ## Build pkg/appengine/embed/engine.wasm (Docker, wasi-sdk)
	docker build -f utils/docker/engine-wasm.Dockerfile -o pkg/appengine/embed .

# Build the data gateway sidecar image
build-gateway: ## Build gateway Docker image
	docker build -t datuplet/gateway:latest -f utils/docker/Dockerfile.gateway .

# Build all components (from root context)
build-components: build-gateway ## Build all component Docker images
	docker build -t datuplet/data-generator:latest -f components/data-generator/Dockerfile .
	docker build -t datuplet/sql-transform:latest -f components/sql-transform/Dockerfile .
	docker build -t datuplet/http-json-extractor:latest -f components/http-json-extractor/Dockerfile .
	docker build -t datuplet/iceberg-maintenance:latest -f components/iceberg-maintenance/Dockerfile .
	docker build -t datuplet/query-worker:latest -f utils/docker/query-worker.Dockerfile .

# E2E-only component subset: builds only the components scenarios reference.
# Keeps gateway as a build dep (sidecar is required for every run). RFC 010
# scenarios (multi-table-join) need datuplet/sql-transform too.
# RFC 022 Task 2.7: query-worker is needed for the query e2e scenarios.
# RFC 026 Task R11: data-generator is additionally tagged v0.0.1 — a second,
# STABLE tag of the same local image — so the e2e ComponentDefinition
# bootstrap (tests/e2e/framework/components_bootstrap.go) has a real stable
# version to register alongside the mutable "dev" tag, giving the
# unpinned-resolution and schema-invalid scenarios something to pin against.
build-components-e2e: build-gateway build-component-sql-transform build-component-iceberg-maintenance ## Build only the components actively used by e2e (data-generator + http-json-extractor + sql-transform + query-worker)
	docker build -t datuplet/data-generator:latest -f components/data-generator/Dockerfile .
	docker tag datuplet/data-generator:latest datuplet/data-generator:v0.0.1
	docker build -t datuplet/http-json-extractor:latest -f components/http-json-extractor/Dockerfile .
	docker build -t datuplet/query-worker:latest -f utils/docker/query-worker.Dockerfile .

build-component-sql-transform: ## Build sql-transform component image (RFC 010)
	docker build -t datuplet/sql-transform:latest -f components/sql-transform/Dockerfile .

build-component-iceberg-maintenance: ## Build iceberg-maintenance component image
	docker build -t datuplet/iceberg-maintenance:latest -f components/iceberg-maintenance/Dockerfile .

# datuplet-query (RFC 022 Task 3.1): BYO-local ad-hoc SQL binary. SEPARATE
# install from the duckdb-free root `datuplet` CLI — the root binary cannot run
# DuckDB locally; this duckdb-tagged image/binary is required for `--local`.
build-component-datuplet-query: ## Build datuplet-query image (RFC 022, BYO-local SQL)
	docker build -t datuplet/datuplet-query:latest -f utils/docker/datuplet-query.Dockerfile .

build-component-data-generator: ## Build data-generator component image
	docker build -t datuplet/data-generator:latest -f components/data-generator/Dockerfile .

# Built-in component images for a LOCAL OrbStack deploy. The datuplet chart
# ships ComponentDefinition CRs whose image is
# `<components.registry>/<name>:<components.tag>` — for production this is
# ghcr.io/kacurez + the chart's components.tag (the release version, kept in
# lockstep with COMPONENT_TAG by `make bump-version`; those tags are published
# to GHCR by the release workflow).
# deploy-local overrides components.registry=datuplet, so build the built-ins
# and tag them datuplet/<name>:$(COMPONENT_TAG) — present in the local Docker
# daemon, no GHCR pull. Runtime pull policy is IfNotPresent (the operator's
# DATUPLET_RUNTIME_PULL_POLICY, wired from image.pullPolicy), so a local tag is
# all K8s needs.
COMPONENT_TAG ?= v0.21.0

# Namespace for the k8s-* developer-loop targets (deploy-local installs
# into `datuplet`; override for e2e clusters: make k8s-reload-crds K8S_NS=datuplet-e2e).
K8S_NS ?= datuplet

# Base URL for k8s-smoke probes. Defaults to the OrbStack NodePort; release-verify
# (RFC 024 W3) overrides it to a port-forwarded address in the verify cluster.
SMOKE_URL ?= http://localhost:30081
build-components-local: build-components ## Build + tag built-in component images as datuplet/<name>:$(COMPONENT_TAG) for deploy-local
	for c in data-generator sql-transform http-json-extractor iceberg-maintenance; do \
	  docker tag datuplet/$$c:latest datuplet/$$c:$(COMPONENT_TAG); \
	done

extractor-local: ## Run http-json-extractor locally against the mock gateway (CONFIG=<component-config.json> [BUCKET=raw] [WRITE_MODE=append] [STATE_FILE=<path>] [GRPC_ADDR=localhost:50051] [HTTP_ADDR=localhost:50052]); reports rows + peak RSS (macOS /usr/bin/time -l; on Linux use `command time -v`); aborts fast (no ~20s hang) if GRPC_ADDR is already bound
ifndef CONFIG
	$(error CONFIG is required, e.g. make extractor-local CONFIG=cmd/mock-datagateway/example-nyc311.json)
endif
	go build -o bin/mock-datagateway ./cmd/mock-datagateway
	go build -C components/http-json-extractor -o $(CURDIR)/bin/http-json-extractor-local .
	@GRPC_ADDR=$(or $(GRPC_ADDR),localhost:50051); \
	HTTP_ADDR=$(or $(HTTP_ADDR),localhost:50052); \
	./bin/mock-datagateway -grpc-addr $$GRPC_ADDR -http-addr $$HTTP_ADDR -config $(CONFIG) -bucket $(or $(BUCKET),raw) \
	  $(if $(WRITE_MODE),-write-mode $(WRITE_MODE)) $(if $(STATE_FILE),-state-file $(STATE_FILE)) & \
	MOCK_PID=$$!; \
	trap "kill $$MOCK_PID 2>/dev/null" EXIT; \
	sleep 1; \
	if ! kill -0 $$MOCK_PID 2>/dev/null; then \
	  echo "extractor-local: mock-datagateway failed to start on grpc-addr=$$GRPC_ADDR (port already in use?). Retry on free ports, e.g.:" >&2; \
	  echo "  make extractor-local CONFIG=$(CONFIG) GRPC_ADDR=localhost:51051 HTTP_ADDR=localhost:51052" >&2; \
	  exit 1; \
	fi; \
	DATUPLET_GATEWAY_ADDR=$$GRPC_ADDR /usr/bin/time -l ./bin/http-json-extractor-local

docker-build-operators: ## Build pipeline-operator Docker image
	docker build -t datuplet/pipeline-operator:latest -f utils/docker/Dockerfile.pipeline-operator .

docker-build-pipeline-api: ## Build pipeline-api Docker image
	DOCKER_BUILDKIT=1 docker build -f utils/docker/Dockerfile.pipeline-api -t datuplet/pipeline-api:latest .

docker-build-pipeline-observer: ## Build pipeline-observer Docker image (RFC 015)
	DOCKER_BUILDKIT=1 docker build -f utils/docker/Dockerfile.pipeline-observer -t datuplet/pipeline-observer:latest .

docker-build-app-worker: ## Build app-worker Docker image (RFC 028 Part 3)
	DOCKER_BUILDKIT=1 docker build -f utils/docker/app-worker.Dockerfile -t datuplet/app-worker:latest .

# Build all K8s images (operators + services). RFC 025 Task 3.3: query-worker
# is included here now that queryWorker.enabled defaults to true in the chart
# — a stock deploy-local must have the image available. RFC 028 D1: app-worker
# is included for the same reason (appWorker.enabled defaults to true).
docker-build-k8s: docker-build-operators build-gateway docker-build-pipeline-api docker-build-pipeline-observer docker-build-app-worker ## Build all K8s images (operators + gateway + pipeline-api + pipeline-observer + app-worker + query-worker)
	docker build -t datuplet/query-worker:latest -f utils/docker/query-worker.Dockerfile .

# =============================================================================
# K8s UX umbrellas
# =============================================================================

# k8s-smoke — smoke against the OrbStack cluster via NodePort 30081.
# Probes /healthz, /api/v1/auth/jwks.json, and /.well-known/openid-configuration
# to confirm the cluster stack is functional end-to-end (lakekeeper OIDC
# validated by pipeline-api's JWKS). Minimal bar for "nothing is broken at
# the API layer".
k8s-smoke: ## Smoke the OrbStack cluster via NodePort 30081 (health + OIDC probes)
	@echo "=== k8s-smoke: probing NodePort :30081 ==="
	@if ! curl -fsS $(SMOKE_URL)/healthz >/dev/null 2>&1; then \
		echo "ERROR: pipeline-api not reachable at $(SMOKE_URL)"; \
		echo "  Run 'make deploy-local' first."; \
		exit 1; \
	fi
	@echo "  /healthz: OK"
	@if ! curl -fsS $(SMOKE_URL)/.well-known/openid-configuration >/dev/null 2>&1; then \
		echo "ERROR: OIDC discovery not reachable at $(SMOKE_URL)/.well-known/openid-configuration"; \
		exit 1; \
	fi
	@echo "  /.well-known/openid-configuration: OK"
	@if ! curl -fsS $(SMOKE_URL)/api/v1/auth/jwks.json >/dev/null 2>&1; then \
		echo "ERROR: JWKS not reachable at $(SMOKE_URL)/api/v1/auth/jwks.json"; \
		exit 1; \
	fi
	@echo "  /api/v1/auth/jwks.json: OK"
	@echo "OK: k8s-smoke passed (health + OIDC probes against NodePort :30081)"
	@echo "NOTE: Full pipeline smoke (trigger + storage browse) requires cluster-mode"
	@echo "  project provisioning + FGA grants. Use make e2e-k8s for full coverage."

# =============================================================================
# K8s MinIO port-forward
# =============================================================================

port-forward-minio-k8s: ## Port-forward MinIO from K8s cluster to localhost:9000
	kubectl port-forward svc/minio -n datuplet-e2e 9000:9000 &

kill-port-forward-minio-k8s: ## Kill the MinIO K8s port-forward
	-kill $(shell lsof -t -i:9000)

# =============================================================================
# Test
# =============================================================================

test: ## Run all unit tests
	go test -v ./...

test-authz-integration: ## Run the OpenFGA authz integration tests against the upstream Lakekeeper model fixture (needs Docker)
	go test -v -count=1 -tags=integration ./pkg/pipelineapi/authz/... -run 'TestOpenFGA'

e2e: e2e-k8s ## Run e2e (K8s tier — the only supported deployment surface)

e2e-k8s: docker-build-k8s build-components-e2e e2e-k8s-deploy ## Run e2e against helm-installed charts in namespace datuplet-e2e (build images + deploy + test + teardown)

# e2e-k8s-deploy: helm install + register + go test + teardown, NO image
# build. Used by the GitHub Actions e2e workflow which builds + `kind load`s
# images before invoking this target. Locally, prefer `make e2e-k8s`.
e2e-k8s-deploy: ## Deploy + test + teardown (images must already be present on the cluster nodes)
	# `helm dependency build` (unlike `update`) requires each dependency's
	# repo to be locally registered — it won't auto-fetch "unmanaged" repos.
	helm repo add cloudnative-pg https://cloudnative-pg.github.io/charts >/dev/null 2>&1 || true
	helm repo add openfga https://openfga.github.io/helm-charts >/dev/null 2>&1 || true
	helm repo add minio https://charts.min.io/ >/dev/null 2>&1 || true
	helm repo add lakekeeper https://lakekeeper.github.io/lakekeeper-charts >/dev/null 2>&1 || true
	# Refresh the Datuplet CRDs up front. Helm installs CRDs from a chart's
	# crds/ dir only on FIRST install and never upgrades them (nor removes
	# them on uninstall), so on a reused cluster (the OrbStack dev loop) a
	# CRD schema change never lands via helm alone — every pipeline apply
	# then fails strict decoding on the new fields. kubectl apply updates
	# the schema in place; a no-op on a fresh cluster the first helm install
	# would populate anyway.
	kubectl apply -f charts/datuplet/crds/
	# Install (operators → infra → datuplet → register), driven by the RFC 024
	# W1 single tested install entrypoint below. Strict order:
	#   - infra owns CNPG Postgres + MinIO + keygen (no Datuplet code)
	#   - datuplet owns the Datuplet workloads, OpenFGA and Lakekeeper. Its
	#     migration Job creates the FGA store, model and pin; the install
	#     fails unless that Job completes (--wait-for-jobs)
	#   - register.sh fails unless GET /healthz/authz reports "ready"
	./scripts/install.sh --namespace datuplet-e2e --from-source \
	  -f-operators tests/e2e/values-operators.yaml \
	  -f-infra tests/e2e/values-infra.yaml \
	  -f-app tests/e2e/values-app.yaml
	# Hermetic in-cluster HTTP fixture (RFC 024 W7 T7.4) — replaces the
	# external jsonplaceholder.typicode.com dependency so the e2e data path
	# has zero outbound network. nginx serves the committed posts.json /
	# users.json snapshots (tests/e2e/manifests/) at /posts and /users.
	kubectl -n datuplet-e2e create configmap e2e-http-fixture-data \
	  --from-file=posts.json=tests/e2e/manifests/posts.json \
	  --from-file=users.json=tests/e2e/manifests/users.json \
	  --from-file=variant-events.json=tests/e2e/manifests/variant-events.json \
	  --dry-run=client -o yaml | kubectl apply -n datuplet-e2e -f -
	kubectl apply -n datuplet-e2e -f tests/e2e/manifests/http-fixture.yaml
	kubectl -n datuplet-e2e rollout status deploy/e2e-http-fixture --timeout=60s
	# Run the suite with host-side port-forwards for the framework's
	# localhost endpoints (OpenFGA/Lakekeeper/pipeline-api/MinIO). Needed
	# on CI kind (no host port exposure); a no-op on OrbStack where the
	# NodePorts are already bound. Without this the FGA bootstrap can't
	# reach OpenFGA and every K8s scenario silently SKIPs.
	./scripts/e2e-port-forward.sh datuplet-e2e
	helm uninstall datuplet -n datuplet-e2e || true
	helm uninstall datuplet-infra -n datuplet-e2e || true
	helm uninstall datuplet-operators -n datuplet-e2e || true
	# Cluster-scoped ComponentDefinitions created by the e2e bootstrap
	# (tests/e2e/framework/components_bootstrap.go, outside helm) survive the
	# namespace delete — sweep them so they don't collide with a later
	# deploy-local install's helm ownership check.
	kubectl delete componentdefinition --all --ignore-not-found || true
	kubectl delete namespace datuplet-e2e --wait=false || true

e2e-all: e2e-k8s ## Run all e2e tiers (K8s is the only supported surface; alias for e2e-k8s)

e2e-k8s-gcs: ## Run the GCS e2e scenario against fake-gcs-server (skips when no Ready nodes)
	./tests/e2e/scenarios/gcs-pipeline-k8s/run.sh

# =============================================================================
# Deploy (OrbStack K8s)
# =============================================================================

.PHONY: deploy-local deploy-local-helm undeploy-local
deploy-local: docker-build-k8s build-components-local deploy-local-helm ## Build images + helm install all 3 charts + register.sh

# Helm-only deploy — skips image rebuild. Use this when images already exist
# in the local Docker daemon (OrbStack shares its image cache with K8s, so
# `make docker-build-k8s` once is enough; iterate on charts via this target).
# Drives scripts/install.sh (RFC 024 W1) — the single tested install path;
# tests/local/values-local-{infra,app}.yaml carry the local-dev image
# overrides (infra keygen image; app pullPolicy + components.registry) that
# used to be --set flags here.
deploy-local-helm: ## Install/upgrade all 3 charts + register.sh via scripts/install.sh (no docker build)
	./scripts/install.sh --namespace datuplet --from-source \
	  -f-infra tests/local/values-local-infra.yaml \
	  -f-app tests/local/values-local-app.yaml

# Symmetric tear-down for deploy-local-helm. Uninstalls in reverse install
# order (datuplet → infra → operators) so dependents are gone
# before their dependencies. Deletes the namespace last to clean up any
# lingering PVCs, kept Secrets (helm.sh/resource-policy: keep), and CRD
# instances. Idempotent — `-` prefix swallows "not found" errors on re-runs.
undeploy-local: ## Helm uninstall all 3 charts + delete datuplet namespace
	-helm uninstall datuplet -n datuplet
	-helm uninstall datuplet-infra -n datuplet
	-helm uninstall datuplet-operators -n datuplet
	# ComponentDefinitions are cluster-scoped — the namespace delete below does
	# NOT remove them, and a leftover set blocks the next install's helm
	# ownership check (esp. after an e2e run, which creates them programmatically
	# outside helm). Sweep them explicitly.
	-kubectl delete componentdefinition --all --ignore-not-found
	-kubectl delete namespace datuplet --wait=false

# =============================================================================
# K8s (cluster ops — OrbStack only)
# =============================================================================

k8s-reload-crds: ## Apply the chart's CRD manifests to the cluster
	@echo "Reloading CRDs from charts/datuplet/crds/ ..."
	kubectl apply --server-side --force-conflicts \
	  --field-manager=datuplet-dev -f charts/datuplet/crds/
	@echo "CRDs reloaded successfully"

k8s-rebuild-operators: docker-build-operators k8s-reload-crds ## Rebuild operator image + reload CRDs + rollout restart
	kubectl rollout restart deployment/pipeline-operator -n $(K8S_NS)
	kubectl rollout status deployment/pipeline-operator -n $(K8S_NS) --timeout=60s
	@echo "Operators rebuilt and ready!"

k8s-rebuild-services: build-gateway ## Rebuild the gateway image
	@echo "Services rebuilt!"

# Clean up pipelineruns and retry the example (with CRD reload)
k8s-retry-simple: k8s-reload-crds ## Delete all PipelineRuns + re-apply simple-http-extract.yaml
	kubectl delete pipelinerun --all -n datuplet-e2e --ignore-not-found
	kubectl delete pipeline simple-pipeline -n datuplet-e2e --ignore-not-found
	kubectl apply -f examples/pipelines/simple-http-extract.yaml

k8s-retry-duckdb: k8s-reload-crds ## Delete all PipelineRuns + re-apply etl-duckdb.yaml
	kubectl delete pipelinerun --all -n datuplet-e2e --ignore-not-found
	kubectl delete pipeline duckdb-transform -n datuplet-e2e --ignore-not-found
	kubectl apply -f examples/pipelines/etl-duckdb.yaml

# Clean up pipelineruns and retry the example (with CRD reload)
k8s-retry-full: k8s-reload-crds ## Delete all PipelineRuns + re-apply full-etl.yaml
	kubectl delete pipelinerun --all -n datuplet-e2e --ignore-not-found
	kubectl delete pipeline full-pipeline -n datuplet-e2e --ignore-not-found
	kubectl apply -f examples/pipelines/full-etl.yaml

# Rebuild operators and retry example pipeline (comprehensive)
k8s-rebuild-retry-simple: k8s-rebuild-operators k8s-retry-simple ## Rebuild operators + retry simple-pipeline (comprehensive)

# Rebuild everything (operators + services) and retry
k8s-rebuild-all: k8s-rebuild-operators k8s-rebuild-services build-components ## Rebuild all K8s images (operators + services + components)

# Clean build artifacts
clean: ## Remove build artifacts (bin/ + go clean)
	rm -rf bin/
	go clean

clean-go-git-cache: ## Free disk space (Go build/test/fuzz cache + git gc; preserves module cache)
	go clean -cache -testcache -fuzzcache
	git gc --prune=now

# Run go mod tidy across every Go module in the monorepo. Tidying root
# in isolation drifts the others — their Docker builds + e2e go test
# enforce `go mod tidy` parity and fail CI. Always tidy the whole tree.
#
# Discovers modules dynamically rather than hardcoding paths so a new
# components/*/ or sdk/*/ module doesn't silently get missed.
#
tidy: ## Run go mod tidy across every go.mod in the monorepo
	@echo "Tidying root..."
	@go mod tidy
	@# Exclude ./.claude/* so stale Claude Code worktrees (with broken
	@# replace directives pointing back at the parent repo) don't poison
	@# the tidy loop. Excluding .git / node_modules / vendor is hygiene.
	@for mod in $$(find . -name go.mod -not -path ./go.mod \
	    -not -path './.git/*' -not -path './node_modules/*' \
	    -not -path './vendor/*' -not -path './.claude/*'); do \
	  dir=$$(dirname $$mod); \
	  echo "Tidying $$dir..."; \
	  (cd $$dir && go mod tidy) || exit 1; \
	done
	@echo "✓ all modules tidy"

# RFC 027 §4.1: components/<name>/schema.json is the source of truth for
# each built-in's configSchema; the chart templates read the synced copy via
# .Files.Get (Helm can only read files inside the chart directory). CI runs
# this target then `git diff --exit-code charts/` to catch drift.
sync-component-schemas: ## Copy components/*/schema.json into the app chart
	@mkdir -p charts/datuplet/files/component-schemas
	@for f in components/*/schema.json; do \
		name=$$(basename $$(dirname $$f)); \
		cp "$$f" "charts/datuplet/files/component-schemas/$$name.json"; \
	done

# RFC 028 spec §6.4 / V0 "Shared Vega schema": pkg/appengine/vegaspec/schema.json
# (the restricted Vega-Lite subset, W2) is the source of truth; the browser
# shell vendors a byte-identical copy for client-side defense-in-depth
# validation (the server remains the authoritative gate). CI runs this target
# then `git diff --exit-code ui/appshell/vegaspec.schema.json` to catch drift;
# TestVegaSchemaInSyncWithShell (pkg/appengine/vegaspec) is the same check
# inside `go test ./...`.
sync-appshell-schema: ## Copy pkg/appengine/vegaspec/schema.json into ui/appshell/
	@cp pkg/appengine/vegaspec/schema.json ui/appshell/vegaspec.schema.json

# Static analysis and dead code detection. RFC 019 §4.10 bearer-redaction
# is enforced via Stringer methods on the owned types (S3Creds, GCSCreds,
# vendedTokenSource, refreshingTokenSource) — see pkg/catalogwriter/creds.go.
lint: chart-render-check ## Run go vet + deadcode + chart golden-render diff
	@echo "Running go vet..."
	go vet ./...
	@echo "Running deadcode analysis..."
	go run golang.org/x/tools/cmd/deadcode@latest -test ./...

# Golden renders cover everything Lakekeeper: the subchart's resources plus the
# config Secret and ServiceAccount this chart renders for it. The globs pick up
# templates a subchart upgrade adds; the rest of the chart is asserted by
# tests/charttmpl.
LAKEKEEPER_RENDER = helm template charts/datuplet \
	-s 'templates/lakekeeper/*.yaml' \
	-s 'charts/lakekeeper/templates/*.yaml' \
	-s 'charts/lakekeeper/templates/*/*.yaml' \
	--set lakekeeper.secretBackend.postgres.encryptionKeySecret=golden-render

chart-render-check: ## Diff the Lakekeeper part of helm template against golden renders in charts/datuplet/_render/
	@# LAKEKEEPER_RENDER pins encryptionKeySecret to suppress the
	@# randAlphaNum-generated Secret that would produce a different key on
	@# every run and cause false diffs.
	@$(LAKEKEEPER_RENDER) \
	  --set workloadIdentity.enabled=true \
	  --set workloadIdentity.gcpServiceAccount=test@example.iam.gserviceaccount.com \
	  --set platform.enableGcpSystemCredentials=true \
	  > /tmp/datuplet-lakekeeper-wif-on.yaml && \
	diff -u charts/datuplet/_render/wif-on.golden.yaml /tmp/datuplet-lakekeeper-wif-on.yaml \
	  || { echo "chart drift on wif-on"; exit 1; }
	@$(LAKEKEEPER_RENDER) \
	  > /tmp/datuplet-lakekeeper-wif-off.yaml && \
	diff -u charts/datuplet/_render/wif-off.golden.yaml /tmp/datuplet-lakekeeper-wif-off.yaml \
	  || { echo "chart drift on wif-off"; exit 1; }
	@echo "✓ all chart renders match golden"

# All-in-one: tidy, build, test
all: tidy build test ## Tidy + build + test (all-in-one)

# =============================================================================
# Release
# =============================================================================

.PHONY: bump-version
bump-version: ## Set version+appVersion in all three charts + component tag (make bump-version VERSION=0.8.0)
ifndef VERSION
	$(error VERSION is required, e.g. make bump-version VERSION=0.8.0)
endif
	@for c in datuplet-operators datuplet-infra datuplet; do \
	  perl -pi -e 's/^version: .*/version: $(VERSION)/; s/^appVersion: .*/appVersion: "$(VERSION)"/' charts/$$c/Chart.yaml; \
	done
	@# RFC 024 T6.3: keep the built-in component image tag in lockstep with the
	@# release version (Option A) — components.tag must stay vX.Y.Z-shaped (the
	@# ComponentDefinition stable-version CEL rule), and COMPONENT_TAG (the local
	@# build-components-local/-e2e default) must match it so deploy-local resolves.
	@perl -pi -e 's/^  tag: v[0-9]+\.[0-9]+\.[0-9]+$$/  tag: v$(VERSION)/' charts/datuplet/values.yaml
	@perl -pi -e 's/^COMPONENT_TAG \?= v[0-9]+\.[0-9]+\.[0-9]+$$/COMPONENT_TAG ?= v$(VERSION)/' Makefile
	@perl -pi -e 's/^( *helm\.sh\/chart: datuplet-)[0-9].*$$/$${1}$(VERSION)/' charts/datuplet/_render/*.golden.yaml
	@grep -H -E '^(version|appVersion):' charts/*/Chart.yaml
	@grep -H -E '^  tag: v' charts/datuplet/values.yaml
	@grep -H -E '^COMPONENT_TAG' Makefile

prune-images: ## Prune unused Docker images and system volumes
	@echo "Pruning unused Docker images..."
	docker image prune -f
	docker system prune -a --volumes
	@echo "Docker images pruned."

# BuildKit layer + cache-mount caches accumulate per builder and are NOT
# touched by `docker system prune` (the named datuplet-builder once held
# 37GB and filled the disk, causing OrbStack VM resets + kubelet image GC).
# Keeps tagged images — safe to run while a cluster uses locally-built images.
prune-docker-cache: ## Purge ALL Docker build caches (every buildx builder + dangling images; keeps tagged images)
	@echo "Docker disk usage before:"
	@docker system df
	@# `buildx ls --format` emits builder AND node rows (e.g. datuplet-builder0);
	@# dedupe, and let prune no-op on node names via `|| true`.
	@for b in $$(docker buildx ls --format '{{.Name}}' | sort -u); do \
	  echo "--- pruning buildx builder: $$b"; \
	  docker buildx prune --builder $$b --all --force || true; \
	done
	@echo "--- pruning dangling images"
	docker image prune --force
	@echo "Docker disk usage after:"
	@docker system df
