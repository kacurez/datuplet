# Quickstart — kind (local laptop)

Install Datuplet on a local kind cluster in about 10 minutes. The development
bundle (`datuplet-dev`) provides a throwaway Postgres and a RustFS object store
as the warehouse; no cloud account is required.

---

## Prerequisites

- [`kind`](https://kind.sigs.k8s.io/) v0.20+
- [`helm`](https://helm.sh/) 3.14+
- [`kubectl`](https://kubernetes.io/docs/tasks/tools/) configured (will point at
  the kind cluster after creation)
- Docker running locally

---

## 1. Create a kind cluster

The node-port mapping exposes the pipeline-api UI on `http://localhost:8080/ui/`.

```bash
kind create cluster --name datuplet --config - <<'EOF'
kind: Cluster
apiVersion: kind.x-k8s.io/v1alpha4
nodes:
  - role: control-plane
    extraPortMappings:
      - containerPort: 30081
        hostPort: 8080
        protocol: TCP
EOF
```

Verify the cluster is up:

```bash
kubectl cluster-info --context kind-datuplet
```

---

## 2. Clone the repo

```bash
git clone https://github.com/kacurez/datuplet
cd datuplet
```

You can install from the Helm repo using:

```bash
helm repo add datuplet https://kacurez.github.io/datuplet
```

Or use the path-based commands below for development:

---

## 3. Build images, load them into kind, and install

kind does **not** share the host Docker daemon (unlike OrbStack) — images built
locally have to be explicitly loaded onto the kind node before Kubernetes can
use them. Build the same images `make deploy-local` builds on OrbStack, then
`kind load` each one:

```bash
# Build the service images + the built-in component images.
# `build-components-local` tags the built-ins at the chart's
# `components.tag` (a stable vX.Y.Z, via COMPONENT_TAG).
make docker-build-k8s build-components-local

# Derive the component tag from the chart so this stays correct across release
# bumps (services are :latest; built-in components are :$CTAG).
CTAG=$(sed -n 's/^  tag: *//p' charts/datuplet/values.yaml | tail -1)
for img in \
  datuplet/pipeline-api:latest \
  datuplet/pipeline-observer:latest \
  datuplet/pipeline-operator:latest \
  datuplet/gateway:latest \
  datuplet/query-worker:latest \
  datuplet/app-worker:latest \
  "datuplet/data-generator:$CTAG" \
  "datuplet/sql-transform:$CTAG" \
  "datuplet/http-json-extractor:$CTAG" \
  "datuplet/iceberg-maintenance:$CTAG" \
; do
  kind load docker-image --name datuplet "$img"
done

# The local values file does not cover app-worker: without this override the
# chart pulls ghcr.io/kacurez/app-worker instead of using the image just loaded.
cat > /tmp/datuplet-app-worker.yaml <<'EOF'
appWorker:
  image:
    repository: datuplet/app-worker
    tag: latest
    pullPolicy: IfNotPresent
EOF

./scripts/install.sh --namespace datuplet --with-dev-deps \
  -f-datuplet tests/local/values-local-datuplet.yaml \
  -f-datuplet /tmp/datuplet-app-worker.yaml
```

The first registration decides the admin account. To use your own credentials,
add them to this command now (see [step 4](#4-bootstrap-the-warehouse--admin-user)).

`--with-dev-deps` installs the `datuplet-dev` chart first. It is **for
development only** (fixed Postgres passwords, single instance, no backups); a
real install brings its own Postgres and object store, see
[prerequisites](install.md#prerequisites).

`tests/local/values-local-datuplet.yaml` sets `image.pullPolicy=IfNotPresent` (so
kubelet uses the kind-loaded image instead of trying to pull a non-existent
`datuplet/*:latest` from Docker Hub) and `components.registry=datuplet` (so the
built-in ComponentDefinitions point at the images just loaded, not `ghcr.io`).
`install.sh` runs preflight checks, installs the two charts, and finally runs
`scripts/register.sh` — see [docs/install.md](install.md) for the full command
reference.

The first install pulls several images, so the timeouts are intentionally
generous. If it times out, check:

```bash
kubectl get pods -n datuplet
kubectl logs -n datuplet statefulset/datuplet-dev-postgres -c provision
```

No warehouse credentials are needed for the quickstart path.

---

## 4. Bootstrap the warehouse + admin user

`register.sh` already ran as the last step of `install.sh` above — it runs five
idempotent steps: create the Lakekeeper warehouse, create an admin user, create
a project, attach the warehouse, and grant the admin role. At the end it prints
the admin email, and the password if it is the default one.

Default credentials (POC — change before any production use):

- Email: `admin@datuplet.local`
- Password: `changeme`

To use custom credentials instead, supply them on the **first** registration,
through `install.sh`'s `--` passthrough (everything after `--` goes to
`register.sh`). This is the step 3 command with the two flags added:

```bash
./scripts/install.sh --namespace datuplet --with-dev-deps \
  -f-datuplet tests/local/values-local-datuplet.yaml \
  -f-datuplet /tmp/datuplet-app-worker.yaml \
  -- --admin-email you@example.com --admin-password 'replace-with-a-strong-password'
```

Re-running registration later does not change the first admin: an existing user is
kept and its password is not updated, and a new email adds a second admin while
the first one keeps its old password.

---

## 5. Open the UI

```bash
open http://localhost:8080/ui/
```

Log in with the admin credentials you registered. You'll land on the
Runs dashboard.

If the port isn't reachable, verify the kind node-port mapping:

```bash
kubectl get svc -n datuplet pipeline-api
# EXTERNAL-IP will be blank for kind; the NodePort is 30081
```

---

## 6. Trigger a pipeline

The repo ships a simple example pipeline that fetches JSON from a public API and
writes it as an Iceberg table. Pipelines are envelope-free PipelineDocs (RFC
027) — upserted through the API/CLI/UI, not applied as Kubernetes manifests.
Install the CLI and use it directly:

```bash
curl -fsSL https://raw.githubusercontent.com/kacurez/datuplet/main/scripts/install-cli.sh | sh
# Contributors / unreleased main: run `make build` and use ./bin/datuplet instead.
# If the installer printed a path under ~/.local/bin, use that absolute path (or add it to PATH).

export DATUPLET_REMOTE=http://localhost:8080
# Default credentials; use yours if you set them at the first registration.
echo changeme | datuplet login --remote $DATUPLET_REMOTE \
  --email admin@datuplet.local --password-stdin

datuplet pipeline put -f examples/pipelines/simple-http-extract.yaml
datuplet trigger simple-pipeline   # prints the run id

kubectl get pipelineruns -A -w
```

(The UI at `http://localhost:8080/ui/` works too — Pipelines → paste the
example YAML → Save → Trigger.)

The run moves through `Pending → Running → Succeeded` in about 30–60 seconds.
In the UI, go to the "Runs" page to see live status.

---

## 7. Browse the result

In the UI, click "Storage" in the left nav. You'll see the `raw` namespace with
the `data` table populated by the extractor.

Alternatively, inspect via kubectl. Run pods live in the project namespace
`datuplet-<project-uuid>`, not in `datuplet`, and finished ones are removed after
an hour.

```bash
# List the run's pods; the NAMESPACE column is the project namespace
kubectl get pods -A -l datuplet.io/run-id=<run-id>

# View the component's and the Data Gateway sidecar's logs
kubectl logs -n datuplet-<project-uuid> <pod-name> -c component
kubectl logs -n datuplet-<project-uuid> <pod-name> -c gateway
```

---

## 8. Tear down

```bash
kind delete cluster --name datuplet
```

This removes the cluster and all in-cluster state (Postgres and object store data).

---

## Next steps

- Add secrets to a pipeline: [docs/secrets.md](secrets.md)
- Switch to S3 or GCS: [docs/warehouse-setup.md](warehouse-setup.md)
- Deploy on GKE: [docs/quickstart-gke.md](quickstart-gke.md)
- Full install reference: [docs/install.md](install.md)
