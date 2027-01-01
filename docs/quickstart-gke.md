# Quickstart — GKE + GCS

Deploy Datuplet on a real GKE cluster with a GCS bucket as the Iceberg warehouse.
Plan for 30–45 minutes. This is the smoke-test path for v0.2; production use
requires additional hardening (network policies, IAM tightening, and your own
Postgres with backups).

Postgres here comes from the development bundle (`--with-dev-deps`): one
instance, fixed passwords, no backups. **For a real deployment bring your own
Postgres** (Cloud SQL, or an operator), see
[prerequisites](install.md#prerequisites). The GCS path below is not exercised by
CI.

---

## Prerequisites

- GCP project with billing enabled.
- [`gcloud` CLI](https://cloud.google.com/sdk/docs/install) authenticated
  (`gcloud auth login && gcloud auth application-default login`).
- [`kubectl`](https://kubernetes.io/docs/tasks/tools/)
- [`helm`](https://helm.sh/) 3.14+
- The Datuplet repo cloned locally (`git clone https://github.com/kacurez/datuplet`).

Set a project variable to avoid repeating it:

```bash
export GCP_PROJECT=<your-gcp-project-id>
export GCP_REGION=us-central1
export GCS_BUCKET=<your-bucket-name>    # must be globally unique
```

---

## 1. Create the GKE cluster

```bash
gcloud container clusters create datuplet \
  --project="${GCP_PROJECT}" \
  --region="${GCP_REGION}" \
  --release-channel=regular \
  --machine-type=e2-standard-2 \
  --num-nodes=2 \
  --workload-pool="${GCP_PROJECT}.svc.id.goog"

gcloud container clusters get-credentials datuplet \
  --region="${GCP_REGION}" --project="${GCP_PROJECT}"
```

Two `e2-standard-2` nodes are enough for a single-pipeline smoke test. For
anything heavier, add nodes or switch to `e2-standard-4`.

---

## 2. Create a GCS bucket

```bash
gcloud storage buckets create "gs://${GCS_BUCKET}" \
  --project="${GCP_PROJECT}" \
  --location="${GCP_REGION}" \
  --uniform-bucket-level-access
```

Uniform bucket-level access is required; ACL-based access is not supported by
Datuplet's Lakekeeper integration.

---

## 3. Set up GCS access — choose your mode

Pick one. Both are implemented; neither is exercised by CI.

### Mode A — Workload Identity Federation (recommended on GKE)

Lakekeeper runs as a Kubernetes ServiceAccount bound to a GCP service
account via `iam.workloadIdentityUser`. No static key file is generated.

The GKE cluster created in step 1 already has `--workload-pool` enabled.

```bash
GSA="datuplet-warehouse@${GCP_PROJECT}.iam.gserviceaccount.com"

gcloud iam service-accounts create datuplet-warehouse \
  --project="${GCP_PROJECT}" \
  --display-name="Datuplet Warehouse Access"

gcloud storage buckets add-iam-policy-binding "gs://${GCS_BUCKET}" \
  --member="serviceAccount:${GSA}" \
  --role=roles/storage.objectAdmin

gcloud iam service-accounts add-iam-policy-binding "${GSA}" \
  --role=roles/iam.workloadIdentityUser \
  --member="serviceAccount:${GCP_PROJECT}.svc.id.goog[datuplet/lakekeeper]"
```

### Mode B — Static service-account key (works anywhere)

Use this when you can't set up Workload Identity (non-GKE clusters,
restricted-IAM environments, or you just want to deploy in one fewer step).

```bash
gcloud iam service-accounts create datuplet-warehouse \
  --project="${GCP_PROJECT}"

GSA="datuplet-warehouse@${GCP_PROJECT}.iam.gserviceaccount.com"

gcloud storage buckets add-iam-policy-binding "gs://${GCS_BUCKET}" \
  --member="serviceAccount:${GSA}" \
  --role=roles/storage.objectAdmin

export SA_KEY="$HOME/datuplet-sa.json"   # absolute path, used again in step 5
gcloud iam service-accounts keys create "$SA_KEY" \
  --iam-account="${GSA}" \
  --project="${GCP_PROJECT}"
chmod 600 "$SA_KEY"
```

Keep the key file safe. Step 5 hands it to Lakekeeper once at bootstrap and then
deletes it.

---

## 4. Install Datuplet

`install.sh` installs `datuplet-dev` (with `--with-dev-deps`), then `datuplet`,
and then runs `register.sh`; see [docs/install.md](install.md). The images are
the released ones of the chart's `appVersion`. Write the GKE-specific overrides
to values files:

```bash
cd datuplet  # repo root

# datuplet-dev: Postgres only; GCS is the warehouse, so no object store.
cat > /tmp/datuplet-gke-dev.yaml <<EOF
objectStore:
  enabled: false
EOF

# datuplet: point at the GCS bucket and open query-worker egress to it.
cat > /tmp/datuplet-gke.yaml <<EOF
warehouse:
  type: gcs
  gcs:
    bucket: "${GCS_BUCKET}"
networkPolicy:
  objectStoreEgress:
    - to:
        - ipBlock:
            cidr: 0.0.0.0/0
            except:
              - 10.0.0.0/8
              - 172.16.0.0/12
              - 192.168.0.0/16
      ports:
        - protocol: TCP
          port: 443
EOF

# Mode A only (Workload Identity); GSA was set in step 3 above.
cat > /tmp/datuplet-gke-wif.yaml <<EOF
workloadIdentity:
  enabled: true
  gcpServiceAccount: "${GSA}"
platform:
  enableGcpSystemCredentials: true
EOF

export ADMIN_PASSWORD='replace-with-a-strong-password'
```

Run **one** of the two invocations, matching the access mode you chose in step 3.

Mode A — `register.sh` runs as the last step:

```bash
./scripts/install.sh --namespace datuplet --with-dev-deps \
  -f-dev /tmp/datuplet-gke-dev.yaml \
  -f-datuplet /tmp/datuplet-gke.yaml \
  -f-datuplet /tmp/datuplet-gke-wif.yaml \
  -- --warehouse-type gcs --gcs-bucket "${GCS_BUCKET}" \
  --admin-email admin@example.com --admin-password "${ADMIN_PASSWORD}"
```

Mode B — stop before registration, which needs the key file in the pod:

```bash
./scripts/install.sh --namespace datuplet --with-dev-deps --skip-register \
  -f-dev /tmp/datuplet-gke-dev.yaml \
  -f-datuplet /tmp/datuplet-gke.yaml
```

The values explicitly allow query-worker public IPv4 HTTPS reads for both
GCS credential modes. **This is broader than GCS hostname access:** standard
NetworkPolicy cannot filter by hostname, so the rule permits TCP 443 to every
IPv4 destination outside the three excluded private ranges. Use narrower
endpoint CIDRs or a hostname-aware egress gateway for stricter isolation; see
[query-worker egress for external storage](warehouse-setup.md#query-worker-egress-for-external-storage).
Without a rule, the policy allows no storage reads, so GCS sample/SQL requests
can time out on enforcing clusters. Pass `--with-dev-deps` and the same values
files on every later `install.sh` or `upgrade.sh` run.

If the install times out, check: `kubectl get pods -n datuplet`.

---

## 5. Register the warehouse (Mode B only)

`register.sh` passes `--gcs-sa-key-file` through to the command it runs
**inside** the pipeline-api pod
([limitation](known-limitations.md#registration)). So copy the key to the same
path in every pipeline-api pod, and give that path:

```bash
PODS=$(kubectl get pods -n datuplet -o name \
  -l 'app.kubernetes.io/name=pipeline-api,!job-name')
for pod in $PODS; do
  kubectl cp "$SA_KEY" "datuplet/${pod#pod/}":/tmp/datuplet-sa.json -c pipeline-api
done

./scripts/register.sh --namespace datuplet \
  --warehouse-type gcs --gcs-bucket "${GCS_BUCKET}" \
  --gcs-credential-type service-account-key \
  --gcs-sa-key-file /tmp/datuplet-sa.json \
  --admin-email admin@example.com --admin-password "${ADMIN_PASSWORD}"

# Cleanup: remove the SA key from the pods and local disk
for pod in $PODS; do
  kubectl exec -n datuplet "${pod}" -c pipeline-api -- rm /tmp/datuplet-sa.json
done
rm -f "$SA_KEY"
```

`register.sh` creates the project and attaches the warehouse to it. This
workaround needs the default `exec` mode.

---

## 6. Reach the UI

For v0.1, use `kubectl port-forward` to access the UI. LoadBalancer / Ingress
configuration is left to the operator.

```bash
kubectl port-forward -n datuplet svc/pipeline-api 8080:8081
```

Open `http://localhost:8080/ui/` and log in with the admin email and password you registered.

---

## 7. Trigger a pipeline

Pipelines are envelope-free PipelineDocs (RFC 027) — upserted through the
API/CLI/UI, not applied as Kubernetes manifests. Install the CLI and
point it at the port-forwarded pipeline-api:

```bash
curl -fsSL https://raw.githubusercontent.com/kacurez/datuplet/main/scripts/install-cli.sh | sh
# Contributors / unreleased main: run `make build` and use ./bin/datuplet instead.
# If the installer printed a path under ~/.local/bin, use that absolute path (or add it to PATH).

export DATUPLET_REMOTE=http://localhost:8080
echo "${ADMIN_PASSWORD}" | datuplet login --remote $DATUPLET_REMOTE \
  --email admin@example.com --password-stdin

datuplet pipeline put -f examples/pipelines/simple-http-extract.yaml
datuplet trigger simple-pipeline   # prints the run id

kubectl get pipelineruns -A -w
```

(The UI at `http://localhost:8080/ui/` works too — Pipelines → paste the
example YAML → Save → Trigger.)

Watch the run reach `Succeeded`. Then browse results in the UI under "Storage".

The run and its pods live in the project namespace `datuplet-<project-uuid>`, not
in `datuplet`. To inspect them (finished pods are removed after an hour):

```bash
kubectl get pods -A -l datuplet.io/run-id=<run-id>
kubectl logs -n datuplet-<project-uuid> <pod-name> -c component
kubectl logs -n datuplet-<project-uuid> <pod-name> -c gateway   # storage and commits
```

---

## 8. Inspect output in GCS

After a successful run, Iceberg data files land under the Lakekeeper-assigned
UUID prefix:

```bash
gcloud storage ls "gs://${GCS_BUCKET}/" --recursive | head -30
```

You'll see `.parquet` files and an `iceberg/` metadata tree. The exact paths are
UUID-keyed by Lakekeeper and are considered opaque — use the Datuplet UI or an
Iceberg client to browse, not raw GCS paths.

---

## 9. Tear down

```bash
gcloud container clusters delete datuplet \
  --region="${GCP_REGION}" --project="${GCP_PROJECT}" --quiet

gcloud storage rm --recursive "gs://${GCS_BUCKET}/"
gcloud iam service-accounts delete "datuplet-warehouse@${GCP_PROJECT}.iam.gserviceaccount.com" \
  --project="${GCP_PROJECT}" --quiet
```

---

## Known limitations on GKE

- The development bundle's Postgres has no backups. Bring your own Postgres for
  any production use.
- No NetworkPolicy restricting DG sidecar egress. Add policies for production.
- EKS and AKS quickstarts are not yet validated.
- No LoadBalancer or Ingress is shipped for the UI; use port-forward for access.

See [known-limitations.md](known-limitations.md) for the full list.
