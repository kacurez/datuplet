# Warehouse Setup

This guide covers how to prepare an S3 or GCS bucket for Datuplet warehouse use, then register it. The object store is a prerequisite: the chart installs none and takes no storage credentials. `scripts/register.sh` hands them to Lakekeeper as a warehouse.

For chart install steps, see [docs/install.md](install.md). For an end-to-end
GKE + GCS deployment walkthrough, see [docs/quickstart-gke.md](quickstart-gke.md).

---

## Part 1 — S3 bucket preparation

Works for AWS S3, MinIO, and any S3-compatible store that meets this requirement:

**Listings must be strongly read-after-write consistent.** A `ListObjectsV2` that
starts after an object was written must return it. When the data file of a commit
cannot be read (404, or 403, which S3 can answer instead), the Data Gateway asks a
listing whether the file is lost. A complete listing without it blocks the commit
**for good**: an operator has to drop it. On a store with delayed listings a file
that was just uploaded could be judged missing. The listing must be a full
`ListObjectsV2` answer, with `Name`, `Prefix`, `KeyCount` and `IsTruncated`;
without them a lost file is never recognised. AWS S3, GCS, MinIO and
RustFS are strongly consistent. Datuplet does not check it, so ask the vendor of
another store, and mind a cache or a replica in front of one.

### 1. Create the bucket

**AWS:**

```bash
aws s3api create-bucket \
  --bucket my-org-datuplet \
  --region us-east-1 \
  --create-bucket-configuration LocationConstraint=us-east-1
```

> Note: `--create-bucket-configuration` is required for every region except `us-east-1`.
> For `us-east-1` omit the flag entirely.

**Development bundle (`datuplet-dev`)** — its object store (RustFS) creates its bucket (`objectStore.bucket`, default `datuplet`), and `register.sh` reads the bucket and the credentials from the Secret `datuplet-dev-object-store`. No action needed.

### 2. IAM policy (AWS only)

Lakekeeper needs object-level access plus the ability to call `sts:AssumeRole` when
STS-vended credentials are enabled (the warehouse is registered with them enabled).

Create a policy document and attach it to an IAM user or role:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": [
        "s3:GetObject",
        "s3:PutObject",
        "s3:DeleteObject"
      ],
      "Resource": "arn:aws:s3:::my-org-datuplet/*"
    },
    {
      "Effect": "Allow",
      "Action": [
        "s3:ListBucket",
        "s3:GetBucketLocation"
      ],
      "Resource": "arn:aws:s3:::my-org-datuplet"
    },
    {
      "Effect": "Allow",
      "Action": ["sts:AssumeRole"],
      "Resource": "*"
    }
  ]
}
```

Save it as `datuplet-warehouse-policy.json`, then:

```bash
aws iam create-policy \
  --policy-name datuplet-warehouse \
  --policy-document file://datuplet-warehouse-policy.json

aws iam attach-user-policy \
  --user-name datuplet-warehouse \
  --policy-arn arn:aws:iam::<account-id>:policy/datuplet-warehouse
```

### 3. Encryption and versioning (recommended)

```bash
# Server-side encryption (SSE-S3)
aws s3api put-bucket-encryption \
  --bucket my-org-datuplet \
  --server-side-encryption-configuration '{
    "Rules": [{
      "ApplyServerSideEncryptionByDefault": {"SSEAlgorithm": "AES256"}
    }]
  }'

# Versioning — helps recover from partial Iceberg commits during failure
aws s3api put-bucket-versioning \
  --bucket my-org-datuplet \
  --versioning-configuration Status=Enabled
```

### 4. Create an access key

For AWS, generate an access key for the IAM user:

```bash
aws iam create-access-key --user-name datuplet-warehouse
```

No Kubernetes Secret is needed: the key goes to `register.sh`.

### 5. Register the warehouse

```bash
./scripts/register.sh --namespace datuplet \
  --warehouse-name datuplet \
  --s3-endpoint https://s3.example.com \
  --s3-bucket my-org-datuplet \
  --s3-region us-east-1 \
  --s3-access-key "$S3_ACCESS_KEY" \
  --s3-secret-key "$S3_SECRET_KEY" \
  --admin-email you@example.com --admin-password "$ADMIN_PASSWORD"
```

`--s3-endpoint` defaults to the development bundle's object store and `--s3-region` to
`local-01`, so pass both. `install.sh` forwards the same flags after `--`.

The warehouse is registered as S3-compatible with path-style addressing
(`--no-path-style` turns it off) and STS-vended credentials; `--no-sts` is
refused for S3 ([limitation](known-limitations.md#registration)). An endpoint
URL with credentials, a query or a fragment is refused. This is tested with RustFS,
and before that with a MinIO fork. Registration against AWS S3 itself is not verified.

The warehouse name must be stable after the first registration — Lakekeeper
persists warehouse state in Postgres tied to this name, and a re-run leaves an
existing warehouse unchanged.

---

## Part 2 — GCS

Both GCS warehouse credential modes are implemented; neither is exercised by CI.

### 1. Create the bucket (both modes)

```bash
gcloud storage buckets create gs://my-org-datuplet \
  --location=us \
  --uniform-bucket-level-access
```

Uniform bucket-level access is required — ACL-based access is not supported by Datuplet's
Lakekeeper integration.

---

### Mode A — Workload Identity Federation (recommended on GKE)

**Prerequisite:** GKE cluster created with Workload Identity enabled
(`--workload-pool=<project>.svc.id.goog` at cluster create time). Existing
clusters can be retrofitted via the GKE console or
`gcloud container clusters update --workload-pool=...`.

**GSA + WIF binding (3 gcloud commands):**

```bash
GSA="datuplet-warehouse@${GCP_PROJECT}.iam.gserviceaccount.com"

# 1. Create the GSA (skip if exists).
gcloud iam service-accounts create datuplet-warehouse \
  --project="${GCP_PROJECT}"

# 2. Grant the GSA write access to the bucket.
gcloud storage buckets add-iam-policy-binding "gs://${GCS_BUCKET}" \
  --member="serviceAccount:${GSA}" \
  --role=roles/storage.objectAdmin

# 3. Bind the K8s ServiceAccount (datuplet/lakekeeper) as workloadIdentityUser
#    on the GSA.
gcloud iam service-accounts add-iam-policy-binding "${GSA}" \
  --role=roles/iam.workloadIdentityUser \
  --member="serviceAccount:${GCP_PROJECT}.svc.id.goog[datuplet/lakekeeper]"
```

**Chart values** (chart `datuplet`, bundled Lakekeeper):

```yaml
# values.gcs-wif.yaml
workloadIdentity:
  enabled: true
  gcpServiceAccount: <GSA email>
platform:
  enableGcpSystemCredentials: true
```

Pass them with `-f-datuplet values.gcs-wif.yaml` to `scripts/install.sh`. An
external Lakekeeper is configured on its side instead.

**Registration:**

```bash
./scripts/register.sh --namespace datuplet \
  --warehouse-type gcs --gcs-bucket "${GCS_BUCKET}" \
  --admin-email you@example.com --admin-password "$ADMIN_PASSWORD"
```

`--gcs-credential-type` defaults to `system-identity`.

**Troubleshooting:**

- Pod fails to authenticate to GCS → check the KSA annotation:
  `kubectl get sa lakekeeper -n datuplet -o jsonpath='{.metadata.annotations}'`
  should contain `iam.gke.io/gcp-service-account: <GSA email>`.
- Vended-token errors → check Lakekeeper logs for "GCS access denied" with
  the GSA. Most common cause: the WIF binding was set up against a different
  KSA namespace/name than what the chart actually creates (`datuplet/lakekeeper`).

---

### Mode B — Static service-account key (works anywhere)

**Create the SA + key:**

```bash
gcloud iam service-accounts create datuplet-warehouse \
  --project="${GCP_PROJECT}"

GSA="datuplet-warehouse@${GCP_PROJECT}.iam.gserviceaccount.com"

gcloud storage buckets add-iam-policy-binding "gs://${GCS_BUCKET}" \
  --member="serviceAccount:${GSA}" \
  --role=roles/storage.objectAdmin

gcloud iam service-accounts keys create /tmp/datuplet-sa.json \
  --iam-account="${GSA}" \
  --project="${GCP_PROJECT}"
```

**Chart values** — no WIF values needed.

**Registration:** `register.sh` passes `--gcs-sa-key-file` through to the command
it runs inside the pipeline-api pod, so copy the key to the same path in every
pipeline-api pod first
([limitation](known-limitations.md#registration)):

```bash
PODS=$(kubectl get pods -n datuplet -o name \
  -l 'app.kubernetes.io/name=pipeline-api,!job-name')
for pod in $PODS; do
  kubectl cp /tmp/datuplet-sa.json "datuplet/${pod#pod/}":/tmp/datuplet-sa.json -c pipeline-api
done

./scripts/register.sh --namespace datuplet \
  --warehouse-type gcs --gcs-bucket "${GCS_BUCKET}" \
  --gcs-credential-type service-account-key \
  --gcs-sa-key-file /tmp/datuplet-sa.json \
  --admin-email you@example.com --admin-password "$ADMIN_PASSWORD"
```

**Cleanup:** delete `/tmp/datuplet-sa.json`, locally and in the pods, after
registration — Lakekeeper has the key persisted internally.

**Rotation:** registration leaves an existing warehouse unchanged, so re-running
`register.sh` does not replace the stored key. Update the warehouse's storage
credential through Lakekeeper's management API.

---

### Manual smoke test

The GCS scenario under `tests/e2e/scenarios/gcs-pipeline-k8s/` is a skeleton and
currently skips; GCS registration is not exercised by CI.

---

## Multi-tenant note

`register.sh` registers one warehouse, named by `--warehouse-name` (default:
`datuplet`). Multi-warehouse installs are out of scope for v0.1.

## Query-worker egress for external storage

The chart's query-worker NetworkPolicy permits DNS, the bundled Lakekeeper and
pipeline-api JWKS by default. It permits **no object-store reads** until you set
`networkPolicy.objectStoreEgress` (the development bundle's values file sets it
for its object store). On clusters that enforce policies, storage
sample and SQL queries can time out even when warehouse registration and
pipeline writes succeed. This applies to both GCS credential modes and to
policy-capable development clusters, including kindnet versions with nftables
enforcement.

Set `networkPolicy.objectStoreEgress` in the values of the `datuplet` chart
(`-f-datuplet` with `scripts/install.sh` or `scripts/upgrade.sh`). It is a list
of native Kubernetes NetworkPolicy egress rules. The default `[]` adds no
access; disabling query-worker renders no worker policy. An external Lakekeeper
has its own list, `networkPolicy.catalogEgress`. `queryWorker.extraEgress`
remains for any other destination.

For GCS or AWS S3 over public IPv4 HTTPS, an explicit opt-in example is:

```yaml
# values.external-storage.yaml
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
```

**Security warning:** this permits TCP 443 to all IPv4 addresses except the
listed private ranges, not just `storage.googleapis.com`, an S3 hostname, or
your bucket. Other non-public ranges are not excluded. Standard NetworkPolicy
cannot filter by hostname. Prefer provider-approved destination CIDRs, a
private endpoint, or an egress proxy/gateway with hostname-aware controls when
stricter isolation is required. IPv6 endpoints need separate IPv6 rules.

For an S3-compatible endpoint with a fixed address and custom port, replace
the broad rule with a narrow rule (substitute your actual endpoint CIDR/port):

```yaml
networkPolicy:
  objectStoreEgress:
    - to:
        - ipBlock:
            cidr: 203.0.113.10/32 # documentation address; replace before use
      ports:
        - protocol: TCP
          port: 9443
```

These rules affect only query-worker, not Lakekeeper or pipeline pods. Keep
their networking configured separately. Native rules are additive: an empty
rule (`{}`), or omitted destination/ports, can grant much broader access.

## Switching between S3 and GCS

The chart has no storage settings: the warehouse registered with `register.sh`
decides the storage.

Switching the storage backend of an existing warehouse is **not supported** —
Lakekeeper persists the warehouse storage profile in Postgres and cannot migrate
data between backends. To switch, [uninstall](install.md#uninstall), start with
empty databases, and register the new warehouse.
