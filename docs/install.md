# Install Guide

Datuplet is one helm chart, `datuplet`, installed as one helm release, plus a
one-time registration script. OpenFGA and Lakekeeper are subcharts of it, on by
default. Postgres and the object store are **prerequisites**: the chart does not
install them.

| Step | What | Contents |
|---|---|---|
| 1 | [Prerequisites](#prerequisites) | Your Postgres and object store |
| 2 | chart `datuplet` | pipeline-api, pipeline-observer, pipeline-operator, query-worker, app-worker, reaper, CRDs, OpenFGA, Lakekeeper |
| 3 | [`scripts/register.sh`](#registration) | Warehouse, admin user, project, grants |

For a development cluster, a second chart, `datuplet-dev`, provides a throwaway
Postgres and RustFS; see [Try it](#try-it-development-only).

Datuplet ships no authorization model. Lakekeeper's `migrate` creates the OpenFGA
store and installs its own model. Until then pipeline-api runs and is Ready, but
answers 503 on routes that need authorization; `register.sh` waits (up to 5
minutes) for `GET /healthz/authz` to report it ready.

There is **no upgrade path** from the earlier four-chart layout. Install fresh.

## Install the CLI

```bash
curl -fsSL https://raw.githubusercontent.com/kacurez/datuplet/main/scripts/install-cli.sh | sh
datuplet version
```

Set variables on the `sh` side of the pipe, not on `curl`:

```bash
curl -fsSL https://raw.githubusercontent.com/kacurez/datuplet/main/scripts/install-cli.sh | DATUPLET_VERSION=v0.14.0 DATUPLET_INSTALL_DIR="$HOME/bin" sh
```

The installer supports macOS and Linux on amd64 and arm64. It downloads the
tarball and `checksums.txt` from the GitHub Release, verifies the SHA-256, and
installs `datuplet` atomically. It never uses sudo.

| Variable | Default | Meaning |
|---|---|---|
| `DATUPLET_VERSION` | latest release | Release tag with the leading `v`, e.g. `v0.14.0` |
| `DATUPLET_INSTALL_DIR` | `/usr/local/bin` if writable, else `$HOME/.local/bin` | Target directory (created if missing) |

If the directory is not on `PATH`, the installer prints the `export PATH=...`
line to add. `DATUPLET_RELEASE_BASE` overrides the download base URL (mirrors).

Manual alternative: download `datuplet_<version>_<os>_<arch>.tar.gz` and
`checksums.txt` from the
[GitHub Releases](https://github.com/kacurez/datuplet/releases) page, check with
`sha256sum -c` (or `shasum -a 256 -c`) against the matching line, extract, and
put `datuplet` on your `PATH`.

Verify: `datuplet version` prints the client version; `datuplet version --json`
is the machine-readable form. If `datuplet` is not on `PATH` (often the case for
`~/.local/bin`), call it by the absolute path from the installer's
`installed datuplet <version> to <path>` line, e.g. `~/.local/bin/datuplet version --json`. Contributors can instead run `make build` and use
`bin/datuplet`.

## Helm repo

Datuplet charts are published to the public helm repo on every release tag:

```bash
helm repo add datuplet https://kacurez.github.io/datuplet
helm repo update
```

`scripts/install.sh` (below) handles both sources itself: it installs from a
local clone by default, or from this published repo when called with
`--from-repo --version vX.Y.Z`. Use a release that ships the `datuplet` chart.

A release is announceable when its `release-verify` workflow run is green — that
job installs the published charts + images on a fresh kind cluster and runs a
real pipeline end-to-end.

## Prerequisites

### Cluster and tools

- Kubernetes 1.28+ (OrbStack for local development; any conformant cluster for production).
- `helm` 3.14+.
- `kubectl` configured to the target cluster.
- When installing from a clone, network access to the dependency chart repos
  `https://openfga.github.io/helm-charts` and
  `https://lakekeeper.github.io/lakekeeper-charts`.

### Postgres

PostgreSQL 15 or newer (Lakekeeper's documented minimum). Each consumer needs
its own database and role; one server can hold all three.

| Consumer | Secret (default name) | Helm value that names it |
|---|---|---|
| pipeline-api, observer, reaper, migration Job | `datuplet-pg-pipeline-api` | `postgres.pipelineApi.existingSecret` |
| OpenFGA (bundled) | `datuplet-pg-openfga` | `openfga.datastore.uriSecret` |
| Lakekeeper (bundled) | `datuplet-pg-lakekeeper` | `global.datuplet.postgres.lakekeeperSecret` |

An [external OpenFGA or Lakekeeper](#external-openfga-and-lakekeeper) has its own
database, outside Datuplet, and needs no Secret here.

Create the roles and databases as a Postgres administrator (choose your own
names and passwords):

```sql
CREATE ROLE pipeline_api LOGIN PASSWORD 'change-me-1';
CREATE DATABASE pipeline_api OWNER pipeline_api;

CREATE ROLE openfga LOGIN PASSWORD 'change-me-2';
CREATE DATABASE openfga OWNER openfga;

CREATE ROLE lakekeeper LOGIN PASSWORD 'change-me-3';
CREATE DATABASE lakekeeper OWNER lakekeeper;
```

Each consumer runs its own schema migrations, so its role must be able to create
objects in its database; owning the database is enough. Extensions:

- pipeline-api: `pgcrypto`.
- Lakekeeper: `uuid-ossp`, `pgcrypto`, `pg_trgm`, `btree_gin`, `btree_gist`
  ([Lakekeeper's configuration docs](https://docs.lakekeeper.io/docs/latest/configuration/)).

All are trusted extensions, so the database owner can create them. If your
Postgres does not allow that, have an administrator create them in each database
first, and check that your provider offers them.

Each Secret lives in the release namespace and has one key, `uri`, a full
connection URL. Percent-encode special characters in the password.

Pass it with `--from-file`, not `--from-literal`, so that the password does not
end up in shell history or process arguments. The block below asks for the three
URLs, for example
`postgres://pipeline_api:<password>@pg.example.com:5432/pipeline_api?sslmode=require`,
and writes each, without a trailing newline, to a private file that it removes.

```bash
kubectl create namespace datuplet

(
  umask 077
  for c in pipeline-api openfga lakekeeper; do
    printf 'Connection URL for %s: ' "$c"; read -rs url; echo
    f=$(mktemp)
    printf '%s' "$url" > "$f"
    kubectl create secret generic "datuplet-pg-$c" -n datuplet --from-file=uri="$f"
    rm -f "$f"
  done
)
```

TLS is set in the URL (`sslmode=...`); the chart neither builds a URL nor adds
`sslmode`. The chart mounts no CA or client certificate into these pods, so
`verify-ca` / `verify-full` work only if the client already trusts your server's
CA.

Managed Postgres (Cloud SQL, RDS and similar) is used the same way: create the
three databases and roles and put their URLs in the Secrets. To run Postgres in
the cluster with an operator, see the
[CloudNativePG example](#example-postgres-with-cloudnativepg).

A pre-install (and pre-upgrade) hook, `prerequisite-check`, fails before the
migration and key generation run when a Secret is missing or has no value under
its key, naming the Secret, the key and the helm value:

```bash
kubectl logs -n datuplet job/prerequisite-check
```

It does not connect to the database. A wrong URL shows up later, in the
`pipeline-api-migrate` hook or in the OpenFGA or Lakekeeper pods. A failed first
install leaves the release in the `failed` state, which `install.sh` refuses:
fix the cause, `helm uninstall datuplet -n datuplet`, and run it again.

### Object store

An S3-compatible store or GCS, with the bucket already created. The chart does
not take its credentials: [`register.sh`](#registration) hands them to
Lakekeeper, which keeps them as a *warehouse*.

- The endpoint must be reachable from Lakekeeper, from pipeline run pods (which
  run in per-project namespaces) and from query-worker.
- S3: an access key and secret key. The warehouse is registered with STS-vended
  credentials, so the store must support STS `AssumeRole`.
- GCS: Workload Identity Federation or a service-account key.

Bucket and IAM preparation: [warehouse-setup.md](warehouse-setup.md). On a
cluster that enforces NetworkPolicies, also set
[the object-store egress rule](#networkpolicy-egress).

### Secrets the chart generates

A pre-install hook creates these once and never overwrites an existing one, so
upgrades do not rotate keys:

| Secret | Contents |
|---|---|
| `signing-key` | RS256 keypair. To use your own, set `pipelineApi.signingKey.existingSecret` (key `signing-key.pem`) |
| `datuplet-app-worker` | app-worker service token and cookie key |
| `openfga-api-key` | OpenFGA preshared key (only with the bundled OpenFGA) |

The Lakekeeper subchart also creates `lakekeeper-postgres-encryption`, the key
that encrypts the warehouse credentials in Lakekeeper's database. Back it up
together with that database. It is generated with helm's `lookup`, which returns
nothing under `helm template` and some GitOps tools; there, create your own
Secret and set `lakekeeper.secretBackend.postgres.encryptionKeySecret`.

## Install

### Try it (development only)

`--with-dev-deps` first installs the `datuplet-dev` chart: one Postgres, one
RustFS object store and their Secrets, and passes the matching NetworkPolicy
egress rules to `datuplet`. **It is for development only**: fixed passwords,
single instance, no TLS, no backups.

```bash
# From a local clone:
./scripts/install.sh --namespace datuplet --with-dev-deps

# From the published helm repo (the script still comes from a clone):
./scripts/install.sh --namespace datuplet --with-dev-deps --from-repo --version vX.Y.Z
```

Pass `--with-dev-deps` on every re-run of an install that used it. With values
files and without the flag, `install.sh` and `upgrade.sh` refuse to run while
`datuplet-dev` is installed, because the dev bundle's egress rules would be lost.

By hand, see [charts/datuplet-dev/README.md](../charts/datuplet-dev/README.md).

### Bring your own

1. Create the namespace, databases, Secrets and bucket as above.
2. Write a values file. On a cluster that enforces NetworkPolicies it needs at
   least the object-store rule (use your store's addresses and port):

   ```yaml
   # my-values.yaml
   networkPolicy:
     objectStoreEgress:
       - to: [{ ipBlock: { cidr: 203.0.113.0/24 } }]
         ports: [{ protocol: TCP, port: 443 }]
   ```

3. Install and register. Everything after `--` goes to `register.sh`:

   ```bash
   ./scripts/install.sh --namespace datuplet -f-datuplet my-values.yaml -- \
     --s3-endpoint https://s3.example.com --s3-bucket my-bucket \
     --s3-access-key "$S3_ACCESS_KEY" --s3-secret-key "$S3_SECRET_KEY" \
     --s3-region us-east-1 \
     --admin-email you@example.com --admin-password "$ADMIN_PASSWORD"
   ```

Without those flags `register.sh` assumes the dev bundle's object store and the
insecure default admin `admin@datuplet.local` / `changeme`.

Without `install.sh`, the same is `helm install` followed by `register.sh`:

```bash
helm repo add datuplet https://kacurez.github.io/datuplet
helm repo update
helm install datuplet datuplet/datuplet --version X.Y.Z -n datuplet \
  -f my-values.yaml --wait --wait-for-jobs --timeout 15m
```

From a clone, use `charts/datuplet` instead of `datuplet/datuplet`, after adding
the two dependency repos and running `helm dependency build charts/datuplet`.
Keep `--wait --wait-for-jobs`: it is what makes a failed Lakekeeper migration
fail the install.

### What install.sh does

It runs preflight checks (kubectl/helm versions, cluster reachability,
K8s ≥ 1.28, chart availability, no release in a failed or pending state, and
with `--with-dev-deps` a StorageClass), applies the CRDs, runs
`helm upgrade --install` with `--wait --wait-for-jobs`, then
`scripts/register.sh`. Re-running is safe.

| Flag | Meaning |
|---|---|
| `--namespace NS` | Target namespace (default `datuplet`) |
| `--from-source` / `--from-repo --version vX.Y.Z` | Charts from this checkout (default) or from the helm repo |
| `--with-dev-deps` | Development only: install `datuplet-dev` first |
| `-f FILE` | Values file applied to every chart (repeatable) |
| `-f-datuplet FILE` / `-f-dev FILE` | Values for one chart; `-f-datuplet` includes the subcharts |
| `--register-mode exec\|job` | Passed to `register.sh --mode` |
| `--skip-register` | Stop after the helm install |
| `--preflight-only`, `--dry-run` | Check a cluster, or print the commands, before touching it |

`--dry-run` prints the arguments after `--` verbatim, passwords and access keys
included. Use placeholder credentials in a dry run.

After `register.sh` completes, open `http://localhost:30081/ui/` (OrbStack
NodePort) and log in with the admin email and password you registered.

## Example: Postgres with CloudNativePG

One way to meet the Postgres prerequisite in the cluster. **Not exercised by
CI**, and written against the CloudNativePG 1.27 documentation. You install and
operate the [CloudNativePG](https://cloudnative-pg.io/docs/) operator yourself;
Datuplet does not ship it. Backups are not configured here; set them up as
CloudNativePG describes.

Three small clusters, one per consumer. For each, the operator generates a
Secret `<cluster>-app` with a `uri` key for the database and owner named in
`bootstrap.initdb`, so you write no connection URL and no password. (One cluster
with three databases also works, but then you create the extra roles, databases
and `uri` Secrets yourself.)

```yaml
# pg.yaml
apiVersion: postgresql.cnpg.io/v1
kind: Cluster
metadata:
  name: pg-pipeline-api
spec:
  instances: 3
  bootstrap:
    initdb:
      database: pipeline_api
      owner: pipeline_api
  storage:
    size: 5Gi
---
apiVersion: postgresql.cnpg.io/v1
kind: Cluster
metadata:
  name: pg-openfga
spec:
  instances: 3
  bootstrap:
    initdb:
      database: openfga
      owner: openfga
  storage:
    size: 5Gi
---
apiVersion: postgresql.cnpg.io/v1
kind: Cluster
metadata:
  name: pg-lakekeeper
spec:
  instances: 3
  bootstrap:
    initdb:
      database: lakekeeper
      owner: lakekeeper
  storage:
    size: 5Gi
```

Point the chart at the generated Secrets:

```yaml
# pg-values.yaml (chart datuplet)
postgres:
  pipelineApi:
    existingSecret: pg-pipeline-api-app
openfga:
  datastore:
    uriSecret: pg-openfga-app
global:
  datuplet:
    postgres:
      lakekeeperSecret: pg-lakekeeper-app
```

The databases must accept connections before Datuplet is installed:

```bash
kubectl create namespace datuplet
kubectl apply -n datuplet -f pg.yaml
kubectl wait -n datuplet --for=condition=Ready cluster --all --timeout=10m
./scripts/install.sh --namespace datuplet -f-datuplet pg-values.yaml -f-datuplet my-values.yaml
```

Add the `register.sh` flags after `--` as in [Bring your own](#bring-your-own).

## External OpenFGA and Lakekeeper

Both are bundled by default. Rendering fails, with a message, on any combination
other than these three:

| OpenFGA | Lakekeeper | Set |
|---|---|---|
| bundled | bundled | nothing |
| external | bundled | `openfga.enabled=false`, `external.openfga.httpUrl` and `.grpcUrl`, and drop the OpenFGA wait (below) |
| external | external | `openfga.enabled=false`, `lakekeeper.enabled=false`, `external.openfga.httpUrl`, `external.lakekeeper.url` |

The two external combinations are checked by template tests only, not run
against a real external OpenFGA or Lakekeeper.

An external OpenFGA must accept a preshared key. Put one key in a Secret with the
key `keys`, named `openfga-api-key` (or set
`global.datuplet.openfga.apiKeySecret`).

As with the Postgres URLs, pass it from a file so it stays out of shell history
and process arguments:

```bash
(
  umask 077
  printf 'OpenFGA preshared key: '; read -rs key; echo
  f=$(mktemp)
  printf '%s' "$key" > "$f"
  kubectl create secret generic openfga-api-key -n datuplet --from-file=keys="$f"
  rm -f "$f"
)
```

External OpenFGA, bundled Lakekeeper (OpenFGA must be up before the install):

```yaml
openfga:
  enabled: false
external:
  openfga:
    httpUrl: https://openfga.example.com
    grpcUrl: https://openfga-grpc.example.com:443
lakekeeper:
  catalog:
    dbMigrations:
      extraInitContainers: []   # drops wait-for-openfga, which polls the bundled one
```

Both external:

```yaml
openfga:
  enabled: false
lakekeeper:
  enabled: false
external:
  openfga:
    httpUrl: https://openfga.example.com   # the OpenFGA your Lakekeeper uses
  lakekeeper:
    url: https://lakekeeper.example.com/catalog
```

The catalog URL must end in `/catalog` and resolve from pipeline-api,
query-worker and every run's gateway sidecar.

None of these three URLs may contain credentials (`user:password@`), a query
string or a fragment: rendering fails.

An external Lakekeeper must:

- use OpenFGA authorization on the store named by `platform.openfgaStoreName`
  (default `datuplet`): `LAKEKEEPER__AUTHZ_BACKEND=openfga`,
  `LAKEKEEPER__OPENFGA__STORE_NAME`;
- have installed the model version in `fgaModel.version` (`4.15`, Lakekeeper
  v0.15.3);
- have pipeline-api's public URL (`pipelineApi.publicUrl`) as its OpenID
  provider (`LAKEKEEPER__OPENID_PROVIDER_URI`);
- accept the additional issuer `datuplet-api`
  (`LAKEKEEPER__OPENID_ADDITIONAL_ISSUERS`) and the audience `datuplet-catalog`
  (`LAKEKEEPER__OPENID_AUDIENCE`);
- reach pipeline-api at that URL, and start after pipeline-api serves
  `/.well-known/openid-configuration` there: it exits when the provider does not
  answer.

Nothing checks this at install time. `GET /healthz/authz` on pipeline-api answers
503 until the store and a usable model are found.

## NetworkPolicy egress

The chart cannot know where your prerequisites run. Each value is a list of
standard NetworkPolicy egress rules (`to` + `ports`):

| Value | Used by | When empty (default) |
|---|---|---|
| `networkPolicy.postgresEgress` | pipeline-observer | TCP 5432 to any destination. Set it to narrow that, or when Postgres or a pooler uses another port |
| `networkPolicy.objectStoreEgress` | query-worker | **Nowhere**: where policies are enforced, ad-hoc queries and storage preview cannot read data |
| `networkPolicy.catalogEgress` | query-worker, only with `lakekeeper.enabled=false` | **Nowhere**, likewise |

The chart's notes warn when one of the last two is empty and needed. Both
warnings are also suppressed whenever `queryWorker.extraEgress` is non-empty, even
if its rules allow neither destination. Because the query-worker runs user-written
SQL, nothing is opened for it by default.
`charts/datuplet-dev/values-for-datuplet.yaml` has the rules for the dev bundle;
your own list for the same value replaces them. Public object-store endpoints:
see [query-worker egress](warehouse-setup.md#query-worker-egress-for-external-storage).

With the bundled OpenFGA, an ingress policy admits only Datuplet's pods and
registration Jobs to it.

## Gateway limits

The `gatewayLimits.*` values set the limits of every Data Gateway sidecar:
`upsertMaxKeys`, `maxPendingDeleteKeys`, `deletedKeyBytes`,
`compactDeletedKeyBytes` and `commitTimeout`. All are empty by default, which
means the gateway's own default. Ranges, defaults and what the chart refuses:
[incremental.md](incremental.md#limits).

## Registration

`register.sh` creates the warehouse, the admin user and the project, and grants
the admin role. It reads the endpoints and Secret names from the pipeline-api
Deployment, so external parts and renamed Secrets need no extra flags.

```bash
./scripts/register.sh --namespace datuplet \
  --admin-email you@example.com --admin-password "$ADMIN_PASSWORD"
```

Storage flags: [warehouse-setup.md](warehouse-setup.md); all flags:
`./scripts/register.sh --help`.

If it fails, fix the cause and run it again: re-running is safe and idempotent,
and a failed re-run leaves an existing project, its Lakekeeper project and grants
untouched.

| Mode | How |
|---|---|
| `--mode exec` (default) | `kubectl exec` into a pipeline-api pod. The values you pass, credentials included, are command arguments ([limitation](known-limitations.md#registration)) |
| `--mode job` | One-shot Jobs, for CI/CD without exec rights. Credentials go into a short-lived Secret that the script deletes |

In job mode the run's Jobs and Secret carry the label
`datuplet.io/register-run=<id>`, and a failed or interrupted run deletes them by
it. The Secret is also owned by the run's first Job, so if the script is killed,
Kubernetes deletes the Secret together with that Job, within half an hour.

`register.sh` refuses an S3 endpoint, and endpoint URLs in the Deployment, that
hold credentials (`user:password@`), a query or a fragment.

RBAC needed by whoever runs it, all in the release namespace:

| Resource | Verbs | Mode |
|---|---|---|
| `deployments` | get | both |
| `services` | get | both, optional: only for the login URL hint |
| `secrets`, name `datuplet-dev-object-store` | get | both, only for S3 when `--s3-access-key` or `--s3-secret-key` is missing; both keys are then read from the Secret, and the bucket when `--s3-bucket` is missing |
| `pods` | get, list | both |
| `pods/exec` | create, get | exec |
| `pods` | watch | job |
| `pods/log` | get | job |
| `secrets` | create, delete, list | job, `list` to delete by label |
| `jobs` | create, get, list, watch, delete | job |

Job pods carry `app.kubernetes.io/name=datuplet-register`, which the bundled
OpenFGA's ingress policy admits.

## Grant platform superadmin

Platform superadmins are the only users who may register/modify component
definitions and set pipeline `resources`/gateway knobs beyond the chart's
`pipelinePolicy` bounds. There is **no automated seed hook** in the chart (a
deliberate POC gap) — grant it once as a post-install step by `kubectl exec`ing
the same `admin grant` subcommand `register.sh` uses, this time with
`--superadmin`:

```bash
kubectl exec -n datuplet deploy/pipeline-api -- \
  pipeline-api admin grant --user admin@datuplet.local --superadmin \
  --openfga-url=http://openfga.datuplet.svc.cluster.local:8080
```

The subcommand's `--openfga-url` default points at an OpenFGA in namespace
`openfga`, so pass yours: `http://openfga.<namespace>.svc.cluster.local:8080` for
the bundled one, or your `external.openfga.httpUrl`.

Use the email of your admin user (`register.sh --admin-email`, default
`admin@datuplet.local`). The grant writes an FGA `server.admin` tuple; it is
idempotent and safe to re-run.

## Components overview

**pipeline-api** — stateless HTTP API. Defaults to 2 replicas. Handles login, pipeline
trigger, cancel, and browser UI.

**pipeline-observer** — single-replica K8s informer that mirrors PipelineRun status to the
Postgres `runs` table. Intentionally not scaled; 1 replica avoids concurrent-writer races
on the DB mirror. If the observer Pod is down, run status DB rows drift until it recovers —
pipeline runs still execute, only status reporting lags. See `docs/known-limitations.md` for the
recommended alert.

**pipeline-operator** — reconciles PipelineRun CRDs into component Pods; the Data
Gateway sidecar in each commits the tables.

## Credential model

Datuplet Deployments carry **zero long-lived S3 credentials** at runtime:

- Warehouse credentials (S3 access key + secret) flow as CLI arguments to
  `pipeline-api admin lakekeeper-bootstrap` and `attach-warehouse` during
  registration (`register.sh`). Pipeline-api forwards them to lakekeeper and
  keeps no record.
- Lakekeeper holds the warehouse credentials and vends short-lived STS credentials per
  request (scoped to the requesting run's token).
- Pipeline-api, pipeline-observer, pipeline-operator, and the Data Gateway sidecars all
  use lakekeeper-vended STS creds — never long-lived S3 keys from env or Secrets.

## Upgrade

There is no upgrade from the four-chart layout: install fresh.

`upgrade.sh` upgrades a one-chart install. It applies the chart's CRDs first
(helm never upgrades `crds/`), then upgrades the release:

```bash
./scripts/upgrade.sh --namespace datuplet
./scripts/upgrade.sh --namespace datuplet --from-repo --version vX.Y.Z
```

Without any `-f` and without `--with-dev-deps`, helm keeps the values of the last
install. With either, it starts from the chart defaults: pass all the values
files and the flag you installed with. `--with-dev-deps` upgrades `datuplet-dev`
first.

Upgrades are **forward-only**: no `--atomic`, no `helm rollback` (hook
Jobs, CRD applies, and DB migrations sit outside helm's rollback scope).
Recovery from a failed upgrade is: fix the cause, re-run the same command.

`register.sh` is NOT re-run on upgrade unless adding new warehouses or projects.

The bundled Lakekeeper reads its OpenFGA, OIDC and GCP settings (the
`lakekeeper-config` Secret) only at start. After `helm upgrade` and
`helm rollback`, the `lakekeeper-restart` hook Job writes the checksum of those
settings into the Lakekeeper pod template and waits for the rollout, so the pods
restart when they changed. The first upgrade to a chart with this hook restarts
them once. If you skip hooks (`--no-hooks`, or a tool that does not run them),
restart by hand after changing those settings:

```bash
kubectl rollout restart deployment/lakekeeper -n datuplet
```

The hook restarts only the catalog Deployment. If you enable the subchart's task
or optimize workers, restart those by hand too.

For later Lakekeeper upgrades, see "Lakekeeper upgrades" in
[docs/dependency-upgrades.md](dependency-upgrades.md).

## Uninstall

```bash
helm uninstall datuplet -n datuplet
helm uninstall datuplet-dev -n datuplet   # only if you used it
```

Left behind:

- Secrets `signing-key`, `datuplet-app-worker`, `openfga-api-key` and
  `lakekeeper-postgres-encryption`, and the `bootstrap` ServiceAccount, Role and
  RoleBinding of the hooks.
- The CRDs and their objects, and the per-project namespaces (`datuplet-<uuid>`).
- Your own Secrets, databases and bucket, untouched.
- Dev bundle: the volume claims `data-datuplet-dev-postgres-0` and
  `data-datuplet-dev-object-store-0`. Keep both or delete both: the databases
  describe the data in the object store.

To reinstall against the same databases, keep
`lakekeeper-postgres-encryption`; Lakekeeper cannot read its stored credentials
without that key.

## Local development (OrbStack)

```bash
make deploy-local
```

`make deploy-local` is image build + `install.sh`: it builds the service images
and the built-in component images
(`docker-build-k8s build-components-local`), then runs
`./scripts/install.sh --namespace datuplet --from-source --with-dev-deps -f-datuplet tests/local/values-local-datuplet.yaml`
(`deploy-local-helm`), which sets `image.pullPolicy=IfNotPresent` and
`components.registry=datuplet` so the freshly built local images are used
instead of pulling from a registry. OrbStack shares its image cache with the
cluster, so the build step only needs to run once — after that,
`make deploy-local-helm` alone re-applies chart changes without rebuilding.
`make undeploy-local` removes both releases and the namespace.

## Service URLs (OrbStack)

| Service | URL |
|---|---|
| Pipeline-api UI | `http://localhost:30081/ui/` |
| Pipeline-api REST | `http://localhost:30081/api/v1/` |

## Troubleshooting

**The install fails in a hook.**
`kubectl logs -n datuplet job/prerequisite-check` names a missing prerequisite
Secret. For a failed `pipeline-api-migrate`, check the URL in
`datuplet-pg-pipeline-api` and the role's rights.

**`helm install` hangs past timeout.**
Check pending Pods: `kubectl get pods -n datuplet`. Common causes:

- Image pull failures: `kubectl describe pod <pod> -n datuplet` → Events section.
- A database is unreachable or rejects the URL: see
  [troubleshooting](troubleshooting.md#6-postgres-is-unreachable-or-refuses-a-connection).

**`register.sh` times out waiting for authorization.**
Check that Lakekeeper's migration Job ran, then see
[troubleshooting](troubleshooting.md#2-authorized-routes-answer-503-authz_not_ready).

**register.sh fails.**
Fix the cause and re-run: it is safe and idempotent, and a failed re-run leaves an
existing project, its Lakekeeper project and grants untouched.

## Ad-hoc SQL query service

The ad-hoc SQL query service (browser console + `POST /api/v1/projects/{pid}/query`)
is **experimental but on by default** — the query-worker Pod is part of the
stock install's footprint, and `make deploy-local` / `docker-build-k8s` build
its image automatically. On a cluster that enforces NetworkPolicies it needs
[`networkPolicy.objectStoreEgress`](#networkpolicy-egress). To disable it,
set both `queryWorker.enabled=false` and `appWorker.enabled=false` (app-worker, on
by default, requires the query service, and rendering fails without it). The
laptop `datuplet-query` CLI remains a separate opt-in (`allowClientSideQuery=true`). See
[docs/ad-hoc-query.md](ad-hoc-query.md) for details.

## Further reading

- `docs/ad-hoc-query.md` — ad-hoc SQL query service (console, REST, CLI) + how to enable it.
- `docs/postgres-migrations.md` — DB migration discipline.
- `docs/dependency-upgrades.md` — dependency and Lakekeeper upgrades.
- `docs/known-limitations.md` — known limitations for 0.1.
