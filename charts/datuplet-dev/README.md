# datuplet-dev — development only

One Postgres and one RustFS object store, so that Datuplet can be tried on kind
or OrbStack and tested in CI. Fixed passwords, one replica, no TLS, no backups.
**Do not use it in production**: bring your own Postgres and object store there
(see `docs/install.md` in the Datuplet repository).

It creates, in the release namespace:

- Postgres (`datuplet-dev-postgres:5432`) with one database and role each for
  pipeline-api, OpenFGA and Lakekeeper;
- the Secrets `datuplet-pg-pipeline-api`, `datuplet-pg-openfga` and
  `datuplet-pg-lakekeeper`, each with a connection URL under the key `uri` —
  the names the `datuplet` chart expects;
- RustFS, an S3-compatible object store (`datuplet-dev-object-store:9000`,
  region `local-01`), with one bucket (`objectStore.bucket`, default `datuplet`).
  The Secret `datuplet-dev-object-store` has its credentials and its name, keys
  `accessKey`, `secretKey` and `bucket`; `scripts/register.sh` reads them. Leave
  the store out with `objectStore.enabled=false`.

Install it before `datuplet`, and give `datuplet` the egress rules for it:

From a clone, `charts/datuplet` needs its two subcharts downloaded first:

```bash
helm repo add openfga https://openfga.github.io/helm-charts
helm repo add lakekeeper https://lakekeeper.github.io/lakekeeper-charts
helm dependency build charts/datuplet

helm install datuplet-dev charts/datuplet-dev -n datuplet --create-namespace --wait
helm install datuplet charts/datuplet -n datuplet --wait --wait-for-jobs --timeout 15m \
  -f charts/datuplet-dev/values-for-datuplet.yaml
```

`scripts/install.sh --with-dev-deps` does both, and registers the warehouse.
