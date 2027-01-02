#!/usr/bin/env bash
# scripts/register.sh — RFC 014.9.3 post-install business-state bootstrap.
#
# Runs AFTER `helm install datuplet` is complete.
#
# Performs five idempotent steps in sequence:
#   1. pipeline-api admin lakekeeper-bootstrap  (warehouse + server-admin FGA tuple)
#   2. pipeline-api admin create-user            (admin user account)
#   3. pipeline-api admin create-project         (Datuplet project + FGA project_admin)
#   4. pipeline-api admin attach-warehouse       (associate warehouse with project)
#   5. pipeline-api admin grant                  (grant role to admin user on project)
#
# Endpoints and Secret names come from the deployed pipeline-api Deployment, so
# bundled and external OpenFGA / Lakekeeper and overridden Secret names need no
# flags here.
#
# Execution modes:
#   --mode exec (default): kubectl exec into the pipeline-api Pod.
#   --mode job:            spawn ephemeral one-shot Jobs. Use for CI/CD
#                          environments without exec privileges. It creates a
#                          short-lived Secret for the admin password and the S3
#                          keys, so that no Job spec holds them, and deletes it
#                          at the end. On failure or interruption it deletes
#                          the run's Jobs, then the Secret, by the label
#                          datuplet.io/register-run. The Secret is owned by the
#                          run's first Job, so Kubernetes removes it with that
#                          Job even when this script is killed.
#
# Usage:
#   scripts/register.sh [OPTIONS]
#
# Every option that takes a value accepts `--flag value` and `--flag=value`.
# No URL may contain credentials (user:password@), a query or a fragment.
#
# Required (or defaulted for POC):
#   --namespace        NS        Kubernetes namespace        (default: datuplet)
#
# Admin credentials (both must be provided together, or POC defaults are used):
#   --admin-email    EMAIL     Admin user email    (default: admin@datuplet.local — INSECURE POC)
#   --admin-password PASSWORD  Admin user password (default: changeme — INSECURE POC)
#
# Project / warehouse options:
#   --project-name   NAME      Datuplet project name        (default: default)
#   --warehouse-name NAME      Lakekeeper warehouse name    (default: datuplet)
#   --warehouse-type s3|gcs    Warehouse storage type       (default: s3)
#
# S3 options (for --warehouse-type=s3):
#   --s3-endpoint    URL       S3 endpoint URL
#                              (default: datuplet-dev's object store,
#                               http://datuplet-dev-object-store.<namespace>.svc.cluster.local:9000)
#   --s3-bucket      BUCKET    S3 bucket name
#                              (default: key 'bucket' of Secret datuplet-dev-object-store
#                               when the credentials come from it, else datuplet)
#   --s3-access-key  KEY       S3 access key
#                              (default: key 'accessKey' of Secret datuplet-dev-object-store)
#   --s3-secret-key  SECRET    S3 secret key
#                              (default: key 'secretKey' of Secret datuplet-dev-object-store)
#   --s3-region      REGION    S3 region                    (default: local-01)
#   --path-style               S3 path-style addressing     (default)
#   --no-path-style            S3 virtual-hosted-style addressing
#
# GCS options (for --warehouse-type=gcs):
#   --gcs-bucket            BUCKET   GCS bucket name (required)
#   --gcs-key-prefix        PREFIX   Optional key prefix under the bucket
#   --gcs-credential-type   TYPE     system-identity (default; WIF) | service-account-key
#   --gcs-sa-key-file       PATH     Path to a Google SA JSON key file
#                                    (required iff --gcs-credential-type=service-account-key)
#   --no-sts                         Disable STS-vended credentials; only with
#                                    --gcs-credential-type=service-account-key.
#                                    Refused for S3: attach-warehouse always
#                                    registers S3 warehouses with STS.
#
# Misc:
#   --mode exec|job            Execution mode               (default: exec)
#   --context KUBECONTEXT      kubectl context to use
#   --dry-run                  Print commands without executing
#   --help                     Show this help
#
# S3 credentials note:
#   The defaults are for the development bundle, charts/datuplet-dev.
#   If you use --s3-access-key / --s3-secret-key, the Secret is not consulted,
#   and --s3-bucket defaults to datuplet.

set -euo pipefail

# ─── Defaults ─────────────────────────────────────────────────────────────────
NAMESPACE="datuplet"
ADMIN_EMAIL="admin@datuplet.local"
ADMIN_PASSWORD="changeme"
PROJECT_NAME="default"
WAREHOUSE_NAME="datuplet"
WAREHOUSE_TYPE="s3"
S3_ENDPOINT=""
S3_BUCKET="datuplet"
S3_BUCKET_GIVEN="false"
S3_ACCESS_KEY=""
S3_SECRET_KEY=""
S3_REGION="local-01"
PATH_STYLE="true"
STS_ENABLED="true"
GCS_BUCKET=""
GCS_KEY_PREFIX=""
GCS_CREDENTIAL_TYPE="system-identity"
GCS_SA_KEY_FILE=""
MODE="exec"
KUBECTL_CONTEXT=""
DRY_RUN="false"

# ─── Argument parsing ──────────────────────────────────────────────────────────
while [[ $# -gt 0 ]]; do
  # --flag=value is read as --flag value.
  if [[ "$1" == --*=* ]]; then
    case "${1%%=*}" in
      --path-style|--no-path-style|--no-sts|--dry-run|--help)
        echo "ERROR: ${1%%=*} takes no value" >&2; exit 1 ;;
    esac
    set -- "${1%%=*}" "${1#*=}" "${@:2}"
  fi
  case "$1" in
    --namespace)        NAMESPACE="$2";        shift 2 ;;
    --admin-email)      ADMIN_EMAIL="$2";      shift 2 ;;
    --admin-password)   ADMIN_PASSWORD="$2";   shift 2 ;;
    --project-name)     PROJECT_NAME="$2";     shift 2 ;;
    --warehouse-name)   WAREHOUSE_NAME="$2";   shift 2 ;;
    --warehouse-type)   WAREHOUSE_TYPE="$2";   shift 2 ;;
    --s3-endpoint)      S3_ENDPOINT="$2";      shift 2 ;;
    --s3-bucket)        S3_BUCKET="$2"; S3_BUCKET_GIVEN="true"; shift 2 ;;
    --s3-access-key)    S3_ACCESS_KEY="$2";    shift 2 ;;
    --s3-secret-key)    S3_SECRET_KEY="$2";    shift 2 ;;
    --s3-region)        S3_REGION="$2";        shift 2 ;;
    --path-style)       PATH_STYLE="true";     shift 1 ;;
    --no-path-style)    PATH_STYLE="false";    shift 1 ;;
    --no-sts)           STS_ENABLED="false";   shift 1 ;;
    --gcs-bucket)         GCS_BUCKET="$2";          shift 2 ;;
    --gcs-key-prefix)     GCS_KEY_PREFIX="$2";      shift 2 ;;
    --gcs-credential-type) GCS_CREDENTIAL_TYPE="$2"; shift 2 ;;
    --gcs-sa-key-file)    GCS_SA_KEY_FILE="$2";     shift 2 ;;
    --mode)             MODE="$2";             shift 2 ;;
    --context)          KUBECTL_CONTEXT="$2";  shift 2 ;;
    --dry-run)          DRY_RUN="true";        shift 1 ;;
    --help|-h)
      grep '^#' "$0" | grep -v '^#!/' | sed 's/^# \{0,1\}//'
      exit 0
      ;;
    *) echo "Unknown option: $1" >&2; exit 1 ;;
  esac
done

# A URL ends up in Job specs, command lines and this script's output. The value
# is never printed: it may hold the credentials it is refused for.
check_url() {  # $1 = where the URL came from, $2 = the URL
  local userinfo='^([^/?#]*//)?[^/?#]*@'  # only in the authority: a path may have an @
  if [[ "$2" =~ $userinfo ]]; then
    echo "ERROR: $1 must not contain credentials (user:password@host)" >&2
    exit 1
  fi
  if [[ "$2" == *[?#]* ]]; then
    echo "ERROR: $1 must not contain a query string or a fragment" >&2
    exit 1
  fi
}
check_url --s3-endpoint "$S3_ENDPOINT"

# ─── Validate mode ────────────────────────────────────────────────────────────
if [[ "$MODE" != "exec" && "$MODE" != "job" ]]; then
  echo "ERROR: --mode must be 'exec' or 'job'" >&2
  exit 1
fi

# ─── Validate warehouse-type ─────────────────────────────────────────────────
if [[ "$WAREHOUSE_TYPE" != "s3" && "$WAREHOUSE_TYPE" != "gcs" ]]; then
  echo "ERROR: --warehouse-type must be 's3' or 'gcs' (got '${WAREHOUSE_TYPE}')" >&2
  exit 1
fi

# ─── Validate GCS args (fail fast before kubectl exec) ───────────────────────
if [[ "$WAREHOUSE_TYPE" == "gcs" ]]; then
  if [[ -z "$GCS_BUCKET" ]]; then
    echo "ERROR: --gcs-bucket is required with --warehouse-type=gcs" >&2
    exit 1
  fi
  case "$GCS_CREDENTIAL_TYPE" in
    system-identity|service-account-key) ;;
    *) echo "ERROR: --gcs-credential-type must be 'system-identity' or 'service-account-key' (got '${GCS_CREDENTIAL_TYPE}')" >&2; exit 1 ;;
  esac
  if [[ "$GCS_CREDENTIAL_TYPE" == "service-account-key" && -z "$GCS_SA_KEY_FILE" ]]; then
    echo "ERROR: --gcs-credential-type=service-account-key requires --gcs-sa-key-file" >&2
    exit 1
  fi
  if [[ "$GCS_CREDENTIAL_TYPE" == "system-identity" && "$STS_ENABLED" != "true" ]]; then
    # Mirrors gcsSpec.Validate (Slice 3 of v0.2.1): WIF requires STS downscoping.
    echo "ERROR: --gcs-credential-type=system-identity requires --sts-enabled (do not pass --no-sts)" >&2
    exit 1
  fi
fi

# pipeline-api's attach-warehouse, which creates the project's warehouse, turns
# STS on for S3 whatever it is told.
if [[ "$WAREHOUSE_TYPE" == "s3" && "$STS_ENABLED" != "true" ]]; then
  echo "ERROR: --no-sts does not work for S3: attach-warehouse registers the project's warehouse with STS-vended credentials. Remove the flag." >&2
  exit 1
fi

# ─── kubectl wrapper ──────────────────────────────────────────────────────────
KUBECTL="kubectl"
if [[ -n "$KUBECTL_CONTEXT" ]]; then
  KUBECTL="kubectl --context=${KUBECTL_CONTEXT}"
fi

# ─── Resolve the S3 credentials, bucket and endpoint ──────────────────────────
# charts/datuplet-dev names its object store's Secret and Service so. We use them
# unless overridden by flags.
DEV_OBJECT_STORE="datuplet-dev-object-store"

resolve_s3_defaults() {
  if [[ -z "$S3_ACCESS_KEY" ]] || [[ -z "$S3_SECRET_KEY" ]]; then
    echo "  Resolving S3 credentials from Secret '${DEV_OBJECT_STORE}' in namespace ${NAMESPACE}..."
    if S3_ACCESS_KEY_RAW=$($KUBECTL get secret -n "$NAMESPACE" "$DEV_OBJECT_STORE" \
        -o jsonpath='{.data.accessKey}' 2>/dev/null); then
      S3_ACCESS_KEY=$(printf '%s' "$S3_ACCESS_KEY_RAW" | base64 -d)
      S3_SECRET_KEY=$($KUBECTL get secret -n "$NAMESPACE" "$DEV_OBJECT_STORE" \
        -o jsonpath='{.data.secretKey}' | base64 -d)
      echo "  S3 credentials resolved from Secret."
      if [[ "$S3_BUCKET_GIVEN" != "true" ]]; then
        # Empty when the Secret has no such key: the default stays.
        local bucket
        bucket=$($KUBECTL get secret -n "$NAMESPACE" "$DEV_OBJECT_STORE" \
          -o jsonpath='{.data.bucket}' | base64 -d)
        S3_BUCKET="${bucket:-$S3_BUCKET}"
        echo "  S3 bucket: ${S3_BUCKET}"
      fi
    else
      echo "  WARNING: Secret '${DEV_OBJECT_STORE}' not found in namespace ${NAMESPACE}." >&2
      echo "  Pass --s3-access-key and --s3-secret-key explicitly." >&2
      if [[ "$DRY_RUN" != "true" ]]; then
        exit 1
      fi
      S3_ACCESS_KEY="${S3_ACCESS_KEY:-datuplet}"
      S3_SECRET_KEY="${S3_SECRET_KEY:-changeme}"
    fi
  fi
  if [[ -z "$S3_ENDPOINT" ]]; then
    S3_ENDPOINT="http://${DEV_OBJECT_STORE}.${NAMESPACE}.svc.cluster.local:9000"
    echo "  S3 endpoint defaulting to ${S3_ENDPOINT}"
  fi
}

# ─── Read the pipeline-api Deployment ─────────────────────────────────────────
# The chart renders every endpoint and Secret name this script needs into that
# Deployment. Reading it is all this does, so it also runs with --dry-run.
deployment_field() {  # $1 = jsonpath below .spec.template.spec, without braces
  $KUBECTL get deployment -n "$NAMESPACE" pipeline-api \
    -o jsonpath="{.spec.template.spec$1}"
}

container_field() {  # $1 = jsonpath below the pipeline-api container
  deployment_field ".containers[?(@.name==\"pipeline-api\")]$1"
}

require() {  # $1 = what is missing, $2 = its value
  if [[ -z "$2" ]]; then
    echo "ERROR: Deployment pipeline-api in namespace ${NAMESPACE} has no $1" >&2
    echo "  register.sh works with the Deployment the datuplet chart renders." >&2
    exit 1
  fi
}

env_value() {  # $1 = env var name → its literal value
  container_field ".env[?(@.name==\"$1\")].value"
}

env_secret() {  # $1 = env var name, $2 = name | key → from its secretKeyRef
  container_field ".env[?(@.name==\"$1\")].valueFrom.secretKeyRef.$2"
}

read_deployment() {
  if ! $KUBECTL get deployment -n "$NAMESPACE" pipeline-api -o name >/dev/null; then
    echo "ERROR: cannot read Deployment pipeline-api in namespace ${NAMESPACE}" >&2
    echo "  Install the datuplet chart first, or pass --namespace." >&2
    exit 1
  fi

  IMAGE=$(container_field ".image");                   require "container image" "$IMAGE"
  IMAGE_PULL_POLICY=$(container_field ".imagePullPolicy")
  IMAGE_PULL_SECRETS=$(deployment_field ".imagePullSecrets")
  TOLERATIONS=$(deployment_field ".tolerations")

  local catalog_url
  catalog_url=$(env_value DATUPLET_LAKEKEEPER_URL);    require "env DATUPLET_LAKEKEEPER_URL" "$catalog_url"
  OPENFGA_URL=$(env_value OPENFGA_URL);                require "env OPENFGA_URL" "$OPENFGA_URL"
  PUBLIC_URL=$(env_value PIPELINE_API_PUBLIC_URL)
  check_url "env DATUPLET_LAKEKEEPER_URL of Deployment pipeline-api" "$catalog_url"
  check_url "env OPENFGA_URL of Deployment pipeline-api" "$OPENFGA_URL"
  check_url "env PIPELINE_API_PUBLIC_URL of Deployment pipeline-api" "$PUBLIC_URL"
  # The management API is at the root. `admin lakekeeper-bootstrap` uses the URL
  # as it is, so it gets it without /catalog. The provisioning subcommands strip
  # one /catalog themselves (lakekeeper.New), so they get the catalog URL.
  CATALOG_URL="$catalog_url"
  MANAGEMENT_URL="${catalog_url%/}"
  MANAGEMENT_URL="${MANAGEMENT_URL%/catalog}"
  LAKEKEEPER_BUNDLED="false"
  if [[ "$catalog_url" == "http://lakekeeper.${NAMESPACE}.svc.cluster.local:8181/catalog" ]]; then
    LAKEKEEPER_BUNDLED="true"
  fi

  DB_SECRET=$(env_secret DATABASE_URL name);           require "Secret reference for DATABASE_URL" "$DB_SECRET"
  DB_SECRET_KEY=$(env_secret DATABASE_URL key);        require "Secret key for DATABASE_URL" "$DB_SECRET_KEY"
  FGA_SECRET=$(env_secret OPENFGA_API_KEY name);       require "Secret reference for OPENFGA_API_KEY" "$FGA_SECRET"
  FGA_SECRET_KEY=$(env_secret OPENFGA_API_KEY key);    require "Secret key for OPENFGA_API_KEY" "$FGA_SECRET_KEY"
  STORE_NAME=$(env_value OPENFGA_STORE_NAME);          require "env OPENFGA_STORE_NAME" "$STORE_NAME"
  MODEL_VERSION=$(env_value OPENFGA_MODEL_VERSION);    require "env OPENFGA_MODEL_VERSION" "$MODEL_VERSION"

  SIGNING_KEY_FILE=$(env_value SIGNING_KEY_FILE);      require "env SIGNING_KEY_FILE" "$SIGNING_KEY_FILE"
  SIGNING_KEY_ID=$(env_value SIGNING_KEY_ID)   # empty: the binary's default
  SIGNING_KEY_MOUNT=$(container_field '.volumeMounts[?(@.name=="signing-key")].mountPath')
  require "volumeMount signing-key" "$SIGNING_KEY_MOUNT"
  SIGNING_KEY_SECRET=$(deployment_field '.volumes[?(@.name=="signing-key")].secret.secretName')
  require "Secret volume signing-key" "$SIGNING_KEY_SECRET"
}

# ─── Resolve pipeline-api Pod name ───────────────────────────────────────────
# The pipeline-api-migrate Job's Pod carries the Deployment's labels too (the
# NetworkPolicies select by them), so Job Pods are excluded by their job-name
# labels. Of the rest, take a Ready one that is not being deleted.
resolve_pipeline_api_pod() {
  local selector='app.kubernetes.io/name=pipeline-api,!job-name,!batch.kubernetes.io/job-name'
  local name deleting ready
  while IFS='|' read -r name deleting ready; do
    if [[ -n "$name" && -z "$deleting" && "$ready" == "True" ]]; then
      echo "$name"
      return 0
    fi
  done < <($KUBECTL get pods -n "$NAMESPACE" -l "$selector" \
    --field-selector=status.phase=Running \
    -o jsonpath='{range .items[*]}{.metadata.name}|{.metadata.deletionTimestamp}|{.status.conditions[?(@.type=="Ready")].status}{"\n"}{end}')
  echo "ERROR: No Ready pipeline-api Pod found in namespace ${NAMESPACE}" >&2
  echo "  Check: kubectl get pods -n ${NAMESPACE} -l app.kubernetes.io/name=pipeline-api" >&2
  exit 1
}

# Arguments as they are safe to print.
redacted() {
  local arg
  for arg in "$@"; do
    case "$arg" in
      --password=*|--s3-access-key=*|--s3-secret-key=*) printf '%s=<redacted> ' "${arg%%=*}" ;;
      *) printf '%s ' "$arg" ;;
    esac
  done
}

# ─── exec-mode runner ─────────────────────────────────────────────────────────
# Runs a pipeline-api admin subcommand by kubectl exec into the pipeline-api Pod.
# The Pod already has SIGNING_KEY_FILE, DATABASE_URL, OPENFGA_URL, OPENFGA_API_KEY,
# OPENFGA_STORE_NAME, OPENFGA_MODEL_VERSION set via the Deployment; the admin
# subcommands resolve store_id + model_id from these.
exec_admin() {
  local pod="$1"; shift
  local subcommand="$1"; shift
  echo "  kubectl exec ${pod}: pipeline-api admin ${subcommand} $(redacted "$@")"
  if [[ "$DRY_RUN" != "true" ]]; then
    $KUBECTL exec -n "$NAMESPACE" "$pod" -c pipeline-api -- \
      /usr/local/bin/pipeline-api admin "$subcommand" "$@"
  fi
}

# ─── job-mode runner ─────────────────────────────────────────────────────────
# Spawns an ephemeral Job using the pipeline-api image from the Deployment,
# runs the admin subcommand inside, then waits for completion.

ADMIN_WAIT_SECONDS=120
# Names and labels what this run creates, so that concurrent runs do not collide
# and cleanup finds its own, also after a create whose outcome is unknown.
RUN_ID=$(od -An -N6 -tx1 /dev/urandom | tr -d ' \n')
RUN_LABEL="datuplet.io/register-run"
RUN_SELECTOR="${RUN_LABEL}=${RUN_ID}"
# The bundled openfga-ingress NetworkPolicy admits Pods by the first two.
JOB_LABELS="{\"app.kubernetes.io/name\":\"datuplet-register\",\"app.kubernetes.io/part-of\":\"datuplet\",\"${RUN_LABEL}\":\"${RUN_ID}\"}"
# How long the Job that owns the Secret stays after it finishes. It must cover
# the admin Jobs that follow it: five, of at most 150 s each.
OWNER_TTL_SECONDS=1200
# Set before the first create: until then there is nothing to clean up.
CREATING=""
CREDS_SECRET=""

json_string() {  # $1 → a quoted JSON string
  local s=${1//\\/\\\\}
  printf '"%s"' "${s//\"/\\\"}"
}

secret_env() {  # $1 = env name, $2 = Secret, $3 = key
  printf '{"name":%s,"valueFrom":{"secretKeyRef":{"name":%s,"key":%s}}}' \
    "$(json_string "$1")" "$(json_string "$2")" "$(json_string "$3")"
}

value_env() {  # $1 = env name, $2 = value
  printf '{"name":%s,"value":%s}' "$(json_string "$1")" "$(json_string "$2")"
}

# On failure the Jobs go first, as their Pods read the Secret. On success they
# are left to their TTLs, so that their logs can still be read.
cleanup() {
  local status=$?
  trap '' INT TERM
  [[ -n "$CREATING" ]] || return 0
  if [[ "$status" != 0 ]]; then
    $KUBECTL delete jobs -n "$NAMESPACE" -l "$RUN_SELECTOR" --ignore-not-found \
      --cascade=foreground --timeout=60s >/dev/null \
      || echo "WARNING: delete the Jobs labelled ${RUN_SELECTOR} in namespace ${NAMESPACE} by hand" >&2
  fi
  $KUBECTL delete secrets -n "$NAMESPACE" -l "$RUN_SELECTOR" --ignore-not-found \
    --wait=false --request-timeout=30s >/dev/null \
    || echo "WARNING: delete the Secrets labelled ${RUN_SELECTOR} in namespace ${NAMESPACE} by hand" >&2
}

exit_on_signals() {
  trap 'exit 130' INT
  trap 'exit 143' TERM
}
trap cleanup EXIT
exit_on_signals

# create_owned <manifest> — `kubectl create`, with INT and TERM held back so that
# the caller can record what was created before the script exits. A signal to
# the process group would still kill kubectl after the API server has the
# object, so kubectl runs in a process group of its own (set -m), bounded by the
# request timeout.
PENDING_EXIT=0
create_owned() {
  trap 'PENDING_EXIT=130' INT
  trap 'PENDING_EXIT=143' TERM
  printf '%s' "$1" | (trap '' INT TERM; set -m; $KUBECTL create -n "$NAMESPACE" --request-timeout=30s -f - & wait $!)
}
created() {  # ends the hold that create_owned started
  exit_on_signals
  if [[ "$PENDING_EXIT" != 0 ]]; then
    exit "$PENDING_EXIT"
  fi
}

b64() { printf '%s' "$1" | base64 | tr -d '\n'; }

# A Job's args are readable by anyone who can read Jobs, so the values go into a
# Secret and the args name env vars, which Kubernetes expands. The manifest goes
# through stdin to stay out of `ps`. The Secret's owner is a Job with a deadline
# and a TTL: Kubernetes deletes the Secret with it if this script never does.
create_creds_secret() {  # $1 = the owner Job
  local name="register-credentials-${RUN_ID}" manifest uid
  uid=$($KUBECTL get job -n "$NAMESPACE" "$1" -o jsonpath='{.metadata.uid}')
  if [[ -z "$uid" ]]; then
    echo "ERROR: Job $1 in namespace ${NAMESPACE} has no uid" >&2
    exit 1
  fi
  manifest=$(printf '{"apiVersion":"v1","kind":"Secret","metadata":{"name":"%s","labels":%s,"ownerReferences":[{"apiVersion":"batch/v1","kind":"Job","name":"%s","uid":"%s"}]},"data":{"admin-password":"%s","s3-access-key":"%s","s3-secret-key":"%s"}}' \
    "$name" "$JOB_LABELS" "$1" "$uid" \
    "$(b64 "$ADMIN_PASSWORD")" "$(b64 "$S3_ACCESS_KEY")" "$(b64 "$S3_SECRET_KEY")")
  if create_owned "$manifest" >/dev/null; then
    CREDS_SECRET="$name"
  else
    created
    echo "ERROR: cannot create Secret ${name} in namespace ${NAMESPACE}" >&2
    exit 1
  fi
  created
}

# create_job <name> <extra JSON patch ops or ""> <command...>
# kubectl create job has no --env/--volume flags, and a Job's spec.template is
# immutable once the Job exists. Render it client-side, patch it locally, then
# create the finished Job. The Deployment's pull settings and tolerations apply
# to the Job too.
create_job() {
  local name="$1" extra="$2"; shift 2
  local ops
  ops="{\"op\":\"add\",\"path\":\"/metadata/labels\",\"value\":${JOB_LABELS}}"
  ops+=",{\"op\":\"add\",\"path\":\"/spec/template/metadata\",\"value\":{\"labels\":${JOB_LABELS}}}"
  if [[ -n "$IMAGE_PULL_POLICY" ]]; then
    ops+=",{\"op\":\"add\",\"path\":\"/spec/template/spec/containers/0/imagePullPolicy\",\"value\":$(json_string "$IMAGE_PULL_POLICY")}"
  fi
  if [[ -n "$IMAGE_PULL_SECRETS" ]]; then
    ops+=",{\"op\":\"add\",\"path\":\"/spec/template/spec/imagePullSecrets\",\"value\":${IMAGE_PULL_SECRETS}}"
  fi
  if [[ -n "$TOLERATIONS" ]]; then
    ops+=",{\"op\":\"add\",\"path\":\"/spec/template/spec/tolerations\",\"value\":${TOLERATIONS}}"
  fi
  if [[ -n "$extra" ]]; then
    ops+=",${extra}"
  fi
  local manifest
  manifest=$($KUBECTL create job -n "$NAMESPACE" "$name" \
    --image="$IMAGE" --dry-run=client -o json -- "$@" \
  | $KUBECTL patch --local -f - -o json --type=json -p="[${ops}]")
  CREATING="true"
  if ! create_owned "$manifest"; then
    created
    echo "ERROR: cannot create Job ${name} in namespace ${NAMESPACE}" >&2
    exit 1
  fi
  created
}

job_admin() {
  local subcommand="$1"; shift
  local job_name
  job_name="register-${subcommand}-${RUN_ID}"

  echo "  Spawning Job ${job_name}: pipeline-api admin ${subcommand} $(redacted "$@")"
  if [[ "$DRY_RUN" == "true" ]]; then
    echo "[dry-run] would create Job ${job_name}"
    return 0
  fi

  local env args=() arg dollar='$'
  env="$(secret_env DATABASE_URL "$DB_SECRET" "$DB_SECRET_KEY")"
  env+=",$(secret_env OPENFGA_API_KEY "$FGA_SECRET" "$FGA_SECRET_KEY")"
  env+=",$(value_env SIGNING_KEY_FILE "$SIGNING_KEY_FILE")"
  env+=",$(value_env SIGNING_KEY_ID "$SIGNING_KEY_ID")"
  env+=",$(value_env OPENFGA_URL "$OPENFGA_URL")"
  env+=",$(value_env OPENFGA_STORE_NAME "$STORE_NAME")"
  env+=",$(value_env OPENFGA_MODEL_VERSION "$MODEL_VERSION")"
  for arg in "$@"; do
    # Kubernetes expands $(VAR) in a Job's command and reads $$ as a literal $.
    # Only the placeholders set below are meant to be expanded.
    arg=${arg//"$dollar"/$dollar$dollar}
    case "$arg" in
      --password=*)
        env+=",$(secret_env REGISTER_ADMIN_PASSWORD "$CREDS_SECRET" admin-password)"
        arg='--password=$(REGISTER_ADMIN_PASSWORD)' ;;
      --s3-access-key=*)
        env+=",$(secret_env REGISTER_S3_ACCESS_KEY "$CREDS_SECRET" s3-access-key)"
        arg='--s3-access-key=$(REGISTER_S3_ACCESS_KEY)' ;;
      --s3-secret-key=*)
        env+=",$(secret_env REGISTER_S3_SECRET_KEY "$CREDS_SECRET" s3-secret-key)"
        arg='--s3-secret-key=$(REGISTER_S3_SECRET_KEY)' ;;
    esac
    args+=("$arg")
  done

  local ops
  ops="{\"op\":\"add\",\"path\":\"/spec/template/spec/containers/0/env\",\"value\":[${env}]}"
  ops+=",{\"op\":\"add\",\"path\":\"/spec/template/spec/volumes\",\"value\":[{\"name\":\"signing-key\",\"secret\":{\"secretName\":$(json_string "$SIGNING_KEY_SECRET")}}]}"
  ops+=",{\"op\":\"add\",\"path\":\"/spec/template/spec/containers/0/volumeMounts\",\"value\":[{\"name\":\"signing-key\",\"mountPath\":$(json_string "$SIGNING_KEY_MOUNT"),\"readOnly\":true}]}"
  # The deadline stops the Job if this script is killed outright. It is longer
  # than the wait, so the Pod is still there when its logs are printed.
  ops+=",{\"op\":\"add\",\"path\":\"/spec/activeDeadlineSeconds\",\"value\":$((ADMIN_WAIT_SECONDS + 30))}"
  ops+=',{"op":"add","path":"/spec/ttlSecondsAfterFinished","value":600}'
  create_job "$job_name" "$ops" /usr/local/bin/pipeline-api admin "$subcommand" "${args[@]}"

  echo "  Waiting for Job ${job_name} to complete..."
  if ! $KUBECTL wait job -n "$NAMESPACE" "$job_name" \
    --for=condition=complete --timeout="${ADMIN_WAIT_SECONDS}s"; then
    echo "ERROR: Job ${job_name} did not complete; its log:" >&2
    $KUBECTL logs -n "$NAMESPACE" "job/${job_name}" >&2 || true
    exit 1
  fi
  echo "  Job ${job_name} succeeded."
}

# ─── Wait for pipeline-api authorization ─────────────────────────────────────
# pipeline-api resolves the FGA model in the background once Lakekeeper's
# migrate has installed it; /healthz/authz answers 503 until then. It answers
# 200 {"authz":"disabled"} when no model version is configured: never ready.
AUTHZ_WAIT_SECONDS=300

wait_for_authz() {
  local url="http://127.0.0.1:8081/healthz/authz"
  if [[ "$MODE" == "job" ]]; then
    url="http://pipeline-api.${NAMESPACE}.svc.cluster.local:8081/healthz/authz"
  fi
  local probe="end=\$((\$(date +%s)+${AUTHZ_WAIT_SECONDS}))
while :; do
  case \"\$(wget -q -T 5 -O - ${url})\" in
    *'\"authz\":\"ready\"'*) exit 0 ;;
    *'\"authz\":\"disabled\"'*)
      echo 'ERROR: pipeline-api runs with authorization disabled; set fgaModel.version on the datuplet chart' >&2
      exit 2 ;;
  esac
  [ \$(date +%s) -lt \$end ] || exit 1
  sleep 5
done"

  echo ">> Waiting for pipeline-api authorization (up to ${AUTHZ_WAIT_SECONDS}s)..."
  if [[ "$DRY_RUN" == "true" ]]; then
    echo "[dry-run] would poll ${url}"
    return 0
  fi

  local ok="true"
  if [[ "$MODE" == "exec" ]]; then
    $KUBECTL exec -n "$NAMESPACE" "$PIPELINE_API_POD" -c pipeline-api -- sh -c "$probe" || ok="false"
  else
    local job_name ops
    job_name="register-wait-authz-${RUN_ID}"
    ops='{"op":"add","path":"/spec/backoffLimit","value":0}'
    ops+=",{\"op\":\"add\",\"path\":\"/spec/activeDeadlineSeconds\",\"value\":$((AUTHZ_WAIT_SECONDS + 60))}"
    ops+=",{\"op\":\"add\",\"path\":\"/spec/ttlSecondsAfterFinished\",\"value\":${OWNER_TTL_SECONDS}}"
    create_job "$job_name" "$ops" sh -c "$probe"
    create_creds_secret "$job_name"
    local conditions="" end=$(($(date +%s) + AUTHZ_WAIT_SECONDS + 90))
    until [[ "$conditions" == *Complete* || "$conditions" == *Failed* || $(date +%s) -ge $end ]]; do
      sleep 2
      conditions=$($KUBECTL get job -n "$NAMESPACE" "$job_name" \
        -o jsonpath='{.status.conditions[?(@.status=="True")].type}' || true)
    done
    if [[ "$conditions" != *Complete* ]]; then
      $KUBECTL logs -n "$NAMESPACE" "job/${job_name}" >&2 || true
      ok="false"
    fi
  fi
  if [[ "$ok" != "true" ]]; then
    echo "ERROR: pipeline-api authorization not ready (waited up to ${AUTHZ_WAIT_SECONDS}s)" >&2
    if [[ "$LAKEKEEPER_BUNDLED" == "true" ]]; then
      echo "  Did the lakekeeper-db-migration Job complete?" >&2
      echo "  Check: kubectl get jobs -n ${NAMESPACE} -l app.kubernetes.io/component=db-migration" >&2
    else
      echo "  Lakekeeper is external. Did its 'lakekeeper migrate' install model ${MODEL_VERSION}" >&2
      echo "  into the OpenFGA store '${STORE_NAME}', and can pipeline-api reach OpenFGA?" >&2
    fi
    echo "  Check: kubectl logs -n ${NAMESPACE} deployment/pipeline-api" >&2
    exit 1
  fi
}

# ─── Dispatch an admin subcommand via the configured mode ─────────────────────
run_admin() {
  local subcommand="$1"; shift
  if [[ "$MODE" == "exec" ]]; then
    exec_admin "$PIPELINE_API_POD" "$subcommand" "$@"
  else
    job_admin "$subcommand" "$@"
  fi
}

# ─── Warn about insecure POC defaults ─────────────────────────────────────────
if [[ "$ADMIN_EMAIL" == "admin@datuplet.local" || "$ADMIN_PASSWORD" == "changeme" ]]; then
  echo "WARNING: Using insecure POC default admin credentials." >&2
  echo "         Pass --admin-email and --admin-password for production installs." >&2
fi

echo "=== Datuplet register.sh ==="
echo "  mode:             ${MODE}"
echo "  namespace:        ${NAMESPACE}"
echo "  project-name:     ${PROJECT_NAME}"
echo "  warehouse-name:   ${WAREHOUSE_NAME}"
echo "  warehouse-type:   ${WAREHOUSE_TYPE}"
echo ""

echo ">> Reading the pipeline-api Deployment..."
read_deployment

# ─── Resolve pipeline-api Pod (exec mode only) ───────────────────────────────
PIPELINE_API_POD=""
if [[ "$MODE" == "exec" ]]; then
  echo ">> Resolving pipeline-api Pod..."
  PIPELINE_API_POD=$(resolve_pipeline_api_pod)
  echo "   Pod: ${PIPELINE_API_POD}"
fi

# ─── Resolve the S3 defaults ─────────────────────────────────────────────────
if [[ "$WAREHOUSE_TYPE" == "s3" ]] && [[ "$DRY_RUN" != "true" ]]; then
  resolve_s3_defaults
elif [[ "$WAREHOUSE_TYPE" == "s3" ]] && [[ "$DRY_RUN" == "true" ]]; then
  S3_ACCESS_KEY="${S3_ACCESS_KEY:-datuplet}"
  S3_SECRET_KEY="${S3_SECRET_KEY:-changeme}"
  S3_ENDPOINT="${S3_ENDPOINT:-http://${DEV_OBJECT_STORE}.${NAMESPACE}.svc.cluster.local:9000}"
fi

# ─── Shared flags for lakekeeper+openfga connectivity ────────────────────────
# These are injected via env vars in exec mode (the Pod env already has them).
# In job mode they're passed explicitly; exec mode also accepts them as flags
# for clarity (pipeline-api reads them from env when flags are absent).
LK_FLAGS=(
  "--lakekeeper-url=${MANAGEMENT_URL}"
  "--signing-key-file=${SIGNING_KEY_FILE}"
)
PROVISIONING_FLAGS=(
  "--signing-key-file=${SIGNING_KEY_FILE}"
  "--lakekeeper-url=${CATALOG_URL}"
  "--openfga-url=${OPENFGA_URL}"
)

# ─── Warehouse-type-specific flag arrays ─────────────────────────────────────
# Exactly one of these is populated based on $WAREHOUSE_TYPE; Steps 1 and 4
# splice in $WAREHOUSE_FLAGS which is just a pointer to whichever is set.
S3_FLAGS=()
GCS_FLAGS=()
if [[ "$WAREHOUSE_TYPE" == "s3" ]]; then
  S3_FLAGS=(
    "--type=s3"
    "--bucket=${S3_BUCKET}"
    "--s3-region=${S3_REGION}"
    "--s3-endpoint=${S3_ENDPOINT}"
    "--s3-access-key=${S3_ACCESS_KEY}"
    "--s3-secret-key=${S3_SECRET_KEY}"
  )
  # The subcommands default both to on, so off has to be said.
  if [[ "$PATH_STYLE" == "true" ]]; then
    S3_FLAGS+=("--path-style")
  else
    S3_FLAGS+=("--path-style=false")
  fi
  S3_FLAGS+=("--sts-enabled")
elif [[ "$WAREHOUSE_TYPE" == "gcs" ]]; then
  GCS_FLAGS=(
    "--type=gcs"
    "--gcs-bucket=${GCS_BUCKET}"
    "--gcs-credential-type=${GCS_CREDENTIAL_TYPE}"
  )
  if [[ -n "$GCS_KEY_PREFIX" ]]; then
    GCS_FLAGS+=("--gcs-key-prefix=${GCS_KEY_PREFIX}")
  fi
  if [[ "$GCS_CREDENTIAL_TYPE" == "service-account-key" ]]; then
    GCS_FLAGS+=("--gcs-sa-key-file=${GCS_SA_KEY_FILE}")
  fi
  if [[ "$STS_ENABLED" == "true" ]]; then
    GCS_FLAGS+=("--sts-enabled")
  else
    GCS_FLAGS+=("--sts-enabled=false")
  fi
fi

echo ""
wait_for_authz

# ═════════════════════════════════════════════════════════════════════════════
# Step 1: lakekeeper-bootstrap
# Creates the lakekeeper warehouse + writes the server-admin FGA tuple.
# Flags (actual flag names from adminLakekeeperBootstrap):
#   --lakekeeper-url, --warehouse-name, --type, --bucket, --s3-region,
#   --s3-endpoint, --path-style, --sts-enabled, --s3-access-key,
#   --s3-secret-key, --signing-key-file, --key-id, --audience
# OPENFGA_URL + OPENFGA_API_KEY + OPENFGA_STORE_NAME are consumed from env
# by adminLakekeeperBootstrap (reads os.Getenv — not flags).
# In exec mode, these are already in the Pod's environment.
# ─────────────────────────────────────────────────────────────────────────────
echo ""
echo ">> Step 1: lakekeeper-bootstrap"
run_admin lakekeeper-bootstrap \
  "${LK_FLAGS[@]}" \
  "--warehouse-name=${WAREHOUSE_NAME}" \
  "${S3_FLAGS[@]}" "${GCS_FLAGS[@]}"

# ═════════════════════════════════════════════════════════════════════════════
# Step 2: create-user
# Flags: --email, --password
# ─────────────────────────────────────────────────────────────────────────────
echo ""
echo ">> Step 2: create-user (${ADMIN_EMAIL})"
run_admin create-user \
  "--email=${ADMIN_EMAIL}" \
  "--password=${ADMIN_PASSWORD}"

# ═════════════════════════════════════════════════════════════════════════════
# Step 3: create-project
# Flags: --name, --creator-email (+ provisioning flags for lakekeeper/openfga)
# Resolve creator-email from the admin email (the user we just created).
# ─────────────────────────────────────────────────────────────────────────────
echo ""
echo ">> Step 3: create-project (${PROJECT_NAME})"
run_admin create-project \
  "${PROVISIONING_FLAGS[@]}" \
  "--name=${PROJECT_NAME}" \
  "--creator-email=${ADMIN_EMAIL}"

# ═════════════════════════════════════════════════════════════════════════════
# Step 4: attach-warehouse
# Associates the project with the warehouse created in Step 1.
# Flags: --project, --warehouse, --type, S3 flags (+ provisioning flags)
# Note: --warehouse in attach-warehouse maps to the warehouse name in
#       lakekeeper (adminAttachWarehouse flag: --warehouse).
# ─────────────────────────────────────────────────────────────────────────────
echo ""
echo ">> Step 4: attach-warehouse (${WAREHOUSE_NAME} → ${PROJECT_NAME})"
run_admin attach-warehouse \
  "${PROVISIONING_FLAGS[@]}" \
  "--project=${PROJECT_NAME}" \
  "--warehouse=${WAREHOUSE_NAME}" \
  "${S3_FLAGS[@]}" "${GCS_FLAGS[@]}"

# ═════════════════════════════════════════════════════════════════════════════
# Step 5: grant
# Grants admin role to the admin user on the project.
# Flags: --user (email), --project, --role (+ provisioning flags)
# ─────────────────────────────────────────────────────────────────────────────
echo ""
echo ">> Step 5: grant admin on ${PROJECT_NAME} to ${ADMIN_EMAIL}"
run_admin grant \
  "${PROVISIONING_FLAGS[@]}" \
  "--user=${ADMIN_EMAIL}" \
  "--project=${PROJECT_NAME}" \
  "--role=admin"

echo ""
echo "=== register.sh complete ==="
node_port=$($KUBECTL get service -n "$NAMESPACE" pipeline-api \
  -o jsonpath='{.spec.ports[0].nodePort}' 2>/dev/null || true)
if [[ -n "$PUBLIC_URL" && "$PUBLIC_URL" != *.svc.cluster.local:* ]]; then
  echo "  Login at: ${PUBLIC_URL%/}/ui/login"
elif [[ -n "$node_port" ]]; then
  echo "  Login at: http://localhost:${node_port}/ui/login"
else
  echo "  Login at: http://localhost:8081/ui/login after"
  echo "            kubectl port-forward -n ${NAMESPACE} service/pipeline-api 8081:8081"
fi
echo "  Email:    ${ADMIN_EMAIL}"
if [[ "$ADMIN_PASSWORD" == "changeme" ]]; then
  echo "  Password: changeme"
fi
