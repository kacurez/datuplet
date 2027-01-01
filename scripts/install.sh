#!/usr/bin/env bash
# scripts/install.sh — RFC 024 W1: the single tested install entrypoint.
#
# Installs the datuplet chart (with OpenFGA and Lakekeeper as subcharts), then
# runs register.sh. Postgres and the object store are yours to provide, see
# docs/install.md; on a development cluster --with-dev-deps installs
# throwaway ones first (chart datuplet-dev). Idempotent: helm upgrade
# --install throughout; register.sh subcommands are idempotent by design.
#
# From a repo checkout (default):   scripts/install.sh --with-dev-deps
# From the published helm repo:     scripts/install.sh --from-repo --version v0.8.0
set -euo pipefail

SCRIPT_DIR=$(cd "$(dirname "$0")" && pwd)
REPO_ROOT=$(cd "$SCRIPT_DIR/.." && pwd)
HELM_REPO_URL="${DATUPLET_HELM_REPO:-https://kacurez.github.io/datuplet}"

NAMESPACE=datuplet
MODE=from-source
VERSION=""
REGISTER_MODE=exec
SKIP_REGISTER=false
PREFLIGHT_ONLY=false
DRY_RUN=false
WITH_DEV_DEPS=false
COMMON_VALUES=() DEV_VALUES=() DATUPLET_VALUES=()
REGISTER_ARGS=()

usage() { sed -n '3,11p' "$0"; cat <<'EOF'

Options:
  --namespace NS          Target namespace (default: datuplet)
  --from-source           Install ./charts from this checkout (default)
  --from-repo             Install published charts from the helm repo
  --version X.Y.Z|vX.Y.Z  Chart version (required with --from-repo)
  --with-dev-deps         DEVELOPMENT ONLY: install datuplet-dev (Postgres and
                          MinIO) first and point datuplet at it. Pass it on every
                          re-run of an install that used it: with values files
                          and without this flag, such a re-run is refused
  -f FILE                 Values file applied to every chart (repeatable)
  -f-dev FILE             Values for datuplet-dev only (repeatable)
  -f-datuplet FILE        Values for datuplet only, subcharts included (repeatable)
  --register-mode M       exec|job — forwarded to register.sh --mode (default: exec)
  --skip-register         Stop after the helm install
  --preflight-only        Run preflight checks, then exit 0
  --dry-run               Print every mutating command instead of executing
  -- ARGS...              Everything after -- is forwarded to register.sh
EOF
}

die() { echo "ERROR: $*" >&2; exit 1; }
run() { if $DRY_RUN; then echo "+ $*"; else "$@"; fi; }

while [ $# -gt 0 ]; do
  case "$1" in
    --namespace)     NAMESPACE=$2; shift 2 ;;
    --from-source)   MODE=from-source; shift ;;
    --from-repo)     MODE=from-repo; shift ;;
    --version)       VERSION=${2#v}; shift 2 ;;
    -f)              COMMON_VALUES+=("$2"); shift 2 ;;
    -f-dev)          DEV_VALUES+=("$2"); shift 2 ;;
    -f-datuplet)     DATUPLET_VALUES+=("$2"); shift 2 ;;
    --with-dev-deps) WITH_DEV_DEPS=true; shift ;;
    --register-mode) REGISTER_MODE=$2; shift 2 ;;
    --skip-register) SKIP_REGISTER=true; shift ;;
    --preflight-only) PREFLIGHT_ONLY=true; shift ;;
    --dry-run)       DRY_RUN=true; shift ;;
    -h|--help)       usage; exit 0 ;;
    --)              shift; REGISTER_ARGS=("$@"); break ;;
    *)               usage >&2; die "unknown flag: $1" ;;
  esac
done

CHARTS="datuplet"
if $WITH_DEV_DEPS; then
  CHARTS="datuplet-dev datuplet"
elif [ ${#DEV_VALUES[@]} -gt 0 ]; then
  die "-f-dev needs --with-dev-deps"
fi

# 0 when the datuplet-dev release exists, 1 when helm says it does not. Any other
# helm failure stops the run: guessing "absent" would drop the dev bundle's rules.
dev_release_installed() {
  local err
  if err=$(helm status -n "$NAMESPACE" datuplet-dev 2>&1 >/dev/null); then return 0; fi
  case "$err" in *"release: not found"*) return 1 ;; esac
  die "cannot tell whether datuplet-dev is installed in namespace $NAMESPACE: $err"
}

preflight() {
  command -v kubectl >/dev/null 2>&1 || die "kubectl not found on PATH"
  command -v helm    >/dev/null 2>&1 || die "helm not found on PATH"
  # Some builds report no patch number (v3.16), so compare major and minor.
  local hv major hminor
  hv=$(helm version --template '{{.Version}}')
  major=${hv#v}; major=${major%%.*}
  hminor=${hv#*.}; hminor=${hminor%%[!0-9]*}
  case "$major.$hminor" in
    3.1[4-9]|3.[2-9][0-9]|[4-9].*) : ;;
    *) die "helm >= 3.14 required (found $hv)" ;;
  esac
  kubectl version >/dev/null 2>&1 || die "Kubernetes cluster unreachable (kubectl version failed)"
  local minor
  minor=$(kubectl version -o json 2>/dev/null \
    | sed -n 's/.*"minor": *"\([0-9]*\)[^"]*".*/\1/p' | tail -1)
  [ "${minor:-0}" -ge 28 ] || die "Kubernetes >= 1.28 required (server minor: ${minor:-unknown})"
  if $WITH_DEV_DEPS; then
    kubectl get storageclass -o name 2>/dev/null | grep -q . \
      || die "no StorageClass in the cluster (the datuplet-dev Postgres + MinIO need PVCs)"
    kubectl get storageclass -o jsonpath='{range .items[*]}{.metadata.annotations.storageclass\.kubernetes\.io/is-default-class}{"\n"}{end}' 2>/dev/null | grep -qx true \
      || echo "WARNING: no default StorageClass; the datuplet-dev PVCs will stay Pending unless you set postgres.storage.storageClassName and minio.persistence.storageClass via -f-dev" >&2
  fi
  if [ "$MODE" = from-repo ]; then
    [ -n "$VERSION" ] || die "--from-repo requires --version"
    curl -fsS "$HELM_REPO_URL/index.yaml" >/dev/null \
      || die "helm repo unreachable: $HELM_REPO_URL"
  else
    run helm repo add openfga https://openfga.github.io/helm-charts
    if $WITH_DEV_DEPS; then run helm repo add minio https://charts.min.io/; fi
    run helm repo add lakekeeper https://lakekeeper.github.io/lakekeeper-charts
    for c in $CHARTS; do
      run helm dependency build "$REPO_ROOT/charts/$c" \
        || die "helm dependency build failed for $c (Chart.lock drift?)"
    done
  fi
  local st
  for c in $CHARTS; do
    st=$(helm status -n "$NAMESPACE" "$c" -o json 2>/dev/null \
      | sed -n 's/.*"status":"\([^"]*\)".*/\1/p' | head -1) || true
    case "${st:-}" in
      pending-*|failed|uninstalling)
        die "release $c is '$st' — resolve first (helm rollback/uninstall $c -n $NAMESPACE)" ;;
    esac
  done
  # Any values file makes helm start from the chart defaults, which would drop
  # the dev bundle's network policy rules that --with-dev-deps passes.
  if ! $WITH_DEV_DEPS && [ $((${#COMMON_VALUES[@]} + ${#DATUPLET_VALUES[@]})) -gt 0 ] \
    && dev_release_installed; then
    die "datuplet-dev is installed in namespace $NAMESPACE: pass --with-dev-deps as well as your values files, or uninstall it first if you no longer use it"
  fi
  echo "preflight OK (namespace=$NAMESPACE mode=$MODE${VERSION:+ version=$VERSION})"
}

chart_values() {  # $1 = chart name → echoes -f args (common first, then per-chart)
  local f
  # Before the user's files, so that they win.
  if [ "$1" = datuplet ] && $WITH_DEV_DEPS; then printf -- '-f\n%s\n' "$DEV_CHART_DIR/values-for-datuplet.yaml"; fi
  for f in ${COMMON_VALUES[@]+"${COMMON_VALUES[@]}"}; do printf -- '-f\n%s\n' "$f"; done
  case "$1" in
    datuplet-dev)  for f in ${DEV_VALUES[@]+"${DEV_VALUES[@]}"};  do printf -- '-f\n%s\n' "$f"; done ;;
    datuplet)      for f in ${DATUPLET_VALUES[@]+"${DATUPLET_VALUES[@]}"}; do printf -- '-f\n%s\n' "$f"; done ;;
  esac
}

install_chart() {  # $1 = chart name; $2.. = extra helm flags
  local chart=$1; shift
  local src="$REPO_ROOT/charts/$chart" vflags=()
  if [ "$MODE" = from-repo ]; then src="datuplet/$chart"; vflags=(--version "$VERSION"); fi
  local vals=()
  while IFS= read -r line; do [ -n "$line" ] && vals+=("$line"); done < <(chart_values "$chart")
  run helm upgrade --install "$chart" "$src" -n "$NAMESPACE" \
    ${vflags[@]+"${vflags[@]}"} ${vals[@]+"${vals[@]}"} "$@"
}

preflight
$PREFLIGHT_ONLY && exit 0

if [ "$MODE" = from-repo ]; then
  run helm repo add datuplet "$HELM_REPO_URL" --force-update
  run helm repo update datuplet
fi

# datuplet-dev ships the values the datuplet chart needs to reach it. The
# published chart is unpacked for that file, so that it matches the version.
DEV_CHART_DIR="$REPO_ROOT/charts/datuplet-dev"
if $WITH_DEV_DEPS && [ "$MODE" = from-repo ]; then
  DEV_TMP=$(mktemp -d)
  trap 'rm -rf "$DEV_TMP"' EXIT
  run helm pull datuplet/datuplet-dev --version "$VERSION" --untar --untardir "$DEV_TMP"
  DEV_CHART_DIR="$DEV_TMP/datuplet-dev"
fi

# apply_crds <chart> — helm applies crds/ on FIRST install but skips them on
# every subsequent upgrade; install.sh uses `helm upgrade --install`, so on a
# reused cluster (local re-deploy, or a CRD schema bump) the CRDs would go
# stale. Apply them explicitly first — mirrors the current Makefile's
# `kubectl apply -f charts/datuplet/crds/` step (which the Makefile
# wrappers dropped when they moved to install.sh — F1 of the 2026-07-11 codex
# review). Same source logic as install_chart.
apply_crds() {
  local chart=$1
  if [ "$MODE" = from-source ]; then
    run kubectl apply --server-side --force-conflicts \
      --field-manager=datuplet-install -f "$REPO_ROOT/charts/$chart/crds/"
  elif $DRY_RUN; then
    echo "+ helm show crds datuplet/$chart --version $VERSION | kubectl apply --server-side --force-conflicts --field-manager=datuplet-install -f -"
  else
    helm show crds "datuplet/$chart" --version "$VERSION" \
      | kubectl apply --server-side --force-conflicts --field-manager=datuplet-install -f -
  fi
}

if $WITH_DEV_DEPS; then
  install_chart datuplet-dev --create-namespace --wait --wait-for-jobs --timeout 10m
fi
apply_crds datuplet
# 15m, not 10m: one wait now covers pipeline-api, OpenFGA (image pull and
# migration) and Lakekeeper, whose db-migration Job retries with back-off
# until OpenFGA answers. --wait-for-jobs is what makes a failed or unfinished
# Lakekeeper migration fail this step.
if ! install_chart datuplet --create-namespace --wait --wait-for-jobs --timeout 15m; then
  # helm only says that a hook failed; the check's log names the Secret. The
  # Job is gone when the check passed.
  kubectl logs -n "$NAMESPACE" job/prerequisite-check >&2 2>/dev/null || true
  die "helm install of datuplet failed"
fi

if ! $SKIP_REGISTER; then
  run "$SCRIPT_DIR/register.sh" --namespace "$NAMESPACE" --mode "$REGISTER_MODE" \
    ${REGISTER_ARGS[@]+"${REGISTER_ARGS[@]}"}
fi
echo "OK: datuplet installed in namespace '$NAMESPACE'"
