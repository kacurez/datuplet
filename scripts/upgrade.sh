#!/usr/bin/env bash
# scripts/upgrade.sh — RFC 024 W1: upgrade with explicit CRD apply.
#
# helm NEVER upgrades CRDs shipped in a chart's crds/ directory; this script
# applies them (server-side) before upgrading the corresponding release.
# Forward-only by design: no --atomic, no helm rollback (hook Jobs, CRD
# applies and DB migrations sit outside helm's rollback scope). Recovery
# from a mid-flight failure: fix the cause, re-run the same command.
#
#   scripts/upgrade.sh                                  # from this checkout
#   scripts/upgrade.sh --from-repo --version v0.9.0     # from the helm repo
#
# Without any -f and --with-dev-deps, helm keeps the values of the last
# install. With one of them it starts from the chart defaults: pass all the
# values files and the flag you installed with.
set -euo pipefail

SCRIPT_DIR=$(cd "$(dirname "$0")" && pwd)
REPO_ROOT=$(cd "$SCRIPT_DIR/.." && pwd)
HELM_REPO_URL="${DATUPLET_HELM_REPO:-https://kacurez.github.io/datuplet}"
FIELD_MANAGER=datuplet-upgrade

NAMESPACE=datuplet
MODE=from-source
VERSION=""
DRY_RUN=false
WITH_DEV_DEPS=false
COMMON_VALUES=() DEV_VALUES=() DATUPLET_VALUES=()

usage() { sed -n '3,15p' "$0"; cat <<'EOF'

Options:
  --namespace NS       Target namespace (default: datuplet)
  --with-dev-deps      DEVELOPMENT ONLY: upgrade datuplet-dev first
  --from-source        Upgrade from ./charts in this checkout (default)
  --from-repo          Upgrade from the published helm repo
  --version X.Y.Z      Chart version (required with --from-repo; leading v stripped)
  -f FILE              Values file applied to every upgraded chart (repeatable)
  -f-dev FILE          Values for datuplet-dev only (repeatable)
  -f-datuplet FILE     Values for datuplet only, subcharts included (repeatable)
  --dry-run            Print every mutating command instead of executing
EOF
}

die() { echo "ERROR: $*" >&2; exit 1; }
run() { if $DRY_RUN; then echo "+ $*"; else "$@"; fi; }

while [ $# -gt 0 ]; do
  case "$1" in
    --namespace)   NAMESPACE=$2; shift 2 ;;
    --with-dev-deps) WITH_DEV_DEPS=true; shift ;;
    --from-source) MODE=from-source; shift ;;
    --from-repo)   MODE=from-repo; shift ;;
    --version)     VERSION=${2#v}; shift 2 ;;
    -f)            COMMON_VALUES+=("$2"); shift 2 ;;
    -f-dev)        DEV_VALUES+=("$2"); shift 2 ;;
    -f-datuplet)   DATUPLET_VALUES+=("$2"); shift 2 ;;
    --dry-run)     DRY_RUN=true; shift ;;
    -h|--help)     usage; exit 0 ;;
    *)             usage >&2; die "unknown flag: $1" ;;
  esac
done

# 0 when the datuplet-dev release exists, 1 when helm says it does not. Any other
# helm failure stops the run: guessing "absent" would drop the dev bundle's rules.
dev_release_installed() {
  local err
  if err=$(helm status -n "$NAMESPACE" datuplet-dev 2>&1 >/dev/null); then return 0; fi
  case "$err" in *"release: not found"*) return 1 ;; esac
  die "cannot tell whether datuplet-dev is installed in namespace $NAMESPACE: $err"
}

$WITH_DEV_DEPS || [ ${#DEV_VALUES[@]} -eq 0 ] || die "-f-dev needs --with-dev-deps"
# As in install.sh: a values file without the flag drops the dev bundle's rules.
if ! $WITH_DEV_DEPS && [ $((${#COMMON_VALUES[@]} + ${#DATUPLET_VALUES[@]})) -gt 0 ] \
  && dev_release_installed; then
  die "datuplet-dev is installed in namespace $NAMESPACE: pass --with-dev-deps as well as your values files, or uninstall it first if you no longer use it"
fi

DEV_CHART_DIR="$REPO_ROOT/charts/datuplet-dev"
if [ "$MODE" = from-repo ]; then
  [ -n "$VERSION" ] || die "--from-repo requires --version"
  run helm repo add datuplet "$HELM_REPO_URL" --force-update
  run helm repo update datuplet
  if $WITH_DEV_DEPS; then
    # For values-for-datuplet.yaml, as in install.sh.
    DEV_TMP=$(mktemp -d)
    trap 'rm -rf "$DEV_TMP"' EXIT
    run helm pull datuplet/datuplet-dev --version "$VERSION" --untar --untardir "$DEV_TMP"
    DEV_CHART_DIR="$DEV_TMP/datuplet-dev"
  fi
else
  # helm dependency build (unlike update) requires each dependency repo to be
  # registered locally first; do this once, up front, before any chart's build.
  run helm repo add openfga https://openfga.github.io/helm-charts
  if $WITH_DEV_DEPS; then run helm repo add minio https://charts.min.io/; fi
  run helm repo add lakekeeper https://lakekeeper.github.io/lakekeeper-charts
fi

apply_crds() {  # $1 = chart that ships a crds/ dir
  local chart=$1
  echo "--- applying CRDs for $chart (helm skips crds/ on upgrade)"
  if [ "$MODE" = from-source ]; then
    run kubectl apply --server-side --force-conflicts \
      --field-manager="$FIELD_MANAGER" -f "$REPO_ROOT/charts/$chart/crds/"
  elif $DRY_RUN; then
    echo "+ helm show crds datuplet/$chart --version $VERSION | kubectl apply --server-side --force-conflicts --field-manager=$FIELD_MANAGER -f -"
  else
    helm show crds "datuplet/$chart" --version "$VERSION" \
      | kubectl apply --server-side --force-conflicts \
          --field-manager="$FIELD_MANAGER" -f -
  fi
}

chart_values() {  # $1 = chart name → echoes -f args, one per line
  local f
  if [ "$1" = datuplet ] && $WITH_DEV_DEPS; then printf -- '-f\n%s\n' "$DEV_CHART_DIR/values-for-datuplet.yaml"; fi
  for f in ${COMMON_VALUES[@]+"${COMMON_VALUES[@]}"}; do printf -- '-f\n%s\n' "$f"; done
  case "$1" in
    datuplet-dev)  for f in ${DEV_VALUES[@]+"${DEV_VALUES[@]}"};  do printf -- '-f\n%s\n' "$f"; done ;;
    datuplet)      for f in ${DATUPLET_VALUES[@]+"${DATUPLET_VALUES[@]}"}; do printf -- '-f\n%s\n' "$f"; done ;;
  esac
}

upgrade_release() {  # $1 = chart name; $2.. = extra helm flags
  local chart=$1; shift
  local src="$REPO_ROOT/charts/$chart" vflags=()
  if [ "$MODE" = from-repo ]; then
    src="datuplet/$chart"; vflags=(--version "$VERSION")
  else
    run helm dependency build "$REPO_ROOT/charts/$chart"
  fi
  local vals=()
  while IFS= read -r line; do [ -n "$line" ] && vals+=("$line"); done < <(chart_values "$chart")
  run helm upgrade "$chart" "$src" -n "$NAMESPACE" \
    ${vflags[@]+"${vflags[@]}"} ${vals[@]+"${vals[@]}"} "$@"
}

if $WITH_DEV_DEPS; then
  upgrade_release datuplet-dev --wait --wait-for-jobs --timeout 10m
fi
apply_crds datuplet
upgrade_release datuplet --wait --wait-for-jobs --timeout 15m
echo "OK: upgrade complete (namespace=$NAMESPACE)"
