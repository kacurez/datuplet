#!/usr/bin/env bash
# scripts/verify-versions.sh — RFC 024 W4: cross-file version-sync checks.
# Requires: helm, yq (mikefarah). Run from the repo root.
set -euo pipefail
cd "$(dirname "$0")/.."
command -v yq >/dev/null || { echo "FATAL: yq required"; exit 2; }
# Other tools are also called yq; the Python one prints JSON strings, quoted.
[ "$(echo 'a: b' | yq '.a' 2>/dev/null)" = b ] \
  || { echo "FATAL: yq must be mikefarah/yq v4 (https://github.com/mikefarah/yq), found $(command -v yq)"; exit 2; }
command -v helm >/dev/null || { echo "FATAL: helm required"; exit 2; }

fail=0
err() { echo "FAIL: $*" >&2; fail=1; }
ALLOW="${VERIFY_IMAGE_ALLOWLIST:-^$}"
CHARTS="datuplet-dev datuplet"

# helm dependency build (used below) needs each dependency repo locally
# registered — unlike `update` it won't auto-fetch "unmanaged" repos. Register
# them up front so this check is self-contained (CI + local). Idempotent.
helm repo add openfga https://openfga.github.io/helm-charts >/dev/null 2>&1 || true
helm repo add lakekeeper https://lakekeeper.github.io/lakekeeper-charts >/dev/null 2>&1 || true

# 1. The legacy raw-manifest tree stays dead. git grep = tracked source only
# (so gitignored SDD scratch + untracked local settings are excluded for free);
# the RFC design/plan docs under docs/superpowers and this script's own grep
# pattern are not references TO the tree, so exclude them.
if git grep -In 'utils/deploy' -- ':!docs/superpowers' ':!scripts/verify-versions.sh' >/dev/null 2>&1; then
  git grep -In 'utils/deploy' -- ':!docs/superpowers' ':!scripts/verify-versions.sh' >&2
  err "reference to deleted utils/deploy/ tree (single deploy source = charts/)"
fi

# 2. Rendered charts (default values) must not contain floating or dev refs for
# OUR images: a ghcr.io/kacurez/* image on :latest (should be the pinned
# appVersion/components.tag), or any datuplet/<name>:<tag> dev-repo ref (local
# override leaking into defaults). Scoped to our images on purpose — third-party
# helper images (curlimages/curl, bitnami/kubectl, alpine/k8s, …) manage their
# own tags and are out of RFC 024's control. Comment lines skipped; the
# datuplet/ arm requires a `<name>:` tag so paths like /etc/datuplet/fga or
# /var/run/secrets/datuplet/ don't false-match. VERIFY_IMAGE_ALLOWLIST exempts
# specific lines if ever needed.
for c in $CHARTS; do
  helm dependency build "charts/$c" >/dev/null
  rendered=$(helm template "$c" "charts/$c" --namespace datuplet 2>/dev/null)
  bad=$(printf '%s\n' "$rendered" \
    | grep -vE '^[[:space:]]*#' \
    | grep -nE '(ghcr\.io/kacurez/[a-z0-9-]+:latest([^A-Za-z0-9]|$)|[^A-Za-z0-9_.-]datuplet/[a-z0-9-]+:)' \
    | grep -Ev "$ALLOW" || true)
  [ -z "$bad" ] || { printf '%s\n' "$bad" >&2; err "$c renders a ghcr.io/kacurez/*:latest or datuplet/ dev image ref with default values"; }
done

# 3. Chart.lock COMMITTED for every dependency-bearing chart. Use git (not
# `-f`): check 2's `helm dependency build` above regenerates a missing lock on
# disk, so an on-disk presence check would pass even for a PR that deleted the
# committed lock. `git ls-files --error-unmatch` asserts it is tracked.
for c in $CHARTS; do
  if grep -q '^dependencies:' "charts/$c/Chart.yaml"; then
    git ls-files --error-unmatch "charts/$c/Chart.lock" >/dev/null 2>&1 \
      || err "charts/$c has dependencies but no committed Chart.lock (helm dependency build regenerates it locally — it must be committed)"
  fi
done

# 4. Built-in component tag: stable v-shaped + local build tag in lockstep. The
# built-in ComponentDefinitions use components.tag as a STABLE version, which the
# reconciler requires to match ^v\d+\.\d+\.\d+$; and the Makefile COMPONENT_TAG
# (what build-components-local tags local images) must equal it, or deploy-local
# built-ins resolve to an image that was never built.
ct=$(yq '.components.tag' charts/datuplet/values.yaml)
[[ "$ct" =~ ^v[0-9]+\.[0-9]+\.[0-9]+$ ]] \
  || err "charts/datuplet components.tag=$ct is not a stable vX.Y.Z version (built-in ComponentDefinitions require ^v\\d+\\.\\d+\\.\\d+\$)"
mct=$(sed -n 's/^COMPONENT_TAG *?*= *//p' Makefile | tail -1)
[ "$ct" = "$mct" ] || err "components.tag=$ct != Makefile COMPONENT_TAG=$mct (local/e2e built-in images would not resolve)"

# `make bump-version` sets version and appVersion of both charts, and
# components.tag, to one number.
version=$(yq '.version' charts/datuplet/Chart.yaml)
for c in $CHARTS; do
  for field in version appVersion; do
    got=$(yq ".$field" "charts/$c/Chart.yaml")
    [ "$got" = "$version" ] || err "charts/$c $field=$got != charts/datuplet version=$version (make bump-version sets them together)"
  done
done
[ "$ct" = "v$version" ] || err "components.tag=$ct != v$version, the charts' version"

# 5. duckdb-go pin parity. The image verify stage runs the extension baker
# (utils/docker/install-duckdb-ext, its own go.mod), and the baked extension dir
# is per exact DuckDB version — so all three modules must pin the same version
# or the verify stage proves a different engine than the one shipped.
duck_pin() { awk '$1=="github.com/duckdb/duckdb-go/v2" && $2 ~ /^v/ {print $2; exit} $1=="require" && $2=="github.com/duckdb/duckdb-go/v2" {print $3; exit}' "$1/go.mod"; }
DUCK_MODS="components/sql-transform components/queryengine utils/docker/install-duckdb-ext"
duck_first=""; duck_drift=0; duck_report=""
for m in $DUCK_MODS; do
  v=$(duck_pin "$m")
  [ -n "$v" ] || err "$m/go.mod: github.com/duckdb/duckdb-go/v2 requirement not found"
  duck_report="$duck_report  $m/go.mod: ${v:-<missing>}"$'\n'
  [ -n "$duck_first" ] || duck_first="$v"
  [ "$v" = "$duck_first" ] || duck_drift=1
done
[ "$duck_drift" -eq 0 ] || err "duckdb-go/v2 pin drift (must be identical in all three modules):"$'\n'"${duck_report%$'\n'}"

if [ "$fail" -ne 0 ]; then echo "verify-versions: FAILED"; exit 1; fi
echo "verify-versions: OK"
