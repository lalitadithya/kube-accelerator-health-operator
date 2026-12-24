#!/usr/bin/env bash
# NVSentinel: scripts/check-dependency-licenses.sh
#
# Fails when a third-party Go dependency of the module has a license outside the allowed list of
# .dependency-licenses.yaml, and no exception in that file covers it. Also fails on an exception that no package uses.
# See .dependency-licenses.yaml for the policy.
#
# go-licenses reports the packages that the non-test code imports, so the check does not read the dependencies of the
# tests: the binaries do not hold them.

set -euo pipefail

RED='\033[0;31m'
GREEN='\033[0;32m'
NC='\033[0m'

GO_LICENSES=${GO_LICENSES:-go-licenses}
YQ=${YQ:-yq}
OWN_MODULE_PREFIX="github.com/lalitadithya/kube-accelerator-health-operator"
CONFIG=.dependency-licenses.yaml

ROOT=$(git rev-parse --show-toplevel)
cd "$ROOT"

WORK=$(mktemp -d)
trap 'rm -rf "$WORK"' EXIT

$YQ '.allowed[]' "$CONFIG" >"$WORK/allowed.txt"
$YQ '.exceptions[] | [.module, .reported] | @tsv' "$CONFIG" >"$WORK/exceptions.tsv"

echo "Checking the dependency licenses of the module..."

# GOROOT is the root of the toolchain that go selects for the module. When the installed go is older than go.mod, go
# switches the toolchain, and go-licenses finds the standard library only under GOROOT. On a cold module cache the
# report downloads the modules, so it has three attempts.
GOROOT=$(go env GOROOT)
export GOROOT

for attempt in 1 2 3; do
  if GOFLAGS="${GOFLAGS:+$GOFLAGS }-mod=readonly" $GO_LICENSES report ./... --ignore "$OWN_MODULE_PREFIX" \
    >"$WORK/report.csv" 2>"$WORK/report.log"; then
    break
  fi

  if [ "$attempt" -eq 3 ]; then
    echo -e "${RED}go-licenses failed:${NC}"
    cat "$WORK/report.log"
    exit 1
  fi

  sleep 10
done

# go-licenses prints package,license URL,license names. Several licenses of one package get the separator "+".
awk -F, -v OFS='\t' '
  NF >= 3 {
    license = $3
    for (i = 4; i <= NF; i++) license = license "+" $i
    print $1, license
  }' "$WORK/report.csv" >"$WORK/report.tsv"

awk -F'\t' -v red="$RED" -v nc="$NC" '
  FILENAME == ARGV[1] { if ($1 != "") allowed[$1] = 1; next }
  FILENAME == ARGV[2] { if ($1 != "") { exception[$1] = $2; used[$1] = 0 } next }
  {
    pkg = $1
    license = $2

    ok = 1
    n = split(license, parts, "+")
    for (i = 1; i <= n; i++) {
      if (!(parts[i] in allowed)) { ok = 0; break }
    }
    if (ok) next

    covered = ""
    for (e in exception) {
      if (pkg == e || index(pkg, e "/") == 1) { covered = e; break }
    }

    if (covered == "") {
      printf "%s%s has license %s, which is not allowed%s\n", red, pkg, license, nc
      failed = 1
    } else if (license != exception[covered]) {
      printf "%s%s reports %s, but its exception expects %s%s\n", red, pkg, license, exception[covered], nc
      failed = 1
    } else {
      used[covered] = 1
    }
  }
  END {
    for (e in used) {
      if (!used[e]) {
        printf "%sno package uses the exception for %s: remove it%s\n", red, e, nc
        failed = 1
      }
    }
    exit failed
  }' "$WORK/allowed.txt" "$WORK/exceptions.tsv" "$WORK/report.tsv" || {
  echo
  echo "Add an allowed dependency to the exceptions in ${CONFIG} with a reason, or replace it."
  exit 1
}

echo -e "${GREEN}All the dependency licenses of the module are allowed.${NC}"
