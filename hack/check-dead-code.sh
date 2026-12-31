#!/usr/bin/env bash
# NVSentinel: scripts/check-dead-code.sh
#
# Fails when the module has dead Go code. Three checks run:
#
#   1. deadcode (golang.org/x/tools/cmd/deadcode) with -test reports the functions that no binary and no test reaches.
#      It skips the methods of the test files: such a method can exist only for an interface.
#   2. deadcode with no -test reports the functions that no binary reaches, also when a spec calls them. It skips the
#      packages of SPEC_PACKAGES, which exist for the specs, and the fixed exceptions of SPEC_FUNCTIONS.
#   3. The unused linter of golangci-lint, with the test files, reports the unused types, fields, constants and
#      variables, which deadcode does not report.
#
# The checks build with the tag e2e. Thus in the check with -test, a helper that only the end-to-end tests call counts
# as used.

set -euo pipefail

RED='\033[0;31m'
GREEN='\033[0;32m'
NC='\033[0m'

DEADCODE=${DEADCODE:-deadcode}
GOLANGCI_LINT=${GOLANGCI_LINT:-golangci-lint}
TAGS="e2e"

# The packages that exist for the specs. The check with no -test skips them.
SPEC_PACKAGES=(
	test/e2e/framework                                  # the framework of the end-to-end flows
	pkg/aggregatedapi/storage/conformance               # the specs that each driver of the Incidents runs
	pkg/aggregatedapi/storage/mongodb/mongodbtest       # the MongoDB containers of the specs
	pkg/aggregatedapi/storage/postgresql/postgresqltest # the PostgreSQL containers of the specs
	pkg/aggregatedapi/storage/grouplock/valkeytest      # the Valkey containers of the specs
	pkg/testenv                                         # the API server of envtest for the specs
	cmd/apiserver/app/testing                           # the apiserver in process for the specs
)

# The functions that only specs call and that stay, in the format of the report. The check with no -test skips them.
SPEC_FUNCTIONS=(
	# Only the specs of four stages call it: they reset the package state of the breakers between specs.
	"pkg/breaker/state.go: Reset"
)

ROOT=$(git rev-parse --show-toplevel)
cd "$ROOT"

WORK=$(mktemp -d)
trap 'rm -rf "$WORK"' EXIT

echo "Checking for functions that no binary or test reaches (deadcode -test)..."

$DEADCODE -test -tags "$TAGS" ./... >"$WORK/deadcode.raw"
sed -E 's/:[0-9]+:[0-9]+: unreachable func: /: /' "$WORK/deadcode.raw" |
	{ grep -vE '_test\.go: [^ ]+\.[^ ]+$' || true; } |
	sort -u >"$WORK/deadcode"

echo "Checking for functions that no binary reaches (deadcode)..."

specPackages=$(IFS='|' && echo "${SPEC_PACKAGES[*]}")

$DEADCODE -tags "$TAGS" ./... >"$WORK/binaries.raw"
sed -E 's/:[0-9]+:[0-9]+: unreachable func: /: /' "$WORK/binaries.raw" |
	{ grep -vE "^($specPackages)/[^/]+\.go: " || true; } |
	{ grep -vFx -f <(printf '%s\n' "${SPEC_FUNCTIONS[@]}") || true; } |
	sort -u >"$WORK/binaries"

echo "Checking for unused code, with the test files (golangci-lint unused)..."

rc=0
$GOLANGCI_LINT run \
	--config "$ROOT/.golangci.yml" \
	--tests \
	--enable-only unused \
	--build-tags "$TAGS" \
	--issues-exit-code 1 \
	--output.text.path stdout \
	--output.text.print-issued-lines=false \
	./... >"$WORK/golangci.out" 2>&1 || rc=$?

# The exit code 1 tells of findings. Another code tells that the run failed.
if [[ $rc -ne 0 && $rc -ne 1 ]]; then
	echo -e "${RED}golangci-lint failed (exit $rc):${NC}"
	cat "$WORK/golangci.out"
	exit "$rc"
fi

{ grep -E '^[^ ]+\.go:[0-9]+:[0-9]+: ' "$WORK/golangci.out" || true; } >"$WORK/unused"

if [[ -s "$WORK/deadcode" || -s "$WORK/binaries" || -s "$WORK/unused" ]]; then
	if [[ -s "$WORK/deadcode" ]]; then
		echo -e "${RED}Functions that no binary or test reaches:${NC}"
		cat "$WORK/deadcode"
	fi

	if [[ -s "$WORK/binaries" ]]; then
		echo -e "${RED}Functions that no binary reaches, also when a spec calls them:${NC}"
		cat "$WORK/binaries"
	fi

	if [[ -s "$WORK/unused" ]]; then
		echo -e "${RED}Unused code:${NC}"
		cat "$WORK/unused"
	fi

	echo -e "${RED}Dead code found. Remove it, or call it from a binary.${NC}"
	exit 1
fi

echo -e "${GREEN}No dead code found.${NC}"
