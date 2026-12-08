#!/usr/bin/env bash
# Reproducible local acceptance for the partial-success refresh behavior.
#
# Runs the cluster-free sample (fake clients + in-memory aliases + a temp
# hosts file; no real cluster, no system hosts file, no administrator rights):
#
#   1. Focused unit tests for the forward registry/tunnel semantics.
#   2. The 200-target / 20%-persistent-failure acceptance scenario as a Go test
#      (asserts P95 < 2s per round and cancel cleanup < 1s).
#   3. The standalone acceptance command that prints the measured metrics and
#      exits non-zero if any criterion is missed.
#
# Usage: scripts/refresh-acceptance.sh [extra args passed to the acceptance cmd]
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"

cd "${REPO_DIR}"

echo "==> go test ./pkg/forward/... (registry/tunnel semantics)"
go test ./pkg/forward/...

echo "==> go test ./pkg/refreshlab/... (acceptance scenarios)"
go test ./pkg/refreshlab/... -v -run 'TestAcceptance200|TestAcceptanceSmall|TestRetryRecovery'

echo "==> go run ./cmd/refresh-acceptance $*"
go run ./cmd/refresh-acceptance "$@"
