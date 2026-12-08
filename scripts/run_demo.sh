#!/usr/bin/env bash
# run_demo.sh - run the repeatable local multi-node consistency sample.
#
# The demo starts one cluster master and several real TCP slave nodes in a
# single `go run` process, then exercises:
#   1. normal node registration + global name registration + lookup/forward
#   2. abrupt disconnect and full reclamation of all the node's names (<1s)
#   3. reconnect with a fresh node id/epoch and re-registration
#   4. stale old-id/epoch residual message fencing
#   5. ordered master shutdown (stop registrations -> notify nodes -> close
#      listener) with no leaked connections
#
# Any failed assertion makes the command exit non-zero, so this script is safe
# to use in CI. Extra arguments are passed through, e.g.:
#   scripts/run_demo.sh --nodes 6 --names 10 --queries 1000
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"

cd "${REPO_DIR}"
echo "[run_demo] module root: ${REPO_DIR}"
echo "[run_demo] go version: $(go version)"
exec go run ./cmd/lotou-cluster demo "$@"
