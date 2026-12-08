#!/usr/bin/env bash
# run_bench.sh - run the 200 nodes x 50 global names scale/SLA sample.
# Prints lookup P50/P95/P99 and disconnect reclamation latency and exits
# non-zero if the SLA (P95<=20ms, P99<=50ms, reclaim<=1s) is missed.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"

cd "${REPO_DIR}"
exec go run ./cmd/lotou-cluster bench "$@"
