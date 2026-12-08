#!/usr/bin/env bash
# Repeatable acceptance gate for the payment-callback convergence work.
#
# Runs the exact toolchain probes from the task verification contract plus the
# standalone local sample and the kernel unit tests. Works on Linux/macOS and
# in Git Bash on Windows (Go on PATH, gcc only needed for the -race probe).
#
# Usage:
#   bash scripts/run-callback-checks.sh            # full gate (demo runs 3x)
#   DEMO_RUNS=1 bash scripts/run-callback-checks.sh
set -u

# Resolve repo root regardless of the caller's cwd.
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
cd "${REPO_ROOT}"

DEMO_RUNS="${DEMO_RUNS:-3}"
FAILURES=0

run_step() {
  local name="$1"; shift
  echo
  echo "=================================================================="
  echo ">>> ${name}"
  echo ">>> $*"
  echo "=================================================================="
  if "$@"; then
    echo ">>> PASS: ${name}"
  else
    echo ">>> FAIL: ${name}"
    FAILURES=$((FAILURES + 1))
  fi
}

echo "Repository: ${REPO_ROOT}"
go version

# 1) Repeated callback scenarios across BOTH services (runtime stability).
run_step "P1 TestPaymentCallback x5 (payment+order)" \
  go test ./payment/... ./order/... -run TestPaymentCallback -count=5

# 2) Concurrency + race detector, repeated.
run_step "P2 TestConcurrentCallbacks -race x3" \
  go test ./payment/... -run TestConcurrentCallbacks -race -count=3

# 3) Latency/memory budget benchmark (exact probe shape: 200x).
run_step "P3 BenchmarkCallbackThroughput -benchtime=200x -count=3" \
  go test ./payment/... -bench BenchmarkCallbackThroughput -benchtime=200x -count=3

# 4) Downstream recovery / 30s catch-up, repeated.
run_step "P4 TestDownstreamRecovery x3" \
  go test ./order/... -run TestDownstreamRecovery -count=3

# 5) Kernel unit tests + the standalone repeatable sample.
run_step "settlement kernel tests" go test ./settlement/... -count=1
run_step "standalone callback sample (${DEMO_RUNS} runs)" \
  go run ./cmd/callbackdemo -runs="${DEMO_RUNS}"

# 6) Ensure the whole payment/order/settlement/cmd trees still build/vet.
run_step "build touched trees" go build ./settlement/... ./payment/... ./order/... ./cmd/...
run_step "vet touched trees" go vet ./settlement/... ./payment/internal/ ./order/internal/ ./cmd/callbackdemo

echo
echo "=================================================================="
if [ "${FAILURES}" -eq 0 ]; then
  echo "CALLBACK_ACCEPTANCE_GATE=PASS"
  echo "All probe steps and the local sample completed successfully."
  exit 0
fi
echo "CALLBACK_ACCEPTANCE_GATE=FAIL (${FAILURES} step(s) failed)"
exit 1
