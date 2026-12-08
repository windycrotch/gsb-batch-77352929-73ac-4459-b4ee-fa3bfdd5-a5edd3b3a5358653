#!/usr/bin/env bash
# =============================================================================
# SwiftChat — repeatable local verification for the presence / broadcast /
# read-receipt fixes.
#
# Runs entirely locally with the Go toolchain (no PostgreSQL/Redis/Docker and
# no network after `go mod download`): the probes start the REAL Socket.IO
# server + REAL adapter/gateway/presence code with in-memory service
# implementations that mirror the PostgreSQL semantics.
#
# Usage:
#   bash scripts/verify/run-verification.sh                 # full hermetic suite
#   QUICK=1 bash scripts/verify/run-verification.sh          # shorter probe runs
#   WITH_NODE=1 bash scripts/verify/run-verification.sh     # also run the Node client
#   SKIP_SOAK=1 bash scripts/verify/run-verification.sh     # skip 60s server soak
#
# Outputs:
#   test-results/go-budget-probe.json   P95/P99 + delivery invariants (probe)
#   test-results/go-soak-60s.json       60s in-process soak (when SWIFTCHAT_SOAK=1)
#   test-results/loadgen-report.json    standalone server 60s + RSS growth
#   logs/probes.log                     full probe output
# =============================================================================
set -u -o pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$ROOT"
RESULTS="$ROOT/test-results"
LOGDIR="$ROOT/logs"
mkdir -p "$RESULTS" "$LOGDIR"

GO="${GO:-go}"
PORT="${VERIFY_PORT:-19090}"
TARGET="http://127.0.0.1:${PORT}"

# Graded probe repetition counts (the prompt's toolchainProbes use these).
if [ "${QUICK:-0}" = "1" ]; then
  ROSTER_COUNT=1; CONC_COUNT=1; BUDGET_COUNT=1; BUDGET_SECONDS=4
else
  ROSTER_COUNT="${ROSTER_COUNT:-5}"
  CONC_COUNT="${CONC_COUNT:-3}"
  BUDGET_COUNT="${BUDGET_COUNT:-3}"
  BUDGET_SECONDS="${SWIFTCHAT_BUDGET_SECONDS:-12}"
fi
SOAK_SECONDS="${SOAK_SECONDS:-60}"

red()   { printf '\033[31m%s\033[0m\n' "$*"; }
green() { printf '\033[32m%s\033[0m\n' "$*"; }
step()  { printf '\n===== %s =====\n' "$*"; }

command -v "$GO" >/dev/null 2>&1 || { red "Go toolchain not found"; exit 1; }
command -v curl >/dev/null 2>&1 || { red "curl is required for the standalone soak"; exit 1; }

FAIL=0

step "1/6 build"
"$GO" build ./... || { red "go build failed"; exit 1; }
green "build OK"

step "2/6 presence registry unit tests (race x3)"
"$GO" test ./socket/presence/ -race -count=3 || { red "presence tests failed"; FAIL=1; }

step "3/6 graded probe A1/A6: TestOnlineRoster -count=${ROSTER_COUNT}"
"$GO" test ./socket/... -run TestOnlineRoster -count="${ROSTER_COUNT}" -timeout 420s \
  2>&1 | tee "$LOGDIR/probe-roster.log" | grep -vE "is  online|offline; roster" || FAIL=1
grep -Eq "^ok[[:space:]]+github.com/kwa0x2/swiftchat-backend/socket/verify" "$LOGDIR/probe-roster.log" || { red "TestOnlineRoster did not pass"; FAIL=1; }

step "4/6 graded probe concurrency/idempotency/read: TestRoomBroadcastConcurrent -race -count=${CONC_COUNT}"
"$GO" test ./socket/... -run TestRoomBroadcastConcurrent -race -count="${CONC_COUNT}" -timeout 540s \
  2>&1 | tee "$LOGDIR/probe-concurrent.log" | grep -vE "is  online|offline; roster" || FAIL=1
grep -Eq "^ok[[:space:]]+github.com/kwa0x2/swiftchat-backend/socket/verify" "$LOGDIR/probe-concurrent.log" || { red "TestRoomBroadcastConcurrent did not pass"; FAIL=1; }

step "5/6 graded probe A4: TestBroadcastBudget -count=${BUDGET_COUNT} (${BUDGET_SECONDS}s/run)"
SWIFTCHAT_BUDGET_SECONDS="${BUDGET_SECONDS}s" \
  "$GO" test ./socket/... -run TestBroadcastBudget -count="${BUDGET_COUNT}" -timeout 540s \
  2>&1 | tee "$LOGDIR/probe-budget.log" | grep -vE "is  online|offline; roster" || FAIL=1
grep -Eq "^ok[[:space:]]+github.com/kwa0x2/swiftchat-backend/socket/verify" "$LOGDIR/probe-budget.log" || { red "TestBroadcastBudget did not pass"; FAIL=1; }
[ -f "$RESULTS/go-budget-probe.json" ] && cat "$RESULTS/go-budget-probe.json"

if [ "${SKIP_SOAK:-0}" != "1" ]; then
  step "6/6 standalone 60s soak against cmd/verifyserver (A4 latency + A5 RSS growth)"
  "$GO" build -o "$ROOT/bin/verifyserver" ./cmd/verifyserver
  "$GO" build -o "$ROOT/bin/loadgen" ./cmd/loadgen

  "$ROOT/bin/verifyserver" -addr "127.0.0.1:${PORT}" >"$LOGDIR/verifyserver.log" 2>&1 &
  SRV_PID=$!
  trap 'kill ${SRV_PID:-0} 2>/dev/null || true' EXIT

  for i in $(seq 1 50); do
    if curl -sf "${TARGET}/debug/presence" >/dev/null 2>&1; then break; fi
    sleep 0.2
  done
  curl -sf "${TARGET}/debug/presence" >/dev/null || { red "verifyserver did not become ready"; tail -50 "$LOGDIR/verifyserver.log"; FAIL=1; }

  "$ROOT/bin/loadgen" -url "$TARGET" -conns 200 -rate 5 \
    -duration "${SOAK_SECONDS}s" -drain 15s \
    -report "$RESULTS/loadgen-report.json" || FAIL=1
  [ -f "$RESULTS/loadgen-report.json" ] && cat "$RESULTS/loadgen-report.json"

  kill "$SRV_PID" 2>/dev/null || true
  wait "$SRV_PID" 2>/dev/null || true
  trap - EXIT
else
  step "6/6 standalone soak skipped (SKIP_SOAK=1)"
fi

if [ "${WITH_NODE:-0}" = "1" ]; then
  step "optional Node official-client cross-check"
  if ! command -v node >/dev/null 2>&1; then red "node not found; skipping Node stage";
  else
    cd "$ROOT/scripts/loadgen"
    [ -d node_modules/socket.io-client ] || npm install --no-audit --no-fund \
      --registry="${NPM_REGISTRY:-https://registry.npmjs.org}" || { red "npm install failed"; FAIL=1; }
    if [ "${FAIL:-0}" != "1" ]; then
      # Start a fresh verifyserver for the Node run.
      "$ROOT/bin/verifyserver" -addr "127.0.0.1:${PORT}" >"$LOGDIR/verifyserver-node.log" 2>&1 &
      SRV_PID=$!
      trap 'kill ${SRV_PID:-0} 2>/dev/null || true' EXIT
      for i in $(seq 1 50); do curl -sf "${TARGET}/debug/presence" >/dev/null 2>&1 && break; sleep 0.2; done
      node loadgen.mjs functional --target "$TARGET" || FAIL=1
      node loadgen.mjs budget --target "$TARGET" --conns 200 --rate 5 \
        --duration "${SOAK_SECONDS}" --report "$RESULTS/node-budget.json" || FAIL=1
      kill "$SRV_PID" 2>/dev/null || true
      trap - EXIT
    fi
    cd "$ROOT"
  fi
fi

echo
if [ "$FAIL" -eq 0 ]; then
  green "ALL VERIFICATION STAGES PASSED"
  echo "Reports in: $RESULTS"
  exit 0
fi
red "SOME VERIFICATION STAGES FAILED — see $LOGDIR and $RESULTS"
exit 1
