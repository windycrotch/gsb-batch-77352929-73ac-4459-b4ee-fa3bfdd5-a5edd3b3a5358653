#!/usr/bin/env bash
#
# verify_connect_limit.sh — reproducible verification for the Rosemary
# concurrent-connection-establishment limits (4 per agent+target, 8 per
# agent, 3s bounded queue wait, <2s lifecycle convergence).
#
# It runs, from the repository root:
#   1. race-enabled unit tests for the connectlimit package (caps, timeout
#      code, wakeup, cancellation, generation isolation, scoped teardown,
#      stress/no-leak);
#   2. the self-contained end-to-end sample harness under
#      rosemary/cmd/connverify — real TCP target service + real forwarding
#      proxy driving the production limiter over real sockets, including the
#      three convergence scenarios (agent disconnect / forward delete /
#      server shutdown) and the P95 first-byte measurement at concurrency 8;
#   3. a Linux cross-build of the wired server package (covers the
#      proxy_linux.go call sites);
#   4. the package-main facade tests when the platform can build the full
#      server (on Windows the pre-existing WinDivert.dll / WinDivert64.sys
#      embed assets are required by proxy_windows.go; see README "Build").
#
# Optional: RACE=1 ./verify_connect_limit.sh  (run the e2e harness under -race)
#
# Exit code is non-zero if any check fails.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR/rosemary"

echo "=============================================================="
echo " Rosemary connect-limit verification"
echo " go: $(go version)"
echo "=============================================================="

echo
echo "== [1/4] connectlimit unit tests (race detector) =="
go test -race -count=1 ./connectlimit/...

echo
echo "== [2/4] end-to-end proxy+target sample harness =="
if [ "${RACE:-0}" = "1" ]; then
  go run -race ./cmd/connverify
else
  go run ./cmd/connverify
fi

echo
echo "== [3/4] compile wired server for Linux (all call sites) =="
GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go build ./...

echo
echo "== [4/4] package-main facade tests =="
if [ "$(go env GOOS)" != "windows" ] || { [ -f WinDivert.dll ] && [ -f WinDivert64.sys ]; }; then
  go test -vet=off -count=1 .
else
  echo "SKIP: package-main tests on Windows require WinDivert.dll and"
  echo "WinDivert64.sys next to proxy_windows.go (pre-existing build"
  echo "requirement; see README.md -> Build). The facade was validated with"
  echo "temporary placeholder embed assets during development; the"
  echo "connectlimit and connverify suites above need no such assets."
fi

echo
echo "=============================================================="
echo " ALL VERIFICATION STEPS COMPLETED SUCCESSFULLY"
echo "=============================================================="
