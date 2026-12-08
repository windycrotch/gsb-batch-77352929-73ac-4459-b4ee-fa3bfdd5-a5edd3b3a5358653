#!/usr/bin/env bash
# Local acceptance harness for the gateway session lifecycle.
# Runs entirely over loopback; no external network or real client required.
#
# Usage: ./scripts/acceptance.sh
set -euo pipefail

cd "$(dirname "$0")/.."

# The environment may have an unreachable checksum database; module downloads
# still work through the module proxy, so disable only the sumdb lookup.
export GOSUMDB="${GOSUMDB:-off}"
export GOFLAGS="${GOFLAGS:-}"

echo "==> unit + integration tests (race detector)"
go test -race -count=1 -timeout 240s ./...

echo
echo "==> load: 200 connections x 20 req/s, latency + online-count drift"
go run ./cmd/loadtest -connections 200 -rps 20 -duration 5s

echo
echo "==> lifecycle: handshake gate, identifiable rejection, kick"
go run ./cmd/lifecycledemo

echo
echo "==> shutdown: drain within 2s, every connection closed"
go run ./cmd/shutdowndemo

echo
echo "All acceptance checks passed."
