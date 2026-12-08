#!/usr/bin/env bash
# Copyright 2024 Antrea Authors
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# verify-tad-lifecycle.sh runs the local, repeatable verification suite for the
# Throughput Anomaly Detection request lifecycle. It does not require a
# Kubernetes cluster, Spark, or ClickHouse: the controller and status API are
# exercised against in-memory fakes.
#
# Usage:
#   ./hack/verify-tad-lifecycle.sh            # full suite
#   ./hack/verify-tad-lifecycle.sh -count=3   # repeat each test N times
#
# Each scenario prints the observable outcome it asserts, e.g.
#   normal completion:   NEW/SCHEDULED -> RUNNING -> COMPLETED, EndTime set, Spark App released
#   failure:             Spark FAILED / Spark App deleted -> TAD FAILED within one resync (<=30s)
#   delete cleanup:      Spark App + tadetector_local rows for this id removed, repeated delete is a no-op
#   restart recovery:    SCHEDULED/RUNNING re-tracked, existing Spark App adopted (created == 0)

set -o errexit
set -o nounset
set -o pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "${REPO_ROOT}"

GO=${GO:-go}
GOFLAGS=${GOFLAGS:--mod=mod}
export GOFLAGS

COUNT_FLAG=""
if [[ $# -gt 0 ]]; then
    COUNT_FLAG="$1"
fi

run() {
    local pkg="$1"
    shift
    echo
    printf '==> %s test %s %s' "${GO}" "${COUNT_FLAG}" "${pkg}"
    printf ' %q' "$@"
    printf '\n'
    ${GO} test ${COUNT_FLAG} "${pkg}" "$@"
}

echo "########################################################################"
echo "# TAD lifecycle verification (local, repeatable, no cluster required)"
echo "########################################################################"

# 1. Controller lifecycle: normal completion, failure, external deletion,
#    terminal-state irreversibility, monotonic progress, restart recovery and
#    deletion cleanup.
run ./pkg/controller/anomalydetector/... -run 'TestLifecycle|TestTADetection' -v

# 2. Status API: 50 concurrent requests x 20 polls, P95 <= 200ms, no state
#    flapping; also a completed request always reads back as COMPLETED.
run ./pkg/apiserver/registry/intelligence/throughputanomalydetector/... -run 'TestStatusAPI' -v
# 3. Race detector over the two packages touched by this lifecycle work.
echo
echo "==> ${GO} test -race ./pkg/controller/anomalydetector/... ./pkg/apiserver/registry/intelligence/throughputanomalydetector/..."
${GO} test -race ${COUNT_FLAG} ./pkg/controller/anomalydetector/... ./pkg/apiserver/registry/intelligence/throughputanomalydetector/...

echo
echo "All TAD lifecycle checks passed."
echo
echo "Observable outcomes asserted by the suite:"
echo "  - normal completion : SCHEDULED -> RUNNING -> COMPLETED, EndTime recorded, Spark App released"
echo "  - failure           : Spark FAILED (or Spark App externally deleted) -> TAD FAILED"
echo "  - terminal guard    : repeated reconciliation never moves COMPLETED/FAILED back to RUNNING"
echo "  - progress          : CompletedStages never regresses across updates"
echo "  - delete cleanup    : Spark App + tadetector_local rows for this id removed; repeated / never-started deletes are no-ops"
echo "  - restart recovery  : SCHEDULED/RUNNING re-tracked and NEW re-queued; existing Spark App adopted (no duplicate create)"
echo "  - status API        : 50 concurrent requests x 20 polls, P95 <= 200ms, no state flapping"
