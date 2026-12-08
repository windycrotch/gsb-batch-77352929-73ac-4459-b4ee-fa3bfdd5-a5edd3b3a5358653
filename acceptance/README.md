# Acceptance harness: broadcast retry convergence + auto-batch close drain

This package is the local, scriptable acceptance suite for the task
“广播重试与自动批量下的频道终态收敛” (checks A1–A10). It drives the real
public `github.com/centrifugal/gocent/v4` client over a loopback HTTP server
that speaks Centrifugo's `/api/<method>` wire protocol and can script, per
channel occurrence:

- **success** — `acceptance.OK()`;
- **temporary failure** — `acceptance.Temp()` (code 100, `temporary:true`,
  which `gocent.Retryable` retries);
- **permanent failure** — `acceptance.Perm(102, "unknown channel")` (or any
  non-retryable Centrifugo code).

The mock also supports gates (hold requests until released), per-request
delay, whole-batch HTTP 503 injection, per-channel occurrence counters and a
full log of every broadcast command (including those carried inside an
automatic `/api/batch`), so a test can reconcile the client's
`ChannelResult.Attempts` with the number of times the mock actually handled
each channel entry.

## Running the probes

These are the verification commands from the task contract; each maps to one
of the tests here:

```sh
# A1/A2/A7/A8/A10 — convergence, idempotent retry selection, duplicates,
# all-permanent stop, auto-batch parity. Repeated to catch scheduling flakes.
go test -run TestBroadcastRetryConvergence -count=20 ./...

# A4 — 200 channels, exactly 30% first-attempt temporary failures,
# 16 concurrent callers, AutoBatch{MaxInFlight:8, MaxBatchSize:8};
# asserts P95 <= 800ms and P99 <= 2s for a full BroadcastWithRetry.
go test -run TestBroadcastRetryBudget -count=5 \
  -bench BenchmarkBroadcastRetry -benchtime=10x ./...

# A3/A6 — queued calls during Close: drained-and-resulted or explicit
# errors only; Close drain <= 5s; race-clean under repetition.
go test -race -run TestAutoBatchCloseDrain -count=10 ./...

# A9 — cancellation during the retry wait returns promptly and keeps the
# first attempt's per-channel conclusions.
go test -run TestBroadcastRetryCancel -count=20 ./...

# A5 — 1000 queued calls: RSS/heap increment stays under 64 MiB.
go test -run TestAutoBatchQueueMemory -v ./acceptance/
```

`TestAutoBatchBatchWholeFailure` additionally covers hazard H1/I1: an
automatic batch failing as a whole (HTTP 503 before any command runs) is
retried by every carried `BroadcastWithRetry`, with positions merged and no
channel left ambiguous.

The suite uses only the Go standard library plus the module itself (the
Windows RSS probe uses `syscall`/`unsafe` in a `_test.go` file only; the
shipped package has no dependencies, cgo or `unsafe`).
