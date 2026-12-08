# Lifecycle acceptance harness

Real-process, dependency-free acceptance tests for the graceful-shutdown and
redelivery contract. It builds with only the standard library plus the local
`lifecycle` module, so it runs with no network access and no third-party
services.

## What it asserts

- 200 concurrent triggers (batches of 10 events): trigger-to-execution
  admission P95 ≤ 200 ms.
- On a stop signal: no new work is admitted; every refusal is counted and
  remains redeliverable.
- Signal-to-terminal P99 ≤ 5 s for all in-flight workers and batches.
- Signal-to-process-exit ≤ 8 s.
- Heap growth during the drain ≤ 64 MiB over the pre-drain baseline.
- One task name never runs twice concurrently; overlapping firings are skipped
  with a distinguishable counter rather than queued or lost.
- One failing record in a batch fails exactly that record; the batch is never
  reported all-success.
- Work unfinished at the grace deadline is marked `incomplete`, never success,
  even when the handler ignores cancellation.
- Unfinished and failed batches are replayed after a restart, only the
  non-successful records are redelivered, and a resolved attempt never
  resurfaces.

## Run it

```bash
# from the repository root
cd acceptance
go run . orchestrate -workdir ./acceptance-work -cycles 3
```

Exit code is zero only when every assertion passes. The machine-readable
report is written to `<workdir>/orchestration-report.json`; per-cycle
shutdown metrics land in `<scenario>/reports/shutdown-*.json`.

The single binary has three modes, which the orchestrator drives against
spawned child processes but which can also be used directly when debugging:

```bash
go run . server      -state-dir ./work -grace 4.5s   # the process under test
go run . load        -url http://127.0.0.1:PORT -mode normal|overlap|drain|poison
go run . orchestrate -workdir ./work -cycles 3
```

The harness server exposes `GET /metrics` (live counters) and
`POST /shutdown` (begins the coordinated drain without an OS signal).
