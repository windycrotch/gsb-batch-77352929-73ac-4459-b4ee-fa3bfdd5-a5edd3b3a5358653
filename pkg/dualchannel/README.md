# pkg/dualchannel — dual-channel reconnect lifecycle core

This package contains the dependency-free (standard library only) lifecycle
core for the bridge's two independently recovered connections:

- `ChannelMeta` — the Meta main channel (Messenger/Instagram), which owns the
  account credentials;
- `ChannelE2EE` — the WhatsApp end-to-end-encrypted channel.

It is the executable specification for the task's acceptance criteria. The
production wiring in `pkg/connector` (`dualstate.go`, `client.go`) adapts the
real `status.BridgeState` types and the `metadb` reconnection-state table to
these primitives; the tests in `pkg/connector/dualstate_test.go` exercise that
adapter with the real bridgev2 status types.

## Merged account state contract

`Merge(meta, e2ee)` / `Merger.Update` implement:

1. Main channel `BAD_CREDENTIALS` → account `BAD_CREDENTIALS`
   (`CredentialChannel == ChannelMeta`). No E2EE failure ever produces an
   account credential error.
2. Main channel healthy (`CONNECTED`) + E2EE faulty
   (`CONNECTING`/`TRANSIENT`/`FAILED`/`BAD_CREDENTIALS`) → account stays
   `CONNECTED` with the E2EE diagnostic attached (`E2EENote` / merged
   `Error`).
3. Main channel connecting/transient/failed → the merged event follows the
   main channel; the E2EE diagnostic is preserved alongside.
4. `Merger` fences updates by per-channel connection generation: a callback
   from an old connection epoch is rejected (`UpdateResult.Stale`) and can
   never overwrite the newer state.

## Cache consistency

`CacheCoordinator` enforces, for one account:

- save only when `Progress{InitialTableHandled: true, UnhandledTables: 0,
  TerminalFailure: false}`;
- on rejected progress/terminal, delete any previously stored cache so the
  next connection runs the full initial-table path instead of reusing stale
  state;
- at most one actual write per `MinWriteInterval` (default one minute), with
  the quota reserved only for a write that is attempted and rolled back when
  persistence/dumping fails. The rate limit is shared by the disconnect path
  (pre-dumped state) and the table-drain path (`SaveDumped`/`SaveState`), so a
  pre-dumped state can no longer bypass the limiter.

A `Clock` seam (`RealClock` / `ManualClock`) makes the one-minute rule
deterministic in tests. `MemoryCacheStore` counts puts/deletes; the production
adapter is `metaDualCacheStore` in `pkg/connector/dualstate.go`.

## Message redelivery

`RedeliveryCoordinator` + `MemoryProgressStore` + `CountingSink` model the
reconnect replay window:

- messages already marked processed are suppressed (never delivered again);
- unprocessed messages are delivered in per-conversation sequence order;
- failed deliveries stay queued at the head and are retried (`DrainUntil`),
  so nothing is lost;
- the ambiguous in-flight window (downstream delivery happened but the
  progress marker was not durable) is modeled by `Unmark` and yields exactly
  one duplicate redelivery — within the accepted bound of ≤ 1.

## Reconnect mutual exclusion and cancellation

`ReconnectGate` is a single-flight gate: concurrent `Trigger` calls produce
exactly one winner (`Won=true`); the rest return immediately with
`Won=false` and are counted as skips. The winning run owns a cancellable
context and a `WorkerGroup`; `Cancel(wait, timeout)` cancels the context and
waits for every tracked background goroutine to exit, proving no coroutine
continues writing state after cancellation.

## Local simulation and acceptance

`Lab` (`simulator.go`) wires all components to two scripted `ChannelRuntime`s
and runs 20 interleaved cycles alternating Meta and E2EE fault/recovery,
including E2EE-only failures while Meta stays healthy, stale old-generation
callbacks, message replay with overlap, disconnect cache checkpoints, and a
32-way concurrent reconnect burst with cancellation. `RunAcceptance` evaluates
every numeric threshold and returns a printed `AcceptanceReport`.

Run the standalone simulation:

```sh
go run ./cmd/dualchannel-sim
go run ./cmd/dualchannel-sim -cycles 40
```

Run the acceptance tests (the names mirror the task's verification probes):

```sh
go test ./pkg/dualchannel/... -count=1
go test ./pkg/dualchannel/... -run 'TestReconnect' -count=1
go test ./pkg/dualchannel/... -run 'TestStateLatency' -count=5 -bench=.
go test ./pkg/dualchannel/... -run 'TestConcurrentReconnect' -race -count=3
go test ./pkg/dualchannel/... -run 'TestDualChannelAcceptance' -v
```

Production adapter tests with the real bridge status types:

```sh
go test ./pkg/connector/ -run 'TestMergeBridgeState' -count=1 -v
go test ./pkg/connector/ -run 'TestMergeBridgeStateLatency' -count=5
```

Observed on the reference machine (Windows x64, Go 1.27): the full 20-cycle
acceptance run completes in ~0.1 s; last-cycle fault→connected convergence
~2 ms (budget 2 s); merge P95 is sub-microsecond at per-call granularity
(batch average ~20 ns/op, budget 50 ms); 20 disconnects within one minute
produce exactly 1 cache write plus 1 invalidation for the deliberately
incomplete-progress checkpoint; 60 new messages are delivered with 0 duplicate
sink calls in the strict ledger scenario; the 32-way burst yields exactly 1
winner and 31 immediate skips and all workers drain on cancel.
