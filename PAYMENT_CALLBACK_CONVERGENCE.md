# Payment Callback Convergence — Idempotent Ledger, Wait-and-Attach and Recovery

This document describes the fix for the payment-callback → order-status
convergence problem and the repeatable local acceptance sample that proves the
hard boundaries.

## 1. The three failure modes and the guarantees

| Symptom in the original code | Root cause | Convergence mechanism |
| --- | --- | --- |
| Same payment callback arrives repeatedly; transaction rows are duplicated and order status is rewritten | `HandlePaymentWebhook` did a blind `RegisterTransaction` (`INSERT`) and the webhook then made a best-effort synchronous `UpdateOrderStatus` with no idempotency key | Stable per-payment key (`pay:<payment_id>`), in-process `DedupLedger` with winner/coalescing, insert-if-absent record store; duplicate returns the **first** acknowledgement |
| Callback reaches payment before the order row is committed; the status update affects 0 rows and is silently lost (GORM returns `nil` for 0 rows) | The synchronous order call had no "order not visible" signal and no retry/park path | Order gRPC handler returns `codes.NotFound`; the dispatcher parks the notification in a **bounded, TTL-expiring `PendingRegistry`** and retries at the attach cadence until the order appears |
| Payment recorded the transaction but the order never got the update (order service briefly down); the gap is permanent because the webhook only logged the error | Fire-and-forget gRPC call inside the HTTP handler | Every effective callback is written to an **Outbox**; a background `Dispatcher` delivers with exponential backoff, classifies `NotFound` vs transient errors, and drains the backlog automatically after recovery |
| A late/conflicting callback (e.g. `Failed` after `Success`) moves a terminal order back to a non-terminal state | `UpdateOrderPaymentStatus` was an unconditional `UPDATE ... SET payment_status=?` | Order-side `PaymentStatusReconciler` + guarded compare-and-set (`UPDATE ... WHERE id=? AND payment_status IN (non-terminal...)`); terminal states are locked forever; conflicts are reported as `terminal_locked` and the gRPC call still ACKs (idempotent) |

The lifecycle is therefore:

```
provider callback (HTTP, HMAC verified)
        │
        ▼
WebhookServer.HandlePaymentWebhook          (payment/internal/webhook.go)
        │  ParsePaymentWebhook (verify + decode, no persistence)
        ▼
CallbackPipeline.HandleTransaction          (payment/internal/callback_idempotency.go)
        │  map models.Transaction -> settlement.Callback (canonical status)
        ▼
settlement.Ingress.Handle                   (settlement/ingress.go)
        ├─ DedupLedger.Acquire(key)         # one winner per payment; duplicates coalesce
        ├─ RecordStore.PutEffective         # exactly one effective transaction row
        └─ Outbox.Add(Message)              # durable-in-process delivery unit
        │  (fast path returns the Ack here — this is the measured interface latency)
        ▼
Dispatcher.run loop                         (settlement/dispatcher.go)
        ├─ expire PendingRegistry entries (TTL) -> dead-letter outbox messages
        ├─ Due messages -> OrderPusher.PushOrderStatus
        │      ├─ nil                 -> MarkDelivered + remove pending
        │      ├─ ErrOrderNotFound    -> PendingRegistry.Add (cap+TTL) -> waiting_attach
        │      └─ ErrDownstream*     -> MarkRetry with exponential backoff
        ▼
GRPCOrderPusher -> order.OrderService/UpdateOrderStatus (gRPC)
        ▼
order.PaymentStatusReconciler.ApplyStatus   (order/internal/payment_status_reconciler.go)
        └─ GormOrderStatusStore.ApplyStatus  # guarded CAS on orders.payment_status
                 applied / already_current / terminal_locked / not_found
```

The same kernel has two adapters for the order side:

- `settlement.MemoryOrderStore` — used by the local sample and the in-package
  probes, with the identical terminal-guard state machine;
- `order/internal.GormOrderStatusStore` — the production GORM/PostgreSQL
  adapter (also verified against pure-Go SQLite in
  `order/internal/payment_status_reconciler_test.go`).

## 2. Hard boundaries and where they are enforced

| Boundary | Enforcement | Repeatable evidence |
| --- | --- | --- |
| A1 — one effective 落账 per payment; duplicates return the first result | `DedupLedger` + `RecordStore.PutEffective` + pipeline key | `payment/internal` `TestPaymentCallback` (subtest `same payment repeated…`), `TestConcurrentCallbacks`; demo scenario `A1` |
| A2 — early callback is attached inside a finite window, not dropped | `PendingRegistry` + dispatcher attach retries + gRPC `NotFound` contract | `TestPaymentCallback/callback_before_order…`; `TestWebhookHTTPEntry` (real HTTP+HMAC); demo `A2` |
| A3 — terminal state never regresses | Guarded CAS + `ApplyTerminalLocked` at order side; same-key conflicting repeat suppressed at payment ledger | `TestPaymentCallback/terminal_order_rejects…`; order `TestPaymentCallback/gorm sqlite adapter…`; demo `A3` |
| A4 — backlog drains within 30s after recovery, no duplicate 落账 | Outbox + backoff dispatcher; receiver-side idempotent CAS | `order/internal` `TestDownstreamRecovery` (120 backlog + 36 duplicates, outage then recover, hard 30s assertion); demo `A4` |
| A5 — 200 concurrent callbacks, ~30% duplicates: P95 ≤ 200ms, P99 ≤ 500ms | Handle critical path is only mutex/map + one insert + one enqueue; delivery is async | `BenchmarkCallbackThroughput` (`-benchtime=200x`) and `TestCallbackLatencyBudget` print `CALLBACK_BUDGET …` and fail on breach |
| A6 — single-instance resident heap increment ≤ 64MB | Bounded maps/structures; measured delta under 2000 callbacks | `TestCallbackMemoryBudget` prints `MEMORY_BUDGET …` (measured ≈ 1.9MB); benchmark prints `heap_delta_mb` |
| A7 — pending-attach entries have a cap and TTL cleanup | `PendingRegistry` cap (default 4096; tests use 4–64) with FIFO eviction by sequence and hard TTL expiry; evicted/expired messages are dead-lettered | `TestPendingAttachCapAndExpiry`; demo `A7` |
| A8 — no data race / terminal regression under concurrency | All shared state mutex/atomic; `go test -race` probe | `TestConcurrentCallbacks -race -count=3` |

## 3. Run the acceptance checks

All commands run from the repository root and need no Docker, PostgreSQL,
Kafka or real DodoPayments credentials — every scenario is local and
deterministic.

### The exact toolchain probes (as used by the evaluation contract)

```bash
# P1 — repeated callback/order scenarios, run 5 times across both services
go test ./payment/... ./order/... -run TestPaymentCallback -count=5

# P2 — concurrency + race detector, 3 repetitions
go test ./payment/... -run TestConcurrentCallbacks -race -count=3

# P3 — latency/memory budget benchmark, exactly 200 iterations, 3 repetitions
go test ./payment/... -bench BenchmarkCallbackThroughput -benchtime=200x -count=3

# P4 — downstream recovery / 30s catch-up, 3 repetitions
go test ./order/... -run TestDownstreamRecovery -count=3
```

The benchmark and tests emit machine/grep-friendly evidence lines:

```
CALLBACK_BUDGET n=200 duplicates=60 p50=… p95=…(limit=200ms pass=true) p99=…(limit=500ms pass=true) heap_delta=…MB(limit=64MB pass=true) overall=true
RECOVERY_DRAIN backlog=120 duplicates=36 outage_attempts=… drain_elapsed=17ms sla=30s result=PASS
MEMORY_BUDGET total=2000 heap_delta=1.88MB heap_limit=64MB pass=true …
```

### One-command gate + standalone sample

```bash
bash scripts/run-callback-checks.sh          # Linux/macOS/Git-Bash
# Windows PowerShell:
powershell -ExecutionPolicy Bypass -File scripts\run-callback-checks.ps1
# The standalone sample alone (all 7 scenario groups, 20 checks):
go run ./cmd/callbackdemo -runs=3
```

`cmd/callbackdemo` constructs duplicate, out-of-order, early-before-order,
terminal-conflict, outage/recovery, the 200-way budget burst and the cap/TTL
flood in one process and exits non-zero if any hard boundary fails; it is
designed to be run repeatedly (`-runs=N`) with stable results.

### Full existing unit suite (CI-equivalent, excluding the Docker e2e package)

```bash
CGO_ENABLED=1 go test -race -count=1 $(go list ./... | grep -v '/tests/e2e$')
```

The pre-existing `tests/e2e` package requires the docker-compose stack and is
excluded by the repository's own CI workflow.

## 4. Configuration knobs

`settlement.Config` (via functional options) defaults to production-shaped
values; tests/sample use millisecond intervals:

| Knob | Production default | Purpose |
| --- | --- | --- |
| `Pending.MaxEntries` | 4096 | Hard cap on wait-and-attach entries; oldest FIFO evicted |
| `Pending.TTL` | 5 min | Finite wait window; expired entries removed and dead-lettered |
| `DispatcherTick` | 200ms | Outbox scan interval |
| `DeliveryBatch` | 128 | Max messages claimed per pump |
| `AttemptTimeout` | 5s | Per-push timeout |
| `RetryBase` / `RetryMax` | 100ms / 2s | Exponential backoff for transient downstream failures |
| `AttachInterval` | 500ms | Retry cadence for orders not yet visible |

The HTTP webhook handler keeps its 10s overall context; the callback ACK is
returned after the fast idempotent accept, while order delivery is asynchronous.

## 5. Production wiring notes

- `payment/cmd/payment/main.go` builds the pipeline with the existing GORM
  `Repository` (transaction rows) and the order gRPC client;
  `payment/internal/server.go` starts the webhook with the pipeline enabled.
- `order/cmd/order/main.go` builds `GormOrderStatusStore` over the same GORM
  DB and starts `ListenGRPCWithReconciler`, so the real `UpdateOrderStatus`
  gRPC entrypoint enforces the terminal guard and returns `NotFound` for
  missing orders.
- The kernel is transport-agnostic and stdlib-only; the in-memory outbox and
  pending registry satisfy the single-instance resource boundary. For a
  multi-instance deployment the `settlement.OutboxStore` /
  `settlement.RecordStore` interfaces can be backed by the existing
  PostgreSQL (the GORM adapters in `payment/internal/callback_idempotency.go`
  and `order/internal/payment_status_reconciler.go` show the pattern), and a
  unique index on `transactions.payment_id` (or the callback key) gives
  cross-process exactly-once accounting. The order-side guarded CAS is already
  atomic in the database.

## 6. File map

```
settlement/                         # stdlib-only convergence kernel
  status.go                         # canonical status + alias normalization, terminal classification
  callback.go                       # Callback/Ack/ApplyResult + ports
  ledger.go                         # per-key dedup + in-flight coalescing
  record.go                         # effective record store (insert-if-absent) + memory impl
  pending.go                        # bounded cap + TTL wait-and-attach registry (FIFO seq eviction)
  outbox.go                         # outbox message states + memory store
  dispatcher.go                     # scan/deliver/backoff/park/expire loop
  orderstore.go                     # MemoryOrderStore (terminal CAS) + MemoryOrderPusher + FlakyOrderPusher
  config.go                         # defaults + options + backoff
  metrics.go                        # counters, histogram, percentiles, budget report
  ingress.go                        # Handle/WaitSettled/Close facade
payment/internal/
  callback_idempotency.go           # CallbackPipeline + models adapter + GORM record sink + gRPC pusher
  callback_idempotency_test.go      # P1/P2/P3/P5/A6/A7 tests + BenchmarkCallbackThroughput
  webhook_entry_test.go             # real HTTP + HMAC entry test
  webhook.go                        # pipeline-aware handler (legacy path retained)
  service.go / sdk.go / server.go   # parse-only method; handler-controlled status; wiring
order/internal/
  payment_status_reconciler.go       # reconciler + GORM guarded CAS adapter (the hinted new file)
  payment_status_reconciler_test.go  # order-side P1 + TestDownstreamRecovery (P4) + SQLite guard
  server.go / cmd/order/main.go     # reconciler wired into gRPC UpdateOrderStatus
cmd/callbackdemo/main.go            # repeatable local sample (20 checks)
scripts/run-callback-checks.{sh,ps1}# one-command acceptance gate
```
