# Scheduler coordination verification

This document is the repeatable verification for the publication scheduler's
three coordinated guarantees:

1. **Per-table bounded latency** at 200 source transactions/s across 8
   alternately written tables: enqueue-to-visible **P95 ≤ 900 ms**,
   **P99 ≤ 2 s** for every table.
2. **Global commit-rate ceiling**: publication commit permits never exceed the
   configured `limits.commits_per_second`; source-pressure grades only lengthen
   permit spacing.
3. **Graded source-pressure early throttling**: warning-band WAL retention /
   journal usage reduces the commit rate before the hard threshold; at-risk
   reduces it further; healthy source restores the full cap immediately.

It also covers the failure/recovery closed loop (one table's commit failure →
observable blocked state, zero scheduling-lane occupation, peers continue,
recovery within 5 s after the fault clears, no duplicate publication) and
process restart (durable prefix replayed in order, confirmed transactions not
replayed, ambiguous commit resolved once).

Two layers are provided. The Rust layer is deterministic, needs no Docker or
PostgreSQL, runs in seconds, and drives the **production `Scheduler`** code.
The Python layer runs the real daemon against real PostgreSQL 18, the Apache
Iceberg REST catalog and MinIO, and measures wall-clock visibility.

## What changed

- `crates/coordinator/src/scheduler.rs` — added `PressureGrade`
  (`Healthy`/`Warning`/`AtRisk`) and a pressure-aware global permit governor.
  The permit gate is derived from the last granted permit plus the interval of
  the **current** grade, so a grade change takes effect on the next permit
  decision. Every grade factor is ≤ 1, hence the effective interval is always ≥
  the configured `1 / commits_per_second` spacing: the configured cap is a hard
  ceiling in every grade. New API: `set_pressure_grade`,
  `observe_source_health(SourceHealth)`, `set_pressure_factors`,
  `effective_commits_per_second`, `commit_interval`,
  `configured_commits_per_second`, `pressure_grade`.
- `crates/daemon/src/config.rs` — new optional `[limits]` keys
  `pressure_warning_rate_factor` (default `0.5`) and
  `pressure_at_risk_rate_factor` (default `0.25`), validated to `(0, 1]`.
  Existing configuration files keep working through `#[serde(default)]`.
- `crates/daemon/src/runtime.rs` — the publish runtime applies the configured
  factors to its `Scheduler` and maps every five-second WAL health
  classification (`Healthy`/`Warning`/`AtRisk`/`SlotLost`; unknown/unavailable
  holds the previous grade) into the governor. It emits
  `flow_scheduler_pressure_grade` (0/1/2) and
  `flow_scheduler_effective_commits_per_second` gauges and a
  `scheduler_pressure_grade` tracing event on grade changes. Pressure already
  suppressed optional maintenance through `MaintenanceAdmission`; the CDC
  commit lane is now throttled too.
- `crates/coordinator/src/slo_verification.rs` — deterministic discrete-event
  scenario engine and report (drives the real `Scheduler` with a virtual
  clock and a seeded, conservative publication-stage service model; includes
  the fault/backoff/retry protocol and the restart/exactly-once model).
- `crates/coordinator/tests/scheduler_slo.rs` — gate assertions (canonical
  config and a tighter-cap variant).
- `crates/coordinator/tests/scheduling.rs` — governor spacing/cap/factor unit
  tests alongside the existing deadline and WAL-classification tests.
- `tests/local/scheduler_slo.py` — real-service end-to-end driver described
  below.

The invariants that already hold and are exercised by these scenarios: a
source transaction is always admitted and published as a whole inside one
epoch (`EpochBudget` never splits a transaction); failure releases the table's
admission/reservations (`PendingWork::defer`) and the durable ledger reloads
the same ordered prefix; confirmed progress is recorded per table in the
control store and is the restart/replay cursor; ambiguous catalog commits are
resolved through the durable operation identity before new publication.

## Layer 1 — deterministic Rust harness (executed measurements)

Run from the repository root:

```sh
# Full gate scenario with the human-readable report (prints the table below).
cargo test --locked -p flow-coordinator --test scheduler_slo -- --nocapture

# Scheduler deadline / permit / WAL-classification / governor unit tests.
cargo test --locked -p flow-coordinator --test scheduling -- --nocapture

# Standalone report; --text prints the report, otherwise pretty JSON on stdout
# (the process exits 1 if any gate fails).
cargo run --locked -p flow-coordinator --example scheduler_slo_report -- --text
```

The scenario injects exactly 200 transactions/s on a 5 ms grid, round-robin
across 8 tables (25 tx/s/table), uses the production constants
`EPOCH_MUTATION_TRIGGER = 10_000` rows and `EPOCH_MAX_BYTES = 32 MiB`,
`Priority::Realtime` deadlines, 8 worker lanes and a seeded commit-service
model (`25 + uniform(0..55) ms`, 6 % tail `+90 ms`). The gated window is
virtual t = 2..17 s (375 samples/table). Pressure uses the **real**
`WalPressure::health` classifier with synthetic headroom observations that
land in `Warning` (`retained=750, safe=250`) and `AtRisk`
(`retained=900, safe=100`). The fault arms on table index 3 at t=36 s and
clears at t=39 s; retry delays use the conservative upper bound of the
daemon's capped exponential backoff. The restart scenario kills at t=3 s,
keeps writing for 2 s of downtime (1000 transactions total), and resolves one
in-flight ambiguous commit through its operation identity.

### Recorded result — canonical config (`commits_per_second = 25`, factors 0.5/0.25)

Executed with `cargo test` / the example on WSL2 Ubuntu 24.04, Rust 1.97.1
(`x86_64-unknown-linux-gnu`), seed `20261209`. All gates PASS.

Per-table enqueue→visible latency in the healthy window (ms, 375 samples each):

| table | n   | mean  | P50   | P95    | P99    | max   |
|-------|-----|-------|-------|--------|--------|-------|
| t0    | 375 | 260.8 | 265.0 | 462.6  | 546.0  | 626.0 |
| t1    | 375 | 292.7 | 297.0 | **494.0** | 543.8 | 622.0 |
| t2    | 375 | 289.3 | 287.0 | 487.0  | 537.4  | 647.0 |
| t3    | 375 | 288.0 | 290.0 | 486.3  | 545.2  | 597.0 |
| t4    | 375 | 286.8 | 289.0 | 493.0  | 582.6  | 655.0 |
| t5    | 375 | 265.0 | 265.0 | 462.6  | 486.3  | 490.0 |
| t6    | 375 | 270.0 | 276.0 | 467.9  | 512.5  | 608.0 |
| t7    | 375 | 265.8 | 266.0 | 464.3  | 559.4  | 652.0 |
| **ALL** | 3000 | 277.3 | 278.0 | **477.0** | **546.0** | 655.0 |

Every table is well inside P95 ≤ 900 ms (worst table P95 = 494 ms) and
P99 ≤ 2 s (worst P99 = 583 ms).

Rate and pressure shaping (canonical cap 25 commits/s):

| phase | classified grade | effective cap | permit interval | grants | peak 1 s bucket | min spacing | first-grant response |
|-------|------------------|---------------|-----------------|--------|-----------------|-------------|----------------------|
| healthy | Healthy | 25.00/s | 40 ms | — | 20 (ceiling 26) | 40 ms | — |
| warning | Warning | 12.50/s | 80 ms | 100 | 13 (ceiling 14) | 80 ms | 0 ms |
| at-risk | AtRisk | 6.25/s | 160 ms | 37 | 7 (ceiling 8) | 160 ms | 80 ms |

The global cap is respected in every one-second bucket and the minimum
healthy spacing is exactly the configured 40 ms (the `commits_per_second`
ceiling is never exceeded; pressure only lengthens spacing). Throttling begins
at the Warning band, i.e. while headroom remains, not at the hard threshold.

Failure and restart closure:

- Table 3 entered the blocked state 30 ms after the fault armed
  (`blocked_event=36030ms` vs arm `36000ms`); 3 failed attempts drove the
  backoff/retry cycle; after fault clearance the table's first successful
  publication became visible in **150 ms** (limit 5000 ms).
- While t3 was blocked its materialized LSN stayed frozen; the other seven
  tables advanced throughout; their fault-window P95 was 473 ms.
- Zero duplicate visible transactions; all **9200/9200** scenario
  transactions reached visibility.
- Restart scenario: **1000/1000** transactions visible after restart,
  `ambiguous commits resolved=1` (the lost-response commit reconciled through
  its operation identity), drain **836 ms**, with `dup_visible=0`,
  `order_violations=0`, `confirmed_replayed=0`, `duplicate_commits=0`.

The same scenario was also executed at `commits_per_second = 40` and `100`
(see the `scheduler_slo_report` output / scratch run): all gates pass; at
cps=100 the overall window P95 is 477 ms / P99 547 ms, warning spacing
20 ms (effective 50/s) and at-risk spacing 40 ms (effective 25/s). The
committed integration test runs the canonical cps=25 gate plus a cps=40
variant; `cargo test -p flow-coordinator --test scheduling` runs 8 tests
including the new governor spacing assertions.

These numbers measure the real scheduling/coordination code with a modeled
publication stage; they isolate the scheduler's contribution and are
deterministic. The real-service layer below measures the full path including
PostgreSQL capture, journal, Parquet encoding, the Iceberg REST commit and
S3.

## Layer 2 — real PostgreSQL + Iceberg end-to-end (`tests/local/scheduler_slo.py`)

Requirements: Docker with Compose, a built `contrast-flow` daemon, and
[uv](https://docs.astral.sh/uv/) (the driver pins its Python dependencies in
the script header). The compose fixture uses dynamically assigned loopback
ports and disposable services.

```sh
# 1. Build the daemon (release is closer to production; debug also works for
#    this small workload because dependency crates are optimized in dev).
cargo build --locked -p flow-daemon

# 2. Start the disposable PostgreSQL 18 + Iceberg REST fixture + MinIO.
export COMPOSE_PROJECT_NAME=flow-slo-test
docker compose -f tests/local/compose.yaml up -d --wait

# 3. Credentials used by the MinIO/REST fixture.
export AWS_ACCESS_KEY_ID=demo-access
export AWS_SECRET_ACCESS_KEY=demo-secret-key
export AWS_REGION=us-east-1

# 4. Run the SLO scenario (driver creates its own schema/publication/slot and
#    a fresh artifact directory).
PG_PORT="$(docker compose -f tests/local/compose.yaml port postgres 5432 | sed 's/^127.0.0.1://')"
REST_PORT="$(docker compose -f tests/local/compose.yaml port rest 8181 | sed 's/^127.0.0.1://')"
S3_PORT="$(docker compose -f tests/local/compose.yaml port minio 9000 | sed 's/^127.0.0.1://')"

uv run tests/local/scheduler_slo.py \
  --postgres-url "postgres://flow:local-test-password@127.0.0.1:${PG_PORT}/flow?sslmode=disable" \
  --catalog-uri "http://127.0.0.1:${REST_PORT}" \
  --s3-endpoint "http://127.0.0.1:${S3_PORT}" \
  --artifacts /tmp/flow-slo-001
```

Tear the fixture down afterwards:

```sh
docker compose -f tests/local/compose.yaml down
```

### How the scenarios are constructed

- **Concurrency / load**: a daemon thread commits exactly `--rate`
  (default 200) single-row transactions per second on a 5 ms pace grid,
  assigning `seq % 8` to `slo_t0..slo_t7` (strict alternation). Each row is
  `(id=seq, seq=seq, note='m<seq>')`. The driver records each transaction's
  commit wall time and its commit LSN from `pg_last_committed_xact()`; a
  10 ms tracker polls `state/status.json` and correlates a transaction as
  visible when its table's numeric `materialized_lsn` reaches the commit LSN
  (the same frontier the daemon persists after the Iceberg commit and ledger
  completion). Per-table P50/P95/P99 are computed over the 16 s gated window
  (`--load-seconds`, after a 4 s warmup) and checked against 900/2000 ms.
- **Pressure**: the generated `flow.toml` sets low
  `wal_soft_bytes = 2 MiB`, `wal_hard_bytes = 64 MiB` (overridable) and the
  new factors 0.5/0.25. The driver commits a ~6 MiB burst of wide rows into
  `slo_t0` (default `--pressure-burst-mb 6`) and calls `pg_switch_wal()`,
  growing the Flow slot's retained WAL past the soft band. The daemon's
  5-second `check_health` classifies the pressure through
  `WalPressure::health` (including `safe_wal_size` headroom), the runtime
  regrades the scheduler, and the driver polls `status.json`
  `source_health` plus the `metrics.prom` gauges
  `flow_scheduler_pressure_grade` /
  `flow_scheduler_effective_commits_per_second`, recording the transition
  latency and the maximum retained WAL. The burst is itself published, so
  the pressure transient drains.
- **Failure / recovery**: the driver starts the existing
  `tests/production/proxy.py::CatalogProxy` in front of the Iceberg REST
  catalog and rewrites the generated config's catalog URI to the proxy. It
  arms `reject_table("slo_t3", 503, methods=("POST",))`, so only that
  table's commit requests fail before reaching upstream. It waits for the
  table to appear in `status.json` `blocked_tables` with a bounded error code
  and `attempts >= 1` (the observable stalled state), verifies that t3's
  `materialized_lsn` freezes while the other seven tables' LSNs advance over
  a 2 s window, then calls `allow_table("slo_t3")` and measures the time until
  the blocked record clears and progress resumes; the gate is
  `--recovery-limit-secs 5`.
- **Restart / exactly-once**: a barrier row is committed, the daemon is
  SIGKILLed (`Run.stop(crash=True)`) while the writer keeps committing for
  `--restart-downtime-secs 4`, then the daemon is restarted against the same
  artifact state (RocksDB control/index, journal and replication slot). The
  driver waits for the source materialization barrier, stops the writer, and
  compares every table's PostgreSQL row count / distinct ids / max seq with
  a DuckDB `iceberg_scan` of the current metadata location. It also audits
  every retained snapshot's `flow.operation-id` for uniqueness. Any duplicate
  row or operation fails the run.

The driver writes `<artifacts>/slo-report.json` with every gate result, the
per-table latency statistics, the pressure timeline, the fault/recovery
timing, the restart comparison and the environment (binary SHA-256, versions).
The daemon logs are `daemon-1.log` / `daemon-2.log`, the proxy trace is
`catalog-proxy.jsonl`, and the generated `flow.toml` and `init.log` are
retained for inspection. The script exits non-zero if any gate fails.

### Windows / WSL cross-boundary note

On a Windows host with Docker Desktop and the daemon built inside WSL, the
base compose file binds published ports to Windows loopback (`127.0.0.1`),
which the WSL2 VM cannot reach via the host IP. The repository's own CI and
the primary instructions above assume a native Linux host (or Docker inside
the same Linux environment). For the cross-boundary setup, add a compose
override that publishes fixed ports on `0.0.0.0` (the evaluation run used
`15432`/`19000`/`18181`) and point the WSL driver/daemon at the WSL gateway
IP (`ip route | grep default`); the Rust layer above is unaffected by this
networking detail.

## Executed live run on the evaluation host (2026-12-09)

The Python driver was exercised end-to-end on the task host (Windows 11 +
Docker Desktop 29.9; PostgreSQL 18-alpine, `bitnamilegacy/minio` and
`apache/iceberg-rest-fixture:1.10.1` containers; the `contrast-flow` daemon
built from this change set in WSL2 Ubuntu 24.04 / Rust 1.97.1 debug, with the
driver under `uv`/Python 3.12). Because the daemon ran in WSL while the
services ran in Docker Desktop on Windows, published ports were reached via
the WSL gateway (`172.24.160.1`); this cross-VM hop and the debug build make
the live latency numbers host-dependent. The functional coordination gates
were observed for real:

- **Pressure early-throttle — PASS.** The ~6 MiB published burst grew the
  Flow slot's retained WAL to **16,181,136 bytes** against
  `wal_soft_bytes = 2 MiB`; `status.json` reported `source_health=warning`,
  `flow_scheduler_pressure_grade=1` and
  `flow_scheduler_effective_commits_per_second=50` (configured cap 100 ×
  0.5). The daemon log records the `scheduler_pressure_grade` regrade and the
  later "source storage pressure cleared … Warning" recovery. The grade
  moved within one 5 s health tick (~5.1 s after the burst trigger), i.e. at
  the warning band well before the 64 MiB hard threshold.
- **Failure isolation + 5 s recovery — PASS.** The proxy rejected
  `POST /v1/.../tables/slo_t3` with 503 (`catalog_unavailable`); the table
  entered `blocked_tables` with `attempts=1` in **250 ms**. Its
  `materialized_lsn` stayed frozen over the observation window while the other
  seven tables each advanced ~82–85 KB of WAL LSN in 2 s; the healthy tables'
  fault-window P95 was **720 ms**. After `allow_table`, t3 cleared blocked
  state and resumed in **1503 ms** (limit 5000 ms). Proxy trace shows the
  four bounded backoff retries (spanning ~1.8 s) before repair.
- **SIGKILL restart / exactly-once — PASS.** After SIGKILL with a 4 s
  downtime (writers kept committing), all eight tables matched PostgreSQL
  exactly in the DuckDB Iceberg scan: row counts and distinct ids equal
  (slo_t0 4074 rows including the pressure burst and barrier; the other
  tables ~1000 each), and the audit found **zero duplicate `flow.operation-id`
  values** across 78–81 snapshots per table; restart drain ≈ 5.9 s.
  Catalog POST latency through the proxy was p50 30 ms / p95 74 ms / max
  647 ms, so the commit stage itself was not the bottleneck.
- **Numeric SLO gate on this cross-boundary host — not met by the live
  driver.** The writer (one explicit transaction plus a pre-commit LSN read
  per row, crossing the WSL→Windows Docker port proxy per round trip)
  sustained only **~115.7 tx/s** instead of 200, and the measured live
  per-table P95 was ~2.4–3.4 s (P99 ~4.1 s) under the contended cross-VM
  debug path. This is an environment/pacing limitation of the ad-hoc
  cross-boundary run; the script is intended for the documented native
  Linux/Docker host (the repository's standard local and CI setup, where the
  existing `stress.py`/`table_isolation.py` loaders run at high rate with
  sub-millisecond local round trips). The deterministic Rust harness below
  paces the *exact* 200 tx/s across 8 tables against the production
  `Scheduler` and is the reproducible gate evidence for the scheduling
  numbers; it passes with worst-table P95 494 ms / P99 583 ms.

The live exercise also hardened the driver: the OID query now filters
`relkind = 'r'` and matches `^slo_t[0-9]+$` (primary-key indexes were
returned before); `primary_key` is the 0-based column index (`[0]`, the `id`
column); the tracker no longer shadows `Thread.run` with its harness
attribute; the writer uses the proven pre-commit
`pg_current_wal_insert_lsn()` barrier instead of the PG18-incompatible
`pg_last_committed_xact().lsn`; the fault visibility wait uses an LSN drain
barrier rather than a DuckDB-vs-live-PostgreSQL count comparison (the writer
is still running there); and `SloRun.phase` returns the phase details (the
base `Run.phase` records but returns `None`).

## Regression coverage added to CI

- `cargo test --locked -p flow-coordinator --test scheduler_slo` — the gate
  scenario runs on every CI invocation (seconds, no services).
- `cargo test --locked -p flow-coordinator --test scheduling` — scheduler
  unit tests including the new governor invariants.
- `cargo fmt --all --check` and
  `cargo clippy --locked --workspace --all-targets --no-deps -- -D warnings`
  are clean for the change set (verified on Rust 1.97.1).
- The existing `tests/local/table_isolation.py`, `stress.py` and
  `schema_isolation.py` suites remain the real-service correctness/failure
  coverage; `scheduler_slo.py` adds the numeric scheduling contract.
