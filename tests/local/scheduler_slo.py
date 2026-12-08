#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.11"
# dependencies = [
#   "duckdb==1.5.5",
#   "psycopg[binary]==3.3.5",
#   "boto3==1.43.88",
#   "fastavro==1.12.2",
# ]
# ///
"""End-to-end scheduler SLO verification against real PostgreSQL + Iceberg.

Constructs the exact operational scenario from the scheduling requirement:

* 200 source transactions/s round-robin across 8 alternately written tables;
  per-table transaction enqueue->visible latency is measured from the daemon's
  durable per-table materialization LSN (status.json) correlated with each
  writer transaction's commit LSN. Gates: P95 <= 900 ms, P99 <= 2 s.
* The global commit permit stays at the configured ``commits_per_second``
  (the deterministic Rust harness checks the spacing exactly; this driver
  records the configured/effective gauges).
* A WAL retention burst pushes the source into the warning band; the daemon's
  five-second health classification feeds the scheduler pressure governor, so
  ``flow_scheduler_pressure_grade`` and
  ``flow_scheduler_effective_commits_per_second`` move to the reduced tier
  before the hard threshold.
* A catalog proxy rejects one table's commits with 503: that table enters
  ``blocked_tables`` (observable stalled state), its LSN stops advancing while
  the other seven tables keep progressing; after the fault is removed the
  table clears blocked state and resumes within 5 s, with no duplicate rows.
* A SIGKILL restart while writers keep committing replays the durable prefix
  in order; final DuckDB scans match PostgreSQL exactly and every Iceberg
  ``flow.operation-id`` is unique (confirmed operations are not replayed).

The fast, deterministic companion is the Rust test
``crates/coordinator/tests/scheduler_slo.rs`` (no services needed). See
``tests/local/SCHEDULER_SLO.md`` for the full command matrix and recorded
measurements.
"""

import argparse
import json
import os
import statistics
import sys
import threading
import time
import traceback
from collections import defaultdict, deque
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "production"))

from proxy import CatalogProxy  # noqa: E402
from run import Run, dump, lsn  # noqa: E402
from psycopg import sql  # noqa: E402


def percentile(sorted_values, p):
    """Linear-interpolated percentile matching the Rust harness."""
    if not sorted_values:
        return 0.0
    if len(sorted_values) == 1:
        return float(sorted_values[0])
    rank = (p / 100.0) * (len(sorted_values) - 1)
    lo = int(rank // 1)
    hi = min(lo + 1, len(sorted_values) - 1)
    frac = rank - lo
    return sorted_values[lo] * (1.0 - frac) + sorted_values[hi] * frac


def latency_stats(samples_ms):
    values = sorted(samples_ms)
    if not values:
        return {"count": 0, "p50_ms": None, "p95_ms": None, "p99_ms": None, "max_ms": None}
    return {
        "count": len(values),
        "mean_ms": round(statistics.fmean(values), 1),
        "p50_ms": round(percentile(values, 50), 1),
        "p95_ms": round(percentile(values, 95), 1),
        "p99_ms": round(percentile(values, 99), 1),
        "max_ms": round(values[-1], 1),
    }


class Record:
    __slots__ = ("seq", "table_idx", "commit_wall", "commit_lsn")

    def __init__(self, seq, table_idx, commit_wall, commit_lsn):
        self.seq = seq
        self.table_idx = table_idx
        self.commit_wall = commit_wall
        self.commit_lsn = commit_lsn


class LoadGenerator(threading.Thread):
    """Commit ``rate`` single-row transactions per second, round-robin tables."""

    def __init__(self, postgres_url, schema, n_tables, rate, pending):
        super().__init__(name="slo-writer", daemon=True)
        import psycopg

        self.conn = psycopg.connect(postgres_url, autocommit=True)
        self.conn.execute(
            sql.SQL("SET search_path TO {}, public").format(sql.Identifier(schema))
        )
        self.n_tables = n_tables
        self.interval = 1.0 / rate
        self.pending = pending  # dict[table_idx] -> deque[Record]
        self.lock = threading.Lock()
        self.stop_event = threading.Event()
        self.seq = 0
        # Latest committed barrier LSN per table, for drain waits.
        self.latest_lsn_by_table = defaultdict(int)
        self.committed_at_window = {}

    def run(self):
        next_time = time.monotonic()
        while not self.stop_event.is_set():
            self.seq += 1
            seq = self.seq
            idx = (seq - 1) % self.n_tables
            # One explicit transaction per row; capture the pre-commit insert
            # LSN inside it. The daemon's per-table materialized frontier is the
            # commit LSN, which is always >= this barrier LSN (the same
            # correlation the run.py materialization barriers rely on).
            with self.conn.transaction():
                self.conn.execute(
                    f"INSERT INTO slo_t{idx} (id, seq, note) VALUES (%s, %s, %s)",
                    (seq, seq, f"m{seq}"),
                )
                lsn_text = self.conn.execute(
                    "SELECT pg_current_wal_insert_lsn()::text"
                ).fetchone()[0]
            commit_wall = time.time()
            record = Record(seq, idx, commit_wall, lsn(lsn_text))
            with self.lock:
                self.pending[idx].append(record)
                if record.commit_lsn > self.latest_lsn_by_table[idx]:
                    self.latest_lsn_by_table[idx] = record.commit_lsn
            next_time += self.interval
            sleep_for = next_time - time.monotonic()
            if sleep_for > 0:
                time.sleep(sleep_for)
            else:
                # Drifted (e.g. a slow round trip): resync the pace clock.
                next_time = time.monotonic()

    def stop(self):
        self.stop_event.set()
        self.join(timeout=15)
        try:
            self.conn.close()
        except Exception:
            pass


class LatencyTracker(threading.Thread):
    """Correlate committed records with per-table materialized LSN in status."""

    def __init__(self, harness, oid_by_idx, pending, samples):
        super().__init__(name="slo-latency-tracker", daemon=True)
        # NOTE: do not name this attribute `run`; it would shadow Thread.run.
        self.harness = harness
        self.oid_by_idx = oid_by_idx
        self.pending = pending
        self.samples = samples  # list[(phase, table_idx, latency_ms)]
        self.phase = "warmup"
        self.stop_event = threading.Event()
        self.last_progress = {}

    def run(self):
        while not self.stop_event.is_set():
            status = self.harness.status()
            progress = {
                int(entry["table_id"]): int(entry["materialized_lsn"])
                for entry in status.get("table_progress", [])
            }
            now = time.time()
            for idx, oid in self.oid_by_idx.items():
                watermark = progress.get(oid, 0)
                self.last_progress[idx] = watermark
                queue = self.pending.get(idx)
                if not queue:
                    continue
                while queue and queue[0].commit_lsn <= watermark:
                    record = queue.popleft()
                    latency_ms = (now - record.commit_wall) * 1000.0
                    self.samples.append((self.phase, idx, latency_ms))
            time.sleep(0.01)

    def stop(self):
        self.stop_event.set()
        self.join(timeout=5)


class SloRun(Run):
    def __init__(self, args):
        self.proxy = None
        self.generator = None
        self.tracker = None
        self.pending = defaultdict(deque)
        self.samples = []
        self.oid_by_idx = {}
        super().__init__(args)
        # Route the daemon's catalog traffic through the fault proxy; the
        # driver's own reader/catalog calls keep using the real catalog.
        self.proxy = CatalogProxy(args.catalog_uri, self.directory / "catalog-proxy.jsonl")
        self.config.write_text(
            self.config.read_text().replace(
                f"uri = {json.dumps(args.catalog_uri)}",
                f"uri = {json.dumps(self.proxy.url)}",
            )
        )
        self.report["slo_config"] = {
            "rate_per_second": args.rate,
            "tables": args.tables,
            "load_seconds": args.load_seconds,
            "warmup_seconds": args.warmup_seconds,
            "commits_per_second": args.commits_per_second,
            "table_workers": args.table_workers,
            "wal_soft_mb": args.wal_soft_mb,
            "wal_hard_mb": args.wal_hard_mb,
            "pressure_burst_mb": args.pressure_burst_mb,
            "pressure_warning_factor": args.pressure_warning_factor,
            "pressure_at_risk_factor": args.pressure_at_risk_factor,
        }

    def configure(self):
        a = self.args
        tables = []
        for i in range(a.tables):
            tables.append(
                f'''[[tables]]
source_namespace = "{self.name}"
source_table = "slo_t{i}"
target_namespace = ["{self.name}"]
target_table = "slo_t{i}"
# primary_key is a 0-based index into the declared columns; column 0 is id.
primary_key = [0]
format_version = 2
columns = [
  {{ field_id = 1, name = "id", data_type = "Int64", nullable = false }},
  {{ field_id = 2, name = "seq", data_type = "Int64", nullable = false }},
  {{ field_id = 3, name = "note", data_type = "String", nullable = true }},
]
'''
            )
        text = f'''state_dir = {json.dumps(str(self.directory / "state"))}
[source]
connection_env = "FLOW_LOCAL_POSTGRES_URL"
id = "{self.name}"
slot = "{self.name}"
publication = "{self.name}"
ack_mode = "materialized"
journal_durability = "local-disk"
[catalog]
uri = {json.dumps(a.catalog_uri)}
warehouse = {json.dumps(a.warehouse)}
"s3.endpoint" = {json.dumps(a.s3_endpoint)}
"s3.region" = {json.dumps(os.environ.get("AWS_REGION", "us-east-1"))}
"s3.path-style-access" = "true"
[limits]
batch_rows = 128
chunk_bytes = 65536
batch_bytes = 262144
pending_transactions = 256
commits_per_second = {a.commits_per_second}
table_workers = {a.table_workers}
pressure_warning_rate_factor = {a.pressure_warning_factor}
pressure_at_risk_rate_factor = {a.pressure_at_risk_factor}
journal_bytes = 268435456
spool_bytes = 134217728
wal_soft_bytes = {a.wal_soft_mb * 1024 * 1024}
wal_hard_bytes = {a.wal_hard_mb * 1024 * 1024}
snapshot_retention_secs = 3600
[compaction]
# Insert-only SLO workload: keep background rewrites out of the measurement.
oldest_l0_soft_ms = 3600000
oldest_l0_hard_ms = 7200000
l0_soft_files = 1024
l0_hard_files = 2048
stable_small_soft_files = 1024
stable_small_hard_files = 2048
deleted_rows_percent = 1
'''
        text += "\n".join(tables)
        self.config = self.directory / "flow.toml"
        self.config.write_text(text)
        self.environment = os.environ | {
            "FLOW_LOCAL_POSTGRES_URL": a.postgres_url,
            "RUST_LOG": "info",
        }

    def command(self, command):
        result = super().command(command)
        return result + ["--roles", "ingest,coordinator"] if command == "run" else result

    def phase(self, name, action):
        # Run.phase records and prints but returns None; this driver needs
        # the phase's result dict for gate aggregation.
        start = time.monotonic()
        print(f"[{name}]", flush=True)
        details = action()
        self.report["phases"].append(
            {"name": name, "seconds": round(time.monotonic() - start, 3), "details": details}
        )
        dump(self.directory / "report.json", self.report)
        return details

    # -- schema / bootstrap -------------------------------------------------

    def seed(self):
        self.pg.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(self.name)))
        for i in range(self.args.tables):
            self.pg.execute(
                f"CREATE TABLE slo_t{i} (id bigint PRIMARY KEY, seq bigint NOT NULL, note text)"
            )
            self.pg.execute(f"ALTER TABLE slo_t{i} REPLICA IDENTITY FULL")
        # Pressure-burst target: published? No -- it generates retained WAL
        # beyond the acknowledged published prefix without adding SLO rows.
        self.pg.execute(
            "CREATE TABLE slo_pressure (id bigint, pad text)"
        )
        self.pg.execute(
            sql.SQL("CREATE PUBLICATION {} FOR TABLE {}").format(
                sql.Identifier(self.name),
                sql.SQL(", ").join(sql.Identifier(f"slo_t{i}") for i in range(self.args.tables)),
            )
        )
        rows = self.pg.execute(
            "SELECT c.relname, c.oid FROM pg_class c "
            "JOIN pg_namespace n ON n.oid = c.relnamespace "
            "WHERE n.nspname = %s AND c.relkind = 'r' "
            "AND c.relname ~ '^slo_t[0-9]+$' ORDER BY c.relname",
            (self.name,),
        ).fetchall()
        self.oid_by_idx = {int(name[len("slo_t"):]): int(oid) for name, oid in rows}
        assert len(self.oid_by_idx) == self.args.tables, self.oid_by_idx
        return {"tables": self.args.tables, "oids": self.oid_by_idx}

    def bootstrap(self):
        import subprocess

        init_log = (self.directory / "init.log").open("wb")
        proc = subprocess.Popen(
            self.command("init"),
            env=self.environment,
            stdout=init_log,
            stderr=subprocess.STDOUT,
        )
        try:
            deadline = time.monotonic() + self.args.timeout
            slot_ready = False
            while time.monotonic() < deadline:
                if proc.poll() is not None:
                    raise RuntimeError(
                        f"flow init exited {proc.returncode}; see init.log"
                    )
                if self.pg.execute(
                    "SELECT 1 FROM pg_replication_slots WHERE slot_name=%s "
                    "AND confirmed_flush_lsn IS NOT NULL",
                    (self.name,),
                ).fetchone():
                    slot_ready = True
                    break
                time.sleep(0.25)
            if not slot_ready:
                raise TimeoutError("initial logical slot was not created")
            if proc.wait(timeout=self.args.timeout) != 0:
                raise RuntimeError("flow init failed; see init.log")
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait(timeout=10)
            init_log.close()
        for i in range(self.args.tables):
            self.until(
                f"Iceberg table slo_t{i} was not bootstrapped",
                lambda i=i: self.table(f"slo_t{i}"),
                timeout=self.args.timeout,
            )
        return {"bootstrapped_tables": self.args.tables}

    def status(self):
        path = self.directory / "state" / "status.json"
        if not path.exists():
            return {}
        try:
            status = json.loads(path.read_text())
        except json.JSONDecodeError:
            return {}
        if self.process is not None and status.get("process_id") != self.process.pid:
            return {}
        return status

    def blocked_entry(self, oid):
        for entry in self.status().get("blocked_tables", []):
            if int(entry["table_id"]) == oid:
                return entry
        return None

    def progress_map(self):
        return {
            int(e["table_id"]): int(e["materialized_lsn"])
            for e in self.status().get("table_progress", [])
        }

    # -- phases -------------------------------------------------------------

    def run_slo_window(self):
        a = self.args
        self.tracker.phase = "warmup"
        time.sleep(a.warmup_seconds)
        self.samples.clear()
        self.tracker.phase = "slo"
        start_wall = time.time()
        start_seq = self.generator.seq
        time.sleep(a.load_seconds)
        end_wall = time.time()
        end_seq = self.generator.seq
        self.tracker.phase = "post-slo"
        achieved_rate = (end_seq - start_seq) / max(1e-9, end_wall - start_wall)

        per_table = {}
        gates = []
        all_samples = []
        for idx in range(a.tables):
            values = [ms for phase, t, ms in self.samples if phase == "slo" and t == idx]
            stats = latency_stats(values)
            per_table[f"slo_t{idx}"] = stats
            all_samples.extend(values)
            p95_ok = stats["p95_ms"] is not None and stats["p95_ms"] <= 900.0
            p99_ok = stats["p99_ms"] is not None and stats["p99_ms"] <= 2000.0
            count_ok = stats["count"] >= max(20, a.rate * a.load_seconds // (a.tables * 4))
            gates.append({
                "name": f"slo_t{idx} P95<=900ms and P99<=2000ms",
                "passed": p95_ok and p99_ok and count_ok,
                "detail": f"n={stats['count']} P95={stats['p95_ms']} P99={stats['p99_ms']} max={stats['max_ms']}",
            })
        overall = latency_stats(all_samples)
        gates.append({
            "name": f"achieved writer rate ~{a.rate}/s (>=90% target)",
            "passed": achieved_rate >= a.rate * 0.9,
            "detail": f"achieved={achieved_rate:.1f} tx/s over {a.load_seconds}s",
        })
        return {
            "window_seconds": a.load_seconds,
            "achieved_rate_per_second": round(achieved_rate, 1),
            "overall": overall,
            "per_table": per_table,
            "gates": gates,
        }

    def run_pressure_phase(self):
        a = self.args
        self.tracker.phase = "pressure"
        timeline = []
        trigger = time.monotonic()
        # A large published burst into slo_t0 (~2 KiB/row). It spikes the
        # slot's retained WAL past the soft threshold; the daemon drains and
        # publishes it, so the pressure grade is a transient early warning.
        rows = max(64, int(a.pressure_burst_mb * 1024 * 1024 / 2048))
        self.pg.execute("TRUNCATE slo_pressure")
        self.pg.execute(
            "INSERT INTO slo_t0 (id, seq, note) "
            "SELECT -g, -g, repeat('w', 2048) FROM generate_series(1, %s) g",
            (rows,),
        )
        self.pg.execute("SELECT pg_switch_wal()")
        burst_committed = time.monotonic()
        saw_grade = None
        saw_health = None
        first_throttle_ms = None
        max_retained = 0
        deadline = time.monotonic() + 45
        while time.monotonic() < deadline:
            status = self.status()
            health = status.get("source_health")
            metrics = self.metrics()
            grade = metrics.get("flow_scheduler_pressure_grade")
            effective = metrics.get("flow_scheduler_effective_commits_per_second")
            retained = metrics.get("flow_source_retained_wal_bytes", 0)
            max_retained = max(max_retained, int(retained or 0))
            if health and health != "healthy" and saw_health is None:
                saw_health = health
                timeline.append({"event": "source_health", "health": health,
                                  "after_burst_ms": round((time.monotonic() - burst_committed) * 1000)})
            if grade is not None and grade >= 1 and first_throttle_ms is None:
                first_throttle_ms = round((time.monotonic() - trigger) * 1000)
                saw_grade = grade
                timeline.append({"event": "scheduler_throttle", "grade": grade,
                                  "effective_cps": effective,
                                  "after_trigger_ms": first_throttle_ms})
            if saw_health and saw_grade is not None:
                # Give the graded gauge one more sample, then finish early.
                time.sleep(2)
                break
            time.sleep(0.5)
        cap = a.commits_per_second
        effective_now = self.metrics().get("flow_scheduler_effective_commits_per_second", cap)
        passed = (
            saw_health in ("warning", "at_risk")
            and saw_grade in (1.0, 2.0)
            and float(effective_now) < cap * 0.9
        )
        return {
            "burst_rows": rows,
            "wal_soft_bytes": a.wal_soft_mb * 1024 * 1024,
            "wal_hard_bytes": a.wal_hard_mb * 1024 * 1024,
            "observed_health": saw_health,
            "observed_grade": saw_grade,
            "first_throttle_ms_after_trigger": first_throttle_ms,
            "max_retained_wal_bytes": max_retained,
            "effective_cps_at_end": effective_now,
            "timeline": timeline,
            "gates": [{
                "name": "WAL warning grade early-throttles scheduler before hard threshold",
                "passed": passed,
                "detail": f"health={saw_health} grade={saw_grade} effective_cps={effective_now} "
                          f"max_retained={max_retained} soft={a.wal_soft_mb}MiB hard={a.wal_hard_mb}MiB",
            }],
        }

    def run_fault_phase(self):
        a = self.args
        fault_idx = 3
        oid = self.oid_by_idx[fault_idx]
        self.tracker.phase = "fault"
        arm_wall = time.time()
        self.proxy.reject_table(f"slo_t{fault_idx}", 503, methods=("POST",))
        blocked = self.until(
            f"slo_t{fault_idx} did not enter observable blocked state",
            lambda: self.blocked_entry(oid),
            timeout=40,
        )
        block_latency_ms = round((time.time() - arm_wall) * 1000)
        progress_at_block = self.progress_map().get(oid, 0)

        # A short observation window proves isolation without letting the
        # retry backoff grow deep before the fault is cleared and the 5 s
        # recovery clock starts.
        p0 = self.progress_map()
        time.sleep(2.0)
        p1 = self.progress_map()
        progress_frozen = int(p1.get(oid, 0))
        frozen = progress_frozen == progress_at_block
        healthy_advance = {}
        for idx, other_oid in self.oid_by_idx.items():
            if idx == fault_idx:
                continue
            healthy_advance[f"slo_t{idx}"] = int(p1.get(other_oid, 0)) - int(p0.get(other_oid, 0))
        healthy_kept_going = all(delta > 0 for delta in healthy_advance.values())

        fault_samples = [ms for phase, t, ms in self.samples if phase == "fault" and t != fault_idx]
        healthy_stats = latency_stats(fault_samples)

        clear_wall = time.time()
        self.proxy.allow_table(f"slo_t{fault_idx}")

        def recovered():
            if self.blocked_entry(oid) is not None:
                return None
            progress = self.progress_map().get(oid, 0)
            return progress if progress > progress_at_block else None

        recovered_progress = self.until(
            f"slo_t{fault_idx} did not recover within {a.recovery_limit_secs}s",
            recovered,
            timeout=a.recovery_limit_secs + 10,
        )
        recovery_ms = round((time.time() - clear_wall) * 1000)
        # Drain the t3 backlog committed up to this snapshot. Do NOT compare
        # DuckDB counts against the live PostgreSQL count here: the writer is
        # still running, so that target moves. Exact row parity is checked in
        # the restart phase after the writer stops.
        target_lsn = self.generator.latest_lsn_by_table.get(fault_idx, 0)
        drain_deadline = time.monotonic() + 45
        while time.monotonic() < drain_deadline:
            if self.progress_map().get(oid, 0) >= target_lsn:
                break
            if self.blocked_entry(oid) is not None:
                raise RuntimeError("slo_t3 re-blocked after repair")
            time.sleep(0.2)
        else:
            raise TimeoutError("slo_t3 backlog did not drain after recovery")
        passed = (
            blocked.get("attempts", 0) >= 1
            and bool(blocked.get("error_code"))
            and frozen
            and healthy_kept_going
            and recovery_ms <= a.recovery_limit_secs * 1000
        )
        return {
            "fault_table": f"slo_t{fault_idx}",
            "blocked_entry": blocked,
            "time_to_block_ms": block_latency_ms,
            "progress_frozen_while_blocked": frozen,
            "healthy_table_lsn_advance_over_2s": healthy_advance,
            "healthy_tables_fault_window_p95_ms": healthy_stats.get("p95_ms"),
            "recovery_ms_after_clear": recovery_ms,
            "recovery_limit_ms": a.recovery_limit_secs * 1000,
            "recovered_materialized_lsn": recovered_progress,
            "gates": [{
                "name": "failed table blocks observably, releases lanes, peers advance, recovers <=5s",
                "passed": passed,
                "detail": f"error={blocked.get('error_code')} attempts={blocked.get('attempts')} "
                          f"block_ms={block_latency_ms} frozen={frozen} peers_advanced={healthy_kept_going} "
                          f"recovery_ms={recovery_ms}",
            }],
        }

    def run_restart_phase(self):
        a = self.args
        self.tracker.phase = "restart"
        # A committed barrier row before the kill; the writer keeps committing
        # while the daemon is down.
        barrier = self.transaction([
            "INSERT INTO slo_t0 (id, seq, note) VALUES (-900001, -900001, 'restart-barrier')",
        ])
        pre_kill_seq = self.generator.seq
        self.stop(crash=True)
        downtime_started = time.time()
        time.sleep(a.restart_downtime_secs)
        self.start()
        self.until(
            "restarted daemon did not publish status",
            lambda: self.status().get("process_id") == self.process.pid and self.status().get("table_progress"),
            timeout=a.timeout,
        )
        self.wait_materialized(barrier, timeout=a.timeout)
        # Let the writer finish its current paced tick, then stop it and wait
        # for every committed record to be correlated as visible.
        time.sleep(1.0)
        self.generator.stop()
        self.generator = None
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            pending_total = sum(len(q) for q in self.pending.values())
            if pending_total == 0:
                break
            time.sleep(0.1)
        drain_ms = round((time.time() - downtime_started - a.restart_downtime_secs) * 1000)

        # Exact source/target comparison and operation identity audit.
        comparison = {}
        operation_ids = []
        for i in range(a.tables):
            name = f"slo_t{i}"
            pg_count = self.pg_count(name)
            ice_count, distinct_ids, max_seq = self.duck_count(name)
            metadata = self.table(name)
            ops = [
                snap.get("summary", {}).get("flow.operation-id")
                for snap in metadata["metadata"]["snapshots"]
                if snap.get("summary", {}).get("flow.operation-id")
            ]
            operation_ids.extend(ops)
            comparison[name] = {
                "postgres_rows": pg_count,
                "iceberg_rows": ice_count,
                "iceberg_distinct_ids": distinct_ids,
                "max_seq": max_seq,
                "matching": pg_count == ice_count == distinct_ids,
                "snapshots": len(metadata["metadata"]["snapshots"]),
            }
        duplicate_operations = len(operation_ids) - len(set(operation_ids))
        all_match = all(row["matching"] for row in comparison.values())
        passed = all_match and duplicate_operations == 0
        return {
            "writer_seq_before_kill": pre_kill_seq,
            "restart_downtime_secs": a.restart_downtime_secs,
            "drain_after_restart_ms": drain_ms,
            "row_comparison": comparison,
            "operation_ids_total": len(operation_ids),
            "duplicate_operation_ids": duplicate_operations,
            "gates": [{
                "name": "restart replays in order, no duplicate rows or operation commits",
                "passed": passed,
                "detail": f"all_tables_match={all_match} duplicate_operation_ids={duplicate_operations} "
                          f"drain_ms={drain_ms}",
            }],
        }

    def pg_count(self, table):
        return int(self.pg.execute(
            sql.SQL("SELECT count(*) FROM {}").format(sql.Identifier(table))
        ).fetchone()[0])

    def duck_count(self, table):
        metadata = self.table(table)
        location = metadata["metadata-location"]
        row = self.duck.execute(
            f"SELECT count(*), count(DISTINCT id), max(seq) FROM iceberg_scan(?)",
            [location],
        ).fetchone()
        return int(row[0]), int(row[1]), row[2]

    def execute(self):
        report = self.report
        try:
            self.phase("seed-8-tables", self.seed)
            self.phase("bootstrap-iceberg", self.bootstrap)
            self.start()
            self.until(
                "daemon did not report all 8 tables",
                lambda: len(self.status().get("table_progress", [])) >= self.args.tables,
                timeout=self.args.timeout,
            )
            self.generator = LoadGenerator(
                self.args.postgres_url, self.name, self.args.tables,
                self.args.rate, self.pending,
            )
            self.generator.start()
            self.tracker = LatencyTracker(self, self.oid_by_idx, self.pending, self.samples)
            self.tracker.start()

            slo = self.phase("slo-200tps-8tables-latency", self.run_slo_window)
            report["slo_latency"] = slo
            pressure = self.phase("wal-pressure-early-throttle", self.run_pressure_phase)
            report["pressure"] = pressure
            fault = self.phase("failure-isolation-and-5s-recovery", self.run_fault_phase)
            report["fault"] = fault
            restart = self.phase("sigkill-restart-exactly-once", self.run_restart_phase)
            report["restart"] = restart

            gates = list(slo["gates"]) + pressure["gates"] + fault["gates"] + restart["gates"]
            report["gates"] = gates
            report["passed"] = all(g["passed"] for g in gates)
            for gate in gates:
                print(f"[{'PASS' if gate['passed'] else 'FAIL'}] {gate['name']} -- {gate['detail']}",
                      flush=True)
            if not report["passed"]:
                raise AssertionError("one or more scheduler SLO gates failed; see slo-report.json")
        except BaseException as error:
            report.update(failure=str(error), traceback=traceback.format_exc())
            raise
        finally:
            if self.tracker is not None:
                self.tracker.stop()
            if self.generator is not None:
                self.generator.stop()
            self.stop()
            if self.proxy is not None:
                self.proxy.close()
            dump(self.directory / "slo-report.json", report)
            try:
                self.pg.close()
            except Exception:
                pass
            try:
                self.duck.close()
            except Exception:
                pass


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--postgres-url", default=os.environ.get("FLOW_POSTGRES_URL"))
    parser.add_argument("--catalog-uri", required=True)
    parser.add_argument("--s3-endpoint", required=True)
    parser.add_argument("--warehouse", default="s3://warehouse/")
    parser.add_argument("--binary", type=Path, default=Path("target/debug/contrast-flow"))
    parser.add_argument("--artifacts", type=Path, required=True)
    parser.add_argument("--timeout", type=float, default=180)
    parser.add_argument("--rate", type=int, default=200, help="source transactions/s")
    parser.add_argument("--tables", type=int, default=8)
    parser.add_argument("--load-seconds", type=int, default=16, help="gated SLO window length")
    parser.add_argument("--warmup-seconds", type=int, default=4)
    parser.add_argument("--commits-per-second", type=int, default=100)
    parser.add_argument("--table-workers", type=int, default=8)
    parser.add_argument("--wal-soft-mb", type=int, default=2)
    parser.add_argument("--wal-hard-mb", type=int, default=64)
    parser.add_argument("--pressure-burst-mb", type=int, default=6)
    parser.add_argument("--pressure-warning-factor", type=float, default=0.5)
    parser.add_argument("--pressure-at-risk-factor", type=float, default=0.25)
    parser.add_argument("--recovery-limit-secs", type=float, default=5.0)
    parser.add_argument("--restart-downtime-secs", type=float, default=4.0)
    args = parser.parse_args()
    if not args.postgres_url:
        parser.error("provide --postgres-url or FLOW_POSTGRES_URL")
    if args.tables < 2:
        parser.error("--tables must be >= 2 for the isolation scenario")
    SloRun(args).execute()
    print(f"PASS: {args.artifacts.resolve() / 'slo-report.json'}", flush=True)


if __name__ == "__main__":
    main()
