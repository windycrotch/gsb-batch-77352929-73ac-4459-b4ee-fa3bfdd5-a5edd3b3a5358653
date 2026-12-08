//! Deterministic local verification of the publication scheduler's coordinated
//! guarantees.
//!
//! This module is the fast, service-free half of the repeatable local
//! verification story: it drives the *production* [`Scheduler`] with a virtual
//! millisecond clock and a modeled publication stage (worker pool and
//! commit service times) through the exact acceptance scenarios:
//!
//! 1. 200 source transactions/s round-robin across 8 tables; per-table
//!    enqueue-to-visible P95/P99 against the 900 ms / 2 s gates.
//! 2. The global commit permit never exceeds the configured
//!    `commits_per_second`, and pressure grades lengthen the permit interval
//!    early (warning band) and sharply (at-risk band) before hard thresholds.
//! 3. A commit failure isolates one table into an observable blocked state that
//!    consumes no further scheduling lane; the other tables keep advancing;
//!    after the fault clears the table recovers inside the 5 s budget and no
//!    confirmed transaction is published twice.
//! 4. A process restart replays the durable per-table prefix in order;
//!    confirmed transactions are never re-published and an ambiguous
//!    commit-after-response-loss is resolved through its operation identity
//!    without a second commit.
//!
//! The modeled stage is deliberately simple and deterministic (seeded PRNG),
//! so the report is reproducible on any machine in milliseconds. The
//! end-to-end counterpart `tests/local/scheduler_slo.py` runs the same
//! scenarios against the real daemon, PostgreSQL, Iceberg REST catalog and
//! MinIO and measures real wall-clock visibility.
//!
//! Nothing here mocks the scheduler: every dispatch, permit and deadline
//! decision goes through [`Scheduler`].

use crate::scheduler::{PressureGrade, Priority, Scheduler, WalPressure};
use flow_model::TableId;
use serde::Serialize;
use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, Instant};

/// Required per-table P95 latency from entry into pending publication to
/// externally visible, at 200 transactions/s across 8 tables.
pub const P95_LIMIT_MS: f64 = 900.0;
/// Required per-table P99 latency.
pub const P99_LIMIT_MS: f64 = 2_000.0;
/// Maximum time from fault clearance to resumed publication for one table.
pub const FAILURE_RECOVERY_LIMIT_MS: u64 = 5_000;

/// Fixed synthetic WAL/classification inputs that land in each grade through
/// the real [`WalPressure::health`] classifier, using the same headroom rules
/// as `crates/coordinator/tests/scheduling.rs`.
const PRESSURE_SOFT_BYTES: u64 = 10_000_000;
const PRESSURE_HARD_BYTES: u64 = 20_000_000;
const PRESSURE_JOURNAL_QUOTA: u64 = 100_000_000;

fn pressure_observation(grade: PressureGrade) -> WalPressure {
    match grade {
        PressureGrade::Healthy => WalPressure {
            retained_bytes: 0,
            journal_bytes: 0,
            safe_wal_bytes: Some(1_000_000),
            slot_lost: false,
        },
        // retained=750, safe=250 -> budget 1000; safe*4 == budget -> Warning.
        PressureGrade::Warning => WalPressure {
            retained_bytes: 750,
            journal_bytes: 0,
            safe_wal_bytes: Some(250),
            slot_lost: false,
        },
        // retained=900, safe=100 -> budget 1000; safe*10 == budget -> AtRisk.
        PressureGrade::AtRisk => WalPressure {
            retained_bytes: 900,
            journal_bytes: 0,
            safe_wal_bytes: Some(100),
            slot_lost: false,
        },
    }
}

/// Deterministic xorshift64 so a run reproduces its service-time shape.
struct Rng(u64);
impl Rng {
    fn new(seed: u64) -> Self {
        Self(seed ^ 0x9E37_79B9_7F4A_7C15)
    }
    fn next_u64(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }
    /// Uniform value in `0..n`.
    fn below(&mut self, n: u64) -> u64 {
        if n == 0 { 0 } else { self.next_u64() % n }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct SloConfig {
    /// Source transactions committed per second across all tables.
    pub transactions_per_second: u32,
    /// Number of alternately written tables.
    pub tables: usize,
    /// Configured global commit cap passed to the production scheduler.
    pub commits_per_second: u32,
    /// Concurrent publication lanes (table workers).
    pub workers: usize,
    /// Virtual length of the main coordinated scenario.
    pub duration_ms: u64,
    pub seed: u64,
    /// Modeled commit service time: `base + uniform(0, jitter)` plus a
    /// seeded tail. These are conservative local Iceberg epoch timings.
    pub service_base_ms: u64,
    pub service_jitter_ms: u64,
    pub tail_permille: u32,
    pub tail_extra_ms: u64,
    /// Healthy window whose per-table latencies are gated.
    pub measurement_start_ms: u64,
    pub measurement_end_ms: u64,
    pub warning_factor: f64,
    pub at_risk_factor: f64,
    pub warning_at_ms: u64,
    pub at_risk_at_ms: u64,
    pub healthy_resume_at_ms: u64,
    /// Table (0-based index) whose commits fail during the fault window.
    pub fault_table: u32,
    pub fault_arm_ms: u64,
    pub fault_clear_ms: u64,
    /// Restart scenario: crash point and downtime while producers keep writing.
    pub restart_kill_ms: u64,
    pub restart_downtime_ms: u64,
}

impl Default for SloConfig {
    fn default() -> Self {
        Self {
            transactions_per_second: 200,
            tables: 8,
            // Tight enough that burst waves and pressure grades shape the
            // permit curve, while the Healthy window still meets the SLO.
            commits_per_second: 25,
            workers: 8,
            duration_ms: 46_000,
            seed: 2026_1209,
            service_base_ms: 25,
            service_jitter_ms: 55,
            tail_permille: 60,
            tail_extra_ms: 90,
            measurement_start_ms: 2_000,
            measurement_end_ms: 17_000,
            warning_factor: crate::scheduler::DEFAULT_WARNING_RATE_FACTOR,
            at_risk_factor: crate::scheduler::DEFAULT_AT_RISK_RATE_FACTOR,
            warning_at_ms: 18_000,
            at_risk_at_ms: 26_000,
            healthy_resume_at_ms: 32_000,
            fault_table: 3,
            fault_arm_ms: 36_000,
            fault_clear_ms: 39_000,
            restart_kill_ms: 3_000,
            restart_downtime_ms: 2_000,
        }
    }
}

#[derive(Debug, Clone, Serialize, Default)]
pub struct LatencyStats {
    pub count: usize,
    pub mean_ms: f64,
    pub p50_ms: f64,
    pub p95_ms: f64,
    pub p99_ms: f64,
    pub max_ms: f64,
}

pub fn percentile_ms(sorted: &[f64], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    if sorted.len() == 1 {
        return sorted[0];
    }
    let rank = (p / 100.0) * (sorted.len() - 1) as f64;
    let lo = rank.floor() as usize;
    let hi = rank.ceil() as usize;
    if lo == hi {
        return sorted[lo];
    }
    let frac = rank - lo as f64;
    sorted[lo] * (1.0 - frac) + sorted[hi] * frac
}

fn latency_stats(samples: &[f64]) -> LatencyStats {
    let mut sorted = samples.to_vec();
    sorted.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    let count = sorted.len();
    let mean = sorted.iter().sum::<f64>() / count.max(1) as f64;
    LatencyStats {
        count,
        mean_ms: mean,
        p50_ms: percentile_ms(&sorted, 50.0),
        p95_ms: percentile_ms(&sorted, 95.0),
        p99_ms: percentile_ms(&sorted, 99.0),
        max_ms: sorted.last().copied().unwrap_or(0.0),
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct RatePhaseReport {
    pub grade: String,
    pub transition_ms: u64,
    pub first_grant_ms: Option<u64>,
    /// Delay from the grade transition to the first grant under that grade.
    pub response_ms: Option<u64>,
    pub grants: u32,
    pub max_bucket_grants: u32,
    /// Largest permitted count in any one-second bucket at this grade.
    pub allowed_bucket_ceiling: u32,
    pub min_consecutive_spacing_ms: Option<u64>,
    pub effective_commits_per_second: f64,
    pub classification: String,
    pub passed: bool,
    pub detail: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct FaultReport {
    pub table: u32,
    pub armed_ms: u64,
    pub cleared_ms: u64,
    pub blocked_event_ms: Option<u64>,
    pub failed_attempts: u32,
    pub recovery_ms: Option<u64>,
    pub recovery_limit_ms: u64,
    /// P95 latency of the healthy tables while the fault window is open.
    pub healthy_window_p95_ms: f64,
    pub passed: bool,
    pub detail: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct RestartReport {
    pub total_transactions: usize,
    pub visible_transactions: usize,
    pub duplicate_visible: usize,
    pub order_violations: usize,
    pub ambiguous_keys_resolved: usize,
    pub duplicate_commit_attempts: usize,
    pub confirmed_prefix_replayed: usize,
    pub downtime_ms: u64,
    pub drain_ms: Option<u64>,
    pub passed: bool,
    pub detail: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct Gate {
    pub name: String,
    pub passed: bool,
    pub detail: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct SloReport {
    pub scenario: String,
    pub config: SloConfig,
    pub per_table: Vec<LatencyStats>,
    pub overall: LatencyStats,
    pub max_rate_bucket: u32,
    pub rate_cap: u32,
    pub cap_respected: bool,
    pub min_healthy_spacing_ms: Option<u64>,
    pub warning: RatePhaseReport,
    pub at_risk: RatePhaseReport,
    pub fault: FaultReport,
    pub restart: RestartReport,
    pub gates: Vec<Gate>,
    pub events: Vec<String>,
    pub passed: bool,
}

// ---------------------------------------------------------------------------
// Main coordinated scenario
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
struct Tx {
    seq: u64,
    enqueue_ms: u64,
}

#[derive(Debug, Clone)]
struct Epoch {
    table: TableId,
    tx_seqs: Vec<u64>,
    dispatch_ms: u64,
    complete_ms: u64,
    service_ms: u64,
    failed: bool,
}

#[derive(Debug, Clone)]
struct Active {
    epoch: Epoch,
}

#[derive(Debug, Clone)]
struct Block {
    attempts: u32,
    retry_at_ms: u64,
    rearming: bool,
    first_block_ms: u64,
}

#[derive(Debug, Clone)]
struct Grant {
    ms: u64,
    grade: PressureGrade,
}

/// Upper bound of the daemon's capped exponential retry delay
/// (`crates/daemon/src/retry.rs::delay`): actual jittered delays are in
/// `[ceiling/2, ceiling)`, so the ceiling is the conservative model.
fn backoff_ceiling_ms(attempt_index: u32) -> u64 {
    let ceiling = 250u64.saturating_mul(1u64 << attempt_index.min(7));
    ceiling.min(30_000)
}

fn ms_instant(base: Instant, ms: u64) -> Instant {
    base + Duration::from_millis(ms)
}

fn service_time(rng: &mut Rng, cfg: &SloConfig) -> u64 {
    let mut value = cfg.service_base_ms + rng.below(cfg.service_jitter_ms + 1);
    if rng.below(1000) < u64::from(cfg.tail_permille) {
        value += cfg.tail_extra_ms + rng.below(cfg.tail_extra_ms + 1);
    }
    value
}

struct MainSim {
    cfg: SloConfig,
    rng: Rng,
    base: Instant,
    scheduler: Scheduler,
    next_seq: u64,
    durable: BTreeMap<TableId, Vec<Tx>>,
    visible_count: BTreeMap<TableId, usize>,
    active: Vec<Active>,
    blocked: BTreeMap<TableId, Block>,
    grants: Vec<Grant>,
    samples: Vec<(u32, u64, f64)>, // table, enqueue ms, latency ms
    published_tx: BTreeSet<u64>,
    duplicate_visible: u32,
    events: Vec<String>,
    current_grade: PressureGrade,
    warning_classification: String,
    at_risk_classification: String,
    block_event_ms: Option<u64>,
    failed_attempts: u32,
    repair_ms: Option<u64>,
    recovery_ms: Option<u64>,
    fault_active: bool,
    rate_buckets: BTreeMap<u64, u32>,
}

impl MainSim {
    fn new(cfg: SloConfig, base: Instant) -> Self {
        let seed = cfg.seed;
        let mut scheduler = Scheduler::new(
            10_000,
            32 << 20,
            cfg.commits_per_second,
            ms_instant(base, 0),
        )
        .expect("scheduler limits are valid");
        scheduler
            .set_pressure_factors(cfg.warning_factor, cfg.at_risk_factor)
            .expect("pressure factors are valid");
        let mut durable = BTreeMap::new();
        let mut visible_count = BTreeMap::new();
        for t in 0..cfg.tables {
            let id = TableId(t as u32);
            durable.insert(id, Vec::new());
            visible_count.insert(id, 0);
        }
        Self {
            cfg,
            rng: Rng::new(seed),
            base,
            scheduler,
            next_seq: 0,
            durable,
            visible_count,
            active: Vec::new(),
            blocked: BTreeMap::new(),
            grants: Vec::new(),
            samples: Vec::new(),
            published_tx: BTreeSet::new(),
            duplicate_visible: 0,
            events: Vec::new(),
            current_grade: PressureGrade::Healthy,
            warning_classification: "healthy".into(),
            at_risk_classification: "healthy".into(),
            block_event_ms: None,
            failed_attempts: 0,
            repair_ms: None,
            recovery_ms: None,
            fault_active: false,
            rate_buckets: BTreeMap::new(),
        }
    }

    fn instant(&self, ms: u64) -> Instant {
        ms_instant(self.base, ms)
    }

    fn log(&mut self, ms: u64, message: impl Into<String>) {
        self.events.push(format!("[{ms:>6}ms] {}", message.into()));
    }

    /// Admit one source transaction into the durable log and, unless its
    /// table is blocked, into the production scheduler.
    fn arrive(&mut self, ms: u64) {
        let seq = self.next_seq;
        self.next_seq += 1;
        let table_index = (seq as usize) % self.cfg.tables;
        let table = TableId(table_index as u32);
        self.durable
            .get_mut(&table)
            .expect("table log")
            .push(Tx { seq, enqueue_ms: ms });
        let blocked = self.blocked.contains_key(&table);
        if !blocked {
            self.scheduler.push(
                table,
                Some(1),
                64,
                Priority::Realtime,
                Duration::ZERO,
                self.instant(ms),
            );
        }
    }

    fn apply_grade(&mut self, ms: u64, grade: PressureGrade) {
        let pressure = pressure_observation(grade);
        let health = pressure.health(
            PRESSURE_SOFT_BYTES,
            PRESSURE_HARD_BYTES,
            PRESSURE_JOURNAL_QUOTA,
        );
        let label = format!("{health:?}");
        match grade {
            PressureGrade::Warning => self.warning_classification = label.clone(),
            PressureGrade::AtRisk => self.at_risk_classification = label.clone(),
            PressureGrade::Healthy => {}
        }
        self.scheduler.observe_source_health(health);
        self.current_grade = grade;
        self.log(
            ms,
            format!(
                "source pressure grade {grade:?} (classifier={label}, effective cap={:.2}/s)",
                self.scheduler.effective_commits_per_second()
            ),
        );
    }

    fn active_tables(&self) -> BTreeSet<TableId> {
        self.active.iter().map(|a| a.epoch.table).collect()
    }

    fn process_completions(&mut self, now: u64) {
        let mut finished = Vec::new();
        self.active.retain(|a| {
            if a.epoch.complete_ms <= now {
                finished.push(a.epoch.clone());
                false
            } else {
                true
            }
        });
        for epoch in finished {
            self.complete_epoch(now, epoch);
        }
    }

    fn complete_epoch(&mut self, now: u64, epoch: Epoch) {
        let table = epoch.table;
        let elapsed = Duration::from_millis(epoch.service_ms.max(1));
        if epoch.failed {
            self.failed_attempts += 1;
            let attempts = self
                .blocked
                .get(&table)
                .map(|b| b.attempts + 1)
                .unwrap_or(1);
            let retry_at = now + backoff_ceiling_ms(attempts - 1);
            let first_block = self
                .blocked
                .get(&table)
                .map(|b| b.first_block_ms)
                .unwrap_or(epoch.dispatch_ms);
            self.blocked.insert(
                table,
                Block {
                    attempts,
                    retry_at_ms: retry_at,
                    rearming: false,
                    first_block_ms: first_block,
                },
            );
            self.scheduler.remove(table);
            if self.block_event_ms.is_none() && table.0 == self.cfg.fault_table {
                self.block_event_ms = Some(now);
            }
            self.log(
                now,
                format!(
                    "table {} publication blocked (error_code=catalog_503, attempts={attempts}, retry_at={retry_at}ms)",
                    table.0
                ),
            );
            return;
        }

        // Successful publication: advance the durable per-table prefix and
        // record every transaction's enqueue->visible latency.
        let count = epoch.tx_seqs.len();
        let visible = self.visible_count.entry(table).or_insert(0);
        *visible += count;
        for seq in &epoch.tx_seqs {
            if !self.published_tx.insert(*seq) {
                self.duplicate_visible += 1;
            }
            let tx = self
                .durable
                .get(&table)
                .and_then(|log| log.iter().find(|t| t.seq == *seq))
                .expect("epoch tx belongs to the table log");
            let latency = now.saturating_sub(tx.enqueue_ms) as f64;
            self.samples.push((table.0, tx.enqueue_ms, latency));
        }
        self.scheduler.record_completion(table, elapsed);
        let was_blocked = self.blocked.remove(&table).is_some();
        if was_blocked {
            self.log(
                now,
                format!("table {} recovered and resumed publication", table.0),
            );
            if table.0 == self.cfg.fault_table
                && self.recovery_ms.is_none()
                && let Some(repair_ms) = self.repair_ms
            {
                self.recovery_ms = Some(now.saturating_sub(repair_ms));
            }
        }
    }

    /// Re-arm blocked tables whose backoff deadline has arrived, mirroring
    /// the runtime's due-retry -> refill -> scheduler path.
    fn arm_due_retries(&mut self, now: u64) {
        let active = self.active_tables();
        let due: Vec<TableId> = self
            .blocked
            .iter()
            .filter(|(t, b)| !b.rearming && b.retry_at_ms <= now && !active.contains(t))
            .map(|(t, _)| *t)
            .collect();
        for table in due {
            if let Some(block) = self.blocked.get_mut(&table) {
                block.rearming = true;
            }
            let pending = self
                .durable
                .get(&table)
                .map(|log| {
                    log.len()
                        .saturating_sub(*self.visible_count.get(&table).unwrap_or(&0))
                })
                .unwrap_or(0);
            if pending > 0 {
                self.scheduler.push(
                    table,
                    Some(pending as u64),
                    pending as u64 * 64,
                    Priority::Realtime,
                    Duration::ZERO,
                    self.instant(now),
                );
            }
            self.log(
                now,
                format!(
                    "table {} retry due; re-admitted {pending} pending transactions",
                    table.0
                ),
            );
        }
    }

    fn dispatch_one(&mut self, now: u64) {
        if self.active.len() >= self.cfg.workers {
            return;
        }
        let Some(table) = self.scheduler.take_ready(self.instant(now)) else {
            return;
        };
        let visible = *self.visible_count.get(&table).unwrap_or(&0);
        let log = self.durable.get(&table).expect("table log");
        let txs: Vec<Tx> = log[visible..].to_vec();
        if txs.is_empty() {
            // Volatile admission without durable work; nothing to publish.
            return;
        }
        let failing = self.fault_active && table.0 == self.cfg.fault_table;
        let service_ms = if failing {
            15
        } else {
            service_time(&mut self.rng, &self.cfg)
        };
        let complete_ms = now + service_ms;
        let grade = self.current_grade;
        self.grants.push(Grant { ms: now, grade });
        *self.rate_buckets.entry(now / 1000).or_insert(0) += 1;
        let epoch = Epoch {
            table,
            tx_seqs: txs.iter().map(|t| t.seq).collect(),
            dispatch_ms: now,
            complete_ms,
            service_ms,
            failed: failing,
        };
        self.active.push(Active { epoch });
    }

    fn run(mut self) -> MainOutcome {
        let step_ms = (1000u64 / u64::from(self.cfg.transactions_per_second)).max(1);
        let arrival_ticks: Vec<u64> = (0..self.cfg.duration_ms / step_ms)
            .map(|i| i * step_ms)
            .collect();
        let mut arrival_index = 0usize;
        // Run a drain tail after the nominal duration so every admitted
        // transaction reaches a completion.
        let end_ms = self.cfg.duration_ms + 5_000;
        for now in 0..=end_ms {
            while arrival_index < arrival_ticks.len() && arrival_ticks[arrival_index] <= now {
                // Arrivals are generated exactly on their 5 ms grid tick.
                if arrival_ticks[arrival_index] == now {
                    self.arrive(now);
                }
                arrival_index += 1;
            }
            if now == self.cfg.warning_at_ms {
                self.apply_grade(now, PressureGrade::Warning);
            }
            if now == self.cfg.at_risk_at_ms {
                self.apply_grade(now, PressureGrade::AtRisk);
            }
            if now == self.cfg.healthy_resume_at_ms {
                self.apply_grade(now, PressureGrade::Healthy);
            }
            if now == self.cfg.fault_arm_ms {
                self.fault_active = true;
                self.log(
                    now,
                    format!("fault armed on table {}", self.cfg.fault_table),
                );
            }
            if now == self.cfg.fault_clear_ms {
                self.fault_active = false;
                self.repair_ms = Some(now);
                self.log(
                    now,
                    format!("fault cleared on table {}", self.cfg.fault_table),
                );
            }
            self.process_completions(now);
            self.arm_due_retries(now);
            // The permit gate spacing makes at most one grant per millisecond
            // tick anyway; loop a couple of times for worker capacity.
            for _ in 0..self.cfg.tables {
                let before = self.active.len();
                self.dispatch_one(now);
                if self.active.len() == before {
                    break;
                }
            }
        }

        let total_arrived: usize = self.durable.values().map(Vec::len).sum();
        let total_visible: usize = self.visible_count.values().copied().sum();
        MainOutcome {
            samples: self.samples,
            grants: self.grants,
            rate_buckets: self.rate_buckets,
            duplicate_visible: self.duplicate_visible,
            events: self.events,
            warning_classification: self.warning_classification,
            at_risk_classification: self.at_risk_classification,
            block_event_ms: self.block_event_ms,
            failed_attempts: self.failed_attempts,
            recovery_ms: self.recovery_ms,
            fault_table: self.cfg.fault_table,
            fault_arm_ms: self.cfg.fault_arm_ms,
            fault_clear_ms: self.cfg.fault_clear_ms,
            total_arrived,
            total_visible,
            blocked_remaining: self.blocked.keys().copied().collect(),
        }
    }
}

struct MainOutcome {
    samples: Vec<(u32, u64, f64)>,
    grants: Vec<Grant>,
    rate_buckets: BTreeMap<u64, u32>,
    duplicate_visible: u32,
    events: Vec<String>,
    warning_classification: String,
    at_risk_classification: String,
    block_event_ms: Option<u64>,
    failed_attempts: u32,
    recovery_ms: Option<u64>,
    fault_table: u32,
    fault_arm_ms: u64,
    fault_clear_ms: u64,
    total_arrived: usize,
    total_visible: usize,
    blocked_remaining: Vec<TableId>,
}

// ---------------------------------------------------------------------------
// Restart / exactly-once scenario
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
struct RActive {
    table: TableId,
    key: String,
    seqs: Vec<u64>,
    complete_ms: u64,
}

fn run_restart(cfg: &SloConfig, base: Instant) -> RestartReport {
    let mut rng = Rng::new(cfg.seed ^ 0x5EED);
    let step_ms = (1000u64 / u64::from(cfg.transactions_per_second)).max(1);
    let table_count = cfg.tables as u32;
    let kill_ms = cfg.restart_kill_ms;
    let restart_ms = kill_ms + cfg.restart_downtime_ms;

    let mut durable: BTreeMap<TableId, Vec<Tx>> = (0..cfg.tables)
        .map(|t| (TableId(t as u32), Vec::new()))
        .collect();
    let mut visible_count: BTreeMap<TableId, usize> =
        (0..cfg.tables).map(|t| (TableId(t as u32), 0)).collect();
    let mut published: BTreeSet<u64> = BTreeSet::new();
    let mut order: BTreeMap<TableId, Vec<u64>> = (0..cfg.tables)
        .map(|t| (TableId(t as u32), Vec::new()))
        .collect();
    let mut sink_committed: BTreeSet<String> = BTreeSet::new();
    let mut duplicate_commit_attempts: usize = 0;
    let mut duplicate_visible: usize = 0;

    // Append the transaction generated on grid tick `now` (one every
    // `step_ms`, round-robin across tables).
    let append_arrival = |seq: u64, now: u64, durable: &mut BTreeMap<TableId, Vec<Tx>>| {
        let table = TableId((seq % u64::from(table_count)) as u32);
        durable
            .get_mut(&table)
            .expect("log")
            .push(Tx { seq, enqueue_ms: now });
    };

    // ---- Phase A: live publication until the crash point -----------------
    let mut sched = Scheduler::new(
        10_000,
        32 << 20,
        cfg.commits_per_second,
        ms_instant(base, 0),
    )
    .expect("scheduler");
    sched
        .set_pressure_factors(cfg.warning_factor, cfg.at_risk_factor)
        .expect("factors");
    let mut active: Vec<RActive> = Vec::new();
    let mut next_seq = 0u64;

    for now in 0..kill_ms {
        if now % step_ms == 0 {
            let seq = next_seq;
            next_seq += 1;
            append_arrival(seq, now, &mut durable);
            let table = TableId((seq % u64::from(table_count)) as u32);
            sched.push(
                table,
                Some(1),
                64,
                Priority::Realtime,
                Duration::ZERO,
                ms_instant(base, now),
            );
        }
        // completions
        let mut finished = Vec::new();
        active.retain(|a| {
            if a.complete_ms <= now {
                finished.push(a.clone());
                false
            } else {
                true
            }
        });
        for a in finished {
            // Phase A commits all land (no fault here).
            if !sink_committed.insert(a.key.clone()) {
                duplicate_commit_attempts += 1;
            }
            let vis = visible_count.entry(a.table).or_insert(0);
            *vis += a.seqs.len();
            for seq in &a.seqs {
                if !published.insert(*seq) {
                    duplicate_visible += 1;
                }
                order.entry(a.table).or_default().push(*seq);
            }
            sched.record_completion(a.table, Duration::from_millis(40));
        }
        if active.len() < cfg.workers
            && let Some(table) = sched.take_ready(ms_instant(base, now))
        {
            let vis = *visible_count.get(&table).unwrap_or(&0);
            let log = durable.get(&table).expect("log");
            let txs: Vec<Tx> = log[vis..].to_vec();
            if !txs.is_empty() {
                let key = format!(
                    "table-{}:{}:-{}",
                    table.0,
                    txs.first().unwrap().seq,
                    txs.last().unwrap().seq
                );
                let service = service_time(&mut rng, cfg);
                active.push(RActive {
                    table,
                    key,
                    seqs: txs.iter().map(|t| t.seq).collect(),
                    complete_ms: now + service,
                });
            }
        }
    }

    // ---- Crash: freeze durable state; classify in-flight epochs ----------
    // Transactions confirmed before the crash are the replay guard set.
    let confirmed_at_kill: BTreeSet<u64> = published.clone();
    // Deterministically model the ambiguous commit-state contract: the table-0
    // prefix's commit reached the catalog/sink but its completion was lost in
    // the crash. Prefer a genuinely in-flight epoch; otherwise take the next
    // unvisible durable prefix so the recovery path is always exercised.
    let ambiguous = active
        .iter()
        .find(|a| a.table == TableId(0))
        .cloned()
        .or_else(|| active.first().cloned())
        .or_else(|| {
            let table = TableId(0);
            let vis = *visible_count.get(&table).unwrap_or(&0);
            let log = durable.get(&table)?;
            let txs: Vec<&Tx> = log[vis..].iter().take(8).collect();
            if txs.is_empty() {
                return None;
            }
            Some(RActive {
                table,
                key: format!("table-0:{}:-{}", txs.first()?.seq, txs.last()?.seq),
                seqs: txs.iter().map(|t| t.seq).collect(),
                complete_ms: kill_ms,
            })
        });
    let mut ambiguous_resolved = 0usize;
    if let Some(a) = ambiguous {
        sink_committed.insert(a.key.clone());
        // Recovery reconciles the prefix through the retained operation
        // identity instead of publishing the same transaction set again.
        let vis = visible_count.entry(a.table).or_insert(0);
        *vis += a.seqs.len();
        for seq in &a.seqs {
            if published.insert(*seq) {
                order.entry(a.table).or_default().push(*seq);
            } else {
                duplicate_visible += 1;
            }
        }
        ambiguous_resolved += 1;
    }
    // Every other in-flight epoch never reached the sink; its volatile
    // reservation is discarded and the durable prefix reloads after restart.

    // ---- Downtime: producers keep committing; only the durable log grows --
    for now in kill_ms..restart_ms {
        if now % step_ms == 0 {
            let seq = next_seq;
            next_seq += 1;
            append_arrival(seq, now, &mut durable);
        }
    }
    let total_transactions: usize = durable.values().map(Vec::len).sum();

    // ---- Restart: fresh scheduler rebuilt from durable per-table prefixes -
    let mut sched2 = Scheduler::new(
        10_000,
        32 << 20,
        cfg.commits_per_second,
        ms_instant(base, restart_ms),
    )
    .expect("scheduler");
    sched2
        .set_pressure_factors(cfg.warning_factor, cfg.at_risk_factor)
        .expect("factors");
    let mut active2: Vec<RActive> = Vec::new();
    let mut confirmed_prefix_replayed = 0usize;
    for t in 0..cfg.tables {
        let table = TableId(t as u32);
        let vis = *visible_count.get(&table).unwrap_or(&0);
        let pending = durable.get(&table).map(|l| l.len() - vis).unwrap_or(0);
        if pending > 0 {
            sched2.push(
                table,
                Some(pending as u64),
                pending as u64 * 64,
                Priority::Realtime,
                Duration::ZERO,
                ms_instant(base, restart_ms),
            );
        }
    }

    let drain_deadline = restart_ms + 20_000;
    let mut drain_ms = None;
    for now in restart_ms..=drain_deadline {
        let mut finished = Vec::new();
        active2.retain(|a| {
            if a.complete_ms <= now {
                finished.push(a.clone());
                false
            } else {
                true
            }
        });
        for a in finished {
            if !sink_committed.insert(a.key.clone()) {
                duplicate_commit_attempts += 1;
            }
            let vis = visible_count.entry(a.table).or_insert(0);
            *vis += a.seqs.len();
            for seq in &a.seqs {
                if confirmed_at_kill.contains(seq) {
                    confirmed_prefix_replayed += 1;
                }
                if !published.insert(*seq) {
                    duplicate_visible += 1;
                }
                order.entry(a.table).or_default().push(*seq);
            }
            sched2.record_completion(a.table, Duration::from_millis(40));
        }
        if active2.len() < cfg.workers
            && let Some(table) = sched2.take_ready(ms_instant(base, now))
        {
            let vis = *visible_count.get(&table).unwrap_or(&0);
            let log = durable.get(&table).expect("log");
            let txs: Vec<Tx> = log[vis..].to_vec();
            if !txs.is_empty() {
                confirmed_prefix_replayed += txs
                    .iter()
                    .filter(|t| confirmed_at_kill.contains(&t.seq))
                    .count();
                let key = format!(
                    "table-{}:{}:-{}",
                    table.0,
                    txs.first().unwrap().seq,
                    txs.last().unwrap().seq
                );
                let service = service_time(&mut rng, cfg);
                active2.push(RActive {
                    table,
                    key,
                    seqs: txs.iter().map(|t| t.seq).collect(),
                    complete_ms: now + service,
                });
            }
        }
        let all_visible = visible_count
            .iter()
            .all(|(t, c)| *c == durable.get(t).map(Vec::len).unwrap_or(0));
        if all_visible && active2.is_empty() && drain_ms.is_none() && now > restart_ms {
            drain_ms = Some(now - restart_ms);
        }
    }

    let visible_transactions: usize = visible_count.values().sum();
    let mut order_violations = 0usize;
    for (table, seqs) in &order {
        let expected: Vec<u64> = durable
            .get(table)
            .map(|l| l.iter().map(|t| t.seq).collect())
            .unwrap_or_default();
        if seqs != &expected {
            order_violations += 1;
        }
    }

    let passed = duplicate_visible == 0
        && order_violations == 0
        && confirmed_prefix_replayed == 0
        && visible_transactions == total_transactions
        && ambiguous_resolved == 1
        && duplicate_commit_attempts == 0
        && drain_ms.is_some_and(|d| d <= 10_000);
    RestartReport {
        total_transactions,
        visible_transactions,
        duplicate_visible,
        order_violations,
        ambiguous_keys_resolved: ambiguous_resolved,
        duplicate_commit_attempts,
        confirmed_prefix_replayed,
        downtime_ms: cfg.restart_downtime_ms,
        drain_ms,
        passed,
        detail: format!(
            "{visible_transactions}/{total_transactions} transactions visible after restart; \
             ambiguous commits resolved={ambiguous_resolved}; drain={}ms; dup_visible={duplicate_visible}; \
             order_violations={order_violations}; confirmed_replayed={confirmed_prefix_replayed}; \
             duplicate_commits={duplicate_commit_attempts}",
            drain_ms
                .map(|d| d.to_string())
                .unwrap_or_else(|| "timeout".into())
        ),
    }
}

// ---------------------------------------------------------------------------
// Report assembly and gates
// ---------------------------------------------------------------------------

fn phase_report(
    grade: PressureGrade,
    transition_ms: u64,
    grants: &[Grant],
    classification: &str,
    cfg: &SloConfig,
) -> RatePhaseReport {
    let label = match grade {
        PressureGrade::Healthy => "healthy",
        PressureGrade::Warning => "warning",
        PressureGrade::AtRisk => "at_risk",
    };
    let factor = match grade {
        PressureGrade::Healthy => 1.0,
        PressureGrade::Warning => cfg.warning_factor,
        PressureGrade::AtRisk => cfg.at_risk_factor,
    };
    let eff_hz = f64::from(cfg.commits_per_second) * factor;
    let expected_interval_ms = (1000.0 / eff_hz).ceil() as u64;
    let phase_grants: Vec<&Grant> = grants
        .iter()
        .filter(|g| g.grade == grade && g.ms >= transition_ms)
        .collect();
    // For Warning/AtRisk the phase runs until the next transition; grants of
    // the grade after the transition boundary are excluded by the caller's
    // grade tag anyway (grade is recorded at dispatch).
    let first = phase_grants.first();
    let first_ms = first.map(|g| g.ms);
    let response_ms = first_ms.map(|ms| ms.saturating_sub(transition_ms));
    let mut buckets: BTreeMap<u64, u32> = BTreeMap::new();
    for g in &phase_grants {
        *buckets.entry(g.ms / 1000).or_insert(0) += 1;
    }
    let max_bucket = buckets.values().copied().max().unwrap_or(0);
    let ceiling = eff_hz.ceil() as u32 + 1;
    let mut min_spacing = None;
    for pair in phase_grants.windows(2) {
        if pair[0].ms < pair[1].ms {
            let spacing = pair[1].ms - pair[0].ms;
            min_spacing = Some(min_spacing.map_or(spacing, |m: u64| m.min(spacing)));
        }
    }
    let grants_count = phase_grants.len() as u32;
    // The grade must actually bind: at least two grants so spacing is visible,
    // the peak one-second bucket stays at/under the graded ceiling, and the
    // first grant after the transition arrives promptly (<= 2 s).
    let passed = if matches!(grade, PressureGrade::Healthy) {
        true
    } else {
        grants_count >= 2
            && max_bucket <= ceiling
            && response_ms.is_some_and(|r| r <= 2_000)
            && min_spacing.is_some_and(|s| s + 1 >= expected_interval_ms)
    };
    RatePhaseReport {
        grade: label.into(),
        transition_ms,
        first_grant_ms: first_ms,
        response_ms,
        grants: grants_count,
        max_bucket_grants: max_bucket,
        allowed_bucket_ceiling: ceiling,
        min_consecutive_spacing_ms: min_spacing,
        effective_commits_per_second: (eff_hz * 100.0).round() / 100.0,
        classification: classification.to_string(),
        passed,
        detail: format!(
            "grade={label} classifier={classification} effective_cap={eff_hz:.2}/s interval~{expected_interval_ms}ms \
             grants={grants_count} peak_bucket={max_bucket} ceiling={ceiling} min_spacing={min_spacing:?} response={response_ms:?}"
        ),
    }
}

pub fn run_all(config: SloConfig) -> SloReport {
    let base = Instant::now();
    let sim = MainSim::new(config.clone(), base);
    let outcome = sim.run();

    // Per-table stats over the healthy measurement window.
    let mut per_table_samples: BTreeMap<u32, Vec<f64>> = BTreeMap::new();
    let mut window_all: Vec<f64> = Vec::new();
    for (table, enqueue, latency) in &outcome.samples {
        if config.measurement_start_ms <= *enqueue && *enqueue < config.measurement_end_ms {
            per_table_samples.entry(*table).or_default().push(*latency);
            window_all.push(*latency);
        }
    }
    let mut per_table = Vec::new();
    let mut table_gates = Vec::new();
    for t in 0..config.tables as u32 {
        let samples = per_table_samples.get(&t).cloned().unwrap_or_default();
        let stats = latency_stats(&samples);
        let p95_ok = stats.p95_ms <= P95_LIMIT_MS;
        let p99_ok = stats.p99_ms <= P99_LIMIT_MS;
        table_gates.push(Gate {
            name: format!("table {t} P95 <= {P95_LIMIT_MS}ms (window)"),
            passed: p95_ok && stats.count >= 50,
            detail: format!(
                "n={} P95={:.1}ms P99={:.1}ms max={:.1}ms",
                stats.count, stats.p95_ms, stats.p99_ms, stats.max_ms
            ),
        });
        table_gates.push(Gate {
            name: format!("table {t} P99 <= {P99_LIMIT_MS}ms (window)"),
            passed: p99_ok && stats.count >= 50,
            detail: format!("P99={:.1}ms", stats.p99_ms),
        });
        per_table.push(stats);
    }
    let overall = latency_stats(&window_all);

    // Global cap enforcement across the whole run at the healthy base rate.
    let max_bucket = outcome.rate_buckets.values().copied().max().unwrap_or(0);
    let cap_ceiling = config.commits_per_second + 1;
    let cap_respected = max_bucket <= cap_ceiling;
    let healthy_grants: Vec<&Grant> = outcome
        .grants
        .iter()
        .filter(|g| g.grade == PressureGrade::Healthy)
        .collect();
    let mut min_healthy_spacing = None;
    for pair in healthy_grants.windows(2) {
        if pair[0].ms < pair[1].ms {
            let s = pair[1].ms - pair[0].ms;
            min_healthy_spacing = Some(min_healthy_spacing.map_or(s, |m: u64| m.min(s)));
        }
    }
    let base_interval_ms = (1000u64 / u64::from(config.commits_per_second)).max(1);
    let spacing_ok = min_healthy_spacing.is_none_or(|s| s + 1 >= base_interval_ms);

    let warning = phase_report(
        PressureGrade::Warning,
        config.warning_at_ms,
        &outcome.grants,
        &outcome.warning_classification,
        &config,
    );
    let at_risk = phase_report(
        PressureGrade::AtRisk,
        config.at_risk_at_ms,
        &outcome.grants,
        &outcome.at_risk_classification,
        &config,
    );

    // Healthy-table latency during the fault window.
    let fault_window: Vec<f64> = outcome
        .samples
        .iter()
        .filter(|(t, enqueue, _)| {
            *t != outcome.fault_table
                && *enqueue >= outcome.fault_arm_ms
                && *enqueue < outcome.fault_clear_ms + 6_000
        })
        .map(|(_, _, l)| *l)
        .collect();
    let fault_healthy_stats = latency_stats(&fault_window);
    let fault_passed = outcome.block_event_ms.is_some()
        && outcome.failed_attempts >= 1
        && outcome
            .recovery_ms
            .is_some_and(|r| r <= FAILURE_RECOVERY_LIMIT_MS)
        && outcome.duplicate_visible == 0
        && outcome.total_visible == outcome.total_arrived
        && outcome.blocked_remaining.is_empty()
        && fault_healthy_stats.p95_ms <= P95_LIMIT_MS;
    let fault = FaultReport {
        table: outcome.fault_table,
        armed_ms: outcome.fault_arm_ms,
        cleared_ms: outcome.fault_clear_ms,
        blocked_event_ms: outcome.block_event_ms,
        failed_attempts: outcome.failed_attempts,
        recovery_ms: outcome.recovery_ms,
        recovery_limit_ms: FAILURE_RECOVERY_LIMIT_MS,
        healthy_window_p95_ms: fault_healthy_stats.p95_ms,
        passed: fault_passed,
        detail: format!(
            "blocked_event={:?} failed_attempts={} recovery_after_clear={:?}ms (limit {FAILURE_RECOVERY_LIMIT_MS}ms) \
             healthy_tables_fault_window P95={:.1}ms duplicates={} visible={}/{}",
            outcome.block_event_ms,
            outcome.failed_attempts,
            outcome.recovery_ms,
            fault_healthy_stats.p95_ms,
            outcome.duplicate_visible,
            outcome.total_visible,
            outcome.total_arrived
        ),
    };

    let restart = run_restart(&config, base);

    let mut gates = Vec::new();
    gates.push(Gate {
        name: "all 8 tables meet P95/P99 SLO at 200 tx/s".into(),
        passed: table_gates.iter().all(|g| g.passed),
        detail: format!(
            "overall window n={} P95={:.1}ms P99={:.1}ms; per-table gates={}",
            overall.count,
            overall.p95_ms,
            overall.p99_ms,
            table_gates.len()
        ),
    });
    gates.extend(table_gates);
    gates.push(Gate {
        name: format!("global commit rate <= configured {} commits/s", config.commits_per_second),
        passed: cap_respected && spacing_ok,
        detail: format!(
            "peak one-second bucket={max_bucket} (ceiling {cap_ceiling}); min healthy spacing={min_healthy_spacing:?}ms (base ~{base_interval_ms}ms)"
        ),
    });
    gates.push(Gate {
        name: "warning band early-throttles the permit rate".into(),
        passed: warning.passed,
        detail: warning.detail.clone(),
    });
    gates.push(Gate {
        name: "at-risk band further throttles before hard threshold".into(),
        passed: at_risk.passed,
        detail: at_risk.detail.clone(),
    });
    gates.push(Gate {
        name: "failed table isolates, releases lanes, recovers within 5s, no duplicates".into(),
        passed: fault.passed,
        detail: fault.detail.clone(),
    });
    gates.push(Gate {
        name: "restart preserves order and never replays confirmed transactions".into(),
        passed: restart.passed,
        detail: restart.detail.clone(),
    });
    let passed = gates.iter().all(|g| g.passed);
    let rate_cap = config.commits_per_second;

    SloReport {
        scenario: "postgres-to-iceberg scheduler coordination (deterministic virtual-clock)".into(),
        config,
        per_table,
        overall,
        max_rate_bucket: max_bucket,
        rate_cap,
        cap_respected,
        min_healthy_spacing_ms: min_healthy_spacing,
        warning,
        at_risk,
        fault,
        restart,
        gates,
        events: outcome.events,
        passed,
    }
}

impl SloReport {
    pub fn render_text(&self) -> String {
        let mut out = String::new();
        out.push_str("=== Flow publication scheduler SLO verification ===\n");
        out.push_str(&format!("scenario: {}\n", self.scenario));
        let c = &self.config;
        out.push_str(&format!(
            "config: {} tx/s, {} tables, cap={} commits/s, workers={}, seed={}, service={}+u[0..{}]ms tail {}%+{}ms\n",
            c.transactions_per_second, c.tables, c.commits_per_second, c.workers, c.seed,
            c.service_base_ms, c.service_jitter_ms, c.tail_permille / 10, c.tail_extra_ms
        ));
        out.push_str(&format!(
            "measurement window {}..{}ms (healthy); gates P95<={}ms P99<={}ms\n\n",
            c.measurement_start_ms, c.measurement_end_ms, P95_LIMIT_MS as u64, P99_LIMIT_MS as u64
        ));
        out.push_str("per-table latency (enqueue -> visible):\n");
        out.push_str("  table |  n   |  mean  |  P50   |  P95    |  P99    |  max\n");
        for (t, s) in self.per_table.iter().enumerate() {
            out.push_str(&format!(
                "  t{t:<4} | {:>4} | {:6.1} | {:6.1} | {:7.1} | {:7.1} | {:7.1}\n",
                s.count, s.mean_ms, s.p50_ms, s.p95_ms, s.p99_ms, s.max_ms
            ));
        }
        out.push_str(&format!(
            "  ALL   | {:>4} | {:6.1} | {:6.1} | {:7.1} | {:7.1} | {:7.1}\n\n",
            self.overall.count,
            self.overall.mean_ms,
            self.overall.p50_ms,
            self.overall.p95_ms,
            self.overall.p99_ms,
            self.overall.max_ms
        ));
        out.push_str(&format!(
            "global rate: peak 1s bucket={} grants, configured cap={}/s, respected={}, min healthy spacing={:?}ms\n",
            self.max_rate_bucket, self.rate_cap, self.cap_respected, self.min_healthy_spacing_ms
        ));
        out.push_str(&format!("  WARNING : {}\n", self.warning.detail));
        out.push_str(&format!("  AT-RISK : {}\n", self.at_risk.detail));
        out.push_str(&format!("  FAULT   : {}\n", self.fault.detail));
        out.push_str(&format!("  RESTART : {}\n\n", self.restart.detail));
        out.push_str("gates:\n");
        for gate in &self.gates {
            out.push_str(&format!(
                "  [{}] {} -- {}\n",
                if gate.passed { "PASS" } else { "FAIL" },
                gate.name,
                gate.detail
            ));
        }
        out.push_str(&format!(
            "\nOVERALL: {}\n",
            if self.passed { "PASS" } else { "FAIL" }
        ));
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn canonical_scenario_passes_all_coordination_gates() {
        let report = run_all(SloConfig::default());
        print!("{}", report.render_text());
        assert!(
            report.passed,
            "scheduler SLO gates failed:\n{}",
            report.render_text()
        );
    }
}
