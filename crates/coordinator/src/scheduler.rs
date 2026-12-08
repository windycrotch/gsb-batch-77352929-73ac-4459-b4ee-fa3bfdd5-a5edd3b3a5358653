//! Event-driven deadlines and explicit limits on catalog pressure and reader debt.
use flow_model::TableId;
use serde::Deserialize;
use std::{
    collections::{BTreeMap, VecDeque},
    time::{Duration, Instant},
};

#[derive(Debug, Default, Clone, Copy, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(rename_all = "lowercase")]
pub enum Priority {
    #[default]
    Realtime,
    Balanced,
    Efficient,
}
impl Priority {
    fn budget(self) -> Duration {
        match self {
            Self::Realtime => Duration::from_millis(900),
            Self::Balanced => Duration::from_secs(3),
            Self::Efficient => Duration::from_secs(15),
        }
    }
}

/// Default fraction of the configured commit cap allowed while the source is
/// in the warning band. Throttling starts at the warning grade, while WAL
/// headroom remains, rather than at the hard retention threshold.
pub const DEFAULT_WARNING_RATE_FACTOR: f64 = 0.5;
/// Default fraction allowed at the at-risk grade, near the hard limit.
pub const DEFAULT_AT_RISK_RATE_FACTOR: f64 = 0.25;

/// Graded source-pressure governor for the global commit permit.
///
/// The configured `commits_per_second` remains the hard ceiling in every
/// grade: a grade only *lengthens* the spacing between permitted commits,
/// never shortens it. Recovery to [`PressureGrade::Healthy`] restores the
/// configured spacing immediately, so the cap is always respected and the
/// scheduler never oscillates through an over-rate burst.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub enum PressureGrade {
    #[default]
    Healthy,
    /// WAL retention or local journal usage entered its warning band.
    Warning,
    /// Retention/usage is at the hard threshold or the source reports a lost
    /// slot; a live scheduler still drains with the smallest permit rate.
    AtRisk,
}

impl PressureGrade {
    pub fn from_health(health: SourceHealth) -> Self {
        match health {
            SourceHealth::Healthy => Self::Healthy,
            SourceHealth::Warning => Self::Warning,
            // A lost slot is connection-wide in the daemon and exits recovery;
            // mapping it to AtRisk keeps a still-running scheduler conservative.
            SourceHealth::AtRisk | SourceHealth::SlotLost => Self::AtRisk,
        }
    }

    fn rate_factor(self, warning_factor: f64, at_risk_factor: f64) -> f64 {
        match self {
            Self::Healthy => 1.0,
            Self::Warning => warning_factor.clamp(0.001, 1.0),
            Self::AtRisk => at_risk_factor.clamp(0.001, 1.0),
        }
    }
}

#[derive(Debug, Clone)]
struct Pending {
    first: Instant,
    ready_at: Instant,
    rows: u64,
    bytes: u64,
    priority: Priority,
    stalled: bool,
}
/// Only complete transactions enter this scheduler. A deadline cannot split one.
pub struct Scheduler {
    pending: BTreeMap<TableId, Pending>,
    max_rows: u64,
    max_bytes: u64,
    commits_per_second: u32,
    /// Spacing at the configured cap (healthy grade). Every pressure grade
    /// derives a longer interval from this base.
    base_commit_interval: Duration,
    /// Clock anchor passed to [`Scheduler::new`]; the first permit is due then.
    epoch: Instant,
    /// Time of the last granted commit permit. The next gate is derived from
    /// it plus the interval of the *current* pressure grade, so a grade change
    /// takes effect on the very next permit decision.
    last_grant: Option<Instant>,
    grade: PressureGrade,
    warning_factor: f64,
    at_risk_factor: f64,
    service_times: BTreeMap<TableId, VecDeque<Duration>>,
}
impl Scheduler {
    pub fn new(
        max_rows: u64,
        max_bytes: u64,
        commits_per_second: u32,
        now: Instant,
    ) -> anyhow::Result<Self> {
        anyhow::ensure!(
            max_rows > 0 && max_bytes > 0 && commits_per_second > 0,
            "scheduler limits must be positive"
        );
        Ok(Self {
            pending: BTreeMap::new(),
            max_rows,
            max_bytes,
            commits_per_second,
            base_commit_interval: Duration::from_secs_f64(1.0 / f64::from(commits_per_second)),
            epoch: now,
            last_grant: None,
            grade: PressureGrade::Healthy,
            warning_factor: DEFAULT_WARNING_RATE_FACTOR,
            at_risk_factor: DEFAULT_AT_RISK_RATE_FACTOR,
            service_times: BTreeMap::new(),
        })
    }

    /// Override the pressure-grade rate fractions (for example from config).
    /// Each must lie in `(0, 1]`; the healthy grade always uses factor `1`.
    pub fn set_pressure_factors(
        &mut self,
        warning_factor: f64,
        at_risk_factor: f64,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            (0.0..=1.0).contains(&warning_factor) && warning_factor > 0.0,
            "warning pressure rate factor must be in (0, 1]"
        );
        anyhow::ensure!(
            (0.0..=1.0).contains(&at_risk_factor) && at_risk_factor > 0.0,
            "at-risk pressure rate factor must be in (0, 1]"
        );
        self.warning_factor = warning_factor;
        self.at_risk_factor = at_risk_factor;
        Ok(())
    }

    /// Apply the current source-pressure grade. Called from the runtime's
    /// five-second WAL health observation; it never blocks or removes work.
    pub fn set_pressure_grade(&mut self, grade: PressureGrade) {
        self.grade = grade;
    }

    /// Map a [`SourceHealth`] observation onto the governor grade.
    pub fn observe_source_health(&mut self, health: SourceHealth) {
        self.grade = PressureGrade::from_health(health);
    }

    pub fn pressure_grade(&self) -> PressureGrade {
        self.grade
    }

    /// The configured hard cap in commits per second.
    pub fn configured_commits_per_second(&self) -> u32 {
        self.commits_per_second
    }

    /// The rate currently allowed after pressure grading. Never exceeds the
    /// configured cap because every grade factor is at most one.
    pub fn effective_commits_per_second(&self) -> f64 {
        f64::from(self.commits_per_second)
            * self
                .grade
                .rate_factor(self.warning_factor, self.at_risk_factor)
    }

    /// Minimum spacing between two granted commits under the current grade.
    pub fn commit_interval(&self) -> Duration {
        let factor = self
            .grade
            .rate_factor(self.warning_factor, self.at_risk_factor);
        self.base_commit_interval
            .mul_f64(1.0 / factor.max(f64::MIN_POSITIVE))
    }

    /// Earliest instant at which the next global commit permit may be granted.
    fn permit_gate(&self) -> Instant {
        match self.last_grant {
            Some(last) => last + self.commit_interval(),
            None => self.epoch,
        }
    }

    pub fn push(
        &mut self,
        table: TableId,
        rows: Option<u64>,
        bytes: u64,
        priority: Priority,
        source_age: Duration,
        now: Instant,
    ) {
        // None is legacy work with unknown size: publish it promptly rather
        // than inventing a row count. Zero-row transactions still need a deadline.
        let mut samples = self
            .service_times
            .get(&table)
            .into_iter()
            .flatten()
            .copied()
            .collect::<Vec<_>>();
        samples.sort_unstable();
        let estimate = if samples.is_empty() {
            Duration::from_millis(300)
        } else {
            samples[(samples.len() * 95).div_ceil(100).saturating_sub(1)]
        };
        let delay = priority
            .budget()
            .saturating_sub(estimate)
            .saturating_sub(source_age)
            .min(match priority {
                Priority::Realtime => Duration::from_millis(400),
                _ => priority.budget(),
            });
        let pending = self.pending.entry(table).or_insert(Pending {
            first: now,
            ready_at: now + delay,
            rows: 0,
            bytes: 0,
            priority,
            stalled: false,
        });
        pending.rows = pending.rows.saturating_add(rows.unwrap_or(0));
        pending.bytes = pending.bytes.saturating_add(bytes);
        pending.ready_at = pending.ready_at.min(pending.first + delay);
        if rows.is_none() || pending.rows >= self.max_rows || pending.bytes >= self.max_bytes {
            pending.ready_at = pending.ready_at.min(now);
        }
    }
    /// Include artifact preparation and local maintenance in the estimate: both
    /// occupy this table's publication lane and consume its latency budget.
    pub fn record_completion(&mut self, table: TableId, elapsed: Duration) {
        let samples = self.service_times.entry(table).or_default();
        if samples.len() == 32 {
            samples.pop_front();
        }
        samples.push_back(elapsed);
    }
    pub fn stall(&mut self, table: TableId, stalled: bool) {
        if let Some(p) = self.pending.get_mut(&table) {
            p.stalled = stalled;
        }
    }
    /// Evict only volatile admission; the source ledger retains table work.
    pub fn remove(&mut self, table: TableId) {
        self.pending.remove(&table);
    }
    pub fn next_deadline(&self) -> Option<Instant> {
        let permit_gate = self.permit_gate();
        self.pending
            .values()
            .filter(|p| !p.stalled)
            .map(|p| p.ready_at.max(permit_gate))
            .min()
    }
    pub fn take_ready(&mut self, now: Instant) -> Option<TableId> {
        if now < self.permit_gate() {
            return None;
        }
        let id = self
            .pending
            .iter()
            .filter(|(_, p)| !p.stalled && p.ready_at <= now)
            .min_by_key(|(_, p)| (p.ready_at, p.priority))
            .map(|(id, _)| *id)?;
        self.pending.remove(&id);
        // Record the grant time only; the next gate derives its interval from
        // the grade active at the next decision, so pressure changes apply
        // immediately without retroactively moving the current permit.
        self.last_grant = Some(now);
        Some(id)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SourceHealth {
    Healthy,
    Warning,
    AtRisk,
    SlotLost,
}
#[derive(Debug, Clone, Copy)]
pub struct WalPressure {
    pub retained_bytes: u64,
    pub journal_bytes: u64,
    pub safe_wal_bytes: Option<u64>,
    pub slot_lost: bool,
}
impl WalPressure {
    pub fn health(&self, wal_soft: u64, wal_hard: u64, journal_quota: u64) -> SourceHealth {
        // PostgreSQL's actual retention budget can be smaller than our configured
        // thresholds. React with headroom remaining, not only after it reaches zero.
        let headroom = self.safe_wal_bytes.map(|safe| {
            let budget = u128::from(self.retained_bytes) + u128::from(safe);
            (u128::from(safe), budget)
        });
        if self.slot_lost {
            SourceHealth::SlotLost
        } else if self.retained_bytes >= wal_hard
            || self.journal_bytes >= journal_quota
            || self.safe_wal_bytes == Some(0)
            || headroom.is_some_and(|(safe, budget)| safe * 10 <= budget)
        {
            SourceHealth::AtRisk
        } else if self.retained_bytes >= wal_soft
            || self.journal_bytes >= journal_quota.saturating_mul(4) / 5
            || headroom.is_some_and(|(safe, budget)| safe * 4 <= budget)
        {
            SourceHealth::Warning
        } else {
            SourceHealth::Healthy
        }
    }
}
