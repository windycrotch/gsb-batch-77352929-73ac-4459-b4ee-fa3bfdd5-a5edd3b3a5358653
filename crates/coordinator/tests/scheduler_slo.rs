//! Repeatable SLO and coordination verification for the publication scheduler.
//!
//! Runs the deterministic virtual-clock scenario in
//! [`flow_coordinator::slo_verification`] against the production [`Scheduler`]
//! and asserts every operational gate from the task:
//!
//! - 200 transactions/s round-robin across 8 tables: per-table P95 <= 900 ms
//!   and P99 <= 2 s from pending entry to visible publication;
//! - global commit grants never exceed the configured `commits_per_second`;
//! - warning and at-risk WAL-pressure grades lengthen the permit interval
//!   early (before the hard threshold) and reduce the observed rate;
//! - one table's commit failure enters an observable blocked state, stops
//!   consuming scheduling lanes, leaves the other tables advancing, and the
//!   table recovers within 5 s of fault clearance with no duplicate publish;
//! - a process restart replays the durable prefix in order and never replays
//!   confirmed transactions; an ambiguous commit is resolved once.
//!
//! Run with:
//!
//! ```sh
//! cargo test --locked -p flow-coordinator --test scheduler_slo -- --nocapture
//! ```
//!
//! The standalone report (JSON + exit code) is available via:
//!
//! ```sh
//! cargo run --locked -p flow-coordinator --example scheduler_slo_report
//! ```
//!
//! The real PostgreSQL + Iceberg end-to-end counterpart is
//! `tests/local/scheduler_slo.py` (see `tests/local/SCHEDULER_SLO.md`).

use flow_coordinator::slo_verification::{SloConfig, run_all};

#[test]
fn scheduler_meets_bounded_latency_rate_cap_pressure_and_recovery_gates() {
    let report = run_all(SloConfig::default());
    println!("{}", report.render_text());
    for gate in &report.gates {
        println!(
            "gate [{}] {} :: {}",
            if gate.passed { "PASS" } else { "FAIL" },
            gate.name,
            gate.detail
        );
    }
    assert!(
        report.passed,
        "scheduler coordination gates failed; see the report above"
    );
}

#[test]
fn tighter_rate_cap_still_meets_latency_and_pressure_shape() {
    // A tighter configured cap makes the global permit spacing the dominant
    // queueing term; the SLO must still hold because batches flush on their
    // deadline and eight lanes run concurrently.
    let config = SloConfig {
        commits_per_second: 40,
        ..SloConfig::default()
    };
    let report = run_all(config);
    println!("{}", report.render_text());
    let latency_ok = report.per_table.iter().all(|t| {
        t.count >= 50
            && t.p95_ms <= flow_coordinator::slo_verification::P95_LIMIT_MS
            && t.p99_ms <= flow_coordinator::slo_verification::P99_LIMIT_MS
    });
    assert!(
        latency_ok,
        "tight-cap run violated a per-table latency gate"
    );
    assert!(
        report.cap_respected,
        "global rate exceeded the configured cap"
    );
    assert!(
        report.warning.passed && report.at_risk.passed,
        "pressure shaping failed"
    );
    assert!(
        report.fault.passed && report.restart.passed,
        "failure/restart closure failed"
    );
}
