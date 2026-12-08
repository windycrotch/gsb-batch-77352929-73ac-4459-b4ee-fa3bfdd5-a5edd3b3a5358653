//! Print the deterministic scheduler SLO verification report as JSON.
//!
//! ```sh
//! cargo run --locked -p flow-coordinator --example scheduler_slo_report
//! ```
//!
//! Exits non-zero when any coordination gate fails, so it can be used in
//! scripts and CI. The human-readable report is printed to stderr while the
//! JSON report goes to stdout (use `--text` for the text report on stdout).

use flow_coordinator::slo_verification::{SloConfig, run_all};

fn main() {
    let config = SloConfig::default();
    let report = run_all(config);
    let text = report.render_text();
    if std::env::args().any(|arg| arg == "--text") {
        println!("{text}");
    } else {
        println!(
            "{}",
            serde_json::to_string_pretty(&report).expect("serialize report")
        );
        eprint!("{text}");
    }
    if !report.passed {
        std::process::exit(1);
    }
}
