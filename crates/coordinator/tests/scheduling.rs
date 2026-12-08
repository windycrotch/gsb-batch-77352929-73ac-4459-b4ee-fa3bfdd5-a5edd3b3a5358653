use flow_coordinator::{PressureGrade, Priority, Scheduler, SourceHealth, WalPressure};
use flow_model::TableId;
use std::time::{Duration, Instant};

#[test]
fn overdue_tables_progress_under_continuous_realtime_arrivals() {
    let start = Instant::now();
    let mut scheduler = Scheduler::new(1, 1024, 10, start).unwrap();
    let efficient = TableId(1);
    let realtime = TableId(2);
    scheduler.push(
        efficient,
        Some(0),
        0,
        Priority::Efficient,
        Duration::ZERO,
        start,
    );
    for tick in 0..150 {
        let now = start + Duration::from_millis(tick * 100);
        scheduler.push(
            realtime,
            Some(1),
            1,
            Priority::Realtime,
            Duration::ZERO,
            now,
        );
        if scheduler.take_ready(now) == Some(efficient) {
            assert!(tick >= 147, "respect the table's initial batching deadline");
            return;
        }
    }
    panic!("realtime arrivals starved an overdue table");
}

#[test]
fn measured_service_time_backlog_age_and_global_permits_control_publication() {
    let start = Instant::now();
    let realtime = TableId(1);
    let balanced = TableId(2);
    let mut scheduler = Scheduler::new(100, 16 << 20, 10, start).unwrap();
    scheduler.push(
        realtime,
        Some(1),
        128,
        Priority::Realtime,
        Duration::ZERO,
        start,
    );
    assert_eq!(
        scheduler.next_deadline(),
        Some(start + Duration::from_millis(400))
    );
    assert_eq!(
        scheduler.take_ready(start + Duration::from_millis(399)),
        None
    );
    let now = start + Duration::from_millis(400);
    assert_eq!(scheduler.take_ready(now), Some(realtime));

    // An observed slow table loses its batching delay. It does not bypass the
    // source's catalog request budget or force unrelated tables to flush early.
    scheduler.record_completion(realtime, Duration::from_millis(800));
    scheduler.push(
        realtime,
        Some(1),
        128,
        Priority::Realtime,
        Duration::from_millis(150),
        now,
    );
    scheduler.push(
        balanced,
        Some(1),
        128,
        Priority::Balanced,
        Duration::ZERO,
        now,
    );
    assert_eq!(
        scheduler.next_deadline(),
        Some(now + Duration::from_millis(100))
    );
    assert_eq!(scheduler.take_ready(now), None);
    assert_eq!(
        scheduler.take_ready(now + Duration::from_millis(100)),
        Some(realtime)
    );
    assert_eq!(
        scheduler.next_deadline(),
        Some(now + Duration::from_millis(2700))
    );

    // Size can force a balanced table ready, while a busy publication lane
    // remains fenced until its current operation completes.
    scheduler.push(
        balanced,
        Some(1),
        16 << 20,
        Priority::Balanced,
        Duration::ZERO,
        now,
    );
    scheduler.stall(balanced, true);
    assert_eq!(scheduler.next_deadline(), None);
    scheduler.stall(balanced, false);
    assert_eq!(
        scheduler.take_ready(now + Duration::from_millis(200)),
        Some(balanced)
    );
    assert_eq!(scheduler.next_deadline(), None);
}

#[test]
fn mutation_threshold_legacy_work_and_zero_rows_preserve_deadlines() {
    let now = Instant::now();
    let mut scheduler = Scheduler::new(100, 32 << 20, 1000, now).unwrap();
    let (counted, legacy, empty) = (TableId(1), TableId(2), TableId(3));
    scheduler.push(empty, Some(0), 0, Priority::Realtime, Duration::ZERO, now);
    scheduler.push(
        counted,
        Some(99),
        1024,
        Priority::Realtime,
        Duration::ZERO,
        now,
    );
    assert_eq!(scheduler.take_ready(now), None);
    scheduler.push(counted, Some(1), 8, Priority::Realtime, Duration::ZERO, now);
    assert_eq!(scheduler.take_ready(now), Some(counted));
    scheduler.push(legacy, None, 8, Priority::Realtime, Duration::ZERO, now);
    assert_eq!(
        scheduler.take_ready(now),
        None,
        "legacy work still respects catalog permits"
    );
    assert_eq!(
        scheduler.take_ready(now + Duration::from_millis(1)),
        Some(legacy)
    );
    assert_eq!(
        scheduler.next_deadline(),
        Some(now + Duration::from_millis(400))
    );
    assert_eq!(
        scheduler.take_ready(now + Duration::from_millis(400)),
        Some(empty)
    );
}

#[test]
fn continued_arrivals_preserve_overdue_order() {
    let start = Instant::now();
    let mut scheduler = Scheduler::new(1, 1024, 10, start).unwrap();
    for (table, tick) in [(1, 0), (2, 1), (1, 2)] {
        scheduler.push(
            TableId(table),
            Some(1),
            1,
            Priority::Realtime,
            Duration::ZERO,
            start + Duration::from_millis(tick),
        );
    }
    assert_eq!(scheduler.next_deadline(), Some(start));
    assert_eq!(
        scheduler.take_ready(start + Duration::from_millis(3)),
        Some(TableId(1))
    );
}

#[test]
fn wal_health_uses_source_headroom_before_larger_configured_limits() {
    // The source permits 1,000 bytes; local soft/hard settings are much larger.
    for (retained, safe, expected) in [
        (0, 1_000, SourceHealth::Healthy),
        (749, 251, SourceHealth::Healthy),
        (750, 250, SourceHealth::Warning),
        (899, 101, SourceHealth::Warning),
        (900, 100, SourceHealth::AtRisk),
        (1_000, 0, SourceHealth::AtRisk),
    ] {
        let pressure = WalPressure {
            retained_bytes: retained,
            journal_bytes: 0,
            safe_wal_bytes: Some(safe),
            slot_lost: false,
        };
        assert_eq!(pressure.health(16_000, 32_000, 8_000), expected);
    }
}

#[test]
fn wal_health_preserves_fixed_limits_and_handles_unlimited_and_large_budgets() {
    let mut pressure = WalPressure {
        retained_bytes: 750,
        journal_bytes: 0,
        safe_wal_bytes: None,
        slot_lost: false,
    };
    assert_eq!(pressure.health(1_000, 2_000, 8_000), SourceHealth::Healthy);
    assert_eq!(pressure.health(500, 2_000, 8_000), SourceHealth::Warning);
    assert_eq!(pressure.health(500, 700, 8_000), SourceHealth::AtRisk);
    pressure.retained_bytes = u64::MAX - 1;
    pressure.safe_wal_bytes = Some(u64::MAX);
    assert_eq!(
        pressure.health(u64::MAX, u64::MAX, u64::MAX),
        SourceHealth::Healthy
    );
    pressure.slot_lost = true;
    assert_eq!(
        pressure.health(u64::MAX, u64::MAX, u64::MAX),
        SourceHealth::SlotLost
    );
}

#[test]
fn pressure_grade_only_lengthens_permit_spacing_and_never_exceeds_cap() {
    let start = Instant::now();
    // max_rows=1 makes every pushed batch immediately deadline-ready; the
    // permit gate is what this test exercises. 100 commits/s -> 10 ms spacing.
    let mut scheduler = Scheduler::new(1, 1024, 100, start).unwrap();
    scheduler.set_pressure_factors(0.5, 0.25).unwrap();
    let table = TableId(1);
    let push = |scheduler: &mut Scheduler, at: Instant| {
        scheduler.push(table, Some(1), 1, Priority::Realtime, Duration::ZERO, at);
    };

    // First permit is due at the construction instant.
    push(&mut scheduler, start);
    assert_eq!(scheduler.take_ready(start), Some(table));
    assert_eq!(scheduler.effective_commits_per_second(), 100.0);

    // Healthy grade keeps the configured 10 ms spacing.
    push(&mut scheduler, start + Duration::from_millis(9));
    assert_eq!(scheduler.take_ready(start + Duration::from_millis(9)), None);
    push(&mut scheduler, start + Duration::from_millis(10));
    assert_eq!(
        scheduler.take_ready(start + Duration::from_millis(10)),
        Some(table)
    );

    // Warning halves the allowed rate: the next gate is measured from the
    // last grant with the *current* grade interval (20 ms).
    scheduler.set_pressure_grade(PressureGrade::Warning);
    assert_eq!(scheduler.pressure_grade(), PressureGrade::Warning);
    assert!((scheduler.effective_commits_per_second() - 50.0).abs() < 1e-9);
    assert_eq!(scheduler.commit_interval(), Duration::from_millis(20));
    // Last grant was at start+10ms; warning gate is start+30ms.
    push(&mut scheduler, start + Duration::from_millis(29));
    assert_eq!(
        scheduler.take_ready(start + Duration::from_millis(29)),
        None
    );
    push(&mut scheduler, start + Duration::from_millis(30));
    assert_eq!(
        scheduler.take_ready(start + Duration::from_millis(30)),
        Some(table)
    );

    // AtRisk quarter rate -> 40 ms spacing from the grant at start+30ms,
    // gate at start+70ms.
    scheduler.observe_source_health(SourceHealth::AtRisk);
    assert_eq!(scheduler.pressure_grade(), PressureGrade::AtRisk);
    assert!((scheduler.effective_commits_per_second() - 25.0).abs() < 1e-9);
    assert_eq!(scheduler.commit_interval(), Duration::from_millis(40));
    push(&mut scheduler, start + Duration::from_millis(69));
    assert_eq!(
        scheduler.take_ready(start + Duration::from_millis(69)),
        None
    );
    push(&mut scheduler, start + Duration::from_millis(70));
    assert_eq!(
        scheduler.take_ready(start + Duration::from_millis(70)),
        Some(table)
    );

    // Recovery restores the full configured cap immediately; the gate is
    // last grant (start+70) + 10ms = start+80ms.
    scheduler.observe_source_health(SourceHealth::Healthy);
    assert_eq!(scheduler.effective_commits_per_second(), 100.0);
    assert_eq!(scheduler.commit_interval(), Duration::from_millis(10));
    push(&mut scheduler, start + Duration::from_millis(79));
    assert_eq!(
        scheduler.take_ready(start + Duration::from_millis(79)),
        None
    );
    push(&mut scheduler, start + Duration::from_millis(80));
    assert_eq!(
        scheduler.take_ready(start + Duration::from_millis(80)),
        Some(table)
    );
}

#[test]
fn pressure_factor_configuration_is_validated_and_grade_mapping() {
    let start = Instant::now();
    let mut scheduler = Scheduler::new(100, 1024, 10, start).unwrap();
    assert!(scheduler.set_pressure_factors(0.0, 0.5).is_err());
    assert!(scheduler.set_pressure_factors(1.5, 0.5).is_err());
    assert!(scheduler.set_pressure_factors(0.5, 0.0).is_err());
    assert!(scheduler.set_pressure_factors(0.5, 0.25).is_ok());
    assert_eq!(
        PressureGrade::from_health(SourceHealth::Warning),
        PressureGrade::Warning
    );
    assert_eq!(
        PressureGrade::from_health(SourceHealth::AtRisk),
        PressureGrade::AtRisk
    );
    assert_eq!(
        PressureGrade::from_health(SourceHealth::SlotLost),
        PressureGrade::AtRisk
    );
    assert_eq!(
        PressureGrade::from_health(SourceHealth::Healthy),
        PressureGrade::Healthy
    );
}
