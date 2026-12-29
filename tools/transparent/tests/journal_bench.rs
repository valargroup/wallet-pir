//! Fast deterministic journal benchmark and regression gate.
//!
//! Exercises the real `EventStore` write, disk-footprint, and warm/cold scan
//! paths on a small synthetic fixture (including eventless `OP_RETURN` blocks).

use transparent_tools::journal_bench::{
    run_event_store_benchmark, run_packed_journal_benchmark, BlockSource,
};

#[test]
fn synthetic_journal_benchmark_reports_accurate_counts_within_budget() {
    let temp = tempfile::tempdir().expect("tempdir");
    let journal_dir = temp.path().join("journal");
    let blocks = 128u64;

    let report = run_event_store_benchmark(&BlockSource::synthetic(), &journal_dir, blocks, 64)
        .expect("benchmark run succeeds");

    // 12 regular txs/block + 1 eventless OP_RETURN tx on every 20th block (> 0): 20, 40, 60, 80, 100, 120.
    let expected_records = blocks * 12 + (blocks - 1) / 20;
    // Each coinbase emits 2 receives; each non-coinbase emits 2 receives + 2 spends = 46 events/block.
    let expected_events = blocks * 46;

    assert_eq!(report.blocks, blocks);
    assert_eq!(report.cache_eviction_available, cfg!(target_os = "linux"));
    assert_eq!(report.skipped_records, 0);
    assert_eq!(report.write.items, expected_records);
    assert_eq!(report.scan_display_warm.items, expected_records);
    assert_eq!(report.scan_display_cold.items, expected_records);
    assert_eq!(report.scan_events_warm.items, expected_events);
    assert_eq!(report.scan_events_cold.items, expected_events);
    assert!(report.disk.files > 0);
    assert!(report.disk.allocated_bytes >= report.disk.apparent_bytes);
    assert!(
        report.scan_display_cold.wall_seconds < 10.0,
        "cold display scan exceeded 10s budget: {:.3}s",
        report.scan_display_cold.wall_seconds
    );
}

#[test]
fn v5_packed_journal_meets_file_disk_and_syscall_budgets() {
    let temp = tempfile::tempdir().expect("tempdir");
    let v4_dir = temp.path().join("v4");
    let v5_dir = temp.path().join("v5");
    let blocks = 256u64;
    let source = BlockSource::synthetic();

    let v4 = run_event_store_benchmark(&source, &v4_dir, blocks, 128).expect("v4 bench");
    let v5 = run_packed_journal_benchmark(&source, &v5_dir, blocks, 128).expect("v5 bench");

    assert_eq!(v5.store_version, 5);
    assert_eq!(v5.scan_display_cold.items, v4.scan_display_cold.items);
    assert_eq!(v5.scan_events_cold.items, v4.scan_events_cold.items);
    assert!(v5.disk.files <= 8, "v5 files: {}", v5.disk.files);
    assert!(
        v5.disk.allocated_bytes * 2 < v4.disk.allocated_bytes,
        "expected >50% disk reduction: v5={} vs v4={}",
        v5.disk.allocated_bytes,
        v4.disk.allocated_bytes
    );
    assert!(
        v5.scan_display_cold.read_syscalls < 32,
        "v5 cold scan syscalls too high: {}",
        v5.scan_display_cold.read_syscalls
    );
    assert!(!v5_dir.join("display-v2x").exists());
    assert!(!v5_dir.join("display-index").exists());
}
