//! Fast deterministic journal benchmark and regression gate.
//!
//! Exercises the real `EventStore` write, disk-footprint, and warm/cold scan
//! paths on a small synthetic fixture (including eventless `OP_RETURN` blocks).

use transparent_tools::journal_bench::{run_event_store_benchmark, BlockSource};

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
