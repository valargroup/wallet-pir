//! Deterministic v5 packed-journal benchmark and regression gate.
//!
//! Exercises the real `PackedJournalStore` write, disk-footprint, and warm/cold
//! scan paths on a synthetic fixture (including eventless `OP_RETURN` blocks)
//! and asserts that no legacy per-block sidecar directories exist.

use transparent_tools::journal_bench::{run_packed_journal_benchmark, BlockSource};

#[test]
fn v5_packed_journal_meets_file_disk_syscall_and_no_sidecar_budgets() {
    let temp = tempfile::tempdir().expect("tempdir");
    let v5_dir = temp.path().join("v5");
    let blocks = 256u64;
    let source = BlockSource::synthetic();

    let v5 = run_packed_journal_benchmark(&source, &v5_dir, blocks, 128).expect("v5 bench");

    // 12 regular txs/block + 1 eventless OP_RETURN tx on every 20th block (> 0).
    let expected_records = blocks * 12 + (blocks - 1) / 20;
    // Each coinbase emits 2 receives; each non-coinbase emits 2 receives + 2 spends = 46 events/block.
    let expected_events = blocks * 46;

    assert_eq!(v5.store_version, 5);
    assert_eq!(v5.blocks, blocks);
    assert_eq!(v5.cache_eviction_available, cfg!(target_os = "linux"));
    assert_eq!(v5.skipped_records, 0);
    assert_eq!(v5.write.items, expected_records);
    assert_eq!(v5.scan_display_warm.items, expected_records);
    assert_eq!(v5.scan_display_cold.items, expected_records);
    assert_eq!(v5.scan_events_warm.items, expected_events);
    assert_eq!(v5.scan_events_cold.items, expected_events);
    assert!(v5.disk.files <= 8, "v5 files: {}", v5.disk.files);
    assert!(v5.disk.allocated_bytes >= v5.disk.apparent_bytes);
    // Deterministic 256-block synthetic fixture measures ~729 KiB apparent / ~741 KiB allocated.
    // Enforce upper bounds so frame-encoding bloat fails CI even after the v4 baseline is retired.
    assert!(
        v5.disk.apparent_bytes <= 850_000,
        "v5 apparent bytes regressed above 850 KB budget: {}",
        v5.disk.apparent_bytes
    );
    assert!(
        v5.disk.allocated_bytes <= 900_000,
        "v5 allocated bytes regressed above 900 KB budget: {}",
        v5.disk.allocated_bytes
    );
    assert!(
        v5.scan_display_cold.wall_seconds < 2.0,
        "v5 cold display scan exceeded 2s budget: {:.3}s",
        v5.scan_display_cold.wall_seconds
    );
    assert!(
        v5.scan_display_cold.read_syscalls < 32,
        "v5 cold scan syscalls too high: {}",
        v5.scan_display_cold.read_syscalls
    );
    assert!(!v5_dir.join("display-v2x").exists());
    assert!(!v5_dir.join("display-index").exists());
}
