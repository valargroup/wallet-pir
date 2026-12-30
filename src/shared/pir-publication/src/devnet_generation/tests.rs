use super::*;
use std::collections::HashMap;
use std::fs;
use tempfile::tempdir;

fn hash_for(byte: u8) -> String {
    hex::encode([byte; 32])
}

#[test]
fn snapshot_selection_enforces_reset_height_boundary_and_chain_hash() {
    let temp = tempdir().unwrap();
    let src_low = temp.path().join("src-low");
    let src_exact = temp.path().join("src-exact");
    let src_above = temp.path().join("src-above");
    let snaps = temp.path().join("snapshots");
    for (dir, label) in [
        (&src_low, "low"),
        (&src_exact, "exact"),
        (&src_above, "above"),
    ] {
        fs::create_dir_all(dir.join("segments")).unwrap();
        fs::write(dir.join("meta.json"), format!("{{\"label\":\"{label}\"}}")).unwrap();
        fs::write(dir.join("segments/seg-000000.bin"), label.as_bytes()).unwrap();
        // Lock files must be skipped by capture_snapshot.
        fs::write(dir.join("writer.lock"), b"lock").unwrap();
    }

    let reset_height = 4_791_353;
    capture_snapshot(
        "transparent_history",
        "h-4790000",
        4_790_000,
        &hash_for(0x11),
        &src_low,
        &snaps,
    )
    .unwrap();
    capture_snapshot(
        "transparent_history",
        "h-4791353",
        reset_height,
        &hash_for(0x22),
        &src_exact,
        &snaps,
    )
    .unwrap();
    capture_snapshot(
        "transparent_history",
        "h-4791400",
        4_791_400,
        &hash_for(0x33),
        &src_above,
        &snaps,
    )
    .unwrap();

    let canonical = HashMap::from([
        (4_790_000u64, hash_for(0x11)),
        (reset_height, hash_for(0x22)),
        (4_791_400u64, hash_for(0x33)),
    ]);

    // Boundary check: h-4791400 (> reset_height) is never chosen; h-4791353 (== reset_height) wins.
    let chosen = select_snapshot(&snaps, "transparent_history", reset_height, |h, hash| {
        Ok(canonical.get(&h).map(String::as_str) == Some(hash))
    })
    .unwrap()
    .expect("exact boundary snapshot must be selected");
    assert_eq!(chosen.name, "h-4791353");
    assert_eq!(chosen.manifest.height, reset_height);
    assert!(chosen
        .manifest
        .files
        .iter()
        .all(|f| !f.relative_path.ends_with(".lock")));

    // If the chain hash at reset_height diverges, fall back to the highest matching lower snapshot.
    let diverged = HashMap::from([
        (4_790_000u64, hash_for(0x11)),
        (reset_height, hash_for(0x99)),
    ]);
    let fallback = select_snapshot(&snaps, "transparent_history", reset_height, |h, hash| {
        Ok(diverged.get(&h).map(String::as_str) == Some(hash))
    })
    .unwrap()
    .expect("lower canonical snapshot must be selected");
    assert_eq!(fallback.name, "h-4790000");

    // Corrupting a file inside h-4791353 causes verify_snapshot to reject it and fall back cleanly.
    fs::write(
        snaps.join("transparent_history/h-4791353/segments/seg-000000.bin"),
        b"corrupted",
    )
    .unwrap();
    let after_corruption =
        select_snapshot(&snaps, "transparent_history", reset_height, |h, hash| {
            Ok(canonical.get(&h).map(String::as_str) == Some(hash))
        })
        .unwrap()
        .expect("corrupt snapshot must fall back to valid earlier snapshot");
    assert_eq!(after_corruption.name, "h-4790000");
}

#[test]
fn crash_mid_reset_and_mid_rebuild_recover_idempotently() {
    let temp = tempdir().unwrap();
    let coord_dir = temp.path().join("coordinator");
    let snap_root = temp.path().join("snapshots");
    let tx_journal = temp.path().join("transparent/journal");
    let tx_pub = temp.path().join("transparent/publication");
    let ironwood_dir = temp.path().join("ironwood");

    // Seed pre-reset snapshot for transparent_history at reset_height.
    let reset_height = 4_791_353;
    let seed_src = temp.path().join("seed-journal");
    fs::create_dir_all(&seed_src).unwrap();
    fs::write(seed_src.join("checkpoint.bin"), b"pre-reset-checkpoint").unwrap();
    capture_snapshot(
        "transparent_history",
        "fork-boundary",
        reset_height,
        &hash_for(0xaa),
        &seed_src,
        &snap_root,
    )
    .unwrap();

    // Seed stale gen-1 data in target directories.
    fs::create_dir_all(&tx_journal).unwrap();
    fs::write(tx_journal.join("checkpoint.bin"), b"stale-gen-1").unwrap();
    fs::create_dir_all(&tx_pub).unwrap();
    fs::write(tx_pub.join("stale.manifest"), b"old-pub").unwrap();
    fs::create_dir_all(&ironwood_dir).unwrap();
    fs::write(ironwood_dir.join("stale-table.bin"), b"old-payload").unwrap();

    let targets = vec![
        ResetTarget {
            product: "transparent_history".into(),
            state_dir: tx_journal.clone(),
            snapshot_product: Some("transparent_history".into()),
            extra_wipe_dirs: vec![tx_pub.clone()],
        },
        ResetTarget {
            product: "ironwood".into(),
            state_dir: ironwood_dir.clone(),
            snapshot_product: None,
            extra_wipe_dirs: vec![],
        },
    ];

    // First boot with untracked pre-existing data requires a reset.
    let mut coord = GenerationCoordinator::open(coord_dir.clone(), reset_height).unwrap();
    assert!(matches!(
        coord.startup_action("gen-1", &targets).unwrap(),
        StartupAction::ResetRequired { .. }
    ));

    // Simulate crash right after begin_reset("gen-2") with leftover staging dir!
    let attempt = coord.begin_reset("gen-2").unwrap();
    let stale_staging = temp.path().join(format!(".devnet-staging-{attempt}"));
    fs::create_dir_all(&stale_staging).unwrap();
    fs::write(stale_staging.join("partial"), b"half").unwrap();
    drop(coord);

    // Restart after mid-reset crash: must detect ResetRequired, clean leftovers, and complete reset.
    let mut recovered = GenerationCoordinator::open(coord_dir.clone(), reset_height).unwrap();
    assert_eq!(recovered.state().phase, GenerationPhase::Resetting);
    assert!(matches!(
        recovered.startup_action("gen-2", &targets).unwrap(),
        StartupAction::ResetRequired { .. }
    ));

    let report = recovered
        .apply_reset("gen-2", &targets, Some(&snap_root), |h, hash| {
            Ok(h == reset_height && hash == hash_for(0xaa))
        })
        .unwrap();
    assert_eq!(report.generation, "gen-2");
    assert_eq!(
        report.actions.get("transparent_history"),
        Some(&ResetAction::RestoredSnapshot {
            snapshot_name: "fork-boundary".into(),
            height: reset_height,
        })
    );
    assert_eq!(
        report.actions.get("ironwood"),
        Some(&ResetAction::WipedClean)
    );
    assert_eq!(
        fs::read(tx_journal.join("checkpoint.bin")).unwrap(),
        b"pre-reset-checkpoint"
    );
    assert!(!tx_pub.join("stale.manifest").exists());
    assert!(!ironwood_dir.join("stale-table.bin").exists());
    assert!(!stale_staging.exists());
    assert_eq!(recovered.state().phase, GenerationPhase::Rebuilding);
    assert_eq!(
        recovered.state().active_generation.as_deref(),
        Some("gen-2")
    );
    drop(recovered);

    // Simulate crash MID-REBUILD (after partial rebuild output was written for gen-2).
    fs::write(ironwood_dir.join("gen2-partial.bin"), b"progress").unwrap();
    let mut mid_rebuild = GenerationCoordinator::open(coord_dir.clone(), reset_height).unwrap();
    // Same generation resumes rebuild without wiping progress.
    assert_eq!(
        mid_rebuild.startup_action("gen-2", &targets).unwrap(),
        StartupAction::ResumeRebuild
    );
    assert!(ironwood_dir.join("gen2-partial.bin").exists());
    // A newer generation arriving mid-rebuild forces a fresh reset.
    assert!(matches!(
        mid_rebuild.startup_action("gen-3", &targets).unwrap(),
        StartupAction::ResetRequired { .. }
    ));

    // Completing rebuild marks Active; subsequent restart on same generation is ResumeActive.
    mid_rebuild.mark_active("gen-2").unwrap();
    drop(mid_rebuild);
    let active = GenerationCoordinator::open(coord_dir, reset_height).unwrap();
    assert_eq!(
        active.startup_action("gen-2", &targets).unwrap(),
        StartupAction::ResumeActive
    );
}

#[test]
fn fresh_empty_directories_initialize_without_unnecessary_reset() {
    let temp = tempdir().unwrap();
    let coord_dir = temp.path().join("coordinator");
    let empty_target = temp.path().join("status");
    let targets = vec![ResetTarget {
        product: "status".into(),
        state_dir: empty_target,
        snapshot_product: None,
        extra_wipe_dirs: vec![],
    }];

    let mut coord = GenerationCoordinator::open(coord_dir, 4_791_353).unwrap();
    assert_eq!(
        coord.startup_action("gen-1", &targets).unwrap(),
        StartupAction::InitializeFresh
    );
    coord.initialize_fresh("gen-1").unwrap();
    assert_eq!(coord.state().phase, GenerationPhase::Rebuilding);
    assert_eq!(coord.state().active_generation.as_deref(), Some("gen-1"));
}
