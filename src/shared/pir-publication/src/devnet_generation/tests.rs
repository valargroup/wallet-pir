use super::*;
use std::collections::HashMap;
use std::fs;
use tempfile::tempdir;

fn hash_for(byte: u8) -> String {
    hex::encode([byte; 32])
}

#[test]
fn snapshot_restore_enforces_reset_height_anchor_and_digest_fallback() {
    let temp = tempdir().unwrap();
    let (snaps, target) = (temp.path().join("snapshots"), temp.path().join("target"));
    let reset_height = 4_791_353;
    for (name, height, byte, label) in [
        ("h-4790000", 4_790_000, 0x11, "low"),
        ("h-4791353", reset_height, 0x22, "exact"),
        ("h-4791400", 4_791_400, 0x33, "above"),
    ] {
        let src = temp.path().join(format!("src-{label}"));
        fs::create_dir_all(src.join("segments")).unwrap();
        fs::write(src.join("segments/seg.bin"), label.as_bytes()).unwrap();
        fs::write(src.join("writer.lock"), b"lock").unwrap();
        capture_test_snapshot(
            "transparent_history",
            name,
            height,
            &hash_for(byte),
            &src,
            &snaps,
        )
        .unwrap();
    }

    let canonical = HashMap::from([
        (4_790_000, hash_for(0x11)),
        (reset_height, hash_for(0x22)),
        (4_791_400, hash_for(0x33)),
    ]);
    let picked = restore_best_snapshot(
        &snaps,
        "transparent_history",
        reset_height,
        &target,
        "a1",
        |h, hash| Ok(canonical.get(&h).map(String::as_str) == Some(hash)),
    )
    .unwrap();
    assert_eq!(picked.as_deref(), Some("h-4791353@4791353"));
    assert_eq!(fs::read(target.join("segments/seg.bin")).unwrap(), b"exact");
    assert!(!target.join("writer.lock").exists());

    // Diverged anchor at reset_height falls back to lower canonical snapshot.
    let diverged = HashMap::from([(4_790_000, hash_for(0x11)), (reset_height, hash_for(0x99))]);
    let fallback = restore_best_snapshot(
        &snaps,
        "transparent_history",
        reset_height,
        &target,
        "a2",
        |h, hash| Ok(diverged.get(&h).map(String::as_str) == Some(hash)),
    )
    .unwrap();
    assert_eq!(fallback.as_deref(), Some("h-4790000@4790000"));
    assert_eq!(fs::read(target.join("segments/seg.bin")).unwrap(), b"low");

    // Corrupted digest rejects h-4791353 and falls back cleanly.
    fs::write(
        snaps.join("transparent_history/h-4791353/segments/seg.bin"),
        b"bad",
    )
    .unwrap();
    let after = restore_best_snapshot(
        &snaps,
        "transparent_history",
        reset_height,
        &target,
        "a3",
        |h, hash| Ok(canonical.get(&h).map(String::as_str) == Some(hash)),
    )
    .unwrap();
    assert_eq!(after.as_deref(), Some("h-4790000@4790000"));
}

#[test]
fn crash_mid_reset_and_mid_rebuild_recover_idempotently() {
    let temp = tempdir().unwrap();
    let (coord_dir, snap_root) = (temp.path().join("coord"), temp.path().join("snapshots"));
    let (tx_journal, tx_pub, receiver_dir) = (
        temp.path().join("transparent/journal"),
        temp.path().join("transparent/pub"),
        temp.path().join("receiver"),
    );
    let reset_height = 4_791_353;

    let seed = temp.path().join("seed");
    fs::create_dir_all(&seed).unwrap();
    fs::write(seed.join("checkpoint.bin"), b"pre-reset").unwrap();
    capture_test_snapshot(
        "transparent_history",
        "fork",
        reset_height,
        &hash_for(0xaa),
        &seed,
        &snap_root,
    )
    .unwrap();

    for (d, f) in [
        (&tx_journal, "checkpoint.bin"),
        (&tx_pub, "stale"),
        (&receiver_dir, "stale"),
    ] {
        fs::create_dir_all(d).unwrap();
        fs::write(d.join(f), b"gen-1").unwrap();
    }
    let targets = vec![
        ResetTarget {
            product: "transparent_history".into(),
            state_dir: tx_journal.clone(),
            snapshot_product: Some("transparent_history".into()),
            extra_wipe_dirs: vec![tx_pub.clone()],
        },
        ResetTarget {
            product: "receiver".into(),
            state_dir: receiver_dir.clone(),
            snapshot_product: None,
            extra_wipe_dirs: vec![],
        },
    ];

    let mut coord = GenerationCoordinator::open(coord_dir.clone(), reset_height).unwrap();
    assert!(matches!(
        coord.startup_action("gen-1", &targets).unwrap(),
        StartupAction::ResetRequired { .. }
    ));

    let attempt = coord.begin_reset("gen-2").unwrap();
    let stale_staging = temp.path().join(format!(".devnet-staging-{attempt}"));
    fs::create_dir_all(&stale_staging).unwrap();
    drop(coord);

    let mut recovered = GenerationCoordinator::open(coord_dir.clone(), reset_height).unwrap();
    assert_eq!(recovered.state().phase, GenerationPhase::Resetting);
    let restored = recovered
        .apply_reset("gen-2", &targets, Some(&snap_root), |h, hash| {
            Ok(h == reset_height && hash == hash_for(0xaa))
        })
        .unwrap();
    assert_eq!(
        restored.get("transparent_history").map(String::as_str),
        Some("fork@4791353")
    );
    assert_eq!(
        fs::read(tx_journal.join("checkpoint.bin")).unwrap(),
        b"pre-reset"
    );
    assert!(
        !tx_pub.join("stale").exists()
            && !receiver_dir.join("stale").exists()
            && !stale_staging.exists()
    );
    assert_eq!(recovered.state().phase, GenerationPhase::Rebuilding);
    drop(recovered);

    fs::write(receiver_dir.join("partial.bin"), b"work").unwrap();
    let mut mid = GenerationCoordinator::open(coord_dir.clone(), reset_height).unwrap();
    assert_eq!(
        mid.startup_action("gen-2", &targets).unwrap(),
        StartupAction::ResumeRebuild
    );
    assert!(matches!(
        mid.startup_action("gen-3", &targets).unwrap(),
        StartupAction::ResetRequired { .. }
    ));
    mid.mark_active("gen-2").unwrap();
    assert_eq!(
        GenerationCoordinator::open(coord_dir, reset_height)
            .unwrap()
            .startup_action("gen-2", &targets)
            .unwrap(),
        StartupAction::ResumeActive
    );
}

#[test]
fn fresh_empty_directories_initialize_without_unnecessary_reset() {
    let temp = tempdir().unwrap();
    let targets = vec![ResetTarget {
        product: "status".into(),
        state_dir: temp.path().join("status"),
        snapshot_product: None,
        extra_wipe_dirs: vec![],
    }];
    let mut coord = GenerationCoordinator::open(temp.path().join("coord"), 4_791_353).unwrap();
    assert_eq!(
        coord.startup_action("gen-1", &targets).unwrap(),
        StartupAction::InitializeFresh
    );
    coord.initialize_fresh("gen-1").unwrap();
    assert_eq!(coord.state().phase, GenerationPhase::Rebuilding);
}
