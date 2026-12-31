use super::segment::{parse_segment_id, segment_file_name};
use super::*;
use crate::journal::events::Refreshed;
use crate::journal::format::{
    implied_events, IndexedDisplayRecord, JournalMode, RecordExtension, RecordExtensions,
};
use std::fs::OpenOptions;
use std::io::Write;
use std::os::unix::fs::PermissionsExt;
use zakura_pir_protocol::transparent::events::{
    FeeState, ReceiveEvent, SpendEvent, TransactionMetadata, TransparentEvent, Txid,
};
use zakura_pir_protocol::transparent::filter::{BlockHash, LookupKey, ScriptBytes};
use zakura_pir_protocol::transparent::shard::txid::DisplayOutput;
use zakura_pir_protocol::transparent::shard::txid_v1::TransparentDisplayRecord;
use zakura_pir_protocol::transparent::shard::txid_v2x::{
    DisplayInput, TransparentDisplayRecordV2x,
};

const TEST_GENESIS: &str = "00000000000000000000000000000000000000000000000000000000000000aa";

fn block_hash(height: u64, variant: u8) -> BlockHash {
    let mut bytes = [variant; 32];
    bytes[..8].copy_from_slice(&height.to_le_bytes());
    BlockHash::from_internal_bytes(bytes)
}

fn sample_display(height: u64, tag: u8) -> TransparentDisplayRecordV2x {
    let mut txid = [tag; 32];
    txid[..8].copy_from_slice(&height.to_le_bytes());
    let mut prev = [tag.wrapping_add(1); 32];
    prev[..8].copy_from_slice(&height.to_le_bytes());
    TransparentDisplayRecordV2x {
        nsm_burn: 0,
        pq_output_formats: Vec::new(),
        record: TransparentDisplayRecord {
            txid: Txid(txid),
            coinbase: false,
            metadata: TransactionMetadata {
                fee: FeeState::Exact(5),
                transparent_input_count: 1,
                has_shielded_components: false,
            },
            outputs: vec![DisplayOutput {
                value: 100 + height,
                script: vec![0x51, tag],
            }],
        },
        inputs: vec![DisplayInput {
            prevout_txid: Txid(prev),
            prevout_index: 0,
            value: 105 + height,
            script: vec![0x52, tag],
        }],
    }
}

fn eventless_display(height: u64, tag: u8) -> TransparentDisplayRecordV2x {
    let mut txid = [tag; 32];
    txid[..8].copy_from_slice(&height.to_le_bytes());
    TransparentDisplayRecordV2x {
        nsm_burn: 0,
        pq_output_formats: Vec::new(),
        record: TransparentDisplayRecord {
            txid: Txid(txid),
            coinbase: false,
            metadata: TransactionMetadata {
                fee: FeeState::Exact(1),
                transparent_input_count: 0,
                has_shielded_components: true,
            },
            outputs: vec![DisplayOutput {
                value: 0,
                script: vec![0x6a, 0x04, tag, tag, tag, tag],
            }],
        },
        inputs: Vec::new(),
    }
}

fn sample_events(height: u64, variant: u8) -> Vec<(LookupKey, TransparentEvent)> {
    let mut txid = [variant; 32];
    txid[..8].copy_from_slice(&height.to_le_bytes());
    vec![
        (
            LookupKey::Legacy(ScriptBytes::new(vec![0x51, variant])),
            TransparentEvent::Receive(ReceiveEvent {
                metadata: None,
                height: height as u32,
                txid: Txid(txid),
                transaction_index: 0,
                output_index: 0,
                value: 50 + height,
                coinbase: false,
                pq: false,
            }),
        ),
        (
            LookupKey::pq(0x00, 0x01, [variant; 32]),
            TransparentEvent::Spend(SpendEvent {
                metadata: None,
                height: height as u32,
                spending_txid: Txid(txid),
                transaction_index: 0,
                input_index: 0,
                spent_txid: Txid([variant.wrapping_add(1); 32]),
                spent_output_index: 0,
                pq: true,
            }),
        ),
    ]
}

#[test]
fn full_details_seals_segments_derives_events_and_supports_hash_and_tx_index_lookups() {
    let temp = tempfile::tempdir().unwrap();
    let mut store = PackedJournalStore::open_with_segment_blocks(
        temp.path(),
        TEST_GENESIS,
        10,
        JournalMode::FullDetails,
        4,
    )
    .unwrap();

    for height in 10..20 {
        let mut records = vec![IndexedDisplayRecord::new(
            0,
            sample_display(height, 1),
            RecordExtensions::from_entries(vec![RecordExtension {
                tag: 0x0002,
                value: height.to_le_bytes().to_vec(),
            }])
            .unwrap(),
        )
        .unwrap()];
        if height % 3 == 0 {
            records.push(IndexedDisplayRecord::plain(5, eventless_display(height, 9)).unwrap());
        }
        store
            .append_details_block(height, block_hash(height, 1), &records)
            .unwrap();
    }
    store.commit().unwrap();
    assert_eq!(store.blocks_covered(), 10);
    assert_eq!(store.sealed_segment_count(), 2);

    // Sealed segments verify BLAKE3 digests AND match blocks.idx.
    let sealed = store.verify_sealed_segments().unwrap();
    assert_eq!(sealed.len(), 2);
    assert_eq!((sealed[0].first_height, sealed[0].last_height), (10, 13));
    assert_eq!((sealed[1].first_height, sealed[1].last_height), (14, 17));
    assert_eq!(store.verify_active_tail().unwrap(), 2);
    let (tail_checked, last_sealed) = store.verify_quick().unwrap();
    assert_eq!(tail_checked, 2);
    assert_eq!(last_sealed.unwrap().segment_id, 1);

    drop(store);

    let reader = PackedJournalStore::open_existing(temp.path()).unwrap();
    assert_eq!(reader.covered_through(), Some(19));
    assert_eq!(reader.height_by_hash(block_hash(15, 1)), Some(15));
    assert_eq!(reader.height_by_hash(block_hash(99, 1)), None);

    // Eventless tx at index 5 in height 12 is retrievable in O(log T) without decoding siblings.
    let tx5 = reader.transaction_at(12, 5).unwrap().unwrap();
    assert_eq!(tx5.tx_index, 5);
    assert_eq!(reader.transaction_at(12, 3).unwrap(), None);

    // Derived events match `implied_events` across both sealed and active segments.
    for height in 10..20 {
        let sources = reader.display_sources_at(height).unwrap();
        let expected = implied_events(
            height,
            sources.iter().map(|entry| (entry.tx_index, &entry.record)),
        )
        .unwrap();
        assert_eq!(reader.events_at(height).unwrap().unwrap(), expected);
        assert_eq!(reader.display_at(height).unwrap().len(), sources.len());
    }
    assert!(!temp.path().join("display-v2x").exists());
    assert!(!temp.path().join("display-index").exists());
}

#[test]
fn uncommitted_writes_across_segment_boundary_are_discarded_on_reopen() {
    let temp = tempfile::tempdir().unwrap();
    let mut store = PackedJournalStore::open_with_segment_blocks(
        temp.path(),
        TEST_GENESIS,
        0,
        JournalMode::EventsOnly,
        3,
    )
    .unwrap();

    for height in 0..3 {
        store
            .append_events_block(height, block_hash(height, 1), &sample_events(height, 1))
            .unwrap();
    }
    store.commit().unwrap();

    // Append past the segment boundary (triggers sealing seg-0 and creating seg-1) without commit.
    for height in 3..5 {
        store
            .append_events_block(height, block_hash(height, 1), &sample_events(height, 1))
            .unwrap();
    }
    drop(store);

    // Reader sees only committed prefix 0..=2.
    let reader = PackedJournalStore::open_existing(temp.path()).unwrap();
    assert_eq!(reader.covered_through(), Some(2));
    assert_eq!(reader.events_at(3).unwrap(), None);
    drop(reader);

    // Reopening writer discards seg-1 and truncates uncommitted footer on seg-0 via CoW.
    let mut reopened = PackedJournalStore::open_with_segment_blocks(
        temp.path(),
        TEST_GENESIS,
        0,
        JournalMode::EventsOnly,
        3,
    )
    .unwrap();
    assert_eq!(reopened.covered_through(), Some(2));
    assert!(!temp.path().join("segments/seg-000001.bin").exists());

    // Appending height 3 again cleanly seals seg-0 and commits seg-1.
    reopened
        .append_events_block(3, block_hash(3, 2), &sample_events(3, 2))
        .unwrap();
    reopened.commit().unwrap();
    assert_eq!(reopened.verify_sealed_segments().unwrap().len(), 1);
    assert_eq!(reopened.events_at(3).unwrap().unwrap(), sample_events(3, 2));
}

#[test]
fn rollback_across_sealed_segment_boundary_isolates_snapshot_and_refreshes_reader() {
    let temp = tempfile::tempdir().unwrap();
    let snap_dir = tempfile::tempdir().unwrap();
    let mut writer = PackedJournalStore::open_with_segment_blocks(
        temp.path(),
        TEST_GENESIS,
        100,
        JournalMode::EventsOnly,
        3,
    )
    .unwrap();

    for height in 100..108 {
        writer
            .append_events_block(height, block_hash(height, 1), &sample_events(height, 1))
            .unwrap();
    }
    writer.commit().unwrap();

    let mut reader = PackedJournalStore::open_existing(temp.path()).unwrap();
    assert_eq!(reader.covered_through(), Some(107));
    assert_eq!(reader.refresh().unwrap(), Refreshed::Unchanged);

    // Capture a snapshot spanning sealed seg-1 (103..=105) and tail seg-2 (106..=107),
    // with an anchor at height 100 below `first = 103`.
    let snapshot = reader
        .capture_snapshot(103, &[100], snap_dir.path())
        .unwrap();
    assert_eq!(
        snapshot.block_at(100).unwrap().block_hash,
        block_hash(100, 1)
    );
    // Heights below `first` return Ok(None) for events (preserving v4 Snapshot semantics).
    assert_eq!(snapshot.events_at(100).unwrap(), None);

    // Roll back across TWO segment boundaries into sealed seg-0 (height 101),
    // deleting seg-1 and seg-2 and CoW-truncating seg-0.
    writer.rollback_to(Some(101)).unwrap();
    assert_eq!(writer.covered_through(), Some(101));
    assert!(!temp.path().join("segments/seg-000001.bin").exists());
    assert!(!temp.path().join("segments/seg-000002.bin").exists());

    // Append a same-sized replacement fork through height 107 (recreating seg-1 & seg-2).
    for height in 102..108 {
        writer
            .append_events_block(height, block_hash(height, 9), &sample_events(height, 9))
            .unwrap();
    }
    writer.commit().unwrap();

    // Snapshot MUST still read EVERY original Fork-1 block across both sealed seg-1
    // (103..=105) AND tail seg-2 (106..=107), never mixing Fork-9 bytes!
    for height in 103..=107 {
        assert_eq!(
            snapshot.block_at(height).unwrap().block_hash,
            block_hash(height, 1)
        );
        assert_eq!(
            snapshot.events_at(height).unwrap().unwrap(),
            sample_events(height, 1),
            "snapshot leaked replacement fork at height {height}"
        );
    }

    // Live reader detects the rollback and loads the replacement chain.
    assert_eq!(
        reader.refresh().unwrap(),
        Refreshed::RolledBack { from: 102 }
    );
    assert_eq!(reader.covered_through(), Some(107));
    assert_eq!(reader.height_by_hash(block_hash(105, 9)), Some(105));
    assert_eq!(reader.height_by_hash(block_hash(105, 1)), None);
    assert_eq!(
        reader.events_at(103).unwrap().unwrap(),
        sample_events(103, 9)
    );
}

#[test]
fn read_only_reader_opens_and_scans_chmod_0555_directory() {
    let temp = tempfile::tempdir().unwrap();
    let mut writer = PackedJournalStore::open_with_segment_blocks(
        temp.path(),
        TEST_GENESIS,
        0,
        JournalMode::FullDetails,
        4,
    )
    .unwrap();
    for height in 0..6 {
        let records = vec![IndexedDisplayRecord::plain(0, sample_display(height, 3)).unwrap()];
        writer
            .append_details_block(height, block_hash(height, 3), &records)
            .unwrap();
    }
    writer.commit().unwrap();
    drop(writer);

    // Strip write permissions from the journal directory, segments subdir, and every file.
    fn set_mode_recursive(path: &std::path::Path, dir_mode: u32, file_mode: u32) {
        if path.is_dir() {
            for entry in std::fs::read_dir(path).unwrap() {
                set_mode_recursive(&entry.unwrap().path(), dir_mode, file_mode);
            }
            std::fs::set_permissions(path, std::fs::Permissions::from_mode(dir_mode)).unwrap();
        } else {
            std::fs::set_permissions(path, std::fs::Permissions::from_mode(file_mode)).unwrap();
        }
    }
    set_mode_recursive(temp.path(), 0o555, 0o444);

    let result = std::panic::catch_unwind(|| {
        let reader = PackedJournalStore::open_existing(temp.path()).unwrap();
        assert_eq!(reader.covered_through(), Some(5));
        for height in 0..6 {
            assert_eq!(reader.display_at(height).unwrap().len(), 1);
            assert_eq!(reader.events_at(height).unwrap().unwrap().len(), 2);
        }
        assert_eq!(reader.verify_sealed_segments().unwrap().len(), 1);
        assert_eq!(reader.verify_active_tail().unwrap(), 2);
    });

    // Restore write permissions so TempDir cleanup always succeeds.
    set_mode_recursive(temp.path(), 0o755, 0o644);
    result.unwrap();
}

#[test]
fn exclusive_writer_lock_identity_refusal_version_probe_and_corruption_detection() {
    let temp = tempfile::tempdir().unwrap();
    let mut writer = PackedJournalStore::open_with_segment_blocks(
        temp.path(),
        TEST_GENESIS,
        0,
        JournalMode::FullDetails,
        2,
    )
    .unwrap();
    for height in 0..3 {
        let records = vec![IndexedDisplayRecord::plain(0, sample_display(height, 4)).unwrap()];
        writer
            .append_details_block(height, block_hash(height, 4), &records)
            .unwrap();
    }
    writer.commit().unwrap();

    // Second writer is refused by the exclusive lock.
    assert!(
        PackedJournalStore::open(temp.path(), TEST_GENESIS, 0, JournalMode::FullDetails).is_err()
    );

    // Wrong mode is refused before mutating.
    assert!(
        PackedJournalStore::open(temp.path(), TEST_GENESIS, 0, JournalMode::EventsOnly).is_err()
    );
    drop(writer);

    // Reopening with wrong expected mode fails cleanly.
    assert!(
        PackedJournalStore::open_existing_writable(temp.path(), JournalMode::EventsOnly).is_err()
    );
    // Reopening with matching expected mode succeeds immediately (verifying Drop::unlock).
    let reopened =
        PackedJournalStore::open_existing_writable(temp.path(), JournalMode::FullDetails).unwrap();
    drop(reopened);

    // Flipping a byte inside blocks.idx hash fails BOTH point reads AND verify_sealed_segments.
    let idx_path = temp.path().join("blocks.idx");
    let orig_idx = std::fs::read(&idx_path).unwrap();
    let mut bad_idx = orig_idx.clone();
    bad_idx[0] ^= 0x80;
    std::fs::write(&idx_path, &bad_idx).unwrap();
    let reader = PackedJournalStore::open_existing(temp.path()).unwrap();
    assert!(reader.events_at(0).is_err());
    assert!(reader.display_at(0).is_err());
    assert!(reader.transaction_at(0, 0).is_err());
    assert!(reader.verify_sealed_segments().is_err());
    std::fs::write(&idx_path, &orig_idx).unwrap();

    // Corrupting a byte inside the sealed segment fails BOTH frame CRC and BLAKE3 verification.
    let seg0 = temp.path().join("segments/seg-000000.bin");
    let mut bytes = std::fs::read(&seg0).unwrap();
    bytes[10] ^= 0x80;
    std::fs::write(&seg0, &bytes).unwrap();
    let reader = PackedJournalStore::open_existing(temp.path()).unwrap();
    assert!(reader.display_at(0).is_err());
    assert!(reader.verify_sealed_segments().is_err());

    // Opening a legacy v4 meta.json produces a clear version error and does NOT create writer.lock.
    let legacy = tempfile::tempdir().unwrap();
    std::fs::write(
        legacy.path().join("meta.json"),
        format!(r#"{{"version":4,"genesis_hash":"{TEST_GENESIS}","start_height":0}}"#),
    )
    .unwrap();
    let err = PackedJournalStore::open(legacy.path(), TEST_GENESIS, 0, JournalMode::EventsOnly)
        .err()
        .expect("v4 must be refused");
    assert!(
        err.to_string().contains("version 4"),
        "expected version-mismatch diagnostic, got: {err}"
    );
    assert!(
        !legacy.path().join("writer.lock").exists(),
        "must not create writer.lock in legacy v4 dir"
    );
}

#[test]
fn missing_checkpoint_with_existing_data_refuses_destructive_recovery() {
    let temp = tempfile::tempdir().unwrap();
    let mut writer = PackedJournalStore::open_with_segment_blocks(
        temp.path(),
        TEST_GENESIS,
        0,
        JournalMode::EventsOnly,
        4,
    )
    .unwrap();
    writer
        .append_events_block(0, block_hash(0, 1), &sample_events(0, 1))
        .unwrap();
    writer.commit().unwrap();
    drop(writer);

    // Delete checkpoint.bin while blocks.idx and seg-000000.bin still exist.
    std::fs::remove_file(temp.path().join("checkpoint.bin")).unwrap();
    let idx_before = std::fs::read(temp.path().join("blocks.idx")).unwrap();
    let seg_before = std::fs::read(temp.path().join("segments/seg-000000.bin")).unwrap();

    // Both read-only AND writable opens MUST refuse without truncating or deleting data.
    assert!(PackedJournalStore::open_existing(temp.path()).is_err());
    assert!(
        PackedJournalStore::open(temp.path(), TEST_GENESIS, 0, JournalMode::EventsOnly).is_err()
    );
    assert_eq!(
        std::fs::read(temp.path().join("blocks.idx")).unwrap(),
        idx_before
    );
    assert_eq!(
        std::fs::read(temp.path().join("segments/seg-000000.bin")).unwrap(),
        seg_before
    );
}

#[test]
fn concurrent_reader_thread_follows_appends_seals_and_rollbacks() {
    let temp = tempfile::tempdir().unwrap();
    let mut writer = PackedJournalStore::open_with_segment_blocks(
        temp.path(),
        TEST_GENESIS,
        0,
        JournalMode::EventsOnly,
        4,
    )
    .unwrap();
    writer
        .append_events_block(0, block_hash(0, 1), &sample_events(0, 1))
        .unwrap();
    writer.commit().unwrap();

    let dir = temp.path().to_path_buf();
    let done = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let done_reader = done.clone();
    let reader_handle = std::thread::spawn(move || {
        let mut reader = PackedJournalStore::open_existing(&dir).unwrap();
        let mut iterations = 0u64;
        while !done_reader.load(std::sync::atomic::Ordering::Acquire) {
            let _ = reader.refresh().unwrap();
            if let Some(tip) = reader.covered_through() {
                // Reading a height may observe a concurrent rollback, which is an
                // explicit refreshable error, never silent wrong-block data.
                if let Ok(Some(events)) = reader.events_at(tip) {
                    assert_eq!(events.len(), 2);
                }
            }
            iterations += 1;
        }
        let _ = reader.refresh().unwrap();
        assert_eq!(reader.covered_through(), Some(11));
        assert!(iterations > 0);
    });

    for h in 1..12 {
        writer
            .append_events_block(h, block_hash(h, 1), &sample_events(h, 1))
            .unwrap();
        writer.commit().unwrap();
    }
    writer.rollback_to(Some(5)).unwrap();
    for h in 6..12 {
        writer
            .append_events_block(h, block_hash(h, 2), &sample_events(h, 2))
            .unwrap();
        writer.commit().unwrap();
    }
    done.store(true, std::sync::atomic::Ordering::Release);
    reader_handle.join().unwrap();

    let final_reader = PackedJournalStore::open_existing(temp.path()).unwrap();
    assert_eq!(final_reader.verify_sealed_segments().unwrap().len(), 2);
    assert_eq!(final_reader.verify_active_tail().unwrap(), 4);
}

#[test]
fn parse_segment_id_supports_six_and_seven_digit_segment_names() {
    assert_eq!(parse_segment_id(&segment_file_name(0)), Some(0));
    assert_eq!(parse_segment_id(&segment_file_name(999_999)), Some(999_999));
    assert_eq!(
        parse_segment_id(&segment_file_name(1_000_000)),
        Some(1_000_000)
    );
    assert_eq!(
        parse_segment_id(&segment_file_name(u32::MAX)),
        Some(u32::MAX)
    );
    // Non-canonical zero padding is rejected.
    assert_eq!(parse_segment_id("seg-00001.bin"), None);
    assert_eq!(parse_segment_id("seg-01000000.bin"), None);
    assert_eq!(parse_segment_id("seg-abcdef.bin"), None);
}

#[test]
fn stale_partial_tail_bytes_are_reconciled_and_active_tail_corruption_is_detected() {
    let temp = tempfile::tempdir().unwrap();
    let mut writer = PackedJournalStore::open_with_segment_blocks(
        temp.path(),
        TEST_GENESIS,
        0,
        JournalMode::EventsOnly,
        8,
    )
    .unwrap();
    for h in 0..3 {
        writer
            .append_events_block(h, block_hash(h, 1), &sample_events(h, 1))
            .unwrap();
    }
    writer.commit().unwrap();
    drop(writer);

    // Append junk partial bytes past the committed tail in both seg-0 and blocks.idx.
    let seg_path = temp.path().join("segments/seg-000000.bin");
    let idx_path = temp.path().join("blocks.idx");
    OpenOptions::new()
        .append(true)
        .open(&seg_path)
        .unwrap()
        .write_all(&[0xde, 0xad, 0xbe, 0xef])
        .unwrap();
    OpenOptions::new()
        .append(true)
        .open(&idx_path)
        .unwrap()
        .write_all(&[0xaa; 17])
        .unwrap();

    let reader = PackedJournalStore::open_existing(temp.path()).unwrap();
    assert_eq!(reader.covered_through(), Some(2));
    assert_eq!(reader.verify_active_tail().unwrap(), 3);
    drop(reader);

    // Corrupt a committed byte in the active open tail (< segment_blocks, 0 sealed segments).
    let mut seg = std::fs::read(&seg_path).unwrap();
    seg[16] ^= 0x01;
    std::fs::write(&seg_path, &seg).unwrap();
    let reader = PackedJournalStore::open_existing(temp.path()).unwrap();
    assert_eq!(reader.sealed_segment_count(), 0);
    assert!(reader.verify_active_tail().is_err());
    assert!(reader.verify_quick().is_err());
}

#[test]
fn crash_at_active_tail_truncate_boundary_recovers_without_loss_and_preserves_inode() {
    use std::os::unix::fs::MetadataExt;

    let temp = tempfile::tempdir().unwrap();
    let mut writer = PackedJournalStore::open_with_segment_blocks(
        temp.path(),
        TEST_GENESIS,
        0,
        JournalMode::EventsOnly,
        16,
    )
    .unwrap();
    for h in 0..10 {
        writer
            .append_events_block(h, block_hash(h, 1), &sample_events(h, 1))
            .unwrap();
    }
    writer.commit().unwrap();
    let seg_path = temp.path().join("segments/seg-000000.bin");
    let inode_before = std::fs::metadata(&seg_path).unwrap().ino();
    let len_at_7 = {
        let b7 = writer.block_at(7).unwrap();
        b7.frame_offset + u64::from(b7.frame_len)
    };

    // Intra-segment rollback must truncate the active segment IN PLACE (same inode).
    writer.rollback_to(Some(7)).unwrap();
    let inode_after = std::fs::metadata(&seg_path).unwrap().ino();
    assert_eq!(
        inode_before, inode_after,
        "intra-segment rollback should truncate active tail in place"
    );
    assert_eq!(std::fs::metadata(&seg_path).unwrap().len(), len_at_7);

    // Simulate a crash right between atomic checkpoint.bin write and active-tail set_len():
    // re-append blocks 8..10 to the segment file and blocks.idx WITHOUT updating checkpoint.bin.
    let seg_bytes_extra = vec![0xab; 256];
    let idx_bytes_extra = vec![0xcd; 56 * 2];
    drop(writer);
    OpenOptions::new()
        .append(true)
        .open(&seg_path)
        .unwrap()
        .write_all(&seg_bytes_extra)
        .unwrap();
    OpenOptions::new()
        .append(true)
        .open(temp.path().join("blocks.idx"))
        .unwrap()
        .write_all(&idx_bytes_extra)
        .unwrap();

    // Concurrent read-only open before recovery sees exact committed prefix 0..=7.
    let ro = PackedJournalStore::open_existing(temp.path()).unwrap();
    assert_eq!(ro.covered_through(), Some(7));
    for h in 0..=7 {
        assert_eq!(ro.events_at(h).unwrap().unwrap(), sample_events(h, 1));
    }
    assert_eq!(ro.verify_active_tail().unwrap(), 8);
    drop(ro);

    // Reopening writable reconciles the truncate boundary in place (zero data loss, same inode)
    // and allows clean sealing across the segment boundary via fallback BLAKE3 hasher.
    let mut recovered =
        PackedJournalStore::open_existing_writable(temp.path(), JournalMode::EventsOnly).unwrap();
    assert_eq!(
        std::fs::metadata(&seg_path).unwrap().ino(),
        inode_before,
        "crash-boundary active-tail trim should truncate in place"
    );
    assert_eq!(std::fs::metadata(&seg_path).unwrap().len(), len_at_7);
    for h in 8..20 {
        recovered
            .append_events_block(h, block_hash(h, 2), &sample_events(h, 2))
            .unwrap();
    }
    recovered.commit().unwrap();
    let sealed = recovered.verify_sealed_segments().unwrap();
    assert_eq!(sealed.len(), 1);
    assert_eq!(recovered.height_by_hash(block_hash(10, 2)), Some(10));
    assert_eq!(recovered.height_by_hash(block_hash(99, 2)), None);
}

#[test]
fn rolling_blake3_seal_matches_independent_disk_verification() {
    let temp = tempfile::tempdir().unwrap();
    let mut writer = PackedJournalStore::open_with_segment_blocks(
        temp.path(),
        TEST_GENESIS,
        0,
        JournalMode::EventsOnly,
        8,
    )
    .unwrap();
    // Append 17 blocks continuously so segments 0 and 1 seal using the rolling BLAKE3 hasher.
    for h in 0..17 {
        writer
            .append_events_block(h, block_hash(h, 1), &sample_events(h, 1))
            .unwrap();
    }
    writer.commit().unwrap();
    let reports = writer.verify_sealed_segments().unwrap();
    assert_eq!(reports.len(), 2);
    assert_eq!(reports[0].first_height, 0);
    assert_eq!(reports[0].last_height, 7);
    assert_eq!(reports[1].first_height, 8);
    assert_eq!(reports[1].last_height, 15);
    assert_eq!(writer.height_by_hash(block_hash(12, 1)), Some(12));
}

#[test]
fn zeroed_and_empty_generation0_checkpoint_refuse_destructive_recovery() {
    let temp = tempfile::tempdir().unwrap();
    let mut writer = PackedJournalStore::open_with_segment_blocks(
        temp.path(),
        TEST_GENESIS,
        0,
        JournalMode::EventsOnly,
        4,
    )
    .unwrap();
    for h in 0..3 {
        writer
            .append_events_block(h, block_hash(h, 1), &sample_events(h, 1))
            .unwrap();
    }
    writer.commit().unwrap();
    drop(writer);

    let idx_before = std::fs::read(temp.path().join("blocks.idx")).unwrap();
    let seg_before = std::fs::read(temp.path().join("segments/seg-000000.bin")).unwrap();

    // Case 1: all-zero 32-byte checkpoint.bin must fail CRC32C check without touching data.
    std::fs::write(
        temp.path().join("checkpoint.bin"),
        [0u8; crate::journal::format::CHECKPOINT_RECORD_BYTES],
    )
    .unwrap();
    let err = PackedJournalStore::open(temp.path(), TEST_GENESIS, 0, JournalMode::EventsOnly)
        .err()
        .expect("all-zero checkpoint must fail");
    assert!(err.to_string().contains("CRC32C mismatch"));
    assert!(PackedJournalStore::open_existing(temp.path()).is_err());
    assert_eq!(
        std::fs::read(temp.path().join("blocks.idx")).unwrap(),
        idx_before
    );
    assert_eq!(
        std::fs::read(temp.path().join("segments/seg-000000.bin")).unwrap(),
        seg_before
    );

    // Case 2: valid-CRC empty generation-0 checkpoint overwritten onto populated journal
    // must also refuse destructive recovery.
    std::fs::write(
        temp.path().join("checkpoint.bin"),
        crate::journal::format::CheckpointRecord::default().encode(),
    )
    .unwrap();
    let err = PackedJournalStore::open(temp.path(), TEST_GENESIS, 0, JournalMode::EventsOnly)
        .err()
        .expect("empty generation-0 checkpoint with existing data must fail");
    assert!(err.to_string().contains("refusing destructive recovery"));
    assert!(PackedJournalStore::open_existing(temp.path()).is_err());
    assert_eq!(
        std::fs::read(temp.path().join("blocks.idx")).unwrap(),
        idx_before
    );
    assert_eq!(
        std::fs::read(temp.path().join("segments/seg-000000.bin")).unwrap(),
        seg_before
    );
}

#[test]
fn fallback_seal_after_restart_rejects_corrupted_unsealed_tail_frame() {
    let temp = tempfile::tempdir().unwrap();
    let mut writer = PackedJournalStore::open_with_segment_blocks(
        temp.path(),
        TEST_GENESIS,
        0,
        JournalMode::EventsOnly,
        4,
    )
    .unwrap();
    for h in 0..3 {
        writer
            .append_events_block(h, block_hash(h, 1), &sample_events(h, 1))
            .unwrap();
    }
    writer.commit().unwrap();
    let entry_1 = writer.block_at(1).unwrap();
    drop(writer);

    // Flip one bit inside block 1's unsealed frame on disk.
    let seg0_path = temp.path().join("segments/seg-000000.bin");
    let mut seg0_bytes = std::fs::read(&seg0_path).unwrap();
    let flip_pos = entry_1.frame_offset as usize + entry_1.frame_len as usize - 1;
    seg0_bytes[flip_pos] ^= 0x01;
    std::fs::write(&seg0_path, &seg0_bytes).unwrap();

    // Reopen mid-segment (tail_hasher = None, forcing the fallback disk-read seal path).
    let mut reopened = PackedJournalStore::open_with_segment_blocks(
        temp.path(),
        TEST_GENESIS,
        0,
        JournalMode::EventsOnly,
        4,
    )
    .unwrap();
    reopened
        .append_events_block(3, block_hash(3, 1), &sample_events(3, 1))
        .unwrap();

    // Appending block 4 triggers sealing segment 0, which MUST fail CRC verification
    // rather than baking the flipped bit into a valid BLAKE3 footer.
    let err = reopened
        .append_events_block(4, block_hash(4, 1), &sample_events(4, 1))
        .expect_err("fallback seal must reject corrupted frame");
    assert!(
        err.to_string().contains("CRC32C") || err.to_string().contains("invalid v5 block frame"),
        "unexpected fallback seal error: {err}"
    );
    let seg0_after = std::fs::read(&seg0_path).unwrap();
    assert!(
        !seg0_after.ends_with(&crate::journal::format::SEGMENT_FOOTER_MAGIC),
        "corrupted segment must not acquire a sealed footer"
    );
}

#[test]
fn verify_detects_blocks_idx_event_count_bit_flip_in_active_tail_and_sealed_segment() {
    let temp = tempfile::tempdir().unwrap();
    let mut writer = PackedJournalStore::open_with_segment_blocks(
        temp.path(),
        TEST_GENESIS,
        0,
        JournalMode::FullDetails,
        4,
    )
    .unwrap();
    for h in 0..6 {
        let records = vec![IndexedDisplayRecord::plain(0, sample_display(h, 1)).unwrap()];
        writer
            .append_details_block(h, block_hash(h, 1), &records)
            .unwrap();
    }
    writer.commit().unwrap();
    drop(writer);

    let idx_path = temp.path().join("blocks.idx");
    let orig_idx = std::fs::read(&idx_path).unwrap();

    // Flip 1 bit in event_count (bytes 48..52) of active-tail block 5.
    let mut tail_damaged = orig_idx.clone();
    tail_damaged[5 * crate::journal::format::BLOCK_INDEX_ENTRY_BYTES + 48] ^= 0x01;
    std::fs::write(&idx_path, &tail_damaged).unwrap();
    let reader = PackedJournalStore::open_existing(temp.path()).unwrap();
    let err = reader
        .verify_active_tail()
        .expect_err("verify_active_tail must catch FullDetails event_count corruption");
    assert!(err.to_string().contains("active tail event count mismatch"));
    drop(reader);

    // Flip 1 bit in event_count (bytes 48..52) of sealed-segment block 2.
    let mut sealed_damaged = orig_idx.clone();
    sealed_damaged[2 * crate::journal::format::BLOCK_INDEX_ENTRY_BYTES + 48] ^= 0x01;
    std::fs::write(&idx_path, &sealed_damaged).unwrap();
    let reader = PackedJournalStore::open_existing(temp.path()).unwrap();
    let err = reader
        .verify_sealed_segments()
        .expect_err("verify_sealed_segments must catch blocks.idx event_count corruption");
    assert!(err
        .to_string()
        .contains("blocks.idx BLAKE3 digest mismatch"));
    drop(reader);

    // Flip 1 bit in record_count (bytes 52..56) of sealed-segment block 2.
    let mut rec_damaged = orig_idx;
    rec_damaged[2 * crate::journal::format::BLOCK_INDEX_ENTRY_BYTES + 52] ^= 0x01;
    std::fs::write(&idx_path, &rec_damaged).unwrap();
    let reader = PackedJournalStore::open_existing(temp.path()).unwrap();
    let err = reader
        .verify_sealed_segments()
        .expect_err("verify_sealed_segments must catch blocks.idx record_count corruption");
    assert!(err
        .to_string()
        .contains("blocks.idx BLAKE3 digest mismatch"));
}

#[test]
fn first_batch_crash_before_commit_recovers_cleanly_and_allows_concurrent_reader() {
    let temp = tempfile::tempdir().unwrap();
    let mut writer = PackedJournalStore::open_with_segment_blocks(
        temp.path(),
        TEST_GENESIS,
        0,
        JournalMode::EventsOnly,
        4,
    )
    .unwrap();
    // Append uncommitted blocks before the very first commit (creating seg-000000.bin).
    for h in 0..3 {
        writer
            .append_events_block(h, block_hash(h, 1), &sample_events(h, 1))
            .unwrap();
    }
    assert!(temp.path().join("segments/seg-000000.bin").exists());

    // A concurrent lock-free reader MUST open cleanly and observe 0 committed blocks.
    let reader = PackedJournalStore::open_existing(temp.path()).unwrap();
    assert_eq!(reader.covered_through(), None);
    assert_eq!(reader.blocks_covered(), 0);
    drop(reader);

    // Simulate a crash mid-first-commit after flushing blocks.idx bytes before checkpoint update.
    drop(writer);
    std::fs::write(
        temp.path().join("blocks.idx"),
        vec![0x55u8; crate::journal::format::BLOCK_INDEX_ENTRY_BYTES * 2],
    )
    .unwrap();

    // Reopening writable MUST recover cleanly back to empty and accept new commits.
    let mut recovered = PackedJournalStore::open_with_segment_blocks(
        temp.path(),
        TEST_GENESIS,
        0,
        JournalMode::EventsOnly,
        4,
    )
    .unwrap();
    assert_eq!(recovered.covered_through(), None);
    assert_eq!(
        std::fs::metadata(temp.path().join("blocks.idx"))
            .unwrap()
            .len(),
        0
    );
    assert!(!temp.path().join("segments/seg-000000.bin").exists());

    recovered
        .append_events_block(0, block_hash(0, 2), &sample_events(0, 2))
        .unwrap();
    recovered.commit().unwrap();
    assert_eq!(recovered.covered_through(), Some(0));
}

#[test]
fn fallback_seal_rejects_corrupted_blocks_idx_event_count_and_events_only_nonzero_record_count() {
    let temp = tempfile::tempdir().unwrap();
    let mut writer = PackedJournalStore::open_with_segment_blocks(
        temp.path(),
        TEST_GENESIS,
        0,
        JournalMode::FullDetails,
        4,
    )
    .unwrap();
    for h in 0..3 {
        let records = vec![IndexedDisplayRecord::plain(0, sample_display(h, 1)).unwrap()];
        writer
            .append_details_block(h, block_hash(h, 1), &records)
            .unwrap();
    }
    writer.commit().unwrap();
    drop(writer);

    // Corrupt event_count in blocks.idx for committed unsealed block 1.
    let idx_path = temp.path().join("blocks.idx");
    let mut idx_bytes = std::fs::read(&idx_path).unwrap();
    idx_bytes[crate::journal::format::BLOCK_INDEX_ENTRY_BYTES + 48] ^= 0x01;
    std::fs::write(&idx_path, &idx_bytes).unwrap();

    // Reopen mid-segment and append past the segment boundary to trigger fallback sealing.
    let mut reopened = PackedJournalStore::open_with_segment_blocks(
        temp.path(),
        TEST_GENESIS,
        0,
        JournalMode::FullDetails,
        4,
    )
    .unwrap();
    let r3 = vec![IndexedDisplayRecord::plain(0, sample_display(3, 1)).unwrap()];
    reopened
        .append_details_block(3, block_hash(3, 1), &r3)
        .unwrap();
    let r4 = vec![IndexedDisplayRecord::plain(0, sample_display(4, 1)).unwrap()];
    let err = reopened
        .append_details_block(4, block_hash(4, 1), &r4)
        .expect_err("fallback seal must reject corrupted blocks.idx event_count");
    assert!(err.to_string().contains("event count disagrees"));

    // Also verify EventsOnly rejects nonzero record_count in blocks.idx on open.
    let ev_temp = tempfile::tempdir().unwrap();
    let mut ev_writer = PackedJournalStore::open_with_segment_blocks(
        ev_temp.path(),
        TEST_GENESIS,
        0,
        JournalMode::EventsOnly,
        4,
    )
    .unwrap();
    ev_writer
        .append_events_block(0, block_hash(0, 1), &sample_events(0, 1))
        .unwrap();
    ev_writer.commit().unwrap();
    drop(ev_writer);

    let ev_idx_path = ev_temp.path().join("blocks.idx");
    let mut ev_idx = std::fs::read(&ev_idx_path).unwrap();
    ev_idx[52] = 1;
    std::fs::write(&ev_idx_path, &ev_idx).unwrap();
    let err = PackedJournalStore::open_existing(ev_temp.path())
        .err()
        .expect("EventsOnly must reject nonzero record_count in blocks.idx");
    assert!(err.to_string().contains("nonzero record_count"));
}

#[test]
fn rollback_into_sealed_segment_verifies_destination_before_mutating_checkpoint_or_files() {
    let temp = tempfile::tempdir().unwrap();
    let mut writer = PackedJournalStore::open_with_segment_blocks(
        temp.path(),
        TEST_GENESIS,
        0,
        JournalMode::EventsOnly,
        4,
    )
    .unwrap();
    for h in 0..6 {
        writer
            .append_events_block(h, block_hash(h, 1), &sample_events(h, 1))
            .unwrap();
    }
    writer.commit().unwrap();
    drop(writer);

    // Corrupt frame_len (bytes 44..48) of the last block (height 3) in sealed segment 0.
    // Because segment 1 starts at offset 0, index continuity alone does not catch this.
    let idx_path = temp.path().join("blocks.idx");
    let mut idx_bytes = std::fs::read(&idx_path).unwrap();
    let len_off = 3 * crate::journal::format::BLOCK_INDEX_ENTRY_BYTES + 44;
    let orig_len = u32::from_le_bytes(idx_bytes[len_off..len_off + 4].try_into().unwrap());
    idx_bytes[len_off..len_off + 4].copy_from_slice(&(orig_len - 1).to_le_bytes());
    std::fs::write(&idx_path, &idx_bytes).unwrap();

    let cp_before = std::fs::read(temp.path().join("checkpoint.bin")).unwrap();
    let seg0_before = std::fs::read(temp.path().join("segments/seg-000000.bin")).unwrap();
    let seg1_before = std::fs::read(temp.path().join("segments/seg-000001.bin")).unwrap();

    let mut reopened = PackedJournalStore::open_with_segment_blocks(
        temp.path(),
        TEST_GENESIS,
        0,
        JournalMode::EventsOnly,
        4,
    )
    .unwrap();
    let err = reopened
        .rollback_to(Some(3))
        .expect_err("rollback into sealed segment with corrupted blocks.idx must fail");
    assert!(
        err.to_string().contains("footer offset")
            || err
                .to_string()
                .contains("blocks.idx BLAKE3 digest mismatch"),
        "unexpected rollback error: {err}"
    );
    assert_eq!(
        std::fs::read(temp.path().join("checkpoint.bin")).unwrap(),
        cp_before,
        "checkpoint must remain untouched when rollback verification fails"
    );
    assert_eq!(
        std::fs::read(temp.path().join("segments/seg-000000.bin")).unwrap(),
        seg0_before
    );
    assert_eq!(
        std::fs::read(temp.path().join("segments/seg-000001.bin")).unwrap(),
        seg1_before
    );
}
