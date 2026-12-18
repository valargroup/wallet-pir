use super::*;
use crate::ingest::extract::index;
use std::{fs, io::Write};
use tempfile::{tempdir, TempDir};
use zakura_pir_protocol::transparent::filter::BlockHash;
use zakura_server_chain::transparent::{Fee, Input, Output, TransparentTransaction};

// EventStore at 2afc7784 wrote the two blocks in one commit. The first
// transaction with transparent activity has block index 2. Block 2 is empty.
fn fixture(details: bool) -> TempDir {
    let dir = tempdir().unwrap();
    let files: BTreeMap<String, String> =
        serde_json::from_str(include_str!("../v3-fixture.json")).unwrap();
    for (name, bytes) in files {
        if !details && name.starts_with(V2X_DIR) {
            continue;
        }
        let path = dir.path().join(name);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, hex::decode(bytes).unwrap()).unwrap();
    }
    dir
}

fn transaction() -> TransparentTransaction {
    TransparentTransaction {
        txid: [1; 32],
        transaction_index: 2,
        coinbase: false,
        fee: Fee::Exact(3),
        nsm_burn: 0,
        transparent_input_count: 1,
        has_shielded_components: false,
        outputs: vec![Output {
            value: 7,
            script: vec![0x51],
        }],
        inputs: vec![Input {
            input_index: 0,
            prevout_txid: [8; 32],
            prevout_index: 4,
            spent: Output {
                value: 10,
                script: vec![0x53],
            },
        }],
        pq_outputs: vec![],
        pq_inputs: vec![],
    }
}

#[tokio::test]
async fn v3_conversion_matches_fresh_extraction_byte_for_byte() {
    for details in [false, true] {
        let old = fixture(details);
        let out = tempdir().unwrap();
        let fresh = tempdir().unwrap();
        assert!(EventStore::open_existing(old.path()).is_err());
        let report = upgrade(
            old.path(),
            out.path(),
            Network::Mainnet,
            None,
            details,
            None,
        )
        .await
        .unwrap();
        assert_eq!(report["counts"]["node_blocks"], 0);
        assert!(!old.path().join("writer.lock").exists());
        diff(old.path(), Some(out.path()), details, None, None).unwrap();
        let mut store = EventStore::open(
            fresh.path(),
            &hash::display(&Network::Mainnet.genesis_hash()),
            1,
        )
        .unwrap();
        for (height, txs) in [(1, vec![transaction()]), (2, vec![])] {
            let b = index(&txs, height, details).unwrap();
            let hash = BlockHash::from_internal_bytes([height as u8; 32]);
            if details {
                store
                    .append_indexed_block(
                        height.into(),
                        hash,
                        &b.events,
                        &b.display,
                        &b.transaction_indices,
                    )
                    .unwrap();
            } else {
                store.append_block(height.into(), hash, &b.events).unwrap();
            }
        }
        store.commit().unwrap();
        for name in ["blocks.bin", "events.bin", "checkpoint.bin", "meta.json"] {
            assert_eq!(
                fs::read(fresh.path().join(name)).unwrap(),
                fs::read(out.path().join(name)).unwrap()
            );
        }
        if details {
            for entry in fs::read_dir(fresh.path().join(V2X_DIR)).unwrap() {
                let entry = entry.unwrap();
                assert_eq!(
                    fs::read(entry.path()).unwrap(),
                    fs::read(out.path().join(V2X_DIR).join(entry.file_name())).unwrap()
                );
            }
        }
    }
}

#[tokio::test]
async fn resume_discards_partial_writes_and_refuses_a_changed_prefix() {
    let old = fixture(true);
    let out = tempdir().unwrap();
    upgrade(
        old.path(),
        out.path(),
        Network::Mainnet,
        Some(1),
        true,
        None,
    )
    .await
    .unwrap();
    assert!(diff(old.path(), Some(out.path()), false, None, None).is_err());
    for name in ["events.bin", "blocks.bin"] {
        fs::OpenOptions::new()
            .append(true)
            .open(out.path().join(name))
            .unwrap()
            .write_all(&[7; 9])
            .unwrap();
    }
    let report = upgrade(old.path(), out.path(), Network::Mainnet, None, true, None)
        .await
        .unwrap();
    assert_eq!(report["resume_height"], 2);
    diff(old.path(), Some(out.path()), true, None, None).unwrap();
    fs::OpenOptions::new()
        .write(true)
        .open(old.path().join("blocks.bin"))
        .unwrap()
        .write_all(&[9; 32])
        .unwrap();
    assert!(
        upgrade(old.path(), out.path(), Network::Mainnet, None, true, None)
            .await
            .is_err()
    );
}

#[tokio::test]
async fn refuse_activation_network_and_missing_details_before_creating_output() {
    let old = fixture(false);
    let dest = tempdir().unwrap();
    let out = dest.path().join("new");
    let err = upgrade(
        old.path(),
        &out,
        Network::Mainnet,
        Some(3_685_000),
        false,
        None,
    )
    .await
    .unwrap_err();
    assert!(err.to_string().contains("3684999"));
    assert!(
        upgrade(old.path(), &out, Network::Testnet, None, false, None)
            .await
            .is_err()
    );
    assert!(
        upgrade(old.path(), &out, Network::Mainnet, None, true, None)
            .await
            .is_err()
    );
    assert!(!out.exists());
}

#[test]
fn position_for_an_eventless_transaction_survives_restart() {
    let dir = tempdir().unwrap();
    let mut tx = transaction();
    tx.inputs.clear();
    tx.transparent_input_count = 0;
    tx.has_shielded_components = true;
    tx.outputs[0].script = vec![0x6a];
    let b = index(&[tx], 1, true).unwrap();
    assert!(b.events.is_empty());
    let hash = BlockHash::from_internal_bytes([4; 32]);
    let mut store = EventStore::open(dir.path(), "test", 1).unwrap();
    store
        .append_indexed_block(1, hash, &b.events, &b.display, &b.transaction_indices)
        .unwrap();
    store.commit().unwrap();
    drop(store);
    let snapshot = Snapshot::open(dir.path()).unwrap();
    let block = snapshot.block(1).unwrap();
    assert_eq!(block.transaction_indices, [Some(2)]);
    verify_events(&block, 1).unwrap();
    let path = dir
        .path()
        .join("display-index")
        .join(format!("{}.bin", hash.to_display_hex()));
    fs::write(path, [0; 34]).unwrap();
    assert!(snapshot.block(1).is_err());
}

#[tokio::test]
async fn conversion_refuses_overlapping_directories_and_incomplete_sidecars() {
    let old = fixture(true);
    let nested = old.path().join("output");
    assert!(
        upgrade(old.path(), &nested, Network::Mainnet, None, true, None)
            .await
            .is_err()
    );
    assert!(!nested.exists());
    let out = tempdir().unwrap();
    let sidecar = old
        .path()
        .join(V2X_DIR)
        .join(format!("{}.bin", "02".repeat(32)));
    fs::write(&sidecar, [1, 2, 3]).unwrap();
    assert!(
        upgrade(old.path(), out.path(), Network::Mainnet, None, true, None)
            .await
            .is_err()
    );
    assert_eq!(
        EventStore::open_existing(out.path())
            .unwrap()
            .blocks_covered(),
        0
    );
    assert!(check(old.path(), true)
        .unwrap_err()
        .to_string()
        .contains("convert-transparent-journal.yml"));
}
