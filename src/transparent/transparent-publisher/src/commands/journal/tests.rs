use super::*;
use crate::ingest::extract::index;
use std::{fs, io::Write};
use tempfile::{tempdir, TempDir};
use zakura_pir_protocol::transparent::filter::BlockHash;
use zakura_server_chain::transparent::{Fee, Input, Output, TransparentTransaction};

// EventStore at 2afc7784 wrote each fixture in one commit, from the extraction
// of that revision. In v3-fixture.json and v3-oversized-fixture.json the first
// transaction with transparent activity has block index 2, and block 2 is empty.
// The oversized fixture's output script has 10,001 bytes, so v3 kept its event
// in the sidecar. v3-eventless-fixture.json holds `eventless_block()`.
fn fixture(details: bool) -> TempDir {
    load(include_str!("../v3-fixture.json"), details)
}

fn load(json: &str, details: bool) -> TempDir {
    let dir = tempdir().unwrap();
    let files: BTreeMap<String, String> = serde_json::from_str(json).unwrap();
    for (name, bytes) in files {
        if !details && name.starts_with(V2X_DIR) {
            continue;
        }
        let path = dir.path().join(name);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, hex::decode(bytes).unwrap()).unwrap();
    }
    if !details {
        fs::create_dir_all(dir.path().join("display-v1")).unwrap();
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
        assert_matches_fresh_extraction(out.path(), transaction(), details);
    }
}

fn assert_matches_fresh_extraction(out: &Path, first: TransparentTransaction, details: bool) {
    let fresh = tempdir().unwrap();
    let mut store = EventStore::open(
        fresh.path(),
        &hash::display(&Network::Mainnet.genesis_hash()),
        1,
    )
    .unwrap();
    for (height, txs) in [(1, vec![first]), (2, vec![])] {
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
            fs::read(out.join(name)).unwrap()
        );
    }
    if details {
        for entry in fs::read_dir(fresh.path().join(V2X_DIR)).unwrap() {
            let entry = entry.unwrap();
            assert_eq!(
                fs::read(entry.path()).unwrap(),
                fs::read(out.join(V2X_DIR).join(entry.file_name())).unwrap()
            );
        }
    }
}

#[tokio::test]
async fn oversized_v3_event_converts_to_the_fresh_v4_bytes() {
    let old = load(include_str!("../v3-oversized-fixture.json"), true);
    let out = tempdir().unwrap();
    upgrade(old.path(), out.path(), Network::Mainnet, None, true, None)
        .await
        .unwrap();
    diff(old.path(), Some(out.path()), true, None, None).unwrap();
    let mut first = transaction();
    first.outputs[0].script = vec![0x51; 10_001];
    assert_matches_fresh_extraction(out.path(), first, true);
}

/// A coinbase, a shielded-only transaction, then an OP_RETURN-only
/// transaction funded from Ironwood. Its record has no event.
#[cfg(feature = "fixtures")]
fn eventless_block() -> String {
    use zakura_server_chain::testing as chain;
    let mut p2pkh = vec![0x76, 0xa9, 0x14];
    p2pkh.extend([1; 20]);
    p2pkh.extend([0x88, 0xac]);
    let transactions = [
        chain::coinbase(1, &[(5, p2pkh.as_slice())]),
        chain::Mixed::new(vec![], &[], 1).build(),
        chain::V7Tx {
            inputs: vec![],
            outputs: vec![(0, vec![0x6a, 0x02, 0xbe, 0xef])],
            pq_inputs: vec![],
            pq_outputs: vec![],
            fee: 1,
            nsm_burn: 0,
            ironwood: Some(1),
        }
        .build(),
    ];
    chain::block(&transactions, 0).0
}

#[cfg(feature = "fixtures")]
#[tokio::test(flavor = "multi_thread")]
async fn the_node_fills_a_position_that_no_event_gives() {
    use axum::{extract::State, routing::post, Json, Router};
    use std::sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    };
    type Node = Arc<(String, AtomicU64)>;
    async fn rpc(
        State(node): State<Node>,
        Json(request): Json<serde_json::Value>,
    ) -> Json<serde_json::Value> {
        assert_eq!(request["method"], "getblock");
        assert_eq!(request["params"][0], "1");
        node.1.fetch_add(1, Ordering::Relaxed);
        Json(serde_json::json!({"id": request["id"], "result": node.0, "error": null}))
    }

    let old = load(include_str!("../v3-eventless-fixture.json"), true);
    let offline = tempdir().unwrap();
    let report = upgrade(
        old.path(),
        offline.path(),
        Network::Mainnet,
        None,
        true,
        None,
    )
    .await
    .unwrap();
    assert_eq!(report["counts"]["missing_indices"], 1);
    assert_eq!(report["counts"]["node_blocks"], 0);
    assert!(!offline.path().join("display-index").exists());

    let node: Node = Arc::new((eventless_block(), AtomicU64::new(0)));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let app = Router::new().route("/", post(rpc)).with_state(node.clone());
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let root = tempdir().unwrap();
    let cookie = root.path().join("cookie");
    fs::write(&cookie, "fixture:fixture").unwrap();
    let client = zakura::connect(format!("http://{address}"), &cookie).unwrap();
    let out = root.path().join("v4");
    let report = upgrade(
        old.path(),
        &out,
        Network::Mainnet,
        None,
        true,
        Some(&client),
    )
    .await
    .unwrap();
    assert_eq!(report["counts"]["missing_indices"], 0);
    assert_eq!(report["counts"]["node_blocks"], 1);
    assert_eq!(node.1.load(Ordering::Relaxed), 1);
    let block = Snapshot::open(&out).unwrap().block(1).unwrap();
    assert_eq!(block.transaction_indices, [Some(0), Some(2)]);
    diff(old.path(), Some(&out), true, None, None).unwrap();

    // Reuse the completed offline conversion. A no-op retry must report
    // the old gap. An online retry repairs it exactly once.
    let before = fs::read_dir(offline.path())
        .unwrap()
        .filter_map(|e| {
            let path = e.unwrap().path();
            path.is_file()
                .then(|| (path.clone(), fs::read(path).unwrap()))
        })
        .collect::<Vec<_>>();
    let retry = upgrade(
        old.path(),
        offline.path(),
        Network::Mainnet,
        None,
        true,
        None,
    )
    .await
    .unwrap();
    assert_eq!(retry["counts"]["missing_indices"], 1);
    for expected in [1, 0] {
        let resumed = upgrade(
            old.path(),
            offline.path(),
            Network::Mainnet,
            None,
            true,
            Some(&client),
        )
        .await
        .unwrap();
        assert_eq!(resumed["appended_blocks"], 0);
        assert_eq!(resumed["repaired_blocks"], expected);
        assert_eq!(resumed["counts"]["node_blocks"], expected);
        assert_eq!(resumed["counts"]["missing_indices"], 0);
        assert_eq!(node.1.load(Ordering::Relaxed), 2);
        let checked = diff(offline.path(), None, true, None, None).unwrap();
        assert_eq!(checked["counts"]["missing_indices"], 0);
    }
    for (path, data) in before {
        assert_eq!(fs::read(path).unwrap(), data);
    }
    server.abort();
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
    fs::remove_dir_all(old.path().join("display-v1")).unwrap();
    assert!(
        upgrade(old.path(), &out, Network::Mainnet, None, false, None)
            .await
            .unwrap_err()
            .to_string()
            .contains("missing History sidecars")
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

#[tokio::test]
async fn history_conversion_keeps_oversized_events_from_v1_sidecars() {
    use sha2::{Digest, Sha256};
    use zakura_pir_protocol::transparent::events::{
        encode_varint, ReceiveEvent, TransparentEvent, Txid,
    };
    use zakura_pir_protocol::transparent::filter::ScriptBytes;

    let old = tempdir().unwrap();
    let genesis = "00040fe8ec8471911baa1db1266ea15dd06b4a8a5c453883c000b031973dce08";
    fs::write(
        old.path().join("meta.json"),
        format!(r#"{{"version":3,"genesis_hash":"{genesis}","start_height":1}}"#),
    )
    .unwrap();
    let hash = BlockHash::from_internal_bytes([1; 32]);
    let script = ScriptBytes::new(vec![0x51; 20_000]);
    let event = TransparentEvent::Receive(ReceiveEvent {
        metadata: None,
        height: 1,
        txid: Txid([9; 32]),
        transaction_index: 0,
        output_index: 0,
        value: 5_000,
        coinbase: false,
        pq: false,
    });
    fs::write(old.path().join("events.bin"), []).unwrap();
    let mut blocks = Vec::new();
    blocks.extend(hash.internal_bytes());
    blocks.extend(0u64.to_le_bytes());
    blocks.extend(0u64.to_le_bytes());
    fs::write(old.path().join("blocks.bin"), &blocks).unwrap();
    let mut checkpoint = Vec::new();
    checkpoint.extend(0u64.to_le_bytes());
    checkpoint.extend((blocks.len() as u64).to_le_bytes());
    fs::write(old.path().join("checkpoint.bin"), checkpoint).unwrap();
    let sidecar_dir = old.path().join("display-v1");
    fs::create_dir_all(&sidecar_dir).unwrap();
    let mut bytes = b"TPIRTX01".to_vec();
    bytes.extend(hash.internal_bytes());
    bytes.extend(0u32.to_le_bytes());
    encode_varint(1, &mut bytes);
    encode_varint(script.as_slice().len() as u64, &mut bytes);
    bytes.extend(script.as_slice());
    let raw = event.to_bytes().unwrap();
    encode_varint(raw.len() as u64, &mut bytes);
    bytes.extend(raw);
    bytes.extend(Sha256::digest(&bytes));
    fs::write(
        sidecar_dir.join(format!("{}.bin", hash.to_display_hex())),
        bytes,
    )
    .unwrap();

    let kept = tempdir().unwrap();
    upgrade(old.path(), kept.path(), Network::Mainnet, None, false, None)
        .await
        .unwrap();
    let kept_events = Snapshot::open(kept.path())
        .unwrap()
        .block(1)
        .unwrap()
        .events;
    assert_eq!(kept_events.len(), 1);
    assert_eq!(kept_events[0].1, event);
    diff(old.path(), Some(kept.path()), false, None, None).unwrap();

    fs::remove_dir_all(&sidecar_dir).unwrap();
    let lost = tempdir().unwrap();
    let err = upgrade(old.path(), lost.path(), Network::Mainnet, None, false, None)
        .await
        .unwrap_err();
    assert!(err.to_string().contains("missing History sidecars"));
    assert!(!lost.path().join("meta.json").exists());
}
