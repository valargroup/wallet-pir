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
async fn v4_to_v5_upgrade_and_diff_preserve_events_display_and_eventless_indices() {
    let genesis = hash::display(&Network::Mainnet.genesis_hash());
    for details in [false, true] {
        let v4_dir = tempdir().unwrap();
        let mut v4 = EventStore::open(v4_dir.path(), &genesis, 1).unwrap();

        let regular = transaction();
        let mut eventless = transaction();
        eventless.txid = [9; 32];
        eventless.transaction_index = 5;
        eventless.inputs.clear();
        eventless.transparent_input_count = 0;
        eventless.has_shielded_components = true;
        eventless.outputs[0].script = vec![0x6a, 0x02, 0xbe, 0xef];

        for (height, txs) in [(1u64, vec![regular, eventless]), (2u64, vec![])] {
            let built = index(&txs, height as u32, details).unwrap();
            let bhash = BlockHash::from_internal_bytes([height as u8; 32]);
            if details {
                v4.append_indexed_block(
                    height,
                    bhash,
                    &built.events,
                    &built.display,
                    &built.transaction_indices,
                )
                .unwrap();
            } else {
                v4.append_block(height, bhash, &built.events).unwrap();
            }
        }
        v4.commit().unwrap();
        drop(v4);

        let v5_dir = tempdir().unwrap();
        let report = upgrade(
            v4_dir.path(),
            v5_dir.path(),
            Network::Mainnet,
            None,
            details,
            None,
        )
        .await
        .unwrap();
        assert_eq!(report["source_version"], 4);
        assert_eq!(report["store_version"], 5);
        assert_eq!(report["counts"]["missing_indices"], 0);
        assert!(!v5_dir.path().join("display-v2x").exists());
        assert!(!v5_dir.path().join("display-index").exists());

        let diff_report = diff(v4_dir.path(), Some(v5_dir.path()), details, None, None).unwrap();
        assert_eq!(report["stream_sha256"], diff_report["right_stream_sha256"]);
        assert_eq!(
            diff_report["stream_sha256"],
            diff_report["right_stream_sha256"]
        );
        assert_eq!(
            diff_report["content_sha256"],
            diff_report["right_content_sha256"]
        );
        assert_eq!(diff_report["right_counts"]["missing_indices"], 0);

        // PR6 live deploy preflight (`check`) strictly requires v5 and refuses v4.
        assert!(check(v4_dir.path(), details).is_err());

        let check_report = check(v5_dir.path(), details).unwrap();
        assert_eq!(check_report["store_version"], 5);
        assert_eq!(check_report["covered_through"], 2);
        assert_eq!(check_report["verified_tail_blocks"], 2);
        assert!(check(v5_dir.path(), !details).is_err());

        // Resuming an already-complete v4→v5 upgrade verifies the prefix and appends 0 blocks.
        let resumed = upgrade(
            v4_dir.path(),
            v5_dir.path(),
            Network::Mainnet,
            None,
            details,
            None,
        )
        .await
        .unwrap();
        assert_eq!(resumed["appended_blocks"], 0);
    }
}

#[tokio::test]
async fn v4_to_v5_full_details_refuses_unresolved_missing_index_offline() {
    let old = load(include_str!("../v3-eventless-fixture.json"), true);
    let v4_dir = tempdir().unwrap();
    // Convert v3 -> v4 offline so the v4 journal lacks a display-index file for the eventless tx.
    let v4_report = upgrade(
        old.path(),
        v4_dir.path(),
        Network::Mainnet,
        None,
        true,
        None,
    )
    .await
    .unwrap();
    assert_eq!(v4_report["counts"]["missing_indices"], 1);

    let v5_dir = tempdir().unwrap();
    let err = upgrade(
        v4_dir.path(),
        v5_dir.path(),
        Network::Mainnet,
        None,
        true,
        None,
    )
    .await
    .unwrap_err();
    assert!(
        err.to_string().contains("complete transaction indices"),
        "unexpected error: {err}"
    );
}

#[cfg(feature = "fixtures")]
#[tokio::test(flavor = "multi_thread")]
async fn v4_to_v5_node_filled_upgrade_stream_sha256_matches_diff_right_stream_sha256() {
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
        node.1.fetch_add(1, Ordering::Relaxed);
        Json(serde_json::json!({"id": request["id"], "result": node.0, "error": null}))
    }

    let old = load(include_str!("../v3-eventless-fixture.json"), true);
    let v4_dir = tempdir().unwrap();
    let v4_report = upgrade(
        old.path(),
        v4_dir.path(),
        Network::Mainnet,
        None,
        true,
        None,
    )
    .await
    .unwrap();
    assert_eq!(v4_report["counts"]["missing_indices"], 1);

    let node: Node = Arc::new((eventless_block(), AtomicU64::new(0)));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let app = Router::new().route("/", post(rpc)).with_state(node.clone());
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let cookie_dir = tempdir().unwrap();
    let cookie = cookie_dir.path().join("cookie");
    fs::write(&cookie, "fixture:fixture").unwrap();
    let client = zakura::connect(format!("http://{address}"), &cookie).unwrap();

    let v5_filled = tempdir().unwrap();
    let upgrade_report = upgrade(
        v4_dir.path(),
        v5_filled.path(),
        Network::Mainnet,
        None,
        true,
        Some(&client),
    )
    .await
    .unwrap();
    assert_eq!(upgrade_report["source_version"], 4);
    assert_eq!(upgrade_report["store_version"], 5);
    assert_eq!(upgrade_report["counts"]["missing_indices"], 0);
    assert_eq!(upgrade_report["counts"]["node_blocks"], 1);
    assert_eq!(node.1.load(Ordering::Relaxed), 1);

    let diff_report = diff(v4_dir.path(), Some(v5_filled.path()), true, None, None).unwrap();
    assert_eq!(diff_report["counts"]["missing_indices"], 1);
    assert_eq!(diff_report["right_counts"]["missing_indices"], 0);
    assert_eq!(
        diff_report["content_sha256"],
        diff_report["right_content_sha256"]
    );
    assert_eq!(
        upgrade_report["stream_sha256"],
        diff_report["right_stream_sha256"]
    );
    server.abort();
}

#[tokio::test]
async fn v4_and_v5_produce_byte_for_byte_identical_history_and_details_publications() {
    use crate::history::publication::{publish, DirectoryChoice, PublishOptions};
    use crate::tx_detail::publisher::{bootstrap, DisplayRoot};
    use zakura_pir_publisher::transparent::display::DisplaySealParams;
    use zakura_pir_publisher::transparent::filter::RANGE_PROFILE_V2;

    let genesis = hash::display(&Network::Mainnet.genesis_hash());
    let v4_dir = tempdir().unwrap();
    let mut v4 = EventStore::open(v4_dir.path(), &genesis, 0).unwrap();

    for height in 0u64..=4 {
        let mut tx = transaction();
        tx.txid = [height as u8 + 10; 32];
        tx.transaction_index = 1;
        if height == 3 {
            // Mix a post-quantum transparent output + spend alongside legacy outputs
            // so v4->v5 migration parity covers both legacy and PQ key domains.
            tx.pq_outputs
                .push(zakura_server_chain::transparent::PqOutput {
                    outpoint_index: 1,
                    value: 25,
                    format: 0,
                    scheme: 1,
                    commitment: [0xaa; 32],
                });
            tx.pq_inputs
                .push(zakura_server_chain::transparent::PqInput {
                    pq_input_index: 0,
                    prevout_txid: [0x99; 32],
                    prevout_index: 0,
                    spent: zakura_server_chain::transparent::PqOutput {
                        outpoint_index: 0,
                        value: 25,
                        format: 0,
                        scheme: 1,
                        commitment: [0xbb; 32],
                    },
                });
            tx.transparent_input_count = 2;
        }
        let txs = if height == 0 { vec![] } else { vec![tx] };
        let built = index(&txs, height as u32, true).unwrap();
        let bhash = if height == 0 {
            BlockHash::from_internal_bytes(Network::Mainnet.genesis_hash())
        } else {
            BlockHash::from_internal_bytes([height as u8 + 1; 32])
        };
        v4.append_indexed_block(
            height,
            bhash,
            &built.events,
            &built.display,
            &built.transaction_indices,
        )
        .unwrap();
    }
    v4.commit().unwrap();
    drop(v4);

    let v5_dir = tempdir().unwrap();
    upgrade(
        v4_dir.path(),
        v5_dir.path(),
        Network::Mainnet,
        None,
        true,
        None,
    )
    .await
    .unwrap();

    let v4_store = EventStore::open_existing(v4_dir.path()).unwrap();
    let v5_store = PackedJournalStore::open_existing(v5_dir.path()).unwrap();

    // 1. History publication byte-for-byte parity (live publish rejects v4 directly,
    // so wrap the legacy v4 view to prove identical shard output bytes against v5).
    struct LegacyV4ParityView<'a>(&'a EventStore);
    impl crate::ingest::journal::EventJournal for LegacyV4ParityView<'_> {
        fn journal_version(&self) -> u16 {
            V5_STORE_VERSION
        }
        fn genesis_hash(&self) -> &str {
            self.0.genesis_hash()
        }
        fn start_height(&self) -> u64 {
            self.0.start_height()
        }
        fn covered_through(&self) -> Option<u64> {
            self.0.covered_through()
        }
        fn events_stored(&self) -> u64 {
            self.0.events_stored()
        }
        fn block_at(&self, height: u64) -> Option<transparent_shared::journal::events::BlockEntry> {
            self.0.block_at(height)
        }
        fn events_at(
            &self,
            height: u64,
        ) -> Result<
            Option<
                Vec<(
                    zakura_pir_publisher::transparent::filter::LookupKey,
                    zakura_pir_protocol::transparent::events::TransparentEvent,
                )>,
            >,
            transparent_shared::journal::events::EventStoreError,
        > {
            self.0.events_at(height)
        }
    }

    let hist_v4 = tempdir().unwrap();
    let hist_v5 = tempdir().unwrap();
    let zero = BlockHash::from_internal_bytes([0; 32]);
    let opts = |output: &Path| PublishOptions {
        data_dir: PathBuf::new(),
        output: output.to_path_buf(),
        previous: None,
        recent_geometry: "decoupled-2k-8k".into(),
        archive_geometry: Some("decoupled-32k-32k".into()),
        recent_from: Some(1),
        zakura_rpc_url: String::new(),
        zakura_cookie: PathBuf::new(),
        through: None,
        record: None,
        source_sha: None,
        directory_choice: DirectoryChoice::All,
        range_profile: RANGE_PROFILE_V2.name.to_string(),
    };
    assert!(publish(&opts(hist_v4.path()), &v4_store, zero).is_err());
    let map_v4 = publish(&opts(hist_v4.path()), &LegacyV4ParityView(&v4_store), zero).unwrap();
    let map_v5 = publish(&opts(hist_v5.path()), &v5_store, zero).unwrap();
    assert_eq!(map_v4, map_v5);
    assert_eq!(
        fs::read(hist_v4.path().join("shards.json")).unwrap(),
        fs::read(hist_v5.path().join("shards.json")).unwrap()
    );

    // 2. Details publication byte-for-byte parity.
    let det_v4 = tempdir().unwrap();
    let det_v5 = tempdir().unwrap();
    let layout = DisplayRoot {
        geometry: "txid-2k8".into(),
        seal: DisplaySealParams {
            archive_target: 2,
            recent_window: 2,
            reorg_margin: 1,
            n_archive: 1,
            n_recent: 1,
        },
        max_archive_shards: 8,
        network: "main".into(),
        genesis_hash: genesis.clone(),
        start_height: 1,
        base_parent: genesis,
    };
    let boot_v4 = bootstrap(&v4_store, det_v4.path(), &layout, 4).unwrap();
    let boot_v5 = bootstrap(&v5_store, det_v5.path(), &layout, 4).unwrap();
    assert_eq!(boot_v4.map_sha256, boot_v5.map_sha256);
    assert_eq!(boot_v4.seals.len(), boot_v5.seals.len());
    for (left, right) in boot_v4.seals.iter().zip(&boot_v5.seals) {
        assert_eq!(left.digest, right.digest);
        assert_eq!(left.start_height, right.start_height);
        assert_eq!(left.end_height, right.end_height);
    }
}
