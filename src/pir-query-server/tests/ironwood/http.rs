//! Real HTTP boundary integration tests for Ironwood PKI Registry (`/registry/v1`) and
//! Payment Discovery PIR (`/discovery/v1`, `ironwood-discovery-pir/v2`, bucket-row
//! segments) mounted inside `pir-query-server`.

#[path = "../support/status_tls.rs"]
mod tls_support;

use ironwood_shared::store::{
    DiscoveryPublishInput, DiscoverySpanInput, DiscoverySpanPublish, IronwoodPublicationStore,
    RegistryPublishInput, RegistryTableInput, DISCOVERY_DISTRIBUTION_PREFIX,
    REGISTRY_DISTRIBUTION_PREFIX,
};
use ironwood_shared::{
    build_discovery_scope_tables, encode_data_row, running_hash_initial, sha256_bytes,
    verify_discovery_chunk_response, verify_discovery_map_response_for_profile,
    verify_public_setup, verify_registry_chunk_response, verify_registry_map_response_for_profile,
    ApiErrorBody, DataEntry, DiscoveryEntry, DiscoveryScanVerifier, DiscoveryTag, EncapsulationKey,
    IronwoodPirEngine, PirDomain, PkiLookupVerifier, RankLookupResponse, ShortReceiver, TableState,
    CACHE_CONTROL_IMMUTABLE, CACHE_CONTROL_NO_STORE, CONFIRMATION_DEPTH_BLOCKS,
    DISCOVERY_ENTRY_BYTES, HEADER_MAP_SHA256, KEM_CIPHERTEXT_BYTES, KEY_BYTES,
    ML_KEM_1024_POLY_BYTES, P8_PUBLIC_SETUP_BYTES, P8_QUERY_REPLY_BYTES, P8_QUERY_REQUEST_BYTES,
    ROW_BYTES, TABLE_BYTES,
};
use pir_query_server::ironwood::{IronwoodHost, IronwoodRemoteSync, SynchronizationConfig};
use reqwest::StatusCode;

const TEST_GENESIS: [u8; 32] = [0x55u8; 32];
const TEST_ACTIVATION: u32 = 100;

struct RunningServer {
    origin: String,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for RunningServer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn serve_router(app: axum::Router) -> RunningServer {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let task = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    RunningServer { origin, task }
}

fn make_valid_ek(seed: u32) -> EncapsulationKey {
    let mut bytes = [0u8; KEY_BYTES as usize];
    for (i, slot) in bytes[..ML_KEM_1024_POLY_BYTES as usize]
        .iter_mut()
        .enumerate()
    {
        let mixed = seed.wrapping_mul(2654435761).wrapping_add(i as u32 * 31) ^ (seed >> 3);
        *slot = (mixed % 12) as u8;
    }
    bytes[ML_KEM_1024_POLY_BYTES as usize..].copy_from_slice(&sha256_bytes(&seed.to_le_bytes()));
    EncapsulationKey::from_bytes(bytes).expect("valid FIPS 203 ek")
}

fn block_hash(height: u32) -> [u8; 32] {
    sha256_bytes(&height.to_le_bytes())
}

fn make_discovery_entry(
    tag: DiscoveryTag,
    seed: u32,
    height: u32,
    tx_index: u32,
    action_index: u32,
    action_pos: u64,
) -> DiscoveryEntry {
    let mut kem_ciphertext = [0u8; KEM_CIPHERTEXT_BYTES as usize];
    let h = sha256_bytes(&seed.to_le_bytes());
    kem_ciphertext[..32].copy_from_slice(&h);
    DiscoveryEntry {
        kem_ciphertext,
        tag,
        height,
        tx_index,
        action_index,
        action_pos,
        nullifier: [action_pos as u8; 32],
        cmx: [(action_pos as u8).wrapping_add(1); 32],
        ephemeral_key: [(action_pos as u8).wrapping_add(2); 32],
        enc_ciphertext_prefix: [(action_pos as u8).wrapping_add(3); 52],
    }
}

fn build_registry_table_bytes(eks: &[EncapsulationKey]) -> Vec<u8> {
    let mut rows = vec![0u8; TABLE_BYTES as usize];
    let entries: Vec<DataEntry> = eks
        .iter()
        .enumerate()
        .map(|(i, ek)| DataEntry {
            digest: ek.digest(&TEST_GENESIS),
            ek: ek.clone(),
            rank_index: i as u32,
        })
        .collect();
    let row0: &mut [u8; ROW_BYTES as usize] = (&mut rows[..ROW_BYTES as usize])
        .try_into()
        .expect("row 0 slice");
    encode_data_row(row0, 0, 0, &entries, &TEST_GENESIS).unwrap();
    rows
}

fn commit_registry_fixture(
    store: &mut IronwoodPublicationStore,
    reg_engine: &IronwoodPirEngine,
    eks: &[EncapsulationKey],
    anchor_height: u32,
) -> ironwood_shared::store::StoredRegistryPublication {
    let entries_count = eks.len() as u32;
    let rows = if eks.is_empty() {
        Vec::new()
    } else {
        build_registry_table_bytes(eks)
    };
    let tables = if eks.is_empty() {
        Vec::new()
    } else {
        let rows_sha256 = sha256_bytes(&rows);
        let state = TableState::from_geometry(entries_count, None, anchor_height).unwrap();
        vec![RegistryTableInput {
            table_index: 0,
            entries_count,
            state,
            rows_bytes: &rows,
            rows_sha256,
        }]
    };
    store
        .commit_registry_publication(
            reg_engine,
            RegistryPublishInput {
                network: "regtest",
                genesis_hash: TEST_GENESIS,
                activation_height: TEST_ACTIVATION,
                anchor_height,
                anchor_hash: block_hash(anchor_height),
                total_entries_count: u64::from(entries_count),
                running_hash: if eks.is_empty() {
                    running_hash_initial()
                } else {
                    sha256_bytes(&anchor_height.to_le_bytes())
                },
                tables,
            },
        )
        .unwrap()
}

fn commit_discovery_fixture(
    store: &mut IronwoodPublicationStore,
    disc_engine: &IronwoodPirEngine,
    entries: &[DiscoveryEntry],
    anchor_height: u32,
) -> ironwood_shared::store::StoredDiscoveryPublication {
    let built = build_discovery_scope_tables(&TEST_GENESIS, 0, entries).unwrap();
    store
        .commit_discovery_publication(
            disc_engine,
            DiscoveryPublishInput {
                genesis_hash: TEST_GENESIS,
                activation_height: TEST_ACTIVATION,
                anchor_height,
                anchor_hash: block_hash(anchor_height),
                total_entries_count: entries.len() as u64,
                running_hash: running_hash_initial(),
                spans: vec![DiscoverySpanPublish::Built(DiscoverySpanInput {
                    epoch_id: 0,
                    start_height: TEST_ACTIVATION,
                    end_height: anchor_height,
                    entries_count: entries.len() as u32,
                    pir_entries_count: built.pir_entries_count,
                    spill_entries_count: built.spill_entries.len() as u32,
                    spill_bytes: built.spill_bytes,
                    spill_sha256: built.spill_sha256,
                    n_buckets: built.n_buckets,
                    scope_seed: built.scope_seed,
                    segments: built.segments,
                })],
            },
        )
        .unwrap()
}

fn build_engines(use_native: bool) -> (IronwoodPirEngine, IronwoodPirEngine) {
    #[cfg(feature = "native-reinspiring")]
    if use_native {
        return (
            IronwoodPirEngine::native_p8(PirDomain::Registry, TEST_GENESIS),
            IronwoodPirEngine::native_p8(PirDomain::Discovery, TEST_GENESIS),
        );
    }
    let _ = use_native;
    (
        IronwoodPirEngine::mock(PirDomain::Registry, TEST_GENESIS),
        IronwoodPirEngine::mock(PirDomain::Discovery, TEST_GENESIS),
    )
}

fn publish_fixture_store(
    dir: &std::path::Path,
    reg_engine: &IronwoodPirEngine,
    disc_engine: &IronwoodPirEngine,
) -> (
    IronwoodPublicationStore,
    Vec<EncapsulationKey>,
    DiscoveryTag,
    u32,
) {
    let eks = vec![make_valid_ek(10), make_valid_ek(20), make_valid_ek(30)];

    // 8 actions sharing one tag: K = 4 fit in segment 0, 4 spill into the public spill file.
    let target_tag = DiscoveryTag::from_bytes([0xABu8; 32]);
    let other_tag = DiscoveryTag::from_bytes([0xCDu8; 32]);
    let mut disc_entries = Vec::new();
    for i in 0..8u32 {
        disc_entries.push(make_discovery_entry(
            target_tag,
            100 + i,
            TEST_ACTIVATION,
            2,
            i,
            50 + u64::from(i),
        ));
    }
    disc_entries.push(make_discovery_entry(
        other_tag,
        999,
        TEST_ACTIVATION,
        2,
        8,
        58,
    ));

    let mut store = IronwoodPublicationStore::open(dir).unwrap();
    commit_registry_fixture(&mut store, reg_engine, &eks, TEST_ACTIVATION);
    commit_discovery_fixture(&mut store, disc_engine, &disc_entries, TEST_ACTIVATION);

    (store, eks, target_tag, TEST_ACTIVATION)
}

#[tokio::test]
async fn registry_and_discovery_full_http_round_trips() {
    let dir = tempfile::tempdir().unwrap();
    let use_native = cfg!(feature = "native-reinspiring");
    let (reg_engine, disc_engine) = build_engines(use_native);
    let (store, eks, target_tag, anchor_height) =
        publish_fixture_store(dir.path(), &reg_engine, &disc_engine);

    let host = IronwoodHost::new(store, reg_engine.clone(), disc_engine.clone(), 4).unwrap();
    assert!(host.is_ready());

    let (reg_mount, disc_mount) = (
        pir_query_server::public::registry(),
        pir_query_server::public::discovery(),
    );
    let router = host.router();
    reg_mount.slot.install(router.clone());
    disc_mount.slot.install(router);
    let shared = pir_query_server::public::router(&[reg_mount, disc_mount]).unwrap();
    let server = serve_router(shared).await;
    let client = reqwest::Client::new();
    let trusted_tip = anchor_height + CONFIRMATION_DEPTH_BLOCKS;
    let trusted_anchor_hash = block_hash(anchor_height);

    // Unknown routes under /discovery/v1 answer 404 Not Found.
    assert_eq!(
        client
            .get(format!("{}/discovery/v1/unknown", server.origin))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::NOT_FOUND
    );

    // 1. /registry/v1 full round-trip.
    let map_resp = client
        .get(format!("{}/registry/v1/map", server.origin))
        .send()
        .await
        .unwrap();
    assert_eq!(map_resp.status(), StatusCode::OK);
    assert_eq!(
        map_resp.headers()[reqwest::header::CACHE_CONTROL],
        CACHE_CONTROL_NO_STORE
    );
    let map_sha_header = map_resp.headers()[HEADER_MAP_SHA256]
        .to_str()
        .unwrap()
        .to_owned();
    let map_bytes = map_resp.bytes().await.unwrap();
    let reg_map = verify_registry_map_response_for_profile(
        &map_bytes,
        &map_sha_header,
        &TEST_GENESIS,
        trusted_tip,
        &trusted_anchor_hash,
        reg_engine.profile_id(),
    )
    .unwrap();
    assert_eq!(reg_map.total_entries_count, 3);
    assert_eq!(reg_map.chunks_count, 1);
    let session_hex = reg_map.tables[0].session_id.to_hex();

    // Registry chunk route: valid chunk, missing chunk (404), malformed chunk_id (400).
    let rchunk_resp = client
        .get(format!("{}/registry/v1/map/chunks/0", server.origin))
        .send()
        .await
        .unwrap();
    assert_eq!(rchunk_resp.status(), StatusCode::OK);
    assert_eq!(
        rchunk_resp.headers()[reqwest::header::CACHE_CONTROL],
        CACHE_CONTROL_NO_STORE
    );
    let rchunk_bytes = rchunk_resp.bytes().await.unwrap();
    let rchunk = verify_registry_chunk_response(&reg_map, 0, &rchunk_bytes).unwrap();
    assert_eq!(rchunk.tables.len(), 1);
    assert_eq!(
        client
            .get(format!("{}/registry/v1/map/chunks/99", server.origin))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::NOT_FOUND
    );
    for bad_cid in ["01", "abc", "+0"] {
        assert_eq!(
            client
                .get(format!(
                    "{}/registry/v1/map/chunks/{bad_cid}",
                    server.origin
                ))
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::BAD_REQUEST
        );
    }

    // Registry rank lookup (Option 7A) + mandatory PIR self-lookup verification.
    let target_digest = eks[1].digest(&TEST_GENESIS);
    let rank_resp = client
        .get(format!(
            "{}/registry/v1/rank/{}",
            server.origin,
            target_digest.to_hex()
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(rank_resp.status(), StatusCode::OK);
    assert_eq!(
        rank_resp.headers()[reqwest::header::CACHE_CONTROL],
        CACHE_CONTROL_NO_STORE
    );
    let rank_body: RankLookupResponse = rank_resp.json().await.unwrap();
    assert_eq!(rank_body.rank_index, 1);
    assert_eq!(rank_body.table_index, 0);
    assert_eq!(rank_body.anchor_height, anchor_height);
    assert_eq!(
        client
            .get(format!(
                "{}/registry/v1/rank/{}",
                server.origin,
                "ff".repeat(32)
            ))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        client
            .get(format!("{}/registry/v1/rank/not-hex", server.origin))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::BAD_REQUEST
    );

    let setup_resp = client
        .get(format!(
            "{}/registry/v1/public/{session_hex}",
            server.origin
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(setup_resp.status(), StatusCode::OK);
    assert_eq!(
        setup_resp.headers()[reqwest::header::CACHE_CONTROL],
        CACHE_CONTROL_IMMUTABLE
    );
    let setup_bytes = setup_resp.bytes().await.unwrap();
    assert_eq!(setup_bytes.len(), P8_PUBLIC_SETUP_BYTES as usize);
    verify_public_setup(&setup_bytes, &reg_map.tables[0].public_sha256).unwrap();

    let pki_verifier = PkiLookupVerifier::new(TEST_GENESIS, reg_engine);
    let receiver = ShortReceiver::new(
        [0x11u8; 11],
        [0x22u8; 32],
        target_digest,
        rank_body.rank_index,
    );
    let pending = pki_verifier.prepare_lookup(&reg_map, &receiver).unwrap();
    assert_eq!(pending.request_frame.len(), P8_QUERY_REQUEST_BYTES as usize);

    let query_resp = client
        .post(format!("{}/registry/v1/query", server.origin))
        .body(pending.request_frame.clone())
        .send()
        .await
        .unwrap();
    assert_eq!(query_resp.status(), StatusCode::OK);
    let reply_bytes = query_resp.bytes().await.unwrap();
    assert_eq!(reply_bytes.len(), P8_QUERY_REPLY_BYTES as usize);
    assert_eq!(
        pki_verifier
            .complete_lookup(&pending, &setup_bytes, &reply_bytes)
            .unwrap(),
        eks[1]
    );

    // 2. /discovery/v1 bucket-row + public spill round-trip (4 in seg 0 + 4 in spill = 8 entries).
    let dmap_resp = client
        .get(format!("{}/discovery/v1/map", server.origin))
        .send()
        .await
        .unwrap();
    assert_eq!(dmap_resp.status(), StatusCode::OK);
    let dmap_sha_header = dmap_resp.headers()[HEADER_MAP_SHA256]
        .to_str()
        .unwrap()
        .to_owned();
    let dmap_bytes = dmap_resp.bytes().await.unwrap();
    let disc_map = verify_discovery_map_response_for_profile(
        &dmap_bytes,
        &dmap_sha_header,
        &TEST_GENESIS,
        trusted_tip,
        &trusted_anchor_hash,
        disc_engine.profile_id(),
    )
    .unwrap();
    assert_eq!(disc_map.epochs.len(), 1);
    assert_eq!(disc_map.chunks_count, 1);
    assert_eq!(disc_map.epochs[0].entries_count, 9);
    assert_eq!(disc_map.epochs[0].pir_entries_count, 5);
    assert_eq!(disc_map.epochs[0].spill_entries_count, 4);
    assert_eq!(disc_map.epochs[0].tables.len(), 1);

    // Discovery chunk route.
    let dchunk_resp = client
        .get(format!("{}/discovery/v1/map/chunks/0", server.origin))
        .send()
        .await
        .unwrap();
    assert_eq!(dchunk_resp.status(), StatusCode::OK);
    assert_eq!(
        dchunk_resp.headers()[reqwest::header::CACHE_CONTROL],
        CACHE_CONTROL_NO_STORE
    );
    let dchunk_bytes = dchunk_resp.bytes().await.unwrap();
    let dchunk = verify_discovery_chunk_response(&disc_map, 0, &dchunk_bytes).unwrap();
    assert_eq!(dchunk.epochs.len(), 1);
    assert_eq!(
        client
            .get(format!("{}/discovery/v1/map/chunks/99", server.origin))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        client
            .get(format!("{}/discovery/v1/map/chunks/+0", server.origin))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::BAD_REQUEST
    );

    let disc_verifier = DiscoveryScanVerifier::new(TEST_GENESIS, disc_engine);
    let pending_reqs = disc_verifier
        .prepare_bucket_lookups(&disc_map, 0, target_tag.lookup())
        .unwrap();
    assert_eq!(pending_reqs.len(), 1);
    // Miss and dummy lookups emit the exact same number of segment queries and wire sizes.
    let miss_reqs = disc_verifier
        .prepare_bucket_lookups(&disc_map, 0, [0xfe; 16])
        .unwrap();
    let dummy_reqs = disc_verifier
        .prepare_dummy_bucket_lookups(&disc_map, 0)
        .unwrap();
    assert_eq!(miss_reqs.len(), pending_reqs.len());
    assert_eq!(dummy_reqs.len(), pending_reqs.len());

    let mut fetched_setups = Vec::new();
    let mut fetched_replies = Vec::new();
    for req in &pending_reqs {
        let sid_hex = req.session_id().to_hex();
        let sr = client
            .get(format!("{}/discovery/v1/setup/{sid_hex}", server.origin))
            .send()
            .await
            .unwrap();
        assert_eq!(sr.status(), StatusCode::OK);
        assert_eq!(
            sr.headers()[reqwest::header::CACHE_CONTROL],
            CACHE_CONTROL_IMMUTABLE
        );
        let setup_b = sr.bytes().await.unwrap();
        verify_public_setup(&setup_b, &req.segment.public_sha256).unwrap();

        let qr = client
            .post(format!("{}/discovery/v1/query/{sid_hex}", server.origin))
            .body(req.request_frame.clone())
            .send()
            .await
            .unwrap();
        assert_eq!(qr.status(), StatusCode::OK);
        let rep_b = qr.bytes().await.unwrap();
        assert_eq!(rep_b.len(), P8_QUERY_REPLY_BYTES as usize);

        fetched_setups.push(setup_b);
        fetched_replies.push(rep_b);
    }

    let reply_refs: Vec<(&[u8], &[u8])> = fetched_setups
        .iter()
        .zip(fetched_replies.iter())
        .map(|(s, r)| (s.as_ref(), r.as_ref()))
        .collect();
    let mut matches = disc_verifier
        .complete_bucket_lookups(&pending_reqs, &reply_refs, target_tag.lookup(), |_| {
            *target_tag.as_bytes()
        })
        .unwrap();
    assert_eq!(matches.len(), 4);

    // Fetch and verify the canonical immutable public spill file uniformly.
    let spill_hex = hex::encode(disc_map.epochs[0].spill_sha256);
    let spill_resp = client
        .get(format!("{}/discovery/v1/spill/{spill_hex}", server.origin))
        .send()
        .await
        .unwrap();
    assert_eq!(spill_resp.status(), StatusCode::OK);
    assert_eq!(
        spill_resp.headers()[reqwest::header::CACHE_CONTROL],
        CACHE_CONTROL_IMMUTABLE
    );
    let spill_bytes = spill_resp.bytes().await.unwrap();
    assert_eq!(spill_bytes.len(), 4 * (DISCOVERY_ENTRY_BYTES as usize));
    let spill_matches = disc_verifier
        .verify_and_scan_spill_file(
            &disc_map.epochs[0],
            &spill_bytes,
            target_tag.lookup(),
            |_| *target_tag.as_bytes(),
        )
        .unwrap();
    assert_eq!(spill_matches.len(), 4);
    assert_eq!(
        client
            .get(format!(
                "{}/discovery/v1/spill/{}",
                server.origin,
                "ee".repeat(32)
            ))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::CONFLICT
    );
    assert_eq!(
        client
            .get(format!("{}/discovery/v1/spill/bad", server.origin))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::BAD_REQUEST
    );

    matches.extend(spill_matches);
    matches.sort_by_key(|e| e.action_pos);
    assert_eq!(matches.len(), 8);
    // Verify action_pos & EnhancePirHandoff survive the HTTP PIR + spill round-trip intact.
    for (idx, entry) in matches.iter().enumerate() {
        let handoff = entry.to_enhance_handoff();
        assert_eq!(entry.action_pos, 50 + idx as u64);
        assert_eq!(handoff.action_pos, entry.action_pos);
        assert_eq!(handoff.nullifier, [entry.action_pos as u8; 32]);
        assert_eq!(
            handoff.enc_ciphertext_prefix,
            [(entry.action_pos as u8).wrapping_add(3); 52]
        );
    }

    let rendered = host.metrics().render();
    for expected_label in [
        "ironwood_registry_chunk",
        "ironwood_registry_rank",
        "ironwood_registry_query",
        "ironwood_discovery_chunk",
        "ironwood_discovery_spill",
        "ironwood_discovery_query",
    ] {
        assert!(
            rendered.contains(&format!("endpoint=\"{expected_label}\"")),
            "missing metric label {expected_label}"
        );
    }
}

#[tokio::test]
async fn catch_up_returns_503_and_stale_session_returns_409_and_bad_sizes_return_400_413() {
    let dir = tempfile::tempdir().unwrap();
    let (reg_engine, disc_engine) = build_engines(false);
    let mut store = IronwoodPublicationStore::open(dir.path()).unwrap();
    let mut eks = Vec::new();
    let mut disc_entries = Vec::new();
    let mut reg_sessions = Vec::new();
    let mut disc_sessions = Vec::new();
    for step in 0..3u32 {
        let base_h = TEST_ACTIVATION + step * 4;
        eks.push(make_valid_ek(step + 1));
        let tag = DiscoveryTag::from_bytes([step as u8 + 1; 32]);
        disc_entries.push(make_discovery_entry(
            tag,
            step + 1,
            base_h,
            2,
            0,
            u64::from(step),
        ));
        let reg_pub = commit_registry_fixture(&mut store, &reg_engine, &eks, base_h);
        let disc_pub = commit_discovery_fixture(&mut store, &disc_engine, &disc_entries, base_h);
        reg_sessions.push(reg_pub.map.tables[0].session_id);
        disc_sessions.push(disc_pub.map.epochs[0].tables[0].session_id);
    }

    let evicted_reg = reg_sessions[0];
    let previous_reg = reg_sessions[1];
    let active_reg = reg_sessions[2];
    let evicted_disc = disc_sessions[0];
    let previous_disc = disc_sessions[1];
    let active_disc = disc_sessions[2];
    let active_reg_sha = hex::encode(store.active_registry().unwrap().map_sha256);
    let active_disc_sha = hex::encode(store.active_discovery().unwrap().map_sha256);

    let host = IronwoodHost::new(store, reg_engine, disc_engine, 2).unwrap();
    let server = serve_router(host.router()).await;
    let client = reqwest::Client::new();

    // Previous slot in 2-slot ring is still served with 200 OK.
    assert_eq!(
        client
            .get(format!(
                "{}/registry/v1/public/{}",
                server.origin,
                previous_reg.to_hex()
            ))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    assert_eq!(
        client
            .get(format!(
                "{}/discovery/v1/setup/{}",
                server.origin,
                previous_disc.to_hex()
            ))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );

    // Evicted sessions return 409 Conflict.
    let stale_pub = client
        .get(format!(
            "{}/registry/v1/public/{}",
            server.origin,
            evicted_reg.to_hex()
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(stale_pub.status(), StatusCode::CONFLICT);
    let stale_body: ApiErrorBody = stale_pub.json().await.unwrap();
    assert_eq!(stale_body.error, "stale_routing");
    assert_eq!(
        stale_body.map_sha256.as_deref(),
        Some(active_reg_sha.as_str())
    );

    let stale_dsetup = client
        .get(format!(
            "{}/discovery/v1/setup/{}",
            server.origin,
            evicted_disc.to_hex()
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(stale_dsetup.status(), StatusCode::CONFLICT);
    let stale_dbody: ApiErrorBody = stale_dsetup.json().await.unwrap();
    assert_eq!(
        stale_dbody.map_sha256.as_deref(),
        Some(active_disc_sha.as_str())
    );

    // Bad sizes and malformed hex.
    assert_eq!(
        client
            .post(format!("{}/registry/v1/query", server.origin))
            .body(vec![0u8; 64])
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::BAD_REQUEST
    );
    assert_eq!(
        client
            .post(format!("{}/registry/v1/query", server.origin))
            .body(vec![0u8; (P8_QUERY_REQUEST_BYTES as usize) + 1])
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::PAYLOAD_TOO_LARGE
    );
    assert_eq!(
        client
            .post(format!(
                "{}/discovery/v1/query/{}",
                server.origin,
                active_disc.to_hex()
            ))
            .body(vec![0u8; (P8_QUERY_REQUEST_BYTES as usize) + 1])
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::PAYLOAD_TOO_LARGE
    );

    // Split catch-up gate (PIR-C4): gating Discovery alone keeps Registry serving 200 OK.
    {
        let mut disk_store = IronwoodPublicationStore::open(dir.path()).unwrap();
        disk_store.set_discovery_catching_up(true).unwrap();
    }
    host.reload_from_disk().unwrap();
    assert!(host.is_discovery_catching_up());
    assert!(!host.is_registry_catching_up());
    assert!(!host.is_ready());
    assert_eq!(
        client
            .get(format!("{}/discovery/v1/map", server.origin))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::SERVICE_UNAVAILABLE
    );
    assert_eq!(
        client
            .get(format!("{}/registry/v1/map", server.origin))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    assert_eq!(
        client
            .get(format!("{}/registry/v1/map/chunks/0", server.origin))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    assert_eq!(
        client
            .get(format!(
                "{}/registry/v1/rank/{}",
                server.origin,
                eks[0].digest(&TEST_GENESIS).to_hex()
            ))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    {
        let mut disk_store = IronwoodPublicationStore::open(dir.path()).unwrap();
        disk_store.set_discovery_catching_up(false).unwrap();
    }
    host.reload_from_disk().unwrap();
    assert!(host.is_ready());

    // Host-level catch-up override forces HTTP 503 + Retry-After: 1 + Cache-Control: no-store.
    host.set_catching_up(true);
    assert!(!host.is_ready());
    for get_path in [
        "/registry/v1/map".to_owned(),
        format!("/registry/v1/public/{}", active_reg.to_hex()),
        "/discovery/v1/map".to_owned(),
        format!("/discovery/v1/setup/{}", active_disc.to_hex()),
    ] {
        let resp = client
            .get(format!("{}{get_path}", server.origin))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE, "{get_path}");
        assert_eq!(resp.headers()[reqwest::header::RETRY_AFTER], "1");
        assert_eq!(
            resp.headers()[reqwest::header::CACHE_CONTROL],
            CACHE_CONTROL_NO_STORE
        );
    }

    host.set_catching_up(false);
    assert!(host.is_ready());
    assert_eq!(
        client
            .get(format!("{}/registry/v1/map", server.origin))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
}

#[tokio::test]
async fn per_client_query_cap_returns_429_with_retry_after() {
    use tokio::io::AsyncWriteExt;

    let dir = tempfile::tempdir().unwrap();
    let (reg_engine, disc_engine) = build_engines(false);
    let (store, _, _, _) = publish_fixture_store(dir.path(), &reg_engine, &disc_engine);
    // query_concurrency_max = 2 yields per_client_cap = (2 / 2).clamp(1, 4) = 1.
    let host = IronwoodHost::new(store, reg_engine, disc_engine, 2).unwrap();
    let server = serve_router(host.router()).await;
    let addr = server.origin.trim_start_matches("http://").to_owned();

    let mut stream = tokio::net::TcpStream::connect(&addr).await.unwrap();
    stream
        .write_all(
            b"POST /registry/v1/query HTTP/1.1\r\nHost: localhost\r\n\
              X-Forwarded-For: 10.0.0.1\r\nContent-Length: 1000\r\n\r\nZKP1",
        )
        .await
        .unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(150)).await;

    let client = reqwest::Client::new();
    let overloaded = client
        .post(format!("{}/registry/v1/query", server.origin))
        .header("x-forwarded-for", "10.0.0.1")
        .body(vec![0u8; 16])
        .send()
        .await
        .unwrap();
    assert_eq!(overloaded.status(), StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(overloaded.headers()[reqwest::header::RETRY_AFTER], "1");
    assert_eq!(
        overloaded.headers()[reqwest::header::CACHE_CONTROL],
        CACHE_CONTROL_NO_STORE
    );

    let other = client
        .post(format!("{}/registry/v1/query", server.origin))
        .header("x-forwarded-for", "10.0.0.2")
        .body(vec![0u8; 16])
        .send()
        .await
        .unwrap();
    assert_eq!(other.status(), StatusCode::BAD_REQUEST);
    drop(stream);
}

#[test]
fn a_served_view_outlives_its_files() {
    let dir = tempfile::tempdir().unwrap();
    let (registry, discovery) = build_engines(false);
    let (mut publisher, ..) = publish_fixture_store(dir.path(), &registry, &discovery);
    let serving = publisher.reloaded().unwrap();
    let old_registry = serving.active_registry().unwrap();
    let old_discovery = serving.active_discovery().unwrap();
    let segment = &old_discovery.epochs[0].segments[0];
    let (spill, _) = serving
        .find_discovery_spill(&old_discovery.epochs[0].descriptor.spill_sha256)
        .unwrap();
    let files = [
        &old_registry.map_object,
        &old_registry.rank_index_object,
        &old_registry.tables[0].setup_object,
        &old_discovery.map_object,
        &segment.setup_object,
        spill,
    ];

    // Two more publications arrive while the server is still preparing tables.
    for n in 1..=2u8 {
        let height =
            TEST_ACTIVATION + ironwood_shared::protocol::PUBLISH_INTERVAL_BLOCKS * u32::from(n);
        let eks = [make_valid_ek(100 * u32::from(n))];
        let tag = DiscoveryTag::from_bytes([n; 32]);
        let entry = make_discovery_entry(tag, 1, TEST_ACTIVATION, 2, 0, 50);
        commit_registry_fixture(&mut publisher, &registry, &eks, height);
        commit_discovery_fixture(&mut publisher, &discovery, &[entry], height);
    }

    for file in files {
        assert!(publisher.read_object(file).is_err(), "still on disk");
        assert_eq!(serving.read_object(file).unwrap().len() as u64, file.bytes);
    }
    assert!(serving.read_active_registry_map_json().unwrap().is_some());
    assert!(serving.read_active_discovery_map_json().unwrap().is_some());
    let next = serving.reloaded().unwrap();
    assert!(
        next.read_object(files[0]).is_err(),
        "kept after it is no longer served"
    );
}

#[cfg(feature = "native-reinspiring")]
#[test]
fn host_rejects_mismatched_map_profile() {
    let dir = tempfile::tempdir().unwrap();
    let (mock_reg, mock_disc) = build_engines(false);
    let (store, _, _, _) = publish_fixture_store(dir.path(), &mock_reg, &mock_disc);
    let (native_reg, native_disc) = build_engines(true);
    let err = match IronwoodHost::new(store, native_reg, native_disc, 2) {
        Ok(_) => panic!("expected profile mismatch rejection"),
        Err(err) => err,
    };
    assert!(
        err.to_string().contains("profile"),
        "unexpected error: {err}"
    );
}

#[tokio::test]
async fn independent_mounts_and_remote_https_sync_with_tamper_rejection() {
    use axum::extract::{Path as AxumPath, State};
    use axum::http::{header, HeaderMap, HeaderValue};
    use axum::response::IntoResponse;
    use axum::{routing::get, Router};
    use std::path::PathBuf;

    let (pub_reg, pub_disc, qs_reg, qs_disc) = (
        tempfile::tempdir().unwrap(),
        tempfile::tempdir().unwrap(),
        tempfile::tempdir().unwrap(),
        tempfile::tempdir().unwrap(),
    );
    let (reg_engine, disc_engine) = build_engines(false);
    let eks = vec![make_valid_ek(101), make_valid_ek(202)];
    let target_tag = DiscoveryTag::from_bytes([0x99u8; 32]);
    let disc_entries = vec![make_discovery_entry(
        target_tag,
        1,
        TEST_ACTIVATION,
        1,
        0,
        10,
    )];
    commit_registry_fixture(
        &mut IronwoodPublicationStore::open(pub_reg.path()).unwrap(),
        &reg_engine,
        &eks,
        TEST_ACTIVATION,
    );
    commit_discovery_fixture(
        &mut IronwoodPublicationStore::open(pub_disc.path()).unwrap(),
        &disc_engine,
        &disc_entries,
        TEST_ACTIVATION,
    );

    async fn serve_state(State(root): State<PathBuf>, hdrs: HeaderMap) -> impl IntoResponse {
        let bytes = IronwoodPublicationStore::read_state_json_from_root(&root)
            .unwrap()
            .unwrap();
        let etag = format!("\"{}\"", hex::encode(sha256_bytes(&bytes)));
        let hdr = [(header::ETAG, HeaderValue::from_str(&etag).unwrap())];
        if hdrs
            .get(header::IF_NONE_MATCH)
            .and_then(|v| v.to_str().ok())
            .is_some_and(|v| v.trim() == etag)
        {
            return (axum::http::StatusCode::NOT_MODIFIED, hdr, Vec::new());
        }
        (axum::http::StatusCode::OK, hdr, bytes)
    }
    async fn serve_obj(
        State(root): State<PathBuf>,
        AxumPath(s): AxumPath<String>,
    ) -> impl IntoResponse {
        match IronwoodPublicationStore::read_retained_object_from_root(&root, &s) {
            Ok(b) => (axum::http::StatusCode::OK, b),
            Err(_) => (axum::http::StatusCode::NOT_FOUND, Vec::new()),
        }
    }
    let disc_json = serde_json::json!({
        "service": "pir-publisher",
        "version": pir_sync_manager::service_discovery::version().to_string(),
    })
    .to_string();
    let pub_app = Router::new()
        .route(
            pir_sync_manager::service_discovery::PATH,
            get(move || async move { ([(header::CONTENT_TYPE, "application/json")], disc_json) }),
        )
        .merge(
            Router::new()
                .route(
                    &format!("{REGISTRY_DISTRIBUTION_PREFIX}state"),
                    get(serve_state),
                )
                .route(
                    &format!("{REGISTRY_DISTRIBUTION_PREFIX}objects/:sha256"),
                    get(serve_obj),
                )
                .with_state(pub_reg.path().to_path_buf()),
        )
        .merge(
            Router::new()
                .route(
                    &format!("{DISCOVERY_DISTRIBUTION_PREFIX}state"),
                    get(serve_state),
                )
                .route(
                    &format!("{DISCOVERY_DISTRIBUTION_PREFIX}objects/:sha256"),
                    get(serve_obj),
                )
                .with_state(pub_disc.path().to_path_buf()),
        );
    let pub_srv = serve_router(pub_app).await;
    let tls = tls_support::Tls::start(&pub_srv.origin).await;

    let reg_host = IronwoodHost::new_registry_only(
        IronwoodPublicationStore::open(qs_reg.path()).unwrap(),
        reg_engine.clone(),
        2,
    )
    .unwrap();
    let disc_host = IronwoodHost::new_discovery_only(
        IronwoodPublicationStore::open(qs_disc.path()).unwrap(),
        disc_engine.clone(),
        2,
    )
    .unwrap();
    let sync_cfg = SynchronizationConfig {
        publisher_origin: tls.origin.clone(),
        trusted_ca: Some(tls.certificate.clone()),
        download_budget_bytes: 512 << 20,
        cache_limit_bytes: 1 << 30,
    };
    let mut reg_sync =
        IronwoodRemoteSync::new(PirDomain::Registry, qs_reg.path(), &sync_cfg).unwrap();
    let mut disc_sync =
        IronwoodRemoteSync::new(PirDomain::Discovery, qs_disc.path(), &sync_cfg).unwrap();

    // Tampered object fails SHA-256 verification and keeps host unready.
    std::fs::write(&tls.control, "corrupt").unwrap();
    assert!(reg_sync.sync_once(&reg_host).await.is_err() && !reg_host.is_ready());

    // Clean HTTPS sync advances both hosts; second poll returns Ok(false) via 304.
    std::fs::write(&tls.control, "").unwrap();
    assert!(reg_sync.sync_once(&reg_host).await.unwrap() && reg_host.is_ready());
    assert!(!reg_sync.sync_once(&reg_host).await.unwrap());
    assert!(disc_sync.sync_once(&disc_host).await.unwrap() && disc_host.is_ready());
    assert!(!disc_sync.sync_once(&disc_host).await.unwrap());

    // Registry-only mount serves /registry/v1/map and returns 404 for /discovery/v1/map (and vice versa).
    let client = reqwest::Client::new();
    let rm = pir_query_server::public::registry();
    rm.slot.install(reg_host.router());
    let reg_srv = serve_router(pir_query_server::public::router(&[rm]).unwrap()).await;
    assert_eq!(
        client
            .get(format!("{}/registry/v1/map", reg_srv.origin))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    assert_eq!(
        client
            .get(format!("{}/discovery/v1/map", reg_srv.origin))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::NOT_FOUND
    );

    let dm = pir_query_server::public::discovery();
    dm.slot.install(disc_host.router());
    let disc_srv = serve_router(pir_query_server::public::router(&[dm]).unwrap()).await;
    assert_eq!(
        client
            .get(format!("{}/discovery/v1/map", disc_srv.origin))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    assert_eq!(
        client
            .get(format!("{}/registry/v1/map", disc_srv.origin))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::NOT_FOUND
    );
}

#[tokio::test]
async fn remote_sync_handles_empty_registry_and_converges_across_download_budgets() {
    use axum::extract::{Path as AxumPath, State};
    use axum::http::{header, HeaderMap, HeaderValue};
    use axum::response::IntoResponse;
    use axum::{routing::get, Router};
    use std::collections::BTreeMap;
    use std::path::PathBuf;
    use std::sync::{Arc, Mutex};

    let (pub_reg, qs_reg) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (reg_engine, _) = build_engines(false);

    // Publish an empty Registry (0-byte rank index) first.
    {
        let mut pub_store = IronwoodPublicationStore::open(pub_reg.path()).unwrap();
        commit_registry_fixture(&mut pub_store, &reg_engine, &[], TEST_ACTIVATION);
    }

    type FetchCounts = Arc<Mutex<BTreeMap<String, usize>>>;
    let obj_fetches: FetchCounts = Arc::new(Mutex::new(BTreeMap::new()));
    async fn serve_state(State(root): State<PathBuf>, hdrs: HeaderMap) -> impl IntoResponse {
        let bytes = IronwoodPublicationStore::read_state_json_from_root(&root)
            .unwrap()
            .unwrap();
        let etag = format!("\"{}\"", hex::encode(sha256_bytes(&bytes)));
        let hdr = [(header::ETAG, HeaderValue::from_str(&etag).unwrap())];
        if hdrs
            .get(header::IF_NONE_MATCH)
            .and_then(|v| v.to_str().ok())
            .is_some_and(|v| v.trim() == etag)
        {
            return (axum::http::StatusCode::NOT_MODIFIED, hdr, Vec::new());
        }
        (axum::http::StatusCode::OK, hdr, bytes)
    }
    async fn serve_obj_counted(
        State((root, counts)): State<(PathBuf, FetchCounts)>,
        AxumPath(s): AxumPath<String>,
    ) -> impl IntoResponse {
        *counts.lock().unwrap().entry(s.clone()).or_default() += 1;
        match IronwoodPublicationStore::read_retained_object_from_root(&root, &s) {
            Ok(b) => (axum::http::StatusCode::OK, b),
            Err(_) => (axum::http::StatusCode::NOT_FOUND, Vec::new()),
        }
    }
    let disc_json = serde_json::json!({
        "service": "pir-publisher",
        "version": pir_sync_manager::service_discovery::version().to_string(),
    })
    .to_string();
    let pub_app = Router::new()
        .route(
            pir_sync_manager::service_discovery::PATH,
            get(move || async move { ([(header::CONTENT_TYPE, "application/json")], disc_json) }),
        )
        .route(
            &format!("{REGISTRY_DISTRIBUTION_PREFIX}state"),
            get(serve_state).with_state(pub_reg.path().to_path_buf()),
        )
        .route(
            &format!("{REGISTRY_DISTRIBUTION_PREFIX}objects/:sha256"),
            get(serve_obj_counted).with_state((pub_reg.path().to_path_buf(), obj_fetches.clone())),
        );
    let pub_srv = serve_router(pub_app).await;
    let tls = tls_support::Tls::start(&pub_srv.origin).await;

    let reg_host = IronwoodHost::new_registry_only(
        IronwoodPublicationStore::open(qs_reg.path()).unwrap(),
        reg_engine.clone(),
        2,
    )
    .unwrap();
    let mut reg_sync = IronwoodRemoteSync::new(
        PirDomain::Registry,
        qs_reg.path(),
        &SynchronizationConfig {
            publisher_origin: tls.origin.clone(),
            trusted_ca: Some(tls.certificate.clone()),
            download_budget_bytes: 512 << 20,
            cache_limit_bytes: 1 << 30,
        },
    )
    .unwrap();

    // Empty Registry syncs and becomes ready.
    assert!(reg_sync.sync_once(&reg_host).await.unwrap());
    assert!(reg_host.is_ready());

    // Publish a non-empty Registry whose total object bytes exceed one download budget.
    let populated_refs = {
        let mut pub_store = IronwoodPublicationStore::open(pub_reg.path()).unwrap();
        let eks = vec![make_valid_ek(101), make_valid_ek(202)];
        let pub_rec =
            commit_registry_fixture(&mut pub_store, &reg_engine, &eks, TEST_ACTIVATION + 4);
        pub_rec.object_references()
    };
    let max_single = populated_refs.iter().map(|r| r.bytes).max().unwrap();
    let total_bytes: u64 = populated_refs.iter().map(|r| r.bytes).sum();
    assert!(
        total_bytes > max_single,
        "test requires multi-object publication"
    );
    let state_len = IronwoodPublicationStore::read_state_json_from_root(pub_reg.path())
        .unwrap()
        .unwrap()
        .len() as u64;
    // Budget fits state + at least one largest object, but not the whole publication in one pass.
    let tight_budget = state_len + max_single + 256;
    assert!(tight_budget < state_len + total_bytes);
    obj_fetches.lock().unwrap().clear();

    let mut budgeted_sync = IronwoodRemoteSync::new(
        PirDomain::Registry,
        qs_reg.path(),
        &SynchronizationConfig {
            publisher_origin: tls.origin.clone(),
            trusted_ca: Some(tls.certificate.clone()),
            download_budget_bytes: tight_budget,
            cache_limit_bytes: 1 << 30,
        },
    )
    .unwrap();

    let objects_before: std::collections::BTreeSet<_> =
        std::fs::read_dir(qs_reg.path().join("objects"))
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();

    // Pass 1 must exhaust budget without installing orphaned files into `objects/`.
    assert!(budgeted_sync.sync_once(&reg_host).await.is_err());
    let objects_after_pass1: std::collections::BTreeSet<_> =
        std::fs::read_dir(qs_reg.path().join("objects"))
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
    assert_eq!(objects_before, objects_after_pass1);
    // Complete staged objects in `sync-cache/` (64-hex names, excluding `.part` partials)
    // must be reused on subsequent passes without re-downloading.
    let cached_after_pass1: Vec<String> = std::fs::read_dir(qs_reg.path().join("sync-cache"))
        .unwrap()
        .filter_map(|e| e.ok())
        .filter_map(|e| {
            let name = e.file_name().into_string().ok()?;
            (name.len() == 64 && name.bytes().all(|b| b.is_ascii_hexdigit())).then_some(name)
        })
        .collect();
    assert!(
        !cached_after_pass1.is_empty(),
        "pass 1 should stage at least one verified object in sync-cache"
    );

    // Subsequent passes converge using cached staging files without re-downloading completed objects.
    let mut converged = false;
    for _ in 0..8 {
        if let Ok(true) = budgeted_sync.sync_once(&reg_host).await {
            converged = true;
            break;
        }
    }
    assert!(converged, "budgeted remote sync failed to converge");
    assert!(reg_host.is_ready());
    {
        let counts = obj_fetches.lock().unwrap();
        for digest in &cached_after_pass1 {
            assert_eq!(
                counts.get(digest).copied(),
                Some(1),
                "cached digest {digest} was re-downloaded across passes"
            );
        }
    }
    let cache_leftovers: Vec<_> = std::fs::read_dir(qs_reg.path().join("sync-cache"))
        .unwrap()
        .filter_map(|e| e.ok())
        .filter(|e| e.file_type().is_ok_and(|t| t.is_file()))
        .collect();
    assert!(
        cache_leftovers.is_empty(),
        "staging cache should be drained after activation"
    );

    // Uncertain commit reconciliation clears the cached ETag so an A -> B -> A catch-up gate
    // revert is not skipped by a stale 304 Not Modified.
    let state_a_bytes = std::fs::read(pub_reg.path().join("state.json")).unwrap();
    let mut state_b: ironwood_shared::store::PublicationRingState =
        serde_json::from_slice(&state_a_bytes).unwrap();
    state_b.registry_catching_up = true;
    std::fs::write(
        qs_reg.path().join("state.json"),
        serde_json::to_vec(&state_b).unwrap(),
    )
    .unwrap();
    std::fs::write(
        pub_reg.path().join("state.json"),
        serde_json::to_vec(&ironwood_shared::store::PublicationRingState::default()).unwrap(),
    )
    .unwrap();
    assert!(budgeted_sync.sync_once(&reg_host).await.is_err());
    assert!(!reg_host.is_ready());
    std::fs::write(pub_reg.path().join("state.json"), &state_a_bytes).unwrap();
    assert!(budgeted_sync.sync_once(&reg_host).await.unwrap());
    assert!(reg_host.is_ready());
}
