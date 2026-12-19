//! Real HTTP boundary integration tests for Ironwood PKI Registry (`/registry/v1`),
//! Payment Discovery PIR (`/discovery/v1`), and optional Benefactor Relay (`/relay/v1`)
//! mounted inside `pir-query-server`.

use std::sync::Arc;

use ironwood_publisher::{
    solve_pow_challenge, BenefactorRelay, BlockAction, DiscoveryConfig, DiscoveryPublisher,
    FixedRelayClock, HttpSubmitRequest, HttpSubmitResponse, InMemoryDuplicateChecker,
    IronwoodPublicationStore, PowChallenge, RegistryConfig, RegistryPublisher, RelayConfig,
    StatelessPowPolicy,
};
use ironwood_shared::{
    encode_discovery_action, encode_ek_base64url, encode_registration_action, sha256_bytes,
    verify_discovery_map_response, verify_discovery_overflow_payload, verify_public_setup,
    verify_registry_map_response, ApiErrorBody, DiscoveryScanVerifier, DiscoveryTag,
    EncapsulationKey, IronwoodPirEngine, PirDomain, PkiLookupVerifier, ShortReceiver,
    CACHE_CONTROL_IMMUTABLE, CACHE_CONTROL_NO_STORE, CONFIRMATION_DEPTH_BLOCKS, HEADER_MAP_SHA256,
    KEY_BYTES, ML_KEM_768_POLY_BYTES, P8_PUBLIC_SETUP_BYTES, P8_QUERY_REPLY_BYTES,
    P8_QUERY_REQUEST_BYTES,
};
use pir_query_server::ironwood::{IronwoodHost, IronwoodRelayState};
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
    for (i, slot) in bytes[..ML_KEM_768_POLY_BYTES as usize]
        .iter_mut()
        .enumerate()
    {
        let mixed = seed.wrapping_mul(2654435761).wrapping_add(i as u32 * 31) ^ (seed >> 3);
        *slot = (mixed % 12) as u8;
    }
    bytes[ML_KEM_768_POLY_BYTES as usize..].copy_from_slice(&sha256_bytes(&seed.to_le_bytes()));
    EncapsulationKey::from_bytes(bytes).expect("valid FIPS 203 ek")
}

fn block_hash(height: u32) -> [u8; 32] {
    sha256_bytes(&height.to_le_bytes())
}

fn make_discovery_payload(tag: DiscoveryTag, seed: u32) -> [u8; 1_120] {
    let mut kem_ct = [0u8; 1_088];
    let mut hint = [0u8; 16];
    let h = sha256_bytes(&seed.to_le_bytes());
    kem_ct[..32].copy_from_slice(&h);
    hint.copy_from_slice(&h[..16]);
    encode_discovery_action(&kem_ct, tag, &hint)
}

fn make_relay_state(now_unix: u64) -> IronwoodRelayState {
    let policy =
        StatelessPowPolicy::for_testing([0x99u8; 32], "ironwood-http-test", "regtest", 8, 600)
            .unwrap();
    let relay_cfg = RelayConfig::with_defaults(TEST_GENESIS);
    let relay = BenefactorRelay::new(relay_cfg, policy, InMemoryDuplicateChecker::new()).unwrap();
    IronwoodRelayState::new(
        relay,
        [0x77u8; 32],
        Arc::new(FixedRelayClock::new(now_unix)),
    )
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
    let mut registry = RegistryPublisher::new(
        RegistryConfig::new("regtest", TEST_GENESIS, TEST_ACTIVATION, 2).with_dedup_seed((1, 2)),
    )
    .unwrap();
    let mut discovery =
        DiscoveryPublisher::new(DiscoveryConfig::new(TEST_GENESIS, TEST_ACTIVATION, 2).unwrap())
            .unwrap();

    let eks = vec![make_valid_ek(10), make_valid_ek(20), make_valid_ek(30)];
    let reg_actions: Vec<[u8; 1_188]> = eks.iter().map(encode_registration_action).collect();
    let reg_block: Vec<BlockAction<'_>> = reg_actions
        .iter()
        .enumerate()
        .map(|(i, act)| BlockAction {
            tx_index: 1,
            action_index: i as u32,
            opaque_bytes: act,
        })
        .collect();
    registry
        .ingest_nu9_block(TEST_ACTIVATION, block_hash(TEST_ACTIVATION), &reg_block)
        .unwrap();
    registry.publish_tick().unwrap();

    // 9 actions sharing one tag: 7 fit in the PIR row, 2 spill into lossless overflow.
    let target_tag = DiscoveryTag::from_bytes([0xABu8; 16]);
    let other_tag = DiscoveryTag::from_bytes([0xCDu8; 16]);
    let mut disc_payloads = Vec::new();
    for i in 0..9u32 {
        disc_payloads.push(make_discovery_payload(target_tag, 100 + i));
    }
    disc_payloads.push(make_discovery_payload(other_tag, 999));
    let disc_block: Vec<BlockAction<'_>> = disc_payloads
        .iter()
        .enumerate()
        .map(|(i, payload)| BlockAction {
            tx_index: 2,
            action_index: i as u32,
            opaque_bytes: payload,
        })
        .collect();
    discovery
        .ingest_block(TEST_ACTIVATION, block_hash(TEST_ACTIVATION), &disc_block)
        .unwrap();

    let mut store = IronwoodPublicationStore::open(dir).unwrap();
    store
        .publish_registry_snapshot(reg_engine, &registry)
        .unwrap();
    store
        .publish_discovery_snapshot(disc_engine, &mut discovery)
        .unwrap();

    (store, eks, target_tag, TEST_ACTIVATION)
}

#[tokio::test]
async fn registry_and_discovery_full_http_round_trips_and_overflow() {
    let dir = tempfile::tempdir().unwrap();
    let use_native = cfg!(feature = "native-reinspiring");
    let (reg_engine, disc_engine) = build_engines(use_native);
    let (store, eks, target_tag, anchor_height) =
        publish_fixture_store(dir.path(), &reg_engine, &disc_engine);

    let host = IronwoodHost::new(
        store,
        reg_engine.clone(),
        disc_engine.clone(),
        4,
        Some(make_relay_state(1_700_000_000)),
    )
    .unwrap();
    assert!(host.is_ready());

    // Mount through the production shared `public_listen` router to verify
    // disjoint path dispatch alongside real TCP/HTTP serving.
    let mount = pir_query_server::public::ironwood();
    mount.slot.install(host.router());
    let shared = pir_query_server::public::router(&[mount]).unwrap();
    let server = serve_router(shared).await;
    let client = reqwest::Client::new();
    let trusted_tip = anchor_height + CONFIRMATION_DEPTH_BLOCKS;
    let trusted_anchor_hash = block_hash(anchor_height);

    // 1. /registry/v1 full round-trip: map -> public/:session_id -> query -> verified ek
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
    let reg_map = verify_registry_map_response(
        &map_bytes,
        &map_sha_header,
        &TEST_GENESIS,
        trusted_tip,
        &trusted_anchor_hash,
    )
    .unwrap();
    assert_eq!(reg_map.total_entries_count, 3);
    let session_hex = reg_map.tables[0].session_id.to_hex();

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
    let target_rank = 1u32;
    let receiver = ShortReceiver::new(
        [0x11u8; 11],
        [0x22u8; 32],
        eks[1].digest(&TEST_GENESIS),
        target_rank,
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
    assert_eq!(
        query_resp.headers()[reqwest::header::CACHE_CONTROL],
        CACHE_CONTROL_NO_STORE
    );
    let reply_bytes = query_resp.bytes().await.unwrap();
    assert_eq!(reply_bytes.len(), P8_QUERY_REPLY_BYTES as usize);
    let recovered_ek = pki_verifier
        .complete_lookup(&pending, &setup_bytes, &reply_bytes)
        .unwrap();
    assert_eq!(recovered_ek, eks[1]);

    // 2. /discovery/v1 full round-trip: map -> setup -> overflow -> query -> verified entries
    let dmap_resp = client
        .get(format!("{}/discovery/v1/map", server.origin))
        .send()
        .await
        .unwrap();
    assert_eq!(dmap_resp.status(), StatusCode::OK);
    assert_eq!(
        dmap_resp.headers()[reqwest::header::CACHE_CONTROL],
        CACHE_CONTROL_NO_STORE
    );
    let dmap_sha_header = dmap_resp.headers()[HEADER_MAP_SHA256]
        .to_str()
        .unwrap()
        .to_owned();
    let dmap_bytes = dmap_resp.bytes().await.unwrap();
    let disc_map = verify_discovery_map_response(
        &dmap_bytes,
        &dmap_sha_header,
        &TEST_GENESIS,
        trusted_tip,
        &trusted_anchor_hash,
    )
    .unwrap();
    assert_eq!(disc_map.epochs.len(), 1);
    assert_eq!(disc_map.epochs[0].entries_count, 8);
    assert_eq!(disc_map.epochs[0].overflow_count, 2);
    let disc_session_hex = disc_map.epochs[0].session_id.to_hex();

    let dsetup_resp = client
        .get(format!(
            "{}/discovery/v1/setup/{disc_session_hex}",
            server.origin
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(dsetup_resp.status(), StatusCode::OK);
    assert_eq!(
        dsetup_resp.headers()[reqwest::header::CACHE_CONTROL],
        CACHE_CONTROL_IMMUTABLE
    );
    let dsetup_bytes = dsetup_resp.bytes().await.unwrap();
    assert_eq!(dsetup_bytes.len(), P8_PUBLIC_SETUP_BYTES as usize);
    verify_public_setup(&dsetup_bytes, &disc_map.epochs[0].public_sha256).unwrap();

    let overflow_resp = client
        .get(format!(
            "{}/discovery/v1/overflow/{disc_session_hex}",
            server.origin
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(overflow_resp.status(), StatusCode::OK);
    assert_eq!(
        overflow_resp.headers()[reqwest::header::CACHE_CONTROL],
        CACHE_CONTROL_IMMUTABLE
    );
    let overflow_bytes = overflow_resp.bytes().await.unwrap();
    let overflow_entries =
        verify_discovery_overflow_payload(&overflow_bytes, &disc_map.epochs[0]).unwrap();
    assert_eq!(overflow_entries.len(), 2);

    let disc_verifier = DiscoveryScanVerifier::new(TEST_GENESIS, disc_engine);
    let pending_scan = disc_verifier
        .prepare_scan(&disc_map, 0, target_tag)
        .unwrap();
    assert_eq!(
        pending_scan.request_frame.len(),
        P8_QUERY_REQUEST_BYTES as usize
    );

    let dquery_resp = client
        .post(format!(
            "{}/discovery/v1/query/{disc_session_hex}",
            server.origin
        ))
        .body(pending_scan.request_frame.clone())
        .send()
        .await
        .unwrap();
    assert_eq!(dquery_resp.status(), StatusCode::OK);
    assert_eq!(
        dquery_resp.headers()[reqwest::header::CACHE_CONTROL],
        CACHE_CONTROL_NO_STORE
    );
    let dreply_bytes = dquery_resp.bytes().await.unwrap();
    assert_eq!(dreply_bytes.len(), P8_QUERY_REPLY_BYTES as usize);

    let matched = disc_verifier
        .complete_scan(
            &pending_scan,
            &dsetup_bytes,
            &dreply_bytes,
            Some(&overflow_bytes),
        )
        .unwrap();
    // 7 entries from the PIR row + 2 entries from lossless overflow = all 9 entries!
    assert_eq!(matched.len(), 9);
    assert!(matched.iter().all(|e| e.tag == target_tag));

    // Verify bounded observability metrics recorded without leaking session IDs.
    let rendered = host.metrics().render();
    assert!(rendered.contains("endpoint=\"ironwood_registry_query\""));
    assert!(rendered.contains("endpoint=\"ironwood_discovery_overflow\""));
    assert!(!rendered.contains(&session_hex));
    assert!(!rendered.contains(&disc_session_hex));

    // Unmounted private/unknown paths answer 404 on the shared public listener.
    let unknown = client
        .get(format!("{}/registry/v1/health", server.origin))
        .send()
        .await
        .unwrap();
    assert_eq!(unknown.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn relay_http_challenge_pow_submit_duplicate_and_validation() {
    let dir = tempfile::tempdir().unwrap();
    let (reg_engine, disc_engine) = build_engines(false);
    let store = IronwoodPublicationStore::open(dir.path()).unwrap();
    let host = IronwoodHost::new(
        store,
        reg_engine,
        disc_engine,
        2,
        Some(make_relay_state(1_700_000_000)),
    )
    .unwrap();
    let server = serve_router(host.router()).await;
    let client = reqwest::Client::new();

    let ek = make_valid_ek(777);
    let digest = ek.digest(&TEST_GENESIS);
    let ek_b64 = encode_ek_base64url(&ek);

    // 1. Fetch PoW challenge.
    let ch_resp = client
        .get(format!(
            "{}/relay/v1/challenge?digest={}",
            server.origin,
            digest.to_hex()
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(ch_resp.status(), StatusCode::OK);
    assert_eq!(
        ch_resp.headers()[reqwest::header::CACHE_CONTROL],
        CACHE_CONTROL_NO_STORE
    );
    let challenge: PowChallenge = ch_resp.json().await.unwrap();
    assert_eq!(challenge.digest, digest);
    let nonce = solve_pow_challenge(&challenge, 1_000_000).expect("8-bit PoW solves quickly");

    // 2. Submit valid PoW -> 202 Accepted.
    let submit_body = HttpSubmitRequest {
        ek: ek_b64.clone(),
        challenge: challenge.clone(),
        nonce,
    };
    let resp = client
        .post(format!("{}/relay/v1/submit", server.origin))
        .header("x-relay-client-id", "wallet-alpha")
        .json(&submit_body)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::ACCEPTED);
    assert_eq!(
        resp.headers()[reqwest::header::CACHE_CONTROL],
        CACHE_CONTROL_NO_STORE
    );
    let accepted: HttpSubmitResponse = resp.json().await.unwrap();
    assert_eq!(accepted.status, "queued");
    assert_eq!(accepted.digest, digest);
    assert_eq!(accepted.queued_entries_count, 1);

    // 3. Duplicate submission -> 409 Conflict.
    let dup = client
        .post(format!("{}/relay/v1/submit", server.origin))
        .header("x-relay-client-id", "wallet-alpha")
        .json(&submit_body)
        .send()
        .await
        .unwrap();
    assert_eq!(dup.status(), StatusCode::CONFLICT);
    assert_eq!(
        dup.headers()[reqwest::header::CACHE_CONTROL],
        CACHE_CONTROL_NO_STORE
    );

    // 4. Unknown fields rejected fail-closed with 400 (deny_unknown_fields).
    let extra_field = serde_json::json!({
        "ek": ek_b64,
        "challenge": challenge,
        "nonce": nonce,
        "receiver": "must-never-be-accepted",
    });
    let bad_extra = client
        .post(format!("{}/relay/v1/submit", server.origin))
        .json(&extra_field)
        .send()
        .await
        .unwrap();
    assert_eq!(bad_extra.status(), StatusCode::BAD_REQUEST);

    // 5. Oversized submit body (> 4,096 B) -> 413 Payload Too Large.
    let oversized = client
        .post(format!("{}/relay/v1/submit", server.origin))
        .body(vec![b' '; 5_000])
        .send()
        .await
        .unwrap();
    assert_eq!(oversized.status(), StatusCode::PAYLOAD_TOO_LARGE);

    // 6. Malformed digest on challenge -> 400 Bad Request.
    let bad_ch = client
        .get(format!(
            "{}/relay/v1/challenge?digest=nothex",
            server.origin
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(bad_ch.status(), StatusCode::BAD_REQUEST);

    // 7. When relay is disabled, /relay/v1/* returns 404.
    let dir_off = tempfile::tempdir().unwrap();
    let (re2, de2) = build_engines(false);
    let host_no_relay = IronwoodHost::new(
        IronwoodPublicationStore::open(dir_off.path()).unwrap(),
        re2,
        de2,
        2,
        None,
    )
    .unwrap();
    let server_off = serve_router(host_no_relay.router()).await;
    let not_found = client
        .get(format!(
            "{}/relay/v1/challenge?digest={}",
            server_off.origin,
            digest.to_hex()
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(not_found.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn catch_up_returns_503_and_stale_session_returns_409_and_bad_sizes_return_400_413() {
    let dir = tempfile::tempdir().unwrap();
    let (reg_engine, disc_engine) = build_engines(false);

    // Publish 3 sequential snapshots so snapshot #1 is evicted from the 2-slot [active, previous] ring.
    let mut registry = RegistryPublisher::new(
        RegistryConfig::new("regtest", TEST_GENESIS, TEST_ACTIVATION, 2).with_dedup_seed((3, 4)),
    )
    .unwrap();
    let mut discovery =
        DiscoveryPublisher::new(DiscoveryConfig::new(TEST_GENESIS, TEST_ACTIVATION, 2).unwrap())
            .unwrap();
    let mut store = IronwoodPublicationStore::open(dir.path()).unwrap();

    let mut reg_sessions = Vec::new();
    let mut disc_sessions = Vec::new();
    let tag = DiscoveryTag::from_bytes([0x44u8; 16]);

    for tick in 0..3u32 {
        let h_start = TEST_ACTIVATION + tick * 4;
        if tick > 0 {
            for h in (h_start - 3)..h_start {
                registry.ingest_nu9_block(h, block_hash(h), &[]).unwrap();
                discovery.ingest_block(h, block_hash(h), &[]).unwrap();
            }
        }
        let ek = make_valid_ek(500 + tick);
        let reg_act = encode_registration_action(&ek);
        registry
            .ingest_nu9_block(
                h_start,
                block_hash(h_start),
                &[BlockAction {
                    tx_index: 1,
                    action_index: 0,
                    opaque_bytes: &reg_act,
                }],
            )
            .unwrap();
        registry.publish_tick().unwrap();

        let disc_act = make_discovery_payload(tag, 600 + tick);
        discovery
            .ingest_block(
                h_start,
                block_hash(h_start),
                &[BlockAction {
                    tx_index: 2,
                    action_index: 0,
                    opaque_bytes: &disc_act,
                }],
            )
            .unwrap();

        let reg_pub = store
            .publish_registry_snapshot(&reg_engine, &registry)
            .unwrap();
        let disc_pub = store
            .publish_discovery_snapshot(&disc_engine, &mut discovery)
            .unwrap();
        reg_sessions.push(reg_pub.map.tables[0].session_id);
        disc_sessions.push(disc_pub.map.epochs[0].session_id);
    }

    let evicted_reg = reg_sessions[0];
    let previous_reg = reg_sessions[1];
    let active_reg = reg_sessions[2];
    let evicted_disc = disc_sessions[0];
    let previous_disc = disc_sessions[1];
    let active_disc = disc_sessions[2];
    let active_reg_sha = hex::encode(store.active_registry().unwrap().map_sha256);
    let active_disc_sha = hex::encode(store.active_discovery().unwrap().map_sha256);

    let host = IronwoodHost::new(store, reg_engine.clone(), disc_engine.clone(), 2, None).unwrap();
    let server = serve_router(host.router()).await;
    let client = reqwest::Client::new();

    // 1. Previous slot in 2-slot ring is STILL served with 200 OK.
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

    // 2. Evicted session_ids return 409 Conflict with active map_sha256 and no-store.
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
    assert_eq!(
        stale_pub.headers()[reqwest::header::CACHE_CONTROL],
        CACHE_CONTROL_NO_STORE
    );
    let stale_body: ApiErrorBody = stale_pub.json().await.unwrap();
    assert_eq!(stale_body.error, "stale_routing");
    assert_eq!(
        stale_body.map_sha256.as_deref(),
        Some(active_reg_sha.as_str())
    );

    let mut stale_reg_query = vec![0u8; P8_QUERY_REQUEST_BYTES as usize];
    stale_reg_query[0..4].copy_from_slice(b"ZKP1");
    stale_reg_query[4..36].copy_from_slice(evicted_reg.as_bytes());
    let stale_rq = client
        .post(format!("{}/registry/v1/query", server.origin))
        .body(stale_reg_query)
        .send()
        .await
        .unwrap();
    assert_eq!(stale_rq.status(), StatusCode::CONFLICT);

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

    let stale_doverflow = client
        .get(format!(
            "{}/discovery/v1/overflow/{}",
            server.origin,
            evicted_disc.to_hex()
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(stale_doverflow.status(), StatusCode::CONFLICT);

    let mut stale_disc_query = vec![0u8; P8_QUERY_REQUEST_BYTES as usize];
    stale_disc_query[0..4].copy_from_slice(b"ZDQ1");
    stale_disc_query[4..36].copy_from_slice(evicted_disc.as_bytes());
    let stale_dq = client
        .post(format!(
            "{}/discovery/v1/query/{}",
            server.origin,
            evicted_disc.to_hex()
        ))
        .body(stale_disc_query)
        .send()
        .await
        .unwrap();
    assert_eq!(stale_dq.status(), StatusCode::CONFLICT);

    // 3. Bad query sizes (400 short/malformed, 413 oversized) and bad hex session_id (400).
    let short_rq = client
        .post(format!("{}/registry/v1/query", server.origin))
        .body(vec![0u8; 64])
        .send()
        .await
        .unwrap();
    assert_eq!(short_rq.status(), StatusCode::BAD_REQUEST);

    let big_rq = client
        .post(format!("{}/registry/v1/query", server.origin))
        .body(vec![0u8; (P8_QUERY_REQUEST_BYTES as usize) + 1])
        .send()
        .await
        .unwrap();
    assert_eq!(big_rq.status(), StatusCode::PAYLOAD_TOO_LARGE);

    let short_dq = client
        .post(format!(
            "{}/discovery/v1/query/{}",
            server.origin,
            active_disc.to_hex()
        ))
        .body(vec![0u8; 64])
        .send()
        .await
        .unwrap();
    assert_eq!(short_dq.status(), StatusCode::BAD_REQUEST);

    let big_dq = client
        .post(format!(
            "{}/discovery/v1/query/{}",
            server.origin,
            active_disc.to_hex()
        ))
        .body(vec![0u8; (P8_QUERY_REQUEST_BYTES as usize) + 1])
        .send()
        .await
        .unwrap();
    assert_eq!(big_dq.status(), StatusCode::PAYLOAD_TOO_LARGE);

    assert_eq!(
        client
            .get(format!("{}/registry/v1/public/not-hex", server.origin))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::BAD_REQUEST
    );
    assert_eq!(
        client
            .get(format!("{}/discovery/v1/setup/not-hex", server.origin))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::BAD_REQUEST
    );

    // 4. Catch-up gating forces HTTP 503 + Retry-After: 1 + Cache-Control: no-store on every route.
    host.set_catching_up(true);
    assert!(!host.is_ready());
    for get_path in [
        "/registry/v1/map".to_owned(),
        format!("/registry/v1/public/{}", active_reg.to_hex()),
        "/discovery/v1/map".to_owned(),
        format!("/discovery/v1/setup/{}", active_disc.to_hex()),
        format!("/discovery/v1/overflow/{}", active_disc.to_hex()),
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
    let cu_rq = client
        .post(format!("{}/registry/v1/query", server.origin))
        .body(vec![0u8; P8_QUERY_REQUEST_BYTES as usize])
        .send()
        .await
        .unwrap();
    assert_eq!(cu_rq.status(), StatusCode::SERVICE_UNAVAILABLE);

    let cu_dq = client
        .post(format!(
            "{}/discovery/v1/query/{}",
            server.origin,
            active_disc.to_hex()
        ))
        .body(vec![0u8; P8_QUERY_REQUEST_BYTES as usize])
        .send()
        .await
        .unwrap();
    assert_eq!(cu_dq.status(), StatusCode::SERVICE_UNAVAILABLE);

    // Clearing catch-up restores readiness and serving.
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
    let host = IronwoodHost::new(store, reg_engine, disc_engine, 2, None).unwrap();
    let server = serve_router(host.router()).await;
    let addr = server.origin.trim_start_matches("http://").to_owned();

    // Hold all 4 per-client slots with partial uploads for client 10.0.0.1.
    let mut stalled = Vec::new();
    for _ in 0..4 {
        let mut stream = tokio::net::TcpStream::connect(&addr).await.unwrap();
        stream
            .write_all(
                b"POST /registry/v1/query HTTP/1.1\r\nHost: localhost\r\n\
                  X-Forwarded-For: 10.0.0.1\r\nContent-Length: 1000\r\n\r\nZKP1",
            )
            .await
            .unwrap();
        stalled.push(stream);
    }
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

    // A different client is still admitted (and gets 400 for short frame, not 429).
    let other = client
        .post(format!("{}/registry/v1/query", server.origin))
        .header("x-forwarded-for", "10.0.0.2")
        .body(vec![0u8; 16])
        .send()
        .await
        .unwrap();
    assert_eq!(other.status(), StatusCode::BAD_REQUEST);
    drop(stalled);
}
