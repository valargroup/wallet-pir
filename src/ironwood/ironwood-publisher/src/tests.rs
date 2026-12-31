use ironwood_shared::{
    encode_discovery_action, encode_registration_action, sha256_bytes, DiscoveryTag,
    EncapsulationKey, IronwoodPirEngine, PirBackend, PirDomain, PkiLookupVerifier, SlotAddress,
    DISCOVERY_ACTION_BYTES, DISCOVERY_SPAN_BLOCKS_MAX, DISCOVERY_SPAN_ENTRIES_TARGET,
    FINALITY_DEPTH_BLOCKS, KEM_CIPHERTEXT_BYTES, KEY_BYTES, ML_KEM_1024_POLY_BYTES,
    P8_PUBLIC_SETUP_BYTES, TABLE_BYTES,
};

use crate::discovery::{DiscoveryBlockAction, DiscoveryConfig, DiscoveryPublisher};
use crate::error::{DiscoveryError, RegistryError, StoreError};
use crate::registry::{
    latest_tick_anchor_for_tip, target_anchor_height_for_tip, BlockAction, RegistryConfig,
    RegistryPublisher,
};

fn disc_action(
    tx_index: u32,
    action_index: u32,
    action_pos: u64,
    opaque_bytes: &[u8],
) -> DiscoveryBlockAction<'_> {
    DiscoveryBlockAction {
        tx_index,
        action_index,
        action_pos,
        nullifier: [action_pos as u8; 32],
        cmx: [(action_pos as u8).wrapping_add(1); 32],
        ephemeral_key: [(action_pos as u8).wrapping_add(2); 32],
        enc_ciphertext_prefix: [(action_pos as u8).wrapping_add(3); 52],
        opaque_bytes,
    }
}
use crate::store::{IronwoodPublicationStore, IronwoodStorePublishExt};

const TEST_GENESIS: [u8; 32] = [0x42u8; 32];

/// Deterministically constructs a valid FIPS 203 ML-KEM-1024 encapsulation key from `seed`.
fn make_valid_ek(seed: u32) -> EncapsulationKey {
    let mut bytes = [0u8; KEY_BYTES as usize];
    // Every 12-bit coefficient < 3329: keeping each byte <= 0x0c ensures c0, c1 <= 0x0c0c = 3084 < 3329.
    for (i, slot) in bytes[..ML_KEM_1024_POLY_BYTES as usize]
        .iter_mut()
        .enumerate()
    {
        let mixed = seed.wrapping_mul(2654435761).wrapping_add(i as u32 * 31) ^ (seed >> 3);
        *slot = (mixed % 12) as u8;
    }
    bytes[ML_KEM_1024_POLY_BYTES as usize..].copy_from_slice(&sha256_bytes(&seed.to_le_bytes()));
    EncapsulationKey::from_bytes(bytes).expect("constructed key satisfies FIPS 203 modulus < 3329")
}

fn block_hash(fork: u8, height: u32) -> [u8; 32] {
    let mut input = [0u8; 5];
    input[0] = fork;
    input[1..5].copy_from_slice(&height.to_le_bytes());
    sha256_bytes(&input)
}

fn make_discovery_payload(tag: [u8; 32], seed: u32) -> [u8; DISCOVERY_ACTION_BYTES as usize] {
    let mut kem_ct = [0u8; KEM_CIPHERTEXT_BYTES as usize];
    let h = sha256_bytes(&seed.to_le_bytes());
    kem_ct[..32].copy_from_slice(&h);
    encode_discovery_action(&kem_ct, DiscoveryTag::from_bytes(tag))
}

#[test]
fn registry_reorg_rollback_and_genesis_replay_parity() {
    let activation = 100;
    let cfg = RegistryConfig::new("regtest", TEST_GENESIS, activation, 2).with_dedup_seed((11, 22));
    let mut live = RegistryPublisher::new(cfg.clone()).unwrap();

    // Common prefix: blocks 100..=104 (publishes tick at 100 and 104).
    let ek0 = make_valid_ek(1);
    let ek1 = make_valid_ek(2);
    let ek2_fork_a = make_valid_ek(3);
    let ek3_fork_a = make_valid_ek(4);
    let ek2_fork_b = make_valid_ek(5);
    let ek3_fork_b = make_valid_ek(6);

    let act0 = encode_registration_action(&ek0);
    let act1 = encode_registration_action(&ek1);
    let act2a = encode_registration_action(&ek2_fork_a);
    let act3a = encode_registration_action(&ek3_fork_a);
    let act2b = encode_registration_action(&ek2_fork_b);
    let act3b = encode_registration_action(&ek3_fork_b);

    live.ingest_nu9_block(
        100,
        block_hash(0, 100),
        &[BlockAction {
            tx_index: 1,
            action_index: 0,
            opaque_bytes: &act0,
        }],
    )
    .unwrap();
    live.publish_tick().unwrap();

    for h in 101..=103 {
        live.ingest_nu9_block(h, block_hash(0, h), &[]).unwrap();
    }
    live.ingest_nu9_block(
        104,
        block_hash(0, 104),
        &[BlockAction {
            tx_index: 1,
            action_index: 0,
            opaque_bytes: &act1,
        }],
    )
    .unwrap();
    live.publish_tick().unwrap();

    // Fork A: blocks 105..=108.
    live.ingest_nu9_block(
        105,
        block_hash(1, 105),
        &[BlockAction {
            tx_index: 1,
            action_index: 0,
            opaque_bytes: &act2a,
        }],
    )
    .unwrap();
    for h in 106..=107 {
        live.ingest_nu9_block(h, block_hash(1, h), &[]).unwrap();
    }
    live.ingest_nu9_block(
        108,
        block_hash(1, 108),
        &[BlockAction {
            tx_index: 1,
            action_index: 0,
            opaque_bytes: &act3a,
        }],
    )
    .unwrap();
    live.publish_tick().unwrap();
    assert_eq!(live.total_entries_count(), 4);

    // Reorg back to common ancestor 104; catch-up gate MUST engage (HTTP 503).
    let reorg = live.reorg_to(104).unwrap();
    assert_eq!(reorg.evicted_entries_count, 2);
    assert_eq!(reorg.total_entries_count, 2);
    assert!(reorg.is_catching_up);
    assert!(matches!(
        live.publish_tick(),
        Err(RegistryError::CatchingUp { .. })
    ));
    live.begin_catch_up(108);

    // Replay Fork B: blocks 105..=108.
    live.ingest_nu9_block(
        105,
        block_hash(2, 105),
        &[BlockAction {
            tx_index: 1,
            action_index: 0,
            opaque_bytes: &act2b,
        }],
    )
    .unwrap();
    assert!(live.is_catching_up());
    for h in 106..=107 {
        live.ingest_nu9_block(h, block_hash(2, h), &[]).unwrap();
        assert!(live.is_catching_up());
    }
    live.ingest_nu9_block(
        108,
        block_hash(2, 108),
        &[BlockAction {
            tx_index: 1,
            action_index: 0,
            opaque_bytes: &act3b,
        }],
    )
    .unwrap();
    assert!(!live.is_catching_up());
    let live_snap = live.publish_tick().unwrap().clone();

    // Fresh genesis replay of Fork B MUST match byte-identically.
    let mut fresh = RegistryPublisher::new(cfg).unwrap();
    fresh
        .ingest_nu9_block(
            100,
            block_hash(0, 100),
            &[BlockAction {
                tx_index: 1,
                action_index: 0,
                opaque_bytes: &act0,
            }],
        )
        .unwrap();
    for h in 101..=103 {
        fresh.ingest_nu9_block(h, block_hash(0, h), &[]).unwrap();
    }
    fresh
        .ingest_nu9_block(
            104,
            block_hash(0, 104),
            &[BlockAction {
                tx_index: 1,
                action_index: 0,
                opaque_bytes: &act1,
            }],
        )
        .unwrap();
    fresh
        .ingest_nu9_block(
            105,
            block_hash(2, 105),
            &[BlockAction {
                tx_index: 1,
                action_index: 0,
                opaque_bytes: &act2b,
            }],
        )
        .unwrap();
    for h in 106..=107 {
        fresh.ingest_nu9_block(h, block_hash(2, h), &[]).unwrap();
    }
    fresh
        .ingest_nu9_block(
            108,
            block_hash(2, 108),
            &[BlockAction {
                tx_index: 1,
                action_index: 0,
                opaque_bytes: &act3b,
            }],
        )
        .unwrap();
    let fresh_snap = fresh.publish_tick().unwrap();

    assert_eq!(live_snap.running_hash, fresh_snap.running_hash);
    assert_eq!(
        live_snap.total_entries_count,
        fresh_snap.total_entries_count
    );
    assert_eq!(live_snap.tables.len(), 1);
    assert_eq!(
        live_snap.tables[0].rows_sha256,
        fresh_snap.tables[0].rows_sha256
    );
    assert_eq!(
        live_snap.tables[0].rows_bytes(),
        fresh_snap.tables[0].rows_bytes()
    );
}

#[test]
fn registry_duplicate_promotion_across_forks_and_confirmations() {
    // P1: 3 inclusive confirmations => anchor_height = tip - 2.
    assert_eq!(target_anchor_height_for_tip(1), None);
    assert_eq!(target_anchor_height_for_tip(2), Some(0));
    assert_eq!(target_anchor_height_for_tip(106), Some(104));
    assert_eq!(latest_tick_anchor_for_tip(105, 100), Some(100));
    assert_eq!(latest_tick_anchor_for_tip(106, 100), Some(104));
    assert_eq!(latest_tick_anchor_for_tip(109, 100), Some(104));
    assert_eq!(latest_tick_anchor_for_tip(110, 100), Some(108));

    let cfg = RegistryConfig::new("regtest", TEST_GENESIS, 100, 1).with_dedup_seed((7, 9));
    let mut reg = RegistryPublisher::new(cfg).unwrap();

    let key_k = make_valid_ek(100);
    let key_m = make_valid_ek(200);
    let digest_k = key_k.digest(&TEST_GENESIS);
    let digest_m = key_m.digest(&TEST_GENESIS);
    let act_k = encode_registration_action(&key_k);
    let act_m = encode_registration_action(&key_m);

    // Block 100: empty anchor.
    reg.ingest_nu9_block(100, block_hash(0, 100), &[]).unwrap();
    // Fork A: K arrives at 101 (rank 0) and is duplicated at 102 (ignored as dup).
    reg.ingest_nu9_block(
        101,
        block_hash(1, 101),
        &[BlockAction {
            tx_index: 1,
            action_index: 0,
            opaque_bytes: &act_k,
        }],
    )
    .unwrap();
    let dup_out = reg
        .ingest_nu9_block(
            102,
            block_hash(1, 102),
            &[BlockAction {
                tx_index: 1,
                action_index: 0,
                opaque_bytes: &act_k,
            }],
        )
        .unwrap();
    assert_eq!(dup_out.duplicate_entries_count, 1);
    assert_eq!(reg.lookup_rank(&digest_k), Some(0));

    // Reorg back to 100; K must be evicted so Fork B can promote K at rank 1 after M.
    reg.reorg_to(100).unwrap();
    assert_eq!(reg.lookup_rank(&digest_k), None);

    reg.ingest_nu9_block(
        101,
        block_hash(2, 101),
        &[BlockAction {
            tx_index: 1,
            action_index: 0,
            opaque_bytes: &act_m,
        }],
    )
    .unwrap();
    let promoted = reg
        .ingest_nu9_block(
            102,
            block_hash(2, 102),
            &[BlockAction {
                tx_index: 1,
                action_index: 0,
                opaque_bytes: &act_k,
            }],
        )
        .unwrap();
    assert_eq!(promoted.accepted_entries_count, 1);
    assert_eq!(promoted.duplicate_entries_count, 0);
    assert_eq!(reg.lookup_rank(&digest_m), Some(0));
    assert_eq!(reg.lookup_rank(&digest_k), Some(1));
}

#[test]
fn registry_rejects_reorg_beyond_finality_depth() {
    let cfg = RegistryConfig::new("regtest", TEST_GENESIS, 0, 1).with_dedup_seed((1, 2));
    let mut reg = RegistryPublisher::new(cfg).unwrap();
    for h in 0..=(FINALITY_DEPTH_BLOCKS + 5) {
        reg.ingest_nu9_block(h, block_hash(0, h), &[]).unwrap();
    }
    let err = reg.reorg_to(0).unwrap_err();
    assert!(matches!(
        err,
        RegistryError::ReorgExceedsFinalityDepth { .. }
    ));
}

#[test]
fn discovery_adaptive_day_seal_and_count_seal() {
    // 1. Quiet empty chain stays open instead of creating empty daily spans (Item 2 / PIR-C2).
    let cfg = DiscoveryConfig::new(TEST_GENESIS, 100, 4).unwrap();
    let mut day_pub = DiscoveryPublisher::new(cfg).unwrap();
    for offset in 0..(DISCOVERY_SPAN_BLOCKS_MAX + 50) {
        let h = 100 + offset;
        let out = day_pub.ingest_block(h, block_hash(0, h), &[]).unwrap();
        assert!(!out.span_sealed_on_block);
    }
    assert_eq!(day_pub.active_epochs_count(), 1);
    let seal_h = 100 + DISCOVERY_SPAN_BLOCKS_MAX + 50;
    let first_payload = make_discovery_payload([0x99u8; 32], 1);
    let sealed_out = day_pub
        .ingest_block(
            seal_h,
            block_hash(0, seal_h),
            &[disc_action(1, 0, 1, first_payload.as_slice())],
        )
        .unwrap();
    assert!(sealed_out.span_sealed_on_block);
    assert_eq!(day_pub.epoch_bounds(0).unwrap(), (100, seal_h, true));
    let next_h = seal_h + 1;
    let out = day_pub
        .ingest_block(next_h, block_hash(0, next_h), &[])
        .unwrap();
    assert_eq!(out.epoch_id, Some(1));
    assert_eq!(day_pub.active_epochs_count(), 2);

    // 2. Count-seal trigger: 2,048 indexed actions seals span 0.
    let mut count_pub = DiscoveryPublisher::new(cfg).unwrap();
    let mut h = 100u32;
    let mut seq = 1u32;
    while count_pub.active_epochs_count() == 0 || !count_pub.epoch_bounds(0).unwrap().2 {
        let payloads: Vec<[u8; DISCOVERY_ACTION_BYTES as usize]> = (0..256)
            .map(|_| {
                let s = seq;
                seq += 1;
                let mut tag = [0u8; 32];
                tag[..4].copy_from_slice(&s.to_le_bytes());
                make_discovery_payload(tag, s)
            })
            .collect();
        let actions: Vec<DiscoveryBlockAction<'_>> = payloads
            .iter()
            .enumerate()
            .map(|(idx, p)| {
                disc_action(1, idx as u32, u64::from(h) * 300 + idx as u64, p.as_slice())
            })
            .collect();
        count_pub
            .ingest_block(h, block_hash(0, h), &actions)
            .unwrap();
        h += 1;
    }
    let entries = count_pub.epoch_entries_count(0).unwrap();
    assert!(entries >= DISCOVERY_SPAN_ENTRIES_TARGET);
    assert!(count_pub.epoch_bounds(0).unwrap().2);
    let next_out = count_pub.ingest_block(h, block_hash(0, h), &[]).unwrap();
    assert_eq!(next_out.epoch_id, Some(1));
}

#[test]
fn discovery_bucket_segments_overflow_reorg_and_genesis_parity() {
    let cfg = DiscoveryConfig::new(TEST_GENESIS, 50, 2).unwrap();
    let mut live = DiscoveryPublisher::new(cfg).unwrap();
    let hot_tag = [0x77u8; 32];

    // Block 50: 6 duplicate-tag entries occupy segment 0 (4 slots) + segment 1 (2 slots).
    let b50_payloads: Vec<[u8; DISCOVERY_ACTION_BYTES as usize]> = (0..6u32)
        .map(|i| make_discovery_payload(hot_tag, i + 1))
        .collect();
    let b50_actions: Vec<DiscoveryBlockAction<'_>> = b50_payloads
        .iter()
        .enumerate()
        .map(|(i, p)| disc_action(1, i as u32, 10 + i as u64, p.as_slice()))
        .collect();
    let out50 = live
        .ingest_block(50, block_hash(0, 50), &b50_actions)
        .unwrap();
    assert_eq!(out50.accepted_entries_count, 6);

    // Block 51 (Fork A): 3 more duplicate-tag entries -> total 9 across 3 segments (4, 4, 1).
    let b51a_payloads: Vec<[u8; DISCOVERY_ACTION_BYTES as usize]> = (0..3u32)
        .map(|i| make_discovery_payload(hot_tag, 100 + i))
        .collect();
    let b51a_actions: Vec<DiscoveryBlockAction<'_>> = b51a_payloads
        .iter()
        .enumerate()
        .map(|(i, p)| disc_action(1, i as u32, 20 + i as u64, p.as_slice()))
        .collect();
    live.ingest_block(51, block_hash(1, 51), &b51a_actions)
        .unwrap();

    let built_a = live.build_span_tables(0).unwrap();
    assert_eq!(built_a.n_buckets, 1);
    assert_eq!(built_a.segments.len(), 1);
    assert_eq!(built_a.pir_entries_count, 4);
    assert_eq!(built_a.spill_entries_count, 5);
    assert_eq!(built_a.entries_count, 9);

    // Reorg back to 50 -> rolls back to 6 entries and closes catch-up gate.
    let reorg = live.reorg_to(50).unwrap();
    assert_eq!(reorg.truncated_entries_count, 3);
    assert!(reorg.is_catching_up);
    assert_eq!(live.epoch_entries_count(0).unwrap(), 6);
    live.begin_catch_up(51);

    // Replay Fork B at 51 with 1 entry -> total 7 (4 in PIR seg 0, 3 in spill), matches fresh replay.
    let b51b_payload = make_discovery_payload(hot_tag, 999);
    let b51b_actions = [disc_action(1, 0, 30, b51b_payload.as_slice())];
    live.ingest_block(51, block_hash(2, 51), &b51b_actions)
        .unwrap();
    assert!(!live.is_catching_up());

    let mut fresh = DiscoveryPublisher::new(cfg).unwrap();
    fresh
        .ingest_block(50, block_hash(0, 50), &b50_actions)
        .unwrap();
    fresh
        .ingest_block(51, block_hash(2, 51), &b51b_actions)
        .unwrap();

    let live_built = live.build_span_tables(0).unwrap();
    let fresh_built = fresh.build_span_tables(0).unwrap();
    assert_eq!(live.running_hash(), fresh.running_hash());
    assert_eq!(live_built.segments.len(), 1);
    assert_eq!(live_built, fresh_built);
    assert_eq!(live_built.pir_entries_count, 4);
    assert_eq!(live_built.spill_entries_count, 3);

    assert!(matches!(
        live.reorg_to(52),
        Err(DiscoveryError::InvalidReorgAncestor { .. })
    ));
}

#[test]
fn atomic_publication_store_2slot_ring_gc_and_reload() {
    let dir = tempfile::tempdir().unwrap();
    let mut store = IronwoodPublicationStore::open(dir.path()).unwrap();

    let reg_engine = IronwoodPirEngine::mock(PirDomain::Registry, TEST_GENESIS);
    let disc_engine = IronwoodPirEngine::mock(PirDomain::Discovery, TEST_GENESIS);

    let mut reg = RegistryPublisher::new(
        RegistryConfig::new("regtest", TEST_GENESIS, 100, 1).with_dedup_seed((3, 4)),
    )
    .unwrap();
    let mut disc =
        DiscoveryPublisher::new(DiscoveryConfig::new(TEST_GENESIS, 100, 2).unwrap()).unwrap();

    // Tick 1 at height 100
    let ek0 = make_valid_ek(1);
    let act0 = encode_registration_action(&ek0);
    let disc0 = make_discovery_payload([1u8; 32], 1);
    reg.ingest_nu9_block(
        100,
        block_hash(0, 100),
        &[BlockAction {
            tx_index: 1,
            action_index: 0,
            opaque_bytes: &act0,
        }],
    )
    .unwrap();
    disc.ingest_block(100, block_hash(0, 100), &[disc_action(2, 0, 50, &disc0)])
        .unwrap();
    reg.publish_tick().unwrap();
    let reg_pub_1 = store.publish_registry_snapshot(&reg_engine, &reg).unwrap();
    let disc_pub_1 = store
        .publish_discovery_snapshot(&disc_engine, &mut disc)
        .unwrap();
    let sid_reg_1 = reg_pub_1.tables[0].descriptor.session_id;
    let map_obj_1 = reg_pub_1.map_object.clone();

    // Tick 2 at height 104
    for h in 101..=103 {
        reg.ingest_nu9_block(h, block_hash(0, h), &[]).unwrap();
        disc.ingest_block(h, block_hash(0, h), &[]).unwrap();
    }
    let ek1 = make_valid_ek(2);
    let act1 = encode_registration_action(&ek1);
    let disc1 = make_discovery_payload([2u8; 32], 2);
    reg.ingest_nu9_block(
        104,
        block_hash(0, 104),
        &[BlockAction {
            tx_index: 1,
            action_index: 0,
            opaque_bytes: &act1,
        }],
    )
    .unwrap();
    disc.ingest_block(104, block_hash(0, 104), &[disc_action(2, 0, 51, &disc1)])
        .unwrap();
    reg.publish_tick().unwrap();
    let reg_pub_2 = store.publish_registry_snapshot(&reg_engine, &reg).unwrap();
    let _disc_pub_2 = store
        .publish_discovery_snapshot(&disc_engine, &mut disc)
        .unwrap();
    let sid_reg_2 = reg_pub_2.tables[0].descriptor.session_id;
    assert_ne!(sid_reg_1, sid_reg_2);
    // Both active (tick 2) and previous (tick 1) sessions are retained.
    assert!(store.find_registry_session(sid_reg_2).is_some());
    assert!(store.find_registry_session(sid_reg_1).is_some());

    // Tick 3 at height 108 -> evicts tick 1 from the 2-slot [active, previous] ring!
    for h in 105..=107 {
        reg.ingest_nu9_block(h, block_hash(0, h), &[]).unwrap();
        disc.ingest_block(h, block_hash(0, h), &[]).unwrap();
    }
    let ek2 = make_valid_ek(3);
    let act2 = encode_registration_action(&ek2);
    reg.ingest_nu9_block(
        108,
        block_hash(0, 108),
        &[BlockAction {
            tx_index: 1,
            action_index: 0,
            opaque_bytes: &act2,
        }],
    )
    .unwrap();
    disc.ingest_block(108, block_hash(0, 108), &[]).unwrap();
    reg.publish_tick().unwrap();
    let reg_pub_3 = store.publish_registry_snapshot(&reg_engine, &reg).unwrap();
    let disc_pub_3 = store
        .publish_discovery_snapshot(&disc_engine, &mut disc)
        .unwrap();
    let sid_reg_3 = reg_pub_3.tables[0].descriptor.session_id;

    assert!(store.find_registry_session(sid_reg_3).is_some());
    assert!(store.find_registry_session(sid_reg_2).is_some());
    assert!(store.find_registry_session(sid_reg_1).is_none());
    // Evicted object from tick 1 is refused & garbage-collected on disk.
    assert!(matches!(
        store.read_object(&map_obj_1),
        Err(StoreError::ObjectNotFound { .. })
    ));
    assert!(!dir.path().join("objects").join(&map_obj_1.sha256).exists());

    // Catching-up flag refuses publication until cleared.
    reg.begin_catch_up(120);
    assert!(matches!(
        store.publish_registry_snapshot(&reg_engine, &reg),
        Err(StoreError::CatchingUp)
    ));
    disc.begin_catch_up(120);
    assert!(matches!(
        store.publish_discovery_snapshot(&disc_engine, &mut disc),
        Err(StoreError::CatchingUp)
    ));

    // Reopen store from disk (simulating pir-query-server restart) and verify PIR query round-trip!
    drop(store);
    let mut reopened = IronwoodPublicationStore::open(dir.path()).unwrap();
    assert_eq!(reopened.active_registry().unwrap().map.anchor_height, 108);
    assert_eq!(reopened.previous_registry().unwrap().map.anchor_height, 104);
    assert_eq!(
        reopened.active_discovery().unwrap().map.anchor_height,
        disc_pub_3.map.anchor_height
    );
    assert_eq!(
        reopened.previous_discovery().unwrap().map.anchor_height,
        104
    );
    assert_eq!(disc_pub_1.map.anchor_height, 100);

    let prepared = reopened
        .load_or_prepare_registry_table(&reg_engine, sid_reg_3)
        .unwrap()
        .expect("active registry table reloads");
    assert_eq!(prepared.public_setup.len(), P8_PUBLIC_SETUP_BYTES as usize);
    let table_rows = reopened
        .read_object(
            &reopened
                .find_registry_session(sid_reg_3)
                .unwrap()
                .rows_object,
        )
        .unwrap();
    assert_eq!(table_rows.len(), TABLE_BYTES as usize);

    // End-to-end client verification of rank 2 (ek2) from reloaded table!
    let verifier = PkiLookupVerifier::new(TEST_GENESIS, reg_engine.clone());
    let addr = SlotAddress::from_rank(2);
    let (secret, raw_query) = reg_engine.prepare_client_query(addr.row_index).unwrap();
    let mut scratch = vec![0u64; 8_192];
    let raw_reply = reg_engine
        .evaluate_query(&prepared.data, &raw_query, &mut scratch)
        .unwrap();
    let row = reg_engine
        .decode_client_reply(&secret, &prepared.public_setup, &raw_reply)
        .unwrap();
    let entry =
        ironwood_shared::decode_row_entry(&row, &TEST_GENESIS, 3, addr, &ek2.digest(&TEST_GENESIS))
            .unwrap();
    assert_eq!(entry.ek, ek2);
    let _ = verifier;
}

#[cfg(feature = "native-reinspiring")]
#[test]
fn native_p8_store_publish_and_reloaded_query_roundtrip() {
    let dir = tempfile::tempdir().unwrap();
    let mut store = IronwoodPublicationStore::open(dir.path()).unwrap();
    let reg_engine = IronwoodPirEngine::native_p8(PirDomain::Registry, TEST_GENESIS);

    let mut reg = RegistryPublisher::new(
        RegistryConfig::new("regtest", TEST_GENESIS, 100, 1).with_dedup_seed((5, 6)),
    )
    .unwrap();
    let ek0 = make_valid_ek(777);
    let act0 = encode_registration_action(&ek0);
    reg.ingest_nu9_block(
        100,
        block_hash(0, 100),
        &[BlockAction {
            tx_index: 1,
            action_index: 0,
            opaque_bytes: &act0,
        }],
    )
    .unwrap();
    reg.publish_tick().unwrap();

    let published = store.publish_registry_snapshot(&reg_engine, &reg).unwrap();
    assert_eq!(
        published.tables[0].descriptor.state,
        ironwood_shared::TableState::Open
    );
    let session_id = published.tables[0].descriptor.session_id;

    let mut reopened = IronwoodPublicationStore::open(dir.path()).unwrap();
    let prepared = reopened
        .load_or_prepare_registry_table(&reg_engine, session_id)
        .unwrap()
        .expect("native P8 table reloads and matches public_sha256");

    let addr = SlotAddress::from_rank(0);
    let (secret, raw_query) = reg_engine.prepare_client_query(addr.row_index).unwrap();
    let mut scratch = vec![0u64; 8_192];
    let raw_reply = reg_engine
        .evaluate_query(&prepared.data, &raw_query, &mut scratch)
        .unwrap();
    let row = reg_engine
        .decode_client_reply(&secret, &prepared.public_setup, &raw_reply)
        .unwrap();
    let entry =
        ironwood_shared::decode_row_entry(&row, &TEST_GENESIS, 1, addr, &ek0.digest(&TEST_GENESIS))
            .unwrap();
    assert_eq!(entry.ek, ek0);
}

#[cfg(feature = "chain")]
mod chain_tests {
    use super::*;
    use crate::chain_sync::{ChainFuture, IronwoodChainCoordinator, IronwoodChainSource};
    use crate::error::PublisherError;
    use crate::service::{DiscoveryPublisherConfig, RegistryPublisherConfig};
    use crate::store::PublicationRingState;
    use std::collections::HashMap;
    use std::sync::{Arc, RwLock};
    use zakura_server_chain::ironwood::{
        DiscoveryPayload, IronwoodBlockPayloads, RegistrationPayload,
    };

    struct MockChainSource {
        blocks: RwLock<HashMap<u32, IronwoodBlockPayloads>>,
    }

    impl MockChainSource {
        fn new() -> Self {
            Self {
                blocks: RwLock::new(HashMap::new()),
            }
        }

        fn put(&self, block: IronwoodBlockPayloads) {
            self.blocks.write().unwrap().insert(block.height, block);
        }
    }

    impl IronwoodChainSource for MockChainSource {
        fn block_hash_at(&self, height: u32) -> ChainFuture<'_, [u8; 32]> {
            let hash = self
                .blocks
                .read()
                .unwrap()
                .get(&height)
                .map(|b| b.block_hash);
            Box::pin(async move {
                hash.ok_or_else(|| PublisherError::ChainSync(format!("missing block {height}")))
            })
        }

        fn block_payloads(&self, height: u32) -> ChainFuture<'_, IronwoodBlockPayloads> {
            let block = self.blocks.read().unwrap().get(&height).cloned();
            Box::pin(async move {
                block.ok_or_else(|| PublisherError::ChainSync(format!("missing block {height}")))
            })
        }
    }

    fn mk_block(
        fork: u8,
        height: u32,
        prev_hash: [u8; 32],
        ek: Option<&EncapsulationKey>,
        disc_tag: Option<[u8; 32]>,
    ) -> IronwoodBlockPayloads {
        let registrations = ek
            .map(|k| {
                vec![RegistrationPayload {
                    height,
                    tx_index: 1,
                    action_index: 0,
                    encapsulation_key: *k.as_bytes(),
                }]
            })
            .unwrap_or_default();
        let discoveries = disc_tag
            .map(|tag| {
                vec![DiscoveryPayload {
                    height,
                    tx_index: 2,
                    action_index: 0,
                    action_pos: u64::from(height) * 4,
                    nullifier: [0x01u8; 32],
                    cmx: [0x02u8; 32],
                    ephemeral_key: [0x03u8; 32],
                    enc_ciphertext_prefix: [0x04u8; 52],
                    kem_ciphertext: [0x11u8; KEM_CIPHERTEXT_BYTES as usize],
                    tag,
                }]
            })
            .unwrap_or_default();
        IronwoodBlockPayloads {
            height,
            block_hash: block_hash(fork, height),
            prev_block_hash: prev_hash,
            ironwood_tree_size: u64::from(height) * 4 + 1,
            registrations,
            discoveries,
            malformed_registrations: 0,
        }
    }

    #[tokio::test]
    async fn chain_coordinator_cold_sync_3_confirmations_and_reorg() {
        let dir = tempfile::tempdir().unwrap();
        let store = IronwoodPublicationStore::open(dir.path()).unwrap();
        let reg = RegistryPublisher::new(
            RegistryConfig::new("regtest", TEST_GENESIS, 100, 1).with_dedup_seed((1, 2)),
        )
        .unwrap();
        let disc =
            DiscoveryPublisher::new(DiscoveryConfig::new(TEST_GENESIS, 100, 2).unwrap()).unwrap();
        let mut coord = IronwoodChainCoordinator::new(
            reg,
            disc,
            IronwoodPirEngine::mock(PirDomain::Registry, TEST_GENESIS),
            IronwoodPirEngine::mock(PirDomain::Discovery, TEST_GENESIS),
            store,
        );

        let source = MockChainSource::new();
        let ek100 = make_valid_ek(100);
        let ek104a = make_valid_ek(1041);
        let ek104b = make_valid_ek(1042);

        // Populate Fork A: heights 100..=107.
        let mut prev = block_hash(0, 99);
        for h in 100..=107 {
            let ek = match h {
                100 => Some(&ek100),
                104 => Some(&ek104a),
                _ => None,
            };
            let tag = (h == 105).then_some([0xAAu8; 32]);
            let b = mk_block(1, h, prev, ek, tag);
            prev = b.block_hash;
            source.put(b);
        }

        // Sync to tip = 107 => target anchor = 105 (3 inclusive confirmations),
        // latest 4-block Registry tick = 104, Discovery anchor = 105.
        let out = coord.sync_to_tip(&source, 107).await.unwrap();
        assert_eq!(out.target_anchor_height, Some(105));
        assert_eq!(out.blocks_ingested, 6);
        assert!(out.registry_published);
        assert!(out.discovery_published);
        assert!(!out.is_catching_up);
        assert_eq!(
            coord.store().active_registry().unwrap().map.anchor_height,
            104
        );
        assert_eq!(
            coord
                .store()
                .active_registry()
                .unwrap()
                .map
                .total_entries_count,
            2
        );
        assert_eq!(
            coord.store().active_discovery().unwrap().map.anchor_height,
            105
        );
        assert_eq!(
            coord
                .store()
                .active_discovery()
                .unwrap()
                .map
                .total_entries_count,
            1
        );

        // Now reorg heights 103..=107 onto Fork B with ek104b and a different discovery tag.
        let mut prev_b = block_hash(1, 102);
        for h in 103..=107 {
            let ek = (h == 104).then_some(&ek104b);
            let tag = (h == 105).then_some([0xBBu8; 32]);
            let b = mk_block(2, h, prev_b, ek, tag);
            prev_b = b.block_hash;
            source.put(b);
        }

        let out_reorg = coord.sync_to_tip(&source, 107).await.unwrap();
        assert_eq!(out_reorg.reorg_common_ancestor, Some(102));
        assert!(out_reorg.registry_published);
        assert!(out_reorg.discovery_published);
        assert!(!out_reorg.is_catching_up);
        assert_eq!(
            coord.registry().lookup_rank(&ek104b.digest(&TEST_GENESIS)),
            Some(1)
        );
        assert_eq!(
            coord.registry().lookup_rank(&ek104a.digest(&TEST_GENESIS)),
            None
        );
        let _ = Arc::new(0u8);
    }

    #[test]
    fn publisher_service_config_static_validation() {
        let dir = tempfile::tempdir().unwrap();
        let reg = RegistryPublisherConfig {
            listen: "127.0.0.1:18098".parse().unwrap(),
            data_dir: dir.path().join("reg"),
            network: "regtest".to_owned(),
            genesis_hash_hex: hex::encode(TEST_GENESIS),
            activation_height: 100,
            data_tables_capacity_max: None,
            native_p8: false,
        };
        reg.validate().unwrap();
        let mut bad_reg = reg;
        bad_reg.data_dir = "relative/path".into();
        assert!(bad_reg.validate().is_err());

        let disc = DiscoveryPublisherConfig {
            listen: "127.0.0.1:18099".parse().unwrap(),
            data_dir: dir.path().join("disc"),
            genesis_hash_hex: hex::encode(TEST_GENESIS),
            activation_height: 100,
            discovery_epochs_capacity_max: None,
            native_p8: false,
        };
        disc.validate().unwrap();
        let mut bad_disc = disc;
        bad_disc.genesis_hash_hex = "ZZ".repeat(32);
        assert!(bad_disc.validate().is_err());
    }

    #[tokio::test]
    async fn independent_registry_and_discovery_coordinators_and_remote_store_apply() {
        let reg_dir = tempfile::tempdir().unwrap();
        let disc_dir = tempfile::tempdir().unwrap();
        let remote_dir = tempfile::tempdir().unwrap();
        let reg_engine = IronwoodPirEngine::mock(PirDomain::Registry, TEST_GENESIS);
        let disc_engine = IronwoodPirEngine::mock(PirDomain::Discovery, TEST_GENESIS);

        let source = MockChainSource::new();
        let mut prev = block_hash(0, 99);
        for h in 100..=106u32 {
            let ek = (h == 100).then(|| make_valid_ek(100));
            let tag = (h == 101).then_some([0x55u8; 32]);
            let blk = mk_block(1, h, prev, ek.as_ref(), tag);
            prev = blk.block_hash;
            source.put(blk);
        }

        let mut reg_coord = IronwoodChainCoordinator::new_registry_only(
            RegistryPublisher::new(RegistryConfig::new("regtest", TEST_GENESIS, 100, 4)).unwrap(),
            reg_engine.clone(),
            IronwoodPublicationStore::open(reg_dir.path()).unwrap(),
        );
        let reg_out = reg_coord.sync_to_tip(&source, 106).await.unwrap();
        assert!(reg_coord.is_ready() && reg_out.registry_published && !reg_out.discovery_published);
        assert!(reg_coord.store().active_discovery().is_none());

        let mut disc_coord = IronwoodChainCoordinator::new_discovery_only(
            DiscoveryPublisher::new(DiscoveryConfig::new(TEST_GENESIS, 100, 4).unwrap()).unwrap(),
            disc_engine.clone(),
            IronwoodPublicationStore::open(disc_dir.path()).unwrap(),
        );
        let disc_out = disc_coord.sync_to_tip(&source, 106).await.unwrap();
        assert!(
            disc_coord.is_ready() && disc_out.discovery_published && !disc_out.registry_published
        );
        assert!(disc_coord.store().active_registry().is_none());

        // Copy retained objects via root readers into a fresh remote store and apply state.
        let state_bytes = IronwoodPublicationStore::read_state_json_from_root(reg_dir.path())
            .unwrap()
            .unwrap();
        let remote_state: PublicationRingState = serde_json::from_slice(&state_bytes).unwrap();
        let remote_objs = remote_dir.path().join("objects");
        std::fs::create_dir_all(&remote_objs).unwrap();
        for obj in remote_state.all_object_references() {
            let bytes = IronwoodPublicationStore::read_retained_object_from_root(
                reg_dir.path(),
                &obj.sha256,
            )
            .unwrap();
            std::fs::write(remote_objs.join(&obj.sha256), &bytes).unwrap();
        }
        let mut remote_store = IronwoodPublicationStore::open(remote_dir.path()).unwrap();
        // Reject wrong genesis, missing tables, and bad rank-index length.
        assert!(remote_store
            .apply_remote_state(
                remote_state.clone(),
                PirDomain::Registry,
                reg_engine.profile_id(),
                [0x99u8; 32],
            )
            .is_err());
        let mut missing_tables = remote_state.clone();
        missing_tables
            .registry
            .active
            .as_mut()
            .unwrap()
            .tables
            .clear();
        assert!(remote_store
            .apply_remote_state(
                missing_tables,
                PirDomain::Registry,
                reg_engine.profile_id(),
                TEST_GENESIS,
            )
            .is_err());
        let mut bad_rank = remote_state.clone();
        bad_rank
            .registry
            .active
            .as_mut()
            .unwrap()
            .rank_index_object
            .bytes = 72;
        assert!(remote_store
            .apply_remote_state(
                bad_rank,
                PirDomain::Registry,
                reg_engine.profile_id(),
                TEST_GENESIS,
            )
            .is_err());
        assert!(remote_store
            .apply_remote_state(
                remote_state.clone(),
                PirDomain::Registry,
                reg_engine.profile_id(),
                TEST_GENESIS,
            )
            .unwrap());
        assert!(!remote_store
            .apply_remote_state(
                remote_state.clone(),
                PirDomain::Registry,
                reg_engine.profile_id(),
                TEST_GENESIS,
            )
            .unwrap());
        assert_eq!(
            remote_store.active_registry().unwrap().map_sha256,
            reg_coord.store().active_registry().unwrap().map_sha256
        );
        // Reject empty ring erasing an active publication and rollback deeper than FINALITY_DEPTH_BLOCKS (1,000).
        assert!(remote_store
            .apply_remote_state(
                PublicationRingState::default(),
                PirDomain::Registry,
                reg_engine.profile_id(),
                TEST_GENESIS,
            )
            .is_err());
        for h in 107..=1120u32 {
            let blk = mk_block(1, h, prev, None, None);
            prev = blk.block_hash;
            source.put(blk);
        }
        while reg_coord
            .store()
            .active_registry()
            .unwrap()
            .map
            .anchor_height
            < 1110
        {
            reg_coord.sync_to_tip(&source, 1120).await.unwrap();
        }
        let fin_bytes = IronwoodPublicationStore::read_state_json_from_root(reg_dir.path())
            .unwrap()
            .unwrap();
        let fin_state: PublicationRingState = serde_json::from_slice(&fin_bytes).unwrap();
        for obj in fin_state.all_object_references() {
            let bytes = IronwoodPublicationStore::read_retained_object_from_root(
                reg_dir.path(),
                &obj.sha256,
            )
            .unwrap();
            std::fs::write(remote_objs.join(&obj.sha256), &bytes).unwrap();
        }
        assert!(remote_store
            .apply_remote_state(
                fin_state,
                PirDomain::Registry,
                reg_engine.profile_id(),
                TEST_GENESIS,
            )
            .unwrap());
        let rollback_err = remote_store
            .apply_remote_state(
                remote_state,
                PirDomain::Registry,
                reg_engine.profile_id(),
                TEST_GENESIS,
            )
            .unwrap_err()
            .to_string();
        assert!(rollback_err.contains("finality depth"), "{rollback_err}");

        // Reject mutating a Final Discovery span on a lower-height rollback within FINALITY_DEPTH_BLOCKS.
        let mk_span = |eid: u32, start: u32, end: u32, tag_byte: u8| {
            let entry = ironwood_shared::DiscoveryEntry {
                tag: ironwood_shared::DiscoveryTag::from_bytes([tag_byte; 32]),
                height: start,
                tx_index: 1,
                action_index: 0,
                action_pos: u64::from(eid),
                nullifier: [tag_byte; 32],
                cmx: [tag_byte; 32],
                ephemeral_key: [tag_byte; 32],
                enc_ciphertext_prefix: [tag_byte; 52],
                kem_ciphertext: [tag_byte; KEM_CIPHERTEXT_BYTES as usize],
            };
            let b = ironwood_shared::build_discovery_scope_tables(&TEST_GENESIS, eid, &[entry])
                .unwrap();
            ironwood_shared::store::DiscoverySpanPublish::Built(
                ironwood_shared::store::DiscoverySpanInput {
                    epoch_id: eid,
                    start_height: start,
                    end_height: end,
                    entries_count: 1,
                    pir_entries_count: b.pir_entries_count,
                    spill_entries_count: 0,
                    spill_bytes: Vec::new(),
                    spill_sha256: b.spill_sha256,
                    n_buckets: b.n_buckets,
                    scope_seed: b.scope_seed,
                    segments: b.segments,
                },
            )
        };
        let span0_end = 100 + ironwood_shared::DISCOVERY_SPAN_BLOCKS_MAX - 1;
        let mk_two_span_disc = |dir: &std::path::Path, anchor: u32, span0_tag: u8| {
            let mut s = IronwoodPublicationStore::open(dir).unwrap();
            s.commit_discovery_publication(
                &disc_engine,
                ironwood_shared::store::DiscoveryPublishInput {
                    genesis_hash: TEST_GENESIS,
                    activation_height: 100,
                    anchor_height: anchor,
                    anchor_hash: block_hash(1, anchor),
                    total_entries_count: 2,
                    running_hash: ironwood_shared::running_hash_initial(),
                    spans: vec![
                        mk_span(0, 100, span0_end, span0_tag),
                        mk_span(1, span0_end + 1, anchor, 0x77),
                    ],
                },
            )
            .unwrap();
        };
        let (fin_disc_a, fin_disc_b, fin_disc_dst) = (
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
        );
        let fin_anchor = span0_end + ironwood_shared::FINALITY_DEPTH_BLOCKS + 12;
        mk_two_span_disc(fin_disc_a.path(), fin_anchor, 0x33);
        mk_two_span_disc(fin_disc_b.path(), fin_anchor - 4, 0x44);
        let copy_state_objs = |src: &std::path::Path,
                               dst: &std::path::Path|
         -> PublicationRingState {
            let bytes = IronwoodPublicationStore::read_state_json_from_root(src)
                .unwrap()
                .unwrap();
            let st: PublicationRingState = serde_json::from_slice(&bytes).unwrap();
            let objs = dst.join("objects");
            std::fs::create_dir_all(&objs).unwrap();
            for obj in st.all_object_references() {
                let b = IronwoodPublicationStore::read_retained_object_from_root(src, &obj.sha256)
                    .unwrap();
                std::fs::write(objs.join(&obj.sha256), &b).unwrap();
            }
            st
        };
        let st_a = copy_state_objs(fin_disc_a.path(), fin_disc_dst.path());
        assert_eq!(
            st_a.discovery.active.as_ref().unwrap().map.epochs[0].state,
            ironwood_shared::TableState::Final
        );
        let mut fin_disc_store = IronwoodPublicationStore::open(fin_disc_dst.path()).unwrap();
        assert!(fin_disc_store
            .apply_remote_state(
                st_a,
                PirDomain::Discovery,
                disc_engine.profile_id(),
                TEST_GENESIS,
            )
            .unwrap());
        let st_b = copy_state_objs(fin_disc_b.path(), fin_disc_dst.path());
        let fin_err = fin_disc_store
            .apply_remote_state(
                st_b,
                PirDomain::Discovery,
                disc_engine.profile_id(),
                TEST_GENESIS,
            )
            .unwrap_err()
            .to_string();
        assert!(fin_err.contains("finalized discovery span 0"), "{fin_err}");

        // Reject multi-chunk Discovery publications with cross-boundary gaps or truncated final chunks.
        let (mc_src, mc_dst) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let base_pub = copy_state_objs(fin_disc_a.path(), mc_src.path());
        let template_epoch = base_pub.discovery.active.as_ref().unwrap().epochs[0].clone();
        let seg_tpl = template_epoch.segments[0].clone();
        let mk_epoch = |eid: u32, start: u32, end: u32, state: ironwood_shared::TableState| {
            let mut seg = seg_tpl.clone();
            seg.descriptor = ironwood_shared::DiscoverySegmentDescriptor::new(
                &TEST_GENESIS,
                eid,
                seg.descriptor.bucket,
                seg.descriptor.segment,
                seg.descriptor.seed,
                1,
                seg.descriptor.rows_sha256,
                seg.descriptor.public_sha256,
            )
            .unwrap();
            let mut ep = template_epoch.clone();
            ep.descriptor.epoch_id = eid;
            ep.descriptor.start_height = start;
            ep.descriptor.end_height = end;
            ep.descriptor.entries_count = 1;
            ep.descriptor.pir_entries_count = 1;
            ep.descriptor.state = state;
            ep.descriptor.tables = vec![seg.descriptor.clone()];
            ep.segments = vec![seg];
            ep
        };
        let span_len = ironwood_shared::DISCOVERY_SPAN_BLOCKS_MAX;
        let anchor_mc = 100 + 256 * span_len;
        let full_epochs: Vec<_> = (0..=256u32)
            .map(|i| {
                let start = 100 + i * span_len;
                let end = if i < 256 {
                    start + span_len - 1
                } else {
                    anchor_mc
                };
                let state = if i == 256 {
                    ironwood_shared::TableState::Open
                } else if anchor_mc >= end + ironwood_shared::FINALITY_DEPTH_BLOCKS {
                    ironwood_shared::TableState::Final
                } else {
                    ironwood_shared::TableState::Closed
                };
                mk_epoch(i, start, end, state)
            })
            .collect();
        let write_mc_state = |dst: &std::path::Path,
                              c0_eps: &[ironwood_shared::store::StoredDiscoveryEpoch],
                              c1_eps: &[ironwood_shared::store::StoredDiscoveryEpoch],
                              declared_total: u64|
         -> PublicationRingState {
            let objs = dst.join("objects");
            std::fs::create_dir_all(&objs).unwrap();
            let store_obj = |b: &[u8]| {
                let mut r = seg_tpl.rows_object.clone();
                r.sha256 = hex::encode(ironwood_shared::sha256_bytes(b));
                r.bytes = b.len() as u64;
                std::fs::write(objs.join(&r.sha256), b).unwrap();
                r
            };
            let c0 = ironwood_shared::DiscoveryMapChunkDocument {
                protocol: ironwood_shared::DISCOVERY_PROTOCOL_ID.to_owned(),
                genesis_hash: TEST_GENESIS,
                chunk_id: 0,
                chunk_size: ironwood_shared::MAP_CHUNK_DESCRIPTORS_MAX,
                epochs: c0_eps.iter().map(|e| e.descriptor.clone()).collect(),
            };
            let c1 = ironwood_shared::DiscoveryMapChunkDocument {
                protocol: ironwood_shared::DISCOVERY_PROTOCOL_ID.to_owned(),
                genesis_hash: TEST_GENESIS,
                chunk_id: 1,
                chunk_size: ironwood_shared::MAP_CHUNK_DESCRIPTORS_MAX,
                epochs: c1_eps.iter().map(|e| e.descriptor.clone()).collect(),
            };
            let (c0_bytes, c0_sha) = c0.to_canonical_json_with_sha256().unwrap();
            let (c1_bytes, c1_sha) = c1.to_canonical_json_with_sha256().unwrap();
            let map = ironwood_shared::DiscoveryMapDocument {
                protocol: ironwood_shared::DISCOVERY_PROTOCOL_ID.to_owned(),
                profile: disc_engine.profile_id().to_owned(),
                genesis_hash: TEST_GENESIS,
                activation_height: 100,
                span_blocks_max: ironwood_shared::DISCOVERY_SPAN_BLOCKS_MAX,
                span_entries_target: ironwood_shared::DISCOVERY_SPAN_ENTRIES_TARGET,
                anchor_height: anchor_mc,
                anchor_hash: block_hash(1, anchor_mc),
                total_entries_count: declared_total,
                running_hash: ironwood_shared::running_hash_initial(),
                chunk_size: ironwood_shared::MAP_CHUNK_DESCRIPTORS_MAX,
                chunks_count: 2,
                chunk_sha256s: vec![c0_sha, c1_sha],
                tail_chunk_id: Some(1),
                epochs: c1.epochs.clone(),
            };
            let (map_bytes, map_sha256) = map.to_canonical_json_with_sha256().unwrap();
            for r in [&seg_tpl.rows_object, &seg_tpl.setup_object] {
                let b = IronwoodPublicationStore::read_retained_object_from_root(
                    fin_disc_a.path(),
                    &r.sha256,
                )
                .unwrap();
                std::fs::write(objs.join(&r.sha256), &b).unwrap();
            }
            let mut stored_epochs = c0_eps.to_vec();
            stored_epochs.extend_from_slice(c1_eps);
            let mut st = PublicationRingState::default();
            st.discovery.active = Some(ironwood_shared::store::StoredDiscoveryPublication {
                map,
                map_sha256,
                map_object: store_obj(&map_bytes),
                chunk_objects: vec![store_obj(&c0_bytes), store_obj(&c1_bytes)],
                epochs: stored_epochs,
            });
            st
        };
        let mut mc_store = IronwoodPublicationStore::open(mc_dst.path()).unwrap();
        // Cross-boundary gap: chunk 0 has only epoch 0 while chunk 1 starts at epoch 256.
        let gap_state =
            write_mc_state(mc_dst.path(), &full_epochs[0..1], &full_epochs[256..257], 2);
        assert!(mc_store
            .apply_remote_state(
                gap_state,
                PirDomain::Discovery,
                disc_engine.profile_id(),
                TEST_GENESIS,
            )
            .is_err());
        // Truncated final chunk: full chunk 0 (256 epochs) + chunk 1 missing declared total entries.
        let trunc_state = write_mc_state(
            mc_dst.path(),
            &full_epochs[0..256],
            &full_epochs[256..257],
            258,
        );
        assert!(mc_store
            .apply_remote_state(
                trunc_state,
                PirDomain::Discovery,
                disc_engine.profile_id(),
                TEST_GENESIS,
            )
            .is_err());
        // Valid contiguous 2-chunk publication succeeds.
        let valid_mc = write_mc_state(
            mc_dst.path(),
            &full_epochs[0..256],
            &full_epochs[256..257],
            257,
        );
        assert!(mc_store
            .apply_remote_state(
                valid_mc,
                PirDomain::Discovery,
                disc_engine.profile_id(),
                TEST_GENESIS,
            )
            .unwrap());

        // Reject Discovery publications with invalid row_counts geometry before activation.
        let disc_bytes = IronwoodPublicationStore::read_state_json_from_root(disc_dir.path())
            .unwrap()
            .unwrap();
        let mut bad_disc: PublicationRingState = serde_json::from_slice(&disc_bytes).unwrap();
        let disc_remote_dir = tempfile::tempdir().unwrap();
        let disc_objs = disc_remote_dir.path().join("objects");
        std::fs::create_dir_all(&disc_objs).unwrap();
        for obj in bad_disc.all_object_references() {
            let bytes = IronwoodPublicationStore::read_retained_object_from_root(
                disc_dir.path(),
                &obj.sha256,
            )
            .unwrap();
            std::fs::write(disc_objs.join(&obj.sha256), &bytes).unwrap();
        }
        bad_disc.discovery.active.as_mut().unwrap().epochs[0].segments[0]
            .row_counts
            .truncate(10);
        let mut disc_remote = IronwoodPublicationStore::open(disc_remote_dir.path()).unwrap();
        assert!(disc_remote
            .apply_remote_state(
                bad_disc,
                PirDomain::Discovery,
                disc_engine.profile_id(),
                TEST_GENESIS,
            )
            .is_err());
    }

    #[tokio::test]
    async fn priority2_spill_33_tags_dynamic_growth_split_gates_shorter_fork_and_activation_reorg()
    {
        // 1. Dynamic growth past 16 spans & Registry 2^32 capacity validation (PIR-C2 / PIR-C3).
        let unbounded_reg = RegistryConfig::unbounded("regtest", TEST_GENESIS, 100);
        assert_eq!(
            unbounded_reg.validate().unwrap(),
            ironwood_shared::REGISTRY_MAX_TOTAL_ENTRIES
        );
        let mut unbounded_disc =
            DiscoveryPublisher::new(DiscoveryConfig::unbounded(TEST_GENESIS, 100)).unwrap();
        let mut h = 100u32;
        for span_idx in 0..20u32 {
            let p = make_discovery_payload([span_idx.wrapping_add(1) as u8; 32], span_idx);
            unbounded_disc
                .ingest_block(
                    h,
                    block_hash(0, h),
                    &[disc_action(1, 0, u64::from(h), p.as_slice())],
                )
                .unwrap();
            h += 1;
            for _ in 1..DISCOVERY_SPAN_BLOCKS_MAX {
                unbounded_disc
                    .ingest_block(h, block_hash(0, h), &[])
                    .unwrap();
                h += 1;
            }
        }
        assert!(unbounded_disc.active_epochs_count() >= 20);

        // 2. 33 identical tags through coordinator publish cleanly with public spill file (PIR-C1).
        let dir = tempfile::tempdir().unwrap();
        let store = IronwoodPublicationStore::open(dir.path()).unwrap();
        let reg = RegistryPublisher::new(
            RegistryConfig::unbounded("regtest", TEST_GENESIS, 100).with_dedup_seed((1, 2)),
        )
        .unwrap();
        let disc = DiscoveryPublisher::new(DiscoveryConfig::unbounded(TEST_GENESIS, 100)).unwrap();
        let mut coord = IronwoodChainCoordinator::new(
            reg,
            disc,
            IronwoodPirEngine::mock(PirDomain::Registry, TEST_GENESIS),
            IronwoodPirEngine::mock(PirDomain::Discovery, TEST_GENESIS),
            store,
        );

        let source = MockChainSource::new();
        let hot_tag = [0x99u8; 32];
        let mut prev = block_hash(0, 99);
        for height in 100..=110 {
            let mut blk = mk_block(1, height, prev, None, None);
            if height == 105 {
                blk.discoveries = (0..33u32)
                    .map(|i| DiscoveryPayload {
                        height,
                        tx_index: 2,
                        action_index: i,
                        action_pos: 1000 + u64::from(i),
                        nullifier: [0x01; 32],
                        cmx: [0x02; 32],
                        ephemeral_key: [0x03; 32],
                        enc_ciphertext_prefix: [0x04; 52],
                        kem_ciphertext: [0x11; KEM_CIPHERTEXT_BYTES as usize],
                        tag: hot_tag,
                    })
                    .collect();
                blk.ironwood_tree_size = 1033;
            }
            prev = blk.block_hash;
            source.put(blk);
        }

        let out = coord.sync_to_tip(&source, 110).await.unwrap();
        assert!(!out.registry_catching_up);
        assert!(!out.discovery_catching_up);
        let active_disc = coord.store().active_discovery().unwrap();
        let ep0 = &active_disc.epochs[0].descriptor;
        assert_eq!(ep0.entries_count, 33);
        assert_eq!(ep0.pir_entries_count, 4);
        assert_eq!(ep0.spill_entries_count, 29);
        assert!(active_disc.epochs[0].spill_object.is_some());

        // 3. Shorter canonical fork rollback clears catch-up and publishes at tip 106 (PIR-M3).
        let mut prev_short = block_hash(1, 102);
        for height in 103..=106 {
            let blk = mk_block(3, height, prev_short, None, Some([0x77u8; 32]));
            prev_short = blk.block_hash;
            source.put(blk);
        }
        let out_short = coord.sync_to_tip(&source, 106).await.unwrap();
        assert_eq!(out_short.target_anchor_height, Some(104));
        assert!(!out_short.registry_catching_up);
        assert!(!out_short.discovery_catching_up);
        assert_eq!(
            coord.store().active_discovery().unwrap().map.anchor_height,
            104
        );

        // 4. Activation-block fork resets to pre-activation and replays cleanly (PIR-H12).
        let mut prev_act = block_hash(0, 99);
        for height in 100..=106 {
            let blk = mk_block(4, height, prev_act, Some(&make_valid_ek(height)), None);
            prev_act = blk.block_hash;
            source.put(blk);
        }
        let out_act = coord.sync_to_tip(&source, 106).await.unwrap();
        assert!(!out_act.registry_catching_up);
        assert!(!out_act.discovery_catching_up);
        assert_eq!(
            coord.store().active_registry().unwrap().map.anchor_height,
            104
        );
        assert_eq!(
            coord
                .store()
                .active_registry()
                .unwrap()
                .map
                .total_entries_count,
            5
        );

        // 5. Split catch-up gates: Discovery fault leaves Registry gate open (PIR-C4).
        let bad_disc = mk_block(4, 105, block_hash(9, 104), None, Some([0xCC; 32]));
        source.put(bad_disc);
        let err = coord.sync_to_tip(&source, 107).await;
        assert!(err.is_err());
        assert!(!coord.store().is_registry_catching_up());
        assert!(coord.store().is_discovery_catching_up());
    }
}
