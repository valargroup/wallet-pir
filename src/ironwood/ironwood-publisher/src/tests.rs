use ironwood_shared::{
    decode_discovery_overflow, discovery_row_index, encode_discovery_action, encode_ek_base64url,
    encode_registration_action, sha256_bytes, DiscoveryTag, EncapsulationKey, IronwoodPirEngine,
    PirBackend, PirDomain, PkiLookupVerifier, SlotAddress, DISCOVERY_ROW_ENTRIES_COUNT_MAX,
    DISCOVERY_SPAN_BLOCKS_MAX, DISCOVERY_SPAN_ENTRIES_TARGET, FINALITY_DEPTH_BLOCKS, KEY_BYTES,
    ML_KEM_768_POLY_BYTES, P8_PUBLIC_SETUP_BYTES, SOLO_REGISTRATION_FEE_ZAT, TABLE_BYTES,
};

use crate::discovery::{DiscoveryConfig, DiscoveryPublisher};
use crate::error::{DiscoveryError, RegistryError, RelayError, StoreError};
use crate::registry::{
    latest_tick_anchor_for_tip, target_anchor_height_for_tip, BlockAction, RegistryConfig,
    RegistryPublisher,
};
use crate::relay::{
    derive_salted_client_id, solve_pow_challenge, validate_registration_bundle_actions,
    AdmissionProof, BenefactorRelay, BroadcastBatchStatus, HttpSubmitRequest,
    InMemoryDuplicateChecker, RelayConfig, StatelessPowPolicy,
};
use crate::store::IronwoodPublicationStore;

const TEST_GENESIS: [u8; 32] = [0x42u8; 32];

/// Deterministically constructs a valid FIPS 203 ML-KEM-768 encapsulation key from `seed`.
fn make_valid_ek(seed: u32) -> EncapsulationKey {
    let mut bytes = [0u8; KEY_BYTES as usize];
    // Every 12-bit coefficient < 3329: keeping each byte <= 0x0c ensures c0, c1 <= 0x0c0c = 3084 < 3329.
    for (i, slot) in bytes[..ML_KEM_768_POLY_BYTES as usize]
        .iter_mut()
        .enumerate()
    {
        let mixed = seed.wrapping_mul(2654435761).wrapping_add(i as u32 * 31) ^ (seed >> 3);
        *slot = (mixed % 12) as u8;
    }
    bytes[ML_KEM_768_POLY_BYTES as usize..].copy_from_slice(&sha256_bytes(&seed.to_le_bytes()));
    EncapsulationKey::from_bytes(bytes).expect("constructed key satisfies FIPS 203 modulus < 3329")
}

fn block_hash(fork: u8, height: u32) -> [u8; 32] {
    let mut input = [0u8; 5];
    input[0] = fork;
    input[1..5].copy_from_slice(&height.to_le_bytes());
    sha256_bytes(&input)
}

fn make_discovery_payload(tag: [u8; 16], seed: u32) -> [u8; 1_120] {
    let mut kem_ct = [0u8; 1_088];
    let mut hint = [0u8; 16];
    let h = sha256_bytes(&seed.to_le_bytes());
    kem_ct[..32].copy_from_slice(&h);
    hint.copy_from_slice(&h[..16]);
    encode_discovery_action(&kem_ct, DiscoveryTag::from_bytes(tag), &hint)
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
    // 1. Day-seal trigger: 3,456 consecutive blocks seal span 0 even with 0 entries.
    let cfg = DiscoveryConfig::new(TEST_GENESIS, 100, 4).unwrap();
    let mut day_pub = DiscoveryPublisher::new(cfg).unwrap();
    for offset in 0..DISCOVERY_SPAN_BLOCKS_MAX {
        let h = 100 + offset;
        let out = day_pub.ingest_block(h, block_hash(0, h), &[]).unwrap();
        if offset + 1 < DISCOVERY_SPAN_BLOCKS_MAX {
            assert!(!out.span_sealed_on_block);
        } else {
            assert!(out.span_sealed_on_block);
        }
    }
    assert_eq!(day_pub.active_epochs_count(), 1);
    assert_eq!(
        day_pub.epoch_bounds(0).unwrap(),
        (100, 100 + DISCOVERY_SPAN_BLOCKS_MAX - 1, true)
    );
    // Next block opens span 1.
    let next_h = 100 + DISCOVERY_SPAN_BLOCKS_MAX;
    let out = day_pub
        .ingest_block(next_h, block_hash(0, next_h), &[])
        .unwrap();
    assert_eq!(out.epoch_id, Some(1));
    assert_eq!(day_pub.active_epochs_count(), 2);

    // 2. Count-seal trigger: 10,000 indexed actions (including overflow!) seals span 0.
    let mut count_pub = DiscoveryPublisher::new(cfg).unwrap();
    let mut h = 100u32;
    let mut seq = 1u32;
    // Feed 250 discovery actions per block: 40 blocks * 250 = 10,000 actions.
    while count_pub.active_epochs_count() == 0 || !count_pub.epoch_bounds(0).unwrap().2 {
        let payloads: Vec<[u8; 1_120]> = (0..250)
            .map(|_| {
                let s = seq;
                seq += 1;
                let mut tag = [0u8; 16];
                tag[..4].copy_from_slice(&s.to_le_bytes());
                make_discovery_payload(tag, s)
            })
            .collect();
        let actions: Vec<BlockAction<'_>> = payloads
            .iter()
            .enumerate()
            .map(|(idx, p)| BlockAction {
                tx_index: 1,
                action_index: idx as u32,
                opaque_bytes: p.as_slice(),
            })
            .collect();
        count_pub
            .ingest_block(h, block_hash(0, h), &actions)
            .unwrap();
        h += 1;
    }
    let (entries, overflow) = count_pub.epoch_counts(0).unwrap();
    assert!(entries + overflow >= DISCOVERY_SPAN_ENTRIES_TARGET);
    assert!(count_pub.epoch_bounds(0).unwrap().2);
    let next_out = count_pub.ingest_block(h, block_hash(0, h), &[]).unwrap();
    assert_eq!(next_out.epoch_id, Some(1));
}

#[test]
fn discovery_lossless_overflow_reorg_and_genesis_parity() {
    let cfg = DiscoveryConfig::new(TEST_GENESIS, 50, 2).unwrap();
    let mut live = DiscoveryPublisher::new(cfg).unwrap();

    // Find 10 distinct tags that all map to row 0 in epoch 0 (takes ~40k hashes, < 5ms).
    let mut colliding_tags: Vec<[u8; 16]> = Vec::new();
    let mut nonce = 1u64;
    while colliding_tags.len() < 10 {
        let mut tag = [0u8; 16];
        tag[..8].copy_from_slice(&nonce.to_le_bytes());
        if discovery_row_index(&TEST_GENESIS, 0, DiscoveryTag::from_bytes(tag)) == 0 {
            colliding_tags.push(tag);
        }
        nonce += 1;
    }

    // Block 50: 7 entries fill all 7 slots of row 0.
    let b50_payloads: Vec<[u8; 1_120]> = colliding_tags[..7]
        .iter()
        .enumerate()
        .map(|(i, &tag)| make_discovery_payload(tag, i as u32 + 1))
        .collect();
    let b50_actions: Vec<BlockAction<'_>> = b50_payloads
        .iter()
        .enumerate()
        .map(|(i, p)| BlockAction {
            tx_index: 1,
            action_index: i as u32,
            opaque_bytes: p.as_slice(),
        })
        .collect();
    let out50 = live
        .ingest_block(50, block_hash(0, 50), &b50_actions)
        .unwrap();
    assert_eq!(
        out50.accepted_entries_count,
        DISCOVERY_ROW_ENTRIES_COUNT_MAX
    );
    assert_eq!(out50.overflow_entries_count, 0);

    // Block 51 (Fork A): 3 more entries on row 0 -> lossless overflow!
    let b51a_payloads: Vec<[u8; 1_120]> = colliding_tags[7..10]
        .iter()
        .enumerate()
        .map(|(i, &tag)| make_discovery_payload(tag, i as u32 + 100))
        .collect();
    let b51a_actions: Vec<BlockAction<'_>> = b51a_payloads
        .iter()
        .enumerate()
        .map(|(i, p)| BlockAction {
            tx_index: 1,
            action_index: i as u32,
            opaque_bytes: p.as_slice(),
        })
        .collect();
    let out51a = live
        .ingest_block(51, block_hash(1, 51), &b51a_actions)
        .unwrap();
    assert_eq!(out51a.accepted_entries_count, 0);
    assert_eq!(out51a.overflow_entries_count, 3);
    assert_eq!(live.total_overflow_count(), 3);

    let (ov_bytes, ov_sha) = live.build_span_overflow(0).unwrap();
    assert_eq!(sha256_bytes(&ov_bytes), ov_sha);
    let decoded_ov = decode_discovery_overflow(&ov_bytes, 3, 50, 51).unwrap();
    assert_eq!(decoded_ov.len(), 3);
    assert_eq!(
        decoded_ov[0].tag,
        DiscoveryTag::from_bytes(colliding_tags[7])
    );
    assert_eq!(
        decoded_ov[2].tag,
        DiscoveryTag::from_bytes(colliding_tags[9])
    );

    // Reorg back to 50 -> overflow rolls back to 0 and catch-up gate closes.
    let reorg = live.reorg_to(50).unwrap();
    assert_eq!(reorg.truncated_overflow_count, 3);
    assert!(reorg.is_catching_up);
    assert_eq!(live.total_overflow_count(), 0);
    assert_eq!(live.epoch_counts(0).unwrap(), (7, 0));

    // Replay Fork B at 51 with only 1 overflow entry -> clears catch-up & matches fresh replay.
    let b51b_payload = make_discovery_payload(colliding_tags[8], 999);
    let b51b_actions = [BlockAction {
        tx_index: 1,
        action_index: 0,
        opaque_bytes: b51b_payload.as_slice(),
    }];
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

    let (live_tbl, live_meta) = live.build_span_table(0).unwrap();
    let (fresh_tbl, fresh_meta) = fresh.build_span_table(0).unwrap();
    let (live_ov, live_ov_sha) = live.build_span_overflow(0).unwrap();
    let (fresh_ov, fresh_ov_sha) = fresh.build_span_overflow(0).unwrap();

    assert_eq!(live.running_hash(), fresh.running_hash());
    assert_eq!(live_meta.rows_sha256, fresh_meta.rows_sha256);
    assert_eq!(live_tbl, fresh_tbl);
    assert_eq!(live_ov_sha, fresh_ov_sha);
    assert_eq!(live_ov, fresh_ov);
    assert_eq!(live_meta.overflow_count, 1);

    // Reorg beyond finality depth fails cleanly.
    assert!(matches!(
        live.reorg_to(52),
        Err(DiscoveryError::InvalidReorgAncestor { .. })
    ));
}

#[test]
fn relay_pow_dedup_sorted_batch_and_p5_reorg_recovery() {
    let secret = [0x99u8; 32];
    let policy = StatelessPowPolicy::for_testing(secret, "relay-test", "regtest", 8, 600).unwrap();
    let mut cfg = RelayConfig::with_defaults(TEST_GENESIS);
    cfg.batch_entries_min = 2;
    cfg.batch_entries_max = 4;
    cfg.client_submissions_per_hour = 2;
    cfg.queue_lifetime_seconds = 1_000;

    let mut relay = BenefactorRelay::new(cfg, policy, InMemoryDuplicateChecker::new()).unwrap();
    let salt = [0x55u8; 32];
    let client_a = derive_salted_client_id(&salt, "client-a");
    let client_b = derive_salted_client_id(&salt, "client-b");
    let now = 1_700_000_000u64;

    // Submit 2 keys from client_a using valid stateless PoW.
    let ek1 = make_valid_ek(11);
    let ek2 = make_valid_ek(22);
    let ek3 = make_valid_ek(33);
    let d1 = ek1.digest(&TEST_GENESIS);
    let d2 = ek2.digest(&TEST_GENESIS);
    let d3 = ek3.digest(&TEST_GENESIS);

    // Unknown fields in HttpSubmitRequest MUST fail closed.
    let bad_json = r#"{"ek":"abc","challenge":{},"nonce":0,"receiver":"secret"}"#;
    assert!(serde_json::from_str::<HttpSubmitRequest>(bad_json).is_err());

    let ch1 = relay.policy().issue_challenge(d1, now);
    let n1 = solve_pow_challenge(&ch1, 100_000).expect("8-bit PoW solves quickly");

    // Tampered MAC rejected with 400.
    let mut bad_ch = ch1.clone();
    bad_ch.mac_hex = "00".repeat(32);
    let bad_err = relay
        .submit(
            ek1.clone(),
            client_a,
            &AdmissionProof::Pow {
                challenge: bad_ch,
                nonce: n1,
            },
            now,
        )
        .unwrap_err();
    assert_eq!(bad_err.http_status_code(), 400);

    // Valid submit succeeds.
    let r1 = relay
        .submit_base64url(
            &encode_ek_base64url(&ek1),
            client_a,
            &AdmissionProof::Pow {
                challenge: ch1.clone(),
                nonce: n1,
            },
            now,
        )
        .unwrap();
    assert_eq!(r1.digest, d1);
    assert_eq!(r1.queued_entries_count, 1);

    // Duplicate key rejected with 409.
    let dup = relay
        .submit(
            ek1.clone(),
            client_b,
            &AdmissionProof::Pow {
                challenge: ch1,
                nonce: n1,
            },
            now,
        )
        .unwrap_err();
    assert!(matches!(dup, RelayError::DuplicateKey));
    assert_eq!(dup.http_status_code(), 409);

    // Second key from client_a succeeds; third hits client hourly quota (429).
    let ch2 = relay.policy().issue_challenge(d2, now);
    let n2 = solve_pow_challenge(&ch2, 100_000).unwrap();
    relay
        .submit(
            ek2.clone(),
            client_a,
            &AdmissionProof::Pow {
                challenge: ch2,
                nonce: n2,
            },
            now,
        )
        .unwrap();

    let ch3 = relay.policy().issue_challenge(d3, now);
    let n3 = solve_pow_challenge(&ch3, 100_000).unwrap();
    let quota_err = relay
        .submit(
            ek3.clone(),
            client_a,
            &AdmissionProof::Pow {
                challenge: ch3.clone(),
                nonce: n3,
            },
            now,
        )
        .unwrap_err();
    assert!(matches!(quota_err, RelayError::ClientQuotaExceeded { .. }));
    assert_eq!(quota_err.http_status_code(), 429);

    // Client B submits ek3.
    relay
        .submit(
            ek3.clone(),
            client_b,
            &AdmissionProof::Pow {
                challenge: ch3,
                nonce: n3,
            },
            now,
        )
        .unwrap();
    assert_eq!(relay.queued_entries_count(), 3);

    // Flush batch -> sorted ascending by KeyDigest, exact ZIP 317 fee.
    let plan = relay.try_flush_min_batch(now).unwrap().unwrap();
    assert_eq!(plan.actions_count(), 3);
    assert_eq!(SOLO_REGISTRATION_FEE_ZAT, 4_000);
    assert_eq!(plan.required_fee_zat(), 3 * SOLO_REGISTRATION_FEE_ZAT);
    assert!(plan.digests()[0] < plan.digests()[1]);
    assert!(plan.digests()[1] < plan.digests()[2]);

    // Validate bundle rejects payment outputs and mixed discovery actions.
    let action_slices: Vec<&[u8]> = plan.actions().iter().map(|a| a.as_slice()).collect();
    assert_eq!(
        validate_registration_bundle_actions(&action_slices, &TEST_GENESIS, false).unwrap(),
        3
    );
    assert!(matches!(
        validate_registration_bundle_actions(&action_slices, &TEST_GENESIS, true),
        Err(RelayError::MixedRegistrationAndPayment { .. })
    ));
    let disc_payload = make_discovery_payload([7u8; 16], 1);
    let mut mixed = action_slices.clone();
    mixed.push(&disc_payload);
    assert!(matches!(
        validate_registration_bundle_actions(&mixed, &TEST_GENESIS, false),
        Err(RelayError::MixedRegistrationAndPayment { .. })
    ));

    // P5 Reorg Recovery: record broadcast, confirm at height 105, then reorg back to 102.
    let txid = sha256_bytes(b"batch-tx-1");
    relay.record_broadcast(&plan, txid, now);
    assert_eq!(relay.tracked_batches().len(), 1);
    assert_eq!(
        relay.tracked_batches()[0].status,
        BroadcastBatchStatus::PendingMempool
    );

    relay.on_block_confirmed(105, block_hash(1, 105), &[txid], plan.digests());
    assert!(matches!(
        relay.tracked_batches()[0].status,
        BroadcastBatchStatus::Confirmed { height: 105, .. }
    ));

    // Suppose ek1 ended up registered independently on the winning fork, while ek2 & ek3 were orphaned.
    relay.duplicate_checker_mut().insert(d1);

    let recovery = relay.on_chain_reorg(102, block_hash(2, 102), now + 60);
    assert_eq!(recovery.orphaned_batches_count, 1);
    assert_eq!(recovery.already_registered_skipped, 1);
    assert_eq!(recovery.reenqueued_keys_count, 2);
    assert_eq!(recovery.expired_keys_dropped, 0);
    assert!(recovery.note_refresh_required);
    assert!(relay.funding_note_state().needs_refresh);
    assert_eq!(relay.queued_entries_count(), 2);

    // Refresh shielded funding notes on the winning chain and re-flush orphaned keys!
    relay.mark_funding_notes_refreshed(102, block_hash(2, 102));
    assert!(!relay.funding_note_state().needs_refresh);
    assert_eq!(relay.funding_note_state().generation, 1);

    let replan = relay.try_flush_min_batch(now + 65).unwrap().unwrap();
    assert_eq!(replan.actions_count(), 2);
    assert!(replan.digests().contains(&d2));
    assert!(replan.digests().contains(&d3));
    assert!(!replan.digests().contains(&d1));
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
    let disc0 = make_discovery_payload([1u8; 16], 1);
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
    disc.ingest_block(
        100,
        block_hash(0, 100),
        &[BlockAction {
            tx_index: 2,
            action_index: 0,
            opaque_bytes: &disc0,
        }],
    )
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
    let disc1 = make_discovery_payload([2u8; 16], 2);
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
    disc.ingest_block(
        104,
        block_hash(0, 104),
        &[BlockAction {
            tx_index: 2,
            action_index: 0,
            opaque_bytes: &disc1,
        }],
    )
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
    use crate::service::IronwoodPublisherConfig;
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
        disc_tag: Option<[u8; 16]>,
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
                    kem_ciphertext: [0x11u8; 1_088],
                    tag,
                    hint: [0x22u8; 16],
                }]
            })
            .unwrap_or_default();
        IronwoodBlockPayloads {
            height,
            block_hash: block_hash(fork, height),
            prev_block_hash: prev_hash,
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
            let tag = (h == 105).then_some([0xAAu8; 16]);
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
            let tag = (h == 105).then_some([0xBBu8; 16]);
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
        let valid = IronwoodPublisherConfig {
            listen: "127.0.0.1:18099".parse().unwrap(),
            data_dir: dir.path().to_path_buf(),
            network: "regtest".to_owned(),
            genesis_hash_hex: hex::encode(TEST_GENESIS),
            activation_height: 100,
            data_tables_capacity_max: 4,
            discovery_epochs_capacity_max: 4,
            native_p8: false,
        };
        valid.validate().unwrap();

        let mut relative_dir = valid.clone();
        relative_dir.data_dir = "relative/path".into();
        assert!(relative_dir.validate().is_err());

        let mut bad_hex = valid;
        bad_hex.genesis_hash_hex = "ZZ".repeat(32);
        assert!(bad_hex.validate().is_err());
    }
}
