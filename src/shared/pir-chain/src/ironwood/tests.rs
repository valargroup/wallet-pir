//! Unit tests for live `zakurad` PR `#3098` NU9 Opaque Action Payloads for Ironwood
//! (Variant 2, fixed `1,600` bytes) decoding, global `action_pos` tracking, FIPS 203
//! ML-KEM-1024 validation, `ZTxIdIrnPaylLeaf` / `ZTxIdIrnPaylList` digests, and RPC block
//! readers.

use blake2b_simd::Params as Blake2bParams;
use serde_json::{Value, json};

use super::*;

fn valid_encapsulation_key(seed: u8) -> [u8; REGISTRATION_KEY_BYTES] {
    let mut encapsulation_key = [0u8; REGISTRATION_KEY_BYTES];
    for (chunk_index, packed_pair) in encapsulation_key[..ML_KEM_1024_POLY_BYTES]
        .chunks_exact_mut(3)
        .enumerate()
    {
        let even_coeff = ((chunk_index as u16) + u16::from(seed)) % ML_KEM_MODULUS_Q;
        let odd_coeff = ML_KEM_MODULUS_Q - 1;
        packed_pair[0] = (even_coeff & 0xff) as u8;
        packed_pair[1] = ((even_coeff >> 8) as u8 & 0x0f) | (((odd_coeff & 0x0f) as u8) << 4);
        packed_pair[2] = (odd_coeff >> 4) as u8;
    }
    encapsulation_key[ML_KEM_1024_POLY_BYTES..].fill(seed);
    encapsulation_key
}

fn zkr1_payload(encapsulation_key: &[u8; REGISTRATION_KEY_BYTES]) -> Vec<u8> {
    let mut payload = Vec::with_capacity(REGISTRATION_PAYLOAD_LEN);
    payload.extend_from_slice(&REGISTRATION_MAGIC);
    payload.extend_from_slice(encapsulation_key);
    payload.extend_from_slice(&[0u8; REGISTRATION_PADDING_BYTES]);
    payload
}

fn discovery_payload(ciphertext_fill: u8, tag: [u8; DISCOVERY_TAG_BYTES]) -> Vec<u8> {
    let mut payload = Vec::with_capacity(DISCOVERY_PAYLOAD_LEN);
    payload.extend_from_slice(&[ciphertext_fill; DISCOVERY_KEM_CIPHERTEXT_BYTES]);
    payload.extend_from_slice(&tag);
    payload
}

fn variant_two_action_json(seed: u8, opaque_payload: Option<&[u8]>) -> Value {
    let mut enc_ct = vec![seed.wrapping_add(0x40); FULL_ENC_CIPHERTEXT_BYTES];
    for (i, byte) in enc_ct[..COMPACT_CIPHERTEXT_PREFIX_BYTES]
        .iter_mut()
        .enumerate()
    {
        *byte = seed.wrapping_add(i as u8);
    }
    let mut obj = serde_json::Map::new();
    obj.insert("nullifier".into(), json!(hex::encode([seed; 32])));
    obj.insert("cmx".into(), json!(hex::encode([seed.wrapping_add(1); 32])));
    obj.insert(
        "ephemeralKey".into(),
        json!(hex::encode([seed.wrapping_add(2); 32])),
    );
    obj.insert("encCiphertext".into(), json!(hex::encode(&enc_ct)));
    if let Some(payload) = opaque_payload {
        obj.insert("opaquePayload".into(), json!(hex::encode(payload)));
    }
    Value::Object(obj)
}

fn variant_two_tx(entries: &[Vec<u8>], seed_base: u8, include_digest: bool) -> Value {
    let actions: Vec<Value> = entries
        .iter()
        .enumerate()
        .map(|(i, p)| variant_two_action_json(seed_base.wrapping_add(i as u8), Some(p)))
        .collect();
    let mut ironwood = serde_json::Map::new();
    ironwood.insert("actions".into(), Value::Array(actions));
    if include_digest {
        let slices: Vec<&[u8]> = entries.iter().map(Vec::as_slice).collect();
        let digest = ironwood_opaque_payload_digest(&slices).unwrap();
        ironwood.insert(
            "ironwood_opaque_payloads_digest".into(),
            json!(hex::encode(digest)),
        );
    }
    json!({
        "valuePoolDeltas": [{"bundleType": 4, "bundleVariant": 2, "valueDelta": 0}],
        "ironwood": Value::Object(ironwood),
    })
}

fn variant_zero_tx(action_count: usize, seed_base: u8) -> Value {
    let actions: Vec<Value> = (0..action_count)
        .map(|i| variant_two_action_json(seed_base.wrapping_add(i as u8), None))
        .collect();
    json!({
        "valuePoolDeltas": [{"bundleType": 4, "bundleVariant": 0, "valueDelta": 0}],
        "ironwood": {"actions": actions},
    })
}

fn sample_block(height: u32, tree_size: u64, transactions: Vec<Value>) -> Value {
    let mut block_hash = [0x00u8; 32];
    block_hash[0] = 0xab;
    block_hash[31] = 0x01;
    let mut prev_block_hash = [0x00u8; 32];
    prev_block_hash[0] = 0xcd;
    prev_block_hash[31] = 0x02;
    json!({
        "height": height,
        "hash": crate::hash::display(&block_hash),
        "previousblockhash": crate::hash::display(&prev_block_hash),
        "trees": {"ironwood": {"size": tree_size}},
        "tx": transactions,
    })
}

#[test]
fn payload_leaf_and_list_digests_match_fixed_1600_nu9_personalizations() {
    assert_eq!(
        &OPAQUE_PAYLOAD_ENTRY_HASH_PERSONALIZATION,
        b"ZTxIdIrnPaylLeaf"
    );
    assert_eq!(&OPAQUE_PAYLOAD_DIGEST_PERSONALIZATION, b"ZTxIdIrnPaylList");

    let first = vec![0x11u8; OPAQUE_PAYLOAD_LEN];
    let second = vec![0x22u8; OPAQUE_PAYLOAD_LEN];

    let leaf_first = Blake2bParams::new()
        .hash_length(32)
        .personal(b"ZTxIdIrnPaylLeaf")
        .hash(&first);
    let leaf_second = Blake2bParams::new()
        .hash_length(32)
        .personal(b"ZTxIdIrnPaylLeaf")
        .hash(&second);

    assert_eq!(
        opaque_payload_entry_hash(&first).unwrap(),
        leaf_first.as_bytes()
    );

    // No compactSize length prefix is hashed into ZTxIdIrnPaylList.
    let mut list_state = Blake2bParams::new()
        .hash_length(32)
        .personal(b"ZTxIdIrnPaylList")
        .to_state();
    list_state.update(leaf_first.as_bytes());
    list_state.update(leaf_second.as_bytes());
    assert_eq!(
        ironwood_opaque_payload_digest(&[&first, &second]).unwrap(),
        list_state.finalize().as_bytes()
    );

    for bad_len in [0usize, 1, 1_599, 1_601, 2_048] {
        let bad = vec![0u8; bad_len];
        assert!(opaque_payload_entry_hash(&bad).is_err());
        assert!(ironwood_opaque_payload_digest(&[&bad]).is_err());
    }
    assert!(ironwood_opaque_payload_digest(&[]).is_err());
}

#[test]
fn discovery_payload_carries_compact_fields_and_action_pos() {
    let mut raw = [0u8; DISCOVERY_PAYLOAD_LEN];
    raw[..DISCOVERY_KEM_CIPHERTEXT_BYTES].fill(0x77);
    raw[DISCOVERY_KEM_CIPHERTEXT_BYTES..].copy_from_slice(&[0x42; DISCOVERY_TAG_BYTES]);

    let parsed = parse_discovery_payload(
        500,
        3,
        0,
        1_042,
        [0x01; 32],
        [0x02; 32],
        [0x03; 32],
        [0x04; COMPACT_CIPHERTEXT_PREFIX_BYTES],
        &raw,
    )
    .unwrap();
    assert_eq!(parsed.action_pos, 1_042);
    assert_eq!(parsed.nullifier, [0x01; 32]);
    assert_eq!(parsed.cmx, [0x02; 32]);
    assert_eq!(parsed.ephemeral_key, [0x03; 32]);
    assert_eq!(
        parsed.enc_ciphertext_prefix,
        [0x04; COMPACT_CIPHERTEXT_PREFIX_BYTES]
    );
    assert_eq!(
        parsed.kem_ciphertext,
        [0x77; DISCOVERY_KEM_CIPHERTEXT_BYTES]
    );
    assert_eq!(parsed.tag, [0x42; DISCOVERY_TAG_BYTES]);

    // Wrong lengths and ZKR1-prefixed payloads are excluded from discovery classification.
    for bad_len in [0usize, 1_568, 1_599, 1_601] {
        assert!(
            parse_discovery_payload(
                500,
                3,
                0,
                1_042,
                [0; 32],
                [0; 32],
                [0; 32],
                [0; 52],
                &vec![0x77; bad_len],
            )
            .is_none()
        );
    }
    let mut zkr1_nonzero_pad = [0u8; OPAQUE_PAYLOAD_LEN];
    zkr1_nonzero_pad[..4].copy_from_slice(&REGISTRATION_MAGIC);
    zkr1_nonzero_pad[OPAQUE_PAYLOAD_LEN - 1] = 0x01;
    assert!(
        parse_discovery_payload(
            500,
            3,
            0,
            1_042,
            [0; 32],
            [0; 32],
            [0; 32],
            [0; 52],
            &zkr1_nonzero_pad,
        )
        .is_none()
    );
}

#[test]
fn decodes_variant_two_block_with_exact_global_action_positions() {
    let ek_first = valid_encapsulation_key(1);
    let ek_second = valid_encapsulation_key(2);
    let tag = [0x42u8; DISCOVERY_TAG_BYTES];

    // Total Ironwood actions in block: coinbase(1) + tx1_v0(2) + tx3_zkr1_v2(2)
    // + tx4_disc_v2(1) = 6. Ending tree_size = 106 => starts at 100.
    let block_json = sample_block(
        500,
        106,
        vec![
            // tx 0: coinbase Variant 0 (pos 100)
            variant_zero_tx(1, 0x00),
            // tx 1: Variant 0 Ironwood tx (pos 101, 102)
            variant_zero_tx(2, 0x10),
            // tx 2: transparent-only tx
            json!({}),
            // tx 3: 2-action ZKR1 registration batch (pos 103, 104)
            variant_two_tx(
                &[zkr1_payload(&ek_first), zkr1_payload(&ek_second)],
                0x30,
                true,
            ),
            // tx 4: 1,600 B Payment Discovery action (pos 105), without optional JSON digest
            variant_two_tx(&[discovery_payload(0x77, tag)], 0x40, false),
        ],
    );

    let decoded = decode_verbose_block(&block_json).unwrap();
    assert_eq!(decoded.height, 500);
    assert_eq!(decoded.ironwood_tree_size, 106);
    assert_eq!(decoded.block_hash[0], 0xab);
    assert_eq!(decoded.block_hash[31], 0x01);
    assert_eq!(decoded.prev_block_hash[0], 0xcd);
    assert_eq!(decoded.prev_block_hash[31], 0x02);
    assert_eq!(decoded.malformed_registrations, 0);

    assert_eq!(decoded.registrations.len(), 2);
    assert_eq!(
        (
            decoded.registrations[0].tx_index,
            decoded.registrations[0].action_index
        ),
        (3, 0)
    );
    assert_eq!(decoded.registrations[0].encapsulation_key, ek_first);
    assert_eq!(
        (
            decoded.registrations[1].tx_index,
            decoded.registrations[1].action_index
        ),
        (3, 1)
    );
    assert_eq!(decoded.registrations[1].encapsulation_key, ek_second);

    assert_eq!(decoded.discoveries.len(), 1);
    let disc = &decoded.discoveries[0];
    assert_eq!((disc.height, disc.tx_index, disc.action_index), (500, 4, 0));
    assert_eq!(disc.action_pos, 105);
    assert_eq!(disc.nullifier, [0x40; 32]);
    assert_eq!(disc.cmx, [0x41; 32]);
    assert_eq!(disc.ephemeral_key, [0x42; 32]);
    for (i, b) in disc.enc_ciphertext_prefix.iter().enumerate() {
        assert_eq!(*b, 0x40u8.wrapping_add(i as u8));
    }
    assert_eq!(disc.kem_ciphertext, [0x77; DISCOVERY_KEM_CIPHERTEXT_BYTES]);
    assert_eq!(disc.tag, tag);
}

#[test]
fn coinbase_variant_two_is_skipped_advancing_action_pos_and_genesis_allows_missing_tree_size() {
    let ek = valid_encapsulation_key(3);
    let tag = [0x5au8; 32];
    let cb_v2_block = sample_block(
        10,
        2,
        vec![
            variant_two_tx(&[zkr1_payload(&ek)], 1, false),
            variant_two_tx(&[discovery_payload(0x77, tag)], 0x10, false),
        ],
    );
    let decoded_cb = decode_verbose_block(&cb_v2_block).unwrap();
    assert!(decoded_cb.registrations.is_empty());
    assert_eq!(decoded_cb.discoveries.len(), 1);
    assert_eq!(decoded_cb.discoveries[0].tx_index, 1);
    assert_eq!(decoded_cb.discoveries[0].action_pos, 1);

    let genesis_block = json!({
        "height": 0,
        "hash": "00".repeat(32),
        "tx": [{}]
    });
    let decoded = decode_verbose_block(&genesis_block).unwrap();
    assert_eq!(decoded.height, 0);
    assert_eq!(decoded.prev_block_hash, [0u8; 32]);
    assert_eq!(decoded.ironwood_tree_size, 0);
    assert!(decoded.registrations.is_empty());
    assert!(decoded.discoveries.is_empty());
}

#[test]
fn skips_malformed_zkr1_entries_without_aborting_block_or_indexing_discovery() {
    let valid_ek = valid_encapsulation_key(7);
    let mut bad_even_coeff_ek = valid_encapsulation_key(8);
    bad_even_coeff_ek[0] = (ML_KEM_MODULUS_Q & 0xff) as u8;
    bad_even_coeff_ek[1] = (bad_even_coeff_ek[1] & 0xf0) | ((ML_KEM_MODULUS_Q >> 8) as u8);

    let mut bad_odd_coeff_ek = valid_encapsulation_key(9);
    bad_odd_coeff_ek[ML_KEM_1024_POLY_BYTES - 2] |= 0xf0;
    bad_odd_coeff_ek[ML_KEM_1024_POLY_BYTES - 1] = 0xff;

    let mut nonzero_pad_zkr1 = zkr1_payload(&valid_ek);
    nonzero_pad_zkr1[OPAQUE_PAYLOAD_LEN - 1] = 0x01;

    // Unrecognized future ZKR2 prefix is not a ZKR1 registration; a 1,600 B entry is classified as discovery.
    let mut future_zkr2 = vec![0x11u8; OPAQUE_PAYLOAD_LEN];
    future_zkr2[..4].copy_from_slice(b"ZKR2");

    let mut short_zkr1 = vec![0u8; 1_599];
    short_zkr1[..4].copy_from_slice(&REGISTRATION_MAGIC);
    assert_eq!(
        parse_registration_payload(&short_zkr1),
        RegistrationParseOutcome::Malformed(MalformedRegistrationReason::InvalidLength {
            actual_bytes: 1_599,
        })
    );
    assert_eq!(
        parse_registration_payload(&nonzero_pad_zkr1),
        RegistrationParseOutcome::Malformed(MalformedRegistrationReason::NonZeroPadding)
    );

    let block_json = sample_block(
        77,
        5,
        vec![
            json!({}),
            variant_two_tx(
                &[
                    zkr1_payload(&bad_even_coeff_ek),
                    zkr1_payload(&valid_ek),
                    zkr1_payload(&bad_odd_coeff_ek),
                    nonzero_pad_zkr1,
                    future_zkr2.clone(),
                ],
                1,
                false,
            ),
        ],
    );

    let decoded = decode_verbose_block(&block_json).unwrap();
    assert_eq!(decoded.registrations.len(), 1);
    assert_eq!(decoded.registrations[0].tx_index, 1);
    assert_eq!(decoded.registrations[0].action_index, 1);
    assert_eq!(decoded.registrations[0].encapsulation_key, valid_ek);
    assert_eq!(decoded.malformed_registrations, 3);
    assert_eq!(decoded.discoveries.len(), 1);
    assert_eq!(decoded.discoveries[0].action_index, 4);
    assert_eq!(
        decoded.discoveries[0].kem_ciphertext,
        future_zkr2[..DISCOVERY_KEM_CIPHERTEXT_BYTES]
    );

    assert_eq!(
        validate_fips203_ek(&bad_even_coeff_ek),
        Err(MalformedRegistrationReason::InvalidFips203Modulus {
            coeff_index: 0,
            coeff_value: ML_KEM_MODULUS_Q,
        })
    );
    assert_eq!(
        validate_fips203_ek(&bad_odd_coeff_ek),
        Err(MalformedRegistrationReason::InvalidFips203Modulus {
            coeff_index: 1_023,
            coeff_value: 4095,
        })
    );
}

#[test]
fn rejects_non_1600_lengths_bad_tree_size_and_bad_digest() {
    for bad_len in [0usize, 1, 1_599, 1_601, 2_048] {
        let bad_tx = variant_two_tx(&[vec![0xaa; bad_len]], 1, false);
        assert!(decode_verbose_block(&sample_block(256, 1, vec![json!({}), bad_tx])).is_err());
    }

    let valid_payload = vec![0xab; OPAQUE_PAYLOAD_LEN];

    // Missing trees.ironwood.size when block contains Ironwood actions.
    let missing_tree_size = json!({
        "height": 256,
        "hash": "aa".repeat(32),
        "previousblockhash": "bb".repeat(32),
        "tx": [json!({}), variant_two_tx(std::slice::from_ref(&valid_payload), 1, false)],
    });
    assert!(decode_verbose_block(&missing_tree_size).is_err());

    // trees.ironwood.size smaller than block Ironwood action count.
    let short_tree_size = sample_block(
        256,
        1,
        vec![
            variant_zero_tx(1, 0),
            variant_two_tx(std::slice::from_ref(&valid_payload), 1, false),
        ],
    );
    assert!(decode_verbose_block(&short_tree_size).is_err());

    // Tampered optional digest.
    let mut tampered = variant_two_tx(std::slice::from_ref(&valid_payload), 1, true);
    tampered["ironwood"]["ironwood_opaque_payloads_digest"] = json!("00".repeat(32));
    assert!(decode_verbose_block(&sample_block(256, 1, vec![json!({}), tampered])).is_err());

    // Unsupported bundleVariant in valuePoolDeltas is rejected by direct Variant 2 decoder,
    // while decode_verbose_block skips unknown future variants cleanly and advances action_pos.
    let mut bad_variant = variant_two_tx(std::slice::from_ref(&valid_payload), 1, false);
    bad_variant["valuePoolDeltas"][0]["bundleVariant"] = json!(1);
    assert!(decode_variant_two_bundle(&bad_variant, &bad_variant["ironwood"]).is_err());
    let skipped =
        decode_verbose_block(&sample_block(256, 1, vec![json!({}), bad_variant])).unwrap();
    assert!(skipped.registrations.is_empty());
    assert!(skipped.discoveries.is_empty());

    // Future bundleVariant 3 (2 actions) followed by Variant 2 (1 action) advances action_pos by 2.
    let future_v3 = json!({
        "valuePoolDeltas": [{"bundleType": 4, "bundleVariant": 3, "valueDelta": 0}],
        "ironwood": {"actions": [
            variant_two_action_json(0x10, None),
            variant_two_action_json(0x11, None),
        ]},
    });
    let mixed = decode_verbose_block(&sample_block(
        257,
        103,
        vec![
            json!({}),
            future_v3,
            variant_two_tx(
                &[discovery_payload(0x77, [0x42u8; DISCOVERY_TAG_BYTES])],
                0x20,
                true,
            ),
        ],
    ))
    .unwrap();
    assert_eq!(mixed.discoveries.len(), 1);
    assert_eq!(mixed.discoveries[0].tx_index, 2);
    assert_eq!(mixed.discoveries[0].action_pos, 102);

    // Non-verbose tx array.
    assert!(
        decode_verbose_block(&sample_block(256, 0, vec![json!({}), json!("deadbeef")])).is_err()
    );
}

#[test]
fn enforces_fixed_opaque_payload_len_1600_and_block_action_cap() {
    let entry = vec![0x5au8; OPAQUE_PAYLOAD_LEN];
    let block_at_limit = sample_block(
        12,
        1,
        vec![
            json!({}),
            variant_two_tx(std::slice::from_ref(&entry), 1, true),
        ],
    );
    let raw = extract_raw_opaque_payloads(&block_at_limit).unwrap();
    assert_eq!(raw.actions.len(), 1);
    assert_eq!(raw.actions[0].opaque_payload.len(), OPAQUE_PAYLOAD_LEN);
    assert_eq!(raw.actions[0].action_pos, 0);

    // 331 actions (> ZIP 218 policy 330) still decode for forward compatibility;
    // > MAX_BLOCK_ACTIONS_DECODE (4,096) fails the DoS ceiling.
    let mut above_zip218 = vec![json!({})];
    for i in 0..=MAX_BLOCK_ACTIONS {
        above_zip218.push(variant_two_tx(std::slice::from_ref(&entry), i as u8, false));
    }
    let decoded_331 = decode_verbose_block(&sample_block(
        13,
        (MAX_BLOCK_ACTIONS + 1) as u64,
        above_zip218,
    ))
    .unwrap();
    assert_eq!(decoded_331.discoveries.len(), MAX_BLOCK_ACTIONS + 1);

    let mut over_dos_cap = vec![json!({})];
    for i in 0..=MAX_BLOCK_ACTIONS_DECODE {
        over_dos_cap.push(variant_two_tx(std::slice::from_ref(&entry), i as u8, false));
    }
    assert!(
        decode_verbose_block(&sample_block(
            14,
            (MAX_BLOCK_ACTIONS_DECODE + 1) as u64,
            over_dos_cap
        ))
        .is_err()
    );
}

#[cfg(feature = "rpc")]
mod rpc_tests {
    use super::*;
    use crate::NodeClient;
    use axum::{Json, Router, routing::post};
    use pir_node_rpc::{Credentials, HttpPolicy, RpcClient};

    async fn serve_block(block: Value) -> String {
        let hash_hex = block["hash"].as_str().unwrap().to_owned();
        crate::rpc::tests::serve(Router::new().route(
            "/",
            post(move |Json(request): Json<Value>| {
                let block = block.clone();
                let hash_hex = hash_hex.clone();
                async move {
                    let result = match request["method"].as_str() {
                        Some("getblockhash") => json!(hash_hex),
                        Some("getblock") => block,
                        _ => Value::Null,
                    };
                    Json(json!({"result": result, "error": null}))
                }
            }),
        ))
        .await
    }

    #[tokio::test]
    async fn rpc_readers_fetch_and_verify_ironwood_block_payloads() {
        let ek = valid_encapsulation_key(11);
        let tag = [0x12u8; DISCOVERY_TAG_BYTES];
        let block = sample_block(
            900,
            52,
            vec![
                json!({}),
                variant_two_tx(&[zkr1_payload(&ek)], 1, true),
                variant_two_tx(&[discovery_payload(0x55, tag)], 2, true),
            ],
        );
        let url = serve_block(block).await;

        let node_client = NodeClient::new(url.clone(), None).unwrap();
        let via_node = read_block_payloads(&node_client, 900).await.unwrap();
        assert_eq!(via_node.height, 900);
        assert_eq!(via_node.ironwood_tree_size, 52);
        assert_eq!(via_node.registrations.len(), 1);
        assert_eq!(via_node.registrations[0].encapsulation_key, ek);
        assert_eq!(via_node.discoveries.len(), 1);
        assert_eq!(via_node.discoveries[0].action_pos, 51);
        assert_eq!(
            via_node.discoveries[0].kem_ciphertext,
            [0x55; DISCOVERY_KEM_CIPHERTEXT_BYTES]
        );
        assert_eq!(via_node.discoveries[0].tag, tag);

        let by_hash = node_client
            .ironwood_block_payloads_by_hash(via_node.block_hash)
            .await
            .unwrap();
        assert_eq!(by_hash, via_node);

        assert!(node_client.ironwood_block_payloads(901).await.is_err());

        let raw_rpc =
            RpcClient::new(url, Credentials::None, "ironwood-test", HttpPolicy::SHARED).unwrap();
        let via_rpc = read_block_payloads_via_rpc(&raw_rpc, 900).await.unwrap();
        assert_eq!(via_rpc, via_node);
    }
}
