//! Unit tests for NU9 Hinoki Ironwood JoinSplit (`(4, 1)`, fixed `1,690` bytes per output:
//! `1,658 B` compact Kemeleon ciphertext + `32 B` tag) decoding, global `action_pos` tracking,
//! FIPS 203 ML-KEM-1024 validation, `ZTxIdIrnPaylLeaf` / `ZTxIdIrnPaylList` digests (matching
//! `zakura-core/common` PR `#1456`), and RPC block readers.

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

fn push_compact_size(out: &mut Vec<u8>, value: usize) {
    if value < 253 {
        out.push(value as u8);
    } else if value <= u16::MAX as usize {
        out.push(253);
        out.extend_from_slice(&(value as u16).to_le_bytes());
    } else {
        out.push(254);
        out.extend_from_slice(&(value as u32).to_le_bytes());
    }
}

/// Builds a consensus-encoded v7 Hinoki `(4, 1)` `IronwoodJoinSplit` transaction with the
/// given JoinSplit shapes and ordered per-output opaque payloads.
fn build_v7_joinsplit_tx_bytes(
    shapes: &[JoinSplitShape],
    payloads: &[Vec<u8>],
    seed_base: u8,
) -> Vec<u8> {
    build_v7_joinsplit_tx_bytes_with_delta(shapes, payloads, seed_base, Some(0), 0)
}

fn build_v7_joinsplit_tx_bytes_with_delta(
    shapes: &[JoinSplitShape],
    payloads: &[Vec<u8>],
    seed_base: u8,
    ironwood_delta: Option<i64>,
    joinsplit_value_balance: i64,
) -> Vec<u8> {
    let is_key_switch = shapes
        .first()
        .is_some_and(|s| *s == JoinSplitShape::KeySwitch10x2);

    let mut effect = Vec::new();
    push_compact_size(&mut effect, shapes.len());

    let mut nf_counter: u16 = u16::from(seed_base);
    let mut out_counter: u8 = seed_base;
    for &shape in shapes {
        let (n_in, n_out) = shape.dimensions();
        push_compact_size(&mut effect, n_in);
        push_compact_size(&mut effect, n_out);
        for _ in 0..n_in {
            let mut nf = [0u8; 32];
            nf[0..2].copy_from_slice(&nf_counter.to_le_bytes());
            nf[2..].fill((nf_counter & 0xff) as u8);
            effect.extend_from_slice(&nf);
            nf_counter = nf_counter.wrapping_add(1);
        }
        effect.extend_from_slice(&joinsplit_value_balance.to_le_bytes());
        for _ in 0..n_out {
            let cmx = [out_counter.wrapping_add(1); 32];
            let epk = [out_counter.wrapping_add(2); 32];
            let mut enc = [out_counter.wrapping_add(0x40); FULL_ENC_CIPHERTEXT_BYTES];
            for (i, b) in enc[..COMPACT_CIPHERTEXT_PREFIX_BYTES]
                .iter_mut()
                .enumerate()
            {
                *b = out_counter.wrapping_add(i as u8);
            }
            let out_ct = [out_counter.wrapping_add(0x80); 80];
            effect.extend_from_slice(&cmx);
            effect.extend_from_slice(&epk);
            effect.extend_from_slice(&enc);
            effect.extend_from_slice(&out_ct);
            out_counter = out_counter.wrapping_add(1);
        }
    }

    if is_key_switch {
        effect.push(3); // KEY_SWITCH_TAG
        effect.extend_from_slice(&[0x55u8; 64]); // key commitment
    } else {
        effect.push(1); // PAYMENT_TAG
    }
    for payload in payloads {
        effect.extend_from_slice(payload);
    }

    let mut auth = Vec::new();
    auth.extend_from_slice(&[0x33u8; 32]); // anchor
    for _ in shapes {
        push_compact_size(&mut auth, 1);
        auth.push(0x99); // non-empty placeholder Hinoki proof
    }
    if is_key_switch {
        push_compact_size(&mut auth, 1);
        auth.push(0x88); // non-empty key-switch authorization proof
    }

    let mut raw = Vec::new();
    raw.extend_from_slice(&(7u32 | (1 << 31)).to_le_bytes());
    raw.extend_from_slice(&0x8787_a320u32.to_le_bytes());
    raw.extend_from_slice(&0x3d9f_4c21u32.to_le_bytes()); // NU9 branch ID
    raw.extend_from_slice(&500u32.to_le_bytes()); // expiry height

    // mValuePoolDeltas: optional (4, 1) entry (omitted for zero deltas per ZIP 248)
    if let Some(delta) = ironwood_delta {
        push_compact_size(&mut raw, 1);
        push_compact_size(&mut raw, IRONWOOD_BUNDLE_TYPE as usize);
        push_compact_size(&mut raw, OPAQUE_PAYLOAD_BUNDLE_VARIANT as usize);
        raw.extend_from_slice(&delta.to_le_bytes());
    } else {
        push_compact_size(&mut raw, 0);
    }

    // mEffectBundles: [(4, 1) -> effect]
    push_compact_size(&mut raw, 1);
    push_compact_size(&mut raw, IRONWOOD_BUNDLE_TYPE as usize);
    push_compact_size(&mut raw, OPAQUE_PAYLOAD_BUNDLE_VARIANT as usize);
    push_compact_size(&mut raw, effect.len());
    raw.extend_from_slice(&effect);

    // mAuthBundles: [(4, 1) -> auth]
    push_compact_size(&mut raw, 1);
    push_compact_size(&mut raw, IRONWOOD_BUNDLE_TYPE as usize);
    push_compact_size(&mut raw, OPAQUE_PAYLOAD_BUNDLE_VARIANT as usize);
    push_compact_size(&mut raw, auth.len());
    raw.extend_from_slice(&auth);

    raw
}

fn variant_one_tx(
    shapes: &[JoinSplitShape],
    entries: &[Vec<u8>],
    seed_base: u8,
    include_digest: bool,
) -> Value {
    let tx_bytes = build_v7_joinsplit_tx_bytes(shapes, entries, seed_base);
    let mut obj = serde_json::Map::new();
    obj.insert("hex".into(), json!(hex::encode(&tx_bytes)));
    obj.insert(
        "valuePoolDeltas".into(),
        json!([{"bundleType": 4, "bundleVariant": 1, "value": 0.0, "valueZat": 0}]),
    );
    if include_digest {
        let slices: Vec<&[u8]> = entries.iter().map(Vec::as_slice).collect();
        let digest = ironwood_opaque_payload_digest(&slices).unwrap();
        obj.insert(
            "ironwood_opaque_payloads_digest".into(),
            json!(hex::encode(digest)),
        );
    }
    Value::Object(obj)
}

fn variant_zero_tx(action_count: usize, seed_base: u8) -> Value {
    let actions: Vec<Value> = (0..action_count)
        .map(|i| {
            let s = seed_base.wrapping_add(i as u8);
            json!({
                "nullifier": hex::encode([s; 32]),
                "cmx": hex::encode([s.wrapping_add(1); 32]),
                "ephemeralKey": hex::encode([s.wrapping_add(2); 32]),
                "encCiphertext": hex::encode([s.wrapping_add(3); FULL_ENC_CIPHERTEXT_BYTES]),
            })
        })
        .collect();
    json!({
        "valuePoolDeltas": [{"bundleType": 4, "bundleVariant": 0, "value": 0.0, "valueZat": 0}],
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
fn payload_leaf_and_list_digests_match_common_1456_frozen_1690_vectors() {
    assert_eq!(OPAQUE_PAYLOAD_LEN, 1_690);
    assert_eq!(DISCOVERY_KEM_CIPHERTEXT_BYTES, 1_658);
    assert_eq!(REGISTRATION_PADDING_BYTES, 118);
    assert_eq!(OPAQUE_PAYLOAD_BUNDLE_VARIANT, 1);
    assert_eq!(
        &OPAQUE_PAYLOAD_ENTRY_HASH_PERSONALIZATION,
        b"ZTxIdIrnPaylLeaf"
    );
    assert_eq!(&OPAQUE_PAYLOAD_DIGEST_PERSONALIZATION, b"ZTxIdIrnPaylList");

    // Frozen vectors from zakura-core/common#1456 (crates/orchard/src/bundle/commitments.rs:562-575).
    let entry_1 = vec![1u8; OPAQUE_PAYLOAD_LEN];
    let entry_2 = vec![2u8; OPAQUE_PAYLOAD_LEN];
    assert_eq!(
        hex::encode(opaque_payload_entry_hash(&entry_1).unwrap()),
        "ef17bf1353ed2753b6ea9ab984488570f6549d08629d98dfa4cd9a43e9248ee9"
    );
    assert_eq!(
        hex::encode(ironwood_opaque_payload_digest(&[&entry_1]).unwrap()),
        "fc10a5e6c8534f3138e7cf82d51a8c868c52efc64d7cc6221c92715d1d7a6989"
    );
    assert_eq!(
        hex::encode(ironwood_opaque_payload_digest(&[&entry_1, &entry_2]).unwrap()),
        "09fae0b3a41b1c87c6a9224097692417812e63d80d6dfd74afa32ed5a4bd6d61"
    );

    // Cross-check independent BLAKE2b construction (no compactSize length prefix).
    let leaf_1 = Blake2bParams::new()
        .hash_length(32)
        .personal(b"ZTxIdIrnPaylLeaf")
        .hash(&entry_1);
    let leaf_2 = Blake2bParams::new()
        .hash_length(32)
        .personal(b"ZTxIdIrnPaylLeaf")
        .hash(&entry_2);
    let mut list_state = Blake2bParams::new()
        .hash_length(32)
        .personal(b"ZTxIdIrnPaylList")
        .to_state();
    list_state.update(leaf_1.as_bytes());
    list_state.update(leaf_2.as_bytes());
    assert_eq!(
        ironwood_opaque_payload_digest(&[&entry_1, &entry_2]).unwrap(),
        list_state.finalize().as_bytes()
    );

    // Retired 1,600 B and 1,952 B widths and all non-1,690 lengths must fail.
    for bad_len in [0usize, 1, 1_600, 1_689, 1_691, 1_952, 2_048] {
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

    // Wrong lengths (including retired 1,568/1,600/1,952) and ZKR1-prefixed payloads are excluded.
    for bad_len in [0usize, 1_568, 1_600, 1_658, 1_689, 1_691, 1_952] {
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
fn decodes_hinoki_variant_one_block_across_payment_and_keyswitch_shapes() {
    let ek_first = valid_encapsulation_key(1);
    let ek_second = valid_encapsulation_key(2);
    let tag_a = [0x42u8; DISCOVERY_TAG_BYTES];
    let tag_b = [0x43u8; DISCOVERY_TAG_BYTES];
    let tag_c = [0x44u8; DISCOVERY_TAG_BYTES];

    // Total Ironwood note commitments entering the tree in this block:
    //   tx 0: coinbase Variant 0 (1 action -> pos 100)
    //   tx 1: Variant 0 Ironwood tx (2 actions -> pos 101, 102)
    //   tx 2: transparent-only tx (0)
    //   tx 3: Payment2x2 ZKR1 batch (2 outputs -> pos 103, 104)
    //   tx 4: KeySwitch10x2 (10 inputs, 2 outputs -> pos 105, 106; unpaired 8 spends do NOT advance pos!)
    //   tx 5: Mixed Payment2x2 + Payment5x5 (7 outputs -> pos 107..=113)
    // Total = 1 + 2 + 2 + 2 + 7 = 14. Ending tree_size = 114 => starts at 100.
    let mixed_payloads = vec![
        discovery_payload(0x70, tag_a),
        discovery_payload(0x71, tag_b),
        discovery_payload(0x72, tag_c),
        discovery_payload(0x73, [0x45; 32]),
        discovery_payload(0x74, [0x46; 32]),
        discovery_payload(0x75, [0x47; 32]),
        discovery_payload(0x76, [0x48; 32]),
    ];

    let block_json = sample_block(
        500,
        114,
        vec![
            variant_zero_tx(1, 0x00),
            variant_zero_tx(2, 0x10),
            json!({}),
            variant_one_tx(
                &[JoinSplitShape::Payment2x2],
                &[zkr1_payload(&ek_first), zkr1_payload(&ek_second)],
                0x30,
                true,
            ),
            variant_one_tx(
                &[JoinSplitShape::KeySwitch10x2],
                &[
                    discovery_payload(0x60, tag_a),
                    discovery_payload(0x61, tag_b),
                ],
                0x40,
                true,
            ),
            variant_one_tx(
                &[JoinSplitShape::Payment2x2, JoinSplitShape::Payment5x5],
                &mixed_payloads,
                0x50,
                false,
            ),
        ],
    );

    let decoded = decode_verbose_block(&block_json).unwrap();
    assert_eq!(decoded.height, 500);
    assert_eq!(decoded.ironwood_tree_size, 114);
    assert_eq!(decoded.block_hash[0], 0xab);
    assert_eq!(decoded.block_hash[31], 0x01);
    assert_eq!(decoded.prev_block_hash[0], 0xcd);
    assert_eq!(decoded.prev_block_hash[31], 0x02);
    assert_eq!(decoded.malformed_registrations, 0);

    // tx 3 registrations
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

    // tx 4 (2 KeySwitch10x2 outputs) + tx 5 (7 mixed payment outputs) = 9 discoveries
    assert_eq!(decoded.discoveries.len(), 9);

    // Verify KeySwitch10x2 emits only 2 outputs paired with nullifiers 0 and 1, at pos 105 and 106.
    let ks0 = &decoded.discoveries[0];
    let ks1 = &decoded.discoveries[1];
    assert_eq!((ks0.height, ks0.tx_index, ks0.action_index), (500, 4, 0));
    assert_eq!(ks0.action_pos, 105);
    assert_eq!(ks0.nullifier[0..2], 0x0040u16.to_le_bytes());
    assert_eq!(ks0.cmx, [0x41; 32]);
    assert_eq!(ks0.ephemeral_key, [0x42; 32]);
    assert_eq!(ks0.kem_ciphertext, [0x60; DISCOVERY_KEM_CIPHERTEXT_BYTES]);
    assert_eq!(ks0.tag, tag_a);

    assert_eq!((ks1.height, ks1.tx_index, ks1.action_index), (500, 4, 1));
    assert_eq!(ks1.action_pos, 106);
    assert_eq!(ks1.nullifier[0..2], 0x0041u16.to_le_bytes());
    assert_eq!(ks1.cmx, [0x42; 32]);
    assert_eq!(ks1.tag, tag_b);

    // Verify mixed Payment2x2 + Payment5x5 starts at pos 107 and pairs each JoinSplit from input 0.
    let mix0 = &decoded.discoveries[2];
    let mix2 = &decoded.discoveries[4]; // first output of the second JoinSplit (Payment5x5)
    let mix6 = &decoded.discoveries[8]; // last output
    assert_eq!(
        (mix0.tx_index, mix0.action_index, mix0.action_pos),
        (5, 0, 107)
    );
    assert_eq!(mix0.nullifier[0..2], 0x0050u16.to_le_bytes());
    assert_eq!(
        (mix2.tx_index, mix2.action_index, mix2.action_pos),
        (5, 2, 109)
    );
    // Payment2x2 consumed 2 nullifiers (0x50, 0x51), so Payment5x5 input 0 is 0x52.
    assert_eq!(mix2.nullifier[0..2], 0x0052u16.to_le_bytes());
    assert_eq!(mix2.tag, tag_c);
    assert_eq!(
        (mix6.tx_index, mix6.action_index, mix6.action_pos),
        (5, 6, 113)
    );
    assert_eq!(mix6.tag, [0x48; 32]);
}

#[test]
fn coinbase_is_skipped_advancing_action_pos_and_genesis_allows_missing_tree_size() {
    let ek = valid_encapsulation_key(3);
    let tag = [0x5au8; 32];
    let cb_block = sample_block(
        10,
        4,
        vec![
            variant_one_tx(
                &[JoinSplitShape::Payment2x2],
                &[zkr1_payload(&ek), zkr1_payload(&ek)],
                1,
                false,
            ),
            variant_one_tx(
                &[JoinSplitShape::Payment2x2],
                &[discovery_payload(0x77, tag), discovery_payload(0x78, tag)],
                0x10,
                false,
            ),
        ],
    );
    let decoded_cb = decode_verbose_block(&cb_block).unwrap();
    assert!(decoded_cb.registrations.is_empty());
    assert_eq!(decoded_cb.discoveries.len(), 2);
    assert_eq!(decoded_cb.discoveries[0].tx_index, 1);
    assert_eq!(decoded_cb.discoveries[0].action_pos, 2);
    assert_eq!(decoded_cb.discoveries[1].action_pos, 3);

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

    // Unrecognized future ZKR2 prefix is not a ZKR1 registration; a 1,690 B entry is classified as discovery.
    let mut future_zkr2 = vec![0x11u8; OPAQUE_PAYLOAD_LEN];
    future_zkr2[..4].copy_from_slice(b"ZKR2");

    let mut short_zkr1 = vec![0u8; 1_600];
    short_zkr1[..4].copy_from_slice(&REGISTRATION_MAGIC);
    assert_eq!(
        parse_registration_payload(&short_zkr1),
        RegistrationParseOutcome::Malformed(MalformedRegistrationReason::InvalidLength {
            actual_bytes: 1_600,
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
            variant_one_tx(
                &[JoinSplitShape::Payment5x5],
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
fn rejects_retired_variant_two_and_wrong_payload_widths_and_bad_metadata() {
    // Retired 1,600 B and 1,952 B widths inside a (4, 1) JoinSplit must fail.
    for bad_len in [0usize, 1_600, 1_689, 1_691, 1_952] {
        let bad_tx = variant_one_tx(
            &[JoinSplitShape::Payment2x2],
            &[vec![0xaa; bad_len], vec![0xbb; bad_len]],
            1,
            false,
        );
        assert!(decode_verbose_block(&sample_block(256, 2, vec![json!({}), bad_tx])).is_err());
    }

    // Retired non-Hinoki Variant (4, 2) must be rejected (valuePoolDeltas and legacy JSON).
    let retired_v2_delta = json!({
        "valuePoolDeltas": [{"bundleType": 4, "bundleVariant": 2, "valueZat": 0}],
        "ironwood": {"actions": []},
    });
    assert!(
        decode_verbose_block(&sample_block(256, 0, vec![json!({}), retired_v2_delta])).is_err()
    );

    let retired_v2_action_json = json!({
        "ironwood": {"actions": [{
            "nullifier": "01".repeat(32),
            "cmx": "02".repeat(32),
            "ephemeralKey": "03".repeat(32),
            "encCiphertext": "04".repeat(FULL_ENC_CIPHERTEXT_BYTES),
            "opaquePayload": "aa".repeat(OPAQUE_PAYLOAD_LEN),
        }]}
    });
    assert!(
        decode_verbose_block(&sample_block(
            256,
            1,
            vec![json!({}), retired_v2_action_json]
        ))
        .is_err()
    );

    // Variant 1 without hex must fail closed.
    let v1_no_hex = json!({
        "valuePoolDeltas": [{"bundleType": 4, "bundleVariant": 1, "valueZat": 0}],
    });
    assert!(decode_verbose_block(&sample_block(256, 0, vec![json!({}), v1_no_hex])).is_err());

    let valid_pair = vec![
        vec![0xab; OPAQUE_PAYLOAD_LEN],
        vec![0xcd; OPAQUE_PAYLOAD_LEN],
    ];

    // Missing trees.ironwood.size when block contains Ironwood outputs.
    let missing_tree_size = json!({
        "height": 256,
        "hash": "aa".repeat(32),
        "previousblockhash": "bb".repeat(32),
        "tx": [json!({}), variant_one_tx(&[JoinSplitShape::Payment2x2], &valid_pair, 1, false)],
    });
    assert!(decode_verbose_block(&missing_tree_size).is_err());

    // trees.ironwood.size smaller than block Ironwood output count.
    let short_tree_size = sample_block(
        256,
        2,
        vec![
            variant_zero_tx(1, 0),
            variant_one_tx(&[JoinSplitShape::Payment2x2], &valid_pair, 1, false),
        ],
    );
    assert!(decode_verbose_block(&short_tree_size).is_err());

    // Tampered optional digest.
    let mut tampered = variant_one_tx(&[JoinSplitShape::Payment2x2], &valid_pair, 1, true);
    tampered["ironwood_opaque_payloads_digest"] = json!("00".repeat(32));
    assert!(decode_verbose_block(&sample_block(256, 2, vec![json!({}), tampered])).is_err());

    // Non-verbose tx array.
    assert!(
        decode_verbose_block(&sample_block(256, 0, vec![json!({}), json!("deadbeef")])).is_err()
    );
}

#[test]
fn enforces_fixed_opaque_payload_len_1690_and_block_output_cap() {
    let pair = vec![
        vec![0x5au8; OPAQUE_PAYLOAD_LEN],
        vec![0x5bu8; OPAQUE_PAYLOAD_LEN],
    ];
    let block_at_limit = sample_block(
        12,
        2,
        vec![
            json!({}),
            variant_one_tx(&[JoinSplitShape::Payment2x2], &pair, 1, true),
        ],
    );
    let raw = extract_raw_opaque_payloads(&block_at_limit).unwrap();
    assert_eq!(raw.actions.len(), 2);
    assert_eq!(raw.actions[0].opaque_payload.len(), OPAQUE_PAYLOAD_LEN);
    assert_eq!(raw.actions[0].action_pos, 0);
    assert_eq!(raw.actions[1].action_pos, 1);

    // 332 outputs (> ZIP 218 policy 330) still decode for forward compatibility;
    // > MAX_BLOCK_ACTIONS_DECODE (4,096) fails the DoS ceiling.
    let mut above_zip218 = vec![json!({})];
    for i in 0..166 {
        above_zip218.push(variant_one_tx(
            &[JoinSplitShape::Payment2x2],
            &pair,
            i as u8,
            false,
        ));
    }
    let decoded_332 = decode_verbose_block(&sample_block(13, 332, above_zip218)).unwrap();
    assert_eq!(decoded_332.discoveries.len(), 332);

    let five = vec![vec![0x5au8; OPAQUE_PAYLOAD_LEN]; 5];
    let mut over_dos_cap = vec![json!({})];
    for i in 0..820 {
        over_dos_cap.push(variant_one_tx(
            &[JoinSplitShape::Payment5x5],
            &five,
            i as u8,
            false,
        ));
    }
    assert!(decode_verbose_block(&sample_block(14, 4_100, over_dos_cap)).is_err());
}

#[test]
fn direct_v7_joinsplit_decoder_checks_effects_digest_and_rejects_malformed_bundles() {
    let pair = vec![vec![1u8; OPAQUE_PAYLOAD_LEN], vec![2u8; OPAQUE_PAYLOAD_LEN]];
    let tx_bytes = build_v7_joinsplit_tx_bytes(&[JoinSplitShape::Payment2x2], &pair, 1);
    let outputs = decode_variant_one_transaction(&tx_bytes).unwrap();
    assert_eq!(outputs.len(), 2);
    assert_eq!(outputs[0].opaque_payload, pair[0]);
    assert_eq!(outputs[1].opaque_payload, pair[1]);

    // Effects digest is deterministic and changes when either payload byte flips.
    let digest_a = ironwood_joinsplit_effects_digest(&tx_bytes).unwrap();
    let mut flipped_pair = pair.clone();
    flipped_pair[0][0] ^= 0x01;
    let tx_bytes_b = build_v7_joinsplit_tx_bytes(&[JoinSplitShape::Payment2x2], &flipped_pair, 1);
    let digest_b = ironwood_joinsplit_effects_digest(&tx_bytes_b).unwrap();
    assert_ne!(digest_a, digest_b);

    // Trailing byte after mAuthBundles must fail.
    let mut trailing = tx_bytes.clone();
    trailing.push(0x00);
    assert!(decode_variant_one_transaction(&trailing).is_err());
}

#[test]
fn merged_wallet_libraries_1690b_fixtures_match_transaction_wire() {
    assert_eq!(
        zcash_transaction_wire::OPAQUE_PAYLOAD_LEN,
        OPAQUE_PAYLOAD_LEN
    );
    for (name, raw, expected_outputs) in [
        (
            "ironwood-key-switch.bin",
            &include_bytes!("../../tests/ironwood-key-switch.bin")[..],
            2usize,
        ),
        (
            "mixed-payment.bin",
            &include_bytes!("../../tests/mixed-payment.bin")[..],
            7usize,
        ),
        (
            "orchard-key-switch.bin",
            &include_bytes!("../../tests/orchard-key-switch.bin")[..],
            4usize,
        ),
        (
            "sapling-withdrawal.bin",
            &include_bytes!("../../tests/sapling-withdrawal.bin")[..],
            0usize,
        ),
    ] {
        let (wire, rest) =
            zcash_transaction_wire::TransactionView::parse_prefix_with_pq_shielded(raw)
                .unwrap_or_else(|err| panic!("{name}: transaction-wire parse failed: {err:?}"));
        assert!(rest.is_empty(), "{name}: trailing bytes");

        match wire.v7().and_then(|v7| v7.ironwood_joinsplit()) {
            None => {
                assert_eq!(expected_outputs, 0, "{name}: expected zero outputs");
                assert!(
                    decode_variant_one_transaction(raw).is_err(),
                    "{name}: non-Ironwood v7 tx must be rejected by decode_variant_one_transaction"
                );
            }
            Some(bundle) => {
                let outputs = decode_variant_one_transaction(raw)
                    .unwrap_or_else(|err| panic!("{name}: ironwood v7 decode failed: {err}"));
                let wire_notes: Vec<_> = bundle
                    .joinsplits
                    .iter()
                    .flat_map(|js| js.outputs.iter().zip(js.nullifiers))
                    .collect();
                assert_eq!(outputs.len(), expected_outputs, "{name}: output count");
                assert_eq!(outputs.len(), wire_notes.len(), "{name}: wire note count");
                for (index, (decoded, (wire_out, wire_nf))) in
                    outputs.iter().zip(wire_notes.iter()).enumerate()
                {
                    assert_eq!(&decoded.nullifier, *wire_nf, "{name}[{index}] nullifier");
                    assert_eq!(&decoded.cmx, wire_out.cmx, "{name}[{index}] cmx");
                    assert_eq!(
                        &decoded.ephemeral_key, wire_out.ephemeral_key,
                        "{name}[{index}] epk"
                    );
                    assert_eq!(
                        decoded.enc_ciphertext_prefix,
                        wire_out.enc_ciphertext[..COMPACT_CIPHERTEXT_PREFIX_BYTES],
                        "{name}[{index}] compact enc prefix"
                    );
                    assert_eq!(
                        decoded.opaque_payload.len(),
                        OPAQUE_PAYLOAD_LEN,
                        "{name}[{index}] payload length"
                    );
                    assert_eq!(
                        decoded.opaque_payload.as_slice(),
                        wire_out.payload.as_slice(),
                        "{name}[{index}] payload bytes"
                    );
                }
            }
        }
    }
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
                variant_one_tx(
                    &[JoinSplitShape::Payment2x2],
                    &[zkr1_payload(&ek), discovery_payload(0x55, tag)],
                    1,
                    true,
                ),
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

#[test]
fn v7_zero_delta_joinsplit_decodes_when_value_pool_delta_is_omitted() {
    let payloads = vec![
        vec![0x11; OPAQUE_PAYLOAD_LEN],
        vec![0x22; OPAQUE_PAYLOAD_LEN],
    ];
    let zero_delta_tx = build_v7_joinsplit_tx_bytes_with_delta(
        &[JoinSplitShape::Payment2x2],
        &payloads,
        7,
        None,
        0,
    );
    let decoded = decode_variant_one_transaction(&zero_delta_tx).unwrap();
    assert_eq!(decoded.len(), 2);
    assert_eq!(decoded[0].opaque_payload, payloads[0]);
    assert_eq!(decoded[1].opaque_payload, payloads[1]);

    let block = sample_block(
        4_795_279,
        1_688_002,
        vec![json!({}), json!({ "hex": hex::encode(&zero_delta_tx) })],
    );
    let raw_block = extract_raw_opaque_payloads(&block).unwrap();
    assert_eq!(raw_block.actions.len(), 2);
    assert_eq!(raw_block.actions[0].action_pos, 1_688_000);
    assert_eq!(raw_block.actions[1].action_pos, 1_688_001);

    let mismatched_tx = build_v7_joinsplit_tx_bytes_with_delta(
        &[JoinSplitShape::Payment2x2],
        &payloads,
        7,
        None,
        500,
    );
    let err = decode_variant_one_transaction(&mismatched_tx).unwrap_err();
    assert!(err.to_string().contains("!= mValuePoolDeltas 0"), "{err}");
}
