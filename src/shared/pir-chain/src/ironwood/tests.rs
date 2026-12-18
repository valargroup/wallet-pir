//! Unit tests for NU9 Opaque Action Payloads for Ironwood (Variant 2) decoding,
//! FIPS 203 validation, opaque payload digest computation, and RPC block readers.

use serde_json::{Value, json};

use super::*;

fn valid_encapsulation_key(seed: u8) -> [u8; REGISTRATION_KEY_BYTES] {
    // Pack 768 valid coefficients (< 3329): vary even coefficients by seed and set
    // odd coefficients to 3328 (highest valid FIPS 203 coefficient), followed by seed rho.
    let mut encapsulation_key = [0u8; REGISTRATION_KEY_BYTES];
    for (chunk_index, packed_pair) in encapsulation_key[..ML_KEM_768_POLY_BYTES]
        .chunks_exact_mut(3)
        .enumerate()
    {
        let even_coeff = ((chunk_index as u16) + u16::from(seed)) % ML_KEM_MODULUS_Q;
        let odd_coeff = ML_KEM_MODULUS_Q - 1;
        packed_pair[0] = (even_coeff & 0xff) as u8;
        packed_pair[1] = ((even_coeff >> 8) as u8 & 0x0f) | (((odd_coeff & 0x0f) as u8) << 4);
        packed_pair[2] = (odd_coeff >> 4) as u8;
    }
    encapsulation_key[ML_KEM_768_POLY_BYTES..].fill(seed);
    encapsulation_key
}

fn zkr1_payload(encapsulation_key: &[u8; REGISTRATION_KEY_BYTES]) -> Vec<u8> {
    let mut payload = Vec::with_capacity(REGISTRATION_PAYLOAD_LEN);
    payload.extend_from_slice(&REGISTRATION_MAGIC);
    payload.extend_from_slice(encapsulation_key);
    payload
}

fn discovery_payload(ciphertext_fill: u8, tag: [u8; 16], hint: [u8; 16]) -> Vec<u8> {
    let mut payload = Vec::with_capacity(DISCOVERY_PAYLOAD_LEN);
    payload.extend_from_slice(&[ciphertext_fill; DISCOVERY_KEM_CIPHERTEXT_BYTES]);
    payload.extend_from_slice(&tag);
    payload.extend_from_slice(&hint);
    payload
}

fn variant_two_bundle(entries: &[Vec<u8>]) -> Value {
    let opaque_payload_len = entries[0].len();
    let entry_slices: Vec<&[u8]> = entries.iter().map(Vec::as_slice).collect();
    let digest = ironwood_opaque_payload_digest(opaque_payload_len, &entry_slices).unwrap();
    let actions: Vec<Value> = (0..entries.len()).map(|_| json!({})).collect();
    let v_opaque_payloads: Vec<String> = entries.iter().map(hex::encode).collect();
    json!({
        "bundleVariant": 2,
        "opaquePayloadLen": opaque_payload_len,
        "actions": actions,
        "vOpaquePayloads": v_opaque_payloads,
        "ironwood_opaque_payload_digest": hex::encode(digest),
    })
}

fn legacy_variant_two_bundle(entries: &[Vec<u8>]) -> Value {
    let delivery_len = entries[0].len();
    let entry_slices: Vec<&[u8]> = entries.iter().map(Vec::as_slice).collect();
    let digest = ironwood_opaque_payload_digest(delivery_len, &entry_slices).unwrap();
    let actions: Vec<Value> = (0..entries.len()).map(|_| json!({})).collect();
    let v_delivery: Vec<String> = entries.iter().map(hex::encode).collect();
    json!({
        "bundleVariant": 2,
        "deliveryLen": delivery_len,
        "actions": actions,
        "vDelivery": v_delivery,
        "ironwood_delivery_digest": hex::encode(digest),
    })
}

fn sample_block(height: u32, transactions: Vec<Value>) -> Value {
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
        "tx": transactions,
    })
}

#[test]
fn reference_opaque_payload_digest_vector_matches_nu9_spec() {
    let digest = ironwood_opaque_payload_digest(1, &[&[0xab]]).unwrap();
    assert_eq!(
        hex::encode(digest),
        "3f34e9506914b36b396c41323e00c2517383266491ee12c0277a88c615e2416d"
    );
}

#[test]
fn discovery_payload_places_kem_ct_first_followed_by_tag_and_hint() {
    let mut raw = [0u8; DISCOVERY_PAYLOAD_LEN];
    raw[..DISCOVERY_KEM_CIPHERTEXT_BYTES].fill(0x77);
    raw[DISCOVERY_KEM_CIPHERTEXT_BYTES..(DISCOVERY_KEM_CIPHERTEXT_BYTES + DISCOVERY_TAG_BYTES)]
        .copy_from_slice(&[0x42; DISCOVERY_TAG_BYTES]);
    raw[(DISCOVERY_KEM_CIPHERTEXT_BYTES + DISCOVERY_TAG_BYTES)..]
        .copy_from_slice(&[0x99; DISCOVERY_HINT_BYTES]);

    let parsed = parse_discovery_payload(500, 3, 0, &raw).unwrap();
    assert_eq!(parsed.kem_ciphertext, [0x77; DISCOVERY_KEM_CIPHERTEXT_BYTES]);
    assert_eq!(parsed.tag, [0x42; DISCOVERY_TAG_BYTES]);
    assert_eq!(parsed.hint, [0x99; DISCOVERY_HINT_BYTES]);

    // Base 1,088-byte ML-KEM payload without discovery metadata is ignored by discovery classification.
    assert!(parse_discovery_payload(500, 3, 0, &[0x77; DISCOVERY_KEM_CIPHERTEXT_BYTES]).is_none());
}

#[test]
fn decodes_valid_variant_two_zkr1_and_discovery_blocks_with_protocol_hashes() {
    let ek_first = valid_encapsulation_key(1);
    let ek_second = valid_encapsulation_key(2);
    let tag = [0x42u8; DISCOVERY_TAG_BYTES];
    let hint = [0x99u8; DISCOVERY_HINT_BYTES];

    let block_json = sample_block(
        500,
        vec![
            // Coinbase with normal Variant 0 Ironwood outputs (excluded cleanly).
            json!({"ironwood": {"bundleVariant": 0, "actions": [{}]}}),
            // tx_index 1: 2-action ZKR1 registration batch (canonical vOpaquePayloads fields).
            json!({"ironwood": variant_two_bundle(&[zkr1_payload(&ek_first), zkr1_payload(&ek_second)])}),
            // tx_index 2: transparent-only transaction without an Ironwood bundle.
            json!({}),
            // tx_index 3: prefix-free 1,120-byte Payment Discovery payload (kem_ct || tag || hint).
            json!({"ironwood": variant_two_bundle(&[discovery_payload(0x77, tag, hint)])}),
            // tx_index 4: backwards-compatible legacy vDelivery JSON representation.
            json!({"ironwood": legacy_variant_two_bundle(&[discovery_payload(0x88, [0x11; 16], [0x22; 16])])}),
        ],
    );

    let decoded = decode_verbose_block(&block_json).unwrap();
    assert_eq!(decoded.height, 500);
    assert_eq!(decoded.block_hash[0], 0xab);
    assert_eq!(decoded.block_hash[31], 0x01);
    assert_eq!(decoded.prev_block_hash[0], 0xcd);
    assert_eq!(decoded.prev_block_hash[31], 0x02);
    assert_eq!(decoded.malformed_registrations, 0);

    assert_eq!(decoded.registrations.len(), 2);
    assert_eq!(
        (
            decoded.registrations[0].height,
            decoded.registrations[0].tx_index,
            decoded.registrations[0].action_index
        ),
        (500, 1, 0)
    );
    assert_eq!(decoded.registrations[0].encapsulation_key, ek_first);
    assert_eq!(
        (
            decoded.registrations[1].height,
            decoded.registrations[1].tx_index,
            decoded.registrations[1].action_index
        ),
        (500, 1, 1)
    );
    assert_eq!(decoded.registrations[1].encapsulation_key, ek_second);

    assert_eq!(decoded.discoveries.len(), 2);
    assert_eq!(
        (
            decoded.discoveries[0].height,
            decoded.discoveries[0].tx_index,
            decoded.discoveries[0].action_index
        ),
        (500, 3, 0)
    );
    assert_eq!(
        decoded.discoveries[0].kem_ciphertext,
        [0x77; DISCOVERY_KEM_CIPHERTEXT_BYTES]
    );
    assert_eq!(decoded.discoveries[0].tag, tag);
    assert_eq!(decoded.discoveries[0].hint, hint);

    assert_eq!(
        (
            decoded.discoveries[1].height,
            decoded.discoveries[1].tx_index,
            decoded.discoveries[1].action_index
        ),
        (500, 4, 0)
    );
    assert_eq!(
        decoded.discoveries[1].kem_ciphertext,
        [0x88; DISCOVERY_KEM_CIPHERTEXT_BYTES]
    );
    assert_eq!(decoded.discoveries[1].tag, [0x11; 16]);
    assert_eq!(decoded.discoveries[1].hint, [0x22; 16]);
}

#[test]
fn coinbase_opaque_payload_bundle_is_rejected_and_genesis_allows_missing_prev_hash() {
    let ek = valid_encapsulation_key(3);
    let bad_coinbase = sample_block(
        10,
        vec![json!({"ironwood": variant_two_bundle(&[zkr1_payload(&ek)])})],
    );
    assert!(decode_verbose_block(&bad_coinbase).is_err());

    let bad_legacy_coinbase = sample_block(
        10,
        vec![json!({"ironwood": legacy_variant_two_bundle(&[zkr1_payload(&ek)])})],
    );
    assert!(decode_verbose_block(&bad_legacy_coinbase).is_err());

    let genesis_block = json!({
        "height": 0,
        "hash": "00".repeat(32),
        "tx": [{}]
    });
    let decoded = decode_verbose_block(&genesis_block).unwrap();
    assert_eq!(decoded.height, 0);
    assert_eq!(decoded.prev_block_hash, [0u8; 32]);
    assert!(decoded.registrations.is_empty());
    assert!(decoded.discoveries.is_empty());
}

#[test]
fn skips_malformed_zkr1_entries_per_entry_without_aborting_block() {
    let valid_ek = valid_encapsulation_key(7);
    let mut bad_even_coeff_ek = valid_encapsulation_key(8);
    // Set coefficient 0 to exact modulus q = 3329 (0x0d01): low byte 0x01, low nibble 0x0d.
    bad_even_coeff_ek[0] = (ML_KEM_MODULUS_Q & 0xff) as u8;
    bad_even_coeff_ek[1] = (bad_even_coeff_ek[1] & 0xf0) | ((ML_KEM_MODULUS_Q >> 8) as u8);

    let mut bad_odd_coeff_ek = valid_encapsulation_key(9);
    // Set coefficient 767 (last coefficient in chunk 383) to 4095 (0x0fff).
    bad_odd_coeff_ek[ML_KEM_768_POLY_BYTES - 2] |= 0xf0;
    bad_odd_coeff_ek[ML_KEM_768_POLY_BYTES - 1] = 0xff;

    // Unknown magic of length 1188 is silently ignored (not counted as malformed).
    let mut unrecognized_magic = vec![0x11u8; REGISTRATION_PAYLOAD_LEN];
    unrecognized_magic[..4].copy_from_slice(b"ZKR2");

    // Wrong-length ZKR1 payload (1180 bytes != 1188) is malformed and skipped without aborting.
    let mut short_zkr1 = vec![0u8; 1_180];
    short_zkr1[..4].copy_from_slice(&REGISTRATION_MAGIC);

    let block_json = sample_block(
        77,
        vec![
            json!({}),
            json!({
                "ironwood": variant_two_bundle(&[
                    zkr1_payload(&bad_even_coeff_ek),
                    zkr1_payload(&valid_ek),
                    zkr1_payload(&bad_odd_coeff_ek),
                    unrecognized_magic,
                ])
            }),
            json!({"ironwood": variant_two_bundle(&[short_zkr1])}),
        ],
    );

    let decoded = decode_verbose_block(&block_json).unwrap();
    assert_eq!(decoded.registrations.len(), 1);
    assert_eq!(decoded.registrations[0].tx_index, 1);
    assert_eq!(decoded.registrations[0].action_index, 1);
    assert_eq!(decoded.registrations[0].encapsulation_key, valid_ek);
    assert_eq!(decoded.malformed_registrations, 3);
    assert!(decoded.discoveries.is_empty());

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
            coeff_index: 767,
            coeff_value: 4095,
        })
    );
}

#[test]
fn rejects_wrong_lengths_mismatched_cardinality_bad_variant_and_bad_digest() {
    let base_bundle = variant_two_bundle(&[vec![0xab]]);
    let block_with_bundle =
        |bundle: Value| sample_block(256, vec![json!({}), json!({"ironwood": bundle})]);

    // vOpaquePayloads.len() != actions.len()
    let mut wrong_cardinality = base_bundle.clone();
    wrong_cardinality["actions"] = json!([{}, {}]);
    assert!(decode_verbose_block(&block_with_bundle(wrong_cardinality)).is_err());

    // nActions disagrees with vOpaquePayloads.len()
    let mut wrong_n_actions = base_bundle.clone();
    wrong_n_actions["nActions"] = json!(2);
    assert!(decode_verbose_block(&block_with_bundle(wrong_n_actions)).is_err());

    // Empty actions / vOpaquePayloads
    let mut empty_actions = base_bundle.clone();
    empty_actions["actions"] = json!([]);
    empty_actions["vOpaquePayloads"] = json!([]);
    assert!(decode_verbose_block(&block_with_bundle(empty_actions)).is_err());

    // opaquePayloadLen == 0 and opaquePayloadLen == 2049
    for bad_len in [0usize, MAX_OPAQUE_PAYLOAD_LEN + 1] {
        let mut bad_bundle = base_bundle.clone();
        bad_bundle["opaquePayloadLen"] = json!(bad_len);
        bad_bundle["vOpaquePayloads"] = json!(["00".repeat(bad_len)]);
        assert!(decode_verbose_block(&block_with_bundle(bad_bundle)).is_err());
    }

    // Entry hex length != 2 * opaquePayloadLen
    let mut mismatch_entry_len = base_bundle.clone();
    mismatch_entry_len["vOpaquePayloads"] = json!(["abcd"]);
    assert!(decode_verbose_block(&block_with_bundle(mismatch_entry_len)).is_err());

    // Unsupported bundleVariant
    for variant in [0u64, 1, 3] {
        let mut bad_bundle = base_bundle.clone();
        bad_bundle["bundleVariant"] = json!(variant);
        assert!(decode_verbose_block(&block_with_bundle(bad_bundle)).is_err());
    }

    // Tampered or missing opaque payload digest
    let mut tampered_digest = base_bundle.clone();
    tampered_digest["ironwood_opaque_payload_digest"] = json!("00".repeat(32));
    assert!(decode_verbose_block(&block_with_bundle(tampered_digest)).is_err());

    let mut missing_digest = base_bundle.clone();
    missing_digest["ironwood_opaque_payload_digest"] = Value::Null;
    assert!(decode_verbose_block(&block_with_bundle(missing_digest)).is_err());

    // Conflicting canonical and legacy alias fields must fail closed.
    let mut conflicting_len = base_bundle.clone();
    conflicting_len["deliveryLen"] = json!(2);
    assert!(decode_verbose_block(&block_with_bundle(conflicting_len)).is_err());

    let mut conflicting_vec = base_bundle.clone();
    conflicting_vec["vDelivery"] = json!(["cd"]);
    assert!(decode_verbose_block(&block_with_bundle(conflicting_vec)).is_err());

    let mut conflicting_digest = base_bundle.clone();
    conflicting_digest["ironwood_delivery_digest"] = json!("00".repeat(32));
    assert!(decode_verbose_block(&block_with_bundle(conflicting_digest)).is_err());

    // Non-verbose tx array (txids instead of objects)
    let non_verbose_block = sample_block(256, vec![json!({}), json!("deadbeef")]);
    assert!(decode_verbose_block(&non_verbose_block).is_err());

    // Accepts nActions-only representation when actions array is omitted.
    let mut n_actions_only = base_bundle;
    n_actions_only.as_object_mut().unwrap().remove("actions");
    n_actions_only["nActions"] = json!(1);
    let raw = extract_raw_opaque_payloads(&block_with_bundle(n_actions_only)).unwrap();
    assert_eq!(raw.actions.len(), 1);
    assert_eq!(raw.actions[0].opaque_payload, vec![0xab]);
}

#[test]
fn enforces_max_opaque_payload_len_2048_and_block_action_cap() {
    // Exact upper bound opaquePayloadLen = 2048 succeeds.
    let max_entry = vec![0x5au8; MAX_OPAQUE_PAYLOAD_LEN];
    let block_at_limit = sample_block(
        12,
        vec![
            json!({}),
            json!({"ironwood": variant_two_bundle(&[max_entry])}),
        ],
    );
    let raw = extract_raw_opaque_payloads(&block_at_limit).unwrap();
    assert_eq!(raw.actions.len(), 1);
    assert_eq!(raw.actions[0].opaque_payload.len(), MAX_OPAQUE_PAYLOAD_LEN);

    // Exceeding ZIP 218 330 actions across transactions in one block fails.
    let mut transactions = vec![json!({})];
    for _ in 0..=MAX_BLOCK_ACTIONS {
        transactions.push(json!({"ironwood": variant_two_bundle(&[vec![0x01]])}));
    }
    let over_limit_block = sample_block(13, transactions);
    assert!(decode_verbose_block(&over_limit_block).is_err());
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
        let hint = [0x34u8; DISCOVERY_HINT_BYTES];
        let block = sample_block(
            900,
            vec![
                json!({}),
                json!({"ironwood": variant_two_bundle(&[zkr1_payload(&ek)])}),
                json!({"ironwood": variant_two_bundle(&[discovery_payload(0x55, tag, hint)])}),
            ],
        );
        let url = serve_block(block).await;

        let node_client = NodeClient::new(url.clone(), None).unwrap();
        let via_node = read_block_payloads(&node_client, 900).await.unwrap();
        assert_eq!(via_node.height, 900);
        assert_eq!(via_node.registrations.len(), 1);
        assert_eq!(via_node.registrations[0].encapsulation_key, ek);
        assert_eq!(via_node.discoveries.len(), 1);
        assert_eq!(
            via_node.discoveries[0].kem_ciphertext,
            [0x55; DISCOVERY_KEM_CIPHERTEXT_BYTES]
        );
        assert_eq!(via_node.discoveries[0].tag, tag);
        assert_eq!(via_node.discoveries[0].hint, hint);

        let by_hash = node_client
            .ironwood_block_payloads_by_hash(via_node.block_hash)
            .await
            .unwrap();
        assert_eq!(by_hash, via_node);

        // Height mismatch is refused.
        assert!(node_client.ironwood_block_payloads(901).await.is_err());

        let raw_rpc =
            RpcClient::new(url, Credentials::None, "ironwood-test", HttpPolicy::SHARED).unwrap();
        let via_rpc = read_block_payloads_via_rpc(&raw_rpc, 900).await.unwrap();
        assert_eq!(via_rpc, via_node);
    }
}
