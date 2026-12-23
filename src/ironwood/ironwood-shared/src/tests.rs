//! Focused, fast unit tests for `ironwood-shared` protocol, table geometry, crypto/KDF,
//! wire maps, framing, client verifiers, mock PIR, and native P8 `reinspiring` round-trip.

use crate::client::{
    recover_outgoing_note_key, verify_discovery_map_response, verify_registry_map_response,
    DiscoveryScanVerifier, PkiLookupVerifier,
};
use crate::crypto::{
    channel_tag, default_context_hash, derive_bound_hybrid_note_key, derive_context_hash,
    derive_account_kem_seed, derive_diversified_kem_seed, derive_hybrid_note_key,
    derive_outgoing_cipher_key,
    derive_ovk_hybrid, extract_trial_kem_ciphertext, first_contact_tag, open_outgoing_note_key,
    seal_hybrid_note_ciphertext, seal_outgoing_note_key, try_trial_decrypt_opaque_payload,
    HybridNoteActionContext, KemDerivationScope,
};
use crate::error::{ClientError, PirError, ProtocolError, UriError};
use crate::pir::{MockPirBackend, PirBackend, QueryScratchPool};
use crate::protocol::{
    encode_registration_action, hex32, ironwood_opaque_payload_digest_from_entries,
    is_valid_fips203_ek_bytes, opaque_payload_entry_hash, parse_registration_action,
    running_hash_initial, running_hash_update, sha256_bytes, sorted_distinct_registration_order,
    validate_fips203_ek_bytes, verify_opaque_payload_entry_against_digest,
    zip317_opaque_payload_logical_actions, zip317_opaque_payload_total_logical_actions,
    zip317_registration_bundle_fee_zat, EncapsulationKey, KeyDigest, RegistrationActionOutcome,
    RegistrationMalformedReason, SessionId, ShortReceiver, CHANNEL_TAG_DOMAIN,
    COMPACT_CIPHERTEXT_PREFIX_BYTES, DATA_ENTRY_BYTES, DATA_ROW_ENTRIES_COUNT_MAX,
    DATA_TABLE_ENTRIES_COUNT_MAX, DISCOVERY_ACTION_BYTES, DISCOVERY_ENTRY_BYTES,
    DISCOVERY_ROW_ENTRIES_COUNT_MAX, DISCOVERY_SPAN_BLOCKS_MAX, DISCOVERY_SPAN_ENTRIES_HARD_MAX,
    DISCOVERY_SPAN_ENTRIES_TARGET, FIRST_CONTACT_TAG_DOMAIN, FULL_BATCH_REGISTRATION_FEE_ZAT,
    HYBRID_CONTEXT, KEM_CIPHERTEXT_BYTES, KEY_BYTES, ML_KEM_1024_POLY_BYTES, ML_KEM_MODULUS_Q,
    OPAQUE_PAYLOAD_LEN, P8_PUBLIC_SETUP_BYTES, P8_QUERY_REPLY_BYTES, P8_QUERY_REQUEST_BYTES,
    REGISTRATION_ACTION_BYTES, ROW_BYTES, SHORT_RECEIVER_BYTES, SHORT_RECEIVER_HRP_MAINNET,
    SHORT_RECEIVER_HRP_TESTNET, SOLO_REGISTRATION_FEE_ZAT, TABLE_BYTES, TABLE_ROWS_COUNT,
    ZIP317_OPAQUE_PAYLOAD_CHUNK_BYTES,
};
use crate::table::{
    build_discovery_scope_tables, decode_data_row, decode_discovery_row, decode_row_entry,
    discovery_n_buckets_for, encode_data_row, encode_discovery_action, encode_discovery_row,
    encode_padded_base_kem_action, is_discovery_span_sealed, parse_discovery_action,
    row_occupied_slots_count, verify_discovery_row_zero_padding, verify_row_zero_padding,
    DataEntry, DiscoveryActionOutcome, DiscoveryCompactContext, DiscoveryEntry, DiscoveryTag,
    SlotAddress,
};
use crate::uri::{
    decode_ek_base64url, encode_ek_base64url, PqPaymentRequest, REQ_PQEK_BASE64URL_CHARS,
};
use crate::wire::{
    encode_discovery_query_frame, encode_discovery_reply_frame, encode_query_request,
    encode_query_response, is_publish_tick, latest_publish_anchor, parse_discovery_query_frame,
    parse_discovery_reply_frame, parse_query_request, parse_query_response,
    DiscoveryEpochDescriptor, DiscoveryMapDocument, DiscoveryMapDocumentParams,
    DiscoveryQueryHeader, DiscoverySegmentDescriptor, QueryHeader, RegistryMapDocument,
    RegistryMapDocumentParams, TableDescriptor, TableState,
};

fn make_valid_ek(seed_byte: u8) -> EncapsulationKey {
    let mut bytes = [0u8; KEY_BYTES as usize];
    for chunk_idx in 0..(ML_KEM_1024_POLY_BYTES as usize / 3) {
        let c0 = ((chunk_idx as u16) * 7 + u16::from(seed_byte) * 13) % ML_KEM_MODULUS_Q;
        let c1 = ((chunk_idx as u16) * 11 + u16::from(seed_byte) * 17 + 1) % ML_KEM_MODULUS_Q;
        let off = chunk_idx * 3;
        bytes[off] = (c0 & 0xff) as u8;
        bytes[off + 1] = ((c0 >> 8) as u8 & 0x0f) | (((c1 & 0x0f) as u8) << 4);
        bytes[off + 2] = (c1 >> 4) as u8;
    }
    bytes[ML_KEM_1024_POLY_BYTES as usize..].fill(seed_byte.wrapping_mul(3).wrapping_add(1));
    EncapsulationKey::from_bytes(bytes).expect("synthetic FIPS 203 valid key")
}

fn set_coeff(bytes: &mut [u8; KEY_BYTES as usize], coeff_index: usize, value: u16) {
    let chunk = coeff_index / 2;
    let off = chunk * 3;
    if coeff_index.is_multiple_of(2) {
        bytes[off] = (value & 0xff) as u8;
        bytes[off + 1] = (bytes[off + 1] & 0xf0) | ((value >> 8) as u8 & 0x0f);
    } else {
        bytes[off + 1] = (bytes[off + 1] & 0x0f) | (((value & 0x0f) as u8) << 4);
        bytes[off + 2] = (value >> 4) as u8;
    }
}

fn make_discovery_entry(tag_byte: u8, height: u32, tx_idx: u32, act_idx: u32) -> DiscoveryEntry {
    DiscoveryEntry {
        kem_ciphertext: [tag_byte.wrapping_add(1); KEM_CIPHERTEXT_BYTES as usize],
        tag: DiscoveryTag::from_bytes([tag_byte; 32]),
        height,
        tx_index: tx_idx,
        action_index: act_idx,
        action_pos: u64::from(height) * 10 + u64::from(tx_idx) * 2 + u64::from(act_idx),
        nullifier: [tag_byte.wrapping_add(3); 32],
        cmx: [tag_byte.wrapping_add(4); 32],
        ephemeral_key: [tag_byte.wrapping_add(5); 32],
        enc_ciphertext_prefix: [tag_byte.wrapping_add(6); COMPACT_CIPHERTEXT_PREFIX_BYTES as usize],
    }
}

#[test]
fn fips203_modulus_boundaries_and_zkr1_codec() {
    let mut raw = *make_valid_ek(5).as_bytes();
    // Boundary c = 3328 is valid on both even and odd slots; trailing seed rho is unconstrained.
    set_coeff(&mut raw, 0, ML_KEM_MODULUS_Q - 1);
    set_coeff(&mut raw, 1_023, ML_KEM_MODULUS_Q - 1);
    raw[ML_KEM_1024_POLY_BYTES as usize..].fill(0xff);
    assert!(is_valid_fips203_ek_bytes(&raw));

    // Boundary c = 3329 fails closed.
    let mut bad_even = raw;
    set_coeff(&mut bad_even, 10, ML_KEM_MODULUS_Q);
    assert_eq!(
        validate_fips203_ek_bytes(&bad_even),
        Err(ProtocolError::InvalidMlKemModulus {
            coeff_index: 10,
            coeff_value: 3_329
        })
    );

    let mut bad_odd = raw;
    set_coeff(&mut bad_odd, 1_023, ML_KEM_MODULUS_Q);
    assert_eq!(
        validate_fips203_ek_bytes(&bad_odd),
        Err(ProtocolError::InvalidMlKemModulus {
            coeff_index: 1_023,
            coeff_value: 3_329
        })
    );

    // ZKR1 action codec round-trip + malformed/ignored handling.
    let ek = EncapsulationKey::from_bytes(raw).unwrap();
    let encoded = encode_registration_action(&ek);
    assert_eq!(encoded.len(), OPAQUE_PAYLOAD_LEN as usize);
    assert_eq!(&encoded[0..4], b"ZKR1");
    assert!(encoded[4 + KEY_BYTES as usize..].iter().all(|&b| b == 0));
    match parse_registration_action(&encoded) {
        RegistrationActionOutcome::Valid(kref) => assert_eq!(kref.as_bytes(), ek.as_bytes()),
        other => panic!("expected Valid, got {other:?}"),
    }
    assert_eq!(
        parse_registration_action(&[0u8; DISCOVERY_ACTION_BYTES as usize]),
        RegistrationActionOutcome::Ignored
    );
    // Unrecognized future ZKR2 prefix is ignored as a registration.
    let mut future = encoded;
    future[..4].copy_from_slice(b"ZKR2");
    assert_eq!(
        parse_registration_action(&future),
        RegistrationActionOutcome::Ignored
    );
    assert_eq!(
        parse_registration_action(b"ZKR1short"),
        RegistrationActionOutcome::Malformed(RegistrationMalformedReason::InvalidLength {
            payload_bytes: 9
        })
    );
    let mut nonzero_pad = encoded;
    nonzero_pad[OPAQUE_PAYLOAD_LEN as usize - 1] = 0x01;
    assert_eq!(
        parse_registration_action(&nonzero_pad),
        RegistrationActionOutcome::Malformed(RegistrationMalformedReason::NonZeroPadding)
    );
    let mut bad_action = encoded;
    bad_action[4..4 + KEY_BYTES as usize].copy_from_slice(&bad_even);
    assert_eq!(
        parse_registration_action(&bad_action),
        RegistrationActionOutcome::Malformed(RegistrationMalformedReason::InvalidMlKemModulus {
            coeff_index: 10,
            coeff_value: 3_329
        })
    );

    // Network separation on KeyDigest & sorted registration ordering.
    let genesis_a = [0x11u8; 32];
    let genesis_b = [0x22u8; 32];
    assert_ne!(ek.digest(&genesis_a), ek.digest(&genesis_b));
    let keys = vec![make_valid_ek(1), make_valid_ek(2), make_valid_ek(3)];
    let order = sorted_distinct_registration_order(&keys, &genesis_a).unwrap();
    assert_eq!(order.len(), 3);
    for w in order.windows(2) {
        assert!(keys[w[0]].digest(&genesis_a) < keys[w[1]].digest(&genesis_a));
    }
    assert!(matches!(
        sorted_distinct_registration_order(&[ek.clone(), ek], &genesis_a),
        Err(ProtocolError::DuplicateRegistrationKey { .. })
    ));
}

#[test]
fn short_receiver_binary_and_utf8_textual_bech32m_roundtrip() {
    let genesis = [0x42u8; 32];
    let ek = make_valid_ek(9);
    let sr = ShortReceiver::new([0xabu8; 11], [0xcdu8; 32], ek.digest(&genesis), 20_480);

    let bin = sr.to_bytes();
    assert_eq!(bin.len(), SHORT_RECEIVER_BYTES as usize);
    assert_eq!(ShortReceiver::from_slice(&bin).unwrap(), sr);
    assert!(ShortReceiver::from_slice(&bin[..78]).is_err());

    let lower = sr.to_textual(SHORT_RECEIVER_HRP_MAINNET).unwrap();
    let upper = sr.to_qr_textual(SHORT_RECEIVER_HRP_MAINNET).unwrap();
    assert!(lower.is_ascii());
    assert_eq!(upper, lower.to_ascii_uppercase());
    assert_eq!(
        ShortReceiver::from_textual(&lower, SHORT_RECEIVER_HRP_MAINNET).unwrap(),
        sr
    );
    assert_eq!(
        ShortReceiver::from_textual(&upper, SHORT_RECEIVER_HRP_MAINNET).unwrap(),
        sr
    );

    // Wrong HRP rejected.
    assert!(ShortReceiver::from_textual(&lower, SHORT_RECEIVER_HRP_TESTNET).is_err());

    // Tampered checksum rejected.
    let mut tampered = lower.clone().into_bytes();
    let last = tampered.len() - 1;
    tampered[last] = if tampered[last] == b'q' { b'p' } else { b'q' };
    let tampered_str = String::from_utf8(tampered).unwrap();
    assert!(ShortReceiver::from_textual(&tampered_str, SHORT_RECEIVER_HRP_MAINNET).is_err());
}

#[test]
fn slot_address_bijection_and_pki_row_padding() {
    let boundaries = [0u32, 4, 5, 20_479, 20_480, 20_484, 20_485, 100_000];
    for rank in boundaries {
        let addr = SlotAddress::from_rank(rank);
        assert_eq!(addr.to_rank(), Some(rank));
        assert!(addr.row_index < TABLE_ROWS_COUNT);
        assert!(addr.slot_index < DATA_ROW_ENTRIES_COUNT_MAX);
    }
    assert_eq!(DATA_TABLE_ENTRIES_COUNT_MAX, 20_480);
    assert_eq!(
        SlotAddress::from_rank(20_479),
        SlotAddress {
            table_index: 0,
            row_index: 4_095,
            slot_index: 4
        }
    );
    assert_eq!(
        SlotAddress::from_rank(20_480),
        SlotAddress {
            table_index: 1,
            row_index: 0,
            slot_index: 0
        }
    );
    assert_eq!(row_occupied_slots_count(6, 0), 5);
    assert_eq!(row_occupied_slots_count(6, 1), 1);
    assert_eq!(row_occupied_slots_count(6, 2), 0);

    let genesis = [0x33u8; 32];
    let entries: Vec<DataEntry> = (0..3u32)
        .map(|slot| DataEntry::new(&genesis, make_valid_ek(slot as u8 + 1), slot))
        .collect();
    let mut row = [0xeeu8; ROW_BYTES as usize];
    encode_data_row(&mut row, 0, 0, &entries, &genesis).unwrap();
    assert!(verify_row_zero_padding(&row, 3).is_ok());

    let decoded = decode_data_row(&row, &genesis, 0, 0, 3).unwrap();
    assert_eq!(decoded.occupied_slots_count(), 3);
    assert_eq!(decoded.entry(2).unwrap(), &entries[2]);

    // Corrupt trailing padding byte -> fail closed.
    let mut bad_row = row;
    bad_row[ROW_BYTES as usize - 1] = 0x01;
    assert_eq!(
        verify_row_zero_padding(&bad_row, 3),
        Err(ProtocolError::NonZeroPadding {
            byte_offset: ROW_BYTES - 1,
            byte_value: 0x01
        })
    );
    assert!(decode_row_entry(
        &bad_row,
        &genesis,
        3,
        SlotAddress::from_rank(0),
        &entries[0].digest
    )
    .is_err());

    // Corrupt unoccupied slot -> fail closed.
    let mut bad_slot = row;
    bad_slot[(3 * DATA_ENTRY_BYTES) as usize] = 0xff;
    assert!(verify_row_zero_padding(&bad_slot, 3).is_err());
}

#[test]
fn discovery_row_bucket_segments_and_adaptive_sealing() {
    let entry0 = make_discovery_entry(0x10, 100, 0, 0);
    let entry1 = make_discovery_entry(0x10, 100, 1, 2);
    let entry_smaller_tag = make_discovery_entry(0x05, 100, 2, 0);

    let payload = encode_discovery_action(&entry0.kem_ciphertext, entry0.tag);
    assert_eq!(payload.len(), DISCOVERY_ACTION_BYTES as usize);
    assert_eq!(&payload[..1_568], &entry0.kem_ciphertext);
    assert_eq!(&payload[1_568..1_600], entry0.tag.as_bytes());
    assert_eq!(entry0.tag.to_hex().len(), 64);
    assert_eq!(
        DiscoveryTag::from_hex(&entry0.tag.to_hex()).unwrap(),
        entry0.tag
    );
    assert!(DiscoveryTag::from_hex(&"10".repeat(16)).is_err());

    // DiscoveryEntry is 1,768 B with action_pos + 148 B compact action prefix.
    let encoded_entry = entry0.to_bytes();
    assert_eq!(encoded_entry.len(), 1_768);
    assert_eq!(&encoded_entry[..1_600], &payload);
    assert_eq!(&encoded_entry[1_600..1_604], &100u32.to_le_bytes());
    assert_eq!(&encoded_entry[1_604..1_608], &0u32.to_le_bytes());
    assert_eq!(&encoded_entry[1_608..1_612], &0u32.to_le_bytes());
    assert_eq!(
        &encoded_entry[1_612..1_620],
        &entry0.action_pos.to_le_bytes()
    );
    assert_eq!(&encoded_entry[1_620..1_652], &entry0.nullifier);
    assert_eq!(&encoded_entry[1_652..1_684], &entry0.cmx);
    assert_eq!(&encoded_entry[1_684..1_716], &entry0.ephemeral_key);
    assert_eq!(&encoded_entry[1_716..1_768], &entry0.enc_ciphertext_prefix);
    assert_eq!(DiscoveryEntry::decode(&encoded_entry), entry0);

    let handoff = entry0.to_enhance_handoff();
    assert_eq!(handoff.action_pos, entry0.action_pos);
    assert_eq!(handoff.opaque_payload, payload);
    assert_eq!(
        handoff.payload_leaf_hash,
        opaque_payload_entry_hash(&payload).unwrap()
    );

    let compact = DiscoveryCompactContext {
        action_pos: entry0.action_pos,
        nullifier: entry0.nullifier,
        cmx: entry0.cmx,
        ephemeral_key: entry0.ephemeral_key,
        enc_ciphertext_prefix: entry0.enc_ciphertext_prefix,
    };
    match parse_discovery_action(&payload) {
        DiscoveryActionOutcome::Valid(pref) => {
            assert_eq!(pref.to_entry(100, 0, 0, compact), entry0);
        }
        other => panic!("expected Valid, got {other:?}"),
    }
    assert_eq!(parse_discovery_action(&[]), DiscoveryActionOutcome::Ignored);
    assert_eq!(
        parse_discovery_action(&[0u8; 1_568]),
        DiscoveryActionOutcome::Ignored
    );
    let mut zkr1_bad_pad = [0u8; OPAQUE_PAYLOAD_LEN as usize];
    zkr1_bad_pad[..4].copy_from_slice(b"ZKR1");
    zkr1_bad_pad[OPAQUE_PAYLOAD_LEN as usize - 1] = 0x01;
    assert_eq!(
        parse_discovery_action(&zkr1_bad_pad),
        DiscoveryActionOutcome::Ignored
    );

    // Row encoding sorts by (tag, height, tx_index, action_index) and pads 1,120 trailing bytes.
    let mut row = [0x55u8; ROW_BYTES as usize];
    encode_discovery_row(
        &mut row,
        &[entry1.clone(), entry0.clone(), entry_smaller_tag.clone()],
    )
    .unwrap();
    assert!(verify_discovery_row_zero_padding(&row, 3).is_ok());
    let decoded = decode_discovery_row(&row).unwrap();
    assert_eq!(decoded.occupied_slots_count(), 3);
    assert_eq!(decoded.entry(0), Some(&entry_smaller_tag));
    assert_eq!(decoded.entry(1), Some(&entry0));
    assert_eq!(decoded.entry(2), Some(&entry1));
    assert_eq!(decoded.matching_entries(entry0.tag).count(), 2);

    // Non-zero byte in trailing 1,120-byte pad fails closed.
    let mut bad_pad = row;
    bad_pad[(DISCOVERY_ROW_ENTRIES_COUNT_MAX * DISCOVERY_ENTRY_BYTES) as usize] = 1;
    assert!(decode_discovery_row(&bad_pad).is_err());

    // Zero tag rejected.
    let mut zero_tag_entry = entry0.clone();
    zero_tag_entry.tag = DiscoveryTag::from_bytes([0u8; 32]);
    assert!(encode_discovery_row(&mut row, &[zero_tag_entry]).is_err());

    // Bucket divisor uses DISCOVERY_SPAN_ENTRIES_TARGET (2,048) for lambda <= 0.50.
    assert_eq!(discovery_n_buckets_for(0), 1);
    assert_eq!(discovery_n_buckets_for(2_048), 1);
    assert_eq!(discovery_n_buckets_for(2_049), 2);
    assert_eq!(
        discovery_n_buckets_for(DISCOVERY_SPAN_ENTRIES_HARD_MAX as usize),
        2
    );
    assert_eq!(discovery_n_buckets_for(4_096), 2);
    assert_eq!(discovery_n_buckets_for(4_097), 4);

    // Forced overflow across 8 duplicate-tag entries spills deterministically to segment 1 (4 + 4).
    let dup_entries: Vec<DiscoveryEntry> = (0..8u32)
        .map(|i| make_discovery_entry(0x77, 100, i, 0))
        .collect();
    let genesis = [0x33u8; 32];
    let built = build_discovery_scope_tables(&genesis, 0, &dup_entries).unwrap();
    assert_eq!(built.n_buckets, 1);
    assert_eq!(built.scope_seed, 0);
    assert_eq!(built.segments.len(), 2);
    assert_eq!(built.segments[0].entries_count, 4);
    assert_eq!(built.segments[1].entries_count, 4);
    assert_eq!(built.total_entries(), 8);

    // Adaptive count-or-day span sealing triggers (2,048 entries or 3,456 blocks).
    assert_eq!(DISCOVERY_SPAN_ENTRIES_TARGET, 2_048);
    assert_eq!(DISCOVERY_SPAN_ENTRIES_HARD_MAX, 2_377);
    assert!(!is_discovery_span_sealed(100, 100, DISCOVERY_SPAN_ENTRIES_TARGET - 1).unwrap());
    assert!(is_discovery_span_sealed(100, 100, DISCOVERY_SPAN_ENTRIES_TARGET).unwrap());
    assert!(!is_discovery_span_sealed(100, 100 + DISCOVERY_SPAN_BLOCKS_MAX - 2, 0).unwrap());
    assert!(is_discovery_span_sealed(100, 100 + DISCOVERY_SPAN_BLOCKS_MAX - 1, 0).unwrap());

    // Empty scope yields zero tables.
    let empty = build_discovery_scope_tables(&genesis, 0, &[]).unwrap();
    assert_eq!(empty.n_buckets, 1);
    assert!(empty.segments.is_empty());
}

#[test]
fn hybrid_kdf_opaque_payload_digest_fees_and_p6_outgoing_ock_recovery() {
    let genesis_a = [0x01u8; 32];
    let sk_hybrid = [0x77u8; 32];
    assert_eq!(HYBRID_CONTEXT, b"ironwood-hybrid-mlkem1024-v1");

    let account_seed_01 = derive_account_kem_seed(&[0x01; 32]);
    assert_eq!(
        format!(
            "{}{}",
            hex32::encode_hex32(&account_seed_01[..32].try_into().unwrap()),
            hex32::encode_hex32(&account_seed_01[32..].try_into().unwrap())
        ),
        "cf83da5a0f7d74cb695b1049196dd7713cb9ad21cb39b0771527301033fadb9551f7865e294e0c757ab90130a1bd4a2cae530f5f1eddd40c1b907a3c00357c50"
    );
    let div_seed_01_ext0 =
        derive_diversified_kem_seed(&[0x01; 32], KemDerivationScope::External, 0);
    assert_ne!(account_seed_01, div_seed_01_ext0);

    let seed_ext0 = derive_diversified_kem_seed(&sk_hybrid, KemDerivationScope::External, 0);
    let seed_ext1 = derive_diversified_kem_seed(&sk_hybrid, KemDerivationScope::External, 1);
    let seed_int0 = derive_diversified_kem_seed(&sk_hybrid, KemDerivationScope::Internal, 0);
    assert_ne!(seed_ext0, seed_ext1);
    assert_ne!(seed_ext0, seed_int0);
    assert_ne!(derive_ovk_hybrid(&sk_hybrid), [0u8; 32]);

    let d = [0x12u8; 11];
    let pk_d = [0x34u8; 32];
    let ek_digest = make_valid_ek(3).digest(&genesis_a);
    let kem_ss = [0x56u8; 32];
    let native_key = [0x78u8; 32];
    let epk = [0x9au8; 32];
    let cmx = [0xbcu8; 32];

    let tag0 = first_contact_tag(&genesis_a, &d, &pk_d, &ek_digest);
    let mut fc_preimage = Vec::new();
    fc_preimage.extend_from_slice(FIRST_CONTACT_TAG_DOMAIN);
    fc_preimage.extend_from_slice(&genesis_a);
    fc_preimage.extend_from_slice(&d);
    fc_preimage.extend_from_slice(&pk_d);
    fc_preimage.extend_from_slice(ek_digest.as_bytes());
    assert_eq!(tag0.as_bytes(), &sha256_bytes(&fc_preimage));
    let tag_c0 = channel_tag(&genesis_a, &kem_ss, 0);
    let mut ch_preimage = Vec::new();
    ch_preimage.extend_from_slice(CHANNEL_TAG_DOMAIN);
    ch_preimage.extend_from_slice(&genesis_a);
    ch_preimage.extend_from_slice(&kem_ss);
    ch_preimage.extend_from_slice(&0u64.to_le_bytes());
    assert_eq!(tag_c0.as_bytes(), &sha256_bytes(&ch_preimage));
    let tag_c1 = channel_tag(&genesis_a, &kem_ss, 1);
    assert_ne!(tag0, tag_c0);
    assert_ne!(tag_c0, tag_c1);

    // Fixed 1,600 B Variant 2 payload hashing (no length prefix) and rejection of other sizes.
    assert!(opaque_payload_entry_hash(&[]).is_err());
    assert!(ironwood_opaque_payload_digest_from_entries(&[&[]]).is_err());

    let opaque_payload = encode_discovery_action(&[0x22u8; 1_568], tag0);
    let other_payload = encode_discovery_action(&[0x44u8; 1_568], tag_c0);
    let bundle_digest =
        ironwood_opaque_payload_digest_from_entries(&[&opaque_payload[..], &other_payload[..]])
            .unwrap();
    let leaf_hash = opaque_payload_entry_hash(&opaque_payload).unwrap();
    let sibling_hash = opaque_payload_entry_hash(&other_payload).unwrap();
    let mut list_state = blake2b_simd::Params::new()
        .hash_length(32)
        .personal(b"ZTxIdIrnPaylList")
        .to_state();
    list_state.update(&leaf_hash);
    list_state.update(&sibling_hash);
    assert_eq!(bundle_digest, list_state.finalize().as_bytes());
    assert!(verify_opaque_payload_entry_against_digest(
        0,
        &opaque_payload,
        &[sibling_hash],
        &bundle_digest
    )
    .is_ok());
    assert!(verify_opaque_payload_entry_against_digest(
        1,
        &opaque_payload,
        &[sibling_hash],
        &bundle_digest
    )
    .is_err());

    let ctx_hash = default_context_hash();
    assert_eq!(ctx_hash, derive_context_hash(HYBRID_CONTEXT));
    let note_key = derive_bound_hybrid_note_key(
        &native_key,
        &epk,
        &kem_ss,
        &cmx,
        &opaque_payload,
        HYBRID_CONTEXT,
    )
    .unwrap();
    assert_eq!(
        note_key,
        derive_hybrid_note_key(&native_key, &epk, &kem_ss, &cmx, &leaf_hash, &ctx_hash)
    );

    // Canonical common-hybrid-mlkem ock' recovery round-trip + tamper checks.
    let ock = [0xeeu8; 32];
    let ock_prime = derive_outgoing_cipher_key(&ock, &opaque_payload, HYBRID_CONTEXT).unwrap();
    let out_ct = seal_outgoing_note_key(&ock_prime, &pk_d, &note_key);
    let (rec_pk_d, rec_note_key) =
        recover_outgoing_note_key(&ock, &opaque_payload, HYBRID_CONTEXT, &out_ct).unwrap();
    assert_eq!(rec_pk_d, pk_d);
    assert_eq!(rec_note_key, note_key);

    assert!(recover_outgoing_note_key(&ock, &other_payload, HYBRID_CONTEXT, &out_ct).is_err());
    assert!(recover_outgoing_note_key(&ock, &opaque_payload, b"other-context", &out_ct).is_err());
    let mut bad_ct = out_ct;
    bad_ct[0] ^= 0x01;
    assert_eq!(
        open_outgoing_note_key(&ock_prime, &bad_ct),
        Err(ProtocolError::OutgoingDecryptionFailed)
    );

    assert_eq!(ZIP317_OPAQUE_PAYLOAD_CHUNK_BYTES, 500);
    assert_eq!(zip317_opaque_payload_logical_actions(1).unwrap(), 4);
    assert_eq!(zip317_opaque_payload_total_logical_actions(1).unwrap(), 5);
    assert_eq!(zip317_opaque_payload_total_logical_actions(8).unwrap(), 40);
    assert_eq!(REGISTRATION_ACTION_BYTES, 1_600);
    assert_eq!(SOLO_REGISTRATION_FEE_ZAT, 5_000);
    assert_eq!(FULL_BATCH_REGISTRATION_FEE_ZAT, 40_000);
    assert_eq!(zip317_registration_bundle_fee_zat(1).unwrap(), 5_000);
    assert_eq!(zip317_registration_bundle_fee_zat(8).unwrap(), 40_000);
}

#[test]
fn direct_mlkem_trial_decryption_discovery_filler_and_tamper_rejection() {
    let genesis = [0x09u8; 32];
    let diversifier = [0x11u8; 11];
    let pk_d = [0x22u8; 32];
    let ek_digest = make_valid_ek(14).digest(&genesis);
    let ephemeral_key = [0x33u8; 32];
    let cmx = [0x44u8; 32];
    let native_key = [0x55u8; 32];
    let note_plaintext = b"ironwood hybrid note plaintext v1".to_vec();

    let ctx = HybridNoteActionContext {
        native_key: &native_key,
        ephemeral_key: &ephemeral_key,
        cmx: &cmx,
        context: HYBRID_CONTEXT,
    };

    let recipient_kem_ct = [0x66u8; KEM_CIPHERTEXT_BYTES as usize];
    let true_ss = sha256_bytes(b"recipient-true-shared-secret");
    let wrong_key_ss = sha256_bytes(b"wrong-key-implicit-rejection");
    let recipient_decaps = |ct: &[u8; KEM_CIPHERTEXT_BYTES as usize]| {
        if *ct == recipient_kem_ct {
            true_ss
        } else {
            wrong_key_ss
        }
    };
    let wrong_recipient_decaps = |_ct: &[u8; KEM_CIPHERTEXT_BYTES as usize]| wrong_key_ss;

    let tag = first_contact_tag(&genesis, &diversifier, &pk_d, &ek_digest);
    let discovery_payload = encode_discovery_action(&recipient_kem_ct, tag);
    assert_eq!(
        extract_trial_kem_ciphertext(&discovery_payload),
        Some(&recipient_kem_ct)
    );
    let discovery_note_key = derive_bound_hybrid_note_key(
        &native_key,
        &ephemeral_key,
        &true_ss,
        &cmx,
        &discovery_payload,
        HYBRID_CONTEXT,
    )
    .unwrap();
    let discovery_enc_ct = seal_hybrid_note_ciphertext(&discovery_note_key, &note_plaintext);
    let decrypted = try_trial_decrypt_opaque_payload(
        &ctx,
        &discovery_payload,
        &discovery_enc_ct,
        recipient_decaps,
    )
    .expect("1,600 B discovery payload must trial-decrypt");
    assert_eq!(decrypted.kem_shared_secret, true_ss);
    assert_eq!(decrypted.note_key, discovery_note_key);
    assert_eq!(decrypted.note_plaintext, note_plaintext);
    assert!(try_trial_decrypt_opaque_payload(
        &ctx,
        &discovery_payload,
        &discovery_enc_ct,
        wrong_recipient_decaps
    )
    .is_none());

    let mut tampered_tag = discovery_payload;
    tampered_tag[1_568] ^= 0x01;
    assert!(try_trial_decrypt_opaque_payload(
        &ctx,
        &tampered_tag,
        &discovery_enc_ct,
        recipient_decaps
    )
    .is_none());

    let mut tampered_tag_tail = discovery_payload;
    tampered_tag_tail[1_599] ^= 0x01;
    assert!(try_trial_decrypt_opaque_payload(
        &ctx,
        &tampered_tag_tail,
        &discovery_enc_ct,
        recipient_decaps
    )
    .is_none());

    let wrong_ctx = HybridNoteActionContext {
        context: b"wrong-context",
        ..ctx
    };
    assert!(try_trial_decrypt_opaque_payload(
        &wrong_ctx,
        &discovery_payload,
        &discovery_enc_ct,
        recipient_decaps
    )
    .is_none());

    let random_filler = [0xddu8; 32];
    let filler_payload = encode_padded_base_kem_action(&recipient_kem_ct, &random_filler);
    let filler_note_key = derive_bound_hybrid_note_key(
        &native_key,
        &ephemeral_key,
        &true_ss,
        &cmx,
        &filler_payload,
        HYBRID_CONTEXT,
    )
    .unwrap();
    let filler_enc_ct = seal_hybrid_note_ciphertext(&filler_note_key, &note_plaintext);
    assert_eq!(
        try_trial_decrypt_opaque_payload(&ctx, &filler_payload, &filler_enc_ct, recipient_decaps)
            .unwrap()
            .note_key,
        filler_note_key
    );

    for unsupported_len in [0usize, 1_568, 1_599, 1_601, 2_048] {
        let unsupported = vec![0x11u8; unsupported_len];
        let mut called = false;
        assert!(
            try_trial_decrypt_opaque_payload(&ctx, &unsupported, &discovery_enc_ct, |_| {
                called = true;
                true_ss
            })
            .is_none()
        );
        assert!(!called);
    }
}

#[test]
fn req_pqek_uri_codec_roundtrip_and_fail_closed() {
    let ek = make_valid_ek(12);
    let req = PqPaymentRequest::new("u1validtestaddress0001", ek.clone())
        .unwrap()
        .with_amount("1.25")
        .unwrap()
        .with_memo_text("ironwood pq")
        .unwrap();

    assert!(req.requires_animated_ur().unwrap());
    let uri = req.encode_uri().unwrap();
    let decoded = PqPaymentRequest::decode_uri(&uri).unwrap();
    assert_eq!(decoded, req);

    // Reject unknown req-* parameter, duplicate param, fragment, and bad amount.
    let with_unknown_req = format!("{uri}&req-future=1");
    assert!(matches!(
        PqPaymentRequest::decode_uri(&with_unknown_req),
        Err(UriError::UnsupportedRequiredParam { .. })
    ));
    let with_dup = format!("{uri}&amount=2.0");
    assert!(matches!(
        PqPaymentRequest::decode_uri(&with_dup),
        Err(UriError::DuplicateQueryParam { .. })
    ));
    let with_frag = format!("{uri}#frag");
    assert_eq!(
        PqPaymentRequest::decode_uri(&with_frag),
        Err(UriError::ForbiddenCharacter)
    );
    assert!(PqPaymentRequest::new("u1valid", ek.clone())
        .unwrap()
        .with_amount("21000000.00000001")
        .is_err());

    // Base64url round-trip & padding rejection.
    let b64 = encode_ek_base64url(&ek);
    assert_eq!(b64.len(), REQ_PQEK_BASE64URL_CHARS as usize);
    assert_eq!(REQ_PQEK_BASE64URL_CHARS, 2_091);
    assert_eq!(decode_ek_base64url(&b64).unwrap(), ek);
    assert!(decode_ek_base64url(&format!("{b64}=")).is_err());
}

#[test]
fn map_canonicalization_freshness_and_wire_framing() {
    let genesis = [0x99u8; 32];
    let anchor_hash = [0x88u8; 32];
    assert!(is_publish_tick(104, 100));
    assert!(!is_publish_tick(105, 100));
    assert_eq!(latest_publish_anchor(101, 100), None);
    assert_eq!(latest_publish_anchor(102, 100), Some(100));
    assert_eq!(latest_publish_anchor(106, 100), Some(104));

    let desc =
        TableDescriptor::new(&genesis, 0, 5, TableState::Open, [0x11; 32], [0x22; 32]).unwrap();
    let rhash = running_hash_update(&running_hash_initial(), &KeyDigest::from_bytes([0x33; 32]));
    let map = RegistryMapDocument::new(RegistryMapDocumentParams {
        network: "regtest".to_owned(),
        genesis_hash: genesis,
        activation_height: 100,
        anchor_height: 104,
        anchor_hash,
        total_entries_count: 5,
        running_hash: rhash,
        tables: vec![desc.clone()],
    })
    .unwrap();

    let (json, sha) = map.to_canonical_json_with_sha256().unwrap();
    let parsed = verify_registry_map_response(
        &json,
        &hex32::encode_hex32(&sha),
        &genesis,
        106,
        &anchor_hash,
    )
    .unwrap();
    assert_eq!(parsed, map);

    // P1: tip=105 means anchor=104 only has 2 inclusive confirmations -> MUST fail.
    assert!(matches!(
        map.validate_freshness(105, &genesis, &anchor_hash),
        Err(ProtocolError::MapFreshnessError { .. })
    ));
    // Stale by > 4 blocks behind tip - 2 -> MUST fail (tip=111 => raw_anchor=109, lag=5 > 4).
    assert!(matches!(
        map.validate_freshness(111, &genesis, &anchor_hash),
        Err(ProtocolError::MapFreshnessError { .. })
    ));
    // Non-canonical JSON with trailing space rejected.
    let mut non_canon = json.clone();
    non_canon.push(b' ');
    assert!(RegistryMapDocument::from_canonical_json(&non_canon, None).is_err());

    // Discovery map freshness & contiguity.
    let seg0 =
        DiscoverySegmentDescriptor::new(&genesis, 0, 0, 0, 0, 2, [0x44; 32], [0x55; 32]).unwrap();
    let ep0 =
        DiscoveryEpochDescriptor::new(&genesis, 0, 100, 104, 104, 2, 1, 0, vec![seg0.clone()])
            .unwrap();
    let dmap = DiscoveryMapDocument::new(DiscoveryMapDocumentParams {
        genesis_hash: genesis,
        activation_height: 100,
        anchor_height: 104,
        anchor_hash,
        total_entries_count: 2,
        running_hash: [0x66; 32],
        epochs: vec![ep0],
    })
    .unwrap();
    let (djson, dsha) = dmap.to_canonical_json_with_sha256().unwrap();
    assert_eq!(
        verify_discovery_map_response(
            &djson,
            &hex32::encode_hex32(&dsha),
            &genesis,
            106,
            &anchor_hash
        )
        .unwrap(),
        dmap
    );
    assert!(dmap
        .validate_freshness(105, &genesis, &anchor_hash)
        .is_err());

    // ZKP1 & ZDQ1 52-byte framing and scratch pool 429 backpressure.
    let hdr = QueryHeader::new(desc.session_id, [0x7au8; 16]);
    let req_frame = encode_query_request(&hdr, &vec![0x11u8; 28_160]).unwrap();
    assert_eq!(req_frame.len(), P8_QUERY_REQUEST_BYTES as usize);
    let (parsed_hdr, payload) = parse_query_request(&req_frame).unwrap();
    assert_eq!(parsed_hdr, hdr);
    assert_eq!(payload.len(), 28_160);
    assert!(matches!(
        parse_query_request(&vec![0u8; P8_QUERY_REQUEST_BYTES as usize + 1]),
        Err(PirError::PayloadTooLarge { .. })
    ));
    let reply_frame = encode_query_response(&hdr, &vec![0x22u8; 10_240]).unwrap();
    assert_eq!(reply_frame.len(), P8_QUERY_REPLY_BYTES as usize);
    assert_eq!(
        parse_query_response(&hdr, &reply_frame).unwrap().len(),
        10_240
    );

    let dhdr = DiscoveryQueryHeader::new(seg0.session_id, [0x9bu8; 16]);
    let dreq = encode_discovery_query_frame(&dhdr, &vec![0x33u8; 28_160]).unwrap();
    assert!(parse_discovery_query_frame(&dreq, seg0.session_id).is_ok());
    assert!(parse_discovery_query_frame(&dreq, SessionId::from_bytes([0u8; 32])).is_err());
    let drep = encode_discovery_reply_frame(&dhdr, &vec![0x44u8; 10_240]).unwrap();
    assert_eq!(
        parse_discovery_reply_frame(&drep, &dhdr).unwrap().len(),
        10_240
    );

    let pool = QueryScratchPool::new(1).unwrap();
    let g1 = pool.try_acquire().unwrap();
    assert_eq!(pool.try_acquire().err(), Some(PirError::TooManyRequests));
    drop(g1);
    assert!(pool.try_acquire().is_ok());
}

#[test]
fn mock_pir_client_verifiers_pki_and_discovery_roundtrip() {
    let genesis = [0xaau8; 32];
    let anchor_hash = [0xbbu8; 32];
    let ek = make_valid_ek(21);
    let digest = ek.digest(&genesis);
    let rank_index = 11u32; // row 2, slot 1
    let receiver = ShortReceiver::new([0x01; 11], [0x02; 32], digest, rank_index);

    // Build 32 MiB PKI table with 14 entries.
    let mut pki_rows = vec![0u8; TABLE_BYTES as usize];
    for r in 0..14u32 {
        let entry_ek = if r == rank_index {
            ek.clone()
        } else {
            make_valid_ek((r as u8).wrapping_add(1))
        };
        let entry = DataEntry::new(&genesis, entry_ek, r);
        let addr = SlotAddress::from_rank(r);
        let start = (addr.row_index as usize) * (ROW_BYTES as usize)
            + (addr.slot_index as usize) * (DATA_ENTRY_BYTES as usize);
        let slot: &mut [u8; DATA_ENTRY_BYTES as usize] = (&mut pki_rows
            [start..(start + DATA_ENTRY_BYTES as usize)])
            .try_into()
            .unwrap();
        entry.encode_into(slot);
    }

    let pki_backend = MockPirBackend::registry(genesis);
    let prepared = pki_backend.prepare_registry_table(&pki_rows, 14).unwrap();
    assert_eq!(prepared.public_setup.len(), P8_PUBLIC_SETUP_BYTES as usize);
    let table_desc = TableDescriptor::new(
        &genesis,
        0,
        14,
        TableState::Open,
        prepared.rows_sha256,
        prepared.public_sha256,
    )
    .unwrap();
    let map = RegistryMapDocument::new(RegistryMapDocumentParams {
        network: "regtest".to_owned(),
        genesis_hash: genesis,
        activation_height: 100,
        anchor_height: 104,
        anchor_hash,
        total_entries_count: 14,
        running_hash: running_hash_update(&running_hash_initial(), &digest),
        tables: vec![table_desc],
    })
    .unwrap();

    let verifier = PkiLookupVerifier::new(genesis, pki_backend.clone());
    let pending = verifier.prepare_lookup(&map, &receiver).unwrap();
    let (hdr, raw_q) = parse_query_request(&pending.request_frame).unwrap();
    let pool = QueryScratchPool::new(2).unwrap();
    let mut scratch = pool.try_acquire().unwrap();
    let raw_reply = pki_backend
        .evaluate_query(&prepared.data, raw_q, scratch.as_mut_slice())
        .unwrap();
    let reply_frame = encode_query_response(&hdr, &raw_reply).unwrap();
    let verified_ek = verifier
        .complete_lookup(&pending, &prepared.public_setup, &reply_frame)
        .unwrap();
    assert_eq!(verified_ek, ek);

    // Tampered public setup fails closed.
    let mut bad_setup = (*prepared.public_setup).clone();
    bad_setup[0] ^= 0xff;
    assert_eq!(
        verifier.complete_lookup(&pending, &bad_setup, &reply_frame),
        Err(ClientError::PublicSetupDigestMismatch)
    );

    // Build Multi-segment Discovery tables with 8 duplicate-tag entries (4 in seg 0, 4 in seg 1).
    let target_tag = DiscoveryTag::from_bytes([0x42u8; 32]);
    let dup_entries: Vec<DiscoveryEntry> = (0..8u32)
        .map(|i| make_discovery_entry(0x42, 101 + (i / 3), i, 0))
        .collect();
    let built = build_discovery_scope_tables(&genesis, 0, &dup_entries).unwrap();
    assert_eq!(built.segments.len(), 2);

    let disc_backend = MockPirBackend::discovery(genesis);
    let mut prepared_segs = Vec::new();
    let mut seg_descs = Vec::new();
    for seg in &built.segments {
        let p = disc_backend
            .prepare_discovery_table(&seg.rows, &seg.row_counts)
            .unwrap();
        let d = DiscoverySegmentDescriptor::new(
            &genesis,
            0,
            seg.bucket,
            seg.segment,
            seg.seed,
            seg.entries_count,
            p.rows_sha256,
            p.public_sha256,
        )
        .unwrap();
        prepared_segs.push(p);
        seg_descs.push(d);
    }
    let ep_desc = DiscoveryEpochDescriptor::new(
        &genesis,
        0,
        100,
        104,
        104,
        8,
        built.n_buckets,
        built.scope_seed,
        seg_descs,
    )
    .unwrap();
    let dmap = DiscoveryMapDocument::new(DiscoveryMapDocumentParams {
        genesis_hash: genesis,
        activation_height: 100,
        anchor_height: 104,
        anchor_hash,
        total_entries_count: 8,
        running_hash: [0x11; 32],
        epochs: vec![ep_desc],
    })
    .unwrap();

    let dverifier = DiscoveryScanVerifier::new(genesis, disc_backend.clone());
    let pending_reqs = dverifier
        .prepare_bucket_lookups(&dmap, 0, target_tag)
        .unwrap();
    assert_eq!(pending_reqs.len(), 2);
    // Miss and dummy lookups generate identical query counts and sizes.
    let miss_reqs = dverifier
        .prepare_bucket_lookups(&dmap, 0, DiscoveryTag::from_bytes([0xfe; 32]))
        .unwrap();
    assert_eq!(miss_reqs.len(), pending_reqs.len());
    let dummy_reqs = dverifier.prepare_dummy_bucket_lookups(&dmap, 0).unwrap();
    assert_eq!(dummy_reqs.len(), pending_reqs.len());

    let mut reply_frames = Vec::new();
    for (req, prep) in pending_reqs.iter().zip(prepared_segs.iter()) {
        let (dhdr, draw_q) =
            parse_discovery_query_frame(&req.request_frame, req.session_id()).unwrap();
        let draw_rep = disc_backend
            .evaluate_query(&prep.data, draw_q, scratch.as_mut_slice())
            .unwrap();
        reply_frames.push(encode_discovery_reply_frame(&dhdr, &draw_rep).unwrap());
    }
    let reply_refs: Vec<(&[u8], &[u8])> = prepared_segs
        .iter()
        .zip(reply_frames.iter())
        .map(|(p, r)| (p.public_setup.as_slice(), r.as_slice()))
        .collect();
    let found = dverifier
        .complete_bucket_lookups(&pending_reqs, &reply_refs, target_tag)
        .unwrap();
    assert_eq!(found.len(), 8);
    let mut expected_sorted = dup_entries.clone();
    expected_sorted.sort_by_key(|e| e.sort_key());
    let mut found_sorted = found.clone();
    found_sorted.sort_by_key(|e| e.sort_key());
    assert_eq!(found_sorted, expected_sorted);
}

#[cfg(feature = "native-reinspiring")]
#[test]
fn native_p8_roundtrip_pki_and_discovery() {
    use crate::pir::{IronwoodPirEngine, NativeP8Backend, PirDomain};

    let genesis = [0x5au8; 32];
    let anchor_hash = [0x6bu8; 32];
    let ek = make_valid_ek(37);
    let digest = ek.digest(&genesis);
    let rank_index = 42u32; // row 7, slot 0
    let receiver = ShortReceiver::new([0x09; 11], [0x08; 32], digest, rank_index);

    let mut pki_rows = vec![0u8; TABLE_BYTES as usize];
    for r in 0..45u32 {
        let entry_ek = if r == rank_index {
            ek.clone()
        } else {
            make_valid_ek((r as u8).wrapping_add(1))
        };
        let entry = DataEntry::new(&genesis, entry_ek, r);
        let addr = SlotAddress::from_rank(r);
        let start = (addr.row_index as usize) * (ROW_BYTES as usize)
            + (addr.slot_index as usize) * (DATA_ENTRY_BYTES as usize);
        let slot: &mut [u8; DATA_ENTRY_BYTES as usize] = (&mut pki_rows
            [start..(start + DATA_ENTRY_BYTES as usize)])
            .try_into()
            .unwrap();
        entry.encode_into(slot);
    }

    let backend = NativeP8Backend::registry(genesis);
    let prepared = backend.prepare_registry_table(&pki_rows, 45).unwrap();
    assert_eq!(prepared.public_setup.len(), P8_PUBLIC_SETUP_BYTES as usize);
    assert!(prepared.data.held_bytes() > u64::from(TABLE_BYTES));

    let table_desc = TableDescriptor::new(
        &genesis,
        0,
        45,
        TableState::Open,
        prepared.rows_sha256,
        prepared.public_sha256,
    )
    .unwrap();
    let map = RegistryMapDocument::new(RegistryMapDocumentParams {
        network: "regtest".to_owned(),
        genesis_hash: genesis,
        activation_height: 100,
        anchor_height: 104,
        anchor_hash,
        total_entries_count: 45,
        running_hash: running_hash_update(&running_hash_initial(), &digest),
        tables: vec![table_desc],
    })
    .unwrap();

    let verifier = PkiLookupVerifier::new(genesis, backend);
    let pending = verifier.prepare_lookup(&map, &receiver).unwrap();
    let (hdr, raw_q) = parse_query_request(&pending.request_frame).unwrap();
    let pool = QueryScratchPool::new(1).unwrap();
    let mut scratch = pool.try_acquire().unwrap();
    let raw_reply = verifier
        .backend()
        .evaluate_query(&prepared.data, raw_q, scratch.as_mut_slice())
        .unwrap();
    let reply_frame = encode_query_response(&hdr, &raw_reply).unwrap();
    let recovered = verifier
        .complete_lookup(&pending, &prepared.public_setup, &reply_frame)
        .unwrap();
    assert_eq!(recovered, ek);

    // Also exercise IronwoodPirEngine::native_p8 on Discovery domain.
    let engine = IronwoodPirEngine::native_p8(PirDomain::Discovery, genesis);
    assert!(engine.is_native_p8());
    let tag = DiscoveryTag::from_bytes([0x7cu8; 32]);
    let disc_entry = make_discovery_entry(0x7c, 103, 2, 0);
    let built =
        build_discovery_scope_tables(&genesis, 0, std::slice::from_ref(&disc_entry)).unwrap();
    let seg = &built.segments[0];
    let disc_prepared = engine
        .prepare_discovery_table(&seg.rows, &seg.row_counts)
        .unwrap();
    let seg_desc = DiscoverySegmentDescriptor::new(
        &genesis,
        0,
        seg.bucket,
        seg.segment,
        seg.seed,
        seg.entries_count,
        disc_prepared.rows_sha256,
        disc_prepared.public_sha256,
    )
    .unwrap();
    let ep_desc = DiscoveryEpochDescriptor::new(
        &genesis,
        0,
        100,
        104,
        104,
        1,
        built.n_buckets,
        built.scope_seed,
        vec![seg_desc],
    )
    .unwrap();
    let dmap = DiscoveryMapDocument::new(DiscoveryMapDocumentParams {
        genesis_hash: genesis,
        activation_height: 100,
        anchor_height: 104,
        anchor_hash,
        total_entries_count: 1,
        running_hash: [0x22; 32],
        epochs: vec![ep_desc],
    })
    .unwrap();

    let dverifier = DiscoveryScanVerifier::new(genesis, engine);
    let dpending = dverifier.prepare_bucket_lookups(&dmap, 0, tag).unwrap();
    assert_eq!(dpending.len(), 1);
    let (dhdr, draw_q) =
        parse_discovery_query_frame(&dpending[0].request_frame, dpending[0].session_id()).unwrap();
    let draw_reply = dverifier
        .backend()
        .evaluate_query(&disc_prepared.data, draw_q, scratch.as_mut_slice())
        .unwrap();
    let drep_frame = encode_discovery_reply_frame(&dhdr, &draw_reply).unwrap();
    let found = dverifier
        .complete_bucket_lookups(
            &dpending,
            &[(&disc_prepared.public_setup, &drep_frame)],
            tag,
        )
        .unwrap();
    assert_eq!(found, vec![disc_entry]);
}
