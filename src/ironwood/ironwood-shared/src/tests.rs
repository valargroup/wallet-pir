//! Focused, fast unit tests for `ironwood-shared` protocol, table geometry, crypto/KDF,
//! wire maps, framing, client verifiers, mock PIR, and native P8 `reinspiring` round-trip.

use crate::client::{
    recover_outgoing_note_key, verify_discovery_chunk_response, verify_discovery_map_response,
    verify_registry_chunk_response, verify_registry_map_response, DiscoveryScanVerifier,
    PkiLookupVerifier,
};
use crate::crypto::{
    default_context_hash, delivery_tags, derive_bound_hybrid_note_key, derive_context_hash,
    derive_hybrid_note_key, derive_outgoing_cipher_key, extract_trial_kem_ciphertext,
    open_outgoing_note_key, seal_hybrid_note_ciphertext, seal_outgoing_note_key,
    try_trial_decrypt_opaque_payload, HybridNoteActionContext,
};
use crate::error::{ClientError, PirError, ProtocolError, UriError};
use crate::pir::{MockClientSecret, MockPirBackend, PirBackend, QueryScratchPool};
use crate::protocol::{
    encode_registration_action, hex32, ironwood_opaque_payload_digest_from_entries,
    is_valid_fips203_ek_bytes, opaque_payload_entry_hash, parse_registration_action,
    running_hash_initial, running_hash_update, sha256_bytes, sorted_distinct_registration_order,
    validate_fips203_ek_bytes, verify_opaque_payload_entry_against_digest,
    zip317_opaque_payload_logical_actions, zip317_opaque_payload_total_logical_actions,
    zip317_registration_bundle_fee_zat, EncapsulationKey, KeyDigest, RegistrationActionOutcome,
    RegistrationMalformedReason, SessionId, ShortReceiver, COMPACT_CIPHERTEXT_PREFIX_BYTES,
    DATA_ENTRY_BYTES, DATA_ROW_ENTRIES_COUNT_MAX, DATA_TABLE_ENTRIES_COUNT_MAX,
    DISCOVERY_ACTION_BYTES, DISCOVERY_ENTRY_BYTES, DISCOVERY_ROW_ENTRIES_COUNT_MAX,
    DISCOVERY_SPAN_BLOCKS_MAX, DISCOVERY_SPAN_ENTRIES_HARD_MAX, DISCOVERY_SPAN_ENTRIES_TARGET,
    DISCOVERY_SPILL_BYTES_MAX, FULL_BATCH_REGISTRATION_FEE_ZAT, HYBRID_CONTEXT,
    KEM_CIPHERTEXT_BYTES, KEY_BYTES, MAP_CHUNK_DESCRIPTORS_MAX, ML_KEM_1024_POLY_BYTES,
    ML_KEM_MODULUS_Q, MOCK_PROFILE_ID, OPAQUE_PAYLOAD_LEN, P8_PUBLIC_SETUP_BYTES,
    P8_QUERY_REPLY_BYTES, P8_QUERY_REQUEST_BYTES, REGISTRATION_ACTION_BYTES, REGISTRATION_MAGIC,
    ROW_BYTES, SHORT_RECEIVER_BYTES, SHORT_RECEIVER_HRP_MAINNET, SHORT_RECEIVER_HRP_TESTNET,
    SOLO_REGISTRATION_FEE_ZAT, TABLE_BYTES, TABLE_ROWS_COUNT, ZIP317_OPAQUE_PAYLOAD_CHUNK_BYTES,
};
use crate::table::{
    build_discovery_scope_tables, decode_data_row, decode_discovery_row, decode_row_entry,
    decode_spill_file, discovery_n_buckets_for, encode_data_row, encode_discovery_action,
    encode_discovery_row, encode_padded_base_kem_action, is_discovery_span_sealed,
    kem_ciphertext_avoids_reserved_prefix, parse_discovery_action, row_occupied_slots_count,
    verify_discovery_row_zero_padding, verify_row_zero_padding, DataEntry, DiscoveryActionOutcome,
    DiscoveryCompactContext, DiscoveryEntry, DiscoveryTag, SlotAddress,
};
use crate::uri::{
    decode_ek_base64url, encode_ek_base64url, PqPaymentRequest, REQ_PQEK_BASE64URL_CHARS,
};
use crate::wire::{
    build_discovery_map_and_chunks, build_registry_map_and_chunks, encode_discovery_query_frame,
    encode_discovery_reply_frame, encode_query_request, encode_query_response, encode_rank_index,
    is_publish_tick, latest_publish_anchor, lookup_rank_in_index, parse_discovery_query_frame,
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
    assert_eq!(&payload[..1_658], &entry0.kem_ciphertext);
    assert_eq!(&payload[1_658..1_690], entry0.tag.as_bytes());
    assert_eq!(entry0.tag.to_hex().len(), 64);
    assert_eq!(
        DiscoveryTag::from_hex(&entry0.tag.to_hex()).unwrap(),
        entry0.tag
    );
    assert!(DiscoveryTag::from_hex(&"10".repeat(16)).is_err());

    // DiscoveryEntry is 1,858 B with action_pos + 148 B compact output prefix.
    let encoded_entry = entry0.to_bytes();
    assert_eq!(encoded_entry.len(), 1_858);
    assert_eq!(&encoded_entry[..1_690], &payload);
    assert_eq!(&encoded_entry[1_690..1_694], &100u32.to_le_bytes());
    assert_eq!(&encoded_entry[1_694..1_698], &0u32.to_le_bytes());
    assert_eq!(&encoded_entry[1_698..1_702], &0u32.to_le_bytes());
    assert_eq!(
        &encoded_entry[1_702..1_710],
        &entry0.action_pos.to_le_bytes()
    );
    assert_eq!(&encoded_entry[1_710..1_742], &entry0.nullifier);
    assert_eq!(&encoded_entry[1_742..1_774], &entry0.cmx);
    assert_eq!(&encoded_entry[1_774..1_806], &entry0.ephemeral_key);
    assert_eq!(&encoded_entry[1_806..1_858], &entry0.enc_ciphertext_prefix);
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
        parse_discovery_action(&[0u8; 1_600]),
        DiscoveryActionOutcome::Ignored
    );
    assert_eq!(
        parse_discovery_action(&[0u8; 1_952]),
        DiscoveryActionOutcome::Ignored
    );
    let mut zkr1_bad_pad = [0u8; OPAQUE_PAYLOAD_LEN as usize];
    zkr1_bad_pad[..4].copy_from_slice(b"ZKR1");
    zkr1_bad_pad[OPAQUE_PAYLOAD_LEN as usize - 1] = 0x01;
    assert_eq!(
        parse_discovery_action(&zkr1_bad_pad),
        DiscoveryActionOutcome::Ignored
    );

    // Row encoding sorts by (tag, height, tx_index, action_index) and pads 760 trailing bytes.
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
    assert_eq!(decoded.matching_entries(entry0.lookup()).count(), 2);

    // Non-zero byte in trailing 760-byte pad fails closed.
    let mut bad_pad = row;
    bad_pad[(DISCOVERY_ROW_ENTRIES_COUNT_MAX * DISCOVERY_ENTRY_BYTES) as usize] = 1;
    assert!(decode_discovery_row(&bad_pad).is_err());

    // All-zero tag is accepted when height > 0; height == 0 is rejected as an empty-slot sentinel.
    let mut zero_tag_entry = entry0.clone();
    zero_tag_entry.tag = DiscoveryTag::from_bytes([0u8; 32]);
    encode_discovery_row(&mut row, std::slice::from_ref(&zero_tag_entry)).unwrap();
    assert_eq!(
        decode_discovery_row(&row).unwrap().entries(),
        std::slice::from_ref(&zero_tag_entry)
    );
    let mut zero_height_entry = entry0.clone();
    zero_height_entry.height = 0;
    assert!(encode_discovery_row(&mut row, &[zero_height_entry]).is_err());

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

    // Per-lookup cap K = 4: 8 duplicate-tag entries keep 4 in segment 0 and place 4 in public spill.
    let dup_entries: Vec<DiscoveryEntry> = (0..8u32)
        .map(|i| make_discovery_entry(0x77, 100, i, 0))
        .collect();
    let genesis = [0x33u8; 32];
    let built = build_discovery_scope_tables(&genesis, 0, &dup_entries).unwrap();
    assert_eq!(built.n_buckets, 1);
    assert_eq!(built.segments.len(), 1);
    assert_eq!(built.pir_entries_count, 4);
    assert_eq!(built.spill_entries.len(), 4);
    assert_eq!(built.total_entries(), 4);
    assert_eq!(built.total_indexed_entries(), 8);
    let decoded_spill =
        decode_spill_file(&built.spill_bytes, 4, &built.spill_sha256, 100, 100).unwrap();
    assert_eq!(decoded_spill, built.spill_entries);

    // Adaptive count-or-day span sealing triggers (2,048 entries, or non-empty and 3,456 blocks).
    assert_eq!(DISCOVERY_SPAN_ENTRIES_TARGET, 2_048);
    assert_eq!(DISCOVERY_SPAN_ENTRIES_HARD_MAX, 2_377);
    assert!(!is_discovery_span_sealed(100, 100, DISCOVERY_SPAN_ENTRIES_TARGET - 1).unwrap());
    assert!(is_discovery_span_sealed(100, 100, DISCOVERY_SPAN_ENTRIES_TARGET).unwrap());
    assert!(!is_discovery_span_sealed(100, 100 + DISCOVERY_SPAN_BLOCKS_MAX - 2, 1).unwrap());
    assert!(is_discovery_span_sealed(100, 100 + DISCOVERY_SPAN_BLOCKS_MAX - 1, 1).unwrap());
    // Empty spans stay open across quiet days instead of creating empty daily spans.
    assert!(!is_discovery_span_sealed(100, 100 + DISCOVERY_SPAN_BLOCKS_MAX + 500, 0).unwrap());

    // Empty scope yields zero tables and empty spill file.
    let empty = build_discovery_scope_tables(&genesis, 0, &[]).unwrap();
    assert_eq!(empty.n_buckets, 1);
    assert!(empty.segments.is_empty());
    assert_eq!(empty.pir_entries_count, 0);
    assert!(empty.spill_entries.is_empty());
    assert_eq!(empty.spill_sha256, sha256_bytes(&[]));
}

#[test]
fn hybrid_kdf_opaque_payload_digest_fees_and_p6_outgoing_ock_recovery() {
    let genesis_a = [0x01u8; 32];
    assert_eq!(
        HYBRID_CONTEXT,
        b"ironwood-joinsplit-hybrid-mlkem1024-kemeleon-poc1"
    );

    let ironwood_raw = [0x11u8; 43];
    let ek_raw = *make_valid_ek(7).as_bytes();
    let pk_d = [0x34u8; 32];
    let kem_ss = [0x56u8; 32];
    let native_key = [0x78u8; 32];
    let epk = [0x9au8; 32];
    let cmx = [0xbcu8; 32];

    let tag0 = DiscoveryTag::from_bytes(delivery_tags::first_tag_from_raw(
        &genesis_a,
        &ironwood_raw,
        &ek_raw,
    ));
    let tag0_other_gen = DiscoveryTag::from_bytes(delivery_tags::first_tag_from_raw(
        &[0xbbu8; 32],
        &ironwood_raw,
        &ek_raw,
    ));
    assert_ne!(tag0, tag0_other_gen);

    let opaque_payload = encode_discovery_action(&[0x22u8; 1_658], tag0);
    let leaf_hash = opaque_payload_entry_hash(&opaque_payload).unwrap();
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

    let chan_secret = delivery_tags::channel_secret(&note_key);
    let lookup_c1 = delivery_tags::Sequence::Channel.lookup(&genesis_a, &chan_secret, 1);
    let tag_c0 = DiscoveryTag::from_bytes(delivery_tags::Sequence::Channel.tag(
        &genesis_a,
        &chan_secret,
        1,
        &cmx,
    ));
    assert_eq!(tag_c0.lookup(), lookup_c1);
    let tag_c0_other_cmx = DiscoveryTag::from_bytes(delivery_tags::Sequence::Channel.tag(
        &genesis_a,
        &chan_secret,
        1,
        &[0xdeu8; 32],
    ));
    assert_eq!(tag_c0.lookup(), tag_c0_other_cmx.lookup());
    assert_ne!(tag_c0, tag_c0_other_cmx);
    let tag_c1 = DiscoveryTag::from_bytes(delivery_tags::Sequence::Channel.tag(
        &genesis_a,
        &chan_secret,
        2,
        &cmx,
    ));
    assert_ne!(tag0, tag_c0);
    assert_ne!(tag_c0.lookup(), tag_c1.lookup());

    // Fixed 1,690 B Hinoki Variant 1 payload hashing (no length prefix), frozen common#1456
    // vectors, and rejection of retired 1,600 B / 1,952 B widths.
    assert!(opaque_payload_entry_hash(&[]).is_err());
    assert!(ironwood_opaque_payload_digest_from_entries(&[&[]]).is_err());
    assert_eq!(
        hex::encode(opaque_payload_entry_hash(&[1u8; OPAQUE_PAYLOAD_LEN as usize]).unwrap()),
        "ef17bf1353ed2753b6ea9ab984488570f6549d08629d98dfa4cd9a43e9248ee9"
    );
    assert_eq!(
        hex::encode(
            ironwood_opaque_payload_digest_from_entries(&[&[1u8; OPAQUE_PAYLOAD_LEN as usize][..]])
                .unwrap()
        ),
        "fc10a5e6c8534f3138e7cf82d51a8c868c52efc64d7cc6221c92715d1d7a6989"
    );
    assert_eq!(
        hex::encode(
            ironwood_opaque_payload_digest_from_entries(&[
                &[1u8; OPAQUE_PAYLOAD_LEN as usize][..],
                &[2u8; OPAQUE_PAYLOAD_LEN as usize][..],
            ])
            .unwrap()
        ),
        "09fae0b3a41b1c87c6a9224097692417812e63d80d6dfd74afa32ed5a4bd6d61"
    );

    let other_payload = encode_discovery_action(&[0x44u8; 1_658], tag_c0);
    let bundle_digest =
        ironwood_opaque_payload_digest_from_entries(&[&opaque_payload[..], &other_payload[..]])
            .unwrap();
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
    assert_eq!(REGISTRATION_ACTION_BYTES, 1_690);
    assert_eq!(SOLO_REGISTRATION_FEE_ZAT, 5_000);
    assert_eq!(FULL_BATCH_REGISTRATION_FEE_ZAT, 40_000);
    assert_eq!(zip317_registration_bundle_fee_zat(1).unwrap(), 5_000);
    assert_eq!(zip317_registration_bundle_fee_zat(8).unwrap(), 40_000);
}

#[test]
fn direct_mlkem_trial_decryption_discovery_filler_and_tamper_rejection() {
    let genesis = [0x09u8; 32];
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

    let tag = DiscoveryTag::from_bytes(delivery_tags::first_tag_from_raw(
        &genesis,
        &[0x21u8; 43],
        make_valid_ek(9).as_bytes(),
    ));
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
    .expect("1,690 B discovery payload must trial-decrypt");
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
    tampered_tag[1_658] ^= 0x01;
    assert!(try_trial_decrypt_opaque_payload(
        &ctx,
        &tampered_tag,
        &discovery_enc_ct,
        recipient_decaps
    )
    .is_none());

    let mut tampered_tag_tail = discovery_payload;
    tampered_tag_tail[1_689] ^= 0x01;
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

    for unsupported_len in [0usize, 1_568, 1_600, 1_658, 1_689, 1_691, 1_952, 2_048] {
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
    let valid_addr = ShortReceiver::new([0x01; 11], [0x02; 32], ek.digest(&[0x33; 32]), 7)
        .to_textual(SHORT_RECEIVER_HRP_MAINNET)
        .unwrap();
    let req = PqPaymentRequest::new(valid_addr.clone(), ek.clone())
        .unwrap()
        .with_amount("1.25")
        .unwrap()
        .with_memo_text("ironwood pq")
        .unwrap();

    assert!(req.requires_animated_ur().unwrap());
    let uri = req.encode_uri().unwrap();
    let decoded = PqPaymentRequest::decode_uri(&uri).unwrap();
    assert_eq!(decoded, req);

    // Reject unknown req-* parameter, duplicate param, fragment, bad amount, non-Bech32m addr,
    // unknown HRP, and indexed/address query parameters (PIR-M7).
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
    let with_indexed = format!("{uri}&amount.1=0.5");
    assert_eq!(
        PqPaymentRequest::decode_uri(&with_indexed),
        Err(UriError::MalformedQueryParam)
    );
    let with_addr_param = format!("{uri}&address={valid_addr}");
    assert_eq!(
        PqPaymentRequest::decode_uri(&with_addr_param),
        Err(UriError::MalformedQueryParam)
    );
    assert!(PqPaymentRequest::new("u1validtestaddress0001", ek.clone()).is_err());
    let bad_hrp_addr =
        bech32::encode::<bech32::Bech32m>(bech32::Hrp::parse("bc").unwrap(), &[0x01; 20]).unwrap();
    assert!(PqPaymentRequest::new(bad_hrp_addr, ek.clone()).is_err());
    assert!(PqPaymentRequest::new(valid_addr, ek.clone())
        .unwrap()
        .with_amount("21000000.00000001")
        .is_err());

    // Base64url round-trip & padding rejection.
    let b64 = encode_ek_base64url(&ek);
    assert_eq!(b64.len(), REQ_PQEK_BASE64URL_CHARS as usize);
    assert_eq!(REQ_PQEK_BASE64URL_CHARS, 2_091);
    assert_eq!(decode_ek_base64url(&b64).unwrap(), ek);
    assert!(decode_ek_base64url(&format!("{b64}=")).is_err());

    // Revision 2 shielded-only Unified Address HRPs (`zu`, `zutest`, `zuregtest`) are accepted.
    for hrp in ["zu", "zutest", "zuregtest"] {
        let rev2_addr =
            bech32::encode::<bech32::Bech32m>(bech32::Hrp::parse(hrp).unwrap(), &[0x42; 43])
                .unwrap();
        let rev2_uri = PqPaymentRequest::new(rev2_addr.clone(), ek.clone())
            .unwrap()
            .encode_uri()
            .unwrap();
        assert_eq!(
            PqPaymentRequest::decode_uri(&rev2_uri).unwrap().address,
            rev2_addr
        );
    }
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
    // PIR-H11: tick-aligned freshness allows 1 full tick behind expected_tick.
    // tip=109 -> expected_tick=104 (lag 0, OK); tip=111 -> expected_tick=108 (lag 4, OK).
    assert!(map.validate_freshness(109, &genesis, &anchor_hash).is_ok());
    assert!(map.validate_freshness(111, &genesis, &anchor_hash).is_ok());
    // tip=114 -> expected_tick=112 (lag 8 > 4, 2 ticks stale) -> MUST fail.
    assert!(matches!(
        map.validate_freshness(114, &genesis, &anchor_hash),
        Err(ProtocolError::MapFreshnessError { .. })
    ));
    // Non-canonical JSON with trailing space rejected.
    let mut non_canon = json.clone();
    non_canon.push(b' ');
    assert!(RegistryMapDocument::from_canonical_json(&non_canon, None).is_err());

    // Discovery map freshness & contiguity.
    let seg0 =
        DiscoverySegmentDescriptor::new(&genesis, 0, 0, 0, 0, 2, [0x44; 32], [0x55; 32]).unwrap();
    let ep0 = DiscoveryEpochDescriptor::new(
        &genesis,
        0,
        100,
        104,
        104,
        2,
        2,
        0,
        sha256_bytes(&[]),
        1,
        0,
        vec![seg0.clone()],
    )
    .unwrap();
    // PIR-H3: advertising n_buckets=64 for entries_count=2 MUST be rejected.
    assert!(DiscoveryEpochDescriptor::new(
        &genesis,
        0,
        100,
        104,
        104,
        2,
        2,
        0,
        sha256_bytes(&[]),
        64,
        0,
        vec![seg0.clone()],
    )
    .is_err());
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

    // Option A: 8 duplicate-tag entries keep K=4 in segment 0 and 4 in the public spill file.
    let target_tag = DiscoveryTag::from_bytes([0x42u8; 32]);
    let dup_entries: Vec<DiscoveryEntry> = (0..8u32)
        .map(|i| make_discovery_entry(0x42, 101 + (i / 3), i, 0))
        .collect();
    let built = build_discovery_scope_tables(&genesis, 0, &dup_entries).unwrap();
    assert_eq!(built.segments.len(), 1);
    assert_eq!(built.pir_entries_count, 4);
    assert_eq!(built.spill_entries.len(), 4);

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
        built.pir_entries_count,
        built.spill_entries.len() as u32,
        built.spill_sha256,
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
        epochs: vec![ep_desc.clone()],
    })
    .unwrap();

    let dverifier = DiscoveryScanVerifier::new(genesis, disc_backend.clone());
    let target_lookup = target_tag.lookup();
    let pending_reqs = dverifier
        .prepare_bucket_lookups(&dmap, 0, target_lookup)
        .unwrap();
    assert_eq!(pending_reqs.len(), 1);
    // Miss and dummy lookups generate identical query counts and sizes.
    let miss_reqs = dverifier
        .prepare_bucket_lookups(&dmap, 0, [0xfe; 16])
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
    let mut found = dverifier
        .complete_bucket_lookups(&pending_reqs, &reply_refs, target_lookup, |_| {
            *target_tag.as_bytes()
        })
        .unwrap();
    assert_eq!(found.len(), 4);
    let spilled = dverifier
        .verify_and_scan_spill_file(&ep_desc, &built.spill_bytes, target_lookup, |_| {
            *target_tag.as_bytes()
        })
        .unwrap();
    assert_eq!(spilled.len(), 4);
    found.extend(spilled);
    assert_eq!(found.len(), 8);
    let mut expected_sorted = dup_entries.clone();
    expected_sorted.sort_by_key(|e| e.sort_key());
    let mut found_sorted = found.clone();
    found_sorted.sort_by_key(|e| e.sort_key());
    assert_eq!(found_sorted, expected_sorted);
}

#[test]
fn priority2_spill_stress_chunks_rank_change_tag_profile_and_redaction() {
    let genesis = [0x42u8; 32];
    let anchor_hash = [0x24u8; 32];

    // PIR-C1: 33 identical tags and 2,377 identical tags MUST succeed losslessly.
    let dup33: Vec<DiscoveryEntry> = (0..33u32)
        .map(|i| make_discovery_entry(0x55, 200, i, 0))
        .collect();
    let built33 = build_discovery_scope_tables(&genesis, 0, &dup33).unwrap();
    assert_eq!(built33.pir_entries_count, 4);
    assert_eq!(built33.spill_entries.len(), 29);
    assert!(built33.spill_bytes.len() <= DISCOVERY_SPILL_BYTES_MAX as usize);
    assert_eq!(
        decode_spill_file(&built33.spill_bytes, 29, &built33.spill_sha256, 200, 200)
            .unwrap()
            .len(),
        29
    );

    let dup_max: Vec<DiscoveryEntry> = (0..DISCOVERY_SPAN_ENTRIES_HARD_MAX)
        .map(|i| make_discovery_entry(0x66, 201, i / 4, i % 4))
        .collect();
    let built_max = build_discovery_scope_tables(&genesis, 1, &dup_max).unwrap();
    assert_eq!(built_max.pir_entries_count, 4);
    assert_eq!(
        built_max.spill_entries.len() as u32,
        DISCOVERY_SPAN_ENTRIES_HARD_MAX - 4
    );
    assert!(built_max.spill_bytes.len() <= DISCOVERY_SPILL_BYTES_MAX as usize);

    // 340 distinct tags sharing heavy collisions also succeed losslessly.
    let distinct340: Vec<DiscoveryEntry> = (0..340u32)
        .map(|i| {
            let mut tag = [0u8; 32];
            tag[0..4].copy_from_slice(&i.to_le_bytes());
            tag[31] = 0xaa;
            let mut e = make_discovery_entry(0x11, 202, i, 0);
            e.tag = DiscoveryTag::from_bytes(tag);
            e
        })
        .collect();
    let built340 = build_discovery_scope_tables(&genesis, 2, &distinct340).unwrap();
    assert_eq!(built340.total_indexed_entries(), 340);

    // Item 2 (PIR-C2 / PIR-C3): Head + Chunks with 300 tables and 300 spans.
    let mut reg_tables = Vec::new();
    for i in 0..300u32 {
        let count = if i == 299 {
            7
        } else {
            DATA_TABLE_ENTRIES_COUNT_MAX
        };
        let state = if i == 299 {
            TableState::Open
        } else {
            TableState::Final
        };
        reg_tables.push(
            TableDescriptor::new(&genesis, i, count, state, [i as u8; 32], [0xaa; 32]).unwrap(),
        );
    }
    let total_reg = 299u64 * u64::from(DATA_TABLE_ENTRIES_COUNT_MAX) + 7;
    let (rmap, rchunks) = build_registry_map_and_chunks(
        RegistryMapDocumentParams {
            network: "regtest".to_owned(),
            genesis_hash: genesis,
            activation_height: 100,
            anchor_height: 104,
            anchor_hash,
            total_entries_count: total_reg,
            running_hash: [0x77; 32],
            tables: reg_tables,
        },
        crate::protocol::PROFILE_ID,
    )
    .unwrap();
    assert_eq!(rmap.chunks_count, 2);
    assert_eq!(rmap.tail_chunk_id, Some(1));
    assert_eq!(rmap.tables.len(), 300 - MAP_CHUNK_DESCRIPTORS_MAX as usize);
    let rchunk0 = verify_registry_chunk_response(&rmap, 0, &rchunks[0].1).unwrap();
    assert_eq!(rchunk0.tables.len(), MAP_CHUNK_DESCRIPTORS_MAX as usize);

    let mut disc_epochs = Vec::new();
    for i in 0..300u32 {
        let h = 100 + i;
        disc_epochs.push(
            DiscoveryEpochDescriptor::new(
                &genesis,
                i,
                h,
                h,
                100 + 299,
                0,
                0,
                0,
                sha256_bytes(&[]),
                1,
                0,
                vec![],
            )
            .unwrap_or_else(|_| {
                let seg = DiscoverySegmentDescriptor::new(
                    &genesis,
                    i,
                    0,
                    0,
                    0,
                    DISCOVERY_SPAN_ENTRIES_TARGET,
                    [0x10; 32],
                    [0x20; 32],
                )
                .unwrap();
                DiscoveryEpochDescriptor::new(
                    &genesis,
                    i,
                    h,
                    h,
                    100 + 299,
                    DISCOVERY_SPAN_ENTRIES_TARGET,
                    DISCOVERY_SPAN_ENTRIES_TARGET,
                    0,
                    sha256_bytes(&[]),
                    1,
                    0,
                    vec![seg],
                )
                .unwrap()
            }),
        );
    }
    let total_disc = 299u64 * u64::from(DISCOVERY_SPAN_ENTRIES_TARGET);
    let (dmap, dchunks) = build_discovery_map_and_chunks(
        DiscoveryMapDocumentParams {
            genesis_hash: genesis,
            activation_height: 100,
            anchor_height: 399,
            anchor_hash,
            total_entries_count: total_disc,
            running_hash: [0x88; 32],
            epochs: disc_epochs,
        },
        crate::protocol::PROFILE_ID,
    )
    .unwrap();
    assert_eq!(dmap.chunks_count, 2);
    assert_eq!(dmap.tail_chunk_id, Some(1));
    assert_eq!(dmap.epochs.len(), 300 - MAP_CHUNK_DESCRIPTORS_MAX as usize);
    let dchunk0 = verify_discovery_chunk_response(&dmap, 0, &dchunks[0].1).unwrap();
    assert_eq!(dchunk0.epochs.len(), MAP_CHUNK_DESCRIPTORS_MAX as usize);

    // PIR-M5: Mock profile MUST fail production validate_invariants().
    let mock_reg = RegistryMapDocument::new_with_profile(
        RegistryMapDocumentParams {
            network: "regtest".to_owned(),
            genesis_hash: genesis,
            activation_height: 100,
            anchor_height: 104,
            anchor_hash,
            total_entries_count: 1,
            running_hash: [0x01; 32],
            tables: vec![TableDescriptor::new(
                &genesis,
                0,
                1,
                TableState::Open,
                [0x11; 32],
                [0x22; 32],
            )
            .unwrap()],
        },
        MOCK_PROFILE_ID,
    )
    .unwrap();
    assert!(mock_reg.validate_invariants().is_err());
    assert!(mock_reg
        .validate_invariants_for_profile(MOCK_PROFILE_ID)
        .is_ok());

    let ck = [0x91u8; 32];
    let cmx = [0x04; 32];
    let cl0 = delivery_tags::Sequence::Change.lookup(&genesis, &ck, 0);
    let ct0 = DiscoveryTag::from_bytes(delivery_tags::Sequence::Change.tag(&genesis, &ck, 0, &cmx));
    let ct1 = DiscoveryTag::from_bytes(delivery_tags::Sequence::Change.tag(&genesis, &ck, 1, &cmx));
    let ct0_other_cmx = DiscoveryTag::from_bytes(delivery_tags::Sequence::Change.tag(
        &genesis,
        &ck,
        0,
        &[0x05; 32],
    ));
    assert_eq!(ct0.lookup(), cl0);
    assert_eq!(ct0.lookup(), ct0_other_cmx.lookup());
    assert_ne!(ct0, ct0_other_cmx);
    assert_ne!(ct0.lookup(), ct1.lookup());

    // PIR-H9 (Option 7A): Sorted 36-byte rank index lookup.
    let d_a = KeyDigest::from_bytes([0x01; 32]);
    let d_b = KeyDigest::from_bytes([0x02; 32]);
    let d_c = KeyDigest::from_bytes([0x03; 32]);
    let rank_idx = encode_rank_index(&[(d_c, 9), (d_a, 2), (d_b, 5)]);
    assert_eq!(lookup_rank_in_index(&rank_idx, d_a.as_bytes()), Some(2));
    assert_eq!(lookup_rank_in_index(&rank_idx, d_b.as_bytes()), Some(5));
    assert_eq!(lookup_rank_in_index(&rank_idx, d_c.as_bytes()), Some(9));
    assert_eq!(lookup_rank_in_index(&rank_idx, &[0xff; 32]), None);

    // PIR-M2: Reserved "ZKR1" ciphertext prefix helper.
    let mut ct_ok = [0x11u8; KEM_CIPHERTEXT_BYTES as usize];
    assert!(kem_ciphertext_avoids_reserved_prefix(&ct_ok));
    ct_ok[..4].copy_from_slice(&REGISTRATION_MAGIC);
    assert!(!kem_ciphertext_avoids_reserved_prefix(&ct_ok));

    // PIR-L1: Debug output redacts sensitive fields.
    let secret = MockClientSecret {
        row_index: 7,
        mask_seed: [0xde; 16],
    };
    let secret_dbg = format!("{secret:?}");
    assert!(secret_dbg.contains("[REDACTED]"));
    assert!(!secret_dbg.contains("222"));
    let dec = crate::crypto::DirectTrialDecryption {
        kem_shared_secret: [0xab; 32],
        note_key: [0xcd; 32],
        note_plaintext: vec![0xef; 10],
    };
    let dec_dbg = format!("{dec:?}");
    assert!(dec_dbg.contains("[REDACTED]"));
    assert!(!dec_dbg.contains("171"));

    // PIR-H2 & PIR-M8 frozen vectors (deterministic across implementations).
    let vec_genesis = [0x10u8; 32];
    let vec_ek = make_valid_ek(1);
    let vec_digest = vec_ek.digest(&vec_genesis);
    let vec_rows_sha = [0x20u8; 32];
    let vec_pub_sha = [0x30u8; 32];
    let vec_reg_sid = SessionId::compute(&vec_genesis, 0, &vec_rows_sha, &vec_pub_sha);
    let vec_tdesc = TableDescriptor::new(
        &vec_genesis,
        0,
        1,
        TableState::Open,
        vec_rows_sha,
        vec_pub_sha,
    )
    .unwrap();
    let vec_rmap = RegistryMapDocument::new(RegistryMapDocumentParams {
        network: "mainnet".to_owned(),
        genesis_hash: vec_genesis,
        activation_height: 100,
        anchor_height: 104,
        anchor_hash: [0x40u8; 32],
        total_entries_count: 1,
        running_hash: running_hash_update(&running_hash_initial(), &vec_digest),
        tables: vec![vec_tdesc],
    })
    .unwrap();
    let (_, vec_rmap_sha) = vec_rmap.to_canonical_json_with_sha256().unwrap();
    let vec_disc_entries: Vec<DiscoveryEntry> = (0..10u32)
        .map(|i| make_discovery_entry(0x55, 100, i, 0))
        .collect();
    let vec_disc = build_discovery_scope_tables(&vec_genesis, 0, &vec_disc_entries).unwrap();
    let vec_disc_sid = crate::table::discovery_segment_session_id(
        &vec_genesis,
        0,
        vec_disc.segments[0].bucket,
        vec_disc.segments[0].segment,
        vec_disc.segments[0].seed,
        &vec_disc.segments[0].rows_sha256,
        &vec_pub_sha,
    );
    println!("FROZEN_REGISTRY_DIGEST={vec_digest}");
    println!("FROZEN_REGISTRY_SESSION_ID={vec_reg_sid}");
    println!(
        "FROZEN_REGISTRY_MAP_SHA256={}",
        hex32::encode_hex32(&vec_rmap_sha)
    );
    println!(
        "FROZEN_DISCOVERY_META=n_buckets:{} scope_seed:{} seg0_seed:{} pir:{} spill:{}",
        vec_disc.n_buckets,
        vec_disc.scope_seed,
        vec_disc.segments[0].seed,
        vec_disc.pir_entries_count,
        vec_disc.spill_entries.len()
    );
    println!(
        "FROZEN_DISCOVERY_SEG0_ROWS_SHA256={}",
        hex32::encode_hex32(&vec_disc.segments[0].rows_sha256)
    );
    println!(
        "FROZEN_DISCOVERY_SPILL_SHA256={}",
        hex32::encode_hex32(&vec_disc.spill_sha256)
    );
    println!("FROZEN_DISCOVERY_SEG0_SESSION_ID={vec_disc_sid}");
}

#[cfg(feature = "store")]
#[test]
fn store_reload_preserves_prior_state_on_corrupt_manifest() {
    use crate::pir::{IronwoodPirEngine, PirDomain};
    use crate::store::{IronwoodPublicationStore, RegistryPublishInput, RegistryTableInput};

    let tmp_dir = std::env::temp_dir().join(format!(
        "ironwood-shared-reload-test-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&tmp_dir);
    std::fs::create_dir_all(&tmp_dir).unwrap();
    let genesis = [0x33u8; 32];
    let engine = IronwoodPirEngine::mock(PirDomain::Registry, genesis);
    let mut store = IronwoodPublicationStore::open(&tmp_dir).unwrap();

    let mut rows = vec![0u8; TABLE_BYTES as usize];
    let ek = make_valid_ek(5);
    let digest = ek.digest(&genesis);
    let entry = DataEntry::new(&genesis, ek, 0);
    let slot: &mut [u8; DATA_ENTRY_BYTES as usize] =
        (&mut rows[..DATA_ENTRY_BYTES as usize]).try_into().unwrap();
    entry.encode_into(slot);
    let rows_sha = sha256_bytes(&rows);

    let published = store
        .commit_registry_publication(
            &engine,
            RegistryPublishInput {
                network: "regtest",
                genesis_hash: genesis,
                activation_height: 100,
                anchor_height: 104,
                anchor_hash: [0x99; 32],
                total_entries_count: 1,
                running_hash: running_hash_update(&running_hash_initial(), &digest),
                tables: vec![RegistryTableInput {
                    table_index: 0,
                    entries_count: 1,
                    state: TableState::Open,
                    rows_bytes: &rows,
                    rows_sha256: rows_sha,
                }],
            },
        )
        .unwrap();

    // Corrupt state.json on disk and assert reload() fails WITHOUT wiping the live view (PIR-M4).
    std::fs::write(tmp_dir.join("state.json"), b"{not valid json").unwrap();
    assert!(store.reload().is_err());
    assert_eq!(
        store.active_registry().unwrap().map_sha256,
        published.map_sha256
    );
    // Removing state.json on a live store must also fail closed without wiping publications.
    std::fs::remove_file(tmp_dir.join("state.json")).unwrap();
    assert!(store.reload().is_err());
    assert_eq!(
        store.active_registry().unwrap().map_sha256,
        published.map_sha256
    );
    let _ = std::fs::remove_dir_all(&tmp_dir);
}

#[test]
fn discovery_row_and_spill_reject_duplicate_sort_keys() {
    use crate::table::{decode_discovery_row, DiscoveryEntry, DiscoveryTag};

    let entry = DiscoveryEntry {
        kem_ciphertext: [0x11u8; crate::protocol::KEM_CIPHERTEXT_BYTES as usize],
        tag: DiscoveryTag::from_bytes([0x22u8; 32]),
        height: 100,
        tx_index: 1,
        action_index: 0,
        action_pos: 7,
        nullifier: [0x33u8; 32],
        cmx: [0x44u8; 32],
        ephemeral_key: [0x55u8; 32],
        enc_ciphertext_prefix: [0x66u8; 52],
    };
    let mut encoded = [0u8; crate::protocol::DISCOVERY_ENTRY_BYTES as usize];
    entry.encode_into(&mut encoded);
    let mut spill = Vec::with_capacity(encoded.len() * 2);
    spill.extend_from_slice(&encoded);
    spill.extend_from_slice(&encoded);
    let spill_sha = crate::protocol::sha256_bytes(&spill);
    assert!(decode_spill_file(&spill, 2, &spill_sha, 100, 100).is_err());

    let mut row = [0u8; ROW_BYTES as usize];
    row[..encoded.len()].copy_from_slice(&encoded);
    row[encoded.len()..encoded.len() * 2].copy_from_slice(&encoded);
    assert!(decode_discovery_row(&row).is_err());
    assert!(encode_discovery_row(&mut row, &[entry.clone(), entry]).is_err());

    // Oversized map documents (> 4 MiB) are rejected before JSON parsing.
    let oversized = vec![b' '; crate::MAP_DOCUMENT_BYTES_MAX as usize + 1];
    assert!(RegistryMapDocument::from_canonical_json(&oversized, None).is_err());
    assert!(DiscoveryMapDocument::from_canonical_json(&oversized, None).is_err());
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
        built.pir_entries_count,
        built.spill_entries.len() as u32,
        built.spill_sha256,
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
    let dpending = dverifier
        .prepare_bucket_lookups(&dmap, 0, tag.lookup())
        .unwrap();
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
            tag.lookup(),
            |_| *tag.as_bytes(),
        )
        .unwrap();
    assert_eq!(found, vec![disc_entry]);
}

/// Verifies `common` `hybrid-delivery-vectors.json` parity plus end-to-end
/// 16 B lookup PIR placement/spill and local 32 B `cmx`-bound tag verification.
#[test]
fn common_frozen_tag_vectors_and_16b_lookup_pir_roundtrip() {
    use delivery_tags::Sequence;
    let d32 = |s: &str| -> [u8; 32] { hex::decode(s).unwrap().try_into().unwrap() };

    let genesis = d32("382c4a332661c7ed0671f32a34d724619f086c61873bce7c99859dd9920aa605");
    let secret = d32("0303030303030303030303030303030303030303030303030303030303030303");
    let cmx = d32("0404040404040404040404040404040404040404040404040404040404040404");

    // Frozen channel_secret, change[0..2], channel[0..2] plus key_digest / first_tag_from_raw parity.
    let ek = make_valid_ek(42);
    let kd = ek.digest(&genesis);
    assert_eq!(
        kd.as_bytes(),
        &delivery_tags::key_digest(&genesis, ek.as_bytes())
    );
    assert_ne!(
        delivery_tags::first_tag_from_raw(&genesis, &[0x33; 43], ek.as_bytes()),
        delivery_tags::first_tag_from_raw(&[0xff; 32], &[0x33; 43], ek.as_bytes())
    );
    assert_eq!(
        delivery_tags::channel_secret(&d32(
            "30f07f0088013c5f0e2ea3b38d1e8534ea94d42930f2d6a3498c9872519faa4f"
        )),
        d32("d8d7d7a6724bf468a88213fd790e2268277b5616800298e29e48d7ec49e36db2")
    );
    let change_0 = DiscoveryTag::from_bytes(Sequence::Change.tag(&genesis, &secret, 0, &cmx));
    let chan_1 = DiscoveryTag::from_bytes(Sequence::Channel.tag(&genesis, &secret, 1, &cmx));
    for (actual, expected) in [
        (
            *change_0.as_bytes(),
            "b36dabb1ac03f7925b903c823ec52c056009064bb7f81745aea1876b06709e05",
        ),
        (
            Sequence::Change.tag(&genesis, &secret, 1u64 << 40, &cmx),
            "4b3d6da04a1ad29d9294429e788c2a2221b8d195803f5217cebae31fe0965693",
        ),
        (
            *chan_1.as_bytes(),
            "9f8eafca1b790eb6e8156ad9a95584ed1a82d71ff6380603a9064db989acb3d6",
        ),
        (
            Sequence::Channel.tag(&genesis, &secret, 1u64 << 40, &cmx),
            "6f4b91a4a1614646c05d92bdab3ac3f9760853296f1cf7126ea7ef7ab566f710",
        ),
    ] {
        assert_eq!(hex::encode(actual), expected);
    }

    // 16 B lookup PIR + K=4 per-lookup spill cap + local 32 B cmx verification rejecting spoofs.
    let mut genuine_change = make_discovery_entry(0x10, 500, 0, 0);
    (genuine_change.cmx, genuine_change.tag) = (cmx, change_0);
    let mut spoof_change = make_discovery_entry(0x11, 500, 1, 0);
    (spoof_change.cmx, spoof_change.tag) = ([0x99; 32], change_0);
    let mut entries = vec![genuine_change.clone(), spoof_change];
    for i in 0..4u32 {
        let mut spoof = make_discovery_entry(0x20 + i as u8, 501, i, 0);
        let mut t = *chan_1.as_bytes();
        t[31] ^= (i + 1) as u8;
        (spoof.cmx, spoof.tag) = ([0xa0 + i as u8; 32], DiscoveryTag::from_bytes(t));
        entries.push(spoof);
    }
    let mut genuine_chan = make_discovery_entry(0x30, 501, 4, 0);
    (genuine_chan.cmx, genuine_chan.tag) = (cmx, chan_1);
    entries.push(genuine_chan.clone());

    let built = build_discovery_scope_tables(&genesis, 0, &entries).unwrap();
    assert_eq!((built.pir_entries_count, built.spill_entries.len()), (6, 1));

    let backend = MockPirBackend::discovery(genesis);
    let mut preps = Vec::new();
    let mut descs = Vec::new();
    for s in &built.segments {
        let p = backend
            .prepare_discovery_table(&s.rows, &s.row_counts)
            .unwrap();
        descs.push(
            DiscoverySegmentDescriptor::new(
                &genesis,
                0,
                s.bucket,
                s.segment,
                s.seed,
                s.entries_count,
                p.rows_sha256,
                p.public_sha256,
            )
            .unwrap(),
        );
        preps.push(p);
    }
    let ep = DiscoveryEpochDescriptor::new(
        &genesis,
        0,
        500,
        501,
        501,
        entries.len() as u32,
        built.pir_entries_count,
        1,
        built.spill_sha256,
        built.n_buckets,
        built.scope_seed,
        descs,
    )
    .unwrap();
    let dmap = DiscoveryMapDocument::new(DiscoveryMapDocumentParams {
        genesis_hash: genesis,
        activation_height: 500,
        anchor_height: 501,
        anchor_hash: [0x77; 32],
        total_entries_count: entries.len() as u64,
        running_hash: [0x88; 32],
        epochs: vec![ep.clone()],
    })
    .unwrap();

    let verifier = DiscoveryScanVerifier::new(genesis, backend.clone());
    let pool = QueryScratchPool::new(1).unwrap();
    let mut scratch = pool.try_acquire().unwrap();
    let change_lookup = Sequence::Change.lookup(&genesis, &secret, 0);
    let pending = verifier
        .prepare_bucket_lookups(&dmap, 0, change_lookup)
        .unwrap();
    let replies: Vec<Vec<u8>> = pending
        .iter()
        .zip(&preps)
        .map(|(req, p)| {
            let (hdr, raw_q) =
                parse_discovery_query_frame(&req.request_frame, req.session_id()).unwrap();
            let raw_rep = backend
                .evaluate_query(&p.data, raw_q, scratch.as_mut_slice())
                .unwrap();
            encode_discovery_reply_frame(&hdr, &raw_rep).unwrap()
        })
        .collect();
    let pairs: Vec<(&[u8], &[u8])> = preps
        .iter()
        .zip(&replies)
        .map(|(p, r)| (p.public_setup.as_slice(), r.as_slice()))
        .collect();
    // Client API enforces full 32 B cmx-bound tag verification and drops spoofed candidates.
    let verified = verifier
        .complete_bucket_lookups(&pending, &pairs, change_lookup, |cmx| {
            Sequence::Change.tag(&genesis, &secret, 0, cmx)
        })
        .unwrap();
    assert_eq!(verified, vec![genuine_change]);

    let spill_verified = verifier
        .verify_and_scan_spill_file(
            &ep,
            &built.spill_bytes,
            Sequence::Channel.lookup(&genesis, &secret, 1),
            |cmx| Sequence::Channel.tag(&genesis, &secret, 1, cmx),
        )
        .unwrap();
    assert_eq!(spill_verified, vec![genuine_chan]);
}

/// Wallets test against this exact map. If it changes, they can't read the tables, so raise the
/// protocol version and give them the new one.
#[cfg(feature = "native-reinspiring")]
#[test]
fn discovery_tables_are_the_ones_that_wallets_test_against() {
    let genesis = [5; 32];
    let backend = crate::pir::NativeP8Backend::discovery(genesis);
    let outputs: Vec<DiscoveryEntry> = (0..2_103u32)
        .map(|n| {
            let bytes = |n: u32| -> Vec<u8> {
                (0..59u32)
                    .flat_map(|part| sha256_bytes(&[n.to_le_bytes(), part.to_le_bytes()].concat()))
                    .take(DISCOVERY_ENTRY_BYTES as usize)
                    .collect()
            };
            let mut entry = DiscoveryEntry::decode(&bytes(n).try_into().unwrap());
            if n < 6 {
                // Two more than a table takes for one lookup.
                let mut tag = *entry.tag.as_bytes();
                tag[..16].copy_from_slice(&bytes(0)[KEM_CIPHERTEXT_BYTES as usize..][..16]);
                entry.tag = DiscoveryTag::from_bytes(tag);
            }
            (entry.height, entry.tx_index) = (100 + n / 21, 1 + n % 21);
            (entry.action_index, entry.action_pos) = (0, n.into());
            entry
        })
        .collect();
    // The first span is full and needs two buckets.
    let epochs = [
        (0, 100, 199, &outputs[..2_100]),
        (1, 200, 201, &outputs[2_100..]),
    ]
    .map(|(id, start, end, entries)| {
        let built = build_discovery_scope_tables(&genesis, id, entries).unwrap();
        let tables = built.segments.iter().map(|table| {
            let prepared = backend
                .prepare_discovery_table(&table.rows, &table.row_counts)
                .unwrap();
            DiscoverySegmentDescriptor::new(
                &genesis,
                id,
                table.bucket,
                table.segment,
                table.seed,
                table.entries_count,
                table.rows_sha256,
                prepared.public_sha256,
            )
            .unwrap()
        });
        DiscoveryEpochDescriptor::new(
            &genesis,
            id,
            start,
            end,
            201,
            entries.len() as u32,
            built.pir_entries_count,
            built.spill_entries.len() as u32,
            built.spill_sha256,
            built.n_buckets,
            built.scope_seed,
            tables.collect(),
        )
        .unwrap()
    });
    let map = DiscoveryMapDocument::new(DiscoveryMapDocumentParams {
        genesis_hash: genesis,
        activation_height: 100,
        anchor_height: 201,
        anchor_hash: [6; 32],
        total_entries_count: outputs.len() as u64,
        running_hash: [7; 32],
        epochs: epochs.into(),
    })
    .unwrap();
    let (json, digest) = map.to_canonical_json_with_sha256().unwrap();
    assert_eq!(
        hex::encode(digest),
        "ff80ce817bacbbaf2623b469fff464af2381b0ddbefb42e2ae4824ba9d6899cc",
        "{}",
        String::from_utf8(json).unwrap()
    );
}
