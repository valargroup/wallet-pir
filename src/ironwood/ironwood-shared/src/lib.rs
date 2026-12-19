//! Shared protocol, table geometry, cryptographic KDF, direct ML-KEM trial decryption,
//! wire map/framing, native P8 PIR adapter, and fail-closed client verification library for
//! Ironwood ML-KEM PKI Registry (`/registry/v1`) and Payment Discovery PIR (`/discovery/v1`).
//!
//! This crate is a pure library with zero node, RPC, or HTTP server dependencies.

#![deny(missing_docs)]

pub mod client;
pub mod crypto;
pub mod error;
pub mod pir;
pub mod protocol;
pub mod table;
pub mod uri;
pub mod wire;

#[cfg(test)]
mod tests;

pub use client::{
    recover_outgoing_note_key, verify_discovery_map_response, verify_discovery_overflow_payload,
    verify_public_setup, verify_registry_map_response, DiscoveryScanVerifier, PendingDiscoveryScan,
    PendingPkiLookup, PkiLookupVerifier,
};
pub use crypto::{
    channel_tag, derive_account_kem_root, derive_bound_hybrid_note_key,
    derive_diversified_kem_seed, derive_hybrid_note_key, derive_outgoing_cipher_key,
    derive_outgoing_cipher_key_from_entry_hash, derive_trial_hybrid_note_key,
    extract_trial_kem_ciphertext, first_contact_tag, open_outgoing_note_key,
    seal_hybrid_note_ciphertext, seal_outgoing_note_key, try_trial_decrypt_opaque_payload,
    DirectTrialDecryption, HybridNoteActionContext, KemDerivationScope,
    HYBRID_BOUND_NOTE_KEY_DOMAIN, HYBRID_NOTE_KEY_DOMAIN, ML_KEM_SEED_BYTES,
    OUTGOING_CIPHER_KEY_PERSONALIZATION, OUT_CIPHERTEXT_BYTES, OUT_PLAINTEXT_BYTES,
};
pub use error::{ClientError, PirError, ProtocolError, UriError};
pub use pir::{
    IronwoodClientSecret, IronwoodPirEngine, IronwoodTableData, MockClientSecret, MockPirBackend,
    MockTableData, PirBackend, PirDomain, PreparedPirTable, QueryScratchGuard, QueryScratchPool,
};
#[cfg(feature = "native-reinspiring")]
pub use pir::{NativeP8Backend, NativeP8TableData};
pub use protocol::{
    encode_opaque_payload_compact_size, encode_registration_action,
    encode_registration_action_into, hex32, ironwood_opaque_payload_digest,
    ironwood_opaque_payload_digest_from_entries, is_valid_fips203_ek_bytes,
    opaque_payload_entry_hash, parse_registration_action, running_hash_initial,
    running_hash_update, sha256_bytes, sorted_distinct_registration_order,
    validate_fips203_ek_bytes, verify_opaque_payload_entry_against_digest,
    zip317_opaque_payload_logical_actions, zip317_opaque_payload_total_logical_actions,
    zip317_registration_bundle_fee_zat, EncapsulationKey, EncapsulationKeyRef, KeyDigest,
    RegistrationActionOutcome, RegistrationMalformedReason, SessionId, ShortReceiver,
    ACTION_OPAQUE_BYTES_MAX, BASE_ML_KEM_ACTION_BYTES, BLOCK_OPAQUE_BYTES_MAX,
    BLOCK_STATE_RING_SLOTS_COUNT, BUNDLE_REGISTRATION_ACTIONS_MAX, CHANNEL_TAG_DOMAIN,
    CONFIRMATION_DEPTH_BLOCKS, DATA_ENTRY_BYTES, DATA_ROW_ENTRIES_BYTES,
    DATA_ROW_ENTRIES_COUNT_MAX, DATA_ROW_PADDING_BYTES, DATA_TABLE_ENTRIES_COUNT_MAX, DIGEST_BYTES,
    DISCOVERY_ACTION_BYTES, DISCOVERY_COORD_BYTES, DISCOVERY_ENTRY_BYTES, DISCOVERY_HINT_BYTES,
    DISCOVERY_OVERFLOW_BYTES_MAX, DISCOVERY_PROTOCOL_ID, DISCOVERY_ROW_DOMAIN,
    DISCOVERY_ROW_ENTRIES_BYTES, DISCOVERY_ROW_ENTRIES_COUNT_MAX, DISCOVERY_ROW_PADDING_BYTES,
    DISCOVERY_SESSION_ID_DOMAIN, DISCOVERY_SPAN_BLOCKS_MAX, DISCOVERY_SPAN_ENTRIES_HARD_MAX,
    DISCOVERY_SPAN_ENTRIES_TARGET, DISCOVERY_TAG_BYTES, DISCOVERY_TRAILING_METADATA_BYTES,
    DIVERSIFIER_BYTES, FINALITY_DEPTH_BLOCKS, FIRST_CONTACT_TAG_DOMAIN,
    FULL_BATCH_REGISTRATION_FEE_ZAT, HTTP_CLIENT_ID_DOMAIN, HTTP_SUBMIT_BODY_BYTES_MAX,
    INCLUSIVE_CONFIRMATIONS_MIN, IRONWOOD_BUNDLE_TYPE, IRONWOOD_OPAQUE_PAYLOAD_VARIANT_REGTEST,
    KEM_CIPHERTEXT_BYTES, KEM_KEY_DERIVATION_PERSONALIZATION, KEM_ROOT_DERIVATION_PERSONALIZATION,
    KEM_SHARED_SECRET_BYTES, KEY_BYTES, KEY_DIGEST_DOMAIN, MAX_OPAQUE_PAYLOAD_LEN,
    ML_KEM_1024_KEY_BYTES, ML_KEM_768_COEFFS_COUNT, ML_KEM_768_POLYS_COUNT, ML_KEM_768_POLY_BYTES,
    ML_KEM_768_SEED_BYTES, ML_KEM_MODULUS_Q, ML_KEM_POLY_COEFFS_COUNT, MUTABLE_TABLES_DIFF_MAX,
    NU9_BRANCH_ID_REGTEST, OPAQUE_PAYLOAD_DIGEST_PERSONALIZATION,
    OPAQUE_PAYLOAD_ENTRY_HASH_PERSONALIZATION, P8_PUBLIC_SETUP_BYTES, P8_QUERY_REPLY_BYTES,
    P8_QUERY_REQUEST_BYTES, P8_RAW_QUERY_PAYLOAD_BYTES, P8_RAW_REPLY_PAYLOAD_BYTES,
    PERMANENT_QR_CONFIRMATIONS_MIN, PK_D_BYTES, POW_CHALLENGE_MAC_DOMAIN, POW_WORK_HASH_DOMAIN,
    PROFILE_ID, PROTOCOL_ID, PUBLICATIONS_RETAINED_COUNT, PUBLISH_INTERVAL_BLOCKS,
    QUERY_CONCURRENCY_MAX, RANK_INDEX_BYTES, RECEIVER_BYTES, REGISTRATION_ACTION_BYTES,
    REGISTRATION_HEADER_BYTES, REGISTRATION_MAGIC, RELAY_BATCH_ENTRIES_MAX,
    RELAY_BATCH_ENTRIES_MIN, RELAY_CLIENT_SUBMISSIONS_PER_HOUR, RELAY_HOLD_SECONDS_MAX,
    RELAY_HOURLY_FEE_ZAT_MAX, RELAY_POW_CHALLENGE_SECONDS, RELAY_POW_DIFFICULTY_BITS_MIN,
    RELAY_QUEUE_ENTRIES_MAX, REPLAY_BLOCKS_PER_TICK_MAX, ROW_BYTES, RUNNING_HASH_DOMAIN,
    SESSION_ID_DOMAIN, SHORT_ADDRESS_CONFIRMATIONS_MIN, SHORT_RECEIVER_BYTES,
    SHORT_RECEIVER_HRP_MAINNET, SHORT_RECEIVER_HRP_REGTEST, SHORT_RECEIVER_HRP_TESTNET,
    SOLO_REGISTRATION_FEE_ZAT, TABLE_BYTES, TABLE_ROWS_COUNT, ZIP218_BLOCK_ACTIONS_MAX,
    ZIP218_BLOCK_OPAQUE_PAYLOAD_BYTES_MAX, ZIP317_MARGINAL_FEE_ZAT,
    ZIP317_OPAQUE_PAYLOAD_CHUNK_BYTES,
};
pub use table::{
    decode_data_row, decode_discovery_overflow, decode_discovery_row, decode_row_entry,
    discovery_row_index, discovery_session_id, encode_data_row, encode_discovery_action,
    encode_discovery_action_into, encode_discovery_overflow, encode_discovery_row,
    encode_padded_base_kem_action, encode_padded_base_kem_action_into, is_discovery_span_sealed,
    parse_discovery_action, row_occupied_slots_count, verify_discovery_row_zero_padding,
    verify_discovery_table_zero_padding, verify_row_zero_padding, verify_table_zero_padding,
    write_data_entry_slot, DataEntry, DecodedDiscoveryRow, DecodedRow, DiscoveryActionOutcome,
    DiscoveryEntry, DiscoveryPayloadRef, DiscoveryTag, SlotAddress,
};
pub use uri::{
    decode_ek_base64url, decode_req_pqek_uri, encode_ek_base64url, encode_req_pqek_uri,
    PqPaymentRequest, REQ_PQEK_BASE64URL_CHARS, REQ_PQEK_PARAM_NAME, SINGLE_QR_URI_BYTES_MAX,
    ZIP321_ADDRESS_BYTES_MAX, ZIP321_MEMO_BYTES_MAX, ZIP321_QUERY_PARAMS_MAX, ZIP321_URI_BYTES_MAX,
};
pub use wire::{
    encode_discovery_query_frame, encode_discovery_reply_frame, encode_query_request,
    encode_query_response, is_publish_tick, latest_publish_anchor, parse_discovery_query_frame,
    parse_discovery_reply_frame, parse_query_request, parse_query_response, ApiErrorBody,
    DiscoveryEpochDescriptor, DiscoveryMapDocument, DiscoveryMapDocumentParams,
    DiscoveryQueryHeader, MapDocument, MapDocumentParams, QueryHeader, RegistryMapDocument,
    RegistryMapDocumentParams, TableDescriptor, TableState, CACHE_CONTROL_IMMUTABLE,
    CACHE_CONTROL_NO_STORE, DISCOVERY_QUERY_MAGIC, HEADER_MAP_SHA256, QUERY_HEADER_BYTES,
    QUERY_MAGIC_BYTES, QUERY_NONCE_BYTES,
};
