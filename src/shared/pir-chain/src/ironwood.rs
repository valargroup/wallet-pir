//! Fixed byte length of every NU9 Ironwood JoinSplit / Variant 2 opaque action payload (`1,952 B`).
//! and node RPC.
//!
//! Each non-coinbase transaction (`tx_index >= 1`) carrying a Variant 2 Ironwood bundle
//! exposes per-action `ironwood.actions[i].opaquePayload` hex entries aligned 1:1 with its
//! Ironwood actions (fixed `1,600` bytes per action), authenticated by the bundle's
//! `ZTxIdIrnPaylLeaf` / `ZTxIdIrnPaylList` digest commitment, together with the global
//! Ironwood commitment-tree `action_pos` and 148-byte compact action fields (`nullifier`,
//! `cmx`, `ephemeral_key`, `enc_ciphertext_prefix`) needed for Payment Discovery PIR and
//! Enhance PIR handoff.
//!
//! Decoding proceeds in three runtime-free phases:
//! 1. **Extract & verify (`decode`, `digest`):** parse verbose `getblock(hash, 2)` JSON,
//!    compute global `action_pos` from `trees.ironwood.size` across all Ironwood actions in
//!    the block (including coinbase and Variant 0), enforce coinbase exclusion, fixed
//!    `1,600`-byte payload length, ZIP 218 block bounds, and optional bundle digest checks
//!    using BLAKE2b-256 (`ZTxIdIrnPaylLeaf` / `ZTxIdIrnPaylList`, without a length prefix).
//! 2. **Validate & classify (`fips203`, `classify`):** separate fixed `1,600`-byte raw
//!    opaque payloads into FIPS 203 § 7.2 validated `ZKR1` PKI registrations
//!    (`"ZKR1"(4) || ek(1,568) || 0x00^28`, skipping malformed entries per-entry without
//!    aborting the block and excluding them from discovery) and non-`"ZKR1"` Payment Discovery
//!    payloads (`kem_ct(1,568) || tag(32)` with `action_pos` and the 148-byte compact action
//!    prefix).
//! 3. **Node RPC reads (`rpc`, gated by `feature = "rpc"`):** fetch verbose blocks via
//!    [`crate::NodeClient`] or [`pir_node_rpc::RpcClient`] and verify requested block identity.
//!
//! ## Dependency boundary
//!
//! `validate_fips203_ek` and `ironwood_opaque_payload_digest` are implemented directly inside
//! `zakura-server-chain` rather than imported from `ironwood-shared`. `zakura-server-chain`
//! sits in `src/shared/` and must not depend on any product crate (enforced by
//! `tools/ci/chain_graph.py`), keeping chain ingestion isolated and dependencies strictly
//! one-way from product publishers into `src/shared/`.

mod classify;
mod decode;
mod digest;
mod fips203;
pub mod grpc;
#[cfg(feature = "rpc")]
mod rpc;
#[cfg(test)]
mod tests;

pub use classify::{
    extract_discoveries, extract_registrations, parse_discovery_payload, parse_registration_payload,
};
pub use decode::{
    DecodedRawIronwoodTx, DecodedVariantTwoAction, decode_raw_transaction_ironwood_bundle,
    decode_variant_two_bundle, decode_verbose_block, extract_raw_opaque_payloads,
};
pub use digest::{ironwood_opaque_payload_digest, opaque_payload_entry_hash};
pub use fips203::validate_fips203_ek;
#[cfg(feature = "grpc")]
pub use grpc::GrpcIronwoodClient;
pub use grpc::{
    CompactTxMeta, DecodedCompactBlock, build_block_payloads_from_compact, decode_compact_block,
};
#[cfg(feature = "rpc")]
pub use rpc::{read_block_payloads, read_block_payloads_via_rpc};

/// ZIP 248 bundle type identifier for Ironwood.
pub const IRONWOOD_BUNDLE_TYPE: u64 = 4;

/// NU9 Opaque Action Payloads for Ironwood `bundleVariant` identifier (`(4, 2)`).
pub const OPAQUE_PAYLOAD_BUNDLE_VARIANT: u64 = 2;

/// Fixed byte length of every NU9 Ironwood JoinSplit / Variant 2 opaque action payload entry.
pub const OPAQUE_PAYLOAD_LEN: usize = zcash_transaction_wire::OPAQUE_PAYLOAD_LEN;

/// Length of the compact encrypted note prefix retained in Discovery PIR entries.
pub const COMPACT_CIPHERTEXT_PREFIX_BYTES: usize = 52;

/// Full Ironwood `encCiphertext` byte length in verbose `getblock(hash, 2)` JSON.
pub const FULL_ENC_CIPHERTEXT_BYTES: usize = 580;

/// ZIP 218 per-block Ironwood action limit (`OrchardProtocolBlockActionLimit`).
pub const MAX_BLOCK_ACTIONS: usize = 330;

/// Worst-case NU9 opaque action payload bytes in one block (`330 * 1,952 = 644,160`).
pub const MAX_BLOCK_OPAQUE_PAYLOAD_BYTES: usize = MAX_BLOCK_ACTIONS * OPAQUE_PAYLOAD_LEN;

/// Forward-compatible per-block DoS safety ceiling for decoded Variant 2 actions so a
/// future consensus increase above ZIP 218's `330`-action policy does not halt indexing.
pub const MAX_BLOCK_ACTIONS_DECODE: usize = 4_096;

/// Forward-compatible per-block DoS safety ceiling for decoded Variant 2 payload bytes.
pub const MAX_BLOCK_OPAQUE_PAYLOAD_BYTES_DECODE: usize =
    MAX_BLOCK_ACTIONS_DECODE * OPAQUE_PAYLOAD_LEN;

/// Safety bound on verbose transactions scanned per block JSON payload.
pub const MAX_BLOCK_TRANSACTIONS: usize = 16_384;

/// 4-byte ASCII prefix for `ZKR1` PKI key registration actions.
pub const REGISTRATION_MAGIC: [u8; 4] = *b"ZKR1";

/// FIPS 203 ML-KEM-1024 encapsulation key length in bytes (`384 * 4 + 32`).
pub const REGISTRATION_KEY_BYTES: usize = 1_568;

/// Mandatory trailing zero-padding bytes in a fixed `1,952`-byte `ZKR1` registration payload
/// (`1,952 - 4 - 1,568 = 380`).
pub const REGISTRATION_PADDING_BYTES: usize =
    OPAQUE_PAYLOAD_LEN - REGISTRATION_MAGIC.len() - REGISTRATION_KEY_BYTES;

/// Exact byte length of a `ZKR1` PKI registration action (`4 + 1,568 + 380 = 1,952`).
pub const REGISTRATION_PAYLOAD_LEN: usize =
    REGISTRATION_MAGIC.len() + REGISTRATION_KEY_BYTES + REGISTRATION_PADDING_BYTES;

/// FIPS 203 prime modulus `q = 3,329`.
pub const ML_KEM_MODULUS_Q: u16 = 3_329;

/// Byte length of `ByteEncode_12(t_hat)` inside an ML-KEM-1024 encapsulation key (`1,024 * 12 / 8`).
pub const ML_KEM_1024_POLY_BYTES: usize = 1_536;

/// Byte length of a Kemeleon-encoded ML-KEM-1024 ciphertext (`kem_ct`, `1,920 B`).
pub const DISCOVERY_KEM_CIPHERTEXT_BYTES: usize = 1_920;

/// Byte length of a Payment Discovery tag (`256`-bit `tag_0` discovery slot).
pub const DISCOVERY_TAG_BYTES: usize = 32;

/// Exact byte length of a fixed Payment Discovery action (`1,920 + 32 = 1,952`).
pub const DISCOVERY_PAYLOAD_LEN: usize = DISCOVERY_KEM_CIPHERTEXT_BYTES + DISCOVERY_TAG_BYTES;

/// BLAKE2b-256 16-byte personalization for hashing one `vOpaquePayloads[i]` entry
/// (NU9 opaque payload leaf commitment `ZTxIdIrnPaylLeaf`).
pub const OPAQUE_PAYLOAD_ENTRY_HASH_PERSONALIZATION: [u8; 16] = *b"ZTxIdIrnPaylLeaf";

/// BLAKE2b-256 16-byte personalization for the NU9 Variant 2 opaque payload bundle digest
/// (NU9 opaque payload list commitment `ZTxIdIrnPaylList`).
pub const OPAQUE_PAYLOAD_DIGEST_PERSONALIZATION: [u8; 16] = *b"ZTxIdIrnPaylList";

/// One non-coinbase NU9 Ironwood action's raw opaque payload with canonical chain coordinates,
/// global commitment-tree `action_pos`, and 148-byte compact action fields.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RawOpaquePayloadAction {
    /// Block height containing the transaction.
    pub height: u32,
    /// Zero-based transaction index within the block (`>= 1`; coinbase is excluded).
    pub tx_index: u32,
    /// Zero-based action index within the transaction's Ironwood bundle.
    pub action_index: u32,
    /// Global Ironwood note commitment-tree position of this action's output note.
    pub action_pos: u64,
    /// Action input nullifier (32 bytes, left-to-right wire order).
    pub nullifier: [u8; 32],
    /// Extracted note commitment `cmx` (32 bytes, left-to-right wire order).
    pub cmx: [u8; 32],
    /// Ephemeral public key `ephemeralKey` (32 bytes, left-to-right wire order).
    pub ephemeral_key: [u8; 32],
    /// Compact `encCiphertext[0..52]` prefix (52 bytes).
    pub enc_ciphertext_prefix: [u8; COMPACT_CIPHERTEXT_PREFIX_BYTES],
    /// Raw bytes of `ironwood.actions[action_index].opaquePayload` (fixed `1,600` bytes).
    pub opaque_payload: Vec<u8>,
}

/// One block's raw non-coinbase NU9 Ironwood opaque payload entries before typed classification.
///
/// Hashes use protocol byte order (reversed from the node's RPC display order).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RawBlockOpaquePayloads {
    /// Canonical block height.
    pub height: u32,
    /// Block hash in protocol byte order.
    pub block_hash: [u8; 32],
    /// Parent block hash in protocol byte order (`[0; 32]` at genesis when omitted by RPC).
    pub prev_block_hash: [u8; 32],
    /// End-of-block Ironwood note commitment tree size (`trees.ironwood.size`).
    pub ironwood_tree_size: u64,
    /// Non-coinbase opaque payload entries in canonical `(tx_index, action_index)` order.
    pub actions: Vec<RawOpaquePayloadAction>,
}

/// A validated `ZKR1` PKI registration action (`"ZKR1" || ek || 0x00^28`, 1,600 bytes) with its
/// canonical block coordinates.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RegistrationPayload {
    /// Block height containing the registration.
    pub height: u32,
    /// Zero-based non-coinbase transaction index within the block (`>= 1`).
    pub tx_index: u32,
    /// Zero-based action index within the transaction's Ironwood bundle.
    pub action_index: u32,
    /// FIPS 203 § 7.2 validated 1,568-byte ML-KEM-1024 encapsulation key.
    pub encapsulation_key: [u8; REGISTRATION_KEY_BYTES],
}

/// Reason a `ZKR1`-prefixed opaque payload entry was skipped without aborting the block.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MalformedRegistrationReason {
    /// Payload started with `"ZKR1"` but its length was not 1,600 bytes.
    InvalidLength {
        /// Observed byte length of the opaque payload entry.
        actual_bytes: usize,
    },
    /// Payload was 1,600 bytes starting with `"ZKR1"` but trailing 28 bytes were not all `0x00`.
    NonZeroPadding,
    /// Payload was 1,600 bytes with zero padding but failed FIPS 203 § 7.2 (`coeff >= 3329`).
    InvalidFips203Modulus {
        /// Zero-based index of the first out-of-range 12-bit coefficient (`0..1024`).
        coeff_index: usize,
        /// Decoded 12-bit coefficient value (`3329..=4095`).
        coeff_value: u16,
    },
}

/// Result of classifying one opaque payload as a `ZKR1` PKI registration.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RegistrationParseOutcome<'a> {
    /// Fewer than 4 bytes or prefix != `"ZKR1"` (ignored by the PKI registry).
    Ignored,
    /// Recognized `"ZKR1"` prefix with invalid length, non-zero trailing padding, or non-canonical FIPS 203 key.
    Malformed(MalformedRegistrationReason),
    /// Valid 1,568-byte FIPS 203 ML-KEM-1024 encapsulation key borrowed from the input slice.
    Valid(&'a [u8; REGISTRATION_KEY_BYTES]),
}

/// A fixed Payment Discovery action (`1,600` bytes: `kem_ct(1,568) || tag(32)`,
/// not prefixed with `"ZKR1"`) with canonical block coordinates, global
/// commitment-tree `action_pos`, and 148-byte compact action fields.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DiscoveryPayload {
    /// Block height containing the discovery payload.
    pub height: u32,
    /// Zero-based non-coinbase transaction index within the block (`>= 1`).
    pub tx_index: u32,
    /// Zero-based action index within the transaction's Ironwood bundle.
    pub action_index: u32,
    /// Global Ironwood note commitment-tree position of this action's output note.
    pub action_pos: u64,
    /// Action input nullifier (32 bytes).
    pub nullifier: [u8; 32],
    /// Extracted note commitment `cmx` (32 bytes).
    pub cmx: [u8; 32],
    /// Ephemeral public key `ephemeralKey` (32 bytes).
    pub ephemeral_key: [u8; 32],
    /// Compact `encCiphertext[0..52]` prefix (52 bytes).
    pub enc_ciphertext_prefix: [u8; COMPACT_CIPHERTEXT_PREFIX_BYTES],
    /// 1,568-byte ML-KEM-1024 ciphertext (`opaquePayload[0..1568]`).
    pub kem_ciphertext: [u8; DISCOVERY_KEM_CIPHERTEXT_BYTES],
    /// 32-byte discovery lookup tag (`opaquePayload[1568..1600]`).
    pub tag: [u8; DISCOVERY_TAG_BYTES],
}

/// One canonical block's decoded NU9 Ironwood PKI registration and Payment Discovery
/// actions.
///
/// Hashes use protocol byte order (reversed from the node's RPC display order).
/// Malformed `ZKR1` entries are skipped per-entry and counted in `malformed_registrations`
/// without aborting the block, and are not indexed as discovery payloads.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IronwoodBlockPayloads {
    /// Canonical block height.
    pub height: u32,
    /// Block hash in protocol byte order.
    pub block_hash: [u8; 32],
    /// Parent block hash in protocol byte order (`[0; 32]` at genesis when omitted by RPC).
    pub prev_block_hash: [u8; 32],
    /// End-of-block Ironwood note commitment tree size (`trees.ironwood.size`).
    pub ironwood_tree_size: u64,
    /// Validated `ZKR1` PKI registrations in canonical `(tx_index, action_index)` order.
    pub registrations: Vec<RegistrationPayload>,
    /// Fixed 1,600-byte non-`"ZKR1"` Payment Discovery payloads in canonical order.
    pub discoveries: Vec<DiscoveryPayload>,
    /// Count of `ZKR1`-prefixed entries skipped for invalid length, non-zero padding, or FIPS 203 modulus failure.
    pub malformed_registrations: u32,
}
