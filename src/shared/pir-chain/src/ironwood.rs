//! NU9 Hinoki Ironwood JoinSplit (`(4, 1)`) opaque output payload decoding from verbose
//! block JSON and node RPC.
//!
//! Each non-coinbase transaction (`tx_index >= 1`) carrying a Hinoki Variant 1
//! `IronwoodJoinSplit` bundle (`(4, 1)`) carries one fixed `1,690`-byte opaque payload per
//! JoinSplit output (`1,658 B` compact Kemeleon ciphertext + `32 B` discovery tag, or a
//! `ZKR1` PKI registration `"ZKR1"(4) || ek(1,568) || 0x00^118`), ordered across the bundle
//! in JoinSplit order, then output order, and authenticated by `ZTxIdIrnPaylLeaf` /
//! `ZTxIdIrnPaylList` inside `ZTxIdIrnJSpl_Hsh` (`zakura-core/common` PR `#1456`).
//!
//! Pairing restarts at nullifier index `0` inside every JoinSplit (`js.outputs[j]` pairs with
//! `js.nullifiers[j]`, matching `common` `IronwoodJoinSplits::outputs()`), so unpaired spends
//! in `KeySwitch10x2` do not emit outputs, do not consume payloads, and do not advance the
//! global Ironwood note commitment-tree position (`action_pos`).
//!
//! Decoding proceeds in three runtime-free phases:
//! 1. **Extract & verify (`v7_joinsplit`, `decode`, `digest`):** parse verbose
//!    `getblock(hash, 2)` JSON, decode consensus v7 `(4, 1)` `IronwoodJoinSplit` bundles from
//!    `tx[i].hex`, compute global `action_pos` from `trees.ironwood.size` across all Ironwood
//!    outputs in the block (including coinbase and pre-Hinoki Variant 0), enforce coinbase
//!    exclusion, fixed `1,690`-byte payload length, supported JoinSplit dimensions, ZIP 218
//!    block bounds, and optional `ZTxIdIrnPaylList` digest checks. Retired non-Hinoki
//!    Variant `(4, 2)` bundles are rejected.
//! 2. **Validate & classify (`fips203`, `classify`):** separate fixed `1,690`-byte raw
//!    opaque payloads into FIPS 203 § 7.2 validated `ZKR1` PKI registrations
//!    (`"ZKR1"(4) || ek(1,568) || 0x00^118`, skipping malformed entries per-entry without
//!    aborting the block and excluding them from discovery) and non-`"ZKR1"` Payment Discovery
//!    payloads (`compact_kemeleon_ct(1,658) || tag(32)` with `action_pos` and the 148-byte
//!    compact output prefix).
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
#[cfg(feature = "rpc")]
mod rpc;
#[cfg(test)]
mod tests;
mod v7_joinsplit;

pub use classify::{
    extract_discoveries, extract_registrations, parse_discovery_payload, parse_registration_payload,
};
pub use decode::{decode_verbose_block, extract_raw_opaque_payloads};
pub use digest::{ironwood_opaque_payload_digest, opaque_payload_entry_hash};
pub use fips203::validate_fips203_ek;
#[cfg(feature = "rpc")]
pub use rpc::{read_block_payloads, read_block_payloads_via_rpc};
pub use v7_joinsplit::{
    DecodedJoinSplitOutput, JoinSplitShape, decode_joinsplit_effects_bundle,
    decode_variant_one_transaction, ironwood_joinsplit_effects_digest,
};

/// ZIP 248 bundle type identifier for Ironwood.
pub const IRONWOOD_BUNDLE_TYPE: u64 = 4;

/// NU9 Hinoki `IronwoodJoinSplit` `bundleVariant` identifier (`(4, 1)`).
pub const OPAQUE_PAYLOAD_BUNDLE_VARIANT: u64 = 1;

/// Fixed byte length of every NU9 Hinoki `IronwoodJoinSplit` opaque output payload entry
/// (`1,658 B` compact Kemeleon ciphertext + `32 B` discovery tag).
pub const OPAQUE_PAYLOAD_LEN: usize = 1_690;

/// Length of the compact encrypted note prefix retained in Discovery PIR entries.
pub const COMPACT_CIPHERTEXT_PREFIX_BYTES: usize = 52;

/// Full Ironwood `encCiphertext` byte length in consensus output encodings.
pub const FULL_ENC_CIPHERTEXT_BYTES: usize = 580;

/// ZIP 218 per-block Ironwood action/output limit (`OrchardProtocolBlockActionLimit`).
pub const MAX_BLOCK_ACTIONS: usize = 330;

/// Worst-case NU9 opaque output payload bytes in one block (`330 * 1,690 = 557,700`).
pub const MAX_BLOCK_OPAQUE_PAYLOAD_BYTES: usize = MAX_BLOCK_ACTIONS * OPAQUE_PAYLOAD_LEN;

/// Forward-compatible per-block DoS safety ceiling for decoded Variant 1 outputs so a
/// future consensus increase above ZIP 218's `330`-unit policy does not halt indexing.
pub const MAX_BLOCK_ACTIONS_DECODE: usize = 4_096;

/// Forward-compatible per-block DoS safety ceiling for decoded Variant 1 payload bytes
/// (`4,096 * 1,690 = 6,922,240`).
pub const MAX_BLOCK_OPAQUE_PAYLOAD_BYTES_DECODE: usize =
    MAX_BLOCK_ACTIONS_DECODE * OPAQUE_PAYLOAD_LEN;

/// Safety bound on verbose transactions scanned per block JSON payload.
pub const MAX_BLOCK_TRANSACTIONS: usize = 16_384;

/// 4-byte ASCII prefix for `ZKR1` PKI key registration payloads.
pub const REGISTRATION_MAGIC: [u8; 4] = *b"ZKR1";

/// FIPS 203 ML-KEM-1024 encapsulation key length in bytes (`384 * 4 + 32`).
pub const REGISTRATION_KEY_BYTES: usize = 1_568;

/// Mandatory trailing zero-padding bytes in a fixed `1,690`-byte `ZKR1` registration payload
/// (`1,690 - 4 - 1,568 = 118`).
pub const REGISTRATION_PADDING_BYTES: usize =
    OPAQUE_PAYLOAD_LEN - REGISTRATION_MAGIC.len() - REGISTRATION_KEY_BYTES;

/// Exact byte length of a `ZKR1` PKI registration payload (`4 + 1,568 + 118 = 1,690`).
pub const REGISTRATION_PAYLOAD_LEN: usize =
    REGISTRATION_MAGIC.len() + REGISTRATION_KEY_BYTES + REGISTRATION_PADDING_BYTES;

/// FIPS 203 prime modulus `q = 3,329`.
pub const ML_KEM_MODULUS_Q: u16 = 3_329;

/// Byte length of `ByteEncode_12(t_hat)` inside an ML-KEM-1024 encapsulation key (`1,024 * 12 / 8`).
pub const ML_KEM_1024_POLY_BYTES: usize = 1_536;

/// Byte length of a compact Kemeleon-encoded ML-KEM-1024 ciphertext (`common #1452`/`#1456`).
pub const DISCOVERY_KEM_CIPHERTEXT_BYTES: usize = 1_658;

/// Byte length of a Payment Discovery tag (`256`-bit tag).
pub const DISCOVERY_TAG_BYTES: usize = 32;

/// Exact byte length of a fixed Payment Discovery output payload (`1,658 + 32 = 1,690`).
pub const DISCOVERY_PAYLOAD_LEN: usize = DISCOVERY_KEM_CIPHERTEXT_BYTES + DISCOVERY_TAG_BYTES;

/// BLAKE2b-256 16-byte personalization for hashing one opaque payload entry
/// (NU9 opaque payload leaf commitment `ZTxIdIrnPaylLeaf`).
pub const OPAQUE_PAYLOAD_ENTRY_HASH_PERSONALIZATION: [u8; 16] = *b"ZTxIdIrnPaylLeaf";

/// BLAKE2b-256 16-byte personalization for the NU9 opaque payload bundle digest
/// (NU9 opaque payload list commitment `ZTxIdIrnPaylList`).
pub const OPAQUE_PAYLOAD_DIGEST_PERSONALIZATION: [u8; 16] = *b"ZTxIdIrnPaylList";

/// One non-coinbase NU9 Hinoki `IronwoodJoinSplit` output's raw opaque payload with canonical
/// chain coordinates, global commitment-tree `action_pos`, and 148-byte compact fields.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RawOpaquePayloadAction {
    /// Block height containing the transaction.
    pub height: u32,
    /// Zero-based transaction index within the block (`>= 1`; coinbase is excluded).
    pub tx_index: u32,
    /// Zero-based JoinSplit output ordinal within the transaction's `(4, 1)` bundle
    /// (JoinSplit order, then output order).
    pub action_index: u32,
    /// Global Ironwood note commitment-tree position of this JoinSplit output.
    pub action_pos: u64,
    /// Paired JoinSplit input nullifier (`js.nullifiers[j]`, 32 bytes, wire order).
    pub nullifier: [u8; 32],
    /// Extracted note commitment `cmx` (32 bytes, wire order).
    pub cmx: [u8; 32],
    /// Ephemeral public key `ephemeralKey` (32 bytes, wire order).
    pub ephemeral_key: [u8; 32],
    /// Compact `encCiphertext[0..52]` prefix (52 bytes).
    pub enc_ciphertext_prefix: [u8; COMPACT_CIPHERTEXT_PREFIX_BYTES],
    /// Raw `1,690`-byte opaque output payload.
    pub opaque_payload: Vec<u8>,
}

/// One block's raw non-coinbase NU9 Hinoki `IronwoodJoinSplit` opaque payload entries before
/// typed classification.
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

/// A validated `ZKR1` PKI registration output (`"ZKR1" || ek || 0x00^118`, `1,690` bytes) with
/// its canonical block coordinates.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RegistrationPayload {
    /// Block height containing the registration.
    pub height: u32,
    /// Zero-based non-coinbase transaction index within the block (`>= 1`).
    pub tx_index: u32,
    /// Zero-based JoinSplit output ordinal within the transaction's `(4, 1)` bundle.
    pub action_index: u32,
    /// FIPS 203 § 7.2 validated 1,568-byte ML-KEM-1024 encapsulation key.
    pub encapsulation_key: [u8; REGISTRATION_KEY_BYTES],
}

/// Reason a `ZKR1`-prefixed opaque payload entry was skipped without aborting the block.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MalformedRegistrationReason {
    /// Payload started with `"ZKR1"` but its length was not 1,690 bytes.
    InvalidLength {
        /// Observed byte length of the opaque payload entry.
        actual_bytes: usize,
    },
    /// Payload was 1,690 bytes starting with `"ZKR1"` but trailing 118 bytes were not all `0x00`.
    NonZeroPadding,
    /// Payload was 1,690 bytes with zero padding but failed FIPS 203 § 7.2 (`coeff >= 3329`).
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

/// A fixed Payment Discovery output (`1,690` bytes: `compact_kemeleon_ct(1,658) || tag(32)`,
/// not prefixed with `"ZKR1"`) with canonical block coordinates, global commitment-tree
/// `action_pos`, and 148-byte compact output fields.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DiscoveryPayload {
    /// Block height containing the discovery payload.
    pub height: u32,
    /// Zero-based non-coinbase transaction index within the block (`>= 1`).
    pub tx_index: u32,
    /// Zero-based JoinSplit output ordinal within the transaction's `(4, 1)` bundle.
    pub action_index: u32,
    /// Global Ironwood note commitment-tree position of this JoinSplit output.
    pub action_pos: u64,
    /// Paired JoinSplit input nullifier (`js.nullifiers[j]`, 32 bytes).
    pub nullifier: [u8; 32],
    /// Extracted note commitment `cmx` (32 bytes).
    pub cmx: [u8; 32],
    /// Ephemeral public key `ephemeralKey` (32 bytes).
    pub ephemeral_key: [u8; 32],
    /// Compact `encCiphertext[0..52]` prefix (52 bytes).
    pub enc_ciphertext_prefix: [u8; COMPACT_CIPHERTEXT_PREFIX_BYTES],
    /// 1,658-byte compact Kemeleon-encoded ML-KEM-1024 ciphertext (`opaquePayload[0..1658]`).
    pub kem_ciphertext: [u8; DISCOVERY_KEM_CIPHERTEXT_BYTES],
    /// 32-byte discovery lookup tag (`opaquePayload[1658..1690]`).
    pub tag: [u8; DISCOVERY_TAG_BYTES],
}

/// One canonical block's decoded NU9 Hinoki Ironwood PKI registration and Payment Discovery
/// outputs.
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
    /// Fixed 1,690-byte non-`"ZKR1"` Payment Discovery payloads in canonical order.
    pub discoveries: Vec<DiscoveryPayload>,
    /// Count of `ZKR1`-prefixed entries skipped for invalid length, non-zero padding, or FIPS 203 modulus failure.
    pub malformed_registrations: u32,
}
