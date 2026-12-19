//! NU9 Opaque Action Payloads for Ironwood entry hashing and bundle digest computation.
//!
//! Implemented directly inside `zakura-server-chain` rather than imported from
//! `ironwood-shared` to preserve the one-way dependency boundary between
//! `src/shared/` chain readers and product crates (`tools/ci/chain_graph.py`).

use blake2b_simd::Params as Blake2bParams;

use crate::NodeError;

use super::{
    MAX_OPAQUE_PAYLOAD_LEN, MIN_OPAQUE_PAYLOAD_LEN, OPAQUE_PAYLOAD_DIGEST_PERSONALIZATION,
    OPAQUE_PAYLOAD_ENTRY_HASH_PERSONALIZATION,
};

/// Maximum single-byte value under ZIP 248 `compactSize` encoding.
const COMPACT_SIZE_SINGLE_BYTE_MAX: usize = 252;

/// Marker byte introducing a 2-byte little-endian `compactSize` integer (`253..=65,535`).
const COMPACT_SIZE_U16_MARKER: u8 = 0xfd;

/// Computes `payload_hash[i] = BLAKE2b-256("ZTxIdIrnDlvEHash", entry)` for one opaque payload
/// entry (wire-compatible with NU9 Variant 2 binary encoding).
///
/// Validates that `entry.len()` lies within `1..=2048`
/// (`MIN_OPAQUE_PAYLOAD_LEN..=MAX_OPAQUE_PAYLOAD_LEN`); returns [`NodeError::Block`] otherwise.
///
/// Maintained locally inside `zakura-server-chain` to keep `src/shared/` independent of
/// product crates such as `ironwood-shared`.
pub fn opaque_payload_entry_hash(entry: &[u8]) -> Result<[u8; 32], NodeError> {
    if !(MIN_OPAQUE_PAYLOAD_LEN..=MAX_OPAQUE_PAYLOAD_LEN).contains(&entry.len()) {
        return Err(NodeError::Block(format!(
            "Ironwood opaque payload length {} outside {MIN_OPAQUE_PAYLOAD_LEN}..={MAX_OPAQUE_PAYLOAD_LEN}",
            entry.len(),
        )));
    }
    let digest = Blake2bParams::new()
        .hash_length(32)
        .personal(&OPAQUE_PAYLOAD_ENTRY_HASH_PERSONALIZATION)
        .hash(entry);
    Ok(digest
        .as_bytes()
        .try_into()
        .expect("BLAKE2b-256 outputs 32 bytes"))
}

/// Computes the NU9 Variant 2 opaque payload bundle digest commitment for `vOpaquePayloads`:
/// `BLAKE2b-256("ZTxIdIrnDlvrHash", compactSize(opaquePayloadLen) || payload_hash[0] || ... || payload_hash[n - 1])`.
///
/// Validations:
/// - `entries` must be non-empty;
/// - `opaque_payload_len` must lie within `1..=2048`;
/// - every entry in `entries` must have exact byte length `opaque_payload_len`.
///
/// Returns [`NodeError::Block`] if any precondition fails. Maintained locally inside
/// `zakura-server-chain` to preserve the one-way `src/shared/` dependency boundary.
pub fn ironwood_opaque_payload_digest(
    opaque_payload_len: usize,
    entries: &[&[u8]],
) -> Result<[u8; 32], NodeError> {
    if entries.is_empty() {
        return Err(NodeError::Block(
            "Ironwood opaque payload bundle must contain at least one entry".into(),
        ));
    }
    if !(MIN_OPAQUE_PAYLOAD_LEN..=MAX_OPAQUE_PAYLOAD_LEN).contains(&opaque_payload_len) {
        return Err(NodeError::Block(format!(
            "Ironwood opaquePayloadLen {opaque_payload_len} outside {MIN_OPAQUE_PAYLOAD_LEN}..={MAX_OPAQUE_PAYLOAD_LEN}"
        )));
    }

    let mut digest_state = Blake2bParams::new()
        .hash_length(32)
        .personal(&OPAQUE_PAYLOAD_DIGEST_PERSONALIZATION)
        .to_state();

    if opaque_payload_len <= COMPACT_SIZE_SINGLE_BYTE_MAX {
        digest_state.update(&[opaque_payload_len as u8]);
    } else {
        let len_le = (opaque_payload_len as u16).to_le_bytes();
        digest_state.update(&[COMPACT_SIZE_U16_MARKER, len_le[0], len_le[1]]);
    }

    for entry in entries {
        if entry.len() != opaque_payload_len {
            return Err(NodeError::Block(format!(
                "Ironwood opaque payload length {} does not match opaquePayloadLen {opaque_payload_len}",
                entry.len()
            )));
        }
        digest_state.update(&opaque_payload_entry_hash(entry)?);
    }

    Ok(digest_state
        .finalize()
        .as_bytes()
        .try_into()
        .expect("BLAKE2b-256 outputs 32 bytes"))
}
