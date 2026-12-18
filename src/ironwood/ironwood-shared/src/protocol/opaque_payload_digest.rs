//! NU9 Opaque Action Payloads for Ironwood bundle digest and single-entry sibling
//! authentication (wire-compatible with NU9 Variant 2 binary encoding).

use blake2b_simd::Params as Blake2bParams;

use super::constants::{
    MAX_OPAQUE_PAYLOAD_LEN, OPAQUE_PAYLOAD_DIGEST_PERSONALIZATION,
    OPAQUE_PAYLOAD_ENTRY_HASH_PERSONALIZATION,
};
use crate::error::ProtocolError;

const COMPACT_SIZE_SINGLE_BYTE_MAX: u32 = 252;
const COMPACT_SIZE_U16_MARKER: u8 = 0xFD;

/// Encodes `opaque_payload_len` (`1..=2,048`) as a canonical ZIP 248 `compactSize`, returning
/// `(buffer, encoded_len)` where `encoded_len` is `1` (for `<= 252`) or `3` (`0xFD || u16 LE`).
///
/// Fails closed with [`ProtocolError::InvalidOpaquePayloadLength`] when `opaque_payload_len`
/// is `0` or exceeds [`MAX_OPAQUE_PAYLOAD_LEN`].
pub fn encode_opaque_payload_compact_size(
    opaque_payload_len: u32,
) -> Result<([u8; 3], usize), ProtocolError> {
    if opaque_payload_len == 0 || opaque_payload_len > MAX_OPAQUE_PAYLOAD_LEN {
        return Err(ProtocolError::InvalidOpaquePayloadLength {
            payload_len: opaque_payload_len,
        });
    }
    let mut out = [0u8; 3];
    if opaque_payload_len <= COMPACT_SIZE_SINGLE_BYTE_MAX {
        out[0] = opaque_payload_len as u8;
        return Ok((out, 1));
    }
    out[0] = COMPACT_SIZE_U16_MARKER;
    let le = (opaque_payload_len as u16).to_le_bytes();
    out[1] = le[0];
    out[2] = le[1];
    Ok((out, 3))
}

/// Computes `payload_hash[i] = BLAKE2b-256("ZTxIdIrnDlvEHash", entry)` for one
/// `vOpaquePayloads[i]` entry (wire-compatible with NU9 Variant 2 binary encoding).
///
/// Fails closed with [`ProtocolError::InvalidOpaquePayloadLength`] if `entry` is empty or
/// exceeds [`MAX_OPAQUE_PAYLOAD_LEN`].
pub fn opaque_payload_entry_hash(entry: &[u8]) -> Result<[u8; 32], ProtocolError> {
    let len = u32::try_from(entry.len()).unwrap_or(u32::MAX);
    if len == 0 || len > MAX_OPAQUE_PAYLOAD_LEN {
        return Err(ProtocolError::InvalidOpaquePayloadLength { payload_len: len });
    }
    let digest = Blake2bParams::new()
        .hash_length(32)
        .personal(&OPAQUE_PAYLOAD_ENTRY_HASH_PERSONALIZATION)
        .hash(entry);
    let mut out = [0u8; 32];
    out.copy_from_slice(digest.as_bytes());
    Ok(out)
}

/// Computes the NU9 Variant 2 opaque payload bundle digest from individual payload hashes:
/// `BLAKE2b-256("ZTxIdIrnDlvrHash", compactSize(opaquePayloadLen) || payload_hash[0] || ... || payload_hash[n - 1])`.
///
/// Rejects empty bundles and out-of-range `opaque_payload_len`.
pub fn ironwood_opaque_payload_digest(
    opaque_payload_len: u32,
    entry_hashes: &[[u8; 32]],
) -> Result<[u8; 32], ProtocolError> {
    if entry_hashes.is_empty() {
        return Err(ProtocolError::InvalidOpaquePayloadBundle {
            reason: "opaque payload bundle must contain at least one action",
        });
    }
    let (len_buf, encoded_len) = encode_opaque_payload_compact_size(opaque_payload_len)?;
    let mut state = Blake2bParams::new()
        .hash_length(32)
        .personal(&OPAQUE_PAYLOAD_DIGEST_PERSONALIZATION)
        .to_state();
    state.update(&len_buf[..encoded_len]);
    for hash in entry_hashes {
        state.update(hash);
    }
    let mut out = [0u8; 32];
    out.copy_from_slice(state.finalize().as_bytes());
    Ok(out)
}

/// Computes the NU9 Variant 2 opaque payload bundle digest directly from equal-length raw
/// `vOpaquePayloads` entries.
///
/// Rejects empty bundles, out-of-range `opaque_payload_len`, or any entry whose length differs
/// from `opaque_payload_len`.
pub fn ironwood_opaque_payload_digest_from_entries(
    opaque_payload_len: u32,
    entries: &[&[u8]],
) -> Result<[u8; 32], ProtocolError> {
    if entries.is_empty() {
        return Err(ProtocolError::InvalidOpaquePayloadBundle {
            reason: "opaque payload bundle must contain at least one action",
        });
    }
    let (len_buf, encoded_len) = encode_opaque_payload_compact_size(opaque_payload_len)?;
    let expected_len = opaque_payload_len as usize;
    let mut state = Blake2bParams::new()
        .hash_length(32)
        .personal(&OPAQUE_PAYLOAD_DIGEST_PERSONALIZATION)
        .to_state();
    state.update(&len_buf[..encoded_len]);
    for entry in entries {
        if entry.len() != expected_len {
            return Err(ProtocolError::InvalidOpaquePayloadBundle {
                reason: "all opaque payload entries in a bundle must have equal opaque_payload_len",
            });
        }
        let hash = opaque_payload_entry_hash(entry)?;
        state.update(&hash);
    }
    let mut out = [0u8; 32];
    out.copy_from_slice(state.finalize().as_bytes());
    Ok(out)
}

/// Authenticates one PIR-retrieved `vOpaquePayloads[action_index]` entry against a
/// consensus-committed `expected_digest` given `opaque_payload_len` and the `n - 1` sibling
/// `payload_hash`es in action order (omitting `action_index`).
///
/// Fails closed with [`ProtocolError::InvalidLength`],
/// [`ProtocolError::InvalidOpaquePayloadBundle`], or [`ProtocolError::DigestMismatch`].
pub fn verify_opaque_payload_entry_against_digest(
    opaque_payload_len: u32,
    action_index: u32,
    entry: &[u8],
    sibling_hashes: &[[u8; 32]],
    expected_digest: &[u8; 32],
) -> Result<(), ProtocolError> {
    if entry.len() != opaque_payload_len as usize {
        return Err(ProtocolError::InvalidLength {
            context: "opaque payload entry",
            expected_bytes: opaque_payload_len,
            actual_bytes: entry.len() as u64,
        });
    }
    let idx = action_index as usize;
    if idx > sibling_hashes.len() {
        return Err(ProtocolError::InvalidOpaquePayloadBundle {
            reason: "action_index exceeds bundle action count",
        });
    }
    let target_hash = opaque_payload_entry_hash(entry)?;
    let (len_buf, encoded_len) = encode_opaque_payload_compact_size(opaque_payload_len)?;
    let mut state = Blake2bParams::new()
        .hash_length(32)
        .personal(&OPAQUE_PAYLOAD_DIGEST_PERSONALIZATION)
        .to_state();
    state.update(&len_buf[..encoded_len]);
    for hash in &sibling_hashes[..idx] {
        state.update(hash);
    }
    state.update(&target_hash);
    for hash in &sibling_hashes[idx..] {
        state.update(hash);
    }
    let mut computed = [0u8; 32];
    computed.copy_from_slice(state.finalize().as_bytes());
    if computed != *expected_digest {
        return Err(ProtocolError::DigestMismatch {
            context: "ironwood_opaque_payload_digest",
        });
    }
    Ok(())
}
