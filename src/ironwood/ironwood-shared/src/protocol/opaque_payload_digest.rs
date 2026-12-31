//! NU9 Hinoki `IronwoodJoinSplit` opaque payload bundle digest and single-entry sibling
//! authentication (`ZTxIdIrnPaylLeaf` / `ZTxIdIrnPaylList`, fixed `1,690 B`,
//! without a length prefix, matching `zakura-core/common` PR `#1456`).

use blake2b_simd::Params as Blake2bParams;

use super::constants::{
    OPAQUE_PAYLOAD_DIGEST_PERSONALIZATION, OPAQUE_PAYLOAD_ENTRY_HASH_PERSONALIZATION,
    OPAQUE_PAYLOAD_LEN,
};
use crate::error::ProtocolError;

/// Computes `payload_leaf_hash[i] = BLAKE2b-256("ZTxIdIrnPaylLeaf", entry)` for one fixed
/// `1,690`-byte opaque payload entry.
pub fn opaque_payload_entry_hash(entry: &[u8]) -> Result<[u8; 32], ProtocolError> {
    let len = u32::try_from(entry.len()).unwrap_or(u32::MAX);
    if len != OPAQUE_PAYLOAD_LEN {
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

/// Computes the NU9 Hinoki Variant 1 opaque payload bundle digest from individual payload leaf hashes:
/// `BLAKE2b-256("ZTxIdIrnPaylList", leaf[0] || ... || leaf[n - 1])`.
///
/// No count or length prefix is hashed into `ZTxIdIrnPaylList`.
pub fn ironwood_opaque_payload_digest(
    entry_hashes: &[[u8; 32]],
) -> Result<[u8; 32], ProtocolError> {
    if entry_hashes.is_empty() {
        return Err(ProtocolError::InvalidOpaquePayloadBundle {
            reason: "opaque payload bundle must contain at least one action",
        });
    }
    let mut state = Blake2bParams::new()
        .hash_length(32)
        .personal(&OPAQUE_PAYLOAD_DIGEST_PERSONALIZATION)
        .to_state();
    for hash in entry_hashes {
        state.update(hash);
    }
    let mut out = [0u8; 32];
    out.copy_from_slice(state.finalize().as_bytes());
    Ok(out)
}

/// Computes the NU9 Hinoki Variant 1 opaque payload bundle digest directly from fixed `1,690`-byte
/// raw opaque payload entries.
pub fn ironwood_opaque_payload_digest_from_entries(
    entries: &[&[u8]],
) -> Result<[u8; 32], ProtocolError> {
    if entries.is_empty() {
        return Err(ProtocolError::InvalidOpaquePayloadBundle {
            reason: "opaque payload bundle must contain at least one action",
        });
    }
    let mut state = Blake2bParams::new()
        .hash_length(32)
        .personal(&OPAQUE_PAYLOAD_DIGEST_PERSONALIZATION)
        .to_state();
    for entry in entries {
        let hash = opaque_payload_entry_hash(entry)?;
        state.update(&hash);
    }
    let mut out = [0u8; 32];
    out.copy_from_slice(state.finalize().as_bytes());
    Ok(out)
}

/// Authenticates one retrieved `1,690`-byte `opaquePayload` entry at `action_index` against a
/// consensus-committed `expected_digest` (`ZTxIdIrnPaylList`) given the `n - 1` sibling
/// `ZTxIdIrnPaylLeaf` hashes in JoinSplit-then-output order.
pub fn verify_opaque_payload_entry_against_digest(
    action_index: u32,
    entry: &[u8],
    sibling_hashes: &[[u8; 32]],
    expected_digest: &[u8; 32],
) -> Result<(), ProtocolError> {
    if entry.len() != OPAQUE_PAYLOAD_LEN as usize {
        return Err(ProtocolError::InvalidLength {
            context: "opaque payload entry",
            expected_bytes: OPAQUE_PAYLOAD_LEN,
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
    let mut state = Blake2bParams::new()
        .hash_length(32)
        .personal(&OPAQUE_PAYLOAD_DIGEST_PERSONALIZATION)
        .to_state();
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
