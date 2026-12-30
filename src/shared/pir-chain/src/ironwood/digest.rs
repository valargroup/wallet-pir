//! NU9 Hinoki `IronwoodJoinSplit` opaque payload leaf hashing and bundle digest computation.
//!
//! Follows the fixed `1,690`-byte NU9 opaque payload specification (`zakura-core/common`
//! PR `#1456`, `ZTxIdIrnPaylLeaf` / `ZTxIdIrnPaylList`, without a length prefix).
//! Implemented directly inside `zakura-server-chain` rather than imported from
//! `ironwood-shared` to preserve the one-way dependency boundary between
//! `src/shared/` chain readers and product crates (`tools/ci/chain_graph.py`).

use blake2b_simd::Params as Blake2bParams;

use crate::NodeError;

use super::{
    OPAQUE_PAYLOAD_DIGEST_PERSONALIZATION, OPAQUE_PAYLOAD_ENTRY_HASH_PERSONALIZATION,
    OPAQUE_PAYLOAD_LEN,
};

/// Computes `payload_leaf_hash[i] = BLAKE2b-256("ZTxIdIrnPaylLeaf", entry)` for one fixed
/// `1,690`-byte opaque payload entry.
///
/// Validates that `entry.len() == OPAQUE_PAYLOAD_LEN` (`1,690`); returns [`NodeError::Block`]
/// otherwise.
pub fn opaque_payload_entry_hash(entry: &[u8]) -> Result<[u8; 32], NodeError> {
    if entry.len() != OPAQUE_PAYLOAD_LEN {
        return Err(NodeError::Block(format!(
            "Ironwood opaque payload length {} != {OPAQUE_PAYLOAD_LEN}",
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

/// Computes the NU9 Hinoki Variant 1 opaque payload bundle digest commitment:
/// `BLAKE2b-256("ZTxIdIrnPaylList", leaf_hash[0] || ... || leaf_hash[n - 1])`.
///
/// No count or length prefix is hashed into `ZTxIdIrnPaylList`.
///
/// Validations:
/// - `entries` must be non-empty;
/// - every entry in `entries` must have exact byte length `OPAQUE_PAYLOAD_LEN` (`1,690`).
///
/// Returns [`NodeError::Block`] if any precondition fails.
pub fn ironwood_opaque_payload_digest(entries: &[&[u8]]) -> Result<[u8; 32], NodeError> {
    if entries.is_empty() {
        return Err(NodeError::Block(
            "Ironwood opaque payload bundle must contain at least one entry".into(),
        ));
    }

    let mut digest_state = Blake2bParams::new()
        .hash_length(32)
        .personal(&OPAQUE_PAYLOAD_DIGEST_PERSONALIZATION)
        .to_state();

    for entry in entries {
        digest_state.update(&opaque_payload_entry_hash(entry)?);
    }

    Ok(digest_state
        .finalize()
        .as_bytes()
        .try_into()
        .expect("BLAKE2b-256 outputs 32 bytes"))
}
