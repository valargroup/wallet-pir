//! ZIP 317 opaque action payload logical-action and registration-bundle fee helpers
//! under the 500-byte fee quantum (`1 + ceil(payload_len / 500)` logical actions per action).

use super::constants::{
    MAX_OPAQUE_PAYLOAD_LEN, REGISTRATION_ACTION_BYTES, ZIP317_MARGINAL_FEE_ZAT,
    ZIP317_OPAQUE_PAYLOAD_CHUNK_BYTES,
};
use crate::error::ProtocolError;

/// Computes the extra ZIP 317 logical actions contributed by an Ironwood opaque payload
/// bundle: `actions_count * ceil(opaque_payload_len / 500)` (in addition to `actions_count`
/// base actions, yielding `actions_count * (1 + ceil(opaque_payload_len / 500))` total).
///
/// Fails closed if `opaque_payload_len` is outside `1..=MAX_OPAQUE_PAYLOAD_LEN` or
/// multiplication overflows.
pub fn zip317_opaque_payload_logical_actions(
    actions_count: u32,
    opaque_payload_len: u32,
) -> Result<u32, ProtocolError> {
    if opaque_payload_len == 0 || opaque_payload_len > MAX_OPAQUE_PAYLOAD_LEN {
        return Err(ProtocolError::InvalidOpaquePayloadLength {
            payload_len: opaque_payload_len,
        });
    }
    let chunks_per_action = opaque_payload_len.div_ceil(ZIP317_OPAQUE_PAYLOAD_CHUNK_BYTES);
    actions_count
        .checked_mul(chunks_per_action)
        .ok_or(ProtocolError::InvalidOpaquePayloadBundle {
            reason: "ZIP 317 opaque payload logical actions overflowed u32",
        })
}

/// Computes the total ZIP 317 logical actions for an Ironwood opaque payload bundle:
/// `actions_count * (1 + ceil(opaque_payload_len / 500))`.
///
/// Fails closed if `opaque_payload_len` is outside `1..=MAX_OPAQUE_PAYLOAD_LEN` or
/// arithmetic overflows `u32`.
pub fn zip317_opaque_payload_total_logical_actions(
    actions_count: u32,
    opaque_payload_len: u32,
) -> Result<u32, ProtocolError> {
    let extra = zip317_opaque_payload_logical_actions(actions_count, opaque_payload_len)?;
    actions_count
        .checked_add(extra)
        .ok_or(ProtocolError::InvalidOpaquePayloadBundle {
            reason: "ZIP 317 total logical action count overflowed u32",
        })
}

/// Computes the ZIP 317 conventional fee in zatoshis for a `ZKR1` registration bundle
/// of `actions_count` actions (`opaquePayloadLen = 1,188 B`, `1 + ceil(1,188 / 500) = 4`
/// logical actions per key at [`ZIP317_MARGINAL_FEE_ZAT`]).
///
/// Fails closed when `actions_count == 0` or arithmetic overflows `u32`.
pub fn zip317_registration_bundle_fee_zat(actions_count: u32) -> Result<u64, ProtocolError> {
    if actions_count == 0 {
        return Err(ProtocolError::InvalidBundleActionCount { actions_count: 0 });
    }
    let total_logical =
        zip317_opaque_payload_total_logical_actions(actions_count, REGISTRATION_ACTION_BYTES)?;
    Ok(u64::from(total_logical) * ZIP317_MARGINAL_FEE_ZAT)
}
