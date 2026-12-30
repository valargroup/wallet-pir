//! ZIP 317 opaque output payload logical-action and registration-bundle fee helpers
//! for fixed `1,690`-byte Hinoki Ironwood Variant 1 JoinSplit payloads (`1 + ceil(1,690 / 500) = 5`
//! logical actions per output at [`ZIP317_MARGINAL_FEE_ZAT`]).

use super::constants::{
    OPAQUE_PAYLOAD_LEN, ZIP317_MARGINAL_FEE_ZAT, ZIP317_OPAQUE_PAYLOAD_CHUNK_BYTES,
};
use crate::error::ProtocolError;

/// Computes the extra ZIP 317 logical actions contributed by a fixed `1,690`-byte Ironwood
/// opaque payload bundle: `actions_count * ceil(1,690 / 500) = actions_count * 4`.
pub fn zip317_opaque_payload_logical_actions(actions_count: u32) -> Result<u32, ProtocolError> {
    let chunks_per_action = OPAQUE_PAYLOAD_LEN.div_ceil(ZIP317_OPAQUE_PAYLOAD_CHUNK_BYTES);
    actions_count
        .checked_mul(chunks_per_action)
        .ok_or(ProtocolError::InvalidOpaquePayloadBundle {
            reason: "ZIP 317 opaque payload logical actions overflowed u32",
        })
}

/// Computes the total ZIP 317 logical actions for a fixed `1,690`-byte Ironwood opaque
/// payload bundle: `actions_count * (1 + ceil(1,690 / 500)) = actions_count * 5`.
pub fn zip317_opaque_payload_total_logical_actions(
    actions_count: u32,
) -> Result<u32, ProtocolError> {
    let extra = zip317_opaque_payload_logical_actions(actions_count)?;
    actions_count
        .checked_add(extra)
        .ok_or(ProtocolError::InvalidOpaquePayloadBundle {
            reason: "ZIP 317 total logical action count overflowed u32",
        })
}

/// Computes the ZIP 317 conventional fee in zatoshis for a `ZKR1` registration bundle
/// of `actions_count` outputs (`1,690 B` fixed payload, `5` logical actions per key at
/// [`ZIP317_MARGINAL_FEE_ZAT`]).
pub fn zip317_registration_bundle_fee_zat(actions_count: u32) -> Result<u64, ProtocolError> {
    if actions_count == 0 {
        return Err(ProtocolError::InvalidBundleActionCount { actions_count: 0 });
    }
    let total_logical = zip317_opaque_payload_total_logical_actions(actions_count)?;
    Ok(u64::from(total_logical) * ZIP317_MARGINAL_FEE_ZAT)
}
