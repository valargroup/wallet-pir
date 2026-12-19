//! Verbose `getblock(hash, 2)` JSON decoding for NU9 Opaque Action Payloads for Ironwood
//! (Variant 2 bundles).

use serde_json::Value;

use crate::NodeError;

use super::classify::{extract_discoveries, extract_registrations};
use super::digest::ironwood_opaque_payload_digest;
use super::{
    IronwoodBlockPayloads, MAX_BLOCK_ACTIONS, MAX_BLOCK_OPAQUE_PAYLOAD_BYTES,
    MAX_BLOCK_TRANSACTIONS, MAX_OPAQUE_PAYLOAD_LEN, MIN_OPAQUE_PAYLOAD_LEN,
    OPAQUE_PAYLOAD_BUNDLE_VARIANT, RawBlockOpaquePayloads, RawOpaquePayloadAction,
};

/// Extracts raw non-coinbase NU9 Opaque Action Payloads for Ironwood (Variant 2) entries
/// from a verbose `getblock(hash, 2)` JSON object.
///
/// Validations and invariants:
/// - `height` fits in `u32`, `hash` is a 32-byte display-order hex hash, and
///   `previousblockhash` is present (or omitted only at `height == 0`, yielding `[0; 32]`);
/// - `tx` is a non-empty array of transaction objects bounded by [`MAX_BLOCK_TRANSACTIONS`];
/// - coinbase (`tx_index == 0`) carries no opaque payload fields (any opaque payload field
///   on coinbase fails the block with [`NodeError::Block`]);
/// - every non-coinbase Variant 2 bundle passes [`decode_variant_two_bundle`];
/// - block totals obey ZIP 218 (`<= 330` opaque payload actions and `<= 675,840` payload bytes).
///
/// Returned hashes are converted from RPC display order into protocol byte order, and
/// entries are emitted in ascending `(tx_index, action_index)` order.
pub fn extract_raw_opaque_payloads(block_json: &Value) -> Result<RawBlockOpaquePayloads, NodeError> {
    let height_raw = block_json
        .get("height")
        .and_then(Value::as_u64)
        .ok_or_else(|| NodeError::Block("verbose block JSON missing integer height".into()))?;
    let height = u32::try_from(height_raw)
        .map_err(|_| NodeError::Block("block height exceeds u32::MAX".into()))?;
    let block_hash = parse_block_hash_field(block_json, "hash", false)?;
    let prev_block_hash = parse_block_hash_field(block_json, "previousblockhash", height == 0)?;

    let transactions = block_json
        .get("tx")
        .and_then(Value::as_array)
        .ok_or_else(|| NodeError::Block("verbose block JSON missing tx array".into()))?;
    if transactions.is_empty() || !transactions.iter().all(Value::is_object) {
        return Err(NodeError::Block(
            "verbose block JSON must contain non-empty transaction objects".into(),
        ));
    }
    if transactions.len() > MAX_BLOCK_TRANSACTIONS {
        return Err(NodeError::Block(format!(
            "block transaction count {} exceeds limit {MAX_BLOCK_TRANSACTIONS}",
            transactions.len()
        )));
    }

    let mut actions = Vec::new();
    let mut total_payload_bytes = 0usize;

    for (tx_index_usize, transaction_json) in transactions.iter().enumerate() {
        let Some(ironwood_bundle) = transaction_json.get("ironwood") else {
            continue;
        };
        if ironwood_bundle.is_null() {
            continue;
        }
        if tx_index_usize == 0 {
            if has_opaque_payload_fields(ironwood_bundle) {
                return Err(NodeError::Block(
                    "coinbase transaction cannot carry an Ironwood opaque payload bundle".into(),
                ));
            }
            continue;
        }
        if !has_opaque_payload_fields(ironwood_bundle) {
            continue;
        }

        let tx_index = u32::try_from(tx_index_usize)
            .map_err(|_| NodeError::Block("transaction index exceeds u32::MAX".into()))?;
        let payload_entries = decode_variant_two_bundle(ironwood_bundle)?;

        if actions.len().saturating_add(payload_entries.len()) > MAX_BLOCK_ACTIONS {
            return Err(NodeError::Block(format!(
                "block Ironwood opaque payload action count exceeds limit {MAX_BLOCK_ACTIONS}"
            )));
        }
        for (action_index_usize, opaque_payload) in payload_entries.into_iter().enumerate() {
            total_payload_bytes = total_payload_bytes.saturating_add(opaque_payload.len());
            if total_payload_bytes > MAX_BLOCK_OPAQUE_PAYLOAD_BYTES {
                return Err(NodeError::Block(format!(
                    "block Ironwood opaque payload bytes exceed limit {MAX_BLOCK_OPAQUE_PAYLOAD_BYTES}"
                )));
            }
            let action_index = u32::try_from(action_index_usize)
                .map_err(|_| NodeError::Block("action index exceeds u32::MAX".into()))?;
            actions.push(RawOpaquePayloadAction {
                height,
                tx_index,
                action_index,
                opaque_payload,
            });
        }
    }

    Ok(RawBlockOpaquePayloads {
        height,
        block_hash,
        prev_block_hash,
        actions,
    })
}

/// Decodes a verbose `getblock(hash, 2)` JSON object into typed `ZKR1` PKI registrations
/// and prefix-free Payment Discovery entries.
///
/// Structural and consensus violations (coinbase opaque payload, out-of-range
/// `opaquePayloadLen`, `vOpaquePayloads.len() != nActions`, malformed hex, or mismatched
/// opaque payload digest) fail the block with [`NodeError`]. Malformed `ZKR1` payloads
/// (wrong length or FIPS 203 coefficient `>= 3329`) are skipped per-entry and counted in
/// [`IronwoodBlockPayloads::malformed_registrations`] without aborting the block.
pub fn decode_verbose_block(block_json: &Value) -> Result<IronwoodBlockPayloads, NodeError> {
    let raw_block = extract_raw_opaque_payloads(block_json)?;
    let (registrations, malformed_registrations) = extract_registrations(&raw_block.actions);
    let discoveries = extract_discoveries(&raw_block.actions);
    Ok(IronwoodBlockPayloads {
        height: raw_block.height,
        block_hash: raw_block.block_hash,
        prev_block_hash: raw_block.prev_block_hash,
        registrations,
        discoveries,
        malformed_registrations,
    })
}

/// Decodes and validates a single transaction's NU9 Ironwood Variant 2 opaque payload bundle JSON.
///
/// Accepts canonical `Opaque Action Payloads for Ironwood` field names (`opaquePayloadLen`,
/// `vOpaquePayloads`, `ironwood_opaque_payload_digest` / `ironwood_opaque_payloads_digest`)
/// as well as legacy aliases (`deliveryLen`, `vDelivery`, `ironwood_delivery_digest`) for
/// node RPC backwards compatibility. If both canonical and legacy fields are present on the
/// same bundle, they must agree or decoding fails closed.
///
/// Enforces:
/// - `bundleVariant == 2` ([`OPAQUE_PAYLOAD_BUNDLE_VARIANT`]);
/// - `1 <= opaquePayloadLen <= 2048` ([`MIN_OPAQUE_PAYLOAD_LEN`]..=[`MAX_OPAQUE_PAYLOAD_LEN`]);
/// - `1 <= nActions <= 330` and `vOpaquePayloads.len() == nActions` (where `nActions` comes from
///   `actions.len()`, `nActions`, or both in agreement);
/// - every `vOpaquePayloads[i]` is valid hex of exact byte length `opaquePayloadLen`;
/// - the bundle's opaque payload digest matches [`ironwood_opaque_payload_digest`] over the
///   decoded vector.
///
/// Returns the ordered opaque payload byte vectors, or [`NodeError::Block`] / [`NodeError::Hex`]
/// if any validation fails.
pub fn decode_variant_two_bundle(ironwood_bundle: &Value) -> Result<Vec<Vec<u8>>, NodeError> {
    if !ironwood_bundle.is_object() {
        return Err(NodeError::Block(
            "Ironwood bundle JSON must be an object".into(),
        ));
    }
    let bundle_variant = ironwood_bundle
        .get("bundleVariant")
        .and_then(Value::as_u64)
        .ok_or_else(|| {
            NodeError::Block("Ironwood opaque payload bundle missing bundleVariant".into())
        })?;
    if bundle_variant != OPAQUE_PAYLOAD_BUNDLE_VARIANT {
        return Err(NodeError::Block(format!(
            "unsupported Ironwood opaque payload bundleVariant {bundle_variant} (expected {OPAQUE_PAYLOAD_BUNDLE_VARIANT})"
        )));
    }

    let opaque_payload_len = bundle_opaque_payload_len(ironwood_bundle)?;
    if !(MIN_OPAQUE_PAYLOAD_LEN..=MAX_OPAQUE_PAYLOAD_LEN).contains(&opaque_payload_len) {
        return Err(NodeError::Block(format!(
            "Ironwood opaquePayloadLen {opaque_payload_len} outside {MIN_OPAQUE_PAYLOAD_LEN}..={MAX_OPAQUE_PAYLOAD_LEN}"
        )));
    }

    let action_count = bundle_action_count(ironwood_bundle)?;
    let raw_payload_entries = bundle_opaque_payloads(ironwood_bundle)?;
    if action_count == 0
        || action_count > MAX_BLOCK_ACTIONS
        || raw_payload_entries.len() != action_count
    {
        return Err(NodeError::Block(format!(
            "Ironwood vOpaquePayloads length {} does not match valid nActions {}",
            raw_payload_entries.len(),
            action_count
        )));
    }

    let mut decoded_entries = Vec::with_capacity(action_count);
    for (entry_index, entry_value) in raw_payload_entries.iter().enumerate() {
        let hex_entry = entry_value.as_str().ok_or_else(|| {
            NodeError::Block(format!(
                "Ironwood vOpaquePayloads[{entry_index}] is not a hex string"
            ))
        })?;
        if hex_entry.len() != opaque_payload_len * 2 {
            return Err(NodeError::Block(format!(
                "Ironwood vOpaquePayloads[{entry_index}] hex length {} does not match opaquePayloadLen {opaque_payload_len}",
                hex_entry.len()
            )));
        }
        decoded_entries.push(hex::decode(hex_entry)?);
    }

    let expected_digest_hex = bundle_opaque_payload_digest_hex(ironwood_bundle)?;
    let entry_slices: Vec<&[u8]> = decoded_entries.iter().map(Vec::as_slice).collect();
    let computed_digest = ironwood_opaque_payload_digest(opaque_payload_len, &entry_slices)?;
    if expected_digest_hex != hex::encode(computed_digest) {
        return Err(NodeError::Block(
            "Ironwood opaque payload bundle digest mismatch".into(),
        ));
    }

    Ok(decoded_entries)
}

fn bundle_opaque_payload_len(ironwood_bundle: &Value) -> Result<usize, NodeError> {
    let parse_len = |field: &str, value: &Value| -> Result<usize, NodeError> {
        value
            .as_u64()
            .and_then(|raw| usize::try_from(raw).ok())
            .ok_or_else(|| NodeError::Block(format!("Ironwood {field} is not a valid integer")))
    };

    match (
        ironwood_bundle.get("opaquePayloadLen"),
        ironwood_bundle.get("deliveryLen"),
    ) {
        (Some(canonical), Some(legacy)) => {
            let canonical_len = parse_len("opaquePayloadLen", canonical)?;
            let legacy_len = parse_len("deliveryLen", legacy)?;
            if canonical_len != legacy_len {
                return Err(NodeError::Block(format!(
                    "Ironwood opaquePayloadLen ({canonical_len}) disagrees with deliveryLen ({legacy_len})"
                )));
            }
            Ok(canonical_len)
        }
        (Some(canonical), None) => parse_len("opaquePayloadLen", canonical),
        (None, Some(legacy)) => parse_len("deliveryLen", legacy),
        (None, None) => Err(NodeError::Block(
            "Ironwood opaque payload bundle missing opaquePayloadLen".into(),
        )),
    }
}

fn bundle_opaque_payloads(ironwood_bundle: &Value) -> Result<&Vec<Value>, NodeError> {
    match (
        ironwood_bundle.get("vOpaquePayloads"),
        ironwood_bundle.get("vDelivery"),
    ) {
        (Some(canonical), Some(legacy)) => {
            let canonical_arr = canonical.as_array().ok_or_else(|| {
                NodeError::Block("Ironwood vOpaquePayloads field is not an array".into())
            })?;
            let legacy_arr = legacy.as_array().ok_or_else(|| {
                NodeError::Block("Ironwood vDelivery field is not an array".into())
            })?;
            if canonical_arr != legacy_arr {
                return Err(NodeError::Block(
                    "Ironwood vOpaquePayloads disagrees with legacy vDelivery".into(),
                ));
            }
            Ok(canonical_arr)
        }
        (Some(canonical), None) => canonical.as_array().ok_or_else(|| {
            NodeError::Block("Ironwood vOpaquePayloads field is not an array".into())
        }),
        (None, Some(legacy)) => legacy
            .as_array()
            .ok_or_else(|| NodeError::Block("Ironwood vDelivery field is not an array".into())),
        (None, None) => Err(NodeError::Block(
            "Ironwood opaque payload bundle missing vOpaquePayloads array".into(),
        )),
    }
}

fn bundle_opaque_payload_digest_hex(ironwood_bundle: &Value) -> Result<&str, NodeError> {
    const DIGEST_FIELDS: [&str; 3] = [
        "ironwood_opaque_payload_digest",
        "ironwood_opaque_payloads_digest",
        "ironwood_delivery_digest",
    ];

    let mut resolved: Option<(&str, &str)> = None;
    for field in DIGEST_FIELDS {
        let Some(value) = ironwood_bundle.get(field) else {
            continue;
        };
        let digest_hex = value.as_str().ok_or_else(|| {
            NodeError::Block(format!(
                "Ironwood opaque payload bundle {field} is not a hex string"
            ))
        })?;
        if let Some((prev_field, prev_hex)) = resolved {
            if prev_hex != digest_hex {
                return Err(NodeError::Block(format!(
                    "Ironwood {prev_field} disagrees with {field}"
                )));
            }
        } else {
            resolved = Some((field, digest_hex));
        }
    }

    resolved.map(|(_, hex_str)| hex_str).ok_or_else(|| {
        NodeError::Block(
            "Ironwood opaque payload bundle missing ironwood_opaque_payload_digest".into(),
        )
    })
}

fn bundle_action_count(ironwood_bundle: &Value) -> Result<usize, NodeError> {
    match (
        ironwood_bundle.get("actions"),
        ironwood_bundle.get("nActions"),
    ) {
        (Some(actions), Some(declared)) => {
            let actions_len = actions
                .as_array()
                .ok_or_else(|| NodeError::Block("Ironwood actions field is not an array".into()))?
                .len();
            let declared_len = declared
                .as_u64()
                .and_then(|value| usize::try_from(value).ok())
                .ok_or_else(|| {
                    NodeError::Block("Ironwood nActions field is not an integer".into())
                })?;
            if actions_len != declared_len {
                return Err(NodeError::Block(format!(
                    "Ironwood actions.len() ({actions_len}) disagrees with nActions ({declared_len})"
                )));
            }
            Ok(actions_len)
        }
        (Some(actions), None) => Ok(actions
            .as_array()
            .ok_or_else(|| NodeError::Block("Ironwood actions field is not an array".into()))?
            .len()),
        (None, Some(declared)) => declared
            .as_u64()
            .and_then(|value| usize::try_from(value).ok())
            .ok_or_else(|| NodeError::Block("Ironwood nActions field is not an integer".into())),
        (None, None) => Err(NodeError::Block(
            "Ironwood opaque payload bundle missing actions / nActions".into(),
        )),
    }
}

fn has_opaque_payload_fields(ironwood_bundle: &Value) -> bool {
    [
        "vOpaquePayloads",
        "opaquePayloadLen",
        "ironwood_opaque_payload_digest",
        "ironwood_opaque_payloads_digest",
        "vDelivery",
        "deliveryLen",
        "ironwood_delivery_digest",
    ]
    .iter()
    .any(|field| ironwood_bundle.get(*field).is_some())
        || ironwood_bundle
            .get("bundleVariant")
            .is_some_and(|variant| variant.as_u64() != Some(0))
}

fn parse_block_hash_field(
    block_json: &Value,
    field: &'static str,
    allow_missing_zero: bool,
) -> Result<[u8; 32], NodeError> {
    let Some(display_hex) = block_json.get(field).and_then(Value::as_str) else {
        if allow_missing_zero {
            return Ok([0u8; 32]);
        }
        return Err(NodeError::Block(format!(
            "verbose block JSON missing {field}"
        )));
    };
    crate::hash::parse_display(display_hex)
}
