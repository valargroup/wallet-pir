//! Verbose `getblock(hash, 2)` JSON decoding for live `zakurad` PR `#3098` NU9 Opaque Action
//! Payloads for Ironwood (Variant `(4, 2)` bundles, fixed `1,600` bytes per action) and global
//! `action_pos` tracking.

use serde_json::Value;

use crate::NodeError;

use super::classify::{extract_discoveries, extract_registrations};
use super::digest::ironwood_opaque_payload_digest;
use super::{
    COMPACT_CIPHERTEXT_PREFIX_BYTES, FULL_ENC_CIPHERTEXT_BYTES, IRONWOOD_BUNDLE_TYPE,
    IronwoodBlockPayloads, MAX_BLOCK_ACTIONS_DECODE, MAX_BLOCK_OPAQUE_PAYLOAD_BYTES_DECODE,
    MAX_BLOCK_TRANSACTIONS, OPAQUE_PAYLOAD_BUNDLE_VARIANT, OPAQUE_PAYLOAD_LEN,
    RawBlockOpaquePayloads, RawOpaquePayloadAction,
};

/// Decoded per-action compact fields and opaque payload bytes for one Variant 2 bundle.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DecodedVariantTwoAction {
    /// Action input nullifier (32 bytes).
    pub nullifier: [u8; 32],
    /// Extracted note commitment `cmx` (32 bytes).
    pub cmx: [u8; 32],
    /// Ephemeral public key `ephemeralKey` (32 bytes).
    pub ephemeral_key: [u8; 32],
    /// Compact `encCiphertext[0..52]` prefix (52 bytes).
    pub enc_ciphertext_prefix: [u8; COMPACT_CIPHERTEXT_PREFIX_BYTES],
    /// Raw `opaquePayload` bytes (fixed `1,600` bytes).
    pub opaque_payload: Vec<u8>,
}

/// Extracts raw non-coinbase NU9 Opaque Action Payloads for Ironwood (Variant 2) entries
/// from a live `zakurad` PR `#3098` verbose `getblock(hash, 2)` JSON object.
///
/// Validations and invariants:
/// - `height` fits in `u32`, `hash` is a 32-byte display-order hex hash, and
///   `previousblockhash` is present (or omitted only at `height == 0`, yielding `[0; 32]`);
/// - `tx` is a non-empty array of transaction objects bounded by [`MAX_BLOCK_TRANSACTIONS`];
/// - `trees.ironwood.size` is required whenever the block contains any Ironwood action
///   (coinbase, Variant 0, or Variant 2), and must be `>= total_block_ironwood_actions`;
/// - global `action_pos` advances across every Ironwood action in the block (including
///   coinbase and Variant 0);
/// - coinbase (`tx_index == 0`) actions are skipped for PKI/Discovery indexing while still
///   advancing `action_pos` (even when consensus accepts an ordinary Variant 2 coinbase);
/// - every non-coinbase Variant 2 bundle passes [`decode_variant_two_bundle`];
/// - Variant 2 block totals obey the forward-compatible DoS safety ceiling (`<= 4,096` actions
///   and `<= 6,553,600` payload bytes), and unknown future `bundleVariant` values (e.g. `3`) are
///   skipped cleanly while advancing `action_pos`.
///
/// Returned block hashes are converted from RPC display order into protocol byte order;
/// action fields use left-to-right wire byte order. Entries are emitted in ascending
/// `(tx_index, action_index)` order.
pub fn extract_raw_opaque_payloads(
    block_json: &Value,
) -> Result<RawBlockOpaquePayloads, NodeError> {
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

    // Pass 1: count all Ironwood actions across the entire block (coinbase + v0 + v2)
    // to derive `block_start_pos = trees.ironwood.size - total_block_ironwood_actions`.
    let mut total_block_ironwood_actions: u64 = 0;
    for transaction_json in transactions {
        total_block_ironwood_actions = total_block_ironwood_actions
            .checked_add(transaction_ironwood_action_count(transaction_json)?)
            .ok_or_else(|| NodeError::Block("block Ironwood action count overflow".into()))?;
    }

    let declared_tree_size = block_json
        .get("trees")
        .and_then(|trees| trees.get("ironwood"))
        .and_then(|iw| iw.get("size"))
        .and_then(Value::as_u64);

    let ironwood_tree_size = match declared_tree_size {
        Some(size) => size,
        None if total_block_ironwood_actions == 0 => 0,
        None => {
            return Err(NodeError::Block(
                "verbose block JSON missing trees.ironwood.size for block with Ironwood actions"
                    .into(),
            ));
        }
    };

    let mut cursor_pos = ironwood_tree_size
        .checked_sub(total_block_ironwood_actions)
        .ok_or_else(|| {
            NodeError::Block(format!(
                "trees.ironwood.size ({ironwood_tree_size}) is smaller than block Ironwood action count ({total_block_ironwood_actions})"
            ))
        })?;

    // Pass 2: walk every transaction in block order, advancing `cursor_pos` for all
    // Ironwood actions and decoding Variant 2 opaque-payload bundles.
    let mut actions = Vec::new();
    let mut total_payload_bytes = 0usize;

    for (tx_index_usize, transaction_json) in transactions.iter().enumerate() {
        let tx_action_count = transaction_ironwood_action_count(transaction_json)?;
        let ironwood_bundle = transaction_json.get("ironwood").filter(|v| !v.is_null());
        let is_variant_two = is_variant_two_tx(transaction_json, ironwood_bundle);

        if tx_index_usize == 0 {
            cursor_pos = cursor_pos.saturating_add(tx_action_count);
            continue;
        }

        if !is_variant_two {
            cursor_pos = cursor_pos.saturating_add(tx_action_count);
            continue;
        }

        let ironwood_bundle = ironwood_bundle.ok_or_else(|| {
            NodeError::Block(format!(
                "tx[{tx_index_usize}] declares Ironwood bundleVariant 2 without ironwood object"
            ))
        })?;
        let tx_index = u32::try_from(tx_index_usize)
            .map_err(|_| NodeError::Block("transaction index exceeds u32::MAX".into()))?;
        let decoded_actions = decode_variant_two_bundle(transaction_json, ironwood_bundle)?;

        if actions.len().saturating_add(decoded_actions.len()) > MAX_BLOCK_ACTIONS_DECODE {
            return Err(NodeError::Block(format!(
                "block Ironwood opaque payload action count exceeds limit {MAX_BLOCK_ACTIONS_DECODE}"
            )));
        }
        for (action_index_usize, decoded) in decoded_actions.into_iter().enumerate() {
            total_payload_bytes = total_payload_bytes.saturating_add(decoded.opaque_payload.len());
            if total_payload_bytes > MAX_BLOCK_OPAQUE_PAYLOAD_BYTES_DECODE {
                return Err(NodeError::Block(format!(
                    "block Ironwood opaque payload bytes exceed limit {MAX_BLOCK_OPAQUE_PAYLOAD_BYTES_DECODE}"
                )));
            }
            let action_index = u32::try_from(action_index_usize)
                .map_err(|_| NodeError::Block("action index exceeds u32::MAX".into()))?;
            let action_pos = cursor_pos;
            cursor_pos = cursor_pos
                .checked_add(1)
                .ok_or_else(|| NodeError::Block("Ironwood action_pos overflow".into()))?;
            actions.push(RawOpaquePayloadAction {
                height,
                tx_index,
                action_index,
                action_pos,
                nullifier: decoded.nullifier,
                cmx: decoded.cmx,
                ephemeral_key: decoded.ephemeral_key,
                enc_ciphertext_prefix: decoded.enc_ciphertext_prefix,
                opaque_payload: decoded.opaque_payload,
            });
        }
    }

    debug_assert_eq!(cursor_pos, ironwood_tree_size);

    Ok(RawBlockOpaquePayloads {
        height,
        block_hash,
        prev_block_hash,
        ironwood_tree_size,
        actions,
    })
}

/// Decodes a verbose `getblock(hash, 2)` JSON object into typed `ZKR1` PKI registrations
/// and fixed 1,600-byte non-`"ZKR1"` Payment Discovery entries (with global `action_pos`
/// and 148-byte compact action fields).
///
/// Structural and consensus violations (payload length != 1,600,
/// missing `trees.ironwood.size`, bad compact fields, or mismatched optional opaque payload
/// digest) fail the block with [`NodeError`]. Consensus-valid coinbase Variant 2 actions are
/// skipped while advancing `action_pos`. Malformed `ZKR1` payloads (non-zero trailing
/// 28-byte padding or FIPS 203 coefficient `>= 3329`) are skipped per-entry and counted in
/// [`IronwoodBlockPayloads::malformed_registrations`] without aborting the block, and are
/// not indexed as discovery entries.
pub fn decode_verbose_block(block_json: &Value) -> Result<IronwoodBlockPayloads, NodeError> {
    let raw_block = extract_raw_opaque_payloads(block_json)?;
    let (registrations, malformed_registrations) = extract_registrations(&raw_block.actions);
    let discoveries = extract_discoveries(&raw_block.actions);
    Ok(IronwoodBlockPayloads {
        height: raw_block.height,
        block_hash: raw_block.block_hash,
        prev_block_hash: raw_block.prev_block_hash,
        ironwood_tree_size: raw_block.ironwood_tree_size,
        registrations,
        discoveries,
        malformed_registrations,
    })
}

/// Decodes and validates a single transaction's live `zakurad` PR `#3098` Ironwood Variant 2
/// bundle JSON (`ironwood.actions[i].opaquePayload` plus compact fields).
///
/// Enforces:
/// - Variant 2 (`valuePoolDeltas` entry for `bundleType == 4` or `ironwood.bundleVariant` equals
///   `2` when present);
/// - `1 <= actions.len() <= 330`;
/// - every `ironwood.actions[i]` carries a valid hex `opaquePayload` of fixed byte length
///   `1,600` (`OPAQUE_PAYLOAD_LEN`);
/// - every action carries valid `nullifier` (32 B), `cmx` (32 B), `ephemeralKey` (32 B), and
///   `encCiphertext` (580 B, slicing `[0..52]`);
/// - if the bundle JSON also includes `ironwood_opaque_payload_digest` or
///   `ironwood_opaque_payloads_digest`, it matches [`ironwood_opaque_payload_digest`]
///   (`ZTxIdIrnPaylLeaf` / `ZTxIdIrnPaylList`, without a length prefix).
pub fn decode_variant_two_bundle(
    transaction_json: &Value,
    ironwood_bundle: &Value,
) -> Result<Vec<DecodedVariantTwoAction>, NodeError> {
    if !ironwood_bundle.is_object() {
        return Err(NodeError::Block(
            "Ironwood bundle JSON must be an object".into(),
        ));
    }

    if let Some(variant) = value_pool_delta_variant(transaction_json)
        && variant != OPAQUE_PAYLOAD_BUNDLE_VARIANT
    {
        return Err(NodeError::Block(format!(
            "Ironwood valuePoolDeltas reports bundleVariant {variant} (expected {OPAQUE_PAYLOAD_BUNDLE_VARIANT})"
        )));
    }
    if let Some(raw_variant) = ironwood_bundle.get("bundleVariant") {
        let variant = raw_variant.as_u64().ok_or_else(|| {
            NodeError::Block("Ironwood bundleVariant field is not an integer".into())
        })?;
        if variant != OPAQUE_PAYLOAD_BUNDLE_VARIANT {
            return Err(NodeError::Block(format!(
                "unsupported Ironwood opaque payload bundleVariant {variant} (expected {OPAQUE_PAYLOAD_BUNDLE_VARIANT})"
            )));
        }
    }

    let raw_actions = ironwood_bundle
        .get("actions")
        .and_then(Value::as_array)
        .ok_or_else(|| {
            NodeError::Block("Ironwood opaque payload bundle missing actions array".into())
        })?;
    if raw_actions.is_empty() || raw_actions.len() > MAX_BLOCK_ACTIONS_DECODE {
        return Err(NodeError::Block(format!(
            "Ironwood actions count {} outside 1..={MAX_BLOCK_ACTIONS_DECODE}",
            raw_actions.len()
        )));
    }

    let mut decoded_actions = Vec::with_capacity(raw_actions.len());

    for (action_index, action_json) in raw_actions.iter().enumerate() {
        if !action_json.is_object() {
            return Err(NodeError::Block(format!(
                "Ironwood actions[{action_index}] is not an object"
            )));
        }
        let payload_hex = action_json
            .get("opaquePayload")
            .and_then(Value::as_str)
            .ok_or_else(|| {
                NodeError::Block(format!(
                    "Ironwood actions[{action_index}] missing opaquePayload hex string"
                ))
            })?;
        let opaque_payload = hex::decode(payload_hex)?;
        if opaque_payload.len() != OPAQUE_PAYLOAD_LEN {
            return Err(NodeError::Block(format!(
                "Ironwood actions[{action_index}] opaquePayload length {} != {OPAQUE_PAYLOAD_LEN}",
                opaque_payload.len()
            )));
        }

        let nullifier = decode_hex_fixed::<32>(action_json, "nullifier", action_index)?;
        let cmx = decode_hex_fixed::<32>(action_json, "cmx", action_index)?;
        let ephemeral_key = decode_hex_fixed::<32>(action_json, "ephemeralKey", action_index)?;
        let enc_ciphertext = decode_hex_field(action_json, "encCiphertext", action_index)?;
        if enc_ciphertext.len() != FULL_ENC_CIPHERTEXT_BYTES {
            return Err(NodeError::Block(format!(
                "Ironwood actions[{action_index}] encCiphertext length {} != {FULL_ENC_CIPHERTEXT_BYTES}",
                enc_ciphertext.len()
            )));
        }
        let mut enc_ciphertext_prefix = [0u8; COMPACT_CIPHERTEXT_PREFIX_BYTES];
        enc_ciphertext_prefix.copy_from_slice(&enc_ciphertext[..COMPACT_CIPHERTEXT_PREFIX_BYTES]);

        decoded_actions.push(DecodedVariantTwoAction {
            nullifier,
            cmx,
            ephemeral_key,
            enc_ciphertext_prefix,
            opaque_payload,
        });
    }

    if let Some(expected_digest_hex) = optional_bundle_digest_hex(ironwood_bundle)? {
        let entry_slices: Vec<&[u8]> = decoded_actions
            .iter()
            .map(|a| a.opaque_payload.as_slice())
            .collect();
        let computed = ironwood_opaque_payload_digest(&entry_slices)?;
        if expected_digest_hex != hex::encode(computed) {
            return Err(NodeError::Block(
                "Ironwood opaque payload bundle digest mismatch".into(),
            ));
        }
    }

    Ok(decoded_actions)
}

fn transaction_ironwood_action_count(transaction_json: &Value) -> Result<u64, NodeError> {
    let Some(ironwood_bundle) = transaction_json.get("ironwood").filter(|v| !v.is_null()) else {
        return Ok(0);
    };
    let Some(actions) = ironwood_bundle.get("actions") else {
        return Ok(0);
    };
    let arr = actions
        .as_array()
        .ok_or_else(|| NodeError::Block("Ironwood actions field is not an array".into()))?;
    u64::try_from(arr.len())
        .map_err(|_| NodeError::Block("Ironwood action count exceeds u64::MAX".into()))
}

fn value_pool_delta_variant(transaction_json: &Value) -> Option<u64> {
    transaction_json
        .get("valuePoolDeltas")
        .and_then(Value::as_array)
        .and_then(|deltas| {
            deltas.iter().find_map(|delta| {
                (delta.get("bundleType").and_then(Value::as_u64) == Some(IRONWOOD_BUNDLE_TYPE))
                    .then(|| delta.get("bundleVariant").and_then(Value::as_u64))
                    .flatten()
            })
        })
}

fn is_variant_two_tx(transaction_json: &Value, ironwood_bundle: Option<&Value>) -> bool {
    if let Some(variant) = value_pool_delta_variant(transaction_json) {
        return variant == OPAQUE_PAYLOAD_BUNDLE_VARIANT;
    }
    let Some(bundle) = ironwood_bundle else {
        return false;
    };
    if let Some(variant) = bundle.get("bundleVariant").and_then(Value::as_u64) {
        return variant == OPAQUE_PAYLOAD_BUNDLE_VARIANT;
    }
    bundle
        .get("actions")
        .and_then(Value::as_array)
        .is_some_and(|actions| actions.iter().any(|a| a.get("opaquePayload").is_some()))
}

fn optional_bundle_digest_hex(ironwood_bundle: &Value) -> Result<Option<&str>, NodeError> {
    const DIGEST_FIELDS: [&str; 2] = [
        "ironwood_opaque_payload_digest",
        "ironwood_opaque_payloads_digest",
    ];
    let mut resolved: Option<(&str, &str)> = None;
    for field in DIGEST_FIELDS {
        let Some(value) = ironwood_bundle.get(field) else {
            continue;
        };
        if value.is_null() {
            return Err(NodeError::Block(format!(
                "Ironwood opaque payload bundle {field} is null"
            )));
        }
        let digest_hex = value.as_str().ok_or_else(|| {
            NodeError::Block(format!(
                "Ironwood opaque payload bundle {field} is not a hex string"
            ))
        })?;
        if let Some((prev_field, prev_hex)) = resolved
            && prev_hex != digest_hex
        {
            return Err(NodeError::Block(format!(
                "Ironwood {prev_field} disagrees with {field}"
            )));
        }
        resolved = Some((field, digest_hex));
    }
    Ok(resolved.map(|(_, hex_str)| hex_str))
}

fn decode_hex_field(
    obj: &Value,
    field: &'static str,
    action_index: usize,
) -> Result<Vec<u8>, NodeError> {
    let raw = obj.get(field).and_then(Value::as_str).ok_or_else(|| {
        NodeError::Block(format!(
            "Ironwood actions[{action_index}] missing hex field {field}"
        ))
    })?;
    Ok(hex::decode(raw)?)
}

fn decode_hex_fixed<const N: usize>(
    obj: &Value,
    field: &'static str,
    action_index: usize,
) -> Result<[u8; N], NodeError> {
    let bytes = decode_hex_field(obj, field, action_index)?;
    bytes.try_into().map_err(|_| {
        NodeError::Block(format!(
            "Ironwood actions[{action_index}] field {field} must be {N} bytes"
        ))
    })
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
