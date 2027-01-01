//! Verbose `getblock(hash, 2)` JSON decoding for NU9 Hinoki Ironwood JoinSplit (`(4, 1)`)
//! opaque output payloads (fixed `1,690` bytes per output: `1,658 B` compact Kemeleon
//! ciphertext + `32 B` discovery tag) and global `action_pos` tracking.

use serde_json::Value;

use crate::NodeError;

use super::classify::{extract_discoveries, extract_registrations};
use super::digest::ironwood_opaque_payload_digest;
use super::v7_joinsplit::{ParsedIronwoodBundle, parse_v7_ironwood_bundle};
use super::{
    IRONWOOD_BUNDLE_TYPE, IronwoodBlockPayloads, MAX_BLOCK_ACTIONS_DECODE,
    MAX_BLOCK_OPAQUE_PAYLOAD_BYTES_DECODE, MAX_BLOCK_TRANSACTIONS, OPAQUE_PAYLOAD_BUNDLE_VARIANT,
    RawBlockOpaquePayloads, RawOpaquePayloadAction,
};

/// Extracts raw non-coinbase NU9 Hinoki `IronwoodJoinSplit` (`(4, 1)`) opaque output payloads
/// from a verbose `getblock(hash, 2)` JSON object.
///
/// Validations and invariants:
/// - `height` fits in `u32`, `hash` is a 32-byte display-order hex hash, and
///   `previousblockhash` is present (or omitted only at `height == 0`, yielding `[0; 32]`);
/// - `tx` is a non-empty array of transaction objects bounded by [`MAX_BLOCK_TRANSACTIONS`];
/// - every transaction's consensus v7 `(4, 1)` `IronwoodJoinSplit` bundle is decoded from
///   `tx[i].hex` per `zakura-core/common` PR `#1456` (`1,690 B` per JoinSplit output in
///   JoinSplit-then-output order; per-JoinSplit nullifier pairing restarts at index `0`);
/// - retired non-Hinoki Variant `(4, 2)` bundles (in either `valuePoolDeltas` or `tx[i].hex`)
///   are rejected;
/// - `trees.ironwood.size` is required whenever the block contains any Ironwood outputs
///   (coinbase, pre-Hinoki Variant 0, or Hinoki Variant 1), and must be
///   `>= total_block_ironwood_outputs`;
/// - global `action_pos` advances by `1` per Ironwood note commitment entering the tree
///   (so `KeySwitch10x2` advances `action_pos` by `2`, matching its `2` outputs, not `10`);
/// - coinbase (`tx_index == 0`) outputs are skipped for PKI/Discovery indexing while still
///   advancing `action_pos`;
/// - Variant 1 block totals obey the forward-compatible DoS safety ceiling (`<= 4,096` outputs
///   and `<= 6,922,240` payload bytes).
///
/// Returned block hashes are converted from RPC display order into protocol byte order;
/// output fields use left-to-right wire byte order. Entries are emitted in ascending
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

    // Pass 1: parse each transaction's Ironwood bundle and count every Ironwood note
    // commitment entering the tree across the entire block (coinbase + Variant 0 + Variant 1)
    // to derive `block_start_pos = trees.ironwood.size - total_block_ironwood_outputs`.
    let mut parsed_txs = Vec::with_capacity(transactions.len());
    let mut total_block_ironwood_outputs: u64 = 0;

    for (tx_index, transaction_json) in transactions.iter().enumerate() {
        let parsed = decode_transaction_ironwood(transaction_json, tx_index)?;
        let tx_output_count = match &parsed {
            ParsedIronwoodBundle::None => 0,
            ParsedIronwoodBundle::VariantZero { action_count } => *action_count,
            ParsedIronwoodBundle::VariantOne { outputs, .. } => u64::try_from(outputs.len())
                .map_err(|_| NodeError::Block("Ironwood output count exceeds u64::MAX".into()))?,
        };
        total_block_ironwood_outputs = total_block_ironwood_outputs
            .checked_add(tx_output_count)
            .ok_or_else(|| NodeError::Block("block Ironwood output count overflow".into()))?;
        parsed_txs.push((tx_output_count, parsed));
    }

    let declared_tree_size = block_json
        .get("trees")
        .and_then(|trees| trees.get("ironwood"))
        .and_then(|iw| iw.get("size"))
        .and_then(Value::as_u64);

    let ironwood_tree_size = match declared_tree_size {
        Some(size) => size,
        None if total_block_ironwood_outputs == 0 => 0,
        None => {
            return Err(NodeError::Block(
                "verbose block JSON missing trees.ironwood.size for block with Ironwood outputs"
                    .into(),
            ));
        }
    };

    let mut cursor_pos = ironwood_tree_size
        .checked_sub(total_block_ironwood_outputs)
        .ok_or_else(|| {
            NodeError::Block(format!(
                "trees.ironwood.size ({ironwood_tree_size}) is smaller than block Ironwood output count ({total_block_ironwood_outputs})"
            ))
        })?;

    // Pass 2: walk every transaction in block order, advancing `cursor_pos` for all
    // Ironwood note commitments and emitting non-coinbase Variant 1 JoinSplit outputs.
    let mut actions = Vec::new();
    let mut total_payload_bytes = 0usize;

    for (tx_index_usize, (tx_output_count, parsed)) in parsed_txs.into_iter().enumerate() {
        if tx_index_usize == 0 {
            cursor_pos = cursor_pos.saturating_add(tx_output_count);
            continue;
        }

        let ParsedIronwoodBundle::VariantOne { outputs, .. } = parsed else {
            cursor_pos = cursor_pos.saturating_add(tx_output_count);
            continue;
        };

        let transaction_json = &transactions[tx_index_usize];
        if let Some(expected_digest_hex) = optional_bundle_digest_hex(transaction_json)? {
            let entry_slices: Vec<&[u8]> = outputs
                .iter()
                .map(|o| o.opaque_payload.as_slice())
                .collect();
            let computed = ironwood_opaque_payload_digest(&entry_slices)?;
            if expected_digest_hex != hex::encode(computed) {
                return Err(NodeError::Block(
                    "Ironwood opaque payload bundle digest mismatch".into(),
                ));
            }
        }

        let tx_index = u32::try_from(tx_index_usize)
            .map_err(|_| NodeError::Block("transaction index exceeds u32::MAX".into()))?;

        if actions.len().saturating_add(outputs.len()) > MAX_BLOCK_ACTIONS_DECODE {
            return Err(NodeError::Block(format!(
                "block Ironwood opaque payload output count exceeds limit {MAX_BLOCK_ACTIONS_DECODE}"
            )));
        }

        for (action_index_usize, decoded) in outputs.into_iter().enumerate() {
            total_payload_bytes = total_payload_bytes.saturating_add(decoded.opaque_payload.len());
            if total_payload_bytes > MAX_BLOCK_OPAQUE_PAYLOAD_BYTES_DECODE {
                return Err(NodeError::Block(format!(
                    "block Ironwood opaque payload bytes exceed limit {MAX_BLOCK_OPAQUE_PAYLOAD_BYTES_DECODE}"
                )));
            }
            let action_index = u32::try_from(action_index_usize)
                .map_err(|_| NodeError::Block("output index exceeds u32::MAX".into()))?;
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
/// and fixed `1,690`-byte non-`"ZKR1"` Payment Discovery entries (with global `action_pos`
/// and 148-byte compact output fields).
///
/// Structural and consensus violations (retired Variant 2, payload length != `1,690`,
/// unsupported JoinSplit shape, missing `trees.ironwood.size`, bad compact fields, or
/// mismatched optional opaque payload digest) fail the block with [`NodeError`].
/// Malformed `ZKR1` payloads (non-zero trailing 118-byte padding or FIPS 203 coefficient
/// `>= 3329`) are skipped per-entry and counted in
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

fn decode_transaction_ironwood(
    transaction_json: &Value,
    tx_index: usize,
) -> Result<ParsedIronwoodBundle, NodeError> {
    let declared_variant = value_pool_delta_variant(transaction_json)?;
    if let Some(variant) = declared_variant
        && variant != 0
        && variant != OPAQUE_PAYLOAD_BUNDLE_VARIANT
    {
        return Err(NodeError::Block(format!(
            "tx[{tx_index}] declares unsupported Ironwood bundleVariant {variant} (Hinoki requires variant {OPAQUE_PAYLOAD_BUNDLE_VARIANT})"
        )));
    }

    if let Some(raw_hex) = transaction_json.get("hex").and_then(Value::as_str) {
        let raw_bytes = hex::decode(raw_hex)?;
        let parsed = parse_v7_ironwood_bundle(&raw_bytes)?;
        match (&parsed, declared_variant) {
            (ParsedIronwoodBundle::VariantOne { .. }, Some(0)) => {
                return Err(NodeError::Block(format!(
                    "tx[{tx_index}] hex has Ironwood Variant 1 but valuePoolDeltas declares 0"
                )));
            }
            (ParsedIronwoodBundle::VariantZero { .. } | ParsedIronwoodBundle::None, Some(v))
                if v == OPAQUE_PAYLOAD_BUNDLE_VARIANT =>
            {
                return Err(NodeError::Block(format!(
                    "tx[{tx_index}] valuePoolDeltas declares Ironwood Variant 1 but hex has none"
                )));
            }
            _ => {}
        }
        if parsed != ParsedIronwoodBundle::None {
            return Ok(parsed);
        }
    }

    if declared_variant == Some(OPAQUE_PAYLOAD_BUNDLE_VARIANT) {
        return Err(NodeError::Block(format!(
            "tx[{tx_index}] declares Ironwood bundleVariant {OPAQUE_PAYLOAD_BUNDLE_VARIANT} without hex field"
        )));
    }

    // Fallback for lightweight pre-Hinoki Variant 0 verbose JSON without `hex`.
    if let Some(ironwood_bundle) = transaction_json.get("ironwood").filter(|v| !v.is_null()) {
        if let Some(raw_variant) = ironwood_bundle.get("bundleVariant").and_then(Value::as_u64)
            && raw_variant != 0
        {
            return Err(NodeError::Block(format!(
                "tx[{tx_index}] ironwood object declares bundleVariant {raw_variant} without v7 hex"
            )));
        }
        if let Some(actions) = ironwood_bundle.get("actions") {
            let arr = actions
                .as_array()
                .ok_or_else(|| NodeError::Block("Ironwood actions field is not an array".into()))?;
            if arr.iter().any(|a| a.get("opaquePayload").is_some()) {
                return Err(NodeError::Block(format!(
                    "tx[{tx_index}] contains retired per-Action opaquePayload JSON (Hinoki requires Variant 1 JoinSplit hex)"
                )));
            }
            let action_count = u64::try_from(arr.len())
                .map_err(|_| NodeError::Block("Ironwood action count exceeds u64::MAX".into()))?;
            if action_count > 0 {
                return Ok(ParsedIronwoodBundle::VariantZero { action_count });
            }
        }
    }

    Ok(ParsedIronwoodBundle::None)
}

fn value_pool_delta_variant(transaction_json: &Value) -> Result<Option<u64>, NodeError> {
    let Some(deltas) = transaction_json
        .get("valuePoolDeltas")
        .and_then(Value::as_array)
    else {
        return Ok(None);
    };
    for delta in deltas {
        if delta.get("bundleType").and_then(Value::as_u64) == Some(IRONWOOD_BUNDLE_TYPE) {
            let variant = delta
                .get("bundleVariant")
                .and_then(Value::as_u64)
                .ok_or_else(|| {
                    NodeError::Block(
                        "Ironwood valuePoolDeltas entry missing integer bundleVariant".into(),
                    )
                })?;
            return Ok(Some(variant));
        }
    }
    Ok(None)
}

fn optional_bundle_digest_hex(transaction_json: &Value) -> Result<Option<&str>, NodeError> {
    const DIGEST_FIELDS: [&str; 2] = [
        "ironwood_opaque_payload_digest",
        "ironwood_opaque_payloads_digest",
    ];
    let containers = [
        Some(transaction_json),
        transaction_json.get("ironwood").filter(|v| v.is_object()),
    ];
    let mut resolved: Option<(&str, &str)> = None;
    for container in containers.into_iter().flatten() {
        for field in DIGEST_FIELDS {
            let Some(value) = container.get(field) else {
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
    }
    Ok(resolved.map(|(_, hex_str)| hex_str))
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
