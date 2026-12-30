//! Verbose `getblock(hash, 2)` JSON and raw v7 wire decoding for NU9 Ironwood
//! Hinoki `IronwoodJoinSplit` and Variant `(4, 2)` opaque payload bundles (fixed `1,952` bytes
//! per output/action) with global `action_pos` tracking.

use serde_json::Value;
use zcash_transaction_wire::TransactionView;

use crate::NodeError;

use super::classify::{extract_discoveries, extract_registrations};
use super::digest::ironwood_opaque_payload_digest;
use super::{
    COMPACT_CIPHERTEXT_PREFIX_BYTES, FULL_ENC_CIPHERTEXT_BYTES, IRONWOOD_BUNDLE_TYPE,
    IronwoodBlockPayloads, MAX_BLOCK_ACTIONS_DECODE, MAX_BLOCK_OPAQUE_PAYLOAD_BYTES_DECODE,
    MAX_BLOCK_TRANSACTIONS, OPAQUE_PAYLOAD_BUNDLE_VARIANT, OPAQUE_PAYLOAD_LEN,
    RawBlockOpaquePayloads, RawOpaquePayloadAction,
};

/// Decoded per-action compact fields and opaque payload bytes for one Ironwood output/action.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DecodedVariantTwoAction {
    /// Action or JoinSplit-paired input nullifier (32 bytes).
    pub nullifier: [u8; 32],
    /// Extracted note commitment `cmx` (32 bytes).
    pub cmx: [u8; 32],
    /// Ephemeral public key `ephemeralKey` (32 bytes).
    pub ephemeral_key: [u8; 32],
    /// Compact `encCiphertext[0..52]` prefix (52 bytes).
    pub enc_ciphertext_prefix: [u8; COMPACT_CIPHERTEXT_PREFIX_BYTES],
    /// Raw opaque payload bytes (fixed `1,952` bytes).
    pub opaque_payload: Vec<u8>,
}

/// Decoded Ironwood summary extracted directly from raw serialized transaction wire bytes
/// via `zakura-transaction-wire` (`TransactionView::parse_prefix_with_pq_shielded`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DecodedRawIronwoodTx {
    /// Transaction ID in protocol byte order.
    pub txid: [u8; 32],
    /// Whether the transaction is a coinbase transaction.
    pub is_coinbase: bool,
    /// Total Ironwood note commitment tree leaves added by this transaction
    /// (ordinary Ironwood actions + Hinoki `IronwoodJoinSplit` outputs).
    pub total_ironwood_notes: u64,
    /// Decoded `1,952`-byte payload outputs from Hinoki `IronwoodJoinSplit` records,
    /// paired with `js.nullifiers` in tree-leaf order.
    pub joinsplit_outputs: Vec<DecodedVariantTwoAction>,
}

/// Decodes one exact serialized Zcash/Zakura transaction using `zakura-transaction-wire`
/// (`common @ 58530c030c90` / `OPAQUE_PAYLOAD_LEN = 1,952`) and extracts all Hinoki
/// `IronwoodJoinSplit` outputs with their paired nullifiers, compact ciphertext prefixes,
/// and `1,952`-byte opaque payloads (`kem_ct(1,920) || tag_0(32)` or `ZKR1` registration).
pub fn decode_raw_transaction_ironwood_bundle(
    raw_tx: &[u8],
) -> Result<DecodedRawIronwoodTx, NodeError> {
    let (view, rest) = TransactionView::parse_prefix_with_pq_shielded(raw_tx)
        .map_err(|err| NodeError::Block(format!("raw v7 transaction decode failed: {err}")))?;
    if !rest.is_empty() {
        return Err(NodeError::Block(
            "trailing bytes after raw transaction".into(),
        ));
    }

    let ordinary_actions = view
        .ironwood()
        .map_or(0usize, |bundle| bundle.actions.len());
    let mut joinsplit_outputs = Vec::new();

    if let Some(bundle) = view.v7().and_then(|fields| fields.ironwood_joinsplit()) {
        for js in &bundle.joinsplits {
            if js.outputs.len() > js.nullifiers.len() {
                return Err(NodeError::Block(format!(
                    "IronwoodJoinSplit output count {} exceeds nullifier count {}",
                    js.outputs.len(),
                    js.nullifiers.len()
                )));
            }
            for (output, nullifier) in js.outputs.iter().zip(js.nullifiers) {
                let mut enc_ciphertext_prefix = [0u8; COMPACT_CIPHERTEXT_PREFIX_BYTES];
                enc_ciphertext_prefix
                    .copy_from_slice(&output.enc_ciphertext[..COMPACT_CIPHERTEXT_PREFIX_BYTES]);
                joinsplit_outputs.push(DecodedVariantTwoAction {
                    nullifier: *nullifier,
                    cmx: *output.cmx,
                    ephemeral_key: *output.ephemeral_key,
                    enc_ciphertext_prefix,
                    opaque_payload: output.payload.to_vec(),
                });
            }
        }
    }

    let total_ironwood_notes = u64::try_from(ordinary_actions + joinsplit_outputs.len())
        .map_err(|_| NodeError::Block("Ironwood note count overflow".into()))?;

    Ok(DecodedRawIronwoodTx {
        txid: view.txid(),
        is_coinbase: view.is_coinbase(),
        total_ironwood_notes,
        joinsplit_outputs,
    })
}

/// Extracts raw non-coinbase NU9 Ironwood opaque payload entries (Hinoki `IronwoodJoinSplit`
/// from verbose `joinsplits[]` or raw `hex`, plus Variant 2 `ironwood.actions[]`) from a
/// verbose `getblock(hash, 2)` JSON object.
///
/// Validations and invariants:
/// - `height` fits in `u32`, `hash` is a 32-byte display-order hex hash, and
///   `previousblockhash` is present (or omitted only at `height == 0`, yielding `[0; 32]`);
/// - `tx` is a non-empty array of transaction objects bounded by [`MAX_BLOCK_TRANSACTIONS`];
/// - `trees.ironwood.size` is required whenever the block contains any Ironwood action
///   or JoinSplit output, and must be `>= total_block_ironwood_actions`;
/// - global `action_pos` advances across every Ironwood leaf in the block (including
///   coinbase, Variant 0, Variant 2, and Hinoki JoinSplit outputs);
/// - coinbase (`tx_index == 0`) outputs are skipped for PKI/Discovery indexing while still
///   advancing `action_pos`;
/// - every decoded payload has exact byte length `1,952` (`OPAQUE_PAYLOAD_LEN`) and obeys
///   the per-block DoS safety ceiling (`<= 4,096` actions and `<= 7,995,392` payload bytes).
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

    // Pass 1: inspect every transaction in block order to count all Ironwood notes
    // (ordinary actions + Hinoki JoinSplit outputs) and decode any raw `hex` Hinoki tx once.
    enum TxDecodedSource {
        NoPayloads {
            note_count: u64,
        },
        HinokiRaw {
            note_count: u64,
            outputs: Vec<DecodedVariantTwoAction>,
        },
        HinokiJson {
            note_count: u64,
        },
        VariantTwoJson {
            note_count: u64,
        },
    }

    let mut per_tx = Vec::with_capacity(transactions.len());
    let mut total_block_ironwood_actions: u64 = 0;

    for (tx_index_usize, transaction_json) in transactions.iter().enumerate() {
        let ironwood_bundle = transaction_json.get("ironwood").filter(|v| !v.is_null());
        let source = if has_hinoki_joinsplits_json(ironwood_bundle) {
            let note_count = transaction_ironwood_joinsplit_json_count(
                ironwood_bundle.expect("checked joinsplits present"),
            )?;
            TxDecodedSource::HinokiJson { note_count }
        } else if is_variant_two_tx(transaction_json, ironwood_bundle) {
            let note_count = transaction_ironwood_action_count(transaction_json)?;
            TxDecodedSource::VariantTwoJson { note_count }
        } else if let Some(raw_hex) = transaction_json
            .get("hex")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
        {
            let raw_bytes = hex::decode(raw_hex)?;
            let decoded = decode_raw_transaction_ironwood_bundle(&raw_bytes)?;
            let note_count = decoded.total_ironwood_notes;
            if decoded.joinsplit_outputs.is_empty() || tx_index_usize == 0 {
                TxDecodedSource::NoPayloads { note_count }
            } else {
                TxDecodedSource::HinokiRaw {
                    note_count,
                    outputs: decoded.joinsplit_outputs,
                }
            }
        } else {
            let note_count = transaction_ironwood_action_count(transaction_json)?;
            TxDecodedSource::NoPayloads { note_count }
        };

        let tx_count = match &source {
            TxDecodedSource::NoPayloads { note_count }
            | TxDecodedSource::HinokiRaw { note_count, .. }
            | TxDecodedSource::HinokiJson { note_count }
            | TxDecodedSource::VariantTwoJson { note_count } => *note_count,
        };
        total_block_ironwood_actions = total_block_ironwood_actions
            .checked_add(tx_count)
            .ok_or_else(|| NodeError::Block("block Ironwood action count overflow".into()))?;
        per_tx.push(source);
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

    // Pass 2: emit non-coinbase opaque payloads with exact global `action_pos`.
    let mut actions = Vec::new();
    let mut total_payload_bytes = 0usize;

    for (tx_index_usize, (transaction_json, source)) in transactions.iter().zip(per_tx).enumerate()
    {
        if tx_index_usize == 0 {
            let note_count = match source {
                TxDecodedSource::NoPayloads { note_count }
                | TxDecodedSource::HinokiRaw { note_count, .. }
                | TxDecodedSource::HinokiJson { note_count }
                | TxDecodedSource::VariantTwoJson { note_count } => note_count,
            };
            cursor_pos = cursor_pos.saturating_add(note_count);
            continue;
        }

        let (note_count, decoded_actions) = match source {
            TxDecodedSource::NoPayloads { note_count } => {
                cursor_pos = cursor_pos.saturating_add(note_count);
                continue;
            }
            TxDecodedSource::HinokiRaw {
                note_count,
                outputs,
            } => (note_count, outputs),
            TxDecodedSource::HinokiJson { note_count } => {
                let ironwood_bundle = transaction_json
                    .get("ironwood")
                    .filter(|v| !v.is_null())
                    .expect("checked joinsplits present");
                let outputs = decode_hinoki_joinsplits_json(ironwood_bundle)?;
                (note_count, outputs)
            }
            TxDecodedSource::VariantTwoJson { note_count } => {
                let ironwood_bundle = transaction_json
                    .get("ironwood")
                    .filter(|v| !v.is_null())
                    .ok_or_else(|| {
                        NodeError::Block(format!(
                            "tx[{tx_index_usize}] declares Ironwood bundleVariant 2 without ironwood object"
                        ))
                    })?;
                let outputs = decode_variant_two_bundle(transaction_json, ironwood_bundle)?;
                (note_count, outputs)
            }
        };

        // If a transaction somehow carried ordinary Ironwood actions before JoinSplit outputs,
        // advance `cursor_pos` past the ordinary actions so JoinSplit leaves stay aligned.
        let ordinary_prefix = note_count.saturating_sub(decoded_actions.len() as u64);
        cursor_pos = cursor_pos
            .checked_add(ordinary_prefix)
            .ok_or_else(|| NodeError::Block("Ironwood action_pos overflow".into()))?;

        let tx_index = u32::try_from(tx_index_usize)
            .map_err(|_| NodeError::Block("transaction index exceeds u32::MAX".into()))?;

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
/// and fixed `1,952`-byte non-`"ZKR1"` Payment Discovery entries (with global `action_pos`
/// and `148`-byte compact action fields).
pub fn decode_verbose_block(block_json: &Value) -> Result<IronwoodBlockPayloads, NodeError> {
    let raw_block = extract_raw_opaque_payloads(block_json)?;
    Ok(classify_raw_block_payloads(raw_block))
}

/// Classifies raw extracted block payloads into PKI registrations and Payment Discovery entries.
pub(crate) fn classify_raw_block_payloads(
    raw_block: RawBlockOpaquePayloads,
) -> IronwoodBlockPayloads {
    let (registrations, malformed_registrations) = extract_registrations(&raw_block.actions);
    let discoveries = extract_discoveries(&raw_block.actions);
    IronwoodBlockPayloads {
        height: raw_block.height,
        block_hash: raw_block.block_hash,
        prev_block_hash: raw_block.prev_block_hash,
        ironwood_tree_size: raw_block.ironwood_tree_size,
        registrations,
        discoveries,
        malformed_registrations,
    }
}

/// Decodes structured Hinoki `ironwood.joinsplits[]` JSON objects into per-output
/// compact action fields and `1,952`-byte opaque payloads.
fn decode_hinoki_joinsplits_json(
    ironwood_bundle: &Value,
) -> Result<Vec<DecodedVariantTwoAction>, NodeError> {
    let joinsplits = ironwood_bundle
        .get("joinsplits")
        .and_then(Value::as_array)
        .ok_or_else(|| {
            NodeError::Block("Ironwood Hinoki bundle missing joinsplits array".into())
        })?;
    let mut decoded_outputs = Vec::new();
    for (js_index, js_json) in joinsplits.iter().enumerate() {
        let nullifiers_arr = js_json
            .get("nullifiers")
            .and_then(Value::as_array)
            .ok_or_else(|| {
                NodeError::Block(format!(
                    "Ironwood joinsplits[{js_index}] missing nullifiers array"
                ))
            })?;
        let outputs_arr = js_json
            .get("outputs")
            .and_then(Value::as_array)
            .ok_or_else(|| {
                NodeError::Block(format!(
                    "Ironwood joinsplits[{js_index}] missing outputs array"
                ))
            })?;
        if outputs_arr.len() > nullifiers_arr.len() {
            return Err(NodeError::Block(format!(
                "Ironwood joinsplits[{js_index}] outputs count {} exceeds nullifiers count {}",
                outputs_arr.len(),
                nullifiers_arr.len()
            )));
        }
        for (out_index, (output_json, nf_val)) in
            outputs_arr.iter().zip(nullifiers_arr.iter()).enumerate()
        {
            if !output_json.is_object() {
                return Err(NodeError::Block(format!(
                    "Ironwood joinsplits[{js_index}].outputs[{out_index}] is not an object"
                )));
            }
            let nf_hex = nf_val.as_str().ok_or_else(|| {
                NodeError::Block(format!(
                    "Ironwood joinsplits[{js_index}].nullifiers[{out_index}] is not a hex string"
                ))
            })?;
            let nullifier: [u8; 32] = hex::decode(nf_hex)?.try_into().map_err(|_| {
                NodeError::Block(format!(
                    "Ironwood joinsplits[{js_index}].nullifiers[{out_index}] must be 32 bytes"
                ))
            })?;
            let cmx = decode_hex_fixed::<32>(output_json, "cmx", out_index)?;
            let ephemeral_key = decode_hex_fixed::<32>(output_json, "ephemeralKey", out_index)?;
            let enc_ciphertext = decode_hex_field(output_json, "encCiphertext", out_index)?;
            if enc_ciphertext.len() != FULL_ENC_CIPHERTEXT_BYTES {
                return Err(NodeError::Block(format!(
                    "Ironwood joinsplits[{js_index}].outputs[{out_index}] encCiphertext length {} != {FULL_ENC_CIPHERTEXT_BYTES}",
                    enc_ciphertext.len()
                )));
            }
            let mut enc_ciphertext_prefix = [0u8; COMPACT_CIPHERTEXT_PREFIX_BYTES];
            enc_ciphertext_prefix
                .copy_from_slice(&enc_ciphertext[..COMPACT_CIPHERTEXT_PREFIX_BYTES]);

            let payload_hex = output_json
                .get("payload")
                .or_else(|| output_json.get("opaquePayload"))
                .and_then(Value::as_str)
                .ok_or_else(|| {
                    NodeError::Block(format!(
                        "Ironwood joinsplits[{js_index}].outputs[{out_index}] missing payload hex string"
                    ))
                })?;
            let opaque_payload = hex::decode(payload_hex)?;
            if opaque_payload.len() != OPAQUE_PAYLOAD_LEN {
                return Err(NodeError::Block(format!(
                    "Ironwood joinsplits[{js_index}].outputs[{out_index}] payload length {} != {OPAQUE_PAYLOAD_LEN}",
                    opaque_payload.len()
                )));
            }

            decoded_outputs.push(DecodedVariantTwoAction {
                nullifier,
                cmx,
                ephemeral_key,
                enc_ciphertext_prefix,
                opaque_payload,
            });
        }
    }
    Ok(decoded_outputs)
}

/// Decodes and validates a single transaction's Ironwood Variant 2 bundle JSON
/// (`ironwood.actions[i].opaquePayload` plus compact fields, fixed `1,952` bytes per action).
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

fn has_hinoki_joinsplits_json(ironwood_bundle: Option<&Value>) -> bool {
    ironwood_bundle
        .and_then(|bundle| bundle.get("joinsplits"))
        .and_then(Value::as_array)
        .is_some_and(|arr| !arr.is_empty())
}

fn transaction_ironwood_joinsplit_json_count(ironwood_bundle: &Value) -> Result<u64, NodeError> {
    let joinsplits = ironwood_bundle
        .get("joinsplits")
        .and_then(Value::as_array)
        .ok_or_else(|| NodeError::Block("Ironwood joinsplits field is not an array".into()))?;
    let mut total: u64 = 0;
    for (idx, js) in joinsplits.iter().enumerate() {
        let outputs = js.get("outputs").and_then(Value::as_array).ok_or_else(|| {
            NodeError::Block(format!("Ironwood joinsplits[{idx}] missing outputs array"))
        })?;
        total =
            total
                .checked_add(u64::try_from(outputs.len()).map_err(|_| {
                    NodeError::Block("Ironwood output count exceeds u64::MAX".into())
                })?)
                .ok_or_else(|| NodeError::Block("Ironwood output count overflow".into()))?;
    }
    Ok(total)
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
