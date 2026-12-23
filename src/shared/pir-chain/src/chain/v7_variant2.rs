//! Fallback wire parser for ZIP 248 v7 transactions carrying Ironwood Variant `(4, 2)`
//! opaque action payload bundles (fixed `1,600` bytes per action).
//!
//! The pinned `zakura-transaction-wire` parser accepts only bundle variant `0`. This module
//! strictly validates the outer v7 maps and `(4, 2)` opaque-payload framing, synthesizes the
//! equivalent `(4, 0)` wire bytes so `zakura-transaction-wire` performs all inner structural,
//! proof, flag, value-balance, and coinbase checks, and then recomputes the canonical
//! Variant-2 `txid` using `ZTxIdIrnPaylLeaf`, `ZTxIdIrnPaylList`, and `ZTxIdIrnV2Effect`.

use std::io;

use blake2b_simd::{Hash as BlakeHash, Params, State};
use zcash_protocol::encoding::CompactSize;
use zcash_transaction_wire::{ActionBundle, ActionPool, SaplingBundle, TransactionView};

use super::{Hash, Transaction};

const V7_HEADER_VERSION: u32 = 7 | 0x8000_0000;
const V7_VERSION_GROUP_ID: u32 = 0x8787_a320;
const V7_HEADER_BYTES: usize = 16;

const BUNDLE_TYPE_IRONWOOD: u64 = 4;
const BUNDLE_VARIANT_OPAQUE_PAYLOADS: u64 = 2;
const ACTION_EFFECTING_BYTES: usize = 820;
const OPAQUE_PAYLOAD_LEN: usize = 1_600;
const MAX_BUNDLE_TYPES: u64 = 6;
const MAX_PAYLOAD_BUNDLE_TYPE: u64 = 4;
const MAX_TX_BYTES: usize = super::MAX_BLOCK_BYTES as usize;

/// Attempts to parse one v7 transaction carrying Ironwood Variant `(4, 2)` from the start
/// of `input`. Returns `(transaction, remaining_bytes)` on success.
pub(super) fn parse_v7_variant2_prefix(input: &[u8]) -> io::Result<(Transaction, &[u8])> {
    if !looks_like_v7(input) {
        return Err(io::Error::other("not a v7 transaction header"));
    }

    let mut pos = V7_HEADER_BYTES;
    let header = &input[..V7_HEADER_BYTES];

    // Read mValuePoolDeltas and remember the raw entries (excluding map count) for txid.
    let delta_count = read_compact_size(input, &mut pos, "valuePoolDeltas count")?;
    if delta_count > 10 {
        return Err(io::Error::other("too many v7 value pool delta entries"));
    }
    let deltas_entries_start = pos;
    let mut deltas: Vec<(u64, u64, [u8; 8])> = Vec::with_capacity(delta_count as usize);
    let mut prev_type: Option<u64> = None;
    for _ in 0..delta_count {
        let ty = read_compact_size(input, &mut pos, "delta bundleType")?;
        let variant = read_compact_size(input, &mut pos, "delta bundleVariant")?;
        check_bundle_id(ty, variant, &mut prev_type, true)?;
        let value = read_fixed::<8>(input, &mut pos, "delta value")?;
        if value == [0u8; 8] {
            return Err(io::Error::other("zero v7 value pool delta must be omitted"));
        }
        deltas.push((ty, variant, value));
    }
    let deltas_raw = &input[deltas_entries_start..pos];

    // Read mEffectBundles and mAuthBundles.
    let effects = read_bundle_map(input, &mut pos, "mEffectBundles")?;
    let auths = read_bundle_map(input, &mut pos, "mAuthBundles")?;
    let tx_end = pos;

    // Cross-check variant consistency and require Variant (4, 2) to actually be present.
    let mut saw_ironwood_v2_effect = false;
    let mut saw_ironwood_v2_auth = false;
    let mut variant_by_type = [None::<u64>; (MAX_BUNDLE_TYPES as usize) + 1];

    for &(ty, variant, _) in &deltas {
        record_variant(&mut variant_by_type, ty, variant)?;
    }
    for &(ty, variant, _) in &effects {
        record_variant(&mut variant_by_type, ty, variant)?;
        if ty == BUNDLE_TYPE_IRONWOOD && variant == BUNDLE_VARIANT_OPAQUE_PAYLOADS {
            saw_ironwood_v2_effect = true;
        }
    }
    for &(ty, variant, _) in &auths {
        record_variant(&mut variant_by_type, ty, variant)?;
        if ty == BUNDLE_TYPE_IRONWOOD && variant == BUNDLE_VARIANT_OPAQUE_PAYLOADS {
            saw_ironwood_v2_auth = true;
        }
    }

    if !saw_ironwood_v2_effect || !saw_ironwood_v2_auth {
        return Err(io::Error::other(
            "expected Ironwood Variant (4, 2) in effecting and authorizing bundles",
        ));
    }

    // Validate the (4, 2) effecting payload framing and extract opaque payloads.
    let v2_effect_payload = effects
        .iter()
        .find(|(ty, _, _)| *ty == BUNDLE_TYPE_IRONWOOD)
        .map(|(_, _, payload)| *payload)
        .expect("checked saw_ironwood_v2_effect");
    let (v0_ironwood_effect, opaque_payloads) = split_ironwood_v2_effect(v2_effect_payload)?;

    // Synthesize an identical v7 Variant (4, 0) buffer so zakura-transaction-wire runs
    // all inner structural, proof, signature, flag, coinbase, and value-balance checks.
    let mut rewritten = Vec::with_capacity(tx_end);
    rewritten.extend_from_slice(header);

    CompactSize::write(&mut rewritten, deltas.len())?;
    for &(ty, variant, value) in &deltas {
        let out_variant = if ty == BUNDLE_TYPE_IRONWOOD {
            0
        } else {
            variant
        };
        CompactSize::write(&mut rewritten, ty as usize)?;
        CompactSize::write(&mut rewritten, out_variant as usize)?;
        rewritten.extend_from_slice(&value);
    }

    CompactSize::write(&mut rewritten, effects.len())?;
    for &(ty, variant, payload) in &effects {
        let (out_variant, out_payload) = if ty == BUNDLE_TYPE_IRONWOOD {
            (0, v0_ironwood_effect)
        } else {
            (variant, payload)
        };
        CompactSize::write(&mut rewritten, ty as usize)?;
        CompactSize::write(&mut rewritten, out_variant as usize)?;
        CompactSize::write(&mut rewritten, out_payload.len())?;
        rewritten.extend_from_slice(out_payload);
    }

    CompactSize::write(&mut rewritten, auths.len())?;
    for &(ty, variant, payload) in &auths {
        let out_variant = if ty == BUNDLE_TYPE_IRONWOOD {
            0
        } else {
            variant
        };
        CompactSize::write(&mut rewritten, ty as usize)?;
        CompactSize::write(&mut rewritten, out_variant as usize)?;
        CompactSize::write(&mut rewritten, payload.len())?;
        rewritten.extend_from_slice(payload);
    }

    let (view, rewritten_rest) =
        TransactionView::parse_prefix(&rewritten).map_err(io::Error::other)?;
    if !rewritten_rest.is_empty() {
        return Err(io::Error::other(
            "unexpected trailing bytes in rewritten Variant 0 v7 transaction",
        ));
    }

    let mut tx = Transaction::from_view(&view)?;
    let coinbase_payload = effects
        .iter()
        .find(|(ty, _, _)| *ty == 1)
        .map(|(_, _, p)| *p);
    let pq_effects = extract_pq_effects_slice(
        effects
            .iter()
            .find(|(ty, _, _)| *ty == 0)
            .map(|(_, _, p)| *p),
    )?;
    let v2_txid = compute_v7_variant2_txid(
        header,
        deltas_raw,
        &effects,
        coinbase_payload,
        pq_effects,
        &view,
        &opaque_payloads,
    );
    tx.set_txid(Hash(v2_txid));

    Ok((tx, &input[tx_end..]))
}

pub(super) fn looks_like_v7(input: &[u8]) -> bool {
    if input.len() < V7_HEADER_BYTES {
        return false;
    }
    let version = u32::from_le_bytes(input[0..4].try_into().expect("4 bytes"));
    let group_id = u32::from_le_bytes(input[4..8].try_into().expect("4 bytes"));
    version == V7_HEADER_VERSION && group_id == V7_VERSION_GROUP_ID
}

fn check_bundle_id(
    ty: u64,
    variant: u64,
    prev_type: &mut Option<u64>,
    allow_delta_only: bool,
) -> io::Result<()> {
    if prev_type.is_some_and(|p| ty <= p) {
        return Err(io::Error::other("v7 map keys must strictly increase"));
    }
    *prev_type = Some(ty);
    let max_ty = if allow_delta_only {
        MAX_BUNDLE_TYPES
    } else {
        MAX_PAYLOAD_BUNDLE_TYPE
    };
    if ty > max_ty {
        return Err(io::Error::other("unsupported v7 bundle type"));
    }
    let allowed_variant =
        variant == 0 || (ty == BUNDLE_TYPE_IRONWOOD && variant == BUNDLE_VARIANT_OPAQUE_PAYLOADS);
    if !allowed_variant {
        return Err(io::Error::other("unsupported v7 bundle variant"));
    }
    Ok(())
}

fn record_variant(
    table: &mut [Option<u64>; (MAX_BUNDLE_TYPES as usize) + 1],
    ty: u64,
    variant: u64,
) -> io::Result<()> {
    let slot = &mut table[ty as usize];
    if let Some(prev) = *slot
        && prev != variant
    {
        return Err(io::Error::other(
            "v7 maps disagree on bundle variant for the same bundle type",
        ));
    }
    *slot = Some(variant);
    Ok(())
}

fn read_bundle_map<'a>(
    input: &'a [u8],
    pos: &mut usize,
    label: &'static str,
) -> io::Result<Vec<(u64, u64, &'a [u8])>> {
    let count = read_compact_size(input, pos, label)?;
    if count > 5 {
        return Err(io::Error::other(format!("too many entries in {label}")));
    }
    let mut prev_type = None;
    let mut out = Vec::with_capacity(count as usize);
    for _ in 0..count {
        let ty = read_compact_size(input, pos, "bundleType")?;
        let variant = read_compact_size(input, pos, "bundleVariant")?;
        check_bundle_id(ty, variant, &mut prev_type, false)?;
        let len = read_compact_size(input, pos, "bundle payload length")?;
        if len > MAX_TX_BYTES as u64 {
            return Err(io::Error::other("v7 bundle payload exceeds max block size"));
        }
        let payload = read_slice(input, pos, len as usize, "bundle payload")?;
        out.push((ty, variant, payload));
    }
    Ok(out)
}

fn split_ironwood_v2_effect(payload: &[u8]) -> io::Result<(&[u8], Vec<&[u8]>)> {
    let mut pos = 0usize;
    let n = read_compact_size(payload, &mut pos, "nActionsOrchard")?;
    if n == 0 {
        return Err(io::Error::other("empty Ironwood Variant 2 bundle"));
    }
    let n_usize =
        usize::try_from(n).map_err(|_| io::Error::other("Ironwood action count overflow"))?;
    let actions_bytes = n_usize
        .checked_mul(ACTION_EFFECTING_BYTES)
        .ok_or_else(|| io::Error::other("Ironwood actions byte length overflow"))?;
    let flags_offset = pos
        .checked_add(actions_bytes)
        .ok_or_else(|| io::Error::other("Ironwood flags offset overflow"))?;
    let opaque_start = flags_offset
        .checked_add(1)
        .ok_or_else(|| io::Error::other("Ironwood opaque payload offset overflow"))?;
    let expected_opaque_bytes = n_usize
        .checked_mul(OPAQUE_PAYLOAD_LEN)
        .ok_or_else(|| io::Error::other("Ironwood opaque payload length overflow"))?;
    let remaining = payload
        .len()
        .checked_sub(opaque_start)
        .ok_or_else(|| io::Error::other("truncated Ironwood Variant 2 effecting bundle"))?;
    if remaining != expected_opaque_bytes {
        return Err(io::Error::other(
            "Ironwood Variant 2 opaque payload length does not equal n * 1600",
        ));
    }
    let opaque_slice = &payload[opaque_start..];
    let opaque_payloads = opaque_slice.chunks_exact(OPAQUE_PAYLOAD_LEN).collect();
    Ok((&payload[..opaque_start], opaque_payloads))
}

fn extract_pq_effects_slice(transparent_effect: Option<&[u8]>) -> io::Result<&[u8]> {
    let Some(bytes) = transparent_effect else {
        return Ok(&[]);
    };
    let mut pos = 0usize;
    let n_in = read_compact_size(bytes, &mut pos, "legacy inputs")?;
    if n_in > 65_536 {
        return Err(io::Error::other("too many legacy transparent inputs"));
    }
    let in_bytes = (n_in as usize)
        .checked_mul(40)
        .ok_or_else(|| io::Error::other("legacy input bytes overflow"))?;
    let _ = read_slice(bytes, &mut pos, in_bytes, "legacy inputs body")?;

    let n_out = read_compact_size(bytes, &mut pos, "legacy outputs")?;
    for _ in 0..n_out {
        let _ = read_fixed::<8>(bytes, &mut pos, "legacy output value")?;
        let script_len = read_compact_size(bytes, &mut pos, "legacy scriptPubKey len")?;
        let _ = read_slice(bytes, &mut pos, script_len as usize, "legacy scriptPubKey")?;
    }

    let pq_start = pos;
    let n_pq_in = read_compact_size(bytes, &mut pos, "PQ inputs")?;
    if n_pq_in > 65_536 {
        return Err(io::Error::other("too many PQ inputs"));
    }
    let pq_in_bytes = (n_pq_in as usize)
        .checked_mul(40)
        .ok_or_else(|| io::Error::other("PQ input bytes overflow"))?;
    let _ = read_slice(bytes, &mut pos, pq_in_bytes, "PQ inputs body")?;

    let n_pq_out = read_compact_size(bytes, &mut pos, "PQ outputs")?;
    let pq_out_bytes = (n_pq_out as usize)
        .checked_mul(42)
        .ok_or_else(|| io::Error::other("PQ output bytes overflow"))?;
    let _ = read_slice(bytes, &mut pos, pq_out_bytes, "PQ outputs body")?;
    Ok(&bytes[pq_start..pos])
}

fn hasher(personal: &[u8; 16]) -> State {
    Params::new().hash_length(32).personal(personal).to_state()
}

fn write_compact_size_hash(h: &mut State, n: usize) {
    let n = n as u64;
    if n < 253 {
        h.update(&[n as u8]);
    } else if n <= 0xFFFF {
        h.update(&[253]);
        h.update(&(n as u16).to_le_bytes());
    } else {
        h.update(&[254]);
        h.update(&(n as u32).to_le_bytes());
    }
}

fn transparent_digest_v7(view: &TransactionView<'_>, pq_effects: &[u8]) -> BlakeHash {
    let mut h = hasher(b"ZTxIdTranspaH_v7");
    let mut prevouts = hasher(b"ZTxIdPrevoutHash");
    let mut sequence = hasher(b"ZTxIdSequencHash");
    for input in view.transparent_inputs() {
        prevouts.update(input.prevout_txid);
        prevouts.update(&input.prevout_index.to_le_bytes());
        sequence.update(&input.sequence.to_le_bytes());
    }
    let mut outputs = hasher(b"ZTxIdOutputsHash");
    for output in view.transparent_outputs() {
        outputs.update(&output.value.into_u64().to_le_bytes());
        write_compact_size_hash(&mut outputs, output.script_pubkey.len());
        outputs.update(output.script_pubkey);
    }
    h.update(prevouts.finalize().as_bytes());
    h.update(sequence.finalize().as_bytes());
    h.update(outputs.finalize().as_bytes());
    h.update(
        hasher(b"ZTxIdPqTrnspHash")
            .update(pq_effects)
            .finalize()
            .as_bytes(),
    );
    let has_inputs = !view.transparent_inputs().is_empty()
        || view.v7().is_some_and(|f| !f.pq_inputs().is_empty());
    if has_inputs {
        h.update(&view.lock_time().to_le_bytes());
    }
    h.finalize()
}

fn sapling_digest_v7(bundle: &SaplingBundle<'_>) -> BlakeHash {
    let mut spends = hasher(b"ZTxIdSSpendsHash");
    if !bundle.spends.is_empty() {
        let mut compact = hasher(b"ZTxIdSSpendCHash");
        let mut noncompact = hasher(b"ZTxIdSSpendNH_v6");
        for spend in &bundle.spends {
            compact.update(spend.nullifier);
            noncompact.update(spend.cv);
            noncompact.update(spend.rk);
        }
        spends.update(compact.finalize().as_bytes());
        spends.update(noncompact.finalize().as_bytes());
    }
    let mut outputs = hasher(b"ZTxIdSOutputHash");
    if !bundle.outputs.is_empty() {
        let mut compact = hasher(b"ZTxIdSOutC__Hash");
        let mut memos = hasher(b"ZTxIdSOutM__Hash");
        let mut noncompact = hasher(b"ZTxIdSOutN__Hash");
        for output in &bundle.outputs {
            compact.update(output.cmu);
            compact.update(output.ephemeral_key);
            compact.update(&output.enc_ciphertext[..52]);
            memos.update(&output.enc_ciphertext[52..564]);
            noncompact.update(output.cv);
            noncompact.update(&output.enc_ciphertext[564..]);
            noncompact.update(output.out_ciphertext);
        }
        outputs.update(compact.finalize().as_bytes());
        outputs.update(memos.finalize().as_bytes());
        outputs.update(noncompact.finalize().as_bytes());
    }
    let mut h = hasher(b"ZTxIdSaplingH_v7");
    h.update(spends.finalize().as_bytes());
    h.update(outputs.finalize().as_bytes());
    h.finalize()
}

fn action_components(
    bundle: &ActionBundle<'_>,
    compact_pers: &[u8; 16],
    memos_pers: &[u8; 16],
    noncompact_pers: &[u8; 16],
) -> (BlakeHash, BlakeHash, BlakeHash) {
    let mut compact = hasher(compact_pers);
    let mut memos = hasher(memos_pers);
    let mut noncompact = hasher(noncompact_pers);
    for action in &bundle.actions {
        compact.update(action.nullifier);
        compact.update(action.cmx);
        compact.update(action.ephemeral_key);
        compact.update(&action.enc_ciphertext[..52]);
        memos.update(&action.enc_ciphertext[52..564]);
        noncompact.update(action.cv);
        noncompact.update(action.rk);
        noncompact.update(&action.enc_ciphertext[564..]);
        noncompact.update(action.out_ciphertext);
    }
    (compact.finalize(), memos.finalize(), noncompact.finalize())
}

fn orchard_v7_digest(bundle: &ActionBundle<'_>) -> BlakeHash {
    debug_assert_eq!(bundle.pool, ActionPool::Orchard);
    let (compact, memos, noncompact) = action_components(
        bundle,
        b"ZTxIdOrcActCHash",
        b"ZTxIdOrcActMHash",
        b"ZTxIdOrcActNHash",
    );
    let mut h = hasher(b"ZTxIdOrchardH_v7");
    h.update(compact.as_bytes());
    h.update(memos.as_bytes());
    h.update(noncompact.as_bytes());
    h.update(&[bundle.flags]);
    h.finalize()
}

fn ironwood_v2_effect_digest(bundle: &ActionBundle<'_>, opaque_payloads: &[&[u8]]) -> BlakeHash {
    debug_assert_eq!(bundle.pool, ActionPool::Ironwood);
    let (compact, memos, noncompact) = action_components(
        bundle,
        b"ZTxIdIrnActCH_v6",
        b"ZTxIdIrnActMH_v6",
        b"ZTxIdIrnActNH_v6",
    );
    let mut payloads_list = hasher(b"ZTxIdIrnPaylList");
    for payload in opaque_payloads {
        let leaf = hasher(b"ZTxIdIrnPaylLeaf").update(payload).finalize();
        payloads_list.update(leaf.as_bytes());
    }
    let mut h = hasher(b"ZTxIdIrnV2Effect");
    h.update(compact.as_bytes());
    h.update(memos.as_bytes());
    h.update(noncompact.as_bytes());
    h.update(&[bundle.flags]);
    h.update(payloads_list.finalize().as_bytes());
    h.finalize()
}

fn compute_v7_variant2_txid(
    header: &[u8],
    deltas_raw: &[u8],
    effects: &[(u64, u64, &[u8])],
    coinbase_payload: Option<&[u8]>,
    pq_effects: &[u8],
    view: &TransactionView<'_>,
    opaque_payloads: &[&[u8]],
) -> [u8; 32] {
    let mut effects_hasher = hasher(b"ZTxIdEffBnd_Hash");
    for &(ty, variant, _) in effects {
        let digest = match ty {
            0 => transparent_digest_v7(view, pq_effects),
            1 => hasher(b"ZTxIdCoinbasHash")
                .update(coinbase_payload.expect("coinbase effect present"))
                .finalize(),
            2 => sapling_digest_v7(view.sapling().expect("sapling bundle present")),
            3 => orchard_v7_digest(view.orchard().expect("orchard bundle present")),
            4 => ironwood_v2_effect_digest(
                view.ironwood().expect("ironwood bundle present"),
                opaque_payloads,
            ),
            _ => unreachable!("validated bundle type"),
        };
        effects_hasher
            .update(&[ty as u8, variant as u8])
            .update(digest.as_bytes());
    }

    let mut personal = *b"ZcashTxHash_0000";
    personal[12..].copy_from_slice(&header[8..12]);
    let mut root = hasher(&personal);
    root.update(
        hasher(b"ZTxIdHeadersH_v7")
            .update(header)
            .finalize()
            .as_bytes(),
    );
    root.update(
        hasher(b"ZTxIdVPDeltaHash")
            .update(deltas_raw)
            .finalize()
            .as_bytes(),
    );
    root.update(effects_hasher.finalize().as_bytes())
        .finalize()
        .as_bytes()
        .try_into()
        .expect("32-byte txid")
}

fn read_compact_size(input: &[u8], pos: &mut usize, label: &'static str) -> io::Result<u64> {
    let mut cursor = input
        .get(*pos..)
        .ok_or_else(|| io::Error::new(io::ErrorKind::UnexpectedEof, label))?;
    let before = cursor.len();
    let value = CompactSize::read(&mut cursor)?;
    let consumed = before - cursor.len();
    *pos += consumed;
    Ok(value)
}

fn read_slice<'a>(
    input: &'a [u8],
    pos: &mut usize,
    len: usize,
    label: &'static str,
) -> io::Result<&'a [u8]> {
    let end = pos
        .checked_add(len)
        .ok_or_else(|| io::Error::other(format!("{label} length overflow")))?;
    let slice = input
        .get(*pos..end)
        .ok_or_else(|| io::Error::new(io::ErrorKind::UnexpectedEof, label))?;
    *pos = end;
    Ok(slice)
}

fn read_fixed<const N: usize>(
    input: &[u8],
    pos: &mut usize,
    label: &'static str,
) -> io::Result<[u8; N]> {
    let slice = read_slice(input, pos, N, label)?;
    Ok(slice.try_into().expect("checked slice length"))
}
