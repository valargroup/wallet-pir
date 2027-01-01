//! Strict ZIP 248 v7 Hinoki Ironwood JoinSplit (`(4, 1)`) wire decoder matching
//! `zakura-core/common` PR `#1456` (`OPAQUE_PAYLOAD_LEN = 1_690` bytes per JoinSplit output).
//!
//! Decodes consensus-serialized v7 transactions carried in `getblock(hash, 2)` `tx[i].hex`
//! without pulling in `zakura-primitives` or Halo2 proving stacks (preserving
//! `tools/ci/chain_graph.py`).

use std::collections::BTreeSet;

use blake2b_simd::Params as Blake2bParams;

use crate::NodeError;

use super::digest::ironwood_opaque_payload_digest;
use super::{
    COMPACT_CIPHERTEXT_PREFIX_BYTES, FULL_ENC_CIPHERTEXT_BYTES, IRONWOOD_BUNDLE_TYPE,
    OPAQUE_PAYLOAD_BUNDLE_VARIANT, OPAQUE_PAYLOAD_LEN,
};

const V7_HEADER: u32 = 7 | (1 << 31);
const V7_VERSION_GROUP_ID: u32 = 0x8787_a320;
const MAX_MONEY: i64 = 21_000_000 * 100_000_000;
const MAX_COMPACT_SIZE: usize = 0x0200_0000;

const PAYMENT_TAG: u8 = 1;
const KEY_SWITCH_TAG: u8 = 3;
const OUT_CIPHERTEXT_BYTES: usize = 80;
const MEMO_BYTES: usize = 512;
const V0_ACTION_BYTES: usize = 820;

/// Supported Hinoki `(4, 1)` Ironwood JoinSplit `(inputs, outputs)` dimensions
/// (`zakura-core/common` `ironwood_joinsplit.rs`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum JoinSplitShape {
    /// Ten legacy inputs and two new outputs (`10x2` key switch).
    KeySwitch10x2,
    /// Two inputs and two outputs (`2x2` Bonsai payment).
    Payment2x2,
    /// Five inputs and five outputs (`5x5` Bonsai payment).
    Payment5x5,
}

impl JoinSplitShape {
    /// Returns the `(inputs, outputs)` counts for this JoinSplit shape.
    pub const fn dimensions(self) -> (usize, usize) {
        match self {
            Self::KeySwitch10x2 => (10, 2),
            Self::Payment2x2 => (2, 2),
            Self::Payment5x5 => (5, 5),
        }
    }

    /// Identifies a consensus-supported Hinoki JoinSplit shape from `(inputs, outputs)`.
    pub const fn from_dimensions(inputs: usize, outputs: usize) -> Option<Self> {
        match (inputs, outputs) {
            (10, 2) => Some(Self::KeySwitch10x2),
            (2, 2) => Some(Self::Payment2x2),
            (5, 5) => Some(Self::Payment5x5),
            _ => None,
        }
    }
}

/// Decoded per-output compact fields and fixed `1,690`-byte opaque payload for one
/// Hinoki `(4, 1)` `IronwoodJoinSplit` output.
///
/// Pairing restarts at input index `0` for each JoinSplit (`js.outputs[j]` pairs with
/// `js.nullifiers[j]`), while payloads are ordered sequentially across the entire bundle
/// in JoinSplit order, then output order — matching `common` `IronwoodJoinSplits::outputs()`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DecodedJoinSplitOutput {
    /// JoinSplit input nullifier paired with this output (`js.nullifiers[j]`, 32 bytes).
    pub nullifier: [u8; 32],
    /// Extracted note commitment `cmx` (32 bytes).
    pub cmx: [u8; 32],
    /// Ephemeral public key `ephemeralKey` (32 bytes).
    pub ephemeral_key: [u8; 32],
    /// Compact `encCiphertext[0..52]` prefix (52 bytes).
    pub enc_ciphertext_prefix: [u8; COMPACT_CIPHERTEXT_PREFIX_BYTES],
    /// Fixed `1,690`-byte opaque payload (`compact_kemeleon_ct(1,658) || tag(32)` or `ZKR1`).
    pub opaque_payload: Vec<u8>,
}

/// Decoded Ironwood bundle extracted from a raw transaction's consensus bytes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum ParsedIronwoodBundle {
    /// Non-v7 transaction or v7 transaction with no Ironwood bundle.
    None,
    /// Pre-Hinoki Variant `(4, 0)` standard Ironwood actions (no opaque payloads).
    VariantZero { action_count: u64 },
    /// Hinoki Variant `(4, 1)` `IronwoodJoinSplit` outputs with `1,690`-byte payloads.
    VariantOne {
        outputs: Vec<DecodedJoinSplitOutput>,
        effects_digest: [u8; 32],
    },
}

struct Cursor<'a> {
    bytes: &'a [u8],
}

impl<'a> Cursor<'a> {
    const fn new(bytes: &'a [u8]) -> Self {
        Self { bytes }
    }

    const fn remaining(&self) -> usize {
        self.bytes.len()
    }

    fn take(&mut self, len: usize, context: &str) -> Result<&'a [u8], NodeError> {
        if self.bytes.len() < len {
            return Err(NodeError::Block(format!(
                "truncated v7 Ironwood {context}: need {len} bytes, have {}",
                self.bytes.len()
            )));
        }
        let (head, tail) = self.bytes.split_at(len);
        self.bytes = tail;
        Ok(head)
    }

    fn array<const N: usize>(&mut self, context: &str) -> Result<[u8; N], NodeError> {
        Ok(self
            .take(N, context)?
            .try_into()
            .expect("exact array slice"))
    }

    fn u8(&mut self, context: &str) -> Result<u8, NodeError> {
        Ok(self.take(1, context)?[0])
    }

    fn u32_le(&mut self, context: &str) -> Result<u32, NodeError> {
        Ok(u32::from_le_bytes(self.array::<4>(context)?))
    }

    fn i64_le(&mut self, context: &str) -> Result<i64, NodeError> {
        Ok(i64::from_le_bytes(self.array::<8>(context)?))
    }

    fn compact_size(&mut self, context: &str) -> Result<usize, NodeError> {
        let prefix = self.u8(context)?;
        let value: u64 = match prefix {
            0..=252 => u64::from(prefix),
            253 => {
                let v = u16::from_le_bytes(self.array::<2>(context)?);
                if v < 253 {
                    return Err(NodeError::Block(format!(
                        "non-canonical CompactSize in {context}"
                    )));
                }
                u64::from(v)
            }
            254 => {
                let v = u32::from_le_bytes(self.array::<4>(context)?);
                if v < 0x10000 {
                    return Err(NodeError::Block(format!(
                        "non-canonical CompactSize in {context}"
                    )));
                }
                u64::from(v)
            }
            255 => {
                let v = u64::from_le_bytes(self.array::<8>(context)?);
                if v < 0x1_0000_0000 {
                    return Err(NodeError::Block(format!(
                        "non-canonical CompactSize in {context}"
                    )));
                }
                v
            }
        };
        let value_usize = usize::try_from(value)
            .map_err(|_| NodeError::Block(format!("CompactSize overflow in {context}")))?;
        if value_usize > MAX_COMPACT_SIZE {
            return Err(NodeError::Block(format!(
                "CompactSize {value_usize} exceeds limit in {context}"
            )));
        }
        Ok(value_usize)
    }

    fn var_bytes(&mut self, context: &str) -> Result<&'a [u8], NodeError> {
        let len = self.compact_size(context)?;
        self.take(len, context)
    }
}

fn write_compact_size(out: &mut Vec<u8>, value: usize) {
    if value < 253 {
        out.push(value as u8);
    } else if value <= u16::MAX as usize {
        out.push(253);
        out.extend_from_slice(&(value as u16).to_le_bytes());
    } else if value <= u32::MAX as usize {
        out.push(254);
        out.extend_from_slice(&(value as u32).to_le_bytes());
    } else {
        out.push(255);
        out.extend_from_slice(&(value as u64).to_le_bytes());
    }
}

fn check_money_range(value: i64, context: &str) -> Result<(), NodeError> {
    if !(-MAX_MONEY..=MAX_MONEY).contains(&value) {
        return Err(NodeError::Block(format!(
            "{context} value balance {value} outside Zcash money range"
        )));
    }
    Ok(())
}

/// Parses a consensus-serialized transaction and extracts its Ironwood bundle if v7.
///
/// Non-v7 transactions return [`ParsedIronwoodBundle::None`]. Any v7 transaction carrying
/// an Ironwood bundle with `bundleVariant` other than `0` (standard pre-Hinoki) or `1`
/// (Hinoki `IronwoodJoinSplit`) — including retired Variant `2` — is rejected.
pub(super) fn parse_v7_ironwood_bundle(tx_bytes: &[u8]) -> Result<ParsedIronwoodBundle, NodeError> {
    if tx_bytes.len() < 8 {
        return Ok(ParsedIronwoodBundle::None);
    }
    let header = u32::from_le_bytes(tx_bytes[0..4].try_into().expect("4 bytes"));
    let version_group_id = u32::from_le_bytes(tx_bytes[4..8].try_into().expect("4 bytes"));
    if header != V7_HEADER || version_group_id != V7_VERSION_GROUP_ID {
        return Ok(ParsedIronwoodBundle::None);
    }

    let mut cursor = Cursor::new(tx_bytes);
    let _header = cursor.u32_le("header")?;
    let _version_group_id = cursor.u32_le("versionGroupId")?;
    let _consensus_branch_id = cursor.u32_le("consensusBranchId")?;
    let _expiry_height = cursor.u32_le("expiryHeight")?;

    let mut variants: [Option<u64>; 7] = [None; 7];
    let mut ironwood_delta: Option<(u64, i64)> = None;
    let mut ironwood_effect: Option<(u64, &[u8])> = None;
    let mut ironwood_auth: Option<(u64, &[u8])> = None;

    // 1. mValuePoolDeltas
    let delta_count = cursor.compact_size("mValuePoolDeltas count")?;
    let mut prev_type: Option<u64> = None;
    for _ in 0..delta_count {
        let bundle_type = cursor.compact_size("delta bundleType")? as u64;
        let bundle_variant = cursor.compact_size("delta bundleVariant")? as u64;
        let delta = cursor.i64_le("delta value")?;
        check_money_range(delta, "mValuePoolDeltas")?;
        record_bundle_id(bundle_type, bundle_variant, &mut prev_type, &mut variants)?;
        if bundle_type == IRONWOOD_BUNDLE_TYPE {
            ironwood_delta = Some((bundle_variant, delta));
        }
    }

    // 2. mEffectBundles
    let effect_count = cursor.compact_size("mEffectBundles count")?;
    prev_type = None;
    for _ in 0..effect_count {
        let bundle_type = cursor.compact_size("effect bundleType")? as u64;
        let bundle_variant = cursor.compact_size("effect bundleVariant")? as u64;
        let payload = cursor.var_bytes("effect payload")?;
        record_bundle_id(bundle_type, bundle_variant, &mut prev_type, &mut variants)?;
        if bundle_type == IRONWOOD_BUNDLE_TYPE {
            ironwood_effect = Some((bundle_variant, payload));
        }
    }

    // 3. mAuthBundles
    let auth_count = cursor.compact_size("mAuthBundles count")?;
    prev_type = None;
    for _ in 0..auth_count {
        let bundle_type = cursor.compact_size("auth bundleType")? as u64;
        let bundle_variant = cursor.compact_size("auth bundleVariant")? as u64;
        let payload = cursor.var_bytes("auth payload")?;
        record_bundle_id(bundle_type, bundle_variant, &mut prev_type, &mut variants)?;
        if bundle_type == IRONWOOD_BUNDLE_TYPE {
            ironwood_auth = Some((bundle_variant, payload));
        }
    }

    if cursor.remaining() != 0 {
        return Err(NodeError::Block(format!(
            "v7 transaction has {} trailing bytes after mAuthBundles",
            cursor.remaining()
        )));
    }

    let Some(ironwood_variant) = variants[IRONWOOD_BUNDLE_TYPE as usize] else {
        return Ok(ParsedIronwoodBundle::None);
    };

    match ironwood_variant {
        0 => {
            let Some((_, effect_bytes)) = ironwood_effect else {
                if ironwood_auth.is_some() {
                    return Err(NodeError::Block(
                        "v7 Ironwood (4, 0) auth bundle present without effects".into(),
                    ));
                }
                if let Some((_, delta)) = ironwood_delta
                    && delta != 0
                {
                    return Err(NodeError::Block(
                        "v7 Ironwood (4, 0) nonzero value delta without effects".into(),
                    ));
                }
                return Ok(ParsedIronwoodBundle::None);
            };
            if ironwood_auth.is_none() {
                return Err(NodeError::Block(
                    "v7 Ironwood (4, 0) effects present without auth bundle".into(),
                ));
            }
            let action_count = parse_variant_zero_action_count(effect_bytes)?;
            Ok(ParsedIronwoodBundle::VariantZero { action_count })
        }
        v if v == OPAQUE_PAYLOAD_BUNDLE_VARIANT => {
            // ZIP 248 omits zero value pool deltas from mValuePoolDeltas (e.g. pure
            // key-switch or balanced JoinSplit transactions).
            let expected_delta = ironwood_delta.map_or(0, |(_, delta)| delta);
            let (_, effect_bytes) = ironwood_effect.ok_or_else(|| {
                NodeError::Block("v7 Ironwood (4, 1) missing mEffectBundles entry".into())
            })?;
            let (_, auth_bytes) = ironwood_auth.ok_or_else(|| {
                NodeError::Block("v7 Ironwood (4, 1) missing mAuthBundles entry".into())
            })?;
            let decoded = decode_joinsplit_bundle_parts(
                effect_bytes,
                Some(auth_bytes),
                Some(expected_delta),
            )?;
            Ok(ParsedIronwoodBundle::VariantOne {
                outputs: decoded.outputs,
                effects_digest: decoded.effects_digest,
            })
        }
        unsupported => Err(NodeError::Block(format!(
            "unsupported Ironwood bundleVariant {unsupported} (Hinoki requires variant {OPAQUE_PAYLOAD_BUNDLE_VARIANT})"
        ))),
    }
}

fn record_bundle_id(
    bundle_type: u64,
    bundle_variant: u64,
    prev_type: &mut Option<u64>,
    variants: &mut [Option<u64>; 7],
) -> Result<(), NodeError> {
    if let Some(prev) = *prev_type
        && bundle_type <= prev
    {
        return Err(NodeError::Block(
            "v7 map bundleType keys must be strictly ascending".into(),
        ));
    }
    *prev_type = Some(bundle_type);
    if bundle_type == IRONWOOD_BUNDLE_TYPE
        && bundle_variant != 0
        && bundle_variant != OPAQUE_PAYLOAD_BUNDLE_VARIANT
    {
        return Err(NodeError::Block(format!(
            "unsupported Ironwood bundleVariant {bundle_variant} (Hinoki requires variant {OPAQUE_PAYLOAD_BUNDLE_VARIANT})"
        )));
    }
    if let Some(slot) = variants.get_mut(bundle_type as usize) {
        if let Some(existing) = *slot
            && existing != bundle_variant
        {
            return Err(NodeError::Block(format!(
                "v7 bundleType {bundle_type} mixes variants {existing} and {bundle_variant}"
            )));
        }
        *slot = Some(bundle_variant);
    }
    Ok(())
}

fn parse_variant_zero_action_count(effect_bytes: &[u8]) -> Result<u64, NodeError> {
    let mut cursor = Cursor::new(effect_bytes);
    let n_actions = cursor.compact_size("Ironwood (4, 0) nActions")?;
    if n_actions == 0 {
        return Err(NodeError::Block(
            "v7 Ironwood (4, 0) bundle must have at least one action".into(),
        ));
    }
    let expected_remaining = n_actions
        .checked_mul(V0_ACTION_BYTES)
        .and_then(|n| n.checked_add(1))
        .ok_or_else(|| NodeError::Block("v7 Ironwood (4, 0) action size overflow".into()))?;
    if cursor.remaining() != expected_remaining {
        return Err(NodeError::Block(format!(
            "v7 Ironwood (4, 0) effects length mismatch: remaining {} != {expected_remaining}",
            cursor.remaining()
        )));
    }
    u64::try_from(n_actions)
        .map_err(|_| NodeError::Block("v7 Ironwood (4, 0) action count overflow".into()))
}

struct DecodedJoinSplitBundle {
    outputs: Vec<DecodedJoinSplitOutput>,
    effects_digest: [u8; 32],
}

/// Decodes and validates a single v7 Hinoki `(4, 1)` `IronwoodJoinSplit` effecting bundle
/// slice (`mEffectBundles[(4, 1)]`), returning outputs in JoinSplit-then-output order.
pub fn decode_joinsplit_effects_bundle(
    effect_bytes: &[u8],
) -> Result<Vec<DecodedJoinSplitOutput>, NodeError> {
    Ok(decode_joinsplit_bundle_parts(effect_bytes, None, None)?.outputs)
}

/// Decodes and validates a complete consensus-serialized v7 transaction carrying a Hinoki
/// `(4, 1)` `IronwoodJoinSplit` bundle, returning its outputs in JoinSplit-then-output order.
///
/// Rejects non-v7 transactions, transactions without `(4, 1)`, retired Variant `(4, 2)`
/// bundles, invalid JoinSplit dimensions, duplicate nullifiers, mismatched deltas, wrong
/// payload widths (including retired `1,600 B` and `1,952 B`), and malformed authorizing data.
pub fn decode_variant_one_transaction(
    tx_bytes: &[u8],
) -> Result<Vec<DecodedJoinSplitOutput>, NodeError> {
    match parse_v7_ironwood_bundle(tx_bytes)? {
        ParsedIronwoodBundle::VariantOne { outputs, .. } => Ok(outputs),
        ParsedIronwoodBundle::VariantZero { .. } => Err(NodeError::Block(
            "expected Hinoki Ironwood JoinSplit (4, 1) transaction, found Variant 0".into(),
        )),
        ParsedIronwoodBundle::None => Err(NodeError::Block(
            "transaction does not contain a v7 Hinoki Ironwood JoinSplit (4, 1) bundle".into(),
        )),
    }
}

/// Computes the `common #1456` `ZTxIdIrnJSpl_Hsh` effects digest for a consensus-serialized
/// v7 transaction carrying a Hinoki `(4, 1)` `IronwoodJoinSplit` bundle.
pub fn ironwood_joinsplit_effects_digest(tx_bytes: &[u8]) -> Result<[u8; 32], NodeError> {
    match parse_v7_ironwood_bundle(tx_bytes)? {
        ParsedIronwoodBundle::VariantOne { effects_digest, .. } => Ok(effects_digest),
        _ => Err(NodeError::Block(
            "transaction does not contain a v7 Hinoki Ironwood JoinSplit (4, 1) bundle".into(),
        )),
    }
}

struct ParsedJoinSplit {
    shape: JoinSplitShape,
    nullifiers: Vec<[u8; 32]>,
    value_balance: i64,
    outputs: Vec<ParsedOutput>,
}

struct ParsedOutput {
    cmx: [u8; 32],
    ephemeral_key: [u8; 32],
    enc_ciphertext: [u8; FULL_ENC_CIPHERTEXT_BYTES],
    out_ciphertext: [u8; OUT_CIPHERTEXT_BYTES],
}

fn decode_joinsplit_bundle_parts(
    effect_bytes: &[u8],
    auth_bytes: Option<&[u8]>,
    expected_delta: Option<i64>,
) -> Result<DecodedJoinSplitBundle, NodeError> {
    let mut cursor = Cursor::new(effect_bytes);
    let joinsplit_count = cursor.compact_size("IronwoodJoinSplit count")?;
    if joinsplit_count == 0 {
        return Err(NodeError::Block(
            "IronwoodJoinSplit bundle must contain at least one JoinSplit".into(),
        ));
    }

    let mut joinsplits = Vec::new();
    let mut seen_nullifiers = BTreeSet::new();
    let mut total_balance: i128 = 0;
    let mut total_outputs: usize = 0;

    for js_index in 0..joinsplit_count {
        let n_inputs = cursor.compact_size("JoinSplit inputs")?;
        let n_outputs = cursor.compact_size("JoinSplit outputs")?;
        let shape = JoinSplitShape::from_dimensions(n_inputs, n_outputs).ok_or_else(|| {
            NodeError::Block(format!(
                "unsupported Ironwood JoinSplit[{js_index}] shape ({n_inputs}, {n_outputs})"
            ))
        })?;

        let mut nullifiers = Vec::with_capacity(n_inputs);
        for _ in 0..n_inputs {
            let nf = cursor.array::<32>("JoinSplit nullifier")?;
            if !seen_nullifiers.insert(nf) {
                return Err(NodeError::Block(
                    "duplicate nullifier across IronwoodJoinSplit bundle".into(),
                ));
            }
            nullifiers.push(nf);
        }

        let value_balance = cursor.i64_le("JoinSplit value_balance")?;
        check_money_range(value_balance, "JoinSplit")?;
        total_balance += i128::from(value_balance);

        let mut outputs = Vec::with_capacity(n_outputs);
        for _ in 0..n_outputs {
            let cmx = cursor.array::<32>("JoinSplit output cmx")?;
            let ephemeral_key = cursor.array::<32>("JoinSplit output ephemeralKey")?;
            let enc_ciphertext =
                cursor.array::<FULL_ENC_CIPHERTEXT_BYTES>("JoinSplit output encCiphertext")?;
            let out_ciphertext =
                cursor.array::<OUT_CIPHERTEXT_BYTES>("JoinSplit output outCiphertext")?;
            outputs.push(ParsedOutput {
                cmx,
                ephemeral_key,
                enc_ciphertext,
                out_ciphertext,
            });
        }

        total_outputs = total_outputs
            .checked_add(n_outputs)
            .ok_or_else(|| NodeError::Block("IronwoodJoinSplit output count overflow".into()))?;
        joinsplits.push(ParsedJoinSplit {
            shape,
            nullifiers,
            value_balance,
            outputs,
        });
    }

    let total_balance_i64 = i64::try_from(total_balance)
        .map_err(|_| NodeError::Block("IronwoodJoinSplit total balance overflow".into()))?;
    check_money_range(total_balance_i64, "IronwoodJoinSplit total")?;
    if let Some(delta) = expected_delta
        && total_balance_i64 != delta
    {
        return Err(NodeError::Block(format!(
            "IronwoodJoinSplit value balance sum {total_balance_i64} != mValuePoolDeltas {delta}"
        )));
    }

    let tag_byte = cursor.u8("IronwoodJoinSplit tag")?;
    let commitment: Option<[u8; 64]> = match tag_byte {
        PAYMENT_TAG => None,
        KEY_SWITCH_TAG => Some(cursor.array::<64>("IronwoodJoinSplit key commitment")?),
        other => {
            return Err(NodeError::Block(format!(
                "invalid IronwoodJoinSplit tag byte 0x{other:02x}"
            )));
        }
    };

    let is_key_switch = commitment.is_some();
    for (js_index, js) in joinsplits.iter().enumerate() {
        if (js.shape == JoinSplitShape::KeySwitch10x2) != is_key_switch {
            return Err(NodeError::Block(format!(
                "IronwoodJoinSplit[{js_index}] shape {:?} disagrees with bundle tag 0x{tag_byte:02x}",
                js.shape
            )));
        }
    }

    let expected_payload_bytes = total_outputs
        .checked_mul(OPAQUE_PAYLOAD_LEN)
        .ok_or_else(|| NodeError::Block("IronwoodJoinSplit payload length overflow".into()))?;
    let payload_bytes = cursor.bytes;
    if payload_bytes.len() != expected_payload_bytes {
        return Err(NodeError::Block(format!(
            "IronwoodJoinSplit opaque payload section length {} != {} ({total_outputs} * {OPAQUE_PAYLOAD_LEN})",
            payload_bytes.len(),
            expected_payload_bytes
        )));
    }

    if let Some(auth_slice) = auth_bytes {
        validate_joinsplit_auth(auth_slice, joinsplits.len(), is_key_switch)?;
    }

    // Compute common #1456 `ZTxIdIrnJSpl_Hsh` effects digest.
    let mut compact_hasher = Blake2bParams::new()
        .hash_length(32)
        .personal(b"ZTxIdIrnJSplCHsh")
        .to_state();
    let mut memos_hasher = Blake2bParams::new()
        .hash_length(32)
        .personal(b"ZTxIdIrnJSplMHsh")
        .to_state();
    let mut rest_hasher = Blake2bParams::new()
        .hash_length(32)
        .personal(b"ZTxIdIrnJSplNHsh")
        .to_state();

    let mut size_buf = Vec::with_capacity(18);
    for js in &joinsplits {
        for nf in &js.nullifiers {
            compact_hasher.update(nf);
        }
        size_buf.clear();
        write_compact_size(&mut size_buf, js.nullifiers.len());
        write_compact_size(&mut size_buf, js.outputs.len());
        rest_hasher.update(&size_buf);
        rest_hasher.update(&js.value_balance.to_le_bytes());
        for out in &js.outputs {
            let (note, tail) = out.enc_ciphertext.split_at(COMPACT_CIPHERTEXT_PREFIX_BYTES);
            let (memo, poly_tag) = tail.split_at(MEMO_BYTES);
            compact_hasher.update(&out.cmx);
            compact_hasher.update(&out.ephemeral_key);
            compact_hasher.update(note);
            memos_hasher.update(memo);
            rest_hasher.update(poly_tag);
            rest_hasher.update(&out.out_ciphertext);
        }
    }

    let payload_chunks: Vec<&[u8]> = payload_bytes.chunks_exact(OPAQUE_PAYLOAD_LEN).collect();
    let payloads_digest = ironwood_opaque_payload_digest(&payload_chunks)?;

    let mut effects_hasher = Blake2bParams::new()
        .hash_length(32)
        .personal(b"ZTxIdIrnJSpl_Hsh")
        .to_state();
    effects_hasher.update(compact_hasher.finalize().as_bytes());
    effects_hasher.update(memos_hasher.finalize().as_bytes());
    effects_hasher.update(rest_hasher.finalize().as_bytes());
    effects_hasher.update(&[tag_byte]);
    if let Some(ref comm) = commitment {
        effects_hasher.update(comm);
    }
    effects_hasher.update(&payloads_digest);
    let effects_digest: [u8; 32] = effects_hasher
        .finalize()
        .as_bytes()
        .try_into()
        .expect("BLAKE2b-256 outputs 32 bytes");

    // Emit outputs in JoinSplit order, then output order; pairing restarts at input 0 per JoinSplit.
    let mut outputs = Vec::with_capacity(total_outputs);
    let mut payload_iter = payload_chunks.into_iter();
    for js in joinsplits {
        for (out, nf) in js.outputs.into_iter().zip(js.nullifiers) {
            let payload = payload_iter
                .next()
                .expect("payload count equals total JoinSplit output count");
            let mut enc_ciphertext_prefix = [0u8; COMPACT_CIPHERTEXT_PREFIX_BYTES];
            enc_ciphertext_prefix
                .copy_from_slice(&out.enc_ciphertext[..COMPACT_CIPHERTEXT_PREFIX_BYTES]);
            outputs.push(DecodedJoinSplitOutput {
                nullifier: nf,
                cmx: out.cmx,
                ephemeral_key: out.ephemeral_key,
                enc_ciphertext_prefix,
                opaque_payload: payload.to_vec(),
            });
        }
    }

    Ok(DecodedJoinSplitBundle {
        outputs,
        effects_digest,
    })
}

fn validate_joinsplit_auth(
    auth_bytes: &[u8],
    joinsplit_count: usize,
    is_key_switch: bool,
) -> Result<(), NodeError> {
    let mut cursor = Cursor::new(auth_bytes);
    let _anchor = cursor.array::<32>("IronwoodJoinSplit anchor")?;
    for js_index in 0..joinsplit_count {
        let proof = cursor.var_bytes("IronwoodJoinSplit proof")?;
        if proof.is_empty() {
            return Err(NodeError::Block(format!(
                "IronwoodJoinSplit[{js_index}] proof is empty"
            )));
        }
    }
    if is_key_switch {
        let auth = cursor.var_bytes("IronwoodJoinSplit key switch authorization")?;
        if auth.is_empty() {
            return Err(NodeError::Block(
                "IronwoodJoinSplit key switch authorization proof is empty".into(),
            ));
        }
    }
    if cursor.remaining() != 0 {
        return Err(NodeError::Block(format!(
            "IronwoodJoinSplit auth bundle has {} trailing bytes",
            cursor.remaining()
        )));
    }
    Ok(())
}
