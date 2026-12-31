//! Fixed `1,690 B` Payment Discovery output codec (`compact_kemeleon_ct(1,658) || tag(32)`),
//! `1,690 B` padded base ML-KEM output codec, and `1,858 B` [`DiscoveryEntry`] PIR slot
//! record codec (carrying global `action_pos` and the `148 B` compact Ironwood output prefix).

use std::fmt;

use subtle::ConstantTimeEq;

use super::discovery_tag::{DiscoveryLookup, DiscoveryTag};
use crate::crypto::EnhancePirHandoff;
use crate::protocol::{
    opaque_payload_entry_hash, COMPACT_CIPHERTEXT_PREFIX_BYTES, DISCOVERY_ACTION_BYTES,
    DISCOVERY_ENTRY_BYTES, DISCOVERY_TAG_BYTES, DISCOVERY_TRAILING_METADATA_BYTES,
    KEM_CIPHERTEXT_BYTES, REGISTRATION_MAGIC,
};

const CT_END: usize = KEM_CIPHERTEXT_BYTES as usize; // 1658
const PAYLOAD_END: usize = DISCOVERY_ACTION_BYTES as usize; // 1690
const HEIGHT_END: usize = PAYLOAD_END + 4; // 1694
const TX_IDX_END: usize = HEIGHT_END + 4; // 1698
const ACT_IDX_END: usize = TX_IDX_END + 4; // 1702
const ACT_POS_END: usize = ACT_IDX_END + 8; // 1710
const NF_END: usize = ACT_POS_END + 32; // 1742
const CMX_END: usize = NF_END + 32; // 1774
const EPK_END: usize = CMX_END + 32; // 1806
const ENC_PREFIX_END: usize = EPK_END + COMPACT_CIPHERTEXT_PREFIX_BYTES as usize; // 1858

/// Compact action metadata packed into each [`DiscoveryEntry`].
#[derive(Copy, Clone, Eq, PartialEq, Debug)]
pub struct DiscoveryCompactContext {
    /// Global Ironwood note commitment-tree position (key for Enhance PIR).
    pub action_pos: u64,
    /// Action input nullifier (32 bytes).
    pub nullifier: [u8; 32],
    /// Extracted note commitment `cmx` (32 bytes).
    pub cmx: [u8; 32],
    /// Ephemeral public key `ephemeralKey` (32 bytes).
    pub ephemeral_key: [u8; 32],
    /// Compact `encCiphertext[0..52]` prefix (52 bytes).
    pub enc_ciphertext_prefix: [u8; COMPACT_CIPHERTEXT_PREFIX_BYTES as usize],
}

/// Zero-copy borrowed view of a valid `1,690`-byte non-`"ZKR1"` discovery output payload
/// (`compact_kemeleon_ct(1,658) || tag(32)`).
#[derive(Copy, Clone, Eq, PartialEq, Debug)]
pub struct DiscoveryPayloadRef<'a> {
    kem_ciphertext: &'a [u8; KEM_CIPHERTEXT_BYTES as usize],
    tag: DiscoveryTag,
}

impl<'a> DiscoveryPayloadRef<'a> {
    /// Returns the borrowed 1,658-byte compact Kemeleon-encoded ML-KEM-1024 ciphertext
    /// (`opaquePayload[0..1658]`).
    #[inline]
    pub const fn kem_ciphertext(&self) -> &'a [u8; KEM_CIPHERTEXT_BYTES as usize] {
        self.kem_ciphertext
    }

    /// Returns the 32-byte discovery tag (`opaquePayload[1658..1690]`).
    #[inline]
    pub const fn tag(&self) -> DiscoveryTag {
        self.tag
    }

    /// Returns the leading 16-byte PIR lookup prefix (`opaquePayload[1658..1674]`).
    #[inline]
    pub fn lookup(&self) -> DiscoveryLookup {
        self.tag.lookup()
    }

    /// Materializes an owned [`DiscoveryEntry`] stamped with chain coordinates,
    /// global commitment-tree `action_pos`, and the `148 B` compact action prefix.
    pub fn to_entry(
        &self,
        height: u32,
        tx_index: u32,
        action_index: u32,
        compact: DiscoveryCompactContext,
    ) -> DiscoveryEntry {
        DiscoveryEntry {
            kem_ciphertext: *self.kem_ciphertext,
            tag: self.tag,
            height,
            tx_index,
            action_index,
            action_pos: compact.action_pos,
            nullifier: compact.nullifier,
            cmx: compact.cmx,
            ephemeral_key: compact.ephemeral_key,
            enc_ciphertext_prefix: compact.enc_ciphertext_prefix,
        }
    }
}

/// Deterministic outcome of parsing one NU9 Hinoki Ironwood JoinSplit output's opaque payload
/// bytes as a fixed `1,690`-byte non-`"ZKR1"` Payment Discovery entry.
#[derive(Copy, Clone, Eq, PartialEq, Debug)]
pub enum DiscoveryActionOutcome<'a> {
    /// Length != `DISCOVERY_ACTION_BYTES (1,690)` or prefixed with `"ZKR1"`: ignore.
    Ignored,
    /// Non-`"ZKR1"` `1,690`-byte `compact_kemeleon_ct(1,658) || tag(32)` discovery payload.
    Valid(DiscoveryPayloadRef<'a>),
}

/// Returns `true` iff `kem_ciphertext` does not collide with the reserved 4-byte `"ZKR1"`
/// registration prefix (senders MUST re-encapsulate if this returns `false`, `p = 2^-32`).
#[inline]
pub fn kem_ciphertext_avoids_reserved_prefix(
    kem_ciphertext: &[u8; KEM_CIPHERTEXT_BYTES as usize],
) -> bool {
    !kem_ciphertext.starts_with(&REGISTRATION_MAGIC)
}

/// Parses one Ironwood JoinSplit output's opaque payload bytes as a fixed `1,690 B` non-`"ZKR1"`
/// discovery payload (`compact_kemeleon_ct(1,658) || tag(32)`) without heap allocation.
pub fn parse_discovery_action(opaque_bytes: &[u8]) -> DiscoveryActionOutcome<'_> {
    if opaque_bytes.len() != PAYLOAD_END || opaque_bytes.starts_with(&REGISTRATION_MAGIC) {
        return DiscoveryActionOutcome::Ignored;
    }

    let kem_ciphertext: &[u8; KEM_CIPHERTEXT_BYTES as usize] = opaque_bytes[0..CT_END]
        .try_into()
        .expect("ciphertext slice equals KEM_CIPHERTEXT_BYTES");
    let mut tag_bytes = [0u8; DISCOVERY_TAG_BYTES as usize];
    tag_bytes.copy_from_slice(&opaque_bytes[CT_END..PAYLOAD_END]);

    DiscoveryActionOutcome::Valid(DiscoveryPayloadRef {
        kem_ciphertext,
        tag: DiscoveryTag::from_bytes(tag_bytes),
    })
}

/// Encodes a fixed discovery output (`compact_kemeleon_ct(1,658) || tag(32)`, `1,690 B`).
pub fn encode_discovery_action(
    kem_ciphertext: &[u8; KEM_CIPHERTEXT_BYTES as usize],
    tag: DiscoveryTag,
) -> [u8; DISCOVERY_ACTION_BYTES as usize] {
    let mut out = [0u8; DISCOVERY_ACTION_BYTES as usize];
    encode_discovery_action_into(kem_ciphertext, tag, &mut out);
    out
}

/// Encodes a fixed discovery output directly into a `1,690`-byte output buffer.
pub fn encode_discovery_action_into(
    kem_ciphertext: &[u8; KEM_CIPHERTEXT_BYTES as usize],
    tag: DiscoveryTag,
    out: &mut [u8; DISCOVERY_ACTION_BYTES as usize],
) {
    out[0..CT_END].copy_from_slice(kem_ciphertext);
    out[CT_END..PAYLOAD_END].copy_from_slice(tag.as_bytes());
}

/// Encodes a `1,690`-byte mixed-bundle base ML-KEM payment output
/// (`compact_kemeleon_ct(1,658) || trailing_filler(32)`).
pub fn encode_padded_base_kem_action(
    kem_ciphertext: &[u8; KEM_CIPHERTEXT_BYTES as usize],
    trailing_filler: &[u8; DISCOVERY_TRAILING_METADATA_BYTES as usize],
) -> [u8; DISCOVERY_ACTION_BYTES as usize] {
    let mut out = [0u8; DISCOVERY_ACTION_BYTES as usize];
    encode_padded_base_kem_action_into(kem_ciphertext, trailing_filler, &mut out);
    out
}

/// Encodes a `1,690`-byte mixed-bundle base ML-KEM payment output directly into `out`.
pub fn encode_padded_base_kem_action_into(
    kem_ciphertext: &[u8; KEM_CIPHERTEXT_BYTES as usize],
    trailing_filler: &[u8; DISCOVERY_TRAILING_METADATA_BYTES as usize],
    out: &mut [u8; DISCOVERY_ACTION_BYTES as usize],
) {
    out[0..CT_END].copy_from_slice(kem_ciphertext);
    out[CT_END..PAYLOAD_END].copy_from_slice(trailing_filler);
}

/// Fixed `1,858`-byte Discovery PIR entry:
/// `compact_kemeleon_ct(1,658) || tag(32) || height(4) || tx_index(4) || action_index(4)
///  || action_pos(8) || nullifier(32) || cmx(32) || ephemeral_key(32) || enc_ciphertext_prefix(52)`.
///
/// Enables zero-compact-scan note discovery and zero-`GetTransaction` memo recovery via
/// `wallet-pir` Enhance PIR (`/enhance/v1/query`, keyed by `action_pos`).
#[derive(Clone, Eq, PartialEq)]
pub struct DiscoveryEntry {
    /// 1,658-byte compact Kemeleon-encoded ML-KEM-1024 ciphertext (`opaquePayload[0..1658]`).
    pub kem_ciphertext: [u8; KEM_CIPHERTEXT_BYTES as usize],
    /// 32-byte non-zero discovery tag (`opaquePayload[1658..1690]`).
    pub tag: DiscoveryTag,
    /// Canonical block height at which this output was mined.
    pub height: u32,
    /// Transaction index within the block, where the coinbase is 0.
    pub tx_index: u32,
    /// Zero-based JoinSplit output ordinal within the transaction's `(4, 1)` bundle
    /// (JoinSplit order, then output order).
    pub action_index: u32,
    /// Global Ironwood note commitment-tree position (key for `/enhance/v1/query`).
    pub action_pos: u64,
    /// Action input nullifier (32 bytes).
    pub nullifier: [u8; 32],
    /// Extracted note commitment `cmx` (32 bytes).
    pub cmx: [u8; 32],
    /// Ephemeral public key `ephemeralKey` (32 bytes).
    pub ephemeral_key: [u8; 32],
    /// Compact `encCiphertext[0..52]` prefix (52 bytes).
    pub enc_ciphertext_prefix: [u8; COMPACT_CIPHERTEXT_PREFIX_BYTES as usize],
}

impl DiscoveryEntry {
    /// Canonical chain ordinal `(height, tx_index, action_index)`.
    #[inline]
    pub const fn ordinal(&self) -> (u32, u32, u32) {
        (self.height, self.tx_index, self.action_index)
    }

    /// Returns the leading 16-byte PIR lookup prefix of this entry's [`DiscoveryTag`].
    #[inline]
    pub fn lookup(&self) -> DiscoveryLookup {
        self.tag.lookup()
    }

    /// Canonical row and spill sort key `(tag, height, tx_index, action_index)`.
    ///
    /// Because [`DiscoveryTag`] is ordered lexicographically and begins with its 16-byte
    /// [`DiscoveryLookup`] prefix, sorting by `sort_key` groups all entries sharing a
    /// 16-byte lookup contiguously in deterministic `(lookup, bind_suffix, ordinal)` order.
    #[inline]
    pub const fn sort_key(&self) -> (DiscoveryTag, u32, u32, u32) {
        (self.tag, self.height, self.tx_index, self.action_index)
    }

    /// Constant-time check that this entry's full 32-byte tag equals `expected`.
    #[inline]
    pub fn matches_full_tag(&self, expected: &crate::crypto::delivery_tags::Tag) -> bool {
        bool::from(self.tag.as_bytes().ct_eq(expected))
    }

    /// Returns `true` iff this entry is valid for placement (`height > 0`, ensuring
    /// no valid occupied slot can collide with an all-zero empty slot while allowing
    /// any 32-byte `tag`, including all-zero tags).
    #[inline]
    pub fn is_valid_non_empty(&self) -> bool {
        self.height > 0
    }

    /// Returns `true` iff every field encodes to zero bytes.
    pub fn is_all_zero(&self) -> bool {
        self.height == 0
            && self.tx_index == 0
            && self.action_index == 0
            && self.action_pos == 0
            && self.tag.is_zero()
            && self.kem_ciphertext.iter().all(|&b| b == 0)
            && self.nullifier.iter().all(|&b| b == 0)
            && self.cmx.iter().all(|&b| b == 0)
            && self.ephemeral_key.iter().all(|&b| b == 0)
            && self.enc_ciphertext_prefix.iter().all(|&b| b == 0)
    }

    /// Reconstructs the exact `1,690`-byte on-chain `opaquePayload` (`compact_kemeleon_ct || tag`).
    pub fn opaque_payload_bytes(&self) -> [u8; DISCOVERY_ACTION_BYTES as usize] {
        encode_discovery_action(&self.kem_ciphertext, self.tag)
    }

    /// Builds the [`EnhancePirHandoff`] for local compact 52 B trial decryption and private
    /// Enhance PIR (`/enhance/v1/query`) memo retrieval by `action_pos`.
    pub fn to_enhance_handoff(&self) -> EnhancePirHandoff {
        let opaque_payload = self.opaque_payload_bytes();
        let payload_leaf_hash =
            opaque_payload_entry_hash(&opaque_payload).expect("opaque payload is fixed 1,690 B");
        EnhancePirHandoff {
            action_pos: self.action_pos,
            nullifier: self.nullifier,
            cmx: self.cmx,
            ephemeral_key: self.ephemeral_key,
            enc_ciphertext_prefix: self.enc_ciphertext_prefix,
            opaque_payload,
            payload_leaf_hash,
        }
    }

    /// Encodes this entry into a fixed `1,858`-byte slot buffer.
    pub fn encode_into(&self, out: &mut [u8; DISCOVERY_ENTRY_BYTES as usize]) {
        debug_assert_eq!(ENC_PREFIX_END, DISCOVERY_ENTRY_BYTES as usize);
        out[0..CT_END].copy_from_slice(&self.kem_ciphertext);
        out[CT_END..PAYLOAD_END].copy_from_slice(self.tag.as_bytes());
        out[PAYLOAD_END..HEIGHT_END].copy_from_slice(&self.height.to_le_bytes());
        out[HEIGHT_END..TX_IDX_END].copy_from_slice(&self.tx_index.to_le_bytes());
        out[TX_IDX_END..ACT_IDX_END].copy_from_slice(&self.action_index.to_le_bytes());
        out[ACT_IDX_END..ACT_POS_END].copy_from_slice(&self.action_pos.to_le_bytes());
        out[ACT_POS_END..NF_END].copy_from_slice(&self.nullifier);
        out[NF_END..CMX_END].copy_from_slice(&self.cmx);
        out[CMX_END..EPK_END].copy_from_slice(&self.ephemeral_key);
        out[EPK_END..ENC_PREFIX_END].copy_from_slice(&self.enc_ciphertext_prefix);
    }

    /// Encodes this entry into an owned `1,858`-byte array.
    pub fn to_bytes(&self) -> [u8; DISCOVERY_ENTRY_BYTES as usize] {
        let mut out = [0u8; DISCOVERY_ENTRY_BYTES as usize];
        self.encode_into(&mut out);
        out
    }

    /// Decodes a fixed `1,858`-byte slot buffer into a [`DiscoveryEntry`].
    pub fn decode(slot: &[u8; DISCOVERY_ENTRY_BYTES as usize]) -> Self {
        let mut kem_ciphertext = [0u8; KEM_CIPHERTEXT_BYTES as usize];
        let mut tag_bytes = [0u8; DISCOVERY_TAG_BYTES as usize];
        let mut nullifier = [0u8; 32];
        let mut cmx = [0u8; 32];
        let mut ephemeral_key = [0u8; 32];
        let mut enc_ciphertext_prefix = [0u8; COMPACT_CIPHERTEXT_PREFIX_BYTES as usize];

        kem_ciphertext.copy_from_slice(&slot[0..CT_END]);
        tag_bytes.copy_from_slice(&slot[CT_END..PAYLOAD_END]);
        let height = u32::from_le_bytes(slot[PAYLOAD_END..HEIGHT_END].try_into().expect("4 B"));
        let tx_index = u32::from_le_bytes(slot[HEIGHT_END..TX_IDX_END].try_into().expect("4 B"));
        let action_index =
            u32::from_le_bytes(slot[TX_IDX_END..ACT_IDX_END].try_into().expect("4 B"));
        let action_pos =
            u64::from_le_bytes(slot[ACT_IDX_END..ACT_POS_END].try_into().expect("8 B"));
        nullifier.copy_from_slice(&slot[ACT_POS_END..NF_END]);
        cmx.copy_from_slice(&slot[NF_END..CMX_END]);
        ephemeral_key.copy_from_slice(&slot[CMX_END..EPK_END]);
        enc_ciphertext_prefix.copy_from_slice(&slot[EPK_END..ENC_PREFIX_END]);

        Self {
            kem_ciphertext,
            tag: DiscoveryTag::from_bytes(tag_bytes),
            height,
            tx_index,
            action_index,
            action_pos,
            nullifier,
            cmx,
            ephemeral_key,
            enc_ciphertext_prefix,
        }
    }
}

impl fmt::Debug for DiscoveryEntry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DiscoveryEntry")
            .field("tag", &self.tag)
            .field("height", &self.height)
            .field("tx_index", &self.tx_index)
            .field("action_index", &self.action_index)
            .field("action_pos", &self.action_pos)
            .finish()
    }
}
