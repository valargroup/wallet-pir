//! Prefix-free `1,120 B` Payment Discovery action codec (`kem_ct(1,088) || tag(16) || hint(16)`),
//! `1,120 B` padded base ML-KEM action codec (`kem_ct(1,088) || filler(32)`), and `1,132 B`
//! [`DiscoveryEntry`] PIR slot record codec.

use std::fmt;

use super::discovery_tag::DiscoveryTag;
use crate::protocol::{
    DISCOVERY_ACTION_BYTES, DISCOVERY_COORD_BYTES, DISCOVERY_ENTRY_BYTES, DISCOVERY_HINT_BYTES,
    DISCOVERY_TAG_BYTES, DISCOVERY_TRAILING_METADATA_BYTES, KEM_CIPHERTEXT_BYTES,
};

/// Zero-copy borrowed view of a valid `1,120`-byte prefix-free discovery action payload
/// (`kem_ct(1,088) || tag(16) || hint(16)`).
#[derive(Copy, Clone, Eq, PartialEq, Debug)]
pub struct DiscoveryPayloadRef<'a> {
    kem_ciphertext: &'a [u8; KEM_CIPHERTEXT_BYTES as usize],
    tag: DiscoveryTag,
    hint: &'a [u8; DISCOVERY_HINT_BYTES as usize],
}

impl<'a> DiscoveryPayloadRef<'a> {
    /// Returns the borrowed 1,088-byte ML-KEM-768 ciphertext (`vOpaquePayloads[i][0..1088]`).
    #[inline]
    pub const fn kem_ciphertext(&self) -> &'a [u8; KEM_CIPHERTEXT_BYTES as usize] {
        self.kem_ciphertext
    }

    /// Returns the 16-byte discovery tag (`vOpaquePayloads[i][1088..1104]`).
    #[inline]
    pub const fn tag(&self) -> DiscoveryTag {
        self.tag
    }

    /// Returns the borrowed 16-byte encrypted hint (`vOpaquePayloads[i][1104..1120]`).
    #[inline]
    pub const fn hint(&self) -> &'a [u8; DISCOVERY_HINT_BYTES as usize] {
        self.hint
    }

    /// Materializes an owned [`DiscoveryEntry`] stamped with canonical chain coordinates.
    pub fn to_entry(&self, height: u32, tx_index: u32, action_index: u32) -> DiscoveryEntry {
        DiscoveryEntry {
            kem_ciphertext: *self.kem_ciphertext,
            tag: self.tag,
            hint: *self.hint,
            height,
            tx_index,
            action_index,
        }
    }
}

/// Deterministic outcome of parsing one NU9 Ironwood action's `vOpaquePayloads[i]` bytes as a
/// prefix-free `opaquePayloadLen = 1,120` Payment Discovery entry
/// (`kem_ct(1,088) || tag(16) || hint(16)`).
#[derive(Copy, Clone, Eq, PartialEq, Debug)]
pub enum DiscoveryActionOutcome<'a> {
    /// Length != `DISCOVERY_ACTION_BYTES (1,120)` (e.g. `1,088 B` base ML-KEM or `1,188 B`
    /// `ZKR1` registration): ignore.
    Ignored,
    /// Prefix-free `1,120`-byte `kem_ct(1,088) || tag(16) || hint(16)` discovery payload.
    Valid(DiscoveryPayloadRef<'a>),
}

/// Parses one Ironwood action's `vOpaquePayloads[i]` bytes as a prefix-free `1,120 B` discovery
/// payload (`kem_ct(1,088) || tag(16) || hint(16)`) without heap allocation.
pub fn parse_discovery_action(opaque_bytes: &[u8]) -> DiscoveryActionOutcome<'_> {
    let expected_len = DISCOVERY_ACTION_BYTES as usize;
    if opaque_bytes.len() != expected_len {
        return DiscoveryActionOutcome::Ignored;
    }

    let ct_end = KEM_CIPHERTEXT_BYTES as usize;
    let tag_end = ct_end + DISCOVERY_TAG_BYTES as usize;

    let kem_ciphertext: &[u8; KEM_CIPHERTEXT_BYTES as usize] = opaque_bytes[0..ct_end]
        .try_into()
        .expect("ciphertext slice equals KEM_CIPHERTEXT_BYTES");
    let mut tag_bytes = [0u8; DISCOVERY_TAG_BYTES as usize];
    tag_bytes.copy_from_slice(&opaque_bytes[ct_end..tag_end]);
    let hint: &[u8; DISCOVERY_HINT_BYTES as usize] = opaque_bytes[tag_end..expected_len]
        .try_into()
        .expect("hint slice equals DISCOVERY_HINT_BYTES");

    DiscoveryActionOutcome::Valid(DiscoveryPayloadRef {
        kem_ciphertext,
        tag: DiscoveryTag::from_bytes(tag_bytes),
        hint,
    })
}

/// Encodes a prefix-free discovery action (`kem_ct(1,088) || tag(16) || hint(16)`, `1,120 B`).
pub fn encode_discovery_action(
    kem_ciphertext: &[u8; KEM_CIPHERTEXT_BYTES as usize],
    tag: DiscoveryTag,
    hint: &[u8; DISCOVERY_HINT_BYTES as usize],
) -> [u8; DISCOVERY_ACTION_BYTES as usize] {
    let mut out = [0u8; DISCOVERY_ACTION_BYTES as usize];
    encode_discovery_action_into(kem_ciphertext, tag, hint, &mut out);
    out
}

/// Encodes a prefix-free discovery action (`kem_ct(1,088) || tag(16) || hint(16)`) directly
/// into a `1,120`-byte output buffer.
pub fn encode_discovery_action_into(
    kem_ciphertext: &[u8; KEM_CIPHERTEXT_BYTES as usize],
    tag: DiscoveryTag,
    hint: &[u8; DISCOVERY_HINT_BYTES as usize],
    out: &mut [u8; DISCOVERY_ACTION_BYTES as usize],
) {
    let ct_end = KEM_CIPHERTEXT_BYTES as usize;
    let tag_end = ct_end + DISCOVERY_TAG_BYTES as usize;
    out[0..ct_end].copy_from_slice(kem_ciphertext);
    out[ct_end..tag_end].copy_from_slice(tag.as_bytes());
    out[tag_end..DISCOVERY_ACTION_BYTES as usize].copy_from_slice(hint);
}

/// Encodes a `1,120`-byte mixed-bundle base ML-KEM payment action
/// (`kem_ct(1,088) || trailing_filler(32)`) for paying a non-PIR recipient inside an
/// `opaquePayloadLen = 1,120` Ironwood bundle.
pub fn encode_padded_base_kem_action(
    kem_ciphertext: &[u8; KEM_CIPHERTEXT_BYTES as usize],
    trailing_filler: &[u8; DISCOVERY_TRAILING_METADATA_BYTES as usize],
) -> [u8; DISCOVERY_ACTION_BYTES as usize] {
    let mut out = [0u8; DISCOVERY_ACTION_BYTES as usize];
    encode_padded_base_kem_action_into(kem_ciphertext, trailing_filler, &mut out);
    out
}

/// Encodes a `1,120`-byte mixed-bundle base ML-KEM payment action directly into `out`.
pub fn encode_padded_base_kem_action_into(
    kem_ciphertext: &[u8; KEM_CIPHERTEXT_BYTES as usize],
    trailing_filler: &[u8; DISCOVERY_TRAILING_METADATA_BYTES as usize],
    out: &mut [u8; DISCOVERY_ACTION_BYTES as usize],
) {
    let ct_end = KEM_CIPHERTEXT_BYTES as usize;
    out[0..ct_end].copy_from_slice(kem_ciphertext);
    out[ct_end..DISCOVERY_ACTION_BYTES as usize].copy_from_slice(trailing_filler);
}

/// Fixed `1,132`-byte Discovery PIR entry whose leading `1,120` bytes are verbatim
/// `vOpaquePayloads[i]` (`kem_ct(1,088) || tag(16) || hint(16)`), followed by canonical chain
/// coordinates (`height(4) || tx_index(4) || action_index(4)`).
#[derive(Clone, Eq, PartialEq)]
pub struct DiscoveryEntry {
    /// 1,088-byte ML-KEM-768 ciphertext (`vOpaquePayloads[i][0..1088]`).
    pub kem_ciphertext: [u8; KEM_CIPHERTEXT_BYTES as usize],
    /// 16-byte discovery tag binding recipient address or bilateral channel
    /// (`vOpaquePayloads[i][1088..1104]`).
    pub tag: DiscoveryTag,
    /// 16-byte encrypted note/recovery hint (`vOpaquePayloads[i][1104..1120]`).
    pub hint: [u8; DISCOVERY_HINT_BYTES as usize],
    /// Canonical block height at which this action was mined.
    pub height: u32,
    /// Zero-based non-coinbase transaction index within the block.
    pub tx_index: u32,
    /// Zero-based Ironwood action index within the transaction's opaque payload bundle.
    pub action_index: u32,
}

impl DiscoveryEntry {
    /// Returns `true` iff every field of this entry encodes to zero bytes (indistinguishable
    /// from an unoccupied row slot).
    pub fn is_all_zero(&self) -> bool {
        self.height == 0
            && self.tx_index == 0
            && self.action_index == 0
            && self.tag.is_zero()
            && self.hint.iter().all(|&b| b == 0)
            && self.kem_ciphertext.iter().all(|&b| b == 0)
    }

    /// Reconstructs the exact `1,120`-byte on-chain `vOpaquePayloads[i]` bytes carried by this
    /// entry (`kem_ct(1,088) || tag(16) || hint(16)`).
    pub fn opaque_payload_bytes(&self) -> [u8; DISCOVERY_ACTION_BYTES as usize] {
        encode_discovery_action(&self.kem_ciphertext, self.tag, &self.hint)
    }

    /// Encodes this entry into a fixed `1,132`-byte slot buffer: verbatim `vOpaquePayloads[i]`
    /// (`0..1120`) followed by `height(4) || tx_index(4) || action_index(4)` (`1120..1132`).
    pub fn encode_into(&self, out: &mut [u8; DISCOVERY_ENTRY_BYTES as usize]) {
        let ct_end = KEM_CIPHERTEXT_BYTES as usize;
        let tag_end = ct_end + DISCOVERY_TAG_BYTES as usize;
        let payload_end = DISCOVERY_ACTION_BYTES as usize;
        let coord = DISCOVERY_COORD_BYTES as usize;
        let total = DISCOVERY_ENTRY_BYTES as usize;

        out[0..ct_end].copy_from_slice(&self.kem_ciphertext);
        out[ct_end..tag_end].copy_from_slice(self.tag.as_bytes());
        out[tag_end..payload_end].copy_from_slice(&self.hint);
        out[payload_end..(payload_end + coord)].copy_from_slice(&self.height.to_le_bytes());
        out[(payload_end + coord)..(payload_end + coord * 2)]
            .copy_from_slice(&self.tx_index.to_le_bytes());
        out[(payload_end + coord * 2)..total].copy_from_slice(&self.action_index.to_le_bytes());
    }

    /// Encodes this entry into an owned `1,132`-byte array.
    pub fn to_bytes(&self) -> [u8; DISCOVERY_ENTRY_BYTES as usize] {
        let mut out = [0u8; DISCOVERY_ENTRY_BYTES as usize];
        self.encode_into(&mut out);
        out
    }

    /// Decodes a `1,132`-byte discovery slot buffer into a [`DiscoveryEntry`].
    pub fn decode(bytes: &[u8; DISCOVERY_ENTRY_BYTES as usize]) -> Self {
        let ct_end = KEM_CIPHERTEXT_BYTES as usize;
        let tag_end = ct_end + DISCOVERY_TAG_BYTES as usize;
        let payload_end = DISCOVERY_ACTION_BYTES as usize;
        let coord = DISCOVERY_COORD_BYTES as usize;
        let total = DISCOVERY_ENTRY_BYTES as usize;

        let mut kem_ciphertext = [0u8; KEM_CIPHERTEXT_BYTES as usize];
        let mut tag_bytes = [0u8; DISCOVERY_TAG_BYTES as usize];
        let mut hint = [0u8; DISCOVERY_HINT_BYTES as usize];
        kem_ciphertext.copy_from_slice(&bytes[0..ct_end]);
        tag_bytes.copy_from_slice(&bytes[ct_end..tag_end]);
        hint.copy_from_slice(&bytes[tag_end..payload_end]);

        let height = u32::from_le_bytes(
            bytes[payload_end..(payload_end + coord)]
                .try_into()
                .expect("height bytes"),
        );
        let tx_index = u32::from_le_bytes(
            bytes[(payload_end + coord)..(payload_end + coord * 2)]
                .try_into()
                .expect("tx_index bytes"),
        );
        let action_index = u32::from_le_bytes(
            bytes[(payload_end + coord * 2)..total]
                .try_into()
                .expect("action_index bytes"),
        );

        Self {
            kem_ciphertext,
            tag: DiscoveryTag::from_bytes(tag_bytes),
            hint,
            height,
            tx_index,
            action_index,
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
            .finish()
    }
}
