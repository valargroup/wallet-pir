//! Payment Discovery tag (`DiscoveryTag`), adaptive span sealing predicate, and deterministic
//! row/session addressing.

use std::fmt;

use serde::{de, Deserialize, Deserializer, Serialize, Serializer};
use sha2::{Digest, Sha256};

use crate::error::ProtocolError;
use crate::protocol::{
    SessionId, DISCOVERY_PROTOCOL_ID, DISCOVERY_ROW_DOMAIN, DISCOVERY_SESSION_ID_DOMAIN,
    DISCOVERY_SPAN_BLOCKS_MAX, DISCOVERY_SPAN_ENTRIES_HARD_MAX, DISCOVERY_SPAN_ENTRIES_TARGET,
    DISCOVERY_TAG_BYTES, TABLE_ROWS_COUNT,
};

/// 16-byte (`128`-bit) discovery tag carried in prefix-free discovery actions.
#[derive(Copy, Clone, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub struct DiscoveryTag([u8; DISCOVERY_TAG_BYTES as usize]);

impl DiscoveryTag {
    /// Wraps raw 16-byte discovery tag bytes.
    #[inline]
    pub const fn from_bytes(bytes: [u8; DISCOVERY_TAG_BYTES as usize]) -> Self {
        Self(bytes)
    }

    /// Parses a [`DiscoveryTag`] from an untrusted byte slice of exact length 16.
    pub fn from_slice(slice: &[u8]) -> Result<Self, ProtocolError> {
        let bytes: [u8; DISCOVERY_TAG_BYTES as usize] =
            slice.try_into().map_err(|_| ProtocolError::InvalidLength {
                context: "DiscoveryTag",
                expected_bytes: DISCOVERY_TAG_BYTES,
                actual_bytes: slice.len() as u64,
            })?;
        Ok(Self(bytes))
    }

    /// Returns the underlying 16-byte tag array.
    #[inline]
    pub const fn as_bytes(&self) -> &[u8; DISCOVERY_TAG_BYTES as usize] {
        &self.0
    }

    /// Returns `true` iff all 16 bytes of the tag are zero.
    #[inline]
    pub fn is_zero(&self) -> bool {
        self.0.iter().all(|&b| b == 0)
    }

    /// Encodes the tag as a canonical 32-character lowercase hexadecimal string.
    pub fn to_hex(&self) -> String {
        hex::encode(self.0)
    }

    /// Decodes a canonical 32-character lowercase hexadecimal string into a [`DiscoveryTag`].
    ///
    /// Rejects non-32-character inputs and uppercase hex characters.
    pub fn from_hex(input: &str) -> Result<Self, ProtocolError> {
        if input.len() != (DISCOVERY_TAG_BYTES as usize) * 2
            || !input
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        {
            return Err(ProtocolError::InvalidHex {
                context: "DiscoveryTag",
            });
        }
        let mut bytes = [0u8; DISCOVERY_TAG_BYTES as usize];
        hex::decode_to_slice(input, &mut bytes).map_err(|_| ProtocolError::InvalidHex {
            context: "DiscoveryTag",
        })?;
        Ok(Self(bytes))
    }
}

impl fmt::Debug for DiscoveryTag {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "DiscoveryTag({})", self.to_hex())
    }
}

impl fmt::Display for DiscoveryTag {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.to_hex())
    }
}

impl Serialize for DiscoveryTag {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(&self.to_hex())
    }
}

impl<'de> Deserialize<'de> for DiscoveryTag {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        struct TagVisitor;
        impl de::Visitor<'_> for TagVisitor {
            type Value = DiscoveryTag;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("a 32-character lowercase hexadecimal discovery tag")
            }

            fn visit_str<E>(self, value: &str) -> Result<Self::Value, E>
            where
                E: de::Error,
            {
                DiscoveryTag::from_hex(value).map_err(E::custom)
            }
        }
        deserializer.deserialize_str(TagVisitor)
    }
}

/// Returns `true` iff an adaptive Discovery PIR span covering inclusive block range
/// `[start_height, end_height]` with `total_indexed_count` (`entries_count + overflow_count`)
/// valid discovery actions has reached its deterministic count-or-day sealing trigger
/// (`>= 10,000` actions OR `>= 3,456` blocks).
///
/// Fails closed if `start_height > end_height`, `total_indexed_count` exceeds
/// [`DISCOVERY_SPAN_ENTRIES_HARD_MAX`], or the block span exceeds [`DISCOVERY_SPAN_BLOCKS_MAX`].
pub fn is_discovery_span_sealed(
    start_height: u32,
    end_height: u32,
    total_indexed_count: u32,
) -> Result<bool, ProtocolError> {
    if start_height > end_height {
        return Err(ProtocolError::InvalidMapInvariant {
            reason: "span start_height exceeds end_height",
        });
    }
    if total_indexed_count > DISCOVERY_SPAN_ENTRIES_HARD_MAX {
        return Err(ProtocolError::InvalidMapInvariant {
            reason: "span indexed count exceeds DISCOVERY_SPAN_ENTRIES_HARD_MAX",
        });
    }
    let blocks_count = u64::from(end_height) - u64::from(start_height) + 1;
    if blocks_count > u64::from(DISCOVERY_SPAN_BLOCKS_MAX) {
        return Err(ProtocolError::InvalidMapInvariant {
            reason: "span block count exceeds DISCOVERY_SPAN_BLOCKS_MAX",
        });
    }
    Ok(total_indexed_count >= DISCOVERY_SPAN_ENTRIES_TARGET
        || blocks_count >= u64::from(DISCOVERY_SPAN_BLOCKS_MAX))
}

/// Maps `(genesis_hash, epoch_id, tag)` deterministically to a PIR row index in `0..4,096`.
pub fn discovery_row_index(genesis_hash: &[u8; 32], epoch_id: u32, tag: DiscoveryTag) -> u32 {
    let mut hasher = Sha256::new();
    hasher.update(DISCOVERY_ROW_DOMAIN);
    hasher.update(genesis_hash);
    hasher.update(epoch_id.to_le_bytes());
    hasher.update(tag.as_bytes());
    let hash: [u8; 32] = hasher.finalize().into();
    let raw = u32::from_le_bytes([hash[0], hash[1], hash[2], hash[3]]);
    raw % TABLE_ROWS_COUNT
}

/// Computes the canonical content-addressed [`SessionId`] for a Discovery PIR span, binding
/// its PIR table bytes (`rows_sha256`), public setup (`public_sha256`), and lossless public
/// overflow list (`overflow_sha256`).
pub fn discovery_session_id(
    genesis_hash: &[u8; 32],
    epoch_id: u32,
    rows_sha256: &[u8; 32],
    public_sha256: &[u8; 32],
    overflow_sha256: &[u8; 32],
) -> SessionId {
    let mut hasher = Sha256::new();
    hasher.update(DISCOVERY_SESSION_ID_DOMAIN);
    hasher.update(DISCOVERY_PROTOCOL_ID.as_bytes());
    hasher.update([0u8]);
    hasher.update(genesis_hash);
    hasher.update(epoch_id.to_le_bytes());
    hasher.update(rows_sha256);
    hasher.update(public_sha256);
    hasher.update(overflow_sha256);
    SessionId::from_bytes(hasher.finalize().into())
}
