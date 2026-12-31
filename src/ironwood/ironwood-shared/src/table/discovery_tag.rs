//! Payment Discovery tag (`DiscoveryTag`), 16-byte PIR lookup prefix (`DiscoveryLookup`),
//! and adaptive count-or-day span sealing predicate.

use std::fmt;

use serde::{de, Deserialize, Deserializer, Serialize, Serializer};

use crate::error::ProtocolError;
use crate::protocol::{
    DISCOVERY_SPAN_BLOCKS_MAX, DISCOVERY_SPAN_ENTRIES_HARD_MAX, DISCOVERY_SPAN_ENTRIES_TARGET,
    DISCOVERY_TAG_BYTES,
};

/// Predictable 16-byte (`128`-bit) discovery tag lookup prefix used for PIR placement
/// and matching.
pub type DiscoveryLookup = crate::crypto::delivery_tags::Lookup;

/// 32-byte (`256`-bit) discovery tag carried in prefix-free discovery actions.
#[derive(Copy, Clone, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub struct DiscoveryTag([u8; DISCOVERY_TAG_BYTES as usize]);

impl DiscoveryTag {
    /// Wraps raw 32-byte discovery tag bytes.
    #[inline]
    pub const fn from_bytes(bytes: [u8; DISCOVERY_TAG_BYTES as usize]) -> Self {
        Self(bytes)
    }

    /// Parses a [`DiscoveryTag`] from an untrusted byte slice of exact length 32.
    pub fn from_slice(slice: &[u8]) -> Result<Self, ProtocolError> {
        let bytes: [u8; DISCOVERY_TAG_BYTES as usize] =
            slice.try_into().map_err(|_| ProtocolError::InvalidLength {
                context: "DiscoveryTag",
                expected_bytes: DISCOVERY_TAG_BYTES,
                actual_bytes: slice.len() as u64,
            })?;
        Ok(Self(bytes))
    }

    /// Returns the underlying 32-byte tag array.
    #[inline]
    pub const fn as_bytes(&self) -> &[u8; DISCOVERY_TAG_BYTES as usize] {
        &self.0
    }

    /// Extracts the leading 16-byte [`DiscoveryLookup`] prefix.
    #[inline]
    pub fn lookup(&self) -> DiscoveryLookup {
        crate::crypto::delivery_tags::lookup(&self.0)
    }

    /// Returns `true` iff this tag's leading 16 bytes match `lookup`.
    #[inline]
    pub fn matches_lookup(&self, lookup: DiscoveryLookup) -> bool {
        self.lookup() == lookup
    }

    /// Returns `true` iff all 32 bytes of the tag are zero.
    #[inline]
    pub fn is_zero(&self) -> bool {
        self.0.iter().all(|&b| b == 0)
    }

    /// Encodes the tag as a canonical 64-character lowercase hexadecimal string.
    pub fn to_hex(&self) -> String {
        hex::encode(self.0)
    }

    /// Decodes a canonical 64-character lowercase hexadecimal string into a [`DiscoveryTag`].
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
                formatter.write_str("a 64-character lowercase hexadecimal discovery tag")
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
/// `[start_height, end_height]` with `entries_count` valid discovery actions has reached its
/// deterministic count-or-day sealing trigger (`>= 2,048` actions, OR `entries_count > 0` and
/// `>= 3,456` blocks). Empty quiet spans remain open instead of spawning empty daily spans.
pub fn is_discovery_span_sealed(
    start_height: u32,
    end_height: u32,
    entries_count: u32,
) -> Result<bool, ProtocolError> {
    if start_height > end_height {
        return Err(ProtocolError::InvalidMapInvariant {
            reason: "span start_height exceeds end_height",
        });
    }
    if entries_count > DISCOVERY_SPAN_ENTRIES_HARD_MAX {
        return Err(ProtocolError::InvalidMapInvariant {
            reason: "span indexed count exceeds DISCOVERY_SPAN_ENTRIES_HARD_MAX",
        });
    }
    let blocks_count = u64::from(end_height) - u64::from(start_height) + 1;
    Ok(entries_count >= DISCOVERY_SPAN_ENTRIES_TARGET
        || (entries_count > 0 && blocks_count >= u64::from(DISCOVERY_SPAN_BLOCKS_MAX)))
}
