//! Shared HTTP header constants, structured API error body, table/span lifecycle state,
//! and unconditional 4-block publication tick cadence helpers.

use serde::{Deserialize, Serialize};

use crate::error::ProtocolError;
use crate::protocol::{
    CONFIRMATION_DEPTH_BLOCKS, DATA_TABLE_ENTRIES_COUNT_MAX, FINALITY_DEPTH_BLOCKS,
    PUBLISH_INTERVAL_BLOCKS,
};

/// HTTP response header carrying the 64-char lowercase hex SHA-256 of the map JSON body.
pub const HEADER_MAP_SHA256: &str = "x-map-sha256";
/// `Cache-Control` header for mutable map documents (`no-store`).
pub const CACHE_CONTROL_NO_STORE: &str = "no-store";
/// `Cache-Control` header for content-addressed immutable setup artifacts.
pub const CACHE_CONTROL_IMMUTABLE: &str = "public, max-age=31536000, immutable";

/// Structured JSON error body returned by `/registry/v1` and `/discovery/v1`.
#[derive(Clone, Eq, PartialEq, Debug, Serialize, Deserialize)]
pub struct ApiErrorBody {
    /// Machine-readable error code (e.g. `"stale_routing"`, `"catching_up"`).
    pub error: String,
    /// Human-readable diagnostic explanation of the failure.
    pub message: String,
    /// Optional 64-char lowercase hex SHA-256 of the active map (included on `HTTP 409`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub map_sha256: Option<String>,
}

/// Lifecycle state of a fixed-geometry 32 MiB PIR data table or discovery span.
#[derive(Copy, Clone, Eq, PartialEq, Debug, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum TableState {
    /// Table/span is still accepting appends.
    Open,
    /// Table/span is full/sealed but closed within `FINALITY_DEPTH_BLOCKS` of anchor.
    Closed,
    /// Table/span is full/sealed and `close_height + FINALITY_DEPTH_BLOCKS <= anchor_height`.
    Final,
}

impl TableState {
    /// Derives the canonical PKI table state from `entries_count`, optional `close_height`,
    /// and `anchor_height`.
    ///
    /// Fails closed if `entries_count > 20,480`, a partial table carries a `close_height`,
    /// a full table omits `close_height`, or `close_height > anchor_height`.
    pub fn from_geometry(
        entries_count: u32,
        close_height: Option<u32>,
        anchor_height: u32,
    ) -> Result<Self, ProtocolError> {
        if entries_count > DATA_TABLE_ENTRIES_COUNT_MAX {
            return Err(ProtocolError::InvalidTableEntriesCount { entries_count });
        }
        if entries_count < DATA_TABLE_ENTRIES_COUNT_MAX {
            if close_height.is_some() {
                return Err(ProtocolError::InvalidMapInvariant {
                    reason: "partial table must not have a close_height",
                });
            }
            return Ok(Self::Open);
        }
        let closed_at = close_height.ok_or(ProtocolError::InvalidMapInvariant {
            reason: "full table must record its closing block height",
        })?;
        if closed_at > anchor_height {
            return Err(ProtocolError::InvalidMapInvariant {
                reason: "table close_height exceeds anchor_height",
            });
        }
        let finality_boundary = u64::from(closed_at) + u64::from(FINALITY_DEPTH_BLOCKS);
        if finality_boundary <= u64::from(anchor_height) {
            Ok(Self::Final)
        } else {
            Ok(Self::Closed)
        }
    }

    /// Returns `true` iff this table/span is finalized and immutable forever.
    #[inline]
    pub const fn is_final(self) -> bool {
        matches!(self, Self::Final)
    }
}

/// Serde helper encoding `Vec<[u8; 32]>` as canonical lowercase 64-char hex strings.
pub mod vec_hex32 {
    use serde::{de, ser::SerializeSeq, Deserializer, Serializer};

    use crate::protocol::hex32;

    /// Serializes a slice of 32-byte digests as lowercase hex strings.
    pub fn serialize<S>(items: &[[u8; 32]], serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let mut seq = serializer.serialize_seq(Some(items.len()))?;
        for item in items {
            seq.serialize_element(&hex32::encode_hex32(item))?;
        }
        seq.end()
    }

    /// Deserializes a JSON array of canonical lowercase 64-char hex strings into `Vec<[u8; 32]>`.
    pub fn deserialize<'de, D>(deserializer: D) -> Result<Vec<[u8; 32]>, D::Error>
    where
        D: Deserializer<'de>,
    {
        struct VecHex32Visitor;

        impl<'de> de::Visitor<'de> for VecHex32Visitor {
            type Value = Vec<[u8; 32]>;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("an array of 64-character lowercase hexadecimal strings")
            }

            fn visit_seq<A>(self, mut seq: A) -> Result<Self::Value, A::Error>
            where
                A: de::SeqAccess<'de>,
            {
                let mut out = Vec::new();
                while let Some(s) = seq.next_element::<String>()? {
                    out.push(hex32::decode_hex32(&s, "vec_hex32").map_err(de::Error::custom)?);
                }
                Ok(out)
            }
        }

        deserializer.deserialize_seq(VecHex32Visitor)
    }
}

/// Returns `true` iff `anchor_height` falls on an unconditional 4-block publication tick
/// at or after `activation_height`.
#[inline]
pub const fn is_publish_tick(anchor_height: u32, activation_height: u32) -> bool {
    anchor_height >= activation_height
        && (anchor_height - activation_height).is_multiple_of(PUBLISH_INTERVAL_BLOCKS)
}

/// Computes the latest unconditional publication tick anchor height for a given chain `tip_height`
/// using `anchor_height = tip_height - CONFIRMATION_DEPTH_BLOCKS` (3 inclusive confirmations).
///
/// Returns `None` if `tip_height < activation_height + CONFIRMATION_DEPTH_BLOCKS`.
pub fn latest_publish_anchor(tip_height: u32, activation_height: u32) -> Option<u32> {
    let raw_anchor = tip_height.checked_sub(CONFIRMATION_DEPTH_BLOCKS)?;
    if raw_anchor < activation_height {
        return None;
    }
    let delta = raw_anchor - activation_height;
    let ticks_elapsed = delta / PUBLISH_INTERVAL_BLOCKS;
    Some(activation_height + ticks_elapsed * PUBLISH_INTERVAL_BLOCKS)
}
