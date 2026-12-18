//! Per-span descriptor (`DiscoveryEpochDescriptor`) and adaptive span lifecycle validation
//! for `/discovery/v1/map`.

use serde::{Deserialize, Serialize};

use super::common::TableState;
use crate::error::ProtocolError;
use crate::protocol::{
    hex32, sha256_bytes, SessionId, DISCOVERY_SPAN_ENTRIES_HARD_MAX, FINALITY_DEPTH_BLOCKS,
};
use crate::table::{discovery_session_id, is_discovery_span_sealed};

/// Per-span descriptor advertised in `/discovery/v1/map`.
#[derive(Clone, Eq, PartialEq, Debug, Serialize, Deserialize)]
pub struct DiscoveryEpochDescriptor {
    /// Zero-based contiguous span identifier.
    pub epoch_id: u32,
    /// First canonical block height covered by this span (inclusive).
    pub start_height: u32,
    /// Last canonical block height covered by this span (inclusive).
    pub end_height: u32,
    /// Number of discovery entries stored directly in the 32 MiB PIR table.
    pub entries_count: u32,
    /// Number of discovery entries spilled to the lossless per-span overflow list.
    pub overflow_count: u32,
    /// Span lifecycle state (`open`, `closed`, or `final`).
    pub state: TableState,
    /// SHA-256 digest of the raw 32 MiB Discovery PIR table bytes.
    #[serde(with = "hex32")]
    pub rows_sha256: [u8; 32],
    /// SHA-256 digest of the `45,056`-byte native P8 public setup blob.
    #[serde(with = "hex32")]
    pub public_sha256: [u8; 32],
    /// SHA-256 digest of the canonical overflow payload (`SHA-256("")` when `overflow_count == 0`).
    #[serde(with = "hex32")]
    pub overflow_sha256: [u8; 32],
    /// Content-addressed session identifier committing `(genesis_hash, epoch_id, rows_sha256,
    /// public_sha256, overflow_sha256)`.
    pub session_id: SessionId,
}

impl DiscoveryEpochDescriptor {
    /// Derives the lifecycle state of an adaptive Discovery PIR span covering
    /// `[start_height, end_height]` with `entries_count + overflow_count` valid actions at
    /// `anchor_height`.
    ///
    /// Fails closed on inverted height bounds, spans exceeding `anchor_height`, indexed count
    /// overflow, or unsealed spans terminating before `anchor_height`.
    pub fn checked_span_state(
        start_height: u32,
        end_height: u32,
        entries_count: u32,
        overflow_count: u32,
        anchor_height: u32,
    ) -> Result<TableState, ProtocolError> {
        if start_height > end_height {
            return Err(ProtocolError::InvalidMapInvariant {
                reason: "span start_height exceeds end_height",
            });
        }
        if end_height > anchor_height {
            return Err(ProtocolError::InvalidMapInvariant {
                reason: "span end_height exceeds anchor_height",
            });
        }
        let total_indexed = entries_count.checked_add(overflow_count).ok_or(
            ProtocolError::InvalidMapInvariant {
                reason: "span indexed count overflow",
            },
        )?;
        if total_indexed > DISCOVERY_SPAN_ENTRIES_HARD_MAX {
            return Err(ProtocolError::InvalidMapInvariant {
                reason: "span indexed count exceeds DISCOVERY_SPAN_ENTRIES_HARD_MAX",
            });
        }
        let sealed = is_discovery_span_sealed(start_height, end_height, total_indexed)?;
        if !sealed {
            if end_height < anchor_height {
                return Err(ProtocolError::InvalidMapInvariant {
                    reason: "unsealed span ended before anchor_height",
                });
            }
            return Ok(TableState::Open);
        }
        let finality_boundary = u64::from(end_height) + u64::from(FINALITY_DEPTH_BLOCKS);
        if finality_boundary <= u64::from(anchor_height) {
            Ok(TableState::Final)
        } else {
            Ok(TableState::Closed)
        }
    }

    /// Constructs a validated descriptor and computes its canonical content-addressed [`SessionId`].
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        genesis_hash: &[u8; 32],
        epoch_id: u32,
        start_height: u32,
        end_height: u32,
        anchor_height: u32,
        entries_count: u32,
        overflow_count: u32,
        rows_sha256: [u8; 32],
        public_sha256: [u8; 32],
        overflow_sha256: [u8; 32],
    ) -> Result<Self, ProtocolError> {
        if overflow_count == 0 && overflow_sha256 != sha256_bytes(&[]) {
            return Err(ProtocolError::InvalidMapInvariant {
                reason: "non-empty overflow_sha256 for zero overflow_count",
            });
        }
        let state = Self::checked_span_state(
            start_height,
            end_height,
            entries_count,
            overflow_count,
            anchor_height,
        )?;
        let session_id = discovery_session_id(
            genesis_hash,
            epoch_id,
            &rows_sha256,
            &public_sha256,
            &overflow_sha256,
        );
        Ok(Self {
            epoch_id,
            start_height,
            end_height,
            entries_count,
            overflow_count,
            state,
            rows_sha256,
            public_sha256,
            overflow_sha256,
            session_id,
        })
    }

    /// Validates this adaptive span descriptor against the enclosing map header, contiguous
    /// height progression, sealing rules, and content-addressed `session_id`.
    pub fn validate(
        &self,
        genesis_hash: &[u8; 32],
        expected_epoch_id: u32,
        expected_start_height: u32,
        anchor_height: u32,
        is_last_epoch: bool,
    ) -> Result<(), ProtocolError> {
        if self.epoch_id != expected_epoch_id {
            return Err(ProtocolError::InvalidMapInvariant {
                reason: "discovery epoch_id sequence mismatch",
            });
        }
        if self.start_height != expected_start_height {
            return Err(ProtocolError::InvalidMapInvariant {
                reason: "discovery span start_height contiguity violation",
            });
        }
        if self.overflow_count == 0 && self.overflow_sha256 != sha256_bytes(&[]) {
            return Err(ProtocolError::InvalidMapInvariant {
                reason: "non-empty overflow_sha256 for zero overflow_count",
            });
        }
        let expected_state = Self::checked_span_state(
            self.start_height,
            self.end_height,
            self.entries_count,
            self.overflow_count,
            anchor_height,
        )?;
        if self.state != expected_state {
            return Err(ProtocolError::InvalidMapInvariant {
                reason: "discovery epoch lifecycle state mismatch",
            });
        }
        if !is_last_epoch && self.state == TableState::Open {
            return Err(ProtocolError::InvalidMapInvariant {
                reason: "non-final discovery span must be sealed",
            });
        }
        if is_last_epoch && self.end_height != anchor_height {
            return Err(ProtocolError::InvalidMapInvariant {
                reason: "last discovery span end_height must equal anchor_height",
            });
        }
        let expected_session = discovery_session_id(
            genesis_hash,
            self.epoch_id,
            &self.rows_sha256,
            &self.public_sha256,
            &self.overflow_sha256,
        );
        if self.session_id != expected_session {
            return Err(ProtocolError::InvalidMapInvariant {
                reason: "discovery epoch session_id does not match content-addressed hash",
            });
        }
        Ok(())
    }
}
