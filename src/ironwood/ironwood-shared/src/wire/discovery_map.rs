//! Canonical `/discovery/v1/map` JSON document, contiguity & sum invariant checks,
//! compact JSON canonicalization, and 3-inclusive-confirmation freshness validation.

use serde::{Deserialize, Serialize};

use super::discovery_epoch::DiscoveryEpochDescriptor;
use crate::error::ProtocolError;
use crate::protocol::{
    hex32, sha256_bytes, CONFIRMATION_DEPTH_BLOCKS, DISCOVERY_PROTOCOL_ID,
    DISCOVERY_SPAN_BLOCKS_MAX, DISCOVERY_SPAN_ENTRIES_TARGET, PROFILE_ID, PUBLISH_INTERVAL_BLOCKS,
};

/// Parameters for constructing a validated canonical [`DiscoveryMapDocument`].
#[derive(Clone, Eq, PartialEq, Debug)]
pub struct DiscoveryMapDocumentParams {
    /// 32-byte genesis block hash scoping this discovery map.
    pub genesis_hash: [u8; 32],
    /// Payment Discovery activation height.
    pub activation_height: u32,
    /// Anchored canonical block height.
    pub anchor_height: u32,
    /// Canonical block hash at `anchor_height`.
    pub anchor_hash: [u8; 32],
    /// Cumulative count of discovery entries stored in PIR tables across all spans.
    pub total_entries_count: u32,
    /// Cumulative count of discovery entries stored in overflow payloads across all spans.
    pub total_overflow_count: u64,
    /// Sequential SHA-256 commitment across all indexed discovery entries.
    pub running_hash: [u8; 32],
    /// Contiguous adaptive span descriptors covering `[activation_height..=anchor_height]`.
    pub epochs: Vec<DiscoveryEpochDescriptor>,
}

/// Canonical `/discovery/v1/map` JSON document published by a Discovery PIR host.
#[derive(Clone, Eq, PartialEq, Debug, Serialize, Deserialize)]
pub struct DiscoveryMapDocument {
    /// Canonical protocol identifier (`"ironwood-discovery-pir/v1"`).
    pub protocol: String,
    /// Canonical native P8 PIR profile identifier.
    pub profile: String,
    /// 32-byte genesis block hash of the active Zcash network.
    #[serde(with = "hex32")]
    pub genesis_hash: [u8; 32],
    /// Payment Discovery activation height.
    pub activation_height: u32,
    /// Adaptive day-sealing cap (`3,456` blocks).
    pub span_blocks_max: u32,
    /// Adaptive count-sealing target (`10,000` indexed actions).
    pub span_entries_target: u32,
    /// Anchored canonical block height.
    pub anchor_height: u32,
    /// Canonical block hash at `anchor_height`.
    #[serde(with = "hex32")]
    pub anchor_hash: [u8; 32],
    /// Cumulative count of entries stored in PIR tables across all spans.
    pub total_entries_count: u32,
    /// Cumulative count of entries spilled to lossless overflow lists across all spans.
    pub total_overflow_count: u64,
    /// Sequential SHA-256 commitment over all indexed discovery entries.
    #[serde(with = "hex32")]
    pub running_hash: [u8; 32],
    /// Contiguous span descriptors covering `[activation_height..=anchor_height]`.
    pub epochs: Vec<DiscoveryEpochDescriptor>,
}

impl DiscoveryMapDocument {
    /// Builds a canonical [`DiscoveryMapDocument`] and validates all structural invariants.
    pub fn new(params: DiscoveryMapDocumentParams) -> Result<Self, ProtocolError> {
        let doc = Self {
            protocol: DISCOVERY_PROTOCOL_ID.to_owned(),
            profile: PROFILE_ID.to_owned(),
            genesis_hash: params.genesis_hash,
            activation_height: params.activation_height,
            span_blocks_max: DISCOVERY_SPAN_BLOCKS_MAX,
            span_entries_target: DISCOVERY_SPAN_ENTRIES_TARGET,
            anchor_height: params.anchor_height,
            anchor_hash: params.anchor_hash,
            total_entries_count: params.total_entries_count,
            total_overflow_count: params.total_overflow_count,
            running_hash: params.running_hash,
            epochs: params.epochs,
        };
        doc.validate_invariants()?;
        Ok(doc)
    }

    /// Serializes the map to compact canonical JSON bytes after validating invariants.
    pub fn to_canonical_json(&self) -> Result<Vec<u8>, ProtocolError> {
        self.validate_invariants()?;
        serde_json::to_vec(self).map_err(|err| ProtocolError::InvalidMapJson {
            reason: err.to_string(),
        })
    }

    /// Serializes the map to compact canonical JSON and returns `(bytes, sha256)`.
    pub fn to_canonical_json_with_sha256(&self) -> Result<(Vec<u8>, [u8; 32]), ProtocolError> {
        let bytes = self.to_canonical_json()?;
        let digest = sha256_bytes(&bytes);
        Ok((bytes, digest))
    }

    /// Parses canonical JSON, optionally verifies `X-Map-Sha256`, checks canonical round-trip
    /// byte identity, and validates all discovery map invariants.
    pub fn from_canonical_json(
        bytes: &[u8],
        expected_sha256: Option<&[u8; 32]>,
    ) -> Result<Self, ProtocolError> {
        if let Some(expected) = expected_sha256 {
            if sha256_bytes(bytes) != *expected {
                return Err(ProtocolError::InvalidMapJson {
                    reason: "X-Map-Sha256 header mismatch".to_owned(),
                });
            }
        }
        let doc: Self =
            serde_json::from_slice(bytes).map_err(|err| ProtocolError::InvalidMapJson {
                reason: err.to_string(),
            })?;
        doc.validate_invariants()?;
        let reencoded = doc.to_canonical_json()?;
        if reencoded != bytes {
            return Err(ProtocolError::InvalidMapJson {
                reason: "discovery map JSON is not in compact canonical form".to_owned(),
            });
        }
        Ok(doc)
    }

    /// Validates all structural, contiguity, sum, and cryptographic invariants of this map.
    pub fn validate_invariants(&self) -> Result<(), ProtocolError> {
        if self.protocol != DISCOVERY_PROTOCOL_ID {
            return Err(ProtocolError::InvalidMapInvariant {
                reason: "discovery protocol identifier mismatch",
            });
        }
        if self.profile != PROFILE_ID {
            return Err(ProtocolError::InvalidMapInvariant {
                reason: "discovery profile identifier mismatch",
            });
        }
        if self.span_blocks_max != DISCOVERY_SPAN_BLOCKS_MAX {
            return Err(ProtocolError::InvalidMapInvariant {
                reason: "discovery span_blocks_max mismatch",
            });
        }
        if self.span_entries_target != DISCOVERY_SPAN_ENTRIES_TARGET {
            return Err(ProtocolError::InvalidMapInvariant {
                reason: "discovery span_entries_target mismatch",
            });
        }
        if self.epochs.is_empty() {
            if self.anchor_height >= self.activation_height {
                return Err(ProtocolError::InvalidMapInvariant {
                    reason: "missing discovery span at or after activation_height",
                });
            }
            if self.total_entries_count != 0 || self.total_overflow_count != 0 {
                return Err(ProtocolError::InvalidMapInvariant {
                    reason: "non-zero counts with empty discovery epochs",
                });
            }
            return Ok(());
        }
        if self.anchor_height < self.activation_height {
            return Err(ProtocolError::InvalidMapInvariant {
                reason: "discovery epochs present before activation_height",
            });
        }

        let mut expected_start = self.activation_height;
        let mut entries_sum: u64 = 0;
        let mut overflow_sum: u64 = 0;
        for (idx, desc) in self.epochs.iter().enumerate() {
            let is_last = idx + 1 == self.epochs.len();
            desc.validate(
                &self.genesis_hash,
                idx as u32,
                expected_start,
                self.anchor_height,
                is_last,
            )?;
            entries_sum += u64::from(desc.entries_count);
            overflow_sum += u64::from(desc.overflow_count);
            if !is_last {
                expected_start =
                    desc.end_height
                        .checked_add(1)
                        .ok_or(ProtocolError::InvalidMapInvariant {
                            reason: "discovery span height overflow",
                        })?;
            }
        }
        if entries_sum != u64::from(self.total_entries_count) {
            return Err(ProtocolError::InvalidMapInvariant {
                reason: "discovery total_entries_count sum mismatch",
            });
        }
        if overflow_sum != self.total_overflow_count {
            return Err(ProtocolError::InvalidMapInvariant {
                reason: "discovery total_overflow_count sum mismatch",
            });
        }
        Ok(())
    }

    /// Returns the descriptor for `epoch_id`, if present.
    pub fn epoch(&self, epoch_id: u32) -> Option<&DiscoveryEpochDescriptor> {
        self.epochs
            .get(epoch_id as usize)
            .filter(|desc| desc.epoch_id == epoch_id)
    }

    /// Finds the adaptive span descriptor covering block `height` via binary search, if present.
    pub fn epoch_for_height(&self, height: u32) -> Option<&DiscoveryEpochDescriptor> {
        if self.epochs.is_empty() || height < self.activation_height || height > self.anchor_height
        {
            return None;
        }
        let idx = self.epochs.partition_point(|desc| desc.end_height < height);
        self.epochs
            .get(idx)
            .filter(|desc| height >= desc.start_height && height <= desc.end_height)
    }

    /// Verifies that this map is fresh and authentic against an independently trusted chain view
    /// enforcing 3 inclusive confirmations (`anchor_height <= trusted_tip_height - 2`) and at
    /// most one `PUBLISH_INTERVAL_BLOCKS` tick of lag.
    pub fn validate_freshness(
        &self,
        trusted_tip_height: u32,
        trusted_genesis_hash: &[u8; 32],
        trusted_anchor_hash: &[u8; 32],
    ) -> Result<(), ProtocolError> {
        self.validate_invariants()?;
        if self.genesis_hash != *trusted_genesis_hash {
            return Err(ProtocolError::MapFreshnessError {
                reason: "discovery map genesis_hash mismatch",
            });
        }
        if self.anchor_hash != *trusted_anchor_hash {
            return Err(ProtocolError::MapFreshnessError {
                reason: "discovery map anchor_hash mismatch",
            });
        }
        let raw_anchor = trusted_tip_height
            .checked_sub(CONFIRMATION_DEPTH_BLOCKS)
            .ok_or(ProtocolError::MapFreshnessError {
                reason: "chain tip_height is below CONFIRMATION_DEPTH_BLOCKS",
            })?;
        if self.anchor_height > raw_anchor {
            return Err(ProtocolError::MapFreshnessError {
                reason: "discovery map anchor_height exceeds tip - CONFIRMATION_DEPTH_BLOCKS (3 inclusive confirmations required)",
            });
        }
        let lag_blocks = raw_anchor - self.anchor_height;
        if lag_blocks > PUBLISH_INTERVAL_BLOCKS {
            return Err(ProtocolError::MapFreshnessError {
                reason: "discovery map anchor_height is stale by more than one PUBLISH_INTERVAL_BLOCKS tick",
            });
        }
        Ok(())
    }
}
