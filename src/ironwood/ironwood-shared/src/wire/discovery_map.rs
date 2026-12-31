//! Canonical `/discovery/v1/map` Head + Chunks JSON documents (`ironwood-discovery-pir/v2`),
//! contiguity & sum invariant checks, compact JSON canonicalization, and 3-inclusive-confirmation
//! freshness validation.

use serde::{Deserialize, Serialize};

use super::common::{vec_hex32, TableState};
use super::discovery_epoch::DiscoveryEpochDescriptor;
use crate::error::ProtocolError;
use crate::protocol::{
    hex32, sha256_bytes, CONFIRMATION_DEPTH_BLOCKS, DISCOVERY_PROTOCOL_ID,
    DISCOVERY_SPAN_BLOCKS_MAX, DISCOVERY_SPAN_ENTRIES_TARGET, MAP_CHUNK_DESCRIPTORS_MAX,
    MAP_DOCUMENT_BYTES_MAX, PROFILE_ID, PUBLISH_INTERVAL_BLOCKS,
};

/// Parameters for constructing a validated canonical [`DiscoveryMapDocument`] (and optional chunks).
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
    /// Cumulative count of canonical discovery entries indexed across all spans (`pir + spill`).
    pub total_entries_count: u64,
    /// Sequential SHA-256 commitment across all indexed discovery entries.
    pub running_hash: [u8; 32],
    /// Contiguous adaptive span descriptors covering `[activation_height..=anchor_height]`.
    pub epochs: Vec<DiscoveryEpochDescriptor>,
}

/// Immutable numbered chunk served at `GET /discovery/v1/map/chunks/:chunk_id`.
///
/// Field declaration order defines the canonical JSON key order:
/// `protocol`, `genesis_hash`, `chunk_id`, `chunk_size`, `epochs`.
#[derive(Clone, Eq, PartialEq, Debug, Serialize, Deserialize)]
pub struct DiscoveryMapChunkDocument {
    /// Canonical protocol identifier (`"ironwood-discovery-pir/v2"`).
    pub protocol: String,
    /// 32-byte genesis block hash of the active Zcash network.
    #[serde(with = "hex32")]
    pub genesis_hash: [u8; 32],
    /// Zero-based chunk index (`chunk_id * chunk_size` = first `epoch_id`).
    pub chunk_id: u32,
    /// Maximum descriptors per chunk (`MAP_CHUNK_DESCRIPTORS_MAX = 256`).
    pub chunk_size: u32,
    /// Contiguous slice of span descriptors in this chunk.
    pub epochs: Vec<DiscoveryEpochDescriptor>,
}

impl DiscoveryMapChunkDocument {
    /// Serializes this chunk to compact canonical JSON and returns `(bytes, sha256)`.
    pub fn to_canonical_json_with_sha256(&self) -> Result<(Vec<u8>, [u8; 32]), ProtocolError> {
        let bytes = serde_json::to_vec(self).map_err(|err| ProtocolError::InvalidMapJson {
            reason: err.to_string(),
        })?;
        let digest = sha256_bytes(&bytes);
        Ok((bytes, digest))
    }

    /// Parses and validates a chunk JSON document against an expected SHA-256 digest from the map head.
    pub fn from_canonical_json(
        bytes: &[u8],
        expected_sha256: &[u8; 32],
        expected_genesis_hash: &[u8; 32],
        expected_chunk_id: u32,
        anchor_height: u32,
    ) -> Result<Self, ProtocolError> {
        if bytes.len() > MAP_DOCUMENT_BYTES_MAX as usize {
            return Err(ProtocolError::InvalidMapJson {
                reason: "discovery map chunk exceeds MAP_DOCUMENT_BYTES_MAX".to_owned(),
            });
        }
        if sha256_bytes(bytes) != *expected_sha256 {
            return Err(ProtocolError::InvalidMapJson {
                reason: "discovery map chunk sha256 mismatch".to_owned(),
            });
        }
        let doc: Self =
            serde_json::from_slice(bytes).map_err(|err| ProtocolError::InvalidMapJson {
                reason: err.to_string(),
            })?;
        if doc.protocol != DISCOVERY_PROTOCOL_ID {
            return Err(ProtocolError::InvalidMapInvariant {
                reason: "discovery chunk protocol identifier mismatch",
            });
        }
        if doc.genesis_hash != *expected_genesis_hash {
            return Err(ProtocolError::InvalidMapInvariant {
                reason: "discovery chunk genesis_hash mismatch",
            });
        }
        if doc.chunk_id != expected_chunk_id || doc.chunk_size != MAP_CHUNK_DESCRIPTORS_MAX {
            return Err(ProtocolError::InvalidMapInvariant {
                reason: "discovery chunk id or size mismatch",
            });
        }
        if doc.epochs.is_empty() || doc.epochs.len() > MAP_CHUNK_DESCRIPTORS_MAX as usize {
            return Err(ProtocolError::InvalidMapInvariant {
                reason: "discovery chunk epochs count out of range",
            });
        }
        let base_epoch = expected_chunk_id
            .checked_mul(MAP_CHUNK_DESCRIPTORS_MAX)
            .ok_or(ProtocolError::InvalidMapInvariant {
                reason: "discovery chunk epoch_id overflow",
            })?;
        for (i, desc) in doc.epochs.iter().enumerate() {
            let expected_eid = base_epoch + i as u32;
            if desc.epoch_id != expected_eid {
                return Err(ProtocolError::InvalidMapInvariant {
                    reason: "discovery chunk epoch_id sequence mismatch",
                });
            }
            if i > 0 {
                let prev = &doc.epochs[i - 1];
                if prev.state == TableState::Open
                    || desc.start_height != prev.end_height.saturating_add(1)
                {
                    return Err(ProtocolError::InvalidMapInvariant {
                        reason: "discovery chunk span contiguity violation",
                    });
                }
            }
            let expected_state = DiscoveryEpochDescriptor::checked_span_state(
                desc.start_height,
                desc.end_height,
                desc.entries_count,
                anchor_height,
            )?;
            if desc.state != expected_state {
                return Err(ProtocolError::InvalidMapInvariant {
                    reason: "discovery chunk epoch state mismatch",
                });
            }
            desc.validate_segments(expected_genesis_hash)?;
        }
        let (reencoded, _) = doc.to_canonical_json_with_sha256()?;
        if reencoded != bytes {
            return Err(ProtocolError::InvalidMapJson {
                reason: "discovery map chunk JSON is not in compact canonical form".to_owned(),
            });
        }
        Ok(doc)
    }
}

/// Canonical `/discovery/v1/map` Head JSON document published by a Discovery PIR host.
///
/// Field declaration order defines the canonical JSON key order:
/// `protocol`, `profile`, `genesis_hash`, `activation_height`, `span_blocks_max`,
/// `span_entries_target`, `anchor_height`, `anchor_hash`, `total_entries_count`,
/// `running_hash`, `chunk_size`, `chunks_count`, `chunk_sha256s`, `tail_chunk_id`, `epochs`.
#[derive(Clone, Eq, PartialEq, Debug, Serialize, Deserialize)]
pub struct DiscoveryMapDocument {
    /// Canonical protocol identifier (`"ironwood-discovery-pir/v2"`).
    pub protocol: String,
    /// PIR profile identifier (`PROFILE_ID` for native P8, `MOCK_PROFILE_ID` for mock).
    pub profile: String,
    /// 32-byte genesis block hash of the active Zcash network.
    #[serde(with = "hex32")]
    pub genesis_hash: [u8; 32],
    /// Payment Discovery activation height.
    pub activation_height: u32,
    /// Adaptive day-sealing cap for non-empty spans (`3,456` blocks).
    pub span_blocks_max: u32,
    /// Adaptive count-sealing target (`2,048` indexed actions).
    pub span_entries_target: u32,
    /// Anchored canonical block height.
    pub anchor_height: u32,
    /// Canonical block hash at `anchor_height`.
    #[serde(with = "hex32")]
    pub anchor_hash: [u8; 32],
    /// Cumulative count of canonical entries indexed across all spans (`pir + spill`).
    pub total_entries_count: u64,
    /// Sequential SHA-256 commitment over all indexed discovery entries.
    #[serde(with = "hex32")]
    pub running_hash: [u8; 32],
    /// Number of span descriptors per map chunk (`MAP_CHUNK_DESCRIPTORS_MAX = 256`).
    pub chunk_size: u32,
    /// Total number of chunks covering all spans since activation.
    pub chunks_count: u32,
    /// Ordered SHA-256 digests of every canonical chunk JSON (`chunk_id = 0..chunks_count`).
    #[serde(with = "vec_hex32")]
    pub chunk_sha256s: Vec<[u8; 32]>,
    /// Index of the tail chunk embedded inline in `epochs` (`None` iff `chunks_count == 0`).
    pub tail_chunk_id: Option<u32>,
    /// Inline tail chunk span descriptors (at most `256`, empty iff `chunks_count == 0`).
    pub epochs: Vec<DiscoveryEpochDescriptor>,
}

/// Serialized Discovery map chunk paired with its canonical JSON bytes and SHA-256 digest.
pub type SerializedDiscoveryMapChunk = (DiscoveryMapChunkDocument, Vec<u8>, [u8; 32]);

/// Builds a canonical [`DiscoveryMapDocument`] head plus all serialized chunk documents.
pub fn build_discovery_map_and_chunks(
    params: DiscoveryMapDocumentParams,
    profile: &str,
) -> Result<(DiscoveryMapDocument, Vec<SerializedDiscoveryMapChunk>), ProtocolError> {
    let chunk_size = MAP_CHUNK_DESCRIPTORS_MAX;
    let mut chunks = Vec::new();
    let mut chunk_sha256s = Vec::new();

    if !params.epochs.is_empty() {
        for (chunk_idx, slice) in params.epochs.chunks(chunk_size as usize).enumerate() {
            let chunk = DiscoveryMapChunkDocument {
                protocol: DISCOVERY_PROTOCOL_ID.to_owned(),
                genesis_hash: params.genesis_hash,
                chunk_id: chunk_idx as u32,
                chunk_size,
                epochs: slice.to_vec(),
            };
            let (bytes, sha) = chunk.to_canonical_json_with_sha256()?;
            chunk_sha256s.push(sha);
            chunks.push((chunk, bytes, sha));
        }
    }

    let chunks_count = chunks.len() as u32;
    let tail_chunk_id = chunks_count.checked_sub(1);
    let tail_epochs = chunks
        .last()
        .map(|(chunk, _, _)| chunk.epochs.clone())
        .unwrap_or_default();

    let doc = DiscoveryMapDocument {
        protocol: DISCOVERY_PROTOCOL_ID.to_owned(),
        profile: profile.to_owned(),
        genesis_hash: params.genesis_hash,
        activation_height: params.activation_height,
        span_blocks_max: DISCOVERY_SPAN_BLOCKS_MAX,
        span_entries_target: DISCOVERY_SPAN_ENTRIES_TARGET,
        anchor_height: params.anchor_height,
        anchor_hash: params.anchor_hash,
        total_entries_count: params.total_entries_count,
        running_hash: params.running_hash,
        chunk_size,
        chunks_count,
        chunk_sha256s,
        tail_chunk_id,
        epochs: tail_epochs,
    };
    doc.validate_invariants_for_profile(profile)?;

    if chunks_count > 1 {
        validate_discovery_epoch_sequence(
            &params.genesis_hash,
            params.activation_height,
            params.anchor_height,
            params.total_entries_count,
            &params.epochs,
        )?;
    }

    Ok((doc, chunks))
}

/// Validates full-history Discovery span contiguity, state invariants, and aggregate
/// entry count across all map chunks.
pub(crate) fn validate_discovery_epoch_sequence(
    genesis_hash: &[u8; 32],
    activation_height: u32,
    anchor_height: u32,
    total_entries_count: u64,
    epochs: &[DiscoveryEpochDescriptor],
) -> Result<(), ProtocolError> {
    let mut expected_start = activation_height;
    let mut total_sum = 0u64;
    for (idx, desc) in epochs.iter().enumerate() {
        let is_last = idx + 1 == epochs.len();
        desc.validate(
            genesis_hash,
            idx as u32,
            expected_start,
            anchor_height,
            is_last,
        )?;
        total_sum += u64::from(desc.entries_count);
        if !is_last {
            expected_start =
                desc.end_height
                    .checked_add(1)
                    .ok_or(ProtocolError::InvalidMapInvariant {
                        reason: "discovery span height overflow",
                    })?;
        }
    }
    if total_sum != total_entries_count {
        return Err(ProtocolError::InvalidMapInvariant {
            reason: "discovery total_entries_count sum mismatch across chunks",
        });
    }
    Ok(())
}

impl DiscoveryMapDocument {
    /// Builds a canonical production [`DiscoveryMapDocument`] (`PROFILE_ID`) from a single
    /// chunk of up to `256` span descriptors (use [`build_discovery_map_and_chunks`] for > 256).
    pub fn new(params: DiscoveryMapDocumentParams) -> Result<Self, ProtocolError> {
        Self::new_with_profile(params, PROFILE_ID)
    }

    /// Builds a canonical [`DiscoveryMapDocument`] tagged with an explicit `profile` identifier.
    pub fn new_with_profile(
        params: DiscoveryMapDocumentParams,
        profile: &str,
    ) -> Result<Self, ProtocolError> {
        let (doc, _) = build_discovery_map_and_chunks(params, profile)?;
        Ok(doc)
    }

    /// Serializes the map head to compact canonical JSON bytes after validating invariants
    /// against its declared `profile` (production callers should prefer `validate_invariants()`).
    pub fn to_canonical_json(&self) -> Result<Vec<u8>, ProtocolError> {
        self.validate_invariants_for_profile(&self.profile)?;
        serde_json::to_vec(self).map_err(|err| ProtocolError::InvalidMapJson {
            reason: err.to_string(),
        })
    }

    /// Serializes the map head to compact canonical JSON and returns `(bytes, sha256)`.
    pub fn to_canonical_json_with_sha256(&self) -> Result<(Vec<u8>, [u8; 32]), ProtocolError> {
        let bytes = self.to_canonical_json()?;
        let digest = sha256_bytes(&bytes);
        Ok((bytes, digest))
    }

    /// Parses canonical JSON enforcing production [`PROFILE_ID`], optionally verifies
    /// `X-Map-Sha256`, checks canonical round-trip byte identity, and validates all invariants.
    pub fn from_canonical_json(
        bytes: &[u8],
        expected_sha256: Option<&[u8; 32]>,
    ) -> Result<Self, ProtocolError> {
        Self::from_canonical_json_for_profile(bytes, expected_sha256, PROFILE_ID)
    }

    /// Parses canonical JSON enforcing `expected_profile`, optionally verifies `X-Map-Sha256`,
    /// checks canonical round-trip byte identity, and validates all invariants.
    pub fn from_canonical_json_for_profile(
        bytes: &[u8],
        expected_sha256: Option<&[u8; 32]>,
        expected_profile: &str,
    ) -> Result<Self, ProtocolError> {
        if bytes.len() > MAP_DOCUMENT_BYTES_MAX as usize {
            return Err(ProtocolError::InvalidMapJson {
                reason: "discovery map exceeds MAP_DOCUMENT_BYTES_MAX".to_owned(),
            });
        }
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
        doc.validate_invariants_for_profile(expected_profile)?;
        let reencoded = doc.to_canonical_json()?;
        if reencoded != bytes {
            return Err(ProtocolError::InvalidMapJson {
                reason: "discovery map JSON is not in compact canonical form".to_owned(),
            });
        }
        Ok(doc)
    }

    /// Validates all structural, contiguity, chunk, sum, and cryptographic invariants enforcing
    /// the production native P8 [`PROFILE_ID`].
    pub fn validate_invariants(&self) -> Result<(), ProtocolError> {
        self.validate_invariants_for_profile(PROFILE_ID)
    }

    /// Validates all structural, contiguity, chunk, sum, and cryptographic invariants enforcing
    /// `expected_profile`.
    pub fn validate_invariants_for_profile(
        &self,
        expected_profile: &str,
    ) -> Result<(), ProtocolError> {
        if self.protocol != DISCOVERY_PROTOCOL_ID {
            return Err(ProtocolError::InvalidMapInvariant {
                reason: "discovery protocol identifier mismatch",
            });
        }
        if self.profile != expected_profile {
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
        if self.chunk_size != MAP_CHUNK_DESCRIPTORS_MAX {
            return Err(ProtocolError::InvalidMapInvariant {
                reason: "discovery chunk_size mismatch",
            });
        }
        if self.chunk_sha256s.len() != self.chunks_count as usize {
            return Err(ProtocolError::InvalidMapInvariant {
                reason: "discovery chunk_sha256s length != chunks_count",
            });
        }

        if self.chunks_count == 0 {
            if self.tail_chunk_id.is_some() || !self.epochs.is_empty() {
                return Err(ProtocolError::InvalidMapInvariant {
                    reason: "empty discovery map must have no tail chunk or epochs",
                });
            }
            if self.anchor_height >= self.activation_height {
                return Err(ProtocolError::InvalidMapInvariant {
                    reason: "missing discovery span at or after activation_height",
                });
            }
            if self.total_entries_count != 0 {
                return Err(ProtocolError::InvalidMapInvariant {
                    reason: "non-zero count with empty discovery epochs",
                });
            }
            return Ok(());
        }

        if self.anchor_height < self.activation_height {
            return Err(ProtocolError::InvalidMapInvariant {
                reason: "discovery epochs present before activation_height",
            });
        }
        let tail_id = self.chunks_count.checked_sub(1).expect("chunks_count >= 1");
        if self.tail_chunk_id != Some(tail_id) {
            return Err(ProtocolError::InvalidMapInvariant {
                reason: "discovery tail_chunk_id must equal chunks_count - 1",
            });
        }
        if self.epochs.is_empty() || self.epochs.len() > MAP_CHUNK_DESCRIPTORS_MAX as usize {
            return Err(ProtocolError::InvalidMapInvariant {
                reason: "discovery tail chunk epochs count out of range",
            });
        }

        let base_epoch = tail_id.checked_mul(MAP_CHUNK_DESCRIPTORS_MAX).ok_or(
            ProtocolError::InvalidMapInvariant {
                reason: "discovery tail epoch_id overflow",
            },
        )?;
        let mut expected_start = if tail_id == 0 {
            self.activation_height
        } else {
            self.epochs[0].start_height
        };
        let mut tail_sum: u64 = 0;

        for (idx, desc) in self.epochs.iter().enumerate() {
            let is_last = idx + 1 == self.epochs.len();
            desc.validate(
                &self.genesis_hash,
                base_epoch + idx as u32,
                expected_start,
                self.anchor_height,
                is_last,
            )?;
            tail_sum += u64::from(desc.entries_count);
            if !is_last {
                expected_start =
                    desc.end_height
                        .checked_add(1)
                        .ok_or(ProtocolError::InvalidMapInvariant {
                            reason: "discovery span height overflow",
                        })?;
            }
        }

        let tail_chunk = DiscoveryMapChunkDocument {
            protocol: DISCOVERY_PROTOCOL_ID.to_owned(),
            genesis_hash: self.genesis_hash,
            chunk_id: tail_id,
            chunk_size: self.chunk_size,
            epochs: self.epochs.clone(),
        };
        let (_, tail_sha) = tail_chunk.to_canonical_json_with_sha256()?;
        if tail_sha != self.chunk_sha256s[tail_id as usize] {
            return Err(ProtocolError::InvalidMapInvariant {
                reason: "discovery tail chunk digest does not match chunk_sha256s",
            });
        }

        if tail_id == 0 {
            if tail_sum != self.total_entries_count {
                return Err(ProtocolError::InvalidMapInvariant {
                    reason: "discovery total_entries_count sum mismatch",
                });
            }
        } else if tail_sum > self.total_entries_count {
            return Err(ProtocolError::InvalidMapInvariant {
                reason: "discovery tail chunk sum exceeds total_entries_count",
            });
        }
        Ok(())
    }

    /// Returns the descriptor for `epoch_id` if present in the inline tail chunk.
    pub fn epoch(&self, epoch_id: u32) -> Option<&DiscoveryEpochDescriptor> {
        self.epochs.iter().find(|desc| desc.epoch_id == epoch_id)
    }

    /// Finds the adaptive span descriptor covering block `height` within the inline tail chunk.
    pub fn epoch_for_height(&self, height: u32) -> Option<&DiscoveryEpochDescriptor> {
        if self.epochs.is_empty() || height > self.anchor_height {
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
        self.validate_freshness_for_profile(
            trusted_tip_height,
            trusted_genesis_hash,
            trusted_anchor_hash,
            PROFILE_ID,
        )
    }

    /// Verifies freshness and invariants enforcing `expected_profile`.
    pub fn validate_freshness_for_profile(
        &self,
        trusted_tip_height: u32,
        trusted_genesis_hash: &[u8; 32],
        trusted_anchor_hash: &[u8; 32],
        expected_profile: &str,
    ) -> Result<(), ProtocolError> {
        self.validate_invariants_for_profile(expected_profile)?;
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
