//! Per-span descriptor (`DiscoveryEpochDescriptor`) and per-segment descriptor
//! (`DiscoverySegmentDescriptor`) for `/discovery/v1/map` (`ironwood-discovery-pir/v1`).

use serde::{Deserialize, Serialize};

use super::common::TableState;
use crate::error::ProtocolError;
use crate::protocol::{
    hex32, sha256_bytes, SessionId, DISCOVERY_MAX_BUCKETS, DISCOVERY_MAX_SEEDS,
    DISCOVERY_MAX_SEGMENTS, DISCOVERY_SPAN_ENTRIES_HARD_MAX, FINALITY_DEPTH_BLOCKS,
};
use crate::table::{
    discovery_n_buckets_for, discovery_segment_session_id, is_discovery_span_sealed,
};

/// One `(bucket, segment)` `4k8` Discovery PIR table advertised inside a span descriptor.
#[derive(Clone, Eq, PartialEq, Debug, Serialize, Deserialize)]
pub struct DiscoverySegmentDescriptor {
    /// Bucket index within `0..n_buckets`.
    pub bucket: u32,
    /// Segment index within the bucket (`0..k`, `k <= 8`).
    pub segment: u32,
    /// Placement seed used for rows in this segment (`scope_seed` when `segment == 0`).
    pub seed: u32,
    /// Number of occupied discovery entries stored in this table.
    pub entries_count: u32,
    /// SHA-256 digest of the raw `32 MiB` table bytes.
    #[serde(with = "hex32")]
    pub rows_sha256: [u8; 32],
    /// SHA-256 digest of the `45,056`-byte native P8 public setup blob.
    #[serde(with = "hex32")]
    pub public_sha256: [u8; 32],
    /// Content-addressed session identifier binding `(genesis_hash, epoch_id, bucket, segment,
    /// seed, rows_sha256, public_sha256)`.
    pub session_id: SessionId,
}

impl DiscoverySegmentDescriptor {
    /// Constructs a validated segment descriptor and computes its content-addressed [`SessionId`].
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        genesis_hash: &[u8; 32],
        epoch_id: u32,
        bucket: u32,
        segment: u32,
        seed: u32,
        entries_count: u32,
        rows_sha256: [u8; 32],
        public_sha256: [u8; 32],
    ) -> Result<Self, ProtocolError> {
        if segment >= DISCOVERY_MAX_SEGMENTS {
            return Err(ProtocolError::InvalidDiscoverySegment {
                reason: "segment index >= DISCOVERY_MAX_SEGMENTS",
            });
        }
        if seed >= DISCOVERY_MAX_SEEDS {
            return Err(ProtocolError::InvalidDiscoverySegment {
                reason: "segment seed >= DISCOVERY_MAX_SEEDS",
            });
        }
        let session_id = discovery_segment_session_id(
            genesis_hash,
            epoch_id,
            bucket,
            segment,
            seed,
            &rows_sha256,
            &public_sha256,
        );
        Ok(Self {
            bucket,
            segment,
            seed,
            entries_count,
            rows_sha256,
            public_sha256,
            session_id,
        })
    }

    /// Validates this segment descriptor against its enclosing span parameters.
    pub fn validate(
        &self,
        genesis_hash: &[u8; 32],
        epoch_id: u32,
        n_buckets: u32,
        scope_seed: u32,
    ) -> Result<(), ProtocolError> {
        if self.bucket >= n_buckets {
            return Err(ProtocolError::InvalidDiscoverySegment {
                reason: "segment bucket >= n_buckets",
            });
        }
        if self.segment >= DISCOVERY_MAX_SEGMENTS {
            return Err(ProtocolError::InvalidDiscoverySegment {
                reason: "segment index >= DISCOVERY_MAX_SEGMENTS",
            });
        }
        if self.seed >= DISCOVERY_MAX_SEEDS {
            return Err(ProtocolError::InvalidDiscoverySegment {
                reason: "segment seed >= DISCOVERY_MAX_SEEDS",
            });
        }
        if self.segment == 0 && self.seed != scope_seed {
            return Err(ProtocolError::InvalidDiscoverySegment {
                reason: "segment 0 seed must equal scope_seed",
            });
        }
        let expected_session = discovery_segment_session_id(
            genesis_hash,
            epoch_id,
            self.bucket,
            self.segment,
            self.seed,
            &self.rows_sha256,
            &self.public_sha256,
        );
        if self.session_id != expected_session {
            return Err(ProtocolError::InvalidMapInvariant {
                reason: "discovery segment session_id does not match content-addressed hash",
            });
        }
        Ok(())
    }
}

/// Per-span descriptor advertised in `/discovery/v1/map` and `/discovery/v1/map/chunks/:chunk_id`.
///
/// Field declaration order defines the canonical JSON key order:
/// `epoch_id`, `start_height`, `end_height`, `entries_count`, `pir_entries_count`,
/// `spill_entries_count`, `spill_sha256`, `state`, `n_buckets`, `scope_seed`, `tables`.
#[derive(Clone, Eq, PartialEq, Debug, Serialize, Deserialize)]
pub struct DiscoveryEpochDescriptor {
    /// Zero-based contiguous span identifier.
    pub epoch_id: u32,
    /// First canonical block height covered by this span (inclusive).
    pub start_height: u32,
    /// Last canonical block height covered by this span (inclusive).
    pub end_height: u32,
    /// Total canonical discovery entries indexed in this span (`pir + spill`).
    pub entries_count: u32,
    /// Entries physically stored inside the primary bucket-row PIR segment tables.
    pub pir_entries_count: u32,
    /// Entries stored in the canonical public spill file (`GET /discovery/v1/spill/:sha256`).
    pub spill_entries_count: u32,
    /// SHA-256 digest of the canonical public spill file (`SHA-256("")` when empty).
    #[serde(with = "hex32")]
    pub spill_sha256: [u8; 32],
    /// Span lifecycle state (`open`, `closed`, or `final`).
    pub state: TableState,
    /// Exact power-of-two bucket count (`discovery_n_buckets_for(entries_count)`).
    pub n_buckets: u32,
    /// Scope seed used for bucket selection and segment `0` of every bucket.
    pub scope_seed: u32,
    /// Bucket-row segment tables sorted strictly by `(bucket, segment)` (empty iff `entries_count == 0`).
    pub tables: Vec<DiscoverySegmentDescriptor>,
}

impl DiscoveryEpochDescriptor {
    /// Derives the lifecycle state of an adaptive Discovery PIR span covering
    /// `[start_height, end_height]` with `entries_count` valid actions at `anchor_height`.
    pub fn checked_span_state(
        start_height: u32,
        end_height: u32,
        entries_count: u32,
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
        if entries_count > DISCOVERY_SPAN_ENTRIES_HARD_MAX {
            return Err(ProtocolError::InvalidMapInvariant {
                reason: "span indexed count exceeds DISCOVERY_SPAN_ENTRIES_HARD_MAX",
            });
        }
        let sealed = is_discovery_span_sealed(start_height, end_height, entries_count)?;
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

    /// Constructs a validated descriptor from built segment descriptors and spill accounting.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        genesis_hash: &[u8; 32],
        epoch_id: u32,
        start_height: u32,
        end_height: u32,
        anchor_height: u32,
        entries_count: u32,
        pir_entries_count: u32,
        spill_entries_count: u32,
        spill_sha256: [u8; 32],
        n_buckets: u32,
        scope_seed: u32,
        tables: Vec<DiscoverySegmentDescriptor>,
    ) -> Result<Self, ProtocolError> {
        let state =
            Self::checked_span_state(start_height, end_height, entries_count, anchor_height)?;
        let desc = Self {
            epoch_id,
            start_height,
            end_height,
            entries_count,
            pir_entries_count,
            spill_entries_count,
            spill_sha256,
            state,
            n_buckets,
            scope_seed,
            tables,
        };
        desc.validate_segments(genesis_hash)?;
        Ok(desc)
    }

    /// Returns all segment descriptors belonging to `bucket` in ascending segment order.
    pub fn bucket_segments(
        &self,
        bucket: u32,
    ) -> impl Iterator<Item = &DiscoverySegmentDescriptor> {
        self.tables.iter().filter(move |t| t.bucket == bucket)
    }

    /// Validates this span descriptor against enclosing map header invariants.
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
        let expected_state = Self::checked_span_state(
            self.start_height,
            self.end_height,
            self.entries_count,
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
        self.validate_segments(genesis_hash)?;
        Ok(())
    }

    pub(crate) fn validate_segments(&self, genesis_hash: &[u8; 32]) -> Result<(), ProtocolError> {
        let sum_opt = self.pir_entries_count.checked_add(self.spill_entries_count);
        if sum_opt != Some(self.entries_count) {
            return Err(ProtocolError::InvalidMapInvariant {
                reason: "discovery pir_entries_count + spill_entries_count != entries_count",
            });
        }
        if self.spill_entries_count == 0 && self.spill_sha256 != sha256_bytes(&[]) {
            return Err(ProtocolError::InvalidMapInvariant {
                reason: "empty discovery spill file must commit SHA-256 of empty bytes",
            });
        }
        if self.n_buckets == 0
            || self.n_buckets > DISCOVERY_MAX_BUCKETS
            || !self.n_buckets.is_power_of_two()
        {
            return Err(ProtocolError::InvalidDiscoverySegment {
                reason: "n_buckets must be a power of two in 1..=64",
            });
        }
        let expected_n_buckets = discovery_n_buckets_for(self.entries_count as usize);
        if self.n_buckets != expected_n_buckets {
            return Err(ProtocolError::InvalidDiscoverySegment {
                reason: "n_buckets must equal exact discovery_n_buckets_for(entries_count)",
            });
        }
        if self.scope_seed >= DISCOVERY_MAX_SEEDS {
            return Err(ProtocolError::InvalidDiscoverySegment {
                reason: "scope_seed >= DISCOVERY_MAX_SEEDS",
            });
        }
        if self.entries_count == 0 {
            if !self.tables.is_empty() {
                return Err(ProtocolError::InvalidDiscoverySegment {
                    reason: "empty discovery span must not advertise tables",
                });
            }
            if self.n_buckets != 1 || self.scope_seed != 0 {
                return Err(ProtocolError::InvalidDiscoverySegment {
                    reason: "empty discovery span must have n_buckets=1 and scope_seed=0",
                });
            }
            return Ok(());
        }
        if self.tables.is_empty() && self.pir_entries_count > 0 {
            return Err(ProtocolError::InvalidDiscoverySegment {
                reason: "non-empty PIR discovery span must contain segment tables",
            });
        }
        if self.tables.is_empty() {
            return Ok(());
        }

        let mut expected_bucket = 0u32;
        let mut expected_segment = 0u32;
        let mut entries_sum = 0u64;

        for (idx, seg) in self.tables.iter().enumerate() {
            seg.validate(genesis_hash, self.epoch_id, self.n_buckets, self.scope_seed)?;
            if idx == 0 {
                if seg.bucket != 0 || seg.segment != 0 {
                    return Err(ProtocolError::InvalidDiscoverySegment {
                        reason: "tables must begin at (bucket=0, segment=0)",
                    });
                }
            } else if seg.bucket == expected_bucket {
                if seg.segment != expected_segment + 1 {
                    return Err(ProtocolError::InvalidDiscoverySegment {
                        reason: "segments within a bucket must be contiguous from 0",
                    });
                }
                expected_segment = seg.segment;
            } else if seg.bucket == expected_bucket + 1 && seg.segment == 0 {
                expected_bucket = seg.bucket;
                expected_segment = 0;
            } else {
                return Err(ProtocolError::InvalidDiscoverySegment {
                    reason: "tables must be sorted strictly by contiguous (bucket, segment)",
                });
            }
            entries_sum += u64::from(seg.entries_count);
        }

        if expected_bucket + 1 != self.n_buckets {
            return Err(ProtocolError::InvalidDiscoverySegment {
                reason: "every bucket in 0..n_buckets must be present",
            });
        }
        if entries_sum != u64::from(self.pir_entries_count) {
            return Err(ProtocolError::InvalidMapInvariant {
                reason: "discovery segment entries_count sum mismatch against pir_entries_count",
            });
        }
        Ok(())
    }
}
