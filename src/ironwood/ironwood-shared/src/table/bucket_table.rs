//! Bucket-row `4k8` Discovery PIR placement, seed search, and deterministic
//! overflow segmentation (`MAX_BUCKETS = 64`, `MAX_SEEDS = 64`, `MAX_SEGMENTS = 8`).
//!
//! Fixed `4,096 × 8,192 B` bucket-row segment tables: every bucket has `1..=8` tables,
//! tables, hits and misses produce identical query transcripts, duplicate tags stay intact in
//! canonical ordinal order, and `epoch_id` is mixed into placement so polling the same tag
//! across spans maps to unrelated buckets.

use std::fmt;

use sha2::{Digest, Sha256};

use super::discovery_entry::DiscoveryEntry;
use super::discovery_row::{encode_discovery_row, verify_discovery_table_zero_padding};
use super::discovery_tag::DiscoveryTag;
use crate::error::ProtocolError;
use crate::protocol::{
    sha256_bytes, SessionId, DISCOVERY_MAX_BUCKETS, DISCOVERY_MAX_SEEDS, DISCOVERY_MAX_SEGMENTS,
    DISCOVERY_PLACE_DOMAIN, DISCOVERY_PROTOCOL_ID, DISCOVERY_ROW_ENTRIES_COUNT_MAX,
    DISCOVERY_SESSION_ID_DOMAIN, DISCOVERY_SPAN_ENTRIES_TARGET, ROW_BYTES, TABLE_BYTES,
    TABLE_ROWS_COUNT,
};

/// One built `(bucket, segment)` `32 MiB` Discovery PIR table.
#[derive(Clone, Eq, PartialEq)]
pub struct BuiltDiscoverySegment {
    /// Bucket index within `0..n_buckets`.
    pub bucket: u32,
    /// Segment index within the bucket (`0..k`, `k <= DISCOVERY_MAX_SEGMENTS`).
    pub segment: u32,
    /// Placement seed used for rows of this segment (`scope_seed` when `segment == 0`).
    pub seed: u32,
    /// Total occupied entries stored in this table.
    pub entries_count: u32,
    /// Raw `4,096 × 8,192 B` (`32 MiB`) row buffer.
    pub rows: Vec<u8>,
    /// Per-row occupancy counts (`0..=4`) for all `4,096` rows.
    pub row_counts: Box<[u8; TABLE_ROWS_COUNT as usize]>,
    /// SHA-256 digest of `rows`.
    pub rows_sha256: [u8; 32],
}

impl fmt::Debug for BuiltDiscoverySegment {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BuiltDiscoverySegment")
            .field("bucket", &self.bucket)
            .field("segment", &self.segment)
            .field("seed", &self.seed)
            .field("entries_count", &self.entries_count)
            .field("rows_sha256", &hex::encode(self.rows_sha256))
            .finish()
    }
}

/// All bucket-row segment tables built deterministically for one Discovery PIR span.
#[derive(Clone, Eq, PartialEq, Debug)]
pub struct BuiltDiscoveryScopeTables {
    /// Power-of-two bucket count (`1..=64`).
    pub n_buckets: u32,
    /// Scope seed used for bucket selection and segment `0` of every bucket.
    pub scope_seed: u32,
    /// Built segment tables sorted strictly by `(bucket, segment)` (empty iff span has 0 entries).
    pub segments: Vec<BuiltDiscoverySegment>,
}

impl BuiltDiscoveryScopeTables {
    /// Total occupied entries across all segments.
    pub fn total_entries(&self) -> u64 {
        self.segments
            .iter()
            .map(|seg| u64::from(seg.entries_count))
            .sum()
    }

    /// Returns all segments belonging to `bucket` in ascending segment order.
    pub fn segments_for_bucket(&self, bucket: u32) -> Vec<&BuiltDiscoverySegment> {
        self.segments
            .iter()
            .filter(|seg| seg.bucket == bucket)
            .collect()
    }
}

/// Computes the scope-salted SHA-256 placement digest:
/// `SHA-256("zcash/ironwood/discovery/v1/place\0" || genesis_hash(32) || epoch_id(u32 LE)
///          || seed(u32 LE) || tag(32))`.
pub fn discovery_placement_hash(
    genesis_hash: &[u8; 32],
    epoch_id: u32,
    seed: u32,
    tag: DiscoveryTag,
) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(DISCOVERY_PLACE_DOMAIN);
    hasher.update(genesis_hash);
    hasher.update(epoch_id.to_le_bytes());
    hasher.update(seed.to_le_bytes());
    hasher.update(tag.as_bytes());
    hasher.finalize().into()
}

/// Extracts the bucket index (`0..n_buckets`) from `discovery_placement_hash(...)[4..8]`.
#[inline]
pub fn discovery_bucket_of_hash(hash: &[u8; 32], n_buckets: u32) -> u32 {
    debug_assert!(n_buckets >= 1 && n_buckets.is_power_of_two());
    u32::from_le_bytes([hash[4], hash[5], hash[6], hash[7]]) % n_buckets
}

/// Extracts the row index (`0..4,096`) from `discovery_placement_hash(...)[0..4]`.
#[inline]
pub fn discovery_row_of_hash(hash: &[u8; 32]) -> u32 {
    u32::from_le_bytes([hash[0], hash[1], hash[2], hash[3]]) % TABLE_ROWS_COUNT
}

/// Computes `(genesis_hash, epoch_id, scope_seed, n_buckets, tag)` -> bucket index.
#[inline]
pub fn discovery_bucket_index(
    genesis_hash: &[u8; 32],
    epoch_id: u32,
    scope_seed: u32,
    n_buckets: u32,
    tag: DiscoveryTag,
) -> u32 {
    let hash = discovery_placement_hash(genesis_hash, epoch_id, scope_seed, tag);
    discovery_bucket_of_hash(&hash, n_buckets)
}

/// Computes `(genesis_hash, epoch_id, seed, tag)` -> row index in `0..4,096`.
#[inline]
pub fn discovery_row_index(
    genesis_hash: &[u8; 32],
    epoch_id: u32,
    seed: u32,
    tag: DiscoveryTag,
) -> u32 {
    let hash = discovery_placement_hash(genesis_hash, epoch_id, seed, tag);
    discovery_row_of_hash(&hash)
}

/// Chooses the smallest power-of-two bucket count (`1..=64`) keeping expected mean load at or
/// below `0.50` entries per row (`entries / (n_buckets * 4,096) <= 0.50`).
pub fn discovery_n_buckets_for(entries_count: usize) -> u32 {
    if entries_count == 0 {
        return 1;
    }
    let raw = (entries_count as u64)
        .div_ceil(u64::from(DISCOVERY_SPAN_ENTRIES_TARGET))
        .max(1) as u32;
    raw.next_power_of_two().min(DISCOVERY_MAX_BUCKETS)
}

/// Computes the canonical content-addressed [`SessionId`] for one Discovery PIR `(bucket, segment)`
/// table, committing protocol id, `genesis_hash`, `epoch_id`, `bucket`, `segment`, `seed`,
/// `rows_sha256`, and `public_sha256`.
pub fn discovery_segment_session_id(
    genesis_hash: &[u8; 32],
    epoch_id: u32,
    bucket: u32,
    segment: u32,
    seed: u32,
    rows_sha256: &[u8; 32],
    public_sha256: &[u8; 32],
) -> SessionId {
    let mut hasher = Sha256::new();
    hasher.update(DISCOVERY_SESSION_ID_DOMAIN);
    hasher.update(DISCOVERY_PROTOCOL_ID.as_bytes());
    hasher.update([0u8]);
    hasher.update(genesis_hash);
    hasher.update(epoch_id.to_le_bytes());
    hasher.update(bucket.to_le_bytes());
    hasher.update(segment.to_le_bytes());
    hasher.update(seed.to_le_bytes());
    hasher.update(rows_sha256);
    hasher.update(public_sha256);
    SessionId::from_bytes(hasher.finalize().into())
}

/// Deterministically builds `4k8` bucket-row segment tables for one span's
/// entries (supplied in strictly non-decreasing `(height, tx_index, action_index)` ordinal order).
///
/// Placement algorithm:
/// 1. Empty span -> `(n_buckets = 1, scope_seed = 0, segments = [])`.
/// 2. Choose `n_buckets = discovery_n_buckets_for(entries.len())`.
/// 3. Search `seed in 0..64` for a collision-free placement (`<= 4` entries per `(bucket, row)`).
///    If found, return one segment (`segment = 0, seed`) per bucket `0..n_buckets`.
/// 4. Otherwise set `scope_seed = 0`, partition entries into buckets under seed `0`, and per
///    bucket fill segment `0` in ordinal order spilling full-row entries to segment `1..k`.
///    Each spill segment `k >= 1` searches `seed in 0..64` before spilling again; fails closed
///    if any bucket needs more than `DISCOVERY_MAX_SEGMENTS` (`8`) segments.
pub fn build_discovery_scope_tables(
    genesis_hash: &[u8; 32],
    epoch_id: u32,
    entries: &[DiscoveryEntry],
) -> Result<BuiltDiscoveryScopeTables, ProtocolError> {
    validate_scope_entries(entries)?;
    if entries.is_empty() {
        return Ok(BuiltDiscoveryScopeTables {
            n_buckets: 1,
            scope_seed: 0,
            segments: Vec::new(),
        });
    }

    let n_buckets = discovery_n_buckets_for(entries.len());
    let rows_total = TABLE_ROWS_COUNT as usize;
    let slots_max = DISCOVERY_ROW_ENTRIES_COUNT_MAX as usize;

    let mut placements_at_zero: Vec<(u32, u32)> = Vec::with_capacity(entries.len());
    for seed in 0..DISCOVERY_MAX_SEEDS {
        let mut counts = vec![0u8; n_buckets as usize * rows_total];
        let mut fits = true;
        let mut placements = Vec::with_capacity(entries.len());
        for entry in entries {
            let h = discovery_placement_hash(genesis_hash, epoch_id, seed, entry.tag);
            let bucket = discovery_bucket_of_hash(&h, n_buckets);
            let row = discovery_row_of_hash(&h);
            let cell = bucket as usize * rows_total + row as usize;
            counts[cell] = counts[cell].saturating_add(1);
            if usize::from(counts[cell]) > slots_max {
                fits = false;
            }
            placements.push((bucket, row));
        }

        if fits {
            let mut per_bucket: Vec<Vec<(u32, usize)>> = vec![Vec::new(); n_buckets as usize];
            for (entry_idx, &(bucket, row)) in placements.iter().enumerate() {
                per_bucket[bucket as usize].push((row, entry_idx));
            }
            let mut segments = Vec::with_capacity(n_buckets as usize);
            for (bucket, members) in per_bucket.into_iter().enumerate() {
                segments.push(encode_segment_table(
                    entries,
                    bucket as u32,
                    0,
                    seed,
                    &members,
                )?);
            }
            return Ok(BuiltDiscoveryScopeTables {
                n_buckets,
                scope_seed: seed,
                segments,
            });
        }

        if seed == 0 {
            placements_at_zero = placements;
        }
    }

    // Fallback: bucket assignment fixed under scope_seed = 0; each bucket spills deterministically.
    let mut bucket_entries: Vec<Vec<usize>> = vec![Vec::new(); n_buckets as usize];
    for (entry_idx, &(bucket, _)) in placements_at_zero.iter().enumerate() {
        bucket_entries[bucket as usize].push(entry_idx);
    }

    let mut all_segments = Vec::new();
    for (bucket, mut remaining) in bucket_entries.into_iter().enumerate() {
        let bucket_u32 = bucket as u32;
        let mut segment_idx: u32 = 0;

        loop {
            if segment_idx >= DISCOVERY_MAX_SEGMENTS {
                return Err(ProtocolError::DiscoveryMaxSegmentsExceeded {
                    bucket: bucket_u32,
                    max_segments: DISCOVERY_MAX_SEGMENTS,
                });
            }

            if segment_idx == 0 && remaining.is_empty() {
                all_segments.push(encode_segment_table(entries, bucket_u32, 0, 0, &[])?);
                break;
            }

            // Segment 0 is fixed at seed 0 (matching scope_seed); spill segments search 0..64.
            let chosen = if segment_idx == 0 {
                None
            } else {
                find_fitting_seed(genesis_hash, epoch_id, entries, &remaining)
            };

            if let Some((seed, members)) = chosen {
                all_segments.push(encode_segment_table(
                    entries,
                    bucket_u32,
                    segment_idx,
                    seed,
                    &members,
                )?);
                break;
            }

            let mut row_counts = vec![0u8; rows_total];
            let mut placed = Vec::with_capacity(remaining.len());
            let mut spilled = Vec::new();
            for entry_idx in remaining {
                let row = discovery_row_index(genesis_hash, epoch_id, 0, entries[entry_idx].tag);
                if usize::from(row_counts[row as usize]) < slots_max {
                    row_counts[row as usize] += 1;
                    placed.push((row, entry_idx));
                } else {
                    spilled.push(entry_idx);
                }
            }
            all_segments.push(encode_segment_table(
                entries,
                bucket_u32,
                segment_idx,
                0,
                &placed,
            )?);

            if spilled.is_empty() {
                break;
            }
            remaining = spilled;
            segment_idx += 1;
        }
    }

    Ok(BuiltDiscoveryScopeTables {
        n_buckets,
        scope_seed: 0,
        segments: all_segments,
    })
}

fn validate_scope_entries(entries: &[DiscoveryEntry]) -> Result<(), ProtocolError> {
    let mut prev_ordinal: Option<(u32, u32, u32)> = None;
    for entry in entries {
        if !entry.is_valid_non_empty() {
            return Err(ProtocolError::DiscoveryNonCanonicalOrder {
                reason: "discovery scope entry must have non-zero tag",
            });
        }
        let ord = entry.ordinal();
        if let Some(prev) = prev_ordinal {
            if ord < prev {
                return Err(ProtocolError::DiscoveryNonCanonicalOrder {
                    reason: "discovery scope entries must be in non-decreasing ordinal order",
                });
            }
        }
        prev_ordinal = Some(ord);
    }
    Ok(())
}

fn find_fitting_seed(
    genesis_hash: &[u8; 32],
    epoch_id: u32,
    entries: &[DiscoveryEntry],
    indices: &[usize],
) -> Option<(u32, Vec<(u32, usize)>)> {
    let rows_total = TABLE_ROWS_COUNT as usize;
    let slots_max = DISCOVERY_ROW_ENTRIES_COUNT_MAX as usize;
    for seed in 0..DISCOVERY_MAX_SEEDS {
        let mut row_counts = vec![0u8; rows_total];
        let mut members = Vec::with_capacity(indices.len());
        let mut fits = true;
        for &entry_idx in indices {
            let row = discovery_row_index(genesis_hash, epoch_id, seed, entries[entry_idx].tag);
            row_counts[row as usize] = row_counts[row as usize].saturating_add(1);
            if usize::from(row_counts[row as usize]) > slots_max {
                fits = false;
                break;
            }
            members.push((row, entry_idx));
        }
        if fits {
            return Some((seed, members));
        }
    }
    None
}

fn encode_segment_table(
    entries: &[DiscoveryEntry],
    bucket: u32,
    segment: u32,
    seed: u32,
    members: &[(u32, usize)],
) -> Result<BuiltDiscoverySegment, ProtocolError> {
    let rows_total = TABLE_ROWS_COUNT as usize;
    let row_len = ROW_BYTES as usize;
    let mut rows = vec![0u8; TABLE_BYTES as usize];
    let mut row_buckets: Vec<Vec<DiscoveryEntry>> = vec![Vec::new(); rows_total];

    for &(row, entry_idx) in members {
        row_buckets[row as usize].push(entries[entry_idx].clone());
    }

    let mut row_counts: Box<[u8; TABLE_ROWS_COUNT as usize]> = vec![0u8; rows_total]
        .into_boxed_slice()
        .try_into()
        .expect("row_counts equals TABLE_ROWS_COUNT");

    for (row_idx, bucket_row_entries) in row_buckets.into_iter().enumerate() {
        if bucket_row_entries.is_empty() {
            continue;
        }
        row_counts[row_idx] = bucket_row_entries.len() as u8;
        let start = row_idx * row_len;
        let row_slice: &mut [u8; ROW_BYTES as usize] = (&mut rows[start..start + row_len])
            .try_into()
            .expect("row slice equals ROW_BYTES");
        encode_discovery_row(row_slice, &bucket_row_entries)?;
    }

    verify_discovery_table_zero_padding(&rows, &row_counts)?;
    let rows_sha256 = sha256_bytes(&rows);
    Ok(BuiltDiscoverySegment {
        bucket,
        segment,
        seed,
        entries_count: members.len() as u32,
        rows,
        row_counts,
        rows_sha256,
    })
}
