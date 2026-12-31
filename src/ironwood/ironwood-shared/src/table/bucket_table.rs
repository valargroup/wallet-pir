//! Bucket-row `4k8` Discovery PIR placement, seed search, and deterministic
//! overflow segmentation (`MAX_BUCKETS = 64`, `MAX_SEEDS = 64`, `MAX_SEGMENTS = 8`).
//!
//! Fixed `4,096 × 8,192 B` bucket-row segment tables keyed by each tag's leading 16-byte
//! [`DiscoveryLookup`] prefix:
//! every bucket has `1..=8` tables, hits and misses produce identical query transcripts,
//! entries sharing a 16-byte lookup stay intact in canonical `(tag, height, tx_index, action_index)`
//! order (grouped by `(lookup, bind_suffix, ordinal)`), and `epoch_id` is mixed into placement so
//! polling the same lookup across spans maps to unrelated buckets.

use std::collections::HashMap;
use std::fmt;

use sha2::{Digest, Sha256};

use super::discovery_entry::DiscoveryEntry;
use super::discovery_row::{encode_discovery_row, verify_discovery_table_zero_padding};
use super::discovery_tag::{DiscoveryLookup, DiscoveryTag};
use crate::error::ProtocolError;
use crate::protocol::{
    sha256_bytes, SessionId, DISCOVERY_ENTRY_BYTES, DISCOVERY_MAX_BUCKETS, DISCOVERY_MAX_SEEDS,
    DISCOVERY_MAX_SEGMENTS, DISCOVERY_PLACE_DOMAIN, DISCOVERY_PROTOCOL_ID,
    DISCOVERY_ROW_ENTRIES_COUNT_MAX, DISCOVERY_SESSION_ID_DOMAIN, DISCOVERY_SPAN_ENTRIES_HARD_MAX,
    DISCOVERY_SPAN_ENTRIES_TARGET, DISCOVERY_SPILL_BYTES_MAX, DISCOVERY_TAG_CAP_PER_SPAN,
    ROW_BYTES, TABLE_BYTES, TABLE_ROWS_COUNT,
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

/// All bucket-row segment tables plus canonical public spill file built deterministically
/// for one Discovery PIR span (`pir_entries_count + spill_entries.len() == total`).
#[derive(Clone, Eq, PartialEq, Debug)]
pub struct BuiltDiscoveryScopeTables {
    /// Power-of-two bucket count (`1..=64`).
    pub n_buckets: u32,
    /// Scope seed used for bucket selection and segment `0` of every bucket.
    pub scope_seed: u32,
    /// Built segment tables sorted strictly by `(bucket, segment)` (empty iff span has 0 entries).
    pub segments: Vec<BuiltDiscoverySegment>,
    /// Number of entries physically stored in the primary bucket-row PIR segments.
    pub pir_entries_count: u32,
    /// Entries overflowing the per-lookup cap (`K = 4`) or 8-segment cap, sorted by canonical
    /// `(tag, height, tx_index, action_index)`.
    pub spill_entries: Vec<DiscoveryEntry>,
    /// Encoded canonical spill file (`spill_entries.len() * 1,858 B`, `<= 4,416,466 B`).
    pub spill_bytes: Vec<u8>,
    /// SHA-256 digest of `spill_bytes` (`SHA-256("")` when empty).
    pub spill_sha256: [u8; 32],
}

impl BuiltDiscoveryScopeTables {
    /// Total occupied entries stored across primary PIR segments.
    pub fn total_entries(&self) -> u64 {
        self.segments
            .iter()
            .map(|seg| u64::from(seg.entries_count))
            .sum()
    }

    /// Total canonical indexed entries across primary PIR segments and the public spill file.
    pub fn total_indexed_entries(&self) -> u64 {
        u64::from(self.pir_entries_count) + self.spill_entries.len() as u64
    }

    /// Returns all segments belonging to `bucket` in ascending segment order.
    pub fn segments_for_bucket(&self, bucket: u32) -> Vec<&BuiltDiscoverySegment> {
        self.segments
            .iter()
            .filter(|seg| seg.bucket == bucket)
            .collect()
    }
}

/// Computes the scope-salted SHA-256 placement digest over a 16-byte [`DiscoveryLookup`] prefix:
/// `SHA-256("zcash/ironwood/discovery/v1/place\0" || genesis_hash(32) || epoch_id(u32 LE)
///          || seed(u32 LE) || lookup(16))`.
pub fn discovery_placement_hash(
    genesis_hash: &[u8; 32],
    epoch_id: u32,
    seed: u32,
    lookup: DiscoveryLookup,
) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(DISCOVERY_PLACE_DOMAIN);
    hasher.update(genesis_hash);
    hasher.update(epoch_id.to_le_bytes());
    hasher.update(seed.to_le_bytes());
    hasher.update(lookup);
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

/// Computes `(genesis_hash, epoch_id, scope_seed, n_buckets, lookup)` -> bucket index.
#[inline]
pub fn discovery_bucket_index(
    genesis_hash: &[u8; 32],
    epoch_id: u32,
    scope_seed: u32,
    n_buckets: u32,
    lookup: DiscoveryLookup,
) -> u32 {
    let hash = discovery_placement_hash(genesis_hash, epoch_id, scope_seed, lookup);
    discovery_bucket_of_hash(&hash, n_buckets)
}

/// Computes `(genesis_hash, epoch_id, seed, lookup)` -> row index in `0..4,096`.
#[inline]
pub fn discovery_row_index(
    genesis_hash: &[u8; 32],
    epoch_id: u32,
    seed: u32,
    lookup: DiscoveryLookup,
) -> u32 {
    let hash = discovery_placement_hash(genesis_hash, epoch_id, seed, lookup);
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

/// Deterministically builds total, lossless `4k8` bucket-row segment tables plus a bounded
/// public spill file (`<= 4,416,466 B`) for one span's entries (supplied in strictly
/// non-decreasing `(height, tx_index, action_index)` ordinal order).
///
/// Placement algorithm (Option A):
/// 1. Empty span -> `(n_buckets = 1, scope_seed = 0, segments = [], spill = [])`.
/// 2. Enforce `entries.len() <= DISCOVERY_SPAN_ENTRIES_HARD_MAX (2,377)`.
/// 3. Apply per-lookup-prefix primary admission cap `K = 4`: first `4` entries sharing a 16-byte
///    [`DiscoveryLookup`] prefix enter primary placement; the 5th+ entries for any lookup prefix
///    go directly to the public spill file.
/// 4. Choose exact `n_buckets = discovery_n_buckets_for(entries.len())`.
/// 5. Search `seed in 0..64` (smallest wins) for a collision-free placement of primary entries
///    (`<= 4` per `(bucket, row)`), placing by each entry's 16-byte `tag.lookup()`.
/// 6. Otherwise fix `scope_seed = 0`, partition primary entries by bucket under seed `0`, and
///    pack up to `DISCOVERY_MAX_SEGMENTS (8)` segments per bucket:
///    - Segment `0` uses fixed seed `0`.
///    - Spill segments `1..=7` pick the smallest seed in `0..64` that fits all remaining
///      entries, or else the smallest seed that minimizes leftover spill count.
///    - Any entries still left over after segment `7` move to the public spill file.
/// 7. Sort all spilled entries by `(tag, height, tx_index, action_index)` (grouping entries by
///    their leading 16-byte lookup prefix, then `cmx`-bound suffix, then chain ordinal), encode
///    contiguous `1,858 B` records, and hash with SHA-256.
pub fn build_discovery_scope_tables(
    genesis_hash: &[u8; 32],
    epoch_id: u32,
    entries: &[DiscoveryEntry],
) -> Result<BuiltDiscoveryScopeTables, ProtocolError> {
    validate_scope_entries(entries)?;
    if entries.len() > DISCOVERY_SPAN_ENTRIES_HARD_MAX as usize {
        return Err(ProtocolError::InvalidMapInvariant {
            reason: "span indexed count exceeds DISCOVERY_SPAN_ENTRIES_HARD_MAX",
        });
    }
    if entries.is_empty() {
        return Ok(BuiltDiscoveryScopeTables {
            n_buckets: 1,
            scope_seed: 0,
            segments: Vec::new(),
            pir_entries_count: 0,
            spill_entries: Vec::new(),
            spill_bytes: Vec::new(),
            spill_sha256: sha256_bytes(&[]),
        });
    }

    let n_buckets = discovery_n_buckets_for(entries.len());
    let rows_total = TABLE_ROWS_COUNT as usize;
    let slots_max = DISCOVERY_ROW_ENTRIES_COUNT_MAX as usize;

    // Step 3: Per-16-byte-lookup cap K = 4 in canonical ordinal order.
    let mut lookup_counts: HashMap<DiscoveryLookup, u32> = HashMap::new();
    let mut primary_indices: Vec<usize> = Vec::with_capacity(entries.len());
    let mut spill_indices: Vec<usize> = Vec::new();
    for (idx, entry) in entries.iter().enumerate() {
        let count = lookup_counts.entry(entry.lookup()).or_insert(0);
        if *count < DISCOVERY_TAG_CAP_PER_SPAN {
            *count += 1;
            primary_indices.push(idx);
        } else {
            spill_indices.push(idx);
        }
    }

    // Step 5: Try single-segment collision-free placement over seeds 0..64.
    let mut placements_at_zero: Vec<(u32, u32)> = Vec::with_capacity(primary_indices.len());
    let mut single_seg_result: Option<(u32, Vec<BuiltDiscoverySegment>)> = None;
    for seed in 0..DISCOVERY_MAX_SEEDS {
        let mut counts = vec![0u8; n_buckets as usize * rows_total];
        let mut fits = true;
        let mut placements = Vec::with_capacity(primary_indices.len());
        for &entry_idx in &primary_indices {
            let h =
                discovery_placement_hash(genesis_hash, epoch_id, seed, entries[entry_idx].lookup());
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
            for (&entry_idx, &(bucket, row)) in primary_indices.iter().zip(placements.iter()) {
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
            single_seg_result = Some((seed, segments));
            break;
        }

        if seed == 0 {
            placements_at_zero = placements;
        }
    }

    let (scope_seed, all_segments) = if let Some((seed, segments)) = single_seg_result {
        (seed, segments)
    } else {
        // Step 6: Bucket assignment fixed under scope_seed = 0; each bucket packs up to
        // DISCOVERY_MAX_SEGMENTS (8) segments using smallest min-spill seed tie-breaking.
        let mut bucket_entries: Vec<Vec<usize>> = vec![Vec::new(); n_buckets as usize];
        for (&entry_idx, &(bucket, _)) in primary_indices.iter().zip(placements_at_zero.iter()) {
            bucket_entries[bucket as usize].push(entry_idx);
        }

        let mut segments = Vec::new();
        for (bucket, mut remaining) in bucket_entries.into_iter().enumerate() {
            let bucket_u32 = bucket as u32;
            for segment_idx in 0..DISCOVERY_MAX_SEGMENTS {
                if segment_idx == 0 && remaining.is_empty() {
                    segments.push(encode_segment_table(entries, bucket_u32, 0, 0, &[])?);
                    break;
                }
                if remaining.is_empty() {
                    break;
                }

                let chosen_seed = if segment_idx == 0 {
                    0
                } else {
                    find_min_spill_seed(genesis_hash, epoch_id, entries, &remaining)
                };

                let mut row_counts = vec![0u8; rows_total];
                let mut placed = Vec::with_capacity(remaining.len());
                let mut spilled = Vec::new();
                for entry_idx in remaining {
                    let row = discovery_row_index(
                        genesis_hash,
                        epoch_id,
                        chosen_seed,
                        entries[entry_idx].lookup(),
                    );
                    if usize::from(row_counts[row as usize]) < slots_max {
                        row_counts[row as usize] += 1;
                        placed.push((row, entry_idx));
                    } else {
                        spilled.push(entry_idx);
                    }
                }
                segments.push(encode_segment_table(
                    entries,
                    bucket_u32,
                    segment_idx,
                    chosen_seed,
                    &placed,
                )?);
                remaining = spilled;
            }
            if !remaining.is_empty() {
                spill_indices.extend(remaining);
            }
        }
        (0, segments)
    };

    // Step 7: Encode canonical sorted public spill file.
    spill_indices.sort_by_key(|&idx| entries[idx].sort_key());
    let mut spill_entries = Vec::with_capacity(spill_indices.len());
    let mut spill_bytes = Vec::with_capacity(spill_indices.len() * DISCOVERY_ENTRY_BYTES as usize);
    for idx in spill_indices {
        let entry = entries[idx].clone();
        let mut slot = [0u8; DISCOVERY_ENTRY_BYTES as usize];
        entry.encode_into(&mut slot);
        spill_bytes.extend_from_slice(&slot);
        spill_entries.push(entry);
    }
    debug_assert!(spill_bytes.len() <= DISCOVERY_SPILL_BYTES_MAX as usize);
    let spill_sha256 = sha256_bytes(&spill_bytes);
    let pir_entries_count: u32 = all_segments.iter().map(|s| s.entries_count).sum();
    debug_assert_eq!(
        u64::from(pir_entries_count) + spill_entries.len() as u64,
        entries.len() as u64
    );

    Ok(BuiltDiscoveryScopeTables {
        n_buckets,
        scope_seed,
        segments: all_segments,
        pir_entries_count,
        spill_entries,
        spill_bytes,
        spill_sha256,
    })
}

/// Decodes and verifies a canonical Discovery PIR public spill file against the
/// enclosing span descriptor's `spill_entries_count`, `spill_sha256`, and height bounds.
pub fn decode_spill_file(
    bytes: &[u8],
    expected_count: u32,
    expected_sha256: &[u8; 32],
    start_height: u32,
    end_height: u32,
) -> Result<Vec<DiscoveryEntry>, ProtocolError> {
    if bytes.len() > DISCOVERY_SPILL_BYTES_MAX as usize {
        return Err(ProtocolError::InvalidLength {
            context: "Discovery spill file",
            expected_bytes: DISCOVERY_SPILL_BYTES_MAX,
            actual_bytes: bytes.len() as u64,
        });
    }
    let expected_len = expected_count.checked_mul(DISCOVERY_ENTRY_BYTES).ok_or(
        ProtocolError::InvalidMapInvariant {
            reason: "discovery spill file length overflow",
        },
    )?;
    if bytes.len() as u64 != u64::from(expected_len) {
        return Err(ProtocolError::InvalidLength {
            context: "Discovery spill file",
            expected_bytes: expected_len,
            actual_bytes: bytes.len() as u64,
        });
    }
    if sha256_bytes(bytes) != *expected_sha256 {
        return Err(ProtocolError::DigestMismatch {
            context: "Discovery spill file sha256",
        });
    }

    let mut entries = Vec::with_capacity(expected_count as usize);
    let mut prev_sort_key: Option<(DiscoveryTag, u32, u32, u32)> = None;
    for chunk in bytes.chunks_exact(DISCOVERY_ENTRY_BYTES as usize) {
        let slot: &[u8; DISCOVERY_ENTRY_BYTES as usize] = chunk
            .try_into()
            .expect("chunk equals DISCOVERY_ENTRY_BYTES");
        let entry = DiscoveryEntry::decode(slot);
        if !entry.is_valid_non_empty() {
            return Err(ProtocolError::DiscoveryNonCanonicalOrder {
                reason: "spill file entry has height == 0",
            });
        }
        if entry.height < start_height || entry.height > end_height {
            return Err(ProtocolError::InvalidMapInvariant {
                reason: "spill file entry height outside span bounds",
            });
        }
        let sort_key = entry.sort_key();
        if let Some(prev) = prev_sort_key {
            if sort_key <= prev {
                return Err(ProtocolError::DiscoveryNonCanonicalOrder {
                    reason:
                        "spill file entries are not strictly sorted by (tag, height, tx_index, action_index)",
                });
            }
        }
        prev_sort_key = Some(sort_key);
        entries.push(entry);
    }
    Ok(entries)
}

fn validate_scope_entries(entries: &[DiscoveryEntry]) -> Result<(), ProtocolError> {
    let mut prev_ordinal: Option<(u32, u32, u32)> = None;
    for entry in entries {
        if !entry.is_valid_non_empty() {
            return Err(ProtocolError::DiscoveryNonCanonicalOrder {
                reason: "discovery scope entry must have height > 0",
            });
        }
        let ord = entry.ordinal();
        if let Some(prev) = prev_ordinal {
            if ord <= prev {
                return Err(ProtocolError::DiscoveryNonCanonicalOrder {
                    reason: "discovery scope entries must be in strictly increasing ordinal order",
                });
            }
        }
        prev_ordinal = Some(ord);
    }
    Ok(())
}

/// Picks the smallest seed in `0..DISCOVERY_MAX_SEEDS` minimizing leftover spilled entries
/// (returning immediately on the first zero-spill seed).
fn find_min_spill_seed(
    genesis_hash: &[u8; 32],
    epoch_id: u32,
    entries: &[DiscoveryEntry],
    indices: &[usize],
) -> u32 {
    let rows_total = TABLE_ROWS_COUNT as usize;
    let slots_max = DISCOVERY_ROW_ENTRIES_COUNT_MAX as usize;
    let mut best_seed = 0u32;
    let mut best_spilled = usize::MAX;
    for seed in 0..DISCOVERY_MAX_SEEDS {
        let mut row_counts = vec![0u8; rows_total];
        let mut spilled = 0usize;
        for &entry_idx in indices {
            let row =
                discovery_row_index(genesis_hash, epoch_id, seed, entries[entry_idx].lookup());
            if usize::from(row_counts[row as usize]) < slots_max {
                row_counts[row as usize] += 1;
            } else {
                spilled += 1;
            }
        }
        if spilled == 0 {
            return seed;
        }
        if spilled < best_spilled {
            best_spilled = spilled;
            best_seed = seed;
        }
    }
    best_seed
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
