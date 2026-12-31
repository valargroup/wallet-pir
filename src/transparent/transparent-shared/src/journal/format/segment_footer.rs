//! Sealed segment footer encoding, verification, and binary-search hash lookup.
//!
//! When a packed segment reaches its block capacity and seals immutably, the
//! writer appends a footer containing:
//!
//! ```text
//! [segment_id: u32]
//! [first_height: u64]
//! [last_height: u64]
//! [index_blake3: 32B]   // BLAKE3 over this segment's contiguous slice of blocks.idx entries
//! [entry_count: u32]
//! [sorted_hashes: entry_count * (block_hash[32] || height u64)]
//! [footer_body_len: u32]
//! [blake3_digest: 32B]  // BLAKE3 over (all segment frame bytes || footer_body || footer_body_len)
//! [magic: 8B "TPJ5SEGF"]
//! ```

use super::types::{
    BlockIndexEntry, SegmentFooter, SegmentHashEntry, SEGMENT_FOOTER_MAGIC,
    SEGMENT_FOOTER_TRAILER_BYTES,
};
use crate::journal::events::EventStoreError;
use zakura_pir_protocol::transparent::filter::BlockHash;

pub const FOOTER_HEADER_BYTES: usize = 4 + 8 + 8 + 32 + 4;
pub const HASH_ENTRY_BYTES: usize = 32 + 8;

/// Computes the canonical `BLAKE3` digest over a segment's contiguous slice of
/// `blocks.idx` entries so sealed-segment verification covers `frame_offset`,
/// `frame_len`, `event_count`, and `record_count` without decoding every frame.
pub fn hash_segment_index_entries(entries: &[BlockIndexEntry]) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new();
    for entry in entries {
        hasher.update(&entry.encode());
    }
    hasher.finalize().into()
}

fn malformed(reason: &str) -> EventStoreError {
    EventStoreError::Invariant(format!("invalid v5 segment footer: {reason}"))
}

/// Encodes a sealed segment footer using a pre-fed `BLAKE3` hasher over all
/// preceding segment frame bytes (allowing streaming I/O without loading an
/// entire segment into memory).
pub fn encode_segment_footer_with_hasher(
    segment_id: u32,
    first_height: u64,
    last_height: u64,
    index_blake3: [u8; 32],
    mut hashes: Vec<SegmentHashEntry>,
    mut frame_hasher: blake3::Hasher,
) -> Result<(Vec<u8>, [u8; 32]), EventStoreError> {
    let expected_count = last_height
        .checked_sub(first_height)
        .and_then(|span| span.checked_add(1))
        .ok_or_else(|| malformed("invalid segment height range"))?;
    if hashes.len() as u64 != expected_count {
        return Err(malformed("segment hash count disagrees with height range"));
    }
    let expected_usize = usize::try_from(expected_count)
        .map_err(|_| malformed("segment height span exceeds addressable range"))?;
    let mut seen_heights = vec![false; expected_usize];
    for entry in &hashes {
        if entry.height < first_height || entry.height > last_height {
            return Err(malformed("segment hash height outside declared range"));
        }
        let slot = (entry.height - first_height) as usize;
        if seen_heights[slot] {
            return Err(malformed("duplicate height inside sealed segment"));
        }
        seen_heights[slot] = true;
    }

    hashes.sort();
    for pair in hashes.windows(2) {
        if pair[0].block_hash == pair[1].block_hash {
            return Err(malformed("duplicate block hash inside sealed segment"));
        }
    }

    let body_capacity = hashes
        .len()
        .checked_mul(HASH_ENTRY_BYTES)
        .and_then(|n| FOOTER_HEADER_BYTES.checked_add(n))
        .ok_or_else(|| malformed("segment footer body length overflow"))?;
    let mut body = Vec::with_capacity(body_capacity);
    body.extend_from_slice(&segment_id.to_le_bytes());
    body.extend_from_slice(&first_height.to_le_bytes());
    body.extend_from_slice(&last_height.to_le_bytes());
    body.extend_from_slice(&index_blake3);
    body.extend_from_slice(&(hashes.len() as u32).to_le_bytes());
    for entry in &hashes {
        body.extend_from_slice(&entry.block_hash);
        body.extend_from_slice(&entry.height.to_le_bytes());
    }

    let body_len =
        u32::try_from(body.len()).map_err(|_| malformed("segment footer body length overflow"))?;
    frame_hasher.update(&body);
    frame_hasher.update(&body_len.to_le_bytes());
    let digest: [u8; 32] = frame_hasher.finalize().into();

    let mut footer = Vec::with_capacity(body.len() + SEGMENT_FOOTER_TRAILER_BYTES);
    footer.extend_from_slice(&body);
    footer.extend_from_slice(&body_len.to_le_bytes());
    footer.extend_from_slice(&digest);
    footer.extend_from_slice(&SEGMENT_FOOTER_MAGIC);
    Ok((footer, digest))
}

/// Encodes a sealed segment footer and computes its `BLAKE3` digest over
/// `segment_frames_bytes` followed by the footer body and its length.
pub fn encode_segment_footer(
    segment_id: u32,
    first_height: u64,
    last_height: u64,
    index_blake3: [u8; 32],
    hashes: Vec<SegmentHashEntry>,
    segment_frames_bytes: &[u8],
) -> Result<(Vec<u8>, [u8; 32]), EventStoreError> {
    let mut hasher = blake3::Hasher::new();
    hasher.update(segment_frames_bytes);
    encode_segment_footer_with_hasher(
        segment_id,
        first_height,
        last_height,
        index_blake3,
        hashes,
        hasher,
    )
}

/// Decodes and validates a segment footer from its separated `body` and 44-byte
/// `trailer`, enforcing checked arithmetic, strict hash ordering, and bijective
/// height coverage across `first_height..=last_height`.
pub fn decode_segment_footer_parts(
    body: &[u8],
    trailer: &[u8; SEGMENT_FOOTER_TRAILER_BYTES],
) -> Result<SegmentFooter, EventStoreError> {
    if trailer[36..44] != SEGMENT_FOOTER_MAGIC {
        return Err(malformed("missing segment footer magic"));
    }
    let body_len = u32::from_le_bytes(trailer[0..4].try_into().expect("4 bytes")) as usize;
    let blake3_digest: [u8; 32] = trailer[4..36].try_into().expect("32 bytes");
    if body.len() != body_len || body.len() < FOOTER_HEADER_BYTES {
        return Err(malformed("footer body truncated or length mismatch"));
    }

    let segment_id = u32::from_le_bytes(body[0..4].try_into().expect("4 bytes"));
    let first_height = u64::from_le_bytes(body[4..12].try_into().expect("8 bytes"));
    let last_height = u64::from_le_bytes(body[12..20].try_into().expect("8 bytes"));
    let index_blake3: [u8; 32] = body[20..52].try_into().expect("32 bytes");
    let count = u32::from_le_bytes(body[52..56].try_into().expect("4 bytes")) as usize;
    let expected_body_len = count
        .checked_mul(HASH_ENTRY_BYTES)
        .and_then(|n| FOOTER_HEADER_BYTES.checked_add(n))
        .ok_or_else(|| malformed("footer entry count overflow"))?;
    if body.len() != expected_body_len {
        return Err(malformed("footer entry count disagrees with body length"));
    }
    let expected_span = last_height
        .checked_sub(first_height)
        .and_then(|span| span.checked_add(1))
        .ok_or_else(|| malformed("invalid height span in footer"))?;
    if count as u64 != expected_span {
        return Err(malformed("footer count disagrees with height span"));
    }

    let mut hashes = Vec::with_capacity(count);
    let mut seen_heights = vec![false; count];
    let mut prev: Option<[u8; 32]> = None;
    for chunk in body[FOOTER_HEADER_BYTES..].chunks_exact(HASH_ENTRY_BYTES) {
        let block_hash: [u8; 32] = chunk[0..32].try_into().expect("32 bytes");
        let height = u64::from_le_bytes(chunk[32..40].try_into().expect("8 bytes"));
        if let Some(last) = prev {
            if block_hash <= last {
                return Err(malformed("segment footer hashes are not strictly sorted"));
            }
        }
        if height < first_height || height > last_height {
            return Err(malformed("footer entry height outside segment range"));
        }
        let slot = (height - first_height) as usize;
        if seen_heights[slot] {
            return Err(malformed("duplicate height in segment footer"));
        }
        seen_heights[slot] = true;
        prev = Some(block_hash);
        hashes.push(SegmentHashEntry { block_hash, height });
    }

    Ok(SegmentFooter {
        segment_id,
        first_height,
        last_height,
        index_blake3,
        hashes,
        blake3_digest,
    })
}

/// Decodes a sealed segment footer from the trailing bytes of a segment slice
/// without re-hashing the frame data.
pub fn decode_segment_footer(
    segment_bytes: &[u8],
) -> Result<(SegmentFooter, usize), EventStoreError> {
    if segment_bytes.len() < SEGMENT_FOOTER_TRAILER_BYTES + FOOTER_HEADER_BYTES {
        return Err(malformed("segment too short for footer"));
    }
    let trailer_start = segment_bytes.len() - SEGMENT_FOOTER_TRAILER_BYTES;
    let trailer: &[u8; SEGMENT_FOOTER_TRAILER_BYTES] =
        segment_bytes[trailer_start..].try_into().expect("44 bytes");
    let body_len = u32::from_le_bytes(trailer[0..4].try_into().expect("4 bytes")) as usize;
    let body_start = trailer_start
        .checked_sub(body_len)
        .ok_or_else(|| malformed("footer length exceeds segment size"))?;
    let footer = decode_segment_footer_parts(&segment_bytes[body_start..trailer_start], trailer)?;
    Ok((footer, body_start))
}

/// Verifies a full sealed segment slice's `BLAKE3` digest and returns its footer.
pub fn verify_segment_footer(segment_bytes: &[u8]) -> Result<SegmentFooter, EventStoreError> {
    let (footer, _) = decode_segment_footer(segment_bytes)?;
    let digest_end = segment_bytes.len() - 40; // covers frames || body || body_len
    let computed: [u8; 32] = blake3::hash(&segment_bytes[..digest_end]).into();
    if computed != footer.blake3_digest {
        return Err(malformed("segment BLAKE3 digest mismatch"));
    }
    Ok(footer)
}

/// Binary-searches a decoded segment footer for `block_hash`, returning its height.
pub fn lookup_hash_in_footer(footer: &SegmentFooter, block_hash: BlockHash) -> Option<u64> {
    let target = block_hash.internal_bytes();
    footer
        .hashes
        .binary_search_by(|entry| entry.block_hash.cmp(target))
        .ok()
        .map(|idx| footer.hashes[idx].height)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sealed_segment_footer_verifies_and_supports_binary_hash_lookup() {
        let frames = b"synthetic-segment-frame-bytes";
        let entries = vec![
            SegmentHashEntry {
                block_hash: [0x20; 32],
                height: 100,
            },
            SegmentHashEntry {
                block_hash: [0x10; 32],
                height: 101,
            },
            SegmentHashEntry {
                block_hash: [0x30; 32],
                height: 102,
            },
        ];
        let index_blake3 = [0xab; 32];
        let (footer_bytes, digest) =
            encode_segment_footer(0, 100, 102, index_blake3, entries, frames).unwrap();
        let mut full_segment = frames.to_vec();
        full_segment.extend_from_slice(&footer_bytes);

        let verified = verify_segment_footer(&full_segment).unwrap();
        assert_eq!(verified.blake3_digest, digest);
        assert_eq!(verified.index_blake3, index_blake3);
        assert_eq!(
            lookup_hash_in_footer(&verified, BlockHash::from_internal_bytes([0x10; 32])),
            Some(101)
        );
        assert_eq!(
            lookup_hash_in_footer(&verified, BlockHash::from_internal_bytes([0xff; 32])),
            None
        );

        // Tampering with frame bytes fails BLAKE3 verification.
        full_segment[0] ^= 0x01;
        assert!(verify_segment_footer(&full_segment).is_err());
    }

    #[test]
    fn rejects_duplicate_heights_in_segment_footer() {
        let frames = b"frames";
        let dup_entries = vec![
            SegmentHashEntry {
                block_hash: [0x10; 32],
                height: 100,
            },
            SegmentHashEntry {
                block_hash: [0x20; 32],
                height: 100,
            },
        ];
        assert!(encode_segment_footer(0, 100, 101, [0x11; 32], dup_entries, frames).is_err());

        // Also verify decode rejects a manually constructed footer with duplicate heights.
        let mut body = Vec::new();
        body.extend_from_slice(&0u32.to_le_bytes());
        body.extend_from_slice(&100u64.to_le_bytes());
        body.extend_from_slice(&101u64.to_le_bytes());
        body.extend_from_slice(&[0x11; 32]);
        body.extend_from_slice(&2u32.to_le_bytes());
        body.extend_from_slice(&[0x10; 32]);
        body.extend_from_slice(&100u64.to_le_bytes());
        body.extend_from_slice(&[0x20; 32]);
        body.extend_from_slice(&100u64.to_le_bytes());
        let body_len = body.len() as u32;
        let mut trailer = [0u8; SEGMENT_FOOTER_TRAILER_BYTES];
        trailer[0..4].copy_from_slice(&body_len.to_le_bytes());
        trailer[36..44].copy_from_slice(&SEGMENT_FOOTER_MAGIC);
        assert!(decode_segment_footer_parts(&body, &trailer).is_err());
    }
}
