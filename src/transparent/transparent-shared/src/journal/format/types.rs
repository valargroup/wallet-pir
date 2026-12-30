//! Core domain types and fixed-width index/checkpoint encodings for journal v5.

use super::crc32c::crc32c;
use crate::journal::events::EventStoreError;
use serde::{Deserialize, Serialize};
use zakura_pir_protocol::transparent::events::TransparentEvent;
use zakura_pir_protocol::transparent::filter::{BlockHash, LookupKey};
use zakura_pir_protocol::transparent::shard::txid_v2x::TransparentDisplayRecordV2x;

/// Format version stored in `meta.json` for packed range segments.
pub const V5_STORE_VERSION: u16 = 5;

/// Default number of contiguous blocks packed into one immutable segment file.
pub const DEFAULT_SEGMENT_BLOCKS: u64 = 4_096;

/// Magic bytes starting every block frame inside a segment file.
pub const FRAME_MAGIC: [u8; 4] = *b"TPJ5";

/// Current block-frame envelope version.
pub const FRAME_VERSION: u16 = 1;

/// Magic bytes closing every sealed segment footer trailer.
pub const SEGMENT_FOOTER_MAGIC: [u8; 8] = *b"TPJ5SEGF";

/// Fixed size of a `blocks.idx` record:
/// `block_hash[32] | segment_id u32 | frame_offset u64 | frame_len u32 | event_count u32 | record_count u32`.
pub const BLOCK_INDEX_ENTRY_BYTES: usize = 56;

/// Fixed size of `checkpoint.bin`:
/// `blocks_len u64 | tail_segment_id u32 | crc32c u32 | tail_segment_len u64 | generation u64`.
pub const CHECKPOINT_RECORD_BYTES: usize = 32;

/// Domain prefix hashed into `checkpoint.bin`'s CRC-32C so an all-zero
/// 32-byte file never decodes as a valid empty checkpoint.
const CHECKPOINT_CRC_DOMAIN: &[u8; 8] = b"TPJ5CP01";

/// Fixed trailing footer descriptor at the end of a sealed segment:
/// `footer_len u32 | blake3_digest[32] | magic[8]`.
pub const SEGMENT_FOOTER_TRAILER_BYTES: usize = 44;

/// Maximum encoded bytes permitted for a single block frame (256 MiB).
pub const MAX_BLOCK_FRAME_BYTES: usize = 256 << 20;

/// High bit of a TLV extension tag: when set, a reader that does not recognize
/// the tag MUST refuse the record rather than silently ignoring it.
pub const EXTENSION_CRITICAL_BIT: u16 = 0x8000;

/// Storage mode pinned in `meta.json` at journal creation.
///
/// The mode never changes over a journal's lifetime: `EventsOnly` keeps History
/// ingestion isolated from display codec bounds, while `FullDetails` stores
/// authoritative indexed display records as the single source of truth.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum JournalMode {
    EventsOnly,
    FullDetails,
}

impl JournalMode {
    pub(super) fn to_wire(self) -> u8 {
        match self {
            Self::EventsOnly => 1,
            Self::FullDetails => 2,
        }
    }

    pub(super) fn from_wire(raw: u8) -> Result<Self, EventStoreError> {
        match raw {
            1 => Ok(Self::EventsOnly),
            2 => Ok(Self::FullDetails),
            other => Err(EventStoreError::Invariant(format!(
                "unknown v5 journal mode tag {other}"
            ))),
        }
    }
}

/// One typed length-prefixed extension attached to a block or transaction record.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RecordExtension {
    pub tag: u16,
    pub value: Vec<u8>,
}

impl RecordExtension {
    pub fn is_critical(&self) -> bool {
        (self.tag & EXTENSION_CRITICAL_BIT) != 0
    }
}

/// Ordered list of optional TLV extensions attached to a transaction record.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RecordExtensions {
    entries: Vec<RecordExtension>,
}

impl RecordExtensions {
    pub fn empty() -> Self {
        Self {
            entries: Vec::new(),
        }
    }

    pub fn from_entries(entries: Vec<RecordExtension>) -> Result<Self, EventStoreError> {
        if entries.len() > usize::from(u16::MAX) {
            return Err(EventStoreError::Invariant(
                "too many TLV record extensions".into(),
            ));
        }
        Ok(Self { entries })
    }

    pub fn entries(&self) -> &[RecordExtension] {
        &self.entries
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
}

/// One transparent transaction's authoritative display source record together
/// with its canonical block ordinal (`tx_index`) and extensible TLV fields.
///
/// Making `tx_index` mandatory at construction structurally eliminates the
/// missing-position gap that forced v4's `display-index/` sidecar directory.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IndexedDisplayRecord {
    pub tx_index: u16,
    pub record: TransparentDisplayRecordV2x,
    pub extensions: RecordExtensions,
}

impl IndexedDisplayRecord {
    /// Construct and validate an indexed display record before persistence.
    pub fn new(
        tx_index: u16,
        record: TransparentDisplayRecordV2x,
        extensions: RecordExtensions,
    ) -> Result<Self, EventStoreError> {
        record
            .display_record()
            .map_err(|error| EventStoreError::Invariant(error.to_string()))?;
        Ok(Self {
            tx_index,
            record,
            extensions,
        })
    }

    /// Construct an indexed display record with no TLV extensions.
    pub fn plain(
        tx_index: u16,
        record: TransparentDisplayRecordV2x,
    ) -> Result<Self, EventStoreError> {
        Self::new(tx_index, record, RecordExtensions::empty())
    }
}

/// Authoritative per-block payload stored inside a v5 block frame.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BlockPayload {
    EventsOnly(Vec<(LookupKey, TransparentEvent)>),
    FullDetails(Vec<IndexedDisplayRecord>),
}

impl BlockPayload {
    pub fn mode(&self) -> JournalMode {
        match self {
            Self::EventsOnly(_) => JournalMode::EventsOnly,
            Self::FullDetails(_) => JournalMode::FullDetails,
        }
    }
}

/// Complete decoded v5 block frame.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BlockFrame {
    pub height: u64,
    pub block_hash: BlockHash,
    pub payload: BlockPayload,
    pub block_extensions: RecordExtensions,
}

/// Dense 56-byte index record in `blocks.idx` locating one height's block frame.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BlockIndexEntry {
    pub block_hash: BlockHash,
    pub segment_id: u32,
    pub frame_offset: u64,
    pub frame_len: u32,
    pub event_count: u32,
    pub record_count: u32,
}

impl BlockIndexEntry {
    pub fn encode(&self) -> [u8; BLOCK_INDEX_ENTRY_BYTES] {
        let mut out = [0u8; BLOCK_INDEX_ENTRY_BYTES];
        out[0..32].copy_from_slice(self.block_hash.internal_bytes());
        out[32..36].copy_from_slice(&self.segment_id.to_le_bytes());
        out[36..44].copy_from_slice(&self.frame_offset.to_le_bytes());
        out[44..48].copy_from_slice(&self.frame_len.to_le_bytes());
        out[48..52].copy_from_slice(&self.event_count.to_le_bytes());
        out[52..56].copy_from_slice(&self.record_count.to_le_bytes());
        out
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, EventStoreError> {
        if bytes.len() != BLOCK_INDEX_ENTRY_BYTES {
            return Err(EventStoreError::Invariant(
                "block index entry is not 56 bytes".into(),
            ));
        }
        Ok(Self {
            block_hash: BlockHash::from_internal_bytes(bytes[0..32].try_into().expect("32 bytes")),
            segment_id: u32::from_le_bytes(bytes[32..36].try_into().expect("4 bytes")),
            frame_offset: u64::from_le_bytes(bytes[36..44].try_into().expect("8 bytes")),
            frame_len: u32::from_le_bytes(bytes[44..48].try_into().expect("4 bytes")),
            event_count: u32::from_le_bytes(bytes[48..52].try_into().expect("4 bytes")),
            record_count: u32::from_le_bytes(bytes[52..56].try_into().expect("4 bytes")),
        })
    }
}

/// Atomic 32-byte committed frontier stored in `checkpoint.bin`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CheckpointRecord {
    pub blocks_len: u64,
    pub tail_segment_id: u32,
    pub tail_segment_len: u64,
    pub generation: u64,
}

impl CheckpointRecord {
    fn compute_crc(head: &[u8], tail: &[u8]) -> u32 {
        let mut buf = [0u8; 8 + 12 + 16];
        buf[0..8].copy_from_slice(CHECKPOINT_CRC_DOMAIN);
        buf[8..20].copy_from_slice(head);
        buf[20..36].copy_from_slice(tail);
        crc32c(&buf)
    }

    pub fn encode(&self) -> [u8; CHECKPOINT_RECORD_BYTES] {
        let mut out = [0u8; CHECKPOINT_RECORD_BYTES];
        out[0..8].copy_from_slice(&self.blocks_len.to_le_bytes());
        out[8..12].copy_from_slice(&self.tail_segment_id.to_le_bytes());
        out[16..24].copy_from_slice(&self.tail_segment_len.to_le_bytes());
        out[24..32].copy_from_slice(&self.generation.to_le_bytes());
        let crc = Self::compute_crc(&out[0..12], &out[16..32]);
        out[12..16].copy_from_slice(&crc.to_le_bytes());
        out
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, EventStoreError> {
        if bytes.len() != CHECKPOINT_RECORD_BYTES {
            return Err(EventStoreError::Invariant(
                "v5 checkpoint is not 32 bytes".into(),
            ));
        }
        let stored_crc = u32::from_le_bytes(bytes[12..16].try_into().expect("4 bytes"));
        let expected_crc = Self::compute_crc(&bytes[0..12], &bytes[16..32]);
        if stored_crc != expected_crc {
            return Err(EventStoreError::Invariant(
                "v5 checkpoint CRC32C mismatch".into(),
            ));
        }
        Ok(Self {
            blocks_len: u64::from_le_bytes(bytes[0..8].try_into().expect("8 bytes")),
            tail_segment_id: u32::from_le_bytes(bytes[8..12].try_into().expect("4 bytes")),
            tail_segment_len: u64::from_le_bytes(bytes[16..24].try_into().expect("8 bytes")),
            generation: u64::from_le_bytes(bytes[24..32].try_into().expect("8 bytes")),
        })
    }
}

/// One sorted `(block_hash, height)` entry in a sealed segment's footer.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct SegmentHashEntry {
    pub block_hash: [u8; 32],
    pub height: u64,
}

/// Metadata footer appended once when a packed segment seals immutably.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SegmentFooter {
    pub segment_id: u32,
    pub first_height: u64,
    pub last_height: u64,
    /// `BLAKE3` digest over the segment's contiguous slice of `blocks.idx` entries.
    pub index_blake3: [u8; 32],
    pub hashes: Vec<SegmentHashEntry>,
    pub blake3_digest: [u8; 32],
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn checkpoint_roundtrip_and_rejects_all_zero_and_bit_flips() {
        let empty = CheckpointRecord::default();
        let encoded_empty = empty.encode();
        assert_ne!(
            &encoded_empty[12..16],
            &[0u8; 4],
            "empty checkpoint CRC must be nonzero"
        );
        assert_eq!(CheckpointRecord::decode(&encoded_empty).unwrap(), empty);

        // An all-zero 32-byte checkpoint.bin must fail CRC verification rather than
        // decoding as an empty journal.
        let zeroed = [0u8; CHECKPOINT_RECORD_BYTES];
        let err = CheckpointRecord::decode(&zeroed).expect_err("all-zero checkpoint must fail");
        assert!(err.to_string().contains("CRC32C mismatch"));

        let populated = CheckpointRecord {
            blocks_len: 56 * 1024,
            tail_segment_id: 7,
            tail_segment_len: 123_456,
            generation: 99,
        };
        let encoded = populated.encode();
        assert_eq!(CheckpointRecord::decode(&encoded).unwrap(), populated);

        for byte_idx in 0..CHECKPOINT_RECORD_BYTES {
            let mut damaged = encoded;
            damaged[byte_idx] ^= 0x01;
            assert!(
                CheckpointRecord::decode(&damaged).is_err(),
                "bit flip at byte {byte_idx} must fail checkpoint CRC"
            );
        }
    }
}
