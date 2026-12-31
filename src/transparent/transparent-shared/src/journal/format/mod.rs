//! Journal v5 packed-segment binary format and domain types.
//!
//! Each block in a v5 journal is stored as one self-contained, Castagnoli
//! CRC32C-checked frame inside a fixed-range packed segment file. Two modes
//! share the same envelope:
//!
//! - [`JournalMode::EventsOnly`]: stores raw typed `(LookupKey, TransparentEvent)`
//!   records for History-only deployments insulated from display codec limits.
//! - [`JournalMode::FullDetails`]: stores authoritative [`IndexedDisplayRecord`]
//!   entries carrying mandatory `tx_index: u16` and extensible TLV fields; events
//!   are derived deterministically via [`implied_events`], making display/event
//!   contradictions and missing transaction indices unrepresentable.

mod crc32c;
mod derive;
mod frame;
mod segment_footer;
mod types;

pub use crc32c::crc32c;
pub use derive::{implied_events, synthetic_events, IndexedEvents};
pub use frame::{
    decode_block_display_records, decode_block_events, decode_block_frame,
    decode_block_transaction_by_index, encode_block_frame, encode_block_frame_with_counts,
    verify_block_frame_identity, EncodedBlockFrame, FrameIdentity,
};
pub use segment_footer::{
    decode_segment_footer, decode_segment_footer_parts, encode_segment_footer,
    encode_segment_footer_with_hasher, hash_segment_index_entries, lookup_hash_in_footer,
    verify_segment_footer, FOOTER_HEADER_BYTES, HASH_ENTRY_BYTES,
};
pub use types::{
    BlockFrame, BlockIndexEntry, BlockPayload, CheckpointRecord, IndexedDisplayRecord, JournalMode,
    RecordExtension, RecordExtensions, SegmentFooter, SegmentHashEntry, BLOCK_INDEX_ENTRY_BYTES,
    CHECKPOINT_RECORD_BYTES, DEFAULT_SEGMENT_BLOCKS, EXTENSION_CRITICAL_BIT, FRAME_MAGIC,
    FRAME_VERSION, MAX_BLOCK_FRAME_BYTES, SEGMENT_FOOTER_MAGIC, SEGMENT_FOOTER_TRAILER_BYTES,
    V5_STORE_VERSION,
};
