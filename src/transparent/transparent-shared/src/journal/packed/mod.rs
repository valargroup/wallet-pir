//! Packed range-segment Transparent journal store (format version 5).
//!
//! # Storage layout
//!
//! - `meta.json`: pinned chain identity (`version: 5`, `genesis_hash`,
//!   `start_height`, `mode`, `segment_blocks`).
//! - `blocks.idx`: dense 56-byte entries indexed by `height - start_height`.
//! - `segments/seg-NNNNNN.bin`: fixed-range packed block-frame files
//!   (`segment_blocks` contiguous heights per segment). Completed segments below
//!   the open tail carry an immutable trailing
//!   [`SegmentFooter`](crate::journal::format::SegmentFooter) with a sorted
//!   `(block_hash, height)` lookup table and a `BLAKE3` segment digest.
//! - `checkpoint.bin`: atomic 32-byte committed frontier
//!   `(blocks_len, tail_segment_id, tail_segment_len, generation)`.
//! - `writer.lock`: exclusive advisory lock held only by an active writer.
//!
//! Readers never write into the journal directory (`O_RDONLY` only) and follow
//! live writers lock-free via `checkpoint.bin` generations.

mod index;
mod metadata;
mod segment;
mod store;

#[cfg(test)]
mod tests;

pub use metadata::JournalMeta;
pub use store::{PackedJournalSnapshot, PackedJournalStore, SealedSegmentReport};
