//! Dense `blocks.idx` reading and extent validation.

use crate::journal::events::EventStoreError;
use crate::journal::format::{
    BlockIndexEntry, CheckpointRecord, JournalMode, BLOCK_INDEX_ENTRY_BYTES, MAX_BLOCK_FRAME_BYTES,
};
use std::fs::File;
use std::ops::Range;
use std::os::unix::fs::FileExt;

pub(super) fn read_index_entries(
    file: &File,
    range: Range<usize>,
) -> Result<Vec<BlockIndexEntry>, EventStoreError> {
    if range.is_empty() {
        return Ok(Vec::new());
    }
    let mut raw = vec![0u8; range.len() * BLOCK_INDEX_ENTRY_BYTES];
    file.read_exact_at(&mut raw, (range.start * BLOCK_INDEX_ENTRY_BYTES) as u64)?;
    raw.chunks_exact(BLOCK_INDEX_ENTRY_BYTES)
        .map(BlockIndexEntry::decode)
        .collect()
}

/// Validates that `entries` starting at ordinal `first_ordinal` obey monotonic
/// segment assignment and contiguous frame offsets matching `checkpoint`.
pub(super) fn validate_index_tail(
    previous: Option<BlockIndexEntry>,
    first_ordinal: usize,
    tail: &[BlockIndexEntry],
    segment_blocks: u64,
    mode: JournalMode,
    checkpoint: CheckpointRecord,
) -> Result<(), EventStoreError> {
    let mut prev = previous;
    for (offset, &entry) in tail.iter().enumerate() {
        let ordinal = (first_ordinal + offset) as u64;
        let expected_segment = u32::try_from(ordinal / segment_blocks)
            .map_err(|_| EventStoreError::Invariant("segment id overflow in blocks.idx".into()))?;
        if entry.segment_id != expected_segment {
            return Err(EventStoreError::Invariant(format!(
                "blocks.idx ordinal {ordinal} points to segment {}, expected {expected_segment}",
                entry.segment_id
            )));
        }
        if mode == JournalMode::EventsOnly && entry.record_count != 0 {
            return Err(EventStoreError::Invariant(format!(
                "blocks.idx ordinal {ordinal} has nonzero record_count {} in EventsOnly mode",
                entry.record_count
            )));
        }
        if entry.frame_len == 0 || entry.frame_len as usize > MAX_BLOCK_FRAME_BYTES {
            return Err(EventStoreError::Invariant(
                "invalid block frame length in blocks.idx".into(),
            ));
        }
        let expected_offset = match prev {
            Some(last) if last.segment_id == entry.segment_id => last
                .frame_offset
                .checked_add(u64::from(last.frame_len))
                .ok_or_else(|| EventStoreError::Invariant("segment offset overflow".into()))?,
            _ => 0,
        };
        if entry.frame_offset != expected_offset {
            return Err(EventStoreError::Invariant(format!(
                "non-contiguous frame offset at ordinal {ordinal}: got {}, expected {expected_offset}",
                entry.frame_offset
            )));
        }
        prev = Some(entry);
    }

    match prev {
        None => {
            if checkpoint.tail_segment_id != 0 || checkpoint.tail_segment_len != 0 {
                return Err(EventStoreError::Invariant(
                    "empty blocks.idx disagrees with non-zero tail checkpoint".into(),
                ));
            }
        }
        Some(last) => {
            let last_end = last
                .frame_offset
                .checked_add(u64::from(last.frame_len))
                .ok_or_else(|| EventStoreError::Invariant("tail segment length overflow".into()))?;
            if last.segment_id != checkpoint.tail_segment_id
                || last_end != checkpoint.tail_segment_len
            {
                return Err(EventStoreError::Invariant(
                    "blocks.idx terminal extent disagrees with checkpoint".into(),
                ));
            }
        }
    }
    Ok(())
}
