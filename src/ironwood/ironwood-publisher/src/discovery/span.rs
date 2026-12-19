//! Adaptive count-or-day discovery span bucket indexing, block validation,
//! 32 MiB table materialization, and lossless overflow encoding.

use ironwood_shared::{
    encode_discovery_overflow, encode_discovery_row, sha256_bytes,
    verify_discovery_table_zero_padding, DiscoveryEntry, DiscoveryEpochDescriptor,
    DISCOVERY_ROW_ENTRIES_COUNT_MAX, MAX_OPAQUE_PAYLOAD_LEN, ROW_BYTES, TABLE_BYTES,
    TABLE_ROWS_COUNT, ZIP218_BLOCK_ACTIONS_MAX,
};

use super::types::BuiltDiscoverySpan;
use crate::error::DiscoveryError;
use crate::registry::BlockAction;

/// Indexed row-placed discovery entry paired with its exact table coordinates.
#[derive(Clone, Eq, PartialEq, Debug)]
pub(super) struct IndexedEntry {
    pub(super) entry: DiscoveryEntry,
    pub(super) epoch_id: u32,
    pub(super) row_index: u32,
    pub(super) slot_index: u32,
}

/// Lossless overflow entry retained outside the 7-slot PIR row for `epoch_id`.
#[derive(Clone, Eq, PartialEq, Debug)]
pub(super) struct IndexedOverflow {
    pub(super) entry: DiscoveryEntry,
    pub(super) epoch_id: u32,
}

/// Per-span bucket index (`4,096` rows × `7` entry slots) and adaptive sealing metadata.
pub(super) struct SpanIndex {
    pub(super) start_height: u32,
    pub(super) end_height: u32,
    pub(super) closed: bool,
    pub(super) entries_count: u32,
    pub(super) overflow_count: u32,
    pub(super) dirty: bool,
    pub(super) row_counts: Box<[u8; TABLE_ROWS_COUNT as usize]>,
    pub(super) row_slots:
        Box<[[u32; DISCOVERY_ROW_ENTRIES_COUNT_MAX as usize]; TABLE_ROWS_COUNT as usize]>,
}

impl SpanIndex {
    pub(super) fn new(start_height: u32) -> Self {
        let row_counts: Box<[u8; TABLE_ROWS_COUNT as usize]> = vec![0u8; TABLE_ROWS_COUNT as usize]
            .into_boxed_slice()
            .try_into()
            .expect("row_counts length equals TABLE_ROWS_COUNT");
        let row_slots: Box<
            [[u32; DISCOVERY_ROW_ENTRIES_COUNT_MAX as usize]; TABLE_ROWS_COUNT as usize],
        > = vec![[0u32; DISCOVERY_ROW_ENTRIES_COUNT_MAX as usize]; TABLE_ROWS_COUNT as usize]
            .into_boxed_slice()
            .try_into()
            .expect("row_slots length equals TABLE_ROWS_COUNT");
        Self {
            start_height,
            end_height: start_height,
            closed: false,
            entries_count: 0,
            overflow_count: 0,
            dirty: true,
            row_counts,
            row_slots,
        }
    }
}

/// Validates ZIP 218 block action count, strict ascending `(tx_index, action_index)` order,
/// and per-entry `1..=2,048` opaque payload length bounds.
pub(super) fn validate_discovery_block_actions(
    height: u32,
    actions: &[BlockAction<'_>],
) -> Result<(), DiscoveryError> {
    if actions.len() > ZIP218_BLOCK_ACTIONS_MAX as usize {
        return Err(DiscoveryError::InvalidOpaquePayloadBounds {
            height,
            reason: "actions count exceeds ZIP 218 block limit",
        });
    }
    let mut prev: Option<(u32, u32)> = None;
    for action in actions {
        let coord = (action.tx_index, action.action_index);
        if let Some(prev_coord) = prev {
            if coord <= prev_coord {
                return Err(DiscoveryError::NonCanonicalActionOrder { height });
            }
        }
        prev = Some(coord);
        if !(1..=MAX_OPAQUE_PAYLOAD_LEN as usize).contains(&action.opaque_bytes.len()) {
            return Err(DiscoveryError::InvalidOpaquePayloadBounds {
                height,
                reason: "opaque payload action length outside 1..=2048",
            });
        }
    }
    Ok(())
}

/// Materializes `span` into a canonical 32 MiB (`TABLE_BYTES`) raw Discovery PIR table buffer,
/// verifying strict `0x00` padding across all `4,096` rows and computing `rows_sha256`.
pub(super) fn materialize_span_table(
    epoch_id: u32,
    span: &SpanIndex,
    entries: &[IndexedEntry],
    anchor_height: u32,
    table_out: &mut [u8],
) -> Result<BuiltDiscoverySpan, DiscoveryError> {
    if table_out.len() != TABLE_BYTES as usize {
        return Err(DiscoveryError::InvalidTableBufferLength {
            expected_bytes: TABLE_BYTES,
            actual_bytes: table_out.len(),
        });
    }

    table_out.fill(0u8);
    let row_len = ROW_BYTES as usize;
    let mut row_entries = Vec::with_capacity(DISCOVERY_ROW_ENTRIES_COUNT_MAX as usize);

    for row_index in 0..TABLE_ROWS_COUNT {
        let count = usize::from(span.row_counts[row_index as usize]);
        if count == 0 {
            continue;
        }
        row_entries.clear();
        for slot in 0..count {
            let entry_idx = span.row_slots[row_index as usize][slot] as usize;
            row_entries.push(entries[entry_idx].entry.clone());
        }
        let start = (row_index as usize) * row_len;
        let row_slice: &mut [u8; ROW_BYTES as usize] = (&mut table_out[start..start + row_len])
            .try_into()
            .expect("row slice equals ROW_BYTES");
        encode_discovery_row(row_slice, &row_entries)?;
    }

    verify_discovery_table_zero_padding(table_out, &span.row_counts)?;
    let rows_sha256 = sha256_bytes(table_out);
    let state = DiscoveryEpochDescriptor::checked_span_state(
        span.start_height,
        span.end_height,
        span.entries_count,
        span.overflow_count,
        anchor_height,
    )?;

    Ok(BuiltDiscoverySpan {
        epoch_id,
        start_height: span.start_height,
        end_height: span.end_height,
        entries_count: span.entries_count,
        overflow_count: span.overflow_count,
        state,
        rows_sha256,
        row_counts: span.row_counts.clone(),
    })
}

/// Encodes `epoch_id`'s lossless public overflow entries in canonical chain order and
/// returns `(overflow_bytes, overflow_sha256)`.
pub(super) fn encode_span_overflow(
    epoch_id: u32,
    overflow_count: u32,
    overflow_entries: &[IndexedOverflow],
) -> Result<(Vec<u8>, [u8; 32]), DiscoveryError> {
    if overflow_count == 0 {
        return Ok((Vec::new(), sha256_bytes(&[])));
    }
    let span_overflow: Vec<DiscoveryEntry> = overflow_entries
        .iter()
        .filter(|item| item.epoch_id == epoch_id)
        .map(|item| item.entry.clone())
        .collect();
    let encoded = encode_discovery_overflow(&span_overflow)?;
    let digest = sha256_bytes(&encoded);
    Ok((encoded, digest))
}
