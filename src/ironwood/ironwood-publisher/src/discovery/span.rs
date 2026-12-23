//! Adaptive count-or-day discovery span tracking and `4k8` bucket-row
//! segment materialization.

use ironwood_shared::{
    build_discovery_scope_tables, DiscoveryEntry, DiscoveryEpochDescriptor, OPAQUE_PAYLOAD_LEN,
    ZIP218_BLOCK_ACTIONS_MAX,
};

use super::types::{BuiltDiscoverySpan, DiscoveryBlockAction};
use crate::error::DiscoveryError;

/// Per-span metadata slicing into the flat canonical `entries` vector.
#[derive(Clone, Copy, Eq, PartialEq, Debug)]
pub(super) struct SpanIndex {
    pub(super) start_height: u32,
    pub(super) end_height: u32,
    pub(super) closed: bool,
    pub(super) entries_start: usize,
    pub(super) entries_count: u32,
    pub(super) dirty: bool,
}

impl SpanIndex {
    pub(super) fn new(start_height: u32, entries_start: usize) -> Self {
        Self {
            start_height,
            end_height: start_height,
            closed: false,
            entries_start,
            entries_count: 0,
            dirty: true,
        }
    }
}

/// Validates ZIP 218 block action count, strict ascending `(tx_index, action_index)` order,
/// and fixed `1,600`-byte opaque payload length bounds.
pub(super) fn validate_discovery_block_actions(
    height: u32,
    actions: &[DiscoveryBlockAction<'_>],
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
        if action.opaque_bytes.len() != OPAQUE_PAYLOAD_LEN as usize {
            return Err(DiscoveryError::InvalidOpaquePayloadBounds {
                height,
                reason: "opaque payload action length must equal OPAQUE_PAYLOAD_LEN (1,600 B)",
            });
        }
    }
    Ok(())
}

/// Materializes `span` into deterministic `4k8` bucket-row segment tables.
pub(super) fn materialize_span_tables(
    genesis_hash: &[u8; 32],
    epoch_id: u32,
    span: &SpanIndex,
    entries: &[DiscoveryEntry],
    anchor_height: u32,
) -> Result<BuiltDiscoverySpan, DiscoveryError> {
    let end = span.entries_start + span.entries_count as usize;
    let slice = &entries[span.entries_start..end];
    let built = build_discovery_scope_tables(genesis_hash, epoch_id, slice)?;
    let state = DiscoveryEpochDescriptor::checked_span_state(
        span.start_height,
        span.end_height,
        span.entries_count,
        anchor_height,
    )?;

    Ok(BuiltDiscoverySpan {
        epoch_id,
        start_height: span.start_height,
        end_height: span.end_height,
        entries_count: span.entries_count,
        pir_entries_count: built.pir_entries_count,
        spill_entries_count: built.spill_entries.len() as u32,
        spill_bytes: built.spill_bytes,
        spill_sha256: built.spill_sha256,
        state,
        n_buckets: built.n_buckets,
        scope_seed: built.scope_seed,
        segments: built.segments,
    })
}
