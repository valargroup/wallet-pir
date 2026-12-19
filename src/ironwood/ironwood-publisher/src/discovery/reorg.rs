//! Inclusive `h_common` truncate-and-replay reorganization rollback for [`DiscoveryPublisher`].

use ironwood_shared::FINALITY_DEPTH_BLOCKS;

use super::engine::DiscoveryPublisher;
use super::types::DiscoveryReorgOutcome;
use crate::error::DiscoveryError;

impl DiscoveryPublisher {
    /// Truncates discovery state back to `common_ancestor_height` inclusively.
    ///
    /// Atomically rolls back row-placed entries, lossless overflow entries, span
    /// bounds/sealed flags, and `running_hash`, refuses to mutate any `Final` span,
    /// and engages `catching_up` (`HTTP 503`) until replay catches back up.
    pub fn reorg_to(
        &mut self,
        common_ancestor_height: u32,
    ) -> Result<DiscoveryReorgOutcome, DiscoveryError> {
        let tip_height = self
            .last_height
            .ok_or(DiscoveryError::InvalidReorgAncestor {
                common_ancestor_height,
                tip_height: 0,
            })?;
        if common_ancestor_height > tip_height {
            return Err(DiscoveryError::InvalidReorgAncestor {
                common_ancestor_height,
                tip_height,
            });
        }
        let depth = tip_height - common_ancestor_height;
        if depth > FINALITY_DEPTH_BLOCKS {
            return Err(DiscoveryError::ReorgBeyondFinality {
                common_ancestor_height,
                tip_height,
                depth,
            });
        }
        let ancestor_slot =
            self.ring
                .get(common_ancestor_height)
                .ok_or(DiscoveryError::InvalidReorgAncestor {
                    common_ancestor_height,
                    tip_height,
                })?;
        if depth == 0 {
            return Ok(DiscoveryReorgOutcome {
                common_ancestor_height,
                truncated_blocks_count: 0,
                truncated_entries_count: 0,
                truncated_overflow_count: 0,
                is_catching_up: self.is_catching_up(),
            });
        }

        for height in (common_ancestor_height + 1)..=tip_height {
            if let Some(epoch_id) = self.ring.get(height).and_then(|s| s.epoch_id) {
                if self.epoch_state_at(epoch_id, tip_height)?.is_final() {
                    return Err(DiscoveryError::FinalEpochMutation { epoch_id });
                }
            }
        }

        self.ring
            .invalidate_above(common_ancestor_height, tip_height);

        let truncated_entries = self.total_entries_count() - ancestor_slot.total_entries_count;
        for _ in 0..truncated_entries {
            let indexed = self
                .entries
                .pop()
                .expect("entries length matches rollback delta");
            let span = &mut self.spans[indexed.epoch_id as usize];
            let row_usize = indexed.row_index as usize;
            span.row_counts[row_usize] = indexed.slot_index as u8;
            span.row_slots[row_usize][indexed.slot_index as usize] = 0;
            span.entries_count -= 1;
            span.dirty = true;
        }

        let truncated_overflow =
            self.overflow_entries.len() as u64 - ancestor_slot.total_overflow_count;
        for _ in 0..truncated_overflow {
            let popped = self
                .overflow_entries
                .pop()
                .expect("overflow_entries length matches rollback delta");
            let span = &mut self.spans[popped.epoch_id as usize];
            span.overflow_count -= 1;
            span.dirty = true;
        }

        let new_active_spans = ancestor_slot.epoch_id.map_or(0, |eid| (eid + 1) as usize);
        self.spans.truncate(new_active_spans);
        if let Some(anc_eid) = ancestor_slot.epoch_id {
            let span = &mut self.spans[anc_eid as usize];
            if span.end_height != common_ancestor_height
                || span.closed != ancestor_slot.epoch_closed_after_block
            {
                span.end_height = common_ancestor_height;
                span.closed = ancestor_slot.epoch_closed_after_block;
                span.dirty = true;
            }
        }

        self.running_hash = ancestor_slot.running_hash;
        self.total_overflow_count = ancestor_slot.total_overflow_count;
        self.last_height = Some(common_ancestor_height);
        self.last_block_hash = ancestor_slot.block_hash;
        self.catching_up = true;
        let target = self
            .catch_up_target_height
            .map_or(tip_height, |prev| prev.max(tip_height));
        self.catch_up_target_height = Some(target);

        tracing::warn!(
            tip_height,
            common_ancestor_height,
            truncated_blocks_count = depth,
            truncated_entries,
            truncated_overflow,
            "Discovery state rolled back for chain reorg; catch-up gate closed"
        );

        Ok(DiscoveryReorgOutcome {
            common_ancestor_height,
            truncated_blocks_count: depth,
            truncated_entries_count: truncated_entries,
            truncated_overflow_count: truncated_overflow,
            is_catching_up: self.is_catching_up(),
        })
    }
}
