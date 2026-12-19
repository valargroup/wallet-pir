//! Canonical block ingestion, adaptive count-or-day span sealing, and
//! deterministic 7-slot row / overflow insertion for [`DiscoveryPublisher`].

use ironwood_shared::{
    discovery_row_index, is_discovery_span_sealed, parse_discovery_action, DiscoveryActionOutcome,
    DiscoveryEntry, DISCOVERY_ROW_ENTRIES_COUNT_MAX,
};

use super::engine::DiscoveryPublisher;
use super::finality_ring::DiscoveryBlockState;
use super::span::{validate_discovery_block_actions, IndexedEntry, IndexedOverflow, SpanIndex};
use super::types::{discovery_running_hash_update, DiscoveryIngestOutcome};
use crate::error::DiscoveryError;
use crate::registry::BlockAction;

impl DiscoveryPublisher {
    /// Ingests one canonical block's non-coinbase Ironwood actions, indexing prefix-free
    /// `1,120 B` discovery payloads into the active adaptive count-or-day span.
    ///
    /// Pre-checks height contiguity, canonical `(tx_index, action_index)` order, and
    /// epoch/entry capacity atomically before mutating state. All-zero payloads are counted
    /// as malformed and skipped without aborting the block.
    pub fn ingest_block(
        &mut self,
        height: u32,
        block_hash: [u8; 32],
        actions: &[BlockAction<'_>],
    ) -> Result<DiscoveryIngestOutcome, DiscoveryError> {
        self.validate_next_height(height)?;
        validate_discovery_block_actions(height, actions)?;

        let span_target = self.target_span_for_block(height);
        let mut accepted_entries_count = 0u32;
        let mut overflow_entries_count = 0u32;
        let mut malformed_actions_count = 0u32;
        let mut epoch_closed_after_block = false;

        if let Some((epoch_id, opens_new_span)) = span_target {
            if epoch_id >= self.config.epochs_capacity_max {
                return Err(DiscoveryError::EpochCapacityExceeded {
                    epoch_id,
                    epochs_capacity_max: self.config.epochs_capacity_max,
                });
            }

            let planned = self.count_planned_insertions(height, epoch_id, opens_new_span, actions);
            let projected_total = self.total_entries_count().saturating_add(planned);
            if projected_total > self.config.entries_capacity_max {
                return Err(DiscoveryError::EntryCapacityExceeded {
                    entries_count: projected_total,
                    entries_capacity_max: self.config.entries_capacity_max,
                });
            }

            if opens_new_span {
                self.spans.push(SpanIndex::new(height));
            } else {
                self.spans[epoch_id as usize].end_height = height;
            }

            for action in actions {
                match parse_discovery_action(action.opaque_bytes) {
                    DiscoveryActionOutcome::Ignored => {}
                    DiscoveryActionOutcome::Valid(payload) => {
                        let entry = payload.to_entry(height, action.tx_index, action.action_index);
                        if entry.is_all_zero() {
                            malformed_actions_count += 1;
                            self.malformed_actions_total += 1;
                            continue;
                        }
                        if self.insert_entry(epoch_id, entry)? {
                            accepted_entries_count += 1;
                        } else {
                            overflow_entries_count += 1;
                        }
                    }
                }
            }

            let span = &mut self.spans[epoch_id as usize];
            let total_indexed = span.entries_count.saturating_add(span.overflow_count);
            let sealed =
                is_discovery_span_sealed(span.start_height, span.end_height, total_indexed)?;
            span.closed = sealed;
            epoch_closed_after_block = sealed;
        }

        self.ring.record(DiscoveryBlockState {
            occupied: true,
            height,
            block_hash,
            epoch_id: span_target.map(|(eid, _)| eid),
            epoch_closed_after_block,
            total_entries_count: self.total_entries_count(),
            total_overflow_count: self.total_overflow_count,
            running_hash: self.running_hash,
        });
        self.last_height = Some(height);
        self.last_block_hash = block_hash;

        if let Some(target) = self.catch_up_target_height {
            if height >= target {
                self.catch_up_target_height = None;
                self.catching_up = false;
            }
        }

        Ok(DiscoveryIngestOutcome {
            height,
            epoch_id: span_target.map(|(eid, _)| eid),
            accepted_entries_count,
            overflow_entries_count,
            malformed_actions_count,
            total_entries_count: self.total_entries_count(),
            span_sealed_on_block: epoch_closed_after_block,
        })
    }

    fn validate_next_height(&self, height: u32) -> Result<(), DiscoveryError> {
        if let Some(prev_height) = self.last_height {
            let expected_height =
                prev_height
                    .checked_add(1)
                    .ok_or(DiscoveryError::NonContiguousHeight {
                        expected_height: u32::MAX,
                        actual_height: height,
                    })?;
            if height != expected_height {
                return Err(DiscoveryError::NonContiguousHeight {
                    expected_height,
                    actual_height: height,
                });
            }
        }
        Ok(())
    }

    fn target_span_for_block(&self, height: u32) -> Option<(u32, bool)> {
        if height < self.config.activation_height {
            return None;
        }
        if self.spans.is_empty() {
            return Some((0, true));
        }
        let last_id = (self.spans.len() - 1) as u32;
        if self.spans[last_id as usize].closed {
            Some((last_id + 1, true))
        } else {
            Some((last_id, false))
        }
    }

    fn count_planned_insertions(
        &self,
        height: u32,
        epoch_id: u32,
        opens_new_span: bool,
        actions: &[BlockAction<'_>],
    ) -> u32 {
        let mut row_deltas: Vec<(u32, u8)> = Vec::new();
        let mut planned = 0u32;

        for action in actions {
            let DiscoveryActionOutcome::Valid(payload) =
                parse_discovery_action(action.opaque_bytes)
            else {
                continue;
            };
            let entry = payload.to_entry(height, action.tx_index, action.action_index);
            if entry.is_all_zero() {
                continue;
            }
            let row = discovery_row_index(&self.config.genesis_hash, epoch_id, entry.tag);
            let base = if opens_new_span {
                0u32
            } else {
                u32::from(self.spans[epoch_id as usize].row_counts[row as usize])
            };
            if let Some((_, delta)) = row_deltas.iter_mut().find(|(r, _)| *r == row) {
                if base + u32::from(*delta) < DISCOVERY_ROW_ENTRIES_COUNT_MAX {
                    *delta += 1;
                    planned += 1;
                }
            } else if base < DISCOVERY_ROW_ENTRIES_COUNT_MAX {
                row_deltas.push((row, 1));
                planned += 1;
            }
        }
        planned
    }

    fn insert_entry(
        &mut self,
        epoch_id: u32,
        entry: DiscoveryEntry,
    ) -> Result<bool, DiscoveryError> {
        let row_index = discovery_row_index(&self.config.genesis_hash, epoch_id, entry.tag);
        let row_count = u32::from(self.spans[epoch_id as usize].row_counts[row_index as usize]);

        if row_count == DISCOVERY_ROW_ENTRIES_COUNT_MAX {
            self.running_hash = discovery_running_hash_update(&self.running_hash, &entry);
            self.overflow_entries
                .push(IndexedOverflow { entry, epoch_id });
            let span = &mut self.spans[epoch_id as usize];
            span.overflow_count = span.overflow_count.saturating_add(1);
            span.dirty = true;
            self.total_overflow_count = self.total_overflow_count.saturating_add(1);
            return Ok(false);
        }

        let current_len = self.total_entries_count();
        if current_len >= self.config.entries_capacity_max {
            return Err(DiscoveryError::EntryCapacityExceeded {
                entries_count: current_len,
                entries_capacity_max: self.config.entries_capacity_max,
            });
        }

        self.running_hash = discovery_running_hash_update(&self.running_hash, &entry);
        self.entries.push(IndexedEntry {
            entry,
            epoch_id,
            row_index,
            slot_index: row_count,
        });
        let span = &mut self.spans[epoch_id as usize];
        span.row_slots[row_index as usize][row_count as usize] = current_len;
        span.row_counts[row_index as usize] = (row_count + 1) as u8;
        span.entries_count += 1;
        span.dirty = true;
        Ok(true)
    }
}
