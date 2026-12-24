//! Canonical block ingestion and adaptive count-or-day span sealing for [`DiscoveryPublisher`].

use ironwood_shared::{
    is_discovery_span_sealed, parse_discovery_action, DiscoveryActionOutcome,
    DiscoveryCompactContext,
};

use super::engine::DiscoveryPublisher;
use super::finality_ring::DiscoveryBlockState;
use super::span::{validate_discovery_block_actions, SpanIndex};
use super::types::{discovery_running_hash_update, DiscoveryBlockAction, DiscoveryIngestOutcome};
use crate::error::DiscoveryError;

impl DiscoveryPublisher {
    /// Ingests one canonical block's non-coinbase Ironwood actions, indexing
    /// `1,600 B` non-`"ZKR1"` discovery payloads together with `action_pos` and `148 B` compact fields.
    pub fn ingest_block(
        &mut self,
        height: u32,
        block_hash: [u8; 32],
        actions: &[DiscoveryBlockAction<'_>],
    ) -> Result<DiscoveryIngestOutcome, DiscoveryError> {
        self.validate_next_height(height)?;
        validate_discovery_block_actions(height, actions)?;

        let span_target = self.target_span_for_block(height);
        let mut accepted_entries_count = 0u32;
        let mut malformed_actions_count = 0u32;
        let mut epoch_closed_after_block = false;

        if let Some((epoch_id, opens_new_span)) = span_target {
            if let Some(max_epochs) = self.config.epochs_capacity_max {
                if epoch_id >= max_epochs {
                    return Err(DiscoveryError::EpochCapacityExceeded {
                        epoch_id,
                        epochs_capacity_max: max_epochs,
                    });
                }
            }

            let planned = actions
                .iter()
                .filter(|action| match parse_discovery_action(action.opaque_bytes) {
                    DiscoveryActionOutcome::Valid(payload) => !payload.tag().is_zero(),
                    DiscoveryActionOutcome::Ignored => false,
                })
                .count() as u64;
            let projected_total = self.total_entries_count().saturating_add(planned);
            if let Some(max_entries) = self.config.entries_capacity_max {
                if projected_total > max_entries {
                    return Err(DiscoveryError::EntryCapacityExceeded {
                        entries_count: projected_total,
                        entries_capacity_max: max_entries,
                    });
                }
            }

            if opens_new_span {
                self.spans.push(SpanIndex::new(height, self.entries.len()));
            } else {
                self.spans[epoch_id as usize].end_height = height;
            }

            for action in actions {
                match parse_discovery_action(action.opaque_bytes) {
                    DiscoveryActionOutcome::Ignored => {}
                    DiscoveryActionOutcome::Valid(payload) => {
                        let compact = DiscoveryCompactContext {
                            action_pos: action.action_pos,
                            nullifier: action.nullifier,
                            cmx: action.cmx,
                            ephemeral_key: action.ephemeral_key,
                            enc_ciphertext_prefix: action.enc_ciphertext_prefix,
                        };
                        let entry =
                            payload.to_entry(height, action.tx_index, action.action_index, compact);
                        if !entry.is_valid_non_empty() {
                            malformed_actions_count += 1;
                            self.malformed_actions_total += 1;
                            continue;
                        }
                        self.running_hash =
                            discovery_running_hash_update(&self.running_hash, &entry);
                        self.entries.push(entry);
                        let span = &mut self.spans[epoch_id as usize];
                        span.entries_count = span.entries_count.saturating_add(1);
                        span.dirty = true;
                        accepted_entries_count += 1;
                    }
                }
            }

            let span = &mut self.spans[epoch_id as usize];
            let sealed =
                is_discovery_span_sealed(span.start_height, span.end_height, span.entries_count)?;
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
}
