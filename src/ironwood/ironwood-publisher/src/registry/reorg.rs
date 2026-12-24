//! Inclusive `h_common` truncate-and-replay reorganization rollback for [`RegistryPublisher`].

use ironwood_shared::FINALITY_DEPTH_BLOCKS;

use super::engine::RegistryPublisher;
use super::table_builder::table_entries_count_for_total;
use super::types::ReorgOutcome;
use crate::error::RegistryError;

impl RegistryPublisher {
    /// Truncates canonical state back to `common_ancestor_height` inclusively.
    ///
    /// Restores `(total_entries_count, running_hash)`, evicts truncated digests from
    /// the deduplication index, invalidates ring slots `> common_ancestor_height`,
    /// resets unfinalized table `close_height`s, refuses to mutate any `Final` table,
    /// and engages catch-up mode until replacement blocks reach the previous tip height.
    pub fn reorg_to(&mut self, common_ancestor_height: u32) -> Result<ReorgOutcome, RegistryError> {
        let previous_height = self.current_height.ok_or(RegistryError::NoBlocksIngested)?;
        if common_ancestor_height > previous_height {
            return Err(RegistryError::CommonAncestorAboveTip {
                common_ancestor_height,
                current_height: previous_height,
            });
        }
        let reorg_depth_blocks = previous_height - common_ancestor_height;
        if reorg_depth_blocks > FINALITY_DEPTH_BLOCKS {
            return Err(RegistryError::ReorgExceedsFinalityDepth {
                reorg_depth_blocks,
                finality_depth_blocks: FINALITY_DEPTH_BLOCKS,
            });
        }
        self.verify_reorg_preserves_final_tables(common_ancestor_height)?;

        let ancestor_state = self.finality_ring.get(common_ancestor_height).ok_or(
            RegistryError::CommonAncestorNotInRing {
                common_ancestor_height,
            },
        )?;

        let old_count = self.total_entries_count();
        let target_count = ancestor_state.total_entries_count;
        for rank_index in (target_count..old_count).rev() {
            let digest = self.entries[rank_index as usize].digest;
            self.dedup.remove(&digest);
        }
        self.entries.truncate(target_count as usize);
        self.running_hash = ancestor_state.running_hash;
        self.finality_ring
            .invalidate_above(common_ancestor_height, previous_height);
        self.current_height = Some(common_ancestor_height);
        self.reset_tables_after_reorg(common_ancestor_height, target_count);

        let evicted_entries_count = (old_count - target_count) as u32;
        if common_ancestor_height < previous_height {
            self.metrics.reorgs_count += 1;
            self.metrics.entries_evicted_by_reorg_count += u64::from(evicted_entries_count);
            // Clear stale target so shorter canonical forks never deadlock catch-up (PIR-M3).
            self.catch_up_target_height = None;
            self.catching_up = true;
            tracing::warn!(
                previous_height,
                common_ancestor_height,
                reorg_depth_blocks,
                evicted_entries_count,
                "PKI registry rolled back for chain reorg; catch-up gate closed"
            );
        }

        Ok(ReorgOutcome {
            previous_height,
            common_ancestor_height,
            reorg_depth_blocks,
            evicted_entries_count,
            total_entries_count: target_count,
            running_hash: self.running_hash,
            is_catching_up: self.is_catching_up(),
        })
    }

    fn verify_reorg_preserves_final_tables(
        &self,
        common_ancestor_height: u32,
    ) -> Result<(), RegistryError> {
        for (idx, lifecycle) in self.table_lifecycle.iter().enumerate() {
            if lifecycle.finalized_rows_sha256.is_some() {
                if let Some(close_height) = lifecycle.close_height {
                    if common_ancestor_height < close_height {
                        return Err(RegistryError::ReorgViolatesFinality {
                            common_ancestor_height,
                            finalized_table_index: idx as u32,
                            close_height,
                        });
                    }
                }
            }
        }
        Ok(())
    }

    fn reset_tables_after_reorg(&mut self, common_ancestor_height: u32, target_count: u64) {
        let len = self.table_lifecycle.len();
        let prev_published_counts: Vec<u32> = (0..len)
            .map(|ti| {
                self.publications
                    .active()
                    .and_then(|snap| snap.table(ti as u32))
                    .map_or(0, |meta| meta.entries_count)
            })
            .collect();

        for (table_index, lifecycle) in self.table_lifecycle.iter_mut().enumerate() {
            let new_entries = table_entries_count_for_total(target_count, table_index as u32);
            if let Some(close_height) = lifecycle.close_height {
                if close_height > common_ancestor_height {
                    lifecycle.close_height = None;
                }
            }
            if new_entries < prev_published_counts[table_index] {
                lifecycle.invalidated_by_reorg = true;
            }
        }
    }
}
