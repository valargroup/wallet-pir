//! Canonical block ingestion and bounded replay transitions for [`RegistryPublisher`].

use ironwood_shared::{
    parse_registration_action, running_hash_update, EncapsulationKeyRef, KeyDigest,
    RegistrationActionOutcome, RegistrationMalformedReason, BLOCK_OPAQUE_BYTES_MAX,
    DATA_TABLE_ENTRIES_COUNT_MAX, OPAQUE_PAYLOAD_LEN, REPLAY_BLOCKS_PER_TICK_MAX,
    ZIP218_BLOCK_ACTIONS_MAX, ZIP218_BLOCK_OPAQUE_PAYLOAD_BYTES_MAX,
};

use super::engine::RegistryPublisher;
use super::finality_ring::BlockState;
use super::table_builder::validate_block_actions_bounds;
use super::types::{BlockAction, IngestBlockOutcome, ReplayBlock, ReplayTickOutcome, StoredEntry};
use crate::error::RegistryError;

impl RegistryPublisher {
    /// Ingests one canonical block under the 32 KiB per-block opaque byte bound.
    ///
    /// Enforces contiguous height progression, strict ascending `(tx_index, action_index)`
    /// order, and configured entry capacity before mutating state.
    pub fn ingest_block(
        &mut self,
        height: u32,
        block_hash: [u8; 32],
        actions: &[BlockAction<'_>],
    ) -> Result<IngestBlockOutcome, RegistryError> {
        self.ingest_bounded(height, block_hash, actions, BLOCK_OPAQUE_BYTES_MAX)
    }

    /// Ingests one canonical NU9 block enforcing ZIP 218 action limits (`<= 330`) and
    /// fixed `1,600`-byte opaque payload length.
    ///
    /// Malformed `ZKR1` actions are skipped per-entry and counted in metrics without
    /// aborting the block; duplicate digests are ignored so earliest canonical inclusion wins.
    pub fn ingest_nu9_block(
        &mut self,
        height: u32,
        block_hash: [u8; 32],
        actions: &[BlockAction<'_>],
    ) -> Result<IngestBlockOutcome, RegistryError> {
        if actions.len() > ZIP218_BLOCK_ACTIONS_MAX as usize {
            return Err(RegistryError::InvalidOpaquePayloadBounds {
                reason: "actions count exceeds ZIP 218 block limit",
            });
        }
        if actions
            .iter()
            .any(|a| a.opaque_bytes.len() != OPAQUE_PAYLOAD_LEN as usize)
        {
            return Err(RegistryError::InvalidOpaquePayloadBounds {
                reason: "opaque payload action length must equal 1600",
            });
        }
        self.ingest_bounded(
            height,
            block_hash,
            actions,
            ZIP218_BLOCK_OPAQUE_PAYLOAD_BYTES_MAX,
        )
    }

    /// Ingests a bounded batch of up to `REPLAY_BLOCKS_PER_TICK_MAX = 256` canonical blocks.
    ///
    /// Fails with [`RegistryError::ReplayTickLimitExceeded`] before mutating state if
    /// `blocks.len() > 256`.
    pub fn replay_blocks_tick(
        &mut self,
        blocks: &[ReplayBlock<'_>],
    ) -> Result<ReplayTickOutcome, RegistryError> {
        let requested = u32::try_from(blocks.len()).unwrap_or(u32::MAX);
        if requested > REPLAY_BLOCKS_PER_TICK_MAX {
            return Err(RegistryError::ReplayTickLimitExceeded {
                requested_blocks_count: requested,
                max_blocks_per_tick: REPLAY_BLOCKS_PER_TICK_MAX,
            });
        }
        let mut accepted_entries_count = 0u32;
        for block in blocks {
            let outcome = self.ingest_nu9_block(block.height, block.block_hash, block.actions)?;
            accepted_entries_count += outcome.accepted_entries_count;
        }
        Ok(ReplayTickOutcome {
            blocks_ingested_count: requested,
            accepted_entries_count,
            current_height: self.current_height,
            is_catching_up: self.is_catching_up(),
            publish_tick_ready: self.can_publish_tick(),
        })
    }

    fn ingest_bounded(
        &mut self,
        height: u32,
        block_hash: [u8; 32],
        actions: &[BlockAction<'_>],
        limit_bytes: u32,
    ) -> Result<IngestBlockOutcome, RegistryError> {
        self.validate_block_height(height)?;
        validate_block_actions_bounds(actions, limit_bytes)?;

        let mut accepted: Vec<(KeyDigest, EncapsulationKeyRef<'_>)> = Vec::new();
        let mut duplicate_count = 0u32;
        let mut malformed_length_count = 0u32;
        let mut malformed_padding_count = 0u32;
        let mut invalid_fips203_count = 0u32;
        let mut ignored_count = 0u32;

        if height < self.config.activation_height {
            ignored_count = actions.len() as u32;
        } else {
            for action in actions {
                match parse_registration_action(action.opaque_bytes) {
                    RegistrationActionOutcome::Ignored => ignored_count += 1,
                    RegistrationActionOutcome::Malformed(
                        RegistrationMalformedReason::InvalidLength { .. },
                    ) => malformed_length_count += 1,
                    RegistrationActionOutcome::Malformed(
                        RegistrationMalformedReason::NonZeroPadding,
                    ) => malformed_padding_count += 1,
                    RegistrationActionOutcome::Malformed(
                        RegistrationMalformedReason::InvalidMlKemModulus { .. },
                    ) => invalid_fips203_count += 1,
                    RegistrationActionOutcome::Valid(ek_ref) => {
                        let digest = ek_ref.digest(&self.config.genesis_hash);
                        if self.dedup.contains(&digest)
                            || accepted.iter().any(|(d, _)| *d == digest)
                        {
                            duplicate_count += 1;
                        } else {
                            accepted.push((digest, ek_ref));
                        }
                    }
                }
            }
        }

        let accepted_count = accepted.len() as u64;
        let new_total = self
            .total_entries_count()
            .checked_add(accepted_count)
            .ok_or(RegistryError::CapacityExceeded {
                required_entries_count: u64::MAX,
                capacity_entries_max: self.entries_capacity_max,
            })?;
        if new_total > self.entries_capacity_max {
            return Err(RegistryError::CapacityExceeded {
                required_entries_count: new_total,
                capacity_entries_max: self.entries_capacity_max,
            });
        }

        let base_rank = self.total_entries_count() as u32;
        for (offset, (digest, ek_ref)) in accepted.into_iter().enumerate() {
            let rank_index = base_rank + offset as u32;
            let table_index = rank_index / DATA_TABLE_ENTRIES_COUNT_MAX;
            let rank_in_table = rank_index % DATA_TABLE_ENTRIES_COUNT_MAX;

            if (table_index as usize) >= self.table_lifecycle.len() {
                self.table_lifecycle.resize(
                    table_index as usize + 1,
                    super::table_builder::TableLifecycle::default(),
                );
            }

            self.dedup.insert(digest, rank_index);
            self.entries.push(StoredEntry {
                digest,
                ek: ek_ref.to_owned_key(),
            });
            self.running_hash = running_hash_update(&self.running_hash, &digest);
            if rank_in_table + 1 == DATA_TABLE_ENTRIES_COUNT_MAX {
                self.table_lifecycle[table_index as usize].close_height = Some(height);
            }
        }

        self.finality_ring.record(BlockState {
            height,
            block_hash,
            total_entries_count: new_total,
            running_hash: self.running_hash,
        });
        self.current_height = Some(height);

        if let Some(target_height) = self.catch_up_target_height {
            if height >= target_height {
                self.catch_up_target_height = None;
                self.catching_up = false;
            }
        }

        self.metrics.blocks_ingested_count += 1;
        self.metrics.actions_ignored_count += u64::from(ignored_count);
        self.metrics.actions_malformed_length_count += u64::from(malformed_length_count);
        self.metrics.actions_malformed_padding_count += u64::from(malformed_padding_count);
        self.metrics.actions_invalid_fips203_count += u64::from(invalid_fips203_count);
        self.metrics.entries_duplicate_count += u64::from(duplicate_count);
        self.metrics.entries_accepted_count += accepted_count;

        Ok(IngestBlockOutcome {
            height,
            total_entries_count: new_total,
            accepted_entries_count: accepted_count as u32,
            duplicate_entries_count: duplicate_count,
            malformed_actions_count: malformed_length_count
                + malformed_padding_count
                + invalid_fips203_count,
            ignored_actions_count: ignored_count,
            running_hash: self.running_hash,
            publish_tick_ready: self.can_publish_tick(),
        })
    }

    fn validate_block_height(&self, height: u32) -> Result<(), RegistryError> {
        match self.current_height {
            None => {
                if height > self.config.activation_height {
                    return Err(RegistryError::FirstBlockAboveActivation {
                        activation_height: self.config.activation_height,
                        actual_height: height,
                    });
                }
                Ok(())
            }
            Some(prev_height) => {
                let expected_height =
                    prev_height
                        .checked_add(1)
                        .ok_or(RegistryError::NonContiguousBlockHeight {
                            expected_height: u32::MAX,
                            actual_height: height,
                        })?;
                if height != expected_height {
                    return Err(RegistryError::NonContiguousBlockHeight {
                        expected_height,
                        actual_height: height,
                    });
                }
                Ok(())
            }
        }
    }
}
