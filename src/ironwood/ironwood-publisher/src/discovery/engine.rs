//! Single-owner NU9 Payment Discovery PIR publisher engine (`/discovery/v1`,
//! `ironwood-discovery-pir/v2`): construction, read-only queries, catch-up gating, and
//! `4k8` bucket-row segment assembly.

use ironwood_shared::{DiscoveryEntry, DiscoveryEpochDescriptor, TableState};

use super::finality_ring::DiscoveryFinalityRing;
use super::span::{materialize_span_tables, SpanIndex};
use super::types::{discovery_running_hash_initial, BuiltDiscoverySpan, DiscoveryConfig};
use crate::error::DiscoveryError;

/// Single-owner NU9 Payment Discovery PIR publisher engine (`/discovery/v1`).
///
/// Ingests fixed `1,690 B` non-`"ZKR1"` NU9 Hinoki JoinSplit opaque payloads paired with global
/// `action_pos` and `148 B` compact output fields (`1,858 B` entries), partitions blocks into
/// adaptive count-or-day spans (sealing at `2,048` indexed actions OR `3,456` consecutive blocks),
/// builds deterministic `4k8` bucket-row segment tables,
/// supports inclusive `h_common` rollback across `1,000`-block reorgs without mutating
/// finalized spans, and enforces `catching_up` (`HTTP 503`) gating.
pub struct DiscoveryPublisher {
    pub(super) config: DiscoveryConfig,
    pub(super) entries: Vec<DiscoveryEntry>,
    pub(super) ring: DiscoveryFinalityRing,
    pub(super) spans: Vec<SpanIndex>,
    pub(super) last_height: Option<u32>,
    pub(super) last_block_hash: [u8; 32],
    pub(super) running_hash: [u8; 32],
    pub(super) malformed_actions_total: u64,
    pub(super) catching_up: bool,
    pub(super) catch_up_target_height: Option<u32>,
}

impl DiscoveryPublisher {
    /// Initializes a new [`DiscoveryPublisher`] after validating `config`.
    pub fn new(config: DiscoveryConfig) -> Result<Self, DiscoveryError> {
        config.validate()?;
        Ok(Self {
            config,
            entries: Vec::new(),
            ring: DiscoveryFinalityRing::new(),
            spans: Vec::new(),
            last_height: None,
            last_block_hash: [0u8; 32],
            running_hash: discovery_running_hash_initial(),
            malformed_actions_total: 0,
            catching_up: false,
            catch_up_target_height: None,
        })
    }

    /// Resets engine state back to pre-activation so a forked activation block can be replayed.
    pub fn reset_to_pre_activation(&mut self) {
        self.entries.clear();
        self.ring = DiscoveryFinalityRing::new();
        self.spans.clear();
        self.last_height = None;
        self.last_block_hash = [0u8; 32];
        self.running_hash = discovery_running_hash_initial();
        self.catching_up = true;
        self.catch_up_target_height = None;
    }

    /// Returns the immutable startup configuration.
    #[inline]
    pub fn config(&self) -> DiscoveryConfig {
        self.config
    }

    /// Returns the height of the latest ingested canonical block, if any.
    #[inline]
    pub fn last_height(&self) -> Option<u32> {
        self.last_height
    }

    /// Returns the protocol-order 32-byte block hash of the latest ingested block.
    #[inline]
    pub fn last_block_hash(&self) -> [u8; 32] {
        self.last_block_hash
    }

    /// Returns the recorded block hash at `height` if retained in the 1,001-slot finality ring.
    pub fn block_hash_at(&self, height: u32) -> Option<[u8; 32]> {
        self.ring.get(height).map(|slot| slot.block_hash)
    }

    /// Returns the cumulative number of indexed discovery entries across all active spans.
    #[inline]
    pub fn total_entries_count(&self) -> u64 {
        self.entries.len() as u64
    }

    /// Returns the cumulative count of malformed (zero-tag) discovery actions skipped.
    #[inline]
    pub fn malformed_actions_total(&self) -> u64 {
        self.malformed_actions_total
    }

    /// Returns the current sequential SHA-256 Payment Discovery `running_hash`.
    #[inline]
    pub fn running_hash(&self) -> [u8; 32] {
        self.running_hash
    }

    /// Returns the number of active adaptive spans (`0..active_epochs_count()`).
    #[inline]
    pub fn active_epochs_count(&self) -> u32 {
        self.spans.len() as u32
    }

    /// Returns `true` while cold startup or reorg catch-up is active (`HTTP 503`).
    #[inline]
    pub fn is_catching_up(&self) -> bool {
        self.catching_up
            || self
                .catch_up_target_height
                .is_some_and(|target| self.last_height.is_none_or(|h| h < target))
    }

    /// Returns the active catch-up target anchor height, if catching up.
    #[inline]
    pub fn catch_up_target_height(&self) -> Option<u32> {
        self.catch_up_target_height
    }

    /// Sets the catch-up target anchor height to the live canonical target (allowing
    /// recovery to a shorter canonical fork without latching to a stale higher pre-reorg height).
    pub fn begin_catch_up(&mut self, target_anchor_height: u32) {
        if self.last_height.is_some_and(|h| h >= target_anchor_height) {
            self.catch_up_target_height = None;
            self.catching_up = false;
        } else {
            self.catch_up_target_height = Some(target_anchor_height);
            self.catching_up = true;
        }
    }

    /// Clears the catch-up gate if no unmet `catch_up_target_height` remains.
    pub fn finish_catch_up(&mut self) {
        if self
            .catch_up_target_height
            .is_none_or(|target| self.last_height.is_some_and(|h| h >= target))
        {
            self.catch_up_target_height = None;
            self.catching_up = false;
        }
    }

    /// Returns `true` if `epoch_id`'s bucket-row segment tables changed since last published.
    pub fn is_epoch_dirty(&self, epoch_id: u32) -> Result<bool, DiscoveryError> {
        let span = self
            .spans
            .get(epoch_id as usize)
            .ok_or(DiscoveryError::EpochNotFound { epoch_id })?;
        Ok(span.dirty)
    }

    /// Marks `epoch_id` clean after its segment table artifacts have been published.
    pub fn mark_epoch_clean(&mut self, epoch_id: u32) -> Result<(), DiscoveryError> {
        let span = self
            .spans
            .get_mut(epoch_id as usize)
            .ok_or(DiscoveryError::EpochNotFound { epoch_id })?;
        span.dirty = false;
        Ok(())
    }

    /// Returns the total entry count stored in active span `epoch_id`.
    pub fn epoch_entries_count(&self, epoch_id: u32) -> Result<u32, DiscoveryError> {
        let span = self
            .spans
            .get(epoch_id as usize)
            .ok_or(DiscoveryError::EpochNotFound { epoch_id })?;
        Ok(span.entries_count)
    }

    /// Returns `(start_height, end_height, is_sealed)` for active span `epoch_id`.
    pub fn epoch_bounds(&self, epoch_id: u32) -> Result<(u32, u32, bool), DiscoveryError> {
        let span = self
            .spans
            .get(epoch_id as usize)
            .ok_or(DiscoveryError::EpochNotFound { epoch_id })?;
        Ok((span.start_height, span.end_height, span.closed))
    }

    /// Derives the lifecycle [`TableState`] (`Open`, `Closed`, or `Final`) of `epoch_id`
    /// evaluated at `anchor_height`.
    pub fn epoch_state_at(
        &self,
        epoch_id: u32,
        anchor_height: u32,
    ) -> Result<TableState, DiscoveryError> {
        let span = self
            .spans
            .get(epoch_id as usize)
            .ok_or(DiscoveryError::EpochNotFound { epoch_id })?;
        Ok(DiscoveryEpochDescriptor::checked_span_state(
            span.start_height,
            span.end_height,
            span.entries_count,
            anchor_height,
        )?)
    }

    /// Finds the active span ID covering block `height`, if ingested at or after activation.
    pub fn epoch_for_height(&self, height: u32) -> Option<u32> {
        if self.spans.is_empty() || height < self.config.activation_height {
            return None;
        }
        let idx = self.spans.partition_point(|sp| sp.end_height < height);
        let sp = self.spans.get(idx)?;
        if height < sp.start_height || height > sp.end_height {
            return None;
        }
        Some(idx as u32)
    }

    /// Builds `epoch_id`'s deterministic `4k8` bucket-row segment tables.
    pub fn build_span_tables(&self, epoch_id: u32) -> Result<BuiltDiscoverySpan, DiscoveryError> {
        let anchor_height = self.last_height.ok_or(DiscoveryError::ServiceUnavailable)?;
        let span = self
            .spans
            .get(epoch_id as usize)
            .ok_or(DiscoveryError::EpochNotFound { epoch_id })?;
        materialize_span_tables(
            &self.config.genesis_hash,
            epoch_id,
            span,
            &self.entries,
            anchor_height,
        )
    }
}
