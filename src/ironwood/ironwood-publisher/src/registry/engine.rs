//! Single-owner deterministic PKI Registry publisher engine (`/registry/v1`):
//! construction, read-only queries, catch-up gating, and 4-block tick publication.

use std::sync::Arc;

use ironwood_shared::{
    is_publish_tick, running_hash_initial, KeyDigest, TableState, DATA_TABLE_ENTRIES_COUNT_MAX,
};

use super::dedup::KeyDedupIndex;
use super::finality_ring::{BlockState, FinalityRing};
use super::table_builder::{
    build_registry_table_buffer, table_entries_count_for_total, RetainedRegistryRing,
    TableLifecycle,
};
use super::types::{
    PublishedRegistrySnapshot, PublishedTableMeta, RegistryConfig, RegistryMetrics, StoredEntry,
};
use crate::error::RegistryError;

/// Single-owner deterministic PKI Registry publisher engine (`/registry/v1`).
///
/// Ingests canonical chain-ordered `ZKR1` registration actions, enforces global
/// earliest-occurrence deduplication, maintains the sequential `running_hash`,
/// supports inclusive `h_common` rollback across `1,000`-block reorgs without
/// mutating finalized tables, enforces `catching_up` (`HTTP 503`) gating during
/// cold replay and reorgs, and emits 32 MiB dense `DataEntry` table snapshots
/// unconditionally at every 4-block publication tick.
pub struct RegistryPublisher {
    pub(super) config: RegistryConfig,
    pub(super) entries_capacity_max: u64,
    pub(super) entries: Vec<StoredEntry>,
    pub(super) dedup: KeyDedupIndex,
    pub(super) finality_ring: FinalityRing,
    pub(super) table_lifecycle: Vec<TableLifecycle>,
    pub(super) publications: RetainedRegistryRing,
    pub(super) running_hash: [u8; 32],
    pub(super) current_height: Option<u32>,
    pub(super) catching_up: bool,
    pub(super) catch_up_target_height: Option<u32>,
    pub(super) metrics: RegistryMetrics,
}

impl RegistryPublisher {
    /// Initializes a new [`RegistryPublisher`] after validating `config`.
    ///
    /// Fails with [`RegistryError::InvalidConfig`] if network or capacity bounds are invalid.
    pub fn new(config: RegistryConfig) -> Result<Self, RegistryError> {
        let entries_capacity_max = config.validate()?;
        let dedup = KeyDedupIndex::new(config.dedup_seed);

        Ok(Self {
            config,
            entries_capacity_max,
            entries: Vec::new(),
            dedup,
            finality_ring: FinalityRing::new(),
            table_lifecycle: Vec::new(),
            publications: RetainedRegistryRing::new(),
            running_hash: running_hash_initial(),
            current_height: None,
            catching_up: false,
            catch_up_target_height: None,
            metrics: RegistryMetrics::default(),
        })
    }

    /// Resets engine state back to pre-activation so a forked activation block can be replayed.
    pub fn reset_to_pre_activation(&mut self) {
        self.entries.clear();
        self.dedup = KeyDedupIndex::new(self.config.dedup_seed);
        self.finality_ring = FinalityRing::new();
        self.table_lifecycle.clear();
        self.publications = RetainedRegistryRing::new();
        self.running_hash = running_hash_initial();
        self.current_height = None;
        self.catching_up = true;
        self.catch_up_target_height = None;
    }

    /// Returns the immutable startup configuration.
    #[inline]
    pub fn config(&self) -> &RegistryConfig {
        &self.config
    }

    /// Returns monotonic operational counters accumulated since startup.
    #[inline]
    pub fn metrics(&self) -> &RegistryMetrics {
        &self.metrics
    }

    /// Returns the latest ingested canonical block height, if any block has been ingested.
    #[inline]
    pub fn current_height(&self) -> Option<u32> {
        self.current_height
    }

    /// Returns the protocol-order 32-byte block hash of [`Self::current_height`], if any.
    #[inline]
    pub fn current_block_hash(&self) -> Option<[u8; 32]> {
        let height = self.current_height?;
        self.finality_ring.get(height).map(|s| s.block_hash)
    }

    /// Returns the number of unique canonical keys currently registered.
    #[inline]
    pub fn total_entries_count(&self) -> u64 {
        self.entries.len() as u64
    }

    /// Returns the configured maximum number of unique registered entries.
    #[inline]
    pub fn entries_capacity_max(&self) -> u64 {
        self.entries_capacity_max
    }

    /// Returns the sequential SHA-256 `running_hash` over `entries[0..total_entries_count)`.
    #[inline]
    pub fn running_hash(&self) -> [u8; 32] {
        self.running_hash
    }

    /// Returns `true` while cold startup or reorg catch-up is in progress
    /// (query servers MUST return `HTTP 503` while catching up).
    #[inline]
    pub fn is_catching_up(&self) -> bool {
        self.catching_up
            || self
                .catch_up_target_height
                .is_some_and(|target| self.current_height.is_none_or(|height| height < target))
    }

    /// Returns the active catch-up target anchor height, if catching up.
    #[inline]
    pub fn catch_up_target_height(&self) -> Option<u32> {
        self.catch_up_target_height
    }

    /// Sets the catch-up target anchor height to the current canonical target (allowing
    /// recovery to a shorter canonical fork without latching to a stale higher pre-reorg height).
    pub fn begin_catch_up(&mut self, target_anchor_height: u32) {
        if self
            .current_height
            .is_some_and(|height| height >= target_anchor_height)
        {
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
            .is_none_or(|target| self.current_height.is_some_and(|h| h >= target))
        {
            self.catch_up_target_height = None;
            self.catching_up = false;
        }
    }

    /// Returns `true` iff [`Self::publish_tick`] can immediately emit a snapshot at
    /// [`Self::current_height`] (not catching up and aligned to the 4-block tick cadence).
    #[inline]
    pub fn can_publish_tick(&self) -> bool {
        if self.is_catching_up() {
            return false;
        }
        self.current_height
            .is_some_and(|h| is_publish_tick(h, self.config.activation_height))
    }

    /// Returns the stored canonical `(KeyDigest, EncapsulationKey)` at `rank_index`, if occupied.
    pub fn entry(&self, rank_index: u32) -> Option<&StoredEntry> {
        self.entries.get(rank_index as usize)
    }

    /// Looks up the canonical `rank_index` of `digest`, if currently registered.
    #[inline]
    pub fn lookup_rank(&self, digest: &KeyDigest) -> Option<u32> {
        self.dedup.lookup_rank(digest)
    }

    /// Returns `true` iff `digest` is currently registered in canonical state.
    #[inline]
    pub fn contains_digest(&self, digest: &KeyDigest) -> bool {
        self.dedup.contains(digest)
    }

    /// Returns the recorded [`BlockState`] for `height` if retained in the 1,001-slot finality ring.
    #[inline]
    pub fn block_state(&self, height: u32) -> Option<BlockState> {
        self.finality_ring.get(height)
    }

    /// Returns the block height at which `table_index` reached 20,480 entries, if full.
    pub fn table_close_height(&self, table_index: u32) -> Option<u32> {
        self.table_lifecycle
            .get(table_index as usize)
            .and_then(|l| l.close_height)
    }

    /// Derives the lifecycle [`TableState`] of `table_index` at [`Self::current_height`], if active.
    pub fn table_state(&self, table_index: u32) -> Option<TableState> {
        let anchor_height = self.current_height?;
        let total = self.total_entries_count();
        let tables_count = total.div_ceil(u64::from(DATA_TABLE_ENTRIES_COUNT_MAX));
        if u64::from(table_index) >= tables_count {
            return None;
        }
        let entries_count = table_entries_count_for_total(total, table_index);
        let close_height = self
            .table_lifecycle
            .get(table_index as usize)
            .and_then(|l| l.close_height);
        TableState::from_geometry(entries_count, close_height, anchor_height).ok()
    }

    /// Returns the most recently published snapshot in the 2-slot retained ring.
    #[inline]
    pub fn active_snapshot(&self) -> Option<&PublishedRegistrySnapshot> {
        self.publications.active()
    }

    /// Returns the immediately preceding published snapshot in the 2-slot retained ring.
    #[inline]
    pub fn previous_snapshot(&self) -> Option<&PublishedRegistrySnapshot> {
        self.publications.previous()
    }

    /// Returns the immutable 32 MiB (`TABLE_BYTES`) raw row buffer for a published table.
    #[inline]
    pub fn table_rows_bytes<'a>(&self, table: &'a PublishedTableMeta) -> &'a [u8] {
        table.rows_bytes()
    }

    /// Convenience lookup returning the 32 MiB raw row buffer for `table_index` in `snapshot`.
    pub fn snapshot_table_bytes<'a>(
        &self,
        snapshot: &'a PublishedRegistrySnapshot,
        table_index: u32,
    ) -> Option<&'a [u8]> {
        snapshot
            .table(table_index)
            .map(PublishedTableMeta::rows_bytes)
    }

    /// Emits a deterministic [`PublishedRegistrySnapshot`] unconditionally at every 4-block tick
    /// into the 2-slot retained publication ring (`[active, previous]`).
    ///
    /// Fails with [`RegistryError::CatchingUp`] while catch-up replay is active or
    /// [`RegistryError::NotAtPublishTick`] if [`Self::current_height`] is not aligned to
    /// `activation_height + 4k`. Reuses unmodified 32 MiB table buffers across ticks and
    /// verifies strict `0x00` padding before hashing rebuilt tables.
    pub fn publish_tick(&mut self) -> Result<&PublishedRegistrySnapshot, RegistryError> {
        if self.is_catching_up() {
            return Err(RegistryError::CatchingUp {
                current_height: self.current_height,
                target_height: self.catch_up_target_height.unwrap_or(0),
            });
        }
        let Some(anchor_height) = self.current_height else {
            return Err(RegistryError::NotAtPublishTick {
                current_height: None,
                activation_height: self.config.activation_height,
            });
        };
        if !is_publish_tick(anchor_height, self.config.activation_height) {
            return Err(RegistryError::NotAtPublishTick {
                current_height: Some(anchor_height),
                activation_height: self.config.activation_height,
            });
        }
        let block_state = self.finality_ring.get(anchor_height).ok_or(
            RegistryError::CommonAncestorNotInRing {
                common_ancestor_height: anchor_height,
            },
        )?;

        let total_entries_count = self.total_entries_count();
        let tables_count =
            total_entries_count.div_ceil(u64::from(DATA_TABLE_ENTRIES_COUNT_MAX)) as u32;
        if (tables_count as usize) > self.table_lifecycle.len() {
            self.table_lifecycle
                .resize(tables_count as usize, TableLifecycle::default());
        }
        let mut tables = Vec::with_capacity(tables_count as usize);
        let mut dirty_tables_count = 0u32;

        for table_index in 0..tables_count {
            let meta = self.prepare_published_table(anchor_height, table_index)?;
            if meta.rebuilt_on_tick {
                dirty_tables_count += 1;
            }
            tables.push(meta);
        }
        for lifecycle in self.table_lifecycle.iter_mut().skip(tables_count as usize) {
            lifecycle.invalidated_by_reorg = false;
        }

        let snapshot = PublishedRegistrySnapshot {
            network: self.config.network.clone(),
            genesis_hash: self.config.genesis_hash,
            activation_height: self.config.activation_height,
            anchor_height,
            anchor_hash: block_state.block_hash,
            total_entries_count,
            running_hash: self.running_hash,
            dirty_tables_count,
            tables,
        };

        self.metrics.ticks_published_count += 1;
        self.metrics.tables_rebuilt_count += u64::from(dirty_tables_count);
        Ok(self.publications.push(snapshot))
    }

    fn prepare_published_table(
        &mut self,
        anchor_height: u32,
        table_index: u32,
    ) -> Result<PublishedTableMeta, RegistryError> {
        let total = self.total_entries_count();
        let entries_count = table_entries_count_for_total(total, table_index);
        let lifecycle = self
            .table_lifecycle
            .get(table_index as usize)
            .copied()
            .unwrap_or_default();
        let state =
            TableState::from_geometry(entries_count, lifecycle.close_height, anchor_height)?;

        let prev_meta = self
            .publications
            .active()
            .and_then(|snap| snap.table(table_index))
            .cloned();

        let can_reuse = prev_meta.as_ref().is_some_and(|prev| {
            !lifecycle.invalidated_by_reorg && prev.entries_count == entries_count
        });

        let (rows, rows_sha256, rebuilt_on_tick) = if can_reuse {
            let prev = prev_meta.expect("can_reuse implies prev_meta is Some");
            (prev.rows, prev.rows_sha256, false)
        } else {
            let (buf, sha) = build_registry_table_buffer(
                &self.entries,
                self.config.genesis_hash,
                table_index,
                entries_count,
                prev_meta.as_ref(),
                lifecycle.invalidated_by_reorg,
            )?;
            (Arc::new(buf), sha, true)
        };

        let lifecycle_mut = &mut self.table_lifecycle[table_index as usize];
        if state.is_final() && lifecycle_mut.finalized_rows_sha256.is_none() {
            lifecycle_mut.finalized_rows_sha256 = Some(rows_sha256);
        }
        lifecycle_mut.invalidated_by_reorg = false;

        Ok(PublishedTableMeta {
            table_index,
            entries_count,
            state,
            close_height: lifecycle_mut.close_height,
            rows_sha256,
            rebuilt_on_tick,
            rows,
        })
    }
}
