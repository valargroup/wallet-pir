//! Public configuration, input records, operational metrics, and publication
//! descriptors for the PKI Registry publisher (`/registry/v1`).

use std::sync::Arc;

use ironwood_shared::{
    latest_publish_anchor, EncapsulationKey, KeyDigest, TableState, CONFIRMATION_DEPTH_BLOCKS,
    DATA_TABLE_ENTRIES_COUNT_MAX,
};

use crate::error::RegistryError;

/// Maximum number of 32 MiB PKI Registry tables supporting `2^32` distinct keys (`209,716`).
pub const DATA_TABLES_CAPACITY_UPPER_BOUND: u32 = 209_716;

/// Startup configuration establishing network scope, activation origin, optional capacity
/// limit, and deduplication seed for [`crate::registry::RegistryPublisher`].
#[derive(Clone, Eq, PartialEq, Debug)]
pub struct RegistryConfig {
    /// Network label published in `/registry/v1/map` (e.g., `"main"`, `"test"`, `"regtest"`).
    pub network: String,
    /// 32-byte genesis block hash in protocol byte order scoping key digests.
    pub genesis_hash: [u8; 32],
    /// Consensus activation height of `ZKR1` actions and 4-block publication tick origin.
    pub activation_height: u32,
    /// Optional maximum capacity in 32 MiB PIR data tables (`None` = dynamic up to `2^32` keys).
    pub data_tables_capacity_max: Option<u32>,
    /// Optional explicit 128-bit SipHash-2-4 seed `(k0, k1)` for deterministic tests.
    /// When `None`, startup draws a fresh OS-random seed to resist offline hash-DoS.
    pub dedup_seed: Option<(u64, u64)>,
}

impl RegistryConfig {
    /// Constructs a registry configuration with an explicit table limit and OS-random dedup seed.
    pub fn new(
        network: impl Into<String>,
        genesis_hash: [u8; 32],
        activation_height: u32,
        data_tables_capacity_max: u32,
    ) -> Self {
        Self {
            network: network.into(),
            genesis_hash,
            activation_height,
            data_tables_capacity_max: Some(data_tables_capacity_max),
            dedup_seed: None,
        }
    }

    /// Constructs a dynamically growing registry configuration supporting up to `2^32` keys.
    pub fn unbounded(
        network: impl Into<String>,
        genesis_hash: [u8; 32],
        activation_height: u32,
    ) -> Self {
        Self {
            network: network.into(),
            genesis_hash,
            activation_height,
            data_tables_capacity_max: None,
            dedup_seed: None,
        }
    }

    /// Overrides the deduplication hash seed with an explicit `(k0, k1)` pair
    /// for deterministic simulation or unit testing.
    pub fn with_dedup_seed(mut self, seed: (u64, u64)) -> Self {
        self.dedup_seed = Some(seed);
        self
    }

    /// Validates configuration bounds and returns the maximum entry capacity (`<= 2^32`).
    pub fn validate(&self) -> Result<u64, RegistryError> {
        if self.network.is_empty() {
            return Err(RegistryError::InvalidConfig {
                reason: "network identifier must not be empty",
            });
        }
        match self.data_tables_capacity_max {
            None => Ok(ironwood_shared::REGISTRY_MAX_TOTAL_ENTRIES),
            Some(0) => Err(RegistryError::InvalidConfig {
                reason: "data_tables_capacity_max must be at least 1",
            }),
            Some(tables) if tables > DATA_TABLES_CAPACITY_UPPER_BOUND => {
                Err(RegistryError::InvalidConfig {
                    reason: "data_tables_capacity_max exceeds 2^32-key upper bound",
                })
            }
            Some(tables) => Ok(
                (u64::from(tables) * u64::from(DATA_TABLE_ENTRIES_COUNT_MAX))
                    .min(ironwood_shared::REGISTRY_MAX_TOTAL_ENTRIES),
            ),
        }
    }
}

/// Monotonic operational counters maintained by [`crate::registry::RegistryPublisher`].
#[derive(Copy, Clone, Eq, PartialEq, Default, Debug)]
pub struct RegistryMetrics {
    /// Total canonical blocks ingested (including replayed blocks after reorgs).
    pub blocks_ingested_count: u64,
    /// Total non-`ZKR1` or pre-activation actions ignored during ingestion.
    pub actions_ignored_count: u64,
    /// Total `ZKR1`-prefixed outputs skipped due to length `!= 1,690 B`.
    pub actions_malformed_length_count: u64,
    /// Total `ZKR1`-prefixed `1,690 B` outputs skipped due to non-zero trailing 118-byte padding.
    pub actions_malformed_padding_count: u64,
    /// Total `ZKR1` actions skipped due to failing FIPS 203 § 7.2 modulus checks.
    pub actions_invalid_fips203_count: u64,
    /// Total valid keys ignored because their [`KeyDigest`] was already registered.
    pub entries_duplicate_count: u64,
    /// Total unique valid keys accepted into canonical rank order.
    pub entries_accepted_count: u64,
    /// Total truncate-and-replay reorganizations executed.
    pub reorgs_count: u64,
    /// Total registered entries evicted across all reorg rollbacks.
    pub entries_evicted_by_reorg_count: u64,
    /// Total unconditional 4-block publication ticks emitted.
    pub ticks_published_count: u64,
    /// Total 32 MiB table row buffers rebuilt across all publication ticks.
    pub tables_rebuilt_count: u64,
}

/// Stored canonical registry entry indexed at contiguous `rank_index`.
#[derive(Clone, Eq, PartialEq, Debug)]
pub struct StoredEntry {
    /// Network-scoped BLAKE2b-256 digest of `ek`.
    pub digest: KeyDigest,
    /// Validated FIPS 203 ML-KEM-1024 encapsulation key (`1,568 B`).
    pub ek: EncapsulationKey,
}

/// Borrowed view of one non-coinbase NU9 Ironwood action's opaque payload in a block.
#[derive(Copy, Clone, Eq, PartialEq, Debug)]
pub struct BlockAction<'a> {
    /// 1-based non-coinbase transaction index within the block.
    pub tx_index: u32,
    /// 0-based Ironwood action index within the transaction.
    pub action_index: u32,
    /// Raw `vOpaquePayloads[action_index]` bytes for this action.
    pub opaque_bytes: &'a [u8],
}

/// Borrowed canonical block input for bounded replay ticks (`<= 256` blocks).
#[derive(Copy, Clone, Eq, PartialEq, Debug)]
pub struct ReplayBlock<'a> {
    /// Canonical block height.
    pub height: u32,
    /// 32-byte block hash in protocol byte order.
    pub block_hash: [u8; 32],
    /// Non-coinbase actions ordered strictly by `(tx_index, action_index)`.
    pub actions: &'a [BlockAction<'a>],
}

/// Summary returned after deterministically ingesting one canonical block.
#[derive(Copy, Clone, Eq, PartialEq, Debug)]
pub struct IngestBlockOutcome {
    /// Height of the ingested block.
    pub height: u32,
    /// Cumulative unique entries registered through `height`.
    pub total_entries_count: u64,
    /// Unique valid `ZKR1` keys accepted from this block.
    pub accepted_entries_count: u32,
    /// Valid `ZKR1` keys skipped as duplicates in this block.
    pub duplicate_entries_count: u32,
    /// Malformed `ZKR1` actions skipped in this block.
    pub malformed_actions_count: u32,
    /// Non-`ZKR1` or pre-activation actions ignored in this block.
    pub ignored_actions_count: u32,
    /// Sequential SHA-256 `running_hash` after committing this block.
    pub running_hash: [u8; 32],
    /// `true` iff `publish_tick` can immediately emit a snapshot at `height`.
    pub publish_tick_ready: bool,
}

/// Summary returned after rolling back registry state to `common_ancestor_height` inclusively.
#[derive(Copy, Clone, Eq, PartialEq, Debug)]
pub struct ReorgOutcome {
    /// Tip height prior to the rollback.
    pub previous_height: u32,
    /// Inclusive common ancestor height restored by the rollback.
    pub common_ancestor_height: u32,
    /// Number of blocks unwound (`previous_height - common_ancestor_height`).
    pub reorg_depth_blocks: u32,
    /// Number of registered entries evicted during rollback.
    pub evicted_entries_count: u32,
    /// Total unique entries remaining at `common_ancestor_height`.
    pub total_entries_count: u64,
    /// Restored sequential SHA-256 `running_hash` at `common_ancestor_height`.
    pub running_hash: [u8; 32],
    /// `true` while catch-up replay is required before publishing again.
    pub is_catching_up: bool,
}

/// Summary returned after executing one bounded replay batch (`<= 256` blocks).
#[derive(Copy, Clone, Eq, PartialEq, Debug)]
pub struct ReplayTickOutcome {
    /// Number of blocks ingested in this replay batch.
    pub blocks_ingested_count: u32,
    /// Cumulative new entries accepted across this batch.
    pub accepted_entries_count: u32,
    /// Latest ingested height after the batch, if any.
    pub current_height: Option<u32>,
    /// `true` if catch-up replay is still active after the batch.
    pub is_catching_up: bool,
    /// `true` iff `publish_tick` can immediately emit a snapshot at `current_height`.
    pub publish_tick_ready: bool,
}

/// Deterministic metadata and immutable 32 MiB raw row buffer for one published PKI PIR table.
#[derive(Clone, Eq, PartialEq, Debug)]
pub struct PublishedTableMeta {
    /// Zero-based contiguous table index.
    pub table_index: u32,
    /// Number of populated `DataEntry` slots in this table (`1..=20,480`).
    pub entries_count: u32,
    /// Lifecycle state (`Open`, `Closed`, or `Final`) at the snapshot anchor.
    pub state: TableState,
    /// Block height at which the 20,480th entry filled this table, if full.
    pub close_height: Option<u32>,
    /// SHA-256 digest of the canonical 32 MiB (`TABLE_BYTES`) raw row buffer.
    pub rows_sha256: [u8; 32],
    /// `true` if this table's 32 MiB buffer was freshly built on this tick.
    pub rebuilt_on_tick: bool,
    pub(super) rows: Arc<Vec<u8>>,
}

impl PublishedTableMeta {
    /// Returns the immutable 32 MiB (`TABLE_BYTES`) raw row bytes for this table.
    #[inline]
    pub fn rows_bytes(&self) -> &[u8] {
        &self.rows
    }

    /// Returns a shared handle to the immutable 32 MiB raw row buffer.
    #[inline]
    pub fn rows_arc(&self) -> Arc<Vec<u8>> {
        Arc::clone(&self.rows)
    }
}

/// Deterministic snapshot emitted unconditionally at every 4-block publication tick.
#[derive(Clone, Eq, PartialEq, Debug)]
pub struct PublishedRegistrySnapshot {
    /// Network label advertised in `/registry/v1/map`.
    pub network: String,
    /// 32-byte genesis block hash in protocol byte order.
    pub genesis_hash: [u8; 32],
    /// Consensus activation height for `ZKR1` registration actions.
    pub activation_height: u32,
    /// Canonical 4-block tick anchor height represented by this snapshot.
    pub anchor_height: u32,
    /// Protocol-order block hash of `anchor_height`.
    pub anchor_hash: [u8; 32],
    /// Total unique registered keys across all published tables.
    pub total_entries_count: u64,
    /// Sequential SHA-256 `running_hash` over `entries[0..total_entries_count)`.
    pub running_hash: [u8; 32],
    /// Number of 32 MiB tables freshly built on this publication tick.
    pub dirty_tables_count: u32,
    /// Published table descriptors ordered strictly by contiguous `table_index`.
    pub tables: Vec<PublishedTableMeta>,
}

impl PublishedRegistrySnapshot {
    /// Returns all published table descriptors ordered strictly by contiguous `table_index`.
    #[inline]
    pub fn tables(&self) -> &[PublishedTableMeta] {
        &self.tables
    }

    /// Returns the published table metadata for `table_index`, if present.
    pub fn table(&self, table_index: u32) -> Option<&PublishedTableMeta> {
        self.tables
            .get(table_index as usize)
            .filter(|meta| meta.table_index == table_index)
    }
}

/// Computes the target canonical anchor height (`tip_height - 2`, yielding 3 inclusive
/// confirmations) for a given chain tip height.
///
/// Returns `None` when `tip_height < CONFIRMATION_DEPTH_BLOCKS`.
pub fn target_anchor_height_for_tip(tip_height: u32) -> Option<u32> {
    tip_height.checked_sub(CONFIRMATION_DEPTH_BLOCKS)
}

/// Computes the latest unconditional 4-block publication tick anchor height at or below
/// `tip_height - 2` (3 inclusive confirmations).
///
/// Returns `None` if `tip_height < activation_height + CONFIRMATION_DEPTH_BLOCKS`.
pub fn latest_tick_anchor_for_tip(tip_height: u32, activation_height: u32) -> Option<u32> {
    latest_publish_anchor(tip_height, activation_height)
}
