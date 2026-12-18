//! Public configuration, running-hash helpers, and transition outcomes for
//! the Payment Discovery PIR publisher (`/discovery/v1`).

use ironwood_shared::{
    DiscoveryEntry, TableState, DISCOVERY_SPAN_ENTRIES_HARD_MAX, TABLE_ROWS_COUNT,
};
use sha2::{Digest, Sha256};

use crate::error::DiscoveryError;

/// Null-terminated domain separator for the sequential Payment Discovery `running_hash`.
pub const DISCOVERY_RUNNING_HASH_DOMAIN: &[u8] = b"zcash/ironwood/discovery/v1/hash\0";

/// Returns the initial all-zero Payment Discovery `running_hash` prior to any accepted entry.
#[inline]
pub const fn discovery_running_hash_initial() -> [u8; 32] {
    [0u8; 32]
}

/// Computes the next sequential Payment Discovery `running_hash` by absorbing one
/// accepted [`DiscoveryEntry`] (both row-placed and lossless overflow entries update it).
pub fn discovery_running_hash_update(prev: &[u8; 32], entry: &DiscoveryEntry) -> [u8; 32] {
    let encoded = entry.to_bytes();
    let mut hasher = Sha256::new();
    hasher.update(DISCOVERY_RUNNING_HASH_DOMAIN);
    hasher.update(prev);
    hasher.update(encoded);
    hasher.finalize().into()
}

/// Startup configuration establishing network scope, activation height, and
/// bounded span/entry capacities for [`crate::discovery::DiscoveryPublisher`].
#[derive(Clone, Copy, Eq, PartialEq, Debug)]
pub struct DiscoveryConfig {
    /// 32-byte genesis block hash in protocol byte order scoping row hashing.
    pub genesis_hash: [u8; 32],
    /// Consensus activation height for prefix-free `1,120 B` discovery payloads.
    pub activation_height: u32,
    /// Maximum number of adaptive count-or-day spans retained by the publisher.
    pub epochs_capacity_max: u32,
    /// Maximum total row-indexed discovery entries across all retained spans.
    pub entries_capacity_max: u32,
}

impl DiscoveryConfig {
    /// Constructs a configuration sized for worst-case entry capacity across
    /// `epochs_capacity_max` adaptive spans (`epochs_capacity_max * 10,329`).
    ///
    /// Fails with [`DiscoveryError::InvalidConfig`] if `epochs_capacity_max == 0`
    /// or the resulting capacity overflows `u32`.
    pub fn new(
        genesis_hash: [u8; 32],
        activation_height: u32,
        epochs_capacity_max: u32,
    ) -> Result<Self, DiscoveryError> {
        if epochs_capacity_max == 0 {
            return Err(DiscoveryError::InvalidConfig {
                reason: "epochs_capacity_max must be at least 1",
            });
        }
        let entries_capacity_max = epochs_capacity_max
            .checked_mul(DISCOVERY_SPAN_ENTRIES_HARD_MAX)
            .ok_or(DiscoveryError::InvalidConfig {
                reason: "entries_capacity_max overflowed u32",
            })?;
        Ok(Self {
            genesis_hash,
            activation_height,
            epochs_capacity_max,
            entries_capacity_max,
        })
    }

    /// Validates that both `epochs_capacity_max` and `entries_capacity_max` are non-zero.
    pub fn validate(&self) -> Result<(), DiscoveryError> {
        if self.epochs_capacity_max == 0 {
            return Err(DiscoveryError::InvalidConfig {
                reason: "epochs_capacity_max must be at least 1",
            });
        }
        if self.entries_capacity_max == 0 {
            return Err(DiscoveryError::InvalidConfig {
                reason: "entries_capacity_max must be at least 1",
            });
        }
        Ok(())
    }
}

/// Summary returned after ingesting a single canonical block into [`crate::discovery::DiscoveryPublisher`].
#[derive(Clone, Copy, Eq, PartialEq, Debug)]
pub struct DiscoveryIngestOutcome {
    /// Height of the ingested block.
    pub height: u32,
    /// Active adaptive span identifier covering `height`, or `None` pre-activation.
    pub epoch_id: Option<u32>,
    /// Valid `1,120 B` discovery entries placed into the 7-slot PIR rows.
    pub accepted_entries_count: u32,
    /// Valid `1,120 B` discovery entries appended to the span's lossless overflow list.
    pub overflow_entries_count: u32,
    /// All-zero or otherwise malformed discovery entries rejected in this block.
    pub malformed_actions_count: u32,
    /// Cumulative row-indexed discovery entries across all active spans.
    pub total_entries_count: u32,
    /// `true` iff this block sealed the span (either count-seal `>= 10,000` or day-seal `3,456` blocks).
    pub span_sealed_on_block: bool,
}

/// Summary returned after an inclusive `h_common` truncate-and-replay rollback.
#[derive(Clone, Copy, Eq, PartialEq, Debug)]
pub struct DiscoveryReorgOutcome {
    /// Inclusive common ancestor height restored by the rollback.
    pub common_ancestor_height: u32,
    /// Number of blocks unwound (`previous_tip - common_ancestor_height`).
    pub truncated_blocks_count: u32,
    /// Number of row-indexed discovery entries popped during rollback.
    pub truncated_entries_count: u32,
    /// Number of lossless overflow entries popped during rollback.
    pub truncated_overflow_count: u64,
    /// `true` while catch-up replay is required before publishing again.
    pub is_catching_up: bool,
}

/// Deterministic summary of one adaptive span's materialized 32 MiB Discovery PIR table.
#[derive(Clone, Eq, PartialEq, Debug)]
pub struct BuiltDiscoverySpan {
    /// Zero-based adaptive span identifier.
    pub epoch_id: u32,
    /// Inclusive first block height covered by this span.
    pub start_height: u32,
    /// Inclusive last block height covered by this span.
    pub end_height: u32,
    /// Number of entries placed inside the 4,096 × 7 PIR row slots.
    pub entries_count: u32,
    /// Number of entries stored in this span's lossless public overflow list.
    pub overflow_count: u32,
    /// Lifecycle state (`Open`, `Closed`, or `Final`) at the current anchor height.
    pub state: TableState,
    /// SHA-256 digest of the canonical 32 MiB (`TABLE_BYTES`) raw table buffer.
    pub rows_sha256: [u8; 32],
    /// Per-row occupied slot counts (`0..=7`) across all `4,096` rows.
    pub row_counts: Box<[u8; TABLE_ROWS_COUNT as usize]>,
}
