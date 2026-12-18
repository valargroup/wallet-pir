//! Public configuration, input actions, running-hash helpers, and transition outcomes for
//! the Payment Discovery PIR publisher (`/discovery/v1`).

use ironwood_shared::{
    BuiltDiscoverySegment, DiscoveryEntry, TableState, COMPACT_CIPHERTEXT_PREFIX_BYTES,
    DISCOVERY_SPAN_ENTRIES_HARD_MAX,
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
/// accepted `1,768 B` [`DiscoveryEntry`].
pub fn discovery_running_hash_update(prev: &[u8; 32], entry: &DiscoveryEntry) -> [u8; 32] {
    let encoded = entry.to_bytes();
    let mut hasher = Sha256::new();
    hasher.update(DISCOVERY_RUNNING_HASH_DOMAIN);
    hasher.update(prev);
    hasher.update(encoded);
    hasher.finalize().into()
}

/// One non-coinbase Ironwood action supplied to [`crate::discovery::DiscoveryPublisher::ingest_block`].
#[derive(Clone, Copy, Debug)]
pub struct DiscoveryBlockAction<'a> {
    /// Zero-based non-coinbase transaction index within the block (`>= 1`).
    pub tx_index: u32,
    /// Zero-based action index within the transaction's Ironwood bundle.
    pub action_index: u32,
    /// Global Ironwood note commitment-tree position (key for Enhance PIR).
    pub action_pos: u64,
    /// Action input nullifier (32 bytes).
    pub nullifier: [u8; 32],
    /// Extracted note commitment `cmx` (32 bytes).
    pub cmx: [u8; 32],
    /// Ephemeral public key `ephemeralKey` (32 bytes).
    pub ephemeral_key: [u8; 32],
    /// Compact `encCiphertext[0..52]` prefix (52 bytes).
    pub enc_ciphertext_prefix: [u8; COMPACT_CIPHERTEXT_PREFIX_BYTES as usize],
    /// Raw opaque payload bytes (fixed `1,600` bytes).
    pub opaque_bytes: &'a [u8],
}

/// Startup configuration establishing network scope, activation height, and
/// bounded span/entry capacities for [`crate::discovery::DiscoveryPublisher`].
#[derive(Clone, Copy, Eq, PartialEq, Debug)]
pub struct DiscoveryConfig {
    /// 32-byte genesis block hash in protocol byte order scoping placement hashing.
    pub genesis_hash: [u8; 32],
    /// Consensus activation height for fixed `1,600 B` non-`"ZKR1"` discovery payloads.
    pub activation_height: u32,
    /// Maximum number of adaptive count-or-day spans retained by the publisher.
    pub epochs_capacity_max: u32,
    /// Maximum total indexed discovery entries across all retained spans.
    pub entries_capacity_max: u32,
}

impl DiscoveryConfig {
    /// Constructs a configuration sized for worst-case entry capacity across
    /// `epochs_capacity_max` adaptive spans (`epochs_capacity_max * 2,377`).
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
    /// Valid `1,600 B` discovery entries accepted into the active span.
    pub accepted_entries_count: u32,
    /// Zero-tag or otherwise malformed discovery entries rejected in this block.
    pub malformed_actions_count: u32,
    /// Cumulative indexed discovery entries across all active spans.
    pub total_entries_count: u32,
    /// `true` iff this block sealed the span (count-seal `>= 2,048` or day-seal `3,456` blocks).
    pub span_sealed_on_block: bool,
}

/// Summary returned after an inclusive `h_common` truncate-and-replay rollback.
#[derive(Clone, Copy, Eq, PartialEq, Debug)]
pub struct DiscoveryReorgOutcome {
    /// Inclusive common ancestor height restored by the rollback.
    pub common_ancestor_height: u32,
    /// Number of blocks unwound (`previous_tip - common_ancestor_height`).
    pub truncated_blocks_count: u32,
    /// Number of indexed discovery entries popped during rollback.
    pub truncated_entries_count: u32,
    /// `true` while catch-up replay is required before publishing again.
    pub is_catching_up: bool,
}

/// Deterministic bucket-row segment tables materialized for one adaptive span.
#[derive(Clone, Eq, PartialEq, Debug)]
pub struct BuiltDiscoverySpan {
    /// Zero-based adaptive span identifier.
    pub epoch_id: u32,
    /// Inclusive first block height covered by this span.
    pub start_height: u32,
    /// Inclusive last block height covered by this span.
    pub end_height: u32,
    /// Total entries stored across all bucket segments in this span.
    pub entries_count: u32,
    /// Lifecycle state (`Open`, `Closed`, or `Final`) at the current anchor height.
    pub state: TableState,
    /// Power-of-two bucket count (`1..=64`).
    pub n_buckets: u32,
    /// Scope seed used for bucket selection and segment `0` of every bucket.
    pub scope_seed: u32,
    /// Built `32 MiB` segment tables sorted strictly by `(bucket, segment)`.
    pub segments: Vec<BuiltDiscoverySegment>,
}
