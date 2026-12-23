//! Error variants returned by [`crate::registry::RegistryPublisher`].

use ironwood_shared::ProtocolError;
use thiserror::Error;

/// Errors returned by [`crate::registry::RegistryPublisher`].
#[derive(Debug, Error)]
pub enum RegistryError {
    /// Startup configuration failed validation (empty network or invalid table capacity).
    #[error("invalid registry configuration: {reason}")]
    InvalidConfig {
        /// Human-readable description of the violated configuration invariant.
        reason: &'static str,
    },

    /// The very first block ingested exceeded the configured consensus `activation_height`.
    #[error(
        "first ingested block height {actual_height} exceeds activation_height {activation_height}"
    )]
    FirstBlockAboveActivation {
        /// Configured activation height.
        activation_height: u32,
        /// Height supplied for the first ingested block.
        actual_height: u32,
    },

    /// A block height did not advance contiguously by `+1` from the previous block.
    #[error("non-contiguous block height: expected {expected_height}, got {actual_height}")]
    NonContiguousBlockHeight {
        /// Next expected contiguous height.
        expected_height: u32,
        /// Actual block height supplied.
        actual_height: u32,
    },

    /// Actions within a block were not strictly ordered by `(tx_index, action_index)`.
    #[error("non-canonical action order: ({curr_tx_index}, {curr_action_index}) does not strictly follow ({prev_tx_index}, {prev_action_index})")]
    NonCanonicalActionOrder {
        /// Previous action's transaction index.
        prev_tx_index: u32,
        /// Previous action's index within its transaction.
        prev_action_index: u32,
        /// Offending action's transaction index.
        curr_tx_index: u32,
        /// Offending action's index within its transaction.
        curr_action_index: u32,
    },

    /// Aggregate opaque payload bytes in a single block exceeded the active block bound.
    #[error("block opaque bytes {block_opaque_bytes} exceeds limit {limit_bytes}")]
    BlockOpaqueBytesExceeded {
        /// Observed aggregate opaque byte count across the block's actions.
        block_opaque_bytes: u64,
        /// Enforced per-block byte limit.
        limit_bytes: u32,
    },

    /// NU9 ZIP 218 block action count or individual opaque payload byte bounds were violated.
    #[error("NU9 opaque payload action bounds violated: {reason}")]
    InvalidOpaquePayloadBounds {
        /// Description of the violated NU9 opaque payload bound.
        reason: &'static str,
    },

    /// Accepting the block's unique keys would exceed configured table capacity.
    #[error("registry entry capacity exceeded: required {required_entries_count}, capacity {capacity_entries_max}")]
    CapacityExceeded {
        /// Projected total unique entries if the block were committed.
        required_entries_count: u64,
        /// Configured entry ceiling (`data_tables_capacity_max * 20,480`, or `2^32`).
        capacity_entries_max: u64,
    },

    /// Rollback was requested before any block had been ingested.
    #[error("no blocks have been ingested yet")]
    NoBlocksIngested,

    /// Requested reorg ancestor height exceeds the current ingested tip height.
    #[error(
        "reorg common ancestor {common_ancestor_height} exceeds current height {current_height}"
    )]
    CommonAncestorAboveTip {
        /// Requested rollback target height.
        common_ancestor_height: u32,
        /// Current ingested tip height.
        current_height: u32,
    },

    /// Requested reorg depth exceeds `FINALITY_DEPTH_BLOCKS` (`1,000` blocks).
    #[error("reorg depth {reorg_depth_blocks} exceeds finality depth {finality_depth_blocks}")]
    ReorgExceedsFinalityDepth {
        /// Computed rollback depth in blocks.
        reorg_depth_blocks: u32,
        /// Maximum permitted finality rollback depth (`1,000`).
        finality_depth_blocks: u32,
    },

    /// Common ancestor height is not present in the `1,001`-slot finality ring.
    #[error("reorg common ancestor {common_ancestor_height} not retained in finality ring")]
    CommonAncestorNotInRing {
        /// Missing common ancestor height.
        common_ancestor_height: u32,
    },

    /// Rollback would unwind entries belonging to a previously finalized table.
    #[error("reorg to {common_ancestor_height} would mutate finalized table {finalized_table_index} closed at {close_height}")]
    ReorgViolatesFinality {
        /// Requested rollback height.
        common_ancestor_height: u32,
        /// Index of the finalized table that would be mutated.
        finalized_table_index: u32,
        /// Closing block height of that finalized table.
        close_height: u32,
    },

    /// Tick publication was attempted while catch-up replay was still in progress (`HTTP 503`).
    #[error("registry is catching up (current={current_height:?}, target={target_height})")]
    CatchingUp {
        /// Latest ingested block height, if any.
        current_height: Option<u32>,
        /// Canonical anchor height required before publishing resumes.
        target_height: u32,
    },

    /// Tick publication was attempted at a height not aligned to `activation_height + 4k`.
    #[error("cannot publish tick at height {current_height:?} for activation_height {activation_height}")]
    NotAtPublishTick {
        /// Latest ingested block height, if any.
        current_height: Option<u32>,
        /// Consensus activation height defining the 4-block tick origin.
        activation_height: u32,
    },

    /// A bounded replay call supplied more than `REPLAY_BLOCKS_PER_TICK_MAX` (`256`) blocks.
    #[error(
        "replay tick requested {requested_blocks_count} blocks exceeding cap {max_blocks_per_tick}"
    )]
    ReplayTickLimitExceeded {
        /// Number of blocks supplied to `replay_blocks_tick`.
        requested_blocks_count: u32,
        /// Maximum blocks allowed per tick (`256`).
        max_blocks_per_tick: u32,
    },

    /// Underlying `ironwood-shared` protocol or table-encoding error.
    #[error("protocol invariant error: {0}")]
    Protocol(#[from] ProtocolError),
}
