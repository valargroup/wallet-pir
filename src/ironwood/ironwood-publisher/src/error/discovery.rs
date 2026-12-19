//! Error variants returned by [`crate::discovery::DiscoveryPublisher`].

use ironwood_shared::ProtocolError;
use thiserror::Error;

/// Errors returned by [`crate::discovery::DiscoveryPublisher`].
#[derive(Debug, Error)]
pub enum DiscoveryError {
    /// Startup configuration failed validation (zero capacity or u32 overflow).
    #[error("invalid discovery configuration: {reason}")]
    InvalidConfig {
        /// Description of the invalid discovery configuration field.
        reason: &'static str,
    },

    /// A block height did not advance contiguously by `+1` from the previous block.
    #[error(
        "non-contiguous discovery block height: expected {expected_height}, got {actual_height}"
    )]
    NonContiguousHeight {
        /// Expected next contiguous height.
        expected_height: u32,
        /// Actual height supplied.
        actual_height: u32,
    },

    /// Block actions were not strictly ordered by `(tx_index, action_index)`.
    #[error("non-canonical discovery action order at height {height}")]
    NonCanonicalActionOrder {
        /// Block height whose actions violated canonical ordering.
        height: u32,
    },

    /// ZIP 218 block action count or individual opaque payload byte bounds were violated.
    #[error("discovery block opaque payload bounds exceeded at height {height}: {reason}")]
    InvalidOpaquePayloadBounds {
        /// Offending block height.
        height: u32,
        /// Description of the violated bound.
        reason: &'static str,
    },

    /// Opening the next adaptive span would exceed `epochs_capacity_max`.
    #[error("discovery epoch {epoch_id} exceeds configured capacity {epochs_capacity_max}")]
    EpochCapacityExceeded {
        /// Span index that could not be opened.
        epoch_id: u32,
        /// Configured maximum number of spans.
        epochs_capacity_max: u32,
    },

    /// Accepting the block's row-placed discovery entries would exceed `entries_capacity_max`.
    #[error(
        "discovery entry count {entries_count} exceeds configured capacity {entries_capacity_max}"
    )]
    EntryCapacityExceeded {
        /// Projected total row-placed entry count.
        entries_count: u32,
        /// Configured maximum row-placed entry capacity.
        entries_capacity_max: u32,
    },

    /// Requested `epoch_id` is not an active span.
    #[error("discovery epoch {epoch_id} not found")]
    EpochNotFound {
        /// Requested out-of-range span identifier.
        epoch_id: u32,
    },

    /// Requested reorg ancestor is above tip or missing from the finality ring.
    #[error("invalid reorg ancestor {common_ancestor_height} for tip {tip_height}")]
    InvalidReorgAncestor {
        /// Requested rollback target height.
        common_ancestor_height: u32,
        /// Current tip height (`0` if no blocks ingested).
        tip_height: u32,
    },

    /// Requested reorg depth exceeds `FINALITY_DEPTH_BLOCKS` (`1,000` blocks).
    #[error("reorg depth {depth} exceeds finality depth (ancestor={common_ancestor_height}, tip={tip_height})")]
    ReorgBeyondFinality {
        /// Requested rollback target height.
        common_ancestor_height: u32,
        /// Current tip height.
        tip_height: u32,
        /// Computed reorg depth in blocks.
        depth: u32,
    },

    /// Rollback would mutate a span already marked `Final`.
    #[error("reorg would mutate finalized discovery span {epoch_id}")]
    FinalEpochMutation {
        /// Finalized span identifier protected from mutation.
        epoch_id: u32,
    },

    /// Operation requires ingested canonical state or completed catch-up (`HTTP 503`).
    #[error("discovery publisher is catching up or has no ingested blocks")]
    ServiceUnavailable,

    /// Caller-supplied table scratch buffer did not match `TABLE_BYTES` (32 MiB).
    #[error(
        "discovery table buffer length mismatch: expected {expected_bytes}, got {actual_bytes}"
    )]
    InvalidTableBufferLength {
        /// Required buffer length (`33,554,432` bytes).
        expected_bytes: u32,
        /// Actual buffer length supplied by the caller.
        actual_bytes: usize,
    },

    /// Underlying `ironwood-shared` protocol or discovery-row encoding error.
    #[error("protocol error: {0}")]
    Protocol(#[from] ProtocolError),
}
