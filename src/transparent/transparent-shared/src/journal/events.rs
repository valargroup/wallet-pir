//! Shared journal domain types and errors for Transparent packed-segment stores.

use crate::journal::format::V5_STORE_VERSION;
use zakura_pir_protocol::transparent::events::EventError;
use zakura_pir_protocol::transparent::filter::BlockHash;

/// Current on-disk journal store version (v5 packed range segments).
pub const STORE_VERSION: u16 = V5_STORE_VERSION;

#[derive(Debug, thiserror::Error)]
pub enum EventStoreError {
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    #[error("metadata error: {0}")]
    Metadata(#[from] serde_json::Error),
    #[error("event decode error: {0}")]
    Event(#[from] EventError),
    #[error("event store invariant violated: {0}")]
    Invariant(String),
}

/// What a read-only refresh against the committed journal checkpoint observed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Refreshed {
    Unchanged,
    /// Blocks were committed past what was held.
    Extended,
    /// Blocks from `from` up were replaced or dropped.
    RolledBack {
        from: u64,
    },
}

/// Summary of one covered block exposed through the publication `EventJournal` trait.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BlockEntry {
    pub block_hash: BlockHash,
    /// Byte offset of this block's frame inside its segment file.
    pub offset: u64,
    pub event_count: u64,
}
