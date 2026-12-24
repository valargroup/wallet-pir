//! Ironwood PKI Registry publisher engine (`/registry/v1`).
//!
//! This facade exposes the PKI registry configuration, canonical block/replay
//! inputs, finality ring types, published table/snapshot descriptors, and the
//! [`RegistryPublisher`] state engine while hiding internal indexing, ingestion,
//! reorg rollback, ring bookkeeping, and 32 MiB table assembly behind private
//! child modules.

mod dedup;
mod engine;
mod finality_ring;
mod ingest;
mod reorg;
mod table_builder;
mod types;

pub use engine::RegistryPublisher;
pub use finality_ring::{BlockState, FinalityRing};
pub use types::{
    latest_tick_anchor_for_tip, target_anchor_height_for_tip, BlockAction, IngestBlockOutcome,
    PublishedRegistrySnapshot, PublishedTableMeta, RegistryConfig, RegistryMetrics, ReorgOutcome,
    ReplayBlock, ReplayTickOutcome, StoredEntry, DATA_TABLES_CAPACITY_UPPER_BOUND,
};
