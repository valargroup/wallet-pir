//! Ironwood Payment Discovery PIR publisher engine (`/discovery/v1`).
//!
//! This facade exposes the discovery configuration, running-hash helpers,
//! ingest/reorg/table-build descriptors, and [`DiscoveryPublisher`] while
//! keeping span indexing, block ingestion, reorg rollback, finality ring
//! bookkeeping, and 32 MiB table materialization inside private child modules.

mod engine;
mod finality_ring;
mod ingest;
mod reorg;
mod span;
mod types;

pub use engine::DiscoveryPublisher;
pub use types::{
    discovery_running_hash_initial, discovery_running_hash_update, BuiltDiscoverySpan,
    DiscoveryConfig, DiscoveryIngestOutcome, DiscoveryReorgOutcome, DISCOVERY_RUNNING_HASH_DOMAIN,
};
