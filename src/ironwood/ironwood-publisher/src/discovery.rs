//! Ironwood Payment Discovery PIR publisher engine (`/discovery/v1`,
//! `ironwood-discovery-pir/v1`, `4k8` bucket-row segment tables).

mod engine;
mod finality_ring;
mod ingest;
mod reorg;
mod span;
mod types;

pub use engine::DiscoveryPublisher;
pub use types::{
    discovery_running_hash_initial, discovery_running_hash_update, BuiltDiscoverySpan,
    DiscoveryBlockAction, DiscoveryConfig, DiscoveryIngestOutcome, DiscoveryReorgOutcome,
    DISCOVERY_RUNNING_HASH_DOMAIN,
};
