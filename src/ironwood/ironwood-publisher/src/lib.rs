//! Ironwood ML-KEM PKI Registry publisher, Payment Discovery PIR publisher
//! (`4k8` bucket-row segments), and atomic publication store library.
//!
//! Product publisher crates in `wallet-pir` are libraries only and are hosted
//! by `pir-publisher` (with `pir-query-server` serving published artifacts).
//! Every public module, type, variant, trait, field, and function is documented
//! as a black-box contract (`#![deny(missing_docs)]`).

#![deny(missing_docs)]

#[cfg(feature = "chain")]
pub mod chain_sync;
pub mod discovery;
pub mod error;
pub mod registry;
#[cfg(feature = "chain")]
pub mod service;
pub mod store;

/// Alias for [`store`] matching `wallet-pir`'s publication module convention.
pub use store as publication;

pub use discovery::{
    discovery_running_hash_initial, discovery_running_hash_update, BuiltDiscoverySpan,
    DiscoveryBlockAction, DiscoveryConfig, DiscoveryIngestOutcome, DiscoveryPublisher,
    DiscoveryReorgOutcome, DISCOVERY_RUNNING_HASH_DOMAIN,
};
pub use error::{DiscoveryError, PublisherError, RegistryError, StoreError};
pub use registry::{
    latest_tick_anchor_for_tip, target_anchor_height_for_tip, BlockAction, BlockState,
    FinalityRing, IngestBlockOutcome, PublishedRegistrySnapshot, PublishedTableMeta,
    RegistryConfig, RegistryMetrics, RegistryPublisher, ReorgOutcome, ReplayBlock,
    ReplayTickOutcome, StoredEntry, DATA_TABLES_CAPACITY_UPPER_BOUND,
};
pub use store::{
    CanonicalMapPayload, IronwoodPublicationStore, IronwoodStorePublishExt, PublicationRingState,
    RetainedPair, StoredDiscoveryEpoch, StoredDiscoveryPublication, StoredDiscoverySegment,
    StoredRegistryPublication, StoredRegistryTable,
};

#[cfg(feature = "chain")]
pub use chain_sync::{
    ingest_decoded_block, ingest_discovery_decoded_block, ingest_registry_decoded_block,
    ChainFuture, ChainSyncOutcome, IronwoodChainCoordinator, IronwoodChainSource,
};
#[cfg(feature = "chain")]
pub use service::{DiscoveryPublisherConfig, RegistryPublisherConfig};

#[cfg(test)]
mod tests;
