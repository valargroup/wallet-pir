//! Atomic Ironwood publication store built on `wallet-pir`'s `pir-publication`
//! content-addressed object store (`PublishedObjectStore`) and durable JSON
//! record replacement (`pir_publication::records::persist`).
//!
//! Lives behind the optional `store` feature on `ironwood-shared` so
//! `pir-query-server` can open and serve durable publications without depending
//! on `ironwood-publisher` or `zakura-server-chain`.

mod error;
mod manifest;
mod objects;
mod publish;
mod reload;

pub use error::StoreError;
pub use manifest::{
    CanonicalMapPayload, PublicationRingState, RetainedPair, StoredDiscoveryEpoch,
    StoredDiscoveryPublication, StoredDiscoverySegment, StoredRegistryPublication,
    StoredRegistryTable, DISCOVERY_DISTRIBUTION_PREFIX, REGISTRY_DISTRIBUTION_PREFIX,
};
pub use publish::{
    DiscoveryPublishInput, DiscoverySpanInput, DiscoverySpanPublish, RegistryPublishInput,
    RegistryTableInput,
};
pub use reload::{DiscoveryPrepJob, IronwoodPublicationStore, RegistryPrepJob};
