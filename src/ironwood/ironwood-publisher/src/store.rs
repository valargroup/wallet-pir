//! Atomic Ironwood publication store built on `wallet-pir`'s `pir-publication`
//! content-addressed object store (`PublishedObjectStore`) and durable JSON
//! record replacement (`pir_publication::records::persist`).
//!
//! This facade exposes the durable manifest types and [`IronwoodPublicationStore`]
//! while cleanly separating low-level content-addressed object storage, reload
//! verification, and PKI/Discovery publication workflows into private child modules.

mod gc;
mod manifest;
mod objects;
mod reload;

pub use manifest::{
    CanonicalMapPayload, PublicationRingState, RetainedPair, StoredDiscoveryEpoch,
    StoredDiscoveryPublication, StoredRegistryPublication, StoredRegistryTable,
};
pub use reload::IronwoodPublicationStore;
