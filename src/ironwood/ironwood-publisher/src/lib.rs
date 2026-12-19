//! Ironwood ML-KEM PKI Registry publisher, Payment Discovery PIR publisher,
//! atomic publication store, and Benefactor Relay intake library.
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
pub mod relay;
#[cfg(feature = "chain")]
pub mod service;
pub mod store;

/// Alias for [`store`] matching `wallet-pir`'s publication module convention.
pub use store as publication;

pub use discovery::{
    discovery_running_hash_initial, discovery_running_hash_update, BuiltDiscoverySpan,
    DiscoveryConfig, DiscoveryIngestOutcome, DiscoveryPublisher, DiscoveryReorgOutcome,
    DISCOVERY_RUNNING_HASH_DOMAIN,
};
pub use error::{DiscoveryError, PublisherError, RegistryError, RelayError, StoreError};
pub use registry::{
    latest_tick_anchor_for_tip, target_anchor_height_for_tip, BlockAction, BlockState,
    FinalityRing, IngestBlockOutcome, PublishedRegistrySnapshot, PublishedTableMeta,
    RegistryConfig, RegistryMetrics, RegistryPublisher, ReorgOutcome, ReplayBlock,
    ReplayTickOutcome, StoredEntry, DATA_TABLES_CAPACITY_UPPER_BOUND,
};
pub use relay::{
    compute_pow_work_hash, derive_salted_client_id, leading_zero_bits, plan_registration_bundle,
    solve_pow_challenge, validate_registration_bundle_actions, AdmissionContext, AdmissionPolicy,
    AdmissionProof, BenefactorRelay, BroadcastBatchStatus, ChainDuplicateChecker, ChallengeQuery,
    ClientId, FixedRelayClock, FundingNoteState, HttpErrorResponse, HttpSubmitRequest,
    HttpSubmitResponse, InMemoryDuplicateChecker, PowChallenge, RegistrationBundlePlan, RelayClock,
    RelayConfig, ReorgRecoveryOutcome, StatelessPowPolicy, SubmitReceipt, SystemRelayClock,
    TrackedBroadcastBatch, CLIENT_ID_HEADER_NAME, HOUR_SECONDS,
    RELAY_DEFAULT_QUEUE_LIFETIME_SECONDS, RELAY_LABEL_BYTES_MAX, RELAY_POW_DIFFICULTY_BITS_MAX,
};
pub use store::{
    CanonicalMapPayload, IronwoodPublicationStore, PublicationRingState, RetainedPair,
    StoredDiscoveryEpoch, StoredDiscoveryPublication, StoredRegistryPublication,
    StoredRegistryTable,
};

#[cfg(feature = "chain")]
pub use chain_sync::{
    ingest_decoded_block, ingest_discovery_decoded_block, ingest_registry_decoded_block,
    ChainFuture, ChainSyncOutcome, IronwoodChainCoordinator, IronwoodChainSource,
};
#[cfg(feature = "chain")]
pub use service::IronwoodPublisherConfig;

#[cfg(test)]
mod tests;
