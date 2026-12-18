//! Error variants returned by [`crate::store::IronwoodPublicationStore`] and
//! the unified [`PublisherError`] facade.

use ironwood_shared::{PirError, ProtocolError};
use thiserror::Error;

use super::discovery::DiscoveryError;
use super::registry::RegistryError;
use super::relay::RelayError;

/// Errors returned by [`crate::store::IronwoodPublicationStore`].
#[derive(Debug, Error)]
pub enum StoreError {
    /// Filesystem or object-store I/O failure.
    #[error("I/O error in publication store: {0}")]
    Io(#[from] std::io::Error),

    /// JSON serialization or deserialization failure on `state.json`.
    #[error("JSON serialization/deserialization error in publication store: {0}")]
    Json(#[from] serde_json::Error),

    /// Durable atomic record replacement via `pir_publication::records::persist` failed.
    #[error("durable record persistence failed: {0}")]
    RecordPersist(String),

    /// Retained artifact length, digest, domain, or finality-immutability check failed.
    #[error("publication integrity error: {reason}")]
    Integrity {
        /// Description of the integrity violation.
        reason: String,
    },

    /// Requested content-addressed object is missing or no longer retained in `[active, previous]`.
    #[error("publication object {sha256} is missing or not retained")]
    ObjectNotFound {
        /// Hex SHA-256 object name that could not be opened.
        sha256: String,
    },

    /// Publication was refused because the source state engine is still catching up (`HTTP 503`).
    #[error("service is catching up and cannot publish")]
    CatchingUp,

    /// Underlying `ironwood-shared` protocol error.
    #[error("protocol error: {0}")]
    Protocol(#[from] ProtocolError),

    /// Underlying PIR table preparation error.
    #[error("PIR preparation error: {0}")]
    Pir(#[from] PirError),

    /// Underlying PKI Registry error.
    #[error("registry error: {0}")]
    Registry(#[from] RegistryError),

    /// Underlying Payment Discovery error.
    #[error("discovery error: {0}")]
    Discovery(#[from] DiscoveryError),
}

/// Top-level error uniting all Ironwood publisher subsystems.
#[derive(Debug, Error)]
pub enum PublisherError {
    /// Error from the PKI Registry engine.
    #[error("registry error: {0}")]
    Registry(#[from] RegistryError),

    /// Error from the Payment Discovery engine.
    #[error("discovery error: {0}")]
    Discovery(#[from] DiscoveryError),

    /// Error from the Benefactor Relay engine.
    #[error("relay error: {0}")]
    Relay(#[from] RelayError),

    /// Error from the durable publication store.
    #[error("publication store error: {0}")]
    Store(#[from] StoreError),

    /// Underlying `ironwood-shared` protocol error.
    #[error("protocol error: {0}")]
    Protocol(#[from] ProtocolError),

    /// Underlying PIR engine error.
    #[error("PIR error: {0}")]
    Pir(#[from] PirError),

    /// Chain synchronization, fork reconciliation, or block continuity error.
    #[error("chain synchronization error: {0}")]
    ChainSync(String),

    #[cfg(feature = "chain")]
    /// Error returned by `zakura-server-chain` node RPC / opaque payload decoding.
    #[error("node chain reader error: {0}")]
    Node(#[from] zakura_server_chain::NodeError),

    /// General I/O error.
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
}
