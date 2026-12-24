//! Re-exported [`StoreError`] from `ironwood-shared` and the unified
//! [`PublisherError`] facade.

pub use ironwood_shared::store::StoreError;
use ironwood_shared::{PirError, ProtocolError};
use thiserror::Error;

use super::discovery::DiscoveryError;
use super::registry::RegistryError;

/// Top-level error uniting all Ironwood publisher subsystems.
#[derive(Debug, Error)]
pub enum PublisherError {
    /// Error from the PKI Registry engine.
    #[error("registry error: {0}")]
    Registry(#[from] RegistryError),

    /// Error from the Payment Discovery engine.
    #[error("discovery error: {0}")]
    Discovery(#[from] DiscoveryError),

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
