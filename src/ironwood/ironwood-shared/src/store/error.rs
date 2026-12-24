//! Error variants returned by [`crate::store::IronwoodPublicationStore`].

use thiserror::Error;

use crate::error::{PirError, ProtocolError};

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
}
