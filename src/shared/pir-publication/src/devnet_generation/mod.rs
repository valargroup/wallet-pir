//! Crash-safe devnet generation persistence, pre-reset snapshot verification,
//! and idempotent state reset across Wallet PIR products.
//!
//! This module contains no network I/O or async runtime. Callers supply a chain
//! anchor predicate when selecting pre-reset snapshots and drive the HTTP feed
//! from `pir-sync-manager::devnet_generation`.

mod reset;
mod snapshot;
mod state;
#[cfg(test)]
mod tests;

pub use reset::{GenerationCoordinator, ResetAction, ResetReport, ResetTarget, StartupAction};
pub use snapshot::{
    capture_snapshot, cleanup_stale_work_dirs, restore_snapshot_atomic, select_snapshot,
    verify_snapshot, wipe_directory_atomic, SnapshotCandidate, SnapshotFile, SnapshotManifest,
    SNAPSHOT_MANIFEST_FILE, SNAPSHOT_MANIFEST_SCHEMA,
};
pub use state::{
    random_attempt_id, validate_generation_id, GenerationPhase, GenerationState,
    DEVNET_GENERATION_FILE, DEVNET_GENERATION_SCHEMA,
};

use std::fmt;

/// Typed errors returned by devnet generation state and snapshot operations.
#[derive(Debug)]
pub enum DevnetGenerationError {
    Io(std::io::Error),
    Json(serde_json::Error),
    InvalidGeneration(String),
    InvalidSnapshot(String),
    InvalidState(String),
}

impl fmt::Display for DevnetGenerationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(err) => write!(f, "devnet generation I/O error: {err}"),
            Self::Json(err) => write!(f, "devnet generation JSON error: {err}"),
            Self::InvalidGeneration(msg) => write!(f, "invalid devnet generation ID: {msg}"),
            Self::InvalidSnapshot(msg) => write!(f, "invalid devnet snapshot: {msg}"),
            Self::InvalidState(msg) => write!(f, "invalid devnet generation state: {msg}"),
        }
    }
}

impl std::error::Error for DevnetGenerationError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(err) => Some(err),
            Self::Json(err) => Some(err),
            _ => None,
        }
    }
}

impl From<std::io::Error> for DevnetGenerationError {
    fn from(err: std::io::Error) -> Self {
        Self::Io(err)
    }
}

impl From<serde_json::Error> for DevnetGenerationError {
    fn from(err: serde_json::Error) -> Self {
        Self::Json(err)
    }
}
