//! Devnet generation-ID monitoring and fail-closed serving gate.
//!
//! Mirrors Recovery Witness (`tools/deploy/recovery-devnet/controller.py`)
//! semantics against the devnet status API (`GET /api/status`, reading
//! `network.generation`, `network.synced`, `network.updated`, `network.height`,
//! `network.tip`, and optional `network.schedule["NU6.3"]`) as well as
//! `split-chain-rpc`'s `GET /generation` summary.

mod feed;
mod gate;
#[cfg(test)]
mod tests;

pub use feed::{
    ChainVerifier, DevnetGenerationConfig, FeedError, GenerationFeedClient, GenerationObservation,
    NoChainVerifier, DEFAULT_GRACE_SECONDS, DEFAULT_POLL_SECONDS, MAX_STATUS_BYTES,
};
pub use gate::{GateSnapshot, GenerationGate};
pub use pir_publication::devnet_generation::{
    capture_snapshot, select_snapshot, validate_generation_id, DevnetGenerationError,
    GenerationCoordinator, GenerationPhase, GenerationState, ResetAction, ResetReport, ResetTarget,
    SnapshotCandidate, SnapshotManifest, StartupAction,
};
