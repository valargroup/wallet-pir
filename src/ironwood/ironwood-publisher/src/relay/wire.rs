//! HTTP wire DTOs and clock abstractions shared between the relay engine and
//! query-server HTTP intake routes (`/relay/v1/{challenge,submit}`).

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use ironwood_shared::KeyDigest;
use serde::{Deserialize, Serialize};

use super::admission::PowChallenge;

/// Time source abstraction enabling deterministic clock control in tests and simulations.
pub trait RelayClock: Send + Sync {
    /// Returns the current Unix timestamp in seconds.
    fn now_unix(&self) -> u64;
}

/// Production wall-clock implementation backed by [`SystemTime::now`].
#[derive(Copy, Clone, Debug, Default)]
pub struct SystemRelayClock;

impl RelayClock for SystemRelayClock {
    fn now_unix(&self) -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0)
    }
}

/// Deterministic atomic clock for unit tests and simulations.
#[derive(Debug)]
pub struct FixedRelayClock {
    now_unix: AtomicU64,
}

impl FixedRelayClock {
    /// Creates a deterministic clock initialized to `initial_unix` seconds.
    pub fn new(initial_unix: u64) -> Self {
        Self {
            now_unix: AtomicU64::new(initial_unix),
        }
    }

    /// Sets the clock explicitly to `next_unix` seconds.
    pub fn set_unix(&self, next_unix: u64) {
        self.now_unix.store(next_unix, Ordering::SeqCst);
    }

    /// Advances the clock by `delta_seconds` and returns the resulting timestamp.
    pub fn advance(&self, delta_seconds: u64) -> u64 {
        self.now_unix
            .fetch_add(delta_seconds, Ordering::SeqCst)
            .saturating_add(delta_seconds)
    }
}

impl RelayClock for FixedRelayClock {
    fn now_unix(&self) -> u64 {
        self.now_unix.load(Ordering::SeqCst)
    }
}

/// Query parameters for `GET /relay/v1/challenge`.
#[derive(Clone, Eq, PartialEq, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ChallengeQuery {
    /// 64-character lowercase hex network-scoped [`KeyDigest`].
    pub digest: String,
}

/// Strictly bounded submission body for `POST /relay/v1/submit`.
///
/// `#[serde(deny_unknown_fields)]` guarantees that any accidental inclusion of
/// Ironwood receivers, decapsulation keys, or funds is rejected fail-closed.
#[derive(Clone, Eq, PartialEq, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HttpSubmitRequest {
    /// Unpadded Base64url-encoded ML-KEM-768 encapsulation key (`1,579` chars).
    pub ek: String,
    /// Previously issued stateless [`PowChallenge`] for `ek`'s digest.
    pub challenge: PowChallenge,
    /// Proof-of-work nonce satisfying `challenge.difficulty_bits`.
    pub nonce: u64,
}

/// JSON body returned with `HTTP 202 Accepted` when a key is queued for broadcast.
#[derive(Clone, Eq, PartialEq, Debug, Serialize, Deserialize)]
pub struct HttpSubmitResponse {
    /// Non-authoritative queue status string (`"queued"`).
    pub status: String,
    /// Network-scoped [`KeyDigest`] of the queued encapsulation key.
    pub digest: KeyDigest,
    /// Total pending keys currently queued for batch broadcast.
    pub queued_entries_count: u32,
    /// Maximum hold time in seconds before a partial batch flushes.
    pub hold_seconds_max: u32,
}

/// Structured JSON error response returned on `/relay/v1` intake rejection.
#[derive(Clone, Eq, PartialEq, Debug, Serialize, Deserialize)]
pub struct HttpErrorResponse {
    /// Human-readable description of the admission or intake rejection.
    pub error: String,
}
