//! Benefactor relay operational constants, configuration, client identities,
//! duplicate-checking trait, and submission receipt.

use std::collections::HashSet;

use ironwood_shared::{
    KeyDigest, BUNDLE_REGISTRATION_ACTIONS_MAX, HTTP_CLIENT_ID_DOMAIN, RELAY_BATCH_ENTRIES_MAX,
    RELAY_BATCH_ENTRIES_MIN, RELAY_CLIENT_SUBMISSIONS_PER_HOUR, RELAY_HOLD_SECONDS_MAX,
    RELAY_HOURLY_FEE_ZAT_MAX, RELAY_QUEUE_ENTRIES_MAX, SOLO_REGISTRATION_FEE_ZAT,
};
use sha2::{Digest, Sha256};

use crate::error::RelayError;
use crate::registry::RegistryPublisher;

/// Number of seconds in one sliding rate-limit and fee-budget hour.
pub const HOUR_SECONDS: u32 = 3_600;
/// Maximum possible leading zero bits in a SHA-256 PoW digest.
pub const RELAY_POW_DIFFICULTY_BITS_MAX: u32 = 256;
/// Maximum byte length of a `relay_id` or `network` label in PoW challenges.
pub const RELAY_LABEL_BYTES_MAX: usize = 64;
/// Default queue lifetime (1 hour) for re-enqueuing keys orphaned by a chain reorg (P5).
pub const RELAY_DEFAULT_QUEUE_LIFETIME_SECONDS: u32 = 3_600;
/// HTTP header carrying the caller identifier salted into [`ClientId`] for rate limiting.
pub const CLIENT_ID_HEADER_NAME: &str = "x-relay-client-id";

/// Opaque 32-byte salted client identity used exclusively for sliding hourly rate limiting.
#[derive(Copy, Clone, Eq, PartialEq, Hash, Debug)]
pub struct ClientId([u8; 32]);

impl ClientId {
    /// Wraps a 32-byte salted client identifier.
    #[inline]
    pub const fn from_bytes(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }

    /// Returns the underlying 32-byte salted client identifier.
    #[inline]
    pub const fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }
}

/// Derives a domain-separated salted [`ClientId`] from a per-instance 32-byte salt
/// and an arbitrary caller identifier string.
pub fn derive_salted_client_id(salt: &[u8; 32], raw_client: &str) -> ClientId {
    let mut hasher = Sha256::new();
    hasher.update(HTTP_CLIENT_ID_DOMAIN);
    hasher.update(salt);
    hasher.update(raw_client.as_bytes());
    ClientId(hasher.finalize().into())
}

/// Interface for checking whether an encapsulation key is already confirmed on-chain
/// or pending in the mempool.
pub trait ChainDuplicateChecker: Send + Sync {
    /// Returns `true` iff `digest` is already confirmed on-chain or pending in the mempool.
    fn is_known_digest(&self, digest: &KeyDigest) -> bool;
}

/// In-memory duplicate checker suitable for unit tests and lightweight mempool mirrors.
#[derive(Clone, Debug, Default)]
pub struct InMemoryDuplicateChecker {
    digests: HashSet<KeyDigest>,
}

impl InMemoryDuplicateChecker {
    /// Creates an empty in-memory duplicate checker.
    pub fn new() -> Self {
        Self::default()
    }

    /// Inserts a known on-chain or mempool digest; returns `true` if newly inserted.
    pub fn insert(&mut self, digest: KeyDigest) -> bool {
        self.digests.insert(digest)
    }

    /// Removes a digest (e.g., when orphaned by a reorg); returns `true` if present.
    pub fn remove(&mut self, digest: &KeyDigest) -> bool {
        self.digests.remove(digest)
    }

    /// Returns the number of tracked known digests.
    pub fn len(&self) -> usize {
        self.digests.len()
    }

    /// Returns `true` iff no digests are currently tracked.
    pub fn is_empty(&self) -> bool {
        self.digests.is_empty()
    }
}

impl ChainDuplicateChecker for InMemoryDuplicateChecker {
    fn is_known_digest(&self, digest: &KeyDigest) -> bool {
        self.digests.contains(digest)
    }
}

impl ChainDuplicateChecker for RegistryPublisher {
    fn is_known_digest(&self, digest: &KeyDigest) -> bool {
        self.contains_digest(digest)
    }
}

/// Static configuration parameters for [`crate::relay::BenefactorRelay`].
#[derive(Copy, Clone, Eq, PartialEq, Debug)]
pub struct RelayConfig {
    /// 32-byte genesis block hash in protocol byte order scoping key digests.
    pub genesis_hash: [u8; 32],
    /// Maximum number of pending keys held in the relay queue (`1..=1,024`).
    pub queue_entries_max: u32,
    /// Minimum batch size flushed immediately by `try_flush_min_batch` (`1..=batch_entries_max`).
    pub batch_entries_min: u32,
    /// Maximum `ZKR1` actions per NU9 registration bundle (`1..=8`).
    pub batch_entries_max: u32,
    /// Maximum hold time in seconds before flushing a partial batch (`1..=3,600`).
    pub hold_seconds_max: u32,
    /// Maximum lifetime in seconds for re-enqueuing orphaned keys after a reorg (`>= hold_seconds_max`).
    pub queue_lifetime_seconds: u32,
    /// Maximum accepted submissions per [`ClientId`] within a sliding 1-hour window.
    pub client_submissions_per_hour: u32,
    /// Maximum operator ZIP 317 fee spend in zatoshis within a sliding 1-hour window.
    pub hourly_fee_zat_max: u64,
}

impl RelayConfig {
    /// Constructs a [`RelayConfig`] initialized to canonical operational defaults.
    pub fn with_defaults(genesis_hash: [u8; 32]) -> Self {
        Self {
            genesis_hash,
            queue_entries_max: RELAY_QUEUE_ENTRIES_MAX,
            batch_entries_min: RELAY_BATCH_ENTRIES_MIN,
            batch_entries_max: RELAY_BATCH_ENTRIES_MAX,
            hold_seconds_max: RELAY_HOLD_SECONDS_MAX,
            queue_lifetime_seconds: RELAY_DEFAULT_QUEUE_LIFETIME_SECONDS,
            client_submissions_per_hour: RELAY_CLIENT_SUBMISSIONS_PER_HOUR,
            hourly_fee_zat_max: RELAY_HOURLY_FEE_ZAT_MAX,
        }
    }

    /// Validates all queue, batch, timing, quota, and ZIP 317 fee-budget bounds.
    ///
    /// Fails with [`RelayError::InvalidConfig`] on any out-of-range parameter.
    pub fn validate(&self) -> Result<(), RelayError> {
        if self.queue_entries_max == 0 || self.queue_entries_max > RELAY_QUEUE_ENTRIES_MAX {
            return Err(RelayError::InvalidConfig {
                reason: "queue_entries_max must be in 1..=RELAY_QUEUE_ENTRIES_MAX",
            });
        }
        if self.batch_entries_min == 0
            || self.batch_entries_min > self.batch_entries_max
            || self.batch_entries_max > BUNDLE_REGISTRATION_ACTIONS_MAX
        {
            return Err(RelayError::InvalidConfig {
                reason: "batch bounds must satisfy 1 <= min <= max <= 8",
            });
        }
        if self.hold_seconds_max == 0 || self.hold_seconds_max > HOUR_SECONDS {
            return Err(RelayError::InvalidConfig {
                reason: "hold_seconds_max must be in 1..=3600",
            });
        }
        if self.queue_lifetime_seconds < self.hold_seconds_max {
            return Err(RelayError::InvalidConfig {
                reason: "queue_lifetime_seconds must be >= hold_seconds_max",
            });
        }
        if self.client_submissions_per_hour == 0 {
            return Err(RelayError::InvalidConfig {
                reason: "client_submissions_per_hour must be >= 1",
            });
        }
        if self.hourly_fee_zat_max < SOLO_REGISTRATION_FEE_ZAT {
            return Err(RelayError::InvalidConfig {
                reason: "hourly_fee_zat_max must cover at least one solo registration fee",
            });
        }
        Ok(())
    }
}

/// Non-authoritative receipt returned when the relay accepts and queues a validated key.
#[derive(Copy, Clone, Eq, PartialEq, Debug)]
pub struct SubmitReceipt {
    /// Network-scoped [`KeyDigest`] of the queued encapsulation key.
    pub digest: KeyDigest,
    /// Total pending keys currently queued for batch broadcast.
    pub queued_entries_count: u32,
    /// Maximum hold time in seconds before a partial batch flushes.
    pub hold_seconds_max: u32,
}
