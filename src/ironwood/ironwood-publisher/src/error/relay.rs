//! Error variants returned by [`crate::relay::BenefactorRelay`] and admission control.

use ironwood_shared::{ProtocolError, UriError};
use thiserror::Error;

/// Errors returned by [`crate::relay::BenefactorRelay`] and admission verification.
#[derive(Debug, Error)]
pub enum RelayError {
    /// Startup relay or admission-policy configuration failed validation.
    #[error("invalid relay configuration: {reason}")]
    InvalidConfig {
        /// Description of the invalid configuration parameter.
        reason: &'static str,
    },

    /// Supplied [`crate::relay::AdmissionProof`] variant is unsupported by the active policy.
    #[error("unsupported admission proof kind")]
    UnsupportedAdmissionProof,

    /// PoW challenge `relay_id`, `network`, `digest`, or `difficulty_bits` did not match context.
    #[error("PoW challenge context mismatch: {reason}")]
    ChallengeContextMismatch {
        /// Field that mismatched the expected context.
        reason: &'static str,
    },

    /// PoW challenge expired (`now_unix >= expires_unix`).
    #[error("PoW challenge expired (expires_unix={expires_unix}, now_unix={now_unix})")]
    ChallengeExpired {
        /// Exclusive challenge expiration timestamp (Unix seconds).
        expires_unix: u64,
        /// Current verification timestamp (Unix seconds).
        now_unix: u64,
    },

    /// Challenge `mac_hex` was malformed or failed constant-time HMAC-SHA256 verification.
    #[error("invalid PoW challenge MAC")]
    InvalidChallengeMac,

    /// Supplied PoW nonce produced fewer leading zero bits than required.
    #[error(
        "insufficient PoW work: got {actual_bits} leading zero bits, required {required_bits}"
    )]
    InsufficientPow {
        /// Minimum leading zero bits required by the challenge.
        required_bits: u32,
        /// Actual leading zero bits produced by the submitted nonce.
        actual_bits: u32,
    },

    /// Pending registration queue reached `queue_entries_max` (`HTTP 503`).
    #[error("relay queue is full (capacity {capacity_entries})")]
    QueueFull {
        /// Configured queue entry ceiling.
        capacity_entries: u32,
    },

    /// Submitted `ek` digest is already queued, in-flight, or confirmed on-chain (`HTTP 409`).
    #[error("key is already registered, in-flight, or queued")]
    DuplicateKey,

    /// Per-client sliding 1-hour submission limit was exceeded (`HTTP 429`).
    #[error("client hourly quota exceeded (limit={limit_per_hour}/hr, retry_after={retry_after_seconds}s)")]
    ClientQuotaExceeded {
        /// Configured submissions allowed per client per hour.
        limit_per_hour: u32,
        /// Seconds until the client's oldest submission ages out of the 1-hour window.
        retry_after_seconds: u64,
    },

    /// Operator's sliding 1-hour ZIP 317 fee ceiling would be exceeded (`HTTP 503`).
    #[error(
        "hourly fee budget exceeded (spent={spent_zat}, required={required_zat}, cap={cap_zat})"
    )]
    HourlyFeeCapExceeded {
        /// Zatoshis already spent in the sliding 1-hour window.
        spent_zat: u64,
        /// Zatoshis required for the attempted submission or batch flush.
        required_zat: u64,
        /// Configured hourly fee ceiling in zatoshis.
        cap_zat: u64,
    },

    /// Bundle violated the strict prohibition against mixing registrations with payments/discovery.
    #[error("invalid registration bundle: {reason}")]
    MixedRegistrationAndPayment {
        /// Reason the bundle was rejected.
        reason: &'static str,
    },

    /// Underlying `ironwood-shared` protocol error (e.g., FIPS 203 validation failure).
    #[error("protocol error: {0}")]
    Protocol(#[from] ProtocolError),

    /// Underlying Base64url / URI decoding error for `ek`.
    #[error("URI / key encoding error: {0}")]
    Uri(#[from] UriError),
}

impl RelayError {
    /// Maps a relay error to its canonical HTTP status code (`400`, `409`, `429`, `503`).
    pub fn http_status_code(&self) -> u16 {
        match self {
            Self::InvalidConfig { .. }
            | Self::UnsupportedAdmissionProof
            | Self::ChallengeContextMismatch { .. }
            | Self::ChallengeExpired { .. }
            | Self::InvalidChallengeMac
            | Self::InsufficientPow { .. }
            | Self::MixedRegistrationAndPayment { .. }
            | Self::Protocol(_)
            | Self::Uri(_) => 400,
            Self::DuplicateKey => 409,
            Self::ClientQuotaExceeded { .. } => 429,
            Self::QueueFull { .. } | Self::HourlyFeeCapExceeded { .. } => 503,
        }
    }

    #[cfg(feature = "chain")]
    /// Maps a relay error to the equivalent [`axum::http::StatusCode`].
    pub fn axum_status(&self) -> axum::http::StatusCode {
        axum::http::StatusCode::from_u16(self.http_status_code())
            .unwrap_or(axum::http::StatusCode::INTERNAL_SERVER_ERROR)
    }
}
