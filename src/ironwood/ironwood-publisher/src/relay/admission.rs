//! Stateless HMAC-SHA256 proof-of-work admission control and pluggable
//! [`AdmissionPolicy`] trait for `/relay/v1`.

use ironwood_shared::{
    KeyDigest, DIGEST_BYTES, POW_CHALLENGE_MAC_DOMAIN, POW_WORK_HASH_DOMAIN,
    RELAY_POW_CHALLENGE_SECONDS, RELAY_POW_DIFFICULTY_BITS_MIN,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::config::{HOUR_SECONDS, RELAY_LABEL_BYTES_MAX, RELAY_POW_DIFFICULTY_BITS_MAX};
use crate::error::RelayError;

/// Stateless PoW challenge issued by an open benefactor relay.
///
/// Bound via HMAC-SHA256 to `(relay_id, network, expires_unix, difficulty_bits, digest)`
/// so the relay stores zero per-challenge state before valid work is submitted.
#[derive(Clone, Eq, PartialEq, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PowChallenge {
    /// Operator relay identifier bound into the MAC.
    pub relay_id: String,
    /// Network identifier bound into the MAC (e.g. `"main"`, `"test"`, `"regtest"`).
    pub network: String,
    /// Exclusive Unix timestamp (seconds) after which this challenge is expired.
    pub expires_unix: u64,
    /// Required number of big-endian leading zero bits in the PoW work hash.
    pub difficulty_bits: u32,
    /// Network-scoped [`KeyDigest`] authorized by this challenge.
    pub digest: KeyDigest,
    /// 64-character lowercase hex HMAC-SHA256 authentication tag.
    pub mac_hex: String,
}

/// Pluggable admission credential accompanying a relay registration submission.
#[derive(Clone, Eq, PartialEq, Debug, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum AdmissionProof {
    /// Stateless proof-of-work solution (`>= 20` leading zero bits) for open public relays.
    Pow {
        /// Signed challenge previously issued by `GET /relay/v1/challenge`.
        challenge: PowChallenge,
        /// 64-bit nonce satisfying `leading_zero_bits(work_hash) >= difficulty_bits`.
        nonce: u64,
    },
    /// Opaque sponsorship token (e.g., RFC 9474 Blind RSA Privacy Pass) for private relays.
    BlindRsaToken {
        /// Raw serialized sponsorship token bytes.
        token_bytes: Vec<u8>,
    },
}

/// Read-only context supplied to an [`AdmissionPolicy`] when verifying a submission.
#[derive(Copy, Clone, Eq, PartialEq, Debug)]
pub struct AdmissionContext<'a> {
    /// Network-scoped [`KeyDigest`] of the submitted ML-KEM-768 encapsulation key.
    pub digest: &'a KeyDigest,
    /// Current Unix timestamp in seconds for challenge expiry checks.
    pub now_unix: u64,
}

/// Pluggable admission-control interface (stateless PoW, Blind RSA Privacy Pass, etc.).
pub trait AdmissionPolicy: Send + Sync {
    /// Verifies that `proof` authorizes queueing `context.digest` at `context.now_unix`.
    fn verify(
        &self,
        context: &AdmissionContext<'_>,
        proof: &AdmissionProof,
    ) -> Result<(), RelayError>;
}

/// Stateless HMAC-SHA256 PoW challenge issuer and verifier for open public relays.
#[derive(Clone, Eq, PartialEq, Debug)]
pub struct StatelessPowPolicy {
    secret_key: [u8; 32],
    relay_id: String,
    network: String,
    difficulty_bits: u32,
    challenge_ttl_seconds: u32,
}

impl StatelessPowPolicy {
    /// Constructs a production stateless PoW policy enforcing `difficulty_bits >= 20`,
    /// `challenge_ttl_seconds` in `1..=3600`, and printable ASCII labels (`1..=64` bytes).
    pub fn new(
        secret_key: [u8; 32],
        relay_id: impl Into<String>,
        network: impl Into<String>,
        difficulty_bits: u32,
        challenge_ttl_seconds: u32,
    ) -> Result<Self, RelayError> {
        let relay_id = relay_id.into();
        let network = network.into();
        validate_policy_label(&relay_id)?;
        validate_policy_label(&network)?;
        if !(RELAY_POW_DIFFICULTY_BITS_MIN..=RELAY_POW_DIFFICULTY_BITS_MAX)
            .contains(&difficulty_bits)
        {
            return Err(RelayError::InvalidConfig {
                reason: "difficulty_bits must be in 20..=256",
            });
        }
        if challenge_ttl_seconds == 0 || challenge_ttl_seconds > HOUR_SECONDS {
            return Err(RelayError::InvalidConfig {
                reason: "challenge_ttl_seconds must be in 1..=3600",
            });
        }
        Ok(Self {
            secret_key,
            relay_id,
            network,
            difficulty_bits,
            challenge_ttl_seconds,
        })
    }

    /// Constructs a stateless PoW policy using canonical defaults (`20` bits, `600 s` TTL).
    pub fn with_defaults(
        secret_key: [u8; 32],
        relay_id: impl Into<String>,
        network: impl Into<String>,
    ) -> Result<Self, RelayError> {
        Self::new(
            secret_key,
            relay_id,
            network,
            RELAY_POW_DIFFICULTY_BITS_MIN,
            RELAY_POW_CHALLENGE_SECONDS,
        )
    }

    /// Constructs a stateless PoW policy accepting lower difficulties (`1..=256` bits)
    /// for fast deterministic unit and HTTP integration tests.
    pub fn for_testing(
        secret_key: [u8; 32],
        relay_id: impl Into<String>,
        network: impl Into<String>,
        difficulty_bits: u32,
        challenge_ttl_seconds: u32,
    ) -> Result<Self, RelayError> {
        let relay_id = relay_id.into();
        let network = network.into();
        validate_policy_label(&relay_id)?;
        validate_policy_label(&network)?;
        if difficulty_bits == 0 || difficulty_bits > RELAY_POW_DIFFICULTY_BITS_MAX {
            return Err(RelayError::InvalidConfig {
                reason: "difficulty_bits must be in 1..=256",
            });
        }
        if challenge_ttl_seconds == 0 || challenge_ttl_seconds > HOUR_SECONDS {
            return Err(RelayError::InvalidConfig {
                reason: "challenge_ttl_seconds must be in 1..=3600",
            });
        }
        Ok(Self {
            secret_key,
            relay_id,
            network,
            difficulty_bits,
            challenge_ttl_seconds,
        })
    }

    /// Returns the relay identifier bound into issued challenges.
    #[inline]
    pub fn relay_id(&self) -> &str {
        &self.relay_id
    }

    /// Returns the Zcash network identifier bound into issued challenges.
    #[inline]
    pub fn network(&self) -> &str {
        &self.network
    }

    /// Returns the configured minimum PoW difficulty in leading zero bits.
    #[inline]
    pub fn difficulty_bits(&self) -> u32 {
        self.difficulty_bits
    }

    /// Issues a stateless HMAC-SHA256 PoW challenge for `digest` expiring at
    /// `now_unix + challenge_ttl_seconds`.
    pub fn issue_challenge(&self, digest: KeyDigest, now_unix: u64) -> PowChallenge {
        let expires_unix = now_unix.saturating_add(u64::from(self.challenge_ttl_seconds));
        let mac = self.compute_challenge_mac(expires_unix, self.difficulty_bits, &digest);
        PowChallenge {
            relay_id: self.relay_id.clone(),
            network: self.network.clone(),
            expires_unix,
            difficulty_bits: self.difficulty_bits,
            digest,
            mac_hex: hex::encode(mac),
        }
    }

    /// Verifies challenge context binding, expiry, constant-time HMAC-SHA256 authenticity,
    /// and leading-zero-bit proof-of-work for `nonce`.
    pub fn verify_pow(
        &self,
        context: &AdmissionContext<'_>,
        challenge: &PowChallenge,
        nonce: u64,
    ) -> Result<(), RelayError> {
        if challenge.relay_id != self.relay_id {
            return Err(RelayError::ChallengeContextMismatch {
                reason: "relay_id mismatch",
            });
        }
        if challenge.network != self.network {
            return Err(RelayError::ChallengeContextMismatch {
                reason: "network mismatch",
            });
        }
        if challenge.digest != *context.digest {
            return Err(RelayError::ChallengeContextMismatch {
                reason: "digest mismatch",
            });
        }
        if challenge.difficulty_bits < self.difficulty_bits
            || challenge.difficulty_bits > RELAY_POW_DIFFICULTY_BITS_MAX
        {
            return Err(RelayError::ChallengeContextMismatch {
                reason: "difficulty_bits below policy minimum",
            });
        }
        if context.now_unix >= challenge.expires_unix {
            return Err(RelayError::ChallengeExpired {
                expires_unix: challenge.expires_unix,
                now_unix: context.now_unix,
            });
        }

        let provided_mac = decode_lowercase_hex_32(&challenge.mac_hex)?;
        let expected_mac = self.compute_challenge_mac(
            challenge.expires_unix,
            challenge.difficulty_bits,
            &challenge.digest,
        );
        if !constant_time_eq_32(&expected_mac, &provided_mac) {
            return Err(RelayError::InvalidChallengeMac);
        }

        let work_hash = compute_pow_work_hash(&provided_mac, &challenge.digest, nonce);
        let actual_bits = leading_zero_bits(&work_hash);
        if actual_bits < challenge.difficulty_bits {
            return Err(RelayError::InsufficientPow {
                required_bits: challenge.difficulty_bits,
                actual_bits,
            });
        }
        Ok(())
    }

    fn compute_challenge_mac(
        &self,
        expires_unix: u64,
        difficulty_bits: u32,
        digest: &KeyDigest,
    ) -> [u8; 32] {
        let mut msg = Vec::with_capacity(
            POW_CHALLENGE_MAC_DOMAIN.len() + 4 + self.relay_id.len() + 4 + self.network.len() + 44,
        );
        msg.extend_from_slice(POW_CHALLENGE_MAC_DOMAIN);
        msg.extend_from_slice(&(self.relay_id.len() as u32).to_le_bytes());
        msg.extend_from_slice(self.relay_id.as_bytes());
        msg.extend_from_slice(&(self.network.len() as u32).to_le_bytes());
        msg.extend_from_slice(self.network.as_bytes());
        msg.extend_from_slice(&expires_unix.to_le_bytes());
        msg.extend_from_slice(&difficulty_bits.to_le_bytes());
        msg.extend_from_slice(digest.as_bytes());
        hmac_sha256(&self.secret_key, &msg)
    }
}

impl AdmissionPolicy for StatelessPowPolicy {
    fn verify(
        &self,
        context: &AdmissionContext<'_>,
        proof: &AdmissionProof,
    ) -> Result<(), RelayError> {
        match proof {
            AdmissionProof::Pow { challenge, nonce } => self.verify_pow(context, challenge, *nonce),
            AdmissionProof::BlindRsaToken { .. } => Err(RelayError::UnsupportedAdmissionProof),
        }
    }
}

/// Computes the domain-separated SHA-256 PoW work hash for `(mac_bytes, digest, nonce)`.
pub fn compute_pow_work_hash(mac_bytes: &[u8; 32], digest: &KeyDigest, nonce: u64) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(POW_WORK_HASH_DOMAIN);
    hasher.update(mac_bytes);
    hasher.update(digest.as_bytes());
    hasher.update(nonce.to_le_bytes());
    hasher.finalize().into()
}

/// Counts big-endian leading zero bits (`0..=256`) in a 32-byte SHA-256 digest.
pub fn leading_zero_bits(hash: &[u8; 32]) -> u32 {
    let mut total = 0u32;
    for &byte in hash {
        total += byte.leading_zeros();
        if byte != 0 {
            break;
        }
    }
    total
}

/// Bounded client-side PoW solver searching `0..max_iterations` for a valid nonce.
///
/// Returns `None` if `challenge.mac_hex` is malformed or no solution is found within the budget.
pub fn solve_pow_challenge(challenge: &PowChallenge, max_iterations: u64) -> Option<u64> {
    let mac_bytes = decode_lowercase_hex_32(&challenge.mac_hex).ok()?;
    for nonce in 0..max_iterations {
        let work_hash = compute_pow_work_hash(&mac_bytes, &challenge.digest, nonce);
        if leading_zero_bits(&work_hash) >= challenge.difficulty_bits {
            return Some(nonce);
        }
    }
    None
}

fn hmac_sha256(key: &[u8; 32], message: &[u8]) -> [u8; 32] {
    let mut ipad = [0x36u8; 64];
    let mut opad = [0x5cu8; 64];
    for (idx, &b) in key.iter().enumerate() {
        ipad[idx] ^= b;
        opad[idx] ^= b;
    }
    let mut inner = Sha256::new();
    inner.update(ipad);
    inner.update(message);
    let inner_hash = inner.finalize();

    let mut outer = Sha256::new();
    outer.update(opad);
    outer.update(inner_hash);
    outer.finalize().into()
}

fn validate_policy_label(label: &str) -> Result<(), RelayError> {
    if label.is_empty() || label.len() > RELAY_LABEL_BYTES_MAX {
        return Err(RelayError::InvalidConfig {
            reason: "relay_id and network must be 1..=64 ASCII bytes",
        });
    }
    if !label.bytes().all(|b| (0x21..=0x7e).contains(&b)) {
        return Err(RelayError::InvalidConfig {
            reason: "relay_id and network must contain printable non-whitespace ASCII",
        });
    }
    Ok(())
}

fn decode_lowercase_hex_32(input: &str) -> Result<[u8; 32], RelayError> {
    if input.len() != (DIGEST_BYTES as usize) * 2
        || !input
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return Err(RelayError::InvalidChallengeMac);
    }
    let mut out = [0u8; 32];
    hex::decode_to_slice(input, &mut out).map_err(|_| RelayError::InvalidChallengeMac)?;
    Ok(out)
}

fn constant_time_eq_32(left: &[u8; 32], right: &[u8; 32]) -> bool {
    let mut diff = 0u8;
    for i in 0..32 {
        diff |= left[i] ^ right[i];
    }
    diff == 0
}
