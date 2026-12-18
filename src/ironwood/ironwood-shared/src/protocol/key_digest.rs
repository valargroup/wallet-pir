//! Canonical 32-byte lowercase hex encoding, SHA-256 commitment primitives,
//! FIPS 203 §7.2 ML-KEM-1024 modulus validation, and core identity types
//! ([`KeyDigest`], [`EncapsulationKey`], [`SessionId`]).

use std::fmt;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::constants::{
    DIGEST_BYTES, KEY_BYTES, KEY_DIGEST_DOMAIN, ML_KEM_1024_POLY_BYTES, ML_KEM_MODULUS_Q,
    PROTOCOL_ID, RUNNING_HASH_DOMAIN, SESSION_ID_DOMAIN,
};
use crate::error::ProtocolError;

/// Canonical 64-character lowercase hexadecimal serde helper for `[u8; 32]`.
pub mod hex32 {
    use serde::{de, Deserializer, Serializer};

    use crate::error::ProtocolError;
    use crate::protocol::DIGEST_BYTES;

    /// Encodes a 32-byte digest into a canonical 64-character lowercase hex string.
    pub fn encode_hex32(bytes: &[u8; 32]) -> String {
        hex::encode(bytes)
    }

    /// Decodes a canonical 64-character lowercase hex string into a 32-byte array.
    ///
    /// Rejects non-64-character inputs and uppercase hex characters so JSON and URL
    /// representations remain strictly canonical.
    pub fn decode_hex32(input: &str, context: &'static str) -> Result<[u8; 32], ProtocolError> {
        if input.len() != (DIGEST_BYTES as usize) * 2 {
            return Err(ProtocolError::InvalidHex { context });
        }
        if !input
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        {
            return Err(ProtocolError::InvalidHex { context });
        }
        let mut output = [0u8; 32];
        hex::decode_to_slice(input, &mut output)
            .map_err(|_| ProtocolError::InvalidHex { context })?;
        Ok(output)
    }

    /// Serde serializer writing `[u8; 32]` as canonical lowercase hex.
    pub fn serialize<S>(bytes: &[u8; 32], serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(&encode_hex32(bytes))
    }

    /// Serde deserializer reading canonical lowercase hex into `[u8; 32]`.
    pub fn deserialize<'de, D>(deserializer: D) -> Result<[u8; 32], D::Error>
    where
        D: Deserializer<'de>,
    {
        struct Hex32Visitor;

        impl de::Visitor<'_> for Hex32Visitor {
            type Value = [u8; 32];

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("a 64-character lowercase hexadecimal string")
            }

            fn visit_str<E>(self, value: &str) -> Result<Self::Value, E>
            where
                E: de::Error,
            {
                decode_hex32(value, "hex32").map_err(E::custom)
            }
        }

        deserializer.deserialize_str(Hex32Visitor)
    }
}

/// Computes SHA-256 over an arbitrary byte slice.
pub fn sha256_bytes(data: &[u8]) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(data);
    hasher.finalize().into()
}

/// Returns the genesis `running_hash` before any keys have been ingested (32 zero bytes).
#[inline]
pub fn running_hash_initial() -> [u8; 32] {
    [0u8; 32]
}

/// Advances the sequential registry `running_hash` by one newly accepted [`KeyDigest`]:
/// `SHA-256("zcash/ironwood/registry/v1/hash\0" || prev || digest)`.
pub fn running_hash_update(prev: &[u8; 32], digest: &KeyDigest) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(RUNNING_HASH_DOMAIN);
    hasher.update(prev);
    hasher.update(digest.as_bytes());
    hasher.finalize().into()
}

/// Validates an ML-KEM-1024 encapsulation key against FIPS 203 §7.2 (modulus check).
///
/// The first 1,536 bytes encode 1,024 little-endian 12-bit polynomial coefficients (`t_hat`),
/// packed two coefficients per 3 bytes; every coefficient MUST be strictly less than `q = 3,329`.
/// The trailing 32 bytes (`1,536..1,568`) are the unconstrained public seed `rho`.
///
/// Fails closed with [`ProtocolError::InvalidMlKemModulus`] on the first out-of-range
/// coefficient.
pub fn validate_fips203_ek_bytes(bytes: &[u8; KEY_BYTES as usize]) -> Result<(), ProtocolError> {
    let chunks_count = ML_KEM_1024_POLY_BYTES / 3;
    for chunk_index in 0..chunks_count {
        let offset = (chunk_index * 3) as usize;
        let b0 = bytes[offset];
        let b1 = bytes[offset + 1];
        let b2 = bytes[offset + 2];

        let c0 = u16::from(b0) | (u16::from(b1 & 0x0f) << 8);
        let c1 = u16::from(b1 >> 4) | (u16::from(b2) << 4);

        if c0 >= ML_KEM_MODULUS_Q {
            return Err(ProtocolError::InvalidMlKemModulus {
                coeff_index: chunk_index * 2,
                coeff_value: c0,
            });
        }
        if c1 >= ML_KEM_MODULUS_Q {
            return Err(ProtocolError::InvalidMlKemModulus {
                coeff_index: chunk_index * 2 + 1,
                coeff_value: c1,
            });
        }
    }
    Ok(())
}

/// Returns `true` iff `bytes` satisfies the FIPS 203 §7.2 ML-KEM-1024 modulus check.
#[inline]
pub fn is_valid_fips203_ek_bytes(bytes: &[u8; KEY_BYTES as usize]) -> bool {
    validate_fips203_ek_bytes(bytes).is_ok()
}

/// Network-separated 32-byte SHA-256 commitment to a validated ML-KEM-1024 encapsulation key.
#[derive(Copy, Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct KeyDigest(#[serde(with = "hex32")] [u8; 32]);

impl KeyDigest {
    /// Wraps raw 32-byte digest bytes without rehashing.
    #[inline]
    pub const fn from_bytes(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }

    /// Parses a [`KeyDigest`] from an untrusted byte slice of exact length 32.
    pub fn from_slice(slice: &[u8]) -> Result<Self, ProtocolError> {
        let bytes: [u8; 32] = slice.try_into().map_err(|_| ProtocolError::InvalidLength {
            context: "KeyDigest",
            expected_bytes: DIGEST_BYTES,
            actual_bytes: slice.len() as u64,
        })?;
        Ok(Self(bytes))
    }

    /// Computes `SHA-256("zcash/ironwood/registry/v1/ek\0" || genesis_hash || ek)`.
    pub fn compute(genesis_hash: &[u8; 32], ek: &EncapsulationKey) -> Self {
        Self::compute_unchecked(genesis_hash, ek.as_bytes())
    }

    /// Validates `ek_bytes` against FIPS 203 §7.2 and computes its network-separated [`KeyDigest`].
    pub fn compute_validated(
        genesis_hash: &[u8; 32],
        ek_bytes: &[u8; KEY_BYTES as usize],
    ) -> Result<Self, ProtocolError> {
        validate_fips203_ek_bytes(ek_bytes)?;
        Ok(Self::compute_unchecked(genesis_hash, ek_bytes))
    }

    pub(super) fn compute_unchecked(
        genesis_hash: &[u8; 32],
        ek_bytes: &[u8; KEY_BYTES as usize],
    ) -> Self {
        let mut hasher = Sha256::new();
        hasher.update(KEY_DIGEST_DOMAIN);
        hasher.update(genesis_hash);
        hasher.update(ek_bytes);
        Self(hasher.finalize().into())
    }

    /// Returns the underlying 32-byte digest array.
    #[inline]
    pub const fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }

    /// Encodes the digest as a 64-character lowercase hexadecimal string.
    pub fn to_hex(&self) -> String {
        hex32::encode_hex32(&self.0)
    }

    /// Decodes a canonical 64-character lowercase hexadecimal string into a [`KeyDigest`].
    pub fn from_hex(input: &str) -> Result<Self, ProtocolError> {
        Ok(Self(hex32::decode_hex32(input, "KeyDigest")?))
    }
}

impl fmt::Debug for KeyDigest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "KeyDigest({})", self.to_hex())
    }
}

impl fmt::Display for KeyDigest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.to_hex())
    }
}

/// Validated 1,568-byte FIPS 203 ML-KEM-1024 encapsulation key.
///
/// Invariant: construction always enforces FIPS 203 §7.2 (`c < 3,329` for all 1,024 coefficients),
/// so every [`EncapsulationKey`] value is guaranteed modulus-valid.
#[derive(Clone, Eq, PartialEq)]
pub struct EncapsulationKey([u8; KEY_BYTES as usize]);

impl EncapsulationKey {
    /// Validates and wraps a 1,568-byte ML-KEM-1024 encapsulation key.
    pub fn from_bytes(bytes: [u8; KEY_BYTES as usize]) -> Result<Self, ProtocolError> {
        validate_fips203_ek_bytes(&bytes)?;
        Ok(Self(bytes))
    }

    /// Validates exact length (`1,568 B`) and FIPS 203 §7.2 modulus constraints on an untrusted
    /// byte slice.
    pub fn from_slice(slice: &[u8]) -> Result<Self, ProtocolError> {
        let bytes: [u8; KEY_BYTES as usize] =
            slice.try_into().map_err(|_| ProtocolError::InvalidLength {
                context: "EncapsulationKey",
                expected_bytes: KEY_BYTES,
                actual_bytes: slice.len() as u64,
            })?;
        Self::from_bytes(bytes)
    }

    pub(super) fn from_validated_unchecked(bytes: [u8; KEY_BYTES as usize]) -> Self {
        Self(bytes)
    }

    /// Returns the canonical 1,568-byte encapsulation key bytes.
    #[inline]
    pub const fn as_bytes(&self) -> &[u8; KEY_BYTES as usize] {
        &self.0
    }

    /// Computes this key's network-separated [`KeyDigest`].
    #[inline]
    pub fn digest(&self, genesis_hash: &[u8; 32]) -> KeyDigest {
        KeyDigest::compute(genesis_hash, self)
    }
}

impl fmt::Debug for EncapsulationKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "EncapsulationKey(len={}, head={}..tail={})",
            KEY_BYTES,
            hex::encode(&self.0[0..4]),
            hex::encode(&self.0[(KEY_BYTES as usize - 4)..])
        )
    }
}

/// Content-addressed PIR table session identifier (`SHA-256` rendered as 64-char lowercase hex).
///
/// Finalized tables retain the same `SessionId` permanently, allowing unbounded client caching.
#[derive(Copy, Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct SessionId(#[serde(with = "hex32")] [u8; 32]);

impl SessionId {
    /// Computes the canonical content-addressed [`SessionId`] for a PKI PIR data table:
    /// `SHA-256("zcash/ironwood/registry/v1/session\0" || PROTOCOL_ID || 0x00 || genesis_hash ||
    /// table_index_le || rows_sha256 || public_sha256)`.
    pub fn compute(
        genesis_hash: &[u8; 32],
        table_index: u32,
        rows_sha256: &[u8; 32],
        public_sha256: &[u8; 32],
    ) -> Self {
        let mut hasher = Sha256::new();
        hasher.update(SESSION_ID_DOMAIN);
        hasher.update(PROTOCOL_ID.as_bytes());
        hasher.update([0u8]);
        hasher.update(genesis_hash);
        hasher.update(table_index.to_le_bytes());
        hasher.update(rows_sha256);
        hasher.update(public_sha256);
        Self(hasher.finalize().into())
    }

    /// Wraps raw 32-byte session identifier bytes.
    #[inline]
    pub const fn from_bytes(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }

    /// Returns the underlying 32-byte session identifier array.
    #[inline]
    pub const fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }

    /// Encodes the session identifier as a 64-character lowercase hexadecimal string.
    pub fn to_hex(&self) -> String {
        hex32::encode_hex32(&self.0)
    }

    /// Decodes a canonical 64-character lowercase hexadecimal string into a [`SessionId`].
    pub fn from_hex(input: &str) -> Result<Self, ProtocolError> {
        Ok(Self(hex32::decode_hex32(input, "SessionId")?))
    }
}

impl fmt::Debug for SessionId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "SessionId({})", self.to_hex())
    }
}

impl fmt::Display for SessionId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.to_hex())
    }
}
