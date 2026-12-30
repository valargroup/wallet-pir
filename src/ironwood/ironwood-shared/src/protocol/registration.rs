//! Zero-allocation NU9 per-action `ZKR1` PKI key registration codec and canonical
//! ascending-by-digest batch ordering (`1..=8` distinct keys per registration bundle).
//!
//! Layout inside fixed `1,690 B` opaque payload:
//! `"ZKR1"(4) || ek(1,568) || 0x00^118`.

use super::constants::{
    BUNDLE_REGISTRATION_ACTIONS_MAX, KEY_BYTES, REGISTRATION_ACTION_BYTES,
    REGISTRATION_HEADER_BYTES, REGISTRATION_MAGIC,
};
use super::key_digest::{validate_fips203_ek_bytes, EncapsulationKey, KeyDigest};
use crate::error::ProtocolError;

/// Zero-copy borrowed view of a FIPS-203-validated encapsulation key inside a `ZKR1` payload.
#[derive(Copy, Clone, Eq, PartialEq, Debug)]
pub struct EncapsulationKeyRef<'a>(&'a [u8; KEY_BYTES as usize]);

impl<'a> EncapsulationKeyRef<'a> {
    /// Returns the underlying 1,568-byte ML-KEM-1024 encapsulation key.
    #[inline]
    pub const fn as_bytes(&self) -> &'a [u8; KEY_BYTES as usize] {
        self.0
    }

    /// Computes this key's network-separated [`KeyDigest`] without copying the key.
    #[inline]
    pub fn digest(&self, genesis_hash: &[u8; 32]) -> KeyDigest {
        KeyDigest::compute_unchecked(genesis_hash, self.0)
    }

    /// Copies this borrowed key into an owned [`EncapsulationKey`].
    pub fn to_owned_key(&self) -> EncapsulationKey {
        EncapsulationKey::from_validated_unchecked(*self.0)
    }
}

/// Reason why a `ZKR1`-prefixed action payload was rejected during deterministic parsing.
#[derive(Copy, Clone, Eq, PartialEq, Debug)]
pub enum RegistrationMalformedReason {
    /// Payload started with `"ZKR1"` but its length was not `REGISTRATION_ACTION_BYTES (1,690)`.
    InvalidLength {
        /// Actual observed byte length of the output's `opaque_bytes`.
        payload_bytes: u64,
    },
    /// Payload had length `1,690` starting with `"ZKR1"` but trailing 118 bytes were not all `0x00`.
    NonZeroPadding,
    /// Payload had length `1,690` with zero padding but failed FIPS 203 §7.2 modulus check (`coeff >= 3,329`).
    InvalidMlKemModulus {
        /// Zero-based index (`0..1,024`) of the first invalid 12-bit polynomial coefficient.
        coeff_index: u32,
        /// Out-of-range 12-bit coefficient value (`>= 3,329`).
        coeff_value: u16,
    },
}

/// Complete deterministic outcome of parsing one NU9 Ironwood action's `opaque_bytes`.
#[derive(Copy, Clone, Eq, PartialEq, Debug)]
pub enum RegistrationActionOutcome<'a> {
    /// Fewer than 4 bytes or magic != `"ZKR1"`: PKI publishers ignore silently.
    Ignored,
    /// Recognized `"ZKR1"` magic with wrong byte length, non-zero trailing padding, or invalid FIPS 203 key.
    Malformed(RegistrationMalformedReason),
    /// Valid `1,690`-byte `"ZKR1" || ek || 0x00^118` registration payload.
    Valid(EncapsulationKeyRef<'a>),
}

/// Parses one Ironwood JoinSplit output's `opaque_bytes` as a `ZKR1` registration payload with zero
/// heap allocation.
///
/// Non-`"ZKR1"` outputs return [`RegistrationActionOutcome::Ignored`]; `"ZKR1"` outputs with
/// wrong length, non-zero trailing 118-byte padding, or failing FIPS 203 §7.2 return
/// [`RegistrationActionOutcome::Malformed`].
pub fn parse_registration_action(opaque_bytes: &[u8]) -> RegistrationActionOutcome<'_> {
    let header_len = REGISTRATION_HEADER_BYTES as usize;
    if opaque_bytes.len() < header_len || opaque_bytes[0..header_len] != REGISTRATION_MAGIC {
        return RegistrationActionOutcome::Ignored;
    }

    let expected_len = REGISTRATION_ACTION_BYTES as usize;
    if opaque_bytes.len() != expected_len {
        return RegistrationActionOutcome::Malformed(RegistrationMalformedReason::InvalidLength {
            payload_bytes: opaque_bytes.len() as u64,
        });
    }

    let key_end = header_len + KEY_BYTES as usize;
    if opaque_bytes[key_end..expected_len].iter().any(|&b| b != 0) {
        return RegistrationActionOutcome::Malformed(RegistrationMalformedReason::NonZeroPadding);
    }

    let key_bytes: &[u8; KEY_BYTES as usize] = match opaque_bytes[header_len..key_end].try_into() {
        Ok(arr) => arr,
        Err(_) => {
            return RegistrationActionOutcome::Malformed(
                RegistrationMalformedReason::InvalidLength {
                    payload_bytes: opaque_bytes.len() as u64,
                },
            );
        }
    };

    match validate_fips203_ek_bytes(key_bytes) {
        Ok(()) => RegistrationActionOutcome::Valid(EncapsulationKeyRef(key_bytes)),
        Err(ProtocolError::InvalidMlKemModulus {
            coeff_index,
            coeff_value,
        }) => {
            RegistrationActionOutcome::Malformed(RegistrationMalformedReason::InvalidMlKemModulus {
                coeff_index,
                coeff_value,
            })
        }
        Err(_) => unreachable!("validate_fips203_ek_bytes only returns InvalidMlKemModulus"),
    }
}

/// Encodes one validated ML-KEM-1024 encapsulation key into a canonical `1,690`-byte `ZKR1`
/// NU9 Hinoki Ironwood JoinSplit output payload (`"ZKR1" || ek || 0x00^118`).
pub fn encode_registration_action(
    ek: &EncapsulationKey,
) -> [u8; REGISTRATION_ACTION_BYTES as usize] {
    let mut out = [0u8; REGISTRATION_ACTION_BYTES as usize];
    encode_registration_action_into(ek, &mut out);
    out
}

/// Encodes one validated ML-KEM-1024 encapsulation key directly into a `1,690`-byte output buffer.
pub fn encode_registration_action_into(
    ek: &EncapsulationKey,
    out: &mut [u8; REGISTRATION_ACTION_BYTES as usize],
) {
    let header_len = REGISTRATION_HEADER_BYTES as usize;
    let key_end = header_len + KEY_BYTES as usize;
    out[0..header_len].copy_from_slice(&REGISTRATION_MAGIC);
    out[header_len..key_end].copy_from_slice(ek.as_bytes());
    out[key_end..REGISTRATION_ACTION_BYTES as usize].fill(0u8);
}

/// Computes an ascending-by-[`KeyDigest`] index ordering for `1..=8` distinct registration keys.
///
/// Fails closed with [`ProtocolError::InvalidBundleActionCount`] on empty or oversized (`> 8`)
/// slices, and [`ProtocolError::DuplicateRegistrationKey`] if any two keys share a digest.
pub fn sorted_distinct_registration_order(
    keys: &[EncapsulationKey],
    genesis_hash: &[u8; 32],
) -> Result<Vec<usize>, ProtocolError> {
    if keys.is_empty() || keys.len() > BUNDLE_REGISTRATION_ACTIONS_MAX as usize {
        return Err(ProtocolError::InvalidBundleActionCount {
            actions_count: keys.len() as u64,
        });
    }

    let digests: Vec<KeyDigest> = keys.iter().map(|k| k.digest(genesis_hash)).collect();
    let mut order: Vec<usize> = (0..keys.len()).collect();
    order.sort_by_key(|&idx| digests[idx]);

    for window in order.windows(2) {
        if digests[window[0]] == digests[window[1]] {
            return Err(ProtocolError::DuplicateRegistrationKey {
                duplicate_index: window[1] as u32,
            });
        }
    }

    Ok(order)
}
