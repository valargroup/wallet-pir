//! Canonical 79-byte short post-quantum receiver (`ShortReceiver`) with both raw binary
//! encoding and a temporary prototype/regtest standalone Bech32m encoding (`upq` / `utestpq`
//! / `uregtestpq`).
//!
//! The normative wallet address encoding target specified by the Ironwood PKI PIR ZIP is a
//! ZIP 316 Unified Address typecode (`0x05`) carrying an 80-byte item with a 1-byte `scheme`
//! at offset 43 (`d(11) || pk_d(32) || scheme(1) || digest(32) || rank_index(4)`).

use bech32::{Bech32m, Hrp};

use super::constants::{
    DIGEST_BYTES, DIVERSIFIER_BYTES, PK_D_BYTES, RANK_INDEX_BYTES, RECEIVER_BYTES,
    SHORT_RECEIVER_BYTES,
};
use super::key_digest::KeyDigest;
use crate::error::ProtocolError;
use crate::table::SlotAddress;

/// Canonical 79-byte short PQ receiver: `d(11) || pk_d(32) || digest(32) || rank_index(u32 LE)`.
///
/// Supports both the raw 79-byte binary payload and canonical UTF-8 Bech32m textual encoding
/// (uppercase for QR alphanumeric mode, lowercase for display/clipboard) per the Ironwood PKI ZIP.
#[derive(Copy, Clone, Eq, PartialEq, Debug)]
pub struct ShortReceiver {
    /// 11-byte Ironwood address diversifier `d`.
    pub diversifier: [u8; DIVERSIFIER_BYTES as usize],
    /// 32-byte diversified Ironwood transmission key `pk_d`.
    pub pk_d: [u8; PK_D_BYTES as usize],
    /// 32-byte network-separated BLAKE2b-256 commitment to the recipient's ML-KEM-1024 `ek`.
    pub digest: KeyDigest,
    /// Zero-based canonical registry rank enabling O(1) direct PIR lookup.
    pub rank_index: u32,
}

impl ShortReceiver {
    /// Constructs a [`ShortReceiver`] from its constituent Ironwood and registry fields.
    pub const fn new(
        diversifier: [u8; DIVERSIFIER_BYTES as usize],
        pk_d: [u8; PK_D_BYTES as usize],
        digest: KeyDigest,
        rank_index: u32,
    ) -> Self {
        Self {
            diversifier,
            pk_d,
            digest,
            rank_index,
        }
    }

    /// Constructs a [`ShortReceiver`] from a 43-byte Ironwood receiver `d(11) || pk_d(32)`.
    pub fn from_receiver_bytes(
        receiver: [u8; RECEIVER_BYTES as usize],
        digest: KeyDigest,
        rank_index: u32,
    ) -> Self {
        let mut diversifier = [0u8; DIVERSIFIER_BYTES as usize];
        let mut pk_d = [0u8; PK_D_BYTES as usize];
        diversifier.copy_from_slice(&receiver[0..DIVERSIFIER_BYTES as usize]);
        pk_d.copy_from_slice(&receiver[DIVERSIFIER_BYTES as usize..RECEIVER_BYTES as usize]);
        Self::new(diversifier, pk_d, digest, rank_index)
    }

    /// Returns the 43-byte canonical Ironwood receiver `d(11) || pk_d(32)`.
    pub fn receiver_bytes(&self) -> [u8; RECEIVER_BYTES as usize] {
        let mut out = [0u8; RECEIVER_BYTES as usize];
        out[0..DIVERSIFIER_BYTES as usize].copy_from_slice(&self.diversifier);
        out[DIVERSIFIER_BYTES as usize..RECEIVER_BYTES as usize].copy_from_slice(&self.pk_d);
        out
    }

    /// Encodes the short receiver into its exact 79-byte canonical binary representation.
    pub fn to_bytes(&self) -> [u8; SHORT_RECEIVER_BYTES as usize] {
        let rec_end = RECEIVER_BYTES as usize;
        let dig_end = (RECEIVER_BYTES + DIGEST_BYTES) as usize;
        let mut out = [0u8; SHORT_RECEIVER_BYTES as usize];
        out[0..rec_end].copy_from_slice(&self.receiver_bytes());
        out[rec_end..dig_end].copy_from_slice(self.digest.as_bytes());
        out[dig_end..SHORT_RECEIVER_BYTES as usize].copy_from_slice(&self.rank_index.to_le_bytes());
        out
    }

    /// Decodes a [`ShortReceiver`] from a 79-byte array.
    pub fn from_bytes(bytes: &[u8; SHORT_RECEIVER_BYTES as usize]) -> Self {
        let rec_end = RECEIVER_BYTES as usize;
        let dig_end = (RECEIVER_BYTES + DIGEST_BYTES) as usize;
        let mut receiver = [0u8; RECEIVER_BYTES as usize];
        let mut digest = [0u8; DIGEST_BYTES as usize];
        let mut rank_le = [0u8; RANK_INDEX_BYTES as usize];
        receiver.copy_from_slice(&bytes[0..rec_end]);
        digest.copy_from_slice(&bytes[rec_end..dig_end]);
        rank_le.copy_from_slice(&bytes[dig_end..SHORT_RECEIVER_BYTES as usize]);
        Self::from_receiver_bytes(
            receiver,
            KeyDigest::from_bytes(digest),
            u32::from_le_bytes(rank_le),
        )
    }

    /// Decodes a [`ShortReceiver`] from an untrusted byte slice of exact length 79.
    pub fn from_slice(slice: &[u8]) -> Result<Self, ProtocolError> {
        let bytes: [u8; SHORT_RECEIVER_BYTES as usize] =
            slice.try_into().map_err(|_| ProtocolError::InvalidLength {
                context: "ShortReceiver",
                expected_bytes: SHORT_RECEIVER_BYTES,
                actual_bytes: slice.len() as u64,
            })?;
        Ok(Self::from_bytes(&bytes))
    }

    /// Encodes the short receiver as a lowercase UTF-8 Bech32m textual address under `hrp`
    /// (e.g. [`super::SHORT_RECEIVER_HRP_MAINNET`], [`super::SHORT_RECEIVER_HRP_TESTNET`]).
    pub fn to_textual(&self, hrp: &str) -> Result<String, ProtocolError> {
        let parsed_hrp = Hrp::parse(hrp).map_err(|err| ProtocolError::InvalidTextualReceiver {
            reason: format!("invalid HRP '{hrp}': {err}"),
        })?;
        bech32::encode::<Bech32m>(parsed_hrp, &self.to_bytes()).map_err(|err| {
            ProtocolError::InvalidTextualReceiver {
                reason: err.to_string(),
            }
        })
    }

    /// Encodes the short receiver as an uppercase UTF-8 Bech32m textual string optimized
    /// for static QR alphanumeric mode (never raw 79-byte binary octets).
    pub fn to_qr_textual(&self, hrp: &str) -> Result<String, ProtocolError> {
        let parsed_hrp = Hrp::parse(hrp).map_err(|err| ProtocolError::InvalidTextualReceiver {
            reason: format!("invalid HRP '{hrp}': {err}"),
        })?;
        bech32::encode_upper::<Bech32m>(parsed_hrp, &self.to_bytes()).map_err(|err| {
            ProtocolError::InvalidTextualReceiver {
                reason: err.to_string(),
            }
        })
    }

    /// Decodes a UTF-8 Bech32m textual short receiver.
    ///
    /// Accepts canonical all-lowercase or all-uppercase strings; fails closed on mixed case,
    /// invalid Bech32m checksums, HRP mismatch against `expected_hrp`, or non-79-byte payloads.
    pub fn from_textual(encoded: &str, expected_hrp: &str) -> Result<Self, ProtocolError> {
        let expected =
            Hrp::parse(expected_hrp).map_err(|err| ProtocolError::InvalidTextualReceiver {
                reason: format!("invalid expected HRP '{expected_hrp}': {err}"),
            })?;
        let checked = bech32::primitives::decode::CheckedHrpstring::new::<Bech32m>(encoded)
            .map_err(|err| ProtocolError::InvalidTextualReceiver {
                reason: err.to_string(),
            })?;
        if checked.hrp() != expected {
            return Err(ProtocolError::InvalidTextualReceiver {
                reason: format!(
                    "HRP mismatch: expected '{}', got '{}'",
                    expected.as_str(),
                    checked.hrp().as_str()
                ),
            });
        }
        let payload: Vec<u8> = checked.byte_iter().collect();
        Self::from_slice(&payload)
    }

    /// Computes the direct-addressed PIR `(table_index, row_index, slot_index)` for this receiver.
    #[inline]
    pub fn slot_address(&self) -> SlotAddress {
        SlotAddress::from_rank(self.rank_index)
    }
}
