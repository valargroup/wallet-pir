//! Direct-addressed O(1) PKI registry slot coordinates ([`SlotAddress`]) and self-verifying
//! `1,604 B` [`DataEntry`] record codec.

use crate::error::ProtocolError;
use crate::protocol::{
    EncapsulationKey, KeyDigest, DATA_ENTRY_BYTES, DATA_ROW_ENTRIES_COUNT_MAX,
    DATA_TABLE_ENTRIES_COUNT_MAX, DIGEST_BYTES, KEY_BYTES, RANK_INDEX_BYTES, TABLE_ROWS_COUNT,
};

/// Physical PIR coordinates directly derived from a canonical `rank_index`.
#[derive(Copy, Clone, Eq, PartialEq, Hash, Debug)]
pub struct SlotAddress {
    /// Zero-based 32 MiB table index (`rank_index / 20,480`).
    pub table_index: u32,
    /// Row index within the table (`0..4,096`).
    pub row_index: u32,
    /// Slot index within the 8,192-byte row (`0..5`).
    pub slot_index: u32,
}

impl SlotAddress {
    /// Computes `(table_index, row_index, slot_index)` directly from `rank_index` in O(1).
    pub const fn from_rank(rank_index: u32) -> Self {
        let table_index = rank_index / DATA_TABLE_ENTRIES_COUNT_MAX;
        let rank_in_table = rank_index % DATA_TABLE_ENTRIES_COUNT_MAX;
        let row_index = rank_in_table / DATA_ROW_ENTRIES_COUNT_MAX;
        let slot_index = rank_in_table % DATA_ROW_ENTRIES_COUNT_MAX;
        Self {
            table_index,
            row_index,
            slot_index,
        }
    }

    /// Reconstructs the canonical `rank_index`, returning `None` if coordinates exceed
    /// row/slot bounds or overflow `u32`.
    pub fn to_rank(&self) -> Option<u32> {
        if self.row_index >= TABLE_ROWS_COUNT || self.slot_index >= DATA_ROW_ENTRIES_COUNT_MAX {
            return None;
        }
        let rank_u64 = u64::from(self.table_index) * u64::from(DATA_TABLE_ENTRIES_COUNT_MAX)
            + u64::from(self.row_index) * u64::from(DATA_ROW_ENTRIES_COUNT_MAX)
            + u64::from(self.slot_index);
        u32::try_from(rank_u64).ok()
    }

    /// Reconstructs the canonical `rank_index`, returning [`ProtocolError::InvalidSlotAddress`]
    /// on out-of-range coordinates or `u32` overflow.
    pub fn to_rank_checked(&self) -> Result<u32, ProtocolError> {
        self.to_rank().ok_or(ProtocolError::InvalidSlotAddress {
            table_index: self.table_index,
            row_index: self.row_index,
            slot_index: self.slot_index,
        })
    }
}

/// Self-verifying 1,604-byte PKI PIR data entry: `digest(32) || ek(1568) || rank_index(u32 LE, 4)`.
#[derive(Clone, Eq, PartialEq, Debug)]
pub struct DataEntry {
    /// Network-scoped BLAKE2b-256 commitment to `ek` (`common` `tags::key_digest`).
    pub digest: KeyDigest,
    /// FIPS-203-validated 1,568-byte ML-KEM-1024 encapsulation key.
    pub ek: EncapsulationKey,
    /// Canonical zero-based registry rank matching this slot's physical coordinates.
    pub rank_index: u32,
}

impl DataEntry {
    /// Constructs a self-verifying [`DataEntry`] by computing its network-scoped [`KeyDigest`].
    pub fn new(genesis_hash: &[u8; 32], ek: EncapsulationKey, rank_index: u32) -> Self {
        let digest = ek.digest(genesis_hash);
        Self {
            digest,
            ek,
            rank_index,
        }
    }

    /// Encodes this entry into a fixed 1,604-byte slot buffer.
    pub fn encode_into(&self, out: &mut [u8; DATA_ENTRY_BYTES as usize]) {
        let dig_end = DIGEST_BYTES as usize;
        let key_end = (DIGEST_BYTES + KEY_BYTES) as usize;
        out[0..dig_end].copy_from_slice(self.digest.as_bytes());
        out[dig_end..key_end].copy_from_slice(self.ek.as_bytes());
        out[key_end..DATA_ENTRY_BYTES as usize].copy_from_slice(&self.rank_index.to_le_bytes());
    }

    /// Encodes this entry into an owned 1,604-byte array.
    pub fn to_bytes(&self) -> [u8; DATA_ENTRY_BYTES as usize] {
        let mut out = [0u8; DATA_ENTRY_BYTES as usize];
        self.encode_into(&mut out);
        out
    }

    /// Decodes a 1,604-byte slot and verifies `expected_rank_index`, FIPS 203 §7.2 modulus
    /// compliance, and [`KeyDigest`] commitment under `genesis_hash`.
    pub fn decode_verified(
        bytes: &[u8; DATA_ENTRY_BYTES as usize],
        genesis_hash: &[u8; 32],
        expected_rank_index: u32,
    ) -> Result<Self, ProtocolError> {
        let dig_end = DIGEST_BYTES as usize;
        let key_end = (DIGEST_BYTES + KEY_BYTES) as usize;
        let total = DATA_ENTRY_BYTES as usize;

        let mut digest_bytes = [0u8; DIGEST_BYTES as usize];
        let mut ek_bytes = [0u8; KEY_BYTES as usize];
        let mut rank_le = [0u8; RANK_INDEX_BYTES as usize];
        digest_bytes.copy_from_slice(&bytes[0..dig_end]);
        ek_bytes.copy_from_slice(&bytes[dig_end..key_end]);
        rank_le.copy_from_slice(&bytes[key_end..total]);

        let actual_rank_index = u32::from_le_bytes(rank_le);
        if actual_rank_index != expected_rank_index {
            return Err(ProtocolError::RankIndexMismatch {
                expected_rank_index,
                actual_rank_index,
            });
        }

        let ek = EncapsulationKey::from_bytes(ek_bytes)?;
        let digest = KeyDigest::from_bytes(digest_bytes);
        if ek.digest(genesis_hash) != digest {
            return Err(ProtocolError::DigestMismatch {
                context: "DataEntry::decode_verified",
            });
        }

        Ok(Self {
            digest,
            ek,
            rank_index: actual_rank_index,
        })
    }
}
