//! PKI registry `8,192 B` row (`6 × 1,220 B` slots + `872 B` trailing `0x00` pad) and
//! 32 MiB table codecs with strict negative-space zero-padding verification.

use super::registry_entry::{DataEntry, SlotAddress};
use crate::error::ProtocolError;
use crate::protocol::{
    EncapsulationKey, KeyDigest, DATA_ENTRY_BYTES, DATA_ROW_ENTRIES_COUNT_MAX,
    DATA_TABLE_ENTRIES_COUNT_MAX, DIGEST_BYTES, KEY_BYTES, ROW_BYTES, TABLE_BYTES,
    TABLE_ROWS_COUNT,
};

/// Computes the exact number of occupied slots (`0..=6`) in `row_index` for a PKI table
/// with `table_entries_count` entries. Returns `0` for out-of-range inputs.
pub fn row_occupied_slots_count(table_entries_count: u32, row_index: u32) -> u32 {
    if row_index >= TABLE_ROWS_COUNT || table_entries_count > DATA_TABLE_ENTRIES_COUNT_MAX {
        return 0;
    }
    let row_start_entry = row_index * DATA_ROW_ENTRIES_COUNT_MAX;
    if table_entries_count <= row_start_entry {
        0
    } else {
        (table_entries_count - row_start_entry).min(DATA_ROW_ENTRIES_COUNT_MAX)
    }
}

/// Writes one verified PKI entry directly into `slot_index` of an 8,192-byte row buffer.
///
/// Validates coordinate bounds and verifies `ek.digest(genesis_hash) == *digest` before mutating
/// `row_out`.
pub fn write_data_entry_slot(
    row_out: &mut [u8; ROW_BYTES as usize],
    table_index: u32,
    row_index: u32,
    slot_index: u32,
    digest: &KeyDigest,
    ek: &EncapsulationKey,
    genesis_hash: &[u8; 32],
) -> Result<(), ProtocolError> {
    let address = SlotAddress {
        table_index,
        row_index,
        slot_index,
    };
    let rank_index = address.to_rank_checked()?;
    if ek.digest(genesis_hash) != *digest {
        return Err(ProtocolError::DigestMismatch {
            context: "write_data_entry_slot",
        });
    }

    let start = (slot_index * DATA_ENTRY_BYTES) as usize;
    let end = start + DATA_ENTRY_BYTES as usize;
    let slot_buf: &mut [u8; DATA_ENTRY_BYTES as usize] = (&mut row_out[start..end])
        .try_into()
        .expect("slot slice equals DATA_ENTRY_BYTES");
    let dig_end = DIGEST_BYTES as usize;
    let key_end = (DIGEST_BYTES + KEY_BYTES) as usize;
    slot_buf[0..dig_end].copy_from_slice(digest.as_bytes());
    slot_buf[dig_end..key_end].copy_from_slice(ek.as_bytes());
    slot_buf[key_end..DATA_ENTRY_BYTES as usize].copy_from_slice(&rank_index.to_le_bytes());
    Ok(())
}

/// Encodes `0..=6` entries into a canonical 8,192-byte PKI PIR row with strict `0x00` padding.
///
/// Zero-fills `row_out` first, then validates each entry's rank and digest before writing.
pub fn encode_data_row(
    row_out: &mut [u8; ROW_BYTES as usize],
    table_index: u32,
    row_index: u32,
    entries: &[DataEntry],
    genesis_hash: &[u8; 32],
) -> Result<(), ProtocolError> {
    if row_index >= TABLE_ROWS_COUNT || entries.len() > DATA_ROW_ENTRIES_COUNT_MAX as usize {
        return Err(ProtocolError::InvalidSlotAddress {
            table_index,
            row_index,
            slot_index: entries.len() as u32,
        });
    }

    row_out.fill(0u8);

    for (slot_idx_usize, entry) in entries.iter().enumerate() {
        let slot_index = slot_idx_usize as u32;
        let expected_rank = SlotAddress {
            table_index,
            row_index,
            slot_index,
        }
        .to_rank_checked()?;
        if entry.rank_index != expected_rank {
            return Err(ProtocolError::RankIndexMismatch {
                expected_rank_index: expected_rank,
                actual_rank_index: entry.rank_index,
            });
        }
        if entry.ek.digest(genesis_hash) != entry.digest {
            return Err(ProtocolError::DigestMismatch {
                context: "encode_data_row",
            });
        }

        let start = (slot_index * DATA_ENTRY_BYTES) as usize;
        let end = start + DATA_ENTRY_BYTES as usize;
        let slot_buf: &mut [u8; DATA_ENTRY_BYTES as usize] = (&mut row_out[start..end])
            .try_into()
            .expect("slot slice equals DATA_ENTRY_BYTES");
        entry.encode_into(slot_buf);
    }

    Ok(())
}

/// Verifies strict `0x00` padding on one 8,192-byte PKI PIR row across every unoccupied slot
/// (`occupied_slots_count..6`) and trailing 872 bytes (`7,320..8,192`).
pub fn verify_row_zero_padding(
    row: &[u8; ROW_BYTES as usize],
    occupied_slots_count: u32,
) -> Result<(), ProtocolError> {
    if occupied_slots_count > DATA_ROW_ENTRIES_COUNT_MAX {
        return Err(ProtocolError::InvalidSlotAddress {
            table_index: 0,
            row_index: 0,
            slot_index: occupied_slots_count,
        });
    }
    let zero_start = occupied_slots_count * DATA_ENTRY_BYTES;
    for byte_offset in zero_start..ROW_BYTES {
        let byte_value = row[byte_offset as usize];
        if byte_value != 0u8 {
            return Err(ProtocolError::NonZeroPadding {
                byte_offset,
                byte_value,
            });
        }
    }
    Ok(())
}

/// Verifies exact 32 MiB byte length and strict `0x00` padding across all 4,096 rows of a
/// PKI PIR table holding `table_entries_count` entries.
pub fn verify_table_zero_padding(
    table_bytes: &[u8],
    table_entries_count: u32,
) -> Result<(), ProtocolError> {
    if table_bytes.len() != TABLE_BYTES as usize {
        return Err(ProtocolError::InvalidLength {
            context: "PIR data table",
            expected_bytes: TABLE_BYTES,
            actual_bytes: table_bytes.len() as u64,
        });
    }
    if table_entries_count > DATA_TABLE_ENTRIES_COUNT_MAX {
        return Err(ProtocolError::InvalidTableEntriesCount {
            entries_count: table_entries_count,
        });
    }

    let row_len = ROW_BYTES as usize;
    for row_index in 0..TABLE_ROWS_COUNT {
        let start = (row_index as usize) * row_len;
        let row: &[u8; ROW_BYTES as usize] = table_bytes[start..(start + row_len)]
            .try_into()
            .expect("row slice equals ROW_BYTES");
        let occupied = row_occupied_slots_count(table_entries_count, row_index);
        verify_row_zero_padding(row, occupied)?;
    }

    Ok(())
}

/// Decodes and fully authenticates one queried PKI entry from a decrypted 8,192-byte row.
///
/// Enforces slot occupancy against `table_entries_count`, strict `0x00` row padding,
/// `rank_index` match, FIPS 203 §7.2 modulus validity, and `expected_digest` equality.
pub fn decode_row_entry(
    row: &[u8; ROW_BYTES as usize],
    genesis_hash: &[u8; 32],
    table_entries_count: u32,
    address: SlotAddress,
    expected_digest: &KeyDigest,
) -> Result<DataEntry, ProtocolError> {
    if table_entries_count > DATA_TABLE_ENTRIES_COUNT_MAX {
        return Err(ProtocolError::InvalidTableEntriesCount {
            entries_count: table_entries_count,
        });
    }
    let expected_rank_index = address.to_rank_checked()?;
    let occupied_slots_count = row_occupied_slots_count(table_entries_count, address.row_index);
    if address.slot_index >= occupied_slots_count {
        return Err(ProtocolError::SlotUnoccupied {
            slot_index: address.slot_index,
            occupied_slots_count,
        });
    }

    verify_row_zero_padding(row, occupied_slots_count)?;

    let start = (address.slot_index * DATA_ENTRY_BYTES) as usize;
    let end = start + DATA_ENTRY_BYTES as usize;
    let slot_bytes: &[u8; DATA_ENTRY_BYTES as usize] = row[start..end]
        .try_into()
        .expect("slot slice equals DATA_ENTRY_BYTES");

    let entry = DataEntry::decode_verified(slot_bytes, genesis_hash, expected_rank_index)?;
    if entry.digest != *expected_digest {
        return Err(ProtocolError::DigestMismatch {
            context: "decode_row_entry expected_digest",
        });
    }
    Ok(entry)
}

/// Decoded contents of all occupied slots in one verified 8,192-byte PKI PIR row.
#[derive(Clone, Eq, PartialEq, Debug)]
pub struct DecodedRow {
    entries: Vec<DataEntry>,
}

impl DecodedRow {
    /// Returns the number of occupied entries decoded from the row (`0..=6`).
    #[inline]
    pub fn occupied_slots_count(&self) -> u32 {
        self.entries.len() as u32
    }

    /// Returns the decoded [`DataEntry`] at `slot_index` if occupied.
    pub fn entry(&self, slot_index: u32) -> Option<&DataEntry> {
        self.entries.get(slot_index as usize)
    }

    /// Returns all occupied entries in slot order.
    pub fn entries(&self) -> &[DataEntry] {
        &self.entries
    }
}

/// Decodes and verifies all `occupied_slots_count` entries and strict `0x00` padding in an
/// 8,192-byte PKI PIR row.
pub fn decode_data_row(
    row: &[u8; ROW_BYTES as usize],
    genesis_hash: &[u8; 32],
    table_index: u32,
    row_index: u32,
    occupied_slots_count: u32,
) -> Result<DecodedRow, ProtocolError> {
    if row_index >= TABLE_ROWS_COUNT || occupied_slots_count > DATA_ROW_ENTRIES_COUNT_MAX {
        return Err(ProtocolError::InvalidSlotAddress {
            table_index,
            row_index,
            slot_index: occupied_slots_count,
        });
    }

    verify_row_zero_padding(row, occupied_slots_count)?;

    let mut entries = Vec::with_capacity(occupied_slots_count as usize);
    for slot_index in 0..occupied_slots_count {
        let address = SlotAddress {
            table_index,
            row_index,
            slot_index,
        };
        let expected_rank_index = address.to_rank_checked()?;
        let start = (slot_index * DATA_ENTRY_BYTES) as usize;
        let end = start + DATA_ENTRY_BYTES as usize;
        let slot_bytes: &[u8; DATA_ENTRY_BYTES as usize] = row[start..end]
            .try_into()
            .expect("slot slice equals DATA_ENTRY_BYTES");
        entries.push(DataEntry::decode_verified(
            slot_bytes,
            genesis_hash,
            expected_rank_index,
        )?);
    }

    Ok(DecodedRow { entries })
}
