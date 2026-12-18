//! Payment Discovery `8,192 B` row codec (`7 × 1,132 B` slots + `268 B` trailing `0x00` pad)
//! and 32 MiB table strict zero-padding verification.

use super::discovery_entry::DiscoveryEntry;
use super::discovery_tag::DiscoveryTag;
use crate::error::ProtocolError;
use crate::protocol::{
    DISCOVERY_ENTRY_BYTES, DISCOVERY_ROW_ENTRIES_COUNT_MAX, ROW_BYTES, TABLE_BYTES,
    TABLE_ROWS_COUNT,
};

/// Encodes `0..=7` non-zero [`DiscoveryEntry`] items into a canonical `8,192`-byte discovery PIR
/// row with strict `0x00` padding on unoccupied slots and trailing `268` bytes (`7,924..8,192`).
///
/// Rejects `entries.len() > 7` or any all-zero entry that would be indistinguishable from an
/// unoccupied slot.
pub fn encode_discovery_row(
    row_out: &mut [u8; ROW_BYTES as usize],
    entries: &[DiscoveryEntry],
) -> Result<(), ProtocolError> {
    if entries.len() > DISCOVERY_ROW_ENTRIES_COUNT_MAX as usize {
        return Err(ProtocolError::InvalidDiscoveryRowCount {
            entries_count: entries.len() as u32,
        });
    }

    row_out.fill(0u8);

    for (slot_idx, entry) in entries.iter().enumerate() {
        if entry.is_all_zero() {
            return Err(ProtocolError::InvalidOpaquePayloadBundle {
                reason: "occupied discovery entry must not be all-zero",
            });
        }
        let start = slot_idx * DISCOVERY_ENTRY_BYTES as usize;
        let end = start + DISCOVERY_ENTRY_BYTES as usize;
        let slot_buf: &mut [u8; DISCOVERY_ENTRY_BYTES as usize] = (&mut row_out[start..end])
            .try_into()
            .expect("slot slice equals DISCOVERY_ENTRY_BYTES");
        entry.encode_into(slot_buf);
    }

    Ok(())
}

/// Verifies strict `0x00` padding on one `8,192`-byte discovery row across all unoccupied slots
/// (`occupied_slots_count..7`) and trailing `268` bytes (`7,924..8,192`).
pub fn verify_discovery_row_zero_padding(
    row: &[u8; ROW_BYTES as usize],
    occupied_slots_count: u32,
) -> Result<(), ProtocolError> {
    if occupied_slots_count > DISCOVERY_ROW_ENTRIES_COUNT_MAX {
        return Err(ProtocolError::InvalidDiscoveryRowCount {
            entries_count: occupied_slots_count,
        });
    }
    let zero_start = occupied_slots_count * DISCOVERY_ENTRY_BYTES;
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

/// Verifies exact 32 MiB byte length and strict `0x00` padding across an entire Discovery PIR
/// table given the per-row occupancy counts (`0..=7` for each of the `4,096` rows).
pub fn verify_discovery_table_zero_padding(
    table_bytes: &[u8],
    row_counts: &[u8; TABLE_ROWS_COUNT as usize],
) -> Result<(), ProtocolError> {
    if table_bytes.len() != TABLE_BYTES as usize {
        return Err(ProtocolError::InvalidLength {
            context: "Discovery PIR table",
            expected_bytes: TABLE_BYTES,
            actual_bytes: table_bytes.len() as u64,
        });
    }

    let row_len = ROW_BYTES as usize;
    for row_index in 0..TABLE_ROWS_COUNT {
        let start = (row_index as usize) * row_len;
        let row: &[u8; ROW_BYTES as usize] = table_bytes[start..(start + row_len)]
            .try_into()
            .expect("row slice equals ROW_BYTES");
        let occupied = u32::from(row_counts[row_index as usize]);
        verify_discovery_row_zero_padding(row, occupied)?;
    }

    Ok(())
}

/// Decoded contents of one verified `8,192`-byte discovery PIR row (`0..=7` contiguous entries).
#[derive(Clone, Eq, PartialEq, Debug)]
pub struct DecodedDiscoveryRow {
    entries: Vec<DiscoveryEntry>,
}

impl DecodedDiscoveryRow {
    /// Returns the number of occupied entries decoded from this discovery row (`0..=7`).
    #[inline]
    pub fn occupied_slots_count(&self) -> u32 {
        self.entries.len() as u32
    }

    /// Returns the `slot_index`-th entry if occupied.
    pub fn entry(&self, slot_index: u32) -> Option<&DiscoveryEntry> {
        self.entries.get(slot_index as usize)
    }

    /// Returns all occupied entries in slot order.
    pub fn entries(&self) -> &[DiscoveryEntry] {
        &self.entries
    }

    /// Iterates over all occupied entries in the row whose `tag` matches `expected_tag`.
    pub fn matching_entries(
        &self,
        expected_tag: DiscoveryTag,
    ) -> impl Iterator<Item = &DiscoveryEntry> {
        self.entries
            .iter()
            .filter(move |entry| entry.tag == expected_tag)
    }
}

/// Decodes a decrypted `8,192`-byte Discovery PIR row, enforcing contiguous slot packing and
/// strict `0x00` negative-space padding on all unoccupied slots and trailing `268` bytes.
pub fn decode_discovery_row(
    row: &[u8; ROW_BYTES as usize],
) -> Result<DecodedDiscoveryRow, ProtocolError> {
    verify_discovery_row_zero_padding(row, DISCOVERY_ROW_ENTRIES_COUNT_MAX)?;

    let mut entries = Vec::with_capacity(DISCOVERY_ROW_ENTRIES_COUNT_MAX as usize);
    for slot_index in 0..DISCOVERY_ROW_ENTRIES_COUNT_MAX {
        let start = (slot_index * DISCOVERY_ENTRY_BYTES) as usize;
        let end = start + DISCOVERY_ENTRY_BYTES as usize;
        let slot_bytes: &[u8; DISCOVERY_ENTRY_BYTES as usize] = row[start..end]
            .try_into()
            .expect("slot slice equals DISCOVERY_ENTRY_BYTES");

        if slot_bytes.iter().all(|&b| b == 0) {
            verify_discovery_row_zero_padding(row, entries.len() as u32)?;
            break;
        }
        entries.push(DiscoveryEntry::decode(slot_bytes));
    }

    Ok(DecodedDiscoveryRow { entries })
}
