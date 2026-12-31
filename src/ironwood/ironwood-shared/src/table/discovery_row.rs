//! Payment Discovery `8,192 B` row codec (`4 × 1,858 B` slots + `760 B` trailing
//! `0x00` pad) with canonical `(tag, height, tx_index, action_index)` sorting (grouping
//! entries by their leading 16-byte [`DiscoveryLookup`] prefix, then `cmx`-bound suffix,
//! then chain ordinal) and strict empty-slot (`height > 0`) / negative-space verification.

use super::discovery_entry::DiscoveryEntry;
use super::discovery_tag::{DiscoveryLookup, DiscoveryTag};
use crate::error::ProtocolError;
use crate::protocol::{
    DISCOVERY_ENTRY_BYTES, DISCOVERY_ROW_ENTRIES_COUNT_MAX, ROW_BYTES, TABLE_BYTES,
    TABLE_ROWS_COUNT,
};

/// Encodes `0..=4` valid (`height > 0`) [`DiscoveryEntry`] items into a canonical `8,192`-byte
/// discovery PIR row, sorted strictly ascending by `(tag, height, tx_index, action_index)`, with
/// strict `0x00` padding on unoccupied slots and trailing `760` bytes (`7,432..8,192`).
pub fn encode_discovery_row(
    row_out: &mut [u8; ROW_BYTES as usize],
    entries: &[DiscoveryEntry],
) -> Result<(), ProtocolError> {
    if entries.len() > DISCOVERY_ROW_ENTRIES_COUNT_MAX as usize {
        return Err(ProtocolError::InvalidDiscoveryRowCount {
            entries_count: entries.len() as u32,
        });
    }

    let mut order: Vec<usize> = (0..entries.len()).collect();
    for entry in entries {
        if !entry.is_valid_non_empty() {
            return Err(ProtocolError::DiscoveryNonCanonicalOrder {
                reason: "occupied discovery entry must have height > 0",
            });
        }
    }
    order.sort_by_key(|&idx| entries[idx].sort_key());
    for pair in order.windows(2) {
        if entries[pair[0]].sort_key() == entries[pair[1]].sort_key() {
            return Err(ProtocolError::DiscoveryNonCanonicalOrder {
                reason: "duplicate discovery entry sort key in row",
            });
        }
    }

    row_out.fill(0u8);
    for (slot_idx, &entry_idx) in order.iter().enumerate() {
        let start = slot_idx * DISCOVERY_ENTRY_BYTES as usize;
        let end = start + DISCOVERY_ENTRY_BYTES as usize;
        let slot_buf: &mut [u8; DISCOVERY_ENTRY_BYTES as usize] = (&mut row_out[start..end])
            .try_into()
            .expect("slot slice equals DISCOVERY_ENTRY_BYTES");
        entries[entry_idx].encode_into(slot_buf);
    }

    Ok(())
}

/// Verifies strict `0x00` padding on one `8,192`-byte Discovery row across all
/// unoccupied slots (`occupied_slots_count..4`) and trailing `760` bytes (`7,432..8,192`).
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

/// Verifies exact 32 MiB byte length and strict `0x00` padding across an entire
/// Discovery PIR table given per-row occupancy counts (`0..=4` for each of the `4,096` rows).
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

/// Decoded contents of one verified `8,192`-byte Discovery PIR row (`0..=4` sorted entries).
#[derive(Clone, Eq, PartialEq, Debug)]
pub struct DecodedDiscoveryRow {
    entries: Vec<DiscoveryEntry>,
}

impl DecodedDiscoveryRow {
    /// Returns the number of occupied entries decoded from this discovery row (`0..=4`).
    #[inline]
    pub fn occupied_slots_count(&self) -> u32 {
        self.entries.len() as u32
    }

    /// Returns the `slot_index`-th entry if occupied.
    pub fn entry(&self, slot_index: u32) -> Option<&DiscoveryEntry> {
        self.entries.get(slot_index as usize)
    }

    /// Returns all occupied entries in canonical sorted slot order.
    pub fn entries(&self) -> &[DiscoveryEntry] {
        &self.entries
    }

    /// Iterates over all occupied entries in the row whose leading 16-byte lookup prefix
    /// matches `expected_lookup`. Callers must verify the full 32-byte `entry.tag` locally
    /// once `entry.cmx` is extracted from the returned candidate.
    pub fn matching_entries(
        &self,
        expected_lookup: DiscoveryLookup,
    ) -> impl Iterator<Item = &DiscoveryEntry> {
        self.entries
            .iter()
            .filter(move |entry| entry.tag.matches_lookup(expected_lookup))
    }
}

/// Decodes a decrypted `8,192`-byte Discovery PIR row, enforcing contiguous slot
/// packing, non-zero tags, ascending `(tag, height, tx_index, action_index)` order, and strict
/// `0x00` negative-space padding on unoccupied slots and trailing `760` bytes.
pub fn decode_discovery_row(
    row: &[u8; ROW_BYTES as usize],
) -> Result<DecodedDiscoveryRow, ProtocolError> {
    verify_discovery_row_zero_padding(row, DISCOVERY_ROW_ENTRIES_COUNT_MAX)?;

    let mut entries = Vec::with_capacity(DISCOVERY_ROW_ENTRIES_COUNT_MAX as usize);
    let mut prev_sort_key: Option<(DiscoveryTag, u32, u32, u32)> = None;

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

        let entry = DiscoveryEntry::decode(slot_bytes);
        if !entry.is_valid_non_empty() {
            return Err(ProtocolError::DiscoveryNonCanonicalOrder {
                reason: "decoded occupied discovery entry has height == 0",
            });
        }
        let sort_key = entry.sort_key();
        if let Some(prev) = prev_sort_key {
            if sort_key <= prev {
                return Err(ProtocolError::DiscoveryNonCanonicalOrder {
                    reason: "discovery row entries are not strictly sorted by (tag, height, tx_index, action_index)",
                });
            }
        }
        prev_sort_key = Some(sort_key);
        entries.push(entry);
    }

    Ok(DecodedDiscoveryRow { entries })
}
