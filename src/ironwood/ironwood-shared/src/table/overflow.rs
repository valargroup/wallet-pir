//! Lossless canonical per-span Discovery overflow payload codec and verification.

use super::discovery_entry::DiscoveryEntry;
use crate::error::ProtocolError;
use crate::protocol::{
    DISCOVERY_ENTRY_BYTES, DISCOVERY_OVERFLOW_BYTES_MAX, DISCOVERY_SPAN_ENTRIES_HARD_MAX,
};

/// Encodes a span's lossless overflow entries into canonical concatenated `1,132`-byte records.
///
/// Enforces the per-span hard bound (`<= DISCOVERY_SPAN_ENTRIES_HARD_MAX`), non-zero entries,
/// and strictly increasing canonical chain coordinates `(height, tx_index, action_index)`.
pub fn encode_discovery_overflow(entries: &[DiscoveryEntry]) -> Result<Vec<u8>, ProtocolError> {
    if entries.len() > DISCOVERY_SPAN_ENTRIES_HARD_MAX as usize {
        return Err(ProtocolError::InvalidLength {
            context: "Discovery overflow count",
            expected_bytes: DISCOVERY_OVERFLOW_BYTES_MAX,
            actual_bytes: (entries.len() as u64) * u64::from(DISCOVERY_ENTRY_BYTES),
        });
    }
    let entry_len = DISCOVERY_ENTRY_BYTES as usize;
    let mut out = vec![0u8; entries.len() * entry_len];
    let mut prev_coord: Option<(u32, u32, u32)> = None;
    for (idx, entry) in entries.iter().enumerate() {
        let coord = (entry.height, entry.tx_index, entry.action_index);
        if entry.is_all_zero() || prev_coord.is_some_and(|prev| coord <= prev) {
            return Err(ProtocolError::InvalidOpaquePayloadBundle {
                reason:
                    "overflow entries must be non-zero and strictly ordered by chain coordinates",
            });
        }
        prev_coord = Some(coord);
        let start = idx * entry_len;
        let slot: &mut [u8; DISCOVERY_ENTRY_BYTES as usize] = (&mut out
            [start..(start + entry_len)])
            .try_into()
            .expect("overflow slot equals DISCOVERY_ENTRY_BYTES");
        entry.encode_into(slot);
    }
    Ok(out)
}

/// Decodes and validates a span's lossless public overflow payload (`expected_count * 1,132 B`).
///
/// Fails closed on excess count, byte-length mismatch, all-zero records, heights outside
/// `[start_height, end_height]`, or non-monotonic `(height, tx_index, action_index)` order.
pub fn decode_discovery_overflow(
    bytes: &[u8],
    expected_count: u32,
    start_height: u32,
    end_height: u32,
) -> Result<Vec<DiscoveryEntry>, ProtocolError> {
    if expected_count > DISCOVERY_SPAN_ENTRIES_HARD_MAX {
        return Err(ProtocolError::InvalidLength {
            context: "Discovery overflow count",
            expected_bytes: DISCOVERY_OVERFLOW_BYTES_MAX,
            actual_bytes: u64::from(expected_count) * u64::from(DISCOVERY_ENTRY_BYTES),
        });
    }
    let expected_bytes = expected_count * DISCOVERY_ENTRY_BYTES;
    if bytes.len() != expected_bytes as usize {
        return Err(ProtocolError::InvalidLength {
            context: "Discovery overflow payload",
            expected_bytes,
            actual_bytes: bytes.len() as u64,
        });
    }

    let entry_len = DISCOVERY_ENTRY_BYTES as usize;
    let mut out = Vec::with_capacity(expected_count as usize);
    let mut prev_coord: Option<(u32, u32, u32)> = None;
    for idx in 0..expected_count as usize {
        let start = idx * entry_len;
        let slot: &[u8; DISCOVERY_ENTRY_BYTES as usize] = bytes[start..(start + entry_len)]
            .try_into()
            .expect("overflow slice equals DISCOVERY_ENTRY_BYTES");
        let entry = DiscoveryEntry::decode(slot);
        let coord = (entry.height, entry.tx_index, entry.action_index);
        if entry.is_all_zero()
            || entry.height < start_height
            || entry.height > end_height
            || prev_coord.is_some_and(|prev| coord <= prev)
        {
            return Err(ProtocolError::InvalidOpaquePayloadBundle {
                reason: "invalid or non-canonical discovery overflow entry",
            });
        }
        prev_coord = Some(coord);
        out.push(entry);
    }
    Ok(out)
}
