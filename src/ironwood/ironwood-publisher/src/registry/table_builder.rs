//! Dense 32 MiB PKI PIR table buffer assembly, block action ordering bounds,
//! table lifecycle tracking, and 2-slot retained publication ring.

use ironwood_shared::{
    sha256_bytes, verify_table_zero_padding, write_data_entry_slot, DATA_ROW_ENTRIES_COUNT_MAX,
    DATA_TABLE_ENTRIES_COUNT_MAX, PUBLICATIONS_RETAINED_COUNT, ROW_BYTES, TABLE_BYTES,
};

use super::types::{BlockAction, PublishedRegistrySnapshot, PublishedTableMeta, StoredEntry};
use crate::error::RegistryError;

/// Per-table closure, finality digest, and reorg-invalidation state.
#[derive(Copy, Clone, Eq, PartialEq, Default, Debug)]
pub(super) struct TableLifecycle {
    pub(super) close_height: Option<u32>,
    pub(super) finalized_rows_sha256: Option<[u8; 32]>,
    pub(super) invalidated_by_reorg: bool,
}

/// 2-slot retained publication ring (`[active, previous]`) for PKI snapshots.
pub(super) struct RetainedRegistryRing {
    slots: [Option<PublishedRegistrySnapshot>; PUBLICATIONS_RETAINED_COUNT as usize],
    active_idx: Option<usize>,
}

impl RetainedRegistryRing {
    pub(super) fn new() -> Self {
        Self {
            slots: [None, None],
            active_idx: None,
        }
    }

    pub(super) fn active(&self) -> Option<&PublishedRegistrySnapshot> {
        let idx = self.active_idx?;
        self.slots[idx].as_ref()
    }

    pub(super) fn previous(&self) -> Option<&PublishedRegistrySnapshot> {
        let idx = self.active_idx?;
        self.slots[1 - idx].as_ref()
    }

    pub(super) fn push(
        &mut self,
        snapshot: PublishedRegistrySnapshot,
    ) -> &PublishedRegistrySnapshot {
        let next_idx = match self.active_idx {
            None => 0,
            Some(active) => 1 - active,
        };
        self.slots[next_idx] = Some(snapshot);
        self.active_idx = Some(next_idx);
        self.slots[next_idx]
            .as_ref()
            .expect("just inserted snapshot")
    }
}

/// Validates strict ascending `(tx_index, action_index)` order and aggregate byte limit.
pub(super) fn validate_block_actions_bounds(
    actions: &[BlockAction<'_>],
    limit_bytes: u32,
) -> Result<(), RegistryError> {
    let mut total_opaque_bytes = 0u64;
    let mut prev_coord: Option<(u32, u32)> = None;

    for action in actions {
        let curr_coord = (action.tx_index, action.action_index);
        if let Some((prev_tx, prev_action)) = prev_coord {
            if curr_coord <= (prev_tx, prev_action) {
                return Err(RegistryError::NonCanonicalActionOrder {
                    prev_tx_index: prev_tx,
                    prev_action_index: prev_action,
                    curr_tx_index: action.tx_index,
                    curr_action_index: action.action_index,
                });
            }
        }
        prev_coord = Some(curr_coord);

        total_opaque_bytes = total_opaque_bytes.saturating_add(action.opaque_bytes.len() as u64);
        if total_opaque_bytes > u64::from(limit_bytes) {
            return Err(RegistryError::BlockOpaqueBytesExceeded {
                block_opaque_bytes: total_opaque_bytes,
                limit_bytes,
            });
        }
    }
    Ok(())
}

/// Computes the populated entry count (`0..=20,480`) for `table_index` given `total_entries_count`.
pub(super) fn table_entries_count_for_total(total_entries_count: u64, table_index: u32) -> u32 {
    let table_start = u64::from(table_index) * u64::from(DATA_TABLE_ENTRIES_COUNT_MAX);
    if total_entries_count <= table_start {
        0
    } else {
        (total_entries_count - table_start).min(u64::from(DATA_TABLE_ENTRIES_COUNT_MAX)) as u32
    }
}

/// Materializes (or incrementally extends) a canonical 32 MiB PKI PIR table buffer,
/// verifies strict `0x00` padding across all unoccupied slots and trailing row bytes,
/// and returns `(table_bytes, rows_sha256)`.
pub(super) fn build_registry_table_buffer(
    entries: &[StoredEntry],
    genesis_hash: [u8; 32],
    table_index: u32,
    entries_count: u32,
    prev_meta: Option<&PublishedTableMeta>,
    invalidated_by_reorg: bool,
) -> Result<(Vec<u8>, [u8; 32]), RegistryError> {
    let (mut buffer, write_start) = match prev_meta {
        Some(prev) if !invalidated_by_reorg && prev.entries_count < entries_count => {
            ((*prev.rows).clone(), prev.entries_count)
        }
        _ => (vec![0u8; TABLE_BYTES as usize], 0),
    };

    let table_base_rank = u64::from(table_index) * u64::from(DATA_TABLE_ENTRIES_COUNT_MAX);
    let row_bytes_usize = ROW_BYTES as usize;

    for local_rank in write_start..entries_count {
        let global_rank = (table_base_rank + u64::from(local_rank)) as usize;
        let row_index = local_rank / DATA_ROW_ENTRIES_COUNT_MAX;
        let slot_index = local_rank % DATA_ROW_ENTRIES_COUNT_MAX;
        let row_start = (row_index as usize) * row_bytes_usize;
        let row_buf: &mut [u8; ROW_BYTES as usize] = (&mut buffer
            [row_start..(row_start + row_bytes_usize)])
            .try_into()
            .expect("row slice equals ROW_BYTES");

        let entry = &entries[global_rank];
        write_data_entry_slot(
            row_buf,
            table_index,
            row_index,
            slot_index,
            &entry.digest,
            &entry.ek,
            &genesis_hash,
        )?;
    }

    verify_table_zero_padding(&buffer, entries_count)?;
    let sha = sha256_bytes(&buffer);
    Ok((buffer, sha))
}
