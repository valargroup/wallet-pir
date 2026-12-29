//! Read committed v5 packed-segment journal blocks and compute canonical
//! equivalence streams for `journal diff` and verification tooling.

use super::{
    events::EventStoreError as Error,
    format::{IndexedEvents, JournalMode},
    packed::{PackedJournalStore, SealedSegmentReport},
};
use sha2::{Digest, Sha256};
use std::path::Path;
use zakura_pir_protocol::transparent::{
    filter::BlockHash, shard::txid_v2x::TransparentDisplayRecordV2x,
};

#[derive(Debug, PartialEq, Eq)]
pub struct Block {
    pub hash: BlockHash,
    pub transaction_indices: Vec<Option<u16>>,
    pub events: IndexedEvents,
    pub records: Option<Vec<TransparentDisplayRecordV2x>>,
}

/// Read-only view over a committed v5 packed-segment journal for diff and
/// verification tooling.
pub struct Snapshot {
    store: PackedJournalStore,
}

impl Snapshot {
    pub fn open(dir: &Path) -> Result<Self, Error> {
        let store = PackedJournalStore::open_existing(dir)?;
        Ok(Self { store })
    }

    pub fn version(&self) -> u16 {
        self.store.version()
    }

    pub fn genesis_hash(&self) -> &str {
        self.store.genesis_hash()
    }

    pub fn start_height(&self) -> u64 {
        self.store.start_height()
    }

    pub fn covered_through(&self) -> Option<u64> {
        self.store.covered_through()
    }

    pub fn block_hash_at(&self, height: u64) -> Option<BlockHash> {
        self.store.block_at(height).map(|b| b.block_hash)
    }

    pub fn details(&self) -> bool {
        self.store.mode() == JournalMode::FullDetails
    }

    pub fn verify_sealed_segments(&self) -> Result<Vec<SealedSegmentReport>, Error> {
        self.store.verify_sealed_segments()
    }

    pub fn verify_active_tail(&self) -> Result<u64, Error> {
        self.store.verify_active_tail()
    }

    pub fn check_anchor(&self, height: u64) -> Result<(), Error> {
        let unchanged = self
            .store
            .block_at(height)
            .map(|entry| self.store.still_committed(height, entry))
            .transpose()?
            .unwrap_or(false);
        if unchanged {
            Ok(())
        } else {
            Err(Error::Invariant(format!(
                "journal changed at height {height}"
            )))
        }
    }

    pub fn block(&self, height: u64) -> Result<Block, Error> {
        let entry = self
            .store
            .block_at(height)
            .ok_or_else(|| Error::Invariant("height outside checkpoint".into()))?;
        let events = self
            .store
            .events_at(height)?
            .ok_or_else(|| Error::Invariant("missing v5 events".into()))?;
        let (records, transaction_indices) = match self.store.mode() {
            JournalMode::EventsOnly => (None, Vec::new()),
            JournalMode::FullDetails => {
                let sources = self.store.display_sources_at(height)?;
                let indices = sources.iter().map(|s| Some(s.tx_index)).collect();
                let raw = sources.into_iter().map(|s| s.record).collect();
                (Some(raw), indices)
            }
        };
        Ok(Block {
            hash: entry.block_hash,
            transaction_indices,
            events,
            records,
        })
    }
}

/// Hashes one committed [`Block`] into the canonical SHA-256 stream shared
/// across v4→v5 migration receipts and v5 `journal diff`.
///
/// The wire encoding is frozen across PR5–PR7 so migration receipts remain
/// reproducible after legacy v3/v4 code is retired.
pub fn hash_canonical_block(
    hasher: &mut Sha256,
    height: u64,
    block: &Block,
    include_positions: bool,
) -> Result<(), Error> {
    hasher.update(height.to_le_bytes());
    hasher.update(block.hash.internal_bytes());
    hasher.update((block.events.len() as u64).to_le_bytes());
    for (key, event) in &block.events {
        hasher.update([u8::from(key.is_pq())]);
        let raw_key = key.raw_bytes();
        hasher.update((raw_key.len() as u32).to_le_bytes());
        hasher.update(raw_key);
        let raw_event = event.to_bytes()?;
        hasher.update((raw_event.len() as u16).to_le_bytes());
        hasher.update(&raw_event);
    }
    match &block.records {
        None => hasher.update([0u8]),
        Some(records) => {
            if records.len() != block.transaction_indices.len() {
                return Err(Error::Invariant(format!(
                    "display record count ({}) disagrees with transaction index count ({}) at height {height}",
                    records.len(),
                    block.transaction_indices.len()
                )));
            }
            hasher.update([1u8]);
            hasher.update((records.len() as u64).to_le_bytes());
            for (record, idx) in records.iter().zip(&block.transaction_indices) {
                hasher.update(record.record.txid.0);
                let encoded = record
                    .encode()
                    .map_err(|error| Error::Invariant(error.to_string()))?;
                hasher.update((encoded.len() as u32).to_le_bytes());
                hasher.update(&encoded);
                if include_positions {
                    match idx {
                        Some(pos) => {
                            hasher.update([1u8]);
                            hasher.update(pos.to_le_bytes());
                        }
                        None => hasher.update([0u8]),
                    }
                }
            }
        }
    }
    Ok(())
}
