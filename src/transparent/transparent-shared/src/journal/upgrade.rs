//! Read committed v5 packed-segment journal blocks and compute canonical
//! equivalence streams for `journal diff` and verification tooling.

use super::{
    events::EventStoreError as Error,
    format::{implied_events, BlockPayload, IndexedEvents, JournalMode},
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
        let frame = self
            .store
            .frame_at(height)?
            .ok_or_else(|| Error::Invariant("missing v5 block frame".into()))?;
        // `upgrade::Block` and `hash_canonical_block` preserve the frozen
        // canonical receipt schema and do not hash v5 TLV extensions yet. Fail
        // closed if any block or record carries non-empty extensions so the
        // first PR that writes an extension also adds it to diffing.
        if !frame.block_extensions.is_empty() {
            return Err(Error::Invariant(format!(
                "v5 block at height {height} carries non-empty TLV block extensions not yet covered by canonical journal diff"
            )));
        }
        let (events, records, transaction_indices) = match frame.payload {
            BlockPayload::EventsOnly(events) => {
                if entry.record_count != 0 {
                    return Err(Error::Invariant(
                        "nonzero record_count in blocks.idx for EventsOnly journal".into(),
                    ));
                }
                if events.len() as u32 != entry.event_count {
                    return Err(Error::Invariant(
                        "decoded event count disagrees with blocks.idx".into(),
                    ));
                }
                (events, None, Vec::new())
            }
            BlockPayload::FullDetails(sources) => {
                if sources.len() as u32 != entry.record_count {
                    return Err(Error::Invariant(
                        "decoded display record count disagrees with blocks.idx".into(),
                    ));
                }
                if sources.iter().any(|s| !s.extensions.is_empty()) {
                    return Err(Error::Invariant(format!(
                        "v5 block at height {height} carries non-empty TLV record extensions not yet covered by canonical journal diff"
                    )));
                }
                let events =
                    implied_events(height, sources.iter().map(|s| (s.tx_index, &s.record)))?;
                if events.len() as u32 != entry.event_count {
                    return Err(Error::Invariant(
                        "decoded event count disagrees with blocks.idx".into(),
                    ));
                }
                let indices = sources.iter().map(|s| Some(s.tx_index)).collect();
                let raw = sources.into_iter().map(|s| s.record).collect();
                (events, Some(raw), indices)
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
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn snapshot_refuses_v5_non_empty_record_extensions_until_diff_covers_them() {
        use super::super::format::{IndexedDisplayRecord, RecordExtension, RecordExtensions};
        use zakura_pir_protocol::transparent::events::{FeeState, TransactionMetadata, Txid};
        use zakura_pir_protocol::transparent::shard::txid::DisplayOutput;
        use zakura_pir_protocol::transparent::shard::txid_v1::TransparentDisplayRecord;
        use zakura_pir_protocol::transparent::shard::txid_v2x::TransparentDisplayRecordV2x;

        let dir = tempfile::tempdir().unwrap();
        let mut store =
            PackedJournalStore::open(dir.path(), &"00".repeat(32), 1, JournalMode::FullDetails)
                .unwrap();
        let record = TransparentDisplayRecordV2x {
            nsm_burn: 0,
            pq_output_formats: Vec::new(),
            record: TransparentDisplayRecord {
                txid: Txid([7; 32]),
                coinbase: true,
                metadata: TransactionMetadata {
                    fee: FeeState::NotApplicable,
                    transparent_input_count: 0,
                    has_shielded_components: false,
                },
                outputs: vec![DisplayOutput {
                    value: 50_000,
                    script: vec![0x76, 0xa9, 0x14],
                }],
            },
            inputs: Vec::new(),
        };
        let extensions = RecordExtensions::from_entries(vec![RecordExtension {
            tag: 1,
            value: vec![0xaa, 0xbb],
        }])
        .unwrap();
        let indexed = IndexedDisplayRecord::new(0, record, extensions).unwrap();
        store
            .append_details_block(1, BlockHash::from_internal_bytes([1; 32]), &[indexed])
            .unwrap();
        store.commit().unwrap();
        drop(store);

        let snapshot = Snapshot::open(dir.path()).unwrap();
        let err = snapshot
            .block(1)
            .expect_err("non-empty TLV extensions must fail closed in Snapshot::block");
        assert!(err.to_string().contains("non-empty TLV record extensions"));

        // Also verify block-level TLV extensions fail closed even with empty records.
        let block_ext_dir = tempfile::tempdir().unwrap();
        let mut store2 = PackedJournalStore::open(
            block_ext_dir.path(),
            &"00".repeat(32),
            1,
            JournalMode::FullDetails,
        )
        .unwrap();
        let block_ext = RecordExtensions::from_entries(vec![RecordExtension {
            tag: 2,
            value: vec![0xde, 0xad],
        }])
        .unwrap();
        store2
            .append_details_block_with_extensions(
                1,
                BlockHash::from_internal_bytes([2; 32]),
                &[],
                &block_ext,
            )
            .unwrap();
        store2.commit().unwrap();
        drop(store2);

        let snapshot2 = Snapshot::open(block_ext_dir.path()).unwrap();
        let err2 = snapshot2
            .block(1)
            .expect_err("non-empty block TLV extensions must fail closed in Snapshot::block");
        assert!(err2.to_string().contains("non-empty TLV block extensions"));
    }
}
