//! Read committed journal blocks in current types across journal versions
//! (v3, v4, and v5) without enabling legacy journals for publication or ingest.

use super::{
    display_journal::{self, Envelope, IndexedEvents, V2X_DIR},
    events::{EventStore, EventStoreError as Error},
    format::{implied_events, BlockPayload, JournalMode, V5_STORE_VERSION},
    packed::{PackedJournalStore, SealedSegmentReport},
    v3,
};
use sha2::{Digest, Sha256};
use std::path::Path;
use zakura_pir_protocol::transparent::{
    events::{check_transaction_consistency, TransparentEvent},
    filter::BlockHash,
    shard::txid_v2x::TransparentDisplayRecordV2x,
};

pub enum UpgradePath {
    Convert,
    Rederive,
    Rebuild { reason: &'static str },
}

pub enum Activation {
    Nu8,
}

pub struct JournalUpgrade {
    pub from: u16,
    pub to: u16,
    pub path: UpgradePath,
    pub new_data_from: Option<Activation>,
}

/// Legacy v3 → v4 conversion descriptor (NU8 PQ activation).
pub const UPGRADE: JournalUpgrade = JournalUpgrade {
    from: 3,
    to: 4,
    path: UpgradePath::Convert,
    new_data_from: Some(Activation::Nu8),
};

/// v4 → v5 conversion descriptor (flat sidecars → packed range segments).
pub const V5_UPGRADE: JournalUpgrade = JournalUpgrade {
    from: 4,
    to: V5_STORE_VERSION,
    path: UpgradePath::Convert,
    new_data_from: None,
};

#[derive(Debug, PartialEq, Eq)]
pub struct Block {
    pub hash: BlockHash,
    pub transaction_indices: Vec<Option<u16>>,
    pub events: IndexedEvents,
    pub records: Option<Vec<TransparentDisplayRecordV2x>>,
}

#[derive(serde::Deserialize)]
struct VersionProbe {
    version: u16,
}

enum SnapshotBackend {
    Legacy {
        store: EventStore,
        details: bool,
        legacy_history: bool,
    },
    Packed(Box<PackedJournalStore>),
}

/// Read-only, version-agnostic view over a v3, v4, or v5 journal for upgrade,
/// diff, and verification tooling.
pub struct Snapshot {
    backend: SnapshotBackend,
}

impl Snapshot {
    pub fn open(dir: &Path) -> Result<Self, Error> {
        let meta_path = dir.join("meta.json");
        if !meta_path.exists() {
            return Err(Error::Invariant(format!(
                "{} holds no event journal",
                dir.display()
            )));
        }
        let probe: VersionProbe = serde_json::from_slice(&std::fs::read(&meta_path)?)?;
        if probe.version == V5_STORE_VERSION {
            let store = PackedJournalStore::open_existing(dir)?;
            return Ok(Self {
                backend: SnapshotBackend::Packed(Box::new(store)),
            });
        }
        let store = EventStore::open_reader(dir, true)?;
        let details = dir.join(V2X_DIR).try_exists()?;
        let legacy_history = store.version() == 3 && dir.join("display-v1").try_exists()?;
        Ok(Self {
            backend: SnapshotBackend::Legacy {
                store,
                details,
                legacy_history,
            },
        })
    }

    pub fn version(&self) -> u16 {
        match &self.backend {
            SnapshotBackend::Legacy { store, .. } => store.version(),
            SnapshotBackend::Packed(store) => store.version(),
        }
    }

    pub fn genesis_hash(&self) -> &str {
        match &self.backend {
            SnapshotBackend::Legacy { store, .. } => store.genesis_hash(),
            SnapshotBackend::Packed(store) => store.genesis_hash(),
        }
    }

    pub fn start_height(&self) -> u64 {
        match &self.backend {
            SnapshotBackend::Legacy { store, .. } => store.start_height(),
            SnapshotBackend::Packed(store) => store.start_height(),
        }
    }

    pub fn covered_through(&self) -> Option<u64> {
        match &self.backend {
            SnapshotBackend::Legacy { store, .. } => store.covered_through(),
            SnapshotBackend::Packed(store) => store.covered_through(),
        }
    }

    pub fn block_hash_at(&self, height: u64) -> Option<BlockHash> {
        match &self.backend {
            SnapshotBackend::Legacy { store, .. } => store.block_at(height).map(|b| b.block_hash),
            SnapshotBackend::Packed(store) => store.block_at(height).map(|b| b.block_hash),
        }
    }

    pub fn details(&self) -> bool {
        match &self.backend {
            SnapshotBackend::Legacy { details, .. } => *details,
            SnapshotBackend::Packed(store) => store.mode() == JournalMode::FullDetails,
        }
    }

    pub fn verify_sealed_segments(&self) -> Result<Vec<SealedSegmentReport>, Error> {
        match &self.backend {
            SnapshotBackend::Legacy { .. } => Ok(Vec::new()),
            SnapshotBackend::Packed(store) => store.verify_sealed_segments(),
        }
    }

    pub fn verify_active_tail(&self) -> Result<u64, Error> {
        match &self.backend {
            SnapshotBackend::Legacy { .. } => Ok(0),
            SnapshotBackend::Packed(store) => store.verify_active_tail(),
        }
    }

    pub fn check_anchor(&self, height: u64) -> Result<(), Error> {
        let unchanged = match &self.backend {
            SnapshotBackend::Legacy { store, .. } => store
                .block_at(height)
                .map(|entry| store.still_committed(height, entry))
                .transpose()?
                .unwrap_or(false),
            SnapshotBackend::Packed(store) => store
                .block_at(height)
                .map(|entry| store.still_committed(height, entry))
                .transpose()?
                .unwrap_or(false),
        };
        if unchanged {
            Ok(())
        } else {
            Err(Error::Invariant(format!(
                "journal changed at height {height}"
            )))
        }
    }

    pub fn block(&self, height: u64) -> Result<Block, Error> {
        match &self.backend {
            SnapshotBackend::Packed(store) => {
                let entry = store
                    .block_at(height)
                    .ok_or_else(|| Error::Invariant("height outside checkpoint".into()))?;
                let frame = store
                    .frame_at(height)?
                    .ok_or_else(|| Error::Invariant("missing v5 block frame".into()))?;
                // `upgrade::Block` and `hash_canonical_block` match the v3/v4
                // canonical schema and do not hash v5 TLV extensions yet. Fail
                // closed if any block or record carries non-empty extensions so
                // the first PR that writes an extension also adds it to diffing.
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
                        let events = implied_events(
                            height,
                            sources.iter().map(|s| (s.tx_index, &s.record)),
                        )?;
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
            SnapshotBackend::Legacy {
                store,
                details,
                legacy_history,
            } => {
                let hash = store
                    .block_at(height)
                    .ok_or_else(|| Error::Invariant("height outside checkpoint".into()))?
                    .block_hash;
                let mut events = store.events_at(height)?.expect("covered height");
                let dir = store.directory();
                let mut extra = Vec::new();
                let records = if *details {
                    if store.version() == 3 {
                        let (records, oversized) = display_journal::read_envelope(
                            dir,
                            hash,
                            Envelope::LegacyDetails,
                            v3::lift,
                        )?;
                        extra = oversized;
                        Some(records)
                    } else {
                        Some(display_journal::read_sources(dir, hash)?)
                    }
                } else {
                    if *legacy_history
                        && dir
                            .join("display-v1")
                            .join(format!("{}.bin", hash.to_display_hex()))
                            .try_exists()?
                    {
                        extra = display_journal::read_envelope(
                            dir,
                            hash,
                            Envelope::LegacyHistory,
                            |_, _| Ok(()),
                        )?
                        .1;
                    }
                    None
                };
                if !extra.is_empty() {
                    if extra
                        .iter()
                        .any(|(_, event)| u64::from(event.height()) != height)
                    {
                        return Err(Error::Invariant("oversized event has wrong height".into()));
                    }
                    events.extend(extra);
                    // v3 split long scripts out of the normal output-then-input order.
                    events.sort_by_key(|(_, event)| match event {
                        TransparentEvent::Receive(r) => {
                            (r.transaction_index, false, r.output_index)
                        }
                        TransparentEvent::Spend(s) => (s.transaction_index, true, s.input_index),
                    });
                }
                check_transaction_consistency(events.iter().map(|(_, event)| event))?;
                let transaction_indices = if let Some(records) = &records {
                    display_journal::validate_events(records, &events)?;
                    super::positions::read(dir, hash, records, &events)?
                } else {
                    Vec::new()
                };
                Ok(Block {
                    hash,
                    events,
                    records,
                    transaction_indices,
                })
            }
        }
    }
}

/// Hashes one committed [`Block`] into a canonical SHA-256 stream shared across
/// `journal upgrade` and `journal diff`.
///
/// When `include_positions` is `true`, each display record's optional `tx_index`
/// is hashed into the stream (`stream_sha256`). When `false`, positions are
/// omitted (`content_sha256`) so a v4 source with unresolved eventless positions
/// can still prove content equivalence against a node-completed v5 destination.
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
    fn current_version_declares_its_upgrade() {
        assert_eq!(UPGRADE.to, super::super::events::STORE_VERSION);
        assert_eq!(UPGRADE.from + 1, UPGRADE.to);
        assert_eq!(V5_UPGRADE.from, super::super::events::STORE_VERSION);
        assert_eq!(V5_UPGRADE.to, V5_STORE_VERSION);
        if let UpgradePath::Rebuild { reason } = UPGRADE.path {
            assert!(!reason.trim().is_empty());
        }
    }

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
