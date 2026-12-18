//! Read committed journal blocks in current types without enabling legacy
//! journals for publication or ingest.
use super::{
    display_journal::{self, Envelope, IndexedEvents, V2X_DIR},
    events::{EventStore, EventStoreError as Error},
    v3,
};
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

pub const UPGRADE: JournalUpgrade = JournalUpgrade {
    from: 3,
    to: 4,
    path: UpgradePath::Convert,
    new_data_from: Some(Activation::Nu8),
};

#[derive(Debug, PartialEq, Eq)]
pub struct Block {
    pub hash: BlockHash,
    pub transaction_indices: Vec<Option<u16>>,
    pub events: IndexedEvents,
    pub records: Option<Vec<TransparentDisplayRecordV2x>>,
}

pub struct Snapshot {
    store: EventStore,
    details: bool,
    legacy_history: bool,
}

impl Snapshot {
    pub fn open(dir: &Path) -> Result<Self, Error> {
        let store = EventStore::open_reader(dir, true)?;
        let details = dir.join(V2X_DIR).try_exists()?;
        let legacy_history = store.version() == 3 && dir.join("display-v1").try_exists()?;
        Ok(Self {
            store,
            details,
            legacy_history,
        })
    }

    pub fn store(&self) -> &EventStore {
        &self.store
    }

    pub fn details(&self) -> bool {
        self.details
    }

    pub fn check_anchor(&self, height: u64) -> Result<(), Error> {
        if let Some(entry) = self.store.block_at(height) {
            if self.store.still_committed(height, entry)? {
                return Ok(());
            }
        }
        Err(Error::Invariant(format!(
            "journal changed at height {height}"
        )))
    }

    pub fn block(&self, height: u64) -> Result<Block, Error> {
        let store = &self.store;
        let hash = store
            .block_at(height)
            .ok_or_else(|| Error::Invariant("height outside checkpoint".into()))?
            .block_hash;
        let mut events = store.events_at(height)?.expect("covered height");
        let dir = store.directory();
        let mut extra = Vec::new();
        let records = if self.details {
            if store.version() == 3 {
                let (records, oversized) =
                    display_journal::read_envelope(dir, hash, Envelope::LegacyDetails, v3::lift)?;
                extra = oversized;
                Some(records)
            } else {
                Some(display_journal::read_sources(dir, hash)?)
            }
        } else {
            if self.legacy_history
                && dir
                    .join("display-v1")
                    .join(format!("{}.bin", hash.to_display_hex()))
                    .try_exists()?
            {
                extra =
                    display_journal::read_envelope(dir, hash, Envelope::LegacyHistory, |_, _| {
                        Ok(())
                    })?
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
                TransparentEvent::Receive(r) => (r.transaction_index, false, r.output_index),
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn current_version_declares_its_upgrade() {
        assert_eq!(UPGRADE.to, super::super::events::STORE_VERSION);
        assert_eq!(UPGRADE.from + 1, UPGRADE.to);
        if let UpgradePath::Rebuild { reason } = UPGRADE.path {
            assert!(!reason.trim().is_empty());
        }
    }
}
