//! Stable, read-only journal capabilities used by publication builders.
use transparent_shared::journal::events::{BlockEntry, EventStore, EventStoreError};
use transparent_shared::journal::packed::{PackedJournalSnapshot, PackedJournalStore};
use zakura_pir_protocol::transparent::events as transparent_events;
use zakura_pir_publisher::transparent as transparent_shard;
use zakura_pir_publisher::transparent::filter::LookupKey;

/// Immutable journal view used by both the one-shot tool and controller snapshots.
pub trait EventJournal {
    fn journal_version(&self) -> u16;
    fn genesis_hash(&self) -> &str;
    fn start_height(&self) -> u64;
    fn covered_through(&self) -> Option<u64>;
    fn events_stored(&self) -> u64;
    fn block_at(&self, height: u64) -> Option<BlockEntry>;
    fn events_at(
        &self,
        height: u64,
    ) -> Result<Option<Vec<(LookupKey, transparent_events::TransparentEvent)>>, EventStoreError>;
}
impl EventJournal for EventStore {
    fn journal_version(&self) -> u16 {
        self.version()
    }
    fn genesis_hash(&self) -> &str {
        self.genesis_hash()
    }
    fn start_height(&self) -> u64 {
        self.start_height()
    }
    fn covered_through(&self) -> Option<u64> {
        self.covered_through()
    }
    fn events_stored(&self) -> u64 {
        self.events_stored()
    }
    fn block_at(&self, height: u64) -> Option<BlockEntry> {
        self.block_at(height)
    }
    fn events_at(
        &self,
        height: u64,
    ) -> Result<Option<Vec<(LookupKey, transparent_events::TransparentEvent)>>, EventStoreError>
    {
        self.events_at(height)
    }
}

impl EventJournal for PackedJournalStore {
    fn journal_version(&self) -> u16 {
        self.version()
    }
    fn genesis_hash(&self) -> &str {
        self.genesis_hash()
    }
    fn start_height(&self) -> u64 {
        self.start_height()
    }
    fn covered_through(&self) -> Option<u64> {
        self.covered_through()
    }
    fn events_stored(&self) -> u64 {
        self.events_stored()
    }
    fn block_at(&self, height: u64) -> Option<BlockEntry> {
        self.block_at(height).map(|entry| BlockEntry {
            block_hash: entry.block_hash,
            offset: entry.frame_offset,
            event_count: u64::from(entry.event_count),
        })
    }
    fn events_at(
        &self,
        height: u64,
    ) -> Result<Option<Vec<(LookupKey, transparent_events::TransparentEvent)>>, EventStoreError>
    {
        self.events_at(height)
    }
}

impl EventJournal for PackedJournalSnapshot {
    fn journal_version(&self) -> u16 {
        self.version()
    }
    fn genesis_hash(&self) -> &str {
        self.genesis_hash()
    }
    fn start_height(&self) -> u64 {
        self.start_height()
    }
    fn covered_through(&self) -> Option<u64> {
        Some(self.end())
    }
    fn events_stored(&self) -> u64 {
        self.events_stored()
    }
    fn block_at(&self, height: u64) -> Option<BlockEntry> {
        self.block_at(height).map(|entry| BlockEntry {
            block_hash: entry.block_hash,
            offset: entry.frame_offset,
            event_count: u64::from(entry.event_count),
        })
    }
    fn events_at(
        &self,
        height: u64,
    ) -> Result<Option<Vec<(LookupKey, transparent_events::TransparentEvent)>>, EventStoreError>
    {
        self.events_at(height)
    }
}

/// A committed journal view; retained as the public builder contract.
pub use EventJournal as Journal;

/// A journal that also retains validated transaction-detail records.
pub trait DisplayJournal: EventJournal {
    fn display_at(
        &self,
        height: u64,
    ) -> Result<Vec<transparent_shard::txid::DisplayRecord>, EventStoreError>;
}
impl DisplayJournal for EventStore {
    fn display_at(
        &self,
        height: u64,
    ) -> Result<Vec<transparent_shard::txid::DisplayRecord>, EventStoreError> {
        self.display_at(height)
    }
}
impl DisplayJournal for PackedJournalStore {
    fn display_at(
        &self,
        height: u64,
    ) -> Result<Vec<transparent_shard::txid::DisplayRecord>, EventStoreError> {
        self.display_at(height)
    }
}
impl DisplayJournal for PackedJournalSnapshot {
    fn display_at(
        &self,
        height: u64,
    ) -> Result<Vec<transparent_shard::txid::DisplayRecord>, EventStoreError> {
        self.display_at(height)
    }
}
