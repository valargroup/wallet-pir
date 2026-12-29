//! A zero-copy-sealed journal snapshot that publication builds read while
//! ingest keeps appending to the v5 journal itself.

use zakura_pir_protocol::transparent::events as transparent_events;
use zakura_pir_publisher::transparent as transparent_shard;
use zakura_pir_publisher::transparent::filter as transparent_filter;

use crate::ingest::journal::{DisplayJournal, EventJournal};
use crate::BoxError;
use std::path::Path;
use transparent_events::TransparentEvent;
use transparent_filter::{LookupKey, ShardMap};
use transparent_shared::journal::events::{BlockEntry, EventStoreError};
use transparent_shared::journal::packed::{PackedJournalSnapshot, PackedJournalStore};

/// Immutable, reorg-isolated journal snapshot backed by [`PackedJournalSnapshot`].
///
/// Sealed segments below the open tail are pinned through open read-only file
/// descriptors zero-copy (rollback replaces truncated segments via copy-on-write
/// rename, never mutating sealed inodes in place), and the open tail segment's
/// suffix is copied into an anonymous temporary file under `temp_dir`.
pub struct Snapshot {
    inner: PackedJournalSnapshot,
}

impl Snapshot {
    /// The last journal height the snapshot covers.
    pub fn end(&self) -> u64 {
        self.inner.end()
    }

    /// Captures the journal suffix `previous` does not cover as sealed, using
    /// `temp_dir` for the anonymous tail-segment copy.
    pub fn capture(
        store: &PackedJournalStore,
        previous: &ShardMap,
        temp_dir: &Path,
    ) -> Result<Self, BoxError> {
        let end = store.covered_through().ok_or("empty journal")?;
        let mut first = store.start_height();
        let mut anchors = Vec::with_capacity(previous.shards.len());
        for entry in &previous.shards {
            anchors.push(entry.end_height);
        }
        for entry in &previous.shards {
            if !entry.sealed
                || entry.end_height > end
                || store
                    .block_at(entry.end_height)
                    .is_none_or(|b| b.block_hash.to_display_hex() != entry.terminal_block_hash)
            {
                break;
            }
            first = entry.end_height + 1;
        }
        let inner = store.capture_snapshot(first, &anchors, temp_dir)?;
        Ok(Self { inner })
    }
}

impl EventJournal for Snapshot {
    fn journal_version(&self) -> u16 {
        self.inner.version()
    }
    fn genesis_hash(&self) -> &str {
        self.inner.genesis_hash()
    }
    fn start_height(&self) -> u64 {
        self.inner.start_height()
    }
    fn covered_through(&self) -> Option<u64> {
        Some(self.inner.end())
    }
    fn events_stored(&self) -> u64 {
        self.inner.events_stored()
    }
    fn block_at(&self, height: u64) -> Option<BlockEntry> {
        self.inner.block_at(height).map(|entry| BlockEntry {
            block_hash: entry.block_hash,
            offset: entry.frame_offset,
            event_count: u64::from(entry.event_count),
        })
    }
    fn events_at(
        &self,
        height: u64,
    ) -> Result<Option<Vec<(LookupKey, TransparentEvent)>>, EventStoreError> {
        self.inner.events_at(height)
    }
}

impl DisplayJournal for Snapshot {
    fn display_at(
        &self,
        height: u64,
    ) -> Result<Vec<transparent_shard::txid::DisplayRecord>, EventStoreError> {
        self.inner.display_at(height)
    }
}
