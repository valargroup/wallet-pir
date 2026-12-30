//! Durable manifest types for the 2-slot `[active, previous]` Ironwood
//! publication ring, split catch-up gates, chunks, rank index, spill files,
//! and finality immutability validators.

use pir_publication::ObjectReference;
use serde::{Deserialize, Serialize};

use super::error::StoreError;
use crate::protocol::{hex32, SessionId};
use crate::wire::{
    DiscoveryEpochDescriptor, DiscoveryMapDocument, DiscoverySegmentDescriptor,
    RegistryMapDocument, TableDescriptor,
};

/// Canonical compact JSON bytes paired with their `X-Map-Sha256` digest.
pub type CanonicalMapPayload = (Vec<u8>, [u8; 32]);

/// HTTPS distribution prefix served by the `registry` publisher.
pub const REGISTRY_DISTRIBUTION_PREFIX: &str = "/registry/v1/distribution/";

/// HTTPS distribution prefix served by the `discovery` publisher.
pub const DISCOVERY_DISTRIBUTION_PREFIX: &str = "/discovery/v1/distribution/";

/// Retained 2-slot publication ring (`[active, previous]`) keeping one predecessor
/// alive across tick boundaries so in-flight wallet queries complete cleanly.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RetainedPair<T> {
    /// Currently advertised publication served by `/map`.
    pub active: Option<T>,
    /// Immediately preceding publication retained for in-flight session queries.
    pub previous: Option<T>,
}

impl<T> Default for RetainedPair<T> {
    fn default() -> Self {
        Self {
            active: None,
            previous: None,
        }
    }
}

impl<T> RetainedPair<T> {
    /// Promotes `next` to `active`, demoting the prior `active` to `previous`
    /// and evicting any older predecessor.
    pub fn push(&mut self, next: T) {
        self.previous = self.active.take();
        self.active = Some(next);
    }

    /// Iterates over retained slots in `[active, previous]` priority order.
    pub fn iter(&self) -> impl Iterator<Item = &T> {
        self.active.iter().chain(self.previous.iter())
    }
}

/// Content-addressed artifact references for one published PKI Registry table.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoredRegistryTable {
    /// Canonical table descriptor advertised in `/registry/v1/map` or its chunks.
    pub descriptor: TableDescriptor,
    /// Immutable 32 MiB raw row buffer artifact in the object store.
    pub rows_object: ObjectReference,
    /// Immutable 45,056 B PIR public setup artifact in the object store.
    pub setup_object: ObjectReference,
}

/// One durable PKI Registry publication retained in the 2-slot ring.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoredRegistryPublication {
    /// Validated `/registry/v1/map` Head document.
    pub map: RegistryMapDocument,
    /// SHA-256 digest of the canonical compact JSON bytes (`X-Map-Sha256`).
    #[serde(with = "hex32")]
    pub map_sha256: [u8; 32],
    /// Immutable canonical map head JSON object reference.
    pub map_object: ObjectReference,
    /// Immutable chunk JSON object references ordered by `chunk_id` (`0..chunks_count`).
    pub chunk_objects: Vec<ObjectReference>,
    /// Sorted 36-byte `(digest, rank_index)` rank lookup index artifact (Option 7A).
    pub rank_index_object: ObjectReference,
    /// All published tables across all chunks ordered strictly by contiguous `table_index`.
    pub tables: Vec<StoredRegistryTable>,
}

impl StoredRegistryPublication {
    /// Finds a published table within this snapshot by its content-addressed `session_id`.
    pub fn table_by_session(&self, session_id: SessionId) -> Option<&StoredRegistryTable> {
        self.tables
            .iter()
            .find(|t| t.descriptor.session_id == session_id)
    }

    /// Finds a published table within this snapshot by its `table_index`.
    pub fn table_by_index(&self, table_index: u32) -> Option<&StoredRegistryTable> {
        self.tables
            .get(table_index as usize)
            .filter(|t| t.descriptor.table_index == table_index)
    }

    /// Collects all content-addressed object references required to serve this publication.
    pub fn object_references(&self) -> Vec<ObjectReference> {
        let mut refs = Vec::with_capacity(2 + self.chunk_objects.len() + self.tables.len() * 2);
        refs.push(self.map_object.clone());
        refs.push(self.rank_index_object.clone());
        refs.extend(self.chunk_objects.iter().cloned());
        for table in &self.tables {
            refs.push(table.rows_object.clone());
            refs.push(table.setup_object.clone());
        }
        refs
    }
}

/// Content-addressed artifact references for one published Discovery PIR segment table.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoredDiscoverySegment {
    /// Canonical segment descriptor advertised in `/discovery/v1/map` or its chunks.
    pub descriptor: DiscoverySegmentDescriptor,
    /// Immutable 32 MiB raw row buffer artifact in the object store.
    pub rows_object: ObjectReference,
    /// Immutable 45,056 B PIR public setup artifact in the object store.
    pub setup_object: ObjectReference,
    /// Per-row occupied slot counts (`0..=4`) required to verify padding on disk reload.
    pub row_counts: Vec<u8>,
}

/// Content-addressed artifact references for one published Payment Discovery span.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoredDiscoveryEpoch {
    /// Canonical span descriptor advertised in `/discovery/v1/map` or its chunks.
    pub descriptor: DiscoveryEpochDescriptor,
    /// Segment table artifacts ordered strictly by `(bucket, segment)`.
    pub segments: Vec<StoredDiscoverySegment>,
    /// Canonical public spill file object (`Some` iff `descriptor.spill_entries_count > 0`).
    pub spill_object: Option<ObjectReference>,
}

/// One durable Payment Discovery publication retained in the 2-slot ring.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoredDiscoveryPublication {
    /// Validated `/discovery/v1/map` Head document.
    pub map: DiscoveryMapDocument,
    /// SHA-256 digest of the canonical compact JSON bytes (`X-Map-Sha256`).
    #[serde(with = "hex32")]
    pub map_sha256: [u8; 32],
    /// Immutable canonical map head JSON object reference.
    pub map_object: ObjectReference,
    /// Immutable chunk JSON object references ordered by `chunk_id` (`0..chunks_count`).
    pub chunk_objects: Vec<ObjectReference>,
    /// All published adaptive spans across all chunks ordered strictly by contiguous `epoch_id`.
    pub epochs: Vec<StoredDiscoveryEpoch>,
}

impl StoredDiscoveryPublication {
    /// Finds a published discovery segment within this snapshot by its `session_id`.
    pub fn segment_by_session(&self, session_id: SessionId) -> Option<&StoredDiscoverySegment> {
        self.epochs
            .iter()
            .flat_map(|e| e.segments.iter())
            .find(|s| s.descriptor.session_id == session_id)
    }

    /// Finds a published discovery epoch within this snapshot by its `epoch_id`.
    pub fn epoch_by_id(&self, epoch_id: u32) -> Option<&StoredDiscoveryEpoch> {
        self.epochs
            .get(epoch_id as usize)
            .filter(|e| e.descriptor.epoch_id == epoch_id)
    }

    /// Finds a published public spill file matching `spill_sha256`.
    pub fn spill_by_sha256(&self, spill_sha256: &[u8; 32]) -> Option<(&ObjectReference, u32)> {
        self.epochs.iter().find_map(|epoch| {
            if epoch.descriptor.spill_entries_count > 0
                && epoch.descriptor.spill_sha256 == *spill_sha256
            {
                epoch
                    .spill_object
                    .as_ref()
                    .map(|obj| (obj, epoch.descriptor.spill_entries_count))
            } else {
                None
            }
        })
    }

    /// Collects all content-addressed object references required to serve this publication.
    pub fn object_references(&self) -> Vec<ObjectReference> {
        let mut refs = Vec::new();
        refs.push(self.map_object.clone());
        refs.extend(self.chunk_objects.iter().cloned());
        for epoch in &self.epochs {
            if let Some(spill_obj) = &epoch.spill_object {
                refs.push(spill_obj.clone());
            }
            for seg in &epoch.segments {
                refs.push(seg.rows_object.clone());
                refs.push(seg.setup_object.clone());
            }
        }
        refs
    }
}

/// Durable root manifest persisted atomically to `state.json`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PublicationRingState {
    /// `true` while PKI Registry cold startup or reorg catch-up is active (`HTTP 503` on `/registry/v1/*`).
    pub registry_catching_up: bool,
    /// `true` while Payment Discovery cold startup or reorg catch-up is active (`HTTP 503` on `/discovery/v1/*`).
    pub discovery_catching_up: bool,
    /// Retained `[active, previous]` PKI Registry publications.
    pub registry: RetainedPair<StoredRegistryPublication>,
    /// Retained `[active, previous]` Payment Discovery publications.
    pub discovery: RetainedPair<StoredDiscoveryPublication>,
}

impl PublicationRingState {
    /// Collects every content-addressed object referenced across both retained 2-slot rings.
    pub fn all_object_references(&self) -> Vec<ObjectReference> {
        let mut refs = Vec::new();
        for reg in self.registry.iter() {
            refs.extend(reg.object_references());
        }
        for disc in self.discovery.iter() {
            refs.extend(disc.object_references());
        }
        refs
    }
}

/// Verifies that no `Final` PKI Registry table disappeared or mutated across publications
/// (inspects every table across all chunks, not only the inline tail chunk).
pub(super) fn verify_registry_finality_immutability(
    previous: &StoredRegistryPublication,
    next_tables: &[StoredRegistryTable],
) -> Result<(), StoreError> {
    for prev_entry in &previous.tables {
        let prev_table = &prev_entry.descriptor;
        if !prev_table.state.is_final() {
            continue;
        }
        let Some(next_entry) = next_tables
            .get(prev_table.table_index as usize)
            .filter(|t| t.descriptor.table_index == prev_table.table_index)
        else {
            return Err(StoreError::Integrity {
                reason: format!(
                    "finalized registry table {} disappeared in successor publication",
                    prev_table.table_index
                ),
            });
        };
        let next_table = &next_entry.descriptor;
        if next_table.rows_sha256 != prev_table.rows_sha256
            || next_table.session_id != prev_table.session_id
            || !next_table.state.is_final()
        {
            return Err(StoreError::Integrity {
                reason: format!(
                    "finalized registry table {} mutated in successor publication",
                    prev_table.table_index
                ),
            });
        }
    }
    Ok(())
}

/// Verifies that no `Final` Payment Discovery span disappeared or mutated across publications
/// (inspects every span across all chunks, including spill commitments).
pub(super) fn verify_discovery_finality_immutability(
    previous: &StoredDiscoveryPublication,
    next_epochs: &[StoredDiscoveryEpoch],
) -> Result<(), StoreError> {
    for prev_entry in &previous.epochs {
        let prev_epoch = &prev_entry.descriptor;
        if !prev_epoch.state.is_final() {
            continue;
        }
        let Some(next_entry) = next_epochs
            .get(prev_epoch.epoch_id as usize)
            .filter(|e| e.descriptor.epoch_id == prev_epoch.epoch_id)
        else {
            return Err(StoreError::Integrity {
                reason: format!(
                    "finalized discovery span {} disappeared in successor publication",
                    prev_epoch.epoch_id
                ),
            });
        };
        let next_epoch = &next_entry.descriptor;
        if next_epoch.start_height != prev_epoch.start_height
            || next_epoch.end_height != prev_epoch.end_height
            || next_epoch.entries_count != prev_epoch.entries_count
            || next_epoch.pir_entries_count != prev_epoch.pir_entries_count
            || next_epoch.spill_entries_count != prev_epoch.spill_entries_count
            || next_epoch.spill_sha256 != prev_epoch.spill_sha256
            || next_epoch.n_buckets != prev_epoch.n_buckets
            || next_epoch.scope_seed != prev_epoch.scope_seed
            || next_epoch.tables != prev_epoch.tables
            || !next_epoch.state.is_final()
        {
            return Err(StoreError::Integrity {
                reason: format!(
                    "finalized discovery span {} mutated in successor publication",
                    prev_epoch.epoch_id
                ),
            });
        }
    }
    Ok(())
}
