//! Durable manifest types for the 2-slot `[active, previous]` Ironwood
//! publication ring and finality immutability validators.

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
    /// Canonical table descriptor advertised in `/registry/v1/map`.
    pub descriptor: TableDescriptor,
    /// Immutable 32 MiB raw row buffer artifact in the object store.
    pub rows_object: ObjectReference,
    /// Immutable 45,056 B PIR public setup artifact in the object store.
    pub setup_object: ObjectReference,
}

/// One durable PKI Registry publication retained in the 2-slot ring.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoredRegistryPublication {
    /// Validated `/registry/v1/map` document.
    pub map: RegistryMapDocument,
    /// SHA-256 digest of the canonical compact JSON bytes (`X-Map-Sha256`).
    #[serde(with = "hex32")]
    pub map_sha256: [u8; 32],
    /// Immutable canonical map JSON object reference.
    pub map_object: ObjectReference,
    /// Published tables ordered strictly by contiguous `table_index`.
    pub tables: Vec<StoredRegistryTable>,
}

impl StoredRegistryPublication {
    /// Finds a published table within this snapshot by its content-addressed `session_id`.
    pub fn table_by_session(&self, session_id: SessionId) -> Option<&StoredRegistryTable> {
        self.tables
            .iter()
            .find(|t| t.descriptor.session_id == session_id)
    }

    /// Collects all content-addressed object references required to serve this publication.
    pub fn object_references(&self) -> Vec<ObjectReference> {
        let mut refs = Vec::with_capacity(1 + self.tables.len() * 2);
        refs.push(self.map_object.clone());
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
    /// Canonical segment descriptor advertised in `/discovery/v1/map`.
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
    /// Canonical span descriptor advertised in `/discovery/v1/map`.
    pub descriptor: DiscoveryEpochDescriptor,
    /// Segment table artifacts ordered strictly by `(bucket, segment)`.
    pub segments: Vec<StoredDiscoverySegment>,
}

/// One durable Payment Discovery publication retained in the 2-slot ring.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoredDiscoveryPublication {
    /// Validated `/discovery/v1/map` document.
    pub map: DiscoveryMapDocument,
    /// SHA-256 digest of the canonical compact JSON bytes (`X-Map-Sha256`).
    #[serde(with = "hex32")]
    pub map_sha256: [u8; 32],
    /// Immutable canonical map JSON object reference.
    pub map_object: ObjectReference,
    /// Published adaptive spans ordered strictly by contiguous `epoch_id`.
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

    /// Collects all content-addressed object references required to serve this publication.
    pub fn object_references(&self) -> Vec<ObjectReference> {
        let mut refs = Vec::new();
        refs.push(self.map_object.clone());
        for epoch in &self.epochs {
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
    /// `true` while cold startup or reorg catch-up is active (query servers serve `HTTP 503`).
    pub catching_up: bool,
    /// Retained `[active, previous]` PKI Registry publications.
    pub registry: RetainedPair<StoredRegistryPublication>,
    /// Retained `[active, previous]` Payment Discovery publications.
    pub discovery: RetainedPair<StoredDiscoveryPublication>,
}

impl PublicationRingState {
    pub(super) fn all_object_references(&self) -> Vec<ObjectReference> {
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

/// Verifies that no `Final` PKI Registry table disappeared or mutated across publications.
pub(super) fn verify_registry_finality_immutability(
    previous: &RegistryMapDocument,
    next: &RegistryMapDocument,
) -> Result<(), StoreError> {
    for prev_table in &previous.tables {
        if !prev_table.state.is_final() {
            continue;
        }
        let Some(next_table) = next.table(prev_table.table_index) else {
            return Err(StoreError::Integrity {
                reason: format!(
                    "finalized registry table {} disappeared in successor publication",
                    prev_table.table_index
                ),
            });
        };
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

/// Verifies that no `Final` Payment Discovery span disappeared or mutated across publications.
pub(super) fn verify_discovery_finality_immutability(
    previous: &DiscoveryMapDocument,
    next: &DiscoveryMapDocument,
) -> Result<(), StoreError> {
    for prev_epoch in &previous.epochs {
        if !prev_epoch.state.is_final() {
            continue;
        }
        let Some(next_epoch) = next.epoch(prev_epoch.epoch_id) else {
            return Err(StoreError::Integrity {
                reason: format!(
                    "finalized discovery span {} disappeared in successor publication",
                    prev_epoch.epoch_id
                ),
            });
        };
        if next_epoch.start_height != prev_epoch.start_height
            || next_epoch.end_height != prev_epoch.end_height
            || next_epoch.entries_count != prev_epoch.entries_count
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
