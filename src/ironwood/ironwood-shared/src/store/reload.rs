//! [`IronwoodPublicationStore`] lifecycle, atomic verify-before-swap disk reload,
//! split catch-up gates, bounded LRU prepared-table caches, off-lock preparation jobs,
//! and chunk/rank/spill read helpers.

use std::collections::{HashMap, HashSet, VecDeque};
use std::path::{Path, PathBuf};

use pir_publication::ObjectReference;

use super::error::StoreError;
use super::manifest::{
    CanonicalMapPayload, PublicationRingState, StoredDiscoveryPublication, StoredDiscoverySegment,
    StoredRegistryPublication, StoredRegistryTable,
};
use super::objects::ObjectStoreHandle;
use crate::pir::{IronwoodPirEngine, IronwoodTableData, PirBackend, PreparedPirTable};
use crate::protocol::{
    sha256_bytes, SessionId, DATA_TABLE_ENTRIES_COUNT_MAX, DEFAULT_PREPARED_TABLE_CACHE_MAX,
    DISCOVERY_ENTRY_BYTES, MAP_CHUNK_DESCRIPTORS_MAX, P8_PUBLIC_SETUP_BYTES,
    REGISTRY_RANK_INDEX_RECORD_BYTES, TABLE_BYTES, TABLE_ROWS_COUNT,
};
use crate::wire::{lookup_rank_in_index, RankLookupResponse};

/// Lightweight descriptor allowing `pir-query-server` to read and prepare a Registry
/// PIR table completely outside the store mutex (`PIR-H4`).
#[derive(Clone, Debug)]
pub struct RegistryPrepJob {
    /// Target content-addressed session identifier.
    pub session_id: SessionId,
    /// Store root holding `objects/`.
    pub store_root: PathBuf,
    /// Content-addressed 32 MiB raw row buffer artifact.
    pub rows_object: ObjectReference,
    /// Occupied entry count for negative-space padding verification.
    pub entries_count: u32,
    /// Expected SHA-256 digest of the prepared `45,056 B` public setup blob.
    pub expected_public_sha256: [u8; 32],
}

impl RegistryPrepJob {
    /// Reads the raw 32 MiB table bytes and prepares the PIR table off-lock.
    pub fn execute(
        &self,
        engine: &IronwoodPirEngine,
    ) -> Result<PreparedPirTable<IronwoodTableData>, StoreError> {
        let rows = ObjectStoreHandle::read_retained_from_root(&self.store_root, &self.rows_object)?;
        let prepared = engine.prepare_registry_table(&rows, self.entries_count)?;
        if prepared.public_sha256 != self.expected_public_sha256 {
            return Err(StoreError::Integrity {
                reason: format!(
                    "re-prepared registry public_sha256 mismatch for session {}",
                    self.session_id
                ),
            });
        }
        Ok(prepared)
    }
}

/// Lightweight descriptor allowing `pir-query-server` to read and prepare a Discovery
/// PIR segment table completely outside the store mutex (`PIR-H4`).
#[derive(Clone, Debug)]
pub struct DiscoveryPrepJob {
    /// Target content-addressed session identifier.
    pub session_id: SessionId,
    /// Store root holding `objects/`.
    pub store_root: PathBuf,
    /// Content-addressed 32 MiB raw row buffer artifact.
    pub rows_object: ObjectReference,
    /// Per-row occupied slot counts (`0..=4`) for negative-space padding verification.
    pub row_counts: Vec<u8>,
    /// Expected SHA-256 digest of the prepared `45,056 B` public setup blob.
    pub expected_public_sha256: [u8; 32],
}

impl DiscoveryPrepJob {
    /// Reads the raw 32 MiB segment bytes and prepares the PIR table off-lock.
    pub fn execute(
        &self,
        engine: &IronwoodPirEngine,
    ) -> Result<PreparedPirTable<IronwoodTableData>, StoreError> {
        let row_counts: [u8; TABLE_ROWS_COUNT as usize] = self
            .row_counts
            .as_slice()
            .try_into()
            .map_err(|_| StoreError::Integrity {
                reason: "stored discovery row_counts length != TABLE_ROWS_COUNT".to_owned(),
            })?;
        let rows = ObjectStoreHandle::read_retained_from_root(&self.store_root, &self.rows_object)?;
        let prepared = engine.prepare_discovery_table(&rows, &row_counts)?;
        if prepared.public_sha256 != self.expected_public_sha256 {
            return Err(StoreError::Integrity {
                reason: format!(
                    "re-prepared discovery public_sha256 mismatch for session {}",
                    self.session_id
                ),
            });
        }
        Ok(prepared)
    }
}

/// Bounded FIFO/LRU cache for prepared PIR tables (`PIR-H4`).
pub(super) struct PreparedTableLru {
    max_entries: usize,
    order: VecDeque<SessionId>,
    entries: HashMap<SessionId, PreparedPirTable<IronwoodTableData>>,
}

impl PreparedTableLru {
    pub(super) fn new(max_entries: usize) -> Self {
        Self {
            max_entries,
            order: VecDeque::new(),
            entries: HashMap::new(),
        }
    }

    pub(super) fn max_entries(&self) -> usize {
        self.max_entries
    }

    pub(super) fn get(
        &mut self,
        session_id: &SessionId,
    ) -> Option<PreparedPirTable<IronwoodTableData>> {
        let value = self.entries.get(session_id)?.clone();
        self.touch(*session_id);
        Some(value)
    }

    pub(super) fn insert(
        &mut self,
        session_id: SessionId,
        table: PreparedPirTable<IronwoodTableData>,
    ) {
        if self.max_entries == 0 {
            return;
        }
        self.entries.insert(session_id, table);
        self.touch(session_id);
        while self.entries.len() > self.max_entries {
            if let Some(evicted) = self.order.pop_front() {
                self.entries.remove(&evicted);
            } else {
                break;
            }
        }
    }

    pub(super) fn retain(&mut self, live: &HashSet<SessionId>) {
        self.entries.retain(|sid, _| live.contains(sid));
        self.order.retain(|sid| live.contains(sid));
    }

    fn touch(&mut self, session_id: SessionId) {
        if let Some(pos) = self.order.iter().position(|id| *id == session_id) {
            self.order.remove(pos);
        }
        self.order.push_back(session_id);
    }
}

/// Durable publication store coordinating immutable content-addressed artifacts
/// via `pir-publication`, split catch-up gates, and an atomic 2-slot `[active, previous]`
/// ring for both the PKI Registry (`/registry/v1`) and Payment Discovery (`/discovery/v1`).
pub struct IronwoodPublicationStore {
    pub(super) storage: ObjectStoreHandle,
    pub(super) state: PublicationRingState,
    pub(super) has_state_record: bool,
    pub(super) registry_cache: PreparedTableLru,
    pub(super) discovery_cache: PreparedTableLru,
}

impl IronwoodPublicationStore {
    /// Opens or initializes an Ironwood publication store under `root` with the default
    /// bounded prepared-table cache size ([`DEFAULT_PREPARED_TABLE_CACHE_MAX`]).
    pub fn open(root: impl Into<PathBuf>) -> Result<Self, StoreError> {
        Self::open_with_cache_limit(root, DEFAULT_PREPARED_TABLE_CACHE_MAX)
    }

    /// Opens or initializes an Ironwood publication store with a custom per-domain LRU
    /// cache cap (`>= 1`).
    pub fn open_with_cache_limit(
        root: impl Into<PathBuf>,
        cache_max_entries: usize,
    ) -> Result<Self, StoreError> {
        let storage = ObjectStoreHandle::open(root.into())?;
        let (state, has_state_record): (PublicationRingState, bool) = storage.load_record()?;
        Self::verify_state(&storage, &state)?;
        Ok(Self {
            storage,
            state,
            has_state_record,
            registry_cache: PreparedTableLru::new(cache_max_entries),
            discovery_cache: PreparedTableLru::new(cache_max_entries),
        })
    }

    /// Reloads `state.json` and the object store retention index from disk using
    /// verify-before-swap so any corrupted or removed state leaves the prior in-memory view intact (`PIR-M4`).
    pub fn reload(&mut self) -> Result<(), StoreError> {
        let candidate_storage = ObjectStoreHandle::open(self.storage.root().to_path_buf())?;
        let (candidate_state, candidate_has_state): (PublicationRingState, bool) =
            if self.has_state_record {
                (candidate_storage.load_record_strict()?, true)
            } else {
                candidate_storage.load_record()?
            };
        Self::verify_state(&candidate_storage, &candidate_state)?;
        self.storage = candidate_storage;
        self.state = candidate_state;
        self.has_state_record = candidate_has_state;
        self.prune_prepared_caches();
        Ok(())
    }

    /// Returns the filesystem root directory of this publication store.
    #[inline]
    pub fn root(&self) -> &Path {
        self.storage.root()
    }

    /// Returns a reference to the current durable [`PublicationRingState`].
    #[inline]
    pub fn state(&self) -> &PublicationRingState {
        &self.state
    }

    /// Returns `true` while either PKI Registry or Payment Discovery is catching up.
    #[inline]
    pub fn is_catching_up(&self) -> bool {
        self.state.registry_catching_up || self.state.discovery_catching_up
    }

    /// Returns `true` while PKI Registry cold startup or reorg catch-up is active (`HTTP 503`).
    #[inline]
    pub fn is_registry_catching_up(&self) -> bool {
        self.state.registry_catching_up
    }

    /// Returns `true` while Payment Discovery cold startup or reorg catch-up is active (`HTTP 503`).
    #[inline]
    pub fn is_discovery_catching_up(&self) -> bool {
        self.state.discovery_catching_up
    }

    /// Atomically persists both product catch-up gates to `state.json`.
    pub fn set_catching_up(&mut self, catching_up: bool) -> Result<(), StoreError> {
        if self.state.registry_catching_up == catching_up
            && self.state.discovery_catching_up == catching_up
        {
            return Ok(());
        }
        let mut next = self.state.clone();
        next.registry_catching_up = catching_up;
        next.discovery_catching_up = catching_up;
        self.storage.persist_record(&next)?;
        self.has_state_record = true;
        self.state = next;
        Ok(())
    }

    /// Atomically persists the PKI Registry catch-up gate without touching Discovery (`PIR-C4`).
    pub fn set_registry_catching_up(&mut self, catching_up: bool) -> Result<(), StoreError> {
        if self.state.registry_catching_up == catching_up {
            return Ok(());
        }
        let mut next = self.state.clone();
        next.registry_catching_up = catching_up;
        self.storage.persist_record(&next)?;
        self.has_state_record = true;
        self.state = next;
        Ok(())
    }

    /// Atomically persists the Payment Discovery catch-up gate without touching Registry (`PIR-C4`).
    pub fn set_discovery_catching_up(&mut self, catching_up: bool) -> Result<(), StoreError> {
        if self.state.discovery_catching_up == catching_up {
            return Ok(());
        }
        let mut next = self.state.clone();
        next.discovery_catching_up = catching_up;
        self.storage.persist_record(&next)?;
        self.has_state_record = true;
        self.state = next;
        Ok(())
    }

    /// Returns the active PKI Registry publication, if published.
    #[inline]
    pub fn active_registry(&self) -> Option<&StoredRegistryPublication> {
        self.state.registry.active.as_ref()
    }

    /// Returns the previous PKI Registry publication retained in the 2-slot ring, if any.
    #[inline]
    pub fn previous_registry(&self) -> Option<&StoredRegistryPublication> {
        self.state.registry.previous.as_ref()
    }

    /// Returns the active Payment Discovery publication, if published.
    #[inline]
    pub fn active_discovery(&self) -> Option<&StoredDiscoveryPublication> {
        self.state.discovery.active.as_ref()
    }

    /// Returns the previous Payment Discovery publication retained in the 2-slot ring, if any.
    #[inline]
    pub fn previous_discovery(&self) -> Option<&StoredDiscoveryPublication> {
        self.state.discovery.previous.as_ref()
    }

    /// Looks up a PKI Registry table by `session_id` across `[active, previous]`.
    pub fn find_registry_session(&self, session_id: SessionId) -> Option<&StoredRegistryTable> {
        self.state
            .registry
            .iter()
            .find_map(|pub_rec| pub_rec.table_by_session(session_id))
    }

    /// Looks up a Payment Discovery segment table by `session_id` across `[active, previous]`.
    pub fn find_discovery_session(&self, session_id: SessionId) -> Option<&StoredDiscoverySegment> {
        self.state
            .discovery
            .iter()
            .find_map(|pub_rec| pub_rec.segment_by_session(session_id))
    }

    /// Finds a retained Discovery public spill file matching `spill_sha256` across
    /// `[active, previous]`.
    pub fn find_discovery_spill(&self, spill_sha256: &[u8; 32]) -> Option<(&ObjectReference, u32)> {
        self.state
            .discovery
            .iter()
            .find_map(|pub_rec| pub_rec.spill_by_sha256(spill_sha256))
    }

    /// Reads and length-verifies the bytes of a retained content-addressed object.
    pub fn read_object(&self, reference: &ObjectReference) -> Result<Vec<u8>, StoreError> {
        self.storage.read_retained(reference)
    }

    /// Reads the canonical `/registry/v1/map` JSON bytes and `X-Map-Sha256` digest of
    /// the active publication, or `Ok(None)` if no registry publication exists yet.
    pub fn read_active_registry_map_json(&self) -> Result<Option<CanonicalMapPayload>, StoreError> {
        let Some(active) = self.active_registry() else {
            return Ok(None);
        };
        let bytes = self.read_object(&active.map_object)?;
        Ok(Some((bytes, active.map_sha256)))
    }

    /// Reads canonical JSON bytes for chunk `chunk_id` of the active Registry map along with
    /// whether every table in that chunk is `Final` (safe to cache as immutable).
    pub fn read_active_registry_chunk_json(
        &self,
        chunk_id: u32,
    ) -> Result<Option<(Vec<u8>, bool)>, StoreError> {
        let Some(active) = self.active_registry() else {
            return Ok(None);
        };
        let Some(obj_ref) = active.chunk_objects.get(chunk_id as usize) else {
            return Ok(None);
        };
        let bytes = self.read_object(obj_ref)?;
        let start = (chunk_id as usize) * (MAP_CHUNK_DESCRIPTORS_MAX as usize);
        let end = (start + MAP_CHUNK_DESCRIPTORS_MAX as usize).min(active.tables.len());
        let all_final = start < end
            && active.tables[start..end]
                .iter()
                .all(|t| t.descriptor.state.is_final());
        Ok(Some((bytes, all_final)))
    }

    /// Looks up `digest` inside the active Registry publication's sorted 36-byte rank index
    /// (Option 7A: `GET /registry/v1/rank/:digest`).
    pub fn lookup_active_registry_rank(
        &self,
        digest: &[u8; 32],
    ) -> Result<Option<RankLookupResponse>, StoreError> {
        let Some(active) = self.active_registry() else {
            return Ok(None);
        };
        let index_bytes = self.read_object(&active.rank_index_object)?;
        let Some(rank_index) = lookup_rank_in_index(&index_bytes, digest) else {
            return Ok(None);
        };
        Ok(Some(RankLookupResponse {
            digest: *digest,
            rank_index,
            table_index: rank_index / DATA_TABLE_ENTRIES_COUNT_MAX,
            anchor_height: active.map.anchor_height,
            anchor_hash: active.map.anchor_hash,
        }))
    }

    /// Reads the canonical `/discovery/v1/map` JSON bytes and `X-Map-Sha256` digest of
    /// the active publication, or `Ok(None)` if no discovery publication exists yet.
    pub fn read_active_discovery_map_json(
        &self,
    ) -> Result<Option<CanonicalMapPayload>, StoreError> {
        let Some(active) = self.active_discovery() else {
            return Ok(None);
        };
        let bytes = self.read_object(&active.map_object)?;
        Ok(Some((bytes, active.map_sha256)))
    }

    /// Reads canonical JSON bytes for chunk `chunk_id` of the active Discovery map along with
    /// whether every span in that chunk is `Final` (safe to cache as immutable).
    pub fn read_active_discovery_chunk_json(
        &self,
        chunk_id: u32,
    ) -> Result<Option<(Vec<u8>, bool)>, StoreError> {
        let Some(active) = self.active_discovery() else {
            return Ok(None);
        };
        let Some(obj_ref) = active.chunk_objects.get(chunk_id as usize) else {
            return Ok(None);
        };
        let bytes = self.read_object(obj_ref)?;
        let start = (chunk_id as usize) * (MAP_CHUNK_DESCRIPTORS_MAX as usize);
        let end = (start + MAP_CHUNK_DESCRIPTORS_MAX as usize).min(active.epochs.len());
        let all_final = start < end
            && active.epochs[start..end]
                .iter()
                .all(|e| e.descriptor.state.is_final());
        Ok(Some((bytes, all_final)))
    }

    /// Returns a cached prepared PKI Registry table on LRU hit without preparing.
    pub fn get_cached_registry_table(
        &mut self,
        session_id: SessionId,
    ) -> Option<PreparedPirTable<IronwoodTableData>> {
        self.registry_cache.get(&session_id)
    }

    /// Builds an off-lock [`RegistryPrepJob`] for a retained Registry `session_id`.
    pub fn lookup_registry_prep_job(&self, session_id: SessionId) -> Option<RegistryPrepJob> {
        let table = self.find_registry_session(session_id)?;
        Some(RegistryPrepJob {
            session_id,
            store_root: self.storage.root().to_path_buf(),
            rows_object: table.rows_object.clone(),
            entries_count: table.descriptor.entries_count,
            expected_public_sha256: table.descriptor.public_sha256,
        })
    }

    /// Inserts an off-lock prepared Registry table into the bounded LRU cache if still live.
    pub fn insert_prepared_registry_table(
        &mut self,
        session_id: SessionId,
        prepared: PreparedPirTable<IronwoodTableData>,
    ) {
        if self.find_registry_session(session_id).is_some() {
            self.registry_cache.insert(session_id, prepared);
        }
    }

    /// Returns a cached prepared Payment Discovery segment table on LRU hit without preparing.
    pub fn get_cached_discovery_table(
        &mut self,
        session_id: SessionId,
    ) -> Option<PreparedPirTable<IronwoodTableData>> {
        self.discovery_cache.get(&session_id)
    }

    /// Builds an off-lock [`DiscoveryPrepJob`] for a retained Discovery `session_id`.
    pub fn lookup_discovery_prep_job(&self, session_id: SessionId) -> Option<DiscoveryPrepJob> {
        let segment = self.find_discovery_session(session_id)?;
        Some(DiscoveryPrepJob {
            session_id,
            store_root: self.storage.root().to_path_buf(),
            rows_object: segment.rows_object.clone(),
            row_counts: segment.row_counts.clone(),
            expected_public_sha256: segment.descriptor.public_sha256,
        })
    }

    /// Inserts an off-lock prepared Discovery table into the bounded LRU cache if still live.
    pub fn insert_prepared_discovery_table(
        &mut self,
        session_id: SessionId,
        prepared: PreparedPirTable<IronwoodTableData>,
    ) {
        if self.find_discovery_session(session_id).is_some() {
            self.discovery_cache.insert(session_id, prepared);
        }
    }

    /// Returns a cached prepared PIR table for a retained PKI Registry `session_id`,
    /// or prepares and caches it on demand from its persisted 32 MiB raw table artifact.
    pub fn load_or_prepare_registry_table(
        &mut self,
        engine: &IronwoodPirEngine,
        session_id: SessionId,
    ) -> Result<Option<PreparedPirTable<IronwoodTableData>>, StoreError> {
        if let Some(cached) = self.registry_cache.get(&session_id) {
            return Ok(Some(cached));
        }
        let Some(job) = self.lookup_registry_prep_job(session_id) else {
            return Ok(None);
        };
        let prepared = job.execute(engine)?;
        self.registry_cache.insert(session_id, prepared.clone());
        Ok(Some(prepared))
    }

    /// Returns a cached prepared PIR table for a retained Payment Discovery segment
    /// `session_id`, or prepares and caches it on demand from its persisted 32 MiB artifact.
    pub fn load_or_prepare_discovery_table(
        &mut self,
        engine: &IronwoodPirEngine,
        session_id: SessionId,
    ) -> Result<Option<PreparedPirTable<IronwoodTableData>>, StoreError> {
        if let Some(cached) = self.discovery_cache.get(&session_id) {
            return Ok(Some(cached));
        }
        let Some(job) = self.lookup_discovery_prep_job(session_id) else {
            return Ok(None);
        };
        let prepared = job.execute(engine)?;
        self.discovery_cache.insert(session_id, prepared.clone());
        Ok(Some(prepared))
    }

    pub(super) fn commit_ring_state(
        &mut self,
        next_state: PublicationRingState,
    ) -> Result<(), StoreError> {
        let previous_refs = self.state.all_object_references();
        let next_refs = next_state.all_object_references();
        self.storage
            .commit_record_with_retention(&next_state, previous_refs, next_refs)?;
        self.has_state_record = true;
        self.state = next_state;
        Ok(())
    }

    pub(super) fn prune_prepared_caches(&mut self) {
        let live_registry: HashSet<SessionId> = self
            .state
            .registry
            .iter()
            .flat_map(|p| p.tables.iter().map(|t| t.descriptor.session_id))
            .collect();
        self.registry_cache.retain(&live_registry);

        let live_discovery: HashSet<SessionId> = self
            .state
            .discovery
            .iter()
            .flat_map(|p| {
                p.epochs
                    .iter()
                    .flat_map(|e| e.segments.iter().map(|s| s.descriptor.session_id))
            })
            .collect();
        self.discovery_cache.retain(&live_discovery);
    }

    fn verify_state(
        storage: &ObjectStoreHandle,
        state: &PublicationRingState,
    ) -> Result<(), StoreError> {
        for reg in state.registry.iter() {
            reg.map.validate_invariants_for_profile(&reg.map.profile)?;
            let map_bytes = storage.read_retained(&reg.map_object)?;
            if sha256_bytes(&map_bytes) != reg.map_sha256 {
                return Err(StoreError::Integrity {
                    reason: "persisted registry map object sha256 mismatch".to_owned(),
                });
            }
            if reg.chunk_objects.len() != reg.map.chunks_count as usize {
                return Err(StoreError::Integrity {
                    reason: "persisted registry chunk_objects length != chunks_count".to_owned(),
                });
            }
            for (cid, chunk_ref) in reg.chunk_objects.iter().enumerate() {
                let chunk_bytes = storage.read_retained(chunk_ref)?;
                if sha256_bytes(&chunk_bytes) != reg.map.chunk_sha256s[cid] {
                    return Err(StoreError::Integrity {
                        reason: format!("persisted registry chunk {cid} sha256 mismatch"),
                    });
                }
            }
            let rank_len = reg.rank_index_object.bytes;
            if !rank_len.is_multiple_of(u64::from(REGISTRY_RANK_INDEX_RECORD_BYTES)) {
                return Err(StoreError::Integrity {
                    reason: "persisted registry rank index length not aligned to 36 B".to_owned(),
                });
            }
            for table in &reg.tables {
                if table.rows_object.bytes != u64::from(TABLE_BYTES) {
                    return Err(StoreError::Integrity {
                        reason: "persisted registry table rows length != TABLE_BYTES".to_owned(),
                    });
                }
                if table.setup_object.bytes != u64::from(P8_PUBLIC_SETUP_BYTES) {
                    return Err(StoreError::Integrity {
                        reason: "persisted registry setup length != P8_PUBLIC_SETUP_BYTES"
                            .to_owned(),
                    });
                }
            }
        }
        for disc in state.discovery.iter() {
            disc.map
                .validate_invariants_for_profile(&disc.map.profile)?;
            let map_bytes = storage.read_retained(&disc.map_object)?;
            if sha256_bytes(&map_bytes) != disc.map_sha256 {
                return Err(StoreError::Integrity {
                    reason: "persisted discovery map object sha256 mismatch".to_owned(),
                });
            }
            if disc.chunk_objects.len() != disc.map.chunks_count as usize {
                return Err(StoreError::Integrity {
                    reason: "persisted discovery chunk_objects length != chunks_count".to_owned(),
                });
            }
            for (cid, chunk_ref) in disc.chunk_objects.iter().enumerate() {
                let chunk_bytes = storage.read_retained(chunk_ref)?;
                if sha256_bytes(&chunk_bytes) != disc.map.chunk_sha256s[cid] {
                    return Err(StoreError::Integrity {
                        reason: format!("persisted discovery chunk {cid} sha256 mismatch"),
                    });
                }
            }
            for epoch in &disc.epochs {
                if epoch.descriptor.spill_entries_count > 0 {
                    let expected_len = u64::from(epoch.descriptor.spill_entries_count)
                        * u64::from(DISCOVERY_ENTRY_BYTES);
                    let Some(spill_ref) = &epoch.spill_object else {
                        return Err(StoreError::Integrity {
                            reason: "discovery epoch missing spill_object for non-empty spill"
                                .to_owned(),
                        });
                    };
                    if spill_ref.bytes != expected_len {
                        return Err(StoreError::Integrity {
                            reason: "discovery spill_object byte length mismatch".to_owned(),
                        });
                    }
                }
                for seg in &epoch.segments {
                    if seg.rows_object.bytes != u64::from(TABLE_BYTES) {
                        return Err(StoreError::Integrity {
                            reason: "persisted discovery segment rows length != TABLE_BYTES"
                                .to_owned(),
                        });
                    }
                    if seg.setup_object.bytes != u64::from(P8_PUBLIC_SETUP_BYTES) {
                        return Err(StoreError::Integrity {
                            reason: "persisted discovery setup length != P8_PUBLIC_SETUP_BYTES"
                                .to_owned(),
                        });
                    }
                }
            }
        }
        Ok(())
    }
}
