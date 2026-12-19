//! [`IronwoodPublicationStore`] lifecycle, disk reload verification, read-only
//! session lookups, and on-demand PIR table hydration.

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};

use ironwood_shared::{
    sha256_bytes, IronwoodPirEngine, IronwoodTableData, PirBackend, PreparedPirTable, SessionId,
    DISCOVERY_ENTRY_BYTES, P8_PUBLIC_SETUP_BYTES, TABLE_BYTES, TABLE_ROWS_COUNT,
};
use pir_publication::ObjectReference;

use super::manifest::{
    CanonicalMapPayload, PublicationRingState, StoredDiscoveryEpoch, StoredDiscoveryPublication,
    StoredRegistryPublication, StoredRegistryTable,
};
use super::objects::ObjectStoreHandle;
use crate::error::StoreError;

/// Durable publication store coordinating immutable content-addressed artifacts
/// via `pir-publication` and an atomic 2-slot `[active, previous]` ring for both
/// the PKI Registry (`/registry/v1`) and Payment Discovery (`/discovery/v1`).
pub struct IronwoodPublicationStore {
    pub(super) storage: ObjectStoreHandle,
    pub(super) state: PublicationRingState,
    pub(super) registry_cache: HashMap<SessionId, PreparedPirTable<IronwoodTableData>>,
    pub(super) discovery_cache: HashMap<SessionId, PreparedPirTable<IronwoodTableData>>,
}

impl IronwoodPublicationStore {
    /// Opens or initializes an Ironwood publication store under `root`.
    ///
    /// Verifies that all retained maps in `state.json` satisfy protocol invariants and
    /// match their content-addressed objects on disk before returning.
    pub fn open(root: impl Into<PathBuf>) -> Result<Self, StoreError> {
        let storage = ObjectStoreHandle::open(root.into())?;
        let state: PublicationRingState = storage.load_record()?;
        let store = Self {
            storage,
            state,
            registry_cache: HashMap::new(),
            discovery_cache: HashMap::new(),
        };
        store.verify_retained_state()?;
        Ok(store)
    }

    /// Reloads `state.json` and the object store retention index from disk (for a
    /// query-server process observing a publisher's `data_dir`), verifying retained
    /// artifacts and pruning evicted prepared PIR tables from the in-memory cache.
    pub fn reload(&mut self) -> Result<(), StoreError> {
        self.storage.reopen_objects()?;
        self.state = self.storage.load_record()?;
        self.verify_retained_state()?;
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

    /// Returns `true` while cold startup or reorg catch-up is active (`HTTP 503`).
    #[inline]
    pub fn is_catching_up(&self) -> bool {
        self.state.catching_up
    }

    /// Atomically persists the `catching_up` (`HTTP 503`) gate flag to `state.json`.
    pub fn set_catching_up(&mut self, catching_up: bool) -> Result<(), StoreError> {
        if self.state.catching_up == catching_up {
            return Ok(());
        }
        let mut next = self.state.clone();
        next.catching_up = catching_up;
        self.storage.persist_record(&next)?;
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

    /// Looks up a Payment Discovery span by `session_id` across `[active, previous]`.
    pub fn find_discovery_session(&self, session_id: SessionId) -> Option<&StoredDiscoveryEpoch> {
        self.state
            .discovery
            .iter()
            .find_map(|pub_rec| pub_rec.epoch_by_session(session_id))
    }

    /// Reads and length-verifies the bytes of a retained content-addressed object.
    ///
    /// Fails with [`StoreError::ObjectNotFound`] if the object was evicted or never retained.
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

    /// Returns a cached prepared PIR table for a retained PKI Registry `session_id`,
    /// or prepares and caches it on demand from its persisted 32 MiB raw table artifact.
    ///
    /// Verifies that the re-prepared `public_sha256` matches the published descriptor.
    pub fn load_or_prepare_registry_table(
        &mut self,
        engine: &IronwoodPirEngine,
        session_id: SessionId,
    ) -> Result<Option<PreparedPirTable<IronwoodTableData>>, StoreError> {
        if let Some(cached) = self.registry_cache.get(&session_id) {
            return Ok(Some(cached.clone()));
        }
        let Some(table) = self.find_registry_session(session_id).cloned() else {
            return Ok(None);
        };
        let rows = self.read_object(&table.rows_object)?;
        let prepared = engine.prepare_registry_table(&rows, table.descriptor.entries_count)?;
        if prepared.public_sha256 != table.descriptor.public_sha256 {
            return Err(StoreError::Integrity {
                reason: format!(
                    "re-prepared registry public_sha256 mismatch for session {}",
                    session_id
                ),
            });
        }
        self.registry_cache.insert(session_id, prepared.clone());
        Ok(Some(prepared))
    }

    /// Returns a cached prepared PIR table for a retained Payment Discovery `session_id`,
    /// or prepares and caches it on demand from its persisted 32 MiB raw table artifact.
    ///
    /// Verifies that `row_counts` has length `TABLE_ROWS_COUNT` and that the re-prepared
    /// `public_sha256` matches the published span descriptor.
    pub fn load_or_prepare_discovery_table(
        &mut self,
        engine: &IronwoodPirEngine,
        session_id: SessionId,
    ) -> Result<Option<PreparedPirTable<IronwoodTableData>>, StoreError> {
        if let Some(cached) = self.discovery_cache.get(&session_id) {
            return Ok(Some(cached.clone()));
        }
        let Some(epoch) = self.find_discovery_session(session_id).cloned() else {
            return Ok(None);
        };
        let row_counts: [u8; TABLE_ROWS_COUNT as usize] =
            epoch
                .row_counts
                .try_into()
                .map_err(|_| StoreError::Integrity {
                    reason: "stored discovery row_counts length != TABLE_ROWS_COUNT".to_owned(),
                })?;
        let rows = self.read_object(&epoch.rows_object)?;
        let prepared = engine.prepare_discovery_table(&rows, &row_counts)?;
        if prepared.public_sha256 != epoch.descriptor.public_sha256 {
            return Err(StoreError::Integrity {
                reason: format!(
                    "re-prepared discovery public_sha256 mismatch for session {}",
                    session_id
                ),
            });
        }
        self.discovery_cache.insert(session_id, prepared.clone());
        Ok(Some(prepared))
    }

    pub(super) fn prune_prepared_caches(&mut self) {
        let live_registry: HashSet<SessionId> = self
            .state
            .registry
            .iter()
            .flat_map(|p| p.tables.iter().map(|t| t.descriptor.session_id))
            .collect();
        self.registry_cache
            .retain(|sid, _| live_registry.contains(sid));

        let live_discovery: HashSet<SessionId> = self
            .state
            .discovery
            .iter()
            .flat_map(|p| p.epochs.iter().map(|e| e.descriptor.session_id))
            .collect();
        self.discovery_cache
            .retain(|sid, _| live_discovery.contains(sid));
    }

    fn verify_retained_state(&self) -> Result<(), StoreError> {
        for reg in self.state.registry.iter() {
            reg.map.validate_invariants()?;
            let map_bytes = self.read_object(&reg.map_object)?;
            if sha256_bytes(&map_bytes) != reg.map_sha256 {
                return Err(StoreError::Integrity {
                    reason: "persisted registry map object sha256 mismatch".to_owned(),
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
        for disc in self.state.discovery.iter() {
            disc.map.validate_invariants()?;
            let map_bytes = self.read_object(&disc.map_object)?;
            if sha256_bytes(&map_bytes) != disc.map_sha256 {
                return Err(StoreError::Integrity {
                    reason: "persisted discovery map object sha256 mismatch".to_owned(),
                });
            }
            for epoch in &disc.epochs {
                if epoch.rows_object.bytes != u64::from(TABLE_BYTES) {
                    return Err(StoreError::Integrity {
                        reason: "persisted discovery table rows length != TABLE_BYTES".to_owned(),
                    });
                }
                if epoch.setup_object.bytes != u64::from(P8_PUBLIC_SETUP_BYTES) {
                    return Err(StoreError::Integrity {
                        reason: "persisted discovery setup length != P8_PUBLIC_SETUP_BYTES"
                            .to_owned(),
                    });
                }
                let expected_overflow =
                    u64::from(epoch.descriptor.overflow_count) * u64::from(DISCOVERY_ENTRY_BYTES);
                if epoch.overflow_object.bytes != expected_overflow {
                    return Err(StoreError::Integrity {
                        reason: "persisted discovery overflow length mismatch".to_owned(),
                    });
                }
            }
        }
        Ok(())
    }
}
