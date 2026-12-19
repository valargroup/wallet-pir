//! PKI Registry and Payment Discovery publication workflows: incremental PIR
//! preparation, unchanged artifact reuse, finality immutability enforcement,
//! 2-slot ring advancement, and evicted object garbage collection.

use ironwood_shared::{
    DiscoveryEpochDescriptor, DiscoveryMapDocument, DiscoveryMapDocumentParams, IronwoodPirEngine,
    PirBackend, PirDomain, RegistryMapDocument, RegistryMapDocumentParams, TableDescriptor,
    TABLE_BYTES,
};

use super::manifest::{
    verify_discovery_finality_immutability, verify_registry_finality_immutability,
    PublicationRingState, StoredDiscoveryEpoch, StoredDiscoveryPublication,
    StoredRegistryPublication, StoredRegistryTable,
};
use super::reload::IronwoodPublicationStore;
use crate::discovery::DiscoveryPublisher;
use crate::error::StoreError;
use crate::registry::RegistryPublisher;

impl IronwoodPublicationStore {
    /// Publishes the active tick snapshot from [`RegistryPublisher`]: prepares dirty PIR
    /// tables, reuses unchanged artifacts, installs immutable objects into the content-addressed
    /// store, enforces finality immutability, and atomically advances the 2-slot
    /// `[active, previous]` ring while garbage-collecting evicted predecessors.
    ///
    /// Preserves the current `catching_up` flag so multi-domain coordinators can keep the
    /// serving gate closed until both Registry and Discovery commits succeed.
    pub fn publish_registry_snapshot(
        &mut self,
        engine: &IronwoodPirEngine,
        registry: &RegistryPublisher,
    ) -> Result<StoredRegistryPublication, StoreError> {
        if engine.domain() != PirDomain::Registry {
            return Err(StoreError::Integrity {
                reason: "expected Registry PIR engine domain".to_owned(),
            });
        }
        if registry.is_catching_up() {
            return Err(StoreError::CatchingUp);
        }
        let snapshot = registry.active_snapshot().ok_or(StoreError::Integrity {
            reason: "registry has no published tick snapshot".to_owned(),
        })?;

        let prev_active = self.state.registry.active.clone();
        let mut stored_tables = Vec::with_capacity(snapshot.tables.len());
        let mut descriptors = Vec::with_capacity(snapshot.tables.len());
        let mut newly_prepared = Vec::new();

        for meta in &snapshot.tables {
            let reusable = prev_active
                .as_ref()
                .and_then(|prev| prev.tables.get(meta.table_index as usize))
                .filter(|prev_t| {
                    prev_t.descriptor.table_index == meta.table_index
                        && prev_t.descriptor.entries_count == meta.entries_count
                        && prev_t.descriptor.rows_sha256 == meta.rows_sha256
                });

            if let Some(prev_t) = reusable {
                let descriptor = TableDescriptor::new(
                    &snapshot.genesis_hash,
                    meta.table_index,
                    meta.entries_count,
                    meta.state,
                    meta.rows_sha256,
                    prev_t.descriptor.public_sha256,
                )?;
                stored_tables.push(StoredRegistryTable {
                    descriptor: descriptor.clone(),
                    rows_object: prev_t.rows_object.clone(),
                    setup_object: prev_t.setup_object.clone(),
                });
                descriptors.push(descriptor);
            } else {
                let prepared =
                    engine.prepare_registry_table(meta.rows_bytes(), meta.entries_count)?;
                let rows_object = self.storage.install_bytes(meta.rows_bytes())?;
                let setup_object = self.storage.install_bytes(&prepared.public_setup)?;
                let descriptor = TableDescriptor::new(
                    &snapshot.genesis_hash,
                    meta.table_index,
                    meta.entries_count,
                    meta.state,
                    meta.rows_sha256,
                    prepared.public_sha256,
                )?;
                newly_prepared.push((descriptor.session_id, prepared));
                stored_tables.push(StoredRegistryTable {
                    descriptor: descriptor.clone(),
                    rows_object,
                    setup_object,
                });
                descriptors.push(descriptor);
            }
        }

        let map = RegistryMapDocument::new(RegistryMapDocumentParams {
            network: snapshot.network.clone(),
            genesis_hash: snapshot.genesis_hash,
            activation_height: snapshot.activation_height,
            anchor_height: snapshot.anchor_height,
            anchor_hash: snapshot.anchor_hash,
            total_entries_count: snapshot.total_entries_count,
            running_hash: snapshot.running_hash,
            tables: descriptors,
        })?;

        if let Some(prev) = prev_active.as_ref() {
            verify_registry_finality_immutability(&prev.map, &map)?;
        }

        let (map_json, map_sha256) = map.to_canonical_json_with_sha256()?;
        let map_object = self.storage.install_bytes(&map_json)?;
        let publication = StoredRegistryPublication {
            map,
            map_sha256,
            map_object,
            tables: stored_tables,
        };

        let mut next_state = self.state.clone();
        next_state.registry.push(publication.clone());
        self.commit_ring_state(next_state)?;

        for (session_id, prepared) in newly_prepared {
            self.registry_cache.insert(session_id, prepared);
        }
        self.prune_prepared_caches();
        Ok(publication)
    }

    /// Publishes a canonical Payment Discovery snapshot from [`DiscoveryPublisher`]:
    /// builds and prepares dirty spans, reuses unchanged spans, installs immutable
    /// artifacts (map, 32 MiB table, 45,056 B setup, lossless overflow blob), enforces
    /// finality immutability, and atomically advances the 2-slot `[active, previous]`
    /// ring while garbage-collecting evicted predecessors.
    pub fn publish_discovery_snapshot(
        &mut self,
        engine: &IronwoodPirEngine,
        discovery: &mut DiscoveryPublisher,
    ) -> Result<StoredDiscoveryPublication, StoreError> {
        if engine.domain() != PirDomain::Discovery {
            return Err(StoreError::Integrity {
                reason: "expected Discovery PIR engine domain".to_owned(),
            });
        }
        if discovery.is_catching_up() {
            return Err(StoreError::CatchingUp);
        }
        let anchor_height = discovery.last_height().ok_or(StoreError::CatchingUp)?;
        let cfg = discovery.config();
        let prev_active = self.state.discovery.active.clone();

        let active_epochs = discovery.active_epochs_count();
        let mut stored_epochs = Vec::with_capacity(active_epochs as usize);
        let mut descriptors = Vec::with_capacity(active_epochs as usize);
        let mut newly_prepared = Vec::new();
        let mut table_scratch: Option<Vec<u8>> = None;

        for epoch_id in 0..active_epochs {
            let dirty = discovery.is_epoch_dirty(epoch_id)?;
            let (entries_count, overflow_count) = discovery.epoch_counts(epoch_id)?;
            let (start_height, end_height, _closed) = discovery.epoch_bounds(epoch_id)?;

            let reusable = (!dirty)
                .then(|| {
                    prev_active
                        .as_ref()
                        .and_then(|prev| prev.epochs.get(epoch_id as usize))
                        .filter(|prev_e| {
                            prev_e.descriptor.epoch_id == epoch_id
                                && prev_e.descriptor.start_height == start_height
                                && prev_e.descriptor.entries_count == entries_count
                                && prev_e.descriptor.overflow_count == overflow_count
                        })
                })
                .flatten();

            if let Some(prev_e) = reusable {
                let descriptor = DiscoveryEpochDescriptor::new(
                    &cfg.genesis_hash,
                    epoch_id,
                    start_height,
                    end_height,
                    anchor_height,
                    entries_count,
                    overflow_count,
                    prev_e.descriptor.rows_sha256,
                    prev_e.descriptor.public_sha256,
                    prev_e.descriptor.overflow_sha256,
                )?;
                stored_epochs.push(StoredDiscoveryEpoch {
                    descriptor: descriptor.clone(),
                    rows_object: prev_e.rows_object.clone(),
                    setup_object: prev_e.setup_object.clone(),
                    overflow_object: prev_e.overflow_object.clone(),
                    row_counts: prev_e.row_counts.clone(),
                });
                descriptors.push(descriptor);
            } else {
                let scratch = table_scratch.get_or_insert_with(|| vec![0u8; TABLE_BYTES as usize]);
                let built = discovery.build_span_table_into(epoch_id, scratch)?;
                let (overflow_bytes, overflow_sha256) = discovery.build_span_overflow(epoch_id)?;
                let prepared = engine.prepare_discovery_table(scratch, &built.row_counts)?;

                let rows_object = self.storage.install_bytes(scratch)?;
                let setup_object = self.storage.install_bytes(&prepared.public_setup)?;
                let overflow_object = self.storage.install_bytes(&overflow_bytes)?;

                let descriptor = DiscoveryEpochDescriptor::new(
                    &cfg.genesis_hash,
                    epoch_id,
                    built.start_height,
                    built.end_height,
                    anchor_height,
                    built.entries_count,
                    built.overflow_count,
                    built.rows_sha256,
                    prepared.public_sha256,
                    overflow_sha256,
                )?;
                discovery.mark_epoch_clean(epoch_id)?;
                newly_prepared.push((descriptor.session_id, prepared));
                stored_epochs.push(StoredDiscoveryEpoch {
                    descriptor: descriptor.clone(),
                    rows_object,
                    setup_object,
                    overflow_object,
                    row_counts: built.row_counts.to_vec(),
                });
                descriptors.push(descriptor);
            }
        }

        let map = DiscoveryMapDocument::new(DiscoveryMapDocumentParams {
            genesis_hash: cfg.genesis_hash,
            activation_height: cfg.activation_height,
            anchor_height,
            anchor_hash: discovery.last_block_hash(),
            total_entries_count: discovery.total_entries_count(),
            total_overflow_count: discovery.total_overflow_count(),
            running_hash: discovery.running_hash(),
            epochs: descriptors,
        })?;

        if let Some(prev) = prev_active.as_ref() {
            verify_discovery_finality_immutability(&prev.map, &map)?;
        }

        let (map_json, map_sha256) = map.to_canonical_json_with_sha256()?;
        let map_object = self.storage.install_bytes(&map_json)?;
        let publication = StoredDiscoveryPublication {
            map,
            map_sha256,
            map_object,
            epochs: stored_epochs,
        };

        let mut next_state = self.state.clone();
        next_state.discovery.push(publication.clone());
        self.commit_ring_state(next_state)?;

        for (session_id, prepared) in newly_prepared {
            self.discovery_cache.insert(session_id, prepared);
        }
        self.prune_prepared_caches();
        Ok(publication)
    }

    fn commit_ring_state(&mut self, next_state: PublicationRingState) -> Result<(), StoreError> {
        let previous_refs = self.state.all_object_references();
        let next_refs = next_state.all_object_references();
        self.storage
            .commit_record_with_retention(&next_state, previous_refs, next_refs)?;
        self.state = next_state;
        Ok(())
    }
}
