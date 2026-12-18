//! Publisher-agnostic commit APIs for [`IronwoodPublicationStore`]: incremental PIR
//! preparation, unchanged artifact reuse, finality immutability enforcement,
//! 2-slot ring advancement, and evicted object garbage collection.

use super::error::StoreError;
use super::manifest::{
    verify_discovery_finality_immutability, verify_registry_finality_immutability,
    StoredDiscoveryEpoch, StoredDiscoveryPublication, StoredDiscoverySegment,
    StoredRegistryPublication, StoredRegistryTable,
};
use super::reload::IronwoodPublicationStore;
use crate::pir::{IronwoodPirEngine, PirBackend, PirDomain};
use crate::table::BuiltDiscoverySegment;
use crate::wire::{
    DiscoveryEpochDescriptor, DiscoveryMapDocument, DiscoveryMapDocumentParams,
    DiscoverySegmentDescriptor, RegistryMapDocument, RegistryMapDocumentParams, TableDescriptor,
    TableState,
};

/// One PKI Registry table submitted for durable publication.
#[derive(Clone, Copy, Debug)]
pub struct RegistryTableInput<'a> {
    /// Contiguous table index within the registry map.
    pub table_index: u32,
    /// Number of occupied slots in this table (`0..=20,480`).
    pub entries_count: u32,
    /// Lifecycle state derived from table occupancy and anchor height.
    pub state: TableState,
    /// Raw `4,096 × 8,192 B` (`32 MiB`) row buffer.
    pub rows_bytes: &'a [u8],
    /// SHA-256 digest of `rows_bytes`.
    pub rows_sha256: [u8; 32],
}

/// Complete PKI Registry snapshot submitted to [`IronwoodPublicationStore::commit_registry_publication`].
#[derive(Clone, Debug)]
pub struct RegistryPublishInput<'a> {
    /// Network name recorded in `/registry/v1/map` (e.g. `"regtest"`).
    pub network: &'a str,
    /// Chain genesis hash.
    pub genesis_hash: [u8; 32],
    /// NU9 activation height.
    pub activation_height: u32,
    /// Published anchor block height.
    pub anchor_height: u32,
    /// Published anchor block hash.
    pub anchor_hash: [u8; 32],
    /// Total distinct registered keys across all tables.
    pub total_entries_count: u32,
    /// Running commitment over all registered entries.
    pub running_hash: [u8; 32],
    /// Tables ordered strictly by contiguous `table_index`.
    pub tables: Vec<RegistryTableInput<'a>>,
}

/// Newly materialized Discovery span submitted for durable publication.
#[derive(Clone, Debug)]
pub struct DiscoverySpanInput {
    /// Contiguous span index.
    pub epoch_id: u32,
    /// Inclusive starting block height of this span.
    pub start_height: u32,
    /// Inclusive ending block height of this span.
    pub end_height: u32,
    /// Total occupied discovery entries in this span.
    pub entries_count: u32,
    /// Power-of-two bucket count (`1..=64`).
    pub n_buckets: u32,
    /// Scope placement seed for bucket assignment and segment `0`.
    pub scope_seed: u32,
    /// Materialized `4k8` bucket-row segment tables sorted by `(bucket, segment)`.
    pub segments: Vec<BuiltDiscoverySegment>,
}

/// Per-span publication action: reuse the active snapshot's objects or prepare new segments.
#[derive(Clone, Debug)]
pub enum DiscoverySpanPublish {
    /// Reuse the active publication's segment artifacts for `epoch_id`, updating only `end_height`
    /// and the refreshed `anchor_height` state.
    Reuse {
        /// Contiguous span index.
        epoch_id: u32,
        /// Inclusive starting block height of this span.
        start_height: u32,
        /// Inclusive ending block height of this span.
        end_height: u32,
        /// Total occupied discovery entries in this span.
        entries_count: u32,
    },
    /// Prepare and install a freshly built span.
    Built(DiscoverySpanInput),
}

/// Complete Discovery snapshot submitted to [`IronwoodPublicationStore::commit_discovery_publication`].
#[derive(Clone, Debug)]
pub struct DiscoveryPublishInput {
    /// Chain genesis hash.
    pub genesis_hash: [u8; 32],
    /// NU9 activation height.
    pub activation_height: u32,
    /// Published anchor block height.
    pub anchor_height: u32,
    /// Published anchor block hash.
    pub anchor_hash: [u8; 32],
    /// Total discovery entries across all spans.
    pub total_entries_count: u32,
    /// Running commitment over all discovery entries.
    pub running_hash: [u8; 32],
    /// Spans ordered strictly by contiguous `epoch_id`.
    pub spans: Vec<DiscoverySpanPublish>,
}

impl IronwoodPublicationStore {
    /// Commits a PKI Registry snapshot: prepares dirty PIR tables, reuses unchanged artifacts,
    /// installs immutable objects, enforces finality immutability, and advances the 2-slot
    /// `[active, previous]` ring while garbage-collecting evicted predecessors.
    pub fn commit_registry_publication(
        &mut self,
        engine: &IronwoodPirEngine,
        input: RegistryPublishInput<'_>,
    ) -> Result<StoredRegistryPublication, StoreError> {
        if engine.domain() != PirDomain::Registry {
            return Err(StoreError::Integrity {
                reason: "expected Registry PIR engine domain".to_owned(),
            });
        }

        let prev_active = self.state.registry.active.clone();
        let mut stored_tables = Vec::with_capacity(input.tables.len());
        let mut descriptors = Vec::with_capacity(input.tables.len());
        let mut newly_prepared = Vec::new();

        for meta in input.tables {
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
                    &input.genesis_hash,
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
                    engine.prepare_registry_table(meta.rows_bytes, meta.entries_count)?;
                let rows_object = self.storage.install_bytes(meta.rows_bytes)?;
                let setup_object = self.storage.install_bytes(&prepared.public_setup)?;
                let descriptor = TableDescriptor::new(
                    &input.genesis_hash,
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
            network: input.network.to_owned(),
            genesis_hash: input.genesis_hash,
            activation_height: input.activation_height,
            anchor_height: input.anchor_height,
            anchor_hash: input.anchor_hash,
            total_entries_count: input.total_entries_count,
            running_hash: input.running_hash,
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

    /// Commits a Payment Discovery snapshot: prepares dirty bucket-row segment tables,
    /// reuses unchanged spans, installs immutable objects, enforces finality immutability,
    /// and advances the 2-slot `[active, previous]` ring.
    pub fn commit_discovery_publication(
        &mut self,
        engine: &IronwoodPirEngine,
        input: DiscoveryPublishInput,
    ) -> Result<StoredDiscoveryPublication, StoreError> {
        if engine.domain() != PirDomain::Discovery {
            return Err(StoreError::Integrity {
                reason: "expected Discovery PIR engine domain".to_owned(),
            });
        }

        let prev_active = self.state.discovery.active.clone();
        let mut stored_epochs = Vec::with_capacity(input.spans.len());
        let mut descriptors = Vec::with_capacity(input.spans.len());
        let mut newly_prepared = Vec::new();

        for span in input.spans {
            match span {
                DiscoverySpanPublish::Reuse {
                    epoch_id,
                    start_height,
                    end_height,
                    entries_count,
                } => {
                    let prev_e = prev_active
                        .as_ref()
                        .and_then(|prev| prev.epochs.get(epoch_id as usize))
                        .filter(|e| {
                            e.descriptor.epoch_id == epoch_id
                                && e.descriptor.start_height == start_height
                                && e.descriptor.entries_count == entries_count
                        })
                        .ok_or_else(|| StoreError::Integrity {
                            reason: format!(
                                "cannot reuse discovery span {epoch_id}: no matching active span"
                            ),
                        })?;
                    let descriptor = DiscoveryEpochDescriptor::new(
                        &input.genesis_hash,
                        epoch_id,
                        start_height,
                        end_height,
                        input.anchor_height,
                        entries_count,
                        prev_e.descriptor.n_buckets,
                        prev_e.descriptor.scope_seed,
                        prev_e.descriptor.tables.clone(),
                    )?;
                    stored_epochs.push(StoredDiscoveryEpoch {
                        descriptor: descriptor.clone(),
                        segments: prev_e.segments.clone(),
                    });
                    descriptors.push(descriptor);
                }
                DiscoverySpanPublish::Built(built) => {
                    let mut stored_segments = Vec::with_capacity(built.segments.len());
                    let mut seg_descriptors = Vec::with_capacity(built.segments.len());

                    for seg in built.segments {
                        let prepared =
                            engine.prepare_discovery_table(&seg.rows, &seg.row_counts)?;
                        let rows_object = self.storage.install_bytes(&seg.rows)?;
                        let setup_object = self.storage.install_bytes(&prepared.public_setup)?;
                        let seg_desc = DiscoverySegmentDescriptor::new(
                            &input.genesis_hash,
                            built.epoch_id,
                            seg.bucket,
                            seg.segment,
                            seg.seed,
                            seg.entries_count,
                            seg.rows_sha256,
                            prepared.public_sha256,
                        )?;
                        newly_prepared.push((seg_desc.session_id, prepared));
                        stored_segments.push(StoredDiscoverySegment {
                            descriptor: seg_desc.clone(),
                            rows_object,
                            setup_object,
                            row_counts: seg.row_counts.to_vec(),
                        });
                        seg_descriptors.push(seg_desc);
                    }

                    let descriptor = DiscoveryEpochDescriptor::new(
                        &input.genesis_hash,
                        built.epoch_id,
                        built.start_height,
                        built.end_height,
                        input.anchor_height,
                        built.entries_count,
                        built.n_buckets,
                        built.scope_seed,
                        seg_descriptors,
                    )?;
                    stored_epochs.push(StoredDiscoveryEpoch {
                        descriptor: descriptor.clone(),
                        segments: stored_segments,
                    });
                    descriptors.push(descriptor);
                }
            }
        }

        let map = DiscoveryMapDocument::new(DiscoveryMapDocumentParams {
            genesis_hash: input.genesis_hash,
            activation_height: input.activation_height,
            anchor_height: input.anchor_height,
            anchor_hash: input.anchor_hash,
            total_entries_count: input.total_entries_count,
            running_hash: input.running_hash,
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
}
