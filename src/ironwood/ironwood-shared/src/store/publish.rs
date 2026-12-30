//! Publisher-agnostic commit APIs for [`IronwoodPublicationStore`]: incremental PIR
//! preparation, unchanged artifact reuse, chunked map persistence, rank index generation,
//! public spill file persistence, finality immutability enforcement, 2-slot ring advancement,
//! and evicted object garbage collection.

use super::error::StoreError;
use super::manifest::{
    verify_discovery_finality_immutability, verify_registry_finality_immutability,
    StoredDiscoveryEpoch, StoredDiscoveryPublication, StoredDiscoverySegment,
    StoredRegistryPublication, StoredRegistryTable,
};
use super::reload::IronwoodPublicationStore;
use crate::pir::{IronwoodPirEngine, PirBackend, PirDomain};
use crate::protocol::{
    KeyDigest, DATA_ENTRY_BYTES, DATA_ROW_ENTRIES_COUNT_MAX, DIGEST_BYTES, KEY_BYTES,
    RANK_INDEX_BYTES, ROW_BYTES,
};
use crate::table::BuiltDiscoverySegment;
use crate::wire::{
    build_discovery_map_and_chunks, build_registry_map_and_chunks, encode_rank_index,
    DiscoveryEpochDescriptor, DiscoveryMapDocumentParams, DiscoverySegmentDescriptor,
    RegistryMapDocumentParams, TableDescriptor, TableState,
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
    /// Total distinct registered keys across all tables (`u64`, up to `2^32`).
    pub total_entries_count: u64,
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
    /// Total canonical discovery entries indexed in this span (`pir + spill`).
    pub entries_count: u32,
    /// Entries stored inside the primary PIR bucket-row segments.
    pub pir_entries_count: u32,
    /// Entries stored inside the canonical public spill file.
    pub spill_entries_count: u32,
    /// Encoded canonical public spill file (`spill_entries_count * 1,858 B`).
    pub spill_bytes: Vec<u8>,
    /// SHA-256 digest of `spill_bytes`.
    pub spill_sha256: [u8; 32],
    /// Exact power-of-two bucket count (`discovery_n_buckets_for(entries_count)`).
    pub n_buckets: u32,
    /// Scope placement seed for bucket assignment and segment `0`.
    pub scope_seed: u32,
    /// Materialized `4k8` bucket-row segment tables sorted by `(bucket, segment)`.
    pub segments: Vec<BuiltDiscoverySegment>,
}

/// Per-span publication action: reuse the active snapshot's objects, install a pre-staged
/// epoch whose artifacts are already persisted on disk, or prepare new segments inline.
#[derive(Clone, Debug)]
pub enum DiscoverySpanPublish {
    /// Reuse the active publication's segment and spill artifacts for `epoch_id`, updating only
    /// `end_height` and the refreshed `anchor_height` state.
    Reuse {
        /// Contiguous span index.
        epoch_id: u32,
        /// Inclusive starting block height of this span.
        start_height: u32,
        /// Inclusive ending block height of this span.
        end_height: u32,
        /// Total canonical discovery entries indexed in this span.
        entries_count: u32,
    },
    /// Already-prepared epoch produced by [`IronwoodPublicationStore::stage_discovery_span`],
    /// allowing callers to serialize multi-epoch cold-start table preparation in `O(1)` memory.
    Staged(StoredDiscoveryEpoch),
    /// Prepare and install a freshly built span inline.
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
    /// Total canonical discovery entries across all spans (`pir + spill`).
    pub total_entries_count: u64,
    /// Running commitment over all discovery entries.
    pub running_hash: [u8; 32],
    /// Spans ordered strictly by contiguous `epoch_id`.
    pub spans: Vec<DiscoverySpanPublish>,
}

fn extract_table_rank_entries(
    rows_bytes: &[u8],
    entries_count: u32,
    out: &mut Vec<(KeyDigest, u32)>,
) {
    let row_len = ROW_BYTES as usize;
    let entry_len = DATA_ENTRY_BYTES as usize;
    let dig_len = DIGEST_BYTES as usize;
    let rank_start = (DIGEST_BYTES + KEY_BYTES) as usize;
    let rank_end = rank_start + RANK_INDEX_BYTES as usize;
    let slots_per_row = DATA_ROW_ENTRIES_COUNT_MAX as usize;

    for local_rank in 0..entries_count as usize {
        let row_idx = local_rank / slots_per_row;
        let slot_idx = local_rank % slots_per_row;
        let off = row_idx * row_len + slot_idx * entry_len;
        let digest: [u8; 32] = rows_bytes[off..off + dig_len]
            .try_into()
            .expect("32-byte digest");
        let rank_le: [u8; 4] = rows_bytes[off + rank_start..off + rank_end]
            .try_into()
            .expect("4-byte rank");
        out.push((KeyDigest::from_bytes(digest), u32::from_le_bytes(rank_le)));
    }
}

impl IronwoodPublicationStore {
    /// Commits a PKI Registry snapshot: prepares dirty PIR tables, reuses unchanged artifacts,
    /// persists immutable map chunks and sorted 36-byte rank index, enforces finality
    /// immutability across all chunks, and advances the 2-slot `[active, previous]` ring.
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
        let mut rank_entries = Vec::with_capacity(input.total_entries_count as usize);

        for meta in input.tables {
            extract_table_rank_entries(meta.rows_bytes, meta.entries_count, &mut rank_entries);
            let reusable = prev_active
                .as_ref()
                .and_then(|prev| prev.table_by_index(meta.table_index))
                .filter(|prev_t| {
                    prev_t.descriptor.entries_count == meta.entries_count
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
                if self.registry_cache.max_entries() > 0 {
                    newly_prepared.push((descriptor.session_id, prepared));
                }
                stored_tables.push(StoredRegistryTable {
                    descriptor: descriptor.clone(),
                    rows_object,
                    setup_object,
                });
                descriptors.push(descriptor);
            }
        }

        if let Some(prev) = prev_active.as_ref() {
            verify_registry_finality_immutability(prev, &stored_tables)?;
        }

        let (map, chunks) = build_registry_map_and_chunks(
            RegistryMapDocumentParams {
                network: input.network.to_owned(),
                genesis_hash: input.genesis_hash,
                activation_height: input.activation_height,
                anchor_height: input.anchor_height,
                anchor_hash: input.anchor_hash,
                total_entries_count: input.total_entries_count,
                running_hash: input.running_hash,
                tables: descriptors,
            },
            engine.profile_id(),
        )?;

        let mut chunk_objects = Vec::with_capacity(chunks.len());
        for (_, chunk_bytes, _) in chunks {
            chunk_objects.push(self.storage.install_bytes(&chunk_bytes)?);
        }
        let rank_index_bytes = encode_rank_index(&rank_entries);
        let rank_index_object = self.storage.install_bytes(&rank_index_bytes)?;

        let (map_json, map_sha256) = map.to_canonical_json_with_sha256()?;
        let map_object = self.storage.install_bytes(&map_json)?;
        let publication = StoredRegistryPublication {
            map,
            map_sha256,
            map_object,
            chunk_objects,
            rank_index_object,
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

    /// Prepares and persists one Discovery span's segment tables and public spill artifact
    /// directly to disk, reusing unchanged segments from the active publication and dropping
    /// raw 32 MiB row buffers and native P8 matrices before returning.
    ///
    /// Callers with multiple dirty epochs (e.g. cold-start backfill) should stage one epoch
    /// at a time and pass [`DiscoverySpanPublish::Staged`] to
    /// [`Self::commit_discovery_publication`] so peak memory stays bounded to a single epoch.
    pub fn stage_discovery_span(
        &mut self,
        engine: &IronwoodPirEngine,
        genesis_hash: [u8; 32],
        anchor_height: u32,
        built: DiscoverySpanInput,
    ) -> Result<StoredDiscoveryEpoch, StoreError> {
        if engine.domain() != PirDomain::Discovery {
            return Err(StoreError::Integrity {
                reason: "expected Discovery PIR engine domain".to_owned(),
            });
        }
        let prev_active = self.state.discovery.active.as_ref();
        let mut stored_segments = Vec::with_capacity(built.segments.len());
        let mut seg_descriptors = Vec::with_capacity(built.segments.len());
        let mut prepared_for_cache = Vec::new();

        for seg in built.segments {
            let reusable_seg = prev_active
                .and_then(|prev| prev.epoch_by_id(built.epoch_id))
                .and_then(|prev_e| {
                    prev_e.segments.iter().find(|prev_s| {
                        prev_s.descriptor.bucket == seg.bucket
                            && prev_s.descriptor.segment == seg.segment
                            && prev_s.descriptor.seed == seg.seed
                            && prev_s.descriptor.entries_count == seg.entries_count
                            && prev_s.descriptor.rows_sha256 == seg.rows_sha256
                    })
                });
            if let Some(prev_s) = reusable_seg {
                let seg_desc = DiscoverySegmentDescriptor::new(
                    &genesis_hash,
                    built.epoch_id,
                    seg.bucket,
                    seg.segment,
                    seg.seed,
                    seg.entries_count,
                    seg.rows_sha256,
                    prev_s.descriptor.public_sha256,
                )?;
                stored_segments.push(StoredDiscoverySegment {
                    descriptor: seg_desc.clone(),
                    rows_object: prev_s.rows_object.clone(),
                    setup_object: prev_s.setup_object.clone(),
                    row_counts: seg.row_counts.to_vec(),
                });
                seg_descriptors.push(seg_desc);
            } else {
                let prepared = engine.prepare_discovery_table(&seg.rows, &seg.row_counts)?;
                let rows_object = self.storage.install_bytes(&seg.rows)?;
                let setup_object = self.storage.install_bytes(&prepared.public_setup)?;
                let seg_desc = DiscoverySegmentDescriptor::new(
                    &genesis_hash,
                    built.epoch_id,
                    seg.bucket,
                    seg.segment,
                    seg.seed,
                    seg.entries_count,
                    seg.rows_sha256,
                    prepared.public_sha256,
                )?;
                if self.discovery_cache.max_entries() > 0 {
                    prepared_for_cache.push((seg_desc.session_id, prepared));
                }
                stored_segments.push(StoredDiscoverySegment {
                    descriptor: seg_desc.clone(),
                    rows_object,
                    setup_object,
                    row_counts: seg.row_counts.to_vec(),
                });
                seg_descriptors.push(seg_desc);
            }
        }

        let spill_object = if built.spill_entries_count > 0 {
            Some(self.storage.install_bytes(&built.spill_bytes)?)
        } else {
            None
        };

        let descriptor = DiscoveryEpochDescriptor::new(
            &genesis_hash,
            built.epoch_id,
            built.start_height,
            built.end_height,
            anchor_height,
            built.entries_count,
            built.pir_entries_count,
            built.spill_entries_count,
            built.spill_sha256,
            built.n_buckets,
            built.scope_seed,
            seg_descriptors,
        )?;
        for (session_id, prepared) in prepared_for_cache {
            self.discovery_cache.insert(session_id, prepared);
        }
        Ok(StoredDiscoveryEpoch {
            descriptor,
            segments: stored_segments,
            spill_object,
        })
    }

    /// Commits a Payment Discovery snapshot: prepares dirty bucket-row segment tables,
    /// persists canonical public spill files and immutable map chunks, reuses unchanged spans,
    /// enforces finality immutability across all chunks, and advances the 2-slot ring.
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
                        .and_then(|prev| prev.epoch_by_id(epoch_id))
                        .filter(|e| {
                            e.descriptor.start_height == start_height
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
                        prev_e.descriptor.pir_entries_count,
                        prev_e.descriptor.spill_entries_count,
                        prev_e.descriptor.spill_sha256,
                        prev_e.descriptor.n_buckets,
                        prev_e.descriptor.scope_seed,
                        prev_e.descriptor.tables.clone(),
                    )?;
                    stored_epochs.push(StoredDiscoveryEpoch {
                        descriptor: descriptor.clone(),
                        segments: prev_e.segments.clone(),
                        spill_object: prev_e.spill_object.clone(),
                    });
                    descriptors.push(descriptor);
                }
                DiscoverySpanPublish::Staged(stored) => {
                    descriptors.push(stored.descriptor.clone());
                    stored_epochs.push(stored);
                }
                DiscoverySpanPublish::Built(built) => {
                    let stored = self.stage_discovery_span(
                        engine,
                        input.genesis_hash,
                        input.anchor_height,
                        built,
                    )?;
                    descriptors.push(stored.descriptor.clone());
                    stored_epochs.push(stored);
                }
            }
        }

        if let Some(prev) = prev_active.as_ref() {
            verify_discovery_finality_immutability(prev, &stored_epochs)?;
        }

        let (map, chunks) = build_discovery_map_and_chunks(
            DiscoveryMapDocumentParams {
                genesis_hash: input.genesis_hash,
                activation_height: input.activation_height,
                anchor_height: input.anchor_height,
                anchor_hash: input.anchor_hash,
                total_entries_count: input.total_entries_count,
                running_hash: input.running_hash,
                epochs: descriptors,
            },
            engine.profile_id(),
        )?;

        let mut chunk_objects = Vec::with_capacity(chunks.len());
        for (_, chunk_bytes, _) in chunks {
            chunk_objects.push(self.storage.install_bytes(&chunk_bytes)?);
        }

        let (map_json, map_sha256) = map.to_canonical_json_with_sha256()?;
        let map_object = self.storage.install_bytes(&map_json)?;
        let publication = StoredDiscoveryPublication {
            map,
            map_sha256,
            map_object,
            chunk_objects,
            epochs: stored_epochs,
        };

        let mut next_state = self.state.clone();
        next_state.discovery.push(publication.clone());
        self.commit_ring_state(next_state)?;

        self.prune_prepared_caches();
        Ok(publication)
    }
}
