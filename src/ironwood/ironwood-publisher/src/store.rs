//! Atomic Ironwood publication store facade re-exporting
//! [`ironwood_shared::store::IronwoodPublicationStore`] and providing
//! [`IronwoodStorePublishExt`] to commit snapshots directly from
//! [`RegistryPublisher`] and [`DiscoveryPublisher`].

pub use ironwood_shared::store::{
    CanonicalMapPayload, DiscoveryPublishInput, DiscoverySpanInput, DiscoverySpanPublish,
    IronwoodPublicationStore, PublicationRingState, RegistryPublishInput, RegistryTableInput,
    RetainedPair, StoreError, StoredDiscoveryEpoch, StoredDiscoveryPublication,
    StoredDiscoverySegment, StoredRegistryPublication, StoredRegistryTable,
};

use ironwood_shared::IronwoodPirEngine;

use crate::discovery::DiscoveryPublisher;
use crate::registry::RegistryPublisher;

/// Convenience extension committing [`RegistryPublisher`] and [`DiscoveryPublisher`]
/// snapshots into [`IronwoodPublicationStore`].
pub trait IronwoodStorePublishExt {
    /// Publishes the active tick snapshot from [`RegistryPublisher`], returning
    /// [`StoreError::CatchingUp`] if the registry is still catching up.
    fn publish_registry_snapshot(
        &mut self,
        engine: &IronwoodPirEngine,
        registry: &RegistryPublisher,
    ) -> Result<StoredRegistryPublication, StoreError>;

    /// Publishes the active Discovery snapshot from [`DiscoveryPublisher`],
    /// reusing unchanged non-dirty spans and marking newly built spans clean after commit.
    fn publish_discovery_snapshot(
        &mut self,
        engine: &IronwoodPirEngine,
        discovery: &mut DiscoveryPublisher,
    ) -> Result<StoredDiscoveryPublication, StoreError>;
}

impl IronwoodStorePublishExt for IronwoodPublicationStore {
    fn publish_registry_snapshot(
        &mut self,
        engine: &IronwoodPirEngine,
        registry: &RegistryPublisher,
    ) -> Result<StoredRegistryPublication, StoreError> {
        if registry.is_catching_up() {
            return Err(StoreError::CatchingUp);
        }
        let snapshot = registry.active_snapshot().ok_or(StoreError::Integrity {
            reason: "registry has no published tick snapshot".to_owned(),
        })?;
        let tables = snapshot
            .tables
            .iter()
            .map(|meta| RegistryTableInput {
                table_index: meta.table_index,
                entries_count: meta.entries_count,
                state: meta.state,
                rows_bytes: meta.rows_bytes(),
                rows_sha256: meta.rows_sha256,
            })
            .collect();
        self.commit_registry_publication(
            engine,
            RegistryPublishInput {
                network: &snapshot.network,
                genesis_hash: snapshot.genesis_hash,
                activation_height: snapshot.activation_height,
                anchor_height: snapshot.anchor_height,
                anchor_hash: snapshot.anchor_hash,
                total_entries_count: snapshot.total_entries_count,
                running_hash: snapshot.running_hash,
                tables,
            },
        )
    }

    fn publish_discovery_snapshot(
        &mut self,
        engine: &IronwoodPirEngine,
        discovery: &mut DiscoveryPublisher,
    ) -> Result<StoredDiscoveryPublication, StoreError> {
        if discovery.is_catching_up() {
            return Err(StoreError::CatchingUp);
        }
        let anchor_height = discovery.last_height().ok_or(StoreError::CatchingUp)?;
        let cfg = discovery.config();
        let active_epochs = discovery.active_epochs_count();
        let mut spans = Vec::with_capacity(active_epochs as usize);
        let mut built_epoch_ids = Vec::new();

        for epoch_id in 0..active_epochs {
            let dirty =
                discovery
                    .is_epoch_dirty(epoch_id)
                    .map_err(|err| StoreError::Integrity {
                        reason: err.to_string(),
                    })?;
            let entries_count =
                discovery
                    .epoch_entries_count(epoch_id)
                    .map_err(|err| StoreError::Integrity {
                        reason: err.to_string(),
                    })?;
            let (start_height, end_height, _closed) =
                discovery
                    .epoch_bounds(epoch_id)
                    .map_err(|err| StoreError::Integrity {
                        reason: err.to_string(),
                    })?;

            let reusable = !dirty
                && self
                    .active_discovery()
                    .and_then(|prev| prev.epochs.get(epoch_id as usize))
                    .is_some_and(|prev_e| {
                        prev_e.descriptor.epoch_id == epoch_id
                            && prev_e.descriptor.start_height == start_height
                            && prev_e.descriptor.entries_count == entries_count
                    });

            if reusable {
                spans.push(DiscoverySpanPublish::Reuse {
                    epoch_id,
                    start_height,
                    end_height,
                    entries_count,
                });
            } else {
                let built =
                    discovery
                        .build_span_tables(epoch_id)
                        .map_err(|err| StoreError::Integrity {
                            reason: err.to_string(),
                        })?;
                built_epoch_ids.push(epoch_id);
                // Serialize epoch table preparation one epoch at a time: persist this epoch's
                // raw rows and public setup to disk immediately and drop its 32 MiB row buffers
                // before building the next epoch so cold-start backfill stays O(1) in RAM.
                let staged = self.stage_discovery_span(
                    engine,
                    cfg.genesis_hash,
                    anchor_height,
                    DiscoverySpanInput {
                        epoch_id,
                        start_height: built.start_height,
                        end_height: built.end_height,
                        entries_count: built.entries_count,
                        pir_entries_count: built.pir_entries_count,
                        spill_entries_count: built.spill_entries_count,
                        spill_bytes: built.spill_bytes,
                        spill_sha256: built.spill_sha256,
                        n_buckets: built.n_buckets,
                        scope_seed: built.scope_seed,
                        segments: built.segments,
                    },
                )?;
                spans.push(DiscoverySpanPublish::Staged(staged));
            }
        }

        let publication = self.commit_discovery_publication(
            engine,
            DiscoveryPublishInput {
                genesis_hash: cfg.genesis_hash,
                activation_height: cfg.activation_height,
                anchor_height,
                anchor_hash: discovery.last_block_hash(),
                total_entries_count: discovery.total_entries_count(),
                running_hash: discovery.running_hash(),
                spans,
            },
        )?;

        for epoch_id in built_epoch_ids {
            discovery
                .mark_epoch_clean(epoch_id)
                .map_err(|err| StoreError::Integrity {
                    reason: err.to_string(),
                })?;
        }
        Ok(publication)
    }
}
