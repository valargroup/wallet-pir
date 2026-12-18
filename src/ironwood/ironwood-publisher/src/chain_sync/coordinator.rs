//! Phased chain synchronization coordinator reconciling forks, replaying
//! canonical NU9 blocks, committing durable PIR publications, and gating
//! `catching_up` (`HTTP 503`) across Registry and Discovery.

use std::collections::HashMap;

use ironwood_shared::{latest_publish_anchor, IronwoodPirEngine, FINALITY_DEPTH_BLOCKS};
use zakura_server_chain::ironwood::IronwoodBlockPayloads;

use super::source::{
    ingest_discovery_decoded_block, ingest_registry_decoded_block, IronwoodChainSource,
};
use crate::discovery::DiscoveryPublisher;
use crate::error::PublisherError;
use crate::registry::{target_anchor_height_for_tip, RegistryPublisher};
use crate::store::{IronwoodPublicationStore, IronwoodStorePublishExt};

/// Summary returned after synchronizing both engines and the publication store to a chain tip.
#[derive(Copy, Clone, Eq, PartialEq, Debug, Default)]
pub struct ChainSyncOutcome {
    /// Observed canonical chain tip height.
    pub tip_height: u32,
    /// Target anchor height (`tip_height - 2`, 3 inclusive confirmations), if `tip_height >= 2`.
    pub target_anchor_height: Option<u32>,
    /// Lowest common ancestor restored if a chain reorganization was detected and rolled back.
    pub reorg_common_ancestor: Option<u32>,
    /// Number of unique canonical blocks fetched and ingested during this sync pass.
    pub blocks_ingested: u32,
    /// `true` iff a new PKI Registry publication was committed during this pass.
    pub registry_published: bool,
    /// `true` iff a new Payment Discovery publication was committed during this pass.
    pub discovery_published: bool,
    /// Current `catching_up` (`HTTP 503`) gate state after the pass completes.
    pub is_catching_up: bool,
}

/// Coordinates [`RegistryPublisher`], [`DiscoveryPublisher`], PIR preparation engines,
/// and durable [`IronwoodPublicationStore`] against a canonical [`IronwoodChainSource`].
pub struct IronwoodChainCoordinator {
    registry: RegistryPublisher,
    discovery: DiscoveryPublisher,
    registry_engine: IronwoodPirEngine,
    discovery_engine: IronwoodPirEngine,
    store: IronwoodPublicationStore,
}

impl IronwoodChainCoordinator {
    /// Constructs a coordinator owning both state engines, their PIR preparation engines,
    /// and the durable publication store.
    pub fn new(
        registry: RegistryPublisher,
        discovery: DiscoveryPublisher,
        registry_engine: IronwoodPirEngine,
        discovery_engine: IronwoodPirEngine,
        store: IronwoodPublicationStore,
    ) -> Self {
        Self {
            registry,
            discovery,
            registry_engine,
            discovery_engine,
            store,
        }
    }

    /// Returns a shared reference to the PKI Registry publisher engine.
    pub fn registry(&self) -> &RegistryPublisher {
        &self.registry
    }

    /// Returns a shared reference to the Payment Discovery publisher engine.
    pub fn discovery(&self) -> &DiscoveryPublisher {
        &self.discovery
    }

    /// Returns a shared reference to the durable publication store.
    pub fn store(&self) -> &IronwoodPublicationStore {
        &self.store
    }

    /// Returns a mutable reference to the durable publication store.
    pub fn store_mut(&mut self) -> &mut IronwoodPublicationStore {
        &mut self.store
    }

    /// Synchronizes both engines from `source` up to `anchor_height = tip_height - 2`
    /// (3 inclusive confirmations):
    /// - [`RegistryPublisher`] advances to `latest_publish_anchor(tip_height, activation)`
    ///   (unconditional 4-block tick alignment `<= tip - 2`).
    /// - [`DiscoveryPublisher`] advances to `target_anchor = tip_height - 2`.
    ///
    /// Keeps `store.is_catching_up() == true` (`HTTP 503`) during cold replay and reorgs
    /// until both engines reach their canonical targets and persist all PIR artifacts.
    pub async fn sync_to_tip<S: IronwoodChainSource>(
        &mut self,
        source: &S,
        tip_height: u32,
    ) -> Result<ChainSyncOutcome, PublisherError> {
        let activation = self.registry.config().activation_height;
        let Some(target_anchor) = target_anchor_height_for_tip(tip_height) else {
            return Ok(ChainSyncOutcome {
                tip_height,
                target_anchor_height: None,
                is_catching_up: self.store.is_catching_up(),
                ..Default::default()
            });
        };
        if target_anchor < activation {
            return Ok(ChainSyncOutcome {
                tip_height,
                target_anchor_height: Some(target_anchor),
                is_catching_up: self.store.is_catching_up(),
                ..Default::default()
            });
        }

        let target_registry_tick =
            latest_publish_anchor(tip_height, activation).unwrap_or(activation);
        let mut outcome = ChainSyncOutcome {
            tip_height,
            target_anchor_height: Some(target_anchor),
            ..Default::default()
        };

        // Phase 1: Reconcile committed heights against canonical hashes and roll back any fork.
        outcome.reorg_common_ancestor = self
            .reconcile_forks(source, target_registry_tick, target_anchor)
            .await?;

        // Phase 2: Close the serving gate if either engine trails its target anchor.
        self.engage_catch_up_if_behind(target_registry_tick, target_anchor)?;

        // Phase 3: Fetch required blocks once and replay each engine contiguously.
        outcome.blocks_ingested = self
            .replay_to_targets(source, activation, target_registry_tick, target_anchor)
            .await?;

        // Phase 4: Publish updated snapshots and open the serving gate only after both commit.
        let (reg_pub, disc_pub) = self.publish_if_changed(target_registry_tick, target_anchor)?;
        outcome.registry_published = reg_pub;
        outcome.discovery_published = disc_pub;
        outcome.is_catching_up = self.store.is_catching_up();
        Ok(outcome)
    }

    async fn reconcile_forks<S: IronwoodChainSource>(
        &mut self,
        source: &S,
        target_registry_tick: u32,
        target_anchor: u32,
    ) -> Result<Option<u32>, PublisherError> {
        let mut common_ancestor_seen: Option<u32> = None;
        if let Some(reg_height) = self.registry.current_height() {
            let check = reg_height.min(target_registry_tick);
            let local_hash = self.registry.block_state(check).map(|s| s.block_hash);
            let canonical_hash = source.block_hash_at(check).await?;
            if reg_height > target_registry_tick || local_hash != Some(canonical_hash) {
                let anc = self.find_registry_common_ancestor(source, check).await?;
                self.store.set_catching_up(true)?;
                self.registry.reorg_to(anc)?;
                common_ancestor_seen = Some(anc);
            }
        }
        if let Some(disc_height) = self.discovery.last_height() {
            let check = disc_height.min(target_anchor);
            let local_hash = self.discovery.block_hash_at(check);
            let canonical_hash = source.block_hash_at(check).await?;
            if disc_height > target_anchor || local_hash != Some(canonical_hash) {
                let anc = self.find_discovery_common_ancestor(source, check).await?;
                self.store.set_catching_up(true)?;
                self.discovery.reorg_to(anc)?;
                common_ancestor_seen = Some(match common_ancestor_seen {
                    Some(prev) => prev.min(anc),
                    None => anc,
                });
            }
        }
        Ok(common_ancestor_seen)
    }

    fn engage_catch_up_if_behind(
        &mut self,
        target_registry_tick: u32,
        target_anchor: u32,
    ) -> Result<(), PublisherError> {
        let reg_behind = self
            .registry
            .current_height()
            .is_none_or(|h| h < target_registry_tick);
        let disc_behind = self
            .discovery
            .last_height()
            .is_none_or(|h| h < target_anchor);
        if reg_behind || disc_behind {
            self.store.set_catching_up(true)?;
            if reg_behind {
                self.registry.begin_catch_up(target_registry_tick);
            }
            if disc_behind {
                self.discovery.begin_catch_up(target_anchor);
            }
        }
        Ok(())
    }

    async fn replay_to_targets<S: IronwoodChainSource>(
        &mut self,
        source: &S,
        activation: u32,
        target_registry_tick: u32,
        target_anchor: u32,
    ) -> Result<u32, PublisherError> {
        let mut fetched_blocks: HashMap<u32, IronwoodBlockPayloads> = HashMap::new();

        let mut next_reg = self.registry.current_height().map_or(activation, |h| h + 1);
        while next_reg <= target_registry_tick {
            let block = fetch_block_cached(source, &mut fetched_blocks, next_reg).await?;
            if let Some(prev_hash) = self.registry.current_block_hash() {
                if block.prev_block_hash != prev_hash {
                    self.store.set_catching_up(true)?;
                    return Err(PublisherError::ChainSync(format!(
                        "block {next_reg} prev_block_hash diverged mid-replay"
                    )));
                }
            }
            ingest_registry_decoded_block(&mut self.registry, block)?;
            next_reg += 1;
        }

        let mut next_disc = self.discovery.last_height().map_or(activation, |h| h + 1);
        while next_disc <= target_anchor {
            let block = fetch_block_cached(source, &mut fetched_blocks, next_disc).await?;
            if self.discovery.last_height().is_some()
                && block.prev_block_hash != self.discovery.last_block_hash()
            {
                self.store.set_catching_up(true)?;
                return Err(PublisherError::ChainSync(format!(
                    "discovery block {next_disc} prev_block_hash diverged mid-replay"
                )));
            }
            ingest_discovery_decoded_block(&mut self.discovery, block)?;
            next_disc += 1;
        }

        Ok(fetched_blocks.len() as u32)
    }

    fn publish_if_changed(
        &mut self,
        target_registry_tick: u32,
        target_anchor: u32,
    ) -> Result<(bool, bool), PublisherError> {
        let mut registry_published = false;
        let mut discovery_published = false;

        if self.registry.current_height() == Some(target_registry_tick)
            && self.registry.can_publish_tick()
        {
            let reg_hash = self.registry.current_block_hash();
            let reg_running = self.registry.running_hash();
            let needs_reg_pub = self.store.active_registry().is_none_or(|active| {
                active.map.anchor_height != target_registry_tick
                    || reg_hash.is_some_and(|h| active.map.anchor_hash != h)
                    || active.map.running_hash != reg_running
            });
            if needs_reg_pub {
                self.registry.publish_tick()?;
                self.store
                    .publish_registry_snapshot(&self.registry_engine, &self.registry)?;
                registry_published = true;
            }
        }

        if self.discovery.last_height() == Some(target_anchor) {
            self.discovery.finish_catch_up();
            let disc_hash = self.discovery.last_block_hash();
            let disc_running = self.discovery.running_hash();
            let needs_disc_pub = self.store.active_discovery().is_none_or(|active| {
                active.map.anchor_height != target_anchor
                    || active.map.anchor_hash != disc_hash
                    || active.map.running_hash != disc_running
            });
            if !self.discovery.is_catching_up() && needs_disc_pub {
                self.store
                    .publish_discovery_snapshot(&self.discovery_engine, &mut self.discovery)?;
                discovery_published = true;
            }
        }

        if !self.registry.is_catching_up()
            && !self.discovery.is_catching_up()
            && self.store.active_registry().is_some()
            && self.store.active_discovery().is_some()
        {
            self.store.set_catching_up(false)?;
        }

        Ok((registry_published, discovery_published))
    }

    async fn find_registry_common_ancestor<S: IronwoodChainSource>(
        &self,
        source: &S,
        start_height: u32,
    ) -> Result<u32, PublisherError> {
        let min_height = start_height
            .saturating_sub(FINALITY_DEPTH_BLOCKS)
            .max(self.registry.config().activation_height);
        let mut h = start_height;
        loop {
            if let Some(local) = self.registry.block_state(h) {
                let canonical = source.block_hash_at(h).await?;
                if local.block_hash == canonical {
                    return Ok(h);
                }
            }
            if h == min_height {
                return Err(PublisherError::ChainSync(format!(
                    "unable to locate registry common ancestor within finality depth (min_height={min_height})"
                )));
            }
            h -= 1;
        }
    }

    async fn find_discovery_common_ancestor<S: IronwoodChainSource>(
        &self,
        source: &S,
        start_height: u32,
    ) -> Result<u32, PublisherError> {
        let min_height = start_height
            .saturating_sub(FINALITY_DEPTH_BLOCKS)
            .max(self.discovery.config().activation_height);
        let mut h = start_height;
        loop {
            if let Some(local_hash) = self.discovery.block_hash_at(h) {
                let canonical = source.block_hash_at(h).await?;
                if local_hash == canonical {
                    return Ok(h);
                }
            }
            if h == min_height {
                return Err(PublisherError::ChainSync(format!(
                    "unable to locate discovery common ancestor within finality depth (min_height={min_height})"
                )));
            }
            h -= 1;
        }
    }
}

async fn fetch_block_cached<'a, S: IronwoodChainSource>(
    source: &S,
    cache: &'a mut HashMap<u32, IronwoodBlockPayloads>,
    height: u32,
) -> Result<&'a IronwoodBlockPayloads, PublisherError> {
    if let std::collections::hash_map::Entry::Vacant(entry) = cache.entry(height) {
        let block = source.block_payloads(height).await?;
        if block.height != height {
            return Err(PublisherError::ChainSync(format!(
                "expected block height {height}, source returned {}",
                block.height
            )));
        }
        entry.insert(block);
    }
    Ok(cache.get(&height).expect("just populated block height"))
}
