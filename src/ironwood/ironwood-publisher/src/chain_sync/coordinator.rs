//! Phased chain synchronization coordinator reconciling forks independently per product,
//! handling activation-block forks and shorter canonical chains, committing durable PIR
//! publications, and maintaining split `registry_catching_up` / `discovery_catching_up`
//! (`HTTP 503`) gates (`PIR-C4`, `PIR-H12`, `PIR-M3`).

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
    /// Current PKI Registry `catching_up` (`HTTP 503`) gate state after the pass completes.
    pub registry_catching_up: bool,
    /// Current Payment Discovery `catching_up` (`HTTP 503`) gate state after the pass completes.
    pub discovery_catching_up: bool,
    /// `true` iff either product gate is currently catching up.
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

    /// Synchronizes both engines independently from `source` up to `anchor_height = tip_height - 2`
    /// (3 inclusive confirmations):
    /// - [`RegistryPublisher`] advances to `latest_publish_anchor(tip_height, activation)`.
    /// - [`DiscoveryPublisher`] advances to `target_anchor = tip_height - 2`.
    ///
    /// Normal forward advancement keeps serving the last valid fresh publication on each product.
    /// Cold start, fork rollback, or a per-product replay/publish error closes only that
    /// product's gate without taking the sibling product offline (`PIR-C4`).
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
                registry_catching_up: self.store.is_registry_catching_up(),
                discovery_catching_up: self.store.is_discovery_catching_up(),
                is_catching_up: self.store.is_catching_up(),
                ..Default::default()
            });
        };
        if target_anchor < activation {
            if self
                .registry
                .current_height()
                .is_some_and(|h| h >= activation)
            {
                self.registry.reset_to_pre_activation();
                self.store.set_registry_catching_up(true)?;
            }
            if self
                .discovery
                .last_height()
                .is_some_and(|h| h >= activation)
            {
                self.discovery.reset_to_pre_activation();
                self.store.set_discovery_catching_up(true)?;
            }
            return Ok(ChainSyncOutcome {
                tip_height,
                target_anchor_height: Some(target_anchor),
                registry_catching_up: self.store.is_registry_catching_up(),
                discovery_catching_up: self.store.is_discovery_catching_up(),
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
        let mut fetched_blocks: HashMap<u32, IronwoodBlockPayloads> = HashMap::new();
        let mut unique_blocks_fetched: u32 = 0;
        let mut first_err: Option<PublisherError> = None;

        // Product 1: PKI Registry (isolated error & gate handling).
        match self
            .sync_registry_product(
                source,
                activation,
                target_registry_tick,
                &mut fetched_blocks,
                &mut unique_blocks_fetched,
            )
            .await
        {
            Ok((anc, published)) => {
                outcome.reorg_common_ancestor = anc;
                outcome.registry_published = published;
            }
            Err(err) => {
                let _ = self.store.set_registry_catching_up(true);
                first_err = Some(err);
            }
        }

        // Product 2: Payment Discovery (isolated error & gate handling).
        match self
            .sync_discovery_product(
                source,
                activation,
                target_anchor,
                &mut fetched_blocks,
                &mut unique_blocks_fetched,
            )
            .await
        {
            Ok((anc, published)) => {
                if let Some(a) = anc {
                    outcome.reorg_common_ancestor = Some(match outcome.reorg_common_ancestor {
                        Some(prev) => prev.min(a),
                        None => a,
                    });
                }
                outcome.discovery_published = published;
            }
            Err(err) => {
                let _ = self.store.set_discovery_catching_up(true);
                if first_err.is_none() {
                    first_err = Some(err);
                }
            }
        }

        outcome.blocks_ingested = unique_blocks_fetched;
        outcome.registry_catching_up = self.store.is_registry_catching_up();
        outcome.discovery_catching_up = self.store.is_discovery_catching_up();
        outcome.is_catching_up = outcome.registry_catching_up || outcome.discovery_catching_up;

        if let Some(err) = first_err {
            return Err(err);
        }
        Ok(outcome)
    }

    async fn sync_registry_product<S: IronwoodChainSource>(
        &mut self,
        source: &S,
        activation: u32,
        target_registry_tick: u32,
        fetched_blocks: &mut HashMap<u32, IronwoodBlockPayloads>,
        unique_blocks_fetched: &mut u32,
    ) -> Result<(Option<u32>, bool), PublisherError> {
        let mut anc_seen = None;
        let mut forked = false;
        if let Some(reg_height) = self.registry.current_height() {
            let check = reg_height.min(target_registry_tick);
            let local_hash = self.registry.block_state(check).map(|s| s.block_hash);
            let canonical_hash = source.block_hash_at(check).await?;
            if reg_height > target_registry_tick || local_hash != Some(canonical_hash) {
                forked = true;
                self.store.set_registry_catching_up(true)?;
                match self.find_registry_common_ancestor(source, check).await? {
                    Some(anc) => {
                        self.registry.reorg_to(anc)?;
                        anc_seen = Some(anc);
                    }
                    None => {
                        // Activation block itself forked: reset to pre-activation and replay (PIR-H12).
                        self.registry.reset_to_pre_activation();
                        anc_seen = Some(activation.saturating_sub(1));
                    }
                }
            }
        }

        let reg_behind = self
            .registry
            .current_height()
            .is_none_or(|h| h < target_registry_tick);
        if reg_behind {
            // Only close the serving gate on cold start or fork; keep serving during normal advance.
            if forked || self.store.active_registry().is_none() {
                self.store.set_registry_catching_up(true)?;
            }
            self.registry.begin_catch_up(target_registry_tick);
        }

        let mut next_reg = self.registry.current_height().map_or(activation, |h| h + 1);
        while next_reg <= target_registry_tick {
            let block =
                fetch_block_cached(source, fetched_blocks, unique_blocks_fetched, next_reg).await?;
            if let Some(prev_hash) = self.registry.current_block_hash() {
                if block.prev_block_hash != prev_hash {
                    self.store.set_registry_catching_up(true)?;
                    return Err(PublisherError::ChainSync(format!(
                        "block {next_reg} prev_block_hash diverged mid-replay"
                    )));
                }
            }
            ingest_registry_decoded_block(&mut self.registry, block)?;
            next_reg += 1;
        }

        let mut registry_published = false;
        if self.registry.current_height() == Some(target_registry_tick) {
            self.registry.finish_catch_up();
            if self.registry.can_publish_tick() {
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
        }

        if !self.registry.is_catching_up() && self.store.active_registry().is_some() {
            self.store.set_registry_catching_up(false)?;
        }
        Ok((anc_seen, registry_published))
    }

    async fn sync_discovery_product<S: IronwoodChainSource>(
        &mut self,
        source: &S,
        activation: u32,
        target_anchor: u32,
        fetched_blocks: &mut HashMap<u32, IronwoodBlockPayloads>,
        unique_blocks_fetched: &mut u32,
    ) -> Result<(Option<u32>, bool), PublisherError> {
        let mut anc_seen = None;
        let mut forked = false;
        if let Some(disc_height) = self.discovery.last_height() {
            let check = disc_height.min(target_anchor);
            let local_hash = self.discovery.block_hash_at(check);
            let canonical_hash = source.block_hash_at(check).await?;
            if disc_height > target_anchor || local_hash != Some(canonical_hash) {
                forked = true;
                self.store.set_discovery_catching_up(true)?;
                match self.find_discovery_common_ancestor(source, check).await? {
                    Some(anc) => {
                        self.discovery.reorg_to(anc)?;
                        anc_seen = Some(anc);
                    }
                    None => {
                        // Activation block itself forked: reset to pre-activation and replay (PIR-H12).
                        self.discovery.reset_to_pre_activation();
                        anc_seen = Some(activation.saturating_sub(1));
                    }
                }
            }
        }

        let disc_behind = self
            .discovery
            .last_height()
            .is_none_or(|h| h < target_anchor);
        if disc_behind {
            if forked || self.store.active_discovery().is_none() {
                self.store.set_discovery_catching_up(true)?;
            }
            self.discovery.begin_catch_up(target_anchor);
        }

        let mut next_disc = self.discovery.last_height().map_or(activation, |h| h + 1);
        while next_disc <= target_anchor {
            // Take from the cache so decoded block payloads are freed incrementally
            // during multi-hundred-block cold-start backfills.
            let block =
                take_block_cached(source, fetched_blocks, unique_blocks_fetched, next_disc).await?;
            if self.discovery.last_height().is_some()
                && block.prev_block_hash != self.discovery.last_block_hash()
            {
                self.store.set_discovery_catching_up(true)?;
                return Err(PublisherError::ChainSync(format!(
                    "discovery block {next_disc} prev_block_hash diverged mid-replay"
                )));
            }
            ingest_discovery_decoded_block(&mut self.discovery, &block)?;
            next_disc += 1;
        }

        let mut discovery_published = false;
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

        if !self.discovery.is_catching_up() && self.store.active_discovery().is_some() {
            self.store.set_discovery_catching_up(false)?;
        }
        Ok((anc_seen, discovery_published))
    }

    async fn find_registry_common_ancestor<S: IronwoodChainSource>(
        &self,
        source: &S,
        start_height: u32,
    ) -> Result<Option<u32>, PublisherError> {
        let activation = self.registry.config().activation_height;
        let min_height = start_height
            .saturating_sub(FINALITY_DEPTH_BLOCKS)
            .max(activation);
        let mut h = start_height;
        loop {
            if let Some(local) = self.registry.block_state(h) {
                let canonical = source.block_hash_at(h).await?;
                if local.block_hash == canonical {
                    return Ok(Some(h));
                }
            }
            if h == min_height {
                if min_height == activation {
                    return Ok(None);
                }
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
    ) -> Result<Option<u32>, PublisherError> {
        let activation = self.discovery.config().activation_height;
        let min_height = start_height
            .saturating_sub(FINALITY_DEPTH_BLOCKS)
            .max(activation);
        let mut h = start_height;
        loop {
            if let Some(local_hash) = self.discovery.block_hash_at(h) {
                let canonical = source.block_hash_at(h).await?;
                if local_hash == canonical {
                    return Ok(Some(h));
                }
            }
            if h == min_height {
                if min_height == activation {
                    return Ok(None);
                }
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
    unique_blocks_fetched: &mut u32,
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
        *unique_blocks_fetched = unique_blocks_fetched.saturating_add(1);
        entry.insert(block);
    }
    Ok(cache.get(&height).expect("just populated block height"))
}

async fn take_block_cached<S: IronwoodChainSource>(
    source: &S,
    cache: &mut HashMap<u32, IronwoodBlockPayloads>,
    unique_blocks_fetched: &mut u32,
    height: u32,
) -> Result<IronwoodBlockPayloads, PublisherError> {
    if let Some(block) = cache.remove(&height) {
        return Ok(block);
    }
    let block = source.block_payloads(height).await?;
    if block.height != height {
        return Err(PublisherError::ChainSync(format!(
            "expected block height {height}, source returned {}",
            block.height
        )));
    }
    *unique_blocks_fetched = unique_blocks_fetched.saturating_add(1);
    Ok(block)
}
