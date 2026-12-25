//! Ironwood journal driven by the publisher's shared live and backfill schedulers.
#![forbid(unsafe_code)]
mod distribution;
pub mod store;
use distribution::{Distribution, Export};
use futures_util::{StreamExt, stream};
use pir_pipeline::{
    ingestion::{
        BlockId, ChainFeed, ChainObservation, ChainSettings, Ingestion, IngestionExecutor,
    },
    publisher::{
        Error, PublisherDefinition, PublisherExecutor, PublisherResources, ReadinessProbe,
        ReadinessRule, Result,
    },
    service::Shutdown,
};
use recovery_witness_shared::{PREFIX, Rows};
use serde::Deserialize;
use std::{net::SocketAddr, path::PathBuf};
use store::{Store, StoredBlock};
use zakura_pir_publisher::recovery_witness::{BuiltTable, LAYOUT, Leaf, NoteTree, Pool};
use zakura_server_chain::{NodeClient, hash};

/// The networks the service can follow.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Network {
    Mainnet,
    Testnet,
}

impl Network {
    /// The name in heads and tables, and of the network's part of the data directory.
    pub fn name(self) -> &'static str {
        match self {
            Self::Mainnet => "Mainnet",
            Self::Testnet => "Testnet",
        }
    }

    /// The network's genesis block and the height where its Ironwood tree starts.
    pub fn chain(self) -> zakura_server_chain::Network {
        match self {
            Self::Mainnet => zakura_server_chain::Network::Mainnet,
            Self::Testnet => zakura_server_chain::Network::Testnet,
        }
    }
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub data_dir: PathBuf,
    pub network: Network,
    pub bind: SocketAddr,
}

pub fn configure<E: PublisherExecutor + IngestionExecutor>(
    config: Config,
    chain: Option<&ChainSettings>,
    executor: E,
) -> Result<PublisherDefinition<axum::Router>> {
    let chain = chain
        .cloned()
        .ok_or("recovery_witness needs the root chain settings")?;
    if !config.data_dir.is_absolute() {
        return Err("recovery data_dir must be absolute".into());
    }
    let resources = PublisherResources {
        listeners: vec![config.bind],
        writable_paths: vec![config.data_dir.clone()],
        probes: vec![ReadinessProbe {
            address: config.bind,
            path: "/provider/recovery-witness/v1/health",
            rule: ReadinessRule::HttpSuccess,
        }],
    };
    Ok(
        PublisherDefinition::new("recovery_witness", resources, move |context| {
            pir_pipeline::publisher::dedicated_runtime("recovery-witness", move || {
                run(config, chain, executor, context)
            })
        })
        .following_chain(),
    )
}

async fn run<E: PublisherExecutor + IngestionExecutor>(
    config: Config,
    chain: ChainSettings,
    executor: E,
    context: pir_pipeline::publisher::ServiceContext<axum::Router>,
) -> Result<()> {
    let feed = context.chain.ok_or("missing recovery chain feed")?;
    let _lock = pir_pipeline::service::lock(&config.data_dir)?;
    let network = config.network;
    let first = network.chain().ironwood_activation();
    let dir = config.data_dir.join(network.name());
    let (store, leaves) = Store::open(&dir, first)?;
    let mut tree = NoteTree::new(network.name(), Pool::Ironwood)?;
    check_size(store.notes())?;
    tree.append(0, &leaves)?;
    drop(leaves);

    let rpc = NodeClient::new(chain.rpc_url, chain.rpc_cookie.as_deref())?
        .with_request_id("recovery-witness");
    let distribution = Distribution::open(dir, network, rpc.clone())?;
    distribution.metrics.lock().unwrap().journal_height = store.last().map(|b| b.height);
    let stop = context.shutdown;
    let writer = Writer {
        rpc,
        tree,
        store,
        first,
        table: None,
        journal_dirty: false,
        distribution: distribution.clone(),
        executor: executor.clone(),
        stop: stop.clone(),
    };
    let router = axum::Router::new()
        .nest(PREFIX.trim_end_matches('/'), distribution.router())
        .merge(distribution.operator());
    let serving = async {
        let result = tokio::select! {
            r = context.http.serve(config.bind, router) => r,
            _ = stop.cancelled() => Ok(()),
        };
        stop.request();
        result
    };
    let guarding = async {
        let result = guard(distribution, feed.clone(), stop.clone()).await;
        stop.request();
        result
    };
    let writing = async {
        let result = executor.ingest(writer, feed.clone(), stop.clone()).await;
        stop.request();
        result
    };
    let (http, guard, write) = tokio::join!(serving, guarding, writing);
    http?;
    guard?;
    write
}

/// Keep checking the active block during slow table builds or backfill.
async fn guard(distribution: Distribution, mut feed: ChainFeed, stop: Shutdown) -> Result<()> {
    loop {
        tokio::select! {
            _ = stop.cancelled() => return Ok(()),
            changed = feed.observations.changed() => changed?,
        }
        let Some(observation) = feed.observations.borrow_and_update().clone() else {
            continue;
        };
        distribution.check_network(&observation)?;
        let Some((sequence, (height, expected))) = distribution.current_block() else {
            continue;
        };
        if u64::from(height) <= observation.tip.height {
            match feed.chain.hash_at(height.into()).await {
                Ok(actual) if actual != hash::display(&expected) => {
                    distribution.withdraw(Some(sequence))?
                }
                Err(error) => tracing::warn!(%error,"recovery block check deferred"),
                _ => {}
            }
        }
    }
}

struct Writer<E> {
    rpc: NodeClient,
    tree: NoteTree,
    store: Store,
    first: u32,
    // A failed mutation may leave the files and the tree at different heights.
    // Only reopening the store can establish the last complete block again.
    journal_dirty: bool,
    table: Option<(BuiltTable, Rows)>,
    distribution: Distribution,
    executor: E,
    stop: Shutdown,
}
fn block(b: &StoredBlock) -> BlockId {
    BlockId {
        height: b.height.into(),
        hash: hash::display(&b.hash),
    }
}
fn check_size(notes: u64) -> Result<()> {
    if notes > LAYOUT.max_notes() {
        return Err("recovery tree capacity exceeded".into());
    }
    Ok(())
}

impl<E: PublisherExecutor> Ingestion for Writer<E> {
    type Error = Error;
    fn target_height(&self, tip: u64) -> u64 {
        self.distribution.target_height(tip)
    }
    fn start_height(&self, _: u64) -> u64 {
        self.first.into()
    }
    fn committed(&self) -> Option<BlockId> {
        self.store.last().map(block)
    }
    fn checkpoint_at_or_below(
        &self,
        height: u64,
    ) -> impl std::future::Future<Output = Option<BlockId>> + Send {
        std::future::ready(
            self.store
                .last()
                .and_then(|last| self.store.block(height.min(last.height.into()) as u32))
                .map(block),
        )
    }
    async fn observed(&mut self, o: &ChainObservation) -> Result<()> {
        self.distribution.check_network(o)?;
        // Only a different block can make an oversized tree fit again. Keep
        // following the chain and checking for reorgs without replaying the
        // same rejected batch on every poll.
        if let Some((height, _)) = self.distribution.blocked_at()
            && u64::from(height) <= o.tip.height
        {
            let hash = self.rpc.block_hash(height.into()).await?;
            self.distribution.observe_hash(height, hash);
        }
        Ok(())
    }
    async fn withdraw_above(&mut self, keep: Option<&BlockId>) -> Result<()> {
        if let Some((sequence, (height, _))) = self.distribution.current_block()
            && keep.is_none_or(|k| k.height < u64::from(height))
        {
            self.distribution.withdraw(Some(sequence))?;
        }
        Ok(())
    }
    async fn rewind(&mut self, keep: Option<&BlockId>) -> Result<()> {
        let from = match keep {
            Some(b) => u32::try_from(b.height + 1)?,
            None => self.first,
        };
        let groups = self.tree.tree().full_groups();
        self.journal_dirty = true;
        self.store.cut_from(from)?;
        {
            let mut m = self.distribution.metrics.lock().unwrap();
            m.reorgs += 1;
            m.journal_height = self.store.last().map(|b| b.height);
        }
        self.tree.truncate(self.store.notes())?;
        self.journal_dirty = false;
        if self.tree.tree().full_groups() != groups {
            self.table = None;
        }
        Ok(())
    }
    async fn ingest(&mut self, from: u64, through: u64) -> Result<()> {
        if from != u64::from(self.store.next_height()) {
            return Err("recovery range is not contiguous".into());
        }
        let mut read = stream::iter(u32::try_from(from)?..=u32::try_from(through)?)
            .map(|height| self.rpc.note_block(height))
            .buffered(16);
        let first = self.store.notes();
        let mut previous = self.store.last().copied();
        let mut blocks = Vec::new();
        let mut hashes = Vec::new();
        while let Some(answer) = read.next().await {
            let (block, size) = answer?;
            let start = first + hashes.len() as u64;
            if previous.is_some_and(|p| p.hash != block.parent)
                || start + block.actions.len() as u64 != size
            {
                return Err(format!(
                    "block {} does not continue the recovery journal",
                    block.height
                )
                .into());
            }
            self.distribution
                .check_capacity((block.height, block.hash), size)?;
            for (position, action) in (start..).zip(&block.actions) {
                hashes.push(
                    Leaf::ironwood(&action.cmx, &action.nullifier).hash(u32::try_from(position)?),
                );
            }
            let stored = StoredBlock {
                height: block.height,
                hash: block.hash,
                notes: size,
            };
            blocks.push(stored);
            previous = Some(stored);
        }
        self.journal_dirty = true;
        self.store.append(&blocks, &hashes)?;
        self.distribution.metrics.lock().unwrap().journal_height =
            self.store.last().map(|b| b.height);
        self.tree.append(first, &hashes)?;
        self.journal_dirty = false;
        Ok(())
    }
    async fn caught_up(&mut self, observation: &ChainObservation) -> Result<()> {
        let Some(last) = self.store.last().copied() else {
            return Ok(());
        };
        if observation.tip != block(&last)
            || self
                .distribution
                .current_block()
                .is_some_and(|(_, b)| b == (last.height, last.hash))
        {
            return Ok(());
        }
        let descriptor = self.distribution.descriptor(&last);
        self.executor
            .publish(Export {
                distribution: self.distribution.clone(),
                descriptor,
                tree: &self.tree,
                table: &mut self.table,
                stop: self.stop.clone(),
            })
            .await
    }
    fn failed(&mut self, error: &Error) -> pir_pipeline::FailurePolicy {
        if self.journal_dirty {
            return pir_pipeline::FailurePolicy::Stop;
        }
        tracing::warn!(%error, "recovery ingestion or publication deferred");
        pir_pipeline::FailurePolicy::NextPoll
    }
}
