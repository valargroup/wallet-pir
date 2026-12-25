//! A prototype service for Ironwood recovery witnesses: one process that follows the
//! chain, keeps the note tree, and answers private queries for its rows from memory.
//!
//! The formats, the table and the query answers are wallet-libraries' recovery witness PIR. This
//! package adds what it leaves to a service: reading blocks ([`follower`]), keeping the leaf
//! hashes over a restart ([`store`]), deciding what is served ([`served`]), and HTTP
//! ([`routes`]). See the README for how to run it.
#![forbid(unsafe_code)]

pub mod follower;
pub mod routes;
pub mod served;
pub mod store;

use anyhow::Context;
use std::future::Future;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpListener;
use zakura_pir_publisher::recovery_witness::{NoteTree, Pool};
use zakura_server_chain::NodeClient;

/// How often the node is asked for new blocks.
pub const POLL: Duration = Duration::from_secs(2);

/// The networks the service can follow.
#[derive(Clone, Copy, Debug, PartialEq, Eq, clap::ValueEnum)]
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

/// What the service follows and where it keeps its files.
pub struct Config {
    pub node: NodeClient,
    pub data_dir: PathBuf,
    pub network: Network,
    /// The first block to read. No earlier block may have an Ironwood note.
    pub start_height: u32,
    pub poll: Duration,
}

/// Follows the chain and serves wallets on `listener` until `stop` completes, or until the
/// service cannot go on. It returns at once: open requests are cut off, and the files can be left
/// at any moment. A table build that is under way still runs to its end in the background.
pub async fn run(
    config: Config,
    listener: TcpListener,
    stop: impl Future<Output = ()>,
) -> anyhow::Result<()> {
    let network = config.network;
    let (store, leaf_hashes) =
        store::Store::open(&config.data_dir.join(network.name()), config.start_height)?;
    tracing::info!(
        network = network.name(),
        next = store.next_height(),
        notes = store.notes(),
        "following the chain"
    );
    let served = Arc::new(served::Served::default());
    let follower = follower::Follower::new(
        config.node,
        store,
        &leaf_hashes,
        NoteTree::new(network.name(), Pool::Ironwood)?,
        served.clone(),
    )?;
    drop(leaf_hashes);
    tokio::select! {
        result = axum::serve(listener, routes::router(served)) => {
            result.context("the HTTP server failed")
        }
        error = follower.run(network.chain().genesis_hash(), config.poll) => Err(error),
        () = stop => Ok(()),
    }
}
