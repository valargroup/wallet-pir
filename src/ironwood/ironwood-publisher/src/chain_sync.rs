//! Chain follower adapter connecting `zakura-server-chain::ironwood` and
//! `pir-node-rpc` to drive both [`crate::registry::RegistryPublisher`] and
//! [`crate::discovery::DiscoveryPublisher`] from canonical blocks.
//!
//! This facade exposes the chain source trait, block ingestion bridges, and
//! [`IronwoodChainCoordinator`] while keeping source adaptation and phased
//! reconcile/replay/publish coordination in private child modules.

mod coordinator;
mod source;

pub use coordinator::{ChainSyncOutcome, IronwoodChainCoordinator};
pub use source::{
    ingest_decoded_block, ingest_discovery_decoded_block, ingest_registry_decoded_block,
    ChainFuture, IronwoodChainSource,
};
