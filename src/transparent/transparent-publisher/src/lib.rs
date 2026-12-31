//! Transparent publisher: Zakura ingest, the committed event journal, history
//! filter and shard publication, and transaction-detail publication.
//!
//! [`ingest`] follows the node and extracts events, [`history`] assembles
//! filters and shard publications for the root executor, and
//! [`tx_detail`] supplies transaction-detail construction and authority operations.
//! Fast fixture tests compile this library on a separate target directory.

pub mod history;
pub mod ingest;
pub mod tx_detail;

pub mod commands;

/// Product service definitions used by the application composition root.
pub mod service;

// Exercise the host's actual executor without a product-to-application Cargo edge.
#[cfg(test)]
mod host_engine {
    #[allow(unused_imports)]
    pub(crate) use pir_pipeline::engine::{PreparedPublication, PublisherEngine};
}

/// An operational failure propagated to the publisher host.
pub type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// The network name to publish for the chain with `genesis`, a hash in display order.
/// Only Testnet's genesis changes it, so every other journal keeps the mainnet name.
pub(crate) fn network_name(genesis: &str) -> &'static str {
    let testnet = zakura_server_chain::Network::Testnet.genesis_hash();
    if genesis == zakura_server_chain::hash::display(&testnet) {
        "test"
    } else {
        zakura_pir_protocol::transparent::filter::NETWORK
    }
}

/// Immutable publisher storage and durable state records.
pub mod storage;
