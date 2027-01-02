//! Static checks open no stores, sockets or credentials. Existing path prefixes
//! are inspected to detect aliases between writable directories.
mod layout;
#[cfg(test)]
mod tests;
mod validation;

use crate::Result;
use serde::Deserialize;
use std::net::SocketAddr;

/// A configured product is inactive when omitted or disabled. Disabled products
/// need no settings and start no runtime work.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Product<T> {
    pub enabled: bool,
    pub settings: Option<T>,
}

/// Independently configured publishers hosted in one process.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub management_listen: SocketAddr,
    /// The one node source followed for every configured product.
    pub chain: Option<Chain>,
    #[cfg(feature = "enhance")]
    pub enhance: Option<Product<enhance_publisher::service::EnhancePublisherConfig>>,
    #[cfg(feature = "status")]
    pub status: Option<Product<status_publisher::service::Config>>,
    #[cfg(feature = "transparent-history")]
    pub transparent_history: Option<Product<transparent_publisher::service::HistoryConfig>>,
    #[cfg(feature = "transparent-detail")]
    pub transaction_details: Option<Product<transparent_publisher::service::DetailConfig>>,
    #[cfg(feature = "recovery-witness")]
    pub recovery_witness: Option<Product<recovery_witness_publisher::Config>>,
    #[cfg(feature = "recovery-witness")]
    pub recovery_witness_sapling: Option<Product<recovery_witness_publisher::Config>>,
    #[cfg(feature = "recovery-witness")]
    pub recovery_witness_orchard: Option<Product<recovery_witness_publisher::Config>>,
    #[cfg(feature = "receiver")]
    pub receiver: Option<Product<receiver_indexer::managed::Config>>,
    #[cfg(feature = "ironwood")]
    pub registry: Option<Product<ironwood_publisher::service::RegistryPublisherConfig>>,
    #[cfg(feature = "ironwood")]
    pub discovery: Option<Product<ironwood_publisher::service::DiscoveryPublisherConfig>>,
}

/// Root chain source settings; required when any in-scope product is enabled.
#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Chain {
    pub rpc_url: String,
    pub rpc_cookie: Option<std::path::PathBuf>,
    /// Explicitly permit an RPC endpoint with authentication disabled.
    #[serde(default)]
    pub no_auth: bool,
    #[serde(default = "default_poll_ms")]
    pub poll_ms: u64,
}
fn default_poll_ms() -> u64 {
    1000
}
impl Chain {
    /// Check a credential-free HTTP URL, an absolute cookie path and nonzero
    /// polling without reading the cookie.
    fn settings(&self) -> Result<pir_pipeline::ingestion::ChainSettings> {
        let url = reqwest::Url::parse(&self.rpc_url)?;
        if !matches!(url.scheme(), "http" | "https")
            || url.host_str().is_none()
            || !url.username().is_empty()
            || url.password().is_some()
            || self.rpc_cookie.as_ref().is_some_and(|p| !p.is_absolute())
            || self.no_auth == self.rpc_cookie.is_some()
            || self.poll_ms == 0
        {
            return Err("chain needs a credential-free HTTP RPC URL, an absolute cookie path or explicit no_auth, and nonzero poll_ms".into());
        }
        Ok(pir_pipeline::ingestion::ChainSettings {
            rpc_url: self.rpc_url.clone(),
            rpc_cookie: self.rpc_cookie.clone(),
            poll: std::time::Duration::from_millis(self.poll_ms),
        })
    }
}

impl Config {
    /// Deploy preflight runs separately from static validation.
    pub fn check_journals(&self) -> Result<()> {
        #[cfg(feature = "transparent-history")]
        if let Some(settings) =
            validation::active(&self.transparent_history, "transparent_history")?
        {
            transparent_publisher::commands::journal::check(&settings.data_dir, false)?;
        }
        #[cfg(feature = "transparent-detail")]
        if let Some(settings) =
            validation::active(&self.transaction_details, "transaction_details")?
        {
            transparent_publisher::commands::journal::check(&settings.journal, true)?;
        }
        Ok(())
    }

    pub(crate) fn chain_settings(&self) -> Option<pir_pipeline::ingestion::ChainSettings> {
        self.chain.as_ref().and_then(|chain| chain.settings().ok())
    }
    /// Check product settings, listener conflicts and writable-path overlap.
    /// This cannot establish runtime readiness or availability of chain inputs.
    pub fn validate(&self) -> Result<()> {
        self.validated_layout().map(|_| ())
    }

    pub(crate) fn validated_layout(&self) -> Result<layout::PublisherLayout> {
        self.layout(&self.publishers()?)
    }
}

impl Config {
    pub(crate) fn layout(
        &self,
        publishers: &[pir_pipeline::publisher::PublisherDefinition<axum::Router>],
    ) -> Result<layout::PublisherLayout> {
        validation::validate(self.management_listen, publishers)
    }
    pub(crate) fn publishers(
        &self,
    ) -> Result<Vec<pir_pipeline::publisher::PublisherDefinition<axum::Router>>> {
        #[allow(unused_mut)]
        let mut publishers = Vec::new();
        #[allow(unused_variables)]
        let chain = self.chain.as_ref().map(Chain::settings).transpose()?;
        #[allow(unused_variables)]
        let chain = chain.as_ref();
        #[allow(unused_macros)]
        macro_rules! register {
            ($field:ident, $configure:path $(, $extra:expr)*) => {
                if let Some(settings) = validation::active(&self.$field, stringify!($field))? {
                    publishers.push($configure(settings.clone() $(, $extra)*)?);
                }
            };
        }
        #[cfg(feature = "enhance")]
        register!(
            enhance,
            enhance_publisher::service::configure,
            chain,
            crate::publisher::PublisherEngine
        );
        #[cfg(feature = "status")]
        register!(
            status,
            status_publisher::service::configure,
            chain,
            crate::publisher::PublisherEngine
        );
        #[cfg(feature = "transparent-history")]
        register!(
            transparent_history,
            transparent_publisher::service::history,
            chain,
            crate::publisher::PublisherEngine
        );
        #[cfg(feature = "transparent-detail")]
        register!(
            transaction_details,
            transparent_publisher::service::details,
            chain,
            crate::publisher::PublisherEngine
        );
        #[cfg(feature = "receiver")]
        register!(
            receiver,
            receiver_indexer::managed::configure,
            chain,
            crate::publisher::PublisherEngine
        );
        #[cfg(feature = "recovery-witness")]
        register!(
            recovery_witness,
            recovery_witness_publisher::ironwood,
            chain,
            crate::publisher::PublisherEngine
        );
        #[cfg(feature = "recovery-witness")]
        register!(
            recovery_witness_sapling,
            recovery_witness_publisher::sapling,
            chain,
            crate::publisher::PublisherEngine
        );
        #[cfg(feature = "recovery-witness")]
        register!(
            recovery_witness_orchard,
            recovery_witness_publisher::orchard,
            chain,
            crate::publisher::PublisherEngine
        );
        #[cfg(feature = "ironwood")]
        register!(
            registry,
            ironwood_publisher::service::configure_registry,
            chain,
            crate::publisher::PublisherEngine
        );
        #[cfg(feature = "ironwood")]
        register!(
            discovery,
            ironwood_publisher::service::configure_discovery,
            chain,
            crate::publisher::PublisherEngine
        );
        Ok(publishers)
    }
}

pub(crate) use validation::validate as validate_resources;
