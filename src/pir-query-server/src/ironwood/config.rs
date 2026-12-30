//! Static configuration and offline validation for independent `registry` and `discovery` roles.

use std::path::PathBuf;

use ironwood_shared::store::{DISCOVERY_DISTRIBUTION_PREFIX, REGISTRY_DISTRIBUTION_PREFIX};
use ironwood_shared::{
    hex32, IronwoodPirEngine, PirDomain, DEFAULT_PREPARED_TABLE_CACHE_MAX, QUERY_CONCURRENCY_MAX,
    TABLE_BYTES,
};
use serde::Deserialize;

use crate::publisher_sync::{discover_origin, validate_origin, PublisherOriginConfig};
use crate::Result;

const PREPARED_TABLE_CACHE_MAX_LIMIT: usize = 256;
pub(crate) const STATE_METADATA_LIMIT: u64 = 16 << 20;

fn default_query_concurrency_max() -> u32 {
    QUERY_CONCURRENCY_MAX
}
fn default_table_cache_max_entries() -> usize {
    DEFAULT_PREPARED_TABLE_CACHE_MAX
}
fn default_poll_ms() -> u64 {
    1_000
}

pub(crate) const fn distribution_prefix(domain: PirDomain) -> &'static str {
    match domain {
        PirDomain::Registry => REGISTRY_DISTRIBUTION_PREFIX,
        PirDomain::Discovery => DISCOVERY_DISTRIBUTION_PREFIX,
    }
}

/// Static configuration for an independent `registry` or `discovery` query-server role.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RoleConfig {
    /// Absolute directory holding the local `IronwoodPublicationStore` (`state.json` + `objects/`).
    pub state_dir: PathBuf,
    /// 64-character lowercase hex genesis block hash in protocol byte order.
    pub genesis_hash_hex: String,
    /// Evaluate queries with production native P8 `reinspiring` when `true`, mock when `false`.
    #[serde(default)]
    pub native_p8: bool,
    /// Maximum concurrent in-flight PIR evaluations (`1..=16`, default `16`).
    #[serde(default = "default_query_concurrency_max")]
    pub query_concurrency_max: u32,
    /// Maximum prepared PIR tables cached in the LRU cache (`1..=256`, default `16`).
    #[serde(default = "default_table_cache_max_entries")]
    pub table_cache_max_entries: usize,
    /// Store reload or remote sync polling interval in milliseconds (`1..=60_000`, default `1000`).
    #[serde(default = "default_poll_ms")]
    pub poll_ms: u64,
    /// Optional remote HTTPS publisher synchronization settings (no shared filesystem needed).
    #[serde(default)]
    pub synchronization: Option<PublisherOriginConfig>,
}

impl RoleConfig {
    /// Offline validation for `pir-query-server --config FILE --check`.
    pub fn validate(&self, domain: PirDomain) -> Result<()> {
        if !self.state_dir.is_absolute() {
            return Err("state_dir must be an absolute path".into());
        }
        let _ = self.genesis_hash()?;
        if self.query_concurrency_max == 0 || self.query_concurrency_max > QUERY_CONCURRENCY_MAX {
            return Err(
                format!("query_concurrency_max must be in 1..={QUERY_CONCURRENCY_MAX}").into(),
            );
        }
        if self.table_cache_max_entries == 0
            || self.table_cache_max_entries > PREPARED_TABLE_CACHE_MAX_LIMIT
        {
            return Err(format!(
                "table_cache_max_entries must be in 1..={PREPARED_TABLE_CACHE_MAX_LIMIT}"
            )
            .into());
        }
        if self.poll_ms == 0 || self.poll_ms > 60_000 {
            return Err("poll_ms must be in 1..=60000".into());
        }
        #[cfg(not(feature = "native-reinspiring"))]
        if self.native_p8 {
            return Err("native_p8 = true requires the `native-reinspiring` feature".into());
        }
        if let Some(sync) = &self.synchronization {
            validate_origin(
                &sync.publisher_origin,
                sync.trusted_ca.as_deref(),
                distribution_prefix(domain),
                sync.download_budget_bytes,
                sync.cache_limit_bytes,
                STATE_METADATA_LIMIT * 3,
                u64::from(TABLE_BYTES),
            )?;
        }
        Ok(())
    }

    /// Runs publisher service discovery preflight when `synchronization` is configured.
    pub async fn discover(&self, domain: PirDomain) -> Result<()> {
        if let Some(sync) = &self.synchronization {
            discover_origin(
                &sync.publisher_origin,
                sync.trusted_ca.as_deref(),
                distribution_prefix(domain),
            )
            .await?;
        }
        Ok(())
    }

    /// Decodes `genesis_hash_hex` into a 32-byte protocol-order hash.
    pub fn genesis_hash(&self) -> Result<[u8; 32]> {
        Ok(hex32::decode_hex32(
            &self.genesis_hash_hex,
            "genesis_hash_hex",
        )?)
    }

    pub(super) fn build_engine(
        &self,
        domain: PirDomain,
        genesis: [u8; 32],
    ) -> Result<IronwoodPirEngine> {
        #[cfg(feature = "native-reinspiring")]
        if self.native_p8 {
            return Ok(IronwoodPirEngine::native_p8(domain, genesis));
        }
        #[cfg(not(feature = "native-reinspiring"))]
        if self.native_p8 {
            return Err("native_p8 = true requires the `native-reinspiring` feature".into());
        }
        Ok(IronwoodPirEngine::mock(domain, genesis))
    }
}
