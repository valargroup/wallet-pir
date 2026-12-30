//! Static configuration types and offline validation for the Ironwood role
//! hosted inside `pir-query-server`.

use std::path::PathBuf;

use ironwood_shared::{
    hex32, IronwoodPirEngine, PirDomain, DEFAULT_PREPARED_TABLE_CACHE_MAX, QUERY_CONCURRENCY_MAX,
};
use serde::Deserialize;

use crate::Result;

/// Maximum configurable per-domain LRU prepared-table cache entries.
const PREPARED_TABLE_CACHE_MAX_LIMIT: usize = 256;

fn default_query_concurrency_max() -> u32 {
    QUERY_CONCURRENCY_MAX
}

fn default_table_cache_max_entries() -> usize {
    DEFAULT_PREPARED_TABLE_CACHE_MAX
}

fn default_poll_ms() -> u64 {
    1_000
}

/// Static configuration for the Ironwood section in `pir-query-server`.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    /// Absolute directory holding the durable `IronwoodPublicationStore` (`state.json` + `objects/`).
    pub state_dir: PathBuf,
    /// 64-character lowercase hex genesis block hash in protocol byte order.
    pub genesis_hash_hex: String,
    /// When `true`, evaluate queries with the production native P8 `reinspiring` backend
    /// (requires the `native-reinspiring` Cargo feature); when `false`, uses the mock engine.
    #[serde(default)]
    pub native_p8: bool,
    /// Maximum concurrent in-flight PIR evaluations (`1..=16`, default `16`).
    #[serde(default = "default_query_concurrency_max")]
    pub query_concurrency_max: u32,
    /// Maximum prepared PIR tables cached per domain (Registry and Discovery) in the LRU cache
    /// (`1..=256`, default `16`).
    #[serde(default = "default_table_cache_max_entries")]
    pub table_cache_max_entries: usize,
    /// Publication store reload polling interval in milliseconds (`1..=60_000`, default `1000`).
    #[serde(default = "default_poll_ms")]
    pub poll_ms: u64,
}

impl Config {
    /// Performs static offline validation for `pir-query-server --config FILE --check`.
    pub fn validate(&self) -> Result<()> {
        if !self.state_dir.is_absolute() {
            return Err("Ironwood state_dir must be an absolute path".into());
        }
        let _ = self.genesis_hash()?;
        if self.query_concurrency_max == 0 || self.query_concurrency_max > QUERY_CONCURRENCY_MAX {
            return Err(format!(
                "Ironwood query_concurrency_max must be in 1..={QUERY_CONCURRENCY_MAX}"
            )
            .into());
        }
        if self.table_cache_max_entries == 0
            || self.table_cache_max_entries > PREPARED_TABLE_CACHE_MAX_LIMIT
        {
            return Err(format!(
                "Ironwood table_cache_max_entries must be in 1..={PREPARED_TABLE_CACHE_MAX_LIMIT}"
            )
            .into());
        }
        if self.poll_ms == 0 || self.poll_ms > 60_000 {
            return Err("Ironwood poll_ms must be in 1..=60000".into());
        }
        #[cfg(not(feature = "native-reinspiring"))]
        if self.native_p8 {
            return Err(
                "Ironwood native_p8 = true requires building with the `native-reinspiring` feature"
                    .into(),
            );
        }
        Ok(())
    }

    /// Decodes `genesis_hash_hex` into a 32-byte protocol-order genesis block hash.
    pub fn genesis_hash(&self) -> Result<[u8; 32]> {
        Ok(hex32::decode_hex32(
            &self.genesis_hash_hex,
            "ironwood.genesis_hash_hex",
        )?)
    }

    /// Instantiates the paired `(Registry, Discovery)` PIR engines matching `self.native_p8`
    /// and bound to `genesis_hash`.
    pub(super) fn build_engines(
        &self,
        genesis_hash: [u8; 32],
    ) -> Result<(IronwoodPirEngine, IronwoodPirEngine)> {
        #[cfg(feature = "native-reinspiring")]
        if self.native_p8 {
            return Ok((
                IronwoodPirEngine::native_p8(PirDomain::Registry, genesis_hash),
                IronwoodPirEngine::native_p8(PirDomain::Discovery, genesis_hash),
            ));
        }
        #[cfg(not(feature = "native-reinspiring"))]
        if self.native_p8 {
            return Err(
                "Ironwood native_p8 = true requires building with the `native-reinspiring` feature"
                    .into(),
            );
        }
        Ok((
            IronwoodPirEngine::mock(PirDomain::Registry, genesis_hash),
            IronwoodPirEngine::mock(PirDomain::Discovery, genesis_hash),
        ))
    }
}
