//! Embeddable Ironwood publisher application hosted by `pir-publisher`.
//!
//! Process signals, listener reservation, and root chain polling belong to
//! `pir-publisher`; this module owns static configuration validation, locking
//! `data_dir`, running [`IronwoodChainCoordinator`] on root chain observations,
//! and reporting publisher readiness over its private control listener.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use axum::{http::StatusCode, routing::get, Json, Router};
use ironwood_shared::{hex32, IronwoodPirEngine, PirDomain};
use pir_pipeline::ingestion::{ChainFeed, ChainSettings, IngestionExecutor};
use pir_pipeline::publisher::{
    PublisherDefinition, PublisherExecutor, PublisherResources, ReadinessProbe, ReadinessRule,
};
use pir_pipeline::service::{Http, Shutdown, Tasks};
use serde::{Deserialize, Serialize};
use zakura_server_chain::ironwood::GrpcIronwoodClient;
use zakura_server_chain::NodeClient;

use crate::chain_sync::IronwoodChainCoordinator;
use crate::discovery::{DiscoveryConfig, DiscoveryPublisher};
use crate::registry::{RegistryConfig, RegistryPublisher};
use crate::store::IronwoodPublicationStore;

type BoxResult<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

/// Configuration for the Ironwood publisher section in `pir-publisher`.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct IronwoodPublisherConfig {
    /// Private loopback/control HTTP listener serving `/ready` and `/health`.
    pub listen: SocketAddr,
    /// Absolute directory holding durable content-addressed artifacts and `state.json`.
    pub data_dir: PathBuf,
    /// Network label published in `/registry/v1/map` (e.g., `"main"`, `"test"`, `"regtest"`).
    pub network: String,
    /// 64-character lowercase hex genesis block hash in protocol byte order.
    pub genesis_hash_hex: String,
    /// Consensus activation height for NU9 Ironwood `ZKR1` / Discovery actions.
    pub activation_height: u32,
    /// Optional cap in 32 MiB PKI Registry tables (`None` = dynamic growth up to `2^32` keys).
    #[serde(default)]
    pub data_tables_capacity_max: Option<u32>,
    /// Optional cap in Payment Discovery adaptive spans (`None` = dynamic growth).
    #[serde(default)]
    pub discovery_epochs_capacity_max: Option<u32>,
    /// When `true`, prepare production native P8 `reinspiring` tables (requires the
    /// `native-reinspiring` Cargo feature); when `false`, uses the mock PIR engine.
    #[serde(default)]
    pub native_p8: bool,
    /// Optional fallback `CompactTxStreamer` gRPC endpoint (e.g. `https://nu9-devnet.valargroup.dev`).
    /// When set, the Ironwood publisher syncs blocks and tip heights over gRPC instead of node JSON-RPC.
    #[serde(default)]
    pub grpc_url: Option<String>,
}

impl IronwoodPublisherConfig {
    /// Static configuration validation without opening state, credentials, or sockets
    /// (suitable for `pir-publisher --config FILE --check`).
    pub fn validate(&self) -> BoxResult<()> {
        if !self.data_dir.is_absolute() {
            return Err("Ironwood publisher needs an absolute data_dir path".into());
        }
        let genesis_hash = self.genesis_hash()?;
        let reg_cfg = match self.data_tables_capacity_max {
            Some(cap) => RegistryConfig::new(
                self.network.clone(),
                genesis_hash,
                self.activation_height,
                cap,
            ),
            None => RegistryConfig::unbounded(
                self.network.clone(),
                genesis_hash,
                self.activation_height,
            ),
        };
        reg_cfg.validate()?;
        let disc_cfg = match self.discovery_epochs_capacity_max {
            Some(cap) => DiscoveryConfig::new(genesis_hash, self.activation_height, cap)?,
            None => DiscoveryConfig::unbounded(genesis_hash, self.activation_height),
        };
        disc_cfg.validate()?;
        #[cfg(not(feature = "native-reinspiring"))]
        if self.native_p8 {
            return Err(
                "native_p8 = true requires building with the `native-reinspiring` feature".into(),
            );
        }
        if let Some(url) = &self.grpc_url {
            if !(url.starts_with("https://") || url.starts_with("http://")) {
                return Err(format!(
                    "Ironwood publisher grpc_url must start with http:// or https://: {url}"
                )
                .into());
            }
        }
        Ok(())
    }

    /// Decodes `genesis_hash_hex` into a 32-byte protocol-order hash.
    pub fn genesis_hash(&self) -> BoxResult<[u8; 32]> {
        Ok(hex32::decode_hex32(
            &self.genesis_hash_hex,
            "ironwood.genesis_hash_hex",
        )?)
    }

    fn build_engines(
        &self,
        genesis_hash: [u8; 32],
    ) -> BoxResult<(IronwoodPirEngine, IronwoodPirEngine)> {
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
                "native_p8 = true requires building with the `native-reinspiring` feature".into(),
            );
        }
        Ok((
            IronwoodPirEngine::mock(PirDomain::Registry, genesis_hash),
            IronwoodPirEngine::mock(PirDomain::Discovery, genesis_hash),
        ))
    }
}

/// Validates and declares the Ironwood publisher to `pir-publisher` without opening
/// credentials, sockets, or durable state.
///
/// When `config.grpc_url` is set, the publisher syncs independently over `CompactTxStreamer`
/// gRPC and does not require root `zakurad` JSON-RPC chain settings.
pub fn configure<E: PublisherExecutor + IngestionExecutor>(
    config: IronwoodPublisherConfig,
    chain: Option<&ChainSettings>,
    _executor: E,
) -> BoxResult<PublisherDefinition<Router>> {
    config.validate()?;
    let resources = PublisherResources {
        listeners: vec![config.listen],
        writable_paths: vec![config.data_dir.clone()],
        probes: vec![ReadinessProbe {
            address: config.listen,
            path: "/ready",
            rule: ReadinessRule::HttpSuccess,
        }],
    };
    if config.grpc_url.is_some() {
        return Ok(PublisherDefinition::new(
            "ironwood",
            resources,
            move |context| async move { run_grpc(config, context.http, context.shutdown).await },
        ));
    }
    let chain = chain
        .cloned()
        .ok_or("enabled ironwood publisher needs the root chain settings")?;
    Ok(
        PublisherDefinition::new("ironwood", resources, move |context| async move {
            let feed = context
                .chain
                .ok_or("Ironwood publisher started without the root chain")?;
            run(config, chain, feed, context.http, context.shutdown).await
        })
        .following_chain(),
    )
}

/// Locks `data_dir`, exposes private `/ready` & `/health` routes on `config.listen`,
/// and follows a fallback `CompactTxStreamer` gRPC endpoint (`config.grpc_url`) to
/// publish PKI Registry and Payment Discovery artifacts atomically.
pub async fn run_grpc(
    config: IronwoodPublisherConfig,
    http: Http<Router>,
    shutdown: Shutdown,
) -> BoxResult<()> {
    config.validate()?;
    let grpc_url = config
        .grpc_url
        .clone()
        .ok_or("Ironwood gRPC runner requires grpc_url")?;
    let _lock = pir_pipeline::service::lock(&config.data_dir)?;
    let (mut coordinator, ready, routes) = init_runtime(&config)?;
    let grpc = GrpcIronwoodClient::new(grpc_url)?;

    let mut tasks = Tasks::default();
    let control = tokio::spawn(http.serve(config.listen, routes));
    tasks.own(&control);

    let mut interval = tokio::time::interval(std::time::Duration::from_secs(5));
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            biased;
            _ = shutdown.cancelled() => break,
            _ = interval.tick() => {
                match grpc.latest_block_height().await {
                    Ok(tip_u32) => match coordinator.sync_to_tip(&grpc, tip_u32).await {
                        Ok(outcome) => {
                            let is_ready = !outcome.is_catching_up
                                && coordinator.store().active_registry().is_some()
                                && coordinator.store().active_discovery().is_some();
                            ready.store(is_ready, Ordering::Release);
                        }
                        Err(err) => {
                            ready.store(false, Ordering::Release);
                            tracing::warn!(%err, tip = tip_u32, "Ironwood gRPC sync pass failed; will retry");
                        }
                    },
                    Err(err) => {
                        ready.store(false, Ordering::Release);
                        tracing::warn!(%err, "Ironwood gRPC GetLatestBlock failed; will retry");
                    }
                }
            }
        }
    }

    Ok(())
}

/// Locks `data_dir`, exposes private `/ready` & `/health` routes on `config.listen`,
/// and follows root chain observations to publish PKI Registry and Payment Discovery
/// artifacts atomically.
pub async fn run(
    config: IronwoodPublisherConfig,
    chain: ChainSettings,
    mut feed: ChainFeed,
    http: Http<Router>,
    shutdown: Shutdown,
) -> BoxResult<()> {
    config.validate()?;
    let _lock = pir_pipeline::service::lock(&config.data_dir)?;
    let (mut coordinator, ready, routes) = init_runtime(&config)?;
    let rpc = NodeClient::new(chain.rpc_url, chain.rpc_cookie.as_deref())?;

    let mut tasks = Tasks::default();
    let control = tokio::spawn(http.serve(config.listen, routes));
    tasks.own(&control);

    loop {
        tokio::select! {
            biased;
            _ = shutdown.cancelled() => break,
            changed = feed.observations.changed() => {
                if changed.is_err() {
                    break;
                }
                let observation = feed.observations.borrow_and_update().clone();
                if let Some(obs) = observation {
                    let tip_u32 = u32::try_from(obs.tip.height)
                        .map_err(|_| "chain tip height exceeds u32")?;
                    match coordinator.sync_to_tip(&rpc, tip_u32).await {
                        Ok(outcome) => {
                            let is_ready = !outcome.is_catching_up
                                && coordinator.store().active_registry().is_some()
                                && coordinator.store().active_discovery().is_some();
                            ready.store(is_ready, Ordering::Release);
                        }
                        Err(err) => {
                            ready.store(false, Ordering::Release);
                            tracing::warn!(%err, tip = tip_u32, "Ironwood sync pass failed; will retry on next observation");
                        }
                    }
                }
            }
        }
    }

    Ok(())
}

fn init_runtime(
    config: &IronwoodPublisherConfig,
) -> BoxResult<(IronwoodChainCoordinator, Arc<AtomicBool>, Router)> {
    let genesis_hash = config.genesis_hash()?;

    let reg_cfg = match config.data_tables_capacity_max {
        Some(cap) => RegistryConfig::new(
            config.network.clone(),
            genesis_hash,
            config.activation_height,
            cap,
        ),
        None => RegistryConfig::unbounded(
            config.network.clone(),
            genesis_hash,
            config.activation_height,
        ),
    };
    let registry = RegistryPublisher::new(reg_cfg)?;
    let disc_cfg = match config.discovery_epochs_capacity_max {
        Some(cap) => DiscoveryConfig::new(genesis_hash, config.activation_height, cap)?,
        None => DiscoveryConfig::unbounded(genesis_hash, config.activation_height),
    };
    let discovery = DiscoveryPublisher::new(disc_cfg)?;
    let (reg_engine, disc_engine) = config.build_engines(genesis_hash)?;
    // Publisher persists public setups to disk and never serves PIR queries; disable
    // the in-memory prepared-table cache so multi-epoch backfills stay bounded in RAM.
    let store = IronwoodPublicationStore::open_with_cache_limit(&config.data_dir, 0)?;

    // PIR-H12: Never advertise ready=true before the first chain observation reconciles.
    let ready = Arc::new(AtomicBool::new(false));
    let coordinator =
        IronwoodChainCoordinator::new(registry, discovery, reg_engine, disc_engine, store);

    let ready_for_routes = Arc::clone(&ready);
    let routes = Router::new()
        .route(
            "/health",
            get(|| async { Json(serde_json::json!({"status": "ok"})) }),
        )
        .route(
            "/ready",
            get(move || {
                let flag = Arc::clone(&ready_for_routes);
                async move {
                    if flag.load(Ordering::Acquire) {
                        (StatusCode::OK, Json(serde_json::json!({"ready": true})))
                    } else {
                        (
                            StatusCode::SERVICE_UNAVAILABLE,
                            Json(serde_json::json!({"ready": false})),
                        )
                    }
                }
            }),
        );

    Ok((coordinator, ready, routes))
}
