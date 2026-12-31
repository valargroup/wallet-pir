//! Independent `registry` and `discovery` publisher applications hosted by `pir-publisher`,
//! exposing private `/health`, `/ready`, and content-addressed HTTPS distribution endpoints
//! (`<prefix>state` with `ETag`/`304`, `<prefix>objects/:sha256`).

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use axum::extract::{Path as AxumPath, State};
use axum::http::{header, HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::{routing::get, Json, Router};
use ironwood_shared::store::{DISCOVERY_DISTRIBUTION_PREFIX, REGISTRY_DISTRIBUTION_PREFIX};
use ironwood_shared::{
    hex32, sha256_bytes, IronwoodPirEngine, PirDomain, CACHE_CONTROL_IMMUTABLE,
    CACHE_CONTROL_NO_STORE,
};
use pir_pipeline::ingestion::{ChainFeed, ChainSettings, IngestionExecutor};
use pir_pipeline::publisher::{
    PublisherDefinition, PublisherExecutor, PublisherResources, ReadinessProbe, ReadinessRule,
};
use pir_pipeline::service::{Http, Shutdown, Tasks};
use serde::{Deserialize, Serialize};
use zakura_server_chain::NodeClient;

use crate::chain_sync::IronwoodChainCoordinator;
use crate::discovery::{DiscoveryConfig, DiscoveryPublisher};
use crate::registry::{RegistryConfig, RegistryPublisher};
use crate::store::IronwoodPublicationStore;

type BoxResult<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

/// Configuration for the top-level `registry` publisher section in `pir-publisher`.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct RegistryPublisherConfig {
    /// Private loopback/control HTTP listener serving `/ready`, `/health`, and `/registry/v1/distribution/*`.
    pub listen: SocketAddr,
    /// Absolute directory holding durable content-addressed Registry artifacts and `state.json`.
    pub data_dir: PathBuf,
    /// Network label published in `/registry/v1/map` (`"main"`, `"test"`, `"regtest"`).
    pub network: String,
    /// 64-character lowercase hex genesis block hash in protocol byte order.
    pub genesis_hash_hex: String,
    /// Consensus activation height for NU9 Ironwood `ZKR1` registrations.
    pub activation_height: u32,
    /// Optional cap in 32 MiB PKI Registry tables (`None` = dynamic growth).
    #[serde(default)]
    pub data_tables_capacity_max: Option<u32>,
    /// Prepare production native P8 `reinspiring` tables when `true`, mock engine when `false`.
    #[serde(default)]
    pub native_p8: bool,
}

impl RegistryPublisherConfig {
    /// Offline configuration validation (`pir-publisher --config FILE --check`).
    pub fn validate(&self) -> BoxResult<()> {
        if !self.data_dir.is_absolute() {
            return Err("Registry publisher needs an absolute data_dir path".into());
        }
        let genesis = hex32::decode_hex32(&self.genesis_hash_hex, "registry.genesis_hash_hex")?;
        self.registry_config(genesis).validate()?;
        build_engine(PirDomain::Registry, genesis, self.native_p8).map(drop)
    }

    fn registry_config(&self, genesis: [u8; 32]) -> RegistryConfig {
        match self.data_tables_capacity_max {
            Some(cap) => {
                RegistryConfig::new(self.network.clone(), genesis, self.activation_height, cap)
            }
            None => {
                RegistryConfig::unbounded(self.network.clone(), genesis, self.activation_height)
            }
        }
    }
}

/// Configuration for the top-level `discovery` publisher section in `pir-publisher`.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct DiscoveryPublisherConfig {
    /// Private loopback/control HTTP listener serving `/ready`, `/health`, and `/discovery/v1/distribution/*`.
    pub listen: SocketAddr,
    /// Absolute directory holding durable content-addressed Discovery artifacts and `state.json`.
    pub data_dir: PathBuf,
    /// 64-character lowercase hex genesis block hash in protocol byte order.
    pub genesis_hash_hex: String,
    /// Consensus activation height for NU9 Ironwood Payment Discovery actions.
    pub activation_height: u32,
    /// Optional cap in Payment Discovery adaptive spans (`None` = dynamic growth).
    #[serde(default)]
    pub discovery_epochs_capacity_max: Option<u32>,
    /// Prepare production native P8 `reinspiring` tables when `true`, mock engine when `false`.
    #[serde(default)]
    pub native_p8: bool,
}

impl DiscoveryPublisherConfig {
    /// Offline configuration validation (`pir-publisher --config FILE --check`).
    pub fn validate(&self) -> BoxResult<()> {
        if !self.data_dir.is_absolute() {
            return Err("Discovery publisher needs an absolute data_dir path".into());
        }
        let genesis = hex32::decode_hex32(&self.genesis_hash_hex, "discovery.genesis_hash_hex")?;
        self.discovery_config(genesis)?.validate()?;
        build_engine(PirDomain::Discovery, genesis, self.native_p8).map(drop)
    }

    fn discovery_config(&self, genesis: [u8; 32]) -> BoxResult<DiscoveryConfig> {
        Ok(match self.discovery_epochs_capacity_max {
            Some(cap) => DiscoveryConfig::new(genesis, self.activation_height, cap)?,
            None => DiscoveryConfig::unbounded(genesis, self.activation_height),
        })
    }
}

fn build_engine(
    domain: PirDomain,
    genesis: [u8; 32],
    native_p8: bool,
) -> BoxResult<IronwoodPirEngine> {
    #[cfg(feature = "native-reinspiring")]
    if native_p8 {
        return Ok(IronwoodPirEngine::native_p8(domain, genesis));
    }
    #[cfg(not(feature = "native-reinspiring"))]
    if native_p8 {
        return Err(
            "native_p8 = true requires building with the `native-reinspiring` feature".into(),
        );
    }
    Ok(IronwoodPirEngine::mock(domain, genesis))
}

fn resources(listen: SocketAddr, data_dir: PathBuf) -> PublisherResources {
    PublisherResources {
        listeners: vec![listen],
        writable_paths: vec![data_dir],
        probes: vec![ReadinessProbe {
            address: listen,
            path: "/ready",
            rule: ReadinessRule::HttpSuccess,
        }],
    }
}

/// Validates and declares the `registry` publisher to `pir-publisher`.
pub fn configure_registry<E: PublisherExecutor + IngestionExecutor>(
    config: RegistryPublisherConfig,
    chain: Option<&ChainSettings>,
    _executor: E,
) -> BoxResult<PublisherDefinition<Router>> {
    config.validate()?;
    let chain = chain
        .cloned()
        .ok_or("enabled registry publisher needs the root chain settings")?;
    Ok(PublisherDefinition::new(
        "registry",
        resources(config.listen, config.data_dir.clone()),
        move |ctx| async move {
            let feed = ctx.chain.ok_or("registry publisher missing root chain")?;
            let _lock = pir_pipeline::service::lock(&config.data_dir)?;
            let genesis =
                hex32::decode_hex32(&config.genesis_hash_hex, "registry.genesis_hash_hex")?;
            let coord = IronwoodChainCoordinator::new_registry_only(
                RegistryPublisher::new(config.registry_config(genesis))?,
                build_engine(PirDomain::Registry, genesis, config.native_p8)?,
                IronwoodPublicationStore::open(&config.data_dir)?,
            );
            run_loop(
                REGISTRY_DISTRIBUTION_PREFIX,
                config.listen,
                config.data_dir,
                chain,
                feed,
                ctx.http,
                ctx.shutdown,
                coord,
            )
            .await
        },
    )
    .following_chain())
}

/// Validates and declares the `discovery` publisher to `pir-publisher`.
pub fn configure_discovery<E: PublisherExecutor + IngestionExecutor>(
    config: DiscoveryPublisherConfig,
    chain: Option<&ChainSettings>,
    _executor: E,
) -> BoxResult<PublisherDefinition<Router>> {
    config.validate()?;
    let chain = chain
        .cloned()
        .ok_or("enabled discovery publisher needs the root chain settings")?;
    Ok(PublisherDefinition::new(
        "discovery",
        resources(config.listen, config.data_dir.clone()),
        move |ctx| async move {
            let feed = ctx.chain.ok_or("discovery publisher missing root chain")?;
            let _lock = pir_pipeline::service::lock(&config.data_dir)?;
            let genesis =
                hex32::decode_hex32(&config.genesis_hash_hex, "discovery.genesis_hash_hex")?;
            let coord = IronwoodChainCoordinator::new_discovery_only(
                DiscoveryPublisher::new(config.discovery_config(genesis)?)?,
                build_engine(PirDomain::Discovery, genesis, config.native_p8)?,
                IronwoodPublicationStore::open(&config.data_dir)?,
            );
            run_loop(
                DISCOVERY_DISTRIBUTION_PREFIX,
                config.listen,
                config.data_dir,
                chain,
                feed,
                ctx.http,
                ctx.shutdown,
                coord,
            )
            .await
        },
    )
    .following_chain())
}

/// Builds `/health`, `/ready`, `GET <prefix>state` (`ETag`/`304`), and `GET <prefix>objects/:sha256`.
pub fn distribution_router(prefix: &str, data_dir: PathBuf, ready: Arc<AtomicBool>) -> Router {
    let state = (data_dir, ready);
    Router::new()
        .route(
            "/health",
            get(|| async { Json(serde_json::json!({"status": "ok"})) }),
        )
        .route(
            "/ready",
            get(
                |State((_, r)): State<(PathBuf, Arc<AtomicBool>)>| async move {
                    let ok = r.load(Ordering::Acquire);
                    (
                        if ok {
                            StatusCode::OK
                        } else {
                            StatusCode::SERVICE_UNAVAILABLE
                        },
                        Json(serde_json::json!({"ready": ok})),
                    )
                },
            ),
        )
        .route(&format!("{prefix}state"), get(handle_state))
        .route(&format!("{prefix}objects/:sha256"), get(handle_object))
        .with_state(state)
}

async fn handle_state(
    State((root, _)): State<(PathBuf, Arc<AtomicBool>)>,
    headers: HeaderMap,
) -> Response {
    let no_store = [(
        header::CACHE_CONTROL,
        HeaderValue::from_static(CACHE_CONTROL_NO_STORE),
    )];
    let Ok(Ok(Some(bytes))) = tokio::task::spawn_blocking(move || {
        IronwoodPublicationStore::read_state_json_from_root(&root)
    })
    .await
    else {
        return (StatusCode::SERVICE_UNAVAILABLE, no_store).into_response();
    };
    let etag = format!("\"{}\"", hex::encode(sha256_bytes(&bytes)));
    let etag_hdr = HeaderValue::from_str(&etag).expect("ascii etag");
    if headers
        .get(header::IF_NONE_MATCH)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.trim() == etag)
    {
        return (
            StatusCode::NOT_MODIFIED,
            [
                (
                    header::CACHE_CONTROL,
                    HeaderValue::from_static(CACHE_CONTROL_NO_STORE),
                ),
                (header::ETAG, etag_hdr),
            ],
        )
            .into_response();
    }
    (
        StatusCode::OK,
        [
            (
                header::CONTENT_TYPE,
                HeaderValue::from_static("application/json"),
            ),
            (
                header::CACHE_CONTROL,
                HeaderValue::from_static(CACHE_CONTROL_NO_STORE),
            ),
            (header::ETAG, etag_hdr),
        ],
        bytes,
    )
        .into_response()
}

async fn handle_object(
    State((root, _)): State<(PathBuf, Arc<AtomicBool>)>,
    AxumPath(sha256): AxumPath<String>,
) -> Response {
    if hex32::decode_hex32(&sha256, "object_sha256").is_err() {
        return StatusCode::BAD_REQUEST.into_response();
    }
    match tokio::task::spawn_blocking(move || {
        IronwoodPublicationStore::read_retained_object_from_root(&root, &sha256)
    })
    .await
    {
        Ok(Ok(bytes)) => (
            StatusCode::OK,
            [
                (
                    header::CONTENT_TYPE,
                    HeaderValue::from_static("application/octet-stream"),
                ),
                (
                    header::CACHE_CONTROL,
                    HeaderValue::from_static(CACHE_CONTROL_IMMUTABLE),
                ),
            ],
            bytes,
        )
            .into_response(),
        _ => StatusCode::NOT_FOUND.into_response(),
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_loop(
    prefix: &'static str,
    listen: SocketAddr,
    data_dir: PathBuf,
    chain: ChainSettings,
    mut feed: ChainFeed,
    http: Http<Router>,
    shutdown: Shutdown,
    mut coord: IronwoodChainCoordinator,
) -> BoxResult<()> {
    let ready = Arc::new(AtomicBool::new(false));
    let rpc = NodeClient::new(chain.rpc_url, chain.rpc_cookie.as_deref())?;
    let mut tasks = Tasks::default();
    let control = tokio::spawn(http.serve(
        listen,
        distribution_router(prefix, data_dir, Arc::clone(&ready)),
    ));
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
                    let tip = u32::try_from(obs.tip.height).map_err(|_| "tip exceeds u32")?;
                    match coord.sync_to_tip(&rpc, tip).await {
                        Ok(_) => ready.store(coord.is_ready(), Ordering::Release),
                        Err(err) => {
                            ready.store(false, Ordering::Release);
                            tracing::warn!(%err, tip, "Ironwood sync pass failed; will retry");
                        }
                    }
                }
            }
        }
    }
    Ok(())
}
