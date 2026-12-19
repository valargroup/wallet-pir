//! Ironwood ML-KEM PKI Registry (`/registry/v1`), Payment Discovery PIR
//! (`/discovery/v1`), and optional Benefactor Relay (`/relay/v1`) serving
//! role hosted inside `pir-query-server`.

#![deny(missing_docs)]

mod config;
pub mod routes;

pub use config::{Config, RelaySettings};

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::Router;
use ironwood_publisher::{
    BenefactorRelay, InMemoryDuplicateChecker, IronwoodPublicationStore, RelayClock,
    StatelessPowPolicy, SystemRelayClock,
};
use ironwood_shared::{IronwoodPirEngine, PirDomain, QueryScratchPool};
use pir_control::admission::ClientSlots;
use pir_pipeline::service::Shutdown;

use crate::{public::Slot, readiness::Readiness, Result};

/// Minimum concurrent in-flight PIR queries admitted per client key.
const DEFAULT_PER_CLIENT_CONCURRENCY: usize = 4;

/// Thread-safe shared state backing `/relay/v1/{challenge,submit}` when enabled.
#[derive(Clone)]
pub struct IronwoodRelayState {
    pub(crate) relay: Arc<Mutex<BenefactorRelay<StatelessPowPolicy, InMemoryDuplicateChecker>>>,
    pub(crate) client_salt: [u8; 32],
    pub(crate) clock: Arc<dyn RelayClock>,
}

impl IronwoodRelayState {
    /// Wraps an already-configured [`BenefactorRelay`], per-instance client rate-limit
    /// `client_salt`, and time source `clock` for HTTP intake serving.
    pub fn new(
        relay: BenefactorRelay<StatelessPowPolicy, InMemoryDuplicateChecker>,
        client_salt: [u8; 32],
        clock: Arc<dyn RelayClock>,
    ) -> Self {
        Self {
            relay: Arc::new(Mutex::new(relay)),
            client_salt,
            clock,
        }
    }

    /// Validates `settings` against `genesis_hash` and constructs a wall-clock
    /// [`IronwoodRelayState`] backed by [`SystemRelayClock`].
    pub fn from_settings(settings: &RelaySettings, genesis_hash: [u8; 32]) -> Result<Self> {
        let (policy, relay_config, client_salt) = settings.build_policy_and_config(genesis_hash)?;
        let relay = BenefactorRelay::new(relay_config, policy, InMemoryDuplicateChecker::new())?;
        Ok(Self::new(relay, client_salt, Arc::new(SystemRelayClock)))
    }
}

/// Thread-safe Ironwood query-server host serving `/registry/v1/*`, `/discovery/v1/*`,
/// and optional `/relay/v1/*` directly from a durable [`IronwoodPublicationStore`].
#[derive(Clone)]
pub struct IronwoodHost {
    pub(crate) store: Arc<Mutex<IronwoodPublicationStore>>,
    pub(crate) registry_engine: IronwoodPirEngine,
    pub(crate) discovery_engine: IronwoodPirEngine,
    pub(crate) scratch_pool: Arc<QueryScratchPool>,
    pub(crate) clients: ClientSlots,
    pub(crate) metrics: pir_observability::HttpMetrics,
    pub(crate) relay: Option<IronwoodRelayState>,
    pub(crate) catching_up_override: Arc<AtomicBool>,
}

impl IronwoodHost {
    /// Constructs a serving host over `store` with domain-checked PIR engines, a
    /// pre-allocated scan scratch pool bounded by `query_concurrency_max` (`1..=16`),
    /// and an optional Benefactor Relay intake state.
    ///
    /// Fails if `registry_engine` does not use [`PirDomain::Registry`], if
    /// `discovery_engine` does not use [`PirDomain::Discovery`], or if
    /// `query_concurrency_max` is outside `1..=16`.
    pub fn new(
        store: IronwoodPublicationStore,
        registry_engine: IronwoodPirEngine,
        discovery_engine: IronwoodPirEngine,
        query_concurrency_max: u32,
        relay: Option<IronwoodRelayState>,
    ) -> Result<Self> {
        if registry_engine.domain() != PirDomain::Registry {
            return Err("registry_engine must use PirDomain::Registry".into());
        }
        if discovery_engine.domain() != PirDomain::Discovery {
            return Err("discovery_engine must use PirDomain::Discovery".into());
        }
        let scratch_pool = Arc::new(QueryScratchPool::new(query_concurrency_max)?);
        let per_client_cap = (query_concurrency_max as usize).max(DEFAULT_PER_CLIENT_CONCURRENCY);
        Ok(Self {
            store: Arc::new(Mutex::new(store)),
            registry_engine,
            discovery_engine,
            scratch_pool,
            clients: ClientSlots::new(per_client_cap),
            metrics: pir_observability::HttpMetrics::default(),
            relay,
            catching_up_override: Arc::new(AtomicBool::new(false)),
        })
    }

    /// Validates `config`, opens its [`IronwoodPublicationStore`] under `config.state_dir`,
    /// builds the configured PIR engines and optional relay state, and returns the live host.
    pub fn open(config: &Config) -> Result<Self> {
        config.validate()?;
        let genesis_hash = config.genesis_hash()?;
        let (registry_engine, discovery_engine) = config.build_engines(genesis_hash)?;
        let store = IronwoodPublicationStore::open(&config.state_dir)?;
        let relay = match &config.relay {
            Some(settings) if settings.enabled => {
                Some(IronwoodRelayState::from_settings(settings, genesis_hash)?)
            }
            _ => None,
        };
        Self::new(
            store,
            registry_engine,
            discovery_engine,
            config.query_concurrency_max,
            relay,
        )
    }

    /// Sets or clears the in-process catch-up gate (`HTTP 503`) layered on top of the
    /// persisted store's `catching_up` flag.
    pub fn set_catching_up(&self, catching_up: bool) {
        self.catching_up_override
            .store(catching_up, Ordering::SeqCst);
    }

    /// Returns `true` when either the in-process gate or persisted publication store
    /// reports that chain replay or reorganization recovery is in progress.
    pub fn is_catching_up(&self) -> bool {
        if self.catching_up_override.load(Ordering::SeqCst) {
            return true;
        }
        self.store
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .is_catching_up()
    }

    /// Returns `true` iff the host is not catching up and holds active publications for
    /// both PKI Registry (`/registry/v1`) and Payment Discovery (`/discovery/v1`).
    pub fn is_ready(&self) -> bool {
        if self.catching_up_override.load(Ordering::SeqCst) {
            return false;
        }
        let store_guard = self
            .store
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        !store_guard.is_catching_up()
            && store_guard.active_registry().is_some()
            && store_guard.active_discovery().is_some()
    }

    /// Reloads `state.json` and the content-addressed object retention index from disk so
    /// newly published snapshots become live without restarting the server.
    pub fn reload_from_disk(&self) -> Result<()> {
        let mut store_guard = self
            .store
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        store_guard.reload()?;
        Ok(())
    }

    /// Returns the bounded `pir-observability` HTTP metrics registry for this host.
    pub fn metrics(&self) -> &pir_observability::HttpMetrics {
        &self.metrics
    }

    /// Builds the Axum router mounting `/registry/v1/*`, `/discovery/v1/*`, and optional
    /// `/relay/v1/*` with bounded endpoint metrics and `no-store` error headers.
    pub fn router(&self) -> Router {
        routes::router(self.clone())
    }
}

/// Runs the Ironwood serving role inside `pir-query-server`.
///
/// Validates `config`, opens the durable publication store, registers typed readiness on
/// `readiness`, installs wallet routes into `wallet` (`public_listen`), and polls disk for
/// updated publications every `config.poll_ms` milliseconds until `stop` is triggered.
pub async fn run(config: Config, wallet: Slot, readiness: Readiness, stop: Shutdown) -> Result<()> {
    config.validate()?;
    let host = IronwoodHost::open(&config)?;
    let ready_host = host.clone();
    readiness.register(move || {
        let ready = ready_host.is_ready();
        async move { ready }
    });
    wallet.install(host.router());

    let mut reload_interval = tokio::time::interval(Duration::from_millis(config.poll_ms));
    reload_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            biased;
            _ = stop.cancelled() => break,
            _ = reload_interval.tick() => {
                if let Err(err) = host.reload_from_disk() {
                    tracing::warn!(
                        %err,
                        "Ironwood publication store reload failed; retaining previous view"
                    );
                }
            }
        }
    }
    Ok(())
}
