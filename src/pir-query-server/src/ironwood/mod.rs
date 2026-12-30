//! Independent PKI Registry (`registry`, `/registry/v1`) and Payment Discovery
//! (`discovery`, `/discovery/v1`) query-server roles hosted inside `pir-query-server`.

#![deny(missing_docs)]

mod config;
pub mod routes;

pub use crate::publisher_sync::PublisherOriginConfig as SynchronizationConfig;
pub use config::RoleConfig;

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::Router;
use ironwood_shared::store::{IronwoodPublicationStore, PublicationRingState};
use ironwood_shared::{sha256_bytes, IronwoodPirEngine, PirDomain, QueryScratchPool};
use pir_control::admission::ClientSlots;
use pir_pipeline::service::Shutdown;
use pir_publication::{ObjectReference, PublishedObjectStore};
use reqwest::StatusCode;

use crate::publisher_sync::RemoteObjectClient;
use crate::{public::Slot, readiness::Readiness, Result};

const DEFAULT_PER_CLIENT_CONCURRENCY: usize = 4;
const MAX_REMOTE_OBJECT_BYTES: u64 = 256 << 20;

/// Thread-safe host serving enabled `/registry/v1/*` and/or `/discovery/v1/*` endpoints.
#[derive(Clone)]
pub struct IronwoodHost {
    pub(crate) store: Arc<Mutex<IronwoodPublicationStore>>,
    pub(crate) registry_engine: Option<IronwoodPirEngine>,
    pub(crate) discovery_engine: Option<IronwoodPirEngine>,
    pub(crate) scratch_pool: Arc<QueryScratchPool>,
    pub(crate) clients: ClientSlots,
    pub(crate) metrics: pir_observability::HttpMetrics,
    pub(crate) catching_up_override: Arc<AtomicBool>,
}

impl IronwoodHost {
    /// Constructs a host with both Registry and Discovery enabled.
    pub fn new(
        store: IronwoodPublicationStore,
        registry_engine: IronwoodPirEngine,
        discovery_engine: IronwoodPirEngine,
        query_concurrency_max: u32,
    ) -> Result<Self> {
        Self::build(
            store,
            Some(registry_engine),
            Some(discovery_engine),
            query_concurrency_max,
        )
    }

    /// Constructs a Registry-only host (`/registry/v1/*`).
    pub fn new_registry_only(
        store: IronwoodPublicationStore,
        registry_engine: IronwoodPirEngine,
        query_concurrency_max: u32,
    ) -> Result<Self> {
        Self::build(store, Some(registry_engine), None, query_concurrency_max)
    }

    /// Constructs a Discovery-only host (`/discovery/v1/*`).
    pub fn new_discovery_only(
        store: IronwoodPublicationStore,
        discovery_engine: IronwoodPirEngine,
        query_concurrency_max: u32,
    ) -> Result<Self> {
        Self::build(store, None, Some(discovery_engine), query_concurrency_max)
    }

    fn build(
        store: IronwoodPublicationStore,
        registry_engine: Option<IronwoodPirEngine>,
        discovery_engine: Option<IronwoodPirEngine>,
        query_concurrency_max: u32,
    ) -> Result<Self> {
        if let Some(ref eng) = registry_engine {
            if eng.domain() != PirDomain::Registry {
                return Err("registry_engine must use PirDomain::Registry".into());
            }
            if store
                .active_registry()
                .is_some_and(|p| p.map.profile != eng.profile_id())
            {
                return Err("active registry map profile does not match engine profile".into());
            }
        }
        if let Some(ref eng) = discovery_engine {
            if eng.domain() != PirDomain::Discovery {
                return Err("discovery_engine must use PirDomain::Discovery".into());
            }
            if store
                .active_discovery()
                .is_some_and(|p| p.map.profile != eng.profile_id())
            {
                return Err("active discovery map profile does not match engine profile".into());
            }
        }
        let scratch_pool = Arc::new(QueryScratchPool::new(query_concurrency_max)?);
        let per_client_cap =
            ((query_concurrency_max as usize) / 2).clamp(1, DEFAULT_PER_CLIENT_CONCURRENCY);
        Ok(Self {
            store: Arc::new(Mutex::new(store)),
            registry_engine,
            discovery_engine,
            scratch_pool,
            clients: ClientSlots::new(per_client_cap),
            metrics: pir_observability::HttpMetrics::default(),
            catching_up_override: Arc::new(AtomicBool::new(false)),
        })
    }

    /// Sets or clears the in-process `HTTP 503` catch-up gate.
    pub fn set_catching_up(&self, catching_up: bool) {
        self.catching_up_override
            .store(catching_up, Ordering::SeqCst);
    }

    /// Returns `true` when PKI Registry is gated by the override or persisted catch-up flag.
    pub fn is_registry_catching_up(&self) -> bool {
        self.catching_up_override.load(Ordering::SeqCst)
            || self
                .store
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .is_registry_catching_up()
    }

    /// Returns `true` when Payment Discovery is gated by the override or persisted catch-up flag.
    pub fn is_discovery_catching_up(&self) -> bool {
        self.catching_up_override.load(Ordering::SeqCst)
            || self
                .store
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .is_discovery_catching_up()
    }

    /// Returns `true` iff every enabled product is not catching up and holds an active publication.
    pub fn is_ready(&self) -> bool {
        if self.catching_up_override.load(Ordering::SeqCst) {
            return false;
        }
        let s = self.store.lock().unwrap_or_else(|p| p.into_inner());
        let reg_ok = self.registry_engine.is_none()
            || (!s.is_registry_catching_up() && s.active_registry().is_some());
        let disc_ok = self.discovery_engine.is_none()
            || (!s.is_discovery_catching_up() && s.active_discovery().is_some());
        (self.registry_engine.is_some() || self.discovery_engine.is_some()) && reg_ok && disc_ok
    }

    /// Reloads `state.json` and retained objects from disk without restarting.
    pub fn reload_from_disk(&self) -> Result<()> {
        self.store
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .reload()?;
        Ok(())
    }

    /// Returns the bounded `pir-observability` HTTP metrics registry.
    pub fn metrics(&self) -> &pir_observability::HttpMetrics {
        &self.metrics
    }

    /// Builds the Axum router mounting only enabled wallet routes.
    pub fn router(&self) -> Router {
        routes::router(self.clone())
    }
}

/// Remote HTTPS publication synchronizer backed by [`crate::publisher_sync::RemoteObjectClient`].
pub struct IronwoodRemoteSync {
    domain: PirDomain,
    client: RemoteObjectClient,
    last_etag: Option<String>,
}

impl IronwoodRemoteSync {
    /// Opens the staging cache under `state_dir/sync-cache` and binds an authenticated HTTPS source.
    pub fn new(
        domain: PirDomain,
        state_dir: &Path,
        config: &SynchronizationConfig,
    ) -> Result<Self> {
        Ok(Self {
            domain,
            client: RemoteObjectClient::open(
                state_dir.join("sync-cache"),
                &config.publisher_origin,
                config.trusted_ca.as_deref(),
                config::distribution_prefix(domain),
                config.download_budget_bytes,
                config.cache_limit_bytes,
            )?,
            last_etag: None,
        })
    }

    /// Fetches `state` (honoring `If-None-Match` → `304`), downloads and SHA-256-verifies any
    /// missing objects, and atomically applies the verified publication state to `host`.
    pub async fn sync_once(&mut self, host: &IronwoodHost) -> Result<bool> {
        self.client.begin().await?;
        let mut resp = self
            .client
            .request("state", self.last_etag.as_deref(), None)
            .await?;
        if resp.status() == StatusCode::NOT_MODIFIED {
            resp.discard().await?;
            return Ok(false);
        }
        if !resp.status().is_success() {
            let status = resp.status();
            resp.discard().await?;
            return Err(format!("publisher refused state request: {status}").into());
        }
        let state_bytes = resp
            .read_limited(config::STATE_METADATA_LIMIT as usize)
            .await?;
        let etag = format!("\"{}\"", hex::encode(sha256_bytes(&state_bytes)));
        let remote: PublicationRingState = serde_json::from_slice(&state_bytes)?;

        let empty_sha256 = hex::encode(sha256_bytes(&[]));
        let mut required = BTreeMap::<String, ObjectReference>::new();
        let mut empty_rank_ref: Option<ObjectReference> = None;
        let refs: Vec<ObjectReference> = match self.domain {
            PirDomain::Registry => remote
                .registry
                .iter()
                .flat_map(|r| {
                    let allow_empty_rank = r.map.total_entries_count == 0
                        && r.tables.is_empty()
                        && r.rank_index_object.bytes == 0
                        && r.rank_index_object.sha256 == empty_sha256;
                    if allow_empty_rank {
                        empty_rank_ref = Some(r.rank_index_object.clone());
                    }
                    let mut skipped_rank = false;
                    r.object_references().into_iter().filter(move |obj| {
                        if allow_empty_rank && !skipped_rank && *obj == r.rank_index_object {
                            skipped_rank = true;
                            return false;
                        }
                        true
                    })
                })
                .collect(),
            PirDomain::Discovery => remote
                .discovery
                .iter()
                .flat_map(|d| d.object_references())
                .collect(),
        };
        for obj in refs {
            obj.validate(MAX_REMOTE_OBJECT_BYTES)?;
            if required
                .get(&obj.sha256)
                .is_some_and(|e| e.bytes != obj.bytes)
            {
                return Err(format!("conflicting lengths for remote object {}", obj.sha256).into());
            }
            required.insert(obj.sha256.clone(), obj);
        }

        let (root, missing, need_empty_rank) = {
            let store = host.store.lock().unwrap_or_else(|p| p.into_inner());
            let missing: Vec<_> = required
                .into_values()
                .filter(|obj| !store.has_retained_object(obj))
                .collect();
            let need_empty_rank = empty_rank_ref
                .as_ref()
                .is_some_and(|obj| !store.has_retained_object(obj));
            (store.root().to_path_buf(), missing, need_empty_rank)
        };
        // Keep already-verified staging files needed by this publication across passes so a
        // publication larger than one download budget converges without touching `objects/`.
        let missing_digests: BTreeSet<String> = missing.iter().map(|o| o.sha256.clone()).collect();
        self.client.collect(&missing_digests)?;
        let mut staged = Vec::with_capacity(missing.len());
        for obj in &missing {
            staged.push((obj.clone(), self.client.fetch_object(obj).await?));
        }
        if !staged.is_empty() || need_empty_rank {
            let objs_dir = root.join("objects");
            tokio::task::spawn_blocking(move || -> Result<()> {
                let objects = PublishedObjectStore::open(objs_dir)?;
                if need_empty_rank {
                    let installed = objects.store(&[])?;
                    if installed.bytes != 0 || installed.sha256 != empty_sha256 {
                        return Err("installed empty rank index mismatch".into());
                    }
                }
                for (expected, verified) in staged {
                    let installed = objects.store_stream(fs::File::open(verified.path())?)?;
                    if installed != expected {
                        return Err("installed remote object digest/length mismatch".into());
                    }
                }
                Ok(())
            })
            .await??;
        }

        let engine = match self.domain {
            PirDomain::Registry => host
                .registry_engine
                .as_ref()
                .ok_or("registry engine disabled")?,
            PirDomain::Discovery => host
                .discovery_engine
                .as_ref()
                .ok_or("discovery engine disabled")?,
        };
        let apply_result = host
            .store
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .apply_remote_state(
                remote,
                self.domain,
                engine.profile_id(),
                *engine.genesis_hash(),
            );
        let changed = match apply_result {
            Ok(changed) => changed,
            Err(err) => {
                // Remove newly installed objects from `objects/` so a rejected state leaves no orphans.
                let objs_dir = root.join("objects");
                for obj in &missing {
                    let _ = fs::remove_file(objs_dir.join(&obj.sha256));
                }
                if need_empty_rank {
                    if let Some(ref obj) = empty_rank_ref {
                        let _ = fs::remove_file(objs_dir.join(&obj.sha256));
                    }
                }
                return Err(err.into());
            }
        };
        self.client.collect(&BTreeSet::new())?;
        self.last_etag = Some(etag);
        Ok(changed)
    }
}

/// Runs the independent `registry` (`/registry/v1/*`) serving role.
pub async fn run_registry(
    config: RoleConfig,
    wallet: Slot,
    readiness: Readiness,
    stop: Shutdown,
) -> Result<()> {
    run_role(PirDomain::Registry, config, wallet, readiness, stop).await
}

/// Runs the independent `discovery` (`/discovery/v1/*`) serving role.
pub async fn run_discovery(
    config: RoleConfig,
    wallet: Slot,
    readiness: Readiness,
    stop: Shutdown,
) -> Result<()> {
    run_role(PirDomain::Discovery, config, wallet, readiness, stop).await
}

async fn run_role(
    domain: PirDomain,
    config: RoleConfig,
    wallet: Slot,
    readiness: Readiness,
    stop: Shutdown,
) -> Result<()> {
    config.validate(domain)?;
    let engine = config.build_engine(domain, config.genesis_hash()?)?;
    let store = IronwoodPublicationStore::open_with_cache_limit(
        &config.state_dir,
        config.table_cache_max_entries,
    )?;
    let host = match domain {
        PirDomain::Registry => {
            IronwoodHost::new_registry_only(store, engine, config.query_concurrency_max)?
        }
        PirDomain::Discovery => {
            IronwoodHost::new_discovery_only(store, engine, config.query_concurrency_max)?
        }
    };
    let mut remote = config
        .synchronization
        .as_ref()
        .map(|s| IronwoodRemoteSync::new(domain, &config.state_dir, s))
        .transpose()?;

    let ready_host = host.clone();
    readiness.register(move || std::future::ready(ready_host.is_ready()));
    wallet.install(host.router());

    let mut tick = tokio::time::interval(Duration::from_millis(config.poll_ms));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            biased;
            _ = stop.cancelled() => break,
            _ = tick.tick() => {
                if let Some(sync) = remote.as_mut() {
                    if let Err(err) = sync.sync_once(&host).await {
                        if pir_sync_manager::is_incompatible(err.as_ref()) {
                            return Err(err);
                        }
                        tracing::warn!(%err, ?domain, "remote publication sync failed; retaining previous view");
                    }
                } else if let Err(err) = host.reload_from_disk() {
                    tracing::warn!(%err, ?domain, "publication store reload failed; retaining previous view");
                }
            }
        }
    }
    Ok(())
}
