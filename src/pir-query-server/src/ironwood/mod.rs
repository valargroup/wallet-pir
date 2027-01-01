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
use std::sync::{Arc, Mutex, MutexGuard};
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
    stopping: Arc<AtomicBool>,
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
            stopping: Arc::new(AtomicBool::new(false)),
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

    /// Reloads `state.json` and retained objects from disk without restarting. Blocks while new
    /// tables are prepared.
    pub fn reload_from_disk(&self) -> Result<()> {
        let next = self.current().start_reload()?;
        self.prepare_and_serve(next)
    }

    /// Prepares the new tables of `next`, which can take ten seconds or more each, then serves it.
    /// The previous view is served meanwhile: queries would otherwise each prepare the same table
    /// and hold every slot until then.
    fn prepare_and_serve(&self, mut next: IronwoodPublicationStore) -> Result<()> {
        self.current().notice_catching_up()?;
        let tables = if self.catching_up_override.load(Ordering::SeqCst) {
            // Nothing is served yet, so none of the tables is prepared.
            next.tables_to_prepare(None)
        } else {
            next.tables_to_prepare(Some(&self.current()))
        };
        for &(domain, session_id) in &tables {
            if self.stopping.load(Ordering::SeqCst) {
                return Err("stopped while preparing tables".into());
            }
            let prepared = match (domain, &self.registry_engine, &self.discovery_engine) {
                (PirDomain::Registry, Some(engine), _) => {
                    next.load_or_prepare_registry_table(engine, session_id)
                }
                (PirDomain::Discovery, _, Some(engine)) => {
                    next.load_or_prepare_discovery_table(engine, session_id)
                }
                _ => continue,
            };
            // Only the queries for this table fail, not the other tables.
            if let Err(err) = prepared {
                tracing::warn!(%err, ?domain, %session_id, "could not prepare a table; serving the others");
            }
        }
        // The cache drops the table that was used longest ago, which must not be the newest.
        for &(domain, session_id) in tables.iter().rev() {
            match domain {
                PirDomain::Registry => drop(next.get_cached_registry_table(session_id)),
                PirDomain::Discovery => drop(next.get_cached_discovery_table(session_id)),
            }
        }
        Ok(self.current().finish_reload(next)?)
    }

    fn current(&self) -> MutexGuard<'_, IronwoodPublicationStore> {
        self.store.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// Commits a verified remote publication state to disk, then serves it.
    fn apply_remote(&self, remote: PublicationRingState, domain: PirDomain) -> Result<bool> {
        let engine = match domain {
            PirDomain::Registry => self
                .registry_engine
                .as_ref()
                .ok_or("registry engine disabled")?,
            PirDomain::Discovery => self
                .discovery_engine
                .as_ref()
                .ok_or("discovery engine disabled")?,
        };
        let mut next = self.current().start_reload()?;
        let changed =
            next.apply_remote_state(remote, domain, engine.profile_id(), *engine.genesis_hash())?;
        next.reload()?;
        self.prepare_and_serve(next)?;
        Ok(changed)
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
        let mut installed_refs = Vec::new();
        if !staged.is_empty() || need_empty_rank {
            let objs_dir = root.join("objects");
            let (done, install_res) = tokio::task::spawn_blocking(move || {
                let mut done = Vec::new();
                let res = (|| -> Result<()> {
                    let objects = PublishedObjectStore::open(objs_dir)?;
                    if need_empty_rank {
                        let installed = objects.store(&[])?;
                        if installed.bytes != 0 || installed.sha256 != empty_sha256 {
                            return Err("installed empty rank index mismatch".into());
                        }
                        done.push(installed);
                    }
                    for (expected, verified) in staged {
                        let installed = objects.store_stream(fs::File::open(verified.path())?)?;
                        if installed != expected {
                            return Err("installed remote object digest/length mismatch".into());
                        }
                        done.push(installed);
                    }
                    Ok(())
                })();
                (done, res)
            })
            .await?;
            if let Err(err) = install_res {
                cleanup_uncommitted_objects(&root, &done);
                return Err(err);
            }
            installed_refs = done;
        }

        let applying = host.clone();
        let domain = self.domain;
        let applied = tokio::task::spawn_blocking(move || {
            // Reconcile against durable `state.json` before deleting anything so an uncertain
            // post-persist error never removes committed objects.
            applying.apply_remote(remote, domain).map_err(|err| {
                reconcile_failed_apply(&applying, &root, &installed_refs);
                err.to_string()
            })
        })
        .await?;
        let changed = match applied {
            Ok(changed) => changed,
            Err(err) => {
                // Drop the cached ETag so conditional requests never return a stale 304.
                self.last_etag = None;
                return Err(err.into());
            }
        };
        self.client.collect(&BTreeSet::new())?;
        self.last_etag = Some(etag);
        Ok(changed)
    }
}

fn reconcile_failed_apply(host: &IronwoodHost, root: &Path, installed: &[ObjectReference]) {
    let _ = host.reload_from_disk();
    cleanup_uncommitted_objects(root, installed);
}

fn cleanup_uncommitted_objects(root: &Path, candidates: &[ObjectReference]) {
    if candidates.is_empty() {
        return;
    }
    let keep: BTreeSet<String> = match IronwoodPublicationStore::read_state_json_from_root(root) {
        Ok(Some(bytes)) => match serde_json::from_slice::<PublicationRingState>(&bytes) {
            Ok(persisted) => persisted
                .all_object_references()
                .into_iter()
                .map(|r| r.sha256)
                .collect(),
            Err(_) => return,
        },
        Ok(None) => BTreeSet::new(),
        Err(_) => return,
    };
    let objs_dir = root.join("objects");
    for obj in candidates {
        if !keep.contains(&obj.sha256) {
            let _ = fs::remove_file(objs_dir.join(&obj.sha256));
        }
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

    // Until the first reload has prepared the tables, the server would accept queries that it
    // can't answer in time.
    host.set_catching_up(true);
    let mut prepared = false;
    let ready_host = host.clone();
    readiness.register(move || std::future::ready(ready_host.is_ready()));
    wallet.install(host.router());

    let mut tick = tokio::time::interval(Duration::from_millis(config.poll_ms));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    'serving: loop {
        tokio::select! {
            biased;
            _ = stop.cancelled() => break,
            _ = tick.tick() => {}
        }
        // A remote publisher may be unreachable at the start, so serve what is on disk first.
        if remote.is_none() || !prepared {
            let reloading = host.clone();
            let mut reload = tokio::task::spawn_blocking(move || {
                reloading.reload_from_disk().map_err(|err| err.to_string())
            });
            let reloaded = loop {
                tokio::select! {
                    biased;
                    _ = stop.cancelled() => break 'serving,
                    reloaded = &mut reload => break reloaded?,
                    // Preparing takes long, and a chain reorganization must not wait for it.
                    _ = tick.tick() => {
                        if let Err(err) = host.current().notice_catching_up() {
                            tracing::warn!(%err, ?domain, "could not read the publication state");
                        }
                    }
                }
            };
            match reloaded {
                Ok(()) => {
                    prepared = true;
                    host.set_catching_up(false);
                }
                Err(err) => {
                    tracing::warn!(%err, ?domain, "publication store reload failed; retaining previous view");
                }
            }
        }
        if let Some(sync) = remote.as_mut() {
            let synced = tokio::select! {
                biased;
                _ = stop.cancelled() => break,
                synced = sync.sync_once(&host) => synced,
            };
            if let Err(err) = synced {
                if pir_sync_manager::is_incompatible(err.as_ref()) {
                    return Err(err);
                }
                tracing::warn!(%err, ?domain, "remote publication sync failed; retaining previous view");
            }
        }
    }
    // The process waits for a preparation that is still running.
    host.stopping.store(true, Ordering::SeqCst);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use ironwood_shared::store::{
        DiscoveryPublishInput, DiscoverySpanInput, DiscoverySpanPublish, RegistryPublishInput,
    };
    use ironwood_shared::{build_discovery_scope_tables, DiscoveryEntry, DiscoveryTag, SessionId};

    #[test]
    fn cleanup_reconciles_persisted_state_and_never_deletes_committed_objects() {
        let dir = tempfile::tempdir().unwrap();
        let genesis = [0x11u8; 32];
        let engine = IronwoodPirEngine::mock(PirDomain::Registry, genesis);
        let mut store = IronwoodPublicationStore::open(dir.path()).unwrap();
        let pub_a = store
            .commit_registry_publication(
                &engine,
                RegistryPublishInput {
                    network: "regtest",
                    genesis_hash: genesis,
                    activation_height: 100,
                    anchor_height: 100,
                    anchor_hash: [0x22u8; 32],
                    total_entries_count: 0,
                    running_hash: ironwood_shared::running_hash_initial(),
                    tables: Vec::new(),
                },
            )
            .unwrap();
        let host = IronwoodHost::new_registry_only(
            IronwoodPublicationStore::open(dir.path()).unwrap(),
            engine.clone(),
            4,
        )
        .unwrap();
        let objs = PublishedObjectStore::open(dir.path().join("objects")).unwrap();

        // 1. Pre-commit rejection: unreferenced candidate is removed while committed pub_a stays valid.
        let orphan = objs.store(b"uncommitted-object-bytes").unwrap();
        assert!(dir.path().join("objects").join(&orphan.sha256).exists());
        reconcile_failed_apply(&host, dir.path(), std::slice::from_ref(&orphan));
        assert!(!dir.path().join("objects").join(&orphan.sha256).exists());
        assert_eq!(
            IronwoodPublicationStore::open(dir.path())
                .unwrap()
                .active_registry()
                .unwrap()
                .map_sha256,
            pub_a.map_sha256
        );

        // 2. Commit succeeded on disk (pub_b persisted to state.json) before reporting an error
        //    while host memory still held pub_a: reconcile reloads pub_b, retains all referenced
        //    objects, removes only unreferenced extras, and reopening succeeds on pub_b.
        let pub_b = store
            .commit_registry_publication(
                &engine,
                RegistryPublishInput {
                    network: "regtest",
                    genesis_hash: genesis,
                    activation_height: 100,
                    anchor_height: 104,
                    anchor_hash: [0x33u8; 32],
                    total_entries_count: 0,
                    running_hash: ironwood_shared::running_hash_initial(),
                    tables: Vec::new(),
                },
            )
            .unwrap();
        assert_ne!(pub_a.map_sha256, pub_b.map_sha256);
        let extra = objs.store(b"unreferenced-extra").unwrap();
        let mut installed = pub_b.object_references();
        installed.push(extra.clone());
        reconcile_failed_apply(&host, dir.path(), &installed);
        assert!(!dir.path().join("objects").join(&extra.sha256).exists());
        for r in &pub_b.object_references() {
            assert!(dir.path().join("objects").join(&r.sha256).exists());
        }
        assert_eq!(
            host.store
                .lock()
                .unwrap()
                .active_registry()
                .unwrap()
                .map_sha256,
            pub_b.map_sha256
        );
        assert_eq!(
            IronwoodPublicationStore::open(dir.path())
                .unwrap()
                .active_registry()
                .unwrap()
                .map_sha256,
            pub_b.map_sha256
        );

        // 3. Unreadable/corrupt state.json on disk: fail safe and delete nothing.
        let candidate = objs.store(b"uncertain-manifest-object").unwrap();
        fs::write(dir.path().join("state.json"), b"{not valid json").unwrap();
        reconcile_failed_apply(&host, dir.path(), std::slice::from_ref(&candidate));
        assert!(dir.path().join("objects").join(&candidate.sha256).exists());
    }

    const GENESIS: [u8; 32] = [0x11; 32];

    /// Publishes one payment, different for each `n`, and returns the table that holds it.
    fn publish_payment(store: &mut IronwoodPublicationStore, n: u8) -> SessionId {
        publish(store, &[(100, 100 + 4 * u32::from(n), n)])[0]
    }

    /// Publishes an old payment and a new one, different for each `n`, in a table each.
    fn publish_two_tables(store: &mut IronwoodPublicationStore, n: u8) -> (SessionId, SessionId) {
        let second = 100 + ironwood_shared::DISCOVERY_SPAN_BLOCKS_MAX;
        let end = second + 4 * u32::from(n);
        let tables = publish(store, &[(100, second - 1, 0), (second, end, n)]);
        (tables[0], tables[1])
    }

    /// Publishes one payment for each `(start_height, end_height, n)`, in a table each.
    fn publish(
        store: &mut IronwoodPublicationStore,
        payments: &[(u32, u32, u8)],
    ) -> Vec<SessionId> {
        let spans = (0..)
            .zip(payments)
            .map(|(epoch_id, &(start_height, end_height, n))| {
                let entry = DiscoveryEntry {
                    kem_ciphertext: [1; ironwood_shared::KEM_CIPHERTEXT_BYTES as usize],
                    tag: DiscoveryTag::from_bytes([n + 2; 32]),
                    height: start_height,
                    tx_index: 1,
                    action_index: 0,
                    action_pos: 0,
                    nullifier: [3; 32],
                    cmx: [4; 32],
                    ephemeral_key: [5; 32],
                    enc_ciphertext_prefix: [6; 52],
                };
                let built = build_discovery_scope_tables(&GENESIS, epoch_id, &[entry]).unwrap();
                DiscoverySpanPublish::Built(DiscoverySpanInput {
                    epoch_id,
                    start_height,
                    end_height,
                    entries_count: 1,
                    pir_entries_count: built.pir_entries_count,
                    spill_entries_count: built.spill_entries.len() as u32,
                    spill_bytes: built.spill_bytes,
                    spill_sha256: built.spill_sha256,
                    n_buckets: built.n_buckets,
                    scope_seed: built.scope_seed,
                    segments: built.segments,
                })
            })
            .collect();
        let &(_, anchor_height, n) = payments.last().unwrap();
        let publication = store
            .commit_discovery_publication(
                &IronwoodPirEngine::mock(PirDomain::Discovery, GENESIS),
                DiscoveryPublishInput {
                    genesis_hash: GENESIS,
                    activation_height: 100,
                    anchor_height,
                    anchor_hash: [n; 32],
                    total_entries_count: payments.len() as u64,
                    running_hash: ironwood_shared::running_hash_initial(),
                    spans,
                },
            )
            .unwrap();
        publication
            .epochs
            .iter()
            .map(|epoch| epoch.segments[0].descriptor.session_id)
            .collect()
    }

    fn discovery_host(root: &Path) -> IronwoodHost {
        host_with_cache(root, 16)
    }

    fn host_with_cache(root: &Path, tables: usize) -> IronwoodHost {
        let store = IronwoodPublicationStore::open_with_cache_limit(root, tables).unwrap();
        let engine = IronwoodPirEngine::mock(PirDomain::Discovery, GENESIS);
        IronwoodHost::new_discovery_only(store, engine, 4).unwrap()
    }

    fn is_prepared(host: &IronwoodHost, table: SessionId) -> bool {
        host.current().get_cached_discovery_table(table).is_some()
    }

    #[test]
    fn a_downloaded_publication_is_prepared_before_it_is_served() {
        let publisher_dir = tempfile::tempdir().unwrap();
        let mut publisher = IronwoodPublicationStore::open(publisher_dir.path()).unwrap();
        let table = publish_payment(&mut publisher, 0);
        let dir = tempfile::tempdir().unwrap();
        let host = discovery_host(dir.path());
        let objects = PublishedObjectStore::open(dir.path().join("objects")).unwrap();
        for object in publisher.state().all_object_references() {
            objects
                .store(&publisher.read_object(&object).unwrap())
                .unwrap();
        }
        let remote = publisher.state().clone();
        // Stopped before the table is prepared, it must not serve the publication.
        host.stopping.store(true, Ordering::SeqCst);
        assert!(host
            .apply_remote(remote.clone(), PirDomain::Discovery)
            .is_err());
        assert!(!host.is_ready());

        host.stopping.store(false, Ordering::SeqCst);
        host.apply_remote(remote, PirDomain::Discovery).unwrap();
        assert!(host.is_ready());
        assert!(is_prepared(&host, table));
    }

    #[test]
    fn only_new_tables_are_prepared_once_it_serves() {
        let dir = tempfile::tempdir().unwrap();
        let mut publisher = IronwoodPublicationStore::open(dir.path()).unwrap();
        let old = publish_payment(&mut publisher, 0);
        let host = discovery_host(dir.path());
        host.reload_from_disk().unwrap();
        assert!(!is_prepared(&host, old), "left to its queries");
        let new = publish_payment(&mut publisher, 1);
        host.reload_from_disk().unwrap();
        assert!(is_prepared(&host, new));

        // At the start nothing is served, so everything is prepared.
        let restarted = discovery_host(dir.path());
        restarted.set_catching_up(true);
        restarted.reload_from_disk().unwrap();
        assert!(is_prepared(&restarted, new));
    }

    #[test]
    fn a_broken_table_does_not_stop_the_others() {
        let dir = tempfile::tempdir().unwrap();
        let mut publisher = IronwoodPublicationStore::open(dir.path()).unwrap();
        let (healthy, broken) = publish_two_tables(&mut publisher, 1);
        let rows = publisher.active_discovery().unwrap().epochs[1].segments[0]
            .rows_object
            .clone();
        let path = dir.path().join("objects").join(&rows.sha256);
        fs::remove_file(&path).unwrap();
        fs::write(&path, vec![0xff; rows.bytes as usize]).unwrap();

        let host = discovery_host(dir.path());
        host.set_catching_up(true);
        host.reload_from_disk().unwrap();
        host.set_catching_up(false);
        assert!(!is_prepared(&host, broken));
        assert!(is_prepared(&host, healthy));
        assert!(host.is_ready());
    }

    #[test]
    fn a_full_cache_drops_the_oldest_table_first() {
        let dir = tempfile::tempdir().unwrap();
        let mut publisher = IronwoodPublicationStore::open(dir.path()).unwrap();
        let (oldest, newer) = publish_two_tables(&mut publisher, 1);
        let host = host_with_cache(dir.path(), 2);
        host.set_catching_up(true);
        host.reload_from_disk().unwrap();
        host.set_catching_up(false);

        let (_, newest) = publish_two_tables(&mut publisher, 2);
        host.reload_from_disk().unwrap();
        assert!(!is_prepared(&host, oldest));
        assert!(is_prepared(&host, newer));
        assert!(is_prepared(&host, newest));
    }

    #[test]
    fn a_reorganization_or_a_stop_does_not_wait_for_the_tables() {
        let dir = tempfile::tempdir().unwrap();
        let mut publisher = IronwoodPublicationStore::open(dir.path()).unwrap();
        publish_payment(&mut publisher, 0);
        let host = discovery_host(dir.path());
        host.reload_from_disk().unwrap();
        assert!(host.is_ready());

        // The publisher announces it after the server has read the state to prepare.
        let table = publish_payment(&mut publisher, 1);
        let next = host.current().start_reload().unwrap();
        publisher.set_discovery_catching_up(true).unwrap();
        host.prepare_and_serve(next).unwrap();
        assert!(is_prepared(&host, table));
        assert!(host.is_discovery_catching_up());
        publisher.set_discovery_catching_up(false).unwrap();
        host.reload_from_disk().unwrap();
        assert!(host.is_ready());

        // It is over before the tables are prepared, so what was read before it is outdated. The
        // second time, the server is still closed from the first.
        for _ in 0..2 {
            let outdated = host.current().start_reload().unwrap();
            publisher.set_discovery_catching_up(true).unwrap();
            host.current().notice_catching_up().unwrap();
            publisher.set_discovery_catching_up(false).unwrap();
            host.prepare_and_serve(outdated).unwrap();
            assert!(!host.is_ready());
        }
        host.reload_from_disk().unwrap();
        assert!(host.is_ready());

        let served = host.current().active_discovery().unwrap().map_sha256;
        let table = publish_payment(&mut publisher, 2);
        host.stopping.store(true, Ordering::SeqCst);
        assert!(host.reload_from_disk().is_err());
        assert!(!is_prepared(&host, table));
        assert!(host.is_ready());
        let still = host.current().active_discovery().unwrap().map_sha256;
        assert_eq!(still, served);
    }
}
