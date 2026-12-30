//! Devnet generation-ID supervision loop for `pir-publisher`.
//!
//! Monitors the devnet status API (`/api/status` `network.generation`), closes
//! all product HTTP listeners and `/ready` with HTTP 503 immediately on a
//! generation change or outage past grace, stops all product tasks cleanly,
//! executes an idempotent crash-safe snapshot restore or clean wipe, and
//! restarts every configured product on the same reserved sockets.

use super::{
    follow,
    listeners::ReservedListeners,
    management::{self, Management},
    products,
    status::PublisherStatus,
    supervision::ProductSupervisor,
};
use crate::{config::Config, Result};
use pir_pipeline::{
    publisher::PublisherDefinition,
    service::{Shutdown, Tasks},
};
use pir_publication::devnet_generation::{
    random_attempt_id, GenerationCoordinator, ResetTarget, SnapshotManifest, StartupAction,
    SNAPSHOT_MANIFEST_FILE,
};
use pir_sync_manager::devnet_generation::{
    ChainVerifier, DevnetGenerationConfig, GenerationFeedClient, GenerationGate,
};
use std::{
    collections::{BTreeSet, HashMap},
    net::SocketAddr,
    path::Path,
    sync::Arc,
    time::Duration,
};
use tokio::task::JoinHandle;

#[cfg(feature = "chain")]
struct RpcChainVerifier(pir_node_rpc::RpcClient);

#[cfg(feature = "chain")]
impl ChainVerifier for RpcChainVerifier {
    fn block_hash_display(
        &self,
        height: u64,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = std::result::Result<String, String>> + Send + '_>,
    > {
        Box::pin(async move {
            self.0
                .block_hash_display(height)
                .await
                .map_err(|e| e.to_string())
        })
    }

    fn tip_height(
        &self,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = std::result::Result<u64, String>> + Send + '_>,
    > {
        Box::pin(async move { self.0.tip_height().await.map_err(|e| e.to_string()) })
    }
}

/// Runs `pir-publisher` under devnet generation-ID supervision.
pub(crate) async fn run_with_devnet_generation(
    config: Config,
    devnet: DevnetGenerationConfig,
    shutdown: Shutdown,
) -> Result<()> {
    let initial_publishers = config.publishers()?;
    let layout = config.layout(&initial_publishers)?;
    let targets = config.reset_targets()?;
    let chain = config.chain_settings();
    let follows_chain = initial_publishers
        .iter()
        .any(PublisherDefinition::follows_chain);
    if follows_chain && chain.is_none() {
        return Err("enabled publishers need the root chain settings".into());
    }

    let verifier: Option<Arc<dyn ChainVerifier>> = build_chain_verifier(chain.as_ref())?;
    let config = Arc::new(config);
    let factory_config = config.clone();
    let build_publishers = move || factory_config.publishers();

    run_generation_supervised(
        config.management_listen,
        layout.listeners,
        devnet,
        targets,
        chain.filter(|_| follows_chain),
        build_publishers,
        verifier,
        shutdown,
    )
    .await
}

#[cfg(feature = "chain")]
fn build_chain_verifier(
    chain: Option<&pir_pipeline::ingestion::ChainSettings>,
) -> Result<Option<Arc<dyn ChainVerifier>>> {
    let Some(chain) = chain else {
        return Ok(None);
    };
    let client = pir_node_rpc::RpcClient::new(
        chain.rpc_url.clone(),
        match &chain.rpc_cookie {
            Some(path) => pir_node_rpc::Credentials::cached_cookie(path)?,
            None => pir_node_rpc::Credentials::None,
        },
        "pir-publisher-generation-verifier",
        pir_node_rpc::HttpPolicy::SHARED,
    )?;
    Ok(Some(Arc::new(RpcChainVerifier(client))))
}

#[cfg(not(feature = "chain"))]
fn build_chain_verifier(
    _chain: Option<&pir_pipeline::ingestion::ChainSettings>,
) -> Result<Option<Arc<dyn ChainVerifier>>> {
    Ok(None)
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn run_generation_supervised<F>(
    management_listen: SocketAddr,
    declared_listeners: std::collections::BTreeMap<SocketAddr, &'static str>,
    devnet: DevnetGenerationConfig,
    targets: Vec<ResetTarget>,
    chain: Option<pir_pipeline::ingestion::ChainSettings>,
    mut build_publishers: F,
    verifier: Option<Arc<dyn ChainVerifier>>,
    shutdown: Shutdown,
) -> Result<()>
where
    F: FnMut() -> Result<Vec<PublisherDefinition<axum::Router>>>,
{
    devnet.validate()?;
    let mut coordinator =
        GenerationCoordinator::open(devnet.state_dir.clone(), devnet.reset_height)?;
    let mut feed_client = GenerationFeedClient::new(devnet.clone())?;
    let gate = GenerationGate::closed_for_devnet("waiting for initial devnet generation");
    let internal_probe_token = random_attempt_id();

    let listeners = ReservedListeners::bind_all(&declared_listeners).await?;
    let mgmt_listener = listeners.take(management_listen)?;
    let gated_listeners = listeners.into_gated(gate.clone(), internal_probe_token.clone());

    let status = PublisherStatus::default();
    let mgmt = Management::new(status.clone(), gate.clone(), Some(internal_probe_token))?;
    let mgmt_routes = management::router_with_management(mgmt.clone())?;
    let mgmt_stop = Shutdown::default();
    let mgmt_stop_task = mgmt_stop.clone();
    let mut management_task: JoinHandle<std::io::Result<()>> = tokio::spawn(async move {
        axum::serve(mgmt_listener, mgmt_routes)
            .with_graceful_shutdown(async move { mgmt_stop_task.cancelled().await })
            .await
    });

    let mut auxiliary_tasks = Tasks::default();
    let chain_feed = match chain {
        Some(chain_cfg) => Some(follow(chain_cfg, &shutdown, &mut auxiliary_tasks)?),
        None => None,
    };

    let poll_interval = devnet.poll_interval();
    let readiness_interval = poll_interval.min(Duration::from_millis(250));
    let mut supervisor = ProductSupervisor::new(status.clone());
    let mut running_generation: Option<String> = None;
    let mut fatal: Option<&'static str> = None;

    loop {
        if shutdown.requested() {
            break;
        }

        // 1. Wait until we observe a verified devnet generation.
        let observation = match feed_client.check(verifier.as_deref()).await {
            Ok(obs) => obs,
            Err(err) => {
                gate.close(err.to_string());
                tracing::warn!(%err, "devnet generation check failed; serving gate closed");
                tokio::select! {
                    biased;
                    _ = shutdown.cancelled() => break,
                    _ = &mut management_task => { fatal = Some("management HTTP service stopped"); break; },
                    exit = supervisor.next_task_exit() => {
                        if let Err(msg) = exit {
                            fatal = Some(msg);
                            break;
                        }
                    }
                    _ = tokio::time::sleep(poll_interval) => {}
                }
                continue;
            }
        };

        // 2. On first boot or generation change, drain, reset/restore, and start products.
        if running_generation.as_deref() != Some(observation.generation.as_str()) {
            let target_gen = observation.generation.clone();
            if running_generation.is_some() {
                tracing::warn!(
                    previous = ?running_generation,
                    next = %target_gen,
                    "devnet generation changed; closing gate and resetting products"
                );
                gate.begin_reset(&target_gen, "devnet generation changed");
                gated_listeners.withdraw_all();
                supervisor.stop_and_join().await;
                feed_client.clear_verified();
            }

            let action = coordinator.startup_action(&target_gen, &targets)?;
            match action {
                StartupAction::ResetRequired { reason } => {
                    tracing::info!(generation = %target_gen, %reason, "executing devnet generation reset");
                    gate.begin_reset(&target_gen, reason);
                    let hashes = prefetch_snapshot_hashes(
                        devnet.snapshot_dir.as_deref(),
                        &targets,
                        devnet.reset_height,
                        verifier.as_deref(),
                    )
                    .await;
                    let report = coordinator.apply_reset(
                        &target_gen,
                        &targets,
                        devnet.snapshot_dir.as_deref(),
                        |height, expected_hash| {
                            Ok(hashes
                                .get(&height)
                                .is_some_and(|actual| actual.eq_ignore_ascii_case(expected_hash)))
                        },
                    )?;
                    tracing::info!(
                        generation = %report.generation,
                        attempt_id = %report.attempt_id,
                        actions = ?report.actions,
                        "devnet generation reset finished; starting rebuild"
                    );
                }
                StartupAction::InitializeFresh => {
                    coordinator.initialize_fresh(&target_gen)?;
                }
                StartupAction::ResumeRebuild => {
                    tracing::info!(
                        generation = %target_gen,
                        "resuming interrupted devnet generation rebuild in place"
                    );
                }
                StartupAction::ResumeActive => {
                    tracing::info!(
                        generation = %target_gen,
                        "restarting on active devnet generation; waiting for readiness before opening gate"
                    );
                }
            }

            gate.begin_rebuild(
                &target_gen,
                coordinator.state().restored_snapshots.clone(),
                "rebuilding products for devnet generation",
            );

            let publishers = build_publishers()?;
            products::start_configured_gated(
                publishers,
                &gated_listeners,
                chain_feed.clone(),
                &mut supervisor,
            );
            running_generation = Some(target_gen);
        }

        // 3. When products are rebuilding, open the gate only after every product
        // passes readiness AND a fresh generation recheck confirms no reset raced us.
        if !gate.is_open() {
            if let Some(current_gen) = running_generation.as_deref() {
                if mgmt.products_ready().await {
                    match feed_client.check(verifier.as_deref()).await {
                        Ok(recheck) if recheck.generation == current_gen => {
                            coordinator.mark_active(current_gen)?;
                            gate.open(current_gen, coordinator.state().restored_snapshots.clone());
                            tracing::info!(
                                generation = %current_gen,
                                "devnet generation active; serving gate open"
                            );
                        }
                        Ok(changed) => {
                            tracing::warn!(
                                expected = %current_gen,
                                observed = %changed.generation,
                                "devnet generation changed during rebuild readiness check"
                            );
                            continue;
                        }
                        Err(err) => {
                            gate.close(err.to_string());
                        }
                    }
                }
            }
        }

        let sleep_for = if gate.is_open() {
            poll_interval
        } else {
            readiness_interval
        };
        tokio::select! {
            biased;
            _ = shutdown.cancelled() => break,
            _ = &mut management_task => { fatal = Some("management HTTP service stopped"); break; },
            exit = supervisor.next_task_exit() => {
                if let Err(msg) = exit {
                    fatal = Some(msg);
                    break;
                }
            }
            _ = tokio::time::sleep(sleep_for) => {}
        }
    }

    gate.close("shutting down");
    gated_listeners.withdraw_all();
    supervisor.stop_and_join().await;
    gated_listeners.shutdown_all().await;
    mgmt_stop.request();
    let _ = management_task.await;
    shutdown.request();

    match fatal {
        Some(error) => Err(error.into()),
        None => Ok(()),
    }
}

/// Collects all candidate snapshot heights `<= reset_height` across `targets`
/// and queries the chain verifier once per unique height so `apply_reset` stays
/// purely synchronous and deterministic.
async fn prefetch_snapshot_hashes(
    snapshot_root: Option<&Path>,
    targets: &[ResetTarget],
    reset_height: u64,
    verifier: Option<&dyn ChainVerifier>,
) -> HashMap<u64, String> {
    let mut hashes = HashMap::new();
    let (Some(root), Some(verifier)) = (snapshot_root, verifier) else {
        return hashes;
    };
    let mut heights = BTreeSet::new();
    for target in targets {
        let Some(product) = target.snapshot_product.as_deref() else {
            continue;
        };
        let Ok(entries) = std::fs::read_dir(root.join(product)) else {
            continue;
        };
        for entry in entries.flatten() {
            let Ok(bytes) = std::fs::read(entry.path().join(SNAPSHOT_MANIFEST_FILE)) else {
                continue;
            };
            if let Ok(manifest) = serde_json::from_slice::<SnapshotManifest>(&bytes) {
                if manifest.height <= reset_height {
                    heights.insert(manifest.height);
                }
            }
        }
    }
    for height in heights {
        if let Ok(hash) = verifier.block_hash_display(height).await {
            hashes.insert(height, hash);
        }
    }
    hashes
}

#[cfg(test)]
mod tests;
