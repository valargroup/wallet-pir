//! Devnet generation-ID supervision loop for `pir-publisher`.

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
use pir_publication::devnet_generation::{random_attempt_id, GenerationCoordinator, ResetTarget};
use pir_sync_manager::devnet_generation::{
    reconcile_generation, try_open_gate, ChainVerifier, DevnetGenerationConfig, GateRecheck,
    GenerationFeedClient, GenerationGate,
};
use std::{net::SocketAddr, sync::Arc, time::Duration};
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

    let verifier = build_chain_verifier(chain.as_ref())?;
    let config = Arc::new(config);
    let factory = config.clone();
    run_generation_supervised(
        config.management_listen,
        layout.listeners,
        devnet,
        targets,
        chain.filter(|_| follows_chain),
        move || factory.publishers(),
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
    let probe_token = random_attempt_id();

    let listeners = ReservedListeners::bind_all(&declared_listeners).await?;
    let mgmt_listener = listeners.take(management_listen)?;
    let gated_listeners = listeners.into_gated(gate.clone(), probe_token.clone());

    let status = PublisherStatus::default();
    let mgmt = Management::new(status.clone(), gate.clone(), Some(probe_token))?;
    let mgmt_routes = management::router_with_management(mgmt.clone())?;
    let mgmt_stop = Shutdown::default();
    let mgmt_stop_task = mgmt_stop.clone();
    let mut management_task: JoinHandle<std::io::Result<()>> = tokio::spawn(async move {
        axum::serve(mgmt_listener, mgmt_routes)
            .with_graceful_shutdown(async move { mgmt_stop_task.cancelled().await })
            .await
    });

    let mut auxiliary_tasks = Tasks::default();
    let chain_feed = chain
        .map(|cfg| follow(cfg, &shutdown, &mut auxiliary_tasks))
        .transpose()?;

    let poll_interval = devnet.poll_interval();
    let readiness_interval = poll_interval.min(Duration::from_millis(250));
    let mut supervisor = ProductSupervisor::new(status);
    let mut running_generation: Option<String> = None;
    let mut fatal: Option<&'static str> = None;

    loop {
        if shutdown.requested() {
            break;
        }

        let observation = match feed_client.check(verifier.as_deref()).await {
            Ok(obs) => obs,
            Err(err) => {
                gate.close(err.to_string());
                tracing::warn!(%err, "devnet generation check failed; serving gate closed");
                if let Some(err) = wait_tick(
                    &shutdown,
                    &mut management_task,
                    &mut supervisor,
                    poll_interval,
                )
                .await
                {
                    fatal = Some(err);
                    break;
                }
                continue;
            }
        };

        if running_generation.as_deref() != Some(observation.generation.as_str()) {
            let target_gen = observation.generation;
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

            let saved_detail_layout = load_detail_display_root(&targets);
            if let Some(restored) = reconcile_generation(
                &mut coordinator,
                &gate,
                &target_gen,
                &targets,
                devnet.snapshot_dir.as_deref(),
                verifier.as_deref(),
                "rebuilding products for devnet generation",
            )
            .await?
            {
                tracing::info!(
                    generation = %target_gen,
                    ?restored,
                    "devnet generation reset finished; starting rebuild"
                );
            }
            bootstrap_detail_root_if_missing(&targets, saved_detail_layout.as_ref()).await?;

            products::start_configured_gated(
                build_publishers()?,
                &gated_listeners,
                chain_feed.clone(),
                &mut supervisor,
            );
            running_generation = Some(target_gen);
        }

        if !gate.is_open() {
            if let Some(current_gen) = running_generation.as_deref() {
                let ready = mgmt.products_ready().await;
                match try_open_gate(
                    &mut coordinator,
                    &mut feed_client,
                    &gate,
                    current_gen,
                    ready,
                    verifier.as_deref(),
                    "waiting for products to become ready",
                )
                .await?
                {
                    GateRecheck::Opened => {
                        tracing::info!(generation = %current_gen, "devnet generation active; serving gate open");
                    }
                    GateRecheck::GenerationChanged => continue,
                    GateRecheck::StillWaiting => {}
                }
            }
        }

        let sleep_for = if gate.is_open() {
            poll_interval
        } else {
            readiness_interval
        };
        if let Some(err) =
            wait_tick(&shutdown, &mut management_task, &mut supervisor, sleep_for).await
        {
            fatal = Some(err);
            break;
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

async fn wait_tick(
    shutdown: &Shutdown,
    management_task: &mut JoinHandle<std::io::Result<()>>,
    supervisor: &mut ProductSupervisor,
    sleep_for: Duration,
) -> Option<&'static str> {
    tokio::select! {
        biased;
        _ = shutdown.cancelled() => None,
        _ = management_task => Some("management HTTP service stopped"),
        exit = supervisor.next_task_exit() => exit.err(),
        _ = tokio::time::sleep(sleep_for) => None,
    }
}

#[cfg(feature = "transparent-detail")]
fn load_detail_display_root(
    targets: &[ResetTarget],
) -> Option<transparent_publisher::tx_detail::publisher::DisplayRoot> {
    let root = targets
        .iter()
        .find(|t| t.product == "transaction_details")?
        .extra_wipe_dirs
        .first()?;
    transparent_publisher::tx_detail::publisher::DisplayRoot::load(root).ok()
}

#[cfg(not(feature = "transparent-detail"))]
fn load_detail_display_root(_targets: &[ResetTarget]) -> Option<()> {
    None
}

#[cfg(feature = "transparent-detail")]
async fn bootstrap_detail_root_if_missing(
    targets: &[ResetTarget],
    saved_layout: Option<&transparent_publisher::tx_detail::publisher::DisplayRoot>,
) -> Result<()> {
    let Some(target) = targets.iter().find(|t| t.product == "transaction_details") else {
        return Ok(());
    };
    let Some(root) = target.extra_wipe_dirs.first() else {
        return Ok(());
    };
    if transparent_publisher::storage::layout::require(root, "transaction_details").is_ok() {
        return Ok(());
    }
    let Some(through) = transparent_publisher::commands::journal::check(&target.state_dir, true)
        .ok()
        .and_then(|v| v["covered_through"].as_u64())
    else {
        return Ok(());
    };
    if root.exists() {
        std::fs::remove_dir_all(root)?;
    }
    let mut args: Vec<std::ffi::OsString> = vec![
        "detail".into(),
        "bootstrap".into(),
        "--root".into(),
        root.as_os_str().to_owned(),
        "--journal".into(),
        target.state_dir.as_os_str().to_owned(),
        "--through".into(),
        through.to_string().into(),
    ];
    if let Some(l) = saved_layout {
        for (flag, val) in [
            ("--start", l.start_height.to_string()),
            ("--geometry", l.geometry.clone()),
            ("--n-archive", l.seal.n_archive.to_string()),
            ("--n-recent", l.seal.n_recent.to_string()),
            ("--archive-target", l.seal.archive_target.to_string()),
            ("--recent-window", l.seal.recent_window.to_string()),
            ("--reorg-margin", l.seal.reorg_margin.to_string()),
            ("--max-archive-shards", l.max_archive_shards.to_string()),
        ] {
            args.push(flag.into());
            args.push(val.into());
        }
    } else {
        args.extend(["--start", "1", "--reorg-margin", "100"].map(Into::into));
    }
    transparent_publisher::commands::detail::run(args).await?;
    tracing::info!(
        root = %root.display(),
        through,
        "bootstrapped transaction_details root from restored journal"
    );
    Ok(())
}

#[cfg(not(feature = "transparent-detail"))]
async fn bootstrap_detail_root_if_missing(
    _targets: &[ResetTarget],
    _saved_layout: Option<&()>,
) -> Result<()> {
    Ok(())
}

#[cfg(test)]
mod tests;
