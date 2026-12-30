//! Devnet generation-ID supervision loop for `pir-query-server`.
//!
//! Keeps `management_listen` and `public_listen` bound for the lifetime of the
//! process, immediately closes the shared [`GenerationGate`] and withdraws all
//! wallet [`Slot`]s (`HTTP 503`, zero stale answers) on any generation change
//! or feed outage past grace, stops and joins all product tasks, atomically
//! wipes query-server derived state directories, verifies publisher discovery,
//! and restarts every enabled product cleanly.

use crate::{
    config::Config,
    host::{discover, public_mounts, Management},
    public::{Mount, Slot},
    readiness::Readiness,
    Result,
};
use axum::{extract::State, http::StatusCode, routing::get, Json, Router};
use pir_pipeline::service::Shutdown;
use pir_sync_manager::devnet_generation::{
    DevnetGenerationConfig, GenerationCoordinator, GenerationFeedClient, GenerationGate,
    ResetTarget, StartupAction,
};
use std::{
    collections::{BTreeMap, HashMap},
    future::Future,
    net::SocketAddr,
    pin::Pin,
    sync::Arc,
    time::Duration,
};
use tokio::{
    net::TcpListener,
    task::{Id, JoinSet},
};

type ProductFuture = Pin<Box<dyn Future<Output = Result<()>> + Send + 'static>>;
type SpawnedProduct = (&'static str, ProductFuture, Shutdown);

/// Runs `pir-query-server` under devnet generation-ID supervision.
pub(crate) async fn run_with_devnet_generation(
    config: Config,
    devnet: DevnetGenerationConfig,
    shutdown: Shutdown,
) -> Result<()> {
    let layout = config.validate()?;
    let targets = config.reset_targets(&layout);
    let mounts = public_mounts(&layout.public);
    let products = layout.products.clone();
    let management_listen = config.management_listen;
    let public_listen = config.public_listen;
    let product_listeners: Vec<SocketAddr> = layout
        .listeners
        .iter()
        .filter(|(_, owner)| **owner != "management" && **owner != "public")
        .map(|(addr, _)| *addr)
        .collect();
    let config = Arc::new(config);
    let cfg_spawn = config.clone();
    let cfg_discover = config.clone();

    run_query_generation_supervised(
        management_listen,
        public_listen,
        products,
        mounts,
        devnet,
        targets,
        move || {
            let cfg = cfg_discover.clone();
            Box::pin(async move {
                discover(&cfg).await?;
                Ok(())
            })
        },
        move |slots, readiness| {
            let cfg = cfg_spawn.clone();
            let addrs = product_listeners.clone();
            Box::pin(
                async move { spawn_configured_products(&cfg, &addrs, &slots, &readiness).await },
            )
        },
        shutdown,
    )
    .await
}

async fn spawn_configured_products(
    config: &Config,
    product_addrs: &[SocketAddr],
    slots: &BTreeMap<&'static str, Slot>,
    readiness: &BTreeMap<&'static str, Readiness>,
) -> Result<Vec<SpawnedProduct>> {
    let mut bound = BTreeMap::new();
    for addr in product_addrs {
        bound.insert(*addr, TcpListener::bind(addr).await?);
    }
    #[allow(unused_mut)]
    let mut spawned: Vec<SpawnedProduct> = Vec::new();
    #[allow(unused_variables)]
    let _ = (&config, &mut bound, slots, readiness);

    #[cfg(feature = "enhance")]
    if let Some(role) = crate::config::active(&config.enhance)? {
        let role = role.clone();
        let listeners = role
            .listens()
            .into_iter()
            .map(|addr| {
                bound
                    .remove(&addr)
                    .ok_or_else(|| "listener was not reserved".into())
            })
            .collect::<Result<Vec<_>>>()?;
        let stop = Shutdown::default();
        let local = stop.clone();
        let slot = slots.get("enhance").cloned();
        let ready = readiness["enhance"].clone();
        spawned.push((
            "enhance",
            Box::pin(crate::enhance::service::run_serving(
                role,
                listeners,
                slot,
                ready,
                async move { local.cancelled().await },
            )),
            stop,
        ));
    }
    #[cfg(feature = "status")]
    if let Some(role) = crate::config::active(&config.status)? {
        let role = role.clone();
        let listen = bound
            .remove(&role.listen)
            .ok_or("listener was not reserved")?;
        let stop = Shutdown::default();
        let slot = slots.get("status").cloned();
        let ready = readiness["status"].clone();
        spawned.push((
            "status",
            Box::pin(crate::status::serve_role_on(
                role,
                listen,
                slot,
                ready,
                stop.clone(),
            )),
            stop,
        ));
    }
    #[cfg(feature = "transparent-history")]
    if let Some(worker) = crate::config::active(&config.transparent_history)? {
        let worker = worker.clone();
        let listen = bound
            .remove(&worker.listen)
            .ok_or("listener was not reserved")?;
        let stop = Shutdown::default();
        let slot = slots.get("transparent_history").cloned();
        let ready = readiness["transparent_history"].clone();
        spawned.push((
            "transparent_history",
            Box::pin(crate::transparent::history::process::run_with(
                worker,
                Some(listen),
                slot,
                ready,
                stop.clone(),
            )),
            stop,
        ));
    }
    #[cfg(feature = "transparent-detail")]
    if let Some(worker) = crate::config::active(&config.transaction_details)? {
        let worker = worker.clone();
        let listen = bound
            .remove(&worker.listen)
            .ok_or("listener was not reserved")?;
        let stop = Shutdown::default();
        let slot = slots.get("transaction_details").cloned();
        let ready = readiness["transaction_details"].clone();
        spawned.push((
            "transaction_details",
            Box::pin(crate::transparent::tx_detail::process::run_with(
                worker,
                Some(listen),
                slot,
                ready,
                stop.clone(),
            )),
            stop,
        ));
    }
    #[cfg(feature = "receiver")]
    if let Some(role) = crate::config::active(&config.receiver)? {
        let role = role.clone();
        let stop = Shutdown::default();
        let slot = slots["receiver"].clone();
        let operator = Slot::default();
        let ready = readiness["receiver"].clone();
        spawned.push((
            "receiver",
            Box::pin(crate::receiver::run(
                role,
                slot,
                operator,
                ready,
                stop.clone(),
            )),
            stop,
        ));
    }
    #[cfg(feature = "recovery-witness")]
    if let Some(role) = crate::config::active(&config.recovery_witness)? {
        let role = role.clone();
        let stop = Shutdown::default();
        let slot = slots["recovery_witness"].clone();
        let operator = Slot::default();
        let ready = readiness["recovery_witness"].clone();
        spawned.push((
            "recovery_witness",
            Box::pin(crate::recovery_witness::run(
                role,
                slot,
                operator,
                ready,
                stop.clone(),
            )),
            stop,
        ));
    }
    #[cfg(feature = "ironwood")]
    if let Some(role) = crate::config::active(&config.ironwood)? {
        let role = role.clone();
        let stop = Shutdown::default();
        let slot = slots["ironwood"].clone();
        let ready = readiness["ironwood"].clone();
        spawned.push((
            "ironwood",
            Box::pin(crate::ironwood::run(role, slot, ready, stop.clone())),
            stop,
        ));
    }

    Ok(spawned)
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn run_query_generation_supervised<D, S>(
    management_listen: SocketAddr,
    public_listen: Option<SocketAddr>,
    products: Vec<&'static str>,
    mounts: Vec<Mount>,
    devnet: DevnetGenerationConfig,
    targets: Vec<ResetTarget>,
    mut check_discovery: D,
    mut spawn_products: S,
    shutdown: Shutdown,
) -> Result<()>
where
    D: FnMut() -> Pin<Box<dyn Future<Output = Result<()>> + Send>>,
    S: FnMut(
        BTreeMap<&'static str, Slot>,
        BTreeMap<&'static str, Readiness>,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<SpawnedProduct>>> + Send>>,
{
    devnet.validate()?;
    let mut coordinator =
        GenerationCoordinator::open(devnet.state_dir.clone(), devnet.reset_height)?;
    let mut feed_client = GenerationFeedClient::new(devnet.clone())?;
    let gate = GenerationGate::closed_for_devnet("waiting for initial devnet generation");

    let readiness_map: BTreeMap<&'static str, Readiness> = products
        .iter()
        .map(|name| (*name, Readiness::default()))
        .collect();
    let management = Management {
        phases: Arc::default(),
        readiness: Arc::new(readiness_map.clone()),
        gate: gate.clone(),
    };
    for name in &products {
        management.phases.lock().unwrap().insert(*name, "starting");
    }

    let mgmt_listener = TcpListener::bind(management_listen).await?;
    let mgmt_routes = Router::new()
        .route(
            "/health",
            get(|State(s): State<Management>| async move { Json(s.snapshot().await.1) }),
        )
        .route(
            "/ready",
            get(|State(s): State<Management>| async move {
                let (ready, report) = s.snapshot().await;
                (
                    if ready {
                        StatusCode::OK
                    } else {
                        StatusCode::SERVICE_UNAVAILABLE
                    },
                    Json(report),
                )
            }),
        )
        .with_state(management.clone());
    let mgmt_stop = Shutdown::default();
    let mgmt_stop_task = mgmt_stop.clone();
    let mut management_task = tokio::spawn(async move {
        axum::serve(mgmt_listener, mgmt_routes)
            .with_graceful_shutdown(async move { mgmt_stop_task.cancelled().await })
            .await
    });

    let mut slots: BTreeMap<&'static str, Slot> = BTreeMap::new();
    for mount in &mounts {
        slots.insert(mount.product, mount.slot.clone());
    }
    let public_stop = Shutdown::default();
    let mut public_task = match public_listen {
        Some(addr) => {
            let listener = TcpListener::bind(addr).await?;
            let app = crate::public::router_with_gate(&mounts, gate.clone())?
                .into_make_service_with_connect_info::<SocketAddr>();
            let stop = public_stop.clone();
            Some(tokio::spawn(async move {
                axum::serve(listener, app)
                    .with_graceful_shutdown(async move { stop.cancelled().await })
                    .await
            }))
        }
        None => None,
    };

    let poll_interval = devnet.poll_interval();
    let readiness_interval = poll_interval.min(Duration::from_millis(250));
    let mut group: JoinSet<(&'static str, Result<()>)> = JoinSet::new();
    let mut owners: HashMap<Id, (&'static str, Shutdown)> = HashMap::new();
    let mut running_generation: Option<String> = None;
    let mut fatal: Option<Box<dyn std::error::Error + Send + Sync>> = None;

    loop {
        if shutdown.requested() {
            break;
        }

        let observation = match feed_client.check(None).await {
            Ok(obs) => obs,
            Err(err) => {
                gate.close(err.to_string());
                tracing::warn!(%err, "query-server devnet generation check failed; serving gate closed");
                tokio::select! {
                    biased;
                    _ = shutdown.cancelled() => break,
                    _ = &mut management_task => { fatal = Some("management HTTP service stopped".into()); break; },
                    _ = async { public_task.as_mut().unwrap().await }, if public_task.is_some() => {
                        public_task = None;
                        fatal = Some("public wallet HTTP service stopped".into());
                        break;
                    }
                    _ = tokio::time::sleep(poll_interval) => {}
                }
                continue;
            }
        };

        if running_generation.as_deref() != Some(observation.generation.as_str()) {
            let target_gen = observation.generation.clone();
            if running_generation.is_some() {
                tracing::warn!(
                    previous = ?running_generation,
                    next = %target_gen,
                    "query-server detected devnet generation change; withdrawing slots and resetting"
                );
                gate.begin_reset(&target_gen, "devnet generation changed");
                stop_products(&management, &slots, &mut owners, &mut group).await;
                feed_client.clear_verified();
            }

            let action = coordinator.startup_action(&target_gen, &targets)?;
            match action {
                StartupAction::ResetRequired { reason } => {
                    tracing::info!(generation = %target_gen, %reason, "resetting query-server derived state");
                    gate.begin_reset(&target_gen, reason);
                    let report =
                        coordinator.apply_reset(&target_gen, &targets, None, |_, _| Ok(false))?;
                    tracing::info!(
                        generation = %report.generation,
                        attempt_id = %report.attempt_id,
                        actions = ?report.actions,
                        "query-server state reset complete"
                    );
                }
                StartupAction::InitializeFresh => {
                    coordinator.initialize_fresh(&target_gen)?;
                }
                StartupAction::ResumeRebuild => {
                    tracing::info!(
                        generation = %target_gen,
                        "resuming interrupted query-server rebuild in place"
                    );
                }
                StartupAction::ResumeActive => {
                    tracing::info!(
                        generation = %target_gen,
                        "restarting query-server on active devnet generation"
                    );
                }
            }

            gate.begin_rebuild(
                &target_gen,
                coordinator.state().restored_snapshots.clone(),
                "waiting for publisher discovery and product sync",
            );

            // Wait for publisher discovery before spawning products.
            if let Err(err) = check_discovery().await {
                if pir_sync_manager::is_incompatible(err.as_ref()) {
                    fatal = Some(err);
                    break;
                }
                tracing::warn!(%err, generation = %target_gen, "publisher discovery not ready yet; retrying");
                tokio::select! {
                    biased;
                    _ = shutdown.cancelled() => break,
                    _ = tokio::time::sleep(readiness_interval) => {}
                }
                continue;
            }

            for r in readiness_map.values() {
                r.clear();
            }
            for slot in slots.values() {
                slot.reset_starting();
            }

            let spawned = spawn_products(slots.clone(), readiness_map.clone()).await?;
            for (name, fut, stop) in spawned {
                management.phases.lock().unwrap().insert(name, "running");
                let id = group.spawn(async move { (name, fut.await) }).id();
                owners.insert(id, (name, stop));
            }
            running_generation = Some(target_gen);
        }

        if !gate.is_open() {
            if let Some(current_gen) = running_generation.as_deref() {
                if management.products_ready().await {
                    match feed_client.check(None).await {
                        Ok(recheck) if recheck.generation == current_gen => {
                            coordinator.mark_active(current_gen)?;
                            gate.open(current_gen, coordinator.state().restored_snapshots.clone());
                            tracing::info!(
                                generation = %current_gen,
                                "query-server devnet generation active; public wallet gate open"
                            );
                        }
                        Ok(_) => continue,
                        Err(err) => gate.close(err.to_string()),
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
            _ = &mut management_task => { fatal = Some("management HTTP service stopped".into()); break; },
            _ = async { public_task.as_mut().unwrap().await }, if public_task.is_some() => {
                public_task = None;
                fatal = Some("public wallet HTTP service stopped".into());
                break;
            }
            result = group.join_next_with_id(), if !group.is_empty() => {
                match result.unwrap() {
                    Ok((id, (name, res))) => {
                        let (_, stop) = owners.remove(&id).unwrap();
                        stop.request();
                        if let Some(slot) = slots.get(name) {
                            slot.withdraw();
                        }
                        management.phases.lock().unwrap().insert(name, "failed");
                        match res {
                            Err(error) if pir_sync_manager::is_incompatible(error.as_ref()) => {
                                fatal = Some(error);
                                break;
                            }
                            Err(error) => {
                                tracing::error!(product = name, %error, "query-server product stopped");
                            }
                            Ok(()) => {}
                        }
                    }
                    Err(_) => {
                        fatal = Some("query server task panicked; stopping all owners safely".into());
                        break;
                    }
                }
            }
            _ = tokio::time::sleep(sleep_for) => {}
        }
    }

    gate.close("shutting down");
    stop_products(&management, &slots, &mut owners, &mut group).await;
    if let Some(mut task) = public_task {
        public_stop.request();
        if tokio::time::timeout(Duration::from_secs(10), &mut task)
            .await
            .is_err()
        {
            task.abort();
            let _ = task.await;
        }
    }
    mgmt_stop.request();
    if !management_task.is_finished() {
        management_task.abort();
        let _ = management_task.await;
    }
    shutdown.request();
    match fatal {
        Some(err) => Err(err),
        None => Ok(()),
    }
}

async fn stop_products(
    management: &Management,
    slots: &BTreeMap<&'static str, Slot>,
    owners: &mut HashMap<Id, (&'static str, Shutdown)>,
    group: &mut JoinSet<(&'static str, Result<()>)>,
) {
    for phase in management.phases.lock().unwrap().values_mut() {
        if *phase == "running" {
            *phase = "resetting";
        }
    }
    for slot in slots.values() {
        slot.withdraw();
    }
    for (_, stop) in owners.values() {
        stop.request();
    }
    while let Some(res) = group.join_next().await {
        if let Ok((name, _)) = res {
            management.phases.lock().unwrap().insert(name, "stopped");
        }
    }
    owners.clear();
}

#[cfg(test)]
mod tests;
