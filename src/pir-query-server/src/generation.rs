//! Devnet generation-ID supervision loop for `pir-query-server`.

use crate::{
    config::Config,
    host::{
        discover, management_router, public_mounts, spawn_configured_products, Management,
        OperatorSlots,
    },
    public::{Mount, Slot},
    readiness::Readiness,
    Result,
};
use axum::Router;
use pir_pipeline::service::Shutdown;
use pir_sync_manager::devnet_generation::{
    reconcile_generation, try_open_gate, DevnetGenerationConfig, GateRecheck,
    GenerationCoordinator, GenerationFeedClient, GenerationGate, ResetTarget,
};
use std::{
    collections::{BTreeMap, HashMap},
    future::Future,
    net::SocketAddr,
    pin::Pin,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    net::TcpListener,
    task::{Id, JoinSet},
};

/// Runs `pir-query-server` under devnet generation-ID supervision.
pub(crate) async fn run_with_devnet_generation(
    config: Config,
    devnet: DevnetGenerationConfig,
    shutdown: Shutdown,
) -> Result<()> {
    let layout = config.validate()?;
    let targets = config.reset_targets(&layout);
    let mounts = public_mounts(&layout.public);
    let product_addrs: Vec<SocketAddr> = layout
        .listeners
        .iter()
        .filter(|(_, owner)| **owner != "management" && **owner != "public")
        .map(|(addr, _)| *addr)
        .collect();
    let config = Arc::new(config);
    let operators = OperatorSlots::default();
    let (cfg_mgmt, ops_mgmt) = (config.clone(), operators.clone());
    let cfg_disc = config.clone();
    let (cfg_spawn, ops_spawn) = (config.clone(), operators.clone());

    run_query_generation_supervised(
        config.management_listen,
        config.public_listen,
        product_addrs,
        layout.products,
        mounts,
        operators,
        devnet,
        targets,
        move |state| management_router(&cfg_mgmt, state, &ops_mgmt),
        move || {
            let cfg = cfg_disc.clone();
            Box::pin(async move { discover(&cfg).await })
        },
        move |listeners, slots, state, group, owners| {
            spawn_configured_products(
                &cfg_spawn, listeners, slots, &ops_spawn, state, group, owners,
            )
        },
        shutdown,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn run_query_generation_supervised<M, D, S>(
    management_listen: SocketAddr,
    public_listen: Option<SocketAddr>,
    product_addrs: Vec<SocketAddr>,
    products: Vec<&'static str>,
    mounts: Vec<Mount>,
    operators: OperatorSlots,
    devnet: DevnetGenerationConfig,
    targets: Vec<ResetTarget>,
    build_mgmt: M,
    mut check_discovery: D,
    mut spawn_products: S,
    shutdown: Shutdown,
) -> Result<()>
where
    M: FnOnce(Management) -> Result<Router>,
    D: FnMut() -> Pin<Box<dyn Future<Output = Result<()>> + Send>>,
    S: FnMut(
        &Mutex<BTreeMap<SocketAddr, TcpListener>>,
        &BTreeMap<&'static str, Slot>,
        &Management,
        &mut JoinSet<(&'static str, Result<()>)>,
        &mut HashMap<Id, (&'static str, Shutdown)>,
    ) -> Result<()>,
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
    let mgmt_routes = build_mgmt(management.clone())?;
    let mgmt_stop = Shutdown::default();
    let mgmt_stop_task = mgmt_stop.clone();
    let mut management_task = tokio::spawn(async move {
        axum::serve(mgmt_listener, mgmt_routes)
            .with_graceful_shutdown(async move { mgmt_stop_task.cancelled().await })
            .await
    });

    let slots: BTreeMap<&'static str, Slot> =
        mounts.iter().map(|m| (m.product, m.slot.clone())).collect();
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
                if let Some(err) = wait_tick(
                    &shutdown,
                    &mut management_task,
                    &mut public_task,
                    &management,
                    &slots,
                    &mut owners,
                    &mut group,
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
                    "query-server detected devnet generation change; withdrawing slots and resetting"
                );
                gate.begin_reset(&target_gen, "devnet generation changed");
                stop_products(&management, &slots, &operators, &mut owners, &mut group).await;
                feed_client.clear_verified();
            }

            if let Some(restored) = reconcile_generation(
                &mut coordinator,
                &gate,
                &target_gen,
                &targets,
                None,
                None,
                "waiting for publisher discovery and product sync",
            )
            .await?
            {
                tracing::info!(
                    generation = %target_gen,
                    ?restored,
                    "query-server state reset complete"
                );
            }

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
            operators.reset_starting();

            let mut bound = BTreeMap::new();
            for addr in &product_addrs {
                bound.insert(*addr, TcpListener::bind(addr).await?);
            }
            spawn_products(
                &Mutex::new(bound),
                &slots,
                &management,
                &mut group,
                &mut owners,
            )?;
            running_generation = Some(target_gen);
        }

        if !gate.is_open() {
            if let Some(current_gen) = running_generation.as_deref() {
                let ready = management.products_ready().await;
                match try_open_gate(
                    &mut coordinator,
                    &mut feed_client,
                    &gate,
                    current_gen,
                    ready,
                    None,
                    "waiting for products to finish syncing",
                )
                .await?
                {
                    GateRecheck::Opened => {
                        tracing::info!(
                            generation = %current_gen,
                            "query-server devnet generation active; public wallet gate open"
                        );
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
        if let Some(err) = wait_tick(
            &shutdown,
            &mut management_task,
            &mut public_task,
            &management,
            &slots,
            &mut owners,
            &mut group,
            sleep_for,
        )
        .await
        {
            fatal = Some(err);
            break;
        }
    }

    gate.close("shutting down");
    stop_products(&management, &slots, &operators, &mut owners, &mut group).await;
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

#[allow(clippy::too_many_arguments)]
async fn wait_tick(
    shutdown: &Shutdown,
    management_task: &mut tokio::task::JoinHandle<std::io::Result<()>>,
    public_task: &mut Option<tokio::task::JoinHandle<std::io::Result<()>>>,
    management: &Management,
    slots: &BTreeMap<&'static str, Slot>,
    owners: &mut HashMap<Id, (&'static str, Shutdown)>,
    group: &mut JoinSet<(&'static str, Result<()>)>,
    sleep_for: Duration,
) -> Option<Box<dyn std::error::Error + Send + Sync>> {
    tokio::select! {
        biased;
        _ = shutdown.cancelled() => None,
        _ = management_task => Some("management HTTP service stopped".into()),
        _ = async { public_task.as_mut().unwrap().await }, if public_task.is_some() => {
            *public_task = None;
            Some("public wallet HTTP service stopped".into())
        }
        result = group.join_next_with_id(), if !group.is_empty() => match result.unwrap() {
            Ok((id, (name, res))) => {
                let (_, stop) = owners.remove(&id).unwrap();
                stop.request();
                if let Some(slot) = slots.get(name) {
                    slot.withdraw();
                }
                management.phases.lock().unwrap().insert(name, "failed");
                match res {
                    Err(err) if pir_sync_manager::is_incompatible(err.as_ref()) => Some(err),
                    Err(err) => {
                        tracing::error!(product = name, %err, "query-server product stopped");
                        None
                    }
                    Ok(()) => None,
                }
            }
            Err(_) => Some("query server task panicked; stopping all owners safely".into()),
        },
        _ = tokio::time::sleep(sleep_for) => None,
    }
}

async fn stop_products(
    management: &Management,
    slots: &BTreeMap<&'static str, Slot>,
    operators: &OperatorSlots,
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
    operators.withdraw();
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
