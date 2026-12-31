//! The host reserves sockets; products supply routers and cooperative shutdown.
use axum::{
    extract::Request,
    http::StatusCode,
    response::{IntoResponse, Response},
    Router,
};
use pir_pipeline::service::{Http, Shutdown};
use pir_sync_manager::devnet_generation::GenerationGate;
use std::{
    collections::BTreeMap,
    io,
    net::SocketAddr,
    sync::{Arc, Mutex},
};
use tokio::{net::TcpListener, sync::watch, task::JoinHandle};
use tower::ServiceExt;

/// Internal header allowing the host's management readiness prober to check
/// product readiness while external traffic is gated with HTTP 503.
pub(super) const INTERNAL_PROBE_HEADER: &str = "x-pir-internal-probe";

#[derive(Clone)]
pub(super) struct ReservedListeners(Arc<Mutex<BTreeMap<SocketAddr, TcpListener>>>);

impl ReservedListeners {
    /// Bind every declaration before any service starts. An error drops all
    /// reservations already made and identifies the failed owner and address.
    pub(super) async fn bind_all(
        declarations: &BTreeMap<SocketAddr, &'static str>,
    ) -> io::Result<Self> {
        let mut listeners = BTreeMap::new();
        for (address, owner) in declarations {
            let listener = TcpListener::bind(address).await.map_err(|source| {
                io::Error::new(
                    source.kind(),
                    ListenerBindError {
                        owner,
                        address: *address,
                        source,
                    },
                )
            })?;
            listeners.insert(*address, listener);
        }
        Ok(Self(Arc::new(Mutex::new(listeners))))
    }

    /// Each socket can be taken only once. The product stop request drains its
    /// HTTP service without changing the product's router or admission policy.
    pub(super) fn http_adapter(&self, shutdown: Shutdown) -> Http<Router> {
        let listeners = self.clone();
        Http::new(move |address, router| {
            let listener = listeners.0.lock().unwrap().remove(&address);
            let shutdown = shutdown.clone();
            async move {
                let listener = listener.ok_or_else(|| {
                    io::Error::other(format!(
                        "listener {address} was not reserved or is already in use"
                    ))
                })?;
                axum::serve(listener, router)
                    .with_graceful_shutdown(async move { shutdown.cancelled().await })
                    .await
            }
        })
    }

    pub(super) fn take(&self, address: SocketAddr) -> io::Result<TcpListener> {
        self.0.lock().unwrap().remove(&address).ok_or_else(|| {
            io::Error::other(format!(
                "listener {address} was not reserved or is already in use"
            ))
        })
    }

    /// Drains remaining listeners into persistent generation-gated servers.
    pub(super) fn into_gated(
        self,
        gate: GenerationGate,
        internal_probe_token: String,
    ) -> GatedListeners {
        let remaining = std::mem::take(&mut *self.0.lock().unwrap());
        let host_stop = Shutdown::default();
        let token = Arc::new(internal_probe_token);
        let mut slots = BTreeMap::new();
        let mut tasks = Vec::with_capacity(remaining.len());
        for (address, listener) in remaining {
            let slot = Arc::new(watch::channel::<Option<Router>>(None).0);
            slots.insert(address, slot.clone());
            let (gate, token, stop) = (gate.clone(), token.clone(), host_stop.clone());
            let app = Router::new().fallback(move |mut req: Request| {
                let (slot, gate, token) = (slot.clone(), gate.clone(), token.clone());
                async move {
                    let probe = req
                        .headers()
                        .get(INTERNAL_PROBE_HEADER)
                        .and_then(|v| v.to_str().ok())
                        .is_some_and(|v| v == token.as_str());
                    if probe {
                        req.headers_mut().remove(INTERNAL_PROBE_HEADER);
                    }
                    if !probe && !gate.is_open() {
                        return transition_unavailable();
                    }
                    let router = slot.borrow().clone();
                    match router {
                        Some(r) => match r.oneshot(req).await {
                            Ok(resp) => resp,
                            Err(never) => match never {},
                        },
                        None => transition_unavailable(),
                    }
                }
            });
            tasks.push(tokio::spawn(async move {
                let _ = axum::serve(listener, app)
                    .with_graceful_shutdown(async move { stop.cancelled().await })
                    .await;
            }));
        }
        GatedListeners {
            slots: Arc::new(slots),
            host_stop,
            tasks: Arc::new(Mutex::new(tasks)),
        }
    }
}

fn transition_unavailable() -> Response {
    (
        StatusCode::SERVICE_UNAVAILABLE,
        [("retry-after", "1"), ("cache-control", "no-store")],
        "devnet generation transition in progress\n",
    )
        .into_response()
}

/// Persistent product listeners returning HTTP 503 while gated or withdrawn.
#[derive(Clone)]
pub(super) struct GatedListeners {
    slots: Arc<BTreeMap<SocketAddr, Arc<watch::Sender<Option<Router>>>>>,
    host_stop: Shutdown,
    tasks: Arc<Mutex<Vec<JoinHandle<()>>>>,
}

impl GatedListeners {
    pub(super) fn http_adapter(&self, shutdown: Shutdown) -> Http<Router> {
        let slots = self.slots.clone();
        Http::new(move |address, router| {
            let (slot, shutdown) = (slots.get(&address).cloned(), shutdown.clone());
            async move {
                let slot = slot.ok_or_else(|| {
                    io::Error::other(format!(
                        "listener {address} was not reserved or is already in use"
                    ))
                })?;
                slot.send_replace(Some(router));
                shutdown.cancelled().await;
                slot.send_replace(None);
                Ok(())
            }
        })
    }

    pub(super) fn withdraw_all(&self) {
        for slot in self.slots.values() {
            slot.send_replace(None);
        }
    }

    pub(super) async fn shutdown_all(&self) {
        self.withdraw_all();
        self.host_stop.request();
        let tasks = std::mem::take(&mut *self.tasks.lock().unwrap());
        for task in tasks {
            let _ = task.await;
        }
    }
}

#[derive(Debug)]
struct ListenerBindError {
    owner: &'static str,
    address: SocketAddr,
    source: io::Error,
}
impl std::fmt::Display for ListenerBindError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            formatter,
            "cannot bind {} listener {}: {}",
            self.owner, self.address, self.source
        )
    }
}
impl std::error::Error for ListenerBindError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.source)
    }
}

#[cfg(test)]
mod tests;
