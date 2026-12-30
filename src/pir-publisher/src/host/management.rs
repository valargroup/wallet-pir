//! Operational observations only: readiness and discovery grant no publication authority.
use super::{listeners::INTERNAL_PROBE_HEADER, status::PublisherStatus};
use crate::{
    publisher::{ReadinessProbe, ReadinessRule},
    Result,
};
use axum::{extract::State, http::StatusCode, routing::get, Json, Router};
use pir_sync_manager::devnet_generation::GenerationGate;
use serde_json::{json, Value};
use std::{collections::BTreeMap, time::Duration};

const MAX_PROBE_BYTES: usize = 65536;

#[derive(Clone)]
pub(super) struct Management {
    status: PublisherStatus,
    client: reqwest::Client,
    gate: GenerationGate,
    internal_probe_token: Option<String>,
}
impl Management {
    pub(super) fn new(
        status: PublisherStatus,
        gate: GenerationGate,
        internal_probe_token: Option<String>,
    ) -> Result<Self> {
        Ok(Self {
            status,
            client: reqwest::Client::builder()
                .timeout(Duration::from_secs(2))
                .redirect(reqwest::redirect::Policy::none())
                .build()?,
            gate,
            internal_probe_token,
        })
    }

    /// Returns `true` iff every registered product is running and passes its
    /// own readiness probes (independent of the external generation gate).
    pub(super) async fn products_ready(&self) -> bool {
        let statuses = self.status.snapshot();
        if statuses.is_empty() {
            return true;
        }
        for (_, status) in statuses {
            if !status.phase.running() {
                return false;
            }
            for probe in &status.probes {
                if !self.probe(probe).await {
                    return false;
                }
            }
        }
        true
    }

    async fn snapshot(&self) -> (bool, Value) {
        let statuses = self.status.snapshot();
        let mut products = BTreeMap::new();
        let mut all_ready = self.gate.is_open();
        for (product, status) in statuses {
            let mut ready = status.phase.running();
            if ready {
                for probe in &status.probes {
                    ready &= self.probe(probe).await;
                }
            }
            all_ready &= ready;
            products.insert(product, json!({"phase":status.phase.name(),"ready":ready}));
        }
        let mut report = json!({"ready":all_ready,"products":products});
        if self.gate.is_enabled() {
            report["devnet_generation"] = self.gate.report_json();
        }
        (all_ready, report)
    }
    async fn probe(&self, probe: &ReadinessProbe) -> bool {
        let mut request = self
            .client
            .get(format!("http://{}{}", probe.address, probe.path));
        if let Some(token) = &self.internal_probe_token {
            request = request.header(INTERNAL_PROBE_HEADER, token);
        }
        let response = request.send().await;
        let Ok(mut response) = response else {
            return false;
        };
        if !response.status().is_success() {
            return false;
        }
        if matches!(probe.rule, ReadinessRule::HttpSuccess) {
            return true;
        }
        let mut bytes = Vec::new();
        loop {
            match response.chunk().await {
                Ok(Some(chunk)) if bytes.len() + chunk.len() <= MAX_PROBE_BYTES => {
                    bytes.extend_from_slice(&chunk)
                }
                Ok(None) => break,
                _ => return false,
            }
        }
        match probe.rule {
            ReadinessRule::Body(check) => check(&bytes),
            ReadinessRule::HttpSuccess => unreachable!("HTTP status checked before reading body"),
        }
    }
}

pub(super) fn router(status: PublisherStatus) -> Result<Router> {
    router_with_management(Management::new(status, GenerationGate::disabled(), None)?)
}

pub(super) fn router_with_management(state: Management) -> Result<Router> {
    let gate = state.gate.clone();
    Ok(Router::new()
        .route(
            "/health",
            get(|State(state): State<Management>| async move { Json(state.snapshot().await.1) }),
        )
        .route(
            "/ready",
            get(|State(state): State<Management>| async move {
                let (ready, report) = state.snapshot().await;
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
        .with_state(state)
        .merge(discovery_with_gate(gate)))
}

#[cfg(test)]
fn discovery() -> Router {
    discovery_with_gate(GenerationGate::disabled())
}

/// Publisher service discovery: the contract version query servers compare
/// before they synchronize. Informational only; never health or authority.
fn discovery_with_gate(gate: GenerationGate) -> Router {
    Router::new().route(
        pir_service_discovery::PATH,
        get(move || {
            let gate = gate.clone();
            async move {
                (
                    [
                        (axum::http::header::CONTENT_TYPE, "application/json"),
                        (axum::http::header::CACHE_CONTROL, "no-store"),
                    ],
                    pir_service_discovery::Document::publisher_with_generation(
                        gate.active_generation(),
                    )
                    .to_json(),
                )
            }
        }),
    )
}

#[cfg(test)]
#[path = "discovery_tests.rs"]
mod discovery_tests;
#[cfg(test)]
mod tests;
