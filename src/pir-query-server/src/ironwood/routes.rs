//! Axum HTTP router facade for Ironwood PKI Registry (`/registry/v1/*`) and
//! Payment Discovery PIR (`/discovery/v1/*`).

mod discovery;
mod errors;
mod registry;

use axum::extract::{Request, State};
use axum::http::{header, HeaderValue};
use axum::response::Response;
use axum::routing::{get, post};
use axum::Router;
use ironwood_shared::CACHE_CONTROL_NO_STORE;

use super::IronwoodHost;

const REGISTRY_ENDPOINTS: [&str; 5] = [
    "ironwood_registry_map",
    "ironwood_registry_chunk",
    "ironwood_registry_rank",
    "ironwood_registry_public",
    "ironwood_registry_query",
];

const DISCOVERY_ENDPOINTS: [&str; 5] = [
    "ironwood_discovery_map",
    "ironwood_discovery_chunk",
    "ironwood_discovery_setup",
    "ironwood_discovery_spill",
    "ironwood_discovery_query",
];

fn classify_endpoint_label(path: &str) -> Option<&'static str> {
    if path == "/registry/v1/map" {
        Some("ironwood_registry_map")
    } else if path.starts_with("/registry/v1/map/chunks/") {
        Some("ironwood_registry_chunk")
    } else if path.starts_with("/registry/v1/rank/") {
        Some("ironwood_registry_rank")
    } else if path.starts_with("/registry/v1/public/") {
        Some("ironwood_registry_public")
    } else if path == "/registry/v1/query" {
        Some("ironwood_registry_query")
    } else if path == "/discovery/v1/map" {
        Some("ironwood_discovery_map")
    } else if path.starts_with("/discovery/v1/map/chunks/") {
        Some("ironwood_discovery_chunk")
    } else if path.starts_with("/discovery/v1/setup/") {
        Some("ironwood_discovery_setup")
    } else if path.starts_with("/discovery/v1/spill/") {
        Some("ironwood_discovery_spill")
    } else if path.starts_with("/discovery/v1/query/") {
        Some("ironwood_discovery_query")
    } else {
        None
    }
}

async fn observe_request(
    State(metrics): State<pir_observability::HttpMetrics>,
    request: Request,
    next: axum::middleware::Next,
) -> Response {
    let label = classify_endpoint_label(request.uri().path());
    pir_observability::observe(metrics, label, request, next).await
}

/// Ensures every 4xx/5xx refusal carries `Cache-Control: no-store`.
async fn enforce_no_store_on_errors(mut response: Response) -> Response {
    let status = response.status();
    if status.is_client_error() || status.is_server_error() {
        response.headers_mut().insert(
            header::CACHE_CONTROL,
            HeaderValue::from_static(CACHE_CONTROL_NO_STORE),
        );
    }
    response
}

/// Builds the Axum router serving the enabled wallet endpoints for `host`:
/// - `GET /registry/v1/map`
/// - `GET /registry/v1/map/chunks/:chunk_id`
/// - `GET /registry/v1/rank/:digest`
/// - `GET /registry/v1/public/:session_id`
/// - `POST /registry/v1/query`
/// - `GET /discovery/v1/map`
/// - `GET /discovery/v1/map/chunks/:chunk_id`
/// - `GET /discovery/v1/setup/:session_id`
/// - `GET /discovery/v1/spill/:spill_sha256`
/// - `POST /discovery/v1/query/:session_id`
pub fn router(host: IronwoodHost) -> Router {
    let metrics = host.metrics.clone();
    let mut app = Router::new();
    if host.registry_engine.is_some() {
        metrics.initialize(&REGISTRY_ENDPOINTS);
        app = app
            .route("/registry/v1/map", get(registry::handle_registry_map))
            .route(
                "/registry/v1/map/chunks/:chunk_id",
                get(registry::handle_registry_chunk),
            )
            .route(
                "/registry/v1/rank/:digest",
                get(registry::handle_registry_rank),
            )
            .route(
                "/registry/v1/public/:session_id",
                get(registry::handle_registry_public),
            )
            .route("/registry/v1/query", post(registry::handle_registry_query));
    }
    if host.discovery_engine.is_some() {
        metrics.initialize(&DISCOVERY_ENDPOINTS);
        app = app
            .route("/discovery/v1/map", get(discovery::handle_discovery_map))
            .route(
                "/discovery/v1/map/chunks/:chunk_id",
                get(discovery::handle_discovery_chunk),
            )
            .route(
                "/discovery/v1/setup/:session_id",
                get(discovery::handle_discovery_setup),
            )
            .route(
                "/discovery/v1/spill/:spill_sha256",
                get(discovery::handle_discovery_spill),
            )
            .route(
                "/discovery/v1/query/:session_id",
                post(discovery::handle_discovery_query),
            );
    }
    app.layer(axum::middleware::map_response(enforce_no_store_on_errors))
        .layer(axum::middleware::from_fn_with_state(
            metrics,
            observe_request,
        ))
        .with_state(host)
}
