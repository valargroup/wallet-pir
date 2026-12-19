//! Axum HTTP router facade for Ironwood PKI Registry (`/registry/v1/*`),
//! Payment Discovery PIR (`/discovery/v1/*`), and optional Benefactor Relay
//! (`/relay/v1/*`).
//!
//! Endpoint handlers are partitioned into cohesive private child modules while
//! this facade owns route registration, bounded observability labels, and the
//! `Cache-Control: no-store` error-header middleware.

mod discovery;
mod errors;
mod registry;
mod relay;

use axum::extract::{Request, State};
use axum::http::{header, HeaderValue};
use axum::response::Response;
use axum::routing::{get, post};
use axum::Router;
use ironwood_shared::CACHE_CONTROL_NO_STORE;

use super::IronwoodHost;

/// Bounded observability endpoint labels for Ironwood routes (never containing
/// dynamic path segments such as `:session_id` or query strings).
const OBSERVABILITY_ENDPOINTS: [&str; 9] = [
    "ironwood_registry_map",
    "ironwood_registry_public",
    "ironwood_registry_query",
    "ironwood_discovery_map",
    "ironwood_discovery_setup",
    "ironwood_discovery_overflow",
    "ironwood_discovery_query",
    "ironwood_relay_challenge",
    "ironwood_relay_submit",
];

fn classify_endpoint_label(path: &str) -> Option<&'static str> {
    if path == "/registry/v1/map" {
        Some("ironwood_registry_map")
    } else if path.starts_with("/registry/v1/public/") {
        Some("ironwood_registry_public")
    } else if path == "/registry/v1/query" {
        Some("ironwood_registry_query")
    } else if path == "/discovery/v1/map" {
        Some("ironwood_discovery_map")
    } else if path.starts_with("/discovery/v1/setup/") {
        Some("ironwood_discovery_setup")
    } else if path.starts_with("/discovery/v1/overflow/") {
        Some("ironwood_discovery_overflow")
    } else if path.starts_with("/discovery/v1/query/") {
        Some("ironwood_discovery_query")
    } else if path == "/relay/v1/challenge" {
        Some("ironwood_relay_challenge")
    } else if path == "/relay/v1/submit" {
        Some("ironwood_relay_submit")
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

/// Builds the Axum router serving all Ironwood wallet endpoints for `host`.
///
/// Always mounts:
/// - `GET /registry/v1/map` (`X-Map-Sha256`, `Cache-Control: no-store`, `503` while catching up)
/// - `GET /registry/v1/public/:session_id` (`45,056 B`, immutable cache, `400`/`409`/`503`)
/// - `POST /registry/v1/query` (`28,212 B` -> `10,292 B`, `400`/`409`/`413`/`429`/`503`)
/// - `GET /discovery/v1/map` (`X-Map-Sha256`, `Cache-Control: no-store`, `503` while catching up)
/// - `GET /discovery/v1/setup/:session_id` (`45,056 B`, immutable cache, `400`/`409`/`503`)
/// - `GET /discovery/v1/overflow/:session_id` (immutable cache, `400`/`409`/`503`)
/// - `POST /discovery/v1/query/:session_id` (`28,212 B` -> `10,292 B`, `400`/`409`/`413`/`429`/`503`)
///
/// Mounts `GET /relay/v1/challenge` and `POST /relay/v1/submit` only when `host` has an
/// enabled Benefactor Relay state; otherwise those routes answer `404 Not Found`.
pub fn router(host: IronwoodHost) -> Router {
    let metrics = host.metrics.clone();
    metrics.initialize(&OBSERVABILITY_ENDPOINTS);

    let mut app = Router::new()
        .route("/registry/v1/map", get(registry::handle_registry_map))
        .route(
            "/registry/v1/public/:session_id",
            get(registry::handle_registry_public),
        )
        .route("/registry/v1/query", post(registry::handle_registry_query))
        .route("/discovery/v1/map", get(discovery::handle_discovery_map))
        .route(
            "/discovery/v1/setup/:session_id",
            get(discovery::handle_discovery_setup),
        )
        .route(
            "/discovery/v1/overflow/:session_id",
            get(discovery::handle_discovery_overflow),
        )
        .route(
            "/discovery/v1/query/:session_id",
            post(discovery::handle_discovery_query),
        );

    if host.relay.is_some() {
        app = app
            .route("/relay/v1/challenge", get(relay::handle_relay_challenge))
            .route("/relay/v1/submit", post(relay::handle_relay_submit));
    }

    app.layer(axum::middleware::map_response(enforce_no_store_on_errors))
        .layer(axum::middleware::from_fn_with_state(
            metrics,
            observe_request,
        ))
        .with_state(host)
}
