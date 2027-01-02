//! The HTTP routes. Nothing here logs a request: neither its contents nor where it came from.
use super::served::Served;
use axum::{
    body::Body,
    extract::{Path, State},
    http::{header, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use pir_control::admission::{read_body, spawn_admitted, BodyError, Queue};
use recovery_witness_shared::{
    names,
    protocol::{query_bytes, Error, Pool, HEADER_BYTES, MAGIC, MAX_ROWS, SET_MAGIC},
};
use std::sync::Arc;
use std::time::Duration;

/// Queries answered at once. Each uses every core for a few milliseconds, and several times as
/// long for Sapling and Orchard, which have more rows.
const fn answering(pool: Pool) -> usize {
    match pool {
        Pool::Ironwood => 4,
        Pool::Sapling | Pool::Orchard => 2,
    }
}
/// What every query for the pool starts with.
const fn magic(pool: Pool) -> &'static [u8; 4] {
    match pool {
        Pool::Ironwood => MAGIC,
        Pool::Sapling | Pool::Orchard => SET_MAGIC,
    }
}
/// Queries that may wait for their turn, and for how long.
const WAITING: usize = 64;
const WAIT: Duration = Duration::from_secs(5);
/// The longest query, for a table of the most rows.
const MAX_QUERY_BYTES: usize = query_bytes(MAX_ROWS);
/// How long a wallet may take to send its query.
const UPLOAD: Duration = Duration::from_secs(30);

#[derive(Clone)]
struct Service {
    served: Arc<Served>,
    queue: Arc<Queue>,
}

pub(super) fn router(served: Arc<Served>) -> Router {
    let answering = answering(served.pool);
    let path = |operation: &str| format!("{}/{operation}", names(served.pool).wallet);
    Router::new()
        .route(&path("head"), get(head))
        .route(&path("public/:table"), get(public))
        .route(&path("query"), post(query))
        .route(&path("health"), get(health))
        .route(
            &path("metrics"),
            get(|State(s): State<Service>| async move { Json(s.served.metrics()) }),
        )
        .with_state(Service {
            served,
            queue: Arc::new(Queue::new(answering, WAITING, WAIT, true)),
        })
}

/// The present head, or 503 while there is none.
async fn head(State(service): State<Service>) -> Result<Response, StatusCode> {
    let head = service
        .served
        .head()
        .ok_or(StatusCode::SERVICE_UNAVAILABLE)?;
    Ok(bytes(head.bytes))
}

/// The session file of the table with this ID in hex, or 410 if it is not served.
async fn public(
    State(service): State<Service>,
    Path(table): Path<String>,
) -> Result<Response, StatusCode> {
    let mut id = [0; 32];
    hex::decode_to_slice(table, &mut id).map_err(|_| StatusCode::GONE)?;
    let server = service.served.table(&id).ok_or(StatusCode::GONE)?;
    let file = server.server.session_file();
    if !service.served.live(&server) {
        return Err(StatusCode::GONE);
    }
    Ok(bytes(file))
}

/// Answers one encrypted query, or 410 if the table it names is not served.
async fn query(State(service): State<Service>, body: Body) -> Result<Response, StatusCode> {
    let start = std::time::Instant::now();
    let result = answer(&service, body).await;
    let mut m = service.served.stats.lock().unwrap();
    m.query.record(start.elapsed());
    match &result {
        Err(code) if *code == StatusCode::TOO_MANY_REQUESTS => m.rejected += 1,
        Err(_) => m.errors += 1,
        Ok(_) => {}
    }
    result
}
async fn answer(service: &Service, body: Body) -> Result<Response, StatusCode> {
    let body = read_body(body, MAX_QUERY_BYTES, UPLOAD)
        .await
        .map_err(|error| match error {
            BodyError::Timeout => StatusCode::REQUEST_TIMEOUT,
            error if error.over_limit() => StatusCode::PAYLOAD_TOO_LARGE,
            BodyError::Read(_) => StatusCode::BAD_REQUEST,
        })?;
    let header = body.get(..HEADER_BYTES).ok_or(StatusCode::BAD_REQUEST)?;
    let id = header
        .strip_prefix(magic(service.served.pool))
        .and_then(|rest| rest.first_chunk::<32>())
        .ok_or(StatusCode::BAD_REQUEST)?;
    let server = service.served.table(id).ok_or(StatusCode::GONE)?;
    let permit = service
        .queue
        .acquire(|| ())
        .await
        .map_err(|_| StatusCode::TOO_MANY_REQUESTS)?;
    if !service.served.live(&server) {
        return Err(StatusCode::GONE);
    }
    let work = server.clone();
    let (answer, _permit) = spawn_admitted(permit, move |_| work.server.respond(&body))
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    if !service.served.live(&server) {
        return Err(StatusCode::GONE);
    }
    match answer {
        Ok(answer) => Ok(bytes(answer)),
        Err(Error::Malformed) => Err(StatusCode::BAD_REQUEST),
        Err(Error::Revision) => Err(StatusCode::GONE),
        Err(_) => Err(StatusCode::INTERNAL_SERVER_ERROR),
    }
}

/// The served block and note count, or 503 while there is no head.
async fn health(State(service): State<Service>) -> Response {
    match service.served.head() {
        Some(head) => Json(serde_json::json!({
            "height": head.block.0,
            "notes": head.notes,
        }))
        .into_response(),
        None => StatusCode::SERVICE_UNAVAILABLE.into_response(),
    }
}

fn bytes(body: impl Into<Body>) -> Response {
    (
        [
            (header::CONTENT_TYPE, "application/octet-stream"),
            (header::CACHE_CONTROL, "no-store"),
        ],
        body.into(),
    )
        .into_response()
}
