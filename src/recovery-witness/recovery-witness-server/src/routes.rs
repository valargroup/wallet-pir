//! The HTTP routes. Nothing here logs a request: neither its contents nor where it came from.
use crate::served::Served;
use axum::{
    Json, Router,
    body::Body,
    extract::{Path, State},
    http::{StatusCode, header},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use pir_control::admission::{BodyError, Queue, read_body, spawn_admitted};
use std::sync::Arc;
use std::time::Duration;
use zakura_pir_publisher::recovery_witness::{Error, HEADER_BYTES, MAGIC, MAX_ROWS, query_bytes};

/// Queries answered at once. Each uses every core for a few milliseconds.
const ANSWERING: usize = 4;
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

pub fn router(served: Arc<Served>) -> Router {
    Router::new()
        .route("/recovery-witness/v1/head", get(head))
        .route("/recovery-witness/v1/public/:table", get(public))
        .route("/recovery-witness/v1/query", post(query))
        .route("/health", get(health))
        .with_state(Service {
            served,
            queue: Arc::new(Queue::new(ANSWERING, WAITING, WAIT, true)),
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
    Ok(bytes(server.session_file()))
}

/// Answers one encrypted query, or 410 if the table it names is not served.
async fn query(State(service): State<Service>, body: Body) -> Result<Response, StatusCode> {
    let body = read_body(body, MAX_QUERY_BYTES, UPLOAD)
        .await
        .map_err(|error| match error {
            BodyError::Timeout => StatusCode::REQUEST_TIMEOUT,
            error if error.over_limit() => StatusCode::PAYLOAD_TOO_LARGE,
            BodyError::Read(_) => StatusCode::BAD_REQUEST,
        })?;
    let header = body.get(..HEADER_BYTES).ok_or(StatusCode::BAD_REQUEST)?;
    let id = header
        .strip_prefix(MAGIC)
        .and_then(|rest| rest.first_chunk::<32>())
        .ok_or(StatusCode::BAD_REQUEST)?;
    let server = service.served.table(id).ok_or(StatusCode::GONE)?;
    let permit = service
        .queue
        .acquire(|| ())
        .await
        .map_err(|_| StatusCode::TOO_MANY_REQUESTS)?;
    let (answer, _permit) = spawn_admitted(permit, move |_| server.respond(&body))
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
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
            "height": head.height,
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
