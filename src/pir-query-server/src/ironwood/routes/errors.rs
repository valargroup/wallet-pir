//! Shared HTTP response builders and bounded PIR query-upload reader for
//! Ironwood `/registry/v1/*` and `/discovery/v1/*` handlers.

use std::time::Duration;

use axum::body::{Body, Bytes};
use axum::extract::Request;
use axum::http::{header, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use ironwood_shared::{
    ApiErrorBody, CACHE_CONTROL_IMMUTABLE, CACHE_CONTROL_NO_STORE, HEADER_MAP_SHA256,
    P8_QUERY_REQUEST_BYTES,
};
use pir_control::admission::{read_body, BodyError};

/// Upload deadline for bounded `28,212 B` PIR query request bodies.
const QUERY_UPLOAD_DEADLINE: Duration = Duration::from_secs(15);

pub(super) fn api_error_response(
    status: StatusCode,
    code: &str,
    message: impl Into<String>,
    map_sha256: Option<String>,
    retry_after_seconds: Option<u64>,
) -> Response {
    let error_body = ApiErrorBody {
        error: code.to_owned(),
        message: message.into(),
        map_sha256,
    };
    let serialized =
        serde_json::to_vec(&error_body).expect("ApiErrorBody serialization is infallible");
    let mut response = (
        status,
        [
            (header::CONTENT_TYPE, "application/json"),
            (header::CACHE_CONTROL, CACHE_CONTROL_NO_STORE),
        ],
        serialized,
    )
        .into_response();
    if let Some(seconds) = retry_after_seconds {
        if let Ok(value) = HeaderValue::from_str(&seconds.to_string()) {
            response.headers_mut().insert(header::RETRY_AFTER, value);
        }
    }
    response
}

pub(super) fn unavailable_response() -> Response {
    api_error_response(
        StatusCode::SERVICE_UNAVAILABLE,
        "service_unavailable",
        "ironwood query host is catching up or has no active publication",
        None,
        Some(1),
    )
}

pub(super) fn stale_routing_response(active_map_sha256_hex: String, map_path: &str) -> Response {
    api_error_response(
        StatusCode::CONFLICT,
        "stale_routing",
        format!(
            "session_id is not present in the active or previous publication; refetch {map_path}"
        ),
        Some(active_map_sha256_hex),
        None,
    )
}

pub(super) fn overloaded_response() -> Response {
    api_error_response(
        StatusCode::TOO_MANY_REQUESTS,
        "overloaded",
        "query concurrency limit reached; retry later",
        None,
        Some(1),
    )
}

pub(super) fn bad_request_response(message: impl Into<String>) -> Response {
    api_error_response(
        StatusCode::BAD_REQUEST,
        "invalid_request",
        message,
        None,
        None,
    )
}

pub(super) fn not_found_response(message: impl Into<String>) -> Response {
    api_error_response(StatusCode::NOT_FOUND, "not_found", message, None, None)
}

pub(super) fn payload_too_large_response(message: impl Into<String>) -> Response {
    api_error_response(
        StatusCode::PAYLOAD_TOO_LARGE,
        "payload_too_large",
        message,
        None,
        None,
    )
}

pub(super) fn map_json_response(map_json_bytes: Vec<u8>, map_sha256: [u8; 32]) -> Response {
    let sha_hex = hex::encode(map_sha256);
    let mut response = (
        StatusCode::OK,
        [
            (header::CONTENT_TYPE, "application/json"),
            (header::CACHE_CONTROL, CACHE_CONTROL_NO_STORE),
        ],
        Body::from(map_json_bytes),
    )
        .into_response();
    if let Ok(value) = HeaderValue::from_str(&sha_hex) {
        response.headers_mut().insert(HEADER_MAP_SHA256, value);
    }
    response
}

pub(super) fn chunk_json_response(chunk_json_bytes: Vec<u8>, immutable: bool) -> Response {
    let cache_control = if immutable {
        CACHE_CONTROL_IMMUTABLE
    } else {
        CACHE_CONTROL_NO_STORE
    };
    (
        StatusCode::OK,
        [
            (header::CONTENT_TYPE, "application/json"),
            (header::CACHE_CONTROL, cache_control),
        ],
        Body::from(chunk_json_bytes),
    )
        .into_response()
}

pub(super) fn parse_canonical_chunk_id(raw: &str) -> Option<u32> {
    if raw.is_empty()
        || !raw.bytes().all(|b| b.is_ascii_digit())
        || (raw.len() > 1 && raw.starts_with('0'))
    {
        return None;
    }
    raw.parse::<u32>().ok()
}

pub(super) fn immutable_binary_response(artifact_bytes: Vec<u8>) -> Response {
    (
        StatusCode::OK,
        [
            (header::CONTENT_TYPE, "application/octet-stream"),
            (header::CACHE_CONTROL, CACHE_CONTROL_IMMUTABLE),
        ],
        Body::from(artifact_bytes),
    )
        .into_response()
}

pub(super) fn no_store_binary_response(reply_bytes: Vec<u8>) -> Response {
    (
        StatusCode::OK,
        [
            (header::CONTENT_TYPE, "application/octet-stream"),
            (header::CACHE_CONTROL, CACHE_CONTROL_NO_STORE),
        ],
        Body::from(reply_bytes),
    )
        .into_response()
}

/// Reads an untrusted PIR query body bounded strictly at `P8_QUERY_REQUEST_BYTES`
/// (`28,212 B`) and `QUERY_UPLOAD_DEADLINE`, refusing oversized uploads with `413`
/// before buffering when `Content-Length` already exceeds the limit.
pub(super) async fn read_bounded_query_body(request: Request) -> Result<Bytes, Response> {
    let limit_bytes = P8_QUERY_REQUEST_BYTES as usize;
    let declared_length = request
        .headers()
        .get(header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse::<u64>().ok());
    if let Some(length) = declared_length {
        if length > u64::from(P8_QUERY_REQUEST_BYTES) {
            return Err(payload_too_large_response(
                "query body exceeds P8_QUERY_REQUEST_BYTES (28,212 B)",
            ));
        }
    }
    match read_body(request.into_body(), limit_bytes, QUERY_UPLOAD_DEADLINE).await {
        Ok(query_frame_bytes) => Ok(query_frame_bytes),
        Err(BodyError::Timeout) => Err(api_error_response(
            StatusCode::REQUEST_TIMEOUT,
            "request_timeout",
            "query body upload timed out",
            None,
            None,
        )),
        Err(err) if err.over_limit() => Err(payload_too_large_response(
            "query body exceeds P8_QUERY_REQUEST_BYTES (28,212 B)",
        )),
        Err(_) => Err(bad_request_response("failed to read query request body")),
    }
}
