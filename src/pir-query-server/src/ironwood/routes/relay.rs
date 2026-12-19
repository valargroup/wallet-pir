//! HTTP handlers for the optional non-custodial Benefactor Relay intake
//! namespace (`/relay/v1/{challenge,submit}`).

use std::time::Duration;

use axum::extract::rejection::QueryRejection;
use axum::extract::{Query, Request, State};
use axum::http::{header, HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use ironwood_publisher::{
    derive_salted_client_id, AdmissionProof, ChallengeQuery, HttpErrorResponse, HttpSubmitRequest,
    HttpSubmitResponse, RelayError, CLIENT_ID_HEADER_NAME,
};
use ironwood_shared::{
    decode_ek_base64url, KeyDigest, CACHE_CONTROL_NO_STORE, HTTP_SUBMIT_BODY_BYTES_MAX,
};
use pir_control::admission::{client_key, read_body, BodyError};

use crate::ironwood::IronwoodHost;

/// Upload deadline for bounded `4,096 B` Benefactor Relay submission JSON bodies.
const RELAY_UPLOAD_DEADLINE: Duration = Duration::from_secs(10);

fn relay_error_response(status: StatusCode, message: String, retry_after: Option<u64>) -> Response {
    let mut response = (
        status,
        [(header::CACHE_CONTROL, CACHE_CONTROL_NO_STORE)],
        Json(HttpErrorResponse { error: message }),
    )
        .into_response();
    if let Some(seconds) = retry_after {
        if let Ok(value) = HeaderValue::from_str(&seconds.to_string()) {
            response.headers_mut().insert(header::RETRY_AFTER, value);
        }
    }
    response
}

fn relay_client_identifier(headers: &HeaderMap) -> String {
    headers
        .get(CLIENT_ID_HEADER_NAME)
        .and_then(|value| value.to_str().ok())
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_owned)
        .unwrap_or_else(|| client_key(headers, None))
}

/// Serves `GET /relay/v1/challenge?digest=<64-hex>` by issuing a stateless
/// HMAC-SHA256 PoW challenge bound to `digest`.
pub(super) async fn handle_relay_challenge(
    State(host): State<IronwoodHost>,
    query_result: Result<Query<ChallengeQuery>, QueryRejection>,
) -> Response {
    let Some(relay_state) = host.relay else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let Query(challenge_query) = match query_result {
        Ok(parsed) => parsed,
        Err(rejection) => {
            return relay_error_response(StatusCode::BAD_REQUEST, rejection.body_text(), None);
        }
    };
    let key_digest = match KeyDigest::from_hex(&challenge_query.digest) {
        Ok(digest) => digest,
        Err(err) => {
            return relay_error_response(StatusCode::BAD_REQUEST, err.to_string(), None);
        }
    };
    let now_unix = relay_state.clock.now_unix();
    let pow_challenge = {
        let relay_guard = relay_state
            .relay
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        relay_guard.policy().issue_challenge(key_digest, now_unix)
    };
    (
        StatusCode::OK,
        [(header::CACHE_CONTROL, CACHE_CONTROL_NO_STORE)],
        Json(pow_challenge),
    )
        .into_response()
}

/// Serves `POST /relay/v1/submit`, enforcing the `4,096 B` upload cap, strict
/// `deny_unknown_fields` JSON schema, FIPS 203 modulus validation, stateless PoW
/// verification, queue deduplication, and per-client hourly rate limits.
pub(super) async fn handle_relay_submit(
    State(host): State<IronwoodHost>,
    request: Request,
) -> Response {
    let Some(relay_state) = host.relay else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let headers = request.headers().clone();
    let limit_bytes = HTTP_SUBMIT_BODY_BYTES_MAX as usize;
    let declared_length = headers
        .get(header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse::<u64>().ok());
    if let Some(length) = declared_length {
        if length > u64::from(HTTP_SUBMIT_BODY_BYTES_MAX) {
            return relay_error_response(
                StatusCode::PAYLOAD_TOO_LARGE,
                "relay submit body exceeds 4,096 B limit".into(),
                None,
            );
        }
    }
    let submit_body_bytes =
        match read_body(request.into_body(), limit_bytes, RELAY_UPLOAD_DEADLINE).await {
            Ok(bytes) => bytes,
            Err(BodyError::Timeout) => {
                return relay_error_response(
                    StatusCode::REQUEST_TIMEOUT,
                    "relay submit upload timed out".into(),
                    None,
                );
            }
            Err(err) if err.over_limit() => {
                return relay_error_response(
                    StatusCode::PAYLOAD_TOO_LARGE,
                    "relay submit body exceeds 4,096 B limit".into(),
                    None,
                );
            }
            Err(_) => {
                return relay_error_response(
                    StatusCode::BAD_REQUEST,
                    "failed to read relay submit body".into(),
                    None,
                );
            }
        };
    let submit_request: HttpSubmitRequest = match serde_json::from_slice(&submit_body_bytes) {
        Ok(parsed) => parsed,
        Err(err) => {
            return relay_error_response(StatusCode::BAD_REQUEST, err.to_string(), None);
        }
    };
    let encapsulation_key = match decode_ek_base64url(&submit_request.ek) {
        Ok(ek) => ek,
        Err(err) => {
            return relay_error_response(StatusCode::BAD_REQUEST, err.to_string(), None);
        }
    };

    let raw_client = relay_client_identifier(&headers);
    let client_id = derive_salted_client_id(&relay_state.client_salt, &raw_client);
    let now_unix = relay_state.clock.now_unix();
    let admission_proof = AdmissionProof::Pow {
        challenge: submit_request.challenge,
        nonce: submit_request.nonce,
    };

    let submit_result = {
        let mut relay_guard = relay_state
            .relay
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        relay_guard.submit(encapsulation_key, client_id, &admission_proof, now_unix)
    };

    match submit_result {
        Ok(receipt) => {
            let response_body = HttpSubmitResponse {
                status: "queued".to_owned(),
                digest: receipt.digest,
                queued_entries_count: receipt.queued_entries_count,
                hold_seconds_max: receipt.hold_seconds_max,
            };
            (
                StatusCode::ACCEPTED,
                [(header::CACHE_CONTROL, CACHE_CONTROL_NO_STORE)],
                Json(response_body),
            )
                .into_response()
        }
        Err(err) => {
            let status = StatusCode::from_u16(err.http_status_code())
                .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
            let retry_after = match &err {
                RelayError::ClientQuotaExceeded {
                    retry_after_seconds,
                    ..
                } => Some((*retry_after_seconds).max(1)),
                RelayError::QueueFull { .. } | RelayError::HourlyFeeCapExceeded { .. } => Some(1),
                _ => None,
            };
            relay_error_response(status, err.to_string(), retry_after)
        }
    }
}
