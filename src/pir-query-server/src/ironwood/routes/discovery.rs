//! HTTP handlers for the Ironwood Payment Discovery PIR namespace (`/discovery/v1/*`).

use std::sync::Arc;

use axum::extract::{Path, Request, State};
use axum::response::Response;
use ironwood_shared::{
    encode_discovery_reply_frame, parse_discovery_query_frame, PirBackend, PirError, SessionId,
    P8_PUBLIC_SETUP_BYTES,
};
use pir_control::admission::client_key;

use super::errors::{
    bad_request_response, immutable_binary_response, map_json_response, no_store_binary_response,
    overloaded_response, payload_too_large_response, read_bounded_query_body,
    stale_routing_response, unavailable_response,
};
use crate::ironwood::IronwoodHost;

const DISCOVERY_MAP_PATH: &str = "/discovery/v1/map";

/// Serves `GET /discovery/v1/map` with canonical compact JSON, `X-Map-Sha256`,
/// and `Cache-Control: no-store`, or `503` while catching up / unpublished.
pub(super) async fn handle_discovery_map(State(host): State<IronwoodHost>) -> Response {
    if host.is_catching_up() {
        return unavailable_response();
    }
    let active_map_payload = {
        let store_guard = host
            .store
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if store_guard.is_catching_up() {
            return unavailable_response();
        }
        store_guard.read_active_discovery_map_json()
    };
    match active_map_payload {
        Ok(Some((map_json_bytes, map_sha256))) => map_json_response(map_json_bytes, map_sha256),
        Ok(None) | Err(_) => unavailable_response(),
    }
}

/// Serves `GET /discovery/v1/setup/:session_id` (`45,056 B` immutable setup),
/// returning `400` for malformed hex, `409` for evicted/unknown sessions, or `503`
/// while catching up.
pub(super) async fn handle_discovery_setup(
    State(host): State<IronwoodHost>,
    Path(session_hex): Path<String>,
) -> Response {
    if host.is_catching_up() {
        return unavailable_response();
    }
    let Ok(session_id) = SessionId::from_hex(&session_hex) else {
        return bad_request_response("malformed 64-character lowercase hex session_id");
    };
    let (active_map_sha_hex, setup_lookup) = {
        let store_guard = host
            .store
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if store_guard.is_catching_up() {
            return unavailable_response();
        }
        let Some(active_publication) = store_guard.active_discovery() else {
            return unavailable_response();
        };
        let active_map_sha_hex = hex::encode(active_publication.map_sha256);
        let setup_lookup = store_guard
            .find_discovery_session(session_id)
            .map(|epoch| store_guard.read_object(&epoch.setup_object));
        (active_map_sha_hex, setup_lookup)
    };
    match setup_lookup {
        Some(Ok(setup_bytes)) if setup_bytes.len() == P8_PUBLIC_SETUP_BYTES as usize => {
            immutable_binary_response(setup_bytes)
        }
        Some(_) => unavailable_response(),
        None => stale_routing_response(active_map_sha_hex, DISCOVERY_MAP_PATH),
    }
}

/// Serves `GET /discovery/v1/overflow/:session_id` (immutable lossless overflow
/// payload committed by `overflow_sha256`), returning `400`/`409`/`503` on errors.
pub(super) async fn handle_discovery_overflow(
    State(host): State<IronwoodHost>,
    Path(session_hex): Path<String>,
) -> Response {
    if host.is_catching_up() {
        return unavailable_response();
    }
    let Ok(session_id) = SessionId::from_hex(&session_hex) else {
        return bad_request_response("malformed 64-character lowercase hex session_id");
    };
    let (active_map_sha_hex, overflow_lookup) = {
        let store_guard = host
            .store
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if store_guard.is_catching_up() {
            return unavailable_response();
        }
        let Some(active_publication) = store_guard.active_discovery() else {
            return unavailable_response();
        };
        let active_map_sha_hex = hex::encode(active_publication.map_sha256);
        let overflow_lookup = store_guard
            .find_discovery_session(session_id)
            .map(|epoch| store_guard.read_object(&epoch.overflow_object));
        (active_map_sha_hex, overflow_lookup)
    };
    match overflow_lookup {
        Some(Ok(overflow_bytes)) => immutable_binary_response(overflow_bytes),
        Some(Err(_)) => unavailable_response(),
        None => stale_routing_response(active_map_sha_hex, DISCOVERY_MAP_PATH),
    }
}

/// Evaluates `POST /discovery/v1/query/:session_id` (`28,212 B` `ZDQ1` request ->
/// `10,292 B` `ZDQ1` reply) under bounded per-client and scan scratch admission.
pub(super) async fn handle_discovery_query(
    State(host): State<IronwoodHost>,
    Path(session_hex): Path<String>,
    request: Request,
) -> Response {
    if host.is_catching_up() {
        return unavailable_response();
    }
    let Ok(session_id) = SessionId::from_hex(&session_hex) else {
        return bad_request_response("malformed 64-character lowercase hex session_id");
    };
    let Some(client_slot) = host
        .clients
        .try_acquire(&client_key(request.headers(), None))
    else {
        return overloaded_response();
    };
    let query_frame_bytes = match read_bounded_query_body(request).await {
        Ok(bytes) => bytes,
        Err(refusal) => return refusal,
    };
    let (query_header, _) = match parse_discovery_query_frame(&query_frame_bytes, session_id) {
        Ok(parsed) => parsed,
        Err(PirError::PayloadTooLarge { .. }) => {
            return payload_too_large_response(
                "query body exceeds P8_QUERY_REQUEST_BYTES (28,212 B)",
            );
        }
        Err(_) => {
            return bad_request_response(
                "malformed ZDQ1 query frame (magic, session_id, or exact length mismatch)",
            );
        }
    };

    let prepared_table = {
        let mut store_guard = host
            .store
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if store_guard.is_catching_up() {
            return unavailable_response();
        }
        let Some(active_publication) = store_guard.active_discovery() else {
            return unavailable_response();
        };
        let active_map_sha_hex = hex::encode(active_publication.map_sha256);
        match store_guard.load_or_prepare_discovery_table(&host.discovery_engine, session_id) {
            Ok(Some(prepared)) => prepared,
            Ok(None) => return stale_routing_response(active_map_sha_hex, DISCOVERY_MAP_PATH),
            Err(_) => return unavailable_response(),
        }
    };

    let Ok(mut scratch_guard) = host.scratch_pool.try_acquire() else {
        return overloaded_response();
    };
    let discovery_engine = host.discovery_engine.clone();
    let table_data = Arc::clone(&prepared_table.data);
    let evaluation_result = tokio::task::spawn_blocking(move || {
        let _held_client = client_slot;
        let (_, raw_query_payload) = parse_discovery_query_frame(&query_frame_bytes, session_id)?;
        discovery_engine.evaluate_query(
            &table_data,
            raw_query_payload,
            scratch_guard.as_mut_slice(),
        )
    })
    .await;

    match evaluation_result {
        Ok(Ok(raw_reply_payload)) => {
            match encode_discovery_reply_frame(&query_header, &raw_reply_payload) {
                Ok(framed_reply) => no_store_binary_response(framed_reply),
                Err(_) => unavailable_response(),
            }
        }
        Ok(Err(
            PirError::InvalidQueryFrame { .. }
            | PirError::Engine { .. }
            | PirError::RowIndexOutOfBounds { .. },
        )) => bad_request_response("encrypted discovery PIR query payload could not be evaluated"),
        _ => unavailable_response(),
    }
}
