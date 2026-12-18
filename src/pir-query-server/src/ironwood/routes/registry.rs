//! HTTP handlers for the Ironwood PKI Registry namespace (`/registry/v1/*`).

use std::sync::Arc;

use axum::extract::{Path, Request, State};
use axum::response::Response;
use ironwood_shared::{
    encode_query_response, parse_query_request, PirBackend, PirError, SessionId,
    P8_PUBLIC_SETUP_BYTES,
};
use pir_control::admission::client_key;

use super::errors::{
    bad_request_response, immutable_binary_response, map_json_response, no_store_binary_response,
    overloaded_response, payload_too_large_response, read_bounded_query_body,
    stale_routing_response, unavailable_response,
};
use crate::ironwood::IronwoodHost;

const REGISTRY_MAP_PATH: &str = "/registry/v1/map";

/// Serves `GET /registry/v1/map` with canonical compact JSON, `X-Map-Sha256`,
/// and `Cache-Control: no-store`, or `503` while catching up / unpublished.
pub(super) async fn handle_registry_map(State(host): State<IronwoodHost>) -> Response {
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
        store_guard.read_active_registry_map_json()
    };
    match active_map_payload {
        Ok(Some((map_json_bytes, map_sha256))) => map_json_response(map_json_bytes, map_sha256),
        Ok(None) | Err(_) => unavailable_response(),
    }
}

/// Serves `GET /registry/v1/public/:session_id` (`45,056 B` immutable setup),
/// returning `400` for malformed hex, `409` for evicted/unknown sessions, or `503`
/// while catching up.
pub(super) async fn handle_registry_public(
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
        let Some(active_publication) = store_guard.active_registry() else {
            return unavailable_response();
        };
        let active_map_sha_hex = hex::encode(active_publication.map_sha256);
        let setup_lookup = store_guard
            .find_registry_session(session_id)
            .map(|table| store_guard.read_object(&table.setup_object));
        (active_map_sha_hex, setup_lookup)
    };
    match setup_lookup {
        Some(Ok(setup_bytes)) if setup_bytes.len() == P8_PUBLIC_SETUP_BYTES as usize => {
            immutable_binary_response(setup_bytes)
        }
        Some(_) => unavailable_response(),
        None => stale_routing_response(active_map_sha_hex, REGISTRY_MAP_PATH),
    }
}

/// Evaluates `POST /registry/v1/query` (`28,212 B` `ZKP1` request -> `10,292 B`
/// `ZKP1` reply) under bounded per-client and pre-allocated scan scratch admission.
pub(super) async fn handle_registry_query(
    State(host): State<IronwoodHost>,
    request: Request,
) -> Response {
    if host.is_catching_up() {
        return unavailable_response();
    }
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
    let (query_header, _) = match parse_query_request(&query_frame_bytes) {
        Ok(parsed) => parsed,
        Err(PirError::PayloadTooLarge { .. }) => {
            return payload_too_large_response(
                "query body exceeds P8_QUERY_REQUEST_BYTES (28,212 B)",
            );
        }
        Err(_) => {
            return bad_request_response(
                "malformed ZKP1 query frame (magic or exact length mismatch)",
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
        let Some(active_publication) = store_guard.active_registry() else {
            return unavailable_response();
        };
        let active_map_sha_hex = hex::encode(active_publication.map_sha256);
        match store_guard
            .load_or_prepare_registry_table(&host.registry_engine, query_header.session_id)
        {
            Ok(Some(prepared)) => prepared,
            Ok(None) => return stale_routing_response(active_map_sha_hex, REGISTRY_MAP_PATH),
            Err(_) => return unavailable_response(),
        }
    };

    let Ok(mut scratch_guard) = host.scratch_pool.try_acquire() else {
        return overloaded_response();
    };
    let registry_engine = host.registry_engine.clone();
    let table_data = Arc::clone(&prepared_table.data);
    let evaluation_result = tokio::task::spawn_blocking(move || {
        let _held_client = client_slot;
        let (_, raw_query_payload) = parse_query_request(&query_frame_bytes)?;
        registry_engine.evaluate_query(&table_data, raw_query_payload, scratch_guard.as_mut_slice())
    })
    .await;

    match evaluation_result {
        Ok(Ok(raw_reply_payload)) => match encode_query_response(&query_header, &raw_reply_payload)
        {
            Ok(framed_reply) => no_store_binary_response(framed_reply),
            Err(_) => unavailable_response(),
        },
        Ok(Err(
            PirError::InvalidQueryFrame { .. }
            | PirError::Engine { .. }
            | PirError::RowIndexOutOfBounds { .. },
        )) => bad_request_response("encrypted PIR query payload could not be evaluated"),
        _ => unavailable_response(),
    }
}
