//! HTTP handlers for the Ironwood PKI Registry namespace (`/registry/v1/*`).

use std::sync::Arc;

use axum::extract::{Path, Request, State};
use axum::response::Response;
use ironwood_shared::{
    encode_query_response, hex32, parse_query_request, PirBackend, PirError, SessionId,
    P8_PUBLIC_SETUP_BYTES,
};
use pir_control::admission::client_key;

use super::errors::{
    bad_request_response, chunk_json_response, immutable_binary_response, map_json_response,
    no_store_binary_response, not_found_response, overloaded_response, parse_canonical_chunk_id,
    payload_too_large_response, read_bounded_query_body, stale_routing_response,
    unavailable_response,
};
use crate::ironwood::IronwoodHost;

const REGISTRY_MAP_PATH: &str = "/registry/v1/map";

enum RegistryQueryRefusal {
    BadQuery,
    Unavailable,
}

/// Serves `GET /registry/v1/map` with canonical compact JSON, `X-Map-Sha256`,
/// and `Cache-Control: no-store`, or `503` while catching up / unpublished.
pub(super) async fn handle_registry_map(State(host): State<IronwoodHost>) -> Response {
    let Some(registry_engine) = host.registry_engine.as_ref() else {
        return not_found_response("registry product is disabled");
    };
    if host.is_registry_catching_up() {
        return unavailable_response();
    }
    let active_map_payload = {
        let store_guard = host
            .store
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if store_guard.is_registry_catching_up() {
            return unavailable_response();
        }
        if store_guard
            .active_registry()
            .is_some_and(|p| p.map.profile != registry_engine.profile_id())
        {
            return unavailable_response();
        }
        store_guard.read_active_registry_map_json()
    };
    match active_map_payload {
        Ok(Some((map_json_bytes, map_sha256))) => map_json_response(map_json_bytes, map_sha256),
        Ok(None) | Err(_) => unavailable_response(),
    }
}

/// Serves `GET /registry/v1/map/chunks/:chunk_id` with canonical chunk JSON.
/// Chunks whose tables are all `Final` carry `Cache-Control: immutable`; mutable chunks
/// carry `Cache-Control: no-store`.
pub(super) async fn handle_registry_chunk(
    State(host): State<IronwoodHost>,
    Path(chunk_id_raw): Path<String>,
) -> Response {
    if host.is_registry_catching_up() {
        return unavailable_response();
    }
    let Some(chunk_id) = parse_canonical_chunk_id(&chunk_id_raw) else {
        return bad_request_response("malformed unsigned decimal chunk_id");
    };
    let (has_active, chunk_result) = {
        let store_guard = host
            .store
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if store_guard.is_registry_catching_up() {
            return unavailable_response();
        }
        let has_active = store_guard.active_registry().is_some();
        let chunk_result = store_guard.read_active_registry_chunk_json(chunk_id);
        (has_active, chunk_result)
    };
    if !has_active {
        return unavailable_response();
    }
    match chunk_result {
        Ok(Some((chunk_bytes, all_final))) => chunk_json_response(chunk_bytes, all_final),
        Ok(None) => not_found_response("registry map chunk not found"),
        Err(_) => unavailable_response(),
    }
}

/// Serves `GET /registry/v1/rank/:digest` backed by the sorted 36-byte rank index.
/// Wallets must follow up with a private PIR lookup verifying `entry.ek == own_ek`.
pub(super) async fn handle_registry_rank(
    State(host): State<IronwoodHost>,
    Path(digest_hex): Path<String>,
) -> Response {
    if host.is_registry_catching_up() {
        return unavailable_response();
    }
    let Ok(digest) = hex32::decode_hex32(&digest_hex, "digest") else {
        return bad_request_response("malformed 64-character lowercase hex digest");
    };
    let (has_active, rank_result) = {
        let store_guard = host
            .store
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if store_guard.is_registry_catching_up() {
            return unavailable_response();
        }
        let has_active = store_guard.active_registry().is_some();
        let rank_result = store_guard.lookup_active_registry_rank(&digest);
        (has_active, rank_result)
    };
    if !has_active {
        return unavailable_response();
    }
    match rank_result {
        Ok(Some(resp)) => match serde_json::to_vec(&resp) {
            Ok(json_bytes) => chunk_json_response(json_bytes, false),
            Err(_) => unavailable_response(),
        },
        Ok(None) => not_found_response("registry key digest not found"),
        Err(_) => unavailable_response(),
    }
}

/// Serves `GET /registry/v1/public/:session_id` (`45,056 B` immutable setup),
/// returning `400` for malformed hex, `409` for evicted/unknown sessions, or `503`
/// while catching up.
pub(super) async fn handle_registry_public(
    State(host): State<IronwoodHost>,
    Path(session_hex): Path<String>,
) -> Response {
    if host.is_registry_catching_up() {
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
        if store_guard.is_registry_catching_up() {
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
/// Cold LRU table preparation runs outside the store mutex (`spawn_blocking`).
pub(super) async fn handle_registry_query(
    State(host): State<IronwoodHost>,
    request: Request,
) -> Response {
    if host.is_registry_catching_up() {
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

    // Acquire the bounded scratch buffer before any disk read or table preparation.
    let Ok(mut scratch_guard) = host.scratch_pool.try_acquire() else {
        return overloaded_response();
    };

    let (cached_table, prep_job) = {
        let mut store_guard = host
            .store
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if store_guard.is_registry_catching_up() {
            return unavailable_response();
        }
        let Some(active_publication) = store_guard.active_registry() else {
            return unavailable_response();
        };
        let active_map_sha_hex = hex::encode(active_publication.map_sha256);
        match store_guard.get_cached_registry_table(query_header.session_id) {
            Some(prepared) => (Some(prepared), None),
            None => match store_guard.lookup_registry_prep_job(query_header.session_id) {
                Some(job) => (None, Some(job)),
                None => {
                    return stale_routing_response(active_map_sha_hex, REGISTRY_MAP_PATH);
                }
            },
        }
    };

    let Some(registry_engine) = host.registry_engine.clone() else {
        return not_found_response("registry product is disabled");
    };
    let store = Arc::clone(&host.store);
    let session_id = query_header.session_id;
    let evaluation_result = tokio::task::spawn_blocking(move || {
        let _held_client = client_slot;
        let prepared_table = match cached_table {
            Some(prepared) => prepared,
            None => {
                let job = prep_job.ok_or(RegistryQueryRefusal::Unavailable)?;
                let prepared = job
                    .execute(&registry_engine)
                    .map_err(|_| RegistryQueryRefusal::Unavailable)?;
                let mut store_guard = store
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                store_guard.insert_prepared_registry_table(session_id, prepared.clone());
                prepared
            }
        };
        let (_, raw_query_payload) =
            parse_query_request(&query_frame_bytes).map_err(|_| RegistryQueryRefusal::BadQuery)?;
        let table_data = Arc::clone(&prepared_table.data);
        registry_engine
            .evaluate_query(&table_data, raw_query_payload, scratch_guard.as_mut_slice())
            .map_err(|err| match err {
                PirError::InvalidQueryFrame { .. }
                | PirError::Engine { .. }
                | PirError::RowIndexOutOfBounds { .. } => RegistryQueryRefusal::BadQuery,
                _ => RegistryQueryRefusal::Unavailable,
            })
    })
    .await;

    match evaluation_result {
        Ok(Ok(raw_reply_payload)) => match encode_query_response(&query_header, &raw_reply_payload)
        {
            Ok(framed_reply) => no_store_binary_response(framed_reply),
            Err(_) => unavailable_response(),
        },
        Ok(Err(RegistryQueryRefusal::BadQuery)) => {
            bad_request_response("encrypted PIR query payload could not be evaluated")
        }
        Ok(Err(RegistryQueryRefusal::Unavailable)) | Err(_) => unavailable_response(),
    }
}
