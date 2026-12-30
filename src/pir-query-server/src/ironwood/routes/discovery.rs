//! HTTP handlers for the Ironwood Payment Discovery PIR namespace (`/discovery/v1/*`).

use std::sync::Arc;

use axum::extract::{Path, Request, State};
use axum::response::Response;
use ironwood_shared::{
    encode_discovery_reply_frame, hex32, parse_discovery_query_frame, PirBackend, PirError,
    SessionId, DISCOVERY_ENTRY_BYTES, P8_PUBLIC_SETUP_BYTES,
};
use pir_control::admission::client_key;

use super::errors::{
    bad_request_response, chunk_json_response, immutable_binary_response, map_json_response,
    no_store_binary_response, not_found_response, overloaded_response, parse_canonical_chunk_id,
    payload_too_large_response, read_bounded_query_body, stale_routing_response,
    unavailable_response,
};
use crate::ironwood::IronwoodHost;

const DISCOVERY_MAP_PATH: &str = "/discovery/v1/map";

enum DiscoveryQueryRefusal {
    BadQuery,
    Unavailable,
}

/// Serves `GET /discovery/v1/map` with canonical compact JSON, `X-Map-Sha256`,
/// and `Cache-Control: no-store`, or `503` while catching up / unpublished.
pub(super) async fn handle_discovery_map(State(host): State<IronwoodHost>) -> Response {
    let Some(discovery_engine) = host.discovery_engine.as_ref() else {
        return not_found_response("discovery product is disabled");
    };
    if host.is_discovery_catching_up() {
        return unavailable_response();
    }
    let active_map_payload = {
        let store_guard = host
            .store
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if store_guard.is_discovery_catching_up() {
            return unavailable_response();
        }
        if store_guard
            .active_discovery()
            .is_some_and(|p| p.map.profile != discovery_engine.profile_id())
        {
            return unavailable_response();
        }
        store_guard.read_active_discovery_map_json()
    };
    match active_map_payload {
        Ok(Some((map_json_bytes, map_sha256))) => map_json_response(map_json_bytes, map_sha256),
        Ok(None) | Err(_) => unavailable_response(),
    }
}

/// Serves `GET /discovery/v1/map/chunks/:chunk_id` with canonical chunk JSON.
/// Chunks whose spans are all `Final` carry `Cache-Control: immutable`; mutable chunks
/// carry `Cache-Control: no-store`.
pub(super) async fn handle_discovery_chunk(
    State(host): State<IronwoodHost>,
    Path(chunk_id_raw): Path<String>,
) -> Response {
    if host.is_discovery_catching_up() {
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
        if store_guard.is_discovery_catching_up() {
            return unavailable_response();
        }
        let has_active = store_guard.active_discovery().is_some();
        let chunk_result = store_guard.read_active_discovery_chunk_json(chunk_id);
        (has_active, chunk_result)
    };
    if !has_active {
        return unavailable_response();
    }
    match chunk_result {
        Ok(Some((chunk_bytes, all_final))) => chunk_json_response(chunk_bytes, all_final),
        Ok(None) => not_found_response("discovery map chunk not found"),
        Err(_) => unavailable_response(),
    }
}

/// Serves `GET /discovery/v1/spill/:spill_sha256` with the immutable canonical public
/// spill file (`spill_entries_count * 1,858 B`), returning `400` for malformed hex,
/// `409` for evicted/unknown spill digests, or `503` while catching up.
pub(super) async fn handle_discovery_spill(
    State(host): State<IronwoodHost>,
    Path(spill_sha_hex): Path<String>,
) -> Response {
    if host.is_discovery_catching_up() {
        return unavailable_response();
    }
    let Ok(spill_sha256) = hex32::decode_hex32(&spill_sha_hex, "spill_sha256") else {
        return bad_request_response("malformed 64-character lowercase hex spill_sha256");
    };
    let (active_map_sha_hex, spill_lookup) = {
        let store_guard = host
            .store
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if store_guard.is_discovery_catching_up() {
            return unavailable_response();
        }
        let Some(active_publication) = store_guard.active_discovery() else {
            return unavailable_response();
        };
        let active_map_sha_hex = hex::encode(active_publication.map_sha256);
        let spill_lookup = store_guard
            .find_discovery_spill(&spill_sha256)
            .map(|(obj, count)| (store_guard.read_object(obj), count));
        (active_map_sha_hex, spill_lookup)
    };
    match spill_lookup {
        Some((Ok(bytes), count))
            if bytes.len() == (count as usize) * (DISCOVERY_ENTRY_BYTES as usize) =>
        {
            immutable_binary_response(bytes)
        }
        Some(_) => unavailable_response(),
        None => stale_routing_response(active_map_sha_hex, DISCOVERY_MAP_PATH),
    }
}

/// Serves `GET /discovery/v1/setup/:session_id` (`45,056 B` immutable setup),
/// returning `400` for malformed hex, `409` for evicted/unknown sessions, or `503`
/// while catching up.
pub(super) async fn handle_discovery_setup(
    State(host): State<IronwoodHost>,
    Path(session_hex): Path<String>,
) -> Response {
    if host.is_discovery_catching_up() {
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
        if store_guard.is_discovery_catching_up() {
            return unavailable_response();
        }
        let Some(active_publication) = store_guard.active_discovery() else {
            return unavailable_response();
        };
        let active_map_sha_hex = hex::encode(active_publication.map_sha256);
        let setup_lookup = store_guard
            .find_discovery_session(session_id)
            .map(|segment| store_guard.read_object(&segment.setup_object));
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

/// Evaluates `POST /discovery/v1/query/:session_id` (`28,212 B` `ZDQ1` request ->
/// `10,292 B` `ZDQ1` reply) under bounded per-client and scan scratch admission.
/// Cold LRU table preparation runs outside the store mutex (`spawn_blocking`).
pub(super) async fn handle_discovery_query(
    State(host): State<IronwoodHost>,
    Path(session_hex): Path<String>,
    request: Request,
) -> Response {
    if host.is_discovery_catching_up() {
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

    // Acquire the bounded scratch buffer before any disk read or table preparation.
    let Ok(mut scratch_guard) = host.scratch_pool.try_acquire() else {
        return overloaded_response();
    };

    let (cached_table, prep_job) = {
        let mut store_guard = host
            .store
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if store_guard.is_discovery_catching_up() {
            return unavailable_response();
        }
        let Some(active_publication) = store_guard.active_discovery() else {
            return unavailable_response();
        };
        let active_map_sha_hex = hex::encode(active_publication.map_sha256);
        match store_guard.get_cached_discovery_table(session_id) {
            Some(prepared) => (Some(prepared), None),
            None => match store_guard.lookup_discovery_prep_job(session_id) {
                Some(job) => (None, Some(job)),
                None => {
                    return stale_routing_response(active_map_sha_hex, DISCOVERY_MAP_PATH);
                }
            },
        }
    };

    let Some(discovery_engine) = host.discovery_engine.clone() else {
        return not_found_response("discovery product is disabled");
    };
    let store = Arc::clone(&host.store);
    let evaluation_result = tokio::task::spawn_blocking(move || {
        let _held_client = client_slot;
        let prepared_table = match cached_table {
            Some(prepared) => prepared,
            None => {
                let job = prep_job.ok_or(DiscoveryQueryRefusal::Unavailable)?;
                let prepared = job
                    .execute(&discovery_engine)
                    .map_err(|_| DiscoveryQueryRefusal::Unavailable)?;
                let mut store_guard = store
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                store_guard.insert_prepared_discovery_table(session_id, prepared.clone());
                prepared
            }
        };
        let (_, raw_query_payload) = parse_discovery_query_frame(&query_frame_bytes, session_id)
            .map_err(|_| DiscoveryQueryRefusal::BadQuery)?;
        let table_data = Arc::clone(&prepared_table.data);
        discovery_engine
            .evaluate_query(&table_data, raw_query_payload, scratch_guard.as_mut_slice())
            .map_err(|err| match err {
                PirError::InvalidQueryFrame { .. }
                | PirError::Engine { .. }
                | PirError::RowIndexOutOfBounds { .. } => DiscoveryQueryRefusal::BadQuery,
                _ => DiscoveryQueryRefusal::Unavailable,
            })
    })
    .await;

    match evaluation_result {
        Ok(Ok(raw_reply_payload)) => {
            match encode_discovery_reply_frame(&query_header, &raw_reply_payload) {
                Ok(framed_reply) => no_store_binary_response(framed_reply),
                Err(_) => unavailable_response(),
            }
        }
        Ok(Err(DiscoveryQueryRefusal::BadQuery)) => {
            bad_request_response("encrypted discovery PIR query payload could not be evaluated")
        }
        Ok(Err(DiscoveryQueryRefusal::Unavailable)) | Err(_) => unavailable_response(),
    }
}
