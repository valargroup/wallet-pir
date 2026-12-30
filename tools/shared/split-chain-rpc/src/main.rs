//! Fail-closed split-chain JSON-RPC proxy.
//!
//! Serves heights `0..=fork_height` from a read-only Zakura archive RocksDB
//! secondary instance and heights `fork_height + 1..` from an upstream devnet
//! JSON-RPC endpoint. Refuses all JSON-RPC requests (`503`) unless both sources
//! agree on the pinned genesis hash, the pinned `fork_height` hash, and the
//! `fork_height + 1` block's `previousblockhash`.

use axum::{
    extract::State,
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use clap::{Parser, ValueEnum};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::{Arc, RwLock},
    time::{Duration, Instant},
};
use zakura_server_chain::{
    hash,
    transparent::state::{BlockSummary, StateError, StateReader},
    Network,
};

#[derive(Clone, Copy, Debug, ValueEnum)]
enum CliNetwork {
    Mainnet,
    Testnet,
}

impl From<CliNetwork> for Network {
    fn from(value: CliNetwork) -> Self {
        match value {
            CliNetwork::Mainnet => Self::Mainnet,
            CliNetwork::Testnet => Self::Testnet,
        }
    }
}

#[derive(Parser, Debug)]
#[command(name = "split-chain-rpc")]
struct Args {
    #[arg(long, default_value = "0.0.0.0:8232")]
    listen: SocketAddr,
    /// Path to the Zakura node's `[state] cache_dir` (opened strictly read-only as a secondary).
    #[arg(long)]
    state_dir: PathBuf,
    #[arg(long, value_enum, default_value_t = CliNetwork::Testnet)]
    network: CliNetwork,
    /// Highest height served from the local read-only RocksDB archive.
    #[arg(long)]
    fork_height: u64,
    /// Pinned 64-hex display hash expected at `fork_height` on BOTH local and upstream sources.
    #[arg(long)]
    fork_hash: String,
    /// Upstream devnet JSON-RPC URL serving `fork_height + 1` and tip/mempool methods.
    #[arg(long)]
    devnet_rpc_url: String,
    /// Optional devnet status JSON URL exposing `network.generation` (e.g. `/api/status`).
    #[arg(long)]
    status_url: Option<String>,
    /// Periodic fork-boundary & generation re-verification interval in seconds.
    #[arg(long, default_value_t = 15)]
    reverify_secs: u64,
    /// Reopen the RocksDB secondary instance after this many seconds so primary compaction
    /// cannot invalidate held table files.
    #[arg(long, default_value_t = 900)]
    refresh_secondary_secs: u64,
    /// When set, `getrawmempool` returns an empty mempool (`[]` or `{}`) if the upstream
    /// read-only RPC rejects it with HTTP 403 Forbidden. All block/header/tx and fork-boundary
    /// checks remain strictly fail-closed.
    #[arg(long, default_value_t = false)]
    empty_mempool_on_forbidden: bool,
    /// Maximum concurrent in-flight HTTP requests forwarded to the upstream devnet RPC.
    /// Bounds post-fork bursts without throttling local pre-fork RocksDB reads.
    #[arg(long, default_value_t = 8)]
    upstream_max_concurrency: usize,
}

#[derive(Clone, Debug)]
struct ForkPin {
    fork_height: u64,
    fork_hash: [u8; 32],
    fork_hash_display: String,
    genesis_hash_display: String,
}

impl ForkPin {
    fn new(network: Network, fork_height: u64, fork_hash_hex: &str) -> Result<Self, String> {
        let fork_hash = hash::parse_display(fork_hash_hex)
            .map_err(|e| format!("invalid pinned fork hash {fork_hash_hex}: {e}"))?;
        Ok(Self {
            fork_height,
            fork_hash,
            fork_hash_display: hash::display(&fork_hash),
            genesis_hash_display: hash::display(&network.genesis_hash()),
        })
    }
}

trait LocalArchive: Send + Sync {
    fn block_hash(&self, height: u64) -> Result<[u8; 32], String>;
    fn block_height(&self, hash: [u8; 32]) -> Result<Option<u64>, String>;
    fn raw_block_by_height(&self, height: u64) -> Result<Vec<u8>, String>;
    fn raw_transaction_up_to_height(
        &self,
        txid: [u8; 32],
        max_height: u64,
    ) -> Result<Option<Vec<u8>>, String>;
    fn block_summary(&self, height: u64) -> Result<BlockSummary, String>;
    fn refresh(&self) -> Result<(), String> {
        Ok(())
    }
}

struct RocksDbArchive {
    state_dir: PathBuf,
    network: Network,
    reader: RwLock<StateReader>,
}

impl RocksDbArchive {
    fn open(state_dir: &Path, network: Network) -> Result<Self, StateError> {
        let reader = StateReader::open(state_dir, network)?;
        Ok(Self {
            state_dir: state_dir.to_path_buf(),
            network,
            reader: RwLock::new(reader),
        })
    }

    fn read_with_retry<T>(
        &self,
        op: impl Fn(&StateReader) -> Result<T, StateError>,
    ) -> Result<T, String> {
        let first = {
            let guard = self.reader.read().map_err(|_| "archive lock poisoned")?;
            op(&guard)
        };
        match first {
            Ok(val) => Ok(val),
            Err(StateError::MissingBlock(h)) => Err(StateError::MissingBlock(h).to_string()),
            Err(err) => {
                tracing::warn!(%err, "reopening RocksDB secondary instance after read error");
                self.refresh()?;
                let guard = self.reader.read().map_err(|_| "archive lock poisoned")?;
                op(&guard).map_err(|e| e.to_string())
            }
        }
    }
}

impl LocalArchive for RocksDbArchive {
    fn block_hash(&self, height: u64) -> Result<[u8; 32], String> {
        self.read_with_retry(|r| r.block_hash(height))
    }

    fn block_height(&self, hash: [u8; 32]) -> Result<Option<u64>, String> {
        let guard = self.reader.read().map_err(|_| "archive lock poisoned")?;
        Ok(guard.block_height(hash))
    }

    fn raw_block_by_height(&self, height: u64) -> Result<Vec<u8>, String> {
        self.read_with_retry(|r| r.raw_block_by_height(height))
    }

    fn raw_transaction_up_to_height(
        &self,
        txid: [u8; 32],
        max_height: u64,
    ) -> Result<Option<Vec<u8>>, String> {
        self.read_with_retry(|r| r.raw_transaction_up_to_height(txid, max_height))
    }

    fn block_summary(&self, height: u64) -> Result<BlockSummary, String> {
        self.read_with_retry(|r| r.block_summary(height))
    }

    fn refresh(&self) -> Result<(), String> {
        let fresh = StateReader::open(&self.state_dir, self.network).map_err(|e| e.to_string())?;
        let mut guard = self.reader.write().map_err(|_| "archive lock poisoned")?;
        *guard = fresh;
        Ok(())
    }
}

#[derive(Clone, Debug, Serialize)]
struct GateSnapshot {
    ready: bool,
    fork_height: u64,
    fork_hash: String,
    genesis_hash: String,
    devnet_tip: Option<u64>,
    initial_generation: Option<String>,
    current_generation: Option<String>,
    generation_changed: bool,
    last_error: Option<String>,
}

#[derive(Clone)]
struct AppState {
    pin: ForkPin,
    archive: Arc<dyn LocalArchive>,
    client: reqwest::Client,
    devnet_rpc_url: String,
    status_url: Option<String>,
    empty_mempool_on_forbidden: bool,
    upstream_limit: Arc<tokio::sync::Semaphore>,
    gate: Arc<RwLock<GateSnapshot>>,
}

#[derive(Deserialize)]
struct RpcEnvelope<T> {
    result: Option<T>,
    error: Option<Value>,
}

#[derive(Deserialize)]
struct BlockHeaderResult {
    previousblockhash: Option<String>,
}

#[derive(Deserialize)]
struct DevnetStatus {
    network: Option<DevnetNetworkStatus>,
}

#[derive(Deserialize)]
struct DevnetNetworkStatus {
    generation: Option<String>,
}

impl AppState {
    fn new(
        pin: ForkPin,
        archive: Arc<dyn LocalArchive>,
        devnet_rpc_url: String,
        status_url: Option<String>,
        empty_mempool_on_forbidden: bool,
        upstream_max_concurrency: usize,
    ) -> Result<Self, String> {
        let client = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(10))
            .timeout(Duration::from_secs(60))
            .pool_max_idle_per_host(upstream_max_concurrency.max(1))
            .build()
            .map_err(|e| e.to_string())?;
        let initial = GateSnapshot {
            ready: false,
            fork_height: pin.fork_height,
            fork_hash: pin.fork_hash_display.clone(),
            genesis_hash: pin.genesis_hash_display.clone(),
            devnet_tip: None,
            initial_generation: None,
            current_generation: None,
            generation_changed: false,
            last_error: Some("initial split-boundary verification pending".into()),
        };
        Ok(Self {
            pin,
            archive,
            client,
            devnet_rpc_url,
            status_url,
            empty_mempool_on_forbidden,
            upstream_limit: Arc::new(tokio::sync::Semaphore::new(upstream_max_concurrency.max(1))),
            gate: Arc::new(RwLock::new(initial)),
        })
    }

    async fn upstream_call<T: for<'de> Deserialize<'de>>(
        &self,
        method: &str,
        params: Value,
    ) -> Result<T, String> {
        let body = json!({
            "jsonrpc": "2.0",
            "id": "split-verify",
            "method": method,
            "params": params,
        });
        let resp = self
            .client
            .post(&self.devnet_rpc_url)
            .json(&body)
            .send()
            .await
            .map_err(|e| format!("upstream {method} request failed: {e}"))?;
        if !resp.status().is_success() {
            return Err(format!("upstream {method} HTTP {}", resp.status()));
        }
        let env: RpcEnvelope<T> = resp
            .json()
            .await
            .map_err(|e| format!("upstream {method} decode failed: {e}"))?;
        if let Some(err) = env.error {
            return Err(format!("upstream {method} RPC error: {err}"));
        }
        env.result
            .ok_or_else(|| format!("upstream {method} returned null result"))
    }

    async fn poll_generation(&self) -> Result<Option<String>, String> {
        let Some(url) = &self.status_url else {
            return Ok(None);
        };
        let resp = self
            .client
            .get(url)
            .send()
            .await
            .map_err(|e| format!("status endpoint failed: {e}"))?;
        if !resp.status().is_success() {
            return Err(format!("status endpoint HTTP {}", resp.status()));
        }
        let parsed: DevnetStatus = resp
            .json()
            .await
            .map_err(|e| format!("status decode failed: {e}"))?;
        Ok(parsed.network.and_then(|n| n.generation))
    }

    /// Re-verifies every fail-closed fork-boundary invariant against both local
    /// RocksDB and upstream devnet RPC, and refreshes `network.generation`.
    async fn verify_boundary(&self) -> GateSnapshot {
        let result: Result<(u64, Option<String>), String> = async {
            let archive = Arc::clone(&self.archive);
            let fork_height = self.pin.fork_height;
            let (local_genesis, local_fork) = tokio::task::spawn_blocking(move || {
                let g = archive.block_hash(0)?;
                let f = archive.block_hash(fork_height)?;
                Ok::<_, String>((g, f))
            })
            .await
            .map_err(|e| format!("local archive task failed: {e}"))??;

            let local_genesis_hex = hash::display(&local_genesis);
            if local_genesis_hex != self.pin.genesis_hash_display {
                return Err(format!(
                    "local archive genesis mismatch: got {local_genesis_hex}, expected {}",
                    self.pin.genesis_hash_display
                ));
            }
            if local_fork != self.pin.fork_hash {
                return Err(format!(
                    "local archive fork hash mismatch at {}: got {}, expected {}",
                    self.pin.fork_height,
                    hash::display(&local_fork),
                    self.pin.fork_hash_display
                ));
            }

            let upstream_genesis: String = self.upstream_call("getblockhash", json!([0])).await?;
            if !upstream_genesis.eq_ignore_ascii_case(&self.pin.genesis_hash_display) {
                return Err(format!(
                    "devnet genesis mismatch: got {upstream_genesis}, expected {}",
                    self.pin.genesis_hash_display
                ));
            }

            let upstream_fork: String = self
                .upstream_call("getblockhash", json!([self.pin.fork_height]))
                .await?;
            if !upstream_fork.eq_ignore_ascii_case(&self.pin.fork_hash_display) {
                return Err(format!(
                    "devnet fork hash mismatch at {}: got {upstream_fork}, expected {}",
                    self.pin.fork_height, self.pin.fork_hash_display
                ));
            }

            let next_height = self.pin.fork_height + 1;
            let next_hash: String = self
                .upstream_call("getblockhash", json!([next_height]))
                .await?;
            let next_header: BlockHeaderResult = self
                .upstream_call("getblockheader", json!([next_hash, true]))
                .await?;
            let prev = next_header.previousblockhash.as_deref().unwrap_or_default();
            if !prev.eq_ignore_ascii_case(&self.pin.fork_hash_display) {
                return Err(format!(
                    "devnet block {next_height} previousblockhash mismatch: got {prev}, expected {}",
                    self.pin.fork_hash_display
                ));
            }

            let tip: u64 = self.upstream_call("getblockcount", json!([])).await?;
            if tip < next_height {
                return Err(format!(
                    "devnet tip {tip} is below fork+1 height {next_height}"
                ));
            }

            let generation = self.poll_generation().await?;
            Ok((tip, generation))
        }
        .await;

        let mut guard = self.gate.write().expect("gate lock poisoned");
        match result {
            Ok((tip, generation)) => {
                if guard.initial_generation.is_none() {
                    guard.initial_generation = generation.clone();
                }
                if let Some(ref cur) = generation {
                    guard.current_generation = Some(cur.clone());
                    if let Some(ref init) = guard.initial_generation {
                        guard.generation_changed = cur != init;
                    }
                }
                guard.ready = true;
                guard.devnet_tip = Some(tip);
                guard.last_error = None;
            }
            Err(err) => {
                tracing::error!(%err, "split-chain boundary check FAILED — failing closed");
                guard.ready = false;
                guard.last_error = Some(err);
            }
        }
        guard.clone()
    }
}

fn rpc_error(id: Value, code: i64, message: impl Into<String>) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "result": Value::Null,
        "error": { "code": code, "message": message.into() },
    })
}

fn rpc_ok(id: Value, result: Value) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "result": result,
        "error": Value::Null,
    })
}

fn parse_height_param(val: &Value) -> Option<u64> {
    val.as_u64()
        .or_else(|| val.as_str().and_then(|s| s.parse::<u64>().ok()))
}

fn parse_verbosity(val: Option<&Value>, default_val: u64) -> u64 {
    match val {
        None => default_val,
        Some(Value::Number(n)) => n.as_u64().unwrap_or(default_val),
        Some(Value::Bool(b)) => u64::from(*b),
        _ => default_val,
    }
}

fn format_trees(summary: &BlockSummary) -> Value {
    let mut trees = serde_json::Map::new();
    if let Some(sz) = summary.sapling_tree_size {
        trees.insert("sapling".into(), json!({ "size": sz }));
    }
    if let Some(sz) = summary.orchard_tree_size {
        trees.insert("orchard".into(), json!({ "size": sz }));
    }
    if let Some(sz) = summary.ironwood_tree_size {
        trees.insert("ironwood".into(), json!({ "size": sz }));
    }
    Value::Object(trees)
}

enum RouteResult {
    Local(Value),
    Forward(Value),
}

async fn try_handle_local(state: &AppState, req: Value) -> RouteResult {
    let id = req.get("id").cloned().unwrap_or(Value::Null);
    let Some(method) = req.get("method").and_then(Value::as_str) else {
        return RouteResult::Forward(req);
    };
    let params = req
        .get("params")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let fork_height = state.pin.fork_height;

    match method {
        "getblockhash" => {
            let Some(height) = params.first().and_then(parse_height_param) else {
                return RouteResult::Forward(req);
            };
            if height > fork_height {
                return RouteResult::Forward(req);
            }
            let archive = Arc::clone(&state.archive);
            let res = tokio::task::spawn_blocking(move || archive.block_hash(height)).await;
            match res {
                Ok(Ok(h)) => RouteResult::Local(rpc_ok(id, json!(hash::display(&h)))),
                Ok(Err(e)) => RouteResult::Local(rpc_error(id, -8, e)),
                Err(e) => RouteResult::Local(rpc_error(id, -32603, e.to_string())),
            }
        }
        "getblock" => {
            let Some(target) = params.first() else {
                return RouteResult::Forward(req);
            };
            let verbosity = parse_verbosity(params.get(1), 1);
            let resolved_height = if let Some(h) = parse_height_param(target) {
                if h > fork_height {
                    return RouteResult::Forward(req);
                }
                Some(h)
            } else if let Some(hex_str) = target.as_str() {
                if hex_str.len() == 64 {
                    if let Ok(block_hash) = hash::parse_display(hex_str) {
                        let archive = Arc::clone(&state.archive);
                        match tokio::task::spawn_blocking(move || archive.block_height(block_hash))
                            .await
                        {
                            Ok(Ok(Some(h))) if h <= fork_height => Some(h),
                            _ => None,
                        }
                    } else {
                        None
                    }
                } else {
                    None
                }
            } else {
                None
            };

            let Some(height) = resolved_height else {
                return RouteResult::Forward(req);
            };
            let archive = Arc::clone(&state.archive);
            let res = tokio::task::spawn_blocking(move || match verbosity {
                0 => {
                    let raw = archive.raw_block_by_height(height)?;
                    Ok::<Value, String>(json!(hex::encode(raw)))
                }
                1 => {
                    let summary = archive.block_summary(height)?;
                    let txs: Vec<String> = summary.txids.iter().map(hash::display).collect();
                    Ok(json!({
                        "hash": hash::display(&summary.hash),
                        "height": summary.height,
                        "previousblockhash": hash::display(&summary.parent),
                        "time": summary.time,
                        "tx": txs,
                        "trees": format_trees(&summary),
                    }))
                }
                _ => {
                    let summary = archive.block_summary(height)?;
                    let mut txs = Vec::with_capacity(summary.txids.len());
                    for txid in &summary.txids {
                        let raw = archive
                            .raw_transaction_up_to_height(*txid, height)?
                            .ok_or_else(|| {
                                format!(
                                    "missing transaction {} in block {height}",
                                    hash::display(txid)
                                )
                            })?;
                        txs.push(json!({
                            "txid": hash::display(txid),
                            "hex": hex::encode(raw),
                        }));
                    }
                    Ok(json!({
                        "hash": hash::display(&summary.hash),
                        "height": summary.height,
                        "previousblockhash": hash::display(&summary.parent),
                        "time": summary.time,
                        "tx": txs,
                        "trees": format_trees(&summary),
                    }))
                }
            })
            .await;

            match res {
                Ok(Ok(val)) => RouteResult::Local(rpc_ok(id, val)),
                Ok(Err(e)) => RouteResult::Local(rpc_error(id, -5, e)),
                Err(e) => RouteResult::Local(rpc_error(id, -32603, e.to_string())),
            }
        }
        "getblockheader" => {
            let Some(hex_str) = params.first().and_then(Value::as_str) else {
                return RouteResult::Forward(req);
            };
            let verbose = params.get(1).and_then(Value::as_bool).unwrap_or(true);
            if !verbose || hex_str.len() != 64 {
                return RouteResult::Forward(req);
            }
            let Ok(block_hash) = hash::parse_display(hex_str) else {
                return RouteResult::Forward(req);
            };
            let archive = Arc::clone(&state.archive);
            let res = tokio::task::spawn_blocking(move || {
                let Some(height) = archive.block_height(block_hash)? else {
                    return Ok::<Option<Value>, String>(None);
                };
                if height > fork_height {
                    return Ok(None);
                }
                let summary = archive.block_summary(height)?;
                Ok(Some(json!({
                    "hash": hash::display(&summary.hash),
                    "height": summary.height,
                    "previousblockhash": hash::display(&summary.parent),
                    "time": summary.time,
                })))
            })
            .await;
            match res {
                Ok(Ok(Some(val))) => RouteResult::Local(rpc_ok(id, val)),
                Ok(Ok(None)) => RouteResult::Forward(req),
                Ok(Err(e)) => RouteResult::Local(rpc_error(id, -5, e)),
                Err(e) => RouteResult::Local(rpc_error(id, -32603, e.to_string())),
            }
        }
        "getrawtransaction" => {
            let Some(txid_str) = params.first().and_then(Value::as_str) else {
                return RouteResult::Forward(req);
            };
            let verbosity = parse_verbosity(params.get(1), 0);
            if verbosity != 0 || txid_str.len() != 64 {
                return RouteResult::Forward(req);
            }
            let Ok(txid) = hash::parse_display(txid_str) else {
                return RouteResult::Forward(req);
            };
            let archive = Arc::clone(&state.archive);
            let res = tokio::task::spawn_blocking(move || {
                archive.raw_transaction_up_to_height(txid, fork_height)
            })
            .await;
            match res {
                Ok(Ok(Some(raw))) => RouteResult::Local(rpc_ok(id, json!(hex::encode(raw)))),
                Ok(Ok(None)) => RouteResult::Forward(req),
                Ok(Err(e)) => RouteResult::Local(rpc_error(id, -5, e)),
                Err(e) => RouteResult::Local(rpc_error(id, -32603, e.to_string())),
            }
        }
        "getrawmempool" if state.empty_mempool_on_forbidden => {
            let verbose = params.first().and_then(Value::as_bool).unwrap_or(false);
            match forward_upstream(state, &req).await {
                Ok(resp) => RouteResult::Local(resp),
                Err(err) if err.contains("403 Forbidden") => {
                    let empty = if verbose { json!({}) } else { json!([]) };
                    RouteResult::Local(rpc_ok(id, empty))
                }
                Err(err) => RouteResult::Local(rpc_error(id, -32098, err)),
            }
        }
        _ => RouteResult::Forward(req),
    }
}

async fn forward_upstream(state: &AppState, payload: &Value) -> Result<Value, String> {
    let _permit = state
        .upstream_limit
        .acquire()
        .await
        .map_err(|e| format!("upstream semaphore closed: {e}"))?;
    let mut last_err = String::new();
    for attempt in 0..3u32 {
        let resp = match state
            .client
            .post(&state.devnet_rpc_url)
            .json(payload)
            .send()
            .await
        {
            Ok(resp) => resp,
            Err(e) => {
                last_err = format!("upstream request failed: {e}");
                if attempt < 2 {
                    tokio::time::sleep(Duration::from_millis(200 * u64::from(attempt + 1))).await;
                    continue;
                }
                return Err(last_err);
            }
        };
        let status = resp.status();
        let body = resp
            .text()
            .await
            .map_err(|e| format!("upstream read failed: {e}"))?;
        if status.is_success() {
            return serde_json::from_str(&body)
                .map_err(|e| format!("upstream JSON decode failed: {e}"));
        }
        last_err = format!("upstream HTTP {status}: {body}");
        let retryable = matches!(
            status,
            StatusCode::TOO_MANY_REQUESTS
                | StatusCode::BAD_GATEWAY
                | StatusCode::SERVICE_UNAVAILABLE
                | StatusCode::GATEWAY_TIMEOUT
        );
        if retryable && attempt < 2 {
            tokio::time::sleep(Duration::from_millis(250 * u64::from(attempt + 1))).await;
            continue;
        }
        return Err(last_err);
    }
    Err(last_err)
}

async fn rpc_handler(State(state): State<AppState>, Json(payload): Json<Value>) -> Response {
    let gate = state.gate.read().expect("gate lock poisoned").clone();
    if !gate.ready {
        let msg = format!(
            "fail-closed: split-chain boundary unverified ({})",
            gate.last_error.as_deref().unwrap_or("not ready")
        );
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(rpc_error(Value::Null, -32099, msg)),
        )
            .into_response();
    }

    match payload {
        Value::Array(items) => {
            if items.is_empty() {
                return (StatusCode::OK, Json(Value::Array(vec![]))).into_response();
            }
            let mut results: Vec<Option<Value>> = vec![None; items.len()];
            let mut upstream_indices = Vec::new();
            let mut upstream_reqs = Vec::new();

            for (idx, item) in items.into_iter().enumerate() {
                match try_handle_local(&state, item).await {
                    RouteResult::Local(resp) => results[idx] = Some(resp),
                    RouteResult::Forward(req) => {
                        upstream_indices.push(idx);
                        upstream_reqs.push(req);
                    }
                }
            }

            if !upstream_reqs.is_empty() {
                match forward_upstream(&state, &Value::Array(upstream_reqs)).await {
                    Ok(Value::Array(resp_items)) if resp_items.len() == upstream_indices.len() => {
                        for (idx, resp) in upstream_indices.into_iter().zip(resp_items) {
                            results[idx] = Some(resp);
                        }
                    }
                    Ok(_) => {
                        return (
                            StatusCode::BAD_GATEWAY,
                            Json(rpc_error(
                                Value::Null,
                                -32098,
                                "upstream batch length mismatch",
                            )),
                        )
                            .into_response();
                    }
                    Err(e) => {
                        return (
                            StatusCode::BAD_GATEWAY,
                            Json(rpc_error(Value::Null, -32098, e)),
                        )
                            .into_response();
                    }
                }
            }

            let out = results.into_iter().flatten().collect();
            (StatusCode::OK, Json(Value::Array(out))).into_response()
        }
        other => match try_handle_local(&state, other).await {
            RouteResult::Local(resp) => (StatusCode::OK, Json(resp)).into_response(),
            RouteResult::Forward(req) => match forward_upstream(&state, &req).await {
                Ok(resp) => (StatusCode::OK, Json(resp)).into_response(),
                Err(e) => (
                    StatusCode::BAD_GATEWAY,
                    Json(rpc_error(
                        req.get("id").cloned().unwrap_or(Value::Null),
                        -32098,
                        e,
                    )),
                )
                    .into_response(),
            },
        },
    }
}

async fn health_handler(State(state): State<AppState>) -> Response {
    let snapshot = state.gate.read().expect("gate lock poisoned").clone();
    let status = if snapshot.ready {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    (status, Json(snapshot)).into_response()
}

fn router(state: AppState) -> Router {
    Router::new()
        .route("/", post(rpc_handler))
        .route("/rpc", post(rpc_handler))
        .route("/healthz", get(health_handler))
        .route("/generation", get(health_handler))
        .with_state(state)
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    let args = Args::parse();
    let network: Network = args.network.into();
    let pin = ForkPin::new(network, args.fork_height, &args.fork_hash)?;

    tracing::info!(
        state_dir = %args.state_dir.display(),
        ?network,
        fork_height = pin.fork_height,
        fork_hash = %pin.fork_hash_display,
        devnet_rpc = %args.devnet_rpc_url,
        "opening Zakura archive RocksDB read-only secondary"
    );
    let archive = Arc::new(RocksDbArchive::open(&args.state_dir, network)?);
    let state = AppState::new(
        pin,
        archive,
        args.devnet_rpc_url,
        args.status_url,
        args.empty_mempool_on_forbidden,
        args.upstream_max_concurrency,
    )?;

    let initial = state.verify_boundary().await;
    if !initial.ready {
        tracing::error!(
            error = ?initial.last_error,
            "initial split-boundary check failed; staying FAIL-CLOSED until resolved"
        );
    } else {
        tracing::info!(
            devnet_tip = ?initial.devnet_tip,
            generation = ?initial.current_generation,
            "split-chain boundary verified; serving"
        );
    }

    let bg = state.clone();
    let reverify_every = Duration::from_secs(args.reverify_secs.max(5));
    let refresh_every = Duration::from_secs(args.refresh_secondary_secs.max(60));
    tokio::spawn(async move {
        let mut last_refresh = Instant::now();
        loop {
            tokio::time::sleep(reverify_every).await;
            if last_refresh.elapsed() >= refresh_every {
                let archive = Arc::clone(&bg.archive);
                match tokio::task::spawn_blocking(move || archive.refresh()).await {
                    Ok(Ok(())) => tracing::info!("refreshed RocksDB secondary snapshot"),
                    Ok(Err(e)) => tracing::warn!(%e, "RocksDB secondary refresh failed"),
                    Err(e) => tracing::warn!(%e, "RocksDB secondary refresh task failed"),
                }
                last_refresh = Instant::now();
            }
            let snap = bg.verify_boundary().await;
            if snap.generation_changed {
                tracing::warn!(
                    initial = ?snap.initial_generation,
                    current = ?snap.current_generation,
                    "devnet network.generation changed"
                );
            }
        }
    });

    let listener = tokio::net::TcpListener::bind(args.listen).await?;
    tracing::info!(listen = %args.listen, "split-chain-rpc listening");
    axum::serve(listener, router(state)).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tower::ServiceExt;

    struct MockArchive {
        hashes: HashMap<u64, [u8; 32]>,
        raw_blocks: HashMap<u64, Vec<u8>>,
        txs: HashMap<[u8; 32], (u64, Vec<u8>)>,
        local_hits: AtomicUsize,
    }

    impl LocalArchive for MockArchive {
        fn block_hash(&self, height: u64) -> Result<[u8; 32], String> {
            self.local_hits.fetch_add(1, Ordering::Relaxed);
            self.hashes
                .get(&height)
                .copied()
                .ok_or_else(|| format!("missing height {height}"))
        }

        fn block_height(&self, hash: [u8; 32]) -> Result<Option<u64>, String> {
            Ok(self
                .hashes
                .iter()
                .find_map(|(h, candidate)| (*candidate == hash).then_some(*h)))
        }

        fn raw_block_by_height(&self, height: u64) -> Result<Vec<u8>, String> {
            self.local_hits.fetch_add(1, Ordering::Relaxed);
            self.raw_blocks
                .get(&height)
                .cloned()
                .ok_or_else(|| format!("missing raw block {height}"))
        }

        fn raw_transaction_up_to_height(
            &self,
            txid: [u8; 32],
            max_height: u64,
        ) -> Result<Option<Vec<u8>>, String> {
            self.local_hits.fetch_add(1, Ordering::Relaxed);
            Ok(self
                .txs
                .get(&txid)
                .filter(|(h, _)| *h <= max_height)
                .map(|(_, bytes)| bytes.clone()))
        }

        fn block_summary(&self, height: u64) -> Result<BlockSummary, String> {
            self.local_hits.fetch_add(1, Ordering::Relaxed);
            let h = self.block_hash(height)?;
            Ok(BlockSummary {
                height,
                hash: h,
                parent: [0u8; 32],
                time: 1_798_408_700,
                sapling_tree_size: Some(10),
                orchard_tree_size: Some(20),
                ironwood_tree_size: Some(1234),
                txids: vec![],
            })
        }
    }

    struct MockUpstream {
        fork_height: u64,
        genesis_hex: String,
        fork_hex: String,
        next_hex: String,
        next_prev_hex: String,
        generation: RwLock<String>,
        upstream_hits: AtomicUsize,
    }

    async fn spawn_mock_upstream(mock: Arc<MockUpstream>) -> String {
        let app = Router::new()
            .route(
                "/rpc",
                post({
                    let mock = Arc::clone(&mock);
                    move |Json(payload): Json<Value>| {
                        let mock = Arc::clone(&mock);
                        async move {
                            let handle_one = |item: &Value| -> Value {
                                mock.upstream_hits.fetch_add(1, Ordering::Relaxed);
                                let id = item.get("id").cloned().unwrap_or(Value::Null);
                                let method = item["method"].as_str().unwrap_or_default();
                                let params = item["params"].as_array().cloned().unwrap_or_default();
                                match method {
                                    "getblockcount" => rpc_ok(id, json!(mock.fork_height + 10)),
                                    "getblockhash" => {
                                        let h = params[0].as_u64().unwrap();
                                        let val = if h == 0 {
                                            mock.genesis_hex.clone()
                                        } else if h == mock.fork_height {
                                            mock.fork_hex.clone()
                                        } else if h == mock.fork_height + 1 {
                                            mock.next_hex.clone()
                                        } else {
                                            format!("{h:064x}")
                                        };
                                        rpc_ok(id, json!(val))
                                    }
                                    "getblockheader" => rpc_ok(
                                        id,
                                        json!({
                                            "height": mock.fork_height + 1,
                                            "hash": mock.next_hex,
                                            "previousblockhash": mock.next_prev_hex,
                                        }),
                                    ),
                                    "getblock" => rpc_ok(id, json!("deadbeef")),
                                    _ => rpc_error(id, -32601, "unsupported"),
                                }
                            };
                            match payload {
                                Value::Array(items) => (
                                    StatusCode::OK,
                                    Json(Value::Array(items.iter().map(handle_one).collect())),
                                )
                                    .into_response(),
                                single => {
                                    if single.get("method").and_then(Value::as_str)
                                        == Some("getrawmempool")
                                    {
                                        return (
                                            StatusCode::FORBIDDEN,
                                            Json(json!({"error": "forbidden"})),
                                        )
                                            .into_response();
                                    }
                                    (StatusCode::OK, Json(handle_one(&single))).into_response()
                                }
                            }
                        }
                    }
                }),
            )
            .route(
                "/api/status",
                get({
                    let mock = Arc::clone(&mock);
                    move || {
                        let mock = Arc::clone(&mock);
                        async move {
                            let gen = mock.generation.read().unwrap().clone();
                            Json(json!({ "network": { "generation": gen } }))
                        }
                    }
                }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        format!("http://{addr}")
    }

    fn base_archive(fork_height: u64, fork_hash: [u8; 32]) -> Arc<MockArchive> {
        let mut hashes = HashMap::new();
        hashes.insert(0, Network::Testnet.genesis_hash());
        hashes.insert(fork_height, fork_hash);
        hashes.insert(fork_height - 1, [0x22; 32]);
        let mut raw_blocks = HashMap::new();
        raw_blocks.insert(fork_height, vec![0xaa, 0xbb]);
        let mut txs = HashMap::new();
        txs.insert([0x11; 32], (fork_height, vec![0x01, 0x02]));
        txs.insert([0x99; 32], (fork_height + 1, vec![0x09, 0x09]));
        Arc::new(MockArchive {
            hashes,
            raw_blocks,
            txs,
            local_hits: AtomicUsize::new(0),
        })
    }

    #[tokio::test]
    async fn split_routing_and_generation_change_work() {
        let fork_height = 4_791_353;
        let fork_hash =
            hash::parse_display("00007c20d898e97482f783eae976719b8651f49bf6474e182ee3e0a42bf50744")
                .unwrap();
        let fork_hex = hash::display(&fork_hash);
        let upstream = Arc::new(MockUpstream {
            fork_height,
            genesis_hex: hash::display(&Network::Testnet.genesis_hash()),
            fork_hex: fork_hex.clone(),
            next_hex: "dac5e74094893a4027ccfd7b3668accfff26f93c4a8cc575e1eff287f209f6ff".into(),
            next_prev_hex: fork_hex.clone(),
            generation: RwLock::new("gen-1".into()),
            upstream_hits: AtomicUsize::new(0),
        });
        let base_url = spawn_mock_upstream(Arc::clone(&upstream)).await;
        let archive = base_archive(fork_height, fork_hash);
        let pin = ForkPin::new(Network::Testnet, fork_height, &fork_hex).unwrap();
        let state = AppState::new(
            pin,
            archive.clone(),
            format!("{base_url}/rpc"),
            Some(format!("{base_url}/api/status")),
            false,
            8,
        )
        .unwrap();

        let snap = state.verify_boundary().await;
        assert!(snap.ready, "expected ready, got {:?}", snap.last_error);
        assert_eq!(snap.current_generation.as_deref(), Some("gen-1"));
        assert!(!snap.generation_changed);

        let app = router(state.clone());
        let before_upstream = upstream.upstream_hits.load(Ordering::Relaxed);

        // Mixed batch: fork_height local + fork_height+1 upstream.
        let req = axum::http::Request::builder()
            .method("POST")
            .uri("/")
            .header("content-type", "application/json")
            .body(axum::body::Body::from(
                serde_json::to_vec(&json!([
                    {"jsonrpc":"2.0","id":1,"method":"getblockhash","params":[fork_height]},
                    {"jsonrpc":"2.0","id":2,"method":"getblockhash","params":[fork_height + 1]},
                    {"jsonrpc":"2.0","id":3,"method":"getblock","params":[fork_height, 0]},
                ]))
                .unwrap(),
            ))
            .unwrap();
        let resp = app.clone().oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body = axum::body::to_bytes(resp.into_body(), 1024 * 1024)
            .await
            .unwrap();
        let items: Vec<Value> = serde_json::from_slice(&body).unwrap();
        assert_eq!(items[0]["result"], json!(fork_hex));
        assert_eq!(items[1]["result"], json!(upstream.next_hex));
        assert_eq!(items[2]["result"], json!("aabb"));
        assert_eq!(
            upstream.upstream_hits.load(Ordering::Relaxed) - before_upstream,
            1
        );

        // Pre-fork tx resolves locally; post-fork public testnet tx must NOT leak.
        let pre_tx = hash::display(&[0x11; 32]);
        let req_tx = axum::http::Request::builder()
            .method("POST")
            .uri("/")
            .header("content-type", "application/json")
            .body(axum::body::Body::from(
                serde_json::to_vec(&json!({
                    "jsonrpc":"2.0","id":4,"method":"getrawtransaction","params":[pre_tx, 0]
                }))
                .unwrap(),
            ))
            .unwrap();
        let resp_tx = app.clone().oneshot(req_tx).await.unwrap();
        let body_tx: Value = serde_json::from_slice(
            &axum::body::to_bytes(resp_tx.into_body(), 1024 * 1024)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(body_tx["result"], json!("0102"));

        // Generation change is detected on re-verification.
        *upstream.generation.write().unwrap() = "gen-2".into();
        let snap2 = state.verify_boundary().await;
        assert!(snap2.ready);
        assert!(snap2.generation_changed);
        assert_eq!(snap2.current_generation.as_deref(), Some("gen-2"));
    }

    #[tokio::test]
    async fn fails_closed_when_fork_hash_or_prev_hash_disagrees() {
        let fork_height = 4_791_353;
        let fork_hash =
            hash::parse_display("00007c20d898e97482f783eae976719b8651f49bf6474e182ee3e0a42bf50744")
                .unwrap();
        let fork_hex = hash::display(&fork_hash);

        // Upstream block fork_height+1 links to a DIFFERENT previousblockhash.
        let bad_upstream = Arc::new(MockUpstream {
            fork_height,
            genesis_hex: hash::display(&Network::Testnet.genesis_hash()),
            fork_hex: fork_hex.clone(),
            next_hex: "dac5e74094893a4027ccfd7b3668accfff26f93c4a8cc575e1eff287f209f6ff".into(),
            next_prev_hex: "ff".repeat(32),
            generation: RwLock::new("gen-1".into()),
            upstream_hits: AtomicUsize::new(0),
        });
        let base_url = spawn_mock_upstream(bad_upstream).await;
        let archive = base_archive(fork_height, fork_hash);
        let pin = ForkPin::new(Network::Testnet, fork_height, &fork_hex).unwrap();
        let state = AppState::new(pin, archive, format!("{base_url}/rpc"), None, false, 8).unwrap();

        let snap = state.verify_boundary().await;
        assert!(!snap.ready);
        assert!(snap
            .last_error
            .as_deref()
            .unwrap()
            .contains("previousblockhash mismatch"));

        // Any RPC call is refused with 503.
        let app = router(state);
        let req = axum::http::Request::builder()
            .method("POST")
            .uri("/")
            .header("content-type", "application/json")
            .body(axum::body::Body::from(
                serde_json::to_vec(&json!({
                    "jsonrpc":"2.0","id":1,"method":"getblockcount","params":[]
                }))
                .unwrap(),
            ))
            .unwrap();
        let resp = app.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
    }

    #[tokio::test]
    async fn empty_mempool_on_forbidden_only_applies_when_enabled() {
        let fork_height = 4_791_353;
        let fork_hash =
            hash::parse_display("00007c20d898e97482f783eae976719b8651f49bf6474e182ee3e0a42bf50744")
                .unwrap();
        let fork_hex = hash::display(&fork_hash);

        let upstream = Arc::new(MockUpstream {
            fork_height,
            genesis_hex: hash::display(&Network::Testnet.genesis_hash()),
            fork_hex: fork_hex.clone(),
            next_hex: "dac5e74094893a4027ccfd7b3668accfff26f93c4a8cc575e1eff287f209f6ff".into(),
            next_prev_hex: fork_hex.clone(),
            generation: RwLock::new("gen-1".into()),
            upstream_hits: AtomicUsize::new(0),
        });
        let base_url = spawn_mock_upstream(upstream).await;
        let pin = ForkPin::new(Network::Testnet, fork_height, &fork_hex).unwrap();

        let strict = AppState::new(
            pin.clone(),
            base_archive(fork_height, fork_hash),
            format!("{base_url}/rpc"),
            None,
            false,
            8,
        )
        .unwrap();
        assert!(strict.verify_boundary().await.ready);
        let req_strict = axum::http::Request::builder()
            .method("POST")
            .uri("/")
            .header("content-type", "application/json")
            .body(axum::body::Body::from(
                serde_json::to_vec(&json!({
                    "jsonrpc":"2.0","id":1,"method":"getrawmempool","params":[]
                }))
                .unwrap(),
            ))
            .unwrap();
        let resp_strict = router(strict).oneshot(req_strict).await.unwrap();
        assert_eq!(resp_strict.status(), StatusCode::BAD_GATEWAY);

        let fallback = AppState::new(
            pin,
            base_archive(fork_height, fork_hash),
            format!("{base_url}/rpc"),
            None,
            true,
            8,
        )
        .unwrap();
        assert!(fallback.verify_boundary().await.ready);
        let app = router(fallback);

        let req_arr = axum::http::Request::builder()
            .method("POST")
            .uri("/")
            .header("content-type", "application/json")
            .body(axum::body::Body::from(
                serde_json::to_vec(&json!({
                    "jsonrpc":"2.0","id":2,"method":"getrawmempool","params":[]
                }))
                .unwrap(),
            ))
            .unwrap();
        let resp_arr = app.clone().oneshot(req_arr).await.unwrap();
        assert_eq!(resp_arr.status(), StatusCode::OK);
        let body_arr: Value = serde_json::from_slice(
            &axum::body::to_bytes(resp_arr.into_body(), 1024 * 1024)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(body_arr["result"], json!([]));

        let req_obj = axum::http::Request::builder()
            .method("POST")
            .uri("/")
            .header("content-type", "application/json")
            .body(axum::body::Body::from(
                serde_json::to_vec(&json!({
                    "jsonrpc":"2.0","id":3,"method":"getrawmempool","params":[true]
                }))
                .unwrap(),
            ))
            .unwrap();
        let resp_obj = app.oneshot(req_obj).await.unwrap();
        assert_eq!(resp_obj.status(), StatusCode::OK);
        let body_obj: Value = serde_json::from_slice(
            &axum::body::to_bytes(resp_obj.into_body(), 1024 * 1024)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(body_obj["result"], json!({}));
    }
}
