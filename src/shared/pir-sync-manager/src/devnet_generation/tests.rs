use super::*;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tempfile::tempdir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

struct MockStatusServer {
    url: String,
    response: Arc<Mutex<(u16, Value)>>,
    task: tokio::task::JoinHandle<()>,
}

impl MockStatusServer {
    async fn start(initial: Value) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let response = Arc::new(Mutex::new((200u16, initial)));
        let state = response.clone();
        let task = tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                let state = state.clone();
                tokio::spawn(async move {
                    let mut buf = [0u8; 4096];
                    let _ = stream.read(&mut buf).await;
                    let (status, body) = {
                        let guard = state.lock().unwrap();
                        (guard.0, serde_json::to_vec(&guard.1).unwrap())
                    };
                    let reason = if status == 200 { "OK" } else { "ERROR" };
                    let header = format!(
                        "HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        body.len()
                    );
                    let _ = stream.write_all(header.as_bytes()).await;
                    let _ = stream.write_all(&body).await;
                });
            }
        });
        Self {
            url: format!("http://{addr}/api/status"),
            response,
            task,
        }
    }

    fn set(&self, status: u16, body: Value) {
        *self.response.lock().unwrap() = (status, body);
    }
}

impl Drop for MockStatusServer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

struct MockChain {
    hashes: Mutex<HashMap<u64, String>>,
    tip: Mutex<u64>,
}

impl ChainVerifier for MockChain {
    fn block_hash_display(
        &self,
        height: u64,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<String, String>> + Send + '_>>
    {
        let res = self
            .hashes
            .lock()
            .unwrap()
            .get(&height)
            .cloned()
            .ok_or_else(|| format!("missing height {height}"));
        Box::pin(async move { res })
    }

    fn tip_height(
        &self,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<u64, String>> + Send + '_>> {
        let tip = *self.tip.lock().unwrap();
        Box::pin(async move { Ok(tip) })
    }
}

fn now_unix() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
}

fn status_payload(gen: &str, synced: bool, updated: u64, height: u64, tip: &str) -> Value {
    json!({
        "network": {
            "generation": gen,
            "synced": synced,
            "updated": updated,
            "height": height,
            "tip": tip,
            "schedule": { "NU6.3": 4_134_000 }
        }
    })
}

#[tokio::test]
async fn feed_verifies_generation_detects_change_and_enforces_grace_and_chain_agreement() {
    let temp = tempdir().unwrap();
    let genesis = "05".repeat(32);
    let tip1 = "aa".repeat(32);
    let tip2 = "bb".repeat(32);

    let server =
        MockStatusServer::start(status_payload("gen-1", true, now_unix(), 4_791_500, &tip1)).await;
    let chain = MockChain {
        hashes: Mutex::new(HashMap::from([
            (0, genesis.clone()),
            (4_791_500, tip1.clone()),
            (4_791_600, tip2.clone()),
        ])),
        tip: Mutex::new(4_791_500),
    };

    let cfg = DevnetGenerationConfig {
        status_url: server.url.clone(),
        state_dir: temp.path().join("gen-state"),
        snapshot_dir: None,
        reset_height: 4_791_353,
        expected_genesis_hash: Some(genesis.clone()),
        expected_activation_height: Some(4_134_000),
        poll_seconds: 1,
        grace_seconds: 2,
    };
    let mut client = GenerationFeedClient::new(cfg).unwrap();

    // 1. Fresh poll succeeds and validates chain tip + genesis + activation.
    let obs = client.check(Some(&chain)).await.unwrap();
    assert_eq!(obs.generation, "gen-1");
    assert!(!obs.from_grace_cache);

    // 2. Transient HTTP 503 stays within grace window while chain still agrees.
    server.set(503, json!({"error": "outage"}));
    let cached = client.check(Some(&chain)).await.unwrap();
    assert_eq!(cached.generation, "gen-1");
    assert!(cached.from_grace_cache);

    // 3. After grace expires, outage fails closed.
    tokio::time::sleep(Duration::from_secs(2)).await;
    let err = client.check(Some(&chain)).await.unwrap_err();
    assert!(matches!(err, FeedError::Unavailable(_)));

    // 4. Generation change to gen-2 is detected immediately once status recovers.
    server.set(
        200,
        status_payload("gen-2", true, now_unix(), 4_791_600, &tip2),
    );
    *chain.tip.lock().unwrap() = 4_791_600;
    let obs2 = client.check(Some(&chain)).await.unwrap();
    assert_eq!(obs2.generation, "gen-2");
    assert!(!obs2.from_grace_cache);

    // 5. Conflicting tip hash between status and node fails closed.
    server.set(
        200,
        status_payload("gen-2", true, now_unix(), 4_791_600, &"cc".repeat(32)),
    );
    let conflict = client.check(Some(&chain)).await.unwrap_err();
    assert!(matches!(conflict, FeedError::ChainMismatch(_)));

    // 6. Unsynced node fails closed immediately (no grace reuse).
    server.set(
        200,
        status_payload("gen-2", false, now_unix(), 4_791_600, &tip2),
    );
    let unsynced = client.check(Some(&chain)).await.unwrap_err();
    assert_eq!(unsynced, FeedError::NotSynced);
}

#[tokio::test]
async fn split_chain_rpc_generation_endpoint_is_supported_and_gate_transitions_fail_closed() {
    let temp = tempdir().unwrap();
    let server = MockStatusServer::start(json!({
        "ok": true,
        "current_generation": "devnet-2026-12-30",
        "upstream_tip": 4_791_400
    }))
    .await;
    let cfg = DevnetGenerationConfig {
        status_url: server.url.clone(),
        state_dir: temp.path().join("gen-state"),
        snapshot_dir: None,
        reset_height: 4_791_353,
        expected_genesis_hash: None,
        expected_activation_height: None,
        poll_seconds: 1,
        grace_seconds: 30,
    };
    let mut client = GenerationFeedClient::new(cfg).unwrap();
    let obs = client.check(None).await.unwrap();
    assert_eq!(obs.generation, "devnet-2026-12-30");

    // Gate starts closed, opens only on explicit open(), and closes immediately on begin_reset().
    let gate = GenerationGate::closed_for_devnet("booting");
    assert!(!gate.is_open());
    assert_eq!(gate.active_generation(), None);
    gate.open("devnet-2026-12-30", std::collections::BTreeMap::new());
    assert!(gate.is_open());
    assert_eq!(
        gate.active_generation().as_deref(),
        Some("devnet-2026-12-30")
    );
    gate.begin_reset("devnet-2026-12-31", "generation changed");
    assert!(!gate.is_open());
    assert_eq!(gate.active_generation(), None);
    assert_eq!(gate.snapshot().phase, GenerationPhase::Resetting);
}
