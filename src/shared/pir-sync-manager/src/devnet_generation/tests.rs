use super::*;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use tempfile::tempdir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

struct MockServer {
    url: String,
    resp: Arc<Mutex<(u16, Value)>>,
    task: tokio::task::JoinHandle<()>,
}

impl MockServer {
    async fn start(initial: Value) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let resp = Arc::new(Mutex::new((200u16, initial)));
        let st = resp.clone();
        let task = tokio::spawn(async move {
            while let Ok((mut s, _)) = listener.accept().await {
                let st = st.clone();
                tokio::spawn(async move {
                    let mut buf = [0u8; 2048];
                    let _ = s.read(&mut buf).await;
                    let (code, body) = {
                        let g = st.lock().unwrap();
                        (g.0, serde_json::to_vec(&g.1).unwrap())
                    };
                    let hdr = format!(
                        "HTTP/1.1 {code} OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        body.len()
                    );
                    let _ = s.write_all(hdr.as_bytes()).await;
                    let _ = s.write_all(&body).await;
                });
            }
        });
        Self {
            url: format!("http://{addr}/api/status"),
            resp,
            task,
        }
    }

    fn set(&self, code: u16, body: Value) {
        *self.resp.lock().unwrap() = (code, body);
    }
}

impl Drop for MockServer {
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
        h: u64,
    ) -> Pin<Box<dyn Future<Output = Result<String, String>> + Send + '_>> {
        let r = self
            .hashes
            .lock()
            .unwrap()
            .get(&h)
            .cloned()
            .ok_or_else(|| format!("missing {h}"));
        Box::pin(async move { r })
    }
    fn tip_height(&self) -> Pin<Box<dyn Future<Output = Result<u64, String>> + Send + '_>> {
        let t = *self.tip.lock().unwrap();
        Box::pin(async move { Ok(t) })
    }
}

fn status_payload(gen: &str, synced: bool, height: u64, tip: &str) -> Value {
    json!({"network": {"generation": gen, "synced": synced, "updated": unix_now(), "height": height, "tip": tip, "schedule": {"NU6.3": 4_134_000}}})
}

#[tokio::test]
async fn feed_verifies_generation_grace_and_chain_agreement() {
    let temp = tempdir().unwrap();
    let (genesis, tip1, tip2) = ("05".repeat(32), "aa".repeat(32), "bb".repeat(32));
    let server = MockServer::start(status_payload("gen-1", true, 4_791_500, &tip1)).await;
    let chain = MockChain {
        hashes: Mutex::new(HashMap::from([
            (0, genesis.clone()),
            (4_791_500, tip1),
            (4_791_600, tip2.clone()),
        ])),
        tip: Mutex::new(4_791_500),
    };
    let mut client = GenerationFeedClient::new(DevnetGenerationConfig {
        status_url: server.url.clone(),
        state_dir: temp.path().join("state"),
        snapshot_dir: None,
        reset_height: 4_791_353,
        expected_genesis_hash: Some(genesis),
        expected_activation_height: Some(4_134_000),
        poll_seconds: 1,
        grace_seconds: 2,
    })
    .unwrap();

    let obs = client.check(Some(&chain)).await.unwrap();
    assert_eq!(
        (obs.generation.as_str(), obs.from_grace_cache),
        ("gen-1", false)
    );

    server.set(503, json!({}));
    assert!(client.check(Some(&chain)).await.unwrap().from_grace_cache);

    tokio::time::sleep(Duration::from_secs(2)).await;
    assert!(matches!(
        client.check(Some(&chain)).await.unwrap_err(),
        FeedError::Unavailable(_)
    ));

    server.set(200, status_payload("gen-2", true, 4_791_600, &tip2));
    *chain.tip.lock().unwrap() = 4_791_600;
    assert_eq!(
        client.check(Some(&chain)).await.unwrap().generation,
        "gen-2"
    );

    server.set(
        200,
        status_payload("gen-2", true, 4_791_600, &"cc".repeat(32)),
    );
    assert!(matches!(
        client.check(Some(&chain)).await.unwrap_err(),
        FeedError::ChainMismatch(_)
    ));

    server.set(200, status_payload("gen-2", false, 4_791_600, &tip2));
    assert_eq!(
        client.check(Some(&chain)).await.unwrap_err(),
        FeedError::NotSynced
    );
}

#[tokio::test]
async fn split_chain_rpc_endpoint_and_gate_fail_closed() {
    let temp = tempdir().unwrap();
    let server = MockServer::start(json!({
        "ready": true,
        "current_generation": "devnet-2026-12-30",
        "devnet_tip": 4_791_400
    }))
    .await;
    let mut client = GenerationFeedClient::new(DevnetGenerationConfig {
        status_url: server.url.clone(),
        state_dir: temp.path().join("state"),
        snapshot_dir: None,
        reset_height: 4_791_353,
        expected_genesis_hash: None,
        expected_activation_height: None,
        poll_seconds: 1,
        grace_seconds: 30,
    })
    .unwrap();
    assert_eq!(
        client.check(None).await.unwrap().generation,
        "devnet-2026-12-30"
    );

    let gate = GenerationGate::closed_for_devnet("booting");
    assert!(!gate.is_open() && gate.active_generation().is_none());
    gate.open("devnet-2026-12-30", Default::default());
    assert!(gate.is_open() && gate.active_generation().as_deref() == Some("devnet-2026-12-30"));
    gate.begin_reset("devnet-2026-12-31", "changed");
    assert!(
        !gate.is_open()
            && gate.active_generation().is_none()
            && gate.phase() == GenerationPhase::Resetting
    );
}
