use super::*;
use axum::routing::get;
use pir_sync_manager::devnet_generation::{GenerationPhase, GenerationState};
use serde_json::{json, Value};
use std::fs;
use std::sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    Mutex,
};
use std::time::{SystemTime, UNIX_EPOCH};
use tempfile::tempdir;

struct MockStatus {
    url: String,
    payload: Arc<Mutex<Value>>,
    task: tokio::task::JoinHandle<()>,
}

impl MockStatus {
    async fn start(gen: &str) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let payload = Arc::new(Mutex::new(status_json(gen)));
        let state = payload.clone();
        let app = Router::new().route(
            "/api/status",
            get(move || {
                let state = state.clone();
                async move { axum::Json(state.lock().unwrap().clone()) }
            }),
        );
        let task = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        Self {
            url: format!("http://{addr}/api/status"),
            payload,
            task,
        }
    }

    fn set_generation(&self, gen: &str) {
        *self.payload.lock().unwrap() = status_json(gen);
    }
}

impl Drop for MockStatus {
    fn drop(&mut self) {
        self.task.abort();
    }
}

fn status_json(gen: &str) -> Value {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs();
    json!({
        "network": {
            "generation": gen,
            "synced": true,
            "updated": now,
            "height": 4_791_500,
            "tip": "aa".repeat(32)
        }
    })
}

async fn free_addr() -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    listener.local_addr().unwrap()
}

async fn wait_status(client: &reqwest::Client, url: &str, expected: StatusCode) -> Value {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        if let Ok(resp) = client.get(url).send().await {
            if resp.status() == expected {
                return resp.json().await.unwrap_or(Value::Null);
            }
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for {expected} from {url}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[tokio::test]
async fn query_server_generation_change_immediately_returns_503_wipes_state_and_rebuilds() {
    let temp = tempdir().unwrap();
    let devnet_state = temp.path().join("gen-state");
    let product_state = temp.path().join("enhance-cache");
    let status_server = MockStatus::start("gen-1").await;

    let mgmt_addr = free_addr().await;
    let public_addr = free_addr().await;
    let mounts = vec![Mount {
        product: "enhance",
        paths: vec!["/enhance/v1/*operation".into()],
        slot: Slot::default(),
    }];
    let devnet = DevnetGenerationConfig {
        status_url: status_server.url.clone(),
        state_dir: devnet_state.clone(),
        snapshot_dir: None,
        reset_height: 4_791_353,
        expected_genesis_hash: None,
        expected_activation_height: None,
        poll_seconds: 1,
        grace_seconds: 30,
    };
    let targets = vec![ResetTarget {
        product: "enhance".into(),
        state_dir: product_state.clone(),
        snapshot_product: None,
        extra_wipe_dirs: vec![],
    }];

    let spawn_count = Arc::new(AtomicUsize::new(0));
    let allow_gen2_ready = Arc::new(AtomicBool::new(false));
    let sc = spawn_count.clone();
    let allow2 = allow_gen2_ready.clone();
    let state_cb = product_state.clone();

    let stop = Shutdown::default();
    let host_stop = stop.clone();
    let host_task = tokio::spawn(async move {
        run_query_generation_supervised(
            mgmt_addr,
            Some(public_addr),
            vec!["enhance"],
            mounts,
            devnet,
            targets,
            || Box::pin(async { Ok(()) }),
            move |slots, readiness| {
                let run_idx = sc.fetch_add(1, Ordering::SeqCst) + 1;
                let allow2 = allow2.clone();
                let dir = state_cb.clone();
                Box::pin(async move {
                    let slot = slots["enhance"].clone();
                    let ready = readiness["enhance"].clone();
                    let prod_stop = Shutdown::default();
                    let local_stop = prod_stop.clone();
                    let fut: ProductFuture = Box::pin(async move {
                        fs::create_dir_all(&dir).unwrap();
                        if run_idx == 1 {
                            fs::write(dir.join("stale-cache.bin"), b"gen-1-table").unwrap();
                        }
                        let tag = format!("wallet-gen-{run_idx}");
                        slot.install(Router::new().route(
                            "/enhance/v1/query",
                            get(move || {
                                let tag = tag.clone();
                                async move { tag }
                            }),
                        ));
                        let flag = allow2.clone();
                        ready.register(move || {
                            let ok = run_idx == 1 || flag.load(Ordering::Acquire);
                            async move { ok }
                        });
                        local_stop.cancelled().await;
                        Ok(())
                    });
                    Ok(vec![("enhance", fut, prod_stop)])
                })
            },
            host_stop,
        )
        .await
    });

    let client = reqwest::Client::new();
    // 1. Serves gen-1 cleanly.
    let ready1 = wait_status(
        &client,
        &format!("http://{mgmt_addr}/ready"),
        StatusCode::OK,
    )
    .await;
    assert_eq!(ready1["devnet_generation"]["active_generation"], "gen-1");
    let wallet1 = client
        .get(format!("http://{public_addr}/enhance/v1/query"))
        .send()
        .await
        .unwrap();
    assert_eq!(wallet1.status(), StatusCode::OK);
    assert_eq!(wallet1.text().await.unwrap(), "wallet-gen-1");

    // 2. Flip to gen-2 while holding run-2 readiness false.
    status_server.set_generation("gen-2");
    wait_status(
        &client,
        &format!("http://{mgmt_addr}/ready"),
        StatusCode::SERVICE_UNAVAILABLE,
    )
    .await;

    // Public wallet route MUST answer 503 immediately — never stale "wallet-gen-1"!
    let gated = client
        .get(format!("http://{public_addr}/enhance/v1/query"))
        .send()
        .await
        .unwrap();
    assert_eq!(gated.status(), StatusCode::SERVICE_UNAVAILABLE);

    // Wait until run-2 spawns after wipe.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while spawn_count.load(Ordering::SeqCst) < 2 {
        assert!(tokio::time::Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(!product_state.join("stale-cache.bin").exists());

    // Still 503 while rebuilding.
    assert_eq!(
        client
            .get(format!("http://{public_addr}/enhance/v1/query"))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::SERVICE_UNAVAILABLE
    );

    // 3. Allow gen-2 readiness -> opens 200 serving wallet-gen-2 and persists Active.
    allow_gen2_ready.store(true, Ordering::Release);
    let ready2 = wait_status(
        &client,
        &format!("http://{mgmt_addr}/ready"),
        StatusCode::OK,
    )
    .await;
    assert_eq!(ready2["devnet_generation"]["active_generation"], "gen-2");
    let wallet2 = client
        .get(format!("http://{public_addr}/enhance/v1/query"))
        .send()
        .await
        .unwrap();
    assert_eq!(wallet2.status(), StatusCode::OK);
    assert_eq!(wallet2.text().await.unwrap(), "wallet-gen-2");

    let persisted = GenerationState::load(&devnet_state, 4_791_353).unwrap();
    assert_eq!(persisted.phase, GenerationPhase::Active);
    assert_eq!(persisted.active_generation.as_deref(), Some("gen-2"));

    stop.request();
    host_task.await.unwrap().unwrap();
}
