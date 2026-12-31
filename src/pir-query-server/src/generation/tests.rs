use super::*;
use axum::{extract::State, http::StatusCode, routing::get, Json};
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
        let st = payload.clone();
        let app = Router::new().route(
            "/api/status",
            get(move || {
                let st = st.clone();
                async move { Json(st.lock().unwrap().clone()) }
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

    fn set(&self, gen: &str) {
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
    json!({"network": {"generation": gen, "synced": true, "updated": now, "height": 4_791_500, "tip": "aa".repeat(32)}})
}

async fn free_addr() -> SocketAddr {
    TcpListener::bind("127.0.0.1:0")
        .await
        .unwrap()
        .local_addr()
        .unwrap()
}

async fn wait_ready(client: &reqwest::Client, addr: SocketAddr, expected: StatusCode) -> Value {
    let url = format!("http://{addr}/ready");
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        if let Ok(resp) = client.get(&url).send().await {
            if resp.status() == expected {
                return resp.json().await.unwrap_or(Value::Null);
            }
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timeout waiting for {expected} at {url}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn wallet_resp(client: &reqwest::Client, addr: SocketAddr) -> (StatusCode, String) {
    let r = client
        .get(format!("http://{addr}/enhance/v1/query"))
        .send()
        .await
        .unwrap();
    (r.status(), r.text().await.unwrap())
}

#[tokio::test]
async fn query_server_generation_change_returns_503_wipes_state_and_rebuilds() {
    let temp = tempdir().unwrap();
    let (devnet_state, product_state) = (temp.path().join("gen-state"), temp.path().join("cache"));
    let status = MockStatus::start("gen-1").await;
    let (mgmt, public) = (free_addr().await, free_addr().await);
    let mounts = vec![Mount {
        product: "enhance",
        paths: vec!["/enhance/v1/*operation".into()],
        slot: Slot::default(),
    }];
    let devnet = DevnetGenerationConfig {
        status_url: status.url.clone(),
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

    let (spawns, allow_gen2) = (
        Arc::new(AtomicUsize::new(0)),
        Arc::new(AtomicBool::new(false)),
    );
    let (sc, allow2, state_cb) = (spawns.clone(), allow_gen2.clone(), product_state.clone());
    let stop = Shutdown::default();
    let host_stop = stop.clone();
    let host = tokio::spawn(async move {
        run_query_generation_supervised(
            mgmt,
            Some(public),
            vec![],
            vec!["enhance"],
            mounts,
            OperatorSlots::default(),
            devnet,
            targets,
            |state| {
                Ok(Router::new()
                    .route(
                        "/ready",
                        get(|State(s): State<Management>| async move {
                            let (ok, r) = s.snapshot().await;
                            (
                                if ok {
                                    StatusCode::OK
                                } else {
                                    StatusCode::SERVICE_UNAVAILABLE
                                },
                                Json(r),
                            )
                        }),
                    )
                    .with_state(state))
            },
            || Box::pin(async { Ok(()) }),
            move |_listeners, slots, state, group, owners| {
                let run_idx = sc.fetch_add(1, Ordering::SeqCst) + 1;
                let (allow2, dir) = (allow2.clone(), state_cb.clone());
                let (slot, ready) = (slots["enhance"].clone(), state.readiness["enhance"].clone());
                let prod_stop = Shutdown::default();
                let local_stop = prod_stop.clone();
                state.phases.lock().unwrap().insert("enhance", "running");
                let id =
                    group
                        .spawn(async move {
                            fs::create_dir_all(&dir).unwrap();
                            if run_idx == 1 {
                                fs::write(dir.join("stale-cache.bin"), b"gen-1").unwrap();
                            }
                            let tag = format!("wallet-gen-{run_idx}");
                            slot.install(Router::new().route(
                                "/enhance/v1/query",
                                get(move || async move { tag.clone() }),
                            ));
                            ready.register(move || {
                                let ok = run_idx == 1 || allow2.load(Ordering::Acquire);
                                async move { ok }
                            });
                            local_stop.cancelled().await;
                            ("enhance", Ok(()))
                        })
                        .id();
                owners.insert(id, ("enhance", prod_stop));
                Ok(())
            },
            host_stop,
        )
        .await
    });

    let client = reqwest::Client::new();
    let r1 = wait_ready(&client, mgmt, StatusCode::OK).await;
    assert_eq!(r1["devnet_generation"]["active_generation"], "gen-1");
    assert_eq!(
        wallet_resp(&client, public).await,
        (StatusCode::OK, "wallet-gen-1".into())
    );

    status.set("gen-2");
    wait_ready(&client, mgmt, StatusCode::SERVICE_UNAVAILABLE).await;
    assert_eq!(
        wallet_resp(&client, public).await.0,
        StatusCode::SERVICE_UNAVAILABLE
    );

    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while spawns.load(Ordering::SeqCst) < 2 {
        assert!(tokio::time::Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(!product_state.join("stale-cache.bin").exists());
    assert_eq!(
        wallet_resp(&client, public).await.0,
        StatusCode::SERVICE_UNAVAILABLE
    );

    allow_gen2.store(true, Ordering::Release);
    let r2 = wait_ready(&client, mgmt, StatusCode::OK).await;
    assert_eq!(r2["devnet_generation"]["active_generation"], "gen-2");
    assert_eq!(
        wallet_resp(&client, public).await,
        (StatusCode::OK, "wallet-gen-2".into())
    );

    let persisted = GenerationState::load(&devnet_state, 4_791_353).unwrap();
    assert_eq!(
        (persisted.phase, persisted.active_generation.as_deref()),
        (GenerationPhase::Active, Some("gen-2"))
    );

    stop.request();
    host.await.unwrap().unwrap();
}
