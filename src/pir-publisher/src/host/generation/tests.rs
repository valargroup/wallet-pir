use super::*;
use axum::{http::StatusCode, routing::get, Router};
use pir_pipeline::publisher::{PublisherResources, ReadinessProbe, ReadinessRule};
use pir_publication::devnet_generation::{capture_snapshot, GenerationPhase, GenerationState};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::fs;
use std::net::SocketAddr;
use std::sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    Mutex,
};
use std::time::{SystemTime, UNIX_EPOCH};
use tempfile::tempdir;
use tokio::net::TcpListener;

struct MockStatus {
    url: String,
    payload: Arc<Mutex<Value>>,
    task: JoinHandle<()>,
}

impl MockStatus {
    async fn start(initial: Value) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let payload = Arc::new(Mutex::new(initial));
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

    fn set_generation(&self, gen: &str, height: u64, tip: &str) {
        *self.payload.lock().unwrap() = status_json(gen, height, tip);
    }
}

impl Drop for MockStatus {
    fn drop(&mut self) {
        self.task.abort();
    }
}

fn status_json(gen: &str, height: u64, tip: &str) -> Value {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs();
    json!({
        "network": {
            "generation": gen,
            "synced": true,
            "updated": now,
            "height": height,
            "tip": tip,
            "schedule": { "NU6.3": 4_134_000 }
        }
    })
}

struct MockChain {
    hashes: Mutex<HashMap<u64, String>>,
    tip: Mutex<u64>,
}

impl ChainVerifier for MockChain {
    fn block_hash_display(
        &self,
        height: u64,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = std::result::Result<String, String>> + Send + '_>,
    > {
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
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = std::result::Result<u64, String>> + Send + '_>,
    > {
        let tip = *self.tip.lock().unwrap();
        Box::pin(async move { Ok(tip) })
    }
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
async fn live_generation_change_blocks_stale_responses_and_restores_boundary_snapshot() {
    let temp = tempdir().unwrap();
    let reset_height = 4_791_353u64;
    let genesis = "05".repeat(32);
    let fork_hash = "aa".repeat(32);
    let above_hash = "cc".repeat(32);
    let tip1 = "11".repeat(32);
    let tip2 = "22".repeat(32);

    // Prepare snapshots: one AT reset_height (eligible) and one ABOVE reset_height (must be skipped).
    let snap_root = temp.path().join("snapshots");
    let src_exact = temp.path().join("src-exact");
    let src_above = temp.path().join("src-above");
    fs::create_dir_all(&src_exact).unwrap();
    fs::write(src_exact.join("journal.dat"), b"snapshot-at-4791353").unwrap();
    fs::create_dir_all(&src_above).unwrap();
    fs::write(src_above.join("journal.dat"), b"snapshot-above-reset").unwrap();
    capture_snapshot(
        "transparent_history",
        "fork-4791353",
        reset_height,
        &fork_hash,
        &src_exact,
        &snap_root,
    )
    .unwrap();
    capture_snapshot(
        "transparent_history",
        "too-new-4791400",
        4_791_400,
        &above_hash,
        &src_above,
        &snap_root,
    )
    .unwrap();

    let tx_journal = temp.path().join("transparent/journal");
    let tx_pub = temp.path().join("transparent/publication");
    let ironwood_dir = temp.path().join("ironwood");

    let status_server = MockStatus::start(status_json("gen-1", 4_791_500, &tip1)).await;
    let chain = Arc::new(MockChain {
        hashes: Mutex::new(HashMap::from([
            (0, genesis.clone()),
            (reset_height, fork_hash.clone()),
            (4_791_400, above_hash.clone()),
            (4_791_500, tip1.clone()),
            (4_791_600, tip2.clone()),
        ])),
        tip: Mutex::new(4_791_500),
    });

    let mgmt_addr = free_addr().await;
    let prod_addr = free_addr().await;
    let declared = BTreeMap::from([
        (mgmt_addr, "management"),
        (prod_addr, "transparent_history"),
    ]);
    let devnet = DevnetGenerationConfig {
        status_url: status_server.url.clone(),
        state_dir: temp.path().join("devnet-state"),
        snapshot_dir: Some(snap_root.clone()),
        reset_height,
        expected_genesis_hash: Some(genesis),
        expected_activation_height: Some(4_134_000),
        poll_seconds: 1,
        grace_seconds: 30,
    };
    let targets = vec![
        ResetTarget {
            product: "transparent_history".into(),
            state_dir: tx_journal.clone(),
            snapshot_product: Some("transparent_history".into()),
            extra_wipe_dirs: vec![tx_pub.clone()],
        },
        ResetTarget {
            product: "ironwood".into(),
            state_dir: ironwood_dir.clone(),
            snapshot_product: Some("ironwood".into()),
            extra_wipe_dirs: vec![],
        },
    ];

    let start_count = Arc::new(AtomicUsize::new(0));
    let allow_second_ready = Arc::new(AtomicBool::new(false));
    let sc = start_count.clone();
    let allow2 = allow_second_ready.clone();
    let tx_journal_cb = tx_journal.clone();
    let tx_pub_cb = tx_pub.clone();
    let ironwood_cb = ironwood_dir.clone();

    let stop = Shutdown::default();
    let host_stop = stop.clone();
    let host_task = tokio::spawn(async move {
        run_generation_supervised(
            mgmt_addr,
            declared,
            devnet,
            targets,
            None,
            move || {
                let run_idx = sc.fetch_add(1, Ordering::SeqCst) + 1;
                let allow2 = allow2.clone();
                let journal_dir = tx_journal_cb.clone();
                let pub_dir = tx_pub_cb.clone();
                let iw_dir = ironwood_cb.clone();
                let resources = PublisherResources {
                    listeners: vec![prod_addr],
                    writable_paths: vec![],
                    probes: vec![ReadinessProbe {
                        address: prod_addr,
                        path: "/ready",
                        rule: ReadinessRule::HttpSuccess,
                    }],
                };
                Ok(vec![PublisherDefinition::new(
                    "transparent_history",
                    resources,
                    move |ctx| async move {
                        fs::create_dir_all(&journal_dir).unwrap();
                        fs::create_dir_all(&pub_dir).unwrap();
                        fs::create_dir_all(&iw_dir).unwrap();
                        if run_idx == 1 {
                            fs::write(journal_dir.join("journal.dat"), b"gen-1-live").unwrap();
                            fs::write(pub_dir.join("stale.pub"), b"gen-1-pub").unwrap();
                            fs::write(iw_dir.join("stale.iw"), b"gen-1-iw").unwrap();
                        }
                        let is_ready = allow2.clone();
                        let marker = format!("run-{run_idx}");
                        let marker_for_data = marker.clone();
                        let router = Router::new()
                            .route(
                                "/ready",
                                get(move || {
                                    let ready = run_idx == 1 || is_ready.load(Ordering::Acquire);
                                    async move {
                                        if ready {
                                            StatusCode::OK
                                        } else {
                                            StatusCode::SERVICE_UNAVAILABLE
                                        }
                                    }
                                }),
                            )
                            .route(
                                "/data",
                                get(move || {
                                    let body = marker_for_data.clone();
                                    async move { body }
                                }),
                            );
                        ctx.http.serve(prod_addr, router).await?;
                        Ok(())
                    },
                )])
            },
            Some(chain),
            host_stop,
        )
        .await
    });

    let client = reqwest::Client::new();
    // Wait until gen-1 opens cleanly.
    let ready1 = wait_status(
        &client,
        &format!("http://{mgmt_addr}/ready"),
        StatusCode::OK,
    )
    .await;
    assert_eq!(ready1["devnet_generation"]["active_generation"], "gen-1");
    let data1 = client
        .get(format!("http://{prod_addr}/data"))
        .send()
        .await
        .unwrap();
    assert_eq!(data1.status(), StatusCode::OK);
    assert_eq!(data1.text().await.unwrap(), "run-1");

    // Discovery advertises devnet_generation = "gen-1".
    let disc1: Value = client
        .get(format!("http://{mgmt_addr}{}", pir_service_discovery::PATH))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(disc1["devnet_generation"], "gen-1");

    // Switch devnet to gen-2 while holding run-2 readiness closed.
    status_server.set_generation("gen-2", 4_791_600, &tip2);

    // Wait for /ready to flip 503 during transition.
    let during = wait_status(
        &client,
        &format!("http://{mgmt_addr}/ready"),
        StatusCode::SERVICE_UNAVAILABLE,
    )
    .await;
    assert_eq!(during["ready"], false);

    // Product data endpoint MUST return 503 — never stale "run-1"!
    let gated = client
        .get(format!("http://{prod_addr}/data"))
        .send()
        .await
        .unwrap();
    assert_eq!(gated.status(), StatusCode::SERVICE_UNAVAILABLE);

    // Wait until reset completes and run-2 starts rebuilding.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while start_count.load(Ordering::SeqCst) < 2 {
        assert!(tokio::time::Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // Verify boundary snapshot at 4_791_353 (not 4_791_400) was restored, derived pub wiped, ironwood wiped.
    assert_eq!(
        fs::read(tx_journal.join("journal.dat")).unwrap(),
        b"snapshot-at-4791353"
    );
    assert!(!tx_pub.join("stale.pub").exists());
    assert!(!ironwood_dir.join("stale.iw").exists());

    // Still 503 while run-2 is rebuilding!
    assert_eq!(
        client
            .get(format!("http://{prod_addr}/data"))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::SERVICE_UNAVAILABLE
    );

    // Release run-2 readiness; gate opens and serves gen-2.
    allow_second_ready.store(true, Ordering::Release);
    let ready2 = wait_status(
        &client,
        &format!("http://{mgmt_addr}/ready"),
        StatusCode::OK,
    )
    .await;
    assert_eq!(ready2["devnet_generation"]["active_generation"], "gen-2");
    assert_eq!(
        ready2["devnet_generation"]["restored_snapshots"]["transparent_history"],
        "fork-4791353@4791353"
    );
    let data2 = client
        .get(format!("http://{prod_addr}/data"))
        .send()
        .await
        .unwrap();
    assert_eq!(data2.status(), StatusCode::OK);
    assert_eq!(data2.text().await.unwrap(), "run-2");

    stop.request();
    host_task.await.unwrap().unwrap();
}

#[tokio::test]
async fn mid_rebuild_restart_resumes_in_place_and_keeps_503_until_ready() {
    let temp = tempdir().unwrap();
    let state_dir = temp.path().join("devnet-state");
    let prod_dir = temp.path().join("product-state");
    fs::create_dir_all(&prod_dir).unwrap();
    fs::write(prod_dir.join("in-progress.dat"), b"partial-gen-2-work").unwrap();

    // Persist a crash-mid-rebuild state for gen-2.
    let mut coord = GenerationCoordinator::open(state_dir.clone(), 4_791_353).unwrap();
    coord.initialize_fresh("gen-2").unwrap();
    assert_eq!(coord.state().phase, GenerationPhase::Rebuilding);
    drop(coord);

    let tip2 = "22".repeat(32);
    let status_server = MockStatus::start(status_json("gen-2", 4_791_600, &tip2)).await;
    let mgmt_addr = free_addr().await;
    let prod_addr = free_addr().await;
    let declared = BTreeMap::from([(mgmt_addr, "management"), (prod_addr, "ironwood")]);
    let devnet = DevnetGenerationConfig {
        status_url: status_server.url.clone(),
        state_dir: state_dir.clone(),
        snapshot_dir: None,
        reset_height: 4_791_353,
        expected_genesis_hash: None,
        expected_activation_height: None,
        poll_seconds: 1,
        grace_seconds: 30,
    };
    let targets = vec![ResetTarget {
        product: "ironwood".into(),
        state_dir: prod_dir.clone(),
        snapshot_product: None,
        extra_wipe_dirs: vec![],
    }];

    let allow_ready = Arc::new(AtomicBool::new(false));
    let allow_cb = allow_ready.clone();
    let stop = Shutdown::default();
    let host_stop = stop.clone();
    let host_task = tokio::spawn(async move {
        run_generation_supervised(
            mgmt_addr,
            declared,
            devnet,
            targets,
            None,
            move || {
                let allow_cb = allow_cb.clone();
                let resources = PublisherResources {
                    listeners: vec![prod_addr],
                    writable_paths: vec![],
                    probes: vec![ReadinessProbe {
                        address: prod_addr,
                        path: "/ready",
                        rule: ReadinessRule::HttpSuccess,
                    }],
                };
                Ok(vec![PublisherDefinition::new(
                    "ironwood",
                    resources,
                    move |ctx| async move {
                        let ready_flag = allow_cb.clone();
                        let router = Router::new()
                            .route(
                                "/ready",
                                get(move || {
                                    let ok = ready_flag.load(Ordering::Acquire);
                                    async move {
                                        if ok {
                                            StatusCode::OK
                                        } else {
                                            StatusCode::SERVICE_UNAVAILABLE
                                        }
                                    }
                                }),
                            )
                            .route("/data", get(|| async { "gen-2-ok" }));
                        ctx.http.serve(prod_addr, router).await?;
                        Ok(())
                    },
                )])
            },
            None,
            host_stop,
        )
        .await
    });

    let client = reqwest::Client::new();
    // Stays 503 while resumed rebuild is still unfinished.
    let mid = wait_status(
        &client,
        &format!("http://{mgmt_addr}/ready"),
        StatusCode::SERVICE_UNAVAILABLE,
    )
    .await;
    assert_eq!(mid["devnet_generation"]["phase"], "rebuilding");
    assert_eq!(
        client
            .get(format!("http://{prod_addr}/data"))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::SERVICE_UNAVAILABLE
    );
    // Partial rebuild file was preserved (not re-wiped!).
    assert_eq!(
        fs::read(prod_dir.join("in-progress.dat")).unwrap(),
        b"partial-gen-2-work"
    );

    // Finish rebuild -> opens 200 and persists phase=Active.
    allow_ready.store(true, Ordering::Release);
    wait_status(
        &client,
        &format!("http://{mgmt_addr}/ready"),
        StatusCode::OK,
    )
    .await;
    assert_eq!(
        client
            .get(format!("http://{prod_addr}/data"))
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap(),
        "gen-2-ok"
    );
    let persisted = GenerationState::load(&state_dir, 4_791_353).unwrap();
    assert_eq!(persisted.phase, GenerationPhase::Active);
    assert_eq!(persisted.active_generation.as_deref(), Some("gen-2"));

    stop.request();
    host_task.await.unwrap().unwrap();
}
