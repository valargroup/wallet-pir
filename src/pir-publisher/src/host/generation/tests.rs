use super::*;
use axum::{http::StatusCode, routing::get, Router};
use pir_pipeline::publisher::{PublisherResources, ReadinessProbe, ReadinessRule, ServiceContext};
use pir_publication::devnet_generation::capture_test_snapshot;
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::net::SocketAddr;
use std::path::PathBuf;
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
    async fn start(gen: &str, height: u64, tip: &str) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let payload = Arc::new(Mutex::new(status_json(gen, height, tip)));
        let st = payload.clone();
        let app = Router::new().route(
            "/api/status",
            get(move || {
                let st = st.clone();
                async move { axum::Json(st.lock().unwrap().clone()) }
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

    fn set(&self, gen: &str, height: u64, tip: &str) {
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
    json!({"network": {"generation": gen, "synced": true, "updated": now, "height": height, "tip": tip, "schedule": {"NU6.3": 4_134_000}}})
}

struct MockChain(Mutex<HashMap<u64, String>>, u64);

impl ChainVerifier for MockChain {
    fn block_hash_display(
        &self,
        h: u64,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = std::result::Result<String, String>> + Send + '_>,
    > {
        let r = self
            .0
            .lock()
            .unwrap()
            .get(&h)
            .cloned()
            .ok_or_else(|| format!("missing {h}"));
        Box::pin(async move { r })
    }
    fn tip_height(
        &self,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = std::result::Result<u64, String>> + Send + '_>,
    > {
        let t = self.1;
        Box::pin(async move { Ok(t) })
    }
}

async fn free_addr() -> SocketAddr {
    TcpListener::bind("127.0.0.1:0")
        .await
        .unwrap()
        .local_addr()
        .unwrap()
}

fn devnet_cfg(
    url: &str,
    state_dir: PathBuf,
    snapshot_dir: Option<PathBuf>,
    reset_height: u64,
    genesis: Option<String>,
    activation: Option<u64>,
) -> DevnetGenerationConfig {
    DevnetGenerationConfig {
        status_url: url.into(),
        state_dir,
        snapshot_dir,
        reset_height,
        expected_genesis_hash: genesis,
        expected_activation_height: activation,
        poll_seconds: 1,
        grace_seconds: 30,
    }
}

fn def<F, Fut>(name: &'static str, addr: SocketAddr, start: F) -> PublisherDefinition<Router>
where
    F: FnOnce(ServiceContext<Router>) -> Fut + Send + 'static,
    Fut: std::future::Future<Output = Result<()>> + Send + 'static,
{
    let res = PublisherResources {
        listeners: vec![addr],
        writable_paths: vec![],
        probes: vec![ReadinessProbe {
            address: addr,
            path: "/ready",
            rule: ReadinessRule::HttpSuccess,
        }],
    };
    PublisherDefinition::new(name, res, start)
}

async fn wait_status(client: &reqwest::Client, addr: SocketAddr, expected: StatusCode) -> Value {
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

async fn get_code(client: &reqwest::Client, addr: SocketAddr, path: &str) -> StatusCode {
    client
        .get(format!("http://{addr}{path}"))
        .send()
        .await
        .unwrap()
        .status()
}

async fn get_text(client: &reqwest::Client, addr: SocketAddr, path: &str) -> String {
    let resp = client
        .get(format!("http://{addr}{path}"))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    resp.text().await.unwrap()
}

#[tokio::test]
async fn live_generation_change_blocks_stale_responses_and_restores_boundary_snapshot() {
    let temp = tempdir().unwrap();
    let reset_height = 4_791_353u64;
    let (genesis, fork, above, tip1, tip2) = (
        "05".repeat(32),
        "aa".repeat(32),
        "cc".repeat(32),
        "11".repeat(32),
        "22".repeat(32),
    );
    let snaps = temp.path().join("snapshots");
    for (name, h, hash, body) in [
        (
            "fork-4791353",
            reset_height,
            &fork,
            b"snapshot-at-4791353".as_slice(),
        ),
        (
            "too-new-4791400",
            4_791_400,
            &above,
            b"snapshot-above-reset",
        ),
    ] {
        let src = temp.path().join(format!("src-{name}"));
        fs::create_dir_all(&src).unwrap();
        fs::write(src.join("journal.dat"), body).unwrap();
        capture_test_snapshot("transparent_history", name, h, hash, &src, &snaps).unwrap();
    }

    let (tx_journal, tx_pub, receiver_dir) = (
        temp.path().join("transparent/journal"),
        temp.path().join("transparent/publication"),
        temp.path().join("receiver"),
    );
    let status = MockStatus::start("gen-1", 4_791_500, &tip1).await;
    let chain = Arc::new(MockChain(
        Mutex::new(HashMap::from([
            (0, genesis.clone()),
            (reset_height, fork),
            (4_791_400, above),
            (4_791_500, tip1),
            (4_791_600, tip2.clone()),
        ])),
        4_791_500,
    ));
    let (mgmt, prod) = (free_addr().await, free_addr().await);
    let devnet = devnet_cfg(
        &status.url,
        temp.path().join("state"),
        Some(snaps),
        reset_height,
        Some(genesis),
        Some(4_134_000),
    );
    let targets = vec![
        ResetTarget {
            product: "transparent_history".into(),
            state_dir: tx_journal.clone(),
            snapshot_product: Some("transparent_history".into()),
            extra_wipe_dirs: vec![tx_pub.clone()],
        },
        ResetTarget {
            product: "receiver".into(),
            state_dir: receiver_dir.clone(),
            snapshot_product: Some("receiver".into()),
            extra_wipe_dirs: vec![],
        },
    ];

    let (starts, allow_gen2) = (
        Arc::new(AtomicUsize::new(0)),
        Arc::new(AtomicBool::new(false)),
    );
    let (sc, allow2, j_cb, p_cb, r_cb) = (
        starts.clone(),
        allow_gen2.clone(),
        tx_journal.clone(),
        tx_pub.clone(),
        receiver_dir.clone(),
    );
    let stop = Shutdown::default();
    let host_stop = stop.clone();
    let host = tokio::spawn(async move {
        run_generation_supervised(
            mgmt,
            BTreeMap::from([(mgmt, "management"), (prod, "transparent_history")]),
            devnet,
            targets,
            None,
            move || {
                let run_idx = sc.fetch_add(1, Ordering::SeqCst) + 1;
                let (allow2, j, p, r) = (allow2.clone(), j_cb.clone(), p_cb.clone(), r_cb.clone());
                Ok(vec![def(
                    "transparent_history",
                    prod,
                    move |ctx| async move {
                        for d in [&j, &p, &r] {
                            fs::create_dir_all(d).unwrap();
                        }
                        if run_idx == 1 {
                            fs::write(j.join("journal.dat"), b"gen-1-live").unwrap();
                            fs::write(p.join("stale.pub"), b"gen-1-pub").unwrap();
                            fs::write(r.join("stale.recv"), b"gen-1-iw").unwrap();
                        }
                        let body = format!("run-{run_idx}");
                        let router = Router::new()
                            .route(
                                "/ready",
                                get(move || {
                                    let ok = run_idx == 1 || allow2.load(Ordering::Acquire);
                                    async move {
                                        if ok {
                                            StatusCode::OK
                                        } else {
                                            StatusCode::SERVICE_UNAVAILABLE
                                        }
                                    }
                                }),
                            )
                            .route("/data", get(move || async move { body.clone() }));
                        ctx.http.serve(prod, router).await?;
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
    let r1 = wait_status(&client, mgmt, StatusCode::OK).await;
    assert_eq!(r1["devnet_generation"]["active_generation"], "gen-1");
    assert_eq!(get_text(&client, prod, "/data").await, "run-1");
    let disc: Value =
        serde_json::from_str(&get_text(&client, mgmt, pir_service_discovery::PATH).await).unwrap();
    assert_eq!(disc["devnet_generation"], "gen-1");

    status.set("gen-2", 4_791_600, &tip2);
    wait_status(&client, mgmt, StatusCode::SERVICE_UNAVAILABLE).await;
    assert_eq!(
        get_code(&client, prod, "/data").await,
        StatusCode::SERVICE_UNAVAILABLE
    );

    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while starts.load(Ordering::SeqCst) < 2 {
        assert!(tokio::time::Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(
        fs::read(tx_journal.join("journal.dat")).unwrap(),
        b"snapshot-at-4791353"
    );
    assert!(!tx_pub.join("stale.pub").exists() && !receiver_dir.join("stale.recv").exists());
    assert_eq!(
        get_code(&client, prod, "/data").await,
        StatusCode::SERVICE_UNAVAILABLE
    );

    allow_gen2.store(true, Ordering::Release);
    let r2 = wait_status(&client, mgmt, StatusCode::OK).await;
    assert_eq!(r2["devnet_generation"]["active_generation"], "gen-2");
    assert_eq!(
        r2["devnet_generation"]["restored_snapshots"]["transparent_history"],
        "fork-4791353@4791353"
    );
    assert_eq!(get_text(&client, prod, "/data").await, "run-2");

    stop.request();
    host.await.unwrap().unwrap();
}

#[cfg(feature = "transparent-detail")]
#[tokio::test]
async fn generation_reset_rebootstraps_wiped_transaction_details_root() {
    use transparent_publisher::tx_detail::{offline, publisher};

    let temp = tempdir().unwrap();
    let reset_height = 6u64;
    let (snaps, snap_j, live_j, txid_root) = (
        temp.path().join("snapshots"),
        temp.path().join("snap-journal"),
        temp.path().join("transparent/journal"),
        temp.path().join("transparent/txid-root"),
    );
    offline::synth_journal(&snap_j, 0, reset_height + 1, 4, 7).unwrap();
    let args = [
        "detail",
        "bootstrap",
        "--root",
        txid_root.to_str().unwrap(),
        "--journal",
        snap_j.to_str().unwrap(),
        "--start",
        "1",
        "--through",
        "6",
        "--reorg-margin",
        "2",
        "--archive-target",
        "20",
        "--recent-window",
        "20",
    ];
    transparent_publisher::commands::detail::run(args.into_iter().map(Into::into).collect())
        .await
        .unwrap();

    let initial_layout = publisher::DisplayRoot::load(&txid_root).unwrap();
    let fork = publisher::ActiveRecord::load(&txid_root).unwrap().tip_hash;
    let genesis = initial_layout.base_parent.clone();
    capture_test_snapshot(
        "transaction_details",
        "h6",
        reset_height,
        &fork,
        &snap_j,
        &snaps,
    )
    .unwrap();
    offline::synth_journal(&live_j, 0, reset_height + 1, 4, 7).unwrap();
    let stale_marker = txid_root.join("gen1-stale.marker");
    fs::write(&stale_marker, b"gen-1").unwrap();

    let (tip1, tip2) = ("11".repeat(32), "22".repeat(32));
    let status = MockStatus::start("gen-1", 10, &tip1).await;
    let chain = Arc::new(MockChain(
        Mutex::new(HashMap::from([
            (0, genesis.clone()),
            (reset_height, fork),
            (10, tip1),
            (12, tip2.clone()),
        ])),
        10,
    ));
    let (mgmt, prod) = (free_addr().await, free_addr().await);
    let state_dir = temp.path().join("state");
    let mut coord = GenerationCoordinator::open(state_dir.clone(), reset_height).unwrap();
    coord.initialize_fresh("gen-1").unwrap();
    coord.mark_active("gen-1").unwrap();
    drop(coord);

    let devnet = devnet_cfg(
        &status.url,
        state_dir,
        Some(snaps),
        reset_height,
        Some(genesis),
        None,
    );
    let targets = vec![ResetTarget {
        product: "transaction_details".into(),
        state_dir: live_j,
        snapshot_product: Some("transaction_details".into()),
        extra_wipe_dirs: vec![txid_root.clone()],
    }];
    let root_cb = txid_root.clone();
    let stop = Shutdown::default();
    let host_stop = stop.clone();
    let host = tokio::spawn(async move {
        run_generation_supervised(
            mgmt,
            BTreeMap::from([(mgmt, "management"), (prod, "transaction_details")]),
            devnet,
            targets,
            None,
            move || {
                let root = root_cb.clone();
                Ok(vec![def(
                    "transaction_details",
                    prod,
                    move |ctx| async move {
                        transparent_publisher::storage::layout::require(
                            &root,
                            "transaction_details",
                        )?;
                        let tip = publisher::ActiveRecord::load(&root)?.tip.to_string();
                        let router = Router::new()
                            .route("/ready", get(|| async { StatusCode::OK }))
                            .route("/tip", get(move || async move { tip.clone() }));
                        ctx.http.serve(prod, router).await?;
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
    wait_status(&client, mgmt, StatusCode::OK).await;
    status.set("gen-2", 12, &tip2);
    wait_status(&client, mgmt, StatusCode::SERVICE_UNAVAILABLE).await;
    let r2 = wait_status(&client, mgmt, StatusCode::OK).await;
    assert_eq!(r2["devnet_generation"]["active_generation"], "gen-2");
    assert!(!stale_marker.exists());
    assert_eq!(
        publisher::DisplayRoot::load(&txid_root).unwrap(),
        initial_layout
    );
    assert_eq!(
        get_text(&client, prod, "/tip").await,
        reset_height.to_string()
    );

    stop.request();
    host.await.unwrap().unwrap();
}
