//! Publication passes of a real ingress against a stand-in publisher and router.
use super::*;
use crate::enhance::{synchronization::test_manifest, worker_sync::Readiness};
use enhance_shared::publication::{AuthorityRequest, AuthorityResponse, Current, Object, PREFIX};
use pir_publication::SourceObservation;

/// Longer than [`MAINTENANCE`], so the pass is still waiting for this answer
/// when its periodic upkeep starts.
const SLOW_ANSWER: Duration = Duration::from_secs(7);

/// What the publisher currently offers, and whether its next authority answer
/// is slow.
#[derive(Clone)]
struct Publisher(Arc<Mutex<(Current, bool)>>);

fn answer(current: Current, manifest_sha256: String) -> Json<AuthorityResponse> {
    Json(AuthorityResponse {
        current,
        authorized_manifest_sha256: manifest_sha256,
        source: SourceObservation::starting_now(),
    })
}
async fn current(State(publisher): State<Publisher>) -> Json<AuthorityResponse> {
    let current = publisher.0.lock().unwrap().0.clone();
    let id = digest(current.manifest.as_ref().unwrap());
    answer(current, id)
}
async fn authority(
    State(publisher): State<Publisher>,
    Json(request): Json<AuthorityRequest>,
) -> Json<AuthorityResponse> {
    let (current, slow) = {
        let mut state = publisher.0.lock().unwrap();
        (state.0.clone(), std::mem::take(&mut state.1))
    };
    if slow {
        tokio::time::sleep(SLOW_ANSWER).await;
    }
    answer(current, request.manifest_sha256)
}
async fn serve(router: Router) -> String {
    let socket = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", socket.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(socket, router).await.unwrap() });
    url
}

/// A withdrawal ends the authority ingress held for what it serves, so the pass
/// that adopts the next publication has to ask for it again. A loaded publisher
/// answers that request slowly.
#[tokio::test]
async fn ingress_adopts_the_next_publication_when_the_publisher_answers_slowly() {
    let first = test_manifest();
    let mut second = first.clone();
    second.generation = 2;
    let offered = Current {
        version: enhance_shared::publication::VERSION,
        revision: 1,
        withdrawal_revision: 0,
        recovery_epoch: 0,
        revoked: Default::default(),
        eligible: true,
        manifest: Some(first.clone()),
        inventory: Some(Object {
            sha256: "03".repeat(32),
            bytes: 1,
        }),
    };
    let publisher = Publisher(Arc::new(Mutex::new((offered.clone(), false))));
    let upstream = serve(
        Router::new()
            .route(
                pir_sync_manager::service_discovery::PATH,
                get(|| async {
                    pir_sync_manager::service_discovery::Document::publisher().to_json()
                }),
            )
            .route(&format!("{PREFIX}current"), get(current))
            .route(&format!("{PREFIX}authority"), post(authority))
            .with_state(publisher.clone()),
    )
    .await;
    let tls = crate::test_tls::Tls::start(&upstream).await;
    // A router that has every publication loaded.
    let loaded = [first, second.clone()];
    let router = serve(
        Router::new()
            .route(
                "/internal/readiness",
                post(move |Json(request): Json<ReadinessRequest>| async move {
                    let manifest = loaded
                        .into_iter()
                        .find(|manifest| digest(manifest) == request.manifest_sha256)
                        .unwrap();
                    Json(Readiness {
                        incarnation: "ab".repeat(16),
                        manifest_sha256: request.manifest_sha256,
                        manifest,
                        shards: [0].into(),
                    })
                }),
            )
            .route("/internal/release", post(|| async {})),
    )
    .await;
    let root = tempfile::tempdir().unwrap();
    let metadata = enhance_shared::publication::METADATA_LIMIT;
    let config = Config {
        source: SourceConfig {
            publisher_origin: tls.origin.clone(),
            trusted_ca: Some(tls.certificate.clone()),
            download_budget_bytes: 8 * metadata,
            cache_limit_bytes: metadata,
        },
        routers: [(
            0,
            vec![RouterPeer {
                control_origin: router.clone(),
                query_origin: router,
            }],
        )]
        .into(),
    };
    let ingress = QueryIngress::open(root.path(), config, 1, 4).unwrap();
    let mut synchronizer = ingress.synchronizer().unwrap();
    synchronizer.poll_once().await.unwrap();
    assert_eq!(ingress.health()["generation"], 1);

    *publisher.0.lock().unwrap() = (
        Current {
            revision: 3,
            withdrawal_revision: 2,
            manifest: Some(second),
            ..offered
        },
        true,
    );
    tokio::time::timeout(SLOW_ANSWER * 3, synchronizer.poll_once())
        .await
        .expect("the pass never ended after one slow publisher answer")
        .unwrap();
    assert!(!publisher.0.lock().unwrap().1, "the slow answer was used");
    assert_eq!(ingress.health()["generation"], 2);
    assert!(ingress.ready());
}
