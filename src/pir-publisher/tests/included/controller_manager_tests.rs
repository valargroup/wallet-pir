//! Real publisher/TLS/manager/owner/recent-worker boundaries, with source rows
//! as an independent answer oracle. These do not qualify a complete provider.
#[cfg(test)]
use zakura_pir_client::transparent::native as transparent_native;
#[cfg(test)]
use zakura_pir_client::transparent::native::TableClientExt as _;
use zakura_pir_publisher::transparent as transparent_shard;

use super::*;
use pir_query_server::transparent::history::live::Command;
use pir_query_server::transparent::history::service::ServiceConfig;
use pir_query_server::transparent::routing::manager::Manager;

// Prepare immutable producer bytes once per test process. Each test receives
// separate copies: corruption, missing-file and restart cases must stay isolated.
// Static destructors do not run at process exit. Register only roots we own,
// and drop them after libtest joins its test threads (also on a failed test).
// SIGKILL/abort still requires the runner's enclosing scratch-directory cleanup.
static PREPARED_FIXTURES: std::sync::Mutex<Vec<tempfile::TempDir>> =
    std::sync::Mutex::new(Vec::new());

extern "C" fn cleanup_prepared_fixtures() {
    PREPARED_FIXTURES
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .clear();
}

pub(super) fn copy_fixture_tree(source: &Path, target: &Path) {
    std::fs::create_dir(target).unwrap();
    for entry in std::fs::read_dir(source).unwrap() {
        let entry = entry.unwrap();
        let target = target.join(entry.file_name());
        let kind = entry.file_type().unwrap();
        if kind.is_dir() {
            copy_fixture_tree(&entry.path(), &target);
        } else {
            assert!(
                kind.is_file(),
                "producer fixture must contain regular files"
            );
            std::fs::copy(entry.path(), target).unwrap();
        }
    }
}

// Share the owner and exit registration, not construction or verification results.
// The cleanup controls below exercise this helper with tiny ordinary files.
fn owned_fixture(build: impl FnOnce(&Path)) -> PathBuf {
    static CLEANUP: std::sync::Once = std::sync::Once::new();
    CLEANUP.call_once(|| {
        // SAFETY: the callback has C ABI, cannot unwind, and only drops
        // registered TempDirs after libtest joins its threads.
        assert_eq!(unsafe { libc::atexit(cleanup_prepared_fixtures) }, 0);
    });
    let root = tempfile::Builder::new()
        .prefix("provider-prepared-fixture-")
        .tempdir()
        .unwrap();
    build(root.path());
    let path = root.path().to_path_buf();
    PREPARED_FIXTURES.lock().unwrap().push(root);
    path
}

pub(super) fn prepared_fixture(through: u64) -> &'static Path {
    fn build(through: u64) -> PathBuf {
        owned_fixture(|root| {
            let (directory, set) =
                publication_fixture(root, through, !cfg!(feature = "qualification-tests"));
            prepare_recent(&directory, &set);
        })
    }
    static FIRST: std::sync::LazyLock<PathBuf> = std::sync::LazyLock::new(|| build(2));
    static NEXT: std::sync::LazyLock<PathBuf> = std::sync::LazyLock::new(|| build(3));
    match through {
        2 => &FIRST,
        3 => &NEXT,
        _ => panic!("no prepared publication fixture through height {through}"),
    }
}

/// A private publication with the recent runtime files already prepared.
/// Copy files rather than link them: callers may replace or corrupt artifacts.
pub(super) fn copy_prepared_publication(through: u64, directory: &Path) {
    copy_fixture_tree(&prepared_fixture(through).join("publication"), directory);
}

/// Archive runtimes prepared once per process. The input is a copy of the
/// recent-only fixture, so recent files are linked and archive files are built.
struct ArchiveRuntimeBuild {
    root: PathBuf,
    #[cfg_attr(not(feature = "qualification-tests"), allow(dead_code))]
    built: usize,
    #[cfg_attr(not(feature = "qualification-tests"), allow(dead_code))]
    linked: usize,
    #[cfg_attr(not(feature = "qualification-tests"), allow(dead_code))]
    recent_files: usize,
}

fn archive_runtimes(through: u64) -> &'static ArchiveRuntimeBuild {
    fn build(through: u64) -> ArchiveRuntimeBuild {
        let mut outcome = None;
        let root = owned_fixture(|dir| {
            let directory = dir.join("publication");
            copy_fixture_tree(&prepared_fixture(through).join("publication"), &directory);
            let set = ShardSet::open(&directory, 0).unwrap();
            let recent_files: std::collections::BTreeSet<_> = std::fs::read_dir(&directory)
                .unwrap()
                .map(Result::unwrap)
                .filter(|entry| entry.path().extension().is_some_and(|ext| ext == "runtime"))
                .map(|entry| entry.file_name().into_string().unwrap())
                .collect();
            let prepared = transparent_shared::runtime::prebuild::prepare_publication(
                &set,
                &directory,
                &[],
                &|| false,
            )
            .unwrap();
            assert!(prepared.failures.is_empty());
            assert!(!recent_files.is_empty());
            assert_eq!(prepared.linked(), recent_files.len());
            assert!(
                prepared.built() > 0,
                "archive runtimes must still be prepared"
            );
            for file in &prepared.files {
                assert_eq!(file.linked, recent_files.contains(&file.name));
            }
            outcome = Some((prepared.built(), prepared.linked(), recent_files.len()));
        });
        let (built, linked, recent_files) = outcome.unwrap();
        ArchiveRuntimeBuild {
            root,
            built,
            linked,
            recent_files,
        }
    }
    static FIRST: std::sync::LazyLock<ArchiveRuntimeBuild> = std::sync::LazyLock::new(|| build(2));
    static NEXT: std::sync::LazyLock<ArchiveRuntimeBuild> = std::sync::LazyLock::new(|| build(3));
    match through {
        2 => &FIRST,
        3 => &NEXT,
        _ => panic!("no archive runtime fixture through height {through}"),
    }
}

#[cfg(feature = "qualification-tests")]
pub(super) struct ArchiveRuntimeCounts {
    pub(super) built: usize,
    pub(super) linked: usize,
    pub(super) recent_files: usize,
}

#[cfg(feature = "qualification-tests")]
pub(super) fn archive_runtime_build(through: u64) -> ArchiveRuntimeCounts {
    let build = archive_runtimes(through);
    ArchiveRuntimeCounts {
        built: build.built,
        linked: build.linked,
        recent_files: build.recent_files,
    }
}

pub(super) fn copy_archive_publication(through: u64, directory: &Path) {
    copy_fixture_tree(
        &archive_runtimes(through).root.join("publication"),
        directory,
    );
}

// Reuse only the immutable publisher side. Every manager still owns a fresh
// consumer directory and verifies all bytes over its own real HTTP boundary.
// Corruption and changing-holdings cases use independently copied files below.
struct ProducerFixture {
    directory: PathBuf,
    set: Arc<ShardSet>,
    distribution: Finalized,
}
pub(super) fn immutable_publication(through: u64) -> (PathBuf, Arc<ShardSet>, Finalized) {
    fn build(through: u64) -> ProducerFixture {
        let directory = prepared_fixture(through).join("publication");
        let set = ShardSet::open(&directory, 0).unwrap();
        let distribution = Finalized::prepare(&directory, &set, 2).unwrap();
        ProducerFixture {
            directory,
            set: Arc::new(set),
            distribution,
        }
    }
    static FIRST: std::sync::LazyLock<ProducerFixture> = std::sync::LazyLock::new(|| build(2));
    static NEXT: std::sync::LazyLock<ProducerFixture> = std::sync::LazyLock::new(|| build(3));
    let fixture = match through {
        2 => &*FIRST,
        3 => &*NEXT,
        _ => panic!("unknown producer height"),
    };
    (
        fixture.directory.clone(),
        fixture.set.clone(),
        fixture.distribution.clone(),
    )
}

// Use the real helper in a fresh libtest process, with no runner-owned TMPDIR
// cleanup. Observe the directory only after the process and exit callback finish.
fn fixture_exit_control(both: bool, fail: bool) {
    let child = format!(
        "{}::prepared_fixtures_exit_child",
        module_path!().split_once("::").unwrap().1
    );
    let scratch = tempfile::tempdir().unwrap();
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args([&child, "--exact", "--test-threads=1", "--nocapture"])
        .env(
            "WALLET_PIR_FIXTURE_EXIT_CHILD",
            if fail {
                "fail"
            } else if both {
                "both"
            } else {
                "first"
            },
        )
        .env("TMPDIR", scratch.path())
        .env("TMP", scratch.path())
        .env("TEMP", scratch.path())
        .output()
        .unwrap();
    assert_eq!(
        output.status.code(),
        Some(if fail { 101 } else { 0 }),
        "child output: {} {}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(String::from_utf8_lossy(&output.stdout).contains(if fail {
        "1 failed"
    } else {
        "1 passed"
    }));
    assert!(String::from_utf8_lossy(&output.stdout)
        .contains(&format!("prepared fixtures: {}", if both { 2 } else { 1 })));
    if fail {
        assert!(String::from_utf8_lossy(&output.stderr)
            .contains("intentional child failure after preparing fixtures"));
    }
    assert_eq!(std::fs::read_dir(scratch.path()).unwrap().count(), 0);
}

/// A single `--exact` filter naming `name`, and no other test filter.
fn exact_child_entry(args: &[String], name: &str) -> bool {
    let filters = args
        .iter()
        .skip(1)
        .filter(|arg| !arg.starts_with('-'))
        .map(String::as_str)
        .collect::<Vec<_>>();
    args.iter().any(|arg| arg == "--exact") && filters == [name]
}

// Only an explicitly selected private entry consumes the child mode. Public
// controls always spawn a fresh process and check its scratch after exit, even
// when their caller inherited the internal environment variable.
#[test]
fn prepared_fixtures_exit_child() {
    let name = format!(
        "{}::prepared_fixtures_exit_child",
        module_path!().split_once("::").unwrap().1
    );
    let args: Vec<_> = std::env::args().collect();
    // A runner partition can pass --exact with several filters. That is not
    // child entry mode, so an inherited failure mode must not run.
    if !exact_child_entry(&args, &name) {
        return;
    }
    let (both, fail) = match std::env::var("WALLET_PIR_FIXTURE_EXIT_CHILD").as_deref() {
        Ok("first") => (false, false),
        Ok("both") => (true, false),
        Ok("fail") => (true, true),
        other => panic!("missing child mode: {other:?}"),
    };
    fn fixture(through: u64) -> &'static Path {
        fn build(through: u64) -> PathBuf {
            owned_fixture(|root| {
                let publication = root.join("publication");
                std::fs::create_dir(&publication).unwrap();
                std::fs::write(publication.join("shards.json"), through.to_string()).unwrap();
            })
        }
        static FIRST: std::sync::LazyLock<PathBuf> = std::sync::LazyLock::new(|| build(2));
        static NEXT: std::sync::LazyLock<PathBuf> = std::sync::LazyLock::new(|| build(3));
        if through == 2 {
            &FIRST
        } else {
            &NEXT
        }
    }
    let first = tempfile::tempdir().unwrap();
    let directory = first.path().join("publication");
    copy_fixture_tree(&fixture(2).join("publication"), &directory);
    let copy = tempfile::tempdir().unwrap();
    let copy_directory = copy.path().join("publication");
    copy_fixture_tree(&fixture(2).join("publication"), &copy_directory);
    let map = std::fs::read(copy_directory.join("shards.json")).unwrap();
    std::fs::write(directory.join("shards.json"), b"corrupt").unwrap();
    assert_eq!(
        std::fs::read(copy_directory.join("shards.json")).unwrap(),
        map
    );
    let fresh = tempfile::tempdir().unwrap();
    let fresh_directory = fresh.path().join("publication");
    copy_fixture_tree(&fixture(2).join("publication"), &fresh_directory);
    assert_eq!(
        std::fs::read(fresh_directory.join("shards.json")).unwrap(),
        map
    );
    if both {
        assert_ne!(
            std::fs::read(fixture(3).join("publication/shards.json")).unwrap(),
            map
        );
    }
    assert_eq!(
        PREPARED_FIXTURES.lock().unwrap().len(),
        if both { 2 } else { 1 }
    );
    println!("prepared fixtures: {}", if both { 2 } else { 1 });
    assert!(!fail, "intentional child failure after preparing fixtures");
}

#[test]
fn prepared_fixtures_exit_on_success() {
    let prefix = module_path!().split_once("::").unwrap().1;
    let child = format!("{prefix}::prepared_fixtures_exit_child");
    let other = format!("{prefix}::prepared_fixtures_exit_on_success");
    assert!(exact_child_entry(
        &["test-bin".into(), child.clone(), "--exact".into()],
        &child
    ));
    assert!(!exact_child_entry(
        &[
            "test-bin".into(),
            "--exact".into(),
            child.clone(),
            other.clone()
        ],
        &child
    ));
    assert!(!exact_child_entry(
        &["test-bin".into(), child.clone(), other, "--exact".into()],
        &child
    ));
    fixture_exit_control(true, false);
}

#[test]
fn prepared_fixtures_exit_on_failure() {
    fixture_exit_control(true, true);
}

#[test]
fn fixture_copies_are_independent_and_refuse_symlinks() {
    let root = tempfile::tempdir().unwrap();
    let source = root.path().join("source");
    std::fs::create_dir(&source).unwrap();
    std::fs::write(source.join("bytes"), b"immutable").unwrap();
    let first = root.path().join("first");
    let second = root.path().join("second");
    copy_fixture_tree(&source, &first);
    copy_fixture_tree(&source, &second);
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let metadata = |path: &Path| std::fs::metadata(path.join("bytes")).unwrap();
        assert_ne!(metadata(&source).ino(), metadata(&first).ino());
        assert_ne!(metadata(&first).ino(), metadata(&second).ino());
        assert_eq!(metadata(&first).nlink(), 1);
    }
    std::fs::write(first.join("bytes"), b"corrupt").unwrap();
    assert_eq!(std::fs::read(source.join("bytes")).unwrap(), b"immutable");
    assert_eq!(std::fs::read(second.join("bytes")).unwrap(), b"immutable");
    std::fs::remove_file(first.join("bytes")).unwrap();
    assert_eq!(std::fs::read(second.join("bytes")).unwrap(), b"immutable");
    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(source.join("bytes"), source.join("link")).unwrap();
        assert!(std::panic::catch_unwind(|| {
            copy_fixture_tree(&source, &root.path().join("refused"));
        })
        .is_err());
    }
}

async fn manager(tls: &Tls, root: &Path) -> Manager {
    Manager::new(
        config(tls, root.to_path_buf()),
        ServiceConfig {
            cache_bytes: 4 << 30,
            ..ServiceConfig::default()
        },
    )
    .await
    .unwrap()
}

// Staging explicitly refuses a pass while the source collector owns its lock.
// Retry only that nonacceptance, never transport, authority or preparation errors.
#[cfg(feature = "qualification-tests")]
async fn poll_after_collection(
    manager: &mut Manager,
) -> pir_query_server::transparent::routing::manager::Progress {
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(3);
    loop {
        match manager.poll_once().await {
            Ok(progress) => return progress,
            Err(error)
                if error
                    .downcast_ref::<std::io::Error>()
                    .is_some_and(|error| error.kind() == std::io::ErrorKind::WouldBlock) =>
            {
                assert!(
                    tokio::time::Instant::now() < deadline,
                    "source collection must release staging promptly: {error}"
                );
                tokio::time::sleep(std::time::Duration::from_millis(2)).await;
            }
            Err(error) => panic!("publication synchronization failed: {error}"),
        }
    }
}
// In-process retirement can outlive the last manager or listener handle while
// spawned work unwinds. A real process exit closes those ownership descriptors.
// Bound that harness-only wait; never retry another startup failure.
async fn restart_manager(tls: &Tls, root: &Path) -> Manager {
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(1);
    loop {
        match Manager::new(
            config(tls, root.to_path_buf()),
            ServiceConfig {
                cache_bytes: 4 << 30,
                ..ServiceConfig::default()
            },
        )
        .await
        {
            Ok(manager) => return manager,
            Err(error)
                if error.to_string() == "another publication consumer owns this directory"
                    && tokio::time::Instant::now() < deadline =>
            {
                tokio::time::sleep(std::time::Duration::from_millis(1)).await;
            }
            Err(error) => {
                panic!("retired publication owner did not release its directory: {error}")
            }
        }
    }
}
struct Listening {
    task: tokio::task::JoinHandle<()>,
    stop: Option<tokio::sync::oneshot::Sender<()>>,
}

impl Listening {
    async fn stop(mut self) {
        self.stop.take().unwrap().send(()).unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(5), &mut self.task)
            .await
            .expect("worker HTTP connections did not drain")
            .unwrap();
    }
}

impl Drop for Listening {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn serve_worker(app: axum::Router) -> (String, Listening) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let (stop, stopped) = tokio::sync::oneshot::channel();
    let task = tokio::spawn(async move {
        axum::serve(listener, app)
            .with_graceful_shutdown(async {
                let _ = stopped.await;
            })
            .await
            .unwrap();
    });
    (
        origin,
        Listening {
            task,
            stop: Some(stop),
        },
    )
}

async fn worker(
    live: pir_query_server::transparent::history::live::LiveService,
) -> (String, Listening) {
    serve_worker(live.router()).await
}
async fn get(origin: &str, path: &str) -> reqwest::Response {
    reqwest::Client::new()
        .get(format!("{origin}{path}"))
        .send()
        .await
        .unwrap()
}
#[cfg(feature = "qualification-tests")]
fn artifact_requests(tls: &Tls) -> usize {
    std::fs::read_to_string(tls.control.with_extension("requests"))
        .unwrap()
        .lines()
        .filter(|s| s.contains("/artifacts/"))
        .count()
}
fn advance(owner: &Authority, directory: &Path, distribution: Finalized) {
    let mut public = read_public(directory.to_path_buf()).unwrap();
    public.distribution = Some(distribution);
    let _gate = owner.0.publication_gate.lock().unwrap();
    owner.0.distribution_revision.fetch_add(1, Ordering::AcqRel);
    *owner.0.active.write().unwrap() = Arc::new(public);
}
// This asks for an occupied producer row, re-deriving the native profile
// independently and comparing decrypted bytes to the original publication.
async fn query(origin: &str, set: &ShardSet) {
    drop(query_and_upload(origin, set).await);
}
async fn query_and_upload(origin: &str, set: &ShardSet) -> Vec<u8> {
    query_with_reply(origin, set).await.0
}

// Derive the public client masks once for this fixed producer geometry. Each
// query still creates its own secret and checks decoded bytes against the source.
fn query_profile() -> &'static transparent_native::TableProfile {
    use transparent_shard::layout::DECOUPLED_2K_8K;
    use transparent_shared::history::shardset::Table;
    static PROFILE: std::sync::LazyLock<transparent_native::TableProfile> =
        std::sync::LazyLock::new(|| {
            transparent_native::TableProfile::new(
                transparent_shard::manifest::SCHEMA,
                DECOUPLED_2K_8K.name,
                "directory",
                Table::Directory.rows(&DECOUPLED_2K_8K),
                DECOUPLED_2K_8K.directory_row_bytes as u32,
            )
            .unwrap()
        });
    &PROFILE
}

async fn query_with_reply(origin: &str, set: &ShardSet) -> (Vec<u8>, Vec<u8>) {
    use transparent_shared::history::shardset::TableRef;
    let shard = set.get(1).unwrap();
    let source = shard
        .segment(TableRef::Directory, 0)
        .unwrap()
        .load()
        .unwrap();
    let width = shard.geometry.directory_row_bytes;
    let row = source
        .chunks_exact(width)
        .position(|r| r.iter().any(|b| *b != 0))
        .unwrap();
    assert_eq!(shard.geometry, &transparent_shard::layout::DECOUPLED_2K_8K);
    let profile = query_profile();
    let setup = get(
        origin,
        &format!("/v2/shards/1/revisions/{}/setup/directory/0", shard.digest),
    )
    .await;
    assert_eq!(setup.status(), StatusCode::OK, "setup for {}", shard.digest);
    let setup: serde_json::Value = setup.json().await.unwrap();
    let params = base64::Engine::decode(
        &base64::engine::general_purpose::STANDARD,
        setup["public_params"].as_str().unwrap(),
    )
    .unwrap();
    let (secret, upload) = profile.prepare(row).unwrap();
    let binding = transparent_shard::manifest::query_binding(&shard.digest, "directory");
    let mut body = binding.to_vec();
    body.extend(upload);
    let response = reqwest::Client::new()
        .post(format!(
            "{origin}/v2/shards/1/revisions/{}/query/directory",
            shard.digest
        ))
        .body(body.clone())
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let bytes = response.bytes().await.unwrap();
    assert_eq!(&bytes[..8], &binding);
    let decoded = profile.decode(&secret, &params, &bytes[16..]).unwrap();
    assert_eq!(decoded, source[row * width..(row + 1) * width]);
    (body, bytes.to_vec())
}

// A fresh query is decoded against producer bytes before it can be repeated.
// Reuse stays within one test and one immutable revision; every check still
// sends an actual HTTP request and compares the complete encrypted answer.
struct CheckedAnswer {
    path: String,
    body: Vec<u8>,
    reply: Vec<u8>,
}
impl CheckedAnswer {
    async fn new(origin: &str, set: &ShardSet) -> Self {
        let (body, reply) = query_with_reply(origin, set).await;
        Self {
            path: format!(
                "/v2/shards/1/revisions/{}/query/directory",
                set.get(1).unwrap().digest
            ),
            body,
            reply,
        }
    }
    async fn check(&self, origin: &str) {
        let response = reqwest::Client::new()
            .post(format!("{origin}{}", self.path))
            .header(reqwest::header::CONNECTION, "close")
            .body(self.body.clone())
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response.bytes().await.unwrap().as_ref(),
            self.reply.as_slice()
        );
    }
}

// Repeated recovery over the same warmed publication. Fast keeps interrupted
// staging and superseded activation.
#[cfg(feature = "qualification-tests")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn manager_keeps_warmed_recovery_private_when_the_publisher_advances() {
    let root = tempfile::tempdir().unwrap();
    let (directory, set, distribution) = immutable_publication(2);
    let rpc = canonical_rpc(root.path(), &set).await;
    let owner = authority(&directory, Some(distribution), rpc.client.clone());
    let tls = tls(root.path(), owner.clone()).await;
    let state = root.path().join("provider");
    let mut follow = manager(&tls, &state).await;
    follow.poll_once().await.unwrap();
    drop(follow);

    std::fs::write(&tls.control, "pause-current-2").unwrap();
    let mut restarted = restart_manager(&tls, &state).await;
    let work = tokio::spawn(async move {
        let result = restarted.poll_once().await;
        (restarted, result)
    });
    entered(&tls).await;
    owner.0.distribution_revision.fetch_add(1, Ordering::AcqRel);
    std::fs::write(&tls.control, "missing-inventory").unwrap();
    let (mut restarted, refused) = work.await.unwrap();
    assert!(refused.is_err());
    assert!(
        restarted.live().is_none(),
        "checked files alone cannot serve"
    );
    assert!(restarted.router().is_err());

    rpc.available.store(false, Ordering::Release);
    assert!(restarted.poll_once().await.is_err());
    assert!(
        restarted.live().is_none(),
        "a source outage cannot activate recovery"
    );
    rpc.available.store(true, Ordering::Release);
    std::fs::write(&tls.control, "").unwrap();
    let progress = restarted.poll_once().await.unwrap();
    let stages = progress
        .stages
        .expect("activate the privately checked inputs");
    assert_eq!(stages.loading_seconds, 0.0, "do not reload the saved set");
    assert_eq!(
        stages.prewarm_seconds, 0.0,
        "do not repeat completed warmup"
    );
    let (origin, task) = worker(restarted.live().unwrap()).await;
    query(&origin, &set).await;
    task.stop().await;
}

/// As on 2026-11-28: a reorg withdraws the current publication, and the
/// publisher then offers one on the new chain, here the same map under a newer
/// revision. The fenced worker refuses every wallet read meanwhile, so once it
/// has refused the withdrawal it must serve the offer within seconds, not after
/// a 10 s failure backoff.
#[cfg(feature = "qualification-tests")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_worker_fenced_by_a_reorg_serves_the_reoffer_within_seconds() {
    use std::time::Duration;
    use tower::ServiceExt;
    /// Whether `check` passes within `within`, tried every 20 ms.
    async fn eventually<F: std::future::Future<Output = bool>>(
        within: Duration,
        mut check: impl FnMut() -> F,
    ) -> bool {
        tokio::time::timeout(within, async {
            while !check().await {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .is_ok()
    }
    let root = tempfile::tempdir().unwrap();
    let (directory, set, distribution) = immutable_publication(2);
    let rpc = canonical_rpc(root.path(), &set).await;
    let owner = authority(&directory, Some(distribution), rpc.client.clone());
    let tls = tls(root.path(), owner.clone()).await;
    let mut follow = manager(&tls, &root.path().join("provider")).await;
    follow.poll_once().await.unwrap();
    let live = follow.live().unwrap();
    assert!(live.ready());
    let status = follow.router().unwrap();
    // The worker's last completed pass, as `/v1/provider-status` reports it.
    let synchronization = || {
        let status = status.clone();
        async move {
            let request = axum::http::Request::get("/v1/provider-status")
                .body(axum::body::Body::empty())
                .unwrap();
            let response = status.oneshot(request).await.unwrap();
            let body = axum::body::to_bytes(response.into_body(), 1 << 20)
                .await
                .unwrap();
            serde_json::from_slice::<serde_json::Value>(&body).unwrap()["synchronization"].clone()
        }
    };
    // What invalidate() and the next activation do to the advertised current.
    let offer = |withdrawn: bool| {
        let _gate = owner.0.publication_gate.lock().unwrap();
        owner.0.epoch.fetch_add(1, Ordering::AcqRel);
        owner.0.distribution_revision.fetch_add(1, Ordering::AcqRel);
        let from = if withdrawn { 2 } else { u64::MAX };
        owner.0.invalidated_from.store(from, Ordering::Release);
        owner.0.withdrawn.store(withdrawn, Ordering::Release);
    };
    offer(true);
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let running = tokio::spawn(follow.run_until(async {
        let _ = stopped.await;
    }));
    // Wait for the refusal itself. An offer racing the withdrawal pass would
    // fail that pass as a superseded anchor check instead.
    assert!(
        eventually(Duration::from_secs(15), || async {
            let sync = synchronization().await;
            sync["state"] == "refused"
                && sync["error"]
                    .as_str()
                    .is_some_and(|error| error.contains("withdrawn"))
        })
        .await,
        "the worker never refused the withdrawn publication"
    );
    assert!(!live.ready(), "the withdrawal fences the worker");
    offer(false);
    assert!(
        eventually(Duration::from_secs(8), || async { live.ready() }).await,
        "the fenced worker waited out its failure backoff"
    );
    stop.send(()).unwrap();
    let finished = tokio::time::timeout(Duration::from_secs(30), running).await;
    assert!(finished.unwrap().unwrap().is_none());
}

/// Reusing immutable transfers through a failed update rebuilds the same
/// publication the lifecycle and interrupted-activation cases already serve.
#[cfg(feature = "qualification-tests")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn manager_reuses_immutable_transfers_and_serves_through_failed_update() {
    let root = tempfile::tempdir().unwrap();
    let (directory, set, distribution) = immutable_publication(2);
    let rpc = canonical_rpc(root.path(), &set).await;
    let owner = authority(&directory, Some(distribution), rpc.client.clone());
    let tls = tls(root.path(), owner.clone()).await;
    let state = root.path().join("provider");
    let mut follow = manager(&tls, &state).await;
    let first = poll_after_collection(&mut follow).await;
    assert!(first.downloaded_files > 0);
    let stages = first.stages.expect("a changed pass reports its stages");
    assert!(stages.transfer_seconds > 0.0 && stages.prewarm_seconds > 0.0);
    let live = follow.live().unwrap();
    let (origin, task) = serve_worker(follow.router().unwrap()).await;
    let observed: serde_json::Value = get(&origin, "/v1/provider-status")
        .await
        .json()
        .await
        .unwrap();
    assert_eq!(observed["synchronization"]["state"], "synchronized");
    assert_eq!(
        observed["verified_publication"]["map_sha256"],
        set.map_digest
    );
    assert_eq!(observed["runtime_readiness"]["required"], true);
    assert_eq!(observed["archive_reachability"], serde_json::Value::Null);
    let original_answer = CheckedAnswer::new(&origin, &set).await;
    let count = artifact_requests(&tls);
    let unchanged = poll_after_collection(&mut follow).await;
    assert!(unchanged.unchanged);
    assert!(unchanged.stages.is_none());
    assert_eq!(unchanged.downloaded_bytes, 0);
    assert_eq!(count, artifact_requests(&tls));
    // The last activated change, with its stage timings, survives the 304.
    let observed: serde_json::Value = get(&origin, "/v1/provider-status")
        .await
        .json()
        .await
        .unwrap();
    let change = &observed["synchronization"]["last_change"]["progress"];
    assert_eq!(change["revision"], first.revision);
    assert!(change["stages"]["activation_seconds"].as_f64().is_some());
    // Missing many revisions does not require a retained delta base.
    owner.0.distribution_revision.store(40, Ordering::Release);
    let reused = poll_after_collection(&mut follow).await;
    assert_eq!(reused.revision, 40);
    assert_eq!(reused.downloaded_files, 0);
    assert_eq!(count, artifact_requests(&tls));
    let next_root = root.path().join("next");
    std::fs::create_dir(&next_root).unwrap();
    let (next_dir, next_set, next_distribution) = immutable_publication(3);
    advance(&owner, &next_dir, next_distribution);
    for fault in ["truncated", "corrupt", "missing"] {
        std::fs::write(&tls.control, fault).unwrap();
        assert!(follow.poll_once().await.is_err(), "{fault}");
        let observed: serde_json::Value = get(&origin, "/v1/provider-status")
            .await
            .json()
            .await
            .unwrap();
        assert_eq!(observed["synchronization"]["state"], "refused");
        assert_eq!(
            observed["verified_publication"]["map_sha256"],
            set.map_digest
        );
        assert_eq!(get(&origin, "/v1/ready").await.status(), StatusCode::OK);
        assert_eq!(
            live.command(Command::Status).await.unwrap()["active"]["map_sha256"],
            set.map_digest
        );
        original_answer.check(&origin).await;
    }
    // A restart during a failed update recovers the complete predecessor only
    // after live source checks; failure of the new transfer still leaves it up.
    task.stop().await;
    drop(live);
    drop(follow);
    std::fs::write(&tls.control, "missing").unwrap();
    let mut follow = restart_manager(&tls, &state).await;
    assert!(follow.poll_once().await.is_err());
    let live = follow
        .live()
        .expect("freshly checked predecessor survives restart/update failure");
    let (origin, task) = worker(live.clone()).await;
    original_answer.check(&origin).await;
    std::fs::write(&tls.control, "").unwrap();
    let updated = poll_after_collection(&mut follow).await;
    assert!(updated.downloaded_files > 0);
    assert!(
        updated.downloaded_files < first.downloaded_files,
        "unchanged archive metadata is reused"
    );
    assert_eq!(
        live.command(Command::Status).await.unwrap()["active"]["map_sha256"],
        next_set.map_digest
    );
    let next_answer = CheckedAnswer::new(&origin, &next_set).await;
    // Old exact sessions retain their source after normal handover.
    original_answer.check(&origin).await;
    // The newest range is not cumulative: the old retained tail can be
    // orphaned while its newer replacement is positively canonical.
    owner.0.distribution_revision.fetch_add(5, Ordering::AcqRel);
    owner.0.invalidated_from.store(4, Ordering::Release);
    *rpc.hash.write().unwrap() = Some("77".repeat(32));
    poll_after_collection(&mut follow).await;
    next_answer.check(&origin).await;
    assert_eq!(
        get(
            &origin,
            &format!(
                "/v2/shards/1/revisions/{}/setup/directory/0",
                set.get(1).unwrap().digest
            )
        )
        .await
        .status(),
        StatusCode::CONFLICT
    );
    // A later good same-revision answer cannot resurrect that retired view.
    *rpc.hash.write().unwrap() = Some(set.map.shards.last().unwrap().terminal_block_hash.clone());
    assert!(poll_after_collection(&mut follow).await.unchanged);
    assert_eq!(
        get(
            &origin,
            &format!(
                "/v2/shards/1/revisions/{}/setup/directory/0",
                set.get(1).unwrap().digest
            )
        )
        .await
        .status(),
        StatusCode::CONFLICT
    );
    let status = live.command(Command::Status).await.unwrap();
    assert_eq!(status["runtimes"]["built"], 0);
    assert_eq!(status["runtimes"]["shipped_fallbacks"], 0);
    rpc.available.store(false, Ordering::Release);
    assert!(follow.poll_once().await.is_err());
    next_answer.check(&origin).await;
    std::fs::write(&tls.control, "refused-body").unwrap();
    assert!(follow.poll_once().await.is_err());
    next_answer.check(&origin).await;
    task.stop().await;
    drop(live);
    drop(follow);
    std::fs::write(&tls.control, "").unwrap();
    rpc.available.store(true, Ordering::Release);
    std::fs::write(state.join("active.invalid.json"), b"[]").unwrap();
    let mut restarted = restart_manager(&tls, &state).await;
    assert!(restarted.live().is_none());
    let restored = poll_after_collection(&mut restarted).await;
    assert_eq!(restored.downloaded_files, 0);
    let status = restarted
        .live()
        .unwrap()
        .command(Command::Status)
        .await
        .unwrap();
    assert_eq!(status["active"]["map_sha256"], next_set.map_digest);
    assert!(status["revoked_digests"]
        .as_array()
        .unwrap()
        .contains(&serde_json::json!(set.get(1).unwrap().digest)));
    assert_eq!(status["runtimes"]["built"], 0);
    assert_eq!(status["runtimes"]["shipped_fallbacks"], 0);
    let (origin, task) = worker(restarted.live().unwrap()).await;
    next_answer.check(&origin).await;
    task.stop().await;
}

#[cfg(feature = "qualification-tests")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn manager_persists_invalidation_and_refuses_equal_revision_reenable_after_restart() {
    let root = tempfile::tempdir().unwrap();
    let (directory, set, distribution) = immutable_publication(2);
    let rpc = canonical_rpc(root.path(), &set).await;
    let owner = authority(&directory, Some(distribution), rpc.client.clone());
    let tls = tls(root.path(), owner.clone()).await;
    let state = root.path().join("provider");
    let mut follow = manager(&tls, &state).await;
    follow.poll_once().await.unwrap();
    let live = follow.live().unwrap();
    let (origin, task) = worker(live.clone()).await;
    owner.0.distribution_revision.fetch_add(1, Ordering::AcqRel);
    owner.0.invalidated_from.store(2, Ordering::Release);
    owner.0.withdrawn.store(true, Ordering::Release);
    // An intent-write failure must still fence memory and the owner's own
    // durable record. Startup then reconciles the two records conservatively.
    let records = std::fs::canonicalize(&state).unwrap();
    let refused = pir_publication::records::test_support::record_writer(
        &records.join("revocation-floor.json"),
        |_, _| Err(std::io::Error::other("record directory write refused")),
    );
    assert!(follow.poll_once().await.is_err());
    assert_eq!(
        get(&origin, "/v2/shards/init").await.status(),
        StatusCode::SERVICE_UNAVAILABLE
    );
    assert!(state.join("active.invalid.json").exists());
    let intent: serde_json::Value =
        serde_json::from_slice(&std::fs::read(state.join("revocation-floor.json")).unwrap())
            .unwrap();
    assert_eq!(intent["revision"], 0);
    drop(refused);
    task.stop().await;
    drop(live);
    drop(follow);
    owner.0.withdrawn.store(false, Ordering::Release);
    owner.0.invalidated_from.store(u64::MAX, Ordering::Release);
    let mut restarted = restart_manager(&tls, &state).await;
    assert!(restarted.poll_once().await.is_err());
    assert!(restarted.live().is_none());
    owner.0.distribution_revision.fetch_add(1, Ordering::AcqRel);
    restarted.poll_once().await.unwrap();
    let live = restarted.live().unwrap();
    let (origin, task) = worker(live.clone()).await;
    query(&origin, &set).await;
    // A later range above the retained anchor cannot hide a missed reorg.
    owner.0.distribution_revision.fetch_add(5, Ordering::AcqRel);
    owner.0.invalidated_from.store(3, Ordering::Release);
    *rpc.hash.write().unwrap() = Some("77".repeat(32));
    assert!(restarted.poll_once().await.is_err());
    assert_eq!(
        get(&origin, "/v2/shards/init").await.status(),
        StatusCode::SERVICE_UNAVAILABLE
    );
    assert!(live.command(Command::Status).await.unwrap()["invalidated"]
        .as_bool()
        .unwrap());
    task.stop().await;
}

async fn entered(tls: &Tls) {
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while !tls.control.with_extension("entered").exists() {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn manager_restarts_interrupted_staging_and_rejects_superseded_activation() {
    let root = tempfile::tempdir().unwrap();
    let (directory, set, distribution) = immutable_publication(2);
    let rpc = canonical_rpc(root.path(), &set).await;
    let owner = authority(&directory, Some(distribution), rpc.client.clone());
    let tls = tls(root.path(), owner.clone()).await;
    let state = root.path().join("provider");
    std::fs::write(&tls.control, "pause-artifact").unwrap();
    let mut follow = manager(&tls, &state).await;
    let work = tokio::spawn(async move { follow.poll_once().await });
    entered(&tls).await;
    assert!(!state.join("active.json").exists());
    work.abort();
    assert!(work.await.unwrap_err().is_cancelled());
    std::fs::write(&tls.control, "").unwrap();
    let mut restarted = restart_manager(&tls, &state).await;
    let activated = restarted.poll_once().await.unwrap();
    // A changed pass reports the wall time of each stage it ran.
    let stages = activated.stages.expect("a changed pass reports its stages");
    assert!(stages.transfer_seconds > 0.0 && stages.prewarm_seconds > 0.0);
    let live = restarted.live().unwrap();
    let (origin, task) = worker(live.clone()).await;
    query(&origin, &set).await;
    let next_root = root.path().join("next");
    std::fs::create_dir(&next_root).unwrap();
    let (next_dir, next_set, next_distribution) = immutable_publication(3);
    advance(&owner, &next_dir, next_distribution);
    let _ = std::fs::remove_file(tls.control.with_extension("entered"));
    std::fs::write(&tls.control, "pause-artifact").unwrap();
    let work = tokio::spawn(async move {
        let result = restarted.poll_once().await;
        (restarted, result)
    });
    entered(&tls).await;
    owner.0.distribution_revision.fetch_add(1, Ordering::AcqRel);
    query(&origin, &set).await;
    std::fs::write(&tls.control, "").unwrap();
    let (mut restarted, result) = work.await.unwrap();
    assert!(result.unwrap_err().to_string().contains("superseded"));
    assert_eq!(
        live.command(Command::Status).await.unwrap()["active"]["map_sha256"],
        set.map_digest
    );
    query(&origin, &set).await;
    // A durable pointer failure exercises the real activation path after all
    // fetching, strict loading and authority checks, leaving the old view live.
    std::fs::remove_file(state.join("active.json")).unwrap();
    std::fs::create_dir(state.join("active.json")).unwrap();
    assert!(restarted.poll_once().await.is_err());
    assert_eq!(
        live.command(Command::Status).await.unwrap()["active"]["map_sha256"],
        set.map_digest
    );
    query(&origin, &set).await;
    std::fs::remove_dir(state.join("active.json")).unwrap();
    let _ = std::fs::remove_file(tls.control.with_extension("entered"));
    std::fs::write(&tls.control, "pause-activation").unwrap();
    let work = tokio::spawn(async move { restarted.poll_once().await });
    entered(&tls).await;
    assert!(live.command(Command::Status).await.unwrap()["candidate"].is_object());
    query(&origin, &set).await;
    work.abort();
    assert!(work.await.unwrap_err().is_cancelled());
    task.stop().await;
    drop(live);
    std::fs::write(&tls.control, "").unwrap();
    // Saved staging/candidate state is not authority. Source outage on restart
    // cannot expose it, even though every immutable object is now cached.
    let mut restarted = restart_manager(&tls, &state).await;
    rpc.available.store(false, Ordering::Release);
    assert!(restarted.poll_once().await.is_err());
    assert!(restarted.live().is_none());
    rpc.available.store(true, Ordering::Release);
    let done = restarted.poll_once().await.unwrap();
    assert_eq!(done.downloaded_files, 0);
    let (origin, task) = worker(restarted.live().unwrap()).await;
    query(&origin, &next_set).await;
    task.stop().await;
}

#[cfg(feature = "qualification-tests")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn manager_checks_inventory_and_required_files_on_unchanged_maps() {
    let root = tempfile::tempdir().unwrap();
    let (directory, set, distribution) = immutable_publication(2);
    let original = distribution;
    let runtime = original
        .inventory()
        .artifacts
        .iter()
        .find(|a| a.kind == Kind::RecentRuntime)
        .unwrap()
        .clone();
    let rpc = canonical_rpc(root.path(), &set).await;
    let owner = authority(&directory, Some(original), rpc.client.clone());
    let tls = tls(root.path(), owner.clone()).await;
    let state = root.path().join("provider");
    let mut follow = manager(&tls, &state).await;
    follow.poll_once().await.unwrap();
    let live = follow.live().unwrap();
    let (origin, task) = worker(live.clone()).await;
    owner.0.distribution_revision.fetch_add(1, Ordering::AcqRel);
    std::fs::write(&tls.control, "missing-runtime").unwrap();
    assert!(follow.poll_once().await.is_err());
    query(&origin, &set).await;
    let status = live.command(Command::Status).await.unwrap();
    assert_eq!(status["last_preparation"]["outcome"], "runtime");
    assert_eq!(status["runtimes"]["built"], 0);
    assert_eq!(status["runtimes"]["shipped_fallbacks"], 0);
    std::fs::write(&tls.control, "").unwrap();
    owner.0.distribution_revision.fetch_add(1, Ordering::AcqRel);
    follow.poll_once().await.unwrap();
    // Check cached lengths, then charge the actual replacement transfer. A
    // truncated download cannot borrow a resident runtime to pass.
    // Objects are read-only inodes shared with staged trees; replace the cache
    // entry rather than write through the active publication's runtime.
    // Finish the initial checker first: replacing its pending primary path
    // would instead exercise artifact withdrawal, which has separate coverage.
    tokio::time::timeout(std::time::Duration::from_secs(3), async {
        loop {
            let status = live.command(Command::Status).await.unwrap();
            assert_eq!(status["artifact_validation"]["failed"], 0);
            if status["artifact_validation"]["pending"] == 0 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(2)).await;
        }
    })
    .await
    .expect("active artifacts finish their initial validation");
    let object = state.join("objects").join(&runtime.sha256);
    assert!(std::fs::metadata(&object).unwrap().permissions().readonly());
    std::fs::remove_file(&object).unwrap();
    std::fs::write(&object, b"corrupt").unwrap();
    std::fs::write(&tls.control, "truncated").unwrap();
    owner.0.distribution_revision.fetch_add(1, Ordering::AcqRel);
    assert!(follow.poll_once().await.is_err());
    query(&origin, &set).await;
    std::fs::write(&tls.control, "").unwrap();
    let repaired = follow.poll_once().await.unwrap();
    assert_eq!(repaired.downloaded_files, 1);
    task.stop().await;
}

#[cfg(feature = "qualification-tests")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn manager_refuses_changed_holdings_on_an_unchanged_map() {
    let root = tempfile::tempdir().unwrap();
    let (directory, set) = publication(root.path());
    prepare_recent(&directory, &set);
    let rpc = canonical_rpc(root.path(), &set).await;
    let owner = authority(
        &directory,
        Some(Finalized::prepare(&directory, &set, 2).unwrap()),
        rpc.client.clone(),
    );
    let tls = tls(root.path(), owner.clone()).await;
    let state = root.path().join("provider");
    let mut follow = manager(&tls, &state).await;
    follow.poll_once().await.unwrap();
    let live = follow.live().unwrap();
    let (origin, task) = worker(live.clone()).await;
    // Changing only holdings is a full inventory change, never an unchanged map
    // shortcut. PR2 preserves the existing owner assignment fence.
    let prepared =
        transparent_shared::runtime::prebuild::prepare_publication(&set, &directory, &[], &|| {
            false
        })
        .unwrap();
    assert!(prepared.failures.is_empty());
    let mut public = read_public(directory.clone()).unwrap();
    public.distribution = Some(Finalized::prepare(&directory, &set, 0).unwrap());
    *owner.0.active.write().unwrap() = Arc::new(public);
    owner.0.distribution_revision.fetch_add(1, Ordering::AcqRel);
    let failure = follow.poll_once().await.unwrap_err();
    assert!(
        failure
            .to_string()
            .contains(pir_query_server::transparent::history::live::ASSIGNMENT_CHANGED),
        "{failure}"
    );
    query(&origin, &set).await;
    task.stop().await;
}

// A validated withdrawal must reach the owner even when any one control-record
// write fails. Run the same probe at the ordinary and both activation polls.
async fn control_write_failure(pause_at: Option<u32>, failed_record: &str) {
    let high_water_fault = failed_record.split_once(':');
    let failed_records = if let Some((_, record)) = high_water_fault {
        vec![record]
    } else if failed_record == "both" {
        vec![
            "publisher-high-water.tmp",
            "publisher-high-water-fallback.tmp",
            "revocation-floor.tmp",
        ]
    } else if failed_record == "malformed" {
        vec!["revocation-floor.json"]
    } else {
        vec![failed_record]
    };
    let root = tempfile::tempdir().unwrap();
    let (directory, set, distribution) = immutable_publication(2);
    let rpc = canonical_rpc(root.path(), &set).await;
    let owner = authority(&directory, Some(distribution), rpc.client.clone());
    let tls = tls(root.path(), owner.clone()).await;
    let state = root.path().join("provider");
    if high_water_fault.is_some() {
        owner.0.distribution_revision.store(10, Ordering::Release);
    }
    let mut follow = manager(&tls, &state).await;
    follow.poll_once().await.unwrap();
    let live = follow.live().unwrap();
    let (origin, task) = worker(live.clone()).await;
    let answer = CheckedAnswer::new(&origin, &set).await;
    let saved_high_water = std::fs::read(state.join("publisher-high-water.json")).unwrap();
    if let Some((_, record)) = high_water_fault {
        if record.contains("fallback") {
            std::fs::write(state.join(record), &saved_high_water).unwrap();
        }
    }
    if failed_record == "both" {
        owner.0.distribution_revision.store(99, Ordering::Release);
    }
    owner.0.distribution_revision.fetch_add(1, Ordering::AcqRel);
    let result = if let Some(at) = pause_at {
        std::fs::write(&tls.control, format!("pause-current-{at}")).unwrap();
        let work = tokio::spawn(async move {
            let result = follow.poll_once().await;
            (follow, result)
        });
        entered(&tls).await;
        for record in &failed_records {
            if failed_record == "malformed"
                || high_water_fault.is_some_and(|(kind, _)| kind == "parse")
            {
                std::fs::write(state.join(record), b"{").unwrap();
                continue;
            }
            if record.ends_with(".json") {
                std::fs::remove_file(state.join(record)).unwrap();
            }
            std::fs::create_dir(state.join(record)).unwrap();
        }
        owner.0.distribution_revision.fetch_add(1, Ordering::AcqRel);
        // Exercise withdrawal alone at the first guard and an applicable range
        // while the publication remains eligible at the final guard.
        owner.0.withdrawn.store(at == 2, Ordering::Release);
        owner
            .0
            .invalidated_from
            .store(if at == 2 { u64::MAX } else { 2 }, Ordering::Release);
        std::fs::write(&tls.control, "").unwrap();
        let (returned, result) = work.await.unwrap();
        follow = returned;
        result
    } else {
        for record in &failed_records {
            if failed_record == "malformed"
                || high_water_fault.is_some_and(|(kind, _)| kind == "parse")
            {
                std::fs::write(state.join(record), b"{").unwrap();
                continue;
            }
            if record.ends_with(".json") {
                std::fs::remove_file(state.join(record)).unwrap();
            }
            std::fs::create_dir(state.join(record)).unwrap();
        }
        if let Some((_, failed)) = high_water_fault {
            // A broken safety file is not permission to call every error a
            // revocation: outage, malformed transport, wrong network, replay,
            // and a contradictory READABLE companion all preserve active A.
            rpc.available.store(false, Ordering::Release);
            assert!(follow.poll_once().await.is_err());
            rpc.available.store(true, Ordering::Release);
            assert_eq!(
                get(&origin, "/v2/shards/init").await.status(),
                StatusCode::OK
            );
            std::fs::write(&tls.control, "malformed-current").unwrap();
            assert!(follow.poll_once().await.is_err());
            std::fs::write(&tls.control, "").unwrap();
            assert_eq!(
                get(&origin, "/v2/shards/init").await.status(),
                StatusCode::OK
            );
            *rpc.genesis.write().unwrap() = "ff".repeat(32);
            assert!(follow.poll_once().await.is_err());
            *rpc.genesis.write().unwrap() = set.map.genesis_hash.clone();
            assert_eq!(
                get(&origin, "/v2/shards/init").await.status(),
                StatusCode::OK
            );
            owner.0.distribution_revision.store(9, Ordering::Release);
            owner.0.withdrawn.store(true, Ordering::Release);
            assert!(follow.poll_once().await.is_err());
            assert_eq!(
                get(&origin, "/v2/shards/init").await.status(),
                StatusCode::OK
            );
            owner.0.distribution_revision.store(11, Ordering::Release);
            let other = if failed.contains("fallback") {
                "publisher-high-water.json"
            } else {
                "publisher-high-water-fallback.json"
            };
            let mut contradiction: serde_json::Value =
                serde_json::from_slice(&saved_high_water).unwrap();
            contradiction["current"]["revision"] = serde_json::json!(12);
            std::fs::write(
                state.join(other),
                serde_json::to_vec(&contradiction).unwrap(),
            )
            .unwrap();
            assert!(follow.poll_once().await.is_err());
            assert_eq!(
                get(&origin, "/v2/shards/init").await.status(),
                StatusCode::OK
            );
            // A readable origin mismatch also remains a refusal, never evidence.
            contradiction["current"]["revision"] = serde_json::json!(10);
            contradiction["origin"] = serde_json::json!("https://another.invalid/");
            std::fs::write(
                state.join(other),
                serde_json::to_vec(&contradiction).unwrap(),
            )
            .unwrap();
            assert!(follow.poll_once().await.is_err());
            assert_eq!(
                get(&origin, "/v2/shards/init").await.status(),
                StatusCode::OK
            );
            std::fs::write(state.join(other), &saved_high_water).unwrap();
            // Reuse an independently validated encrypted answer while storage
            // is still broken, proving the controls did not silently fence it.
            answer.check(&origin).await;
        }
        owner.0.withdrawn.store(true, Ordering::Release);
        owner.0.invalidated_from.store(2, Ordering::Release);
        follow.poll_once().await
    };
    let error = result.unwrap_err().to_string();
    if let Some((kind, record)) = high_water_fault {
        assert!(
            error.contains(if kind == "read" { "directory" } else { "EOF" }),
            "original high-water storage error: {error}"
        );
        // A new Source has no trusted in-process baseline. The same malformed
        // or unreadable record must refuse before constructing any owner.
        let startup_root = root.path().join("startup-provider");
        std::fs::create_dir(&startup_root).unwrap();
        if kind == "read" {
            std::fs::create_dir(startup_root.join(record)).unwrap();
        } else {
            std::fs::write(startup_root.join(record), b"{").unwrap();
        }
        let mut startup = manager(&tls, &startup_root).await;
        assert!(startup.poll_once().await.is_err());
        assert!(startup.live().is_none());
    }
    assert_eq!(
        get(&origin, "/v2/shards/init").await.status(),
        StatusCode::SERVICE_UNAVAILABLE
    );
    // Reuse the exact valid encrypted request whose answer was independently
    // checked before invalidation. A binding/framing error cannot fake refusal.
    let response = reqwest::Client::new()
        .post(format!(
            "{origin}/v2/shards/1/revisions/{}/query/directory",
            set.get(1).unwrap().digest
        ))
        .body(answer.body.clone())
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::CONFLICT);
    for record in &failed_records {
        if failed_record == "malformed" || high_water_fault.is_some_and(|(kind, _)| kind == "parse")
        {
            std::fs::remove_file(state.join(record)).unwrap();
        } else {
            std::fs::remove_dir(state.join(record)).unwrap();
        }
        if high_water_fault.is_some() {
            std::fs::write(state.join(record), &saved_high_water).unwrap();
        }
    }
    owner.0.withdrawn.store(false, Ordering::Release);
    owner.0.invalidated_from.store(u64::MAX, Ordering::Release);
    assert!(follow.poll_once().await.is_err(), "same-revision reenable");
    task.stop().await;
    drop(live);
    drop(follow);
    let mut restarted = restart_manager(&tls, &state).await;
    assert!(
        restarted.poll_once().await.is_err(),
        "restart cannot erase revocation"
    );
    assert!(restarted.live().is_none());
    owner.0.distribution_revision.fetch_add(1, Ordering::AcqRel);
    restarted.poll_once().await.unwrap();
    let (origin, task) = worker(restarted.live().unwrap()).await;
    answer.check(&origin).await;
    task.stop().await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn manager_high_water_write_failure_still_fences_http() {
    control_write_failure(None, "publisher-high-water.tmp").await;
}
#[cfg(feature = "qualification-tests")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn manager_activation_poll_write_failure_still_fences_http() {
    control_write_failure(Some(2), "publisher-high-water.tmp").await;
}
#[cfg(feature = "qualification-tests")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn manager_final_poll_write_failure_still_fences_http() {
    control_write_failure(Some(3), "publisher-high-water.tmp").await;
}
#[cfg(feature = "qualification-tests")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn manager_owner_fence_write_failure_still_fences_http() {
    control_write_failure(None, "active.invalid.tmp").await;
}

// Different producer contents exercise reclamation through the real TLS manager,
// rather than calling Collect directly or populating a synthetic object cache.
#[cfg(feature = "qualification-tests")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn manager_collects_obsolete_objects_after_publication_contents_change() {
    let root = tempfile::tempdir().unwrap();
    let (directory, set, distribution) = immutable_publication(2);
    let rpc = canonical_rpc(root.path(), &set).await;
    let first_objects: std::collections::BTreeSet<_> = distribution
        .inventory()
        .artifacts
        .iter()
        .map(|artifact| artifact.sha256.clone())
        .collect();
    let owner = authority(&directory, Some(distribution), rpc.client.clone());
    let tls = tls(root.path(), owner.clone()).await;
    let state = root.path().join("provider");
    let mut follow = manager(&tls, &state).await;
    follow.poll_once().await.unwrap();
    let live = follow.live().unwrap();
    let first_tree = PathBuf::from(
        live.command(Command::Status).await.unwrap()["active"]["directory"]
            .as_str()
            .unwrap(),
    );
    let downloaded: std::collections::BTreeSet<_> = first_objects
        .into_iter()
        .filter(|digest| state.join("objects").join(digest).is_file())
        .collect();
    let (next_dir, next_set, next_distribution) = immutable_publication(3);
    let next_objects: std::collections::BTreeSet<_> = next_distribution
        .inventory()
        .artifacts
        .iter()
        .map(|artifact| artifact.sha256.clone())
        .collect();
    let obsolete: Vec<_> = downloaded.difference(&next_objects).collect();
    let shared: Vec<_> = downloaded.intersection(&next_objects).collect();
    assert!(
        !obsolete.is_empty(),
        "publications must contain different objects"
    );
    assert!(
        !shared.is_empty(),
        "publications must also share immutable objects"
    );
    advance(&owner, &next_dir, next_distribution);
    follow.poll_once().await.unwrap();
    // The first predecessor and its reusable downloads survive early collection.
    assert!(first_tree.is_dir());
    assert!(obsolete
        .iter()
        .all(|digest| state.join("objects").join(digest).is_file()));
    // Retire the first tree beyond both predecessor and unused-tree retention.
    for _ in 0..7 {
        owner.0.distribution_revision.fetch_add(1, Ordering::AcqRel);
        follow.poll_once().await.unwrap();
    }
    assert!(!first_tree.exists());
    assert!(obsolete
        .iter()
        .all(|digest| !state.join("objects").join(digest).exists()));
    assert!(shared
        .iter()
        .all(|digest| state.join("objects").join(digest).is_file()));
    let active = live.command(Command::Status).await.unwrap();
    assert_eq!(active["active"]["map_sha256"], next_set.map_digest);
    let (origin, task) = worker(live).await;
    query(&origin, &next_set).await;
    task.stop().await;
}

#[cfg(feature = "qualification-tests")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn manager_recovers_when_retained_orphan_rechecks_repeat() {
    for restart in [false, true] {
        let root = tempfile::tempdir().unwrap();
        // Both held shards must be fenced: the newer publication reuses one
        // canonical digest while the old snapshot still has an orphan sibling.
        let directory = root.path().join("first");
        copy_archive_publication(2, &directory);
        let set = ShardSet::open(&directory, 0).unwrap();
        let distribution = Finalized::prepare_full(&directory, &set, 2).unwrap();
        let rpc = canonical_rpc(root.path(), &set).await;
        let owner = authority(&directory, Some(distribution), rpc.client.clone());
        let tls = tls(root.path(), owner.clone()).await;
        let state = root.path().join("provider");
        let mut follow = manager(&tls, &state).await.with_full_holdings();
        follow.poll_once().await.unwrap();
        owner.0.distribution_revision.fetch_add(1, Ordering::AcqRel);
        owner.0.withdrawn.store(true, Ordering::Release);
        owner.0.invalidated_from.store(1, Ordering::Release);
        assert!(follow.poll_once().await.is_err());
        if restart {
            drop(follow);
            follow = restart_manager(&tls, &state).await.with_full_holdings();
        }
        // The old recent shard remains orphaned. The replacement's archive
        // shard is canonical again, but its digest is still durably fenced.
        *rpc.hash.write().unwrap() = Some("77".repeat(32));
        let next_dir = root.path().join("next");
        copy_archive_publication(3, &next_dir);
        let next_set = ShardSet::open(&next_dir, 0).unwrap();
        let next_distribution = Finalized::prepare_full(&next_dir, &next_set, 2).unwrap();
        owner.0.withdrawn.store(false, Ordering::Release);
        owner.0.invalidated_from.store(u64::MAX, Ordering::Release);
        advance(&owner, &next_dir, next_distribution);
        follow.poll_once().await.unwrap();
        let live = follow.live().unwrap();
        assert_eq!(
            live.command(Command::Status).await.unwrap()["active"]["map_sha256"],
            next_set.map_digest
        );
        let (origin, task) = worker(live).await;
        query(&origin, &next_set).await;
        assert_eq!(
            get(
                &origin,
                &format!(
                    "/v2/shards/1/revisions/{}/setup/directory/0",
                    set.get(1).unwrap().digest
                )
            )
            .await
            .status(),
            StatusCode::CONFLICT
        );
        task.stop().await;
    }
}

#[cfg(feature = "qualification-tests")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn manager_collects_failed_activations_without_a_successful_handover() {
    let root = tempfile::tempdir().unwrap();
    let (directory, set, distribution) = immutable_publication(2);
    let rpc = canonical_rpc(root.path(), &set).await;
    let owner = authority(&directory, Some(distribution), rpc.client.clone());
    let tls = tls(root.path(), owner.clone()).await;
    let state = root.path().join("provider");
    let mut follow = manager(&tls, &state).await;
    follow.poll_once().await.unwrap();
    let live = follow.live().unwrap();
    let (origin, task) = worker(live.clone()).await;
    let (next_dir, _, next_distribution) = immutable_publication(3);
    advance(&owner, &next_dir, next_distribution);
    // Every attempt reaches durable activation and fails there. No successful
    // handover can run the old success-only collection path.
    std::fs::remove_file(state.join("active.json")).unwrap();
    std::fs::create_dir(state.join("active.json")).unwrap();
    for _ in 0..12 {
        owner.0.distribution_revision.fetch_add(1, Ordering::AcqRel);
        assert!(follow.poll_once().await.is_err());
        let trees = std::fs::read_dir(&state)
            .unwrap()
            .filter_map(Result::ok)
            .filter(|e| e.file_name().to_string_lossy().starts_with("staging-"))
            .count();
        assert!(
            trees <= 5,
            "active, candidate and three unused trees: {trees}"
        );
    }
    assert_eq!(
        live.command(Command::Status).await.unwrap()["active"]["map_sha256"],
        set.map_digest
    );
    query(&origin, &set).await;
    task.stop().await;
}

#[cfg(feature = "qualification-tests")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn manager_collects_saved_failed_stages_when_restart_needs_no_handover() {
    let root = tempfile::tempdir().unwrap();
    let (directory, set, distribution) = immutable_publication(2);
    let rpc = canonical_rpc(root.path(), &set).await;
    let owner = authority(&directory, Some(distribution), rpc.client.clone());
    let tls = tls(root.path(), owner).await;
    let state = root.path().join("provider");
    let mut follow = manager(&tls, &state).await;
    follow.poll_once().await.unwrap();
    drop(follow);
    for revision in 10..20 {
        std::fs::create_dir(state.join(format!("staging-{revision}-100"))).unwrap();
    }
    let mut restarted = restart_manager(&tls, &state).await;
    assert!(restarted.poll_once().await.unwrap().unchanged);
    let trees = std::fs::read_dir(&state)
        .unwrap()
        .filter_map(Result::ok)
        .filter(|e| e.file_name().to_string_lossy().starts_with("staging-"))
        .count();
    assert_eq!(trees, 4, "saved active tree and three unused trees");
    let (origin, task) = worker(restarted.live().unwrap()).await;
    query(&origin, &set).await;
    task.stop().await;
}

#[cfg(feature = "qualification-tests")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn manager_bounds_memory_while_retaining_admitted_upload() {
    use tokio::io::AsyncWriteExt;
    use tower::ServiceExt;
    use transparent_shared::history::shardset::TableRef;
    let root = tempfile::tempdir().unwrap();
    let (directory, set, distribution) = immutable_publication(2);
    let rpc = canonical_rpc(root.path(), &set).await;
    let owner = authority(&directory, Some(distribution), rpc.client.clone());
    let tls = tls(root.path(), owner.clone()).await;
    let state = root.path().join("provider");
    let mut follow = manager(&tls, &state).await;
    follow.poll_once().await.unwrap();
    let live = follow.live().unwrap();
    let held = PathBuf::from(
        live.command(Command::Status).await.unwrap()["active"]["directory"]
            .as_str()
            .unwrap(),
    );
    let (origin, task) = worker(live.clone()).await;
    let shard = set.get(1).unwrap();
    let width = shard.geometry.directory_row_bytes;
    assert_eq!(shard.geometry, &transparent_shard::layout::DECOUPLED_2K_8K);
    let profile = query_profile();
    let setup: serde_json::Value = get(
        &origin,
        &format!("/v2/shards/1/revisions/{}/setup/directory/0", shard.digest),
    )
    .await
    .json()
    .await
    .unwrap();
    let params = base64::Engine::decode(
        &base64::engine::general_purpose::STANDARD,
        setup["public_params"].as_str().unwrap(),
    )
    .unwrap();
    let (secret, upload) = profile.prepare(0).unwrap();
    let binding = transparent_shard::manifest::query_binding(&shard.digest, "directory");
    let mut body = binding.to_vec();
    body.extend(upload);
    let (mut writer, reader) = tokio::io::duplex(body.len());
    let request = axum::http::Request::post(format!(
        "/v2/shards/1/revisions/{}/query/directory",
        shard.digest
    ))
    .header("content-length", body.len())
    .body(axum::body::Body::from_stream(
        tokio_util::io::ReaderStream::new(reader),
    ))
    .unwrap();
    let mut admitted = Box::pin(live.router().oneshot(request));
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(20), &mut admitted)
            .await
            .is_err()
    );
    // Same immutable map, new complete owner snapshots: no expensive fixture
    // growth, and no helper-only fake activation or explicit Collect command.
    // More activations than disk retention keeps, so trees are collected.
    for _ in 0..10 {
        owner.0.distribution_revision.fetch_add(1, Ordering::AcqRel);
        follow.poll_once().await.unwrap();
        let status = live.command(Command::Status).await.unwrap();
        assert!(status["retired_snapshots"].as_u64().unwrap() <= 4);
    }
    assert_eq!(
        live.command(Command::Status).await.unwrap()["retired_snapshots"],
        4,
        "held oldest plus three recent"
    );
    assert!(
        held.exists(),
        "the admitted request's tree survived collection"
    );
    writer.write_all(&body).await.unwrap();
    drop(writer);
    let response = admitted.await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let decoded = profile.decode(&secret, &params, &bytes[16..]).unwrap();
    let source = shard
        .segment(TableRef::Directory, 0)
        .unwrap()
        .load()
        .unwrap();
    assert_eq!(decoded, source[..width]);
    assert!(follow.poll_once().await.unwrap().unchanged);
    assert_eq!(
        live.command(Command::Status).await.unwrap()["retired_snapshots"],
        3
    );
    query(&origin, &set).await;
    assert!(state.join("objects").is_dir());
    // After admission ends, collection retains the active tree, three
    // predecessors and three unused trees. The old request no longer pins one.
    let trees: Vec<_> = std::fs::read_dir(&state)
        .unwrap()
        .filter_map(Result::ok)
        .map(|e| e.path().canonicalize().unwrap())
        .filter(|p| {
            p.file_name()
                .unwrap()
                .to_string_lossy()
                .starts_with("staging-")
        })
        .collect();
    assert_eq!(trees.len(), 7, "{trees:?}");
    assert!(
        !held.exists(),
        "the released request no longer pins its tree"
    );
    let active = live.command(Command::Status).await.unwrap()["active"]["directory"]
        .as_str()
        .map(PathBuf::from)
        .unwrap();
    assert!(trees.contains(&active));
    task.stop().await;
}

#[cfg(feature = "qualification-tests")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn manager_unreadable_revocation_floor_still_fences_http() {
    control_write_failure(None, "revocation-floor.json").await;
}

#[cfg(feature = "qualification-tests")]
async fn recovery_poll_write_failure(pause_at: u32) {
    let root = tempfile::tempdir().unwrap();
    let (directory, set, distribution) = immutable_publication(2);
    let rpc = canonical_rpc(root.path(), &set).await;
    let owner = authority(&directory, Some(distribution), rpc.client.clone());
    let tls = tls(root.path(), owner.clone()).await;
    let state = root.path().join("provider");
    let mut follow = manager(&tls, &state).await;
    follow.poll_once().await.unwrap();
    drop(follow);
    let mut restarted = restart_manager(&tls, &state).await;
    std::fs::write(&tls.control, format!("pause-current-{pause_at}")).unwrap();
    let work = tokio::spawn(async move {
        let result = restarted.poll_once().await;
        (restarted, result)
    });
    entered(&tls).await;
    std::fs::create_dir(state.join("publisher-high-water.tmp")).unwrap();
    owner.0.distribution_revision.fetch_add(1, Ordering::AcqRel);
    owner.0.withdrawn.store(true, Ordering::Release);
    owner.0.invalidated_from.store(2, Ordering::Release);
    std::fs::write(&tls.control, "").unwrap();
    let (restarted, result) = work.await.unwrap();
    assert!(result.is_err());
    assert!(
        restarted.live().is_none(),
        "recovery cannot expose the saved view"
    );
    let floor: serde_json::Value =
        serde_json::from_slice(&std::fs::read(state.join("revocation-floor.json")).unwrap())
            .unwrap();
    assert_eq!(floor["revision"], 2);
    assert!(floor["digests"]
        .as_array()
        .unwrap()
        .contains(&serde_json::json!(set.get(1).unwrap().digest)));
    drop(restarted);
    std::fs::remove_dir(state.join("publisher-high-water.tmp")).unwrap();
    owner.0.withdrawn.store(false, Ordering::Release);
    owner.0.invalidated_from.store(u64::MAX, Ordering::Release);
    let mut restarted = restart_manager(&tls, &state).await;
    assert!(restarted.poll_once().await.is_err());
    assert!(restarted.live().is_none());
    owner.0.distribution_revision.fetch_add(1, Ordering::AcqRel);
    restarted.poll_once().await.unwrap();
    let (origin, task) = worker(restarted.live().unwrap()).await;
    query(&origin, &set).await;
    task.stop().await;
}
#[cfg(feature = "qualification-tests")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn manager_recovery_poll_write_failure_keeps_saved_view_unexposed() {
    recovery_poll_write_failure(2).await;
}
#[cfg(feature = "qualification-tests")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn manager_recovery_final_poll_write_failure_keeps_saved_view_unexposed() {
    recovery_poll_write_failure(3).await;
}

#[cfg(feature = "qualification-tests")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn manager_missing_durable_revision_cannot_reenable_revoked_view() {
    // Lose both exact-revision writes, retaining only the owner's digest fence.
    // A large missed-revision jump prevents an old high-water-plus-one shortcut.
    control_write_failure(None, "both").await;
}

#[cfg(feature = "qualification-tests")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn manager_malformed_revocation_floor_still_fences_http() {
    control_write_failure(None, "malformed").await;
}

#[cfg(feature = "qualification-tests")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn manager_rejects_replayed_different_map_below_durable_revocation_floor() {
    let root = tempfile::tempdir().unwrap();
    let (directory, set, distribution) = immutable_publication(2);
    let rpc = canonical_rpc(root.path(), &set).await;
    let owner = authority(&directory, Some(distribution), rpc.client.clone());
    let tls = tls(root.path(), owner.clone()).await;
    let state = root.path().join("provider");
    let mut follow = manager(&tls, &state).await;
    follow.poll_once().await.unwrap();
    let (origin, task) = worker(follow.live().unwrap()).await;
    std::fs::create_dir(state.join("publisher-high-water.tmp")).unwrap();
    std::fs::create_dir(state.join("publisher-high-water-fallback.tmp")).unwrap();
    std::fs::create_dir(state.join("revocation-floor.tmp")).unwrap();
    owner.0.distribution_revision.store(100, Ordering::Release);
    owner.0.withdrawn.store(true, Ordering::Release);
    owner.0.invalidated_from.store(2, Ordering::Release);
    assert!(follow.poll_once().await.is_err());
    assert_eq!(
        get(&origin, "/v2/shards/init").await.status(),
        StatusCode::SERVICE_UNAVAILABLE
    );
    task.stop().await;
    drop(follow);
    std::fs::remove_dir(state.join("publisher-high-water.tmp")).unwrap();
    std::fs::remove_dir(state.join("publisher-high-water-fallback.tmp")).unwrap();
    std::fs::remove_dir(state.join("revocation-floor.tmp")).unwrap();
    let next_root = root.path().join("next");
    std::fs::create_dir(&next_root).unwrap();
    let (next_dir, next_set, next_distribution) = immutable_publication(3);
    advance(&owner, &next_dir, next_distribution);
    owner.0.distribution_revision.store(40, Ordering::Release);
    owner.0.withdrawn.store(false, Ordering::Release);
    owner.0.invalidated_from.store(u64::MAX, Ordering::Release);
    let mut restarted = restart_manager(&tls, &state).await;
    for revision in [40, 100] {
        owner
            .0
            .distribution_revision
            .store(revision, Ordering::Release);
        assert!(
            restarted.poll_once().await.is_err(),
            "a different map cannot bypass the saved revision100 floor at{revision}"
        );
        assert!(restarted.live().is_none());
    }
    owner.0.distribution_revision.store(101, Ordering::Release);
    restarted.poll_once().await.unwrap();
    let (origin, task) = worker(restarted.live().unwrap()).await;
    query(&origin, &next_set).await;
    task.stop().await;
}

#[cfg(feature = "qualification-tests")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn manager_primary_read_failure_at_poll_still_fences_http() {
    control_write_failure(None, "read:publisher-high-water.json").await;
}

#[cfg(feature = "qualification-tests")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn manager_primary_read_failure_at_guard_still_fences_http() {
    control_write_failure(Some(2), "read:publisher-high-water.json").await;
}

#[cfg(feature = "qualification-tests")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn manager_primary_parse_failure_at_poll_still_fences_http() {
    control_write_failure(None, "parse:publisher-high-water.json").await;
}

#[cfg(feature = "qualification-tests")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn manager_primary_parse_failure_at_guard_still_fences_http() {
    control_write_failure(Some(3), "parse:publisher-high-water.json").await;
}

#[cfg(feature = "qualification-tests")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn manager_fallback_read_failure_at_poll_still_fences_http() {
    control_write_failure(None, "read:publisher-high-water-fallback.json").await;
}

#[cfg(feature = "qualification-tests")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn manager_fallback_read_failure_at_guard_still_fences_http() {
    control_write_failure(Some(2), "read:publisher-high-water-fallback.json").await;
}

#[cfg(feature = "qualification-tests")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn manager_fallback_parse_failure_at_poll_still_fences_http() {
    control_write_failure(None, "parse:publisher-high-water-fallback.json").await;
}

#[cfg(feature = "qualification-tests")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn manager_fallback_parse_failure_at_guard_still_fences_http() {
    control_write_failure(Some(3), "parse:publisher-high-water-fallback.json").await;
}

#[cfg(feature = "qualification-tests")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn manager_double_intent_write_failure_retains_exact_negative_revision() {
    let root = tempfile::tempdir().unwrap();
    let (directory, set, distribution) = immutable_publication(2);
    let rpc = canonical_rpc(root.path(), &set).await;
    let owner = authority(&directory, Some(distribution), rpc.client.clone());
    let tls = tls(root.path(), owner.clone()).await;
    let state = root.path().join("provider");
    let mut follow = manager(&tls, &state).await;
    follow.poll_once().await.unwrap();
    let (origin, task) = worker(follow.live().unwrap()).await;
    let encrypted = query_and_upload(&origin, &set).await;
    let records = std::fs::canonicalize(&state).unwrap();
    let refused: Vec<_> = ["revocation-floor.json", "revocation-fallback.json"]
        .into_iter()
        .map(|name| {
            pir_publication::records::test_support::record_writer(&records.join(name), |_, _| {
                Err(std::io::Error::other("record directory write refused"))
            })
        })
        .collect();
    owner.0.distribution_revision.store(100, Ordering::Release);
    std::fs::write(&tls.control, "pause-anchor").unwrap();
    let work = tokio::spawn(async move {
        let result = follow.poll_once().await;
        (follow, result)
    });
    entered(&tls).await;
    // The actual producer already returned eligible Current100. Its delegated
    // source now rejects the exact anchor without changing that revision.
    *rpc.hash.write().unwrap() = Some("ff".repeat(32));
    std::fs::write(&tls.control, "").unwrap();
    let (mut follow, result) = work.await.unwrap();
    let error = result.unwrap_err().to_string();
    assert!(
        error.contains("directory"),
        "original intent storage error: {error}"
    );
    let high_water: serde_json::Value =
        serde_json::from_slice(&std::fs::read(state.join("publisher-high-water.json")).unwrap())
            .unwrap();
    assert_eq!(high_water["current"]["revision"], 100);
    assert_eq!(high_water["current"]["eligibility"], "canonical");
    let intent: serde_json::Value =
        serde_json::from_slice(&std::fs::read(state.join("revocation-floor.json")).unwrap())
            .unwrap();
    assert_eq!(
        intent["revision"], 0,
        "both exact intent writes really failed"
    );
    assert_eq!(
        get(&origin, "/v2/shards/init").await.status(),
        StatusCode::SERVICE_UNAVAILABLE
    );
    drop(refused);
    *rpc.hash.write().unwrap() = Some(set.map.shards.last().unwrap().terminal_block_hash.clone());
    assert!(
        follow.poll_once().await.is_err(),
        "same revision cannot erase exact-anchor negative"
    );
    assert_eq!(
        get(&origin, "/v2/shards/init").await.status(),
        StatusCode::SERVICE_UNAVAILABLE
    );
    let response = reqwest::Client::new()
        .post(format!(
            "{origin}/v2/shards/1/revisions/{}/query/directory",
            set.get(1).unwrap().digest
        ))
        .body(encrypted)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::CONFLICT);
    owner.0.distribution_revision.store(101, Ordering::Release);
    follow.poll_once().await.unwrap();
    query(&origin, &set).await;
    task.stop().await;
}

/// The controller advances through successive stored publications
/// (the first changes the row the oracle queries, the next two add empty
/// blocks) while a full-holdings consumer follows it over TLS. After every
/// update the consumer's worker answers a fresh private query for that row:
/// the decoded row equals the producer's bytes of the publication just
/// activated, and repeating the request returns the identical encrypted
/// answer.
// Successive stored publications rebuild the same consumer path the history
// HTTP smoke already checks after a cached restart.
#[cfg(feature = "qualification-tests")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn http_consumers_answer_from_successive_stored_publications() {
    use transparent_shared::history::shardset::{TableRef, OBJECT_STORE};
    let root = tempfile::tempdir().unwrap();
    copy_fixture_tree(
        &prepared_fixture(2).join("journal"),
        &root.path().join("journal"),
    );
    // Every runtime is already prepared, so each update builds only what
    // it changes.
    let initial = root.path().join("initial");
    copy_archive_publication(2, &initial);
    let tip = Arc::new(AtomicU64::new(2));
    let node_tip = tip.clone();
    let rpc_app = axum::Router::new().route(
        "/",
        axum::routing::post(move |axum::Json(request): axum::Json<serde_json::Value>| {
            let tip = node_tip.clone();
            async move {
                let value = match request["method"].as_str().unwrap() {
                    "getblockcount" => serde_json::json!(tip.load(Ordering::Acquire)),
                    "getblockhash" => {
                        let h = request["params"][0].as_u64().unwrap();
                        serde_json::json!(if h == 0 {
                            transparent_filter::MAINNET_GENESIS_DISPLAY.to_string()
                        } else {
                            BlockHash::from_internal_bytes([h as u8; 32]).to_display_hex()
                        })
                    }
                    other => panic!("unexpected source method {other}"),
                };
                axum::Json(serde_json::json!({"result":value,"error":null,"id":request["id"]}))
            }
        }),
    );
    let (rpc_origin, _node) = serve_worker(rpc_app).await;
    let cookie = root.path().join("cookie");
    std::fs::write(&cookie, "fixture:fixture").unwrap();
    let rpc = crate::ingest::zakura::connect(&rpc_origin, &cookie).unwrap();
    let owner = authority(&initial, None, rpc.clone());
    let tls = tls(root.path(), owner.clone()).await;
    let publications = root.path().join("publications");
    std::fs::create_dir(&publications).unwrap();
    let config = Config {
        data_dir: root.path().join("journal"),
        publication_root: publications.clone(),
        initial_publication: initial,
        recent_from: 2,
        recent_geometry: "decoupled-2k-8k".into(),
        archive_geometry: "decoupled-32k-32k".into(),
        rpc_url: rpc_origin,
        rpc_cookie: cookie,
        listen: "127.0.0.1:0".parse().unwrap(),
        source_sha: "fixture".into(),
        directory_choice: publication::DirectoryChoice::Off,
        range_profile: transparent_filter::RANGE_PROFILE.into(),
        follow_journal: true,
        snapshot_dir: None,
    };
    let reader = Arc::new(tokio::sync::Mutex::new(
        PackedJournalStore::open_existing(&config.data_dir).unwrap(),
    ));
    let mut writer = PackedJournalStore::open(
        &config.data_dir,
        transparent_filter::MAINNET_GENESIS_DISPLAY,
        0,
        JournalMode::EventsOnly,
    )
    .unwrap();
    let (notify, _) = tokio::sync::watch::channel(0);
    let mut input = HistoryIngestion::fixture(&config, &rpc, &reader, &owner, &notify).await;
    let mut consumer = manager(&tls, &root.path().join("consumer"))
        .await
        .with_full_holdings();
    let mut first_download = None;
    // The initial publication's row.
    let mut previous_row = {
        let set = ShardSet::open(&config.initial_publication, 0).unwrap();
        let rows = set
            .get(1)
            .unwrap()
            .segment(TableRef::Directory, 0)
            .unwrap()
            .load()
            .unwrap();
        let width = set.get(1).unwrap().geometry.directory_row_bytes;
        rows.chunks_exact(width)
            .find(|r| r.iter().any(|b| *b != 0))
            .map(<[u8]>::to_vec)
    };
    for height in 3..=5u64 {
        // The oracle's script receives again once, so its row changes.
        let mut added = Vec::new();
        if height == 3 {
            added = writer.events_at(2).unwrap().unwrap();
            let TransparentEvent::Receive(event) = &mut added[0].1 else {
                unreachable!()
            };
            event.height = 3;
            event.txid = transparent_events::Txid([8; 32]);
            event.value = 60_000;
        }
        writer
            .append_events_block(
                height,
                BlockHash::from_internal_bytes([height as u8; 32]),
                &added,
            )
            .unwrap();
        writer.commit().unwrap();
        tip.store(height, Ordering::Release);
        input.pass().await.unwrap();
        publish_candidate(
            &config,
            &rpc,
            &reader,
            &owner,
            |geometry| {
                let mut policy = DecoupledPolicy::for_geometry(geometry);
                if !cfg!(feature = "qualification-tests") {
                    policy.scripts.target = 2;
                }
                policy
            },
            cfg!(feature = "qualification-tests").then(|| config.archive_geometry.clone()),
            cfg!(feature = "qualification-tests").then_some(config.recent_from),
        )
        .await
        .unwrap();
        collect_candidates(&config, &owner).unwrap();
        let active = owner.0.active.read().unwrap().publication.clone();
        assert_eq!(active.height, height);
        assert_eq!(active.directory.parent(), Some(publications.as_path()));
        // The publication links its tables into the store; HTTP serves the
        // bytes those links name.
        let set = ShardSet::open(
            &active.directory,
            transparent_shared::history::shardset::DEFAULT_RETAIN_REVISIONS,
        )
        .unwrap();
        let shard = set.get(1).unwrap();
        let source = shard.segment(TableRef::Directory, 0).unwrap();
        let link = std::fs::read_link(source.path()).unwrap();
        assert_eq!(
            link,
            Path::new("../..").join(OBJECT_STORE).join(source.sha256())
        );
        let progress = consumer.poll_once().await.unwrap();
        assert!(!progress.unchanged, "{progress:?}");
        // Later updates send only what changed.
        let first = *first_download.get_or_insert(progress.downloaded_bytes);
        if height > 3 {
            assert!(progress.downloaded_bytes < first, "{progress:?}");
        }
        let (origin, listening) = worker(consumer.live().unwrap()).await;
        let answer = CheckedAnswer::new(&origin, &set).await;
        answer.check(&origin).await;
        listening.stop().await;
        // The oracle row the answer decoded to is this publication's.
        let rows = source.load().unwrap();
        let width = shard.geometry.directory_row_bytes;
        let row = rows
            .chunks_exact(width)
            .find(|r| r.iter().any(|b| *b != 0))
            .unwrap()
            .to_vec();
        // Rows are bound to their revision: an answer from the replaced
        // publication would not decode to this one.
        assert_ne!(previous_row.as_ref(), Some(&row), "height {height}");
        previous_row = Some(row);
    }
}
