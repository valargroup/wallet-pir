//! Journal ingestion, scheduled by the root publisher, and local preparation
//! run independently. A bounded latest-work slot coalesces committed coverage
//! while one publication prepares.
use crate::{
    chain_source::{Prevouts, ZakuraClient},
    ingest::EnhanceJournal,
    publisher::{EnhancePublisher, PublicationWork},
};
use pir_pipeline::{
    ingestion::{BlockId, ChainFeed, ChainObservation, Ingestion},
    publisher::PublicationInput,
    FailurePolicy,
};
pub type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

/// Canonical node access and the shared spent-output cache used during extraction.
pub struct CanonicalSource {
    pub rpc: ZakuraClient,
    pub prevouts: std::sync::Arc<Prevouts>,
}

/// Exponential capped retry backoff for Enhance ingestion failures.
///
/// Prevents a permanently or transiently failing height from hammering the
/// shared split-chain RPC with 64-way concurrent bursts on every poll and
/// starving sibling products such as Status.
#[derive(Debug, Default)]
struct IngestRetryBackoff {
    consecutive_failures: u32,
    next_attempt_at: Option<tokio::time::Instant>,
}

impl IngestRetryBackoff {
    const BASE_DELAY: std::time::Duration = std::time::Duration::from_secs(2);
    const MAX_DELAY: std::time::Duration = std::time::Duration::from_secs(60);

    /// The wait after this many failures in a row: 2 seconds, doubling up to 60.
    fn delay_for_failure(consecutive_failures: u32) -> std::time::Duration {
        let shift = consecutive_failures.saturating_sub(1).min(5);
        let secs = Self::BASE_DELAY.as_secs().saturating_mul(1u64 << shift);
        std::time::Duration::from_secs(secs).min(Self::MAX_DELAY)
    }

    /// Counts a failure at `now` and returns how long the next attempt waits.
    fn record_failure(&mut self, now: tokio::time::Instant) -> std::time::Duration {
        self.consecutive_failures = self.consecutive_failures.saturating_add(1);
        let delay = Self::delay_for_failure(self.consecutive_failures);
        self.next_attempt_at = Some(now + delay);
        delay
    }

    /// Clears the failures, so the next attempt runs at once and at full width.
    fn record_success(&mut self) {
        self.consecutive_failures = 0;
        self.next_attempt_at = None;
    }

    /// Whether the last attempt failed, so the next one reads a single block first.
    fn is_probing(&self) -> bool {
        self.consecutive_failures > 0
    }

    /// How long the next attempt still has to wait at `now`, or `None` once it may run.
    fn remaining(&self, now: tokio::time::Instant) -> Option<std::time::Duration> {
        self.next_attempt_at
            .and_then(|deadline| deadline.checked_duration_since(now))
            .filter(|remaining| !remaining.is_zero())
    }
}

/// The Enhance journal's writer operations. Withdrawal persists before rewind;
/// journal commits proceed independently of preparation, and a prepared token
/// can only publish under its original fence.
pub struct EnhanceIngestion {
    pub journal: EnhanceJournal,
    pub publisher: EnhancePublisher,
    pub source: CanonicalSource,
    latest: tokio::sync::watch::Sender<Option<PublicationWork>>,
    retry_backoff: IngestRetryBackoff,
    shutdown: Option<pir_pipeline::service::Shutdown>,
}
impl EnhanceIngestion {
    /// The writer and the latest-work slot its caught-up coverage fills.
    pub fn new(
        journal: EnhanceJournal,
        publisher: EnhancePublisher,
        source: CanonicalSource,
    ) -> (Self, tokio::sync::watch::Receiver<Option<PublicationWork>>) {
        let (latest, pending) = tokio::sync::watch::channel(None);
        (
            Self {
                journal,
                publisher,
                source,
                latest,
                retry_backoff: IngestRetryBackoff::default(),
                shutdown: None,
            },
            pending,
        )
    }

    /// Attaches a shutdown handle so retry backoff sleeps cancel immediately.
    pub fn with_shutdown(mut self, shutdown: pir_pipeline::service::Shutdown) -> Self {
        self.shutdown = Some(shutdown);
        self
    }
}
fn identity(block: &crate::journal::JournalBlock) -> BlockId {
    BlockId {
        height: block.height,
        hash: block.hash.clone(),
    }
}
impl Ingestion for EnhanceIngestion {
    type Error = Box<dyn std::error::Error + Send + Sync>;
    fn start_height(&self, _tip: u64) -> u64 {
        self.publisher.network().activation_height()
    }
    fn committed(&self) -> Option<BlockId> {
        self.journal.records().blocks().last().map(identity)
    }
    async fn checkpoint_at_or_below(&self, height: u64) -> Option<BlockId> {
        let blocks = self.journal.records().blocks();
        let index = blocks.partition_point(|block| block.height <= height);
        index.checked_sub(1).map(|index| identity(&blocks[index]))
    }
    async fn withdraw_above(&mut self, keep: Option<&BlockId>) -> Result<()> {
        let retained = keep
            .and_then(|keep| {
                self.journal
                    .records()
                    .blocks()
                    .iter()
                    .find(|block| block.height == keep.height)
            })
            .map_or(0, |block| block.first_position + block.action_count);
        self.publisher.revoke_after(retained)?;
        // Work reserved before the withdrawal can no longer publish. Waking the
        // publication task lets it serve the withdrawn publication again, if it
        // still checks out, while the replacement is ingested and built.
        self.latest.send_replace(None);
        Ok(())
    }
    async fn rewind(&mut self, keep: Option<&BlockId>) -> Result<()> {
        Ok(self
            .journal
            .rewind_to_height(keep.map(|keep| keep.height))?)
    }
    async fn ingest(&mut self, from: u64, through: u64) -> Result<()> {
        if let Some(wait) = self.retry_backoff.remaining(tokio::time::Instant::now()) {
            match &self.shutdown {
                Some(shutdown) => {
                    tokio::select! {
                        biased;
                        _ = shutdown.cancelled() => return Ok(()),
                        _ = tokio::time::sleep(wait) => {}
                    }
                }
                None => tokio::time::sleep(wait).await,
            }
        }
        let network = match self.publisher.network() {
            enhance_shared::EnhanceNetwork::Main => zakura_server_chain::Network::Mainnet,
            enhance_shared::EnhanceNetwork::Test => zakura_server_chain::Network::Testnet,
        };
        const CONCURRENCY: usize = 64;
        const COMMIT_BATCH: usize = 2048;

        let mut next_height = from;
        // After any ingestion failure, probe only the failing height serially
        // before fanning out 64-way prefetching so a persistent block error
        // issues at most one RPC per capped backoff window.
        if self.retry_backoff.is_probing() && next_height <= through {
            let block = crate::chain_source::block_for_network(
                &self.source.rpc,
                network,
                next_height,
                &self.source.prevouts,
            )
            .await?;
            self.journal.append_block(&block)?;
            self.retry_backoff.record_success();
            next_height += 1;
        }

        // Cancels the reads still running when a failed one ends the batch.
        let mut reads = pir_pipeline::service::Tasks::default();
        let mut inflight = std::collections::VecDeque::with_capacity(CONCURRENCY);
        let mut pending_commit = Vec::with_capacity(COMMIT_BATCH);
        while next_height <= through || !inflight.is_empty() {
            while next_height <= through && inflight.len() < CONCURRENCY {
                let rpc = self.source.rpc.clone();
                let prevouts = self.source.prevouts.clone();
                let height = next_height;
                let read = tokio::spawn(async move {
                    crate::chain_source::block_for_network(&rpc, network, height, &prevouts).await
                });
                reads.own(&read);
                inflight.push_back(read);
                next_height += 1;
            }
            if let Some(handle) = inflight.pop_front() {
                let read: Result<_> = match handle.await {
                    Ok(read) => read.map_err(Into::into),
                    Err(error) => Err(error.into()),
                };
                let block = match read {
                    Ok(block) => block,
                    Err(error) => {
                        // Keep the blocks already read, so a source that fails now and
                        // then still makes progress.
                        self.journal.append_blocks(&pending_commit)?;
                        return Err(error);
                    }
                };
                pending_commit.push(block);
                if pending_commit.len() >= COMMIT_BATCH {
                    self.journal.append_blocks(&pending_commit)?;
                    pending_commit.clear();
                }
            }
        }
        if !pending_commit.is_empty() {
            self.journal.append_blocks(&pending_commit)?;
        }
        self.retry_backoff.record_success();
        Ok(())
    }
    /// Offer publication only for coverage reconciled with the observed tip.
    async fn caught_up(&mut self, _: &ChainObservation) -> Result<()> {
        if let Some(work) = self.publisher.work(self.journal.records())? {
            self.latest.send_replace(Some(work));
        }
        Ok(())
    }
    fn failed(&mut self, error: &Self::Error) -> FailurePolicy {
        let backoff = self
            .retry_backoff
            .record_failure(tokio::time::Instant::now());
        tracing::error!(
            %error,
            consecutive_failures = self.retry_backoff.consecutive_failures,
            backoff_seconds = backoff.as_secs(),
            "Enhance journal ingestion deferred"
        );
        FailurePolicy::NextPoll
    }
}

/// Supervise root-scheduled ingestion, HTTP, and one coalescing publication
/// task until shutdown. Journal commits continue during preparation; in-flight
/// publication finishes its owner operation before the publication task exits.
/// Before each acquisition the publication task serves a publication that a
/// restart or shallow rewind withdrew again, if it still checks out
/// ([`EnhancePublisher::restore`]).
pub async fn run_until<E>(
    executor: E,
    feed: ChainFeed,
    publisher: EnhancePublisher,
    journal: EnhanceJournal,
    source: CanonicalSource,
    http: tokio::task::JoinHandle<std::io::Result<()>>,
    shutdown: pir_pipeline::service::Shutdown,
) -> Result<()>
where
    E: pir_pipeline::publisher::PublisherExecutor + pir_pipeline::ingestion::IngestionExecutor,
{
    let (ingestion, pending) = EnhanceIngestion::new(journal, publisher.clone(), source);
    let ingestion = ingestion.with_shutdown(shutdown.clone());
    let preparing = publisher.clone();
    let stop = shutdown.clone();
    let publishing = executor.clone();
    let publication = tokio::spawn(async move {
        publishing
            .run(
                PublicationWorkflow {
                    publisher: preparing,
                    shutdown: stop.clone(),
                    pending,
                    closed: false,
                },
                stop,
            )
            .await
            .map_err(Box::<dyn std::error::Error + Send + Sync>::from)
    });
    // A stopped listener or publication task stops ingestion after its operation.
    let mut publication = std::pin::pin!(publication);
    let mut http = std::pin::pin!(http);
    let ingesting = executor.ingest(ingestion, feed, shutdown.clone());
    let mut ingesting = std::pin::pin!(ingesting);
    let unexpected = tokio::select! {
        result = &mut ingesting => {
            // Finished ingestion has dropped its writer, closing the latest-work
            // slot. A running publication finishes its current owner operation
            // before observing shutdown or closure.
            publication.await??;
            return result;
        }
        joined = &mut publication => Some(joined),
        _ = &mut http => None,
    };
    let requested = shutdown.requested();
    shutdown.request();
    let result = ingesting.await;
    match unexpected {
        Some(joined) => joined??,
        None => publication.await??,
    }
    if !requested {
        return result.and(Err("Enhance publisher task stopped".into()));
    }
    result
}

struct PublicationWorkflow {
    shutdown: pir_pipeline::service::Shutdown,
    publisher: EnhancePublisher,
    pending: tokio::sync::watch::Receiver<Option<PublicationWork>>,
    closed: bool,
}
impl pir_pipeline::publisher::Publisher for PublicationWorkflow {
    type Error = String;
    type Report = ();
    type Publication<'a>
        = crate::publisher::preparation::EnhancePublication<'a>
    where
        Self: 'a;
    /// Serves the withdrawn publication again while the next one prepares. A
    /// publication that fails its checks stays withdrawn, as before.
    async fn background<E: pir_pipeline::publisher::PublisherExecutor>(
        &mut self,
        executor: E,
    ) -> std::result::Result<(), String> {
        let restoring = std::time::Instant::now();
        match self
            .publisher
            .restore(executor, self.shutdown.clone())
            .await
        {
            Ok(true) => tracing::info!(
                seconds = restoring.elapsed().as_secs_f64(),
                "Enhance serves its previous publication again"
            ),
            Ok(false) => {}
            Err(error) => {
                tracing::warn!(%error, "Enhance previous publication stays withdrawn")
            }
        }
        Ok(())
    }
    async fn acquire(
        &mut self,
    ) -> std::result::Result<PublicationInput<Self::Publication<'_>>, String> {
        match self.pending.borrow_and_update().clone() {
            Some(work) if self.publisher.published(&work) => Ok(PublicationInput::Unchanged),
            Some(work) => self
                .publisher
                .publication(work)
                .map(|work| PublicationInput::NewMaterial(work.stopping(self.shutdown.clone()))),
            None => Ok(PublicationInput::Unchanged),
        }
    }
    fn settled(&mut self) -> std::result::Result<pir_pipeline::publisher::Control, String> {
        Ok(if self.closed {
            pir_pipeline::publisher::Control::Complete
        } else {
            pir_pipeline::publisher::Control::Continue
        })
    }
    fn completed(&mut self, _: ()) {
        self.publisher.publication_finished(None);
    }
    fn failed(&mut self, error: &Self::Error) -> FailurePolicy {
        self.publisher.publication_finished(Some(error.clone()));
        tracing::error!(%error, "Enhance local publication deferred");
        FailurePolicy::NextPoll
    }
    async fn wait(&mut self) -> std::result::Result<(), String> {
        self.closed = self.pending.changed().await.is_err();
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{collections::BTreeMap, fs, path::Path};

    fn files(root: &Path) -> BTreeMap<std::path::PathBuf, Vec<u8>> {
        let mut found = BTreeMap::new();
        for entry in fs::read_dir(root).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                found.extend(files(&path));
            } else {
                found.insert(path.clone(), fs::read(path).unwrap());
            }
        }
        found
    }

    /// An existing journal opens in place: coverage comes from its committed
    /// blocks, and an unchanged-tip pass leaves every journal byte unchanged.
    #[tokio::test]
    async fn existing_journal_resumes_in_place_and_rewinds_only_on_request() {
        let root = tempfile::tempdir().unwrap();
        let records = vec![vec![0u8; enhance_shared::RECORD_BYTES]; 3];
        {
            let mut journal = EnhanceJournal::open(root.path()).unwrap();
            for _ in 0..3 {
                journal.append_fixture_block(&records).unwrap();
            }
        }
        let journal_dir = root.path().join("enhance");
        let before = files(&journal_dir);
        let cookie = root.path().join("cookie");
        fs::write(&cookie, "fixture:fixture").unwrap();
        let rpc = ZakuraClient::from_cookie_file("http://127.0.0.1:1", cookie).unwrap();
        let publisher =
            EnhancePublisher::open(&root.path().join("publication"), rpc.clone()).unwrap();
        let (mut ingestion, _pending) = EnhanceIngestion::new(
            EnhanceJournal::open(root.path()).unwrap(),
            publisher,
            CanonicalSource {
                rpc,
                prevouts: std::sync::Arc::new(Prevouts::new(16)),
            },
        );
        let first = enhance_shared::ACTIVATION_HEIGHT;
        let tip = BlockId {
            height: first + 2,
            hash: format!("{:064x}", first + 2),
        };
        assert_eq!(ingestion.start_height(0), first);
        assert_eq!(ingestion.committed(), Some(tip.clone()));
        assert_eq!(
            ingestion.checkpoint_at_or_below(first + 10).await,
            Some(tip.clone())
        );
        assert_eq!(
            ingestion
                .checkpoint_at_or_below(first + 1)
                .await
                .map(|b| b.height),
            Some(first + 1)
        );
        assert_eq!(ingestion.checkpoint_at_or_below(first - 1).await, None);
        let observation = ChainObservation {
            genesis: String::new(),
            tip,
            pass: 1,
        };
        ingestion.caught_up(&observation).await.unwrap();
        ingestion.caught_up(&observation).await.unwrap();
        assert_eq!(files(&journal_dir), before);

        let keep = ingestion.checkpoint_at_or_below(first + 1).await;
        ingestion.withdraw_above(keep.as_ref()).await.unwrap();
        ingestion.rewind(keep.as_ref()).await.unwrap();
        assert_eq!(ingestion.committed(), keep);
        assert_eq!(ingestion.journal.tree_size(), 6);
    }

    /// The canonical chain an old journal was ingested from.
    struct Canonical(Vec<BlockId>);
    impl pir_pipeline::ingestion::CanonicalChain for Canonical {
        fn hash_at(&self, height: u64) -> pir_pipeline::ingestion::ChainFuture<'_, String> {
            let hash = self
                .0
                .iter()
                .find(|b| b.height == height)
                .map(|b| b.hash.clone());
            Box::pin(async move { hash.ok_or_else(|| "beyond the fixture".into()) })
        }
    }

    /// A version-7 journal laid down by hand as a deployed writer committed
    /// it, not by this binary: it opens in place under the root scheduler, an
    /// unchanged tip rewrites nothing, and the journal keeps one writer. An
    /// unsupported version is refused and left untouched.
    #[tokio::test]
    async fn a_hand_laid_version_seven_journal_resumes_in_place_under_the_root() {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join("enhance");
        fs::create_dir_all(&dir).unwrap();
        let first = enhance_shared::ACTIVATION_HEIGHT;
        let blocks: Vec<BlockId> = (0..3)
            .map(|i| BlockId {
                height: first + i,
                hash: format!("{:064x}", 0xe000 + i),
            })
            .collect();
        let entries: Vec<String> = blocks
            .iter()
            .enumerate()
            .map(|(i, b)| {
                format!(
                    r#"{{"height":{},"hash":"{}","first_position":{},"action_count":2}}"#,
                    b.height,
                    b.hash,
                    2 * i
                )
            })
            .collect();
        let manifest = format!(
            r#"{{"version":7,"record_bytes":653,"records_per_row":33,"table":"enhance","tree_size":6,"blocks":[{}]}}"#,
            entries.join(",")
        );
        fs::write(dir.join("manifest.json"), &manifest).unwrap();
        fs::write(dir.join("records.bin"), vec![7u8; 6 * 653]).unwrap();
        let before = files(&dir);

        let cookie = root.path().join("cookie");
        fs::write(&cookie, "fixture:fixture").unwrap();
        let rpc = ZakuraClient::from_cookie_file("http://127.0.0.1:1", cookie).unwrap();
        let publisher =
            EnhancePublisher::open(&root.path().join("publication"), rpc.clone()).unwrap();
        let (mut ingestion, _pending) = EnhanceIngestion::new(
            EnhanceJournal::open(root.path()).unwrap(),
            publisher,
            CanonicalSource {
                rpc,
                prevouts: std::sync::Arc::new(Prevouts::new(16)),
            },
        );
        assert!(EnhanceJournal::open(root.path()).is_err(), "one writer");
        let chain = Canonical(blocks.clone());
        for pass in 1..=2 {
            let observation = ChainObservation {
                genesis: String::new(),
                tip: blocks[2].clone(),
                pass,
            };
            pir_pipeline::ingestion::catch_up(&mut ingestion, &chain, &observation)
                .await
                .unwrap();
        }
        assert_eq!(ingestion.committed(), Some(blocks[2].clone()));
        assert_eq!(ingestion.journal.tree_size(), 6);
        drop(ingestion);
        let mut after = files(&dir);
        after.retain(|path, _| !path.ends_with("journal.lock"));
        assert_eq!(after, before, "no committed byte was rewritten");
        let reopened = EnhanceJournal::open(root.path()).unwrap();
        assert_eq!(
            reopened.highest_committed(),
            Some((first + 2, blocks[2].hash.clone()))
        );
        drop(reopened);

        let older = manifest.replacen(r#""version":7"#, r#""version":6"#, 1);
        fs::write(dir.join("manifest.json"), &older).unwrap();
        let held = files(&dir);
        assert!(EnhanceJournal::open(root.path()).is_err());
        assert_eq!(files(&dir), held, "an unsupported journal stays as it was");
    }

    /// A read that fails partway keeps the blocks before it, and the next pass carries on
    /// from there.
    #[tokio::test]
    async fn a_failed_read_keeps_the_blocks_already_read() {
        use zakura_server_chain::testing::{cookie, funding, serve_chain, SharedChain};
        let root = tempfile::tempdir().unwrap();
        let first = enhance_shared::ACTIVATION_HEIGHT;
        let chain = SharedChain::default();
        for height in [first, first + 1] {
            chain
                .lock()
                .unwrap()
                .push_block(height, &[funding(height as u8, &[1])], height as u8);
        }
        let (url, node) = serve_chain(chain.clone()).await;
        let rpc = ZakuraClient::from_cookie_file(&url, cookie(root.path())).unwrap();
        let (mut ingestion, _pending) = EnhanceIngestion::new(
            EnhanceJournal::open(root.path()).unwrap(),
            EnhancePublisher::open(&root.path().join("publication"), rpc.clone()).unwrap(),
            CanonicalSource {
                rpc,
                prevouts: std::sync::Arc::new(Prevouts::new(16)),
            },
        );
        let error = ingestion.ingest(first, first + 2).await.unwrap_err();
        assert!(error.to_string().contains("out of range"), "{error}");
        assert_eq!(ingestion.committed().unwrap().height, first + 1);
        chain
            .lock()
            .unwrap()
            .push_block(first + 2, &[funding(3, &[1])], 3);
        ingestion.ingest(first + 2, first + 2).await.unwrap();
        assert_eq!(ingestion.committed().unwrap().height, first + 2);
        node.abort();
    }

    /// A reorganization between two reads leaves a block that isn't the child of the one
    /// before it. Neither a batch nor a block after the committed tip may mix the two
    /// chains, even though their tree sizes agree.
    #[tokio::test]
    async fn blocks_from_two_chains_are_not_committed_together() {
        use zakura_server_chain::testing::{cookie, funding, serve_chain, SharedChain};
        let root = tempfile::tempdir().unwrap();
        let first = enhance_shared::ACTIVATION_HEIGHT;
        let chain = SharedChain::default();
        let push = |height, nonce| {
            chain
                .lock()
                .unwrap()
                .push_block(height, &[funding(nonce, &[1])], nonce)
        };
        push(first, 1);
        push(first + 1, 2);
        // The node now has another block at the first height than the second one follows.
        let replacement = push(first, 3);
        let (url, node) = serve_chain(chain.clone()).await;
        let rpc = ZakuraClient::from_cookie_file(&url, cookie(root.path())).unwrap();
        let (mut ingestion, _pending) = EnhanceIngestion::new(
            EnhanceJournal::open(root.path()).unwrap(),
            EnhancePublisher::open(&root.path().join("publication"), rpc.clone()).unwrap(),
            CanonicalSource {
                rpc,
                prevouts: std::sync::Arc::new(Prevouts::new(16)),
            },
        );
        let error = ingestion.ingest(first, first + 1).await.unwrap_err();
        assert!(error.to_string().contains("follows"), "{error}");
        assert_eq!(ingestion.committed(), None);
        ingestion.ingest(first, first).await.unwrap();
        assert!(ingestion.ingest(first + 1, first + 1).await.is_err());
        assert_eq!(ingestion.committed().unwrap().hash, replacement);
        let child = push(first + 1, 4);
        ingestion.ingest(first + 1, first + 1).await.unwrap();
        assert_eq!(ingestion.committed().unwrap().hash, child);
        node.abort();
    }

    #[test]
    fn retry_backoff_grows_exponentially_caps_at_60s_and_resets_on_success() {
        let mut backoff = IngestRetryBackoff::default();
        assert!(!backoff.is_probing());
        let t0 = tokio::time::Instant::now();
        assert!(backoff.remaining(t0).is_none());

        let expected_secs = [2u64, 4, 8, 16, 32, 60, 60];
        for secs in expected_secs {
            let delay = backoff.record_failure(t0);
            assert_eq!(delay, std::time::Duration::from_secs(secs));
            assert!(backoff.is_probing());
            assert_eq!(backoff.remaining(t0), Some(delay));
        }
        assert!(backoff
            .remaining(t0 + std::time::Duration::from_secs(60))
            .is_none());

        backoff.record_success();
        assert!(!backoff.is_probing());
        assert!(backoff.remaining(t0).is_none());
        assert_eq!(
            backoff.record_failure(t0),
            std::time::Duration::from_secs(2)
        );
    }
}
