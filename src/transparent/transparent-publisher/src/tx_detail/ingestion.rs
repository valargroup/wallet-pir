//! The display journal as a root-scheduled writer.
//!
//! The root follower observes the node; this writer extracts each block with
//! its display sidecars and commits it. A rollback is refused below the
//! sealed floor (the controller halts), and otherwise withdraws HTTP
//! authority and records the invalidation durably before the journal changes.
//! The controller only reads committed blocks ([`super::source::CommittedSource`]).
use super::controller::RollbackFence;
use super::now_ms;
use super::source::WriterView;
use crate::ingest::blocks::build_fetched_block_events;
use crate::ingest::prevout::{OutputCache, DEFAULT_CACHE_OUTPUTS};
use crate::ingest::zakura::NodeClient;
use pir_pipeline::ingestion::{BlockId, ChainObservation, Ingestion};
use std::sync::{Arc, Mutex};
use tokio::sync::watch;
use transparent_shared::journal::events::EventStoreError;
use transparent_shared::journal::packed::PackedJournalStore;
use zakura_pir_publisher::transparent::filter::BlockHash;

#[derive(Debug, thiserror::Error)]
pub enum IngestError {
    /// The chain forked below the sealed floor; the journal is untouched.
    #[error("reorg ancestor {0} is below the sealed floor {1}")]
    SealedReorg(i128, u64),
    /// The journal could not be written; restart from its checkpoint.
    #[error(transparent)]
    Store(#[from] EventStoreError),
    /// Nothing advanced; retry on a later observation.
    #[error("{0}")]
    Transient(String),
}

fn transient(error: impl std::fmt::Display) -> IngestError {
    IngestError::Transient(error.to_string())
}

pub struct DetailIngestion {
    rpc: NodeClient,
    store: PackedJournalStore,
    outputs: OutputCache,
    fence: Arc<RollbackFence>,
    view: Arc<Mutex<WriterView>>,
    notify: watch::Sender<u64>,
}

impl DetailIngestion {
    /// The only writer of `store`; the controller sharing `fence` reads the
    /// committed journal and wakes on `notify`.
    pub fn new(
        rpc: NodeClient,
        store: PackedJournalStore,
        fence: Arc<RollbackFence>,
        view: Arc<Mutex<WriterView>>,
        notify: watch::Sender<u64>,
    ) -> Self {
        Self {
            rpc,
            store,
            outputs: OutputCache::new(DEFAULT_CACHE_OUTPUTS),
            fence,
            view,
            notify,
        }
    }

    fn block(&self, height: u64) -> Option<BlockId> {
        Some(BlockId {
            height,
            hash: self.store.block_at(height)?.block_hash.to_display_hex(),
        })
    }

    fn changed(&self) {
        self.notify.send_modify(|n| *n += 1);
    }

    /// Fetches, extracts and commits one block, as the History writer does.
    async fn ingest_one(&mut self, height: u64) -> Result<(), IngestError> {
        let fetched = self.rpc.fetch_block(height).await.map_err(transient)?;
        let parent = BlockHash::from_internal_bytes(fetched.parent()).to_display_hex();
        let expected = height
            .checked_sub(1)
            .and_then(|parent| self.block(parent))
            .ok_or_else(|| transient("missing journal parent"))?
            .hash;
        if parent != expected {
            return Err(transient("node reorganized while fetching block; retry"));
        }
        let built = build_fetched_block_events(&self.rpc, &mut self.outputs, height, fetched, true)
            .await
            .map_err(transient)?;
        if self
            .rpc
            .block_hash_display(height)
            .await
            .map_err(transient)?
            != built.block_hash.to_display_hex()
        {
            return Err(transient("block became noncanonical during extraction"));
        }
        let implied = transparent_shared::journal::format::implied_events(
            height,
            built
                .transaction_indices
                .iter()
                .copied()
                .zip(&built.display),
        )?;
        if implied != built.events {
            return Err(IngestError::Store(EventStoreError::Invariant(format!(
                "extracted events contradict display records at height {height}"
            ))));
        }
        self.store.append_indexed_display(
            height,
            built.block_hash,
            &built.display,
            &built.transaction_indices,
        )?;
        self.store.commit()?;
        Ok(())
    }
}

impl Ingestion for DetailIngestion {
    type Error = IngestError;
    fn start_height(&self, _tip: u64) -> u64 {
        self.store.start_height()
    }
    /// Halt on another network, and note when each new height was first seen.
    async fn observed(&mut self, observation: &ChainObservation) -> Result<(), IngestError> {
        if observation.genesis != self.store.genesis_hash() {
            // Another network shares no block with the journal: its fork
            // ancestor lies below genesis, which the sealed floor always
            // refuses, so the controller halts and the journal is untouched.
            let (ancestor, floor) = self
                .fence
                .check(None)
                .expect_err("no rollback below genesis passes the sealed floor");
            return Err(IngestError::SealedReorg(ancestor, floor));
        }
        let tip = observation.tip.height;
        let next = self.store.covered_through().map_or(0, |h| h + 1);
        let now = now_ms();
        let mut view = self.view.lock().unwrap();
        view.node_tip = Some(tip);
        for height in next..=tip {
            view.first_seen.entry(height).or_insert(now);
        }
        Ok(())
    }
    fn committed(&self) -> Option<BlockId> {
        self.block(self.store.covered_through()?)
    }
    /// Checkpoints stop at the sealed floor: a fork below it is never searched
    /// past, and reconciliation ends in a refused rollback.
    async fn checkpoint_at_or_below(&self, height: u64) -> Option<BlockId> {
        if height < self.fence.floor() {
            return None;
        }
        self.block(self.store.covered_through()?.min(height))
    }
    async fn withdraw_above(&mut self, keep: Option<&BlockId>) -> Result<(), IngestError> {
        let _journal = self.fence.journal().await;
        self.fence
            .check(keep.map(|keep| keep.height))
            .map_err(|(ancestor, floor)| IngestError::SealedReorg(ancestor, floor))?;
        let keep = keep.expect("a checked rollback keeps a block");
        let hash = self
            .store
            .block_at(keep.height)
            .ok_or_else(|| transient("missing journal ancestor"))?
            .block_hash;
        self.fence
            .before_rollback(keep.height, hash)
            .map_err(IngestError::Transient)
    }
    async fn rewind(&mut self, keep: Option<&BlockId>) -> Result<(), IngestError> {
        let _journal = self.fence.journal().await;
        let keep = keep.map(|keep| keep.height);
        // Archive planning may have raised the floor since withdrawal. Keep
        // that floor fixed until the journal rollback has committed.
        self.fence
            .check(keep)
            .map_err(|(ancestor, floor)| IngestError::SealedReorg(ancestor, floor))?;
        self.store.rollback_to(keep)?;
        self.outputs = OutputCache::new(DEFAULT_CACHE_OUTPUTS);
        // Replacement blocks are observed from the next pass, not when the
        // orphans were.
        let above = keep.map_or(0, |h| h + 1);
        self.view.lock().unwrap().first_seen.split_off(&above);
        self.changed();
        Ok(())
    }
    async fn ingest(&mut self, from: u64, through: u64) -> Result<(), IngestError> {
        self.view.lock().unwrap().current = false;
        for height in from..=through {
            self.ingest_one(height).await?;
            self.changed();
        }
        Ok(())
    }
    async fn caught_up(&mut self, _: &ChainObservation) -> Result<(), IngestError> {
        let mut view = self.view.lock().unwrap();
        if !view.current {
            view.current = true;
            drop(view);
            self.changed();
        }
        Ok(())
    }
    fn failed(&mut self, error: &IngestError) -> pir_pipeline::FailurePolicy {
        match error {
            IngestError::Transient(error) => {
                tracing::warn!(%error, "display journal ingestion retries next pass");
                self.view.lock().unwrap().error = Some(error.clone());
                pir_pipeline::FailurePolicy::NextPoll
            }
            // The controller halts on the refused rollback the fence holds,
            // or the service restarts from the journal's checkpoint.
            IngestError::SealedReorg(..) | IngestError::Store(_) => {
                self.changed();
                pir_pipeline::FailurePolicy::Stop
            }
        }
    }
}

#[cfg(test)]
mod tests {
    //! A journal laid down byte by byte in the deployed version-2 layout, not
    //! written by this binary, opened in place by the root-scheduled writer.
    use super::*;
    use pir_pipeline::ingestion::{catch_up, CanonicalChain, ChainFuture, Outcome};
    use std::collections::BTreeMap;
    use std::path::Path;

    const GENESIS: &str = "00000000000000000000000000000000000000000000000000000000000000aa";
    const START: u64 = 100;
    const TIP: u64 = 102;

    fn hash(height: u64) -> BlockHash {
        let mut bytes = [0u8; 32];
        bytes[..8].copy_from_slice(&height.to_le_bytes());
        BlockHash::from_internal_bytes(bytes)
    }

    /// The chain the journal was ingested from.
    struct Canonical;
    impl CanonicalChain for Canonical {
        fn hash_at(&self, height: u64) -> ChainFuture<'_, String> {
            Box::pin(async move { Ok(hash(height).to_display_hex()) })
        }
    }

    /// `meta.json`, `segments/seg-000000.bin`, `blocks.idx` and `checkpoint.bin`
    /// as a version-5 writer committed them: one empty FullDetails block per height.
    fn write_v5_journal(dir: &Path) {
        use transparent_shared::journal::format::{
            encode_block_frame, BlockIndexEntry, BlockPayload, CheckpointRecord, RecordExtensions,
            DEFAULT_SEGMENT_BLOCKS, V5_STORE_VERSION,
        };
        std::fs::create_dir_all(dir.join("segments")).unwrap();
        let (mut seg, mut idx) = (vec![], vec![]);
        for height in START..=TIP {
            let bhash = hash(height);
            let frame = encode_block_frame(
                height,
                bhash,
                &BlockPayload::FullDetails(vec![]),
                &RecordExtensions::empty(),
            )
            .unwrap();
            let entry = BlockIndexEntry {
                block_hash: bhash,
                segment_id: 0,
                frame_offset: seg.len() as u64,
                frame_len: frame.len() as u32,
                event_count: 0,
                record_count: 0,
            };
            seg.extend_from_slice(&frame);
            idx.extend_from_slice(&entry.encode());
        }
        let meta = format!(
            r#"{{"version":{V5_STORE_VERSION},"genesis_hash":"{GENESIS}","start_height":{START},"mode":"full-details","segment_blocks":{DEFAULT_SEGMENT_BLOCKS}}}"#
        );
        std::fs::write(dir.join("meta.json"), meta).unwrap();
        std::fs::write(dir.join("segments").join("seg-000000.bin"), &seg).unwrap();
        std::fs::write(dir.join("blocks.idx"), &idx).unwrap();
        let checkpoint = CheckpointRecord {
            blocks_len: idx.len() as u64,
            tail_segment_id: 0,
            tail_segment_len: seg.len() as u64,
            generation: 1,
        };
        std::fs::write(dir.join("checkpoint.bin"), checkpoint.encode()).unwrap();
    }

    /// Every committed file's bytes; the writer's lock file holds none.
    fn files(dir: &Path) -> BTreeMap<String, Vec<u8>> {
        let mut out = BTreeMap::new();
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            let name = path.file_name().unwrap().to_string_lossy().into_owned();
            if name == "writer.lock" {
                continue;
            }
            if path.is_dir() {
                for sub in std::fs::read_dir(&path).unwrap() {
                    let sp = sub.unwrap().path();
                    let sname = format!("{name}/{}", sp.file_name().unwrap().to_string_lossy());
                    out.insert(sname, std::fs::read(&sp).unwrap());
                }
            } else {
                out.insert(name, std::fs::read(&path).unwrap());
            }
        }
        out
    }

    fn writer(journal: &Path, root: &Path) -> (DetailIngestion, watch::Receiver<u64>) {
        let cookie = root.join("cookie");
        std::fs::write(&cookie, "fixture:fixture").unwrap();
        // Nothing here may reach the node: an unchanged tip reads no blocks.
        let rpc = crate::ingest::zakura::connect("http://127.0.0.1:9", &cookie).unwrap();
        let store = super::super::source::open_writer(journal).unwrap();
        let fence = Arc::new(RollbackFence::detached(root, START + 1));
        let (notify, updates) = watch::channel(0);
        let ingestion = DetailIngestion::new(rpc, store, fence, Arc::default(), notify);
        (ingestion, updates)
    }

    fn observation(genesis: &str, pass: u64) -> ChainObservation {
        ChainObservation {
            genesis: genesis.into(),
            tip: BlockId {
                height: TIP,
                hash: hash(TIP).to_display_hex(),
            },
            pass,
        }
    }

    #[tokio::test]
    async fn an_existing_version_five_journal_resumes_in_place_at_an_unchanged_tip() {
        let temp = tempfile::tempdir().unwrap();
        let (journal, root) = (temp.path().join("journal"), temp.path().join("root"));
        std::fs::create_dir_all(&root).unwrap();
        write_v5_journal(&journal);
        let before = files(&journal);

        let (mut ingestion, updates) = writer(&journal, &root);
        assert_eq!(ingestion.committed(), Some(observation(GENESIS, 0).tip));
        assert_eq!(ingestion.start_height(TIP), START);
        // The journal has one writer.
        assert!(super::super::source::open_writer(&journal).is_err());
        for pass in 1..=2 {
            catch_up(&mut ingestion, &Canonical, &observation(GENESIS, pass))
                .await
                .unwrap();
        }
        assert!(ingestion.view.lock().unwrap().current);
        assert_eq!(*updates.borrow(), 1, "only becoming current is announced");
        assert_eq!(files(&journal), before, "no committed byte was rewritten");

        // Another network halts under the sealed floor; the journal is untouched.
        let refused = catch_up(
            &mut ingestion,
            &Canonical,
            &observation(&"bb".repeat(32), 3),
        )
        .await;
        assert!(matches!(
            refused,
            Err(Outcome::Writer(IngestError::SealedReorg(-1, floor))) if floor == START + 1
        ));
        assert_eq!(ingestion.fence.sealed(), Some((-1, START + 1)));
        drop(ingestion);
        assert_eq!(files(&journal), before);

        // A restart reopens the same journal with its version and identity.
        let (mut reopened, _) = writer(&journal, &root);
        assert_eq!(reopened.store.version(), 5);
        assert_eq!(reopened.store.genesis_hash(), GENESIS);
        catch_up(&mut reopened, &Canonical, &observation(GENESIS, 1))
            .await
            .unwrap();
        assert_eq!(files(&journal), before);
    }
}
