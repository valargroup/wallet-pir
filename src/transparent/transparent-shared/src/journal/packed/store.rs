//! `PackedJournalStore` (single writer / lock-free readers) and
//! isolated, zero-copy-sealed `PackedJournalSnapshot`.

use super::index::{read_index_entries, validate_index_tail};
use super::metadata::{
    read_checkpoint, read_checkpoint_optional, write_checkpoint, JournalMeta, BLOCKS_INDEX_FILE,
    CHECKPOINT_FILE, META_FILE, WRITER_LOCK_FILE,
};
use super::segment::{
    has_any_segment_files, has_sealed_footer_trailer, open_segment_writable, prune_segments_above,
    seal_segment_file, segment_path, segments_dir, truncate_segment_cow,
    verify_sealed_segment_file, SegmentReadCache,
};
use crate::journal::events::{EventStoreError, Refreshed};
use crate::journal::format::{
    decode_block_display_records, decode_block_events, decode_block_frame,
    decode_block_transaction_by_index, encode_block_frame_with_counts, hash_segment_index_entries,
    verify_block_frame_identity, BlockFrame, BlockIndexEntry, BlockPayload, CheckpointRecord,
    IndexedDisplayRecord, JournalMode, RecordExtensions, SegmentHashEntry, BLOCK_INDEX_ENTRY_BYTES,
    DEFAULT_SEGMENT_BLOCKS,
};
use std::collections::BTreeMap;
use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use zakura_pir_protocol::transparent::events::TransparentEvent;
use zakura_pir_protocol::transparent::filter::{BlockHash, LookupKey};
use zakura_pir_protocol::transparent::shard::txid::DisplayRecord;

/// Initial empty checkpoint persisted when creating a new v5 journal.
///
/// Uses `generation = 1` so `generation = 0` (`CheckpointRecord::default()`)
/// remains an invalid/reset sentinel that `PackedJournalStore` never writes to
/// disk, while a legitimate crash before the first `commit()` (when
/// `blocks_len == 0` and `generation == 1`) recovers cleanly.
const INITIAL_EMPTY_CHECKPOINT: CheckpointRecord = CheckpointRecord {
    blocks_len: 0,
    tail_segment_id: 0,
    tail_segment_len: 0,
    generation: 1,
};

/// Verification summary for one immutable sealed segment.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SealedSegmentReport {
    pub segment_id: u32,
    pub first_height: u64,
    pub last_height: u64,
    pub blake3_digest: [u8; 32],
}

/// Active writer state held only when opened via [`PackedJournalStore::open`].
struct WriterState {
    lock: File,
    tail_segment_id: u32,
    tail_segment_len: u64,
    tail_file: Option<File>,
    /// Incremental rolling `BLAKE3` hasher covering `[0..hashed_len)` of
    /// `tail_segment_id`, avoiding a full segment re-read at seal time.
    tail_hasher: Option<(u32, u64, blake3::Hasher)>,
    pending_dir_sync: bool,
    pending_index_bytes: Vec<u8>,
    /// Set if any fallible I/O mutation leaves in-memory and on-disk tails
    /// potentially divergent; refuses further mutations until cleanly reopened.
    poisoned: Option<String>,
}

impl Drop for WriterState {
    fn drop(&mut self) {
        // Release the advisory lock explicitly before closing so a concurrently
        // spawned child process between fork() and exec() cannot keep the
        // shared open file description locked after this writer drops.
        let _ = self.lock.unlock();
    }
}

/// Packed range-segment Transparent journal (format v5).
pub struct PackedJournalStore {
    dir: PathBuf,
    meta: JournalMeta,
    blocks: Vec<BlockIndexEntry>,
    event_count: u64,
    record_count: u64,
    checkpoint: CheckpointRecord,
    index: File,
    writer: Option<WriterState>,
    read_cache: Mutex<SegmentReadCache>,
}

impl PackedJournalStore {
    /// Opens or creates a writable v5 journal with the default 4,096-block
    /// segment size, discarding any uncommitted tail past `checkpoint.bin`.
    pub fn open(
        dir: impl AsRef<Path>,
        genesis_hash: &str,
        start_height: u64,
        mode: JournalMode,
    ) -> Result<Self, EventStoreError> {
        Self::open_with_segment_blocks(
            dir,
            genesis_hash,
            start_height,
            mode,
            DEFAULT_SEGMENT_BLOCKS,
        )
    }

    /// Opens or creates a writable v5 journal with an explicit segment size.
    pub fn open_with_segment_blocks(
        dir: impl AsRef<Path>,
        genesis_hash: &str,
        start_height: u64,
        mode: JournalMode,
        segment_blocks: u64,
    ) -> Result<Self, EventStoreError> {
        let dir = dir.as_ref().to_path_buf();
        let meta_path = dir.join(META_FILE);

        // Validate existing metadata or reject legacy/unlabelled data BEFORE
        // creating `writer.lock`, so mismatched or v3/v4 directories are never mutated.
        if meta_path.exists() {
            let found = JournalMeta::read(&dir)?;
            if found.genesis_hash != genesis_hash
                || found.start_height != start_height
                || found.mode != mode
            {
                return Err(EventStoreError::Invariant(
                    "existing v5 journal identity or mode differs; journal retained".into(),
                ));
            }
        } else if dir.try_exists()? {
            let has_stray_data = [
                BLOCKS_INDEX_FILE,
                CHECKPOINT_FILE,
                "events.bin",
                "blocks.bin",
                "display-v2x",
                "display-index",
            ]
            .iter()
            .any(|name| dir.join(name).exists())
                || segments_dir(&dir).try_exists()?;
            if has_stray_data {
                return Err(EventStoreError::Invariant(
                    "existing journal data has no metadata; journal retained".into(),
                ));
            }
        }

        std::fs::create_dir_all(&dir)?;
        let lock = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(dir.join(WRITER_LOCK_FILE))?;
        lock.try_lock().map_err(|error| {
            EventStoreError::Invariant(format!("journal already has a writer: {error}"))
        })?;

        let meta = if meta_path.exists() {
            let found = JournalMeta::read(&dir)?;
            if found.genesis_hash != genesis_hash
                || found.start_height != start_height
                || found.mode != mode
            {
                return Err(EventStoreError::Invariant(
                    "existing v5 journal identity or mode differs; journal retained".into(),
                ));
            }
            found
        } else {
            let created = JournalMeta::new(genesis_hash, start_height, mode, segment_blocks)?;
            // Persist `meta.json` before `checkpoint.bin` so a crash between
            // the two leaves an empty directory with metadata that `Self::load`
            // finishes initializing cleanly instead of hitting `has_stray_data`.
            created.write_atomic(&dir)?;
            write_checkpoint(&dir, INITIAL_EMPTY_CHECKPOINT)?;
            created
        };

        Self::load(dir, meta, Some(lock))
    }

    /// Opens a strictly read-only view (`O_RDONLY` only, safe under
    /// `ProtectSystem=strict` / `chmod 0555`) while another process may write.
    pub fn open_existing(dir: impl AsRef<Path>) -> Result<Self, EventStoreError> {
        let dir = dir.as_ref().to_path_buf();
        let meta = JournalMeta::read(&dir)?;
        Self::load(dir, meta, None)
    }

    /// Reopens an existing v5 journal for writing, verifying that its stored
    /// [`JournalMode`] matches `expected_mode` before acquiring the exclusive
    /// writer lock.
    pub fn open_existing_writable(
        dir: impl AsRef<Path>,
        expected_mode: JournalMode,
    ) -> Result<Self, EventStoreError> {
        let dir = dir.as_ref();
        let meta = JournalMeta::read(dir)?;
        if meta.mode != expected_mode {
            return Err(EventStoreError::Invariant(format!(
                "v5 journal mode {:?} disagrees with expected {:?}",
                meta.mode, expected_mode
            )));
        }
        Self::open_with_segment_blocks(
            dir,
            &meta.genesis_hash,
            meta.start_height,
            meta.mode,
            meta.segment_blocks,
        )
    }

    fn load(dir: PathBuf, meta: JournalMeta, lock: Option<File>) -> Result<Self, EventStoreError> {
        let writable = lock.is_some();
        let index = OpenOptions::new()
            .read(true)
            .write(writable)
            .create(writable)
            .truncate(false)
            .open(dir.join(BLOCKS_INDEX_FILE))?;

        // Guard against destructive recovery when `checkpoint.bin` was lost or
        // reset to the uninitialized generation-0 sentinel.
        let has_data = index.metadata()?.len() > 0 || has_any_segment_files(&dir)?;
        match read_checkpoint_optional(&dir)? {
            None => {
                if has_data {
                    return Err(EventStoreError::Invariant(format!(
                        "{} is missing {CHECKPOINT_FILE} while holding journal data; refusing destructive recovery",
                        dir.display()
                    )));
                }
                if writable {
                    write_checkpoint(&dir, INITIAL_EMPTY_CHECKPOINT)?;
                }
            }
            Some(cp) if cp.generation == 0 => {
                return Err(EventStoreError::Invariant(format!(
                    "{} has an uninitialized generation-0 {CHECKPOINT_FILE}; refusing destructive recovery",
                    dir.display()
                )));
            }
            Some(_) => {}
        }

        let writer = lock.map(|lock| WriterState {
            lock,
            tail_segment_id: 0,
            tail_segment_len: 0,
            tail_file: None,
            tail_hasher: None,
            pending_dir_sync: false,
            pending_index_bytes: Vec::new(),
            poisoned: None,
        });

        let mut store = Self {
            dir,
            meta,
            blocks: Vec::new(),
            event_count: 0,
            record_count: 0,
            checkpoint: CheckpointRecord::default(),
            index,
            writer,
            read_cache: Mutex::new(SegmentReadCache::default()),
        };
        store.load_tail()?;
        if store.writer.is_some() {
            store.reconcile_writer_tail(false)?;
        }
        Ok(store)
    }

    fn require_writer(&mut self) -> Result<&mut WriterState, EventStoreError> {
        let writer = self
            .writer
            .as_mut()
            .ok_or_else(|| EventStoreError::Invariant("read-only v5 journal".into()))?;
        if let Some(reason) = &writer.poisoned {
            return Err(EventStoreError::Invariant(format!(
                "v5 journal writer is poisoned after an earlier I/O error ({reason}); reopen the store to recover"
            )));
        }
        Ok(writer)
    }

    fn poison_writer(&mut self, reason: &impl std::fmt::Display) {
        if let Some(writer) = self.writer.as_mut() {
            writer.poisoned = Some(reason.to_string());
        }
    }

    /// Truncates uncommitted bytes in `blocks.idx` and the open tail segment,
    /// and removes any uncommitted segment files past the checkpoint.
    ///
    /// Because `checkpoint.bin` was already persisted atomically with the exact
    /// committed `(blocks_len, tail_segment_id, tail_segment_len)`:
    /// - An unsealed active tail segment is truncated **in place** via `set_len`
    ///   and `sync_all` (zero copy-on-write overhead; active-tail snapshots copy
    ///   the open tail and recheck `still_committed`).
    /// - A previously sealed segment (`force_cow == true` or trailing sealed
    ///   footer magic `TPJ5SEGF`) uses copy-on-write atomic rename so any
    ///   snapshot holding a pinned read-only FD to that sealed inode continues
    ///   seeing immutable bytes.
    fn reconcile_writer_tail(&mut self, force_cow: bool) -> Result<(), EventStoreError> {
        let blocks_len = self.blocks.len() as u64 * BLOCK_INDEX_ENTRY_BYTES as u64;
        let (tail_seg_id, tail_seg_len) = match self.blocks.last() {
            Some(last) => (
                last.segment_id,
                last.frame_offset + u64::from(last.frame_len),
            ),
            None => (0, 0),
        };

        let index_len = self.index.metadata()?.len();
        match index_len.cmp(&blocks_len) {
            std::cmp::Ordering::Less => {
                return Err(EventStoreError::Invariant(
                    "blocks.idx shorter than committed prefix".into(),
                ));
            }
            std::cmp::Ordering::Greater => {
                self.index.set_len(blocks_len)?;
                self.index.sync_all()?;
            }
            std::cmp::Ordering::Equal => {}
        }

        if self.blocks.is_empty() {
            prune_segments_above(&self.dir, None)?;
            let writer = self.require_writer()?;
            writer.tail_segment_id = 0;
            writer.tail_segment_len = 0;
            writer.tail_file = None;
            writer.tail_hasher = None;
            writer.pending_dir_sync = false;
            writer.pending_index_bytes.clear();
        } else {
            prune_segments_above(&self.dir, Some(tail_seg_id))?;
            let (mut file, _) = open_segment_writable(&self.dir, tail_seg_id)?;
            let seg_len = file.metadata()?.len();
            match seg_len.cmp(&tail_seg_len) {
                std::cmp::Ordering::Less => {
                    return Err(EventStoreError::Invariant(
                        "tail segment shorter than committed prefix".into(),
                    ));
                }
                std::cmp::Ordering::Greater => {
                    if force_cow || has_sealed_footer_trailer(&file)? {
                        drop(file);
                        file = truncate_segment_cow(&self.dir, tail_seg_id, tail_seg_len)?;
                    } else {
                        file.set_len(tail_seg_len)?;
                        file.sync_all()?;
                    }
                }
                std::cmp::Ordering::Equal => {}
            }
            let writer = self.require_writer()?;
            writer.tail_segment_id = tail_seg_id;
            writer.tail_segment_len = tail_seg_len;
            writer.tail_file = Some(file);
            writer.tail_hasher = None;
            writer.pending_dir_sync = false;
            writer.pending_index_bytes.clear();
        }

        self.read_cache.lock().unwrap().clear();
        Ok(())
    }

    pub fn directory(&self) -> &Path {
        &self.dir
    }

    pub fn meta(&self) -> &JournalMeta {
        &self.meta
    }

    pub fn checkpoint(&self) -> CheckpointRecord {
        self.checkpoint
    }

    pub fn version(&self) -> u16 {
        self.meta.version
    }

    pub fn mode(&self) -> JournalMode {
        self.meta.mode
    }

    pub fn genesis_hash(&self) -> &str {
        &self.meta.genesis_hash
    }

    pub fn start_height(&self) -> u64 {
        self.meta.start_height
    }

    pub fn segment_blocks(&self) -> u64 {
        self.meta.segment_blocks
    }

    pub fn covered_through(&self) -> Option<u64> {
        (!self.blocks.is_empty()).then(|| self.meta.start_height + self.blocks.len() as u64 - 1)
    }

    pub fn next_height(&self) -> u64 {
        self.covered_through()
            .map_or(self.meta.start_height, |height| height + 1)
    }

    pub fn blocks_covered(&self) -> u64 {
        self.blocks.len() as u64
    }

    pub fn events_stored(&self) -> u64 {
        self.event_count
    }

    pub fn records_stored(&self) -> u64 {
        self.record_count
    }

    /// Number of completely sealed segments strictly below the active tail segment.
    pub fn sealed_segment_count(&self) -> u32 {
        self.blocks.last().map_or(0, |last| last.segment_id)
    }

    /// O(1) index entry lookup by height.
    pub fn block_at(&self, height: u64) -> Option<BlockIndexEntry> {
        let index = height.checked_sub(self.meta.start_height)?;
        self.blocks.get(usize::try_from(index).ok()?).copied()
    }

    /// Looks up a block height by hash without allocating a separate hash-map
    /// index (scans the in-memory `blocks.idx` entries in reverse from tip so
    /// recent lookups complete quickly with zero extra heap memory).
    pub fn height_by_hash(&self, hash: BlockHash) -> Option<u64> {
        let target = hash.internal_bytes();
        self.blocks
            .iter()
            .enumerate()
            .rev()
            .find(|(_, entry)| entry.block_hash.internal_bytes() == target)
            .map(|(offset, _)| self.meta.start_height + offset as u64)
    }

    /// Appends one block to a [`JournalMode::EventsOnly`] journal.
    pub fn append_events_block(
        &mut self,
        height: u64,
        block_hash: BlockHash,
        events: &[(LookupKey, TransparentEvent)],
    ) -> Result<(), EventStoreError> {
        if self.meta.mode != JournalMode::EventsOnly {
            return Err(EventStoreError::Invariant(
                "append_events_block requires an EventsOnly journal".into(),
            ));
        }
        let payload = BlockPayload::EventsOnly(events.to_vec());
        self.append_payload_with_ext(height, block_hash, &payload, &RecordExtensions::empty())
    }

    /// Appends one block to a [`JournalMode::FullDetails`] journal.
    pub fn append_details_block(
        &mut self,
        height: u64,
        block_hash: BlockHash,
        records: &[IndexedDisplayRecord],
    ) -> Result<(), EventStoreError> {
        self.append_details_block_with_extensions(
            height,
            block_hash,
            records,
            &RecordExtensions::empty(),
        )
    }

    /// Appends one block to a [`JournalMode::FullDetails`] journal from
    /// parallel `(records, indices)` slices extracted from a chain block.
    pub fn append_indexed_display(
        &mut self,
        height: u64,
        block_hash: BlockHash,
        records: &[zakura_pir_protocol::transparent::shard::txid_v2x::TransparentDisplayRecordV2x],
        indices: &[u16],
    ) -> Result<(), EventStoreError> {
        if records.len() != indices.len() {
            return Err(EventStoreError::Invariant(
                "display record count disagrees with transaction index count".into(),
            ));
        }
        let indexed: Vec<IndexedDisplayRecord> = indices
            .iter()
            .zip(records)
            .map(|(&tx_index, record)| IndexedDisplayRecord::plain(tx_index, record.clone()))
            .collect::<Result<_, _>>()?;
        self.append_details_block(height, block_hash, &indexed)
    }

    /// Appends one synthetic block to a [`JournalMode::FullDetails`] journal
    /// assigning sequential transaction indices `0..records.len()`.
    pub fn append_synthetic_display(
        &mut self,
        height: u64,
        block_hash: BlockHash,
        records: &[zakura_pir_protocol::transparent::shard::txid_v2x::TransparentDisplayRecordV2x],
    ) -> Result<(), EventStoreError> {
        if records.len() > usize::from(u16::MAX) + 1 {
            return Err(EventStoreError::Invariant(
                "too many synthetic transactions".into(),
            ));
        }
        let indices: Vec<u16> = (0..records.len()).map(|i| i as u16).collect();
        self.append_indexed_display(height, block_hash, records, &indices)
    }

    /// Appends one block with optional block-level TLV extensions to a
    /// [`JournalMode::FullDetails`] journal.
    pub fn append_details_block_with_extensions(
        &mut self,
        height: u64,
        block_hash: BlockHash,
        records: &[IndexedDisplayRecord],
        block_extensions: &RecordExtensions,
    ) -> Result<(), EventStoreError> {
        if self.meta.mode != JournalMode::FullDetails {
            return Err(EventStoreError::Invariant(
                "append_details_block requires a FullDetails journal".into(),
            ));
        }
        let payload = BlockPayload::FullDetails(records.to_vec());
        self.append_payload_with_ext(height, block_hash, &payload, block_extensions)
    }

    fn append_payload_with_ext(
        &mut self,
        height: u64,
        block_hash: BlockHash,
        payload: &BlockPayload,
        block_extensions: &RecordExtensions,
    ) -> Result<(), EventStoreError> {
        self.require_writer()?;
        if height != self.next_height() || height == u64::MAX {
            return Err(EventStoreError::Invariant(format!(
                "block at height {height} does not follow coverage through {:?}",
                self.covered_through()
            )));
        }
        let encoded =
            encode_block_frame_with_counts(height, block_hash, payload, block_extensions)?;
        let frame_len = u32::try_from(encoded.bytes.len())
            .map_err(|_| EventStoreError::Invariant("frame length exceeds u32".into()))?;

        let ordinal = self.blocks.len() as u64;
        let target_seg_id = u32::try_from(ordinal / self.meta.segment_blocks)
            .map_err(|_| EventStoreError::Invariant("segment id overflow".into()))?;

        // If crossing into a new segment, seal the just-completed previous segment
        // first without consuming `tail_file` until sealing succeeds.
        let need_seal = {
            let writer = self.writer.as_ref().expect("writer checked");
            writer.tail_file.is_some() && target_seg_id > writer.tail_segment_id
        };
        if need_seal {
            let prev_seg_id = self.writer.as_ref().expect("writer").tail_segment_id;
            let prev_frames_len = self.writer.as_ref().expect("writer").tail_segment_len;
            let first_ord = usize::try_from(u64::from(prev_seg_id) * self.meta.segment_blocks)
                .map_err(|_| EventStoreError::Invariant("segment ordinal overflow".into()))?;
            let last_ord = self.blocks.len() - 1;
            let first_height = self.meta.start_height + first_ord as u64;
            let last_height = self.meta.start_height + last_ord as u64;
            let index_blake3 = hash_segment_index_entries(&self.blocks[first_ord..=last_ord]);
            let hashes: Vec<SegmentHashEntry> = self.blocks[first_ord..=last_ord]
                .iter()
                .enumerate()
                .map(|(idx, entry)| SegmentHashEntry {
                    block_hash: *entry.block_hash.internal_bytes(),
                    height: first_height + idx as u64,
                })
                .collect();
            let rolling_hasher = self
                .writer
                .as_mut()
                .expect("writer")
                .tail_hasher
                .take()
                .and_then(|(seg, hashed_len, hasher)| {
                    (seg == prev_seg_id && hashed_len == prev_frames_len).then_some(hasher)
                });
            let seal_result = {
                let file = self
                    .writer
                    .as_mut()
                    .expect("writer")
                    .tail_file
                    .as_mut()
                    .expect("tail file present");
                seal_segment_file(
                    file,
                    prev_seg_id,
                    first_height,
                    last_height,
                    prev_frames_len,
                    index_blake3,
                    &self.blocks[first_ord..=last_ord],
                    self.meta.mode,
                    hashes,
                    rolling_hasher,
                )
            };
            if let Err(error) = seal_result {
                self.poison_writer(&error);
                return Err(error);
            }
            self.writer.as_mut().expect("writer").tail_file = None;
        }

        // Open target tail segment if not already active.
        if self.writer.as_ref().expect("writer").tail_file.is_none() {
            match open_segment_writable(&self.dir, target_seg_id) {
                Ok((file, created_new)) => {
                    let writer = self.writer.as_mut().expect("writer");
                    writer.tail_segment_id = target_seg_id;
                    writer.tail_segment_len = 0;
                    writer.tail_file = Some(file);
                    writer.tail_hasher = Some((target_seg_id, 0, blake3::Hasher::new()));
                    writer.pending_dir_sync |= created_new;
                }
                Err(error) => {
                    self.poison_writer(&error);
                    return Err(error.into());
                }
            }
        }

        let offset = self.writer.as_ref().expect("writer").tail_segment_len;
        let end = offset
            .checked_add(u64::from(frame_len))
            .ok_or_else(|| EventStoreError::Invariant("segment length overflow".into()))?;

        let entry = BlockIndexEntry {
            block_hash,
            segment_id: target_seg_id,
            frame_offset: offset,
            frame_len,
            event_count: encoded.event_count,
            record_count: encoded.record_count,
        };

        let write_result = (|| -> std::io::Result<()> {
            let writer = self.writer.as_mut().expect("writer");
            let file = writer.tail_file.as_mut().expect("tail file open");
            file.seek(SeekFrom::Start(offset))?;
            file.write_all(&encoded.bytes)?;
            writer.tail_segment_len = end;
            if let Some((seg, hashed_len, hasher)) = writer.tail_hasher.as_mut() {
                if *seg == target_seg_id && *hashed_len == offset {
                    hasher.update(&encoded.bytes);
                    *hashed_len = end;
                } else {
                    writer.tail_hasher = None;
                }
            }
            writer
                .pending_index_bytes
                .extend_from_slice(&entry.encode());
            Ok(())
        })();

        if let Err(error) = write_result {
            // Best-effort trim of the partial frame write without touching
            // uncommitted index entries; poison the writer so the caller must
            // reopen cleanly from `checkpoint.bin` and always see the real I/O error.
            if let Some(file) = self.writer.as_mut().and_then(|w| w.tail_file.as_mut()) {
                let _ = file.set_len(offset);
            }
            self.poison_writer(&error);
            return Err(error.into());
        }

        self.blocks.push(entry);
        self.event_count += u64::from(encoded.event_count);
        self.record_count += u64::from(encoded.record_count);
        Ok(())
    }

    /// Makes all appended blocks durable by flushing `blocks.idx`, syncing the
    /// open tail segment (and `segments/` dir when new segments were created),
    /// and atomically replacing `checkpoint.bin`.
    pub fn commit(&mut self) -> Result<(), EventStoreError> {
        self.commit_prefix(self.blocks.len())
    }

    /// Rolls committed coverage back to `height` (or empties the journal when
    /// `None`), atomically updating `checkpoint.bin` before truncating files
    /// (in place for the active tail segment, copy-on-write when crossing back
    /// into a previously sealed segment).
    pub fn rollback_to(&mut self, height: Option<u64>) -> Result<(), EventStoreError> {
        let prev_tail_seg_id = self.require_writer()?.tail_segment_id;
        let keep = height
            .and_then(|h| h.checked_sub(self.meta.start_height))
            .map_or(0, |offset| {
                offset.saturating_add(1).min(self.blocks_covered()) as usize
            });
        let target_seg_id = if keep == 0 {
            0
        } else {
            self.blocks[keep - 1].segment_id
        };
        let crossed_sealed = keep > 0 && target_seg_id < prev_tail_seg_id;
        if crossed_sealed {
            // Verify the destination sealed segment (including `index_blake3`
            // and frame extent) before publishing a new checkpoint or running
            // destructive CoW truncation so corrupted `blocks.idx` offsets can
            // never truncate an intact sealed frame.
            self.verify_one_sealed_segment(target_seg_id)?;
        }
        self.commit_prefix(keep)?;
        if let Err(error) = self.reconcile_writer_tail(crossed_sealed) {
            self.poison_writer(&error);
            return Err(error);
        }
        Ok(())
    }

    fn commit_prefix(&mut self, keep: usize) -> Result<(), EventStoreError> {
        self.require_writer()?;

        // Flush any buffered index entries belonging to the kept prefix without
        // clearing `pending_index_bytes` or `pending_dir_sync` until all I/O succeeds.
        let io_step = (|| -> Result<CheckpointRecord, EventStoreError> {
            let pending_len = self
                .writer
                .as_ref()
                .expect("writer")
                .pending_index_bytes
                .len();
            if pending_len > 0 {
                let committed_before = self.blocks.len() - pending_len / BLOCK_INDEX_ENTRY_BYTES;
                let write_entries = keep.saturating_sub(committed_before);
                if write_entries > 0 {
                    let offset = committed_before as u64 * BLOCK_INDEX_ENTRY_BYTES as u64;
                    let bytes_to_write = write_entries * BLOCK_INDEX_ENTRY_BYTES;
                    self.index.seek(SeekFrom::Start(offset))?;
                    let pending = &self.writer.as_ref().expect("writer").pending_index_bytes;
                    self.index.write_all(&pending[..bytes_to_write])?;
                }
            }

            let (tail_segment_id, tail_segment_len) = if keep == 0 {
                (0, 0)
            } else {
                let last = self.blocks[keep - 1];
                (
                    last.segment_id,
                    last.frame_offset + u64::from(last.frame_len),
                )
            };

            let pending_dir_sync = {
                let writer = self.writer.as_ref().expect("writer");
                if let Some(file) = writer.tail_file.as_ref() {
                    file.sync_all()?;
                }
                writer.pending_dir_sync
            };
            if pending_dir_sync {
                let seg_dir = segments_dir(&self.dir);
                if seg_dir.try_exists()? {
                    File::open(&seg_dir)?.sync_all()?;
                }
            }
            self.index.sync_all()?;

            let generation = self.checkpoint.generation.checked_add(1).ok_or_else(|| {
                EventStoreError::Invariant("checkpoint generation exhausted".into())
            })?;
            let checkpoint = CheckpointRecord {
                blocks_len: keep as u64 * BLOCK_INDEX_ENTRY_BYTES as u64,
                tail_segment_id,
                tail_segment_len,
                generation,
            };
            write_checkpoint(&self.dir, checkpoint)?;
            Ok(checkpoint)
        })();

        let checkpoint = match io_step {
            Ok(cp) => cp,
            Err(error) => {
                self.poison_writer(&error);
                return Err(error);
            }
        };

        // Commit succeeded durably; clear pending writer state and advance frontier.
        let writer = self.writer.as_mut().expect("writer");
        writer.pending_index_bytes.clear();
        writer.pending_dir_sync = false;
        self.checkpoint = checkpoint;

        if keep < self.blocks.len() {
            let dropped_events: u64 = self.blocks[keep..]
                .iter()
                .map(|entry| u64::from(entry.event_count))
                .sum();
            let dropped_records: u64 = self.blocks[keep..]
                .iter()
                .map(|entry| u64::from(entry.record_count))
                .sum();
            self.event_count -= dropped_events;
            self.record_count -= dropped_records;
            self.blocks.truncate(keep);
            self.read_cache.lock().unwrap().clear();
        }
        Ok(())
    }

    /// Reads and verifies the raw frame bytes for `(height, entry)` against
    /// CRC32C and `(height, block_hash, self.meta.mode)`.
    ///
    /// For read-only views, checks against concurrent writer rollbacks so a
    /// live reader never mixes frames across generations.
    fn read_checked_frame_bytes(
        &self,
        height: u64,
        entry: BlockIndexEntry,
    ) -> Result<Vec<u8>, EventStoreError> {
        let bytes = match self.read_cache.lock().unwrap().read_frame(
            &self.dir,
            entry.segment_id,
            entry.frame_offset,
            entry.frame_len as usize,
        ) {
            Ok(bytes) => bytes,
            Err(error) => {
                // On a read-only view, a concurrent rollback may have pruned or
                // truncated the target segment; clear the cached descriptor and
                // report a rollback cleanly instead of a raw I/O error.
                self.read_cache.lock().unwrap().clear();
                if self.writer.is_none() && !self.still_committed(height, entry)? {
                    return Err(EventStoreError::Invariant(format!(
                        "journal rolled back while reading height {height}; refresh reader"
                    )));
                }
                return Err(error);
            }
        };
        match verify_block_frame_identity(&bytes, height, entry.block_hash, self.meta.mode) {
            Ok(_) => Ok(bytes),
            Err(error) => {
                // On a read-only view, a concurrent rollback may have replaced the tail segment;
                // drop the cached window and report stale-view or corruption clearly.
                self.read_cache.lock().unwrap().clear();
                if self.writer.is_none() && !self.still_committed(height, entry)? {
                    return Err(EventStoreError::Invariant(format!(
                        "journal rolled back while reading height {height}; refresh reader"
                    )));
                }
                Err(error)
            }
        }
    }

    /// Reads and decodes the complete v5 block frame at `height`.
    pub fn frame_at(&self, height: u64) -> Result<Option<BlockFrame>, EventStoreError> {
        let Some(entry) = self.block_at(height) else {
            return Ok(None);
        };
        let bytes = self.read_checked_frame_bytes(height, entry)?;
        let frame = decode_block_frame(&bytes)?;
        Ok(Some(frame))
    }

    /// Reads one block's transparent events (directly in `EventsOnly`, or
    /// derived deterministically via `implied_events` in `FullDetails`).
    pub fn events_at(
        &self,
        height: u64,
    ) -> Result<Option<Vec<(LookupKey, TransparentEvent)>>, EventStoreError> {
        let Some(entry) = self.block_at(height) else {
            return Ok(None);
        };
        let bytes = self.read_checked_frame_bytes(height, entry)?;
        if self.meta.mode == JournalMode::EventsOnly && entry.record_count != 0 {
            return Err(EventStoreError::Invariant(
                "nonzero record_count in blocks.idx for EventsOnly journal".into(),
            ));
        }
        let events = decode_block_events(&bytes)?;
        if events.len() as u32 != entry.event_count {
            return Err(EventStoreError::Invariant(
                "decoded event count disagrees with blocks.idx".into(),
            ));
        }
        Ok(Some(events))
    }

    /// Reads one block's indexed display source records (`FullDetails` only).
    pub fn display_sources_at(
        &self,
        height: u64,
    ) -> Result<Vec<IndexedDisplayRecord>, EventStoreError> {
        let entry = self.block_at(height).ok_or_else(|| {
            EventStoreError::Invariant("display height outside checkpoint".into())
        })?;
        let bytes = self.read_checked_frame_bytes(height, entry)?;
        let sources = decode_block_display_records(&bytes)?;
        if sources.len() as u32 != entry.record_count {
            return Err(EventStoreError::Invariant(
                "decoded display record count disagrees with blocks.idx".into(),
            ));
        }
        Ok(sources)
    }

    /// Derives one block's published `DisplayRecord` entries (`FullDetails` only).
    pub fn display_at(&self, height: u64) -> Result<Vec<DisplayRecord>, EventStoreError> {
        self.display_sources_at(height)?
            .iter()
            .map(|indexed| {
                indexed
                    .record
                    .display_record()
                    .map_err(|error| EventStoreError::Invariant(error.to_string()))
            })
            .collect()
    }

    /// Point-lookup a single transaction by `(height, tx_index)` without
    /// decoding sibling transactions in the same block (`FullDetails` only).
    pub fn transaction_at(
        &self,
        height: u64,
        tx_index: u16,
    ) -> Result<Option<IndexedDisplayRecord>, EventStoreError> {
        let Some(entry) = self.block_at(height) else {
            return Ok(None);
        };
        let bytes = self.read_checked_frame_bytes(height, entry)?;
        decode_block_transaction_by_index(&bytes, tx_index)
    }

    fn verify_one_sealed_segment(
        &self,
        seg_id: u32,
    ) -> Result<SealedSegmentReport, EventStoreError> {
        let (footer, body_start) =
            verify_sealed_segment_file(&self.dir, seg_id, self.meta.segment_blocks)?;

        let first_ord = usize::try_from(u64::from(seg_id) * self.meta.segment_blocks)
            .map_err(|_| EventStoreError::Invariant("sealed segment ordinal overflow".into()))?;
        let span = usize::try_from(self.meta.segment_blocks)
            .map_err(|_| EventStoreError::Invariant("segment_blocks overflow".into()))?;
        let last_ord = first_ord + span - 1;
        let expected_first = self.meta.start_height + first_ord as u64;
        let expected_last = self.meta.start_height + last_ord as u64;
        if footer.first_height != expected_first || footer.last_height != expected_last {
            return Err(EventStoreError::Invariant(format!(
                "sealed segment {seg_id} height span {}..={} disagrees with expected {}..={}",
                footer.first_height, footer.last_height, expected_first, expected_last
            )));
        }

        let last_entry = self.blocks.get(last_ord).ok_or_else(|| {
            EventStoreError::Invariant(format!(
                "missing blocks.idx entry for sealed segment {seg_id}"
            ))
        })?;
        let expected_body_start = last_entry
            .frame_offset
            .checked_add(u64::from(last_entry.frame_len))
            .ok_or_else(|| EventStoreError::Invariant("sealed segment extent overflow".into()))?;
        if body_start != expected_body_start {
            return Err(EventStoreError::Invariant(format!(
                "sealed segment {seg_id} footer offset {body_start} disagrees with blocks.idx extent {expected_body_start}"
            )));
        }

        let segment_entries = self.blocks.get(first_ord..=last_ord).ok_or_else(|| {
            EventStoreError::Invariant(format!(
                "missing blocks.idx slice for sealed segment {seg_id}"
            ))
        })?;
        let expected_index_blake3 = hash_segment_index_entries(segment_entries);
        if footer.index_blake3 != expected_index_blake3 {
            return Err(EventStoreError::Invariant(format!(
                "sealed segment {seg_id} blocks.idx BLAKE3 digest mismatch"
            )));
        }

        for hash_entry in &footer.hashes {
            let indexed = self.block_at(hash_entry.height).ok_or_else(|| {
                EventStoreError::Invariant(format!(
                    "sealed segment {seg_id} height {} missing from blocks.idx",
                    hash_entry.height
                ))
            })?;
            if indexed.block_hash.internal_bytes() != &hash_entry.block_hash {
                return Err(EventStoreError::Invariant(format!(
                    "sealed segment {seg_id} hash at height {} disagrees with blocks.idx",
                    hash_entry.height
                )));
            }
        }

        Ok(SealedSegmentReport {
            segment_id: footer.segment_id,
            first_height: footer.first_height,
            last_height: footer.last_height,
            blake3_digest: footer.blake3_digest,
        })
    }

    /// Verifies the `BLAKE3` digest, sorted hash table, and `blocks.idx`
    /// correspondence of every sealed segment strictly below the open tail.
    pub fn verify_sealed_segments(&self) -> Result<Vec<SealedSegmentReport>, EventStoreError> {
        let sealed_count = self.sealed_segment_count();
        let mut reports = Vec::with_capacity(sealed_count as usize);
        for seg_id in 0..sealed_count {
            reports.push(self.verify_one_sealed_segment(seg_id)?);
        }
        Ok(reports)
    }

    /// Verifies CRC32C, identity `(height, block_hash, mode)`, and counts for
    /// every committed block inside the open (unsealed) tail segment.
    pub fn verify_active_tail(&self) -> Result<u64, EventStoreError> {
        let Some(end) = self.covered_through() else {
            return Ok(0);
        };
        let tail_seg_id = self.sealed_segment_count();
        let tail_first_ord = u64::from(tail_seg_id) * self.meta.segment_blocks;
        let tail_first_height = self.meta.start_height + tail_first_ord;
        let mut checked = 0u64;
        for height in tail_first_height..=end {
            let entry = self.block_at(height).ok_or_else(|| {
                EventStoreError::Invariant(format!("missing tail block at height {height}"))
            })?;
            let bytes = self.read_checked_frame_bytes(height, entry)?;
            match self.meta.mode {
                JournalMode::EventsOnly => {
                    if entry.record_count != 0 {
                        return Err(EventStoreError::Invariant(format!(
                            "active tail nonzero record count at height {height} in EventsOnly mode"
                        )));
                    }
                    let events = decode_block_events(&bytes)?;
                    if events.len() as u32 != entry.event_count {
                        return Err(EventStoreError::Invariant(format!(
                            "active tail event count mismatch at height {height}"
                        )));
                    }
                }
                JournalMode::FullDetails => {
                    let records = decode_block_display_records(&bytes)?;
                    if records.len() as u32 != entry.record_count {
                        return Err(EventStoreError::Invariant(format!(
                            "active tail record count mismatch at height {height}"
                        )));
                    }
                    let events = decode_block_events(&bytes)?;
                    if events.len() as u32 != entry.event_count {
                        return Err(EventStoreError::Invariant(format!(
                            "active tail event count mismatch at height {height}"
                        )));
                    }
                }
            }
            checked += 1;
        }
        Ok(checked)
    }

    /// Fast bounded preflight check suitable for deployment hooks under strict
    /// timeouts: verifies all committed blocks in the active open tail segment
    /// plus the newest sealed segment's `BLAKE3` footer (if any).
    pub fn verify_quick(&self) -> Result<(u64, Option<SealedSegmentReport>), EventStoreError> {
        let tail_blocks = self.verify_active_tail()?;
        let sealed_count = self.sealed_segment_count();
        let last_sealed = if sealed_count > 0 {
            Some(self.verify_one_sealed_segment(sealed_count - 1)?)
        } else {
            None
        };
        Ok((tail_blocks, last_sealed))
    }

    /// Re-reads the committed frontier of a journal written by another process.
    pub fn refresh(&mut self) -> Result<Refreshed, EventStoreError> {
        if self.writer.is_some() {
            return Err(EventStoreError::Invariant(
                "the journal's writer does not refresh from disk".into(),
            ));
        }
        self.load_tail()
    }

    /// Checks whether the committed journal on disk still holds `entry` at `height`.
    pub fn still_committed(
        &self,
        height: u64,
        entry: BlockIndexEntry,
    ) -> Result<bool, EventStoreError> {
        let Some(index) = height.checked_sub(self.meta.start_height) else {
            return Ok(false);
        };
        let (_, same) = self.stable_read(|_, count| {
            if index >= count as u64 {
                return Ok(false);
            }
            let ordinal = index as usize;
            Ok(read_index_entries(&self.index, ordinal..ordinal + 1)?[0] == entry)
        })?;
        Ok(same)
    }

    /// Captures a read-only, reorg-isolated snapshot covering `first..=covered_through`.
    ///
    /// - Sealed segments `< tail_segment_id` referenced by `first..=end` are
    ///   pinned via open `O_RDONLY` file descriptors before validating
    ///   `still_committed`. Because rollback never truncates a sealed segment
    ///   inode in place (CoW atomic rename), pinned descriptors remain 100%
    ///   immutable even if the writer rolls back across segment boundaries and
    ///   writes a replacement fork.
    /// - Only the active tail segment bytes starting at `first` are copied into
    ///   an anonymous temporary file under `temp_dir`.
    pub fn capture_snapshot(
        &self,
        first: u64,
        anchor_heights: &[u64],
        temp_dir: &Path,
    ) -> Result<PackedJournalSnapshot, EventStoreError> {
        let end = self
            .covered_through()
            .ok_or_else(|| EventStoreError::Invariant("cannot snapshot empty journal".into()))?;
        let mut blocks = BTreeMap::new();
        for &anchor in anchor_heights {
            if let Some(entry) = self.block_at(anchor) {
                blocks.insert(anchor, entry);
            }
        }
        let end_entry = self
            .block_at(end)
            .ok_or_else(|| EventStoreError::Invariant("snapshot endpoint missing".into()))?;
        blocks.insert(end, end_entry);
        let tail_segment_id = end_entry.segment_id;
        let tail_end_offset = end_entry.frame_offset + u64::from(end_entry.frame_len);

        let mut tail_copy_start: Option<u64> = None;
        let mut pinned_sealed = BTreeMap::new();
        for height in first..=end {
            let entry = self
                .block_at(height)
                .ok_or_else(|| EventStoreError::Invariant("snapshot block missing".into()))?;
            if entry.segment_id == tail_segment_id {
                if tail_copy_start.is_none() {
                    tail_copy_start = Some(entry.frame_offset);
                }
            } else if let std::collections::btree_map::Entry::Vacant(slot) =
                pinned_sealed.entry(entry.segment_id)
            {
                slot.insert(File::open(segment_path(&self.dir, entry.segment_id))?);
            }
            blocks.insert(height, entry);
        }

        let tail_copy = if let Some(copy_start) = tail_copy_start {
            let mut source = File::open(segment_path(&self.dir, tail_segment_id))?;
            source.seek(SeekFrom::Start(copy_start))?;
            let length = tail_end_offset
                .checked_sub(copy_start)
                .ok_or_else(|| EventStoreError::Invariant("invalid tail snapshot range".into()))?;
            let mut temp = tempfile::tempfile_in(temp_dir)?;
            let copied = std::io::copy(&mut source.take(length), &mut temp)?;
            if copied != length {
                return Err(EventStoreError::Invariant(
                    "tail segment shortened while capturing snapshot".into(),
                ));
            }
            Some((tail_segment_id, copy_start, temp))
        } else {
            None
        };

        if !self.still_committed(end, end_entry)? {
            return Err(EventStoreError::Invariant(
                "journal changed while capturing snapshot".into(),
            ));
        }

        Ok(PackedJournalSnapshot {
            meta: self.meta.clone(),
            first,
            end,
            event_count: self.event_count,
            record_count: self.record_count,
            blocks,
            pinned_sealed,
            tail_copy,
            read_cache: Mutex::new(SegmentReadCache::default()),
        })
    }

    fn stable_read<T>(
        &self,
        mut read: impl FnMut(CheckpointRecord, usize) -> Result<T, EventStoreError>,
    ) -> Result<(CheckpointRecord, T), EventStoreError> {
        loop {
            let checkpoint = read_checkpoint(&self.dir)?;
            let result = self
                .check_files(checkpoint)
                .and_then(|count| read(checkpoint, count));
            if read_checkpoint(&self.dir)? == checkpoint {
                return Ok((checkpoint, result?));
            }
        }
    }

    fn check_files(&self, checkpoint: CheckpointRecord) -> Result<usize, EventStoreError> {
        if checkpoint.generation == 0 {
            return Err(EventStoreError::Invariant(
                "uninitialized generation-0 v5 checkpoint".into(),
            ));
        }
        if !checkpoint
            .blocks_len
            .is_multiple_of(BLOCK_INDEX_ENTRY_BYTES as u64)
            || checkpoint.blocks_len > self.index.metadata()?.len()
        {
            return Err(EventStoreError::Invariant(
                "invalid committed v5 blocks.idx length".into(),
            ));
        }
        let count = checkpoint.blocks_len / BLOCK_INDEX_ENTRY_BYTES as u64;
        if self.meta.start_height.checked_add(count).is_none()
            || checkpoint.blocks_len > isize::MAX as u64
        {
            return Err(EventStoreError::Invariant(
                "v5 journal coverage overflow".into(),
            ));
        }
        if count > 0 {
            let tail_path = segment_path(&self.dir, checkpoint.tail_segment_id);
            let tail_len = std::fs::metadata(&tail_path)?.len();
            if checkpoint.tail_segment_len > tail_len {
                return Err(EventStoreError::Invariant(
                    "tail segment shorter than v5 checkpoint".into(),
                ));
            }
        } else if checkpoint.tail_segment_id != 0 || checkpoint.tail_segment_len != 0 {
            return Err(EventStoreError::Invariant(
                "empty v5 journal has non-zero tail checkpoint".into(),
            ));
        }
        Ok(count as usize)
    }

    fn load_tail(&mut self) -> Result<Refreshed, EventStoreError> {
        let held = self.blocks.len();
        let (checkpoint, (common, tail)) = self.stable_read(|checkpoint, count| {
            let mut common = held.min(count);
            while common > 0
                && read_index_entries(&self.index, common - 1..common)?[0]
                    != self.blocks[common - 1]
            {
                common -= 1;
            }
            let tail = read_index_entries(&self.index, common..count)?;
            let previous = common.checked_sub(1).map(|idx| self.blocks[idx]);
            validate_index_tail(
                previous,
                common,
                &tail,
                self.meta.segment_blocks,
                self.meta.mode,
                checkpoint,
            )?;
            Ok((common, tail))
        })?;

        let dropped_events: u64 = self.blocks[common..]
            .iter()
            .map(|entry| u64::from(entry.event_count))
            .sum();
        let dropped_records: u64 = self.blocks[common..]
            .iter()
            .map(|entry| u64::from(entry.record_count))
            .sum();
        let added_events: u64 = tail.iter().map(|entry| u64::from(entry.event_count)).sum();
        let added_records: u64 = tail.iter().map(|entry| u64::from(entry.record_count)).sum();
        let had_tail = !tail.is_empty();

        self.event_count = self.event_count - dropped_events + added_events;
        self.record_count = self.record_count - dropped_records + added_records;
        self.blocks.truncate(common);
        self.blocks.extend(tail);
        self.checkpoint = checkpoint;
        if common < held || had_tail {
            self.read_cache.lock().unwrap().clear();
        }
        if common < held {
            Ok(Refreshed::RolledBack {
                from: self.meta.start_height + common as u64,
            })
        } else if self.blocks.len() > held {
            Ok(Refreshed::Extended)
        } else {
            Ok(Refreshed::Unchanged)
        }
    }
}

/// Immutable, reorg-isolated read-only snapshot of a v5 journal suffix.
///
/// Sealed segments below the open tail are read through pinned immutable file
/// descriptors zero-copy; only the open tail segment's suffix resides in an
/// anonymous temporary file.
pub struct PackedJournalSnapshot {
    meta: JournalMeta,
    first: u64,
    end: u64,
    event_count: u64,
    record_count: u64,
    blocks: BTreeMap<u64, BlockIndexEntry>,
    pinned_sealed: BTreeMap<u32, File>,
    tail_copy: Option<(u32, u64, File)>,
    read_cache: Mutex<SegmentReadCache>,
}

impl PackedJournalSnapshot {
    pub fn version(&self) -> u16 {
        self.meta.version
    }

    pub fn mode(&self) -> JournalMode {
        self.meta.mode
    }

    pub fn genesis_hash(&self) -> &str {
        &self.meta.genesis_hash
    }

    pub fn start_height(&self) -> u64 {
        self.meta.start_height
    }

    pub fn end(&self) -> u64 {
        self.end
    }

    pub fn events_stored(&self) -> u64 {
        self.event_count
    }

    pub fn records_stored(&self) -> u64 {
        self.record_count
    }

    pub fn block_at(&self, height: u64) -> Option<BlockIndexEntry> {
        self.blocks.get(&height).copied()
    }

    fn read_checked_frame_bytes(
        &self,
        height: u64,
        entry: BlockIndexEntry,
    ) -> Result<Vec<u8>, EventStoreError> {
        let bytes = if let Some((tail_seg_id, copy_start, file)) = &self.tail_copy {
            if entry.segment_id == *tail_seg_id {
                let rel_offset = entry.frame_offset.checked_sub(*copy_start).ok_or_else(|| {
                    EventStoreError::Invariant("snapshot frame precedes tail copy".into())
                })?;
                let mut buf = vec![0u8; entry.frame_len as usize];
                file.read_exact_at(&mut buf, rel_offset)?;
                buf
            } else {
                let sealed_file = self.pinned_sealed.get(&entry.segment_id).ok_or_else(|| {
                    EventStoreError::Invariant(format!(
                        "snapshot missing pinned descriptor for sealed segment {}",
                        entry.segment_id
                    ))
                })?;
                self.read_cache.lock().unwrap().read_frame_pinned(
                    entry.segment_id,
                    sealed_file,
                    entry.frame_offset,
                    entry.frame_len as usize,
                )?
            }
        } else {
            let sealed_file = self.pinned_sealed.get(&entry.segment_id).ok_or_else(|| {
                EventStoreError::Invariant(format!(
                    "snapshot missing pinned descriptor for sealed segment {}",
                    entry.segment_id
                ))
            })?;
            self.read_cache.lock().unwrap().read_frame_pinned(
                entry.segment_id,
                sealed_file,
                entry.frame_offset,
                entry.frame_len as usize,
            )?
        };
        verify_block_frame_identity(&bytes, height, entry.block_hash, self.meta.mode)?;
        Ok(bytes)
    }

    pub fn events_at(
        &self,
        height: u64,
    ) -> Result<Option<Vec<(LookupKey, TransparentEvent)>>, EventStoreError> {
        if height < self.first || height > self.end {
            return Ok(None);
        }
        let Some(entry) = self.block_at(height) else {
            return Ok(None);
        };
        let bytes = self.read_checked_frame_bytes(height, entry)?;
        if self.meta.mode == JournalMode::EventsOnly && entry.record_count != 0 {
            return Err(EventStoreError::Invariant(
                "nonzero record_count in blocks.idx for EventsOnly journal".into(),
            ));
        }
        let events = decode_block_events(&bytes)?;
        if events.len() as u32 != entry.event_count {
            return Err(EventStoreError::Invariant(
                "snapshot decoded event count disagrees with blocks.idx".into(),
            ));
        }
        Ok(Some(events))
    }

    pub fn display_at(&self, height: u64) -> Result<Vec<DisplayRecord>, EventStoreError> {
        if height < self.first || height > self.end {
            return Err(EventStoreError::Invariant(
                "snapshot display height outside captured range".into(),
            ));
        }
        let entry = self
            .block_at(height)
            .ok_or_else(|| EventStoreError::Invariant("snapshot display block missing".into()))?;
        let bytes = self.read_checked_frame_bytes(height, entry)?;
        let sources = decode_block_display_records(&bytes)?;
        if sources.len() as u32 != entry.record_count {
            return Err(EventStoreError::Invariant(
                "snapshot decoded record count disagrees with blocks.idx".into(),
            ));
        }
        sources
            .iter()
            .map(|indexed| {
                indexed
                    .record
                    .display_record()
                    .map_err(|error| EventStoreError::Invariant(error.to_string()))
            })
            .collect()
    }
}
