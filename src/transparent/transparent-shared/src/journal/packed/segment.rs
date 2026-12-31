//! Segment file lifecycle, streaming `BLAKE3` sealing/verification, copy-on-write
//! rollback truncation, and buffered read-only segment cache.

use super::metadata::SEGMENTS_DIR;
use crate::journal::events::EventStoreError;
use crate::journal::format::{
    decode_block_display_records, decode_block_events, decode_segment_footer_parts,
    encode_segment_footer_with_hasher, verify_block_frame_identity, BlockIndexEntry, JournalMode,
    SegmentFooter, SegmentHashEntry, FOOTER_HEADER_BYTES, HASH_ENTRY_BYTES, SEGMENT_FOOTER_MAGIC,
    SEGMENT_FOOTER_TRAILER_BYTES,
};
use std::fs::{File, OpenOptions};
use std::io::{Seek, SeekFrom, Write};
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};

/// Sequential read-ahead window held in memory per active segment reader (1 MiB).
const READ_CACHE_WINDOW_BYTES: usize = 1 << 20;
/// Streaming buffer size for segment `BLAKE3` hashing and CoW copies (64 KiB).
const STREAM_BUF_BYTES: usize = 64 << 10;

pub(super) fn segments_dir(root: &Path) -> PathBuf {
    root.join(SEGMENTS_DIR)
}

pub(super) fn segment_file_name(segment_id: u32) -> String {
    format!("seg-{segment_id:06}.bin")
}

pub(super) fn segment_path(root: &Path, segment_id: u32) -> PathBuf {
    segments_dir(root).join(segment_file_name(segment_id))
}

/// Parses any canonical `seg-NNNNNN.bin` segment filename across the full `u32`
/// range (6 zero-padded digits for `< 1_000_000`, canonical unpadded digits above).
pub(super) fn parse_segment_id(file_name: &str) -> Option<u32> {
    let stem = file_name.strip_prefix("seg-")?.strip_suffix(".bin")?;
    if stem.len() < 6 || !stem.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let id: u32 = stem.parse().ok()?;
    (segment_file_name(id) == file_name).then_some(id)
}

pub(super) fn has_any_segment_files(root: &Path) -> std::io::Result<bool> {
    let dir = segments_dir(root);
    if !dir.try_exists()? {
        return Ok(false);
    }
    for entry in std::fs::read_dir(&dir)? {
        let entry = entry?;
        if entry
            .file_name()
            .to_str()
            .and_then(parse_segment_id)
            .is_some()
        {
            return Ok(true);
        }
    }
    Ok(false)
}

pub(super) fn open_segment_writable(root: &Path, segment_id: u32) -> std::io::Result<(File, bool)> {
    let dir = segments_dir(root);
    let existed = dir.try_exists()?;
    if !existed {
        std::fs::create_dir_all(&dir)?;
        File::open(root)?.sync_all()?;
    }
    let path = segment_path(root, segment_id);
    let file_existed = path.try_exists()?;
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(&path)?;
    Ok((file, !file_existed))
}

/// Replaces `seg-{segment_id}.bin` via copy-on-write temp file + atomic rename
/// containing exactly `[0..keep_len]` so any concurrent reader or snapshot
/// holding an open read-only descriptor to the previous inode continues seeing
/// immutable bytes.
pub(super) fn truncate_segment_cow(
    root: &Path,
    segment_id: u32,
    keep_len: u64,
) -> std::io::Result<File> {
    let dir = segments_dir(root);
    let path = segment_path(root, segment_id);
    let source = File::open(&path)?;
    let mut temp = tempfile::NamedTempFile::new_in(&dir)?;
    let mut remaining = keep_len;
    let mut offset = 0u64;
    let mut buf = vec![0u8; STREAM_BUF_BYTES];
    while remaining > 0 {
        let chunk = (remaining as usize).min(buf.len());
        source.read_exact_at(&mut buf[..chunk], offset)?;
        temp.write_all(&buf[..chunk])?;
        offset += chunk as u64;
        remaining -= chunk as u64;
    }
    temp.as_file().sync_all()?;
    temp.persist(&path)?;
    File::open(&dir)?.sync_all()?;
    OpenOptions::new().read(true).write(true).open(&path)
}

fn hash_file_prefix(file: &File, len: u64) -> std::io::Result<blake3::Hasher> {
    let mut hasher = blake3::Hasher::new();
    let mut buf = vec![0u8; STREAM_BUF_BYTES];
    let mut offset = 0u64;
    while offset < len {
        let chunk = ((len - offset) as usize).min(buf.len());
        file.read_exact_at(&mut buf[..chunk], offset)?;
        hasher.update(&buf[..chunk]);
        offset += chunk as u64;
    }
    Ok(hasher)
}

/// Returns `true` when `file` ends with the 8-byte sealed segment footer magic
/// (`TPJ5SEGF`), indicating it was previously sealed and may have pinned
/// read-only descriptors held by active snapshots.
pub(super) fn has_sealed_footer_trailer(file: &File) -> std::io::Result<bool> {
    let len = file.metadata()?.len();
    if len < SEGMENT_FOOTER_TRAILER_BYTES as u64 {
        return Ok(false);
    }
    let mut magic = [0u8; 8];
    file.read_exact_at(&mut magic, len - 8)?;
    Ok(magic == SEGMENT_FOOTER_MAGIC)
}

/// Streams every frame in `[0..frames_len]`, verifying each frame's CRC-32C and
/// `(height, block_hash, mode)` identity before feeding its bytes into `BLAKE3`.
///
/// Used when sealing falls back to reading from disk (after a restart or
/// rollback mid-segment) so a corrupted unsealed tail frame can never be baked
/// into a valid sealed-segment `BLAKE3` digest.
fn verify_and_hash_segment_frames(
    file: &File,
    segment_id: u32,
    first_height: u64,
    entries: &[BlockIndexEntry],
    mode: JournalMode,
    frames_len: u64,
) -> Result<blake3::Hasher, EventStoreError> {
    let mut hasher = blake3::Hasher::new();
    let mut expected_offset = 0u64;
    let mut frame_buf = Vec::new();
    for (idx, entry) in entries.iter().enumerate() {
        let height = first_height + idx as u64;
        if entry.segment_id != segment_id {
            return Err(EventStoreError::Invariant(format!(
                "segment {segment_id} entry at height {height} references segment {}",
                entry.segment_id
            )));
        }
        if entry.frame_offset != expected_offset {
            return Err(EventStoreError::Invariant(format!(
                "segment {segment_id} frame gap or overlap at height {height}: expected offset {expected_offset}, got {}",
                entry.frame_offset
            )));
        }
        let frame_len = usize::try_from(entry.frame_len)
            .map_err(|_| EventStoreError::Invariant("frame length overflow".into()))?;
        frame_buf.resize(frame_len, 0);
        file.read_exact_at(&mut frame_buf, entry.frame_offset)?;
        verify_block_frame_identity(&frame_buf, height, entry.block_hash, mode)?;
        match mode {
            JournalMode::EventsOnly => {
                if entry.record_count != 0 {
                    return Err(EventStoreError::Invariant(format!(
                        "segment {segment_id} entry at height {height} has nonzero record_count {} in EventsOnly mode",
                        entry.record_count
                    )));
                }
                let events = decode_block_events(&frame_buf)?;
                if events.len() as u32 != entry.event_count {
                    return Err(EventStoreError::Invariant(format!(
                        "segment {segment_id} frame event count disagrees with blocks.idx at height {height}"
                    )));
                }
            }
            JournalMode::FullDetails => {
                let records = decode_block_display_records(&frame_buf)?;
                if records.len() as u32 != entry.record_count {
                    return Err(EventStoreError::Invariant(format!(
                        "segment {segment_id} frame record count disagrees with blocks.idx at height {height}"
                    )));
                }
                let events = decode_block_events(&frame_buf)?;
                if events.len() as u32 != entry.event_count {
                    return Err(EventStoreError::Invariant(format!(
                        "segment {segment_id} frame event count disagrees with blocks.idx at height {height}"
                    )));
                }
            }
        }
        hasher.update(&frame_buf);
        expected_offset = expected_offset
            .checked_add(u64::from(entry.frame_len))
            .ok_or_else(|| EventStoreError::Invariant("segment frame extent overflow".into()))?;
    }
    if expected_offset != frames_len {
        return Err(EventStoreError::Invariant(format!(
            "segment {segment_id} verified frame extent {expected_offset} disagrees with frames_len {frames_len}"
        )));
    }
    Ok(hasher)
}

/// Seals a completed segment by appending the sorted-hash `SegmentFooter` and
/// syncing the file to disk. Uses the writer's incremental rolling `BLAKE3`
/// hasher when available to avoid re-reading the segment from disk; falls back
/// to reading and CRC/identity-checking every frame in `[0..frames_len]`
/// before hashing otherwise.
#[allow(clippy::too_many_arguments)]
pub(super) fn seal_segment_file(
    file: &mut File,
    segment_id: u32,
    first_height: u64,
    last_height: u64,
    frames_len: u64,
    index_blake3: [u8; 32],
    entries: &[BlockIndexEntry],
    mode: JournalMode,
    hashes: Vec<SegmentHashEntry>,
    rolling_hasher: Option<blake3::Hasher>,
) -> Result<[u8; 32], EventStoreError> {
    if file.metadata()?.len() != frames_len {
        file.set_len(frames_len)?;
    }
    let hasher = match rolling_hasher {
        Some(hasher) => hasher,
        None => verify_and_hash_segment_frames(
            file,
            segment_id,
            first_height,
            entries,
            mode,
            frames_len,
        )?,
    };
    let (footer_bytes, digest) = encode_segment_footer_with_hasher(
        segment_id,
        first_height,
        last_height,
        index_blake3,
        hashes,
        hasher,
    )?;
    file.seek(SeekFrom::Start(frames_len))?;
    file.write_all(&footer_bytes)?;
    file.sync_all()?;
    Ok(digest)
}

/// Streams a sealed segment file through `BLAKE3` in bounded chunks, verifies
/// its digest, and returns `(footer, body_start_offset)` so callers can
/// cross-check the footer against `meta.json` and `blocks.idx`.
pub(super) fn verify_sealed_segment_file(
    root: &Path,
    segment_id: u32,
    max_segment_blocks: u64,
) -> Result<(SegmentFooter, u64), EventStoreError> {
    let file = File::open(segment_path(root, segment_id))?;
    let file_len = file.metadata()?.len();
    let min_len = (SEGMENT_FOOTER_TRAILER_BYTES + FOOTER_HEADER_BYTES) as u64;
    if file_len < min_len {
        return Err(EventStoreError::Invariant(format!(
            "segment file {segment_id} is too short for a sealed footer"
        )));
    }

    let trailer_start = file_len - SEGMENT_FOOTER_TRAILER_BYTES as u64;
    let mut trailer = [0u8; SEGMENT_FOOTER_TRAILER_BYTES];
    file.read_exact_at(&mut trailer, trailer_start)?;
    let body_len = u32::from_le_bytes(trailer[0..4].try_into().expect("4 bytes")) as u64;
    let max_body_len = max_segment_blocks
        .checked_mul(HASH_ENTRY_BYTES as u64)
        .and_then(|n| n.checked_add(FOOTER_HEADER_BYTES as u64))
        .ok_or_else(|| EventStoreError::Invariant("segment footer size bound overflow".into()))?;
    if body_len > max_body_len {
        return Err(EventStoreError::Invariant(format!(
            "segment {segment_id} footer length {body_len} exceeds geometry bound {max_body_len}"
        )));
    }
    let body_start = trailer_start.checked_sub(body_len).ok_or_else(|| {
        EventStoreError::Invariant(format!(
            "segment {segment_id} footer length exceeds segment size"
        ))
    })?;
    let mut body = vec![0u8; body_len as usize];
    file.read_exact_at(&mut body, body_start)?;
    let footer = decode_segment_footer_parts(&body, &trailer)?;
    if footer.segment_id != segment_id {
        return Err(EventStoreError::Invariant(format!(
            "segment file {segment_id} carries footer for segment {}",
            footer.segment_id
        )));
    }

    // Stream BLAKE3 over [0..trailer_start + 4] (frames || footer_body || body_len).
    let digest_end = trailer_start + 4;
    let computed: [u8; 32] = hash_file_prefix(&file, digest_end)?.finalize().into();
    if computed != footer.blake3_digest {
        return Err(EventStoreError::Invariant(format!(
            "segment {segment_id} BLAKE3 digest mismatch"
        )));
    }
    Ok((footer, body_start))
}

/// Removes segment files strictly above `max_keep_segment_id` (or all segment
/// files when `None`), then syncs the `segments/` directory.
pub(super) fn prune_segments_above(
    root: &Path,
    max_keep_segment_id: Option<u32>,
) -> std::io::Result<()> {
    let dir = segments_dir(root);
    if !dir.try_exists()? {
        return Ok(());
    }
    let mut removed_any = false;
    for entry in std::fs::read_dir(&dir)? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(name_str) = name.to_str() else {
            continue;
        };
        if name_str.starts_with(".tmp") && entry.metadata()?.is_file() {
            // Clean up orphaned copy-on-write temp files left behind by a crash
            // during `truncate_segment_cow`.
            std::fs::remove_file(entry.path())?;
            removed_any = true;
            continue;
        }
        let Some(id) = parse_segment_id(name_str) else {
            continue;
        };
        if max_keep_segment_id.is_none_or(|keep| id > keep) {
            std::fs::remove_file(entry.path())?;
            removed_any = true;
        }
    }
    if removed_any {
        File::open(&dir)?.sync_all()?;
    }
    Ok(())
}

/// Maximum forward gap from the previous read's end offset that still
/// qualifies as a sequential scan and engages the 1 MiB readahead window.
const SEQUENTIAL_GAP_BYTES: u64 = 64 * 1024;

/// Cached read-only segment descriptor with adaptive point-read vs. 1 MiB
/// sequential readahead window.
///
/// Random point reads issue exact-frame `pread` calls without 1 MiB read
/// amplification; consecutive forward reads automatically engage the 1 MiB
/// sequential buffer for minimal syscall overhead.
#[derive(Default)]
pub(super) struct SegmentReadCache {
    segment_id: Option<u32>,
    file: Option<File>,
    window_start: u64,
    window: Vec<u8>,
    last_read_end: Option<u64>,
}

impl SegmentReadCache {
    pub(super) fn clear(&mut self) {
        self.segment_id = None;
        self.file = None;
        self.window_start = 0;
        self.window.clear();
        self.last_read_end = None;
    }

    /// Reads the exact frame bytes `[offset, offset + len)` from `segment_id`
    /// opened on demand under `root`.
    pub(super) fn read_frame(
        &mut self,
        root: &Path,
        segment_id: u32,
        offset: u64,
        len: usize,
    ) -> Result<Vec<u8>, EventStoreError> {
        if self.segment_id != Some(segment_id) {
            let file = File::open(segment_path(root, segment_id))?;
            self.segment_id = Some(segment_id);
            self.file = Some(file);
            self.window.clear();
            self.window_start = 0;
            self.last_read_end = None;
        }
        let file = self.file.as_ref().expect("segment file opened");
        Self::read_adaptive(
            file,
            &mut self.window_start,
            &mut self.window,
            &mut self.last_read_end,
            offset,
            len,
        )
    }

    /// Reads the exact frame bytes `[offset, offset + len)` from an already
    /// pinned immutable `File` descriptor (used by [`PackedJournalSnapshot`]).
    pub(super) fn read_frame_pinned(
        &mut self,
        segment_id: u32,
        file: &File,
        offset: u64,
        len: usize,
    ) -> Result<Vec<u8>, EventStoreError> {
        if self.segment_id != Some(segment_id) {
            self.segment_id = Some(segment_id);
            self.file = None;
            self.window.clear();
            self.window_start = 0;
            self.last_read_end = None;
        }
        Self::read_adaptive(
            file,
            &mut self.window_start,
            &mut self.window,
            &mut self.last_read_end,
            offset,
            len,
        )
    }

    fn read_adaptive(
        file: &File,
        window_start: &mut u64,
        window: &mut Vec<u8>,
        last_read_end: &mut Option<u64>,
        offset: u64,
        len: usize,
    ) -> Result<Vec<u8>, EventStoreError> {
        let Some(end) = offset.checked_add(len as u64) else {
            return Err(EventStoreError::Invariant("frame offset overflow".into()));
        };

        let window_end = *window_start + window.len() as u64;
        if offset >= *window_start && end <= window_end {
            let rel_start = (offset - *window_start) as usize;
            *last_read_end = Some(end);
            return Ok(window[rel_start..rel_start + len].to_vec());
        }

        let is_sequential = last_read_end.is_some_and(|prev_end| {
            offset >= prev_end && offset - prev_end <= SEQUENTIAL_GAP_BYTES
        });

        if !is_sequential || len > READ_CACHE_WINDOW_BYTES {
            let mut out = vec![0u8; len];
            file.read_exact_at(&mut out, offset)?;
            *last_read_end = Some(end);
            return Ok(out);
        }

        let file_len = file.metadata()?.len();
        if end > file_len {
            return Err(EventStoreError::Invariant(
                "segment shorter than committed block frame".into(),
            ));
        }
        let read_len = ((file_len - offset) as usize).min(READ_CACHE_WINDOW_BYTES);
        window.resize(read_len, 0);
        file.read_exact_at(window, offset)?;
        *window_start = offset;
        *last_read_end = Some(end);
        Ok(window[..len].to_vec())
    }
}
