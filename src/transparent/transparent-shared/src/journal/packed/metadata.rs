//! Persistent journal metadata (`meta.json`) and atomic `checkpoint.bin` I/O.

use crate::journal::events::EventStoreError;
use crate::journal::format::{
    CheckpointRecord, JournalMode, CHECKPOINT_RECORD_BYTES, V5_STORE_VERSION,
};
use serde::{Deserialize, Serialize};
use std::fs::File;
use std::io::{Read, Write};
use std::path::Path;

pub(super) const META_FILE: &str = "meta.json";
pub(super) const CHECKPOINT_FILE: &str = "checkpoint.bin";
pub(super) const BLOCKS_INDEX_FILE: &str = "blocks.idx";
pub(super) const WRITER_LOCK_FILE: &str = "writer.lock";
pub(super) const SEGMENTS_DIR: &str = "segments";

/// Upper bound for `meta.json` reads to guard against malformed huge files.
const MAX_META_BYTES: usize = 64 << 10;

#[derive(Deserialize)]
struct VersionProbe {
    version: u16,
}

/// Chain identity and storage parameters pinned in `meta.json`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct JournalMeta {
    pub version: u16,
    pub genesis_hash: String,
    pub start_height: u64,
    pub mode: JournalMode,
    pub segment_blocks: u64,
}

fn read_bounded(path: &Path, limit: usize, what: &str) -> Result<Vec<u8>, EventStoreError> {
    let mut bytes = Vec::new();
    File::open(path)?
        .take(limit as u64 + 1)
        .read_to_end(&mut bytes)?;
    if bytes.len() > limit {
        return Err(EventStoreError::Invariant(format!(
            "{what} exceeds maximum size of {limit} bytes"
        )));
    }
    Ok(bytes)
}

impl JournalMeta {
    pub fn new(
        genesis_hash: &str,
        start_height: u64,
        mode: JournalMode,
        segment_blocks: u64,
    ) -> Result<Self, EventStoreError> {
        if segment_blocks == 0 {
            return Err(EventStoreError::Invariant(
                "segment_blocks must be positive".into(),
            ));
        }
        Ok(Self {
            version: V5_STORE_VERSION,
            genesis_hash: genesis_hash.to_string(),
            start_height,
            mode,
            segment_blocks,
        })
    }

    pub(super) fn read(dir: &Path) -> Result<Self, EventStoreError> {
        let path = dir.join(META_FILE);
        if !path.exists() {
            return Err(EventStoreError::Invariant(format!(
                "{} holds no journal metadata",
                dir.display()
            )));
        }
        let raw = read_bounded(&path, MAX_META_BYTES, META_FILE)?;
        // Probe version first so legacy v3/v4 meta.json files (which lack v5
        // fields like `mode`) produce a clear version-mismatch diagnostic.
        let probe: VersionProbe = serde_json::from_slice(&raw)?;
        if probe.version != V5_STORE_VERSION {
            return Err(EventStoreError::Invariant(format!(
                "journal is version {}, v5 packed store reads version {V5_STORE_VERSION} and will not move it aside",
                probe.version
            )));
        }
        let meta: Self = serde_json::from_slice(&raw)?;
        if meta.segment_blocks == 0 {
            return Err(EventStoreError::Invariant(
                "journal metadata has zero segment_blocks".into(),
            ));
        }
        Ok(meta)
    }

    pub(super) fn write_atomic(&self, dir: &Path) -> Result<(), EventStoreError> {
        let bytes = serde_json::to_vec_pretty(self)?;
        replace_file_atomic(dir, META_FILE, &bytes)?;
        Ok(())
    }
}

pub(super) fn replace_file_atomic(dir: &Path, name: &str, bytes: &[u8]) -> std::io::Result<()> {
    let mut temp = tempfile::NamedTempFile::new_in(dir)?;
    temp.write_all(bytes)?;
    temp.as_file().sync_all()?;
    temp.persist(dir.join(name))?;
    File::open(dir)?.sync_all()
}

pub(super) fn read_checkpoint_optional(
    dir: &Path,
) -> Result<Option<CheckpointRecord>, EventStoreError> {
    let path = dir.join(CHECKPOINT_FILE);
    let bytes = match read_bounded(&path, CHECKPOINT_RECORD_BYTES, CHECKPOINT_FILE) {
        Err(EventStoreError::Io(error)) if error.kind() == std::io::ErrorKind::NotFound => {
            return Ok(None);
        }
        Err(error) => return Err(error),
        Ok(bytes) => bytes,
    };
    Ok(Some(CheckpointRecord::decode(&bytes)?))
}

pub(super) fn read_checkpoint(dir: &Path) -> Result<CheckpointRecord, EventStoreError> {
    match read_checkpoint_optional(dir)? {
        Some(cp) => Ok(cp),
        None => Err(EventStoreError::Invariant(format!(
            "{} is missing {CHECKPOINT_FILE}; refusing to treat journal as empty",
            dir.display()
        ))),
    }
}

pub(super) fn write_checkpoint(
    dir: &Path,
    checkpoint: CheckpointRecord,
) -> Result<(), EventStoreError> {
    replace_file_atomic(dir, CHECKPOINT_FILE, &checkpoint.encode())?;
    Ok(())
}
