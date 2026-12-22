//! A display record can lack an event (for example, an OP_RETURN-only
//! transaction). Save positions for those blocks beside the v4 sidecars.
//! Older readers ignore the extra files. An absent file never implies a
//! transaction index.
use super::events::{EventStore, EventStoreError as Error};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    fs::File,
    io::{Read, Write},
    path::Path,
};
use zakura_pir_protocol::transparent::{
    events::TransparentEvent,
    filter::{BlockHash, LookupKey},
    shard::txid_v2x::TransparentDisplayRecordV2x as Record,
};

const DIR: &str = "display-index";
type Event = (LookupKey, TransparentEvent);

fn conflict() -> Error {
    Error::Invariant("display transaction index contradiction".into())
}

fn from_events(records: &[Record], events: &[Event]) -> Vec<Option<u16>> {
    let by_txid: BTreeMap<_, _> = events
        .iter()
        .map(|(_, e)| (e.txid(), e.transaction_index()))
        .collect();
    records
        .iter()
        .map(|r| by_txid.get(&r.record.txid).copied())
        .collect()
}

fn validate(indices: &[Option<u16>]) -> Result<(), Error> {
    let mut next = 0;
    for &index in indices {
        let position = index.map(u32::from).unwrap_or(next);
        if position < next || position > u32::from(u16::MAX) {
            return Err(conflict());
        }
        next = position + 1;
    }
    Ok(())
}

fn digest(hash: BlockHash, records: &[Record], bytes: &[u8]) -> [u8; 32] {
    let mut digest = Sha256::new();
    digest.update(hash.internal_bytes());
    for record in records {
        digest.update(record.record.txid.0);
    }
    digest.update(bytes);
    digest.finalize().into()
}

pub(super) fn read(
    dir: &Path,
    hash: BlockHash,
    records: &[Record],
    events: &[Event],
) -> Result<Vec<Option<u16>>, Error> {
    let mut indices = from_events(records, events);
    if indices.contains(&None) {
        let path = dir.join(DIR).join(format!("{}.bin", hash.to_display_hex()));
        if path.try_exists()? {
            let size = records.len() * 2;
            let mut bytes = Vec::new();
            File::open(path)?
                .take((size + 33) as u64)
                .read_to_end(&mut bytes)?;
            if bytes.len() != size + 32 || digest(hash, records, &bytes[..size]) != bytes[size..] {
                return Err(conflict());
            }
            for (index, raw) in indices.iter_mut().zip(bytes[..size].chunks_exact(2)) {
                let stored = u16::from_le_bytes([raw[0], raw[1]]);
                if index.replace(stored).is_some_and(|old| old != stored) {
                    return Err(conflict());
                }
            }
        }
    }
    validate(&indices)?;
    Ok(indices)
}

impl EventStore {
    /// Persist block positions that the events alone cannot supply.
    pub fn append_indexed_block(
        &mut self,
        height: u64,
        hash: BlockHash,
        events: &[Event],
        records: &[Record],
        indices: &[u16],
    ) -> Result<(), Error> {
        if height != self.next_height() {
            return Err(conflict());
        }
        self.store_positions(hash, events, records, indices)?;
        self.append_block_with_display(height, hash, events, records)
    }

    /// Supply missing positions without rewriting a committed block. Bind
    /// the sidecar to the destination's own transaction IDs and block hash.
    pub fn fill_display_positions(
        &self,
        height: u64,
        hash: BlockHash,
        indices: &[u16],
    ) -> Result<(), Error> {
        if self.block_at(height).map(|b| b.block_hash) != Some(hash) {
            return Err(conflict());
        }
        let records = super::display_journal::read_sources(self.directory(), hash)?;
        let events = self.events_at(height)?.ok_or_else(conflict)?;
        super::display_journal::validate_events(&records, &events)?;
        self.store_positions(hash, &events, &records, indices)
    }

    fn store_positions(
        &self,
        hash: BlockHash,
        events: &[Event],
        records: &[Record],
        indices: &[u16],
    ) -> Result<(), Error> {
        self.require_writer()?;
        let known = from_events(records, events);
        if records.len() != indices.len()
            || known
                .iter()
                .zip(indices)
                .any(|(old, &index)| old.is_some_and(|i| i != index))
            || indices.windows(2).any(|pair| pair[0] >= pair[1])
        {
            return Err(conflict());
        }
        if known.contains(&None) {
            let root = self.directory().join(DIR);
            if !root.try_exists()? {
                std::fs::create_dir_all(&root)?;
                File::open(self.directory())?.sync_all()?;
            }
            let path = root.join(format!("{}.bin", hash.to_display_hex()));
            let mut bytes: Vec<_> = indices.iter().flat_map(|i| i.to_le_bytes()).collect();
            bytes.extend(digest(hash, records, &bytes));
            let mut file = tempfile::NamedTempFile::new_in(&root)?;
            file.write_all(&bytes)?;
            file.as_file().sync_all()?;
            match file.persist_noclobber(path) {
                Ok(_) => File::open(&root)?.sync_all()?,
                Err(e) if e.error.kind() == std::io::ErrorKind::AlreadyExists => {
                    if !read(self.directory(), hash, records, events)?
                        .iter()
                        .copied()
                        .eq(indices.iter().copied().map(Some))
                    {
                        return Err(conflict());
                    }
                }
                Err(e) => return Err(e.error.into()),
            }
        }
        Ok(())
    }
}
