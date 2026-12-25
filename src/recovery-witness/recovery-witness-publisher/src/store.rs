//! What a restart needs: the leaf hash of every note, and which block added which notes.
//!
//! `leaves.bin` holds 32 bytes for each note, in position order. `blocks.bin` holds 44 bytes
//! for each block: its height (4, little-endian), its hash (32) and the number of notes in the
//! tree after it (8, little-endian). Leaves are on disk before the block that adds them, so
//! whatever a crash leaves behind starts with whole blocks, and [`Store::open`] cuts off the
//! rest.
use anyhow::{Context, ensure};
use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::Path;
use zakura_pir_publisher::recovery_witness::{BlockHash, NodeHash};

const LEAF_BYTES: u64 = 32;
const BLOCK_BYTES: usize = 44;

/// A block whose notes are all in the store.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StoredBlock {
    pub height: u32,
    pub hash: BlockHash,
    /// The number of notes in the tree after this block.
    pub notes: u64,
}

impl StoredBlock {
    fn encode(&self) -> [u8; BLOCK_BYTES] {
        let mut bytes = [0; BLOCK_BYTES];
        bytes[..4].copy_from_slice(&self.height.to_le_bytes());
        bytes[4..36].copy_from_slice(&self.hash);
        bytes[36..].copy_from_slice(&self.notes.to_le_bytes());
        bytes
    }

    fn decode(bytes: &[u8; BLOCK_BYTES]) -> Self {
        Self {
            height: u32::from_le_bytes(bytes[..4].try_into().expect("4 bytes")),
            hash: bytes[4..36].try_into().expect("32 bytes"),
            notes: u64::from_le_bytes(bytes[36..].try_into().expect("8 bytes")),
        }
    }
}

/// The two files, open for this process alone.
pub struct Store {
    leaves: File,
    blocks: File,
    first_height: u32,
    index: Vec<StoredBlock>,
}

impl Store {
    /// Opens the files in `directory`, or creates them, and returns every stored leaf hash.
    ///
    /// Anything after the last whole block is cut off. A store that starts at another height
    /// than `first_height` is refused.
    pub fn open(directory: &Path, first_height: u32) -> anyhow::Result<(Self, Vec<NodeHash>)> {
        std::fs::create_dir_all(directory)
            .with_context(|| format!("cannot create {}", directory.display()))?;
        let open = |name: &str| {
            let path = directory.join(name);
            OpenOptions::new()
                .read(true)
                .write(true)
                .create(true)
                .truncate(false)
                .open(&path)
                .with_context(|| format!("cannot open {}", path.display()))
        };
        let (mut leaves, mut blocks) = (open("leaves.bin")?, open("blocks.bin")?);
        blocks
            .try_lock()
            .context("another process uses this data directory")?;

        let mut leaf_bytes = Vec::new();
        leaves.read_to_end(&mut leaf_bytes)?;
        let mut leaf_hashes = leaf_bytes.as_chunks::<32>().0.to_vec();
        let mut block_bytes = Vec::new();
        blocks.read_to_end(&mut block_bytes)?;

        let mut index: Vec<StoredBlock> = Vec::new();
        for bytes in block_bytes.as_chunks::<BLOCK_BYTES>().0 {
            let block = StoredBlock::decode(bytes);
            let (height, notes) = match index.last() {
                Some(last) => (last.height + 1, last.notes),
                None => (block.height, 0),
            };
            if block.height != height
                || block.notes < notes
                || block.notes > leaf_hashes.len() as u64
            {
                break;
            }
            index.push(block);
        }
        if let Some(first) = index.first() {
            ensure!(
                first.height == first_height,
                "the data directory starts at block {}, not {first_height}",
                first.height
            );
        }

        let mut store = Self {
            leaves,
            blocks,
            first_height,
            index,
        };
        store.cut_files()?;
        leaf_hashes.truncate(store.notes() as usize);
        Ok((store, leaf_hashes))
    }

    /// The last stored block.
    pub fn last(&self) -> Option<&StoredBlock> {
        self.index.last()
    }

    /// The stored block at `height`.
    pub fn block(&self, height: u32) -> Option<&StoredBlock> {
        self.index
            .get(height.checked_sub(self.first_height)? as usize)
    }

    /// The height of the block to add next.
    pub fn next_height(&self) -> u32 {
        self.last()
            .map_or(self.first_height, |block| block.height + 1)
    }

    /// The number of stored notes.
    pub fn notes(&self) -> u64 {
        self.last().map_or(0, |block| block.notes)
    }

    /// Adds `blocks`, which follow the last stored one, with the `leaf_hashes` of all their
    /// notes. Both are on disk when this returns.
    pub fn append(
        &mut self,
        blocks: &[StoredBlock],
        leaf_hashes: &[NodeHash],
    ) -> anyhow::Result<()> {
        let Some(last) = blocks.last() else {
            return Ok(());
        };
        ensure!(
            blocks[0].height == self.next_height()
                && last.notes == self.notes() + leaf_hashes.len() as u64,
            "the blocks do not continue the stored ones"
        );
        self.leaves
            .seek(SeekFrom::Start(self.notes() * LEAF_BYTES))?;
        self.leaves.write_all(leaf_hashes.as_flattened())?;
        self.leaves.sync_data()?;
        let encoded: Vec<_> = blocks.iter().map(StoredBlock::encode).collect();
        self.blocks.seek(SeekFrom::Start(self.blocks_len()))?;
        self.blocks.write_all(encoded.as_flattened())?;
        self.blocks.sync_data()?;
        self.index.extend(blocks);
        Ok(())
    }

    /// Removes every block from `height` on, with its notes.
    pub fn cut_from(&mut self, height: u32) -> anyhow::Result<()> {
        self.index
            .truncate(height.saturating_sub(self.first_height) as usize);
        self.cut_files()
    }

    /// Cuts both files to the indexed blocks, the block list first: leaves without a block are
    /// cut off at the next start, but a block without its leaves would be one too many.
    fn cut_files(&mut self) -> anyhow::Result<()> {
        self.blocks.set_len(self.blocks_len())?;
        self.blocks.sync_data()?;
        self.leaves.set_len(self.notes() * LEAF_BYTES)?;
        self.leaves.sync_data()?;
        Ok(())
    }

    fn blocks_len(&self) -> u64 {
        (self.index.len() * BLOCK_BYTES) as u64
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const FIRST: u32 = 100;

    fn block(height: u32, notes: u64) -> StoredBlock {
        StoredBlock {
            height,
            hash: [height as u8; 32],
            notes,
        }
    }

    /// Three blocks with 2, 0 and 3 notes.
    fn filled(directory: &Path) -> Vec<StoredBlock> {
        let (mut store, leaves) = Store::open(directory, FIRST).unwrap();
        assert!(leaves.is_empty());
        let blocks = vec![block(100, 2), block(101, 2), block(102, 5)];
        store.append(&blocks[..2], &[[0; 32], [1; 32]]).unwrap();
        store
            .append(&blocks[2..], &[[2; 32], [3; 32], [4; 32]])
            .unwrap();
        blocks
    }

    fn reopened(directory: &Path) -> (Vec<StoredBlock>, Vec<NodeHash>) {
        let (store, leaves) = Store::open(directory, FIRST).unwrap();
        (store.index, leaves)
    }

    #[test]
    fn a_torn_end_is_cut_back_to_the_last_whole_block() {
        type Damage = fn(&Path);
        let cases: [(Damage, usize); 5] = [
            (|_| {}, 3),
            // Leaves without their block, and half of a block.
            (|dir| grow(&dir.join("leaves.bin"), 40), 3),
            (|dir| grow(&dir.join("blocks.bin"), 20), 3),
            // A block whose bytes never reached the disk.
            (|dir| grow(&dir.join("blocks.bin"), 44), 3),
            // A block that lost one byte of its leaves.
            (|dir| shrink(&dir.join("leaves.bin"), 1), 2),
        ];
        for (damage, kept) in cases {
            let directory = tempfile::tempdir().unwrap();
            let blocks = filled(directory.path());
            damage(directory.path());
            let (index, leaves) = reopened(directory.path());
            assert_eq!(index, blocks[..kept]);
            assert_eq!(leaves.len() as u64, blocks[kept - 1].notes);
            assert_eq!(leaves[1], [1; 32]);
            // The files themselves are cut, so the next block goes to the right place.
            let (mut store, _) = Store::open(directory.path(), FIRST).unwrap();
            let next = block(store.next_height(), store.notes() + 1);
            store.append(&[next], &[[9; 32]]).unwrap();
            drop(store);
            let (index, leaves) = reopened(directory.path());
            assert_eq!(index.last(), Some(&next));
            assert_eq!(leaves.last(), Some(&[9; 32]));
        }
    }

    fn grow(path: &Path, by: u64) {
        let file = OpenOptions::new().write(true).open(path).unwrap();
        file.set_len(file.metadata().unwrap().len() + by).unwrap();
    }

    fn shrink(path: &Path, by: u64) {
        let file = OpenOptions::new().write(true).open(path).unwrap();
        file.set_len(file.metadata().unwrap().len() - by).unwrap();
    }

    #[test]
    fn blocks_are_cut_with_their_notes() {
        let directory = tempfile::tempdir().unwrap();
        let blocks = filled(directory.path());
        let (mut store, _) = Store::open(directory.path(), FIRST).unwrap();
        store.cut_from(102).unwrap();
        assert_eq!((store.last(), store.notes()), (Some(&blocks[1]), 2));
        store.cut_from(FIRST).unwrap();
        assert_eq!((store.last(), store.next_height()), (None, FIRST));
        drop(store);
        assert_eq!(reopened(directory.path()), (vec![], vec![]));
    }

    #[test]
    fn a_wrong_start_a_gap_and_a_second_process_are_refused() {
        let directory = tempfile::tempdir().unwrap();
        filled(directory.path());
        assert!(Store::open(directory.path(), FIRST + 1).is_err());
        let (mut store, _) = Store::open(directory.path(), FIRST).unwrap();
        assert!(store.append(&[block(104, 5)], &[]).is_err());
        assert!(store.append(&[block(103, 6)], &[]).is_err());
        assert!(Store::open(directory.path(), FIRST).is_err());
    }
}
