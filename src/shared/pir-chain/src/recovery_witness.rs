//! The recovery witness service's chain reads: what each block adds to the note tree of one
//! pool, in position order.
use crate::chain::Block;
use crate::{Network, NodeError};

/// A pool whose notes have a recovery tree.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NotePool {
    Sapling,
    Orchard,
    Ironwood,
}

impl NotePool {
    /// The first height whose block can add a note to this pool.
    pub fn first_height(self, network: Network) -> u32 {
        use zcash_protocol::consensus::{NetworkUpgrade, Parameters};
        let upgrade = match self {
            Self::Sapling => NetworkUpgrade::Sapling,
            Self::Orchard => NetworkUpgrade::Nu5,
            Self::Ironwood => return network.ironwood_activation(),
        };
        network
            .consensus()
            .activation_height(upgrade)
            .expect("Sapling and Orchard are active on every supported network")
            .into()
    }
}

/// One Ironwood Action or JoinSplit pair in block order.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct NoteAction {
    /// The commitment of the note the output creates.
    pub cmx: [u8; 32],
    /// The nullifier the corresponding input reveals.
    pub nullifier: [u8; 32],
}

/// What the tree of its pool commits to for one note.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Note {
    Sapling {
        cmu: [u8; 32],
        ephemeral_key: [u8; 32],
        /// The first 52 bytes of the note ciphertext.
        ciphertext: [u8; 52],
    },
    Orchard {
        cmx: [u8; 32],
        /// The nullifier the same Action reveals.
        rho: [u8; 32],
        ephemeral_key: [u8; 32],
        /// The first 52 bytes of the note ciphertext.
        ciphertext: [u8; 52],
    },
    Ironwood(NoteAction),
}

impl Note {
    /// The contents of the note's leaf: every part above, in order.
    pub fn leaf_bytes(&self) -> Vec<u8> {
        match self {
            Self::Sapling {
                cmu,
                ephemeral_key,
                ciphertext,
            } => [&cmu[..], ephemeral_key, ciphertext].concat(),
            Self::Orchard {
                cmx,
                rho,
                ephemeral_key,
                ciphertext,
            } => [&cmx[..], rho, ephemeral_key, ciphertext].concat(),
            Self::Ironwood(action) => [action.cmx, action.nullifier].concat(),
        }
    }
}

/// A block and every note it adds to one pool, coinbase included. Hashes use protocol byte
/// order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NoteBlock {
    pub height: u32,
    pub hash: [u8; 32],
    pub parent: [u8; 32],
    pub notes: Vec<Note>,
}

/// The notes of `pool` in the serialized block `raw`, which has to be the block at `height`.
pub fn read_block(raw: &[u8], height: u32, pool: NotePool) -> Result<NoteBlock, NodeError> {
    let mut notes = Vec::new();
    let block =
        Block::from_exact_bytes(raw).map_err(|error| NodeError::Block(error.to_string()))?;
    for tx in &block.transactions {
        match pool {
            NotePool::Sapling => {
                notes.extend(tx.sapling_outputs().iter().map(|output| Note::Sapling {
                    cmu: output.cmu,
                    ephemeral_key: output.ephemeral_key,
                    ciphertext: output.compact_ciphertext,
                }))
            }
            NotePool::Orchard => notes.extend(tx.orchard_actions().map(|action| {
                Note::Orchard {
                    cmx: action.cm_x,
                    rho: action.nullifier,
                    ephemeral_key: action.ephemeral_key,
                    ciphertext: *action
                        .enc_ciphertext
                        .first_chunk()
                        .expect("a note ciphertext is longer than its compact part"),
                }
            })),
            NotePool::Ironwood => {
                notes.extend(tx.ironwood_actions().map(|action| {
                    Note::Ironwood(NoteAction {
                        cmx: action.cm_x,
                        nullifier: action.nullifier,
                    })
                }));
                notes.extend(tx.ironwood_joinsplit().map(|note| {
                    Note::Ironwood(NoteAction {
                        cmx: note.cm_x,
                        nullifier: note.nullifier,
                    })
                }));
            }
        }
    }
    if block.coinbase_height().map(|h| h.0) != Some(height) {
        return Err(NodeError::Block("note block height mismatch".into()));
    }
    Ok(NoteBlock {
        height,
        hash: block.hash().0,
        parent: block.header.previous_block_hash.0,
        notes,
    })
}

/// The node reads, for hosts with the `rpc` client.
#[cfg(feature = "rpc")]
mod rpc {
    use super::*;
    use crate::NodeClient;
    use serde::Deserialize;
    use serde_json::json;

    /// The tree sizes from a verbose `getblock` response. The node leaves out an empty tree.
    #[derive(Deserialize)]
    struct VerboseBlock {
        trees: Trees,
    }

    #[derive(Deserialize)]
    struct Trees {
        sapling: Option<Tree>,
        orchard: Option<Tree>,
        ironwood: Option<Tree>,
    }

    #[derive(Deserialize)]
    struct Tree {
        size: u64,
    }

    impl NodeClient {
        /// The block at `height`, and the number of notes the node's tree of `pool` holds after
        /// it. The size is read by the block's own hash, so a reorg between the two calls cannot
        /// mix two blocks.
        ///
        /// Without an Ironwood size, Ironwood is not active yet, which is
        /// [`NodeError::MissingTreeSize`]. Without a Sapling or Orchard size, that tree is empty.
        pub async fn note_block(
            &self,
            height: u32,
            pool: NotePool,
        ) -> Result<(NoteBlock, u64), NodeError> {
            let block = read_block(&self.raw_block(height.to_string()).await?, height, pool)?;
            let VerboseBlock { trees } = self
                .call("getblock", json!([crate::hash::display(&block.hash), 1]))
                .await?;
            let size = match pool {
                NotePool::Sapling => trees.sapling.map_or(0, |tree| tree.size),
                NotePool::Orchard => trees.orchard.map_or(0, |tree| tree.size),
                NotePool::Ironwood => {
                    trees
                        .ironwood
                        .ok_or(NodeError::MissingTreeSize(u64::from(height)))?
                        .size
                }
            };
            Ok((block, size))
        }
    }
}
