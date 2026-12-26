//! The recovery witness service's chain reads: what each Ironwood Action or JoinSplit pair adds to
//! the note tree, in position order.
use crate::NodeError;
use crate::chain::{Block, Transaction};
use zcash_transaction_wire::TransactionView;

/// One Ironwood Action or JoinSplit pair in block order.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct NoteAction {
    /// The commitment of the note the output creates.
    pub cmx: [u8; 32],
    /// The nullifier the corresponding input reveals.
    pub nullifier: [u8; 32],
}

/// A block and every Ironwood Action and JoinSplit pair in it, coinbase included. Hashes use protocol
/// byte order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NoteBlock {
    pub height: u32,
    pub hash: [u8; 32],
    pub parent: [u8; 32],
    pub actions: Vec<NoteAction>,
}

/// The Ironwood Actions and JoinSplit pairs of the serialized block `raw`, which has to be the block at
/// `height`.
pub fn read_block(raw: &[u8], height: u32) -> Result<NoteBlock, NodeError> {
    let mut actions = Vec::new();
    let mut remaining = raw;
    // Only this consumer understands pairs without ordinary value commitments.
    // Keep the same header, transaction count and Merkle checks as other products.
    let block = Block::read_with(&mut remaining, |reader| {
        let (view, rest) = TransactionView::parse_prefix_with_ironwood_joinsplit(reader)
            .map_err(std::io::Error::other)?;
        let tx = Transaction::from_view(&view)?;
        if let Some(bundle) = view.v7().and_then(|fields| fields.ironwood_joinsplit()) {
            actions.extend(bundle.pairs.iter().map(|pair| NoteAction {
                cmx: *pair.cmx,
                nullifier: *pair.nullifier,
            }));
        } else {
            actions.extend(tx.ironwood_actions().map(|action| NoteAction {
                cmx: action.cm_x,
                nullifier: action.nullifier,
            }));
        }
        *reader = rest;
        Ok(tx)
    })
    .map_err(|error| NodeError::Block(error.to_string()))?;
    if !remaining.is_empty() {
        return Err(NodeError::Block("trailing bytes after the block".into()));
    }
    if block.coinbase_height().map(|h| h.0) != Some(height) {
        return Err(NodeError::Block("note block height mismatch".into()));
    }
    Ok(NoteBlock {
        height,
        hash: block.hash().0,
        parent: block.header.previous_block_hash.0,
        actions,
    })
}

/// The node reads, for hosts with the `rpc` client.
#[cfg(feature = "rpc")]
mod rpc {
    use super::*;
    use crate::NodeClient;
    use serde::Deserialize;
    use serde_json::json;

    /// The Ironwood tree size from a verbose `getblock` response.
    #[derive(Deserialize)]
    struct VerboseBlock {
        trees: Trees,
    }

    #[derive(Deserialize)]
    struct Trees {
        ironwood: Option<Tree>,
    }

    #[derive(Deserialize)]
    struct Tree {
        size: u64,
    }

    impl NodeClient {
        /// The block at `height`, and the number of notes the node's Ironwood tree holds
        /// after it. The size is read by the block's own hash, so a reorg between the two
        /// calls cannot mix two blocks. Before Ironwood activates there is no size, which is
        /// [`NodeError::MissingTreeSize`].
        pub async fn note_block(&self, height: u32) -> Result<(NoteBlock, u64), NodeError> {
            let block = read_block(&self.raw_block(height.to_string()).await?, height)?;
            let verbose: VerboseBlock = self
                .call("getblock", json!([crate::hash::display(&block.hash), 1]))
                .await?;
            let tree = verbose
                .trees
                .ironwood
                .ok_or(NodeError::MissingTreeSize(u64::from(height)))?;
            Ok((block, tree.size))
        }
    }
}
