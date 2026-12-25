//! Follows the node's chain: reads new blocks, leaves abandoned ones, and publishes a head for
//! the newest block together with its table.
use crate::served::{Served, ServedHead, ServedTable};
use crate::store::{Store, StoredBlock};
use anyhow::Context;
use futures_util::stream::{self, StreamExt};
use std::ops::RangeInclusive;
use std::sync::Arc;
use std::time::Duration;
use zakura_pir_publisher::recovery_witness::{BuiltTable, Leaf, NodeHash, NoteTree, TableRows};
use zakura_pir_query_server::recovery_witness::server::Server;
use zakura_server_chain::{NodeClient, NodeError};

/// Blocks read from the node at once, and written to disk together.
const READ_AHEAD: u32 = 16;

/// Why a pass over the chain ended early.
#[derive(Debug, thiserror::Error)]
enum Failure {
    /// The node did not answer, or its answers do not fit together, as during a reorg. The
    /// next pass tries again.
    #[error(transparent)]
    Node(#[from] NodeError),
    /// The service itself cannot go on.
    #[error(transparent)]
    Fatal(#[from] anyhow::Error),
}

/// The table of the tree's present full groups.
struct Table {
    /// Which heads it fits, by the library's own check.
    built: BuiltTable,
    server: Arc<Server>,
}

pub struct Follower {
    node: NodeClient,
    store: Store,
    /// Holds the same notes as `store`.
    tree: NoteTree,
    table: Option<Table>,
    served: Arc<Served>,
}

impl Follower {
    /// Continues from `store` and its `leaf_hashes`, with an empty `tree`.
    pub fn new(
        node: NodeClient,
        store: Store,
        leaf_hashes: &[NodeHash],
        mut tree: NoteTree,
        served: Arc<Served>,
    ) -> anyhow::Result<Self> {
        tree.append(0, leaf_hashes)?;
        Ok(Self {
            node,
            store,
            tree,
            table: None,
            served,
        })
    }

    /// Follows the chain of the network with the block `genesis`, looking for new blocks every
    /// `poll`. Returns only if the service cannot go on.
    pub async fn run(mut self, genesis: [u8; 32], poll: Duration) -> anyhow::Error {
        let mut checked = false;
        loop {
            match self.pass(genesis, &mut checked).await {
                Ok(true) => {}
                Ok(false) => continue,
                Err(Failure::Node(NodeError::OtherNetwork)) => {
                    return NodeError::OtherNetwork.into();
                }
                Err(Failure::Node(error)) => {
                    tracing::warn!(%error, next = self.store.next_height(), "cannot follow the node");
                }
                Err(Failure::Fatal(error)) => return error,
            }
            tokio::time::sleep(poll).await;
        }
    }

    /// Goes one step towards the node's newest block. Returns whether it got there and the
    /// head of that block is served.
    async fn pass(&mut self, genesis: [u8; 32], checked: &mut bool) -> Result<bool, Failure> {
        if !*checked {
            self.node.check_network(genesis).await?;
            *checked = true;
        }
        let tip = u32::try_from(self.node.tip_height().await?)
            .map_err(|_| NodeError::Block("the node's height is out of range".into()))?;
        self.leave_old_branch(tip).await?;
        let next = self.store.next_height();
        if next <= tip {
            self.add_blocks(next..=tip.min(next.saturating_add(READ_AHEAD - 1)))
                .await?;
        }
        if self.store.next_height() <= tip {
            return Ok(false);
        }
        self.publish().await?;
        Ok(true)
    }

    /// Cuts the stored blocks back to the last one that is still on the node's chain.
    ///
    /// A node that is behind, but on the same chain, changes nothing.
    async fn leave_old_branch(&mut self, tip: u32) -> Result<(), Failure> {
        let Some(last) = self.store.last().copied() else {
            return Ok(());
        };
        let newest = last.height.min(tip);
        let mut height = newest;
        while let Some(block) = self.store.block(height) {
            if self.node.block_hash(height.into()).await? == block.hash {
                break;
            }
            height -= 1;
        }
        if height == newest {
            return Ok(());
        }
        let full_groups = self.tree.tree().full_groups();
        self.store.cut_from(height + 1)?;
        self.tree
            .truncate(self.store.notes())
            .context("cannot cut the tree")?;
        tracing::info!(from = last.height, to = height, "reorg");
        let left = self.tree.tree().full_groups();
        if left != full_groups {
            self.table = None;
            self.served.withdraw(left);
        }
        Ok(())
    }

    /// Reads the blocks at `heights` and adds them. Each has to follow the one before, and to
    /// give the number of notes the node's own tree has.
    async fn add_blocks(&mut self, heights: RangeInclusive<u32>) -> Result<(), Failure> {
        let node = &self.node;
        let read: Vec<_> = stream::iter(heights)
            .map(|height| node.note_block(height))
            .buffered(READ_AHEAD as usize)
            .collect()
            .await;
        let first_position = self.store.notes();
        let mut previous = self.store.last().copied();
        let (mut blocks, mut leaf_hashes) = (Vec::new(), Vec::new());
        let mut result = Ok(());
        for answer in read {
            let (block, size) = match answer {
                Ok(answer) => answer,
                Err(error) => {
                    result = Err(error.into());
                    break;
                }
            };
            let start = first_position + leaf_hashes.len() as u64;
            if previous.is_some_and(|previous| previous.hash != block.parent)
                || start + block.actions.len() as u64 != size
            {
                result = Err(NodeError::Block(format!(
                    "block {} does not continue the stored chain and its {start} notes",
                    block.height
                ))
                .into());
                break;
            }
            for (position, action) in (start..).zip(&block.actions) {
                let position = u32::try_from(position).context("the note tree is full")?;
                leaf_hashes.push(Leaf::ironwood(&action.cmx, &action.nullifier).hash(position));
            }
            let stored = StoredBlock {
                height: block.height,
                hash: block.hash,
                notes: size,
            };
            blocks.push(stored);
            previous = Some(stored);
        }
        // Keep the blocks before a bad one: the next pass checks them against the node again.
        self.store.append(&blocks, &leaf_hashes)?;
        self.tree
            .append(first_position, &leaf_hashes)
            .context("cannot add notes to the tree")?;
        result
    }

    /// Serves the head of the last stored block. If its full groups have no table yet, that is
    /// built first, while the previous head and table stay in service.
    async fn publish(&mut self) -> Result<(), Failure> {
        let Some(last) = self.store.last().copied() else {
            return Ok(());
        };
        if self
            .served
            .head()
            .is_some_and(|head| head.block_hash == last.hash)
        {
            return Ok(());
        }
        let groups = self.tree.tree().full_groups();
        let covered = self
            .table
            .as_ref()
            .map_or(0, |table| table.built.table().manifest.groups);
        if covered != groups {
            // The old one is still in `served`, for the head that is.
            self.table = None;
            if let Some(rows) = self.tree.rows() {
                let table = tokio::task::spawn_blocking(move || build(rows))
                    .await
                    .context("building the table failed")??;
                tracing::info!(groups, height = last.height, "built a table");
                self.table = Some(table);
            }
        }
        let table = self.table.as_ref();
        let head = self
            .tree
            .head(table.map(|table| &table.built), last.height, last.hash)
            .context("cannot make the head")?;
        let bytes = head
            .encode(self.tree.network())
            .context("cannot encode the head")?;
        self.served.publish(
            ServedHead {
                bytes: bytes.into(),
                height: last.height,
                block_hash: last.hash,
                notes: last.notes,
            },
            table.map(|table| ServedTable {
                id: table.built.id(),
                groups,
                server: table.server.clone(),
            }),
        );
        Ok(())
    }
}

/// Builds the table and prepares it for queries, which takes seconds.
fn build(rows: TableRows) -> anyhow::Result<Table> {
    let built = rows.build()?;
    let server = Server::new(built.table().clone())?;
    anyhow::ensure!(
        server.id() == built.id(),
        "the query server derived another table ID"
    );
    Ok(Table {
        built,
        server: Arc::new(server),
    })
}
