//! The receiver directory's chain reads: Ironwood blocks checked against their
//! headers and the node's tree sizes, the note position of every Action and JoinSplit
//! output, and the payments recoverable with the zero outgoing viewing key.
use crate::NodeError;
use crate::chain::{Block, IronwoodJoinSplitNote};
use orchard::{
    keys::OutgoingViewingKey,
    note::{ExtractedNoteCommitment, Nullifier, Rho},
    note_encryption::JoinSplitOutput,
};
use zakura_pir_protocol::receiver::crypto::recovery::Action;

/// Bounds retained block memory and the amount of work before an anchor check.
pub const MAX_RECEIVER_BATCH_BLOCKS: u32 = 64;
/// Bounds concurrent load on the canonical RPC.
pub const MAX_RECEIVER_CONCURRENCY: u32 = 16;

/// A block's height and hash (protocol byte order), with the Ironwood note position
/// after it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Checkpoint {
    pub height: u32,
    pub hash: [u8; 32],
    pub position: u64,
}

/// A payment's compact context and location, using the library-owned wire record.
/// All hashes use protocol byte order. Recovery authenticates the receiver before
/// the adapter returns this record; parsing wire bytes alone does not.
pub use zakura_pir_protocol::receiver::wire::Payment;

/// One block's Ironwood Actions and JoinSplit outputs: every commitment in position order,
/// the count from coinbase transactions, whose recipients the directory excludes although
/// their Actions take positions, and each recovered payment with its 43-byte receiver.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReceiverBlock {
    pub height: u32,
    pub hash: [u8; 32],
    pub parent: [u8; 32],
    pub start_position: u64,
    pub end_position: u64,
    pub coinbase_actions: u64,
    pub payments: Vec<([u8; 43], Payment)>,
    pub commitments: Vec<[u8; 32]>,
    /// Whether any of its transactions has Ironwood JoinSplit outputs.
    pub joinsplits: bool,
}

/// The node reads, for hosts with the `rpc` client.
#[cfg(feature = "rpc")]
mod rpc {
    use super::*;
    use crate::{Network, NodeClient};
    use serde::Deserialize;
    use serde_json::json;

    /// The tree sizes from a verbose `getblock` response.
    #[derive(Deserialize)]
    struct VerboseBlock {
        trees: BlockTrees,
    }

    /// The note commitment tree sizes after a block.
    #[derive(Deserialize)]
    struct BlockTrees {
        ironwood: Option<TreeSize>,
    }

    /// One note commitment tree's size.
    #[derive(Deserialize)]
    struct TreeSize {
        size: u64,
    }

    impl NodeClient {
        /// The block at `height` and the Ironwood tree size after it, read by that block's
        /// hash so a height reorg cannot mix two block versions. Before `network`'s Ironwood
        /// activation the size is zero.
        pub async fn receiver_boundary(
            &self,
            network: Network,
            height: u32,
        ) -> Result<Checkpoint, NodeError> {
            let displayed = self.block_hash_display(u64::from(height)).await?;
            let hash = crate::hash::parse_display(&displayed)?;
            let position = if height < network.ironwood_activation() {
                0
            } else {
                let result: VerboseBlock = self.call("getblock", json!([displayed, 1])).await?;
                result
                    .trees
                    .ironwood
                    .ok_or(NodeError::MissingTreeSize(u64::from(height)))?
                    .size
            };
            if self.block_hash_display(u64::from(height)).await? != displayed {
                return Err(NodeError::Block(
                    "chain changed while reading boundary".into(),
                ));
            }
            Ok(Checkpoint {
                height,
                hash,
                position,
            })
        }

        /// The root of completed Ironwood subtree `index`, the 2^16 leaves from position
        /// `index << 16`, and the height of the block completing it, from
        /// `z_getsubtreesbyindex`; `None` while it is incomplete. The node does not
        /// reverse subtree roots, so the root is in the encoding a witness payload uses.
        /// An answer for another pool or index, or a root that is not a canonical field
        /// element, is refused.
        pub async fn ironwood_subtree(
            &self,
            index: u16,
        ) -> Result<Option<([u8; 32], u32)>, NodeError> {
            #[derive(Deserialize)]
            struct Subtrees {
                pool: String,
                start_index: u16,
                subtrees: Vec<Subtree>,
            }
            #[derive(Deserialize)]
            struct Subtree {
                root: String,
                end_height: u32,
            }
            let answer: Subtrees = self
                .call("z_getsubtreesbyindex", json!(["ironwood", index, 1]))
                .await?;
            if answer.pool != "ironwood" || answer.start_index != index || answer.subtrees.len() > 1
            {
                return Err(NodeError::Block(
                    "subtrees are for another pool or index".into(),
                ));
            }
            let Some(subtree) = answer.subtrees.into_iter().next() else {
                return Ok(None);
            };
            let root: [u8; 32] = hex::decode(subtree.root)?
                .try_into()
                .map_err(|_| NodeError::Block("Ironwood subtree root is not 32 bytes".into()))?;
            if !bool::from(orchard::Anchor::from_bytes(root).is_some()) {
                return Err(NodeError::Block(
                    "non-canonical Ironwood subtree root".into(),
                ));
            }
            Ok(Some((root, subtree.end_height)))
        }

        /// The time in the header of the block `hash` (protocol byte order), in Unix
        /// seconds.
        pub async fn block_time(&self, hash: [u8; 32]) -> Result<i64, NodeError> {
            #[derive(Deserialize)]
            struct Header {
                time: i64,
            }
            let displayed = crate::hash::display(&hash);
            let header: Header = self
                .call("getblockheader", json!([displayed, true]))
                .await?;
            Ok(header.time)
        }

        /// The `count` blocks of `network` after `previous`, fetched at most `concurrency` at a time,
        /// then checked as one chain before any is returned: each extends the last, its
        /// transactions match its header, and the node's tree size at the terminal block,
        /// read by its hash, equals `previous`'s position plus every Action in the batch.
        /// The caller must append every returned block in order from `previous`.
        pub async fn receiver_batch(
            &self,
            network: Network,
            previous: &Checkpoint,
            count: u32,
            concurrency: u32,
        ) -> Result<Vec<ReceiverBlock>, NodeError> {
            if count == 0
                || count > MAX_RECEIVER_BATCH_BLOCKS
                || concurrency == 0
                || concurrency > MAX_RECEIVER_CONCURRENCY
            {
                return Err(NodeError::Block("invalid receiver batch limits".into()));
            }
            let end = previous
                .height
                .checked_add(count)
                .ok_or_else(|| NodeError::Block("receiver height overflow".into()))?;
            let mut pending = tokio::task::JoinSet::new();
            let mut next = u64::from(previous.height) + 1;
            let mut blocks = Vec::with_capacity(count as usize);
            while next <= u64::from(end) || !pending.is_empty() {
                while next <= u64::from(end) && pending.len() < concurrency as usize {
                    let rpc = self.clone();
                    let height = next as u32;
                    pending
                        .spawn(async move { rpc.decoded_block(height).await.map(|b| (height, b)) });
                    next += 1;
                }
                let result = pending
                    .join_next()
                    .await
                    .expect("nonempty receiver fetch set");
                blocks.push(result.map_err(|e| NodeError::Block(e.to_string()))??);
            }
            blocks.sort_by_key(|(height, _)| *height);
            let mut parent = previous.hash;
            let mut position = previous.position;
            let mut positions = Vec::with_capacity(blocks.len());
            for (height, block) in &blocks {
                if block.coinbase_height().map(|h| h.0) != Some(*height)
                    || block.header.previous_block_hash.0 != parent
                {
                    return Err(NodeError::Block(
                        "receiver batch does not extend saved chain".into(),
                    ));
                }
                // Block::zcash_deserialize already verified header.merkle_root.
                // Count every Action, including coinbase and outputs that cannot be recovered.
                position = position
                    .checked_add(action_count(block))
                    .ok_or_else(|| NodeError::Block("receiver position overflow".into()))?;
                positions.push(position);
                parent = block.hash().0;
            }
            // Linked headers bind every downloaded block to this canonical terminal hash.
            // Check tree size once per batch, rather than downloading verbose transactions per block.
            let anchor = self.receiver_boundary(network, end).await?;
            if anchor.hash != parent || anchor.position != position {
                return Err(NodeError::Block(
                    "receiver batch anchor or tree size mismatch".into(),
                ));
            }
            blocks
                .into_iter()
                .zip(positions)
                .map(|((height, block), position)| extract(&block, height, position))
                .collect()
        }

        /// The block at `height`, decoded from the node's raw `getblock` bytes.
        async fn decoded_block(&self, height: u32) -> Result<Block, NodeError> {
            let bytes = self.raw_block(height.to_string()).await?;
            decode_block(&bytes)
        }
    }
}

/// A block from its exact serialized bytes, refusing trailing bytes.
fn decode_block(bytes: &[u8]) -> Result<Block, NodeError> {
    let mut input = bytes;
    let block =
        Block::zcash_deserialize(&mut input).map_err(|e| NodeError::Block(e.to_string()))?;
    if !input.is_empty() {
        return Err(NodeError::Block("trailing receiver block bytes".into()));
    }
    Ok(block)
}

/// The receiver payments in the serialized block `raw` at `height`, after which the
/// Ironwood tree holds `end_position` commitments. Coinbase recipients are excluded
/// while their Actions keep their positions.
pub fn extract_block(
    raw: &[u8],
    height: u32,
    end_position: u64,
) -> Result<ReceiverBlock, NodeError> {
    extract(&decode_block(raw)?, height, end_position)
}

/// The receiver that the JoinSplit output `pair` pays, when it was sent with the zero
/// outgoing viewing key. A zero-value output only fills its JoinSplit, so it gives `None`.
/// A noncanonical nullifier or commitment is an error.
fn recover_joinsplit(pair: &IronwoodJoinSplitNote) -> Result<Option<[u8; 43]>, NodeError> {
    let malformed = || NodeError::Block("malformed Ironwood JoinSplit output".into());
    let nullifier: Nullifier =
        Option::from(Nullifier::from_bytes(&pair.nullifier)).ok_or_else(malformed)?;
    let cmx =
        Option::from(ExtractedNoteCommitment::from_bytes(&pair.cm_x)).ok_or_else(malformed)?;
    let output = JoinSplitOutput::from_parts(
        cmx,
        pair.ephemeral_key.into(),
        pair.enc_ciphertext,
        pair.out_ciphertext,
    );
    Ok(output
        .recover(
            &OutgoingViewingKey::from([0; 32]),
            Rho::from_nf_old(nullifier),
        )
        .filter(|(note, _, _)| note.value().inner() != 0)
        .map(|(_, address, _)| address.to_raw_address_bytes()))
}

/// Exclude coinbase recipients while preserving their contribution to global positions.
fn extract(block: &Block, height: u32, end_position: u64) -> Result<ReceiverBlock, NodeError> {
    if block.coinbase_height().map(|h| h.0) != Some(height) {
        return Err(NodeError::Block("receiver block height mismatch".into()));
    }
    let actions = action_count(block);
    let start_position = end_position
        .checked_sub(actions)
        .ok_or_else(|| NodeError::Block("receiver tree size underflow".into()))?;
    let block_hash = block.hash().0;
    let mut indexed = ReceiverBlock {
        height,
        hash: block_hash,
        parent: block.header.previous_block_hash.0,
        start_position,
        end_position,
        coinbase_actions: 0,
        payments: Vec::new(),
        commitments: Vec::new(),
        joinsplits: false,
    };
    let mut position = start_position;
    for (tx_index, tx) in block.transactions.iter().enumerate() {
        let coinbase = tx.is_coinbase();
        let txid = tx.hash().0;
        let payment = |action_index: usize,
                       position,
                       action_nullifier,
                       cmx,
                       ephemeral_key,
                       enc_ciphertext: &[u8; 580]| {
            Ok::<_, NodeError>(Payment {
                height,
                block_hash,
                txid,
                tx_index: u32::try_from(tx_index).map_err(|e| NodeError::Block(e.to_string()))?,
                action_index: u32::try_from(action_index)
                    .map_err(|e| NodeError::Block(e.to_string()))?,
                position,
                action_nullifier,
                cmx,
                ephemeral_key,
                ciphertext_prefix: enc_ciphertext[..52]
                    .try_into()
                    .expect("fixed ciphertext prefix"),
            })
        };
        for (action_index, a) in tx.ironwood_actions().enumerate() {
            indexed.commitments.push(a.cm_x);
            if coinbase {
                indexed.coinbase_actions += 1;
            } else {
                let action = Action {
                    cv: a.cv,
                    nullifier: a.nullifier,
                    cmx: a.cm_x,
                    ephemeral_key: a.ephemeral_key,
                    enc_ciphertext: a.enc_ciphertext,
                    out_ciphertext: a.out_ciphertext,
                };
                if let Some(receiver) = action
                    .recover_receiver()
                    .map_err(|e| NodeError::Block(e.to_string()))?
                {
                    let payment = payment(
                        action_index,
                        position,
                        a.nullifier,
                        a.cm_x,
                        a.ephemeral_key,
                        &a.enc_ciphertext,
                    )?;
                    indexed.payments.push((*receiver.as_bytes(), payment));
                }
            }
            position += 1;
        }
        // Outputs are numbered across all of the transaction's JoinSplits, and each takes
        // a position whether or not it is recovered. A coinbase has none.
        for (action_index, pair) in tx.ironwood_joinsplit().enumerate() {
            indexed.joinsplits = true;
            indexed.commitments.push(pair.cm_x);
            if let Some(receiver) = recover_joinsplit(pair)? {
                let payment = payment(
                    action_index,
                    position,
                    pair.nullifier,
                    pair.cm_x,
                    pair.ephemeral_key,
                    &pair.enc_ciphertext,
                )?;
                indexed.payments.push((receiver, payment));
            }
            position += 1;
        }
    }
    Ok(indexed)
}

/// The number of Ironwood notes in `block`, including JoinSplit pairs.
fn action_count(block: &Block) -> u64 {
    block
        .transactions
        .iter()
        .map(|t| t.ironwood_note_count() as u64)
        .sum()
}

#[cfg(test)]
mod tests {
    use crate::Network;

    #[test]
    fn ironwood_activates_where_enhance_expects() {
        assert_eq!(Network::Mainnet.ironwood_activation(), 3_428_143);
    }

    #[cfg(feature = "testing")]
    #[test]
    fn v7_coinbase_block_passes_receiver_height_check() {
        let cb = crate::testing::v7_coinbase(4_726_000, &[(10_000, &[0x51])], &[]);
        let (raw_hex, _) = crate::testing::block(&[cb], 0);
        let raw = hex::decode(raw_hex).unwrap();
        let extracted = super::extract_block(&raw, 4_726_000, 100).unwrap();
        assert_eq!(extracted.height, 4_726_000);
        assert_eq!(extracted.start_position, 100);
        assert_eq!(extracted.end_position, 100);
        assert!(super::extract_block(&raw, 4_726_001, 100).is_err());
    }

    /// JoinSplit pairs occupy Ironwood positions even when none is a zero-OVK payment.
    #[cfg(feature = "testing")]
    #[test]
    fn joinsplit_pairs_advance_receiver_positions() {
        let raw = joinsplit_block(
            4_726_000,
            include_bytes!("../tests/ironwood-key-switch.bin"),
        );
        let extracted = super::extract_block(&raw, 4_726_000, 102).unwrap();
        assert_eq!(extracted.start_position, 100);
        assert_eq!(extracted.end_position, 102);
        assert_eq!(extracted.commitments.len(), 2);
        assert!(extracted.payments.is_empty());
        assert!(extracted.joinsplits);
        let tx = include_bytes!("../tests/ironwood-key-switch.bin");
        assert_eq!(extracted.commitments[0], tx[374..406]);
        assert_eq!(extracted.commitments[1], tx[1098..1130]);
    }

    /// A zero-OVK payment in a transaction's second JoinSplit is recovered with the
    /// nullifier it is paired with there, and numbered across both JoinSplits. The zero-OVK
    /// padding before it is not a payment but keeps its position.
    #[cfg(feature = "testing")]
    #[test]
    fn a_zero_ovk_joinsplit_output_is_a_payment() {
        use orchard::{
            Note,
            keys::{Diversifier, FullViewingKey, OutgoingViewingKey, Scope, SpendingKey},
            note::{NoteVersion, RandomSeed, Rho},
            note_encryption::JoinSplitOutput,
            value::NoteValue,
        };
        let mut tx = include_bytes!("../tests/mixed-payment.bin").to_vec();
        let pairs: Vec<_> = {
            let (view, _) =
                zcash_transaction_wire::TransactionView::parse_prefix_with_pq_shielded(&tx)
                    .unwrap();
            let bundle = view.v7().unwrap().ironwood_joinsplit().unwrap();
            let joinsplits = bundle.joinsplits.iter();
            joinsplits
                .flat_map(|js| js.outputs.iter().zip(js.nullifiers))
                .map(|(output, nullifier)| (*output.cmx, *nullifier))
                .collect()
        };
        assert_eq!(pairs.len(), 7);
        let key = FullViewingKey::from(&SpendingKey::from_bytes([7; 32]).unwrap());
        let to = key.address(Diversifier::from_bytes([1; 11]), Scope::External);
        let mut paid = None;
        for (index, value) in [(5, 0), (6, 50_000)] {
            let (old, nullifier) = pairs[index];
            let rho = Rho::from_bytes(&nullifier).unwrap();
            let seed = RandomSeed::from_bytes([3; 32], &rho).unwrap();
            let value = NoteValue::from_raw(value);
            let note = Note::from_parts(to, value, rho, seed, NoteVersion::V3).unwrap();
            let ovk = OutgoingViewingKey::from([0; 32]);
            let output = JoinSplitOutput::rebuild(&ovk, note, [0; 512]).unwrap();
            let at = tx.windows(32).position(|w| w == old).unwrap();
            let bytes = [
                &output.cmx().to_bytes()[..],
                &output.ephemeral_key().0,
                output.enc_ciphertext(),
                output.out_ciphertext(),
            ]
            .concat();
            tx[at..at + bytes.len()].copy_from_slice(&bytes);
            paid = Some(output);
        }
        let paid = paid.unwrap();

        let raw = joinsplit_block(4_726_000, &tx);
        let extracted = super::extract_block(&raw, 4_726_000, 107).unwrap();
        assert_eq!(extracted.commitments.len(), 7);
        let [(receiver, payment)] = &extracted.payments[..] else {
            panic!("one payment, not {}", extracted.payments.len());
        };
        assert_eq!(*receiver, to.to_raw_address_bytes());
        assert_eq!((payment.tx_index, payment.action_index), (1, 6));
        assert_eq!(payment.position, 106);
        assert_eq!(payment.action_nullifier, pairs[6].1);
        assert_eq!(payment.cmx, extracted.commitments[6]);
        assert_eq!(payment.ephemeral_key, paid.ephemeral_key().0);
        assert_eq!(payment.ciphertext_prefix, paid.enc_ciphertext()[..52]);
    }

    #[cfg(feature = "testing")]
    fn joinsplit_block(height: u32, payment: &[u8]) -> Vec<u8> {
        use sha2::{Digest, Sha256};
        let cb = crate::testing::v7_coinbase(height, &[(10_000, &[0x51])], &[]);
        let (raw_hex, _) = crate::testing::block(&[cb], 0);
        let mut raw = hex::decode(raw_hex).unwrap();
        let count_at = match raw[140] {
            36 => 141 + 36,
            253 => 143 + 1344,
            other => panic!("unknown fixture header {other}"),
        };
        let (coinbase, rest) =
            zcash_transaction_wire::TransactionView::parse_prefix(&raw[count_at + 1..]).unwrap();
        assert!(rest.is_empty());
        let (joinsplit, rest) =
            zcash_transaction_wire::TransactionView::parse_prefix_with_pq_shielded(payment)
                .unwrap();
        assert!(rest.is_empty());
        let mut merkle = Sha256::new();
        merkle.update(coinbase.txid());
        merkle.update(joinsplit.txid());
        raw[36..68].copy_from_slice(&Sha256::digest(merkle.finalize()));
        assert_eq!(raw[count_at], 1);
        raw[count_at] = 2;
        raw.extend_from_slice(payment);
        raw
    }

    /// The node reads, against an HTTP node double.
    #[cfg(feature = "rpc")]
    mod node {
        use crate::NodeClient;
        use axum::{Json, Router, routing::post};
        use serde_json::{Value, json};

        /// A node that answers every call with `answer`. Returns a client.
        async fn answering_node(answer: Value) -> NodeClient {
            let url = crate::rpc::tests::serve(Router::new().route(
                "/",
                post(move |Json(_): Json<Value>| {
                    let answer = answer.clone();
                    async move { Json(json!({"result": answer, "error": null})) }
                }),
            ))
            .await;
            NodeClient::new(url, None).unwrap()
        }

        /// A completed subtree's root is the bytes the node gives, with its completing
        /// height; an empty list is an incomplete subtree, and an answer for another pool
        /// or index, or a noncanonical root, is refused.
        #[tokio::test]
        async fn ironwood_subtrees_are_read_as_the_node_encodes_them() {
            let root = zakura_chain::orchard::tree::NoteCommitmentTree::default()
                .root()
                .bytes_in_display_order();
            let read = |answer: Value| async move {
                answering_node(answer).await.ironwood_subtree(3).await
            };
            let answer = |pool: &str, index: u16, subtrees: Value| json!({"pool": pool, "start_index": index, "subtrees": subtrees});
            let one = |root: [u8; 32]| json!([{"root": hex::encode(root), "end_height": 9}]);
            assert_eq!(
                read(answer("ironwood", 3, one(root))).await.unwrap(),
                Some((root, 9))
            );
            assert_eq!(read(answer("ironwood", 3, json!([]))).await.unwrap(), None);
            for refused in [
                answer("orchard", 3, one(root)),
                answer("ironwood", 4, one(root)),
                answer("ironwood", 3, one([0xff; 32])),
            ] {
                assert!(read(refused).await.is_err());
            }
        }
    }
}
