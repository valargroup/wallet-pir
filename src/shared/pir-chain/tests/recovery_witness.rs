//! Every note a block adds to one pool, read through a node double.
use axum::{Json, Router, routing::post};
use serde_json::{Value, json};
use zakura_server_chain::{
    NodeClient, NodeError, hash,
    recovery_witness::{Note, NoteAction, NoteBlock, NotePool, read_block},
    testing::{
        recovery_witness::{note_block, orchard_ephemeral_key},
        serve,
    },
};

const HEIGHT: u32 = 3_428_143;

fn actions(count: u8) -> Vec<Note> {
    (0..count)
        .map(|i| {
            Note::Ironwood(NoteAction {
                cmx: [i % 0x40; 32],
                nullifier: [(i + 1) % 0x40; 32],
            })
        })
        .collect()
}

/// Notes that differ in every part their tree commits to.
fn notes(pool: NotePool, count: u8) -> Vec<Note> {
    let notes = (0..count).map(|i| match pool {
        NotePool::Sapling => Note::Sapling {
            cmu: [i % 0x40; 32],
            ephemeral_key: [i + 2; 32],
            ciphertext: [i + 3; 52],
        },
        NotePool::Orchard => Note::Orchard {
            cmx: [i % 0x40; 32],
            rho: [(i + 1) % 0x40; 32],
            ephemeral_key: orchard_ephemeral_key(),
            ciphertext: [i + 3; 52],
        },
        NotePool::Ironwood => actions(i + 1)[usize::from(i)],
    });
    notes.collect()
}

#[test]
fn every_note_is_read_in_order_for_its_own_pool_only() {
    use NotePool::{Ironwood, Orchard, Sapling};
    for pool in [Sapling, Orchard, Ironwood] {
        for count in [0, 1, 2, 200] {
            let notes = notes(pool, count);
            let (raw, hash) = note_block(HEIGHT, [7; 32], &notes);
            let expected = NoteBlock {
                height: HEIGHT,
                hash,
                parent: [7; 32],
                notes,
            };
            assert_eq!(read_block(&raw, HEIGHT, pool).unwrap(), expected);
            for other in [Sapling, Orchard, Ironwood] {
                if other != pool {
                    assert_eq!(read_block(&raw, HEIGHT, other).unwrap().notes, []);
                }
            }
            assert!(read_block(&raw, HEIGHT + 1, pool).is_err());
            assert!(read_block(&raw[..raw.len() - 1], HEIGHT, pool).is_err());
        }
    }
}

#[test]
fn each_pool_starts_at_its_own_activation() {
    use zakura_server_chain::Network::{Mainnet, Testnet};
    for (pool, mainnet, testnet) in [
        (NotePool::Sapling, 419_200, 280_000),
        (NotePool::Orchard, 1_687_104, 1_842_420),
        (NotePool::Ironwood, HEIGHT, Testnet.ironwood_activation()),
    ] {
        assert_eq!(pool.first_height(Mainnet), mainnet);
        assert_eq!(pool.first_height(Testnet), testnet);
    }
}

#[tokio::test]
async fn the_tree_size_is_read_for_the_same_block() {
    let (raw, hash) = note_block(HEIGHT, [7; 32], &actions(3));
    let raw = hex::encode(raw);
    let node = |trees: Value| {
        let raw = raw.clone();
        Router::new().route(
            "/",
            post(move |Json(request): Json<Value>| async move {
                let result = match (&request["method"], &request["params"]) {
                    (method, params) if method == "getblock" && params[1] == 0 => {
                        assert_eq!(params[0], HEIGHT.to_string());
                        json!(raw)
                    }
                    (method, params) if method == "getblock" && params[1] == 1 => {
                        assert_eq!(params[0], hash::display(&hash));
                        json!({"trees": trees})
                    }
                    other => panic!("unexpected {other:?}"),
                };
                Json(json!({"result": result, "error": null}))
            }),
        )
    };
    let read = async |trees: Value, pool: NotePool| {
        let (url, _task) = serve(node(trees)).await;
        NodeClient::new(url, None)
            .unwrap()
            .note_block(HEIGHT, pool)
            .await
    };
    let trees = json!({
        "sapling": {"size": 10}, "orchard": {"size": 11}, "ironwood": {"size": 12}
    });
    for (pool, notes, expected) in [
        (NotePool::Sapling, 0, 10),
        (NotePool::Orchard, 0, 11),
        (NotePool::Ironwood, 3, 12),
    ] {
        let (block, size) = read(trees.clone(), pool).await.unwrap();
        assert_eq!(
            (block.hash, block.notes.len(), size),
            (hash, notes, expected)
        );
    }

    // The node leaves out an empty tree, and the Ironwood tree before its activation.
    for pool in [NotePool::Sapling, NotePool::Orchard] {
        assert_eq!(read(json!({}), pool).await.unwrap().1, 0);
    }
    let missing = read(json!({}), NotePool::Ironwood).await;
    assert!(matches!(missing, Err(NodeError::MissingTreeSize(_))));
}

#[test]
fn ironwood_joinsplit_pairs_follow_coinbase_and_are_bound_to_the_header() {
    use sha2::{Digest, Sha256};
    for (tx, records) in [
        // Fixed offsets of each record's first nullifier and first commitment.
        (
            &include_bytes!("mixed-payment.bin")[..],
            &[(46, 118, 2), (1568, 1736, 5)][..],
        ),
        (
            &include_bytes!("ironwood-key-switch.bin")[..],
            &[(46, 374, 2)][..],
        ),
        (
            &include_bytes!("orchard-key-switch.bin")[..],
            &[(390, 718, 2), (2168, 2496, 2)][..],
        ),
        (&include_bytes!("sapling-withdrawal.bin")[..], &[][..]),
    ] {
        let mut expected = actions(1);
        let (mut raw, _) = note_block(HEIGHT, [7; 32], &expected);
        // The fixture has one transaction, so its Merkle root is the coinbase ID.
        let (payment, rest) =
            zcash_transaction_wire::TransactionView::parse_prefix_with_pq_shielded(tx).unwrap();
        assert!(rest.is_empty());
        let mut h = Sha256::new();
        h.update(&raw[36..68]);
        h.update(payment.txid());
        raw[36..68].copy_from_slice(&Sha256::digest(h.finalize()));
        let count = match raw[140] {
            36 => 141 + 36,
            253 => 143 + 1344,
            _ => panic!("unknown fixture header"),
        };
        assert_eq!(raw[count], 1);
        raw[count] = 2;
        raw.extend_from_slice(tx);
        for &(nf, cm, count) in records {
            for i in 0..count {
                let input = nf + i * 32;
                let output = cm + i * 724;
                expected.push(Note::Ironwood(NoteAction {
                    nullifier: tx[input..input + 32].try_into().unwrap(),
                    cmx: tx[output..output + 32].try_into().unwrap(),
                }));
            }
        }
        assert_eq!(
            read_block(&raw, HEIGHT, NotePool::Ironwood).unwrap().notes,
            expected
        );
        raw[36] ^= 1;
        assert!(read_block(&raw, HEIGHT, NotePool::Ironwood).is_err());
    }
}
