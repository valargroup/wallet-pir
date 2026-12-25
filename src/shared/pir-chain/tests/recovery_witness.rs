//! Every Ironwood Action of a block, read through a node double.
use axum::{Json, Router, routing::post};
use serde_json::{Value, json};
use zakura_server_chain::{
    NodeClient, NodeError, hash,
    recovery_witness::{NoteAction, NoteBlock, read_block},
    testing::{recovery_witness::note_block, serve},
};

const HEIGHT: u32 = 3_428_143;

fn actions(count: u8) -> Vec<NoteAction> {
    (0..count)
        .map(|i| NoteAction {
            cmx: [i % 0x40; 32],
            nullifier: [(i + 1) % 0x40; 32],
        })
        .collect()
}

#[test]
fn every_action_is_read_in_order_with_the_coinbase_first() {
    for count in [0, 1, 2, 200] {
        let actions = actions(count);
        let (raw, hash) = note_block(HEIGHT, [7; 32], &actions);
        let expected = NoteBlock {
            height: HEIGHT,
            hash,
            parent: [7; 32],
            actions,
        };
        assert_eq!(read_block(&raw, HEIGHT).unwrap(), expected);
        assert!(read_block(&raw, HEIGHT + 1).is_err());
        assert!(read_block(&raw[..raw.len() - 1], HEIGHT).is_err());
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
    let (url, _task) = serve(node(json!({"ironwood": {"size": 12}}))).await;
    let (block, size) = NodeClient::new(url, None)
        .unwrap()
        .note_block(HEIGHT)
        .await
        .unwrap();
    assert_eq!((block.hash, block.actions.len(), size), (hash, 3, 12));

    let (url, _task) = serve(node(json!({}))).await;
    let missing = NodeClient::new(url, None).unwrap().note_block(HEIGHT).await;
    assert!(matches!(missing, Err(NodeError::MissingTreeSize(_))));
}
