//! The service follows a node with made-up blocks. These tests run with every change, so only
//! one of them has the 256 notes that need a table.
mod support;

use recovery_witness_server::{Network, run};
use std::fs::OpenOptions;
use std::io::Write;
use std::net::TcpStream;
use support::{FIRST, World};
use tokio::net::TcpListener;
use zakura_pir_client::recovery_witness::{HEADER_BYTES, MAGIC, MAX_ROWS, query_bytes};

/// A restart reads only the blocks that are not stored whole. An unfinished request does not
/// delay the stop.
#[tokio::test(flavor = "multi_thread")]
async fn a_restart_continues_from_the_last_whole_block() {
    let mut world = World::new().await;
    for count in [100, 100, 30] {
        world.chain().push(count, 0);
    }
    let mut request = TcpStream::connect(world.origin.trim_start_matches("http://")).unwrap();
    request
        .write_all(
            b"POST /recovery-witness/v1/query HTTP/1.1\r\nHost: x\r\nContent-Length: 9\r\n\r\n",
        )
        .unwrap();
    let before = world.check_newest().await;
    let resize = |world: &World, name: &str, change: i64| {
        let path = world.data.path().join("Mainnet").join(name);
        let file = OpenOptions::new().write(true).open(path).unwrap();
        let len = file.metadata().unwrap().len();
        file.set_len(len.checked_add_signed(change).unwrap())
            .unwrap();
    };

    world.stop().await;
    world.chain().read.clear();
    world.start().await;
    assert_eq!(world.check_newest().await, before);
    assert!(world.chain().read.is_empty());

    // The last block was not written to its end.
    world.stop().await;
    resize(&world, "blocks.bin", -10);
    world.start().await;
    assert_eq!(world.check_newest().await, before);
    assert_eq!(world.chain().read, [FIRST + 2]);

    // Notes were written, but not their block. The node went on in the meantime.
    world.stop().await;
    resize(&world, "leaves.bin", 50);
    world.chain().push(20, 0);
    world.start().await;
    world.check_newest().await;
    assert_eq!(world.chain().read, [FIRST + 2, FIRST + 3]);
}

/// A block is added only if it follows the last one and gives as many notes as the node's own
/// tree has. Until the node has such a block, the head before it stays.
#[tokio::test(flavor = "multi_thread")]
async fn a_block_that_does_not_fit_is_not_added() {
    let world = World::new().await;
    world.chain().push(10, 0);
    let first = world.newest_head().await;

    {
        let mut chain = world.chain();
        chain.extra_notes = 1;
        chain.push(10, 0);
    }
    assert_eq!(world.head_without(FIRST + 1).await, first);
    world.chain().extra_notes = 0;
    let second = world.check_newest().await;

    world.chain().push_after([8; 32], 10, 0);
    assert_eq!(world.head_without(FIRST + 2).await, second);
    world.chain().reorg(2, &[10], 1);
    world.check_newest().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn requests_that_cannot_be_answered_are_refused() {
    let world = World::new().await;
    let http = reqwest::Client::new();
    let url = |path: &str| format!("{}{path}", world.origin);
    let get = async |path: &str| http.get(url(path)).send().await.unwrap().status().as_u16();
    let query = async |body: Vec<u8>| {
        let request = http.post(url("/recovery-witness/v1/query")).body(body);
        request.send().await.unwrap().status().as_u16()
    };
    // The node has not reached Ironwood yet.
    assert_eq!(get("/recovery-witness/v1/head").await, 503);
    assert_eq!(get("/health").await, 503);

    world.chain().push(300, 0);
    let head = world.check_newest().await;
    let health = http.get(url("/health")).send().await.unwrap();
    assert_eq!(
        health.text().await.unwrap(),
        format!(r#"{{"height":{FIRST},"notes":300}}"#)
    );

    let table = hex::encode(head.block().table_id);
    assert_eq!(
        get(&format!("/recovery-witness/v1/public/{table}")).await,
        200
    );
    for unknown in ["00".repeat(32), "xyz".into()] {
        assert_eq!(
            get(&format!("/recovery-witness/v1/public/{unknown}")).await,
            410
        );
    }
    let named = |id: [u8; 32], length: usize| {
        let mut body = [MAGIC.as_slice(), &id].concat();
        body.resize(length, 0);
        body
    };
    let longest = query_bytes(MAX_ROWS);
    assert_eq!(query(named([1; 32], longest)).await, 410);
    assert_eq!(query(named([1; 32], longest + 1)).await, 413);
    assert_eq!(query(named(head.block().table_id, longest)).await, 400);
    assert_eq!(query(vec![0; HEADER_BYTES]).await, 400);
    assert_eq!(query(vec![]).await, 400);

    // A reorg replaces the notes in the table.
    world.chain().reorg(0, &[10], 1);
    world.check_newest().await;
    assert_eq!(
        get(&format!("/recovery-witness/v1/public/{table}")).await,
        410
    );
}

#[tokio::test]
async fn a_node_of_another_network_is_refused() {
    let world = World::new().await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config = world.config(Network::Testnet);
    let error = run(config, listener, std::future::pending())
        .await
        .unwrap_err();
    assert!(error.to_string().contains("network"), "{error}");
}
