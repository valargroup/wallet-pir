//! The service follows a node with made-up blocks while a real client asks for paths.
mod support;

use note_paths_server::{Network, run};
use std::fs::OpenOptions;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use support::{FIRST, World};
use tokio::net::TcpListener;
use zakura_pir_client::note_paths::{Error, HEADER_BYTES, MAGIC, MAX_ROWS, query_bytes};

/// At every block, a new wallet gets the paths of old, recent and the newest notes, and a
/// wallet that never stops asking gets every answer, also while a table is built.
#[tokio::test(flavor = "multi_thread")]
async fn every_note_has_a_path_at_every_block() {
    let world = World::new().await;
    world.chain().push(5, 0);
    world.newest_head().await;

    let stop = Arc::new(AtomicBool::new(false));
    let mut busy = world.wallet();
    let busy = tokio::spawn({
        let stop = stop.clone();
        async move {
            let mut asked = 0;
            while !stop.load(Ordering::Relaxed) {
                let head = busy.head().await.unwrap();
                let notes = head.notes() as u32;
                let positions = [asked * 97 % notes, notes - 1].into();
                busy.paths(&head, positions).await.unwrap();
                asked += 1;
            }
            asked
        }
    });
    // 256 and 768 notes are exact group ends. One block has no note, and one fills two groups.
    for count in [200, 51, 0, 1, 300, 211, 450] {
        world.chain().push(count, 0);
        world.check_newest().await;
    }
    assert_eq!(world.chain().notes(), 1_218);
    stop.store(true, Ordering::Relaxed);
    assert!(busy.await.unwrap() > 7);
}

/// A note needs its row when its group fills and once more when its section fills. Every other
/// block needs only a new head.
#[tokio::test(flavor = "multi_thread")]
async fn paths_stay_complete_across_a_section_end() {
    let world = World::with_old_notes(65_536 - 150).await;
    let mut wallet = world.wallet();
    let head = world.check_newest().await;
    assert_eq!(wallet.paths(&head, [40_000].into()).await.unwrap(), 1);
    for (count, rows) in [(100, 0), (50, 1), (1, 0), (300, 0)] {
        world.chain().push(count, 0);
        let head = world.check_newest().await;
        let needed = wallet.paths(&head, [40_000].into()).await.unwrap();
        assert_eq!(needed, rows, "after {} notes", head.notes());
    }
}

/// A restart reads only the blocks that are not stored whole. The first three have less than a
/// full group, so that only the last start builds a table.
#[tokio::test(flavor = "multi_thread")]
async fn a_restart_continues_from_the_last_whole_block() {
    let mut world = World::new().await;
    for count in [100, 100, 30] {
        world.chain().push(count, 0);
    }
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
    world.start(Duration::ZERO).await;
    assert_eq!(world.check_newest().await, before);
    assert!(world.chain().read.is_empty());

    // The last block was not written to its end.
    world.stop().await;
    resize(&world, "blocks.bin", -10);
    world.start(Duration::ZERO).await;
    assert_eq!(world.check_newest().await, before);
    assert_eq!(world.chain().read, [FIRST + 2]);

    // Notes were written, but not their block. The node went on in the meantime.
    world.stop().await;
    resize(&world, "leaves.bin", 50);
    world.chain().push(300, 0);
    world.start(Duration::ZERO).await;
    world.check_newest().await;
    assert_eq!(world.chain().read, [FIRST + 2, FIRST + 3]);
}

/// A reorg inside the unfinished group keeps the table. One that changes a full group ends the
/// tables of the old chain at once.
#[tokio::test(flavor = "multi_thread")]
async fn a_reorg_replaces_the_notes_of_the_old_chain() {
    let world = World::new().await;
    for count in [200, 100, 50, 40] {
        world.chain().push(count, 0);
    }
    let first = world.check_newest().await;

    world.chain().reorg(2, &[60, 10, 20], 1);
    let second = world.check_newest().await;
    assert_eq!(second.block().table_id, first.block().table_id);
    assert_ne!(second.root(), first.root());

    let wallet = world.wallet();
    let old_table = wallet.open(&second).await.unwrap().unwrap();
    world.chain().reorg(1, &[120, 90, 10, 100, 5], 2);
    let third = world.check_newest().await;
    assert_ne!(third.block().table_id, second.block().table_id);
    assert!(matches!(wallet.open(&second).await, Err(Error::Revision)));
    let mut wallet = world.wallet();
    let asked = wallet.paths_with(&third, Some(&old_table), [0].into());
    assert!(matches!(asked.await, Err(Error::Revision)));
}

/// A wallet that opened a table just before the next one took its place can finish, for as long
/// as old tables are kept.
#[tokio::test(flavor = "multi_thread")]
async fn a_replaced_table_stays_for_its_time() {
    let mut world = World::new().await;
    world.chain().push(300, 0);
    for kept in [true, false] {
        let old_head = world.newest_head().await;
        let mut wallet = world.wallet();
        let old_table = wallet.open(&old_head).await.unwrap();
        world.chain().push(300, 0);
        world.newest_head().await;
        let paths = wallet
            .paths_with(&old_head, old_table.as_ref(), [0, 299].into())
            .await;
        if kept {
            assert_eq!(paths.unwrap(), 1);
            world.stop().await;
            world.start(Duration::ZERO).await;
        } else {
            assert!(matches!(paths, Err(Error::Revision)));
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn requests_that_cannot_be_answered_are_refused() {
    let world = World::new().await;
    let http = reqwest::Client::new();
    let url = |path: &str| format!("{}{path}", world.origin);
    let get = async |path: &str| http.get(url(path)).send().await.unwrap().status().as_u16();
    let query = async |body: Vec<u8>| {
        let request = http.post(url("/note-paths/v1/query")).body(body);
        request.send().await.unwrap().status().as_u16()
    };
    // The node has not reached Ironwood yet.
    assert_eq!(get("/note-paths/v1/head").await, 503);
    assert_eq!(get("/health").await, 503);

    world.chain().push(300, 0);
    let head = world.newest_head().await;
    let health = http.get(url("/health")).send().await.unwrap();
    assert_eq!(
        health.text().await.unwrap(),
        format!(r#"{{"height":{FIRST},"notes":300}}"#)
    );

    let table = hex::encode(head.block().table_id);
    assert_eq!(get(&format!("/note-paths/v1/public/{table}")).await, 200);
    for unknown in ["00".repeat(32), "xyz".into()] {
        assert_eq!(get(&format!("/note-paths/v1/public/{unknown}")).await, 410);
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
}

#[tokio::test]
async fn a_node_of_another_network_is_refused() {
    let world = World::new().await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config = world.config(Network::Testnet, Duration::ZERO);
    let error = run(config, listener, std::future::pending())
        .await
        .unwrap_err();
    assert!(error.to_string().contains("network"), "{error}");
}
