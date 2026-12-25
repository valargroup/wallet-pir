//! The service follows a node with made-up blocks. These tests run with every change, next to
//! those of other packages, so none has the 256 notes that need a table: building one keeps
//! every core busy.
mod support;

use std::fs::OpenOptions;

use support::{World, FIRST};

use zakura_pir_client::recovery_witness::{query_bytes, HEADER_BYTES, MAGIC, MAX_ROWS};

/// Resume at the last complete block and fence connections to the previous instance.
#[tokio::test(flavor = "multi_thread")]
async fn a_restart_continues_from_the_last_whole_block() {
    let mut world = World::new().await;
    for count in [100, 100, 30] {
        world.chain().push(count, 0);
    }
    let before = world.check_newest().await;
    let client = reqwest::Client::new();
    let old = format!("{}/recovery-witness/v1/head", world.origin);
    let response = client
        .get(&old)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert!(!response.is_empty());
    let resize = |world: &World, name: &str, change: i64| {
        let path = world.data.path().join("journal").join("Mainnet").join(name);
        let file = OpenOptions::new().write(true).open(path).unwrap();
        let len = file.metadata().unwrap().len();
        file.set_len(len.checked_add_signed(change).unwrap())
            .unwrap();
    };

    world.stop().await;
    if let Ok(response) = client.get(&old).send().await {
        assert!(!response.status().is_success());
    }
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
    let health_url = format!(
        "{}/recovery-witness/v1/health",
        world.query.as_ref().unwrap().management
    );
    let get = async |path: &str| http.get(url(path)).send().await.unwrap().status().as_u16();
    let query = async |body: Vec<u8>| {
        let request = http.post(url("/recovery-witness/v1/query")).body(body);
        request.send().await.unwrap().status().as_u16()
    };
    // The node has not reached Ironwood yet.
    assert_eq!(get("/recovery-witness/v1/head").await, 503);
    assert_eq!(get("/recovery-witness/v1/health").await, 404);
    assert_eq!(http.get(&health_url).send().await.unwrap().status(), 503);

    world.chain().push(200, 0);
    world.check_newest().await;
    let health = http.get(&health_url).send().await.unwrap();
    assert_eq!(
        health.text().await.unwrap(),
        format!(r#"{{"height":{FIRST},"notes":200}}"#)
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
    assert_eq!(query(vec![0; HEADER_BYTES]).await, 400);
    assert_eq!(query(vec![]).await, 400);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_disconnected_replica_learns_of_a_shallow_rollback() {
    use tokio::time::{sleep, timeout, Duration};
    let world = World::new().await;
    world.chain().reorg(0, &[10, 10], 0);
    let first = world.check_newest().await;
    let replica = world.replica("second").await;
    let mut other = world.wallet();
    other.origin = replica.origin.clone();
    timeout(Duration::from_secs(10), async {
        while other.head().await.ok() != Some(first.clone()) {
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
    std::fs::write(&replica.tls.control, "discovery-unavailable").unwrap();
    {
        let mut chain = world.chain();
        chain.extra_notes = 1;
        chain.reorg(1, &[15], 1);
    }
    let url = format!("{}/recovery-witness/v1/head", world.origin);
    timeout(Duration::from_secs(10), async {
        while reqwest::get(&url).await.unwrap().status() != 503 {
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the connected replica must withdraw the abandoned head");
    assert_eq!(other.head().await.unwrap(), first);
    world.chain().extra_notes = 0;
    let replacement = world.check_newest().await;
    assert_eq!(replacement.notes(), 25);
    std::fs::write(&replica.tls.control, "").unwrap();
    timeout(Duration::from_secs(15), async {
        while other.head().await.ok() != Some(replacement.clone()) {
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the missed withdrawal cannot leave the old head active");
    other.paths(&replacement, [2, 24].into()).await.unwrap();
    // Discovery works, but a restarted replica cannot trust its cache alone.
    let replica = replica.restart_without_current(&world, "second").await;
    let head = format!("{}/recovery-witness/v1/head", replica.origin);
    sleep(Duration::from_millis(1200)).await;
    assert_eq!(reqwest::get(head).await.unwrap().status(), 503);
    replica.stop().await;
}
