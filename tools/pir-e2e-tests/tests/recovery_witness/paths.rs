//! A real client asks for paths while the service follows a node with made-up blocks. These
//! tests build several tables each, so they are not among the quick checks of every change.
mod support;

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use support::World;
use zakura_pir_client::recovery_witness::{query_bytes, Error, Pool, MAGIC, MAX_ROWS, SET_MAGIC};

/// At every block, a new wallet gets the paths of old, recent and the newest notes, and a
/// wallet that never stops asking gets every answer, also while a table is built.
async fn every_note_has_a_path_at_every_block(pool: Pool) {
    let world = World::of(pool).await;
    world.chain().push(5, 0);
    let mut head = world.newest_head().await;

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
    let requests = world
        .query
        .as_ref()
        .unwrap()
        .tls
        .control
        .with_extension("requests");
    let objects = world.data.path().join("query/objects");
    for count in [200, 50, 1, 0, 1, 511, 10] {
        let mut early = world.wallet();
        let table = early.open(&head).await.unwrap();
        let offset = std::fs::read_to_string(&requests).unwrap().len();
        world.chain().push(count, 0);
        let start = std::time::Instant::now();
        let next = world.newest_head().await;
        let elapsed = start.elapsed();
        let replica = world.query.as_ref().unwrap();
        let expected = match next.notes() {
            0..=255 => 0,
            256..=767 => 1,
            _ => 2,
        };
        for (url, operation) in [
            (
                format!("{}{}", world.provider, world.names().publisher_metrics),
                "build",
            ),
            (
                format!("{}{}/metrics", replica.management, world.names().wallet),
                "prepare",
            ),
        ] {
            let data: serde_json::Value =
                serde_json::from_slice(&reqwest::get(url).await.unwrap().bytes().await.unwrap())
                    .unwrap();
            assert_eq!(data["stats"]["notes"], next.notes());
            assert_eq!(data["stats"][operation]["count"], expected);
        }
        for prefix in ["", "/provider", "/operator"] {
            assert_eq!(
                reqwest::get(format!(
                    "{}{prefix}{}/metrics",
                    replica.origin,
                    world.names().wallet
                ))
                .await
                .unwrap()
                .status(),
                404
            );
        }
        let log = std::fs::read_to_string(&requests).unwrap();
        let downloads: Vec<_> = log[offset..]
            .lines()
            .filter_map(|path| path.split_once("/objects/"))
            .map(|(_, digest)| std::fs::metadata(objects.join(digest)).unwrap().len())
            .collect();
        eprintln!(
            "{} notes, head after {elapsed:?}, downloaded objects {downloads:?} bytes",
            next.notes()
        );
        if next.notes() == 257 {
            assert_eq!(head.block().table_id, next.block().table_id);
            assert_eq!(downloads.len(), 2, "only the inventory and head change");
        }
        let positions = world.chain().interesting();
        world.wallet().paths(&next, positions).await.unwrap();
        // A wallet that opened its table before the block can finish, also if a new one took
        // its place.
        let positions = [0, head.notes() as u32 - 1].into();
        let paths = early.paths_with(&head, table.as_ref(), positions);
        paths.await.unwrap();
        head = next;
    }
    assert_eq!(head.notes(), 778);
    stop.store(true, Ordering::Relaxed);
    assert!(busy.await.unwrap() > 6);
}

#[tokio::test(flavor = "multi_thread")]
async fn every_ironwood_note_has_a_path_at_every_block() {
    every_note_has_a_path_at_every_block(Pool::Ironwood).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn every_orchard_note_has_a_path_at_every_block() {
    every_note_has_a_path_at_every_block(Pool::Orchard).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn every_sapling_note_has_a_path_at_every_block() {
    every_note_has_a_path_at_every_block(Pool::Sapling).await;
}

/// The service starts with the notes of an earlier run. A note needs its row when its group
/// fills and once more when its section fills. Every other block needs only a new head.
#[tokio::test(flavor = "multi_thread")]
async fn paths_stay_complete_across_a_restart_and_a_section_end() {
    let world = World::with_old_notes(65_536 - 150).await;
    let mut wallet = world.wallet();
    let head = world.check_newest().await;
    assert_eq!(wallet.paths(&head, [40_000].into()).await.unwrap(), 1);
    for (count, rows) in [(100, 0), (50, 1), (1, 0)] {
        world.chain().push(count, 0);
        let head = world.check_newest().await;
        let needed = wallet.paths(&head, [40_000].into()).await.unwrap();
        assert_eq!(needed, rows, "after {} notes", head.notes());
    }
}

/// A reorg inside the unfinished group keeps the table. One that changes a full group ends the
/// tables of the old chain.
async fn a_reorg_replaces_the_notes_of_the_old_chain(pool: Pool) {
    let world = World::of(pool).await;
    world.chain().reorg(0, &[200, 100, 50, 40], 0);
    let first = world.check_newest().await;
    let leaf = world.wallet().leaf(1);
    let probe = pir_e2e_tests::recovery_probe::verify;
    let report = probe(&world.origin, 1, &leaf).await.unwrap();
    assert_eq!(report["passed"], true);
    assert_eq!(report["height"], first.block().height);
    let mut display = first.block().block_hash;
    display.reverse();
    assert_eq!(report["hash"], hex::encode(display));
    assert_eq!(
        probe(&world.origin, 2, &leaf)
            .await
            .unwrap_err()
            .to_string(),
        "answer_mismatch"
    );

    world.chain().reorg(2, &[60, 10, 20], 1);
    let second = world.check_newest().await;
    assert_eq!(second.block().table_id, first.block().table_id);
    assert_ne!(second.root(), first.root());
    // The withdrawal ended every view, but the same rows are not prepared again.
    let management = &world.query.as_ref().unwrap().management;
    let metrics = reqwest::get(format!("{management}{}/metrics", world.names().wallet));
    let metrics = metrics.await.unwrap().bytes().await.unwrap();
    let metrics: serde_json::Value = serde_json::from_slice(&metrics).unwrap();
    assert_eq!(metrics["stats"]["prepare"]["count"], 1);

    let wallet = world.wallet();
    let checked_second = wallet.checked(&second).unwrap();
    let old_table = wallet.open(&second).await.unwrap().unwrap();
    // Both branches have one full group, but different notes within that group.
    world.chain().reorg(1, &[120, 30, 10, 20, 5], 2);
    let third = world.check_newest().await;
    assert_eq!(third.table_groups(), second.table_groups());
    assert_ne!(third.block().table_id, second.block().table_id);
    assert!(matches!(
        wallet.open_checked(&checked_second).await,
        Err(Error::Revision)
    ));
    let mut wallet = world.wallet();
    let asked = wallet.paths_with(&third, Some(&old_table), [0].into());
    assert!(matches!(asked.await, Err(Error::Revision)));

    // This query names a table that is served, but has the size of a query for a larger one.
    let magic = match pool {
        Pool::Ironwood => MAGIC,
        Pool::Sapling | Pool::Orchard => SET_MAGIC,
    };
    let mut query = [magic.as_slice(), &third.block().table_id].concat();
    query.resize(query_bytes(MAX_ROWS), 0);
    let url = format!("{}{}/query", world.origin, world.names().wallet);
    let request = reqwest::Client::new().post(url).body(query);
    assert_eq!(request.send().await.unwrap().status(), 400);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_reorg_replaces_the_ironwood_notes_of_the_old_chain() {
    a_reorg_replaces_the_notes_of_the_old_chain(Pool::Ironwood).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_reorg_replaces_the_orchard_notes_of_the_old_chain() {
    a_reorg_replaces_the_notes_of_the_old_chain(Pool::Orchard).await;
}

/// A disconnected replica can answer private queries until it learns of a
/// withdrawal. Reconnecting must retire the old table even at the same size.
#[tokio::test(flavor = "multi_thread")]
async fn full_replicas_serve_independently_across_a_publisher_outage() {
    use tokio::time::{sleep, timeout, Duration};

    let world = World::new().await;
    world.chain().reorg(0, &[180, 76], 0);
    let original = world.check_newest().await;
    let second = world.paused_replica("other-cache").await;
    world.chain().push(1, 0);
    let first = world.newest_head().await;
    assert_eq!(original.block().table_id, first.block().table_id);
    std::fs::write(&second.tls.control, "").unwrap();
    let mut wallet = world.wallet();
    wallet.origin = second.origin.clone();
    let wait = async |wallet: &support::Wallet,
                      head: &zakura_pir_client::recovery_witness::Head| {
        timeout(Duration::from_secs(60), async {
            while wallet.head().await.ok().as_ref() != Some(head) {
                sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("second replica catches up")
    };
    wait(&wallet, &first).await;
    // Approval must happen in the same pass, without starting another load.
    let log = std::fs::read_to_string(second.tls.control.with_extension("requests")).unwrap();
    let before_approval = log.split_once("/authority/check").unwrap().0;
    assert_eq!(before_approval.matches("/current").count(), 2);
    let checked_first = wallet.checked(&first).unwrap();
    let old = wallet.open(&first).await.unwrap().unwrap();
    std::fs::write(&second.tls.control, "refused-body").unwrap();
    // While the connected replica advances, both still answer encrypted queries
    // against independently verified roots on the same chain.
    world.chain().push(1, 0);
    let latest = world.newest_head().await;
    assert_ne!(first, latest);
    assert_eq!(wallet.head().await.unwrap(), first);
    assert_eq!(
        wallet
            .paths_with(&first, Some(&old), [42].into())
            .await
            .unwrap(),
        1
    );
    assert_eq!(world.wallet().paths(&latest, [42].into()).await.unwrap(), 1);

    world.chain().reorg(1, &[102, 1], 1);
    let replacement = world.check_newest().await;
    assert_ne!(first.block().table_id, replacement.block().table_id);
    assert!(matches!(
        world.wallet().open_checked(&checked_first).await,
        Err(Error::Revision)
    ));
    assert!(matches!(wallet.open(&first).await, Err(Error::Revision)));
    assert!(wallet.open_checked(&checked_first).await.unwrap().is_some());
    std::fs::write(&second.tls.control, "").unwrap();
    wait(&wallet, &replacement).await;
    assert!(matches!(
        wallet.open_checked(&checked_first).await,
        Err(Error::Revision)
    ));
    assert!(matches!(
        wallet
            .paths_with(&replacement, Some(&old), [214].into())
            .await,
        Err(Error::Revision)
    ));
    assert_eq!(wallet.paths(&replacement, [214].into()).await.unwrap(), 1);
    second.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn custom_network_checks_the_first_table_and_rejects_a_different_wallet_network() {
    use pir_e2e_tests::recovery_probe::verify_network;
    use recovery_witness_publisher::Network;
    let mut world = World::on_network(
        Network::Custom {
            name: "Ironwood-dev".into(),
            genesis: [31; 32],
            activation_height: 123_456,
        },
        Pool::Ironwood,
        0,
    )
    .await;
    assert!(world.wallet().head().await.is_err());
    world.chain().push(255, 0);
    let head = world.check_newest().await;
    assert_eq!(head.block().height, 123_456);
    assert!(world.wallet().open(&head).await.unwrap().is_none());
    assert!(
        verify_network(&world.origin, "Testnet", Pool::Ironwood, None)
            .await
            .is_err()
    );
    world.chain().push(1, 0);
    world.check_newest().await;
    let leaf = world.wallet().leaf(1);
    let report = verify_network(
        &world.origin,
        "Ironwood-dev",
        Pool::Ironwood,
        Some((1, &leaf)),
    )
    .await
    .unwrap();
    assert_eq!(report["height"], 123_457);
    world.stop().await;
}
