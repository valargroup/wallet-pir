use super::*;
use crate::ingest::extract::index;
use tempfile::tempdir;
use transparent_shared::journal::format::JournalMode;
use zakura_pir_protocol::transparent::filter::{BlockHash, MAINNET_GENESIS_DISPLAY};
use zakura_server_chain::transparent::{Fee, Input, Output, TransparentTransaction};

fn normal_tx(txid: [u8; 32], transaction_index: u16) -> TransparentTransaction {
    TransparentTransaction {
        txid,
        transaction_index,
        coinbase: false,
        fee: Fee::Exact(3),
        nsm_burn: 0,
        transparent_input_count: 1,
        has_shielded_components: false,
        outputs: vec![Output {
            value: 7,
            script: vec![0x51],
        }],
        inputs: vec![Input {
            input_index: 0,
            prevout_txid: [8; 32],
            prevout_index: 4,
            spent: Output {
                value: 10,
                script: vec![0x53],
            },
        }],
        pq_outputs: vec![],
        pq_inputs: vec![],
    }
}

fn eventless_tx(txid: [u8; 32], transaction_index: u16) -> TransparentTransaction {
    TransparentTransaction {
        txid,
        transaction_index,
        coinbase: false,
        fee: Fee::Exact(1),
        nsm_burn: 0,
        transparent_input_count: 0,
        has_shielded_components: true,
        outputs: vec![Output {
            value: 0,
            script: vec![0x6a, 0x04, b'n', b'o', b't', b'e'],
        }],
        inputs: vec![],
        pq_outputs: vec![],
        pq_inputs: vec![],
    }
}

#[test]
fn cli_accepts_host_prefixed_check_and_diff_subcommands() {
    let parsed_check = Cli::try_parse_from([
        "pir-publisher journal",
        "check",
        "/tmp/journal",
        "--txid-display",
        "--full",
    ])
    .expect("host-prefixed check must parse");
    assert!(matches!(
        parsed_check.command,
        Command::Check {
            txid_display: true,
            full: true,
            ..
        }
    ));

    let parsed_diff = Cli::try_parse_from([
        "pir-publisher journal",
        "diff",
        "/tmp/old",
        "/tmp/new",
        "--rederive",
    ])
    .expect("host-prefixed diff must parse");
    assert!(matches!(
        parsed_diff.command,
        Command::Diff {
            new: Some(_),
            rederive: true,
            ..
        }
    ));
}

#[test]
fn v5_diff_and_check_verify_events_display_and_eventless_indices() {
    for details in [false, true] {
        let mode = if details {
            JournalMode::FullDetails
        } else {
            JournalMode::EventsOnly
        };
        let left = tempdir().unwrap();
        let right = tempdir().unwrap();
        let mut left_store =
            PackedJournalStore::open(left.path(), MAINNET_GENESIS_DISPLAY, 0, mode).unwrap();
        let mut right_store =
            PackedJournalStore::open(right.path(), MAINNET_GENESIS_DISPLAY, 0, mode).unwrap();

        let blocks = [
            (0u64, vec![normal_tx([1; 32], 0)]),
            (1u64, vec![normal_tx([2; 32], 0), eventless_tx([3; 32], 3)]),
            (2u64, vec![]),
        ];
        for (height, txs) in blocks {
            let built = index(&txs, height as u32, details).unwrap();
            let bhash = BlockHash::from_internal_bytes([height as u8; 32]);
            if details {
                left_store
                    .append_indexed_display(
                        height,
                        bhash,
                        &built.display,
                        &built.transaction_indices,
                    )
                    .unwrap();
                right_store
                    .append_indexed_display(
                        height,
                        bhash,
                        &built.display,
                        &built.transaction_indices,
                    )
                    .unwrap();
            } else {
                left_store
                    .append_events_block(height, bhash, &built.events)
                    .unwrap();
                right_store
                    .append_events_block(height, bhash, &built.events)
                    .unwrap();
            }
        }
        left_store.commit().unwrap();
        right_store.commit().unwrap();
        drop(left_store);
        drop(right_store);

        assert!(!left.path().join("display-v2x").exists());
        assert!(!left.path().join("display-index").exists());

        let diff_report = diff(left.path(), Some(right.path()), details, None, None).unwrap();
        // Pinned canonical receipt digests computed against the frozen PR #515
        // v4/v5 `hash_canonical_block` encoding so any silent encoding drift
        // breaks this test even after v4 is retired.
        let (expected_stream_sha256, expected_content_sha256) = if details {
            (
                "2358b1721f37f7c77f15229d88476ac9b76e2bde269cd2982e891a6d3ba75056",
                "eb1e1d0741092e484574586252189d0cb1ed6141ff86b4cc8dd9aa65ff008037",
            )
        } else {
            (
                "27b9e4e978f64b9f27a65fb81fc5e888a9a0f9dec0badc3de777d4bec83d9ad1",
                "27b9e4e978f64b9f27a65fb81fc5e888a9a0f9dec0badc3de777d4bec83d9ad1",
            )
        };
        assert_eq!(diff_report["stream_sha256"], expected_stream_sha256);
        assert_eq!(diff_report["content_sha256"], expected_content_sha256);
        assert_eq!(diff_report["source_version"], 5);
        assert_eq!(diff_report["store_version"], 5);
        assert_eq!(diff_report["counts"]["missing_indices"], 0);
        assert_eq!(diff_report["right_counts"]["missing_indices"], 0);
        assert_eq!(
            diff_report["terminal_block_hash"],
            BlockHash::from_internal_bytes([2u8; 32]).to_display_hex()
        );
        assert_eq!(
            diff_report["stream_sha256"],
            diff_report["right_stream_sha256"]
        );
        assert_eq!(
            diff_report["content_sha256"],
            diff_report["right_content_sha256"]
        );

        let check_report = check(left.path(), details).unwrap();
        assert_eq!(check_report["store_version"], 5);
        assert_eq!(check_report["covered_through"], 2);
        assert_eq!(check_report["verified_tail_blocks"], 3);
        assert!(check(left.path(), !details).is_err());

        let rederive = diff(left.path(), None, true, None, None);
        assert_eq!(rederive.is_ok(), details);
    }
}

#[test]
fn v5_check_refuses_legacy_v4_journal() {
    let dir = tempdir().unwrap();
    std::fs::write(
        dir.path().join("meta.json"),
        format!(r#"{{"version":4,"genesis_hash":"{MAINNET_GENESIS_DISPLAY}","start_height":0}}"#),
    )
    .unwrap();
    assert!(check(dir.path(), false).is_err());
    assert!(check(dir.path(), true).is_err());
}
