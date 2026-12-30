//! Differential coverage against the pinned node decoder, which is test-only.
use super::*;
use zakura_chain::{
    block::Block as NodeBlock,
    serialization::{ZcashDeserialize, ZcashSerialize},
};

#[test]
fn historical_blocks_match_the_node_decoder() {
    let mainnet = &*zakura_test::vectors::MAINNET_BLOCKS;
    let testnet = &*zakura_test::vectors::TESTNET_BLOCKS;
    assert!(!mainnet.is_empty() && !testnet.is_empty());
    for (height, bytes) in mainnet.iter().chain(testnet.iter()) {
        let node = NodeBlock::zcash_deserialize(&mut &bytes[..]).unwrap();
        let block = Block::zcash_deserialize(&mut &bytes[..]).unwrap();
        assert_eq!(block.hash().0, node.hash().0, "block at height {height}");
        assert_eq!(
            block.header.previous_block_hash.0,
            node.header.previous_block_hash.0
        );
        assert_eq!(block.header.time, node.header.time.timestamp());
        assert_eq!(
            block.coinbase_height().map(|h| h.0),
            node.coinbase_height().map(|h| h.0)
        );
        assert_eq!(block.merkle_root(), node.header.merkle_root.0);
        assert_eq!(block.transactions.len(), node.transactions.len());
        for (decoded, reference) in block.transactions.iter().zip(&node.transactions) {
            assert_eq!(decoded.hash().0, reference.hash().0);
            assert_eq!(decoded.is_coinbase(), reference.is_coinbase());
            assert_eq!(decoded.has_shielded_data(), reference.has_shielded_data());
            assert_eq!(
                decoded.expiry_height().map(|h| h.0).unwrap_or(0),
                reference.expiry_height().map(|h| h.0).unwrap_or(0)
            );
            assert_eq!(decoded.outputs().len(), reference.outputs().len());
            for (output, expected) in decoded.outputs().iter().zip(reference.outputs()) {
                assert_eq!(u64::from(output.value), u64::from(expected.value));
                assert_eq!(
                    output.lock_script.as_raw_bytes(),
                    expected.lock_script.as_raw_bytes()
                );
                assert_eq!(
                    output.zcash_serialize_to_vec().unwrap(),
                    expected.zcash_serialize_to_vec().unwrap()
                );
            }
            assert_eq!(decoded.inputs().len(), reference.inputs().len());
            for (input, expected) in decoded.inputs().iter().zip(reference.inputs()) {
                assert_eq!(
                    input.outpoint().map(|o| (o.hash.0, o.index)),
                    expected.outpoint().map(|o| (o.hash.0, o.index))
                );
            }
            let sapling: Vec<[u8; 32]> = reference.sapling_nullifiers().map(|n| n.0.0).collect();
            assert_eq!(decoded.sapling_nullifiers(), sapling.as_slice());
            let cmus: Vec<_> = reference
                .sapling_note_commitments()
                .map(|c| c.to_bytes())
                .collect();
            let decoded_cmus: Vec<_> = decoded.sapling_outputs().iter().map(|o| o.cmu).collect();
            assert_eq!(decoded_cmus, cmus);
            let orchard: Vec<_> = reference
                .orchard_nullifiers()
                .map(|n| <[u8; 32]>::from(*n))
                .collect();
            let decoded_orchard: Vec<_> = decoded.orchard_actions().map(|a| a.nullifier).collect();
            assert_eq!(decoded_orchard, orchard);
        }
    }
}

#[test]
fn ironwood_transactions_match_the_node_decoder() {
    for hex in [
        include_str!("../../tests/fixtures/ironwood-fee-expiry.hex"),
        include_str!("../../tests/fixtures/receiver-refund.hex"),
    ] {
        let raw = hex::decode(hex.trim()).unwrap();
        let node =
            zakura_chain::transaction::Transaction::zcash_deserialize(&mut raw.as_slice()).unwrap();
        let tx = Transaction::zcash_deserialize(&mut raw.as_slice()).unwrap();
        assert_eq!(tx.hash().0, node.hash().0);
        assert!(tx.ironwood_actions().next().is_some());
        for (action, reference) in tx.ironwood_actions().zip(node.ironwood_actions()) {
            assert_eq!(action.cv, <[u8; 32]>::from(reference.cv));
            assert_eq!(action.nullifier, <[u8; 32]>::from(reference.nullifier));
            assert_eq!(action.cm_x, <[u8; 32]>::from(reference.cm_x));
            assert_eq!(
                action.ephemeral_key,
                <[u8; 32]>::from(reference.ephemeral_key)
            );
            assert_eq!(
                action.enc_ciphertext,
                <[u8; 580]>::from(reference.enc_ciphertext)
            );
            assert_eq!(
                action.out_ciphertext,
                <[u8; 80]>::from(reference.out_ciphertext)
            );
        }
    }
}

#[cfg(feature = "transparent")]
#[test]
fn exact_block_reads_reject_truncation_and_trailing_bytes() {
    use crate::transparent::FetchedBlock;
    let bytes = &*zakura_test::vectors::BLOCK_MAINNET_GENESIS_BYTES;
    assert!(FetchedBlock::from_exact_bytes(bytes).is_ok());
    assert!(FetchedBlock::from_exact_bytes(&bytes[..bytes.len() - 1]).is_err());
    let mut trailing = bytes.clone();
    trailing.push(0);
    assert!(FetchedBlock::from_exact_bytes(&trailing).is_err());
    let mut header = &bytes[..];
    Header::read(&mut header).unwrap();
    let header_len = bytes.len() - header.len();
    let mut huge_count = bytes[..header_len].to_vec();
    CompactSize::write(&mut huge_count, 1_000_000).unwrap();
    assert!(FetchedBlock::from_exact_bytes(&huge_count).is_err());
    let mut bad_header = bytes.clone();
    bad_header[..4].copy_from_slice(&3u32.to_le_bytes());
    assert!(FetchedBlock::from_exact_bytes(&bad_header).is_err());
}

#[test]
fn supported_network_constants_match_the_node() {
    for network in [crate::Network::Mainnet, crate::Network::Testnet] {
        let node = match network {
            crate::Network::Mainnet => zakura_chain::parameters::Network::Mainnet,
            crate::Network::Testnet => zakura_chain::parameters::Network::new_default_testnet(),
        };
        assert_eq!(network.genesis_hash(), node.genesis_hash().0);
        assert_eq!(
            network.ironwood_activation(),
            zakura_chain::parameters::NetworkUpgrade::Nu6_3
                .activation_height(&node)
                .unwrap()
                .0
        );
    }
}

#[test]
fn transaction_reads_advance_past_one_transaction_and_reject_truncation() {
    let raw =
        hex::decode(include_str!("../../tests/fixtures/ironwood-fee-expiry.hex").trim()).unwrap();
    let mut two = raw.clone();
    two.extend_from_slice(&raw);
    let mut input = two.as_slice();
    let first = Transaction::zcash_deserialize(&mut input).unwrap();
    assert_eq!(input, raw.as_slice());
    let second = Transaction::zcash_deserialize(&mut input).unwrap();
    assert!(input.is_empty());
    assert_eq!(first.hash(), second.hash());
    for len in [0, 1, 4, raw.len() / 2, raw.len() - 1] {
        assert!(
            Transaction::zcash_deserialize(&mut &raw[..len]).is_err(),
            "length {len}"
        );
    }
}

#[test]
fn block_reads_advance_and_check_header_framing() {
    let bytes = &*zakura_test::vectors::BLOCK_MAINNET_GENESIS_BYTES;
    let mut input = &bytes[..];
    let header_len = {
        let mut header = &bytes[..];
        Header::read(&mut header).unwrap();
        bytes.len() - header.len()
    };
    let mut trailing = bytes.clone();
    trailing.extend_from_slice(b"next");
    let mut rest = trailing.as_slice();
    Block::zcash_deserialize(&mut rest).unwrap();
    assert_eq!(rest, b"next");
    Block::zcash_deserialize(&mut input).unwrap();
    assert!(input.is_empty());
    // The solution length prefix is the last CompactSize before the solution.
    let mut short_solution = bytes[..HEADER_FIXED_BYTES].to_vec();
    CompactSize::write(&mut short_solution, 35).unwrap();
    short_solution.extend_from_slice(&[0; 35]);
    short_solution.extend_from_slice(&bytes[header_len..]);
    assert!(Block::zcash_deserialize(&mut short_solution.as_slice()).is_err());
    let mut negative = bytes.clone();
    negative[..4].copy_from_slice(&(-4i32).to_le_bytes());
    assert!(Block::zcash_deserialize(&mut negative.as_slice()).is_err());
    let mut zero = bytes[..header_len].to_vec();
    zero.push(0);
    assert!(Block::zcash_deserialize(&mut zero.as_slice()).is_err());
}

#[test]
fn coinbase_and_null_outpoints_follow_the_node() {
    // Mainnet block 1's coinbase uses a small-integer BIP34 height.
    let block =
        Block::zcash_deserialize(&mut &zakura_test::vectors::BLOCK_MAINNET_1_BYTES[..]).unwrap();
    let coinbase = &block.transactions[0];
    assert!(coinbase.is_coinbase());
    assert_eq!(block.coinbase_height().map(|h| h.0), Some(1));
    assert!(coinbase.inputs()[0].outpoint().is_none());
    // A zero txid with any index other than the null index is rejected.
    let mut raw = zakura_test::vectors::BLOCK_MAINNET_1_BYTES.to_vec();
    let mut header = &raw[..];
    Header::read(&mut header).unwrap();
    // Header, count (1), version (4) and input count (1) precede the outpoint.
    let index = raw.len() - header.len() + 1 + 4 + 1 + 32;
    assert_eq!(raw[index..index + 4], u32::MAX.to_le_bytes());
    raw[index..index + 4].copy_from_slice(&0u32.to_le_bytes());
    let error = Block::zcash_deserialize(&mut raw.as_slice()).unwrap_err();
    assert!(error.to_string().contains("null input index"), "{error}");
}

#[test]
fn outputs_round_trip_and_reject_out_of_range_values() {
    let output = Output {
        value: Amount::from_u64(5).unwrap(),
        lock_script: Script::new(&[0x76, 0xa9]),
    };
    let bytes = output.zcash_serialize_to_vec().unwrap();
    assert_eq!(bytes, [5, 0, 0, 0, 0, 0, 0, 0, 2, 0x76, 0xa9]);
    assert_eq!(Output::zcash_deserialize(bytes.as_slice()).unwrap(), output);
    assert!(Output::zcash_deserialize(&bytes[..bytes.len() - 1]).is_err());
    let mut too_large = bytes.clone();
    too_large[..8].copy_from_slice(&(21_000_000 * 100_000_000u64 + 1).to_le_bytes());
    assert!(Output::zcash_deserialize(too_large.as_slice()).is_err());
    let mut negative = bytes;
    negative[..8].copy_from_slice(&(-1i64).to_le_bytes());
    assert!(Output::zcash_deserialize(negative.as_slice()).is_err());
}

#[test]
fn future_consensus_branch_ids_decode_across_v5_v6_and_v7() {
    let future_branch = 0xdead_beef_u32.to_le_bytes();

    // v6 Ironwood transaction under an unknown future consensus branch ID.
    let v6_orig =
        hex::decode(include_str!("../../tests/fixtures/ironwood-fee-expiry.hex").trim()).unwrap();
    let v6_decoded = Transaction::zcash_deserialize(&mut v6_orig.as_slice()).unwrap();
    let mut v6_future = v6_orig.clone();
    v6_future[8..12].copy_from_slice(&future_branch);
    let v6_future_decoded = Transaction::zcash_deserialize(&mut v6_future.as_slice()).unwrap();
    assert_ne!(v6_future_decoded.hash(), v6_decoded.hash());
    assert_eq!(
        v6_future_decoded.ironwood_actions().count(),
        v6_decoded.ironwood_actions().count()
    );
    assert_eq!(
        v6_future_decoded.expiry_height().map(|h| h.0),
        v6_decoded.expiry_height().map(|h| h.0)
    );

    // v5 transaction under an unknown future consensus branch ID.
    let v5_orig = zakura_chain::transaction::Transaction::V5 {
        network_upgrade: zakura_chain::parameters::NetworkUpgrade::Nu5,
        lock_time: zakura_chain::transaction::LockTime::unlocked(),
        expiry_height: zakura_chain::block::Height(0),
        inputs: vec![],
        outputs: vec![zakura_chain::transparent::Output {
            value: zakura_chain::amount::Amount::try_from(1_000).unwrap(),
            lock_script: zakura_chain::transparent::Script::new(&[0x51]),
        }],
        sapling_shielded_data: None,
        orchard_shielded_data: None,
    }
    .zcash_serialize_to_vec()
    .unwrap();
    let v5_decoded = Transaction::zcash_deserialize(&mut v5_orig.as_slice()).unwrap();
    let mut v5_future = v5_orig.clone();
    v5_future[8..12].copy_from_slice(&future_branch);
    let v5_future_decoded = Transaction::zcash_deserialize(&mut v5_future.as_slice()).unwrap();
    assert_ne!(v5_future_decoded.hash(), v5_decoded.hash());
    assert_eq!(v5_future_decoded.outputs(), v5_decoded.outputs());

    // v7 transaction (with PQ output and explicit fee) under an unknown future consensus branch ID.
    let v7_orig = zakura_chain::transaction::Transaction::V7 {
        network_upgrade: zakura_chain::parameters::NetworkUpgrade::Nu8,
        lock_time: zakura_chain::transaction::LockTime::unlocked(),
        expiry_height: zakura_chain::block::Height(0),
        inputs: vec![],
        outputs: vec![zakura_chain::transparent::Output {
            value: zakura_chain::amount::Amount::try_from(2_000).unwrap(),
            lock_script: zakura_chain::transparent::Script::new(&[0x51]),
        }],
        sapling_shielded_data: None,
        orchard_shielded_data: None,
        ironwood_shielded_data: None,
        v7_fields: Box::new(zakura_chain::transaction::v7::V7Fields {
            pq_sighash_variant: zakura_chain::transparent::PqSighashVariant::Individual,
            value_deltas: zakura_chain::transaction::v7::ValueDeltas {
                transparent: zakura_chain::amount::Amount::try_from(1_000).unwrap(),
                coinbase: zakura_chain::amount::Amount::zero(),
                fee: zakura_chain::amount::Amount::try_from(-1_000).unwrap(),
                nsm: zakura_chain::amount::Amount::zero(),
            },
            coinbase: None,
            pq_inputs: vec![],
            pq_outputs: vec![zakura_chain::transparent::PqOutput {
                value: zakura_chain::amount::Amount::try_from(3_000).unwrap(),
                lock: zakura_chain::transparent::PqLock {
                    parameters: zakura_chain::transparent::PqParameters::Bonsai,
                    commitment: [0xab; 32],
                },
            }],
        }),
    }
    .zcash_serialize_to_vec()
    .unwrap();
    let v7_decoded = Transaction::zcash_deserialize(&mut v7_orig.as_slice()).unwrap();
    let mut v7_future = v7_orig.clone();
    v7_future[8..12].copy_from_slice(&future_branch);
    let v7_future_decoded = Transaction::zcash_deserialize(&mut v7_future.as_slice()).unwrap();
    assert_ne!(v7_future_decoded.hash(), v7_decoded.hash());
    assert_eq!(v7_future_decoded.outputs(), v7_decoded.outputs());
    assert_eq!(v7_future_decoded.pq_outputs(), v7_decoded.pq_outputs());
    assert_eq!(v7_future_decoded.v7_fee(), Some(1_000));

    // Shared block decode enforces header.merkle_root == block.merkle_root() across a
    // multi-transaction block (with an odd transaction count so padding is also exercised).
    let expected_merkle = {
        use sha2::{Digest, Sha256};
        let d = |a: [u8; 32], b: [u8; 32]| -> [u8; 32] {
            let mut h = Sha256::new();
            h.update(a);
            h.update(b);
            Sha256::digest(h.finalize()).into()
        };
        let left = d(v5_future_decoded.hash().0, v6_future_decoded.hash().0);
        let right = d(v7_future_decoded.hash().0, v7_future_decoded.hash().0);
        d(left, right)
    };
    let mut block_raw = vec![0u8; 140];
    block_raw[..4].copy_from_slice(&4u32.to_le_bytes());
    block_raw[36..68].copy_from_slice(&expected_merkle);
    block_raw.extend_from_slice(&[0xfd, 0x40, 0x05]);
    block_raw.extend_from_slice(&[0; 1344]);
    block_raw.push(3);
    block_raw.extend_from_slice(&v5_future);
    block_raw.extend_from_slice(&v6_future);
    block_raw.extend_from_slice(&v7_future);
    let parsed = Block::zcash_deserialize(&mut block_raw.as_slice()).unwrap();
    assert_eq!(parsed.transactions.len(), 3);
    assert_eq!(parsed.transactions[2].hash(), v7_future_decoded.hash());

    // Flipping one bit in header.merkle_root causes Block::zcash_deserialize to fail loudly
    // without advancing the input cursor.
    let mut bad_merkle = block_raw;
    bad_merkle[36] ^= 1;
    let mut cursor = bad_merkle.as_slice();
    let err = Block::zcash_deserialize(&mut cursor).unwrap_err();
    assert!(err.to_string().contains("merkle root"), "{err}");
    assert_eq!(cursor.len(), bad_merkle.len());
}

#[cfg(feature = "testing")]
#[test]
fn v7_decode_rejects_invalid_coinbase_and_fee_deltas() {
    use zakura_chain::amount::Amount;
    use zakura_chain::block::Height;
    use zakura_chain::parameters::NetworkUpgrade;
    use zakura_chain::serialization::ZcashSerialize;
    use zakura_chain::transaction::v7::{CoinbaseBundle, V7Fields, ValueDeltas};
    use zakura_chain::transaction::{LockTime, Transaction as ZakuraTx};
    use zakura_chain::transparent::{Output as ZakuraOutput, Script as ZakuraScript};

    // Positive fee delta on a non-coinbase v7 transaction must be rejected.
    let positive_fee_non_cb = ZakuraTx::V7 {
        network_upgrade: NetworkUpgrade::Nu8,
        lock_time: LockTime::unlocked(),
        expiry_height: Height(0),
        inputs: vec![],
        outputs: vec![ZakuraOutput {
            value: Amount::try_from(1_000).unwrap(),
            lock_script: ZakuraScript::new(&[0x51]),
        }],
        sapling_shielded_data: None,
        orchard_shielded_data: None,
        ironwood_shielded_data: None,
        v7_fields: Box::new(V7Fields {
            pq_sighash_variant: zakura_chain::transparent::PqSighashVariant::Individual,
            value_deltas: ValueDeltas {
                transparent: Amount::try_from(-1_000).unwrap(),
                coinbase: Amount::zero(),
                fee: Amount::try_from(500).unwrap(),
                nsm: Amount::zero(),
            },
            coinbase: None,
            pq_inputs: vec![],
            pq_outputs: vec![],
        }),
    }
    .zcash_serialize_to_vec()
    .unwrap();
    let err = Transaction::zcash_deserialize(&mut positive_fee_non_cb.as_slice()).unwrap_err();
    assert!(err.to_string().contains("positive fee delta"), "{err}");

    // Negative fee delta on a v7 coinbase must be rejected.
    let cb = CoinbaseBundle::new(
        Height(10),
        Amount::try_from(1_000).unwrap(),
        vec![],
        vec![],
        None,
    )
    .unwrap();
    let negative_fee_cb = ZakuraTx::V7 {
        network_upgrade: NetworkUpgrade::Nu8,
        lock_time: LockTime::unlocked(),
        expiry_height: Height(10),
        inputs: vec![],
        outputs: vec![ZakuraOutput {
            value: Amount::try_from(1_000).unwrap(),
            lock_script: ZakuraScript::new(&[0x51]),
        }],
        sapling_shielded_data: None,
        orchard_shielded_data: None,
        ironwood_shielded_data: None,
        v7_fields: Box::new(V7Fields {
            pq_sighash_variant: zakura_chain::transparent::PqSighashVariant::Individual,
            value_deltas: ValueDeltas {
                transparent: Amount::try_from(-1_000).unwrap(),
                coinbase: Amount::try_from(1_000).unwrap(),
                fee: Amount::try_from(-500).unwrap(),
                nsm: Amount::zero(),
            },
            coinbase: Some(cb),
            pq_inputs: vec![],
            pq_outputs: vec![],
        }),
    }
    .zcash_serialize_to_vec()
    .unwrap();
    let err = Transaction::zcash_deserialize(&mut negative_fee_cb.as_slice()).unwrap_err();
    assert!(err.to_string().contains("negative fee delta"), "{err}");
}

#[test]
fn retired_ironwood_variants_are_rejected() {
    for raw in [
        &include_bytes!("../../tests/ironwood-joinsplit-2x2.bin")[..],
        &include_bytes!("../../tests/ironwood-joinsplit-5x5.bin")[..],
    ] {
        assert!(Transaction::from_exact_bytes(raw).is_err());
    }
}

#[cfg(feature = "enhance")]
#[test]
fn v7_variant2_ironwood_decodes_enhance_actions_and_matches_txid() {
    use blake2b_simd::Params as Blake2bParams;
    use std::collections::HashMap;
    use zcash_protocol::encoding::CompactSize;

    // Build a syntactically valid v7 Variant (4, 2) transaction with 2 Ironwood actions,
    // 1,952 B opaque payloads each, fee delta -20,000, and expiry height 500.
    let action_bytes = |seed: u8| -> [u8; 820] {
        let mut a = [0u8; 820];
        a[0..32].fill(seed); // cv
        a[32..64].fill(seed.wrapping_add(1)); // nullifier
        a[64..96].fill(seed.wrapping_add(2)); // rk
        a[96..128].fill(seed.wrapping_add(3)); // cmx
        a[128..160].fill(seed.wrapping_add(4)); // ephemeral_key
        for (i, b) in a[160..740].iter_mut().enumerate() {
            *b = seed.wrapping_add(i as u8);
        }
        a[740..820].fill(seed.wrapping_add(9)); // out_ciphertext
        a
    };
    let a0 = action_bytes(0x10);
    let a1 = action_bytes(0x40);
    let p0 = [0xaa_u8; 1_952];
    let p1 = [0xbb_u8; 1_952];
    let flags = 0x03_u8;
    let anchor = [0x55_u8; 32];
    let proof_len = 2 * 2_272 + 2_720; // ACTION_PROOF_PER_ACTION_SIZE * n + ACTION_PROOF_BASE_SIZE
    let proof = vec![0x77_u8; proof_len];
    let branch_id = 0x3d9f_4c21_u32.to_le_bytes();
    let expiry = 500_u32.to_le_bytes();
    let ironwood_delta = 20_000_i64.to_le_bytes();
    let fee_delta = (-20_000_i64).to_le_bytes();

    let mut header = Vec::with_capacity(16);
    header.extend_from_slice(&(7_u32 | 0x8000_0000).to_le_bytes());
    header.extend_from_slice(&0x8787_a320_u32.to_le_bytes());
    header.extend_from_slice(&branch_id);
    header.extend_from_slice(&expiry);

    let mut deltas_entries = Vec::new();
    deltas_entries.extend_from_slice(&[4, 2]);
    deltas_entries.extend_from_slice(&ironwood_delta);
    deltas_entries.extend_from_slice(&[5, 0]);
    deltas_entries.extend_from_slice(&fee_delta);

    let mut v2_effect = Vec::new();
    CompactSize::write(&mut v2_effect, 2).unwrap();
    v2_effect.extend_from_slice(&a0);
    v2_effect.extend_from_slice(&a1);
    v2_effect.push(flags);
    v2_effect.extend_from_slice(&p0);
    v2_effect.extend_from_slice(&p1);

    let mut v2_auth = Vec::new();
    v2_auth.extend_from_slice(&anchor);
    CompactSize::write(&mut v2_auth, proof.len()).unwrap();
    v2_auth.extend_from_slice(&proof);
    // spendAuthSig for action 0 and action 1, then bindingSig (each: var_bytes([0]) + 64 B sig).
    for sig_fill in [0x21_u8, 0x22_u8, 0x23_u8] {
        v2_auth.push(1);
        v2_auth.push(0);
        v2_auth.extend_from_slice(&[sig_fill; 64]);
    }

    let build_tx = |effect_payload: &[u8]| -> Vec<u8> {
        let mut raw = Vec::new();
        raw.extend_from_slice(&header);
        CompactSize::write(&mut raw, 2).unwrap();
        raw.extend_from_slice(&deltas_entries);
        CompactSize::write(&mut raw, 1).unwrap();
        raw.extend_from_slice(&[4, 2]);
        CompactSize::write(&mut raw, effect_payload.len()).unwrap();
        raw.extend_from_slice(effect_payload);
        CompactSize::write(&mut raw, 1).unwrap();
        raw.extend_from_slice(&[4, 2]);
        CompactSize::write(&mut raw, v2_auth.len()).unwrap();
        raw.extend_from_slice(&v2_auth);
        raw
    };

    let raw_tx = build_tx(&v2_effect);
    let actions = crate::enhance::raw_transaction_actions(&raw_tx, &HashMap::new()).unwrap();
    assert_eq!(actions.len(), 2);
    assert_eq!(actions[0].cv_net, a0[0..32]);
    assert_eq!(actions[0].enc_ciphertext_suffix, a0[212..740]);
    assert_eq!(actions[0].out_ciphertext, a0[740..820]);
    assert_eq!(actions[0].expiry_height, 500);
    assert_eq!(actions[0].fee_zatoshis, Some(20_000));
    assert_eq!(actions[1].cv_net, a1[0..32]);
    assert_eq!(actions[1].enc_ciphertext_suffix, a1[212..740]);
    assert_eq!(actions[1].out_ciphertext, a1[740..820]);

    // Independent reference txid calculation per ZIP 248 + #1605.
    let h = |pers: &[u8; 16], data: &[u8]| -> [u8; 32] {
        Blake2bParams::new()
            .hash_length(32)
            .personal(pers)
            .hash(data)
            .as_bytes()
            .try_into()
            .unwrap()
    };
    let mut compact_data = Vec::new();
    let mut memos_data = Vec::new();
    let mut noncompact_data = Vec::new();
    for a in [&a0, &a1] {
        compact_data.extend_from_slice(&a[32..64]); // nf
        compact_data.extend_from_slice(&a[96..128]); // cmx
        compact_data.extend_from_slice(&a[128..160]); // epk
        compact_data.extend_from_slice(&a[160..212]); // enc[..52]
        memos_data.extend_from_slice(&a[212..724]); // enc[52..564]
        noncompact_data.extend_from_slice(&a[0..32]); // cv
        noncompact_data.extend_from_slice(&a[64..96]); // rk
        noncompact_data.extend_from_slice(&a[724..740]); // enc[564..580]
        noncompact_data.extend_from_slice(&a[740..820]); // out
    }
    let mut list_data = Vec::new();
    list_data.extend_from_slice(&h(b"ZTxIdIrnPaylLeaf", &p0));
    list_data.extend_from_slice(&h(b"ZTxIdIrnPaylLeaf", &p1));
    let payloads_digest = h(b"ZTxIdIrnPaylList", &list_data);
    let mut irn_effect_data = Vec::new();
    irn_effect_data.extend_from_slice(&h(b"ZTxIdIrnActCH_v6", &compact_data));
    irn_effect_data.extend_from_slice(&h(b"ZTxIdIrnActMH_v6", &memos_data));
    irn_effect_data.extend_from_slice(&h(b"ZTxIdIrnActNH_v6", &noncompact_data));
    irn_effect_data.push(flags);
    irn_effect_data.extend_from_slice(&payloads_digest);
    let irn_effect_digest = h(b"ZTxIdIrnV2Effect", &irn_effect_data);
    let mut eff_entry = vec![4, 2];
    eff_entry.extend_from_slice(&irn_effect_digest);
    let mut root_data = Vec::new();
    root_data.extend_from_slice(&h(b"ZTxIdHeadersH_v7", &header));
    root_data.extend_from_slice(&h(b"ZTxIdVPDeltaHash", &deltas_entries));
    root_data.extend_from_slice(&h(b"ZTxIdEffBnd_Hash", &eff_entry));
    let mut root_pers = *b"ZcashTxHash_0000";
    root_pers[12..].copy_from_slice(&branch_id);
    let expected_txid = h(&root_pers, &root_data);

    let parsed = Transaction::from_exact_bytes(&raw_tx).unwrap();
    assert_eq!(parsed.hash().0, expected_txid);

    // Malformed opaque payload lengths (1,599 B and 1,601 B per action) must fail.
    let mut short_effect = v2_effect.clone();
    short_effect.pop();
    assert!(Transaction::from_exact_bytes(&build_tx(&short_effect)).is_err());
    let mut long_effect = v2_effect;
    long_effect.push(0x00);
    assert!(Transaction::from_exact_bytes(&build_tx(&long_effect)).is_err());
}
