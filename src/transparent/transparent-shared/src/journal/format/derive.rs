//! Deterministic derivation of Transparent history events from canonical
//! display source records.
//!
//! In a v5 `FullDetails` journal, display records (carrying mandatory
//! `tx_index`) are the single authoritative source of truth. History events
//! are derived directly from them by [`implied_events`], so display records,
//! transaction indices, and events cannot drift out of sync.

use crate::journal::events::EventStoreError;
use zakura_pir_protocol::transparent::events::{ReceiveEvent, SpendEvent, TransparentEvent};
use zakura_pir_protocol::transparent::filter::LookupKey;
use zakura_pir_protocol::transparent::shard::txid_v2x::TransparentDisplayRecordV2x;

/// Ordered `(LookupKey, TransparentEvent)` pairs belonging to one block.
pub type IndexedEvents = Vec<(LookupKey, TransparentEvent)>;

/// Derives the history events implied by a block's display records when
/// transaction indices are sequential (`0..sources.len()`).
pub fn synthetic_events(
    height: u64,
    sources: &[TransparentDisplayRecordV2x],
) -> Result<IndexedEvents, EventStoreError> {
    if sources.len() > usize::from(u16::MAX) + 1 {
        return Err(EventStoreError::Invariant(
            "too many synthetic transactions".into(),
        ));
    }
    implied_events(
        height,
        sources.iter().enumerate().map(|(i, r)| (i as u16, r)),
    )
}

/// Derives every history event implied by `sources` at `height`.
///
/// Each item pairs a transaction's canonical block-level `transaction_index`
/// (including shielded-only transactions) with its `TransparentDisplayRecordV2x`.
/// Emits one `Receive` per filter-indexed output and one `Spend` per
/// filter-indexed input, in transaction order.
pub fn implied_events<'a>(
    height: u64,
    sources: impl IntoIterator<Item = (u16, &'a TransparentDisplayRecordV2x)>,
) -> Result<IndexedEvents, EventStoreError> {
    let bound =
        |what: &str| EventStoreError::Invariant(format!("{what} exceeds the event encoding"));
    let height = u32::try_from(height).map_err(|_| bound("height"))?;
    let mut events = Vec::new();
    for (transaction_index, source) in sources {
        let record = &source.record;
        let metadata = Some(record.metadata);
        for (output_index, output) in record.outputs.iter().enumerate() {
            let key = source
                .output_key(output_index)
                .map_err(|e| EventStoreError::Invariant(e.to_string()))?;
            if key.is_filter_element() {
                let pq = key.is_pq();
                events.push((
                    key,
                    TransparentEvent::Receive(ReceiveEvent {
                        metadata,
                        height,
                        txid: record.txid,
                        transaction_index,
                        output_index: output_index as u32,
                        value: output.value,
                        coinbase: record.coinbase,
                        pq,
                    }),
                ));
            }
        }
        for (input_index, input) in source.inputs.iter().enumerate() {
            if let Some(key) = LookupKey::from_table_key(&input.script) {
                let pq = key.is_pq();
                events.push((
                    key,
                    TransparentEvent::Spend(SpendEvent {
                        metadata,
                        height,
                        spending_txid: record.txid,
                        transaction_index,
                        input_index: input_index as u32,
                        spent_txid: input.prevout_txid,
                        spent_output_index: input.prevout_index,
                        pq,
                    }),
                ));
            }
        }
    }
    Ok(events)
}

#[cfg(test)]
mod tests {
    use super::*;
    use zakura_pir_protocol::transparent::events::{FeeState, TransactionMetadata, Txid};
    use zakura_pir_protocol::transparent::filter::ScriptBytes;
    use zakura_pir_protocol::transparent::shard::txid::DisplayOutput;
    use zakura_pir_protocol::transparent::shard::txid_v1::TransparentDisplayRecord;
    use zakura_pir_protocol::transparent::shard::txid_v2x::DisplayInput;

    fn sample_record(output_script: Vec<u8>) -> TransparentDisplayRecordV2x {
        TransparentDisplayRecordV2x {
            nsm_burn: 0,
            pq_output_formats: vec![],
            record: TransparentDisplayRecord {
                txid: Txid([1; 32]),
                coinbase: false,
                metadata: TransactionMetadata {
                    fee: FeeState::Exact(3),
                    transparent_input_count: 1,
                    has_shielded_components: false,
                },
                outputs: vec![DisplayOutput {
                    value: 7,
                    script: output_script,
                }],
            },
            inputs: vec![DisplayInput {
                prevout_txid: Txid([8; 32]),
                prevout_index: 4,
                value: 10,
                script: vec![0x53],
            }],
        }
    }

    #[test]
    fn implied_events_derives_legacy_receive_and_spend() {
        let record = sample_record(vec![0x51]);
        let derived = synthetic_events(1, std::slice::from_ref(&record)).unwrap();
        let metadata = Some(record.record.metadata);
        assert_eq!(
            derived,
            vec![
                (
                    LookupKey::Legacy(ScriptBytes::new(vec![0x51])),
                    TransparentEvent::Receive(ReceiveEvent {
                        height: 1,
                        txid: record.record.txid,
                        transaction_index: 0,
                        output_index: 0,
                        value: 7,
                        coinbase: false,
                        metadata,
                        pq: false,
                    }),
                ),
                (
                    LookupKey::Legacy(ScriptBytes::new(vec![0x53])),
                    TransparentEvent::Spend(SpendEvent {
                        height: 1,
                        spending_txid: record.record.txid,
                        transaction_index: 0,
                        input_index: 0,
                        spent_txid: Txid([8; 32]),
                        spent_output_index: 4,
                        metadata,
                        pq: false,
                    }),
                ),
            ]
        );
    }

    #[test]
    fn implied_events_derives_pq_outputs_and_inputs() {
        let mut out_payload = vec![0x01];
        out_payload.extend_from_slice(&[0xaa; 32]);
        let mut in_payload = vec![0x6a, 0x00, 0x01];
        in_payload.extend_from_slice(&[0xbb; 32]);
        let mut record = sample_record(out_payload);
        record.inputs[0].script = in_payload;
        record.pq_output_formats = vec![0];

        let derived = implied_events(42, [(5, &record)]).unwrap();
        assert_eq!(derived.len(), 2);
        assert_eq!(derived[0].0, LookupKey::pq(0x00, 0x01, [0xaa; 32]));
        assert!(derived[0].1.is_pq());
        assert_eq!(derived[0].1.transaction_index(), 5);
        assert_eq!(derived[1].0, LookupKey::pq(0x00, 0x01, [0xbb; 32]));
        assert!(derived[1].1.is_pq());
        assert_eq!(derived[1].1.transaction_index(), 5);
    }

    #[test]
    fn implied_events_skips_unindexed_op_return_and_empty_outputs() {
        for script in [vec![], vec![0x6a; 35]] {
            let record = sample_record(script);
            let derived = synthetic_events(1, &[record]).unwrap();
            assert_eq!(derived.len(), 1);
            assert!(matches!(derived[0].1, TransparentEvent::Spend(_)));
        }
    }
}
