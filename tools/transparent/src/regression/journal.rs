//! Use the publisher's read-only v5 packed journal view. The regression reducer
//! computes expected wallet state independently of the wallet client.
pub use transparent_shared::journal::packed::PackedJournalStore as EventStore;

#[cfg(test)]
mod tests {
    use super::*;
    use transparent_events::TransparentEvent;
    use transparent_shared::journal::format::JournalMode;
    use zakura_pir_protocol::transparent::{
        events as transparent_events,
        filter::{BlockHash, LookupKey, ScriptBytes, PQ_LOOKUP_KEY_BYTES},
    };

    #[test]
    fn reads_journal_v5_legacy_and_pq_records_and_rejects_kind_mismatch() {
        let dir = tempfile::tempdir().unwrap();
        let legacy_event = TransparentEvent::Receive(transparent_events::ReceiveEvent {
            metadata: None,
            height: 0,
            txid: transparent_events::Txid([1; 32]),
            transaction_index: 0,
            output_index: 0,
            value: 10,
            coinbase: true,
            pq: false,
        });
        let pq_event = TransparentEvent::Receive(transparent_events::ReceiveEvent {
            metadata: None,
            height: 0,
            txid: transparent_events::Txid([1; 32]),
            transaction_index: 0,
            output_index: 1,
            value: 20,
            coinbase: true,
            pq: true,
        });
        let pq_key = LookupKey::pq(0, 1, [0x42; 32]);
        // Use a 34-byte legacy script so pairing it with a PQ event exercises
        // the kind/flag invariant rather than failing a length check first.
        let legacy_key = LookupKey::Legacy(ScriptBytes::new(vec![0x51; PQ_LOOKUP_KEY_BYTES]));

        let mut writer = EventStore::open(dir.path(), "test", 0, JournalMode::EventsOnly).unwrap();
        writer
            .append_events_block(
                0,
                BlockHash::from_internal_bytes([0; 32]),
                &[
                    (legacy_key.clone(), legacy_event),
                    (pq_key.clone(), pq_event),
                ],
            )
            .unwrap();
        writer.commit().unwrap();
        drop(writer);

        let store = EventStore::open_existing(dir.path()).unwrap();
        let read = store.events_at(0).unwrap().unwrap();
        assert_eq!(
            read,
            vec![(legacy_key.clone(), legacy_event), (pq_key, pq_event)]
        );

        // Pairing a 34-byte legacy key with a PQ event must fail the kind/flag
        // check immediately at write time.
        let mut bad_pq_event = pq_event;
        if let TransparentEvent::Receive(ref mut recv) = bad_pq_event {
            recv.height = 1;
        }
        let mut bad_writer =
            EventStore::open(dir.path(), "test", 0, JournalMode::EventsOnly).unwrap();
        let err = bad_writer
            .append_events_block(
                1,
                BlockHash::from_internal_bytes([1; 32]),
                &[(legacy_key, bad_pq_event)],
            )
            .unwrap_err();
        assert!(
            err.to_string().contains("disagrees with event PQ flag"),
            "unexpected error: {err:#}"
        );
    }
}
