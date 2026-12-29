//! Exercise the v5 packed journal with the wallet library's compiled event codec.
use transparent_shared::journal::{
    format::{JournalMode, V5_STORE_VERSION},
    packed::PackedJournalStore,
};
use zakura_pir_protocol::transparent::{
    events::{
        FeeState, ReceiveEvent, TransactionMetadata, TransparentEvent, Txid, EVENT_BYTES,
        MAX_EVENT_BYTES,
    },
    filter::{BlockHash, LookupKey},
};

#[test]
fn journal_round_trips_typed_keys_and_variable_length_events() {
    assert_eq!(V5_STORE_VERSION, 5);
    let dir = tempfile::tempdir().unwrap();
    let pq = LookupKey::pq(0, 1, [7; 32]);
    let keys = [
        LookupKey::legacy(vec![0x51; 2_000_000]),
        LookupKey::legacy(pq.raw_bytes().to_vec()),
        pq,
    ];
    let mut events = Vec::new();
    for (i, key) in keys.into_iter().enumerate() {
        let event = TransparentEvent::Receive(ReceiveEvent {
            metadata: (i != 0).then_some(TransactionMetadata {
                fee: FeeState::Exact(2_100_000_000_000_000),
                transparent_input_count: u32::MAX,
                has_shielded_components: true,
            }),
            height: 0,
            txid: Txid([i as u8 + 1; 32]),
            transaction_index: i as u16,
            output_index: 0,
            value: 1,
            coinbase: false,
            pq: key.is_pq(),
        });
        let length = event.to_bytes().unwrap().len();
        assert!((EVENT_BYTES..=MAX_EVENT_BYTES).contains(&length));
        assert_eq!(length == EVENT_BYTES, i == 0);
        events.push((key, event));
    }
    let mut journal =
        PackedJournalStore::open(dir.path(), "test", 0, JournalMode::EventsOnly).unwrap();
    journal
        .append_events_block(0, BlockHash::from_internal_bytes([5; 32]), &events)
        .unwrap();
    journal.commit().unwrap();
    drop(journal);
    let journal = PackedJournalStore::open_existing(dir.path()).unwrap();
    assert_eq!(journal.events_at(0).unwrap().unwrap(), events);
    assert!(dir.path().join("segments").join("seg-000000.bin").exists());
}
