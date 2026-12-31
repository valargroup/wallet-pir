//! Direct-addressed PKI table geometry (`DataEntry`, `1,604 B`, 5 slots/row, 20,480 keys/table)
//! and Payment Discovery `4k8` bucket-row segment table geometry (`DiscoveryEntry`,
//! `1,858 B`, 4 slots/row, `760 B` trailing zero pad, `MAX_SEGMENTS = 8`).

mod bucket_table;
mod discovery_entry;
mod discovery_row;
mod discovery_tag;
mod registry_entry;
mod registry_row;

pub use bucket_table::{
    build_discovery_scope_tables, decode_spill_file, discovery_bucket_index,
    discovery_bucket_of_hash, discovery_n_buckets_for, discovery_placement_hash,
    discovery_row_index, discovery_row_of_hash, discovery_segment_session_id,
    BuiltDiscoveryScopeTables, BuiltDiscoverySegment,
};
pub use discovery_entry::{
    encode_discovery_action, encode_discovery_action_into, encode_padded_base_kem_action,
    encode_padded_base_kem_action_into, kem_ciphertext_avoids_reserved_prefix,
    parse_discovery_action, DiscoveryActionOutcome, DiscoveryCompactContext, DiscoveryEntry,
    DiscoveryPayloadRef,
};
pub use discovery_row::{
    decode_discovery_row, encode_discovery_row, verify_discovery_row_zero_padding,
    verify_discovery_table_zero_padding, DecodedDiscoveryRow,
};
pub use discovery_tag::{is_discovery_span_sealed, DiscoveryLookup, DiscoveryTag};
pub use registry_entry::{DataEntry, SlotAddress};
pub use registry_row::{
    decode_data_row, decode_row_entry, encode_data_row, row_occupied_slots_count,
    verify_row_zero_padding, verify_table_zero_padding, write_data_entry_slot, DecodedRow,
};
