//! Direct-addressed PKI table geometry (`DataEntry`, `1,220 B`, 6 slots/row, 24,576 keys/table)
//! and Payment Discovery table geometry (`DiscoveryEntry`, `1,132 B`, 7 slots/row, 268 B trailing
//! zero pad, lossless canonical overflow payload encoding & verification).

mod discovery_entry;
mod discovery_row;
mod discovery_tag;
mod overflow;
mod registry_entry;
mod registry_row;

pub use discovery_entry::{
    encode_discovery_action, encode_discovery_action_into, encode_padded_base_kem_action,
    encode_padded_base_kem_action_into, parse_discovery_action, DiscoveryActionOutcome,
    DiscoveryEntry, DiscoveryPayloadRef,
};
pub use discovery_row::{
    decode_discovery_row, encode_discovery_row, verify_discovery_row_zero_padding,
    verify_discovery_table_zero_padding, DecodedDiscoveryRow,
};
pub use discovery_tag::{
    discovery_row_index, discovery_session_id, is_discovery_span_sealed, DiscoveryTag,
};
pub use overflow::{decode_discovery_overflow, encode_discovery_overflow};
pub use registry_entry::{DataEntry, SlotAddress};
pub use registry_row::{
    decode_data_row, decode_row_entry, encode_data_row, row_occupied_slots_count,
    verify_row_zero_padding, verify_table_zero_padding, write_data_entry_slot, DecodedRow,
};
