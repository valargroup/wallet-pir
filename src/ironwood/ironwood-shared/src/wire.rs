//! Canonical `/registry/v1/map` and `/discovery/v1/map` wire documents, publication tick
//! helpers, freshness validation (3 inclusive confirmations), HTTP header constants, and
//! 52-byte `ZKP1` / `ZDQ1` PIR query/reply framing.

mod common;
mod discovery_epoch;
mod discovery_map;
mod query_frame;
mod registry_map;

pub use common::{
    is_publish_tick, latest_publish_anchor, vec_hex32, ApiErrorBody, TableState,
    CACHE_CONTROL_IMMUTABLE, CACHE_CONTROL_NO_STORE, HEADER_MAP_SHA256,
};
pub use discovery_epoch::{DiscoveryEpochDescriptor, DiscoverySegmentDescriptor};
#[cfg(feature = "store")]
pub(crate) use discovery_map::validate_discovery_epoch_sequence;
pub use discovery_map::{
    build_discovery_map_and_chunks, DiscoveryMapChunkDocument, DiscoveryMapDocument,
    DiscoveryMapDocumentParams,
};
pub use query_frame::{
    encode_discovery_query_frame, encode_discovery_reply_frame, encode_query_request,
    encode_query_response, parse_discovery_query_frame, parse_discovery_reply_frame,
    parse_query_request, parse_query_response, DiscoveryQueryHeader, QueryHeader,
    DISCOVERY_QUERY_MAGIC, QUERY_HEADER_BYTES, QUERY_MAGIC_BYTES, QUERY_NONCE_BYTES,
};
#[cfg(feature = "store")]
pub(crate) use registry_map::validate_registry_table_sequence;
pub use registry_map::{
    build_registry_map_and_chunks, encode_rank_index, lookup_rank_in_index, MapDocument,
    MapDocumentParams, RankLookupResponse, RegistryMapChunkDocument, RegistryMapDocument,
    RegistryMapDocumentParams, TableDescriptor, REGISTRY_MAX_TOTAL_ENTRIES,
};
