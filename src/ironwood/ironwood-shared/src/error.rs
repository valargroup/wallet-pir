//! Structured error types for Ironwood PKI and Payment Discovery PIR protocol,
//! framing, URI decoding, PIR execution, and client verification.

use thiserror::Error;

/// Errors returned when validating untrusted Ironwood protocol encodings,
/// rows, maps, or cryptographic commitments.
#[derive(Clone, Eq, PartialEq, Debug, Error)]
pub enum ProtocolError {
    /// Byte slice length did not match the expected fixed protocol size.
    #[error("invalid length for {context}: expected {expected_bytes} bytes, got {actual_bytes}")]
    InvalidLength {
        /// Human-readable label of the wire object being parsed.
        context: &'static str,
        /// Exact byte length required by the protocol specification.
        expected_bytes: u32,
        /// Actual observed byte length.
        actual_bytes: u64,
    },

    /// ML-KEM-1024 encapsulation key failed the FIPS 203 §7.2 modulus check (`coeff >= 3,329`).
    #[error(
        "invalid ML-KEM-1024 encapsulation key: coefficient {coeff_index} is {coeff_value} >= 3329"
    )]
    InvalidMlKemModulus {
        /// Zero-based index (`0..1,024`) of the first invalid 12-bit coefficient.
        coeff_index: u32,
        /// Out-of-range 12-bit coefficient value (`>= 3,329`).
        coeff_value: u16,
    },

    /// Registration batch received zero keys or more than `BUNDLE_REGISTRATION_ACTIONS_MAX` keys.
    #[error("invalid registration bundle count: {actions_count} (must be 1..=8)")]
    InvalidBundleActionCount {
        /// Actual number of registration actions provided.
        actions_count: u64,
    },

    /// Canonical sorted registration bundle contained duplicate key digests.
    #[error("duplicate key digest at registration action index {duplicate_index}")]
    DuplicateRegistrationKey {
        /// Input index of the duplicate registration key.
        duplicate_index: u32,
    },

    /// Canonical lowercase hexadecimal decoding failed.
    #[error("invalid canonical hex string for {context}")]
    InvalidHex {
        /// Human-readable label of the hex field being parsed.
        context: &'static str,
    },

    /// Bech32m textual short receiver encoding/decoding failed.
    #[error("invalid textual short receiver: {reason}")]
    InvalidTextualReceiver {
        /// Detailed explanation of the Bech32m encoding/decoding failure.
        reason: String,
    },

    /// Direct-addressed slot coordinates overflowed `u32` rank range or exceeded table bounds.
    #[error("invalid slot address: table={table_index}, row={row_index}, slot={slot_index}")]
    InvalidSlotAddress {
        /// Table index component of the rejected slot address.
        table_index: u32,
        /// Row index component of the rejected slot address.
        row_index: u32,
        /// Slot index component of the rejected slot address.
        slot_index: u32,
    },

    /// Requested slot index is unoccupied according to `table.entries_count`.
    #[error("slot {slot_index} is unoccupied (row has {occupied_slots_count} occupied slots)")]
    SlotUnoccupied {
        /// Requested slot index within the row.
        slot_index: u32,
        /// Number of occupied slots in that row.
        occupied_slots_count: u32,
    },

    /// Negative-space check failed: unused slot or trailing row padding contained a non-zero byte.
    #[error("non-zero padding byte 0x{byte_value:02x} at row byte offset {byte_offset}")]
    NonZeroPadding {
        /// Byte offset within the 8,192-byte row where a non-zero byte appeared.
        byte_offset: u32,
        /// Observed non-zero padding byte value.
        byte_value: u8,
    },

    /// Table entry count violated geometry invariants (`> 20,480`).
    #[error("invalid table entries count {entries_count} (max 20480)")]
    InvalidTableEntriesCount {
        /// Observed out-of-range table entry count.
        entries_count: u32,
    },

    /// Discovery row count exceeded `DISCOVERY_ROW_ENTRIES_COUNT_MAX` (`4`).
    #[error("invalid discovery row entries count {entries_count} (max 4)")]
    InvalidDiscoveryRowCount {
        /// Observed out-of-range discovery row occupancy count.
        entries_count: u32,
    },

    /// Bucket overflowed beyond `DISCOVERY_MAX_SEGMENTS` (`8`).
    #[error("discovery bucket {bucket} exceeded maximum {max_segments} segments")]
    DiscoveryMaxSegmentsExceeded {
        /// Bucket index that overflowed.
        bucket: u32,
        /// Configured segment cap (`8`).
        max_segments: u32,
    },

    /// Discovery row or scope entries violated canonical ascending ordering or zero-tag ban.
    #[error("non-canonical discovery ordering or tag: {reason}")]
    DiscoveryNonCanonicalOrder {
        /// Description of the ordering or tag violation.
        reason: &'static str,
    },

    /// Discovery segment descriptor violated bucket, segment, or seed invariants.
    #[error("invalid discovery segment descriptor: {reason}")]
    InvalidDiscoverySegment {
        /// Description of the invalid segment invariant.
        reason: &'static str,
    },

    /// Entry `rank_index` did not match its direct-addressed `(table, row, slot)` position.
    #[error("rank index mismatch: expected {expected_rank_index}, found {actual_rank_index}")]
    RankIndexMismatch {
        /// Rank index implied by the slot's physical table coordinates.
        expected_rank_index: u32,
        /// Rank index encoded inside the slot payload.
        actual_rank_index: u32,
    },

    /// Cryptographic digest or commitment verification failed.
    #[error("digest mismatch during {context}")]
    DigestMismatch {
        /// Context identifying which commitment failed verification.
        context: &'static str,
    },

    /// Canonical map JSON failed deserialization, canonicality, or `X-Map-Sha256` verification.
    #[error("invalid map document JSON: {reason}")]
    InvalidMapJson {
        /// Reason the map JSON failed parsing or canonicality checks.
        reason: String,
    },

    /// Map document violated a structural, contiguity, or protocol invariant.
    #[error("invalid map invariant: {reason}")]
    InvalidMapInvariant {
        /// Description of the violated map invariant.
        reason: &'static str,
    },

    /// Map document failed genesis hash, anchor hash, or freshness window validation.
    #[error("stale or mismatched map document: {reason}")]
    MapFreshnessError {
        /// Description of the freshness or chain-binding mismatch.
        reason: &'static str,
    },

    /// NU9 Ironwood opaque payload length violated `payload_len == OPAQUE_PAYLOAD_LEN (1,600)`.
    #[error("invalid NU9 opaque payload length {payload_len} (must be 1600)")]
    InvalidOpaquePayloadLength {
        /// Observed invalid opaque payload entry length.
        payload_len: u32,
    },

    /// NU9 Ironwood opaque payload bundle failed validation.
    #[error("invalid opaque payload bundle: {reason}")]
    InvalidOpaquePayloadBundle {
        /// Description of the bundle invariant violation.
        reason: &'static str,
    },

    /// Outgoing `outCiphertext` AEAD authentication or decryption failed.
    #[error("outgoing ciphertext authentication failed")]
    OutgoingDecryptionFailed,
}

/// Errors returned by native P8 or mock PIR backends, wire framing, and scratch pool management.
#[derive(Clone, Eq, PartialEq, Debug, Error)]
pub enum PirError {
    /// Underlying protocol validation error.
    #[error(transparent)]
    Protocol(#[from] ProtocolError),

    /// Configuration value violated static bounds.
    #[error("invalid PIR configuration: {reason}")]
    InvalidConfig {
        /// Description of the violated configuration bound.
        reason: &'static str,
    },

    /// Raw table byte slice did not equal `TABLE_BYTES` (32 MiB).
    #[error("invalid table rows length: expected {expected_bytes} bytes, got {actual_bytes}")]
    InvalidRowsLength {
        /// Expected 32 MiB raw table size.
        expected_bytes: u32,
        /// Actual byte length supplied.
        actual_bytes: u64,
    },

    /// Public setup blob did not equal `P8_PUBLIC_SETUP_BYTES` (45,056 B).
    #[error("invalid public setup length: expected {expected_bytes} bytes, got {actual_bytes}")]
    InvalidPublicSetupLength {
        /// Expected `45,056`-byte native P8 public setup size.
        expected_bytes: u32,
        /// Actual byte length supplied.
        actual_bytes: u64,
    },

    /// Query or reply wire frame violated length, magic, or echoed header checks.
    #[error("invalid PIR query frame: {reason}")]
    InvalidQueryFrame {
        /// Description of the framing error.
        reason: &'static str,
    },

    /// HTTP request body exceeded maximum query frame size (`HTTP 413`).
    #[error("payload too large: max {max_bytes} bytes, got {actual_bytes}")]
    PayloadTooLarge {
        /// Maximum permitted payload length in bytes.
        max_bytes: u32,
        /// Actual observed payload length in bytes.
        actual_bytes: u64,
    },

    /// Row index exceeded `TABLE_ROWS_COUNT` (`0..4,096`).
    #[error("row index {row_index} out of bounds (max 4095)")]
    RowIndexOutOfBounds {
        /// Out-of-bounds row index requested.
        row_index: u32,
    },

    /// Concurrency scratch pool exhausted (`HTTP 429`).
    #[error("too many concurrent PIR evaluations")]
    TooManyRequests,

    /// Underlying cryptographic PIR engine or RNG failure.
    #[error("PIR engine error: {reason}")]
    Engine {
        /// Diagnostic error message from the PIR backend or OS RNG.
        reason: String,
    },
}

/// Errors returned when encoding or decoding ZIP 321 `req-pqek` payment request URIs.
#[derive(Clone, Eq, PartialEq, Debug, Error)]
pub enum UriError {
    /// URI exceeds the maximum accepted byte length.
    #[error("URI length {actual_bytes} exceeds maximum {max_bytes}")]
    UriTooLong {
        /// Actual byte length of the URI string.
        actual_bytes: u64,
        /// Maximum permitted URI length in bytes.
        max_bytes: u32,
    },

    /// URI does not start with the canonical `zcash:` scheme.
    #[error("URI must begin with canonical 'zcash:' scheme")]
    InvalidScheme,

    /// Address segment is empty, too long, or contains disallowed characters.
    #[error("invalid Zcash address in URI")]
    InvalidAddress,

    /// URI contains a `#` fragment, whitespace, or ASCII control characters.
    #[error("URI contains forbidden control, whitespace, or fragment character")]
    ForbiddenCharacter,

    /// URI has no query section or no `req-pqek` parameter.
    #[error("URI is missing required 'req-pqek' parameter")]
    MissingReqPqek,

    /// Query string contains too many parameters.
    #[error("URI query contains more than {max_params} parameters")]
    TooManyQueryParams {
        /// Maximum permitted number of query parameters.
        max_params: u32,
    },

    /// A query item is missing `=` or has an empty parameter name.
    #[error("malformed query parameter")]
    MalformedQueryParam,

    /// The same query parameter name appears more than once.
    #[error("duplicate query parameter '{name}'")]
    DuplicateQueryParam {
        /// Repeated query parameter name.
        name: String,
    },

    /// Encountered an unrecognized ZIP 321 `req-*` parameter (must fail closed).
    #[error("unsupported required ZIP 321 parameter '{name}'")]
    UnsupportedRequiredParam {
        /// Unrecognized `req-*` parameter name.
        name: String,
    },

    /// `req-pqek` value does not have the exact 2,091-character unpadded Base64url length.
    #[error("invalid req-pqek character length: expected {expected_chars}, got {actual_chars}")]
    InvalidReqPqekLength {
        /// Exact required Base64url character count (`2,091`).
        expected_chars: u32,
        /// Observed character count.
        actual_chars: u64,
    },

    /// `req-pqek` or `memo` is not canonical unpadded Base64url.
    #[error("invalid unpadded Base64url encoding in '{param}'")]
    InvalidBase64Url {
        /// Parameter name (`"req-pqek"` or `"memo"`) that failed decoding.
        param: &'static str,
    },

    /// Decoded `ek` fails length or FIPS 203 §7.2 modulus validation.
    #[error("invalid ML-KEM-1024 encapsulation key: {0}")]
    InvalidEncapsulationKey(#[from] ProtocolError),

    /// `amount` parameter violates ZIP 321 decimal ZEC formatting or supply bounds.
    #[error("invalid ZIP 321 amount '{value}'")]
    InvalidAmount {
        /// Rejected decimal amount string.
        value: String,
    },

    /// Decoded `memo` exceeds the 512-byte Zcash memo field limit.
    #[error("memo length {actual_bytes} exceeds maximum {max_bytes} bytes")]
    MemoTooLong {
        /// Actual decoded memo byte length.
        actual_bytes: u64,
        /// Maximum permitted memo byte length (`512`).
        max_bytes: u32,
    },
}

/// Errors returned by fail-closed client lookup and discovery verification helpers.
#[derive(Clone, Eq, PartialEq, Debug, Error)]
pub enum ClientError {
    /// Underlying protocol validation error.
    #[error(transparent)]
    Protocol(#[from] ProtocolError),

    /// Underlying PIR framing or decryption error.
    #[error(transparent)]
    Pir(#[from] PirError),

    /// Queried `rank_index` is not yet confirmed in the verified registry map.
    #[error("rank {rank_index} not confirmed (map total_entries_count={total_entries_count})")]
    RankNotConfirmed {
        /// Queried receiver rank index.
        rank_index: u32,
        /// Total confirmed entries advertised by the verified map.
        total_entries_count: u64,
    },

    /// Target table index is absent from the verified registry map.
    #[error("registry table {table_index} not found in map")]
    TableNotFound {
        /// Missing PKI table index.
        table_index: u32,
    },

    /// Target discovery span (`epoch_id`) is absent from the verified discovery map.
    #[error("discovery epoch {epoch_id} not found in map")]
    EpochNotFound {
        /// Missing discovery span epoch identifier.
        epoch_id: u32,
    },

    /// Verified public setup SHA-256 did not match the map descriptor commitment.
    #[error("public setup SHA-256 does not match map descriptor")]
    PublicSetupDigestMismatch,

    /// Reply count did not match the number of segment queries prepared for the bucket.
    #[error("segment reply count {actual} does not match expected {expected}")]
    SegmentReplyCountMismatch {
        /// Number of segment queries issued.
        expected: usize,
        /// Number of replies supplied.
        actual: usize,
    },

    /// Discovered entry block height fell outside the advertised span `[start_height, end_height]`.
    #[error("discovery entry height {height} outside span [{start_height}, {end_height}]")]
    EntryHeightOutOfSpan {
        /// Block height carried by the decoded discovery entry.
        height: u32,
        /// Inclusive start height of the queried discovery span.
        start_height: u32,
        /// Inclusive end height of the queried discovery span.
        end_height: u32,
    },

    /// Fetched map chunk SHA-256 did not match `chunk_sha256s[chunk_id]` in the map head.
    #[error("map chunk {chunk_id} SHA-256 does not match map head commitment")]
    ChunkDigestMismatch {
        /// Chunk index that failed verification.
        chunk_id: u32,
    },
}
