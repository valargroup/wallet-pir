//! Protocol constants, wire sizes, domain separators, operational bounds,
//! and compile-time structural invariants for Ironwood PKI and Payment Discovery PIR.

// ---------------------------------------------------------------------------
// Cryptographic & wire sizes (bytes)
// ---------------------------------------------------------------------------

/// FIPS 203 ML-KEM-768 encapsulation key length in bytes (`384 * 3 + 32`).
pub const KEY_BYTES: u32 = 1_184;
/// FIPS 203 ML-KEM-1024 encapsulation key length in bytes (`384 * 4 + 32`).
pub const ML_KEM_1024_KEY_BYTES: u32 = 1_568;
/// FIPS 203 ML-KEM-768 ciphertext length in bytes.
pub const KEM_CIPHERTEXT_BYTES: u32 = 1_088;
/// FIPS 203 ML-KEM shared secret length in bytes.
pub const KEM_SHARED_SECRET_BYTES: u32 = 32;
/// Ironwood receiver diversifier `d` length in bytes.
pub const DIVERSIFIER_BYTES: u32 = 11;
/// Ironwood diversified transmission key `pk_d` length in bytes.
pub const PK_D_BYTES: u32 = 32;
/// Canonical Ironwood receiver length in bytes (`d(11) || pk_d(32)`).
pub const RECEIVER_BYTES: u32 = 43;
/// SHA-256 digest length in bytes.
pub const DIGEST_BYTES: u32 = 32;
/// Canonical rank index wire width in bytes (`u32` little-endian).
pub const RANK_INDEX_BYTES: u32 = 4;
/// Short PQ receiver length in bytes (`receiver(43) || digest(32) || rank_index(4)`).
pub const SHORT_RECEIVER_BYTES: u32 = 79;
/// Fixed PIR row width in bytes (native P8 `reinspiring` profile).
pub const ROW_BYTES: u32 = 8_192;

// ---------------------------------------------------------------------------
// Short PQ receiver Bech32m human-readable parts (P3: UTF-8 textual encoding)
// ---------------------------------------------------------------------------

/// Mainnet Bech32m HRP for UTF-8 textual short PQ receivers.
pub const SHORT_RECEIVER_HRP_MAINNET: &str = "upq";
/// Testnet Bech32m HRP for UTF-8 textual short PQ receivers.
pub const SHORT_RECEIVER_HRP_TESTNET: &str = "utestpq";
/// Regtest Bech32m HRP for UTF-8 textual short PQ receivers.
pub const SHORT_RECEIVER_HRP_REGTEST: &str = "uregtestpq";

// ---------------------------------------------------------------------------
// ML-KEM-768 FIPS 203 §7.2 encapsulation key modulus bounds
// ---------------------------------------------------------------------------

/// ML-KEM prime modulus `q = 3,329` from FIPS 203.
pub const ML_KEM_MODULUS_Q: u16 = 3_329;
/// Module rank `k = 3` for ML-KEM-768.
pub const ML_KEM_768_POLYS_COUNT: u32 = 3;
/// Polynomial degree `n = 256` coefficients per polynomial in ML-KEM.
pub const ML_KEM_POLY_COEFFS_COUNT: u32 = 256;
/// Total 12-bit coefficients in an ML-KEM-768 encapsulation key (`3 * 256 = 768`).
pub const ML_KEM_768_COEFFS_COUNT: u32 = 768;
/// Byte length of `ByteEncode_12(t_hat)` in an ML-KEM-768 encapsulation key (`768 * 12 / 8`).
pub const ML_KEM_768_POLY_BYTES: u32 = 1_152;
/// Byte length of the public seed `rho` appended to `t_hat`.
pub const ML_KEM_768_SEED_BYTES: u32 = 32;

// ---------------------------------------------------------------------------
// NU9 Opaque Action Payloads for Ironwood (`vOpaquePayloads`) & economic bounds
// ---------------------------------------------------------------------------

/// Magic header for NU9 v1 per-action PKI key registration (`"ZKR1" || ek`).
pub const REGISTRATION_MAGIC: [u8; 4] = *b"ZKR1";
/// Registration action header width in bytes (`"ZKR1"` magic only).
pub const REGISTRATION_HEADER_BYTES: u32 = 4;
/// Exact byte length of one valid `ZKR1` registration action (`4 + 1,184`).
pub const REGISTRATION_ACTION_BYTES: u32 = 1_188;
/// NU9 consensus per-Ironwood-action cap on `vOpaquePayloads[i]`.
pub const ACTION_OPAQUE_BYTES_MAX: u32 = 2_048;
/// Alias matching `Opaque Action Payloads for Ironwood` `MAX_OPAQUE_PAYLOAD_LEN`.
pub const MAX_OPAQUE_PAYLOAD_LEN: u32 = ACTION_OPAQUE_BYTES_MAX;
/// ZIP 248 Ironwood `bundleType` identifier.
pub const IRONWOOD_BUNDLE_TYPE: u32 = 4;
/// Regtest placeholder `bundleVariant` for NU9 Opaque Action Payloads for Ironwood.
pub const IRONWOOD_OPAQUE_PAYLOAD_VARIANT_REGTEST: u32 = 2;
/// Regtest placeholder NU9 consensus branch ID.
pub const NU9_BRANCH_ID_REGTEST: u32 = 0x3d9f_4c21;
/// ZIP 218 per-block Ironwood action limit (`OrchardProtocolBlockActionLimit`).
pub const ZIP218_BLOCK_ACTIONS_MAX: u32 = 330;
/// Worst-case NU9 opaque action payload bytes per block under ZIP 218 (`330 * 2,048 = 675,840 B`).
pub const ZIP218_BLOCK_OPAQUE_PAYLOAD_BYTES_MAX: u32 =
    ZIP218_BLOCK_ACTIONS_MAX * MAX_OPAQUE_PAYLOAD_LEN;
/// ZIP 317 opaque action payload fee quantum in bytes (`1 + ceil(payload_len / 500)` per action).
pub const ZIP317_OPAQUE_PAYLOAD_CHUNK_BYTES: u32 = 500;
/// ZIP 317 marginal fee per logical action in zatoshis.
pub const ZIP317_MARGINAL_FEE_ZAT: u64 = 1_000;
/// BLAKE2b-256 16-byte personalization for hashing one `vOpaquePayloads[i]` entry
/// (wire-compatible with NU9 Variant 2 binary encoding).
pub const OPAQUE_PAYLOAD_ENTRY_HASH_PERSONALIZATION: [u8; 16] = *b"ZTxIdIrnDlvEHash";
/// BLAKE2b-256 16-byte personalization for the NU9 Variant 2 opaque payload bundle digest
/// (wire-compatible with NU9 Variant 2 binary encoding).
pub const OPAQUE_PAYLOAD_DIGEST_PERSONALIZATION: [u8; 16] = *b"ZTxIdIrnDlvrHash";
/// Maximum `ZKR1` registration actions batched into one NU9 Ironwood bundle.
pub const BUNDLE_REGISTRATION_ACTIONS_MAX: u32 = 8;
/// Optional per-block `ZKR1` cap (`32 KiB/block`).
pub const BLOCK_OPAQUE_BYTES_MAX: u32 = 32_768;

// ---------------------------------------------------------------------------
// Payment Discovery (prefix-free `opaquePayloadLen = 1,120`) & PIR geometry bounds
// ---------------------------------------------------------------------------

/// Exact byte length of a base ML-KEM-768 payment action without Discovery PIR metadata (`kem_ct`).
pub const BASE_ML_KEM_ACTION_BYTES: u32 = KEM_CIPHERTEXT_BYTES;
/// Truncated discovery tag length in bytes (`128`-bit tag).
pub const DISCOVERY_TAG_BYTES: u32 = 16;
/// Encrypted note/recovery hint length in bytes carried alongside `kem_ct` (`128`-bit hint).
pub const DISCOVERY_HINT_BYTES: u32 = 16;
/// Trailing metadata / random-filler byte width appended after `kem_ct` in `1,120`-byte bundles
/// (`tag(16) || hint(16)` or 32 random filler bytes).
pub const DISCOVERY_TRAILING_METADATA_BYTES: u32 = DISCOVERY_TAG_BYTES + DISCOVERY_HINT_BYTES;
/// Exact byte length of one prefix-free discovery entry (`kem_ct(1,088) || tag(16) || hint(16)`).
pub const DISCOVERY_ACTION_BYTES: u32 = 1_120;
/// Width of block height, tx index, and action index fields in `DiscoveryEntry` (`u32 LE` each).
pub const DISCOVERY_COORD_BYTES: u32 = 4;
/// Fixed PIR discovery entry size in bytes:
/// `kem_ct(1,088) || tag(16) || hint(16) || height(4) || tx_index(4) || action_index(4)`.
pub const DISCOVERY_ENTRY_BYTES: u32 = 1_132;
/// Maximum discovery entries packed into one 8,192 B row (`7 * 1,132 = 7,924 B`).
pub const DISCOVERY_ROW_ENTRIES_COUNT_MAX: u32 = 7;
/// Byte span of the 7 entry slots in one discovery row (`7 * 1,132 = 7,924`).
pub const DISCOVERY_ROW_ENTRIES_BYTES: u32 = 7_924;
/// Mandatory trailing zero-padding byte count per discovery row (`8,192 - 7,924 = 268`).
pub const DISCOVERY_ROW_PADDING_BYTES: u32 = 268;
/// Target indexed discovery actions (including overflow) that seals the current adaptive span.
pub const DISCOVERY_SPAN_ENTRIES_TARGET: u32 = 10_000;
/// Maximum consecutive blocks in one adaptive Discovery PIR span (1 day at 25 s spacing).
pub const DISCOVERY_SPAN_BLOCKS_MAX: u32 = 3_456;
/// Hard upper bound on total valid discovery entries (accepted + overflow) in one span.
pub const DISCOVERY_SPAN_ENTRIES_HARD_MAX: u32 =
    DISCOVERY_SPAN_ENTRIES_TARGET + ZIP218_BLOCK_ACTIONS_MAX - 1;
/// Hard byte cap on one span's serialized public overflow list (`10,329 * 1,132 = 11,692,428 B`).
pub const DISCOVERY_OVERFLOW_BYTES_MAX: u32 =
    DISCOVERY_SPAN_ENTRIES_HARD_MAX * DISCOVERY_ENTRY_BYTES;
/// BLAKE2b-256 16-byte personalization for deriving an account's network-scoped ML-KEM root key.
pub const KEM_ROOT_DERIVATION_PERSONALIZATION: [u8; 16] = *b"Zcash_Irn_KEMRot";
/// BLAKE2b-512 16-byte personalization for deriving 64-byte FIPS 203 `(d, z)` per-address seeds.
pub const KEM_KEY_DERIVATION_PERSONALIZATION: [u8; 16] = *b"Zcash_Irn_KEMKey";

// ---------------------------------------------------------------------------
// Fixed PKI PIR table geometry (native P8 reinspiring profile: 32 MiB raw)
// ---------------------------------------------------------------------------

/// Number of rows in one fixed-geometry PIR data table.
pub const TABLE_ROWS_COUNT: u32 = 4_096;
/// Raw byte size of one PIR data table (`4,096 * 8,192 = 32 MiB`).
pub const TABLE_BYTES: u32 = 33_554_432;
/// Fixed self-verifying PKI data entry size in bytes (`digest(32) || ek(1,184) || rank_index(4)`).
pub const DATA_ENTRY_BYTES: u32 = 1_220;
/// Maximum PKI entries packed into one 8,192 B row (`7,320 B` entries + `872 B` strict `0x00` pad).
pub const DATA_ROW_ENTRIES_COUNT_MAX: u32 = 6;
/// Byte span of the 6 entry slots in one PKI data row (`6 * 1,220 = 7,320`).
pub const DATA_ROW_ENTRIES_BYTES: u32 = 7_320;
/// Mandatory trailing zero-padding byte count per PKI data row (`8,192 - 7,320 = 872`).
pub const DATA_ROW_PADDING_BYTES: u32 = 872;
/// Maximum PKI entries stored in one 32 MiB PIR data table (`4,096 * 6 = 24,576`).
pub const DATA_TABLE_ENTRIES_COUNT_MAX: u32 = 24_576;

// ---------------------------------------------------------------------------
// Native P8 PIR wire sizes (bytes)
// ---------------------------------------------------------------------------

/// Native P8 public setup payload size in bytes.
pub const P8_PUBLIC_SETUP_BYTES: u32 = 45_056;
/// Native P8 framed encrypted query request payload size in bytes (`52 + 28,160`).
pub const P8_QUERY_REQUEST_BYTES: u32 = 28_212;
/// Native P8 framed encrypted query reply payload size in bytes (`52 + 10,240`).
pub const P8_QUERY_REPLY_BYTES: u32 = 10_292;
/// Unframed native P8 encrypted query payload size (`28,212 - 52 = 28,160 B`).
pub const P8_RAW_QUERY_PAYLOAD_BYTES: u32 = 28_160;
/// Unframed native P8 encrypted reply payload size (`10,292 - 52 = 10,240 B`).
pub const P8_RAW_REPLY_PAYLOAD_BYTES: u32 = 10_240;

// ---------------------------------------------------------------------------
// Deterministic execution, confirmations, finality, and operational bounds
// ---------------------------------------------------------------------------

/// Blocks behind chain tip before anchoring (`anchor_height = tip_height - 2`),
/// yielding **3 inclusive confirmations** (inclusion block + 2 subsequent blocks).
pub const CONFIRMATION_DEPTH_BLOCKS: u32 = 2;
/// Inclusive confirmation count at `anchor_height = tip_height - CONFIRMATION_DEPTH_BLOCKS`.
pub const INCLUSIVE_CONFIRMATIONS_MIN: u32 = CONFIRMATION_DEPTH_BLOCKS + 1;
/// Unconditional deterministic publication cadence in blocks (`100 s` at 25 s blocks).
pub const PUBLISH_INTERVAL_BLOCKS: u32 = 4;
/// Finality depth matching Zebra `MAX_BLOCK_REORG_HEIGHT` (sealed tables are genuinely final).
pub const FINALITY_DEPTH_BLOCKS: u32 = 1_000;
/// Fixed ring buffer slot count (`FINALITY_DEPTH_BLOCKS + 1` keeps `h_common` inclusive).
pub const BLOCK_STATE_RING_SLOTS_COUNT: u32 = 1_001;
/// Publication retention ring capacity (`[active, previous]`).
pub const PUBLICATIONS_RETAINED_COUNT: u32 = 2;
/// Maximum mutable data tables that may differ across a 4-block publication boundary.
pub const MUTABLE_TABLES_DIFF_MAX: u32 = 2;
/// Bounded recovery replay budget per tick.
pub const REPLAY_BLOCKS_PER_TICK_MAX: u32 = 256;
/// Bounded concurrent in-flight PIR evaluations per query host.
pub const QUERY_CONCURRENCY_MAX: u32 = 16;

// ---------------------------------------------------------------------------
// Protocol identifiers and SHA-256 domain separators
// ---------------------------------------------------------------------------

/// Canonical PKI registry protocol identifier reported in `/registry/v1/map`.
pub const PROTOCOL_ID: &str = "ironwood-registry-pir-v1";
/// Canonical Payment Discovery protocol identifier reported in `/discovery/v1/map`.
pub const DISCOVERY_PROTOCOL_ID: &str = "ironwood-discovery-pir/v1";
/// Canonical native P8 PIR profile identifier reported in map documents.
pub const PROFILE_ID: &str = "reinspiring-two-mask-p8-g27x1-m22-dq28-r10-v1";
/// Domain separator for network-scoped ML-KEM-768 key digests.
pub const KEY_DIGEST_DOMAIN: &[u8] = b"zcash/ironwood/registry/v1/ek\0";
/// Domain separator for the sequential registry `running_hash`.
pub const RUNNING_HASH_DOMAIN: &[u8] = b"zcash/ironwood/registry/v1/hash\0";
/// Domain separator for content-addressed PKI PIR table `session_id` derivation.
pub const SESSION_ID_DOMAIN: &[u8] = b"zcash/ironwood/registry/v1/session\0";
/// Domain separator for off-chain-bound first-contact payment discovery tags.
pub const FIRST_CONTACT_TAG_DOMAIN: &[u8] = b"zcash/ironwood/discovery/v1/first-contact\0";
/// Domain separator for post-first-contact bilateral channel discovery tags.
pub const CHANNEL_TAG_DOMAIN: &[u8] = b"zcash/ironwood/discovery/v1/channel\0";
/// Domain separator for mapping `(genesis_hash, epoch_id, tag)` to a PIR row index.
pub const DISCOVERY_ROW_DOMAIN: &[u8] = b"zcash/ironwood/discovery/v1/row\0";
/// Domain separator for content-addressed Discovery PIR epoch `session_id` derivation.
pub const DISCOVERY_SESSION_ID_DOMAIN: &[u8] = b"zcash/ironwood/discovery/v1/session\0";

// ---------------------------------------------------------------------------
// Benefactor relay & onboarding constants
// ---------------------------------------------------------------------------

/// ZIP 317 conventional fee for 1 `ZKR1` action under the 500-byte opaque payload fee quantum
/// (`(1 + ceil(1,188 / 500)) * 1,000 = 4,000 zat`).
pub const SOLO_REGISTRATION_FEE_ZAT: u64 = 4 * ZIP317_MARGINAL_FEE_ZAT;
/// ZIP 317 conventional fee for a full 8-action `ZKR1` bundle (`32,000 zat`).
pub const FULL_BATCH_REGISTRATION_FEE_ZAT: u64 =
    BUNDLE_REGISTRATION_ACTIONS_MAX as u64 * SOLO_REGISTRATION_FEE_ZAT;
/// Minimum confirmations before displaying an everyday 79 B short PQ receiver.
pub const SHORT_ADDRESS_CONFIRMATIONS_MIN: u32 = 10;
/// Minimum confirmations matching finality depth for permanently printed QRs.
pub const PERMANENT_QR_CONFIRMATIONS_MIN: u32 = FINALITY_DEPTH_BLOCKS;
/// Default fixed queue capacity for benefactor relays.
pub const RELAY_QUEUE_ENTRIES_MAX: u32 = 1_024;
/// Minimum batch size to accumulate unless the hold deadline expires.
pub const RELAY_BATCH_ENTRIES_MIN: u32 = 4;
/// Maximum batch size per NU9 registration bundle.
pub const RELAY_BATCH_ENTRIES_MAX: u32 = BUNDLE_REGISTRATION_ACTIONS_MAX;
/// Maximum hold time (5 minutes) before flushing a partial relay batch.
pub const RELAY_HOLD_SECONDS_MAX: u32 = 300;
/// Minimum stateless PoW difficulty (leading zero bits) for open public relays.
pub const RELAY_POW_DIFFICULTY_BITS_MIN: u32 = 20;
/// Stateless PoW challenge validity window in seconds (10 minutes).
pub const RELAY_POW_CHALLENGE_SECONDS: u32 = 600;
/// Maximum accepted submissions per client identity within a sliding 1-hour window.
pub const RELAY_CLIENT_SUBMISSIONS_PER_HOUR: u32 = 2;
/// Default operator hourly ZIP 317 fee cap in zatoshis (`0.05 ZEC/hr`).
pub const RELAY_HOURLY_FEE_ZAT_MAX: u64 = 5_000_000;
/// Maximum HTTP request body size for `POST /relay/v1/submit` (bytes).
pub const HTTP_SUBMIT_BODY_BYTES_MAX: u32 = 4_096;
/// Domain separator for stateless HMAC-SHA256 PoW challenges.
pub const POW_CHALLENGE_MAC_DOMAIN: &[u8] = b"zcash/ironwood/relay/v1/pow-challenge\0";
/// Domain separator for SHA-256 PoW work verification.
pub const POW_WORK_HASH_DOMAIN: &[u8] = b"zcash/ironwood/relay/v1/pow-work\0";
/// Domain separator for salting client identifiers in the relay HTTP layer.
pub const HTTP_CLIENT_ID_DOMAIN: &[u8] = b"zcash/ironwood/relay/v1/client-id\0";

// Compile-time structural invariants enforcing wire, fee, and table geometry consistency.
const _: () = {
    assert!(SHORT_RECEIVER_BYTES == RECEIVER_BYTES + DIGEST_BYTES + RANK_INDEX_BYTES);
    assert!(REGISTRATION_ACTION_BYTES == REGISTRATION_HEADER_BYTES + KEY_BYTES);
    assert!(REGISTRATION_ACTION_BYTES <= ACTION_OPAQUE_BYTES_MAX);
    assert!(ZIP317_OPAQUE_PAYLOAD_CHUNK_BYTES == 500);
    assert!(
        SOLO_REGISTRATION_FEE_ZAT
            == (1 + REGISTRATION_ACTION_BYTES.div_ceil(ZIP317_OPAQUE_PAYLOAD_CHUNK_BYTES)) as u64
                * ZIP317_MARGINAL_FEE_ZAT
    );
    assert!(DATA_ENTRY_BYTES == DIGEST_BYTES + KEY_BYTES + RANK_INDEX_BYTES);
    assert!(DATA_ROW_ENTRIES_BYTES == DATA_ROW_ENTRIES_COUNT_MAX * DATA_ENTRY_BYTES);
    assert!(DATA_ROW_PADDING_BYTES == ROW_BYTES - DATA_ROW_ENTRIES_BYTES);
    assert!(DATA_TABLE_ENTRIES_COUNT_MAX == TABLE_ROWS_COUNT * DATA_ROW_ENTRIES_COUNT_MAX);
    assert!(
        DISCOVERY_ACTION_BYTES == KEM_CIPHERTEXT_BYTES + DISCOVERY_TAG_BYTES + DISCOVERY_HINT_BYTES
    );
    assert!(
        DISCOVERY_ACTION_BYTES == BASE_ML_KEM_ACTION_BYTES + DISCOVERY_TRAILING_METADATA_BYTES
    );
    assert!(
        DISCOVERY_ENTRY_BYTES
            == KEM_CIPHERTEXT_BYTES
                + DISCOVERY_TAG_BYTES
                + DISCOVERY_HINT_BYTES
                + DISCOVERY_COORD_BYTES * 3
    );
    assert!(DISCOVERY_ROW_ENTRIES_BYTES == DISCOVERY_ROW_ENTRIES_COUNT_MAX * DISCOVERY_ENTRY_BYTES);
    assert!(DISCOVERY_ROW_PADDING_BYTES == ROW_BYTES - DISCOVERY_ROW_ENTRIES_BYTES);
    assert!(DISCOVERY_ROW_PADDING_BYTES == 268);
    assert!(TABLE_BYTES == TABLE_ROWS_COUNT * ROW_BYTES);
    assert!(TABLE_ROWS_COUNT.is_power_of_two());
    assert!(INCLUSIVE_CONFIRMATIONS_MIN == 3);
    assert!(ML_KEM_768_COEFFS_COUNT == ML_KEM_768_POLYS_COUNT * ML_KEM_POLY_COEFFS_COUNT);
    assert!(ML_KEM_768_POLY_BYTES * 8 == ML_KEM_768_COEFFS_COUNT * 12);
    assert!(KEY_BYTES == ML_KEM_768_POLY_BYTES + ML_KEM_768_SEED_BYTES);
};
