//! Protocol constants, wire sizes, domain separators, operational bounds,
//! and compile-time structural invariants for Ironwood ML-KEM PKI Registry and
//! Payment Discovery PIR (`ironwood-discovery-pir/v1`).

// ---------------------------------------------------------------------------
// Cryptographic & wire sizes (bytes)
// ---------------------------------------------------------------------------

/// FIPS 203 ML-KEM-1024 encapsulation key length in bytes (`384 * 4 + 32`).
pub const KEY_BYTES: u32 = 1_568;
/// Compact Kemeleon-encoded ML-KEM-1024 ciphertext length in bytes (`common #1452`/`#1456`).
pub const KEM_CIPHERTEXT_BYTES: u32 = 1_658;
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
// Short PQ receiver Bech32m human-readable parts (UTF-8 textual encoding)
// ---------------------------------------------------------------------------

/// Mainnet Bech32m HRP for UTF-8 textual short PQ receivers.
pub const SHORT_RECEIVER_HRP_MAINNET: &str = "upq";
/// Testnet Bech32m HRP for UTF-8 textual short PQ receivers.
pub const SHORT_RECEIVER_HRP_TESTNET: &str = "utestpq";
/// Regtest Bech32m HRP for UTF-8 textual short PQ receivers.
pub const SHORT_RECEIVER_HRP_REGTEST: &str = "uregtestpq";

// ---------------------------------------------------------------------------
// ML-KEM-1024 FIPS 203 §7.2 encapsulation key modulus bounds
// ---------------------------------------------------------------------------

/// ML-KEM prime modulus `q = 3,329` from FIPS 203.
pub const ML_KEM_MODULUS_Q: u16 = 3_329;
/// Module rank `k = 4` for ML-KEM-1024.
pub const ML_KEM_1024_POLYS_COUNT: u32 = 4;
/// Polynomial degree `n = 256` coefficients per polynomial in ML-KEM.
pub const ML_KEM_POLY_COEFFS_COUNT: u32 = 256;
/// Total 12-bit coefficients in an ML-KEM-1024 encapsulation key (`4 * 256 = 1,024`).
pub const ML_KEM_1024_COEFFS_COUNT: u32 = 1_024;
/// Byte length of `ByteEncode_12(t_hat)` in an ML-KEM-1024 encapsulation key (`1,024 * 12 / 8`).
pub const ML_KEM_1024_POLY_BYTES: u32 = 1_536;
/// Byte length of the public seed `rho` appended to `t_hat`.
pub const ML_KEM_1024_SEED_BYTES: u32 = 32;

// ---------------------------------------------------------------------------
// NU9 Opaque Action Payloads for Ironwood & economic bounds
// ---------------------------------------------------------------------------

/// Fixed byte length of every NU9 Hinoki `IronwoodJoinSplit` (`(4, 1)`) opaque output payload
/// (`1,658 B` compact Kemeleon ciphertext + `32 B` discovery tag).
pub const OPAQUE_PAYLOAD_LEN: u32 = 1_690;
/// Magic header for NU9 v1 per-output PKI key registration (`"ZKR1" || ek || 0x00^118`).
pub const REGISTRATION_MAGIC: [u8; 4] = *b"ZKR1";
/// Registration payload header width in bytes (`"ZKR1"` magic only).
pub const REGISTRATION_HEADER_BYTES: u32 = 4;
/// Mandatory trailing zero-padding bytes in a `ZKR1` registration payload (`1,690 - 4 - 1,568`).
pub const REGISTRATION_PADDING_BYTES: u32 =
    OPAQUE_PAYLOAD_LEN - REGISTRATION_HEADER_BYTES - KEY_BYTES;
/// Exact byte length of one valid `ZKR1` registration payload (`4 + 1,568 + 118 = 1,690`).
pub const REGISTRATION_ACTION_BYTES: u32 =
    REGISTRATION_HEADER_BYTES + KEY_BYTES + REGISTRATION_PADDING_BYTES;
/// ZIP 248 Ironwood `bundleType` identifier.
pub const IRONWOOD_BUNDLE_TYPE: u32 = 4;
/// Hinoki `IronwoodJoinSplit` `bundleVariant` identifier (`(4, 1)`, matching `common #1456`).
pub const IRONWOOD_OPAQUE_PAYLOAD_VARIANT_REGTEST: u32 = 1;
/// Regtest placeholder NU9 consensus branch ID.
pub const NU9_BRANCH_ID_REGTEST: u32 = 0x3d9f_4c21;
/// ZIP 218 per-block Ironwood action/output limit (`OrchardProtocolBlockActionLimit`).
pub const ZIP218_BLOCK_ACTIONS_MAX: u32 = 330;
/// Worst-case NU9 opaque output payload bytes per block under ZIP 218 (`330 * 1,690 = 557,700 B`).
pub const ZIP218_BLOCK_OPAQUE_PAYLOAD_BYTES_MAX: u32 =
    ZIP218_BLOCK_ACTIONS_MAX * OPAQUE_PAYLOAD_LEN;
/// ZIP 317 opaque payload fee quantum in bytes (`1 + ceil(1,690 / 500) = 5` LA/output).
pub const ZIP317_OPAQUE_PAYLOAD_CHUNK_BYTES: u32 = 500;
/// ZIP 317 marginal fee per logical action in zatoshis (ZIP 2009 mainnet value).
pub const ZIP317_MARGINAL_FEE_ZAT: u64 = 1_000;
/// BLAKE2b-256 16-byte personalization for hashing one opaque payload leaf.
pub const OPAQUE_PAYLOAD_ENTRY_HASH_PERSONALIZATION: [u8; 16] = *b"ZTxIdIrnPaylLeaf";
/// BLAKE2b-256 16-byte personalization for the NU9 Hinoki Variant 1 opaque payload list digest.
pub const OPAQUE_PAYLOAD_DIGEST_PERSONALIZATION: [u8; 16] = *b"ZTxIdIrnPaylList";
/// Maximum `ZKR1` registration outputs batched into one NU9 Ironwood bundle.
pub const BUNDLE_REGISTRATION_ACTIONS_MAX: u32 = 8;
/// Optional per-block `ZKR1` cap (`32 KiB/block`).
pub const BLOCK_OPAQUE_BYTES_MAX: u32 = 32_768;

// ---------------------------------------------------------------------------
// Payment Discovery (`1,858 B` entries, `4k8` bucket-row segment tables)
// ---------------------------------------------------------------------------

/// Full 32-byte (`256`-bit) discovery tag length in bytes carried alongside compact Kemeleon `kem_ct`.
pub const DISCOVERY_TAG_BYTES: u32 = 32;
/// Trailing tag / random-filler byte width appended after compact Kemeleon `kem_ct` in `1,690`-byte payloads.
pub const DISCOVERY_TRAILING_METADATA_BYTES: u32 = DISCOVERY_TAG_BYTES;
/// Exact byte length of one fixed discovery entry (`compact_kemeleon_ct(1,658) || tag(32) = 1,690`).
pub const DISCOVERY_ACTION_BYTES: u32 = 1_690;
/// Width of block height, tx index, and output (`action_index`) fields in `DiscoveryEntry` (`u32 LE` each).
pub const DISCOVERY_COORD_BYTES: u32 = 4;
/// Width of global Ironwood note commitment-tree `action_pos` (`u64 LE`).
pub const DISCOVERY_ACTION_POS_BYTES: u32 = 8;
/// Compact `encCiphertext[0..52]` prefix width retained in `DiscoveryEntry`.
pub const COMPACT_CIPHERTEXT_PREFIX_BYTES: u32 = 52;
/// Compact Ironwood output width (`nullifier(32) || cmx(32) || epk(32) || enc_prefix(52)`).
pub const DISCOVERY_COMPACT_ACTION_BYTES: u32 = 32 + 32 + 32 + COMPACT_CIPHERTEXT_PREFIX_BYTES;
/// Fixed PIR discovery entry size in bytes:
/// `compact_kemeleon_ct(1,658) || tag(32) || height(4) || tx_index(4) || action_index(4)
///  || action_pos(8) || nullifier(32) || cmx(32) || ephemeral_key(32) || enc_prefix(52)`.
pub const DISCOVERY_ENTRY_BYTES: u32 = 1_858;
/// Maximum Discovery entries packed into one `8,192 B` row (`4 * 1,858 = 7,432 B`).
pub const DISCOVERY_ROW_ENTRIES_COUNT_MAX: u32 = 4;
/// Byte span of the 4 entry slots in one Discovery row (`4 * 1,858 = 7,432`).
pub const DISCOVERY_ROW_ENTRIES_BYTES: u32 = 7_432;
/// Mandatory trailing zero-padding byte count per Discovery row (`8,192 - 7,432 = 760`).
pub const DISCOVERY_ROW_PADDING_BYTES: u32 = 760;
/// Target indexed discovery actions that seals the current adaptive span
/// (50% of one `4,096`-row table at mean load `lambda <= 0.50` for 4 slots/row).
pub const DISCOVERY_SPAN_ENTRIES_TARGET: u32 = 2_048;
/// Maximum consecutive blocks in one adaptive Discovery PIR span (1 day at 25 s spacing).
pub const DISCOVERY_SPAN_BLOCKS_MAX: u32 = 3_456;
/// Hard upper bound on total valid discovery entries in one span (`2,048 + 330 - 1 = 2,377`).
pub const DISCOVERY_SPAN_ENTRIES_HARD_MAX: u32 =
    DISCOVERY_SPAN_ENTRIES_TARGET + ZIP218_BLOCK_ACTIONS_MAX - 1;
/// Maximum power-of-two bucket count per Discovery PIR scope.
pub const DISCOVERY_MAX_BUCKETS: u32 = 64;
/// Maximum placement seeds searched per scope / overflow segment (`0..64`).
pub const DISCOVERY_MAX_SEEDS: u32 = 64;
/// Maximum overflow segments per bucket before remaining entries spill into the public spill file.
pub const DISCOVERY_MAX_SEGMENTS: u32 = 8;
/// Per-tag primary PIR table admission cap per span (`K = 4`, Option A).
pub const DISCOVERY_TAG_CAP_PER_SPAN: u32 = 4;
/// Hard upper bound on one span's canonical public spill file (`2,377 * 1,858 = 4,416,466 B`).
pub const DISCOVERY_SPILL_BYTES_MAX: u32 = DISCOVERY_SPAN_ENTRIES_HARD_MAX * DISCOVERY_ENTRY_BYTES;
/// Number of span/table descriptors stored per immutable map chunk (Receiver-style Head + Chunks).
pub const MAP_CHUNK_DESCRIPTORS_MAX: u32 = 256;
/// Default bounded LRU cache size for prepared PIR tables per product domain.
pub const DEFAULT_PREPARED_TABLE_CACHE_MAX: usize = 16;

// ---------------------------------------------------------------------------
// Canonical Hybrid ML-KEM-1024 KDF context & personalizations (`common-hybrid-mlkem`)
// ---------------------------------------------------------------------------

/// Public scheme context label bound into hybrid note keys and `ock'`.
pub const HYBRID_CONTEXT: &[u8] = b"ironwood-joinsplit-hybrid-mlkem1024-kemeleon-poc1";
/// BLAKE2b personalization for deriving account-level 64-byte FIPS 203 `(d || z)` KEM seeds.
pub const PERSONAL_KEM_SEED: [u8; 16] = *b"ZakuraIwHybKemSd";
/// BLAKE2b personalization for deriving per-diversifier 64-byte FIPS 203 `(d || z)` KEM seeds.
pub const PERSONAL_DIVERSIFIED_KEM_SEED: [u8; 16] = *b"ZakuraIwDivKemSd";
/// BLAKE2b personalization for deriving `change_tag_key` (private self-change discovery tag).
pub const PERSONAL_CHANGE_TAG_KEY: [u8; 16] = *b"ZakuraIwChgTagKy";
/// BLAKE2b personalization for deriving `ovk_hybrid`.
pub const PERSONAL_OVK_HYBRID: [u8; 16] = *b"ZakuraIwHybOvk__";
/// BLAKE2b personalization for `context_hash`.
pub const PERSONAL_CONTEXT_HASH: [u8; 16] = *b"ZcashIwDlvHybCtx";
/// BLAKE2b personalization for the hybrid note key `K`.
pub const PERSONAL_NOTE_KEY: [u8; 16] = *b"ZcashIwDlvHybKDF";
/// BLAKE2b personalization for the hybrid outgoing cipher key `ock'`.
pub const PERSONAL_OCK: [u8; 16] = *b"ZcashIwDlvHybOck";

// ---------------------------------------------------------------------------
// Fixed PKI PIR table geometry (native P8 `reinspiring` profile: 32 MiB raw)
// ---------------------------------------------------------------------------

/// Number of rows in one fixed-geometry PIR data table.
pub const TABLE_ROWS_COUNT: u32 = 4_096;
/// Raw byte size of one PIR data table (`4,096 * 8,192 = 32 MiB`).
pub const TABLE_BYTES: u32 = 33_554_432;
/// Fixed self-verifying PKI data entry size in bytes (`digest(32) || ek(1,568) || rank_index(4)`).
pub const DATA_ENTRY_BYTES: u32 = 1_604;
/// Maximum PKI entries packed into one 8,192 B row (`8,020 B` entries + `172 B` strict `0x00` pad).
pub const DATA_ROW_ENTRIES_COUNT_MAX: u32 = 5;
/// Byte span of the 5 entry slots in one PKI data row (`5 * 1,604 = 8,020`).
pub const DATA_ROW_ENTRIES_BYTES: u32 = 8_020;
/// Mandatory trailing zero-padding byte count per PKI data row (`8,192 - 8,020 = 172`).
pub const DATA_ROW_PADDING_BYTES: u32 = 172;
/// Maximum PKI entries stored in one 32 MiB PIR data table (`4,096 * 5 = 20,480`).
pub const DATA_TABLE_ENTRIES_COUNT_MAX: u32 = 20_480;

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
/// Canonical native P8 PIR profile identifier reported in production map documents.
pub const PROFILE_ID: &str = "reinspiring-two-mask-p8-g27x1-m22-dq28-r10-v1";
/// Test-only mock PIR profile identifier (MUST be rejected by production clients and hosts).
pub const MOCK_PROFILE_ID: &str = "mock-insecure-test-p8-v1";
/// Fixed width of one sorted PKI rank-index record (`digest(32) || rank_index(u32 LE)`).
pub const REGISTRY_RANK_INDEX_RECORD_BYTES: u32 = DIGEST_BYTES + RANK_INDEX_BYTES;
/// Current active ZIP 317 marginal fee per logical action prior to ZIP 2009 activation.
pub const ZIP317_LEGACY_MARGINAL_FEE_ZAT: u64 = 5_000;
/// Domain separator for network-scoped ML-KEM-1024 key digests.
pub const KEY_DIGEST_DOMAIN: &[u8] = b"zcash/ironwood/registry/v1/ek\0";
/// Domain separator for the sequential registry `running_hash`.
pub const RUNNING_HASH_DOMAIN: &[u8] = b"zcash/ironwood/registry/v1/hash\0";
/// Domain separator for content-addressed PKI PIR table `session_id` derivation.
pub const SESSION_ID_DOMAIN: &[u8] = b"zcash/ironwood/registry/v1/session\0";
/// Domain separator for off-chain-bound first-contact payment discovery tags.
pub const FIRST_CONTACT_TAG_DOMAIN: &[u8] = b"zcash/ironwood/discovery/v1/first-contact\0";
/// Domain separator for private wallet self-change discovery tags (`change_tag(k)`).
pub const CHANGE_TAG_DOMAIN: &[u8] = b"zcash/ironwood/discovery/v1/change\0";
/// Domain separator for post-first-contact bilateral channel discovery tags.
pub const CHANNEL_TAG_DOMAIN: &[u8] = b"zcash/ironwood/discovery/v1/channel\0";
/// Domain separator for scope-salted bucket-row placement (`4k8` tables).
pub const DISCOVERY_PLACE_DOMAIN: &[u8] = b"zcash/ironwood/discovery/v1/place\0";
/// Domain separator for content-addressed Discovery PIR segment `session_id` derivation.
pub const DISCOVERY_SESSION_ID_DOMAIN: &[u8] = b"zcash/ironwood/discovery/v1/session\0";

// ---------------------------------------------------------------------------
// Onboarding & registration fee constants
// ---------------------------------------------------------------------------

/// ZIP 317 conventional fee for 1 `ZKR1` output under the fixed `1,690`-byte opaque payload
/// (`(1 + ceil(1,690 / 500)) * 1,000 = 5,000 zat`).
pub const SOLO_REGISTRATION_FEE_ZAT: u64 = 5 * ZIP317_MARGINAL_FEE_ZAT;
/// ZIP 317 conventional fee for a full 8-output `ZKR1` bundle (`40,000 zat`).
pub const FULL_BATCH_REGISTRATION_FEE_ZAT: u64 =
    BUNDLE_REGISTRATION_ACTIONS_MAX as u64 * SOLO_REGISTRATION_FEE_ZAT;
/// Minimum confirmations before displaying an everyday 79 B short PQ receiver.
pub const SHORT_ADDRESS_CONFIRMATIONS_MIN: u32 = 10;
/// Minimum confirmations matching finality depth for permanently printed QRs.
pub const PERMANENT_QR_CONFIRMATIONS_MIN: u32 = FINALITY_DEPTH_BLOCKS;

// Compile-time structural invariants enforcing wire, fee, and table geometry consistency.
const _: () = {
    assert!(SHORT_RECEIVER_BYTES == RECEIVER_BYTES + DIGEST_BYTES + RANK_INDEX_BYTES);
    assert!(OPAQUE_PAYLOAD_LEN == 1_690);
    assert!(KEM_CIPHERTEXT_BYTES == 1_658);
    assert!(REGISTRATION_PADDING_BYTES == 118);
    assert!(
        REGISTRATION_ACTION_BYTES
            == REGISTRATION_HEADER_BYTES + KEY_BYTES + REGISTRATION_PADDING_BYTES
    );
    assert!(REGISTRATION_ACTION_BYTES == OPAQUE_PAYLOAD_LEN);
    assert!(IRONWOOD_OPAQUE_PAYLOAD_VARIANT_REGTEST == 1);
    assert!(ZIP317_OPAQUE_PAYLOAD_CHUNK_BYTES == 500);
    assert!(
        SOLO_REGISTRATION_FEE_ZAT
            == (1 + OPAQUE_PAYLOAD_LEN.div_ceil(ZIP317_OPAQUE_PAYLOAD_CHUNK_BYTES)) as u64
                * ZIP317_MARGINAL_FEE_ZAT
    );
    assert!(SOLO_REGISTRATION_FEE_ZAT == 5_000);
    assert!(FULL_BATCH_REGISTRATION_FEE_ZAT == 40_000);
    assert!(DATA_ENTRY_BYTES == DIGEST_BYTES + KEY_BYTES + RANK_INDEX_BYTES);
    assert!(DATA_ENTRY_BYTES == 1_604);
    assert!(DATA_ROW_ENTRIES_COUNT_MAX == 5);
    assert!(DATA_ROW_ENTRIES_BYTES == DATA_ROW_ENTRIES_COUNT_MAX * DATA_ENTRY_BYTES);
    assert!(DATA_ROW_ENTRIES_BYTES == 8_020);
    assert!(DATA_ROW_PADDING_BYTES == ROW_BYTES - DATA_ROW_ENTRIES_BYTES);
    assert!(DATA_ROW_PADDING_BYTES == 172);
    assert!(DATA_TABLE_ENTRIES_COUNT_MAX == TABLE_ROWS_COUNT * DATA_ROW_ENTRIES_COUNT_MAX);
    assert!(DATA_TABLE_ENTRIES_COUNT_MAX == 20_480);
    assert!(DISCOVERY_ACTION_BYTES == KEM_CIPHERTEXT_BYTES + DISCOVERY_TAG_BYTES);
    assert!(DISCOVERY_ACTION_BYTES == OPAQUE_PAYLOAD_LEN);
    assert!(DISCOVERY_COMPACT_ACTION_BYTES == 148);
    assert!(
        DISCOVERY_ENTRY_BYTES
            == DISCOVERY_ACTION_BYTES
                + DISCOVERY_COORD_BYTES * 3
                + DISCOVERY_ACTION_POS_BYTES
                + DISCOVERY_COMPACT_ACTION_BYTES
    );
    assert!(DISCOVERY_ENTRY_BYTES == 1_858);
    assert!(DISCOVERY_ROW_ENTRIES_COUNT_MAX == 4);
    assert!(DISCOVERY_ROW_ENTRIES_BYTES == DISCOVERY_ROW_ENTRIES_COUNT_MAX * DISCOVERY_ENTRY_BYTES);
    assert!(DISCOVERY_ROW_ENTRIES_BYTES == 7_432);
    assert!(DISCOVERY_ROW_PADDING_BYTES == ROW_BYTES - DISCOVERY_ROW_ENTRIES_BYTES);
    assert!(DISCOVERY_ROW_PADDING_BYTES == 760);
    assert!(DISCOVERY_SPAN_ENTRIES_TARGET == 2_048);
    assert!(DISCOVERY_SPAN_ENTRIES_HARD_MAX == 2_377);
    assert!(DISCOVERY_TAG_CAP_PER_SPAN == 4);
    assert!(DISCOVERY_SPILL_BYTES_MAX == 4_416_466);
    assert!(MAP_CHUNK_DESCRIPTORS_MAX == 256);
    assert!(REGISTRY_RANK_INDEX_RECORD_BYTES == 36);
    assert!(DISCOVERY_MAX_BUCKETS.is_power_of_two());
    assert!(TABLE_BYTES == TABLE_ROWS_COUNT * ROW_BYTES);
    assert!(TABLE_ROWS_COUNT.is_power_of_two());
    assert!(INCLUSIVE_CONFIRMATIONS_MIN == 3);
    assert!(ML_KEM_1024_COEFFS_COUNT == ML_KEM_1024_POLYS_COUNT * ML_KEM_POLY_COEFFS_COUNT);
    assert!(ML_KEM_1024_POLY_BYTES * 8 == ML_KEM_1024_COEFFS_COUNT * 12);
    assert!(KEY_BYTES == ML_KEM_1024_POLY_BYTES + ML_KEM_1024_SEED_BYTES);
};
