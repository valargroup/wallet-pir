//! Block-frame encoding, decoding, and O(log T) `tx_index` point lookup.
//!
//! # Wire layout
//!
//! ```text
//! [magic: 4B "TPJ5"]
//! [frame_version: u16 = 1]
//! [mode: u8 (1=EventsOnly, 2=FullDetails)]
//! [flags: u8 = 0]
//! [height: u64]
//! [block_hash: 32B internal]
//! [block_ext_count: u16] ([tag: u16][len: u32][value: len B])*
//! [payload]:
//!   EventsOnly:
//!     [event_count: u32]
//!     ([key_kind: u8][key_len: u32][key_bytes][event_len: u16][event_bytes])*
//!   FullDetails:
//!     [record_count: u32]
//!     tx_directory: ([tx_index: u16][rel_offset: u32][entry_len: u32]) * record_count
//!     entries_blob: each entry at entries_start + rel_offset..+entry_len:
//!       [txid: 32B][v2x_len: u32][v2x_bytes][ext_count: u16]([tag: u16][len: u32][val])*
//! [crc32c: u32]  // Castagnoli CRC-32C covering every preceding byte in the frame
//! ```

use super::crc32c::crc32c;
use super::derive::implied_events;
use super::types::{
    BlockFrame, BlockPayload, IndexedDisplayRecord, JournalMode, RecordExtension, RecordExtensions,
    EXTENSION_CRITICAL_BIT, FRAME_MAGIC, FRAME_VERSION, MAX_BLOCK_FRAME_BYTES,
};
use crate::journal::events::EventStoreError;
use std::collections::BTreeSet;
use zakura_pir_protocol::transparent::events::{
    check_transaction_consistency, decode_varint, FeeState, ReceiveEvent, SpendEvent,
    TransactionMetadata, TransparentEvent, Txid, EVENT_BYTES, MAX_EVENT_BYTES, MAX_MONEY,
};
use zakura_pir_protocol::transparent::filter::{
    BlockHash, LookupKey, PqLookupKey, ScriptBytes, PQ_LOOKUP_KEY_BYTES,
};
use zakura_pir_protocol::transparent::shard::txid_v1::MAX_OUTPUTS;
use zakura_pir_protocol::transparent::shard::txid_v2x::{
    self, TransparentDisplayRecordV2x, MAX_INPUTS, MAX_INPUT_SCRIPT_BYTES,
};

const KEY_KIND_LEGACY: u8 = 0;
const KEY_KIND_PQ: u8 = 1;
const MAX_SCRIPT_BYTES: usize = 2_000_000;
const TX_DIR_ENTRY_BYTES: usize = 2 + 4 + 4;
const FRAME_HEADER_MIN_BYTES: usize = 4 + 2 + 1 + 1 + 8 + 32 + 2;
/// Strictly ascending `u16` transaction indices allow at most 65,536 records.
const MAX_DETAILS_RECORDS_PER_BLOCK: usize = (u16::MAX as usize) + 1;
/// Minimum encoded size of a single `FullDetails` entry: `txid(32) + v2x_len(4) + ext_count(2)`.
const MIN_DETAILS_ENTRY_BYTES: usize = 32 + 4 + 2;

/// Encoded block frame paired with its verified event and display-record counts.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EncodedBlockFrame {
    pub bytes: Vec<u8>,
    pub event_count: u32,
    pub record_count: u32,
}

/// Verified header identity extracted from a CRC32C-checked block frame.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FrameIdentity {
    pub mode: JournalMode,
    pub height: u64,
    pub block_hash: BlockHash,
}

fn malformed(reason: &str) -> EventStoreError {
    EventStoreError::Invariant(format!("invalid v5 block frame: {reason}"))
}

fn take<'a>(bytes: &mut &'a [u8], count: usize, what: &str) -> Result<&'a [u8], EventStoreError> {
    let (head, rest) = bytes
        .split_at_checked(count)
        .ok_or_else(|| malformed(what))?;
    *bytes = rest;
    Ok(head)
}

fn read_u16(bytes: &mut &[u8], what: &str) -> Result<u16, EventStoreError> {
    Ok(u16::from_le_bytes(
        take(bytes, 2, what)?.try_into().expect("2 bytes"),
    ))
}

fn read_u32(bytes: &mut &[u8], what: &str) -> Result<u32, EventStoreError> {
    Ok(u32::from_le_bytes(
        take(bytes, 4, what)?.try_into().expect("4 bytes"),
    ))
}

fn read_u64(bytes: &mut &[u8], what: &str) -> Result<u64, EventStoreError> {
    Ok(u64::from_le_bytes(
        take(bytes, 8, what)?.try_into().expect("8 bytes"),
    ))
}

fn encode_extensions(
    out: &mut Vec<u8>,
    extensions: &RecordExtensions,
    allow_unknown_critical: bool,
) -> Result<(), EventStoreError> {
    let count = u16::try_from(extensions.entries().len())
        .map_err(|_| EventStoreError::Invariant("too many TLV extensions".into()))?;
    out.extend_from_slice(&count.to_le_bytes());
    for entry in extensions.entries() {
        if !allow_unknown_critical && entry.is_critical() {
            return Err(EventStoreError::Invariant(format!(
                "refusing to persist unsupported critical v5 TLV extension tag 0x{:04x}",
                entry.tag
            )));
        }
        let len = u32::try_from(entry.value.len())
            .map_err(|_| EventStoreError::Invariant("TLV extension length overflow".into()))?;
        out.extend_from_slice(&entry.tag.to_le_bytes());
        out.extend_from_slice(&len.to_le_bytes());
        out.extend_from_slice(&entry.value);
    }
    Ok(())
}

/// Decodes TLV extensions, rejecting unknown tags with `EXTENSION_CRITICAL_BIT` set.
fn decode_extensions(bytes: &mut &[u8]) -> Result<RecordExtensions, EventStoreError> {
    let count = usize::from(read_u16(bytes, "extension count")?);
    let mut entries = Vec::with_capacity(count.min(64));
    for _ in 0..count {
        let tag = read_u16(bytes, "extension tag")?;
        let len = read_u32(bytes, "extension length")? as usize;
        let value = take(bytes, len, "extension value")?.to_vec();
        let entry = RecordExtension { tag, value };
        if entry.is_critical() {
            return Err(EventStoreError::Invariant(format!(
                "unsupported critical v5 TLV extension tag 0x{tag:04x}"
            )));
        }
        entries.push(entry);
    }
    RecordExtensions::from_entries(entries)
}

/// Validates and encodes a complete v5 block frame with trailing Castagnoli CRC32C.
///
/// Enforces write-time invariants:
/// - Rejects unknown critical TLV tags so the writer cannot commit unreadable frames.
/// - In `EventsOnly`: event consistency, matching height, matching PQ flag, and key bounds.
/// - In `FullDetails`: strictly ascending `tx_index`, unique `txid`, valid v2x & display
///   records, and encodable consistent implied events.
pub fn encode_block_frame(
    height: u64,
    block_hash: BlockHash,
    payload: &BlockPayload,
    block_extensions: &RecordExtensions,
) -> Result<Vec<u8>, EventStoreError> {
    Ok(encode_block_frame_with_counts(height, block_hash, payload, block_extensions)?.bytes)
}

/// Validates and encodes a complete v5 block frame, returning the encoded bytes
/// together with verified `(event_count, record_count)` totals so callers do not
/// derive implied events twice.
pub fn encode_block_frame_with_counts(
    height: u64,
    block_hash: BlockHash,
    payload: &BlockPayload,
    block_extensions: &RecordExtensions,
) -> Result<EncodedBlockFrame, EventStoreError> {
    encode_block_frame_inner(height, block_hash, payload, block_extensions, false)
}

fn encode_block_frame_inner(
    height: u64,
    block_hash: BlockHash,
    payload: &BlockPayload,
    block_extensions: &RecordExtensions,
    allow_unknown_critical: bool,
) -> Result<EncodedBlockFrame, EventStoreError> {
    let _ = u32::try_from(height).map_err(|_| {
        EventStoreError::Invariant("block height exceeds u32 event encoding".into())
    })?;
    let mut out = Vec::with_capacity(FRAME_HEADER_MIN_BYTES + 256);
    out.extend_from_slice(&FRAME_MAGIC);
    out.extend_from_slice(&FRAME_VERSION.to_le_bytes());
    out.push(payload.mode().to_wire());
    out.push(0u8); // flags reserved zero
    out.extend_from_slice(&height.to_le_bytes());
    out.extend_from_slice(block_hash.internal_bytes());
    encode_extensions(&mut out, block_extensions, allow_unknown_critical)?;

    let (event_count, record_count) = match payload {
        BlockPayload::EventsOnly(events) => {
            check_transaction_consistency(events.iter().map(|(_, event)| event))?;
            let count = u32::try_from(events.len())
                .map_err(|_| EventStoreError::Invariant("event count overflow".into()))?;
            out.extend_from_slice(&count.to_le_bytes());
            for (key, event) in events {
                if u64::from(event.height()) != height {
                    return Err(EventStoreError::Invariant(
                        "event height differs from block frame height".into(),
                    ));
                }
                if key.is_pq() != event.is_pq() {
                    return Err(EventStoreError::Invariant(
                        "lookup key kind disagrees with event PQ flag".into(),
                    ));
                }
                let (kind, raw_key) = match key {
                    LookupKey::Legacy(script) => (KEY_KIND_LEGACY, script.as_slice()),
                    LookupKey::Pq(pq) => (KEY_KIND_PQ, pq.as_bytes().as_slice()),
                };
                if raw_key.len() > MAX_SCRIPT_BYTES {
                    return Err(EventStoreError::Invariant(format!(
                        "lookup key of {} bytes exceeds limit {}",
                        raw_key.len(),
                        MAX_SCRIPT_BYTES
                    )));
                }
                event.validate_metadata()?;
                let raw_event = event.to_bytes()?;
                out.push(kind);
                out.extend_from_slice(&(raw_key.len() as u32).to_le_bytes());
                out.extend_from_slice(raw_key);
                out.extend_from_slice(&(raw_event.len() as u16).to_le_bytes());
                out.extend_from_slice(&raw_event);
                if out.len() + 4 > MAX_BLOCK_FRAME_BYTES {
                    return Err(EventStoreError::Invariant(
                        "v5 block frame size bound".into(),
                    ));
                }
            }
            (count, 0)
        }
        BlockPayload::FullDetails(records) => {
            if records.len() > MAX_DETAILS_RECORDS_PER_BLOCK {
                return Err(EventStoreError::Invariant(
                    "display record count exceeds u16 transaction index capacity".into(),
                ));
            }
            let count = records.len() as u32;
            let mut seen_txids = BTreeSet::new();
            let mut previous_index: Option<u16> = None;
            let mut directory = Vec::with_capacity(records.len() * TX_DIR_ENTRY_BYTES);
            let mut entries_blob = Vec::with_capacity(records.len() * 256);

            for indexed in records {
                if let Some(prev) = previous_index {
                    if indexed.tx_index <= prev {
                        return Err(EventStoreError::Invariant(
                            "display record transaction indices must strictly increase".into(),
                        ));
                    }
                }
                previous_index = Some(indexed.tx_index);
                if !seen_txids.insert(indexed.record.record.txid.0) {
                    return Err(EventStoreError::Invariant("duplicate display txid".into()));
                }
                // Enforce display projection validity even if caller built a struct literal.
                indexed
                    .record
                    .display_record()
                    .map_err(|error| EventStoreError::Invariant(error.to_string()))?;
                let v2x_bytes = indexed
                    .record
                    .encode()
                    .map_err(|error| EventStoreError::Invariant(error.to_string()))?;
                let rel_offset = u32::try_from(entries_blob.len()).map_err(|_| {
                    EventStoreError::Invariant("v5 block entries offset overflow".into())
                })?;
                let entry_start = entries_blob.len();
                entries_blob.extend_from_slice(&indexed.record.record.txid.0);
                entries_blob.extend_from_slice(&(v2x_bytes.len() as u32).to_le_bytes());
                entries_blob.extend_from_slice(&v2x_bytes);
                encode_extensions(
                    &mut entries_blob,
                    &indexed.extensions,
                    allow_unknown_critical,
                )?;
                let entry_len = u32::try_from(entries_blob.len() - entry_start).map_err(|_| {
                    EventStoreError::Invariant("v5 block entry length overflow".into())
                })?;

                directory.extend_from_slice(&indexed.tx_index.to_le_bytes());
                directory.extend_from_slice(&rel_offset.to_le_bytes());
                directory.extend_from_slice(&entry_len.to_le_bytes());

                if out.len() + 4 + directory.len() + entries_blob.len() + 4 > MAX_BLOCK_FRAME_BYTES
                {
                    return Err(EventStoreError::Invariant(
                        "v5 block frame size bound".into(),
                    ));
                }
            }

            // Confirm the display records imply a valid, consistent, encodable event sequence at write time.
            let implied = implied_events(
                height,
                records.iter().map(|entry| (entry.tx_index, &entry.record)),
            )?;
            check_transaction_consistency(implied.iter().map(|(_, event)| event))?;
            for (_, event) in &implied {
                event.validate_metadata()?;
                let _ = event.to_bytes()?;
            }
            let event_count = u32::try_from(implied.len())
                .map_err(|_| EventStoreError::Invariant("derived event count overflow".into()))?;

            out.extend_from_slice(&count.to_le_bytes());
            out.extend_from_slice(&directory);
            out.extend_from_slice(&entries_blob);
            (event_count, count)
        }
    };

    if out.len() + 4 > MAX_BLOCK_FRAME_BYTES {
        return Err(EventStoreError::Invariant(
            "v5 block frame size bound".into(),
        ));
    }
    out.extend_from_slice(&crc32c(&out).to_le_bytes());
    Ok(EncodedBlockFrame {
        bytes: out,
        event_count,
        record_count,
    })
}

struct ParsedHeader<'a> {
    mode: JournalMode,
    height: u64,
    block_hash: BlockHash,
    block_extensions: RecordExtensions,
    payload_bytes: &'a [u8],
}

fn verify_and_parse_header(bytes: &[u8]) -> Result<ParsedHeader<'_>, EventStoreError> {
    if bytes.len() < FRAME_HEADER_MIN_BYTES + 4 || bytes.len() > MAX_BLOCK_FRAME_BYTES {
        return Err(malformed("frame length out of bounds"));
    }
    let (body, crc_bytes) = bytes.split_at(bytes.len() - 4);
    let expected_crc = u32::from_le_bytes(crc_bytes.try_into().expect("4 bytes"));
    if crc32c(body) != expected_crc {
        return Err(malformed("CRC32C checksum mismatch"));
    }

    let mut rest = body;
    if take(&mut rest, 4, "magic")? != FRAME_MAGIC {
        return Err(malformed("bad frame magic"));
    }
    let version = read_u16(&mut rest, "frame version")?;
    if version != FRAME_VERSION {
        return Err(EventStoreError::Invariant(format!(
            "unsupported v5 block frame version {version}"
        )));
    }
    let mode = JournalMode::from_wire(take(&mut rest, 1, "mode")?[0])?;
    let flags = take(&mut rest, 1, "flags")?[0];
    if flags != 0 {
        return Err(malformed("nonzero reserved frame flags"));
    }
    let height = read_u64(&mut rest, "height")?;
    let _ = u32::try_from(height).map_err(|_| malformed("height exceeds u32 event encoding"))?;
    let block_hash =
        BlockHash::from_internal_bytes(take(&mut rest, 32, "block hash")?.try_into().expect("32"));
    let block_extensions = decode_extensions(&mut rest)?;
    Ok(ParsedHeader {
        mode,
        height,
        block_hash,
        block_extensions,
        payload_bytes: rest,
    })
}

/// Verifies a block frame's CRC32C and header and asserts that its `(height,
/// block_hash, mode)` match the expected index entry.
pub fn verify_block_frame_identity(
    bytes: &[u8],
    expected_height: u64,
    expected_hash: BlockHash,
    expected_mode: JournalMode,
) -> Result<FrameIdentity, EventStoreError> {
    let header = verify_and_parse_header(bytes)?;
    if header.height != expected_height
        || header.block_hash != expected_hash
        || header.mode != expected_mode
    {
        return Err(EventStoreError::Invariant(format!(
            "block frame identity mismatch at height {expected_height}"
        )));
    }
    Ok(FrameIdentity {
        mode: header.mode,
        height: header.height,
        block_hash: header.block_hash,
    })
}

fn decode_entry(
    tx_index: u16,
    mut entry_bytes: &[u8],
) -> Result<IndexedDisplayRecord, EventStoreError> {
    let txid = Txid(
        take(&mut entry_bytes, 32, "record txid")?
            .try_into()
            .expect("32 bytes"),
    );
    let v2x_len = read_u32(&mut entry_bytes, "v2x payload length")? as usize;
    let v2x_bytes = take(&mut entry_bytes, v2x_len, "v2x payload")?;
    let record = TransparentDisplayRecordV2x::decode(txid, v2x_bytes)
        .map_err(|error| EventStoreError::Invariant(error.to_string()))?;
    let extensions = decode_extensions(&mut entry_bytes)?;
    if !entry_bytes.is_empty() {
        return Err(malformed("trailing bytes in display entry"));
    }
    IndexedDisplayRecord::new(tx_index, record, extensions)
}

/// Parses and validates a `FullDetails` `tx_directory` (cardinality bound,
/// strict `tx_index` monotonicity, contiguous non-overlapping extents, and no
/// trailing bytes in `entries_blob`) so both full decode and point lookup share
/// identical invariants.
fn parse_and_validate_details_directory(
    mut payload: &[u8],
) -> Result<(usize, &[u8], &[u8]), EventStoreError> {
    let count = read_u32(&mut payload, "display record count")? as usize;
    if count > MAX_DETAILS_RECORDS_PER_BLOCK {
        return Err(malformed(
            "display record count exceeds u16 transaction index capacity",
        ));
    }
    let dir_bytes_len = count
        .checked_mul(TX_DIR_ENTRY_BYTES)
        .ok_or_else(|| malformed("tx directory length overflow"))?;
    let directory = take(&mut payload, dir_bytes_len, "tx directory")?;
    let min_blob = count
        .checked_mul(MIN_DETAILS_ENTRY_BYTES)
        .ok_or_else(|| malformed("entries blob minimum size overflow"))?;
    if payload.len() < min_blob {
        return Err(malformed("display record count exceeds payload size"));
    }

    let mut previous_index: Option<u16> = None;
    let mut expected_offset = 0usize;
    for slot in directory.chunks_exact(TX_DIR_ENTRY_BYTES) {
        let tx_index = u16::from_le_bytes(slot[0..2].try_into().expect("2 bytes"));
        let rel_offset = u32::from_le_bytes(slot[2..6].try_into().expect("4 bytes")) as usize;
        let entry_len = u32::from_le_bytes(slot[6..10].try_into().expect("4 bytes")) as usize;
        if let Some(prev) = previous_index {
            if tx_index <= prev {
                return Err(malformed("non-monotonic tx_index in tx directory"));
            }
        }
        previous_index = Some(tx_index);
        if rel_offset != expected_offset {
            return Err(malformed("non-contiguous tx directory offsets"));
        }
        let end = rel_offset
            .checked_add(entry_len)
            .ok_or_else(|| malformed("entry end overflow"))?;
        if end > payload.len() {
            return Err(malformed("tx directory points outside entries blob"));
        }
        expected_offset = end;
    }
    if expected_offset != payload.len() {
        return Err(malformed("trailing bytes after display entries blob"));
    }
    Ok((count, directory, payload))
}

fn decode_full_details_payload(
    payload: &[u8],
) -> Result<Vec<IndexedDisplayRecord>, EventStoreError> {
    let (count, directory, entries_blob) = parse_and_validate_details_directory(payload)?;
    let mut records = Vec::with_capacity(count);
    let mut seen_txids = BTreeSet::new();

    for slot in directory.chunks_exact(TX_DIR_ENTRY_BYTES) {
        let tx_index = u16::from_le_bytes(slot[0..2].try_into().expect("2 bytes"));
        let rel_offset = u32::from_le_bytes(slot[2..6].try_into().expect("4 bytes")) as usize;
        let entry_len = u32::from_le_bytes(slot[6..10].try_into().expect("4 bytes")) as usize;
        let slice = &entries_blob[rel_offset..rel_offset + entry_len];
        let indexed = decode_entry(tx_index, slice)?;
        if !seen_txids.insert(indexed.record.record.txid.0) {
            return Err(malformed("duplicate txid in block frame"));
        }
        records.push(indexed);
    }
    Ok(records)
}

fn decode_events_only_payload(
    mut payload: &[u8],
    expected_height: u64,
) -> Result<Vec<(LookupKey, TransparentEvent)>, EventStoreError> {
    let count = read_u32(&mut payload, "event count")? as usize;
    if count > payload.len() / (EVENT_BYTES + 7) {
        return Err(malformed("event count exceeds payload size"));
    }
    let mut events = Vec::with_capacity(count);
    for _ in 0..count {
        let kind = take(&mut payload, 1, "key kind")?[0];
        let key_len = read_u32(&mut payload, "key len")? as usize;
        if key_len > MAX_SCRIPT_BYTES {
            return Err(malformed("key exceeds maximum script bytes"));
        }
        let raw_key = take(&mut payload, key_len, "key bytes")?;
        let key = match kind {
            KEY_KIND_LEGACY => LookupKey::Legacy(ScriptBytes::new(raw_key.to_vec())),
            KEY_KIND_PQ => {
                if raw_key.len() != PQ_LOOKUP_KEY_BYTES {
                    return Err(malformed("PQ key is not 34 bytes"));
                }
                LookupKey::Pq(PqLookupKey::from_bytes(
                    raw_key.try_into().expect("34 bytes"),
                ))
            }
            _ => return Err(malformed("unknown lookup key kind")),
        };
        let event_len = usize::from(read_u16(&mut payload, "event len")?);
        if !(EVENT_BYTES..=MAX_EVENT_BYTES).contains(&event_len) {
            return Err(malformed("event length out of bounds"));
        }
        let raw_event = take(&mut payload, event_len, "event bytes")?;
        let event = TransparentEvent::from_bytes(raw_event)?;
        if key.is_pq() != event.is_pq() {
            return Err(malformed("lookup key kind disagrees with event PQ flag"));
        }
        if u64::from(event.height()) != expected_height {
            return Err(malformed("event height differs from frame height"));
        }
        events.push((key, event));
    }
    if !payload.is_empty() {
        return Err(malformed("trailing bytes after events payload"));
    }
    check_transaction_consistency(events.iter().map(|(_, event)| event))?;
    Ok(events)
}

/// Decodes and verifies a full v5 block frame.
pub fn decode_block_frame(bytes: &[u8]) -> Result<BlockFrame, EventStoreError> {
    let header = verify_and_parse_header(bytes)?;
    let payload = match header.mode {
        JournalMode::EventsOnly => BlockPayload::EventsOnly(decode_events_only_payload(
            header.payload_bytes,
            header.height,
        )?),
        JournalMode::FullDetails => {
            let records = decode_full_details_payload(header.payload_bytes)?;
            let implied = implied_events(
                header.height,
                records.iter().map(|entry| (entry.tx_index, &entry.record)),
            )?;
            check_transaction_consistency(implied.iter().map(|(_, event)| event))?;
            BlockPayload::FullDetails(records)
        }
    };
    Ok(BlockFrame {
        height: header.height,
        block_hash: header.block_hash,
        payload,
        block_extensions: header.block_extensions,
    })
}

/// Decodes only the indexed display records from a `FullDetails` block frame.
pub fn decode_block_display_records(
    bytes: &[u8],
) -> Result<Vec<IndexedDisplayRecord>, EventStoreError> {
    let header = verify_and_parse_header(bytes)?;
    if header.mode != JournalMode::FullDetails {
        return Err(EventStoreError::Invariant(
            "cannot read display records from an events-only journal".into(),
        ));
    }
    decode_full_details_payload(header.payload_bytes)
}

/// Validates TLV extensions in place without allocating, rejecting unknown
/// tags with `EXTENSION_CRITICAL_BIT` set.
fn skip_and_validate_extensions(bytes: &mut &[u8]) -> Result<(), EventStoreError> {
    let count = usize::from(read_u16(bytes, "extension count")?);
    for _ in 0..count {
        let tag = read_u16(bytes, "extension tag")?;
        if tag & EXTENSION_CRITICAL_BIT != 0 {
            return Err(EventStoreError::Invariant(format!(
                "unsupported critical v5 TLV extension tag 0x{tag:04x}"
            )));
        }
        let len = read_u32(bytes, "extension length")? as usize;
        let _ = take(bytes, len, "extension value")?;
    }
    Ok(())
}

fn read_v2x_varint(
    bytes: &[u8],
    at: &mut usize,
    max: u64,
    what: &str,
) -> Result<u64, EventStoreError> {
    let tail = bytes.get(*at..).ok_or_else(|| malformed(what))?;
    let (value, used) = decode_varint(tail, max).map_err(|_| malformed(what))?;
    *at += used;
    Ok(value)
}

/// Streams a `FullDetails` block payload directly into `(LookupKey, TransparentEvent)`
/// entries without allocating `DisplayOutput`, `DisplayInput`, `TransparentDisplayRecordV2x`,
/// `DisplayRecord`, or `RecordExtensions`.
///
/// Produces bit-for-bit identical output to `decode_full_details_payload` followed by
/// `implied_events`, while still validating frame bounds, `tx_directory` invariants,
/// unique `txid`, `FeeState != Unknown`, PQ output lengths, and critical TLV tags.
///
/// Trust boundary: unlike full `TransparentDisplayRecordV2x::decode`, this fast path
/// skips per-transaction transparent balance validation (inputs vs. outputs + fee +
/// NSM burn) and duplicate-outpoint checks. Those invariants are enforced at write
/// time by `encode_block_frame` (`IndexedDisplayRecord::new` / `TransparentDisplayRecordV2x::encode`),
/// and callers reach this function only after `verify_and_parse_header` has verified
/// the block frame's Castagnoli CRC-32C. `decode_block_display_records` and
/// `decode_block_frame` continue to run the full semantic decoder.
fn decode_full_details_events_only(
    payload: &[u8],
    height: u64,
) -> Result<Vec<(LookupKey, TransparentEvent)>, EventStoreError> {
    let height_u32 = u32::try_from(height)
        .map_err(|_| EventStoreError::Invariant("height exceeds the event encoding".into()))?;
    let (count, directory, entries_blob) = parse_and_validate_details_directory(payload)?;
    if count == 0 {
        return Ok(Vec::new());
    }

    let mut events = Vec::with_capacity(count.saturating_mul(3));
    let mut small_seen: Vec<[u8; 32]> = if count <= 32 {
        Vec::with_capacity(count)
    } else {
        Vec::new()
    };
    let mut large_seen: BTreeSet<[u8; 32]> = BTreeSet::new();
    let mut outputs_scratch: Vec<(u64, &[u8])> = Vec::with_capacity(8);

    for slot in directory.chunks_exact(TX_DIR_ENTRY_BYTES) {
        let tx_index = u16::from_le_bytes(slot[0..2].try_into().expect("2 bytes"));
        let rel_offset = u32::from_le_bytes(slot[2..6].try_into().expect("4 bytes")) as usize;
        let entry_len = u32::from_le_bytes(slot[6..10].try_into().expect("4 bytes")) as usize;
        let mut entry_bytes = &entries_blob[rel_offset..rel_offset + entry_len];

        let txid_bytes: [u8; 32] = take(&mut entry_bytes, 32, "record txid")?
            .try_into()
            .expect("32 bytes");
        if count <= 32 {
            if small_seen.contains(&txid_bytes) {
                return Err(malformed("duplicate txid in block frame"));
            }
            small_seen.push(txid_bytes);
        } else if !large_seen.insert(txid_bytes) {
            return Err(malformed("duplicate txid in block frame"));
        }
        let txid = Txid(txid_bytes);

        let v2x_len = read_u32(&mut entry_bytes, "v2x payload length")? as usize;
        let v2x = take(&mut entry_bytes, v2x_len, "v2x payload")?;
        skip_and_validate_extensions(&mut entry_bytes)?;
        if !entry_bytes.is_empty() {
            return Err(malformed("trailing bytes in display entry"));
        }

        if v2x.len() > txid_v2x::MAX_RECORD_BYTES
            || v2x.len() < 3
            || v2x[0] != txid_v2x::VERSION
            || v2x[1] & !57 != 0
        {
            return Err(malformed("invalid v2x record header"));
        }
        let coinbase = v2x[1] & 1 != 0;
        let (metadata, meta_used) = TransactionMetadata::decode(&v2x[2..], v2x[1] & !1, coinbase)
            .map_err(|e| EventStoreError::Invariant(e.to_string()))?;
        let metadata = metadata.ok_or_else(|| malformed("missing v2x metadata"))?;
        if matches!(metadata.fee, FeeState::Unknown) {
            return Err(malformed(
                "v5 display record cannot carry FeeState::Unknown",
            ));
        }
        metadata
            .validate(coinbase)
            .map_err(|e| EventStoreError::Invariant(e.to_string()))?;

        let mut at = 2 + meta_used;
        let output_count =
            read_v2x_varint(v2x, &mut at, MAX_OUTPUTS as u64, "output count")? as usize;
        if output_count > v2x.len().saturating_sub(at) / 2 {
            return Err(malformed("truncated output list"));
        }

        outputs_scratch.clear();
        outputs_scratch.reserve(output_count);
        let mut out_sum = 0u64;
        for _ in 0..output_count {
            let value = read_v2x_varint(v2x, &mut at, MAX_MONEY, "output value")?;
            out_sum = out_sum
                .checked_add(value)
                .filter(|v| *v <= MAX_MONEY)
                .ok_or_else(|| malformed("output value total"))?;
            let script_len =
                read_v2x_varint(v2x, &mut at, MAX_SCRIPT_BYTES as u64, "output script len")?
                    as usize;
            let end = at
                .checked_add(script_len)
                .ok_or_else(|| malformed("output script overflow"))?;
            let script = v2x
                .get(at..end)
                .ok_or_else(|| malformed("truncated output script"))?;
            at = end;
            outputs_scratch.push((value, script));
        }

        let _nsm_burn = read_v2x_varint(v2x, &mut at, MAX_MONEY, "nsm_burn")?;
        let pq_count =
            read_v2x_varint(v2x, &mut at, output_count as u64, "pq output count")? as usize;
        let pq_end = at
            .checked_add(pq_count)
            .ok_or_else(|| malformed("pq formats overflow"))?;
        let pq_formats = v2x
            .get(at..pq_end)
            .ok_or_else(|| malformed("truncated pq formats"))?;
        at = pq_end;

        let legacy_count = output_count - pq_count;
        let meta_opt = Some(metadata);
        for (output_index, &(value, script)) in outputs_scratch.iter().enumerate() {
            if let Some(pq_idx) = output_index.checked_sub(legacy_count) {
                if script.len() != 33 {
                    return Err(malformed("PQ output payload must be 33 bytes"));
                }
                let commitment: [u8; 32] = script[1..33].try_into().expect("32 bytes");
                let key = LookupKey::pq(pq_formats[pq_idx], script[0], commitment);
                events.push((
                    key,
                    TransparentEvent::Receive(ReceiveEvent {
                        metadata: meta_opt,
                        height: height_u32,
                        txid,
                        transaction_index: tx_index,
                        output_index: output_index as u32,
                        value,
                        coinbase,
                        pq: true,
                    }),
                ));
            } else if !script.is_empty() && script[0] != 0x6a {
                events.push((
                    LookupKey::Legacy(ScriptBytes::new(script.to_vec())),
                    TransparentEvent::Receive(ReceiveEvent {
                        metadata: meta_opt,
                        height: height_u32,
                        txid,
                        transaction_index: tx_index,
                        output_index: output_index as u32,
                        value,
                        coinbase,
                        pq: false,
                    }),
                ));
            }
        }

        let input_count = if coinbase {
            0
        } else {
            metadata.transparent_input_count as usize
        };
        if input_count > MAX_INPUTS || input_count > v2x.len().saturating_sub(at) / 35 {
            return Err(malformed("truncated input list"));
        }
        let mut in_sum = 0u64;
        for input_index in 0..input_count {
            let prev_end = at + 32;
            let prevout_txid = Txid(
                v2x.get(at..prev_end)
                    .ok_or_else(|| malformed("truncated prevout txid"))?
                    .try_into()
                    .expect("32 bytes"),
            );
            at = prev_end;
            let prevout_index =
                read_v2x_varint(v2x, &mut at, u64::from(u32::MAX), "prevout index")? as u32;
            let value = read_v2x_varint(v2x, &mut at, MAX_MONEY, "input value")?;
            in_sum = in_sum
                .checked_add(value)
                .filter(|v| *v <= MAX_MONEY)
                .ok_or_else(|| malformed("input value total"))?;
            let script_len = read_v2x_varint(
                v2x,
                &mut at,
                MAX_INPUT_SCRIPT_BYTES as u64,
                "input script len",
            )? as usize;
            let end = at
                .checked_add(script_len)
                .ok_or_else(|| malformed("input script overflow"))?;
            let script = v2x
                .get(at..end)
                .ok_or_else(|| malformed("truncated input script"))?;
            at = end;
            if script.first() == Some(&0x6a) && LookupKey::from_table_key(script).is_none() {
                return Err(malformed("invalid PQ input key"));
            }
            if let Some(key) = LookupKey::from_table_key(script) {
                let pq = key.is_pq();
                events.push((
                    key,
                    TransparentEvent::Spend(SpendEvent {
                        metadata: meta_opt,
                        height: height_u32,
                        spending_txid: txid,
                        transaction_index: tx_index,
                        input_index: input_index as u32,
                        spent_txid: prevout_txid,
                        spent_output_index: prevout_index,
                        pq,
                    }),
                ));
            }
        }
        if at != v2x.len() {
            return Err(malformed("trailing bytes in v2x payload"));
        }
    }
    Ok(events)
}

/// Decodes a block's events from either mode: directly in `EventsOnly`, or
/// via the allocation-free events-only decoder in `FullDetails`.
pub fn decode_block_events(
    bytes: &[u8],
) -> Result<Vec<(LookupKey, TransparentEvent)>, EventStoreError> {
    let header = verify_and_parse_header(bytes)?;
    match header.mode {
        JournalMode::EventsOnly => decode_events_only_payload(header.payload_bytes, header.height),
        JournalMode::FullDetails => {
            decode_full_details_events_only(header.payload_bytes, header.height)
        }
    }
}

/// Point-lookup a single transaction by `tx_index` inside a `FullDetails` block
/// frame via binary search over a validated `tx_directory`, without decoding
/// sibling transactions in the same block.
pub fn decode_block_transaction_by_index(
    bytes: &[u8],
    target_tx_index: u16,
) -> Result<Option<IndexedDisplayRecord>, EventStoreError> {
    let header = verify_and_parse_header(bytes)?;
    if header.mode != JournalMode::FullDetails {
        return Err(EventStoreError::Invariant(
            "cannot query transaction by index from an events-only journal".into(),
        ));
    }
    let (count, directory, entries_blob) =
        parse_and_validate_details_directory(header.payload_bytes)?;
    let mut low = 0usize;
    let mut high = count;
    while low < high {
        let mid = low + (high - low) / 2;
        let slot = &directory[mid * TX_DIR_ENTRY_BYTES..(mid + 1) * TX_DIR_ENTRY_BYTES];
        let mid_index = u16::from_le_bytes(slot[0..2].try_into().expect("2 bytes"));
        match mid_index.cmp(&target_tx_index) {
            std::cmp::Ordering::Less => low = mid + 1,
            std::cmp::Ordering::Greater => high = mid,
            std::cmp::Ordering::Equal => {
                let rel_offset =
                    u32::from_le_bytes(slot[2..6].try_into().expect("4 bytes")) as usize;
                let entry_len =
                    u32::from_le_bytes(slot[6..10].try_into().expect("4 bytes")) as usize;
                let slice = &entries_blob[rel_offset..rel_offset + entry_len];
                return Ok(Some(decode_entry(mid_index, slice)?));
            }
        }
    }
    Ok(None)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::journal::format::types::EXTENSION_CRITICAL_BIT;
    use zakura_pir_protocol::transparent::events::{
        FeeState, ReceiveEvent, SpendEvent, TransactionMetadata,
    };
    use zakura_pir_protocol::transparent::shard::txid::DisplayOutput;
    use zakura_pir_protocol::transparent::shard::txid_v1::TransparentDisplayRecord;
    use zakura_pir_protocol::transparent::shard::txid_v2x::DisplayInput;

    fn sample_hash(tag: u8) -> BlockHash {
        BlockHash::from_internal_bytes([tag; 32])
    }

    fn sample_display_record(tag: u8, script: Vec<u8>) -> TransparentDisplayRecordV2x {
        TransparentDisplayRecordV2x {
            nsm_burn: 0,
            pq_output_formats: Vec::new(),
            record: TransparentDisplayRecord {
                txid: Txid([tag; 32]),
                coinbase: false,
                metadata: TransactionMetadata {
                    fee: FeeState::Exact(3),
                    transparent_input_count: 1,
                    has_shielded_components: false,
                },
                outputs: vec![DisplayOutput { value: 7, script }],
            },
            inputs: vec![DisplayInput {
                prevout_txid: Txid([tag.wrapping_add(100); 32]),
                prevout_index: 0,
                value: 10,
                script: vec![0x53],
            }],
        }
    }

    fn eventless_op_return(tag: u8) -> TransparentDisplayRecordV2x {
        TransparentDisplayRecordV2x {
            nsm_burn: 0,
            pq_output_formats: Vec::new(),
            record: TransparentDisplayRecord {
                txid: Txid([tag; 32]),
                coinbase: false,
                metadata: TransactionMetadata {
                    fee: FeeState::Exact(10),
                    transparent_input_count: 0,
                    has_shielded_components: true,
                },
                outputs: vec![DisplayOutput {
                    value: 0,
                    script: vec![0x6a, 0x04, 0xde, 0xad, 0xbe, 0xef],
                }],
            },
            inputs: Vec::new(),
        }
    }

    #[test]
    fn full_details_round_trips_with_eventless_pq_tlv_and_tx_index_lookup() {
        let mut pq_record = sample_display_record(2, {
            let mut s = vec![0x01];
            s.extend_from_slice(&[0xaa; 32]);
            s
        });
        pq_record.pq_output_formats = vec![0x00];
        pq_record.inputs[0].script = {
            let mut s = vec![0x6a, 0x00, 0x01];
            s.extend_from_slice(&[0xbb; 32]);
            s
        };

        let records = vec![
            IndexedDisplayRecord::new(
                0,
                sample_display_record(1, vec![0x51]),
                RecordExtensions::from_entries(vec![RecordExtension {
                    tag: 0x0001, // non-critical
                    value: b"note".to_vec(),
                }])
                .unwrap(),
            )
            .unwrap(),
            IndexedDisplayRecord::plain(3, eventless_op_return(9)).unwrap(),
            IndexedDisplayRecord::plain(7, pq_record).unwrap(),
        ];

        let encoded = encode_block_frame(
            42,
            sample_hash(7),
            &BlockPayload::FullDetails(records.clone()),
            &RecordExtensions::empty(),
        )
        .unwrap();

        let decoded = decode_block_frame(&encoded).unwrap();
        assert_eq!(decoded.height, 42);
        assert_eq!(decoded.block_hash, sample_hash(7));
        assert_eq!(decoded.payload, BlockPayload::FullDetails(records.clone()));

        assert_eq!(
            decode_block_transaction_by_index(&encoded, 3).unwrap(),
            Some(records[1].clone())
        );
        assert_eq!(
            decode_block_transaction_by_index(&encoded, 7).unwrap(),
            Some(records[2].clone())
        );
        assert_eq!(
            decode_block_transaction_by_index(&encoded, 2).unwrap(),
            None
        );

        let expected_events = implied_events(
            42,
            records.iter().map(|entry| (entry.tx_index, &entry.record)),
        )
        .unwrap();
        assert_eq!(decode_block_events(&encoded).unwrap(), expected_events);
    }

    #[test]
    fn events_only_round_trips_and_refuses_display_read() {
        let events = vec![
            (
                LookupKey::Legacy(ScriptBytes::new(vec![0x51])),
                TransparentEvent::Receive(ReceiveEvent {
                    metadata: None,
                    height: 10,
                    txid: Txid([1; 32]),
                    transaction_index: 0,
                    output_index: 0,
                    value: 500,
                    coinbase: false,
                    pq: false,
                }),
            ),
            (
                LookupKey::pq(0x00, 0x01, [0x42; 32]),
                TransparentEvent::Spend(SpendEvent {
                    metadata: None,
                    height: 10,
                    spending_txid: Txid([2; 32]),
                    transaction_index: 1,
                    input_index: 0,
                    spent_txid: Txid([1; 32]),
                    spent_output_index: 0,
                    pq: true,
                }),
            ),
        ];

        let encoded = encode_block_frame(
            10,
            sample_hash(3),
            &BlockPayload::EventsOnly(events.clone()),
            &RecordExtensions::empty(),
        )
        .unwrap();
        assert_eq!(decode_block_events(&encoded).unwrap(), events);
        assert!(decode_block_display_records(&encoded).is_err());
        assert!(decode_block_transaction_by_index(&encoded, 0).is_err());
    }

    #[test]
    fn rejects_bad_crc_truncation_critical_tlv_duplicate_txid_and_non_monotonic_index() {
        let r1 = IndexedDisplayRecord::plain(2, sample_display_record(1, vec![0x51])).unwrap();
        let r2 = IndexedDisplayRecord::plain(2, sample_display_record(2, vec![0x52])).unwrap();
        assert!(encode_block_frame(
            1,
            sample_hash(1),
            &BlockPayload::FullDetails(vec![r1.clone(), r2]),
            &RecordExtensions::empty()
        )
        .is_err());

        let dup = IndexedDisplayRecord::plain(5, sample_display_record(1, vec![0x51])).unwrap();
        assert!(encode_block_frame(
            1,
            sample_hash(1),
            &BlockPayload::FullDetails(vec![r1.clone(), dup]),
            &RecordExtensions::empty()
        )
        .is_err());

        let mut encoded = encode_block_frame(
            1,
            sample_hash(1),
            &BlockPayload::FullDetails(vec![r1.clone()]),
            &RecordExtensions::empty(),
        )
        .unwrap();
        encoded[12] ^= 0xff;
        assert!(decode_block_frame(&encoded).is_err());
        assert!(decode_block_frame(&encoded[..encoded.len() - 5]).is_err());

        // Public encoder refuses unsupported critical TLV tags at write time.
        let critical = RecordExtensions::from_entries(vec![RecordExtension {
            tag: EXTENSION_CRITICAL_BIT | 0x0001,
            value: vec![1, 2, 3],
        }])
        .unwrap();
        assert!(encode_block_frame(
            1,
            sample_hash(1),
            &BlockPayload::FullDetails(vec![r1.clone()]),
            &critical,
        )
        .is_err());

        // A future-encoded critical TLV frame must also be rejected on decode.
        let with_critical = encode_block_frame_inner(
            1,
            sample_hash(1),
            &BlockPayload::FullDetails(vec![r1]),
            &critical,
            true,
        )
        .unwrap()
        .bytes;
        assert!(decode_block_frame(&with_critical).is_err());
    }

    #[test]
    fn rejects_unknown_fee_state_all_zero_event_and_malformed_tx_directory() {
        // Struct-literal IndexedDisplayRecord with FeeState::Unknown must be refused at encode.
        let mut unknown_fee = sample_display_record(1, vec![0x51]);
        unknown_fee.record.metadata.fee = FeeState::Unknown;
        let bad = IndexedDisplayRecord {
            tx_index: 0,
            record: unknown_fee,
            extensions: RecordExtensions::empty(),
        };
        assert!(encode_block_frame(
            1,
            sample_hash(1),
            &BlockPayload::FullDetails(vec![bad]),
            &RecordExtensions::empty(),
        )
        .is_err());

        // All-zero legacy ReceiveEvent at height 0 (EventError::Empty) must be refused at encode.
        let zero_record = TransparentDisplayRecordV2x {
            nsm_burn: 0,
            pq_output_formats: Vec::new(),
            record: TransparentDisplayRecord {
                txid: Txid([0; 32]),
                coinbase: false,
                metadata: TransactionMetadata {
                    fee: FeeState::Exact(0),
                    transparent_input_count: 0,
                    has_shielded_components: true,
                },
                outputs: vec![DisplayOutput {
                    value: 0,
                    script: vec![0x51],
                }],
            },
            inputs: Vec::new(),
        };
        let zero_indexed = IndexedDisplayRecord::plain(0, zero_record).unwrap();
        assert!(encode_block_frame(
            0,
            sample_hash(0),
            &BlockPayload::FullDetails(vec![zero_indexed]),
            &RecordExtensions::empty(),
        )
        .is_err());

        // Checksum-valid frame with unsorted tx_directory must be rejected by point lookup too.
        let r1 = IndexedDisplayRecord::plain(1, sample_display_record(1, vec![0x51])).unwrap();
        let r2 = IndexedDisplayRecord::plain(2, sample_display_record(2, vec![0x52])).unwrap();
        let mut raw = encode_block_frame(
            1,
            sample_hash(1),
            &BlockPayload::FullDetails(vec![r1, r2]),
            &RecordExtensions::empty(),
        )
        .unwrap();
        // Overwrite first tx_index (offset = FRAME_HEADER_MIN_BYTES + 4 = 54) from 1 to 5.
        let dir_start = FRAME_HEADER_MIN_BYTES + 4;
        raw[dir_start..dir_start + 2].copy_from_slice(&5u16.to_le_bytes());
        let body_len = raw.len() - 4;
        let new_crc = crc32c(&raw[..body_len]);
        raw[body_len..].copy_from_slice(&new_crc.to_le_bytes());
        assert!(decode_block_transaction_by_index(&raw, 2).is_err());
    }

    #[test]
    fn empty_blocks_round_trip_in_both_modes() {
        for payload in [
            BlockPayload::EventsOnly(Vec::new()),
            BlockPayload::FullDetails(Vec::new()),
        ] {
            let encoded =
                encode_block_frame(0, sample_hash(0), &payload, &RecordExtensions::empty())
                    .unwrap();
            let decoded = decode_block_frame(&encoded).unwrap();
            assert_eq!(decoded.payload, payload);
            assert_eq!(decode_block_events(&encoded).unwrap(), Vec::new());
        }
    }

    #[test]
    fn full_details_fast_events_decoder_matches_implied_events_for_legacy_pq_and_eventless() {
        let coinbase = IndexedDisplayRecord::plain(
            0,
            TransparentDisplayRecordV2x {
                nsm_burn: 0,
                pq_output_formats: Vec::new(),
                record: TransparentDisplayRecord {
                    txid: Txid([0xaa; 32]),
                    coinbase: true,
                    metadata: TransactionMetadata {
                        fee: FeeState::NotApplicable,
                        transparent_input_count: 0,
                        has_shielded_components: false,
                    },
                    outputs: vec![
                        DisplayOutput {
                            value: 625_000_000,
                            script: vec![0x76, 0xa9, 0x14, 1, 2, 3, 0x88, 0xac],
                        },
                        DisplayOutput {
                            value: 0,
                            script: vec![0x6a, 0x04, 0xde, 0xad, 0xbe, 0xef],
                        },
                    ],
                },
                inputs: Vec::new(),
            },
        )
        .unwrap();

        let pq_commit = [0x42u8; 32];
        let mut pq_output_payload = vec![0x01u8];
        pq_output_payload.extend_from_slice(&pq_commit);
        let pq_in_key = LookupKey::pq(0x02, 0x01, [0x77; 32]);
        let pq_spend = TransparentDisplayRecordV2x {
            nsm_burn: 500,
            pq_output_formats: vec![0x02],
            record: TransparentDisplayRecord {
                txid: Txid([0xbb; 32]),
                coinbase: false,
                metadata: TransactionMetadata {
                    fee: FeeState::Exact(1_500),
                    transparent_input_count: 2,
                    has_shielded_components: false,
                },
                outputs: vec![
                    DisplayOutput {
                        value: 10_000,
                        script: vec![0x51],
                    },
                    DisplayOutput {
                        value: 20_000,
                        script: pq_output_payload,
                    },
                ],
            },
            inputs: vec![
                DisplayInput {
                    prevout_txid: Txid([0x11; 32]),
                    prevout_index: 0,
                    value: 12_000,
                    script: vec![0x52],
                },
                DisplayInput {
                    prevout_txid: Txid([0x22; 32]),
                    prevout_index: 3,
                    value: 20_000,
                    script: pq_in_key.to_table_key().unwrap().into_owned(),
                },
            ],
        };
        pq_spend.validate().unwrap();
        let pq_rec = IndexedDisplayRecord::new(
            4,
            pq_spend,
            RecordExtensions::from_entries(vec![RecordExtension {
                tag: 0x0042,
                value: vec![1, 2, 3],
            }])
            .unwrap(),
        )
        .unwrap();

        let eventless = IndexedDisplayRecord::plain(
            9,
            TransparentDisplayRecordV2x {
                nsm_burn: 0,
                pq_output_formats: Vec::new(),
                record: TransparentDisplayRecord {
                    txid: Txid([0xcc; 32]),
                    coinbase: false,
                    metadata: TransactionMetadata {
                        fee: FeeState::Exact(10_000),
                        transparent_input_count: 0,
                        has_shielded_components: true,
                    },
                    outputs: vec![DisplayOutput {
                        value: 0,
                        script: vec![0x6a, 0x02, 0xca, 0xfe],
                    }],
                },
                inputs: Vec::new(),
            },
        )
        .unwrap();

        let encoded = encode_block_frame(
            123_456,
            sample_hash(99),
            &BlockPayload::FullDetails(vec![coinbase, pq_rec, eventless]),
            &RecordExtensions::empty(),
        )
        .unwrap();

        let decoded_records = decode_block_display_records(&encoded).unwrap();
        let reference = implied_events(
            123_456,
            decoded_records.iter().map(|r| (r.tx_index, &r.record)),
        )
        .unwrap();
        let fast = decode_block_events(&encoded).unwrap();
        assert_eq!(fast, reference);
        assert_eq!(fast.len(), 5);
    }
}
