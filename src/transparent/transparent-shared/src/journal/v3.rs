//! Read-only codecs from wallet-pir 2afc7784. Only the upgrade reader calls these.
use super::display_journal::IndexedEvents;
use super::events::EventStoreError as Error;
use zakura_pir_protocol::transparent::{
    events::{
        decode_varint, TransactionMetadata, TransparentEvent, Txid, MAX_EVENT_BYTES, MAX_MONEY,
    },
    filter::{LookupKey, ScriptBytes},
    shard::{
        txid_v1::MAX_OUTPUTS,
        txid_v2x::{TransparentDisplayRecordV2x, MAX_RECORD_BYTES, VERSION},
    },
};

fn invalid() -> Error {
    Error::Invariant("invalid v3 display sidecar".into())
}

fn take<'a>(bytes: &mut &'a [u8], n: usize) -> Result<&'a [u8], Error> {
    let (head, rest) = bytes.split_at_checked(n).ok_or_else(invalid)?;
    *bytes = rest;
    Ok(head)
}

fn number(bytes: &mut &[u8], max: u64) -> Result<u64, Error> {
    let (value, n) = decode_varint(bytes, max)?;
    *bytes = &bytes[n..];
    Ok(value)
}

/// Both codecs share the v1 body and the input list. Locate their boundary
/// and let the current decoder validate the whole record, including inputs.
pub(super) fn lift(txid: Txid, payload: &[u8]) -> Result<TransparentDisplayRecordV2x, Error> {
    let mut rest = payload;
    let header = take(&mut rest, 2)?;
    if header[0] != 0xf2 || payload.len() > MAX_RECORD_BYTES - 2 {
        return Err(invalid());
    }
    let (_, used) = TransactionMetadata::decode(rest, header[1] & !1, header[1] & 1 != 0)?;
    take(&mut rest, used)?;
    for _ in 0..number(&mut rest, MAX_OUTPUTS as u64)? {
        number(&mut rest, MAX_MONEY)?;
        let size = number(&mut rest, 2_000_000)?;
        take(&mut rest, size as usize)?;
    }
    let mut lifted = Vec::with_capacity(payload.len() + 2);
    lifted.push(VERSION);
    lifted.extend_from_slice(&payload[1..payload.len() - rest.len()]);
    lifted.extend([0, 0]); // Pre-NU8 transactions have zero burn and no PQ outputs.
    lifted.extend_from_slice(rest);
    TransparentDisplayRecordV2x::decode(txid, &lifted).map_err(|e| Error::Invariant(e.to_string()))
}

pub(super) fn oversized(mut bytes: &[u8]) -> Result<IndexedEvents, Error> {
    let mut events = Vec::new();
    for _ in 0..number(&mut bytes, (256 << 20) / 10_000)? {
        let length = number(&mut bytes, 2_000_000)?;
        if length <= 10_000 {
            return Err(invalid());
        }
        let script = ScriptBytes::new(take(&mut bytes, length as usize)?.to_vec());
        let length = number(&mut bytes, MAX_EVENT_BYTES as u64)?;
        let event = TransparentEvent::from_bytes(take(&mut bytes, length as usize)?)?;
        if event.is_pq() {
            return Err(invalid());
        }
        events.push((LookupKey::Legacy(script), event));
    }
    if !bytes.is_empty() {
        return Err(invalid());
    }
    Ok(events)
}
