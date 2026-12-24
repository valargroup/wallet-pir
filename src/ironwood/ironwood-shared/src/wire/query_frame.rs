//! 52-byte `ZKP1` (PKI Registry) and `ZDQ1` (Payment Discovery) PIR query/reply wire framing
//! (`28,212 B` framed request, `10,292 B` framed reply).

use crate::error::PirError;
use crate::protocol::{
    SessionId, DIGEST_BYTES, P8_PUBLIC_SETUP_BYTES, P8_QUERY_REPLY_BYTES, P8_QUERY_REQUEST_BYTES,
    P8_RAW_QUERY_PAYLOAD_BYTES, P8_RAW_REPLY_PAYLOAD_BYTES,
};

/// Four-byte wire magic identifying Ironwood PKI PIR v1 query frames.
pub const QUERY_MAGIC_BYTES: [u8; 4] = *b"ZKP1";
/// Four-byte wire magic identifying Ironwood Discovery PIR v1 query frames.
pub const DISCOVERY_QUERY_MAGIC: [u8; 4] = *b"ZDQ1";
/// Random client nonce length echoed in query responses to bind reply to request.
pub const QUERY_NONCE_BYTES: u32 = 16;
/// Fixed query/response header length: `magic(4) || session_id(32) || nonce(16) = 52 B`.
pub const QUERY_HEADER_BYTES: u32 = 52;

const _: () = {
    assert!(QUERY_HEADER_BYTES == 4 + DIGEST_BYTES + QUERY_NONCE_BYTES);
    assert!(QUERY_HEADER_BYTES + P8_RAW_QUERY_PAYLOAD_BYTES == P8_QUERY_REQUEST_BYTES);
    assert!(QUERY_HEADER_BYTES + P8_RAW_REPLY_PAYLOAD_BYTES == P8_QUERY_REPLY_BYTES);
    assert!(P8_PUBLIC_SETUP_BYTES == 45_056);
};

/// 52-byte header prefixed to every `/registry/v1/query` request and echoed in its response.
#[derive(Copy, Clone, Eq, PartialEq, Hash, Debug)]
pub struct QueryHeader {
    /// Four-byte protocol magic (`*b"ZKP1"`).
    pub magic: [u8; 4],
    /// Target PKI table content-addressed session identifier.
    pub session_id: SessionId,
    /// Client-chosen 16-byte nonce echoed verbatim in the reply frame.
    pub nonce: [u8; QUERY_NONCE_BYTES as usize],
}

impl QueryHeader {
    /// Constructs a canonical `ZKP1` PKI query header for `session_id` and client `nonce`.
    pub const fn new(session_id: SessionId, nonce: [u8; QUERY_NONCE_BYTES as usize]) -> Self {
        Self {
            magic: QUERY_MAGIC_BYTES,
            session_id,
            nonce,
        }
    }

    /// Encodes the header into its exact 52-byte wire layout.
    pub fn encode(&self) -> [u8; QUERY_HEADER_BYTES as usize] {
        encode_header(self.magic, self.session_id, self.nonce)
    }

    /// Parses a 52-byte `ZKP1` query header from the prefix of `bytes`, verifying magic.
    pub fn parse(bytes: &[u8]) -> Result<Self, PirError> {
        let (magic, session_id, nonce) = parse_header_with_magic(bytes, QUERY_MAGIC_BYTES)?;
        Ok(Self {
            magic,
            session_id,
            nonce,
        })
    }
}

/// Frames a `28,160 B` native P8 query payload into a `28,212 B` `/registry/v1/query` request.
pub fn encode_query_request(header: &QueryHeader, payload: &[u8]) -> Result<Vec<u8>, PirError> {
    if header.magic != QUERY_MAGIC_BYTES {
        return Err(PirError::InvalidQueryFrame {
            reason: "invalid PKI query header magic",
        });
    }
    encode_frame(
        &header.encode(),
        payload,
        P8_RAW_QUERY_PAYLOAD_BYTES,
        P8_QUERY_REQUEST_BYTES,
    )
}

/// Validates and splits an untrusted `/registry/v1/query` request body (`28,212 B` exact).
///
/// Returns [`PirError::PayloadTooLarge`] (`HTTP 413`) when `body.len() > 28,212` and
/// [`PirError::InvalidQueryFrame`] (`HTTP 400`) on short bodies or bad magic.
pub fn parse_query_request(body: &[u8]) -> Result<(QueryHeader, &[u8]), PirError> {
    let max_len = P8_QUERY_REQUEST_BYTES as usize;
    if body.len() > max_len {
        return Err(PirError::PayloadTooLarge {
            max_bytes: P8_QUERY_REQUEST_BYTES,
            actual_bytes: body.len() as u64,
        });
    }
    let header = QueryHeader::parse(body)?;
    if body.len() != max_len {
        return Err(PirError::InvalidQueryFrame {
            reason: "request length does not equal P8_QUERY_REQUEST_BYTES (28,212 B)",
        });
    }
    Ok((header, &body[QUERY_HEADER_BYTES as usize..]))
}

/// Frames a `10,240 B` native P8 reply payload with the echoed 52-byte header (`10,292 B`).
pub fn encode_query_response(header: &QueryHeader, reply: &[u8]) -> Result<Vec<u8>, PirError> {
    if header.magic != QUERY_MAGIC_BYTES {
        return Err(PirError::InvalidQueryFrame {
            reason: "invalid PKI reply header magic",
        });
    }
    encode_frame(
        &header.encode(),
        reply,
        P8_RAW_REPLY_PAYLOAD_BYTES,
        P8_QUERY_REPLY_BYTES,
    )
}

/// Validates a `/registry/v1/query` response body (`10,292 B` exact) and verifies the echoed
/// 52-byte header matches `expected_header` verbatim.
pub fn parse_query_response<'a>(
    expected_header: &QueryHeader,
    body: &'a [u8],
) -> Result<&'a [u8], PirError> {
    if body.len() != P8_QUERY_REPLY_BYTES as usize {
        return Err(PirError::InvalidQueryFrame {
            reason: "response length does not equal P8_QUERY_REPLY_BYTES (10,292 B)",
        });
    }
    let header_len = QUERY_HEADER_BYTES as usize;
    if body[..header_len] != expected_header.encode() {
        return Err(PirError::InvalidQueryFrame {
            reason: "response header does not echo request header",
        });
    }
    Ok(&body[header_len..])
}

/// 52-byte header prefixed to every `/discovery/v1/query/{session_id}` request and reply.
#[derive(Copy, Clone, Eq, PartialEq, Hash, Debug)]
pub struct DiscoveryQueryHeader {
    /// Four-byte protocol magic (`*b"ZDQ1"`).
    pub magic: [u8; 4],
    /// Target discovery span content-addressed session identifier.
    pub session_id: SessionId,
    /// Client-chosen 16-byte nonce echoed verbatim in the reply frame.
    pub nonce: [u8; QUERY_NONCE_BYTES as usize],
}

impl DiscoveryQueryHeader {
    /// Constructs a canonical `ZDQ1` discovery query header for `session_id` and client `nonce`.
    pub const fn new(session_id: SessionId, nonce: [u8; QUERY_NONCE_BYTES as usize]) -> Self {
        Self {
            magic: DISCOVERY_QUERY_MAGIC,
            session_id,
            nonce,
        }
    }

    /// Encodes the header into its exact 52-byte wire layout.
    pub fn encode(&self) -> [u8; QUERY_HEADER_BYTES as usize] {
        encode_header(self.magic, self.session_id, self.nonce)
    }

    /// Parses a 52-byte `ZDQ1` query header from the prefix of `bytes`, verifying magic.
    pub fn parse(bytes: &[u8]) -> Result<Self, PirError> {
        let (magic, session_id, nonce) = parse_header_with_magic(bytes, DISCOVERY_QUERY_MAGIC)?;
        Ok(Self {
            magic,
            session_id,
            nonce,
        })
    }
}

/// Frames a `28,160 B` raw discovery query payload into a `28,212 B` `ZDQ1` request frame.
pub fn encode_discovery_query_frame(
    header: &DiscoveryQueryHeader,
    raw_payload: &[u8],
) -> Result<Vec<u8>, PirError> {
    if header.magic != DISCOVERY_QUERY_MAGIC {
        return Err(PirError::InvalidQueryFrame {
            reason: "invalid discovery query header magic",
        });
    }
    encode_frame(
        &header.encode(),
        raw_payload,
        P8_RAW_QUERY_PAYLOAD_BYTES,
        P8_QUERY_REQUEST_BYTES,
    )
}

/// Validates and splits a `28,212 B` `ZDQ1` discovery query frame against URL
/// `expected_session_id`.
///
/// Fails closed with [`PirError::PayloadTooLarge`] on oversized frames and
/// [`PirError::InvalidQueryFrame`] on length, magic, or `session_id` mismatch.
pub fn parse_discovery_query_frame(
    frame: &[u8],
    expected_session_id: SessionId,
) -> Result<(DiscoveryQueryHeader, &[u8]), PirError> {
    let max_len = P8_QUERY_REQUEST_BYTES as usize;
    if frame.len() > max_len {
        return Err(PirError::PayloadTooLarge {
            max_bytes: P8_QUERY_REQUEST_BYTES,
            actual_bytes: frame.len() as u64,
        });
    }
    let header = DiscoveryQueryHeader::parse(frame)?;
    if frame.len() != max_len {
        return Err(PirError::InvalidQueryFrame {
            reason: "discovery query frame length does not equal P8_QUERY_REQUEST_BYTES (28,212 B)",
        });
    }
    if header.session_id != expected_session_id {
        return Err(PirError::InvalidQueryFrame {
            reason: "discovery query header session_id does not match URL path session_id",
        });
    }
    Ok((header, &frame[QUERY_HEADER_BYTES as usize..]))
}

/// Frames a `10,240 B` raw discovery reply payload with the echoed 52-byte `ZDQ1` header.
pub fn encode_discovery_reply_frame(
    header: &DiscoveryQueryHeader,
    raw_reply: &[u8],
) -> Result<Vec<u8>, PirError> {
    if header.magic != DISCOVERY_QUERY_MAGIC {
        return Err(PirError::InvalidQueryFrame {
            reason: "invalid discovery reply header magic",
        });
    }
    encode_frame(
        &header.encode(),
        raw_reply,
        P8_RAW_REPLY_PAYLOAD_BYTES,
        P8_QUERY_REPLY_BYTES,
    )
}

/// Validates a `10,292 B` `ZDQ1` discovery reply frame against the client's `expected_header`.
pub fn parse_discovery_reply_frame<'a>(
    frame: &'a [u8],
    expected_header: &DiscoveryQueryHeader,
) -> Result<&'a [u8], PirError> {
    if frame.len() != P8_QUERY_REPLY_BYTES as usize {
        return Err(PirError::InvalidQueryFrame {
            reason: "discovery reply length does not equal P8_QUERY_REPLY_BYTES (10,292 B)",
        });
    }
    let header_len = QUERY_HEADER_BYTES as usize;
    if frame[..header_len] != expected_header.encode() {
        return Err(PirError::InvalidQueryFrame {
            reason: "discovery reply header does not echo request header",
        });
    }
    Ok(&frame[header_len..])
}

fn encode_header(
    magic: [u8; 4],
    session_id: SessionId,
    nonce: [u8; QUERY_NONCE_BYTES as usize],
) -> [u8; QUERY_HEADER_BYTES as usize] {
    let mut out = [0u8; QUERY_HEADER_BYTES as usize];
    out[0..4].copy_from_slice(&magic);
    out[4..36].copy_from_slice(session_id.as_bytes());
    out[36..52].copy_from_slice(&nonce);
    out
}

fn parse_header_with_magic(
    bytes: &[u8],
    expected_magic: [u8; 4],
) -> Result<([u8; 4], SessionId, [u8; QUERY_NONCE_BYTES as usize]), PirError> {
    if bytes.len() < QUERY_HEADER_BYTES as usize {
        return Err(PirError::InvalidQueryFrame {
            reason: "frame shorter than 52-byte header",
        });
    }
    let magic: [u8; 4] = bytes[0..4].try_into().expect("4-byte magic slice");
    if magic != expected_magic {
        return Err(PirError::InvalidQueryFrame {
            reason: "unrecognized query magic",
        });
    }
    let session_bytes: [u8; 32] = bytes[4..36].try_into().expect("32-byte session slice");
    let nonce: [u8; 16] = bytes[36..52].try_into().expect("16-byte nonce slice");
    Ok((magic, SessionId::from_bytes(session_bytes), nonce))
}

fn encode_frame(
    header_bytes: &[u8; QUERY_HEADER_BYTES as usize],
    payload: &[u8],
    expected_payload_bytes: u32,
    total_bytes: u32,
) -> Result<Vec<u8>, PirError> {
    if payload.len() != expected_payload_bytes as usize {
        return Err(PirError::InvalidQueryFrame {
            reason: "raw PIR payload length mismatch",
        });
    }
    let mut out = Vec::with_capacity(total_bytes as usize);
    out.extend_from_slice(header_bytes);
    out.extend_from_slice(payload);
    Ok(out)
}
