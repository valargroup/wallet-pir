//! Fallback `CompactTxStreamer` gRPC reader over HTTP/2 for NU9 Ironwood blocks
//! (e.g. Ztreamer / lightwalletd endpoints such as `https://nu9-devnet.valargroup.dev`).
//!
//! Fetches `CompactBlock` metadata (`height`, `hash`, `prevHash`, `chainMetadata.ironwoodCommitmentCount`,
//! and per-tx Ironwood action counts) via `GetBlock`, pulls full serialized v7 transactions
//! via `GetTransaction` for every non-coinbase transaction with Ironwood outputs, decodes
//! Hinoki `IronwoodJoinSplit` `1,952`-byte payloads via `zakura-transaction-wire`, verifies
//! `txid` and leaf-count consistency, and emits [`IronwoodBlockPayloads`].

use std::collections::HashMap;
#[cfg(feature = "grpc")]
use std::time::Duration;

use crate::NodeError;

use super::decode::{classify_raw_block_payloads, decode_raw_transaction_ironwood_bundle};
use super::{
    IronwoodBlockPayloads, MAX_BLOCK_ACTIONS_DECODE, MAX_BLOCK_OPAQUE_PAYLOAD_BYTES_DECODE,
    RawBlockOpaquePayloads, RawOpaquePayloadAction,
};

#[cfg(feature = "grpc")]
const METHOD_GET_LATEST_BLOCK: &str = "/cash.z.wallet.sdk.rpc.CompactTxStreamer/GetLatestBlock";
#[cfg(feature = "grpc")]
const METHOD_GET_BLOCK: &str = "/cash.z.wallet.sdk.rpc.CompactTxStreamer/GetBlock";
#[cfg(feature = "grpc")]
const METHOD_GET_TRANSACTION: &str = "/cash.z.wallet.sdk.rpc.CompactTxStreamer/GetTransaction";

/// Decoded transaction metadata from one `CompactBlock.vtx` entry.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CompactTxMeta {
    /// Zero-based transaction index within the block (`0` is coinbase).
    pub index: u64,
    /// Transaction hash (txid) in protocol byte order.
    pub hash: [u8; 32],
    /// Number of Ironwood actions / JoinSplit outputs reported in `CompactTx.ironwoodActions`.
    pub ironwood_action_count: u64,
}

/// Decoded header, Ironwood tree size, and compact transaction list from a `CompactBlock`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DecodedCompactBlock {
    /// Canonical block height.
    pub height: u32,
    /// Block hash in protocol byte order.
    pub hash: [u8; 32],
    /// Previous block hash in protocol byte order (`[0; 32]` at genesis when omitted).
    pub prev_hash: [u8; 32],
    /// End-of-block Ironwood commitment tree size from `ChainMetadata.ironwoodCommitmentCount`.
    pub ironwood_tree_size: Option<u64>,
    /// Shielded transactions included in the compact block in ascending `index` order.
    pub vtx: Vec<CompactTxMeta>,
}

/// Fallback HTTP/2 `CompactTxStreamer` gRPC client for reading NU9 Ironwood blocks
/// when direct `zakurad` JSON-RPC is unavailable.
#[cfg(feature = "grpc")]
#[derive(Clone, Debug)]
pub struct GrpcIronwoodClient {
    base_url: String,
    http: reqwest::Client,
}

#[cfg(feature = "grpc")]
impl GrpcIronwoodClient {
    /// Creates a `CompactTxStreamer` gRPC client pointing at `endpoint`
    /// (e.g. `"https://nu9-devnet.valargroup.dev"` or `"http://127.0.0.1:9067"`).
    pub fn new(endpoint: impl Into<String>) -> Result<Self, NodeError> {
        let base_url = endpoint.into().trim_end_matches('/').to_owned();
        if !(base_url.starts_with("https://") || base_url.starts_with("http://")) {
            return Err(NodeError::Block(format!(
                "gRPC endpoint must start with http:// or https://: {base_url}"
            )));
        }
        let mut builder = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(10))
            .timeout(Duration::from_secs(30));
        if base_url.starts_with("http://") {
            builder = builder.http2_prior_knowledge();
        }
        let http = builder
            .build()
            .map_err(|err| NodeError::Block(format!("gRPC client build failed: {err}")))?;
        Ok(Self { base_url, http })
    }

    /// Returns the base URL configured for this client.
    pub fn base_url(&self) -> &str {
        &self.base_url
    }

    /// Queries `CompactTxStreamer/GetLatestBlock` and returns the chain tip height.
    pub async fn latest_block_height(&self) -> Result<u32, NodeError> {
        let response = self.unary_call(METHOD_GET_LATEST_BLOCK, &[]).await?;
        decode_block_id_height(&response)
    }

    /// Queries `CompactTxStreamer/GetBlock` for `height` and parses the `CompactBlock`.
    pub async fn compact_block(&self, height: u32) -> Result<DecodedCompactBlock, NodeError> {
        let request = encode_block_id(u64::from(height));
        let response = self.unary_call(METHOD_GET_BLOCK, &request).await?;
        let block = decode_compact_block(&response)?;
        if block.height != height {
            return Err(NodeError::Block(format!(
                "gRPC GetBlock returned height {} for requested height {height}",
                block.height
            )));
        }
        Ok(block)
    }

    /// Queries `CompactTxStreamer/GetBlock` for `height` and returns the protocol-order block hash.
    pub async fn block_hash_at(&self, height: u32) -> Result<[u8; 32], NodeError> {
        Ok(self.compact_block(height).await?.hash)
    }

    /// Queries `CompactTxStreamer/GetTransaction` for protocol-order `tx_hash` and returns raw tx bytes.
    pub async fn raw_transaction(&self, tx_hash: [u8; 32]) -> Result<Vec<u8>, NodeError> {
        let request = encode_tx_filter_hash(&tx_hash);
        let response = self.unary_call(METHOD_GET_TRANSACTION, &request).await?;
        let (data, _height) = decode_raw_transaction(&response)?;
        Ok(data)
    }

    /// Fetches `CompactBlock(height)` plus `GetTransaction` for every non-coinbase
    /// transaction containing Ironwood outputs, decodes all Hinoki `IronwoodJoinSplit`
    /// `1,952`-byte payloads, verifies `txid` and tree-size alignment, and classifies
    /// PKI registrations and `tag_0`-keyed Discovery entries.
    pub async fn ironwood_block_payloads(
        &self,
        height: u32,
    ) -> Result<IronwoodBlockPayloads, NodeError> {
        let compact = self.compact_block(height).await?;
        let mut raw_txs = HashMap::new();
        for tx in &compact.vtx {
            if tx.index == 0 || tx.ironwood_action_count == 0 {
                continue;
            }
            let raw = self.raw_transaction(tx.hash).await?;
            raw_txs.insert(tx.hash, raw);
        }
        build_block_payloads_from_compact(&compact, &raw_txs)
    }

    async fn unary_call(&self, method_path: &str, proto_body: &[u8]) -> Result<Vec<u8>, NodeError> {
        let url = format!("{}{}", self.base_url, method_path);
        let framed = frame_grpc_message(proto_body)?;
        let resp = self
            .http
            .post(&url)
            .header("content-type", "application/grpc")
            .header("te", "trailers")
            .header("grpc-accept-encoding", "identity")
            .body(framed)
            .send()
            .await
            .map_err(|err| {
                NodeError::Block(format!("gRPC {method_path} transport error: {err}"))
            })?;

        let status = resp.status();
        if !status.is_success() {
            return Err(NodeError::Block(format!(
                "gRPC {method_path} returned HTTP {status}"
            )));
        }
        if let Some(grpc_status) = resp
            .headers()
            .get("grpc-status")
            .and_then(|v| v.to_str().ok())
            && grpc_status != "0"
        {
            let msg = resp
                .headers()
                .get("grpc-message")
                .and_then(|v| v.to_str().ok())
                .unwrap_or("");
            return Err(NodeError::Block(format!(
                "gRPC {method_path} failed with grpc-status={grpc_status} ({msg})"
            )));
        }

        let body = resp.bytes().await.map_err(|err| {
            NodeError::Block(format!("gRPC {method_path} body read failed: {err}"))
        })?;
        unframe_grpc_message(&body, method_path)
    }
}

/// Assembles and classifies [`IronwoodBlockPayloads`] from a decoded `CompactBlock` and
/// a map of raw serialized transactions keyed by protocol-order `txid`.
///
/// Enforces:
/// - `ironwood_tree_size` is present whenever any Ironwood action exists in the block
///   and `>= total_block_ironwood_actions`;
/// - coinbase (`index == 0`) advances global `action_pos` without being indexed;
/// - every non-coinbase transaction with `ironwood_action_count > 0` is present in
///   `raw_txs_by_hash`, decodes cleanly via `zakura-transaction-wire`, matches `vtx.hash`,
///   and matches `vtx.ironwood_action_count`;
/// - per-block action and payload byte DoS caps are enforced.
pub fn build_block_payloads_from_compact(
    compact: &DecodedCompactBlock,
    raw_txs_by_hash: &HashMap<[u8; 32], Vec<u8>>,
) -> Result<IronwoodBlockPayloads, NodeError> {
    let mut total_block_ironwood_actions: u64 = 0;
    for tx in &compact.vtx {
        total_block_ironwood_actions = total_block_ironwood_actions
            .checked_add(tx.ironwood_action_count)
            .ok_or_else(|| {
                NodeError::Block("compact block Ironwood action count overflow".into())
            })?;
    }

    let ironwood_tree_size = match compact.ironwood_tree_size {
        Some(size) => size,
        None if total_block_ironwood_actions == 0 => 0,
        None => {
            return Err(NodeError::Block(
                "CompactBlock missing chainMetadata.ironwoodCommitmentCount for block with Ironwood actions"
                    .into(),
            ));
        }
    };

    let mut cursor_pos = ironwood_tree_size
        .checked_sub(total_block_ironwood_actions)
        .ok_or_else(|| {
            NodeError::Block(format!(
                "CompactBlock ironwoodCommitmentCount ({ironwood_tree_size}) < block Ironwood actions ({total_block_ironwood_actions})"
            ))
        })?;

    let mut actions = Vec::new();
    let mut total_payload_bytes = 0usize;

    for tx in &compact.vtx {
        if tx.index == 0 || tx.ironwood_action_count == 0 {
            cursor_pos = cursor_pos.saturating_add(tx.ironwood_action_count);
            continue;
        }
        let raw_tx = raw_txs_by_hash.get(&tx.hash).ok_or_else(|| {
            NodeError::Block(format!(
                "missing raw transaction {} (index {}) for CompactBlock height {}",
                crate::hash::display(&tx.hash),
                tx.index,
                compact.height
            ))
        })?;
        let decoded = decode_raw_transaction_ironwood_bundle(raw_tx)?;
        if decoded.txid != tx.hash {
            return Err(NodeError::Block(format!(
                "GetTransaction txid {} does not match CompactTx hash {}",
                crate::hash::display(&decoded.txid),
                crate::hash::display(&tx.hash)
            )));
        }
        if decoded.total_ironwood_notes != tx.ironwood_action_count {
            return Err(NodeError::Block(format!(
                "raw tx {} has {} Ironwood notes, CompactTx reported {}",
                crate::hash::display(&tx.hash),
                decoded.total_ironwood_notes,
                tx.ironwood_action_count
            )));
        }
        if decoded.is_coinbase {
            cursor_pos = cursor_pos.saturating_add(tx.ironwood_action_count);
            continue;
        }

        let ordinary_prefix = decoded
            .total_ironwood_notes
            .saturating_sub(decoded.joinsplit_outputs.len() as u64);
        cursor_pos = cursor_pos
            .checked_add(ordinary_prefix)
            .ok_or_else(|| NodeError::Block("Ironwood action_pos overflow".into()))?;

        let tx_index = u32::try_from(tx.index)
            .map_err(|_| NodeError::Block("CompactTx index exceeds u32::MAX".into()))?;

        if actions
            .len()
            .saturating_add(decoded.joinsplit_outputs.len())
            > MAX_BLOCK_ACTIONS_DECODE
        {
            return Err(NodeError::Block(format!(
                "block Ironwood opaque payload action count exceeds limit {MAX_BLOCK_ACTIONS_DECODE}"
            )));
        }

        for (action_index_usize, output) in decoded.joinsplit_outputs.into_iter().enumerate() {
            total_payload_bytes = total_payload_bytes.saturating_add(output.opaque_payload.len());
            if total_payload_bytes > MAX_BLOCK_OPAQUE_PAYLOAD_BYTES_DECODE {
                return Err(NodeError::Block(format!(
                    "block Ironwood opaque payload bytes exceed limit {MAX_BLOCK_OPAQUE_PAYLOAD_BYTES_DECODE}"
                )));
            }
            let action_index = u32::try_from(action_index_usize)
                .map_err(|_| NodeError::Block("action index exceeds u32::MAX".into()))?;
            let action_pos = cursor_pos;
            cursor_pos = cursor_pos
                .checked_add(1)
                .ok_or_else(|| NodeError::Block("Ironwood action_pos overflow".into()))?;
            actions.push(RawOpaquePayloadAction {
                height: compact.height,
                tx_index,
                action_index,
                action_pos,
                nullifier: output.nullifier,
                cmx: output.cmx,
                ephemeral_key: output.ephemeral_key,
                enc_ciphertext_prefix: output.enc_ciphertext_prefix,
                opaque_payload: output.opaque_payload,
            });
        }
    }

    debug_assert_eq!(cursor_pos, ironwood_tree_size);

    Ok(classify_raw_block_payloads(RawBlockOpaquePayloads {
        height: compact.height,
        block_hash: compact.hash,
        prev_block_hash: compact.prev_hash,
        ironwood_tree_size,
        actions,
    }))
}

/// Frames a single uncompressed gRPC unary message (`[0x00, len_be32, payload...]`).
pub fn frame_grpc_message(payload: &[u8]) -> Result<Vec<u8>, NodeError> {
    let len = u32::try_from(payload.len())
        .map_err(|_| NodeError::Block("gRPC request payload exceeds u32::MAX".into()))?;
    let mut out = Vec::with_capacity(5 + payload.len());
    out.push(0u8);
    out.extend_from_slice(&len.to_be_bytes());
    out.extend_from_slice(payload);
    Ok(out)
}

/// Unframes a single uncompressed gRPC unary response body.
pub fn unframe_grpc_message(body: &[u8], method_path: &str) -> Result<Vec<u8>, NodeError> {
    if body.len() < 5 {
        return Err(NodeError::Block(format!(
            "gRPC {method_path} response truncated ({} bytes)",
            body.len()
        )));
    }
    if body[0] != 0 {
        return Err(NodeError::Block(format!(
            "gRPC {method_path} returned unsupported compression flag {}",
            body[0]
        )));
    }
    let len = u32::from_be_bytes(body[1..5].try_into().expect("4 bytes")) as usize;
    if body.len() != 5 + len {
        return Err(NodeError::Block(format!(
            "gRPC {method_path} frame length mismatch: header={len}, actual={}",
            body.len() - 5
        )));
    }
    Ok(body[5..].to_vec())
}

/// Encodes `BlockID { height }` (field 1, varint).
pub fn encode_block_id(height: u64) -> Vec<u8> {
    let mut out = Vec::with_capacity(10);
    if height != 0 {
        out.push(0x08);
        write_varint(&mut out, height);
    }
    out
}

/// Encodes `TxFilter { hash }` (field 3, 32-byte protocol-order hash).
pub fn encode_tx_filter_hash(tx_hash: &[u8; 32]) -> Vec<u8> {
    let mut out = Vec::with_capacity(34);
    out.push(0x1a); // field 3, wire type 2
    out.push(32);
    out.extend_from_slice(tx_hash);
    out
}

/// Decodes `BlockID.height` (field 1, varint).
pub fn decode_block_id_height(bytes: &[u8]) -> Result<u32, NodeError> {
    let mut pos = 0usize;
    let mut height: u64 = 0;
    while pos < bytes.len() {
        let tag = read_varint(bytes, &mut pos)?;
        let field = tag >> 3;
        let wire_type = tag & 0x07;
        match (field, wire_type) {
            (1, 0) => height = read_varint(bytes, &mut pos)?,
            _ => skip_field(bytes, &mut pos, wire_type)?,
        }
    }
    u32::try_from(height).map_err(|_| NodeError::Block("BlockID height exceeds u32::MAX".into()))
}

/// Decodes `RawTransaction` (`field 1 = bytes data`, `field 2 = uint64 height`).
pub fn decode_raw_transaction(bytes: &[u8]) -> Result<(Vec<u8>, u64), NodeError> {
    let mut pos = 0usize;
    let mut data: Option<Vec<u8>> = None;
    let mut height: u64 = 0;
    while pos < bytes.len() {
        let tag = read_varint(bytes, &mut pos)?;
        let field = tag >> 3;
        let wire_type = tag & 0x07;
        match (field, wire_type) {
            (1, 2) => data = Some(read_bytes(bytes, &mut pos)?.to_vec()),
            (2, 0) => height = read_varint(bytes, &mut pos)?,
            _ => skip_field(bytes, &mut pos, wire_type)?,
        }
    }
    let data = data.ok_or_else(|| NodeError::Block("RawTransaction missing data field".into()))?;
    Ok((data, height))
}

/// Decodes a `CompactBlock` protobuf message (lightwalletd / Ztreamer v0.5 schema).
pub fn decode_compact_block(bytes: &[u8]) -> Result<DecodedCompactBlock, NodeError> {
    let mut pos = 0usize;
    let mut height: Option<u64> = None;
    let mut hash: Option<[u8; 32]> = None;
    let mut prev_hash = [0u8; 32];
    let mut prev_hash_seen = false;
    let mut vtx = Vec::new();
    let mut ironwood_tree_size: Option<u64> = None;

    while pos < bytes.len() {
        let tag = read_varint(bytes, &mut pos)?;
        let field = tag >> 3;
        let wire_type = tag & 0x07;
        match (field, wire_type) {
            (2, 0) => height = Some(read_varint(bytes, &mut pos)?),
            (3, 2) => {
                let raw = read_bytes(bytes, &mut pos)?;
                hash = Some(raw.try_into().map_err(|_| {
                    NodeError::Block(format!(
                        "CompactBlock hash must be 32 bytes, got {}",
                        raw.len()
                    ))
                })?);
            }
            (4, 2) => {
                let raw = read_bytes(bytes, &mut pos)?;
                prev_hash = raw.try_into().map_err(|_| {
                    NodeError::Block(format!(
                        "CompactBlock prevHash must be 32 bytes, got {}",
                        raw.len()
                    ))
                })?;
                prev_hash_seen = true;
            }
            (7, 2) => {
                let raw_vtx = read_bytes(bytes, &mut pos)?;
                vtx.push(decode_compact_tx(raw_vtx)?);
            }
            (8, 2) => {
                let raw_meta = read_bytes(bytes, &mut pos)?;
                ironwood_tree_size = decode_chain_metadata_ironwood(raw_meta)?;
            }
            _ => skip_field(bytes, &mut pos, wire_type)?,
        }
    }

    let height_u64 = height.unwrap_or(0);
    let height = u32::try_from(height_u64)
        .map_err(|_| NodeError::Block("CompactBlock height exceeds u32::MAX".into()))?;
    let hash = hash.ok_or_else(|| NodeError::Block("CompactBlock missing hash".into()))?;
    if height > 0 && !prev_hash_seen {
        return Err(NodeError::Block(
            "CompactBlock missing prevHash for non-genesis block".into(),
        ));
    }

    Ok(DecodedCompactBlock {
        height,
        hash,
        prev_hash,
        ironwood_tree_size,
        vtx,
    })
}

fn decode_compact_tx(bytes: &[u8]) -> Result<CompactTxMeta, NodeError> {
    let mut pos = 0usize;
    let mut index: u64 = 0;
    let mut hash: Option<[u8; 32]> = None;
    let mut ironwood_action_count: u64 = 0;

    while pos < bytes.len() {
        let tag = read_varint(bytes, &mut pos)?;
        let field = tag >> 3;
        let wire_type = tag & 0x07;
        match (field, wire_type) {
            (1, 0) => index = read_varint(bytes, &mut pos)?,
            (2, 2) => {
                let raw = read_bytes(bytes, &mut pos)?;
                hash = Some(raw.try_into().map_err(|_| {
                    NodeError::Block(format!(
                        "CompactTx hash must be 32 bytes, got {}",
                        raw.len()
                    ))
                })?);
            }
            (9, 2) => {
                let _action = read_bytes(bytes, &mut pos)?;
                ironwood_action_count = ironwood_action_count.saturating_add(1);
            }
            _ => skip_field(bytes, &mut pos, wire_type)?,
        }
    }

    let hash = hash.ok_or_else(|| NodeError::Block("CompactTx missing hash".into()))?;
    Ok(CompactTxMeta {
        index,
        hash,
        ironwood_action_count,
    })
}

fn decode_chain_metadata_ironwood(bytes: &[u8]) -> Result<Option<u64>, NodeError> {
    let mut pos = 0usize;
    let mut ironwood_count: Option<u64> = None;
    while pos < bytes.len() {
        let tag = read_varint(bytes, &mut pos)?;
        let field = tag >> 3;
        let wire_type = tag & 0x07;
        match (field, wire_type) {
            (3, 0) => ironwood_count = Some(read_varint(bytes, &mut pos)?),
            _ => skip_field(bytes, &mut pos, wire_type)?,
        }
    }
    Ok(ironwood_count)
}

fn write_varint(out: &mut Vec<u8>, mut value: u64) {
    while value >= 0x80 {
        out.push(((value as u8) & 0x7f) | 0x80);
        value >>= 7;
    }
    out.push(value as u8);
}

fn read_varint(bytes: &[u8], pos: &mut usize) -> Result<u64, NodeError> {
    let mut result = 0u64;
    let mut shift = 0u32;
    loop {
        let byte = *bytes
            .get(*pos)
            .ok_or_else(|| NodeError::Block("truncated protobuf varint".into()))?;
        *pos += 1;
        if shift >= 64 || (shift == 63 && byte > 1) {
            return Err(NodeError::Block("protobuf varint overflow".into()));
        }
        result |= u64::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            return Ok(result);
        }
        shift += 7;
    }
}

fn read_bytes<'a>(bytes: &'a [u8], pos: &mut usize) -> Result<&'a [u8], NodeError> {
    let len = read_varint(bytes, pos)?;
    let len_usize =
        usize::try_from(len).map_err(|_| NodeError::Block("protobuf length overflow".into()))?;
    let end = pos
        .checked_add(len_usize)
        .ok_or_else(|| NodeError::Block("protobuf slice overflow".into()))?;
    let slice = bytes
        .get(*pos..end)
        .ok_or_else(|| NodeError::Block("truncated protobuf length-delimited field".into()))?;
    *pos = end;
    Ok(slice)
}

fn skip_field(bytes: &[u8], pos: &mut usize, wire_type: u64) -> Result<(), NodeError> {
    match wire_type {
        0 => {
            let _ = read_varint(bytes, pos)?;
        }
        1 => {
            let end = pos
                .checked_add(8)
                .ok_or_else(|| NodeError::Block("protobuf fixed64 overflow".into()))?;
            if end > bytes.len() {
                return Err(NodeError::Block("truncated protobuf fixed64".into()));
            }
            *pos = end;
        }
        2 => {
            let _ = read_bytes(bytes, pos)?;
        }
        5 => {
            let end = pos
                .checked_add(4)
                .ok_or_else(|| NodeError::Block("protobuf fixed32 overflow".into()))?;
            if end > bytes.len() {
                return Err(NodeError::Block("truncated protobuf fixed32".into()));
            }
            *pos = end;
        }
        other => {
            return Err(NodeError::Block(format!(
                "unsupported protobuf wire type {other}"
            )));
        }
    }
    Ok(())
}
