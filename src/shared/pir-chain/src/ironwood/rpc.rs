//! Asynchronous Zakura JSON-RPC reads for NU9 Hinoki `IronwoodJoinSplit` (`(4, 1)`)
//! opaque output payloads (`1,690` bytes per output).

use pir_node_rpc::RpcClient;
use serde_json::{Value, json};

use crate::{NodeClient, NodeError};

use super::IronwoodBlockPayloads;
use super::decode::decode_verbose_block;

impl NodeClient {
    /// Reads canonical block `height` via `getblockhash` + `getblock(hash, 2)` and decodes
    /// its NU9 Hinoki Ironwood Variant 1 `IronwoodJoinSplit` opaque payload bundles.
    ///
    /// Verifies that the returned verbose block matches both the canonical `hash` resolved
    /// from `getblockhash` and the requested `height`, failing with [`NodeError::Block`] on
    /// mismatch or malformed opaque payload bundles.
    pub async fn ironwood_block_payloads(
        &self,
        height: u32,
    ) -> Result<IronwoodBlockPayloads, NodeError> {
        let display_hash = self.block_hash_display(u64::from(height)).await?;
        let expected_hash = crate::hash::parse_display(&display_hash)?;
        let block_json: Value = self.call("getblock", json!([display_hash, 2])).await?;
        verify_and_decode_block(&block_json, Some(height), expected_hash)
    }

    /// Reads the block identified by protocol-order `block_hash` via `getblock(hash, 2)` and
    /// decodes its NU9 Hinoki Ironwood Variant 1 `IronwoodJoinSplit` opaque payload bundles.
    ///
    /// Verifies that the decoded verbose block's protocol-order hash equals `block_hash`,
    /// failing with [`NodeError::Block`] if the node returns a different block.
    pub async fn ironwood_block_payloads_by_hash(
        &self,
        block_hash: [u8; 32],
    ) -> Result<IronwoodBlockPayloads, NodeError> {
        let display_hash = crate::hash::display(&block_hash);
        let block_json: Value = self.call("getblock", json!([display_hash, 2])).await?;
        verify_and_decode_block(&block_json, None, block_hash)
    }
}

/// Reads and decodes one canonical block's NU9 Hinoki Ironwood Variant 1 opaque payloads using a
/// [`NodeClient`].
///
/// Equivalent to [`NodeClient::ironwood_block_payloads`], enforcing canonical hash and
/// height consistency against the node's `getblockhash` response.
pub async fn read_block_payloads(
    node_client: &NodeClient,
    height: u32,
) -> Result<IronwoodBlockPayloads, NodeError> {
    node_client.ironwood_block_payloads(height).await
}

/// Reads and decodes one canonical block's NU9 Hinoki Ironwood Variant 1 opaque payloads directly
/// from a [`pir_node_rpc::RpcClient`], keeping chain decoding inside `zakura-server-chain`.
///
/// Issues `getblockhash(height)` followed by `getblock(hash, 2)` and verifies that the
/// decoded block matches both the resolved block hash and requested `height`.
pub async fn read_block_payloads_via_rpc(
    rpc_client: &RpcClient,
    height: u32,
) -> Result<IronwoodBlockPayloads, NodeError> {
    let display_hash = rpc_client.block_hash_display(u64::from(height)).await?;
    let expected_hash = crate::hash::parse_display(&display_hash)?;
    let block_json: Value = rpc_client
        .call("getblock", json!([display_hash, 2]))
        .await?;
    verify_and_decode_block(&block_json, Some(height), expected_hash)
}

fn verify_and_decode_block(
    block_json: &Value,
    expected_height: Option<u32>,
    expected_hash: [u8; 32],
) -> Result<IronwoodBlockPayloads, NodeError> {
    let decoded_block = decode_verbose_block(block_json)?;
    if decoded_block.block_hash != expected_hash {
        return Err(NodeError::Block(
            "RPC verbose block hash does not match requested block".into(),
        ));
    }
    if let Some(height) = expected_height
        && decoded_block.height != height
    {
        return Err(NodeError::Block(format!(
            "RPC verbose block height {} does not match requested height {height}",
            decoded_block.height
        )));
    }
    Ok(decoded_block)
}
