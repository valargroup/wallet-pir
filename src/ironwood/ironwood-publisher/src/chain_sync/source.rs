//! Canonical chain source abstraction (`NodeClient`, `RpcClient`, and test
//! doubles) and decoded block ingestion bridges for PKI Registry and Payment Discovery.

use std::future::Future;
use std::pin::Pin;

use ironwood_shared::{
    encode_discovery_action, encode_registration_action, DiscoveryTag, EncapsulationKey,
    DISCOVERY_ACTION_BYTES, REGISTRATION_ACTION_BYTES,
};
use pir_node_rpc::RpcClient;
use zakura_server_chain::ironwood::{
    read_block_payloads, read_block_payloads_via_rpc, GrpcIronwoodClient, IronwoodBlockPayloads,
};
use zakura_server_chain::NodeClient;

use crate::discovery::{DiscoveryBlockAction, DiscoveryPublisher};
use crate::error::PublisherError;
use crate::registry::{BlockAction, RegistryPublisher};

/// Boxed future returned by [`IronwoodChainSource`] methods.
pub type ChainFuture<'a, T> = Pin<Box<dyn Future<Output = Result<T, PublisherError>> + Send + 'a>>;

/// Canonical block source abstraction for driving Ironwood publishers.
pub trait IronwoodChainSource: Send + Sync {
    /// Returns the protocol-order 32-byte block hash at canonical `height`.
    fn block_hash_at(&self, height: u32) -> ChainFuture<'_, [u8; 32]>;

    /// Reads and decodes canonical NU9 Ironwood Variant 2 opaque action payloads at `height`.
    fn block_payloads(&self, height: u32) -> ChainFuture<'_, IronwoodBlockPayloads>;
}

impl IronwoodChainSource for NodeClient {
    fn block_hash_at(&self, height: u32) -> ChainFuture<'_, [u8; 32]> {
        Box::pin(async move {
            let display = self.block_hash_display(u64::from(height)).await?;
            let hash = zakura_server_chain::hash::parse_display(&display)?;
            Ok(hash)
        })
    }

    fn block_payloads(&self, height: u32) -> ChainFuture<'_, IronwoodBlockPayloads> {
        Box::pin(async move { Ok(read_block_payloads(self, height).await?) })
    }
}

impl IronwoodChainSource for RpcClient {
    fn block_hash_at(&self, height: u32) -> ChainFuture<'_, [u8; 32]> {
        Box::pin(async move {
            let display = self
                .block_hash_display(u64::from(height))
                .await
                .map_err(|err| PublisherError::ChainSync(err.to_string()))?;
            let hash = zakura_server_chain::hash::parse_display(&display)?;
            Ok(hash)
        })
    }

    fn block_payloads(&self, height: u32) -> ChainFuture<'_, IronwoodBlockPayloads> {
        Box::pin(async move { Ok(read_block_payloads_via_rpc(self, height).await?) })
    }
}

impl IronwoodChainSource for GrpcIronwoodClient {
    fn block_hash_at(&self, height: u32) -> ChainFuture<'_, [u8; 32]> {
        Box::pin(async move { Ok(self.block_hash_at(height).await?) })
    }

    fn block_payloads(&self, height: u32) -> ChainFuture<'_, IronwoodBlockPayloads> {
        Box::pin(async move { Ok(self.ironwood_block_payloads(height).await?) })
    }
}

/// Feeds one decoded [`IronwoodBlockPayloads`] into [`RegistryPublisher`],
/// re-encoding validated `ZKR1` entries and sorting strictly by `(tx_index, action_index)`.
pub fn ingest_registry_decoded_block(
    registry: &mut RegistryPublisher,
    block: &IronwoodBlockPayloads,
) -> Result<(), PublisherError> {
    let mut reg_payloads: Vec<(u32, u32, [u8; REGISTRATION_ACTION_BYTES as usize])> =
        Vec::with_capacity(block.registrations.len());
    for reg in &block.registrations {
        let ek = EncapsulationKey::from_bytes(reg.encapsulation_key)?;
        reg_payloads.push((
            reg.tx_index,
            reg.action_index,
            encode_registration_action(&ek),
        ));
    }
    reg_payloads.sort_by_key(|(tx, act, _)| (*tx, *act));
    let reg_actions: Vec<BlockAction<'_>> = reg_payloads
        .iter()
        .map(|(tx_index, action_index, payload)| BlockAction {
            tx_index: *tx_index,
            action_index: *action_index,
            opaque_bytes: payload.as_slice(),
        })
        .collect();
    registry.ingest_nu9_block(block.height, block.block_hash, &reg_actions)?;
    Ok(())
}

/// Feeds one decoded [`IronwoodBlockPayloads`] into [`DiscoveryPublisher`] with
/// global `action_pos` and `148 B` compact action fields in strict `(tx_index, action_index)` order.
pub fn ingest_discovery_decoded_block(
    discovery: &mut DiscoveryPublisher,
    block: &IronwoodBlockPayloads,
) -> Result<(), PublisherError> {
    struct StagedDiscovery {
        tx_index: u32,
        action_index: u32,
        action_pos: u64,
        nullifier: [u8; 32],
        cmx: [u8; 32],
        ephemeral_key: [u8; 32],
        enc_ciphertext_prefix: [u8; 52],
        encoded: [u8; DISCOVERY_ACTION_BYTES as usize],
    }
    let mut disc_items: Vec<StagedDiscovery> = Vec::with_capacity(block.discoveries.len());
    for disc in &block.discoveries {
        let encoded =
            encode_discovery_action(&disc.kem_ciphertext, DiscoveryTag::from_bytes(disc.tag));
        disc_items.push(StagedDiscovery {
            tx_index: disc.tx_index,
            action_index: disc.action_index,
            action_pos: disc.action_pos,
            nullifier: disc.nullifier,
            cmx: disc.cmx,
            ephemeral_key: disc.ephemeral_key,
            enc_ciphertext_prefix: disc.enc_ciphertext_prefix,
            encoded,
        });
    }
    disc_items.sort_by_key(|item| (item.tx_index, item.action_index));
    let disc_actions: Vec<DiscoveryBlockAction<'_>> = disc_items
        .iter()
        .map(|item| DiscoveryBlockAction {
            tx_index: item.tx_index,
            action_index: item.action_index,
            action_pos: item.action_pos,
            nullifier: item.nullifier,
            cmx: item.cmx,
            ephemeral_key: item.ephemeral_key,
            enc_ciphertext_prefix: item.enc_ciphertext_prefix,
            opaque_bytes: item.encoded.as_slice(),
        })
        .collect();
    discovery.ingest_block(block.height, block.block_hash, &disc_actions)?;
    Ok(())
}

/// Feeds one decoded [`IronwoodBlockPayloads`] into both [`RegistryPublisher`] and
/// [`DiscoveryPublisher`] preserving canonical `(tx_index, action_index)` order.
pub fn ingest_decoded_block(
    registry: &mut RegistryPublisher,
    discovery: &mut DiscoveryPublisher,
    block: &IronwoodBlockPayloads,
) -> Result<(), PublisherError> {
    ingest_registry_decoded_block(registry, block)?;
    ingest_discovery_decoded_block(discovery, block)?;
    Ok(())
}
