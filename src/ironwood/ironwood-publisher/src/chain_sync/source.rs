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
    read_block_payloads, read_block_payloads_via_rpc, IronwoodBlockPayloads,
};
use zakura_server_chain::NodeClient;

use crate::discovery::DiscoveryPublisher;
use crate::error::PublisherError;
use crate::registry::{BlockAction, RegistryPublisher};

/// Boxed future returned by [`IronwoodChainSource`] methods.
pub type ChainFuture<'a, T> = Pin<Box<dyn Future<Output = Result<T, PublisherError>> + Send + 'a>>;

/// Canonical block source abstraction for driving Ironwood publishers.
///
/// Implemented for [`zakura_server_chain::NodeClient`], [`pir_node_rpc::RpcClient`],
/// and in-memory test doubles.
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

/// Feeds one decoded [`IronwoodBlockPayloads`] into [`DiscoveryPublisher`],
/// re-encoding prefix-free `1,120 B` discovery entries (`kem_ct(1,088) || tag(16) || hint(16)`)
/// in strict `(tx_index, action_index)` order.
pub fn ingest_discovery_decoded_block(
    discovery: &mut DiscoveryPublisher,
    block: &IronwoodBlockPayloads,
) -> Result<(), PublisherError> {
    let mut disc_payloads: Vec<(u32, u32, [u8; DISCOVERY_ACTION_BYTES as usize])> =
        Vec::with_capacity(block.discoveries.len());
    for disc in &block.discoveries {
        let encoded = encode_discovery_action(
            &disc.kem_ciphertext,
            DiscoveryTag::from_bytes(disc.tag),
            &disc.hint,
        );
        disc_payloads.push((disc.tx_index, disc.action_index, encoded));
    }
    disc_payloads.sort_by_key(|(tx, act, _)| (*tx, *act));
    let disc_actions: Vec<BlockAction<'_>> = disc_payloads
        .iter()
        .map(|(tx_index, action_index, payload)| BlockAction {
            tx_index: *tx_index,
            action_index: *action_index,
            opaque_bytes: payload.as_slice(),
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
