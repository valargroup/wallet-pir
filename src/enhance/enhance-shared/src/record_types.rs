//! Record and PIR constants shared by the current protocol and runtime.
pub use crate::protocol::{PROTOCOL_REVISION, SCHEMA_VERSION};
pub use crate::record::*;

pub const NETWORK: &str = "main";
pub const TESTNET_NETWORK: &str = "test";
pub const POOL: &str = "ironwood";
pub const ACTIVATION_HEIGHT: u64 = 3_428_143;
pub const TESTNET_ACTIVATION_HEIGHT: u64 = 4_134_000;

/// Supported Enhance networks and their Ironwood (NU6.3) activation heights.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum EnhanceNetwork {
    #[default]
    #[serde(alias = "mainnet")]
    Main,
    #[serde(alias = "testnet")]
    Test,
}

impl EnhanceNetwork {
    /// The network name that manifests and inventories carry.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Main => NETWORK,
            Self::Test => TESTNET_NETWORK,
        }
    }

    /// The first height with Ironwood notes, where the journal starts.
    pub const fn activation_height(self) -> u64 {
        match self {
            Self::Main => ACTIVATION_HEIGHT,
            Self::Test => TESTNET_ACTIVATION_HEIGHT,
        }
    }
}

/// Whether `network` names a chain Enhance can publish.
pub fn is_supported_network(network: &str) -> bool {
    matches!(network, NETWORK | TESTNET_NETWORK)
}
pub const RECORDS_PER_ROW: usize = 33;
pub const ROW_BYTES: usize = RECORD_BYTES * RECORDS_PER_ROW;
pub const SHARD_ROWS: usize = 8_192;
pub const ITEM_SIZE_BITS: u64 = (ROW_BYTES * 8) as u64;
pub const ENHANCE_SETUP_SEED: u64 = 0xa4d6_9bc2_317e_085f;

pub fn setup_seed_bytes() -> [u8; 32] {
    let mut bytes = [0; 32];
    bytes[..8].copy_from_slice(&ENHANCE_SETUP_SEED.to_le_bytes());
    bytes
}
