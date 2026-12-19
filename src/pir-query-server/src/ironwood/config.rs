//! Static configuration types and offline validation for the Ironwood role
//! hosted inside `pir-query-server`.

use std::path::PathBuf;

use ironwood_publisher::{RelayConfig, StatelessPowPolicy};
use ironwood_shared::{
    hex32, IronwoodPirEngine, PirDomain, QUERY_CONCURRENCY_MAX, RELAY_CLIENT_SUBMISSIONS_PER_HOUR,
    RELAY_HOLD_SECONDS_MAX, RELAY_HOURLY_FEE_ZAT_MAX, RELAY_POW_CHALLENGE_SECONDS,
    RELAY_POW_DIFFICULTY_BITS_MIN, RELAY_QUEUE_ENTRIES_MAX,
};
use serde::Deserialize;

use crate::Result;

fn default_query_concurrency_max() -> u32 {
    QUERY_CONCURRENCY_MAX
}

fn default_poll_ms() -> u64 {
    1_000
}

fn default_pow_difficulty_bits() -> u32 {
    RELAY_POW_DIFFICULTY_BITS_MIN
}

fn default_pow_challenge_seconds() -> u32 {
    RELAY_POW_CHALLENGE_SECONDS
}

fn default_queue_entries_max() -> u32 {
    RELAY_QUEUE_ENTRIES_MAX
}

fn default_hold_seconds_max() -> u32 {
    RELAY_HOLD_SECONDS_MAX
}

fn default_client_submissions_per_hour() -> u32 {
    RELAY_CLIENT_SUBMISSIONS_PER_HOUR
}

fn default_hourly_fee_zat_max() -> u64 {
    RELAY_HOURLY_FEE_ZAT_MAX
}

/// Optional non-custodial Benefactor Relay HTTP intake settings for
/// `/relay/v1/{challenge,submit}`.
///
/// When `enabled` is `false`, no relay routes are mounted and none of the
/// remaining limits or secrets are activated.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RelaySettings {
    /// Whether `/relay/v1/challenge` and `/relay/v1/submit` are mounted on the wallet router.
    pub enabled: bool,
    /// Printable non-whitespace ASCII relay identifier (`1..=64` bytes) bound into PoW MACs.
    pub relay_id: String,
    /// Printable non-whitespace ASCII network label (`1..=64` bytes) bound into PoW MACs.
    pub network: String,
    /// 64-character lowercase hex 32-byte HMAC-SHA256 secret key for stateless PoW challenges.
    pub pow_secret_hex: String,
    /// 64-character lowercase hex 32-byte per-instance salt for client rate-limit hashing.
    pub client_salt_hex: String,
    /// Required leading-zero PoW difficulty bits (`20..=256`, default `20`).
    #[serde(default = "default_pow_difficulty_bits")]
    pub difficulty_bits: u32,
    /// Stateless PoW challenge validity window in seconds (`1..=3600`, default `600`).
    #[serde(default = "default_pow_challenge_seconds")]
    pub challenge_ttl_seconds: u32,
    /// Maximum pending encapsulation keys retained in the intake queue (`1..=RELAY_QUEUE_ENTRIES_MAX`).
    #[serde(default = "default_queue_entries_max")]
    pub queue_entries_max: u32,
    /// Maximum hold duration in seconds before flushing a partial registration batch (`1..=3600`).
    #[serde(default = "default_hold_seconds_max")]
    pub hold_seconds_max: u32,
    /// Maximum accepted key submissions per salted client identity per sliding hour (`>= 1`).
    #[serde(default = "default_client_submissions_per_hour")]
    pub client_submissions_per_hour: u32,
    /// Maximum cumulative ZIP 317 registration fee budget in zatoshis per sliding hour.
    #[serde(default = "default_hourly_fee_zat_max")]
    pub hourly_fee_zat_max: u64,
}

impl RelaySettings {
    /// Validates all hex secrets, PoW policy parameters, and queue/fee limits without
    /// opening state or sockets, returning the ready-to-use policy, config, and salt.
    pub(super) fn build_policy_and_config(
        &self,
        genesis_hash: [u8; 32],
    ) -> Result<(StatelessPowPolicy, RelayConfig, [u8; 32])> {
        let pow_secret =
            hex32::decode_hex32(&self.pow_secret_hex, "ironwood.relay.pow_secret_hex")?;
        let client_salt =
            hex32::decode_hex32(&self.client_salt_hex, "ironwood.relay.client_salt_hex")?;
        let policy = StatelessPowPolicy::new(
            pow_secret,
            self.relay_id.clone(),
            self.network.clone(),
            self.difficulty_bits,
            self.challenge_ttl_seconds,
        )?;
        let mut relay_config = RelayConfig::with_defaults(genesis_hash);
        relay_config.queue_entries_max = self.queue_entries_max;
        relay_config.hold_seconds_max = self.hold_seconds_max;
        relay_config.queue_lifetime_seconds = relay_config
            .queue_lifetime_seconds
            .max(self.hold_seconds_max);
        relay_config.client_submissions_per_hour = self.client_submissions_per_hour;
        relay_config.hourly_fee_zat_max = self.hourly_fee_zat_max;
        relay_config.validate()?;
        Ok((policy, relay_config, client_salt))
    }
}

/// Static configuration for the Ironwood section in `pir-query-server`.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    /// Absolute directory holding the durable `IronwoodPublicationStore` (`state.json` + `objects/`).
    pub state_dir: PathBuf,
    /// 64-character lowercase hex genesis block hash in protocol byte order.
    pub genesis_hash_hex: String,
    /// When `true`, evaluate queries with the production native P8 `reinspiring` backend
    /// (requires the `native-reinspiring` Cargo feature); when `false`, uses the mock engine.
    #[serde(default)]
    pub native_p8: bool,
    /// Maximum concurrent in-flight PIR evaluations (`1..=16`, default `16`).
    #[serde(default = "default_query_concurrency_max")]
    pub query_concurrency_max: u32,
    /// Publication store reload polling interval in milliseconds (`1..=60_000`, default `1000`).
    #[serde(default = "default_poll_ms")]
    pub poll_ms: u64,
    /// Optional non-custodial Benefactor Relay HTTP intake configuration (`/relay/v1/*`).
    #[serde(default)]
    pub relay: Option<RelaySettings>,
}

impl Config {
    /// Performs static offline validation for `pir-query-server --config FILE --check`.
    ///
    /// Verifies an absolute `state_dir`, a valid 32-byte lowercase hex `genesis_hash_hex`,
    /// bounded `query_concurrency_max` (`1..=16`) and `poll_ms` (`1..=60_000`), compile-time
    /// availability of `native-reinspiring` when `native_p8` is enabled, and enabled relay
    /// settings. Never opens state directories, sockets, or credential files.
    pub fn validate(&self) -> Result<()> {
        if !self.state_dir.is_absolute() {
            return Err("Ironwood state_dir must be an absolute path".into());
        }
        let genesis_hash = self.genesis_hash()?;
        if self.query_concurrency_max == 0 || self.query_concurrency_max > QUERY_CONCURRENCY_MAX {
            return Err(format!(
                "Ironwood query_concurrency_max must be in 1..={QUERY_CONCURRENCY_MAX}"
            )
            .into());
        }
        if self.poll_ms == 0 || self.poll_ms > 60_000 {
            return Err("Ironwood poll_ms must be in 1..=60000".into());
        }
        #[cfg(not(feature = "native-reinspiring"))]
        if self.native_p8 {
            return Err(
                "Ironwood native_p8 = true requires building with the `native-reinspiring` feature"
                    .into(),
            );
        }
        if let Some(relay) = &self.relay {
            if relay.enabled {
                let _ = relay.build_policy_and_config(genesis_hash)?;
            }
        }
        Ok(())
    }

    /// Decodes `genesis_hash_hex` into a 32-byte protocol-order genesis block hash.
    ///
    /// Returns an error if the string is not 64 lowercase hexadecimal characters.
    pub fn genesis_hash(&self) -> Result<[u8; 32]> {
        Ok(hex32::decode_hex32(
            &self.genesis_hash_hex,
            "ironwood.genesis_hash_hex",
        )?)
    }

    /// Instantiates the paired `(Registry, Discovery)` PIR engines matching `self.native_p8`
    /// and bound to `genesis_hash`.
    pub(super) fn build_engines(
        &self,
        genesis_hash: [u8; 32],
    ) -> Result<(IronwoodPirEngine, IronwoodPirEngine)> {
        #[cfg(feature = "native-reinspiring")]
        if self.native_p8 {
            return Ok((
                IronwoodPirEngine::native_p8(PirDomain::Registry, genesis_hash),
                IronwoodPirEngine::native_p8(PirDomain::Discovery, genesis_hash),
            ));
        }
        #[cfg(not(feature = "native-reinspiring"))]
        if self.native_p8 {
            return Err(
                "Ironwood native_p8 = true requires building with the `native-reinspiring` feature"
                    .into(),
            );
        }
        Ok((
            IronwoodPirEngine::mock(PirDomain::Registry, genesis_hash),
            IronwoodPirEngine::mock(PirDomain::Discovery, genesis_hash),
        ))
    }
}
