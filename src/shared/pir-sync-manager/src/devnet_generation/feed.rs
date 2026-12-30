//! Polling client for devnet generation feeds (`/api/status` and `split-chain-rpc /generation`).

use pir_publication::devnet_generation::validate_generation_id;
use serde::Deserialize;
use std::collections::BTreeMap;
use std::fmt;
use std::future::Future;
use std::path::PathBuf;
use std::pin::Pin;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

/// Default polling interval matching Recovery Witness (`POLL = 5`).
pub const DEFAULT_POLL_SECONDS: u64 = 5;

/// Default freshness grace window matching Recovery Witness (`GRACE = 30`).
pub const DEFAULT_GRACE_SECONDS: u64 = 30;

/// Maximum JSON body size accepted from the generation status endpoint.
pub const MAX_STATUS_BYTES: usize = 64 * 1024;

/// Per-request timeout for one generation status fetch.
const FETCH_TIMEOUT: Duration = Duration::from_secs(3);

/// Configuration for automatic devnet generation-ID monitoring and reset.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DevnetGenerationConfig {
    /// Devnet status API URL exposing `network.generation` (e.g.
    /// `https://159.65.39.166/api/status`) or `split-chain-rpc`'s `/generation`.
    pub status_url: String,
    /// Directory storing durable `devnet-generation.json` transition state.
    pub state_dir: PathBuf,
    /// Optional root directory containing pre-reset verified snapshots organized
    /// as `<snapshot_dir>/<product>/<snapshot_name>/snapshot.json`.
    #[serde(default)]
    pub snapshot_dir: Option<PathBuf>,
    /// Inclusive height boundary at or below which pre-reset snapshots may be
    /// restored (e.g. devnet fork height `4_791_353`).
    pub reset_height: u64,
    /// Optional 64-hex display genesis hash checked via `getblockhash(0)` when
    /// a chain verifier is attached.
    #[serde(default)]
    pub expected_genesis_hash: Option<String>,
    /// Optional expected activation height checked against `network.schedule["NU6.3"]`
    /// and `getblockcount()` when set.
    #[serde(default)]
    pub expected_activation_height: Option<u64>,
    /// Poll interval in seconds (defaults to [`DEFAULT_POLL_SECONDS`]).
    #[serde(default = "default_poll_seconds")]
    pub poll_seconds: u64,
    /// Maximum age of `network.updated` and maximum feed outage grace in seconds
    /// (defaults to [`DEFAULT_GRACE_SECONDS`]).
    #[serde(default = "default_grace_seconds")]
    pub grace_seconds: u64,
}

fn default_poll_seconds() -> u64 {
    DEFAULT_POLL_SECONDS
}

fn default_grace_seconds() -> u64 {
    DEFAULT_GRACE_SECONDS
}

impl DevnetGenerationConfig {
    /// Validates static configuration without opening files or making network calls.
    pub fn validate(&self) -> Result<(), String> {
        let url = reqwest::Url::parse(&self.status_url)
            .map_err(|e| format!("invalid devnet_generation.status_url: {e}"))?;
        if !matches!(url.scheme(), "http" | "https")
            || url.host_str().is_none()
            || !url.username().is_empty()
            || url.password().is_some()
        {
            return Err(
                "devnet_generation.status_url must be a credential-free HTTP or HTTPS URL".into(),
            );
        }
        if !self.state_dir.is_absolute() {
            return Err("devnet_generation.state_dir must be an absolute path".into());
        }
        if let Some(dir) = &self.snapshot_dir {
            if !dir.is_absolute() {
                return Err("devnet_generation.snapshot_dir must be an absolute path".into());
            }
        }
        if let Some(genesis) = &self.expected_genesis_hash {
            if genesis.len() != 64 || !genesis.bytes().all(|b| b.is_ascii_hexdigit()) {
                return Err(
                    "devnet_generation.expected_genesis_hash must be a 64-hex display hash".into(),
                );
            }
        }
        if self.poll_seconds == 0 {
            return Err("devnet_generation.poll_seconds must be nonzero".into());
        }
        if self.grace_seconds == 0 {
            return Err("devnet_generation.grace_seconds must be nonzero".into());
        }
        Ok(())
    }

    pub fn poll_interval(&self) -> Duration {
        Duration::from_secs(self.poll_seconds)
    }

    pub fn grace_window(&self) -> Duration {
        Duration::from_secs(self.grace_seconds)
    }
}

/// One verified observation of the active devnet generation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GenerationObservation {
    pub generation: String,
    pub height: Option<u64>,
    pub tip: Option<String>,
    pub updated_unix: u64,
    pub deadline: Instant,
    /// True when served from the in-grace cached observation during a transient
    /// status-feed outage.
    pub from_grace_cache: bool,
}

/// Why a generation poll refused admission.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FeedError {
    Unavailable(String),
    NotSynced,
    Stale {
        age_secs: u64,
        grace_secs: u64,
    },
    InvalidPayload(String),
    ActivationMismatch {
        expected: u64,
        observed: Option<u64>,
    },
    GenesisMismatch {
        expected: String,
        observed: String,
    },
    ChainMismatch(String),
    WaitingForActivation {
        tip: u64,
        activation: u64,
    },
}

impl fmt::Display for FeedError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unavailable(msg) => write!(f, "generation feed unavailable: {msg}"),
            Self::NotSynced => write!(f, "devnet node reports synced=false"),
            Self::Stale {
                age_secs,
                grace_secs,
            } => write!(
                f,
                "generation feed stale (age {age_secs}s >= grace {grace_secs}s)"
            ),
            Self::InvalidPayload(msg) => write!(f, "malformed generation feed payload: {msg}"),
            Self::ActivationMismatch { expected, observed } => write!(
                f,
                "devnet activation mismatch: expected {expected}, observed {observed:?}"
            ),
            Self::GenesisMismatch { expected, observed } => write!(
                f,
                "chain genesis mismatch: expected {expected}, observed {observed}"
            ),
            Self::ChainMismatch(msg) => write!(f, "status and node disagree: {msg}"),
            Self::WaitingForActivation { tip, activation } => {
                write!(f, "chain tip {tip} is below activation height {activation}")
            }
        }
    }
}

impl std::error::Error for FeedError {}

/// Optional node RPC verifier used by `pir-publisher` to cross-check the status
/// API against the actual chain node (`getblockhash(0)`, `getblockhash(height)`,
/// and `getblockcount()`).
pub trait ChainVerifier: Send + Sync {
    fn block_hash_display(
        &self,
        height: u64,
    ) -> Pin<Box<dyn Future<Output = Result<String, String>> + Send + '_>>;

    fn tip_height(&self) -> Pin<Box<dyn Future<Output = Result<u64, String>> + Send + '_>>;
}

/// No-op chain verifier for `pir-query-server` (which never connects to node RPC).
pub struct NoChainVerifier;

impl ChainVerifier for NoChainVerifier {
    fn block_hash_display(
        &self,
        _height: u64,
    ) -> Pin<Box<dyn Future<Output = Result<String, String>> + Send + '_>> {
        Box::pin(async { Err("chain verifier disabled".into()) })
    }

    fn tip_height(&self) -> Pin<Box<dyn Future<Output = Result<u64, String>> + Send + '_>> {
        Box::pin(async { Err("chain verifier disabled".into()) })
    }
}

#[derive(Deserialize)]
struct StatusEnvelope {
    network: Option<NetworkStatus>,
    // Fallback fields for `split-chain-rpc` `/generation` / `/healthz` endpoints.
    #[serde(alias = "ready")]
    ok: Option<bool>,
    current_generation: Option<String>,
    #[serde(alias = "devnet_tip")]
    upstream_tip: Option<u64>,
}

#[derive(Deserialize)]
struct NetworkStatus {
    generation: Option<String>,
    synced: Option<bool>,
    updated: Option<u64>,
    height: Option<u64>,
    tip: Option<String>,
    #[serde(default)]
    schedule: BTreeMap<String, u64>,
}

/// Stateful poller for the devnet generation feed implementing Recovery Witness's
/// fail-closed freshness, grace-window, and chain cross-check semantics.
pub struct GenerationFeedClient {
    config: DevnetGenerationConfig,
    http: reqwest::Client,
    verified: Option<VerifiedSnapshot>,
}

#[derive(Clone)]
struct VerifiedSnapshot {
    generation: String,
    height: Option<u64>,
    tip: Option<String>,
    updated_unix: u64,
    deadline: Instant,
}

impl GenerationFeedClient {
    pub fn new(config: DevnetGenerationConfig) -> Result<Self, String> {
        config.validate()?;
        let http = reqwest::Client::builder()
            .timeout(FETCH_TIMEOUT)
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|e| format!("failed to build generation feed HTTP client: {e}"))?;
        Ok(Self {
            config,
            http,
            verified: None,
        })
    }

    pub fn config(&self) -> &DevnetGenerationConfig {
        &self.config
    }

    /// Drops any cached grace-window observation (called on generation changes or resets).
    pub fn clear_verified(&mut self) {
        self.verified = None;
    }

    /// Performs one bounded generation check, cross-checking against `verifier`
    /// when `Some`.
    pub async fn check(
        &mut self,
        verifier: Option<&dyn ChainVerifier>,
    ) -> Result<GenerationObservation, FeedError> {
        let now_instant = Instant::now();
        let now_unix = unix_now();
        let fetched = self.fetch_status().await;

        let (obs, from_grace_cache) = match fetched {
            Ok(parsed) => {
                // Generation changed relative to cached observation: clear cached
                // grace state immediately so an old grace window can never mask a reset.
                if self
                    .verified
                    .as_ref()
                    .is_some_and(|v| v.generation != parsed.generation)
                {
                    self.verified = None;
                }
                if !parsed.synced {
                    self.verified = None;
                    return Err(FeedError::NotSynced);
                }
                let grace = self.config.grace_seconds;
                if parsed.updated_unix > now_unix.saturating_add(grace) {
                    return Err(FeedError::InvalidPayload(format!(
                        "status timestamp {} is too far in the future (now={now_unix})",
                        parsed.updated_unix
                    )));
                }
                let age = now_unix.saturating_sub(parsed.updated_unix);
                if age >= grace {
                    // Feed is stale; only allow remaining grace if we already had
                    // a verified observation within its deadline.
                    if let Some(cached) = self.take_valid_grace(now_instant) {
                        (cached, true)
                    } else {
                        self.verified = None;
                        return Err(FeedError::Stale {
                            age_secs: age,
                            grace_secs: grace,
                        });
                    }
                } else {
                    if let Some(expected_act) = self.config.expected_activation_height {
                        if parsed.has_schedule {
                            let observed_act = parsed.schedule.get("NU6.3").copied();
                            if observed_act != Some(expected_act) {
                                self.verified = None;
                                return Err(FeedError::ActivationMismatch {
                                    expected: expected_act,
                                    observed: observed_act,
                                });
                            }
                        }
                    }
                    let remaining = grace.saturating_sub(age);
                    let deadline = now_instant + Duration::from_secs(remaining);
                    (
                        VerifiedSnapshot {
                            generation: parsed.generation,
                            height: parsed.height,
                            tip: parsed.tip,
                            updated_unix: parsed.updated_unix,
                            deadline,
                        },
                        false,
                    )
                }
            }
            Err(fetch_err) => {
                if let Some(cached) = self.take_valid_grace(now_instant) {
                    (cached, true)
                } else {
                    self.verified = None;
                    return Err(fetch_err);
                }
            }
        };

        if let Some(verifier) = verifier {
            self.verify_chain(&obs, verifier).await?;
        }

        if Instant::now() >= obs.deadline {
            self.verified = None;
            return Err(FeedError::Stale {
                age_secs: self.config.grace_seconds,
                grace_secs: self.config.grace_seconds,
            });
        }

        self.verified = Some(obs.clone());
        Ok(GenerationObservation {
            generation: obs.generation,
            height: obs.height,
            tip: obs.tip,
            updated_unix: obs.updated_unix,
            deadline: obs.deadline,
            from_grace_cache,
        })
    }

    fn take_valid_grace(&self, now: Instant) -> Option<VerifiedSnapshot> {
        self.verified.as_ref().filter(|v| now < v.deadline).cloned()
    }

    async fn verify_chain(
        &self,
        obs: &VerifiedSnapshot,
        verifier: &dyn ChainVerifier,
    ) -> Result<(), FeedError> {
        if let Some(expected_genesis) = &self.config.expected_genesis_hash {
            let actual = verifier
                .block_hash_display(0)
                .await
                .map_err(FeedError::Unavailable)?;
            if !actual.eq_ignore_ascii_case(expected_genesis) {
                return Err(FeedError::GenesisMismatch {
                    expected: expected_genesis.clone(),
                    observed: actual,
                });
            }
        }
        if let (Some(height), Some(expected_tip)) = (obs.height, obs.tip.as_deref()) {
            let actual = verifier
                .block_hash_display(height)
                .await
                .map_err(FeedError::Unavailable)?;
            if !actual.eq_ignore_ascii_case(expected_tip) {
                return Err(FeedError::ChainMismatch(format!(
                    "height {height}: status tip {expected_tip} != validator {actual}"
                )));
            }
        }
        if let Some(activation) = self.config.expected_activation_height {
            let tip = verifier
                .tip_height()
                .await
                .map_err(FeedError::Unavailable)?;
            if tip < activation {
                return Err(FeedError::WaitingForActivation { tip, activation });
            }
        }
        Ok(())
    }

    async fn fetch_status(&self) -> Result<ParsedStatus, FeedError> {
        let mut response = self
            .http
            .get(&self.config.status_url)
            .header("accept", "application/json")
            .header("cache-control", "no-cache")
            .send()
            .await
            .map_err(|e| FeedError::Unavailable(e.to_string()))?;
        if !response.status().is_success() {
            return Err(FeedError::Unavailable(format!(
                "HTTP {} from {}",
                response.status(),
                self.config.status_url
            )));
        }
        let mut body = Vec::new();
        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(|e| FeedError::Unavailable(e.to_string()))?
        {
            if body.len().saturating_add(chunk.len()) > MAX_STATUS_BYTES {
                return Err(FeedError::InvalidPayload(format!(
                    "status body exceeds {MAX_STATUS_BYTES} bytes"
                )));
            }
            body.extend_from_slice(&chunk);
        }
        let envelope: StatusEnvelope =
            serde_json::from_slice(&body).map_err(|e| FeedError::InvalidPayload(e.to_string()))?;

        if let Some(network) = envelope.network {
            let generation = network
                .generation
                .ok_or_else(|| FeedError::InvalidPayload("missing network.generation".into()))?;
            validate_generation_id(&generation)
                .map_err(|e| FeedError::InvalidPayload(e.to_string()))?;
            let synced = network.synced.unwrap_or(false);
            let updated_unix = network.updated.unwrap_or_else(unix_now);
            let has_schedule = !network.schedule.is_empty();
            return Ok(ParsedStatus {
                generation,
                synced,
                updated_unix,
                height: network.height,
                tip: network.tip,
                schedule: network.schedule,
                has_schedule,
            });
        }

        if let Some(generation) = envelope.current_generation {
            validate_generation_id(&generation)
                .map_err(|e| FeedError::InvalidPayload(e.to_string()))?;
            let synced = envelope.ok.unwrap_or(false);
            return Ok(ParsedStatus {
                generation,
                synced,
                updated_unix: unix_now(),
                height: envelope.upstream_tip,
                tip: None,
                schedule: BTreeMap::new(),
                has_schedule: false,
            });
        }

        Err(FeedError::InvalidPayload(
            "response contains neither network.generation nor current_generation".into(),
        ))
    }
}

struct ParsedStatus {
    generation: String,
    synced: bool,
    updated_unix: u64,
    height: Option<u64>,
    tip: Option<String>,
    schedule: BTreeMap<String, u64>,
    has_schedule: bool,
}

fn unix_now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}
