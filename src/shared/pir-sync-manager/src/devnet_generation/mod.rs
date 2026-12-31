//! Devnet generation-ID monitoring, shared transition helpers, and fail-closed serving gate.

mod gate;
#[cfg(test)]
mod tests;

pub use gate::GenerationGate;
pub use pir_publication::devnet_generation::{
    validate_generation_id, GenerationCoordinator, GenerationPhase, GenerationState, ResetTarget,
    SnapshotManifest, StartupAction,
};

use pir_publication::devnet_generation::SNAPSHOT_MANIFEST_FILE;
use serde::Deserialize;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt;
use std::future::Future;
use std::io;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

pub const DEFAULT_POLL_SECONDS: u64 = 5;
pub const DEFAULT_GRACE_SECONDS: u64 = 30;
pub const MAX_STATUS_BYTES: usize = 64 * 1024;
const FETCH_TIMEOUT: Duration = Duration::from_secs(3);

/// Configuration for automatic devnet generation-ID monitoring and reset.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DevnetGenerationConfig {
    pub status_url: String,
    pub state_dir: PathBuf,
    #[serde(default)]
    pub snapshot_dir: Option<PathBuf>,
    pub reset_height: u64,
    #[serde(default)]
    pub expected_genesis_hash: Option<String>,
    #[serde(default)]
    pub expected_activation_height: Option<u64>,
    #[serde(default = "default_poll_seconds")]
    pub poll_seconds: u64,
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
    pub fn validate(&self) -> Result<(), String> {
        let url = reqwest::Url::parse(&self.status_url)
            .map_err(|e| format!("invalid devnet_generation.status_url: {e}"))?;
        if !matches!(url.scheme(), "http" | "https")
            || url.host_str().is_none()
            || !url.username().is_empty()
            || url.password().is_some()
        {
            return Err(
                "devnet_generation.status_url must be a credential-free HTTP(S) URL".into(),
            );
        }
        if !self.state_dir.is_absolute()
            || self.snapshot_dir.as_ref().is_some_and(|d| !d.is_absolute())
        {
            return Err("devnet_generation paths must be absolute".into());
        }
        if self
            .expected_genesis_hash
            .as_deref()
            .is_some_and(|g| g.len() != 64 || !g.bytes().all(|b| b.is_ascii_hexdigit()))
        {
            return Err("devnet_generation.expected_genesis_hash must be 64 hex chars".into());
        }
        if self.poll_seconds == 0 || self.grace_seconds == 0 {
            return Err("devnet_generation poll_seconds and grace_seconds must be nonzero".into());
        }
        Ok(())
    }

    pub fn poll_interval(&self) -> Duration {
        Duration::from_secs(self.poll_seconds)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GenerationObservation {
    pub generation: String,
    pub from_grace_cache: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FeedError {
    Unavailable(String),
    NotSynced,
    Stale(u64),
    Invalid(String),
    ChainMismatch(String),
}

impl fmt::Display for FeedError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unavailable(m) => write!(f, "generation feed unavailable: {m}"),
            Self::NotSynced => write!(f, "devnet node reports synced=false"),
            Self::Stale(age) => write!(f, "generation feed stale ({age}s)"),
            Self::Invalid(m) => write!(f, "invalid generation feed: {m}"),
            Self::ChainMismatch(m) => write!(f, "chain verification failed: {m}"),
        }
    }
}

impl std::error::Error for FeedError {}

/// Optional node RPC verifier used by `pir-publisher` to cross-check the status API.
pub trait ChainVerifier: Send + Sync {
    fn block_hash_display(
        &self,
        height: u64,
    ) -> Pin<Box<dyn Future<Output = Result<String, String>> + Send + '_>>;

    fn tip_height(&self) -> Pin<Box<dyn Future<Output = Result<u64, String>> + Send + '_>>;
}

#[derive(Deserialize)]
struct StatusEnvelope {
    network: Option<NetworkStatus>,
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

#[derive(Clone)]
struct Verified {
    generation: String,
    height: Option<u64>,
    tip: Option<String>,
    deadline: Instant,
}

/// Fail-closed poller for the devnet generation feed with grace-window and RPC checks.
pub struct GenerationFeedClient {
    config: DevnetGenerationConfig,
    http: reqwest::Client,
    verified: Option<Verified>,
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

    pub fn clear_verified(&mut self) {
        self.verified = None;
    }

    pub async fn check(
        &mut self,
        verifier: Option<&dyn ChainVerifier>,
    ) -> Result<GenerationObservation, FeedError> {
        let now = Instant::now();
        let now_unix = unix_now();
        let (v, from_grace_cache) = match self.fetch_status().await {
            Ok((gen, synced, updated, height, tip, schedule)) => {
                if self.verified.as_ref().is_some_and(|c| c.generation != gen) {
                    self.verified = None;
                }
                if !synced {
                    self.verified = None;
                    return Err(FeedError::NotSynced);
                }
                let grace = self.config.grace_seconds;
                if updated > now_unix.saturating_add(grace) {
                    return Err(FeedError::Invalid("status timestamp ahead of clock".into()));
                }
                let age = now_unix.saturating_sub(updated);
                if age >= grace {
                    let cached = self.verified.as_ref().filter(|c| now < c.deadline).cloned();
                    match cached {
                        Some(c) => (c, true),
                        None => {
                            self.verified = None;
                            return Err(FeedError::Stale(age));
                        }
                    }
                } else {
                    if let Some(exp) = self.config.expected_activation_height {
                        if !schedule.is_empty() && schedule.get("NU6.3").copied() != Some(exp) {
                            self.verified = None;
                            return Err(FeedError::Invalid(format!(
                                "activation mismatch: expected {exp}"
                            )));
                        }
                    }
                    let deadline = now + Duration::from_secs(grace.saturating_sub(age));
                    (
                        Verified {
                            generation: gen,
                            height,
                            tip,
                            deadline,
                        },
                        false,
                    )
                }
            }
            Err(err) => match self.verified.as_ref().filter(|c| now < c.deadline).cloned() {
                Some(c) => (c, true),
                None => {
                    self.verified = None;
                    return Err(err);
                }
            },
        };

        if let Some(rpc) = verifier {
            self.verify_chain(&v, rpc).await?;
        }
        if Instant::now() >= v.deadline {
            self.verified = None;
            return Err(FeedError::Stale(self.config.grace_seconds));
        }
        self.verified = Some(v.clone());
        Ok(GenerationObservation {
            generation: v.generation,
            from_grace_cache,
        })
    }

    async fn verify_chain(&self, v: &Verified, rpc: &dyn ChainVerifier) -> Result<(), FeedError> {
        if let Some(exp) = &self.config.expected_genesis_hash {
            let got = rpc
                .block_hash_display(0)
                .await
                .map_err(FeedError::Unavailable)?;
            if !got.eq_ignore_ascii_case(exp) {
                return Err(FeedError::ChainMismatch(format!("genesis {got} != {exp}")));
            }
        }
        if let (Some(h), Some(exp_tip)) = (v.height, v.tip.as_deref()) {
            let got = rpc
                .block_hash_display(h)
                .await
                .map_err(FeedError::Unavailable)?;
            if !got.eq_ignore_ascii_case(exp_tip) {
                return Err(FeedError::ChainMismatch(format!(
                    "height {h}: {exp_tip} != {got}"
                )));
            }
        }
        if let Some(act) = self.config.expected_activation_height {
            let tip = rpc.tip_height().await.map_err(FeedError::Unavailable)?;
            if tip < act {
                return Err(FeedError::ChainMismatch(format!(
                    "tip {tip} < activation {act}"
                )));
            }
        }
        Ok(())
    }

    async fn fetch_status(
        &self,
    ) -> Result<
        (
            String,
            bool,
            u64,
            Option<u64>,
            Option<String>,
            BTreeMap<String, u64>,
        ),
        FeedError,
    > {
        let mut resp = self
            .http
            .get(&self.config.status_url)
            .header("accept", "application/json")
            .header("cache-control", "no-cache")
            .send()
            .await
            .map_err(|e| FeedError::Unavailable(e.to_string()))?;
        if !resp.status().is_success() {
            return Err(FeedError::Unavailable(format!("HTTP {}", resp.status())));
        }
        let mut body = Vec::new();
        while let Some(chunk) = resp
            .chunk()
            .await
            .map_err(|e| FeedError::Unavailable(e.to_string()))?
        {
            if body.len().saturating_add(chunk.len()) > MAX_STATUS_BYTES {
                return Err(FeedError::Invalid(format!(
                    "body exceeds {MAX_STATUS_BYTES} bytes"
                )));
            }
            body.extend_from_slice(&chunk);
        }
        let env: StatusEnvelope =
            serde_json::from_slice(&body).map_err(|e| FeedError::Invalid(e.to_string()))?;
        if let Some(net) = env.network {
            let gen = net
                .generation
                .ok_or_else(|| FeedError::Invalid("missing network.generation".into()))?;
            validate_generation_id(&gen).map_err(|e| FeedError::Invalid(e.to_string()))?;
            return Ok((
                gen,
                net.synced.unwrap_or(false),
                net.updated.unwrap_or_else(unix_now),
                net.height,
                net.tip,
                net.schedule,
            ));
        }
        if let Some(gen) = env.current_generation {
            validate_generation_id(&gen).map_err(|e| FeedError::Invalid(e.to_string()))?;
            return Ok((
                gen,
                env.ok.unwrap_or(false),
                unix_now(),
                env.upstream_tip,
                None,
                BTreeMap::new(),
            ));
        }
        Err(FeedError::Invalid("missing generation field".into()))
    }
}

pub enum GateRecheck {
    Opened,
    GenerationChanged,
    StillWaiting,
}

/// Applies the startup/transition action for `target_gen`, prefetching any
/// candidate snapshot hashes from `verifier`, and sets `gate` to `Rebuilding`.
pub async fn reconcile_generation(
    coordinator: &mut GenerationCoordinator,
    gate: &GenerationGate,
    target_gen: &str,
    targets: &[ResetTarget],
    snapshot_dir: Option<&Path>,
    verifier: Option<&dyn ChainVerifier>,
    rebuild_reason: &str,
) -> io::Result<Option<BTreeMap<String, String>>> {
    let reset_height = coordinator.state().reset_height;
    let restored = match coordinator.startup_action(target_gen, targets)? {
        StartupAction::ResetRequired { reason } => {
            gate.begin_reset(target_gen, reason);
            let hashes =
                prefetch_snapshot_hashes(snapshot_dir, targets, reset_height, verifier).await;
            Some(
                coordinator.apply_reset(target_gen, targets, snapshot_dir, |h, expected| {
                    Ok(hashes
                        .get(&h)
                        .is_some_and(|got| got.eq_ignore_ascii_case(expected)))
                })?,
            )
        }
        StartupAction::InitializeFresh => {
            coordinator.initialize_fresh(target_gen)?;
            None
        }
        StartupAction::ResumeRebuild | StartupAction::ResumeActive => None,
    };
    gate.begin_rebuild(
        target_gen,
        coordinator.state().restored_snapshots.clone(),
        rebuild_reason,
    );
    Ok(restored)
}

/// Opens `gate` and marks `current_gen` active only when `products_ready` is true
/// and a fresh feed recheck confirms `current_gen` is still live.
pub async fn try_open_gate(
    coordinator: &mut GenerationCoordinator,
    feed_client: &mut GenerationFeedClient,
    gate: &GenerationGate,
    current_gen: &str,
    products_ready: bool,
    verifier: Option<&dyn ChainVerifier>,
    waiting_reason: &str,
) -> io::Result<GateRecheck> {
    if !products_ready {
        gate.begin_rebuild(
            current_gen,
            coordinator.state().restored_snapshots.clone(),
            waiting_reason,
        );
        return Ok(GateRecheck::StillWaiting);
    }
    match feed_client.check(verifier).await {
        Ok(recheck) if recheck.generation == current_gen => {
            coordinator.mark_active(current_gen)?;
            gate.open(current_gen, coordinator.state().restored_snapshots.clone());
            Ok(GateRecheck::Opened)
        }
        Ok(_) => Ok(GateRecheck::GenerationChanged),
        Err(err) => {
            gate.close(err.to_string());
            Ok(GateRecheck::StillWaiting)
        }
    }
}

async fn prefetch_snapshot_hashes(
    snapshot_root: Option<&Path>,
    targets: &[ResetTarget],
    reset_height: u64,
    verifier: Option<&dyn ChainVerifier>,
) -> HashMap<u64, String> {
    let mut hashes = HashMap::new();
    let (Some(root), Some(rpc)) = (snapshot_root, verifier) else {
        return hashes;
    };
    let mut heights = BTreeSet::new();
    for product in targets.iter().filter_map(|t| t.snapshot_product.as_deref()) {
        for entry in std::fs::read_dir(root.join(product))
            .into_iter()
            .flatten()
            .flatten()
        {
            if let Some(m) = std::fs::read(entry.path().join(SNAPSHOT_MANIFEST_FILE))
                .ok()
                .and_then(|b| serde_json::from_slice::<SnapshotManifest>(&b).ok())
                .filter(|m| m.height <= reset_height)
            {
                heights.insert(m.height);
            }
        }
    }
    for h in heights {
        if let Ok(hash) = rpc.block_hash_display(h).await {
            hashes.insert(h, hash);
        }
    }
    hashes
}

fn unix_now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}
