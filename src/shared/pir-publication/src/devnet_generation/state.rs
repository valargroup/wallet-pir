//! Durable generation state persisted beside product state directories.

use super::DevnetGenerationError;
use pir_control::durable::replace_durable;
use rand::RngCore;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fs;
use std::io::Write;
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

/// Schema identifier written into [`DEVNET_GENERATION_FILE`].
pub const DEVNET_GENERATION_SCHEMA: &str = "wallet-pir-devnet-generation/1";

/// File name storing the durable [`GenerationState`] inside the coordinator's state directory.
pub const DEVNET_GENERATION_FILE: &str = "devnet-generation.json";

/// Maximum accepted length of a devnet generation identifier.
const MAX_GENERATION_ID_LEN: usize = 128;

/// Lifecycle phase of the persisted devnet generation state.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GenerationPhase {
    /// No generation has been pinned yet.
    #[default]
    Idle,
    /// Product directories are being wiped or restored to a pre-reset snapshot.
    /// A crash in this phase always forces an idempotent reset on restart.
    Resetting,
    /// Product directories belong to `active_generation`, and products are
    /// replaying or syncing toward readiness. Serving gates stay closed until
    /// every product is ready and generation checks pass.
    Rebuilding,
    /// All products verified ready under `active_generation` and serving gates
    /// are permitted to open.
    Active,
}

impl GenerationPhase {
    /// Stable lowercase phase label for status reports and logs.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Idle => "idle",
            Self::Resetting => "resetting",
            Self::Rebuilding => "rebuilding",
            Self::Active => "active",
        }
    }
}

/// Crash-safe durable record of the observed devnet generation and reset phase.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct GenerationState {
    pub schema: String,
    pub active_generation: Option<String>,
    pub pending_generation: Option<String>,
    pub phase: GenerationPhase,
    pub reset_height: u64,
    pub attempt_id: Option<String>,
    pub restored_snapshots: BTreeMap<String, String>,
    pub last_reset_at_unix: Option<u64>,
}

impl GenerationState {
    /// Creates an initial unpinned state record for `reset_height`.
    pub fn new(reset_height: u64) -> Self {
        Self {
            schema: DEVNET_GENERATION_SCHEMA.into(),
            active_generation: None,
            pending_generation: None,
            phase: GenerationPhase::Idle,
            reset_height,
            attempt_id: None,
            restored_snapshots: BTreeMap::new(),
            last_reset_at_unix: None,
        }
    }

    /// Reads [`DEVNET_GENERATION_FILE`] from `state_dir`, or returns an initial
    /// [`GenerationPhase::Idle`] state when the file does not exist yet.
    pub fn load(state_dir: &Path, reset_height: u64) -> Result<Self, DevnetGenerationError> {
        let path = state_dir.join(DEVNET_GENERATION_FILE);
        let bytes = match fs::read(&path) {
            Ok(bytes) => bytes,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                return Ok(Self::new(reset_height));
            }
            Err(err) => return Err(err.into()),
        };
        let state: Self = serde_json::from_slice(&bytes)?;
        state.validate()?;
        Ok(state)
    }

    /// Validates internal state invariants before persisting or acting on a loaded record.
    pub fn validate(&self) -> Result<(), DevnetGenerationError> {
        if self.schema != DEVNET_GENERATION_SCHEMA {
            return Err(DevnetGenerationError::InvalidState(format!(
                "unsupported schema '{}', expected '{DEVNET_GENERATION_SCHEMA}'",
                self.schema
            )));
        }
        if let Some(gen) = &self.active_generation {
            validate_generation_id(gen)?;
        }
        if let Some(gen) = &self.pending_generation {
            validate_generation_id(gen)?;
        }
        match self.phase {
            GenerationPhase::Idle => {
                if self.active_generation.is_some() || self.pending_generation.is_some() {
                    return Err(DevnetGenerationError::InvalidState(
                        "idle phase cannot carry active or pending generation".into(),
                    ));
                }
            }
            GenerationPhase::Resetting => {
                if self.pending_generation.is_none() || self.active_generation.is_some() {
                    return Err(DevnetGenerationError::InvalidState(
                        "resetting phase requires pending_generation and no active_generation"
                            .into(),
                    ));
                }
            }
            GenerationPhase::Rebuilding | GenerationPhase::Active => {
                if self.active_generation.is_none() || self.pending_generation.is_some() {
                    return Err(DevnetGenerationError::InvalidState(
                        "rebuilding/active phase requires active_generation and no pending_generation"
                            .into(),
                    ));
                }
            }
        }
        Ok(())
    }

    /// Persists this state atomically to `state_dir/devnet-generation.json`.
    pub fn save(&self, state_dir: &Path) -> Result<(), DevnetGenerationError> {
        self.validate()?;
        fs::create_dir_all(state_dir)?;
        let bytes = serde_json::to_vec_pretty(self)?;
        let path = state_dir.join(DEVNET_GENERATION_FILE);
        replace_durable(&path, |file| {
            file.write_all(&bytes)?;
            file.write_all(b"\n")
        })?;
        Ok(())
    }
}

/// Validates an external devnet generation identifier.
///
/// Mirrors Recovery Witness (`source.py`) restrictions: non-empty ASCII letters,
/// digits, `-`, `_`, `.`, or `:`, capped at 128 bytes. Callers must still never
/// interpolate generation strings directly into filesystem paths.
pub fn validate_generation_id(generation: &str) -> Result<(), DevnetGenerationError> {
    if generation.is_empty() || generation.len() > MAX_GENERATION_ID_LEN {
        return Err(DevnetGenerationError::InvalidGeneration(format!(
            "generation length {} must be in 1..={MAX_GENERATION_ID_LEN}",
            generation.len()
        )));
    }
    if !generation
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b':'))
    {
        return Err(DevnetGenerationError::InvalidGeneration(format!(
            "generation '{generation}' contains disallowed characters"
        )));
    }
    Ok(())
}

/// Generates a random 32-hex-character attempt identifier safe for temporary
/// directory names (never derived from untrusted external generation strings).
pub fn random_attempt_id() -> String {
    let mut bytes = [0u8; 16];
    rand::thread_rng().fill_bytes(&mut bytes);
    hex::encode(bytes)
}

pub(super) fn unix_now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}
