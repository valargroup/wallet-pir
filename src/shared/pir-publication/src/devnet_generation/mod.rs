//! Crash-safe devnet generation state, snapshot restore, and idempotent reset.

mod snapshot;
#[cfg(test)]
mod tests;

#[cfg(any(test, feature = "test-support"))]
pub use snapshot::capture_test_snapshot;
pub use snapshot::{
    cleanup_stale_work_dirs, restore_best_snapshot, wipe_directory_atomic, SnapshotFile,
    SnapshotManifest, SNAPSHOT_MANIFEST_FILE, SNAPSHOT_MANIFEST_SCHEMA,
};

use pir_control::durable::replace_durable;
use rand::RngCore;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fs;
use std::io::{self, ErrorKind, Write};
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

pub const DEVNET_GENERATION_SCHEMA: &str = "wallet-pir-devnet-generation/1";
pub const DEVNET_GENERATION_FILE: &str = "devnet-generation.json";
const MAX_GENERATION_ID_LEN: usize = 128;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GenerationPhase {
    #[default]
    Idle,
    Resetting,
    Rebuilding,
    Active,
}

impl GenerationPhase {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Idle => "idle",
            Self::Resetting => "resetting",
            Self::Rebuilding => "rebuilding",
            Self::Active => "active",
        }
    }
}

/// Durable record persisted in `devnet-generation.json`.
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
    pub fn load(state_dir: &Path, reset_height: u64) -> io::Result<Self> {
        let bytes = match fs::read(state_dir.join(DEVNET_GENERATION_FILE)) {
            Ok(b) => b,
            Err(e) if e.kind() == ErrorKind::NotFound => {
                return Ok(Self {
                    schema: DEVNET_GENERATION_SCHEMA.into(),
                    active_generation: None,
                    pending_generation: None,
                    phase: GenerationPhase::Idle,
                    reset_height,
                    attempt_id: None,
                    restored_snapshots: BTreeMap::new(),
                    last_reset_at_unix: None,
                });
            }
            Err(e) => return Err(e),
        };
        let state: Self = serde_json::from_slice(&bytes).map_err(invalid_data)?;
        state.validate()?;
        Ok(state)
    }

    pub fn validate(&self) -> io::Result<()> {
        if self.schema != DEVNET_GENERATION_SCHEMA {
            return Err(invalid_data(format!(
                "unsupported schema '{}'",
                self.schema
            )));
        }
        for gen in self
            .active_generation
            .iter()
            .chain(&self.pending_generation)
        {
            validate_generation_id(gen)?;
        }
        let ok = match self.phase {
            GenerationPhase::Idle => {
                self.active_generation.is_none() && self.pending_generation.is_none()
            }
            GenerationPhase::Resetting => {
                self.pending_generation.is_some() && self.active_generation.is_none()
            }
            GenerationPhase::Rebuilding | GenerationPhase::Active => {
                self.active_generation.is_some() && self.pending_generation.is_none()
            }
        };
        if !ok {
            return Err(invalid_data(format!(
                "invalid generation fields for phase '{}'",
                self.phase.as_str()
            )));
        }
        Ok(())
    }

    pub fn save(&self, state_dir: &Path) -> io::Result<()> {
        self.validate()?;
        fs::create_dir_all(state_dir)?;
        let bytes = serde_json::to_vec_pretty(self).map_err(invalid_data)?;
        replace_durable(&state_dir.join(DEVNET_GENERATION_FILE), |f| {
            f.write_all(&bytes)?;
            f.write_all(b"\n")
        })
    }
}

/// Validates an external generation identifier (`1..=128` safe ASCII bytes).
pub fn validate_generation_id(generation: &str) -> io::Result<()> {
    if generation.is_empty()
        || generation.len() > MAX_GENERATION_ID_LEN
        || !generation
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b':'))
    {
        return Err(invalid_data(format!(
            "invalid generation ID '{generation}'"
        )));
    }
    Ok(())
}

/// Generates a random 32-hex attempt ID for temporary staging names.
pub fn random_attempt_id() -> String {
    let mut bytes = [0u8; 16];
    rand::thread_rng().fill_bytes(&mut bytes);
    hex::encode(bytes)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResetTarget {
    pub product: String,
    pub state_dir: PathBuf,
    pub snapshot_product: Option<String>,
    pub extra_wipe_dirs: Vec<PathBuf>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StartupAction {
    ResumeActive,
    ResumeRebuild,
    InitializeFresh,
    ResetRequired { reason: String },
}

/// Crash-safe persistent state machine coordinating devnet generation transitions.
pub struct GenerationCoordinator {
    state_dir: PathBuf,
    reset_height: u64,
    state: GenerationState,
}

impl GenerationCoordinator {
    pub fn open(state_dir: PathBuf, reset_height: u64) -> io::Result<Self> {
        fs::create_dir_all(&state_dir)?;
        cleanup_stale_work_dirs(&state_dir)?;
        let state = GenerationState::load(&state_dir, reset_height)?;
        Ok(Self {
            state_dir,
            reset_height,
            state,
        })
    }

    pub fn state(&self) -> &GenerationState {
        &self.state
    }

    pub fn startup_action(
        &self,
        observed: &str,
        targets: &[ResetTarget],
    ) -> io::Result<StartupAction> {
        validate_generation_id(observed)?;
        let same = self.state.active_generation.as_deref() == Some(observed);
        match self.state.phase {
            GenerationPhase::Resetting => Ok(StartupAction::ResetRequired {
                reason: format!(
                    "recovering interrupted reset (pending={:?}, observed={observed})",
                    self.state.pending_generation
                ),
            }),
            GenerationPhase::Rebuilding if same => Ok(StartupAction::ResumeRebuild),
            GenerationPhase::Active if same => Ok(StartupAction::ResumeActive),
            GenerationPhase::Rebuilding | GenerationPhase::Active => {
                Ok(StartupAction::ResetRequired {
                    reason: format!(
                        "generation changed ({:?} -> {observed})",
                        self.state.active_generation
                    ),
                })
            }
            GenerationPhase::Idle => {
                let nonempty = targets.iter().any(|t| {
                    dir_nonempty(&t.state_dir) || t.extra_wipe_dirs.iter().any(|d| dir_nonempty(d))
                });
                if nonempty {
                    Ok(StartupAction::ResetRequired {
                        reason: format!("untracked pre-existing state before pinning {observed}"),
                    })
                } else {
                    Ok(StartupAction::InitializeFresh)
                }
            }
        }
    }

    pub fn initialize_fresh(&mut self, generation: &str) -> io::Result<()> {
        validate_generation_id(generation)?;
        self.persist(
            GenerationPhase::Rebuilding,
            Some(generation.into()),
            None,
            random_attempt_id(),
            BTreeMap::new(),
        )
    }

    /// Durably marks `Resetting` with `active_generation = None` before mutating directories.
    pub fn begin_reset(&mut self, new_generation: &str) -> io::Result<String> {
        validate_generation_id(new_generation)?;
        let attempt = random_attempt_id();
        self.persist(
            GenerationPhase::Resetting,
            None,
            Some(new_generation.into()),
            attempt.clone(),
            BTreeMap::new(),
        )?;
        Ok(attempt)
    }

    /// Executes an idempotent, crash-safe reset across all `targets`, returning
    /// the map of products that restored from a verified snapshot.
    pub fn apply_reset<F>(
        &mut self,
        new_generation: &str,
        targets: &[ResetTarget],
        snapshot_root: Option<&Path>,
        mut check_anchor: F,
    ) -> io::Result<BTreeMap<String, String>>
    where
        F: FnMut(u64, &str) -> Result<bool, String>,
    {
        let attempt = if self.state.phase == GenerationPhase::Resetting
            && self.state.pending_generation.as_deref() == Some(new_generation)
        {
            self.state
                .attempt_id
                .clone()
                .unwrap_or_else(random_attempt_id)
        } else {
            self.begin_reset(new_generation)?
        };

        let mut restored = BTreeMap::new();
        for target in targets {
            if let Some(parent) = target.state_dir.parent() {
                cleanup_stale_work_dirs(parent)?;
            }
            let suffix: String = target
                .product
                .chars()
                .map(|c| {
                    if c.is_ascii_alphanumeric() || matches!(c, '-' | '_') {
                        c
                    } else {
                        '_'
                    }
                })
                .collect();
            let target_attempt = format!("{attempt}-{suffix}");
            let restored_label = match (snapshot_root, target.snapshot_product.as_deref()) {
                (Some(root), Some(product)) => restore_best_snapshot(
                    root,
                    product,
                    self.reset_height,
                    &target.state_dir,
                    &target_attempt,
                    &mut check_anchor,
                )?,
                _ => None,
            };
            match restored_label {
                Some(label) => {
                    restored.insert(target.product.clone(), label);
                }
                None => wipe_directory_atomic(&target.state_dir, &target_attempt)?,
            }
            for (idx, extra) in target.extra_wipe_dirs.iter().enumerate() {
                if let Some(parent) = extra.parent() {
                    cleanup_stale_work_dirs(parent)?;
                }
                wipe_directory_atomic(extra, &format!("{target_attempt}-extra-{idx}"))?;
            }
        }

        self.persist(
            GenerationPhase::Rebuilding,
            Some(new_generation.into()),
            None,
            attempt,
            restored.clone(),
        )?;
        Ok(restored)
    }

    pub fn mark_active(&mut self, expected: &str) -> io::Result<()> {
        validate_generation_id(expected)?;
        if self.state.active_generation.as_deref() != Some(expected) {
            return Err(invalid_data(format!(
                "cannot activate '{expected}' while active is {:?}",
                self.state.active_generation
            )));
        }
        if self.state.phase != GenerationPhase::Active {
            self.state.phase = GenerationPhase::Active;
            self.state.save(&self.state_dir)?;
        }
        Ok(())
    }

    fn persist(
        &mut self,
        phase: GenerationPhase,
        active_generation: Option<String>,
        pending_generation: Option<String>,
        attempt_id: String,
        restored_snapshots: BTreeMap<String, String>,
    ) -> io::Result<()> {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0);
        self.state = GenerationState {
            schema: DEVNET_GENERATION_SCHEMA.into(),
            active_generation,
            pending_generation,
            phase,
            reset_height: self.reset_height,
            attempt_id: Some(attempt_id),
            restored_snapshots,
            last_reset_at_unix: Some(now),
        };
        self.state.save(&self.state_dir)
    }
}

pub(super) fn invalid_data(msg: impl ToString) -> io::Error {
    io::Error::new(ErrorKind::InvalidData, msg.to_string())
}

fn dir_nonempty(dir: &Path) -> bool {
    fs::read_dir(dir).ok().and_then(|mut e| e.next()).is_some()
}
