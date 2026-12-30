//! Idempotent, crash-safe generation transition coordinator across products.

use super::{
    cleanup_stale_work_dirs, random_attempt_id, restore_snapshot_atomic, select_snapshot,
    state::unix_now, validate_generation_id, wipe_directory_atomic, DevnetGenerationError,
    GenerationPhase, GenerationState,
};
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

/// One product's writable state directory managed across devnet generation resets.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResetTarget {
    /// Product identifier (e.g. `"enhance"`, `"transparent_history"`, `"ironwood"`).
    pub product: String,
    /// Primary state or journal directory to restore from a boundary snapshot or wipe.
    pub state_dir: PathBuf,
    /// Optional snapshot product namespace under `snapshot_root` to search for
    /// pre-reset snapshots at `height <= reset_height`. When `None`, `state_dir`
    /// is always wiped cleanly on reset.
    pub snapshot_product: Option<String>,
    /// Additional derived directories (e.g. publication output / caches) that
    /// must always be wiped on reset even when `state_dir` restores from a snapshot.
    pub extra_wipe_dirs: Vec<PathBuf>,
}

/// Outcome for one [`ResetTarget`] during a generation reset.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ResetAction {
    RestoredSnapshot { snapshot_name: String, height: u64 },
    WipedClean,
}

/// Summary of a completed reset transition.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResetReport {
    pub generation: String,
    pub attempt_id: String,
    pub actions: BTreeMap<String, ResetAction>,
}

/// Startup recovery action determined from persisted [`GenerationState`] and the
/// newly observed devnet generation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StartupAction {
    /// State is already `Active` on this exact generation; products may start normally.
    ResumeActive,
    /// Process crashed mid-rebuild on the same generation; resume rebuilding in place
    /// without re-wiping while keeping serving gates closed until ready.
    ResumeRebuild,
    /// First boot on empty directories with no prior state; pin `Rebuilding` cleanly.
    InitializeFresh,
    /// Reset is mandatory (generation changed, crashed mid-reset, or untracked
    /// pre-existing state exists from before generation monitoring was enabled).
    ResetRequired { reason: String },
}

/// Crash-safe persistent state machine coordinating devnet generation transitions.
pub struct GenerationCoordinator {
    state_dir: PathBuf,
    reset_height: u64,
    state: GenerationState,
}

impl GenerationCoordinator {
    /// Opens or initializes durable generation state under `state_dir`.
    pub fn open(state_dir: PathBuf, reset_height: u64) -> Result<Self, DevnetGenerationError> {
        fs::create_dir_all(&state_dir)?;
        cleanup_stale_work_dirs(&state_dir)?;
        let state = GenerationState::load(&state_dir, reset_height)?;
        Ok(Self {
            state_dir,
            reset_height,
            state,
        })
    }

    /// Returns the currently persisted [`GenerationState`].
    pub fn state(&self) -> &GenerationState {
        &self.state
    }

    /// Returns the configured reset boundary height.
    pub fn reset_height(&self) -> u64 {
        self.reset_height
    }

    /// Determines the safe startup action for `observed_generation`.
    pub fn startup_action(
        &self,
        observed_generation: &str,
        targets: &[ResetTarget],
    ) -> Result<StartupAction, DevnetGenerationError> {
        validate_generation_id(observed_generation)?;
        match self.state.phase {
            GenerationPhase::Resetting => Ok(StartupAction::ResetRequired {
                reason: format!(
                    "recovering interrupted reset (pending={:?}, observed={observed_generation})",
                    self.state.pending_generation
                ),
            }),
            GenerationPhase::Rebuilding => {
                if self.state.active_generation.as_deref() == Some(observed_generation) {
                    Ok(StartupAction::ResumeRebuild)
                } else {
                    Ok(StartupAction::ResetRequired {
                        reason: format!(
                            "generation changed mid-rebuild ({:?} -> {observed_generation})",
                            self.state.active_generation
                        ),
                    })
                }
            }
            GenerationPhase::Active => {
                if self.state.active_generation.as_deref() == Some(observed_generation) {
                    Ok(StartupAction::ResumeActive)
                } else {
                    Ok(StartupAction::ResetRequired {
                        reason: format!(
                            "generation changed ({:?} -> {observed_generation})",
                            self.state.active_generation
                        ),
                    })
                }
            }
            GenerationPhase::Idle => {
                let any_nonempty = targets.iter().any(target_has_existing_data);
                if any_nonempty {
                    Ok(StartupAction::ResetRequired {
                        reason: format!(
                            "untracked pre-existing state found before pinning generation {observed_generation}"
                        ),
                    })
                } else {
                    Ok(StartupAction::InitializeFresh)
                }
            }
        }
    }

    /// Records a clean first-boot transition from `Idle` to `Rebuilding` when no
    /// pre-existing state needs wiping.
    pub fn initialize_fresh(&mut self, generation: &str) -> Result<(), DevnetGenerationError> {
        validate_generation_id(generation)?;
        let attempt = random_attempt_id();
        self.state = GenerationState {
            schema: super::DEVNET_GENERATION_SCHEMA.into(),
            active_generation: Some(generation.to_owned()),
            pending_generation: None,
            phase: GenerationPhase::Rebuilding,
            reset_height: self.reset_height,
            attempt_id: Some(attempt),
            restored_snapshots: BTreeMap::new(),
            last_reset_at_unix: Some(unix_now()),
        };
        self.state.save(&self.state_dir)
    }

    /// Phase 1 of reset: durably marks `Resetting` with `active_generation = None`
    /// BEFORE any product state directory is mutated.
    pub fn begin_reset(&mut self, new_generation: &str) -> Result<String, DevnetGenerationError> {
        validate_generation_id(new_generation)?;
        let attempt = random_attempt_id();
        self.state = GenerationState {
            schema: super::DEVNET_GENERATION_SCHEMA.into(),
            active_generation: None,
            pending_generation: Some(new_generation.to_owned()),
            phase: GenerationPhase::Resetting,
            reset_height: self.reset_height,
            attempt_id: Some(attempt.clone()),
            restored_snapshots: BTreeMap::new(),
            last_reset_at_unix: Some(unix_now()),
        };
        self.state.save(&self.state_dir)?;
        Ok(attempt)
    }

    /// Executes an idempotent, crash-safe reset to `new_generation` across every
    /// configured [`ResetTarget`].
    ///
    /// 1. Persists `Resetting` before mutating any directory.
    /// 2. Cleans leftover `.devnet-staging-*` and `.devnet-obsolete-*` work dirs.
    /// 3. For each target, restores the highest verified snapshot at
    ///    `height <= reset_height` whose chain anchor matches `check_anchor`, or
    ///    atomically wipes `state_dir` when none is eligible.
    /// 4. Atomically wipes every `extra_wipe_dir` (derived publication/cache state).
    /// 5. Persists `Rebuilding` with `active_generation = Some(new_generation)`.
    pub fn apply_reset<F>(
        &mut self,
        new_generation: &str,
        targets: &[ResetTarget],
        snapshot_root: Option<&Path>,
        mut check_anchor: F,
    ) -> Result<ResetReport, DevnetGenerationError>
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

        let mut actions = BTreeMap::new();
        let mut restored_snapshots = BTreeMap::new();

        for target in targets {
            if let Some(parent) = target.state_dir.parent() {
                cleanup_stale_work_dirs(parent)?;
            }
            let selected = match (snapshot_root, target.snapshot_product.as_deref()) {
                (Some(root), Some(product)) => {
                    select_snapshot(root, product, self.reset_height, &mut check_anchor)?
                }
                _ => None,
            };
            let target_attempt = format!("{attempt}-{}", sanitize_suffix(&target.product));
            match selected {
                Some(candidate) => {
                    restore_snapshot_atomic(&candidate, &target.state_dir, &target_attempt)?;
                    restored_snapshots.insert(
                        target.product.clone(),
                        format!("{}@{}", candidate.name, candidate.manifest.height),
                    );
                    actions.insert(
                        target.product.clone(),
                        ResetAction::RestoredSnapshot {
                            snapshot_name: candidate.name,
                            height: candidate.manifest.height,
                        },
                    );
                }
                None => {
                    wipe_directory_atomic(&target.state_dir, &target_attempt)?;
                    actions.insert(target.product.clone(), ResetAction::WipedClean);
                }
            }
            for (idx, extra) in target.extra_wipe_dirs.iter().enumerate() {
                if let Some(parent) = extra.parent() {
                    cleanup_stale_work_dirs(parent)?;
                }
                let extra_attempt = format!("{target_attempt}-extra-{idx}");
                wipe_directory_atomic(extra, &extra_attempt)?;
            }
        }

        self.state = GenerationState {
            schema: super::DEVNET_GENERATION_SCHEMA.into(),
            active_generation: Some(new_generation.to_owned()),
            pending_generation: None,
            phase: GenerationPhase::Rebuilding,
            reset_height: self.reset_height,
            attempt_id: Some(attempt.clone()),
            restored_snapshots,
            last_reset_at_unix: Some(unix_now()),
        };
        self.state.save(&self.state_dir)?;

        Ok(ResetReport {
            generation: new_generation.to_owned(),
            attempt_id: attempt,
            actions,
        })
    }

    /// Marks `expected_generation` as `Active` once all products are ready and
    /// the generation source has been re-verified.
    pub fn mark_active(&mut self, expected_generation: &str) -> Result<(), DevnetGenerationError> {
        validate_generation_id(expected_generation)?;
        if self.state.active_generation.as_deref() != Some(expected_generation) {
            return Err(DevnetGenerationError::InvalidState(format!(
                "cannot activate generation '{expected_generation}' while active is {:?}",
                self.state.active_generation
            )));
        }
        if self.state.phase == GenerationPhase::Active {
            return Ok(());
        }
        self.state.phase = GenerationPhase::Active;
        self.state.save(&self.state_dir)
    }
}

fn target_has_existing_data(target: &ResetTarget) -> bool {
    dir_has_entries(&target.state_dir) || target.extra_wipe_dirs.iter().any(|d| dir_has_entries(d))
}

fn dir_has_entries(dir: &Path) -> bool {
    fs::read_dir(dir)
        .ok()
        .and_then(|mut entries| entries.next())
        .is_some()
}

fn sanitize_suffix(product: &str) -> String {
    product
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                c
            } else {
                '_'
            }
        })
        .collect()
}
