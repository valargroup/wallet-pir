//! Thread-safe fail-closed serving gate driven by devnet generation state.

use pir_publication::devnet_generation::GenerationPhase;
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use tokio::sync::watch;

/// Snapshot of the serving gate's current generation and admission state.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GateSnapshot {
    pub enabled: bool,
    pub admitted: bool,
    pub phase: GenerationPhase,
    pub active_generation: Option<String>,
    pub pending_generation: Option<String>,
    pub reason: String,
    pub restored_snapshots: BTreeMap<String, String>,
}

/// Fail-closed serving gate shared between a host's HTTP listeners, readiness
/// probes, discovery document, and generation supervision loop.
///
/// When created via [`GenerationGate::disabled`], `is_open()` is always `true`
/// (zero overhead and unchanged behavior on mainnet). When created via
/// [`GenerationGate::closed_for_devnet`], `is_open()` starts `false` until the
/// generation monitor verifies the active chain and opens it.
#[derive(Clone)]
pub struct GenerationGate {
    admitted: Arc<AtomicBool>,
    state: Arc<watch::Sender<GateSnapshot>>,
}

impl GenerationGate {
    /// Returns an always-open gate used when devnet generation monitoring is disabled.
    pub fn disabled() -> Self {
        let initial = GateSnapshot {
            enabled: false,
            admitted: true,
            phase: GenerationPhase::Active,
            active_generation: None,
            pending_generation: None,
            reason: "disabled".into(),
            restored_snapshots: BTreeMap::new(),
        };
        let (tx, _) = watch::channel(initial);
        Self {
            admitted: Arc::new(AtomicBool::new(true)),
            state: Arc::new(tx),
        }
    }

    /// Returns a fail-closed gate starting un-admitted until generation checks pass.
    pub fn closed_for_devnet(reason: impl Into<String>) -> Self {
        let initial = GateSnapshot {
            enabled: true,
            admitted: false,
            phase: GenerationPhase::Idle,
            active_generation: None,
            pending_generation: None,
            reason: reason.into(),
            restored_snapshots: BTreeMap::new(),
        };
        let (tx, _) = watch::channel(initial);
        Self {
            admitted: Arc::new(AtomicBool::new(false)),
            state: Arc::new(tx),
        }
    }

    /// Lock-free hot-path admission check for HTTP middleware and readiness probes.
    #[inline]
    pub fn is_open(&self) -> bool {
        self.admitted.load(Ordering::Acquire)
    }

    /// Whether devnet generation monitoring is enabled on this host.
    pub fn is_enabled(&self) -> bool {
        self.state.borrow().enabled
    }

    /// Returns the currently active generation advertised in service discovery
    /// (always `None` when disabled or while resetting).
    pub fn active_generation(&self) -> Option<String> {
        let snap = self.state.borrow();
        if snap.enabled && snap.phase != GenerationPhase::Resetting {
            snap.active_generation.clone()
        } else {
            None
        }
    }

    /// Returns a cloned [`GateSnapshot`] for status endpoints and diagnostics.
    pub fn snapshot(&self) -> GateSnapshot {
        self.state.borrow().clone()
    }

    /// Subscribes to gate state changes.
    pub fn subscribe(&self) -> watch::Receiver<GateSnapshot> {
        self.state.subscribe()
    }

    /// Immediately closes serving admission (`503` / not-ready) without erasing
    /// the current active generation metadata.
    pub fn close(&self, reason: impl Into<String>) {
        self.admitted.store(false, Ordering::Release);
        let reason = reason.into();
        self.state.send_modify(|snap| {
            snap.admitted = false;
            snap.reason = reason;
        });
    }

    /// Marks the host as resetting to `pending_generation`, closing serving
    /// immediately and clearing `active_generation` from service discovery.
    pub fn begin_reset(&self, pending_generation: impl Into<String>, reason: impl Into<String>) {
        self.admitted.store(false, Ordering::Release);
        let pending = pending_generation.into();
        let reason = reason.into();
        self.state.send_modify(|snap| {
            snap.admitted = false;
            snap.phase = GenerationPhase::Resetting;
            snap.active_generation = None;
            snap.pending_generation = Some(pending);
            snap.restored_snapshots.clear();
            snap.reason = reason;
        });
    }

    /// Marks the host as rebuilding under `generation` while keeping serving
    /// admission closed until products verify ready.
    pub fn begin_rebuild(
        &self,
        generation: impl Into<String>,
        restored_snapshots: BTreeMap<String, String>,
        reason: impl Into<String>,
    ) {
        self.admitted.store(false, Ordering::Release);
        let generation = generation.into();
        let reason = reason.into();
        self.state.send_modify(|snap| {
            snap.admitted = false;
            snap.phase = GenerationPhase::Rebuilding;
            snap.active_generation = Some(generation);
            snap.pending_generation = None;
            snap.restored_snapshots = restored_snapshots;
            snap.reason = reason;
        });
    }

    /// Opens serving admission for `generation` once products and chain checks pass.
    pub fn open(
        &self,
        generation: impl Into<String>,
        restored_snapshots: BTreeMap<String, String>,
    ) {
        let generation = generation.into();
        self.state.send_modify(|snap| {
            snap.admitted = true;
            snap.phase = GenerationPhase::Active;
            snap.active_generation = Some(generation);
            snap.pending_generation = None;
            snap.restored_snapshots = restored_snapshots;
            snap.reason = "serving".into();
        });
        self.admitted.store(true, Ordering::Release);
    }

    /// Renders a structured JSON status object for `/health` and `/ready`.
    pub fn report_json(&self) -> Value {
        let snap = self.state.borrow();
        json!({
            "enabled": snap.enabled,
            "admitted": snap.admitted,
            "phase": snap.phase.as_str(),
            "active_generation": snap.active_generation,
            "pending_generation": snap.pending_generation,
            "reason": snap.reason,
            "restored_snapshots": snap.restored_snapshots,
        })
    }
}
