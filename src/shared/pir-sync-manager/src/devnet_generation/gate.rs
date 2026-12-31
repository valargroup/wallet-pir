//! Fail-closed serving gate driven by devnet generation state.

use pir_publication::devnet_generation::GenerationPhase;
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

#[derive(Clone, Debug)]
struct GateState {
    enabled: bool,
    admitted: bool,
    phase: GenerationPhase,
    active_generation: Option<String>,
    pending_generation: Option<String>,
    reason: String,
    restored_snapshots: BTreeMap<String, String>,
}

/// Fail-closed serving gate shared between HTTP listeners, readiness probes,
/// service discovery, and the generation supervision loop.
#[derive(Clone)]
pub struct GenerationGate {
    admitted: Arc<AtomicBool>,
    state: Arc<Mutex<GateState>>,
}

impl GenerationGate {
    pub fn disabled() -> Self {
        Self::new(false, true, GenerationPhase::Active, "disabled")
    }

    pub fn closed_for_devnet(reason: impl Into<String>) -> Self {
        Self::new(true, false, GenerationPhase::Idle, reason)
    }

    fn new(
        enabled: bool,
        admitted: bool,
        phase: GenerationPhase,
        reason: impl Into<String>,
    ) -> Self {
        Self {
            admitted: Arc::new(AtomicBool::new(admitted)),
            state: Arc::new(Mutex::new(GateState {
                enabled,
                admitted,
                phase,
                active_generation: None,
                pending_generation: None,
                reason: reason.into(),
                restored_snapshots: BTreeMap::new(),
            })),
        }
    }

    #[inline]
    pub fn is_open(&self) -> bool {
        self.admitted.load(Ordering::Acquire)
    }

    pub fn is_enabled(&self) -> bool {
        self.state.lock().unwrap().enabled
    }

    pub fn phase(&self) -> GenerationPhase {
        self.state.lock().unwrap().phase
    }

    pub fn active_generation(&self) -> Option<String> {
        let s = self.state.lock().unwrap();
        (s.enabled && s.phase != GenerationPhase::Resetting)
            .then(|| s.active_generation.clone())
            .flatten()
    }

    pub fn close(&self, reason: impl Into<String>) {
        self.admitted.store(false, Ordering::Release);
        let mut s = self.state.lock().unwrap();
        s.admitted = false;
        s.reason = reason.into();
    }

    pub fn begin_reset(&self, pending: impl Into<String>, reason: impl Into<String>) {
        self.set(
            false,
            GenerationPhase::Resetting,
            None,
            Some(pending.into()),
            BTreeMap::new(),
            reason.into(),
        );
    }

    pub fn begin_rebuild(
        &self,
        generation: impl Into<String>,
        restored: BTreeMap<String, String>,
        reason: impl Into<String>,
    ) {
        self.set(
            false,
            GenerationPhase::Rebuilding,
            Some(generation.into()),
            None,
            restored,
            reason.into(),
        );
    }

    pub fn open(&self, generation: impl Into<String>, restored: BTreeMap<String, String>) {
        self.set(
            true,
            GenerationPhase::Active,
            Some(generation.into()),
            None,
            restored,
            "serving".into(),
        );
    }

    fn set(
        &self,
        admitted: bool,
        phase: GenerationPhase,
        active: Option<String>,
        pending: Option<String>,
        restored: BTreeMap<String, String>,
        reason: String,
    ) {
        if !admitted {
            self.admitted.store(false, Ordering::Release);
        }
        {
            let mut s = self.state.lock().unwrap();
            s.admitted = admitted;
            s.phase = phase;
            s.active_generation = active;
            s.pending_generation = pending;
            s.restored_snapshots = restored;
            s.reason = reason;
        }
        if admitted {
            self.admitted.store(true, Ordering::Release);
        }
    }

    pub fn report_json(&self) -> Value {
        let s = self.state.lock().unwrap();
        json!({
            "enabled": s.enabled,
            "admitted": s.admitted,
            "phase": s.phase.as_str(),
            "active_generation": s.active_generation,
            "pending_generation": s.pending_generation,
            "reason": s.reason,
            "restored_snapshots": s.restored_snapshots,
        })
    }
}
