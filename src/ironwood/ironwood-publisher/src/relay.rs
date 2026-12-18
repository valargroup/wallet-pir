//! Non-custodial Benefactor Relay intake engine (`/relay/v1`).
//!
//! This facade exposes the relay configuration, stateless HMAC-SHA256 PoW
//! admission control, HTTP wire DTOs and clocks, canonical `1..=8` `ZKR1` batch
//! planning, P5 reorganization recovery types, and [`BenefactorRelay`] while
//! keeping internal queue, quota, fee-ledger, and batch-tracking mechanics in
//! private child modules.

mod admission;
mod batch_planner;
mod config;
mod queue;
mod reorg_recovery;
mod wire;

pub use admission::{
    compute_pow_work_hash, leading_zero_bits, solve_pow_challenge, AdmissionContext,
    AdmissionPolicy, AdmissionProof, PowChallenge, StatelessPowPolicy,
};
pub use batch_planner::{
    plan_registration_bundle, validate_registration_bundle_actions, RegistrationBundlePlan,
};
pub use config::{
    derive_salted_client_id, ChainDuplicateChecker, ClientId, InMemoryDuplicateChecker,
    RelayConfig, SubmitReceipt, CLIENT_ID_HEADER_NAME, HOUR_SECONDS,
    RELAY_DEFAULT_QUEUE_LIFETIME_SECONDS, RELAY_LABEL_BYTES_MAX, RELAY_POW_DIFFICULTY_BITS_MAX,
};
pub use queue::BenefactorRelay;
pub use reorg_recovery::{
    BroadcastBatchStatus, FundingNoteState, ReorgRecoveryOutcome, TrackedBroadcastBatch,
};
pub use wire::{
    ChallengeQuery, FixedRelayClock, HttpErrorResponse, HttpSubmitRequest, HttpSubmitResponse,
    RelayClock, SystemRelayClock,
};
