//! Pending registration queue, per-client hourly quota tracker, sliding ZIP 317
//! fee ledger, and [`BenefactorRelay`] orchestration.

use std::collections::{HashMap, VecDeque};

use ironwood_shared::{
    decode_ek_base64url, zip317_registration_bundle_fee_zat, EncapsulationKey, KeyDigest,
    SOLO_REGISTRATION_FEE_ZAT,
};

use super::admission::{AdmissionContext, AdmissionPolicy, AdmissionProof};
use super::batch_planner::{plan_registration_bundle, RegistrationBundlePlan};
use super::config::{ChainDuplicateChecker, ClientId, RelayConfig, SubmitReceipt, HOUR_SECONDS};
use super::reorg_recovery::{
    BatchTracker, FundingNoteState, ReorgRecoveryOutcome, TrackedBroadcastBatch,
};
use crate::error::RelayError;

#[derive(Clone, Eq, PartialEq, Debug)]
struct QueuedKey {
    ek: EncapsulationKey,
    digest: KeyDigest,
    queued_at_unix: u64,
}

/// Non-custodial benefactor registration relay intake, deduplication, batch
/// planning, and P5 reorganization recovery engine.
///
/// Accepts only validated ML-KEM-768 encapsulation keys (`ek`) paired with an
/// [`AdmissionProof`]—never Ironwood receivers, decapsulation keys, or funds.
pub struct BenefactorRelay<P: AdmissionPolicy, D: ChainDuplicateChecker> {
    config: RelayConfig,
    policy: P,
    duplicate_checker: D,
    queue: VecDeque<QueuedKey>,
    client_submissions: HashMap<ClientId, Vec<u64>>,
    fee_ledger: VecDeque<(u64, u64)>,
    tracker: BatchTracker,
}

impl<P: AdmissionPolicy, D: ChainDuplicateChecker> BenefactorRelay<P, D> {
    /// Initializes a new [`BenefactorRelay`] after validating `config`.
    ///
    /// Fails with [`RelayError::InvalidConfig`] if any queue, batch, quota, or fee bound is invalid.
    pub fn new(config: RelayConfig, policy: P, duplicate_checker: D) -> Result<Self, RelayError> {
        config.validate()?;
        Ok(Self {
            config,
            policy,
            duplicate_checker,
            queue: VecDeque::new(),
            client_submissions: HashMap::new(),
            fee_ledger: VecDeque::new(),
            tracker: BatchTracker::new(),
        })
    }

    /// Returns the immutable relay configuration.
    #[inline]
    pub fn config(&self) -> &RelayConfig {
        &self.config
    }

    /// Returns a shared reference to the active [`AdmissionPolicy`].
    #[inline]
    pub fn policy(&self) -> &P {
        &self.policy
    }

    /// Returns a shared reference to the chain/mempool [`ChainDuplicateChecker`].
    #[inline]
    pub fn duplicate_checker(&self) -> &D {
        &self.duplicate_checker
    }

    /// Returns a mutable reference to the chain/mempool [`ChainDuplicateChecker`].
    #[inline]
    pub fn duplicate_checker_mut(&mut self) -> &mut D {
        &mut self.duplicate_checker
    }

    /// Returns the number of validated keys currently queued awaiting batch broadcast.
    #[inline]
    pub fn queued_entries_count(&self) -> u32 {
        self.queue.len() as u32
    }

    /// Returns all currently tracked unfinalized broadcast batches (P5).
    #[inline]
    pub fn tracked_batches(&self) -> &[TrackedBroadcastBatch] {
        self.tracker.batches()
    }

    /// Returns the current shielded funding note / witness refresh state (P5).
    #[inline]
    pub fn funding_note_state(&self) -> FundingNoteState {
        self.tracker.funding_note_state()
    }

    /// Returns total ZIP 317 fee spent within the sliding 1-hour window ending at `now_unix`.
    pub fn hourly_fee_spent_zat(&self, now_unix: u64) -> u64 {
        let window = u64::from(HOUR_SECONDS);
        self.fee_ledger
            .iter()
            .filter(|(ts, _)| now_unix.saturating_sub(*ts) < window)
            .fold(0u64, |acc, (_, fee)| acc.saturating_add(*fee))
    }

    /// Returns remaining hourly ZIP 317 fee budget in zatoshis at `now_unix`.
    pub fn hourly_fee_remaining_zat(&self, now_unix: u64) -> u64 {
        self.config
            .hourly_fee_zat_max
            .saturating_sub(self.hourly_fee_spent_zat(now_unix))
    }

    /// Canonically decodes an unpadded Base64url `ek` (validating FIPS 203 § 7.2)
    /// and submits it through [`Self::submit`].
    pub fn submit_base64url(
        &mut self,
        ek_base64url: &str,
        client_id: ClientId,
        proof: &AdmissionProof,
        now_unix: u64,
    ) -> Result<SubmitReceipt, RelayError> {
        let ek = decode_ek_base64url(ek_base64url)?;
        self.submit(ek, client_id, proof, now_unix)
    }

    /// Validates admission proof, hourly fee budget, queue capacity, deduplication
    /// (pending queue, in-flight tracked batches, and chain/mempool checker), and
    /// per-client hourly quota before enqueuing `ek`.
    pub fn submit(
        &mut self,
        ek: EncapsulationKey,
        client_id: ClientId,
        proof: &AdmissionProof,
        now_unix: u64,
    ) -> Result<SubmitReceipt, RelayError> {
        let digest = ek.digest(&self.config.genesis_hash);
        let context = AdmissionContext {
            digest: &digest,
            now_unix,
        };
        self.policy.verify(&context, proof)?;
        self.check_fee_budget(now_unix, SOLO_REGISTRATION_FEE_ZAT)?;

        if self.queue.len() as u32 >= self.config.queue_entries_max {
            return Err(RelayError::QueueFull {
                capacity_entries: self.config.queue_entries_max,
            });
        }
        if self.is_known_or_inflight(&digest) {
            return Err(RelayError::DuplicateKey);
        }

        self.check_and_record_client_quota(client_id, now_unix)?;
        self.queue.push_back(QueuedKey {
            ek,
            digest,
            queued_at_unix: now_unix,
        });

        Ok(SubmitReceipt {
            digest,
            queued_entries_count: self.queue.len() as u32,
            hold_seconds_max: self.config.hold_seconds_max,
        })
    }

    /// Flushes a full `batch_entries_max` (`8`) batch immediately when ready, or a partial
    /// batch (`1..=7`) once the oldest queued key has waited at least `hold_seconds_max`.
    ///
    /// Re-checks `duplicate_checker` before flushing so already-confirmed keys never burn fees.
    pub fn try_flush(
        &mut self,
        now_unix: u64,
    ) -> Result<Option<RegistrationBundlePlan>, RelayError> {
        self.flush_with_threshold(now_unix, self.config.batch_entries_max)
    }

    /// Flushes `batch_entries_min..=batch_entries_max` actions immediately once at least
    /// `batch_entries_min` keys are queued, or a smaller partial batch once `hold_seconds_max`
    /// expires.
    pub fn try_flush_min_batch(
        &mut self,
        now_unix: u64,
    ) -> Result<Option<RegistrationBundlePlan>, RelayError> {
        self.flush_with_threshold(now_unix, self.config.batch_entries_min)
    }

    /// Records a broadcast transaction for a flushed batch so it is tracked against chain
    /// confirmations and recovered if orphaned by a chain reorganization (P5).
    ///
    /// Returns the monotonic relay-local batch identifier.
    pub fn record_broadcast(
        &mut self,
        plan: &RegistrationBundlePlan,
        txid: [u8; 32],
        now_unix: u64,
    ) -> u64 {
        self.tracker.record_broadcast(plan, txid, now_unix)
    }

    /// Updates tracked broadcast batches when canonical block `height` confirms,
    /// transitioning matching batches to `Confirmed` and pruning `Finalized` batches
    /// deeper than `FINALITY_DEPTH_BLOCKS`.
    pub fn on_block_confirmed(
        &mut self,
        height: u32,
        block_hash: [u8; 32],
        confirmed_txids: &[[u8; 32]],
        confirmed_digests: &[KeyDigest],
    ) {
        self.tracker.on_block_confirmed(
            height,
            block_hash,
            confirmed_txids,
            confirmed_digests,
            &self.duplicate_checker,
        );
    }

    /// Executes P5 reorganization recovery when the canonical chain rewinds to
    /// `common_ancestor_height`:
    /// 1. Marks shielded funding notes as needing refresh (`needs_refresh = true`).
    /// 2. Extracts all tracked broadcast batches confirmed above `common_ancestor_height`
    ///    or still pending in the mempool.
    /// 3. Re-enqueues every still-unregistered valid `ek` whose broadcast timestamp is within
    ///    `queue_lifetime_seconds` rather than dropping orphaned keys silently.
    pub fn on_chain_reorg(
        &mut self,
        common_ancestor_height: u32,
        new_anchor_hash: [u8; 32],
        now_unix: u64,
    ) -> ReorgRecoveryOutcome {
        let orphaned = self
            .tracker
            .extract_orphaned_batches(common_ancestor_height, new_anchor_hash);
        let mut outcome = ReorgRecoveryOutcome {
            orphaned_batches_count: orphaned.len() as u32,
            note_refresh_required: true,
            ..Default::default()
        };

        let lifetime = u64::from(self.config.queue_lifetime_seconds);
        for batch in orphaned {
            let expired = now_unix.saturating_sub(batch.broadcast_at_unix) > lifetime;
            for (ek, digest) in batch.keys {
                if self.duplicate_checker.is_known_digest(&digest)
                    || self.queue.iter().any(|q| q.digest == digest)
                {
                    outcome.already_registered_skipped += 1;
                    continue;
                }
                if expired {
                    outcome.expired_keys_dropped += 1;
                    continue;
                }
                if self.queue.len() as u32 >= self.config.queue_entries_max {
                    outcome.queue_full_dropped += 1;
                    continue;
                }
                self.queue.push_back(QueuedKey {
                    ek,
                    digest,
                    queued_at_unix: batch.broadcast_at_unix,
                });
                outcome.reenqueued_keys_count += 1;
            }
        }

        if outcome.orphaned_batches_count > 0 {
            tracing::warn!(
                common_ancestor_height,
                orphaned_batches = outcome.orphaned_batches_count,
                reenqueued_keys = outcome.reenqueued_keys_count,
                expired_keys = outcome.expired_keys_dropped,
                "Benefactor relay recovered orphaned batches after chain reorg; funding note refresh required"
            );
        }

        outcome
    }

    /// Marks the relay's shielded funding notes and witnesses as refreshed at the winning
    /// canonical anchor `(anchor_height, anchor_hash)`, clearing `needs_refresh` and
    /// advancing `generation`.
    pub fn mark_funding_notes_refreshed(&mut self, anchor_height: u32, anchor_hash: [u8; 32]) {
        self.tracker
            .mark_funding_notes_refreshed(anchor_height, anchor_hash);
    }

    fn is_known_or_inflight(&self, digest: &KeyDigest) -> bool {
        self.queue.iter().any(|q| q.digest == *digest)
            || self.tracker.contains_digest(digest)
            || self.duplicate_checker.is_known_digest(digest)
    }

    fn flush_with_threshold(
        &mut self,
        now_unix: u64,
        immediate_threshold: u32,
    ) -> Result<Option<RegistrationBundlePlan>, RelayError> {
        self.queue
            .retain(|item| !self.duplicate_checker.is_known_digest(&item.digest));

        let queued = self.queue.len() as u32;
        if queued == 0 {
            return Ok(None);
        }

        let batch_count = if queued >= immediate_threshold {
            queued.min(self.config.batch_entries_max)
        } else {
            let oldest_unix = self
                .queue
                .front()
                .expect("non-empty queue has front")
                .queued_at_unix;
            if now_unix.saturating_sub(oldest_unix) < u64::from(self.config.hold_seconds_max) {
                return Ok(None);
            }
            queued.min(self.config.batch_entries_max)
        };

        let required_fee_zat = zip317_registration_bundle_fee_zat(batch_count)?;
        self.check_fee_budget(now_unix, required_fee_zat)?;

        let mut batch_keys = Vec::with_capacity(batch_count as usize);
        for _ in 0..batch_count {
            let item = self
                .queue
                .pop_front()
                .expect("queue has at least batch_count items");
            batch_keys.push(item.ek);
        }

        let plan = plan_registration_bundle(&batch_keys, &self.config.genesis_hash, now_unix)?;
        self.record_fee(now_unix, plan.required_fee_zat());
        Ok(Some(plan))
    }

    fn check_fee_budget(&self, now_unix: u64, required_zat: u64) -> Result<(), RelayError> {
        let spent_zat = self.hourly_fee_spent_zat(now_unix);
        if spent_zat.saturating_add(required_zat) > self.config.hourly_fee_zat_max {
            return Err(RelayError::HourlyFeeCapExceeded {
                spent_zat,
                required_zat,
                cap_zat: self.config.hourly_fee_zat_max,
            });
        }
        Ok(())
    }

    fn record_fee(&mut self, now_unix: u64, fee_zat: u64) {
        let window = u64::from(HOUR_SECONDS);
        while let Some((ts, _)) = self.fee_ledger.front() {
            if now_unix.saturating_sub(*ts) >= window {
                self.fee_ledger.pop_front();
            } else {
                break;
            }
        }
        self.fee_ledger.push_back((now_unix, fee_zat));
    }

    fn check_and_record_client_quota(
        &mut self,
        client_id: ClientId,
        now_unix: u64,
    ) -> Result<(), RelayError> {
        let window = u64::from(HOUR_SECONDS);
        let limit = self.config.client_submissions_per_hour;
        let timestamps = self.client_submissions.entry(client_id).or_default();
        timestamps.retain(|ts| now_unix.saturating_sub(*ts) < window);
        if timestamps.len() as u32 >= limit {
            let oldest = timestamps[0];
            let retry_after_seconds = window.saturating_sub(now_unix.saturating_sub(oldest));
            return Err(RelayError::ClientQuotaExceeded {
                limit_per_hour: limit,
                retry_after_seconds,
            });
        }
        timestamps.push(now_unix);
        Ok(())
    }
}
