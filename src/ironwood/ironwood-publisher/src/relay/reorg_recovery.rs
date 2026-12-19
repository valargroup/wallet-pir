//! P5 reorganization recovery and shielded funding-note refresh tracking for
//! broadcast `ZKR1` registration batches.

use ironwood_shared::{EncapsulationKey, KeyDigest, FINALITY_DEPTH_BLOCKS};

use super::batch_planner::RegistrationBundlePlan;
use super::config::ChainDuplicateChecker;

/// Shielded funding note / witness state tracked by the relay for P5 reorg recovery.
#[derive(Copy, Clone, Eq, PartialEq, Debug, Default)]
pub struct FundingNoteState {
    /// Canonical chain height the relay's shielded funding note witnesses are anchored to.
    pub anchor_height: u32,
    /// Protocol-order 32-byte block hash of `anchor_height`.
    pub anchor_hash: [u8; 32],
    /// Monotonic refresh generation incremented each time funding notes are refreshed.
    pub generation: u64,
    /// `true` after a chain reorganization until funding notes/witnesses are refreshed
    /// from the winning canonical chain (P5).
    pub needs_refresh: bool,
}

/// Confirmation status of a broadcast `ZKR1` registration batch tracked for P5 reorg recovery.
#[derive(Copy, Clone, Eq, PartialEq, Debug)]
pub enum BroadcastBatchStatus {
    /// Broadcast to mempool; not yet observed in a canonical block.
    PendingMempool,
    /// Observed in a canonical block at `height`, still within `FINALITY_DEPTH_BLOCKS`.
    Confirmed {
        /// Canonical height at which the batch transaction confirmed.
        height: u32,
        /// Protocol-order block hash of the confirming block.
        block_hash: [u8; 32],
    },
    /// Deeply confirmed (`height + FINALITY_DEPTH_BLOCKS <= tip`); immutable and prunable.
    Finalized,
}

/// A broadcast `ZKR1` batch tracked against the canonical chain until finality (P5).
#[derive(Clone, Eq, PartialEq, Debug)]
pub struct TrackedBroadcastBatch {
    /// Monotonic relay-local batch identifier.
    pub batch_id: u64,
    /// 32-byte broadcast transaction ID.
    pub txid: [u8; 32],
    /// Keys and digests carried in this batch for re-enqueue recovery if orphaned.
    pub keys: Vec<(EncapsulationKey, KeyDigest)>,
    /// Unix timestamp at which this batch was broadcast.
    pub broadcast_at_unix: u64,
    /// Current canonical confirmation status of this batch.
    pub status: BroadcastBatchStatus,
}

/// Outcome of executing P5 reorganization recovery on [`crate::relay::BenefactorRelay`].
#[derive(Copy, Clone, Eq, PartialEq, Debug, Default)]
pub struct ReorgRecoveryOutcome {
    /// Number of broadcast or pending batches invalidated by the chain reorg.
    pub orphaned_batches_count: u32,
    /// Number of still-unregistered keys re-enqueued for re-broadcast.
    pub reenqueued_keys_count: u32,
    /// Number of keys from orphaned batches already registered on the winning chain or queued.
    pub already_registered_skipped: u32,
    /// Number of keys dropped because they exceeded `queue_lifetime_seconds`.
    pub expired_keys_dropped: u32,
    /// Number of keys dropped because the pending queue reached `queue_entries_max`.
    pub queue_full_dropped: u32,
    /// `true` indicating the relay MUST refresh its shielded funding notes/witnesses (P5).
    pub note_refresh_required: bool,
}

/// Internal tracker managing in-flight/unfinalized broadcast batches and funding-note state.
pub(super) struct BatchTracker {
    next_batch_id: u64,
    batches: Vec<TrackedBroadcastBatch>,
    funding_notes: FundingNoteState,
}

impl BatchTracker {
    pub(super) fn new() -> Self {
        Self {
            next_batch_id: 1,
            batches: Vec::new(),
            funding_notes: FundingNoteState::default(),
        }
    }

    #[inline]
    pub(super) fn batches(&self) -> &[TrackedBroadcastBatch] {
        &self.batches
    }

    #[inline]
    pub(super) fn funding_note_state(&self) -> FundingNoteState {
        self.funding_notes
    }

    pub(super) fn contains_digest(&self, digest: &KeyDigest) -> bool {
        self.batches
            .iter()
            .any(|b| b.keys.iter().any(|(_, d)| d == digest))
    }

    pub(super) fn record_broadcast(
        &mut self,
        plan: &RegistrationBundlePlan,
        txid: [u8; 32],
        now_unix: u64,
    ) -> u64 {
        let batch_id = self.next_batch_id;
        self.next_batch_id += 1;
        let keys = plan
            .keys()
            .iter()
            .cloned()
            .zip(plan.digests().iter().copied())
            .collect();
        self.batches.push(TrackedBroadcastBatch {
            batch_id,
            txid,
            keys,
            broadcast_at_unix: now_unix,
            status: BroadcastBatchStatus::PendingMempool,
        });
        batch_id
    }

    pub(super) fn on_block_confirmed<D: ChainDuplicateChecker>(
        &mut self,
        height: u32,
        block_hash: [u8; 32],
        confirmed_txids: &[[u8; 32]],
        confirmed_digests: &[KeyDigest],
        duplicate_checker: &D,
    ) {
        for batch in &mut self.batches {
            if matches!(batch.status, BroadcastBatchStatus::PendingMempool) {
                let tx_confirmed = confirmed_txids.contains(&batch.txid);
                let all_keys_confirmed = !batch.keys.is_empty()
                    && batch.keys.iter().all(|(_, d)| {
                        confirmed_digests.contains(d) || duplicate_checker.is_known_digest(d)
                    });
                if tx_confirmed || all_keys_confirmed {
                    batch.status = BroadcastBatchStatus::Confirmed { height, block_hash };
                }
            }
            if let BroadcastBatchStatus::Confirmed {
                height: conf_height,
                ..
            } = batch.status
            {
                if u64::from(conf_height) + u64::from(FINALITY_DEPTH_BLOCKS) <= u64::from(height) {
                    batch.status = BroadcastBatchStatus::Finalized;
                }
            }
        }
        self.batches
            .retain(|b| !matches!(b.status, BroadcastBatchStatus::Finalized));
    }

    /// Marks funding notes as needing refresh and drains all batches invalidated by rewinding
    /// the canonical chain to `common_ancestor_height`.
    pub(super) fn extract_orphaned_batches(
        &mut self,
        common_ancestor_height: u32,
        new_anchor_hash: [u8; 32],
    ) -> Vec<TrackedBroadcastBatch> {
        self.funding_notes.needs_refresh = true;
        self.funding_notes.anchor_height = common_ancestor_height;
        self.funding_notes.anchor_hash = new_anchor_hash;

        let mut surviving = Vec::with_capacity(self.batches.len());
        let mut orphaned = Vec::new();
        for batch in self.batches.drain(..) {
            match batch.status {
                BroadcastBatchStatus::Confirmed { height, .. }
                    if height > common_ancestor_height =>
                {
                    orphaned.push(batch);
                }
                BroadcastBatchStatus::PendingMempool => {
                    orphaned.push(batch);
                }
                _ => surviving.push(batch),
            }
        }
        self.batches = surviving;
        orphaned
    }

    pub(super) fn mark_funding_notes_refreshed(
        &mut self,
        anchor_height: u32,
        anchor_hash: [u8; 32],
    ) {
        self.funding_notes.anchor_height = anchor_height;
        self.funding_notes.anchor_hash = anchor_hash;
        self.funding_notes.generation = self.funding_notes.generation.saturating_add(1);
        self.funding_notes.needs_refresh = false;
    }
}
