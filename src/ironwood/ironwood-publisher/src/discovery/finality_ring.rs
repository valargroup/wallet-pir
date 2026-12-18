//! Fixed `1,001`-slot finality ring buffer for Payment Discovery rollback.

use ironwood_shared::BLOCK_STATE_RING_SLOTS_COUNT;

/// Per-block discovery checkpoint stored in the 1,001-slot finality ring.
#[derive(Clone, Copy, Eq, PartialEq, Debug)]
pub(super) struct DiscoveryBlockState {
    pub(super) occupied: bool,
    pub(super) height: u32,
    pub(super) block_hash: [u8; 32],
    pub(super) epoch_id: Option<u32>,
    pub(super) epoch_closed_after_block: bool,
    pub(super) total_entries_count: u32,
    pub(super) total_overflow_count: u64,
    pub(super) running_hash: [u8; 32],
}

impl DiscoveryBlockState {
    pub(super) const EMPTY: Self = Self {
        occupied: false,
        height: 0,
        block_hash: [0u8; 32],
        epoch_id: None,
        epoch_closed_after_block: false,
        total_entries_count: 0,
        total_overflow_count: 0,
        running_hash: [0u8; 32],
    };
}

/// Fixed `1,001`-slot finality ring preserving `h_common` inclusively across
/// `1,000`-block Payment Discovery reorganizations.
pub(super) struct DiscoveryFinalityRing {
    slots: Vec<DiscoveryBlockState>,
}

impl DiscoveryFinalityRing {
    pub(super) fn new() -> Self {
        Self {
            slots: vec![DiscoveryBlockState::EMPTY; BLOCK_STATE_RING_SLOTS_COUNT as usize],
        }
    }

    #[inline]
    fn slot_index(height: u32) -> usize {
        (height % BLOCK_STATE_RING_SLOTS_COUNT) as usize
    }

    pub(super) fn record(&mut self, state: DiscoveryBlockState) {
        let idx = Self::slot_index(state.height);
        self.slots[idx] = state;
    }

    pub(super) fn get(&self, height: u32) -> Option<DiscoveryBlockState> {
        let slot = self.slots[Self::slot_index(height)];
        (slot.occupied && slot.height == height).then_some(slot)
    }

    pub(super) fn invalidate_above(&mut self, common_ancestor_height: u32, tip_height: u32) {
        for height in ((common_ancestor_height + 1)..=tip_height).rev() {
            let idx = Self::slot_index(height);
            self.slots[idx] = DiscoveryBlockState::EMPTY;
        }
    }
}
