//! Fixed `1,001`-slot finality ring buffer preserving the inclusive common
//! ancestor `h_common` across maximum-depth `1,000`-block reorganizations.

use ironwood_shared::BLOCK_STATE_RING_SLOTS_COUNT;

/// Snapshot of canonical PKI registry state recorded at the end of block `height`.
#[derive(Copy, Clone, Eq, PartialEq, Debug)]
pub struct BlockState {
    /// Canonical block height.
    pub height: u32,
    /// Protocol-order 32-byte block hash at `height`.
    pub block_hash: [u8; 32],
    /// Cumulative unique entries registered through `height`.
    pub total_entries_count: u64,
    /// Sequential SHA-256 `running_hash` through `height`.
    pub running_hash: [u8; 32],
}

/// Fixed `1,001`-slot finality ring buffer indexed by `height % 1,001`.
///
/// Retaining `FINALITY_DEPTH_BLOCKS + 1` slots guarantees that a maximum-depth
/// `1,000`-block reorg preserves the common ancestor slot `h_common` inclusively.
#[derive(Clone, Debug)]
pub struct FinalityRing {
    slots: Vec<Option<BlockState>>,
}

impl FinalityRing {
    /// Allocates an empty `1,001`-slot finality ring buffer.
    pub fn new() -> Self {
        Self {
            slots: vec![None; BLOCK_STATE_RING_SLOTS_COUNT as usize],
        }
    }

    /// Computes the deterministic ring slot index `height % 1,001`.
    #[inline]
    pub fn slot_index(height: u32) -> usize {
        (height % BLOCK_STATE_RING_SLOTS_COUNT) as usize
    }

    /// Records `state` at `state.height % 1,001`, overwriting any evicted ancestor
    /// strictly older than `FINALITY_DEPTH_BLOCKS`.
    pub fn record(&mut self, state: BlockState) {
        let idx = Self::slot_index(state.height);
        self.slots[idx] = Some(state);
    }

    /// Returns the recorded [`BlockState`] for `height` iff the slot matches `height` exactly.
    pub fn get(&self, height: u32) -> Option<BlockState> {
        let idx = Self::slot_index(height);
        self.slots[idx].filter(|state| state.height == height)
    }

    /// Invalidates all ring slots strictly above `common_ancestor_height` up to
    /// `previous_tip_height`, preserving `common_ancestor_height` inclusively,
    /// and returns the number of cleared slots.
    pub fn invalidate_above(
        &mut self,
        common_ancestor_height: u32,
        previous_tip_height: u32,
    ) -> u32 {
        let mut invalidated = 0u32;
        for height in (common_ancestor_height.saturating_add(1))..=previous_tip_height {
            let idx = Self::slot_index(height);
            if self.slots[idx].is_some_and(|s| s.height == height) {
                self.slots[idx] = None;
                invalidated += 1;
            }
        }
        invalidated
    }
}

impl Default for FinalityRing {
    fn default() -> Self {
        Self::new()
    }
}
