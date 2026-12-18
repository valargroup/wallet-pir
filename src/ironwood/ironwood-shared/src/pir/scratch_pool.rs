//! Pre-allocated bounded concurrency and `u64` scan scratch pool (`1..=16` slots) with
//! non-blocking `TooManyRequests` (`HTTP 429`) backpressure and RAII zero-on-drop reclamation.

use std::sync::{Arc, Mutex};

use crate::error::PirError;
use crate::protocol::{QUERY_CONCURRENCY_MAX, ROW_BYTES};

/// Pre-allocated bounded concurrency and `u64` scan scratch pool (`1..=16` slots).
///
/// Avoids steady-state heap allocation for the hot `8,192 × u64` (64 KiB) scan accumulation
/// buffer and enforces [`QUERY_CONCURRENCY_MAX`] with non-blocking [`PirError::TooManyRequests`].
pub struct QueryScratchPool {
    concurrency_max: u32,
    buffers: Arc<Mutex<Vec<Box<[u64]>>>>,
}

impl QueryScratchPool {
    /// Allocates `concurrency_max` scan scratch buffers (`8,192 × u64` each) up front.
    ///
    /// Fails closed with [`PirError::InvalidConfig`] when `concurrency_max == 0` or exceeds
    /// [`QUERY_CONCURRENCY_MAX`].
    pub fn new(concurrency_max: u32) -> Result<Self, PirError> {
        if concurrency_max == 0 || concurrency_max > QUERY_CONCURRENCY_MAX {
            return Err(PirError::InvalidConfig {
                reason: "concurrency_max must be within 1..=QUERY_CONCURRENCY_MAX",
            });
        }
        let count = concurrency_max as usize;
        let words = ROW_BYTES as usize;
        let mut buffers = Vec::with_capacity(count);
        for _ in 0..count {
            buffers.push(vec![0u64; words].into_boxed_slice());
        }
        Ok(Self {
            concurrency_max,
            buffers: Arc::new(Mutex::new(buffers)),
        })
    }

    /// Returns the configured maximum number of concurrent in-flight PIR evaluations.
    #[inline]
    pub const fn concurrency_max(&self) -> u32 {
        self.concurrency_max
    }

    /// Attempts to acquire one pre-allocated scan scratch buffer without blocking;
    /// returns [`PirError::TooManyRequests`] when all slots are busy.
    pub fn try_acquire(&self) -> Result<QueryScratchGuard, PirError> {
        let mut stack = self
            .buffers
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let buffer = stack.pop().ok_or(PirError::TooManyRequests)?;
        Ok(QueryScratchGuard {
            buffer: Some(buffer),
            buffers: Arc::clone(&self.buffers),
        })
    }
}

/// RAII guard owning one pre-allocated `ROW_BYTES`-word scan scratch buffer.
///
/// Zero-fills and returns its buffer to the parent [`QueryScratchPool`] on drop.
pub struct QueryScratchGuard {
    buffer: Option<Box<[u64]>>,
    buffers: Arc<Mutex<Vec<Box<[u64]>>>>,
}

impl QueryScratchGuard {
    /// Returns mutable access to the pre-allocated `8,192`-word scan scratch buffer.
    #[inline]
    pub fn as_mut_slice(&mut self) -> &mut [u64] {
        self.buffer.as_deref_mut().expect("buffer held until Drop")
    }
}

impl Drop for QueryScratchGuard {
    fn drop(&mut self) {
        if let Some(mut buffer) = self.buffer.take() {
            buffer.fill(0u64);
            let mut stack = self
                .buffers
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            stack.push(buffer);
        }
    }
}
