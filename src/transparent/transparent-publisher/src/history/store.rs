//! History uses the common Transparent publisher object store.
#[cfg(all(test, feature = "fixtures", feature = "qualification-tests"))]
pub(crate) use crate::storage::INTERRUPT_INSTALL;
pub use crate::storage::{adopt_runtimes, adopt_segments, collect, Adopted, Collected};
