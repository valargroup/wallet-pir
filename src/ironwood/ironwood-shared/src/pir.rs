//! Native P8 `reinspiring` PIR adapter (`4,096 × 8,192 B` = 32 MiB raw table, gated behind
//! `feature = "native-reinspiring"`), fast deterministic mock backend for feature-off unit
//! tests, bounded zero-steady-state-allocation scan scratch pool, and runtime-selectable engine.

mod backend;
mod engine;
mod mock;
#[cfg(feature = "native-reinspiring")]
mod native_p8;
mod scratch_pool;

pub use backend::{PirBackend, PirDomain, PreparedPirTable};
pub use engine::{IronwoodClientSecret, IronwoodPirEngine, IronwoodTableData};
pub use mock::{MockClientSecret, MockPirBackend, MockTableData};
#[cfg(feature = "native-reinspiring")]
pub use native_p8::{NativeP8Backend, NativeP8TableData};
pub use scratch_pool::{QueryScratchGuard, QueryScratchPool};
