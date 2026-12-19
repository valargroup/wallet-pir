//! Structured `thiserror` error types for the Ironwood publisher engines,
//! atomic publication store, benefactor relay, and chain follower adapter.
//!
//! Each subsystem owns its own distinct error enum in a private child module so
//! callers and operators can diagnose failures without inspecting internals.

mod discovery;
mod registry;
mod relay;
mod store;

pub use discovery::DiscoveryError;
pub use registry::RegistryError;
pub use relay::RelayError;
pub use store::{PublisherError, StoreError};
