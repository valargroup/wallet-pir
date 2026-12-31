//! Transparent packed-segment journals (format v5) and committed block views.
//! No node, ingestion or query-serving runtime is required to read a journal.
pub mod events;
pub mod format;
pub mod packed;
pub mod upgrade;
