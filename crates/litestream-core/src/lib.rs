//! Core litestream library: DB monitoring, replication, compaction, and restore.
//!
//! This is the main library crate that CLI tools and embedded applications use.
//! It manages SQLite database monitoring, WAL interception, LTX generation,
//! and replication to storage backends.
//!
//! TODO: Implement after Phase 1 and Phase 2 crates are complete.

pub mod config;
pub mod pos;

pub use pos::Pos;
