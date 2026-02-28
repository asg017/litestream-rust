//! Core litestream library: DB monitoring, replication, compaction, and restore.
//!
//! This is the main library crate that CLI tools and embedded applications use.
//! It manages SQLite database monitoring, WAL interception, LTX generation,
//! and replication to storage backends.

pub mod compactor;
pub mod config;
pub mod db;
pub mod monitor;
pub mod pos;
pub mod replica;
pub mod store;
pub mod sync;

pub use compactor::Compactor;
pub use config::{parse_duration, Config};
pub use db::DB;
pub use monitor::Monitor;
pub use pos::Pos;
pub use replica::Replica;
pub use store::Store;
