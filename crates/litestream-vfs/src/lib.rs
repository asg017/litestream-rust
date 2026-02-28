//! SQLite VFS extension for litestream read replicas.
//!
//! Provides on-demand page fetching from remote LTX files via a custom
//! SQLite VFS. Adapted from the existing `litevfs/` crate.
//!
//! TODO: Implement after litestream-storage is complete.
//! See litevfs/crates/litevfs/src/ for reference implementation.
