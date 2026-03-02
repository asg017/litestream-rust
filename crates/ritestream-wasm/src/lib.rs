//! WASM VFS for ritestream browser-based read replicas.
//!
//! Compiles to a static library that gets linked into the official SQLite WASM
//! build. Provides a read-only SQLite VFS backed by an in-memory page cache
//! that JS populates by fetching LTX files from object storage.
//!
//! # Architecture
//!
//! ```text
//! JS: fetch LTX ──► ritestream_apply_ltx() ──► PageCache
//!                                                   │
//! SQLite WASM ──► WasmVfs::open() ──► WasmHandle ──►│
//!                                     read_exact_at()
//! ```

mod ffi;
mod page_cache;
mod registry;
mod vfs;
mod wal_index;

pub use page_cache::PageCache;
pub use registry::{DbRegistry, DbState};
pub use vfs::{WasmHandle, WasmVfs};
pub use wal_index::InMemoryWalIndex;
