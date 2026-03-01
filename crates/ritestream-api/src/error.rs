//! Error types for the ritestream API crate.

use std::path::PathBuf;

/// Errors from ritestream API operations.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("core error: {0}")]
    Core(#[from] ritestream_core::db::Error),

    #[error("storage error: {0}")]
    Storage(#[from] ritestream_storage::Error),

    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    #[error("invalid replica URL: {0}")]
    InvalidUrl(String),

    #[error("database not found: {0}")]
    DbNotFound(PathBuf),

    #[error("runtime error: {0}")]
    Runtime(String),
}

pub type Result<T> = std::result::Result<T, Error>;
