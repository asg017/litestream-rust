//! FFI helpers for working with raw `*mut sqlite3` connections.
//!
//! Requires the `ffi` feature and linking against SQLite (e.g. via `libsqlite3-sys`).

use std::ffi::{c_char, CStr};
use std::path::Path;

use crate::error::Error;
use crate::SyncResult;

/// Opaque SQLite database handle.
#[repr(C)]
pub struct sqlite3 {
    _private: [u8; 0],
}

extern "C" {
    fn sqlite3_db_filename(db: *mut sqlite3, z_db_name: *const c_char) -> *const c_char;
}

/// Restore a database from a replica URL, given an open SQLite connection.
///
/// Extracts the database file path from the connection and delegates to
/// [`crate::restore`].
///
/// # Safety
/// `db` must be a valid, open SQLite database pointer.
pub unsafe fn restore_conn(url: &str, db: *mut sqlite3) -> crate::Result<()> {
    let path = unsafe { db_filename(db)? };
    crate::restore(url, path)
}

/// Sync a database to a replica URL, given an open SQLite connection.
///
/// Extracts the database file path from the connection and delegates to
/// [`crate::sync`].
///
/// # Safety
/// `db` must be a valid, open SQLite database pointer.
pub unsafe fn sync_conn(url: &str, db: *mut sqlite3) -> crate::Result<Option<SyncResult>> {
    let path = unsafe { db_filename(db)? };
    crate::sync(url, path)
}

/// Extract the main database filename from an open SQLite connection.
///
/// # Safety
/// `db` must be a valid, open SQLite database pointer.
unsafe fn db_filename(db: *mut sqlite3) -> crate::Result<&'static Path> {
    // SAFETY: Caller guarantees `db` is valid. "main\0" is a valid C string.
    let filename_ptr = unsafe { sqlite3_db_filename(db, c"main".as_ptr()) };
    if filename_ptr.is_null() {
        return Err(Error::InvalidUrl(
            "sqlite3_db_filename returned null".to_string(),
        ));
    }
    // SAFETY: SQLite returns a valid, null-terminated C string that lives as
    // long as the database connection.
    let cstr = unsafe { CStr::from_ptr(filename_ptr) };
    let s = cstr
        .to_str()
        .map_err(|e| Error::InvalidUrl(format!("non-UTF-8 db filename: {e}")))?;
    Ok(Path::new(s))
}
