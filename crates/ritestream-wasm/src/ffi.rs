//! Exported C functions for JS interop and SQLite WASM initialization.
//!
//! These functions are called from JavaScript via `Module._ritestream_*()`.
//! `sqlite3_wasm_extra_init` is called by SQLite during `sqlite3_initialize()`.

use std::ffi::CStr;
use std::os::raw::{c_char, c_int, c_uint};
use std::sync::Mutex;

use crate::registry::DbRegistry;
#[cfg(target_os = "emscripten")]
use crate::vfs::WasmVfs;

/// Last error message stored as a CString for FFI.
static LAST_ERROR_CSTR: Mutex<Option<std::ffi::CString>> = Mutex::new(None);

/// Called by SQLite during `sqlite3_initialize()` when statically linked
/// into the WASM build via `sqlite3_wasm_extra_init.c=...`.
///
/// Registers the "litestream" VFS. JS must call `ritestream_create()`
/// before opening a database with this VFS.
///
/// # Safety
/// Called by SQLite's initialization machinery.
#[no_mangle]
#[cfg(target_os = "emscripten")]
pub unsafe extern "C" fn sqlite3_wasm_extra_init(_unused: *const c_char) -> c_int {
    match sqlite_vfs::LinkedExtension::build().register("litestream", WasmVfs, false) {
        Ok(_) => sqlite_vfs::ffi::SQLITE_OK,
        Err(_) => sqlite_vfs::ffi::SQLITE_ERROR,
    }
}

/// Create a new database entry in the global registry.
///
/// `name`: null-terminated C string, the database filename.
/// `max_pages`: maximum pages to cache (0 = unlimited).
///
/// Returns 0 on success, non-zero on error (call `ritestream_error_msg`).
///
/// # Safety
/// `name` must be a valid pointer to a null-terminated C string.
#[no_mangle]
pub unsafe extern "C" fn ritestream_create(name: *const c_char, max_pages: c_uint) -> c_int {
    // SAFETY: Caller guarantees `name` is a valid null-terminated C string.
    let name = unsafe { CStr::from_ptr(name) };
    let name = match name.to_str() {
        Ok(s) => s,
        Err(_) => {
            DbRegistry::set_error("invalid UTF-8 in database name".to_string());
            return 1;
        }
    };

    if DbRegistry::create(name, max_pages as usize) {
        0
    } else {
        1
    }
}

/// Apply an LTX file to a registered database.
///
/// Parses the LTX data and populates the page cache with the contained pages.
///
/// `name`: null-terminated C string, the database filename.
/// `data`: pointer to LTX file bytes in WASM linear memory.
/// `len`: length of the LTX data in bytes.
///
/// Returns 0 on success, non-zero on error.
///
/// # Safety
/// - `name` must be a valid pointer to a null-terminated C string.
/// - `data` must point to at least `len` bytes of valid memory.
#[no_mangle]
pub unsafe extern "C" fn ritestream_apply_ltx(
    name: *const c_char,
    data: *const u8,
    len: c_uint,
) -> c_int {
    // SAFETY: Caller guarantees `name` is a valid null-terminated C string.
    let name = unsafe { CStr::from_ptr(name) };
    let name = match name.to_str() {
        Ok(s) => s,
        Err(_) => {
            DbRegistry::set_error("invalid UTF-8 in database name".to_string());
            return 1;
        }
    };

    // SAFETY: Caller guarantees `data` points to `len` bytes of valid memory.
    let bytes = unsafe { std::slice::from_raw_parts(data, len as usize) };

    match DbRegistry::apply_ltx(name, bytes) {
        Ok(()) => 0,
        Err(msg) => {
            DbRegistry::set_error(msg);
            1
        }
    }
}

/// Destroy a database entry, freeing its page cache.
///
/// Returns 0 on success, non-zero if database not found.
///
/// # Safety
/// `name` must be a valid pointer to a null-terminated C string.
#[no_mangle]
pub unsafe extern "C" fn ritestream_destroy(name: *const c_char) -> c_int {
    // SAFETY: Caller guarantees `name` is a valid null-terminated C string.
    let name = unsafe { CStr::from_ptr(name) };
    let name = match name.to_str() {
        Ok(s) => s,
        Err(_) => return 1,
    };

    if DbRegistry::destroy(name) {
        0
    } else {
        1
    }
}

/// Get the last error message.
///
/// Returns a pointer to a null-terminated C string in WASM memory.
/// The pointer is valid until the next call to any `ritestream_*` function.
/// Returns null if no error.
#[no_mangle]
pub extern "C" fn ritestream_error_msg() -> *const c_char {
    let msg = DbRegistry::take_error();
    let mut guard = LAST_ERROR_CSTR.lock().unwrap();
    match msg {
        Some(msg) => {
            let cs = std::ffi::CString::new(msg).unwrap_or_default();
            let ptr = cs.as_ptr();
            *guard = Some(cs);
            ptr
        }
        None => std::ptr::null(),
    }
}

/// Get info about a registered database.
///
/// Returns page_size, db_size (pages), and max_txid via out-parameters.
/// TXID is split into low and high 32-bit words for WASM compatibility.
///
/// Returns 0 on success, non-zero if database not found.
///
/// # Safety
/// All out-parameters must be valid, non-null, aligned pointers.
#[no_mangle]
pub unsafe extern "C" fn ritestream_info(
    name: *const c_char,
    out_page_size: *mut c_uint,
    out_db_size: *mut c_uint,
    out_max_txid_lo: *mut c_uint,
    out_max_txid_hi: *mut c_uint,
) -> c_int {
    // SAFETY: Caller guarantees `name` is a valid null-terminated C string.
    let name = unsafe { CStr::from_ptr(name) };
    let name = match name.to_str() {
        Ok(s) => s,
        Err(_) => return 1,
    };

    match DbRegistry::info(name) {
        Some((ps, ds, txid)) => {
            // SAFETY: Caller guarantees all out-parameters are valid pointers.
            unsafe {
                *out_page_size = ps;
                *out_db_size = ds;
                *out_max_txid_lo = txid as u32;
                *out_max_txid_hi = (txid >> 32) as u32;
            }
            0
        }
        None => 1,
    }
}
