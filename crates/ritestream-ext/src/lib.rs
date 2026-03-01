//! Loadable SQLite extension that registers the litestream VFS.
//!
//! Load from the sqlite3 CLI:
//! ```text
//! LITESTREAM_REPLICA_URL=s3://bucket/prefix sqlite3
//! sqlite> .load ./target/release/libritestream_ext
//! sqlite> .open file:db?vfs=litestream
//! sqlite> SELECT * FROM my_table;
//! ```

use std::ffi::CString;
use std::path::PathBuf;
use std::ptr;
use std::sync::Arc;

use ritestream_storage::ReplicaClient;
use ritestream_vfs::{LitestreamVfs, ReplicaVfs, VfsConfig};
use sqlite_vfs::ffi;
use tokio_util::sync::CancellationToken;

/// Build a [`ReplicaClient`] from a URL string.
///
/// Supports `s3://bucket/prefix`, `file:///path`, and bare local paths.
/// AWS credentials are read from standard environment variables.
fn client_from_url(url: &str) -> Result<Arc<dyn ReplicaClient>, Box<dyn std::error::Error>> {
    let (store, prefix, backend_type) = if let Some(path) = url.strip_prefix("file://") {
        let path = PathBuf::from(path);
        let parent = path.parent().unwrap_or(&path).to_string_lossy().to_string();
        let store: Arc<dyn object_store::ObjectStore> = Arc::new(
            object_store::local::LocalFileSystem::new_with_prefix(&parent)?,
        );
        let prefix = path
            .file_name()
            .map(|f| f.to_string_lossy().to_string())
            .unwrap_or_default();
        (store, prefix, "file")
    } else if url.starts_with("s3://") {
        let parsed = url::Url::parse(url)?;
        let bucket = parsed
            .host_str()
            .ok_or("S3 URL missing bucket name")?
            .to_string();
        let prefix = parsed.path().trim_start_matches('/').to_string();

        let mut builder = object_store::aws::AmazonS3Builder::from_env().with_bucket_name(&bucket);

        // AWS SDK convention: AWS_ENDPOINT_URL_S3 overrides the S3-specific endpoint.
        // object_store only checks AWS_ENDPOINT_URL, so bridge the gap here.
        if let Ok(endpoint) = std::env::var("AWS_ENDPOINT_URL_S3") {
            builder = builder
                .with_endpoint(&endpoint)
                .with_virtual_hosted_style_request(false);
        }

        let store: Arc<dyn object_store::ObjectStore> = Arc::new(builder.build()?);
        (store, prefix, "s3")
    } else {
        // Treat as bare local path
        let path = PathBuf::from(url);
        let parent = path.parent().unwrap_or(&path).to_string_lossy().to_string();
        let store: Arc<dyn object_store::ObjectStore> = Arc::new(
            object_store::local::LocalFileSystem::new_with_prefix(&parent)?,
        );
        let prefix = path
            .file_name()
            .map(|f| f.to_string_lossy().to_string())
            .unwrap_or_default();
        (store, prefix, "file")
    };

    Ok(Arc::new(ritestream_storage::ObjectStoreBackend::new(
        store,
        object_store::path::Path::from(prefix),
        backend_type,
    )))
}

/// Write an error message into the `pzErrMsg` out-parameter that SQLite provides.
///
/// # Safety
/// `pzErrMsg` and `pApi` must be valid pointers provided by SQLite.
unsafe fn set_err_msg(
    pz_err_msg: *mut *mut std::ffi::c_char,
    p_api: *mut ffi::sqlite3_api_routines,
    msg: &str,
) {
    if pz_err_msg.is_null() {
        return;
    }
    let Ok(c_msg) = CString::new(msg) else {
        return;
    };
    let bytes = c_msg.to_bytes_with_nul();
    let buf = (*p_api).malloc64.unwrap()(bytes.len() as u64) as *mut std::ffi::c_char;
    if !buf.is_null() {
        ptr::copy_nonoverlapping(bytes.as_ptr() as *const std::ffi::c_char, buf, bytes.len());
        *pz_err_msg = buf;
    }
}

/// Entry point called by SQLite when loading the extension via `.load`.
///
/// # Safety
/// Called by the SQLite extension loading machinery with valid pointers.
#[no_mangle]
#[allow(non_snake_case)]
pub unsafe extern "C" fn sqlite3_litestream_ext_init(
    _db: *mut ffi::sqlite3,
    pzErrMsg: *mut *mut std::ffi::c_char,
    pApi: *mut ffi::sqlite3_api_routines,
) -> std::ffi::c_int {
    match init_inner(pApi) {
        Ok(()) => ffi::SQLITE_OK_LOAD_PERMANENTLY,
        Err(e) => {
            set_err_msg(pzErrMsg, pApi, &e.to_string());
            ffi::SQLITE_ERROR
        }
    }
}

/// Inner init logic, returning a `Result` so we can use `?` for error handling.
///
/// # Safety
/// `p_api` must be a valid pointer provided by SQLite.
unsafe fn init_inner(
    p_api: *mut ffi::sqlite3_api_routines,
) -> Result<(), Box<dyn std::error::Error>> {
    let url = std::env::var("LITESTREAM_REPLICA_URL")
        .map_err(|_| "LITESTREAM_REPLICA_URL env var not set")?;

    let client = client_from_url(&url)?;

    // Build a multi-threaded Tokio runtime. Safe because SQLite calls VFS methods
    // from non-Tokio threads, so block_on will not conflict with an existing runtime.
    let runtime = tokio::runtime::Runtime::new()?;

    let vfs = Arc::new(ReplicaVfs::new(client, VfsConfig::default()));

    // Hydrate: download all LTX files and populate the page cache.
    runtime.block_on(vfs.hydrate())?;

    // Start background poller for live updates.
    let poller_vfs = vfs.clone();
    let cancel = CancellationToken::new();
    runtime.spawn(async move {
        poller_vfs.start_poller(cancel).await;
    });

    let ritestream_vfs = LitestreamVfs::new(vfs, runtime.handle().clone());

    // Register the VFS with SQLite (not as default).
    sqlite_vfs::DynamicExtension::build(p_api)
        .register("litestream", ritestream_vfs, false)
        .map_err(|e| format!("failed to register VFS: {e:?}"))?;

    // Leak the runtime so the VFS and poller live for the process lifetime.
    // SQLITE_OK_LOAD_PERMANENTLY tells SQLite never to unload the extension.
    std::mem::forget(runtime);

    Ok(())
}
