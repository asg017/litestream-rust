//! Replica client construction from URL strings.
//!
//! Supports `s3://bucket/prefix`, `file:///path`, and bare local paths.

use std::path::PathBuf;
use std::sync::Arc;

use ritestream_storage::ReplicaClient;

use crate::error::Error;

/// Build a [`ReplicaClient`] from a URL string.
///
/// Supports:
/// - `s3://bucket/prefix` — S3-compatible storage (reads AWS env vars)
/// - `file:///path` — local filesystem
/// - bare path — treated as local filesystem
pub fn client_from_url(url: &str) -> crate::Result<Arc<dyn ReplicaClient>> {
    let (store, prefix, backend_type) = if let Some(path) = url.strip_prefix("file://") {
        let path = PathBuf::from(path);
        let parent = path.parent().unwrap_or(&path).to_string_lossy().to_string();
        let store: Arc<dyn object_store::ObjectStore> = Arc::new(
            object_store::local::LocalFileSystem::new_with_prefix(&parent)
                .map_err(|e| Error::InvalidUrl(e.to_string()))?,
        );
        let prefix = path
            .file_name()
            .map(|f| f.to_string_lossy().to_string())
            .unwrap_or_default();
        (store, prefix, "file")
    } else if url.starts_with("s3://") {
        let parsed =
            url::Url::parse(url).map_err(|e| Error::InvalidUrl(format!("bad S3 URL: {e}")))?;
        let bucket = parsed
            .host_str()
            .ok_or_else(|| Error::InvalidUrl("S3 URL missing bucket name".to_string()))?
            .to_string();
        let prefix = parsed.path().trim_start_matches('/').to_string();

        let mut builder = object_store::aws::AmazonS3Builder::from_env().with_bucket_name(&bucket);

        // AWS SDK convention: AWS_ENDPOINT_URL_S3 overrides the S3-specific endpoint.
        if let Ok(endpoint) = std::env::var("AWS_ENDPOINT_URL_S3") {
            builder = builder
                .with_endpoint(&endpoint)
                .with_virtual_hosted_style_request(false);
        }

        let store: Arc<dyn object_store::ObjectStore> = Arc::new(
            builder
                .build()
                .map_err(|e| Error::InvalidUrl(e.to_string()))?,
        );
        (store, prefix, "s3")
    } else {
        // Treat as bare local path. Resolve to absolute so parent is never empty.
        let path = std::env::current_dir()
            .unwrap_or_else(|_| PathBuf::from("."))
            .join(url);
        let parent = path.parent().unwrap_or(&path).to_string_lossy().to_string();
        let store: Arc<dyn object_store::ObjectStore> = Arc::new(
            object_store::local::LocalFileSystem::new_with_prefix(&parent)
                .map_err(|e| Error::InvalidUrl(e.to_string()))?,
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
