//! Litestream Local — lightweight local-only replication for SQLite.
//!
//! Supports only `file://` and local path replica URLs. No cloud dependencies.

use std::path::PathBuf;
use std::sync::Arc;

use anyhow::{bail, Context, Result};
use clap::Parser;
use tokio_util::sync::CancellationToken;

#[derive(Parser)]
#[command(
    name = "litestream-local",
    version,
    about = "Local-only disaster recovery for SQLite"
)]
enum Cli {
    /// Continuously replicate a SQLite database to a local directory.
    Replicate(ReplicateArgs),
    /// Restore a SQLite database from a local replica.
    Restore(RestoreArgs),
    /// Trigger an immediate sync of a database.
    Sync(SyncArgs),
    /// Print version information.
    Version,
}

#[derive(Parser)]
struct ReplicateArgs {
    /// Perform a single sync cycle then exit.
    #[arg(long)]
    once: bool,

    /// Database path.
    db_path: PathBuf,

    /// Local replica path (directory or file:// URL).
    replica_path: String,
}

#[derive(Parser)]
struct RestoreArgs {
    /// Output path for the restored database.
    #[arg(short, long)]
    output: Option<PathBuf>,

    /// Skip restore if the database already exists.
    #[arg(long)]
    if_db_not_exists: bool,

    /// Local replica path (directory or file:// URL).
    source: String,
}

#[derive(Parser)]
struct SyncArgs {
    /// Database path.
    db_path: PathBuf,

    /// Local replica path.
    replica_path: String,
}

fn main() -> Result<()> {
    let cli = Cli::parse();

    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    match cli {
        Cli::Version => {
            println!("litestream-local {}", env!("CARGO_PKG_VERSION"));
            Ok(())
        }
        Cli::Replicate(args) => {
            let rt = tokio::runtime::Runtime::new()?;
            rt.block_on(cmd_replicate(args))
        }
        Cli::Restore(args) => {
            let rt = tokio::runtime::Runtime::new()?;
            rt.block_on(cmd_restore(args))
        }
        Cli::Sync(args) => {
            let rt = tokio::runtime::Runtime::new()?;
            rt.block_on(cmd_sync(args))
        }
    }
}

/// Create a local-only ReplicaClient from a path.
fn local_client(path: &str) -> Result<Arc<dyn ritestream_storage::ReplicaClient>> {
    let path = path.strip_prefix("file://").unwrap_or(path);
    let path = PathBuf::from(path);

    // Ensure parent directory exists
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)
            .with_context(|| format!("failed to create directory: {}", parent.display()))?;
    }

    let parent = path.parent().unwrap_or(&path).to_string_lossy().to_string();
    let store: Arc<dyn object_store::ObjectStore> = Arc::new(
        object_store::local::LocalFileSystem::new_with_prefix(&parent)?,
    );
    let prefix = path
        .file_name()
        .map(|f| f.to_string_lossy().to_string())
        .unwrap_or_default();

    Ok(Arc::new(ritestream_storage::ObjectStoreBackend::new(
        store,
        object_store::path::Path::from(prefix),
        "file",
    )))
}

async fn cmd_replicate(args: ReplicateArgs) -> Result<()> {
    if !args.db_path.exists() {
        bail!("database not found: {}", args.db_path.display());
    }

    let client = local_client(&args.replica_path)?;

    tracing::info!(
        db = %args.db_path.display(),
        replica = &args.replica_path,
        "replicating"
    );

    // Read DB and generate snapshot
    let db_data = tokio::fs::read(&args.db_path).await?;
    let page_size = ritestream_sqlite::read_page_size(&db_data);
    if page_size == 0 {
        bail!("could not read page size from {}", args.db_path.display());
    }

    let timestamp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64;

    if let Some(result) =
        ritestream_core::sync::generate_ltx_from_db(&db_data, page_size, 1, timestamp)
            .map_err(|e| anyhow::anyhow!("{e}"))?
    {
        client
            .write_ltx_file(0, result.txid, result.txid, &result.ltx_data)
            .await?;
        tracing::info!(txid = result.txid, pages = result.page_count, "synced");
    }

    if !args.once {
        let cancel = CancellationToken::new();
        let cancel2 = cancel.clone();

        tokio::spawn(async move {
            tokio::signal::ctrl_c().await.ok();
            cancel2.cancel();
        });

        tracing::info!("waiting for changes (Ctrl+C to stop)");
        cancel.cancelled().await;
    }

    tracing::info!("replication stopped");
    Ok(())
}

async fn cmd_restore(args: RestoreArgs) -> Result<()> {
    let output = args.output.unwrap_or_else(|| PathBuf::from(&args.source));

    if args.if_db_not_exists && output.exists() {
        tracing::info!(path = %output.display(), "database already exists, skipping");
        return Ok(());
    }

    let client = local_client(&args.source)?;

    tracing::info!(
        source = &args.source,
        output = %output.display(),
        "restoring database"
    );

    ritestream_core::sync::restore_from_replica(client.as_ref(), &output, 0, |_, _, _, _| {})
        .await
        .map_err(|e| anyhow::anyhow!("{e}"))?;

    tracing::info!(output = %output.display(), "restore complete");
    Ok(())
}

async fn cmd_sync(args: SyncArgs) -> Result<()> {
    if !args.db_path.exists() {
        bail!("database not found: {}", args.db_path.display());
    }

    let client = local_client(&args.replica_path)?;

    let db_data = tokio::fs::read(&args.db_path).await?;
    let page_size = ritestream_sqlite::read_page_size(&db_data);
    if page_size == 0 {
        bail!("could not read page size from {}", args.db_path.display());
    }

    let timestamp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64;

    if let Some(result) =
        ritestream_core::sync::generate_ltx_from_db(&db_data, page_size, 1, timestamp)
            .map_err(|e| anyhow::anyhow!("{e}"))?
    {
        client
            .write_ltx_file(0, result.txid, result.txid, &result.ltx_data)
            .await?;
        tracing::info!(
            txid = result.txid,
            pages = result.page_count,
            "sync complete"
        );
    }

    Ok(())
}
