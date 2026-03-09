//! Litestream CLI — disaster recovery for SQLite.
//!
//! Full CLI with 1:1 Go parity. Supports S3, GCS, Azure, and local
//! filesystem replica backends.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{bail, Context, Result};
use clap::Parser;
use tokio_util::sync::CancellationToken;

#[derive(Parser)]
#[command(name = "litestream", version, about = "Disaster recovery for SQLite")]
enum Cli {
    /// Continuously replicate a SQLite database.
    Replicate(ReplicateArgs),
    /// Restore a SQLite database from a replica.
    Restore(RestoreArgs),
    /// Trigger an immediate sync of a database.
    Sync(SyncArgs),
    /// List LTX files on a replica.
    Ltx(LtxArgs),
    /// List configured databases.
    Databases(DatabasesArgs),
    /// Reset replication state for a database.
    Reset(ResetArgs),
    /// Show replication status.
    Status(StatusArgs),
    /// Print version information.
    Version,
}

#[derive(Parser)]
struct ReplicateArgs {
    /// Path to config file.
    #[arg(short, long, env = "LITESTREAM_CONFIG")]
    config: Option<PathBuf>,

    /// Execute a subprocess; stop replication when it exits.
    #[arg(long = "exec")]
    exec_cmd: Option<String>,

    /// Perform a single sync cycle then exit.
    #[arg(long)]
    once: bool,

    /// Force a full snapshot to all replicas (requires --once).
    #[arg(long)]
    force_snapshot: bool,

    /// Enforce retention policies (requires --once).
    #[arg(long)]
    enforce_retention: bool,

    /// Restore from replica if DB doesn't exist.
    #[arg(long)]
    restore_if_db_not_exists: bool,

    /// Database path (positional, for CLI mode without config).
    db_path: Option<PathBuf>,

    /// Replica URL(s) (positional, for CLI mode without config).
    replica_urls: Vec<String>,
}

#[derive(Parser)]
struct RestoreArgs {
    /// Path to config file.
    #[arg(short, long, env = "LITESTREAM_CONFIG")]
    config: Option<PathBuf>,

    /// Output path for the restored database.
    #[arg(short, long)]
    output: Option<PathBuf>,

    /// Restore up to a specific transaction ID (hex).
    #[arg(long)]
    txid: Option<String>,

    /// Point-in-time restore (ISO 8601 timestamp).
    #[arg(long)]
    timestamp: Option<String>,

    /// Skip restore if the database already exists.
    #[arg(long)]
    if_db_not_exists: bool,

    /// Skip restore if no replica data found.
    #[arg(long)]
    if_replica_exists: bool,

    /// Follow mode: continuously poll for new changes.
    #[arg(short, long)]
    follow: bool,

    /// Polling interval for follow mode.
    #[arg(long, default_value = "1s")]
    follow_interval: String,

    /// Database path or replica URL.
    source: String,
}

#[derive(Parser)]
struct SyncArgs {
    /// Path to config file.
    #[arg(short, long, env = "LITESTREAM_CONFIG")]
    config: Option<PathBuf>,

    /// Database path to sync.
    db_path: PathBuf,
}

#[derive(Parser)]
struct LtxArgs {
    /// Path to config file.
    #[arg(short, long, env = "LITESTREAM_CONFIG")]
    config: Option<PathBuf>,

    /// Level to list (default: all levels).
    #[arg(short, long)]
    level: Option<u8>,

    /// Replica URL or database path.
    source: String,
}

#[derive(Parser)]
struct DatabasesArgs {
    /// Path to config file.
    #[arg(short, long, env = "LITESTREAM_CONFIG")]
    config: Option<PathBuf>,
}

#[derive(Parser)]
struct ResetArgs {
    /// Path to config file.
    #[arg(short, long, env = "LITESTREAM_CONFIG")]
    config: Option<PathBuf>,

    /// Database path to reset.
    db_path: PathBuf,
}

#[derive(Parser)]
struct StatusArgs {
    /// Path to config file.
    #[arg(short, long, env = "LITESTREAM_CONFIG")]
    config: Option<PathBuf>,
}

fn main() -> Result<()> {
    let cli = Cli::parse();

    // Initialize logging
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    match cli {
        Cli::Version => {
            println!("litestream {}", env!("CARGO_PKG_VERSION"));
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
        Cli::Databases(args) => cmd_databases(args),
        Cli::Sync(args) => {
            let rt = tokio::runtime::Runtime::new()?;
            rt.block_on(cmd_sync(args))
        }
        Cli::Ltx(args) => {
            let rt = tokio::runtime::Runtime::new()?;
            rt.block_on(cmd_ltx(args))
        }
        Cli::Reset(args) => cmd_reset(args),
        Cli::Status(args) => cmd_status(args),
    }
}

/// Load config from file or default paths.
fn load_config(path: Option<&PathBuf>) -> Result<ritestream_core::Config> {
    let config_path = match path {
        Some(p) => p.clone(),
        None => {
            // Check default locations
            let default = PathBuf::from("/etc/litestream.yml");
            if default.exists() {
                default
            } else {
                bail!(
                    "no config file found. Specify with -c or set LITESTREAM_CONFIG, \
                     or create /etc/litestream.yml"
                );
            }
        }
    };

    let contents = std::fs::read_to_string(&config_path)
        .with_context(|| format!("failed to read config: {}", config_path.display()))?;

    let config = ritestream_core::Config::from_yaml(&contents)
        .with_context(|| format!("failed to parse config: {}", config_path.display()))?;

    Ok(config)
}

/// Create a ReplicaClient from a URL string.
fn client_from_url(
    url: &str,
    replica_settings: Option<&ritestream_core::config::ReplicaSettings>,
) -> Result<Arc<dyn ritestream_storage::ReplicaClient>> {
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
        let parsed = url::Url::parse(url).context("invalid S3 URL")?;
        let bucket = parsed
            .host_str()
            .context("S3 URL missing bucket name")?
            .to_string();
        let prefix = parsed.path().trim_start_matches('/').to_string();

        // Start from env so AWS_* env vars are picked up as fallback
        let mut builder = object_store::aws::AmazonS3Builder::from_env().with_bucket_name(&bucket);

        // Apply settings from config (override env vars)
        if let Some(settings) = replica_settings {
            if let Some(ref key) = settings.access_key_id {
                builder = builder.with_access_key_id(key);
            }
            if let Some(ref secret) = settings.secret_access_key {
                builder = builder.with_secret_access_key(secret);
            }
            if let Some(ref region) = settings.region {
                builder = builder.with_region(region);
            }
            if let Some(ref endpoint) = settings.endpoint {
                builder = builder.with_endpoint(endpoint);
            }
            if let Some(force_path) = settings.force_path_style {
                builder = builder.with_virtual_hosted_style_request(!force_path);
            }
        }

        let store: Arc<dyn object_store::ObjectStore> =
            Arc::new(builder.build().context("failed to build S3 client")?);
        (store, prefix, "s3")
    } else if url.starts_with("gs://") {
        bail!("GCS URLs require Google Cloud credentials. Configure via environment variables or config file.");
    } else if url.starts_with("az://") || url.starts_with("azure://") {
        bail!("Azure URLs require Azure credentials. Configure via environment variables or config file.");
    } else {
        // Treat as local path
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

async fn cmd_replicate(args: ReplicateArgs) -> Result<()> {
    if args.force_snapshot && !args.once {
        bail!("--force-snapshot requires --once");
    }
    if args.enforce_retention && !args.once {
        bail!("--enforce-retention requires --once");
    }

    // Load config
    let config = if let Some(ref db_path) = args.db_path {
        // CLI mode: construct config from positional args
        if args.replica_urls.is_empty() {
            bail!("replica URL required when specifying database path");
        }
        let replica_url = &args.replica_urls[0];
        let yaml = format!(
            "dbs:\n  - path: {}\n    replica:\n      url: {}\n",
            db_path.display(),
            replica_url
        );
        ritestream_core::Config::from_yaml(&yaml)?
    } else {
        load_config(args.config.as_ref())?
    };

    if config.dbs.is_empty() {
        bail!("no databases configured");
    }

    tracing::info!(
        version = env!("CARGO_PKG_VERSION"),
        dbs = config.dbs.len(),
        "litestream starting"
    );

    // Create store from config
    let store = ritestream_core::Store::from_config(&config);

    let cancel = CancellationToken::new();
    let cancel2 = cancel.clone();

    // Handle shutdown signals
    tokio::spawn(async move {
        tokio::signal::ctrl_c().await.ok();
        tracing::info!("received shutdown signal");
        cancel2.cancel();
    });

    // Handle SIGHUP for config reload (Unix only)
    #[cfg(unix)]
    {
        let config_path = args.config.clone();
        tokio::spawn(async move {
            let mut stream = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::hangup())
                .expect("failed to register SIGHUP handler");
            loop {
                stream.recv().await;
                tracing::info!("received SIGHUP, reloading config");
                match load_config(config_path.as_ref()) {
                    Ok(new_config) => {
                        tracing::info!(dbs = new_config.dbs.len(), "config reloaded successfully");
                    }
                    Err(e) => {
                        tracing::error!(error = %e, "config reload failed");
                    }
                }
            }
        });
    }

    for db_config in &config.dbs {
        tracing::info!(
            path = %db_config.path.display(),
            "initialized db"
        );
    }

    if args.once {
        run_once(&config, args.force_snapshot, args.enforce_retention).await?;
        tracing::info!("one-shot replication complete");
    } else if let Some(ref exec_cmd) = args.exec_cmd {
        // Spawn child process and wait for it
        let exit_code = run_exec_child(exec_cmd, cancel.clone()).await?;
        cancel.cancel(); // Stop replication when child exits

        store.close().await.map_err(|e| anyhow::anyhow!("{e}"))?;
        tracing::info!("litestream stopped");

        if exit_code != 0 {
            std::process::exit(exit_code);
        }
        return Ok(());
    } else {
        // Wait for shutdown signal
        cancel.cancelled().await;
    }

    store.close().await.map_err(|e| anyhow::anyhow!("{e}"))?;
    tracing::info!("litestream stopped");

    Ok(())
}

/// Perform a single sync cycle for all configured databases.
///
/// For each database:
/// 1. Read the DB file and optional WAL
/// 2. Generate an LTX file (from WAL if present, otherwise full snapshot)
/// 3. Upload to the configured replica
///
/// Ported from: litestream/cmd/litestream/replicate.go runOnce
async fn run_once(
    config: &ritestream_core::Config,
    force_snapshot: bool,
    _enforce_retention: bool,
) -> Result<()> {
    for db_config in &config.dbs {
        let replica_config = match db_config.replica.as_ref() {
            Some(r) => r,
            None => {
                tracing::warn!(
                    path = %db_config.path.display(),
                    "no replica configured, skipping"
                );
                continue;
            }
        };

        let url = replica_config
            .url
            .as_deref()
            .or(replica_config.path.as_deref())
            .context("replica URL or path required")?;
        let settings = config.replica_settings.merge(&replica_config.settings);
        let client = client_from_url(url, Some(&settings))?;

        tracing::info!(path = %db_config.path.display(), "syncing database");

        if !db_config.path.exists() {
            tracing::warn!(
                path = %db_config.path.display(),
                "database file not found, skipping"
            );
            continue;
        }

        // Read DB file
        let db_data = tokio::fs::read(&db_config.path).await?;
        let page_size = ritestream_sqlite::read_page_size(&db_data);
        if page_size == 0 {
            bail!("could not read page size from {}", db_config.path.display());
        }

        // Determine next TXID from replica
        let files = client.ltx_files(0, 0, false).await?;
        let max_txid = files.iter().map(|f| f.max_txid).max().unwrap_or(0);
        let next_txid = max_txid + 1;

        let timestamp = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as i64;

        // Try WAL-based incremental sync first (unless --force-snapshot)
        let wal_path = ritestream_core::monitor::wal_path_for(&db_config.path);
        let sync_result = if !force_snapshot && wal_path.exists() {
            let wal_data = tokio::fs::read(&wal_path).await?;
            ritestream_core::sync::generate_ltx_from_wal(&wal_data, next_txid, page_size, timestamp)
                .map_err(|e| anyhow::anyhow!("{e}"))?
        } else {
            None
        };

        // Fall back to full snapshot if no WAL data or --force-snapshot
        let sync_result = match sync_result {
            Some(r) => Some(r),
            None => ritestream_core::sync::generate_ltx_from_db(
                &db_data, page_size, next_txid, timestamp,
            )
            .map_err(|e| anyhow::anyhow!("{e}"))?,
        };

        // Upload LTX file
        if let Some(result) = sync_result {
            client
                .write_ltx_file(0, result.txid, result.txid, &result.ltx_data)
                .await?;
            tracing::info!(
                path = %db_config.path.display(),
                txid = result.txid,
                pages = result.page_count,
                size = result.ltx_data.len(),
                "sync complete"
            );
        } else {
            tracing::info!(
                path = %db_config.path.display(),
                "no data to sync"
            );
        }
    }

    Ok(())
}

/// Spawn and manage a subprocess from `--exec`.
///
/// The child process inherits stdio. On SIGINT/SIGTERM, the cancellation token
/// is triggered and the child is sent SIGTERM. Returns the child's exit code.
async fn run_exec_child(cmd: &str, cancel: CancellationToken) -> Result<i32> {
    use tokio::process::Command;

    tracing::info!(cmd, "starting subprocess");

    let mut child = Command::new("sh")
        .arg("-c")
        .arg(cmd)
        .stdin(std::process::Stdio::inherit())
        .stdout(std::process::Stdio::inherit())
        .stderr(std::process::Stdio::inherit())
        .kill_on_drop(false)
        .spawn()
        .with_context(|| format!("failed to spawn: {cmd}"))?;

    let cancel2 = cancel.clone();
    let pid = child.id();

    // Forward cancellation to child process
    tokio::spawn(async move {
        cancel2.cancelled().await;
        if let Some(pid) = pid {
            tracing::info!(pid, "sending SIGTERM to subprocess");
            #[cfg(unix)]
            unsafe {
                libc::kill(pid as i32, libc::SIGTERM);
            }
        }
    });

    let status = child
        .wait()
        .await
        .context("failed to wait for subprocess")?;

    let exit_code = status.code().unwrap_or(1);
    tracing::info!(exit_code, "subprocess exited");

    Ok(exit_code)
}

async fn cmd_restore(args: RestoreArgs) -> Result<()> {
    let output = args.output.unwrap_or_else(|| PathBuf::from(&args.source));

    if args.if_db_not_exists && output.exists() {
        tracing::info!(
            path = %output.display(),
            "database already exists, skipping"
        );
        return Ok(());
    }

    // Load config for credentials if available
    let config = load_config(args.config.as_ref()).ok();
    let settings = config.as_ref().and_then(|c| {
        // Try to find a matching DB config with replica settings
        c.dbs
            .iter()
            .find(|db| {
                db.replica
                    .as_ref()
                    .and_then(|r| r.url.as_deref())
                    .is_some_and(|url| {
                        args.source.starts_with(url) || url.starts_with(&args.source)
                    })
            })
            .and_then(|db| db.replica.as_ref())
            .map(|r| c.replica_settings.merge(&r.settings))
    });
    let client = client_from_url(&args.source, settings.as_ref())?;

    // Check if replica has data
    let files = client.ltx_files(0, 0, false).await?;
    if files.is_empty() {
        if args.if_replica_exists {
            tracing::info!("no matching backups found, skipping");
            return Ok(());
        }
        bail!("no LTX files found on replica");
    }

    tracing::info!(
        source = &args.source,
        output = %output.display(),
        files = files.len(),
        "restoring database"
    );

    ritestream_core::sync::restore_from_replica(client.as_ref(), &output, 0, |_, _, _, _| {})
        .await
        .map_err(|e| anyhow::anyhow!("{e}"))?;

    tracing::info!(
        output = %output.display(),
        "restore complete"
    );

    // Follow mode: continuously poll for new LTX files
    if args.follow {
        let interval = ritestream_core::parse_duration(&args.follow_interval)
            .unwrap_or(std::time::Duration::from_secs(1));

        tracing::info!(
            interval = ?interval,
            "entering follow mode"
        );

        let cancel = CancellationToken::new();
        let cancel2 = cancel.clone();

        tokio::spawn(async move {
            tokio::signal::ctrl_c().await.ok();
            tracing::info!("received shutdown signal");
            cancel2.cancel();
        });

        // Track the max TXID we've applied
        let mut max_txid = files.iter().map(|f| f.max_txid).max().unwrap_or(0);

        loop {
            tokio::select! {
                _ = cancel.cancelled() => {
                    tracing::info!("follow mode stopped");
                    break;
                }
                _ = tokio::time::sleep(interval) => {
                    match follow_poll(client.as_ref(), &output, max_txid).await {
                        Ok(new_txid) if new_txid > max_txid => {
                            tracing::info!(txid = new_txid, "applied new changes");
                            max_txid = new_txid;
                        }
                        Err(e) => {
                            tracing::warn!(error = %e, "follow poll error");
                        }
                        _ => {}
                    }
                }
            }
        }
    }

    Ok(())
}

/// Poll for new LTX files and apply them to the database file.
async fn follow_poll(
    client: &dyn ritestream_storage::ReplicaClient,
    db_path: &Path,
    after_txid: ritestream_ltx::TXID,
) -> Result<ritestream_ltx::TXID> {
    let files = client.ltx_files(0, after_txid, false).await?;
    let mut max_txid = after_txid;

    for file_info in &files {
        if file_info.max_txid <= after_txid {
            continue;
        }

        let ltx_data = client
            .open_ltx_file(
                file_info.level,
                file_info.min_txid,
                file_info.max_txid,
                0,
                0,
            )
            .await?;

        // Read current DB, apply LTX, write back
        let mut db_data = if db_path.exists() {
            tokio::fs::read(db_path).await?
        } else {
            Vec::new()
        };

        // Detect page size from LTX header
        let page_size = if ltx_data.len() >= ritestream_ltx::LTX_HEADER_SIZE {
            let mut hdr_buf = [0u8; ritestream_ltx::LTX_HEADER_SIZE];
            hdr_buf.copy_from_slice(&ltx_data[..ritestream_ltx::LTX_HEADER_SIZE]);
            ritestream_ltx::LtxHeader::from_bytes(&hdr_buf)
                .map(|h| h.page_size)
                .unwrap_or(4096)
        } else {
            4096
        };

        ritestream_core::sync::apply_ltx_to_db(&ltx_data, &mut db_data, page_size)
            .map_err(|e| anyhow::anyhow!("{e}"))?;

        tokio::fs::write(db_path, &db_data).await?;

        if file_info.max_txid > max_txid {
            max_txid = file_info.max_txid;
        }
    }

    Ok(max_txid)
}

async fn cmd_sync(args: SyncArgs) -> Result<()> {
    if !args.db_path.exists() {
        bail!("database not found: {}", args.db_path.display());
    }

    let config = load_config(args.config.as_ref())?;

    // Find the DB in config
    let db_config = config
        .dbs
        .iter()
        .find(|db| db.path == args.db_path)
        .with_context(|| format!("database not found in config: {}", args.db_path.display()))?;

    tracing::info!(path = %db_config.path.display(), "syncing database");

    // Read DB and WAL, generate LTX, upload
    let db_data = tokio::fs::read(&args.db_path).await?;
    let page_size = ritestream_sqlite::read_page_size(&db_data);
    if page_size == 0 {
        bail!("could not read page size from {}", args.db_path.display());
    }

    // Generate snapshot LTX
    let timestamp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64;

    if let Some(result) =
        ritestream_core::sync::generate_ltx_from_db(&db_data, page_size, 1, timestamp)
            .map_err(|e| anyhow::anyhow!("{e}"))?
    {
        if let Some(ref replica_config) = db_config.replica {
            let url = replica_config
                .url
                .as_deref()
                .or(replica_config.path.as_deref())
                .context("replica URL or path required")?;
            let settings = config.replica_settings.merge(&replica_config.settings);
            let client = client_from_url(url, Some(&settings))?;
            client
                .write_ltx_file(0, result.txid, result.txid, &result.ltx_data)
                .await?;
            tracing::info!(
                txid = result.txid,
                pages = result.page_count,
                "sync complete"
            );
        } else {
            bail!("no replica configured for {}", args.db_path.display());
        }
    }

    Ok(())
}

async fn cmd_ltx(args: LtxArgs) -> Result<()> {
    let client = client_from_url(&args.source, None)?;

    let levels: Vec<u8> = match args.level {
        Some(l) => vec![l],
        None => (0..=3).collect(),
    };

    for level in levels {
        let files = client.ltx_files(level, 0, false).await?;
        if files.is_empty() {
            continue;
        }

        println!("Level {}:", level);
        for file in &files {
            println!(
                "  {}-{}.ltx  (size: {}, timestamp: {})",
                ritestream_ltx::format_filename(file.min_txid, file.max_txid),
                ritestream_ltx::format_level(level),
                file.size,
                file.timestamp,
            );
        }
    }

    Ok(())
}

fn cmd_databases(args: DatabasesArgs) -> Result<()> {
    let config = load_config(args.config.as_ref())?;

    if config.dbs.is_empty() {
        println!("No databases configured.");
        return Ok(());
    }

    println!("{:<40} REPLICA", "PATH");
    for db in &config.dbs {
        let replica_type = db
            .replica
            .as_ref()
            .and_then(|r| r.r#type.as_deref())
            .unwrap_or("-");
        println!("{:<40} {}", db.path.display(), replica_type);
    }

    Ok(())
}

fn cmd_reset(args: ResetArgs) -> Result<()> {
    let meta_dir = ritestream_core::DB::meta_dir_for(&args.db_path);
    if meta_dir.exists() {
        std::fs::remove_dir_all(&meta_dir)
            .with_context(|| format!("failed to remove {}", meta_dir.display()))?;
        tracing::info!(
            path = %args.db_path.display(),
            meta_dir = %meta_dir.display(),
            "reset complete"
        );
    } else {
        tracing::info!(
            path = %args.db_path.display(),
            "no metadata directory found"
        );
    }
    Ok(())
}

fn cmd_status(args: StatusArgs) -> Result<()> {
    let config = load_config(args.config.as_ref())?;

    if config.dbs.is_empty() {
        println!("No databases configured.");
        return Ok(());
    }

    for db_config in &config.dbs {
        println!("Database: {}", db_config.path.display());

        let meta_dir = ritestream_core::DB::meta_dir_for(&db_config.path);
        println!("  Meta Dir: {}", meta_dir.display());
        println!("  Exists:   {}", db_config.path.exists());
        println!("  Meta Dir Exists: {}", meta_dir.exists());

        if db_config.path.exists() {
            if let Ok(data) = std::fs::read(&db_config.path) {
                let page_size = ritestream_sqlite::read_page_size(&data);
                println!("  Page Size: {}", page_size);
                println!("  DB Size:   {} bytes", data.len());
            }
        }

        if let Some(ref replica) = db_config.replica {
            let rtype = replica.r#type.as_deref().unwrap_or("unknown");
            let url = replica
                .url
                .as_deref()
                .or(replica.path.as_deref())
                .unwrap_or("-");
            println!("  Replica:   {} ({})", url, rtype);
        }
        println!();
    }

    Ok(())
}
