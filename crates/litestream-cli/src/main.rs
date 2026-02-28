//! Litestream CLI — disaster recovery for SQLite.

use clap::Parser;

#[derive(Parser)]
#[command(name = "litestream", version, about = "Disaster recovery for SQLite")]
enum Cli {
    /// Continuously replicate a SQLite database.
    Replicate,
    /// Restore a SQLite database from a replica.
    Restore,
    /// Trigger a sync of a database.
    Sync,
    /// List LTX files on a replica.
    Ltx,
    /// List configured databases.
    Databases,
    /// Reset replication state for a database.
    Reset,
    /// Show replication status.
    Status,
    /// Print version information.
    Version,
}

fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();
    match cli {
        Cli::Version => {
            println!("litestream {}", env!("CARGO_PKG_VERSION"));
        }
        _ => {
            eprintln!("Command not yet implemented");
            std::process::exit(1);
        }
    }
    Ok(())
}
