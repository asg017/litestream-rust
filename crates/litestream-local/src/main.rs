//! Litestream Local — lightweight local-only replication for SQLite.
//!
//! Supports only `file://` replica URLs. No cloud dependencies.

use clap::Parser;

#[derive(Parser)]
#[command(
    name = "litestream-local",
    version,
    about = "Local-only disaster recovery for SQLite"
)]
enum Cli {
    /// Continuously replicate a SQLite database to a local directory.
    Replicate,
    /// Restore a SQLite database from a local replica.
    Restore,
    /// Print version information.
    Version,
}

fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();
    match cli {
        Cli::Version => {
            println!("litestream-local {}", env!("CARGO_PKG_VERSION"));
        }
        _ => {
            eprintln!("Command not yet implemented");
            std::process::exit(1);
        }
    }
    Ok(())
}
