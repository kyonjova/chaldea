use std::path::PathBuf;

use chaldea_gateway::store::backup::run_backup;
use clap::{Parser, Subcommand};
use tracing_subscriber::EnvFilter;

#[derive(Parser)]
#[command(
    name = "chaldea-gateway",
    version,
    about = "Chaldea standalone inference gateway"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Start the inference gateway server.
    Serve,
    /// Create an online, integrity-checked backup snapshot of the gateway SQLite stores.
    Backup {
        /// Gateway data directory containing `gateway.db`.
        #[arg(long)]
        data_dir: PathBuf,
        /// Output directory for the backup snapshot (must not reside inside `--data-dir`).
        #[arg(long)]
        out: PathBuf,
        /// Omit `gateway-logs.db` from the snapshot.
        #[arg(long)]
        no_logs: bool,
    },
}

fn main() {
    // Restrict default file/directory creation permissions to owner-only (0600/0700).
    unsafe {
        libc::umask(0o077);
    }

    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    let _ = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr)
        .try_init();

    let cli = Cli::parse();
    match cli.command {
        Command::Serve => {
            eprintln!(
                "chaldea-gateway serve is not yet enabled; only the storage engine and backup command are available"
            );
            std::process::exit(1);
        }
        Command::Backup {
            data_dir,
            out,
            no_logs,
        } => match run_backup(&data_dir, &out, !no_logs) {
            Ok(manifest) => match serde_json::to_string_pretty(&manifest) {
                Ok(json) => println!("{json}"),
                Err(err) => {
                    eprintln!("failed to format backup manifest: {err}");
                    std::process::exit(1);
                }
            },
            Err(err) => {
                eprintln!("backup failed: {err}");
                std::process::exit(1);
            }
        },
    }
}
