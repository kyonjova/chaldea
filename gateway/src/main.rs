use clap::{Parser, Subcommand};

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
}

fn main() {
    // Restrict default file/directory creation permissions to owner-only (0600/0700).
    unsafe {
        libc::umask(0o077);
    }

    let cli = Cli::parse();
    match cli.command {
        Command::Serve => {
            eprintln!("chaldea-gateway serve is not yet implemented");
            std::process::exit(1);
        }
    }
}
