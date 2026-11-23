//! `chaldea`: the command line of Uplink, the Chaldea backend.
//!
//! `chaldea uplink` serves an HTTP API over the `flare orbit` CLI on the Orbit controller host.
//! It runs in the foreground like `flare agent`; `--detach` puts it in the background and
//! `chaldea uplink stop` ends it. `chaldea key` manages the API keys clients present.

mod api;
mod config;
mod control;
mod flare;
mod keys;
mod metrics;

use std::fs;
use std::io::Write;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use clap::{Args, Parser, Subcommand};

use config::Config;
use keys::Keys;

pub type Failure = Box<dyn std::error::Error + Send + Sync>;

#[derive(Parser)]
#[command(
    name = "chaldea",
    version,
    about = "Operator console backend for a Flare cluster"
)]
struct Cli {
    /// Directory holding uplink.toml and keys.toml [default: ~/.config/chaldea].
    #[arg(long, value_name = "DIR", global = true)]
    config_dir: Option<PathBuf>,

    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Serve the HTTP API over `flare orbit`, in the foreground unless --detach is given.
    Uplink(Uplink),
    /// Manage the API keys clients present.
    Key {
        #[command(subcommand)]
        command: KeyCommand,
    },
}

#[derive(Args)]
#[command(args_conflicts_with_subcommands = true)]
struct Uplink {
    #[command(subcommand)]
    command: Option<UplinkCommand>,

    /// Address and port to listen on [default: uplink.toml's listen, else 127.0.0.1:7575].
    #[arg(long, value_name = "ADDR")]
    listen: Option<String>,

    /// The flare executable [default: uplink.toml's flare, else `flare` on PATH].
    #[arg(long, value_name = "PATH")]
    flare: Option<PathBuf>,

    /// The Orbit cluster to show [default: uplink.toml's cluster, else Orbit's own default].
    #[arg(long, value_name = "NAME")]
    cluster: Option<String>,

    /// Run in the background, writing output to ~/.local/state/chaldea/uplink.log.
    #[arg(long)]
    detach: bool,
}

#[derive(Subcommand)]
enum UplinkCommand {
    /// Stop the running server.
    Stop,
}

#[derive(Subcommand)]
enum KeyCommand {
    /// Create a key and print its secret once.
    New {
        /// A name to tell keys apart, such as the client that will hold it.
        #[arg(default_value = "default")]
        name: String,
    },
    /// Replace a key's secret and print the new one once; the old secret stops working.
    Reset {
        /// The key to reset.
        #[arg(default_value = "default")]
        name: String,
    },
    /// List the keys' names and creation times.
    List,
    /// Remove a key; clients presenting it are refused from the next request.
    Revoke { name: String },
}

fn pid_file() -> PathBuf {
    config::state_directory().join("uplink.pid")
}

fn log_file() -> PathBuf {
    config::state_directory().join("uplink.log")
}

/// The process the pid file names, when it is a live `chaldea`.
fn running_pid() -> Option<i32> {
    let pid: i32 = fs::read_to_string(pid_file()).ok()?.trim().parse().ok()?;
    let name = fs::read_to_string(format!("/proc/{pid}/comm")).ok()?;
    (name.trim() == "chaldea").then_some(pid)
}

fn key(directory: &Path, command: KeyCommand) -> Result<(), Failure> {
    let mut keys = Keys::open(directory)?;
    match command {
        KeyCommand::New { name } => {
            let secret = keys.create(&name)?;
            eprintln!(
                "created key {name} in {}; this is the only time its secret is shown:",
                keys.path().display()
            );
            println!("{secret}");
        }
        KeyCommand::Reset { name } => {
            let secret = keys.reset(&name)?;
            eprintln!(
                "reset key {name}: its previous secret no longer works. This is the only time \
                 the new one is shown:"
            );
            println!("{secret}");
        }
        KeyCommand::List => {
            if keys.entries().is_empty() {
                eprintln!("no keys; create one with `chaldea key new`");
            }
            for entry in keys.entries() {
                println!("{}\tcreated {} (unix seconds)", entry.name, entry.created);
            }
        }
        KeyCommand::Revoke { name } => {
            keys.revoke(&name)?;
            eprintln!("revoked key {name}");
        }
    }
    Ok(())
}

fn stop() -> Result<(), Failure> {
    let Some(pid) = running_pid() else {
        return Err("no uplink is running".into());
    };
    // SAFETY: kill only sends a signal to the process the pid file names.
    if unsafe { libc::kill(pid, libc::SIGTERM) } != 0 {
        return Err(format!(
            "cannot signal pid {pid}: {}",
            std::io::Error::last_os_error()
        )
        .into());
    }
    for _ in 0..50 {
        if running_pid() != Some(pid) {
            eprintln!("uplink (pid {pid}) stopped");
            return Ok(());
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    Err(format!("uplink (pid {pid}) did not stop within 5 s").into())
}

/// Start this executable again without `--detach`, detached from the terminal.
fn detach(directory: &Path, uplink: &Uplink) -> Result<(), Failure> {
    if let Some(pid) = running_pid() {
        return Err(format!("uplink is already running (pid {pid})").into());
    }
    fs::create_dir_all(config::state_directory())?;
    let log = fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(log_file())?;
    let mut command = std::process::Command::new(std::env::current_exe()?);
    command.arg("--config-dir").arg(directory).arg("uplink");
    if let Some(listen) = &uplink.listen {
        command.arg("--listen").arg(listen);
    }
    if let Some(flare) = &uplink.flare {
        command.arg("--flare").arg(flare);
    }
    if let Some(cluster) = &uplink.cluster {
        command.arg("--cluster").arg(cluster);
    }
    command
        .stdin(std::process::Stdio::null())
        .stdout(log.try_clone()?)
        .stderr(log);
    // SAFETY: setsid is async-signal-safe; it gives the child its own session so closing the
    // terminal does not end it.
    unsafe {
        command.pre_exec(|| {
            libc::setsid();
            Ok(())
        });
    }
    let mut child = command.spawn()?;
    // A server that cannot start (no key, address in use) exits at once; report that here.
    std::thread::sleep(Duration::from_millis(800));
    if let Some(status) = child.try_wait()? {
        let text = fs::read_to_string(log_file()).unwrap_or_default();
        let tail: Vec<&str> = text.lines().rev().take(5).collect();
        for line in tail.iter().rev() {
            eprintln!("{line}");
        }
        return Err(format!(
            "uplink did not start ({status}); see {}",
            log_file().display()
        )
        .into());
    }
    eprintln!(
        "uplink runs in the background (pid {}); output in {}; `chaldea uplink stop` ends it",
        child.id(),
        log_file().display()
    );
    Ok(())
}

async fn shutdown_signal() {
    let mut terminate =
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).expect("SIGTERM");
    tokio::select! {
        _ = tokio::signal::ctrl_c() => {}
        _ = terminate.recv() => {}
    }
}

async fn serve(directory: PathBuf, uplink: Uplink) -> Result<(), Failure> {
    let mut config = Config::load(&directory)?;
    if let Some(listen) = uplink.listen {
        config.listen = listen;
    }
    if let Some(flare) = uplink.flare {
        config.flare = flare;
    }
    if uplink.cluster.is_some() {
        config.cluster = uplink.cluster;
    }
    let keys = Keys::open(&directory)?;
    if keys.entries().is_empty() {
        return Err(format!(
            "no API key in {}; create one with `chaldea key new` before serving",
            keys.path().display()
        )
        .into());
    }
    if let Some(pid) = running_pid()
        && pid != std::process::id() as i32
    {
        return Err(format!("uplink is already running (pid {pid})").into());
    }
    let flare = flare::Flare {
        program: config.flare.clone(),
        cluster: config.cluster.clone(),
        environment: Vec::new(),
    };
    let version = flare.version().await;
    if version.is_none() {
        eprintln!(
            "uplink: `{} --version` did not run; set flare in uplink.toml or pass --flare",
            flare.program.display()
        );
    }
    let listener = tokio::net::TcpListener::bind(&config.listen)
        .await
        .map_err(|error| format!("cannot listen on {}: {error}", config.listen))?;
    let address = listener.local_addr()?;
    if !address.ip().is_loopback() {
        eprintln!(
            "uplink: listening beyond loopback without TLS; keep {address} on a trusted network"
        );
    }
    fs::create_dir_all(config::state_directory())?;
    fs::File::create(pid_file())?.write_all(format!("{}\n", std::process::id()).as_bytes())?;

    let store = Arc::new(metrics::Store::new());
    let watcher = tokio::spawn(metrics::supervise(flare.clone(), store.clone()));
    let app = Arc::new(api::App::new(
        config,
        flare,
        store,
        keys,
        version,
        config::state_directory(),
    ));
    eprintln!("uplink: serving http://{address}/api (Ctrl-C stops)");
    let server = axum::serve(listener, api::router(app)).with_graceful_shutdown(shutdown_signal());
    tokio::select! {
        result = server => result?,
        // Open event streams would hold a graceful shutdown open; give it two seconds.
        _ = async { shutdown_signal().await; tokio::time::sleep(Duration::from_secs(2)).await } => {}
    }
    watcher.abort();
    let _ = fs::remove_file(pid_file());
    eprintln!("uplink: stopped");
    Ok(())
}

fn run(cli: Cli) -> Result<(), Failure> {
    let directory = cli.config_dir.unwrap_or_else(config::default_directory);
    match cli.command {
        Command::Key { command } => key(&directory, command),
        Command::Uplink(uplink) => match uplink.command {
            Some(UplinkCommand::Stop) => stop(),
            None if uplink.detach => detach(&directory, &uplink),
            None => tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()?
                .block_on(serve(directory, uplink)),
        },
    }
}

fn main() -> ExitCode {
    match run(Cli::parse()) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("Error: {error}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_command_line_parses() {
        let cli = Cli::try_parse_from([
            "chaldea",
            "uplink",
            "--listen",
            "0.0.0.0:7575",
            "--cluster",
            "sparks",
            "--detach",
        ])
        .unwrap();
        let Command::Uplink(uplink) = cli.command else {
            panic!("expected uplink")
        };
        assert!(uplink.command.is_none() && uplink.detach);
        assert_eq!(uplink.listen.as_deref(), Some("0.0.0.0:7575"));
        assert_eq!(uplink.cluster.as_deref(), Some("sparks"));

        let cli = Cli::try_parse_from(["chaldea", "uplink", "stop"]).unwrap();
        assert!(matches!(
            cli.command,
            Command::Uplink(Uplink {
                command: Some(UplinkCommand::Stop),
                ..
            })
        ));
        assert!(Cli::try_parse_from(["chaldea", "uplink", "--detach", "stop"]).is_err());

        let cli = Cli::try_parse_from(["chaldea", "--config-dir", "/tmp/c", "key", "new"]).unwrap();
        assert_eq!(cli.config_dir, Some(PathBuf::from("/tmp/c")));
        assert!(matches!(
            cli.command,
            Command::Key { command: KeyCommand::New { ref name } } if name == "default"
        ));
        assert!(Cli::try_parse_from(["chaldea", "key", "revoke"]).is_err());
        let cli = Cli::try_parse_from(["chaldea", "key", "reset", "aurora"]).unwrap();
        assert!(matches!(
            cli.command,
            Command::Key { command: KeyCommand::Reset { ref name } } if name == "aurora"
        ));
    }
}
