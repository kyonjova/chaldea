//! `chaldea`: the command line of Uplink, the Chaldea backend.
//!
//! `chaldea uplink` serves an HTTP API over the `flare orbit` CLI on the Orbit controller host.
//! It runs in the foreground like `flare agent`; `--detach` puts it in the background and
//! `chaldea uplink stop` ends it. `chaldea key` manages the API keys clients present.

mod api;
mod audit;
mod backup;
mod bench;
mod catalog;
mod comfy;
mod config;
mod config_tui;
mod control;
mod flare;
mod flare_update;
mod gateway;
mod http;
mod init;
mod keys;
mod maint;
mod metrics;
mod notify;
mod nvml;
mod observability;
mod openai;
mod orbit;
mod prom;
mod prompt;
mod quiet_hours;
mod services;
mod ssh;
mod sys;
mod tls;
mod tools;
mod tui;
mod ups;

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
    version = env!("CHALDEA_VERSION"),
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
    /// Open the interactive terminal cockpit connected to Uplink.
    Top(Top),
    /// Manage the API keys clients present.
    Key {
        #[command(subcommand)]
        command: KeyCommand,
    },
    /// Generate or manage native TLS certificates for Uplink.
    Tls {
        #[command(subcommand)]
        command: TlsCommand,
    },
    /// Register, list, or remove auxiliary GPU services in Chaldea's dynamic registry.
    Service {
        #[command(subcommand)]
        command: ServiceCommand,
    },
    /// Interactive setup & upgrade wizard (creates uplink.toml on first run, or upgrades an existing config in place).
    Init(Box<InitArgs>),
    /// Interactively view or edit uplink.toml settings (ntfy alerts, storage paths, topology, SSH).
    Config {
        #[command(subcommand)]
        command: Option<ConfigCommand>,
    },
    /// Check cluster, Orbit, TLS, SSH, RDMA, storage, helper scripts, and companion tool readiness.
    Doctor {
        /// Output machine-readable JSON report.
        #[arg(long)]
        json: bool,
        /// Sync updated helper scripts & sudoers (`chaldea-drop-caches`, `chaldea-spark-update`, `comfy`) locally and across peers.
        #[arg(long, alias = "sync-helpers")]
        fix: bool,
    },
    /// Stop Uplink, remove its systemd user unit and runtime state (prompts to purge config).
    Uninstall {
        /// Also remove `<config-dir>` (`uplink.toml`, `keys.toml`, `tls/`) without prompting (for `--yes` scripts).
        #[arg(long)]
        purge_config: bool,
        /// Skip interactive prompts.
        #[arg(long, short = 'y')]
        yes: bool,
    },
    /// Pull latest git changes, rebuild release binary, reinstall, restart Uplink service, and print version.
    Update(UpdateArgs),
    /// Create a mode-0600 .tar.gz backup of Chaldea config and persisted state.
    Backup(BackupArgs),
    /// Validate and restore a Chaldea backup archive (with automatic .bak snapshot on overwrite).
    Restore(RestoreArgs),
}

#[derive(Args)]
struct BackupArgs {
    /// Output archive path [default: ./chaldea-backup-YYYYMMDD-HHMMSS.tar.gz].
    #[arg(short = 'o', long, value_name = "PATH")]
    output: Option<PathBuf>,
    /// Also include audit.jsonl* logs and saved Astrolabe benchmark reports from state_dir.
    #[arg(long)]
    include_history: bool,
    /// Overwrite the output file if it already exists.
    #[arg(long)]
    force: bool,
}

#[derive(Args)]
struct RestoreArgs {
    /// Path to a .tar.gz archive created by `chaldea backup`.
    #[arg(value_name = "ARCHIVE")]
    archive: PathBuf,
    /// Overwrite existing config/state files (creating a .bak snapshot first) and allow restoring while Uplink is running.
    #[arg(long)]
    force: bool,
    /// Verify archive integrity, manifest, and SHA-256 checksums without writing to disk.
    #[arg(long)]
    dry_run: bool,
}

#[derive(Args)]
struct UpdateArgs {
    /// Path to the chaldea git checkout (auto-detected from current directory or build path).
    #[arg(long, value_name = "DIR")]
    repo: Option<PathBuf>,
    /// Rebuild and reinstall even if already on the latest commit.
    #[arg(long)]
    force: bool,
    /// Do not restart chaldea-uplink.service after installing.
    #[arg(long)]
    no_restart: bool,
    /// Allow rebuilding when the git working tree has uncommitted changes (skips git pull).
    #[arg(long)]
    allow_dirty: bool,
}

#[derive(Args)]
struct InitArgs {
    /// Non-interactive mode: accept defaults on first run, or apply safe additive config upgrade if uplink.toml exists.
    #[arg(long, short = 'y')]
    yes: bool,
    /// Overwrite an existing uplink.toml from scratch instead of upgrading in place (saves a .bak copy first).
    #[arg(long)]
    force: bool,
    /// Generate a native TLS CA + server certificate (`chaldea tls init`).
    #[arg(long)]
    tls: bool,
    /// Install `~/.config/systemd/user/chaldea-uplink.service` and enable user lingering.
    #[arg(long)]
    install_systemd: bool,
    /// Install `chaldea-drop-caches` (with passwordless sudoers) and `chaldea-purge-all`.
    #[arg(long)]
    install_purge: bool,
    /// Install `chaldea-spark-update` (with passwordless sudoers) for Spark OS/firmware updates.
    #[arg(long)]
    install_spark_update: bool,
    /// Install ComfyUI (uv + CUDA PyTorch + SageAttention + custom nodes + `comfy` CLI) and configure `[comfy]` / `[[service]]`.
    #[arg(long)]
    install_comfy: bool,
    /// Target node(s) for `--install-comfy` (`all` or comma-separated Orbit node names; defaults to local controller).
    #[arg(long, value_name = "NODES")]
    comfy_nodes: Option<String>,
    /// Optional ntfy topic URL for `[notify]`.
    #[arg(long, value_name = "URL")]
    notify_url: Option<String>,
    /// Override Uplink listen address (e.g. 0.0.0.0:7575).
    #[arg(long, value_name = "ADDR")]
    listen: Option<String>,
    /// Override Orbit cluster name.
    #[arg(long, value_name = "NAME")]
    cluster: Option<String>,
    /// Fabric topology: ring, chain, or switched.
    #[arg(long, value_name = "KIND")]
    topology: Option<String>,
    /// Source models directory for Ignition (e.g. shared NFS `/mnt/models`).
    #[arg(long, value_name = "DIR")]
    models_dir: Option<PathBuf>,
    /// Local NVMe directory for Hugging Face FLARE core downloads (default: `~/flare-cores`).
    #[arg(long, value_name = "DIR")]
    cores_dir: Option<PathBuf>,
    /// Public host/IP advertised in model URLs.
    #[arg(long, value_name = "HOST")]
    public_host: Option<String>,
}

#[derive(Subcommand)]
enum ConfigCommand {
    /// Print active uplink.toml settings (redacting secrets).
    Show,
    /// Print the path to uplink.toml.
    Path,
    /// Update one setting by dotted key (e.g. `chaldea config set notify.ntfy_url https://ntfy.sh/topic`).
    Set {
        /// Dotted config key (e.g. notify.ntfy_url, catalog.cores_dir, topology.kind).
        key: String,
        /// New value (use `-` or `none` to clear optional fields).
        value: String,
    },
}

#[derive(Subcommand)]
enum ServiceCommand {
    /// List configured and dynamically registered services.
    List,
    /// Register a dynamic service (supports docker, systemd, command, and monitor drivers).
    Add(Box<ServiceAddArgs>),
    /// Remove a dynamically registered service by ID.
    Rm {
        /// Service ID to remove from services.json.
        id: String,
    },
}

#[derive(Args)]
struct ServiceAddArgs {
    /// Unique service ID (lowercase letters, digits, '-' or '_').
    id: String,
    /// Reachable HTTP base URL (e.g. http://192.0.2.12:8010).
    #[arg(long)]
    url: String,
    /// Lifecycle driver: docker, systemd, command, or monitor.
    #[arg(long, default_value = "docker")]
    driver: String,
    /// Probe kind: http (default) or comfy.
    #[arg(long, default_value = "http")]
    kind: String,
    /// Optional UI category (media, embeddings, rerank, stt, tts, ocr, vision, voice, other).
    #[arg(long)]
    category: Option<String>,
    /// Target Spark node name (defaults to local controller host).
    #[arg(long)]
    node: Option<String>,
    /// Display name (defaults to id).
    #[arg(long)]
    name: Option<String>,
    /// Docker container name (required for --driver docker).
    #[arg(long)]
    container: Option<String>,
    /// Systemd unit name (required for --driver systemd).
    #[arg(long)]
    unit: Option<String>,
    /// Use system-wide systemctl instead of `systemctl --user`.
    #[arg(long)]
    system_unit: bool,
    /// Start command words (repeatable, for --driver command).
    #[arg(long = "start-arg")]
    start: Vec<String>,
    /// Stop command words (repeatable, for --driver command).
    #[arg(long = "stop-arg")]
    stop: Vec<String>,
    /// Log file path (for --driver command).
    #[arg(long)]
    log: Option<PathBuf>,
    /// Health endpoint path (default /health with /v1/models fallback).
    #[arg(long)]
    health_path: Option<String>,
    /// Warn when launching a Flare model on the same node.
    #[arg(long)]
    warn_overlap: bool,
}

#[derive(Subcommand)]
enum TlsCommand {
    /// Generate a self-signed certificate and private key in <config-dir>/tls/.
    Init {
        /// Additional DNS names or IP addresses (SANs) to embed (repeatable, e.g. --san 192.0.2.11 --san spark-0).
        #[arg(long = "san", value_name = "HOST_OR_IP")]
        sans: Vec<String>,
        /// Validity period in days.
        #[arg(long, default_value_t = 825)]
        days: u32,
        /// Overwrite existing cert.pem / key.pem.
        #[arg(long)]
        force: bool,
    },
}

#[derive(Args)]
struct Top {
    /// Uplink base URL [default: CHALDEA_URL, uplink.toml listen, else http://127.0.0.1:7575].
    #[arg(long, short = 'u', value_name = "URL")]
    url: Option<String>,

    /// Uplink API key [default: CHALDEA_API_KEY, or <config-dir>/top.key].
    #[arg(long, short = 'k', value_name = "KEY")]
    key: Option<String>,

    /// Custom PEM CA certificate for verifying a self-signed HTTPS Uplink [default: CHALDEA_CA_CERT].
    #[arg(long, value_name = "PATH")]
    ca_cert: Option<PathBuf>,

    /// Color theme (amber, midnight, obsidian, tokyo, synthwave, jade, nord, catppuccin, cyberpunk).
    #[arg(long, short = 't', value_name = "NAME")]
    theme: Option<String>,

    /// Pill endcap style (round or block).
    #[arg(long, value_name = "STYLE")]
    caps: Option<String>,

    /// Fetch one snapshot, render a single frame to stdout, and exit.
    #[arg(long)]
    once: bool,

    /// Render a synthetic two-node Spark cluster demo frame and exit.
    #[arg(long)]
    demo: bool,

    /// List available color themes and exit.
    #[arg(long)]
    themes: bool,

    /// Override terminal width (for --once or --demo).
    #[arg(long, value_name = "N")]
    cols: Option<usize>,

    /// Override terminal height (for --once or --demo).
    #[arg(long, value_name = "N")]
    rows: Option<usize>,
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

    /// Daemon log format: text (default) or json [env: CHALDEA_LOG_FORMAT].
    #[arg(long, value_name = "FORMAT")]
    log_format: Option<String>,

    /// Tracing log filter override (e.g. debug, info, warn, or a RUST_LOG directive).
    #[arg(long, value_name = "FILTER")]
    log_level: Option<String>,

    /// Reject unknown fields or newer schema_version in uplink.toml instead of warning.
    #[arg(long)]
    strict_config: bool,
}

#[derive(Subcommand)]
enum UplinkCommand {
    /// Stop the running server.
    Stop,
    /// Print whether Uplink is running and check its local `/api/health` endpoint.
    Status,
}

#[derive(Subcommand)]
enum KeyCommand {
    /// Create a key and print its secret once.
    New {
        /// A name to tell keys apart, such as the client that will hold it.
        #[arg(default_value = "default")]
        name: String,
        /// Privilege scope: read, control, or admin [default: admin].
        #[arg(long, default_value = "admin", value_name = "SCOPE")]
        scope: String,
        /// Optional lifetime from now (e.g. 24h, 7d, 90d, 3600s); omit for non-expiring.
        #[arg(long, value_name = "DURATION")]
        expires_in: Option<String>,
    },
    /// Replace a key's secret and print the new one once; the old secret stops working.
    Reset {
        /// The key to reset.
        #[arg(default_value = "default")]
        name: String,
        /// Optionally update the privilege scope (read, control, admin).
        #[arg(long, value_name = "SCOPE")]
        scope: Option<String>,
        /// Optionally set a new lifetime from now (e.g. 24h, 30d).
        #[arg(long, value_name = "DURATION", conflicts_with = "no_expiry")]
        expires_in: Option<String>,
        /// Clear any existing expiry so the key no longer expires.
        #[arg(long)]
        no_expiry: bool,
    },
    /// Change an existing key's privilege scope without rotating its secret.
    Scope {
        /// The key to update.
        name: String,
        /// New scope: read, control, or admin.
        scope: String,
    },
    /// Update or clear an existing key's expiry without rotating its secret.
    Expire {
        /// The key to update.
        name: String,
        /// New lifetime from now (e.g. 24h, 30d).
        #[arg(
            long,
            value_name = "DURATION",
            conflicts_with = "no_expiry",
            required_unless_present = "no_expiry"
        )]
        expires_in: Option<String>,
        /// Clear any existing expiry so the key no longer expires.
        #[arg(long)]
        no_expiry: bool,
    },
    /// List the keys' names, scopes, creation times, and expiry status.
    List,
    /// Remove a key; clients presenting it are refused from the next request.
    Revoke { name: String },
}

fn pid_file(state_dir: &Path) -> PathBuf {
    state_dir.join("uplink.pid")
}

fn log_file(state_dir: &Path) -> PathBuf {
    state_dir.join("uplink.log")
}

/// Extract Linux `/proc/<pid>/stat` field 22 (`starttime` in clock ticks since boot),
/// handling process names (`comm`) that contain spaces or parentheses (CR-7).
fn parse_proc_stat_starttime(stat: &str) -> Option<u64> {
    let (_, rest) = stat.rsplit_once(')')?;
    // Field 3 (`state`) is index 0 in `rest.split_whitespace()`, so field 22 is index 19.
    rest.split_whitespace().nth(19)?.parse::<u64>().ok()
}

fn proc_start_time(pid: i32) -> Option<u64> {
    let stat = fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    parse_proc_stat_starttime(&stat)
}

fn write_pid_file(state_dir: &Path) -> std::io::Result<()> {
    use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};

    config::ensure_private_dir_0700(state_dir)?;
    let pid = std::process::id() as i32;
    let content = match proc_start_time(pid) {
        Some(start) => format!("{pid} {start}\n"),
        None => format!("{pid}\n"),
    };
    let path = pid_file(state_dir);
    let mut file = fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .mode(0o600)
        .open(&path)?;
    file.write_all(content.as_bytes())?;
    let _ = fs::set_permissions(&path, fs::Permissions::from_mode(0o600));
    Ok(())
}

fn parse_pid_file_contents(raw: &str) -> Option<(i32, Option<u64>)> {
    let mut parts = raw.split_whitespace();
    let pid = parts.next()?.parse::<i32>().ok()?;
    let start = parts.next().and_then(|s| s.parse::<u64>().ok());
    Some((pid, start))
}

fn proc_matches_chaldea_uplink(pid: i32, expected_start: Option<u64>) -> bool {
    let Ok(name) = fs::read_to_string(format!("/proc/{pid}/comm")) else {
        return false;
    };
    if name.trim() != "chaldea" {
        return false;
    }
    if let Some(expected) = expected_start
        && proc_start_time(pid) != Some(expected)
    {
        return false;
    }
    // Note: intentionally do NOT compare `/proc/<pid>/exe` against `std::env::current_exe()`
    // of the calling CLI (Q-1): operators routinely run `uplink status`/`stop` from a build
    // tree binary while the daemon runs from `~/.local/bin/chaldea`. Checking `/proc/<pid>/comm`
    // plus the 64-bit boot-relative `starttime` already defeats PID reuse.
    // For legacy plain-PID files without a recorded start time, also confirm `uplink` in cmdline
    // so `chaldea top` or `chaldea doctor` can never be signalled on PID reuse.
    if expected_start.is_none()
        && let Ok(cmdline) = fs::read(format!("/proc/{pid}/cmdline"))
    {
        let has_uplink = cmdline.split(|&b| b == 0).any(|arg| arg == b"uplink");
        if !has_uplink {
            return false;
        }
    }
    true
}

/// The process the pid file names, when it is verified to be the live `chaldea uplink` daemon (CR-7).
fn running_pid(state_dir: &Path) -> Option<i32> {
    let raw = fs::read_to_string(pid_file(state_dir)).ok()?;
    let (pid, expected_start) = parse_pid_file_contents(&raw)?;
    proc_matches_chaldea_uplink(pid, expected_start).then_some(pid)
}

fn key(directory: &Path, command: KeyCommand) -> Result<(), Failure> {
    let mut keys = Keys::open(directory)?;
    let now_secs = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs());
    match command {
        KeyCommand::New {
            name,
            scope,
            expires_in,
        } => {
            let parsed_scope = keys::KeyScope::parse(&scope)?;
            let expires_at = expires_in
                .as_deref()
                .map(|raw| {
                    keys::parse_duration_secs(raw).and_then(|secs| {
                        now_secs
                            .checked_add(secs)
                            .ok_or_else(|| "key expiry timestamp overflow".into())
                    })
                })
                .transpose()?;
            let secret = keys.create_with_options(&name, parsed_scope, expires_at)?;
            let exp_note = expires_at
                .map(|ts| format!(", expires {ts}"))
                .unwrap_or_default();
            eprintln!(
                "created key {name} (scope: {}{exp_note}) in {}; this is the only time its secret is shown:",
                parsed_scope.as_str(),
                keys.path().display()
            );
            println!("{secret}");
        }
        KeyCommand::Reset {
            name,
            scope,
            expires_in,
            no_expiry,
        } => {
            let parsed_scope = scope.as_deref().map(keys::KeyScope::parse).transpose()?;
            let expiry_update = if no_expiry {
                Some(None)
            } else if let Some(raw) = expires_in.as_deref() {
                let secs = keys::parse_duration_secs(raw)?;
                let ts = now_secs
                    .checked_add(secs)
                    .ok_or("key expiry timestamp overflow")?;
                Some(Some(ts))
            } else {
                None
            };
            let secret = keys.reset_with_options(&name, parsed_scope, expiry_update)?;
            eprintln!(
                "reset key {name}: its previous secret no longer works. This is the only time \
                 the new one is shown:"
            );
            println!("{secret}");
        }
        KeyCommand::Scope { name, scope } => {
            let parsed_scope = keys::KeyScope::parse(&scope)?;
            keys.set_scope(&name, parsed_scope)?;
            eprintln!("updated key {name} scope to {}", parsed_scope.as_str());
        }
        KeyCommand::Expire {
            name,
            expires_in,
            no_expiry,
        } => {
            let new_expiry = if no_expiry {
                None
            } else {
                let raw = expires_in
                    .as_deref()
                    .ok_or("pass `--expires-in <DURATION>` or `--no-expiry`")?;
                let secs = keys::parse_duration_secs(raw)?;
                Some(
                    now_secs
                        .checked_add(secs)
                        .ok_or("key expiry timestamp overflow")?,
                )
            };
            keys.set_expiry(&name, new_expiry)?;
            match new_expiry {
                Some(ts) => eprintln!("updated key {name} expiry to {ts} (unix seconds)"),
                None => eprintln!("cleared expiry for key {name} (never expires)"),
            }
        }
        KeyCommand::List => {
            if keys.entries().is_empty() {
                eprintln!("no keys; create one with `chaldea key new`");
            }
            for entry in keys.entries() {
                let expiry = match entry.expires_at {
                    Some(ts) if entry.is_expired_at(now_secs) => format!("EXPIRED ({ts})"),
                    Some(ts) => format!("expires {ts}"),
                    None => "never".to_owned(),
                };
                println!(
                    "{}\tscope={}\tcreated {}\texpiry={expiry}",
                    entry.name,
                    entry.scope.as_str(),
                    entry.created
                );
            }
        }
        KeyCommand::Revoke { name } => {
            keys.revoke(&name)?;
            eprintln!("revoked key {name}");
        }
    }
    Ok(())
}

/// Maximum grace for the main `/api/*` server after SIGTERM/Ctrl-C (SSE streams keep it open).
const MAIN_SHUTDOWN_GRACE: Duration = Duration::from_secs(2);
/// Maximum grace for the `[openai]` pass-through router to drain active inference streams.
const OPENAI_SHUTDOWN_GRACE: Duration = Duration::from_secs(10);
/// `chaldea uplink stop` patience: strictly exceeds `MAIN_SHUTDOWN_GRACE + OPENAI_SHUTDOWN_GRACE`
/// (plus thread-join margin) so draining OpenAI streams never causes `uplink stop` or `update` to fail.
const STOP_CLI_PATIENCE: Duration = Duration::from_secs(16);

fn stop(state_dir: &Path) -> Result<(), Failure> {
    let Some(pid) = running_pid(state_dir) else {
        return Err("no uplink is running".into());
    };
    if pid == std::process::id() as i32 {
        return Err("pid file points to this process; refusing to signal self".into());
    }
    // SAFETY: kill only sends a signal to the process the pid file names.
    if unsafe { libc::kill(pid, libc::SIGTERM) } != 0 {
        return Err(format!(
            "cannot signal pid {pid}: {}",
            std::io::Error::last_os_error()
        )
        .into());
    }
    let deadline = std::time::Instant::now() + STOP_CLI_PATIENCE;
    while std::time::Instant::now() < deadline {
        if running_pid(state_dir) != Some(pid) {
            eprintln!("uplink (pid {pid}) stopped");
            return Ok(());
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    Err(format!(
        "uplink (pid {pid}) did not stop within {} s",
        STOP_CLI_PATIENCE.as_secs()
    )
    .into())
}

fn local_health_url(listen: &str, use_tls: bool) -> String {
    let host_port = listen
        .strip_prefix("0.0.0.0:")
        .map(|p| format!("127.0.0.1:{p}"))
        .or_else(|| listen.strip_prefix("[::]:").map(|p| format!("[::1]:{p}")))
        .unwrap_or_else(|| listen.to_owned());
    let scheme = if use_tls { "https" } else { "http" };
    format!("{scheme}://{host_port}")
}

fn tls_cmd(directory: &Path, command: TlsCommand) -> Result<(), Failure> {
    match command {
        TlsCommand::Init { sans, days, force } => {
            let cert = tls::generate_self_signed(directory, &sans, days, force)?;
            println!("generated local CA, server certificate, and private key (mode 0600):");
            println!(
                "  ca:     {}  (public trust anchor — copy to remote clients / Aurora host)",
                cert.ca_path.display()
            );
            println!("  cert:   {}", cert.cert_path.display());
            println!("  key:    {}", cert.key_path.display());
            println!("  SANs:   {}", cert.sans.join(", "));
            println!("  SHA256: {}", cert.sha256_fingerprint);
            println!("\nAdd to {}/uplink.toml:", directory.display());
            println!("[tls]");
            println!("cert = \"{}\"", cert.cert_path.display());
            println!("key = \"{}\"", cert.key_path.display());
            println!("\nClients:");
            println!(
                "  chaldea top --url https://<host>:7575 --ca-cert {}",
                cert.ca_path.display()
            );
            println!(
                "  Aurora (Node/SvelteKit): NODE_EXTRA_CA_CERTS={}",
                cert.ca_path.display()
            );
        }
    }
    Ok(())
}

fn service_cmd(directory: &Path, state_dir: &Path, command: ServiceCommand) -> Result<(), Failure> {
    let config = Config::load(directory)?;
    let registry = services::ServiceRegistry::open(
        config.comfy.as_ref(),
        &config.services,
        state_dir.to_path_buf(),
    );
    match command {
        ServiceCommand::List => {
            let list = registry.list_configs();
            if list.is_empty() {
                eprintln!(
                    "no services registered; add [[service]] to uplink.toml or run `chaldea service add`"
                );
                return Ok(());
            }
            for item in list {
                let c = &item.config;
                println!(
                    "{}\t{}\t{}\t{}\t{}\t{}",
                    c.id,
                    item.source,
                    c.driver.as_str(),
                    c.kind.as_str(),
                    services::effective_node(c),
                    c.url
                );
            }
        }
        ServiceCommand::Add(args) => {
            let ServiceAddArgs {
                id,
                url,
                driver,
                kind,
                category,
                node,
                name,
                container,
                unit,
                system_unit,
                start,
                stop,
                log,
                health_path,
                warn_overlap,
            } = *args;
            let driver = match driver.to_ascii_lowercase().as_str() {
                "docker" => config::ServiceDriver::Docker,
                "systemd" => config::ServiceDriver::Systemd,
                "command" => config::ServiceDriver::Command,
                "monitor" => config::ServiceDriver::Monitor,
                other => {
                    return Err(format!(
                        "invalid --driver '{other}' (expected docker, systemd, command, or monitor)"
                    )
                    .into());
                }
            };
            let kind = match kind.to_ascii_lowercase().as_str() {
                "http" => config::ServiceKind::Http,
                "comfy" => config::ServiceKind::Comfy,
                other => {
                    return Err(format!("invalid --kind '{other}' (expected http or comfy)").into());
                }
            };
            let cfg = config::ServiceConfig {
                id,
                name,
                kind,
                category,
                driver,
                node,
                url,
                health_path,
                container,
                unit,
                systemd_user: !system_unit,
                start,
                stop,
                log,
                warn_on_flare_overlap: warn_overlap,
                ..config::ServiceConfig::default()
            };
            match registry.register_dynamic(cfg, true) {
                Ok(reg) => {
                    println!(
                        "registered service '{}' (driver={}, node={}, url={}) in {}/services.json",
                        reg.config.id,
                        reg.config.driver.as_str(),
                        services::effective_node(&reg.config),
                        reg.config.url,
                        state_dir.display()
                    );
                }
                Err(
                    services::ServiceError::BadRequest(e)
                    | services::ServiceError::Conflict(e)
                    | services::ServiceError::NotFound(e)
                    | services::ServiceError::Internal(e),
                ) => return Err(e.into()),
            }
        }
        ServiceCommand::Rm { id } => match registry.deregister_dynamic(&id) {
            Ok(removed) => {
                println!("removed service '{}'", removed.id);
            }
            Err(
                services::ServiceError::BadRequest(e)
                | services::ServiceError::Conflict(e)
                | services::ServiceError::NotFound(e)
                | services::ServiceError::Internal(e),
            ) => return Err(e.into()),
        },
    }
    Ok(())
}

fn status(directory: &Path, state_dir: &Path) -> Result<ExitCode, Failure> {
    let Some(pid) = running_pid(state_dir) else {
        eprintln!("uplink is not running");
        return Ok(ExitCode::from(3));
    };
    let cfg = match Config::load(directory) {
        Ok(cfg) => cfg,
        Err(err) => {
            eprintln!(
                "warning: cannot load {}: {err}",
                directory.join("uplink.toml").display()
            );
            Config::default()
        }
    };
    let listen = cfg.listen;
    let ca_cert = cfg.tls.as_ref().map(|t| tls::default_ca_for(&t.cert));
    println!(
        "uplink is running (pid {pid}, listen {listen}, tls {}, log {})",
        if cfg.tls.is_some() { "on" } else { "off" },
        log_file(state_dir).display()
    );
    let url = local_health_url(&listen, cfg.tls.is_some());
    let mut healthy = false;
    match tui::client::UplinkClient::new_with_ca(&url, String::new(), ca_cert) {
        Ok(client) => match tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
        {
            Ok(rt) => match rt.block_on(client.get_json("/api/health")) {
                Ok(health) => {
                    let status_str = health["status"].as_str().unwrap_or("unknown");
                    let ver = health["version"].as_str().unwrap_or("?");
                    let raw_flare = health["flare"]["version"].as_str().unwrap_or("unknown");
                    let flare = raw_flare.strip_prefix("flare ").unwrap_or(raw_flare);
                    let stream = &health["metrics_stream"];
                    let alive = stream["alive"].as_bool().unwrap_or(false);
                    let samples = stream["samples"].as_u64().unwrap_or(0);
                    let restarts = stream["restarts"].as_u64().unwrap_or(0);
                    println!(
                        "health: {status_str} (chaldea {ver}, flare {flare}, metrics stream {}, {samples} samples, {restarts} restarts)",
                        if alive { "alive" } else { "down" }
                    );
                    if let Some(err) = stream["last_error"].as_str() {
                        println!("last stream error: {err}");
                    }
                    healthy = health["healthy"]
                        .as_bool()
                        .unwrap_or(status_str == "ok" && alive);
                }
                Err(err) => {
                    eprintln!("health check ({url}/api/health) failed: {err}");
                }
            },
            Err(err) => eprintln!("health check runtime error: {err}"),
        },
        Err(err) => eprintln!("health check client error ({url}): {err}"),
    }
    Ok(if healthy {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    })
}

fn resolve_log_format(explicit: Option<&str>) -> Result<observability::LogFormat, Failure> {
    if let Some(raw) = explicit {
        return observability::LogFormat::parse(raw).map_err(Into::into);
    }
    if let Ok(env_val) = std::env::var("CHALDEA_LOG_FORMAT")
        && !env_val.trim().is_empty()
    {
        return observability::LogFormat::parse(&env_val).map_err(Into::into);
    }
    Ok(observability::LogFormat::Text)
}

/// Start this executable again without `--detach`, detached from the terminal.
fn detach(config_dir: Option<&Path>, state_dir: &Path, uplink: &Uplink) -> Result<(), Failure> {
    // Validate logging and strict config options up front so bad flags fail fast before spawning.
    let resolved_format = resolve_log_format(uplink.log_format.as_deref())?;
    observability::build_env_filter(uplink.log_level.as_deref())?;
    let cfg_dir_owned = config_dir
        .map(Path::to_path_buf)
        .unwrap_or_else(config::default_directory);
    if uplink.strict_config {
        Config::load_strict(&cfg_dir_owned)?;
    }
    if let Some(pid) = running_pid(state_dir) {
        return Err(format!("uplink is already running (pid {pid})").into());
    }
    config::ensure_private_dir_0700(state_dir)?;
    let log_path = log_file(state_dir);
    let cfg = Config::load(&cfg_dir_owned).unwrap_or_default();
    let retention = cfg.retention.clone();
    let listen = uplink.listen.clone().unwrap_or_else(|| cfg.listen.clone());
    audit::rotate_generations_sync(
        &log_path,
        retention.log_max_bytes,
        retention.log_keep_files,
        0,
    );
    let log = fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&log_path)?;
    let mut command = std::process::Command::new(std::env::current_exe()?);
    if let Some(dir) = config_dir {
        command.arg("--config-dir").arg(dir);
    }
    command.arg("uplink");
    if let Some(listen) = &uplink.listen {
        command.arg("--listen").arg(listen);
    }
    if let Some(flare) = &uplink.flare {
        command.arg("--flare").arg(flare);
    }
    if let Some(cluster) = &uplink.cluster {
        command.arg("--cluster").arg(cluster);
    }
    command.arg("--log-format").arg(resolved_format.as_str());
    if let Some(level) = &uplink.log_level {
        command.arg("--log-level").arg(level);
    }
    if uplink.strict_config {
        command.arg("--strict-config");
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
    let child_pid = child.id() as i32;
    let probe_addr = listen
        .strip_prefix("0.0.0.0:")
        .map(|p| format!("127.0.0.1:{p}"))
        .or_else(|| listen.strip_prefix("[::]:").map(|p| format!("[::1]:{p}")))
        .unwrap_or_else(|| listen.clone());
    // Poll PID registration + listening socket up to 10s instead of sleeping a fixed 800ms (CR-6):
    // fast startups return in ~100–200ms while slow `flare --version` + bind failures are caught.
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    let mut ready = false;
    while std::time::Instant::now() < deadline {
        if let Some(status) = child.try_wait()? {
            let text = fs::read_to_string(&log_path).unwrap_or_default();
            let tail: Vec<&str> = text.lines().rev().take(5).collect();
            for line in tail.iter().rev() {
                eprintln!("{line}");
            }
            return Err(format!(
                "uplink did not start ({status}); see {}",
                log_path.display()
            )
            .into());
        }
        if running_pid(state_dir) == Some(child_pid) {
            use std::net::ToSocketAddrs;
            let reachable = probe_addr
                .to_socket_addrs()
                .ok()
                .and_then(|mut it| it.next())
                .is_some_and(|sock| {
                    std::net::TcpStream::connect_timeout(&sock, Duration::from_millis(150)).is_ok()
                });
            if reachable {
                ready = true;
                break;
            }
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    if !ready {
        let text = fs::read_to_string(&log_path).unwrap_or_default();
        let tail: Vec<&str> = text.lines().rev().take(5).collect();
        for line in tail.iter().rev() {
            eprintln!("{line}");
        }
        return Err(format!(
            "uplink (pid {child_pid}) did not bind {listen} within 10 s; see {} (`chaldea uplink stop` ends it)",
            log_path.display()
        )
        .into());
    }
    eprintln!(
        "uplink runs in the background (pid {}); output in {}; `chaldea uplink stop` ends it",
        child.id(),
        log_path.display()
    );
    Ok(())
}

/// Supervise a long-lived background task: catches panics and unexpected exits, logs them,
/// and restarts with bounded exponential backoff (1s..30s) so no telemetry/watcher loop can
/// die silently (CR-15). Dropping or aborting the returned handle aborts the active child task.
fn spawn_supervised<F, Fut>(
    name: &'static str,
    self_metrics: Arc<observability::SelfMetrics>,
    mut factory: F,
) -> tokio::task::JoinHandle<()>
where
    F: FnMut() -> Fut + Send + 'static,
    Fut: std::future::Future<Output = ()> + Send + 'static,
{
    struct AbortOnDrop(tokio::task::JoinHandle<()>);
    impl Drop for AbortOnDrop {
        fn drop(&mut self) {
            self.0.abort();
        }
    }
    tokio::spawn(async move {
        let mut backoff = Duration::from_secs(1);
        loop {
            let started = std::time::Instant::now();
            let mut inner = AbortOnDrop(tokio::spawn(factory()));
            let result = (&mut inner.0).await;
            if started.elapsed() >= Duration::from_secs(60) {
                backoff = Duration::from_secs(1);
            }
            match result {
                Ok(()) => {
                    self_metrics.record_supervised_restart(name);
                    tracing::warn!(
                        task = name,
                        outcome = "exited",
                        backoff_secs = backoff.as_secs(),
                        "supervised background task exited unexpectedly; restarting"
                    );
                }
                Err(err) if err.is_cancelled() => break,
                Err(err) => {
                    self_metrics.record_supervised_restart(name);
                    tracing::error!(
                        task = name,
                        outcome = "panicked",
                        error = %err,
                        backoff_secs = backoff.as_secs(),
                        "supervised background task panicked; restarting"
                    );
                }
            }
            tokio::time::sleep(backoff).await;
            backoff = (backoff * 2).min(Duration::from_secs(30));
        }
    })
}

async fn shutdown_signal() {
    let mut terminate =
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).expect("SIGTERM");
    tokio::select! {
        _ = tokio::signal::ctrl_c() => {}
        _ = terminate.recv() => {}
    }
}

async fn serve(directory: PathBuf, state_dir: PathBuf, uplink: Uplink) -> Result<(), Failure> {
    let log_format = resolve_log_format(uplink.log_format.as_deref())?;
    observability::init_logging(log_format, uplink.log_level.as_deref())?;

    let report = Config::load_with_report(&directory)?;
    if uplink.strict_config && !report.warnings.is_empty() {
        return Err(format!(
            "{}: {}",
            directory.join("uplink.toml").display(),
            report.warnings.join("; ")
        )
        .into());
    }
    if !report.unknown_fields.is_empty() {
        tracing::warn!(
            unknown_fields = ?report.unknown_fields,
            "unknown field(s) in uplink.toml ignored for forward-compatibility"
        );
    }
    if let Some(ver) = report.config.schema_version
        && ver > config::CURRENT_SCHEMA_VERSION
    {
        tracing::warn!(
            schema_version = ver,
            supported_schema_version = config::CURRENT_SCHEMA_VERSION,
            "uplink.toml declares a newer schema_version than this Uplink supports"
        );
    }
    let config_warnings = report.warnings;
    let mut config = report.config;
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
    if !keys.has_active_key() {
        tracing::warn!(
            keys_path = %keys.path().display(),
            "all API keys are expired; create a new key with `chaldea key new <name>` or reactivate one with `chaldea key expire <name> --no-expiry`"
        );
    }
    if let Some(pid) = running_pid(&state_dir)
        && pid != std::process::id() as i32
    {
        return Err(format!("uplink is already running (pid {pid})").into());
    }
    let wire = orbit::OrbitWire {
        orbit_config: config.orbit_config.clone(),
        controller_key: config.orbit_key.clone(),
        cluster: config.cluster.clone(),
        protocol_version: config.orbit_protocol_version,
    };
    let flare = flare::Flare {
        program: config.flare.clone(),
        cluster: config.cluster.clone(),
        environment: Vec::new(),
        backend: config.orbit_backend,
        wire: Some(wire),
    };
    let version = flare.version().await;
    if version.is_none() {
        tracing::warn!(
            program = %flare.program.display(),
            "flare --version did not run; set flare in uplink.toml or pass --flare"
        );
    }
    let tls_acceptor = config.tls.as_ref().map(tls::load_acceptor).transpose()?;
    let listener = tokio::net::TcpListener::bind(&config.listen)
        .await
        .map_err(|error| format!("cannot listen on {}: {error}", config.listen))?;
    let address = listener.local_addr()?;
    if tls_acceptor.is_none() && !address.ip().is_loopback() {
        tracing::warn!(
            listen = %address,
            "listening beyond loopback without TLS; configure [tls] (see `chaldea tls init`) or keep on a trusted network"
        );
    }
    config::ensure_private_dir_0700(&state_dir)?;
    write_pid_file(&state_dir)?;

    let self_metrics = Arc::new(observability::SelfMetrics::default());
    let store = Arc::new(metrics::Store::new());
    let mut supervised_tasks: Vec<tokio::task::JoinHandle<()>> = Vec::new();
    {
        let flare = flare.clone();
        let store = store.clone();
        supervised_tasks.push(spawn_supervised(
            "metrics",
            self_metrics.clone(),
            move || metrics::supervise(flare.clone(), store.clone()),
        ));
    }
    {
        let flare = flare.clone();
        let store = store.clone();
        let prom_url = config.flare_metrics_url.clone();
        let orbit_cfg = config.orbit_config.clone();
        supervised_tasks.push(spawn_supervised("prom", self_metrics.clone(), move || {
            prom::supervise(
                flare.clone(),
                store.clone(),
                prom_url.clone(),
                orbit_cfg.clone(),
            )
        }));
    }
    let local_stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let local_sampler = metrics::spawn_local_sampler(store.clone(), local_stop.clone());
    if config.ssh.enabled {
        let ssh_cfg = config.ssh.clone();
        let store = store.clone();
        supervised_tasks.push(spawn_supervised("ssh", self_metrics.clone(), move || {
            ssh::supervise(ssh_cfg.clone(), store.clone())
        }));
    }
    if let Some(comfy_cfg) = config.comfy.clone() {
        let store = store.clone();
        supervised_tasks.push(spawn_supervised("comfy", self_metrics.clone(), move || {
            comfy::supervise(comfy_cfg.clone(), store.clone())
        }));
    }
    let orbit_config = config
        .ssh
        .orbit_config
        .clone()
        .or_else(|| config.orbit_config.clone());
    let app = Arc::new(
        api::App::new(
            config,
            flare,
            store.clone(),
            keys,
            version,
            state_dir.clone(),
        )
        .with_self_metrics(self_metrics.clone())
        .with_config_warnings(config_warnings),
    );
    maint::resume_pending_verification(app.clone());
    {
        let services = app.services.clone();
        let orbit_cfg = orbit_config.clone();
        let store = store.clone();
        supervised_tasks.push(spawn_supervised(
            "services",
            self_metrics.clone(),
            move || services::supervise(services.clone(), orbit_cfg.clone(), store.clone()),
        ));
    }
    {
        let app_c = app.clone();
        supervised_tasks.push(spawn_supervised(
            "exit_watcher",
            self_metrics.clone(),
            move || control::run_exit_watcher(app_c.clone()),
        ));
    }
    {
        let app_q = app.clone();
        supervised_tasks.push(spawn_supervised(
            "quiet_hours",
            self_metrics.clone(),
            move || quiet_hours::supervise(app_q.clone()),
        ));
    }
    if app.config.ups.enabled {
        let app_u = app.clone();
        supervised_tasks.push(spawn_supervised("ups", self_metrics.clone(), move || {
            ups::supervise(app_u.clone())
        }));
    }
    for warn in gateway::validate_hooks(&app.config.gateway_hooks) {
        tracing::warn!(warning = %warn, "gateway hook validation warning");
    }
    if app.config.gateway_hooks.iter().any(|h| h.enabled) {
        let app_g = app.clone();
        supervised_tasks.push(spawn_supervised(
            "gateway_watcher",
            self_metrics.clone(),
            move || gateway::run_watcher(app_g.clone()),
        ));
    }
    if app.config.openai.enabled
        && app.config.openai.hotswap.enabled
        && app
            .config
            .openai
            .hotswap
            .idle_return_group
            .as_deref()
            .is_some_and(|s| !s.trim().is_empty())
    {
        let app_h = app.clone();
        supervised_tasks.push(spawn_supervised(
            "openai_hotswap_idle",
            self_metrics.clone(),
            move || openai::run_idle_return_watchdog(app_h.clone()),
        ));
    }
    let (shutdown_tx, mut shutdown_rx) = tokio::sync::watch::channel(false);
    let shutdown_tx = Arc::new(shutdown_tx);
    let signal_tx = shutdown_tx.clone();
    let signal_task = tokio::spawn(async move {
        shutdown_signal().await;
        let _ = signal_tx.send(true);
    });
    let mut graceful_rx = shutdown_rx.clone();
    let openai_server = if app.config.openai.enabled {
        let openai_listen = app.config.openai.listen.clone();
        let openai_listener = tokio::net::TcpListener::bind(&openai_listen)
            .await
            .map_err(|error| format!("cannot listen on OpenAI router {openai_listen}: {error}"))?;
        let openai_addr = openai_listener
            .local_addr()
            .map(|a| a.to_string())
            .unwrap_or_else(|_| openai_listen.clone());
        let key_count = openai::configured_key_count(&app.config.openai);
        let auth_mode = if app.config.openai.require_auth {
            format!("bearer ({key_count} key(s))")
        } else {
            "open".to_owned()
        };
        tracing::info!(
            listen = %openai_addr,
            auth = %auth_mode,
            "serving OpenAI router"
        );
        if app.config.openai.require_auth && key_count == 0 {
            tracing::warn!(
                "openai.require_auth is true but 0 API keys are configured (set api_keys or api_key_env); all /v1/* requests will return 503"
            );
        }
        let openai_router = openai::router(app.clone());
        let mut openai_shutdown_rx = shutdown_rx.clone();
        Some(tokio::spawn(async move {
            let _ = axum::serve(openai_listener, openai_router)
                .with_graceful_shutdown(async move {
                    let _ = openai_shutdown_rx.wait_for(|&stopped| stopped).await;
                })
                .await;
        }))
    } else {
        None
    };
    let app_shutdown = app.clone();
    let router = api::router(app);
    let serve_result: Result<(), Failure> = if let Some(acceptor) = tls_acceptor {
        tracing::info!(
            listen = %address,
            scheme = "https",
            tls = true,
            log_format = log_format.as_str(),
            "uplink serving API"
        );
        match tls::TlsListener::new_with_shutdown(listener, acceptor, Some(shutdown_tx.clone())) {
            Ok(tls_listener) => {
                let server = axum::serve(tls_listener, router).with_graceful_shutdown(async move {
                    let _ = graceful_rx.wait_for(|&stopped| stopped).await;
                });
                tokio::select! {
                    result = server => result.map_err(Into::into),
                    _ = async {
                        let _ = shutdown_rx.wait_for(|&stopped| stopped).await;
                        tokio::time::sleep(MAIN_SHUTDOWN_GRACE).await;
                    } => Ok(()),
                }
            }
            Err(err) => Err(err.into()),
        }
    } else {
        tracing::info!(
            listen = %address,
            scheme = "http",
            tls = false,
            log_format = log_format.as_str(),
            "uplink serving API"
        );
        let server = axum::serve(listener, router).with_graceful_shutdown(async move {
            let _ = graceful_rx.wait_for(|&stopped| stopped).await;
        });
        tokio::select! {
            result = server => result.map_err(Into::into),
            // Open event streams would hold a graceful shutdown open; bound by MAIN_SHUTDOWN_GRACE.
            _ = async {
                let _ = shutdown_rx.wait_for(|&stopped| stopped).await;
                tokio::time::sleep(MAIN_SHUTDOWN_GRACE).await;
            } => Ok(()),
        }
    };
    let _ = shutdown_tx.send(true);
    signal_task.abort();
    // Drain OpenAI streaming responses AND give any in-flight control operation a short window
    // to settle concurrently within OPENAI_SHUTDOWN_GRACE (strictly below STOP_CLI_PATIENCE).
    let op_drain = async {
        let deadline = std::time::Instant::now() + Duration::from_secs(3);
        while app_shutdown.control.running().is_some() && std::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    };
    let openai_drain = async {
        if let Some(mut task) = openai_server
            && tokio::time::timeout(OPENAI_SHUTDOWN_GRACE, &mut task)
                .await
                .is_err()
        {
            task.abort();
        }
    };
    tokio::join!(op_drain, openai_drain);
    app_shutdown.control.mark_shutdown_interrupted();
    app_shutdown.maint.mark_shutdown_interrupted();
    app_shutdown.flare_update.mark_shutdown_interrupted();
    app_shutdown.catalog.mark_shutdown_interrupted();
    for task in supervised_tasks {
        task.abort();
    }
    local_stop.store(true, std::sync::atomic::Ordering::Relaxed);
    let _ = local_sampler.join();
    let _ = fs::remove_file(pid_file(&state_dir));
    tracing::info!("uplink stopped");
    serve_result
}

fn run(cli: Cli) -> Result<ExitCode, Failure> {
    let state_dir = config::state_directory_for(cli.config_dir.as_deref());
    let directory = cli
        .config_dir
        .clone()
        .unwrap_or_else(config::default_directory);
    match cli.command {
        Command::Key { command } => {
            key(&directory, command)?;
            Ok(ExitCode::SUCCESS)
        }
        Command::Tls { command } => {
            tls_cmd(&directory, command)?;
            Ok(ExitCode::SUCCESS)
        }
        Command::Service { command } => {
            service_cmd(&directory, &state_dir, command)?;
            Ok(ExitCode::SUCCESS)
        }
        Command::Init(args) => {
            init::run_init(
                &directory,
                init::InitOptions {
                    yes: args.yes,
                    force: args.force,
                    tls: args.tls,
                    install_systemd: args.install_systemd,
                    install_purge: args.install_purge,
                    install_spark_update: args.install_spark_update,
                    install_comfy: args.install_comfy,
                    comfy_nodes: args.comfy_nodes,
                    notify_url: args.notify_url,
                    listen: args.listen,
                    cluster: args.cluster,
                    topology: args.topology,
                    models_dir: args.models_dir,
                    cores_dir: args.cores_dir,
                    public_host: args.public_host,
                },
            )?;
            Ok(ExitCode::SUCCESS)
        }
        Command::Config { command } => {
            match command {
                None => config_tui::run_interactive(&directory)?,
                Some(ConfigCommand::Show) => config_tui::run_show(&directory)?,
                Some(ConfigCommand::Path) => config_tui::run_path(&directory)?,
                Some(ConfigCommand::Set { key, value }) => {
                    config_tui::run_set(&directory, &key, &value)?;
                }
            }
            Ok(ExitCode::SUCCESS)
        }
        Command::Doctor { json, fix } => {
            let ok = init::run_doctor(&directory, &state_dir, json, fix)?;
            Ok(if ok {
                ExitCode::SUCCESS
            } else {
                ExitCode::FAILURE
            })
        }
        Command::Uninstall { purge_config, yes } => {
            init::run_uninstall(
                &directory,
                &state_dir,
                init::UninstallOptions { purge_config, yes },
            )?;
            Ok(ExitCode::SUCCESS)
        }
        Command::Update(args) => {
            run_self_update(&directory, args)?;
            Ok(ExitCode::SUCCESS)
        }
        Command::Backup(args) => {
            let report = backup::run_backup(
                &directory,
                &state_dir,
                backup::BackupOptions {
                    output: args.output,
                    include_history: args.include_history,
                    force: args.force,
                },
            )?;
            for w in &report.warnings {
                eprintln!("warning: {w}");
            }
            println!(
                "Backup written (mode 0600): {}",
                report.output_path.display()
            );
            println!(
                "  files: {} ({} bytes raw, {} bytes compressed, history={})",
                report.file_count,
                report.total_bytes,
                report.compressed_bytes,
                report.include_history
            );
            Ok(ExitCode::SUCCESS)
        }
        Command::Restore(args) => {
            let pid = running_pid(&state_dir);
            let archive_display = args.archive.display().to_string();
            let report = backup::run_restore(
                &directory,
                &state_dir,
                pid,
                backup::RestoreOptions {
                    archive: args.archive,
                    force: args.force,
                    dry_run: args.dry_run,
                },
            )?;
            if report.dry_run {
                println!(
                    "Dry-run verified: {} ({} v{}, created_at={}, host={}, {} files)",
                    archive_display,
                    report.manifest.format,
                    report.manifest.version,
                    report.manifest.created_at,
                    report.manifest.hostname,
                    report.restored_files.len()
                );
                for f in &report.restored_files {
                    println!("  + {f}");
                }
                if !report.existing_conflicts.is_empty() {
                    println!(
                        "  would overwrite {} existing file(s) (pass --force to apply; .bak snapshot created automatically):",
                        report.existing_conflicts.len()
                    );
                    for f in &report.existing_conflicts {
                        println!("    ! {f}");
                    }
                }
                if let Some(p) = report.uplink_running_pid {
                    println!(
                        "  note: chaldea uplink is currently running (pid {p}); stop it first or pass --force"
                    );
                }
            } else {
                println!(
                    "Restored {} file(s) from {} ({} backup, created_at={}, host={})",
                    report.restored_files.len(),
                    archive_display,
                    report.manifest.format,
                    report.manifest.created_at,
                    report.manifest.hostname
                );
                if let Some(bak) = &report.backup_dir {
                    println!("  previous files backed up to: {}", bak.display());
                }
                if let Some(p) = report.uplink_running_pid {
                    println!(
                        "  note: chaldea uplink is running (pid {p}); restart it so restored config/keys take effect"
                    );
                }
                println!("  next: run `chaldea doctor` to verify cluster readiness.");
            }
            Ok(ExitCode::SUCCESS)
        }
        Command::Top(top) => {
            tui::run(
                &directory,
                tui::TopOptions {
                    url: top.url,
                    key: top.key,
                    ca_cert: top.ca_cert,
                    theme: top.theme,
                    caps: top.caps,
                    once: top.once,
                    demo: top.demo,
                    list_themes: top.themes,
                    cols: top.cols,
                    rows: top.rows,
                },
            )?;
            Ok(ExitCode::SUCCESS)
        }
        Command::Uplink(uplink) => match uplink.command {
            Some(UplinkCommand::Stop) => {
                stop(&state_dir)?;
                Ok(ExitCode::SUCCESS)
            }
            Some(UplinkCommand::Status) => status(&directory, &state_dir),
            None if uplink.detach => {
                detach(cli.config_dir.as_deref(), &state_dir, &uplink)?;
                Ok(ExitCode::SUCCESS)
            }
            None => {
                tokio::runtime::Builder::new_multi_thread()
                    .worker_threads(2)
                    .enable_all()
                    .build()?
                    .block_on(serve(directory, state_dir, uplink))?;
                Ok(ExitCode::SUCCESS)
            }
        },
    }
}

fn is_chaldea_repo(dir: &Path) -> bool {
    let cargo = dir.join("uplink/Cargo.toml");
    let has_git = dir.join(".git").exists();
    if !has_git || !cargo.is_file() {
        return false;
    }
    fs::read_to_string(&cargo)
        .map(|s| s.contains("name = \"chaldea-uplink\""))
        .unwrap_or(false)
}

fn find_chaldea_repo(explicit: Option<&Path>) -> Result<PathBuf, Failure> {
    if let Some(p) = explicit {
        let canon = fs::canonicalize(p).unwrap_or_else(|_| p.to_path_buf());
        if is_chaldea_repo(&canon) {
            return Ok(canon);
        }
        return Err(format!(
            "'{}' is not a chaldea git checkout (expected .git and uplink/Cargo.toml)",
            p.display()
        )
        .into());
    }

    // 1. Check current working directory (or any parent via git rev-parse --show-toplevel).
    if let Ok(out) = std::process::Command::new("git")
        .args(["rev-parse", "--show-toplevel"])
        .output()
        && out.status.success()
    {
        let top = PathBuf::from(String::from_utf8_lossy(&out.stdout).trim());
        if is_chaldea_repo(&top) {
            return Ok(top);
        }
    }

    // 2. Fallback to the checkout this binary was originally compiled from.
    let manifest_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
    if let Some(parent) = manifest_dir.parent()
        && is_chaldea_repo(parent)
    {
        return Ok(parent.to_path_buf());
    }

    Err(
        "Not inside a chaldea git checkout. `cd` into your chaldea repo or pass `--repo /path/to/chaldea`."
            .into(),
    )
}

fn git_output(repo: &Path, args: &[&str]) -> Result<String, Failure> {
    let out = std::process::Command::new("git")
        .arg("-C")
        .arg(repo)
        .args(args)
        .output()?;
    if !out.status.success() {
        let stderr = String::from_utf8_lossy(&out.stderr).trim().to_owned();
        return Err(format!("git {} failed: {stderr}", args.join(" ")).into());
    }
    Ok(String::from_utf8_lossy(&out.stdout).trim().to_owned())
}

fn resolve_install_target(repo: &Path) -> PathBuf {
    let default_local = std::env::var_os("HOME")
        .map(|h| PathBuf::from(h).join(".local/bin/chaldea"))
        .unwrap_or_else(|| PathBuf::from("/usr/local/bin/chaldea"));
    if let Ok(exe) = std::env::current_exe() {
        let target_dir = repo.join("uplink/target");
        // If invoked directly from `target/release/chaldea`, install to `~/.local/bin/chaldea`;
        // otherwise atomically replace the installed executable in-place.
        if !exe.starts_with(&target_dir) {
            return exe;
        }
    }
    default_local
}

fn post_update_hints(config_dir: &Path) -> Vec<String> {
    if config_dir.join("uplink.toml").is_file() {
        vec![
            "Next steps:".to_owned(),
            "  • Review new optional features (non-destructive):  chaldea init".to_owned(),
            "  • Verify config & sync helper scripts/sudoers:     chaldea doctor  (or `chaldea doctor --fix`)"
                .to_owned(),
        ]
    } else {
        vec![
            "Next steps:".to_owned(),
            "  • Create initial configuration:                    chaldea init".to_owned(),
            "  • Verify environment:                              chaldea doctor".to_owned(),
        ]
    }
}

fn run_self_update(config_dir: &Path, args: UpdateArgs) -> Result<(), Failure> {
    use std::os::unix::fs::PermissionsExt;

    let repo = find_chaldea_repo(args.repo.as_deref())?;
    let before_sha = git_output(&repo, &["rev-parse", "--short", "HEAD"])?;
    println!("Chaldea repo: {} (HEAD {})", repo.display(), before_sha);

    let dirty = !git_output(&repo, &["status", "--porcelain"])?.is_empty();
    if dirty && !args.allow_dirty {
        return Err(
            "git working tree has uncommitted changes; commit/stash them or pass `--allow-dirty` to rebuild local changes."
                .into(),
        );
    }

    let after_sha = if dirty {
        println!("Working tree is dirty (--allow-dirty); skipping git pull.");
        before_sha.clone()
    } else {
        println!("Fetching & pulling latest from origin...");
        let status = std::process::Command::new("git")
            .arg("-C")
            .arg(&repo)
            .args(["pull", "--ff-only"])
            .status()?;
        if !status.success() {
            return Err("git pull --ff-only failed".into());
        }
        git_output(&repo, &["rev-parse", "--short", "HEAD"])?
    };

    let install_dest = resolve_install_target(&repo);
    let current_ver = env!("CHALDEA_VERSION");
    if !dirty && !args.force && before_sha == after_sha && current_ver.contains(&after_sha) {
        println!("Already up to date at {after_sha} (pass `--force` to rebuild anyway).");
        let _ = std::process::Command::new(&install_dest)
            .arg("--version")
            .status();
        return Ok(());
    }

    if before_sha != after_sha {
        println!("Updated git HEAD: {before_sha} -> {after_sha}");
    }

    let manifest = repo.join("uplink/Cargo.toml");
    println!("Building release binary ({})...", manifest.display());
    let build_status = std::process::Command::new("cargo")
        .args(["build", "--release", "--manifest-path"])
        .arg(&manifest)
        .status()?;
    if !build_status.success() {
        return Err("cargo build --release failed".into());
    }

    let built_bin = repo.join("uplink/target/release/chaldea");
    if !built_bin.is_file() {
        return Err(format!("expected built binary at {}", built_bin.display()).into());
    }
    if let Some(parent) = install_dest.parent() {
        fs::create_dir_all(parent)?;
    }
    // Atomic copy + chmod + rename so replacing a running binary never hits ETXTBSY.
    let tmp_dest = install_dest.with_extension(format!("new.{}", std::process::id()));
    fs::copy(&built_bin, &tmp_dest)?;
    fs::set_permissions(&tmp_dest, fs::Permissions::from_mode(0o755))?;
    fs::rename(&tmp_dest, &install_dest)?;
    println!("Installed: {}", install_dest.display());

    let mut restarted = false;
    if !args.no_restart {
        let active = std::process::Command::new("systemctl")
            .args(["--user", "is-active", "--quiet", "chaldea-uplink.service"])
            .status()
            .is_ok_and(|s| s.success());
        if active {
            println!("Restarting chaldea-uplink.service...");
            let rs = std::process::Command::new("systemctl")
                .args(["--user", "restart", "chaldea-uplink.service"])
                .status()?;
            if !rs.success() {
                return Err("systemctl --user restart chaldea-uplink.service failed".into());
            }
            restarted = true;
            std::thread::sleep(Duration::from_millis(800));
        }
    }

    let _ = std::process::Command::new(&install_dest)
        .arg("--version")
        .status();
    if restarted {
        let _ = std::process::Command::new(&install_dest)
            .args(["uplink", "status"])
            .status();
    }
    println!();
    for line in post_update_hints(config_dir) {
        println!("{line}");
    }
    Ok(())
}

fn main() -> ExitCode {
    match run(Cli::parse()) {
        Ok(code) => code,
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
        let cli = Cli::try_parse_from(["chaldea", "uplink", "status"]).unwrap();
        assert!(matches!(
            cli.command,
            Command::Uplink(Uplink {
                command: Some(UplinkCommand::Status),
                ..
            })
        ));
        assert!(Cli::try_parse_from(["chaldea", "uplink", "--detach", "stop"]).is_err());

        let cli = Cli::try_parse_from(["chaldea", "--config-dir", "/tmp/c", "key", "new"]).unwrap();
        assert_eq!(cli.config_dir, Some(PathBuf::from("/tmp/c")));
        assert!(matches!(
            cli.command,
            Command::Key { command: KeyCommand::New { ref name, .. } } if name == "default"
        ));
        assert!(Cli::try_parse_from(["chaldea", "key", "revoke"]).is_err());
        let cli = Cli::try_parse_from(["chaldea", "key", "reset", "aurora"]).unwrap();
        assert!(matches!(
            cli.command,
            Command::Key { command: KeyCommand::Reset { ref name, .. } } if name == "aurora"
        ));

        let cli = Cli::try_parse_from([
            "chaldea",
            "key",
            "new",
            "monitor",
            "--scope",
            "read",
            "--expires-in",
            "7d",
        ])
        .unwrap();
        assert!(matches!(
            cli.command,
            Command::Key {
                command: KeyCommand::New {
                    ref name,
                    ref scope,
                    ref expires_in,
                }
            } if name == "monitor" && scope == "read" && expires_in.as_deref() == Some("7d")
        ));
        let cli = Cli::try_parse_from(["chaldea", "key", "scope", "monitor", "control"]).unwrap();
        assert!(matches!(
            cli.command,
            Command::Key {
                command: KeyCommand::Scope { ref name, ref scope }
            } if name == "monitor" && scope == "control"
        ));
        let cli =
            Cli::try_parse_from(["chaldea", "key", "expire", "monitor", "--expires-in", "30d"])
                .unwrap();
        assert!(matches!(
            cli.command,
            Command::Key {
                command: KeyCommand::Expire {
                    ref name,
                    ref expires_in,
                    no_expiry: false,
                }
            } if name == "monitor" && expires_in.as_deref() == Some("30d")
        ));

        let cli = Cli::try_parse_from([
            "chaldea",
            "backup",
            "-o",
            "/tmp/b.tar.gz",
            "--include-history",
            "--force",
        ])
        .unwrap();
        assert!(matches!(
            cli.command,
            Command::Backup(BackupArgs {
                output: Some(ref p),
                include_history: true,
                force: true,
            }) if p == Path::new("/tmp/b.tar.gz")
        ));
        let cli =
            Cli::try_parse_from(["chaldea", "restore", "/tmp/b.tar.gz", "--dry-run"]).unwrap();
        assert!(matches!(
            cli.command,
            Command::Restore(RestoreArgs {
                ref archive,
                force: false,
                dry_run: true,
            }) if archive == Path::new("/tmp/b.tar.gz")
        ));
        let cli =
            Cli::try_parse_from(["chaldea", "key", "reset", "aurora", "--no-expiry"]).unwrap();
        assert!(matches!(
            cli.command,
            Command::Key {
                command: KeyCommand::Reset {
                    ref name,
                    no_expiry: true,
                    ..
                }
            } if name == "aurora"
        ));

        let cli = Cli::try_parse_from([
            "chaldea",
            "top",
            "--url",
            "http://192.0.2.11:7575",
            "--key",
            "chu_test",
            "--theme",
            "obsidian",
            "--once",
        ])
        .unwrap();
        let Command::Top(top) = cli.command else {
            panic!("expected top")
        };
        assert_eq!(top.url.as_deref(), Some("http://192.0.2.11:7575"));
        assert_eq!(top.key.as_deref(), Some("chu_test"));
        assert_eq!(top.theme.as_deref(), Some("obsidian"));
        assert!(top.once && !top.demo);

        let cli = Cli::try_parse_from([
            "chaldea",
            "tls",
            "init",
            "--san",
            "192.0.2.11",
            "--san",
            "spark-0",
            "--force",
        ])
        .unwrap();
        assert!(matches!(
            cli.command,
            Command::Tls {
                command: TlsCommand::Init { ref sans, force: true, .. }
            } if sans == &["192.0.2.11", "spark-0"]
        ));

        let cli = Cli::try_parse_from([
            "chaldea",
            "init",
            "--yes",
            "--tls",
            "--topology",
            "ring",
            "--models-dir",
            "/mnt/models",
        ])
        .unwrap();
        assert!(matches!(
            cli.command,
            Command::Init(ref args) if args.yes && args.tls && args.topology.as_deref() == Some("ring")
        ));

        let cli = Cli::try_parse_from(["chaldea", "doctor", "--json"]).unwrap();
        assert!(matches!(
            cli.command,
            Command::Doctor {
                json: true,
                fix: false
            }
        ));

        let cli = Cli::try_parse_from(["chaldea", "doctor", "--fix"]).unwrap();
        assert!(matches!(
            cli.command,
            Command::Doctor {
                json: false,
                fix: true
            }
        ));

        let cli = Cli::try_parse_from(["chaldea", "doctor", "--sync-helpers"]).unwrap();
        assert!(matches!(
            cli.command,
            Command::Doctor {
                json: false,
                fix: true
            }
        ));

        let cli = Cli::try_parse_from(["chaldea", "config"]).unwrap();
        assert!(matches!(cli.command, Command::Config { command: None }));

        let cli = Cli::try_parse_from(["chaldea", "config", "show"]).unwrap();
        assert!(matches!(
            cli.command,
            Command::Config {
                command: Some(ConfigCommand::Show)
            }
        ));

        let cli = Cli::try_parse_from([
            "chaldea",
            "config",
            "set",
            "notify.ntfy_url",
            "https://ntfy.sh/demo",
        ])
        .unwrap();
        assert!(matches!(
            cli.command,
            Command::Config {
                command: Some(ConfigCommand::Set { ref key, ref value })
            } if key == "notify.ntfy_url" && value == "https://ntfy.sh/demo"
        ));

        let cli = Cli::try_parse_from(["chaldea", "uninstall", "--purge-config", "--yes"]).unwrap();
        assert!(matches!(
            cli.command,
            Command::Uninstall {
                purge_config: true,
                yes: true
            }
        ));

        let cli = Cli::try_parse_from(["chaldea", "update", "--force", "--no-restart"]).unwrap();
        assert!(matches!(
            cli.command,
            Command::Update(ref args) if args.force && args.no_restart && !args.allow_dirty
        ));

        let cli = Cli::try_parse_from([
            "chaldea",
            "uplink",
            "--log-format",
            "json",
            "--log-level",
            "debug",
            "--strict-config",
        ])
        .unwrap();
        assert!(matches!(
            cli.command,
            Command::Uplink(ref u)
                if u.log_format.as_deref() == Some("json")
                    && u.log_level.as_deref() == Some("debug")
                    && u.strict_config
        ));
    }

    #[test]
    fn log_file_rotates_once_it_reaches_the_cap() {
        let dir = std::env::temp_dir().join(format!("chaldea-logrot-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join("uplink.log");
        let rotated = dir.join("uplink.log.1");

        fs::write(&path, "small").unwrap();
        audit::rotate_generations_sync(&path, 100, 3, 0);
        assert!(path.exists() && !rotated.exists());

        fs::write(&path, vec![b'x'; 128]).unwrap();
        audit::rotate_generations_sync(&path, 100, 3, 0);
        assert!(!path.exists() && rotated.exists());
        assert_eq!(fs::metadata(&rotated).unwrap().len(), 128);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn pid_file_parses_starttime_and_rejects_mismatched_start_time() {
        let fake_stat =
            "1234 (chaldea (v1)) S 1 1234 1234 0 -1 4194304 1 0 0 0 1 1 0 0 20 0 4 0 987654321 0 0";
        assert_eq!(parse_proc_stat_starttime(fake_stat), Some(987_654_321));
        assert_eq!(
            parse_pid_file_contents("42 987654321\n"),
            Some((42, Some(987_654_321)))
        );
        assert_eq!(parse_pid_file_contents("42\n"), Some((42, None)));
        // Current test process has a real /proc/<pid>/stat starttime; passing a bogus starttime
        // must fail verification (prevents PID reuse collisions, CR-7).
        let me = std::process::id() as i32;
        assert!(proc_start_time(me).is_some());
        assert!(!proc_matches_chaldea_uplink(me, Some(u64::MAX)));
    }

    #[tokio::test]
    async fn supervised_task_restarts_after_panic() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let runs = Arc::new(AtomicUsize::new(0));
        let self_metrics = Arc::new(observability::SelfMetrics::default());
        let r = runs.clone();
        let sup = spawn_supervised("panic-test", self_metrics.clone(), move || {
            let r = r.clone();
            async move {
                let n = r.fetch_add(1, Ordering::SeqCst);
                if n == 0 {
                    panic!("simulated background panic");
                }
                std::future::pending::<()>().await;
            }
        });
        let deadline = std::time::Instant::now() + Duration::from_secs(3);
        while runs.load(Ordering::SeqCst) < 2 && std::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(
            runs.load(Ordering::SeqCst) >= 2,
            "supervisor must restart panicked task"
        );
        let snap = self_metrics.snapshot(observability::LiveSelfMetrics::default());
        assert_eq!(snap.supervised_restarts.get("panic-test").copied(), Some(1));
        sup.abort();
    }

    #[test]
    fn self_update_rejects_dirty_repo_and_non_git_directory() {
        let dir = std::env::temp_dir().join(format!("chaldea-update-test-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();

        // Non-git directory fails cleanly.
        let err = run_self_update(
            &dir,
            UpdateArgs {
                repo: Some(dir.clone()),
                allow_dirty: false,
                force: false,
                no_restart: true,
            },
        )
        .unwrap_err();
        assert!(!err.to_string().is_empty());

        // Initialize a minimal Chaldea-shaped git repository with an uncommitted dirty file.
        fs::create_dir_all(dir.join("uplink")).unwrap();
        fs::write(
            dir.join("uplink/Cargo.toml"),
            "[package]\nname = \"chaldea-uplink\"\n",
        )
        .unwrap();
        let run_git = |args: &[&str]| {
            let st = std::process::Command::new("git")
                .arg("-C")
                .arg(&dir)
                .args(args)
                .status()
                .unwrap();
            assert!(st.success(), "git {args:?} failed");
        };
        run_git(&["init", "-q"]);
        run_git(&["config", "user.email", "test@chaldea.local"]);
        run_git(&["config", "user.name", "Chaldea Test"]);
        run_git(&["add", "."]);
        run_git(&["commit", "-q", "-m", "init"]);
        fs::write(dir.join("dirty.txt"), "uncommitted").unwrap();

        let err = run_self_update(
            &dir,
            UpdateArgs {
                repo: Some(dir.clone()),
                allow_dirty: false,
                force: false,
                no_restart: true,
            },
        )
        .unwrap_err();
        assert!(
            err.to_string().contains("uncommitted changes"),
            "unexpected error: {err}"
        );
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn post_update_hints_remind_init_and_doctor() {
        let dir = std::env::temp_dir().join(format!("chaldea-update-hints-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();

        let fresh = post_update_hints(&dir).join("\n");
        assert!(fresh.contains("chaldea init"));
        assert!(fresh.contains("chaldea doctor"));
        assert!(fresh.contains("Create initial configuration"));

        fs::write(dir.join("uplink.toml"), "schema_version = 1\n").unwrap();
        let existing = post_update_hints(&dir).join("\n");
        assert!(existing.contains("chaldea init"));
        assert!(existing.contains("chaldea doctor --fix"));
        assert!(existing.contains("non-destructive"));

        let _ = fs::remove_dir_all(&dir);
    }
}
