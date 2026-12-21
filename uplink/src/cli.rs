//! CLI argument definitions and local administrative subcommands (`key`, `tls`, `service`,
//! `uplink stop`, `uplink status`).

use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::time::Duration;

use clap::{Args, Parser, Subcommand};

use crate::config::{self, Config};
use crate::daemon::{log_file, running_pid};
use crate::keys::{self, Keys};
use crate::{Failure, services, tls, tui};

#[derive(Parser)]
#[command(
    name = "chaldea",
    version = env!("CHALDEA_VERSION"),
    about = "Operator console backend for a Flare cluster"
)]
pub(crate) struct Cli {
    /// Directory holding uplink.toml and keys.toml [default: ~/.config/chaldea].
    #[arg(long, value_name = "DIR", global = true)]
    pub(crate) config_dir: Option<PathBuf>,

    #[command(subcommand)]
    pub(crate) command: Command,
}

#[derive(Subcommand)]
pub(crate) enum Command {
    /// Serve the HTTP API over `flare orbit`, in the foreground unless --detach is given.
    Uplink(Uplink),
    /// Open the interactive terminal cockpit connected to Uplink.
    Top(Top),
    /// Manage the API keys clients present.
    Key {
        #[command(subcommand)]
        command: KeyCommand,
    },
    /// Manage the unified OpenAI inference router (`:7979`) credentials.
    Openai {
        #[command(subcommand)]
        command: OpenaiCommand,
    },
    /// Restart Uplink (via `systemctl --user` when installed, or detached daemon).
    Restart,
    /// View or follow Uplink logs (`journalctl --user` or `uplink.log`).
    Logs(LogsArgs),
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
    Doctor(DoctorArgs),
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
pub(crate) struct DoctorArgs {
    /// Output machine-readable JSON report.
    #[arg(long)]
    pub(crate) json: bool,
    /// Sync updated helper scripts & sudoers (`chaldea-drop-caches`, `chaldea-spark-update`, `comfy`) locally and across peers.
    #[arg(long, alias = "sync-helpers")]
    pub(crate) fix: bool,
    /// Run read-only Orbit fabric discovery/check (default `ring`; optionally `chain`, with `proxy` and/or `switch-only`).
    #[arg(long, value_name = "MODE", num_args = 0..=1, default_missing_value = "ring")]
    pub(crate) fabric: Option<String>,
    /// Send a test ntfy notification using [notify] in uplink.toml and report PASS/FAIL.
    #[arg(long)]
    pub(crate) test_notify: bool,
}

#[derive(Args)]
pub(crate) struct BackupArgs {
    /// Output archive path [default: ./chaldea-backup-YYYYMMDD-HHMMSS.tar.gz].
    #[arg(short = 'o', long, value_name = "PATH")]
    pub(crate) output: Option<PathBuf>,
    /// Also include audit.jsonl* logs and saved Astrolabe benchmark reports from state_dir.
    #[arg(long)]
    pub(crate) include_history: bool,
    /// Overwrite the output file if it already exists.
    #[arg(long)]
    pub(crate) force: bool,
}

#[derive(Args)]
pub(crate) struct RestoreArgs {
    /// Path to a .tar.gz archive created by `chaldea backup`.
    #[arg(value_name = "ARCHIVE")]
    pub(crate) archive: PathBuf,
    /// Overwrite existing config/state files (creating a .bak snapshot first) and allow restoring while Uplink is running.
    #[arg(long)]
    pub(crate) force: bool,
    /// Verify archive integrity, manifest, and SHA-256 checksums without writing to disk.
    #[arg(long)]
    pub(crate) dry_run: bool,
}

#[derive(Args)]
pub(crate) struct UpdateArgs {
    /// Path to the chaldea git checkout (auto-detected from current directory or build path).
    #[arg(long, value_name = "DIR")]
    pub(crate) repo: Option<PathBuf>,
    /// Download and verify a prebuilt GitHub Release binary instead of building from git.
    #[arg(long)]
    pub(crate) release: bool,
    /// Specific GitHub Release tag to install (e.g. `v1.0.0`; implies `--release`).
    #[arg(long, value_name = "TAG")]
    pub(crate) version: Option<String>,
    /// Override GitHub repository (`OWNER/REPO`) used for release downloads.
    #[arg(long, value_name = "OWNER/REPO")]
    pub(crate) github_repo: Option<String>,
    /// Rebuild or re-download even if already on the latest commit/release.
    #[arg(long)]
    pub(crate) force: bool,
    /// Do not restart chaldea-uplink.service after installing.
    #[arg(long)]
    pub(crate) no_restart: bool,
    /// Allow rebuilding when the git working tree has uncommitted changes (skips git pull).
    #[arg(long)]
    pub(crate) allow_dirty: bool,
}

#[derive(Args)]
pub(crate) struct InitArgs {
    /// Non-interactive mode: accept defaults on first run, or apply safe additive config upgrade if uplink.toml exists.
    #[arg(long, short = 'y')]
    pub(crate) yes: bool,
    /// Overwrite an existing uplink.toml from scratch instead of upgrading in place (saves a .bak copy first).
    #[arg(long)]
    pub(crate) force: bool,
    /// Generate a native TLS CA + server certificate (`chaldea tls init`).
    #[arg(long)]
    pub(crate) tls: bool,
    /// Install `~/.config/systemd/user/chaldea-uplink.service` and enable user lingering.
    #[arg(long)]
    pub(crate) install_systemd: bool,
    /// Install `chaldea-drop-caches` (with passwordless sudoers) and `chaldea-purge-all`.
    #[arg(long)]
    pub(crate) install_purge: bool,
    /// Install `chaldea-spark-update` (with passwordless sudoers) for Spark OS/firmware updates.
    #[arg(long)]
    pub(crate) install_spark_update: bool,
    /// Install ComfyUI (uv + CUDA PyTorch + SageAttention + custom nodes + `comfy` CLI) and configure `[comfy]` / `[[service]]`.
    #[arg(long)]
    pub(crate) install_comfy: bool,
    /// Target node(s) for `--install-comfy` (`all` or comma-separated Orbit node names; defaults to local controller).
    #[arg(long, value_name = "NODES")]
    pub(crate) comfy_nodes: Option<String>,
    /// Optional ntfy topic URL for `[notify]`.
    #[arg(long, value_name = "URL")]
    pub(crate) notify_url: Option<String>,
    /// Override Uplink listen address (e.g. 0.0.0.0:7575).
    #[arg(long, value_name = "ADDR")]
    pub(crate) listen: Option<String>,
    /// Override Orbit cluster name.
    #[arg(long, value_name = "NAME")]
    pub(crate) cluster: Option<String>,
    /// Fabric topology: ring, chain, or switched.
    #[arg(long, value_name = "KIND")]
    pub(crate) topology: Option<String>,
    /// Source models directory for Ignition (e.g. shared NFS `/mnt/models`).
    #[arg(long, value_name = "DIR")]
    pub(crate) models_dir: Option<PathBuf>,
    /// Local NVMe directory for Hugging Face FLARE core downloads (default: `~/hyperflare/flare-cores`).
    #[arg(long, value_name = "DIR")]
    pub(crate) cores_dir: Option<PathBuf>,
    /// Public host/IP advertised in model URLs.
    #[arg(long, value_name = "HOST")]
    pub(crate) public_host: Option<String>,
}

#[derive(Subcommand)]
pub(crate) enum ConfigCommand {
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
pub(crate) enum ServiceCommand {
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
pub(crate) struct ServiceAddArgs {
    /// Unique service ID (lowercase letters, digits, '-' or '_').
    pub(crate) id: String,
    /// Reachable endpoint URL (`http(s)://...` for http/comfy, or `tcp://<host>:<port>` for tcp).
    #[arg(long)]
    pub(crate) url: String,
    /// Lifecycle driver: docker, systemd, command, or monitor.
    #[arg(long, default_value = "docker")]
    pub(crate) driver: String,
    /// Probe kind: http (default), comfy, or tcp.
    #[arg(long, default_value = "http")]
    pub(crate) kind: String,
    /// Optional UI category (media, embeddings, rerank, stt, tts, ocr, vision, voice, dev, other).
    #[arg(long)]
    pub(crate) category: Option<String>,
    /// Target Spark node name (defaults to local controller host).
    #[arg(long)]
    pub(crate) node: Option<String>,
    /// Display name (defaults to id).
    #[arg(long)]
    pub(crate) name: Option<String>,
    /// Docker container name (required for --driver docker).
    #[arg(long)]
    pub(crate) container: Option<String>,
    /// Systemd unit name (required for --driver systemd).
    #[arg(long)]
    pub(crate) unit: Option<String>,
    /// Use system-wide systemctl instead of `systemctl --user`.
    #[arg(long)]
    pub(crate) system_unit: bool,
    /// Start command words (repeatable, for --driver command).
    #[arg(long = "start-arg")]
    pub(crate) start: Vec<String>,
    /// Stop command words (repeatable, for --driver command).
    #[arg(long = "stop-arg")]
    pub(crate) stop: Vec<String>,
    /// Log file path (for --driver command).
    #[arg(long)]
    pub(crate) log: Option<PathBuf>,
    /// Health endpoint path (default /health with /v1/models fallback).
    #[arg(long)]
    pub(crate) health_path: Option<String>,
    /// Warn when launching a Flare model on the same node.
    #[arg(long)]
    pub(crate) warn_overlap: bool,
    /// Exempt this service from scheduled/manual Quiet Hours unloads (UPS and Down Fleet still stop it).
    #[arg(long)]
    pub(crate) no_quiet_hours_stop: bool,
}

#[derive(Subcommand)]
pub(crate) enum TlsCommand {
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
pub(crate) struct Top {
    /// Uplink base URL [default: CHALDEA_URL, uplink.toml listen, else http://127.0.0.1:7575].
    #[arg(long, short = 'u', value_name = "URL")]
    pub(crate) url: Option<String>,

    /// Uplink API key [default: CHALDEA_API_KEY, or <config-dir>/top.key].
    #[arg(long, short = 'k', value_name = "KEY")]
    pub(crate) key: Option<String>,

    /// Custom PEM CA certificate for verifying a self-signed HTTPS Uplink [default: CHALDEA_CA_CERT].
    #[arg(long, value_name = "PATH")]
    pub(crate) ca_cert: Option<PathBuf>,

    /// Color theme (amber, midnight, obsidian, tokyo, synthwave, jade, nord, catppuccin, cyberpunk).
    #[arg(long, short = 't', value_name = "NAME")]
    pub(crate) theme: Option<String>,

    /// Pill endcap style (round or block).
    #[arg(long, value_name = "STYLE")]
    pub(crate) caps: Option<String>,

    /// Fetch one snapshot, render a single frame to stdout, and exit.
    #[arg(long)]
    pub(crate) once: bool,

    /// Render a synthetic two-node Spark cluster demo frame and exit.
    #[arg(long)]
    pub(crate) demo: bool,

    /// List available color themes and exit.
    #[arg(long)]
    pub(crate) themes: bool,

    /// Override terminal width (for --once or --demo).
    #[arg(long, value_name = "N")]
    pub(crate) cols: Option<usize>,

    /// Override terminal height (for --once or --demo).
    #[arg(long, value_name = "N")]
    pub(crate) rows: Option<usize>,
}

#[derive(Args, Clone)]
#[command(args_conflicts_with_subcommands = true)]
pub(crate) struct Uplink {
    #[command(subcommand)]
    pub(crate) command: Option<UplinkCommand>,

    /// Address and port to listen on [default: uplink.toml's listen, else 127.0.0.1:7575].
    #[arg(long, value_name = "ADDR")]
    pub(crate) listen: Option<String>,

    /// The flare executable [default: uplink.toml's flare, else `flare` on PATH].
    #[arg(long, value_name = "PATH")]
    pub(crate) flare: Option<PathBuf>,

    /// The Orbit cluster to show [default: uplink.toml's cluster, else Orbit's own default].
    #[arg(long, value_name = "NAME")]
    pub(crate) cluster: Option<String>,

    /// Run in the background, writing output to ~/.local/state/chaldea/uplink.log.
    #[arg(long)]
    pub(crate) detach: bool,

    /// Daemon log format: text (default) or json [env: CHALDEA_LOG_FORMAT].
    #[arg(long, value_name = "FORMAT")]
    pub(crate) log_format: Option<String>,

    /// Tracing log filter override (e.g. debug, info, warn, or a RUST_LOG directive).
    #[arg(long, value_name = "FILTER")]
    pub(crate) log_level: Option<String>,

    /// Reject unknown fields or newer schema_version in uplink.toml instead of warning.
    #[arg(long)]
    pub(crate) strict_config: bool,
}

#[derive(Args, Clone, Debug)]
pub(crate) struct LogsArgs {
    /// Follow live log output (`journalctl -f` / `tail -f`).
    #[arg(short = 'f', long)]
    pub(crate) follow: bool,
    /// Number of recent lines to display [default: 100].
    #[arg(short = 'n', long, default_value_t = 100)]
    pub(crate) lines: usize,
}

#[derive(Subcommand)]
pub(crate) enum OpenaiCommand {
    /// Generate a dedicated `sk-chaldea-...` inference bearer key for `[openai]` (`:7979`).
    Keygen {
        /// Atomically write `<env-var>=<key>` into `<config-dir>/uplink.env` (mode 0600).
        #[arg(long)]
        write_env: bool,
        /// Environment variable name when using `--write-env` [default: CHALDEA_OPENAI_API_KEY].
        #[arg(long, default_value = "CHALDEA_OPENAI_API_KEY", value_name = "VAR")]
        env_var: String,
        /// Replace an existing `<env-var>` entry in `uplink.env` when used with `--write-env`.
        #[arg(long)]
        force: bool,
    },
}

#[derive(Subcommand, Clone)]
pub(crate) enum UplinkCommand {
    /// Stop the running server.
    Stop,
    /// Print whether Uplink is running and check its local `/api/health` endpoint.
    Status,
    /// Restart the running server (`systemctl --user` or detached daemon).
    Restart,
    /// View or follow Uplink logs (`journalctl --user` or `uplink.log`).
    Logs(LogsArgs),
}

#[derive(Subcommand)]
pub(crate) enum KeyCommand {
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

/// Generate a dedicated `sk-chaldea-<48 hex>` inference bearer key using OS CSPRNG.
pub(crate) fn generate_openai_key() -> Result<String, Failure> {
    let mut bytes = [0u8; 24];
    getrandom::fill(&mut bytes).map_err(|error| format!("cannot read random bytes: {error}"))?;
    let hex: String = bytes.iter().map(|b| format!("{b:02x}")).collect();
    Ok(format!("sk-chaldea-{hex}"))
}

fn validate_env_var_name(name: &str) -> Result<&str, Failure> {
    let trimmed = name.trim();
    if trimmed.is_empty() {
        return Err("environment variable name cannot be empty".into());
    }
    if !crate::util::is_valid_env_var_name(trimmed) {
        return Err(format!(
            "invalid environment variable name '{trimmed}' (use ASCII letters, digits, and underscores)"
        )
        .into());
    }
    Ok(trimmed)
}

/// Parsed contents of a `<config-dir>/uplink.env` dotenv file.
#[derive(Debug, Default)]
pub(crate) struct ParsedEnvFile {
    pub entries: Vec<(String, String)>,
    pub has_export_prefix: bool,
}

fn unquote_dotenv_value(raw: &str) -> &str {
    let trimmed = raw.trim();
    if trimmed.len() >= 2
        && ((trimmed.starts_with('"') && trimmed.ends_with('"'))
            || (trimmed.starts_with('\'') && trimmed.ends_with('\'')))
    {
        &trimmed[1..trimmed.len() - 1]
    } else {
        trimmed
    }
}

fn parse_dotenv_line(raw: &str) -> Option<(&str, &str, bool)> {
    let line = raw.trim();
    if line.is_empty() || line.starts_with('#') {
        return None;
    }
    let (after_export, had_export) = match line.strip_prefix("export ") {
        Some(rest) => (rest.trim_start(), true),
        None => (line, false),
    };
    let (k, v) = after_export.split_once('=')?;
    let key = k.trim();
    if !crate::util::is_valid_env_var_name(key) {
        return None;
    }
    let val = unquote_dotenv_value(v);
    Some((key, val, had_export))
}

/// Parse `<config-dir>/uplink.env` into `(KEY, VALUE)` pairs. Shared across Uplink startup,
/// `chaldea doctor`, and `upsert_env_file`.
pub(crate) fn parse_uplink_env_file(path: &Path) -> ParsedEnvFile {
    let mut parsed = ParsedEnvFile::default();
    let Ok(text) = std::fs::read_to_string(path) else {
        return parsed;
    };
    for raw in text.lines() {
        if let Some((key, val, had_export)) = parse_dotenv_line(raw) {
            if had_export {
                parsed.has_export_prefix = true;
            }
            if !val.is_empty() {
                parsed.entries.push((key.to_owned(), val.to_owned()));
            }
        }
    }
    parsed
}

static LOADED_UPLINK_ENV_KEYS: std::sync::OnceLock<std::sync::Mutex<Vec<String>>> =
    std::sync::OnceLock::new();

fn loaded_uplink_env_keys_store() -> &'static std::sync::Mutex<Vec<String>> {
    LOADED_UPLINK_ENV_KEYS.get_or_init(|| std::sync::Mutex::new(Vec::new()))
}

/// Return the list of environment variable keys that `load_uplink_env_into_process` populated
/// from `<config-dir>/uplink.env` in this process.
pub(crate) fn loaded_uplink_env_keys() -> Vec<String> {
    loaded_uplink_env_keys_store()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .clone()
}

/// Strip environment variables previously populated from `uplink.env` from a replacement daemon
/// `Command` so rotated or deleted entries in `uplink.env` reload cleanly across detached restarts.
pub(crate) fn strip_loaded_uplink_env(command: &mut std::process::Command, keys: &[String]) {
    for key in keys {
        command.env_remove(key);
    }
}

/// Resolve an environment variable preferring a non-empty value from `<config-dir>/uplink.env`
/// over the current process environment (so edits to `uplink.env` take effect before restart).
pub(crate) fn lookup_env_file_first(
    env_file_map: &std::collections::BTreeMap<String, String>,
    var: &str,
) -> Option<String> {
    lookup_env_file_first_with(env_file_map, var, |k| std::env::var(k).ok())
}

fn lookup_env_file_first_with<F>(
    env_file_map: &std::collections::BTreeMap<String, String>,
    var: &str,
    process_env: F,
) -> Option<String>
where
    F: FnOnce(&str) -> Option<String>,
{
    env_file_map
        .get(var)
        .filter(|v| !v.trim().is_empty())
        .cloned()
        .or_else(|| process_env(var).filter(|v| !v.trim().is_empty()))
}

/// Populate process environment variables from `<config-dir>/uplink.env` for keys not already
/// set in the environment, recording populated keys so detached restarts strip them before reload.
///
/// MUST ONLY be called while the process is strictly single-threaded (before spawning the Tokio
/// runtime or any worker threads).
pub(crate) fn load_uplink_env_into_process(config_dir: &Path) {
    let env_path = config_dir.join("uplink.env");
    if !env_path.is_file() {
        return;
    }
    let parsed = parse_uplink_env_file(&env_path);
    // Deduplicate with last-value-wins semantics so duplicate lines in `uplink.env` match dotenv.
    let mut resolved = std::collections::BTreeMap::new();
    for (key, value) in parsed.entries {
        resolved.insert(key, value);
    }
    let mut loaded = Vec::new();
    for (key, value) in resolved {
        if std::env::var_os(&key).is_none_or(|cur| cur.is_empty()) {
            // SAFETY: called exclusively in `main` before the Tokio runtime or any background
            // threads are spawned.
            unsafe {
                std::env::set_var(&key, &value);
            }
            loaded.push(key);
        }
    }
    if !loaded.is_empty() {
        let mut store = loaded_uplink_env_keys_store()
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        for key in loaded {
            if !store.contains(&key) {
                store.push(key);
            }
        }
    }
}

/// Atomically create or update `VAR=VALUE` inside a mode-0600 dotenv file (e.g. `uplink.env`).
/// Refuses to overwrite an existing `VAR=` entry unless `force` is true.
pub(crate) fn upsert_env_file(
    path: &Path,
    var: &str,
    value: &str,
    force: bool,
) -> Result<bool, Failure> {
    let var = validate_env_var_name(var)?;
    if value.contains('\n') || value.contains('\r') {
        return Err("environment variable value cannot contain newlines".into());
    }
    if let Some(parent) = path.parent() {
        config::ensure_private_dir_0700(parent)?;
    }
    let existing = match std::fs::read_to_string(path) {
        Ok(text) => text,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => String::new(),
        Err(err) => return Err(err.into()),
    };
    let mut lines: Vec<String> = existing.lines().map(str::to_owned).collect();
    let mut replaced = false;
    for line in &mut lines {
        if parse_dotenv_line(line).is_some_and(|(k, _, _)| k == var) {
            if !force {
                return Err(format!(
                    "{var} is already set in {}; pass --force to replace it",
                    path.display()
                )
                .into());
            }
            *line = format!("{var}={value}");
            replaced = true;
            break;
        }
    }
    if !replaced {
        lines.push(format!("{var}={value}"));
    }
    let mut out = lines.join("\n");
    if !out.is_empty() {
        out.push('\n');
    }
    config::write_atomic_bytes_0600(path, out.as_bytes())?;
    Ok(replaced)
}

pub(crate) fn openai_cmd(directory: &Path, command: OpenaiCommand) -> Result<(), Failure> {
    match command {
        OpenaiCommand::Keygen {
            write_env,
            env_var,
            force,
        } => {
            let key = generate_openai_key()?;
            if write_env {
                let env_path = directory.join("uplink.env");
                let replaced = upsert_env_file(&env_path, &env_var, &key, force)?;
                eprintln!(
                    "{} {env_var} in {} (mode 0600). Run `chaldea restart` for Uplink to load it:",
                    if replaced { "Updated" } else { "Wrote" },
                    env_path.display()
                );
                println!("{key}");
            } else {
                eprintln!(
                    "Generated OpenAI router inference key (store in uplink.env via `--write-env`, or under `[openai].api_keys`):"
                );
                println!("{key}");
            }
            Ok(())
        }
    }
}

pub(crate) fn systemd_uplink_unit_installed() -> bool {
    let home_unit = std::env::var_os("HOME")
        .map(PathBuf::from)
        .map(|h| h.join(".config/systemd/user/chaldea-uplink.service"));
    if home_unit.as_ref().is_some_and(|p| p.exists()) {
        return true;
    }
    std::process::Command::new("systemctl")
        .args(["--user", "is-active", "--quiet", "chaldea-uplink.service"])
        .status()
        .is_ok_and(|s| s.success())
}

pub(crate) fn logs_cmd(
    explicit_config_dir: Option<&Path>,
    state_dir: &Path,
    args: &LogsArgs,
) -> Result<ExitCode, Failure> {
    let lines = args.lines.clamp(1, 10_000);
    if explicit_config_dir.is_none() && systemd_uplink_unit_installed() {
        let mut cmd = std::process::Command::new("journalctl");
        cmd.args([
            "--user",
            "-u",
            "chaldea-uplink.service",
            "--no-pager",
            "-n",
            &lines.to_string(),
        ]);
        if args.follow {
            cmd.arg("-f");
        }
        let status = cmd
            .status()
            .map_err(|e| format!("failed to run journalctl: {e}"))?;
        return Ok(if status.success() {
            ExitCode::SUCCESS
        } else {
            ExitCode::from(status.code().unwrap_or(1) as u8)
        });
    }

    let path = log_file(state_dir);
    if !path.exists() {
        return Err(format!(
            "no Uplink log found at {} (and chaldea-uplink.service is not installed)",
            path.display()
        )
        .into());
    }
    if args.follow {
        let status = std::process::Command::new("tail")
            .args(["-n", &lines.to_string(), "-f"])
            .arg(&path)
            .status()
            .map_err(|e| format!("failed to run tail: {e}"))?;
        return Ok(if status.success() {
            ExitCode::SUCCESS
        } else {
            ExitCode::from(status.code().unwrap_or(1) as u8)
        });
    }
    for line in read_tail_lines(&path, lines)? {
        println!("{line}");
    }
    Ok(ExitCode::SUCCESS)
}

/// Read up to the last `lines` lines from a potentially large log file using bounded backward
/// seeks and lossy UTF-8 decoding so non-UTF-8 subprocess output never breaks `chaldea logs`.
fn read_tail_lines(path: &Path, lines: usize) -> Result<Vec<String>, std::io::Error> {
    use std::io::{Read, Seek, SeekFrom};
    const INITIAL_CHUNK: u64 = 64 * 1024;
    const MAX_TAIL_BYTES: u64 = 4 * 1024 * 1024;
    let mut f = std::fs::File::open(path)?;
    let file_len = f.metadata()?.len();
    if file_len == 0 {
        return Ok(Vec::new());
    }
    let mut window = INITIAL_CHUNK.min(file_len);
    let mut buf = Vec::new();
    loop {
        let start = file_len.saturating_sub(window);
        f.seek(SeekFrom::Start(start))?;
        buf.clear();
        buf.resize((file_len - start) as usize, 0);
        f.read_exact(&mut buf)?;
        let newlines = buf.iter().filter(|&&b| b == b'\n').count();
        if newlines > lines || start == 0 || window >= MAX_TAIL_BYTES {
            break;
        }
        window = (window * 2).min(file_len).min(MAX_TAIL_BYTES);
    }
    let text = String::from_utf8_lossy(&buf);
    let all: Vec<&str> = text.lines().collect();
    let slice = if file_len > buf.len() as u64 && all.len() > lines {
        &all[1..]
    } else {
        &all[..]
    };
    let start_idx = slice.len().saturating_sub(lines);
    Ok(slice[start_idx..].iter().map(|s| (*s).to_owned()).collect())
}

pub(crate) fn key(directory: &Path, command: KeyCommand) -> Result<(), Failure> {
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
pub(crate) const MAIN_SHUTDOWN_GRACE: Duration = Duration::from_secs(2);
/// Maximum grace for the `[openai]` pass-through router to drain active inference streams.
pub(crate) const OPENAI_SHUTDOWN_GRACE: Duration = Duration::from_secs(10);
/// `chaldea uplink stop` patience: strictly exceeds `MAIN_SHUTDOWN_GRACE + OPENAI_SHUTDOWN_GRACE`
/// (plus thread-join margin) so draining OpenAI streams never causes `uplink stop` or `update` to fail.
const STOP_CLI_PATIENCE: Duration = Duration::from_secs(16);

pub(crate) fn stop(state_dir: &Path) -> Result<(), Failure> {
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

pub(crate) fn tls_cmd(directory: &Path, command: TlsCommand) -> Result<(), Failure> {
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

pub(crate) fn service_cmd(
    directory: &Path,
    state_dir: &Path,
    command: ServiceCommand,
) -> Result<(), Failure> {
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
                let suffix = if c.stop_on_quiet_hours {
                    ""
                } else {
                    "\t[quiet-exempt]"
                };
                println!(
                    "{}\t{}\t{}\t{}\t{}\t{}{}",
                    c.id,
                    item.source,
                    c.driver.as_str(),
                    c.kind.as_str(),
                    services::effective_node(c),
                    c.url,
                    suffix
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
                no_quiet_hours_stop,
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
                "tcp" => config::ServiceKind::Tcp,
                other => {
                    return Err(
                        format!("invalid --kind '{other}' (expected http, comfy, or tcp)").into(),
                    );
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
                stop_on_quiet_hours: !no_quiet_hours_stop,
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

pub(crate) fn status(directory: &Path, state_dir: &Path) -> Result<ExitCode, Failure> {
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
            Command::Doctor(DoctorArgs {
                json: true,
                fix: false,
                fabric: None,
                test_notify: false,
            })
        ));

        let cli = Cli::try_parse_from(["chaldea", "doctor", "--fix"]).unwrap();
        assert!(matches!(
            cli.command,
            Command::Doctor(DoctorArgs {
                json: false,
                fix: true,
                fabric: None,
                test_notify: false,
            })
        ));

        let cli = Cli::try_parse_from(["chaldea", "doctor", "--sync-helpers"]).unwrap();
        assert!(matches!(
            cli.command,
            Command::Doctor(DoctorArgs {
                json: false,
                fix: true,
                fabric: None,
                test_notify: false,
            })
        ));

        let cli = Cli::try_parse_from(["chaldea", "doctor", "--test-notify"]).unwrap();
        assert!(matches!(
            cli.command,
            Command::Doctor(DoctorArgs {
                json: false,
                fix: false,
                fabric: None,
                test_notify: true,
            })
        ));

        let cli = Cli::try_parse_from(["chaldea", "doctor", "--fabric"]).unwrap();
        assert!(matches!(
            cli.command,
            Command::Doctor(DoctorArgs {
                fabric: Some(ref mode),
                ..
            }) if mode == "ring"
        ));
        let cli = Cli::try_parse_from(["chaldea", "doctor", "--fabric", "chain,proxy"]).unwrap();
        assert!(matches!(
            cli.command,
            Command::Doctor(DoctorArgs {
                fabric: Some(ref mode),
                ..
            }) if mode == "chain,proxy"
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

        let cli = Cli::try_parse_from(["chaldea", "restart"]).unwrap();
        assert!(matches!(cli.command, Command::Restart));
        let cli = Cli::try_parse_from(["chaldea", "uplink", "restart"]).unwrap();
        assert!(matches!(
            cli.command,
            Command::Uplink(Uplink {
                command: Some(UplinkCommand::Restart),
                ..
            })
        ));
        let cli = Cli::try_parse_from(["chaldea", "logs", "-f", "-n", "50"]).unwrap();
        assert!(matches!(
            cli.command,
            Command::Logs(LogsArgs {
                follow: true,
                lines: 50
            })
        ));
        let cli = Cli::try_parse_from(["chaldea", "uplink", "logs", "--lines", "25"]).unwrap();
        assert!(matches!(
            cli.command,
            Command::Uplink(Uplink {
                command: Some(UplinkCommand::Logs(LogsArgs {
                    follow: false,
                    lines: 25
                })),
                ..
            })
        ));
        let cli = Cli::try_parse_from([
            "chaldea",
            "openai",
            "keygen",
            "--write-env",
            "--env-var",
            "CUSTOM_OPENAI_KEY",
            "--force",
        ])
        .unwrap();
        assert!(matches!(
            cli.command,
            Command::Openai {
                command: OpenaiCommand::Keygen {
                    write_env: true,
                    ref env_var,
                    force: true,
                }
            } if env_var == "CUSTOM_OPENAI_KEY"
        ));
    }

    #[test]
    fn openai_keygen_and_upsert_env_file_round_trip() {
        let k1 = generate_openai_key().unwrap();
        let k2 = generate_openai_key().unwrap();
        assert!(k1.starts_with("sk-chaldea-"));
        assert_eq!(k1.len(), "sk-chaldea-".len() + 48);
        assert!(
            k1["sk-chaldea-".len()..]
                .bytes()
                .all(|b| b.is_ascii_hexdigit())
        );
        assert_ne!(k1, k2);

        let dir = std::env::temp_dir().join(format!("chaldea-env-upsert-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let env_path = dir.join("uplink.env");

        assert!(!upsert_env_file(&env_path, "CHALDEA_OPENAI_API_KEY", &k1, false).unwrap());
        assert!(!upsert_env_file(&env_path, "BIFROST_AUTH_HEADER", "Basic abc", false).unwrap());

        // Refuses overwrite without --force.
        let err = upsert_env_file(&env_path, "CHALDEA_OPENAI_API_KEY", &k2, false).unwrap_err();
        assert!(err.to_string().contains("already set"));

        // Overwrites in-place with --force while keeping unrelated variables intact.
        assert!(upsert_env_file(&env_path, "CHALDEA_OPENAI_API_KEY", &k2, true).unwrap());
        let text = std::fs::read_to_string(&env_path).unwrap();
        assert!(text.contains(&format!("CHALDEA_OPENAI_API_KEY={k2}")));
        assert!(text.contains("BIFROST_AUTH_HEADER=Basic abc"));
        assert!(!text.contains(&k1));

        // Rejects invalid variable names and multiline values.
        assert!(upsert_env_file(&env_path, "BAD-VAR", "x", false).is_err());
        assert!(upsert_env_file(&env_path, "OK_VAR", "line1\nline2", false).is_err());

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn lookup_env_file_first_prefers_non_empty_file_entry_over_process_env() {
        let mut file_map = std::collections::BTreeMap::new();
        file_map.insert(
            "CHALDEA_NTFY_TOKEN".to_owned(),
            "fresh-file-token".to_owned(),
        );
        file_map.insert("WHITESPACE_ONLY".to_owned(), "   ".to_owned());

        // Non-empty uplink.env entry wins over stale process environment value.
        assert_eq!(
            lookup_env_file_first_with(&file_map, "CHALDEA_NTFY_TOKEN", |_| {
                Some("stale-process-token".to_owned())
            })
            .as_deref(),
            Some("fresh-file-token")
        );

        // Whitespace-only or absent uplink.env entry falls back to process environment.
        assert_eq!(
            lookup_env_file_first_with(&file_map, "WHITESPACE_ONLY", |_| {
                Some("from-process".to_owned())
            })
            .as_deref(),
            Some("from-process")
        );
        assert_eq!(
            lookup_env_file_first_with(&file_map, "ONLY_IN_PROCESS", |_| {
                Some("proc-only".to_owned())
            })
            .as_deref(),
            Some("proc-only")
        );
        assert_eq!(
            lookup_env_file_first_with(&file_map, "ABSENT", |_| Some("  ".to_owned())),
            None
        );
    }

    #[test]
    fn strip_loaded_uplink_env_removes_loaded_keys_for_detached_restart_reload() {
        // Simulate a detached child inheriting keys that were previously loaded from `uplink.env`
        // alongside an externally provided key. Stripping the loaded keys clears rotated/deleted
        // values so the replacement process reloads the updated `uplink.env`, while preserving
        // external environment variables.
        let mut cmd = std::process::Command::new("/bin/sh");
        cmd.args([
            "-c",
            "printf '%s|%s|%s' \"${ROTATED_KEY:-UNSET}\" \"${DELETED_KEY:-UNSET}\" \"${EXTERNAL_KEY:-UNSET}\"",
        ])
        .env("ROTATED_KEY", "old-secret")
        .env("DELETED_KEY", "removed-secret")
        .env("EXTERNAL_KEY", "keep-external");

        let loaded_keys = vec!["ROTATED_KEY".to_owned(), "DELETED_KEY".to_owned()];
        strip_loaded_uplink_env(&mut cmd, &loaded_keys);

        let output = cmd.output().unwrap();
        assert!(output.status.success());
        assert_eq!(
            String::from_utf8_lossy(&output.stdout),
            "UNSET|UNSET|keep-external"
        );
    }
}
