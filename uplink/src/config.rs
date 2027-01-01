//! Uplink's configuration: `uplink.toml` in the configuration directory, every field optional.

use std::collections::BTreeMap;
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use serde::{Deserialize, Serialize};

use crate::Failure;
use crate::control::SleepLevel;

pub const DEFAULT_LISTEN: &str = "127.0.0.1:7575";
/// Current `uplink.toml` configuration schema version.
pub const CURRENT_SCHEMA_VERSION: u32 = 1;

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum OrbitBackend {
    /// Try `flare orbit --json` / `metrics --watch` first; fall back to native Orbit wire
    /// protocol (v7/v6) when the CLI does not support `--json` (stock upstream HyperFlare).
    #[default]
    Auto,
    /// Always use the `flare orbit` CLI (`--json` / `metrics --watch`).
    Cli,
    /// Always speak the encrypted Orbit wire protocol directly for reads (`run`/`stop`/`attach`
    /// still use stock `flare orbit`).
    Wire,
}

impl OrbitBackend {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Auto => "auto",
            Self::Cli => "cli",
            Self::Wire => "wire",
        }
    }
}

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum TopologyKind {
    /// Switched fabric (any node subset can talk directly over RoCE).
    #[default]
    Switched,
    /// Switchless closed ring (`nodes[0] - nodes[1] - ... - nodes[N-1] - nodes[0]`):
    /// TP2 uses adjacent pairs, `2 < TP < N` uses contiguous arcs with `--roce-chain`,
    /// and `TP == N` uses the full ring with `--roce-ring`.
    Ring,
    /// Switchless open chain (`nodes[0] - nodes[1] - ... - nodes[N-1]`):
    /// TP2 uses adjacent pairs and `TP >= 3` uses contiguous slices with `--roce-chain`.
    Chain,
}

impl TopologyKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Switched => "switched",
            Self::Ring => "ring",
            Self::Chain => "chain",
        }
    }
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(default)]
pub struct TopologyConfig {
    /// Physical CX-7 interconnect layout (`switched`, `ring`, or `chain`).
    pub kind: TopologyKind,
    /// Ordered physical node sequence around the ring or along the chain
    /// (e.g. `["spark-0", "spark-1", "spark-2", "spark-3"]`).
    pub nodes: Vec<String>,
    /// Optional network mount shared across all Sparks (e.g. `/mnt/models`). When a launch
    /// targets a path under this mount with `read_in_place = true`, Uplink prefixes `<rank0>:`
    /// so Orbit reads in place on rank zero; by default (`read_in_place = false`) Orbit stages
    /// the core into local NVMe cache.
    pub shared_models_mount: Option<PathBuf>,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, serde::Serialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum ServiceKind {
    /// ComfyUI server: probes `/system_stats` and `/queue`, refusing stops while jobs run/queue.
    Comfy,
    /// Generic OpenAI/HTTP GPU service (vLLM pooling, TEI, Speaches, Kokoro, Docling, etc.).
    #[default]
    Http,
    /// Non-HTTP TCP service (e.g., Orca headless server, RPC daemons): probes TCP connect reachability.
    Tcp,
}

impl ServiceKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Comfy => "comfy",
            Self::Http => "http",
            Self::Tcp => "tcp",
        }
    }
}

#[derive(Clone, Copy, Debug, Default, Deserialize, serde::Serialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum ServiceDriver {
    /// Managed via `docker start|stop|logs <container>` (local or over SSH on `node`).
    Docker,
    /// Managed via `systemctl [--user] start|stop` and `journalctl` (local or over SSH on `node`).
    Systemd,
    /// Managed via explicit `start`/`stop` commands and optional `log` file (config/CLI only).
    Command,
    /// Read-only HTTP health monitoring (no start/stop control).
    #[default]
    Monitor,
}

impl ServiceDriver {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Docker => "docker",
            Self::Systemd => "systemd",
            Self::Command => "command",
            Self::Monitor => "monitor",
        }
    }
}

/// One managed auxiliary service (`[[service]]` in `uplink.toml`, or registered dynamically).
#[derive(Clone, Debug, Deserialize, serde::Serialize, PartialEq, Eq)]
#[serde(default)]
pub struct ServiceConfig {
    /// Unique identifier (e.g. `"comfy-0"`, `"nemotron-embed"`, `"speaches-2"`).
    pub id: String,
    /// Optional human-friendly display name (defaults to `id`).
    pub name: Option<String>,
    /// Probe behavior: `"comfy"` (queue/busy aware), `"http"` (health/models probe), or `"tcp"` (TCP connect reachability).
    pub kind: ServiceKind,
    /// Optional UI category tag (`"media"`, `"embeddings"`, `"rerank"`, `"stt"`, `"tts"`, `"ocr"`, `"vision"`, `"voice"`, `"dev"`, `"other"`).
    pub category: Option<String>,
    /// Lifecycle driver: `"docker"`, `"systemd"`, `"command"`, or `"monitor"`.
    pub driver: ServiceDriver,
    /// Target Spark node name (absent = local Uplink controller host).
    pub node: Option<String>,
    /// Reachable endpoint URL (`http(s)://...` for `http`/`comfy`, or `tcp://<host>:<port>` for `tcp`).
    pub url: String,
    /// Optional public URL shown to operators (defaults to `url`).
    pub public_url: Option<String>,
    /// Health endpoint path for `kind = "http"` [default: `"/health"` with `/v1/models` fallback].
    pub health_path: Option<String>,
    /// Docker container name when `driver = "docker"`.
    pub container: Option<String>,
    /// Systemd unit name when `driver = "systemd"`.
    pub unit: Option<String>,
    /// Whether `driver = "systemd"` uses `--user` (default `true`).
    pub systemd_user: bool,
    /// Start command words when `driver = "command"`.
    pub start: Vec<String>,
    /// Stop command words when `driver = "command"`.
    pub stop: Vec<String>,
    /// Log file path when `driver = "command"`.
    pub log: Option<PathBuf>,
    /// Optional PID file path for distinguishing `starting` from `stopped`.
    pub pid_file: Option<PathBuf>,
    /// Emit a KV-cache memory warning when launching a Flare group onto this service's `node`.
    pub warn_on_flare_overlap: bool,
    /// Whether Quiet Hours (`[quiet_hours].stop_services = true`) should stop this service [default: `true`].
    /// Does not affect UPS battery shutdown, Down Fleet, or maintenance idle gates.
    pub stop_on_quiet_hours: bool,
    /// Seconds to wait for the service readiness probe to answer after starting.
    pub start_timeout_seconds: u64,
    /// Seconds the stop command may take.
    pub stop_timeout_seconds: u64,
}

impl Default for ServiceConfig {
    fn default() -> Self {
        Self {
            id: String::new(),
            name: None,
            kind: ServiceKind::Http,
            category: None,
            driver: ServiceDriver::Monitor,
            node: None,
            url: String::new(),
            public_url: None,
            health_path: None,
            container: None,
            unit: None,
            systemd_user: true,
            start: Vec::new(),
            stop: Vec::new(),
            log: None,
            pid_file: None,
            warn_on_flare_overlap: false,
            stop_on_quiet_hours: true,
            start_timeout_seconds: 180,
            stop_timeout_seconds: 60,
        }
    }
}

/// Disk retention policy for `audit.jsonl`, `benchmarks/*.json`, and `--detach` `uplink.log`.
#[derive(Clone, Debug, serde::Serialize, Deserialize, PartialEq, Eq)]
#[serde(default)]
pub struct RetentionConfig {
    /// Rotate `audit.jsonl` once it reaches this many bytes [default: 5 MiB].
    pub audit_max_bytes: u64,
    /// Number of rotated `audit.jsonl.1..N` archives to keep [default: 3].
    pub audit_keep_files: usize,
    /// Delete rotated `audit.jsonl.*` archives older than this many days (`0` = size/count only) [default: 90].
    pub audit_retention_days: u64,
    /// Maximum saved `benchmarks/bench-*.json` reports to retain on disk [default: 50].
    pub benchmark_keep_files: usize,
    /// Delete saved benchmark JSON files older than this many days (`0` = count only) [default: 90].
    pub benchmark_retention_days: u64,
    /// Rotate `--detach` `uplink.log` on startup once it reaches this many bytes [default: 10 MiB].
    pub log_max_bytes: u64,
    /// Number of rotated `uplink.log.1..N` files to keep on `--detach` [default: 3].
    pub log_keep_files: usize,
}

impl Default for RetentionConfig {
    fn default() -> Self {
        Self {
            audit_max_bytes: 5 * 1024 * 1024,
            audit_keep_files: 3,
            audit_retention_days: 90,
            benchmark_keep_files: 50,
            benchmark_retention_days: 90,
            log_max_bytes: 10 * 1024 * 1024,
            log_keep_files: 3,
        }
    }
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(default)]
pub struct Config {
    /// Optional schema version marker (`1` = current). Omitted defaults to `1`.
    /// Higher versions emit a forward-compatibility warning and ignore unknown keys.
    pub schema_version: Option<u32>,
    /// The `flare` executable: a path, or a name found on `PATH`.
    pub flare: PathBuf,
    /// The Orbit cluster to show; absent leaves the choice to `flare orbit`.
    pub cluster: Option<String>,
    /// Read backend for cluster state and metrics (`auto`, `cli`, or `wire`).
    pub orbit_backend: OrbitBackend,
    /// Optional path to `orbit.toml` for the native wire backend [default: `~/.config/flare/orbit.toml`].
    pub orbit_config: Option<PathBuf>,
    /// Optional path to `controller.key` for the native wire backend [default: `~/.config/flare/orbit/controller.key`].
    pub orbit_key: Option<PathBuf>,
    /// Optional Orbit wire protocol version pin (e.g. `7` or `6`); absent tries `[7, 6]`.
    pub orbit_protocol_version: Option<u32>,
    /// Address and port the API listens on.
    pub listen: String,
    /// Host shown in served model URLs in place of the node name Orbit reports.
    pub public_host: Option<String>,
    /// Optional override URL for direct Flare `/v1/models` and Prometheus `/metrics` scraping;
    /// absent uses the URL `flare orbit ls` reports for the serving group.
    pub flare_metrics_url: Option<String>,
    /// A command, as its words, run before every start: after the previous group stopped and
    /// before `flare orbit run`. It gets `CHALDEA_GROUP` and `CHALDEA_NODES` (the group's
    /// nodes, separated by spaces) in its environment. Empty runs nothing.
    pub pre_start: Vec<String>,
    /// Seconds `pre_start` may take.
    pub pre_start_timeout_seconds: u64,
    /// Seconds a started group may take until rank zero serves.
    pub start_timeout_seconds: u64,
    /// Optional SSH `ControlMaster` telemetry polling for peer cluster nodes.
    pub ssh: SshConfig,
    /// Optional `ntfy` alerting on start failures and unexpected serving-group exits.
    pub notify: NotifyConfig,
    /// Optional `astrolabe` CLI runner for on-demand smoke tests and benchmarks.
    pub astrolabe: AstrolabeConfig,
    /// Optional ComfyUI integration (absent disables `/api/comfy/*` and `/api/full/*`).
    pub comfy: Option<ComfyConfig>,
    /// Auxiliary services across any Spark node (`[[service]]` in `uplink.toml`).
    #[serde(rename = "service")]
    pub services: Vec<ServiceConfig>,
    /// Optional native TLS configuration (PEM certificate chain and private key).
    pub tls: Option<TlsConfig>,
    /// Optional overrides/additions/removals for the companion tools registry (`GET /api/tools`).
    pub tools: Vec<ToolEntry>,
    /// Fleet OS & firmware maintenance and power settings (`POST /api/maintenance/update|reboot|shutdown`).
    pub maintenance: MaintenanceConfig,
    /// Ignition recipe catalog & `/mnt/models` download/cleanup settings.
    pub catalog: CatalogConfig,
    /// Physical CX-7 fabric topology (`ring`, `chain`, or `switched`) for valid TP placement.
    pub topology: TopologyConfig,
    /// Disk rotation & retention caps for audit logs, benchmark reports, and `--detach` logs.
    pub retention: RetentionConfig,
    /// Optional outbound webhooks or commands fired whenever serving models change (`[[gateway_hook]]`).
    #[serde(rename = "gateway_hook")]
    pub gateway_hooks: Vec<GatewayHookConfig>,
    /// Optional unified OpenAI pass-through router (`[openai]`, e.g. `:7979`) routing `/v1/*` by
    /// served model across all active HyperFlare rank-0 endpoints.
    pub openai: OpenAiRouterConfig,
    /// Optional default schedule for Quiet Hours / off-hours unload (`[quiet_hours]`).
    /// Runtime edits via `/api/quiet-hours` persist to `state_dir/quiet-hours.json`.
    pub quiet_hours: crate::quiet_hours::QuietHoursConfig,
    /// Optional read-only NUT UPS monitor & two-stage battery protection (`[ups]`).
    pub ups: crate::ups::UpsConfig,
    /// Optional fleet-wide HyperFlare build, install, and parity verification (`[flare_update]`).
    pub flare_update: crate::flare_update::FlareUpdateConfig,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
pub struct RecipeSourceConfig {
    /// Short label for badges (e.g. `"main"`, `"jmni"`, `"my-fork"`).
    pub name: String,
    /// GitHub `owner/repo` (e.g. `"local-inference-lab/hyperflare-recipes"`).
    #[serde(default)]
    pub repo: Option<String>,
    /// Git branch or tag [default: `"main"`].
    #[serde(default = "default_branch")]
    pub branch: String,
    /// Optional local checkout path (skips GitHub fetch when set).
    #[serde(default)]
    pub local_path: Option<PathBuf>,
    /// Whether this source acts as an authoritative official baseline in catalog diffing.
    /// Defaults to `true` for the first source or a source named `"main"`, and `false` for forks.
    #[serde(default)]
    pub baseline: Option<bool>,
}

fn default_branch() -> String {
    "main".to_owned()
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
pub struct CoreSourceConfig {
    /// Short label for badges (e.g. `"local-inference-lab"`, `"jmni-labs"`).
    pub name: String,
    /// Hugging Face org/author to scan for `*-FLARE` repositories.
    #[serde(default)]
    pub org: Option<String>,
    /// Optional explicit Hugging Face `owner/repo` to include directly.
    #[serde(default)]
    pub repo: Option<String>,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(default)]
pub struct CatalogConfig {
    /// Destination directory for source checkpoints (`hf download --local-dir <models_dir>/<name>`).
    pub models_dir: PathBuf,
    /// Optional local NVMe directory for `hf download` of FLARE cores (defaults to `~/hyperflare/flare-cores`).
    pub cores_dir: Option<PathBuf>,
    /// Path to the `hf` CLI executable (or `hf` on PATH).
    pub hf_program: PathBuf,
    /// Seconds parsed recipe and core catalogs stay cached before automatic refresh.
    pub cache_ttl_seconds: u64,
    /// Maximum seconds a single model or core download may run.
    pub timeout_seconds: u64,
    /// Recipe repositories to inspect (first `"main"` entry is the baseline; others diff against it).
    pub recipes: Vec<RecipeSourceConfig>,
    /// Published FLARE core Hugging Face orgs or explicit repos (`GET /api/catalog/cores`).
    pub cores: Vec<CoreSourceConfig>,
}

impl CatalogConfig {
    /// Local directory for Hugging Face FLARE core downloads (`target = "cores"`).
    ///
    /// Kept separate from `models_dir` (which is often shared NFS storage for Ignition source
    /// checkpoints) so Flare does not stream prepared core files over the network. Defaults to
    /// `~/hyperflare/flare-cores` when `cores_dir` is unset.
    pub fn effective_cores_dir(&self) -> PathBuf {
        if let Some(dir) = &self.cores_dir {
            return dir.clone();
        }
        let home = std::env::var_os("HOME").map_or_else(|| PathBuf::from("."), PathBuf::from);
        home.join("hyperflare/flare-cores")
    }

    /// Flare's native prepared-core cache root (`paths.core_cache` from `~/.config/flare/config.toml`,
    /// else `~/.cache/flare/cores`).
    pub fn flare_core_cache_dir() -> PathBuf {
        let home = std::env::var_os("HOME").map_or_else(|| PathBuf::from("."), PathBuf::from);
        let cfg_path = home.join(".config/flare/config.toml");
        if let Ok(text) = std::fs::read_to_string(&cfg_path)
            && let Ok(val) = toml::from_str::<toml::Value>(&text)
            && let Some(raw) = val
                .get("paths")
                .and_then(|p| p.get("core_cache"))
                .and_then(toml::Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
        {
            return crate::util::expand_tilde_path(Path::new(raw));
        }
        home.join(".cache/flare/cores")
    }
}

impl Default for CatalogConfig {
    fn default() -> Self {
        Self {
            models_dir: PathBuf::from("/mnt/models"),
            cores_dir: None,
            hf_program: PathBuf::from("hf"),
            cache_ttl_seconds: 1800,
            timeout_seconds: 14400,
            recipes: vec![
                RecipeSourceConfig {
                    name: "main".into(),
                    repo: Some("local-inference-lab/hyperflare-recipes".into()),
                    branch: "main".into(),
                    local_path: None,
                    baseline: Some(true),
                },
                RecipeSourceConfig {
                    name: "diffusion".into(),
                    repo: Some("local-inference-lab/hyperflare-diffusion-recipes".into()),
                    branch: "main".into(),
                    local_path: None,
                    baseline: Some(true),
                },
            ],
            cores: vec![
                CoreSourceConfig {
                    name: "local-inference-lab".into(),
                    org: Some("local-inference-lab".into()),
                    repo: None,
                },
                CoreSourceConfig {
                    name: "jmni-labs".into(),
                    org: Some("JMNI-Labs".into()),
                    repo: None,
                },
            ],
        }
    }
}

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ToolCheckKind {
    #[default]
    None,
    GithubRelease,
    GithubCommit,
    Pypi,
}

impl ToolCheckKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::GithubRelease => "github_release",
            Self::GithubCommit => "github_commit",
            Self::Pypi => "pypi",
        }
    }
}

/// One companion tool entry in `[[tools]]`. Setting `enabled = false` hides a built-in default;
/// reusing a built-in `name` overrides only the fields specified; a new `name` appends a tool.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
pub struct ToolEntry {
    pub name: String,
    #[serde(default)]
    pub program: Option<PathBuf>,
    #[serde(default)]
    pub version_args: Option<Vec<String>>,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub check: Option<ToolCheckKind>,
    /// GitHub `owner/repo` for update checks (`github_release`/`github_commit`) and the
    /// project hyperlink shown by Aurora.
    #[serde(default)]
    pub repo: Option<String>,
    /// PyPI package name when `check` is `pypi`.
    #[serde(default)]
    pub package: Option<String>,
    /// Optional guided install or upgrade command shown in Settings.
    #[serde(default)]
    pub install_hint: Option<String>,
    #[serde(default)]
    pub enabled: Option<bool>,
}

/// Fleet OS & firmware update settings (`apt` + `fwupdmgr` + gated `reboot`).
#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(default)]
pub struct MaintenanceConfig {
    /// Non-reboot upgrade command executed on each node (locally on controller, over SSH on peers).
    pub upgrade_cmd: Vec<String>,
    /// Reboot command executed on explicit operator confirmation (`POST /api/maintenance/reboot`).
    pub reboot_cmd: Vec<String>,
    /// Power-off command executed on explicit operator confirmation (`POST /api/maintenance/shutdown`).
    pub shutdown_cmd: Vec<String>,
    /// Maximum seconds one node's upgrade step may take.
    pub timeout_seconds: u64,
    /// Maximum seconds to poll rebooted Sparks for a fresh boot ID (`0` disables post-reboot
    /// readiness verification) [default: `300`].
    pub verify_reboot_timeout_seconds: u64,
    /// Seconds between post-reboot readiness poll attempts (clamped to `1..=min(timeout, 60)`)
    /// [default: `5`].
    pub verify_reboot_poll_seconds: u64,
    /// Optional custom boot-ID probe command (`[prog, arg..., <node>]` returning line 1 = boot ID,
    /// line 2 = uptime seconds in decimal). Line 2 uptime is used as fallback evidence when no
    /// pre-reboot `boot_id` baseline was captured; without either a changed `boot_id` or bounded
    /// uptime, verification will fail rather than false-positive. Empty uses
    /// `/proc/sys/kernel/random/boot_id` + `/proc/uptime` locally and over SSH on peers.
    pub verify_boot_cmd: Vec<String>,
    /// Optional explicit list of nodes to update; empty auto-discovers all Orbit nodes.
    pub nodes: Vec<String>,
}

impl Default for MaintenanceConfig {
    fn default() -> Self {
        Self {
            upgrade_cmd: vec![
                "sudo".into(),
                "-n".into(),
                "/usr/local/bin/chaldea-spark-update".into(),
                "upgrade".into(),
            ],
            reboot_cmd: vec![
                "sudo".into(),
                "-n".into(),
                "/usr/local/bin/chaldea-spark-update".into(),
                "reboot".into(),
            ],
            shutdown_cmd: vec![
                "sudo".into(),
                "-n".into(),
                "/usr/local/bin/chaldea-spark-update".into(),
                "shutdown".into(),
            ],
            timeout_seconds: 1800,
            verify_reboot_timeout_seconds: 300,
            verify_reboot_poll_seconds: 5,
            verify_boot_cmd: Vec::new(),
            nodes: Vec::new(),
        }
    }
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
pub struct TlsConfig {
    /// Path to PEM certificate (or fullchain) file.
    pub cert: PathBuf,
    /// Path to PEM private key file (mode 0600 recommended).
    pub key: PathBuf,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(default)]
pub struct ComfyConfig {
    /// Local ComfyUI HTTP base URL (e.g. `http://127.0.0.1:7676`).
    pub url: String,
    /// Optional public URL shown in API responses (defaults to `url`).
    pub public_url: Option<String>,
    /// Command (as words) to start ComfyUI, e.g. `["/home/operator/.local/bin/comfy", "start"]`.
    pub start: Vec<String>,
    /// Command (as words) to stop ComfyUI, e.g. `["/home/operator/.local/bin/comfy", "stop"]`.
    pub stop: Vec<String>,
    /// Path to `comfyui.log` streamed by `GET /api/comfy/logs`.
    pub log: Option<PathBuf>,
    /// Optional path to `comfyui.pid` (distinguishes `starting` from `stopped`).
    pub pid_file: Option<PathBuf>,
    /// Optional default Flare group used by `POST /api/full/start` when `group` is omitted.
    pub default_group: Option<String>,
    /// Seconds a ComfyUI start may take until `/system_stats` answers.
    pub start_timeout_seconds: u64,
    /// Seconds the ComfyUI stop command may take.
    pub stop_timeout_seconds: u64,
}

impl Default for ComfyConfig {
    fn default() -> Self {
        Self {
            url: "http://127.0.0.1:7676".to_owned(),
            public_url: None,
            start: Vec::new(),
            stop: Vec::new(),
            log: None,
            pid_file: None,
            default_group: None,
            start_timeout_seconds: 210,
            stop_timeout_seconds: 60,
        }
    }
}

#[derive(Clone, Deserialize, PartialEq, Eq)]
#[serde(default)]
pub struct NotifyConfig {
    /// Target ntfy topic URL (e.g. `http://192.0.2.10:8080/chaldea` or `https://ntfy.sh/topic`).
    /// Absent disables notifications.
    pub ntfy_url: Option<String>,
    /// Optional Bearer token sent to ntfy.
    pub token: Option<String>,
    /// Optional environment variable containing the ntfy Bearer token (e.g.
    /// `CHALDEA_NTFY_TOKEN`, loaded from `uplink.env`). `token` takes precedence when set.
    pub token_env: Option<String>,
    /// Send an alert when a start or switch operation fails.
    pub on_start_failure: bool,
    /// Send an alert when a serving group exits unexpectedly outside an operator stop/switch.
    pub on_unexpected_exit: bool,
    /// Send an alert when a model or FLARE core download finishes (succeeded or failed).
    pub on_download_complete: bool,
    /// Send an alert when Spark OS/firmware maintenance pauses for reboot review or fails.
    pub on_maintenance_ready: bool,
    /// Send a debounced alert when any GPU reports active thermal throttling (`HW-THERM`/`SW-THERM`).
    pub on_thermal_throttle: bool,
    /// Send an alert when a cluster node stays unreachable beyond `node_unreachable_after_seconds`
    /// (and a recovery notice when it returns).
    pub on_node_unreachable: bool,
    /// Seconds a node must remain unreachable before alerting [default: `30`].
    pub node_unreachable_after_seconds: u64,
    /// Send a debounced alert when a unified-memory node's free RAM stays below `low_memory_gib`.
    pub on_low_memory: bool,
    /// Free-memory threshold in GiB for `on_low_memory` [default: `6`].
    pub low_memory_gib: u64,
    /// Send a low-priority alert when Quiet Hours unloads or auto-resumes workloads.
    pub on_quiet_hours: bool,
    /// Send ntfy alerts when UPS enters battery mode, restores mains, or triggers auto-shutdown.
    pub on_ups: bool,
}

impl std::fmt::Debug for NotifyConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NotifyConfig")
            .field("ntfy_url", &self.ntfy_url)
            .field("token", &self.token.as_ref().map(|_| "[REDACTED]"))
            .field(
                "token_env",
                &self
                    .token_env
                    .as_deref()
                    .map(crate::util::sanitize_env_var_display),
            )
            .field("on_start_failure", &self.on_start_failure)
            .field("on_unexpected_exit", &self.on_unexpected_exit)
            .field("on_download_complete", &self.on_download_complete)
            .field("on_maintenance_ready", &self.on_maintenance_ready)
            .field("on_thermal_throttle", &self.on_thermal_throttle)
            .field("on_node_unreachable", &self.on_node_unreachable)
            .field(
                "node_unreachable_after_seconds",
                &self.node_unreachable_after_seconds,
            )
            .field("on_low_memory", &self.on_low_memory)
            .field("low_memory_gib", &self.low_memory_gib)
            .field("on_quiet_hours", &self.on_quiet_hours)
            .field("on_ups", &self.on_ups)
            .finish()
    }
}

impl Default for NotifyConfig {
    fn default() -> Self {
        Self {
            ntfy_url: None,
            token: None,
            token_env: None,
            on_start_failure: true,
            on_unexpected_exit: true,
            on_download_complete: true,
            on_maintenance_ready: true,
            on_thermal_throttle: true,
            on_node_unreachable: true,
            node_unreachable_after_seconds: 30,
            on_low_memory: true,
            low_memory_gib: 6,
            on_quiet_hours: true,
            on_ups: true,
        }
    }
}

impl NotifyConfig {
    /// Resolve the effective ntfy Bearer token from `token` or the configured environment variable.
    pub fn effective_token(&self) -> Option<String> {
        self.effective_token_with(|name| std::env::var(name).ok())
    }

    /// Like [`Self::effective_token`] but with an injected environment lookup (for deterministic tests).
    pub fn effective_token_with<F>(&self, env_lookup: F) -> Option<String>
    where
        F: Fn(&str) -> Option<String>,
    {
        if let Some(token) = self
            .token
            .as_deref()
            .map(str::trim)
            .filter(|token| !token.is_empty())
        {
            return Some(token.to_owned());
        }
        let name = self.token_env.as_deref()?.trim();
        if !crate::util::is_valid_env_var_name(name) {
            return None;
        }
        env_lookup(name)
            .map(|value| value.trim().to_owned())
            .filter(|value| !value.is_empty())
    }
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(default)]
pub struct AstrolabeConfig {
    /// Path to the `astrolabe` executable (or `astrolabe` on PATH).
    pub program: PathBuf,
    /// Seconds an `astrolabe run` may take before being terminated.
    pub timeout_seconds: u64,
    /// Optional absolute directory for Astrolabe suite artifacts (e.g. Tetris HTML).
    /// Absent uses `<state_dir>/benchmarks/artifacts`.
    pub output_dir: Option<PathBuf>,
}

impl Default for AstrolabeConfig {
    fn default() -> Self {
        Self {
            program: PathBuf::from("astrolabe"),
            timeout_seconds: 1800,
            output_dir: None,
        }
    }
}

impl AstrolabeConfig {
    /// Configured non-empty custom `output_dir` (trimmed), if any.
    pub fn configured_output_dir(&self) -> Option<PathBuf> {
        self.output_dir.as_deref().and_then(|p| {
            let trimmed = p.to_string_lossy();
            let trimmed = trimmed.trim();
            (!trimmed.is_empty()).then(|| PathBuf::from(trimmed))
        })
    }

    /// Directory where Astrolabe runs and writes suite artifacts (e.g. Tetris HTML).
    /// Returns the configured `output_dir` when set and non-empty, otherwise
    /// `<state_dir>/benchmarks/artifacts`.
    pub fn effective_output_dir(&self, state_dir: &Path) -> PathBuf {
        self.configured_output_dir()
            .unwrap_or_else(|| state_dir.join("benchmarks").join("artifacts"))
    }
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(default)]
pub struct SshConfig {
    /// Poll non-local cluster nodes over multiplexed SSH for host CPU/RAM/power and extra NVML
    /// readings (GPU power, max clocks, throttle reasons, active compute processes).
    pub enabled: bool,
    /// Optional default SSH username applied when a node target has no `user@` prefix.
    pub user: Option<String>,
    /// Seconds between SSH telemetry polls per peer node.
    pub interval_seconds: u64,
    /// Optional path to `orbit.toml` for resolving node names to fabric IPs [default:
    /// `~/.config/flare/orbit.toml`]. Only `name` and `address` are read; keys are never opened.
    pub orbit_config: Option<PathBuf>,
    /// Explicit map from Orbit node name to SSH destination (alias from `~/.ssh/config` or
    /// `user@host`), e.g. `spark-1 = "spark-1-fabric"`.
    pub nodes: BTreeMap<String, String>,
}

impl Default for SshConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            user: None,
            interval_seconds: 2,
            orbit_config: None,
            nodes: BTreeMap::new(),
        }
    }
}

#[derive(Clone, Copy, Debug, Default, Deserialize, serde::Serialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum GatewayHookKind {
    /// Outbound HTTP/HTTPS POST or PUT webhook (e.g. Bifrost refresh or external sync listener).
    #[default]
    Webhook,
    /// Operator-configured local command receiving live model topology in `CHALDEA_*` env vars.
    Command,
}

impl GatewayHookKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Webhook => "webhook",
            Self::Command => "command",
        }
    }
}

#[derive(Clone, Copy, Debug, Default, Deserialize, serde::Serialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum GatewayHookPayload {
    /// Chaldea JSON topology payload (`event`, `at`, `added`, `removed`, `active`).
    #[default]
    Chaldea,
    /// Empty body (for trigger-only refresh endpoints).
    Empty,
}

impl GatewayHookPayload {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Chaldea => "chaldea",
            Self::Empty => "empty",
        }
    }
}

/// One outbound gateway sync hook (`[[gateway_hook]]` in `uplink.toml`), fired whenever the
/// cluster's serving model set changes or when triggered via `POST /api/gateway/sync`.
#[derive(Clone, Deserialize, PartialEq, Eq)]
#[serde(default)]
pub struct GatewayHookConfig {
    /// Unique operator label shown in `GET /api/gateway`, logs, and audit entries.
    pub name: String,
    /// Whether this hook is active [default: `true`].
    pub enabled: bool,
    /// Driver: `"webhook"` (default) or `"command"`.
    pub kind: GatewayHookKind,
    /// Target `http://` or `https://` URL when `kind = "webhook"`.
    pub url: Option<String>,
    /// HTTP method for webhooks (`"POST"` or `"PUT"`) [default: `"POST"`].
    pub method: String,
    /// Body format for webhooks: `"chaldea"` (JSON) or `"empty"` [default: `"chaldea"`].
    pub payload: GatewayHookPayload,
    /// Optional Bearer token sent in `Authorization: Bearer ...` (redacted in Debug & `/api/config`).
    pub token: Option<String>,
    /// Optional environment variable name holding a Bearer token (used when `token` is absent).
    pub token_env: Option<String>,
    /// Optional extra HTTP headers sent on webhook requests (values redacted in Debug & `/api/config`).
    pub headers: BTreeMap<String, String>,
    /// Optional map of HTTP header name -> environment variable name resolved at delivery time
    /// (e.g. `Authorization = "BIFROST_AUTH_HEADER"` loaded from `uplink.env`; values are never
    /// logged or returned by `/api/config`).
    pub header_envs: BTreeMap<String, String>,
    /// Command words executed when `kind = "command"`.
    pub command: Vec<String>,
    /// Seconds each hook delivery may take [default: `10`].
    pub timeout_seconds: u64,
}

impl std::fmt::Debug for GatewayHookConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let redacted_headers: BTreeMap<&str, &str> = self
            .headers
            .keys()
            .map(|k| (k.as_str(), "[REDACTED]"))
            .collect();
        let safe_token_env = self
            .token_env
            .as_deref()
            .map(crate::util::sanitize_env_var_display);
        let safe_header_envs: BTreeMap<&str, &str> = self
            .header_envs
            .iter()
            .map(|(k, v)| (k.as_str(), crate::util::sanitize_env_var_display(v)))
            .collect();
        f.debug_struct("GatewayHookConfig")
            .field("name", &self.name)
            .field("enabled", &self.enabled)
            .field("kind", &self.kind)
            .field("url", &self.url)
            .field("method", &self.method)
            .field("payload", &self.payload)
            .field("token", &self.token.as_ref().map(|_| "[REDACTED]"))
            .field("token_env", &safe_token_env)
            .field("headers", &redacted_headers)
            .field("header_envs", &safe_header_envs)
            .field("command", &self.command)
            .field("timeout_seconds", &self.timeout_seconds)
            .finish()
    }
}

impl Default for GatewayHookConfig {
    fn default() -> Self {
        Self {
            name: String::new(),
            enabled: true,
            kind: GatewayHookKind::Webhook,
            url: None,
            method: "POST".to_owned(),
            payload: GatewayHookPayload::Chaldea,
            token: None,
            token_env: None,
            headers: BTreeMap::new(),
            header_envs: BTreeMap::new(),
            command: Vec::new(),
            timeout_seconds: 10,
        }
    }
}

/// Default bind address for the optional unified OpenAI pass-through router (`[openai]`).
pub const DEFAULT_OPENAI_LISTEN: &str = "0.0.0.0:7979";
/// Default max request body size accepted by `[openai]` (32 MiB to accommodate vision payloads).
pub const DEFAULT_OPENAI_MAX_BODY_BYTES: usize = 32 * 1024 * 1024;
/// Default seconds allowed for an upstream rank-0 server to emit initial HTTP or gRPC response headers.
pub const DEFAULT_OPENAI_RESPONSE_HEADER_TIMEOUT_SECONDS: u64 = 120;

fn default_openai_response_header_timeout_seconds() -> u64 {
    DEFAULT_OPENAI_RESPONSE_HEADER_TIMEOUT_SECONDS
}

/// Action taken when `[openai.hotswap].idle_unload_minutes` expires for an idle group.
#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum IdleUnloadAction {
    /// Stop the group completely (default).
    #[default]
    Stop,
    /// Put the group to Helios GPU sleep instead of stopping it.
    Sleep,
}

impl IdleUnloadAction {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Stop => "stop",
            Self::Sleep => "sleep",
        }
    }
}

/// On-demand model hotswapping settings for the unified OpenAI router (`[openai.hotswap]`).
///
/// Disabled by default (`enabled = false`). When enabled, incoming `/v1/*` requests naming a
/// dormant model mapped to an allowlisted saved Orbit group transparently drain conflicting
/// serving groups via `control::switch`, wait for the target group to become ready (coalescing
/// concurrent callers), and proxy the request straight through.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(default)]
pub struct OpenAiHotswapConfig {
    /// Enable on-demand model hotswapping on the OpenAI router [default: `false`].
    pub enabled: bool,
    /// Explicit allowlist of saved Orbit group names eligible for on-demand hotswap and
    /// `idle_return_group`. When `include_saved_groups = false` (default), an empty list
    /// refuses all automatic swaps (fail-closed).
    pub allowed_groups: Vec<String>,
    /// Automatically include every saved Orbit group reported by `flare orbit ls` in the
    /// hotswappable model list (minus `exclude_groups`) so chat UIs can select and load any
    /// saved group without editing `allowed_groups` [default: `false`].
    pub include_saved_groups: bool,
    /// Saved group names excluded from dynamic hotswap discovery and idle auto-unload.
    pub exclude_groups: Vec<String>,
    /// Optional alias map (`"requested-model-id" = "saved-orbit-group-name"`).
    /// Every target group must be eligible under the effective allowlist.
    pub model_map: std::collections::BTreeMap<String, String>,
    /// Minimum seconds a freshly swapped-in or started group stays loaded before another hotswap
    /// (cluster-wide anti-thrash cooldown), LRU eviction, or idle unload can stop it [default: `60`].
    pub min_dwell_seconds: u64,
    /// Seconds to wait for active requests on conflicting groups to drain before returning `503`
    /// [default: `30`]. `0` disables draining (refuses immediately when busy); positive values are
    /// clamped by `StopDrain` to `5..=1800`s.
    pub drain_timeout_seconds: u64,
    /// Maximum seconds an HTTP client and the swap coordinator wait for a target group to start
    /// [default: `180`, clamped `10..=1800`]. Independent of `uplink.start_timeout_seconds`: if a
    /// cold load exceeds this budget, waiting callers receive `504` while the underlying
    /// `control::switch` continues in the background and records `min_dwell_seconds` upon success.
    pub swap_timeout_seconds: u64,
    /// Maximum concurrent coalesced callers queued behind an in-flight hotswap leader [default: `16`].
    pub max_waiters: usize,
    /// Optional saved Orbit group (must be eligible under the effective allowlist) to restore
    /// automatically after `idle_return_seconds` of zero router and Flare request activity.
    pub idle_return_group: Option<String>,
    /// Idle seconds before restoring `idle_return_group` (`0` disables the idle-return step) [default: `600`].
    pub idle_return_seconds: u64,
    /// Optional standalone per-group idle auto-unload timeout in minutes (`0` disables) [default: `0`].
    /// Works independently of `hotswap.enabled` and gracefully unloads any non-excluded running
    /// Flare group that has seen zero router and Flare traffic for this duration. When
    /// `idle_return_group` is also active, the idle-return baseline group stays warm (exempt from
    /// idle unload) while other auxiliary groups still auto-unload.
    pub idle_unload_minutes: u64,
    /// Action when `idle_unload_minutes` expires: `stop` (default) or `sleep` [default: `stop`].
    /// `sleep` requires the target group to have been launched with `--wake-on-request` so
    /// arriving inference can wake it.
    pub idle_unload_action: IdleUnloadAction,
    /// Sleep level for `idle_unload_action = "sleep"`: `auto` (default; level 2 on unified-memory
    /// nodes, level 1 on discrete GPUs), `1`, or `2`.
    #[serde(default)]
    pub idle_unload_sleep_level: SleepLevel,
    /// Opt-in Uplink-managed wake before routing inference requests to a sleeping group via
    /// `flare orbit wake` [default: `false`].
    pub wake_sleeping_groups: bool,
    /// Optional cap on simultaneously loaded Flare groups when hotswap is enabled (`0` = unlimited /
    /// topology-overlap eviction only) [default: `0`]. When positive, least-recently-used idle
    /// groups are drained and stopped before loading a new target group.
    pub max_loaded_groups: usize,
}

impl OpenAiHotswapConfig {
    /// Normalized set of non-empty allowlisted saved Orbit group names.
    pub fn normalized_allowed_groups(&self) -> std::collections::BTreeSet<String> {
        self.allowed_groups
            .iter()
            .map(|g| g.trim())
            .filter(|g| !g.is_empty())
            .map(str::to_owned)
            .collect()
    }

    /// Normalized set of non-empty excluded group names.
    pub fn normalized_excluded_groups(&self) -> std::collections::BTreeSet<String> {
        self.exclude_groups
            .iter()
            .map(|g| g.trim())
            .filter(|g| !g.is_empty())
            .map(str::to_owned)
            .collect()
    }

    /// Effective eligible group set combining `allowed_groups` with discovered `saved_groups`
    /// (when `include_saved_groups = true`) minus `exclude_groups`.
    pub fn effective_allowed_groups(
        &self,
        saved_groups: Option<&std::collections::BTreeSet<String>>,
    ) -> std::collections::BTreeSet<String> {
        let mut allowed = self.normalized_allowed_groups();
        if self.include_saved_groups
            && let Some(saved) = saved_groups
        {
            allowed.extend(saved.iter().cloned());
        }
        for ex in self.normalized_excluded_groups() {
            allowed.remove(&ex);
        }
        allowed
    }

    /// Normalized `(alias -> target_group)` map containing only trimmed, non-empty pairs whose
    /// target group is present in `allowed`.
    pub fn normalized_model_map(
        &self,
        allowed: &std::collections::BTreeSet<String>,
    ) -> std::collections::BTreeMap<String, String> {
        let mut out = std::collections::BTreeMap::new();
        for (raw_alias, raw_group) in &self.model_map {
            let alias = raw_alias.trim();
            let group = raw_group.trim();
            if !alias.is_empty() && !group.is_empty() && allowed.contains(group) {
                out.insert(alias.to_owned(), group.to_owned());
            }
        }
        out
    }

    /// Clamped HTTP client / swap coordinator wait budget (`10..=1800`s).
    pub fn effective_swap_timeout(&self) -> std::time::Duration {
        std::time::Duration::from_secs(self.swap_timeout_seconds.clamp(10, 1800))
    }

    /// Single fail-closed gate for `idle_return_group` evaluated against `saved_groups`.
    /// Enforces `enabled && idle_return_seconds > 0` and membership in
    /// `effective_allowed_groups(saved_groups)`.
    pub fn effective_idle_return_group(
        &self,
        saved_groups: Option<&std::collections::BTreeSet<String>>,
    ) -> Option<&str> {
        if !self.enabled || self.idle_return_seconds == 0 {
            return None;
        }
        let target = self
            .idle_return_group
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())?;
        self.effective_allowed_groups(saved_groups)
            .contains(target)
            .then_some(target)
    }

    /// JSON policy summary shared by `GET /api/gateway` so operator-facing surfaces always reflect
    /// the exact fail-closed policy enforced by the router and watchdog.
    pub fn policy_snapshot(
        &self,
        saved_groups: Option<&std::collections::BTreeSet<String>>,
    ) -> serde_json::Map<String, serde_json::Value> {
        let effective_allowed: Vec<String> = self
            .effective_allowed_groups(saved_groups)
            .into_iter()
            .collect();
        let mut map = serde_json::Map::new();
        map.insert("enabled".into(), serde_json::json!(self.enabled));
        map.insert(
            "allowed_groups".into(),
            serde_json::json!(self.allowed_groups),
        );
        map.insert(
            "include_saved_groups".into(),
            serde_json::json!(self.include_saved_groups),
        );
        map.insert(
            "exclude_groups".into(),
            serde_json::json!(self.exclude_groups),
        );
        map.insert(
            "effective_allowed_groups".into(),
            serde_json::json!(effective_allowed),
        );
        map.insert("model_map".into(), serde_json::json!(self.model_map));
        map.insert(
            "min_dwell_seconds".into(),
            serde_json::json!(self.min_dwell_seconds),
        );
        map.insert(
            "drain_timeout_seconds".into(),
            serde_json::json!(self.drain_timeout_seconds),
        );
        map.insert(
            "swap_timeout_seconds".into(),
            serde_json::json!(self.swap_timeout_seconds),
        );
        map.insert("max_waiters".into(), serde_json::json!(self.max_waiters));
        map.insert(
            "idle_return_group".into(),
            serde_json::json!(self.effective_idle_return_group(saved_groups)),
        );
        map.insert(
            "idle_return_seconds".into(),
            serde_json::json!(self.idle_return_seconds),
        );
        map.insert(
            "idle_unload_minutes".into(),
            serde_json::json!(self.idle_unload_minutes),
        );
        map.insert(
            "idle_unload_action".into(),
            serde_json::json!(self.idle_unload_action.as_str()),
        );
        map.insert(
            "idle_unload_sleep_level".into(),
            serde_json::json!(self.idle_unload_sleep_level),
        );
        map.insert(
            "wake_sleeping_groups".into(),
            serde_json::json!(self.wake_sleeping_groups),
        );
        map.insert(
            "max_loaded_groups".into(),
            serde_json::json!(self.max_loaded_groups),
        );
        map
    }
}

impl Default for OpenAiHotswapConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            allowed_groups: Vec::new(),
            include_saved_groups: false,
            exclude_groups: Vec::new(),
            model_map: std::collections::BTreeMap::new(),
            min_dwell_seconds: 60,
            drain_timeout_seconds: 30,
            swap_timeout_seconds: 180,
            max_waiters: 16,
            idle_return_group: None,
            idle_return_seconds: 600,
            idle_unload_minutes: 0,
            idle_unload_action: IdleUnloadAction::Stop,
            idle_unload_sleep_level: SleepLevel::Auto,
            wake_sleeping_groups: false,
            max_loaded_groups: 0,
        }
    }
}

/// Optional unified OpenAI-compatible pass-through router (`[openai]` in `uplink.toml`).
///
/// Runs on its own dedicated listener (default `0.0.0.0:7979`) exposing *only* `/v1/*` and
/// `/health` with zero `/api/*` cluster-control routes, authenticated by dedicated inference
/// bearer keys separate from Uplink's admin keys.
#[derive(Clone, Deserialize, PartialEq, Eq)]
#[serde(default)]
pub struct OpenAiRouterConfig {
    /// Enable the unified OpenAI pass-through router [default: `false`].
    pub enabled: bool,
    /// Address and port to bind the OpenAI router on [default: `"0.0.0.0:7979"`].
    pub listen: String,
    /// Optional operator-facing base URL shown in `GET /api/gateway` and Aurora (e.g. `http://192.0.2.10:7979/v1`).
    pub public_url: Option<String>,
    /// Require `Authorization: Bearer <key>` on `/v1/*` routes [default: `true`].
    /// Set to `false` only on trusted private LANs / loopback behind an authenticating gateway.
    pub require_auth: bool,
    /// Static inference-only Bearer keys accepted on `/v1/*` (redacted in Debug & `/api/config`).
    pub api_keys: Vec<String>,
    /// Optional environment variable name holding an inference-only Bearer key.
    pub api_key_env: Option<String>,
    /// Optional stable virtual model alias (e.g. `"active"` or `"current"`) that always routes
    /// directly to the currently serving model without ever triggering an on-demand hotswap.
    /// Returns `503 no_active_model` when no model is currently serving.
    pub active_model_alias: Option<String>,
    /// Also advertise and route `kind = "http"` auxiliary services from `ServiceRegistry` [default: `false`].
    pub include_http_services: bool,
    /// Maximum incoming request body size in bytes [default: 32 MiB].
    pub max_body_bytes: usize,
    /// Seconds allowed to establish TCP connection to a rank-0 Flare server [default: `10`].
    pub connect_timeout_seconds: u64,
    /// Seconds allowed for an upstream rank-0 server to emit HTTP or gRPC response headers
    /// after the request is dispatched [default: `120`, clamped `5..=1800`].
    #[serde(default = "default_openai_response_header_timeout_seconds")]
    pub response_header_timeout_seconds: u64,
    /// Opt-in on-demand model hotswap policy (`[openai.hotswap]`).
    pub hotswap: OpenAiHotswapConfig,
}

impl OpenAiRouterConfig {
    /// Trimmed non-empty `active_model_alias`, if configured.
    pub fn effective_active_model_alias(&self) -> Option<&str> {
        self.active_model_alias
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
    }

    /// Clamped upstream response-header deadline (`5..=1800`s).
    pub fn effective_response_header_timeout(&self) -> std::time::Duration {
        std::time::Duration::from_secs(self.response_header_timeout_seconds.clamp(5, 1800))
    }
}

impl std::fmt::Debug for OpenAiRouterConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let safe_api_key_env = self
            .api_key_env
            .as_deref()
            .map(crate::util::sanitize_env_var_display);
        f.debug_struct("OpenAiRouterConfig")
            .field("enabled", &self.enabled)
            .field("listen", &self.listen)
            .field("public_url", &self.public_url)
            .field("require_auth", &self.require_auth)
            .field("api_keys_count", &self.api_keys.len())
            .field("api_key_env", &safe_api_key_env)
            .field("active_model_alias", &self.active_model_alias)
            .field("include_http_services", &self.include_http_services)
            .field("max_body_bytes", &self.max_body_bytes)
            .field("connect_timeout_seconds", &self.connect_timeout_seconds)
            .field(
                "response_header_timeout_seconds",
                &self.response_header_timeout_seconds,
            )
            .field("hotswap", &self.hotswap)
            .finish()
    }
}

impl Default for OpenAiRouterConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            listen: DEFAULT_OPENAI_LISTEN.to_owned(),
            public_url: None,
            require_auth: true,
            api_keys: Vec::new(),
            api_key_env: None,
            active_model_alias: None,
            include_http_services: false,
            max_body_bytes: DEFAULT_OPENAI_MAX_BODY_BYTES,
            connect_timeout_seconds: 10,
            response_header_timeout_seconds: DEFAULT_OPENAI_RESPONSE_HEADER_TIMEOUT_SECONDS,
            hotswap: OpenAiHotswapConfig::default(),
        }
    }
}

impl Default for Config {
    fn default() -> Self {
        Self {
            schema_version: None,
            flare: PathBuf::from("flare"),
            cluster: None,
            orbit_backend: OrbitBackend::Auto,
            orbit_config: None,
            orbit_key: None,
            orbit_protocol_version: None,
            listen: DEFAULT_LISTEN.to_owned(),
            public_host: None,
            flare_metrics_url: None,
            pre_start: Vec::new(),
            pre_start_timeout_seconds: 120,
            start_timeout_seconds: 1800,
            ssh: SshConfig::default(),
            notify: NotifyConfig::default(),
            astrolabe: AstrolabeConfig::default(),
            comfy: None,
            services: Vec::new(),
            tls: None,
            tools: Vec::new(),
            maintenance: MaintenanceConfig::default(),
            catalog: CatalogConfig::default(),
            topology: TopologyConfig::default(),
            retention: RetentionConfig::default(),
            gateway_hooks: Vec::new(),
            openai: OpenAiRouterConfig::default(),
            quiet_hours: crate::quiet_hours::QuietHoursConfig::default(),
            ups: crate::ups::UpsConfig::default(),
            flare_update: crate::flare_update::FlareUpdateConfig::default(),
        }
    }
}

fn home() -> PathBuf {
    std::env::var_os("HOME").map_or_else(|| PathBuf::from("."), PathBuf::from)
}

/// `~/.config/chaldea`.
pub fn default_directory() -> PathBuf {
    home().join(".config/chaldea")
}

/// `~/.local/state/chaldea`: the pid file and the log of a detached server.
pub fn state_directory() -> PathBuf {
    home().join(".local/state/chaldea")
}

/// State directory for a given `--config-dir`. Uses `~/.local/state/chaldea` for the default
/// configuration directory, and `<config_dir>/state` when an explicit custom directory is passed,
/// so isolated instances do not collide on pid, log, or audit files.
pub fn state_directory_for(config_dir: Option<&Path>) -> PathBuf {
    match config_dir {
        Some(dir) if dir != default_directory() => dir.join("state"),
        _ => state_directory(),
    }
}

/// Parsed `uplink.toml` alongside forward-compatibility diagnostics.
#[derive(Clone, Debug)]
pub struct ConfigLoadReport {
    pub config: Config,
    /// Sorted, deduplicated TOML paths of unrecognized keys ignored during load.
    pub unknown_fields: Vec<String>,
    /// Human-readable warnings (newer `schema_version` and/or unknown fields).
    pub warnings: Vec<String>,
}

fn format_ignored_path(path: serde_ignored::Path<'_>) -> String {
    let mut parts: Vec<String> = Vec::new();
    let mut cur = &path;
    loop {
        match cur {
            serde_ignored::Path::Root => break,
            serde_ignored::Path::Seq { parent, index } => {
                parts.push(format!("[{index}]"));
                cur = parent;
            }
            serde_ignored::Path::Map { parent, key } => {
                parts.push(key.clone());
                cur = parent;
            }
            serde_ignored::Path::Some { parent }
            | serde_ignored::Path::NewtypeStruct { parent }
            | serde_ignored::Path::NewtypeVariant { parent } => {
                cur = parent;
            }
        }
    }
    parts.reverse();
    let mut out = String::new();
    for part in parts {
        if !out.is_empty() && !part.starts_with('[') {
            out.push('.');
        }
        out.push_str(&part);
    }
    out
}

impl Config {
    /// Effective schema version (`CURRENT_SCHEMA_VERSION` when omitted in `uplink.toml`).
    pub fn effective_schema_version(&self) -> u32 {
        self.schema_version.unwrap_or(CURRENT_SCHEMA_VERSION)
    }

    /// Parse `uplink.toml` text with forward-compatibility diagnostics: unknown fields are
    /// collected as warnings rather than fatal errors, while syntax errors, type mismatches,
    /// missing required fields in enabled sections, and `schema_version = 0` still fail fast.
    pub fn parse_str(text: &str) -> Result<ConfigLoadReport, String> {
        let mut unknown = std::collections::BTreeSet::new();
        let deserializer = toml::Deserializer::parse(text).map_err(|error| error.to_string())?;
        let config: Config = serde_ignored::deserialize(deserializer, |path| {
            let formatted = format_ignored_path(path);
            if !formatted.is_empty() {
                unknown.insert(formatted);
            }
        })
        .map_err(|error| error.to_string())?;

        if config.schema_version == Some(0) {
            return Err("schema_version must be >= 1".to_owned());
        }
        if let Some(ref raw_dir) = config.astrolabe.output_dir {
            let trimmed = raw_dir.to_string_lossy();
            let trimmed = trimmed.trim();
            if !trimmed.is_empty() && !Path::new(trimmed).is_absolute() {
                return Err(format!(
                    "astrolabe.output_dir must be an absolute path (got '{trimmed}')"
                ));
            }
        }

        let unknown_fields: Vec<String> = unknown.into_iter().collect();
        let mut warnings = Vec::new();
        if let Some(ver) = config.schema_version
            && ver > CURRENT_SCHEMA_VERSION
        {
            warnings.push(format!(
                "uplink.toml declares schema_version = {ver}, which is newer than supported schema_version = {CURRENT_SCHEMA_VERSION}; unknown fields will be ignored"
            ));
        }
        if !unknown_fields.is_empty() {
            warnings.push(format!(
                "unknown field(s) in uplink.toml ignored for forward-compatibility: {} (check for typos or upgrade Uplink)",
                unknown_fields.join(", ")
            ));
        }
        let flare_settings = crate::flare_update::FlareUpdateSettings::from(&config.flare_update);
        if let Err(err) = crate::flare_update::validate_settings(&flare_settings) {
            warnings.push(format!(
                "[flare_update] in uplink.toml is invalid ({err}); defaulting to safe disabled settings until fixed"
            ));
        }

        Ok(ConfigLoadReport {
            config,
            unknown_fields,
            warnings,
        })
    }

    /// Read `uplink.toml` from `directory`, returning the parsed config plus any
    /// forward-compatibility warnings (missing file yields defaults with no warnings).
    pub fn load_with_report(directory: &Path) -> Result<ConfigLoadReport, Failure> {
        let path = directory.join("uplink.toml");
        match fs::read_to_string(&path) {
            Ok(text) => Self::parse_str(&text)
                .map_err(|error| format!("{}: {error}", path.display()).into()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(ConfigLoadReport {
                config: Self::default(),
                unknown_fields: Vec::new(),
                warnings: Vec::new(),
            }),
            Err(error) => Err(format!("{}: {error}", path.display()).into()),
        }
    }

    /// Read `uplink.toml` from `directory`; a missing file is the defaults.
    pub fn load(directory: &Path) -> Result<Self, Failure> {
        Ok(Self::load_with_report(directory)?.config)
    }

    /// Read `uplink.toml` strictly, rejecting any unknown fields or newer `schema_version`.
    pub fn load_strict(directory: &Path) -> Result<Self, Failure> {
        let path = directory.join("uplink.toml");
        let report = Self::load_with_report(directory)?;
        if !report.warnings.is_empty() {
            return Err(format!("{}: {}", path.display(), report.warnings.join("; ")).into());
        }
        Ok(report.config)
    }

    /// Resolve the effective `orbit.toml` override path, preferring top-level `orbit_config` and
    /// falling back to legacy `[ssh].orbit_config` so every subsystem uses the same path.
    pub fn effective_orbit_config(&self) -> Option<&Path> {
        self.orbit_config
            .as_deref()
            .or(self.ssh.orbit_config.as_deref())
    }
}

static ATOMIC_TMP_SEQ: AtomicU64 = AtomicU64::new(1);

/// Ensure a private Chaldea state/config directory exists with owner-only `0700` permissions.
/// Refuses to follow a symlink at `dir` and unconditionally tightens existing directories to `0700`.
pub(crate) fn ensure_private_dir_0700(dir: &Path) -> std::io::Result<()> {
    match fs::symlink_metadata(dir) {
        Ok(m) if m.file_type().is_symlink() => {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!("refusing to follow symlink directory {}", dir.display()),
            ));
        }
        Ok(m) if !m.is_dir() => {
            return Err(std::io::Error::new(
                std::io::ErrorKind::AlreadyExists,
                format!("{} exists and is not a directory", dir.display()),
            ));
        }
        Ok(_) => {}
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            fs::create_dir_all(dir)?;
        }
        Err(e) => return Err(e),
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(dir, fs::Permissions::from_mode(0o700))?;
    }
    Ok(())
}

/// Atomically persist raw `bytes` to `path` with explicit Unix `mode` (created with `mode` from
/// the start using `O_EXCL` on a unique sibling temp file so there is no world-readable window and
/// concurrent writers never collide). When `private_parent` is true, the parent directory is
/// created/tightened to `0700` via [`ensure_private_dir_0700`].
pub(crate) fn write_atomic_bytes_mode(
    path: &Path,
    bytes: &[u8],
    mode: u32,
    private_parent: bool,
) -> std::io::Result<()> {
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        if private_parent {
            ensure_private_dir_0700(parent)?;
        } else {
            fs::create_dir_all(parent)?;
        }
    }
    let file_name = path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("state.tmp");
    let pid = std::process::id();

    let mut opened: Option<(PathBuf, fs::File)> = None;
    for _ in 0..64 {
        let seq = ATOMIC_TMP_SEQ.fetch_add(1, Ordering::Relaxed);
        let candidate = path.with_file_name(format!(".{file_name}.tmp.{pid}.{seq}"));
        #[cfg(unix)]
        let res = {
            use std::os::unix::fs::OpenOptionsExt;
            fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(mode)
                .open(&candidate)
        };
        #[cfg(not(unix))]
        let res = fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&candidate);
        match res {
            Ok(file) => {
                opened = Some((candidate, file));
                break;
            }
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(e) => return Err(e),
        }
    }
    let (tmp, mut file) = opened.ok_or_else(|| {
        std::io::Error::new(
            std::io::ErrorKind::AlreadyExists,
            format!("could not allocate temp file for {}", path.display()),
        )
    })?;

    let write_res = file.write_all(bytes).and_then(|()| file.sync_all());
    drop(file);
    if let Err(err) = write_res {
        let _ = fs::remove_file(&tmp);
        return Err(err);
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if let Err(err) = fs::set_permissions(&tmp, fs::Permissions::from_mode(mode)) {
            let _ = fs::remove_file(&tmp);
            return Err(err);
        }
    }
    if let Err(err) = fs::rename(&tmp, path) {
        let _ = fs::remove_file(&tmp);
        return Err(err);
    }
    #[cfg(unix)]
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
        && let Ok(dir) = fs::File::open(parent)
    {
        let _ = dir.sync_all();
    }
    Ok(())
}

/// Atomically persist raw `bytes` to `path` with owner-only `0600` permissions inside a `0700`
/// parent directory.
pub(crate) fn write_atomic_bytes_0600(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    write_atomic_bytes_mode(path, bytes, 0o600, true)
}

/// Atomically persist `value` as pretty JSON to `path` with mode `0600`.
pub(crate) fn write_atomic_json_0600<T: Serialize + ?Sized>(
    path: &Path,
    value: &T,
) -> std::io::Result<()> {
    let bytes = serde_json::to_vec_pretty(value)
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
    write_atomic_bytes_0600(path, &bytes)
}

/// Salvage an integer JSON field (e.g. `"id"` or `"next_id"`) from valid OR truncated/corrupt
/// JSON text so job-ID monotonicity survives partial writes or schema drift.
pub(crate) fn salvage_json_u64_field(text: &str, field: &str) -> Option<u64> {
    if let Ok(val) = serde_json::from_str::<serde_json::Value>(text)
        && let Some(n) = val.get(field).and_then(serde_json::Value::as_u64)
    {
        return Some(n);
    }
    let needle = format!("\"{field}\"");
    let mut rest = text;
    while let Some(idx) = rest.find(&needle) {
        let after = &rest[idx + needle.len()..];
        let trimmed = after.trim_start();
        if let Some(after_colon) = trimmed.strip_prefix(':') {
            let digits: String = after_colon
                .trim_start()
                .chars()
                .take_while(|c| c.is_ascii_digit())
                .collect();
            if !digits.is_empty()
                && let Ok(n) = digits.parse::<u64>()
            {
                return Some(n);
            }
        }
        rest = after;
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_missing_file_gives_defaults_and_unknown_fields_warn_without_failing() {
        let directory = std::env::temp_dir().join(format!("chaldea-config-{}", std::process::id()));
        let _ = fs::remove_dir_all(&directory);
        fs::create_dir_all(&directory).unwrap();
        let default_report = Config::load_with_report(&directory).unwrap();
        assert_eq!(default_report.config, Config::default());
        assert!(default_report.unknown_fields.is_empty());
        assert!(default_report.warnings.is_empty());

        fs::write(
            directory.join("uplink.toml"),
            "schema_version = 1\nflare = \"/opt/flare\"\ncluster = \"sparks\"\npublic_host = \"192.0.2.11\"\n\
             orbit_backend = \"wire\"\norbit_protocol_version = 7\n\
             pre_start = [\"/usr/local/bin/purge-all\", \"--quiet\"]\n\
             [ssh]\nenabled = true\nuser = \"operator\"\ninterval_seconds = 3\n\
             [ssh.nodes]\nspark-1 = \"spark-1-fabric\"\n\
             [tls]\ncert = \"/tmp/cert.pem\"\nkey = \"/tmp/key.pem\"\n\
             [[gateway_hook]]\nname = \"gw\"\nurl = \"http://127.0.0.1:9000/sync\"\n\
             [gateway_hook.headers]\nX-Custom = \"val\"\n",
        )
        .unwrap();
        let report = Config::load_with_report(&directory).unwrap();
        assert!(
            report.unknown_fields.is_empty(),
            "dynamic map keys must not trigger unknown_fields: {:?}",
            report.unknown_fields
        );
        assert!(report.warnings.is_empty(), "{:?}", report.warnings);
        let config = report.config;
        assert_eq!(config.schema_version, Some(1));
        assert_eq!(config.effective_schema_version(), 1);
        assert_eq!(
            config.tls,
            Some(TlsConfig {
                cert: PathBuf::from("/tmp/cert.pem"),
                key: PathBuf::from("/tmp/key.pem"),
            })
        );
        assert_eq!(config.flare, PathBuf::from("/opt/flare"));
        assert_eq!(config.cluster.as_deref(), Some("sparks"));
        assert_eq!(config.orbit_backend, OrbitBackend::Wire);
        assert_eq!(config.orbit_protocol_version, Some(7));
        assert_eq!(config.listen, DEFAULT_LISTEN);

        // Invalid [flare_update] settings surface a warning in ConfigLoadReport.
        let bad_flare =
            Config::parse_str("[flare_update]\ncore_dir = \"relative/path\"\n").unwrap();
        assert!(
            bad_flare
                .warnings
                .iter()
                .any(|w| w.contains("[flare_update]")),
            "expected [flare_update] validation warning, got {:?}",
            bad_flare.warnings
        );
        assert_eq!(config.public_host.as_deref(), Some("192.0.2.11"));
        assert_eq!(config.pre_start, ["/usr/local/bin/purge-all", "--quiet"]);
        assert_eq!(config.start_timeout_seconds, 1800);
        assert!(config.ssh.enabled);
        assert_eq!(config.ssh.user.as_deref(), Some("operator"));
        assert_eq!(config.ssh.interval_seconds, 3);
        assert_eq!(
            config.ssh.nodes.get("spark-1").map(String::as_str),
            Some("spark-1-fabric")
        );

        // Unknown top-level, nested, and future sections warn instead of failing load, never
        // leaking field values, while `load_strict` rejects them.
        fs::write(
            directory.join("uplink.toml"),
            "schema_version = 2\nlisen = \"0.0.0.0:1\"\nlisten = \"127.0.0.1:7576\"\n\
             [notify]\ntokn = \"super_secret_typo_value\"\n\
             [tls]\ncert = \"/tmp/c.pem\"\nkey = \"/tmp/k.pem\"\nfuture_opt = true\n\
             [[gateway_hook]]\nname = \"gw\"\nurl = \"http://127.0.0.1:9000/sync\"\nextra = 1\n\
             [future_section]\nenabled = true\nstart = \"02:00\"\n",
        )
        .unwrap();
        let fwd = Config::load_with_report(&directory).unwrap();
        assert_eq!(fwd.config.listen, "127.0.0.1:7576");
        assert_eq!(fwd.config.schema_version, Some(2));
        assert_eq!(
            fwd.unknown_fields,
            vec![
                "future_section",
                "gateway_hook[0].extra",
                "lisen",
                "notify.tokn",
                "tls.future_opt"
            ]
        );
        assert_eq!(fwd.warnings.len(), 2);
        assert!(fwd.warnings[0].contains("schema_version = 2"));
        assert!(fwd.warnings[1].contains("lisen"));
        assert!(fwd.warnings[1].contains("notify.tokn"));
        assert!(fwd.warnings[1].contains("future_section"));
        for w in &fwd.warnings {
            assert!(!w.contains("super_secret_typo_value"));
        }
        assert!(Config::load_strict(&directory).is_err());

        // Invalid schema_version = 0, type errors, and missing required fields still fail fast.
        fs::write(directory.join("uplink.toml"), "schema_version = 0\n").unwrap();
        assert!(Config::load(&directory).is_err());
        fs::write(directory.join("uplink.toml"), "listen = 12345\n").unwrap();
        assert!(Config::load(&directory).is_err());
        fs::write(
            directory.join("uplink.toml"),
            "[tls]\ncert = \"/tmp/only-cert.pem\"\n",
        )
        .unwrap();
        assert!(Config::load(&directory).is_err());

        let _ = fs::remove_dir_all(&directory);
    }

    #[test]
    fn state_directory_follows_explicit_config_dir() {
        assert_eq!(state_directory_for(None), state_directory());
        assert_eq!(
            state_directory_for(Some(&default_directory())),
            state_directory()
        );
        assert_eq!(
            state_directory_for(Some(Path::new("/tmp/chaldea-dev"))),
            PathBuf::from("/tmp/chaldea-dev/state")
        );
    }

    #[test]
    fn parses_gateway_hooks_and_redacts_secrets_in_debug() {
        let dir = std::env::temp_dir().join(format!("chaldea-cfg-gw-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        fs::write(
            dir.join("uplink.toml"),
            r#"
[[gateway_hook]]
name = "dsh-sync"
kind = "webhook"
url = "http://198.51.100.20:7117/sync"
method = "POST"
payload = "chaldea"
token = "super_secret_token"
timeout_seconds = 5

[gateway_hook.headers]
X-Api-Key = "header_secret"

[[gateway_hook]]
name = "bifrost-refresh"
kind = "webhook"
url = "http://192.0.2.23:8080/api/llm-providers/refresh-models"
payload = "empty"
token_env = "BIFROST_ADMIN_TOKEN"

[[gateway_hook]]
name = "local-adapter"
kind = "command"
command = ["/usr/local/bin/sync-gateway"]
enabled = false
"#,
        )
        .unwrap();

        let cfg = Config::load(&dir).unwrap();
        assert_eq!(cfg.gateway_hooks.len(), 3);
        assert_eq!(cfg.gateway_hooks[0].name, "dsh-sync");
        assert_eq!(cfg.gateway_hooks[0].kind, GatewayHookKind::Webhook);
        assert_eq!(cfg.gateway_hooks[0].payload, GatewayHookPayload::Chaldea);
        assert_eq!(cfg.gateway_hooks[0].timeout_seconds, 5);
        assert_eq!(cfg.gateway_hooks[1].payload, GatewayHookPayload::Empty);
        assert_eq!(
            cfg.gateway_hooks[1].token_env.as_deref(),
            Some("BIFROST_ADMIN_TOKEN")
        );
        assert_eq!(cfg.gateway_hooks[2].kind, GatewayHookKind::Command);
        assert!(!cfg.gateway_hooks[2].enabled);

        let dbg = format!("{:?}", cfg.gateway_hooks[0]);
        assert!(!dbg.contains("super_secret_token"));
        assert!(!dbg.contains("header_secret"));
        assert!(dbg.contains("[REDACTED]"));

        // Also verify [openai] router config & key redaction.
        fs::write(
            dir.join("uplink.toml"),
            r#"
[openai]
enabled = true
listen = "0.0.0.0:7979"
public_url = "http://192.0.2.10:7979/v1"
require_auth = true
api_keys = ["sk-super-secret-infer"]
api_key_env = "CHALDEA_OPENAI_KEY"
include_http_services = true
max_body_bytes = 16777216
connect_timeout_seconds = 5
"#,
        )
        .unwrap();
        let ocfg = Config::load(&dir).unwrap();
        assert!(ocfg.openai.enabled);
        assert_eq!(ocfg.openai.listen, "0.0.0.0:7979");
        assert_eq!(
            ocfg.openai.public_url.as_deref(),
            Some("http://192.0.2.10:7979/v1")
        );
        assert!(ocfg.openai.include_http_services);
        assert_eq!(ocfg.openai.max_body_bytes, 16_777_216);
        assert_eq!(
            ocfg.openai.response_header_timeout_seconds,
            DEFAULT_OPENAI_RESPONSE_HEADER_TIMEOUT_SECONDS
        );
        assert_eq!(
            ocfg.openai.effective_response_header_timeout(),
            std::time::Duration::from_secs(120)
        );
        let odbg = format!("{:?}", ocfg.openai);
        assert!(!odbg.contains("sk-super-secret-infer"));

        // Verify explicit response_header_timeout_seconds parsing and clamping bounds (5..=1800s).
        let low = Config::parse_str("[openai]\nresponse_header_timeout_seconds = 2\n").unwrap();
        assert_eq!(low.config.openai.response_header_timeout_seconds, 2);
        assert_eq!(
            low.config.openai.effective_response_header_timeout(),
            std::time::Duration::from_secs(5)
        );
        let mid = Config::parse_str("[openai]\nresponse_header_timeout_seconds = 90\n").unwrap();
        assert_eq!(
            mid.config.openai.effective_response_header_timeout(),
            std::time::Duration::from_secs(90)
        );
        let high = Config::parse_str("[openai]\nresponse_header_timeout_seconds = 9999\n").unwrap();
        assert_eq!(
            high.config.openai.effective_response_header_timeout(),
            std::time::Duration::from_secs(1800)
        );

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn validates_astrolabe_output_dir_and_defaults_to_state_artifacts() {
        let state_dir = PathBuf::from("/var/lib/chaldea");
        let default_cfg = AstrolabeConfig::default();
        assert_eq!(default_cfg.output_dir, None);
        assert_eq!(
            default_cfg.effective_output_dir(&state_dir),
            PathBuf::from("/var/lib/chaldea/benchmarks/artifacts")
        );

        let parsed =
            Config::parse_str("[astrolabe]\noutput_dir = \"/srv/astrolabe-out\"\n").unwrap();
        assert_eq!(
            parsed.config.astrolabe.output_dir,
            Some(PathBuf::from("/srv/astrolabe-out"))
        );
        assert_eq!(
            parsed.config.astrolabe.effective_output_dir(&state_dir),
            PathBuf::from("/srv/astrolabe-out")
        );

        // Whitespace-only falls back to default artifacts dir.
        let empty = Config::parse_str("[astrolabe]\noutput_dir = \"   \"\n").unwrap();
        assert_eq!(
            empty.config.astrolabe.effective_output_dir(&state_dir),
            PathBuf::from("/var/lib/chaldea/benchmarks/artifacts")
        );

        // Relative paths are rejected during Config::parse_str.
        let err =
            Config::parse_str("[astrolabe]\noutput_dir = \"relative/artifacts\"\n").unwrap_err();
        assert!(err.contains("astrolabe.output_dir"), "{err}");
    }
}
