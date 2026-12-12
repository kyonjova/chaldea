//! Fleet-wide HyperFlare update orchestrator (`flare` + `selene` + `hyperflare-recipes`).
//!
//! Executes a two-stage atomic rollout across all Sparks:
//! 1. **Resolving:** Resolves exact commit SHA(s) once on the controller via `git ls-remote`
//!    so every Spark checks out the exact same revision (zero mid-rollout drift).
//! 2. **Building (parallel):** Runs `chaldea-flare-update build` across all target Sparks
//!    simultaneously (`cargo build --locked --release` for `flare` + optional `selene`, plus
//!    optional `hyperflare-recipes` `uv sync` + `heliopause`/`ignition` overlay). If *any*
//!    Spark fails, the rollout halts before Stage 3 so zero `flare-agent` services are touched.
//! 3. **Installing (peers first, controller last):** Atomically updates `~/.local/bin/flare`
//!    (and `selene`) symlinks and runs `flare agent install`.
//! 4. **Verifying (parallel):** Queries every Spark for `core_sha`, `recipes_sha`,
//!    `flare --version`, `selene` status, and `flare-agent.service` active status, producing a
//!    structured Fleet Parity Summary.

use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, BufReader};
use tokio::process::Command;
use tokio::sync::{Semaphore, broadcast, watch};

use crate::api::App;
use crate::config::write_atomic_json_0600;
use crate::maint::{MaintError, MaintRole, check_cluster_idle, resolve_target_nodes, shell_join};
use crate::ssh::{candidate_targets, load_orbit_addresses};
use crate::sys::hostname_short;

const MAX_NODE_LOG_LINES: usize = 2000;
const LS_REMOTE_TIMEOUT: Duration = Duration::from_secs(20);
const INSTALL_TIMEOUT: Duration = Duration::from_secs(180);
const VERIFY_TIMEOUT: Duration = Duration::from_secs(30);

pub const DEFAULT_CORE_DIR: &str = "~/data/projects/hyperflare-inference";
pub const DEFAULT_CORE_REPO_URL: &str = "https://github.com/NVIDIA/hyperflare-inference.git";
pub const DEFAULT_CORE_BRANCH: &str = "main";
pub const DEFAULT_RECIPES_DIR: &str = "~/data/projects/hyperflare-recipes";
pub const DEFAULT_RECIPES_REPO_URL: &str =
    "https://github.com/local-inference-lab/hyperflare-recipes.git";
pub const DEFAULT_RECIPES_BRANCH: &str = "main";
pub const DEFAULT_DIFFUSION_RECIPES_DIR: &str = "~/data/projects/hyperflare-diffusion-recipes";
pub const DEFAULT_DIFFUSION_RECIPES_REPO_URL: &str =
    "https://github.com/local-inference-lab/hyperflare-diffusion-recipes.git";
pub const DEFAULT_DIFFUSION_RECIPES_BRANCH: &str = "main";
pub const DEFAULT_BUILD_TIMEOUT_SECS: u64 = 1800;

fn default_diffusion_recipes_dir() -> String {
    DEFAULT_DIFFUSION_RECIPES_DIR.to_owned()
}
fn default_diffusion_recipes_repo_url() -> String {
    DEFAULT_DIFFUSION_RECIPES_REPO_URL.to_owned()
}
fn default_diffusion_recipes_branch() -> String {
    DEFAULT_DIFFUSION_RECIPES_BRANCH.to_owned()
}

fn now_millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}

fn home_dir() -> PathBuf {
    std::env::var_os("HOME").map_or_else(|| PathBuf::from("."), PathBuf::from)
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RecipesNodeScope {
    /// Sync `hyperflare-recipes` + `heliopause`/`ignition` on all Sparks (required for multi-node Ignition).
    #[default]
    All,
    /// Sync `hyperflare-recipes` only on the controller node.
    Controller,
}

impl RecipesNodeScope {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::All => "all",
            Self::Controller => "controller",
        }
    }

    pub fn parse(raw: &str) -> Result<Self, String> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "all" => Ok(Self::All),
            "controller" => Ok(Self::Controller),
            other => Err(format!(
                "invalid recipes_nodes '{other}' (expected \"all\" or \"controller\")"
            )),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct FlareUpdateConfig {
    pub enabled: bool,
    /// Optional command override for `chaldea-flare-update` (configurable only in `uplink.toml`,
    /// never via HTTP). Empty uses `~/.local/bin/chaldea-flare-update`.
    pub helper_cmd: Vec<String>,
    /// Checkout directory for `hyperflare-inference` on each Spark (absolute or `~/`).
    pub core_dir: String,
    /// Git remote URL (`https://...` or `git@...`) for `hyperflare-inference` or fork.
    pub core_repo_url: String,
    /// Default git branch to build (e.g. `"main"` or `"develop"`).
    pub core_branch: String,
    /// Also build and install `selene-manager` sharing `flare-cli/target`.
    pub build_selene: bool,
    /// Run `flare agent install` after all Sparks finish building.
    pub install_agent: bool,
    /// Also update `hyperflare-recipes` + `uv sync` + local `heliopause`/`ignition` overlay.
    pub update_recipes: bool,
    /// Which Sparks update `hyperflare-recipes` (`"all"` or `"controller"`).
    pub recipes_nodes: RecipesNodeScope,
    /// Checkout directory for `hyperflare-recipes` (absolute or `~/`).
    pub recipes_dir: String,
    /// Git remote URL (`https://...` or `git@...`) for `hyperflare-recipes` or fork.
    pub recipes_repo_url: String,
    /// Default git branch for `hyperflare-recipes`.
    pub recipes_branch: String,
    /// Also update `hyperflare-diffusion-recipes` + `uv sync` + local `heliopause`/`ignition` overlay
    /// and symlink `~/.local/bin/ignition-diffusion`. Opt-in (`false` by default).
    pub update_diffusion_recipes: bool,
    /// Checkout directory for `hyperflare-diffusion-recipes` (absolute or `~/`).
    pub diffusion_recipes_dir: String,
    /// Git remote URL (`https://...` or `git@...`) for `hyperflare-diffusion-recipes` or fork.
    pub diffusion_recipes_repo_url: String,
    /// Default git branch for `hyperflare-diffusion-recipes`.
    pub diffusion_recipes_branch: String,
    /// Per-node build stage timeout in seconds (`60..=7200`, default `1800`).
    pub build_timeout_seconds: u64,
    /// Internal test hook to skip network `git ls-remote` in offline unit tests.
    #[serde(skip)]
    pub skip_ls_remote: bool,
}

impl Default for FlareUpdateConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            helper_cmd: Vec::new(),
            core_dir: DEFAULT_CORE_DIR.to_owned(),
            core_repo_url: DEFAULT_CORE_REPO_URL.to_owned(),
            core_branch: DEFAULT_CORE_BRANCH.to_owned(),
            build_selene: true,
            install_agent: true,
            update_recipes: true,
            recipes_nodes: RecipesNodeScope::All,
            recipes_dir: DEFAULT_RECIPES_DIR.to_owned(),
            recipes_repo_url: DEFAULT_RECIPES_REPO_URL.to_owned(),
            recipes_branch: DEFAULT_RECIPES_BRANCH.to_owned(),
            update_diffusion_recipes: false,
            diffusion_recipes_dir: DEFAULT_DIFFUSION_RECIPES_DIR.to_owned(),
            diffusion_recipes_repo_url: DEFAULT_DIFFUSION_RECIPES_REPO_URL.to_owned(),
            diffusion_recipes_branch: DEFAULT_DIFFUSION_RECIPES_BRANCH.to_owned(),
            build_timeout_seconds: DEFAULT_BUILD_TIMEOUT_SECS,
            skip_ls_remote: false,
        }
    }
}

/// Public HTTP-safe view of `FlareUpdateConfig` (never exposes or accepts `helper_cmd`).
///
/// Persisted to `state_dir/flare-update.json`. Intentionally omits `#[serde(deny_unknown_fields)]`
/// so builds from this release onward tolerate extra keys added by later versions on downgrade
/// (earlier binaries that carried `deny_unknown_fields` still reject newer keys and fall back to
/// `uplink.toml`). Strict request parsing for `POST /api/flare-update/config` lives on
/// [`FlareUpdateSettingsRequest`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FlareUpdateSettings {
    pub enabled: bool,
    pub core_dir: String,
    pub core_repo_url: String,
    pub core_branch: String,
    pub build_selene: bool,
    pub install_agent: bool,
    pub update_recipes: bool,
    pub recipes_nodes: RecipesNodeScope,
    pub recipes_dir: String,
    pub recipes_repo_url: String,
    pub recipes_branch: String,
    #[serde(default)]
    pub update_diffusion_recipes: bool,
    #[serde(default = "default_diffusion_recipes_dir")]
    pub diffusion_recipes_dir: String,
    #[serde(default = "default_diffusion_recipes_repo_url")]
    pub diffusion_recipes_repo_url: String,
    #[serde(default = "default_diffusion_recipes_branch")]
    pub diffusion_recipes_branch: String,
    pub build_timeout_seconds: u64,
}

impl From<FlareUpdateSettingsRequest> for FlareUpdateSettings {
    fn from(r: FlareUpdateSettingsRequest) -> Self {
        Self {
            enabled: r.enabled,
            core_dir: r.core_dir,
            core_repo_url: r.core_repo_url,
            core_branch: r.core_branch,
            build_selene: r.build_selene,
            install_agent: r.install_agent,
            update_recipes: r.update_recipes,
            recipes_nodes: r.recipes_nodes,
            recipes_dir: r.recipes_dir,
            recipes_repo_url: r.recipes_repo_url,
            recipes_branch: r.recipes_branch,
            update_diffusion_recipes: r.update_diffusion_recipes,
            diffusion_recipes_dir: r.diffusion_recipes_dir,
            diffusion_recipes_repo_url: r.diffusion_recipes_repo_url,
            diffusion_recipes_branch: r.diffusion_recipes_branch,
            build_timeout_seconds: r.build_timeout_seconds,
        }
    }
}

/// Strict HTTP request payload for `POST /api/flare-update/config` (rejects unknown fields
/// with `400 Bad Request` while keeping persisted [`FlareUpdateSettings`] downgrade-tolerant).
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FlareUpdateSettingsRequest {
    pub enabled: bool,
    pub core_dir: String,
    pub core_repo_url: String,
    pub core_branch: String,
    pub build_selene: bool,
    pub install_agent: bool,
    pub update_recipes: bool,
    pub recipes_nodes: RecipesNodeScope,
    pub recipes_dir: String,
    pub recipes_repo_url: String,
    pub recipes_branch: String,
    #[serde(default)]
    pub update_diffusion_recipes: bool,
    #[serde(default = "default_diffusion_recipes_dir")]
    pub diffusion_recipes_dir: String,
    #[serde(default = "default_diffusion_recipes_repo_url")]
    pub diffusion_recipes_repo_url: String,
    #[serde(default = "default_diffusion_recipes_branch")]
    pub diffusion_recipes_branch: String,
    pub build_timeout_seconds: u64,
}

impl Default for FlareUpdateSettingsRequest {
    fn default() -> Self {
        let s = FlareUpdateSettings::default();
        Self {
            enabled: s.enabled,
            core_dir: s.core_dir,
            core_repo_url: s.core_repo_url,
            core_branch: s.core_branch,
            build_selene: s.build_selene,
            install_agent: s.install_agent,
            update_recipes: s.update_recipes,
            recipes_nodes: s.recipes_nodes,
            recipes_dir: s.recipes_dir,
            recipes_repo_url: s.recipes_repo_url,
            recipes_branch: s.recipes_branch,
            update_diffusion_recipes: s.update_diffusion_recipes,
            diffusion_recipes_dir: s.diffusion_recipes_dir,
            diffusion_recipes_repo_url: s.diffusion_recipes_repo_url,
            diffusion_recipes_branch: s.diffusion_recipes_branch,
            build_timeout_seconds: s.build_timeout_seconds,
        }
    }
}

impl Default for FlareUpdateSettings {
    fn default() -> Self {
        Self::from(&FlareUpdateConfig::default())
    }
}

impl From<&FlareUpdateConfig> for FlareUpdateSettings {
    fn from(c: &FlareUpdateConfig) -> Self {
        Self {
            enabled: c.enabled,
            core_dir: c.core_dir.clone(),
            core_repo_url: c.core_repo_url.clone(),
            core_branch: c.core_branch.clone(),
            build_selene: c.build_selene,
            install_agent: c.install_agent,
            update_recipes: c.update_recipes,
            recipes_nodes: c.recipes_nodes,
            recipes_dir: c.recipes_dir.clone(),
            recipes_repo_url: c.recipes_repo_url.clone(),
            recipes_branch: c.recipes_branch.clone(),
            update_diffusion_recipes: c.update_diffusion_recipes,
            diffusion_recipes_dir: c.diffusion_recipes_dir.clone(),
            diffusion_recipes_repo_url: c.diffusion_recipes_repo_url.clone(),
            diffusion_recipes_branch: c.diffusion_recipes_branch.clone(),
            build_timeout_seconds: c.build_timeout_seconds,
        }
    }
}

pub fn validate_repo_url(label: &str, url: &str) -> Result<String, String> {
    let trimmed = url.trim();
    if trimmed.is_empty() || trimmed.len() > 256 {
        return Err(format!("{label} must be 1..=256 characters"));
    }
    if !(trimmed.starts_with("https://") || trimmed.starts_with("git@")) {
        return Err(format!(
            "{label} must start with https:// or git@ (got '{trimmed}')"
        ));
    }
    if trimmed.bytes().any(|b| {
        !b.is_ascii_graphic()
            || matches!(
                b,
                b';' | b'|'
                    | b'&'
                    | b'$'
                    | b'`'
                    | b'\''
                    | b'"'
                    | b'\\'
                    | b'('
                    | b')'
                    | b'<'
                    | b'>'
                    | b'*'
                    | b'?'
                    | b'{'
                    | b'}'
                    | b'['
                    | b']'
                    | b'!'
                    | b'#'
            )
    }) {
        return Err(format!("{label} contains disallowed characters"));
    }
    if let Some(rest) = trimmed.strip_prefix("https://") {
        let host = rest.split('/').next().unwrap_or("");
        if host.is_empty() || !host.contains('.') || rest.len() <= host.len() + 1 {
            return Err(format!(
                "{label} must include a valid host and repository path"
            ));
        }
    } else if let Some(rest) = trimmed.strip_prefix("git@") {
        let (host, path) = rest
            .split_once(':')
            .ok_or_else(|| format!("{label} git@ URL must contain ':' separator"))?;
        if host.is_empty() || path.is_empty() || path.starts_with('-') {
            return Err(format!(
                "{label} must include a valid host and repository path"
            ));
        }
    }
    Ok(trimmed.to_owned())
}

pub fn validate_branch_name(label: &str, branch: &str) -> Result<String, String> {
    let trimmed = branch.trim();
    if trimmed.is_empty() || trimmed.len() > 128 {
        return Err(format!("{label} must be 1..=128 characters"));
    }
    if trimmed.starts_with('-')
        || trimmed.starts_with('/')
        || trimmed.starts_with('.')
        || trimmed.ends_with('/')
        || trimmed.ends_with('.')
        || trimmed.ends_with(".lock")
        || trimmed.contains("..")
        || trimmed.contains("//")
        || trimmed.contains("@{")
    {
        return Err(format!("invalid {label} '{trimmed}'"));
    }
    if !trimmed
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'/'))
    {
        return Err(format!("{label} contains disallowed characters"));
    }
    Ok(trimmed.to_owned())
}

pub fn validate_safe_dir(label: &str, dir: &str) -> Result<String, String> {
    let trimmed = dir.trim();
    if trimmed.is_empty() || trimmed.len() > 256 {
        return Err(format!("{label} must be 1..=256 characters"));
    }
    if !(trimmed.starts_with('/') || trimmed.starts_with("~/")) {
        return Err(format!("{label} must start with '/' or '~/'"));
    }
    if trimmed.split('/').any(|seg| seg == "..") {
        return Err(format!("{label} must not contain '..' segments"));
    }
    if !trimmed
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'/' | b'.' | b'_' | b'-' | b'~' | b'+'))
    {
        return Err(format!("{label} contains disallowed characters"));
    }
    Ok(trimmed.to_owned())
}

pub fn validate_settings(s: &FlareUpdateSettings) -> Result<FlareUpdateSettings, String> {
    let core_dir = validate_safe_dir("core_dir", &s.core_dir)?;
    let core_repo_url = validate_repo_url("core_repo_url", &s.core_repo_url)?;
    let core_branch = validate_branch_name("core_branch", &s.core_branch)?;
    let recipes_dir = validate_safe_dir("recipes_dir", &s.recipes_dir)?;
    let recipes_repo_url = validate_repo_url("recipes_repo_url", &s.recipes_repo_url)?;
    let recipes_branch = validate_branch_name("recipes_branch", &s.recipes_branch)?;
    let diffusion_recipes_dir =
        validate_safe_dir("diffusion_recipes_dir", &s.diffusion_recipes_dir)?;
    let diffusion_recipes_repo_url =
        validate_repo_url("diffusion_recipes_repo_url", &s.diffusion_recipes_repo_url)?;
    let diffusion_recipes_branch =
        validate_branch_name("diffusion_recipes_branch", &s.diffusion_recipes_branch)?;
    if !(60..=7200).contains(&s.build_timeout_seconds) {
        return Err("build_timeout_seconds must be between 60 and 7200".into());
    }
    Ok(FlareUpdateSettings {
        enabled: s.enabled,
        core_dir,
        core_repo_url,
        core_branch,
        build_selene: s.build_selene,
        install_agent: s.install_agent,
        update_recipes: s.update_recipes,
        recipes_nodes: s.recipes_nodes,
        recipes_dir,
        recipes_repo_url,
        recipes_branch,
        update_diffusion_recipes: s.update_diffusion_recipes,
        diffusion_recipes_dir,
        diffusion_recipes_repo_url,
        diffusion_recipes_branch,
        build_timeout_seconds: s.build_timeout_seconds,
    })
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FlareUpdateState {
    Resolving,
    Building,
    Installing,
    Verifying,
    Succeeded,
    Failed,
    Cancelled,
}

impl FlareUpdateState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Resolving => "resolving",
            Self::Building => "building",
            Self::Installing => "installing",
            Self::Verifying => "verifying",
            Self::Succeeded => "succeeded",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
        }
    }

    pub fn is_active(self) -> bool {
        matches!(
            self,
            Self::Resolving | Self::Building | Self::Installing | Self::Verifying
        )
    }
}

impl std::fmt::Display for FlareUpdateState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FlareNodeStatus {
    Pending,
    Building,
    Built,
    Installing,
    Installed,
    Verifying,
    Verified,
    Failed,
    Skipped,
}

pub const UPSTREAM_CORE_REPO_URL: &str = "https://github.com/NVIDIA/hyperflare-inference.git";
pub const UPSTREAM_CORE_BRANCH: &str = "main";
const REMOTE_CHECK_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_CONCURRENT_VERIFIES: usize = 2;
const DEFAULT_CHECK_REMOTE: bool = true;

fn default_check_remote() -> bool {
    DEFAULT_CHECK_REMOTE
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FlareNodeParity {
    pub core_sha: Option<String>,
    #[serde(default)]
    pub built_core_sha: Option<String>,
    pub core_branch: Option<String>,
    pub recipes_sha: Option<String>,
    #[serde(default)]
    pub diffusion_recipes_sha: Option<String>,
    pub flare_version: Option<String>,
    pub selene_status: Option<String>,
    pub agent_state: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct NodeFlareState {
    pub name: String,
    pub role: MaintRole,
    pub order: usize,
    pub status: FlareNodeStatus,
    pub exit_code: Option<i32>,
    pub error: Option<String>,
    #[serde(default)]
    pub parity: FlareNodeParity,
    #[serde(default)]
    pub log: Vec<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct FlareUpdateTarget {
    pub core_dir: String,
    pub core_repo_url: String,
    pub core_branch: String,
    pub pinned_core_sha: Option<String>,
    pub build_selene: bool,
    pub install_agent: bool,
    pub update_recipes: bool,
    pub recipes_nodes: RecipesNodeScope,
    pub recipes_dir: String,
    pub recipes_repo_url: String,
    pub recipes_branch: String,
    pub pinned_recipes_sha: Option<String>,
    #[serde(default)]
    pub update_diffusion_recipes: bool,
    #[serde(default = "default_diffusion_recipes_dir")]
    pub diffusion_recipes_dir: String,
    #[serde(default = "default_diffusion_recipes_repo_url")]
    pub diffusion_recipes_repo_url: String,
    #[serde(default = "default_diffusion_recipes_branch")]
    pub diffusion_recipes_branch: String,
    #[serde(default)]
    pub pinned_diffusion_recipes_sha: Option<String>,
    pub clean_dirty: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct FlareUpdateJob {
    pub id: u64,
    pub state: FlareUpdateState,
    pub requested_by: String,
    pub started_at: u64,
    pub finished_at: Option<u64>,
    pub target: FlareUpdateTarget,
    pub agents_untouched: bool,
    pub parity_ok: Option<bool>,
    #[serde(default)]
    pub parity_mismatches: Vec<String>,
    pub any_failed: bool,
    pub error: Option<String>,
    pub order: Vec<String>,
    pub nodes: BTreeMap<String, NodeFlareState>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct RemoteRevisionStatus {
    pub core_repo_url: String,
    pub core_branch: String,
    pub remote_core_sha: Option<String>,
    pub core_update_available: Option<bool>,
    pub core_remote_error: Option<String>,
    pub upstream_core_url: String,
    pub upstream_core_branch: String,
    pub upstream_main_sha: Option<String>,
    pub upstream_differs: Option<bool>,
    pub upstream_error: Option<String>,
    #[serde(default)]
    pub recipes_checked: bool,
    pub recipes_repo_url: Option<String>,
    pub recipes_branch: Option<String>,
    pub remote_recipes_sha: Option<String>,
    pub recipes_update_available: Option<bool>,
    pub recipes_remote_error: Option<String>,
    #[serde(default)]
    pub diffusion_recipes_checked: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub diffusion_recipes_repo_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub diffusion_recipes_branch: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remote_diffusion_recipes_sha: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub diffusion_recipes_update_available: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub diffusion_recipes_remote_error: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ParityReport {
    pub checked_at: u64,
    pub parity_ok: bool,
    pub mismatches: Vec<String>,
    pub order: Vec<String>,
    pub nodes: BTreeMap<String, FlareNodeParity>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remote: Option<RemoteRevisionStatus>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
struct PersistedFlareState {
    #[serde(default)]
    next_id: u64,
    #[serde(default)]
    job: Option<FlareUpdateJob>,
    #[serde(default)]
    last_parity: Option<ParityReport>,
}

#[derive(Clone, Debug)]
pub enum FlareUpdateEvent {
    State(Box<FlareUpdateJob>),
    Line {
        job: u64,
        node: String,
        stream: &'static str,
        line: String,
    },
}

pub fn event_to_json(ev: &FlareUpdateEvent) -> (&'static str, Value) {
    match ev {
        FlareUpdateEvent::State(job) => ("state", json!(job)),
        FlareUpdateEvent::Line {
            job,
            node,
            stream,
            line,
        } => (
            "line",
            json!({
                "job": job,
                "node": node,
                "stream": stream,
                "line": line,
            }),
        ),
    }
}

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StartFlareUpdateRequest {
    #[serde(default)]
    pub core_repo_url: Option<String>,
    #[serde(default)]
    pub core_branch: Option<String>,
    #[serde(default)]
    pub core_dir: Option<String>,
    #[serde(default)]
    pub update_recipes: Option<bool>,
    #[serde(default)]
    pub recipes_nodes: Option<RecipesNodeScope>,
    #[serde(default)]
    pub recipes_repo_url: Option<String>,
    #[serde(default)]
    pub recipes_branch: Option<String>,
    #[serde(default)]
    pub recipes_dir: Option<String>,
    #[serde(default)]
    pub update_diffusion_recipes: Option<bool>,
    #[serde(default)]
    pub diffusion_recipes_repo_url: Option<String>,
    #[serde(default)]
    pub diffusion_recipes_branch: Option<String>,
    #[serde(default)]
    pub diffusion_recipes_dir: Option<String>,
    #[serde(default)]
    pub build_selene: Option<bool>,
    #[serde(default)]
    pub install_agent: Option<bool>,
    #[serde(default)]
    pub clean_dirty: bool,
    #[serde(default)]
    pub force: bool,
    #[serde(default)]
    pub nodes: Vec<String>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct VerifyFlareRequest {
    #[serde(default)]
    pub nodes: Vec<String>,
    #[serde(default = "default_check_remote")]
    pub check_remote: bool,
    #[serde(default)]
    pub core_repo_url: Option<String>,
    #[serde(default)]
    pub core_branch: Option<String>,
    #[serde(default)]
    pub recipes_repo_url: Option<String>,
    #[serde(default)]
    pub recipes_branch: Option<String>,
    #[serde(default)]
    pub diffusion_recipes_repo_url: Option<String>,
    #[serde(default)]
    pub diffusion_recipes_branch: Option<String>,
}

impl VerifyFlareRequest {
    /// Returns true if the caller supplied any remote target override (admin-only).
    pub fn has_remote_override(&self) -> bool {
        self.core_repo_url.is_some()
            || self.core_branch.is_some()
            || self.recipes_repo_url.is_some()
            || self.recipes_branch.is_some()
            || self.diffusion_recipes_repo_url.is_some()
            || self.diffusion_recipes_branch.is_some()
    }
}

impl Default for VerifyFlareRequest {
    fn default() -> Self {
        Self {
            nodes: Vec::new(),
            check_remote: DEFAULT_CHECK_REMOTE,
            core_repo_url: None,
            core_branch: None,
            recipes_repo_url: None,
            recipes_branch: None,
            diffusion_recipes_repo_url: None,
            diffusion_recipes_branch: None,
        }
    }
}

pub struct FlareUpdateManager {
    state_dir: PathBuf,
    helper_cmd: Vec<String>,
    skip_ls_remote: bool,
    settings: Mutex<FlareUpdateSettings>,
    inner: Mutex<Inner>,
    events: broadcast::Sender<FlareUpdateEvent>,
    verify_slots: Arc<Semaphore>,
    persist_lock: Mutex<()>,
}

struct Inner {
    next_id: u64,
    job: Option<FlareUpdateJob>,
    last_parity: Option<ParityReport>,
    cancel_tx: Option<watch::Sender<bool>>,
    lease: Option<crate::api::FleetLeaseGuard>,
}

impl FlareUpdateManager {
    pub fn open(config: &FlareUpdateConfig, state_dir: PathBuf) -> Self {
        let mut settings = FlareUpdateSettings::from(config);
        let persisted_path = state_dir.join("flare-update.json");
        if let Ok(raw) = fs::read_to_string(&persisted_path) {
            match serde_json::from_str::<FlareUpdateSettings>(&raw) {
                Ok(loaded) => match validate_settings(&loaded) {
                    Ok(valid) => settings = valid,
                    Err(e) => {
                        tracing::warn!(path = %persisted_path.display(), error = %e, "ignoring invalid persisted flare-update.json");
                    }
                },
                Err(e) => {
                    tracing::warn!(path = %persisted_path.display(), error = %e, "ignoring unreadable persisted flare-update.json");
                }
            }
        }
        let job_path = state_dir.join("flare-update-job.json");
        let mut next_id = 1u64;
        let mut job = None;
        let mut last_parity = None;
        if let Ok(raw) = fs::read_to_string(&job_path) {
            match serde_json::from_str::<PersistedFlareState>(&raw) {
                Ok(mut persisted) => {
                    next_id = persisted.next_id.max(1);
                    if let Some(mut loaded_job) = persisted.job.take() {
                        next_id = next_id.max(loaded_job.id.saturating_add(1));
                        if loaded_job.state.is_active() {
                            loaded_job.state = FlareUpdateState::Failed;
                            loaded_job.finished_at = Some(now_millis());
                            loaded_job.any_failed = true;
                            loaded_job.error =
                                Some("interrupted by Uplink restart before completion".to_owned());
                            for ns in loaded_job.nodes.values_mut() {
                                if matches!(
                                    ns.status,
                                    FlareNodeStatus::Building
                                        | FlareNodeStatus::Installing
                                        | FlareNodeStatus::Verifying
                                ) {
                                    ns.status = FlareNodeStatus::Failed;
                                    ns.error = Some("interrupted by Uplink restart".to_owned());
                                }
                            }
                            let updated = PersistedFlareState {
                                next_id,
                                job: Some(loaded_job.clone()),
                                last_parity: persisted.last_parity.clone(),
                            };
                            if let Err(err) = write_atomic_json_0600(&job_path, &updated) {
                                tracing::warn!(path = %job_path.display(), error = %err, "failed to persist reconciled flare-update-job.json");
                            }
                        }
                        job = Some(loaded_job);
                    }
                    last_parity = persisted.last_parity;
                }
                Err(err) => {
                    tracing::warn!(path = %job_path.display(), error = %err, "could not parse persisted flare-update-job.json");
                    if let Some(n) = crate::config::salvage_json_u64_field(&raw, "next_id") {
                        next_id = next_id.max(n);
                    }
                    if let Some(id) = crate::config::salvage_json_u64_field(&raw, "id") {
                        next_id = next_id.max(id.saturating_add(1));
                    }
                }
            }
        }
        let (events, _) = broadcast::channel(512);
        Self {
            state_dir,
            helper_cmd: config.helper_cmd.clone(),
            skip_ls_remote: config.skip_ls_remote,
            settings: Mutex::new(settings),
            inner: Mutex::new(Inner {
                next_id,
                job,
                last_parity,
                cancel_tx: None,
                lease: None,
            }),
            events,
            verify_slots: Arc::new(Semaphore::new(MAX_CONCURRENT_VERIFIES)),
            persist_lock: Mutex::new(()),
        }
    }

    fn persist_latest(&self) {
        let _io = self.persist_lock.lock().unwrap_or_else(|e| e.into_inner());
        let state = {
            let guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            PersistedFlareState {
                next_id: guard.next_id,
                job: guard.job.clone(),
                last_parity: guard.last_parity.clone(),
            }
        };
        let path = self.state_dir.join("flare-update-job.json");
        if let Err(err) = write_atomic_json_0600(&path, &state) {
            tracing::warn!(path = %path.display(), error = %err, "failed to persist flare-update-job.json");
        }
    }

    /// Reconcile any active Fleet HyperFlare update as interrupted right before Uplink shuts down.
    pub fn mark_shutdown_interrupted(&self) {
        let updated = {
            let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            let Some(job) = guard.job.as_mut().filter(|j| j.state.is_active()) else {
                return;
            };
            job.state = FlareUpdateState::Failed;
            job.finished_at = Some(now_millis());
            job.any_failed = true;
            job.error = Some("interrupted by Uplink shutdown".to_owned());
            for ns in job.nodes.values_mut() {
                if matches!(
                    ns.status,
                    FlareNodeStatus::Building
                        | FlareNodeStatus::Installing
                        | FlareNodeStatus::Verifying
                ) {
                    ns.status = FlareNodeStatus::Failed;
                    ns.error = Some("interrupted by Uplink shutdown".to_owned());
                }
            }
            guard.lease = None;
            guard.cancel_tx = None;
            true
        };
        if updated {
            self.persist_latest();
        }
    }

    pub fn settings(&self) -> FlareUpdateSettings {
        self.settings
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    pub fn update_settings(
        &self,
        next: FlareUpdateSettings,
    ) -> Result<FlareUpdateSettings, String> {
        let valid = validate_settings(&next)?;
        let path = self.state_dir.join("flare-update.json");
        write_atomic_json_0600(&path, &valid)
            .map_err(|e| format!("cannot save {}: {e}", path.display()))?;
        *self.settings.lock().unwrap_or_else(|e| e.into_inner()) = valid.clone();
        Ok(valid)
    }

    pub fn helper_installed(&self) -> bool {
        if !self.helper_cmd.is_empty() {
            return true;
        }
        home_dir().join(".local/bin/chaldea-flare-update").is_file()
    }

    pub fn snapshot(
        &self,
    ) -> (
        FlareUpdateSettings,
        Option<FlareUpdateJob>,
        Option<ParityReport>,
    ) {
        let settings = self.settings();
        let guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        (settings, guard.job.clone(), guard.last_parity.clone())
    }

    pub fn is_active(&self) -> bool {
        let guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        guard.job.as_ref().is_some_and(|j| j.state.is_active())
    }

    pub fn subscribe(&self) -> broadcast::Receiver<FlareUpdateEvent> {
        self.events.subscribe()
    }

    fn emit_state(&self, job: &FlareUpdateJob) {
        let _ = self
            .events
            .send(FlareUpdateEvent::State(Box::new(job.clone())));
    }

    fn update_job(&self, id: u64, f: impl FnOnce(&mut FlareUpdateJob)) -> Option<FlareUpdateJob> {
        let snap = {
            let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            let job = guard.job.as_mut()?;
            if job.id != id {
                return None;
            }
            f(job);
            let snap = job.clone();
            if !snap.state.is_active() {
                guard.lease = None;
            }
            snap
        };
        self.persist_latest();
        self.emit_state(&snap);
        Some(snap)
    }

    fn append_line(&self, id: u64, node: &str, stream: &'static str, line: String) {
        let emit = {
            let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            let Some(job) = guard.job.as_mut() else {
                return;
            };
            if job.id != id {
                return;
            }
            if let Some(ns) = job.nodes.get_mut(node) {
                if ns.log.len() >= MAX_NODE_LOG_LINES {
                    let drop_n = ns.log.len() + 1 - MAX_NODE_LOG_LINES;
                    ns.log.drain(0..drop_n);
                }
                ns.log.push(line.clone());
                true
            } else {
                false
            }
        };
        if emit {
            let _ = self.events.send(FlareUpdateEvent::Line {
                job: id,
                node: node.to_owned(),
                stream,
                line,
            });
        }
    }

    pub fn cancel(&self, requested_by: &str) -> Result<FlareUpdateJob, MaintError> {
        let (snap, cancel_tx) = {
            let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            let Some(job) = guard.job.as_mut() else {
                return Err(MaintError::Conflict(
                    "no fleet Flare update job exists".into(),
                ));
            };
            if !job.state.is_active() {
                return Err(MaintError::Conflict(format!(
                    "fleet Flare update job is already {}",
                    job.state
                )));
            }
            job.error = Some(format!("cancellation requested by {requested_by}"));
            (job.clone(), guard.cancel_tx.clone())
        };
        if let Some(tx) = cancel_tx {
            let _ = tx.send(true);
        }
        self.emit_state(&snap);
        Ok(snap)
    }
}

/// Parse `CHALDEA_VERIFY_*=value` markers emitted by `chaldea-flare-update verify`.
pub fn parse_verify_output(lines: &[String]) -> FlareNodeParity {
    let mut p = FlareNodeParity::default();
    for line in lines {
        let trimmed = line.trim();
        let Some((k, v)) = trimmed.split_once('=') else {
            continue;
        };
        let val = v.trim();
        let opt = (!val.is_empty() && val != "-").then(|| val.to_owned());
        match k {
            "CHALDEA_VERIFY_CORE_SHA" => p.core_sha = opt,
            "CHALDEA_VERIFY_BUILT_CORE_SHA" => p.built_core_sha = opt,
            "CHALDEA_VERIFY_CORE_BRANCH" => p.core_branch = opt,
            "CHALDEA_VERIFY_RECIPES_SHA" => p.recipes_sha = opt,
            "CHALDEA_VERIFY_DIFFUSION_RECIPES_SHA" => p.diffusion_recipes_sha = opt,
            "CHALDEA_VERIFY_FLARE_VERSION" => p.flare_version = opt,
            "CHALDEA_VERIFY_SELENE" => p.selene_status = opt,
            "CHALDEA_VERIFY_AGENT_STATE" => p.agent_state = opt,
            _ => {}
        }
    }
    p
}

/// Evaluate fleet-wide revision & binary parity across all participating Sparks.
pub fn compute_fleet_parity(
    nodes: &[(String, MaintRole, FlareNodeParity)],
    update_recipes: bool,
    update_diffusion_recipes: bool,
    recipes_nodes: RecipesNodeScope,
    build_selene: bool,
    install_agent: bool,
) -> (bool, Vec<String>) {
    let mut mismatches = Vec::new();
    if nodes.is_empty() {
        return (false, vec!["no nodes checked".into()]);
    }

    // 1. Core SHA parity (and built-binary vs checkout SHA consistency when marker exists)
    let mut core_shas: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for (name, _, p) in nodes {
        match p.core_sha.as_deref() {
            Some(sha) if !sha.is_empty() => {
                core_shas
                    .entry(sha.to_owned())
                    .or_default()
                    .push(name.clone());
                if let Some(built) = p.built_core_sha.as_deref()
                    && !built.is_empty()
                    && !shas_match(built, sha)
                {
                    if built == "binary-modified" {
                        mismatches.push(format!(
                            "{name}: installed flare binary changed outside Chaldea (binary-modified; repo at {sha}) — re-run `chaldea-flare-update install` or trigger a Fleet Flare Update to refresh"
                        ));
                    } else {
                        mismatches.push(format!(
                            "{name}: installed flare binary ({built}) differs from checked-out repo ({sha}) — rebuild needed"
                        ));
                    }
                }
            }
            _ => mismatches.push(format!("{name}: missing core git SHA")),
        }
    }
    if core_shas.len() > 1 {
        let detail = core_shas
            .iter()
            .map(|(sha, ns)| format!("{sha} ({})", ns.join(",")))
            .collect::<Vec<_>>()
            .join(" vs ");
        mismatches.push(format!("core SHA mismatch across fleet: {detail}"));
    }

    // 2. Flare binary version parity
    let mut flare_vers: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for (name, _, p) in nodes {
        match p.flare_version.as_deref() {
            Some(ver) if !ver.is_empty() => {
                flare_vers
                    .entry(ver.to_owned())
                    .or_default()
                    .push(name.clone());
            }
            _ => mismatches.push(format!(
                "{name}: flare binary not found or --version failed"
            )),
        }
    }
    if flare_vers.len() > 1 {
        let detail = flare_vers
            .iter()
            .map(|(ver, ns)| format!("'{ver}' ({})", ns.join(",")))
            .collect::<Vec<_>>()
            .join(" vs ");
        mismatches.push(format!("flare --version mismatch across fleet: {detail}"));
    }

    // 3. Recipes & diffusion recipes SHA parity (when enabled)
    if update_recipes {
        check_repo_sha_parity(
            nodes,
            recipes_nodes,
            "hyperflare-recipes",
            "recipes",
            |p| p.recipes_sha.as_deref(),
            &mut mismatches,
        );
    }
    if update_diffusion_recipes {
        check_repo_sha_parity(
            nodes,
            recipes_nodes,
            "hyperflare-diffusion-recipes",
            "diffusion recipes",
            |p| p.diffusion_recipes_sha.as_deref(),
            &mut mismatches,
        );
    }

    // 4. Selene binary presence (when enabled)
    if build_selene {
        for (name, _, p) in nodes {
            if p.selene_status.as_deref() != Some("installed") {
                mismatches.push(format!(
                    "{name}: selene binary {}",
                    p.selene_status.as_deref().unwrap_or("missing")
                ));
            }
        }
    }

    // 5. flare-agent active status (when enabled)
    if install_agent {
        for (name, _, p) in nodes {
            if p.agent_state.as_deref() != Some("active") {
                mismatches.push(format!(
                    "{name}: flare-agent is {}",
                    p.agent_state.as_deref().unwrap_or("unknown")
                ));
            }
        }
    }

    (mismatches.is_empty(), mismatches)
}

fn check_repo_sha_parity(
    nodes: &[(String, MaintRole, FlareNodeParity)],
    scope: RecipesNodeScope,
    repo_label: &str,
    mismatch_label: &str,
    extract_sha: impl Fn(&FlareNodeParity) -> Option<&str>,
    mismatches: &mut Vec<String>,
) {
    let mut shas: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for (name, role, p) in nodes {
        if scope == RecipesNodeScope::Controller && *role != MaintRole::Controller {
            continue;
        }
        match extract_sha(p) {
            Some(sha) if !sha.is_empty() && sha != "missing" && sha != "skipped" => {
                shas.entry(sha.to_owned()).or_default().push(name.clone());
            }
            _ => mismatches.push(format!("{name}: missing {repo_label} git SHA")),
        }
    }
    if shas.len() > 1 {
        let detail = shas
            .iter()
            .map(|(sha, ns)| format!("{sha} ({})", ns.join(",")))
            .collect::<Vec<_>>()
            .join(" vs ");
        mismatches.push(format!(
            "{mismatch_label} SHA mismatch across fleet: {detail}"
        ));
    }
}

fn short_sha(sha: &str) -> String {
    sha.trim()
        .chars()
        .take(7)
        .collect::<String>()
        .to_ascii_lowercase()
}

/// Prefix-safe, case-insensitive git SHA match (requires at least 7 hex chars on both sides).
pub fn shas_match(a: &str, b: &str) -> bool {
    let a = a.trim();
    let b = b.trim();
    if a.len() < 7 || b.len() < 7 {
        return false;
    }
    if !a.bytes().all(|c| c.is_ascii_hexdigit()) || !b.bytes().all(|c| c.is_ascii_hexdigit()) {
        return false;
    }
    let min_len = a.len().min(b.len());
    a[..min_len].eq_ignore_ascii_case(&b[..min_len])
}

pub struct RemoteRepoProbe<'a> {
    pub url: &'a str,
    pub branch: &'a str,
    pub scope: RecipesNodeScope,
    pub result: Result<String, String>,
}

fn evaluate_remote_repo_probe(
    nodes: &[(String, MaintRole, FlareNodeParity)],
    probe: RemoteRepoProbe<'_>,
    extract_sha: impl Fn(&FlareNodeParity) -> Option<&str>,
) -> (String, String, Option<String>, Option<bool>, Option<String>) {
    let url = probe.url.to_owned();
    let branch = probe.branch.to_owned();
    match probe.result {
        Ok(full_sha) => {
            let short = short_sha(&full_sha);
            let relevant: Vec<Option<&str>> = nodes
                .iter()
                .filter(|(_, role, _)| {
                    probe.scope == RecipesNodeScope::All || *role == MaintRole::Controller
                })
                .map(|(_, _, p)| extract_sha(p).filter(|s| *s != "skipped" && *s != "missing"))
                .collect();
            let update_available = if !relevant.is_empty() && relevant.iter().all(|s| s.is_some()) {
                let all_match = relevant
                    .iter()
                    .all(|s| s.is_some_and(|local| shas_match(local, &full_sha)));
                Some(!all_match)
            } else {
                None
            };
            (url, branch, Some(short), update_available, None)
        }
        Err(err) => (url, branch, None, None, Some(err)),
    }
}

/// Compare per-node installed/checked-out SHAs against remote branch heads and upstream NVIDIA `main`.
pub fn build_remote_revision_status(
    nodes: &[(String, MaintRole, FlareNodeParity)],
    core_repo_url: &str,
    core_branch: &str,
    remote_core: Result<String, String>,
    upstream_main: Result<String, String>,
    recipes_target: Option<RemoteRepoProbe<'_>>,
    diffusion_recipes_target: Option<RemoteRepoProbe<'_>>,
) -> RemoteRevisionStatus {
    let mut st = RemoteRevisionStatus {
        core_repo_url: core_repo_url.to_owned(),
        core_branch: core_branch.to_owned(),
        upstream_core_url: UPSTREAM_CORE_REPO_URL.to_owned(),
        upstream_core_branch: UPSTREAM_CORE_BRANCH.to_owned(),
        ..RemoteRevisionStatus::default()
    };

    // Effective fleet core SHA per node: prefer the actual built-binary marker when present.
    let node_core_shas: Vec<Option<&str>> = nodes
        .iter()
        .map(|(_, _, p)| p.built_core_sha.as_deref().or(p.core_sha.as_deref()))
        .collect();

    match remote_core {
        Ok(full_sha) => {
            let short = short_sha(&full_sha);
            if !node_core_shas.is_empty() && node_core_shas.iter().all(|s| s.is_some()) {
                let all_match = node_core_shas
                    .iter()
                    .all(|s| s.is_some_and(|local| shas_match(local, &full_sha)));
                st.core_update_available = Some(!all_match);
            }
            st.remote_core_sha = Some(short);
        }
        Err(err) => {
            st.core_remote_error = Some(err);
        }
    }

    match upstream_main {
        Ok(full_sha) => {
            let short = short_sha(&full_sha);
            if !node_core_shas.is_empty() && node_core_shas.iter().all(|s| s.is_some()) {
                let all_match = node_core_shas
                    .iter()
                    .all(|s| s.is_some_and(|local| shas_match(local, &full_sha)));
                st.upstream_differs = Some(!all_match);
            }
            st.upstream_main_sha = Some(short);
        }
        Err(err) => {
            st.upstream_error = Some(err);
        }
    }

    if let Some(probe) = recipes_target {
        let (url, branch, remote_sha, update_avail, remote_err) =
            evaluate_remote_repo_probe(nodes, probe, |p| p.recipes_sha.as_deref());
        st.recipes_checked = true;
        st.recipes_repo_url = Some(url);
        st.recipes_branch = Some(branch);
        st.remote_recipes_sha = remote_sha;
        st.recipes_update_available = update_avail;
        st.recipes_remote_error = remote_err;
    }

    if let Some(probe) = diffusion_recipes_target {
        let (url, branch, remote_sha, update_avail, remote_err) =
            evaluate_remote_repo_probe(nodes, probe, |p| p.diffusion_recipes_sha.as_deref());
        st.diffusion_recipes_checked = true;
        st.diffusion_recipes_repo_url = Some(url);
        st.diffusion_recipes_branch = Some(branch);
        st.remote_diffusion_recipes_sha = remote_sha;
        st.diffusion_recipes_update_available = update_avail;
        st.diffusion_recipes_remote_error = remote_err;
    }

    st
}

async fn resolve_remote_sha_with_timeout(
    url: &str,
    branch: &str,
    timeout: Duration,
) -> Result<String, String> {
    let ref_spec = format!("refs/heads/{branch}");
    let mut cmd = Command::new("git");
    cmd.args(["ls-remote", "--heads", "--", url, &ref_spec])
        .env("GIT_TERMINAL_PROMPT", "0")
        .env("GIT_ASKPASS", "true")
        .env(
            "GIT_SSH_COMMAND",
            "ssh -o BatchMode=yes -o ConnectTimeout=5 -o StrictHostKeyChecking=yes",
        )
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    #[cfg(unix)]
    #[allow(unsafe_code)]
    unsafe {
        cmd.pre_exec(|| {
            if libc::setpgid(0, 0) != 0 {
                return Err(std::io::Error::last_os_error());
            }
            Ok(())
        });
    }
    let mut child = cmd
        .spawn()
        .map_err(|e| format!("failed to run git ls-remote: {e}"))?;
    let mut stdout_pipe = child
        .stdout
        .take()
        .ok_or_else(|| "failed to capture git ls-remote stdout".to_owned())?;
    let mut stderr_pipe = child
        .stderr
        .take()
        .ok_or_else(|| "failed to capture git ls-remote stderr".to_owned())?;

    let (status, stdout_bytes, stderr_bytes) = match tokio::time::timeout(timeout, async {
        let mut out_buf = Vec::new();
        let mut err_buf = Vec::new();
        let (status, _, _) = tokio::try_join!(
            child.wait(),
            stdout_pipe.read_to_end(&mut out_buf),
            stderr_pipe.read_to_end(&mut err_buf),
        )?;
        Ok::<_, std::io::Error>((status, out_buf, err_buf))
    })
    .await
    {
        Ok(res) => res.map_err(|e| format!("failed to wait on git ls-remote: {e}"))?,
        Err(_) => {
            #[cfg(unix)]
            if let Some(pid) = child.id() {
                #[allow(unsafe_code)]
                unsafe {
                    let _ = libc::kill(-(pid as libc::pid_t), libc::SIGKILL);
                }
            }
            let _ = child.kill().await;
            let _ = child.wait().await;
            return Err(format!(
                "git ls-remote {url} timed out after {}s",
                timeout.as_secs()
            ));
        }
    };
    if !status.success() {
        let stderr = String::from_utf8_lossy(&stderr_bytes).trim().to_owned();
        return Err(format!("git ls-remote {url} {branch} failed: {stderr}"));
    }
    let stdout = String::from_utf8_lossy(&stdout_bytes);
    let sha = stdout
        .lines()
        .next()
        .and_then(|l| l.split_whitespace().next())
        .unwrap_or("")
        .trim();
    if sha.len() < 7 || !sha.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(format!(
            "branch '{branch}' not found on remote {url} (git ls-remote returned no commit SHA)"
        ));
    }
    Ok(sha.to_owned())
}

async fn resolve_remote_sha(url: &str, branch: &str) -> Result<String, String> {
    resolve_remote_sha_with_timeout(url, branch, LS_REMOTE_TIMEOUT).await
}

fn spawn_helper_command(
    app: &App,
    role: MaintRole,
    ssh_target: Option<&str>,
    phase_args: &[String],
) -> Result<tokio::process::Child, String> {
    let helper_cmd = &app.flare_update.helper_cmd;
    if role == MaintRole::Controller {
        let (prog, mut args) = if helper_cmd.is_empty() {
            (
                home_dir()
                    .join(".local/bin/chaldea-flare-update")
                    .to_string_lossy()
                    .into_owned(),
                Vec::new(),
            )
        } else {
            (helper_cmd[0].clone(), helper_cmd[1..].to_vec())
        };
        args.extend(phase_args.iter().cloned());
        let mut cmd = Command::new(&prog);
        cmd.args(&args)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        #[cfg(unix)]
        #[allow(unsafe_code)]
        unsafe {
            cmd.pre_exec(|| {
                libc::setpgid(0, 0);
                Ok(())
            });
        }
        return cmd
            .spawn()
            .map_err(|e| format!("failed to spawn {prog}: {e}"));
    }

    let target = ssh_target.ok_or_else(|| "missing SSH target for peer node".to_owned())?;
    let remote_script = if helper_cmd.is_empty() {
        format!(
            "\"$HOME/.local/bin/chaldea-flare-update\" {}",
            shell_join(phase_args)
        )
    } else {
        let mut full = helper_cmd.clone();
        full.extend(phase_args.iter().cloned());
        shell_join(&full)
    };
    let mut cmd = Command::new("ssh");
    cmd.args([
        "-o",
        "BatchMode=yes",
        "-o",
        "ConnectTimeout=10",
        "-o",
        "ServerAliveInterval=15",
        "-o",
        "ServerAliveCountMax=3",
        "--",
        target,
        "bash",
        "-lc",
        &remote_script,
    ])
    .stdin(Stdio::null())
    .stdout(Stdio::piped())
    .stderr(Stdio::piped())
    .kill_on_drop(true);
    #[cfg(unix)]
    #[allow(unsafe_code)]
    unsafe {
        cmd.pre_exec(|| {
            libc::setpgid(0, 0);
            Ok(())
        });
    }
    cmd.spawn()
        .map_err(|e| format!("failed to spawn ssh to {target}: {e}"))
}

async fn pump_lines<R: AsyncRead + Unpin>(
    reader: R,
    app: Arc<App>,
    job_id: Option<u64>,
    node: String,
    stream: &'static str,
    collected: Arc<Mutex<Vec<String>>>,
) {
    let mut lines = BufReader::new(reader).lines();
    while let Ok(Some(line)) = lines.next_line().await {
        if let Ok(mut buf) = collected.lock() {
            buf.push(line.clone());
        }
        if let Some(id) = job_id {
            app.flare_update.append_line(id, &node, stream, line);
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_node_phase(
    app: Arc<App>,
    job_id: Option<u64>,
    node: &str,
    role: MaintRole,
    phase_args: &[String],
    timeout: Duration,
    cancel_rx: Option<watch::Receiver<bool>>,
    orbit_addrs: &HashMap<String, String>,
) -> Result<Vec<String>, (Option<i32>, String)> {
    let targets: Vec<Option<String>> = if role == MaintRole::Controller {
        vec![None]
    } else {
        let cands = candidate_targets(node, &app.config.ssh, orbit_addrs);
        if cands.is_empty() {
            return Err((None, format!("no SSH target resolved for peer {node}")));
        }
        cands.into_iter().map(Some).collect()
    };

    let mut last_err = String::new();
    for (idx, target) in targets.iter().enumerate() {
        if cancel_rx.as_ref().is_some_and(|rx| *rx.borrow()) {
            return Err((None, "cancelled".into()));
        }
        if let (Some(id), Some(tgt)) = (job_id, target.as_deref()) {
            if idx == 0 {
                app.flare_update.append_line(
                    id,
                    node,
                    "stdout",
                    format!(
                        "[chaldea] running `chaldea-flare-update {}` on {node} via ssh {tgt}",
                        phase_args.first().map_or("", String::as_str)
                    ),
                );
            } else {
                app.flare_update.append_line(
                    id,
                    node,
                    "stderr",
                    format!("[chaldea] retrying {node} via fallback ssh target {tgt}"),
                );
            }
        }
        let mut child = match spawn_helper_command(&app, role, target.as_deref(), phase_args) {
            Ok(c) => c,
            Err(e) => {
                last_err = e;
                continue;
            }
        };
        #[cfg(unix)]
        let child_pgid = child.id().and_then(|p| i32::try_from(p).ok());
        let collected = Arc::new(Mutex::new(Vec::<String>::new()));
        let out_task = child.stdout.take().map(|r| {
            tokio::spawn(pump_lines(
                r,
                app.clone(),
                job_id,
                node.to_owned(),
                "stdout",
                collected.clone(),
            ))
        });
        let err_task = child.stderr.take().map(|r| {
            tokio::spawn(pump_lines(
                r,
                app.clone(),
                job_id,
                node.to_owned(),
                "stderr",
                collected.clone(),
            ))
        });

        let mut cancel_clone = cancel_rx.clone();
        let wait_res = tokio::select! {
            status = tokio::time::timeout(timeout, child.wait()) => {
                match status {
                    Ok(Ok(s)) => Ok(s),
                    Ok(Err(e)) => Err(format!("wait failed: {e}")),
                    Err(_) => {
                        #[cfg(unix)]
                        if let Some(pgid) = child_pgid {
                            #[allow(unsafe_code)]
                            unsafe {
                                libc::kill(-pgid, libc::SIGKILL);
                            }
                        }
                        let _ = child.kill().await;
                        Err(format!("timed out after {}s", timeout.as_secs()))
                    }
                }
            }
            _ = async {
                if let Some(ref mut rx) = cancel_clone {
                    let _ = rx.wait_for(|&c| c).await;
                } else {
                    std::future::pending::<()>().await;
                }
            } => {
                #[cfg(unix)]
                if let Some(pgid) = child_pgid {
                    #[allow(unsafe_code)]
                    unsafe {
                        libc::kill(-pgid, libc::SIGKILL);
                    }
                }
                let _ = child.kill().await;
                Err("cancelled".into())
            }
        };

        const READER_DRAIN_GRACE: Duration = Duration::from_secs(2);
        let drain_deadline = tokio::time::Instant::now() + READER_DRAIN_GRACE;
        if let Some(mut t) = out_task
            && tokio::time::timeout_at(drain_deadline, &mut t)
                .await
                .is_err()
        {
            t.abort();
        }
        if let Some(mut t) = err_task
            && tokio::time::timeout_at(drain_deadline, &mut t)
                .await
                .is_err()
        {
            t.abort();
        }
        let lines = collected.lock().map(|g| g.clone()).unwrap_or_default();

        match wait_res {
            Ok(status) if status.success() => return Ok(lines),
            Ok(status) => {
                let code = status.code();
                // SSH transport failure (exit 255): retry next SSH candidate if available.
                if role == MaintRole::Peer && code == Some(255) && idx + 1 < targets.len() {
                    last_err = format!("ssh to {} exited 255", target.as_deref().unwrap_or(""));
                    continue;
                }
                let tail = lines
                    .iter()
                    .rev()
                    .find(|l| !l.trim().is_empty())
                    .cloned()
                    .unwrap_or_else(|| format!("exited with status {:?}", code));
                return Err((code, tail));
            }
            Err(msg) => return Err((None, msg)),
        }
    }
    Err((None, last_err))
}

fn node_recipe_tasks(
    update_recipes: bool,
    update_diffusion_recipes: bool,
    scope: RecipesNodeScope,
    role: MaintRole,
) -> (bool, bool) {
    let in_scope = scope == RecipesNodeScope::All || role == MaintRole::Controller;
    (
        update_recipes && in_scope,
        update_diffusion_recipes && in_scope,
    )
}

fn build_phase_args(target: &FlareUpdateTarget, role: MaintRole) -> Vec<String> {
    let (node_updates_recipes, node_updates_diffusion) = node_recipe_tasks(
        target.update_recipes,
        target.update_diffusion_recipes,
        target.recipes_nodes,
        role,
    );
    let mut args = vec![
        "build".to_owned(),
        "--core-dir".to_owned(),
        target.core_dir.clone(),
        "--core-url".to_owned(),
        target.core_repo_url.clone(),
        "--core-branch".to_owned(),
        target.core_branch.clone(),
        "--build-selene".to_owned(),
        if target.build_selene { "1" } else { "0" }.to_owned(),
        "--update-recipes".to_owned(),
        if node_updates_recipes { "1" } else { "0" }.to_owned(),
        "--update-diffusion-recipes".to_owned(),
        if node_updates_diffusion { "1" } else { "0" }.to_owned(),
        "--clean-dirty".to_owned(),
        if target.clean_dirty { "1" } else { "0" }.to_owned(),
    ];
    if let Some(ref sha) = target.pinned_core_sha {
        args.push("--core-sha".to_owned());
        args.push(sha.clone());
    }
    if node_updates_recipes {
        args.push("--recipes-dir".to_owned());
        args.push(target.recipes_dir.clone());
        args.push("--recipes-url".to_owned());
        args.push(target.recipes_repo_url.clone());
        args.push("--recipes-branch".to_owned());
        args.push(target.recipes_branch.clone());
        if let Some(ref sha) = target.pinned_recipes_sha {
            args.push("--recipes-sha".to_owned());
            args.push(sha.clone());
        }
    }
    if node_updates_diffusion {
        args.push("--diffusion-recipes-dir".to_owned());
        args.push(target.diffusion_recipes_dir.clone());
        args.push("--diffusion-recipes-url".to_owned());
        args.push(target.diffusion_recipes_repo_url.clone());
        args.push("--diffusion-recipes-branch".to_owned());
        args.push(target.diffusion_recipes_branch.clone());
        if let Some(ref sha) = target.pinned_diffusion_recipes_sha {
            args.push("--diffusion-recipes-sha".to_owned());
            args.push(sha.clone());
        }
    }
    args
}

fn install_phase_args(target: &FlareUpdateTarget, role: MaintRole) -> Vec<String> {
    let (_, node_updates_diffusion) = node_recipe_tasks(
        target.update_recipes,
        target.update_diffusion_recipes,
        target.recipes_nodes,
        role,
    );
    let mut args = vec![
        "install".to_owned(),
        "--core-dir".to_owned(),
        target.core_dir.clone(),
        "--build-selene".to_owned(),
        if target.build_selene { "1" } else { "0" }.to_owned(),
        "--install-agent".to_owned(),
        if target.install_agent { "1" } else { "0" }.to_owned(),
        "--update-diffusion-recipes".to_owned(),
        if node_updates_diffusion { "1" } else { "0" }.to_owned(),
    ];
    if node_updates_diffusion {
        args.push("--diffusion-recipes-dir".to_owned());
        args.push(target.diffusion_recipes_dir.clone());
    }
    args
}

struct VerifyPhaseSpec<'a> {
    core_dir: &'a str,
    recipes_dir: &'a str,
    diffusion_recipes_dir: &'a str,
    update_recipes: bool,
    update_diffusion_recipes: bool,
    recipes_nodes: RecipesNodeScope,
    build_selene: bool,
}

fn verify_phase_args(spec: &VerifyPhaseSpec<'_>, role: MaintRole) -> Vec<String> {
    let (node_updates_recipes, node_updates_diffusion) = node_recipe_tasks(
        spec.update_recipes,
        spec.update_diffusion_recipes,
        spec.recipes_nodes,
        role,
    );
    vec![
        "verify".to_owned(),
        "--core-dir".to_owned(),
        spec.core_dir.to_owned(),
        "--recipes-dir".to_owned(),
        spec.recipes_dir.to_owned(),
        "--update-recipes".to_owned(),
        if node_updates_recipes { "1" } else { "0" }.to_owned(),
        "--diffusion-recipes-dir".to_owned(),
        spec.diffusion_recipes_dir.to_owned(),
        "--update-diffusion-recipes".to_owned(),
        if node_updates_diffusion { "1" } else { "0" }.to_owned(),
        "--build-selene".to_owned(),
        if spec.build_selene { "1" } else { "0" }.to_owned(),
    ]
}

async fn audit_flare_update(app: &App, job: &FlareUpdateJob, event: &str) {
    app.record_audit(
        "maintenance",
        json!({
            "at": now_millis(),
            "event": event,
            "flare_update_job": job.id,
            "state": job.state,
            "key": job.requested_by,
            "nodes": job.order,
            "core_repo_url": job.target.core_repo_url,
            "core_branch": job.target.core_branch,
            "pinned_core_sha": job.target.pinned_core_sha,
            "recipes_branch": job.target.recipes_branch,
            "pinned_recipes_sha": job.target.pinned_recipes_sha,
            "update_diffusion_recipes": job.target.update_diffusion_recipes,
            "diffusion_recipes_branch": job.target.diffusion_recipes_branch,
            "pinned_diffusion_recipes_sha": job.target.pinned_diffusion_recipes_sha,
            "agents_untouched": job.agents_untouched,
            "parity_ok": job.parity_ok,
            "error": job.error,
        }),
    )
    .await;
}

/// Start a two-stage atomic fleet HyperFlare update (`202 Accepted`).
pub async fn start_update(
    app: &Arc<App>,
    requested_by: &str,
    req: StartFlareUpdateRequest,
) -> Result<FlareUpdateJob, MaintError> {
    if app.maint.is_active() {
        return Err(MaintError::Conflict(
            "a fleet OS maintenance or power job is already active".into(),
        ));
    }
    if app.flare_update.is_active() {
        return Err(MaintError::Conflict(
            "a fleet HyperFlare update job is already active".into(),
        ));
    }
    check_cluster_idle(app, req.force, "fleet HyperFlare update")?;

    let saved = app.flare_update.settings();
    if !saved.enabled {
        return Err(MaintError::Conflict(
            "fleet HyperFlare update is disabled ([flare_update].enabled = false); enable it in settings or uplink.toml first"
                .into(),
        ));
    }
    let effective_update_recipes = req.update_recipes.unwrap_or(saved.update_recipes);
    if !effective_update_recipes
        && (req
            .recipes_repo_url
            .as_deref()
            .is_some_and(|s| !s.trim().is_empty())
            || req
                .recipes_branch
                .as_deref()
                .is_some_and(|s| !s.trim().is_empty())
            || req
                .recipes_dir
                .as_deref()
                .is_some_and(|s| !s.trim().is_empty()))
    {
        return Err(MaintError::BadRequest(
            "recipes_repo_url/recipes_branch/recipes_dir overrides require update_recipes = true"
                .into(),
        ));
    }
    let effective_update_diffusion = req
        .update_diffusion_recipes
        .unwrap_or(saved.update_diffusion_recipes);
    if !effective_update_diffusion
        && (req
            .diffusion_recipes_repo_url
            .as_deref()
            .is_some_and(|s| !s.trim().is_empty())
            || req
                .diffusion_recipes_branch
                .as_deref()
                .is_some_and(|s| !s.trim().is_empty())
            || req
                .diffusion_recipes_dir
                .as_deref()
                .is_some_and(|s| !s.trim().is_empty()))
    {
        return Err(MaintError::BadRequest(
            "diffusion_recipes_repo_url/diffusion_recipes_branch/diffusion_recipes_dir overrides require update_diffusion_recipes = true"
                .into(),
        ));
    }
    let merged = FlareUpdateSettings {
        enabled: saved.enabled,
        core_dir: req.core_dir.unwrap_or(saved.core_dir),
        core_repo_url: req.core_repo_url.unwrap_or(saved.core_repo_url),
        core_branch: req.core_branch.unwrap_or(saved.core_branch),
        build_selene: req.build_selene.unwrap_or(saved.build_selene),
        install_agent: req.install_agent.unwrap_or(saved.install_agent),
        update_recipes: effective_update_recipes,
        recipes_nodes: req.recipes_nodes.unwrap_or(saved.recipes_nodes),
        recipes_dir: req.recipes_dir.unwrap_or(saved.recipes_dir),
        recipes_repo_url: req.recipes_repo_url.unwrap_or(saved.recipes_repo_url),
        recipes_branch: req.recipes_branch.unwrap_or(saved.recipes_branch),
        update_diffusion_recipes: effective_update_diffusion,
        diffusion_recipes_dir: req
            .diffusion_recipes_dir
            .unwrap_or(saved.diffusion_recipes_dir),
        diffusion_recipes_repo_url: req
            .diffusion_recipes_repo_url
            .unwrap_or(saved.diffusion_recipes_repo_url),
        diffusion_recipes_branch: req
            .diffusion_recipes_branch
            .unwrap_or(saved.diffusion_recipes_branch),
        build_timeout_seconds: saved.build_timeout_seconds,
    };
    let valid = validate_settings(&merged).map_err(MaintError::BadRequest)?;

    let local_short = hostname_short();
    let (peers, controller) = resolve_target_nodes(app, &req.nodes, &local_short)?;

    let mut order = Vec::new();
    let mut nodes = BTreeMap::new();
    for (idx, name) in peers.iter().enumerate() {
        order.push(name.clone());
        nodes.insert(
            name.clone(),
            NodeFlareState {
                name: name.clone(),
                role: MaintRole::Peer,
                order: idx,
                status: FlareNodeStatus::Pending,
                exit_code: None,
                error: None,
                parity: FlareNodeParity::default(),
                log: Vec::new(),
            },
        );
    }
    if let Some(ctrl) = controller.as_ref() {
        let idx = order.len();
        order.push(ctrl.clone());
        nodes.insert(
            ctrl.clone(),
            NodeFlareState {
                name: ctrl.clone(),
                role: MaintRole::Controller,
                order: idx,
                status: FlareNodeStatus::Pending,
                exit_code: None,
                error: None,
                parity: FlareNodeParity::default(),
                log: Vec::new(),
            },
        );
    }

    let target = FlareUpdateTarget {
        core_dir: valid.core_dir.clone(),
        core_repo_url: valid.core_repo_url.clone(),
        core_branch: valid.core_branch.clone(),
        pinned_core_sha: None,
        build_selene: valid.build_selene,
        install_agent: valid.install_agent,
        update_recipes: valid.update_recipes,
        recipes_nodes: valid.recipes_nodes,
        recipes_dir: valid.recipes_dir.clone(),
        recipes_repo_url: valid.recipes_repo_url.clone(),
        recipes_branch: valid.recipes_branch.clone(),
        pinned_recipes_sha: None,
        update_diffusion_recipes: valid.update_diffusion_recipes,
        diffusion_recipes_dir: valid.diffusion_recipes_dir.clone(),
        diffusion_recipes_repo_url: valid.diffusion_recipes_repo_url.clone(),
        diffusion_recipes_branch: valid.diffusion_recipes_branch.clone(),
        pinned_diffusion_recipes_sha: None,
        clean_dirty: req.clean_dirty,
    };

    let (cancel_tx, cancel_rx) = watch::channel(false);
    let job = {
        let mut guard = app
            .flare_update
            .inner
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if guard.job.as_ref().is_some_and(|j| j.state.is_active()) {
            return Err(MaintError::Conflict(
                "a fleet HyperFlare update job is already active".into(),
            ));
        }
        let lease = app
            .fleet_lease
            .try_acquire(
                "flare_update",
                format!("HyperFlare update ({})", target.core_branch),
            )
            .map_err(|h| {
                MaintError::Conflict(format!("fleet is busy: {} ({})", h.owner, h.reason))
            })?;
        let id = guard.next_id;
        guard.next_id += 1;
        let job = FlareUpdateJob {
            id,
            state: FlareUpdateState::Resolving,
            requested_by: requested_by.to_owned(),
            started_at: now_millis(),
            finished_at: None,
            target,
            agents_untouched: true,
            parity_ok: None,
            parity_mismatches: Vec::new(),
            any_failed: false,
            error: None,
            order,
            nodes,
        };
        guard.job = Some(job.clone());
        guard.cancel_tx = Some(cancel_tx);
        guard.lease = Some(lease);
        job
    };
    app.flare_update.persist_latest();
    app.flare_update.emit_state(&job);
    audit_flare_update(app, &job, "flare_update_started").await;

    let app_bg = app.clone();
    let job_id = job.id;
    let build_timeout = Duration::from_secs(valid.build_timeout_seconds);
    tokio::spawn(async move {
        run_fleet_flare_update(app_bg, job_id, peers, controller, build_timeout, cancel_rx).await;
    });

    Ok(job)
}

async fn run_fleet_flare_update(
    app: Arc<App>,
    job_id: u64,
    peers: Vec<String>,
    controller: Option<String>,
    build_timeout: Duration,
    cancel_rx: watch::Receiver<bool>,
) {
    let orbit_addrs = load_orbit_addresses(app.config.ssh.orbit_config.as_deref());
    let mut target = match app.flare_update.snapshot().1 {
        Some(j) if j.id == job_id => j.target,
        _ => return,
    };

    // Stage 0: Resolve exact pinned commit SHA(s) once on controller so zero drift can occur.
    if !app.flare_update.skip_ls_remote {
        if *cancel_rx.borrow() {
            finish_cancelled(&app, job_id).await;
            return;
        }
        match resolve_remote_sha(&target.core_repo_url, &target.core_branch).await {
            Ok(sha) => {
                target.pinned_core_sha = Some(sha.clone());
                app.flare_update.update_job(job_id, |j| {
                    j.target.pinned_core_sha = Some(sha);
                });
            }
            Err(err) => {
                finish_failed(&app, job_id, format!("failed to resolve core SHA: {err}")).await;
                return;
            }
        }
        if target.update_recipes {
            match resolve_remote_sha(&target.recipes_repo_url, &target.recipes_branch).await {
                Ok(sha) => {
                    target.pinned_recipes_sha = Some(sha.clone());
                    app.flare_update.update_job(job_id, |j| {
                        j.target.pinned_recipes_sha = Some(sha);
                    });
                }
                Err(err) => {
                    finish_failed(
                        &app,
                        job_id,
                        format!("failed to resolve recipes SHA: {err}"),
                    )
                    .await;
                    return;
                }
            }
        }
        if target.update_diffusion_recipes {
            match resolve_remote_sha(
                &target.diffusion_recipes_repo_url,
                &target.diffusion_recipes_branch,
            )
            .await
            {
                Ok(sha) => {
                    target.pinned_diffusion_recipes_sha = Some(sha.clone());
                    app.flare_update.update_job(job_id, |j| {
                        j.target.pinned_diffusion_recipes_sha = Some(sha);
                    });
                }
                Err(err) => {
                    finish_failed(
                        &app,
                        job_id,
                        format!("failed to resolve diffusion recipes SHA: {err}"),
                    )
                    .await;
                    return;
                }
            }
        }
    }

    if *cancel_rx.borrow() {
        finish_cancelled(&app, job_id).await;
        return;
    }

    // Stage 1: Build ALL Sparks in parallel (peers + controller).
    app.flare_update.update_job(job_id, |j| {
        j.state = FlareUpdateState::Building;
        for ns in j.nodes.values_mut() {
            ns.status = FlareNodeStatus::Building;
        }
    });

    let mut all_nodes: Vec<(String, MaintRole)> =
        peers.iter().map(|n| (n.clone(), MaintRole::Peer)).collect();
    if let Some(ref ctrl) = controller {
        all_nodes.push((ctrl.clone(), MaintRole::Controller));
    }

    let mut build_handles = Vec::with_capacity(all_nodes.len());
    for (node, role) in &all_nodes {
        let app_c = app.clone();
        let node_c = node.clone();
        let role_c = *role;
        let args = build_phase_args(&target, role_c);
        let cancel_c = cancel_rx.clone();
        let orbit_c = orbit_addrs.clone();
        build_handles.push(tokio::spawn(async move {
            let res = run_node_phase(
                app_c.clone(),
                Some(job_id),
                &node_c,
                role_c,
                &args,
                build_timeout,
                Some(cancel_c),
                &orbit_c,
            )
            .await;
            (node_c, res)
        }));
    }

    let mut build_failed = Vec::new();
    for handle in build_handles {
        if let Ok((node, res)) = handle.await {
            match res {
                Ok(_) => {
                    app.flare_update.update_job(job_id, |j| {
                        if let Some(ns) = j.nodes.get_mut(&node) {
                            ns.status = FlareNodeStatus::Built;
                            ns.exit_code = Some(0);
                        }
                    });
                }
                Err((code, msg)) => {
                    build_failed.push(format!("{node}: {msg}"));
                    app.flare_update.update_job(job_id, |j| {
                        j.any_failed = true;
                        if let Some(ns) = j.nodes.get_mut(&node) {
                            ns.status = FlareNodeStatus::Failed;
                            ns.exit_code = code;
                            ns.error = Some(msg);
                        }
                    });
                }
            }
        }
    }

    if *cancel_rx.borrow() {
        finish_cancelled(&app, job_id).await;
        return;
    }
    if !build_failed.is_empty() {
        finish_failed(
            &app,
            job_id,
            format!(
                "build stage failed on {} node(s); install skipped so flare-agent services remain untouched ({})",
                build_failed.len(),
                build_failed.join("; ")
            ),
        )
        .await;
        return;
    }

    // Stage 2: Install binaries & restart flare-agent (peers in parallel, then controller last).
    app.flare_update.update_job(job_id, |j| {
        j.state = FlareUpdateState::Installing;
        j.agents_untouched = false;
    });

    let peer_install_args = install_phase_args(&target, MaintRole::Peer);
    let ctrl_install_args = install_phase_args(&target, MaintRole::Controller);
    let mut install_failed = Vec::new();
    if !peers.is_empty() {
        app.flare_update.update_job(job_id, |j| {
            for p in &peers {
                if let Some(ns) = j.nodes.get_mut(p) {
                    ns.status = FlareNodeStatus::Installing;
                }
            }
        });
        let mut handles = Vec::with_capacity(peers.len());
        for peer in &peers {
            let app_c = app.clone();
            let node_c = peer.clone();
            let args_c = peer_install_args.clone();
            let cancel_c = cancel_rx.clone();
            let orbit_c = orbit_addrs.clone();
            handles.push(tokio::spawn(async move {
                let res = run_node_phase(
                    app_c,
                    Some(job_id),
                    &node_c,
                    MaintRole::Peer,
                    &args_c,
                    INSTALL_TIMEOUT,
                    Some(cancel_c),
                    &orbit_c,
                )
                .await;
                (node_c, res)
            }));
        }
        for h in handles {
            if let Ok((node, res)) = h.await {
                match res {
                    Ok(_) => {
                        app.flare_update.update_job(job_id, |j| {
                            if let Some(ns) = j.nodes.get_mut(&node) {
                                ns.status = FlareNodeStatus::Installed;
                                ns.exit_code = Some(0);
                            }
                        });
                    }
                    Err((code, msg)) => {
                        install_failed.push(format!("{node}: {msg}"));
                        app.flare_update.update_job(job_id, |j| {
                            j.any_failed = true;
                            if let Some(ns) = j.nodes.get_mut(&node) {
                                ns.status = FlareNodeStatus::Failed;
                                ns.exit_code = code;
                                ns.error = Some(msg);
                            }
                        });
                    }
                }
            }
        }
    }

    if *cancel_rx.borrow() {
        finish_cancelled(&app, job_id).await;
        return;
    }

    if let Some(ref ctrl) = controller {
        app.flare_update.update_job(job_id, |j| {
            if let Some(ns) = j.nodes.get_mut(ctrl) {
                ns.status = FlareNodeStatus::Installing;
            }
        });
        match run_node_phase(
            app.clone(),
            Some(job_id),
            ctrl,
            MaintRole::Controller,
            &ctrl_install_args,
            INSTALL_TIMEOUT,
            Some(cancel_rx.clone()),
            &orbit_addrs,
        )
        .await
        {
            Ok(_) => {
                app.flare_update.update_job(job_id, |j| {
                    if let Some(ns) = j.nodes.get_mut(ctrl) {
                        ns.status = FlareNodeStatus::Installed;
                        ns.exit_code = Some(0);
                    }
                });
            }
            Err((code, msg)) => {
                install_failed.push(format!("{ctrl}: {msg}"));
                app.flare_update.update_job(job_id, |j| {
                    j.any_failed = true;
                    if let Some(ns) = j.nodes.get_mut(ctrl) {
                        ns.status = FlareNodeStatus::Failed;
                        ns.exit_code = code;
                        ns.error = Some(msg);
                    }
                });
            }
        }
    }

    // Stage 3: Verify fleet parity across all Sparks even if an install step warned/failed
    // so the operator sees exact installed SHAs and agent states on every Spark.
    app.flare_update.update_job(job_id, |j| {
        j.state = FlareUpdateState::Verifying;
        for ns in j.nodes.values_mut() {
            if ns.status != FlareNodeStatus::Failed {
                ns.status = FlareNodeStatus::Verifying;
            }
        }
    });

    let verify_spec = VerifyPhaseSpec {
        core_dir: &target.core_dir,
        recipes_dir: &target.recipes_dir,
        diffusion_recipes_dir: &target.diffusion_recipes_dir,
        update_recipes: target.update_recipes,
        update_diffusion_recipes: target.update_diffusion_recipes,
        recipes_nodes: target.recipes_nodes,
        build_selene: target.build_selene,
    };
    let mut verify_handles = Vec::with_capacity(all_nodes.len());
    for (node, role) in &all_nodes {
        let app_c = app.clone();
        let node_c = node.clone();
        let role_c = *role;
        let args = verify_phase_args(&verify_spec, role_c);
        let orbit_c = orbit_addrs.clone();
        verify_handles.push(tokio::spawn(async move {
            let res = run_node_phase(
                app_c,
                Some(job_id),
                &node_c,
                role_c,
                &args,
                VERIFY_TIMEOUT,
                None,
                &orbit_c,
            )
            .await;
            (node_c, role_c, res)
        }));
    }

    let mut parity_inputs = Vec::new();
    let mut parity_map = BTreeMap::new();
    for h in verify_handles {
        if let Ok((node, role, res)) = h.await {
            match res {
                Ok(lines) => {
                    let parity = parse_verify_output(&lines);
                    parity_inputs.push((node.clone(), role, parity.clone()));
                    parity_map.insert(node.clone(), parity.clone());
                    app.flare_update.update_job(job_id, |j| {
                        if let Some(ns) = j.nodes.get_mut(&node) {
                            ns.parity = parity;
                            if ns.status != FlareNodeStatus::Failed {
                                ns.status = FlareNodeStatus::Verified;
                            }
                        }
                    });
                }
                Err((code, msg)) => {
                    let empty = FlareNodeParity::default();
                    parity_inputs.push((node.clone(), role, empty.clone()));
                    parity_map.insert(node.clone(), empty);
                    app.flare_update.update_job(job_id, |j| {
                        j.any_failed = true;
                        if let Some(ns) = j.nodes.get_mut(&node) {
                            ns.status = FlareNodeStatus::Failed;
                            if ns.exit_code.is_none() {
                                ns.exit_code = code;
                            }
                            if ns.error.is_none() {
                                ns.error = Some(format!("verify failed: {msg}"));
                            }
                        }
                    });
                }
            }
        }
    }

    let (parity_ok, mismatches) = compute_fleet_parity(
        &parity_inputs,
        target.update_recipes,
        target.update_diffusion_recipes,
        target.recipes_nodes,
        target.build_selene,
        target.install_agent,
    );
    let report = ParityReport {
        checked_at: now_millis(),
        parity_ok,
        mismatches: mismatches.clone(),
        order: all_nodes.iter().map(|(n, _)| n.clone()).collect(),
        nodes: parity_map,
        remote: None,
    };
    {
        let mut guard = app
            .flare_update
            .inner
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        guard.last_parity = Some(report);
    }
    app.flare_update.persist_latest();

    if !install_failed.is_empty() || !parity_ok {
        let mut reasons = install_failed;
        if !parity_ok {
            reasons.extend(mismatches.clone());
        }
        let err = reasons.join("; ");
        if let Some(snap) = app.flare_update.update_job(job_id, |j| {
            j.state = FlareUpdateState::Failed;
            j.any_failed = true;
            j.parity_ok = Some(parity_ok);
            j.parity_mismatches = mismatches;
            j.error = Some(err.clone());
            j.finished_at = Some(now_millis());
        }) {
            audit_flare_update(&app, &snap, "flare_update_failed").await;
            notify_flare_update(&app, &snap).await;
        }
    } else if let Some(snap) = app.flare_update.update_job(job_id, |j| {
        j.state = FlareUpdateState::Succeeded;
        j.parity_ok = Some(true);
        j.parity_mismatches.clear();
        j.finished_at = Some(now_millis());
    }) {
        audit_flare_update(&app, &snap, "flare_update_finished").await;
        notify_flare_update(&app, &snap).await;
    }
}

async fn finish_failed(app: &App, job_id: u64, err: String) {
    if let Some(snap) = app.flare_update.update_job(job_id, |j| {
        j.state = FlareUpdateState::Failed;
        j.any_failed = true;
        j.error = Some(err);
        j.finished_at = Some(now_millis());
    }) {
        audit_flare_update(app, &snap, "flare_update_failed").await;
        notify_flare_update(app, &snap).await;
    }
}

async fn finish_cancelled(app: &App, job_id: u64) {
    if let Some(snap) = app.flare_update.update_job(job_id, |j| {
        j.state = FlareUpdateState::Cancelled;
        j.finished_at = Some(now_millis());
        for ns in j.nodes.values_mut() {
            if matches!(
                ns.status,
                FlareNodeStatus::Pending | FlareNodeStatus::Building | FlareNodeStatus::Installing
            ) {
                ns.status = FlareNodeStatus::Skipped;
            }
        }
    }) {
        audit_flare_update(app, &snap, "flare_update_cancelled").await;
    }
}

async fn notify_flare_update(app: &App, job: &FlareUpdateJob) {
    if !app.config.notify.on_maintenance_ready {
        return;
    }
    let (title, priority, tags, body) = if job.state == FlareUpdateState::Succeeded {
        let sha = job
            .nodes
            .values()
            .find_map(|n| n.parity.core_sha.as_deref())
            .unwrap_or("unknown");
        (
            "Chaldea: Fleet HyperFlare Updated",
            "default",
            "rocket,white_check_mark",
            format!(
                "All {} Spark(s) verified in parity on {} ({sha}).",
                job.order.len(),
                job.target.core_branch
            ),
        )
    } else {
        (
            "Chaldea: Fleet HyperFlare Update Failed",
            "high",
            "warning,rotating_light",
            job.error
                .clone()
                .unwrap_or_else(|| "Fleet HyperFlare update failed".to_owned()),
        )
    };
    let _ = crate::notify::send(&app.config.notify, title, priority, tags, &body).await;
}

/// Run a standalone read-only parity probe across all target Sparks without modifying any repo or service.
/// When `req.check_remote` is true (default), also runs non-blocking `git ls-remote` probes against
/// the configured/overridden core branch, upstream `NVIDIA/hyperflare-inference@main`, and recipes branch.
pub async fn verify_fleet_parity(
    app: &Arc<App>,
    req: VerifyFlareRequest,
) -> Result<ParityReport, MaintError> {
    let _verify_permit = app
        .flare_update
        .verify_slots
        .clone()
        .try_acquire_owned()
        .map_err(|_| {
            MaintError::TooManyRequests(
                "too many concurrent fleet parity checks in progress; retry shortly".to_owned(),
            )
        })?;

    let settings = app.flare_update.settings();
    let core_repo_url = match req
        .core_repo_url
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        Some(url) => {
            validate_repo_url("core_repo_url", url).map_err(MaintError::BadRequest)?;
            url.to_owned()
        }
        None => settings.core_repo_url.clone(),
    };
    let core_branch = match req
        .core_branch
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        Some(br) => {
            validate_branch_name("core_branch", br).map_err(MaintError::BadRequest)?;
            br.to_owned()
        }
        None => settings.core_branch.clone(),
    };
    let recipes_repo_url = match req
        .recipes_repo_url
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        Some(url) => {
            validate_repo_url("recipes_repo_url", url).map_err(MaintError::BadRequest)?;
            url.to_owned()
        }
        None => settings.recipes_repo_url.clone(),
    };
    if !settings.update_recipes
        && (req
            .recipes_repo_url
            .as_deref()
            .is_some_and(|s| !s.trim().is_empty())
            || req
                .recipes_branch
                .as_deref()
                .is_some_and(|s| !s.trim().is_empty()))
    {
        return Err(MaintError::BadRequest(
            "recipes_repo_url/recipes_branch overrides require update_recipes = true".into(),
        ));
    }
    let recipes_branch = match req
        .recipes_branch
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        Some(br) => {
            validate_branch_name("recipes_branch", br).map_err(MaintError::BadRequest)?;
            br.to_owned()
        }
        None => settings.recipes_branch.clone(),
    };
    if !settings.update_diffusion_recipes
        && (req
            .diffusion_recipes_repo_url
            .as_deref()
            .is_some_and(|s| !s.trim().is_empty())
            || req
                .diffusion_recipes_branch
                .as_deref()
                .is_some_and(|s| !s.trim().is_empty()))
    {
        return Err(MaintError::BadRequest(
            "diffusion_recipes_repo_url/diffusion_recipes_branch overrides require update_diffusion_recipes = true"
                .into(),
        ));
    }
    let diffusion_recipes_repo_url = match req
        .diffusion_recipes_repo_url
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        Some(url) => {
            validate_repo_url("diffusion_recipes_repo_url", url).map_err(MaintError::BadRequest)?;
            url.to_owned()
        }
        None => settings.diffusion_recipes_repo_url.clone(),
    };
    let diffusion_recipes_branch = match req
        .diffusion_recipes_branch
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        Some(br) => {
            validate_branch_name("diffusion_recipes_branch", br).map_err(MaintError::BadRequest)?;
            br.to_owned()
        }
        None => settings.diffusion_recipes_branch.clone(),
    };

    let local_short = hostname_short();
    let (peers, controller) = resolve_target_nodes(app, &req.nodes, &local_short)?;
    let orbit_addrs = load_orbit_addresses(app.config.ssh.orbit_config.as_deref());

    let mut all_nodes: Vec<(String, MaintRole)> =
        peers.into_iter().map(|n| (n, MaintRole::Peer)).collect();
    if let Some(ctrl) = controller {
        all_nodes.push((ctrl, MaintRole::Controller));
    }

    // Launch read-only remote SHA probes in parallel with Spark verify probes (best-effort; never
    // fails the parity check if offline).
    let do_remote = req.check_remote && !app.flare_update.skip_ls_remote;
    let same_as_upstream =
        core_repo_url == UPSTREAM_CORE_REPO_URL && core_branch == UPSTREAM_CORE_BRANCH;
    let remote_task = if do_remote {
        let core_u = core_repo_url.clone();
        let core_b = core_branch.clone();
        let rec_info = settings
            .update_recipes
            .then(|| (recipes_repo_url.clone(), recipes_branch.clone()));
        let diff_info = settings.update_diffusion_recipes.then(|| {
            (
                diffusion_recipes_repo_url.clone(),
                diffusion_recipes_branch.clone(),
            )
        });
        Some(tokio::spawn(async move {
            let core_fut = resolve_remote_sha_with_timeout(&core_u, &core_b, REMOTE_CHECK_TIMEOUT);
            let upstream_fut = async {
                if same_as_upstream {
                    None
                } else {
                    Some(
                        resolve_remote_sha_with_timeout(
                            UPSTREAM_CORE_REPO_URL,
                            UPSTREAM_CORE_BRANCH,
                            REMOTE_CHECK_TIMEOUT,
                        )
                        .await,
                    )
                }
            };
            let recipes_fut = async {
                if let Some((ru, rb)) = rec_info {
                    Some(resolve_remote_sha_with_timeout(&ru, &rb, REMOTE_CHECK_TIMEOUT).await)
                } else {
                    None
                }
            };
            let diff_recipes_fut = async {
                if let Some((du, db)) = diff_info {
                    Some(resolve_remote_sha_with_timeout(&du, &db, REMOTE_CHECK_TIMEOUT).await)
                } else {
                    None
                }
            };
            let (core_res, up_opt, rec_opt, diff_opt) =
                tokio::join!(core_fut, upstream_fut, recipes_fut, diff_recipes_fut);
            let up_res = up_opt.unwrap_or_else(|| core_res.clone());
            (core_res, up_res, rec_opt, diff_opt)
        }))
    } else {
        None
    };

    let verify_spec = VerifyPhaseSpec {
        core_dir: &settings.core_dir,
        recipes_dir: &settings.recipes_dir,
        diffusion_recipes_dir: &settings.diffusion_recipes_dir,
        update_recipes: settings.update_recipes,
        update_diffusion_recipes: settings.update_diffusion_recipes,
        recipes_nodes: settings.recipes_nodes,
        build_selene: settings.build_selene,
    };
    let mut handles = Vec::with_capacity(all_nodes.len());
    for (node, role) in &all_nodes {
        let app_c = app.clone();
        let node_c = node.clone();
        let role_c = *role;
        let args = verify_phase_args(&verify_spec, role_c);
        let orbit_c = orbit_addrs.clone();
        handles.push(tokio::spawn(async move {
            let res = run_node_phase(
                app_c,
                None,
                &node_c,
                role_c,
                &args,
                VERIFY_TIMEOUT,
                None,
                &orbit_c,
            )
            .await;
            (node_c, role_c, res)
        }));
    }

    let mut inputs = Vec::new();
    let mut nodes_map = BTreeMap::new();
    for h in handles {
        if let Ok((node, role, res)) = h.await {
            let parity = match res {
                Ok(lines) => parse_verify_output(&lines),
                Err(_) => FlareNodeParity::default(),
            };
            inputs.push((node.clone(), role, parity.clone()));
            nodes_map.insert(node, parity);
        }
    }

    let (parity_ok, mismatches) = compute_fleet_parity(
        &inputs,
        settings.update_recipes,
        settings.update_diffusion_recipes,
        settings.recipes_nodes,
        settings.build_selene,
        settings.install_agent,
    );

    let remote = if let Some(rt) = remote_task {
        match rt.await {
            Ok((core_res, up_res, rec_opt, diff_opt)) => {
                let rec_target = rec_opt.map(|result| RemoteRepoProbe {
                    url: recipes_repo_url.as_str(),
                    branch: recipes_branch.as_str(),
                    scope: settings.recipes_nodes,
                    result,
                });
                let diff_target = diff_opt.map(|result| RemoteRepoProbe {
                    url: diffusion_recipes_repo_url.as_str(),
                    branch: diffusion_recipes_branch.as_str(),
                    scope: settings.recipes_nodes,
                    result,
                });
                Some(build_remote_revision_status(
                    &inputs,
                    &core_repo_url,
                    &core_branch,
                    core_res,
                    up_res,
                    rec_target,
                    diff_target,
                ))
            }
            Err(_) => None,
        }
    } else {
        None
    };

    let report = ParityReport {
        checked_at: now_millis(),
        parity_ok,
        mismatches,
        order: all_nodes.into_iter().map(|(n, _)| n).collect(),
        nodes: nodes_map,
        remote,
    };
    {
        let mut guard = app
            .flare_update
            .inner
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        guard.last_parity = Some(report.clone());
    }
    app.flare_update.persist_latest();
    Ok(report)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validators_reject_injection_traversal_and_bad_schemes() {
        assert!(
            validate_repo_url(
                "core_repo_url",
                "https://github.com/NVIDIA/hyperflare-inference.git"
            )
            .is_ok()
        );
        assert!(
            validate_repo_url(
                "core_repo_url",
                "git@github.com:kyonjova/flare-local-inference.git"
            )
            .is_ok()
        );
        assert!(validate_repo_url("core_repo_url", "file:///etc/passwd").is_err());
        assert!(validate_repo_url("core_repo_url", "https://github.com/a/b;rm -rf /").is_err());
        assert!(validate_repo_url("core_repo_url", "ext::sh -c id").is_err());

        assert!(validate_branch_name("core_branch", "develop").is_ok());
        assert!(validate_branch_name("core_branch", "feat/roce-ring").is_ok());
        assert!(validate_branch_name("core_branch", "-u").is_err());
        assert!(validate_branch_name("core_branch", "a..b").is_err());
        assert!(validate_branch_name("core_branch", "main;id").is_err());

        assert!(validate_safe_dir("core_dir", "~/data/projects/hyperflare-inference").is_ok());
        assert!(validate_safe_dir("core_dir", "/opt/hyperflare").is_ok());
        assert!(validate_safe_dir("core_dir", "relative/path").is_err());
        assert!(validate_safe_dir("core_dir", "~/data/../etc").is_err());
        assert!(validate_safe_dir("core_dir", "~/data/$(whoami)").is_err());
    }

    #[test]
    fn compute_fleet_parity_detects_matching_and_drifted_nodes() {
        let ok_node = |sha: &str, rec: &str, diff: &str| FlareNodeParity {
            core_sha: Some(sha.into()),
            built_core_sha: None,
            core_branch: Some("develop".into()),
            recipes_sha: Some(rec.into()),
            diffusion_recipes_sha: Some(diff.into()),
            flare_version: Some("flare 0.2.0 (abc1234)".into()),
            selene_status: Some("installed".into()),
            agent_state: Some("active".into()),
        };

        let matching = vec![
            (
                "spark-1".into(),
                MaintRole::Peer,
                ok_node("abc1234", "def5678", "7778889"),
            ),
            (
                "spark-0".into(),
                MaintRole::Controller,
                ok_node("abc1234", "def5678", "7778889"),
            ),
        ];
        let (ok, mismatches) =
            compute_fleet_parity(&matching, true, true, RecipesNodeScope::All, true, true);
        assert!(ok, "expected parity match: {mismatches:?}");

        let mut drifted = matching.clone();
        drifted[0].2.core_sha = Some("9999999".into());
        drifted[0].2.diffusion_recipes_sha = Some("1112223".into());
        drifted[1].2.agent_state = Some("inactive".into());
        let (ok2, mismatches2) =
            compute_fleet_parity(&drifted, true, true, RecipesNodeScope::All, true, true);
        assert!(!ok2);
        assert!(mismatches2.iter().any(|m| m.contains("core SHA mismatch")));
        assert!(
            mismatches2
                .iter()
                .any(|m| m.contains("diffusion recipes SHA mismatch"))
        );
        assert!(
            mismatches2
                .iter()
                .any(|m| m.contains("flare-agent is inactive"))
        );

        // Controller-only recipes scope ignores skipped peer recipes and diffusion recipes.
        let mut ctrl_only = matching;
        ctrl_only[0].2.recipes_sha = Some("skipped".into());
        ctrl_only[0].2.diffusion_recipes_sha = Some("skipped".into());
        let (ok3, mismatches3) = compute_fleet_parity(
            &ctrl_only,
            true,
            true,
            RecipesNodeScope::Controller,
            true,
            true,
        );
        assert!(ok3, "controller-only recipes should pass: {mismatches3:?}");
    }

    #[test]
    fn parse_verify_output_extracts_all_markers() {
        let lines = vec![
            "CHALDEA_VERIFY_CORE_SHA=a1b2c3d".to_owned(),
            "CHALDEA_VERIFY_BUILT_CORE_SHA=a1b2c3d".to_owned(),
            "CHALDEA_VERIFY_CORE_BRANCH=develop".to_owned(),
            "CHALDEA_VERIFY_RECIPES_SHA=9f8e7d6".to_owned(),
            "CHALDEA_VERIFY_DIFFUSION_RECIPES_SHA=4c5d6e7".to_owned(),
            "CHALDEA_VERIFY_FLARE_VERSION=flare 0.3.1 (a1b2c3d)".to_owned(),
            "CHALDEA_VERIFY_SELENE=installed".to_owned(),
            "CHALDEA_VERIFY_AGENT_STATE=active".to_owned(),
        ];
        let p = parse_verify_output(&lines);
        assert_eq!(p.core_sha.as_deref(), Some("a1b2c3d"));
        assert_eq!(p.built_core_sha.as_deref(), Some("a1b2c3d"));
        assert_eq!(p.core_branch.as_deref(), Some("develop"));
        assert_eq!(p.recipes_sha.as_deref(), Some("9f8e7d6"));
        assert_eq!(p.diffusion_recipes_sha.as_deref(), Some("4c5d6e7"));
        assert_eq!(p.flare_version.as_deref(), Some("flare 0.3.1 (a1b2c3d)"));
        assert_eq!(p.selene_status.as_deref(), Some("installed"));
        assert_eq!(p.agent_state.as_deref(), Some("active"));
    }

    #[test]
    fn built_sha_mismatch_and_remote_revision_comparison_work() {
        let node = |core: &str, built: Option<&str>, recipes: &str| FlareNodeParity {
            core_sha: Some(core.into()),
            built_core_sha: built.map(str::to_owned),
            core_branch: Some("develop".into()),
            recipes_sha: Some(recipes.into()),
            diffusion_recipes_sha: Some("2222222".into()),
            flare_version: Some("flare 0.4.0".into()),
            selene_status: Some("installed".into()),
            agent_state: Some("active".into()),
        };

        // 1. Unbuilt manual git pull (`built_core_sha` != `core_sha`) flags parity mismatch.
        let unbuilt = vec![(
            "spark-0".into(),
            MaintRole::Controller,
            node("bbbbbbb", Some("aaaaaaa"), "1111111"),
        )];
        let (ok_unbuilt, mm_unbuilt) =
            compute_fleet_parity(&unbuilt, true, false, RecipesNodeScope::All, true, true);
        assert!(!ok_unbuilt);
        assert!(
            mm_unbuilt.iter().any(|m| m.contains("rebuild needed")),
            "{mm_unbuilt:?}"
        );

        // 2. Remote comparison prefers `built_core_sha` when present, so a stale binary still
        //    shows `core_update_available = Some(true)` even if git checkout was pulled.
        let st_stale = build_remote_revision_status(
            &unbuilt,
            "https://github.com/kyonjova/flare-local-inference.git",
            "develop",
            Ok("bbbbbbb000000000000000000000000000000000".into()),
            Ok("ccccccc000000000000000000000000000000000".into()),
            Some(RemoteRepoProbe {
                url: "https://github.com/local-inference-lab/hyperflare-recipes.git",
                branch: "main",
                scope: RecipesNodeScope::All,
                result: Ok("1111111000000000000000000000000000000000".into()),
            }),
            Some(RemoteRepoProbe {
                url: "https://github.com/kyonjova/hyperflare-diffusion-recipes.git",
                branch: "main",
                scope: RecipesNodeScope::All,
                result: Ok("3333333000000000000000000000000000000000".into()),
            }),
        );
        assert_eq!(st_stale.remote_core_sha.as_deref(), Some("bbbbbbb"));
        assert_eq!(st_stale.core_update_available, Some(true));
        assert_eq!(st_stale.upstream_main_sha.as_deref(), Some("ccccccc"));
        assert_eq!(st_stale.upstream_differs, Some(true));
        assert_eq!(st_stale.remote_recipes_sha.as_deref(), Some("1111111"));
        assert!(st_stale.recipes_checked);
        assert_eq!(st_stale.recipes_update_available, Some(false));
        assert!(st_stale.diffusion_recipes_checked);
        assert_eq!(
            st_stale.remote_diffusion_recipes_sha.as_deref(),
            Some("3333333")
        );
        assert_eq!(st_stale.diffusion_recipes_update_available, Some(true));

        // 3. Matching built SHA reports up-to-date and handles offline remote errors gracefully.
        let fresh = vec![(
            "spark-0".into(),
            MaintRole::Controller,
            node("bbbbbbb", Some("bbbbbbb"), "1111111"),
        )];
        let st_ok = build_remote_revision_status(
            &fresh,
            UPSTREAM_CORE_REPO_URL,
            UPSTREAM_CORE_BRANCH,
            Ok("bbbbbbb999999999999999999999999999999999".into()),
            Err("offline".into()),
            None,
            None,
        );
        assert_eq!(st_ok.core_update_available, Some(false));
        assert!(!st_ok.recipes_checked);
        assert!(!st_ok.diffusion_recipes_checked);
        assert_eq!(st_ok.upstream_main_sha, None);
        assert_eq!(st_ok.upstream_error.as_deref(), Some("offline"));

        // 4. `short_sha` is char-boundary-safe on arbitrary non-ASCII inputs.
        assert_eq!(short_sha("éééé"), "éééé");
        assert_eq!(short_sha("abcdef😀"), "abcdef😀");
        assert_eq!(short_sha("ABCDEF012345"), "abcdef0");

        // 5. Swapped binary sentinel (`binary-modified`) flags parity drift.
        let swapped = vec![(
            "spark-0".into(),
            MaintRole::Controller,
            node("bbbbbbb", Some("binary-modified"), "1111111"),
        )];
        let (ok_swapped, mm_swapped) =
            compute_fleet_parity(&swapped, true, false, RecipesNodeScope::All, true, true);
        assert!(!ok_swapped);
        assert!(
            mm_swapped.iter().any(|m| m.contains("binary-modified")),
            "{mm_swapped:?}"
        );
    }

    #[test]
    fn persisted_settings_ignore_unknown_future_fields_while_http_request_rejects_them() {
        let mut val = serde_json::to_value(FlareUpdateSettings::default()).unwrap();
        val["core_branch"] = serde_json::json!("develop");
        val["future_setting_v99"] = serde_json::json!(true);
        let raw = serde_json::to_string(&val).unwrap();

        let loaded: FlareUpdateSettings =
            serde_json::from_str(&raw).expect("persisted settings must tolerate unknown fields");
        assert_eq!(loaded.core_branch, "develop");

        let http_err = serde_json::from_str::<FlareUpdateSettingsRequest>(&raw)
            .expect_err("HTTP config request must still reject unknown fields");
        assert!(http_err.to_string().contains("future_setting_v99"));
    }

    #[test]
    fn phase_args_gate_recipes_and_diffusion_by_scope_and_role() {
        fn flag_value<'a>(args: &'a [String], flag: &str) -> Option<&'a str> {
            args.windows(2)
                .find(|w| w[0] == flag)
                .map(|w| w[1].as_str())
        }

        let cases = [
            // (update_recipes, update_diffusion, scope, role, expect_recipes, expect_diff)
            (
                true,
                true,
                RecipesNodeScope::All,
                MaintRole::Controller,
                true,
                true,
            ),
            (
                true,
                true,
                RecipesNodeScope::All,
                MaintRole::Peer,
                true,
                true,
            ),
            (
                true,
                true,
                RecipesNodeScope::Controller,
                MaintRole::Controller,
                true,
                true,
            ),
            (
                true,
                true,
                RecipesNodeScope::Controller,
                MaintRole::Peer,
                false,
                false,
            ),
            (
                true,
                false,
                RecipesNodeScope::All,
                MaintRole::Controller,
                true,
                false,
            ),
            (
                false,
                true,
                RecipesNodeScope::Controller,
                MaintRole::Peer,
                false,
                false,
            ),
        ];

        for (upd_rec, upd_diff, scope, role, exp_rec, exp_diff) in cases {
            let target = FlareUpdateTarget {
                core_dir: "~/core".into(),
                core_repo_url: UPSTREAM_CORE_REPO_URL.into(),
                core_branch: "main".into(),
                pinned_core_sha: Some("aaaaaaa".into()),
                build_selene: true,
                install_agent: true,
                update_recipes: upd_rec,
                recipes_nodes: scope,
                recipes_dir: "~/recipes".into(),
                recipes_repo_url: DEFAULT_RECIPES_REPO_URL.into(),
                recipes_branch: "main".into(),
                pinned_recipes_sha: Some("bbbbbbb".into()),
                update_diffusion_recipes: upd_diff,
                diffusion_recipes_dir: "~/diff-recipes".into(),
                diffusion_recipes_repo_url: default_diffusion_recipes_repo_url(),
                diffusion_recipes_branch: "main".into(),
                pinned_diffusion_recipes_sha: Some("ccccccc".into()),
                clean_dirty: false,
            };

            let b = build_phase_args(&target, role);
            assert_eq!(
                flag_value(&b, "--update-recipes"),
                Some(if exp_rec { "1" } else { "0" })
            );
            assert_eq!(
                flag_value(&b, "--update-diffusion-recipes"),
                Some(if exp_diff { "1" } else { "0" })
            );
            assert_eq!(
                flag_value(&b, "--diffusion-recipes-url").is_some(),
                exp_diff
            );
            assert_eq!(
                flag_value(&b, "--diffusion-recipes-dir").is_some(),
                exp_diff
            );

            let i = install_phase_args(&target, role);
            assert_eq!(
                flag_value(&i, "--update-diffusion-recipes"),
                Some(if exp_diff { "1" } else { "0" })
            );
            assert_eq!(
                flag_value(&i, "--diffusion-recipes-dir").is_some(),
                exp_diff
            );

            let v = verify_phase_args(
                &VerifyPhaseSpec {
                    core_dir: &target.core_dir,
                    recipes_dir: &target.recipes_dir,
                    diffusion_recipes_dir: &target.diffusion_recipes_dir,
                    update_recipes: target.update_recipes,
                    update_diffusion_recipes: target.update_diffusion_recipes,
                    recipes_nodes: target.recipes_nodes,
                    build_selene: target.build_selene,
                },
                role,
            );
            assert_eq!(
                flag_value(&v, "--update-recipes"),
                Some(if exp_rec { "1" } else { "0" })
            );
            assert_eq!(
                flag_value(&v, "--update-diffusion-recipes"),
                Some(if exp_diff { "1" } else { "0" })
            );
        }
    }
}
