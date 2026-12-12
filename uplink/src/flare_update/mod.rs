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
use std::time::Duration;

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

mod parity;
mod runner;
mod state;
#[cfg(test)]
mod tests;

pub use self::parity::{
    RemoteRepoProbe, build_remote_revision_status, compute_fleet_parity, parse_verify_output,
};
pub use self::runner::{start_update, verify_fleet_parity};
pub use self::state::FlareUpdateManager;

#[cfg(test)]
use self::parity::short_sha;
use self::parity::{resolve_remote_sha, resolve_remote_sha_with_timeout};
#[cfg(test)]
use self::runner::{VerifyPhaseSpec, build_phase_args, install_phase_args, verify_phase_args};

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

use crate::util::{home_dir, now_millis};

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
/// so settings written by a later version remain readable after a downgrade. Strict request
/// parsing for `POST /api/flare-update/config` uses [`Self::from_strict_json`] via
/// `serde_ignored` without duplicating the struct definition.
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

impl FlareUpdateSettings {
    /// Parse an HTTP `POST /api/flare-update/config` JSON payload while rejecting unknown fields
    /// (keeping on-disk `flare-update.json` deserialization downgrade-tolerant).
    pub fn from_strict_json(bytes: &[u8]) -> Result<Self, String> {
        let invalid = |e: serde_json::Error| format!("invalid JSON: {e}");
        let mut de = serde_json::Deserializer::from_slice(bytes);
        let mut unknown = Vec::new();
        let parsed: Self = serde_ignored::deserialize(&mut de, |path| {
            unknown.push(path.to_string());
        })
        .map_err(invalid)?;
        de.end().map_err(invalid)?;
        if !unknown.is_empty() {
            return Err(format!("unknown field(s): {}", unknown.join(", ")));
        }
        Ok(parsed)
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

fn validate_repo_checkout(
    prefix: &str,
    dir: &str,
    url: &str,
    branch: &str,
) -> Result<(String, String, String), String> {
    let dir = validate_safe_dir(&format!("{prefix}_dir"), dir)?;
    let url = validate_repo_url(&format!("{prefix}_repo_url"), url)?;
    let branch = validate_branch_name(&format!("{prefix}_branch"), branch)?;
    Ok((dir, url, branch))
}

pub fn validate_settings(s: &FlareUpdateSettings) -> Result<FlareUpdateSettings, String> {
    let (core_dir, core_repo_url, core_branch) =
        validate_repo_checkout("core", &s.core_dir, &s.core_repo_url, &s.core_branch)?;
    let (recipes_dir, recipes_repo_url, recipes_branch) = validate_repo_checkout(
        "recipes",
        &s.recipes_dir,
        &s.recipes_repo_url,
        &s.recipes_branch,
    )?;
    let (diffusion_recipes_dir, diffusion_recipes_repo_url, diffusion_recipes_branch) =
        validate_repo_checkout(
            "diffusion_recipes",
            &s.diffusion_recipes_dir,
            &s.diffusion_recipes_repo_url,
            &s.diffusion_recipes_branch,
        )?;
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
