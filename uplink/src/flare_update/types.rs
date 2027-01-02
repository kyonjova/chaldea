use super::*;

pub const DEFAULT_CORE_DIR: &str = "~/hyperflare/repos/hyperflare-inference";
pub const DEFAULT_CORE_REPO_URL: &str = "https://github.com/NVIDIA/hyperflare-inference.git";
pub const DEFAULT_CORE_BRANCH: &str = "main";
pub const DEFAULT_RECIPES_DIR: &str = "~/hyperflare/repos/hyperflare-recipes";
pub const DEFAULT_RECIPES_REPO_URL: &str =
    "https://github.com/local-inference-lab/hyperflare-recipes.git";
pub const DEFAULT_RECIPES_BRANCH: &str = "main";
const DEFAULT_DIFFUSION_RECIPES_DIR: &str = "~/hyperflare/repos/hyperflare-diffusion-recipes";
const DEFAULT_DIFFUSION_RECIPES_REPO_URL: &str =
    "https://github.com/local-inference-lab/hyperflare-diffusion-recipes.git";
const DEFAULT_DIFFUSION_RECIPES_BRANCH: &str = "main";
pub const DEFAULT_BUILD_TIMEOUT_SECS: u64 = 1800;

pub const UPSTREAM_CORE_REPO_URL: &str = "https://github.com/NVIDIA/hyperflare-inference.git";
pub const UPSTREAM_CORE_BRANCH: &str = "main";

pub(super) const REMOTE_CHECK_TIMEOUT: Duration = Duration::from_secs(10);
pub(super) const MAX_CONCURRENT_VERIFIES: usize = 2;
const DEFAULT_CHECK_REMOTE: bool = true;

fn default_diffusion_recipes_dir() -> String {
    DEFAULT_DIFFUSION_RECIPES_DIR.to_owned()
}
pub(super) fn default_diffusion_recipes_repo_url() -> String {
    DEFAULT_DIFFUSION_RECIPES_REPO_URL.to_owned()
}
fn default_diffusion_recipes_branch() -> String {
    DEFAULT_DIFFUSION_RECIPES_BRANCH.to_owned()
}
fn default_check_remote() -> bool {
    DEFAULT_CHECK_REMOTE
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FlareUpdateChannel {
    /// Build `flare` (and optional `selene` / recipes) from git source via `chaldea-flare-update`.
    #[default]
    Source,
    /// Upgrade prebuilt release binaries cluster-wide via `flare orbit update`.
    Release,
}

impl FlareUpdateChannel {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Source => "source",
            Self::Release => "release",
        }
    }

    pub fn parse(raw: &str) -> Result<Self, String> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "source" => Ok(Self::Source),
            "release" => Ok(Self::Release),
            other => Err(format!(
                "invalid channel '{other}' (expected \"source\" or \"release\")"
            )),
        }
    }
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
    /// Delivery channel: `"source"` (git build, default) or `"release"` (`flare orbit update`).
    pub channel: FlareUpdateChannel,
    /// Optional pinned release tag/version when `channel == "release"` (e.g. `"v0.8.0"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_version: Option<String>,
    /// Optional command override for `chaldea-flare-update` (configurable only in `uplink.toml`,
    /// never via HTTP). Empty uses `~/.local/bin/chaldea-flare-update`.
    pub helper_cmd: Vec<String>,
    /// Checkout directory for `hyperflare-inference` on each Spark (absolute or `~/`).
    pub core_dir: String,
    /// Git remote URL (`https://...` or `git@...`) for `hyperflare-inference` or fork.
    pub core_repo_url: String,
    /// Default git branch to build (e.g. `"main"` or `"develop"`).
    pub core_branch: String,
    /// Verify `flare selene` availability (built into `flare` on v0.8.0+; compiles standalone `selene-manager` on older checkouts).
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
            channel: FlareUpdateChannel::Source,
            target_version: None,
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
    #[serde(default)]
    pub channel: FlareUpdateChannel,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_version: Option<String>,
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

/// Three-state override for optional `target_version` request fields:
/// - `Absent`: key omitted from JSON; inherit the saved setting.
/// - `Clear`: key present as JSON `null` or empty/whitespace string; clear the pin.
/// - `Pin(String)`: key present as a non-empty version string; override the pin.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum TargetVersionOverride {
    #[default]
    Absent,
    Clear,
    Pin(String),
}

impl TargetVersionOverride {
    pub fn resolve(&self, saved: Option<&str>) -> Option<String> {
        match self {
            Self::Absent => saved.map(str::to_owned),
            Self::Clear => None,
            Self::Pin(v) => Some(v.clone()),
        }
    }
}

impl<'de> Deserialize<'de> for TargetVersionOverride {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        match Option::<String>::deserialize(deserializer)? {
            None => Ok(Self::Clear),
            Some(s) if s.trim().is_empty() => Ok(Self::Clear),
            Some(s) => Ok(Self::Pin(s)),
        }
    }
}

/// Bounded post-restart parity polling policy used after `flare orbit update` restarts agents.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct RestartRetryPolicy {
    pub(super) deadline: Duration,
    pub(super) initial_backoff: Duration,
    pub(super) max_backoff: Duration,
}

impl Default for RestartRetryPolicy {
    fn default() -> Self {
        Self {
            deadline: Duration::from_secs(30),
            initial_backoff: Duration::from_millis(500),
            max_backoff: Duration::from_secs(2),
        }
    }
}

fn deserialize_present<'de, T, D>(deserializer: D) -> Result<Option<T>, D::Error>
where
    T: Deserialize<'de>,
    D: serde::Deserializer<'de>,
{
    T::deserialize(deserializer).map(Some)
}

#[derive(Deserialize)]
struct FlareUpdateSettingsPatch {
    enabled: bool,
    #[serde(default, deserialize_with = "deserialize_present")]
    channel: Option<FlareUpdateChannel>,
    #[serde(default)]
    target_version: TargetVersionOverride,
    core_dir: String,
    core_repo_url: String,
    core_branch: String,
    build_selene: bool,
    install_agent: bool,
    update_recipes: bool,
    recipes_nodes: RecipesNodeScope,
    recipes_dir: String,
    recipes_repo_url: String,
    recipes_branch: String,
    #[serde(default, deserialize_with = "deserialize_present")]
    update_diffusion_recipes: Option<bool>,
    #[serde(default, deserialize_with = "deserialize_present")]
    diffusion_recipes_dir: Option<String>,
    #[serde(default, deserialize_with = "deserialize_present")]
    diffusion_recipes_repo_url: Option<String>,
    #[serde(default, deserialize_with = "deserialize_present")]
    diffusion_recipes_branch: Option<String>,
    build_timeout_seconds: u64,
}

impl FlareUpdateSettings {
    /// Parse an HTTP `POST /api/flare-update/config` JSON payload while rejecting unknown fields
    /// and preserving omitted optional fields (`channel`, `target_version`, diffusion recipe
    /// fields) from `base` (explicit JSON `target_version: null` or `""` clears the pin).
    pub fn from_strict_json_merged(bytes: &[u8], base: &Self) -> Result<Self, String> {
        let invalid = |e: serde_json::Error| format!("invalid JSON: {e}");
        let mut de = serde_json::Deserializer::from_slice(bytes);
        let mut unknown = Vec::new();
        let parsed: FlareUpdateSettingsPatch = serde_ignored::deserialize(&mut de, |path| {
            unknown.push(path.to_string());
        })
        .map_err(invalid)?;
        de.end().map_err(invalid)?;
        if !unknown.is_empty() {
            return Err(format!("unknown field(s): {}", unknown.join(", ")));
        }
        Ok(Self {
            enabled: parsed.enabled,
            channel: parsed.channel.unwrap_or(base.channel),
            target_version: parsed
                .target_version
                .resolve(base.target_version.as_deref()),
            core_dir: parsed.core_dir,
            core_repo_url: parsed.core_repo_url,
            core_branch: parsed.core_branch,
            build_selene: parsed.build_selene,
            install_agent: parsed.install_agent,
            update_recipes: parsed.update_recipes,
            recipes_nodes: parsed.recipes_nodes,
            recipes_dir: parsed.recipes_dir,
            recipes_repo_url: parsed.recipes_repo_url,
            recipes_branch: parsed.recipes_branch,
            update_diffusion_recipes: parsed
                .update_diffusion_recipes
                .unwrap_or(base.update_diffusion_recipes),
            diffusion_recipes_dir: parsed
                .diffusion_recipes_dir
                .unwrap_or_else(|| base.diffusion_recipes_dir.clone()),
            diffusion_recipes_repo_url: parsed
                .diffusion_recipes_repo_url
                .unwrap_or_else(|| base.diffusion_recipes_repo_url.clone()),
            diffusion_recipes_branch: parsed
                .diffusion_recipes_branch
                .unwrap_or_else(|| base.diffusion_recipes_branch.clone()),
            build_timeout_seconds: parsed.build_timeout_seconds,
        })
    }

    /// Parse an HTTP `POST /api/flare-update/config` JSON payload against defaults while rejecting
    /// unknown fields (keeping on-disk `flare-update.json` deserialization downgrade-tolerant).
    #[cfg(test)]
    pub fn from_strict_json(bytes: &[u8]) -> Result<Self, String> {
        Self::from_strict_json_merged(bytes, &Self::default())
    }
    /// Return a copy with any embedded URL credentials redacted for safe API/audit/SSE exposure.
    pub fn redacted(&self) -> Self {
        let mut out = self.clone();
        out.core_repo_url = crate::gateway::redact_url_credentials(&out.core_repo_url);
        out.recipes_repo_url = crate::gateway::redact_url_credentials(&out.recipes_repo_url);
        out.diffusion_recipes_repo_url =
            crate::gateway::redact_url_credentials(&out.diffusion_recipes_repo_url);
        out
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
            channel: c.channel,
            target_version: c.target_version.clone(),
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
        let safe = crate::gateway::redact_url_credentials(trimmed);
        return Err(format!(
            "{label} must start with https:// or git@ (got '{safe}')"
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
        let authority = rest.split('/').next().unwrap_or("");
        if authority.contains('@') {
            return Err(format!(
                "{label} must not embed credentials (@) in https:// URLs — use git@ SSH deploy keys or a host Git credential helper instead"
            ));
        }
        if authority.is_empty() || !authority.contains('.') || rest.len() <= authority.len() + 1 {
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

/// Parse a strict HyperFlare semver tag (`^v?[0-9]+\.[0-9]+\.[0-9]+([.-][0-9A-Za-z.-]+)?$`,
/// `1..=64` chars, optional lowercase `v` prefix) and return the bare semver body without `v`.
pub(super) fn parse_semver_tag(raw: &str) -> Option<&str> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.len() > 64 {
        return None;
    }
    let body = trimmed.strip_prefix('v').unwrap_or(trimmed);
    let bytes = body.as_bytes();
    let mut i = 0usize;
    for part in 0..3 {
        let start = i;
        while i < bytes.len() && bytes[i].is_ascii_digit() {
            i += 1;
        }
        if i == start {
            return None;
        }
        if part < 2 {
            if bytes.get(i) != Some(&b'.') {
                return None;
            }
            i += 1;
        }
    }
    if i < bytes.len() {
        if !matches!(bytes[i], b'.' | b'-') {
            return None;
        }
        let suffix = &body[i + 1..];
        if suffix.is_empty()
            || suffix.starts_with('.')
            || suffix.starts_with('-')
            || suffix.ends_with('.')
            || suffix.ends_with('-')
            || body[i..].contains("..")
            || !suffix
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'.' || b == b'-')
        {
            return None;
        }
    }
    Some(body)
}

/// Validate a pinned HyperFlare release tag/version (`^v?[0-9]+\.[0-9]+\.[0-9]+([.-][0-9A-Za-z.-]+)?$`).
pub fn validate_target_version(raw: &str) -> Result<String, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.len() > 64 {
        return Err("target_version must be 1..=64 characters".into());
    }
    if parse_semver_tag(trimmed).is_none() {
        return Err(format!(
            "invalid target_version '{trimmed}' (expected semver tag like v0.8.0)"
        ));
    }
    Ok(trimmed.to_owned())
}

pub fn validate_settings(s: &FlareUpdateSettings) -> Result<FlareUpdateSettings, String> {
    let target_version = match s.target_version.as_deref().map(str::trim) {
        None | Some("") => None,
        Some(v) => Some(validate_target_version(v)?),
    };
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
        channel: s.channel,
        target_version,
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
    #[serde(default)]
    pub channel: FlareUpdateChannel,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_version: Option<String>,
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

impl FlareUpdateJob {
    /// Return a copy with any embedded repository URL credentials redacted.
    pub fn redacted(&self) -> Self {
        let mut out = self.clone();
        out.target.core_repo_url =
            crate::gateway::redact_url_credentials(&out.target.core_repo_url);
        out.target.recipes_repo_url =
            crate::gateway::redact_url_credentials(&out.target.recipes_repo_url);
        out.target.diffusion_recipes_repo_url =
            crate::gateway::redact_url_credentials(&out.target.diffusion_recipes_repo_url);
        out
    }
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
    #[serde(default)]
    pub channel: FlareUpdateChannel,
    pub parity_ok: bool,
    pub mismatches: Vec<String>,
    pub order: Vec<String>,
    pub nodes: BTreeMap<String, FlareNodeParity>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remote: Option<RemoteRevisionStatus>,
}

impl ParityReport {
    /// Return a copy with any embedded repository URL credentials redacted.
    pub fn redacted(&self) -> Self {
        let mut out = self.clone();
        if let Some(r) = out.remote.as_mut() {
            r.core_repo_url = crate::gateway::redact_url_credentials(&r.core_repo_url);
            r.upstream_core_url = crate::gateway::redact_url_credentials(&r.upstream_core_url);
            r.recipes_repo_url = r
                .recipes_repo_url
                .as_deref()
                .map(crate::gateway::redact_url_credentials);
            r.diffusion_recipes_repo_url = r
                .diffusion_recipes_repo_url
                .as_deref()
                .map(crate::gateway::redact_url_credentials);
        }
        out
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub(super) struct PersistedFlareState {
    #[serde(default)]
    pub(super) next_id: u64,
    #[serde(default)]
    pub(super) job: Option<FlareUpdateJob>,
    #[serde(default)]
    pub(super) last_parity: Option<ParityReport>,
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
    Cleared,
}

pub fn event_to_json(ev: &FlareUpdateEvent) -> (&'static str, Value) {
    match ev {
        FlareUpdateEvent::State(job) => ("state", json!(job.redacted())),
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
        FlareUpdateEvent::Cleared => ("cleared", json!({ "job": Value::Null })),
    }
}

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StartFlareUpdateRequest {
    #[serde(default)]
    pub channel: Option<FlareUpdateChannel>,
    #[serde(default)]
    pub target_version: TargetVersionOverride,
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
    pub channel: Option<FlareUpdateChannel>,
    #[serde(default)]
    pub target_version: TargetVersionOverride,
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
            channel: None,
            target_version: TargetVersionOverride::Absent,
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
