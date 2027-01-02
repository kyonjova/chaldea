//! Extensible companion-tool registry and on-demand upstream update checks (`GET /api/tools`).
//!
//! Ships built-in defaults (`flare`, `astrolabe`, `hf`, `corona`) that users can expand,
//! override, or hide via `[[tools]]` entries in `uplink.toml`. Custom self-built `flare`
//! skips upstream update checks by default (`check = "none"`).

use std::collections::{BTreeSet, HashMap};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::{Duration, Instant};

use serde::Serialize;
use serde_json::Value;
use tokio::process::Command;

use crate::config::{Config, ToolCheckKind, ToolEntry};

const PROBE_TIMEOUT: Duration = Duration::from_secs(3);
const UPDATE_TIMEOUT: Duration = Duration::from_secs(6);
const UPDATE_CACHE_TTL: Duration = Duration::from_secs(900);
const MAX_UPSTREAM_JSON_BYTES: usize = 2 * 1024 * 1024;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResolvedTool {
    pub name: String,
    pub program: PathBuf,
    pub version_args: Vec<String>,
    pub description: String,
    pub check: ToolCheckKind,
    pub repo: Option<String>,
    pub package: Option<String>,
    pub install_hint: Option<String>,
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct UpstreamInfo {
    pub latest: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub published_at: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

#[derive(Clone, Debug, Serialize)]
pub struct ToolStatus {
    pub name: String,
    pub description: String,
    pub program: PathBuf,
    pub installed: bool,
    pub resolved_path: Option<PathBuf>,
    pub version: Option<String>,
    pub check: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub repo: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub package: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub install_hint: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub latest: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub published_at: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub upstream_url: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub update_available: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub update_error: Option<String>,
    pub upgradeable: bool,
    /// Exact one-line shell hint shown when a newer version exists but no allowlisted
    /// non-interactive updater is available.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub upgrade_hint: Option<String>,
}

#[derive(Clone, Debug, Serialize)]
pub struct ToolUpgradeResult {
    pub tool: String,
    pub previous_version: Option<String>,
    pub new_version: Option<String>,
    pub output: String,
}

#[derive(Default)]
pub struct ToolCache {
    upstream: tokio::sync::Mutex<HashMap<String, (Instant, UpstreamInfo)>>,
    tool_upgrading: std::sync::Mutex<BTreeSet<String>>,
}

impl ToolCache {
    /// True while an allowlisted upgrade for `name` holds its single-flight slot.
    pub fn is_tool_upgrading(&self, name: &str) -> bool {
        self.tool_upgrading
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .contains(name)
    }

    /// Drop cached upstream version entries for `name` so the next `/api/tools` probe reflects
    /// a freshly installed binary immediately.
    pub async fn invalidate(&self, name: &str) {
        let prefix = format!("{name}:");
        let mut guard = self.upstream.lock().await;
        guard.retain(|k, _| !k.starts_with(&prefix));
    }

    #[cfg(test)]
    pub(crate) fn set_tool_upgrading_for_test(&self, name: &str, active: bool) {
        let mut set = self
            .tool_upgrading
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if active {
            set.insert(name.to_owned());
        } else {
            set.remove(name);
        }
    }
}

const HF_UPGRADE_HINT: &str = "uv tool upgrade huggingface_hub; pipx upgrade huggingface_hub (install standalone hf from https://github.com/huggingface/huggingface_hub if needed)";
const ASTROLABE_UPGRADE_HINT: &str =
    "cargo install --locked --git https://github.com/original-el8/astrolabe --force";
const ORCA_UPGRADE_HINT: &str = "Install the orca-update-server helper from uplink/examples/orca-mgmt/ (see docs/orca-server.md)";
const ASTROLABE_REPO_URL: &str = "https://github.com/original-el8/astrolabe";
/// First Astrolabe release with the native `astrolabe update` self-updater.
const ASTROLABE_NATIVE_UPDATE_MIN: (u64, u64, u64) = (0, 1, 2);
/// First Hugging Face Hub release with the native `hf update` self-updater.
const HF_NATIVE_UPDATE_MIN: (u64, u64, u64) = (2, 0, 0);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum HfUpdater {
    Uv,
    Pipx,
    /// Official standalone installer venv (`~/.hf-cli/venv` or `$HF_HOME/cli/venv`).
    Standalone,
}

fn resolve_hf_updater_paths(
    home: &Path,
    xdg_data_home: Option<&Path>,
    pipx_home: Option<&Path>,
) -> (PathBuf, Vec<PathBuf>) {
    let data_home = xdg_data_home
        .map(PathBuf::from)
        .unwrap_or_else(|| home.join(".local/share"));
    let pipx_homes = match pipx_home {
        Some(v) => vec![v.to_path_buf()],
        // pipx 1.3+ defaults to `$XDG_DATA_HOME/pipx`; older installs use `~/.local/pipx`.
        None => vec![data_home.join("pipx"), home.join(".local/pipx")],
    };
    (data_home, pipx_homes)
}

fn hf_updater_paths() -> (PathBuf, PathBuf, Vec<PathBuf>) {
    let home = crate::util::home_dir();
    let xdg = std::env::var_os("XDG_DATA_HOME")
        .filter(|v| !v.is_empty())
        .map(PathBuf::from);
    let pipx = std::env::var_os("PIPX_HOME")
        .filter(|v| !v.is_empty())
        .map(PathBuf::from);
    let (data_home, pipx_homes) = resolve_hf_updater_paths(&home, xdg.as_deref(), pipx.as_deref());
    (home, data_home, pipx_homes)
}

fn resolve_hf_standalone_roots(home: &Path, hf_home: Option<&Path>) -> Vec<PathBuf> {
    let mut roots = vec![home.join(".hf-cli")];
    if let Some(hf_home) = hf_home {
        let root = hf_home.join("cli");
        if root != roots[0] {
            roots.push(root);
        }
    }
    roots
}

fn hf_standalone_roots() -> Vec<PathBuf> {
    let home = crate::util::home_dir();
    let hf_home = std::env::var_os("HF_HOME")
        .filter(|v| !v.is_empty())
        .map(PathBuf::from);
    resolve_hf_standalone_roots(&home, hf_home.as_deref())
}

fn find_on_path_or_home(program: &Path, home: &Path) -> Option<PathBuf> {
    let local = home.join(".local/bin").join(program);
    if local.is_file() {
        return Some(local);
    }
    find_on_path(program)
}

fn detect_hf_updater(
    program: &Path,
    home: &Path,
    data_home: &Path,
    pipx_homes: &[PathBuf],
    standalone_roots: &[PathBuf],
) -> Option<(HfUpdater, PathBuf)> {
    let resolved = find_on_path(program)?;
    let canon_program = resolved.canonicalize().unwrap_or_else(|_| resolved.clone());

    // The official standalone installer places a venv under `~/.hf-cli/venv` (or
    // `$HF_HOME/cli/venv`) and exposes `hf` as a symlink in `~/.local/bin`.
    for root in standalone_roots {
        let venv = root.join("venv");
        if !venv.is_dir() {
            continue;
        }
        let canon_install = venv.canonicalize().unwrap_or(venv);
        if canon_program.starts_with(&canon_install) {
            return Some((HfUpdater::Standalone, resolved));
        }
    }

    let uv_roots = [data_home.join("uv/tools")];
    let pipx_roots: Vec<PathBuf> = pipx_homes.iter().map(|h| h.join("venvs")).collect();
    let candidates: [(&[PathBuf], HfUpdater, &str); 2] = [
        (&uv_roots, HfUpdater::Uv, "uv"),
        (&pipx_roots, HfUpdater::Pipx, "pipx"),
    ];
    for (roots, kind, updater_name) in candidates {
        for root in roots {
            for name in ["huggingface-hub", "huggingface_hub"] {
                let install_dir = root.join(name);
                if !install_dir.is_dir() {
                    continue;
                }
                let canon_install = install_dir
                    .canonicalize()
                    .unwrap_or_else(|_| install_dir.clone());
                if canon_program.starts_with(&canon_install)
                    && let Some(bin) = find_on_path_or_home(Path::new(updater_name), home)
                {
                    return Some((kind, bin));
                }
            }
        }
    }
    None
}

/// Detect an allowlisted non-interactive updater for the exact `hf` binary Uplink runs:
/// the configured program must resolve inside the standalone installer venv, the uv tool
/// directory, or the pipx venv.
fn find_hf_updater(program: &Path) -> Option<(HfUpdater, PathBuf)> {
    let (home, data_home, pipx_homes) = hf_updater_paths();
    let standalone_roots = hf_standalone_roots();
    detect_hf_updater(program, &home, &data_home, &pipx_homes, &standalone_roots)
}

fn hf_native_update_supported(version: Option<&str>) -> bool {
    extract_semver(version.unwrap_or_default()).is_some_and(|parsed| parsed >= HF_NATIVE_UPDATE_MIN)
}

fn find_cargo_updater() -> Option<(PathBuf, PathBuf)> {
    let home = crate::util::home_dir();
    let cargo_bin = find_on_path_or_home(Path::new("cargo"), &home)?;
    let cargo_root = home
        .join(".cargo/bin")
        .canonicalize()
        .unwrap_or_else(|_| home.join(".cargo/bin"));
    Some((cargo_bin, cargo_root))
}

fn astrolabe_cargo_installed(program: &Path) -> bool {
    let Some((_cargo, cargo_root)) = find_cargo_updater() else {
        return false;
    };
    let Some(resolved) = find_on_path(program) else {
        return false;
    };
    let canon = resolved.canonicalize().unwrap_or(resolved);
    canon.starts_with(&cargo_root)
}

/// Native `astrolabe update` exists since v0.1.2; older binaries fall back to cargo.
fn astrolabe_native_update_supported(version: Option<&str>) -> bool {
    extract_semver(version.unwrap_or_default())
        .is_some_and(|parsed| parsed >= ASTROLABE_NATIVE_UPDATE_MIN)
}

/// Merge built-in defaults with `config.tools` (expand, override, or disable with `enabled = false`).
pub fn resolve_registry(config: &Config) -> Vec<ResolvedTool> {
    let mut entries: Vec<(ResolvedTool, bool)> = vec![
        (
            ResolvedTool {
                name: "flare".into(),
                program: config.flare.clone(),
                version_args: vec!["--version".into()],
                description: "HyperFlare Orbit & inference CLI (self-built; update checks off by default)"
                    .into(),
                check: ToolCheckKind::None,
                repo: Some("NVIDIA/hyperflare-inference".into()),
                package: None,
                install_hint: None,
            },
            true,
        ),
        (
            ResolvedTool {
                name: "astrolabe".into(),
                program: config.astrolabe.program.clone(),
                version_args: vec!["--version".into()],
                description: "HyperFlare cluster smoke test & benchmark runner".into(),
                check: ToolCheckKind::GithubRelease,
                repo: Some("original-el8/astrolabe".into()),
                package: None,
                install_hint: Some(
                    "cargo install --git https://github.com/original-el8/astrolabe".into(),
                ),
            },
            true,
        ),
        (
            ResolvedTool {
                name: "hf".into(),
                program: config.catalog.hf_program.clone(),
                version_args: vec!["version".into()],
                description: "Hugging Face Hub CLI for model checkpoint & core downloads".into(),
                check: ToolCheckKind::Pypi,
                repo: Some("huggingface/huggingface_hub".into()),
                package: Some("huggingface-hub".into()),
                install_hint: Some(
                    "uv tool install 'huggingface_hub[cli]'; pipx install 'huggingface_hub[cli]'"
                        .into(),
                ),
            },
            true,
        ),
        (
            ResolvedTool {
                name: "corona".into(),
                program: PathBuf::from("corona"),
                version_args: vec!["--help".into()],
                description:
                    "Standalone GPU/Flare TUI (optional — chaldea top embeds Corona telemetry natively)"
                        .into(),
                check: ToolCheckKind::GithubRelease,
                repo: Some("original-el8/corona".into()),
                package: None,
                install_hint: Some(
                    "cargo install --git https://github.com/original-el8/corona".into(),
                ),
            },
            true,
        ),
        (
            ResolvedTool {
                name: "orca-server".into(),
                program: PathBuf::from("orca-ide"),
                version_args: vec!["--version".into()],
                description: "On-demand Orca remote workspace server (managed via systemd user unit)"
                    .into(),
                check: ToolCheckKind::GithubRelease,
                repo: Some("stablyai/orca".into()),
                package: None,
                install_hint: Some(
                    "See docs/orca-server.md or run orca-update-server".into(),
                ),
            },
            true,
        ),
    ];

    for custom in &config.tools {
        apply_override(&mut entries, custom);
    }
    // `catalog.hf_program` is the single source of truth for the binary downloads execute; a
    // `[[tools]]` override may adjust metadata but must not re-diverge the upgrade target.
    for (tool, _) in &mut entries {
        if tool.name.eq_ignore_ascii_case("hf") {
            tool.program = config.catalog.hf_program.clone();
        }
    }

    entries
        .into_iter()
        .filter_map(|(tool, enabled)| enabled.then_some(tool))
        .collect()
}

fn apply_override(entries: &mut Vec<(ResolvedTool, bool)>, custom: &ToolEntry) {
    if let Some((existing, enabled)) = entries
        .iter_mut()
        .find(|(t, _)| t.name.eq_ignore_ascii_case(&custom.name))
    {
        if let Some(p) = &custom.program {
            existing.program = p.clone();
        }
        if let Some(args) = &custom.version_args {
            existing.version_args = args.clone();
        }
        if let Some(desc) = &custom.description {
            existing.description = desc.clone();
        }
        if let Some(check) = custom.check {
            existing.check = check;
        }
        if let Some(repo) = &custom.repo {
            existing.repo = Some(repo.clone());
        }
        if let Some(pkg) = &custom.package {
            existing.package = Some(pkg.clone());
        }
        if let Some(hint) = &custom.install_hint {
            existing.install_hint = Some(hint.clone());
        }
        if let Some(flag) = custom.enabled {
            *enabled = flag;
        }
    } else if custom.enabled.unwrap_or(true) {
        entries.push((
            ResolvedTool {
                name: custom.name.clone(),
                program: custom
                    .program
                    .clone()
                    .unwrap_or_else(|| PathBuf::from(&custom.name)),
                version_args: custom
                    .version_args
                    .clone()
                    .unwrap_or_else(|| vec!["--version".into()]),
                description: custom
                    .description
                    .clone()
                    .unwrap_or_else(|| format!("Custom companion tool ({})", custom.name)),
                check: custom.check.unwrap_or(ToolCheckKind::None),
                repo: custom.repo.clone(),
                package: custom.package.clone(),
                install_hint: custom.install_hint.clone(),
            },
            true,
        ));
    }
}

fn find_on_path(program: &Path) -> Option<PathBuf> {
    if program.components().count() > 1 {
        return program.is_file().then(|| program.to_path_buf());
    }
    let path_var = std::env::var_os("PATH")?;
    for dir in std::env::split_paths(&path_var) {
        let cand = dir.join(program);
        if cand.is_file() {
            return Some(cand);
        }
    }
    None
}

/// Strip ANSI CSI/OSC escape sequences so version probes never return raw terminal styling.
pub fn strip_ansi(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = String::with_capacity(input.len());
    let mut i = 0usize;
    while i < bytes.len() {
        if bytes[i] == 0x1b && i + 1 < bytes.len() {
            if bytes[i + 1] == b'[' {
                i += 2;
                while i < bytes.len() && !(0x40..=0x7E).contains(&bytes[i]) {
                    i += 1;
                }
                if i < bytes.len() {
                    i += 1;
                }
                continue;
            } else if bytes[i + 1] == b']' {
                i += 2;
                while i < bytes.len() && bytes[i] != 0x07 {
                    if bytes[i] == 0x1b && bytes.get(i + 1) == Some(&b'\\') {
                        i += 2;
                        break;
                    }
                    i += 1;
                }
                if i < bytes.len() && bytes[i] == 0x07 {
                    i += 1;
                }
                continue;
            }
        }
        if let Some(ch) = input[i..].chars().next() {
            if !ch.is_control() || ch == '\n' || ch == '\t' {
                out.push(ch);
            }
            i += ch.len_utf8();
        } else {
            break;
        }
    }
    out
}

/// Extract the cleanest version line from tool stdout/stderr: strips ANSI codes, prefers the
/// first line containing a semver tuple (handles multi-line `hf version` banners), and strips
/// `--help` description suffixes after ` — `.
pub fn extract_version_line(stdout: &str, stderr: &str) -> Option<String> {
    let clean_out = strip_ansi(stdout);
    let clean_err = strip_ansi(stderr);
    let lines: Vec<String> = clean_out
        .lines()
        .chain(clean_err.lines())
        .map(str::trim)
        .filter(|l| !l.is_empty())
        .map(|l| {
            l.split_once(" — ")
                .or_else(|| l.split_once(" -- "))
                .map_or(l, |(head, _)| head.trim())
                .to_owned()
        })
        .filter(|l| !l.is_empty())
        .collect();
    if let Some(with_ver) = lines.iter().find(|l| extract_semver(l).is_some()) {
        return Some(with_ver.clone());
    }
    lines.into_iter().next()
}

/// Detect an installed `orca-server` version without launching Electron/GUI dependencies by
/// reading the `VERSION` file or directory name alongside the canonicalized `bin/orca-ide` target.
pub fn probe_orca_install_version(resolved_bin: &Path) -> Option<String> {
    let canonical =
        std::fs::canonicalize(resolved_bin).unwrap_or_else(|_| resolved_bin.to_path_buf());
    // Expected layout: <root>/orca-server-<ver>-linux-<arch>/bin/orca-ide
    let install_dir = canonical.parent()?.parent()?;
    if let Ok(text) = std::fs::read_to_string(install_dir.join("VERSION"))
        && let Some((maj, min, patch)) = extract_semver(&text)
    {
        return Some(format!("{maj}.{min}.{patch}"));
    }
    if let Some(dir_name) = install_dir.file_name().and_then(|n| n.to_str())
        && let Some((maj, min, patch)) = extract_semver(dir_name)
    {
        return Some(format!("{maj}.{min}.{patch}"));
    }
    None
}

/// Optional hint from a registered `[[service]]` entry so `orca-update-server` restarts and
/// probes the exact systemd unit and `--bind` host/port configured on this host.
#[derive(Clone, Debug, Default)]
pub struct OrcaUpgradeHint {
    pub unit: Option<String>,
    pub host: Option<String>,
    pub port: Option<u16>,
}

fn resolve_orca_bin_path(program: &Path) -> Option<PathBuf> {
    if program.components().count() > 1 {
        return program.is_file().then(|| program.to_path_buf());
    }
    if let Ok(env_link) = std::env::var("ORCA_BIN_LINK") {
        let trimmed = env_link.trim();
        if !trimmed.is_empty() {
            let p = PathBuf::from(trimmed);
            if p.is_file() {
                return Some(p);
            }
        }
    }
    let local_bin = crate::util::home_dir().join(".local/bin/orca-ide");
    if local_bin.is_file() {
        return Some(local_bin);
    }
    find_on_path(program)
}

fn find_orca_updater() -> Option<PathBuf> {
    let local = crate::util::home_dir().join(".local/bin/orca-update-server");
    if local.is_file() {
        return Some(local);
    }
    find_on_path(Path::new("orca-update-server"))
}

fn acquire_hf_upgrade_slot(
    cache: &ToolCache,
    download_running: impl FnOnce() -> bool,
) -> Result<ToolUpgradeSlot<'_>, (axum::http::StatusCode, String)> {
    let slot = ToolUpgradeSlot::acquire(cache, "hf")?;
    if download_running() {
        return Err((
            axum::http::StatusCode::CONFLICT,
            "cannot upgrade hf while an hf download is running; wait or cancel it first".to_owned(),
        ));
    }
    Ok(slot)
}

/// Per-tool single-flight upgrade slot; `acquire` returns `Err(409)` if an upgrade of that tool
/// is already in progress.
struct ToolUpgradeSlot<'a> {
    cache: &'a ToolCache,
    name: String,
}

impl<'a> ToolUpgradeSlot<'a> {
    fn acquire(cache: &'a ToolCache, name: &str) -> Result<Self, (axum::http::StatusCode, String)> {
        let mut set = cache
            .tool_upgrading
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if !set.insert(name.to_owned()) {
            return Err((
                axum::http::StatusCode::CONFLICT,
                format!("a {name} upgrade is already in progress"),
            ));
        }
        Ok(Self {
            cache,
            name: name.to_owned(),
        })
    }
}

impl Drop for ToolUpgradeSlot<'_> {
    fn drop(&mut self) {
        let mut set = self
            .cache
            .tool_upgrading
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        set.remove(&self.name);
    }
}

async fn run_allowlisted_upgrade(
    mut cmd: Command,
    label: &str,
    timeout: Duration,
) -> Result<String, (axum::http::StatusCode, String)> {
    use axum::http::StatusCode;
    cmd.stdin(Stdio::null())
        .env("NO_COLOR", "1")
        .env("TERM", "dumb");
    const MAX_UPGRADE_OUTPUT: usize = 64 * 1024;
    let outcome = crate::proc_runner::run_bounded_output(cmd, timeout, MAX_UPGRADE_OUTPUT)
        .await
        .map_err(|e| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("failed to launch {label} upgrade: {e}"),
            )
        })?;
    let out = match outcome {
        crate::proc_runner::BoundedOutcome::Exited(o) => o,
        crate::proc_runner::BoundedOutcome::TimedOut => {
            return Err((
                StatusCode::GATEWAY_TIMEOUT,
                format!("{label} upgrade timed out after {}s", timeout.as_secs()),
            ));
        }
    };
    let stdout = strip_ansi(&String::from_utf8_lossy(&out.stdout));
    let stderr = strip_ansi(&String::from_utf8_lossy(&out.stderr));
    let combined = [stdout.trim(), stderr.trim()]
        .into_iter()
        .filter(|s| !s.is_empty())
        .collect::<Vec<_>>()
        .join("\n");
    if !out.status.success() {
        let snippet: String = combined.chars().take(600).collect();
        return Err((
            StatusCode::BAD_GATEWAY,
            if snippet.is_empty() {
                format!("{label} upgrade exited with {}", out.status)
            } else {
                format!("{label} upgrade failed ({}): {snippet}", out.status)
            },
        ));
    }
    Ok(combined)
}

async fn clear_tool_update_cache(cache: &ToolCache, name: &str) {
    let prefix = format!("{name}:");
    let mut guard = cache.upstream.lock().await;
    guard.retain(|k, _| !k.starts_with(&prefix));
}

async fn execute_tool_upgrade(
    cache: &ToolCache,
    name: &str,
    cmd: Command,
    label: &str,
    timeout: Duration,
) -> Result<String, (axum::http::StatusCode, String)> {
    let output = run_allowlisted_upgrade(cmd, label, timeout).await?;
    clear_tool_update_cache(cache, name).await;
    Ok(output)
}

/// Run the allowlisted upgrade for `orca-server`, `hf`, or `astrolabe`.
///
/// `hf_download_running` must be true while an `hf download` job is active so an in-place
/// package upgrade cannot disturb a running download.
pub async fn upgrade_tool(
    config: &Config,
    cache: &ToolCache,
    name: &str,
    hf_download_running: impl Fn() -> bool,
    orca_hint: Option<OrcaUpgradeHint>,
) -> Result<ToolUpgradeResult, (axum::http::StatusCode, String)> {
    use axum::http::StatusCode;
    let registry = resolve_registry(config);
    let Some(tool) = registry.iter().find(|t| t.name.eq_ignore_ascii_case(name)) else {
        return Err((
            StatusCode::BAD_REQUEST,
            format!("companion tool '{name}' is disabled or unknown"),
        ));
    };
    match tool.name.as_str() {
        "orca-server" => {
            let Some(updater) = find_orca_updater() else {
                return Err((
                    StatusCode::NOT_FOUND,
                    "orca-update-server helper not found in ~/.local/bin or PATH (install from uplink/examples/orca-mgmt/)"
                        .to_owned(),
                ));
            };
            let _slot = ToolUpgradeSlot::acquire(cache, "orca-server")?;
            let prev_bin = resolve_orca_bin_path(&tool.program);
            let probe = |path: Option<&PathBuf>| path.and_then(|p| probe_orca_install_version(p));
            let prev_ver = probe(prev_bin.as_ref());
            let mut cmd = Command::new(&updater);
            cmd.arg("--yes");
            if tool.program.components().count() > 1 {
                cmd.env("ORCA_BIN_LINK", &tool.program);
            }
            if let Some(hint) = orca_hint {
                if let Some(unit) = hint
                    .unit
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    cmd.env("ORCA_SERVICE_NAME", unit);
                }
                if let Some(host) = hint
                    .host
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty() && *s != "0.0.0.0" && *s != "::")
                {
                    cmd.env("ORCA_HOST", host);
                }
                if let Some(port) = hint.port.filter(|&p| p > 0) {
                    cmd.env("ORCA_PORT", port.to_string());
                }
            }
            let output = execute_tool_upgrade(
                cache,
                "orca-server",
                cmd,
                "orca-server",
                Duration::from_secs(180),
            )
            .await?;
            let new_ver = probe(resolve_orca_bin_path(&tool.program).as_ref());
            Ok(ToolUpgradeResult {
                tool: "orca-server".to_owned(),
                previous_version: prev_ver,
                new_version: new_ver,
                output,
            })
        }
        "hf" => {
            let Some((kind, updater)) = find_hf_updater(&tool.program) else {
                return Err((
                    StatusCode::BAD_REQUEST,
                    format!(
                        "no allowlisted non-interactive updater matches `{}` (expected a standalone `~/.hf-cli`, uv tool, or pipx install); upgrade manually with: {HF_UPGRADE_HINT}",
                        tool.program.display()
                    ),
                ));
            };
            let _slot = acquire_hf_upgrade_slot(cache, hf_download_running)?;
            let prev_ver = probe_version(&tool.program, &tool.version_args).await;
            if kind == HfUpdater::Standalone && !hf_native_update_supported(prev_ver.as_deref()) {
                return Err((
                    StatusCode::BAD_REQUEST,
                    format!(
                        "standalone hf at '{}' is too old for `hf update` (requires v2.0.0+); reinstall with: curl -LsSf https://hf.co/cli/install.sh | bash -s",
                        tool.program.display()
                    ),
                ));
            }
            let mut cmd = Command::new(&updater);
            match kind {
                HfUpdater::Uv => {
                    cmd.args(["tool", "upgrade", "huggingface_hub"]);
                }
                HfUpdater::Pipx => {
                    cmd.args(["upgrade", "huggingface_hub"]);
                }
                HfUpdater::Standalone => {
                    cmd.arg("update");
                }
            }
            let label = match kind {
                HfUpdater::Uv => "uv tool upgrade huggingface_hub",
                HfUpdater::Pipx => "pipx upgrade huggingface_hub",
                HfUpdater::Standalone => "hf update",
            };
            let output =
                execute_tool_upgrade(cache, "hf", cmd, label, Duration::from_secs(300)).await?;
            let new_ver = probe_version(&tool.program, &tool.version_args).await;
            Ok(ToolUpgradeResult {
                tool: "hf".to_owned(),
                previous_version: prev_ver,
                new_version: new_ver,
                output,
            })
        }
        "astrolabe" => {
            let prev_ver = probe_version(&tool.program, &tool.version_args).await;
            let _slot = ToolUpgradeSlot::acquire(cache, "astrolabe")?;
            if astrolabe_native_update_supported(prev_ver.as_deref()) {
                let mut cmd = Command::new(&tool.program);
                cmd.arg("update");
                let output = execute_tool_upgrade(
                    cache,
                    "astrolabe",
                    cmd,
                    "astrolabe update",
                    Duration::from_secs(300),
                )
                .await?;
                let new_ver = probe_version(&tool.program, &tool.version_args).await;
                return Ok(ToolUpgradeResult {
                    tool: "astrolabe".to_owned(),
                    previous_version: prev_ver,
                    new_version: new_ver,
                    output,
                });
            }
            let Some((cargo, _)) = find_cargo_updater() else {
                return Err((
                    StatusCode::BAD_REQUEST,
                    format!(
                        "cargo not found for allowlisted astrolabe upgrade; upgrade manually with: {ASTROLABE_UPGRADE_HINT}"
                    ),
                ));
            };
            if !astrolabe_cargo_installed(&tool.program) {
                return Err((
                    StatusCode::BAD_REQUEST,
                    format!(
                        "astrolabe at '{}' is not a cargo-installed binary and is too old for `astrolabe update` (requires v0.1.2+); upgrade manually with: {ASTROLABE_UPGRADE_HINT}",
                        tool.program.display()
                    ),
                ));
            }
            let mut cmd = Command::new(&cargo);
            cmd.args([
                "install",
                "--locked",
                "--git",
                ASTROLABE_REPO_URL,
                "--force",
            ]);
            let output = execute_tool_upgrade(
                cache,
                "astrolabe",
                cmd,
                "cargo install astrolabe",
                Duration::from_secs(600),
            )
            .await?;
            let new_ver = probe_version(&tool.program, &tool.version_args).await;
            Ok(ToolUpgradeResult {
                tool: "astrolabe".to_owned(),
                previous_version: prev_ver,
                new_version: new_ver,
                output,
            })
        }
        other => Err((
            StatusCode::BAD_REQUEST,
            format!(
                "tool '{other}' has no allowlisted non-interactive updater (supported: orca-server, hf, astrolabe)"
            ),
        )),
    }
}

async fn probe_version(program: &Path, args: &[String]) -> Option<String> {
    let mut cmd = Command::new(program);
    cmd.args(args)
        .env("NO_COLOR", "1")
        .env("CLICOLOR", "0")
        .env("TERM", "dumb")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    let output = tokio::time::timeout(PROBE_TIMEOUT, cmd.output())
        .await
        .ok()?
        .ok()?;
    if !output.status.success() {
        return None;
    }
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    extract_version_line(&stdout, &stderr)
}

async fn fetch_json_via_http(url: &str) -> Result<Value, String> {
    let url = crate::http::ensure_http_url(url, "upstream URL")?;
    tokio::time::timeout(UPDATE_TIMEOUT, async {
        let resp = crate::http::redirect_client()
            .get(url)
            .timeout(UPDATE_TIMEOUT)
            .header(reqwest::header::ACCEPT, "application/json")
            .send()
            .await
            .map_err(|e| crate::http::format_reqwest_error(url, e))?;
        let status = resp.status();
        if !status.is_success() {
            return Err(format!("upstream check failed (HTTP {})", status.as_u16()));
        }
        let body = crate::http::read_bounded_text(resp, url, MAX_UPSTREAM_JSON_BYTES, true).await?;
        serde_json::from_str(&body).map_err(|e| format!("invalid upstream JSON: {e}"))
    })
    .await
    .map_err(|_| "upstream check timed out".to_owned())?
}

async fn query_upstream(tool: &ResolvedTool) -> UpstreamInfo {
    match tool.check {
        ToolCheckKind::None => UpstreamInfo::default(),
        ToolCheckKind::Pypi => {
            let Some(pkg) = tool.package.as_deref() else {
                return UpstreamInfo {
                    error: Some("no PyPI package configured".into()),
                    ..UpstreamInfo::default()
                };
            };
            let url = format!("https://pypi.org/pypi/{pkg}/json");
            match fetch_json_via_http(&url).await {
                Ok(v) => UpstreamInfo {
                    latest: v["info"]["version"].as_str().map(str::to_owned),
                    published_at: None,
                    url: v["info"]["project_url"]
                        .as_str()
                        .or_else(|| v["info"]["package_url"].as_str())
                        .map(str::to_owned),
                    error: None,
                },
                Err(e) => UpstreamInfo {
                    error: Some(e),
                    ..UpstreamInfo::default()
                },
            }
        }
        ToolCheckKind::GithubRelease => {
            let Some(repo) = tool.repo.as_deref() else {
                return UpstreamInfo {
                    error: Some("no GitHub repo configured".into()),
                    ..UpstreamInfo::default()
                };
            };
            let url = format!("https://api.github.com/repos/{repo}/releases/latest");
            match fetch_json_via_http(&url).await {
                Ok(v) if v["tag_name"].as_str().is_some() => UpstreamInfo {
                    latest: v["tag_name"].as_str().map(str::to_owned),
                    published_at: v["published_at"].as_str().map(str::to_owned),
                    url: v["html_url"].as_str().map(str::to_owned),
                    error: None,
                },
                _ => {
                    // Fallback to latest commit on repos without published GitHub Releases.
                    let commit_url =
                        format!("https://api.github.com/repos/{repo}/commits?per_page=1");
                    match fetch_json_via_http(&commit_url).await {
                        Ok(v) => {
                            let first = v.as_array().and_then(|a| a.first());
                            UpstreamInfo {
                                latest: first
                                    .and_then(|c| c["sha"].as_str())
                                    .map(|s| s.chars().take(7).collect::<String>()),
                                published_at: first
                                    .and_then(|c| c["commit"]["committer"]["date"].as_str())
                                    .map(str::to_owned),
                                url: first
                                    .and_then(|c| c["html_url"].as_str())
                                    .map(str::to_owned),
                                error: None,
                            }
                        }
                        Err(e) => UpstreamInfo {
                            error: Some(e),
                            ..UpstreamInfo::default()
                        },
                    }
                }
            }
        }
        ToolCheckKind::GithubCommit => {
            let Some(repo) = tool.repo.as_deref() else {
                return UpstreamInfo {
                    error: Some("no GitHub repo configured".into()),
                    ..UpstreamInfo::default()
                };
            };
            let url = format!("https://api.github.com/repos/{repo}/commits?per_page=1");
            match fetch_json_via_http(&url).await {
                Ok(v) => {
                    let first = v.as_array().and_then(|a| a.first());
                    let sha = first
                        .and_then(|c| c["sha"].as_str())
                        .map(|s| s.chars().take(7).collect::<String>());
                    let date = first
                        .and_then(|c| c["commit"]["committer"]["date"].as_str())
                        .map(str::to_owned);
                    let html = first
                        .and_then(|c| c["html_url"].as_str())
                        .map(str::to_owned);
                    UpstreamInfo {
                        latest: sha,
                        published_at: date,
                        url: html,
                        error: None,
                    }
                }
                Err(e) => UpstreamInfo {
                    error: Some(e),
                    ..UpstreamInfo::default()
                },
            }
        }
    }
}

/// Extract a semver-like `MAJOR.MINOR.PATCH` tuple from a version string (`hf 2.4.0`, `v0.1.2`).
pub fn extract_semver(text: &str) -> Option<(u64, u64, u64)> {
    for tok in text.split(|c: char| !(c.is_ascii_alphanumeric() || c == '.')) {
        let cleaned = tok.strip_prefix('v').unwrap_or(tok);
        let parts: Vec<&str> = cleaned.split('.').collect();
        if parts.len() >= 2
            && let (Ok(maj), Ok(min)) = (parts[0].parse::<u64>(), parts[1].parse::<u64>())
        {
            let patch = parts
                .get(2)
                .and_then(|p| p.parse::<u64>().ok())
                .unwrap_or(0);
            return Some((maj, min, patch));
        }
    }
    None
}

/// Determine whether `latest` appears newer than `installed_version`.
pub fn compare_update(
    check: ToolCheckKind,
    installed_version: Option<&str>,
    latest: Option<&str>,
) -> Option<bool> {
    let (installed, latest) = (installed_version?, latest?);
    match check {
        ToolCheckKind::None => None,
        ToolCheckKind::Pypi | ToolCheckKind::GithubRelease => {
            let (cur, up) = (extract_semver(installed)?, extract_semver(latest)?);
            Some(up > cur)
        }
        ToolCheckKind::GithubCommit => {
            // If installed version embeds a git short SHA, compare directly; otherwise unknown.
            let lower = installed.to_ascii_lowercase();
            let sha = latest.to_ascii_lowercase();
            if sha.len() >= 7 && lower.contains(&sha) {
                Some(false)
            } else {
                None
            }
        }
    }
}

/// Probe all configured companion tools; when `check_updates` is true, also fetch cached upstream
/// versions for tools whose `check != none`.
pub async fn probe_all(config: &Config, cache: &ToolCache, check_updates: bool) -> Vec<ToolStatus> {
    let registry = resolve_registry(config);
    let mut out = Vec::with_capacity(registry.len());
    let has_orca_updater = find_orca_updater().is_some();
    for tool in registry {
        let is_orca = tool.name.eq_ignore_ascii_case("orca-server");
        let resolved_path = if is_orca {
            resolve_orca_bin_path(&tool.program)
        } else {
            find_on_path(&tool.program)
        };
        let version = if is_orca {
            match &resolved_path {
                Some(path) => match probe_orca_install_version(path) {
                    Some(v) => Some(v),
                    None => probe_version(path, &tool.version_args).await,
                },
                None => None,
            }
        } else {
            match &resolved_path {
                Some(path) => probe_version(path, &tool.version_args).await,
                None => probe_version(&tool.program, &tool.version_args).await,
            }
        };
        let installed = resolved_path.is_some() || version.is_some();
        let upgradeable = if is_orca {
            has_orca_updater
        } else if tool.name.eq_ignore_ascii_case("hf") {
            match find_hf_updater(&tool.program) {
                Some((HfUpdater::Standalone, _)) => hf_native_update_supported(version.as_deref()),
                Some(_) => true,
                None => false,
            }
        } else if tool.name.eq_ignore_ascii_case("astrolabe") {
            astrolabe_native_update_supported(version.as_deref())
                || astrolabe_cargo_installed(&tool.program)
        } else {
            false
        };

        let upstream = if check_updates && tool.check != ToolCheckKind::None {
            let cache_key = format!(
                "{}:{}:{}:{}",
                tool.name,
                tool.check.as_str(),
                tool.repo.as_deref().unwrap_or(""),
                tool.package.as_deref().unwrap_or("")
            );
            let cached = {
                let guard = cache.upstream.lock().await;
                guard
                    .get(&cache_key)
                    .filter(|(at, _)| at.elapsed() < UPDATE_CACHE_TTL)
                    .map(|(_, info)| info.clone())
            };
            match cached {
                Some(info) => Some(info),
                None => {
                    let info = query_upstream(&tool).await;
                    cache
                        .upstream
                        .lock()
                        .await
                        .insert(cache_key, (Instant::now(), info.clone()));
                    Some(info)
                }
            }
        } else {
            None
        };

        let latest = upstream.as_ref().and_then(|u| u.latest.clone());
        let update_available = compare_update(tool.check, version.as_deref(), latest.as_deref());
        let upgrade_hint = if update_available == Some(true) && !upgradeable {
            match tool.name.as_str() {
                "hf" => Some(HF_UPGRADE_HINT.to_owned()),
                "astrolabe" => Some(ASTROLABE_UPGRADE_HINT.to_owned()),
                "orca-server" => Some(ORCA_UPGRADE_HINT.to_owned()),
                _ => tool.install_hint.clone(),
            }
        } else {
            None
        };
        out.push(ToolStatus {
            name: tool.name,
            description: tool.description,
            program: tool.program,
            installed,
            resolved_path,
            version,
            check: tool.check.as_str(),
            repo: tool.repo,
            package: tool.package,
            install_hint: tool.install_hint,
            latest,
            published_at: upstream.as_ref().and_then(|u| u.published_at.clone()),
            upstream_url: upstream.as_ref().and_then(|u| u.url.clone()),
            update_available,
            update_error: upstream.as_ref().and_then(|u| u.error.clone()),
            upgradeable,
            upgrade_hint,
        });
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn registry_expands_overrides_and_contracts_cleanly() {
        let cfg = Config {
            tools: vec![
                ToolEntry {
                    name: "corona".into(),
                    program: None,
                    version_args: None,
                    description: None,
                    check: None,
                    repo: None,
                    package: None,
                    install_hint: None,
                    enabled: Some(false),
                },
                ToolEntry {
                    name: "hf".into(),
                    program: Some(PathBuf::from("/opt/hf")),
                    version_args: None,
                    description: None,
                    check: None,
                    repo: None,
                    package: None,
                    install_hint: None,
                    enabled: None,
                },
                ToolEntry {
                    name: "nvtop".into(),
                    program: None,
                    version_args: None,
                    description: Some("Interactive GPU monitor".into()),
                    check: Some(ToolCheckKind::GithubRelease),
                    repo: Some("Syllo/nvtop".into()),
                    package: None,
                    install_hint: Some("sudo apt install nvtop".into()),
                    enabled: None,
                },
            ],
            catalog: crate::config::CatalogConfig {
                hf_program: PathBuf::from("/opt/hf"),
                ..crate::config::CatalogConfig::default()
            },
            ..Config::default()
        };

        let reg = resolve_registry(&cfg);
        let names: Vec<&str> = reg.iter().map(|t| t.name.as_str()).collect();
        assert_eq!(
            names,
            vec!["flare", "astrolabe", "hf", "orca-server", "nvtop"]
        );
        assert_eq!(reg[0].check, ToolCheckKind::None);
        assert_eq!(reg[2].program, PathBuf::from("/opt/hf"));
        assert_eq!(reg[3].repo.as_deref(), Some("stablyai/orca"));
        assert_eq!(reg[4].repo.as_deref(), Some("Syllo/nvtop"));
    }

    #[test]
    fn orca_install_version_reads_version_file_and_dir_fallback() {
        let dir = std::env::temp_dir().join(format!("chaldea-orca-ver-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let install = dir.join("orca-server-0.1.9-linux-arm64");
        let bin_dir = install.join("bin");
        std::fs::create_dir_all(&bin_dir).unwrap();
        let bin = bin_dir.join("orca-ide");
        std::fs::write(&bin, "#!/bin/sh\n").unwrap();

        // Fallback to directory name when VERSION file is absent.
        assert_eq!(probe_orca_install_version(&bin).as_deref(), Some("0.1.9"));

        // Prefers explicit VERSION file when present.
        std::fs::write(install.join("VERSION"), "0.2.3+abc123\n").unwrap();
        assert_eq!(probe_orca_install_version(&bin).as_deref(), Some("0.2.3"));

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn semver_and_commit_update_comparison_works() {
        assert_eq!(extract_semver("huggingface_hub 2.4.0"), Some((2, 4, 0)));
        assert_eq!(extract_semver("v0.12.3"), Some((0, 12, 3)));
        assert_eq!(
            compare_update(ToolCheckKind::Pypi, Some("hf 2.4.0"), Some("2.5.1")),
            Some(true)
        );
        assert_eq!(
            compare_update(ToolCheckKind::Pypi, Some("hf 2.5.1"), Some("2.5.1")),
            Some(false)
        );
        assert_eq!(
            compare_update(
                ToolCheckKind::GithubCommit,
                Some("astrolabe 0.1.0 (abc1234)"),
                Some("abc1234")
            ),
            Some(false)
        );
        assert_eq!(
            compare_update(ToolCheckKind::None, Some("flare 0.0.0"), Some("0.5.1")),
            None
        );
        // Strip ANSI and pick real semver line from multi-line `hf version` and `corona --help`.
        assert_eq!(
            extract_version_line(
                "\x1b[32m✓ hf version\x1b[0m\nhuggingface_hub version: 1.2.3\n",
                ""
            ),
            Some("huggingface_hub version: 1.2.3".to_owned())
        );
        assert_eq!(
            extract_version_line(
                "corona 0.1.0 — Modular NVIDIA GPU dashboard\n\nUSAGE:\n",
                ""
            ),
            Some("corona 0.1.0".to_owned())
        );
    }
    #[test]
    fn hf_updater_requires_configured_program_inside_standalone_uv_or_pipx_install() {
        let root = std::env::temp_dir().join(format!(
            "chaldea-hf-updater-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = std::fs::remove_dir_all(&root);
        let home = root.join("home");
        let data_home = home.join(".local/share");
        let pipx_home = home.join(".local/pipx");
        let uv_tool_bin = data_home.join("uv/tools/huggingface-hub/bin/hf");
        let pipx_bin = pipx_home.join("venvs/huggingface-hub/bin/hf");
        let standalone_hf_bin = home.join(".hf-cli/venv/bin/hf");
        let other_bin = root.join("other/hf");
        let uv_bin = home.join(".local/bin/uv");
        let pipx_cli = home.join(".local/bin/pipx");
        std::fs::create_dir_all(pipx_cli.parent().unwrap()).unwrap();
        std::fs::write(&pipx_cli, b"#!/bin/sh\n").unwrap();
        for dir in [
            uv_tool_bin.parent().unwrap(),
            pipx_bin.parent().unwrap(),
            standalone_hf_bin.parent().unwrap(),
            other_bin.parent().unwrap(),
            uv_bin.parent().unwrap(),
        ] {
            std::fs::create_dir_all(dir).unwrap();
        }
        for bin in [
            &uv_tool_bin,
            &pipx_bin,
            &standalone_hf_bin,
            &other_bin,
            &uv_bin,
        ] {
            std::fs::write(bin, b"#!/bin/sh\n").unwrap();
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                std::fs::set_permissions(bin, std::fs::Permissions::from_mode(0o755)).unwrap();
            }
        }
        let (kind, updater) = detect_hf_updater(
            &uv_tool_bin,
            &home,
            &data_home,
            std::slice::from_ref(&pipx_home),
            &[],
        )
        .unwrap();
        assert_eq!(kind, HfUpdater::Uv);
        assert_eq!(updater, uv_bin);

        let (kind, updater) = detect_hf_updater(
            &pipx_bin,
            &home,
            &data_home,
            std::slice::from_ref(&pipx_home),
            &[],
        )
        .unwrap();
        assert_eq!(kind, HfUpdater::Pipx);
        assert_eq!(updater, pipx_cli);

        assert!(
            detect_hf_updater(
                &other_bin,
                &home,
                &data_home,
                std::slice::from_ref(&pipx_home),
                &[],
            )
            .is_none(),
            "hf binary outside uv/pipx installs must report not upgradeable"
        );
        let standalone_roots = resolve_hf_standalone_roots(&home, None);
        let (kind, updater) = detect_hf_updater(
            &standalone_hf_bin,
            &home,
            &data_home,
            &[],
            &standalone_roots,
        )
        .unwrap();
        assert_eq!(kind, HfUpdater::Standalone);
        assert_eq!(
            updater, standalone_hf_bin,
            "native `hf update` runs the hf CLI itself"
        );
        let cfg = Config {
            catalog: crate::config::CatalogConfig {
                hf_program: other_bin.clone(),
                ..crate::config::CatalogConfig::default()
            },
            ..Config::default()
        };
        let hf = resolve_registry(&cfg)
            .into_iter()
            .find(|t| t.name == "hf")
            .unwrap();
        assert_eq!(
            hf.program, other_bin,
            "hf registry entry must inspect catalog.hf_program, the binary downloads execute"
        );
        let _ = std::fs::remove_dir_all(&root);
    }
    #[test]
    fn tool_upgrade_slot_is_single_flight_per_tool_and_reports_busy_state() {
        let cache = ToolCache::default();
        assert!(!cache.is_tool_upgrading("hf"));
        let slot = ToolUpgradeSlot::acquire(&cache, "hf").expect("first slot");
        assert!(cache.is_tool_upgrading("hf"));
        let err = ToolUpgradeSlot::acquire(&cache, "hf")
            .err()
            .expect("second slot conflict");
        assert_eq!(err.0, axum::http::StatusCode::CONFLICT);
        assert!(err.1.contains("already in progress"));
        // A different tool may upgrade concurrently.
        let _other = ToolUpgradeSlot::acquire(&cache, "astrolabe").expect("other tool");
        drop(slot);
        assert!(!cache.is_tool_upgrading("hf"));
        assert!(cache.is_tool_upgrading("astrolabe"));
    }
    #[test]
    fn hf_upgrade_slot_refuses_active_download_and_resets() {
        let cache = ToolCache::default();
        let err = acquire_hf_upgrade_slot(&cache, || true)
            .err()
            .expect("active download must refuse");
        assert_eq!(err.0, axum::http::StatusCode::CONFLICT);
        assert!(
            !cache.is_tool_upgrading("hf"),
            "refusal must release the slot"
        );
        let slot = acquire_hf_upgrade_slot(&cache, || false).expect("idle download allows");
        assert!(cache.is_tool_upgrading("hf"));
        drop(slot);
        assert!(!cache.is_tool_upgrading("hf"));

        // [[tools]] override may adjust metadata but cannot re-diverge hf from catalog.hf_program.
        let root =
            std::env::temp_dir().join(format!("chaldea-tools-override-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).unwrap();
        let configured = root.join("configured-hf");
        let override_bin = root.join("override-hf");
        std::fs::write(&configured, b"#!/bin/sh\n").unwrap();
        std::fs::write(&override_bin, b"#!/bin/sh\n").unwrap();
        let cfg = Config {
            catalog: crate::config::CatalogConfig {
                hf_program: configured.clone(),
                ..crate::config::CatalogConfig::default()
            },
            tools: vec![ToolEntry {
                name: "hf".into(),
                program: Some(override_bin),
                version_args: None,
                description: None,
                check: None,
                repo: None,
                package: None,
                install_hint: None,
                enabled: None,
            }],
            ..Config::default()
        };
        let hf = resolve_registry(&cfg)
            .into_iter()
            .find(|t| t.name == "hf")
            .unwrap();
        assert_eq!(hf.program, configured);
        let _ = std::fs::remove_dir_all(&root);
    }
    #[test]
    fn hf_updater_paths_honor_xdg_and_pipx_home_with_both_pipx_defaults() {
        let home = Path::new("/home/operator");
        let (data_home, pipx_homes) = resolve_hf_updater_paths(home, None, None);
        assert_eq!(data_home, home.join(".local/share"));
        assert_eq!(
            pipx_homes,
            vec![home.join(".local/share/pipx"), home.join(".local/pipx")]
        );
        let xdg = home.join("custom-data");
        let (data_home, pipx_homes) = resolve_hf_updater_paths(home, Some(&xdg), None);
        assert_eq!(data_home, xdg);
        assert_eq!(pipx_homes[0], xdg.join("pipx"));
        let custom_pipx = home.join("pipx-env");
        let (_, pipx_homes) = resolve_hf_updater_paths(home, Some(&xdg), Some(&custom_pipx));
        assert_eq!(pipx_homes, vec![custom_pipx]);
    }

    #[test]
    fn native_updaters_require_minimum_versions_and_resolve_standalone_hf_home() {
        assert!(!astrolabe_native_update_supported(Some("astrolabe 0.1.1")));
        assert!(astrolabe_native_update_supported(Some("astrolabe 0.1.2")));
        assert!(astrolabe_native_update_supported(Some("astrolabe 0.1.7")));
        assert!(!astrolabe_native_update_supported(None));
        assert!(!hf_native_update_supported(Some("version: 1.9.2")));
        assert!(hf_native_update_supported(Some("version: 2.0.0")));
        assert!(hf_native_update_supported(Some("version: 2.4.0")));
        assert!(!hf_native_update_supported(None));

        let home = Path::new("/home/operator");
        assert_eq!(
            resolve_hf_standalone_roots(home, None),
            vec![PathBuf::from("/home/operator/.hf-cli")]
        );
        let hf_home = Path::new("/srv/hf-home");
        assert_eq!(
            resolve_hf_standalone_roots(home, Some(hf_home)),
            vec![
                PathBuf::from("/home/operator/.hf-cli"),
                PathBuf::from("/srv/hf-home/cli"),
            ]
        );
        // With HF_HOME set, the installer uses `$HF_HOME/cli`; the default `~/.hf-cli` is kept too.
        let hf_home = Path::new("/home/operator");
        assert_eq!(
            resolve_hf_standalone_roots(home, Some(hf_home)),
            vec![
                PathBuf::from("/home/operator/.hf-cli"),
                PathBuf::from("/home/operator/cli"),
            ]
        );
    }

    #[tokio::test]
    async fn astrolabe_native_update_runs_self_updater_instead_of_cargo() {
        let root = std::env::temp_dir().join(format!(
            "chaldea-astrolabe-update-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).unwrap();
        let bin = root.join("astrolabe");
        std::fs::write(
            &bin,
            "#!/bin/sh\n\
             if [ \"$1\" = \"--version\" ]; then echo \"astrolabe 0.1.6\"; exit 0; fi\n\
             if [ \"$1\" = \"update\" ]; then echo \"Updated Astrolabe v0.1.6 -> v0.1.7\"; exit 0; fi\n\
             exit 1\n",
        )
        .unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&bin, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
        let cfg = Config {
            astrolabe: crate::config::AstrolabeConfig {
                program: bin.clone(),
                ..crate::config::AstrolabeConfig::default()
            },
            ..Config::default()
        };
        let result = upgrade_tool(&cfg, &ToolCache::default(), "astrolabe", || false, None)
            .await
            .expect("native astrolabe update");
        assert_eq!(result.tool, "astrolabe");
        assert!(
            result.output.contains("Updated Astrolabe v0.1.6 -> v0.1.7"),
            "{}",
            result.output
        );
        assert_eq!(result.previous_version.as_deref(), Some("astrolabe 0.1.6"));
        let _ = std::fs::remove_dir_all(&root);
    }
}
