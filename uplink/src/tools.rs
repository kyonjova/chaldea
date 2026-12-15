//! Extensible companion-tool registry and on-demand upstream update checks (`GET /api/tools`).
//!
//! Ships built-in defaults (`flare`, `astrolabe`, `hf`, `corona`) that users can expand,
//! override, or hide via `[[tools]]` entries in `uplink.toml`. Custom self-built `flare`
//! skips upstream update checks by default (`check = "none"`).

use std::collections::{BTreeSet, HashMap};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, Ordering};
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
    orca_upgrading: AtomicBool,
    tool_upgrading: std::sync::Mutex<BTreeSet<String>>,
}

const HF_UPGRADE_HINT: &str = "uv tool upgrade huggingface_hub  # or: pipx upgrade huggingface_hub";
const ASTROLABE_UPGRADE_HINT: &str =
    "cargo install --git https://github.com/original-el8/astrolabe --force";
const ORCA_UPGRADE_HINT: &str = "orca-update-server --yes";
const ASTROLABE_REPO_URL: &str = "https://github.com/original-el8/astrolabe";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum HfUpdater {
    Uv,
    Pipx,
}

fn find_hf_updater() -> Option<(HfUpdater, PathBuf)> {
    let home = crate::util::home_dir();
    let data_home = std::env::var_os("XDG_DATA_HOME")
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
        .unwrap_or_else(|| home.join(".local/share"));
    let uv_bin = find_on_path(Path::new("uv")).or_else(|| {
        let p = home.join(".local/bin/uv");
        p.is_file().then_some(p)
    });
    if let Some(bin) = uv_bin {
        let tools_dir = data_home.join("uv/tools");
        if tools_dir.join("huggingface-hub").is_dir() || tools_dir.join("huggingface_hub").is_dir()
        {
            return Some((HfUpdater::Uv, bin));
        }
    }
    let pipx_home = std::env::var_os("PIPX_HOME")
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
        .unwrap_or_else(|| home.join(".local/pipx"));
    if pipx_home.join("venvs/huggingface-hub").is_dir()
        || pipx_home.join("venvs/huggingface_hub").is_dir()
    {
        let pipx_bin = find_on_path(Path::new("pipx")).or_else(|| {
            let p = home.join(".local/bin/pipx");
            p.is_file().then_some(p)
        });
        if let Some(bin) = pipx_bin {
            return Some((HfUpdater::Pipx, bin));
        }
    }
    None
}

fn find_cargo_updater() -> Option<(PathBuf, PathBuf)> {
    let home = crate::util::home_dir();
    let cargo_bin = find_on_path(Path::new("cargo")).or_else(|| {
        let p = home.join(".cargo/bin/cargo");
        p.is_file().then_some(p)
    })?;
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
                program: PathBuf::from("hf"),
                version_args: vec!["version".into()],
                description: "Hugging Face Hub CLI for model checkpoint & core downloads".into(),
                check: ToolCheckKind::Pypi,
                repo: None,
                package: Some("huggingface-hub".into()),
                install_hint: Some("curl -LsSf https://hf.co/cli/install.sh | bash -s".into()),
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

/// Run the allowlisted `orca-update-server --yes` helper with bounded output and process-group
/// timeout cleanup. Single-flight guarded via `ToolCache::orca_upgrading`.
pub async fn upgrade_orca_server(
    config: &Config,
    cache: &ToolCache,
    service_hint: Option<OrcaUpgradeHint>,
) -> Result<ToolUpgradeResult, (axum::http::StatusCode, String)> {
    use axum::http::StatusCode;
    let Some(orca_tool) = resolve_registry(config)
        .into_iter()
        .find(|t| t.name.eq_ignore_ascii_case("orca-server"))
    else {
        return Err((
            StatusCode::BAD_REQUEST,
            "orca-server companion tool is disabled in uplink.toml".to_owned(),
        ));
    };
    let Some(updater) = find_orca_updater() else {
        return Err((
            StatusCode::NOT_FOUND,
            "orca-update-server helper not found in ~/.local/bin or PATH (install from uplink/examples/orca-mgmt/)"
                .to_owned(),
        ));
    };
    if cache
        .orca_upgrading
        .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
        .is_err()
    {
        return Err((
            StatusCode::CONFLICT,
            "an orca-server upgrade is already in progress".to_owned(),
        ));
    }
    struct ResetGuard<'a>(&'a AtomicBool);
    impl Drop for ResetGuard<'_> {
        fn drop(&mut self) {
            self.0.store(false, Ordering::Release);
        }
    }
    let _guard = ResetGuard(&cache.orca_upgrading);

    let prev_ver = resolve_orca_bin_path(&orca_tool.program)
        .as_deref()
        .and_then(probe_orca_install_version);

    let mut cmd = Command::new(&updater);
    cmd.arg("--yes").env("NO_COLOR", "1").env("TERM", "dumb");
    if orca_tool.program.components().count() > 1 {
        cmd.env("ORCA_BIN_LINK", &orca_tool.program);
    }
    if let Some(hint) = service_hint {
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

    const UPGRADE_TIMEOUT: Duration = Duration::from_secs(180);
    const MAX_UPGRADE_OUTPUT: usize = 64 * 1024;
    let outcome = crate::proc_runner::run_bounded_output(cmd, UPGRADE_TIMEOUT, MAX_UPGRADE_OUTPUT)
        .await
        .map_err(|e| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("failed to launch orca-update-server: {e}"),
            )
        })?;

    let out = match outcome {
        crate::proc_runner::BoundedOutcome::Exited(o) => o,
        crate::proc_runner::BoundedOutcome::TimedOut => {
            return Err((
                StatusCode::GATEWAY_TIMEOUT,
                format!(
                    "orca-update-server timed out after {}s",
                    UPGRADE_TIMEOUT.as_secs()
                ),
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
                format!("orca-update-server exited with {}", out.status)
            } else {
                format!("orca-update-server failed ({}): {snippet}", out.status)
            },
        ));
    }

    // Clear cached upstream release info so the next check reflects fresh state.
    {
        let mut guard = cache.upstream.lock().await;
        guard.retain(|k, _| !k.starts_with("orca-server:"));
    }

    let new_ver = resolve_orca_bin_path(&orca_tool.program)
        .as_deref()
        .and_then(probe_orca_install_version);

    Ok(ToolUpgradeResult {
        tool: "orca-server".to_owned(),
        previous_version: prev_ver,
        new_version: new_ver,
        output: combined,
    })
}

/// Acquire a per-tool single-flight upgrade slot. Returns `Err(409)` if an upgrade of that tool
/// is already in progress.
struct ToolUpgradeSlot<'a> {
    cache: &'a ToolCache,
    name: String,
}

impl<'a> ToolUpgradeSlot<'a> {
    fn acquire(
        cache: &'a ToolCache,
        name: &str,
        label: &str,
    ) -> Result<Self, (axum::http::StatusCode, String)> {
        let mut set = cache
            .tool_upgrading
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if !set.insert(name.to_owned()) {
            return Err((
                axum::http::StatusCode::CONFLICT,
                format!("a {label} upgrade is already in progress"),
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
    updater: &Path,
    args: &[&str],
    label: &str,
    timeout: Duration,
) -> Result<String, (axum::http::StatusCode, String)> {
    use axum::http::StatusCode;
    let mut cmd = Command::new(updater);
    cmd.args(args)
        .stdin(Stdio::null())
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

/// Run an allowlisted, non-interactive companion-tool upgrade (`hf` or `astrolabe`).
/// `orca-server` keeps its dedicated helper path ([`upgrade_orca_server`]).
pub async fn upgrade_tool(
    config: &Config,
    cache: &ToolCache,
    name: &str,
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
        "hf" => {
            let Some((kind, updater)) = find_hf_updater() else {
                return Err((
                    StatusCode::BAD_REQUEST,
                    format!(
                        "no allowlisted non-interactive updater detected for hf (expected a uv or pipx install); upgrade manually with: {HF_UPGRADE_HINT}"
                    ),
                ));
            };
            let _slot = ToolUpgradeSlot::acquire(cache, "hf", "hf")?;
            let prev_ver = probe_version(&tool.program, &tool.version_args).await;
            let args: &[&str] = match kind {
                HfUpdater::Uv => &["tool", "upgrade", "huggingface_hub"],
                HfUpdater::Pipx => &["upgrade", "huggingface_hub"],
            };
            let label = match kind {
                HfUpdater::Uv => "uv tool upgrade huggingface_hub",
                HfUpdater::Pipx => "pipx upgrade huggingface_hub",
            };
            let output =
                run_allowlisted_upgrade(&updater, args, label, Duration::from_secs(180)).await?;
            {
                let mut guard = cache.upstream.lock().await;
                guard.retain(|k, _| !k.starts_with("hf:"));
            }
            let new_ver = probe_version(&tool.program, &tool.version_args).await;
            Ok(ToolUpgradeResult {
                tool: "hf".to_owned(),
                previous_version: prev_ver,
                new_version: new_ver,
                output,
            })
        }
        "astrolabe" => {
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
                        "astrolabe at '{}' is not a cargo-installed binary; upgrade manually with: {ASTROLABE_UPGRADE_HINT}",
                        tool.program.display()
                    ),
                ));
            }
            let _slot = ToolUpgradeSlot::acquire(cache, "astrolabe", "astrolabe")?;
            let prev_ver = probe_version(&tool.program, &tool.version_args).await;
            let args = ["install", "--git", ASTROLABE_REPO_URL, "--force"];
            let output = run_allowlisted_upgrade(
                &cargo,
                &args,
                "cargo install astrolabe",
                Duration::from_secs(600),
            )
            .await?;
            {
                let mut guard = cache.upstream.lock().await;
                guard.retain(|k, _| !k.starts_with("astrolabe:"));
            }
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
            find_hf_updater().is_some()
        } else if tool.name.eq_ignore_ascii_case("astrolabe") {
            astrolabe_cargo_installed(&tool.program)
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
}
