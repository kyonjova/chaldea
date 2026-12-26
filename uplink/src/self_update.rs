//! `chaldea update`: git-checkout rebuild or SHA-256-verified GitHub Release binary self-update.

use std::fs;
use std::path::{Path, PathBuf};
use std::time::Duration;

use serde::Deserialize;
use sha2::{Digest, Sha256};

use crate::Failure;
use crate::cli::UpdateArgs;

const DEFAULT_RELEASE_REPO: &str = match option_env!("CHALDEA_RELEASE_REPO") {
    Some(r) if !r.is_empty() => r,
    _ => "kyonjova/chaldea",
};
const MAX_RELEASE_METADATA_BYTES: usize = 256 * 1024;
const MAX_RELEASE_CHECKSUM_BYTES: usize = 64 * 1024;
const MAX_RELEASE_TARBALL_BYTES: usize = 64 * 1024 * 1024;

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

fn resolve_install_target_for(
    exe: Option<&Path>,
    repo: Option<&Path>,
    default_local: PathBuf,
) -> PathBuf {
    if let Some(exe) = exe {
        if let Some(r) = repo {
            let workspace_target = r.join("target");
            let legacy_target = r.join("uplink/target");
            // If invoked directly from a workspace or legacy Cargo target directory,
            // install to `~/.local/bin/chaldea`; otherwise atomically replace the
            // installed executable in-place.
            if !exe.starts_with(&workspace_target) && !exe.starts_with(&legacy_target) {
                return exe.to_path_buf();
            }
        } else {
            return exe.to_path_buf();
        }
    }
    default_local
}

fn resolve_install_target(repo: Option<&Path>) -> PathBuf {
    let default_local = std::env::var_os("HOME")
        .map(|h| PathBuf::from(h).join(".local/bin/chaldea"))
        .unwrap_or_else(|| PathBuf::from("/usr/local/bin/chaldea"));
    let exe = std::env::current_exe().ok();
    resolve_install_target_for(exe.as_deref(), repo, default_local)
}

pub(crate) fn text_mentions_legacy_defaults(text: &str) -> bool {
    if text.contains("data/projects/hyperflare-") || text.contains("data/projects/ComfyUI") {
        return true;
    }
    let mut rest = text;
    while let Some(idx) = rest.find("flare-cores") {
        if !rest[..idx].ends_with("hyperflare/") {
            return true;
        }
        rest = &rest[idx + "flare-cores".len()..];
    }
    false
}

const LEGACY_FLARE_PATHS: [(&str, &str); 3] = [
    (
        "data/projects/hyperflare-inference",
        "hyperflare/repos/hyperflare-inference",
    ),
    (
        "data/projects/hyperflare-recipes",
        "hyperflare/repos/hyperflare-recipes",
    ),
    (
        "data/projects/hyperflare-diffusion-recipes",
        "hyperflare/repos/hyperflare-diffusion-recipes",
    ),
];
const LEGACY_CORES_DIR: &str = "flare-cores";
const CURRENT_CORES_DIR: &str = "hyperflare/flare-cores";
const LEGACY_COMFY_DIR: &str = "data/projects/ComfyUI";
const CURRENT_COMFY_DIR: &str = "ComfyUI";

fn expand_home(raw: &str, home: &Path) -> PathBuf {
    let trimmed = raw.trim();
    if trimmed == "~" {
        home.to_path_buf()
    } else if let Some(rest) = trimmed.strip_prefix("~/") {
        home.join(rest)
    } else {
        PathBuf::from(trimmed)
    }
}

fn configured_legacy_path(raw: &str, legacy_rel: &str, home: &Path) -> bool {
    expand_home(raw, home) == home.join(legacy_rel)
}

fn configured_default_path_needs_migration(
    raw: &str,
    legacy_rel: &str,
    current_rel: &str,
    home: &Path,
) -> bool {
    if configured_legacy_path(raw, legacy_rel, home) {
        return true;
    }
    expand_home(raw, home) == home.join(current_rel)
        && home.join(legacy_rel).exists()
        && !home.join(current_rel).exists()
}

fn hardcoded_comfy_legacy(raw: &str, home: &Path) -> bool {
    let expanded = expand_home(raw, home);
    let legacy = home.join(LEGACY_COMFY_DIR);
    expanded == legacy || expanded.starts_with(&legacy)
}

/// Whether a pre-v1.2.0 configuration, persisted Flare-update target, or on-disk checkout
/// still uses the moved default paths. Parsed configuration values are compared as paths;
/// comments and explicitly configured custom paths do not trigger warnings.
pub(crate) fn legacy_path_migration_detected(
    config_dir: &Path,
    state_dir: &Path,
    home: &Path,
) -> bool {
    let mut migrate_paths = false;
    if let Ok(config) = crate::config::Config::load(config_dir) {
        let flare_values = [
            (&config.flare_update.core_dir, LEGACY_FLARE_PATHS[0]),
            (&config.flare_update.recipes_dir, LEGACY_FLARE_PATHS[1]),
            (
                &config.flare_update.diffusion_recipes_dir,
                LEGACY_FLARE_PATHS[2],
            ),
        ];
        for (value, (legacy, current)) in flare_values {
            migrate_paths |= configured_default_path_needs_migration(value, legacy, current, home);
        }
        match &config.catalog.cores_dir {
            Some(dir) => {
                migrate_paths |=
                    configured_legacy_path(&dir.to_string_lossy(), LEGACY_CORES_DIR, home);
            }
            None => {
                migrate_paths |=
                    home.join(LEGACY_CORES_DIR).exists() && !home.join(CURRENT_CORES_DIR).exists();
            }
        }
        let mut comfy_explicit = false;
        if let Some(comfy) = &config.comfy {
            let paths = [comfy.start.iter(), comfy.stop.iter()];
            for words in paths {
                for word in words {
                    comfy_explicit = true;
                    migrate_paths |= hardcoded_comfy_legacy(word, home);
                }
            }
            for path in [&comfy.log, &comfy.pid_file].into_iter().flatten() {
                comfy_explicit = true;
                migrate_paths |= hardcoded_comfy_legacy(&path.to_string_lossy(), home);
            }
        }
        for service in &config.services {
            for word in service.start.iter().chain(service.stop.iter()) {
                migrate_paths |= hardcoded_comfy_legacy(word, home);
            }
            for path in [&service.log, &service.pid_file].into_iter().flatten() {
                migrate_paths |= hardcoded_comfy_legacy(&path.to_string_lossy(), home);
            }
        }
        if !comfy_explicit
            && home.join(LEGACY_COMFY_DIR).exists()
            && !home.join(CURRENT_COMFY_DIR).exists()
        {
            migrate_paths = true;
        }
    }

    if let Ok(text) = fs::read_to_string(state_dir.join("flare-update.json"))
        && let Ok(value) = serde_json::from_str::<serde_json::Value>(&text)
    {
        for (key, legacy, current) in [
            ("core_dir", LEGACY_FLARE_PATHS[0].0, LEGACY_FLARE_PATHS[0].1),
            (
                "recipes_dir",
                LEGACY_FLARE_PATHS[1].0,
                LEGACY_FLARE_PATHS[1].1,
            ),
            (
                "diffusion_recipes_dir",
                LEGACY_FLARE_PATHS[2].0,
                LEGACY_FLARE_PATHS[2].1,
            ),
        ] {
            if let Some(path) = value.get(key).and_then(serde_json::Value::as_str) {
                migrate_paths |=
                    configured_default_path_needs_migration(path, legacy, current, home);
            }
        }
    }
    migrate_paths
}

/// Whether the installed Flare-update helper still embeds the pre-v1.2.0 default paths.
pub(crate) fn flare_update_helper_outdated(home: &Path) -> bool {
    fs::read_to_string(home.join(".local/bin/chaldea-flare-update"))
        .map(|text| text_mentions_legacy_defaults(&text))
        .unwrap_or(false)
}

/// Warn when a pre-v1.2.0 configuration, persisted Flare-update target, installed helper,
/// or on-disk checkout still uses the moved default paths.
fn legacy_default_path_warnings(config_dir: &Path, home: &Path) -> Vec<String> {
    let state_dir = crate::config::state_directory_for(Some(config_dir));
    let migrate_paths = legacy_path_migration_detected(config_dir, &state_dir, home);
    let helper_outdated = flare_update_helper_outdated(home);
    if !migrate_paths && !helper_outdated {
        return Vec::new();
    }

    let mut lines = vec![
        "⚠ Default paths moved in v1.2.0 (update before the next Fleet HyperFlare Update):"
            .to_owned(),
        "  • HyperFlare repos: ~/data/projects/hyperflare-* -> ~/hyperflare/repos/hyperflare-*"
            .to_owned(),
        "  • FLARE cores:      ~/flare-cores -> ~/hyperflare/flare-cores".to_owned(),
        "  • ComfyUI:          ~/data/projects/ComfyUI -> ~/ComfyUI".to_owned(),
    ];
    if helper_outdated {
        lines.push(
            "  Installed chaldea-flare-update still uses legacy defaults; refresh it with `chaldea doctor --fix`."
                .to_owned(),
        );
    }
    lines.extend([
        "  If you use the up-to-date chaldea-flare-update helper, move your checkouts or set"
            .to_owned(),
        "  [flare_update] / [catalog] / [comfy] paths to the new locations, then run".to_owned(),
        "  `chaldea doctor --fix` to refresh helper scripts.".to_owned(),
    ]);
    lines
}

fn post_update_hints(config_dir: &Path) -> Vec<String> {
    if config_dir.join("uplink.toml").is_file() {
        let mut lines = legacy_default_path_warnings(config_dir, &crate::util::home_dir());
        lines.extend([
            "Next steps:".to_owned(),
            "  • Review new optional features (non-destructive):  chaldea init".to_owned(),
            "  • Verify config & sync helper scripts/sudoers:     chaldea doctor  (or `chaldea doctor --fix`)"
                .to_owned(),
        ]);
        lines
    } else {
        vec![
            "Next steps:".to_owned(),
            "  • Create initial configuration:                    chaldea init".to_owned(),
            "  • Verify environment:                              chaldea doctor".to_owned(),
        ]
    }
}

fn release_arch_label() -> Result<&'static str, Failure> {
    #[cfg(all(target_os = "linux", target_arch = "aarch64"))]
    {
        Ok("linux-arm64")
    }
    #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
    {
        Ok("linux-x86_64")
    }
    #[cfg(not(any(
        all(target_os = "linux", target_arch = "aarch64"),
        all(target_os = "linux", target_arch = "x86_64")
    )))]
    {
        Err("prebuilt release binaries are only published for linux-arm64 and linux-x86_64; pass `--repo <DIR>` to build from source".into())
    }
}

fn is_safe_repo_segment(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 100
        && !s.starts_with('.')
        && !s.starts_with('-')
        && !s.contains("..")
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b'_'))
}

fn validate_github_repo(raw: &str) -> Result<String, Failure> {
    let trimmed = raw.trim().trim_matches('/');
    let Some((owner, name)) = trimmed.split_once('/') else {
        return Err(format!("invalid --github-repo '{raw}' (expected OWNER/REPO)").into());
    };
    if name.contains('/') || !is_safe_repo_segment(owner) || !is_safe_repo_segment(name) {
        return Err(format!("invalid --github-repo '{raw}' (expected OWNER/REPO)").into());
    }
    Ok(format!("{owner}/{name}"))
}

fn validate_release_tag(raw: &str) -> Result<String, Failure> {
    let trimmed = raw.trim();
    if trimmed.len() < 2
        || trimmed.len() > 64
        || !trimmed.starts_with('v')
        || trimmed.contains("..")
        || !trimmed
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b'_'))
    {
        return Err(format!("invalid release tag '{raw}' (expected e.g. v1.0.0)").into());
    }
    Ok(trimmed.to_owned())
}

fn is_same_release_version(current_pkg_version: &str, release_tag: &str) -> bool {
    let cur = current_pkg_version.trim().trim_start_matches('v');
    let tag = release_tag.trim().trim_start_matches('v');
    !cur.is_empty() && cur == tag
}

fn parse_sha256_for_asset(text: &str, asset_name: &str) -> Option<String> {
    for line in text.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        let mut parts = trimmed.split_whitespace();
        let Some(hash) = parts.next() else { continue };
        if hash.len() != 64 || !hash.bytes().all(|b| b.is_ascii_hexdigit()) {
            continue;
        }
        let name = parts
            .next()
            .map(|n| n.trim_start_matches('*').rsplit('/').next().unwrap_or(n));
        if name.is_none() || name == Some(asset_name) {
            return Some(hash.to_ascii_lowercase());
        }
    }
    None
}

fn sha256_hex(bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    let mut out = String::with_capacity(64);
    for b in digest {
        use std::fmt::Write as _;
        let _ = write!(&mut out, "{b:02x}");
    }
    out
}

#[derive(Deserialize)]
struct GitHubRelease {
    tag_name: String,
    #[serde(default)]
    assets: Vec<GitHubAsset>,
}

#[derive(Deserialize)]
struct GitHubAsset {
    name: String,
    browser_download_url: String,
}

async fn fetch_https_bytes(
    client: &reqwest::Client,
    url: &str,
    max_bytes: usize,
) -> Result<Vec<u8>, Failure> {
    if !url.starts_with("https://") {
        return Err(format!("refusing non-HTTPS release URL: {url}").into());
    }
    let mut resp = client
        .get(url)
        .header(reqwest::header::USER_AGENT, "chaldea-self-update")
        .header(reqwest::header::ACCEPT, "application/vnd.github+json")
        .send()
        .await
        .map_err(|e| format!("request to {url} failed: {e}"))?;
    if !resp.status().is_success() {
        return Err(format!("GET {url} returned HTTP {}", resp.status()).into());
    }
    if let Some(len) = resp.content_length()
        && len as usize > max_bytes
    {
        return Err(format!("download from {url} exceeds {max_bytes} byte limit").into());
    }
    let mut out = Vec::new();
    while let Some(chunk) = resp
        .chunk()
        .await
        .map_err(|e| format!("error reading {url}: {e}"))?
    {
        if out.len().saturating_add(chunk.len()) > max_bytes {
            return Err(format!("download from {url} exceeded {max_bytes} byte limit").into());
        }
        out.extend_from_slice(&chunk);
    }
    Ok(out)
}

/// Verify that an existing install destination is owned by the current effective UID before
/// overwriting it, refusing to replace a binary owned by another user/UID.
fn verify_install_dest_ownership(install_dest: &Path, euid: u32) -> Result<(), Failure> {
    use std::os::unix::fs::MetadataExt;
    match fs::metadata(install_dest) {
        Ok(meta) if meta.uid() != euid => Err(format!(
            "refusing to overwrite {}: owned by uid {}, current euid is {}",
            install_dest.display(),
            meta.uid(),
            euid
        )
        .into()),
        Ok(_) => Ok(()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(format!(
            "cannot inspect existing install target {}: {e}",
            install_dest.display()
        )
        .into()),
    }
}

fn current_euid() -> u32 {
    unsafe { libc::geteuid() }
}

fn finish_install(
    config_dir: &Path,
    install_dest: &Path,
    bin_bytes: &[u8],
    no_restart: bool,
) -> Result<(), Failure> {
    verify_install_dest_ownership(install_dest, current_euid())?;
    // Atomic O_EXCL sibling write + 0755 + rename so replacing a running binary never hits ETXTBSY.
    crate::config::write_atomic_bytes_mode(install_dest, bin_bytes, 0o755, false)
        .map_err(|e| format!("failed installing {}: {e}", install_dest.display()))?;
    println!("Installed: {}", install_dest.display());

    let mut restarted = false;
    if !no_restart {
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

    let _ = std::process::Command::new(install_dest)
        .arg("--version")
        .status();
    if restarted {
        let _ = std::process::Command::new(install_dest)
            .args(["uplink", "status"])
            .status();
    }
    println!();
    for line in post_update_hints(config_dir) {
        println!("{line}");
    }
    Ok(())
}

/// Whether a git-mode update must verify ownership of the install destination before touching
/// the checkout: any pending upstream commits or any build/install (force or version mismatch).
/// The only skip is the true no-op case where the checkout is already at upstream and the
/// installed binary already matches HEAD.
fn git_update_requires_ownership_check(
    head_full: &str,
    upstream: &str,
    version_noop: bool,
) -> bool {
    head_full != upstream || !version_noop
}

fn run_git_update(config_dir: &Path, repo: &Path, args: &UpdateArgs) -> Result<(), Failure> {
    let before_sha = git_output(repo, &["rev-parse", "--short", "HEAD"])?;
    println!("Chaldea repo: {} (HEAD {})", repo.display(), before_sha);

    let dirty = !git_output(repo, &["status", "--porcelain"])?.is_empty();
    if dirty && !args.allow_dirty {
        return Err(
            "git working tree has uncommitted changes; commit/stash them or pass `--allow-dirty` to rebuild local changes."
                .into(),
        );
    }

    let install_dest = resolve_install_target(Some(repo));
    let current_ver = env!("CHALDEA_VERSION");
    let is_version_noop = |sha: &str| !args.force && current_ver.contains(sha);

    let after_sha = if dirty {
        println!("Working tree is dirty (--allow-dirty); skipping git pull.");
        verify_install_dest_ownership(&install_dest, current_euid())?;
        before_sha.clone()
    } else {
        println!("Fetching latest from origin...");
        let fetch = std::process::Command::new("git")
            .arg("-C")
            .arg(repo)
            .args(["fetch", "--quiet"])
            .status()?;
        if !fetch.success() {
            return Err("git fetch failed".into());
        }
        let upstream = git_output(repo, &["rev-parse", "@{u}"])?;
        let head_full = git_output(repo, &["rev-parse", "HEAD"])?;
        let version_noop = is_version_noop(&before_sha);
        // Refuse a foreign-owned destination before advancing the checkout, except for the
        // true no-op case (already at upstream and already installed at that version).
        if git_update_requires_ownership_check(&head_full, &upstream, version_noop) {
            verify_install_dest_ownership(&install_dest, current_euid())?;
        }
        if head_full != upstream {
            let merge = std::process::Command::new("git")
                .arg("-C")
                .arg(repo)
                .args(["merge", "--ff-only", "@{u}"])
                .status()?;
            if !merge.success() {
                return Err("git merge --ff-only failed".into());
            }
        }
        git_output(repo, &["rev-parse", "--short", "HEAD"])?
    };

    if !dirty && before_sha == after_sha && is_version_noop(&after_sha) {
        println!("Already up to date at {after_sha} (pass `--force` to rebuild anyway).");
        let _ = std::process::Command::new(&install_dest)
            .arg("--version")
            .status();
        return Ok(());
    }

    if before_sha != after_sha {
        println!("Updated git HEAD: {before_sha} -> {after_sha}");
    }

    let manifest = repo.join("Cargo.toml");
    let target_dir = repo.join("target");
    println!("Building release binary ({})...", manifest.display());
    let build_status = std::process::Command::new("cargo")
        .args(["build", "--release", "--locked", "--manifest-path"])
        .arg(&manifest)
        .args(["-p", "chaldea-uplink", "--target-dir"])
        .arg(&target_dir)
        .status()?;
    if !build_status.success() {
        return Err("cargo build --release --locked failed".into());
    }

    let built_bin = target_dir.join("release/chaldea");
    if !built_bin.is_file() {
        return Err(format!("expected built binary at {}", built_bin.display()).into());
    }
    let bin_bytes = fs::read(&built_bin)?;
    finish_install(config_dir, &install_dest, &bin_bytes, args.no_restart)
}

fn run_release_update(config_dir: &Path, args: &UpdateArgs) -> Result<(), Failure> {
    let arch = release_arch_label()?;
    let env_repo = std::env::var("CHALDEA_RELEASE_REPO")
        .ok()
        .filter(|s| !s.trim().is_empty());
    let repo_slug = validate_github_repo(
        args.github_repo
            .as_deref()
            .or(env_repo.as_deref())
            .unwrap_or(DEFAULT_RELEASE_REPO),
    )?;
    let requested_tag = match args.version.as_deref() {
        Some(v) => Some(validate_release_tag(v)?),
        None => None,
    };

    let api_url = match &requested_tag {
        Some(tag) => format!("https://api.github.com/repos/{repo_slug}/releases/tags/{tag}"),
        None => format!("https://api.github.com/repos/{repo_slug}/releases/latest"),
    };
    println!("Checking GitHub Releases ({repo_slug}, {arch})...");

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|e| format!("failed to create async runtime: {e}"))?;

    let client = reqwest::Client::builder()
        .https_only(true)
        .connect_timeout(Duration::from_secs(15))
        .timeout(Duration::from_secs(120))
        .redirect(reqwest::redirect::Policy::limited(5))
        .build()
        .map_err(|e| format!("failed to initialize HTTPS client: {e}"))?;

    let install_dest = resolve_install_target(None);
    let (release_tag, tarball_bytes, expected_sha, tarball_name) = rt.block_on(async {
        let meta_bytes = fetch_https_bytes(&client, &api_url, MAX_RELEASE_METADATA_BYTES).await?;
        let release: GitHubRelease = serde_json::from_slice(&meta_bytes)
            .map_err(|e| format!("invalid GitHub release JSON: {e}"))?;
        let tag = validate_release_tag(&release.tag_name)?;
        if !args.force && is_same_release_version(env!("CARGO_PKG_VERSION"), &tag) {
            return Ok::<_, Failure>((tag, Vec::new(), String::new(), String::new()));
        }
        verify_install_dest_ownership(&install_dest, current_euid())?;
        let tarball_name = format!("chaldea-{tag}-{arch}.tar.gz");
        let sha_name = format!("{tarball_name}.sha256");

        let tarball_asset = release
            .assets
            .iter()
            .find(|a| a.name == tarball_name)
            .ok_or_else(|| {
                format!("release {tag} does not publish asset '{tarball_name}' for {arch}")
            })?;
        let sha_asset = release
            .assets
            .iter()
            .find(|a| a.name == sha_name || a.name == "SHA256SUMS.txt")
            .ok_or_else(|| {
                format!(
                    "release {tag} is missing required SHA-256 checksum asset ('{sha_name}' or 'SHA256SUMS.txt'); refusing unverified download"
                )
            })?;

        println!("Downloading {tarball_name} ({tag})...");
        let sha_bytes = fetch_https_bytes(
            &client,
            &sha_asset.browser_download_url,
            MAX_RELEASE_CHECKSUM_BYTES,
        )
        .await?;
        let sha_text = std::str::from_utf8(&sha_bytes)
            .map_err(|_| "checksum file is not valid UTF-8")?;
        let expected_sha = parse_sha256_for_asset(sha_text, &tarball_name).ok_or_else(|| {
            format!(
                "checksum file '{}' does not contain a valid SHA-256 entry for '{tarball_name}'",
                sha_asset.name
            )
        })?;

        let tarball_bytes = fetch_https_bytes(
            &client,
            &tarball_asset.browser_download_url,
            MAX_RELEASE_TARBALL_BYTES,
        )
        .await?;
        Ok((tag, tarball_bytes, expected_sha, tarball_name))
    })?;

    if tarball_bytes.is_empty() {
        println!(
            "Already up to date at {release_tag} (pass `--force` to re-download and reinstall)."
        );
        let _ = std::process::Command::new(&install_dest)
            .arg("--version")
            .status();
        return Ok(());
    }

    let actual_sha = sha256_hex(&tarball_bytes);
    if actual_sha != expected_sha {
        return Err(format!(
            "SHA-256 verification failed for {tarball_name}: expected {expected_sha}, got {actual_sha}"
        )
        .into());
    }
    println!("Verified SHA-256: {actual_sha}");

    let tmp_dir = std::env::temp_dir().join(format!(
        "chaldea-release-update-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos())
    ));
    let extract_res = (|| -> Result<Vec<u8>, Failure> {
        crate::config::ensure_private_dir_0700(&tmp_dir)?;
        let tar_path = tmp_dir.join(&tarball_name);
        crate::config::write_atomic_bytes_0600(&tar_path, &tarball_bytes)?;
        let status = std::process::Command::new("tar")
            .args(["--no-same-owner", "--no-same-permissions", "-xzf"])
            .arg(&tar_path)
            .arg("-C")
            .arg(&tmp_dir)
            .arg("chaldea")
            .status()?;
        if !status.success() {
            return Err(format!("tar extraction failed for {tarball_name}").into());
        }
        let extracted = tmp_dir.join("chaldea");
        let meta = fs::symlink_metadata(&extracted)
            .map_err(|e| format!("extracted chaldea binary missing: {e}"))?;
        if meta.file_type().is_symlink() || !meta.is_file() {
            return Err(
                "refusing to install non-regular or symlinked chaldea binary from release tarball"
                    .into(),
            );
        }
        let bytes = fs::read(&extracted)?;
        if !bytes.starts_with(b"\x7fELF") {
            return Err("extracted chaldea binary failed ELF header check".into());
        }
        Ok(bytes)
    })();
    let _ = fs::remove_dir_all(&tmp_dir);
    let bin_bytes = extract_res?;

    finish_install(config_dir, &install_dest, &bin_bytes, args.no_restart)
}

pub(crate) fn run_self_update(config_dir: &Path, args: UpdateArgs) -> Result<(), Failure> {
    if args.repo.is_some() && (args.release || args.version.is_some()) {
        return Err("`--repo` cannot be combined with `--release` or `--version`".into());
    }

    if args.release || args.version.is_some() {
        return run_release_update(config_dir, &args);
    }

    if let Some(explicit) = args.repo.as_deref() {
        let repo = find_chaldea_repo(Some(explicit))?;
        return run_git_update(config_dir, &repo, &args);
    }

    match find_chaldea_repo(None) {
        Ok(repo) => run_git_update(config_dir, &repo, &args),
        Err(_) => {
            println!("No local Chaldea git checkout found; falling back to GitHub Releases...");
            run_release_update(config_dir, &args)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_update_args(repo: Option<PathBuf>) -> UpdateArgs {
        UpdateArgs {
            repo,
            release: false,
            version: None,
            github_repo: None,
            allow_dirty: false,
            force: false,
            no_restart: true,
        }
    }

    #[test]
    fn self_update_rejects_dirty_repo_and_non_git_directory() {
        let dir = std::env::temp_dir().join(format!("chaldea-update-test-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();

        // Non-git directory fails cleanly when passed via explicit --repo.
        let err = run_self_update(&dir, test_update_args(Some(dir.clone()))).unwrap_err();
        assert!(!err.to_string().is_empty());

        // Combining --repo and --release is rejected cleanly.
        let mut conflicting = test_update_args(Some(dir.clone()));
        conflicting.release = true;
        assert!(run_self_update(&dir, conflicting).is_err());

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

        let err = run_self_update(&dir, test_update_args(Some(dir.clone()))).unwrap_err();
        assert!(
            err.to_string().contains("uncommitted changes"),
            "unexpected error: {err}"
        );
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn release_update_validators_and_sha256_parser_enforce_strict_bounds() {
        assert_eq!(
            validate_github_repo("kyonjova/chaldea").unwrap(),
            "kyonjova/chaldea"
        );
        assert!(validate_github_repo("no-slash").is_err());
        assert!(validate_github_repo("a/b/c").is_err());
        assert!(validate_github_repo("../evil/repo").is_err());
        assert!(validate_github_repo("owner/-bad").is_err());

        assert_eq!(validate_release_tag("v1.0.0").unwrap(), "v1.0.0");
        assert_eq!(validate_release_tag("v1.0.0-rc.1").unwrap(), "v1.0.0-rc.1");
        assert!(validate_release_tag("1.0.0").is_err());
        assert!(validate_release_tag("v1.0.0/../evil").is_err());
        assert!(validate_release_tag("v1.0.0?foo=bar").is_err());

        assert!(is_same_release_version("1.0.0", "v1.0.0"));
        assert!(!is_same_release_version("0.1.0", "v1.0.0"));

        let good_hash = "a".repeat(64);
        let other_hash = "b".repeat(64);
        let sums = format!(
            "{other_hash}  chaldea-v1.0.0-linux-x86_64.tar.gz\n\
             {good_hash}  chaldea-v1.0.0-linux-arm64.tar.gz\n"
        );
        assert_eq!(
            parse_sha256_for_asset(&sums, "chaldea-v1.0.0-linux-arm64.tar.gz").as_deref(),
            Some(good_hash.as_str())
        );
        assert_eq!(
            parse_sha256_for_asset(&sums, "chaldea-v1.0.0-missing.tar.gz"),
            None
        );
        // Bare single-hash `.sha256` file without filename also parses cleanly.
        assert_eq!(
            parse_sha256_for_asset(&good_hash, "chaldea-v1.0.0-linux-arm64.tar.gz").as_deref(),
            Some(good_hash.as_str())
        );
        assert_eq!(parse_sha256_for_asset("not-a-hash", "any.tar.gz"), None);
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

    #[test]
    fn post_update_hints_warn_when_legacy_default_paths_are_detected() {
        let root =
            std::env::temp_dir().join(format!("chaldea-update-paths-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        let config_dir = root.join("config");
        let home = root.join("home");
        fs::create_dir_all(&config_dir).unwrap();
        fs::create_dir_all(&home).unwrap();

        fs::write(
            config_dir.join("uplink.toml"),
            "[flare_update]\ncore_dir = \"~/data/projects/hyperflare-inference\"\n",
        )
        .unwrap();
        let warnings = legacy_default_path_warnings(&config_dir, &home).join("\n");
        assert!(
            warnings.contains("Default paths moved in v1.2.0"),
            "{warnings}"
        );
        assert!(
            warnings.contains("~/hyperflare/repos/hyperflare-*"),
            "{warnings}"
        );
        assert!(warnings.contains("chaldea-flare-update"), "{warnings}");
        let hints = post_update_hints(&config_dir).join("\n");
        assert!(hints.contains("Default paths moved in v1.2.0"), "{hints}");

        fs::write(
            config_dir.join("uplink.toml"),
            "[flare_update]\ncore_dir = \"~/hyperflare/repos/hyperflare-inference\"\n",
        )
        .unwrap();
        assert!(legacy_default_path_warnings(&config_dir, &home).is_empty());

        fs::create_dir_all(home.join("data/projects/hyperflare-recipes")).unwrap();
        assert!(!legacy_default_path_warnings(&config_dir, &home).is_empty());
        fs::create_dir_all(home.join("hyperflare/repos/hyperflare-recipes")).unwrap();
        assert!(legacy_default_path_warnings(&config_dir, &home).is_empty());

        fs::create_dir_all(config_dir.join("state")).unwrap();
        fs::write(
            config_dir.join("state/flare-update.json"),
            "{\"core_dir\":\"~/data/projects/hyperflare-inference\"}",
        )
        .unwrap();
        assert!(!legacy_default_path_warnings(&config_dir, &home).is_empty());
        fs::remove_file(config_dir.join("state/flare-update.json")).unwrap();

        fs::create_dir_all(home.join(".local/bin")).unwrap();
        fs::write(
            home.join(".local/bin/chaldea-flare-update"),
            "CORE_DIR=\"~/data/projects/hyperflare-inference\"\n",
        )
        .unwrap();
        let helper_warnings = legacy_default_path_warnings(&config_dir, &home).join("\n");
        assert!(
            helper_warnings.contains("still uses legacy defaults"),
            "{helper_warnings}"
        );

        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn legacy_path_detector_ignores_comments_and_explicit_custom_paths() {
        let root = std::env::temp_dir().join(format!(
            "chaldea-update-paths-custom-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&root);
        let config_dir = root.join("config");
        let home = root.join("home");
        fs::create_dir_all(&config_dir).unwrap();
        fs::create_dir_all(&home).unwrap();
        fs::write(
            config_dir.join("uplink.toml"),
            "# Old note: ~/data/projects/hyperflare-inference and ~/data/projects/ComfyUI\n\
             [catalog]\ncores_dir = \"/var/lib/flare-cores\"\n",
        )
        .unwrap();
        assert!(
            legacy_default_path_warnings(&config_dir, &home).is_empty(),
            "comments and explicit custom cores_dir must not warn"
        );
        fs::write(
            config_dir.join("uplink.toml"),
            "[catalog]\ncores_dir = \"~/flare-cores\"\n",
        )
        .unwrap();
        assert!(!legacy_default_path_warnings(&config_dir, &home).is_empty());
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn install_ownership_guard_refuses_foreign_uid_and_allows_owned_or_missing() {
        use std::os::unix::fs::MetadataExt;
        let dir =
            std::env::temp_dir().join(format!("chaldea-self-update-uid-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let dest = dir.join("chaldea");
        // Missing destination is allowed (first install).
        let euid = unsafe { libc::geteuid() };
        assert!(verify_install_dest_ownership(&dest, euid).is_ok());

        fs::write(&dest, b"binary").unwrap();
        let actual_uid = fs::metadata(&dest).unwrap().uid();
        assert!(verify_install_dest_ownership(&dest, actual_uid).is_ok());
        let foreign_uid = actual_uid.wrapping_add(1);
        let err = verify_install_dest_ownership(&dest, foreign_uid)
            .expect_err("foreign-owned destination must be refused");
        assert!(err.to_string().contains("refusing to overwrite"), "{err}");
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn git_update_ownership_check_precedes_checkout_changes_but_allows_true_noop() {
        assert!(!git_update_requires_ownership_check("abc", "abc", true));
        assert!(git_update_requires_ownership_check("abc", "abc", false));
        assert!(git_update_requires_ownership_check("abc", "def", true));
        assert!(git_update_requires_ownership_check("abc", "def", false));
    }

    #[test]
    fn resolve_install_target_handles_workspace_and_legacy_target_dirs() {
        let repo = Path::new("/srv/chaldea");
        let default_local = PathBuf::from("/home/operator/.local/bin/chaldea");

        // Workspace target binary installs to ~/.local/bin/chaldea.
        assert_eq!(
            resolve_install_target_for(
                Some(Path::new("/srv/chaldea/target/release/chaldea")),
                Some(repo),
                default_local.clone()
            ),
            default_local
        );

        // Legacy uplink/target binary also installs to ~/.local/bin/chaldea.
        assert_eq!(
            resolve_install_target_for(
                Some(Path::new("/srv/chaldea/uplink/target/release/chaldea")),
                Some(repo),
                default_local.clone()
            ),
            default_local
        );

        // Installed executable outside Cargo target directories is replaced in-place.
        let installed = Path::new("/usr/local/bin/chaldea");
        assert_eq!(
            resolve_install_target_for(Some(installed), Some(repo), default_local.clone()),
            installed
        );

        // Release-mode update (no repo) replaces the current executable in-place.
        assert_eq!(
            resolve_install_target_for(Some(installed), None, default_local.clone()),
            installed
        );

        // Missing current_exe falls back to default_local.
        assert_eq!(
            resolve_install_target_for(None, Some(repo), default_local.clone()),
            default_local
        );
    }
}
