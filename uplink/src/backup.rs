//! Offline encrypted-permission backup and validated restore for Chaldea configuration and
//! persisted state (`chaldea backup` / `chaldea restore`).
//!
//! Archives are standard POSIX USTAR `.tar.gz` files (inspectable with `tar -tzf`), written with
//! owner-only `0600` permissions from creation so `keys.toml`, `top.key`, `uplink.toml`, and TLS
//! private keys are never world-readable.
//!
//! Restoration parses the decompressed USTAR stream in pure Rust (never invoking external `tar`
//! extraction), enforces a hard decompression cap (64 MiB), rejects symlinks/hardlinks/devices/
//! traversal/unlisted files, verifies every file's SHA-256 against `manifest.json`, validates
//! TOML/JSON syntax, and snapshots any overwritten files into a `0700`/`0600` `.bak` directory
//! before atomically writing restored files.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io::{Read, Write};
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::Failure;

const BACKUP_FORMAT: &str = "chaldea-backup";
const BACKUP_VERSION: u32 = 1;
/// Hard cap on decompressed tar bytes read during `restore` (defeats gzip bombs).
const MAX_ARCHIVE_BYTES: u64 = 64 * 1024 * 1024;
/// Hard cap on a single file backed up or restored.
const MAX_SINGLE_FILE_BYTES: u64 = 16 * 1024 * 1024;
/// Hard cap on total entries inside a backup archive.
const MAX_ARCHIVE_ENTRIES: usize = 512;

#[derive(Clone, Debug)]
pub struct BackupOptions {
    pub output: Option<PathBuf>,
    pub include_history: bool,
    pub force: bool,
}

#[derive(Clone, Debug)]
pub struct RestoreOptions {
    pub archive: PathBuf,
    pub force: bool,
    pub dry_run: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct ManifestFile {
    pub archive_path: String,
    pub sha256: String,
    pub size: u64,
    /// Informational POSIX mode recorded at backup time; `run_restore` deliberately ignores this
    /// field and enforces the strict allowlist modes (`0600` secrets, `0644` public certs).
    pub mode: u32,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct BackupManifest {
    pub format: String,
    pub version: u32,
    pub chaldea_version: String,
    pub created_at: u64,
    pub hostname: String,
    pub include_history: bool,
    pub files: Vec<ManifestFile>,
}

#[derive(Clone, Debug)]
pub struct BackupReport {
    pub output_path: PathBuf,
    pub file_count: usize,
    pub total_bytes: u64,
    pub compressed_bytes: u64,
    pub include_history: bool,
    pub warnings: Vec<String>,
}

#[derive(Clone, Debug)]
pub struct RestoreReport {
    pub manifest: BackupManifest,
    pub restored_files: Vec<String>,
    pub existing_conflicts: Vec<String>,
    pub backup_dir: Option<PathBuf>,
    pub dry_run: bool,
    pub uplink_running_pid: Option<i32>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum DestRoot {
    Config,
    State,
}

struct StagedEntry {
    archive_path: String,
    data: Vec<u8>,
    mode: u32,
    sha256: String,
}

fn now_unix_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

/// Format a Unix timestamp as `YYYYMMDD-HHMMSS` (UTC) without external date crates.
fn format_utc_stamp(unix_secs: u64) -> String {
    let days = (unix_secs / 86_400) as i64;
    let sod = unix_secs % 86_400;
    let hh = sod / 3_600;
    let mm = (sod % 3_600) / 60;
    let ss = sod % 60;
    // Howard Hinnant's civil_from_days algorithm (exact for all proleptic Gregorian dates).
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let mut y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    if m <= 2 {
        y += 1;
    }
    format!("{y:04}{m:02}{d:02}-{hh:02}{mm:02}{ss:02}")
}

fn sha256_hex(bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    let mut out = String::with_capacity(64);
    for b in digest {
        use std::fmt::Write as _;
        let _ = write!(out, "{b:02x}");
    }
    out
}

fn is_safe_leaf(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 128
        && !name.starts_with('.')
        && !name.contains("..")
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b'_'))
}

fn is_audit_filename(name: &str) -> bool {
    if name == "audit.jsonl" {
        return true;
    }
    if let Some(suffix) = name.strip_prefix("audit.jsonl.") {
        return !suffix.is_empty()
            && suffix.len() <= 6
            && suffix.bytes().all(|b| b.is_ascii_digit());
    }
    false
}

/// Strictly validate an archive member path and resolve its target root, relative path, and mode.
fn classify_restore_target(archive_path: &str) -> Result<(DestRoot, PathBuf, u32), Failure> {
    if archive_path.is_empty()
        || archive_path.starts_with('/')
        || archive_path.contains('\\')
        || archive_path.contains('\0')
    {
        return Err(format!("unsafe archive path: {archive_path:?}").into());
    }
    let parts: Vec<&str> = archive_path.split('/').collect();
    if parts
        .iter()
        .any(|p| p.is_empty() || *p == "." || *p == "..")
    {
        return Err(
            format!("path traversal or empty segment in archive path: {archive_path:?}").into(),
        );
    }

    match parts.as_slice() {
        ["config", "uplink.toml"] => Ok((DestRoot::Config, PathBuf::from("uplink.toml"), 0o600)),
        ["config", "keys.toml"] => Ok((DestRoot::Config, PathBuf::from("keys.toml"), 0o600)),
        ["config", "top.key"] => Ok((DestRoot::Config, PathBuf::from("top.key"), 0o600)),
        ["config", "tls", name] if is_safe_leaf(name) && name.ends_with(".pem") => {
            let mode = default_tls_pem_mode(name);
            Ok((DestRoot::Config, Path::new("tls").join(name), mode))
        }
        ["state", "services.json"] => Ok((DestRoot::State, PathBuf::from("services.json"), 0o600)),
        ["state", "quiet-hours.json"] => {
            Ok((DestRoot::State, PathBuf::from("quiet-hours.json"), 0o600))
        }
        ["state", "flare-update.json"] => {
            Ok((DestRoot::State, PathBuf::from("flare-update.json"), 0o600))
        }
        ["state", "group-models.json"] => {
            Ok((DestRoot::State, PathBuf::from("group-models.json"), 0o600))
        }
        ["history", name] if is_audit_filename(name) => {
            Ok((DestRoot::State, PathBuf::from(name), 0o600))
        }
        ["history", "benchmarks", name]
            if is_safe_leaf(name) && (name.ends_with(".json") || name.ends_with(".md")) =>
        {
            Ok((DestRoot::State, Path::new("benchmarks").join(name), 0o600))
        }
        _ => {
            Err(format!("disallowed archive path outside restore allowlist: {archive_path}").into())
        }
    }
}

fn is_allowed_dir_entry(path: &str) -> bool {
    let trimmed = path.trim_end_matches('/');
    matches!(
        trimmed,
        "config" | "config/tls" | "state" | "history" | "history/benchmarks"
    )
}

fn read_regular_file_bounded(path: &Path) -> Result<Option<Vec<u8>>, Failure> {
    let meta = match fs::symlink_metadata(path) {
        Ok(m) => m,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(format!("cannot stat {}: {e}", path.display()).into()),
    };
    if meta.file_type().is_symlink() {
        return Err(format!("refusing to read symlink: {}", path.display()).into());
    }
    if !meta.is_file() {
        return Ok(None);
    }
    if meta.len() > MAX_SINGLE_FILE_BYTES {
        return Err(format!(
            "file {} ({} bytes) exceeds {} byte backup safety limit",
            path.display(),
            meta.len(),
            MAX_SINGLE_FILE_BYTES
        )
        .into());
    }
    let f = fs::File::open(path)?;
    let mut buf = Vec::with_capacity(meta.len() as usize);
    let mut limited = f.take(MAX_SINGLE_FILE_BYTES + 1);
    limited.read_to_end(&mut buf)?;
    if buf.len() as u64 > MAX_SINGLE_FILE_BYTES {
        return Err(format!(
            "file {} grew past {} byte backup safety limit while reading",
            path.display(),
            MAX_SINGLE_FILE_BYTES
        )
        .into());
    }
    Ok(Some(buf))
}

fn ensure_not_symlink(path: &Path) -> Result<(), Failure> {
    match fs::symlink_metadata(path) {
        Ok(m) if m.file_type().is_symlink() => {
            Err(format!("refusing to follow symlink at {}", path.display()).into())
        }
        Ok(_) => Ok(()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(format!("cannot inspect {}: {e}", path.display()).into()),
    }
}

fn sync_parent_dir(path: &Path) {
    if let Some(parent) = path.parent()
        && let Ok(dir) = fs::File::open(parent)
    {
        let _ = dir.sync_all();
    }
}

fn default_tls_pem_mode(name: &str) -> u32 {
    match name.to_ascii_lowercase().as_str() {
        "ca.pem" | "cert.pem" | "fullchain.pem" | "chain.pem" => 0o644,
        _ => 0o600,
    }
}

fn pem_contains_private_key(bytes: &[u8]) -> bool {
    const MARKER: &[u8] = b"PRIVATE KEY";
    bytes.windows(MARKER.len()).any(|w| w == MARKER)
}

fn create_dir_0700(dir: &Path) -> Result<(), Failure> {
    ensure_not_symlink(dir)?;
    crate::config::ensure_private_dir_0700(dir)?;
    Ok(())
}

fn write_atomic_bytes(dest: &Path, bytes: &[u8], mode: u32) -> Result<(), Failure> {
    ensure_not_symlink(dest)?;
    let parent = dest
        .parent()
        .ok_or_else(|| format!("invalid destination path {}", dest.display()))?;
    ensure_not_symlink(parent)?;
    crate::config::write_atomic_bytes_mode(dest, bytes, mode, true)
        .map_err(|e| format!("failed writing {}: {e}", dest.display()).into())
}

// ---- Minimal POSIX USTAR tar encoder & strict parser -------------------------------------------

fn write_octal(field: &mut [u8], value: u64) -> Result<(), Failure> {
    let width = field.len().saturating_sub(1);
    let formatted = format!("{value:0width$o}");
    if formatted.len() > width {
        return Err(format!("value {value} exceeds USTAR octal field width {width}").into());
    }
    field[..width].copy_from_slice(formatted.as_bytes());
    field[width] = 0;
    Ok(())
}

fn split_ustar_path(path: &str) -> Result<(&str, &str), Failure> {
    if !path.is_ascii() || path.contains('\0') {
        return Err(format!("non-ASCII or NUL tar path: {path:?}").into());
    }
    if path.len() <= 100 {
        return Ok(("", path));
    }
    // Split at a `/` so prefix <= 155 and name <= 100.
    for (idx, b) in path.bytes().enumerate().rev() {
        if b == b'/' {
            let prefix = &path[..idx];
            let name = &path[idx + 1..];
            if !prefix.is_empty() && prefix.len() <= 155 && !name.is_empty() && name.len() <= 100 {
                return Ok((prefix, name));
            }
        }
    }
    Err(format!("archive path too long for POSIX USTAR header: {path}").into())
}

fn append_tar_file(
    out: &mut Vec<u8>,
    archive_path: &str,
    data: &[u8],
    mode: u32,
    mtime: u64,
) -> Result<(), Failure> {
    let (prefix, name) = split_ustar_path(archive_path)?;
    let mut header = [0u8; 512];
    header[..name.len()].copy_from_slice(name.as_bytes());
    write_octal(&mut header[100..108], u64::from(mode & 0o777))?;
    write_octal(&mut header[108..116], 0)?;
    write_octal(&mut header[116..124], 0)?;
    write_octal(&mut header[124..136], data.len() as u64)?;
    write_octal(&mut header[136..148], mtime)?;
    header[148..156].fill(b' ');
    header[156] = b'0';
    header[257..263].copy_from_slice(b"ustar\0");
    header[263..265].copy_from_slice(b"00");
    if !prefix.is_empty() {
        header[345..345 + prefix.len()].copy_from_slice(prefix.as_bytes());
    }
    let checksum: u64 = header.iter().map(|&b| u64::from(b)).sum();
    let chk = format!("{checksum:06o}\0 ");
    header[148..156].copy_from_slice(chk.as_bytes());

    out.extend_from_slice(&header);
    out.extend_from_slice(data);
    let rem = data.len() % 512;
    if rem != 0 {
        out.resize(out.len() + (512 - rem), 0);
    }
    Ok(())
}

/// Parse a POSIX USTAR octal header field. Intentionally lenient with leading/trailing ASCII
/// whitespace (real `tar` implementations space-pad octal fields) while still rejecting any
/// non-octal characters.
fn parse_octal(field: &[u8]) -> Result<u64, Failure> {
    let end = field.iter().position(|&b| b == 0).unwrap_or(field.len());
    let s = std::str::from_utf8(&field[..end])
        .map_err(|_| "invalid UTF-8 in tar octal field")?
        .trim();
    if s.is_empty() {
        return Ok(0);
    }
    u64::from_str_radix(s, 8).map_err(|_| format!("invalid octal tar header value: {s:?}").into())
}

fn parse_cstr(field: &[u8]) -> Result<&str, Failure> {
    let end = field.iter().position(|&b| b == 0).unwrap_or(field.len());
    std::str::from_utf8(&field[..end]).map_err(|_| "invalid UTF-8 in tar path header".into())
}

/// Strictly parse a POSIX USTAR tar byte stream into regular files (`archive_path -> bytes`).
/// Rejects symlinks, hardlinks, device nodes, FIFOs, PAX/GNU extensions, checksum mismatches,
/// duplicate entries, and out-of-bounds sizes.
fn parse_tar_bytes(raw: &[u8]) -> Result<BTreeMap<String, Vec<u8>>, Failure> {
    if raw.len() < 512 || !raw.len().is_multiple_of(512) {
        return Err("corrupt or truncated tar archive (invalid block alignment)".into());
    }
    let mut files: BTreeMap<String, Vec<u8>> = BTreeMap::new();
    let mut offset = 0usize;
    let mut entries = 0usize;

    while offset < raw.len() {
        let header = &raw[offset..offset + 512];
        offset += 512;
        if header.iter().all(|&b| b == 0) {
            break;
        }
        entries += 1;
        if entries > MAX_ARCHIVE_ENTRIES {
            return Err(
                format!("tar archive exceeds {MAX_ARCHIVE_ENTRIES} entry safety limit").into(),
            );
        }

        let stored_chk = parse_octal(&header[148..156])?;
        let mut computed_chk = 0u64;
        for (i, &b) in header.iter().enumerate() {
            if (148..156).contains(&i) {
                computed_chk += u64::from(b' ');
            } else {
                computed_chk += u64::from(b);
            }
        }
        if stored_chk != computed_chk {
            return Err("tar header checksum mismatch (corrupted archive)".into());
        }

        let name = parse_cstr(&header[0..100])?;
        let prefix = parse_cstr(&header[345..500])?;
        let full_path = if prefix.is_empty() {
            name.to_owned()
        } else {
            format!("{prefix}/{name}")
        };
        let typeflag = header[156];
        let size = parse_octal(&header[124..136])?;
        if size > MAX_SINGLE_FILE_BYTES {
            return Err(format!(
                "archive member {full_path:?} ({size} bytes) exceeds {MAX_SINGLE_FILE_BYTES} byte limit"
            )
            .into());
        }
        let size_usize =
            usize::try_from(size).map_err(|_| "archive member size overflows usize")?;
        let padded = size_usize
            .checked_add(511)
            .map(|n| (n / 512) * 512)
            .ok_or("archive member size overflow")?;
        if offset.checked_add(padded).is_none_or(|end| end > raw.len()) {
            return Err(format!("truncated tar data for member {full_path:?}").into());
        }
        let data = raw[offset..offset + size_usize].to_vec();
        offset += padded;

        match typeflag {
            b'0' | 0 => {
                if full_path != "manifest.json" {
                    let _ = classify_restore_target(&full_path)?;
                }
                if files.contains_key(&full_path) {
                    return Err(format!("duplicate archive member: {full_path}").into());
                }
                files.insert(full_path, data);
            }
            b'5' => {
                if !is_allowed_dir_entry(&full_path) {
                    return Err(
                        format!("disallowed directory entry in archive: {full_path:?}").into(),
                    );
                }
            }
            b'1' | b'2' => {
                return Err(format!(
                    "refusing archive containing symlink/hardlink member: {full_path:?}"
                )
                .into());
            }
            other => {
                return Err(format!(
                    "refusing unsupported tar member type 0x{other:02x} for {full_path:?}"
                )
                .into());
            }
        }
    }

    Ok(files)
}

fn resolve_gzip_bin() -> PathBuf {
    for candidate in ["/usr/bin/gzip", "/bin/gzip"] {
        let p = Path::new(candidate);
        if p.is_file() {
            return p.to_path_buf();
        }
    }
    PathBuf::from("gzip")
}

fn gzip_compress_to_0600_file(tar_bytes: &[u8], dest: &Path, force: bool) -> Result<u64, Failure> {
    ensure_not_symlink(dest)?;
    if dest.exists() {
        if dest.is_dir() {
            return Err(format!("output path {} is a directory", dest.display()).into());
        }
        if !force {
            return Err(format!(
                "backup output {} already exists (pass --force to overwrite)",
                dest.display()
            )
            .into());
        }
    }
    let parent = dest
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    if !parent.exists() {
        fs::create_dir_all(parent)?;
    }

    let fname = dest
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or("chaldea-backup.tar.gz");
    let pid = std::process::id();
    let mut tmp_pair = None;
    for attempt in 0u32..64 {
        let candidate = parent.join(format!(".{fname}.tmp-{pid}-{attempt}"));
        match fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&candidate)
        {
            Ok(file) => {
                tmp_pair = Some((candidate, file));
                break;
            }
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(e) => {
                return Err(format!("cannot create backup file {}: {e}", dest.display()).into());
            }
        }
    }
    let (tmp_path, tmp_file) =
        tmp_pair.ok_or_else(|| format!("could not allocate temp file for {}", dest.display()))?;

    let mut child = match Command::new(resolve_gzip_bin())
        .arg("-c")
        .stdin(Stdio::piped())
        .stdout(Stdio::from(tmp_file))
        .stderr(Stdio::piped())
        .spawn()
    {
        Ok(c) => c,
        Err(e) => {
            let _ = fs::remove_file(&tmp_path);
            return Err(format!("failed to invoke gzip: {e}").into());
        }
    };

    if let Some(mut stdin) = child.stdin.take()
        && let Err(e) = stdin.write_all(tar_bytes)
    {
        let _ = child.kill();
        let _ = child.wait();
        let _ = fs::remove_file(&tmp_path);
        return Err(format!("failed streaming tar into gzip: {e}").into());
    }

    let output = child.wait_with_output();
    match output {
        Ok(out) if out.status.success() => {}
        Ok(out) => {
            let _ = fs::remove_file(&tmp_path);
            let err = String::from_utf8_lossy(&out.stderr).trim().to_owned();
            return Err(format!("gzip failed: {err}").into());
        }
        Err(e) => {
            let _ = fs::remove_file(&tmp_path);
            return Err(format!("failed waiting for gzip: {e}").into());
        }
    }

    if let Ok(f) = fs::File::open(&tmp_path) {
        let _ = f.sync_all();
    }
    let _ = fs::set_permissions(&tmp_path, fs::Permissions::from_mode(0o600));
    let compressed_len = fs::metadata(&tmp_path)?.len();
    if let Err(e) = fs::rename(&tmp_path, dest) {
        let _ = fs::remove_file(&tmp_path);
        return Err(format!("failed moving backup archive to {}: {e}", dest.display()).into());
    }
    sync_parent_dir(dest);
    Ok(compressed_len)
}

fn gzip_decompress_bounded(archive: &Path) -> Result<Vec<u8>, Failure> {
    ensure_not_symlink(archive)?;
    let meta = fs::symlink_metadata(archive)
        .map_err(|e| format!("cannot read backup archive {}: {e}", archive.display()))?;
    if !meta.is_file() {
        return Err(format!("backup archive {} is not a regular file", archive.display()).into());
    }
    let file = fs::File::open(archive)?;
    let mut child = Command::new(resolve_gzip_bin())
        .arg("-dc")
        .stdin(Stdio::from(file))
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|e| format!("failed to invoke gzip -dc: {e}"))?;

    let mut buf = Vec::new();
    if let Some(stdout) = child.stdout.take() {
        let mut limited = stdout.take(MAX_ARCHIVE_BYTES + 1);
        limited.read_to_end(&mut buf)?;
    }
    if buf.len() as u64 > MAX_ARCHIVE_BYTES {
        let _ = child.kill();
        let _ = child.wait();
        return Err(format!(
            "backup archive exceeds {} MiB decompressed safety limit",
            MAX_ARCHIVE_BYTES / (1024 * 1024)
        )
        .into());
    }

    let mut stderr = String::new();
    if let Some(mut se) = child.stderr.take() {
        let _ = se.read_to_string(&mut stderr);
    }
    let status = child.wait()?;
    if !status.success() {
        return Err(format!("cannot decompress {}: {}", archive.display(), stderr.trim()).into());
    }
    Ok(buf)
}

// ---- Public backup & restore entrypoints -------------------------------------------------------

fn stage_backup_file(
    entries: &mut Vec<StagedEntry>,
    warnings: &mut Vec<String>,
    total_bytes: &mut u64,
    src: &Path,
    archive_path: String,
    mode: u32,
) -> Result<(), Failure> {
    match read_regular_file_bounded(src) {
        Ok(Some(data)) => {
            *total_bytes = total_bytes.saturating_add(data.len() as u64);
            if *total_bytes > MAX_ARCHIVE_BYTES.saturating_sub(1024 * 1024) {
                return Err(format!(
                    "backup payload exceeds {} MiB safety cap",
                    MAX_ARCHIVE_BYTES / (1024 * 1024)
                )
                .into());
            }
            let mode = if archive_path.starts_with("config/tls/") && pem_contains_private_key(&data)
            {
                0o600
            } else {
                mode
            };
            let sha256 = sha256_hex(&data);
            entries.push(StagedEntry {
                archive_path,
                data,
                mode,
                sha256,
            });
            Ok(())
        }
        Ok(None) => Ok(()),
        Err(e) => {
            if e.to_string().contains("symlink") {
                warnings.push(format!("skipped {e}"));
                Ok(())
            } else {
                Err(e)
            }
        }
    }
}

/// Create a mode-`0600` `.tar.gz` backup of Chaldea configuration (`config_dir`) and persisted
/// config-like state JSONs (`state_dir`), optionally including audit logs and benchmark reports.
pub fn run_backup(
    config_dir: &Path,
    state_dir: &Path,
    opts: BackupOptions,
) -> Result<BackupReport, Failure> {
    let mut entries: Vec<StagedEntry> = Vec::new();
    let mut warnings: Vec<String> = Vec::new();
    let mut total_bytes = 0u64;

    // 1. Config directory files (`uplink.toml`, `keys.toml`, `top.key`, `tls/*.pem`).
    ensure_not_symlink(config_dir)?;
    for name in ["uplink.toml", "keys.toml", "top.key"] {
        stage_backup_file(
            &mut entries,
            &mut warnings,
            &mut total_bytes,
            &config_dir.join(name),
            format!("config/{name}"),
            0o600,
        )?;
    }
    let tls_dir = config_dir.join("tls");
    if tls_dir.exists() {
        ensure_not_symlink(&tls_dir)?;
        if tls_dir.is_dir() {
            let mut pem_names: Vec<String> = fs::read_dir(&tls_dir)?
                .flatten()
                .filter_map(|e| e.file_name().into_string().ok())
                .filter(|n| is_safe_leaf(n) && n.ends_with(".pem"))
                .collect();
            pem_names.sort();
            for name in pem_names {
                let mode = default_tls_pem_mode(&name);
                stage_backup_file(
                    &mut entries,
                    &mut warnings,
                    &mut total_bytes,
                    &tls_dir.join(&name),
                    format!("config/tls/{name}"),
                    mode,
                )?;
            }
        }
    }

    // 2. Persisted config-like state files (`services.json`, `quiet-hours.json`,
    //    `flare-update.json`, `group-models.json`).
    if state_dir.exists() {
        ensure_not_symlink(state_dir)?;
        for name in [
            "services.json",
            "quiet-hours.json",
            "flare-update.json",
            "group-models.json",
        ] {
            stage_backup_file(
                &mut entries,
                &mut warnings,
                &mut total_bytes,
                &state_dir.join(name),
                format!("state/{name}"),
                0o600,
            )?;
        }

        // 3. Optional history (`audit.jsonl*` and `benchmarks/*.{json,md}`).
        if opts.include_history {
            let mut audit_names: Vec<String> = fs::read_dir(state_dir)?
                .flatten()
                .filter_map(|e| e.file_name().into_string().ok())
                .filter(|n| is_audit_filename(n))
                .collect();
            audit_names.sort();
            for name in audit_names {
                if entries.len() + 2 > MAX_ARCHIVE_ENTRIES {
                    warnings.push(format!(
                        "history entry cap ({MAX_ARCHIVE_ENTRIES}) reached; remaining audit files skipped"
                    ));
                    break;
                }
                stage_backup_file(
                    &mut entries,
                    &mut warnings,
                    &mut total_bytes,
                    &state_dir.join(&name),
                    format!("history/{name}"),
                    0o600,
                )?;
            }

            let bench_dir = state_dir.join("benchmarks");
            if bench_dir.exists() {
                ensure_not_symlink(&bench_dir)?;
                if bench_dir.is_dir() {
                    let mut bench_names: Vec<String> = fs::read_dir(&bench_dir)?
                        .flatten()
                        .filter_map(|e| e.file_name().into_string().ok())
                        .filter(|n| is_safe_leaf(n) && (n.ends_with(".json") || n.ends_with(".md")))
                        .collect();
                    bench_names.sort();
                    for name in bench_names {
                        if entries.len() + 2 > MAX_ARCHIVE_ENTRIES {
                            warnings.push(format!(
                                "history entry cap ({MAX_ARCHIVE_ENTRIES}) reached; remaining benchmark files skipped"
                            ));
                            break;
                        }
                        stage_backup_file(
                            &mut entries,
                            &mut warnings,
                            &mut total_bytes,
                            &bench_dir.join(&name),
                            format!("history/benchmarks/{name}"),
                            0o600,
                        )?;
                    }
                }
            }
        }
    }

    if entries.is_empty() {
        return Err(format!(
            "nothing to back up in {} or {}",
            config_dir.display(),
            state_dir.display()
        )
        .into());
    }

    let now = now_unix_secs();
    let manifest = BackupManifest {
        format: BACKUP_FORMAT.to_owned(),
        version: BACKUP_VERSION,
        chaldea_version: env!("CARGO_PKG_VERSION").to_owned(),
        created_at: now,
        hostname: crate::sys::hostname_short(),
        include_history: opts.include_history,
        files: entries
            .iter()
            .map(|e| ManifestFile {
                archive_path: e.archive_path.clone(),
                sha256: e.sha256.clone(),
                size: e.data.len() as u64,
                mode: e.mode,
            })
            .collect(),
    };
    let manifest_bytes = serde_json::to_vec_pretty(&manifest)?;

    let mut tar_bytes = Vec::with_capacity(total_bytes as usize + 8192);
    append_tar_file(&mut tar_bytes, "manifest.json", &manifest_bytes, 0o600, now)?;
    for entry in &entries {
        append_tar_file(
            &mut tar_bytes,
            &entry.archive_path,
            &entry.data,
            entry.mode,
            now,
        )?;
    }
    // POSIX tar EOF: two 512-byte zero blocks.
    tar_bytes.resize(tar_bytes.len() + 1024, 0);

    let output_path = opts.output.unwrap_or_else(|| {
        PathBuf::from(format!("chaldea-backup-{}.tar.gz", format_utc_stamp(now)))
    });
    let compressed_bytes = gzip_compress_to_0600_file(&tar_bytes, &output_path, opts.force)?;

    Ok(BackupReport {
        output_path,
        file_count: entries.len(),
        total_bytes,
        compressed_bytes,
        include_history: opts.include_history,
        warnings,
    })
}

fn allocate_bak_dir(config_dir: &Path, now: u64) -> Result<PathBuf, Failure> {
    let parent = config_dir
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    ensure_not_symlink(parent)?;
    if !parent.exists() {
        fs::create_dir_all(parent)?;
    }
    let base_name = config_dir
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or("chaldea");
    let stamp = format_utc_stamp(now);
    for idx in 0u32..64 {
        let name = if idx == 0 {
            format!("{base_name}.bak-{stamp}")
        } else {
            format!("{base_name}.bak-{stamp}-{idx}")
        };
        let candidate = parent.join(name);
        match fs::create_dir(&candidate) {
            Ok(()) => {
                let _ = fs::set_permissions(&candidate, fs::Permissions::from_mode(0o700));
                return Ok(candidate);
            }
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(e) => {
                return Err(format!(
                    "cannot create backup directory {}: {e}",
                    candidate.display()
                )
                .into());
            }
        }
    }
    Err("could not allocate unique pre-restore .bak directory".into())
}

/// Validate and restore a `chaldea backup` `.tar.gz` archive into `config_dir` and `state_dir`.
///
/// Validates manifest format/version, archive entry allowlist, SHA-256 digests, and TOML/JSON
/// syntax BEFORE modifying any destination file. Refuses to overwrite existing files (or restore
/// while Uplink is running) unless `--force` is passed, and automatically snapshots overwritten
/// files into a mode-`0700` `.bak-<timestamp>` directory.
pub fn run_restore(
    config_dir: &Path,
    state_dir: &Path,
    uplink_running_pid: Option<i32>,
    opts: RestoreOptions,
) -> Result<RestoreReport, Failure> {
    let tar_bytes = gzip_decompress_bounded(&opts.archive)?;
    let mut parsed = parse_tar_bytes(&tar_bytes)?;

    let manifest_raw = parsed
        .remove("manifest.json")
        .ok_or("backup archive is missing manifest.json")?;
    let manifest: BackupManifest = serde_json::from_slice(&manifest_raw)
        .map_err(|e| format!("invalid manifest.json in backup archive: {e}"))?;
    if manifest.format != BACKUP_FORMAT {
        return Err(format!(
            "unsupported backup format {:?} (expected {BACKUP_FORMAT:?})",
            manifest.format
        )
        .into());
    }
    if manifest.version != BACKUP_VERSION {
        return Err(format!(
            "unsupported backup version {} (this binary supports version {BACKUP_VERSION})",
            manifest.version
        )
        .into());
    }
    if manifest.files.is_empty() {
        return Err("backup manifest lists zero files".into());
    }

    // Build exact verified restoration plan (bijection between manifest and archive members).
    let mut seen_manifest: BTreeSet<&str> = BTreeSet::new();
    let mut plan: Vec<(String, DestRoot, PathBuf, PathBuf, u32, Vec<u8>)> =
        Vec::with_capacity(manifest.files.len());

    for mf in &manifest.files {
        if !seen_manifest.insert(mf.archive_path.as_str()) {
            return Err(format!("duplicate entry {:?} in backup manifest", mf.archive_path).into());
        }
        let (root, rel, mut enforced_mode) = classify_restore_target(&mf.archive_path)?;
        let data = parsed.remove(&mf.archive_path).ok_or_else(|| {
            format!(
                "manifest lists {:?} which is missing from the archive",
                mf.archive_path
            )
        })?;
        if mf.archive_path.starts_with("config/tls/") && pem_contains_private_key(&data) {
            enforced_mode = 0o600;
        }
        if data.len() as u64 != mf.size {
            return Err(format!(
                "size mismatch for {}: manifest expects {}, archive has {}",
                mf.archive_path,
                mf.size,
                data.len()
            )
            .into());
        }
        let actual_sha = sha256_hex(&data);
        if actual_sha != mf.sha256 {
            return Err(format!(
                "SHA-256 verification failed for {} (expected {}, got {actual_sha})",
                mf.archive_path, mf.sha256
            )
            .into());
        }

        // Pre-validate structured config/state files before touching disk.
        match mf.archive_path.as_str() {
            "config/uplink.toml" | "config/keys.toml" => {
                let text = std::str::from_utf8(&data)
                    .map_err(|_| format!("{} is not valid UTF-8", mf.archive_path))?;
                let _: toml::Table = toml::from_str(text)
                    .map_err(|e| format!("{} is not valid TOML: {e}", mf.archive_path))?;
            }
            "state/services.json"
            | "state/quiet-hours.json"
            | "state/flare-update.json"
            | "state/group-models.json" => {
                let _: serde_json::Value = serde_json::from_slice(&data)
                    .map_err(|e| format!("{} is not valid JSON: {e}", mf.archive_path))?;
            }
            _ => {}
        }

        let dest_path = match root {
            DestRoot::Config => config_dir.join(&rel),
            DestRoot::State => state_dir.join(&rel),
        };
        plan.push((
            mf.archive_path.clone(),
            root,
            rel,
            dest_path,
            enforced_mode,
            data,
        ));
    }

    if !parsed.is_empty() {
        let extras: Vec<&String> = parsed.keys().collect();
        return Err(format!(
            "archive contains unlisted file(s) not declared in manifest.json: {extras:?}"
        )
        .into());
    }

    // Inspect destination paths for symlinks and pre-existing conflicts.
    ensure_not_symlink(config_dir)?;
    ensure_not_symlink(&config_dir.join("tls"))?;
    ensure_not_symlink(state_dir)?;
    ensure_not_symlink(&state_dir.join("benchmarks"))?;

    let mut existing_conflicts: Vec<String> = Vec::new();
    for (archive_path, _, _, dest_path, _, _) in &plan {
        ensure_not_symlink(dest_path)?;
        if dest_path.exists() {
            if dest_path.is_dir() {
                return Err(format!(
                    "destination {} exists and is a directory",
                    dest_path.display()
                )
                .into());
            }
            existing_conflicts.push(archive_path.clone());
        }
    }

    let restored_files: Vec<String> = plan.iter().map(|(a, _, _, _, _, _)| a.clone()).collect();

    if opts.dry_run {
        return Ok(RestoreReport {
            manifest,
            restored_files,
            existing_conflicts,
            backup_dir: None,
            dry_run: true,
            uplink_running_pid,
        });
    }

    if let Some(pid) = uplink_running_pid
        && !opts.force
    {
        return Err(format!(
            "chaldea uplink is running (pid {pid}); run `chaldea uplink stop` first, or pass --force"
        )
        .into());
    }

    if !existing_conflicts.is_empty() && !opts.force {
        return Err(format!(
            "refusing to overwrite {} existing file(s) ({}); pass --force to overwrite (a .bak snapshot will be created automatically)",
            existing_conflicts.len(),
            existing_conflicts.join(", ")
        )
        .into());
    }

    // Automatically snapshot every existing file that will be overwritten into a mode-0700 `.bak` dir.
    let mut backup_dir: Option<PathBuf> = None;
    if !existing_conflicts.is_empty() {
        let bak_root = allocate_bak_dir(config_dir, now_unix_secs())?;
        let mut snapshotted = 0usize;
        for (_, root, rel, dest_path, _, _) in &plan {
            if !dest_path.exists() {
                continue;
            }
            let sub = match root {
                DestRoot::Config => bak_root.join("config").join(rel),
                DestRoot::State => bak_root.join("state").join(rel),
            };
            let existing_bytes = match fs::read(dest_path) {
                Ok(b) => b,
                Err(e) => {
                    if snapshotted == 0 {
                        let _ = fs::remove_dir_all(&bak_root);
                    }
                    return Err(format!(
                        "failed reading {} for pre-restore snapshot: {e}",
                        dest_path.display()
                    )
                    .into());
                }
            };
            if let Err(e) = write_atomic_bytes(&sub, &existing_bytes, 0o600) {
                if snapshotted == 0 {
                    let _ = fs::remove_dir_all(&bak_root);
                }
                return Err(format!(
                    "failed writing pre-restore snapshot to {}: {e}",
                    sub.display()
                )
                .into());
            }
            snapshotted += 1;
        }
        backup_dir = Some(bak_root);
    }

    // Ensure top-level config/state directories exist with strict `0700` permissions before writing
    // nested entries (e.g., `config/tls/*.pem` on a fresh host).
    if plan
        .iter()
        .any(|(_, root, _, _, _, _)| matches!(root, DestRoot::Config))
    {
        create_dir_0700(config_dir)?;
    }
    if plan
        .iter()
        .any(|(_, root, _, _, _, _)| matches!(root, DestRoot::State))
    {
        create_dir_0700(state_dir)?;
    }

    // Atomically write every verified file with strict permissions; on partial failure report
    // exactly which files were already written and where the `.bak` snapshot lives.
    let mut written: Vec<&str> = Vec::with_capacity(plan.len());
    for (archive_path, _, _, dest_path, mode, data) in &plan {
        if let Err(e) = write_atomic_bytes(dest_path, data, *mode) {
            let mut detail = format!("{e}");
            if !written.is_empty() {
                detail.push_str(&format!(
                    "; {} file(s) already restored ({})",
                    written.len(),
                    written.join(", ")
                ));
            }
            if let Some(bak) = &backup_dir {
                detail.push_str(&format!("; originals preserved in {}", bak.display()));
            }
            return Err(detail.into());
        }
        written.push(archive_path.as_str());
    }

    Ok(RestoreReport {
        manifest,
        restored_files,
        existing_conflicts,
        backup_dir,
        dry_run: false,
        uplink_running_pid,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mk_temp_root(label: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "chaldea-backup-{label}-{}-{}",
            std::process::id(),
            now_unix_secs()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn backup_and_restore_roundtrip_enforces_0600_tar_compat_and_bak_snapshot() {
        let root = mk_temp_root("roundtrip");
        let cfg = root.join("config");
        let state = root.join("state");
        fs::create_dir_all(cfg.join("tls")).unwrap();
        fs::create_dir_all(state.join("benchmarks")).unwrap();

        fs::write(cfg.join("uplink.toml"), "listen = \"127.0.0.1:8443\"\n").unwrap();
        fs::write(cfg.join("keys.toml"), "[[key]]\nname = \"admin\"\n").unwrap();
        fs::write(cfg.join("top.key"), "chu_secret_key\n").unwrap();
        fs::write(cfg.join("tls/cert.pem"), "CERTDATA").unwrap();
        fs::write(cfg.join("tls/key.pem"), "PRIVKEYDATA").unwrap();
        fs::write(state.join("services.json"), r#"{"services":[]}"#).unwrap();
        fs::write(state.join("quiet-hours.json"), r#"{"enabled":true}"#).unwrap();
        fs::write(state.join("flare-update.json"), r#"{"branch":"main"}"#).unwrap();
        // Transient runtime files must NOT be included.
        fs::write(state.join("uplink.pid"), "99999\n").unwrap();
        fs::write(state.join("maintenance.json"), r#"{"id":1}"#).unwrap();
        // History files only included with `--include-history`.
        fs::write(state.join("audit.jsonl"), "{\"event\":\"ok\"}\n").unwrap();
        fs::write(state.join("audit.jsonl.1"), "{\"event\":\"old\"}\n").unwrap();
        fs::write(state.join("benchmarks/report-1.json"), r#"{"tps":123}"#).unwrap();

        // 1. Default backup (no history): mode 0600, standard `tar -tzf` compatible.
        let out_basic = root.join("basic.tar.gz");
        let rep = run_backup(
            &cfg,
            &state,
            BackupOptions {
                output: Some(out_basic.clone()),
                include_history: false,
                force: false,
            },
        )
        .unwrap();
        assert_eq!(rep.file_count, 8);
        assert_eq!(
            fs::metadata(&out_basic).unwrap().permissions().mode() & 0o777,
            0o600
        );

        // Verify system `tar -tzf` can read our archive cleanly.
        let tar_list = Command::new("tar")
            .args(["-tzf"])
            .arg(&out_basic)
            .output()
            .unwrap();
        assert!(tar_list.status.success(), "{:?}", tar_list);
        let listing = String::from_utf8_lossy(&tar_list.stdout);
        assert!(listing.contains("manifest.json"));
        assert!(listing.contains("config/uplink.toml"));
        assert!(listing.contains("state/quiet-hours.json"));
        assert!(!listing.contains("uplink.pid"));
        assert!(!listing.contains("maintenance.json"));
        assert!(!listing.contains("audit.jsonl"));

        // 2. Backup with `--include-history` includes audit logs + benchmark reports.
        let out_hist = root.join("with-history.tar.gz");
        let rep_hist = run_backup(
            &cfg,
            &state,
            BackupOptions {
                output: Some(out_hist.clone()),
                include_history: true,
                force: false,
            },
        )
        .unwrap();
        assert_eq!(rep_hist.file_count, 11);

        // 3. Dry-run restore into fresh target touches nothing on disk.
        let fresh_cfg = root.join("fresh-cfg");
        let fresh_state = root.join("fresh-state");
        let dry = run_restore(
            &fresh_cfg,
            &fresh_state,
            None,
            RestoreOptions {
                archive: out_hist.clone(),
                force: false,
                dry_run: true,
            },
        )
        .unwrap();
        assert!(dry.dry_run);
        assert_eq!(dry.restored_files.len(), 11);
        assert!(!fresh_cfg.exists());
        assert!(!fresh_state.exists());

        // 4. Real restore into fresh target writes every file with strict permissions.
        let res = run_restore(
            &fresh_cfg,
            &fresh_state,
            None,
            RestoreOptions {
                archive: out_hist.clone(),
                force: false,
                dry_run: false,
            },
        )
        .unwrap();
        assert!(res.backup_dir.is_none());
        assert_eq!(
            fs::read_to_string(fresh_cfg.join("top.key")).unwrap(),
            "chu_secret_key\n"
        );
        assert_eq!(
            fs::metadata(fresh_cfg.join("keys.toml"))
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o600
        );
        assert_eq!(
            fs::metadata(fresh_cfg.join("tls/key.pem"))
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o600
        );
        assert_eq!(
            fs::metadata(fresh_cfg.join("tls/cert.pem"))
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o644
        );
        assert_eq!(
            fs::read_to_string(fresh_state.join("benchmarks/report-1.json")).unwrap(),
            r#"{"tps":123}"#
        );

        // 5. Restoring over existing files refuses without --force, refuses while Uplink running,
        //    and creates an automatic `.bak-*` snapshot when --force is passed.
        fs::write(fresh_cfg.join("uplink.toml"), "listen = \"0.0.0.0:9999\"\n").unwrap();
        assert!(
            run_restore(
                &fresh_cfg,
                &fresh_state,
                None,
                RestoreOptions {
                    archive: out_basic.clone(),
                    force: false,
                    dry_run: false,
                },
            )
            .is_err()
        );
        assert!(
            run_restore(
                &fresh_cfg,
                &fresh_state,
                Some(4242),
                RestoreOptions {
                    archive: out_basic.clone(),
                    force: false,
                    dry_run: false,
                },
            )
            .is_err()
        );

        let forced = run_restore(
            &fresh_cfg,
            &fresh_state,
            None,
            RestoreOptions {
                archive: out_basic,
                force: true,
                dry_run: false,
            },
        )
        .unwrap();
        let bak = forced
            .backup_dir
            .expect("expected automatic .bak directory");
        assert_eq!(
            fs::metadata(&bak).unwrap().permissions().mode() & 0o777,
            0o700
        );
        assert_eq!(
            fs::read_to_string(bak.join("config/uplink.toml")).unwrap(),
            "listen = \"0.0.0.0:9999\"\n"
        );
        assert_eq!(
            fs::read_to_string(fresh_cfg.join("uplink.toml")).unwrap(),
            "listen = \"127.0.0.1:8443\"\n"
        );

        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn restore_rejects_traversal_symlinks_tampered_sha_unlisted_files_and_bad_version() {
        let root = mk_temp_root("adversarial");
        let target_cfg = root.join("cfg");
        let target_state = root.join("state");

        // Helper to craft a raw tar.gz with custom header manipulation.
        let write_gz = |name: &str, tar_bytes: &[u8]| -> PathBuf {
            let p = root.join(name);
            gzip_compress_to_0600_file(tar_bytes, &p, true).unwrap();
            p
        };

        // 1. Path traversal (`../escape.txt`) rejected.
        let mut tar_trav = Vec::new();
        append_tar_file(&mut tar_trav, "../escape.txt", b"evil", 0o600, 1).unwrap();
        tar_trav.resize(tar_trav.len() + 1024, 0);
        let p_trav = write_gz("trav.tar.gz", &tar_trav);
        let err = run_restore(
            &target_cfg,
            &target_state,
            None,
            RestoreOptions {
                archive: p_trav,
                force: true,
                dry_run: false,
            },
        )
        .unwrap_err()
        .to_string();
        assert!(err.contains("traversal"), "{err}");

        // 2. Symlink member in tar rejected.
        let mut tar_sym = Vec::new();
        append_tar_file(&mut tar_sym, "config/uplink.toml", b"", 0o600, 1).unwrap();
        // Rewrite typeflag to symlink (`b'2'`) and recompute checksum.
        tar_sym[156] = b'2';
        tar_sym[148..156].fill(b' ');
        let chk: u64 = tar_sym[..512].iter().map(|&b| u64::from(b)).sum();
        tar_sym[148..156].copy_from_slice(format!("{chk:06o}\0 ").as_bytes());
        tar_sym.resize(tar_sym.len() + 1024, 0);
        let p_sym = write_gz("sym.tar.gz", &tar_sym);
        let err = run_restore(
            &target_cfg,
            &target_state,
            None,
            RestoreOptions {
                archive: p_sym,
                force: true,
                dry_run: false,
            },
        )
        .unwrap_err()
        .to_string();
        assert!(err.contains("symlink"), "{err}");

        // 3. Tampered SHA-256 rejected before touching disk.
        let manifest = BackupManifest {
            format: BACKUP_FORMAT.into(),
            version: BACKUP_VERSION,
            chaldea_version: "0.1.0".into(),
            created_at: 1,
            hostname: "spark-0".into(),
            include_history: false,
            files: vec![ManifestFile {
                archive_path: "config/uplink.toml".into(),
                sha256: "0".repeat(64),
                size: 10,
                mode: 0o600,
            }],
        };
        let mut tar_bad_sha = Vec::new();
        append_tar_file(
            &mut tar_bad_sha,
            "manifest.json",
            &serde_json::to_vec(&manifest).unwrap(),
            0o600,
            1,
        )
        .unwrap();
        append_tar_file(
            &mut tar_bad_sha,
            "config/uplink.toml",
            b"a = 12345\n",
            0o600,
            1,
        )
        .unwrap();
        tar_bad_sha.resize(tar_bad_sha.len() + 1024, 0);
        let p_sha = write_gz("bad-sha.tar.gz", &tar_bad_sha);
        let err = run_restore(
            &target_cfg,
            &target_state,
            None,
            RestoreOptions {
                archive: p_sha,
                force: true,
                dry_run: false,
            },
        )
        .unwrap_err()
        .to_string();
        assert!(err.contains("SHA-256"), "{err}");
        assert!(!target_cfg.exists());

        // 4. Extra unlisted file in archive rejected.
        let valid_toml = b"listen = \"127.0.0.1:8443\"\n";
        let manifest_ok = BackupManifest {
            format: BACKUP_FORMAT.into(),
            version: BACKUP_VERSION,
            chaldea_version: "0.1.0".into(),
            created_at: 1,
            hostname: "spark-0".into(),
            include_history: false,
            files: vec![ManifestFile {
                archive_path: "config/uplink.toml".into(),
                sha256: sha256_hex(valid_toml),
                size: valid_toml.len() as u64,
                mode: 0o600,
            }],
        };
        let mut tar_extra = Vec::new();
        append_tar_file(
            &mut tar_extra,
            "manifest.json",
            &serde_json::to_vec(&manifest_ok).unwrap(),
            0o600,
            1,
        )
        .unwrap();
        append_tar_file(&mut tar_extra, "config/uplink.toml", valid_toml, 0o600, 1).unwrap();
        append_tar_file(&mut tar_extra, "config/top.key", b"smuggled", 0o600, 1).unwrap();
        tar_extra.resize(tar_extra.len() + 1024, 0);
        let p_extra = write_gz("extra.tar.gz", &tar_extra);
        let err = run_restore(
            &target_cfg,
            &target_state,
            None,
            RestoreOptions {
                archive: p_extra,
                force: true,
                dry_run: false,
            },
        )
        .unwrap_err()
        .to_string();
        assert!(err.contains("unlisted"), "{err}");

        // 5. Unsupported future manifest version rejected.
        let mut manifest_v99 = manifest_ok;
        manifest_v99.version = 99;
        let mut tar_v99 = Vec::new();
        append_tar_file(
            &mut tar_v99,
            "manifest.json",
            &serde_json::to_vec(&manifest_v99).unwrap(),
            0o600,
            1,
        )
        .unwrap();
        append_tar_file(&mut tar_v99, "config/uplink.toml", valid_toml, 0o600, 1).unwrap();
        tar_v99.resize(tar_v99.len() + 1024, 0);
        let p_v99 = write_gz("v99.tar.gz", &tar_v99);
        let err = run_restore(
            &target_cfg,
            &target_state,
            None,
            RestoreOptions {
                archive: p_v99,
                force: true,
                dry_run: false,
            },
        )
        .unwrap_err()
        .to_string();
        assert!(err.contains("unsupported backup version"), "{err}");

        // 6. Destination symlink rejected even with --force.
        let valid_archive = root.join("valid.tar.gz");
        let src_cfg = root.join("src-cfg");
        let src_state = root.join("src-state");
        fs::create_dir_all(&src_cfg).unwrap();
        fs::write(src_cfg.join("uplink.toml"), valid_toml).unwrap();
        run_backup(
            &src_cfg,
            &src_state,
            BackupOptions {
                output: Some(valid_archive.clone()),
                include_history: false,
                force: false,
            },
        )
        .unwrap();

        let outside = root.join("outside.txt");
        fs::write(&outside, "DO NOT OVERWRITE").unwrap();
        fs::create_dir_all(&target_cfg).unwrap();
        std::os::unix::fs::symlink(&outside, target_cfg.join("uplink.toml")).unwrap();
        let err = run_restore(
            &target_cfg,
            &target_state,
            None,
            RestoreOptions {
                archive: valid_archive.clone(),
                force: true,
                dry_run: false,
            },
        )
        .unwrap_err()
        .to_string();
        assert!(err.contains("symlink"), "{err}");
        assert_eq!(fs::read_to_string(&outside).unwrap(), "DO NOT OVERWRITE");

        // 7. Symlinked archive input is refused symmetrically with output symlinks.
        let link_archive = root.join("link-valid.tar.gz");
        std::os::unix::fs::symlink(&valid_archive, &link_archive).unwrap();
        let err = run_restore(
            &root.join("fresh-sym-cfg"),
            &root.join("fresh-sym-state"),
            None,
            RestoreOptions {
                archive: link_archive,
                force: false,
                dry_run: true,
            },
        )
        .unwrap_err()
        .to_string();
        assert!(err.contains("symlink"), "{err}");

        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn backup_restore_protects_custom_tls_private_keys_tightens_dirs_and_includes_group_models() {
        let root =
            std::env::temp_dir().join(format!("chaldea-backup-perms-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        let src_cfg = root.join("src-cfg");
        let src_state = root.join("src-state");
        fs::create_dir_all(src_cfg.join("tls")).unwrap();
        fs::create_dir_all(&src_state).unwrap();

        fs::write(src_cfg.join("uplink.toml"), "listen = \"127.0.0.1:7575\"\n").unwrap();
        // Custom-named TLS private key without "key" in the filename + a public cert.
        fs::write(
            src_cfg.join("tls/priv.pem"),
            "-----BEGIN PRIVATE KEY-----\nSECRET\n-----END PRIVATE KEY-----\n",
        )
        .unwrap();
        fs::write(
            src_cfg.join("tls/ca.pem"),
            "-----BEGIN CERTIFICATE-----\nPUBLIC\n-----END CERTIFICATE-----\n",
        )
        .unwrap();
        fs::write(
            src_state.join("group-models.json"),
            r#"{"ds41f":{"model_id":"DeepSeek-V4.1-Flash"}}"#,
        )
        .unwrap();

        let archive = root.join("backup.tar.gz");
        run_backup(
            &src_cfg,
            &src_state,
            BackupOptions {
                output: Some(archive.clone()),
                include_history: false,
                force: false,
            },
        )
        .unwrap();

        // Pre-create target dirs with loose 0755 permissions to verify restore tightens them to 0700.
        let dst_cfg = root.join("dst-cfg");
        let dst_state = root.join("dst-state");
        fs::create_dir_all(&dst_cfg).unwrap();
        fs::create_dir_all(&dst_state).unwrap();
        fs::set_permissions(&dst_cfg, fs::Permissions::from_mode(0o755)).unwrap();
        fs::set_permissions(&dst_state, fs::Permissions::from_mode(0o755)).unwrap();

        let report = run_restore(
            &dst_cfg,
            &dst_state,
            None,
            RestoreOptions {
                archive,
                force: false,
                dry_run: false,
            },
        )
        .unwrap();
        assert!(
            report
                .restored_files
                .contains(&"config/tls/priv.pem".to_owned())
        );
        assert!(
            report
                .restored_files
                .contains(&"state/group-models.json".to_owned())
        );

        assert_eq!(
            fs::metadata(&dst_cfg).unwrap().permissions().mode() & 0o777,
            0o700
        );
        assert_eq!(
            fs::metadata(&dst_state).unwrap().permissions().mode() & 0o777,
            0o700
        );
        assert_eq!(
            fs::metadata(dst_cfg.join("tls/priv.pem"))
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o600
        );
        assert_eq!(
            fs::metadata(dst_cfg.join("tls/ca.pem"))
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o644
        );
        assert_eq!(
            fs::metadata(dst_state.join("group-models.json"))
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o600
        );

        let _ = fs::remove_dir_all(&root);
    }
}
