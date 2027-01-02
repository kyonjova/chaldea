//! Filesystem security helpers (`0700`/`0600` permissions, symlink refusal, atomic writes)
//! and size-bounded rotating JSONL audit logging.

use std::fs::{self, DirBuilder, File, OpenOptions, Permissions};
use std::io::{self, Read, Write};
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use ring::digest::{Context, SHA256};
use serde::{Deserialize, Serialize};

pub const AUDIT_LOG_FILENAME: &str = "gateway-audit.jsonl";
pub const AUDIT_LOG_ROTATED_FILENAME: &str = "gateway-audit.jsonl.1";
pub const AUDIT_LOCK_FILENAME: &str = ".gateway-audit.lock";
pub const AUDIT_LOG_MAX_BYTES: u64 = 1_048_576;

static TEMP_COUNTER: AtomicU64 = AtomicU64::new(0);

/// Cross-process advisory lock guard (`flock`) synchronizing audit-log appends/rotations
/// (`LOCK_EX`) with two-file online backup snapshots (`LOCK_SH`).
pub struct AuditLockGuard {
    #[cfg(unix)]
    file: File,
    exclusive: bool,
}

#[cfg(unix)]
impl Drop for AuditLockGuard {
    fn drop(&mut self) {
        use std::os::fd::AsRawFd;
        let _ = unsafe { libc::flock(self.file.as_raw_fd(), libc::LOCK_UN) };
    }
}

#[cfg(unix)]
fn acquire_audit_lock(dir: &Path, exclusive: bool) -> io::Result<AuditLockGuard> {
    use std::os::fd::AsRawFd;

    let lock_path = dir.join(AUDIT_LOCK_FILENAME);
    if let Some(meta) = reject_symlink(&lock_path)?
        && !meta.is_file()
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!(
                "audit lock path is not a regular file: {}",
                lock_path.display()
            ),
        ));
    }

    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW)
        .open(&lock_path)?;
    let meta = file.metadata()?;
    if !meta.is_file() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!(
                "audit lock path is not a regular file: {}",
                lock_path.display()
            ),
        ));
    }
    file.set_permissions(Permissions::from_mode(0o600))?;

    let op = if exclusive {
        libc::LOCK_EX
    } else {
        libc::LOCK_SH
    };
    loop {
        let rc = unsafe { libc::flock(file.as_raw_fd(), op) };
        if rc == 0 {
            break;
        }
        let err = io::Error::last_os_error();
        if err.kind() == io::ErrorKind::Interrupted {
            continue;
        }
        return Err(err);
    }

    Ok(AuditLockGuard { file, exclusive })
}

#[cfg(not(unix))]
fn acquire_audit_lock(_dir: &Path, exclusive: bool) -> io::Result<AuditLockGuard> {
    Ok(AuditLockGuard { exclusive })
}

/// Acquire a shared cross-process lock on `<dir>/.gateway-audit.lock` (`LOCK_SH`).
pub fn lock_audit_shared(dir: &Path) -> io::Result<AuditLockGuard> {
    acquire_audit_lock(dir, false)
}

/// Acquire an exclusive cross-process lock on `<dir>/.gateway-audit.lock` (`LOCK_EX`).
pub fn lock_audit_exclusive(dir: &Path) -> io::Result<AuditLockGuard> {
    acquire_audit_lock(dir, true)
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct AuditEvent {
    pub ts_ms: i64,
    pub action: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub target_id: Option<String>,
    pub detail: serde_json::Value,
}

#[derive(Debug)]
pub struct AuditLog {
    dir: PathBuf,
    active_path: PathBuf,
    rotated_path: PathBuf,
    max_bytes: u64,
}

/// Preflighted audit log append ready to be written after a SQLite transaction commits
/// while the caller still holds an exclusive [`AuditLockGuard`].
pub struct PreparedAuditWrite {
    line: String,
    needs_rotation: bool,
    file: File,
}

impl PreparedAuditWrite {
    /// Serialized JSON object for this audit event (without the trailing newline).
    pub fn event_json(&self) -> &str {
        self.line.trim_end_matches('\n')
    }
}

/// Checks `symlink_metadata` for `path`, returning an error if it is a symlink.
/// Returns `Ok(None)` when the path does not exist.
pub fn reject_symlink(path: &Path) -> io::Result<Option<fs::Metadata>> {
    match fs::symlink_metadata(path) {
        Ok(meta) => {
            if meta.file_type().is_symlink() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("refusing to operate on symlink: {}", path.display()),
                ));
            }
            Ok(Some(meta))
        }
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(err) => Err(err),
    }
}

/// Ensures `path` exists as a real directory (never a symlink) with mode `0700`.
pub fn ensure_private_dir_0700(path: &Path) -> io::Result<()> {
    if let Some(meta) = reject_symlink(path)? {
        if !meta.is_dir() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "expected directory, found non-directory: {}",
                    path.display()
                ),
            ));
        }
    } else {
        DirBuilder::new().recursive(true).mode(0o700).create(path)?;
    }

    let dir = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_DIRECTORY)
        .open(path)
        .map_err(|err| {
            if err.raw_os_error() == Some(libc::ELOOP) {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("refusing to operate on symlink: {}", path.display()),
                )
            } else {
                err
            }
        })?;

    dir.set_permissions(Permissions::from_mode(0o700))
}

/// Pre-creates a regular file with mode `0600` (refusing symlinks) and enforces `0600` on
/// the open file descriptor so library callers without process-wide `umask(0o077)` still
/// enforce strict owner-only permissions.
pub fn precreate_file_0600(path: &Path) -> io::Result<()> {
    if let Some(meta) = reject_symlink(path)?
        && !meta.is_file()
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("expected regular file: {}", path.display()),
        ));
    }

    let file = OpenOptions::new()
        .create(true)
        .write(true)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW)
        .open(path)?;

    let meta = file.metadata()?;
    if !meta.is_file() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("expected regular file: {}", path.display()),
        ));
    }
    file.set_permissions(Permissions::from_mode(0o600))
}

/// Atomically creates a brand-new regular file (`O_CREAT | O_EXCL | O_NOFOLLOW`) with
/// mode `0600`, failing if the target path already exists or is a symlink.
pub fn create_new_file_0600(path: &Path) -> io::Result<File> {
    let file = OpenOptions::new()
        .create_new(true)
        .write(true)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW)
        .open(path)?;
    file.set_permissions(Permissions::from_mode(0o600))?;
    Ok(file)
}

/// Enforces mode `0600` on an existing regular file, refusing symlinks via `O_NOFOLLOW`.
pub fn enforce_file_0600(path: &Path) -> io::Result<()> {
    let meta = reject_symlink(path)?.ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::NotFound,
            format!("file not found: {}", path.display()),
        )
    })?;
    if !meta.is_file() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("expected regular file: {}", path.display()),
        ));
    }

    let file = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW)
        .open(path)?;
    file.set_permissions(Permissions::from_mode(0o600))
}

/// Writes `data` to `path` via a sibling `0600` temporary file, `sync_all`, and atomic rename.
/// Refuses symlinks at the target path.
pub fn write_atomic_0600(path: &Path, data: &[u8]) -> io::Result<()> {
    if let Some(meta) = reject_symlink(path)?
        && !meta.is_file()
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("expected regular file target: {}", path.display()),
        ));
    }

    let parent = path.parent().ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("path has no parent directory: {}", path.display()),
        )
    })?;
    let file_name = path
        .file_name()
        .and_then(|n| n.to_str())
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "invalid UTF-8 file name"))?;

    let seq = TEMP_COUNTER.fetch_add(1, Ordering::Relaxed);
    let tmp_path = parent.join(format!(".{file_name}.tmp.{}.{seq}", std::process::id()));

    let write_result = (|| -> io::Result<()> {
        let mut tmp = create_new_file_0600(&tmp_path)?;
        tmp.write_all(data)?;
        tmp.sync_all()?;
        Ok(())
    })();

    if let Err(err) = write_result {
        let _ = fs::remove_file(&tmp_path);
        return Err(err);
    }

    if let Err(err) = fs::rename(&tmp_path, path) {
        let _ = fs::remove_file(&tmp_path);
        return Err(err);
    }

    if let Ok(dir_file) = File::open(parent) {
        let _ = dir_file.sync_all();
    }

    Ok(())
}

/// Computes lowercase hex SHA-256 of an in-memory byte slice.
pub fn sha256_hex(data: &[u8]) -> String {
    let mut ctx = Context::new(&SHA256);
    ctx.update(data);
    encode_hex(ctx.finish().as_ref())
}

/// Streams a regular file (refusing symlinks) and returns its lowercase hex SHA-256 digest
/// along with its exact byte length.
pub fn sha256_file_hex(path: &Path) -> io::Result<(u64, String)> {
    let meta = reject_symlink(path)?.ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::NotFound,
            format!("file not found: {}", path.display()),
        )
    })?;
    if !meta.is_file() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("expected regular file: {}", path.display()),
        ));
    }

    let mut file = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW)
        .open(path)?;
    let mut ctx = Context::new(&SHA256);
    let mut buf = [0u8; 64 * 1024];
    let mut total = 0u64;
    loop {
        let n = file.read(&mut buf)?;
        if n == 0 {
            break;
        }
        ctx.update(&buf[..n]);
        total = total.saturating_add(n as u64);
    }
    Ok((total, encode_hex(ctx.finish().as_ref())))
}

fn encode_hex(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}

impl AuditLog {
    pub fn open(dir: &Path) -> io::Result<Self> {
        Self::open_with_max_bytes(dir, AUDIT_LOG_MAX_BYTES)
    }

    pub fn open_with_max_bytes(dir: &Path, max_bytes: u64) -> io::Result<Self> {
        ensure_private_dir_0700(dir)?;
        let active_path = dir.join(AUDIT_LOG_FILENAME);
        let rotated_path = dir.join(AUDIT_LOG_ROTATED_FILENAME);
        precreate_file_0600(&dir.join(AUDIT_LOCK_FILENAME))?;
        precreate_file_0600(&active_path)?;
        if reject_symlink(&rotated_path)?.is_some() {
            enforce_file_0600(&rotated_path)?;
        }
        Ok(Self {
            dir: dir.to_path_buf(),
            active_path,
            rotated_path,
            max_bytes,
        })
    }

    pub fn dir(&self) -> &Path {
        &self.dir
    }

    pub fn active_path(&self) -> &Path {
        &self.active_path
    }

    pub fn rotated_path(&self) -> &Path {
        &self.rotated_path
    }

    fn format_event_line(&self, event: &AuditEvent) -> io::Result<String> {
        let mut line = serde_json::to_string(event)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        line.push('\n');

        if (line.len() as u64) > self.max_bytes {
            let fallback = AuditEvent {
                ts_ms: event.ts_ms,
                action: event.action.clone(),
                target_id: event.target_id.clone(),
                detail: serde_json::json!({ "truncated": true }),
            };
            line = serde_json::to_string(&fallback)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
            line.push('\n');
            if (line.len() as u64) > self.max_bytes {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "audit event exceeds maximum log size even after truncation",
                ));
            }
        }
        Ok(line)
    }

    /// Validates and opens the `0600` regular audit log target under an exclusive lock
    /// without writing any bytes yet, allowing callers to commit SQLite first and abort
    /// before commit if the audit target is unwritable, a directory, or a symlink.
    pub fn prepare_locked(
        &self,
        lock: &AuditLockGuard,
        event: &AuditEvent,
    ) -> io::Result<PreparedAuditWrite> {
        let line = self.format_event_line(event)?;
        self.prepare_formatted_line_locked(lock, line)
    }

    /// Validates and opens the `0600` regular audit log target for a pre-serialized JSON
    /// audit line (used when replaying staged recovery records).
    pub fn prepare_raw_line_locked(
        &self,
        lock: &AuditLockGuard,
        event_json: &str,
    ) -> io::Result<PreparedAuditWrite> {
        let trimmed = event_json.trim_end_matches(['\r', '\n']);
        let mut line = String::with_capacity(trimmed.len() + 1);
        line.push_str(trimmed);
        line.push('\n');
        if (line.len() as u64) > self.max_bytes {
            let parsed: AuditEvent = serde_json::from_str(trimmed)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
            line = self.format_event_line(&parsed)?;
        }
        self.prepare_formatted_line_locked(lock, line)
    }

    fn prepare_formatted_line_locked(
        &self,
        lock: &AuditLockGuard,
        line: String,
    ) -> io::Result<PreparedAuditWrite> {
        if !lock.exclusive {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "exclusive audit lock is required for audit log writes",
            ));
        }

        let current_len = match reject_symlink(&self.active_path)? {
            Some(meta) => {
                if !meta.is_file() {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        format!(
                            "audit log path is not a regular file: {}",
                            self.active_path.display()
                        ),
                    ));
                }
                meta.len()
            }
            None => {
                precreate_file_0600(&self.active_path)?;
                0
            }
        };

        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .mode(0o600)
            .custom_flags(libc::O_NOFOLLOW)
            .open(&self.active_path)
            .map_err(|err| {
                if err.raw_os_error() == Some(libc::ELOOP) {
                    io::Error::new(
                        io::ErrorKind::InvalidInput,
                        format!(
                            "refusing to operate on symlink: {}",
                            self.active_path.display()
                        ),
                    )
                } else {
                    err
                }
            })?;
        let meta = file.metadata()?;
        if !meta.is_file() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "audit log path is not a regular file: {}",
                    self.active_path.display()
                ),
            ));
        }
        file.set_permissions(Permissions::from_mode(0o600))?;

        let needs_rotation =
            current_len > 0 && current_len.saturating_add(line.len() as u64) > self.max_bytes;
        if needs_rotation
            && let Some(rot_meta) = reject_symlink(&self.rotated_path)?
            && !rot_meta.is_file()
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "rotated audit log path is not a regular file: {}",
                    self.rotated_path.display()
                ),
            ));
        }

        Ok(PreparedAuditWrite {
            line,
            needs_rotation,
            file,
        })
    }

    /// Writes and `sync_data()`s a preflighted audit event (performing `.1` rotation first
    /// when required) while the caller holds the exclusive [`AuditLockGuard`].
    pub fn commit_prepared_locked(
        &mut self,
        lock: &AuditLockGuard,
        mut prepared: PreparedAuditWrite,
    ) -> io::Result<()> {
        if !lock.exclusive {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "exclusive audit lock is required for audit log writes",
            ));
        }

        if prepared.needs_rotation {
            drop(prepared.file);
            if let Some(rot_meta) = reject_symlink(&self.rotated_path)?
                && !rot_meta.is_file()
            {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!(
                        "rotated audit log path is not a regular file: {}",
                        self.rotated_path.display()
                    ),
                ));
            }
            fs::rename(&self.active_path, &self.rotated_path)?;
            if let Some(parent) = self.active_path.parent()
                && let Ok(dir_file) = File::open(parent)
            {
                let _ = dir_file.sync_all();
            }
            enforce_file_0600(&self.rotated_path)?;
            precreate_file_0600(&self.active_path)?;

            let mut file = OpenOptions::new()
                .create(true)
                .append(true)
                .mode(0o600)
                .custom_flags(libc::O_NOFOLLOW)
                .open(&self.active_path)?;
            file.set_permissions(Permissions::from_mode(0o600))?;
            file.write_all(prepared.line.as_bytes())?;
            return file.sync_data();
        }

        prepared.file.write_all(prepared.line.as_bytes())?;
        prepared.file.sync_data()
    }

    /// Reads the last non-empty JSONL line from the active audit log under an active lock.
    pub fn last_line_locked(&self, _lock: &AuditLockGuard) -> io::Result<Option<String>> {
        let mut file = match OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW)
            .open(&self.active_path)
        {
            Ok(f) => f,
            Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(err) if err.raw_os_error() == Some(libc::ELOOP) => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!(
                        "refusing to operate on symlink: {}",
                        self.active_path.display()
                    ),
                ));
            }
            Err(err) => return Err(err),
        };
        let meta = file.metadata()?;
        if !meta.is_file() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "audit log path is not a regular file: {}",
                    self.active_path.display()
                ),
            ));
        }
        let mut raw = Vec::new();
        file.read_to_end(&mut raw)?;
        let last = raw
            .split(|&b| b == b'\n')
            .rev()
            .map(|line| line.strip_suffix(b"\r").unwrap_or(line))
            .find(|line| !line.is_empty());
        match last {
            Some(bytes) => {
                let s = std::str::from_utf8(bytes)
                    .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
                Ok(Some(s.to_owned()))
            }
            None => Ok(None),
        }
    }

    /// Appends a single JSONL audit event, rotating `gateway-audit.jsonl` to `.1` before
    /// writing whenever `current_len + line.len() > max_bytes` so the active file never
    /// exceeds the configured cap (default 1 MiB, 2 MiB total across active + rotated).
    pub fn append(&mut self, event: &AuditEvent) -> io::Result<()> {
        let lock = lock_audit_exclusive(&self.dir)?;
        let prepared = self.prepare_locked(&lock, event)?;
        self.commit_prepared_locked(&lock, prepared)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::os::unix::fs::{PermissionsExt, symlink};
    use std::sync::atomic::{AtomicU64, Ordering};

    struct TempDir(PathBuf);

    impl TempDir {
        fn new(prefix: &str) -> Self {
            static COUNTER: AtomicU64 = AtomicU64::new(0);
            let n = COUNTER.fetch_add(1, Ordering::Relaxed);
            let path = std::env::temp_dir().join(format!(
                "chaldea-gw-fssec-{prefix}-{}-{n}",
                std::process::id()
            ));
            let _ = fs::remove_dir_all(&path);
            fs::create_dir_all(&path).expect("create temp root");
            Self(path)
        }

        fn path(&self) -> &Path {
            &self.0
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn ensure_private_dir_creates_0700_and_tightens_existing() {
        let root = TempDir::new("dir");
        let dir = root.path().join("private");
        ensure_private_dir_0700(&dir).expect("create 0700 dir");
        let mode = fs::symlink_metadata(&dir).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o700);

        fs::set_permissions(&dir, fs::Permissions::from_mode(0o755)).unwrap();
        ensure_private_dir_0700(&dir).expect("tighten dir to 0700");
        let mode = fs::symlink_metadata(&dir).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o700);
    }

    #[test]
    fn ensure_private_dir_refuses_symlink() {
        let root = TempDir::new("dir-sym");
        let real = root.path().join("real");
        fs::create_dir(&real).unwrap();
        let link = root.path().join("link");
        symlink(&real, &link).unwrap();

        let err = ensure_private_dir_0700(&link).expect_err("must reject symlink dir");
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
    }

    #[test]
    fn precreate_and_enforce_file_0600_and_reject_symlinks() {
        let root = TempDir::new("file");
        let f = root.path().join("secret.db");
        precreate_file_0600(&f).expect("precreate file");
        let mode = fs::symlink_metadata(&f).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600);

        fs::set_permissions(&f, fs::Permissions::from_mode(0o644)).unwrap();
        enforce_file_0600(&f).expect("enforce 0600");
        let mode = fs::symlink_metadata(&f).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600);

        let link = root.path().join("link.db");
        symlink(&f, &link).unwrap();
        assert!(precreate_file_0600(&link).is_err());
        assert!(enforce_file_0600(&link).is_err());
        assert!(write_atomic_0600(&link, b"nope").is_err());
    }

    #[test]
    fn write_atomic_0600_writes_content_with_strict_mode() {
        let root = TempDir::new("atomic");
        let f = root.path().join("manifest.json");
        write_atomic_0600(&f, b"{\"ok\":true}\n").expect("atomic write");
        assert_eq!(fs::read(&f).unwrap(), b"{\"ok\":true}\n");
        let mode = fs::symlink_metadata(&f).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600);
    }

    #[test]
    fn audit_log_enforces_pre_write_1mib_rotation_cap_and_0600_modes() {
        let root = TempDir::new("audit-1mib");
        let mut audit = AuditLog::open(root.path()).expect("open audit log");
        let active = root.path().join(AUDIT_LOG_FILENAME);
        let rotated = root.path().join(AUDIT_LOG_ROTATED_FILENAME);

        let mode = fs::symlink_metadata(&active).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600);

        // Write 8 KiB payloads until we cross 1 MiB to trigger rotation.
        let payload = "x".repeat(8000);
        for i in 0..140 {
            audit
                .append(&AuditEvent {
                    ts_ms: 1_700_000_000_000 + i,
                    action: "key.create".to_string(),
                    target_id: Some(format!("id-{i}")),
                    detail: serde_json::json!({ "note": payload }),
                })
                .expect("append audit event");
            let active_len = fs::symlink_metadata(&active).unwrap().len();
            assert!(
                active_len <= AUDIT_LOG_MAX_BYTES,
                "active audit log exceeded 1 MiB cap: {active_len}"
            );
        }

        assert!(rotated.exists(), "rotated audit log .1 must be created");
        let active_meta = fs::symlink_metadata(&active).unwrap();
        let rotated_meta = fs::symlink_metadata(&rotated).unwrap();
        assert_eq!(active_meta.permissions().mode() & 0o777, 0o600);
        assert_eq!(rotated_meta.permissions().mode() & 0o777, 0o600);
        assert!(active_meta.len() <= AUDIT_LOG_MAX_BYTES);
        assert!(rotated_meta.len() <= AUDIT_LOG_MAX_BYTES);
        assert!(active_meta.len() + rotated_meta.len() <= 2 * AUDIT_LOG_MAX_BYTES);
    }

    #[test]
    fn audit_log_bounds_single_oversized_entry_safely() {
        let root = TempDir::new("audit-oversized");
        let mut audit = AuditLog::open_with_max_bytes(root.path(), 512).expect("open small audit");
        let active = root.path().join(AUDIT_LOG_FILENAME);

        audit
            .append(&AuditEvent {
                ts_ms: 1_700_000_000_000,
                action: "key.update".to_string(),
                target_id: Some("k1".to_string()),
                detail: serde_json::json!({ "huge": "z".repeat(2048) }),
            })
            .expect("oversized event should be truncated safely");

        let content = fs::read_to_string(&active).unwrap();
        assert!(content.len() <= 512);
        let parsed: AuditEvent = serde_json::from_str(content.trim()).unwrap();
        assert_eq!(parsed.action, "key.update");
        assert_eq!(parsed.detail["truncated"], serde_json::json!(true));

        let lock_mode = fs::symlink_metadata(root.path().join(AUDIT_LOCK_FILENAME))
            .unwrap()
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(lock_mode, 0o600);
    }

    #[test]
    fn audit_lock_refuses_symlink_lockfile() {
        let root = TempDir::new("audit-lock-sym");
        let target = root.path().join("decoy");
        fs::write(&target, b"decoy").unwrap();
        symlink(&target, root.path().join(AUDIT_LOCK_FILENAME)).unwrap();

        assert!(lock_audit_shared(root.path()).is_err());
        assert!(lock_audit_exclusive(root.path()).is_err());
    }
}
