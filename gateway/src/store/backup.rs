//! Online SQLite backup snapshotter (`rusqlite::backup::Backup`), `PRAGMA integrity_check`
//! verification, audit-log copying, and SHA-256 `manifest.json` generation.

use std::ffi::OsString;
use std::fs::{self, OpenOptions};
use std::io::{self, Read};
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Component, Path, PathBuf};
use std::time::Duration;

use rusqlite::backup::Backup;
use rusqlite::{Connection, OpenFlags};
use serde::{Deserialize, Serialize};

use crate::fs_sec::{
    AUDIT_LOG_FILENAME, AUDIT_LOG_ROTATED_FILENAME, create_new_file_0600, enforce_file_0600,
    ensure_private_dir_0700, lock_audit_shared, reject_symlink, sha256_file_hex, sha256_hex,
    write_atomic_0600,
};

use super::migrations::{GATEWAY_DB_FILENAME, GATEWAY_LOGS_DB_FILENAME};
use super::{StoreError, now_unix_ms};

pub const BACKUP_MANIFEST_FILENAME: &str = "manifest.json";
pub const BACKUP_MANIFEST_VERSION: u32 = 1;
const BACKUP_STEP_PAGES: i32 = 256;
const BACKUP_STEP_SLEEP: Duration = Duration::from_millis(10);

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct BackupFileEntry {
    pub name: String,
    pub bytes: u64,
    pub sha256: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct BackupManifest {
    pub version: u32,
    pub created_at_ms: i64,
    pub include_logs: bool,
    pub files: Vec<BackupFileEntry>,
}

/// Verifies a SQLite database file by opening it read-only, collecting ALL rows returned
/// by `PRAGMA integrity_check`, explicitly closing the connection, and requiring `["ok"]`.
pub fn verify_sqlite_integrity(db_path: &Path) -> Result<(), StoreError> {
    let meta = reject_symlink(db_path)?.ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::NotFound,
            format!("SQLite snapshot not found: {}", db_path.display()),
        )
    })?;
    if !meta.is_file() {
        return Err(StoreError::InvalidInput(format!(
            "SQLite snapshot path is not a regular file: {}",
            db_path.display()
        )));
    }

    let conn = Connection::open_with_flags(
        db_path,
        OpenFlags::SQLITE_OPEN_READ_ONLY
            | OpenFlags::SQLITE_OPEN_NO_MUTEX
            | OpenFlags::SQLITE_OPEN_NOFOLLOW,
    )?;
    let rows_result: Result<Vec<String>, rusqlite::Error> = (|| {
        let mut stmt = conn.prepare("PRAGMA integrity_check")?;
        let iter = stmt.query_map([], |row| row.get::<_, String>(0))?;
        let mut rows = Vec::new();
        for item in iter {
            rows.push(item?);
        }
        Ok(rows)
    })();

    let close_res = conn.close();
    let rows = rows_result?;
    if let Err((_, err)) = close_res {
        return Err(StoreError::Sqlite(err));
    }

    if rows.len() == 1 && rows[0] == "ok" {
        Ok(())
    } else {
        Err(StoreError::IntegrityCheckFailed(rows))
    }
}

fn resolve_nonexistent_or_existing_path(path: &Path) -> Result<PathBuf, StoreError> {
    let abs = if path.is_relative() {
        std::env::current_dir()?.join(path)
    } else {
        path.to_path_buf()
    };

    // Resolve components from the root forward, canonicalizing existing prefixes before
    // applying any `..` so symlinks traversed prior to `ParentDir` cannot bypass containment.
    let components: Vec<Component<'_>> = abs.components().collect();
    let last_idx = components.len().saturating_sub(1);
    let mut resolved = PathBuf::new();
    let mut missing_tail: Vec<OsString> = Vec::new();

    for (idx, comp) in components.into_iter().enumerate() {
        match comp {
            Component::Prefix(p) => resolved.push(p.as_os_str()),
            Component::RootDir => resolved.push(comp.as_os_str()),
            Component::CurDir => {}
            Component::ParentDir => {
                if missing_tail.pop().is_none() {
                    resolved.pop();
                    if !resolved.as_os_str().is_empty() {
                        resolved = fs::canonicalize(&resolved)?;
                    }
                }
            }
            Component::Normal(part) => {
                if !missing_tail.is_empty() {
                    missing_tail.push(part.to_os_string());
                    continue;
                }
                let candidate = resolved.join(part);
                match fs::symlink_metadata(&candidate) {
                    Ok(meta) => {
                        if meta.file_type().is_symlink() && idx == last_idx {
                            return Err(StoreError::Io(io::Error::new(
                                io::ErrorKind::InvalidInput,
                                format!(
                                    "refusing to use symlink as backup output: {}",
                                    path.display()
                                ),
                            )));
                        }
                        resolved = fs::canonicalize(&candidate)?;
                    }
                    Err(err) if err.kind() == io::ErrorKind::NotFound => {
                        missing_tail.push(part.to_os_string());
                    }
                    Err(err) => return Err(StoreError::Io(err)),
                }
            }
        }
    }

    for part in missing_tail {
        resolved.push(part);
    }
    Ok(resolved)
}

fn sidecar_path(db_path: &Path, suffix: &str) -> PathBuf {
    let mut os = db_path.as_os_str().to_os_string();
    os.push(suffix);
    PathBuf::from(os)
}

fn remove_db_and_sidecars(db_path: &Path) {
    let _ = fs::remove_file(db_path);
    for suffix in ["-journal", "-wal", "-shm"] {
        let _ = fs::remove_file(sidecar_path(db_path, suffix));
    }
}

fn assert_no_wal_sidecars_for_db(db_path: &Path) -> Result<(), StoreError> {
    for suffix in ["-wal", "-shm"] {
        let sidecar = sidecar_path(db_path, suffix);
        if fs::symlink_metadata(&sidecar).is_ok() {
            return Err(StoreError::BackupConflict(format!(
                "stray SQLite sidecar file left in backup output: {}",
                sidecar.display()
            )));
        }
    }
    Ok(())
}

fn assert_no_wal_sidecars_in_dir(out_dir: &Path) -> Result<(), StoreError> {
    for entry in fs::read_dir(out_dir)? {
        let entry = entry?;
        let name = entry.file_name();
        let name_str = name.to_string_lossy();
        if name_str.ends_with("-wal") || name_str.ends_with("-shm") {
            return Err(StoreError::BackupConflict(format!(
                "stray SQLite sidecar file left in backup output: {}",
                entry.path().display()
            )));
        }
    }
    Ok(())
}

fn snapshot_sqlite_db(
    src_path: &Path,
    dst_path: &Path,
    entry_name: &str,
) -> Result<BackupFileEntry, StoreError> {
    let src_meta = reject_symlink(src_path)?.ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::NotFound,
            format!("source SQLite database not found: {}", src_path.display()),
        )
    })?;
    if !src_meta.is_file() {
        return Err(StoreError::InvalidInput(format!(
            "source SQLite path is not a regular file: {}",
            src_path.display()
        )));
    }
    for suffix in ["-wal", "-shm"] {
        reject_symlink(&sidecar_path(src_path, suffix))?;
    }

    let src = Connection::open_with_flags(
        src_path,
        OpenFlags::SQLITE_OPEN_READ_ONLY
            | OpenFlags::SQLITE_OPEN_NO_MUTEX
            | OpenFlags::SQLITE_OPEN_NOFOLLOW,
    )?;
    src.pragma_update(None, "busy_timeout", 5000)?;

    // Pre-create destination with O_CREAT | O_EXCL | O_NOFOLLOW and mode 0600.
    let created = create_new_file_0600(dst_path)?;
    drop(created);

    let mut dst = match Connection::open_with_flags(
        dst_path,
        OpenFlags::SQLITE_OPEN_READ_WRITE
            | OpenFlags::SQLITE_OPEN_NO_MUTEX
            | OpenFlags::SQLITE_OPEN_NOFOLLOW,
    ) {
        Ok(conn) => conn,
        Err(err) => {
            remove_db_and_sidecars(dst_path);
            let _ = src.close();
            return Err(StoreError::Sqlite(err));
        }
    };

    let backup_result = (|| -> Result<(), StoreError> {
        let backup = Backup::new(&src, &mut dst)?;
        backup.run_to_completion(BACKUP_STEP_PAGES, BACKUP_STEP_SLEEP, None)?;
        drop(backup);

        // Convert the standalone snapshot back to DELETE journal mode so page 1 does
        // not retain WAL header flags and neither closing nor read-only integrity checks
        // leave -wal/-shm sidecars in the backup directory.
        let _: String = dst.query_row("PRAGMA journal_mode = DELETE", [], |r| r.get(0))?;
        Ok(())
    })();

    let dst_close = dst.close();
    let src_close = src.close();

    if let Err(err) = backup_result {
        remove_db_and_sidecars(dst_path);
        return Err(err);
    }
    if let Err((_, err)) = dst_close {
        remove_db_and_sidecars(dst_path);
        return Err(StoreError::Sqlite(err));
    }
    if let Err((_, err)) = src_close {
        remove_db_and_sidecars(dst_path);
        return Err(StoreError::Sqlite(err));
    }

    enforce_file_0600(dst_path)?;
    assert_no_wal_sidecars_for_db(dst_path)?;

    verify_sqlite_integrity(dst_path)?;
    assert_no_wal_sidecars_for_db(dst_path)?;

    let (bytes, sha256) = sha256_file_hex(dst_path)?;
    Ok(BackupFileEntry {
        name: entry_name.to_string(),
        bytes,
        sha256,
    })
}

fn sanitize_and_validate_audit_jsonl(
    filename: &str,
    mut data: Vec<u8>,
) -> Result<Vec<u8>, StoreError> {
    // Trim any incomplete trailing line (not yet terminated by `\n`) that may have been
    // observed mid-write from a concurrent AuditLog::append.
    if !data.is_empty() && !data.ends_with(b"\n") {
        match data.iter().rposition(|&b| b == b'\n') {
            Some(last_nl) => data.truncate(last_nl + 1),
            None => data.clear(),
        }
    }

    for (idx, line) in data.split(|&b| b == b'\n').enumerate() {
        if line.is_empty() {
            continue;
        }
        serde_json::from_slice::<serde_json::Value>(line).map_err(|err| {
            StoreError::IntegrityCheckFailed(vec![format!(
                "{filename} line {} is not valid JSON: {err}",
                idx + 1
            )])
        })?;
    }

    Ok(data)
}

fn copy_audit_if_present(
    data_dir: &Path,
    staging_dir: &Path,
    filename: &str,
) -> Result<Option<BackupFileEntry>, StoreError> {
    let src_path = data_dir.join(filename);
    let mut file = match OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW)
        .open(&src_path)
    {
        Ok(file) => file,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(err) if err.raw_os_error() == Some(libc::ELOOP) => {
            return Err(StoreError::Io(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("refusing to operate on symlink: {}", src_path.display()),
            )));
        }
        Err(err) => return Err(StoreError::Io(err)),
    };

    let meta = file.metadata()?;
    if !meta.is_file() {
        return Err(StoreError::InvalidInput(format!(
            "audit file is not a regular file: {}",
            src_path.display()
        )));
    }

    // Read once from the validated fd, trim any concurrent partial trailing line, validate
    // every complete JSON line, and hash the exact sanitized bytes written.
    let mut raw = Vec::new();
    file.read_to_end(&mut raw)?;
    let data = sanitize_and_validate_audit_jsonl(filename, raw)?;
    let dst_path = staging_dir.join(filename);
    write_atomic_0600(&dst_path, &data)?;
    enforce_file_0600(&dst_path)?;

    Ok(Some(BackupFileEntry {
        name: filename.to_string(),
        bytes: data.len() as u64,
        sha256: sha256_hex(&data),
    }))
}

struct StagingDirGuard {
    path: PathBuf,
    armed: bool,
}

impl StagingDirGuard {
    fn create_sibling(out_dir: &Path) -> Result<Self, StoreError> {
        use std::os::unix::fs::DirBuilderExt;
        use std::sync::atomic::{AtomicU64, Ordering};

        static STAGE_SEQ: AtomicU64 = AtomicU64::new(0);
        let parent = out_dir.parent().ok_or_else(|| {
            StoreError::InvalidInput(format!(
                "backup output directory has no parent: {}",
                out_dir.display()
            ))
        })?;
        let parent_dir = if parent.as_os_str().is_empty() {
            Path::new(".")
        } else {
            parent
        };
        if !parent_dir.exists() {
            fs::DirBuilder::new()
                .recursive(true)
                .mode(0o700)
                .create(parent_dir)?;
        }
        let base_name = out_dir
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("backup");
        let seq = STAGE_SEQ.fetch_add(1, Ordering::Relaxed);
        let staging_path =
            parent_dir.join(format!(".{base_name}.staging.{}.{seq}", std::process::id()));
        fs::DirBuilder::new().mode(0o700).create(&staging_path)?;
        ensure_private_dir_0700(&staging_path)?;
        Ok(Self {
            path: staging_path,
            armed: true,
        })
    }

    fn path(&self) -> &Path {
        &self.path
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for StagingDirGuard {
    fn drop(&mut self) {
        if self.armed {
            let _ = fs::remove_dir_all(&self.path);
        }
    }
}

fn publish_staged_backup(
    staging: &mut StagingDirGuard,
    out_dir: &Path,
    staged_names: &[String],
) -> Result<(), StoreError> {
    let out_exists = match reject_symlink(out_dir)? {
        Some(meta) => {
            if !meta.is_dir() {
                return Err(StoreError::InvalidInput(format!(
                    "backup output path exists and is not a directory: {}",
                    out_dir.display()
                )));
            }
            true
        }
        None => false,
    };

    if !out_exists {
        fs::rename(staging.path(), out_dir)?;
        staging.disarm();
        if let Some(parent) = out_dir.parent() {
            let parent_dir = if parent.as_os_str().is_empty() {
                Path::new(".")
            } else {
                parent
            };
            if let Ok(f) = fs::File::open(parent_dir) {
                let _ = f.sync_all();
            }
        }
        return Ok(());
    }

    // `out_dir` already exists: try atomic directory replace first (succeeds when empty).
    if fs::rename(staging.path(), out_dir).is_ok() {
        staging.disarm();
        if let Some(parent) = out_dir.parent()
            && let Ok(f) = fs::File::open(if parent.as_os_str().is_empty() {
                Path::new(".")
            } else {
                parent
            })
        {
            let _ = f.sync_all();
        }
        return Ok(());
    }

    // `out_dir` exists and contains unrelated non-protected files: enforce 0700 and move
    // staged artifacts into place with manifest.json last, rolling back on error.
    ensure_private_dir_0700(out_dir)?;
    let mut moved: Vec<PathBuf> = Vec::with_capacity(staged_names.len());
    for name in staged_names {
        let src = staging.path().join(name);
        let dst = out_dir.join(name);
        if let Err(err) = fs::rename(&src, &dst) {
            for p in moved {
                let _ = fs::remove_file(p);
            }
            return Err(StoreError::Io(err));
        }
        moved.push(dst);
    }
    if let Ok(f) = fs::File::open(out_dir) {
        let _ = f.sync_all();
    }
    // Staging dir is now empty and cleaned up by `StagingDirGuard::drop`.
    Ok(())
}

/// Runs an online, integrity-checked backup of `gateway.db`, optional `gateway-logs.db`,
/// and present audit logs (`gateway-audit.jsonl` and `.1`), writing `manifest.json` (`0600`).
///
/// All artifacts are staged in a unique temporary sibling directory (`0700`) and published
/// atomically into `out_dir` only after `manifest.json` succeeds, so any failed backup leaves
/// `out_dir` clean for immediate retry into the same path.
pub fn run_backup(
    data_dir: &Path,
    out_dir: &Path,
    include_logs: bool,
) -> Result<BackupManifest, StoreError> {
    let data_meta = reject_symlink(data_dir)?.ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::NotFound,
            format!("data directory not found: {}", data_dir.display()),
        )
    })?;
    if !data_meta.is_dir() {
        return Err(StoreError::InvalidInput(format!(
            "data directory is not a directory: {}",
            data_dir.display()
        )));
    }

    let gw_src = data_dir.join(GATEWAY_DB_FILENAME);
    let gw_meta = reject_symlink(&gw_src)?.ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::NotFound,
            format!("gateway.db not found in {}", data_dir.display()),
        )
    })?;
    if !gw_meta.is_file() {
        return Err(StoreError::InvalidInput(format!(
            "gateway.db is not a regular file: {}",
            gw_src.display()
        )));
    }

    let canon_data = fs::canonicalize(data_dir)?;
    let resolved_out = resolve_nonexistent_or_existing_path(out_dir)?;
    if resolved_out == canon_data || resolved_out.starts_with(&canon_data) {
        return Err(StoreError::BackupConflict(format!(
            "backup output directory {} must not equal or reside inside data directory {}",
            out_dir.display(),
            data_dir.display()
        )));
    }

    // Refuse overwriting any existing backup target or stray WAL sidecar in out_dir.
    const PROTECTED_TARGETS: &[&str] = &[
        GATEWAY_DB_FILENAME,
        "gateway.db-wal",
        "gateway.db-shm",
        GATEWAY_LOGS_DB_FILENAME,
        "gateway-logs.db-wal",
        "gateway-logs.db-shm",
        AUDIT_LOG_FILENAME,
        AUDIT_LOG_ROTATED_FILENAME,
        BACKUP_MANIFEST_FILENAME,
    ];
    if let Some(out_meta) = reject_symlink(out_dir)? {
        if !out_meta.is_dir() {
            return Err(StoreError::InvalidInput(format!(
                "backup output path exists and is not a directory: {}",
                out_dir.display()
            )));
        }
        let canon_out = fs::canonicalize(out_dir)?;
        if canon_out == canon_data || canon_out.starts_with(&canon_data) {
            return Err(StoreError::BackupConflict(format!(
                "backup output directory {} must not equal or reside inside data directory {}",
                out_dir.display(),
                data_dir.display()
            )));
        }
        for name in PROTECTED_TARGETS {
            let candidate = out_dir.join(name);
            if fs::symlink_metadata(&candidate).is_ok() {
                return Err(StoreError::BackupConflict(format!(
                    "refusing to overwrite existing backup target: {}",
                    candidate.display()
                )));
            }
        }
    }

    let mut staging = StagingDirGuard::create_sibling(out_dir)?;
    let stage_path = staging.path().to_path_buf();

    let mut files = Vec::new();
    {
        // Hold the shared audit lock across SQLite snapshots and audit log copies so
        // concurrent admin mutations (which hold the exclusive lock across commit +
        // audit append) never expose a half-applied DB/audit pair in a snapshot.
        let _audit_lock = lock_audit_shared(data_dir)?;
        files.push(snapshot_sqlite_db(
            &gw_src,
            &stage_path.join(GATEWAY_DB_FILENAME),
            GATEWAY_DB_FILENAME,
        )?);

        if include_logs {
            let logs_src = data_dir.join(GATEWAY_LOGS_DB_FILENAME);
            if reject_symlink(&logs_src)?.is_some() {
                files.push(snapshot_sqlite_db(
                    &logs_src,
                    &stage_path.join(GATEWAY_LOGS_DB_FILENAME),
                    GATEWAY_LOGS_DB_FILENAME,
                )?);
            }
        }

        if let Some(entry) = copy_audit_if_present(data_dir, &stage_path, AUDIT_LOG_FILENAME)? {
            files.push(entry);
        }
        if let Some(entry) =
            copy_audit_if_present(data_dir, &stage_path, AUDIT_LOG_ROTATED_FILENAME)?
        {
            files.push(entry);
        }
    }

    assert_no_wal_sidecars_in_dir(&stage_path)?;

    let manifest = BackupManifest {
        version: BACKUP_MANIFEST_VERSION,
        created_at_ms: now_unix_ms(),
        include_logs,
        files,
    };

    let mut manifest_bytes = serde_json::to_vec_pretty(&manifest)
        .map_err(|e| StoreError::InvalidInput(format!("failed to serialize manifest: {e}")))?;
    manifest_bytes.push(b'\n');
    write_atomic_0600(&stage_path.join(BACKUP_MANIFEST_FILENAME), &manifest_bytes)?;

    let mut staged_names: Vec<String> = manifest.files.iter().map(|f| f.name.clone()).collect();
    staged_names.push(BACKUP_MANIFEST_FILENAME.to_string());
    publish_staged_backup(&mut staging, out_dir, &staged_names)?;

    Ok(manifest)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fs_sec::{
        AUDIT_LOG_FILENAME, AUDIT_LOG_ROTATED_FILENAME, AuditEvent, AuditLog, sha256_file_hex,
    };
    use crate::store::keys::CreateKeyInput;
    use crate::store::logs::RequestLogEvent;
    use crate::store::migrations::{GATEWAY_DB_FILENAME, GATEWAY_LOGS_DB_FILENAME};
    use crate::store::{GatewayStore, GatewayStoreConfig};
    use std::fs::{self, OpenOptions};
    use std::io::{Seek, SeekFrom, Write};
    use std::os::unix::fs::{PermissionsExt, symlink};
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::Duration;

    struct TempDir(PathBuf);

    impl TempDir {
        fn new(prefix: &str) -> Self {
            static COUNTER: AtomicU64 = AtomicU64::new(0);
            let n = COUNTER.fetch_add(1, Ordering::Relaxed);
            let path = std::env::temp_dir().join(format!(
                "chaldea-gw-bkp-{prefix}-{}-{n}",
                std::process::id()
            ));
            let _ = fs::remove_dir_all(&path);
            fs::create_dir_all(&path).unwrap();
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

    #[tokio::test]
    async fn online_backup_concurrent_with_active_writers_and_rotated_audit() {
        let root = TempDir::new("online");
        let data_dir = root.path().join("data");
        let out_dir = root.path().join("backup-out");

        let store = GatewayStore::open_with_config(GatewayStoreConfig {
            data_dir: data_dir.clone(),
            retention_days: 30,
            usage_retention_days: 365,
            last_used_flush_interval: Duration::from_secs(10),
            prune_interval: Duration::from_secs(3600),
        })
        .expect("open gateway store");

        let key = store
            .admin()
            .create_key(CreateKeyInput {
                name: "backup-key".to_string(),
                notes: Some("online backup".to_string()),
            })
            .await
            .unwrap();

        // Force audit log rotation so BOTH gateway-audit.jsonl and gateway-audit.jsonl.1 exist.
        {
            let mut small = AuditLog::open_with_max_bytes(&data_dir, 256).unwrap();
            for i in 0..8 {
                small
                    .append(&AuditEvent {
                        ts_ms: 1_700_000_000_000 + i,
                        action: "key.update".to_string(),
                        target_id: Some(key.key.id.clone()),
                        detail: serde_json::json!({ "iter": i, "pad": "a".repeat(80) }),
                    })
                    .unwrap();
            }
        }
        assert!(data_dir.join(AUDIT_LOG_FILENAME).exists());
        assert!(data_dir.join(AUDIT_LOG_ROTATED_FILENAME).exists());

        // Spawn concurrent writers while online backup runs.
        let logs_handle = store.logs().clone();
        let admin_handle = store.admin().clone();
        let key_id = key.key.id.clone();
        let writer_task = tokio::spawn(async move {
            for i in 0..80 {
                logs_handle.record(RequestLogEvent {
                    request_id: format!("req_bkp_{i}"),
                    cluster_id: "default".to_string(),
                    started_at_ms: 1_700_000_000_000 + i * 10,
                    ended_at_ms: 1_700_000_000_050 + i * 10,
                    duration_ms: 50,
                    ttft_ms: Some(10),
                    key_id: key_id.clone(),
                    key_name_snapshot: Some("backup-key".to_string()),
                    endpoint: "/v1/chat/completions".to_string(),
                    protocol: "openai".to_string(),
                    requested_model: Some("qwen3-32b".to_string()),
                    served_model: Some("qwen3-32b".to_string()),
                    chaldea_group: None,
                    streaming: false,
                    status: 200,
                    error_code: None,
                    prompt_tokens: Some(10),
                    completion_tokens: Some(5),
                    total_tokens: Some(15),
                    cached_tokens: Some(0),
                    reasoning_tokens: Some(0),
                    bytes_in: 100,
                    bytes_out: 200,
                    media_kind: None,
                    media_meta_json: None,
                });
                if i % 20 == 0 {
                    let _ = admin_handle.set_setting("bkp_tick", &i.to_string()).await;
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            let _ = logs_handle.flush().await;
        });

        let data_dir_for_bkp = data_dir.clone();
        let out_dir_for_bkp = out_dir.clone();
        let manifest = tokio::task::spawn_blocking(move || {
            run_backup(&data_dir_for_bkp, &out_dir_for_bkp, true)
        })
        .await
        .unwrap()
        .expect("online backup must succeed while writers are active");

        writer_task.await.unwrap();

        // Verify out_dir mode is 0700.
        let out_mode = fs::symlink_metadata(&out_dir).unwrap().permissions().mode() & 0o777;
        assert_eq!(out_mode, 0o700);

        // Verify zero stray -wal or -shm files exist in out_dir.
        for entry in fs::read_dir(&out_dir).unwrap() {
            let name = entry.unwrap().file_name().to_string_lossy().into_owned();
            assert!(
                !name.ends_with("-wal") && !name.ends_with("-shm"),
                "unexpected WAL sidecar in backup output: {name}"
            );
        }

        // Verify manifest.json matches on disk and every file has 0600 mode and exact SHA-256.
        let manifest_path = out_dir.join(BACKUP_MANIFEST_FILENAME);
        let manifest_mode = fs::symlink_metadata(&manifest_path)
            .unwrap()
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(manifest_mode, 0o600);
        let parsed: BackupManifest =
            serde_json::from_str(&fs::read_to_string(&manifest_path).unwrap()).unwrap();
        assert_eq!(parsed, manifest);

        let names: Vec<&str> = manifest.files.iter().map(|f| f.name.as_str()).collect();
        assert!(names.contains(&GATEWAY_DB_FILENAME));
        assert!(names.contains(&GATEWAY_LOGS_DB_FILENAME));
        assert!(names.contains(&AUDIT_LOG_FILENAME));
        assert!(names.contains(&AUDIT_LOG_ROTATED_FILENAME));

        for file in &manifest.files {
            let p = out_dir.join(&file.name);
            let mode = fs::symlink_metadata(&p).unwrap().permissions().mode() & 0o777;
            assert_eq!(
                mode, 0o600,
                "expected 0600 on backup artifact {}",
                file.name
            );
            let (len, digest) = sha256_file_hex(&p).unwrap();
            assert_eq!(len, file.bytes);
            assert_eq!(digest, file.sha256);
        }

        // Verify both snapshot DBs pass integrity_check.
        verify_sqlite_integrity(&out_dir.join(GATEWAY_DB_FILENAME)).unwrap();
        verify_sqlite_integrity(&out_dir.join(GATEWAY_LOGS_DB_FILENAME)).unwrap();

        // Reject --out == --data-dir, --out inside --data-dir, and overwriting existing out_dir.
        assert!(run_backup(&data_dir, &data_dir, true).is_err());
        assert!(run_backup(&data_dir, &data_dir.join("nested-out"), true).is_err());
        assert!(run_backup(&data_dir, &out_dir, true).is_err());

        store.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn corrupt_snapshot_byte_flip_fails_verify_sqlite_integrity() {
        let root = TempDir::new("corrupt");
        let data_dir = root.path().join("data");
        let out_dir = root.path().join("out");

        let store = GatewayStore::open(&data_dir).unwrap();
        for i in 0..20 {
            store
                .admin()
                .create_key(CreateKeyInput {
                    name: format!("k-{i}"),
                    notes: Some("n".repeat(200)),
                })
                .await
                .unwrap();
        }
        run_backup(&data_dir, &out_dir, false).unwrap();
        store.shutdown().await.unwrap();

        let db_path = out_dir.join(GATEWAY_DB_FILENAME);
        verify_sqlite_integrity(&db_path).expect("uncorrupted snapshot passes integrity_check");

        // Flip bytes deep inside a B-tree payload page so the SQLite header remains valid
        // (`SQLITE_OK` on open) while `PRAGMA integrity_check` returns non-"ok" diagnostic rows.
        let file_len = fs::metadata(&db_path).unwrap().len();
        assert!(file_len >= 8192, "expected multi-page DB, got {file_len}");
        let mut f = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&db_path)
            .unwrap();
        f.seek(SeekFrom::Start(4096 + 16)).unwrap();
        f.write_all(&[0xffu8; 64]).unwrap();
        f.sync_all().unwrap();
        drop(f);

        let err = verify_sqlite_integrity(&db_path)
            .expect_err("byte-flipped snapshot MUST fail verify_sqlite_integrity");
        assert!(
            matches!(err, StoreError::IntegrityCheckFailed(ref rows) if !rows.is_empty() && rows != &["ok"]),
            "expected IntegrityCheckFailed from non-'ok' PRAGMA integrity_check rows, got: {err:?}"
        );
    }

    #[tokio::test]
    async fn backup_rejects_symlink_parent_traversal_into_data_dir_without_creating_dir() {
        let root = TempDir::new("symlink-dotdot");
        let data_dir = root.path().join("data");
        let store = GatewayStore::open(&data_dir).unwrap();
        store.shutdown().await.unwrap();

        let sub_inside_data = data_dir.join("sub");
        fs::create_dir(&sub_inside_data).unwrap();
        let link_sub = root.path().join("link_sub");
        symlink(&sub_inside_data, &link_sub).unwrap();

        // `<symlink>/../nested_out` resolves to `<data_dir>/nested_out` on POSIX.
        // `run_backup` must reject it BEFORE creating `<data_dir>/nested_out`.
        let tricky_out = link_sub.join("..").join("nested_out");
        let err = run_backup(&data_dir, &tricky_out, false)
            .expect_err("must reject symlink + '..' escaping into data_dir");
        assert!(
            matches!(err, StoreError::BackupConflict(_)),
            "expected BackupConflict, got: {err:?}"
        );
        assert!(
            !data_dir.join("nested_out").exists(),
            "nested_out inside data_dir must never be created"
        );
    }

    #[tokio::test]
    async fn backup_rejects_symlink_source_sidecars_and_symlink_audit() {
        let root = TempDir::new("symlink-src");
        let data_dir = root.path().join("data");
        let out_dir = root.path().join("out");
        let store = GatewayStore::open(&data_dir).unwrap();
        store.shutdown().await.unwrap();

        // Symlink at source `gateway.db-wal` must be rejected before opening SQLite.
        let decoy = root.path().join("decoy");
        fs::write(&decoy, b"decoy").unwrap();
        let wal_path = data_dir.join(format!("{GATEWAY_DB_FILENAME}-wal"));
        let _ = fs::remove_file(&wal_path);
        symlink(&decoy, &wal_path).unwrap();
        assert!(run_backup(&data_dir, &out_dir, false).is_err());
        fs::remove_file(&wal_path).unwrap();

        // Symlink at audit log must be rejected with InvalidInput via O_NOFOLLOW.
        let audit_path = data_dir.join(AUDIT_LOG_FILENAME);
        let _ = fs::remove_file(&audit_path);
        symlink(&decoy, &audit_path).unwrap();
        let out_dir2 = root.path().join("out2");
        let err = run_backup(&data_dir, &out_dir2, false)
            .expect_err("symlink audit file must be rejected");
        assert!(matches!(
            err,
            StoreError::Io(ref io_err) if io_err.kind() == io::ErrorKind::InvalidInput
        ));
        // Failed backup must clean up staging and leave `out_dir2` absent so retrying
        // into the exact same directory after fixing the issue succeeds cleanly.
        assert!(
            !out_dir2.exists(),
            "failed backup must not leave partial output directory"
        );
        fs::remove_file(&audit_path).unwrap();
        let retried = run_backup(&data_dir, &out_dir2, false)
            .expect("retry into same out_dir after failed backup must succeed");
        assert!(out_dir2.join(BACKUP_MANIFEST_FILENAME).exists());
        assert!(retried.files.iter().any(|f| f.name == GATEWAY_DB_FILENAME));
    }

    #[tokio::test]
    async fn backup_trims_partial_audit_line_and_validates_concurrent_jsonl() {
        let root = TempDir::new("audit-jsonl");
        let data_dir = root.path().join("data");
        let out_partial = root.path().join("out-partial");
        let store = GatewayStore::open(&data_dir).unwrap();
        let key = store
            .admin()
            .create_key(CreateKeyInput {
                name: "jsonl-key".to_string(),
                notes: None,
            })
            .await
            .unwrap();
        store.shutdown().await.unwrap();

        // Append an incomplete non-newline-terminated trailing JSON fragment simulating a
        // mid-write concurrent append.
        let audit_path = data_dir.join(AUDIT_LOG_FILENAME);
        {
            let mut f = OpenOptions::new().append(true).open(&audit_path).unwrap();
            f.write_all(br#"{"ts_ms":999,"action":"key.create","detail":{"part"#)
                .unwrap();
            f.sync_all().unwrap();
        }

        let manifest = run_backup(&data_dir, &out_partial, false)
            .expect("backup must trim partial trailing audit line cleanly");
        let backed_up = fs::read_to_string(out_partial.join(AUDIT_LOG_FILENAME)).unwrap();
        assert!(backed_up.ends_with('\n'));
        assert!(!backed_up.contains("\"part"));
        let lines: Vec<AuditEvent> = backed_up
            .lines()
            .map(|l| serde_json::from_str(l).expect("every backed-up audit line must parse"))
            .collect();
        assert!(!lines.is_empty());
        let entry = manifest
            .files
            .iter()
            .find(|f| f.name == AUDIT_LOG_FILENAME)
            .unwrap();
        let (disk_len, disk_sha) = sha256_file_hex(&out_partial.join(AUDIT_LOG_FILENAME)).unwrap();
        assert_eq!(disk_len, entry.bytes);
        assert_eq!(disk_sha, entry.sha256);

        // Concurrent multi-KiB appends + frequent rotations while multiple online backups run:
        // cross-process flock must guarantee every snapshot's rotated + active audit pair has
        // valid JSON lines, zero duplicate event IDs, zero omissions, and contiguous ordering.
        fs::write(&audit_path, b"").unwrap();
        let _ = fs::remove_file(data_dir.join(AUDIT_LOG_ROTATED_FILENAME));
        let data_dir_writer = data_dir.clone();
        let key_id = key.key.id.clone();
        let (rotated_tx, rotated_rx) = tokio::sync::oneshot::channel();
        let writer = tokio::task::spawn_blocking(move || {
            let mut audit = AuditLog::open_with_max_bytes(&data_dir_writer, 4096).unwrap();
            let mut rotated_tx = Some(rotated_tx);
            let pad = "p".repeat(1500);
            for i in 0..80 {
                audit
                    .append(&AuditEvent {
                        ts_ms: 1_700_000_000_000 + i,
                        action: "key.update".to_string(),
                        target_id: Some(key_id.clone()),
                        detail: serde_json::json!({ "seq": i, "pad": pad }),
                    })
                    .unwrap();
                if i == 2
                    && let Some(tx) = rotated_tx.take()
                {
                    let _ = tx.send(());
                }
                std::thread::sleep(Duration::from_millis(1));
            }
        });

        // Wait until the first rotation has produced both `.1` and active files, then run
        // backups concurrently with the remaining ~77 appends and rotations.
        rotated_rx.await.unwrap();

        let mut snapshots = Vec::new();
        for round in 0..8 {
            let out_conc = root.path().join(format!("out-concurrent-{round}"));
            let data_dir_bkp = data_dir.clone();
            let out_conc_bkp = out_conc.clone();
            let conc_manifest = tokio::task::spawn_blocking(move || {
                run_backup(&data_dir_bkp, &out_conc_bkp, false)
            })
            .await
            .unwrap()
            .expect("concurrent backup must succeed");
            snapshots.push((out_conc, conc_manifest));
        }
        writer.await.unwrap();

        let mut both_non_empty_snapshots = 0usize;
        for (out_conc, conc_manifest) in snapshots {
            let mut seen_seqs = std::collections::HashSet::new();
            let mut prev_seq: Option<u64> = None;
            let mut rotated_events = 0usize;
            let mut active_events = 0usize;

            // Read rotated (.1, older) before active (newer) to assert global contiguous order.
            for name in [AUDIT_LOG_ROTATED_FILENAME, AUDIT_LOG_FILENAME] {
                let p = out_conc.join(name);
                if p.exists() {
                    let text = fs::read_to_string(&p).unwrap();
                    let mut file_events = 0usize;
                    for line in text.lines() {
                        let ev: AuditEvent = serde_json::from_str(line)
                            .expect("concurrently backed-up audit line must be valid JSON");
                        let seq = ev.detail["seq"].as_u64().expect("audit event seq");
                        assert!(
                            seen_seqs.insert(seq),
                            "duplicate audit event seq {seq} across rotated + active backup files"
                        );
                        if let Some(prev) = prev_seq {
                            assert_eq!(
                                seq,
                                prev + 1,
                                "audit event sequence gap or regression across backup files: prev={prev}, curr={seq}"
                            );
                        }
                        prev_seq = Some(seq);
                        file_events += 1;
                    }
                    if name == AUDIT_LOG_ROTATED_FILENAME {
                        rotated_events = file_events;
                    } else {
                        active_events = file_events;
                    }
                    let entry = conc_manifest.files.iter().find(|f| f.name == name).unwrap();
                    let (disk_len, disk_sha) = sha256_file_hex(&p).unwrap();
                    assert_eq!(disk_len, entry.bytes);
                    assert_eq!(disk_sha, entry.sha256);
                }
            }
            if rotated_events > 0 && active_events > 0 {
                both_non_empty_snapshots += 1;
            }
        }
        assert!(
            both_non_empty_snapshots > 0,
            "expected at least one concurrent snapshot to capture non-empty events from both rotated and active audit logs"
        );
    }

    #[tokio::test]
    async fn online_backup_captures_consistent_db_and_audit_pair_under_key_writes() {
        let root = TempDir::new("db-audit-consistency");
        let data_dir = root.path().join("data");
        let store = GatewayStore::open(&data_dir).expect("open gateway store");

        let admin = store.admin().clone();
        let writer = tokio::spawn(async move {
            for i in 0..30 {
                admin
                    .create_key(CreateKeyInput {
                        name: format!("k-{i}"),
                        notes: None,
                    })
                    .await
                    .unwrap();
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        });

        let mut snapshots = Vec::new();
        for round in 0..6 {
            let out_dir = root.path().join(format!("snap-{round}"));
            let data_dir_bkp = data_dir.clone();
            let out_bkp = out_dir.clone();
            tokio::task::spawn_blocking(move || run_backup(&data_dir_bkp, &out_bkp, false))
                .await
                .unwrap()
                .expect("online backup must succeed");
            snapshots.push(out_dir);
            tokio::time::sleep(Duration::from_millis(3)).await;
        }
        writer.await.unwrap();

        for snap_dir in snapshots {
            let conn = Connection::open_with_flags(
                snap_dir.join(GATEWAY_DB_FILENAME),
                OpenFlags::SQLITE_OPEN_READ_ONLY,
            )
            .unwrap();
            let mut stmt = conn.prepare("SELECT id FROM virtual_keys").unwrap();
            let db_ids: std::collections::BTreeSet<String> = stmt
                .query_map([], |r| r.get::<_, String>(0))
                .unwrap()
                .map(|r| r.unwrap())
                .collect();

            let pending: i64 = conn
                .query_row(
                    "SELECT COUNT(*) FROM gateway_settings WHERE key = '_pending_audit'",
                    [],
                    |r| r.get(0),
                )
                .unwrap();
            assert_eq!(
                pending, 0,
                "backed-up gateway.db must not contain an in-flight _pending_audit row"
            );

            let audit_text = fs::read_to_string(snap_dir.join(AUDIT_LOG_FILENAME)).unwrap();
            let audit_ids: std::collections::BTreeSet<String> = audit_text
                .lines()
                .filter(|l| !l.trim().is_empty())
                .map(|l| serde_json::from_str::<AuditEvent>(l).unwrap())
                .filter(|ev| ev.action == "key.create")
                .filter_map(|ev| ev.target_id)
                .collect();

            assert_eq!(
                db_ids, audit_ids,
                "backed-up virtual_keys and key.create audit events must match identically"
            );
        }

        store.shutdown().await.unwrap();
    }
}
