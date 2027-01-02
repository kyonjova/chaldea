//! SQLite database initialization, pragma ordering, and numbered `user_version` migrations.

use std::path::{Path, PathBuf};

use rusqlite::{Connection, OpenFlags, TransactionBehavior};

use crate::fs_sec::{
    enforce_file_0600, ensure_private_dir_0700, precreate_file_0600, reject_symlink,
};

use super::StoreError;

pub const GATEWAY_DB_FILENAME: &str = "gateway.db";
pub const GATEWAY_LOGS_DB_FILENAME: &str = "gateway-logs.db";
pub const LATEST_GATEWAY_DB_VERSION: i32 = 1;
pub const LATEST_LOGS_DB_VERSION: i32 = 2;

const GATEWAY_DB_V1_SQL: &str = r#"
CREATE TABLE virtual_keys (
  id TEXT PRIMARY KEY,
  name TEXT NOT NULL,
  key_prefix TEXT NOT NULL,
  secret_hash BLOB NOT NULL,
  enabled INTEGER NOT NULL DEFAULT 1,
  notes TEXT NOT NULL DEFAULT '',
  created_at_ms INTEGER NOT NULL,
  updated_at_ms INTEGER NOT NULL,
  rotated_at_ms INTEGER,
  revoked_at_ms INTEGER,
  last_used_at_ms INTEGER
);
CREATE INDEX idx_virtual_keys_active ON virtual_keys (revoked_at_ms, enabled);

CREATE TABLE gateway_settings (
  key TEXT PRIMARY KEY,
  value_json TEXT NOT NULL,
  updated_at_ms INTEGER NOT NULL
);
"#;

const GATEWAY_LOGS_DB_V1_SQL: &str = r#"
CREATE TABLE request_logs (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  request_id TEXT NOT NULL UNIQUE,
  cluster_id TEXT NOT NULL DEFAULT 'default',
  started_at_ms INTEGER NOT NULL,
  ended_at_ms INTEGER NOT NULL,
  duration_ms INTEGER NOT NULL,
  ttft_ms INTEGER,
  key_id TEXT NOT NULL,
  key_name_snapshot TEXT,
  endpoint TEXT NOT NULL,
  protocol TEXT NOT NULL,
  requested_model TEXT,
  served_model TEXT,
  chaldea_group TEXT,
  streaming INTEGER NOT NULL DEFAULT 0,
  status INTEGER NOT NULL,
  error_code TEXT,
  prompt_tokens INTEGER,
  completion_tokens INTEGER,
  total_tokens INTEGER,
  cached_tokens INTEGER,
  reasoning_tokens INTEGER,
  bytes_in INTEGER NOT NULL DEFAULT 0,
  bytes_out INTEGER NOT NULL DEFAULT 0,
  media_kind TEXT,
  media_meta_json TEXT
);
CREATE INDEX idx_request_logs_cursor ON request_logs (started_at_ms DESC, id DESC);
CREATE INDEX idx_request_logs_key ON request_logs (key_id, started_at_ms DESC, id DESC);
CREATE INDEX idx_request_logs_model ON request_logs (served_model, started_at_ms DESC, id DESC);
CREATE INDEX idx_request_logs_status ON request_logs (status, started_at_ms DESC, id DESC);

CREATE TABLE usage_hourly (
  hour_bucket_ms INTEGER NOT NULL,
  cluster_id TEXT NOT NULL DEFAULT 'default',
  key_id TEXT NOT NULL,
  model TEXT NOT NULL DEFAULT '_unknown',
  endpoint TEXT NOT NULL,
  requests INTEGER NOT NULL DEFAULT 0,
  errors INTEGER NOT NULL DEFAULT 0,
  prompt_tokens INTEGER NOT NULL DEFAULT 0,
  completion_tokens INTEGER NOT NULL DEFAULT 0,
  cached_tokens INTEGER NOT NULL DEFAULT 0,
  reasoning_tokens INTEGER NOT NULL DEFAULT 0,
  total_tokens INTEGER NOT NULL DEFAULT 0,
  bytes_in INTEGER NOT NULL DEFAULT 0,
  bytes_out INTEGER NOT NULL DEFAULT 0,
  ttft_sum_ms INTEGER NOT NULL DEFAULT 0,
  ttft_count INTEGER NOT NULL DEFAULT 0,
  duration_sum_ms INTEGER NOT NULL DEFAULT 0,
  PRIMARY KEY (hour_bucket_ms, cluster_id, key_id, model, endpoint)
);
CREATE INDEX idx_usage_hourly_bucket ON usage_hourly (hour_bucket_ms DESC);
"#;

const GATEWAY_LOGS_DB_V2_SQL: &str = r#"
CREATE INDEX IF NOT EXISTS idx_request_logs_canonical_model
  ON request_logs (
    COALESCE(NULLIF(served_model, ''), NULLIF(requested_model, ''), '_unknown'),
    started_at_ms DESC,
    id DESC
  );
CREATE INDEX IF NOT EXISTS idx_request_logs_is_error
  ON request_logs (
    (CASE WHEN status >= 400 OR error_code IS NOT NULL THEN 1 ELSE 0 END),
    started_at_ms DESC,
    id DESC
  );
CREATE INDEX IF NOT EXISTS idx_request_logs_protocol
  ON request_logs (protocol, started_at_ms DESC, id DESC);
CREATE INDEX IF NOT EXISTS idx_request_logs_endpoint
  ON request_logs (endpoint, started_at_ms DESC, id DESC);
"#;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WalCheckpointMode {
    Passive,
    Truncate,
}

fn wal_sidecar_path(db_path: &Path, suffix: &str) -> PathBuf {
    let mut os = db_path.as_os_str().to_os_string();
    os.push(suffix);
    PathBuf::from(os)
}

fn enforce_existing_sidecars_0600(db_path: &Path) -> Result<(), StoreError> {
    for suffix in ["-wal", "-shm"] {
        let sidecar = wal_sidecar_path(db_path, suffix);
        if reject_symlink(&sidecar)?.is_some() {
            enforce_file_0600(&sidecar)?;
        }
    }
    Ok(())
}

fn open_writable_db(path: &Path) -> Result<Connection, StoreError> {
    precreate_file_0600(path)?;
    enforce_file_0600(path)?;
    enforce_existing_sidecars_0600(path)?;

    let conn = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_WRITE
            | OpenFlags::SQLITE_OPEN_CREATE
            | OpenFlags::SQLITE_OPEN_NO_MUTEX
            | OpenFlags::SQLITE_OPEN_NOFOLLOW,
    )?;

    // Fresh DBs MUST set `auto_vacuum = INCREMENTAL` BEFORE `journal_mode = WAL`;
    // enabling WAL first initializes page 1 with `auto_vacuum = NONE` and turns a
    // subsequent `auto_vacuum = INCREMENTAL` into a silent no-op.
    let page_count: i64 = conn.query_row("PRAGMA page_count", [], |row| row.get(0))?;
    if page_count == 0 {
        conn.pragma_update(None, "auto_vacuum", "INCREMENTAL")?;
    }

    // `PRAGMA journal_mode = WAL` returns a result row, so query it instead of `execute`.
    let journal_mode: String = conn.query_row("PRAGMA journal_mode = WAL", [], |row| row.get(0))?;
    if !journal_mode.eq_ignore_ascii_case("wal") {
        return Err(StoreError::InvalidInput(format!(
            "failed to enable SQLite WAL mode on {} (got {journal_mode})",
            path.display()
        )));
    }

    conn.pragma_update(None, "synchronous", "NORMAL")?;
    conn.pragma_update(None, "busy_timeout", 5000)?;
    conn.pragma_update(None, "foreign_keys", "ON")?;
    conn.pragma_update(None, "cache_size", -16384)?;
    conn.pragma_update(None, "temp_store", "MEMORY")?;

    enforce_existing_sidecars_0600(path)?;
    Ok(conn)
}

pub fn open_and_migrate_gateway_db(dir: &Path) -> Result<Connection, StoreError> {
    ensure_private_dir_0700(dir)?;
    let path = dir.join(GATEWAY_DB_FILENAME);
    let mut conn = open_writable_db(&path)?;

    let version: i32 = conn.query_row("PRAGMA user_version", [], |row| row.get(0))?;
    if !(0..=LATEST_GATEWAY_DB_VERSION).contains(&version) {
        return Err(StoreError::UnsupportedSchemaVersion {
            db_name: GATEWAY_DB_FILENAME,
            found: version,
            latest: LATEST_GATEWAY_DB_VERSION,
        });
    }

    if version < 1 {
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute_batch(GATEWAY_DB_V1_SQL)?;
        tx.pragma_update(None, "user_version", 1)?;
        tx.commit()?;
    }

    enforce_existing_sidecars_0600(&path)?;
    Ok(conn)
}

pub fn open_and_migrate_logs_db(dir: &Path) -> Result<Connection, StoreError> {
    ensure_private_dir_0700(dir)?;
    let path = dir.join(GATEWAY_LOGS_DB_FILENAME);
    let mut conn = open_writable_db(&path)?;

    let version: i32 = conn.query_row("PRAGMA user_version", [], |row| row.get(0))?;
    if !(0..=LATEST_LOGS_DB_VERSION).contains(&version) {
        return Err(StoreError::UnsupportedSchemaVersion {
            db_name: GATEWAY_LOGS_DB_FILENAME,
            found: version,
            latest: LATEST_LOGS_DB_VERSION,
        });
    }

    if version < 1 {
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute_batch(GATEWAY_LOGS_DB_V1_SQL)?;
        tx.pragma_update(None, "user_version", 1)?;
        tx.commit()?;
    }

    if version < 2 {
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute_batch(GATEWAY_LOGS_DB_V2_SQL)?;
        tx.pragma_update(None, "user_version", 2)?;
        tx.commit()?;
    }

    enforce_existing_sidecars_0600(&path)?;
    Ok(conn)
}

pub fn open_readonly_logs_conn(path: &Path) -> Result<Connection, StoreError> {
    let meta = reject_symlink(path)?.ok_or_else(|| {
        std::io::Error::new(
            std::io::ErrorKind::NotFound,
            format!("SQLite database not found: {}", path.display()),
        )
    })?;
    if !meta.is_file() {
        return Err(StoreError::InvalidInput(format!(
            "SQLite database path is not a regular file: {}",
            path.display()
        )));
    }

    let conn = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_ONLY
            | OpenFlags::SQLITE_OPEN_NO_MUTEX
            | OpenFlags::SQLITE_OPEN_NOFOLLOW,
    )?;
    conn.pragma_update(None, "query_only", "ON")?;
    conn.pragma_update(None, "busy_timeout", 5000)?;
    conn.pragma_update(None, "cache_size", -16384)?;
    conn.pragma_update(None, "temp_store", "MEMORY")?;
    Ok(conn)
}

/// Executes `PRAGMA wal_checkpoint(PASSIVE|TRUNCATE)` and returns `(busy, log, checkpointed)`.
pub fn checkpoint_wal(
    conn: &Connection,
    mode: WalCheckpointMode,
) -> Result<(i64, i64, i64), StoreError> {
    let sql = match mode {
        WalCheckpointMode::Passive => "PRAGMA wal_checkpoint(PASSIVE)",
        WalCheckpointMode::Truncate => "PRAGMA wal_checkpoint(TRUNCATE)",
    };
    let stats = conn.query_row(sql, [], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))?;
    Ok(stats)
}

/// Runs `PRAGMA incremental_vacuum(pages)` safely by draining any returned rows.
pub fn incremental_vacuum(conn: &Connection, pages: u32) -> Result<(), StoreError> {
    let sql = format!("PRAGMA incremental_vacuum({pages})");
    let mut stmt = conn.prepare(&sql)?;
    let mut rows = stmt.query([])?;
    while rows.next()?.is_some() {}
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::os::unix::fs::PermissionsExt;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};

    struct TempDir(PathBuf);

    impl TempDir {
        fn new(prefix: &str) -> Self {
            static COUNTER: AtomicU64 = AtomicU64::new(0);
            let n = COUNTER.fetch_add(1, Ordering::Relaxed);
            let path = std::env::temp_dir().join(format!(
                "chaldea-gw-mig-{prefix}-{}-{n}",
                std::process::id()
            ));
            let _ = fs::remove_dir_all(&path);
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
    fn fresh_dbs_have_0700_dir_0600_files_incremental_auto_vacuum_and_wal() {
        let dir = TempDir::new("fresh");
        let gw_conn = open_and_migrate_gateway_db(dir.path()).expect("open gateway.db");
        let logs_conn = open_and_migrate_logs_db(dir.path()).expect("open gateway-logs.db");

        // Trigger WAL writes so -wal and -shm files exist.
        gw_conn
            .execute(
                "INSERT INTO gateway_settings (key, value_json, updated_at_ms) VALUES ('k', '1', 1)",
                [],
            )
            .expect("write gateway_settings");
        logs_conn
            .execute(
                "INSERT INTO usage_hourly (hour_bucket_ms, key_id, endpoint) VALUES (0, 'k1', '/v1/chat/completions')",
                [],
            )
            .expect("write usage_hourly");

        let dir_mode = fs::symlink_metadata(dir.path())
            .unwrap()
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(dir_mode, 0o700);

        for db_name in [GATEWAY_DB_FILENAME, GATEWAY_LOGS_DB_FILENAME] {
            for suffix in ["", "-wal", "-shm"] {
                let p = dir.path().join(format!("{db_name}{suffix}"));
                assert!(p.exists(), "expected file to exist: {}", p.display());
                let mode = fs::symlink_metadata(&p).unwrap().permissions().mode() & 0o777;
                assert_eq!(mode, 0o600, "expected 0600 on {}", p.display());
            }
        }

        for (conn, expected_version) in [
            (&gw_conn, LATEST_GATEWAY_DB_VERSION),
            (&logs_conn, LATEST_LOGS_DB_VERSION),
        ] {
            let auto_vacuum: i64 = conn
                .query_row("PRAGMA auto_vacuum", [], |r| r.get(0))
                .unwrap();
            assert_eq!(
                auto_vacuum, 2,
                "auto_vacuum must be INCREMENTAL (2) before WAL init"
            );

            let journal_mode: String = conn
                .query_row("PRAGMA journal_mode", [], |r| r.get(0))
                .unwrap();
            assert_eq!(journal_mode.to_lowercase(), "wal");

            let fk: i64 = conn
                .query_row("PRAGMA foreign_keys", [], |r| r.get(0))
                .unwrap();
            assert_eq!(fk, 1);

            let user_version: i32 = conn
                .query_row("PRAGMA user_version", [], |r| r.get(0))
                .unwrap();
            assert_eq!(user_version, expected_version);
        }

        incremental_vacuum(&logs_conn, 200).expect("incremental_vacuum should not fail");
        checkpoint_wal(&logs_conn, WalCheckpointMode::Passive)
            .expect("wal_checkpoint(PASSIVE) should not fail");
        checkpoint_wal(&logs_conn, WalCheckpointMode::Truncate)
            .expect("wal_checkpoint(TRUNCATE) should not fail");
    }

    #[test]
    fn fail_closed_when_user_version_exceeds_latest() {
        let dir = TempDir::new("future-ver");
        {
            let gw = open_and_migrate_gateway_db(dir.path()).unwrap();
            gw.pragma_update(None, "user_version", LATEST_GATEWAY_DB_VERSION + 1)
                .unwrap();
            let logs = open_and_migrate_logs_db(dir.path()).unwrap();
            logs.pragma_update(None, "user_version", LATEST_LOGS_DB_VERSION + 1)
                .unwrap();
        }

        let gw_err = open_and_migrate_gateway_db(dir.path())
            .expect_err("must fail closed on newer gateway.db user_version");
        assert!(matches!(
            gw_err,
            StoreError::UnsupportedSchemaVersion {
                found: 2,
                latest: 1,
                ..
            }
        ));

        let logs_err = open_and_migrate_logs_db(dir.path())
            .expect_err("must fail closed on newer gateway-logs.db user_version");
        assert!(matches!(
            logs_err,
            StoreError::UnsupportedSchemaVersion {
                found: 3,
                latest: 2,
                ..
            }
        ));
    }

    #[test]
    fn logs_db_migrates_cleanly_from_v1_to_v2_with_all_filter_indexes() {
        let dir = TempDir::new("v1-to-v2");
        ensure_private_dir_0700(dir.path()).unwrap();
        let path = dir.path().join(GATEWAY_LOGS_DB_FILENAME);
        {
            let mut conn = open_writable_db(&path).unwrap();
            let tx = conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .unwrap();
            tx.execute_batch(GATEWAY_LOGS_DB_V1_SQL).unwrap();
            tx.pragma_update(None, "user_version", 1).unwrap();
            tx.commit().unwrap();
        }

        let conn = open_and_migrate_logs_db(dir.path()).expect("migrate v1 -> v2");
        let ver: i32 = conn
            .query_row("PRAGMA user_version", [], |r| r.get(0))
            .unwrap();
        assert_eq!(ver, LATEST_LOGS_DB_VERSION);

        let mut stmt = conn
            .prepare(
                "SELECT name FROM sqlite_master WHERE type = 'index' AND tbl_name = 'request_logs'",
            )
            .unwrap();
        let indexes: Vec<String> = stmt
            .query_map([], |r| r.get(0))
            .unwrap()
            .map(|r| r.unwrap())
            .collect();
        for expected in [
            "idx_request_logs_canonical_model",
            "idx_request_logs_is_error",
            "idx_request_logs_protocol",
            "idx_request_logs_endpoint",
        ] {
            assert!(
                indexes.iter().any(|name| name == expected),
                "missing v2 index {expected} (found {indexes:?})"
            );
        }
    }

    #[test]
    fn readonly_logs_conn_enforces_query_only() {
        let dir = TempDir::new("ro");
        let _writer = open_and_migrate_logs_db(dir.path()).unwrap();
        let ro = open_readonly_logs_conn(&dir.path().join(GATEWAY_LOGS_DB_FILENAME))
            .expect("open readonly conn");
        let query_only: i64 = ro.query_row("PRAGMA query_only", [], |r| r.get(0)).unwrap();
        assert_eq!(query_only, 1);

        let write_err = ro.execute(
            "INSERT INTO usage_hourly (hour_bucket_ms, key_id, endpoint) VALUES (0, 'k1', '/v1/models')",
            [],
        );
        assert!(write_err.is_err(), "readonly connection must reject writes");
    }
}
