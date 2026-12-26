//! SQLite storage engine facade (`GatewayStore`) orchestrating `AdminWriter`, `LogWriter`,
//! `LogsReadPool`, and strict 3-step shutdown.

pub mod backup;
pub mod error;
pub mod keys;
pub mod logs;
pub mod migrations;

use std::path::{Path, PathBuf};
use std::thread::JoinHandle;
use std::time::Duration;

pub use error::StoreError;
pub use keys::{
    AdminHandle, CreateKeyInput, CreatedVirtualKey, GatewaySetting, KeyVerifier, UpdateKeyInput,
    VerifiedKey, VirtualKeyRecord,
};
pub use logs::{
    LogHandle, LogWriterConfig, LogsReadPool, PruneReport, RequestCursor, RequestLogEvent,
    RequestLogFilter, RequestLogPage, RequestLogRecord, UsageBucket, UsageByKey, UsageByModel,
    UsageFilter, UsageSummary, UsageTotals,
};
use migrations::GATEWAY_LOGS_DB_FILENAME;

#[derive(Debug, Clone)]
pub struct GatewayStoreConfig {
    pub data_dir: PathBuf,
    pub retention_days: u32,
    pub last_used_flush_interval: Duration,
    pub prune_interval: Duration,
}

impl GatewayStoreConfig {
    pub fn new(data_dir: impl Into<PathBuf>) -> Self {
        Self {
            data_dir: data_dir.into(),
            retention_days: 30,
            last_used_flush_interval: Duration::from_secs(10),
            prune_interval: Duration::from_secs(3600),
        }
    }
}

pub struct GatewayStore {
    data_dir: PathBuf,
    admin: AdminHandle,
    logs: LogHandle,
    read_pool: LogsReadPool,
    admin_thread: Option<JoinHandle<Result<(), StoreError>>>,
    log_thread: Option<JoinHandle<Result<(), StoreError>>>,
}

impl GatewayStore {
    pub fn open(data_dir: impl Into<PathBuf>) -> Result<Self, StoreError> {
        Self::open_with_config(GatewayStoreConfig::new(data_dir))
    }

    pub fn open_with_config(cfg: GatewayStoreConfig) -> Result<Self, StoreError> {
        let (admin, admin_thread) = keys::spawn_admin_writer(&cfg.data_dir)?;

        let log_cfg = LogWriterConfig {
            retention_days: cfg.retention_days,
            last_used_flush_interval: cfg.last_used_flush_interval,
            prune_interval: cfg.prune_interval,
        };
        let (logs, log_thread) =
            match logs::spawn_log_writer(&cfg.data_dir, admin.sender(), log_cfg) {
                Ok(pair) => pair,
                Err(err) => {
                    drop(admin);
                    let _ = admin_thread.join();
                    return Err(err);
                }
            };

        // Read-only WAL pool opens strictly after `spawn_log_writer` completes migrations.
        let logs_db_path = cfg.data_dir.join(GATEWAY_LOGS_DB_FILENAME);
        let read_pool = match LogsReadPool::open(&logs_db_path) {
            Ok(pool) => pool,
            Err(err) => {
                drop(logs);
                let _ = log_thread.join();
                drop(admin);
                let _ = admin_thread.join();
                return Err(err);
            }
        };

        Ok(Self {
            data_dir: cfg.data_dir,
            admin,
            logs,
            read_pool,
            admin_thread: Some(admin_thread),
            log_thread: Some(log_thread),
        })
    }

    pub fn data_dir(&self) -> &Path {
        &self.data_dir
    }

    pub fn admin(&self) -> &AdminHandle {
        &self.admin
    }

    pub fn verifier(&self) -> KeyVerifier {
        self.admin.verifier()
    }

    pub fn logs(&self) -> &LogHandle {
        &self.logs
    }

    pub fn read_pool(&self) -> &LogsReadPool {
        &self.read_pool
    }

    /// Executes the strict 3-step shutdown sequence:
    /// 1. Close all read-only `gateway-logs.db` pool connections so WAL truncation is unblocked.
    /// 2. Close `log_tx` and join `LogWriter` (drain -> final `FlushLastUsed` -> `TRUNCATE` -> close).
    /// 3. Close `admin_tx` and join `AdminWriter` (apply final `FlushLastUsed` -> `TRUNCATE` -> close).
    pub async fn shutdown(mut self) -> Result<(), StoreError> {
        let mut first_err: Option<StoreError> = None;

        // Step 1: Close all read-only connections on gateway-logs.db.
        self.read_pool.close_all().await;

        // Step 2: Drop log handles and join LogWriter thread.
        let log_thread = self.log_thread.take();
        let admin_thread = self.admin_thread.take();
        let Self { admin, logs, .. } = self;
        drop(logs);

        if let Some(handle) = log_thread {
            match tokio::task::spawn_blocking(move || handle.join()).await {
                Ok(Ok(Ok(()))) => {}
                Ok(Ok(Err(err))) => first_err = first_err.or(Some(err)),
                Ok(Err(_)) | Err(_) => {
                    first_err = first_err.or(Some(StoreError::InvalidInput(
                        "log writer thread panicked during shutdown".to_string(),
                    )));
                }
            }
        }

        // Step 3: Drop admin handle (LogWriter's sender clone is already dropped) and join AdminWriter.
        drop(admin);
        if let Some(handle) = admin_thread {
            match tokio::task::spawn_blocking(move || handle.join()).await {
                Ok(Ok(Ok(()))) => {}
                Ok(Ok(Err(err))) => first_err = first_err.or(Some(err)),
                Ok(Err(_)) | Err(_) => {
                    first_err = first_err.or(Some(StoreError::InvalidInput(
                        "admin writer thread panicked during shutdown".to_string(),
                    )));
                }
            }
        }

        match first_err {
            Some(err) => Err(err),
            None => Ok(()),
        }
    }
}

pub(crate) fn now_unix_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::migrations::{GATEWAY_DB_FILENAME, GATEWAY_LOGS_DB_FILENAME};
    use std::fs;
    use std::sync::atomic::{AtomicU64, Ordering};

    struct TempDir(PathBuf);

    impl TempDir {
        fn new(prefix: &str) -> Self {
            static COUNTER: AtomicU64 = AtomicU64::new(0);
            let n = COUNTER.fetch_add(1, Ordering::Relaxed);
            let path = std::env::temp_dir().join(format!(
                "chaldea-gw-store-{prefix}-{}-{n}",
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

    #[tokio::test]
    async fn shutdown_truncates_wal_after_concurrent_reads_and_writes() {
        let dir = TempDir::new("shutdown-wal");
        let store = GatewayStore::open(dir.path()).expect("open gateway store");

        let created = store
            .admin()
            .create_key(CreateKeyInput {
                name: "shutdown-key".to_string(),
                notes: None,
            })
            .await
            .unwrap();

        for i in 0..50 {
            assert!(store.logs().record(RequestLogEvent {
                request_id: format!("req_sd_{i}"),
                cluster_id: "default".to_string(),
                started_at_ms: 1_700_000_000_000 + i * 100,
                ended_at_ms: 1_700_000_000_050 + i * 100,
                duration_ms: 50,
                ttft_ms: Some(12),
                key_id: created.key.id.clone(),
                key_name_snapshot: Some("shutdown-key".to_string()),
                endpoint: "/v1/chat/completions".to_string(),
                protocol: "openai".to_string(),
                requested_model: Some("qwen3-32b".to_string()),
                served_model: Some("qwen3-32b".to_string()),
                chaldea_group: None,
                streaming: false,
                status: 200,
                error_code: None,
                prompt_tokens: Some(20),
                completion_tokens: Some(10),
                total_tokens: Some(30),
                cached_tokens: Some(0),
                reasoning_tokens: Some(0),
                bytes_in: 64,
                bytes_out: 128,
                media_kind: None,
                media_meta_json: None,
            }));
        }
        store.logs().flush().await.unwrap();

        // Fan out concurrent read-pool queries so multiple read connections are opened and held in pool.
        let mut readers = Vec::new();
        for _ in 0..8 {
            let pool = store.read_pool().clone();
            readers.push(tokio::spawn(async move {
                pool.query_requests(RequestLogFilter::default()).await
            }));
        }
        for r in readers {
            let page = r.await.unwrap().unwrap();
            assert_eq!(page.items.len(), 50);
        }

        // Execute strict 3-step shutdown.
        store.shutdown().await.expect("clean 3-step shutdown");

        // Both -wal files must either be removed or truncated to 0 bytes.
        for db in [GATEWAY_DB_FILENAME, GATEWAY_LOGS_DB_FILENAME] {
            let wal = dir.path().join(format!("{db}-wal"));
            if wal.exists() {
                let len = fs::metadata(&wal).unwrap().len();
                assert_eq!(
                    len, 0,
                    "expected 0-byte WAL after shutdown for {db}, got {len}"
                );
            }
        }
    }
}
