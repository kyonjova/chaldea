//! Batched `LogWriter` thread (`gateway-logs.db`), hourly rollup aggregation,
//! retention pruning, and bounded read-only WAL query pool (`LogsReadPool`).

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, mpsc as std_mpsc};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use rusqlite::types::Value as SqlValue;
use rusqlite::{Connection, TransactionBehavior, params, params_from_iter};
use serde::{Deserialize, Serialize};
use tokio::sync::{Semaphore, mpsc, oneshot};

use super::keys::AdminCmd;
use super::migrations::{
    WalCheckpointMode, checkpoint_wal, incremental_vacuum, open_and_migrate_logs_db,
    open_readonly_logs_conn,
};
use super::{StoreError, now_unix_ms};

pub const LOG_CHANNEL_CAPACITY: usize = 4096;
pub const LOG_BATCH_MAX: usize = 128;
pub const LOG_READ_POOL_SIZE: usize = 4;
pub const PRUNE_BATCH_LIMIT: usize = 5000;
pub const PRUNE_MAX_BATCHES_PER_CYCLE: usize = 64;
const STARTUP_PRUNE_DELAY: Duration = Duration::from_secs(5);
const MIN_VACUUM_PAGES: u32 = 200;
const MAX_VACUUM_PAGES: u32 = 16_384;
pub const HOUR_MS: i64 = 3_600_000;
/// Maximum UTF-8 characters stored for `requested_model` / `served_model` in SQLite
/// (`request_logs` and `usage_hourly` PRIMARY KEY), matching `MAX_CONTINUATION_ID_LEN`.
pub const MAX_LOGGED_MODEL_CHARS: usize = 256;
const MAX_REQUEST_LIMIT: usize = 200;
const TOP_BREAKDOWN_LIMIT: usize = 20;

/// Truncate `raw` to at most `MAX_LOGGED_MODEL_CHARS` UTF-8 scalar values on a valid
/// UTF-8 character boundary without heap allocation.
pub fn clamp_model_chars(raw: &str) -> &str {
    match raw.char_indices().nth(MAX_LOGGED_MODEL_CHARS) {
        Some((idx, _)) => &raw[..idx],
        None => raw,
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RequestLogEvent {
    pub request_id: String,
    pub cluster_id: String,
    pub started_at_ms: i64,
    pub ended_at_ms: i64,
    pub duration_ms: i64,
    pub ttft_ms: Option<i64>,
    pub key_id: String,
    pub key_name_snapshot: Option<String>,
    pub endpoint: String,
    pub protocol: String,
    pub requested_model: Option<String>,
    pub served_model: Option<String>,
    pub chaldea_group: Option<String>,
    pub streaming: bool,
    pub status: u16,
    pub error_code: Option<String>,
    pub prompt_tokens: Option<i64>,
    pub completion_tokens: Option<i64>,
    pub total_tokens: Option<i64>,
    pub cached_tokens: Option<i64>,
    pub reasoning_tokens: Option<i64>,
    pub bytes_in: u64,
    pub bytes_out: u64,
    pub media_kind: Option<String>,
    pub media_meta_json: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct RequestLogRecord {
    pub id: i64,
    pub request_id: String,
    pub cluster_id: String,
    pub started_at_ms: i64,
    pub ended_at_ms: i64,
    pub duration_ms: i64,
    pub ttft_ms: Option<i64>,
    pub key_id: String,
    pub key_name_snapshot: Option<String>,
    pub endpoint: String,
    pub protocol: String,
    pub requested_model: Option<String>,
    pub served_model: Option<String>,
    pub chaldea_group: Option<String>,
    pub streaming: bool,
    pub status: u16,
    pub error_code: Option<String>,
    pub prompt_tokens: Option<i64>,
    pub completion_tokens: Option<i64>,
    pub total_tokens: Option<i64>,
    pub cached_tokens: Option<i64>,
    pub reasoning_tokens: Option<i64>,
    pub bytes_in: u64,
    pub bytes_out: u64,
    pub media_kind: Option<String>,
    pub media_meta_json: Option<String>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub struct RequestCursor {
    pub started_at_ms: i64,
    pub id: i64,
}

#[derive(Debug, Clone)]
pub struct RequestLogFilter {
    pub key_id: Option<String>,
    pub model: Option<String>,
    pub status: Option<u16>,
    pub errors_only: bool,
    pub protocol: Option<String>,
    pub endpoint: Option<String>,
    pub from_ms: Option<i64>,
    pub to_ms: Option<i64>,
    pub cursor: Option<RequestCursor>,
    pub limit: usize,
}

impl Default for RequestLogFilter {
    fn default() -> Self {
        Self {
            key_id: None,
            model: None,
            status: None,
            errors_only: false,
            protocol: None,
            endpoint: None,
            from_ms: None,
            to_ms: None,
            cursor: None,
            limit: 50,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct RequestLogPage {
    pub items: Vec<RequestLogRecord>,
    pub next_cursor: Option<RequestCursor>,
}

#[derive(Debug, Clone)]
pub struct UsageFilter {
    pub from_ms: i64,
    pub to_ms: i64,
    pub key_id: Option<String>,
    pub model: Option<String>,
    pub cluster_id: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct UsageTotals {
    pub requests: i64,
    pub errors: i64,
    pub prompt_tokens: i64,
    pub completion_tokens: i64,
    pub cached_tokens: i64,
    pub reasoning_tokens: i64,
    pub total_tokens: i64,
    pub bytes_in: i64,
    pub bytes_out: i64,
    pub ttft_sum_ms: i64,
    pub ttft_count: i64,
    pub duration_sum_ms: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct UsageBucket {
    pub hour_bucket_ms: i64,
    pub requests: i64,
    pub errors: i64,
    pub prompt_tokens: i64,
    pub completion_tokens: i64,
    pub cached_tokens: i64,
    pub reasoning_tokens: i64,
    pub total_tokens: i64,
    pub bytes_in: i64,
    pub bytes_out: i64,
    pub ttft_sum_ms: i64,
    pub ttft_count: i64,
    pub duration_sum_ms: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct UsageByModel {
    pub model: String,
    pub requests: i64,
    pub errors: i64,
    pub total_tokens: i64,
    pub cached_tokens: i64,
    pub bytes_out: i64,
    pub duration_sum_ms: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct UsageByKey {
    pub key_id: String,
    pub requests: i64,
    pub errors: i64,
    pub total_tokens: i64,
    pub cached_tokens: i64,
    pub bytes_out: i64,
    pub duration_sum_ms: i64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct UsageSummary {
    pub effective_from_ms: i64,
    pub effective_to_ms: i64,
    pub totals: UsageTotals,
    pub buckets: Vec<UsageBucket>,
    pub top_models: Vec<UsageByModel>,
    pub top_keys: Vec<UsageByKey>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PruneReport {
    pub deleted_rows: usize,
    pub cutoff_ms: i64,
    pub complete: bool,
}

#[derive(Debug, Clone)]
pub struct LogWriterConfig {
    pub retention_days: u32,
    pub usage_retention_days: u32,
    pub last_used_flush_interval: Duration,
    pub prune_interval: Duration,
}

impl Default for LogWriterConfig {
    fn default() -> Self {
        Self {
            retention_days: crate::config::DEFAULT_REQUEST_RETENTION_DAYS,
            usage_retention_days: crate::config::DEFAULT_USAGE_RETENTION_DAYS,
            last_used_flush_interval: Duration::from_secs(10),
            prune_interval: Duration::from_secs(3600),
        }
    }
}

enum LogControlCmd {
    Flush {
        reply: oneshot::Sender<Result<(), StoreError>>,
    },
    Prune {
        cutoff_ms: i64,
        max_batches: Option<usize>,
        reply: oneshot::Sender<Result<PruneReport, StoreError>>,
    },
    PruneUsage {
        cutoff_bucket_ms: i64,
        max_batches: Option<usize>,
        reply: oneshot::Sender<Result<PruneReport, StoreError>>,
    },
    Shutdown,
}

#[derive(Clone)]
pub struct LogHandle {
    event_tx: mpsc::Sender<RequestLogEvent>,
    ctrl_tx: mpsc::Sender<LogControlCmd>,
    dropped_total: Arc<AtomicU64>,
    store_errors_total: Arc<AtomicU64>,
}

#[derive(Clone)]
pub struct LogsReadPool {
    db_path: PathBuf,
    max_conns: usize,
    permits: Arc<Semaphore>,
    conns: Arc<Mutex<Vec<Connection>>>,
    closed: Arc<AtomicBool>,
}

pub fn hour_bucket_ms(started_at_ms: i64) -> i64 {
    started_at_ms.max(0).div_euclid(HOUR_MS) * HOUR_MS
}

/// Compute `(first_bucket_ms, last_bucket_ms, effective_from_ms, effective_to_ms)` for an
/// hourly-rollup usage query covering `[from_ms, to_ms]`.
///
/// - `first_bucket_ms` / `effective_from_ms` are floored to the start of the hour containing `from_ms`.
/// - When `to_ms > from_ms` and `to_ms` falls exactly on an hour boundary (`to_ms % HOUR_MS == 0`),
///   that boundary is treated as an exclusive upper bound so the next full hour is NOT quietly included.
/// - `effective_to_ms` is the exclusive end of the last included hour bucket (`last_bucket_ms + HOUR_MS`).
/// - Returns `None` when `from_ms > to_ms`.
pub fn usage_bucket_bounds(from_ms: i64, to_ms: i64) -> Option<(i64, i64, i64, i64)> {
    if from_ms > to_ms {
        return None;
    }
    let first_bucket = hour_bucket_ms(from_ms);
    let raw_to_bucket = hour_bucket_ms(to_ms);
    let last_bucket = if to_ms > from_ms && to_ms == raw_to_bucket {
        raw_to_bucket.saturating_sub(HOUR_MS).max(first_bucket)
    } else {
        raw_to_bucket
    };
    let effective_from_ms = first_bucket;
    let effective_to_ms = last_bucket.saturating_add(HOUR_MS);
    Some((
        first_bucket,
        last_bucket,
        effective_from_ms,
        effective_to_ms,
    ))
}

fn canonical_cluster_id(raw: &str) -> &str {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        "default"
    } else {
        trimmed
    }
}

/// Select the canonical `usage_hourly.model` rollup key for a request event.
///
/// Prefers non-empty `served_model`. Falls back to non-empty `requested_model` only
/// when the request did not fail (`!is_error`); unrouted failures (`served_model`
/// absent and `is_error == true`) coalesce into `"_unknown"` so client-supplied model
/// names on failed requests cannot amplify `usage_hourly` cardinality.
pub fn canonical_rollup_model<'a>(
    served: Option<&'a str>,
    requested: Option<&'a str>,
    is_error: bool,
) -> &'a str {
    served
        .filter(|s| !s.is_empty())
        .or_else(|| {
            (!is_error)
                .then_some(requested)
                .flatten()
                .filter(|s| !s.is_empty())
        })
        .unwrap_or("_unknown")
}

fn clamp_u64_to_i64(v: u64) -> i64 {
    i64::try_from(v).unwrap_or(i64::MAX)
}

fn merge_last_used(
    pending: &mut HashMap<String, i64>,
    entries: impl IntoIterator<Item = (String, i64)>,
) {
    for (key_id, ts_ms) in entries {
        pending
            .entry(key_id)
            .and_modify(|cur| {
                if ts_ms > *cur {
                    *cur = ts_ms;
                }
            })
            .or_insert(ts_ms);
    }
}

fn try_flush_last_used(
    admin_tx: &std_mpsc::SyncSender<AdminCmd>,
    pending: &mut HashMap<String, i64>,
) {
    if pending.is_empty() {
        return;
    }
    let batch: Vec<(String, i64)> = pending.drain().collect();
    match admin_tx.try_send(AdminCmd::FlushLastUsed { batch }) {
        Ok(()) => {}
        Err(std_mpsc::TrySendError::Full(cmd)) => {
            if let AdminCmd::FlushLastUsed { batch } = cmd {
                merge_last_used(pending, batch);
            }
        }
        Err(std_mpsc::TrySendError::Disconnected(_)) => {}
    }
}

fn flush_last_used_blocking(
    admin_tx: &std_mpsc::SyncSender<AdminCmd>,
    pending: &mut HashMap<String, i64>,
) {
    if pending.is_empty() {
        return;
    }
    let batch: Vec<(String, i64)> = pending.drain().collect();
    let _ = admin_tx.send(AdminCmd::FlushLastUsed { batch });
}

fn commit_event_batch(
    conn: &mut Connection,
    batch: &[RequestLogEvent],
    pending_last_used: &mut HashMap<String, i64>,
) -> Result<(), StoreError> {
    if batch.is_empty() {
        return Ok(());
    }

    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let mut newly_used: Vec<(String, i64)> = Vec::new();
    {
        let mut insert_log = tx.prepare_cached(
            "INSERT OR IGNORE INTO request_logs (
                request_id, cluster_id, started_at_ms, ended_at_ms, duration_ms, ttft_ms,
                key_id, key_name_snapshot, endpoint, protocol, requested_model, served_model,
                chaldea_group, streaming, status, error_code,
                prompt_tokens, completion_tokens, total_tokens, cached_tokens, reasoning_tokens,
                bytes_in, bytes_out, media_kind, media_meta_json
             ) VALUES (
                ?1, ?2, ?3, ?4, ?5, ?6,
                ?7, ?8, ?9, ?10, ?11, ?12,
                ?13, ?14, ?15, ?16,
                ?17, ?18, ?19, ?20, ?21,
                ?22, ?23, ?24, ?25
             )",
        )?;
        let mut upsert_hourly = tx.prepare_cached(
            "INSERT INTO usage_hourly (
                hour_bucket_ms, cluster_id, key_id, model, endpoint,
                requests, errors, prompt_tokens, completion_tokens, cached_tokens,
                reasoning_tokens, total_tokens, bytes_in, bytes_out,
                ttft_sum_ms, ttft_count, duration_sum_ms
             ) VALUES (
                ?1, ?2, ?3, ?4, ?5,
                1, ?6, ?7, ?8, ?9,
                ?10, ?11, ?12, ?13,
                ?14, ?15, ?16
             )
             ON CONFLICT(hour_bucket_ms, cluster_id, key_id, model, endpoint) DO UPDATE SET
                requests = requests + 1,
                errors = errors + excluded.errors,
                prompt_tokens = prompt_tokens + excluded.prompt_tokens,
                completion_tokens = completion_tokens + excluded.completion_tokens,
                cached_tokens = cached_tokens + excluded.cached_tokens,
                reasoning_tokens = reasoning_tokens + excluded.reasoning_tokens,
                total_tokens = total_tokens + excluded.total_tokens,
                bytes_in = bytes_in + excluded.bytes_in,
                bytes_out = bytes_out + excluded.bytes_out,
                ttft_sum_ms = ttft_sum_ms + excluded.ttft_sum_ms,
                ttft_count = ttft_count + excluded.ttft_count,
                duration_sum_ms = duration_sum_ms + excluded.duration_sum_ms",
        )?;

        for ev in batch {
            let cluster_id = canonical_cluster_id(&ev.cluster_id);
            let bytes_in = clamp_u64_to_i64(ev.bytes_in);
            let bytes_out = clamp_u64_to_i64(ev.bytes_out);
            let requested_model = ev.requested_model.as_deref().map(clamp_model_chars);
            let served_model = ev.served_model.as_deref().map(clamp_model_chars);

            let inserted = insert_log.execute(params![
                ev.request_id,
                cluster_id,
                ev.started_at_ms,
                ev.ended_at_ms,
                ev.duration_ms,
                ev.ttft_ms,
                ev.key_id,
                ev.key_name_snapshot,
                ev.endpoint,
                ev.protocol,
                requested_model,
                served_model,
                ev.chaldea_group,
                i64::from(ev.streaming),
                i64::from(ev.status),
                ev.error_code,
                ev.prompt_tokens,
                ev.completion_tokens,
                ev.total_tokens,
                ev.cached_tokens,
                ev.reasoning_tokens,
                bytes_in,
                bytes_out,
                ev.media_kind,
                ev.media_meta_json,
            ])?;

            if inserted > 0 {
                let bucket = hour_bucket_ms(ev.started_at_ms);
                let is_error_flag = ev.status >= 400 || ev.error_code.is_some();
                let is_error: i64 = i64::from(is_error_flag);
                let model = canonical_rollup_model(served_model, requested_model, is_error_flag);
                let (ttft_sum, ttft_count) = match ev.ttft_ms {
                    Some(v) => (v.max(0), 1i64),
                    None => (0i64, 0i64),
                };

                upsert_hourly.execute(params![
                    bucket,
                    cluster_id,
                    ev.key_id,
                    model,
                    ev.endpoint,
                    is_error,
                    ev.prompt_tokens.unwrap_or(0).max(0),
                    ev.completion_tokens.unwrap_or(0).max(0),
                    ev.cached_tokens.unwrap_or(0).max(0),
                    ev.reasoning_tokens.unwrap_or(0).max(0),
                    ev.total_tokens.unwrap_or(0).max(0),
                    bytes_in,
                    bytes_out,
                    ttft_sum,
                    ttft_count,
                    ev.duration_ms.max(0),
                ])?;

                newly_used.push((ev.key_id.clone(), ev.started_at_ms));
            }
        }
    }
    tx.commit()?;
    merge_last_used(pending_last_used, newly_used);
    Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PrunePhase {
    RequestLogs,
    UsageHourly,
}

struct ActivePrune {
    request_cutoff_ms: Option<i64>,
    usage_cutoff_ms: Option<i64>,
    phase: PrunePhase,
    remaining_batches: Option<usize>,
    total_deleted: usize,
    reply: Option<oneshot::Sender<Result<PruneReport, StoreError>>>,
}

impl ActivePrune {
    fn report_cutoff_ms(&self) -> i64 {
        match self.phase {
            PrunePhase::RequestLogs => self.request_cutoff_ms.or(self.usage_cutoff_ms).unwrap_or(0),
            PrunePhase::UsageHourly => self.usage_cutoff_ms.or(self.request_cutoff_ms).unwrap_or(0),
        }
    }
}

fn prune_one_batch(conn: &mut Connection, cutoff_ms: i64) -> Result<usize, StoreError> {
    let deleted_rows = conn.execute(
        "DELETE FROM request_logs WHERE id IN (
            SELECT id FROM request_logs WHERE started_at_ms < ?1 LIMIT ?2
         )",
        params![cutoff_ms, PRUNE_BATCH_LIMIT as i64],
    )?;
    Ok(deleted_rows)
}

fn prune_one_usage_batch(
    conn: &mut Connection,
    cutoff_bucket_ms: i64,
) -> Result<usize, StoreError> {
    let deleted_rows = conn.execute(
        "DELETE FROM usage_hourly WHERE rowid IN (
            SELECT rowid FROM usage_hourly WHERE hour_bucket_ms < ?1 LIMIT ?2
         )",
        params![cutoff_bucket_ms, PRUNE_BATCH_LIMIT as i64],
    )?;
    Ok(deleted_rows)
}

fn has_more_prunable_rows(conn: &Connection, cutoff_ms: i64) -> Result<bool, StoreError> {
    let exists: i64 = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM request_logs WHERE started_at_ms < ?1)",
        [cutoff_ms],
        |row| row.get(0),
    )?;
    Ok(exists != 0)
}

fn has_more_prunable_usage_rows(
    conn: &Connection,
    cutoff_bucket_ms: i64,
) -> Result<bool, StoreError> {
    let exists: i64 = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM usage_hourly WHERE hour_bucket_ms < ?1)",
        [cutoff_bucket_ms],
        |row| row.get(0),
    )?;
    Ok(exists != 0)
}

fn has_more_for_prune(conn: &Connection, prune: &ActivePrune) -> bool {
    let more_req = prune.phase == PrunePhase::RequestLogs
        && prune
            .request_cutoff_ms
            .is_some_and(|c| has_more_prunable_rows(conn, c).unwrap_or(true));
    let more_usage = prune
        .usage_cutoff_ms
        .is_some_and(|c| has_more_prunable_usage_rows(conn, c).unwrap_or(true));
    more_req || more_usage
}

fn finish_active_prune(conn: &Connection, prune: ActivePrune, thread_errors: &AtomicU64) {
    let complete = !has_more_for_prune(conn, &prune);
    let cutoff_ms = prune.report_cutoff_ms();
    let maint = finish_prune_maintenance(conn, prune.total_deleted);
    if let Err(ref err) = maint {
        thread_errors.fetch_add(1, Ordering::Relaxed);
        if prune.reply.is_none() {
            tracing::warn!(error = %err, "periodic retention prune maintenance failed");
        }
    }
    if let Some(reply) = prune.reply {
        let _ = reply.send(maint.map(|()| PruneReport {
            deleted_rows: prune.total_deleted,
            cutoff_ms,
            complete,
        }));
    }
}

fn finish_prune_maintenance(conn: &Connection, total_deleted: usize) -> Result<(), StoreError> {
    if total_deleted == 0 {
        return Ok(());
    }
    let freelist_pages: i64 = conn
        .query_row("PRAGMA freelist_count", [], |row| row.get(0))
        .unwrap_or(0);
    let proportional_pages = u32::try_from(total_deleted / 25).unwrap_or(u32::MAX);
    let target_pages = u32::try_from(freelist_pages.max(0))
        .unwrap_or(u32::MAX)
        .max(proportional_pages)
        .clamp(MIN_VACUUM_PAGES, MAX_VACUUM_PAGES);
    incremental_vacuum(conn, target_pages)?;
    checkpoint_wal(conn, WalCheckpointMode::Passive)?;
    Ok(())
}

fn fill_and_commit_batch(
    conn: &mut Connection,
    event_rx: &mut mpsc::Receiver<RequestLogEvent>,
    pending_last_used: &mut HashMap<String, i64>,
    dropped_total: &AtomicU64,
    store_errors_total: &AtomicU64,
    batch: &mut Vec<RequestLogEvent>,
) -> bool {
    while batch.len() < LOG_BATCH_MAX {
        match event_rx.try_recv() {
            Ok(ev) => batch.push(ev),
            Err(_) => break,
        }
    }
    if batch.is_empty() {
        return false;
    }
    if let Err(err) = commit_event_batch(conn, batch, pending_last_used) {
        store_errors_total.fetch_add(1, Ordering::Relaxed);
        dropped_total.fetch_add(batch.len() as u64, Ordering::Relaxed);
        tracing::warn!(error = %err, batch_len = batch.len(), "failed to commit request log batch");
    }
    let full_batch = batch.len() == LOG_BATCH_MAX;
    batch.clear();
    full_batch
}

fn drain_queued_events(
    conn: &mut Connection,
    event_rx: &mut mpsc::Receiver<RequestLogEvent>,
    pending_last_used: &mut HashMap<String, i64>,
    dropped_total: &AtomicU64,
    store_errors_total: &AtomicU64,
) {
    let mut batch = Vec::with_capacity(LOG_BATCH_MAX);
    while fill_and_commit_batch(
        conn,
        event_rx,
        pending_last_used,
        dropped_total,
        store_errors_total,
        &mut batch,
    ) {}
}

/// Opens and migrates `gateway-logs.db`, then spawns the dedicated `LogWriter` OS thread.
pub fn spawn_log_writer(
    data_dir: &Path,
    admin_tx: std_mpsc::SyncSender<AdminCmd>,
    cfg: LogWriterConfig,
) -> Result<(LogHandle, JoinHandle<Result<(), StoreError>>), StoreError> {
    let mut conn = open_and_migrate_logs_db(data_dir)?;
    let (event_tx, mut event_rx) = mpsc::channel::<RequestLogEvent>(LOG_CHANNEL_CAPACITY);
    let (ctrl_tx, mut ctrl_rx) = mpsc::channel::<LogControlCmd>(16);
    let dropped_total = Arc::new(AtomicU64::new(0));
    let store_errors_total = Arc::new(AtomicU64::new(0));
    let thread_dropped = Arc::clone(&dropped_total);
    let thread_errors = Arc::clone(&store_errors_total);

    let join_handle = thread::Builder::new()
        .name("gateway-log-writer".to_string())
        .spawn(move || -> Result<(), StoreError> {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_time()
                .build()?;
            rt.block_on(async {
                let mut pending_last_used: HashMap<String, i64> = HashMap::new();
                let flush_every = cfg.last_used_flush_interval.max(Duration::from_millis(50));
                let prune_every = cfg.prune_interval.max(Duration::from_millis(50));
                let startup_prune_delay = prune_every.min(STARTUP_PRUNE_DELAY);

                let mut last_used_tick = tokio::time::interval(flush_every);
                last_used_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                last_used_tick.tick().await;

                // Fire an initial bounded retention prune shortly after startup when retention is
                // enabled so short-lived processes restarted under the hourly cadence still prune.
                let mut prune_tick = tokio::time::interval_at(
                    tokio::time::Instant::now() + startup_prune_delay,
                    prune_every,
                );
                prune_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

                let mut ctrl_closed = false;
                let mut active_prune: Option<ActivePrune> = None;

                loop {
                    tokio::select! {
                        maybe_ev = event_rx.recv() => {
                            match maybe_ev {
                                Some(first) => {
                                    let mut batch = Vec::with_capacity(LOG_BATCH_MAX);
                                    batch.push(first);
                                    fill_and_commit_batch(
                                        &mut conn,
                                        &mut event_rx,
                                        &mut pending_last_used,
                                        &thread_dropped,
                                        &thread_errors,
                                        &mut batch,
                                    );
                                }
                                None => break,
                            }
                        }
                        maybe_ctrl = ctrl_rx.recv(), if !ctrl_closed => {
                            match maybe_ctrl {
                                Some(LogControlCmd::Flush { reply }) => {
                                    drain_queued_events(
                                        &mut conn,
                                        &mut event_rx,
                                        &mut pending_last_used,
                                        &thread_dropped,
                                        &thread_errors,
                                    );
                                    try_flush_last_used(&admin_tx, &mut pending_last_used);
                                    let _ = reply.send(Ok(()));
                                }
                                Some(LogControlCmd::Prune { cutoff_ms, max_batches, reply }) => {
                                    drain_queued_events(
                                        &mut conn,
                                        &mut event_rx,
                                        &mut pending_last_used,
                                        &thread_dropped,
                                        &thread_errors,
                                    );
                                    if let Some(prev) = active_prune.take() {
                                        finish_active_prune(&conn, prev, &thread_errors);
                                    }
                                    active_prune = Some(ActivePrune {
                                        request_cutoff_ms: Some(cutoff_ms),
                                        usage_cutoff_ms: None,
                                        phase: PrunePhase::RequestLogs,
                                        remaining_batches: max_batches,
                                        total_deleted: 0,
                                        reply: Some(reply),
                                    });
                                }
                                Some(LogControlCmd::PruneUsage {
                                    cutoff_bucket_ms,
                                    max_batches,
                                    reply,
                                }) => {
                                    drain_queued_events(
                                        &mut conn,
                                        &mut event_rx,
                                        &mut pending_last_used,
                                        &thread_dropped,
                                        &thread_errors,
                                    );
                                    if let Some(prev) = active_prune.take() {
                                        finish_active_prune(&conn, prev, &thread_errors);
                                    }
                                    active_prune = Some(ActivePrune {
                                        request_cutoff_ms: None,
                                        usage_cutoff_ms: Some(cutoff_bucket_ms),
                                        phase: PrunePhase::UsageHourly,
                                        remaining_batches: max_batches,
                                        total_deleted: 0,
                                        reply: Some(reply),
                                    });
                                }
                                Some(LogControlCmd::Shutdown) => {
                                    if let Some(prev) = active_prune.take()
                                        && let Some(prev_reply) = prev.reply
                                    {
                                        let _ = prev_reply.send(Err(StoreError::Closed));
                                    }
                                    event_rx.close();
                                    ctrl_rx.close();
                                    break;
                                }
                                None => {
                                    ctrl_closed = true;
                                }
                            }
                        }
                        _ = last_used_tick.tick() => {
                            try_flush_last_used(&admin_tx, &mut pending_last_used);
                        }
                        _ = prune_tick.tick() => {
                            if (cfg.retention_days > 0 || cfg.usage_retention_days > 0)
                                && active_prune.is_none()
                            {
                                let now = now_unix_ms();
                                let request_cutoff_ms = (cfg.retention_days > 0).then(|| {
                                    let retention_ms =
                                        i64::from(cfg.retention_days).saturating_mul(86_400_000);
                                    now.saturating_sub(retention_ms)
                                });
                                let usage_cutoff_ms = (cfg.usage_retention_days > 0).then(|| {
                                    let usage_ms = i64::from(cfg.usage_retention_days)
                                        .saturating_mul(86_400_000);
                                    hour_bucket_ms(now.saturating_sub(usage_ms))
                                });
                                let phase = if request_cutoff_ms.is_some() {
                                    PrunePhase::RequestLogs
                                } else {
                                    PrunePhase::UsageHourly
                                };
                                active_prune = Some(ActivePrune {
                                    request_cutoff_ms,
                                    usage_cutoff_ms,
                                    phase,
                                    remaining_batches: Some(PRUNE_MAX_BATCHES_PER_CYCLE),
                                    total_deleted: 0,
                                    reply: None,
                                });
                            }
                        }
                        _ = tokio::task::yield_now(), if active_prune.is_some() => {
                            if let Some(mut prune) = active_prune.take() {
                                if prune.remaining_batches == Some(0) {
                                    finish_active_prune(&conn, prune, &thread_errors);
                                    continue;
                                }
                                let step_result = match prune.phase {
                                    PrunePhase::RequestLogs => match prune.request_cutoff_ms {
                                        Some(cutoff) => prune_one_batch(&mut conn, cutoff),
                                        None => Ok(0),
                                    },
                                    PrunePhase::UsageHourly => match prune.usage_cutoff_ms {
                                        Some(cutoff) => prune_one_usage_batch(&mut conn, cutoff),
                                        None => Ok(0),
                                    },
                                };
                                match step_result {
                                    Ok(deleted) => {
                                        prune.total_deleted += deleted;
                                        if let Some(rem) = prune.remaining_batches.as_mut() {
                                            *rem = rem.saturating_sub(1);
                                        }
                                        let budget_left =
                                            prune.remaining_batches.is_none_or(|rem| rem > 0);
                                        if deleted == PRUNE_BATCH_LIMIT && budget_left {
                                            active_prune = Some(prune);
                                        } else if prune.phase == PrunePhase::RequestLogs
                                            && prune.usage_cutoff_ms.is_some()
                                            && budget_left
                                        {
                                            prune.phase = PrunePhase::UsageHourly;
                                            active_prune = Some(prune);
                                        } else {
                                            let cutoff_ms = prune.report_cutoff_ms();
                                            let complete = if deleted < PRUNE_BATCH_LIMIT
                                                && (prune.phase == PrunePhase::UsageHourly
                                                    || prune.usage_cutoff_ms.is_none())
                                            {
                                                true
                                            } else {
                                                !has_more_for_prune(&conn, &prune)
                                            };
                                            let maint = finish_prune_maintenance(
                                                &conn,
                                                prune.total_deleted,
                                            );
                                            if let Err(ref err) = maint {
                                                thread_errors.fetch_add(1, Ordering::Relaxed);
                                                if prune.reply.is_none() {
                                                    tracing::warn!(error = %err, "periodic retention maintenance failed");
                                                }
                                            }
                                            if let Some(reply) = prune.reply {
                                                let _ = reply.send(maint.map(|()| PruneReport {
                                                    deleted_rows: prune.total_deleted,
                                                    cutoff_ms,
                                                    complete,
                                                }));
                                            }
                                        }
                                    }
                                    Err(err) => {
                                        thread_errors.fetch_add(1, Ordering::Relaxed);
                                        if let Some(reply) = prune.reply {
                                            let _ = reply.send(Err(err));
                                        } else {
                                            tracing::warn!(error = %err, "periodic retention prune failed");
                                        }
                                    }
                                }
                            }
                        }
                    }
                }

                // Final drain and reliable last_used flush before closing gateway-logs.db.
                drain_queued_events(
                    &mut conn,
                    &mut event_rx,
                    &mut pending_last_used,
                    &thread_dropped,
                    &thread_errors,
                );
                flush_last_used_blocking(&admin_tx, &mut pending_last_used);
            });

            if let Err(err) = checkpoint_wal(&conn, WalCheckpointMode::Truncate) {
                tracing::warn!(error = %err, "gateway-logs.db WAL truncate checkpoint failed on shutdown");
            }
            if let Err((_, err)) = conn.close() {
                return Err(StoreError::Sqlite(err));
            }
            Ok(())
        })?;

    Ok((
        LogHandle {
            event_tx,
            ctrl_tx,
            dropped_total,
            store_errors_total,
        },
        join_handle,
    ))
}

impl LogHandle {
    #[cfg(test)]
    fn from_parts_for_channel(event_tx: mpsc::Sender<RequestLogEvent>) -> Self {
        let (ctrl_tx, _ctrl_rx) = mpsc::channel(1);
        Self {
            event_tx,
            ctrl_tx,
            dropped_total: Arc::new(AtomicU64::new(0)),
            store_errors_total: Arc::new(AtomicU64::new(0)),
        }
    }

    /// Enqueues an authenticated request log event without blocking.
    /// Increments `dropped_total` and returns `false` if the bounded queue is full or closed.
    pub fn record(&self, event: RequestLogEvent) -> bool {
        match self.event_tx.try_send(event) {
            Ok(()) => true,
            Err(mpsc::error::TrySendError::Full(_)) | Err(mpsc::error::TrySendError::Closed(_)) => {
                self.dropped_total.fetch_add(1, Ordering::Relaxed);
                false
            }
        }
    }

    pub fn dropped_total(&self) -> u64 {
        self.dropped_total.load(Ordering::Relaxed)
    }

    pub fn store_errors_total(&self) -> u64 {
        self.store_errors_total.load(Ordering::Relaxed)
    }

    pub async fn flush(&self) -> Result<(), StoreError> {
        let (reply, rx) = oneshot::channel();
        self.ctrl_tx
            .send(LogControlCmd::Flush { reply })
            .await
            .map_err(|_| StoreError::Closed)?;
        rx.await.map_err(|_| StoreError::Closed)?
    }

    pub async fn prune_older_than(&self, cutoff_ms: i64) -> Result<PruneReport, StoreError> {
        let (reply, rx) = oneshot::channel();
        self.ctrl_tx
            .send(LogControlCmd::Prune {
                cutoff_ms,
                max_batches: None,
                reply,
            })
            .await
            .map_err(|_| StoreError::Closed)?;
        rx.await.map_err(|_| StoreError::Closed)?
    }

    pub async fn prune_older_than_bounded(
        &self,
        cutoff_ms: i64,
        max_batches: usize,
    ) -> Result<PruneReport, StoreError> {
        let (reply, rx) = oneshot::channel();
        self.ctrl_tx
            .send(LogControlCmd::Prune {
                cutoff_ms,
                max_batches: Some(max_batches),
                reply,
            })
            .await
            .map_err(|_| StoreError::Closed)?;
        rx.await.map_err(|_| StoreError::Closed)?
    }

    pub async fn prune_usage_older_than(&self, cutoff_ms: i64) -> Result<PruneReport, StoreError> {
        let (reply, rx) = oneshot::channel();
        self.ctrl_tx
            .send(LogControlCmd::PruneUsage {
                cutoff_bucket_ms: hour_bucket_ms(cutoff_ms),
                max_batches: None,
                reply,
            })
            .await
            .map_err(|_| StoreError::Closed)?;
        rx.await.map_err(|_| StoreError::Closed)?
    }

    pub async fn prune_usage_older_than_bounded(
        &self,
        cutoff_ms: i64,
        max_batches: usize,
    ) -> Result<PruneReport, StoreError> {
        let (reply, rx) = oneshot::channel();
        self.ctrl_tx
            .send(LogControlCmd::PruneUsage {
                cutoff_bucket_ms: hour_bucket_ms(cutoff_ms),
                max_batches: Some(max_batches),
                reply,
            })
            .await
            .map_err(|_| StoreError::Closed)?;
        rx.await.map_err(|_| StoreError::Closed)?
    }

    pub(crate) async fn request_shutdown(&self) {
        let _ = self.ctrl_tx.send(LogControlCmd::Shutdown).await;
    }
}

impl LogsReadPool {
    /// Opens the read-only WAL query pool for `gateway-logs.db`.
    /// Must be called only after `open_and_migrate_logs_db` has succeeded.
    pub fn open(db_path: &Path) -> Result<Self, StoreError> {
        let initial = open_readonly_logs_conn(db_path)?;
        Ok(Self {
            db_path: db_path.to_path_buf(),
            max_conns: LOG_READ_POOL_SIZE,
            permits: Arc::new(Semaphore::new(LOG_READ_POOL_SIZE)),
            conns: Arc::new(Mutex::new(vec![initial])),
            closed: Arc::new(AtomicBool::new(false)),
        })
    }

    async fn with_conn<F, R>(&self, f: F) -> Result<R, StoreError>
    where
        F: FnOnce(&Connection) -> Result<R, StoreError> + Send + 'static,
        R: Send + 'static,
    {
        if self.closed.load(Ordering::Acquire) {
            return Err(StoreError::Closed);
        }
        let permit = Arc::clone(&self.permits)
            .acquire_owned()
            .await
            .map_err(|_| StoreError::Closed)?;
        if self.closed.load(Ordering::Acquire) {
            return Err(StoreError::Closed);
        }

        let db_path = self.db_path.clone();
        let conns = Arc::clone(&self.conns);
        let closed = Arc::clone(&self.closed);

        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            let conn = {
                let mut guard = conns.lock().unwrap_or_else(|e| e.into_inner());
                guard.pop()
            };
            let conn = match conn {
                Some(c) => c,
                None => open_readonly_logs_conn(&db_path)?,
            };

            let result = f(&conn);

            if closed.load(Ordering::Acquire) {
                let _ = conn.close();
            } else {
                let mut guard = conns.lock().unwrap_or_else(|e| e.into_inner());
                if closed.load(Ordering::Acquire) {
                    drop(guard);
                    let _ = conn.close();
                } else {
                    guard.push(conn);
                }
            }
            result
        })
        .await
        .map_err(|_| StoreError::Closed)?
    }

    pub async fn query_requests(
        &self,
        filter: RequestLogFilter,
    ) -> Result<RequestLogPage, StoreError> {
        self.with_conn(move |conn| query_requests_sync(conn, &filter))
            .await
    }

    pub async fn query_usage(&self, filter: UsageFilter) -> Result<UsageSummary, StoreError> {
        self.with_conn(move |conn| query_usage_sync(conn, &filter))
            .await
    }

    /// Closes all pooled read-only connections and waits for any active queries to finish.
    /// Must be called before `LogWriter` runs `PRAGMA wal_checkpoint(TRUNCATE)`.
    pub async fn close_all(&self) {
        self.closed.store(true, Ordering::Release);
        let _all = self.permits.acquire_many(self.max_conns as u32).await.ok();
        let drained = {
            let mut guard = self.conns.lock().unwrap_or_else(|e| e.into_inner());
            std::mem::take(&mut *guard)
        };
        for conn in drained {
            let _ = conn.close();
        }
        self.permits.close();
    }
}

fn row_to_request_log(row: &rusqlite::Row<'_>) -> rusqlite::Result<RequestLogRecord> {
    let streaming_int: i64 = row.get(14)?;
    let status_int: i64 = row.get(15)?;
    let bytes_in_int: i64 = row.get(22)?;
    let bytes_out_int: i64 = row.get(23)?;
    Ok(RequestLogRecord {
        id: row.get(0)?,
        request_id: row.get(1)?,
        cluster_id: row.get(2)?,
        started_at_ms: row.get(3)?,
        ended_at_ms: row.get(4)?,
        duration_ms: row.get(5)?,
        ttft_ms: row.get(6)?,
        key_id: row.get(7)?,
        key_name_snapshot: row.get(8)?,
        endpoint: row.get(9)?,
        protocol: row.get(10)?,
        requested_model: row.get(11)?,
        served_model: row.get(12)?,
        chaldea_group: row.get(13)?,
        streaming: streaming_int != 0,
        status: u16::try_from(status_int.clamp(0, i64::from(u16::MAX))).unwrap_or(0),
        error_code: row.get(16)?,
        prompt_tokens: row.get(17)?,
        completion_tokens: row.get(18)?,
        total_tokens: row.get(19)?,
        cached_tokens: row.get(20)?,
        reasoning_tokens: row.get(21)?,
        bytes_in: u64::try_from(bytes_in_int.max(0)).unwrap_or(0),
        bytes_out: u64::try_from(bytes_out_int.max(0)).unwrap_or(0),
        media_kind: row.get(24)?,
        media_meta_json: row.get(25)?,
    })
}

fn query_requests_sync(
    conn: &Connection,
    filter: &RequestLogFilter,
) -> Result<RequestLogPage, StoreError> {
    let limit = filter.limit.clamp(1, MAX_REQUEST_LIMIT);
    let mut sql = String::from(
        "SELECT id, request_id, cluster_id, started_at_ms, ended_at_ms, duration_ms, ttft_ms,
                key_id, key_name_snapshot, endpoint, protocol, requested_model, served_model,
                chaldea_group, streaming, status, error_code,
                prompt_tokens, completion_tokens, total_tokens, cached_tokens, reasoning_tokens,
                bytes_in, bytes_out, media_kind, media_meta_json
         FROM request_logs
         WHERE 1 = 1",
    );
    let mut values: Vec<SqlValue> = Vec::new();

    if let Some(ref key_id) = filter.key_id {
        values.push(SqlValue::Text(key_id.clone()));
        sql.push_str(&format!(" AND key_id = ?{}", values.len()));
    }
    if let Some(ref model) = filter.model {
        values.push(SqlValue::Text(model.clone()));
        let idx = values.len();
        if model == "_unknown" {
            sql.push_str(&format!(
                " AND (COALESCE(NULLIF(served_model, ''), NULLIF(requested_model, ''), '_unknown') = ?{idx} OR (NULLIF(served_model, '') IS NULL AND (status >= 400 OR error_code IS NOT NULL)))"
            ));
        } else {
            sql.push_str(&format!(
                " AND COALESCE(NULLIF(served_model, ''), NULLIF(requested_model, ''), '_unknown') = ?{idx}"
            ));
        }
    }
    if let Some(status) = filter.status {
        values.push(SqlValue::Integer(i64::from(status)));
        sql.push_str(&format!(" AND status = ?{}", values.len()));
    }
    if filter.errors_only {
        sql.push_str(
            " AND (CASE WHEN status >= 400 OR error_code IS NOT NULL THEN 1 ELSE 0 END) = 1",
        );
    }
    if let Some(ref protocol) = filter.protocol {
        values.push(SqlValue::Text(protocol.clone()));
        sql.push_str(&format!(" AND protocol = ?{}", values.len()));
    }
    if let Some(ref endpoint) = filter.endpoint {
        values.push(SqlValue::Text(endpoint.clone()));
        sql.push_str(&format!(" AND endpoint = ?{}", values.len()));
    }
    if let Some(from_ms) = filter.from_ms {
        values.push(SqlValue::Integer(from_ms));
        sql.push_str(&format!(" AND started_at_ms >= ?{}", values.len()));
    }
    if let Some(to_ms) = filter.to_ms {
        values.push(SqlValue::Integer(to_ms));
        sql.push_str(&format!(" AND started_at_ms <= ?{}", values.len()));
    }
    if let Some(cursor) = filter.cursor {
        values.push(SqlValue::Integer(cursor.started_at_ms));
        let ts_idx = values.len();
        values.push(SqlValue::Integer(cursor.id));
        let id_idx = values.len();
        sql.push_str(&format!(
            " AND (started_at_ms < ?{ts_idx} OR (started_at_ms = ?{ts_idx} AND id < ?{id_idx}))"
        ));
    }

    values.push(SqlValue::Integer((limit + 1) as i64));
    sql.push_str(&format!(
        " ORDER BY started_at_ms DESC, id DESC LIMIT ?{}",
        values.len()
    ));

    let mut stmt = conn.prepare(&sql)?;
    let rows = stmt.query_map(params_from_iter(values.iter()), row_to_request_log)?;
    let mut items = Vec::with_capacity(limit + 1);
    for row in rows {
        items.push(row?);
    }

    let next_cursor = if items.len() > limit {
        items.truncate(limit);
        items.last().map(|last| RequestCursor {
            started_at_ms: last.started_at_ms,
            id: last.id,
        })
    } else {
        None
    };

    Ok(RequestLogPage { items, next_cursor })
}

fn build_usage_where(
    filter: &UsageFilter,
    first_bucket: i64,
    last_bucket: i64,
) -> (String, Vec<SqlValue>) {
    let mut clause = String::from("WHERE hour_bucket_ms >= ?1 AND hour_bucket_ms <= ?2");
    let mut values = vec![
        SqlValue::Integer(first_bucket),
        SqlValue::Integer(last_bucket),
    ];

    if let Some(ref key_id) = filter.key_id {
        values.push(SqlValue::Text(key_id.clone()));
        clause.push_str(&format!(" AND key_id = ?{}", values.len()));
    }
    if let Some(ref model) = filter.model {
        values.push(SqlValue::Text(model.clone()));
        clause.push_str(&format!(" AND model = ?{}", values.len()));
    }
    if let Some(ref cluster_id) = filter.cluster_id {
        values.push(SqlValue::Text(cluster_id.clone()));
        clause.push_str(&format!(" AND cluster_id = ?{}", values.len()));
    }

    (clause, values)
}

fn query_usage_sync(conn: &Connection, filter: &UsageFilter) -> Result<UsageSummary, StoreError> {
    let Some((first_bucket, last_bucket, effective_from_ms, effective_to_ms)) =
        usage_bucket_bounds(filter.from_ms, filter.to_ms)
    else {
        return Ok(UsageSummary::default());
    };
    let (where_clause, values) = build_usage_where(filter, first_bucket, last_bucket);

    let totals_sql = format!(
        "SELECT
            COALESCE(SUM(requests), 0),
            COALESCE(SUM(errors), 0),
            COALESCE(SUM(prompt_tokens), 0),
            COALESCE(SUM(completion_tokens), 0),
            COALESCE(SUM(cached_tokens), 0),
            COALESCE(SUM(reasoning_tokens), 0),
            COALESCE(SUM(total_tokens), 0),
            COALESCE(SUM(bytes_in), 0),
            COALESCE(SUM(bytes_out), 0),
            COALESCE(SUM(ttft_sum_ms), 0),
            COALESCE(SUM(ttft_count), 0),
            COALESCE(SUM(duration_sum_ms), 0)
         FROM usage_hourly
         {where_clause}"
    );
    let totals = conn.query_row(&totals_sql, params_from_iter(values.iter()), |r| {
        Ok(UsageTotals {
            requests: r.get(0)?,
            errors: r.get(1)?,
            prompt_tokens: r.get(2)?,
            completion_tokens: r.get(3)?,
            cached_tokens: r.get(4)?,
            reasoning_tokens: r.get(5)?,
            total_tokens: r.get(6)?,
            bytes_in: r.get(7)?,
            bytes_out: r.get(8)?,
            ttft_sum_ms: r.get(9)?,
            ttft_count: r.get(10)?,
            duration_sum_ms: r.get(11)?,
        })
    })?;

    let buckets_sql = format!(
        "SELECT
            hour_bucket_ms,
            SUM(requests),
            SUM(errors),
            SUM(prompt_tokens),
            SUM(completion_tokens),
            SUM(cached_tokens),
            SUM(reasoning_tokens),
            SUM(total_tokens),
            SUM(bytes_in),
            SUM(bytes_out),
            SUM(ttft_sum_ms),
            SUM(ttft_count),
            SUM(duration_sum_ms)
         FROM usage_hourly
         {where_clause}
         GROUP BY hour_bucket_ms
         ORDER BY hour_bucket_ms ASC"
    );
    let mut bucket_stmt = conn.prepare(&buckets_sql)?;
    let bucket_rows = bucket_stmt.query_map(params_from_iter(values.iter()), |r| {
        Ok(UsageBucket {
            hour_bucket_ms: r.get(0)?,
            requests: r.get(1)?,
            errors: r.get(2)?,
            prompt_tokens: r.get(3)?,
            completion_tokens: r.get(4)?,
            cached_tokens: r.get(5)?,
            reasoning_tokens: r.get(6)?,
            total_tokens: r.get(7)?,
            bytes_in: r.get(8)?,
            bytes_out: r.get(9)?,
            ttft_sum_ms: r.get(10)?,
            ttft_count: r.get(11)?,
            duration_sum_ms: r.get(12)?,
        })
    })?;
    let mut buckets = Vec::new();
    for row in bucket_rows {
        buckets.push(row?);
    }

    let models_sql = format!(
        "SELECT
            model,
            SUM(requests) AS reqs,
            SUM(errors),
            SUM(total_tokens) AS toks,
            SUM(cached_tokens),
            SUM(bytes_out),
            SUM(duration_sum_ms)
         FROM usage_hourly
         {where_clause}
         GROUP BY model
         ORDER BY reqs DESC, toks DESC, model ASC
         LIMIT {TOP_BREAKDOWN_LIMIT}"
    );
    let mut model_stmt = conn.prepare(&models_sql)?;
    let model_rows = model_stmt.query_map(params_from_iter(values.iter()), |r| {
        Ok(UsageByModel {
            model: r.get(0)?,
            requests: r.get(1)?,
            errors: r.get(2)?,
            total_tokens: r.get(3)?,
            cached_tokens: r.get(4)?,
            bytes_out: r.get(5)?,
            duration_sum_ms: r.get(6)?,
        })
    })?;
    let mut top_models = Vec::new();
    for row in model_rows {
        top_models.push(row?);
    }

    let keys_sql = format!(
        "SELECT
            key_id,
            SUM(requests) AS reqs,
            SUM(errors),
            SUM(total_tokens) AS toks,
            SUM(cached_tokens),
            SUM(bytes_out),
            SUM(duration_sum_ms)
         FROM usage_hourly
         {where_clause}
         GROUP BY key_id
         ORDER BY reqs DESC, toks DESC, key_id ASC
         LIMIT {TOP_BREAKDOWN_LIMIT}"
    );
    let mut key_stmt = conn.prepare(&keys_sql)?;
    let key_rows = key_stmt.query_map(params_from_iter(values.iter()), |r| {
        Ok(UsageByKey {
            key_id: r.get(0)?,
            requests: r.get(1)?,
            errors: r.get(2)?,
            total_tokens: r.get(3)?,
            cached_tokens: r.get(4)?,
            bytes_out: r.get(5)?,
            duration_sum_ms: r.get(6)?,
        })
    })?;
    let mut top_keys = Vec::new();
    for row in key_rows {
        top_keys.push(row?);
    }

    Ok(UsageSummary {
        effective_from_ms,
        effective_to_ms,
        totals,
        buckets,
        top_models,
        top_keys,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::keys::{CreateKeyInput, spawn_admin_writer};
    use crate::store::migrations::GATEWAY_LOGS_DB_FILENAME;
    use std::fs;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};

    struct TempDir(PathBuf);

    impl TempDir {
        fn new(prefix: &str) -> Self {
            static COUNTER: AtomicU64 = AtomicU64::new(0);
            let n = COUNTER.fetch_add(1, Ordering::Relaxed);
            let path = std::env::temp_dir().join(format!(
                "chaldea-gw-logs-{prefix}-{}-{n}",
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

    fn sample_event(
        request_id: &str,
        key_id: &str,
        started_at_ms: i64,
        status: u16,
        error_code: Option<&str>,
    ) -> RequestLogEvent {
        RequestLogEvent {
            request_id: request_id.to_string(),
            cluster_id: "default".to_string(),
            started_at_ms,
            ended_at_ms: started_at_ms + 120,
            duration_ms: 120,
            ttft_ms: Some(25),
            key_id: key_id.to_string(),
            key_name_snapshot: Some("test-key".to_string()),
            endpoint: "/v1/chat/completions".to_string(),
            protocol: "openai".to_string(),
            requested_model: Some("qwen3-32b".to_string()),
            served_model: Some("qwen3-32b".to_string()),
            chaldea_group: Some("chat".to_string()),
            streaming: true,
            status,
            error_code: error_code.map(str::to_string),
            prompt_tokens: Some(100),
            completion_tokens: Some(50),
            total_tokens: Some(150),
            cached_tokens: Some(40),
            reasoning_tokens: Some(10),
            bytes_in: 512,
            bytes_out: 1024,
            media_kind: None,
            media_meta_json: None,
        }
    }

    #[tokio::test]
    async fn batched_logs_dedup_rollups_grpc_errors_pagination_and_pruning() {
        let dir = TempDir::new("rollups");
        let (admin, admin_thread) = spawn_admin_writer(dir.path()).unwrap();
        let created = admin
            .create_key(CreateKeyInput {
                name: "logs-test".to_string(),
                notes: None,
            })
            .await
            .unwrap();
        let key_id = created.key.id.clone();

        let (logs, log_thread) = spawn_log_writer(
            dir.path(),
            admin.sender(),
            LogWriterConfig {
                retention_days: 30,
                usage_retention_days: 365,
                last_used_flush_interval: Duration::from_secs(60),
                prune_interval: Duration::from_secs(3600),
            },
        )
        .expect("spawn log writer");
        let pool =
            LogsReadPool::open(&dir.path().join(GATEWAY_LOGS_DB_FILENAME)).expect("open read pool");

        let h1 = 1_700_000_000_000i64 - (1_700_000_000_000i64 % HOUR_MS);
        let h2 = h1 + HOUR_MS;

        // 1) Normal success event in hour 1 (older timestamp sent AFTER newer timestamp to test MAX).
        assert!(logs.record(sample_event("req_h2_newer", &key_id, h2 + 5_000, 200, None)));
        assert!(logs.record(sample_event("req_h1_older", &key_id, h1 + 1_000, 200, None)));

        // 2) Exact duplicate request_id MUST NOT double-count usage_hourly.
        assert!(logs.record(sample_event("req_h1_older", &key_id, h1 + 1_000, 200, None)));

        // 3) gRPC HTTP 200 OK with error_code MUST increment `errors` in usage_hourly.
        let mut grpc_err = sample_event(
            "req_grpc_err",
            &key_id,
            h1 + 2_000,
            200,
            Some("UNAVAILABLE"),
        );
        grpc_err.protocol = "continuations".to_string();
        grpc_err.endpoint = "/flare.continuations.v1.ContinuationService/Session".to_string();
        grpc_err.served_model = None;
        grpc_err.requested_model = None;
        assert!(logs.record(grpc_err));

        // 4) HTTP 500 error in hour 2.
        assert!(logs.record(sample_event("req_http_500", &key_id, h2 + 1_000, 500, None)));

        logs.flush().await.expect("flush queued logs");

        // Verify cursor pagination across all 4 unique rows (duplicate ignored).
        let page1 = pool
            .query_requests(RequestLogFilter {
                limit: 2,
                ..Default::default()
            })
            .await
            .expect("page 1");
        assert_eq!(page1.items.len(), 2);
        assert_eq!(page1.items[0].request_id, "req_h2_newer");
        assert_eq!(page1.items[1].request_id, "req_http_500");
        assert!(page1.next_cursor.is_some());

        let page2 = pool
            .query_requests(RequestLogFilter {
                cursor: page1.next_cursor,
                limit: 2,
                ..Default::default()
            })
            .await
            .expect("page 2");
        assert_eq!(page2.items.len(), 2);
        assert_eq!(page2.items[0].request_id, "req_grpc_err");
        assert_eq!(page2.items[1].request_id, "req_h1_older");
        assert!(page2.next_cursor.is_none());

        // Verify errors_only filter returns BOTH HTTP 500 and gRPC 200+error_code.
        let errs = pool
            .query_requests(RequestLogFilter {
                errors_only: true,
                ..Default::default()
            })
            .await
            .expect("errors filter");
        assert_eq!(errs.items.len(), 2);

        // Verify usage_hourly totals: 4 unique requests (NO double-count!), 2 errors,
        // 4 * 150 = 600 total_tokens, and `_unknown` sentinel model for the null-model gRPC row.
        let usage = pool
            .query_usage(UsageFilter {
                from_ms: h1,
                to_ms: h2 + HOUR_MS - 1,
                key_id: Some(key_id.clone()),
                model: None,
                cluster_id: None,
            })
            .await
            .expect("usage summary");
        assert_eq!(usage.totals.requests, 4);
        assert_eq!(usage.totals.errors, 2);
        assert_eq!(usage.totals.total_tokens, 600);
        assert_eq!(usage.totals.cached_tokens, 160);
        assert_eq!(usage.buckets.len(), 2);
        assert!(usage.top_models.iter().any(|m| m.model == "_unknown"));
        assert!(usage.top_models.iter().any(|m| m.model == "qwen3-32b"));

        // Inverted range within the same hour (e.g. 10:45..10:15) short-circuits cleanly.
        let inverted = pool
            .query_usage(UsageFilter {
                from_ms: h1 + 45 * 60_000,
                to_ms: h1 + 15 * 60_000,
                key_id: Some(key_id.clone()),
                model: None,
                cluster_id: None,
            })
            .await
            .expect("inverted range returns empty usage summary");
        assert_eq!(inverted, UsageSummary::default());

        // Prune rows older than h2 -> deletes the 2 hour-1 rows, keeps the 2 hour-2 rows.
        let prune = logs.prune_older_than(h2).await.expect("prune old logs");
        assert_eq!(prune.deleted_rows, 2);
        assert!(prune.complete);
        let after_prune = pool
            .query_requests(RequestLogFilter::default())
            .await
            .unwrap();
        assert_eq!(after_prune.items.len(), 2);

        // Shutdown cleanly: verify out-of-order last_used preserved h2 + 5_000 via MAX.
        pool.close_all().await;
        drop(logs);
        log_thread.join().unwrap().unwrap();
        let key_after = admin.get_key(&key_id).await.unwrap().unwrap();
        assert_eq!(key_after.last_used_at_ms, Some(h2 + 5_000));
        drop(admin);
        admin_thread.join().unwrap().unwrap();
    }

    #[test]
    fn bounded_mpsc_4096_overflow_increments_dropped_total() {
        let (tx, _rx) = mpsc::channel::<RequestLogEvent>(LOG_CHANNEL_CAPACITY);
        let handle = LogHandle::from_parts_for_channel(tx);
        for i in 0..(LOG_CHANNEL_CAPACITY + 25) {
            let ok = handle.record(sample_event(&format!("req_{i}"), "k1", 1000, 200, None));
            if i < LOG_CHANNEL_CAPACITY {
                assert!(ok);
            } else {
                assert!(!ok);
            }
        }
        assert_eq!(handle.dropped_total(), 25);
    }

    #[test]
    fn try_flush_last_used_remerges_when_admin_channel_is_full() {
        let (tx, _rx) = std_mpsc::sync_channel::<AdminCmd>(1);
        // Fill the 1-slot channel so subsequent try_send returns Full.
        tx.try_send(AdminCmd::FlushLastUsed { batch: vec![] })
            .unwrap();

        let mut pending = HashMap::new();
        pending.insert("k1".to_string(), 5_000);
        pending.insert("k2".to_string(), 9_000);

        try_flush_last_used(&tx, &mut pending);
        assert_eq!(pending.get("k1"), Some(&5_000));
        assert_eq!(pending.get("k2"), Some(&9_000));

        // Merge with an older and a newer timestamp; MAX must be preserved.
        merge_last_used(
            &mut pending,
            vec![("k1".to_string(), 3_000), ("k2".to_string(), 12_000)],
        );
        assert_eq!(pending.get("k1"), Some(&5_000));
        assert_eq!(pending.get("k2"), Some(&12_000));
    }

    #[tokio::test]
    async fn multi_batch_prune_drains_over_single_batch_limit_and_startup_prune_runs() {
        let dir = TempDir::new("multi-batch-prune");
        let (admin, admin_thread) = spawn_admin_writer(dir.path()).unwrap();
        let created = admin
            .create_key(CreateKeyInput {
                name: "prune-key".to_string(),
                notes: None,
            })
            .await
            .unwrap();
        let key_id = created.key.id.clone();

        // Seed > PRUNE_BATCH_LIMIT expired rows plus fresh rows directly via commit_event_batch.
        let now = now_unix_ms();
        let expired_ts = now - 40 * 86_400_000;
        let fresh_ts = now - 60_000;
        let expired_count = PRUNE_BATCH_LIMIT + 1_250;
        let fresh_count = 7usize;

        {
            let mut conn = open_and_migrate_logs_db(dir.path()).unwrap();
            let mut pending = HashMap::new();
            let mut batch = Vec::with_capacity(500);
            for i in 0..expired_count {
                batch.push(sample_event(
                    &format!("req_old_{i}"),
                    &key_id,
                    expired_ts + (i as i64),
                    200,
                    None,
                ));
                if batch.len() == 500 {
                    commit_event_batch(&mut conn, &batch, &mut pending).unwrap();
                    batch.clear();
                }
            }
            if !batch.is_empty() {
                commit_event_batch(&mut conn, &batch, &mut pending).unwrap();
                batch.clear();
            }
            for i in 0..fresh_count {
                batch.push(sample_event(
                    &format!("req_new_{i}"),
                    &key_id,
                    fresh_ts + (i as i64),
                    200,
                    None,
                ));
            }
            commit_event_batch(&mut conn, &batch, &mut pending).unwrap();
        }

        // 1) Explicit prune_older_than drains all 6,250 expired rows in a single multi-batch cycle.
        let (logs, log_thread) = spawn_log_writer(
            dir.path(),
            admin.sender(),
            LogWriterConfig {
                retention_days: 30,
                usage_retention_days: 365,
                last_used_flush_interval: Duration::from_secs(60),
                prune_interval: Duration::from_secs(3600),
            },
        )
        .unwrap();
        let pool = LogsReadPool::open(&dir.path().join(GATEWAY_LOGS_DB_FILENAME)).unwrap();

        let report = logs
            .prune_older_than(now - 30 * 86_400_000)
            .await
            .expect("multi-batch prune");
        assert_eq!(report.deleted_rows, expired_count);
        assert!(report.complete);

        let remaining = pool
            .query_requests(RequestLogFilter {
                limit: 50,
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(remaining.items.len(), fresh_count);

        pool.close_all().await;
        logs.request_shutdown().await;
        drop(logs);
        log_thread.join().unwrap().unwrap();

        // 2) Startup prune check: seed expired rows and reopen with short prune_interval so
        //    startup prune runs automatically without explicit prune_older_than.
        {
            let mut conn = open_and_migrate_logs_db(dir.path()).unwrap();
            let mut pending = HashMap::new();
            let expired_batch: Vec<_> = (0..15)
                .map(|i| {
                    sample_event(
                        &format!("req_startup_old_{i}"),
                        &key_id,
                        expired_ts + i,
                        200,
                        None,
                    )
                })
                .collect();
            commit_event_batch(&mut conn, &expired_batch, &mut pending).unwrap();
        }

        let (logs2, log_thread2) = spawn_log_writer(
            dir.path(),
            admin.sender(),
            LogWriterConfig {
                retention_days: 30,
                usage_retention_days: 365,
                last_used_flush_interval: Duration::from_secs(60),
                prune_interval: Duration::from_millis(60),
            },
        )
        .unwrap();
        let pool2 = LogsReadPool::open(&dir.path().join(GATEWAY_LOGS_DB_FILENAME)).unwrap();

        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        loop {
            let page = pool2
                .query_requests(RequestLogFilter {
                    limit: 50,
                    ..Default::default()
                })
                .await
                .unwrap();
            if page.items.len() == fresh_count {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "startup prune did not clean expired rows in time (remaining={})",
                page.items.len()
            );
            tokio::time::sleep(Duration::from_millis(25)).await;
        }

        pool2.close_all().await;
        logs2.request_shutdown().await;
        drop(logs2);
        log_thread2.join().unwrap().unwrap();
        admin.request_shutdown().await;
        drop(admin);
        admin_thread.join().unwrap().unwrap();
    }

    #[tokio::test]
    async fn oversized_requested_and_served_models_are_clamped_before_db_insertion() {
        let dir = TempDir::new("clamp-model");
        let (admin, admin_thread) = spawn_admin_writer(dir.path()).unwrap();
        let created = admin
            .create_key(CreateKeyInput {
                name: "clamp-key".to_string(),
                notes: None,
            })
            .await
            .unwrap();
        let key_id = created.key.id.clone();

        let (logs, log_thread) = spawn_log_writer(
            dir.path(),
            admin.sender(),
            LogWriterConfig {
                retention_days: 30,
                usage_retention_days: 365,
                last_used_flush_interval: Duration::from_secs(60),
                prune_interval: Duration::from_secs(3600),
            },
        )
        .unwrap();
        let pool = LogsReadPool::open(&dir.path().join(GATEWAY_LOGS_DB_FILENAME)).unwrap();

        let ts = 1_700_000_000_000i64;
        // Multi-byte UTF-8 and oversized ASCII model names (> MAX_LOGGED_MODEL_CHARS).
        let huge_req_model = "🚀".repeat(500);
        let huge_served_model = "é".repeat(400);
        let mut ev1 = sample_event("req_clamp_utf8", &key_id, ts + 10, 200, None);
        ev1.requested_model = Some(huge_req_model);
        ev1.served_model = Some(huge_served_model);
        assert!(logs.record(ev1));

        let mut ev2 = sample_event(
            "req_clamp_req_only",
            &key_id,
            ts + 20,
            400,
            Some("http_400"),
        );
        ev2.requested_model = Some("a".repeat(8192));
        ev2.served_model = None;
        assert!(logs.record(ev2));

        let mut ev3 = sample_event("req_clamp_ok_req_only", &key_id, ts + 30, 200, None);
        ev3.requested_model = Some("b".repeat(8192));
        ev3.served_model = None;
        assert!(logs.record(ev3));

        logs.flush().await.unwrap();

        let page = pool
            .query_requests(RequestLogFilter::default())
            .await
            .unwrap();
        assert_eq!(page.items.len(), 3);

        let r1 = page
            .items
            .iter()
            .find(|r| r.request_id == "req_clamp_utf8")
            .unwrap();
        assert_eq!(
            r1.requested_model.as_deref().map(|s| s.chars().count()),
            Some(MAX_LOGGED_MODEL_CHARS)
        );
        assert_eq!(
            r1.served_model.as_deref().map(|s| s.chars().count()),
            Some(MAX_LOGGED_MODEL_CHARS)
        );
        assert_eq!(
            r1.served_model.as_deref(),
            Some("é".repeat(MAX_LOGGED_MODEL_CHARS).as_str())
        );

        let r2 = page
            .items
            .iter()
            .find(|r| r.request_id == "req_clamp_req_only")
            .unwrap();
        assert_eq!(
            r2.requested_model.as_deref().map(|s| s.chars().count()),
            Some(MAX_LOGGED_MODEL_CHARS)
        );
        assert_eq!(r2.served_model, None);

        let usage = pool
            .query_usage(UsageFilter {
                from_ms: ts - HOUR_MS,
                to_ms: ts + HOUR_MS,
                key_id: Some(key_id),
                model: None,
                cluster_id: None,
            })
            .await
            .unwrap();
        // Served model (ev1), clamped successful requested_model (ev3), and `_unknown` for the
        // unrouted 400 error (ev2).
        assert_eq!(usage.top_models.len(), 3);
        assert!(
            usage
                .top_models
                .iter()
                .any(|m| m.model == "é".repeat(MAX_LOGGED_MODEL_CHARS))
        );
        assert!(
            usage
                .top_models
                .iter()
                .any(|m| m.model == "b".repeat(MAX_LOGGED_MODEL_CHARS))
        );
        assert!(usage.top_models.iter().any(|m| m.model == "_unknown"));

        pool.close_all().await;
        logs.request_shutdown().await;
        drop(logs);
        log_thread.join().unwrap().unwrap();
        admin.request_shutdown().await;
        drop(admin);
        admin_thread.join().unwrap().unwrap();
    }

    #[test]
    fn explain_query_plan_uses_dedicated_v2_indexes_for_selective_filters() {
        let dir = TempDir::new("eqp-indexes");
        let mut conn = open_and_migrate_logs_db(dir.path()).unwrap();
        let mut pending = HashMap::new();

        // Seed enough rows across models/protocols/endpoints/errors so SQLite's planner
        // prefers index seeks over full table scans.
        let mut batch = Vec::new();
        for i in 0..200 {
            let mut ev = sample_event(
                &format!("req_eqp_{i}"),
                "k1",
                1_700_000_000_000 + i * 1000,
                if i % 10 == 0 { 500 } else { 200 },
                if i % 10 == 0 { Some("http_500") } else { None },
            );
            ev.protocol = if i % 3 == 0 {
                "anthropic".to_string()
            } else {
                "openai".to_string()
            };
            ev.endpoint = if i % 4 == 0 {
                "/v1/messages".to_string()
            } else {
                "/v1/chat/completions".to_string()
            };
            ev.served_model = Some(format!("model-{}", i % 5));
            batch.push(ev);
        }
        commit_event_batch(&mut conn, &batch, &mut pending).unwrap();
        conn.execute_batch("ANALYZE;").unwrap();

        let explain = |where_sql: &str| -> String {
            let sql = format!(
                "EXPLAIN QUERY PLAN SELECT id FROM request_logs WHERE 1 = 1 {where_sql} ORDER BY started_at_ms DESC, id DESC LIMIT 51"
            );
            let mut stmt = conn.prepare(&sql).unwrap();
            let details: Vec<String> = stmt
                .query_map([], |r| r.get::<_, String>(3))
                .unwrap()
                .map(|r| r.unwrap())
                .collect();
            details.join(" | ")
        };

        let model_plan = explain(
            "AND COALESCE(NULLIF(served_model, ''), NULLIF(requested_model, ''), '_unknown') = 'model-1'",
        );
        assert!(
            model_plan.contains("idx_request_logs_canonical_model"),
            "expected canonical model index, got: {model_plan}"
        );

        let error_plan = explain(
            "AND (CASE WHEN status >= 400 OR error_code IS NOT NULL THEN 1 ELSE 0 END) = 1",
        );
        assert!(
            error_plan.contains("idx_request_logs_is_error"),
            "expected is_error index, got: {error_plan}"
        );

        let proto_plan = explain("AND protocol = 'anthropic'");
        assert!(
            proto_plan.contains("idx_request_logs_protocol"),
            "expected protocol index, got: {proto_plan}"
        );

        let ep_plan = explain("AND endpoint = '/v1/messages'");
        assert!(
            ep_plan.contains("idx_request_logs_endpoint"),
            "expected endpoint index, got: {ep_plan}"
        );
    }

    #[tokio::test]
    async fn usage_range_bounds_align_exact_hour_boundaries_and_same_hour_windows() {
        let dir = TempDir::new("usage-bounds");
        let (admin, admin_thread) = spawn_admin_writer(dir.path()).unwrap();
        let created = admin
            .create_key(CreateKeyInput {
                name: "bounds-key".to_string(),
                notes: None,
            })
            .await
            .unwrap();
        let key_id = created.key.id.clone();

        let (logs, log_thread) = spawn_log_writer(
            dir.path(),
            admin.sender(),
            LogWriterConfig {
                retention_days: 30,
                usage_retention_days: 365,
                last_used_flush_interval: Duration::from_secs(60),
                prune_interval: Duration::from_secs(3600),
            },
        )
        .unwrap();
        let pool = LogsReadPool::open(&dir.path().join(GATEWAY_LOGS_DB_FILENAME)).unwrap();

        let h1 = 1_700_000_000_000i64 - (1_700_000_000_000i64 % HOUR_MS);
        let h2 = h1 + HOUR_MS;
        let h3 = h2 + HOUR_MS;

        assert!(logs.record(sample_event("req_b_h1", &key_id, h1 + 10_000, 200, None)));
        assert!(logs.record(sample_event("req_b_h2", &key_id, h2 + 10_000, 200, None)));
        assert!(logs.record(sample_event("req_b_h3", &key_id, h3 + 10_000, 200, None)));
        logs.flush().await.unwrap();

        // 1. Exact hour boundary [h1, h2] must include ONLY bucket h1 (NOT h2!).
        let exact = pool
            .query_usage(UsageFilter {
                from_ms: h1,
                to_ms: h2,
                key_id: Some(key_id.clone()),
                model: None,
                cluster_id: None,
            })
            .await
            .unwrap();
        assert_eq!(exact.effective_from_ms, h1);
        assert_eq!(exact.effective_to_ms, h2);
        assert_eq!(exact.totals.requests, 1);
        assert_eq!(exact.buckets.len(), 1);
        assert_eq!(exact.buckets[0].hour_bucket_ms, h1);

        // 2. Same-hour sub-range [h1 + 15m, h1 + 45m] aligns cleanly to [h1, h2).
        let same_hour = pool
            .query_usage(UsageFilter {
                from_ms: h1 + 15 * 60_000,
                to_ms: h1 + 45 * 60_000,
                key_id: Some(key_id.clone()),
                model: None,
                cluster_id: None,
            })
            .await
            .unwrap();
        assert_eq!(same_hour.effective_from_ms, h1);
        assert_eq!(same_hour.effective_to_ms, h2);
        assert_eq!(same_hour.totals.requests, 1);

        // 3. Cross-hour range [h1 + 45m, h2 + 15m] aligns to [h1, h3) and excludes h3.
        let cross = pool
            .query_usage(UsageFilter {
                from_ms: h1 + 45 * 60_000,
                to_ms: h2 + 15 * 60_000,
                key_id: Some(key_id.clone()),
                model: None,
                cluster_id: None,
            })
            .await
            .unwrap();
        assert_eq!(cross.effective_from_ms, h1);
        assert_eq!(cross.effective_to_ms, h3);
        assert_eq!(cross.totals.requests, 2);
        assert_eq!(cross.buckets.len(), 2);

        // 4. Exact point [h2, h2] covers the single hour bucket [h2, h3).
        let point = pool
            .query_usage(UsageFilter {
                from_ms: h2,
                to_ms: h2,
                key_id: Some(key_id),
                model: None,
                cluster_id: None,
            })
            .await
            .unwrap();
        assert_eq!(point.effective_from_ms, h2);
        assert_eq!(point.effective_to_ms, h3);
        assert_eq!(point.totals.requests, 1);
        assert_eq!(point.buckets[0].hour_bucket_ms, h2);

        pool.close_all().await;
        logs.request_shutdown().await;
        drop(logs);
        log_thread.join().unwrap().unwrap();
        admin.request_shutdown().await;
        drop(admin);
        admin_thread.join().unwrap().unwrap();
    }

    #[tokio::test]
    async fn bounded_prune_reports_incomplete_until_all_expired_rows_drained() {
        let dir = TempDir::new("prune-complete-flag");
        let (admin, admin_thread) = spawn_admin_writer(dir.path()).unwrap();
        let created = admin
            .create_key(CreateKeyInput {
                name: "prune-cap-key".to_string(),
                notes: None,
            })
            .await
            .unwrap();
        let key_id = created.key.id.clone();

        let now = now_unix_ms();
        let expired_ts = now - 40 * 86_400_000;
        let expired_count = PRUNE_BATCH_LIMIT + 350;

        {
            let mut conn = open_and_migrate_logs_db(dir.path()).unwrap();
            let mut pending = HashMap::new();
            let mut batch = Vec::with_capacity(500);
            for i in 0..expired_count {
                batch.push(sample_event(
                    &format!("req_cap_old_{i}"),
                    &key_id,
                    expired_ts + (i as i64),
                    200,
                    None,
                ));
                if batch.len() == 500 {
                    commit_event_batch(&mut conn, &batch, &mut pending).unwrap();
                    batch.clear();
                }
            }
            if !batch.is_empty() {
                commit_event_batch(&mut conn, &batch, &mut pending).unwrap();
            }
        }

        let (logs, log_thread) = spawn_log_writer(
            dir.path(),
            admin.sender(),
            LogWriterConfig {
                retention_days: 30,
                usage_retention_days: 365,
                last_used_flush_interval: Duration::from_secs(60),
                prune_interval: Duration::from_secs(3600),
            },
        )
        .unwrap();

        let cutoff = now - 30 * 86_400_000;
        let first = logs
            .prune_older_than_bounded(cutoff, 1)
            .await
            .expect("first bounded prune");
        assert_eq!(first.deleted_rows, PRUNE_BATCH_LIMIT);
        assert!(
            !first.complete,
            "prune stopping at batch cap with remaining rows must report complete=false"
        );

        let second = logs
            .prune_older_than_bounded(cutoff, 1)
            .await
            .expect("second bounded prune");
        assert_eq!(second.deleted_rows, 350);
        assert!(
            second.complete,
            "prune draining remaining rows must report complete=true"
        );

        logs.request_shutdown().await;
        drop(logs);
        log_thread.join().unwrap().unwrap();
        admin.request_shutdown().await;
        drop(admin);
        admin_thread.join().unwrap().unwrap();
    }

    #[test]
    fn commit_failure_increments_store_errors_and_dropped_total_by_batch_len() {
        let dir = TempDir::new("commit-fail-drop");
        let mut conn = open_and_migrate_logs_db(dir.path()).unwrap();
        // Force a SQLite write failure inside commit_event_batch by dropping request_logs.
        conn.execute("DROP TABLE request_logs", []).unwrap();

        let (tx, mut rx) = mpsc::channel::<RequestLogEvent>(16);
        let mut batch = Vec::with_capacity(LOG_BATCH_MAX);
        batch.push(sample_event("req_f1", "k1", 1000, 200, None));
        tx.try_send(sample_event("req_f2", "k1", 1001, 200, None))
            .unwrap();
        tx.try_send(sample_event("req_f3", "k1", 1002, 200, None))
            .unwrap();

        let mut pending = HashMap::new();
        let dropped = AtomicU64::new(0);
        let errors = AtomicU64::new(0);
        fill_and_commit_batch(
            &mut conn,
            &mut rx,
            &mut pending,
            &dropped,
            &errors,
            &mut batch,
        );

        assert_eq!(errors.load(Ordering::Relaxed), 1);
        assert_eq!(dropped.load(Ordering::Relaxed), 3);
        assert!(batch.is_empty());
    }

    #[tokio::test]
    async fn unrouted_errors_bucket_under_unknown_in_usage_hourly_and_reconcile_in_requests() {
        assert_eq!(
            canonical_rollup_model(Some("served-m"), Some("req-m"), true),
            "served-m"
        );
        assert_eq!(canonical_rollup_model(None, Some("req-m"), false), "req-m");
        assert_eq!(
            canonical_rollup_model(None, Some("bogus-m"), true),
            "_unknown"
        );
        assert_eq!(
            canonical_rollup_model(Some(""), Some("bogus-m"), true),
            "_unknown"
        );

        let dir = TempDir::new("unrouted-error-rollup");
        let (admin, admin_thread) = spawn_admin_writer(dir.path()).unwrap();
        let key = admin
            .create_key(CreateKeyInput {
                name: "rollup-key".to_string(),
                notes: None,
            })
            .await
            .unwrap();
        let (logs, log_thread) =
            spawn_log_writer(dir.path(), admin.sender(), LogWriterConfig::default()).unwrap();
        let pool = LogsReadPool::open(&dir.path().join(GATEWAY_LOGS_DB_FILENAME)).unwrap();

        let h = 1_700_000_000_000i64 - (1_700_000_000_000i64 % HOUR_MS);

        // 50 distinct client-supplied model strings on unrouted 404/500 errors must collapse
        // into a single `_unknown` model bucket in usage_hourly while preserving exact raw
        // requested_model values in request_logs.
        for i in 0..50 {
            let mut ev = sample_event(
                &format!("req_unrouted_{i}"),
                &key.key.id,
                h + 1000 + i,
                if i % 2 == 0 { 404 } else { 502 },
                Some("upstream_error"),
            );
            ev.requested_model = Some(format!("probe-model-{i}"));
            ev.served_model = None;
            assert!(logs.record(ev));
        }

        // Routed error with served_model still buckets under served_model.
        let mut routed_err = sample_event(
            "req_routed_err",
            &key.key.id,
            h + 2000,
            500,
            Some("http_500"),
        );
        routed_err.requested_model = Some("qwen3-32b".to_string());
        routed_err.served_model = Some("qwen3-32b".to_string());
        assert!(logs.record(routed_err));

        // Null-model success also lands in `_unknown`.
        let mut null_ok = sample_event("req_null_ok", &key.key.id, h + 3000, 200, None);
        null_ok.requested_model = None;
        null_ok.served_model = None;
        assert!(logs.record(null_ok));

        logs.flush().await.unwrap();

        let usage = pool
            .query_usage(UsageFilter {
                from_ms: h,
                to_ms: h + HOUR_MS - 1,
                key_id: Some(key.key.id.clone()),
                model: None,
                cluster_id: None,
            })
            .await
            .unwrap();
        assert_eq!(usage.top_models.len(), 2);
        let unknown_bucket = usage
            .top_models
            .iter()
            .find(|m| m.model == "_unknown")
            .expect("_unknown bucket");
        assert_eq!(unknown_bucket.requests, 51);
        assert_eq!(unknown_bucket.errors, 50);

        let served_bucket = usage
            .top_models
            .iter()
            .find(|m| m.model == "qwen3-32b")
            .expect("qwen3-32b bucket");
        assert_eq!(served_bucket.requests, 1);
        assert_eq!(served_bucket.errors, 1);

        // Filtering request_logs by model="_unknown" reconciles with the 51 requests in `_unknown`.
        let unknown_reqs = pool
            .query_requests(RequestLogFilter {
                model: Some("_unknown".to_string()),
                limit: 100,
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(unknown_reqs.items.len(), 51);

        // Filtering request_logs by an exact client-supplied model name still locates the raw row.
        let specific_req = pool
            .query_requests(RequestLogFilter {
                model: Some("probe-model-17".to_string()),
                limit: 10,
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(specific_req.items.len(), 1);
        assert_eq!(specific_req.items[0].request_id, "req_unrouted_17");
        assert_eq!(
            specific_req.items[0].requested_model.as_deref(),
            Some("probe-model-17")
        );

        pool.close_all().await;
        logs.request_shutdown().await;
        drop(logs);
        log_thread.join().unwrap().unwrap();
        admin.request_shutdown().await;
        drop(admin);
        admin_thread.join().unwrap().unwrap();
    }

    #[tokio::test]
    async fn usage_hourly_retention_prunes_in_batches_and_zero_disables_pruning() {
        let dir = TempDir::new("usage-retention");
        let (admin, admin_thread) = spawn_admin_writer(dir.path()).unwrap();
        let key = admin
            .create_key(CreateKeyInput {
                name: "usage-ret-key".to_string(),
                notes: None,
            })
            .await
            .unwrap();

        let now = now_unix_ms();
        let old_bucket = hour_bucket_ms(now - 400 * 86_400_000);
        let fresh_bucket = hour_bucket_ms(now - 2 * 86_400_000);

        // Seed > PRUNE_BATCH_LIMIT distinct expired usage_hourly rows + 3 fresh rows.
        let expired_usage_rows = PRUNE_BATCH_LIMIT + 40;
        {
            let conn = open_and_migrate_logs_db(dir.path()).unwrap();
            let tx = conn.unchecked_transaction().unwrap();
            {
                let mut stmt = tx
                    .prepare(
                        "INSERT INTO usage_hourly (hour_bucket_ms, cluster_id, key_id, model, endpoint, requests)
                         VALUES (?1, 'default', ?2, ?3, '/v1/chat/completions', 1)",
                    )
                    .unwrap();
                for i in 0..expired_usage_rows {
                    stmt.execute(params![
                        old_bucket - ((i % 24) as i64) * HOUR_MS,
                        key.key.id,
                        format!("old-model-{i}")
                    ])
                    .unwrap();
                }
                for i in 0..3 {
                    stmt.execute(params![
                        fresh_bucket,
                        key.key.id,
                        format!("fresh-model-{i}")
                    ])
                    .unwrap();
                }
            }
            tx.commit().unwrap();
        }

        // 1. Bounded explicit prune drains in batches and tracks `complete` accurately.
        let (logs, log_thread) = spawn_log_writer(
            dir.path(),
            admin.sender(),
            LogWriterConfig {
                retention_days: 30,
                usage_retention_days: 365,
                last_used_flush_interval: Duration::from_secs(60),
                prune_interval: Duration::from_secs(3600),
            },
        )
        .unwrap();
        let cutoff = now - 365 * 86_400_000;
        let first = logs
            .prune_usage_older_than_bounded(cutoff, 1)
            .await
            .unwrap();
        assert_eq!(first.deleted_rows, PRUNE_BATCH_LIMIT);
        assert!(!first.complete);

        let second = logs
            .prune_usage_older_than_bounded(cutoff, 1)
            .await
            .unwrap();
        assert_eq!(second.deleted_rows, 40);
        assert!(second.complete);

        logs.request_shutdown().await;
        drop(logs);
        log_thread.join().unwrap().unwrap();

        // 2. Automatic periodic prune honors usage_retention_days > 0 even when retention_days == 0.
        {
            let conn = open_and_migrate_logs_db(dir.path()).unwrap();
            conn.execute(
                "INSERT INTO usage_hourly (hour_bucket_ms, cluster_id, key_id, model, endpoint, requests)
                 VALUES (?1, 'default', ?2, 'periodic-old', '/v1/chat/completions', 1)",
                params![old_bucket, key.key.id],
            )
            .unwrap();
        }
        let (logs_auto, thread_auto) = spawn_log_writer(
            dir.path(),
            admin.sender(),
            LogWriterConfig {
                retention_days: 0,
                usage_retention_days: 365,
                last_used_flush_interval: Duration::from_secs(60),
                prune_interval: Duration::from_millis(60),
            },
        )
        .unwrap();
        let pool_auto = LogsReadPool::open(&dir.path().join(GATEWAY_LOGS_DB_FILENAME)).unwrap();

        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        loop {
            let summary = pool_auto
                .query_usage(UsageFilter {
                    from_ms: 0,
                    to_ms: now + HOUR_MS,
                    key_id: Some(key.key.id.clone()),
                    model: None,
                    cluster_id: None,
                })
                .await
                .unwrap();
            if summary.totals.requests == 3 {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "periodic usage_hourly prune did not delete expired rows (requests={})",
                summary.totals.requests
            );
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        pool_auto.close_all().await;
        logs_auto.request_shutdown().await;
        drop(logs_auto);
        thread_auto.join().unwrap().unwrap();

        // 3. usage_retention_days == 0 disables usage_hourly pruning completely.
        {
            let conn = open_and_migrate_logs_db(dir.path()).unwrap();
            conn.execute(
                "INSERT INTO usage_hourly (hour_bucket_ms, cluster_id, key_id, model, endpoint, requests)
                 VALUES (?1, 'default', ?2, 'unlimited-old', '/v1/chat/completions', 1)",
                params![old_bucket, key.key.id],
            )
            .unwrap();
        }
        let (logs_unlim, thread_unlim) = spawn_log_writer(
            dir.path(),
            admin.sender(),
            LogWriterConfig {
                retention_days: 30,
                usage_retention_days: 0,
                last_used_flush_interval: Duration::from_secs(60),
                prune_interval: Duration::from_millis(60),
            },
        )
        .unwrap();
        tokio::time::sleep(Duration::from_millis(200)).await;
        let pool_unlim = LogsReadPool::open(&dir.path().join(GATEWAY_LOGS_DB_FILENAME)).unwrap();
        let summary_unlim = pool_unlim
            .query_usage(UsageFilter {
                from_ms: 0,
                to_ms: now + HOUR_MS,
                key_id: Some(key.key.id),
                model: None,
                cluster_id: None,
            })
            .await
            .unwrap();
        assert_eq!(
            summary_unlim.totals.requests, 4,
            "usage_retention_days=0 must preserve historical usage_hourly rows"
        );
        pool_unlim.close_all().await;
        logs_unlim.request_shutdown().await;
        drop(logs_unlim);
        thread_unlim.join().unwrap().unwrap();

        admin.request_shutdown().await;
        drop(admin);
        admin_thread.join().unwrap().unwrap();
    }
}
