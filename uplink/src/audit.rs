//! Append-only operator audit trail (`audit.jsonl`) with multi-generation size/age rotation,
//! category classification, seamless cross-file reading, and live SSE broadcast.

use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde_json::Value;
use tokio::io::AsyncWriteExt;
use tokio::sync::broadcast;

use crate::config::RetentionConfig;

const CHANNEL_CAPACITY: usize = 128;

pub struct AuditBus {
    events: broadcast::Sender<Value>,
    write_lock: tokio::sync::Mutex<()>,
}

impl Default for AuditBus {
    fn default() -> Self {
        let (events, _) = broadcast::channel(CHANNEL_CAPACITY);
        Self {
            events,
            write_lock: tokio::sync::Mutex::new(()),
        }
    }
}

fn rotated_path(base: &Path, index: usize) -> PathBuf {
    let mut s = base.as_os_str().to_os_string();
    s.push(format!(".{index}"));
    PathBuf::from(s)
}

/// Rotate `path` -> `path.1` -> ... -> `path.<keep_files>` when `path` reaches `max_bytes`,
/// and prune any rotated archives older than `retention_days` (when > 0).
pub fn rotate_generations_sync(
    path: &Path,
    max_bytes: u64,
    keep_files: usize,
    retention_days: u64,
) {
    if max_bytes > 0
        && let Ok(meta) = std::fs::metadata(path)
        && meta.len() >= max_bytes
    {
        if keep_files == 0 {
            let _ = std::fs::remove_file(path);
        } else {
            let oldest = rotated_path(path, keep_files);
            let _ = std::fs::remove_file(&oldest);
            for i in (1..keep_files).rev() {
                let src = rotated_path(path, i);
                let dst = rotated_path(path, i + 1);
                if src.exists() {
                    let _ = std::fs::rename(&src, &dst);
                }
            }
            let _ = std::fs::rename(path, rotated_path(path, 1));
        }
    }

    if retention_days > 0 {
        let cutoff = SystemTime::now()
            .checked_sub(Duration::from_secs(retention_days.saturating_mul(86_400)));
        if let Some(cutoff) = cutoff {
            for i in 1..=keep_files.max(1) {
                let archive = rotated_path(path, i);
                if let Ok(meta) = std::fs::metadata(&archive)
                    && let Ok(modified) = meta.modified()
                    && modified < cutoff
                {
                    let _ = std::fs::remove_file(&archive);
                }
            }
        }
    }
}

impl AuditBus {
    pub fn subscribe(&self) -> broadcast::Receiver<Value> {
        self.events.subscribe()
    }

    pub fn subscriber_count(&self) -> usize {
        self.events.receiver_count()
    }

    /// Ensure `at` and `category` are populated, rotate `audit.jsonl` per [`RetentionConfig`],
    /// append one JSON line, and broadcast to live SSE subscribers.
    pub async fn record(
        &self,
        state_directory: &Path,
        retention: &RetentionConfig,
        category: &str,
        mut entry: Value,
    ) {
        if let Some(obj) = entry.as_object_mut() {
            if !obj.contains_key("at") {
                obj.insert("at".into(), Value::from(now_millis()));
            }
            obj.entry("category".to_owned())
                .or_insert_with(|| Value::from(category));
        }
        let path = state_directory.join("audit.jsonl");
        let max_bytes = retention.audit_max_bytes;
        let keep_files = retention.audit_keep_files;
        let retention_days = retention.audit_retention_days;
        let written: std::io::Result<()> = async {
            let _guard = self.write_lock.lock().await;
            crate::config::ensure_private_dir_0700(state_directory)?;
            let rotate_path = path.clone();
            let _ = tokio::task::spawn_blocking(move || {
                rotate_generations_sync(&rotate_path, max_bytes, keep_files, retention_days);
            })
            .await;
            #[cfg(unix)]
            let mut file = {
                let mut opts = tokio::fs::OpenOptions::new();
                opts.create(true).append(true).mode(0o600);
                opts.open(&path).await?
            };
            #[cfg(not(unix))]
            let mut file = tokio::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(&path)
                .await?;
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                let _ =
                    tokio::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).await;
            }
            file.write_all(format!("{entry}\n").as_bytes()).await?;
            file.flush().await
        }
        .await;
        if let Err(error) = written {
            tracing::warn!(path = %path.display(), error = %error, "cannot write audit log");
        }
        let _ = self.events.send(entry);
    }
}

/// Read recent audit entries seamlessly across active `audit.jsonl` and rotated archives
/// (`audit.jsonl.1` .. `.N`) newest-first.
///
/// When `include_total` is `false` (default for `/api/audit`), stops reading older lines and
/// rotated archive files as soon as `limit` entries are collected (plus 1 lookahead to set
/// `truncated`), avoiding full-archive scans on every UI visit (CR-10).
/// Returns `(entries, total, truncated)` where `total` is `None` (`null` in JSON) when
/// `truncated && !include_total` so callers never mistake a scanned floor for an exact count (Q-4).
pub async fn read_entries(
    state_directory: &Path,
    keep_files: usize,
    category: Option<&str>,
    event: Option<&str>,
    limit: usize,
    include_total: bool,
) -> (Vec<Value>, Option<usize>, bool) {
    let base = state_directory.join("audit.jsonl");
    let cat_owned = category.map(str::to_owned);
    let ev_owned = event.map(str::to_owned);
    tokio::task::spawn_blocking(move || {
        // Newest-first file order: `audit.jsonl`, then `.1`, `.2`, ...
        let mut files = Vec::with_capacity(keep_files + 1);
        files.push(base.clone());
        for i in 1..=keep_files {
            files.push(rotated_path(&base, i));
        }

        let mut out = Vec::with_capacity(limit.min(512));
        let mut total = 0usize;
        let mut truncated = false;
        'files: for path in files {
            let Ok(text) = std::fs::read_to_string(&path) else {
                continue;
            };
            for line in text.lines().rev() {
                if line.trim().is_empty() {
                    continue;
                }
                let Ok(mut entry) = serde_json::from_str::<Value>(line) else {
                    continue;
                };
                if !matches_filters(&entry, cat_owned.as_deref(), ev_owned.as_deref()) {
                    continue;
                }
                if out.len() < limit {
                    total += 1;
                    let cat = entry_category(&entry).to_owned();
                    if let Some(obj) = entry.as_object_mut() {
                        obj.entry("category".to_owned()).or_insert(Value::from(cat));
                    }
                    out.push(entry);
                } else if include_total {
                    total += 1;
                    truncated = true;
                } else {
                    truncated = true;
                    break 'files;
                }
            }
        }
        let exact_total = (!truncated || include_total).then_some(total);
        (out, exact_total, truncated)
    })
    .await
    .unwrap_or_default()
}

/// Infer a category for legacy entries written before `category` was stored explicitly.
pub fn entry_category(entry: &Value) -> &str {
    if let Some(cat) = entry.get("category").and_then(Value::as_str) {
        return cat;
    }
    let event = entry.get("event").and_then(Value::as_str).unwrap_or("");
    if event.starts_with("maintenance_") || entry.get("maintenance_job").is_some() {
        "maintenance"
    } else if event.starts_with("download_") || event == "model_deleted" {
        "downloads"
    } else if event.starts_with("benchmark_") || entry.get("benchmark").is_some() {
        "benchmarks"
    } else if event.starts_with("cores_") {
        "cores"
    } else if event.starts_with("service_") {
        "services"
    } else if event.starts_with("notify_") {
        "notify"
    } else if event == "models_changed" || event == "manual_sync" {
        "gateway"
    } else if event.starts_with("auth_") {
        "auth"
    } else {
        "control"
    }
}

pub fn matches_filters(entry: &Value, category: Option<&str>, event: Option<&str>) -> bool {
    if let Some(wanted) = category.map(str::trim).filter(|s| !s.is_empty())
        && !entry_category(entry).eq_ignore_ascii_case(wanted)
    {
        return false;
    }
    if let Some(wanted) = event.map(str::trim).filter(|s| !s.is_empty()) {
        let ev = entry
            .get("event")
            .or_else(|| entry.get("action"))
            .and_then(Value::as_str)
            .unwrap_or("");
        if !ev
            .to_ascii_lowercase()
            .contains(&wanted.to_ascii_lowercase())
        {
            return false;
        }
    }
    true
}

fn now_millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[tokio::test]
    async fn rotates_multi_gen_audit_and_reads_seamlessly_across_archives() {
        let dir = std::env::temp_dir().join(format!("chaldea-audit-rot-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("audit.jsonl");

        // Write generation 1 and rotate to `.1`.
        std::fs::write(
            &path,
            format!(
                "{}\n",
                json!({"at": 1, "event": "requested", "kind": "start"})
            ),
        )
        .unwrap();
        rotate_generations_sync(&path, 10, 2, 0);
        assert!(dir.join("audit.jsonl.1").is_file());

        // Write generation 2 and rotate (`.1` -> `.2`, current -> `.1`).
        std::fs::write(
            &path,
            format!(
                "{}\n",
                json!({"at": 2, "event": "finished", "kind": "start"})
            ),
        )
        .unwrap();
        rotate_generations_sync(&path, 10, 2, 0);
        assert!(dir.join("audit.jsonl.2").is_file());
        assert!(dir.join("audit.jsonl.1").is_file());

        // Write active generation 3.
        std::fs::write(
            &path,
            format!(
                "{}\n",
                json!({"at": 3, "event": "removed", "kind": "remove"})
            ),
        )
        .unwrap();

        // `read_entries` seamlessly reads `.2`, `.1`, and active file newest-first!
        let (entries, total, truncated) =
            read_entries(&dir, 2, Some("control"), None, 10, false).await;
        assert_eq!(total, Some(3));
        assert!(!truncated);
        assert_eq!(entries[0]["at"], 3);
        assert_eq!(entries[1]["at"], 2);
        assert_eq!(entries[2]["at"], 1);

        // Early-exit when `limit` is reached with `include_total = false` (CR-10, Q-4).
        let (limited, lim_total, lim_trunc) =
            read_entries(&dir, 2, Some("control"), None, 1, false).await;
        assert_eq!(limited.len(), 1);
        assert_eq!(limited[0]["at"], 3);
        assert_eq!(lim_total, None);
        assert!(lim_trunc);

        // Exact count when `include_total = true`.
        let (exact_entries, exact_total, exact_trunc) =
            read_entries(&dir, 2, Some("control"), None, 1, true).await;
        assert_eq!(exact_entries.len(), 1);
        assert_eq!(exact_total, Some(3));
        assert!(exact_trunc);

        let _ = std::fs::remove_dir_all(&dir);
    }
}
