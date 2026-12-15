//! Shared low-level utilities used across Uplink subsystems.

use std::path::PathBuf;
use std::sync::Mutex;
use std::time::{SystemTime, UNIX_EPOCH};

use serde::Serialize;
use tokio::sync::broadcast;

/// Current Unix timestamp in milliseconds (returns `0` only if the system clock precedes the epoch).
pub(crate) fn now_millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}

/// Resolve the operator's home directory from `$HOME`, returning `None` if unset or empty.
pub(crate) fn home_dir_opt() -> Option<PathBuf> {
    std::env::var_os("HOME")
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
}

/// Resolve the operator's home directory from `$HOME` (falling back to `.` if unset).
pub(crate) fn home_dir() -> PathBuf {
    home_dir_opt().unwrap_or_else(|| PathBuf::from("."))
}

/// Expand a leading `~` or `~/` against `$HOME`, leaving other paths unchanged.
pub(crate) fn expand_tilde_path(path: &std::path::Path) -> PathBuf {
    let raw = path.to_string_lossy();
    if raw == "~" {
        return home_dir();
    }
    if let Some(rest) = raw.strip_prefix("~/") {
        return home_dir().join(rest);
    }
    path.to_path_buf()
}

/// Return whether the PID recorded in `path` is currently alive on Linux (empty `/proc/<pid>/cmdline`
/// treats zombies and exited processes as not alive).
pub(crate) fn pid_file_alive(path: &std::path::Path) -> bool {
    let Ok(text) = std::fs::read_to_string(path) else {
        return false;
    };
    let Ok(pid) = text.trim().parse::<u32>() else {
        return false;
    };
    if pid == 0 {
        return false;
    }
    match std::fs::read(format!("/proc/{pid}/cmdline")) {
        Ok(cmdline) => !cmdline.is_empty(),
        Err(_) => false,
    }
}

/// Return whether `name` is a valid POSIX environment variable identifier (`[A-Za-z_][A-Za-z0-9_]*`).
pub(crate) fn is_valid_env_var_name(name: &str) -> bool {
    let mut bytes = name.bytes();
    let Some(first) = bytes.next() else {
        return false;
    };
    (first.is_ascii_alphabetic() || first == b'_')
        && bytes.all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

/// Safe display form for a configured environment variable name (`api_key_env`, `token_env`,
/// `header_envs`). Returns `"<invalid-env-var-name>"` when the value is not a valid POSIX
/// identifier so a mistakenly pasted literal credential is never echoed in logs, warnings, or APIs.
pub(crate) fn sanitize_env_var_display(raw: &str) -> &str {
    let trimmed = raw.trim();
    if is_valid_env_var_name(trimmed) {
        trimmed
    } else {
        "<invalid-env-var-name>"
    }
}

/// POSIX-safe single-word shell quoting, leaving known-safe bare tokens unquoted for readability.
pub(crate) fn shell_quote(word: &str) -> String {
    if !word.is_empty()
        && word.bytes().all(|b| {
            b.is_ascii_alphanumeric()
                || matches!(
                    b,
                    b'@' | b'%' | b'_' | b'+' | b'=' | b':' | b',' | b'.' | b'/' | b'-'
                )
        })
    {
        word.to_owned()
    } else {
        format!("'{}'", word.replace('\'', "'\\''"))
    }
}

/// Join argv words into a POSIX shell command string safely.
pub(crate) fn shell_join(words: &[String]) -> String {
    words
        .iter()
        .map(|w| shell_quote(w))
        .collect::<Vec<_>>()
        .join(" ")
}

/// Shared atomic-persistence and broadcast-event protocol for long-running job managers
/// (`Control`, `CatalogState`, `FlareUpdateManager`).
///
/// Owns **only** the I/O serialization lock, target path, and broadcast channel — never the
/// manager's state container, history policy, or shutdown-reconciliation logic.
pub(crate) struct JobShell<E> {
    persist_path: Option<PathBuf>,
    persist_lock: Mutex<()>,
    events: broadcast::Sender<E>,
}

impl<E: Clone> JobShell<E> {
    pub(crate) fn new(persist_path: Option<PathBuf>, channel_capacity: usize) -> Self {
        Self {
            persist_path,
            persist_lock: Mutex::new(()),
            events: broadcast::channel(channel_capacity).0,
        }
    }

    /// Persist a freshly snapshotted payload atomically (`0600`) under `persist_lock`.
    ///
    /// Acquires `persist_lock` **before** calling `snapshot` so callers acquire and release
    /// their own state mutex strictly inside `snapshot` (`persist_lock` → state mutex),
    /// preventing stale snapshots from overwriting newer on-disk state. Returning `None` skips
    /// the write.
    pub(crate) fn persist<T: Serialize>(&self, label: &str, snapshot: impl FnOnce() -> Option<T>) {
        let Some(path) = &self.persist_path else {
            return;
        };
        let _io = self.persist_lock.lock().unwrap_or_else(|e| e.into_inner());
        let Some(payload) = snapshot() else {
            return;
        };
        if let Err(err) = crate::config::write_atomic_json_0600(path, &payload) {
            tracing::warn!(
                path = %path.display(),
                error = %err,
                "failed to persist {label}"
            );
        }
    }

    pub(crate) fn emit(&self, event: E) {
        let _ = self.events.send(event);
    }

    /// Remove the persisted state file under `persist_lock`, ignoring `NotFound`.
    pub(crate) fn remove_persisted(&self) {
        let Some(path) = &self.persist_path else {
            return;
        };
        let _io = self.persist_lock.lock().unwrap_or_else(|e| e.into_inner());
        let _ = std::fs::remove_file(path);
    }

    pub(crate) fn subscribe(&self) -> broadcast::Receiver<E> {
        self.events.subscribe()
    }

    pub(crate) fn subscriber_count(&self) -> usize {
        self.events.receiver_count()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shell_quote_handles_bare_and_metacharacters() {
        assert_eq!(shell_quote("/mnt/models/core-1"), "/mnt/models/core-1");
        assert_eq!(shell_quote("a b"), "'a b'");
        assert_eq!(shell_quote("it's"), "'it'\\''s'");
        assert_eq!(shell_quote(""), "''");
        assert_eq!(
            shell_join(&["hf".into(), "download".into(), "/mnt/my models".into()]),
            "hf download '/mnt/my models'"
        );
    }

    #[test]
    fn job_shell_persists_atomically_and_broadcasts_events() {
        let dir = std::env::temp_dir().join(format!("chaldea-job-shell-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("job.json");

        let shell: JobShell<u64> = JobShell::new(Some(path.clone()), 16);
        assert_eq!(shell.subscriber_count(), 0);
        let mut rx = shell.subscribe();
        assert_eq!(shell.subscriber_count(), 1);
        shell.emit(42);
        assert_eq!(rx.try_recv().unwrap(), 42);

        // Returning None skips disk writes.
        shell.persist::<serde_json::Value>("job.json", || None);
        assert!(!path.exists());

        // Returning Some writes valid JSON atomically.
        shell.persist("job.json", || Some(serde_json::json!({ "id": 7 })));
        let raw = std::fs::read_to_string(&path).unwrap();
        let parsed: serde_json::Value = serde_json::from_str(&raw).unwrap();
        assert_eq!(parsed["id"], 7);

        // Disabled persistence skips cleanly without invoking snapshot.
        let disabled: JobShell<u64> = JobShell::new(None, 8);
        disabled.persist::<serde_json::Value>("unused.json", || {
            panic!("snapshot should not run when persist_path is None");
        });

        let _ = std::fs::remove_dir_all(&dir);
    }
}
