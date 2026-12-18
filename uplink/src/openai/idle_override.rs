//! Persisted runtime override for `[openai.hotswap].idle_unload_minutes`.
//!
//! Operators can adjust the idle auto-unload timeout from Aurora/API without editing
//! `uplink.toml` or restarting Uplink. The override lives in `state_dir/openai-idle-unload.json`
//! (mode `0600`) and is removed when reset to the configured default.

use std::path::{Path, PathBuf};
use std::sync::Mutex;

use serde::{Deserialize, Serialize};

/// Upper bound accepted from the API (one week in minutes; `0` disables idle unload).
pub const MAX_IDLE_UNLOAD_MINUTES: u64 = 10_080;

const STATE_FILE: &str = "openai-idle-unload.json";

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct PersistedIdleUnload {
    idle_unload_minutes: u64,
}

pub struct IdleUnloadOverride {
    path: PathBuf,
    override_minutes: Mutex<Option<u64>>,
}

impl IdleUnloadOverride {
    pub fn open(state_dir: &Path) -> Self {
        let path = state_dir.join(STATE_FILE);
        let mut override_minutes = None;
        match std::fs::read_to_string(&path) {
            Ok(raw) => match serde_json::from_str::<PersistedIdleUnload>(&raw) {
                Ok(doc) if doc.idle_unload_minutes <= MAX_IDLE_UNLOAD_MINUTES => {
                    override_minutes = Some(doc.idle_unload_minutes);
                }
                Ok(doc) => tracing::warn!(
                    path = %path.display(),
                    idle_unload_minutes = doc.idle_unload_minutes,
                    max = MAX_IDLE_UNLOAD_MINUTES,
                    "ignoring persisted idle_unload override outside the accepted range"
                ),
                Err(error) => tracing::warn!(
                    path = %path.display(),
                    %error,
                    "ignoring unreadable persisted idle_unload override"
                ),
            },
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => tracing::warn!(
                path = %path.display(),
                %error,
                "cannot read persisted idle_unload override"
            ),
        }
        Self {
            path,
            override_minutes: Mutex::new(override_minutes),
        }
    }

    pub fn override_value(&self) -> Option<u64> {
        *self
            .override_minutes
            .lock()
            .unwrap_or_else(|e| e.into_inner())
    }

    pub fn effective(&self, configured: u64) -> u64 {
        self.override_value().unwrap_or(configured)
    }

    pub fn set(&self, minutes: u64) -> Result<u64, String> {
        if minutes > MAX_IDLE_UNLOAD_MINUTES {
            return Err(format!(
                "idle_unload_minutes must be between 0 and {MAX_IDLE_UNLOAD_MINUTES}"
            ));
        }
        let mut guard = self
            .override_minutes
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let doc = PersistedIdleUnload {
            idle_unload_minutes: minutes,
        };
        crate::config::write_atomic_json_0600(&self.path, &doc)
            .map_err(|error| format!("cannot save {}: {error}", self.path.display()))?;
        *guard = Some(minutes);
        Ok(minutes)
    }

    pub fn clear(&self) -> Result<(), String> {
        let mut guard = self
            .override_minutes
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        match std::fs::remove_file(&self.path) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => {
                return Err(format!("cannot remove {}: {error}", self.path.display()));
            }
        }
        *guard = None;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_state_dir(tag: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "chaldea-idle-override-{tag}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn override_persists_with_0600_and_clears_to_configured_default() {
        let dir = temp_state_dir("persist");
        let override_mgr = IdleUnloadOverride::open(&dir);
        assert_eq!(override_mgr.effective(30), 30);
        assert_eq!(override_mgr.override_value(), None);

        assert_eq!(override_mgr.set(45).unwrap(), 45);
        assert_eq!(override_mgr.effective(30), 45);
        let state_path = dir.join(STATE_FILE);
        assert!(state_path.is_file());
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&state_path).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o600, "override state must be mode 0600");
        }

        // A fresh manager (restart) loads the persisted override.
        let reopened = IdleUnloadOverride::open(&dir);
        assert_eq!(reopened.override_value(), Some(45));
        assert_eq!(reopened.effective(30), 45);

        reopened.clear().unwrap();
        assert_eq!(reopened.override_value(), None);
        assert_eq!(reopened.effective(30), 30);
        assert!(!state_path.exists());
        // Clearing again is a no-op.
        reopened.clear().unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn set_rejects_out_of_range_and_invalid_persisted_files_are_ignored() {
        let dir = temp_state_dir("bounds");
        let override_mgr = IdleUnloadOverride::open(&dir);
        let err = override_mgr
            .set(MAX_IDLE_UNLOAD_MINUTES + 1)
            .expect_err("out-of-range override");
        assert!(err.contains("between 0 and"));
        assert_eq!(override_mgr.override_value(), None);
        // The boundary value itself is accepted.
        override_mgr.set(MAX_IDLE_UNLOAD_MINUTES).unwrap();
        assert_eq!(override_mgr.effective(30), MAX_IDLE_UNLOAD_MINUTES);

        std::fs::write(dir.join(STATE_FILE), "{invalid").unwrap();
        assert_eq!(IdleUnloadOverride::open(&dir).override_value(), None);
        std::fs::write(
            dir.join(STATE_FILE),
            format!(
                "{{\"idle_unload_minutes\":{}}}",
                MAX_IDLE_UNLOAD_MINUTES + 1
            ),
        )
        .unwrap();
        assert_eq!(IdleUnloadOverride::open(&dir).override_value(), None);
        std::fs::write(
            dir.join(STATE_FILE),
            "{\"idle_unload_minutes\":15,\"extra\":true}",
        )
        .unwrap();
        assert_eq!(IdleUnloadOverride::open(&dir).override_value(), None);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
