use super::*;

pub struct FlareUpdateManager {
    pub(super) state_dir: PathBuf,
    pub(super) helper_cmd: Vec<String>,
    pub(super) skip_ls_remote: bool,
    pub(super) settings: Mutex<FlareUpdateSettings>,
    pub(super) restart_retry_policy: Mutex<types::RestartRetryPolicy>,
    pub(super) inner: Mutex<Inner>,
    pub(super) shell: crate::util::JobShell<FlareUpdateEvent>,
    pub(super) verify_slots: Arc<Semaphore>,
}

pub(super) struct Inner {
    pub(super) next_id: u64,
    pub(super) job: Option<FlareUpdateJob>,
    pub(super) last_parity: Option<ParityReport>,
    pub(super) cancel_tx: Option<watch::Sender<Option<String>>>,
    pub(super) lease: Option<crate::api::FleetLeaseGuard>,
}

impl FlareUpdateManager {
    pub fn open(config: &FlareUpdateConfig, state_dir: PathBuf) -> Self {
        let mut settings = match validate_settings(&FlareUpdateSettings::from(config)) {
            Ok(valid) => valid,
            Err(err) => {
                tracing::warn!(
                    error = %err,
                    "invalid [flare_update] settings in uplink.toml; falling back to defaults"
                );
                FlareUpdateSettings::default()
            }
        };
        let persisted_path = state_dir.join("flare-update.json");
        if let Ok(raw) = fs::read_to_string(&persisted_path) {
            match serde_json::from_str::<FlareUpdateSettings>(&raw) {
                Ok(loaded) => match validate_settings(&loaded) {
                    Ok(valid) => settings = valid,
                    Err(e) => {
                        tracing::warn!(path = %persisted_path.display(), error = %e, "ignoring invalid persisted flare-update.json");
                    }
                },
                Err(e) => {
                    tracing::warn!(path = %persisted_path.display(), error = %e, "ignoring unreadable persisted flare-update.json");
                }
            }
        }
        let job_path = state_dir.join("flare-update-job.json");
        let mut next_id = 1u64;
        let mut job = None;
        let mut last_parity = None;
        if let Ok(raw) = fs::read_to_string(&job_path) {
            match serde_json::from_str::<PersistedFlareState>(&raw) {
                Ok(mut persisted) => {
                    next_id = persisted.next_id.max(1);
                    if let Some(mut loaded_job) = persisted.job.take() {
                        next_id = next_id.max(loaded_job.id.saturating_add(1));
                        if loaded_job.state.is_active() {
                            loaded_job.state = FlareUpdateState::Failed;
                            loaded_job.finished_at = Some(now_millis());
                            loaded_job.any_failed = true;
                            loaded_job.error =
                                Some("interrupted by Uplink restart before completion".to_owned());
                            for ns in loaded_job.nodes.values_mut() {
                                if matches!(
                                    ns.status,
                                    FlareNodeStatus::Building
                                        | FlareNodeStatus::Installing
                                        | FlareNodeStatus::Verifying
                                ) {
                                    ns.status = FlareNodeStatus::Failed;
                                    ns.error = Some("interrupted by Uplink restart".to_owned());
                                }
                            }
                            let updated = PersistedFlareState {
                                next_id,
                                job: Some(loaded_job.clone()),
                                last_parity: persisted.last_parity.clone(),
                            };
                            if let Err(err) = write_atomic_json_0600(&job_path, &updated) {
                                tracing::warn!(path = %job_path.display(), error = %err, "failed to persist reconciled flare-update-job.json");
                            }
                        }
                        job = Some(loaded_job);
                    }
                    last_parity = persisted.last_parity;
                }
                Err(err) => {
                    tracing::warn!(path = %job_path.display(), error = %err, "could not parse persisted flare-update-job.json");
                    if let Some(n) = crate::config::salvage_json_u64_field(&raw, "next_id") {
                        next_id = next_id.max(n);
                    }
                    if let Some(id) = crate::config::salvage_json_u64_field(&raw, "id") {
                        next_id = next_id.max(id.saturating_add(1));
                    }
                }
            }
        }
        Self {
            state_dir,
            helper_cmd: config.helper_cmd.clone(),
            skip_ls_remote: config.skip_ls_remote,
            settings: Mutex::new(settings),
            restart_retry_policy: Mutex::new(types::RestartRetryPolicy::default()),
            inner: Mutex::new(Inner {
                next_id,
                job,
                last_parity,
                cancel_tx: None,
                lease: None,
            }),
            shell: crate::util::JobShell::new(Some(job_path), 512),
            verify_slots: Arc::new(Semaphore::new(MAX_CONCURRENT_VERIFIES)),
        }
    }

    pub(super) fn persist_latest(&self) {
        self.shell.persist("flare-update-job.json", || {
            let guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            Some(PersistedFlareState {
                next_id: guard.next_id,
                job: guard.job.clone(),
                last_parity: guard.last_parity.clone(),
            })
        });
    }

    /// Reconcile any active Fleet HyperFlare update as interrupted right before Uplink shuts down.
    pub fn mark_shutdown_interrupted(&self) {
        let updated = {
            let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            let Some(job) = guard.job.as_mut().filter(|j| j.state.is_active()) else {
                return;
            };
            job.state = FlareUpdateState::Failed;
            job.finished_at = Some(now_millis());
            job.any_failed = true;
            job.error = Some("interrupted by Uplink shutdown".to_owned());
            for ns in job.nodes.values_mut() {
                if matches!(
                    ns.status,
                    FlareNodeStatus::Building
                        | FlareNodeStatus::Installing
                        | FlareNodeStatus::Verifying
                ) {
                    ns.status = FlareNodeStatus::Failed;
                    ns.error = Some("interrupted by Uplink shutdown".to_owned());
                }
            }
            guard.lease = None;
            guard.cancel_tx = None;
            true
        };
        if updated {
            self.persist_latest();
        }
    }

    pub fn settings(&self) -> FlareUpdateSettings {
        self.settings
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    pub(super) fn restart_retry_policy(&self) -> types::RestartRetryPolicy {
        *self
            .restart_retry_policy
            .lock()
            .unwrap_or_else(|e| e.into_inner())
    }

    #[cfg(test)]
    pub fn set_restart_retry_window(
        &self,
        deadline: Duration,
        initial_backoff: Duration,
        max_backoff: Duration,
    ) {
        *self
            .restart_retry_policy
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = types::RestartRetryPolicy {
            deadline,
            initial_backoff,
            max_backoff,
        };
    }

    /// Parse a strict `POST /api/flare-update/config` payload, preserving omitted optional fields
    /// (`channel`, `target_version`, diffusion recipe settings) from the currently saved
    /// settings, then validate and persist atomically.
    pub fn update_settings_from_json(&self, bytes: &[u8]) -> Result<FlareUpdateSettings, String> {
        let mut guard = self.settings.lock().unwrap_or_else(|e| e.into_inner());
        let merged = FlareUpdateSettings::from_strict_json_merged(bytes, &guard)?;
        let valid = validate_settings(&merged)?;
        let path = self.state_dir.join("flare-update.json");
        write_atomic_json_0600(&path, &valid)
            .map_err(|e| format!("cannot save {}: {e}", path.display()))?;
        *guard = valid.clone();
        Ok(valid)
    }

    pub fn helper_installed(&self) -> bool {
        if !self.helper_cmd.is_empty() {
            return true;
        }
        home_dir().join(".local/bin/chaldea-flare-update").is_file()
    }

    pub fn snapshot(
        &self,
    ) -> (
        FlareUpdateSettings,
        Option<FlareUpdateJob>,
        Option<ParityReport>,
    ) {
        let settings = self.settings();
        let guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        (settings, guard.job.clone(), guard.last_parity.clone())
    }

    pub fn is_active(&self) -> bool {
        let guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        guard.job.as_ref().is_some_and(|j| j.state.is_active())
    }

    pub fn subscribe(&self) -> broadcast::Receiver<FlareUpdateEvent> {
        self.shell.subscribe()
    }

    pub fn subscriber_count(&self) -> usize {
        self.shell.subscriber_count()
    }

    pub(super) fn emit_state(&self, job: &FlareUpdateJob) {
        self.shell
            .emit(FlareUpdateEvent::State(Box::new(job.clone())));
    }

    pub(super) fn update_job(
        &self,
        id: u64,
        f: impl FnOnce(&mut FlareUpdateJob),
    ) -> Option<FlareUpdateJob> {
        let snap = {
            let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            let job = guard.job.as_mut()?;
            if job.id != id {
                return None;
            }
            f(job);
            let snap = job.clone();
            if !snap.state.is_active() {
                guard.lease = None;
            }
            snap
        };
        self.persist_latest();
        self.emit_state(&snap);
        Some(snap)
    }

    pub(super) fn append_line(&self, id: u64, node: &str, stream: &'static str, line: String) {
        let emit = {
            let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            let Some(job) = guard.job.as_mut() else {
                return;
            };
            if job.id != id {
                return;
            }
            if let Some(ns) = job.nodes.get_mut(node) {
                if ns.log.len() >= MAX_NODE_LOG_LINES {
                    let drop_n = ns.log.len() + 1 - MAX_NODE_LOG_LINES;
                    ns.log.drain(0..drop_n);
                }
                ns.log.push(line.clone());
                true
            } else {
                false
            }
        };
        if emit {
            self.shell.emit(FlareUpdateEvent::Line {
                job: id,
                node: node.to_owned(),
                stream,
                line,
            });
        }
    }

    pub fn cancel(&self, requested_by: &str) -> Result<FlareUpdateJob, MaintError> {
        let (snap, cancel_tx) = {
            let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            let Some(job) = guard.job.as_mut() else {
                return Err(MaintError::Conflict(
                    "no fleet Flare update job exists".into(),
                ));
            };
            if !job.state.is_active() {
                return Err(MaintError::Conflict(format!(
                    "fleet Flare update job is already {}",
                    job.state
                )));
            }
            job.error = Some(format!("cancellation requested by {requested_by}"));
            (job.clone(), guard.cancel_tx.clone())
        };
        if let Some(tx) = cancel_tx {
            let _ = tx.send(Some(requested_by.to_owned()));
        }
        self.emit_state(&snap);
        Ok(snap)
    }

    /// Clear a finished (non-active) fleet HyperFlare update job while keeping `next_id`
    /// monotonic and the latest parity report. Emits [`FlareUpdateEvent::Cleared`].
    pub fn clear(&self) -> Result<bool, MaintError> {
        let cleared = {
            let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(job) = guard.job.as_ref()
                && job.state.is_active()
            {
                return Err(MaintError::Conflict(format!(
                    "fleet Flare update job {} is currently running ({})",
                    job.id, job.state
                )));
            }
            guard.job.take().is_some()
        };
        if cleared {
            self.persist_latest();
            self.shell.emit(FlareUpdateEvent::Cleared);
        }
        Ok(cleared)
    }
}
