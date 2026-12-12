use super::*;

// ---- Download runner & safe model delete -------------------------------------------------------

pub(super) fn is_valid_hf_repo(repo: &str) -> bool {
    let Some((owner, name)) = repo.split_once('/') else {
        return false;
    };
    if name.contains('/') || owner.is_empty() || name.is_empty() {
        return false;
    }
    let ok = |s: &str| {
        s != "."
            && s != ".."
            && !s.starts_with('-')
            && s.bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
    };
    ok(owner) && ok(name)
}

pub(super) fn is_valid_revision(rev: &str) -> bool {
    !rev.is_empty()
        && rev.len() <= 128
        && !rev.starts_with('-')
        && rev
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-_./".contains(&b))
        && !rev.contains("..")
}

pub(super) fn is_valid_dir_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 160
        && !name.starts_with('.')
        && !name.contains('/')
        && !name.contains('\\')
        && name != "."
        && name != ".."
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
}

impl CatalogState {
    /// Load any persisted download/staging job snapshot from `state_directory/download-job.json`.
    /// Any job that was `"running"` when Uplink exited is reconciled to `"failed"`
    /// (`"interrupted by Uplink restart before completion"`) and recorded in history.
    pub fn open(state_directory: &Path) -> Self {
        let persist_path = state_directory.join("download-job.json");
        let mut inner = DownloadInner::default();

        if let Ok(raw) = fs::read_to_string(&persist_path) {
            match serde_json::from_str::<PersistedDownloads>(&raw) {
                Ok(mut persisted) => {
                    let mut next_id = persisted.next_id;
                    if let Some(cur) = &persisted.current {
                        next_id = next_id.max(cur.id);
                    }
                    for h in &persisted.history {
                        next_id = next_id.max(h.id);
                    }
                    persisted.history.truncate(MAX_HISTORY);
                    let mut changed = false;
                    if let Some(cur) = persisted.current.as_mut()
                        && cur.state == DownloadState::Running
                    {
                        cur.state = DownloadState::Failed;
                        cur.finished_at = Some(now_millis());
                        cur.error =
                            Some("interrupted by Uplink restart before completion".to_owned());
                        if cur.log.len() >= MAX_DOWNLOAD_LOG_LINES {
                            cur.log.remove(0);
                        }
                        cur.log.push(
                            "[chaldea] interrupted: Uplink restarted before download completed"
                                .to_owned(),
                        );
                        persisted.history.insert(0, cur.clone());
                        persisted.history.truncate(MAX_HISTORY);
                        changed = true;
                    }
                    inner.next_id = next_id;
                    inner.current = persisted.current;
                    inner.history = persisted.history;
                    if changed {
                        let snap = PersistedDownloads {
                            next_id: inner.next_id,
                            current: inner.current.clone(),
                            history: inner.history.clone(),
                        };
                        if let Err(err) =
                            crate::config::write_atomic_json_0600(&persist_path, &snap)
                        {
                            tracing::warn!(
                                path = %persist_path.display(),
                                error = %err,
                                "failed to persist reconciled download-job.json"
                            );
                        }
                    }
                }
                Err(err) => {
                    tracing::warn!(
                        path = %persist_path.display(),
                        error = %err,
                        "could not parse persisted download-job.json"
                    );
                    if let Some(n) = crate::config::salvage_json_u64_field(&raw, "next_id") {
                        inner.next_id = inner.next_id.max(n);
                    }
                    if let Some(id) = crate::config::salvage_json_u64_field(&raw, "id") {
                        inner.next_id = inner.next_id.max(id);
                    }
                }
            }
        }

        Self {
            cache: tokio::sync::Mutex::new(None),
            core_cache: tokio::sync::Mutex::new(None),
            downloads: Mutex::new(inner),
            events: broadcast::channel(256).0,
            persist_path: Some(persist_path),
            persist_lock: Mutex::new(()),
        }
    }

    pub(super) fn persist_latest(&self) {
        let Some(path) = &self.persist_path else {
            return;
        };
        let _io = self.persist_lock.lock().unwrap_or_else(|e| e.into_inner());
        let persisted = {
            let inner = self.downloads.lock().unwrap_or_else(|e| e.into_inner());
            PersistedDownloads {
                next_id: inner.next_id,
                current: inner.current.clone(),
                history: inner.history.clone(),
            }
        };
        if let Err(err) = crate::config::write_atomic_json_0600(path, &persisted) {
            tracing::warn!(path = %path.display(), error = %err, "failed to persist download-job.json");
        }
    }

    /// Reconcile any active download job as interrupted right before Uplink shuts down.
    pub fn mark_shutdown_interrupted(&self) {
        let updated = {
            let mut inner = self.downloads.lock().unwrap_or_else(|e| e.into_inner());
            let Some(job) = inner
                .current
                .as_mut()
                .filter(|j| j.state == DownloadState::Running)
            else {
                return;
            };
            job.state = DownloadState::Failed;
            job.finished_at = Some(now_millis());
            job.error = Some("interrupted by Uplink shutdown".to_owned());
            let done = job.clone();
            inner.history.insert(0, done);
            inner.history.truncate(MAX_HISTORY);
            inner.cancel_tx = None;
            inner.lease = None;
            true
        };
        if updated {
            self.persist_latest();
        }
    }

    pub fn download_snapshot(&self) -> (Option<DownloadJob>, Vec<DownloadJob>) {
        let inner = self.downloads.lock().unwrap_or_else(|e| e.into_inner());
        (inner.current.clone(), inner.history.clone())
    }

    pub fn subscribe_downloads(&self) -> broadcast::Receiver<DownloadEvent> {
        self.events.subscribe()
    }

    pub fn subscriber_count(&self) -> usize {
        self.events.receiver_count()
    }

    pub fn cancel_download(&self, key: &str) -> Result<DownloadJob, CatalogError> {
        let inner = self.downloads.lock().unwrap_or_else(|e| e.into_inner());
        let Some(job) = inner
            .current
            .as_ref()
            .filter(|j| j.state == DownloadState::Running)
        else {
            return Err(CatalogError::Conflict(
                "no download is currently running".into(),
            ));
        };
        let snap = job.clone();
        if let Some(tx) = &inner.cancel_tx {
            let _ = tx.send(Some(key.to_owned()));
        }
        Ok(snap)
    }

    pub(super) fn push_download_line(&self, id: u64, line: String) {
        {
            let mut inner = self.downloads.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(job) = inner.current.as_mut().filter(|j| j.id == id) {
                if job.log.len() >= MAX_DOWNLOAD_LOG_LINES {
                    job.log.remove(0);
                }
                job.log.push(line.clone());
            }
        }
        let _ = self.events.send(DownloadEvent::Line { job: id, line });
    }

    pub(super) fn finish_download(
        &self,
        id: u64,
        state: DownloadState,
        error: Option<String>,
    ) -> Option<DownloadJob> {
        let snap = {
            let mut inner = self.downloads.lock().unwrap_or_else(|e| e.into_inner());
            let job = inner.current.as_mut().filter(|j| j.id == id)?;
            job.state = state;
            job.finished_at = Some(now_millis());
            job.error = error;
            let done = job.clone();
            inner.history.insert(0, done.clone());
            inner.history.truncate(MAX_HISTORY);
            inner.cancel_tx = None;
            inner.lease = None;
            done
        };
        self.persist_latest();
        let _ = self
            .events
            .send(DownloadEvent::State(Box::new(snap.clone())));
        Some(snap)
    }
}

pub(super) async fn audit_catalog(app: &App, event: &str, detail: Value) {
    let line = json!({
        "at": now_millis(),
        "event": event,
        "detail": detail,
    });
    app.record_audit("downloads", line).await;
}

/// Start an allowlisted `hf download` or `flare download` job.
pub async fn start_download(
    app: &Arc<App>,
    key: &str,
    req: DownloadRequest,
) -> Result<DownloadJob, CatalogError> {
    if !is_valid_hf_repo(&req.repository) {
        return Err(CatalogError::BadRequest(format!(
            "invalid Hugging Face repository '{}' (expected owner/name)",
            req.repository
        )));
    }
    if !is_valid_revision(&req.revision) {
        return Err(CatalogError::BadRequest(format!(
            "invalid revision '{}'",
            req.revision
        )));
    }
    let mode = match req.mode.as_deref().unwrap_or("hf") {
        "hf" => DownloadMode::Hf,
        "flare" => DownloadMode::Flare,
        other => {
            return Err(CatalogError::BadRequest(format!(
                "invalid download mode '{other}' (expected 'hf' or 'flare')"
            )));
        }
    };
    if mode == DownloadMode::Flare && !req.nodes.is_empty() {
        return start_core_push(
            app,
            key,
            CorePushRequest {
                core: req.repository,
                nodes: req.nodes,
                revision: Some(req.revision),
                roce_topology: req.roce_topology,
                roce_proxy: req.roce_proxy,
                transfer_streams: req.transfer_streams,
            },
        )
        .await;
    }
    let (target_kind, base_dir): (DownloadTarget, PathBuf) = if mode == DownloadMode::Flare {
        (
            DownloadTarget::FlareCache,
            CatalogConfig::flare_core_cache_dir(),
        )
    } else {
        let resolved_target = match req.target.as_deref() {
            Some("models") => DownloadTarget::Models,
            Some("cores") => DownloadTarget::Cores,
            Some(other) => {
                return Err(CatalogError::BadRequest(format!(
                    "invalid download target '{other}' (expected 'models' or 'cores')"
                )));
            }
            None => {
                if looks_like_flare_core_repo(&req.repository, &req.revision) {
                    DownloadTarget::Cores
                } else {
                    DownloadTarget::Models
                }
            }
        };
        let dir = if resolved_target == DownloadTarget::Cores {
            app.config.catalog.effective_cores_dir()
        } else {
            app.config.catalog.models_dir.clone()
        };
        (resolved_target, dir)
    };
    let dir_name = req.dir_name.unwrap_or_else(|| {
        if target_kind == DownloadTarget::Cores || mode == DownloadMode::Flare {
            core_dir_name(&req.repository, &req.revision)
        } else {
            default_dir_name(&req.repository)
        }
    });
    if !is_valid_dir_name(&dir_name) {
        return Err(CatalogError::BadRequest(format!(
            "invalid target directory name '{dir_name}'"
        )));
    }

    if let Some(expected) = req.expected_bytes
        && !req.force
        && let (_, Some(free)) = statvfs_bytes(&base_dir)
        && free < expected
    {
        return Err(CatalogError::Conflict(format!(
            "insufficient free space in {}: need {:.1} GiB, only {:.1} GiB available (pass force=true to override)",
            base_dir.display(),
            expected as f64 / (1024.0 * 1024.0 * 1024.0),
            free as f64 / (1024.0 * 1024.0 * 1024.0),
        )));
    }

    let target_dir = if mode == DownloadMode::Flare {
        base_dir
    } else {
        base_dir.join(&dir_name)
    };
    let (cancel_tx, cancel_rx) = watch::channel(None);
    let job = {
        let mut inner = app
            .catalog
            .downloads
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some(cur) = inner
            .current
            .as_ref()
            .filter(|j| j.state == DownloadState::Running)
        {
            return Err(CatalogError::Conflict(format!(
                "download job {} ({}) is already running",
                cur.id, cur.repository
            )));
        }
        let lease = app
            .fleet_lease
            .try_acquire("download", format!("download {}", req.repository))
            .map_err(|h| {
                CatalogError::Conflict(format!("fleet is busy: {} ({})", h.owner, h.reason))
            })?;
        inner.next_id += 1;
        let id = inner.next_id;
        let job = DownloadJob {
            id,
            state: DownloadState::Running,
            mode,
            target: target_kind,
            repository: req.repository,
            revision: req.revision,
            dir_name,
            target_dir,
            target_nodes: Vec::new(),
            roce_flag: None,
            roce_proxy: false,
            transfer_streams: None,
            source: req.source,
            warnings: Vec::new(),
            requested_by: key.to_owned(),
            started_at: now_millis(),
            finished_at: None,
            error: None,
            log: Vec::new(),
        };
        inner.current = Some(job.clone());
        inner.cancel_tx = Some(cancel_tx);
        inner.lease = Some(lease);
        job
    };
    app.catalog.persist_latest();
    let _ = app
        .catalog
        .events
        .send(DownloadEvent::State(Box::new(job.clone())));
    audit_catalog(
        app,
        "download_requested",
        json!({
            "job": job.id,
            "mode": job.mode,
            "target": job.target,
            "repository": job.repository,
            "revision": job.revision,
            "target_dir": job.target_dir,
            "key": key,
        }),
    )
    .await;

    let app_bg = app.clone();
    let job_bg = job.clone();
    tokio::spawn(run_download_job(app_bg, job_bg, cancel_rx));
    Ok(job)
}

/// Stage a prepared FLARE core (from Hugging Face `ORG/REPO` or from cold storage `/mnt/models/...`)
/// directly into target Sparks' local NVMe Orbit caches via `flare orbit push --to NODE,...`.
pub async fn start_core_push(
    app: &Arc<App>,
    key: &str,
    req: CorePushRequest,
) -> Result<DownloadJob, CatalogError> {
    let raw_core = req.core.trim();
    if raw_core.is_empty() || !crate::control::is_safe_token(raw_core, true) {
        return Err(CatalogError::BadRequest(format!(
            "invalid core reference '{raw_core}'"
        )));
    }
    if req.nodes.is_empty() {
        return Err(CatalogError::BadRequest(
            "nodes must name at least one target Spark node".into(),
        ));
    }
    let mut clean_nodes = Vec::with_capacity(req.nodes.len());
    for n in &req.nodes {
        let t = n.trim();
        if t.is_empty() || !crate::control::is_safe_token(t, false) {
            return Err(CatalogError::BadRequest(format!(
                "invalid target node name '{t}'"
            )));
        }
        if !clean_nodes.iter().any(|x: &String| x == t) {
            clean_nodes.push(t.to_owned());
        }
    }
    let revision = match req
        .revision
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        Some(rev) => {
            if !is_valid_revision(rev) {
                return Err(CatalogError::BadRequest(format!(
                    "invalid revision '{rev}'"
                )));
            }
            rev.to_owned()
        }
        None => String::new(),
    };
    if let Some(streams) = req.transfer_streams
        && !(1..=64).contains(&streams)
    {
        return Err(CatalogError::BadRequest(
            "transfer_streams must be in 1..=64".into(),
        ));
    }

    let (roce_flag, _transport, mut push_warnings) = crate::control::resolve_roce_transport(
        &app.config.topology,
        &clean_nodes,
        req.roce_topology.as_deref(),
    )
    .map_err(CatalogError::BadRequest)?;
    push_warnings.extend(crate::control::check_rdma_links_for_nodes(
        &app.store.live(),
        &clean_nodes,
    ));

    let dir_name = if revision.is_empty() {
        default_dir_name(raw_core)
    } else {
        core_dir_name(raw_core, &revision)
    };
    let (cancel_tx, cancel_rx) = watch::channel(None);
    let initial_log: Vec<String> = push_warnings
        .iter()
        .map(|w| format!("[chaldea warning] {w}"))
        .collect();
    let job = {
        let mut inner = app
            .catalog
            .downloads
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some(cur) = inner
            .current
            .as_ref()
            .filter(|j| j.state == DownloadState::Running)
        {
            return Err(CatalogError::Conflict(format!(
                "download/stage job {} ({}) is already running",
                cur.id, cur.repository
            )));
        }
        let lease = app
            .fleet_lease
            .try_acquire("download", format!("orbit push {raw_core}"))
            .map_err(|h| {
                CatalogError::Conflict(format!("fleet is busy: {} ({})", h.owner, h.reason))
            })?;
        inner.next_id += 1;
        let id = inner.next_id;
        let job = DownloadJob {
            id,
            state: DownloadState::Running,
            mode: DownloadMode::OrbitPush,
            target: DownloadTarget::OrbitNodes,
            repository: raw_core.to_owned(),
            revision,
            dir_name,
            target_dir: PathBuf::from(format!("orbit:{}", clean_nodes.join(","))),
            target_nodes: clean_nodes.clone(),
            roce_flag: roce_flag.map(str::to_owned),
            roce_proxy: req.roce_proxy.unwrap_or(false),
            transfer_streams: req.transfer_streams,
            source: Some("orbit_push".into()),
            warnings: push_warnings,
            requested_by: key.to_owned(),
            started_at: now_millis(),
            finished_at: None,
            error: None,
            log: initial_log,
        };
        inner.current = Some(job.clone());
        inner.cancel_tx = Some(cancel_tx);
        inner.lease = Some(lease);
        job
    };
    app.catalog.persist_latest();
    let _ = app
        .catalog
        .events
        .send(DownloadEvent::State(Box::new(job.clone())));
    audit_catalog(
        app,
        "core_push_requested",
        json!({
            "job": job.id,
            "core": job.repository,
            "revision": job.revision,
            "nodes": job.target_nodes,
            "roce_flag": job.roce_flag,
            "transfer_streams": job.transfer_streams,
            "key": key,
        }),
    )
    .await;

    let app_bg = app.clone();
    let job_bg = job.clone();
    tokio::spawn(run_download_job(app_bg, job_bg, cancel_rx));
    Ok(job)
}

pub(super) async fn run_download_job(
    app: Arc<App>,
    job: DownloadJob,
    mut cancel_rx: watch::Receiver<Option<String>>,
) {
    let (program_display, cmd) = match job.mode {
        DownloadMode::OrbitPush => {
            let mut c = Command::new(&app.flare.program);
            c.args([
                "orbit",
                "push",
                &job.repository,
                "--to",
                &job.target_nodes.join(","),
            ]);
            if let Some(flag) = &job.roce_flag {
                c.arg(flag);
            }
            if job.roce_proxy {
                c.arg("--roce-proxy");
            }
            if let Some(streams) = job.transfer_streams {
                c.args(["--transfer-streams", &streams.to_string()]);
            }
            if !job.revision.is_empty() {
                c.args(["--revision", &job.revision]);
            }
            c.envs(app.flare.environment.iter().cloned());
            (app.flare.program.display().to_string(), c)
        }
        DownloadMode::Flare => {
            let mut c = Command::new(&app.flare.program);
            c.args(["download", &job.repository, "--revision", &job.revision]);
            c.envs(app.flare.environment.iter().cloned());
            (app.flare.program.display().to_string(), c)
        }
        DownloadMode::Relocate => {
            unreachable!("relocate jobs execute through run_relocate_job")
        }
        DownloadMode::Hf => {
            if let Err(e) = tokio::fs::create_dir_all(&job.target_dir).await {
                let err = format!("cannot create {}: {e}", job.target_dir.display());
                if let Some(done) =
                    app.catalog
                        .finish_download(job.id, DownloadState::Failed, Some(err))
                {
                    audit_catalog(&app, "download_finished", json!(done)).await;
                }
                return;
            }
            let mut c = Command::new(&app.config.catalog.hf_program);
            c.args([
                "download",
                &job.repository,
                "--revision",
                &job.revision,
                "--local-dir",
            ])
            .arg(&job.target_dir);
            (app.config.catalog.hf_program.display().to_string(), c)
        }
    };

    let timeout = Duration::from_secs(app.config.catalog.timeout_seconds.max(60));
    let app_log = app.clone();
    let job_id = job.id;
    let (state, error) =
        match crate::proc_runner::run_streaming(cmd, timeout, Some(&mut cancel_rx), move |line| {
            app_log.catalog.push_download_line(job_id, line)
        })
        .await
        {
            Ok(crate::proc_runner::RunOutcome::Exited(st)) if st.success() => {
                (DownloadState::Succeeded, None)
            }
            Ok(crate::proc_runner::RunOutcome::Exited(st)) => (
                DownloadState::Failed,
                Some(format!("{} download exited with {st}", job.mode)),
            ),
            Ok(crate::proc_runner::RunOutcome::TimedOut) => (
                DownloadState::Failed,
                Some(format!("download timed out after {} s", timeout.as_secs())),
            ),
            Ok(crate::proc_runner::RunOutcome::Cancelled(by)) => {
                (DownloadState::Cancelled, Some(format!("cancelled by {by}")))
            }
            Err(e) => (
                DownloadState::Failed,
                Some(format!("cannot run {program_display}: {e}")),
            ),
        };

    if state == DownloadState::Succeeded
        && matches!(job.mode, DownloadMode::Flare | DownloadMode::OrbitPush)
    {
        app.invalidate_cores().await;
    }

    if state == DownloadState::Succeeded && job.mode == DownloadMode::Hf {
        let sidecar = DownloadSidecar {
            repository: job.repository.clone(),
            revision: job.revision.clone(),
            source: job.source.clone(),
            downloaded_at: now_millis(),
        };
        if let Ok(text) = serde_json::to_string_pretty(&sidecar) {
            let _ = tokio::fs::write(job.target_dir.join(SIDECAR_FILE), text).await;
        }
        // If a platform branch (e.g. `gb10`) omitted `publisher.json`, try fetching it from `main`
        // so `--publisher-keys <dir>/publisher.json` works offline out-of-the-box.
        let pub_path = job.target_dir.join("publisher.json");
        if job.target == DownloadTarget::Cores
            && job.revision != "main"
            && tokio::fs::metadata(&pub_path).await.is_err()
        {
            let url = format!(
                "https://huggingface.co/{}/raw/main/publisher.json",
                job.repository
            );
            if let Ok(raw) = fetch_text(&url).await
                && serde_json::from_str::<Value>(&raw)
                    .ok()
                    .is_some_and(|v| v.is_object())
                && tokio::fs::write(&pub_path, raw).await.is_ok()
            {
                app.catalog.push_download_line(
                    job.id,
                    "[chaldea] fetched publisher.json from main branch for offline trust verification".into(),
                );
            }
        }
    }

    if let Some(done) = app.catalog.finish_download(job.id, state, error) {
        audit_catalog(&app, "download_finished", json!(done)).await;
        if app.config.notify.on_download_complete && done.state != DownloadState::Cancelled {
            let (title, priority, tags, body) = if done.state == DownloadState::Succeeded {
                (
                    format!("Chaldea: downloaded {}", done.repository),
                    "default",
                    "white_check_mark",
                    format!(
                        "{} download of {} @ {} completed.",
                        done.mode, done.repository, done.revision
                    ),
                )
            } else {
                (
                    format!("Chaldea: download failed ({})", done.repository),
                    "high",
                    "warning",
                    format!(
                        "{} download of {} @ {} failed: {}",
                        done.mode,
                        done.repository,
                        done.revision,
                        done.error.as_deref().unwrap_or("unknown error")
                    ),
                )
            };
            let _ = crate::notify::send(&app.config.notify, &title, priority, tags, &body).await;
        }
    }
}

/// Safely delete a direct model subdirectory inside `catalog.models_dir` (default) or
/// `catalog.cores_dir` (`target = "cores"`).
pub async fn delete_local_model(
    app: &Arc<App>,
    key: &str,
    req: DeleteModelRequest,
) -> Result<Value, CatalogError> {
    if !is_valid_dir_name(&req.dir_name) {
        return Err(CatalogError::BadRequest(format!(
            "invalid model directory name '{}'",
            req.dir_name
        )));
    }
    let (target_kind, root_dir): (DownloadTarget, PathBuf) =
        match req.target.as_deref().unwrap_or("models") {
            "models" => (
                DownloadTarget::Models,
                app.config.catalog.models_dir.clone(),
            ),
            "cores" => (
                DownloadTarget::Cores,
                app.config.catalog.effective_cores_dir(),
            ),
            other => {
                return Err(CatalogError::BadRequest(format!(
                    "invalid delete target '{other}' (expected 'models' or 'cores')"
                )));
            }
        };
    let candidate = root_dir.join(&req.dir_name);
    let meta = tokio::fs::symlink_metadata(&candidate).await.map_err(|e| {
        if e.kind() == std::io::ErrorKind::NotFound {
            CatalogError::NotFound(format!(
                "{target_kind} directory '{}' not found in {}",
                req.dir_name,
                root_dir.display()
            ))
        } else {
            CatalogError::Internal(format!("cannot inspect {}: {e}", candidate.display()))
        }
    })?;
    if meta.file_type().is_symlink() || !meta.is_dir() {
        return Err(CatalogError::BadRequest(format!(
            "target must be a real directory inside {}",
            root_dir.display()
        )));
    }

    let canon_root = tokio::fs::canonicalize(&root_dir).await.map_err(|e| {
        CatalogError::Internal(format!("cannot resolve {}: {e}", root_dir.display()))
    })?;
    let canon_target = tokio::fs::canonicalize(&candidate)
        .await
        .map_err(|e| CatalogError::Internal(format!("cannot resolve target: {e}")))?;
    if canon_target.parent() != Some(canon_root.as_path()) {
        return Err(CatalogError::BadRequest(format!(
            "refusing to delete path outside {}",
            root_dir.display()
        )));
    }

    // Refuse if an active download is writing to this directory.
    if let (Some(cur), _) = app.catalog.download_snapshot()
        && cur.state == DownloadState::Running
    {
        let same_slot = cur.target == target_kind && cur.dir_name == req.dir_name;
        let same_canon = tokio::fs::canonicalize(&cur.target_dir)
            .await
            .ok()
            .is_some_and(|p| p == canon_target);
        if same_slot || same_canon {
            return Err(CatalogError::Conflict(format!(
                "cannot delete '{}': download job {} is currently writing to it",
                req.dir_name, cur.id
            )));
        }
    }

    // Refuse if a currently running Flare group (saved OR unsaved/ephemeral) uses this directory.
    // Fail closed if Orbit cannot be queried so we never delete an active model blind.
    // On `dry_run: true`, run every safety check without acquiring the mutating fleet lease.
    let _lease = if req.dry_run {
        None
    } else {
        Some(
            app.fleet_lease
                .try_acquire("delete", format!("delete {}", req.dir_name))
                .map_err(|h| {
                    CatalogError::Conflict(format!("fleet is busy: {} ({})", h.owner, h.reason))
                })?,
        )
    };
    let ls = app.ls().await.map_err(|e| {
        CatalogError::Conflict(format!(
            "cannot verify running groups before deleting '{}': {}",
            req.dir_name, e.0
        ))
    })?;
    check_dir_unused_by_running_groups(
        app,
        &ls,
        &req.dir_name,
        &candidate,
        &canon_target,
        "delete",
    )
    .await?;

    if req.dry_run {
        let path_for_scan = canon_target.clone();
        let (preview, fp) = tokio::task::spawn_blocking(move || {
            let preview = scan_dir_stats(&path_for_scan, DirWalkCap::Preview);
            let fp = compute_dir_fingerprint(&path_for_scan);
            (preview, fp)
        })
        .await
        .unwrap_or_default();
        let mut warnings = Vec::new();
        if let Some(holder) = app.fleet_lease.current() {
            warnings.push(format!(
                "fleet is currently busy: {} ({}); confirm will be blocked until it finishes",
                holder.owner, holder.reason
            ));
        }
        if preview.truncated {
            warnings.push(
                "directory walk hit preview entry/depth cap; byte total is a lower bound"
                    .to_owned(),
            );
        }
        if fp.incomplete {
            warnings.push(format!(
                "directory appears incomplete: {}",
                fp.incomplete_reasons.join("; ")
            ));
        }
        return Ok(json!({
            "dry_run": true,
            "action": "models_delete",
            "dir_name": req.dir_name,
            "target": target_kind,
            "path": canon_target,
            "would_free_bytes": preview.bytes,
            "file_count": preview.file_count,
            "weight_files": fp.weight_files,
            "sample_files": preview.sample_files,
            "fingerprint": fp.fingerprint,
            "truncated": preview.truncated,
            "warnings": warnings,
        }));
    }

    let path_for_size = canon_target.clone();
    let stats =
        tokio::task::spawn_blocking(move || scan_dir_stats(&path_for_size, DirWalkCap::Exact))
            .await
            .map_err(|e| CatalogError::Internal(format!("directory size scan failed: {e}")))?;
    let bytes = stats.bytes;

    if !req.confirm {
        return Err(CatalogError::BadRequest(format!(
            "pass confirm=true to delete '{}' ({:.2} GiB)",
            req.dir_name,
            bytes as f64 / (1024.0 * 1024.0 * 1024.0)
        )));
    }

    tokio::fs::remove_dir_all(&canon_target)
        .await
        .map_err(|e| {
            CatalogError::Internal(format!("cannot remove {}: {e}", canon_target.display()))
        })?;

    audit_catalog(
        app,
        "model_deleted",
        json!({
            "target": target_kind,
            "dir_name": req.dir_name,
            "path": canon_target,
            "freed_bytes": bytes,
            "truncated": stats.truncated,
            "key": key,
        }),
    )
    .await;

    Ok(json!({
        "deleted": req.dir_name,
        "target": target_kind,
        "path": canon_target,
        "freed_bytes": bytes,
        "truncated": stats.truncated,
    }))
}

pub fn download_event_to_json(ev: &DownloadEvent) -> (&'static str, Value) {
    match ev {
        DownloadEvent::Line { job, line } => ("line", json!({ "job": job, "line": line })),
        DownloadEvent::State(job) => ("state", json!(job)),
    }
}
