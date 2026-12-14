//! Managed single-node Ignition core build runner (`ignition` / `ignition-diffusion`),
//! durable job state (`state/ignition-job.json`), live SSE streaming, cancellation, and
//! per-recipe `--help` probing across local or SSH peer Sparks.

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::process::Command;
use tokio::sync::{broadcast, watch};

use super::ignition::{
    IgnitionCommandSpec, IgnitionKind, build_ignition_command, collect_node_candidates,
    validate_ignition_model_arg,
};
use super::*;

const MAX_IGNITION_LOG_LINES: usize = 800;
const MAX_IGNITION_HISTORY: usize = 10;
const IGNITION_HELP_TIMEOUT: Duration = Duration::from_secs(15);
const MAX_IGNITION_HELP_BYTES: usize = 64 * 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum IgnitionStateKind {
    Running,
    Succeeded,
    Failed,
    Cancelled,
}

impl IgnitionStateKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Running => "running",
            Self::Succeeded => "succeeded",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct IgnitionJob {
    pub id: u64,
    pub state: IgnitionStateKind,
    pub kind: IgnitionKind,
    pub binary: String,
    pub model: String,
    pub node: String,
    pub is_controller: bool,
    pub command: String,
    pub args: Vec<String>,
    pub requested_by: String,
    pub started_at: u64,
    pub finished_at: Option<u64>,
    pub error: Option<String>,
    #[serde(default)]
    pub log: Vec<String>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
struct PersistedIgnitions {
    #[serde(default)]
    next_id: u64,
    #[serde(default)]
    current: Option<IgnitionJob>,
    #[serde(default)]
    history: Vec<IgnitionJob>,
}

#[derive(Clone, Debug)]
pub enum IgnitionEvent {
    Line { job: u64, line: String },
    State(Box<IgnitionJob>),
}

#[derive(Default)]
struct IgnitionInner {
    next_id: u64,
    current: Option<IgnitionJob>,
    history: Vec<IgnitionJob>,
    cancel_tx: Option<watch::Sender<Option<String>>>,
}

pub struct IgnitionState {
    inner: Mutex<IgnitionInner>,
    shell: crate::util::JobShell<IgnitionEvent>,
    #[cfg(test)]
    bin_override: Mutex<Option<PathBuf>>,
}

impl Default for IgnitionState {
    fn default() -> Self {
        Self {
            inner: Mutex::new(IgnitionInner::default()),
            shell: crate::util::JobShell::new(None, 256),
            #[cfg(test)]
            bin_override: Mutex::new(None),
        }
    }
}

impl IgnitionState {
    /// Load any persisted Ignition build snapshot from `state_directory/ignition-job.json`.
    /// Any job that was `"running"` when Uplink exited is reconciled to `"failed"`.
    pub fn open(state_directory: &Path) -> Self {
        let persist_path = state_directory.join("ignition-job.json");
        let mut inner = IgnitionInner::default();

        if let Ok(raw) = std::fs::read_to_string(&persist_path) {
            match serde_json::from_str::<PersistedIgnitions>(&raw) {
                Ok(mut persisted) => {
                    let mut next_id = persisted.next_id;
                    if let Some(cur) = &persisted.current {
                        next_id = next_id.max(cur.id);
                    }
                    for h in &persisted.history {
                        next_id = next_id.max(h.id);
                    }
                    persisted.history.truncate(MAX_IGNITION_HISTORY);
                    let mut changed = false;
                    if let Some(cur) = persisted.current.as_mut()
                        && cur.state == IgnitionStateKind::Running
                    {
                        cur.state = IgnitionStateKind::Failed;
                        cur.finished_at = Some(now_millis());
                        cur.error =
                            Some("interrupted by Uplink restart before completion".to_owned());
                        if cur.log.len() >= MAX_IGNITION_LOG_LINES {
                            cur.log.remove(0);
                        }
                        cur.log.push(
                            "[chaldea] interrupted: Uplink restarted before Ignition build completed"
                                .to_owned(),
                        );
                        persisted.history.insert(0, cur.clone());
                        persisted.history.truncate(MAX_IGNITION_HISTORY);
                        changed = true;
                    }
                    inner.next_id = next_id;
                    inner.current = persisted.current;
                    inner.history = persisted.history;
                    if changed {
                        let snap = PersistedIgnitions {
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
                                "failed to persist reconciled ignition-job.json"
                            );
                        }
                    }
                }
                Err(err) => {
                    tracing::warn!(
                        path = %persist_path.display(),
                        error = %err,
                        "could not parse persisted ignition-job.json"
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
            inner: Mutex::new(inner),
            shell: crate::util::JobShell::new(Some(persist_path), 256),
            #[cfg(test)]
            bin_override: Mutex::new(None),
        }
    }

    #[cfg(test)]
    pub fn set_bin_override_for_test(&self, path: PathBuf) {
        *self.bin_override.lock().unwrap_or_else(|e| e.into_inner()) = Some(path);
    }

    fn test_bin_override(&self) -> Option<PathBuf> {
        #[cfg(test)]
        {
            self.bin_override
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clone()
        }
        #[cfg(not(test))]
        {
            None
        }
    }

    fn persist_latest(&self) {
        self.shell.persist("ignition-job.json", || {
            let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            Some(PersistedIgnitions {
                next_id: inner.next_id,
                current: inner.current.clone(),
                history: inner.history.clone(),
            })
        });
    }

    pub fn mark_shutdown_interrupted(&self) {
        let updated = {
            let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            let snap = if let Some(cur) = inner.current.as_mut()
                && cur.state == IgnitionStateKind::Running
            {
                cur.state = IgnitionStateKind::Failed;
                cur.finished_at = Some(now_millis());
                cur.error = Some("interrupted by Uplink shutdown before completion".to_owned());
                if cur.log.len() >= MAX_IGNITION_LOG_LINES {
                    cur.log.remove(0);
                }
                cur.log
                    .push("[chaldea] interrupted: Uplink shutting down".to_owned());
                Some(cur.clone())
            } else {
                None
            };
            if let Some(snap) = snap {
                if let Some(tx) = inner.cancel_tx.take() {
                    let _ = tx.send(Some("uplink-shutdown".to_owned()));
                }
                inner.history.insert(0, snap.clone());
                inner.history.truncate(MAX_IGNITION_HISTORY);
                Some(snap)
            } else {
                None
            }
        };
        if let Some(job) = updated {
            self.persist_latest();
            self.shell.emit(IgnitionEvent::State(Box::new(job)));
        }
    }

    pub fn snapshot(&self) -> (Option<IgnitionJob>, Vec<IgnitionJob>) {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        (inner.current.clone(), inner.history.clone())
    }

    /// Return the Spark node currently executing an Ignition build, if any.
    pub fn active_node(&self) -> Option<String> {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner
            .current
            .as_ref()
            .filter(|j| j.state == IgnitionStateKind::Running)
            .map(|j| j.node.clone())
    }

    pub fn subscribe(&self) -> broadcast::Receiver<IgnitionEvent> {
        self.shell.subscribe()
    }

    fn push_line(&self, job_id: u64, line: String) {
        {
            let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(cur) = inner.current.as_mut()
                && cur.id == job_id
            {
                if cur.log.len() >= MAX_IGNITION_LOG_LINES {
                    cur.log.remove(0);
                }
                cur.log.push(line.clone());
            }
        }
        self.shell.emit(IgnitionEvent::Line { job: job_id, line });
    }

    fn finish(
        &self,
        job_id: u64,
        state: IgnitionStateKind,
        error: Option<String>,
    ) -> Option<IgnitionJob> {
        let finished = {
            let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            inner.cancel_tx = None;
            let cur = inner.current.as_mut()?;
            if cur.id != job_id || cur.state != IgnitionStateKind::Running {
                return None;
            }
            cur.state = state;
            cur.finished_at = Some(now_millis());
            cur.error = error;
            let snap = cur.clone();
            inner.history.insert(0, snap.clone());
            inner.history.truncate(MAX_IGNITION_HISTORY);
            Some(snap)
        };
        if let Some(job) = finished.clone() {
            self.persist_latest();
            self.shell.emit(IgnitionEvent::State(Box::new(job)));
        }
        finished
    }

    pub fn cancel(&self, key: &str) -> Result<IgnitionJob, CatalogError> {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let Some(cur) = inner.current.as_ref() else {
            return Err(CatalogError::Conflict(
                "no Ignition build is currently running".into(),
            ));
        };
        if cur.state != IgnitionStateKind::Running {
            return Err(CatalogError::Conflict(
                "no Ignition build is currently running".into(),
            ));
        }
        if let Some(tx) = inner.cancel_tx.as_ref() {
            let _ = tx.send(Some(key.to_owned()));
        }
        Ok(cur.clone())
    }
}

pub fn ignition_event_to_json(ev: &IgnitionEvent) -> (&'static str, Value) {
    match ev {
        IgnitionEvent::Line { job, line } => ("line", json!({ "job": job, "line": line })),
        IgnitionEvent::State(job) => ("state", json!(job)),
    }
}

// ---- Requests & Responses ----------------------------------------------------------------------

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IgnitionBuildRequest {
    /// Target Spark node to run Ignition on (saves the compiled core directly into that node's
    /// `~/.cache/flare/cores`). Defaults to the controller node when omitted.
    #[serde(default)]
    pub node: Option<String>,
    /// Structured Ignition export arguments (flattened so clients pass `model`, `kind`,
    /// `max_concurrency`, `extra_args`, etc. at the top level).
    #[serde(flatten)]
    pub spec: IgnitionCommandSpec,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IgnitionHelpQuery {
    /// Recipe alias, `org/repo[@rev]`, or local checkpoint dir under `models_dir`.
    pub model: String,
    /// `"llm"` (default) or `"diffusion"`.
    #[serde(default)]
    pub kind: Option<IgnitionKind>,
    /// Optional target Spark node to run `--help` on (defaults to local controller).
    #[serde(default)]
    pub node: Option<String>,
}

#[derive(Clone, Debug, Serialize)]
pub struct IgnitionHelpResponse {
    pub binary: String,
    pub node: String,
    pub command: String,
    pub output: String,
    pub truncated: bool,
}

// ---- Local & Remote Binary Resolution ----------------------------------------------------------

fn expand_tilde_local(raw: &str) -> PathBuf {
    if let Some(rest) = raw.strip_prefix("~/")
        && let Ok(home) = std::env::var("HOME")
    {
        return PathBuf::from(home).join(rest);
    }
    PathBuf::from(raw)
}

fn recipes_dir_for_kind(app: &App, kind: IgnitionKind) -> String {
    let settings = app.flare_update.settings();
    match kind {
        IgnitionKind::Llm => settings.recipes_dir,
        IgnitionKind::Diffusion => settings.diffusion_recipes_dir,
    }
}

fn resolve_local_ignition_binary(app: &App, kind: IgnitionKind) -> PathBuf {
    if let Some(override_bin) = app.catalog.ignition.test_bin_override() {
        return override_bin;
    }
    let bin = kind.binary_name();
    if let Ok(home) = std::env::var("HOME") {
        let local_bin = PathBuf::from(&home).join(".local/bin").join(bin);
        if local_bin.is_file() {
            return local_bin;
        }
    }
    let venv_bin = expand_tilde_local(&recipes_dir_for_kind(app, kind))
        .join(".venv/bin")
        .join(bin);
    if venv_bin.is_file() {
        return venv_bin;
    }
    PathBuf::from(bin)
}

/// Build a shell-safe remote POSIX snippet that resolves `~/.local/bin/<bin>`, then
/// `<recipes_dir>/.venv/bin/<bin>`, then `PATH`, and `exec`s it directly with quoted argv.
/// Using `exec` ensures closing the `ssh -tt` PTY delivers `SIGHUP` straight to Ignition.
pub(super) fn build_remote_ignition_cmdline(
    kind: IgnitionKind,
    recipes_dir: &str,
    args: &[String],
) -> String {
    let bin = kind.binary_name();
    let venv_expr = if let Some(rest) = recipes_dir.strip_prefix("~/") {
        format!(
            "\"$HOME/{}\"",
            format!("{rest}/.venv/bin/{bin}").replace('"', "\\\"")
        )
    } else {
        crate::util::shell_quote(&format!("{recipes_dir}/.venv/bin/{bin}"))
    };
    let quoted_args = crate::util::shell_join(args);
    let inner = format!(
        "if [ -x \"$HOME/.local/bin/{bin}\" ]; then BIN=\"$HOME/.local/bin/{bin}\"; \
         elif [ -x {venv_expr} ]; then BIN={venv_expr}; \
         elif command -v {bin} >/dev/null 2>&1; then BIN=\"$(command -v {bin})\"; \
         else echo \"[chaldea] {bin} not found on $(hostname -s) (checked ~/.local/bin/{bin} and {recipes_dir}/.venv/bin/{bin})\" >&2; exit 127; fi; \
         exec \"$BIN\" {quoted_args}"
    );
    format!("bash -lc {}", crate::util::shell_quote(&inner))
}

async fn resolve_target_node(
    app: &App,
    requested: Option<&str>,
) -> Result<(String, bool), CatalogError> {
    let candidates = collect_node_candidates(app).await;
    let node_name = match requested.map(str::trim).filter(|s| !s.is_empty()) {
        Some(n) => {
            if !candidates.iter().any(|c| c.name == n) {
                let known: Vec<&str> = candidates.iter().map(|c| c.name.as_str()).collect();
                return Err(CatalogError::BadRequest(format!(
                    "unknown cluster node '{n}' (known nodes: {})",
                    known.join(", ")
                )));
            }
            n.to_owned()
        }
        None => candidates
            .iter()
            .find(|c| c.is_controller)
            .or_else(|| candidates.first())
            .map(|c| c.name.clone())
            .unwrap_or_else(crate::sys::hostname_short),
    };
    let is_controller = crate::sys::is_local_node(&node_name);
    Ok((node_name, is_controller))
}

// ---- 16.3: Recipe `--help` Probe ---------------------------------------------------------------

/// Run `<ignition|ignition-diffusion> export <MODEL> --help` on the selected Spark node so the
/// operator can inspect that exact recipe's supported options, defaults, and limits inline.
pub async fn probe_ignition_recipe_help(
    app: &App,
    query: IgnitionHelpQuery,
) -> Result<IgnitionHelpResponse, CatalogError> {
    let kind = query.kind.unwrap_or(IgnitionKind::Llm);
    let model = validate_ignition_model_arg(&query.model, Some(&app.config.catalog.models_dir))
        .map_err(CatalogError::BadRequest)?;
    let (node, is_controller) = resolve_target_node(app, query.node.as_deref()).await?;

    let args = vec!["export".to_owned(), model, "--help".to_owned()];
    let display_cmd = {
        let mut v = vec![kind.binary_name().to_owned()];
        v.extend(args.iter().cloned());
        crate::util::shell_join(&v)
    };

    let (ok, output) = if is_controller {
        let bin = resolve_local_ignition_binary(app, kind);
        let mut cmd = Command::new(&bin);
        cmd.args(&args);
        run_bounded_help_cmd(cmd).await?
    } else {
        let orbit_addrs = crate::ssh::load_orbit_addresses(None);
        let targets = crate::ssh::candidate_targets(&node, &app.config.ssh, &orbit_addrs);
        if targets.is_empty() {
            return Err(CatalogError::BadRequest(format!(
                "no SSH target resolved for node '{node}'"
            )));
        }
        let recipes_dir = recipes_dir_for_kind(app, kind);
        let remote_cmdline = build_remote_ignition_cmdline(kind, &recipes_dir, &args);
        let mut last = None;
        for target in &targets {
            let cmd = crate::ssh::build_peer_ssh_command(target, &remote_cmdline, 10, false);
            match run_bounded_help_cmd(cmd).await {
                Ok((true, out)) => {
                    last = Some(Ok((true, out)));
                    break;
                }
                Ok((false, out)) => {
                    last = Some(Ok((false, out)));
                }
                Err(err) => {
                    last = Some(Err(err));
                }
            }
        }
        last.unwrap_or_else(|| Err(CatalogError::Internal("SSH help probe failed".into())))?
    };

    let truncated = output.len() >= MAX_IGNITION_HELP_BYTES;
    if !ok {
        return Err(CatalogError::BadRequest(format!(
            "failed to query `{display_cmd}` on {node}: {}",
            output.trim()
        )));
    }
    Ok(IgnitionHelpResponse {
        binary: kind.binary_name().to_owned(),
        node,
        command: display_cmd,
        output,
        truncated,
    })
}

async fn run_bounded_help_cmd(cmd: Command) -> Result<(bool, String), CatalogError> {
    let buf = Arc::new(Mutex::new(String::new()));
    let buf_sink = buf.clone();
    let outcome =
        crate::proc_runner::run_streaming(cmd, IGNITION_HELP_TIMEOUT, None, move |line| {
            let mut s = buf_sink.lock().unwrap_or_else(|e| e.into_inner());
            if s.len() < MAX_IGNITION_HELP_BYTES {
                let remaining = MAX_IGNITION_HELP_BYTES.saturating_sub(s.len());
                if line.len() < remaining {
                    s.push_str(&line);
                    s.push('\n');
                } else {
                    let take = line.floor_char_boundary(remaining);
                    s.push_str(&line[..take]);
                }
            }
        })
        .await
        .map_err(|e| CatalogError::Internal(format!("failed to run ignition --help: {e}")))?;

    let text = buf.lock().unwrap_or_else(|e| e.into_inner()).clone();
    match outcome {
        crate::proc_runner::RunOutcome::Exited(st) => Ok((st.success(), text)),
        crate::proc_runner::RunOutcome::TimedOut => Err(CatalogError::Internal(format!(
            "ignition --help timed out after {}s",
            IGNITION_HELP_TIMEOUT.as_secs()
        ))),
        crate::proc_runner::RunOutcome::Cancelled(_) => {
            Err(CatalogError::Internal("ignition --help cancelled".into()))
        }
    }
}

// ---- 16.3: Managed Single-Node Ignition Build Runner -------------------------------------------

/// Start a managed single-node Ignition core build on `req.node` (defaults to controller).
pub async fn start_ignition_build(
    app: &Arc<App>,
    key: &str,
    req: IgnitionBuildRequest,
) -> Result<IgnitionJob, CatalogError> {
    if app.ups.is_outage_blocking() {
        return Err(CatalogError::Conflict(
            "UPS power outage is active; Ignition builds are blocked until utility power returns"
                .into(),
        ));
    }
    if let Some(holder) = app.fleet_lease.current() {
        return Err(CatalogError::Conflict(format!(
            "cannot start Ignition build while '{}' holds the fleet lease ({})",
            holder.owner, holder.reason
        )));
    }
    if let Some(op) = app.control.running() {
        return Err(CatalogError::Conflict(format!(
            "cannot start Ignition build while cluster operation '{}' on '{}' is running",
            op.kind, op.group
        )));
    }

    let built = build_ignition_command(&req.spec, Some(&app.config.catalog.models_dir))
        .map_err(CatalogError::BadRequest)?;
    let kind = req.spec.kind.unwrap_or(IgnitionKind::Llm);
    let (node, is_controller) = resolve_target_node(app, req.node.as_deref()).await?;

    // Verify target node itself has no running Flare group (other Sparks may continue serving!).
    app.invalidate().await;
    if let Ok(ls) = app.ls().await {
        let busy_here: Vec<String> = ls
            .nodes
            .iter()
            .find(|n| n.name == node)
            .map(|n| {
                n.groups
                    .iter()
                    .filter(|g| g.running && !g.name.is_empty())
                    .map(|g| g.name.clone())
                    .collect()
            })
            .unwrap_or_default();
        if !busy_here.is_empty() {
            return Err(CatalogError::Conflict(format!(
                "node '{node}' is currently serving group(s): {}. Stop or switch them off '{node}' before running Ignition.",
                busy_here.join(", ")
            )));
        }
    }

    let (cancel_tx, cancel_rx) = watch::channel(None);
    let job = {
        let mut inner = app
            .catalog
            .ignition
            .inner
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some(cur) = &inner.current
            && cur.state == IgnitionStateKind::Running
        {
            return Err(CatalogError::Conflict(format!(
                "Ignition job #{} is already running on '{}' ({})",
                cur.id, cur.node, cur.model
            )));
        }
        inner.next_id += 1;
        let id = inner.next_id;
        let job = IgnitionJob {
            id,
            state: IgnitionStateKind::Running,
            kind,
            binary: built.binary.to_owned(),
            model: req.spec.model.trim().to_owned(),
            node: node.clone(),
            is_controller,
            command: built.display.clone(),
            args: built.args.clone(),
            requested_by: key.to_owned(),
            started_at: now_millis(),
            finished_at: None,
            error: None,
            log: vec![format!(
                "[chaldea] starting Ignition build #{id} on {node}: {}",
                built.display
            )],
        };
        inner.current = Some(job.clone());
        inner.cancel_tx = Some(cancel_tx);
        job
    };

    app.catalog.ignition.persist_latest();
    app.catalog
        .ignition
        .shell
        .emit(IgnitionEvent::State(Box::new(job.clone())));
    app.record_audit(
        "catalog",
        json!({
            "event": "ignition_started",
            "job": job.id,
            "node": job.node,
            "kind": job.kind,
            "model": job.model,
            "command": job.command,
            "key": key,
        }),
    )
    .await;

    let app_bg = app.clone();
    let job_bg = job.clone();
    tokio::spawn(async move {
        run_ignition_job(app_bg, job_bg, cancel_rx).await;
    });

    Ok(job)
}

async fn run_ignition_job(
    app: Arc<App>,
    job: IgnitionJob,
    mut cancel_rx: watch::Receiver<Option<String>>,
) {
    let timeout = Duration::from_secs(app.config.catalog.timeout_seconds.max(3600));
    let job_id = job.id;

    let (final_state, final_error) = if job.is_controller {
        let bin = resolve_local_ignition_binary(&app, job.kind);
        app.catalog
            .ignition
            .push_line(job_id, format!("[chaldea] local binary: {}", bin.display()));
        let mut cmd = Command::new(&bin);
        cmd.args(&job.args);
        let app_log = app.clone();
        match crate::proc_runner::run_streaming(cmd, timeout, Some(&mut cancel_rx), move |line| {
            app_log.catalog.ignition.push_line(job_id, line);
        })
        .await
        {
            Ok(crate::proc_runner::RunOutcome::Exited(st)) if st.success() => {
                (IgnitionStateKind::Succeeded, None)
            }
            Ok(crate::proc_runner::RunOutcome::Exited(st)) => (
                IgnitionStateKind::Failed,
                Some(format!("{} exited with status {:?}", job.binary, st.code())),
            ),
            Ok(crate::proc_runner::RunOutcome::TimedOut) => (
                IgnitionStateKind::Failed,
                Some(format!(
                    "{} timed out after {}s",
                    job.binary,
                    timeout.as_secs()
                )),
            ),
            Ok(crate::proc_runner::RunOutcome::Cancelled(by)) => {
                app.catalog
                    .ignition
                    .push_line(job_id, format!("[chaldea] cancelled by {by}"));
                (
                    IgnitionStateKind::Cancelled,
                    Some(format!("cancelled by {by}")),
                )
            }
            Err(err) => (
                IgnitionStateKind::Failed,
                Some(format!("cannot start {}: {err}", bin.display())),
            ),
        }
    } else {
        let orbit_addrs = crate::ssh::load_orbit_addresses(None);
        let targets = crate::ssh::candidate_targets(&job.node, &app.config.ssh, &orbit_addrs);
        if targets.is_empty() {
            (
                IgnitionStateKind::Failed,
                Some(format!("no SSH target resolved for node '{}'", job.node)),
            )
        } else {
            let recipes_dir = recipes_dir_for_kind(&app, job.kind);
            let remote_cmdline = build_remote_ignition_cmdline(job.kind, &recipes_dir, &job.args);
            let mut result = (
                IgnitionStateKind::Failed,
                Some("SSH Ignition build failed".to_owned()),
            );
            for (idx, target) in targets.iter().enumerate() {
                if cancel_rx.borrow().is_some() {
                    let by = cancel_rx
                        .borrow()
                        .clone()
                        .unwrap_or_else(|| "operator".to_owned());
                    result = (
                        IgnitionStateKind::Cancelled,
                        Some(format!("cancelled by {by}")),
                    );
                    break;
                }
                app.catalog.ignition.push_line(
                    job_id,
                    if idx == 0 {
                        format!("[chaldea] running on {} via ssh {target}", job.node)
                    } else {
                        format!(
                            "[chaldea] retrying {} via fallback ssh target {target}",
                            job.node
                        )
                    },
                );
                let cmd = crate::ssh::build_peer_ssh_command(target, &remote_cmdline, 10, true);
                let app_log = app.clone();
                match crate::proc_runner::run_streaming(
                    cmd,
                    timeout,
                    Some(&mut cancel_rx),
                    move |line| {
                        app_log.catalog.ignition.push_line(job_id, line);
                    },
                )
                .await
                {
                    Ok(crate::proc_runner::RunOutcome::Exited(st)) if st.success() => {
                        result = (IgnitionStateKind::Succeeded, None);
                        break;
                    }
                    Ok(crate::proc_runner::RunOutcome::Exited(st)) => {
                        if st.code() == Some(255) && idx + 1 < targets.len() {
                            result = (
                                IgnitionStateKind::Failed,
                                Some(format!("ssh to {target} exited 255")),
                            );
                            continue;
                        }
                        result = (
                            IgnitionStateKind::Failed,
                            Some(format!(
                                "{} on {} exited with status {:?}",
                                job.binary,
                                job.node,
                                st.code()
                            )),
                        );
                        break;
                    }
                    Ok(crate::proc_runner::RunOutcome::TimedOut) => {
                        result = (
                            IgnitionStateKind::Failed,
                            Some(format!(
                                "{} on {} timed out after {}s",
                                job.binary,
                                job.node,
                                timeout.as_secs()
                            )),
                        );
                        break;
                    }
                    Ok(crate::proc_runner::RunOutcome::Cancelled(by)) => {
                        app.catalog
                            .ignition
                            .push_line(job_id, format!("[chaldea] cancelled by {by}"));
                        result = (
                            IgnitionStateKind::Cancelled,
                            Some(format!("cancelled by {by}")),
                        );
                        break;
                    }
                    Err(crate::proc_runner::RunError::Spawn(msg)) if idx + 1 < targets.len() => {
                        result = (
                            IgnitionStateKind::Failed,
                            Some(format!("cannot spawn ssh to {target}: {msg}")),
                        );
                        continue;
                    }
                    Err(err) => {
                        result = (
                            IgnitionStateKind::Failed,
                            Some(format!("cannot run {} on {}: {err}", job.binary, job.node)),
                        );
                        break;
                    }
                }
            }
            result
        }
    };

    if final_state == IgnitionStateKind::Succeeded {
        app.catalog.ignition.push_line(
            job_id,
            format!(
                "[chaldea] Ignition build #{job_id} succeeded on {} — refreshing core inventory",
                job.node
            ),
        );
        app.invalidate().await;
        app.invalidate_cores().await;
        *app.catalog.core_cache.lock().await = None;
    }

    if let Some(done) = app
        .catalog
        .ignition
        .finish(job_id, final_state, final_error.clone())
    {
        app.record_audit(
            "catalog",
            json!({
                "event": format!("ignition_{}", done.state.as_str()),
                "job": done.id,
                "node": done.node,
                "kind": done.kind,
                "model": done.model,
                "error": done.error,
                "key": done.requested_by,
            }),
        )
        .await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn remote_ignition_cmdline_uses_exec_and_shell_quotes_args() {
        let cmd = build_remote_ignition_cmdline(
            IgnitionKind::Llm,
            "~/data/projects/hyperflare-recipes",
            &[
                "export".into(),
                "qwen3.8-27b".into(),
                "--gpus".into(),
                "0".into(),
                "--verbose".into(),
            ],
        );
        assert!(cmd.starts_with("bash -lc "));
        assert!(cmd.contains("exec \"$BIN\""));
        assert!(cmd.contains(".local/bin/ignition"));
        assert!(cmd.contains("data/projects/hyperflare-recipes/.venv/bin/ignition"));
    }

    #[test]
    fn ignition_state_reconciles_interrupted_job_on_restart() {
        let dir = std::env::temp_dir().join(format!(
            "chaldea-ign-restart-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let running = PersistedIgnitions {
            next_id: 3,
            current: Some(IgnitionJob {
                id: 3,
                state: IgnitionStateKind::Running,
                kind: IgnitionKind::Llm,
                binary: "ignition".into(),
                model: "qwen3.8-27b".into(),
                node: "spark-3".into(),
                is_controller: false,
                command: "ignition export qwen3.8-27b --gpus 0".into(),
                args: vec!["export".into(), "qwen3.8-27b".into()],
                requested_by: "ops".into(),
                started_at: 1000,
                finished_at: None,
                error: None,
                log: vec![],
            }),
            history: vec![],
        };
        crate::config::write_atomic_json_0600(&dir.join("ignition-job.json"), &running).unwrap();

        let reopened = IgnitionState::open(&dir);
        let (cur, hist) = reopened.snapshot();
        let cur = cur.expect("reconciled job");
        assert_eq!(cur.state, IgnitionStateKind::Failed);
        assert!(cur.finished_at.is_some());
        assert_eq!(hist.len(), 1);
        assert!(reopened.active_node().is_none());

        let _ = std::fs::remove_dir_all(&dir);
    }
}
