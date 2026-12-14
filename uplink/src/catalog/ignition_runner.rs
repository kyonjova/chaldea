//! Managed single-node Ignition core build runner (`ignition` / `ignition-diffusion`),
//! durable job state (`state/ignition-job.json` via [`PersistedJobSlot`]), live SSE streaming,
//! cancellation, and per-recipe `--help` probing across local or SSH peer Sparks.

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::process::Command;
use tokio::sync::{Semaphore, broadcast, watch};

use super::ignition::{
    IgnitionCommandSpec, IgnitionKind, build_ignition_command, collect_node_candidates,
    validate_ignition_model_arg,
};
use super::*;

const MAX_IGNITION_LOG_LINES: usize = 800;
const MAX_IGNITION_HISTORY: usize = 10;
const IGNITION_HELP_TIMEOUT: Duration = Duration::from_secs(15);
const MAX_IGNITION_HELP_BYTES: usize = 64 * 1024;
const MAX_CONCURRENT_HELP_PROBES: usize = 2;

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

impl TrackedJob for IgnitionJob {
    fn id(&self) -> u64 {
        self.id
    }
    fn is_running(&self) -> bool {
        self.state == IgnitionStateKind::Running
    }
    fn log_mut(&mut self) -> &mut Vec<String> {
        &mut self.log
    }
    fn mark_interrupted(&mut self, reason: &str, log_line: &str) {
        self.state = IgnitionStateKind::Failed;
        self.finished_at = Some(now_millis());
        self.error = Some(reason.to_owned());
        self.log.push(log_line.to_owned());
    }
}

pub type IgnitionEvent = JobSlotEvent<IgnitionJob>;

pub struct IgnitionState {
    slot: PersistedJobSlot<IgnitionJob>,
    help_slots: Arc<Semaphore>,
    #[cfg(test)]
    bin_override: Mutex<Option<PathBuf>>,
}

impl Default for IgnitionState {
    fn default() -> Self {
        Self {
            slot: PersistedJobSlot::memory(
                "ignition-job.json",
                MAX_IGNITION_LOG_LINES,
                MAX_IGNITION_HISTORY,
            ),
            help_slots: Arc::new(Semaphore::new(MAX_CONCURRENT_HELP_PROBES)),
            #[cfg(test)]
            bin_override: Mutex::new(None),
        }
    }
}

impl IgnitionState {
    /// Load any persisted Ignition build snapshot from `state_directory/ignition-job.json`.
    pub fn open(state_directory: &Path) -> Self {
        Self {
            slot: PersistedJobSlot::open(
                state_directory,
                "ignition-job.json",
                MAX_IGNITION_LOG_LINES,
                MAX_IGNITION_HISTORY,
                "[chaldea] interrupted: Uplink restarted before Ignition build completed",
            ),
            help_slots: Arc::new(Semaphore::new(MAX_CONCURRENT_HELP_PROBES)),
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

    pub fn mark_shutdown_interrupted(&self) {
        self.slot.mark_shutdown_interrupted(
            "interrupted by Uplink shutdown before completion",
            "[chaldea] interrupted: Uplink shutting down",
        );
    }

    pub fn snapshot(&self) -> (Option<IgnitionJob>, Vec<IgnitionJob>) {
        self.slot.snapshot()
    }

    pub fn current(&self) -> Option<IgnitionJob> {
        self.slot.current()
    }

    /// Return the Spark node currently executing an Ignition build, if any.
    pub fn active_node(&self) -> Option<String> {
        self.slot
            .current()
            .filter(|j| j.state == IgnitionStateKind::Running)
            .map(|j| j.node)
    }

    pub fn subscribe(&self) -> broadcast::Receiver<IgnitionEvent> {
        self.slot.subscribe()
    }

    pub fn subscriber_count(&self) -> usize {
        self.slot.subscriber_count()
    }

    pub fn cancel(&self, key: &str) -> Result<IgnitionJob, CatalogError> {
        self.slot
            .cancel(key, "no Ignition build is currently running")
    }

    #[cfg(test)]
    pub(crate) fn help_semaphore(&self) -> &Arc<tokio::sync::Semaphore> {
        &self.help_slots
    }
}

pub fn ignition_event_to_json(ev: &IgnitionEvent) -> (&'static str, Value) {
    job_slot_event_to_json(ev)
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

// ---- Unified Local & Peer SSH Execution (`run_on_spark`) ---------------------------------------

fn expand_tilde_local(raw: &str) -> PathBuf {
    if raw == "~"
        && let Some(home) = crate::util::home_dir_opt()
    {
        return home;
    }
    if let Some(rest) = raw.strip_prefix("~/")
        && let Some(home) = crate::util::home_dir_opt()
    {
        return home.join(rest);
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
    if let Some(home) = crate::util::home_dir_opt() {
        let local_bin = home.join(".local/bin").join(bin);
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

/// Build a shell-safe remote POSIX command using a **constant** script and single-quoted
/// positional parameters (`$1` = binary name, `$2` = recipes_dir, `"$@"` = argv).
/// No untrusted or config-supplied string is ever interpolated into shell syntax, and `exec`
/// ensures closing the `ssh -tt` PTY delivers `SIGHUP` straight to Ignition.
pub(super) fn build_remote_ignition_cmdline(
    kind: IgnitionKind,
    recipes_dir: &str,
    args: &[String],
) -> String {
    const SCRIPT: &str = r#"bin="$1"; rdir="$2"; shift 2;
case "$rdir" in
  "~") venv="$HOME/.venv/bin/$bin" ;;
  "~/"*) venv="$HOME/${rdir#~/}/.venv/bin/$bin" ;;
  *) venv="$rdir/.venv/bin/$bin" ;;
esac
if [ -x "$HOME/.local/bin/$bin" ]; then BIN="$HOME/.local/bin/$bin";
elif [ -x "$venv" ]; then BIN="$venv";
elif command -v "$bin" >/dev/null 2>&1; then BIN="$(command -v "$bin")";
else printf '[chaldea] %s not found on %s (checked ~/.local/bin/%s and %s)\n' "$bin" "$(hostname -s)" "$bin" "$venv" >&2; exit 127; fi;
exec "$BIN" "$@""#;

    let mut words = Vec::with_capacity(args.len() + 6);
    words.push("bash".to_owned());
    words.push("-lc".to_owned());
    words.push(SCRIPT.to_owned());
    words.push("_".to_owned());
    words.push(kind.binary_name().to_owned());
    words.push(recipes_dir.to_owned());
    words.extend(args.iter().cloned());
    crate::util::shell_join(&words)
}

enum SparkRunOutcome {
    Succeeded,
    Failed(String),
    Cancelled(String),
}

/// Execute `kind` with `args` either directly on the controller or over SSH on a peer Spark,
/// retrying fallback SSH targets strictly on transport failures (`exit 255` or `RunError::Spawn`).
#[allow(clippy::too_many_arguments)]
async fn run_on_spark<F>(
    app: &App,
    node: &str,
    is_controller: bool,
    kind: IgnitionKind,
    args: &[String],
    timeout: Duration,
    allocate_pty: bool,
    mut cancel_rx: Option<&mut watch::Receiver<Option<String>>>,
    on_line: F,
) -> SparkRunOutcome
where
    F: Fn(String) + Send + Sync + Clone + 'static,
{
    let bin_name = kind.binary_name();
    if is_controller {
        let bin = resolve_local_ignition_binary(app, kind);
        if allocate_pty {
            on_line(format!("[chaldea] local binary: {}", bin.display()));
        }
        let mut cmd = Command::new(&bin);
        cmd.args(args);
        return match crate::proc_runner::run_streaming(cmd, timeout, cancel_rx, on_line).await {
            Ok(crate::proc_runner::RunOutcome::Exited(st)) if st.success() => {
                SparkRunOutcome::Succeeded
            }
            Ok(crate::proc_runner::RunOutcome::Exited(st)) => {
                SparkRunOutcome::Failed(format!("{bin_name} exited with status {:?}", st.code()))
            }
            Ok(crate::proc_runner::RunOutcome::TimedOut) => SparkRunOutcome::Failed(format!(
                "{bin_name} timed out after {}s",
                timeout.as_secs()
            )),
            Ok(crate::proc_runner::RunOutcome::Cancelled(by)) => SparkRunOutcome::Cancelled(by),
            Err(err) => SparkRunOutcome::Failed(format!("cannot start {}: {err}", bin.display())),
        };
    }

    let orbit_addrs = crate::ssh::load_orbit_addresses(app.config.effective_orbit_config());
    let targets = crate::ssh::candidate_targets(node, &app.config.ssh, &orbit_addrs);
    if targets.is_empty() {
        return SparkRunOutcome::Failed(format!("no SSH target resolved for node '{node}'"));
    }

    let recipes_dir = recipes_dir_for_kind(app, kind);
    let remote_cmdline = build_remote_ignition_cmdline(kind, &recipes_dir, args);
    let mut last_err = format!("SSH {bin_name} on {node} failed");

    for (idx, target) in targets.iter().enumerate() {
        if let Some(rx) = cancel_rx.as_deref()
            && let Some(by) = rx.borrow().clone()
        {
            return SparkRunOutcome::Cancelled(by);
        }
        if allocate_pty {
            on_line(if idx == 0 {
                format!("[chaldea] running on {node} via ssh {target}")
            } else {
                format!("[chaldea] retrying {node} via fallback ssh target {target}")
            });
        }
        let cmd = crate::ssh::build_peer_ssh_command(target, &remote_cmdline, 10, allocate_pty);
        match crate::proc_runner::run_streaming(
            cmd,
            timeout,
            cancel_rx.as_deref_mut(),
            on_line.clone(),
        )
        .await
        {
            Ok(crate::proc_runner::RunOutcome::Exited(st)) if st.success() => {
                return SparkRunOutcome::Succeeded;
            }
            Ok(crate::proc_runner::RunOutcome::Exited(st)) => {
                if st.code() == Some(255) && idx + 1 < targets.len() {
                    last_err = format!("ssh to {target} exited 255");
                    continue;
                }
                return SparkRunOutcome::Failed(format!(
                    "{bin_name} on {node} exited with status {:?}",
                    st.code()
                ));
            }
            Ok(crate::proc_runner::RunOutcome::TimedOut) => {
                return SparkRunOutcome::Failed(format!(
                    "{bin_name} on {node} timed out after {}s",
                    timeout.as_secs()
                ));
            }
            Ok(crate::proc_runner::RunOutcome::Cancelled(by)) => {
                return SparkRunOutcome::Cancelled(by);
            }
            Err(crate::proc_runner::RunError::Spawn(msg)) if idx + 1 < targets.len() => {
                last_err = format!("cannot spawn ssh to {target}: {msg}");
                continue;
            }
            Err(err) => {
                return SparkRunOutcome::Failed(format!("cannot run {bin_name} on {node}: {err}"));
            }
        }
    }
    SparkRunOutcome::Failed(last_err)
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

// ---- Recipe `--help` Probe ---------------------------------------------------------------------

/// Run `<ignition|ignition-diffusion> export <MODEL> --help` on the selected Spark node so the
/// operator can inspect that exact recipe's supported options, defaults, and limits inline.
pub async fn probe_ignition_recipe_help(
    app: &App,
    query: IgnitionHelpQuery,
) -> Result<IgnitionHelpResponse, CatalogError> {
    let _permit = app
        .catalog
        .ignition
        .help_slots
        .clone()
        .try_acquire_owned()
        .map_err(|_| {
            CatalogError::TooManyRequests(
                "too many concurrent Ignition --help probes in progress; retry shortly".into(),
            )
        })?;

    let kind = query.kind.unwrap_or(IgnitionKind::Llm);
    let models_dir = app.config.catalog.models_dir.clone();
    let raw_model = query.model.clone();
    let model = tokio::task::spawn_blocking(move || {
        validate_ignition_model_arg(&raw_model, Some(&models_dir))
    })
    .await
    .map_err(|e| CatalogError::Internal(format!("validation task failed: {e}")))?
    .map_err(CatalogError::BadRequest)?;

    let (node, is_controller) = resolve_target_node(app, query.node.as_deref()).await?;

    let args = vec!["export".to_owned(), model, "--help".to_owned()];
    let display_cmd = {
        let mut v = vec![kind.binary_name().to_owned()];
        v.extend(args.iter().cloned());
        crate::util::shell_join(&v)
    };

    let buf = Arc::new(Mutex::new(String::new()));
    let buf_sink = buf.clone();
    let outcome = run_on_spark(
        app,
        &node,
        is_controller,
        kind,
        &args,
        IGNITION_HELP_TIMEOUT,
        false,
        None,
        move |line| {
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
        },
    )
    .await;

    let output = buf.lock().unwrap_or_else(|e| e.into_inner()).clone();
    let truncated = output.len() >= MAX_IGNITION_HELP_BYTES;
    match outcome {
        SparkRunOutcome::Succeeded => Ok(IgnitionHelpResponse {
            binary: kind.binary_name().to_owned(),
            node,
            command: display_cmd,
            output,
            truncated,
        }),
        SparkRunOutcome::Failed(err) => {
            let detail = output.trim();
            let msg = if detail.is_empty() {
                format!("failed to query `{display_cmd}` on {node}: {err}")
            } else {
                format!("failed to query `{display_cmd}` on {node}: {detail}")
            };
            Err(CatalogError::BadRequest(msg))
        }
        SparkRunOutcome::Cancelled(_) => {
            Err(CatalogError::Internal("ignition --help cancelled".into()))
        }
    }
}

// ---- Managed Single-Node Ignition Build Runner -------------------------------------------------

/// Check non-lease fleet guards sequentially with zero nested mutex locks.
/// Callers MUST hold a transient `gate_lease` when relying on these checks for serialization.
fn check_non_lease_guards(app: &App) -> Result<(), CatalogError> {
    if app.ups.is_outage_blocking() {
        return Err(CatalogError::Conflict(
            "UPS power outage is active; Ignition builds are blocked until utility power returns"
                .into(),
        ));
    }
    if let Some(op) = app.control.running() {
        return Err(CatalogError::Conflict(format!(
            "cannot start Ignition build while cluster operation '{}' on '{}' is running",
            op.kind, op.group
        )));
    }
    if let Some(maint) = app.maint.snapshot()
        && (maint.state.is_active() || maint.state == crate::maint::MaintState::AwaitingReboot)
    {
        return Err(CatalogError::Conflict(format!(
            "cannot start Ignition build while fleet maintenance is '{}'",
            maint.state.as_str()
        )));
    }
    if app.flare_update.is_active() {
        return Err(CatalogError::Conflict(
            "cannot start Ignition build while a fleet HyperFlare update is active".into(),
        ));
    }
    Ok(())
}

/// Start a managed single-node Ignition core build on `req.node` (defaults to controller).
pub async fn start_ignition_build(
    app: &Arc<App>,
    key: &str,
    req: IgnitionBuildRequest,
) -> Result<IgnitionJob, CatalogError> {
    let spec = req.spec.clone();
    let models_dir = app.config.catalog.models_dir.clone();
    let models_dir_check = models_dir.clone();
    let topology_check = app.config.topology.clone();
    let model_is_abs = Path::new(req.spec.model.trim()).is_absolute();
    let (built, models_dir_shared) = tokio::task::spawn_blocking(move || {
        let built = build_ignition_command(&spec, Some(&models_dir))?;
        let shared = if model_is_abs {
            super::ignition::is_models_dir_shared(&topology_check, &models_dir_check)
        } else {
            false
        };
        Ok::<_, String>((built, shared))
    })
    .await
    .map_err(|e| CatalogError::Internal(format!("command validation task failed: {e}")))?
    .map_err(CatalogError::BadRequest)?;

    let kind = req.spec.kind.unwrap_or(IgnitionKind::Llm);
    let (node, is_controller) = resolve_target_node(app, req.node.as_deref()).await?;

    if model_is_abs && !is_controller && !models_dir_shared {
        return Err(CatalogError::BadRequest(format!(
            "local checkpoint path '{}' is only mounted on the controller (models_dir is not a shared filesystem); use a recipe alias or Hugging Face repo id when targeting peer Spark '{node}'",
            req.spec.model.trim()
        )));
    }

    // Hold a transient `FleetLease` gate across non-lease guard checks, the fresh Orbit idle
    // probe, and `ignition.slot.begin(...)`. This eliminates both:
    //  - AB-BA lock-order inversions (foreign subsystem mutexes are NEVER locked inside
    //    `ignition.slot.inner`; lock order is strictly `{foreign} -> ignition.slot.inner ->
    //    {fleet_lease, ups}`), and
    //  - TOCTOU races between `app.ls()` and publishing the running Ignition job.
    // The gate lease is dropped immediately after `slot.begin` publishes the job so other Sparks
    // can continue serving and switching groups during compilation.
    let gate_lease = app
        .fleet_lease
        .try_acquire("ignition", format!("starting Ignition build on {node}"))
        .map_err(|h| {
            CatalogError::Conflict(format!(
                "cannot start Ignition build while '{}' holds the fleet lease ({})",
                h.owner, h.reason
            ))
        })?;

    check_non_lease_guards(app)?;

    // Fail closed if Orbit cannot be queried or the target Spark is unreachable/busy.
    app.invalidate().await;
    let ls = app.ls().await.map_err(|e| {
        CatalogError::Conflict(format!(
            "cannot verify idle state on '{node}' before Ignition: {}",
            e.0
        ))
    })?;
    let Some(ls_node) = ls.nodes.iter().find(|n| n.name == node) else {
        return Err(CatalogError::Conflict(format!(
            "node '{node}' is absent from Orbit listing; cannot verify idle state"
        )));
    };
    if !ls_node.reachable {
        return Err(CatalogError::Conflict(format!(
            "node '{node}' is unreachable in Orbit"
        )));
    }
    let busy_here: Vec<String> = ls_node
        .groups
        .iter()
        .filter(|g| g.running && !g.name.is_empty())
        .map(|g| g.name.clone())
        .collect();
    if !busy_here.is_empty() {
        return Err(CatalogError::Conflict(format!(
            "node '{node}' is currently serving group(s): {}. Stop or switch them off '{node}' before running Ignition.",
            busy_here.join(", ")
        )));
    }

    let begin_res = app.catalog.ignition.slot.begin(
        |cur| {
            format!(
                "Ignition job #{} is already running on '{}' ({})",
                cur.id, cur.node, cur.model
            )
        },
        |id| {
            // Re-check leaf UPS outage flag inside the slot lock (covers UPS lease preemption).
            if app.ups.is_outage_blocking() {
                return Err(CatalogError::Conflict(
                    "UPS power outage is active; Ignition builds are blocked until utility power returns"
                        .into(),
                ));
            }
            Ok((
                IgnitionJob {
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
                },
                None,
            ))
        },
    );
    drop(gate_lease);
    let (job, cancel_rx) = begin_res?;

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
    let app_log = app.clone();
    let outcome = run_on_spark(
        &app,
        &job.node,
        job.is_controller,
        job.kind,
        &job.args,
        timeout,
        true,
        Some(&mut cancel_rx),
        move |line| app_log.catalog.ignition.slot.push_line(job_id, line),
    )
    .await;

    let (final_state, final_error) = match outcome {
        SparkRunOutcome::Succeeded => (IgnitionStateKind::Succeeded, None),
        SparkRunOutcome::Failed(err) => (IgnitionStateKind::Failed, Some(err)),
        SparkRunOutcome::Cancelled(by) => {
            app.catalog
                .ignition
                .slot
                .push_line(job_id, format!("[chaldea] cancelled by {by}"));
            (
                IgnitionStateKind::Cancelled,
                Some(format!("cancelled by {by}")),
            )
        }
    };

    if final_state == IgnitionStateKind::Succeeded {
        app.catalog.ignition.slot.push_line(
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

    if let Some(done) = app.catalog.ignition.slot.finish(job_id, |cur| {
        cur.state = final_state;
        cur.finished_at = Some(now_millis());
        cur.error = final_error;
    }) {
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
    use std::os::unix::fs::PermissionsExt;

    #[test]
    fn remote_ignition_cmdline_uses_constant_script_and_positional_args_without_interpolation() {
        // Adversarial `recipes_dir` with `$()`, backticks, quotes, and spaces must remain
        // inert inside single-quoted positional args (never interpolated into bash script text).
        let evil_dir = "~/data/$(touch /tmp/pwned)`id`\"dir";
        let cmd = build_remote_ignition_cmdline(
            IgnitionKind::Llm,
            evil_dir,
            &[
                "export".into(),
                "qwen3.8-27b".into(),
                "--gpus".into(),
                "0".into(),
            ],
        );
        assert!(cmd.starts_with("bash -lc "));
        assert!(cmd.contains("exec \"$BIN\" \"$@\""));
        // The adversarial dir must appear strictly once in the positional arguments after ` _ `,
        // never inside the bash script body itself.
        let (script_part, positional_part) = cmd
            .split_once(" _ ")
            .expect("remote cmdline must separate constant script and positional args with ` _ `");
        assert!(
            !script_part.contains("pwned") && !script_part.contains(evil_dir),
            "script body must remain constant without interpolating recipes_dir: {script_part}"
        );
        let quoted_evil = crate::util::shell_quote(evil_dir);
        assert_eq!(positional_part.matches(&quoted_evil).count(), 1);
    }

    #[test]
    fn ignition_state_reconciles_interrupted_job_on_restart_with_0600_mode() {
        let dir = std::env::temp_dir().join(format!(
            "chaldea-ign-restart-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let running = json!({
            "next_id": 3,
            "current": {
                "id": 3,
                "state": "running",
                "kind": "llm",
                "binary": "ignition",
                "model": "qwen3.8-27b",
                "node": "spark-3",
                "is_controller": false,
                "command": "ignition export qwen3.8-27b --gpus 0",
                "args": ["export", "qwen3.8-27b"],
                "requested_by": "ops",
                "started_at": 1000,
                "finished_at": null,
                "error": null,
                "log": []
            },
            "history": []
        });
        let path = dir.join("ignition-job.json");
        crate::config::write_atomic_json_0600(&path, &running).unwrap();

        let reopened = IgnitionState::open(&dir);
        let (cur, hist) = reopened.snapshot();
        let cur = cur.expect("reconciled job");
        assert_eq!(cur.state, IgnitionStateKind::Failed);
        assert!(cur.finished_at.is_some());
        assert_eq!(hist.len(), 1);
        assert!(reopened.active_node().is_none());
        let mode = std::fs::metadata(&path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600, "ignition-job.json must stay private 0600");

        let _ = std::fs::remove_dir_all(&dir);
    }
}
