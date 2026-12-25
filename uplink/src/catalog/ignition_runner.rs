//! Managed single-node and multi-node Ignition core build runner (`ignition` /
//! `ignition-diffusion`), multi-slot durable job pool (`state/ignition-jobs.json`), live SSE
//! streaming, per-job or fleet-wide cancellation, and per-recipe `--help` probing across local
//! or SSH peer Sparks.

use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::process::Command;
use tokio::sync::{Semaphore, broadcast, watch};

use super::ignition::{
    BuiltPeerCommand, IgnitionCommandSpec, IgnitionKind, MultiNodeLaunchArgs,
    append_checkpoint_token_to_export_args, build_ignition_command,
    build_ignition_rank0_and_peer_commands, collect_node_candidates,
    insert_checkpoint_token_in_join_args, is_models_dir_shared, resolve_rank0_rendezvous_host,
    validate_checkpoint_token_path, validate_ignition_model_arg,
};
use super::*;

const MAX_IGNITION_LOG_LINES: usize = 800;
const MAX_IGNITION_HISTORY: usize = 20;
const IGNITION_HELP_TIMEOUT: Duration = Duration::from_secs(15);
const MAX_IGNITION_HELP_BYTES: usize = 64 * 1024;
const MAX_CONCURRENT_HELP_PROBES: usize = 2;
const MULTI_NODE_RANK0_HEADSTART: Duration = Duration::from_millis(500);
const TOKEN_STAGE_TIMEOUT: Duration = Duration::from_secs(10);
const TOKEN_CLEANUP_TIMEOUT: Duration = Duration::from_secs(5);
const BASE_RENDEZVOUS_PORT: u16 = 29500;
const RENDEZVOUS_PORT_SPAN: u16 = 100;

fn default_tp_one() -> u32 {
    1
}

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
pub struct IgnitionRankStatus {
    pub node: String,
    pub rank: u32,
    pub is_controller: bool,
    pub state: IgnitionStateKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub command: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct IgnitionJob {
    pub id: u64,
    pub state: IgnitionStateKind,
    pub kind: IgnitionKind,
    pub binary: String,
    pub model: String,
    /// Rank 0 Spark node (preserved as `node` for compatibility with single-node callers).
    pub node: String,
    /// All Spark nodes participating in this build in rank order (`[rank0, rank1, ...]`).
    #[serde(default)]
    pub nodes: Vec<String>,
    /// Tensor-parallel rank count (`nodes.len()`, defaulting to 1 for legacy persisted jobs).
    #[serde(default = "default_tp_one")]
    pub tp_size: u32,
    pub is_controller: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rendezvous: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub roce_flag: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub ranks: Vec<IgnitionRankStatus>,
    pub command: String,
    pub args: Vec<String>,
    pub requested_by: String,
    pub started_at: u64,
    pub finished_at: Option<u64>,
    pub error: Option<String>,
    #[serde(default)]
    pub log: Vec<String>,
}

impl IgnitionJob {
    /// Return all Spark nodes assigned to this job, falling back to `[self.node]` for legacy jobs.
    pub fn effective_nodes(&self) -> &[String] {
        if self.nodes.is_empty() {
            std::slice::from_ref(&self.node)
        } else {
            &self.nodes
        }
    }

    fn normalize_legacy(&mut self) {
        if self.nodes.is_empty() && !self.node.is_empty() {
            self.nodes = vec![self.node.clone()];
        }
        if self.tp_size == 0 {
            self.tp_size = self.nodes.len().max(1) as u32;
        }
    }

    fn mark_interrupted(&mut self, reason: &str, log_line: &str) {
        self.state = IgnitionStateKind::Failed;
        self.finished_at = Some(now_millis());
        self.error = Some(reason.to_owned());
        for r in &mut self.ranks {
            if r.state == IgnitionStateKind::Running {
                r.state = IgnitionStateKind::Failed;
                r.error = Some(reason.to_owned());
            }
        }
        self.log.push(log_line.to_owned());
    }
}

pub type IgnitionEvent = JobSlotEvent<IgnitionJob>;

use crate::sys::same_spark_node as nodes_same_spark;

#[derive(Clone, Debug, Serialize, Deserialize)]
struct PersistedIgnitionPool {
    #[serde(default)]
    next_id: u64,
    #[serde(default)]
    active: Vec<IgnitionJob>,
    #[serde(default)]
    history: Vec<IgnitionJob>,
}

#[derive(Clone, Debug, Deserialize)]
struct LegacyPersistedSingleIgnition {
    #[serde(default)]
    next_id: u64,
    #[serde(default)]
    current: Option<IgnitionJob>,
    #[serde(default)]
    history: Vec<IgnitionJob>,
}

struct ActiveIgnitionSlot {
    job: IgnitionJob,
    cancel_tx: watch::Sender<Option<String>>,
}

#[derive(Default)]
struct IgnitionPoolInner {
    next_id: u64,
    active: BTreeMap<u64, ActiveIgnitionSlot>,
    history: Vec<IgnitionJob>,
}

/// Multi-slot durable Ignition job tracker supporting concurrent builds on disjoint Spark sets.
/// Preserves strict lock ordering (`JobShell::persist_lock -> inner`) and atomic `0600` writes.
pub struct IgnitionState {
    inner: Mutex<IgnitionPoolInner>,
    shell: crate::util::JobShell<IgnitionEvent>,
    help_slots: Arc<Semaphore>,
    #[cfg(test)]
    bin_override: Mutex<Option<PathBuf>>,
}

impl Default for IgnitionState {
    fn default() -> Self {
        Self {
            inner: Mutex::new(IgnitionPoolInner::default()),
            shell: crate::util::JobShell::new(None, 512),
            help_slots: Arc::new(Semaphore::new(MAX_CONCURRENT_HELP_PROBES)),
            #[cfg(test)]
            bin_override: Mutex::new(None),
        }
    }
}

impl IgnitionState {
    /// Load any persisted Ignition pool snapshot from `state_directory/ignition-jobs.json`,
    /// migrating legacy `state_directory/ignition-job.json` when present.
    pub fn open(state_directory: &Path) -> Self {
        let persist_path = state_directory.join("ignition-jobs.json");
        let legacy_path = state_directory.join("ignition-job.json");
        let mut inner = IgnitionPoolInner::default();
        let mut needs_rewrite = false;

        let loaded_pool: Option<PersistedIgnitionPool> =
            if let Ok(raw) = fs::read_to_string(&persist_path) {
                match serde_json::from_str::<PersistedIgnitionPool>(&raw) {
                    Ok(p) => Some(p),
                    Err(err) => {
                        tracing::warn!(
                            path = %persist_path.display(),
                            error = %err,
                            "ignoring unreadable ignition-jobs.json"
                        );
                        None
                    }
                }
            } else if let Ok(raw) = fs::read_to_string(&legacy_path) {
                match serde_json::from_str::<LegacyPersistedSingleIgnition>(&raw) {
                    Ok(leg) => {
                        needs_rewrite = true;
                        let mut active = Vec::new();
                        let mut history = leg.history;
                        if let Some(cur) = leg.current {
                            if cur.state == IgnitionStateKind::Running {
                                active.push(cur);
                            } else if !history.iter().any(|h| h.id == cur.id) {
                                history.insert(0, cur);
                            }
                        }
                        Some(PersistedIgnitionPool {
                            next_id: leg.next_id,
                            active,
                            history,
                        })
                    }
                    Err(err) => {
                        tracing::warn!(
                            path = %legacy_path.display(),
                            error = %err,
                            "ignoring unreadable legacy ignition-job.json"
                        );
                        None
                    }
                }
            } else {
                None
            };

        if let Some(mut persisted) = loaded_pool {
            let mut next_id = persisted.next_id;
            for job in &mut persisted.active {
                job.normalize_legacy();
                next_id = next_id.max(job.id);
            }
            for job in &mut persisted.history {
                job.normalize_legacy();
                next_id = next_id.max(job.id);
            }
            persisted.history.truncate(MAX_IGNITION_HISTORY);

            for mut interrupted in persisted.active {
                if interrupted.state == IgnitionStateKind::Running {
                    interrupted.mark_interrupted(
                        "interrupted by Uplink restart before completion",
                        "[chaldea] interrupted: Uplink restarted before Ignition build completed",
                    );
                    needs_rewrite = true;
                }
                if !persisted.history.iter().any(|h| h.id == interrupted.id) {
                    persisted.history.insert(0, interrupted);
                }
            }
            persisted.history.truncate(MAX_IGNITION_HISTORY);
            inner.next_id = next_id;
            inner.history = persisted.history;
        }

        let state = Self {
            inner: Mutex::new(inner),
            shell: crate::util::JobShell::new(Some(persist_path), 512),
            help_slots: Arc::new(Semaphore::new(MAX_CONCURRENT_HELP_PROBES)),
            #[cfg(test)]
            bin_override: Mutex::new(None),
        };
        if needs_rewrite {
            state.persist_latest();
        }
        state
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
        // Lock ordering: `JobShell::persist_lock` -> `inner` (strictly acyclic).
        self.shell.persist("ignition-jobs.json", || {
            let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            Some(PersistedIgnitionPool {
                next_id: inner.next_id,
                active: inner.active.values().map(|s| s.job.clone()).collect(),
                history: inner.history.clone(),
            })
        });
    }

    pub fn mark_shutdown_interrupted(&self) {
        let updated: Vec<IgnitionJob> = {
            let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            if inner.active.is_empty() {
                return;
            }
            let drained: Vec<ActiveIgnitionSlot> =
                std::mem::take(&mut inner.active).into_values().collect();
            let mut out = Vec::with_capacity(drained.len());
            for slot in drained {
                let _ = slot.cancel_tx.send(Some("uplink-shutdown".to_owned()));
                let mut job = slot.job;
                job.mark_interrupted(
                    "interrupted by Uplink shutdown before completion",
                    "[chaldea] interrupted: Uplink shutting down",
                );
                if !inner.history.iter().any(|h| h.id == job.id) {
                    inner.history.insert(0, job.clone());
                }
                out.push(job);
            }
            inner.history.truncate(MAX_IGNITION_HISTORY);
            out
        };
        if !updated.is_empty() {
            self.persist_latest();
            for job in updated {
                self.shell.emit(JobSlotEvent::State(Box::new(job)));
            }
        }
    }

    /// Return `(active_jobs, current_compat, history)` where `current_compat` is the newest
    /// running job or else the latest completed history job (for v1 clients).
    pub fn snapshot(&self) -> (Vec<IgnitionJob>, Option<IgnitionJob>, Vec<IgnitionJob>) {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let active: Vec<IgnitionJob> = inner.active.values().map(|s| s.job.clone()).collect();
        let current = active
            .last()
            .cloned()
            .or_else(|| inner.history.first().cloned());
        (active, current, inner.history.clone())
    }

    /// Return all currently running Ignition jobs (never clones `history`).
    pub fn active_jobs(&self) -> Vec<IgnitionJob> {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner.active.values().map(|s| s.job.clone()).collect()
    }

    /// Return a specific job by id (searching active first, then history).
    #[cfg(test)]
    pub fn get_job(&self, job_id: u64) -> Option<IgnitionJob> {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(slot) = inner.active.get(&job_id) {
            return Some(slot.job.clone());
        }
        inner.history.iter().find(|h| h.id == job_id).cloned()
    }

    /// Return all Spark nodes currently executing any Ignition build (never clones `history`).
    pub fn active_nodes(&self) -> Vec<String> {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let mut nodes = Vec::new();
        for slot in inner.active.values() {
            for n in slot.job.effective_nodes() {
                if !nodes.iter().any(|e: &String| nodes_same_spark(e, n)) {
                    nodes.push(n.clone());
                }
            }
        }
        nodes
    }

    /// Return a map of `spark_node -> active_job_id` across all running Ignition builds.
    pub fn active_node_job_map(&self) -> HashMap<String, u64> {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let mut out = HashMap::new();
        for (&id, slot) in &inner.active {
            for n in slot.job.effective_nodes() {
                out.insert(n.clone(), id);
            }
        }
        out
    }

    pub fn subscribe(&self) -> broadcast::Receiver<IgnitionEvent> {
        self.shell.subscribe()
    }

    pub fn subscriber_count(&self) -> usize {
        self.shell.subscriber_count()
    }

    /// Request cancellation for one Ignition slot (`Some(job_id)`) or ALL running slots (`None`).
    pub fn cancel(&self, job_id: Option<u64>, key: &str) -> Result<Vec<IgnitionJob>, CatalogError> {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        match job_id {
            Some(id) => {
                let Some(slot) = inner.active.get(&id) else {
                    return Err(CatalogError::Conflict(format!(
                        "Ignition build #{id} is not currently running"
                    )));
                };
                let _ = slot.cancel_tx.send(Some(key.to_owned()));
                Ok(vec![slot.job.clone()])
            }
            None => {
                if inner.active.is_empty() {
                    return Err(CatalogError::Conflict(
                        "no Ignition build is currently running".into(),
                    ));
                }
                let mut cancelled = Vec::with_capacity(inner.active.len());
                for slot in inner.active.values() {
                    let _ = slot.cancel_tx.send(Some(key.to_owned()));
                    cancelled.push(slot.job.clone());
                }
                Ok(cancelled)
            }
        }
    }

    fn begin_job(
        &self,
        target_nodes: &[String],
        create: impl FnOnce(u64, u16) -> Result<IgnitionJob, CatalogError>,
    ) -> Result<(IgnitionJob, watch::Receiver<Option<String>>), CatalogError> {
        let (cancel_tx, cancel_rx) = watch::channel(None);
        let job = {
            let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            for slot in inner.active.values() {
                for req_node in target_nodes {
                    if let Some(conflict) = slot
                        .job
                        .effective_nodes()
                        .iter()
                        .find(|n| nodes_same_spark(n, req_node))
                    {
                        return Err(CatalogError::Conflict(format!(
                            "Spark '{conflict}' is already busy with Ignition job #{} ({})",
                            slot.job.id, slot.job.model
                        )));
                    }
                }
            }
            let next_id = inner.next_id + 1;
            let used_ports: Vec<u16> = inner
                .active
                .values()
                .filter_map(|s| {
                    s.job
                        .rendezvous
                        .as_deref()
                        .and_then(|r| r.rsplit_once(':'))
                        .and_then(|(_, p)| p.parse::<u16>().ok())
                })
                .collect();
            let base_offset = ((next_id.saturating_sub(1)) % (RENDEZVOUS_PORT_SPAN as u64)) as u16;
            let mut rdv_port = BASE_RENDEZVOUS_PORT + base_offset;
            for step in 0..RENDEZVOUS_PORT_SPAN {
                let cand = BASE_RENDEZVOUS_PORT + ((base_offset + step) % RENDEZVOUS_PORT_SPAN);
                if !used_ports.contains(&cand) {
                    rdv_port = cand;
                    break;
                }
            }
            let job = create(next_id, rdv_port)?;
            inner.next_id = next_id;
            inner.active.insert(
                next_id,
                ActiveIgnitionSlot {
                    job: job.clone(),
                    cancel_tx,
                },
            );
            job
        };
        self.persist_latest();
        self.shell.emit(JobSlotEvent::State(Box::new(job.clone())));
        Ok((job, cancel_rx))
    }

    fn push_line(&self, job_id: u64, line: String) {
        let found = {
            let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(slot) = inner.active.get_mut(&job_id) {
                if slot.job.log.len() >= MAX_IGNITION_LOG_LINES {
                    let drop_n = slot.job.log.len() + 1 - MAX_IGNITION_LOG_LINES;
                    slot.job.log.drain(0..drop_n);
                }
                slot.job.log.push(line.clone());
                true
            } else {
                false
            }
        };
        if found {
            self.shell.emit(JobSlotEvent::Line { job: job_id, line });
        }
    }

    fn set_rank_state(
        &self,
        job_id: u64,
        rank: u32,
        state: IgnitionStateKind,
        err: Option<String>,
    ) {
        let snapshot = {
            let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(slot) = inner.active.get_mut(&job_id)
                && let Some(r) = slot.job.ranks.iter_mut().find(|r| r.rank == rank)
            {
                r.state = state;
                r.error = err;
                Some(slot.job.clone())
            } else {
                None
            }
        };
        if let Some(job) = snapshot {
            self.shell.emit(JobSlotEvent::State(Box::new(job)));
        }
    }

    fn finish_job(
        &self,
        job_id: u64,
        update: impl FnOnce(&mut IgnitionJob),
    ) -> Option<IgnitionJob> {
        let done = {
            let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            let mut slot = inner.active.remove(&job_id)?;
            update(&mut slot.job);
            let done = slot.job;
            if !inner.history.iter().any(|h| h.id == done.id) {
                inner.history.insert(0, done.clone());
                inner.history.truncate(MAX_IGNITION_HISTORY);
            }
            done
        };
        self.persist_latest();
        self.shell.emit(JobSlotEvent::State(Box::new(done.clone())));
        Some(done)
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
    /// Target single Spark node (TP1 compatibility). Mutually exclusive with `nodes`.
    #[serde(default)]
    pub node: Option<String>,
    /// Explicit ordered target Spark nodes (`[rank0, rank1, ...]`) for TP1 or multi-node builds.
    #[serde(default)]
    pub nodes: Option<Vec<String>>,
    /// Requested tensor-parallel rank count (auto-selects contiguous idle Sparks when `nodes` is omitted).
    #[serde(default)]
    pub tp_size: Option<u32>,
    /// Structured Ignition export arguments (flattened so clients pass `model`, `kind`,
    /// `max_concurrency`, `transfer_streams`, `extra_args`, etc. at the top level).
    #[serde(flatten)]
    pub spec: IgnitionCommandSpec,
}

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct IgnitionCancelRequest {
    /// Optional specific Ignition job ID to cancel. Omit to cancel all running Ignition jobs.
    pub job_id: Option<u64>,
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
    let venv_bin = crate::util::expand_tilde_path(Path::new(&recipes_dir_for_kind(app, kind)))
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
  "~") rdir="$HOME" ;;
  "~/"*) rdir="$HOME/${rdir#\~/}" ;;
esac;
if [ -x "$HOME/.local/bin/$bin" ]; then BIN="$HOME/.local/bin/$bin";
elif [ -x "$rdir/.venv/bin/$bin" ]; then BIN="$rdir/.venv/bin/$bin";
elif command -v "$bin" >/dev/null 2>&1; then BIN="$bin";
else printf '[chaldea] %s not found on %s (checked ~/.local/bin/%s and %s/.venv/bin/%s)\n' "$bin" "$(hostname -s)" "$bin" "$rdir" "$bin" >&2; exit 127; fi;
exec "$BIN" "$@""#;

    let mut argv = Vec::with_capacity(args.len() + 6);
    argv.push("bash".to_owned());
    argv.push("-lc".to_owned());
    argv.push(SCRIPT.to_owned());
    argv.push("_".to_owned());
    argv.push(kind.binary_name().to_owned());
    argv.push(recipes_dir.to_owned());
    argv.extend(args.iter().cloned());
    crate::util::shell_join(&argv)
}

enum SparkRunOutcome {
    Succeeded,
    Failed(String),
    Cancelled(String),
}

/// Execute an Ignition command on `node` (directly if local controller or test binary override,
/// otherwise via SSH with candidate fallback strictly on SSH transport failure `exit 255` or
/// spawn error).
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
    F: Fn(String) + Send + Sync + 'static,
{
    let bin_name = kind.binary_name();
    let use_local = is_controller || app.catalog.ignition.test_bin_override().is_some();
    if use_local {
        let local_bin = resolve_local_ignition_binary(app, kind);
        let mut cmd = Command::new(&local_bin);
        cmd.args(args);
        cmd.env("PYTHONUNBUFFERED", "1");
        let run = crate::proc_runner::run_streaming(cmd, timeout, cancel_rx, on_line).await;
        return match run {
            Ok(crate::proc_runner::RunOutcome::Exited(st)) if st.success() => {
                SparkRunOutcome::Succeeded
            }
            Ok(crate::proc_runner::RunOutcome::Exited(st)) => SparkRunOutcome::Failed(format!(
                "{bin_name} exited with status {}",
                st.code()
                    .map(|c| c.to_string())
                    .unwrap_or_else(|| "signal".into())
            )),
            Ok(crate::proc_runner::RunOutcome::TimedOut) => SparkRunOutcome::Failed(format!(
                "{bin_name} timed out after {}s",
                timeout.as_secs()
            )),
            Ok(crate::proc_runner::RunOutcome::Cancelled(by)) => SparkRunOutcome::Cancelled(by),
            Err(err) => {
                SparkRunOutcome::Failed(format!("cannot run {} ({err})", local_bin.display()))
            }
        };
    }

    let orbit_cfg = app.config.effective_orbit_config().map(Path::to_path_buf);
    let orbit_addrs =
        tokio::task::spawn_blocking(move || crate::ssh::load_orbit_addresses(orbit_cfg.as_deref()))
            .await
            .unwrap_or_default();
    let targets = crate::ssh::candidate_targets(node, &app.config.ssh, &orbit_addrs);
    let rdir = recipes_dir_for_kind(app, kind);
    let remote_cmdline = build_remote_ignition_cmdline(kind, &rdir, args);
    let cb = Arc::new(on_line);

    let mut last_err = format!("cannot reach peer Spark '{node}' over SSH");
    for (idx, target) in targets.iter().enumerate() {
        if let Some(rx) = cancel_rx.as_deref()
            && let Some(by) = rx.borrow().clone()
        {
            return SparkRunOutcome::Cancelled(by);
        }
        let cmd = crate::ssh::build_peer_ssh_command(target, &remote_cmdline, 10, allocate_pty);

        let cb_attempt = cb.clone();
        let attempt_cancel = cancel_rx.as_deref_mut();
        let run = crate::proc_runner::run_streaming(cmd, timeout, attempt_cancel, move |line| {
            cb_attempt(line);
        })
        .await;
        match run {
            Ok(crate::proc_runner::RunOutcome::Exited(st)) if st.success() => {
                return SparkRunOutcome::Succeeded;
            }
            Ok(crate::proc_runner::RunOutcome::Exited(st)) => {
                let code = st.code();
                if code == Some(255) && idx + 1 < targets.len() {
                    last_err = format!("SSH transport to {target} failed (exit 255)");
                    continue;
                }
                return SparkRunOutcome::Failed(format!(
                    "{bin_name} on '{node}' exited with status {}",
                    code.map(|c| c.to_string())
                        .unwrap_or_else(|| "signal".into())
                ));
            }
            Ok(crate::proc_runner::RunOutcome::TimedOut) => {
                return SparkRunOutcome::Failed(format!(
                    "{bin_name} on '{node}' timed out after {}s",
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
            let Some(found) = candidates.iter().find(|c| c.name.eq_ignore_ascii_case(n)) else {
                let known: Vec<&str> = candidates.iter().map(|c| c.name.as_str()).collect();
                return Err(CatalogError::BadRequest(format!(
                    "unknown cluster node '{n}' (known nodes: {})",
                    known.join(", ")
                )));
            };
            found.name.clone()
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
    .map_err(|e| CatalogError::Internal(format!("model validation task failed: {e}")))?
    .map_err(CatalogError::BadRequest)?;
    let (node, is_controller) = resolve_target_node(app, query.node.as_deref()).await?;

    let bin_name = kind.binary_name();
    let args = vec!["export".to_owned(), model.clone(), "--help".to_owned()];
    let display = format!("{bin_name} export {model} --help");

    let collected = Arc::new(Mutex::new((String::new(), false)));
    let out_sink = collected.clone();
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
            let mut guard = out_sink.lock().unwrap_or_else(|e| e.into_inner());
            if guard.0.len() >= MAX_IGNITION_HELP_BYTES {
                guard.1 = true;
                return;
            }
            if !guard.0.is_empty() {
                guard.0.push('\n');
            }
            let remaining = MAX_IGNITION_HELP_BYTES.saturating_sub(guard.0.len());
            if line.len() <= remaining {
                guard.0.push_str(&line);
            } else {
                let mut end = remaining;
                while end > 0 && !line.is_char_boundary(end) {
                    end -= 1;
                }
                guard.0.push_str(&line[..end]);
                guard.1 = true;
            }
        },
    )
    .await;

    let (output, truncated) = {
        let guard = collected.lock().unwrap_or_else(|e| e.into_inner());
        (guard.0.clone(), guard.1)
    };

    match outcome {
        SparkRunOutcome::Succeeded => Ok(IgnitionHelpResponse {
            binary: bin_name.to_owned(),
            node,
            command: display,
            output,
            truncated,
        }),
        SparkRunOutcome::Failed(err) => {
            let detail = output.trim();
            if detail.is_empty() {
                Err(CatalogError::Internal(err))
            } else {
                Err(CatalogError::Internal(format!("{err}: {detail}")))
            }
        }
        SparkRunOutcome::Cancelled(by) => Err(CatalogError::Conflict(format!("cancelled by {by}"))),
    }
}

// ---- Managed Single-Node & Multi-Node Ignition Build Runner ------------------------------------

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

/// Start a managed single-node (`TP1`) or multi-node (`TP > 1`) Ignition core build on idle
/// Spark(s). Multiple builds can run concurrently whenever their target Spark sets are disjoint.
pub async fn start_ignition_build(
    app: &Arc<App>,
    key: &str,
    req: IgnitionBuildRequest,
) -> Result<IgnitionJob, CatalogError> {
    let explicit_node = req
        .node
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);
    let explicit_nodes: Vec<String> = req
        .nodes
        .as_ref()
        .map(|list| {
            list.iter()
                .map(|s| s.trim().to_owned())
                .filter(|s| !s.is_empty())
                .collect()
        })
        .unwrap_or_default();

    if explicit_node.is_some() && !explicit_nodes.is_empty() {
        return Err(CatalogError::BadRequest(
            "specify either 'node' or 'nodes', not both".into(),
        ));
    }
    if let Some(tp) = req.tp_size {
        if tp == 0 || tp > 64 {
            return Err(CatalogError::BadRequest(
                "tp_size must be between 1 and 64".into(),
            ));
        }
        if !explicit_nodes.is_empty() && explicit_nodes.len() != tp as usize {
            return Err(CatalogError::BadRequest(format!(
                "tp_size ({tp}) must match nodes count ({})",
                explicit_nodes.len()
            )));
        }
        if explicit_node.is_some() && tp != 1 {
            return Err(CatalogError::BadRequest(format!(
                "single 'node' target cannot be combined with tp_size={tp}; pass 'nodes' or omit 'node'"
            )));
        }
    }
    for (idx, n) in explicit_nodes.iter().enumerate() {
        if explicit_nodes[..idx]
            .iter()
            .any(|prev| nodes_same_spark(prev, n))
        {
            return Err(CatalogError::BadRequest(format!(
                "duplicate Spark node '{n}' in target nodes list"
            )));
        }
    }

    // Validate base command and check `models_dir_shared` off the async executor first.
    let spec_check = req.spec.clone();
    let models_dir = app.config.catalog.models_dir.clone();
    let models_dir_check = models_dir.clone();
    let topology_check = app.config.topology.clone();
    let model_is_abs = Path::new(req.spec.model.trim()).is_absolute();
    let models_dir_shared = tokio::task::spawn_blocking(move || {
        let _ = build_ignition_command(&spec_check, Some(&models_dir_check))?;
        let shared = if model_is_abs {
            is_models_dir_shared(&topology_check, &models_dir_check)
        } else {
            false
        };
        Ok::<_, String>(shared)
    })
    .await
    .map_err(|e| CatalogError::Internal(format!("command validation task failed: {e}")))?
    .map_err(CatalogError::BadRequest)?;

    let kind = req.spec.kind.unwrap_or(IgnitionKind::Llm);

    // Hold a transient `FleetLease` gate across non-lease guard checks, the fresh Orbit idle
    // probe, placement selection, and `ignition.begin_job(...)`. This eliminates both:
    //  - AB-BA lock-order inversions (foreign subsystem mutexes are NEVER locked inside
    //    `ignition.inner`; lock order is strictly `{foreign} -> ignition.inner ->
    //    {fleet_lease, ups}`), and
    //  - TOCTOU races between `app.ls()` and publishing the running Ignition job.
    // The gate lease is dropped immediately after `begin_job` publishes the job so unaffected
    // Sparks can continue serving, switching groups, or starting disjoint Ignition slots.
    let gate_lease = app
        .fleet_lease
        .try_acquire("ignition", "starting Ignition core build")
        .map_err(|h| {
            CatalogError::Conflict(format!(
                "cannot start Ignition build while '{}' holds the fleet lease ({})",
                h.owner, h.reason
            ))
        })?;

    check_non_lease_guards(app)?;

    // Fail closed if Orbit cannot be queried.
    app.invalidate().await;
    let ls = app.ls().await.map_err(|e| {
        CatalogError::Conflict(format!(
            "cannot verify idle cluster state before Ignition: {}",
            e.0
        ))
    })?;

    // Gather known canonical cluster node names.
    let mut known_names: Vec<String> = ls.nodes.iter().map(|n| n.name.clone()).collect();
    for cfg_n in &app.config.topology.nodes {
        if !known_names.iter().any(|k| k.eq_ignore_ascii_case(cfg_n)) {
            known_names.push(cfg_n.clone());
        }
    }
    if known_names.is_empty() {
        known_names.push(crate::sys::hostname_short());
    }
    let ordered_all = crate::control::ordered_topology_nodes(&app.config.topology, &known_names);

    let canonicalize_node = |raw: &str| -> Result<String, CatalogError> {
        ordered_all
            .iter()
            .find(|k| k.eq_ignore_ascii_case(raw))
            .cloned()
            .ok_or_else(|| {
                CatalogError::BadRequest(format!(
                    "unknown cluster node '{raw}' (known nodes: {})",
                    ordered_all.join(", ")
                ))
            })
    };

    // Resolve ordered target nodes + RoCE flag.
    let (target_nodes, roce_flag): (Vec<String>, Option<String>) = if !explicit_nodes.is_empty() {
        let mut canon = Vec::with_capacity(explicit_nodes.len());
        for raw in &explicit_nodes {
            canon.push(canonicalize_node(raw)?);
        }
        let flag = if canon.len() > 1 {
            let (f, _, _) =
                crate::control::resolve_roce_transport(&app.config.topology, &canon, None)
                    .map_err(CatalogError::BadRequest)?;
            f.map(str::to_owned)
        } else {
            None
        };
        (canon, flag)
    } else if let Some(tp) = req.tp_size.filter(|&t| t > 1) {
        let active_ign = app.catalog.ignition.active_nodes();
        let busy_names: Vec<String> = ordered_all
            .iter()
            .filter(|name| {
                let ls_n = ls.nodes.iter().find(|n| n.name.eq_ignore_ascii_case(name));
                let unreachable = ls_n.is_none_or(|n| !n.reachable);
                let has_groups =
                    ls_n.is_some_and(|n| n.groups.iter().any(|g| g.running && !g.name.is_empty()));
                let ign_busy = active_ign.iter().any(|a| nodes_same_spark(a, name));
                unreachable || has_groups || ign_busy
            })
            .cloned()
            .collect();
        let placements = crate::control::compute_placements(
            &app.config.topology,
            &ordered_all,
            &busy_names,
            tp as usize,
            &[],
        );
        let Some(best) = placements.into_iter().next() else {
            return Err(CatalogError::Conflict(format!(
                "no {tp} idle contiguous Sparks are currently available for Ignition"
            )));
        };
        (best.nodes, best.roce_flag)
    } else if let Some(raw_node) = explicit_node {
        (vec![canonicalize_node(&raw_node)?], None)
    } else {
        let default_node = ordered_all
            .iter()
            .find(|n| crate::sys::is_local_node(n))
            .or_else(|| ordered_all.first())
            .cloned()
            .unwrap_or_else(crate::sys::hostname_short);
        (vec![default_node], None)
    };

    let rank0_node = target_nodes[0].clone();
    let rank0_is_controller = crate::sys::is_local_node(&rank0_node);

    // Refuse to build from a checkpoint that a running download is still writing into, or on
    // the controller while a local `flare download` job is active. The transient gate lease
    // serializes this check with `start_download`'s own Ignition guard.
    if let Some(active) = app.catalog.active_download() {
        match active.mode {
            crate::catalog::DownloadMode::Hf => {
                let model_path = Path::new(req.spec.model.trim());
                let target_dir = &active.target_dir;
                if super::paths_overlap(model_path, target_dir).await {
                    return Err(CatalogError::Conflict(format!(
                        "cannot start Ignition build from '{}' while download job {} ({}) is still writing to '{}'",
                        req.spec.model.trim(),
                        active.id,
                        active.repository,
                        target_dir.display()
                    )));
                }
            }
            crate::catalog::DownloadMode::Flare
                if target_nodes.iter().any(|n| crate::sys::is_local_node(n)) =>
            {
                return Err(CatalogError::Conflict(format!(
                    "cannot start Ignition build on the controller while flare download job {} ({}) is active",
                    active.id, active.repository
                )));
            }
            _ => {}
        }
    }

    if model_is_abs && !rank0_is_controller && !models_dir_shared {
        return Err(CatalogError::BadRequest(format!(
            "local checkpoint path '{}' is only mounted on the controller (models_dir is not a shared filesystem); use a recipe alias or Hugging Face repo id when targeting peer Spark '{rank0_node}'",
            req.spec.model.trim()
        )));
    }

    // Fail closed if ANY target Spark is absent, unreachable, or serving a group.
    for target in &target_nodes {
        let Some(ls_node) = ls
            .nodes
            .iter()
            .find(|n| n.name.eq_ignore_ascii_case(target))
        else {
            return Err(CatalogError::Conflict(format!(
                "node '{target}' is absent from Orbit listing; cannot verify idle state"
            )));
        };
        if !ls_node.reachable {
            return Err(CatalogError::Conflict(format!(
                "node '{target}' is unreachable in Orbit"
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
                "node '{target}' is currently serving group(s): {}. Stop or switch them off '{target}' before running Ignition.",
                busy_here.join(", ")
            )));
        }
    }

    // Resolve Rank 0 rendezvous host address for multi-node builds (off executor).
    let rank0_addr: Option<String> = if target_nodes.len() > 1 {
        let orbit_cfg = app.config.effective_orbit_config().map(Path::to_path_buf);
        let public_host = app.config.public_host.clone();
        let r0_lookup = rank0_node.clone();
        let rank0_is_controller = crate::sys::is_local_node(&r0_lookup);
        let addr = tokio::task::spawn_blocking(move || {
            let addrs = crate::ssh::load_orbit_addresses(orbit_cfg.as_deref());
            let lan_ip = if rank0_is_controller {
                crate::init::detect_lan_ip()
            } else {
                None
            };
            resolve_rank0_rendezvous_host(
                &r0_lookup,
                rank0_is_controller,
                &addrs,
                public_host.as_deref(),
                lan_ip.as_deref(),
            )
        })
        .await
        .map_err(|e| CatalogError::Internal(format!("rendezvous host resolution failed: {e}")))?
        .map_err(CatalogError::Conflict)?;
        Some(addr)
    } else {
        None
    };

    let mut built_peers_out: Vec<BuiltPeerCommand> = Vec::new();
    let begin_res = app.catalog.ignition.begin_job(&target_nodes, |id, rdv_port| {
        // Re-check leaf UPS outage flag inside the slot lock (covers UPS lease preemption).
        if app.ups.is_outage_blocking() {
            return Err(CatalogError::Conflict(
                "UPS power outage is active; Ignition builds are blocked until utility power returns"
                    .into(),
            ));
        }
        let rendezvous = rank0_addr.as_ref().map(|host| format!("{host}:{rdv_port}"));
        let multi_args = rendezvous.as_deref().map(|rdv| MultiNodeLaunchArgs {
            nodes: &target_nodes,
            rendezvous: rdv,
            roce_flag: roce_flag.as_deref(),
            checkpoint_token_file: None,
        });
        let built =
            build_ignition_rank0_and_peer_commands(&req.spec, Some(&models_dir), multi_args)
                .map_err(CatalogError::BadRequest)?;
        let mut ranks = Vec::with_capacity(target_nodes.len());
        ranks.push(IgnitionRankStatus {
            node: rank0_node.clone(),
            rank: 0,
            is_controller: rank0_is_controller,
            state: IgnitionStateKind::Running,
            command: Some(built.rank0.display.clone()),
            error: None,
        });
        for peer in &built.peers {
            ranks.push(IgnitionRankStatus {
                node: peer.node.clone(),
                rank: peer.rank,
                is_controller: crate::sys::is_local_node(&peer.node),
                state: IgnitionStateKind::Running,
                command: Some(peer.display.clone()),
                error: None,
            });
        }
        let mut initial_log = vec![format!(
            "[chaldea] starting Ignition TP{} build #{id} on [{}]: {}",
            target_nodes.len(),
            target_nodes.join(", "),
            built.rank0.display
        )];
        for peer in &built.peers {
            initial_log.push(format!(
                "[chaldea]   rank {} ({}): {}",
                peer.rank, peer.node, peer.display
            ));
        }
        built_peers_out = built.peers;
        Ok(IgnitionJob {
            id,
            state: IgnitionStateKind::Running,
            kind,
            binary: built.rank0.binary.to_owned(),
            model: req.spec.model.trim().to_owned(),
            node: rank0_node.clone(),
            nodes: target_nodes.clone(),
            tp_size: target_nodes.len() as u32,
            is_controller: rank0_is_controller,
            rendezvous,
            roce_flag: roce_flag.clone(),
            ranks,
            command: built.rank0.display,
            args: built.rank0.args,
            requested_by: key.to_owned(),
            started_at: now_millis(),
            finished_at: None,
            error: None,
            log: initial_log,
        })
    });
    drop(gate_lease);
    let (job, cancel_rx) = begin_res?;

    app.record_audit(
        "catalog",
        json!({
            "event": "ignition_started",
            "job": job.id,
            "node": job.node,
            "nodes": job.nodes,
            "tp_size": job.tp_size,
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
        run_ignition_job(app_bg, job_bg, built_peers_out, cancel_rx).await;
    });

    Ok(job)
}

async fn run_ignition_job(
    app: Arc<App>,
    job: IgnitionJob,
    peers: Vec<BuiltPeerCommand>,
    mut cancel_rx: watch::Receiver<Option<String>>,
) {
    let timeout = Duration::from_secs(app.config.catalog.timeout_seconds.max(3600));
    let job_id = job.id;

    let (final_state, final_error) = if peers.is_empty() {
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
            move |line| app_log.catalog.ignition.push_line(job_id, line),
        )
        .await;
        match outcome {
            SparkRunOutcome::Succeeded => {
                app.catalog
                    .ignition
                    .set_rank_state(job_id, 0, IgnitionStateKind::Succeeded, None);
                (IgnitionStateKind::Succeeded, None)
            }
            SparkRunOutcome::Failed(err) => {
                app.catalog.ignition.set_rank_state(
                    job_id,
                    0,
                    IgnitionStateKind::Failed,
                    Some(err.clone()),
                );
                (IgnitionStateKind::Failed, Some(err))
            }
            SparkRunOutcome::Cancelled(by) => {
                app.catalog
                    .ignition
                    .push_line(job_id, format!("[chaldea] cancelled by {by}"));
                app.catalog.ignition.set_rank_state(
                    job_id,
                    0,
                    IgnitionStateKind::Cancelled,
                    Some(format!("cancelled by {by}")),
                );
                (
                    IgnitionStateKind::Cancelled,
                    Some(format!("cancelled by {by}")),
                )
            }
        }
    } else {
        run_multi_node_ranks(&app, &job, peers, timeout, cancel_rx).await
    };

    if final_state == IgnitionStateKind::Succeeded {
        app.catalog.ignition.push_line(
            job_id,
            format!(
                "[chaldea] Ignition TP{} build #{job_id} succeeded (core published on {}) — refreshing core inventory",
                job.tp_size, job.node
            ),
        );
        app.invalidate().await;
        app.invalidate_cores().await;
        *app.catalog.core_cache.lock().await = None;
    }

    if let Some(done) = app.catalog.ignition.finish_job(job_id, |cur| {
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
                "nodes": done.nodes,
                "tp_size": done.tp_size,
                "kind": done.kind,
                "model": done.model,
                "error": done.error,
                "key": done.requested_by,
            }),
        )
        .await;
    }
}

// ---- Ephemeral Multi-Host Checkpoint Token Staging & Cleanup -----------------------------------

fn generate_checkpoint_token_hex() -> Result<String, String> {
    let mut bytes = [0u8; 32];
    getrandom::fill(&mut bytes).map_err(|e| format!("cannot generate checkpoint token: {e}"))?;
    let mut hex = String::with_capacity(64);
    for b in bytes {
        use std::fmt::Write;
        let _ = write!(&mut hex, "{b:02x}");
    }
    Ok(hex)
}

fn stage_local_checkpoint_token(
    state_dir: &Path,
    job_id: u64,
    token: &str,
) -> Result<PathBuf, String> {
    let dir = state_dir.join("ignition").join("tokens");
    crate::config::ensure_private_dir_0700(&dir)
        .map_err(|e| format!("cannot create Ignition token directory: {e}"))?;
    let path = dir.join(format!("job-{job_id}.token"));
    crate::config::write_atomic_bytes_0600(&path, token.as_bytes())
        .map_err(|e| format!("cannot write local checkpoint token file: {e}"))?;
    Ok(path)
}

fn build_remote_token_stage_cmdline(job_id: u64) -> String {
    const SCRIPT: &str = r#"umask 077 && dir="${XDG_RUNTIME_DIR:-$HOME/.local/state/chaldea/ignition-tokens}" && mkdir -p "$dir" && chmod 700 "$dir" && f="$(mktemp "$dir/job-$1.XXXXXX.token")" && { cat > "$f" && chmod 600 "$f" && printf '%s\n' "$f" || { rm -f -- "$f"; exit 1; }; }"#;
    let argv = vec![
        "bash".to_owned(),
        "-lc".to_owned(),
        SCRIPT.to_owned(),
        "_".to_owned(),
        job_id.to_string(),
    ];
    crate::util::shell_join(&argv)
}

fn build_remote_token_cleanup_cmdline(remote_path: &str) -> String {
    const SCRIPT: &str = r#"rm -f -- "$1""#;
    let argv = vec![
        "bash".to_owned(),
        "-lc".to_owned(),
        SCRIPT.to_owned(),
        "_".to_owned(),
        remote_path.to_owned(),
    ];
    crate::util::shell_join(&argv)
}

#[derive(Default)]
struct StagedCheckpointTokens {
    local_path: Option<PathBuf>,
    remote_paths: Vec<(String, String)>,
}

impl StagedCheckpointTokens {
    #[cfg(test)]
    fn from_local_for_test(path: PathBuf) -> Self {
        Self {
            local_path: Some(path),
            remote_paths: Vec::new(),
        }
    }

    async fn cleanup(&mut self, app: &App) {
        if let Some(path) = self.local_path.take() {
            let _ = tokio::fs::remove_file(&path).await;
        }
        let remotes = std::mem::take(&mut self.remote_paths);
        if remotes.is_empty() {
            return;
        }
        let orbit_cfg = app.config.effective_orbit_config().map(Path::to_path_buf);
        let orbit_addrs = tokio::task::spawn_blocking(move || {
            crate::ssh::load_orbit_addresses(orbit_cfg.as_deref())
        })
        .await
        .unwrap_or_default();
        for (node, remote_path) in remotes {
            let targets = crate::ssh::candidate_targets(&node, &app.config.ssh, &orbit_addrs);
            let rm_cmd = build_remote_token_cleanup_cmdline(&remote_path);
            for target in targets {
                let cmd = crate::ssh::build_peer_ssh_command(&target, &rm_cmd, 5, false);
                if let Ok(crate::proc_runner::BoundedOutcome::Exited(out)) =
                    crate::proc_runner::run_bounded_output(cmd, TOKEN_CLEANUP_TIMEOUT, 4096).await
                    && out.status.success()
                {
                    break;
                }
            }
        }
    }
}

impl Drop for StagedCheckpointTokens {
    fn drop(&mut self) {
        if let Some(path) = self.local_path.take() {
            let _ = std::fs::remove_file(path);
        }
    }
}

async fn probe_checkpoint_token_support(
    app: &App,
    rank0_node: &str,
    rank0_is_controller: bool,
    kind: IgnitionKind,
    cancel_rx: &mut watch::Receiver<Option<String>>,
) -> Result<bool, String> {
    let args = vec!["export".to_owned(), "--help".to_owned()];
    let collected = Arc::new(Mutex::new(String::new()));
    let sink = collected.clone();
    let outcome = run_on_spark(
        app,
        rank0_node,
        rank0_is_controller,
        kind,
        &args,
        IGNITION_HELP_TIMEOUT,
        false,
        Some(cancel_rx),
        move |line| {
            let mut guard = sink.lock().unwrap_or_else(|e| e.into_inner());
            if guard.len() >= MAX_IGNITION_HELP_BYTES {
                return;
            }
            if !guard.is_empty() {
                guard.push('\n');
            }
            let remaining = MAX_IGNITION_HELP_BYTES.saturating_sub(guard.len());
            if line.len() <= remaining {
                guard.push_str(&line);
            }
        },
    )
    .await;
    match outcome {
        SparkRunOutcome::Succeeded => Ok(collected
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .contains("--checkpoint-token-file")),
        SparkRunOutcome::Cancelled(by) => Err(by),
        SparkRunOutcome::Failed(_) => Ok(false),
    }
}

async fn stage_remote_checkpoint_token(
    app: &App,
    node: &str,
    job_id: u64,
    token: &str,
    orbit_addrs: &HashMap<String, String>,
) -> Result<String, String> {
    let targets = crate::ssh::candidate_targets(node, &app.config.ssh, orbit_addrs);
    let stage_cmdline = build_remote_token_stage_cmdline(job_id);
    let mut last_err = format!("cannot stage checkpoint token on peer '{node}' over SSH");
    for (idx, target) in targets.iter().enumerate() {
        let cmd = crate::ssh::build_peer_ssh_stdin_command(target, &stage_cmdline, 10);
        match crate::proc_runner::run_bounded_output_with_stdin(
            cmd,
            token.as_bytes(),
            TOKEN_STAGE_TIMEOUT,
            4096,
        )
        .await
        {
            Ok(crate::proc_runner::BoundedOutcome::Exited(out)) if out.status.success() => {
                let raw_path = String::from_utf8_lossy(&out.stdout).trim().to_owned();
                let validated = validate_checkpoint_token_path(&raw_path).map_err(|_| {
                    format!("peer '{node}' returned an invalid staged checkpoint token path")
                })?;
                return Ok(validated);
            }
            Ok(crate::proc_runner::BoundedOutcome::Exited(out)) => {
                if out.status.code() == Some(255) && idx + 1 < targets.len() {
                    last_err = format!("SSH transport to {target} failed while staging token");
                    continue;
                }
                return Err(format!(
                    "staging checkpoint token on peer '{node}' failed with status {}",
                    out.status
                        .code()
                        .map(|c| c.to_string())
                        .unwrap_or_else(|| "signal".into())
                ));
            }
            Ok(crate::proc_runner::BoundedOutcome::TimedOut) => {
                return Err(format!(
                    "staging checkpoint token on peer '{node}' timed out after {}s",
                    TOKEN_STAGE_TIMEOUT.as_secs()
                ));
            }
            Err(crate::proc_runner::RunError::Spawn(msg)) if idx + 1 < targets.len() => {
                last_err = format!("cannot spawn ssh to {target}: {msg}");
                continue;
            }
            Err(err) => {
                return Err(format!(
                    "cannot stage checkpoint token on peer '{node}': {err}"
                ));
            }
        }
    }
    Err(last_err)
}

async fn run_multi_node_ranks(
    app: &Arc<App>,
    job: &IgnitionJob,
    mut peers: Vec<BuiltPeerCommand>,
    timeout: Duration,
    mut ext_cancel_rx: watch::Receiver<Option<String>>,
) -> (IgnitionStateKind, Option<String>) {
    let job_id = job.id;
    let mut rank0_args = job.args.clone();
    let mut staged_tokens = StagedCheckpointTokens::default();

    // Probe Rank 0 Ignition CLI for `--checkpoint-token-file` support (Protocol 7 / v0.7.10+).
    // Pre-v0.7.10 clusters omit `--checkpoint-token-file` cleanly without breaking builds.
    let supports_checkpoint_token = match probe_checkpoint_token_support(
        app,
        &job.node,
        job.is_controller,
        job.kind,
        &mut ext_cancel_rx,
    )
    .await
    {
        Ok(supported) => supported,
        Err(by) => {
            app.catalog
                .ignition
                .push_line(job_id, format!("[chaldea] cancelled by {by}"));
            return (
                IgnitionStateKind::Cancelled,
                Some(format!("cancelled by {by}")),
            );
        }
    };
    if supports_checkpoint_token {
        let token = match generate_checkpoint_token_hex() {
            Ok(t) => t,
            Err(err) => {
                app.catalog
                    .ignition
                    .push_line(job_id, format!("[chaldea] {err}"));
                return (IgnitionStateKind::Failed, Some(err));
            }
        };
        let test_override = app.catalog.ignition.test_bin_override().is_some();
        let any_remote = (!job.is_controller && !test_override)
            || peers
                .iter()
                .any(|p| !crate::sys::is_local_node(&p.node) && !test_override);
        let orbit_addrs = if any_remote {
            let orbit_cfg = app.config.effective_orbit_config().map(Path::to_path_buf);
            tokio::task::spawn_blocking(move || {
                crate::ssh::load_orbit_addresses(orbit_cfg.as_deref())
            })
            .await
            .unwrap_or_default()
        } else {
            HashMap::new()
        };

        let mut local_token_path_str: Option<String> = None;
        let mut ensure_local = || -> Result<String, String> {
            if let Some(ref existing) = local_token_path_str {
                return Ok(existing.clone());
            }
            let p = stage_local_checkpoint_token(&app.state_directory, job_id, &token)?;
            let s = p.to_string_lossy().into_owned();
            let valid = validate_checkpoint_token_path(&s)?;
            staged_tokens.local_path = Some(p);
            local_token_path_str = Some(valid.clone());
            Ok(valid)
        };

        let r0_token_res = if job.is_controller || test_override {
            ensure_local()
        } else {
            match stage_remote_checkpoint_token(app, &job.node, job_id, &token, &orbit_addrs).await
            {
                Ok(p) => {
                    staged_tokens
                        .remote_paths
                        .push((job.node.clone(), p.clone()));
                    Ok(p)
                }
                Err(e) => Err(e),
            }
        };
        let r0_token_path = match r0_token_res {
            Ok(p) => p,
            Err(err) => {
                staged_tokens.cleanup(app).await;
                app.catalog
                    .ignition
                    .push_line(job_id, format!("[chaldea] {err}"));
                return (IgnitionStateKind::Failed, Some(err));
            }
        };
        if let Err(err) = append_checkpoint_token_to_export_args(&mut rank0_args, &r0_token_path) {
            staged_tokens.cleanup(app).await;
            return (IgnitionStateKind::Failed, Some(err));
        }

        for peer in &mut peers {
            let peer_local = crate::sys::is_local_node(&peer.node) || test_override;
            let p_token_res = if peer_local {
                ensure_local()
            } else {
                match stage_remote_checkpoint_token(app, &peer.node, job_id, &token, &orbit_addrs)
                    .await
                {
                    Ok(p) => {
                        staged_tokens
                            .remote_paths
                            .push((peer.node.clone(), p.clone()));
                        Ok(p)
                    }
                    Err(e) => Err(e),
                }
            };
            let p_token_path = match p_token_res {
                Ok(p) => p,
                Err(err) => {
                    staged_tokens.cleanup(app).await;
                    app.catalog
                        .ignition
                        .push_line(job_id, format!("[chaldea] {err}"));
                    return (IgnitionStateKind::Failed, Some(err));
                }
            };
            if let Err(err) = insert_checkpoint_token_in_join_args(&mut peer.args, &p_token_path) {
                staged_tokens.cleanup(app).await;
                return (IgnitionStateKind::Failed, Some(err));
            }
        }

        app.catalog.ignition.push_line(
            job_id,
            format!(
                "[chaldea] staged ephemeral checkpoint token file (0600) across {} ranks",
                peers.len() + 1
            ),
        );
    }

    let (abort_tx, abort_rx) = watch::channel::<Option<String>>(None);
    let operator_cancelled = Arc::new(Mutex::new(None::<String>));

    // Forward external cancellation into the shared per-rank `abort_tx`.
    let abort_fwd = abort_tx.clone();
    let op_cancel_fwd = operator_cancelled.clone();
    let cancel_bridge = tokio::spawn(async move {
        if let Some(by) = ext_cancel_rx.borrow().clone() {
            *op_cancel_fwd.lock().unwrap_or_else(|e| e.into_inner()) = Some(by.clone());
            let _ = abort_fwd.send(Some(by));
            return;
        }
        while ext_cancel_rx.changed().await.is_ok() {
            if let Some(by) = ext_cancel_rx.borrow().clone() {
                *op_cancel_fwd.lock().unwrap_or_else(|e| e.into_inner()) = Some(by.clone());
                let _ = abort_fwd.send(Some(by));
                break;
            }
        }
    });

    // Spawn Rank 0 first so it binds the rendezvous TCP listener before peers dial in.
    let mut handles = Vec::with_capacity(peers.len() + 1);
    {
        let app_r0 = app.clone();
        let node_r0 = job.node.clone();
        let args_r0 = rank0_args;
        let kind = job.kind;
        let is_ctrl = job.is_controller;
        let mut rx_r0 = abort_rx.clone();
        let abort_on_err = abort_tx.clone();
        handles.push(tokio::spawn(async move {
            let log_app = app_r0.clone();
            let prefix = format!("[r0 · {node_r0}] ");
            let outcome = run_on_spark(
                &app_r0,
                &node_r0,
                is_ctrl,
                kind,
                &args_r0,
                timeout,
                true,
                Some(&mut rx_r0),
                move |line| {
                    log_app
                        .catalog
                        .ignition
                        .push_line(job_id, format!("{prefix}{line}"));
                },
            )
            .await;
            if let SparkRunOutcome::Failed(ref err) = outcome {
                let _ = abort_on_err.send(Some(format!("rank 0 ({node_r0}) failed: {err}")));
            }
            (0u32, node_r0, outcome)
        }));
    }

    // Brief headstart for Rank 0 to open its rendezvous socket (abortable immediately).
    let mut wait_rx = abort_rx.clone();
    let aborted_early = if wait_rx.borrow().is_some() {
        true
    } else {
        tokio::select! {
            _ = tokio::time::sleep(MULTI_NODE_RANK0_HEADSTART) => wait_rx.borrow().is_some(),
            _ = wait_rx.changed() => wait_rx.borrow().is_some(),
        }
    };

    if !aborted_early {
        for peer in peers {
            let app_p = app.clone();
            let node_p = peer.node.clone();
            let rank = peer.rank;
            let args_p = peer.args;
            let kind = job.kind;
            let is_ctrl = crate::sys::is_local_node(&node_p);
            let mut rx_p = abort_rx.clone();
            let abort_on_err = abort_tx.clone();
            handles.push(tokio::spawn(async move {
                let log_app = app_p.clone();
                let prefix = format!("[r{rank} · {node_p}] ");
                let outcome = run_on_spark(
                    &app_p,
                    &node_p,
                    is_ctrl,
                    kind,
                    &args_p,
                    timeout,
                    true,
                    Some(&mut rx_p),
                    move |line| {
                        log_app
                            .catalog
                            .ignition
                            .push_line(job_id, format!("{prefix}{line}"));
                    },
                )
                .await;
                if let SparkRunOutcome::Failed(ref err) = outcome {
                    let _ =
                        abort_on_err.send(Some(format!("rank {rank} ({node_p}) failed: {err}")));
                }
                (rank, node_p, outcome)
            }));
        }
    } else {
        for peer in peers {
            app.catalog.ignition.set_rank_state(
                job_id,
                peer.rank,
                IgnitionStateKind::Cancelled,
                Some("aborted before peer join".into()),
            );
        }
    }

    let mut first_err: Option<String> = None;
    for handle in handles {
        match handle.await {
            Ok((rank, _node, SparkRunOutcome::Succeeded)) => {
                app.catalog.ignition.set_rank_state(
                    job_id,
                    rank,
                    IgnitionStateKind::Succeeded,
                    None,
                );
            }
            Ok((rank, node, SparkRunOutcome::Failed(err))) => {
                app.catalog.ignition.set_rank_state(
                    job_id,
                    rank,
                    IgnitionStateKind::Failed,
                    Some(err.clone()),
                );
                if first_err.is_none() {
                    first_err = Some(format!("rank {rank} ({node}): {err}"));
                }
            }
            Ok((rank, _node, SparkRunOutcome::Cancelled(reason))) => {
                app.catalog.ignition.set_rank_state(
                    job_id,
                    rank,
                    IgnitionStateKind::Cancelled,
                    Some(reason),
                );
            }
            Err(join_err) => {
                if first_err.is_none() {
                    first_err = Some(format!("rank task failed: {join_err}"));
                }
            }
        }
    }
    cancel_bridge.abort();
    staged_tokens.cleanup(app).await;

    if let Some(by) = operator_cancelled
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .clone()
    {
        app.catalog
            .ignition
            .push_line(job_id, format!("[chaldea] cancelled by {by}"));
        return (
            IgnitionStateKind::Cancelled,
            Some(format!("cancelled by {by}")),
        );
    }
    if let Some(err) = first_err {
        (IgnitionStateKind::Failed, Some(err))
    } else {
        (IgnitionStateKind::Succeeded, None)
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
        // Seed legacy single-slot `ignition-job.json` to verify one-way migration + reconciliation.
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
        let legacy_path = dir.join("ignition-job.json");
        crate::config::write_atomic_json_0600(&legacy_path, &running).unwrap();

        let reopened = IgnitionState::open(&dir);
        let (active, cur, hist) = reopened.snapshot();
        assert!(active.is_empty());
        let cur = cur.expect("reconciled job");
        assert_eq!(cur.state, IgnitionStateKind::Failed);
        assert_eq!(cur.nodes, vec!["spark-3".to_owned()]);
        assert_eq!(cur.tp_size, 1);
        assert!(cur.finished_at.is_some());
        assert_eq!(hist.len(), 1);
        assert!(reopened.active_nodes().is_empty());
        let new_path = dir.join("ignition-jobs.json");
        let mode = std::fs::metadata(&new_path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600, "ignition-jobs.json must stay private 0600");

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn checkpoint_token_generation_remote_scripts_and_drop_cleanup() {
        let tok1 = generate_checkpoint_token_hex().unwrap();
        let tok2 = generate_checkpoint_token_hex().unwrap();
        assert_eq!(tok1.len(), 64);
        assert!(tok1.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')));
        assert_ne!(tok1, tok2);

        let stage_cmd = build_remote_token_stage_cmdline(42);
        assert!(stage_cmd.starts_with("bash -lc "));
        assert!(stage_cmd.contains("umask 077"));
        assert!(stage_cmd.contains("chmod 700"));
        assert!(stage_cmd.contains("chmod 600"));
        assert!(stage_cmd.contains("mktemp"));
        assert!(stage_cmd.contains("$HOME/.local/state/chaldea/ignition-tokens"));
        assert!(
            !stage_cmd.contains("/tmp/chaldea-ignition"),
            "remote token staging must not use shared /tmp/chaldea-ignition: {stage_cmd}"
        );
        assert!(stage_cmd.ends_with(" _ 42"));

        let evil_path = "/home/user/.local/state/chaldea/ignition-tokens/job-42.abc123.token";
        let rm_cmd = build_remote_token_cleanup_cmdline(evil_path);
        assert!(rm_cmd.starts_with("bash -lc "));
        let (script_part, positional_part) = rm_cmd.split_once(" _ ").unwrap();
        assert!(!script_part.contains(evil_path));
        assert!(positional_part.contains(evil_path));

        // Execute the generated stage + cleanup scripts against a private temp HOME (with XDG_RUNTIME_DIR unset)
        // to verify O_CREAT|O_EXCL mktemp, 0700 dir, 0600 file, exact token content, and cleanup.
        let fake_home = std::env::temp_dir().join(format!(
            "chaldea-ign-remote-stage-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&fake_home).unwrap();
        let mut child = std::process::Command::new("sh")
            .args(["-c", &stage_cmd])
            .env("HOME", &fake_home)
            .env_remove("XDG_RUNTIME_DIR")
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        {
            use std::io::Write;
            child
                .stdin
                .as_mut()
                .unwrap()
                .write_all(tok1.as_bytes())
                .unwrap();
        }
        let out = child.wait_with_output().unwrap();
        assert!(
            out.status.success(),
            "remote stage script failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        let staged_remote = PathBuf::from(String::from_utf8_lossy(&out.stdout).trim());
        assert!(staged_remote.starts_with(fake_home.join(".local/state/chaldea/ignition-tokens")));
        assert!(staged_remote.is_file());
        assert_eq!(
            std::fs::metadata(staged_remote.parent().unwrap())
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o700
        );
        assert_eq!(
            std::fs::metadata(&staged_remote)
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o600
        );
        assert_eq!(std::fs::read_to_string(&staged_remote).unwrap(), tok1);

        let cleanup_real = build_remote_token_cleanup_cmdline(staged_remote.to_str().unwrap());
        let rm_out = std::process::Command::new("sh")
            .args(["-c", &cleanup_real])
            .output()
            .unwrap();
        assert!(rm_out.status.success());
        assert!(!staged_remote.exists());
        let _ = std::fs::remove_dir_all(&fake_home);

        // Dropping `StagedCheckpointTokens` removes the local token file synchronously.
        let dir = std::env::temp_dir().join(format!(
            "chaldea-ign-tok-drop-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let token_path = stage_local_checkpoint_token(&dir, 9, &tok1).unwrap();
        assert!(token_path.is_file());
        let dir_mode = std::fs::metadata(token_path.parent().unwrap())
            .unwrap()
            .permissions()
            .mode()
            & 0o777;
        let file_mode = std::fs::metadata(&token_path).unwrap().permissions().mode() & 0o777;
        assert_eq!(dir_mode, 0o700);
        assert_eq!(file_mode, 0o600);
        assert_eq!(std::fs::read_to_string(&token_path).unwrap(), tok1);

        {
            let _guard = StagedCheckpointTokens::from_local_for_test(token_path.clone());
        }
        assert!(
            !token_path.exists(),
            "local checkpoint token file must be deleted on Drop"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }
}
