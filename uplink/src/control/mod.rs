//! Starting, stopping and switching groups.
//!
//! One operation runs at a time. A request returns at once with the operation, which a task
//! then carries through its phases; `GET /api/operation` shows it while it runs and after it
//! ended. Uplink never restarts anything by itself: a failed start stays failed, with the
//! launch's output in the operation's log.
//!
//! The phases of a start are `preparing` (the configured `pre_start` command), `starting`
//! (`flare orbit run --name NAME --detach`) and `loading` (until rank zero's metrics appear in
//! the metrics stream). A switch stops the groups holding the target's nodes first.

use std::collections::VecDeque;
use std::process::ExitStatus;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::process::Command;
use tokio::sync::{broadcast, watch};

use crate::api::App;
use crate::comfy;
use crate::config::{ComfyConfig, ServiceConfig, TopologyConfig, TopologyKind};
use crate::flare::Ls;
use crate::notify;
use crate::services::{self, RegisteredService};

mod exec;
mod ops;
#[cfg(test)]
mod tests;
mod topology;
mod watchdog;

pub use self::exec::StopDrain;
pub use self::ops::{
    FleetDownOutcome, LaunchResult, comfy_start, comfy_stop, fleet_down, full_restart, full_start,
    full_stop, launch_custom, purge_cluster, remove_group, service_start, service_stop, start,
    stop, switch,
};
pub(crate) use self::ops::{comfy_stop_for_ups, service_stop_for_ups, stop_for_ups};
pub use self::topology::{
    OrbitRunSpec, build_orbit_run, compute_placements, ordered_topology_nodes, suggest_serving_port,
};
pub(crate) use self::topology::{is_safe_token, resolve_roce_transport};
#[cfg(test)]
pub use self::watchdog::spawn_exit_watcher;
pub use self::watchdog::{check_rdma_links_for_nodes, rdma_degraded_nodes, run_exit_watcher};

use self::exec::{
    DrainPolicy, Plan, PlannedStop, StartSpec, active, audit, carry, holders, running,
};
#[cfg(test)]
use self::exec::{last_error, started_launch, started_url};
use self::watchdog::combine_warnings;
#[cfg(test)]
use self::watchdog::{detect_low_memory_nodes, detect_thermal_throttles, detect_unreachable_nodes};

/// Lines of command output an operation keeps.
const LOG_LINES: usize = 400;
/// How often a start looks for its launch in the metrics stream.
const POLL: Duration = Duration::from_millis(250);
/// How often a start falls back to one-shot `flare orbit metrics` when `--watch` is down.
const FALLBACK_POLL: Duration = Duration::from_secs(2);
/// How long `flare orbit stop` may take; it waits for the ranks to drain.
const STOP_TIMEOUT: Duration = Duration::from_secs(600);
/// How long the retained output of a failed launch is read for.
const TAIL_TIMEOUT: Duration = Duration::from_secs(3);

type CancelRx = watch::Receiver<Option<String>>;

enum StepError {
    Failed(String),
    DrainTimeout(String),
    Cancelled(String),
}

fn is_false(b: &bool) -> bool {
    !*b
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OperationKind {
    Start,
    Stop,
    Switch,
    Launch,
    Remove,
    Purge,
    ComfyStart,
    ComfyStop,
    ServiceStart,
    ServiceStop,
    FullStart,
    FullStop,
    FullRestart,
}

impl OperationKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Start => "start",
            Self::Stop => "stop",
            Self::Switch => "switch",
            Self::Launch => "launch",
            Self::Remove => "remove",
            Self::Purge => "purge",
            Self::ComfyStart => "comfy_start",
            Self::ComfyStop => "comfy_stop",
            Self::ServiceStart => "service_start",
            Self::ServiceStop => "service_stop",
            Self::FullStart => "full_start",
            Self::FullStop => "full_stop",
            Self::FullRestart => "full_restart",
        }
    }

    /// Whether a failed operation of this kind fires `notify.on_start_failure`.
    /// Uses an exhaustive match so adding a new `OperationKind` requires an explicit decision.
    fn triggers_start_failure_notify(self) -> bool {
        match self {
            Self::Start | Self::Switch | Self::ComfyStart | Self::FullStart | Self::FullRestart => {
                true
            }
            Self::Stop
            | Self::Launch
            | Self::Remove
            | Self::Purge
            | Self::ComfyStop
            | Self::ServiceStart
            | Self::ServiceStop
            | Self::FullStop => false,
        }
    }
}

impl std::fmt::Display for OperationKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OperationState {
    Running,
    Succeeded,
    Failed,
    Cancelled,
}

impl OperationState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Running => "running",
            Self::Succeeded => "succeeded",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
        }
    }
}

impl std::fmt::Display for OperationState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OperationPhase {
    Draining,
    StoppingComfy,
    StoppingService,
    Stopping,
    Preparing,
    Starting,
    Loading,
    StartingComfy,
    StartingService,
    Serving,
    Ready,
    Stopped,
    Removed,
    Purged,
    Interrupted,
}

impl OperationPhase {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Draining => "draining",
            Self::StoppingComfy => "stopping_comfy",
            Self::StoppingService => "stopping_service",
            Self::Stopping => "stopping",
            Self::Preparing => "preparing",
            Self::Starting => "starting",
            Self::Loading => "loading",
            Self::StartingComfy => "starting_comfy",
            Self::StartingService => "starting_service",
            Self::Serving => "serving",
            Self::Ready => "ready",
            Self::Stopped => "stopped",
            Self::Removed => "removed",
            Self::Purged => "purged",
            Self::Interrupted => "interrupted",
        }
    }
}

impl std::fmt::Display for OperationPhase {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Operation {
    pub id: u64,
    pub kind: OperationKind,
    /// The group to start/stop, or `"comfy"` for ComfyUI-only operations.
    pub group: String,
    /// Groups a switch or full stop/restart stops first.
    #[serde(default)]
    pub stops: Vec<String>,
    pub state: OperationState,
    pub phase: OperationPhase,
    /// The launch a start created.
    pub launch: Option<String>,
    pub error: Option<String>,
    /// True when the operation failed specifically because a non-forced graceful drain timed out.
    #[serde(default, skip_serializing_if = "is_false")]
    pub drain_timed_out: bool,
    /// Optional non-blocking warning (e.g. starting Flare while ComfyUI is running).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub warning: Option<String>,
    /// Unix milliseconds.
    pub started_at: u64,
    pub finished_at: Option<u64>,
    /// Name of the API key that asked.
    pub requested_by: String,
    /// Output of the commands the operation ran, oldest first.
    #[serde(default)]
    pub log: Vec<String>,
}

#[derive(Clone, Debug)]
pub enum OperationEvent {
    State(Box<Operation>),
    Line { id: u64, line: String },
}

pub fn operation_event_to_json(ev: &OperationEvent) -> (&'static str, Value) {
    match ev {
        OperationEvent::State(op) => ("state", json!(op)),
        OperationEvent::Line { id, line } => ("line", json!({ "id": id, "line": line })),
    }
}

#[derive(Default)]
struct ControlState {
    current: Option<Operation>,
    cancel: Option<(u64, watch::Sender<Option<String>>)>,
    lease: Option<crate::api::FleetLeaseGuard>,
}

/// Tolerant on-disk representation for `last-operation.json`.
///
/// Parses known variants directly through `OperationKind`/`OperationState`/`OperationPhase`
/// serde deserialization (avoiding manual string tables that can drift), while falling back
/// with a warning on legacy pre-CR-16 fallback strings (`kind: "operation"`, `phase: "unknown"`,
/// `"cancelled"`, `"failed"`) so persisted crash/restart logs are never silently discarded.
#[derive(Deserialize)]
struct PersistedOperation {
    id: u64,
    kind: String,
    group: String,
    #[serde(default)]
    stops: Vec<String>,
    state: String,
    phase: String,
    launch: Option<String>,
    error: Option<String>,
    warning: Option<String>,
    started_at: u64,
    finished_at: Option<u64>,
    requested_by: String,
    #[serde(default)]
    log: Vec<String>,
}

impl PersistedOperation {
    fn into_operation(self) -> Operation {
        let kind = serde_json::from_value::<OperationKind>(Value::String(self.kind.clone()))
            .unwrap_or_else(|_| {
                let fallback = if self.group == "cluster" {
                    OperationKind::Purge
                } else {
                    OperationKind::Launch
                };
                if tracing::dispatcher::has_been_set() {
                    tracing::warn!(
                        raw_kind = %self.kind,
                        recovered_kind = %fallback,
                        "persisted last-operation.json had unrecognized kind"
                    );
                } else {
                    eprintln!(
                        "chaldea uplink: persisted last-operation.json had unrecognized kind {:?}; recovering as {}",
                        self.kind, fallback
                    );
                }
                fallback
            });
        let state = serde_json::from_value::<OperationState>(Value::String(self.state.clone()))
            .unwrap_or_else(|_| {
                if tracing::dispatcher::has_been_set() {
                    tracing::warn!(
                        raw_state = %self.state,
                        "persisted last-operation.json had unrecognized state; recovering as failed"
                    );
                } else {
                    eprintln!(
                        "chaldea uplink: persisted last-operation.json had unrecognized state {:?}; recovering as failed",
                        self.state
                    );
                }
                OperationState::Failed
            });
        let phase = serde_json::from_value::<OperationPhase>(Value::String(self.phase.clone()))
            .unwrap_or_else(|_| {
                let fallback = if state == OperationState::Succeeded {
                    match kind {
                        OperationKind::Stop
                        | OperationKind::ComfyStop
                        | OperationKind::FullStop
                        | OperationKind::ServiceStop => OperationPhase::Stopped,
                        OperationKind::ComfyStart
                        | OperationKind::FullStart
                        | OperationKind::FullRestart
                        | OperationKind::ServiceStart => OperationPhase::Ready,
                        OperationKind::Purge => OperationPhase::Purged,
                        OperationKind::Remove => OperationPhase::Removed,
                        OperationKind::Start | OperationKind::Switch | OperationKind::Launch => {
                            OperationPhase::Serving
                        }
                    }
                } else {
                    OperationPhase::Interrupted
                };
                if tracing::dispatcher::has_been_set() {
                    tracing::warn!(
                        raw_phase = %self.phase,
                        recovered_phase = %fallback,
                        "persisted last-operation.json had unrecognized phase"
                    );
                } else {
                    eprintln!(
                        "chaldea uplink: persisted last-operation.json had unrecognized phase {:?}; recovering as {}",
                        self.phase, fallback
                    );
                }
                fallback
            });
        Operation {
            id: self.id,
            kind,
            group: self.group,
            stops: self.stops,
            state,
            phase,
            launch: self.launch,
            error: self.error,
            drain_timed_out: false,
            warning: self.warning,
            started_at: self.started_at,
            finished_at: self.finished_at,
            requested_by: self.requested_by,
            log: self.log,
        }
    }
}

fn persist_operation_file(path: &std::path::Path, op: &Operation) {
    let _ = crate::config::write_atomic_json_0600(path, op);
}

/// The operation in progress, or the last one.
pub struct Control {
    state: Mutex<ControlState>,
    next: AtomicU64,
    events: broadcast::Sender<OperationEvent>,
    persist_path: Option<std::path::PathBuf>,
}

impl Default for Control {
    fn default() -> Self {
        let (events, _) = broadcast::channel(256);
        Self {
            state: Mutex::default(),
            next: AtomicU64::new(0),
            events,
            persist_path: None,
        }
    }
}

use crate::util::now_millis;

impl Control {
    /// Load any persisted last operation from `state_directory/last-operation.json`.
    /// If Uplink restarted while an operation was `"running"`, reconcile it to `"failed"` /
    /// `"interrupted"` so its log and outcome are never silently lost.
    /// Legacy fallback strings written by pre-CR-16 Uplink (`kind: "operation"`, `phase: "unknown"`,
    /// `"cancelled"`, `"failed"`) are recovered with a warning rather than discarded; if the file
    /// is structurally unreadable, a warning is logged and any top-level `id` is still salvaged to
    /// preserve operation ID monotonicity.
    pub fn open(state_directory: &std::path::Path) -> Self {
        let (events, _) = broadcast::channel(256);
        let persist_path = state_directory.join("last-operation.json");
        let mut current = None;
        let mut next_id = 0u64;

        if let Ok(text) = std::fs::read_to_string(&persist_path) {
            match serde_json::from_str::<PersistedOperation>(&text) {
                Ok(persisted) => {
                    let mut op = persisted.into_operation();
                    next_id = op.id;
                    if op.state == OperationState::Running {
                        op.state = OperationState::Failed;
                        op.phase = OperationPhase::Interrupted;
                        op.error =
                            Some("interrupted by Uplink restart before completion".to_owned());
                        op.finished_at = Some(now_millis());
                        if op.log.len() == LOG_LINES {
                            op.log.remove(0);
                        }
                        op.log.push(
                            "operation interrupted: Uplink restarted before completion".to_owned(),
                        );
                        persist_operation_file(&persist_path, &op);
                    }
                    current = Some(op);
                }
                Err(err) => {
                    if tracing::dispatcher::has_been_set() {
                        tracing::warn!(
                            path = %persist_path.display(),
                            error = %err,
                            "could not parse persisted last-operation.json"
                        );
                    } else {
                        eprintln!(
                            "chaldea uplink: could not parse {}: {err}",
                            persist_path.display()
                        );
                    }
                    if let Ok(val) = serde_json::from_str::<Value>(&text)
                        && let Some(id) = val.get("id").and_then(Value::as_u64)
                    {
                        next_id = id;
                    }
                }
            }
        }

        Self {
            state: Mutex::new(ControlState {
                current,
                cancel: None,
                lease: None,
            }),
            next: AtomicU64::new(next_id),
            events,
            persist_path: Some(persist_path),
        }
    }

    fn persist_if_enabled(&self, op: &Operation) {
        if let Some(path) = &self.persist_path {
            persist_operation_file(path, op);
        }
    }

    /// Mark any still-running operation as interrupted right before Uplink exits so its
    /// retained log and outcome survive the restart.
    pub fn mark_shutdown_interrupted(&self) {
        let updated = {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            let updated = state
                .current
                .as_mut()
                .filter(|op| op.state == OperationState::Running)
                .map(|op| {
                    op.state = OperationState::Failed;
                    op.phase = OperationPhase::Interrupted;
                    op.error = Some("interrupted by Uplink shutdown".to_owned());
                    op.finished_at = Some(now_millis());
                    if op.log.len() == LOG_LINES {
                        op.log.remove(0);
                    }
                    op.log
                        .push("operation interrupted: Uplink shutting down".to_owned());
                    op.clone()
                });
            if updated.is_some() {
                state.lease = None;
            }
            updated
        };
        if let Some(op) = updated {
            tracing::warn!(
                op_id = op.id,
                kind = %op.kind,
                group = %op.group,
                "marked running operation interrupted on shutdown"
            );
            self.persist_if_enabled(&op);
            let _ = self.events.send(OperationEvent::State(Box::new(op)));
        }
    }
    pub fn snapshot(&self) -> Option<Operation> {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .current
            .clone()
    }

    pub fn subscribe(&self) -> broadcast::Receiver<OperationEvent> {
        self.events.subscribe()
    }

    pub fn subscriber_count(&self) -> usize {
        self.events.receiver_count()
    }

    /// The running operation, if one is currently in progress.
    pub fn running(&self) -> Option<Operation> {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .current
            .as_ref()
            .filter(|op| op.state == OperationState::Running)
            .cloned()
    }

    #[allow(clippy::too_many_arguments)]
    fn begin_with_lease(
        &self,
        app: &App,
        kind: OperationKind,
        group: &str,
        stops: Vec<String>,
        initial_phase: OperationPhase,
        warning: Option<String>,
        key: &str,
    ) -> Result<(Operation, CancelRx), Refusal> {
        self.begin_with_lease_inner(app, kind, group, stops, initial_phase, warning, key, false)
            .map(|(op, rx, _)| (op, rx))
    }

    /// Insert a new `Running` operation into `state`, release the mutex, persist to disk, and
    /// broadcast the state transition to subscribers.
    #[allow(clippy::too_many_arguments)]
    fn insert_and_publish(
        &self,
        mut state: std::sync::MutexGuard<'_, ControlState>,
        kind: OperationKind,
        group: &str,
        stops: Vec<String>,
        initial_phase: OperationPhase,
        warning: Option<String>,
        key: &str,
        lease: Option<crate::api::FleetLeaseGuard>,
    ) -> (Operation, CancelRx) {
        let id = self.next.fetch_add(1, Ordering::Relaxed) + 1;
        let mut log = Vec::new();
        if let Some(w) = &warning {
            log.push(format!("warning: {w}"));
        }
        let operation = Operation {
            id,
            kind,
            group: group.to_owned(),
            phase: initial_phase,
            stops,
            state: OperationState::Running,
            launch: None,
            error: None,
            drain_timed_out: false,
            warning,
            started_at: now_millis(),
            finished_at: None,
            requested_by: key.to_owned(),
            log,
        };
        let (tx, rx) = watch::channel(None);
        state.current = Some(operation.clone());
        state.cancel = Some((id, tx));
        state.lease = lease;
        drop(state);
        self.persist_if_enabled(&operation);
        let _ = self
            .events
            .send(OperationEvent::State(Box::new(operation.clone())));
        (operation, rx)
    }

    #[allow(clippy::too_many_arguments)]
    fn begin_with_optional_lease(
        &self,
        kind: OperationKind,
        group: &str,
        stops: Vec<String>,
        initial_phase: OperationPhase,
        warning: Option<String>,
        key: &str,
        lease: Option<crate::api::FleetLeaseGuard>,
    ) -> Result<(Operation, CancelRx), Box<Operation>> {
        let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(running) = state
            .current
            .as_ref()
            .filter(|op| op.state == OperationState::Running)
        {
            return Err(Box::new(running.clone()));
        }
        Ok(self.insert_and_publish(
            state,
            kind,
            group,
            stops,
            initial_phase,
            warning,
            key,
            lease,
        ))
    }

    #[allow(clippy::too_many_arguments)]
    fn begin_with_lease_inner(
        &self,
        app: &App,
        kind: OperationKind,
        group: &str,
        stops: Vec<String>,
        initial_phase: OperationPhase,
        warning: Option<String>,
        key: &str,
        preempt_lease: bool,
    ) -> Result<(Operation, CancelRx, Option<crate::api::FleetLeaseHolder>), Refusal> {
        let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(running) = state
            .current
            .as_ref()
            .filter(|op| op.state == OperationState::Running)
        {
            return Err(Refusal::Busy(Box::new(running.clone())));
        }
        let (lease, preempted) = if preempt_lease {
            if app.ups.is_shutdown_executing() {
                return Err(Refusal::FleetBusy {
                    owner: "maintenance".into(),
                    reason: "UPS emergency shutdown in progress".into(),
                });
            }
            let (guard, prev) = app
                .fleet_lease
                .preempt_unless_owner("maintenance", "control", format!("{kind} {group} (UPS)"))
                .map_err(|h| Refusal::FleetBusy {
                    owner: h.owner.to_owned(),
                    reason: h.reason,
                })?;
            if let Some(ref prev) = prev {
                tracing::warn!(
                    prev_owner = prev.owner,
                    prev_reason = %prev.reason,
                    "UPS emergency unload preempted active fleet lease"
                );
            }
            (guard, prev)
        } else {
            let guard = app
                .fleet_lease
                .try_acquire("control", format!("{kind} {group}"))
                .map_err(|h| Refusal::FleetBusy {
                    owner: h.owner.to_owned(),
                    reason: h.reason,
                })?;
            (guard, None)
        };
        let (operation, rx) = self.insert_and_publish(
            state,
            kind,
            group,
            stops,
            initial_phase,
            warning,
            key,
            Some(lease),
        );
        Ok((operation, rx, preempted))
    }

    /// Record a new operation while taking ownership of an already-acquired `FleetLeaseGuard`
    /// (e.g. `fleet_down` holds the lease across its probes before committing to stop).
    #[allow(clippy::too_many_arguments)]
    fn begin_with_held_lease(
        &self,
        kind: OperationKind,
        group: &str,
        stops: Vec<String>,
        initial_phase: OperationPhase,
        warning: Option<String>,
        key: &str,
        lease: crate::api::FleetLeaseGuard,
    ) -> Result<(Operation, CancelRx), Refusal> {
        self.begin_with_optional_lease(kind, group, stops, initial_phase, warning, key, Some(lease))
            .map_err(Refusal::Busy)
    }

    /// Record a new operation, unless one is running; that one is returned instead.
    #[cfg(test)]
    fn begin(
        &self,
        kind: OperationKind,
        group: &str,
        stops: Vec<String>,
        initial_phase: OperationPhase,
        warning: Option<String>,
        key: &str,
    ) -> Result<(Operation, CancelRx), Box<Operation>> {
        self.begin_with_optional_lease(kind, group, stops, initial_phase, warning, key, None)
    }

    /// Request cancellation of the currently running operation.
    pub fn cancel(&self, key: &str) -> Result<Operation, String> {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let ControlState {
            current, cancel, ..
        } = &mut *state;
        let Some(op) = current
            .as_mut()
            .filter(|op| op.state == OperationState::Running)
        else {
            return Err("no operation is running".into());
        };
        let id = op.id;
        let already = cancel
            .as_ref()
            .is_some_and(|(cid, tx)| *cid == id && tx.borrow().is_some());
        let mut cancel_line = None;
        if !already {
            let line = format!("cancellation requested by {key}");
            if op.log.len() == LOG_LINES {
                op.log.remove(0);
            }
            op.log.push(line.clone());
            cancel_line = Some(line);
            if let Some((_, tx)) = cancel.as_ref().filter(|(cid, _)| *cid == id) {
                let _ = tx.send(Some(key.to_owned()));
            }
        }
        let snap = op.clone();
        drop(state);
        if let Some(line) = cancel_line {
            let _ = self.events.send(OperationEvent::Line { id, line });
        }
        let _ = self
            .events
            .send(OperationEvent::State(Box::new(snap.clone())));
        Ok(snap)
    }

    fn clear_cancel(&self, id: u64) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if state.cancel.as_ref().is_some_and(|(cid, _)| *cid == id) {
            state.cancel = None;
        }
    }

    /// Whether `group` is being (or was within the last 30 s) stopped by an operator operation.
    pub fn was_expected_stop(&self, group: &str) -> bool {
        let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let Some(op) = state.current.as_ref() else {
            return false;
        };
        let targets_group = (op.kind == OperationKind::Stop && op.group == group)
            || (matches!(
                op.kind,
                OperationKind::Switch | OperationKind::FullStop | OperationKind::FullRestart
            ) && op.stops.iter().any(|s| s == group));
        if !targets_group {
            return false;
        }
        if op.state == OperationState::Running {
            return true;
        }
        op.finished_at
            .is_some_and(|done| now_millis().saturating_sub(done) <= 30_000)
    }

    fn update(&self, id: u64, change: impl FnOnce(&mut Operation)) {
        let updated = {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            let updated = state.current.as_mut().filter(|op| op.id == id).map(|op| {
                change(op);
                op.clone()
            });
            if updated
                .as_ref()
                .is_some_and(|op| op.state != OperationState::Running)
            {
                state.lease = None;
            }
            updated
        };
        if let Some(op) = updated {
            if op.state != OperationState::Running {
                self.persist_if_enabled(&op);
            }
            let _ = self.events.send(OperationEvent::State(Box::new(op)));
        }
    }

    fn log(&self, id: u64, line: String) {
        let appended = {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(operation) = state.current.as_mut().filter(|op| op.id == id) {
                if operation.log.len() == LOG_LINES {
                    operation.log.remove(0);
                }
                operation.log.push(line.clone());
                true
            } else {
                false
            }
        };
        if appended {
            let _ = self.events.send(OperationEvent::Line { id, line });
        }
    }

    fn phase(&self, id: u64, phase: OperationPhase) {
        self.update(id, |operation| operation.phase = phase);
    }
}

/// Why a request cannot become an operation.
#[derive(Debug)]
pub enum Refusal {
    /// No saved group has the name.
    Unknown(String),
    /// The group already runs (start, switch) or does not run (stop).
    State(String),
    /// The target group is already running when a start or switch was requested.
    AlreadyRunning(String),
    /// The fleet lease is currently held by another subsystem (maintenance, benchmark, etc.).
    FleetBusy { owner: String, reason: String },
    /// One or more Flare groups, services, or in-flight OpenAI router requests/hotswaps are active.
    FleetActive(Vec<String>),
    /// Other running groups hold the target's nodes; a start does not stop them.
    Held { group: String, holders: Vec<String> },
    /// A group that would be stopped is working on requests, and the request did not force it.
    Active {
        group: String,
        active: u64,
        pending: u64,
    },
    /// ComfyUI is running or queueing workflows, and the request did not force it.
    ComfyBusy { running: u64, pending: u64 },
    /// A managed service is busy with active/queued jobs and the request did not force it.
    ServiceBusy {
        service: String,
        running: u64,
        pending: u64,
    },
    /// ComfyUI is not configured in `uplink.toml`.
    NotConfigured(String),
    /// Missing or invalid input for the requested operation.
    BadRequest(String),
    /// Another operation is running.
    Busy(Box<Operation>),
}
