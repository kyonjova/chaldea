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
use std::process::{ExitStatus, Stdio};
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncRead, BufReader};
use tokio::process::Command;
use tokio::sync::{broadcast, watch};

use crate::api::App;
use crate::comfy;
use crate::config::{ComfyConfig, ServiceConfig, TopologyConfig, TopologyKind};
use crate::flare::Ls;
use crate::notify;
use crate::services::{self, RegisteredService};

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

fn now_millis() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}

impl Control {
    /// Load any persisted last operation from `state_directory/last-operation.json`.
    /// If Uplink restarted while an operation was `"running"`, reconcile it to `"failed"` /
    /// `"interrupted"` so its log and outcome are never silently lost (CR-8).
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
    /// retained log and outcome survive the restart (CR-8).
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

    #[allow(clippy::too_many_arguments)]
    fn insert_running_operation(
        &self,
        state: &mut ControlState,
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
        (operation, rx)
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
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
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
        let (operation, rx) = self.insert_running_operation(
            &mut state,
            kind,
            group,
            stops,
            initial_phase,
            warning,
            key,
            Some(lease),
        );
        drop(state);
        self.persist_if_enabled(&operation);
        let _ = self
            .events
            .send(OperationEvent::State(Box::new(operation.clone())));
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
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(running) = state
            .current
            .as_ref()
            .filter(|op| op.state == OperationState::Running)
        {
            return Err(Refusal::Busy(Box::new(running.clone())));
        }
        let (operation, rx) = self.insert_running_operation(
            &mut state,
            kind,
            group,
            stops,
            initial_phase,
            warning,
            key,
            Some(lease),
        );
        drop(state);
        self.persist_if_enabled(&operation);
        let _ = self
            .events
            .send(OperationEvent::State(Box::new(operation.clone())));
        Ok((operation, rx))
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
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(running) = state
            .current
            .as_ref()
            .filter(|op| op.state == OperationState::Running)
        {
            return Err(Box::new(running.clone()));
        }
        let (operation, rx) = self.insert_running_operation(
            &mut state,
            kind,
            group,
            stops,
            initial_phase,
            warning,
            key,
            None,
        );
        drop(state);
        self.persist_if_enabled(&operation);
        let _ = self
            .events
            .send(OperationEvent::State(Box::new(operation.clone())));
        Ok((operation, rx))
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

/// Names of the running groups with a rank on one of `nodes`, or on any node when the
/// definition names none. Groups on these nodes share their GPUs with the target.
fn holders(ls: &Ls, nodes: &[String]) -> Vec<String> {
    let mut names: Vec<String> = ls
        .nodes
        .iter()
        .filter(|node| nodes.is_empty() || nodes.contains(&node.name))
        .flat_map(|node| &node.groups)
        .filter(|run| run.running)
        .map(|run| run.name.clone())
        .collect();
    names.sort();
    names.dedup();
    names
}

fn running(ls: &Ls, name: &str) -> bool {
    ls.nodes
        .iter()
        .flat_map(|node| &node.groups)
        .any(|run| run.running && run.name == name)
}

/// Append one line per event to the audit log and broadcast to live subscribers.
async fn audit(app: &App, operation: &Operation, event: &str) {
    let line = json!({
        "at": now_millis(), "event": event, "operation": operation.id, "kind": operation.kind,
        "group": operation.group, "stops": operation.stops, "key": operation.requested_by,
        "state": operation.state, "launch": operation.launch, "error": operation.error,
    });
    app.record_audit("control", line).await;
}

async fn forward(
    app: Arc<App>,
    id: u64,
    stream: impl AsyncRead + Unpin,
    lines: Arc<Mutex<VecDeque<String>>>,
) {
    let mut reader = BufReader::new(stream).lines();
    while let Ok(Some(line)) = reader.next_line().await {
        app.control.log(id, line.clone());
        let mut collected = lines.lock().unwrap_or_else(|e| e.into_inner());
        if collected.len() == LOG_LINES {
            collected.pop_front();
        }
        collected.push_back(line);
    }
}

fn cancelled_by(cancel: &CancelRx) -> Option<String> {
    cancel.borrow().clone()
}

/// Run a command to its end, copying its output into the operation's log. Returns its exit
/// status and up to the last `LOG_LINES` output lines, or stops early on timeout/cancellation.
async fn run_logged(
    app: &Arc<App>,
    id: u64,
    mut command: Command,
    what: &str,
    timeout: Duration,
    cancel: Option<&mut CancelRx>,
) -> Result<(ExitStatus, Vec<String>), StepError> {
    if let Some(rx) = cancel.as_deref()
        && let Some(by) = cancelled_by(rx)
    {
        return Err(StepError::Cancelled(by));
    }
    command
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    // Isolate child in its own process group so timeout/cancellation can kill descendant processes
    // cleanly without affecting Uplink (H3). On normal exit we keep detached daemons (e.g. ComfyUI)
    // running and instead bound stdout/stderr reader draining below.
    // SAFETY: `setpgid(0, 0)` is async-signal-safe and runs between fork and exec.
    unsafe {
        command.pre_exec(|| {
            let _ = libc::setpgid(0, 0);
            Ok(())
        });
    }
    let mut child = command
        .spawn()
        .map_err(|error| StepError::Failed(format!("cannot run {what}: {error}")))?;
    let child_pgid = child.id().and_then(|pid| i32::try_from(pid).ok());
    let lines = Arc::new(Mutex::new(VecDeque::new()));
    let readers = [
        tokio::spawn(forward(
            app.clone(),
            id,
            child.stdout.take().expect("piped"),
            lines.clone(),
        )),
        tokio::spawn(forward(
            app.clone(),
            id,
            child.stderr.take().expect("piped"),
            lines.clone(),
        )),
    ];
    let wait_outcome: Result<std::io::Result<ExitStatus>, StepError> = match cancel {
        Some(rx) => tokio::select! {
            res = tokio::time::timeout(timeout, child.wait()) => match res {
                Ok(status) => Ok(status),
                Err(_) => Err(StepError::Failed(format!(
                    "{what} did not finish within {} s",
                    timeout.as_secs()
                ))),
            },
            val = rx.wait_for(Option::is_some) => {
                let by = val
                    .ok()
                    .and_then(|v| v.clone())
                    .unwrap_or_else(|| "operator".to_owned());
                Err(StepError::Cancelled(by))
            }
        },
        None => match tokio::time::timeout(timeout, child.wait()).await {
            Ok(status) => Ok(status),
            Err(_) => Err(StepError::Failed(format!(
                "{what} did not finish within {} s",
                timeout.as_secs()
            ))),
        },
    };
    let status = match wait_outcome {
        Ok(status) => status.map_err(|error| StepError::Failed(format!("{what}: {error}")))?,
        Err(err) => {
            if let Some(pgid) = child_pgid {
                // SAFETY: signals the isolated process group created via `setpgid(0, 0)`.
                unsafe {
                    let _ = libc::kill(-pgid, libc::SIGKILL);
                }
            }
            let _ = child.start_kill();
            let _ = tokio::time::timeout(Duration::from_secs(2), child.wait()).await;
            for reader in &readers {
                reader.abort();
            }
            return Err(err);
        }
    };
    // Bound post-exit reader draining so a detached descendant that inherited stdout/stderr cannot
    // wedge the Control serializer forever (H3).
    const READER_DRAIN_GRACE: Duration = Duration::from_secs(2);
    for mut reader in readers {
        if tokio::time::timeout(READER_DRAIN_GRACE, &mut reader)
            .await
            .is_err()
        {
            reader.abort();
        }
    }
    let lines: Vec<String> =
        std::mem::take(&mut *lines.lock().unwrap_or_else(|e| e.into_inner())).into();
    Ok((status, lines))
}

fn last_error(lines: &[String]) -> &str {
    lines
        .iter()
        .rev()
        .map(|line| line.trim())
        .find(|line| !line.is_empty())
        .unwrap_or("no output")
}

async fn stop_group(
    app: &Arc<App>,
    id: u64,
    name: &str,
    cancel: &mut CancelRx,
) -> Result<(), StepError> {
    app.control.phase(id, OperationPhase::Stopping);
    app.control.log(id, format!("$ flare orbit stop {name}"));
    let what = format!("flare orbit stop {name}");
    let (status, lines) = run_logged(
        app,
        id,
        app.flare.stop(name),
        &what,
        STOP_TIMEOUT,
        Some(cancel),
    )
    .await?;
    if !status.success() {
        return Err(StepError::Failed(format!(
            "{what} failed ({status}): {}",
            last_error(&lines)
        )));
    }
    Ok(())
}

/// The configured `pre_start` command. Its failure is logged and does not stop the start: the
/// command prepares the nodes (for example by dropping the file cache), it is not a condition.
/// Cancellation, however, stops the operation immediately.
async fn prepare(
    app: &Arc<App>,
    id: u64,
    name: &str,
    nodes: &[String],
    cancel: &mut CancelRx,
) -> Result<(), StepError> {
    let Some((program, arguments)) = app.config.pre_start.split_first() else {
        return Ok(());
    };
    app.control.phase(id, OperationPhase::Preparing);
    app.control
        .log(id, format!("$ {}", app.config.pre_start.join(" ")));
    let mut command = Command::new(program);
    command
        .args(arguments)
        .env("CHALDEA_GROUP", name)
        .env("CHALDEA_NODES", nodes.join(" "));
    let timeout = Duration::from_secs(app.config.pre_start_timeout_seconds);
    let outcome = match run_logged(
        app,
        id,
        command,
        "the pre-start command",
        timeout,
        Some(cancel),
    )
    .await
    {
        Ok((status, _)) if status.success() => return Ok(()),
        Ok((status, _)) => format!("the pre-start command failed ({status})"),
        Err(StepError::Failed(error) | StepError::DrainTimeout(error)) => error,
        Err(StepError::Cancelled(by)) => return Err(StepError::Cancelled(by)),
    };
    app.control.log(id, format!("{outcome}; starting anyway"));
    Ok(())
}

/// The launch identifier in `group LAUNCH started; once loaded, ...`.
fn started_launch(lines: &[String]) -> Option<String> {
    lines.iter().find_map(|line| {
        let rest = line.strip_prefix("group ")?;
        let (launch, rest) = rest.split_once(' ')?;
        rest.starts_with("started;").then(|| launch.to_owned())
    })
}

/// The rank-zero HTTP URL in `group LAUNCH started; once loaded, rank zero on ... serves http://...`.
fn started_url(lines: &[String]) -> Option<String> {
    lines.iter().find_map(|line| {
        let rest = line.strip_prefix("group ")?;
        let (_, after) = rest.split_once("started;")?;
        let (_, url_part) = after.split_once("serves ")?;
        let raw = url_part
            .split_whitespace()
            .next()?
            .trim_end_matches(['.', ',', ';']);
        if raw.len() <= 7 || !raw[..7].eq_ignore_ascii_case("http://") {
            return None;
        }
        crate::prom::parse_http_url(raw)?;
        Some(raw.to_owned())
    })
}

/// Read what the agents retained of a launch's output into the operation's log.
async fn tail(app: &Arc<App>, id: u64, launch: &str) {
    app.control
        .log(id, format!("$ flare orbit attach {launch}"));
    let what = format!("flare orbit attach {launch}");
    // A launch that still runs keeps the stream open; the timeout ends the read.
    let _ = run_logged(app, id, app.flare.attach(launch), &what, TAIL_TIMEOUT, None).await;
}

async fn start_group(
    app: &Arc<App>,
    id: u64,
    name: &str,
    nodes: &[String],
    custom_args: Option<&[String]>,
    cancel: &mut CancelRx,
) -> Result<(), StepError> {
    prepare(app, id, name, nodes, cancel).await?;
    app.control.phase(id, OperationPhase::Starting);
    let (what, cmd) = match custom_args {
        Some(args) => (
            format!("flare orbit run {}", args.join(" ")),
            app.flare.run_args(args),
        ),
        None => (
            format!("flare orbit run --name {name} --detach"),
            app.flare.run(name),
        ),
    };
    app.control.log(id, format!("$ {what}"));
    // No short limit: a definition whose core is not on the nodes copies it before returning.
    let limit = Duration::from_secs(app.config.start_timeout_seconds);
    let (status, lines) = run_logged(app, id, cmd, &what, limit, Some(cancel)).await?;
    if !status.success() {
        return Err(StepError::Failed(format!(
            "{what} failed ({status}): {}",
            last_error(&lines)
        )));
    }
    let launch = started_launch(&lines)
        .ok_or_else(|| StepError::Failed(format!("{what} did not name the launch it started")))?;
    let parsed_url = started_url(&lines);
    // Forget the pre-start listing before exposing the launch id, so clients opening
    // `/api/groups/{name}/logs` immediately during `loading` see the new launch.
    app.invalidate().await;
    app.control.update(id, |operation| {
        operation.launch = Some(launch.clone());
        operation.phase = OperationPhase::Loading;
    });

    let deadline = Instant::now() + limit;
    let mut checked = Instant::now()
        .checked_sub(FALLBACK_POLL)
        .unwrap_or_else(Instant::now);
    loop {
        if let Some(by) = cancelled_by(cancel) {
            return Err(StepError::Cancelled(by));
        }
        match app.store.launch(&launch) {
            Some(state) if state.serving => {
                if let Some(url) = parsed_url {
                    app.store
                        .set_launch_url_hint(name.to_owned(), launch.clone(), url);
                }
                return Ok(());
            }
            Some(state) if !state.running => {
                tail(app, id, &launch).await;
                return Err(StepError::Failed(format!(
                    "launch {launch} exited with status {} before serving",
                    state.exit.unwrap_or(-1)
                )));
            }
            _ => {}
        }
        // Without a live metrics stream, fall back to one-shot `flare orbit metrics` (which sees
        // both serving readiness and early exit), then `flare orbit ls` if metrics itself fails.
        if !app.store.alive() && checked.elapsed() >= FALLBACK_POLL {
            checked = Instant::now();
            let sample = tokio::select! {
                res = app.flare.metrics_once() => res,
                val = cancel.wait_for(Option::is_some) => {
                    let by = val
                        .ok()
                        .and_then(|v| v.clone())
                        .unwrap_or_else(|| "operator".to_owned());
                    return Err(StepError::Cancelled(by));
                }
            };
            if let Ok(sample) = sample {
                app.store.ingest_fallback(&sample);
                continue;
            }
            if let Ok(ls) = app.flare.ls().await {
                let runs: Vec<_> = ls
                    .nodes
                    .iter()
                    .flat_map(|node| &node.groups)
                    .filter(|run| run.id == launch)
                    .collect();
                if !runs.is_empty() && runs.iter().all(|run| !run.running) {
                    tail(app, id, &launch).await;
                    return Err(StepError::Failed(format!(
                        "launch {launch} exited before serving"
                    )));
                }
            }
        }
        if Instant::now() >= deadline {
            return Err(StepError::Failed(format!(
                "launch {launch} did not serve within {} s; it is left running",
                limit.as_secs()
            )));
        }
        tokio::select! {
            _ = tokio::time::sleep(POLL) => {}
            val = cancel.wait_for(Option::is_some) => {
                let by = val
                    .ok()
                    .and_then(|v| v.clone())
                    .unwrap_or_else(|| "operator".to_owned());
                return Err(StepError::Cancelled(by));
            }
        }
    }
}

async fn start_comfy_step(
    app: &Arc<App>,
    id: u64,
    cfg: &ComfyConfig,
    cancel: &mut CancelRx,
) -> Result<(), StepError> {
    let Some((program, args)) = cfg.start.split_first() else {
        return Err(StepError::Failed(
            "[comfy].start command is not configured in uplink.toml".into(),
        ));
    };
    app.control.phase(id, OperationPhase::StartingComfy);
    app.control.log(id, format!("$ {}", cfg.start.join(" ")));
    let timeout = Duration::from_secs(cfg.start_timeout_seconds.max(10));
    let mut cmd = Command::new(program);
    cmd.args(args);
    let (status, lines) = run_logged(app, id, cmd, "comfy start", timeout, Some(cancel)).await?;
    if !status.success() {
        return Err(StepError::Failed(format!(
            "comfy start failed ({status}): {}",
            last_error(&lines)
        )));
    }
    let deadline = Instant::now() + timeout;
    loop {
        if let Some(by) = cancelled_by(cancel) {
            return Err(StepError::Cancelled(by));
        }
        let state = comfy::probe_once(cfg).await;
        let ready = state.state == "ready";
        app.store.set_comfy(state);
        if ready {
            return Ok(());
        }
        if Instant::now() >= deadline {
            return Err(StepError::Failed(format!(
                "ComfyUI did not become ready within {} s",
                timeout.as_secs()
            )));
        }
        tokio::select! {
            _ = tokio::time::sleep(Duration::from_millis(500)) => {}
            val = cancel.wait_for(Option::is_some) => {
                let by = val
                    .ok()
                    .and_then(|v| v.clone())
                    .unwrap_or_else(|| "operator".to_owned());
                return Err(StepError::Cancelled(by));
            }
        }
    }
}

async fn stop_comfy_step(
    app: &Arc<App>,
    id: u64,
    cfg: &ComfyConfig,
    cancel: &mut CancelRx,
) -> Result<(), StepError> {
    let Some((program, args)) = cfg.stop.split_first() else {
        return Err(StepError::Failed(
            "[comfy].stop command is not configured in uplink.toml".into(),
        ));
    };
    app.control.phase(id, OperationPhase::StoppingComfy);
    app.control.log(id, format!("$ {}", cfg.stop.join(" ")));
    let timeout = Duration::from_secs(cfg.stop_timeout_seconds.max(5));
    let mut cmd = Command::new(program);
    cmd.args(args);
    let (status, lines) = run_logged(app, id, cmd, "comfy stop", timeout, Some(cancel)).await?;
    if !status.success() {
        return Err(StepError::Failed(format!(
            "comfy stop failed ({status}): {}",
            last_error(&lines)
        )));
    }
    let state = comfy::probe_once(cfg).await;
    app.store.set_comfy(state);
    Ok(())
}

/// Options controlling busy-request handling on stop/switch/full_stop/full_restart.
#[derive(Clone, Copy, Debug, Default)]
pub struct StopDrain {
    pub force: bool,
    pub drain: bool,
    pub drain_timeout_seconds: Option<u64>,
}

impl StopDrain {
    pub fn timeout(self) -> Duration {
        Duration::from_secs(self.drain_timeout_seconds.unwrap_or(120).clamp(5, 1800))
    }
}

/// Inspect a live cluster snapshot for degraded ConnectX-7 RDMA links on `nodes` (only relevant
/// when launching or pushing across 2+ nodes).
pub fn check_rdma_links_for_nodes(live: &Value, nodes: &[String]) -> Vec<String> {
    if nodes.len() < 2 {
        return Vec::new();
    }
    let Some(nodes_map) = live["nodes"].as_object() else {
        return Vec::new();
    };
    let mut warnings = Vec::new();
    for node_name in nodes {
        let Some(links) = nodes_map
            .get(node_name)
            .and_then(|n| n.get("host"))
            .and_then(|h| h.get("rdma_links"))
            .and_then(Value::as_array)
            .filter(|a| !a.is_empty())
        else {
            continue;
        };
        let mut active_count = 0usize;
        let mut down_ports = Vec::new();
        let mut physical_error_ports = Vec::new();
        let mut congestion_error_ports = Vec::new();
        for link in links {
            let state = link["state"].as_str().unwrap_or("UNKNOWN");
            let port = link["port"].as_str().unwrap_or("rdma");
            let is_active =
                crate::sys::is_rdma_link_active(link.get("active").and_then(Value::as_bool), state);
            if is_active {
                active_count += 1;
                // Only warn on active trailing-window error deltas (`errors_delta`), never on
                // stale cumulative power-on totals (`errors`) that cannot clear without a reboot.
                if let Some(delta) = link.get("errors_delta").and_then(|v| {
                    serde_json::from_value::<crate::sys::RdmaErrorCounters>(v.clone()).ok()
                }) {
                    if delta.physical_errors() > 0 {
                        let summary = delta.physical_summary().join(", ");
                        physical_error_ports.push(format!("{port} (+{summary})"));
                    }
                    if delta.congestion_errors() > 0 {
                        let summary = delta.congestion_summary().join(", ");
                        congestion_error_ports.push(format!("{port} (+{summary})"));
                    }
                }
            } else {
                down_ports.push(format!("{port} ({state})"));
            }
        }
        if active_count == 0 {
            warnings.push(format!(
                "{node_name}: all ConnectX-7 RDMA ports are down ({}) — multi-node RoCE will stall or fail",
                down_ports.join(", ")
            ));
        } else if nodes.len() >= 3 && !down_ports.is_empty() && active_count < 2 {
            warnings.push(format!(
                "{node_name}: ConnectX-7 RDMA link degraded ({active_count}/{} active; down: {}) — ring/chain requires 2 active ports",
                links.len(),
                down_ports.join(", ")
            ));
        } else if !down_ports.is_empty() {
            warnings.push(format!(
                "{node_name}: ConnectX-7 RDMA port down ({}); verify active cable matches target peer",
                down_ports.join(", ")
            ));
        }
        if !physical_error_ports.is_empty() {
            warnings.push(format!(
                "{node_name}: ConnectX-7 RDMA physical/link errors in last 5m on {} — check QSFP cable/transceiver seating",
                physical_error_ports.join("; ")
            ));
        }
        if !congestion_error_ports.is_empty() {
            warnings.push(format!(
                "{node_name}: ConnectX-7 RDMA congestion/retransmits in last 5m on {} — check RoCE PFC/ECN or fabric load",
                congestion_error_ports.join("; ")
            ));
        }
    }
    warnings
}

/// Return sorted names of cluster nodes reporting at least one non-`ACTIVE` RDMA link.
pub fn rdma_degraded_nodes(live: &Value) -> Vec<String> {
    let Some(nodes_map) = live["nodes"].as_object() else {
        return Vec::new();
    };
    let mut degraded = Vec::new();
    for (name, node) in nodes_map {
        let Some(links) = node
            .get("host")
            .and_then(|h| h.get("rdma_links"))
            .and_then(Value::as_array)
            .filter(|a| !a.is_empty())
        else {
            continue;
        };
        if links.iter().any(|l| {
            !crate::sys::is_rdma_link_active(
                l.get("active").and_then(Value::as_bool),
                l["state"].as_str().unwrap_or(""),
            )
        }) {
            degraded.push(name.clone());
        }
    }
    degraded.sort();
    degraded
}

fn combine_warnings(primary: Option<String>, extra: Vec<String>) -> Option<String> {
    let mut all = Vec::new();
    if let Some(p) = primary
        && !p.trim().is_empty()
    {
        all.push(p);
    }
    for w in extra {
        if !w.trim().is_empty() && !all.contains(&w) {
            all.push(w);
        }
    }
    if all.is_empty() {
        None
    } else {
        Some(all.join("; "))
    }
}

/// Inspect a live cluster snapshot for unreachable nodes, returning `(node_name, error)`.
pub fn detect_unreachable_nodes(live: &Value) -> Vec<(String, Option<String>)> {
    let Some(nodes_map) = live["nodes"].as_object() else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for (name, node) in nodes_map {
        if node.get("reachable").and_then(Value::as_bool) == Some(false) {
            let err = node["error"].as_str().map(str::to_owned);
            out.push((name.clone(), err));
        }
    }
    out.sort_by(|a, b| a.0.cmp(&b.0));
    out
}

/// Inspect a live cluster snapshot for reachable unified-memory nodes with `memory_free` below
/// `threshold_bytes`, returning `(node_name, memory_free, memory_total)`.
pub fn detect_low_memory_nodes(live: &Value, threshold_bytes: u64) -> Vec<(String, u64, u64)> {
    if threshold_bytes == 0 {
        return Vec::new();
    }
    let Some(nodes_map) = live["nodes"].as_object() else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for (name, node) in nodes_map {
        if node.get("reachable").and_then(Value::as_bool) != Some(true) {
            continue;
        }
        if node.get("memory_kind").and_then(Value::as_str) != Some("unified") {
            continue;
        }
        if let (Some(free), Some(total)) = (
            node.get("memory_free").and_then(Value::as_u64),
            node.get("memory_total").and_then(Value::as_u64),
        ) && total > 0
            && free < threshold_bytes
        {
            out.push((name.clone(), free, total));
        }
    }
    out.sort_by(|a, b| a.0.cmp(&b.0));
    out
}

/// Wait for a serving group's active + queued requests to reach zero before stopping it.
async fn drain_group_step(
    app: &Arc<App>,
    id: u64,
    name: &str,
    timeout: Duration,
    force_on_timeout: bool,
    cancel: &mut CancelRx,
) -> Result<(), StepError> {
    let read_activity = |app: &Arc<App>| -> Option<(u64, u64)> { app.store.activity(name) };
    let initial = match read_activity(app) {
        Some((0, 0)) | None => return Ok(()),
        Some(counts) => counts,
    };
    app.control.phase(id, OperationPhase::Draining);
    app.control.log(
        id,
        format!(
            "draining {name}: {} active, {} queued (timeout {} s)",
            initial.0,
            initial.1,
            timeout.as_secs()
        ),
    );
    let started = Instant::now();
    let deadline = started + timeout;
    let mut last_logged = Instant::now();
    loop {
        if let Some(by) = cancelled_by(cancel) {
            return Err(StepError::Cancelled(by));
        }
        let stream_alive = app.store.stream()["alive"].as_bool().unwrap_or(false);
        let counts = if stream_alive {
            read_activity(app)
        } else if let Ok(sample) = app.flare.metrics_once().await {
            app.store.ingest(&sample);
            read_activity(app)
        } else {
            read_activity(app)
        };
        let (act, pend) = counts.unwrap_or((0, 0));
        if act == 0 && pend == 0 {
            app.control.log(
                id,
                format!("drained {name} in {} s", started.elapsed().as_secs()),
            );
            return Ok(());
        }
        if Instant::now() >= deadline {
            if force_on_timeout {
                app.control.log(
                    id,
                    format!(
                        "drain timed out after {} s ({act} active, {pend} queued); force-stopping {name}",
                        timeout.as_secs()
                    ),
                );
                return Ok(());
            }
            return Err(StepError::DrainTimeout(format!(
                "drain of {name} timed out after {} s with {act} active and {pend} queued request(s)",
                timeout.as_secs()
            )));
        }
        if last_logged.elapsed() >= Duration::from_secs(5) {
            app.control.log(
                id,
                format!(
                    "draining {name}: {act} active, {pend} queued ({}s / {}s)",
                    started.elapsed().as_secs(),
                    timeout.as_secs()
                ),
            );
            last_logged = Instant::now();
        }
        tokio::select! {
            _ = tokio::time::sleep(Duration::from_secs(1)) => {}
            val = cancel.wait_for(Option::is_some) => {
                let by = val
                    .ok()
                    .and_then(|v| v.clone())
                    .unwrap_or_else(|| "operator".to_owned());
                return Err(StepError::Cancelled(by));
            }
        }
    }
}

/// Wait for ComfyUI's running + pending queue to empty before stopping ComfyUI.
async fn drain_comfy_step(
    app: &Arc<App>,
    id: u64,
    cfg: &ComfyConfig,
    timeout: Duration,
    force_on_timeout: bool,
    cancel: &mut CancelRx,
) -> Result<(), StepError> {
    let initial = comfy::probe_once(cfg).await;
    app.store.set_comfy(initial.clone());
    if !initial.busy {
        return Ok(());
    }
    app.control.phase(id, OperationPhase::Draining);
    app.control.log(
        id,
        format!(
            "draining ComfyUI: {} running, {} pending (timeout {} s)",
            initial.running,
            initial.pending,
            timeout.as_secs()
        ),
    );
    let started = Instant::now();
    let deadline = started + timeout;
    let mut last_logged = Instant::now();
    loop {
        if let Some(by) = cancelled_by(cancel) {
            return Err(StepError::Cancelled(by));
        }
        let st = comfy::probe_once(cfg).await;
        app.store.set_comfy(st.clone());
        if !st.busy || st.state == "stopped" {
            app.control.log(
                id,
                format!("drained ComfyUI in {} s", started.elapsed().as_secs()),
            );
            return Ok(());
        }
        if Instant::now() >= deadline {
            if force_on_timeout {
                app.control.log(
                    id,
                    format!(
                        "ComfyUI drain timed out after {} s ({} running, {} pending); forcing stop",
                        timeout.as_secs(),
                        st.running,
                        st.pending
                    ),
                );
                return Ok(());
            }
            return Err(StepError::Failed(format!(
                "ComfyUI drain timed out after {} s with {} running and {} pending job(s)",
                timeout.as_secs(),
                st.running,
                st.pending
            )));
        }
        if last_logged.elapsed() >= Duration::from_secs(5) {
            app.control.log(
                id,
                format!(
                    "draining ComfyUI: {} running, {} pending ({}s / {}s)",
                    st.running,
                    st.pending,
                    started.elapsed().as_secs(),
                    timeout.as_secs()
                ),
            );
            last_logged = Instant::now();
        }
        tokio::select! {
            _ = tokio::time::sleep(Duration::from_secs(1)) => {}
            val = cancel.wait_for(Option::is_some) => {
                let by = val
                    .ok()
                    .and_then(|v| v.clone())
                    .unwrap_or_else(|| "operator".to_owned());
                return Err(StepError::Cancelled(by));
            }
        }
    }
}

/// Plan of steps executed by `carry`.
#[derive(Default)]
struct Plan {
    nodes: Vec<String>,
    stop_comfy_first: bool,
    stop_services: Vec<RegisteredService>,
    start_flare: bool,
    custom_run_args: Option<Vec<String>>,
    start_comfy_after: bool,
    purge_only: bool,
    service_start: Option<RegisteredService>,
    drain: bool,
    drain_timeout: Duration,
    force_after_drain: bool,
}

/// Carry an operation to its end and record the result.
async fn carry(app: Arc<App>, operation: Operation, plan: Plan, mut cancel: CancelRx) {
    let id = operation.id;
    audit(&app, &operation, "requested").await;
    let result = async {
        if plan.stop_comfy_first
            && let Some(cfg) = app.config.comfy.as_ref()
        {
            if plan.drain {
                drain_comfy_step(
                    &app,
                    id,
                    cfg,
                    plan.drain_timeout,
                    plan.force_after_drain,
                    &mut cancel,
                )
                .await?;
            }
            stop_comfy_step(&app, id, cfg, &mut cancel).await?;
        }
        for svc in &plan.stop_services {
            stop_service_step(&app, id, svc, &mut cancel).await?;
        }
        for name in &operation.stops {
            if plan.drain {
                drain_group_step(
                    &app,
                    id,
                    name,
                    plan.drain_timeout,
                    plan.force_after_drain,
                    &mut cancel,
                )
                .await?;
            }
            stop_group(&app, id, name, &mut cancel).await?;
        }
        if operation.kind == OperationKind::Stop {
            if plan.drain {
                drain_group_step(
                    &app,
                    id,
                    &operation.group,
                    plan.drain_timeout,
                    plan.force_after_drain,
                    &mut cancel,
                )
                .await?;
            }
            stop_group(&app, id, &operation.group, &mut cancel).await?;
        }
        if let Some(svc) = &plan.service_start {
            start_service_step(&app, id, svc, &mut cancel).await?;
            return Ok(());
        }
        if plan.purge_only {
            let (program, arguments) = app.config.pre_start.split_first().ok_or_else(|| {
                StepError::Failed("pre_start is not configured in uplink.toml".into())
            })?;
            app.control.phase(id, OperationPhase::Preparing);
            app.control
                .log(id, format!("$ {}", app.config.pre_start.join(" ")));
            let mut command = Command::new(program);
            command
                .args(arguments)
                .env("CHALDEA_GROUP", &operation.group)
                .env("CHALDEA_NODES", plan.nodes.join(" "));
            let timeout = Duration::from_secs(app.config.pre_start_timeout_seconds);
            let (status, lines) = run_logged(
                &app,
                id,
                command,
                "cluster cache purge",
                timeout,
                Some(&mut cancel),
            )
            .await?;
            if !status.success() {
                return Err(StepError::Failed(format!(
                    "cluster cache purge failed ({status}): {}",
                    last_error(&lines)
                )));
            }
            return Ok(());
        }
        if plan.start_flare {
            start_group(
                &app,
                id,
                &operation.group,
                &plan.nodes,
                plan.custom_run_args.as_deref(),
                &mut cancel,
            )
            .await?;
        }
        if plan.start_comfy_after
            && let Some(cfg) = app.config.comfy.as_ref()
        {
            start_comfy_step(&app, id, cfg, &mut cancel).await?;
        }
        Ok(())
    }
    .await;
    let audit_event = match &result {
        Err(StepError::Cancelled(_)) => "cancelled",
        _ => "finished",
    };
    let finished_at = now_millis();
    let apply_outcome = |operation: &mut Operation| {
        operation.finished_at = Some(finished_at);
        match &result {
            Ok(()) => {
                operation.state = OperationState::Succeeded;
                operation.phase = match operation.kind {
                    OperationKind::Stop
                    | OperationKind::ComfyStop
                    | OperationKind::FullStop
                    | OperationKind::ServiceStop => OperationPhase::Stopped,
                    OperationKind::ComfyStart
                    | OperationKind::FullStart
                    | OperationKind::FullRestart
                    | OperationKind::ServiceStart => OperationPhase::Ready,
                    OperationKind::Purge => OperationPhase::Purged,
                    // `remove_group` constructs its own synchronous `Operation` and does not run
                    // through `carry()`; kept explicit for exhaustive matching.
                    OperationKind::Remove => OperationPhase::Removed,
                    OperationKind::Start | OperationKind::Switch | OperationKind::Launch => {
                        OperationPhase::Serving
                    }
                };
            }
            Err(StepError::Failed(error)) => {
                operation.state = OperationState::Failed;
                operation.error = Some(error.clone());
            }
            Err(StepError::DrainTimeout(error)) => {
                operation.state = OperationState::Failed;
                operation.drain_timed_out = true;
                operation.error = Some(error.clone());
            }
            Err(StepError::Cancelled(by)) => {
                operation.state = OperationState::Cancelled;
                operation.error = Some(format!("cancelled by {by}"));
            }
        }
    };
    // Invalidate cached listings and append the final audit record before publishing the terminal
    // operation state, so callers observing `state != "running"` immediately see fresh state.
    app.invalidate().await;
    let finished_snapshot = app
        .control
        .snapshot()
        .filter(|operation| operation.id == id)
        .map(|mut operation| {
            apply_outcome(&mut operation);
            operation
        });
    if let Some(finished) = &finished_snapshot {
        app.self_metrics
            .record_operation_outcome(finished.kind, finished.state);
        let duration_ms = finished
            .finished_at
            .unwrap_or(finished_at)
            .saturating_sub(finished.started_at);
        match finished.state {
            OperationState::Succeeded => {
                tracing::info!(
                    op_id = finished.id,
                    kind = %finished.kind,
                    group = %finished.group,
                    state = %finished.state,
                    phase = %finished.phase,
                    duration_ms,
                    requested_by = %finished.requested_by,
                    "operation finished"
                );
            }
            OperationState::Failed | OperationState::Cancelled | OperationState::Running => {
                tracing::warn!(
                    op_id = finished.id,
                    kind = %finished.kind,
                    group = %finished.group,
                    state = %finished.state,
                    phase = %finished.phase,
                    duration_ms,
                    requested_by = %finished.requested_by,
                    error = finished.error.as_deref().unwrap_or(""),
                    "operation finished"
                );
            }
        }
        audit(&app, finished, audit_event).await;
    }
    app.control.update(id, apply_outcome);
    app.control.clear_cancel(id);
    if let Some(finished) = finished_snapshot
        && finished.state == OperationState::Failed
        && finished.kind.triggers_start_failure_notify()
        && app.config.notify.on_start_failure
    {
        let title = format!("Chaldea: {} {} failed", finished.kind, finished.group);
        let body = finished
            .error
            .as_deref()
            .unwrap_or("operation failed")
            .to_owned();
        let _ = notify::send(&app.config.notify, &title, "high", "rotating_light", &body).await;
    }
}

/// Inspect a live cluster snapshot for GPUs actively reporting `HW-THERM` or `SW-THERM`
/// throttle reasons, returning `(node_name, gpu_index, temp_c, reasons)`.
pub fn detect_thermal_throttles(live: &Value) -> Vec<(String, u64, Option<u64>, Vec<String>)> {
    let mut alerts = Vec::new();
    let Some(nodes) = live["nodes"].as_object() else {
        return alerts;
    };
    for (node_name, node) in nodes {
        let Some(gpus) = node["gpus"].as_array() else {
            continue;
        };
        for gpu in gpus {
            let reasons: Vec<String> = gpu
                .get("throttle")
                .or_else(|| gpu.get("throttle_reasons"))
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
                .filter_map(Value::as_str)
                .filter(|r| matches!(*r, "HW-THERM" | "SW-THERM"))
                .map(str::to_owned)
                .collect();
            if !reasons.is_empty() {
                let idx = gpu["index"].as_u64().unwrap_or(0);
                let temp = gpu["temperature"].as_u64();
                alerts.push((node_name.clone(), idx, temp, reasons));
            }
        }
    }
    alerts
}

/// Spawn a watchdog for serving groups that stop outside an operator stop/switch (recording
/// `last_crash` with OOM attribution and sending an `ntfy` alert) plus debounced GPU
/// thermal-throttle, node-unreachable (+ recovery), and unified low-memory alerts.
/// Subscribes synchronously before spawning so no exit event can be missed.
#[cfg(test)]
pub fn spawn_exit_watcher(app: Arc<App>) -> tokio::task::JoinHandle<()> {
    let rx = app.store.subscribe_exits();
    tokio::spawn(run_exit_watcher_with_rx(app, rx))
}

/// Long-lived future for the exit/alert watchdog (used by the background task supervisor).
pub async fn run_exit_watcher(app: Arc<App>) {
    let rx = app.store.subscribe_exits();
    run_exit_watcher_with_rx(app, rx).await;
}

async fn run_exit_watcher_with_rx(
    app: Arc<App>,
    mut rx: broadcast::Receiver<crate::metrics::GroupExit>,
) {
    {
        let mut health_tick = tokio::time::interval(Duration::from_secs(10));
        health_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut last_thermal_alert: std::collections::HashMap<String, Instant> =
            std::collections::HashMap::new();
        let mut unreachable_since: std::collections::HashMap<String, Instant> =
            std::collections::HashMap::new();
        let mut unreachable_alerted: std::collections::HashMap<String, Instant> =
            std::collections::HashMap::new();
        let mut low_mem_since: std::collections::HashMap<String, Instant> =
            std::collections::HashMap::new();
        let mut low_mem_alerted: std::collections::HashMap<String, Instant> =
            std::collections::HashMap::new();
        let thermal_cooldown = Duration::from_secs(900);
        let unreachable_cooldown = Duration::from_secs(600);
        let low_mem_cooldown = Duration::from_secs(900);
        let low_mem_sustain = Duration::from_secs(15);

        loop {
            tokio::select! {
                res = rx.recv() => {
                    let event = match res {
                        Ok(ev) => ev,
                        Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                        Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                    };
                    if app.control.was_expected_stop(&event.group) {
                        continue;
                    }
                    app.store.record_crash(event.clone());
                    let exit_note = event
                        .reason
                        .clone()
                        .unwrap_or_else(|| match event.exit {
                            Some(code) => format!("exit {code}"),
                            None => "exited unexpectedly".to_owned(),
                        });
                    let mem_note = if event.node_memory_free.is_empty() {
                        String::new()
                    } else {
                        let parts: Vec<String> = event
                            .node_memory_free
                            .iter()
                            .map(|(n, b)| format!("{n}: {:.1} GiB free", *b as f64 / (1024.0 * 1024.0 * 1024.0)))
                            .collect();
                        format!(" [memory at exit: {}]", parts.join(", "))
                    };
                    let model = event.model.as_deref().unwrap_or(&event.group);
                    tracing::warn!(
                        group = %event.group,
                        model = %model,
                        launch = %event.launch,
                        exit = ?event.exit,
                        likely_oom = event.likely_oom,
                        reason = %exit_note,
                        memory = %mem_note.trim(),
                        "unexpected exit of serving group"
                    );
                    app.record_audit(
                        "control",
                        json!({
                            "at": event.at,
                            "event": "unexpected_exit",
                            "group": event.group,
                            "launch": event.launch,
                            "model": event.model,
                            "exit": event.exit,
                            "likely_oom": event.likely_oom,
                            "reason": event.reason,
                            "node_memory_free": event.node_memory_free,
                        }),
                    )
                    .await;
                    if app.config.notify.on_unexpected_exit {
                        let title = if event.likely_oom {
                            format!("Chaldea: {} OOM-killed (exit 137)", event.group)
                        } else {
                            format!("Chaldea: {} exited unexpectedly", event.group)
                        };
                        let body = format!(
                            "Serving model {model} (launch {}) stopped outside an operator stop/switch: {exit_note}.{mem_note}",
                            event.launch
                        );
                        let _ = notify::send(&app.config.notify, &title, "urgent", "skull", &body).await;
                    }
                }
                _ = health_tick.tick() => {
                    let live = app.store.live();
                    let ntfy_enabled = app.config.notify.ntfy_url.is_some();

                    // 1. GPU thermal throttling alerts
                    if ntfy_enabled && app.config.notify.on_thermal_throttle {
                        for (node, gpu_idx, temp_c, reasons) in detect_thermal_throttles(&live) {
                            let key = format!("{node}:{gpu_idx}");
                            if last_thermal_alert
                                .get(&key)
                                .is_some_and(|at| at.elapsed() < thermal_cooldown)
                            {
                                continue;
                            }
                            last_thermal_alert.insert(key, Instant::now());
                            let temp_note = temp_c.map(|t| format!(" at {t} C")).unwrap_or_default();
                            let title = format!("Chaldea: thermal throttling on {node}");
                            let body = format!(
                                "{node} GPU {gpu_idx} reported {}{temp_note}.",
                                reasons.join(", ")
                            );
                            app.record_audit(
                                "notify",
                                json!({
                                    "event": "thermal_throttle_alert",
                                    "node": node,
                                    "gpu": gpu_idx,
                                    "temperature_c": temp_c,
                                    "reasons": reasons,
                                }),
                            )
                            .await;
                            let _ = notify::send(&app.config.notify, &title, "high", "fire", &body).await;
                        }
                    }

                    // 2. Node-unreachable sustained alerts (+ recovery notices)
                    if ntfy_enabled && app.config.notify.on_node_unreachable {
                        let hold = Duration::from_secs(
                            app.config.notify.node_unreachable_after_seconds.max(10),
                        );
                        let down_now = detect_unreachable_nodes(&live);
                        let down_names: std::collections::HashSet<&str> =
                            down_now.iter().map(|(n, _)| n.as_str()).collect();

                        // Detect recoveries for nodes we previously alerted on.
                        let recovered: Vec<String> = unreachable_alerted
                            .keys()
                            .filter(|n| {
                                !down_names.contains(n.as_str())
                                    && live["nodes"]
                                        .get(n.as_str())
                                        .and_then(|v| v.get("reachable"))
                                        .and_then(Value::as_bool)
                                        == Some(true)
                            })
                            .cloned()
                            .collect();
                        for node in recovered {
                            unreachable_since.remove(&node);
                            unreachable_alerted.remove(&node);
                            let title = format!("Chaldea: {node} is reachable again");
                            let body = format!("Cluster node {node} recovered and is answering Orbit.");
                            app.record_audit(
                                "notify",
                                json!({ "event": "node_recovered", "node": node }),
                            )
                            .await;
                            let _ = notify::send(&app.config.notify, &title, "default", "white_check_mark", &body).await;
                        }
                        unreachable_since.retain(|n, _| down_names.contains(n.as_str()));

                        for (node, err) in down_now {
                            let first = *unreachable_since.entry(node.clone()).or_insert_with(Instant::now);
                            if first.elapsed() < hold {
                                continue;
                            }
                            if unreachable_alerted
                                .get(&node)
                                .is_some_and(|at| at.elapsed() < unreachable_cooldown)
                            {
                                continue;
                            }
                            unreachable_alerted.insert(node.clone(), Instant::now());
                            let err_note = err
                                .as_deref()
                                .map(|e| format!(" ({e})"))
                                .unwrap_or_default();
                            let title = format!("Chaldea: node {node} unreachable");
                            let body = format!(
                                "Cluster node {node} has been unreachable for {} s{err_note}.",
                                first.elapsed().as_secs()
                            );
                            app.record_audit(
                                "notify",
                                json!({
                                    "event": "node_unreachable_alert",
                                    "node": node,
                                    "error": err,
                                }),
                            )
                            .await;
                            let _ = notify::send(&app.config.notify, &title, "high", "warning", &body).await;
                        }
                    }

                    // 3. Unified-memory low-RAM alerts
                    if ntfy_enabled
                        && app.config.notify.on_low_memory
                        && app.config.notify.low_memory_gib > 0
                    {
                        let thresh = app.config.notify.low_memory_gib.saturating_mul(1024 * 1024 * 1024);
                        let low_now = detect_low_memory_nodes(&live, thresh);
                        let low_names: std::collections::HashSet<&str> =
                            low_now.iter().map(|(n, _, _)| n.as_str()).collect();
                        low_mem_since.retain(|n, _| low_names.contains(n.as_str()));

                        for (node, free, total) in low_now {
                            let first = *low_mem_since.entry(node.clone()).or_insert_with(Instant::now);
                            if first.elapsed() < low_mem_sustain {
                                continue;
                            }
                            if low_mem_alerted
                                .get(&node)
                                .is_some_and(|at| at.elapsed() < low_mem_cooldown)
                            {
                                continue;
                            }
                            low_mem_alerted.insert(node.clone(), Instant::now());
                            let free_gib = free as f64 / (1024.0 * 1024.0 * 1024.0);
                            let total_gib = total as f64 / (1024.0 * 1024.0 * 1024.0);
                            let title = format!("Chaldea: low unified RAM on {node}");
                            let body = format!(
                                "{node} has only {free_gib:.1} GiB free of {total_gib:.0} GiB unified memory (threshold: {} GiB) — risk of OOM kill.",
                                app.config.notify.low_memory_gib
                            );
                            app.record_audit(
                                "notify",
                                json!({
                                    "event": "low_memory_alert",
                                    "node": node,
                                    "memory_free": free,
                                    "memory_total": total,
                                    "threshold_gib": app.config.notify.low_memory_gib,
                                }),
                            )
                            .await;
                            let _ = notify::send(&app.config.notify, &title, "high", "warning", &body).await;
                        }
                    }
                }
            }
        }
    }
}

/// Start `name`, a saved group. Refused while other groups hold its nodes.
pub async fn start(app: &Arc<App>, name: &str, key: &str) -> Result<Operation, Refusal> {
    request(app, OperationKind::Start, name, key, StopDrain::default()).await
}

/// Stop the groups holding `name`'s nodes, then start it. Without `force` or `drain` it is
/// refused while one of those groups works on requests.
pub async fn switch(
    app: &Arc<App>,
    name: &str,
    key: &str,
    opts: StopDrain,
) -> Result<Operation, Refusal> {
    request(app, OperationKind::Switch, name, key, opts).await
}

/// Stop `name`, a running group, saved or not. Without `force` or `drain` it is refused while the
/// group works on requests.
pub async fn stop(
    app: &Arc<App>,
    name: &str,
    key: &str,
    opts: StopDrain,
) -> Result<Operation, Refusal> {
    request_inner(app, OperationKind::Stop, name, key, opts, false).await
}

/// Internal UPS emergency stop entry point: preempts `FleetLease` regardless of API key name
/// (never exposed to HTTP routes, preventing key-name impersonation — H-2).
pub(crate) async fn stop_for_ups(
    app: &Arc<App>,
    name: &str,
    opts: StopDrain,
) -> Result<Operation, Refusal> {
    request_inner(app, OperationKind::Stop, name, "ups-monitor", opts, true).await
}

/// The first of `groups` that is working on or queueing requests.
fn active(app: &App, groups: &[String]) -> Option<Refusal> {
    groups.iter().find_map(|group| {
        let (active, pending) = app.store.activity(group)?;
        (active + pending > 0).then(|| Refusal::Active {
            group: group.clone(),
            active,
            pending,
        })
    })
}

async fn start_service_step(
    app: &Arc<App>,
    id: u64,
    svc: &RegisteredService,
    cancel: &mut CancelRx,
) -> Result<(), StepError> {
    let cfg: &ServiceConfig = &svc.config;
    let words = services::lifecycle_words(cfg, true).map_err(StepError::Failed)?;
    let orbit_addrs = crate::ssh::load_orbit_addresses(
        app.config
            .ssh
            .orbit_config
            .as_deref()
            .or(app.config.orbit_config.as_deref()),
    );
    let node = services::effective_node(cfg);
    let candidates =
        services::wrap_for_node_candidates(&node, &words, &app.config.ssh, &orbit_addrs)
            .map_err(StepError::Failed)?;
    app.control.phase(id, OperationPhase::StartingService);
    let timeout = Duration::from_secs(cfg.start_timeout_seconds.max(15));
    let mut last_fail: Option<String> = None;
    for (idx, (cmd, display)) in candidates.into_iter().enumerate() {
        app.control.log(id, format!("$ {display}"));
        let (status, lines) = run_logged(
            app,
            id,
            cmd,
            &format!("start service {}", cfg.id),
            timeout,
            Some(cancel),
        )
        .await?;
        if status.success() {
            last_fail = None;
            break;
        }
        last_fail = Some(format!(
            "starting service {} failed ({status}): {}",
            cfg.id,
            last_error(&lines)
        ));
        if status.code() != Some(255) {
            break;
        }
        if idx == 0 {
            app.control.log(
                id,
                format!("SSH failed on primary target for {node}; trying fallback"),
            );
        }
    }
    if let Some(err) = last_fail {
        return Err(StepError::Failed(err));
    }
    app.control.phase(id, OperationPhase::Loading);
    let deadline = Instant::now() + timeout;
    loop {
        if let Some(by) = cancelled_by(cancel) {
            return Err(StepError::Cancelled(by));
        }
        let st = services::probe_once(svc, &orbit_addrs).await;
        app.services.set_status(st.clone());
        app.store.set_services(app.services.all_statuses());
        if st.state == "ready" {
            return Ok(());
        }
        if Instant::now() >= deadline {
            return Err(StepError::Failed(format!(
                "service {} did not become ready within {} s",
                cfg.id,
                timeout.as_secs()
            )));
        }
        tokio::select! {
            _ = tokio::time::sleep(Duration::from_secs(1)) => {}
            val = cancel.wait_for(Option::is_some) => {
                let by = val
                    .ok()
                    .and_then(|v| v.clone())
                    .unwrap_or_else(|| "operator".to_owned());
                return Err(StepError::Cancelled(by));
            }
        }
    }
}

async fn stop_service_step(
    app: &Arc<App>,
    id: u64,
    svc: &RegisteredService,
    cancel: &mut CancelRx,
) -> Result<(), StepError> {
    let cfg: &ServiceConfig = &svc.config;
    let words = services::lifecycle_words(cfg, false).map_err(StepError::Failed)?;
    let orbit_addrs = crate::ssh::load_orbit_addresses(
        app.config
            .ssh
            .orbit_config
            .as_deref()
            .or(app.config.orbit_config.as_deref()),
    );
    let node = services::effective_node(cfg);
    let candidates =
        services::wrap_for_node_candidates(&node, &words, &app.config.ssh, &orbit_addrs)
            .map_err(StepError::Failed)?;
    app.control.phase(id, OperationPhase::StoppingService);
    let timeout = Duration::from_secs(cfg.stop_timeout_seconds.max(10));
    let mut last_fail: Option<String> = None;
    for (idx, (cmd, display)) in candidates.into_iter().enumerate() {
        app.control.log(id, format!("$ {display}"));
        let (status, lines) = run_logged(
            app,
            id,
            cmd,
            &format!("stop service {}", cfg.id),
            timeout,
            Some(cancel),
        )
        .await?;
        if status.success() {
            last_fail = None;
            break;
        }
        last_fail = Some(format!(
            "stopping service {} failed ({status}): {}",
            cfg.id,
            last_error(&lines)
        ));
        if status.code() != Some(255) {
            break;
        }
        if idx == 0 {
            app.control.log(
                id,
                format!("SSH failed on primary target for {node}; trying fallback"),
            );
        }
    }
    if let Some(err) = last_fail {
        return Err(StepError::Failed(err));
    }
    let st = services::probe_once(svc, &orbit_addrs).await;
    app.services.set_status(st);
    app.store.set_services(app.services.all_statuses());
    Ok(())
}

/// Start one registered service (`POST /api/services/{id}/start`).
pub async fn service_start(app: &Arc<App>, id: &str, key: &str) -> Result<Operation, Refusal> {
    if let Some(running) = app.control.running() {
        return Err(Refusal::Busy(Box::new(running)));
    }
    let Some(svc) = app.services.get(id) else {
        return Err(Refusal::NotConfigured(format!("no service named '{id}'")));
    };
    if let Err(err) = services::lifecycle_words(&svc.config, true) {
        return Err(Refusal::BadRequest(err));
    }
    let orbit_addrs = crate::ssh::load_orbit_addresses(
        app.config
            .ssh
            .orbit_config
            .as_deref()
            .or(app.config.orbit_config.as_deref()),
    );
    let st = services::probe_once(&svc, &orbit_addrs).await;
    app.services.set_status(st.clone());
    app.store.set_services(app.services.all_statuses());
    if st.state == "ready" {
        return Err(Refusal::State(format!("service '{id}' is already ready")));
    }
    let (operation, cancel_rx) = app.control.begin_with_lease(
        app,
        OperationKind::ServiceStart,
        id,
        Vec::new(),
        OperationPhase::StartingService,
        None,
        key,
    )?;
    let plan = Plan {
        service_start: Some(svc),
        ..Plan::default()
    };
    tokio::spawn(carry(app.clone(), operation.clone(), plan, cancel_rx));
    Ok(operation)
}

/// Stop one registered service (`POST /api/services/{id}/stop`), refusing busy ComfyUI queues
/// unless `force` is set.
pub async fn service_stop(
    app: &Arc<App>,
    id: &str,
    key: &str,
    force: bool,
) -> Result<Operation, Refusal> {
    service_stop_inner(app, id, key, force, false).await
}

pub(crate) async fn service_stop_for_ups(app: &Arc<App>, id: &str) -> Result<Operation, Refusal> {
    service_stop_inner(app, id, "ups-monitor", true, true).await
}

async fn service_stop_inner(
    app: &Arc<App>,
    id: &str,
    key: &str,
    force: bool,
    preempt_lease: bool,
) -> Result<Operation, Refusal> {
    if let Some(running) = app.control.running() {
        return Err(Refusal::Busy(Box::new(running)));
    }
    let Some(svc) = app.services.get(id) else {
        return Err(Refusal::NotConfigured(format!("no service named '{id}'")));
    };
    if let Err(err) = services::lifecycle_words(&svc.config, false) {
        return Err(Refusal::BadRequest(err));
    }
    let orbit_addrs = crate::ssh::load_orbit_addresses(
        app.config
            .ssh
            .orbit_config
            .as_deref()
            .or(app.config.orbit_config.as_deref()),
    );
    let st = services::probe_once(&svc, &orbit_addrs).await;
    app.services.set_status(st.clone());
    app.store.set_services(app.services.all_statuses());
    if st.state == "stopped" {
        return Err(Refusal::State(format!("service '{id}' is already stopped")));
    }
    if !force && st.busy {
        return Err(Refusal::ServiceBusy {
            service: id.to_owned(),
            running: st.running,
            pending: st.pending,
        });
    }
    let (operation, cancel_rx, preempted) = app.control.begin_with_lease_inner(
        app,
        OperationKind::ServiceStop,
        id,
        Vec::new(),
        OperationPhase::StoppingService,
        None,
        key,
        preempt_lease,
    )?;
    if let Some(prev) = preempted {
        app.record_audit(
            "ups",
            json!({
                "event": "ups_emergency_preempted",
                "action": format!("service_stop {id}"),
                "previous_owner": prev.owner,
                "previous_reason": prev.reason,
            }),
        )
        .await;
    }
    let plan = Plan {
        stop_services: vec![svc],
        ..Plan::default()
    };
    tokio::spawn(carry(app.clone(), operation.clone(), plan, cancel_rx));
    Ok(operation)
}

async fn overlap_kv_warning(app: &App, target_nodes: &[String]) -> Option<String> {
    let mut hits = app.services.overlapping_warnings(target_nodes);
    // Preserve legacy `[comfy]` live probe fallback if the background service poller hasn't ticked yet.
    if hits.is_empty()
        && let Some(cfg) = app.config.comfy.as_ref()
    {
        let local = crate::sys::hostname_short();
        let cluster_has_local = app.store.live()["nodes"]
            .as_object()
            .is_some_and(|nodes| nodes.keys().any(|k| k.eq_ignore_ascii_case(&local)));
        let on_target = target_nodes.is_empty()
            || !cluster_has_local
            || target_nodes.iter().any(|n| n.eq_ignore_ascii_case(&local));
        if on_target {
            let st = match app.store.comfy() {
                Some(s) => s,
                None => comfy::probe_once(cfg).await,
            };
            if st.state != "stopped" {
                hits.push(("ComfyUI".into(), local));
            }
        }
    }
    if hits.is_empty() {
        return None;
    }
    if hits.len() == 1 {
        let (name, node) = &hits[0];
        return Some(format!(
            "{name} is running on {node}; the new launch will receive less KV cache"
        ));
    }
    let labels: Vec<String> = hits
        .into_iter()
        .map(|(name, node)| format!("{name} on {node}"))
        .collect();
    Some(format!(
        "{} are running on target nodes; the new launch will receive less KV cache",
        labels.join(", ")
    ))
}

async fn request(
    app: &Arc<App>,
    kind: OperationKind,
    name: &str,
    key: &str,
    opts: StopDrain,
) -> Result<Operation, Refusal> {
    request_inner(app, kind, name, key, opts, false).await
}

async fn request_inner(
    app: &Arc<App>,
    kind: OperationKind,
    name: &str,
    key: &str,
    opts: StopDrain,
    preempt_lease: bool,
) -> Result<Operation, Refusal> {
    // Reject at once while another operation or non-preemptible fleet lease is active, avoiding
    // an unnecessary `flare orbit ls` round-trip.
    if let Some(running) = app.control.running() {
        return Err(Refusal::Busy(Box::new(running)));
    }
    if !preempt_lease && let Some(holder) = app.fleet_lease.current() {
        return Err(Refusal::FleetBusy {
            owner: holder.owner.to_owned(),
            reason: holder.reason,
        });
    }
    // Decide on a fresh listing, not a cached one.
    app.invalidate().await;
    let ls = app
        .ls()
        .await
        .map_err(|error| Refusal::State(format!("cannot list the groups: {error}")))?;
    let (stops, nodes) = if kind == OperationKind::Stop {
        if !running(&ls, name) {
            return Err(Refusal::State(format!("group {name} is not running")));
        }
        if !opts.drain
            && !opts.force
            && let Some(refusal) = active(app, &[name.to_owned()])
        {
            return Err(refusal);
        }
        (Vec::new(), Vec::new())
    } else {
        let saved = ls
            .saved
            .iter()
            .find(|saved| saved.name == name)
            .ok_or_else(|| Refusal::Unknown(name.to_owned()))?;
        if running(&ls, name) {
            return Err(Refusal::AlreadyRunning(name.to_owned()));
        }
        let holders = holders(&ls, &saved.nodes);
        if kind == OperationKind::Start && !holders.is_empty() {
            return Err(Refusal::Held {
                group: name.to_owned(),
                holders,
            });
        }
        if !opts.drain
            && !opts.force
            && let Some(refusal) = active(app, &holders)
        {
            return Err(refusal);
        }
        (holders, saved.nodes.clone())
    };
    let warning = if kind != OperationKind::Stop {
        let kv_warn = overlap_kv_warning(app, &nodes).await;
        let rdma_warns = check_rdma_links_for_nodes(&app.store.live(), &nodes);
        combine_warnings(kv_warn, rdma_warns)
    } else {
        None
    };
    let initial_phase = if kind == OperationKind::Start {
        OperationPhase::Preparing
    } else if opts.drain && (kind == OperationKind::Stop || !stops.is_empty()) {
        OperationPhase::Draining
    } else {
        OperationPhase::Stopping
    };
    let (operation, cancel_rx, preempted) = app.control.begin_with_lease_inner(
        app,
        kind,
        name,
        stops,
        initial_phase,
        warning,
        key,
        preempt_lease,
    )?;
    if let Some(prev) = preempted {
        app.record_audit(
            "ups",
            json!({
                "event": "ups_emergency_preempted",
                "action": format!("{kind} {name}"),
                "previous_owner": prev.owner,
                "previous_reason": prev.reason,
            }),
        )
        .await;
    }
    let plan = Plan {
        nodes,
        start_flare: kind != OperationKind::Stop,
        drain: opts.drain,
        drain_timeout: opts.timeout(),
        force_after_drain: opts.force,
        ..Plan::default()
    };
    tokio::spawn(carry(app.clone(), operation.clone(), plan, cancel_rx));
    Ok(operation)
}

fn require_comfy(app: &App) -> Result<&ComfyConfig, Refusal> {
    app.config
        .comfy
        .as_ref()
        .ok_or_else(|| Refusal::NotConfigured("ComfyUI is not configured in uplink.toml".into()))
}

/// Start ComfyUI alone via `[comfy].start`.
pub async fn comfy_start(app: &Arc<App>, key: &str) -> Result<Operation, Refusal> {
    if let Some(running) = app.control.running() {
        return Err(Refusal::Busy(Box::new(running)));
    }
    let cfg = require_comfy(app)?.clone();
    let st = comfy::probe_once(&cfg).await;
    app.store.set_comfy(st.clone());
    if st.state == "ready" {
        return Err(Refusal::State("ComfyUI is already ready".into()));
    }
    let (operation, cancel_rx) = app.control.begin_with_lease(
        app,
        OperationKind::ComfyStart,
        "comfy",
        Vec::new(),
        OperationPhase::StartingComfy,
        None,
        key,
    )?;
    let plan = Plan {
        start_comfy_after: true,
        ..Plan::default()
    };
    tokio::spawn(carry(app.clone(), operation.clone(), plan, cancel_rx));
    Ok(operation)
}

/// Stop ComfyUI alone via `[comfy].stop`. Refused while workflows run/queue unless `force`.
pub async fn comfy_stop(app: &Arc<App>, key: &str, force: bool) -> Result<Operation, Refusal> {
    comfy_stop_inner(app, key, force, false).await
}

pub(crate) async fn comfy_stop_for_ups(app: &Arc<App>) -> Result<Operation, Refusal> {
    comfy_stop_inner(app, "ups-monitor", true, true).await
}

async fn comfy_stop_inner(
    app: &Arc<App>,
    key: &str,
    force: bool,
    preempt_lease: bool,
) -> Result<Operation, Refusal> {
    if let Some(running) = app.control.running() {
        return Err(Refusal::Busy(Box::new(running)));
    }
    let cfg = require_comfy(app)?.clone();
    let st = comfy::probe_once(&cfg).await;
    app.store.set_comfy(st.clone());
    if st.state == "stopped" {
        return Err(Refusal::State("ComfyUI is not running".into()));
    }
    if st.busy && !force {
        return Err(Refusal::ComfyBusy {
            running: st.running,
            pending: st.pending,
        });
    }
    let (operation, cancel_rx, preempted) = app.control.begin_with_lease_inner(
        app,
        OperationKind::ComfyStop,
        "comfy",
        Vec::new(),
        OperationPhase::StoppingComfy,
        None,
        key,
        preempt_lease,
    )?;
    if let Some(prev) = preempted {
        app.record_audit(
            "ups",
            json!({
                "event": "ups_emergency_preempted",
                "action": "comfy_stop",
                "previous_owner": prev.owner,
                "previous_reason": prev.reason,
            }),
        )
        .await;
    }
    let plan = Plan {
        stop_comfy_first: true,
        ..Plan::default()
    };
    tokio::spawn(carry(app.clone(), operation.clone(), plan, cancel_rx));
    Ok(operation)
}

/// Full start: Flare group first (for full KV sizing), then ComfyUI.
pub async fn full_start(
    app: &Arc<App>,
    group: Option<String>,
    key: &str,
) -> Result<Operation, Refusal> {
    if let Some(running) = app.control.running() {
        return Err(Refusal::Busy(Box::new(running)));
    }
    let cfg = require_comfy(app)?.clone();
    let target = group
        .filter(|s| !s.trim().is_empty())
        .or_else(|| cfg.default_group.clone())
        .ok_or_else(|| {
            Refusal::BadRequest(
                "specify {\"group\": \"NAME\"} or set [comfy].default_group in uplink.toml".into(),
            )
        })?;
    app.invalidate().await;
    let ls = app
        .ls()
        .await
        .map_err(|error| Refusal::State(format!("cannot list the groups: {error}")))?;
    let saved = ls
        .saved
        .iter()
        .find(|s| s.name == target)
        .ok_or_else(|| Refusal::Unknown(target.clone()))?;
    let flare_running = running(&ls, &target);
    if !flare_running {
        let h = holders(&ls, &saved.nodes);
        if !h.is_empty() {
            return Err(Refusal::Held {
                group: target,
                holders: h,
            });
        }
    }
    let comfy_st = comfy::probe_once(&cfg).await;
    app.store.set_comfy(comfy_st.clone());
    let comfy_ready = comfy_st.state == "ready";
    if flare_running && comfy_ready {
        return Err(Refusal::State(format!(
            "group {target} and ComfyUI are already running"
        )));
    }
    let rdma_warns = if !flare_running {
        check_rdma_links_for_nodes(&app.store.live(), &saved.nodes)
    } else {
        Vec::new()
    };
    let warning = combine_warnings(None, rdma_warns);
    let initial_phase = if !flare_running {
        OperationPhase::Preparing
    } else {
        OperationPhase::StartingComfy
    };
    let (operation, cancel_rx) = app.control.begin_with_lease(
        app,
        OperationKind::FullStart,
        &target,
        Vec::new(),
        initial_phase,
        warning,
        key,
    )?;
    let plan = Plan {
        nodes: saved.nodes.clone(),
        start_flare: !flare_running,
        start_comfy_after: !comfy_ready,
        ..Plan::default()
    };
    tokio::spawn(carry(app.clone(), operation.clone(), plan, cancel_rx));
    Ok(operation)
}

/// Result of `POST /api/fleet/down` (`control::fleet_down`).
pub struct FleetDownPlan {
    pub operation: Operation,
    pub stopping_groups: Vec<String>,
    pub stopping_services: Vec<String>,
}

pub enum FleetDownOutcome {
    Started(Box<FleetDownPlan>),
    AlreadyIdle,
}

/// Gracefully stop all idle Flare groups and controllable services across the fleet (e.g. before
/// an OS or HyperFlare upgrade). Holds `FleetLease` across probing and stopping so concurrent
/// maintenance/benchmark/hotswap jobs cannot race the idle check. Refuses without stopping
/// anything if any node is unreachable or if any workload / OpenAI request is active.
pub async fn fleet_down(app: &Arc<App>, key: &str) -> Result<FleetDownOutcome, Refusal> {
    if let Some(running) = app.control.running() {
        return Err(Refusal::Busy(Box::new(running)));
    }
    // Acquire the fleet exclusion lease BEFORE probing so no competing control/hotswap/maintenance
    // operation can start between the idle checks and `begin_with_held_lease`.
    let lease = app
        .fleet_lease
        .try_acquire("control", "fleet_down")
        .map_err(|h| Refusal::FleetBusy {
            owner: h.owner.to_owned(),
            reason: h.reason,
        })?;

    app.invalidate().await;
    let ls = app
        .ls()
        .await
        .map_err(|error| Refusal::State(format!("cannot list the groups: {error}")))?;
    let unreachable: Vec<String> = ls
        .nodes
        .iter()
        .filter(|n| !n.reachable)
        .map(|n| n.name.clone())
        .collect();
    if !unreachable.is_empty() {
        return Err(Refusal::State(format!(
            "cannot verify idle state while node(s) are unreachable: {}",
            unreachable.join(", ")
        )));
    }
    let running_groups = holders(&ls, &[]);

    let mut active_workloads: Vec<String> = Vec::new();
    for group in &running_groups {
        if let Some((act, pend)) = app.store.activity(group)
            && act + pend > 0
        {
            active_workloads.push(format!("Flare '{group}' ({act} active, {pend} queued)"));
        }
    }
    let (inflight_reqs, swap_in_flight) = app.openai.in_flight_activity();
    if inflight_reqs > 0 {
        active_workloads.push(format!(
            "OpenAI router ({inflight_reqs} in-flight request{})",
            if inflight_reqs == 1 { "" } else { "s" }
        ));
    }
    if swap_in_flight {
        active_workloads.push("OpenAI router (hotswap in progress)".to_owned());
    }

    let cfg_path = app.config.orbit_config.clone();
    let orbit_addrs =
        tokio::task::spawn_blocking(move || crate::ssh::load_orbit_addresses(cfg_path.as_deref()))
            .await
            .unwrap_or_default();

    let mut comfy_running = false;
    let mut stopping_services: Vec<String> = Vec::new();
    let mut stop_services: Vec<RegisteredService> = Vec::new();
    for svc in app.services.list_configs() {
        if svc.config.driver == crate::config::ServiceDriver::Monitor {
            continue;
        }
        // Legacy `[comfy]` with a configured `stop` command uses `stop_comfy_step` (with drain).
        // Monitor-only `[comfy]` (empty `stop`) is registered as `ServiceDriver::Monitor` and
        // skipped above so we never schedule an un-stoppable service.
        if svc.config.id == "comfy"
            && let Some(cfg) = app.config.comfy.as_ref().filter(|c| !c.stop.is_empty())
        {
            let st = comfy::probe_once(cfg).await;
            app.store.set_comfy(st.clone());
            if st.busy {
                active_workloads.push(format!(
                    "ComfyUI ({} running, {} queued)",
                    st.running, st.pending
                ));
            }
            if st.state != "stopped" {
                comfy_running = true;
                stopping_services.push("comfy".to_owned());
            }
            continue;
        }
        let st = services::probe_once(&svc, &orbit_addrs).await;
        app.services.set_status(st.clone());
        if st.busy {
            active_workloads.push(format!(
                "service '{}' ({} running, {} queued)",
                svc.config.id, st.running, st.pending
            ));
        }
        if st.state != "stopped" {
            stopping_services.push(svc.config.id.clone());
            stop_services.push(svc);
        }
    }
    app.store.set_services(app.services.all_statuses());

    // Re-check Flare and OpenAI router activity right after service probes finish so any request
    // that arrived during HTTP probing is caught before committing to stop.
    for group in &running_groups {
        if let Some((act, pend)) = app.store.activity(group)
            && act + pend > 0
            && !active_workloads
                .iter()
                .any(|w| w.starts_with(&format!("Flare '{group}'")))
        {
            active_workloads.push(format!("Flare '{group}' ({act} active, {pend} queued)"));
        }
    }
    let (post_reqs, post_swap) = app.openai.in_flight_activity();
    if post_reqs > 0 && inflight_reqs == 0 {
        active_workloads.push(format!(
            "OpenAI router ({post_reqs} in-flight request{})",
            if post_reqs == 1 { "" } else { "s" }
        ));
    }
    if post_swap && !swap_in_flight {
        active_workloads.push("OpenAI router (hotswap in progress)".to_owned());
    }

    if !active_workloads.is_empty() {
        return Err(Refusal::FleetActive(active_workloads));
    }
    if running_groups.is_empty() && !comfy_running && stop_services.is_empty() {
        return Ok(FleetDownOutcome::AlreadyIdle);
    }

    let initial_phase = if comfy_running {
        OperationPhase::StoppingComfy
    } else if !stop_services.is_empty() {
        OperationPhase::StoppingService
    } else {
        OperationPhase::Stopping
    };
    let (operation, cancel_rx) = app.control.begin_with_held_lease(
        OperationKind::FullStop,
        "fleet",
        running_groups.clone(),
        initial_phase,
        None,
        key,
        lease,
    )?;
    // Use a short non-forced graceful drain as defense-in-depth in case a direct `:7777` request
    // lands between the final idle check and `stop_group`.
    let plan = Plan {
        stop_comfy_first: comfy_running,
        stop_services,
        drain: true,
        drain_timeout: Duration::from_secs(5),
        force_after_drain: false,
        ..Plan::default()
    };
    tokio::spawn(carry(app.clone(), operation.clone(), plan, cancel_rx));
    Ok(FleetDownOutcome::Started(Box::new(FleetDownPlan {
        operation,
        stopping_groups: running_groups,
        stopping_services,
    })))
}

/// Full stop: ComfyUI first, then any running Flare group(s).
pub async fn full_stop(app: &Arc<App>, key: &str, opts: StopDrain) -> Result<Operation, Refusal> {
    if let Some(running) = app.control.running() {
        return Err(Refusal::Busy(Box::new(running)));
    }
    let cfg = require_comfy(app)?.clone();
    app.invalidate().await;
    let ls = app
        .ls()
        .await
        .map_err(|error| Refusal::State(format!("cannot list the groups: {error}")))?;
    let running_groups = holders(&ls, &[]);
    let comfy_st = comfy::probe_once(&cfg).await;
    app.store.set_comfy(comfy_st.clone());
    let comfy_running = comfy_st.state != "stopped";
    if !comfy_running && running_groups.is_empty() {
        return Err(Refusal::State(
            "neither Flare nor ComfyUI is running".into(),
        ));
    }
    if !opts.force && !opts.drain {
        if comfy_st.busy {
            return Err(Refusal::ComfyBusy {
                running: comfy_st.running,
                pending: comfy_st.pending,
            });
        }
        if let Some(refusal) = active(app, &running_groups) {
            return Err(refusal);
        }
    }
    let initial_phase = if opts.drain {
        OperationPhase::Draining
    } else if comfy_running {
        OperationPhase::StoppingComfy
    } else {
        OperationPhase::Stopping
    };
    let label = running_groups
        .first()
        .cloned()
        .unwrap_or_else(|| "comfy".to_owned());
    let (operation, cancel_rx) = app.control.begin_with_lease(
        app,
        OperationKind::FullStop,
        &label,
        running_groups,
        initial_phase,
        None,
        key,
    )?;
    let plan = Plan {
        stop_comfy_first: comfy_running,
        drain: opts.drain,
        drain_timeout: opts.timeout(),
        force_after_drain: opts.force,
        ..Plan::default()
    };
    tokio::spawn(carry(app.clone(), operation.clone(), plan, cancel_rx));
    Ok(operation)
}

/// Full restart: stop ComfyUI -> stop running Flare -> start target Flare -> start ComfyUI.
pub async fn full_restart(
    app: &Arc<App>,
    group: Option<String>,
    key: &str,
    opts: StopDrain,
) -> Result<Operation, Refusal> {
    if let Some(running) = app.control.running() {
        return Err(Refusal::Busy(Box::new(running)));
    }
    let cfg = require_comfy(app)?.clone();
    app.invalidate().await;
    let ls = app
        .ls()
        .await
        .map_err(|error| Refusal::State(format!("cannot list the groups: {error}")))?;
    let running_groups = holders(&ls, &[]);
    let target = group
        .filter(|s| !s.trim().is_empty())
        .or_else(|| running_groups.first().cloned())
        .or_else(|| cfg.default_group.clone())
        .ok_or_else(|| {
            Refusal::BadRequest(
                "specify {\"group\": \"NAME\"} or set [comfy].default_group in uplink.toml".into(),
            )
        })?;
    let saved = ls
        .saved
        .iter()
        .find(|s| s.name == target)
        .ok_or_else(|| Refusal::Unknown(target.clone()))?;
    let comfy_st = comfy::probe_once(&cfg).await;
    app.store.set_comfy(comfy_st.clone());
    let comfy_running = comfy_st.state != "stopped";
    if !opts.force && !opts.drain {
        if comfy_st.busy {
            return Err(Refusal::ComfyBusy {
                running: comfy_st.running,
                pending: comfy_st.pending,
            });
        }
        if let Some(refusal) = active(app, &running_groups) {
            return Err(refusal);
        }
    }
    let rdma_warns = check_rdma_links_for_nodes(&app.store.live(), &saved.nodes);
    let warning = combine_warnings(None, rdma_warns);
    let initial_phase = if opts.drain && (comfy_running || !running_groups.is_empty()) {
        OperationPhase::Draining
    } else if comfy_running {
        OperationPhase::StoppingComfy
    } else if !running_groups.is_empty() {
        OperationPhase::Stopping
    } else {
        OperationPhase::Preparing
    };
    let (operation, cancel_rx) = app.control.begin_with_lease(
        app,
        OperationKind::FullRestart,
        &target,
        running_groups,
        initial_phase,
        warning,
        key,
    )?;
    let plan = Plan {
        nodes: saved.nodes.clone(),
        stop_comfy_first: comfy_running,
        start_flare: true,
        start_comfy_after: true,
        drain: opts.drain,
        drain_timeout: opts.timeout(),
        force_after_drain: opts.force,
        ..Plan::default()
    };
    tokio::spawn(carry(app.clone(), operation.clone(), plan, cancel_rx));
    Ok(operation)
}

// ---- Structured `flare orbit run` builder, dynamic node launch, and `flare orbit rm` -----------

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct OrbitRunSpec {
    /// HF repo (`ORG/MODEL[@REV]`), absolute path (`/path/to/core`), or `NODE:/absolute/path`.
    pub core: String,
    /// Optional explicit ordered target nodes (e.g. `["spark-2", "spark-3"]`; first is rank 0).
    pub nodes: Vec<String>,
    /// Optional group name; required when `persistent = true`.
    pub name: Option<String>,
    /// When true, passes `--persistent` so `flare orbit run` itself saves the group into `orbit.toml`.
    pub persistent: bool,
    /// When true, passes `--dry-run` to preview placement without launching.
    pub dry_run: bool,
    /// When `core` is an absolute path under `topology.shared_models_mount` (e.g. NFS `/mnt/models`):
    /// - `false` (default): leave path unprefixed so Orbit stages the core into each node's fast
    ///   local NVMe cache (`~/.cache/flare/cores`) instead of streaming over NFS on every launch.
    /// - `true`: prefix `<rank0>:` so Orbit reads directly in place from the shared mount without
    ///   using local NVMe cache space.
    pub read_in_place: bool,
    /// Fabric transport override: `"auto"` (default, uses `[topology]`), `"direct"`, `"ring"`
    /// (`--roce-ring`), or `"chain"` (`--roce-chain`).
    pub roce_topology: Option<String>,
    /// Use host CPU proxy relaying instead of NIC hardware hairpin (`--roce-proxy`; requires `--roce-ring` or `--roce-chain`).
    pub roce_proxy: Option<bool>,
    pub host: Option<String>,
    pub port: Option<u16>,
    pub served_model_name: Option<String>,
    pub embedding_table_storage: Option<String>,
    pub embedding_table_cache_size: Option<String>,
    pub embedding_table_workers: Option<u32>,
    pub embedding_table_resident_scales: Option<bool>,
    pub mtp_draft_tokens: Option<u32>,
    pub mtp_adaptive_verification: Option<bool>,
    pub mtp_adaptive_verification_alpha: Option<f64>,
    pub lossless_kv_compression: Option<String>,
    pub memory_limit: Option<String>,
    /// Optional path to a local `publisher.json` bundle (`--publisher-keys`).
    pub publisher_keys: Option<String>,
    /// Explicit operator opt-in namespace for first-use third-party trust (`--dangerously-accept-publisher`).
    pub approve_publisher: Option<String>,
    /// Explicit operator opt-in SHA-256 key fingerprint (`--dangerously-approve-key`).
    pub approve_key_fingerprint: Option<String>,
    /// Optional extra `flare orbit run` CLI flags (validated `--flag [value]` tokens; blocks
    /// shell metacharacters and security-sensitive overrides).
    #[serde(default)]
    pub extra_args: Vec<String>,
}

#[derive(Clone, Debug, Serialize)]
pub struct BuiltOrbitRun {
    pub args: Vec<String>,
    pub command: String,
    pub persistent: bool,
    pub dry_run: bool,
    pub nodes: Vec<String>,
    pub roce_flag: Option<String>,
    pub transport: String,
    pub warnings: Vec<String>,
}

#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
pub struct PlacementOption {
    pub nodes: Vec<String>,
    pub roce_flag: Option<String>,
    pub transport: String,
    pub port_suggestion: u16,
}

/// Choose the first free serving port starting at 7777 (avoiding any port currently in use).
pub fn suggest_serving_port(used_ports: &[u16]) -> u16 {
    (7777u16..=7899)
        .find(|p| !used_ports.contains(p))
        .unwrap_or(8000)
}

/// Ordered ring/chain node sequence from `[topology].nodes`, falling back to `cluster_nodes`.
pub fn ordered_topology_nodes(topology: &TopologyConfig, cluster_nodes: &[String]) -> Vec<String> {
    if !topology.nodes.is_empty() {
        topology.nodes.clone()
    } else {
        cluster_nodes.to_vec()
    }
}

/// Compute all physically valid free node placements of size `tp_size` for the configured
/// interconnect topology (`switched`, `ring`, or `chain`), along with the required RoCE flag.
pub fn compute_placements(
    topology: &TopologyConfig,
    cluster_nodes: &[String],
    busy_nodes: &[String],
    tp_size: usize,
    used_ports: &[u16],
) -> Vec<PlacementOption> {
    if tp_size == 0 {
        return Vec::new();
    }
    let ordered = ordered_topology_nodes(topology, cluster_nodes);
    let n = ordered.len();
    if n < tp_size {
        return Vec::new();
    }
    let is_free = |node: &str| !busy_nodes.iter().any(|b| b == node);
    let port_suggestion = suggest_serving_port(used_ports);
    let mut out = Vec::new();

    if tp_size == 1 {
        for node in &ordered {
            if is_free(node) {
                out.push(PlacementOption {
                    nodes: vec![node.clone()],
                    roce_flag: None,
                    transport: "local".into(),
                    port_suggestion,
                });
            }
        }
        return out;
    }

    match topology.kind {
        TopologyKind::Switched => {
            let free: Vec<String> = ordered
                .iter()
                .filter(|node| is_free(node))
                .cloned()
                .collect();
            if free.len() < tp_size {
                return out;
            }
            for start in 0..=free.len() - tp_size {
                out.push(PlacementOption {
                    nodes: free[start..start + tp_size].to_vec(),
                    roce_flag: None,
                    transport: "direct".into(),
                    port_suggestion,
                });
            }
        }
        TopologyKind::Ring => {
            if tp_size == n {
                if ordered.iter().all(|node| is_free(node)) {
                    out.push(PlacementOption {
                        nodes: ordered,
                        roce_flag: Some("--roce-ring".into()),
                        transport: "roce-ring".into(),
                        port_suggestion,
                    });
                }
            } else {
                // Any contiguous arc around the closed ring (including wrap-around `N-1 -> 0`).
                let (roce_flag, transport) = if tp_size == 2 {
                    (None, "direct")
                } else {
                    (Some("--roce-chain".into()), "roce-chain")
                };
                for start in 0..n {
                    let slice: Vec<String> = (0..tp_size)
                        .map(|offset| ordered[(start + offset) % n].clone())
                        .collect();
                    if slice.iter().all(|node| is_free(node)) {
                        out.push(PlacementOption {
                            nodes: slice,
                            roce_flag: roce_flag.clone(),
                            transport: transport.into(),
                            port_suggestion,
                        });
                    }
                }
            }
        }
        TopologyKind::Chain => {
            let (roce_flag, transport) = if tp_size == 2 {
                (None, "direct")
            } else {
                (Some("--roce-chain".into()), "roce-chain")
            };
            for start in 0..=n - tp_size {
                let slice = ordered[start..start + tp_size].to_vec();
                if slice.iter().all(|node| is_free(node)) {
                    out.push(PlacementOption {
                        nodes: slice,
                        roce_flag: roce_flag.clone(),
                        transport: transport.into(),
                        port_suggestion,
                    });
                }
            }
        }
    }
    out
}

/// Check whether `selected` forms a contiguous arc (clockwise or counter-clockwise) in `ring`
/// (with wrap-around when `closed == true`).
fn is_contiguous_in_order(order: &[String], selected: &[String], closed: bool) -> bool {
    let n = order.len();
    let k = selected.len();
    if k <= 1 {
        return true;
    }
    if n < k {
        return false;
    }
    let Some(positions): Option<Vec<usize>> = selected
        .iter()
        .map(|s| order.iter().position(|o| o == s))
        .collect()
    else {
        return false;
    };
    // Ensure all selected nodes are unique.
    let mut uniq = positions.clone();
    uniq.sort_unstable();
    uniq.dedup();
    if uniq.len() != k {
        return false;
    }
    let step_matches = |dir: isize| -> bool {
        positions.windows(2).all(|w| {
            let a = w[0] as isize;
            let b = w[1] as isize;
            if closed {
                (a + dir).rem_euclid(n as isize) == b
            } else {
                a + dir == b
            }
        })
    };
    step_matches(1) || step_matches(-1)
}

/// Validate `nodes` and `roce_topology` against `[topology]`, returning
/// `(optional_cli_flag, transport_label, warnings)`.
pub(crate) fn resolve_roce_transport(
    topology: &TopologyConfig,
    nodes: &[String],
    requested: Option<&str>,
) -> Result<(Option<&'static str>, &'static str, Vec<String>), String> {
    let mode = requested
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("auto");
    if !matches!(mode, "auto" | "direct" | "ring" | "chain") {
        return Err(format!(
            "invalid roce_topology '{mode}' (expected 'auto', 'direct', 'ring', or 'chain')"
        ));
    }

    let k = nodes.len();
    let mut warnings = Vec::new();
    if k <= 1 {
        return Ok((None, "local", warnings));
    }

    let has_order = !topology.nodes.is_empty();
    let n = topology.nodes.len();

    if has_order && matches!(topology.kind, TopologyKind::Ring | TopologyKind::Chain) {
        let closed = topology.kind == TopologyKind::Ring;
        if !is_contiguous_in_order(&topology.nodes, nodes, closed) {
            let valid = compute_placements(topology, &topology.nodes, &[], k, &[]);
            let examples: Vec<String> = valid.iter().take(4).map(|p| p.nodes.join(",")).collect();
            let hint = if examples.is_empty() {
                String::new()
            } else {
                format!("; valid adjacent placements: {}", examples.join(" | "))
            };
            if mode == "auto" || mode == "ring" || mode == "chain" {
                return Err(format!(
                    "nodes [{}] are not contiguous on the {} topology [{}]{hint}",
                    nodes.join(", "),
                    topology.kind.as_str(),
                    topology.nodes.join(", ")
                ));
            }
            warnings.push(format!(
                "Selected nodes [{}] are non-adjacent in {} topology; direct override requested.",
                nodes.join(", "),
                topology.kind.as_str()
            ));
        }
    }

    match mode {
        "direct" => Ok((None, "direct", warnings)),
        "ring" => {
            if topology.kind == TopologyKind::Ring && has_order && k > 2 && k < n {
                return Err(format!(
                    "cannot use --roce-ring for {k} nodes of a {n}-node ring (the two ends have no direct cable); use roce_topology='chain' (--roce-chain)"
                ));
            }
            if topology.kind == TopologyKind::Chain && k > 2 {
                return Err(
                    "cannot use --roce-ring on an open chain topology; use roce_topology='chain' (--roce-chain)"
                        .into(),
                );
            }
            Ok((Some("--roce-ring"), "roce-ring", warnings))
        }
        "chain" => Ok((Some("--roce-chain"), "roce-chain", warnings)),
        _ => {
            // "auto": pick the exact transport for this slice size & topology.
            match topology.kind {
                TopologyKind::Switched => Ok((None, "direct", warnings)),
                TopologyKind::Ring => {
                    if k == 2 {
                        Ok((None, "direct", warnings))
                    } else if has_order && k == n {
                        Ok((Some("--roce-ring"), "roce-ring", warnings))
                    } else if has_order && k < n {
                        Ok((Some("--roce-chain"), "roce-chain", warnings))
                    } else {
                        Ok((Some("--roce-ring"), "roce-ring", warnings))
                    }
                }
                TopologyKind::Chain => {
                    if k == 2 {
                        Ok((None, "direct", warnings))
                    } else {
                        Ok((Some("--roce-chain"), "roce-chain", warnings))
                    }
                }
            }
        }
    }
}

pub(crate) fn is_safe_token(s: &str, allow_slash_colon_at: bool) -> bool {
    !s.is_empty()
        && s.len() <= 256
        && !s.starts_with('-')
        && !s.contains("..")
        && s.bytes().all(|b| {
            b.is_ascii_alphanumeric()
                || b"-_.".contains(&b)
                || (allow_slash_colon_at && b"/:@".contains(&b))
        })
}

fn is_safe_size_spec(s: &str) -> bool {
    let trimmed = s.trim();
    let rest = trimmed.strip_prefix('-').unwrap_or(trimmed);
    !rest.is_empty()
        && rest.len() <= 32
        && rest.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'.')
}

/// Validate an [`OrbitRunSpec`] and assemble the exact allowlisted `flare orbit run` arguments,
/// applying `[topology]` RoCE transport rules and shared-mount `<rank0>:` prefixing.
pub fn build_orbit_run(
    spec: &OrbitRunSpec,
    default_cluster: Option<&str>,
    topology: &TopologyConfig,
) -> Result<BuiltOrbitRun, String> {
    let raw_core = spec.core.trim();
    if !is_safe_token(raw_core, true) {
        return Err(format!("invalid core reference '{raw_core}'"));
    }
    if spec.persistent && spec.name.as_deref().map(str::trim).unwrap_or("").is_empty() {
        return Err("name is required when persistent=true".into());
    }

    let mut clean_nodes = Vec::with_capacity(spec.nodes.len());
    for n in &spec.nodes {
        let t = n.trim();
        if !is_safe_token(t, false) {
            return Err(format!("invalid node name '{t}'"));
        }
        clean_nodes.push(t.to_owned());
    }

    let (roce_flag, transport, mut warnings) =
        resolve_roce_transport(topology, &clean_nodes, spec.roce_topology.as_deref())?;

    // If `raw_core` is an absolute path inside `topology.shared_models_mount` (e.g. NFS `/mnt/models/...`)
    // and we know the rank-zero node:
    // - By default (`read_in_place == false`), keep it unprefixed so Orbit stages the core once
    //   into local NVMe cache (`~/.cache/flare/cores`) rather than streaming over NFS on every start.
    // - When `read_in_place == true`, prefix `<rank0>:` so Orbit reads directly in place from NFS.
    let mut core = raw_core.to_owned();
    if let (Some(mount), Some(rank0)) = (&topology.shared_models_mount, clean_nodes.first())
        && !raw_core.contains(':')
        && raw_core.starts_with('/')
    {
        let mount_str = mount.to_string_lossy();
        let mount_prefix = mount_str.trim_end_matches('/');
        if !mount_prefix.is_empty()
            && (raw_core == mount_prefix
                || raw_core
                    .strip_prefix(mount_prefix)
                    .is_some_and(|rest| rest.starts_with('/')))
        {
            if spec.read_in_place {
                core = format!("{rank0}:{raw_core}");
                warnings.push(format!(
                    "read_in_place=true: {rank0} will read directly from {mount_prefix} (no local NVMe caching); pre-stage with POST /api/cores/push for full NVMe/Engram speed"
                ));
            } else {
                warnings.push(format!(
                    "core resides in cold storage ({mount_prefix}); Orbit will stage it to local NVMe on launch (pre-stage with POST /api/cores/push, or set read_in_place=true to stream directly from {rank0}:)"
                ));
            }
        }
    }

    let mut args = vec![core];

    if !clean_nodes.is_empty() {
        args.push("--nodes".into());
        args.push(clean_nodes.join(","));
    } else if let Some(cluster) = default_cluster {
        args.push("--cluster".into());
        args.push(cluster.to_owned());
    }

    if let Some(flag) = roce_flag {
        args.push(flag.into());
        if spec.roce_proxy == Some(true) {
            args.push("--roce-proxy".into());
        }
    } else if spec.roce_proxy == Some(true) {
        return Err("roce_proxy requires --roce-ring or --roce-chain transport".into());
    }

    if let Some(name) = spec
        .name
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        if !is_safe_token(name, false) {
            return Err(format!("invalid group name '{name}'"));
        }
        args.push("--name".into());
        args.push(name.to_owned());
    }
    if spec.persistent {
        args.push("--persistent".into());
    } else {
        warnings.push(
            "Ephemeral launch: will not be saved to orbit.toml (toggle persistent=true to save)."
                .into(),
        );
    }
    if spec.dry_run {
        args.push("--dry-run".into());
    } else {
        args.push("--detach".into());
    }

    if let Some(host) = spec
        .host
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        if !is_safe_token(host, true) {
            return Err(format!("invalid host '{host}'"));
        }
        args.push("--host".into());
        args.push(host.to_owned());
    }
    if let Some(port) = spec.port {
        if port == 0 {
            return Err("port must be 1..=65535".into());
        }
        args.push("--port".into());
        args.push(port.to_string());
    }
    if let Some(model) = spec
        .served_model_name
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        if !is_safe_token(model, true) {
            return Err(format!("invalid served_model_name '{model}'"));
        }
        args.push("--served-model-name".into());
        args.push(model.to_owned());
    }
    if let Some(storage) = spec.embedding_table_storage.as_deref() {
        if !matches!(storage, "disk" | "ram") {
            return Err(format!(
                "invalid embedding_table_storage '{storage}' (expected 'disk' or 'ram')"
            ));
        }
        args.push("--embedding-table-storage".into());
        args.push(storage.to_owned());
    }
    if let Some(sz) = spec
        .embedding_table_cache_size
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        if sz.starts_with('-') || !is_safe_size_spec(sz) {
            return Err(format!("invalid embedding_table_cache_size '{sz}'"));
        }
        args.push("--embedding-table-cache-size".into());
        args.push(sz.to_owned());
    }
    if let Some(w) = spec.embedding_table_workers {
        if !matches!(w, 1 | 2 | 4 | 8) {
            return Err(format!(
                "embedding_table_workers must be 1, 2, 4, or 8 (got {w})"
            ));
        }
        args.push("--embedding-table-workers".into());
        args.push(w.to_string());
    }
    match spec.embedding_table_resident_scales {
        Some(true) => args.push("--embedding-table-resident-scales".into()),
        Some(false) => args.push("--no-embedding-table-resident-scales".into()),
        None => {}
    }
    if let Some(n) = spec.mtp_draft_tokens {
        if n > 16 {
            return Err(format!("mtp_draft_tokens must be 0..=16 (got {n})"));
        }
        args.push("--mtp-draft-tokens".into());
        args.push(n.to_string());
    }
    match spec.mtp_adaptive_verification {
        Some(true) => args.push("--mtp-adaptive-verification".into()),
        Some(false) => args.push("--no-mtp-adaptive-verification".into()),
        None => {}
    }
    if let Some(alpha) = spec.mtp_adaptive_verification_alpha {
        if !alpha.is_finite() || alpha <= 0.0 || alpha > 10.0 {
            return Err("mtp_adaptive_verification_alpha must be between 0 and 10".into());
        }
        args.push("--mtp-adaptive-verification-alpha".into());
        args.push(format!("{alpha}"));
    }
    if let Some(codec) = spec.lossless_kv_compression.as_deref() {
        if !matches!(codec, "off" | "cpu" | "gpu") {
            return Err(format!(
                "invalid lossless_kv_compression '{codec}' (expected 'off', 'cpu', or 'gpu')"
            ));
        }
        args.push("--lossless-kv-compression".into());
        args.push(codec.to_owned());
    }
    if let Some(limit) = spec
        .memory_limit
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        if !is_safe_size_spec(limit) {
            return Err(format!("invalid memory_limit '{limit}'"));
        }
        args.push(format!("--memory-limit={limit}"));
    }

    if let Some(pk) = spec
        .publisher_keys
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        if !pk.starts_with('/') || !is_safe_token(pk, true) || pk.contains("..") {
            return Err(format!(
                "invalid publisher_keys path '{pk}' (must be an absolute path without '..')"
            ));
        }
        args.push("--publisher-keys".into());
        args.push(pk.to_owned());
    }
    if let Some(pub_ns) = spec
        .approve_publisher
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        if !is_safe_token(pub_ns, false) {
            return Err(format!("invalid approve_publisher namespace '{pub_ns}'"));
        }
        args.push("--dangerously-accept-publisher".into());
        args.push(pub_ns.to_owned());
    }
    if let Some(fp) = spec
        .approve_key_fingerprint
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        let clean = fp.strip_prefix("sha256:").unwrap_or(fp);
        let valid_fp = !clean.is_empty()
            && clean.len() <= 128
            && clean
                .bytes()
                .all(|b| b.is_ascii_hexdigit() || b == b':' || b == b'-');
        if !valid_fp {
            return Err(format!("invalid approve_key_fingerprint '{fp}'"));
        }
        args.push("--dangerously-approve-key".into());
        args.push(fp.to_owned());
    }

    validate_and_append_extra_args(&spec.extra_args, &mut args)?;

    let command = format!("flare orbit run {}", args.join(" "));
    Ok(BuiltOrbitRun {
        args,
        command,
        persistent: spec.persistent,
        dry_run: spec.dry_run,
        nodes: clean_nodes,
        roce_flag: roce_flag.map(str::to_owned),
        transport: transport.to_owned(),
        warnings,
    })
}

fn validate_and_append_extra_args(extra: &[String], args: &mut Vec<String>) -> Result<(), String> {
    if extra.len() > 64 {
        return Err("too many extra_args (max 64 tokens)".into());
    }
    const BLOCKED_FLAGS: &[&str] = &[
        "--nodes",
        "--cluster",
        "--name",
        "--persistent",
        "--detach",
        "--dry-run",
        "--publisher-keys",
        "--dangerously-accept-publisher",
        "--dangerously-approve-key",
    ];
    let mut expect_value_allowed = false;
    for raw in extra {
        let tok = raw.trim();
        if tok.is_empty() {
            continue;
        }
        if let Some(rest) = tok.strip_prefix("--") {
            let (flag_name, inline_val) = match rest.split_once('=') {
                Some((k, v)) => (k, Some(v)),
                None => (rest, None),
            };
            if flag_name.is_empty()
                || flag_name.len() > 64
                || !flag_name
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
            {
                return Err(format!("invalid custom flag '{tok}'"));
            }
            let full_flag = format!("--{flag_name}");
            if BLOCKED_FLAGS.contains(&full_flag.as_str())
                || full_flag.starts_with("--dangerously-")
            {
                return Err(format!(
                    "flag '{full_flag}' cannot be passed via extra_args (use its dedicated field)"
                ));
            }
            if let Some(val) = inline_val {
                if val.is_empty() || !is_safe_token(val, true) {
                    return Err(format!("invalid value in custom flag '{tok}'"));
                }
                expect_value_allowed = false;
            } else {
                expect_value_allowed = true;
            }
            args.push(tok.to_owned());
        } else {
            if !expect_value_allowed {
                return Err(format!(
                    "unexpected positional token '{tok}' in extra_args (custom args must start with --flag)"
                ));
            }
            if !is_safe_token(tok, true) {
                return Err(format!("invalid custom flag value '{tok}'"));
            }
            args.push(tok.to_owned());
            expect_value_allowed = false;
        }
    }
    Ok(())
}

pub enum LaunchResult {
    DryRun(Value),
    Started(Box<Operation>),
}

/// Either run `flare orbit run ... --dry-run` synchronously (returning placement output) or
/// launch the group asynchronously through Uplink's operation serializer.
pub async fn launch_custom(
    app: &Arc<App>,
    spec: OrbitRunSpec,
    key: &str,
) -> Result<LaunchResult, Refusal> {
    let built = build_orbit_run(&spec, app.flare.cluster.as_deref(), &app.config.topology)
        .map_err(Refusal::BadRequest)?;
    if spec.dry_run {
        let mut cmd = app.flare.run_args(&built.args);
        let output = tokio::time::timeout(Duration::from_secs(20), cmd.output())
            .await
            .map_err(|_| Refusal::BadRequest("flare orbit run --dry-run timed out".into()))?
            .map_err(|e| Refusal::BadRequest(format!("cannot run flare: {e}")))?;
        let mut lines: Vec<String> = String::from_utf8_lossy(&output.stdout)
            .lines()
            .map(str::to_owned)
            .collect();
        lines.extend(
            String::from_utf8_lossy(&output.stderr)
                .lines()
                .map(str::to_owned),
        );
        return Ok(LaunchResult::DryRun(json!({
            "ok": output.status.success(),
            "command": built.command,
            "args": built.args,
            "output": lines,
        })));
    }

    if let Some(running_op) = app
        .control
        .snapshot()
        .filter(|op| op.state == OperationState::Running)
    {
        return Err(Refusal::Busy(Box::new(running_op)));
    }
    app.invalidate().await;
    let ls = app.ls().await.map_err(|e| Refusal::BadRequest(e.0))?;
    let held = holders(&ls, &built.nodes);
    let explicit_name = spec
        .name
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let label = explicit_name.unwrap_or(spec.core.trim()).to_owned();
    if !held.is_empty() {
        return Err(Refusal::Held {
            group: label,
            holders: held,
        });
    }

    let kv_warn = overlap_kv_warning(app, &built.nodes).await;
    let mut all_warns = built.warnings.clone();
    all_warns.extend(check_rdma_links_for_nodes(&app.store.live(), &built.nodes));
    let warning = combine_warnings(kv_warn, all_warns);
    let initial_phase = if app.config.pre_start.is_empty() {
        OperationPhase::Starting
    } else {
        OperationPhase::Preparing
    };
    let (operation, cancel_rx) = app.control.begin_with_lease(
        app,
        OperationKind::Launch,
        &label,
        Vec::new(),
        initial_phase,
        warning,
        key,
    )?;
    if !spec.persistent {
        let track_name = explicit_name.unwrap_or(label.as_str());
        app.record_ephemeral_core(track_name, &spec.core);
    }
    if let (Some(name), Some(rank0)) = (explicit_name, built.nodes.first()) {
        let port = spec.port.unwrap_or(8000);
        app.store
            .set_group_url_hint(name.to_owned(), format!("http://{rank0}:{port}"));
    }
    let plan = Plan {
        nodes: built.nodes,
        start_flare: true,
        custom_run_args: Some(built.args),
        ..Plan::default()
    };
    tokio::spawn(carry(app.clone(), operation.clone(), plan, cancel_rx));
    Ok(LaunchResult::Started(Box::new(operation)))
}

/// Run the configured `pre_start` command (e.g. `uplink/examples/purge`) on demand across
/// the cluster nodes through Uplink's operation serializer, streaming live logs via SSE.
pub async fn purge_cluster(app: &Arc<App>, key: &str) -> Result<Operation, Refusal> {
    if app.config.pre_start.is_empty() {
        return Err(Refusal::NotConfigured(
            "pre_start cache purge command is not configured in uplink.toml".into(),
        ));
    }
    if let Some(running) = app.control.running() {
        return Err(Refusal::Busy(Box::new(running)));
    }
    let mut nodes: Vec<String> = match app.ls().await {
        Ok(ls) => ls.nodes.iter().map(|n| n.name.clone()).collect(),
        Err(_) => Vec::new(),
    };
    if nodes.is_empty()
        && let Some(obj) = app.store.live()["nodes"].as_object()
    {
        nodes = obj.keys().cloned().collect();
    }
    nodes.sort();
    nodes.dedup();
    let (operation, cancel_rx) = app.control.begin_with_lease(
        app,
        OperationKind::Purge,
        "cluster",
        Vec::new(),
        OperationPhase::Preparing,
        None,
        key,
    )?;
    let plan = Plan {
        nodes,
        purge_only: true,
        ..Plan::default()
    };
    tokio::spawn(carry(app.clone(), operation.clone(), plan, cancel_rx));
    Ok(operation)
}

/// Remove a stopped saved group via `flare orbit rm NAME` (never edits `orbit.toml` directly).
pub async fn remove_group(app: &Arc<App>, name: &str, key: &str) -> Result<Value, Refusal> {
    if !is_safe_token(name, false) {
        return Err(Refusal::BadRequest(format!("invalid group name '{name}'")));
    }
    if let Some(running_op) = app.control.running() {
        return Err(Refusal::Busy(Box::new(running_op)));
    }
    let _lease = app
        .fleet_lease
        .try_acquire("control", format!("remove {name}"))
        .map_err(|holder| {
            Refusal::State(format!(
                "cluster is busy ({}: {}); try again once it finishes",
                holder.owner, holder.reason
            ))
        })?;
    app.invalidate().await;
    let ls = app.ls().await.map_err(|e| Refusal::BadRequest(e.0))?;
    if !ls.saved.iter().any(|s| s.name == name) {
        return Err(Refusal::Unknown(name.to_owned()));
    }
    if running(&ls, name) {
        return Err(Refusal::State(format!(
            "group {name} is currently running; stop it before removing"
        )));
    }
    let mut cmd = app.flare.rm(name);
    let output = tokio::time::timeout(Duration::from_secs(20), cmd.output())
        .await
        .map_err(|_| Refusal::BadRequest("flare orbit rm timed out".into()))?
        .map_err(|e| Refusal::BadRequest(format!("cannot run flare orbit rm: {e}")))?;
    if !output.status.success() {
        return Err(Refusal::BadRequest(format!(
            "flare orbit rm {name} failed: {}",
            crate::flare::last_line(&output.stderr)
        )));
    }
    app.invalidate().await;
    let op = Operation {
        id: 0,
        kind: OperationKind::Remove,
        group: name.to_owned(),
        stops: Vec::new(),
        state: OperationState::Succeeded,
        phase: OperationPhase::Removed,
        launch: None,
        error: None,
        drain_timed_out: false,
        warning: None,
        requested_by: key.to_owned(),
        started_at: now_millis(),
        finished_at: Some(now_millis()),
        log: Vec::new(),
    };
    app.self_metrics
        .record_operation_outcome(OperationKind::Remove, OperationState::Succeeded);
    tracing::info!(
        kind = %op.kind,
        group = %op.group,
        requested_by = %op.requested_by,
        "removed saved group"
    );
    audit(app, &op, "removed").await;
    Ok(json!({ "removed": name }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_launch_is_read_from_the_started_line() {
        let lines: Vec<String> = [
            "placement of glm53f (gb10, 2 hosts):",
            "group glm53f-20261119T035303Z-f95d: 2 ranks, rendezvous 198.51.100.10:29800",
            "group glm53f-20261119T035303Z-f95d started; once loaded, rank zero on spark-0 serves http://spark-0:7777",
        ]
        .iter()
        .map(|line| (*line).to_owned())
        .collect();
        assert_eq!(
            started_launch(&lines).as_deref(),
            Some("glm53f-20261119T035303Z-f95d")
        );
        assert_eq!(started_url(&lines).as_deref(), Some("http://spark-0:7777"));
        assert_eq!(
            started_url(&[
                "group x-1 started; once loaded, rank zero on spark-0 serves spark-0:7777".into()
            ]),
            None,
            "bare host:port without http:// scheme must be rejected (N-12)"
        );
        assert_eq!(started_launch(&lines[..2]), None);
        assert_eq!(
            last_error(&lines[..1]),
            "placement of glm53f (gb10, 2 hosts):"
        );
    }

    #[test]
    fn holders_are_the_running_groups_on_the_targets_nodes() {
        let ls: Ls = serde_json::from_str(include_str!(
            "../tests/fixtures/captures/flare-20261119T035209Z/ls.json"
        ))
        .unwrap();
        assert_eq!(holders(&ls, &[]), ["glm53f"]);
        assert_eq!(holders(&ls, &["spark-1".to_owned()]), ["glm53f"]);
        assert!(holders(&ls, &["elsewhere".to_owned()]).is_empty());
        assert!(running(&ls, "glm53f"));
        assert!(!running(&ls, "mimo26f"));
        let stopped: Ls = serde_json::from_str(include_str!(
            "../tests/fixtures/captures/flare-20261119T035209Z/ls-stopped.json"
        ))
        .unwrap();
        assert!(holders(&stopped, &[]).is_empty());
    }

    #[test]
    fn one_operation_runs_at_a_time() {
        let control = Control::default();
        let (first, _rx) = control
            .begin(
                OperationKind::Switch,
                "mimo26f",
                vec!["glm53f".into()],
                OperationPhase::Stopping,
                None,
                "aurora",
            )
            .unwrap();
        assert_eq!(
            (first.id, first.state, first.phase),
            (1, OperationState::Running, OperationPhase::Stopping)
        );
        let busy = control
            .begin(
                OperationKind::Stop,
                "glm53f",
                Vec::new(),
                OperationPhase::Stopping,
                None,
                "aurora",
            )
            .unwrap_err();
        assert_eq!(busy.id, 1);
        control.update(1, |operation| operation.state = OperationState::Failed);
        let (second, _rx2) = control
            .begin(
                OperationKind::Start,
                "glm53f",
                Vec::new(),
                OperationPhase::Preparing,
                None,
                "aurora",
            )
            .unwrap();
        assert_eq!((second.id, second.phase), (2, OperationPhase::Preparing));
        for n in 0..LOG_LINES + 5 {
            control.log(2, format!("line {n}"));
        }
        let log = control.snapshot().unwrap().log;
        assert_eq!(log.len(), LOG_LINES);
        assert_eq!(log[0], "line 5");
    }

    #[test]
    fn builds_validated_flare_orbit_run_commands_with_nodes_and_persistence() {
        let spec = OrbitRunSpec {
            core: "JMNI-Labs/Qwen3.8-Flash-Next-CSF-QAD-FLARE@gb10-tp2".into(),
            nodes: vec!["spark-2".into(), "spark-3".into()],
            name: Some("qwen38".into()),
            persistent: true,
            port: Some(7778),
            served_model_name: Some("Qwen3.8-Flash-Next".into()),
            embedding_table_storage: Some("ram".into()),
            mtp_draft_tokens: Some(7),
            mtp_adaptive_verification: Some(true),
            mtp_adaptive_verification_alpha: Some(0.5),
            lossless_kv_compression: Some("gpu".into()),
            ..OrbitRunSpec::default()
        };
        let built = build_orbit_run(&spec, Some("sparks"), &TopologyConfig::default()).unwrap();
        assert!(built.command.contains("--nodes spark-2,spark-3"));
        assert!(!built.command.contains("--cluster"));
        assert!(
            built
                .command
                .contains("--name qwen38 --persistent --detach")
        );
        assert!(built.command.contains("--embedding-table-storage ram"));
        assert!(built.command.contains("--mtp-draft-tokens 7"));
        assert!(built.command.contains("--lossless-kv-compression gpu"));
        assert!(built.warnings.is_empty());

        // `persistent = true` requires a group name.
        let bad = OrbitRunSpec {
            core: "org/model@gb10".into(),
            persistent: true,
            ..OrbitRunSpec::default()
        };
        assert!(build_orbit_run(&bad, None, &TopologyConfig::default()).is_err());

        // Rejects shell injection in core/node names.
        let inject = OrbitRunSpec {
            core: "org/model;rm -rf /".into(),
            ..OrbitRunSpec::default()
        };
        assert!(build_orbit_run(&inject, None, &TopologyConfig::default()).is_err());

        // Closed 4-Spark ring topology (`0 - 1 - 2 - 3 - 0`) + shared `/mnt/models` mount.
        let ring = TopologyConfig {
            kind: TopologyKind::Ring,
            nodes: vec![
                "spark-0".into(),
                "spark-1".into(),
                "spark-2".into(),
                "spark-3".into(),
            ],
            shared_models_mount: Some(std::path::PathBuf::from("/mnt/models")),
        };
        // TP2 adjacent pair (including wrap-around 3 -> 0) uses direct mode;
        // default `read_in_place = false` keeps the path unprefixed so Orbit stages to local NVMe,
        // while `read_in_place = true` prefixes `<rank0>:`.
        let tp2_stage = build_orbit_run(
            &OrbitRunSpec {
                core: "/mnt/models/qwen/model.safetensors".into(),
                nodes: vec!["spark-3".into(), "spark-0".into()],
                ..OrbitRunSpec::default()
            },
            None,
            &ring,
        )
        .unwrap();
        assert_eq!(tp2_stage.roce_flag, None);
        assert_eq!(tp2_stage.transport, "direct");
        assert_eq!(tp2_stage.args[0], "/mnt/models/qwen/model.safetensors");
        assert!(
            tp2_stage
                .warnings
                .iter()
                .any(|w| w.contains("cold storage"))
        );

        let tp2 = build_orbit_run(
            &OrbitRunSpec {
                core: "/mnt/models/qwen/model.safetensors".into(),
                nodes: vec!["spark-3".into(), "spark-0".into()],
                read_in_place: true,
                ..OrbitRunSpec::default()
            },
            None,
            &ring,
        )
        .unwrap();
        assert_eq!(tp2.roce_flag, None);
        assert_eq!(tp2.transport, "direct");
        assert_eq!(tp2.args[0], "spark-3:/mnt/models/qwen/model.safetensors");

        // Diagonal pair (0 <-> 2) has no direct CX-7 cable and is rejected in auto mode.
        assert!(
            build_orbit_run(
                &OrbitRunSpec {
                    core: "org/model@gb10-tp2".into(),
                    nodes: vec!["spark-0".into(), "spark-2".into()],
                    ..OrbitRunSpec::default()
                },
                None,
                &ring,
            )
            .is_err()
        );

        // TP3 contiguous arc (3 -> 0 -> 1) on a 4-node ring selects `--roce-chain` automatically
        // and rejects explicit `--roce-ring`.
        let tp3 = build_orbit_run(
            &OrbitRunSpec {
                core: "org/model@gb10-tp3".into(),
                nodes: vec!["spark-3".into(), "spark-0".into(), "spark-1".into()],
                ..OrbitRunSpec::default()
            },
            None,
            &ring,
        )
        .unwrap();
        assert_eq!(tp3.roce_flag.as_deref(), Some("--roce-chain"));
        assert!(tp3.command.contains("--roce-chain"));
        assert!(
            build_orbit_run(
                &OrbitRunSpec {
                    core: "org/model@gb10-tp3".into(),
                    nodes: vec!["spark-0".into(), "spark-1".into(), "spark-2".into()],
                    roce_topology: Some("ring".into()),
                    ..OrbitRunSpec::default()
                },
                None,
                &ring,
            )
            .is_err()
        );

        // Full TP4 ring selects `--roce-ring` automatically.
        let tp4 = build_orbit_run(
            &OrbitRunSpec {
                core: "org/model@gb10-tp4".into(),
                nodes: ring.nodes.clone(),
                ..OrbitRunSpec::default()
            },
            None,
            &ring,
        )
        .unwrap();
        assert_eq!(tp4.roce_flag.as_deref(), Some("--roce-ring"));
        assert!(tp4.command.contains("--roce-ring"));

        // Placement solver: with spark-0 & spark-1 busy, only `spark-2, spark-3` is a valid TP2 slice;
        // with only spark-3 busy, `spark-0-spark-1-spark-2` is the sole valid TP3 chain slice.
        let tp2_free = compute_placements(
            &ring,
            &ring.nodes,
            &["spark-0".into(), "spark-1".into()],
            2,
            &[7777],
        );
        assert_eq!(tp2_free.len(), 1);
        assert_eq!(tp2_free[0].nodes, vec!["spark-2", "spark-3"]);
        assert_eq!(tp2_free[0].port_suggestion, 7778);

        let tp3_free = compute_placements(&ring, &ring.nodes, &["spark-3".into()], 3, &[]);
        assert_eq!(tp3_free.len(), 1);
        assert_eq!(tp3_free[0].nodes, vec!["spark-0", "spark-1", "spark-2"]);
        assert_eq!(tp3_free[0].roce_flag.as_deref(), Some("--roce-chain"));

        // Thermal throttle detection picks up HW-THERM/SW-THERM and ignores PWR-CAP.
        let live = json!({
            "nodes": {
                "spark-0": {
                    "gpus": [
                        {"index": 0, "temperature": 84, "throttle_reasons": ["PWR-CAP", "HW-THERM"]}
                    ]
                },
                "spark-1": {
                    "gpus": [
                        {"index": 0, "temperature": 62, "throttle_reasons": ["PWR-CAP"]}
                    ]
                }
            }
        });
        let throttles = detect_thermal_throttles(&live);
        assert_eq!(throttles.len(), 1);
        assert_eq!(throttles[0].0, "spark-0");
        assert_eq!(throttles[0].2, Some(84));
        assert_eq!(throttles[0].3, vec!["HW-THERM"]);
    }

    #[test]
    fn rdma_preflight_and_cluster_health_detectors_work() {
        let gib = 1024u64 * 1024 * 1024;
        let live = json!({
            "nodes": {
                "spark-0": {
                    "reachable": true,
                    "memory_kind": "unified",
                    "memory_total": 122 * gib,
                    "memory_free": 4 * gib,
                    "host": {
                        "rdma_links": [
                            {"port": "rocep1s0f0:1", "state": "ACTIVE", "active": true, "rate": "200 Gb/sec", "rate_gbps": 200.0},
                            {"port": "rocep1s0f1:1", "state": "ACTIVE", "active": true, "rate": "200 Gb/sec", "rate_gbps": 200.0}
                        ]
                    }
                },
                "spark-1": {
                    "reachable": true,
                    "memory_kind": "unified",
                    "memory_total": 122 * gib,
                    "memory_free": 20 * gib,
                    "host": {
                        "rdma_links": [
                            {"port": "rocep1s0f0:1", "state": "ACTIVE", "active": true, "rate": "200 Gb/sec", "rate_gbps": 200.0},
                            {"port": "rocep1s0f1:1", "state": "DOWN", "active": false, "rate": "", "rate_gbps": 0.0}
                        ]
                    }
                },
                "spark-2": {
                    "reachable": false,
                    "error": "connection refused",
                    "memory_kind": "unified",
                    "memory_total": 122 * gib,
                    "memory_free": gib,
                    "host": {
                        "rdma_links": [
                            {"port": "rocep1s0f0:1", "state": "DOWN", "active": false, "rate": "", "rate_gbps": 0.0}
                        ]
                    }
                }
            }
        });

        // Single-node launch skips RDMA link warnings.
        assert!(check_rdma_links_for_nodes(&live, &["spark-2".into()]).is_empty());
        // Multi-node ring flags both partial (1/2) and all-down links.
        let warns = check_rdma_links_for_nodes(
            &live,
            &["spark-0".into(), "spark-1".into(), "spark-2".into()],
        );
        assert_eq!(warns.len(), 2, "{warns:?}");
        assert!(warns[0].contains("spark-1") && warns[0].contains("degraded"));
        assert!(
            warns[1].contains("spark-2") && warns[1].contains("all ConnectX-7 RDMA ports are down")
        );
        assert_eq!(
            rdma_degraded_nodes(&live),
            vec!["spark-1".to_owned(), "spark-2".to_owned()]
        );

        // Stale cumulative errors with 0 delta must NOT warn; active physical and congestion
        // deltas produce distinct, accurate diagnostics (xmit_disc is never blamed on cabling).
        let err_live = json!({
            "nodes": {
                "spark-0": {
                    "reachable": true,
                    "host": {
                        "rdma_links": [
                            {
                                "port": "rocep1s0f0:1",
                                "state": "ACTIVE",
                                "active": true,
                                "rate": "200 Gb/sec",
                                "rate_gbps": 200.0,
                                "errors": { "port_rcv_errors": 12, "link_downed": 2 },
                                "errors_delta": { "port_rcv_errors": 0, "link_downed": 0 }
                            }
                        ]
                    }
                },
                "spark-1": {
                    "reachable": true,
                    "host": {
                        "rdma_links": [
                            {
                                "port": "rocep1s0f0:1",
                                "state": "ACTIVE",
                                "active": true,
                                "rate": "200 Gb/sec",
                                "rate_gbps": 200.0,
                                "errors": { "port_rcv_errors": 4, "port_xmit_discards": 500, "roce_adp_retrans": 9 },
                                "errors_delta": { "port_rcv_errors": 4, "port_xmit_discards": 500, "roce_adp_retrans": 9 }
                            }
                        ]
                    }
                },
                "spark-2": {
                    "reachable": true,
                    "host": {
                        "rdma_links": [
                            {
                                "port": "rocep1s0f0:1",
                                "state": "ACTIVE",
                                "active": true,
                                "rate": "200 Gb/sec",
                                "rate_gbps": 200.0,
                                "errors": { "port_xmit_discards": 250 },
                                "errors_delta": { "port_xmit_discards": 250 }
                            }
                        ]
                    }
                }
            }
        });
        let err_warns = check_rdma_links_for_nodes(
            &err_live,
            &["spark-0".into(), "spark-1".into(), "spark-2".into()],
        );
        assert_eq!(err_warns.len(), 3, "{err_warns:?}");
        assert!(err_warns.iter().all(|w| !w.contains("spark-0")));
        assert!(
            err_warns[0].contains("spark-1")
                && err_warns[0].contains("rcv_err=4")
                && err_warns[0].contains("QSFP")
        );
        assert!(
            err_warns[1].contains("spark-1")
                && err_warns[1].contains("xmit_disc=500")
                && err_warns[1].contains("PFC/ECN")
        );
        assert!(
            err_warns[2].contains("spark-2")
                && err_warns[2].contains("xmit_disc=250")
                && !err_warns[2].contains("QSFP")
        );

        // Unreachable & low-memory detectors ignore unreachable nodes for low-RAM alerts.
        let down = detect_unreachable_nodes(&live);
        assert_eq!(down.len(), 1);
        assert_eq!(down[0].0, "spark-2");
        let low = detect_low_memory_nodes(&live, 6 * gib);
        assert_eq!(low.len(), 1);
        assert_eq!(low[0].0, "spark-0");
        assert_eq!(low[0].1, 4 * gib);
    }

    #[test]
    fn persisted_running_operation_reconciles_to_interrupted_on_restart() {
        let dir = std::env::temp_dir().join(format!("chaldea-ctrl-rec-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let ctrl = Control::open(&dir);
        let (op, _rx) = ctrl
            .begin(
                OperationKind::Stop,
                "glm53f",
                vec![],
                OperationPhase::Stopping,
                None,
                "ops",
            )
            .unwrap();
        assert_eq!(op.id, 1);
        assert_eq!(op.state, OperationState::Running);

        // Simulate crash/restart before finish: reopening reconciles running -> failed/interrupted
        // while keeping `was_expected_stop` intact for 30s and preserving the operation ID counter.
        let reloaded = Control::open(&dir);
        let snap = reloaded.snapshot().unwrap();
        assert_eq!(snap.id, 1);
        assert_eq!(snap.state, OperationState::Failed);
        assert_eq!(snap.phase, OperationPhase::Interrupted);
        assert!(snap.error.as_deref().unwrap_or("").contains("restart"));
        assert!(reloaded.was_expected_stop("glm53f"));

        let (op2, _rx2) = reloaded
            .begin(
                OperationKind::Start,
                "dsv4f",
                vec![],
                OperationPhase::Preparing,
                None,
                "ops",
            )
            .unwrap();
        assert_eq!(op2.id, 2);
        reloaded.mark_shutdown_interrupted();
        let snap2 = reloaded.snapshot().unwrap();
        assert_eq!(snap2.state, OperationState::Failed);
        assert_eq!(snap2.phase, OperationPhase::Interrupted);

        // Legacy pre-CR-16 fallback strings ("operation", "unknown", "cancelled", "failed") in
        // last-operation.json are recovered intact with their logs rather than silently discarded.
        std::fs::write(
            dir.join("last-operation.json"),
            r#"{"id":42,"kind":"operation","group":"g","state":"failed","phase":"unknown","started_at":1,"requested_by":"ops","log":["line 1","line 2"]}"#,
        )
        .unwrap();
        let recovered = Control::open(&dir);
        let rec_snap = recovered
            .snapshot()
            .expect("legacy persisted record should be recovered");
        assert_eq!(rec_snap.id, 42);
        assert_eq!(rec_snap.kind, OperationKind::Launch);
        assert_eq!(rec_snap.state, OperationState::Failed);
        assert_eq!(rec_snap.phase, OperationPhase::Interrupted);
        assert_eq!(rec_snap.log, vec!["line 1", "line 2"]);
        let (op43, _rx43) = recovered
            .begin(
                OperationKind::Start,
                "g",
                vec![],
                OperationPhase::Preparing,
                None,
                "ops",
            )
            .unwrap();
        assert_eq!(op43.id, 43);

        // Legacy cluster purge ("kind": "operation", "group": "cluster") and legacy "cancelled"/
        // "failed" phases also recover cleanly without dropping logs.
        std::fs::write(
            dir.join("last-operation.json"),
            r#"{"id":50,"kind":"operation","group":"cluster","state":"cancelled","phase":"cancelled","started_at":1,"requested_by":"ops","log":["purging"]}"#,
        )
        .unwrap();
        let rec_purge = Control::open(&dir).snapshot().unwrap();
        assert_eq!(rec_purge.id, 50);
        assert_eq!(rec_purge.kind, OperationKind::Purge);
        assert_eq!(rec_purge.state, OperationState::Cancelled);
        assert_eq!(rec_purge.phase, OperationPhase::Interrupted);
        assert_eq!(rec_purge.log, vec!["purging"]);

        // Structurally unreadable records still salvage monotonic IDs when present.
        std::fs::write(dir.join("last-operation.json"), r#"{"id":99}"#).unwrap();
        let salvaged = Control::open(&dir);
        assert!(salvaged.snapshot().is_none());
        let (op100, _rx100) = salvaged
            .begin(
                OperationKind::Start,
                "g",
                vec![],
                OperationPhase::Preparing,
                None,
                "ops",
            )
            .unwrap();
        assert_eq!(op100.id, 100);

        // Pin exact `on_start_failure` notification policy across all 13 OperationKind variants.
        for (kind, notifies) in [
            (OperationKind::Start, true),
            (OperationKind::Switch, true),
            (OperationKind::ComfyStart, true),
            (OperationKind::FullStart, true),
            (OperationKind::FullRestart, true),
            (OperationKind::Stop, false),
            (OperationKind::Launch, false),
            (OperationKind::Remove, false),
            (OperationKind::Purge, false),
            (OperationKind::ComfyStop, false),
            (OperationKind::ServiceStart, false),
            (OperationKind::ServiceStop, false),
            (OperationKind::FullStop, false),
        ] {
            assert_eq!(
                kind.triggers_start_failure_notify(),
                notifies,
                "unexpected notify policy for {kind}"
            );
        }

        // Wire-format serialization round-trip pins every closed enum string (CR-16).
        for (kind, expected) in [
            (OperationKind::Start, "\"start\""),
            (OperationKind::Stop, "\"stop\""),
            (OperationKind::Switch, "\"switch\""),
            (OperationKind::Launch, "\"launch\""),
            (OperationKind::Remove, "\"remove\""),
            (OperationKind::Purge, "\"purge\""),
            (OperationKind::ComfyStart, "\"comfy_start\""),
            (OperationKind::ComfyStop, "\"comfy_stop\""),
            (OperationKind::ServiceStart, "\"service_start\""),
            (OperationKind::ServiceStop, "\"service_stop\""),
            (OperationKind::FullStart, "\"full_start\""),
            (OperationKind::FullStop, "\"full_stop\""),
            (OperationKind::FullRestart, "\"full_restart\""),
        ] {
            assert_eq!(serde_json::to_string(&kind).unwrap(), expected);
            assert_eq!(format!("\"{kind}\""), expected);
            assert_eq!(
                serde_json::from_str::<OperationKind>(expected).unwrap(),
                kind
            );
        }
        for (state, expected) in [
            (OperationState::Running, "\"running\""),
            (OperationState::Succeeded, "\"succeeded\""),
            (OperationState::Failed, "\"failed\""),
            (OperationState::Cancelled, "\"cancelled\""),
        ] {
            assert_eq!(serde_json::to_string(&state).unwrap(), expected);
            assert_eq!(format!("\"{state}\""), expected);
            assert_eq!(
                serde_json::from_str::<OperationState>(expected).unwrap(),
                state
            );
        }
        for (phase, expected) in [
            (OperationPhase::Draining, "\"draining\""),
            (OperationPhase::StoppingComfy, "\"stopping_comfy\""),
            (OperationPhase::StoppingService, "\"stopping_service\""),
            (OperationPhase::Stopping, "\"stopping\""),
            (OperationPhase::Preparing, "\"preparing\""),
            (OperationPhase::Starting, "\"starting\""),
            (OperationPhase::Loading, "\"loading\""),
            (OperationPhase::StartingComfy, "\"starting_comfy\""),
            (OperationPhase::StartingService, "\"starting_service\""),
            (OperationPhase::Serving, "\"serving\""),
            (OperationPhase::Ready, "\"ready\""),
            (OperationPhase::Stopped, "\"stopped\""),
            (OperationPhase::Removed, "\"removed\""),
            (OperationPhase::Purged, "\"purged\""),
            (OperationPhase::Interrupted, "\"interrupted\""),
        ] {
            assert_eq!(serde_json::to_string(&phase).unwrap(), expected);
            assert_eq!(format!("\"{phase}\""), expected);
            assert_eq!(
                serde_json::from_str::<OperationPhase>(expected).unwrap(),
                phase
            );
        }

        let _ = std::fs::remove_dir_all(&dir);
    }
}
