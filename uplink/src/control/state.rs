use super::*;

#[derive(Default)]
struct ControlState {
    current: Option<Operation>,
    cancel: Option<(u64, watch::Sender<Option<String>>)>,
    lease: Option<crate::api::FleetLeaseGuard>,
}

fn append_log_line(operation: &mut Operation, line: String) -> u64 {
    if operation.log.len() == LOG_LINES {
        operation.log.remove(0);
    }
    operation.log.push(line);
    operation.log_seq = operation.log_seq.saturating_add(1);
    operation.log_seq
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
    #[serde(default)]
    log_seq: u64,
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
                        OperationKind::Sleep => OperationPhase::Sleeping,
                        OperationKind::Wake => OperationPhase::Serving,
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
        let log_seq = self.log_seq.max(self.log.len() as u64);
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
            log_seq,
        }
    }
}

/// The operation in progress, or the last one.
pub struct Control {
    state: Mutex<ControlState>,
    next: AtomicU64,
    shell: crate::util::JobShell<OperationEvent>,
}

impl Default for Control {
    fn default() -> Self {
        Self {
            state: Mutex::default(),
            next: AtomicU64::new(0),
            shell: crate::util::JobShell::new(None, 256),
        }
    }
}

impl Control {
    /// Load any persisted last operation from `state_directory/last-operation.json`.
    /// If Uplink restarted while an operation was `"running"`, reconcile it to `"failed"` /
    /// `"interrupted"` so its log and outcome are never silently lost.
    /// Legacy fallback strings written by pre-CR-16 Uplink (`kind: "operation"`, `phase: "unknown"`,
    /// `"cancelled"`, `"failed"`) are recovered with a warning rather than discarded; if the file
    /// is structurally unreadable, a warning is logged and any top-level `id` is still salvaged to
    /// preserve operation ID monotonicity.
    pub fn open(state_directory: &std::path::Path) -> Self {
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
                        append_log_line(
                            &mut op,
                            "operation interrupted: Uplink restarted before completion".to_owned(),
                        );
                        if let Err(err) = crate::config::write_atomic_json_0600(&persist_path, &op)
                        {
                            tracing::warn!(
                                path = %persist_path.display(),
                                error = %err,
                                "failed to persist reconciled last-operation.json"
                            );
                        }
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
            shell: crate::util::JobShell::new(Some(persist_path), 256),
        }
    }

    fn persist_latest(&self) {
        self.shell.persist("last-operation.json", || {
            self.state
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .current
                .clone()
        });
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
                    append_log_line(op, "operation interrupted: Uplink shutting down".to_owned());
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
            self.persist_latest();
            self.shell.emit(OperationEvent::State(Box::new(op)));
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
        self.shell.subscribe()
    }

    pub fn subscriber_count(&self) -> usize {
        self.shell.subscriber_count()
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
}

/// Explicit active-Ignition guard policy for `Control::begin_with_lease`.
#[derive(Clone, Copy, Debug)]
pub(super) enum IgnitionGuard<'a> {
    /// Operation does not conflict with an active Ignition build (e.g. stops).
    None,
    /// Refuse if any Spark in the cluster is currently running an Ignition build.
    AnyNode,
    /// Refuse if an active Ignition build is running on any of the given nodes.
    Nodes(&'a [String]),
}

impl<'a> IgnitionGuard<'a> {
    pub(super) fn for_nodes(nodes: &'a [String]) -> Self {
        if nodes.is_empty() {
            Self::AnyNode
        } else {
            Self::Nodes(nodes)
        }
    }

    fn conflicts_with(self, ign_node: &str) -> bool {
        match self {
            Self::None => false,
            Self::AnyNode => true,
            Self::Nodes(nodes) => nodes
                .iter()
                .any(|n| crate::sys::same_spark_node(n, ign_node)),
        }
    }
}

pub(super) struct BeginLease<'a> {
    pub(super) kind: OperationKind,
    pub(super) group: &'a str,
    pub(super) stops: Vec<String>,
    pub(super) initial_phase: OperationPhase,
    pub(super) warning: Option<String>,
    pub(super) key: &'a str,
    pub(super) preempt_lease: bool,
    pub(super) ignition_guard: IgnitionGuard<'a>,
}

impl Control {
    pub(super) fn begin_with_lease(
        &self,
        app: &App,
        req: BeginLease<'_>,
    ) -> Result<(Operation, CancelRx, Option<crate::api::FleetLeaseHolder>), Refusal> {
        let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(running) = state
            .current
            .as_ref()
            .filter(|op| op.state == OperationState::Running)
        {
            return Err(Refusal::Busy(Box::new(running.clone())));
        }
        let (lease, preempted) = if req.preempt_lease {
            if app.ups.is_shutdown_executing() {
                return Err(Refusal::FleetBusy {
                    owner: "maintenance".into(),
                    reason: "UPS emergency shutdown in progress".into(),
                });
            }
            let (guard, prev) = app
                .fleet_lease
                .preempt_unless_owner(
                    "maintenance",
                    "control",
                    format!("{} {} (UPS)", req.kind, req.group),
                )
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
                .try_acquire("control", format!("{} {}", req.kind, req.group))
                .map_err(|h| Refusal::FleetBusy {
                    owner: h.owner.to_owned(),
                    reason: h.reason,
                })?;
            (guard, None)
        };
        // Check active Ignition node strictly AFTER acquiring FleetLease (acyclic lock order:
        // `control.state -> ignition.slot.inner -> {fleet_lease, ups}`; closes TOCTOU against
        // `start_ignition_build`, which holds a transient `FleetLease` gate across `app.ls()`
        // and `ignition.slot.begin`).
        if !matches!(req.ignition_guard, IgnitionGuard::None)
            && let Some(ign_node) = app
                .catalog
                .ignition
                .active_nodes()
                .into_iter()
                .find(|n| req.ignition_guard.conflicts_with(n))
        {
            return Err(Refusal::State(format!(
                "node '{ign_node}' is currently running an Ignition core build; wait for it to finish or cancel it first"
            )));
        }
        let (operation, rx) = self.insert_and_publish(
            state,
            req.kind,
            req.group,
            req.stops,
            req.initial_phase,
            req.warning,
            req.key,
            Some(lease),
        );
        Ok((operation, rx, preempted))
    }
}

impl Control {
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
        let log_seq = log.len() as u64;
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
            log_seq,
        };
        let (tx, rx) = watch::channel(None);
        state.current = Some(operation.clone());
        state.cancel = Some((id, tx));
        state.lease = lease;
        drop(state);
        self.persist_latest();
        self.shell
            .emit(OperationEvent::State(Box::new(operation.clone())));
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

    /// Record a new operation while taking ownership of an already-acquired `FleetLeaseGuard`
    /// (e.g. `fleet_down` holds the lease across its probes before committing to stop).
    #[allow(clippy::too_many_arguments)]
    pub(super) fn begin_with_held_lease(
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
    pub(super) fn begin(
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
            let seq = append_log_line(op, line.clone());
            cancel_line = Some((line, seq));
            if let Some((_, tx)) = cancel.as_ref().filter(|(cid, _)| *cid == id) {
                let _ = tx.send(Some(key.to_owned()));
            }
        }
        let snap = op.clone();
        drop(state);
        if let Some((line, seq)) = cancel_line {
            self.shell.emit(OperationEvent::Line { id, line, seq });
        }
        self.shell
            .emit(OperationEvent::State(Box::new(snap.clone())));
        Ok(snap)
    }

    pub(super) fn clear_cancel(&self, id: u64) {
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

    pub(super) fn update(&self, id: u64, change: impl FnOnce(&mut Operation)) {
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
                self.persist_latest();
            }
            self.shell.emit(OperationEvent::State(Box::new(op)));
        }
    }

    pub(super) fn log(&self, id: u64, line: String) {
        let seq = {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            state
                .current
                .as_mut()
                .filter(|op| op.id == id)
                .map(|operation| append_log_line(operation, line.clone()))
        };
        if let Some(seq) = seq {
            self.shell.emit(OperationEvent::Line { id, line, seq });
        }
    }

    pub(super) fn phase(&self, id: u64, phase: OperationPhase) {
        self.update(id, |operation| operation.phase = phase);
    }
}
