use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Mutex;

use tokio::sync::{broadcast, watch};

use crate::api::FleetLeaseGuard;
use crate::config::salvage_json_u64_field;
use crate::util::{JobShell, now_millis};

use super::MAX_NODE_LOG_LINES;
use super::types::{
    MaintError, MaintEvent, MaintJobKind, MaintNodeStatus, MaintRole, MaintState, MaintenanceJob,
    NodeMaintState,
};

#[derive(Default)]
struct Inner {
    next_id: u64,
    current: Option<MaintenanceJob>,
    cancel_tx: Option<watch::Sender<Option<String>>>,
    lease: Option<FleetLeaseGuard>,
    pending_verify: Option<u64>,
}

pub struct Maintenance {
    inner: Mutex<Inner>,
    shell: JobShell<MaintEvent>,
}

impl Default for Maintenance {
    fn default() -> Self {
        Self {
            inner: Mutex::new(Inner::default()),
            shell: JobShell::new(None, 256),
        }
    }
}

impl Maintenance {
    /// Load any persisted maintenance job from `state_directory/maintenance.json` and reconcile
    /// active states across an Uplink restart:
    /// - `rebooting_controller` / `verifying_reboot` transition into `verifying_reboot` so
    ///   `resume_pending_verification` polls every rebooted Spark for a fresh boot ID.
    /// - `shutting_down_controller` reconciles cleanly to `succeeded` on next boot.
    /// - `awaiting_reboot` is preserved intact so the operator can still inspect logs and confirm
    ///   reboot, shutdown, or dismiss.
    /// - Any other in-progress state (`upgrading_*`, `rebooting_peers`, `shutting_down_peers`)
    ///   reconciles to `failed` ("interrupted by Uplink restart before completion").
    pub fn open(state_directory: &Path) -> Self {
        let persist_path = state_directory.join("maintenance.json");
        let shell = JobShell::new(Some(persist_path.clone()), 256);
        let mut inner = Inner::default();

        if let Ok(text) = std::fs::read_to_string(&persist_path) {
            match serde_json::from_str::<MaintenanceJob>(&text) {
                Ok(mut job) => {
                    inner.next_id = job.id;
                    let mut changed = false;
                    match job.state {
                        MaintState::RebootingController | MaintState::VerifyingReboot => {
                            job.state = MaintState::VerifyingReboot;
                            job.finished_at = None;
                            job.error = None;
                            for ns in job.nodes.values_mut() {
                                if matches!(
                                    ns.status,
                                    MaintNodeStatus::Rebooting | MaintNodeStatus::Rebooted
                                ) || (ns.role == MaintRole::Controller
                                    && ns.status == MaintNodeStatus::Pending)
                                {
                                    ns.status = MaintNodeStatus::Verifying;
                                }
                                if ns.status == MaintNodeStatus::Verifying
                                    && ns.pre_boot_id.is_none()
                                {
                                    ns.error = Some(
                                        "no pre-reboot boot_id baseline; waiting for fresh uptime"
                                            .to_owned(),
                                    );
                                }
                            }
                            inner.pending_verify = Some(job.id);
                            changed = true;
                        }
                        MaintState::ShuttingDownController => {
                            job.state = MaintState::Succeeded;
                            job.finished_at = Some(now_millis());
                            for ns in job.nodes.values_mut() {
                                if ns.status == MaintNodeStatus::ShuttingDown {
                                    ns.status = MaintNodeStatus::Shutdown;
                                    if ns.log.len() >= MAX_NODE_LOG_LINES {
                                        ns.log.remove(0);
                                    }
                                    ns.log.push(
                                        "[chaldea] controller shutdown completed; Uplink restarted on next boot"
                                            .to_owned(),
                                    );
                                }
                            }
                            changed = true;
                        }
                        MaintState::AwaitingReboot => {}
                        state if state.is_active() => {
                            job.state = MaintState::Failed;
                            job.finished_at = Some(now_millis());
                            job.any_failed = true;
                            job.error =
                                Some("interrupted by Uplink restart before completion".to_owned());
                            for ns in job.nodes.values_mut() {
                                if ns.status.is_in_progress() {
                                    ns.status = MaintNodeStatus::Failed;
                                    ns.error = Some("interrupted by Uplink restart".to_owned());
                                    if ns.log.len() >= MAX_NODE_LOG_LINES {
                                        ns.log.remove(0);
                                    }
                                    ns.log.push(
                                        "[chaldea] interrupted: Uplink restarted before completion"
                                            .to_owned(),
                                    );
                                }
                            }
                            changed = true;
                        }
                        _ => {}
                    }
                    if changed {
                        shell.persist("maintenance.json", || Some(job.clone()));
                    }
                    inner.current = Some(job);
                }
                Err(err) => {
                    tracing::warn!(
                        path = %persist_path.display(),
                        error = %err,
                        "could not parse persisted maintenance.json"
                    );
                    if let Some(id) = salvage_json_u64_field(&text, "id") {
                        inner.next_id = inner.next_id.max(id);
                    }
                }
            }
        }

        Self {
            inner: Mutex::new(inner),
            shell,
        }
    }

    pub(super) fn persist_latest(&self) {
        self.shell.persist("maintenance.json", || {
            self.inner
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .current
                .clone()
        });
    }

    /// Persist or reconcile any active maintenance job right before Uplink shuts down gracefully.
    /// `rebooting_controller`, `verifying_reboot`, `shutting_down_controller`, and
    /// `awaiting_reboot` are preserved intact so the post-reboot/post-shutdown lifecycle completes
    /// automatically on the next boot.
    pub fn mark_shutdown_interrupted(&self) {
        let snap = {
            let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            let Some(job) = inner.current.as_mut() else {
                return;
            };
            match job.state {
                MaintState::RebootingController
                | MaintState::VerifyingReboot
                | MaintState::ShuttingDownController
                | MaintState::AwaitingReboot => Some(job.clone()),
                state if state.is_active() => {
                    job.state = MaintState::Failed;
                    job.finished_at = Some(now_millis());
                    job.any_failed = true;
                    job.error = Some("interrupted by Uplink shutdown".to_owned());
                    for ns in job.nodes.values_mut() {
                        if ns.status.is_in_progress() {
                            ns.status = MaintNodeStatus::Failed;
                            ns.error = Some("interrupted by Uplink shutdown".to_owned());
                        }
                    }
                    let snap = job.clone();
                    inner.lease = None;
                    inner.cancel_tx = None;
                    Some(snap)
                }
                _ => None,
            }
        };
        if snap.is_some() {
            self.persist_latest();
        }
    }

    pub fn snapshot(&self) -> Option<MaintenanceJob> {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .current
            .clone()
    }

    pub fn is_active(&self) -> bool {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .current
            .as_ref()
            .is_some_and(|j| j.state.is_active())
    }

    pub fn subscribe(&self) -> broadcast::Receiver<MaintEvent> {
        self.shell.subscribe()
    }

    pub fn subscriber_count(&self) -> usize {
        self.shell.subscriber_count()
    }

    pub(super) fn emit_state(&self, job: &MaintenanceJob) {
        self.shell.emit(MaintEvent::State(job.clone()));
    }

    pub(super) fn update_job(
        &self,
        id: u64,
        f: impl FnOnce(&mut MaintenanceJob),
    ) -> Option<MaintenanceJob> {
        let snap = {
            let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            let job = inner.current.as_mut().filter(|j| j.id == id)?;
            f(job);
            job.any_needs_reboot = job.nodes.values().any(|n| n.needs_reboot);
            job.any_failed = job
                .nodes
                .values()
                .any(|n| n.status == MaintNodeStatus::Failed);
            let snap = job.clone();
            if !snap.state.is_active() {
                inner.lease = None;
            }
            snap
        };
        self.persist_latest();
        self.emit_state(&snap);
        Some(snap)
    }

    pub(super) fn push_line(&self, id: u64, node: &str, line: String) {
        let marker_reboot = line.contains("REBOOT_REQUIRED=1")
            || line
                .to_ascii_lowercase()
                .contains("system restart required");
        {
            let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(job) = inner.current.as_mut().filter(|j| j.id == id)
                && let Some(ns) = job.nodes.get_mut(node)
            {
                if marker_reboot {
                    ns.needs_reboot = true;
                    job.any_needs_reboot = true;
                }
                if ns.log.len() >= MAX_NODE_LOG_LINES {
                    ns.log.remove(0);
                }
                ns.log.push(line.clone());
            }
        }
        self.shell.emit(MaintEvent::Line {
            job: id,
            node: node.to_owned(),
            line,
        });
    }

    pub fn cancel(&self, key: &str) -> Result<MaintenanceJob, MaintError> {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let Some(job) = inner.current.as_ref().filter(|j| j.state.is_active()) else {
            return Err(MaintError::Conflict(
                "no maintenance operation is currently running".into(),
            ));
        };
        let snap = job.clone();
        if let Some(tx) = &inner.cancel_tx {
            let _ = tx.send(Some(key.to_owned()));
        }
        Ok(snap)
    }

    pub fn dismiss(&self) -> Result<MaintenanceJob, MaintError> {
        let snap = {
            let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            let Some(job) = inner.current.as_mut() else {
                return Err(MaintError::Conflict(
                    "no maintenance job awaiting reboot".into(),
                ));
            };
            if job.state != MaintState::AwaitingReboot {
                return Err(MaintError::Conflict(format!(
                    "maintenance job is {}, not awaiting_reboot",
                    job.state
                )));
            }
            job.state = MaintState::CompletedNoReboot;
            job.finished_at = Some(now_millis());
            let snap = job.clone();
            inner.lease = None;
            inner.cancel_tx = None;
            snap
        };
        self.persist_latest();
        self.emit_state(&snap);
        Ok(snap)
    }

    /// Clear a finished (non-active, non-awaiting-reboot) maintenance job and remove `maintenance.json`.
    pub fn clear(&self) -> Result<bool, MaintError> {
        let cleared = {
            let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(cur) = &inner.current {
                if cur.state.is_active() {
                    return Err(MaintError::Conflict(format!(
                        "maintenance job {} is currently running ({})",
                        cur.id, cur.state
                    )));
                }
                if cur.state == MaintState::AwaitingReboot {
                    return Err(MaintError::Conflict(
                        "maintenance job is awaiting reboot; confirm reboot or dismiss first"
                            .into(),
                    ));
                }
            }
            inner.current.take().is_some()
        };
        if cleared {
            self.shell.remove_persisted();
            self.shell.emit(MaintEvent::Cleared);
        }
        Ok(cleared)
    }

    pub(super) fn take_pending_verify(&self) -> Option<u64> {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .pending_verify
            .take()
    }

    pub(super) fn attach_verify_session(
        &self,
        cancel_tx: watch::Sender<Option<String>>,
        lease: Option<FleetLeaseGuard>,
    ) {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner.cancel_tx = Some(cancel_tx);
        if inner.lease.is_none() {
            inner.lease = lease;
        }
    }

    pub(super) fn mark_lease_preemptible(&self) {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(lease) = inner.lease.as_ref() {
            lease.set_preemptible_by_ups(true);
        }
    }

    pub(super) fn begin_upgrade_job(
        &self,
        initial_state: MaintState,
        requested_by: &str,
        order: Vec<String>,
        nodes: BTreeMap<String, NodeMaintState>,
        cancel_tx: watch::Sender<Option<String>>,
        lease: FleetLeaseGuard,
    ) -> Result<MaintenanceJob, MaintError> {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(cur) = &inner.current {
            if cur.state.is_active() {
                return Err(MaintError::Conflict(format!(
                    "maintenance job {} is already running ({})",
                    cur.id, cur.state
                )));
            }
            if cur.state == MaintState::AwaitingReboot {
                return Err(MaintError::Conflict(format!(
                    "maintenance job {} is awaiting reboot; confirm reboot, shutdown, or dismiss it first",
                    cur.id
                )));
            }
        }
        inner.next_id += 1;
        let id = inner.next_id;
        let job = MaintenanceJob {
            id,
            kind: MaintJobKind::Upgrade,
            state: initial_state,
            requested_by: requested_by.to_owned(),
            started_at: now_millis(),
            finished_at: None,
            any_needs_reboot: false,
            any_failed: false,
            error: None,
            order,
            nodes,
        };
        inner.current = Some(job.clone());
        inner.cancel_tx = Some(cancel_tx);
        inner.lease = Some(lease);
        Ok(job)
    }

    pub(super) fn begin_power_job<R>(
        &self,
        ups_emergency: bool,
        cancel_tx: watch::Sender<Option<String>>,
        lease: FleetLeaseGuard,
        on_awaiting: impl FnOnce(&mut MaintenanceJob) -> Result<R, MaintError>,
        on_standalone: impl FnOnce(u64) -> Result<(MaintenanceJob, R), MaintError>,
    ) -> Result<(MaintenanceJob, Option<MaintenanceJob>, R), MaintError> {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        // Deliberate safety trade-off: even `ups_emergency` never kills an active
        // `apt`/`fwupdmgr` OS or firmware upgrade mid-write, because interrupting a firmware
        // flash or package transaction can brick a Spark. During a UPS outage, GPU workloads
        // still unload immediately (minimizing battery draw) and `ups.rs` retries shutdown
        // every 15 s until the active maintenance job reaches `awaiting_reboot` or finishes.
        let mut cancelled_verify: Option<MaintenanceJob> = None;
        if let Some(cur) = inner.current.as_mut()
            && cur.state.is_active()
        {
            // Post-reboot readiness verification only polls SSH/boot_id (no firmware or package
            // writes in flight), so an emergency UPS shutdown can cancel it synchronously and
            // record its terminal Cancelled state before replacing `inner.current`.
            if ups_emergency && cur.state == MaintState::VerifyingReboot {
                cur.state = MaintState::Cancelled;
                cur.finished_at = Some(now_millis());
                cur.error = Some("preempted by ups-monitor emergency shutdown".to_owned());
                cancelled_verify = Some(cur.clone());
                if let Some(tx) = inner.cancel_tx.take() {
                    let _ = tx.send(Some("ups-monitor".to_owned()));
                }
                inner.lease = None;
            } else {
                return Err(MaintError::Conflict(format!(
                    "maintenance job {} is already running ({})",
                    cur.id, cur.state
                )));
            }
        }

        if let Some(job) = inner
            .current
            .as_mut()
            .filter(|j| j.state == MaintState::AwaitingReboot)
        {
            let extra = on_awaiting(job)?;
            let snap = job.clone();
            inner.cancel_tx = Some(cancel_tx);
            inner.lease = Some(lease);
            Ok((snap, cancelled_verify, extra))
        } else {
            let next_id = inner.next_id + 1;
            let (job, extra) = on_standalone(next_id)?;
            inner.next_id = job.id;
            inner.current = Some(job.clone());
            inner.cancel_tx = Some(cancel_tx);
            inner.lease = Some(lease);
            Ok((job, cancelled_verify, extra))
        }
    }
}
