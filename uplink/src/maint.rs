//! DGX Spark fleet OS & firmware maintenance (`apt` + `fwupdmgr` + explicit reboot gate).
//!
//! Runs non-rebooting upgrades across all peer Sparks in parallel (`3, 2, 1` order) with
//! independent per-node live SSE log streams, then upgrades the controller node (`0`) last.
//! After upgrades finish, the job pauses in `awaiting_reboot` so the operator can inspect
//! every node's log before explicitly confirming `POST /api/maintenance/reboot` (or
//! `POST /api/maintenance/dismiss` to skip rebooting).

use std::collections::BTreeMap;
use std::process::Stdio;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncRead, BufReader};
use tokio::process::Command;
use tokio::sync::{broadcast, watch};

use crate::api::App;
use crate::ssh::{candidate_targets, load_orbit_addresses};
use crate::sys::hostname_short;

const MAX_NODE_LOG_LINES: usize = 2000;

fn now_millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MaintRole {
    Peer,
    Controller,
}

impl MaintRole {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Peer => "peer",
            Self::Controller => "controller",
        }
    }
}

impl std::fmt::Display for MaintRole {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MaintNodeStatus {
    Pending,
    Upgrading,
    Upgraded,
    Rebooting,
    Rebooted,
    Failed,
    Skipped,
}

impl MaintNodeStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Upgrading => "upgrading",
            Self::Upgraded => "upgraded",
            Self::Rebooting => "rebooting",
            Self::Rebooted => "rebooted",
            Self::Failed => "failed",
            Self::Skipped => "skipped",
        }
    }
}

impl std::fmt::Display for MaintNodeStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MaintState {
    UpgradingPeers,
    UpgradingController,
    AwaitingReboot,
    RebootingPeers,
    RebootingController,
    Succeeded,
    CompletedNoReboot,
    Failed,
    Cancelled,
}

impl MaintState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::UpgradingPeers => "upgrading_peers",
            Self::UpgradingController => "upgrading_controller",
            Self::AwaitingReboot => "awaiting_reboot",
            Self::RebootingPeers => "rebooting_peers",
            Self::RebootingController => "rebooting_controller",
            Self::Succeeded => "succeeded",
            Self::CompletedNoReboot => "completed_no_reboot",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
        }
    }

    pub fn is_active(self) -> bool {
        matches!(
            self,
            Self::UpgradingPeers
                | Self::UpgradingController
                | Self::RebootingPeers
                | Self::RebootingController
        )
    }
}

impl std::fmt::Display for MaintState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct NodeMaintState {
    pub name: String,
    pub role: MaintRole,
    pub order: usize,
    pub status: MaintNodeStatus,
    pub exit_code: Option<i32>,
    pub needs_reboot: bool,
    pub error: Option<String>,
    pub log: Vec<String>,
}

#[derive(Clone, Debug, Serialize)]
pub struct MaintenanceJob {
    pub id: u64,
    pub state: MaintState,
    pub requested_by: String,
    pub started_at: u64,
    pub finished_at: Option<u64>,
    pub any_needs_reboot: bool,
    pub any_failed: bool,
    pub error: Option<String>,
    /// Ordered node list (`[peers..., controller]`) for deterministic UI layout.
    pub order: Vec<String>,
    pub nodes: BTreeMap<String, NodeMaintState>,
}

#[derive(Clone, Debug)]
pub enum MaintEvent {
    Line {
        job: u64,
        node: String,
        line: String,
    },
    State(MaintenanceJob),
}

#[derive(Default)]
struct Inner {
    next_id: u64,
    current: Option<MaintenanceJob>,
    cancel_tx: Option<watch::Sender<Option<String>>>,
}

pub struct Maintenance {
    inner: Mutex<Inner>,
    events: broadcast::Sender<MaintEvent>,
}

impl Default for Maintenance {
    fn default() -> Self {
        Self {
            inner: Mutex::new(Inner::default()),
            events: broadcast::channel(256).0,
        }
    }
}

#[derive(Debug)]
pub enum MaintError {
    BadRequest(String),
    Conflict(String),
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct UpdateRequest {
    /// Optional subset of node names; empty updates all cluster nodes for parity.
    pub nodes: Vec<String>,
    /// Allow updating even while a Flare model or ComfyUI is running.
    pub force: bool,
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct RebootRequest {
    /// Optional subset of nodes to reboot; empty reboots all upgraded nodes (peers first, controller last).
    pub nodes: Vec<String>,
    /// Reboot even if one of the upgrade steps failed or a service is active.
    pub force: bool,
}

impl Maintenance {
    pub fn snapshot(&self) -> Option<MaintenanceJob> {
        self.inner.lock().unwrap().current.clone()
    }

    pub fn subscribe(&self) -> broadcast::Receiver<MaintEvent> {
        self.events.subscribe()
    }

    pub fn subscriber_count(&self) -> usize {
        self.events.receiver_count()
    }

    fn emit_state(&self, job: &MaintenanceJob) {
        let _ = self.events.send(MaintEvent::State(job.clone()));
    }

    fn update_job(&self, id: u64, f: impl FnOnce(&mut MaintenanceJob)) -> Option<MaintenanceJob> {
        let snap = {
            let mut inner = self.inner.lock().unwrap();
            let job = inner.current.as_mut().filter(|j| j.id == id)?;
            f(job);
            job.any_needs_reboot = job.nodes.values().any(|n| n.needs_reboot);
            job.any_failed = job
                .nodes
                .values()
                .any(|n| n.status == MaintNodeStatus::Failed);
            job.clone()
        };
        self.emit_state(&snap);
        Some(snap)
    }

    fn push_line(&self, id: u64, node: &str, line: String) {
        let marker_reboot = line.contains("REBOOT_REQUIRED=1")
            || line
                .to_ascii_lowercase()
                .contains("system restart required");
        {
            let mut inner = self.inner.lock().unwrap();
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
        let _ = self.events.send(MaintEvent::Line {
            job: id,
            node: node.to_owned(),
            line,
        });
    }

    pub fn cancel(&self, key: &str) -> Result<MaintenanceJob, MaintError> {
        let inner = self.inner.lock().unwrap();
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
            let mut inner = self.inner.lock().unwrap();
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
            job.clone()
        };
        self.emit_state(&snap);
        Ok(snap)
    }
}

fn is_valid_maint_node(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 128
        && !s.starts_with('-')
        && !s.contains("..")
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
}

fn is_local_node(node: &str, local_short: &str) -> bool {
    let trimmed = node.trim();
    if trimmed.eq_ignore_ascii_case("localhost") || trimmed == "127.0.0.1" || trimmed == "::1" {
        return true;
    }
    let left = trimmed.split('.').next().unwrap_or(trimmed);
    !left.is_empty() && left.eq_ignore_ascii_case(local_short)
}

/// Partition cluster nodes into `(peers_descending, optional_controller)` so updates follow
/// `3, 2, 1` (parallel peers) then `0` (controller last).
pub fn plan_node_order(all_nodes: &[String], local_short: &str) -> (Vec<String>, Option<String>) {
    let mut peers = Vec::new();
    let mut controller = None;
    for name in all_nodes {
        let trimmed = name.trim();
        if trimmed.is_empty() {
            continue;
        }
        if is_local_node(trimmed, local_short) {
            if controller.is_none() {
                controller = Some(trimmed.to_owned());
            }
        } else if !peers.iter().any(|p: &String| p == trimmed) {
            peers.push(trimmed.to_owned());
        }
    }
    // Reverse lexicographical sort puts spark-3, spark-2, spark-1 in 3, 2, 1 order.
    peers.sort();
    peers.reverse();
    (peers, controller)
}

fn shell_quote(word: &str) -> String {
    if !word.is_empty()
        && word
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"@%_+=:,./-".contains(&b))
    {
        word.to_owned()
    } else {
        format!("'{}'", word.replace('\'', "'\\''"))
    }
}

pub(crate) fn shell_join(words: &[String]) -> String {
    words
        .iter()
        .map(|w| shell_quote(w))
        .collect::<Vec<_>>()
        .join(" ")
}

async fn audit_maint(app: &App, job: &MaintenanceJob, event: &str) {
    let line = json!({
        "at": now_millis(),
        "event": event,
        "maintenance_job": job.id,
        "state": job.state,
        "key": job.requested_by,
        "nodes": job.order,
        "any_needs_reboot": job.any_needs_reboot,
        "any_failed": job.any_failed,
        "error": job.error,
    });
    app.record_audit("maintenance", line).await;
}

fn check_cluster_idle(app: &App, force: bool) -> Result<(), MaintError> {
    if app
        .control
        .snapshot()
        .is_some_and(|op| op.state == crate::control::OperationState::Running)
    {
        return Err(MaintError::Conflict(
            "a cluster control operation is already running".into(),
        ));
    }
    if force {
        return Ok(());
    }
    let serving = app.store.serving_launches();
    if !serving.is_empty() {
        let names: Vec<&str> = serving.iter().map(|(n, _)| n.as_str()).collect();
        return Err(MaintError::Conflict(format!(
            "stop serving model(s) ({}) before running OS/firmware maintenance, or pass force=true",
            names.join(", ")
        )));
    }
    if let Some(comfy) = app.store.comfy()
        && comfy.state != "stopped"
    {
        return Err(MaintError::Conflict(
            "stop ComfyUI before running OS/firmware maintenance, or pass force=true".into(),
        ));
    }
    let active_services: Vec<String> = app
        .services
        .all_statuses()
        .into_iter()
        .filter(|s| s.state != "stopped")
        .map(|s| s.id)
        .collect();
    if !active_services.is_empty() {
        return Err(MaintError::Conflict(format!(
            "stop running service(s) ({}) before running OS/firmware maintenance, or pass force=true",
            active_services.join(", ")
        )));
    }
    let (cur_bench, _) = app.bench.snapshot();
    if cur_bench.is_some_and(|b| b.state == crate::bench::BenchmarkState::Running) {
        return Err(MaintError::Conflict(
            "a benchmark is currently running; wait or cancel it before maintenance, or pass force=true"
                .into(),
        ));
    }
    let (cur_dl, _) = app.catalog.download_snapshot();
    if cur_dl.is_some_and(|d| d.state == crate::catalog::DownloadState::Running) {
        return Err(MaintError::Conflict(
            "a download or core push is currently running; wait or cancel it before maintenance, or pass force=true"
                .into(),
        ));
    }
    Ok(())
}

/// Start Phase 1 (non-rebooting OS & firmware upgrade across peers `3, 2, 1` in parallel, then
/// controller `0`), pausing in `awaiting_reboot` for explicit operator review & confirmation.
pub async fn start_update(
    app: &Arc<App>,
    key: &str,
    req: UpdateRequest,
) -> Result<MaintenanceJob, MaintError> {
    if app.config.maintenance.upgrade_cmd.is_empty() {
        return Err(MaintError::BadRequest(
            "maintenance.upgrade_cmd is empty in uplink.toml".into(),
        ));
    }
    check_cluster_idle(app, req.force)?;

    let local_short = hostname_short();
    let raw_nodes = if !req.nodes.is_empty() {
        let mut validated = Vec::with_capacity(req.nodes.len());
        for raw in &req.nodes {
            let trimmed = raw.trim();
            if !is_valid_maint_node(trimmed) {
                return Err(MaintError::BadRequest(format!("invalid node name '{raw}'")));
            }
            if !crate::api::is_known_cluster_node(app, trimmed) {
                return Err(MaintError::BadRequest(format!(
                    "unknown cluster node '{trimmed}'"
                )));
            }
            if !validated
                .iter()
                .any(|existing: &String| existing.eq_ignore_ascii_case(trimmed))
            {
                validated.push(trimmed.to_owned());
            }
        }
        validated
    } else if !app.config.maintenance.nodes.is_empty() {
        for raw in &app.config.maintenance.nodes {
            if !is_valid_maint_node(raw.trim()) {
                return Err(MaintError::BadRequest(format!(
                    "invalid configured maintenance node '{raw}'"
                )));
            }
        }
        app.config.maintenance.nodes.clone()
    } else {
        let mut discovered = app.store.node_names();
        if !discovered.iter().any(|n| is_local_node(n, &local_short)) {
            discovered.push(local_short.clone());
        }
        discovered
    };
    let (peers, controller) = plan_node_order(&raw_nodes, &local_short);
    if peers.is_empty() && controller.is_none() {
        return Err(MaintError::BadRequest("no cluster nodes to update".into()));
    }

    let mut order = Vec::new();
    let mut nodes = BTreeMap::new();
    for (idx, name) in peers.iter().enumerate() {
        order.push(name.clone());
        nodes.insert(
            name.clone(),
            NodeMaintState {
                name: name.clone(),
                role: MaintRole::Peer,
                order: idx,
                status: MaintNodeStatus::Pending,
                exit_code: None,
                needs_reboot: false,
                error: None,
                log: Vec::new(),
            },
        );
    }
    if let Some(ctrl) = &controller {
        let idx = order.len();
        order.push(ctrl.clone());
        nodes.insert(
            ctrl.clone(),
            NodeMaintState {
                name: ctrl.clone(),
                role: MaintRole::Controller,
                order: idx,
                status: MaintNodeStatus::Pending,
                exit_code: None,
                needs_reboot: false,
                error: None,
                log: Vec::new(),
            },
        );
    }

    let initial_state = if !peers.is_empty() {
        MaintState::UpgradingPeers
    } else {
        MaintState::UpgradingController
    };
    let (cancel_tx, cancel_rx) = watch::channel(None);
    let job = {
        let mut inner = app.maint.inner.lock().unwrap();
        if let Some(cur) = &inner.current {
            if cur.state.is_active() {
                return Err(MaintError::Conflict(format!(
                    "maintenance job {} is already running ({})",
                    cur.id, cur.state
                )));
            }
            if cur.state == MaintState::AwaitingReboot {
                return Err(MaintError::Conflict(format!(
                    "maintenance job {} is awaiting reboot; confirm reboot or dismiss it first",
                    cur.id
                )));
            }
        }
        inner.next_id += 1;
        let id = inner.next_id;
        let job = MaintenanceJob {
            id,
            state: initial_state,
            requested_by: key.to_owned(),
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
        job
    };
    app.maint.emit_state(&job);
    audit_maint(app, &job, "maintenance_update_requested").await;

    let app_bg = app.clone();
    tokio::spawn(run_upgrade_pipeline(
        app_bg, job.id, peers, controller, cancel_rx,
    ));
    Ok(job)
}

/// Phase 2: explicitly confirm reboot after inspecting Phase 1 logs. Reboots peers (`3, 2, 1`)
/// first, then schedules the controller (`0`) reboot last.
pub async fn confirm_reboot(
    app: &Arc<App>,
    key: &str,
    req: RebootRequest,
) -> Result<MaintenanceJob, MaintError> {
    if app.config.maintenance.reboot_cmd.is_empty() {
        return Err(MaintError::BadRequest(
            "maintenance.reboot_cmd is empty in uplink.toml".into(),
        ));
    }
    check_cluster_idle(app, req.force)?;

    let local_short = hostname_short();
    let (cancel_tx, cancel_rx) = watch::channel(None);
    let (job, peers, controller) = {
        let mut inner = app.maint.inner.lock().unwrap();
        let Some(job) = inner.current.as_mut() else {
            return Err(MaintError::Conflict(
                "no maintenance job awaiting reboot; run POST /api/maintenance/update first".into(),
            ));
        };
        if job.state != MaintState::AwaitingReboot {
            return Err(MaintError::Conflict(format!(
                "maintenance job {} is in state {}, not awaiting_reboot",
                job.id, job.state
            )));
        }
        if job.any_failed && !req.force {
            return Err(MaintError::Conflict(
                "one or more nodes failed during upgrade; review logs or pass force=true to reboot anyway"
                    .into(),
            ));
        }

        let selected: Vec<String> = if req.nodes.is_empty() {
            job.order
                .iter()
                .filter(|n| {
                    job.nodes.get(*n).is_some_and(|st| {
                        st.status == MaintNodeStatus::Upgraded
                            || (req.force && st.status == MaintNodeStatus::Failed)
                    })
                })
                .cloned()
                .collect()
        } else {
            let mut validated = Vec::with_capacity(req.nodes.len());
            for raw in &req.nodes {
                let trimmed = raw.trim();
                if !is_valid_maint_node(trimmed) {
                    return Err(MaintError::BadRequest(format!("invalid node name '{raw}'")));
                }
                let Some(st) = job.nodes.get(trimmed) else {
                    return Err(MaintError::BadRequest(format!(
                        "node '{trimmed}' was not part of maintenance job {}",
                        job.id
                    )));
                };
                let eligible = st.status == MaintNodeStatus::Upgraded
                    || (req.force && st.status == MaintNodeStatus::Failed);
                if !eligible {
                    return Err(MaintError::Conflict(format!(
                        "node '{trimmed}' is {} (not eligible for reboot)",
                        st.status
                    )));
                }
                if !validated
                    .iter()
                    .any(|existing: &String| existing == trimmed)
                {
                    validated.push(trimmed.to_owned());
                }
            }
            validated
        };
        if selected.is_empty() {
            return Err(MaintError::BadRequest(
                "no eligible nodes selected for reboot".into(),
            ));
        }

        let (peers, controller) = plan_node_order(&selected, &local_short);
        job.requested_by = key.to_owned();
        job.state = if !peers.is_empty() {
            MaintState::RebootingPeers
        } else {
            MaintState::RebootingController
        };
        let snap = job.clone();
        inner.cancel_tx = Some(cancel_tx);
        (snap, peers, controller)
    };
    app.maint.emit_state(&job);
    audit_maint(app, &job, "maintenance_reboot_confirmed").await;

    let app_bg = app.clone();
    tokio::spawn(run_reboot_pipeline(
        app_bg, job.id, peers, controller, cancel_rx,
    ));
    Ok(job)
}

async fn run_upgrade_pipeline(
    app: Arc<App>,
    id: u64,
    peers: Vec<String>,
    controller: Option<String>,
    cancel_rx: watch::Receiver<Option<String>>,
) {
    let cmd = app.config.maintenance.upgrade_cmd.clone();
    let timeout = Duration::from_secs(app.config.maintenance.timeout_seconds.max(30));

    // 1. Run all peer nodes (`3, 2, 1`) in parallel so Aurora can stream all peer logs side-by-side.
    if !peers.is_empty() {
        let mut handles = Vec::with_capacity(peers.len());
        for node in peers {
            let app2 = app.clone();
            let cmd2 = cmd.clone();
            let cancel2 = cancel_rx.clone();
            handles.push(tokio::spawn(async move {
                run_node_command(
                    &app2,
                    id,
                    &node,
                    false,
                    &cmd2,
                    timeout,
                    MaintNodeStatus::Upgrading,
                    MaintNodeStatus::Upgraded,
                    cancel2,
                )
                .await;
            }));
        }
        for h in handles {
            let _ = h.await;
        }
    }

    let cancelled = cancel_rx.borrow().clone();
    if let Some(by) = cancelled {
        finish_cancelled(&app, id, &by).await;
        return;
    }

    // 2. Run the controller node (`0`) after peers finish.
    if let Some(ctrl) = controller {
        app.maint
            .update_job(id, |j| j.state = MaintState::UpgradingController);
        run_node_command(
            &app,
            id,
            &ctrl,
            true,
            &cmd,
            timeout,
            MaintNodeStatus::Upgrading,
            MaintNodeStatus::Upgraded,
            cancel_rx.clone(),
        )
        .await;
    }

    let cancelled = cancel_rx.borrow().clone();
    if let Some(by) = cancelled {
        finish_cancelled(&app, id, &by).await;
        return;
    }

    // Pause in `awaiting_reboot` so the operator can inspect all logs before confirming reboot.
    if let Some(snap) = app.maint.update_job(id, |j| {
        let any_ok = j
            .nodes
            .values()
            .any(|n| n.status == MaintNodeStatus::Upgraded);
        if any_ok {
            j.state = MaintState::AwaitingReboot;
        } else {
            j.state = MaintState::Failed;
            j.finished_at = Some(now_millis());
            j.error = Some("all node upgrades failed".into());
        }
    }) {
        audit_maint(&app, &snap, "maintenance_update_finished").await;
        if app.config.notify.on_maintenance_ready {
            let (title, priority, tags, body) = if snap.state == MaintState::AwaitingReboot {
                (
                    "Chaldea: Spark updates ready for reboot review".to_owned(),
                    "default",
                    "arrows_counterclockwise",
                    format!(
                        "Upgrades finished across {} node(s) (needs_reboot={}, any_failed={}). Review logs and confirm reboot when ready.",
                        snap.order.len(),
                        snap.any_needs_reboot,
                        snap.any_failed
                    ),
                )
            } else {
                (
                    "Chaldea: Spark maintenance update failed".to_owned(),
                    "high",
                    "rotating_light",
                    snap.error
                        .clone()
                        .unwrap_or_else(|| "all node upgrades failed".into()),
                )
            };
            let _ = crate::notify::send(&app.config.notify, &title, priority, tags, &body).await;
        }
    }
}

async fn run_reboot_pipeline(
    app: Arc<App>,
    id: u64,
    peers: Vec<String>,
    controller: Option<String>,
    cancel_rx: watch::Receiver<Option<String>>,
) {
    let cmd = app.config.maintenance.reboot_cmd.clone();
    let timeout = Duration::from_secs(60);

    // 1. Dispatch reboot to all peers first (`3, 2, 1`).
    if !peers.is_empty() {
        let mut handles = Vec::with_capacity(peers.len());
        for node in peers {
            let app2 = app.clone();
            let cmd2 = cmd.clone();
            let cancel2 = cancel_rx.clone();
            handles.push(tokio::spawn(async move {
                run_node_command(
                    &app2,
                    id,
                    &node,
                    false,
                    &cmd2,
                    timeout,
                    MaintNodeStatus::Rebooting,
                    MaintNodeStatus::Rebooted,
                    cancel2,
                )
                .await;
            }));
        }
        for h in handles {
            let _ = h.await;
        }
    }

    let cancelled = cancel_rx.borrow().clone();
    if let Some(by) = cancelled {
        finish_cancelled(&app, id, &by).await;
        return;
    }

    // 2. Dispatch reboot to controller (`0`) last so Uplink stays alive until peers are rebooting.
    if let Some(ctrl) = controller {
        app.maint
            .update_job(id, |j| j.state = MaintState::RebootingController);
        run_node_command(
            &app,
            id,
            &ctrl,
            true,
            &cmd,
            timeout,
            MaintNodeStatus::Rebooting,
            MaintNodeStatus::Rebooted,
            cancel_rx.clone(),
        )
        .await;
    }

    let cancelled = cancel_rx.borrow().clone();
    if let Some(by) = cancelled {
        finish_cancelled(&app, id, &by).await;
        return;
    }

    if let Some(snap) = app.maint.update_job(id, |j| {
        j.finished_at = Some(now_millis());
        j.state = if j.any_failed {
            MaintState::Failed
        } else {
            MaintState::Succeeded
        };
    }) {
        audit_maint(&app, &snap, "maintenance_reboot_dispatched").await;
    }
}

async fn finish_cancelled(app: &App, id: u64, by: &str) {
    if let Some(snap) = app.maint.update_job(id, |j| {
        j.state = MaintState::Cancelled;
        j.finished_at = Some(now_millis());
        j.error = Some(format!("cancelled by {by}"));
    }) {
        audit_maint(app, &snap, "maintenance_cancelled").await;
    }
}

async fn forward_stream(app: Arc<App>, id: u64, node: String, stream: impl AsyncRead + Unpin) {
    let mut reader = BufReader::new(stream);
    let mut buf = Vec::with_capacity(512);
    loop {
        buf.clear();
        match reader.read_until(b'\n', &mut buf).await {
            Ok(0) | Err(_) => break,
            Ok(_) => {
                if buf.len() > 64 * 1024 {
                    buf.truncate(64 * 1024);
                }
                while matches!(buf.last(), Some(b'\n' | b'\r')) {
                    buf.pop();
                }
                let line = String::from_utf8_lossy(&buf).into_owned();
                app.maint.push_line(id, &node, line);
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_node_command(
    app: &Arc<App>,
    id: u64,
    node: &str,
    local: bool,
    words: &[String],
    timeout: Duration,
    running_status: MaintNodeStatus,
    done_status: MaintNodeStatus,
    mut cancel_rx: watch::Receiver<Option<String>>,
) {
    app.maint.update_job(id, |j| {
        if let Some(ns) = j.nodes.get_mut(node) {
            ns.status = running_status;
            ns.error = None;
        }
    });

    let attempts: Vec<(Command, Option<String>)> = if local {
        let mut c = Command::new(&words[0]);
        c.args(&words[1..]);
        vec![(c, None)]
    } else {
        let orbit_addrs = load_orbit_addresses(
            app.config
                .ssh
                .orbit_config
                .as_deref()
                .or(app.config.orbit_config.as_deref()),
        );
        let candidates = candidate_targets(node, &app.config.ssh, &orbit_addrs);
        if candidates.is_empty() {
            app.maint.update_job(id, |j| {
                if let Some(ns) = j.nodes.get_mut(node) {
                    ns.status = MaintNodeStatus::Failed;
                    ns.error = Some(format!("cannot resolve SSH target for {node}"));
                }
            });
            return;
        }
        let remote = shell_join(words);
        candidates
            .into_iter()
            .map(|target| {
                let mut c = Command::new("ssh");
                c.args([
                    "-n",
                    "-o",
                    "BatchMode=yes",
                    "-o",
                    "ConnectTimeout=5",
                    "-o",
                    "ServerAliveInterval=5",
                    "-o",
                    "ServerAliveCountMax=2",
                    "-o",
                    "StrictHostKeyChecking=accept-new",
                    "-o",
                    "LogLevel=ERROR",
                    "--",
                    &target,
                    &remote,
                ]);
                let banner = format!("[chaldea] ssh -- {target} {remote}");
                (c, Some(banner))
            })
            .collect()
    };

    let mut final_outcome: Result<std::process::ExitStatus, String> =
        Err("no command attempts".into());
    for (idx, (mut command, banner)) in attempts.into_iter().enumerate() {
        if let Some(line) = banner {
            app.maint.push_line(id, node, line);
        }
        command
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);

        let mut child = match command.spawn() {
            Ok(c) => c,
            Err(e) => {
                final_outcome = Err(format!("cannot start command: {e}"));
                break;
            }
        };

        let out_task = tokio::spawn(forward_stream(
            app.clone(),
            id,
            node.to_owned(),
            child.stdout.take().expect("piped stdout"),
        ));
        let err_task = tokio::spawn(forward_stream(
            app.clone(),
            id,
            node.to_owned(),
            child.stderr.take().expect("piped stderr"),
        ));

        let sleep = tokio::time::sleep(timeout);
        tokio::pin!(sleep);
        let outcome = tokio::select! {
            res = child.wait() => res.map_err(|e| format!("wait failed: {e}")),
            _ = &mut sleep => {
                let _ = child.start_kill();
                let _ = child.wait().await;
                Err(format!("timed out after {} s", timeout.as_secs()))
            }
            _ = async { let _ = cancel_rx.wait_for(|v| v.is_some()).await; } => {
                let _ = child.start_kill();
                let _ = child.wait().await;
                Err("cancelled".to_owned())
            }
        };

        if outcome.is_ok() {
            // Drain final stdout/stderr lines (e.g. `[spark-update] REBOOT_REQUIRED=1`) cleanly.
            let _ = tokio::time::timeout(Duration::from_secs(2), async {
                let _ = out_task.await;
                let _ = err_task.await;
            })
            .await;
        } else {
            out_task.abort();
            err_task.abort();
        }

        let ssh_unreachable = !local
            && outcome
                .as_ref()
                .ok()
                .is_some_and(|st| st.code() == Some(255));
        final_outcome = outcome;
        if !ssh_unreachable {
            break;
        }
        if idx == 0 {
            app.maint.push_line(
                id,
                node,
                format!("[chaldea] SSH failed on primary target for {node}; trying fallback"),
            );
        }
    }

    app.maint.update_job(id, |j| {
        if let Some(ns) = j.nodes.get_mut(node) {
            match final_outcome {
                Ok(st) if st.success() => {
                    ns.status = done_status;
                    ns.exit_code = st.code();
                }
                Ok(st) => {
                    ns.status = MaintNodeStatus::Failed;
                    ns.exit_code = st.code();
                    ns.error = Some(format!("exited with {st}"));
                }
                Err(err) => {
                    ns.status = MaintNodeStatus::Failed;
                    ns.error = Some(err);
                }
            }
        }
    });
}

pub fn event_to_json(ev: &MaintEvent) -> (&'static str, Value) {
    match ev {
        MaintEvent::Line { job, node, line } => {
            ("line", json!({ "job": job, "node": node, "line": line }))
        }
        MaintEvent::State(job) => ("state", json!(job)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn plans_peers_in_descending_order_and_controller_last() {
        let nodes = vec![
            "spark-0".into(),
            "spark-1".into(),
            "spark-2".into(),
            "spark-3".into(),
        ];
        let (peers, ctrl) = plan_node_order(&nodes, "spark-0");
        assert_eq!(peers, vec!["spark-3", "spark-2", "spark-1"]);
        assert_eq!(ctrl.as_deref(), Some("spark-0"));
    }

    #[test]
    fn shell_quoting_preserves_safe_and_special_args() {
        assert_eq!(
            shell_join(&[
                "sudo".into(),
                "-n".into(),
                "/usr/local/bin/chaldea-spark-update".into(),
                "upgrade".into()
            ]),
            "sudo -n /usr/local/bin/chaldea-spark-update upgrade"
        );
        assert_eq!(shell_quote("a b'c"), "'a b'\\''c'");
    }

    #[test]
    fn maint_enums_match_wire_format() {
        for (role, expected) in [
            (MaintRole::Peer, "\"peer\""),
            (MaintRole::Controller, "\"controller\""),
        ] {
            assert_eq!(serde_json::to_string(&role).unwrap(), expected);
            assert_eq!(serde_json::from_str::<MaintRole>(expected).unwrap(), role);
        }
        for (status, expected) in [
            (MaintNodeStatus::Pending, "\"pending\""),
            (MaintNodeStatus::Upgrading, "\"upgrading\""),
            (MaintNodeStatus::Upgraded, "\"upgraded\""),
            (MaintNodeStatus::Rebooting, "\"rebooting\""),
            (MaintNodeStatus::Rebooted, "\"rebooted\""),
            (MaintNodeStatus::Failed, "\"failed\""),
            (MaintNodeStatus::Skipped, "\"skipped\""),
        ] {
            assert_eq!(serde_json::to_string(&status).unwrap(), expected);
            assert_eq!(
                serde_json::from_str::<MaintNodeStatus>(expected).unwrap(),
                status
            );
        }
        for (state, expected) in [
            (MaintState::UpgradingPeers, "\"upgrading_peers\""),
            (MaintState::UpgradingController, "\"upgrading_controller\""),
            (MaintState::AwaitingReboot, "\"awaiting_reboot\""),
            (MaintState::RebootingPeers, "\"rebooting_peers\""),
            (MaintState::RebootingController, "\"rebooting_controller\""),
            (MaintState::Succeeded, "\"succeeded\""),
            (MaintState::CompletedNoReboot, "\"completed_no_reboot\""),
            (MaintState::Failed, "\"failed\""),
            (MaintState::Cancelled, "\"cancelled\""),
        ] {
            assert_eq!(serde_json::to_string(&state).unwrap(), expected);
            assert_eq!(serde_json::from_str::<MaintState>(expected).unwrap(), state);
        }
    }
}
