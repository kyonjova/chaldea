use super::*;

fn is_valid_maint_node(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 128
        && !s.starts_with('-')
        && !s.contains("..")
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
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
        if crate::sys::is_local_node_with_host(trimmed, local_short) {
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

use crate::util::shell_join;

async fn audit_maint(app: &App, job: &MaintenanceJob, event: &str) {
    let line = json!({
        "at": now_millis(),
        "event": event,
        "maintenance_job": job.id,
        "kind": job.kind.as_str(),
        "state": job.state,
        "key": job.requested_by,
        "nodes": job.order,
        "any_needs_reboot": job.any_needs_reboot,
        "any_failed": job.any_failed,
        "error": job.error,
    });
    app.record_audit("maintenance", line).await;
}

pub(crate) fn check_cluster_idle(app: &App, force: bool, action: &str) -> Result<(), MaintError> {
    if app
        .control
        .snapshot()
        .is_some_and(|op| op.state == crate::control::OperationState::Running)
    {
        return Err(MaintError::Conflict(
            "a cluster control operation is already running".into(),
        ));
    }
    if app.flare_update.is_active() {
        return Err(MaintError::Conflict(
            "a fleet HyperFlare update job is already active".into(),
        ));
    }
    if force {
        return Ok(());
    }
    let snap = crate::workload::snapshot_cached(app);
    if !snap.groups.is_empty() {
        let names: Vec<&str> = snap.groups.iter().map(|g| g.name.as_str()).collect();
        return Err(MaintError::Conflict(format!(
            "stop running model(s) ({}) before {action}, or pass force=true",
            names.join(", ")
        )));
    }
    if snap.comfy_running {
        return Err(MaintError::Conflict(format!(
            "stop ComfyUI before {action}, or pass force=true"
        )));
    }
    if !snap.stoppable_services.is_empty() {
        let names: Vec<&str> = snap
            .stoppable_services
            .iter()
            .map(|s| s.config.id.as_str())
            .collect();
        return Err(MaintError::Conflict(format!(
            "stop running service(s) ({}) before {action}, or pass force=true",
            names.join(", ")
        )));
    }
    if snap.openai_inflight_requests > 0 || snap.openai_swap_in_flight {
        return Err(MaintError::Conflict(format!(
            "wait for active OpenAI router requests/hotswaps to finish before {action}, or pass force=true"
        )));
    }
    if snap.benchmark_running {
        return Err(MaintError::Conflict(format!(
            "a benchmark is currently running; wait or cancel it before {action}, or pass force=true"
        )));
    }
    if snap.download_running {
        return Err(MaintError::Conflict(format!(
            "a download or core push is currently running; wait or cancel it before {action}, or pass force=true"
        )));
    }
    Ok(())
}

pub(crate) fn resolve_target_nodes(
    app: &App,
    requested: &[String],
    local_short: &str,
) -> Result<(Vec<String>, Option<String>), MaintError> {
    let raw_nodes = if !requested.is_empty() {
        let mut validated = Vec::with_capacity(requested.len());
        for raw in requested {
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
        if !discovered
            .iter()
            .any(|n| crate::sys::is_local_node_with_host(n, local_short))
        {
            discovered.push(local_short.to_owned());
        }
        discovered
    };
    let (peers, controller) = plan_node_order(&raw_nodes, local_short);
    if peers.is_empty() && controller.is_none() {
        return Err(MaintError::BadRequest("no cluster nodes selected".into()));
    }
    Ok((peers, controller))
}

fn build_node_states(
    peers: &[String],
    controller: Option<&String>,
) -> (Vec<String>, BTreeMap<String, NodeMaintState>) {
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
                pre_boot_id: None,
                verified_boot_id: None,
                log: Vec::new(),
            },
        );
    }
    if let Some(ctrl) = controller {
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
                pre_boot_id: None,
                verified_boot_id: None,
                log: Vec::new(),
            },
        );
    }
    (order, nodes)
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
    check_cluster_idle(app, req.force, "running OS/firmware maintenance")?;

    let local_short = hostname_short();
    let (peers, controller) = resolve_target_nodes(app, &req.nodes, &local_short)?;
    let (order, nodes) = build_node_states(&peers, controller.as_ref());

    let initial_state = if !peers.is_empty() {
        MaintState::UpgradingPeers
    } else {
        MaintState::UpgradingController
    };
    let (cancel_tx, cancel_rx) = watch::channel(None);
    let job = {
        let mut inner = app.maint.inner.lock().unwrap_or_else(|e| e.into_inner());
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
        let lease = app
            .fleet_lease
            .try_acquire("maintenance", "fleet upgrade")
            .map_err(|h| {
                MaintError::Conflict(format!("fleet is busy: {} ({})", h.owner, h.reason))
            })?;
        inner.next_id += 1;
        let id = inner.next_id;
        let job = MaintenanceJob {
            id,
            kind: MaintJobKind::Upgrade,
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
        inner.lease = Some(lease);
        job
    };
    app.maint.persist_latest();
    app.maint.emit_state(&job);
    audit_maint(app, &job, "maintenance_update_requested").await;

    let app_bg = app.clone();
    tokio::spawn(run_upgrade_pipeline(
        app_bg, job.id, peers, controller, cancel_rx,
    ));
    Ok(job)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum PowerAction {
    Reboot,
    Shutdown,
}

impl PowerAction {
    fn label(self) -> &'static str {
        match self {
            Self::Reboot => "reboot",
            Self::Shutdown => "shutdown",
        }
    }

    fn job_kind(self) -> MaintJobKind {
        match self {
            Self::Reboot => MaintJobKind::Reboot,
            Self::Shutdown => MaintJobKind::Shutdown,
        }
    }

    fn peers_state(self) -> MaintState {
        match self {
            Self::Reboot => MaintState::RebootingPeers,
            Self::Shutdown => MaintState::ShuttingDownPeers,
        }
    }

    fn controller_state(self) -> MaintState {
        match self {
            Self::Reboot => MaintState::RebootingController,
            Self::Shutdown => MaintState::ShuttingDownController,
        }
    }

    fn active_node_status(self) -> MaintNodeStatus {
        match self {
            Self::Reboot => MaintNodeStatus::Rebooting,
            Self::Shutdown => MaintNodeStatus::ShuttingDown,
        }
    }

    fn done_node_status(self) -> MaintNodeStatus {
        match self {
            Self::Reboot => MaintNodeStatus::Rebooted,
            Self::Shutdown => MaintNodeStatus::Shutdown,
        }
    }
}

async fn dispatch_power(
    app: &Arc<App>,
    key: &str,
    req: PowerRequest,
    action: PowerAction,
    ups_emergency: bool,
) -> Result<MaintenanceJob, MaintError> {
    let cmd = match action {
        PowerAction::Reboot => &app.config.maintenance.reboot_cmd,
        PowerAction::Shutdown => &app.config.maintenance.shutdown_cmd,
    };
    if cmd.is_empty() {
        return Err(MaintError::BadRequest(format!(
            "maintenance.{}_cmd is empty in uplink.toml",
            action.label()
        )));
    }
    // Safety-critical UPS emergency shutdown bypasses idle checks completely — never
    // reachable from HTTP routes or operator-chosen key names.
    if !ups_emergency {
        check_cluster_idle(app, req.force, action.label())?;
    }

    let local_short = hostname_short();
    let (cancel_tx, cancel_rx) = watch::channel(None);
    let (job, peers, controller, audit_event, preempted, cancelled_verify) = {
        let mut inner = app.maint.inner.lock().unwrap_or_else(|e| e.into_inner());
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
            if job.any_failed && !req.force {
                return Err(MaintError::Conflict(format!(
                    "one or more nodes failed during upgrade; review logs or pass force=true to {} anyway",
                    action.label()
                )));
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
                            "node '{trimmed}' is {} (not eligible for {})",
                            st.status,
                            action.label()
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
                return Err(MaintError::BadRequest(format!(
                    "no eligible nodes selected for {}",
                    action.label()
                )));
            }

            let (peers, controller) = plan_node_order(&selected, &local_short);
            let (lease, preempted) = if ups_emergency {
                let (guard, prev) = app
                    .fleet_lease
                    .preempt("maintenance", format!("fleet {} (UPS)", action.label()));
                if let Some(ref prev) = prev {
                    tracing::warn!(
                        prev_owner = prev.owner,
                        prev_reason = %prev.reason,
                        "UPS emergency shutdown preempted active fleet lease"
                    );
                }
                (guard, prev)
            } else {
                let guard = app
                    .fleet_lease
                    .try_acquire("maintenance", format!("fleet {}", action.label()))
                    .map_err(|h| {
                        MaintError::Conflict(format!("fleet is busy: {} ({})", h.owner, h.reason))
                    })?;
                (guard, None)
            };
            job.kind = action.job_kind();
            job.requested_by = key.to_owned();
            job.state = if !peers.is_empty() {
                action.peers_state()
            } else {
                action.controller_state()
            };
            let snap = job.clone();
            inner.cancel_tx = Some(cancel_tx);
            inner.lease = Some(lease);
            let ev = match action {
                PowerAction::Reboot => "maintenance_reboot_confirmed",
                PowerAction::Shutdown => "maintenance_shutdown_confirmed",
            };
            (snap, peers, controller, ev, preempted, cancelled_verify)
        } else {
            // Standalone fleet or per-node reboot/shutdown (decoupled from OS upgrade).
            let (peers, controller) = resolve_target_nodes(app, &req.nodes, &local_short)?;
            let (lease, preempted) = if ups_emergency {
                let (guard, prev) = app
                    .fleet_lease
                    .preempt("maintenance", format!("fleet {} (UPS)", action.label()));
                if let Some(ref prev) = prev {
                    tracing::warn!(
                        prev_owner = prev.owner,
                        prev_reason = %prev.reason,
                        "UPS emergency shutdown preempted active fleet lease"
                    );
                }
                (guard, prev)
            } else {
                let guard = app
                    .fleet_lease
                    .try_acquire("maintenance", format!("fleet {}", action.label()))
                    .map_err(|h| {
                        MaintError::Conflict(format!("fleet is busy: {} ({})", h.owner, h.reason))
                    })?;
                (guard, None)
            };
            let (order, nodes) = build_node_states(&peers, controller.as_ref());
            inner.next_id += 1;
            let id = inner.next_id;
            let initial_state = if !peers.is_empty() {
                action.peers_state()
            } else {
                action.controller_state()
            };
            let job = MaintenanceJob {
                id,
                kind: action.job_kind(),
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
            inner.lease = Some(lease);
            let ev = match action {
                PowerAction::Reboot => "maintenance_reboot_requested",
                PowerAction::Shutdown => "maintenance_shutdown_requested",
            };
            (job, peers, controller, ev, preempted, cancelled_verify)
        }
    };

    if let Some(prev_verify) = cancelled_verify {
        app.maint.emit_state(&prev_verify);
        audit_maint(app, &prev_verify, "maintenance_cancelled").await;
    }
    if let Some(prev) = preempted {
        app.record_audit(
            "ups",
            json!({
                "event": "ups_emergency_preempted",
                "action": format!("fleet {}", action.label()),
                "previous_owner": prev.owner,
                "previous_reason": prev.reason,
            }),
        )
        .await;
    }
    app.maint.persist_latest();
    app.maint.emit_state(&job);
    audit_maint(app, &job, audit_event).await;

    let app_bg = app.clone();
    tokio::spawn(run_power_pipeline(
        app_bg, job.id, action, peers, controller, cancel_rx,
    ));
    Ok(job)
}

/// Reboot nodes after an upgrade (`awaiting_reboot` gate) OR standalone (fleet or selected nodes).
/// Always orders peers (`3, 2, 1`) first and controller (`0`) last.
pub async fn confirm_reboot(
    app: &Arc<App>,
    key: &str,
    req: PowerRequest,
) -> Result<MaintenanceJob, MaintError> {
    dispatch_power(app, key, req, PowerAction::Reboot, false).await
}

/// Power off nodes after an upgrade (`awaiting_reboot` gate) OR standalone (fleet or selected nodes).
/// Always orders peers (`3, 2, 1`) first and controller (`0`) last so Uplink stays alive while
/// dispatching shutdown to every peer Spark.
pub async fn request_shutdown(
    app: &Arc<App>,
    key: &str,
    req: PowerRequest,
) -> Result<MaintenanceJob, MaintError> {
    dispatch_power(app, key, req, PowerAction::Shutdown, false).await
}

/// Internal UPS emergency shutdown entry point: bypasses idle checks and preempts `FleetLease`
/// (never exposed to HTTP routes or operator-chosen API key names — H-1 / H-2).
pub(crate) async fn request_ups_emergency_shutdown(
    app: &Arc<App>,
) -> Result<MaintenanceJob, MaintError> {
    dispatch_power(
        app,
        "ups-monitor",
        PowerRequest {
            nodes: Vec::new(),
            force: true,
        },
        PowerAction::Shutdown,
        true,
    )
    .await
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

#[derive(Clone, Debug)]
struct BootProbe {
    boot_id: String,
    uptime_secs: Option<f64>,
}

fn parse_boot_probe_output(stdout: &str) -> Option<BootProbe> {
    let mut lines = stdout.lines().map(str::trim).filter(|l| !l.is_empty());
    let boot_id = lines.next()?.to_owned();
    let uptime_secs = lines
        .next()
        .and_then(|l| l.split_whitespace().next())
        .and_then(|w| w.parse::<f64>().ok())
        .filter(|v| v.is_finite() && *v >= 0.0);
    Some(BootProbe {
        boot_id,
        uptime_secs,
    })
}

async fn run_bounded_probe_command(mut cmd: Command, timeout: Duration) -> Option<String> {
    cmd.stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true);
    #[cfg(unix)]
    #[allow(unsafe_code)]
    unsafe {
        cmd.pre_exec(|| {
            if libc::setpgid(0, 0) != 0 {
                return Err(std::io::Error::last_os_error());
            }
            Ok(())
        });
    }
    let mut child = cmd.spawn().ok()?;
    let mut stdout = child.stdout.take()?;
    let result = tokio::time::timeout(timeout, async {
        let mut out = Vec::new();
        let (status, _) = tokio::try_join!(child.wait(), stdout.read_to_end(&mut out))?;
        Ok::<_, std::io::Error>((status, out))
    })
    .await;
    match result {
        Ok(Ok((status, out))) if status.success() => {
            Some(String::from_utf8_lossy(&out).into_owned())
        }
        Ok(_) => None,
        Err(_) => {
            #[cfg(unix)]
            if let Some(pid) = child.id() {
                #[allow(unsafe_code)]
                unsafe {
                    let _ = libc::kill(-(pid as libc::pid_t), libc::SIGKILL);
                }
            }
            let _ = child.kill().await;
            let _ = child.wait().await;
            None
        }
    }
}

async fn probe_node_boot_id(app: &App, node: &str, role: MaintRole) -> Option<BootProbe> {
    if !app.config.maintenance.verify_boot_cmd.is_empty() {
        let words = &app.config.maintenance.verify_boot_cmd;
        let mut cmd = Command::new(&words[0]);
        cmd.args(&words[1..]).arg(node);
        let out = run_bounded_probe_command(cmd, BOOT_PROBE_TIMEOUT).await?;
        return parse_boot_probe_output(&out);
    }

    if role == MaintRole::Controller {
        let boot_id = std::fs::read_to_string("/proc/sys/kernel/random/boot_id")
            .ok()?
            .trim()
            .to_owned();
        if boot_id.is_empty() {
            return None;
        }
        let uptime_secs = std::fs::read_to_string("/proc/uptime")
            .ok()
            .and_then(|s| {
                s.split_whitespace()
                    .next()
                    .and_then(|w| w.parse::<f64>().ok())
            })
            .filter(|v| v.is_finite() && *v >= 0.0);
        return Some(BootProbe {
            boot_id,
            uptime_secs,
        });
    }

    let orbit_addrs = load_orbit_addresses(app.config.effective_orbit_config());
    let candidates = candidate_targets(node, &app.config.ssh, &orbit_addrs);
    for target in candidates {
        let cmd = crate::ssh::build_peer_ssh_command(
            &target,
            "cat /proc/sys/kernel/random/boot_id && cut -d' ' -f1 /proc/uptime",
            5,
            false,
        );
        if let Some(out) = run_bounded_probe_command(cmd, BOOT_PROBE_TIMEOUT).await
            && let Some(probe) = parse_boot_probe_output(&out)
        {
            return Some(probe);
        }
    }
    None
}

async fn capture_pre_boot_ids(app: &Arc<App>, id: u64, peers: &[String], controller: Option<&str>) {
    let mut targets: Vec<(String, MaintRole)> =
        peers.iter().map(|n| (n.clone(), MaintRole::Peer)).collect();
    if let Some(ctrl) = controller {
        targets.push((ctrl.to_owned(), MaintRole::Controller));
    }
    let mut handles = Vec::with_capacity(targets.len());
    for (node, role) in targets {
        let app2 = app.clone();
        handles.push(tokio::spawn(async move {
            let probe = probe_node_boot_id(&app2, &node, role).await;
            (node, probe)
        }));
    }
    let mut captured = Vec::new();
    let mut missing = Vec::new();
    for h in handles {
        if let Ok((node, probe)) = h.await {
            if let Some(probe) = probe {
                captured.push((node, probe.boot_id));
            } else {
                missing.push(node);
            }
        }
    }
    for node in &missing {
        app.maint.push_line(
            id,
            node,
            "[chaldea warning] could not capture pre-reboot boot_id baseline; will require bounded post-reboot uptime to verify"
                .to_owned(),
        );
    }
    if !captured.is_empty() || !missing.is_empty() {
        app.maint.update_job(id, |j| {
            for (node, boot_id) in captured {
                if let Some(ns) = j.nodes.get_mut(&node) {
                    ns.pre_boot_id = Some(boot_id);
                }
            }
            for node in &missing {
                if let Some(ns) = j.nodes.get_mut(node) {
                    ns.error = Some("no pre-reboot boot_id baseline captured".to_owned());
                }
            }
        });
    }
}

/// Resume post-reboot readiness verification if Uplink restarted while a fleet/controller reboot
/// was in flight (`rebooting_controller` or `verifying_reboot` in `state_dir/maintenance.json`).
/// Idempotent — safe to call once at startup (or in tests).
pub fn resume_pending_verification(app: Arc<App>) {
    let pending_id = {
        let mut inner = app.maint.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner.pending_verify.take()
    };
    let Some(id) = pending_id else {
        return;
    };

    if app.config.maintenance.verify_reboot_timeout_seconds == 0 {
        let _ = app.maint.update_job(id, |j| {
            for ns in j.nodes.values_mut() {
                if ns.status == MaintNodeStatus::Verifying {
                    ns.status = MaintNodeStatus::Rebooted;
                }
            }
            j.finished_at = Some(now_millis());
            j.state = if j.any_failed {
                MaintState::Failed
            } else {
                MaintState::Succeeded
            };
        });
        return;
    }

    let (cancel_tx, cancel_rx) = watch::channel(None);
    {
        let mut inner = app.maint.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner.cancel_tx = Some(cancel_tx);
        if inner.lease.is_none() {
            inner.lease = app
                .fleet_lease
                .try_acquire("maintenance", "verifying fleet reboot")
                .ok();
        }
    }
    tokio::spawn(run_reboot_verification(app, id, cancel_rx));
}

async fn run_reboot_verification(
    app: Arc<App>,
    id: u64,
    mut cancel_rx: watch::Receiver<Option<String>>,
) {
    let timeout_secs = app.config.maintenance.verify_reboot_timeout_seconds.max(1);
    let poll_secs = app
        .config
        .maintenance
        .verify_reboot_poll_seconds
        .clamp(1, timeout_secs.min(60));
    let started = Instant::now();
    let deadline = started + Duration::from_secs(timeout_secs);
    let poll_interval = Duration::from_secs(poll_secs);

    loop {
        let cancelled = cancel_rx.borrow().clone();
        if let Some(by) = cancelled {
            finish_cancelled(&app, id, &by).await;
            return;
        }

        // Gather nodes still awaiting post-reboot verification.
        let pending: Vec<(String, MaintRole, Option<String>)> = {
            let Some(job) = app.maint.snapshot().filter(|j| j.id == id) else {
                return;
            };
            job.order
                .iter()
                .filter_map(|name| job.nodes.get(name))
                .filter(|ns| {
                    matches!(
                        ns.status,
                        MaintNodeStatus::Verifying
                            | MaintNodeStatus::Rebooted
                            | MaintNodeStatus::Rebooting
                    )
                })
                .map(|ns| (ns.name.clone(), ns.role, ns.pre_boot_id.clone()))
                .collect()
        };

        if pending.is_empty() {
            break;
        }

        let elapsed_secs = started.elapsed().as_secs_f64();
        let mut handles = Vec::with_capacity(pending.len());
        for (node, role, pre_boot_id) in pending {
            let app2 = app.clone();
            handles.push(tokio::spawn(async move {
                let probe = probe_node_boot_id(&app2, &node, role).await;
                (node, pre_boot_id, probe)
            }));
        }

        let mut verified_nodes: Vec<(String, BootProbe)> = Vec::new();
        for h in handles {
            if let Ok((node, pre_boot_id, Some(probe))) = h.await {
                let is_fresh = match pre_boot_id.as_deref() {
                    Some(old) => !probe.boot_id.is_empty() && probe.boot_id != old,
                    // Without a pre-reboot boot_id baseline, require positive bounded-uptime
                    // evidence rather than claiming success on reachability alone.
                    None => probe.uptime_secs.is_some_and(|u| u <= elapsed_secs + 120.0),
                };
                if is_fresh {
                    verified_nodes.push((node, probe));
                }
            }
        }

        if !verified_nodes.is_empty() {
            let log_lines: Vec<(String, String)> = verified_nodes
                .iter()
                .map(|(node, probe)| {
                    let up = probe
                        .uptime_secs
                        .map(|u| format!(", uptime={u:.0}s"))
                        .unwrap_or_default();
                    (
                        node.clone(),
                        format!(
                            "[chaldea] node back online after reboot (boot_id={}{up})",
                            probe.boot_id
                        ),
                    )
                })
                .collect();
            for (node, line) in log_lines {
                app.maint.push_line(id, &node, line);
            }
            app.maint.update_job(id, |j| {
                for (node, probe) in &verified_nodes {
                    if let Some(ns) = j.nodes.get_mut(node) {
                        ns.status = MaintNodeStatus::Verified;
                        ns.verified_boot_id = Some(probe.boot_id.clone());
                        ns.error = None;
                    }
                }
            });
        }

        // Check if any nodes remain unverified.
        let any_left = app.maint.snapshot().is_some_and(|j| {
            j.id == id
                && j.nodes.values().any(|ns| {
                    matches!(
                        ns.status,
                        MaintNodeStatus::Verifying
                            | MaintNodeStatus::Rebooted
                            | MaintNodeStatus::Rebooting
                    )
                })
        });
        if !any_left {
            break;
        }

        let now = Instant::now();
        if now >= deadline {
            app.maint.update_job(id, |j| {
                for ns in j.nodes.values_mut() {
                    if matches!(
                        ns.status,
                        MaintNodeStatus::Verifying
                            | MaintNodeStatus::Rebooted
                            | MaintNodeStatus::Rebooting
                    ) {
                        ns.status = MaintNodeStatus::Failed;
                        ns.error = Some(if ns.pre_boot_id.is_none() {
                            format!(
                                "reboot verification timed out after {timeout_secs}s (no pre-reboot boot_id baseline and no fresh uptime observed)"
                            )
                        } else {
                            format!(
                                "reboot verification timed out after {timeout_secs}s (node did not return with a fresh boot)"
                            )
                        });
                    }
                }
            });
            break;
        }

        let wait_for = poll_interval.min(deadline.saturating_duration_since(now));
        tokio::select! {
            _ = tokio::time::sleep(wait_for) => {}
            _ = async { let _ = cancel_rx.wait_for(|v| v.is_some()).await; } => {
                let cancelled = cancel_rx.borrow().clone();
                if let Some(by) = cancelled {
                    finish_cancelled(&app, id, &by).await;
                    return;
                }
            }
        }
    }

    if let Some(snap) = app.maint.update_job(id, |j| {
        j.finished_at = Some(now_millis());
        if j.any_failed {
            j.state = MaintState::Failed;
            if j.error.is_none() {
                j.error =
                    Some("one or more Sparks failed post-reboot readiness verification".to_owned());
            }
        } else {
            j.state = MaintState::Succeeded;
        }
    }) {
        let ev = if snap.state == MaintState::Succeeded {
            "maintenance_reboot_verified"
        } else {
            "maintenance_reboot_verify_timeout"
        };
        audit_maint(&app, &snap, ev).await;
        if app.config.notify.on_maintenance_ready {
            let (title, priority, tags, body) = if snap.state == MaintState::Succeeded {
                (
                    "Chaldea: Fleet reboot verified — all Sparks back online",
                    "default",
                    "white_check_mark",
                    format!(
                        "Verified fresh boot across {} Spark node(s).",
                        snap.order.len()
                    ),
                )
            } else {
                (
                    "Chaldea: Fleet reboot verification timed out",
                    "high",
                    "warning,rotating_light",
                    snap.error
                        .clone()
                        .unwrap_or_else(|| "one or more Sparks did not return after reboot".into()),
                )
            };
            let _ = crate::notify::send(&app.config.notify, title, priority, tags, &body).await;
        }
    }
}

async fn run_power_pipeline(
    app: Arc<App>,
    id: u64,
    action: PowerAction,
    peers: Vec<String>,
    controller: Option<String>,
    cancel_rx: watch::Receiver<Option<String>>,
) {
    let cmd = match action {
        PowerAction::Reboot => app.config.maintenance.reboot_cmd.clone(),
        PowerAction::Shutdown => app.config.maintenance.shutdown_cmd.clone(),
    };
    let timeout = Duration::from_secs(60);
    let verify_after_reboot =
        action == PowerAction::Reboot && app.config.maintenance.verify_reboot_timeout_seconds > 0;

    // 0. For reboots with verification enabled, snapshot pre-reboot boot IDs before dispatching.
    if verify_after_reboot {
        capture_pre_boot_ids(&app, id, &peers, controller.as_deref()).await;
    }

    let cancelled = cancel_rx.borrow().clone();
    if let Some(by) = cancelled {
        finish_cancelled(&app, id, &by).await;
        return;
    }

    // 1. Dispatch power action to all peers first (`3, 2, 1`).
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
                    action.active_node_status(),
                    action.done_node_status(),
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

    // 2. Dispatch power action to controller (`0`) last so Uplink stays alive until peers receive it.
    if let Some(ctrl) = controller {
        app.maint
            .update_job(id, |j| j.state = action.controller_state());
        run_node_command(
            &app,
            id,
            &ctrl,
            true,
            &cmd,
            timeout,
            action.active_node_status(),
            action.done_node_status(),
            cancel_rx.clone(),
        )
        .await;
    }

    let cancelled = cancel_rx.borrow().clone();
    if let Some(by) = cancelled {
        finish_cancelled(&app, id, &by).await;
        return;
    }

    // 3. For reboots with verification enabled (and at least one node dispatched), transition to
    //    `verifying_reboot` and poll until every rebooted Spark confirms a fresh boot ID (survives
    //    controller restart via `state_dir/maintenance.json`).
    if verify_after_reboot {
        let entering_verify = app.maint.update_job(id, |j| {
            let any_rebooted = j
                .nodes
                .values()
                .any(|n| n.status == MaintNodeStatus::Rebooted);
            if any_rebooted {
                j.state = MaintState::VerifyingReboot;
                for ns in j.nodes.values_mut() {
                    if ns.status == MaintNodeStatus::Rebooted {
                        ns.status = MaintNodeStatus::Verifying;
                        if ns.pre_boot_id.is_none() {
                            ns.error = Some(
                                "no pre-reboot boot_id baseline; waiting for fresh uptime"
                                    .to_owned(),
                            );
                        }
                    }
                }
            }
        });
        if let Some(snap) = entering_verify
            && snap.state == MaintState::VerifyingReboot
        {
            audit_maint(&app, &snap, "maintenance_reboot_dispatched").await;
            run_reboot_verification(app, id, cancel_rx).await;
            return;
        }
    }

    if let Some(snap) = app.maint.update_job(id, |j| {
        j.finished_at = Some(now_millis());
        j.state = if j.any_failed {
            MaintState::Failed
        } else {
            MaintState::Succeeded
        };
    }) {
        let ev = match action {
            PowerAction::Reboot => "maintenance_reboot_dispatched",
            PowerAction::Shutdown => "maintenance_shutdown_dispatched",
        };
        audit_maint(&app, &snap, ev).await;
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
        let orbit_addrs = load_orbit_addresses(app.config.effective_orbit_config());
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
                let c = crate::ssh::build_peer_ssh_command(&target, &remote, 5, false);
                let banner = format!("[chaldea] ssh -- {target} {remote}");
                (c, Some(banner))
            })
            .collect()
    };

    let mut final_outcome: Result<std::process::ExitStatus, String> =
        Err("no command attempts".into());
    for (idx, (command, banner)) in attempts.into_iter().enumerate() {
        if let Some(line) = banner {
            app.maint.push_line(id, node, line);
        }
        let app_log = app.clone();
        let node_log = node.to_owned();
        let outcome = match crate::proc_runner::run_streaming(
            command,
            timeout,
            Some(&mut cancel_rx),
            move |line| app_log.maint.push_line(id, &node_log, line),
        )
        .await
        {
            Ok(crate::proc_runner::RunOutcome::Exited(status)) => Ok(status),
            Ok(crate::proc_runner::RunOutcome::TimedOut) => {
                Err(format!("timed out after {} s", timeout.as_secs()))
            }
            Ok(crate::proc_runner::RunOutcome::Cancelled(_)) => Err("cancelled".to_owned()),
            Err(e) => {
                final_outcome = Err(e);
                break;
            }
        };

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
