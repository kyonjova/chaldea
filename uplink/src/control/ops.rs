use super::*;

/// Start `name`, a saved group. Refused while other groups hold its nodes.
pub async fn start(app: &Arc<App>, name: &str, key: &str) -> Result<Operation, Refusal> {
    request(app, OperationKind::Start, name, key, StopDrain::default()).await
}

/// Failure from [`switch_with_extra_stops`], distinguishing control-layer [`Refusal`] from
/// caller-supplied extra-stop selection errors (such as LRU dwell cooldowns).
pub(crate) enum SwitchWithExtraError<E> {
    Refusal(Refusal),
    Select(E),
}

impl<E> From<Refusal> for SwitchWithExtraError<E> {
    fn from(value: Refusal) -> Self {
        Self::Refusal(value)
    }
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

fn running_group_runs(ls: &Ls, name: &str) -> Vec<(String, bool)> {
    ls.nodes
        .iter()
        .flat_map(|node| {
            node.groups
                .iter()
                .filter(|run| run.running && run.name == name)
                .map(|run| (node.name.clone(), run.sleeping))
        })
        .collect()
}

/// Put a running group to sleep. `level = auto` selects level 2 on unified-memory nodes and
/// level 1 on discrete GPUs. Never exposed on the OpenAI router.
pub async fn sleep(
    app: &Arc<App>,
    name: &str,
    key: &str,
    level: SleepLevel,
    timeout_seconds: Option<u64>,
) -> Result<Operation, Refusal> {
    if let Some(running) = app.control.running() {
        return Err(Refusal::Busy(Box::new(running)));
    }
    let timeout_seconds = timeout_seconds.unwrap_or(30);
    if !(1..=3600).contains(&timeout_seconds) {
        return Err(Refusal::BadRequest(
            "timeout_seconds must be between 1 and 3600".into(),
        ));
    }
    app.invalidate().await;
    let ls = app
        .ls()
        .await
        .map_err(|error| Refusal::State(format!("cannot list the groups: {error}")))?;
    let runs = running_group_runs(&ls, name);
    if runs.is_empty() {
        return Err(Refusal::State(format!("group {name} is not running")));
    }
    if runs.iter().any(|(_, sleeping)| *sleeping) {
        return Err(Refusal::State(format!("group {name} is already sleeping")));
    }
    let mut nodes: Vec<String> = runs.into_iter().map(|(node, _)| node).collect();
    nodes.sort();
    nodes.dedup();
    let kinds: Vec<&'static str> = nodes
        .iter()
        .filter_map(|node| app.store.node_memory_kind(node))
        .collect();
    let any_unified = kinds.contains(&"unified");
    if level == SleepLevel::Level1 && any_unified {
        return Err(Refusal::BadRequest(format!(
            "level-1 sleep is unsupported on unified-memory nodes for group {name}; use auto or level 2"
        )));
    }
    let auto_unified = any_unified || kinds.len() != nodes.len();
    let resolved = level.resolve(auto_unified);
    let (operation, cancel_rx, _) = app.control.begin_with_lease(
        app,
        BeginLease {
            kind: OperationKind::Sleep,
            group: name,
            stops: Vec::new(),
            initial_phase: OperationPhase::Sleeping,
            warning: None,
            key,
            preempt_lease: false,
            ignition_guard: IgnitionGuard::None,
        },
    )?;
    let plan = Plan::Sleep {
        level: resolved,
        timeout_seconds,
    };
    tokio::spawn(carry(app.clone(), operation.clone(), plan, cancel_rx));
    Ok(operation)
}

/// Wake a sleeping running group.
pub async fn wake(app: &Arc<App>, name: &str, key: &str) -> Result<Operation, Refusal> {
    if let Some(running) = app.control.running() {
        return Err(Refusal::Busy(Box::new(running)));
    }
    app.invalidate().await;
    let ls = app
        .ls()
        .await
        .map_err(|error| Refusal::State(format!("cannot list the groups: {error}")))?;
    let runs = running_group_runs(&ls, name);
    if runs.is_empty() {
        return Err(Refusal::State(format!("group {name} is not running")));
    }
    if !runs.iter().any(|(_, sleeping)| *sleeping) {
        return Err(Refusal::State(format!("group {name} is not sleeping")));
    }
    let (operation, cancel_rx, _) = app.control.begin_with_lease(
        app,
        BeginLease {
            kind: OperationKind::Wake,
            group: name,
            stops: Vec::new(),
            initial_phase: OperationPhase::Waking,
            warning: None,
            key,
            preempt_lease: false,
            ignition_guard: IgnitionGuard::None,
        },
    )?;
    let plan = Plan::Wake;
    tokio::spawn(carry(app.clone(), operation.clone(), plan, cancel_rx));
    Ok(operation)
}

/// Atomically evaluate `select_extra(&ls)` on the single fresh `app.ls()` snapshot, drain/stop
/// all node-overlapping holders *and* selected extra victim groups under one `FleetLease` and
/// one `Operation`, then start `name`. Returns `(operation, actually_added_extra_stops)`.
pub(crate) async fn switch_with_extra_stops<F, E>(
    app: &Arc<App>,
    name: &str,
    key: &str,
    opts: StopDrain,
    select_extra: F,
) -> Result<(Operation, Vec<String>), SwitchWithExtraError<E>>
where
    F: FnOnce(&Ls) -> Result<Vec<String>, E>,
{
    request_inner(
        app,
        OperationKind::Switch,
        name,
        key,
        opts,
        false,
        select_extra,
    )
    .await
}

/// Stop `name`, a running group, saved or not. Without `force` or `drain` it is refused while the
/// group works on requests.
pub async fn stop(
    app: &Arc<App>,
    name: &str,
    key: &str,
    opts: StopDrain,
) -> Result<Operation, Refusal> {
    request(app, OperationKind::Stop, name, key, opts).await
}

/// Internal UPS emergency stop entry point: preempts `FleetLease` regardless of API key name
/// (never exposed to HTTP routes, preventing key-name impersonation — H-2).
pub(crate) async fn stop_for_ups(
    app: &Arc<App>,
    name: &str,
    opts: StopDrain,
) -> Result<Operation, Refusal> {
    request_inner(
        app,
        OperationKind::Stop,
        name,
        "ups-monitor",
        opts,
        true,
        |_| Ok::<Vec<String>, std::convert::Infallible>(Vec::new()),
    )
    .await
    .map(|(op, _)| op)
    .map_err(|err| match err {
        SwitchWithExtraError::Refusal(r) => r,
        SwitchWithExtraError::Select(never) => match never {},
    })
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
    let orbit_addrs = crate::ssh::load_orbit_addresses(app.config.effective_orbit_config());
    let st = services::probe_once(&svc, &orbit_addrs).await;
    app.services.set_status(st.clone());
    app.store.set_services(app.services.all_statuses());
    if st.state == "ready" {
        return Err(Refusal::State(format!("service '{id}' is already ready")));
    }
    let svc_node = services::effective_node(&svc.config);
    let (operation, cancel_rx, _) = app.control.begin_with_lease(
        app,
        BeginLease {
            kind: OperationKind::ServiceStart,
            group: id,
            stops: Vec::new(),
            initial_phase: OperationPhase::StartingService,
            warning: None,
            key,
            preempt_lease: false,
            ignition_guard: IgnitionGuard::Nodes(std::slice::from_ref(&svc_node)),
        },
    )?;
    let plan = Plan::ServiceStart {
        service: Box::new(svc),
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
    let orbit_addrs = crate::ssh::load_orbit_addresses(app.config.effective_orbit_config());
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
    let (operation, cancel_rx, preempted) = app.control.begin_with_lease(
        app,
        BeginLease {
            kind: OperationKind::ServiceStop,
            group: id,
            stops: Vec::new(),
            initial_phase: OperationPhase::StoppingService,
            warning: None,
            key,
            preempt_lease,
            ignition_guard: IgnitionGuard::None,
        },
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
    let plan = Plan::Stop(PlannedStop {
        services: vec![svc],
        ..PlannedStop::default()
    });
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
    request_inner(app, kind, name, key, opts, false, |_| {
        Ok::<Vec<String>, std::convert::Infallible>(Vec::new())
    })
    .await
    .map(|(op, _)| op)
    .map_err(|err| match err {
        SwitchWithExtraError::Refusal(r) => r,
        SwitchWithExtraError::Select(never) => match never {},
    })
}

async fn request_inner<F, E>(
    app: &Arc<App>,
    kind: OperationKind,
    name: &str,
    key: &str,
    opts: StopDrain,
    preempt_lease: bool,
    select_extra: F,
) -> Result<(Operation, Vec<String>), SwitchWithExtraError<E>>
where
    F: FnOnce(&Ls) -> Result<Vec<String>, E>,
{
    // Reject at once while another operation or non-preemptible fleet lease is active, avoiding
    // an unnecessary `flare orbit ls` round-trip.
    if let Some(running) = app.control.running() {
        return Err(Refusal::Busy(Box::new(running)).into());
    }
    if !preempt_lease && let Some(holder) = app.fleet_lease.current() {
        return Err(Refusal::FleetBusy {
            owner: holder.owner.to_owned(),
            reason: holder.reason,
        }
        .into());
    }
    // Decide on a fresh listing, not a cached one.
    app.invalidate().await;
    let ls = app
        .ls()
        .await
        .map_err(|error| Refusal::State(format!("cannot list the groups: {error}")))?;
    let (stops, added_extras, nodes) = if kind == OperationKind::Stop {
        if !running(&ls, name) {
            return Err(Refusal::State(format!("group {name} is not running")).into());
        }
        if !opts.drain
            && !opts.force
            && let Some(refusal) = active(app, &[name.to_owned()])
        {
            return Err(refusal.into());
        }
        (Vec::new(), Vec::new(), Vec::new())
    } else {
        let saved = ls
            .saved
            .iter()
            .find(|saved| saved.name == name)
            .ok_or_else(|| Refusal::Unknown(name.to_owned()))?;
        if running(&ls, name) {
            return Err(Refusal::AlreadyRunning(name.to_owned()).into());
        }
        let mut stops = holders(&ls, &saved.nodes);
        if kind == OperationKind::Start && !stops.is_empty() {
            return Err(Refusal::Held {
                group: name.to_owned(),
                holders: stops,
            }
            .into());
        }
        let mut added_extras = Vec::new();
        if kind == OperationKind::Switch {
            let extra_stops = select_extra(&ls).map_err(SwitchWithExtraError::Select)?;
            for extra in extra_stops {
                if extra != name && running(&ls, &extra) && !stops.contains(&extra) {
                    stops.push(extra.clone());
                    added_extras.push(extra);
                }
            }
            stops.sort();
            stops.dedup();
            added_extras.sort();
            added_extras.dedup();
        }
        if !opts.drain
            && !opts.force
            && let Some(refusal) = active(app, &stops)
        {
            return Err(refusal.into());
        }
        (stops, added_extras, saved.nodes.clone())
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
    let ignition_guard = if kind == OperationKind::Stop {
        IgnitionGuard::None
    } else {
        IgnitionGuard::for_nodes(&nodes)
    };
    let (operation, cancel_rx, preempted) = app.control.begin_with_lease(
        app,
        BeginLease {
            kind,
            group: name,
            stops,
            initial_phase,
            warning,
            key,
            preempt_lease,
            ignition_guard,
        },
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
    let drain = DrainPolicy::from_opts(opts);
    let plan = if kind == OperationKind::Stop {
        Plan::Stop(PlannedStop {
            groups: vec![operation.group.clone()],
            drain,
            ..PlannedStop::default()
        })
    } else if operation.stops.is_empty() {
        Plan::Start(StartSpec {
            nodes,
            start_flare: true,
            custom_run_args: None,
            start_comfy_after: false,
        })
    } else {
        Plan::Full {
            stop: PlannedStop {
                groups: operation.stops.clone(),
                drain,
                ..PlannedStop::default()
            },
            start: StartSpec {
                nodes,
                start_flare: true,
                custom_run_args: None,
                start_comfy_after: false,
            },
        }
    };
    tokio::spawn(carry(app.clone(), operation.clone(), plan, cancel_rx));
    Ok((operation, added_extras))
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
    let local_node = crate::sys::hostname_short();
    let (operation, cancel_rx, _) = app.control.begin_with_lease(
        app,
        BeginLease {
            kind: OperationKind::ComfyStart,
            group: "comfy",
            stops: Vec::new(),
            initial_phase: OperationPhase::StartingComfy,
            warning: None,
            key,
            preempt_lease: false,
            ignition_guard: IgnitionGuard::Nodes(std::slice::from_ref(&local_node)),
        },
    )?;
    let plan = Plan::ComfyStart;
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
    let (operation, cancel_rx, preempted) = app.control.begin_with_lease(
        app,
        BeginLease {
            kind: OperationKind::ComfyStop,
            group: "comfy",
            stops: Vec::new(),
            initial_phase: OperationPhase::StoppingComfy,
            warning: None,
            key,
            preempt_lease,
            ignition_guard: IgnitionGuard::None,
        },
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
    let plan = Plan::Stop(PlannedStop {
        comfy: true,
        ..PlannedStop::default()
    });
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
    let mut guard_nodes = if !flare_running {
        saved.nodes.clone()
    } else {
        Vec::new()
    };
    if !comfy_ready && (!guard_nodes.is_empty() || flare_running) {
        let local = crate::sys::hostname_short();
        if !guard_nodes.iter().any(|n| n.eq_ignore_ascii_case(&local)) {
            guard_nodes.push(local);
        }
    }
    let (operation, cancel_rx, _) = app.control.begin_with_lease(
        app,
        BeginLease {
            kind: OperationKind::FullStart,
            group: &target,
            stops: Vec::new(),
            initial_phase,
            warning,
            key,
            preempt_lease: false,
            ignition_guard: IgnitionGuard::for_nodes(&guard_nodes),
        },
    )?;
    let plan = Plan::Start(StartSpec {
        nodes: saved.nodes.clone(),
        start_flare: !flare_running,
        custom_run_args: None,
        start_comfy_after: !comfy_ready,
    });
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

    let snap = crate::workload::snapshot_live(app, true)
        .await
        .map_err(|error| Refusal::State(format!("cannot list the groups: {error}")))?;
    if !snap.unreachable_nodes.is_empty() {
        return Err(Refusal::State(format!(
            "cannot verify idle state while node(s) are unreachable: {}",
            snap.unreachable_nodes.join(", ")
        )));
    }
    let active_workloads = snap.active_traffic_reasons();
    if !active_workloads.is_empty() {
        return Err(Refusal::FleetActive(active_workloads));
    }
    if !snap.has_any_stoppable_or_group() {
        return Ok(FleetDownOutcome::AlreadyIdle);
    }

    let running_groups = snap.all_group_names();
    // Use a short non-forced graceful drain as defense-in-depth in case a direct `:7777` request
    // lands between the final idle check and `stop_group`.
    let planned_stop = PlannedStop {
        groups: running_groups.clone(),
        services: snap.stoppable_services,
        comfy: snap.comfy_running,
        drain: Some(DrainPolicy {
            timeout: Duration::from_secs(5),
            force_after_drain: false,
        }),
    };
    let stopping_services = planned_stop.service_ids();
    let initial_phase = if planned_stop.comfy {
        OperationPhase::StoppingComfy
    } else if !planned_stop.services.is_empty() {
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
    tokio::spawn(carry(
        app.clone(),
        operation.clone(),
        Plan::Stop(planned_stop),
        cancel_rx,
    ));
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
    let (operation, cancel_rx, _) = app.control.begin_with_lease(
        app,
        BeginLease {
            kind: OperationKind::FullStop,
            group: &label,
            stops: running_groups,
            initial_phase,
            warning: None,
            key,
            preempt_lease: false,
            ignition_guard: IgnitionGuard::None,
        },
    )?;
    let plan = Plan::Stop(PlannedStop {
        groups: operation.stops.clone(),
        comfy: comfy_running,
        drain: DrainPolicy::from_opts(opts),
        ..PlannedStop::default()
    });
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
    let mut guard_nodes = saved.nodes.clone();
    if !guard_nodes.is_empty() {
        let local = crate::sys::hostname_short();
        if !guard_nodes.iter().any(|n| n.eq_ignore_ascii_case(&local)) {
            guard_nodes.push(local);
        }
    }
    let (operation, cancel_rx, _) = app.control.begin_with_lease(
        app,
        BeginLease {
            kind: OperationKind::FullRestart,
            group: &target,
            stops: running_groups,
            initial_phase,
            warning,
            key,
            preempt_lease: false,
            ignition_guard: IgnitionGuard::for_nodes(&guard_nodes),
        },
    )?;
    let plan = Plan::Full {
        stop: PlannedStop {
            groups: operation.stops.clone(),
            comfy: comfy_running,
            drain: DrainPolicy::from_opts(opts),
            ..PlannedStop::default()
        },
        start: StartSpec {
            nodes: saved.nodes.clone(),
            start_flare: true,
            custom_run_args: None,
            start_comfy_after: true,
        },
    };
    tokio::spawn(carry(app.clone(), operation.clone(), plan, cancel_rx));
    Ok(operation)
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
    let (operation, cancel_rx, _) = app.control.begin_with_lease(
        app,
        BeginLease {
            kind: OperationKind::Launch,
            group: &label,
            stops: Vec::new(),
            initial_phase,
            warning,
            key,
            preempt_lease: false,
            ignition_guard: IgnitionGuard::for_nodes(&built.nodes),
        },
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
    let plan = Plan::Start(StartSpec {
        nodes: built.nodes,
        start_flare: true,
        custom_run_args: Some(built.args),
        start_comfy_after: false,
    });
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
    let (operation, cancel_rx, _) = app.control.begin_with_lease(
        app,
        BeginLease {
            kind: OperationKind::Purge,
            group: "cluster",
            stops: Vec::new(),
            initial_phase: OperationPhase::Preparing,
            warning: None,
            key,
            preempt_lease: false,
            ignition_guard: IgnitionGuard::for_nodes(&nodes),
        },
    )?;
    let plan = Plan::Purge { nodes };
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
    app.store.prune_persisted_group(name);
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
