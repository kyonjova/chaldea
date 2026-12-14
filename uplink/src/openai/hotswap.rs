use super::*;

/// Pre-normalized, non-empty allowlist and alias map resolved once per request.
pub(super) struct HotswapPolicy {
    pub(super) allowed: BTreeSet<String>,
    pub(super) model_map: BTreeMap<String, String>,
}

impl HotswapPolicy {
    pub(super) fn resolve_for_app(app: &App) -> Option<Self> {
        let cfg = &app.config.openai.hotswap;
        if !cfg.enabled {
            return None;
        }
        let saved = app.store.saved_group_names();
        let allowed = cfg.effective_allowed_groups(saved.as_ref());
        if allowed.is_empty() {
            return None;
        }
        let model_map = cfg.normalized_model_map(&allowed);
        Some(Self { allowed, model_map })
    }

    /// Resolve `requested_model` via explicit `model_map` alias only.
    pub(super) fn alias_target(&self, requested_model: &str) -> Option<&str> {
        let trimmed = requested_model.trim();
        (!trimmed.is_empty())
            .then(|| self.model_map.get(trimmed).map(String::as_str))
            .flatten()
    }

    /// Resolve `requested_model` via `model_map` alias, allowlisted group name, or last-seen model ID.
    pub(super) fn resolve_target(&self, app: &App, requested_model: &str) -> Option<String> {
        let trimmed = requested_model.trim();
        if trimmed.is_empty() {
            return None;
        }
        if let Some(target) = self.model_map.get(trimmed) {
            return Some(target.clone());
        }
        if self.allowed.contains(trimmed) {
            return Some(trimmed.to_owned());
        }
        let known = app.store.known_group_models_for(&self.allowed);
        for group in &self.allowed {
            if let Some((known_model, _)) = known.get(group)
                && known_model == trimmed
            {
                return Some(group.clone());
            }
        }
        None
    }
}

/// Resolve the active hotswap policy, warming `Store::saved_groups` via one `app.ls().await`
/// call if `include_saved_groups = true` and no saved-group snapshot has been observed yet.
pub(super) async fn resolve_policy_warm(app: &App) -> Option<HotswapPolicy> {
    let cfg = &app.config.openai.hotswap;
    if !cfg.enabled {
        return None;
    }
    if cfg.include_saved_groups && app.store.saved_group_names().is_none() {
        let _ = app.ls().await;
    }
    HotswapPolicy::resolve_for_app(app)
}

#[derive(Clone, Debug)]
pub(super) struct DormantHotswapEntry {
    pub(super) id: String,
    pub(super) group: String,
    pub(super) model_meta: Option<ModelMetadata>,
}

/// Collect dormant hotswappable model IDs (not already live in `live_models`) for `/v1/models`
/// and `/model/info` discovery.
pub(super) fn collect_dormant_hotswap_entries(
    app: &App,
    policy: &HotswapPolicy,
    targets: &[RouteTarget],
    live_models: &BTreeSet<String>,
) -> Vec<DormantHotswapEntry> {
    let live_groups: BTreeSet<&str> = targets.iter().map(|t| t.group.as_str()).collect();
    let known = app.store.known_group_models_for(&policy.allowed);

    let mut entries: BTreeMap<String, DormantHotswapEntry> = BTreeMap::new();
    let mut mapped_groups: BTreeSet<String> = BTreeSet::new();

    for (alias, group) in &policy.model_map {
        mapped_groups.insert(group.clone());
        if live_models.contains(alias) || live_groups.contains(group.as_str()) {
            continue;
        }
        let model_meta = known.get(group).and_then(|(_, m)| m.clone());
        entries.insert(
            alias.clone(),
            DormantHotswapEntry {
                id: alias.clone(),
                group: group.clone(),
                model_meta,
            },
        );
    }

    for group in &policy.allowed {
        if live_groups.contains(group.as_str()) {
            continue;
        }
        if let Some((known_model, meta)) = known.get(group) {
            if !live_models.contains(known_model) && !entries.contains_key(known_model) {
                entries.insert(
                    known_model.clone(),
                    DormantHotswapEntry {
                        id: known_model.clone(),
                        group: group.clone(),
                        model_meta: meta.clone(),
                    },
                );
            }
        } else if !mapped_groups.contains(group)
            && !live_models.contains(group)
            && !entries.contains_key(group)
        {
            entries.insert(
                group.clone(),
                DormantHotswapEntry {
                    id: group.clone(),
                    group: group.clone(),
                    model_meta: None,
                },
            );
        }
    }

    entries.into_values().collect()
}

pub(super) fn openai_error_retry_after(
    status: StatusCode,
    err_type: &str,
    code: &str,
    message: impl Into<String>,
    retry_after_secs: u64,
) -> Response {
    let mut resp = openai_error(status, err_type, code, message);
    if let Ok(hv) = HeaderValue::from_str(&retry_after_secs.max(1).to_string()) {
        resp.headers_mut().insert(header::RETRY_AFTER, hv);
    }
    resp
}

pub(super) async fn ensure_hotswapped_group(
    app: &Arc<App>,
    target_group: &str,
    requested_model: &str,
) -> Result<(), Box<Response>> {
    let cfg = &app.config.openai.hotswap;
    if app.ups.is_outage_blocking() {
        app.openai.hotswaps_rejected.fetch_add(1, Ordering::Relaxed);
        return Err(Box::new(openai_error_retry_after(
            StatusCode::SERVICE_UNAVAILABLE,
            "server_error",
            "hotswap_ups_outage",
            format!(
                "Cannot hotswap to '{target_group}' while UPS is on battery or an outage action is active"
            ),
            60,
        )));
    }
    if app.quiet_hours.is_blocking_launches() {
        app.openai.hotswaps_rejected.fetch_add(1, Ordering::Relaxed);
        return Err(Box::new(openai_error_retry_after(
            StatusCode::SERVICE_UNAVAILABLE,
            "server_error",
            "hotswap_quiet_hours",
            format!(
                "Cannot hotswap to '{target_group}' during an active Quiet Hours window (snooze Quiet Hours to override)"
            ),
            60,
        )));
    }

    let max_waiters = cfg.max_waiters.max(1);
    let swap_timeout = cfg.effective_swap_timeout();

    let (mut done_rx, _waiter_guard) = {
        let mut slot = app
            .openai
            .in_flight_swap
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some(active) = slot.as_ref() {
            if active.target_group == target_group {
                let reserved = active
                    .waiters
                    .try_update(Ordering::AcqRel, Ordering::Acquire, |cur| {
                        (cur < max_waiters).then_some(cur + 1)
                    })
                    .is_ok();
                if !reserved {
                    app.openai.hotswaps_rejected.fetch_add(1, Ordering::Relaxed);
                    return Err(Box::new(openai_error_retry_after(
                        StatusCode::SERVICE_UNAVAILABLE,
                        "server_error",
                        "hotswap_queue_full",
                        format!(
                            "Hotswap to '{target_group}' already has {max_waiters} waiting callers; retry shortly"
                        ),
                        10,
                    )));
                }
                app.openai
                    .hotswaps_coalesced
                    .fetch_add(1, Ordering::Relaxed);
                (
                    active.done_rx.clone(),
                    Some(WaiterGuard(active.waiters.clone())),
                )
            } else {
                let other = active.target_group.clone();
                app.openai.hotswaps_rejected.fetch_add(1, Ordering::Relaxed);
                return Err(Box::new(openai_error_retry_after(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "server_error",
                    "hotswap_conflict",
                    format!(
                        "Another on-demand hotswap to '{other}' is already in progress; retry after it completes"
                    ),
                    15,
                )));
            }
        } else {
            // Re-check live targets inside the lock in case a swap just finished moments ago.
            let fresh_targets = collect_targets(app);
            if fresh_targets.iter().any(|t| t.group == target_group) {
                return Ok(());
            }

            if cfg.min_dwell_seconds > 0
                && let Some(last) = app
                    .openai
                    .last_swap
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .as_ref()
                && last.group != target_group
                && fresh_targets.iter().any(|t| t.group == last.group)
            {
                let elapsed = last.completed_at.elapsed().as_secs();
                if elapsed < cfg.min_dwell_seconds {
                    let remaining = (cfg.min_dwell_seconds - elapsed).max(1);
                    app.openai.hotswaps_rejected.fetch_add(1, Ordering::Relaxed);
                    return Err(Box::new(openai_error_retry_after(
                        StatusCode::SERVICE_UNAVAILABLE,
                        "server_error",
                        "hotswap_cooldown",
                        format!(
                            "Group '{}' is within its {}s hotswap dwell cooldown ({remaining}s remaining)",
                            last.group, cfg.min_dwell_seconds
                        ),
                        remaining,
                    )));
                }
            }

            // FleetLease and running-operation enforcement lives in `control::switch`
            // (`begin_with_lease_inner`), so refusal classification is unified with no TOCTOU race.
            let (done_tx, done_rx) = watch::channel(None);
            let waiters = Arc::new(AtomicUsize::new(0));
            *slot = Some(InFlightSwap {
                target_group: target_group.to_owned(),
                started_at_ms: now_millis(),
                reason: "request",
                done_rx: done_rx.clone(),
                waiters,
            });
            let guard = InFlightSwapGuard {
                slot: app.openai.in_flight_swap.clone(),
                done_tx,
                finished: false,
            };
            let app_bg = app.clone();
            let group_bg = target_group.to_owned();
            let model_bg = requested_model.to_owned();
            tokio::spawn(async move {
                run_hotswap_task(
                    app_bg,
                    group_bg,
                    Some(model_bg),
                    "request",
                    "openai-hotswap",
                    guard,
                )
                .await;
            });
            (done_rx, None)
        }
    };

    match tokio::time::timeout(swap_timeout, done_rx.wait_for(|v| v.is_some())).await {
        Ok(Ok(val)) => match val.clone() {
            Some(SwapOutcome::Ready) => Ok(()),
            Some(SwapOutcome::Busy {
                message,
                retry_after,
            }) => Err(Box::new(openai_error_retry_after(
                StatusCode::SERVICE_UNAVAILABLE,
                "server_error",
                "hotswap_busy",
                message,
                retry_after,
            ))),
            Some(SwapOutcome::TimedOut(message)) => Err(Box::new(openai_error_retry_after(
                StatusCode::GATEWAY_TIMEOUT,
                "server_error",
                "hotswap_timeout",
                message,
                15,
            ))),
            Some(SwapOutcome::Failed(message)) => Err(Box::new(openai_error_retry_after(
                StatusCode::SERVICE_UNAVAILABLE,
                "server_error",
                "hotswap_failed",
                message,
                15,
            ))),
            None => Err(Box::new(openai_error_retry_after(
                StatusCode::SERVICE_UNAVAILABLE,
                "server_error",
                "hotswap_failed",
                format!("Hotswap to '{target_group}' ended without an outcome"),
                15,
            ))),
        },
        Ok(Err(_)) => Err(Box::new(openai_error_retry_after(
            StatusCode::SERVICE_UNAVAILABLE,
            "server_error",
            "hotswap_failed",
            format!("Hotswap coordinator channel closed for '{target_group}'"),
            15,
        ))),
        Err(_) => Err(Box::new(openai_error_retry_after(
            StatusCode::GATEWAY_TIMEOUT,
            "server_error",
            "hotswap_timeout",
            format!(
                "Timed out after {}s waiting for hotswap to '{target_group}'",
                swap_timeout.as_secs()
            ),
            15,
        ))),
    }
}

fn record_last_swap(app: &App, target_group: &str) {
    let completed_ms = now_millis();
    *app.openai
        .last_swap
        .lock()
        .unwrap_or_else(|e| e.into_inner()) = Some(LastSwapRecord {
        group: target_group.to_owned(),
        completed_at: Instant::now(),
        completed_at_ms: completed_ms,
    });
    app.openai.touch_activity();
    app.store.touch_group_activity(target_group, completed_ms);
}

async fn record_hotswap_audit(
    app: &App,
    trigger: &'static str,
    target_group: &str,
    requested_model: Option<&str>,
    operation_id: Option<u64>,
    outcome: &'static str,
    error: Option<&str>,
) {
    let mut entry = json!({
        "event": "openai_hotswap",
        "source": "openai-router",
        "trigger": trigger,
        "target_group": target_group,
        "requested_model": requested_model,
        "outcome": outcome,
    });
    if let Some(op_id) = operation_id {
        entry["operation_id"] = json!(op_id);
    }
    if let Some(err) = error {
        entry["error"] = json!(err);
    }
    app.record_audit("gateway", entry).await;
}

async fn wait_for_target_ready(app: &App, target_group: &str, ready_grace: Duration) -> bool {
    let ready_deadline = Instant::now() + ready_grace;
    loop {
        if collect_targets(app).iter().any(|t| t.group == target_group) {
            return true;
        }
        if Instant::now() >= ready_deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Follow a `control::switch` operation that outlived `swap_timeout_seconds` until it finishes
/// (bounded by `start_timeout_seconds`) so `last_swap`, `min_dwell_seconds`, and counters stay honest.
async fn watch_late_hotswap_completion(
    app: Arc<App>,
    op_id: u64,
    target_group: String,
    requested_model: Option<String>,
    trigger: &'static str,
    mut op_rx: tokio::sync::broadcast::Receiver<OperationEvent>,
) {
    let deadline = Instant::now() + Duration::from_secs(app.config.start_timeout_seconds.max(60));
    loop {
        let still_running = app.control.running().is_some_and(|op| op.id == op_id);
        if !still_running
            && let Some(snap) = app.control.snapshot()
            && snap.id == op_id
            && snap.state != OperationState::Running
        {
            finalize_late_hotswap(
                &app,
                op_id,
                &target_group,
                requested_model.as_deref(),
                trigger,
                snap.state,
                snap.error.as_deref(),
            )
            .await;
            return;
        }
        let now = Instant::now();
        if now >= deadline {
            return;
        }
        let step = Duration::from_secs(5).min(deadline - now);
        match tokio::time::timeout(step, op_rx.recv()).await {
            Ok(Ok(OperationEvent::State(ev)))
                if ev.id == op_id && ev.state != OperationState::Running =>
            {
                finalize_late_hotswap(
                    &app,
                    op_id,
                    &target_group,
                    requested_model.as_deref(),
                    trigger,
                    ev.state,
                    ev.error.as_deref(),
                )
                .await;
                return;
            }
            _ => {}
        }
    }
}

async fn finalize_late_hotswap(
    app: &App,
    op_id: u64,
    target_group: &str,
    requested_model: Option<&str>,
    trigger: &'static str,
    state: OperationState,
    error: Option<&str>,
) {
    if state == OperationState::Succeeded {
        record_last_swap(app, target_group);
        app.openai
            .hotswaps_late_succeeded
            .fetch_add(1, Ordering::Relaxed);
        record_hotswap_audit(
            app,
            trigger,
            target_group,
            requested_model,
            Some(op_id),
            "late_succeeded",
            None,
        )
        .await;
    } else {
        app.openai.hotswaps_failed.fetch_add(1, Ordering::Relaxed);
        record_hotswap_audit(
            app,
            trigger,
            target_group,
            requested_model,
            Some(op_id),
            "failed_after_timeout",
            error,
        )
        .await;
    }
}

async fn run_hotswap_task(
    app: Arc<App>,
    target_group: String,
    requested_model: Option<String>,
    trigger: &'static str,
    op_requested_by: &'static str,
    guard: InFlightSwapGuard,
) {
    run_hotswap_task_with_grace(
        app,
        target_group,
        requested_model,
        trigger,
        op_requested_by,
        HOTSWAP_READY_GRACE,
        guard,
    )
    .await;
}

pub(super) async fn run_hotswap_task_with_grace(
    app: Arc<App>,
    target_group: String,
    requested_model: Option<String>,
    trigger: &'static str,
    op_requested_by: &'static str,
    ready_grace: Duration,
    guard: InFlightSwapGuard,
) {
    let cfg = &app.config.openai.hotswap;
    let swap_timeout = cfg.effective_swap_timeout();
    let opts = StopDrain {
        force: false,
        drain: cfg.drain_timeout_seconds > 0,
        drain_timeout_seconds: Some(cfg.drain_timeout_seconds),
    };

    let mut op_rx = app.control.subscribe();
    let op = match control::switch(&app, &target_group, op_requested_by, opts).await {
        Ok(op) => op,
        Err(Refusal::AlreadyRunning(_)) => {
            // Target group is already running (e.g. just started externally) but its URL had not
            // yet appeared in `collect_targets`: wait briefly for readiness instead of failing.
            if wait_for_target_ready(&app, &target_group, ready_grace).await {
                guard.complete(SwapOutcome::Ready);
            } else {
                let msg = format!(
                    "Group '{target_group}' is already running but no routable endpoint appeared within {}s; retry shortly",
                    ready_grace.as_secs()
                );
                app.openai.hotswaps_rejected.fetch_add(1, Ordering::Relaxed);
                record_hotswap_audit(
                    &app,
                    trigger,
                    &target_group,
                    requested_model.as_deref(),
                    None,
                    "busy",
                    Some(&msg),
                )
                .await;
                guard.complete(SwapOutcome::Busy {
                    message: msg,
                    retry_after: 5,
                });
            }
            return;
        }
        Err(refusal) => {
            let (outcome, outcome_label) = match refusal {
                Refusal::Busy(op) => (
                    SwapOutcome::Busy {
                        message: format!(
                            "Another cluster operation ('{}' on '{}') is already running",
                            op.kind, op.group
                        ),
                        retry_after: 15,
                    },
                    "busy",
                ),
                Refusal::Active {
                    group,
                    active,
                    pending,
                } => (
                    SwapOutcome::Busy {
                        message: format!(
                            "Conflicting group '{group}' still has {active} active and {pending} pending requests"
                        ),
                        retry_after: 10,
                    },
                    "busy",
                ),
                Refusal::ComfyBusy { running, pending } => (
                    SwapOutcome::Busy {
                        message: format!(
                            "ComfyUI still has {running} running and {pending} pending workflows"
                        ),
                        retry_after: 15,
                    },
                    "busy",
                ),
                Refusal::ServiceBusy {
                    service,
                    running,
                    pending,
                } => (
                    SwapOutcome::Busy {
                        message: format!(
                            "Service '{service}' still has {running} running and {pending} pending jobs"
                        ),
                        retry_after: 15,
                    },
                    "busy",
                ),
                Refusal::FleetBusy { owner, reason } => (
                    SwapOutcome::Busy {
                        message: format!(
                            "Cannot hotswap to '{target_group}': fleet is busy: {owner} ({reason})"
                        ),
                        retry_after: 30,
                    },
                    "busy",
                ),
                Refusal::FleetActive(active) => (
                    SwapOutcome::Busy {
                        message: format!(
                            "Cannot hotswap to '{target_group}': active workloads: {}",
                            active.join(", ")
                        ),
                        retry_after: 15,
                    },
                    "busy",
                ),
                Refusal::AlreadyRunning(_) => unreachable!("handled above"),
                Refusal::Unknown(msg)
                | Refusal::State(msg)
                | Refusal::NotConfigured(msg)
                | Refusal::BadRequest(msg) => (SwapOutcome::Failed(msg), "failed"),
                Refusal::Held { group, holders } => (
                    SwapOutcome::Failed(format!(
                        "Target group '{group}' nodes are held by {}",
                        holders.join(", ")
                    )),
                    "failed",
                ),
            };
            if outcome_label == "busy" {
                app.openai.hotswaps_rejected.fetch_add(1, Ordering::Relaxed);
            } else {
                app.openai.hotswaps_failed.fetch_add(1, Ordering::Relaxed);
            }
            record_hotswap_audit(
                &app,
                trigger,
                &target_group,
                requested_model.as_deref(),
                None,
                outcome_label,
                None,
            )
            .await;
            guard.complete(outcome);
            return;
        }
    };

    let op_id = op.id;
    let deadline = Instant::now() + swap_timeout;
    let final_state = loop {
        if let Some(snap) = app.control.snapshot()
            && snap.id == op_id
            && snap.state != OperationState::Running
        {
            break Ok(snap);
        }
        let now = Instant::now();
        if now >= deadline {
            break Err(format!(
                "hotswap operation #{op_id} for '{target_group}' did not finish within {}s",
                swap_timeout.as_secs()
            ));
        }
        let step = Duration::from_millis(250).min(deadline - now);
        match tokio::time::timeout(step, op_rx.recv()).await {
            Ok(Ok(OperationEvent::State(ev)))
                if ev.id == op_id && ev.state != OperationState::Running =>
            {
                break Ok(*ev);
            }
            _ => {}
        }
    };

    match final_state {
        Ok(done) if done.state == OperationState::Succeeded => {
            // The group is now loaded on the GPUs: record `last_swap` immediately so
            // `min_dwell_seconds` protects it even if URL discovery outlasts `ready_grace`.
            record_last_swap(&app, &target_group);
            if wait_for_target_ready(&app, &target_group, ready_grace).await {
                app.openai
                    .hotswaps_succeeded
                    .fetch_add(1, Ordering::Relaxed);
                record_hotswap_audit(
                    &app,
                    trigger,
                    &target_group,
                    requested_model.as_deref(),
                    Some(op_id),
                    "succeeded",
                    None,
                )
                .await;
                guard.complete(SwapOutcome::Ready);
            } else {
                let msg = format!(
                    "Hotswap operation #{op_id} succeeded for '{target_group}', but no routable endpoint appeared within {}s",
                    ready_grace.as_secs()
                );
                app.openai.hotswaps_failed.fetch_add(1, Ordering::Relaxed);
                record_hotswap_audit(
                    &app,
                    trigger,
                    &target_group,
                    requested_model.as_deref(),
                    Some(op_id),
                    "failed",
                    Some(&msg),
                )
                .await;
                guard.complete(SwapOutcome::Failed(msg));
            }
        }
        Ok(done) => {
            let msg = done.error.unwrap_or_else(|| {
                format!("hotswap operation #{op_id} ended with {:?}", done.state)
            });
            if done.drain_timed_out {
                app.openai.hotswaps_rejected.fetch_add(1, Ordering::Relaxed);
                record_hotswap_audit(
                    &app,
                    trigger,
                    &target_group,
                    requested_model.as_deref(),
                    Some(op_id),
                    "busy",
                    Some(&msg),
                )
                .await;
                guard.complete(SwapOutcome::Busy {
                    message: msg,
                    retry_after: 15,
                });
            } else {
                app.openai.hotswaps_failed.fetch_add(1, Ordering::Relaxed);
                record_hotswap_audit(
                    &app,
                    trigger,
                    &target_group,
                    requested_model.as_deref(),
                    Some(op_id),
                    "failed",
                    Some(&msg),
                )
                .await;
                guard.complete(SwapOutcome::Failed(msg));
            }
        }
        Err(msg) => {
            app.openai
                .hotswaps_timed_out
                .fetch_add(1, Ordering::Relaxed);
            record_hotswap_audit(
                &app,
                trigger,
                &target_group,
                requested_model.as_deref(),
                Some(op_id),
                "timeout",
                Some(&msg),
            )
            .await;
            let app_late = app.clone();
            let group_late = target_group.clone();
            let model_late = requested_model.clone();
            tokio::spawn(async move {
                watch_late_hotswap_completion(
                    app_late, op_id, group_late, model_late, trigger, op_rx,
                )
                .await;
            });
            guard.complete(SwapOutcome::TimedOut(msg));
        }
    }
}

/// Diagnostic / unit-test outcome of a single `idle_return_tick` evaluation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum IdleReturnTickOutcome {
    Disabled,
    AlreadyServing,
    ActiveTraffic,
    Blocked,
    SwapInFlight,
    NotIdleYet,
    Triggered,
}

/// Evaluate one tick of the `[openai.hotswap].idle_return_group` watchdog.
pub(crate) async fn idle_return_tick(app: &Arc<App>, now_ms: u64) -> IdleReturnTickOutcome {
    let cfg = &app.config.openai.hotswap;
    if app.config.openai.enabled
        && cfg.enabled
        && cfg.include_saved_groups
        && app.store.saved_group_names().is_none()
    {
        let _ = app.ls().await;
    }
    let saved = app.store.saved_group_names();
    let Some(idle_group) = app
        .config
        .openai
        .enabled
        .then(|| cfg.effective_idle_return_group_with_saved(saved.as_ref()))
        .flatten()
    else {
        return IdleReturnTickOutcome::Disabled;
    };

    let targets = collect_targets(app);
    if targets.iter().any(|t| t.group == idle_group) {
        return IdleReturnTickOutcome::AlreadyServing;
    }

    if app.openai.active_streams.load(Ordering::Relaxed) > 0
        || app.store.total_active_requests() > 0
    {
        app.openai.last_activity_ms.store(now_ms, Ordering::Relaxed);
        return IdleReturnTickOutcome::ActiveTraffic;
    }

    if app.ups.is_outage_blocking()
        || app.quiet_hours.is_blocking_launches()
        || app.control.running().is_some()
        || app.fleet_lease.current().is_some()
    {
        return IdleReturnTickOutcome::Blocked;
    }

    let mut slot = app
        .openai
        .in_flight_swap
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    if slot.is_some() {
        return IdleReturnTickOutcome::SwapInFlight;
    }

    if cfg.min_dwell_seconds > 0
        && let Some(last) = app
            .openai
            .last_swap
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
        && last.group != idle_group
        && targets.iter().any(|t| t.group == last.group)
        && last.completed_at.elapsed().as_secs() < cfg.min_dwell_seconds
    {
        return IdleReturnTickOutcome::NotIdleYet;
    }

    let last_act = app.openai.last_activity_ms.load(Ordering::Relaxed);
    let idle_ms = now_ms.saturating_sub(last_act);
    if idle_ms < cfg.idle_return_seconds.saturating_mul(1000) {
        return IdleReturnTickOutcome::NotIdleYet;
    }

    // Stamp activity before launching so a failing `idle_return_group` backs off for another
    // `idle_return_seconds` instead of tight-looping every 15s.
    app.openai.last_activity_ms.store(now_ms, Ordering::Relaxed);

    let (done_tx, done_rx) = watch::channel(None);
    let waiters = Arc::new(AtomicUsize::new(0));
    *slot = Some(InFlightSwap {
        target_group: idle_group.to_owned(),
        started_at_ms: now_ms,
        reason: "idle_return",
        done_rx,
        waiters,
    });
    let guard = InFlightSwapGuard {
        slot: app.openai.in_flight_swap.clone(),
        done_tx,
        finished: false,
    };
    drop(slot);

    app.openai
        .idle_returns_total
        .fetch_add(1, Ordering::Relaxed);
    let app_bg = app.clone();
    let group_bg = idle_group.to_owned();
    tokio::spawn(async move {
        run_hotswap_task(
            app_bg,
            group_bg,
            None,
            "idle_return",
            "openai-hotswap-idle",
            guard,
        )
        .await;
    });
    IdleReturnTickOutcome::Triggered
}

/// Supervised background loop that restores `[openai.hotswap].idle_return_group` after
/// `idle_return_seconds` of zero router and Flare inference activity.
pub async fn run_idle_return_watchdog(app: Arc<App>) {
    loop {
        tokio::time::sleep(IDLE_WATCHDOG_TICK).await;
        let _ = idle_return_tick(&app, now_millis()).await;
    }
}
