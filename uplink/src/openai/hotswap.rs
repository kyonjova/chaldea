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

const SAVED_GROUPS_TTL: Duration = Duration::from_secs(15);

fn stop_drain(cfg: &crate::config::OpenAiHotswapConfig) -> StopDrain {
    StopDrain {
        force: false,
        drain: cfg.drain_timeout_seconds > 0,
        drain_timeout_seconds: Some(cfg.drain_timeout_seconds),
    }
}

/// Refresh `Store::saved_groups` via `app.ls()` when `include_saved_groups = true` and the cached
/// snapshot is cold, invalidated (after `launch`/`rm`), or older than `SAVED_GROUPS_TTL`.
pub async fn ensure_saved_groups_fresh(app: &App) {
    let cfg = &app.config.openai.hotswap;
    if cfg.include_saved_groups
        && app
            .store
            .saved_groups_age()
            .is_none_or(|age| age >= SAVED_GROUPS_TTL)
    {
        let _ = app.ls().await;
    }
}

/// Resolve the active hotswap policy, refreshing `Store::saved_groups` when stale or cold.
pub(super) async fn resolve_policy_warm(app: &App) -> Option<HotswapPolicy> {
    if !app.config.openai.hotswap.enabled {
        return None;
    }
    ensure_saved_groups_fresh(app).await;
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

#[derive(Clone, Debug, PartialEq, Eq)]
enum WakeOutcome {
    Awake,
    Busy { message: String, retry_after: u64 },
    TimedOut(String),
    Failed(String),
}

struct InFlightWake {
    done_rx: watch::Receiver<Option<WakeOutcome>>,
    waiters: Arc<AtomicUsize>,
}

/// Bounded per-group single-flight wake coordinator for `[openai.hotswap].wake_sleeping_groups`.
/// Never locked across `.await`.
#[derive(Default)]
pub(super) struct WakeCoordinator {
    in_flight: Arc<Mutex<HashMap<String, InFlightWake>>>,
}

impl WakeCoordinator {
    pub(super) fn has_in_flight(&self) -> bool {
        !self
            .in_flight
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_empty()
    }

    #[cfg(test)]
    pub(super) fn insert_pending_for_test(&self, group: &str) {
        let (_tx, done_rx) = watch::channel(None);
        self.in_flight
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(
                group.to_owned(),
                InFlightWake {
                    done_rx,
                    waiters: Arc::new(AtomicUsize::new(0)),
                },
            );
    }

    #[cfg(test)]
    pub(super) fn remove_for_test(&self, group: &str) {
        self.in_flight
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(group);
    }
}

struct InFlightWakeGuard {
    map: Arc<Mutex<HashMap<String, InFlightWake>>>,
    group: String,
    done_tx: watch::Sender<Option<WakeOutcome>>,
    finished: bool,
}

impl InFlightWakeGuard {
    fn complete(mut self, outcome: WakeOutcome) {
        self.finished = true;
        self.map
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&self.group);
        let _ = self.done_tx.send(Some(outcome));
    }
}

impl Drop for InFlightWakeGuard {
    fn drop(&mut self) {
        if !self.finished {
            self.map
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .remove(&self.group);
            let _ = self.done_tx.send(Some(WakeOutcome::Failed(
                "on-demand wake task aborted unexpectedly".to_owned(),
            )));
        }
    }
}

/// If `[openai.hotswap].wake_sleeping_groups` is enabled and `target_group` is currently
/// sleeping, wake it once via `control::wake` while coalescing concurrent callers for the same
/// group and enforcing UPS, Quiet Hours, `max_waiters`, and `FleetLease` guards.
pub(super) async fn ensure_group_awake(
    app: &Arc<App>,
    target_group: &str,
    caller: HotswapCaller,
) -> Result<(), Box<Response>> {
    let cfg = &app.config.openai.hotswap;
    if !cfg.wake_sleeping_groups {
        return Ok(());
    }
    if !collect_targets(app)
        .iter()
        .any(|t| t.group == target_group && t.sleeping)
    {
        return Ok(());
    }

    if app.ups.is_outage_blocking() {
        app.openai.hotswaps_rejected.fetch_add(1, Ordering::Relaxed);
        return Err(Box::new(openai_error_retry_after(
            StatusCode::SERVICE_UNAVAILABLE,
            "server_error",
            "hotswap_ups_outage",
            format!(
                "Cannot wake sleeping group '{target_group}' while UPS is on battery or an outage action is active"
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
                "Cannot wake sleeping group '{target_group}' during an active Quiet Hours window (snooze Quiet Hours to override)"
            ),
            60,
        )));
    }

    let max_waiters = cfg.max_waiters.max(1);
    let wake_timeout = cfg.effective_swap_timeout();

    let (mut done_rx, _waiter_guard) = {
        let mut map = app
            .openai
            .wake_coordinator
            .in_flight
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some(active) = map.get(target_group) {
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
                        "Wake for '{target_group}' already has {max_waiters} waiting callers; retry shortly"
                    ),
                    5,
                )));
            }
            app.openai.wakes_coalesced.fetch_add(1, Ordering::Relaxed);
            tracing::info!(
                target_group = %target_group,
                client_ip = caller.client_ip.as_deref().unwrap_or("-"),
                forwarded_for = caller.forwarded_for.as_deref().unwrap_or("-"),
                user_agent = caller.user_agent.as_deref().unwrap_or("-"),
                path = caller.path.as_deref().unwrap_or("-"),
                "openai wake coalesced onto in-flight wake"
            );
            (
                active.done_rx.clone(),
                Some(WaiterGuard(active.waiters.clone())),
            )
        } else {
            // Re-check inside lock in case a wake just finished moments ago.
            if !collect_targets(app)
                .iter()
                .any(|t| t.group == target_group && t.sleeping)
            {
                return Ok(());
            }
            let (done_tx, done_rx) = watch::channel(None);
            let waiters = Arc::new(AtomicUsize::new(0));
            map.insert(
                target_group.to_owned(),
                InFlightWake {
                    done_rx: done_rx.clone(),
                    waiters,
                },
            );
            let guard = InFlightWakeGuard {
                map: app.openai.wake_coordinator.in_flight.clone(),
                group: target_group.to_owned(),
                done_tx,
                finished: false,
            };
            let app_bg = app.clone();
            let group_bg = target_group.to_owned();
            tracing::info!(
                target_group = %target_group,
                client_ip = caller.client_ip.as_deref().unwrap_or("-"),
                forwarded_for = caller.forwarded_for.as_deref().unwrap_or("-"),
                user_agent = caller.user_agent.as_deref().unwrap_or("-"),
                path = caller.path.as_deref().unwrap_or("-"),
                "openai wake requested for sleeping group"
            );
            tokio::spawn(async move {
                run_wake_task(app_bg, group_bg, caller, guard).await;
            });
            (done_rx, None)
        }
    };

    match tokio::time::timeout(wake_timeout, done_rx.wait_for(|v| v.is_some())).await {
        Ok(Ok(val)) => match val.clone() {
            Some(WakeOutcome::Awake) => Ok(()),
            Some(WakeOutcome::Busy {
                message,
                retry_after,
            }) => Err(Box::new(openai_error_retry_after(
                StatusCode::SERVICE_UNAVAILABLE,
                "server_error",
                "hotswap_busy",
                message,
                retry_after,
            ))),
            Some(WakeOutcome::TimedOut(message)) => Err(Box::new(openai_error_retry_after(
                StatusCode::GATEWAY_TIMEOUT,
                "server_error",
                "hotswap_timeout",
                message,
                15,
            ))),
            Some(WakeOutcome::Failed(message)) => Err(Box::new(openai_error_retry_after(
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
                format!("Wake for '{target_group}' ended without an outcome"),
                15,
            ))),
        },
        Ok(Err(_)) => Err(Box::new(openai_error_retry_after(
            StatusCode::SERVICE_UNAVAILABLE,
            "server_error",
            "hotswap_failed",
            format!("Wake coordinator channel closed for '{target_group}'"),
            15,
        ))),
        Err(_) => Err(Box::new(openai_error_retry_after(
            StatusCode::GATEWAY_TIMEOUT,
            "server_error",
            "hotswap_timeout",
            format!(
                "Timed out after {}s waiting for wake of '{target_group}'",
                wake_timeout.as_secs()
            ),
            15,
        ))),
    }
}

async fn record_wake_audit(
    app: &App,
    target_group: &str,
    operation_id: Option<u64>,
    outcome: &'static str,
    error: Option<&str>,
    caller: &HotswapCaller,
) {
    let mut entry = json!({
        "event": "openai_wake",
        "source": "openai-router",
        "target_group": target_group,
        "outcome": outcome,
    });
    if let Some(op_id) = operation_id {
        entry["operation_id"] = json!(op_id);
    }
    if let Some(err) = error {
        entry["error"] = json!(err);
    }
    if let Some(ref ip) = caller.client_ip {
        entry["client_ip"] = json!(ip);
    }
    if let Some(ref fwd) = caller.forwarded_for {
        entry["forwarded_for"] = json!(fwd);
    }
    if let Some(ref ua) = caller.user_agent {
        entry["user_agent"] = json!(ua);
    }
    if let Some(ref path) = caller.path {
        entry["path"] = json!(path);
    }
    app.record_audit("gateway", entry).await;
}

async fn run_wake_task(
    app: Arc<App>,
    target_group: String,
    caller: HotswapCaller,
    guard: InFlightWakeGuard,
) {
    let wake_timeout = app.config.openai.hotswap.effective_swap_timeout();
    let deadline = Instant::now() + wake_timeout;
    let mut op_rx = app.control.subscribe();

    let op = match control::wake(&app, &target_group, "openai-wake").await {
        Ok(op) => op,
        Err(Refusal::Busy(op))
            if op.kind == crate::control::OperationKind::Wake && op.group == target_group =>
        {
            *op
        }
        Err(Refusal::State(msg)) if msg.ends_with("is not sleeping") => {
            app.store.clear_group_sleeping(&target_group);
            app.store.touch_group_activity(&target_group);
            app.openai.touch_activity();
            record_wake_audit(&app, &target_group, None, "already_awake", None, &caller).await;
            guard.complete(WakeOutcome::Awake);
            return;
        }
        Err(refusal) => {
            let (outcome, outcome_label, err_text) = match refusal {
                Refusal::Busy(op) => {
                    let msg = format!(
                        "Another cluster operation ('{}' on '{}') is already running",
                        op.kind, op.group
                    );
                    (
                        WakeOutcome::Busy {
                            message: msg.clone(),
                            retry_after: 15,
                        },
                        "busy",
                        msg,
                    )
                }
                Refusal::FleetBusy { owner, reason } => {
                    let msg = format!(
                        "Cannot wake sleeping group '{target_group}': fleet is busy: {owner} ({reason})"
                    );
                    (
                        WakeOutcome::Busy {
                            message: msg.clone(),
                            retry_after: 30,
                        },
                        "busy",
                        msg,
                    )
                }
                Refusal::FleetActive(active) => {
                    let msg = format!(
                        "Cannot wake sleeping group '{target_group}': active workloads: {}",
                        active.join(", ")
                    );
                    (
                        WakeOutcome::Busy {
                            message: msg.clone(),
                            retry_after: 15,
                        },
                        "busy",
                        msg,
                    )
                }
                other => {
                    let msg = format!("Cannot wake sleeping group '{target_group}': {other:?}");
                    (WakeOutcome::Failed(msg.clone()), "failed", msg)
                }
            };
            if outcome_label == "busy" {
                app.openai.hotswaps_rejected.fetch_add(1, Ordering::Relaxed);
            } else {
                app.openai.wakes_failed.fetch_add(1, Ordering::Relaxed);
            }
            record_wake_audit(
                &app,
                &target_group,
                None,
                outcome_label,
                Some(&err_text),
                &caller,
            )
            .await;
            guard.complete(outcome);
            return;
        }
    };

    let op_id = op.id;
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
                "wake operation #{op_id} for '{target_group}' did not finish within {}s",
                wake_timeout.as_secs()
            ));
        }
        let step = Duration::from_millis(100).min(deadline - now);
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
            app.store.clear_group_sleeping(&target_group);
            app.store.touch_group_activity(&target_group);
            app.openai.touch_activity();
            app.openai.wakes_succeeded.fetch_add(1, Ordering::Relaxed);
            record_wake_audit(&app, &target_group, Some(op_id), "succeeded", None, &caller).await;
            guard.complete(WakeOutcome::Awake);
        }
        Ok(done) => {
            let msg = done
                .error
                .unwrap_or_else(|| format!("wake operation #{op_id} ended with {:?}", done.state));
            app.openai.wakes_failed.fetch_add(1, Ordering::Relaxed);
            record_wake_audit(
                &app,
                &target_group,
                Some(op_id),
                "failed",
                Some(&msg),
                &caller,
            )
            .await;
            guard.complete(WakeOutcome::Failed(msg));
        }
        Err(msg) => {
            app.openai.wakes_failed.fetch_add(1, Ordering::Relaxed);
            record_wake_audit(
                &app,
                &target_group,
                Some(op_id),
                "timeout",
                Some(&msg),
                &caller,
            )
            .await;
            guard.complete(WakeOutcome::TimedOut(msg));
        }
    }
}

/// Request provenance attached to on-demand hotswaps so operators can trace which LAN client,
/// proxy, or gateway triggered a model load in `journalctl` and `audit.jsonl`.
#[derive(Clone, Debug, Default)]
pub(super) struct HotswapCaller {
    pub(super) client_ip: Option<String>,
    pub(super) forwarded_for: Option<String>,
    pub(super) user_agent: Option<String>,
    pub(super) path: Option<String>,
}

pub(super) async fn ensure_hotswapped_group(
    app: &Arc<App>,
    target_group: &str,
    requested_model: &str,
    caller: HotswapCaller,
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
                tracing::info!(
                    target_group = %target_group,
                    requested_model = %requested_model,
                    client_ip = caller.client_ip.as_deref().unwrap_or("-"),
                    forwarded_for = caller.forwarded_for.as_deref().unwrap_or("-"),
                    user_agent = caller.user_agent.as_deref().unwrap_or("-"),
                    path = caller.path.as_deref().unwrap_or("-"),
                    "openai hotswap coalesced onto in-flight swap"
                );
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
            tracing::info!(
                target_group = %target_group,
                requested_model = %requested_model,
                client_ip = caller.client_ip.as_deref().unwrap_or("-"),
                forwarded_for = caller.forwarded_for.as_deref().unwrap_or("-"),
                user_agent = caller.user_agent.as_deref().unwrap_or("-"),
                path = caller.path.as_deref().unwrap_or("-"),
                "openai hotswap requested"
            );
            tokio::spawn(async move {
                run_hotswap_task(
                    app_bg,
                    group_bg,
                    Some(model_bg),
                    "request",
                    "openai-hotswap",
                    Some(caller),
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
    app.store.touch_group_activity(target_group);
}

#[allow(clippy::too_many_arguments)]
async fn record_hotswap_audit(
    app: &App,
    trigger: &'static str,
    target_group: &str,
    requested_model: Option<&str>,
    operation_id: Option<u64>,
    outcome: &'static str,
    error: Option<&str>,
    caller: Option<&HotswapCaller>,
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
    if let Some(c) = caller {
        if let Some(ref ip) = c.client_ip {
            entry["client_ip"] = json!(ip);
        }
        if let Some(ref fwd) = c.forwarded_for {
            entry["forwarded_for"] = json!(fwd);
        }
        if let Some(ref ua) = c.user_agent {
            entry["user_agent"] = json!(ua);
        }
        if let Some(ref path) = c.path {
            entry["path"] = json!(path);
        }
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

async fn record_lru_evictions(
    app: &App,
    trigger: &'static str,
    target_group: &str,
    op_id: u64,
    evicted: &[String],
) {
    if evicted.is_empty() {
        return;
    }
    app.openai
        .lru_evictions_total
        .fetch_add(evicted.len() as u64, Ordering::Relaxed);
    for victim in evicted {
        app.record_audit(
            "gateway",
            json!({
                "event": "openai_lru_evict",
                "source": "openai-router",
                "trigger": trigger,
                "evicted_group": victim,
                "target_group": target_group,
                "operation_id": op_id,
            }),
        )
        .await;
    }
}

/// Follow a `control::switch` operation that outlived `swap_timeout_seconds` until it finishes
/// (bounded by `start_timeout_seconds`) so `last_swap`, `min_dwell_seconds`, and counters stay honest.
#[allow(clippy::too_many_arguments)]
async fn watch_late_hotswap_completion(
    app: Arc<App>,
    op_id: u64,
    target_group: String,
    requested_model: Option<String>,
    trigger: &'static str,
    evicted: Vec<String>,
    caller: Option<HotswapCaller>,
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
                &evicted,
                snap.state,
                snap.error.as_deref(),
                caller.as_ref(),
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
                    &evicted,
                    ev.state,
                    ev.error.as_deref(),
                    caller.as_ref(),
                )
                .await;
                return;
            }
            _ => {}
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn finalize_late_hotswap(
    app: &App,
    op_id: u64,
    target_group: &str,
    requested_model: Option<&str>,
    trigger: &'static str,
    evicted: &[String],
    state: OperationState,
    error: Option<&str>,
    caller: Option<&HotswapCaller>,
) {
    if state == OperationState::Succeeded {
        record_last_swap(app, target_group);
        record_lru_evictions(app, trigger, target_group, op_id, evicted).await;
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
            caller,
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
            caller,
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
    caller: Option<HotswapCaller>,
    guard: InFlightSwapGuard,
) {
    run_hotswap_task_with_grace(
        app,
        target_group,
        requested_model,
        trigger,
        op_requested_by,
        HOTSWAP_READY_GRACE,
        caller,
        guard,
    )
    .await;
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn run_hotswap_task_with_grace(
    app: Arc<App>,
    target_group: String,
    requested_model: Option<String>,
    trigger: &'static str,
    op_requested_by: &'static str,
    ready_grace: Duration,
    caller: Option<HotswapCaller>,
    guard: InFlightSwapGuard,
) {
    let cfg = &app.config.openai.hotswap;
    let swap_timeout = cfg.effective_swap_timeout();
    let deadline = Instant::now() + swap_timeout;
    let opts = stop_drain(cfg);

    // Optional multi-group LRU victim selection when `max_loaded_groups > 0` caps concurrent models
    // across disjoint Spark subsets. Evaluated against the single fresh `app.ls()` snapshot inside
    // `control::switch_with_extra_stops` so overlapping holders and LRU victims are checked for
    // busyness, drained, and stopped atomically under one `FleetLease` and one `Operation`.
    let mut op_rx = app.control.subscribe();
    let max_loaded = cfg.max_loaded_groups;
    let min_dwell_secs = cfg.min_dwell_seconds;
    let excluded = cfg.normalized_excluded_groups();
    let (op, lru_victims) = match control::switch_with_extra_stops(
        &app,
        &target_group,
        op_requested_by,
        opts,
        |ls| {
            if max_loaded == 0 {
                return Ok(Vec::new());
            }
            let last_swap_active_dwell = active_last_swap_dwell(&app, min_dwell_secs);
            let activity = app.store.running_groups_activity();
            select_lru_victims(
                ls,
                &target_group,
                max_loaded,
                Duration::from_secs(min_dwell_secs),
                &excluded,
                &activity,
                last_swap_active_dwell
                    .as_ref()
                    .map(|(g, rem)| (g.as_str(), *rem)),
                |g| app.openai.inflight_count(g),
            )
        },
    )
    .await
    {
        Ok(res) => res,
        Err(control::SwitchWithExtraError::Select((msg, retry_after))) => {
            app.openai.hotswaps_rejected.fetch_add(1, Ordering::Relaxed);
            record_hotswap_audit(
                &app,
                trigger,
                &target_group,
                requested_model.as_deref(),
                None,
                "busy",
                Some(&msg),
                caller.as_ref(),
            )
            .await;
            guard.complete(SwapOutcome::Busy {
                message: msg,
                retry_after,
            });
            return;
        }
        Err(control::SwitchWithExtraError::Refusal(Refusal::AlreadyRunning(_))) => {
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
                    caller.as_ref(),
                )
                .await;
                guard.complete(SwapOutcome::Busy {
                    message: msg,
                    retry_after: 5,
                });
            }
            return;
        }
        Err(control::SwitchWithExtraError::Refusal(refusal)) => {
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
                caller.as_ref(),
            )
            .await;
            guard.complete(outcome);
            return;
        }
    };

    let op_id = op.id;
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
            record_lru_evictions(&app, trigger, &target_group, op_id, &lru_victims).await;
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
                    caller.as_ref(),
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
                    caller.as_ref(),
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
                    caller.as_ref(),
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
                    caller.as_ref(),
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
                caller.as_ref(),
            )
            .await;
            let app_late = app.clone();
            let group_late = target_group.clone();
            let model_late = requested_model.clone();
            tokio::spawn(async move {
                watch_late_hotswap_completion(
                    app_late,
                    op_id,
                    group_late,
                    model_late,
                    trigger,
                    lru_victims,
                    caller,
                    op_rx,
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
    if app.config.openai.enabled && cfg.enabled {
        ensure_saved_groups_fresh(app).await;
    }
    let saved = app.store.saved_group_names();
    let Some(idle_group) = app
        .config
        .openai
        .enabled
        .then(|| cfg.effective_idle_return_group(saved.as_ref()))
        .flatten()
    else {
        return IdleReturnTickOutcome::Disabled;
    };

    let targets = collect_targets(app);
    if targets.iter().any(|t| t.group == idle_group) {
        return IdleReturnTickOutcome::AlreadyServing;
    }

    if app.openai.in_flight_activity().0 > 0 || app.store.total_active_requests() > 0 {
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
    if slot.is_some() || app.openai.wake_coordinator.has_in_flight() {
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
            None,
            guard,
        )
        .await;
    });
    IdleReturnTickOutcome::Triggered
}

fn active_last_swap_dwell(app: &App, min_dwell_seconds: u64) -> Option<(String, u64)> {
    if min_dwell_seconds == 0 {
        return None;
    }
    app.openai
        .last_swap
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .as_ref()
        .and_then(|last| {
            let elapsed = last.completed_at.elapsed().as_secs();
            (elapsed < min_dwell_seconds).then(|| {
                (
                    last.group.clone(),
                    min_dwell_seconds.saturating_sub(elapsed).max(1),
                )
            })
        })
}

/// Pure least-recently-used victim selector for `[openai.hotswap].max_loaded_groups`.
///
/// Uses `control::running_holders(&ls, &target_saved.nodes)` so node-overlap semantics (including
/// empty `nodes` overlapping the entire fleet) match `control::switch` exactly. Non-excluded
/// disjoint survivors are filtered by `min_dwell` *before* taking `need_evict`, unknown-activity
/// groups are treated conservatively as just-started, and idle survivors sort ahead of busy ones.
#[allow(clippy::too_many_arguments)]
pub(super) fn select_lru_victims<F>(
    ls: &crate::flare::Ls,
    target_group: &str,
    cap: usize,
    min_dwell: Duration,
    excluded: &BTreeSet<String>,
    activity: &[crate::metrics::RunningGroupActivity],
    last_swap_active_dwell: Option<(&str, u64)>,
    local_inflight: F,
) -> Result<Vec<String>, (String, u64)>
where
    F: Fn(&str) -> u64,
{
    if cap == 0 {
        return Ok(Vec::new());
    }
    let Some(target_saved) = ls.saved.iter().find(|s| s.name == target_group) else {
        return Ok(Vec::new());
    };
    let mut running_names: BTreeSet<String> = BTreeSet::new();
    for node in &ls.nodes {
        for run in &node.groups {
            if run.running && !run.name.is_empty() {
                running_names.insert(run.name.clone());
            }
        }
    }
    if running_names.contains(target_group) {
        return Ok(Vec::new());
    }
    let overlapping: BTreeSet<String> = control::running_holders(ls, &target_saved.nodes)
        .into_iter()
        .collect();
    let surviving: Vec<String> = running_names
        .into_iter()
        .filter(|name| name != target_group && !overlapping.contains(name))
        .collect();

    let need_evict = surviving.len().saturating_add(1).saturating_sub(cap);
    if need_evict == 0 {
        return Ok(Vec::new());
    }

    let activity_map: HashMap<&str, &crate::metrics::RunningGroupActivity> =
        activity.iter().map(|a| (a.group.as_str(), a)).collect();

    let non_excluded: Vec<String> = surviving
        .into_iter()
        .filter(|g| !excluded.contains(g))
        .collect();
    if non_excluded.len() < need_evict {
        return Err((
            format!(
                "Cannot hotswap to '{target_group}': max_loaded_groups={cap} requires evicting {need_evict} group(s), but only {} non-excluded candidate(s) exist",
                non_excluded.len()
            ),
            15,
        ));
    }

    // Filter out groups still within `min_dwell` BEFORE taking `need_evict`, treating groups
    // absent from `Store` as just-started (`Duration::ZERO`) so unknown launches are kept safe.
    let mut eligible: Vec<(bool, std::cmp::Reverse<Duration>, String)> = Vec::new();
    let mut min_dwell_remaining_s: Option<u64> = None;
    for g in non_excluded {
        let (started_elapsed, idle_elapsed, busy) = match activity_map.get(g.as_str()) {
            Some(a) => (
                a.started_elapsed,
                a.idle_elapsed,
                a.active_requests > 0 || a.pending_requests > 0 || local_inflight(&g) > 0,
            ),
            None => (Duration::ZERO, Duration::ZERO, local_inflight(&g) > 0),
        };
        let in_started_dwell = !min_dwell.is_zero() && started_elapsed < min_dwell;
        let swap_rem = last_swap_active_dwell
            .filter(|(group, _)| *group == g.as_str())
            .map(|(_, rem)| rem);
        if in_started_dwell || swap_rem.is_some() {
            let started_rem = if in_started_dwell {
                min_dwell.saturating_sub(started_elapsed).as_secs().max(1)
            } else {
                0
            };
            let rem = started_rem.max(swap_rem.unwrap_or(0)).max(1);
            min_dwell_remaining_s = Some(min_dwell_remaining_s.map_or(rem, |cur| cur.min(rem)));
            continue;
        }
        eligible.push((busy, std::cmp::Reverse(idle_elapsed), g));
    }

    if eligible.len() < need_evict {
        let retry_after = min_dwell_remaining_s.unwrap_or(15);
        return Err((
            format!(
                "Cannot hotswap to '{target_group}': max_loaded_groups={cap} requires evicting {need_evict} group(s), but only {} candidate(s) are past the {}s dwell cooldown",
                eligible.len(),
                min_dwell.as_secs()
            ),
            retry_after,
        ));
    }

    // Evict idle groups ahead of busy drainable ones, oldest-idle first, deterministic by name.
    eligible.sort_by(|a, b| {
        a.0.cmp(&b.0)
            .then_with(|| a.1.cmp(&b.1))
            .then_with(|| a.2.cmp(&b.2))
    });
    Ok(eligible
        .into_iter()
        .take(need_evict)
        .map(|(_, _, g)| g)
        .collect())
}

/// Diagnostic / unit-test outcome of a single `idle_unload_tick` evaluation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum IdleUnloadTickOutcome {
    Disabled,
    StaleMetrics,
    NoRunningGroups,
    ActiveTraffic,
    Blocked,
    SwapInFlight,
    NotIdleYet,
    Triggered(String),
}

/// Evaluate one tick of the standalone per-group `[openai.hotswap].idle_unload_minutes` watchdog.
/// Works independently of `[openai.hotswap].enabled` and unloads any non-excluded serving Flare
/// group whose per-group inactivity exceeds `idle_unload_minutes` (respecting `Store::alive()`,
/// `min_dwell_seconds`, active router/Flare traffic, UPS outage protection, Quiet Hours, and
/// `FleetLease`). When `idle_return_group` is also active, that baseline group stays warm and is
/// exempt from idle auto-unload.
pub(crate) async fn idle_unload_tick(app: &Arc<App>) -> IdleUnloadTickOutcome {
    let cfg = &app.config.openai.hotswap;
    let idle_unload_minutes = app.idle_unload.effective(cfg.idle_unload_minutes);
    if idle_unload_minutes == 0 {
        return IdleUnloadTickOutcome::Disabled;
    }

    // Never make an unattended destructive stop decision from a stalled/disconnected metrics stream.
    if !app.store.alive() {
        return IdleUnloadTickOutcome::StaleMetrics;
    }

    if app.ups.is_outage_blocking()
        || app.quiet_hours.is_blocking_launches()
        || app.control.running().is_some()
        || app.fleet_lease.current().is_some()
    {
        return IdleUnloadTickOutcome::Blocked;
    }

    {
        let slot = app
            .openai
            .in_flight_swap
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if slot.is_some() || app.openai.wake_coordinator.has_in_flight() {
            return IdleUnloadTickOutcome::SwapInFlight;
        }
    }

    if app.config.openai.enabled && cfg.enabled && cfg.idle_return_group.is_some() {
        ensure_saved_groups_fresh(app).await;
    }
    let excluded = cfg.normalized_excluded_groups();
    let saved = app.store.saved_group_names();
    let idle_return_target = app
        .config
        .openai
        .enabled
        .then(|| cfg.effective_idle_return_group(saved.as_ref()))
        .flatten()
        .map(str::to_owned);

    // Non-serving (`Loading`) groups are intentionally skipped so slow cold loads are never
    // aborted mid-boot (`start_timeout_seconds` already bounds stuck starts).
    let running: Vec<_> = app
        .store
        .running_groups_activity()
        .into_iter()
        .filter(|g| {
            g.serving
                && !g.sleeping
                && !excluded.contains(&g.group)
                && idle_return_target.as_deref() != Some(g.group.as_str())
        })
        .collect();
    if running.is_empty() {
        return IdleUnloadTickOutcome::NoRunningGroups;
    }
    if app.openai.grpc_reading_inflight() > 0 {
        return IdleUnloadTickOutcome::ActiveTraffic;
    }

    let idle_threshold = Duration::from_secs(idle_unload_minutes.saturating_mul(60));
    let min_dwell = Duration::from_secs(cfg.min_dwell_seconds);
    let last_swap_active_dwell = active_last_swap_dwell(app, cfg.min_dwell_seconds);

    let mut saw_active = false;
    let mut candidates: Vec<(std::cmp::Reverse<Duration>, String, u64)> = Vec::new();
    for g in &running {
        let local_inflight = app.openai.inflight_count(&g.group);
        if g.active_requests > 0 || g.pending_requests > 0 || local_inflight > 0 {
            app.store.touch_group_activity(&g.group);
            saw_active = true;
            continue;
        }
        if !min_dwell.is_zero() && g.started_elapsed < min_dwell {
            continue;
        }
        if last_swap_active_dwell
            .as_ref()
            .is_some_and(|(group, _)| group == &g.group)
        {
            continue;
        }
        if g.idle_elapsed >= idle_threshold {
            candidates.push((
                std::cmp::Reverse(g.idle_elapsed),
                g.group.clone(),
                g.idle_elapsed.as_secs(),
            ));
        }
    }

    candidates.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
    let Some((_, victim_group, idle_seconds)) = candidates.into_iter().next() else {
        return if saw_active {
            IdleUnloadTickOutcome::ActiveTraffic
        } else {
            IdleUnloadTickOutcome::NotIdleYet
        };
    };

    // Stamp before calling `control::stop` so a refusal or failure backs off cleanly.
    app.store.touch_group_activity(&victim_group);

    let action = cfg.idle_unload_action;
    let result = match action {
        crate::config::IdleUnloadAction::Stop => {
            let opts = stop_drain(cfg);
            control::stop(app, &victim_group, "openai-idle-unload", opts).await
        }
        crate::config::IdleUnloadAction::Sleep => {
            control::sleep(
                app,
                &victim_group,
                "openai-idle-unload",
                cfg.idle_unload_sleep_level,
                None,
            )
            .await
        }
    };
    match result {
        Ok(op) => {
            app.openai
                .idle_unloads_total
                .fetch_add(1, Ordering::Relaxed);
            app.record_audit(
                "gateway",
                json!({
                    "event": "openai_idle_unload",
                    "source": "openai-router",
                    "target_group": victim_group,
                    "action": action.as_str(),
                    "idle_seconds": idle_seconds,
                    "idle_unload_minutes": idle_unload_minutes,
                    "operation_id": op.id,
                    "outcome": "triggered",
                }),
            )
            .await;
            IdleUnloadTickOutcome::Triggered(victim_group)
        }
        Err(Refusal::Active { .. }) => IdleUnloadTickOutcome::ActiveTraffic,
        Err(refusal) => {
            app.record_audit(
                "gateway",
                json!({
                    "event": "openai_idle_unload",
                    "source": "openai-router",
                    "target_group": victim_group,
                    "action": action.as_str(),
                    "idle_seconds": idle_seconds,
                    "outcome": "skipped",
                    "reason": format!("{refusal:?}"),
                }),
            )
            .await;
            IdleUnloadTickOutcome::Blocked
        }
    }
}

/// Supervised background loop that evaluates `[openai.hotswap].idle_return_group` and standalone
/// per-group `idle_unload_minutes` on every 15s tick.
pub async fn run_idle_return_watchdog(app: Arc<App>) {
    loop {
        tokio::time::sleep(IDLE_WATCHDOG_TICK).await;
        let now = now_millis();
        if idle_return_tick(&app, now).await != IdleReturnTickOutcome::Triggered {
            let _ = idle_unload_tick(&app).await;
        }
    }
}
