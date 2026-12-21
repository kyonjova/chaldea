use super::*;

const SLEEP_COMMAND_GRACE: Duration = Duration::from_secs(300);
const WAKE_COMMAND_TIMEOUT: Duration = Duration::from_secs(1800);

/// Names of the running groups with a rank on one of `nodes`, or on any node when the
/// definition names none. Groups on these nodes share their GPUs with the target.
pub(crate) fn holders(ls: &Ls, nodes: &[String]) -> Vec<String> {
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

pub(super) fn running(ls: &Ls, name: &str) -> bool {
    ls.nodes
        .iter()
        .flat_map(|node| &node.groups)
        .any(|run| run.running && run.name == name)
}

/// Append one line per event to the audit log and broadcast to live subscribers.
pub(super) async fn audit(app: &App, operation: &Operation, event: &str) {
    let line = json!({
        "at": now_millis(), "event": event, "operation": operation.id, "kind": operation.kind,
        "group": operation.group, "stops": operation.stops, "key": operation.requested_by,
        "state": operation.state, "launch": operation.launch, "error": operation.error,
    });
    app.record_audit("control", line).await;
}

fn cancelled_by(cancel: &CancelRx) -> Option<String> {
    cancel.borrow().clone()
}

async fn wait_cancelled(cancel: &mut CancelRx) -> String {
    cancel
        .wait_for(Option::is_some)
        .await
        .ok()
        .and_then(|v| v.clone())
        .unwrap_or_else(|| "operator".to_owned())
}

/// Run a command to its end, copying its output into the operation's log. Returns its exit
/// status and up to the last `LOG_LINES` output lines, or stops early on timeout/cancellation.
pub(super) async fn run_logged(
    app: &Arc<App>,
    id: u64,
    command: Command,
    what: &str,
    timeout: Duration,
    cancel: Option<&mut CancelRx>,
) -> Result<(ExitStatus, Vec<String>), StepError> {
    let lines = Arc::new(Mutex::new(VecDeque::new()));
    let app_log = app.clone();
    let lines_log = lines.clone();
    let outcome = crate::proc_runner::run_streaming(command, timeout, cancel, move |line| {
        app_log.control.log(id, line.clone());
        let mut collected = lines_log.lock().unwrap_or_else(|e| e.into_inner());
        if collected.len() == LOG_LINES {
            collected.pop_front();
        }
        collected.push_back(line);
    })
    .await
    .map_err(|error| StepError::Failed(format!("{what}: {error}")))?;

    match outcome {
        crate::proc_runner::RunOutcome::Exited(status) => {
            let collected: Vec<String> =
                std::mem::take(&mut *lines.lock().unwrap_or_else(|e| e.into_inner())).into();
            Ok((status, collected))
        }
        crate::proc_runner::RunOutcome::TimedOut => Err(StepError::Failed(format!(
            "{what} did not finish within {} s",
            timeout.as_secs()
        ))),
        crate::proc_runner::RunOutcome::Cancelled(by) => Err(StepError::Cancelled(by)),
    }
}

pub(super) fn last_error(lines: &[String]) -> &str {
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
    if let Ok(sample) = app.flare.metrics_once().await {
        app.store.ingest_fallback(&sample);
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
pub(super) fn started_launch(lines: &[String]) -> Option<String> {
    lines.iter().find_map(|line| {
        let rest = line.strip_prefix("group ")?;
        let (launch, rest) = rest.split_once(' ')?;
        rest.starts_with("started;").then(|| launch.to_owned())
    })
}

/// The rank-zero HTTP URL in `group LAUNCH started; once loaded, rank zero on ... serves http://...`.
pub(super) fn started_url(lines: &[String]) -> Option<String> {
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

    // Stream live startup output (`flare orbit attach <launch>`) into the operation log while
    // waiting for rank zero to start serving so detached launches never appear frozen mid-load.
    let (attach_stop_tx, mut attach_stop_rx) = tokio::sync::watch::channel::<Option<String>>(None);
    let attach_lines = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let mut attach_handle = Some({
        let app_attach = app.clone();
        let launch_attach = launch.clone();
        let attach_lines_cb = attach_lines.clone();
        tokio::spawn(async move {
            app_attach
                .control
                .log(id, format!("$ flare orbit attach {launch_attach}"));
            let _ = crate::proc_runner::run_streaming(
                app_attach.flare.attach(&launch_attach),
                limit,
                Some(&mut attach_stop_rx),
                move |line| {
                    attach_lines_cb.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    app_attach.control.log(id, line);
                },
            )
            .await;
        })
    });

    async fn finish_attach(
        stop_tx: &tokio::sync::watch::Sender<Option<String>>,
        handle: &mut Option<tokio::task::JoinHandle<()>>,
        drain_timeout: Option<Duration>,
    ) {
        let Some(mut h) = handle.take() else {
            return;
        };
        if let Some(wait) = drain_timeout {
            tokio::select! {
                _ = &mut h => return,
                _ = tokio::time::sleep(wait) => {}
            }
        }
        let _ = stop_tx.send(Some("done".into()));
        tokio::select! {
            _ = &mut h => {}
            _ = tokio::time::sleep(Duration::from_secs(2)) => {
                h.abort();
            }
        }
    }

    let deadline = Instant::now() + limit;
    let mut checked = Instant::now()
        .checked_sub(FALLBACK_POLL)
        .unwrap_or_else(Instant::now);
    loop {
        if let Some(by) = cancelled_by(cancel) {
            finish_attach(&attach_stop_tx, &mut attach_handle, None).await;
            return Err(StepError::Cancelled(by));
        }
        match app.store.launch(&launch) {
            Some(state) if state.serving => {
                finish_attach(&attach_stop_tx, &mut attach_handle, None).await;
                if let Some(url) = parsed_url {
                    app.store
                        .set_launch_url_hint(name.to_owned(), launch.clone(), url);
                }
                return Ok(());
            }
            Some(state) if !state.running => {
                finish_attach(&attach_stop_tx, &mut attach_handle, Some(TAIL_TIMEOUT)).await;
                if attach_lines.load(std::sync::atomic::Ordering::Relaxed) == 0 {
                    tail(app, id, &launch).await;
                }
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
                by = wait_cancelled(cancel) => {
                    finish_attach(&attach_stop_tx, &mut attach_handle, None).await;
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
                    finish_attach(&attach_stop_tx, &mut attach_handle, Some(TAIL_TIMEOUT)).await;
                    if attach_lines.load(std::sync::atomic::Ordering::Relaxed) == 0 {
                        tail(app, id, &launch).await;
                    }
                    return Err(StepError::Failed(format!(
                        "launch {launch} exited before serving"
                    )));
                }
            }
        }
        if Instant::now() >= deadline {
            finish_attach(&attach_stop_tx, &mut attach_handle, None).await;
            return Err(StepError::Failed(format!(
                "launch {launch} did not serve within {} s; it is left running",
                limit.as_secs()
            )));
        }
        tokio::select! {
            _ = tokio::time::sleep(POLL) => {}
            by = wait_cancelled(cancel) => {
                finish_attach(&attach_stop_tx, &mut attach_handle, None).await;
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

/// Wait for a serving group's active + queued requests to reach zero before stopping it.
async fn drain_group_step(
    app: &Arc<App>,
    id: u64,
    name: &str,
    timeout: Duration,
    force_on_timeout: bool,
    cancel: &mut CancelRx,
) -> Result<(), StepError> {
    let read_activity = |app: &Arc<App>| -> Option<(u64, u64)> { group_activity(app, name) };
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
        let stream_alive = app.store.alive();
        let counts = if stream_alive {
            read_activity(app)
        } else if let Ok(sample) = app.flare.metrics_once().await {
            app.store.ingest_fallback(&sample);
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

struct QueueProbe {
    stopped: bool,
    busy: bool,
    running: u64,
    pending: u64,
}

async fn drain_queue_until_idle<F, Fut>(
    app: &Arc<App>,
    id: u64,
    label: &str,
    timeout: Duration,
    force_on_timeout: bool,
    cancel: &mut CancelRx,
    mut probe: F,
) -> Result<(), StepError>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = QueueProbe>,
{
    let initial = probe().await;
    if !initial.busy || initial.stopped {
        return Ok(());
    }
    app.control.phase(id, OperationPhase::Draining);
    app.control.log(
        id,
        format!(
            "draining {label}: {} running, {} pending (timeout {} s)",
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
        let st = probe().await;
        if !st.busy || st.stopped {
            app.control.log(
                id,
                format!("drained {label} in {} s", started.elapsed().as_secs()),
            );
            return Ok(());
        }
        if Instant::now() >= deadline {
            if force_on_timeout {
                app.control.log(
                    id,
                    format!(
                        "{label} drain timed out after {} s ({} running, {} pending); forcing stop",
                        timeout.as_secs(),
                        st.running,
                        st.pending
                    ),
                );
                return Ok(());
            }
            return Err(StepError::DrainTimeout(format!(
                "{label} drain timed out after {} s with {} running and {} pending job(s)",
                timeout.as_secs(),
                st.running,
                st.pending
            )));
        }
        if last_logged.elapsed() >= Duration::from_secs(5) {
            app.control.log(
                id,
                format!(
                    "draining {label}: {} running, {} pending ({}s / {}s)",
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

/// Wait for ComfyUI's running + pending queue to empty before stopping ComfyUI.
async fn drain_comfy_step(
    app: &Arc<App>,
    id: u64,
    cfg: &ComfyConfig,
    timeout: Duration,
    force_on_timeout: bool,
    cancel: &mut CancelRx,
) -> Result<(), StepError> {
    drain_queue_until_idle(
        app,
        id,
        "ComfyUI",
        timeout,
        force_on_timeout,
        cancel,
        || async {
            let st = comfy::probe_once(cfg).await;
            app.store.set_comfy(st.clone());
            QueueProbe {
                stopped: st.state == "stopped",
                busy: st.busy,
                running: st.running,
                pending: st.pending,
            }
        },
    )
    .await
}

/// Wait for a registered `ServiceKind::Comfy` peer/local service's queue to empty before stop.
async fn drain_comfy_service_step(
    app: &Arc<App>,
    id: u64,
    svc: &RegisteredService,
    drain: DrainPolicy,
    cancel: &mut CancelRx,
) -> Result<(), StepError> {
    let cfg_path = app
        .config
        .effective_orbit_config()
        .map(std::path::Path::to_path_buf);
    let orbit_addrs =
        tokio::task::spawn_blocking(move || crate::ssh::load_orbit_addresses(cfg_path.as_deref()))
            .await
            .unwrap_or_default();
    let label = format!("service '{}'", svc.config.id);
    drain_queue_until_idle(
        app,
        id,
        &label,
        drain.timeout,
        drain.force_after_drain,
        cancel,
        || async {
            let st = services::probe_once(svc, &orbit_addrs).await;
            app.services.set_status(st.clone());
            QueueProbe {
                stopped: st.state == "stopped",
                busy: st.busy,
                running: st.running,
                pending: st.pending,
            }
        },
    )
    .await
}

#[derive(Clone, Copy, Debug)]
pub(super) struct DrainPolicy {
    pub(super) timeout: Duration,
    pub(super) force_after_drain: bool,
}

impl DrainPolicy {
    pub(super) fn from_opts(opts: StopDrain) -> Option<Self> {
        opts.drain.then(|| Self {
            timeout: opts.timeout(),
            force_after_drain: opts.force,
        })
    }
}

/// Ordered stop half of an operation (ComfyUI + services first, Flare groups second).
#[derive(Clone, Debug, Default)]
pub(super) struct PlannedStop {
    pub(super) groups: Vec<String>,
    pub(super) services: Vec<RegisteredService>,
    pub(super) comfy: bool,
    pub(super) drain: Option<DrainPolicy>,
}

impl PlannedStop {
    pub(super) fn service_ids(&self) -> Vec<String> {
        let mut ids = Vec::with_capacity(self.services.len() + usize::from(self.comfy));
        if self.comfy {
            ids.push("comfy".to_owned());
        }
        for svc in &self.services {
            ids.push(svc.config.id.clone());
        }
        ids
    }
}

#[derive(Clone, Debug)]
pub(super) struct StartSpec {
    pub(super) nodes: Vec<String>,
    pub(super) start_flare: bool,
    pub(super) custom_run_args: Option<Vec<String>>,
    pub(super) start_comfy_after: bool,
}

/// Sum-type plan of steps executed by `carry`, making invalid flag combinations unrepresentable.
#[derive(Clone, Debug)]
pub(super) enum Plan {
    Stop(PlannedStop),
    Start(StartSpec),
    Full { stop: PlannedStop, start: StartSpec },
    ServiceStart { service: Box<RegisteredService> },
    ComfyStart,
    Purge { nodes: Vec<String> },
    Sleep { level: u8, timeout_seconds: u64 },
    Wake,
}

async fn run_planned_stop(
    app: &Arc<App>,
    id: u64,
    stop: &PlannedStop,
    cancel: &mut CancelRx,
) -> Result<(), StepError> {
    if stop.comfy
        && let Some(cfg) = app.config.comfy.as_ref()
    {
        if let Some(drain) = stop.drain {
            drain_comfy_step(app, id, cfg, drain.timeout, drain.force_after_drain, cancel).await?;
        }
        stop_comfy_step(app, id, cfg, cancel).await?;
    }
    for svc in &stop.services {
        if svc.config.kind == crate::config::ServiceKind::Comfy
            && let Some(drain) = stop.drain
        {
            drain_comfy_service_step(app, id, svc, drain, cancel).await?;
        }
        stop_service_step(app, id, svc, cancel).await?;
    }
    for name in &stop.groups {
        if let Some(drain) = stop.drain {
            drain_group_step(
                app,
                id,
                name,
                drain.timeout,
                drain.force_after_drain,
                cancel,
            )
            .await?;
        }
        stop_group(app, id, name, cancel).await?;
    }
    Ok(())
}

async fn run_start_spec(
    app: &Arc<App>,
    id: u64,
    group: &str,
    start: &StartSpec,
    cancel: &mut CancelRx,
) -> Result<(), StepError> {
    if start.start_flare {
        start_group(
            app,
            id,
            group,
            &start.nodes,
            start.custom_run_args.as_deref(),
            cancel,
        )
        .await?;
    }
    if start.start_comfy_after
        && let Some(cfg) = app.config.comfy.as_ref()
    {
        start_comfy_step(app, id, cfg, cancel).await?;
    }
    Ok(())
}

/// Carry an operation to its end and record the result.
pub(super) async fn carry(app: Arc<App>, operation: Operation, plan: Plan, mut cancel: CancelRx) {
    let id = operation.id;
    audit(&app, &operation, "requested").await;
    let result = async {
        match &plan {
            Plan::Stop(stop) => run_planned_stop(&app, id, stop, &mut cancel).await?,
            Plan::Start(start) => {
                run_start_spec(&app, id, &operation.group, start, &mut cancel).await?;
            }
            Plan::Full { stop, start } => {
                run_planned_stop(&app, id, stop, &mut cancel).await?;
                run_start_spec(&app, id, &operation.group, start, &mut cancel).await?;
            }
            Plan::ServiceStart { service } => {
                start_service_step(&app, id, service, &mut cancel).await?;
            }
            Plan::ComfyStart => {
                if let Some(cfg) = app.config.comfy.as_ref() {
                    start_comfy_step(&app, id, cfg, &mut cancel).await?;
                }
            }
            Plan::Purge { nodes } => {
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
                    .env("CHALDEA_NODES", nodes.join(" "));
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
            }
            Plan::Sleep {
                level,
                timeout_seconds,
            } => {
                app.control.phase(id, OperationPhase::Sleeping);
                let what = format!(
                    "flare orbit sleep --level {level} --timeout {timeout_seconds} {}",
                    operation.group
                );
                app.control.log(id, format!("$ {what}"));
                let (status, lines) = run_logged(
                    &app,
                    id,
                    app.flare.sleep(&operation.group, *level, *timeout_seconds),
                    &what,
                    Duration::from_secs(
                        timeout_seconds.saturating_add(SLEEP_COMMAND_GRACE.as_secs()),
                    ),
                    Some(&mut cancel),
                )
                .await?;
                if !status.success() {
                    return Err(StepError::Failed(format!(
                        "{what} failed ({status}): {}",
                        last_error(&lines)
                    )));
                }
                if let Ok(sample) = app.flare.metrics_once().await {
                    app.store.ingest_fallback(&sample);
                }
            }
            Plan::Wake => {
                app.control.phase(id, OperationPhase::Waking);
                let what = format!("flare orbit wake {}", operation.group);
                app.control.log(id, format!("$ {what}"));
                let (status, lines) = run_logged(
                    &app,
                    id,
                    app.flare.wake(&operation.group),
                    &what,
                    WAKE_COMMAND_TIMEOUT,
                    Some(&mut cancel),
                )
                .await?;
                if !status.success() {
                    return Err(StepError::Failed(format!(
                        "{what} failed ({status}): {}",
                        last_error(&lines)
                    )));
                }
                if let Ok(sample) = app.flare.metrics_once().await {
                    app.store.ingest_fallback(&sample);
                }
            }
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
                    OperationKind::Sleep => OperationPhase::Sleeping,
                    OperationKind::Wake => OperationPhase::Serving,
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
                if matches!(
                    finished.kind,
                    OperationKind::Start
                        | OperationKind::Switch
                        | OperationKind::Launch
                        | OperationKind::FullStart
                        | OperationKind::FullRestart
                ) {
                    app.store.clear_crash(Some(&finished.group));
                }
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

/// Effective `(active, pending)` workload for `name`, merging 1 Hz rank-0 Flare metrics with
/// synchronous `:7979` OpenAI router stream guards so in-flight proxied requests are never
/// missed between samples or while flushing final response chunks.
pub(super) fn group_activity(app: &App, name: &str) -> Option<(u64, u64)> {
    let router_inflight = app.openai.inflight_count(name);
    match app.store.activity(name) {
        Some((act, pend)) => Some((act.max(router_inflight), pend)),
        None if router_inflight > 0 => Some((router_inflight, 0)),
        None => None,
    }
}

/// The first of `groups` that is working on or queueing requests.
pub(super) fn active(app: &App, groups: &[String]) -> Option<Refusal> {
    groups.iter().find_map(|group| {
        let (active, pending) = group_activity(app, group)?;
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
    let orbit_addrs = crate::ssh::load_orbit_addresses(app.config.effective_orbit_config());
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
    let orbit_addrs = crate::ssh::load_orbit_addresses(app.config.effective_orbit_config());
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
