use std::collections::{HashMap, HashSet, VecDeque};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use serde_json::{Value, json};
use tokio::process::Command;
use tokio::sync::{broadcast, watch};

use crate::api::App;
use crate::proc_runner::{RunError, RunOutcome, run_streaming};
use crate::util::now_millis;

use super::report::parse_astrolabe_report;
use super::types::{
    BenchError, BenchmarkArtifact, BenchmarkEvent, BenchmarkRequest, BenchmarkRun, BenchmarkState,
    BenchmarkSummary, ParsedBenchmarkResults, ValidatedRequest, validate_request,
};
use super::{HISTORY_LIMIT, LOG_LINES};

/// Maximum single artifact size served by `GET /api/benchmark/artifacts/{name}` (32 MiB).
pub const MAX_ARTIFACT_BYTES: u64 = 32 * 1024 * 1024;
/// Maximum number of artifacts recorded per benchmark run.
const MAX_ARTIFACTS_PER_RUN: usize = 32;

#[derive(Debug, PartialEq, Eq)]
pub enum ArtifactError {
    InvalidName(String),
    NotFound(String),
    TooLarge { bytes: u64, max: u64 },
    Io(String),
}

pub(crate) fn is_valid_artifact_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 128
        && name != "."
        && !name.contains("..")
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
}

fn artifact_kind_for_path(path: &Path) -> Option<&'static str> {
    let ext = path.extension()?.to_str()?.to_ascii_lowercase();
    match ext.as_str() {
        "html" => Some("html"),
        "svg" => Some("svg"),
        "png" => Some("png"),
        "txt" => Some("txt"),
        "md" => Some("md"),
        _ => None,
    }
}

/// Safely open a downloadable benchmark artifact by basename inside `artifact_dir` without TOCTOU.
///
/// Enforces strict basename validation (`[A-Za-z0-9._-]`, 1..=128 chars, rejecting `..`, `/`, `\`,
/// NUL), opens `canonical_dir.join(name)` with `O_NOFOLLOW` so symlinks are atomically refused,
/// validates the opened file descriptor via `fstat` (`is_file()` and `len() <= MAX_ARTIFACT_BYTES`),
/// and returns the open `std::fs::File` and its byte size.
pub fn open_artifact_file(
    artifact_dir: &Path,
    name: &str,
) -> Result<(std::fs::File, u64), ArtifactError> {
    use std::os::unix::fs::OpenOptionsExt;

    if !is_valid_artifact_name(name) {
        return Err(ArtifactError::InvalidName(
            "artifact name must be 1..=128 characters matching [A-Za-z0-9._-] without '..'".into(),
        ));
    }
    let canonical_dir = std::fs::canonicalize(artifact_dir)
        .map_err(|_| ArtifactError::NotFound(format!("artifact '{name}' not found")))?;
    let candidate = canonical_dir.join(name);
    let file = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(&candidate)
        .map_err(|err| match err.raw_os_error() {
            Some(libc::ELOOP | libc::ENOENT | libc::ENOTDIR | libc::EISDIR) => {
                ArtifactError::NotFound(format!("artifact '{name}' not found"))
            }
            _ if err.kind() == std::io::ErrorKind::NotFound => {
                ArtifactError::NotFound(format!("artifact '{name}' not found"))
            }
            _ => ArtifactError::Io(format!("cannot open artifact: {err}")),
        })?;
    let meta = file
        .metadata()
        .map_err(|err| ArtifactError::Io(format!("cannot stat artifact: {err}")))?;
    if !meta.is_file() {
        return Err(ArtifactError::NotFound(format!(
            "artifact '{name}' not found"
        )));
    }
    if meta.len() > MAX_ARTIFACT_BYTES {
        return Err(ArtifactError::TooLarge {
            bytes: meta.len(),
            max: MAX_ARTIFACT_BYTES,
        });
    }
    Ok((file, meta.len()))
}

#[derive(Default)]
struct BenchState {
    current: Option<BenchmarkRun>,
    history: VecDeque<BenchmarkSummary>,
    cancel: Option<(u64, watch::Sender<Option<String>>)>,
    lease: Option<crate::api::FleetLeaseGuard>,
}

pub struct Bench {
    state: Mutex<BenchState>,
    next: AtomicU64,
    events: broadcast::Sender<BenchmarkEvent>,
}

impl Default for Bench {
    fn default() -> Self {
        let (events, _) = broadcast::channel(256);
        Self {
            state: Mutex::default(),
            next: AtomicU64::new(0),
            events,
        }
    }
}

impl Bench {
    pub fn snapshot(&self) -> (Option<BenchmarkRun>, Vec<BenchmarkSummary>) {
        let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        (
            state.current.clone(),
            state.history.iter().cloned().collect(),
        )
    }

    pub fn subscribe(&self) -> broadcast::Receiver<BenchmarkEvent> {
        self.events.subscribe()
    }

    pub fn subscriber_count(&self) -> usize {
        self.events.receiver_count()
    }

    pub fn cancel(&self, key: &str) -> Result<BenchmarkRun, String> {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let BenchState {
            current, cancel, ..
        } = &mut *state;
        let Some(run) = current
            .as_mut()
            .filter(|r| r.state == BenchmarkState::Running)
        else {
            return Err("no benchmark is running".into());
        };
        let id = run.id;
        let already = cancel
            .as_ref()
            .is_some_and(|(cid, tx)| *cid == id && tx.borrow().is_some());
        let mut cancel_line = None;
        if !already {
            let line = format!("cancellation requested by {key}");
            if run.log.len() == LOG_LINES {
                run.log.remove(0);
            }
            run.log.push(line.clone());
            cancel_line = Some(line);
            if let Some((_, tx)) = cancel.as_ref().filter(|(cid, _)| *cid == id) {
                let _ = tx.send(Some(key.to_owned()));
            }
        }
        let snap = run.clone();
        drop(state);
        if let Some(line) = cancel_line {
            let _ = self.events.send(BenchmarkEvent::Line { id, line });
        }
        let _ = self
            .events
            .send(BenchmarkEvent::State(Box::new(snap.clone())));
        Ok(snap)
    }

    fn log(&self, id: u64, line: String) {
        let appended = {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(run) = state.current.as_mut().filter(|r| r.id == id) {
                if run.log.len() == LOG_LINES {
                    run.log.remove(0);
                }
                run.log.push(line.clone());
                true
            } else {
                false
            }
        };
        if appended {
            let _ = self.events.send(BenchmarkEvent::Line { id, line });
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn finish(
        &self,
        id: u64,
        status: BenchmarkState,
        error: Option<String>,
        report: Option<Value>,
        parsed: Option<ParsedBenchmarkResults>,
        discord_card: Option<String>,
        artifacts: Vec<BenchmarkArtifact>,
    ) -> Option<BenchmarkRun> {
        let finished = {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if state.cancel.as_ref().is_some_and(|(cid, _)| *cid == id) {
                state.cancel = None;
            }
            if status != BenchmarkState::Running {
                state.lease = None;
            }
            let finished = {
                let run = state.current.as_mut().filter(|r| r.id == id)?;
                run.state = status;
                run.finished_at = Some(now_millis());
                run.error = error;
                run.report = report;
                run.parsed = parsed;
                run.discord_card = discord_card;
                run.artifacts = artifacts;
                run.clone()
            };
            if state.history.len() == HISTORY_LIMIT {
                state.history.pop_front();
            }
            state.history.push_back(BenchmarkSummary::from(&finished));
            finished
        };
        let _ = self
            .events
            .send(BenchmarkEvent::State(Box::new(finished.clone())));
        Some(finished)
    }
}

/// Check whether `program` (`astrolabe` or an explicit path) is executable on this machine.
pub async fn version(program: &Path) -> Option<String> {
    let mut cmd = Command::new(program);
    cmd.arg("--version")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true);
    let out = tokio::time::timeout(Duration::from_secs(3), cmd.output())
        .await
        .ok()?
        .ok()?;
    out.status
        .success()
        .then(|| String::from_utf8_lossy(&out.stdout).trim().to_owned())
        .filter(|s| !s.is_empty())
}

async fn audit_bench(app: &App, run: &BenchmarkRun, event: &str) {
    let line = json!({
        "at": now_millis(),
        "event": event,
        "benchmark": run.id,
        "group": run.group,
        "launch": run.launch,
        "profile": run.profile,
        "suites": run.suites,
        "key": run.requested_by,
        "state": run.state,
        "error": run.error,
    });
    app.record_audit("benchmarks", line).await;
}

pub async fn start(
    app: &Arc<App>,
    req: BenchmarkRequest,
    key: &str,
) -> Result<BenchmarkRun, BenchError> {
    let ValidatedRequest {
        profile,
        suites,
        thinking,
        agg_mode,
        eval_options,
    } = validate_request(&req)?;
    if app.control.running().is_some() {
        return Err(BenchError::Conflict(
            "a cluster operation is currently running; wait for it to finish".into(),
        ));
    }
    if version(&app.config.astrolabe.program).await.is_none() {
        return Err(BenchError::Unavailable(format!(
            "astrolabe executable `{}` is not installed or not runnable",
            app.config.astrolabe.program.display()
        )));
    }

    let serving = app.store.serving_launches();
    let (group, launch) = if let Some(wanted) = req
        .group
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        match serving.into_iter().find(|(name, _)| name == wanted) {
            Some(pair) => pair,
            None => {
                return Err(BenchError::Conflict(format!(
                    "group '{wanted}' is not currently serving"
                )));
            }
        }
    } else {
        match serving.len() {
            0 => {
                return Err(BenchError::Conflict(
                    "no model group is currently serving to benchmark".into(),
                ));
            }
            1 => serving.into_iter().next().unwrap(),
            _ => {
                let names: Vec<&str> = serving.iter().map(|(n, _)| n.as_str()).collect();
                return Err(BenchError::BadRequest(format!(
                    "multiple groups are serving ({}); specify {{\"group\": \"NAME\"}}",
                    names.join(", ")
                )));
            }
        }
    };

    // Resolve rank-zero URL from config override, live detail, `flare orbit ls --json`, or hint.
    let ls = app.ls().await.ok();
    let saved_entry = ls
        .as_ref()
        .and_then(|l| l.saved.iter().find(|s| s.name == group));
    let model = saved_entry.and_then(|s| s.model.clone());
    let live = app.store.live();
    let raw_url = app
        .config
        .flare_metrics_url
        .clone()
        .or_else(|| {
            live["groups"][&group]["detail"]["url"]
                .as_str()
                .map(str::to_owned)
        })
        .or_else(|| saved_entry.and_then(|s| s.url.clone()))
        .or_else(|| app.store.group_url_hint(&group));
    let Some(mut url) = raw_url else {
        return Err(BenchError::Conflict(format!(
            "cannot determine serving URL for group {group}"
        )));
    };
    // Map peer rank-0 hostnames via `orbit.toml` so `astrolabe` on the controller can reach them.
    if let Some((host, port)) = crate::prom::parse_http_url(&url)
        && host != "127.0.0.1"
        && host != "localhost"
    {
        let addrs = crate::ssh::load_orbit_addresses(app.config.effective_orbit_config());
        if let Some(ip) = addrs.get(&host) {
            url = format!("http://{}", crate::prom::format_host_header(ip, port));
        }
    }

    // Refuse benchmarking while an Ignition build is active on the target group's rank nodes
    // (or anywhere in the cluster if rank placement is unknown).
    let active_ignition = app.catalog.ignition.active_nodes();
    if !active_ignition.is_empty() {
        let group_nodes: Vec<String> = ls
            .as_ref()
            .map(|l| {
                l.nodes
                    .iter()
                    .filter(|n| n.groups.iter().any(|g| g.name == group && g.running))
                    .map(|n| n.name.clone())
                    .collect()
            })
            .unwrap_or_default();
        let conflicting: Vec<&String> = if group_nodes.is_empty() {
            active_ignition.iter().collect()
        } else {
            active_ignition
                .iter()
                .filter(|n| group_nodes.iter().any(|gn| gn == *n))
                .collect()
        };
        if !conflicting.is_empty() {
            let names: Vec<&str> = conflicting.iter().map(|s| s.as_str()).collect();
            return Err(BenchError::Conflict(format!(
                "cannot run benchmark while Ignition build is active on node(s): {}",
                names.join(", ")
            )));
        }
    }

    let (run, cancel_rx) = {
        if app.control.running().is_some() {
            return Err(BenchError::Conflict(
                "a cluster operation is currently running; wait for it to finish".into(),
            ));
        }
        // Acquire FleetLease before locking subsystem state (Invariant 1 lock hierarchy).
        let lease = app
            .fleet_lease
            .try_acquire("benchmark", format!("astrolabe on {group}"))
            .map_err(|h| {
                BenchError::Conflict(format!("fleet is busy: {} ({})", h.owner, h.reason))
            })?;
        let mut state = app.bench.state.lock().unwrap_or_else(|e| e.into_inner());
        if state
            .current
            .as_ref()
            .is_some_and(|r| r.state == BenchmarkState::Running)
        {
            return Err(BenchError::Conflict(
                "a benchmark is already running".into(),
            ));
        }
        let id = app.bench.next.fetch_add(1, Ordering::Relaxed) + 1;
        let run = BenchmarkRun {
            id,
            state: BenchmarkState::Running,
            group,
            launch,
            model,
            url,
            profile,
            suites,
            thinking,
            agg_mode,
            eval_options,
            started_at: now_millis(),
            finished_at: None,
            requested_by: key.to_owned(),
            error: None,
            log: Vec::new(),
            report: None,
            parsed: None,
            discord_card: None,
            artifacts: Vec::new(),
        };
        let (tx, rx) = watch::channel(None);
        state.current = Some(run.clone());
        state.cancel = Some((id, tx));
        state.lease = Some(lease);
        (run, rx)
    };
    let _ = app
        .bench
        .events
        .send(BenchmarkEvent::State(Box::new(run.clone())));

    tokio::spawn(execute(app.clone(), run.clone(), cancel_rx));
    Ok(run)
}

async fn execute(app: Arc<App>, run: BenchmarkRun, mut cancel: watch::Receiver<Option<String>>) {
    let id = run.id;
    audit_bench(&app, &run, "benchmark_requested").await;

    let report_dir = app.state_directory.join("benchmarks");
    let report_dir_for_prep = report_dir.clone();
    let _ = tokio::task::spawn_blocking(move || {
        crate::config::ensure_private_dir_0700(&report_dir_for_prep)
    })
    .await;
    let artifact_dir = app
        .config
        .astrolabe
        .effective_output_dir(&app.state_directory);
    let using_default_artifact_dir = app.config.astrolabe.configured_output_dir().is_none();
    let prep_artifact_res = if artifact_dir.starts_with(&app.state_directory) {
        let dir_clone = artifact_dir.clone();
        tokio::task::spawn_blocking(move || crate::config::ensure_private_dir_0700(&dir_clone))
            .await
            .map_err(|e| std::io::Error::other(e.to_string()))
            .and_then(|res| res)
    } else {
        tokio::fs::create_dir_all(&artifact_dir).await
    };
    if let Err(err) = prep_artifact_res {
        if let Some(done) = app.bench.finish(
            id,
            BenchmarkState::Failed,
            Some(format!(
                "cannot prepare astrolabe output directory {}: {err}",
                artifact_dir.display()
            )),
            None,
            None,
            None,
            Vec::new(),
        ) {
            audit_bench(&app, &done, "benchmark_finished").await;
        }
        return;
    }

    let report_path: PathBuf = report_dir.join(format!("bench-{}-{id}.json", run.started_at));
    let prune_dir = report_dir.clone();
    let prune_artifacts_dir = using_default_artifact_dir.then(|| artifact_dir.clone());
    let keep_files = app.config.retention.benchmark_keep_files;
    let retention_days = app.config.retention.benchmark_retention_days;
    let _ = tokio::task::spawn_blocking(move || {
        prune_benchmark_reports(&prune_dir, keep_files, retention_days);
        if let Some(ref art_dir) = prune_artifacts_dir {
            prune_benchmark_artifacts(art_dir, keep_files, retention_days);
        }
    })
    .await;

    let snap_dir = artifact_dir.clone();
    let before_artifacts = tokio::task::spawn_blocking(move || snapshot_artifact_dir(&snap_dir))
        .await
        .unwrap_or_default();

    let mut args = vec![
        "run".to_owned(),
        "--url".to_owned(),
        run.url.clone(),
        "--profile".to_owned(),
        run.profile.clone(),
        "--suites".to_owned(),
        run.suites.join(","),
        "--json".to_owned(),
        report_path.display().to_string(),
    ];
    match run.thinking.as_str() {
        "uncap" => {
            args.push("--thinking-budget".to_owned());
            args.push("0".to_owned());
        }
        "no-think" => {
            args.push("--no-thinking".to_owned());
        }
        _ => {}
    }
    if let Some(mode) = &run.agg_mode {
        args.push("--agg-mode".to_owned());
        args.push(mode.clone());
    }
    if let Some(n) = run.eval_options.eval_runs {
        args.push("--eval-runs".to_owned());
        args.push(n.to_string());
    }
    if let Some(n) = run.eval_options.eval_concurrency {
        args.push("--eval-concurrency".to_owned());
        args.push(n.to_string());
    }
    if let Some(n) = run.eval_options.eval_max_tokens {
        args.push("--eval-max-tokens".to_owned());
        args.push(n.to_string());
    }
    if let Some(n) = run.eval_options.tool_eval_parallel {
        args.push("--tool-eval-parallel".to_owned());
        args.push(n.to_string());
    }
    if let Some(hard) = run.eval_options.tool_eval_hardmode {
        args.push("--tool-eval-hardmode".to_owned());
        args.push(if hard { "true".into() } else { "false".into() });
    }
    if let Some(n) = run.eval_options.tool_eval_max_turns {
        args.push("--tool-eval-max-turns".to_owned());
        args.push(n.to_string());
    }
    if let Some(n) = run.eval_options.tool_eval_timeout {
        args.push("--tool-eval-timeout".to_owned());
        args.push(n.to_string());
    }
    if let Some(temp) = run.eval_options.tool_eval_temperature {
        args.push("--tool-eval-temperature".to_owned());
        args.push(format!("{temp}"));
    }
    if let Some(n) = run.eval_options.speed_bench_per_category {
        args.push("--speed-bench-per-category".to_owned());
        args.push(n.to_string());
    }
    if !run.eval_options.speed_bench_categories.is_empty() {
        args.push("--speed-bench-categories".to_owned());
        args.push(run.eval_options.speed_bench_categories.join(","));
    }
    if !run.eval_options.speed_bench_isls.is_empty() {
        args.push("--speed-bench-isls".to_owned());
        args.push(run.eval_options.speed_bench_isls.join(","));
    }
    if !run.eval_options.speed_bench_entropies.is_empty() {
        args.push("--speed-bench-entropies".to_owned());
        args.push(run.eval_options.speed_bench_entropies.join(","));
    }
    if let Some(n) = run.eval_options.speed_bench_concurrency {
        args.push("--speed-bench-concurrency".to_owned());
        args.push(n.to_string());
    }
    if let Some(n) = run.eval_options.speed_bench_max_tokens {
        args.push("--speed-bench-max-tokens".to_owned());
        args.push(n.to_string());
    }
    if run.eval_options.speed_bench_skip_gated == Some(true) {
        args.push("--speed-bench-skip-gated".to_owned());
    }

    app.bench.log(
        id,
        format!(
            "$ {} {}",
            app.config.astrolabe.program.display(),
            args.join(" ")
        ),
    );

    let mut cmd = Command::new(&app.config.astrolabe.program);
    cmd.args(&args).current_dir(&artifact_dir);
    let timeout = Duration::from_secs(app.config.astrolabe.timeout_seconds.max(10));
    let app_log = app.clone();
    match run_streaming(cmd, timeout, Some(&mut cancel), move |line| {
        app_log.bench.log(id, line);
    })
    .await
    {
        Ok(RunOutcome::Cancelled(by)) => {
            if let Some(done) = app.bench.finish(
                id,
                BenchmarkState::Cancelled,
                Some(format!("cancelled by {by}")),
                None,
                None,
                None,
                Vec::new(),
            ) {
                audit_bench(&app, &done, "benchmark_cancelled").await;
            }
        }
        Ok(RunOutcome::TimedOut) => {
            if let Some(done) = app.bench.finish(
                id,
                BenchmarkState::Failed,
                Some(format!(
                    "astrolabe did not finish within {} s",
                    timeout.as_secs()
                )),
                None,
                None,
                None,
                Vec::new(),
            ) {
                audit_bench(&app, &done, "benchmark_finished").await;
            }
        }
        Ok(RunOutcome::Exited(status)) if status.success() => {
            let report = tokio::fs::read_to_string(&report_path)
                .await
                .ok()
                .and_then(|s| serde_json::from_str::<Value>(&s).ok());
            let parsed = report.as_ref().map(parse_astrolabe_report);
            let saved_html_path = parsed
                .as_ref()
                .and_then(|p| p.tetris.as_ref())
                .and_then(|t| t.saved_html_path.clone());
            let art_dir = artifact_dir.clone();
            let artifacts = tokio::task::spawn_blocking(move || {
                collect_artifacts(&art_dir, saved_html_path.as_deref(), &before_artifacts)
            })
            .await
            .unwrap_or_default();
            let discord_card =
                render_discord_card(&app.config.astrolabe.program, &report_path, &artifact_dir)
                    .await;
            if let Some(done) = app.bench.finish(
                id,
                BenchmarkState::Succeeded,
                None,
                report,
                parsed,
                discord_card,
                artifacts,
            ) {
                audit_bench(&app, &done, "benchmark_finished").await;
            }
        }
        Ok(RunOutcome::Exited(status)) => {
            // Even on non-zero exit (e.g. a failing eval or smoke check), capture any JSON
            // report Astrolabe wrote so the operator can inspect failure details.
            let report = tokio::fs::read_to_string(&report_path)
                .await
                .ok()
                .and_then(|s| serde_json::from_str::<Value>(&s).ok());
            let parsed = report.as_ref().map(parse_astrolabe_report);
            let saved_html_path = parsed
                .as_ref()
                .and_then(|p| p.tetris.as_ref())
                .and_then(|t| t.saved_html_path.clone());
            let art_dir = artifact_dir.clone();
            let artifacts = tokio::task::spawn_blocking(move || {
                collect_artifacts(&art_dir, saved_html_path.as_deref(), &before_artifacts)
            })
            .await
            .unwrap_or_default();
            if let Some(done) = app.bench.finish(
                id,
                BenchmarkState::Failed,
                Some(format!("astrolabe failed ({status})")),
                report,
                parsed,
                None,
                artifacts,
            ) {
                audit_bench(&app, &done, "benchmark_finished").await;
            }
        }
        Err(RunError::Spawn(err)) => {
            if let Some(done) = app.bench.finish(
                id,
                BenchmarkState::Failed,
                Some(format!("cannot run astrolabe: {err}")),
                None,
                None,
                None,
                Vec::new(),
            ) {
                audit_bench(&app, &done, "benchmark_finished").await;
            }
        }
        Err(RunError::Wait(err)) => {
            if let Some(done) = app.bench.finish(
                id,
                BenchmarkState::Failed,
                Some(format!("astrolabe error: {err}")),
                None,
                None,
                None,
                Vec::new(),
            ) {
                audit_bench(&app, &done, "benchmark_finished").await;
            }
        }
    }
}

async fn render_discord_card(
    program: &Path,
    report_path: &Path,
    artifact_dir: &Path,
) -> Option<String> {
    if !report_path.is_file() {
        return None;
    }
    let mut cmd = Command::new(program);
    cmd.args(["discord", &report_path.display().to_string()])
        .current_dir(artifact_dir)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true);
    let out = tokio::time::timeout(Duration::from_secs(10), cmd.output())
        .await
        .ok()?
        .ok()?;
    out.status
        .success()
        .then(|| String::from_utf8_lossy(&out.stdout).trim().to_owned())
        .filter(|s| !s.is_empty())
}

fn snapshot_artifact_dir(artifact_dir: &Path) -> HashMap<String, (u64, Option<SystemTime>)> {
    let mut out = HashMap::new();
    let Ok(entries) = std::fs::read_dir(artifact_dir) else {
        return out;
    };
    for entry in entries.flatten() {
        let Ok(ft) = entry.file_type() else {
            continue;
        };
        if !ft.is_file() {
            continue;
        }
        let Some(name) = entry.file_name().to_str().map(str::to_owned) else {
            continue;
        };
        let Ok(meta) = entry.metadata() else {
            continue;
        };
        out.insert(name, (meta.len(), meta.modified().ok()));
    }
    out
}

fn collect_artifacts(
    artifact_dir: &Path,
    saved_html_path: Option<&str>,
    before: &HashMap<String, (u64, Option<SystemTime>)>,
) -> Vec<BenchmarkArtifact> {
    let Ok(canonical_dir) = std::fs::canonicalize(artifact_dir) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    let mut seen = HashSet::new();

    if let Some(raw_saved) = saved_html_path.map(str::trim).filter(|s| !s.is_empty()) {
        let candidate = {
            let p = Path::new(raw_saved);
            if p.is_absolute() {
                p.to_path_buf()
            } else {
                artifact_dir.join(p)
            }
        };
        if let Ok(sym_meta) = std::fs::symlink_metadata(&candidate)
            && !sym_meta.file_type().is_symlink()
            && sym_meta.is_file()
            && let Ok(canonical) = std::fs::canonicalize(&candidate)
            && canonical.starts_with(&canonical_dir)
            && canonical.parent() == Some(canonical_dir.as_path())
            && let Some(name) = canonical.file_name().and_then(|n| n.to_str())
            && is_valid_artifact_name(name)
            && let Ok(meta) = std::fs::metadata(&canonical)
            && meta.is_file()
            && meta.len() <= MAX_ARTIFACT_BYTES
        {
            let kind = artifact_kind_for_path(&canonical).unwrap_or("html");
            seen.insert(name.to_owned());
            out.push(BenchmarkArtifact {
                name: name.to_owned(),
                kind: kind.to_owned(),
                bytes: meta.len(),
            });
        }
    }

    let mut scanned = Vec::new();
    if let Ok(entries) = std::fs::read_dir(artifact_dir) {
        for entry in entries.flatten() {
            let Ok(ft) = entry.file_type() else {
                continue;
            };
            if !ft.is_file() {
                continue;
            }
            let Some(name) = entry.file_name().to_str().map(str::to_owned) else {
                continue;
            };
            if seen.contains(&name) || !is_valid_artifact_name(&name) {
                continue;
            }
            let path = entry.path();
            let Some(kind) = artifact_kind_for_path(&path) else {
                continue;
            };
            let Ok(meta) = entry.metadata() else {
                continue;
            };
            if !meta.is_file() || meta.len() > MAX_ARTIFACT_BYTES {
                continue;
            }
            let cur_sig = (meta.len(), meta.modified().ok());
            if before.get(&name) == Some(&cur_sig) {
                continue;
            }
            let Ok(canonical) = std::fs::canonicalize(&path) else {
                continue;
            };
            if !canonical.starts_with(&canonical_dir)
                || canonical.parent() != Some(canonical_dir.as_path())
            {
                continue;
            }
            scanned.push(BenchmarkArtifact {
                name,
                kind: kind.to_owned(),
                bytes: meta.len(),
            });
        }
    }
    scanned.sort_by(|a, b| a.name.cmp(&b.name));
    for item in scanned {
        if out.len() >= MAX_ARTIFACTS_PER_RUN {
            break;
        }
        if seen.insert(item.name.clone()) {
            out.push(item);
        }
    }
    out
}

/// Remove regular artifact files (`.html`, `.svg`, `.png`, `.txt`, `.md`) in the default
/// `<state_dir>/benchmarks/artifacts` directory older than `retention_days` (when > 0) and keep
/// at most `keep_files` newest files. Never called on a user-configured `[astrolabe].output_dir`.
pub fn prune_benchmark_artifacts(artifact_dir: &Path, keep_files: usize, retention_days: u64) {
    let Ok(entries) = std::fs::read_dir(artifact_dir) else {
        return;
    };
    let cutoff = (retention_days > 0)
        .then(|| {
            SystemTime::now()
                .checked_sub(Duration::from_secs(retention_days.saturating_mul(86_400)))
        })
        .flatten();

    let mut files: Vec<(SystemTime, PathBuf)> = Vec::new();
    for entry in entries.flatten() {
        let Ok(ft) = entry.file_type() else {
            continue;
        };
        if !ft.is_file() {
            continue;
        }
        let path = entry.path();
        if artifact_kind_for_path(&path).is_none() {
            continue;
        }
        let Ok(meta) = entry.metadata() else {
            continue;
        };
        let modified = meta.modified().unwrap_or(SystemTime::UNIX_EPOCH);
        if let Some(c) = cutoff
            && modified < c
        {
            let _ = std::fs::remove_file(&path);
            continue;
        }
        files.push((modified, path));
    }

    if files.len() > keep_files {
        files.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
        let drop_count = files.len() - keep_files;
        for (_, path) in files.into_iter().take(drop_count) {
            let _ = std::fs::remove_file(&path);
        }
    }
}

/// Remove `bench-*.json` reports older than `retention_days` (when > 0) and keep at most
/// `keep_files` newest files in `report_dir`.
pub fn prune_benchmark_reports(report_dir: &Path, keep_files: usize, retention_days: u64) {
    let Ok(entries) = std::fs::read_dir(report_dir) else {
        return;
    };
    let cutoff = (retention_days > 0)
        .then(|| {
            std::time::SystemTime::now()
                .checked_sub(Duration::from_secs(retention_days.saturating_mul(86_400)))
        })
        .flatten();

    let mut files: Vec<(std::time::SystemTime, PathBuf)> = Vec::new();
    for entry in entries.flatten() {
        let path = entry.path();
        let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        if !name.starts_with("bench-") || !name.ends_with(".json") {
            continue;
        }
        let Ok(meta) = entry.metadata() else {
            continue;
        };
        if !meta.is_file() {
            continue;
        }
        let modified = meta.modified().unwrap_or(std::time::UNIX_EPOCH);
        if let Some(c) = cutoff
            && modified < c
        {
            let _ = std::fs::remove_file(&path);
            continue;
        }
        files.push((modified, path));
    }

    if files.len() > keep_files {
        files.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
        let drop_count = files.len() - keep_files;
        for (_, path) in files.into_iter().take(drop_count) {
            let _ = std::fs::remove_file(&path);
        }
    }
}
