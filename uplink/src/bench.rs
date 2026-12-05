//! Optional `astrolabe` benchmark & smoke-test runner.
//!
//! Hands off on-demand smoke checks and benchmark sweeps to an installed `astrolabe` binary
//! targeting the currently serving Flare group (resolved by Uplink; clients can only choose
//! allowlisted profiles, suites, and thinking modes). Captures the JSON report and generates a
//! Discord-ready summary card via `astrolabe discord` for `chaldea top` and Aurora.

use std::collections::VecDeque;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncRead, BufReader};
use tokio::process::Command;
use tokio::sync::{broadcast, watch};

use crate::api::App;

const LOG_LINES: usize = 400;
const HISTORY_LIMIT: usize = 10;
const PROFILES: &[&str] = &["quick", "c1", "standard", "full"];
const SUITES: &[&str] = &["all", "smoke", "prefill", "decode", "mixed"];
const THINKING_MODES: &[&str] = &["auto64", "uncap", "no-think"];

fn now_millis() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}

#[derive(Clone, Debug, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct BenchmarkRequest {
    /// Target serving group name; optional when only one group is serving.
    pub group: Option<String>,
    /// `quick` (default), `c1`, `standard` or `full`.
    pub profile: String,
    /// Subset of `all`, `smoke`, `prefill`, `decode`, `mixed` (default: `["smoke"]`).
    pub suites: Vec<String>,
    /// `auto64` (default), `uncap` or `no-think`.
    pub thinking: Option<String>,
}

impl Default for BenchmarkRequest {
    fn default() -> Self {
        Self {
            group: None,
            profile: "quick".to_owned(),
            suites: vec!["smoke".to_owned()],
            thinking: None,
        }
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct BenchmarkRun {
    pub id: u64,
    /// `running`, `succeeded`, `failed` or `cancelled`.
    pub state: &'static str,
    pub group: String,
    pub launch: String,
    pub model: Option<String>,
    pub url: String,
    pub profile: String,
    pub suites: Vec<String>,
    pub thinking: String,
    pub started_at: u64,
    pub finished_at: Option<u64>,
    pub requested_by: String,
    pub error: Option<String>,
    pub log: Vec<String>,
    pub report: Option<Value>,
    pub discord_card: Option<String>,
}

#[derive(Clone, Debug, Serialize)]
pub struct BenchmarkSummary {
    pub id: u64,
    pub state: &'static str,
    pub group: String,
    pub model: Option<String>,
    pub profile: String,
    pub suites: Vec<String>,
    pub started_at: u64,
    pub finished_at: Option<u64>,
    pub error: Option<String>,
    pub discord_card: Option<String>,
}

impl From<&BenchmarkRun> for BenchmarkSummary {
    fn from(run: &BenchmarkRun) -> Self {
        Self {
            id: run.id,
            state: run.state,
            group: run.group.clone(),
            model: run.model.clone(),
            profile: run.profile.clone(),
            suites: run.suites.clone(),
            started_at: run.started_at,
            finished_at: run.finished_at,
            error: run.error.clone(),
            discord_card: run.discord_card.clone(),
        }
    }
}

#[derive(Clone, Debug)]
pub enum BenchmarkEvent {
    State(Box<BenchmarkRun>),
    Line { id: u64, line: String },
}

pub fn benchmark_event_to_json(ev: &BenchmarkEvent) -> (&'static str, Value) {
    match ev {
        BenchmarkEvent::State(run) => ("state", json!(run)),
        BenchmarkEvent::Line { id, line } => ("line", json!({ "id": id, "line": line })),
    }
}

#[derive(Default)]
struct BenchState {
    current: Option<BenchmarkRun>,
    history: VecDeque<BenchmarkSummary>,
    cancel: Option<(u64, watch::Sender<Option<String>>)>,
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

#[derive(Debug)]
pub enum BenchError {
    BadRequest(String),
    Conflict(String),
    Unavailable(String),
}

impl Bench {
    pub fn snapshot(&self) -> (Option<BenchmarkRun>, Vec<BenchmarkSummary>) {
        let state = self.state.lock().unwrap();
        (
            state.current.clone(),
            state.history.iter().cloned().collect(),
        )
    }

    pub fn subscribe(&self) -> broadcast::Receiver<BenchmarkEvent> {
        self.events.subscribe()
    }

    pub fn cancel(&self, key: &str) -> Result<BenchmarkRun, String> {
        let mut state = self.state.lock().unwrap();
        let BenchState {
            current, cancel, ..
        } = &mut *state;
        let Some(run) = current.as_mut().filter(|r| r.state == "running") else {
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
            let mut state = self.state.lock().unwrap();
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

    fn finish(
        &self,
        id: u64,
        status: &'static str,
        error: Option<String>,
        report: Option<Value>,
        discord_card: Option<String>,
    ) -> Option<BenchmarkRun> {
        let finished = {
            let mut state = self.state.lock().unwrap();
            if state.cancel.as_ref().is_some_and(|(cid, _)| *cid == id) {
                state.cancel = None;
            }
            let finished = {
                let run = state.current.as_mut().filter(|r| r.id == id)?;
                run.state = status;
                run.finished_at = Some(now_millis());
                run.error = error;
                run.report = report;
                run.discord_card = discord_card;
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

fn validate_request(req: &BenchmarkRequest) -> Result<(String, Vec<String>, String), BenchError> {
    let profile = req.profile.trim().to_ascii_lowercase();
    if !PROFILES.contains(&profile.as_str()) {
        return Err(BenchError::BadRequest(format!(
            "profile must be one of: {}",
            PROFILES.join(", ")
        )));
    }
    let suites: Vec<String> = if req.suites.is_empty() {
        vec!["smoke".to_owned()]
    } else {
        req.suites
            .iter()
            .map(|s| s.trim().to_ascii_lowercase())
            .collect()
    };
    for s in &suites {
        if !SUITES.contains(&s.as_str()) {
            return Err(BenchError::BadRequest(format!(
                "suite '{s}' must be one of: {}",
                SUITES.join(", ")
            )));
        }
    }
    let thinking = req
        .thinking
        .as_deref()
        .map(|s| s.trim().to_ascii_lowercase())
        .unwrap_or_else(|| "auto64".to_owned());
    if !THINKING_MODES.contains(&thinking.as_str()) {
        return Err(BenchError::BadRequest(format!(
            "thinking must be one of: {}",
            THINKING_MODES.join(", ")
        )));
    }
    Ok((profile, suites, thinking))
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

async fn forward(app: Arc<App>, id: u64, stream: impl AsyncRead + Unpin) {
    let mut reader = BufReader::new(stream).lines();
    while let Ok(Some(line)) = reader.next_line().await {
        app.bench.log(id, line);
    }
}

pub async fn start(
    app: &Arc<App>,
    req: BenchmarkRequest,
    key: &str,
) -> Result<BenchmarkRun, BenchError> {
    let (profile, suites, thinking) = validate_request(&req)?;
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
        let addrs = crate::ssh::load_orbit_addresses(app.config.orbit_config.as_deref());
        if let Some(ip) = addrs.get(&host) {
            url = format!("http://{ip}:{port}");
        }
    }

    let (run, cancel_rx) = {
        let mut state = app.bench.state.lock().unwrap();
        if state.current.as_ref().is_some_and(|r| r.state == "running") {
            return Err(BenchError::Conflict("a benchmark is already running".into()));
        }
        let id = app.bench.next.fetch_add(1, Ordering::Relaxed) + 1;
        let run = BenchmarkRun {
            id,
            state: "running",
            group,
            launch,
            model,
            url,
            profile,
            suites,
            thinking,
            started_at: now_millis(),
            finished_at: None,
            requested_by: key.to_owned(),
            error: None,
            log: Vec::new(),
            report: None,
            discord_card: None,
        };
        let (tx, rx) = watch::channel(None);
        state.current = Some(run.clone());
        state.cancel = Some((id, tx));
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
    let _ = tokio::fs::create_dir_all(&report_dir).await;
    let report_path: PathBuf = report_dir.join(format!("bench-{}-{id}.json", run.started_at));
    prune_benchmark_reports(
        &report_dir,
        app.config.retention.benchmark_keep_files,
        app.config.retention.benchmark_retention_days,
    );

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

    app.bench.log(
        id,
        format!(
            "$ {} {}",
            app.config.astrolabe.program.display(),
            args.join(" ")
        ),
    );

    let mut cmd = Command::new(&app.config.astrolabe.program);
    cmd.args(&args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    let mut child = match cmd.spawn() {
        Ok(c) => c,
        Err(err) => {
            if let Some(done) =
                app.bench
                    .finish(id, "failed", Some(format!("cannot run astrolabe: {err}")), None, None)
            {
                audit_bench(&app, &done, "benchmark_finished").await;
            }
            return;
        }
    };

    let readers = [
        tokio::spawn(forward(
            app.clone(),
            id,
            child.stdout.take().expect("piped"),
        )),
        tokio::spawn(forward(
            app.clone(),
            id,
            child.stderr.take().expect("piped"),
        )),
    ];

    let timeout = Duration::from_secs(app.config.astrolabe.timeout_seconds.max(10));
    enum Outcome {
        Exited(std::io::Result<std::process::ExitStatus>),
        TimedOut,
        Cancelled(String),
    }
    let outcome = tokio::select! {
        res = tokio::time::timeout(timeout, child.wait()) => match res {
            Ok(st) => Outcome::Exited(st),
            Err(_) => Outcome::TimedOut,
        },
        val = cancel.wait_for(Option::is_some) => {
            let by = val
                .ok()
                .and_then(|v| v.clone())
                .unwrap_or_else(|| "operator".to_owned());
            Outcome::Cancelled(by)
        }
    };

    match outcome {
        Outcome::Cancelled(by) => {
            let _ = child.start_kill();
            let _ = tokio::time::timeout(Duration::from_secs(2), child.wait()).await;
            for r in &readers {
                r.abort();
            }
            if let Some(done) =
                app.bench
                    .finish(id, "cancelled", Some(format!("cancelled by {by}")), None, None)
            {
                audit_bench(&app, &done, "benchmark_cancelled").await;
            }
        }
        Outcome::TimedOut => {
            let _ = child.start_kill();
            let _ = tokio::time::timeout(Duration::from_secs(2), child.wait()).await;
            for r in &readers {
                r.abort();
            }
            if let Some(done) = app.bench.finish(
                id,
                "failed",
                Some(format!(
                    "astrolabe did not finish within {} s",
                    timeout.as_secs()
                )),
                None,
                None,
            ) {
                audit_bench(&app, &done, "benchmark_finished").await;
            }
        }
        Outcome::Exited(res) => {
            for r in readers {
                let _ = r.await;
            }
            match res {
                Ok(status) if status.success() => {
                    let report = tokio::fs::read_to_string(&report_path)
                        .await
                        .ok()
                        .and_then(|s| serde_json::from_str::<Value>(&s).ok());
                    let discord_card = render_discord_card(&app.config.astrolabe.program, &report_path).await;
                    if let Some(done) =
                        app.bench
                            .finish(id, "succeeded", None, report, discord_card)
                    {
                        audit_bench(&app, &done, "benchmark_finished").await;
                    }
                }
                Ok(status) => {
                    if let Some(done) = app.bench.finish(
                        id,
                        "failed",
                        Some(format!("astrolabe failed ({status})")),
                        None,
                        None,
                    ) {
                        audit_bench(&app, &done, "benchmark_finished").await;
                    }
                }
                Err(err) => {
                    if let Some(done) = app.bench.finish(
                        id,
                        "failed",
                        Some(format!("astrolabe error: {err}")),
                        None,
                        None,
                    ) {
                        audit_bench(&app, &done, "benchmark_finished").await;
                    }
                }
            }
        }
    }
}

async fn render_discord_card(program: &Path, report_path: &Path) -> Option<String> {
    if !report_path.is_file() {
        return None;
    }
    let mut cmd = Command::new(program);
    cmd.args(["discord", &report_path.display().to_string()])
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

/// Remove `bench-*.json` reports older than `retention_days` (when > 0) and keep at most
/// `keep_files` newest files in `report_dir`.
pub fn prune_benchmark_reports(report_dir: &Path, keep_files: usize, retention_days: u64) {
    let Ok(entries) = std::fs::read_dir(report_dir) else {
        return;
    };
    let cutoff = (retention_days > 0).then(|| {
        std::time::SystemTime::now()
            .checked_sub(Duration::from_secs(retention_days.saturating_mul(86_400)))
    }).flatten();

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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prunes_oldest_benchmark_reports_to_keep_cap() {
        let dir = std::env::temp_dir().join(format!("chaldea-bench-prune-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        for i in 1..=5 {
            std::fs::write(dir.join(format!("bench-100000{i}-{i}.json")), "{}").unwrap();
            std::thread::sleep(Duration::from_millis(5));
        }
        // Unrelated file is untouched.
        std::fs::write(dir.join("notes.txt"), "keep").unwrap();

        prune_benchmark_reports(&dir, 2, 0);

        let mut remaining: Vec<String> = std::fs::read_dir(&dir)
            .unwrap()
            .filter_map(|e| e.ok())
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .collect();
        remaining.sort();
        assert_eq!(
            remaining,
            vec!["bench-1000004-4.json", "bench-1000005-5.json", "notes.txt"]
        );

        let _ = std::fs::remove_dir_all(&dir);
    }
}
