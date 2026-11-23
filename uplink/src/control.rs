//! Starting, stopping and switching groups.
//!
//! One operation runs at a time. A request returns at once with the operation, which a task
//! then carries through its phases; `GET /api/operation` shows it while it runs and after it
//! ended. Uplink never restarts anything by itself: a failed start stays failed, with the
//! launch's output in the operation's log.
//!
//! The phases of a start are `preparing` (the configured `pre_start` command), `starting`
//! (`flare orbit run --name NAME --detach`) and `loading` (until rank zero's metrics appear in
//! the metrics stream). A switch stops the groups holding the target's nodes first.

use std::process::{ExitStatus, Stdio};
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use serde::Serialize;
use serde_json::json;
use tokio::io::{AsyncBufReadExt, AsyncRead, BufReader};
use tokio::process::Command;

use crate::api::App;
use crate::flare::Ls;

/// Lines of command output an operation keeps.
const LOG_LINES: usize = 400;
/// How often a start looks for its launch in the metrics stream.
const POLL: Duration = Duration::from_millis(250);
/// How long `flare orbit stop` may take; it waits for the ranks to drain.
const STOP_TIMEOUT: Duration = Duration::from_secs(600);
/// How long the retained output of a failed launch is read for.
const TAIL_TIMEOUT: Duration = Duration::from_secs(3);

#[derive(Clone, Debug, Serialize)]
pub struct Operation {
    pub id: u64,
    /// `start`, `stop` or `switch`.
    pub kind: &'static str,
    /// The group to start, or to stop for a `stop`.
    pub group: String,
    /// Groups a switch stops first.
    pub stops: Vec<String>,
    /// `running`, `succeeded` or `failed`.
    pub state: &'static str,
    /// `stopping`, `preparing`, `starting`, `loading`, then `serving` or `stopped`.
    pub phase: &'static str,
    /// The launch a start created.
    pub launch: Option<String>,
    pub error: Option<String>,
    /// Unix milliseconds.
    pub started_at: u64,
    pub finished_at: Option<u64>,
    /// Name of the API key that asked.
    pub requested_by: String,
    /// Output of the commands the operation ran, oldest first.
    pub log: Vec<String>,
}

/// The operation in progress, or the last one.
#[derive(Default)]
pub struct Control {
    current: Mutex<Option<Operation>>,
    next: AtomicU64,
}

fn now_millis() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}

impl Control {
    pub fn snapshot(&self) -> Option<Operation> {
        self.current.lock().unwrap().clone()
    }

    /// Record a new operation, unless one is running; that one is returned instead.
    fn begin(
        &self,
        kind: &'static str,
        group: &str,
        stops: Vec<String>,
        key: &str,
    ) -> Result<Operation, Box<Operation>> {
        let mut current = self.current.lock().unwrap();
        if let Some(running) = current.as_ref().filter(|op| op.state == "running") {
            return Err(Box::new(running.clone()));
        }
        let operation = Operation {
            id: self.next.fetch_add(1, Ordering::Relaxed) + 1,
            kind,
            group: group.to_owned(),
            phase: if kind == "start" {
                "preparing"
            } else {
                "stopping"
            },
            stops,
            state: "running",
            launch: None,
            error: None,
            started_at: now_millis(),
            finished_at: None,
            requested_by: key.to_owned(),
            log: Vec::new(),
        };
        *current = Some(operation.clone());
        Ok(operation)
    }

    fn update(&self, id: u64, change: impl FnOnce(&mut Operation)) {
        if let Some(operation) = self
            .current
            .lock()
            .unwrap()
            .as_mut()
            .filter(|op| op.id == id)
        {
            change(operation);
        }
    }

    fn log(&self, id: u64, line: String) {
        self.update(id, |operation| {
            if operation.log.len() == LOG_LINES {
                operation.log.remove(0);
            }
            operation.log.push(line);
        });
    }

    fn phase(&self, id: u64, phase: &'static str) {
        self.update(id, |operation| operation.phase = phase);
    }
}

/// Why a request cannot become an operation.
#[derive(Debug)]
pub enum Refusal {
    /// No saved group has the name.
    Unknown(String),
    /// The group already runs (start, switch) or does not run (stop).
    State(String),
    /// Other running groups hold the target's nodes; a start does not stop them.
    Held { group: String, holders: Vec<String> },
    /// A group that would be stopped is working on requests, and the request did not force it.
    Active {
        group: String,
        active: u64,
        pending: u64,
    },
    /// Another operation is running.
    Busy(Box<Operation>),
}

/// Names of the running groups with a rank on one of `nodes`, or on any node when the
/// definition names none. Groups on these nodes share their GPUs with the target.
fn holders(ls: &Ls, nodes: &[String]) -> Vec<String> {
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

fn running(ls: &Ls, name: &str) -> bool {
    ls.nodes
        .iter()
        .flat_map(|node| &node.groups)
        .any(|run| run.running && run.name == name)
}

/// Append one line per event to the audit log; failures to write are reported, not fatal.
fn audit(app: &App, operation: &Operation, event: &str) {
    use std::io::Write;
    let line = json!({
        "at": now_millis(), "event": event, "operation": operation.id, "kind": operation.kind,
        "group": operation.group, "stops": operation.stops, "key": operation.requested_by,
        "state": operation.state, "launch": operation.launch, "error": operation.error,
    });
    let path = app.state_directory.join("audit.jsonl");
    let written = std::fs::create_dir_all(&app.state_directory).and_then(|()| {
        let mut file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)?;
        writeln!(file, "{line}")
    });
    if let Err(error) = written {
        eprintln!("uplink: cannot write {}: {error}", path.display());
    }
}

async fn forward(
    app: Arc<App>,
    id: u64,
    stream: impl AsyncRead + Unpin,
    lines: Arc<Mutex<Vec<String>>>,
) {
    let mut reader = BufReader::new(stream).lines();
    while let Ok(Some(line)) = reader.next_line().await {
        app.control.log(id, line.clone());
        lines.lock().unwrap().push(line);
    }
}

/// Run a command to its end, copying its output into the operation's log. Returns its exit
/// status and its output lines.
async fn run_logged(
    app: &Arc<App>,
    id: u64,
    mut command: Command,
    what: &str,
    timeout: Duration,
) -> Result<(ExitStatus, Vec<String>), String> {
    command
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    let mut child = command
        .spawn()
        .map_err(|error| format!("cannot run {what}: {error}"))?;
    let lines = Arc::new(Mutex::new(Vec::new()));
    let readers = [
        tokio::spawn(forward(
            app.clone(),
            id,
            child.stdout.take().expect("piped"),
            lines.clone(),
        )),
        tokio::spawn(forward(
            app.clone(),
            id,
            child.stderr.take().expect("piped"),
            lines.clone(),
        )),
    ];
    let status = match tokio::time::timeout(timeout, child.wait()).await {
        Ok(status) => status.map_err(|error| format!("{what}: {error}"))?,
        Err(_) => {
            let _ = child.start_kill();
            return Err(format!(
                "{what} did not finish within {} s",
                timeout.as_secs()
            ));
        }
    };
    for reader in readers {
        let _ = reader.await;
    }
    let lines = std::mem::take(&mut *lines.lock().unwrap());
    Ok((status, lines))
}

fn last_error(lines: &[String]) -> &str {
    lines
        .iter()
        .rev()
        .map(|line| line.trim())
        .find(|line| !line.is_empty())
        .unwrap_or("no output")
}

async fn stop_group(app: &Arc<App>, id: u64, name: &str) -> Result<(), String> {
    app.control.phase(id, "stopping");
    app.control.log(id, format!("$ flare orbit stop {name}"));
    let what = format!("flare orbit stop {name}");
    let (status, lines) = run_logged(app, id, app.flare.stop(name), &what, STOP_TIMEOUT).await?;
    if !status.success() {
        return Err(format!("{what} failed ({status}): {}", last_error(&lines)));
    }
    Ok(())
}

/// The configured `pre_start` command. Its failure is logged and does not stop the start: the
/// command prepares the nodes (for example by dropping the file cache), it is not a condition.
async fn prepare(app: &Arc<App>, id: u64, name: &str, nodes: &[String]) {
    let Some((program, arguments)) = app.config.pre_start.split_first() else {
        return;
    };
    app.control.phase(id, "preparing");
    app.control
        .log(id, format!("$ {}", app.config.pre_start.join(" ")));
    let mut command = Command::new(program);
    command
        .args(arguments)
        .env("CHALDEA_GROUP", name)
        .env("CHALDEA_NODES", nodes.join(" "));
    let timeout = Duration::from_secs(app.config.pre_start_timeout_seconds);
    let outcome = match run_logged(app, id, command, "the pre-start command", timeout).await {
        Ok((status, _)) if status.success() => return,
        Ok((status, _)) => format!("the pre-start command failed ({status})"),
        Err(error) => error,
    };
    app.control.log(id, format!("{outcome}; starting anyway"));
}

/// The launch identifier in `group LAUNCH started; once loaded, ...`.
fn started_launch(lines: &[String]) -> Option<String> {
    lines.iter().find_map(|line| {
        let rest = line.strip_prefix("group ")?;
        let (launch, rest) = rest.split_once(' ')?;
        rest.starts_with("started;").then(|| launch.to_owned())
    })
}

/// Read what the agents retained of a launch's output into the operation's log.
async fn tail(app: &Arc<App>, id: u64, launch: &str) {
    app.control
        .log(id, format!("$ flare orbit attach {launch}"));
    let what = format!("flare orbit attach {launch}");
    // A launch that still runs keeps the stream open; the timeout ends the read.
    let _ = run_logged(app, id, app.flare.attach(launch), &what, TAIL_TIMEOUT).await;
}

async fn start_group(app: &Arc<App>, id: u64, name: &str, nodes: &[String]) -> Result<(), String> {
    prepare(app, id, name, nodes).await;
    app.control.phase(id, "starting");
    app.control
        .log(id, format!("$ flare orbit run --name {name} --detach"));
    let what = format!("flare orbit run --name {name} --detach");
    // No short limit: a definition whose core is not on the nodes copies it before returning.
    let limit = Duration::from_secs(app.config.start_timeout_seconds);
    let (status, lines) = run_logged(app, id, app.flare.run(name), &what, limit).await?;
    if !status.success() {
        return Err(format!("{what} failed ({status}): {}", last_error(&lines)));
    }
    let launch = started_launch(&lines)
        .ok_or_else(|| format!("{what} did not name the launch it started"))?;
    app.control.update(id, |operation| {
        operation.launch = Some(launch.clone());
        operation.phase = "loading";
    });

    let deadline = Instant::now() + limit;
    let mut checked = Instant::now();
    loop {
        match app.store.launch(&launch) {
            Some(state) if state.serving => return Ok(()),
            Some(state) if !state.running => {
                tail(app, id, &launch).await;
                return Err(format!(
                    "launch {launch} exited with status {} before serving",
                    state.exit.unwrap_or(-1)
                ));
            }
            _ => {}
        }
        // Without the metrics stream a launch that died would go unnoticed; ask the listing.
        if !app.store.alive() && checked.elapsed() >= Duration::from_secs(5) {
            checked = Instant::now();
            if let Ok(ls) = app.flare.ls().await {
                let runs: Vec<_> = ls
                    .nodes
                    .iter()
                    .flat_map(|node| &node.groups)
                    .filter(|run| run.id == launch)
                    .collect();
                if !runs.is_empty() && runs.iter().all(|run| !run.running) {
                    tail(app, id, &launch).await;
                    return Err(format!("launch {launch} exited before serving"));
                }
            }
        }
        if Instant::now() >= deadline {
            return Err(format!(
                "launch {launch} did not serve within {} s; it is left running",
                limit.as_secs()
            ));
        }
        tokio::time::sleep(POLL).await;
    }
}

/// Carry an operation to its end and record the result.
async fn carry(app: Arc<App>, operation: Operation, nodes: Vec<String>) {
    let id = operation.id;
    audit(&app, &operation, "requested");
    let result = async {
        for name in &operation.stops {
            stop_group(&app, id, name).await?;
        }
        match operation.kind {
            "stop" => stop_group(&app, id, &operation.group).await,
            _ => start_group(&app, id, &operation.group, &nodes).await,
        }
    }
    .await;
    app.control.update(id, |operation| {
        operation.finished_at = Some(now_millis());
        match &result {
            Ok(()) => {
                operation.state = "succeeded";
                operation.phase = if operation.kind == "stop" {
                    "stopped"
                } else {
                    "serving"
                };
            }
            Err(error) => {
                operation.state = "failed";
                operation.error = Some(error.clone());
            }
        }
    });
    app.invalidate().await;
    if let Some(finished) = app
        .control
        .snapshot()
        .filter(|operation| operation.id == id)
    {
        audit(&app, &finished, "finished");
    }
}

/// Start `name`, a saved group. Refused while other groups hold its nodes.
pub async fn start(app: &Arc<App>, name: &str, key: &str) -> Result<Operation, Refusal> {
    request(app, "start", name, key, false).await
}

/// Stop the groups holding `name`'s nodes, then start it. Without `force` it is refused while
/// one of those groups works on requests.
pub async fn switch(
    app: &Arc<App>,
    name: &str,
    key: &str,
    force: bool,
) -> Result<Operation, Refusal> {
    request(app, "switch", name, key, force).await
}

/// Stop `name`, a running group, saved or not. Without `force` it is refused while the group
/// works on requests.
pub async fn stop(
    app: &Arc<App>,
    name: &str,
    key: &str,
    force: bool,
) -> Result<Operation, Refusal> {
    request(app, "stop", name, key, force).await
}

/// The first of `groups` that is working on or queueing requests.
fn active(app: &App, groups: &[String]) -> Option<Refusal> {
    groups.iter().find_map(|group| {
        let (active, pending) = app.store.activity(group)?;
        (active + pending > 0).then(|| Refusal::Active {
            group: group.clone(),
            active,
            pending,
        })
    })
}

async fn request(
    app: &Arc<App>,
    kind: &'static str,
    name: &str,
    key: &str,
    force: bool,
) -> Result<Operation, Refusal> {
    // Decide on a fresh listing, not a cached one.
    app.invalidate().await;
    let ls = app
        .ls()
        .await
        .map_err(|error| Refusal::State(format!("cannot list the groups: {error}")))?;
    let (stops, nodes) = if kind == "stop" {
        if !running(&ls, name) {
            return Err(Refusal::State(format!("group {name} is not running")));
        }
        if let Some(refusal) = active(app, &[name.to_owned()]).filter(|_| !force) {
            return Err(refusal);
        }
        (Vec::new(), Vec::new())
    } else {
        let saved = ls
            .saved
            .iter()
            .find(|saved| saved.name == name)
            .ok_or_else(|| Refusal::Unknown(name.to_owned()))?;
        if running(&ls, name) {
            return Err(Refusal::State(format!("group {name} is already running")));
        }
        let holders = holders(&ls, &saved.nodes);
        if kind == "start" && !holders.is_empty() {
            return Err(Refusal::Held {
                group: name.to_owned(),
                holders,
            });
        }
        if let Some(refusal) = active(app, &holders).filter(|_| !force) {
            return Err(refusal);
        }
        (holders, saved.nodes.clone())
    };
    let operation = app
        .control
        .begin(kind, name, stops, key)
        .map_err(Refusal::Busy)?;
    tokio::spawn(carry(app.clone(), operation.clone(), nodes));
    Ok(operation)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_launch_is_read_from_the_started_line() {
        let lines: Vec<String> = [
            "placement of glm53f (gb10, 2 hosts):",
            "group glm53f-20261119T035303Z-f95d: 2 ranks, rendezvous 10.0.100.10:29800",
            "group glm53f-20261119T035303Z-f95d started; once loaded, rank zero on spark-ky00 serves http://spark-ky00:7777",
        ]
        .iter()
        .map(|line| (*line).to_owned())
        .collect();
        assert_eq!(
            started_launch(&lines).as_deref(),
            Some("glm53f-20261119T035303Z-f95d")
        );
        assert_eq!(started_launch(&lines[..2]), None);
        assert_eq!(
            last_error(&lines[..1]),
            "placement of glm53f (gb10, 2 hosts):"
        );
    }

    #[test]
    fn holders_are_the_running_groups_on_the_targets_nodes() {
        let ls: Ls = serde_json::from_str(include_str!(
            "../tests/fixtures/captures/flare-20261119T035209Z/ls.json"
        ))
        .unwrap();
        assert_eq!(holders(&ls, &[]), ["glm53f"]);
        assert_eq!(holders(&ls, &["spark-ky01".to_owned()]), ["glm53f"]);
        assert!(holders(&ls, &["elsewhere".to_owned()]).is_empty());
        assert!(running(&ls, "glm53f"));
        assert!(!running(&ls, "mimo26f"));
        let stopped: Ls = serde_json::from_str(include_str!(
            "../tests/fixtures/captures/flare-20261119T035209Z/ls-stopped.json"
        ))
        .unwrap();
        assert!(holders(&stopped, &[]).is_empty());
    }

    #[test]
    fn one_operation_runs_at_a_time() {
        let control = Control::default();
        let first = control
            .begin("switch", "mimo26f", vec!["glm53f".into()], "aurora")
            .unwrap();
        assert_eq!(
            (first.id, first.state, first.phase),
            (1, "running", "stopping")
        );
        let busy = control
            .begin("stop", "glm53f", Vec::new(), "aurora")
            .unwrap_err();
        assert_eq!(busy.id, 1);
        control.update(1, |operation| operation.state = "failed");
        let second = control
            .begin("start", "glm53f", Vec::new(), "aurora")
            .unwrap();
        assert_eq!((second.id, second.phase), (2, "preparing"));
        for n in 0..LOG_LINES + 5 {
            control.log(2, format!("line {n}"));
        }
        let log = control.snapshot().unwrap().log;
        assert_eq!(log.len(), LOG_LINES);
        assert_eq!(log[0], "line 5");
    }
}
