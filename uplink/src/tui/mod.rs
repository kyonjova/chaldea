//! `chaldea top`: terminal operator console for a Flare cluster backed by Uplink.

pub mod client;
mod input;
mod presets;
pub mod render;
pub mod state;
pub mod term;
pub mod theme;
pub mod ui;

use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde_json::{Value, json};
use tokio::sync::mpsc;

use crate::Failure;
use crate::config::Config;

use self::client::{ClientEvent, UplinkClient};
use self::render::{RenderCtx, render_frame};
use self::state::{ClusterState, ConfirmAction, LogsPane, Modal, demo_state};
use self::term::{RawTerminal, is_tty, take_resized, terminal_size};
use self::theme::{CapStyle, THEMES, Theme, resolve_caps, resolve_theme};

pub struct TopOptions {
    pub url: Option<String>,
    pub key: Option<String>,
    pub ca_cert: Option<PathBuf>,
    pub theme: Option<String>,
    pub caps: Option<String>,
    pub once: bool,
    pub demo: bool,
    pub list_themes: bool,
    pub cols: Option<usize>,
    pub rows: Option<usize>,
}

fn epoch_secs() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs_f64())
        .unwrap_or(0.0)
}

fn default_url_and_ca(config_dir: &Path) -> (String, Option<PathBuf>) {
    let env_ca = std::env::var_os("CHALDEA_CA_CERT")
        .filter(|v| !v.is_empty())
        .map(PathBuf::from);
    if let Ok(env_url) = std::env::var("CHALDEA_URL")
        && !env_url.trim().is_empty()
    {
        return (env_url, env_ca);
    }
    let cfg = Config::load(config_dir).unwrap_or_default();
    let host_port = cfg
        .listen
        .strip_prefix("0.0.0.0:")
        .map(|p| format!("127.0.0.1:{p}"))
        .or_else(|| {
            cfg.listen
                .strip_prefix("[::]:")
                .map(|p| format!("[::1]:{p}"))
        })
        .unwrap_or(cfg.listen);
    let scheme = if cfg.tls.is_some() { "https" } else { "http" };
    let ca = env_ca.or_else(|| cfg.tls.map(|t| crate::tls::default_ca_for(&t.cert)));
    (format!("{scheme}://{host_port}"), ca)
}

fn is_local_uplink_target(config_dir: &Path, url: &str) -> bool {
    let Some((host, _)) = crate::prom::parse_http_url(url) else {
        return false;
    };
    if matches!(host.as_str(), "127.0.0.1" | "localhost" | "::1") {
        return true;
    }
    if let Ok(cfg) = Config::load(config_dir)
        && cfg
            .public_host
            .as_deref()
            .is_some_and(|h| h.eq_ignore_ascii_case(&host))
    {
        return true;
    }
    crate::init::detect_lan_ip().is_some_and(|ip| ip.eq_ignore_ascii_case(&host))
}

fn resolve_key(
    config_dir: &Path,
    target_url: &str,
    explicit: Option<String>,
) -> Result<String, Failure> {
    if let Some(k) = explicit
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty())
    {
        return Ok(k);
    }
    if let Ok(k) = std::env::var("CHALDEA_API_KEY") {
        let trimmed = k.trim();
        if !trimmed.is_empty() {
            return Ok(trimmed.to_owned());
        }
    }
    // On the controller host (where `keys.toml` lives locally), auto-load or provision
    // `<config-dir>/top.key` (mode 0600) so `chaldea top` works out of the box without
    // requiring `CHALDEA_API_KEY` to be exported manually.
    if config_dir.join("keys.toml").is_file()
        && is_local_uplink_target(config_dir, target_url)
        && let Ok(secret) = crate::keys::ensure_local_top_key(config_dir)
    {
        return Ok(secret);
    }
    // On remote clients, allow an operator-saved `<config-dir>/top.key` as a fallback.
    if let Some(saved) = crate::keys::read_local_top_key(config_dir) {
        return Ok(saved);
    }
    Err("missing Uplink API key; pass --key KEY, set CHALDEA_API_KEY, or save it in ~/.config/chaldea/top.key (mode 0600)".into())
}

pub fn print_themes() {
    let active = resolve_theme(None).name;
    for t in THEMES {
        let mark = if t.name == active { " (active)" } else { "" };
        println!("{:<12}{mark} — {}", t.name, t.desc);
    }
}

pub fn run(config_dir: &Path, opts: TopOptions) -> Result<(), Failure> {
    if opts.list_themes {
        print_themes();
        return Ok(());
    }

    let theme = resolve_theme(opts.theme.as_deref());
    let caps = resolve_caps(opts.caps.as_deref());

    if opts.demo {
        let (dcols, drows) = terminal_size();
        let cols = opts.cols.unwrap_or(dcols);
        let rows = opts.rows.unwrap_or(drows);
        let st = demo_state();
        let ctx = RenderCtx {
            theme,
            caps,
            state: &st,
            logs: None,
            modal: None,
            toast: None,
            paused: false,
            now_s: 100.3,
        };
        let frame = render_frame(&ctx, cols, rows)
            .replace("\x1b[H", "")
            .replace("\x1b[J", "");
        println!("{frame}");
        return Ok(());
    }

    let (def_url, def_ca) = default_url_and_ca(config_dir);
    let url = opts.url.unwrap_or(def_url);
    let ca_cert = opts.ca_cert.or(def_ca);
    let key = resolve_key(config_dir, &url, opts.key)?;
    let client =
        UplinkClient::new_with_ca(&url, key, ca_cert).map_err(|e| -> Failure { e.into() })?;

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()?;

    if opts.once || !is_tty() {
        let mut st = ClusterState::default();
        let fetch_err: Option<String> = rt.block_on(async {
            match client.get_json("/api/metrics?window=600").await {
                Ok(metrics) => st.apply_history(&metrics),
                Err(err) => return Some(format!("cannot reach {url}/api/metrics: {err}")),
            }
            if let Ok(cluster) = client.get_json("/api/cluster").await {
                st.apply_cluster(&cluster);
            }
            if let Ok(groups) = client.get_json("/api/groups").await {
                st.apply_groups(&groups);
            }
            None
        });
        if let Some(err) = fetch_err {
            return Err(err.into());
        }
        let (dcols, drows) = terminal_size();
        let cols = opts.cols.unwrap_or(dcols);
        let rows = opts.rows.unwrap_or(drows);
        let ctx = RenderCtx {
            theme,
            caps,
            state: &st,
            logs: None,
            modal: None,
            toast: None,
            paused: false,
            now_s: epoch_secs(),
        };
        let frame = render_frame(&ctx, cols, rows)
            .replace("\x1b[H", "")
            .replace("\x1b[J", "");
        println!("{frame}");
        return Ok(());
    }

    let raw = RawTerminal::enter()?;
    let (ev_tx, mut ev_rx) = mpsc::channel::<ClientEvent>(128);
    let (action_tx, mut action_rx) = mpsc::channel::<ActionReq>(16);
    let (action_res_tx, mut action_res_rx) = mpsc::channel::<ActionResult>(16);

    // Background SSE metrics stream with auto-reconnect (backfilling initial sparkline history).
    {
        let c = client.clone();
        let tx = ev_tx.clone();
        rt.spawn(async move {
            if let Ok(hist) = c.get_json("/api/metrics?window=600").await {
                let _ = tx.send(ClientEvent::History(hist)).await;
            }
            loop {
                match c.stream_metrics(&tx).await {
                    Ok(()) => {
                        let _ = tx
                            .send(ClientEvent::Disconnected("stream closed".into()))
                            .await;
                    }
                    Err(e) => {
                        let _ = tx.send(ClientEvent::Disconnected(e)).await;
                    }
                }
                tokio::time::sleep(Duration::from_secs(2)).await;
            }
        });
    }

    // Background poller for `/api/groups`, `/api/cluster`, and `/api/operation`.
    {
        let c = client.clone();
        let tx = ev_tx.clone();
        rt.spawn(async move {
            let mut ticks = 0u64;
            loop {
                if let Ok(groups) = c.get_json("/api/groups").await {
                    let _ = tx.send(ClientEvent::Groups(groups)).await;
                }
                if ticks.is_multiple_of(3)
                    && let Ok(cluster) = c.get_json("/api/cluster").await
                {
                    let _ = tx.send(ClientEvent::Cluster(cluster)).await;
                }
                if let Ok(op) = c.get_json("/api/operation").await {
                    let _ = tx.send(ClientEvent::Operation(op)).await;
                }
                if ticks.is_multiple_of(2)
                    && let Ok(bench) = c.get_json("/api/benchmark").await
                {
                    let _ = tx.send(ClientEvent::Benchmark(bench)).await;
                }
                ticks += 1;
                tokio::time::sleep(Duration::from_millis(800)).await;
            }
        });
    }

    // Background executor for user control commands and live log streams.
    {
        let c = client.clone();
        let log_tx = ev_tx.clone();
        rt.spawn(async move {
            let mut log_task: Option<tokio::task::JoinHandle<()>> = None;
            while let Some(req) = action_rx.recv().await {
                match req {
                    ActionReq::Start { group } => {
                        let res =
                            post_control(&c, &format!("/api/groups/{group}/start"), None).await;
                        let _ = action_res_tx.send(res).await;
                    }
                    ActionReq::Switch { to, force, drain } => {
                        let body = json!({ "to": to, "force": force, "drain": drain }).to_string();
                        let res = post_control(&c, "/api/switch", Some(&body)).await;
                        let _ = action_res_tx.send(res).await;
                    }
                    ActionReq::Stop {
                        group,
                        force,
                        drain,
                    } => {
                        let body = json!({ "force": force, "drain": drain }).to_string();
                        let res =
                            post_control(&c, &format!("/api/groups/{group}/stop"), Some(&body))
                                .await;
                        let _ = action_res_tx.send(res).await;
                    }
                    ActionReq::ServiceStart { id } => {
                        let res =
                            post_control(&c, &format!("/api/services/{id}/start"), None).await;
                        let _ = action_res_tx.send(res).await;
                    }
                    ActionReq::ServiceStop { id, force } => {
                        let body = json!({ "force": force }).to_string();
                        let res =
                            post_control(&c, &format!("/api/services/{id}/stop"), Some(&body))
                                .await;
                        let _ = action_res_tx.send(res).await;
                    }
                    ActionReq::CancelOperation => {
                        let res = post_control(&c, "/api/operation/cancel", None).await;
                        let _ = action_res_tx.send(res).await;
                    }
                    ActionReq::RunBenchmark {
                        group,
                        profile,
                        suites,
                        skip_gated,
                    } => {
                        let mut obj = serde_json::Map::new();
                        if let Some(g) = group {
                            obj.insert("group".into(), json!(g));
                        }
                        obj.insert("profile".into(), json!(profile));
                        obj.insert("suites".into(), json!(suites));
                        if skip_gated {
                            obj.insert("speed_bench_skip_gated".into(), json!(true));
                        }
                        let body = serde_json::Value::Object(obj).to_string();
                        let res = post_control(&c, "/api/benchmark", Some(&body)).await;
                        let _ = action_res_tx.send(res).await;
                    }
                    ActionReq::CancelBenchmark => {
                        let res = post_control(&c, "/api/benchmark/cancel", None).await;
                        let _ = action_res_tx.send(res).await;
                    }
                    ActionReq::OpenLogs {
                        stream_id,
                        group,
                        launch,
                    } => {
                        if let Some(h) = log_task.take() {
                            h.abort();
                        }
                        let c2 = c.clone();
                        let tx2 = log_tx.clone();
                        log_task = Some(tokio::spawn(async move {
                            if let Err(err) = c2
                                .stream_logs(stream_id, &group, launch.as_deref(), &tx2)
                                .await
                            {
                                let _ = tx2
                                    .send(ClientEvent::LogLine {
                                        stream_id,
                                        line: format!("(log stream: {err})"),
                                    })
                                    .await;
                                let _ = tx2.send(ClientEvent::LogEnd { stream_id }).await;
                            }
                        }));
                    }
                    ActionReq::OpenServiceLogs {
                        stream_id,
                        service_id,
                    } => {
                        if let Some(h) = log_task.take() {
                            h.abort();
                        }
                        let c2 = c.clone();
                        let tx2 = log_tx.clone();
                        log_task = Some(tokio::spawn(async move {
                            if let Err(err) =
                                c2.stream_service_logs(stream_id, &service_id, &tx2).await
                            {
                                let _ = tx2
                                    .send(ClientEvent::LogLine {
                                        stream_id,
                                        line: format!("(service log stream: {err})"),
                                    })
                                    .await;
                                let _ = tx2.send(ClientEvent::LogEnd { stream_id }).await;
                            }
                        }));
                    }
                    ActionReq::CloseLogs => {
                        if let Some(h) = log_task.take() {
                            h.abort();
                        }
                    }
                }
            }
        });
    }

    let mut ui_state = UiLoop {
        theme,
        caps,
        logs_wrap: theme::resolve_logs_wrap(),
        state: ClusterState::default(),
        logs: None,
        modal: None,
        toast: None,
        paused: false,
        next_log_stream_id: 1,
        last_cols: 120,
        last_rows: 32,
        last_logs_viewport: None,
    };

    loop {
        while let Ok(ev) = ev_rx.try_recv() {
            ui_state.apply_event(ev);
        }
        while let Ok(res) = action_res_rx.try_recv() {
            ui_state.apply_action_result(res, &action_tx);
        }
        if let Some((_, _, at)) = &ui_state.toast
            && at.elapsed() >= Duration::from_secs(6)
        {
            ui_state.toast = None;
        }

        let _ = take_resized();
        let (cols, rows) = terminal_size();
        ui_state.last_cols = cols;
        ui_state.last_rows = rows;
        let toast_ref = ui_state.toast.as_ref().map(|(m, e, _)| (m.clone(), *e));
        let ctx = RenderCtx {
            theme: ui_state.theme,
            caps: ui_state.caps,
            state: &ui_state.state,
            logs: ui_state.logs.as_ref(),
            modal: ui_state.modal.as_ref(),
            toast: toast_ref.as_ref(),
            paused: ui_state.paused,
            now_s: epoch_secs(),
        };
        let rendered = render::render_frame_with_layout(&ctx, cols, rows);
        ui_state.last_logs_viewport = rendered.logs_viewport.map(|vp| (cols, rows, vp));
        let frame = rendered.ansi;
        {
            let mut out = io::stdout().lock();
            if out.write_all(frame.as_bytes()).is_err() || out.flush().is_err() {
                break;
            }
        }

        if let Some(key) = raw.poll_key(90)
            && !ui_state.handle_key(key, &action_tx)
        {
            break;
        }
    }
    Ok(())
}

enum ActionReq {
    Start {
        group: String,
    },
    Switch {
        to: String,
        force: bool,
        drain: bool,
    },
    Stop {
        group: String,
        force: bool,
        drain: bool,
    },
    ServiceStart {
        id: String,
    },
    ServiceStop {
        id: String,
        force: bool,
    },
    CancelOperation,
    RunBenchmark {
        group: Option<String>,
        profile: String,
        suites: Vec<String>,
        skip_gated: bool,
    },
    CancelBenchmark,
    OpenLogs {
        stream_id: u64,
        group: String,
        launch: Option<String>,
    },
    OpenServiceLogs {
        stream_id: u64,
        service_id: String,
    },
    CloseLogs,
}

enum ActionResult {
    Accepted(String),
    Busy {
        action: ConfirmAction,
        group: String,
        active: u64,
        pending: u64,
        can_drain: bool,
    },
    Error(String),
}

async fn post_control(client: &UplinkClient, path: &str, body: Option<&str>) -> ActionResult {
    let resp = match client.request("POST", path, body).await {
        Ok(r) => r,
        Err(e) => return ActionResult::Error(e),
    };
    let val: Value = serde_json::from_str(&resp.body).unwrap_or(Value::Null);
    if resp.status == 202 {
        if path == "/api/benchmark" {
            let prof = val["benchmark"]["profile"].as_str().unwrap_or("quick");
            return ActionResult::Accepted(format!("started astrolabe benchmark ({prof})"));
        }
        if path == "/api/benchmark/cancel" {
            return ActionResult::Accepted("cancelling benchmark".into());
        }
        let kind = val["operation"]["kind"].as_str().unwrap_or("operation");
        let group = val["operation"]["group"].as_str().unwrap_or("");
        let msg = if path.ends_with("/cancel") {
            format!("cancelling {kind} {group}")
        } else {
            format!("started {kind} {group}")
        };
        return ActionResult::Accepted(msg);
    }
    if resp.status == 409
        && let Some(busy) = val.get("busy")
    {
        if let Some(svc) = busy["service"].as_str() {
            let running = busy["running"].as_u64().unwrap_or(0);
            let pending = busy["pending"].as_u64().unwrap_or(0);
            return ActionResult::Busy {
                action: ConfirmAction::ServiceStop {
                    id: svc.to_owned(),
                    force: true,
                },
                group: svc.to_owned(),
                active: running,
                pending,
                can_drain: false,
            };
        }
        let group = busy["group"].as_str().unwrap_or("model").to_owned();
        let active = busy["active"].as_u64().unwrap_or(0);
        let pending = busy["pending"].as_u64().unwrap_or(0);
        let action = if path == "/api/switch" {
            let to = body
                .and_then(|b| serde_json::from_str::<Value>(b).ok())
                .and_then(|v| v["to"].as_str().map(str::to_owned))
                .unwrap_or_default();
            ConfirmAction::Switch { to, force: true }
        } else {
            ConfirmAction::Stop {
                group: group.clone(),
                force: true,
            }
        };
        return ActionResult::Busy {
            action,
            group,
            active,
            pending,
            can_drain: true,
        };
    }
    let err = val["error"]
        .as_str()
        .map(str::to_owned)
        .unwrap_or_else(|| format!("HTTP {}", resp.status));
    ActionResult::Error(err)
}

struct UiLoop {
    theme: &'static Theme,
    caps: CapStyle,
    logs_wrap: bool,
    state: ClusterState,
    logs: Option<LogsPane>,
    modal: Option<Modal>,
    toast: Option<(String, bool, Instant)>,
    paused: bool,
    next_log_stream_id: u64,
    last_cols: usize,
    last_rows: usize,
    last_logs_viewport: Option<(usize, usize, render::LogsViewport)>,
}

impl UiLoop {
    fn set_toast(&mut self, msg: impl Into<String>, is_err: bool) {
        self.toast = Some((msg.into(), is_err, Instant::now()));
    }

    /// Return the exact rendered logs viewport `(inner_w, visible_rows)`, using the cached
    /// layout from the latest frame when `(cols, rows)` matches or computing it directly via the
    /// renderer's shared geometry pass before the first frame or after a resize.
    fn effective_logs_viewport(&self) -> render::LogsViewport {
        if let Some((cols, rows, vp)) = self.last_logs_viewport
            && cols == self.last_cols
            && rows == self.last_rows
        {
            return vp;
        }
        let toast_ref = self.toast.as_ref().map(|(m, e, _)| (m.clone(), *e));
        let ctx = RenderCtx {
            theme: self.theme,
            caps: self.caps,
            state: &self.state,
            logs: self.logs.as_ref(),
            modal: self.modal.as_ref(),
            toast: toast_ref.as_ref(),
            paused: self.paused,
            now_s: 0.0,
        };
        render::compute_logs_viewport(&ctx, self.last_cols, self.last_rows)
    }

    fn apply_event(&mut self, ev: ClientEvent) {
        match ev {
            ClientEvent::History(val) if !self.paused => self.state.apply_history(&val),
            ClientEvent::History(_) => {}
            ClientEvent::Live(val) if !self.paused => self.state.apply_live(&val),
            ClientEvent::Live(_) => {}
            ClientEvent::Cluster(val) => self.state.apply_cluster(&val),
            ClientEvent::Groups(val) => {
                self.state.apply_groups(&val);
                if let Some(Modal::Models { selected }) = &mut self.modal {
                    let max_idx = self.state.saved_groups.len().saturating_sub(1);
                    if *selected > max_idx {
                        *selected = max_idx;
                    }
                }
            }
            ClientEvent::Operation(val) => self.state.apply_operation(&val),
            ClientEvent::Benchmark(val) => self.state.apply_benchmark(&val),
            ClientEvent::Disconnected(err) => {
                self.state.connected = false;
                self.state.connection_error = Some(err);
            }
            ClientEvent::LogLine { stream_id, line } => {
                if let Some(log) = &mut self.logs
                    && log.stream_id == stream_id
                {
                    if log.lines.len() >= 1000 {
                        log.lines.remove(0);
                    }
                    log.lines.push(line);
                }
            }
            ClientEvent::LogEnd { stream_id } => {
                if let Some(log) = &mut self.logs
                    && log.stream_id == stream_id
                {
                    log.ended = true;
                }
            }
        }
    }

    fn apply_action_result(&mut self, res: ActionResult, _tx: &mpsc::Sender<ActionReq>) {
        match res {
            ActionResult::Accepted(msg) => self.set_toast(msg, false),
            ActionResult::Busy {
                action,
                group,
                active,
                pending,
                can_drain,
            } => {
                self.modal = Some(Modal::Confirm {
                    action,
                    title: "ACTIVE REQUESTS".into(),
                    message: if can_drain {
                        format!(
                            "{group} has {active} active and {pending} queued request(s). Press [d] to drain gracefully or [y] to force stop immediately."
                        )
                    } else {
                        format!(
                            "{group} has {active} active and {pending} queued job(s). Stopping it will cut them off. Force stop anyway?"
                        )
                    },
                    danger: true,
                    can_drain,
                });
            }
            ActionResult::Error(err) => self.set_toast(err, true),
        }
    }

    fn open_logs(&mut self, group: String, launch: Option<String>, tx: &mpsc::Sender<ActionReq>) {
        let stream_id = self.next_log_stream_id;
        self.next_log_stream_id = self.next_log_stream_id.wrapping_add(1).max(1);
        let mut initial_lines = Vec::new();
        if let Some(op) = &self.state.operation
            && op.group == group
            && !op.log.is_empty()
        {
            initial_lines.extend(op.log.clone());
            initial_lines.push("─── live launch stream ───".into());
        }
        self.last_logs_viewport = None;
        self.logs = Some(LogsPane {
            stream_id,
            group: group.clone(),
            launch: launch.clone(),
            lines: initial_lines,
            scroll: 0,
            follow: true,
            wrap: self.logs_wrap,
            ended: false,
        });
        let _ = tx.try_send(ActionReq::OpenLogs {
            stream_id,
            group,
            launch,
        });
    }

    fn open_service_logs(&mut self, service_id: String, tx: &mpsc::Sender<ActionReq>) {
        let stream_id = self.next_log_stream_id;
        self.next_log_stream_id = self.next_log_stream_id.wrapping_add(1).max(1);
        self.last_logs_viewport = None;
        self.logs = Some(LogsPane {
            stream_id,
            group: format!("service:{service_id}"),
            launch: None,
            lines: Vec::new(),
            scroll: 0,
            follow: true,
            wrap: self.logs_wrap,
            ended: false,
        });
        let _ = tx.try_send(ActionReq::OpenServiceLogs {
            stream_id,
            service_id,
        });
    }
}

#[cfg(test)]
mod tests {
    use super::term::Key;
    use super::theme::find_theme;
    use super::*;
    use crate::config::Config;
    use crate::flare::Flare;
    use crate::keys::Keys;
    use std::path::PathBuf;
    use std::sync::Arc;

    #[test]
    fn root_x_cancels_running_operation_or_benchmark() {
        let (tx, mut rx) = mpsc::channel(8);
        let mut ui = UiLoop {
            theme: resolve_theme(None),
            caps: CapStyle::Round,
            logs_wrap: true,
            state: ClusterState::default(),
            logs: None,
            modal: None,
            toast: None,
            paused: false,
            next_log_stream_id: 1,
            last_cols: 120,
            last_rows: 40,
            last_logs_viewport: None,
        };

        // Neither running -> toast, no action sent.
        assert!(ui.handle_key(Key::Char('x'), &tx));
        assert!(rx.try_recv().is_err());
        assert!(ui.toast.as_ref().is_some_and(|(_, is_err, _)| *is_err));

        // Running benchmark -> sends CancelBenchmark.
        ui.state.apply_benchmark(&json!({
            "available": true,
            "current": { "state": "running", "group": "glm53f", "profile": "quick", "suites": ["smoke"] }
        }));
        assert!(ui.handle_key(Key::Char('x'), &tx));
        assert!(matches!(rx.try_recv(), Ok(ActionReq::CancelBenchmark)));

        // Running operation takes precedence -> sends CancelOperation.
        ui.state.apply_operation(&json!({
            "operation": { "id": 2, "kind": "start", "group": "glm53f", "state": "running", "phase": "loading" }
        }));
        assert!(ui.handle_key(Key::Char('x'), &tx));
        assert!(matches!(rx.try_recv(), Ok(ActionReq::CancelOperation)));
    }

    #[test]
    fn decodes_arrow_and_control_keys() {
        use super::term::decode_key;
        assert_eq!(decode_key(b"\x1b[A"), Some(Key::Up));
        assert_eq!(decode_key(b"\x1b[B"), Some(Key::Down));
        assert_eq!(decode_key(b"\x1b[5~"), Some(Key::PageUp));
        assert_eq!(decode_key(b"\x1b[6~"), Some(Key::PageDown));
        assert_eq!(decode_key(b"\x1b"), Some(Key::Esc));
        assert_eq!(decode_key(b"\r"), Some(Key::Enter));
        assert_eq!(decode_key(b"\x03"), Some(Key::CtrlC));
        assert_eq!(decode_key(b"m"), Some(Key::Char('m')));
    }

    fn strip_ansi(s: &str) -> String {
        let mut out = String::with_capacity(s.len());
        let bytes = s.as_bytes();
        let mut i = 0;
        while i < bytes.len() {
            if bytes[i] == 0x1b && i + 1 < bytes.len() && bytes[i + 1] == b'[' {
                i += 2;
                while i < bytes.len() && !bytes[i].is_ascii_alphabetic() {
                    i += 1;
                }
                if i < bytes.len() {
                    i += 1;
                }
            } else if let Some(ch) = s[i..].chars().next() {
                out.push(ch);
                i += ch.len_utf8();
            } else {
                break;
            }
        }
        out
    }

    #[test]
    fn renders_demo_and_modals_to_exact_dimensions() {
        let st = demo_state();
        let theme = find_theme("obsidian").unwrap();
        let modals: Vec<Option<Modal>> = vec![
            None,
            Some(Modal::Models { selected: 2 }),
            Some(Modal::Benchmark { scroll: 0 }),
            Some(Modal::Help),
            Some(Modal::Themes {
                selected: 0,
                original: "obsidian".into(),
            }),
            Some(Modal::Confirm {
                action: ConfirmAction::Switch {
                    to: "mimo26f".into(),
                    force: true,
                },
                title: "ACTIVE REQUESTS".into(),
                message: "glm53f has 2 active requests. Force stop?".into(),
                danger: true,
                can_drain: true,
            }),
            Some(Modal::Services {
                node_tab: 0,
                selected: 0,
            }),
        ];
        let sample_logs = LogsPane {
            stream_id: 1,
            group: "glm53f".into(),
            launch: Some("glm53f-20261203T220000Z-6014".into()),
            lines: vec!["[rank 0 spark-0] [    OK    ] Start server.".into()],
            scroll: 0,
            follow: true,
            wrap: true,
            ended: false,
        };
        for modal in &modals {
            let ctx = RenderCtx {
                theme,
                caps: CapStyle::Round,
                state: &st,
                logs: Some(&sample_logs),
                modal: modal.as_ref(),
                toast: None,
                paused: false,
                now_s: 100.3,
            };
            let frame = render_frame(&ctx, 140, 32);
            let stripped = frame.replace("\x1b[H", "").replace("\x1b[J", "");
            let lines: Vec<&str> = stripped.lines().collect();
            assert_eq!(lines.len(), 32);
            for ln in &lines {
                assert_eq!(ui::visible_len(ln), 140);
            }
            let plain = strip_ansi(&stripped);
            if modal.is_none() {
                assert!(plain.contains("CHALDEA"));
                assert!(plain.contains("spark-0"));
                assert!(plain.contains("spark-1"));
                assert!(plain.contains("GLM-5.3-Flash"));
                assert!(plain.contains("31.6/s"));
                assert!(plain.contains("min free"));
                assert!(plain.contains("RDMA"));
                assert!(plain.contains("NET"));
                assert!(plain.contains("DISK"));
                // Non-Engram model does not display the Engram row.
                assert!(!plain.contains("ENGR"));
            }
        }

        // Dynamic Engram + KV-codec telemetry lights up automatically when present.
        let mut eg_st = demo_state();
        if let Some(grp) = eg_st.groups.get_mut("glm53f")
            && let Some(detail) = grp.detail.as_mut()
        {
            detail.engram = Some(crate::prom::EngramDetail {
                storage: "disk".into(),
                resident_scales: true,
                gathers_total: 1200,
                gathers_per_sec: 42.0,
                avg_gather_ms: Some(1.21),
                row_cache_resident_rows: 85_000,
                row_cache_capacity_rows: 100_000,
                row_cache_bytes: 1 << 30,
                resident_scale_bytes: 3 << 30,
                row_cache_hit_rate: Some(0.723),
                row_cache_live_hit_rate: Some(0.745),
                disk_read_iops: 110.0,
                disk_read_bps: 180.0 * 1024.0 * 1024.0,
                disk_wait_ms: Some(0.82),
                prefetch_rows_loaded_total: 500,
                prefetch_rows_per_sec: 64.0,
                ..crate::prom::EngramDetail::default()
            });
            detail.kv_codec = Some(crate::prom::KvCodecDetail {
                placement: "gpu".into(),
                original_bytes: 2_500_000_000,
                stored_bytes: 1_000_000_000,
                compression_ratio: Some(2.5),
                ..crate::prom::KvCodecDetail::default()
            });
        }
        let ctx = RenderCtx {
            theme,
            caps: CapStyle::Round,
            state: &eg_st,
            logs: None,
            modal: None,
            toast: None,
            paused: false,
            now_s: 100.3,
        };
        let frame = render_frame(&ctx, 140, 34);
        let stripped = frame.replace("\x1b[H", "").replace("\x1b[J", "");
        let plain = strip_ansi(&stripped);
        assert!(plain.contains("ENGR"));
        assert!(plain.contains("DISK+SCALES"));
        assert!(plain.contains("74.5%"));
        assert!(plain.contains("1.21ms/g"));
        assert!(plain.contains("rANS 2.50x"));
    }

    #[test]
    fn renders_4node_ultra_compact_rdma_down_oom_and_services_modal() {
        let mut st = demo_state();
        let node2 = state::NodeView {
            name: "spark-2".into(),
            host: Some(crate::sys::HostSample {
                rdma_links: vec![crate::sys::RdmaLink {
                    port: "rocep1s0f0:1".into(),
                    state: "DOWN".into(),
                    active: false,
                    rate: String::new(),
                    rate_gbps: None,
                    errors: None,
                    errors_delta: None,
                    last_error_at: None,
                }],
                ..st.nodes[0].host.clone().unwrap()
            }),
            ..st.nodes[1].clone()
        };
        let node3 = state::NodeView {
            name: "spark-3".into(),
            host: Some(crate::sys::HostSample {
                rdma_links: vec![crate::sys::RdmaLink {
                    port: "rocep1s0f0:1".into(),
                    state: "ACTIVE".into(),
                    active: true,
                    rate: "200 Gb/sec".into(),
                    rate_gbps: Some(200.0),
                    errors: Some(crate::sys::RdmaErrorCounters {
                        port_rcv_errors: Some(3),
                        roce_adp_retrans: Some(12),
                        ..Default::default()
                    }),
                    errors_delta: Some(crate::sys::RdmaErrorCounters {
                        port_rcv_errors: Some(3),
                        roce_adp_retrans: Some(12),
                        ..Default::default()
                    }),
                    last_error_at: Some(1000),
                }],
                ..st.nodes[0].host.clone().unwrap()
            }),
            ..st.nodes[1].clone()
        };
        st.nodes[1].host = Some(crate::sys::HostSample {
            rdma_links: vec![crate::sys::RdmaLink {
                port: "rocep1s0f0:1".into(),
                state: "ACTIVE".into(),
                active: true,
                rate: "200 Gb/sec".into(),
                rate_gbps: Some(200.0),
                errors: Some(crate::sys::RdmaErrorCounters {
                    roce_adp_retrans: Some(7),
                    ..Default::default()
                }),
                errors_delta: Some(crate::sys::RdmaErrorCounters {
                    roce_adp_retrans: Some(7),
                    ..Default::default()
                }),
                last_error_at: Some(1000),
            }],
            ..st.nodes[0].host.clone().unwrap()
        });
        st.nodes.push(node2);
        st.nodes.push(node3);
        st.services = vec![
            crate::services::ServiceStatus {
                id: "comfy-0".into(),
                name: "ComfyUI (spark-0)".into(),
                kind: "comfy".into(),
                category: Some("media".into()),
                driver: "command".into(),
                node: "spark-0".into(),
                url: "http://127.0.0.1:7676".into(),
                source: "config".into(),
                warn_on_flare_overlap: true,
                stop_on_quiet_hours: true,
                state: "ready".into(),
                latency_ms: Some(4),
                http_status: Some(200),
                version: Some("0.3.21".into()),
                running: 0,
                pending: 0,
                busy: false,
                models: Vec::new(),
                ram_total: None,
                ram_free: None,
                vram_total: None,
                vram_free: None,
                torch_vram_total: None,
                torch_vram_free: None,
                last_error: None,
                checked_at: 1,
            },
            crate::services::ServiceStatus {
                id: "embed-2".into(),
                name: "Nemotron Embed".into(),
                kind: "http".into(),
                category: Some("embeddings".into()),
                driver: "docker".into(),
                node: "spark-2".into(),
                url: "http://192.0.2.12:8010".into(),
                source: "dynamic".into(),
                warn_on_flare_overlap: true,
                stop_on_quiet_hours: false,
                state: "ready".into(),
                latency_ms: Some(3),
                http_status: Some(200),
                version: None,
                running: 0,
                pending: 0,
                busy: false,
                models: vec!["nvidia/Nemotron-3.5-Embed-8B-NVFP4".into()],
                ram_total: None,
                ram_free: None,
                vram_total: None,
                vram_free: None,
                torch_vram_total: None,
                torch_vram_free: None,
                last_error: None,
                checked_at: 1,
            },
        ];

        let theme = theme::find_theme("amber").unwrap();
        for (cols, rows) in [(140usize, 32usize), (120, 28)] {
            let ctx = RenderCtx {
                theme,
                caps: CapStyle::Round,
                state: &st,
                logs: None,
                modal: None,
                toast: None,
                paused: false,
                now_s: 100.3,
            };
            let frame = render_frame(&ctx, cols, rows);
            let stripped = frame.replace("\x1b[H", "").replace("\x1b[J", "");
            let lines: Vec<&str> = stripped.lines().collect();
            assert_eq!(lines.len(), rows);
            for ln in &lines {
                assert_eq!(ui::visible_len(ln), cols);
            }
            let plain = strip_ansi(&stripped);
            assert!(plain.contains("spark-0"));
            assert!(plain.contains("spark-1"));
            assert!(plain.contains("spark-2"));
            assert!(plain.contains("spark-3"));
            assert!(plain.contains("!RDMA DOWN"), "{plain}");
            assert!(plain.contains("!RDMA ERR(3)/RETX(12)"), "{plain}");
            assert!(plain.contains("RDMA RETX(7)"), "{plain}");
            assert!(plain.contains("SVC 2/2"), "{plain}");
            assert!(plain.contains("comfy-0"), "{plain}");
            assert!(plain.contains("GLM-5.3-Flash"), "{plain}");
        }

        // Idle + OOM crash + Services modal.
        st.groups.clear();
        st.last_crash = Some(state::CrashView {
            group: "glm53f".into(),
            exit: Some(137),
            likely_oom: true,
            reason: Some("SIGKILL (exit 137) — likely unified-memory OOM killer".into()),
        });
        let ctx_oom = RenderCtx {
            theme,
            caps: CapStyle::Round,
            state: &st,
            logs: None,
            modal: None,
            toast: None,
            paused: false,
            now_s: 100.3,
        };
        let oom_plain = strip_ansi(&render_frame(&ctx_oom, 140, 32));
        assert!(oom_plain.contains("OOM (exit 137)"), "{oom_plain}");

        let svc_modal = Modal::Services {
            node_tab: 2,
            selected: 0,
        };
        let ctx_svc = RenderCtx {
            theme,
            caps: CapStyle::Round,
            state: &st,
            logs: None,
            modal: Some(&svc_modal),
            toast: None,
            paused: false,
            now_s: 100.3,
        };
        let svc_frame = render_frame(&ctx_svc, 140, 32)
            .replace("\x1b[H", "")
            .replace("\x1b[J", "");
        assert_eq!(svc_frame.lines().count(), 32);
        let svc_plain = strip_ansi(&svc_frame);
        assert!(svc_plain.contains("AUXILIARY SERVICES"), "{svc_plain}");
        assert!(svc_plain.contains("embed-2"), "{svc_plain}");
        assert!(svc_plain.contains("[quiet-exempt]"), "{svc_plain}");
        assert!(svc_plain.contains("Nemotron-3.5-Embed"), "{svc_plain}");
    }

    #[tokio::test]
    async fn uplink_client_reads_live_api_and_streams_sse() {
        let dir = std::env::temp_dir().join(format!("chaldea-top-client-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let mut keys = Keys::open(&dir).unwrap();
        let secret = keys.create("top").unwrap();
        let flare = Flare::cli(
            PathBuf::from(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fake-flare")),
            Some("sparks".into()),
            Vec::new(),
        );
        let app = Arc::new(crate::api::App::new(
            Config::default(),
            flare,
            Arc::new(crate::metrics::tests::recorded()),
            keys,
            Some("flare fake".into()),
            dir.join("state"),
        ));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, crate::api::router(app)).await;
        });

        let client = UplinkClient::new(&format!("http://{addr}"), secret).unwrap();
        let mut st = ClusterState::default();
        st.apply_live(&client.get_json("/api/metrics?window=60").await.unwrap());
        st.apply_cluster(&client.get_json("/api/cluster").await.unwrap());
        st.apply_groups(&client.get_json("/api/groups").await.unwrap());
        assert_eq!(st.cluster, "sparks");
        assert_eq!(st.nodes.len(), 2);
        assert_eq!(st.saved_groups.len(), 3);
        assert_eq!(st.nodes[0].disk_free, Some(1_395_673_260_032));

        // Verify live SSE stream delivers the initial `sample` event.
        let (tx, mut rx) = mpsc::channel(8);
        let sse_client = client.clone();
        let sse_task = tokio::spawn(async move {
            let _ = sse_client.stream_metrics(&tx).await;
        });
        let ev = tokio::time::timeout(Duration::from_secs(3), rx.recv())
            .await
            .expect("SSE event within timeout")
            .expect("channel open");
        assert!(matches!(ev, ClientEvent::Live(v) if v["cluster"] == "sparks"));

        sse_task.abort();
        server.abort();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn sparkline_history_supports_ultrawide_terminals_and_backfills_from_series() {
        const { assert!(state::WAVE_HISTORY >= 256) };
        let mut st = ClusterState::default();
        let utils: Vec<u64> = (0..220).map(|i| (i % 100) as u64).collect();
        let tps: Vec<f64> = (0..220).map(|i| 100.0 + (i % 50) as f64).collect();
        let payload = json!({
            "cluster": "sparks",
            "nodes": {
                "spark-0": {
                    "reachable": true,
                    "gpus": [{"index": 0, "utilization": 95}],
                    "series": { "utilization": utils }
                }
            },
            "groups": {
                "glm": {
                    "running": true,
                    "launch": "glm-1",
                    "latest": { "generation_tps": 142.5, "prefill_tps": 0.0, "active": 1, "pending": 0 },
                    "series": { "generation_tps": tps }
                }
            }
        });
        st.apply_history(&payload);
        assert_eq!(
            st.gpu_util_hist.get(&("spark-0".into(), 0)).unwrap().len(),
            221
        );
        assert_eq!(st.decode_hist.get("glm").unwrap().len(), 221);
    }

    #[test]
    fn header_displays_ups_wall_power_and_node_cards_omit_pwr_bars() {
        let theme = find_theme("obsidian").unwrap();
        let render_plain = |state: &ClusterState| {
            let ctx = RenderCtx {
                theme,
                caps: CapStyle::Round,
                state,
                logs: None,
                modal: None,
                toast: None,
                paused: false,
                now_s: 10.0,
            };
            strip_ansi(
                &render_frame(&ctx, 140, 36)
                    .replace("\x1b[H", "")
                    .replace("\x1b[J", ""),
            )
        };

        let mut st = demo_state();
        let plain = render_plain(&st);
        assert!(
            plain.contains("420W UPS (42%)"),
            "header should show live UPS wall draw: {plain}"
        );
        assert!(
            !plain.contains("PWR "),
            "node cards must omit misleading per-node PWR gauge bar: {plain}"
        );
        assert!(
            plain.contains("disk "),
            "node cards must still show disk free space: {plain}"
        );

        // On battery -> header appends OB + battery %.
        st.ups.as_mut().unwrap().on_battery = Some(true);
        st.ups.as_mut().unwrap().battery_charge = Some(85);
        let plain_ob = render_plain(&st);
        assert!(
            plain_ob.contains("OB 85%"),
            "on-battery UPS header should show OB charge: {plain_ob}"
        );

        // UPS disabled -> header omits UPS/wattage completely.
        st.ups = None;
        let plain_no_ups = render_plain(&st);
        assert!(
            !plain_no_ups.contains("UPS") && !plain_no_ups.contains("↯"),
            "disabled UPS must omit header wattage: {plain_no_ups}"
        );

        // R2 / D1: standard node card still displays a dedicated `DISK … free` row on one line
        // even when GPU memory_total is 0 (distinct from the host I/O strip and KV min-free row).
        st.nodes[0].gpus[0].memory_total = 0;
        let plain_zero_mem = render_plain(&st);
        assert!(
            plain_zero_mem
                .lines()
                .any(|l| l.contains("DISK") && l.contains("free")),
            "R2: disk free must render on a single DISK row when memory_total == 0: {plain_zero_mem}"
        );
    }

    #[test]
    fn flare_card_renders_pure_diffusion_and_omni_badges_and_telemetry() {
        use crate::prom::{DiffusionDetail, DiffusionSteps, FlareDetail, ModelMetadata};

        let theme = find_theme("obsidian").unwrap();
        let render_plain = |state: &ClusterState| {
            let ctx = RenderCtx {
                theme,
                caps: CapStyle::Round,
                state,
                logs: None,
                modal: None,
                toast: None,
                paused: false,
                now_s: 10.0,
            };
            strip_ansi(
                &render_frame(&ctx, 140, 36)
                    .replace("\x1b[H", "")
                    .replace("\x1b[J", ""),
            )
        };

        // 1. Pure-diffusion core: shows [DIFFUSION], IMG pill, DIFF row, and suppresses TOK/S & KV
        //    even when non-zero KV and decode counters are present (M6: isolates !is_pure_diffusion).
        let mut st = demo_state();
        let grp = st.groups.values_mut().next().unwrap();
        grp.model = Some("FLUX.2-klein".into());
        grp.latest.as_mut().unwrap().kv_total_tokens = 1_000_000;
        grp.latest.as_mut().unwrap().kv_free_tokens = 800_000;
        grp.latest.as_mut().unwrap().kv_cached_tokens = 100_000;
        grp.latest.as_mut().unwrap().generation_tps = 123.4;
        grp.detail = Some(FlareDetail {
            url: "http://192.0.2.10:7777".into(),
            model: ModelMetadata {
                id: "FLUX.2-klein".into(),
                modality: Some("text+image->image".into()),
                input_modalities: vec!["text".into(), "image".into()],
                output_modalities: vec!["image".into()],
                resolutions: vec!["1024x1024".into(), "1280x720".into()],
                default_resolution: Some("1024x1024".into()),
                image_editing: true,
                steps: Some(DiffusionSteps {
                    default: 4,
                    min: 1,
                    max: 8,
                }),
                ..ModelMetadata::default()
            },
            diffusion: Some(DiffusionDetail {
                images_generations_total: 12,
                images_edits_total: 3,
                encode_launches: 15,
                denoise_launches: 60,
                decode_launches: 15,
                ..DiffusionDetail::default()
            }),
            ..FlareDetail::default()
        });
        let plain = render_plain(&st);
        assert!(
            plain.contains("[DIFFUSION]"),
            "missing [DIFFUSION]: {plain}"
        );
        assert!(
            plain.contains("12 gen") && plain.contains("3 edit"),
            "missing IMG counts: {plain}"
        );
        assert!(
            plain.contains("DIFF ") && plain.contains("1024x1024"),
            "missing DIFF row: {plain}"
        );
        assert!(
            !plain.contains("TOK/S"),
            "pure diffusion must omit TOK/S waveform: {plain}"
        );
        assert!(
            !plain.contains("KV   "),
            "pure diffusion must omit KV bar: {plain}"
        );

        // 2. Omni core: shows [OMNI], keeps TOK/S & KV, and adds compact OMNI row.
        let grp = st.groups.values_mut().next().unwrap();
        grp.model = Some("Qwen-Omni".into());
        grp.latest.as_mut().unwrap().kv_total_tokens = 1_000_000;
        grp.latest.as_mut().unwrap().kv_free_tokens = 800_000;
        grp.latest.as_mut().unwrap().kv_cached_tokens = 100_000;
        let d = grp.detail.as_mut().unwrap();
        d.model.id = "Qwen-Omni".into();
        d.model.modality = Some("text+image->text+image".into());
        d.model.output_modalities = vec!["text".into(), "image".into()];
        let plain_omni = render_plain(&st);
        assert!(
            plain_omni.contains("[OMNI]"),
            "missing [OMNI]: {plain_omni}"
        );
        assert!(
            plain_omni.contains("TOK/S"),
            "omni must retain TOK/S: {plain_omni}"
        );
        assert!(
            plain_omni.contains("KV   "),
            "omni must retain KV bar: {plain_omni}"
        );
        assert!(
            plain_omni.contains("OMNI "),
            "omni must show OMNI diffusion strip: {plain_omni}"
        );

        // 3. Pure video diffusion core renders [VIDEO], I2V/AUD, VID KPI pill, and suppresses KV.
        use crate::prom::VideoVariant;
        let grp = st.groups.values_mut().next().unwrap();
        grp.model = Some("LTX-2-Video".into());
        grp.latest.as_mut().unwrap().completed = 7;
        let d = grp.detail.as_mut().unwrap();
        d.model = ModelMetadata {
            id: "LTX-2-Video".into(),
            modality: Some("text+image->video+audio".into()),
            input_modalities: vec!["text".into(), "image".into()],
            output_modalities: vec!["video".into(), "audio".into()],
            video_variants: vec![VideoVariant {
                size: "1280x720".into(),
                width: 1280,
                height: 720,
                frames: 120,
                fps: 24,
                seconds: "5".into(),
                has_audio: true,
                default: true,
            }],
            default_video_size: Some("1280x720".into()),
            default_video_seconds: Some("5".into()),
            video_i2v: true,
            steps: Some(DiffusionSteps {
                default: 30,
                min: 8,
                max: 50,
            }),
            ..ModelMetadata::default()
        };
        let plain_vid = render_plain(&st);
        assert!(
            plain_vid.contains("[VIDEO]"),
            "missing [VIDEO]: {plain_vid}"
        );
        assert!(
            plain_vid.contains("VID") && plain_vid.contains("7 clips"),
            "missing VID KPI pill: {plain_vid}"
        );
        assert!(
            plain_vid.contains("1280x720") && plain_vid.contains("I2V"),
            "missing video variant/I2V metadata: {plain_vid}"
        );
        assert!(
            !plain_vid.contains("KV   "),
            "pure video must suppress KV bar: {plain_vid}"
        );
    }

    #[test]
    fn flare_card_deserializes_and_renders_v077_request_metrics_summary() {
        let mut st = demo_state();
        let payload = json!({
            "cluster": "sparks",
            "groups": {
                "glm53f": {
                    "launch": "glm53f-20261203T220000Z-6014",
                    "model": "GLM-5.3-Flash",
                    "running": true,
                    "serving": true,
                    "latest": {
                        "prefill_tps": 1200.0,
                        "generation_tps": 78.4,
                        "active": 2,
                        "pending": 0,
                        "completed": 64,
                        "failed": 0,
                        "kv_total_tokens": 1_000_000,
                        "kv_free_tokens": 400_000,
                        "kv_cached_tokens": 200_000
                    },
                    "detail": {
                        "url": "http://spark-0:7777",
                        "model": { "id": "GLM-5.3-Flash" },
                        "max_concurrency": 8,
                        "cancelled": 0,
                        "tps_1m": 71.2,
                        "checkpoints": 12,
                        "host_cache_mem_bytes": 0,
                        "host_cache_disk_bytes": 0,
                        "host_cache_in_bps": 0.0,
                        "host_cache_out_bps": 0.0,
                        "mtp_depths": [],
                        "draft_rounds": 0,
                        "graphs": [],
                        "request_metrics": {
                            "ttft_seconds": { "count": 10, "sum": 3.0, "p50": 0.24, "p95": 0.61 },
                            "tpot_seconds": { "count": 10, "sum": 0.15, "p50": 0.015 },
                            "output_limited_total": 1,
                            "cache_lookup_tokens_total": 10000,
                            "cache_reused_tokens_total": 8250,
                            "prefix_cache_token_hit_rate": 0.825,
                            "parked_requests": 2,
                            "admission_rejections": { "http_slots": 3 },
                            "admission_rejections_total": 3
                        }
                    }
                }
            }
        });
        st.apply_live(&payload);
        let rm = st
            .groups
            .get("glm53f")
            .and_then(|g| g.detail.as_ref())
            .and_then(|d| d.request_metrics.as_ref())
            .expect("deserialized request_metrics");
        assert_eq!(rm.parked_requests, 2);
        assert_eq!(rm.admission_rejections_total, 3);

        let theme = find_theme("obsidian").unwrap();
        let ctx = RenderCtx {
            theme,
            caps: CapStyle::Round,
            state: &st,
            logs: None,
            modal: None,
            toast: None,
            paused: false,
            now_s: 10.0,
        };
        let frame = render_frame(&ctx, 140, 34)
            .replace("\x1b[H", "")
            .replace("\x1b[J", "");
        assert_eq!(frame.lines().count(), 34);
        for ln in frame.lines() {
            assert_eq!(ui::visible_len(ln), 140);
        }
        let plain = strip_ansi(&frame);
        assert!(plain.contains("LAT  "), "missing LAT row: {plain}");
        assert!(
            plain.contains("TTFT 240ms/610ms"),
            "missing TTFT p50/p95: {plain}"
        );
        assert!(plain.contains("TPOT 15.0ms"), "missing TPOT p50: {plain}");
        assert!(
            plain.contains("tok hit 82.5%"),
            "missing prefix cache token hit%: {plain}"
        );
        assert!(plain.contains("parked 2"), "missing parked count: {plain}");
        assert!(plain.contains("rej 3"), "missing rejections count: {plain}");
    }

    #[test]
    fn flare_card_renders_asr_audio_in_audio_diff_and_host_cache_hit_rate() {
        use crate::prom::{DiffusionSteps, FlareDetail, ModelMetadata, RequestMetricsDetail};
        let render_plain = |st: &ClusterState| -> String {
            let theme = find_theme("obsidian").unwrap();
            let ctx = RenderCtx {
                theme,
                caps: CapStyle::Round,
                state: st,
                logs: None,
                modal: None,
                toast: None,
                paused: false,
                now_s: 10.0,
            };
            strip_ansi(
                &render_frame(&ctx, 140, 36)
                    .replace("\x1b[H", "")
                    .replace("\x1b[J", ""),
            )
        };

        // 1. Dedicated ASR core renders [ASR] badge and does not duplicate Audio-In.
        let mut st = demo_state();
        let grp = st.groups.values_mut().next().unwrap();
        grp.model = Some("Fun-ASR-Nano-2512".into());
        grp.detail = Some(FlareDetail {
            url: "http://192.0.2.10:7777".into(),
            model: ModelMetadata {
                id: "Fun-ASR-Nano-2512".into(),
                modality: Some("audio->text".into()),
                input_modalities: vec!["audio".into()],
                output_modalities: vec!["text".into()],
                ..ModelMetadata::default()
            },
            request_metrics: Some(RequestMetricsDetail {
                cache_lookup_tokens_total: 1000,
                cache_reused_tokens_total: 800,
                prefix_cache_token_hit_rate: Some(0.80),
                host_cache_lookup_tokens_total: 500,
                host_cache_reused_tokens_total: 250,
                host_cache_token_hit_rate: Some(0.50),
                host_cache_live_token_hit_rate: Some(0.625),
                ..RequestMetricsDetail::default()
            }),
            ..FlareDetail::default()
        });
        let plain_asr = render_plain(&st);
        assert!(plain_asr.contains("[ASR]"), "missing [ASR]: {plain_asr}");
        assert!(
            !plain_asr.contains("Audio-In"),
            "dedicated ASR should show [ASR] without Audio-In: {plain_asr}"
        );
        assert!(
            plain_asr.contains("host hit 62.5%"),
            "missing host hit rate in LAT row: {plain_asr}"
        );

        // 2. Hybrid multimodal audio-input model renders Audio-In (and Vision), not [ASR].
        let grp = st.groups.values_mut().next().unwrap();
        grp.model = Some("Gemma-4-E2B".into());
        let d = grp.detail.as_mut().unwrap();
        d.model = ModelMetadata {
            id: "Gemma-4-E2B".into(),
            modality: Some("text+image+audio->text".into()),
            input_modalities: vec!["text".into(), "image".into(), "audio".into()],
            output_modalities: vec!["text".into()],
            ..ModelMetadata::default()
        };
        let plain_hybrid = render_plain(&st);
        assert!(
            plain_hybrid.contains("Audio-In") && plain_hybrid.contains("Vision"),
            "missing Audio-In/Vision for hybrid model: {plain_hybrid}"
        );
        assert!(
            !plain_hybrid.contains("[ASR]"),
            "hybrid model must not show dedicated [ASR] badge: {plain_hybrid}"
        );

        // 3. Standalone zero-KV audio diffusion renders [AUDIO DIFF], AUD pill, ADIF row,
        //    and suppresses KV bar and TOK/S waveform.
        let grp = st.groups.values_mut().next().unwrap();
        grp.model = Some("ACE-Step-Audio".into());
        grp.latest.as_mut().unwrap().completed = 5;
        grp.latest.as_mut().unwrap().kv_total_tokens = 1_000_000;
        let d = grp.detail.as_mut().unwrap();
        d.model = ModelMetadata {
            id: "ACE-Step-Audio".into(),
            modality: Some("text->audio".into()),
            input_modalities: vec!["text".into()],
            output_modalities: vec!["audio".into()],
            steps: Some(DiffusionSteps {
                default: 20,
                min: 4,
                max: 50,
            }),
            ..ModelMetadata::default()
        };
        let plain_adiff = render_plain(&st);
        assert!(
            plain_adiff.contains("[AUDIO DIFF]"),
            "missing [AUDIO DIFF]: {plain_adiff}"
        );
        assert!(
            plain_adiff.contains("AUD") && plain_adiff.contains("5 clips"),
            "missing AUD KPI pill: {plain_adiff}"
        );
        assert!(
            plain_adiff.contains("ADIF"),
            "missing ADIF row: {plain_adiff}"
        );
        assert!(
            !plain_adiff.contains("KV   "),
            "audio diffusion must suppress KV bar: {plain_adiff}"
        );
        assert!(
            !plain_adiff.contains("TOK/S"),
            "audio diffusion must suppress TOK/S waveform: {plain_adiff}"
        );
    }

    #[test]
    fn flare_card_renders_video_in_badge_for_video_input_vlm() {
        let mut st = demo_state();
        let payload = json!({
            "cluster": "sparks",
            "groups": {
                "glm53f": {
                    "launch": "qwenvl-20261203T220000Z-6014",
                    "model": "Qwen3-VL-32B",
                    "running": true,
                    "serving": true,
                    "latest": {
                        "prefill_tps": 900.0,
                        "generation_tps": 52.0,
                        "active": 1,
                        "pending": 0,
                        "completed": 10,
                        "failed": 0,
                        "kv_total_tokens": 500_000,
                        "kv_free_tokens": 300_000,
                        "kv_cached_tokens": 100_000
                    },
                    "detail": {
                        "url": "http://spark-0:7777",
                        "model": {
                            "id": "Qwen3-VL-32B",
                            "max_model_len": 131_072,
                            "modality": "text+image+video->text",
                            "input_modalities": ["text", "image", "video"],
                            "output_modalities": ["text"]
                        },
                        "max_concurrency": 8,
                        "cancelled": 0,
                        "tps_1m": 50.0,
                        "checkpoints": 4,
                        "host_cache_mem_bytes": 0,
                        "host_cache_disk_bytes": 0,
                        "host_cache_in_bps": 0.0,
                        "host_cache_out_bps": 0.0,
                        "mtp_depths": [],
                        "draft_rounds": 0,
                        "graphs": []
                    }
                }
            }
        });
        st.apply_live(&payload);
        let theme = find_theme("obsidian").unwrap();
        let ctx = RenderCtx {
            theme,
            caps: CapStyle::Round,
            state: &st,
            logs: None,
            modal: None,
            toast: None,
            paused: false,
            now_s: 10.0,
        };
        let frame = render_frame(&ctx, 140, 34)
            .replace("\x1b[H", "")
            .replace("\x1b[J", "");
        let plain = strip_ansi(&frame);
        assert!(plain.contains("Vision"), "missing Vision marker: {plain}");
        assert!(
            plain.contains("Video-In"),
            "missing Video-In marker: {plain}"
        );
        assert!(
            !plain.contains("[VIDEO]"),
            "video-input VLM must not display video-generation [VIDEO] badge: {plain}"
        );
    }

    #[test]
    fn flare_card_renders_pure_encode_badge_summary_and_suppresses_decode_and_kv() {
        use crate::prom::{EncodeDetail, FlareDetail, ModelMetadata};

        let theme = find_theme("obsidian").unwrap();
        let render_plain = |state: &ClusterState| {
            let ctx = RenderCtx {
                theme,
                caps: CapStyle::Round,
                state,
                logs: None,
                modal: None,
                toast: None,
                paused: false,
                now_s: 10.0,
            };
            strip_ansi(
                &render_frame(&ctx, 140, 36)
                    .replace("\x1b[H", "")
                    .replace("\x1b[J", ""),
            )
        };

        // 1. Pure embedding ENCODE core.
        let mut st = demo_state();
        let grp = st.groups.values_mut().next().unwrap();
        grp.model = Some("BAAI/bge-m3".into());
        grp.latest.as_mut().unwrap().kv_total_tokens = 500_000;
        grp.latest.as_mut().unwrap().kv_free_tokens = 400_000;
        grp.latest.as_mut().unwrap().kv_cached_tokens = 50_000;
        grp.latest.as_mut().unwrap().generation_tps = 88.0;
        grp.detail = Some(FlareDetail {
            url: "http://192.0.2.10:7777".into(),
            model: ModelMetadata {
                id: "BAAI/bge-m3".into(),
                max_model_len: Some(8192),
                embedding_dim: Some(1024),
                ..ModelMetadata::default()
            },
            encode: Some(EncodeDetail {
                embeddings_total: 42,
                rerank_total: 0,
                encode_launches: 120,
            }),
            ..FlareDetail::default()
        });
        let plain = render_plain(&st);
        assert!(plain.contains("[ENC]"), "missing [ENC] badge: {plain}");
        assert!(
            plain.contains("42 emb") && plain.contains("0 rrk"),
            "missing ENC KPI pill counts: {plain}"
        );
        assert!(
            plain.contains("ENC ")
                && plain.contains("dim 1024")
                && plain.contains("graphs enc:120"),
            "missing ENC summary row: {plain}"
        );
        assert!(
            !plain.contains("TOK/S"),
            "pure encode core must suppress TOK/S waveform: {plain}"
        );
        assert!(
            !plain.contains("KV   "),
            "pure encode core must suppress KV bar: {plain}"
        );

        // 2. Pure rerank ENCODE core.
        let grp = st.groups.values_mut().next().unwrap();
        grp.model = Some("BAAI/bge-reranker-v2-m3".into());
        grp.detail = Some(FlareDetail {
            url: "http://192.0.2.10:7778".into(),
            model: ModelMetadata {
                id: "BAAI/bge-reranker-v2-m3".into(),
                max_model_len: Some(8192),
                score_dim: Some(1),
                ..ModelMetadata::default()
            },
            encode: Some(EncodeDetail {
                embeddings_total: 0,
                rerank_total: 19,
                encode_launches: 64,
            }),
            ..FlareDetail::default()
        });
        let plain_rrk = render_plain(&st);
        assert!(
            plain_rrk.contains("[ENC]"),
            "missing [ENC] badge: {plain_rrk}"
        );
        assert!(
            plain_rrk.contains("0 emb") && plain_rrk.contains("19 rrk"),
            "missing rerank ENC KPI pill counts: {plain_rrk}"
        );
        assert!(
            plain_rrk.contains("rerank")
                && plain_rrk.contains("score 1")
                && plain_rrk.contains("graphs enc:64"),
            "missing rerank ENC summary row: {plain_rrk}"
        );
        assert!(
            !plain_rrk.contains("TOK/S") && !plain_rrk.contains("KV   "),
            "pure rerank core must suppress TOK/S and KV bar: {plain_rrk}"
        );
    }

    #[test]
    fn wrap_plain_handles_word_boundaries_long_tokens_ansi_and_narrow_widths() {
        assert_eq!(ui::wrap_plain("", 20), vec![""]);
        assert_eq!(ui::wrap_plain("short line", 20), vec!["short line"]);

        // Soft-wrap at word boundaries without leaving stray leading spaces on continuation lines.
        let wrapped = ui::wrap_plain("alpha beta gamma delta", 11);
        assert_eq!(wrapped, vec!["alpha beta", "gamma delta"]);

        // Hard-break long unspaced tokens (hashes/URLs) cleanly without losing characters.
        let hash = "abcdef0123456789abcdef0123456789";
        let broken = ui::wrap_plain(hash, 10);
        assert_eq!(broken, vec!["abcdef0123", "456789abcd", "ef01234567", "89"]);
        assert_eq!(broken.concat(), hash);

        // Strip ANSI escape sequences and tabs before wrapping.
        let ansi = "\x1b[32mhello\x1b[0m\tworld\x1b]0;title\x07 again";
        let clean = ui::wrap_plain(ansi, 11);
        assert_eq!(clean, vec!["hello world", "again"]);

        // Wide glyphs on narrow viewports never loop or exceed max_w.
        for w in 1..=4 {
            let rows = ui::wrap_plain("日本語テスト", w);
            assert!(!rows.is_empty());
            for row in rows {
                assert!(ui::visible_len(&row) <= w, "row {row:?} exceeded width {w}");
            }
        }
    }

    #[test]
    fn logs_pane_wraps_by_default_toggles_with_w_and_scrolls_wrapped_rows() {
        let (tx, _rx) = mpsc::channel(8);
        let long_line = format!(
            "[rank 0 spark-0] START_MARKER {} END_MARKER",
            "token ".repeat(24).trim()
        );
        let mut ui = UiLoop {
            theme: resolve_theme(None),
            caps: CapStyle::Round,
            logs_wrap: true,
            state: ClusterState::default(),
            logs: Some(LogsPane {
                stream_id: 1,
                group: "glm53f".into(),
                launch: None,
                lines: vec![
                    "line-0".into(),
                    long_line.clone(),
                    "line-2".into(),
                    "line-3".into(),
                    "line-4".into(),
                    "line-5".into(),
                    "line-6".into(),
                    "line-7".into(),
                ],
                scroll: 0,
                follow: true,
                wrap: true,
                ended: false,
            }),
            modal: None,
            toast: None,
            paused: false,
            next_log_stream_id: 2,
            last_cols: 120,
            last_rows: 36,
            last_logs_viewport: None,
        };

        let render_with = |ui: &UiLoop| -> String {
            let ctx = RenderCtx {
                theme: ui.theme,
                caps: ui.caps,
                state: &ui.state,
                logs: ui.logs.as_ref(),
                modal: None,
                toast: None,
                paused: false,
                now_s: 1.0,
            };
            strip_ansi(&render_frame(&ctx, 120, 36))
        };

        // Default wrap ON: both START_MARKER and END_MARKER appear without ellipsis clipping.
        let wrapped_frame = render_with(&ui);
        assert!(
            wrapped_frame.contains("wrap (on)") || wrapped_frame.contains("wrap:on"),
            "footer must show wrap on: {wrapped_frame}"
        );
        assert!(
            wrapped_frame.contains("START_MARKER") && wrapped_frame.contains("END_MARKER"),
            "wrapped log line must show start and end markers: {wrapped_frame}"
        );

        // Toggle wrap OFF via [w]: long line clips with ellipsis and footer shows wrap off.
        assert!(ui.handle_key(Key::Char('w'), &tx));
        assert!(!ui.logs_wrap);
        assert!(!ui.logs.as_ref().unwrap().wrap);
        let clipped_frame = render_with(&ui);
        assert!(
            clipped_frame.contains("wrap (off)") || clipped_frame.contains("wrap:off"),
            "footer must show wrap off: {clipped_frame}"
        );
        assert!(
            clipped_frame.contains("START_MARKER") && !clipped_frame.contains("END_MARKER"),
            "clipped log line must truncate trailing marker: {clipped_frame}"
        );

        // Toggle back ON via [w], scroll up, and confirm scroll moves smoothly across wrapped rows.
        assert!(ui.handle_key(Key::Char('w'), &tx));
        assert!(ui.logs_wrap);
        assert!(ui.logs.as_ref().unwrap().wrap);
        assert!(ui.handle_key(Key::Up, &tx));
        assert!(!ui.logs.as_ref().unwrap().follow);
    }

    #[test]
    fn wrap_plain_never_emits_blank_rows_for_long_leading_or_continuation_whitespace() {
        // Long leading whitespace run exceeding `max_w` must not produce empty rows.
        let leading = format!("{}hello world", " ".repeat(24));
        let rows = ui::wrap_plain(&leading, 10);
        assert!(
            rows.iter().all(|r| !r.trim().is_empty()),
            "leading spaces must not emit blank rows: {rows:?}"
        );
        for row in &rows {
            assert!(ui::visible_len(row) <= 10, "row exceeded max_w: {row:?}");
        }
        assert_eq!(
            rows.join(" ").split_whitespace().collect::<Vec<_>>(),
            vec!["hello", "world"]
        );

        // Long mid-line whitespace run exceeding `max_w` must not produce blank continuation rows.
        let mid = format!("alpha{}beta", " ".repeat(25));
        let mid_rows = ui::wrap_plain(&mid, 10);
        assert_eq!(mid_rows, vec!["alpha", "beta"]);

        // Whitespace-only input collapses to a single empty visual row.
        assert_eq!(ui::wrap_plain(&" ".repeat(30), 10), vec![""]);

        // Wide CJK chars after leading spaces on a narrow viewport never emit blank rows.
        let cjk = ui::wrap_plain("     日本語", 2);
        assert_eq!(cjk, vec!["日", "本", "語"]);

        // Modest indentation that fits is preserved on row 0.
        assert_eq!(ui::wrap_plain("  key: val", 20), vec!["  key: val"]);

        // `visual_log_row_count` stays 100% consistent with `wrap_plain`.
        let lines = vec![leading, mid, " ".repeat(30), "  key: val".into()];
        let expected: usize = lines.iter().map(|l| ui::wrap_plain(l, 10).len()).sum();
        assert_eq!(ui::visual_log_row_count(&lines, true, 10), expected);
    }

    #[test]
    fn logs_scroll_viewport_matches_rendered_overlay_and_docked_geometry_with_zero_dead_presses() {
        let (tx, _rx) = mpsc::channel(8);
        let st = demo_state();
        let lines: Vec<String> = (0..40).map(|i| format!("log-entry-{i:02}")).collect();

        // 1. At 80x28 with demo_state, there is insufficient vertical room to dock below the Flare
        //    card so logs open as a centered overlay (w = 72 -> inner_w = 68, h = 28-6 = 22 ->
        //    19 visible rows). Scrolling up once from follow=true MUST move the topmost visible
        //    row immediately (zero dead key presses past real max_scroll).
        let mut ui_overlay = UiLoop {
            theme: resolve_theme(None),
            caps: CapStyle::Round,
            logs_wrap: true,
            state: st.clone(),
            logs: Some(LogsPane {
                stream_id: 1,
                group: "glm53f".into(),
                launch: None,
                lines: lines.clone(),
                scroll: 0,
                follow: true,
                wrap: true,
                ended: false,
            }),
            modal: None,
            toast: None,
            paused: false,
            next_log_stream_id: 2,
            last_cols: 80,
            last_rows: 28,
            last_logs_viewport: None,
        };
        let render_overlay = |ui: &mut UiLoop| -> String {
            let ctx = RenderCtx {
                theme: ui.theme,
                caps: ui.caps,
                state: &ui.state,
                logs: ui.logs.as_ref(),
                modal: None,
                toast: None,
                paused: false,
                now_s: 1.0,
            };
            let rendered = render::render_frame_with_layout(&ctx, 80, 28);
            ui.last_logs_viewport = rendered.logs_viewport.map(|vp| (80, 28, vp));
            strip_ansi(&rendered.ansi)
        };
        let bottom_frame = render_overlay(&mut ui_overlay);
        let vp = ui_overlay
            .last_logs_viewport
            .expect("overlay viewport rendered")
            .2;
        assert_eq!(vp.inner_w, 68);
        assert_eq!(vp.visible_rows, 19);
        assert!(bottom_frame.contains("log-entry-39"));
        assert!(!bottom_frame.contains("log-entry-20"));

        // Single Up press immediately steps back by 1 row (revealing log-entry-20, hiding 39).
        assert!(ui_overlay.handle_key(Key::Up, &tx));
        assert_eq!(ui_overlay.logs.as_ref().unwrap().scroll, 40 - 19 - 1);
        let up_one_frame = render_overlay(&mut ui_overlay);
        assert!(
            up_one_frame.contains("log-entry-20") && !up_one_frame.contains("log-entry-39"),
            "first Up key press in overlay logs must move viewport immediately:\n{up_one_frame}"
        );

        // 2. At 140x50, logs are docked below the Flare card; pre-frame-1 `effective_logs_viewport`
        //    agrees 100% with the actual rendered viewport.
        let ui_docked = UiLoop {
            theme: resolve_theme(None),
            caps: CapStyle::Round,
            logs_wrap: true,
            state: st,
            logs: Some(LogsPane {
                stream_id: 2,
                group: "glm53f".into(),
                launch: None,
                lines,
                scroll: 0,
                follow: true,
                wrap: true,
                ended: false,
            }),
            modal: None,
            toast: None,
            paused: false,
            next_log_stream_id: 3,
            last_cols: 140,
            last_rows: 50,
            last_logs_viewport: None,
        };
        let pre_render_vp = ui_docked.effective_logs_viewport();
        let ctx = RenderCtx {
            theme: ui_docked.theme,
            caps: ui_docked.caps,
            state: &ui_docked.state,
            logs: ui_docked.logs.as_ref(),
            modal: None,
            toast: None,
            paused: false,
            now_s: 1.0,
        };
        let rendered_vp = render::render_frame_with_layout(&ctx, 140, 50)
            .logs_viewport
            .expect("docked viewport rendered");
        assert_eq!(pre_render_vp, rendered_vp);
    }
}
