//! Auxiliary GPU services registry, legacy ComfyUI, full-stack control, and SSE log tailing.

use std::convert::Infallible;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use crate::keys::KeyScope;

use axum::extract::{Extension, Path, Query, State};
use axum::http::StatusCode;
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use futures_util::{Stream, StreamExt};
use serde::Deserialize;
use serde_json::json;

use crate::comfy;
use crate::config::ServiceConfig;
use crate::control::{self, StopDrain};
use crate::services::{self, LogSource, ServiceError};

use super::{
    ApiError, App, Json, KeyName, StopOptions, accepted, body, is_known_cluster_node, query_flag,
    required_body,
};

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct FullStartRequest {
    group: Option<String>,
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct FullRestartRequest {
    group: Option<String>,
    force: bool,
    drain: bool,
    drain_timeout_seconds: Option<u64>,
}

pub(super) async fn get_comfy(State(app): State<Arc<App>>) -> Result<Json, ApiError> {
    let Some(cfg) = app.config.comfy.as_ref() else {
        return Err(ApiError(
            StatusCode::NOT_FOUND,
            "ComfyUI is not configured in uplink.toml".into(),
        ));
    };
    let state = match app.store.comfy() {
        Some(st) => st,
        None => {
            let st = comfy::probe_once(cfg).await;
            app.store.set_comfy(st.clone());
            st
        }
    };
    Ok(Json(json!(state)))
}

pub(super) async fn start_comfy(
    State(app): State<Arc<App>>,
    Extension(KeyName(key)): Extension<KeyName>,
) -> Response {
    accepted(control::comfy_start(&app, &key).await)
}

pub(super) async fn stop_comfy(
    State(app): State<Arc<App>>,
    Extension(KeyName(key)): Extension<KeyName>,
    bytes: axum::body::Bytes,
) -> Response {
    match body::<StopOptions>(&bytes) {
        Ok(options) => accepted(control::comfy_stop(&app, &key, options.force).await),
        Err(error) => error.into_response(),
    }
}

const MAX_LOG_TAIL_BYTES: u64 = 256 * 1024;
const MAX_SSE_LINE_BYTES: usize = 64 * 1024;

/// Tail a local log file over SSE: reads at most the trailing 256 KiB initially (emitting the
/// last 200 lines), then polls for appended bytes (bounded per poll) and detects rotation via
/// `(st_dev, st_ino)` or truncation. Raw bytes are buffered until `\n` so split multi-byte UTF-8
/// or binary output never corrupts or aborts the stream.
fn spawn_file_tail_sse(log_path: PathBuf, sender: tokio::sync::mpsc::Sender<Event>) {
    tokio::spawn(async move {
        use std::os::unix::fs::MetadataExt;
        use tokio::io::{AsyncReadExt, AsyncSeekExt};

        let mut offset = 0u64;
        let mut dev_ino: Option<(u64, u64)> = None;
        if let Ok(mut file) = tokio::fs::File::open(&log_path).await
            && let Ok(meta) = file.metadata().await
        {
            let len = meta.len();
            dev_ino = Some((meta.dev(), meta.ino()));
            let start_pos = len.saturating_sub(MAX_LOG_TAIL_BYTES);
            if file.seek(std::io::SeekFrom::Start(start_pos)).await.is_ok() {
                let mut buf = Vec::new();
                if file
                    .take(MAX_LOG_TAIL_BYTES)
                    .read_to_end(&mut buf)
                    .await
                    .is_ok()
                {
                    offset = start_pos + buf.len() as u64;
                    let slice = if start_pos > 0 {
                        match buf.iter().position(|&b| b == b'\n') {
                            Some(pos) => &buf[pos + 1..],
                            None => &buf[..],
                        }
                    } else {
                        &buf[..]
                    };
                    let text = String::from_utf8_lossy(slice);
                    let lines: Vec<&str> = text.lines().collect();
                    let skip = lines.len().saturating_sub(200);
                    for line in &lines[skip..] {
                        if sender
                            .send(Event::default().event("line").data(*line))
                            .await
                            .is_err()
                        {
                            return;
                        }
                    }
                }
            }
        }

        let mut pending: Vec<u8> = Vec::new();
        loop {
            tokio::select! {
                _ = sender.closed() => return,
                _ = tokio::time::sleep(Duration::from_millis(250)) => {}
            }
            let Ok(meta) = tokio::fs::metadata(&log_path).await else {
                continue;
            };
            let cur_id = (meta.dev(), meta.ino());
            let len = meta.len();
            if dev_ino != Some(cur_id) || len < offset {
                dev_ino = Some(cur_id);
                offset = 0;
                pending.clear();
            }
            if len == offset {
                continue;
            }
            let Ok(mut file) = tokio::fs::File::open(&log_path).await else {
                continue;
            };
            if file.seek(std::io::SeekFrom::Start(offset)).await.is_err() {
                continue;
            }
            let mut buf = Vec::new();
            if file
                .take(MAX_LOG_TAIL_BYTES)
                .read_to_end(&mut buf)
                .await
                .is_err()
            {
                continue;
            }
            if buf.is_empty() {
                continue;
            }
            offset += buf.len() as u64;
            pending.extend_from_slice(&buf);
            if pending.len() > MAX_SSE_LINE_BYTES * 4 {
                let keep = pending.len() - MAX_SSE_LINE_BYTES;
                pending.drain(..keep);
            }
            while let Some(nl) = pending.iter().position(|&b| b == b'\n') {
                let mut raw_line = pending.drain(..=nl).collect::<Vec<u8>>();
                if raw_line.last() == Some(&b'\n') {
                    raw_line.pop();
                }
                if raw_line.last() == Some(&b'\r') {
                    raw_line.pop();
                }
                let line = String::from_utf8_lossy(&raw_line).into_owned();
                if sender
                    .send(Event::default().event("line").data(line))
                    .await
                    .is_err()
                {
                    return;
                }
            }
        }
    });
}

/// Stream a child process's stdout and stderr as SSE `line` events (decoding invalid UTF-8
/// lossily and capping line length during reading without cancel-unsafe `read_until` drops)
/// and terminate the isolated process group cleanly when the client disconnects.
pub(super) fn spawn_child_logs_sse(
    mut child: tokio::process::Child,
    mut guard: crate::proc_runner::ProcessGroupGuard,
    end_label: String,
    sender: tokio::sync::mpsc::Sender<Event>,
) {
    let stdout = child.stdout.take().expect("piped stdout");
    let stderr = child.stderr.take().expect("piped stderr");
    tokio::spawn(async move {
        let (line_tx, mut line_rx) = tokio::sync::mpsc::channel::<String>(64);
        let out_tx = line_tx.clone();
        let mut out_task = tokio::spawn(crate::proc_runner::pump_lines_async(
            stdout,
            MAX_SSE_LINE_BYTES,
            move |line| {
                let tx = out_tx.clone();
                async move { tx.send(line).await.is_ok() }
            },
        ));
        let mut err_task = tokio::spawn(crate::proc_runner::pump_lines_async(
            stderr,
            MAX_SSE_LINE_BYTES,
            move |line| {
                let tx = line_tx.clone();
                async move { tx.send(line).await.is_ok() }
            },
        ));

        let mut disconnected = false;
        loop {
            tokio::select! {
                _ = sender.closed() => {
                    disconnected = true;
                    break;
                }
                maybe_line = line_rx.recv() => {
                    let Some(line) = maybe_line else {
                        break;
                    };
                    if sender
                        .send(Event::default().event("line").data(line))
                        .await
                        .is_err()
                    {
                        disconnected = true;
                        break;
                    }
                }
            }
        }

        if disconnected {
            guard.kill_now();
            let _ = child.start_kill();
            let _ =
                tokio::time::timeout(crate::proc_runner::POST_KILL_WAIT_GRACE, child.wait()).await;
            out_task.abort();
            err_task.abort();
            return;
        }

        guard.disarm();
        let _ = tokio::join!(&mut out_task, &mut err_task);
        let _ = tokio::time::timeout(crate::proc_runner::POST_KILL_WAIT_GRACE, child.wait()).await;
        let _ = sender
            .send(Event::default().event("end").data(end_label))
            .await;
    });
}

/// Server-sent `line` events following `[comfy].log`, emitting the last 200 lines first.
pub(super) async fn comfy_logs(
    State(app): State<Arc<App>>,
    Extension(KeyName(key)): Extension<KeyName>,
    Extension(scope): Extension<KeyScope>,
) -> Result<Sse<impl Stream<Item = Result<Event, Infallible>>>, ApiError> {
    let Some(cfg) = app.config.comfy.as_ref() else {
        return Err(ApiError(
            StatusCode::NOT_FOUND,
            "ComfyUI is not configured in uplink.toml".into(),
        ));
    };
    let Some(log_path) = cfg.log.clone() else {
        return Err(ApiError(
            StatusCode::NOT_FOUND,
            "[comfy].log is not configured in uplink.toml".into(),
        ));
    };
    if tokio::fs::metadata(&log_path).await.is_err() {
        return Err(ApiError(
            StatusCode::NOT_FOUND,
            format!("ComfyUI log file {} does not exist", log_path.display()),
        ));
    }
    let sse_slot = app.acquire_sse_slot(&key, scope == KeyScope::Admin)?;
    let (sender, receiver) = tokio::sync::mpsc::channel::<Event>(64);
    spawn_file_tail_sse(log_path, sender);
    let events = tokio_stream::wrappers::ReceiverStream::new(receiver).map(move |ev| {
        let _hold = &sse_slot;
        Ok(ev)
    });
    Ok(Sse::new(events).keep_alive(KeepAlive::default()))
}

pub(super) async fn full_start(
    State(app): State<Arc<App>>,
    Extension(KeyName(key)): Extension<KeyName>,
    bytes: axum::body::Bytes,
) -> Response {
    match body::<FullStartRequest>(&bytes) {
        Ok(req) => accepted(control::full_start(&app, req.group, &key).await),
        Err(error) => error.into_response(),
    }
}

pub(super) async fn full_stop(
    State(app): State<Arc<App>>,
    Extension(KeyName(key)): Extension<KeyName>,
    bytes: axum::body::Bytes,
) -> Response {
    match body::<StopOptions>(&bytes) {
        Ok(options) => accepted(control::full_stop(&app, &key, options.to_drain()).await),
        Err(error) => error.into_response(),
    }
}

pub(super) async fn fleet_down(
    State(app): State<Arc<App>>,
    Extension(KeyName(key)): Extension<KeyName>,
) -> Response {
    match control::fleet_down(&app, &key).await {
        Ok(outcome) => outcome.into(),
        Err(refusal) => refusal.into(),
    }
}

pub(super) async fn full_restart(
    State(app): State<Arc<App>>,
    Extension(KeyName(key)): Extension<KeyName>,
    bytes: axum::body::Bytes,
) -> Response {
    match body::<FullRestartRequest>(&bytes) {
        Ok(req) => accepted(
            control::full_restart(
                &app,
                req.group,
                &key,
                StopDrain {
                    force: req.force,
                    drain: req.drain,
                    drain_timeout_seconds: req.drain_timeout_seconds,
                },
            )
            .await,
        ),
        Err(error) => error.into_response(),
    }
}

impl From<ServiceError> for ApiError {
    fn from(err: ServiceError) -> Self {
        match err {
            ServiceError::BadRequest(msg) => Self(StatusCode::BAD_REQUEST, msg),
            ServiceError::NotFound(msg) => Self(StatusCode::NOT_FOUND, msg),
            ServiceError::Conflict(msg) => Self(StatusCode::CONFLICT, msg),
            ServiceError::Internal(msg) => Self(StatusCode::INTERNAL_SERVER_ERROR, msg),
        }
    }
}

#[derive(Default, Deserialize)]
#[serde(default)]
pub(super) struct ServicesQuery {
    refresh: Option<String>,
}

pub(super) async fn list_services(
    State(app): State<Arc<App>>,
    Query(query): Query<ServicesQuery>,
) -> Json {
    let refresh = query_flag(query.refresh.as_deref());
    if refresh {
        let orbit_addrs = crate::ssh::load_orbit_addresses(app.config.effective_orbit_config());
        for svc in app.services.list_configs() {
            let st = services::probe_once(&svc, &orbit_addrs).await;
            app.services.set_status(st);
        }
        app.store.set_services(app.services.all_statuses());
    }
    Json(json!({
        "services": app.services.all_statuses(),
    }))
}

pub(super) async fn get_service(
    State(app): State<Arc<App>>,
    Path(id): Path<String>,
) -> Result<Json, ApiError> {
    let Some(svc) = app.services.get(&id) else {
        return Err(ApiError(
            StatusCode::NOT_FOUND,
            format!("no service named '{id}'"),
        ));
    };
    let status = match app.services.status(&id) {
        Some(st) => st,
        None => {
            let orbit_addrs = crate::ssh::load_orbit_addresses(app.config.effective_orbit_config());
            let st = services::probe_once(&svc, &orbit_addrs).await;
            app.services.set_status(st.clone());
            app.store.set_services(app.services.all_statuses());
            st
        }
    };
    let cfg = &svc.config;
    let redacted_config = json!({
        "id": cfg.id,
        "name": cfg.name,
        "kind": cfg.kind,
        "category": cfg.category,
        "driver": cfg.driver,
        "node": cfg.node,
        "url": crate::gateway::redact_url_credentials(&cfg.url),
        "public_url": cfg
            .public_url
            .as_deref()
            .map(crate::gateway::redact_url_credentials),
        "health_path": cfg.health_path,
        "container": cfg.container,
        "unit": cfg.unit,
        "systemd_user": cfg.systemd_user,
        "has_start": !cfg.start.is_empty(),
        "has_stop": !cfg.stop.is_empty(),
        "has_log": cfg.log.is_some(),
        "has_pid_file": cfg.pid_file.is_some(),
        "warn_on_flare_overlap": cfg.warn_on_flare_overlap,
        "stop_on_quiet_hours": cfg.stop_on_quiet_hours,
        "start_timeout_seconds": cfg.start_timeout_seconds,
        "stop_timeout_seconds": cfg.stop_timeout_seconds,
    });
    Ok(Json(json!({
        "service": status,
        "config": redacted_config,
        "source": svc.source,
    })))
}

pub(super) async fn register_service(
    State(app): State<Arc<App>>,
    Extension(KeyName(key)): Extension<KeyName>,
    bytes: axum::body::Bytes,
) -> Result<(StatusCode, Json), ApiError> {
    let cfg: ServiceConfig = required_body(&bytes)?;
    if let Some(node) = cfg.node.as_deref().map(str::trim).filter(|s| !s.is_empty())
        && !is_known_cluster_node(&app, node)
    {
        return Err(ApiError(
            StatusCode::BAD_REQUEST,
            format!("unknown cluster node '{node}'"),
        ));
    }
    // HTTP API allows docker, systemd (user units only), and monitor drivers only.
    let registered = app.services.register_dynamic(cfg, false)?;
    let orbit_addrs = crate::ssh::load_orbit_addresses(app.config.effective_orbit_config());
    let st = services::probe_once(&registered, &orbit_addrs).await;
    app.services.set_status(st.clone());
    app.store.set_services(app.services.all_statuses());
    app.record_audit(
        "services",
        json!({
            "event": "service_registered",
            "key": key,
            "service": registered.config.id,
            "driver": registered.config.driver.as_str(),
            "kind": registered.config.kind.as_str(),
            "node": st.node,
            "url": st.url,
        }),
    )
    .await;
    Ok((
        StatusCode::CREATED,
        Json(json!({
            "service": st,
            "config": registered.config,
            "source": registered.source,
        })),
    ))
}

pub(super) async fn deregister_service(
    State(app): State<Arc<App>>,
    Extension(KeyName(key)): Extension<KeyName>,
    Path(id): Path<String>,
) -> Result<Json, ApiError> {
    let removed = app.services.deregister_dynamic(&id)?;
    app.store.set_services(app.services.all_statuses());
    app.record_audit(
        "services",
        json!({
            "event": "service_deregistered",
            "key": key,
            "service": removed.id,
            "driver": removed.driver.as_str(),
        }),
    )
    .await;
    Ok(Json(json!({
        "removed": removed.id,
    })))
}

pub(super) async fn start_service(
    State(app): State<Arc<App>>,
    Extension(KeyName(key)): Extension<KeyName>,
    Path(id): Path<String>,
) -> Response {
    accepted(control::service_start(&app, &id, &key).await)
}

pub(super) async fn stop_service(
    State(app): State<Arc<App>>,
    Extension(KeyName(key)): Extension<KeyName>,
    Path(id): Path<String>,
    bytes: axum::body::Bytes,
) -> Response {
    match body::<StopOptions>(&bytes) {
        Ok(options) => accepted(control::service_stop(&app, &id, &key, options.force).await),
        Err(error) => error.into_response(),
    }
}

/// Server-sent `line` events streaming a registered service's live logs (local file tail,
/// `docker logs -f`, `journalctl -f`, or SSH remote log follower).
pub(super) async fn service_logs(
    State(app): State<Arc<App>>,
    Extension(KeyName(key)): Extension<KeyName>,
    Extension(scope): Extension<KeyScope>,
    Path(id): Path<String>,
) -> Result<Sse<impl Stream<Item = Result<Event, Infallible>>>, ApiError> {
    let Some(svc) = app.services.get(&id) else {
        return Err(ApiError(
            StatusCode::NOT_FOUND,
            format!("no service named '{id}'"),
        ));
    };
    let orbit_addrs = crate::ssh::load_orbit_addresses(app.config.effective_orbit_config());
    let source = services::build_log_source(&svc.config, &app.config.ssh, &orbit_addrs)
        .map_err(|e| ApiError(StatusCode::NOT_FOUND, e))?;

    let is_admin = scope == KeyScope::Admin;
    let sse_slot = app.acquire_sse_slot(&key, is_admin)?;
    let mut attach_slot = None;
    let (sender, receiver) = tokio::sync::mpsc::channel::<Event>(64);
    match source {
        LogSource::LocalFile(log_path) => {
            spawn_file_tail_sse(log_path, sender);
        }
        LogSource::Command(cmd) => {
            attach_slot = Some(app.acquire_attach_slot(&key, is_admin)?);
            let (child, guard) = crate::proc_runner::spawn_isolated(cmd).map_err(|e| {
                ApiError(
                    StatusCode::BAD_GATEWAY,
                    format!("cannot stream logs for service '{id}': {e}"),
                )
            })?;
            spawn_child_logs_sse(child, guard, id, sender);
        }
    }
    let events = tokio_stream::wrappers::ReceiverStream::new(receiver).map(move |ev| {
        let _hold_sse = &sse_slot;
        let _hold_attach = &attach_slot;
        Ok(ev)
    });
    Ok(Sse::new(events).keep_alive(KeepAlive::default()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn spawn_child_logs_sse_preserves_interleaved_partial_lines_and_caps_oversized_lines() {
        let mut cmd = tokio::process::Command::new("sh");
        cmd.args([
            "-c",
            "printf 'alpha-'; sleep 0.05; printf 'err-mid\\n' >&2; sleep 0.05; printf 'omega\\n'; head -c 70000 /dev/zero | tr '\\0' 'x'; printf '\\n'",
        ]);
        let (child, guard) = crate::proc_runner::spawn_isolated(cmd).unwrap();
        let (tx, rx) = tokio::sync::mpsc::channel::<Event>(64);
        spawn_child_logs_sse(child, guard, "done-label".into(), tx);

        let stream = tokio_stream::wrappers::ReceiverStream::new(rx).map(Ok::<_, Infallible>);
        let resp = Sse::new(stream).into_response();
        let bytes = http_body_util::BodyExt::collect(resp.into_body())
            .await
            .unwrap()
            .to_bytes();
        let text = String::from_utf8_lossy(&bytes);

        assert!(
            text.contains("event: line\ndata: err-mid\n"),
            "missing stderr line: {text}"
        );
        assert!(
            text.contains("event: line\ndata: alpha-omega\n"),
            "partial stdout prefix was lost across interleaved stderr: {text}"
        );
        let long_line = text
            .lines()
            .filter_map(|l| l.strip_prefix("data: "))
            .find(|d| d.starts_with("xxxx"))
            .expect("missing capped long line");
        assert_eq!(long_line.len(), MAX_SSE_LINE_BYTES);
        assert!(
            text.contains("event: end\ndata: done-label\n"),
            "missing end event: {text}"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn spawn_child_logs_sse_kills_process_group_on_client_disconnect() {
        let mut cmd = tokio::process::Command::new("sh");
        cmd.args(["-c", "sleep 30 >/dev/null 2>&1 & echo $!; wait"]);
        let (child, guard) = crate::proc_runner::spawn_isolated(cmd).unwrap();
        let pid = child.id().unwrap() as i32;
        let (tx, mut rx) = tokio::sync::mpsc::channel::<Event>(16);
        spawn_child_logs_sse(child, guard, "done".into(), tx);

        // Wait for the grandchild PID line, then drop the receiver to simulate SSE disconnect.
        let first = tokio::time::timeout(Duration::from_secs(3), rx.recv())
            .await
            .expect("timed out waiting for first SSE line")
            .expect("SSE stream ended before emitting grandchild pid");
        let resp = Sse::new(tokio_stream::once(Ok::<_, Infallible>(first))).into_response();
        let bytes = http_body_util::BodyExt::collect(resp.into_body())
            .await
            .unwrap()
            .to_bytes();
        let text = String::from_utf8_lossy(&bytes);
        let grandchild_pid: i32 = text
            .lines()
            .find_map(|l| l.strip_prefix("data: "))
            .expect("missing SSE data line")
            .trim()
            .parse()
            .expect("expected numeric grandchild pid");
        drop(rx);

        let deadline = std::time::Instant::now() + Duration::from_secs(3);
        let mut gone = false;
        while std::time::Instant::now() < deadline {
            if crate::proc_runner::is_process_dead(pid)
                && crate::proc_runner::is_process_dead(grandchild_pid)
            {
                gone = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(
            gone,
            "SSE log process group (child {pid}, grandchild {grandchild_pid}) survived disconnect"
        );
    }
}
