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

use super::{ApiError, App, Json, KeyName, StopOptions, accepted, body, is_known_cluster_node};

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
/// lossily instead of terminating the stream) and terminate the child when the client disconnects.
pub(super) fn spawn_child_logs_sse(
    mut child: tokio::process::Child,
    end_label: String,
    sender: tokio::sync::mpsc::Sender<Event>,
) {
    let stdout = child.stdout.take().expect("piped stdout");
    let stderr = child.stderr.take().expect("piped stderr");
    tokio::spawn(async move {
        use tokio::io::{AsyncBufReadExt, BufReader};
        let mut stdout = BufReader::new(stdout);
        let mut stderr = BufReader::new(stderr);
        let mut out_buf = Vec::with_capacity(512);
        let mut err_buf = Vec::with_capacity(512);
        let (mut out_open, mut err_open) = (true, true);
        while out_open || err_open {
            out_buf.clear();
            err_buf.clear();
            let line = tokio::select! {
                _ = sender.closed() => {
                    let _ = child.kill().await;
                    let _ = child.wait().await;
                    return;
                }
                res = stdout.read_until(b'\n', &mut out_buf), if out_open => match res {
                    Ok(0) | Err(_) => { out_open = false; continue }
                    Ok(_) => {
                        if out_buf.len() > MAX_SSE_LINE_BYTES {
                            out_buf.truncate(MAX_SSE_LINE_BYTES);
                        }
                        while matches!(out_buf.last(), Some(b'\n' | b'\r')) {
                            out_buf.pop();
                        }
                        String::from_utf8_lossy(&out_buf).into_owned()
                    }
                },
                res = stderr.read_until(b'\n', &mut err_buf), if err_open => match res {
                    Ok(0) | Err(_) => { err_open = false; continue }
                    Ok(_) => {
                        if err_buf.len() > MAX_SSE_LINE_BYTES {
                            err_buf.truncate(MAX_SSE_LINE_BYTES);
                        }
                        while matches!(err_buf.last(), Some(b'\n' | b'\r')) {
                            err_buf.pop();
                        }
                        String::from_utf8_lossy(&err_buf).into_owned()
                    }
                },
            };
            if sender
                .send(Event::default().event("line").data(line))
                .await
                .is_err()
            {
                let _ = child.kill().await;
                let _ = child.wait().await;
                return;
            }
        }
        let _ = child.wait().await;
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
        Ok(control::FleetDownOutcome::AlreadyIdle) => (
            StatusCode::OK,
            Json(json!({
                "already_idle": true,
                "message": "Fleet is already idle — no Flare groups or controllable services are running.",
                "stopping_groups": [],
                "stopping_services": [],
            })),
        )
            .into_response(),
        Ok(control::FleetDownOutcome::Started(plan)) => (
            StatusCode::ACCEPTED,
            Json(json!({
                "already_idle": false,
                "operation": plan.operation,
                "stopping_groups": plan.stopping_groups,
                "stopping_services": plan.stopping_services,
            })),
        )
            .into_response(),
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
    let refresh = matches!(query.refresh.as_deref(), Some("1" | "true" | "yes"));
    if refresh {
        let orbit_addrs = crate::ssh::load_orbit_addresses(
            app.config
                .ssh
                .orbit_config
                .as_deref()
                .or(app.config.orbit_config.as_deref()),
        );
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
            let orbit_addrs = crate::ssh::load_orbit_addresses(
                app.config
                    .ssh
                    .orbit_config
                    .as_deref()
                    .or(app.config.orbit_config.as_deref()),
            );
            let st = services::probe_once(&svc, &orbit_addrs).await;
            app.services.set_status(st.clone());
            app.store.set_services(app.services.all_statuses());
            st
        }
    };
    Ok(Json(json!({
        "service": status,
        "config": svc.config,
        "source": svc.source,
    })))
}

pub(super) async fn register_service(
    State(app): State<Arc<App>>,
    Extension(KeyName(key)): Extension<KeyName>,
    bytes: axum::body::Bytes,
) -> Result<(StatusCode, Json), ApiError> {
    let cfg: ServiceConfig = serde_json::from_slice(&bytes).map_err(|e| {
        ApiError(
            StatusCode::BAD_REQUEST,
            format!("invalid request body: {e}"),
        )
    })?;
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
    let orbit_addrs = crate::ssh::load_orbit_addresses(
        app.config
            .ssh
            .orbit_config
            .as_deref()
            .or(app.config.orbit_config.as_deref()),
    );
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
    let orbit_addrs = crate::ssh::load_orbit_addresses(
        app.config
            .ssh
            .orbit_config
            .as_deref()
            .or(app.config.orbit_config.as_deref()),
    );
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
        LogSource::Command(mut cmd) => {
            attach_slot = Some(app.acquire_attach_slot(&key, is_admin)?);
            let child = cmd.spawn().map_err(|e| {
                ApiError(
                    StatusCode::BAD_GATEWAY,
                    format!("cannot stream logs for service '{id}': {e}"),
                )
            })?;
            spawn_child_logs_sse(child, id, sender);
        }
    }
    let events = tokio_stream::wrappers::ReceiverStream::new(receiver).map(move |ev| {
        let _hold_sse = &sse_slot;
        let _hold_attach = &attach_slot;
        Ok(ev)
    });
    Ok(Sse::new(events).keep_alive(KeepAlive::default()))
}
