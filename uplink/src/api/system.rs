//! System, health, telemetry, audit, config, doctor, tools, gateway, and notify routes.

use std::convert::Infallible;
use std::path::PathBuf;
use std::sync::Arc;

use crate::keys::KeyScope;

use axum::extract::{Extension, Query, State};
use axum::http::{StatusCode, header};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use futures_util::{Stream, StreamExt};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio_stream::wrappers::BroadcastStream;

use crate::audit;
use crate::gateway;
use crate::metrics::HISTORY_POINTS;
use crate::observability::LiveSelfMetrics;
use crate::tools;

use super::groups::resolve_group_display_url;
use super::{ApiError, App, Json, KeyName, RestartMode, body, query_flag, required_body};

/// Seconds of history `GET /api/metrics` returns when the request names no window.
const DEFAULT_WINDOW: u64 = 600;

async fn build_health_document(app: &App) -> (bool, Value) {
    let stream_alive = app.store.alive();
    let wire_available = app.flare.wire.as_ref().is_some_and(|w| w.is_available());
    let flare_version = app.resolve_flare_version().await;
    let backend_ok = flare_version.is_some() || wire_available;
    let healthy = stream_alive && backend_ok;
    let mut degraded_reasons: Vec<&'static str> = Vec::new();
    if !stream_alive {
        degraded_reasons.push("metrics_stream_down");
    }
    if !backend_ok {
        degraded_reasons.push("flare_unavailable");
    }
    let mut stream_info = app.store.stream();
    if let Some(obj) = stream_info.as_object_mut() {
        obj.remove("last_error");
    }
    let body = json!({
        "status": if healthy { "ok" } else { "degraded" },
        "healthy": healthy,
        "degraded_reasons": degraded_reasons,
        "version": env!("CARGO_PKG_VERSION"),
        "instance_id": app.instance_id,
        "tls": app.config.tls.is_some(),
        "flare": {
            "version": flare_version,
            "orbit_backend": app.config.orbit_backend.as_str(),
            "orbit_wire_available": wire_available,
        },
        "metrics_stream": stream_info,
    });
    (healthy, body)
}

/// Liveness + honest subsystem health summary (`200 OK` with `"status": "ok" | "degraded"`).
pub(super) async fn health(State(app): State<Arc<App>>) -> Json {
    let (_, body) = build_health_document(&app).await;
    Json(body)
}

/// Readiness probe: returns `200 OK` when metrics stream and Flare/Orbit backend are healthy,
/// or `503 Service Unavailable` when degraded.
pub(super) async fn ready(State(app): State<Arc<App>>) -> Response {
    let (healthy, body) = build_health_document(&app).await;
    let code = if healthy {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    (code, Json(body)).into_response()
}

#[derive(Deserialize)]
pub(super) struct SelfMetricsQuery {
    format: Option<String>,
}

/// Auth-gated (`read` scope) self-metrics endpoint exposing Uplink's own operational counters
/// and gauges in Prometheus 0.0.4 text format (default) or JSON (`?format=json` /
/// `Accept: application/json`).
pub(super) async fn get_self_metrics(
    State(app): State<Arc<App>>,
    Query(query): Query<SelfMetricsQuery>,
    headers: axum::http::HeaderMap,
) -> Response {
    let want_json = match query.format.as_deref().map(str::trim) {
        Some(f) if f.eq_ignore_ascii_case("json") => true,
        Some(f)
            if f.eq_ignore_ascii_case("prometheus")
                || f.eq_ignore_ascii_case("prom")
                || f.eq_ignore_ascii_case("text") =>
        {
            false
        }
        Some(other) => {
            return ApiError(
                StatusCode::BAD_REQUEST,
                format!("unsupported format '{other}' (expected 'prometheus' or 'json')"),
            )
            .into_response();
        }
        None => headers
            .get(header::ACCEPT)
            .and_then(|v| v.to_str().ok())
            .is_some_and(|accept| {
                accept.contains("application/json") && !accept.contains("text/plain")
            }),
    };

    let (stream_alive, stream_samples, stream_restarts) = app.store.stream_counters();
    let (openai_active, openai_requests, openai_errors) = app.openai.counters();
    let openai_hotswaps = app.openai.hotswap_counters();
    let (keys_configured, keys_active) = {
        let keys = app.keys.lock().unwrap_or_else(|e| e.into_inner());
        (keys.entries().len(), keys.active_count())
    };
    let mut sse_subscribers = std::collections::BTreeMap::new();
    sse_subscribers.insert("metrics", app.store.subscriber_count());
    sse_subscribers.insert("operation", app.control.subscriber_count());
    sse_subscribers.insert("audit", app.audit.subscriber_count());
    sse_subscribers.insert("benchmark", app.bench.subscriber_count());
    sse_subscribers.insert("maintenance", app.maint.subscriber_count());
    sse_subscribers.insert("flare_update", app.flare_update.subscriber_count());
    sse_subscribers.insert("downloads", app.catalog.subscriber_count());
    sse_subscribers.insert("ignition", app.catalog.ignition.subscriber_count());

    let snapshot = app.self_metrics.snapshot(LiveSelfMetrics {
        metrics_stream_alive: stream_alive,
        metrics_stream_samples: stream_samples,
        metrics_stream_restarts: stream_restarts,
        operation_running: app.control.running().is_some(),
        sse_subscribers,
        gateway_hooks: app.gateway.hook_counters(&app.config.gateway_hooks),
        openai_active_streams: openai_active,
        openai_requests_total: openai_requests,
        openai_errors_total: openai_errors,
        openai_hotswaps,
        api_keys_configured: keys_configured,
        api_keys_active: keys_active,
    });

    if want_json {
        Json(snapshot.to_json()).into_response()
    } else {
        (
            [(
                header::CONTENT_TYPE,
                "text/plain; version=0.0.4; charset=utf-8",
            )],
            snapshot.to_prometheus(),
        )
            .into_response()
    }
}

#[derive(Deserialize)]
pub(super) struct MetricsQuery {
    /// Seconds of history, at most the hour Uplink keeps.
    window: Option<u64>,
    /// Only this group's history.
    group: Option<String>,
}

pub(super) async fn metrics(
    State(app): State<Arc<App>>,
    Query(query): Query<MetricsQuery>,
) -> Json {
    let window = query
        .window
        .unwrap_or(DEFAULT_WINDOW)
        .min(HISTORY_POINTS as u64);
    Json(app.store.history(window, query.group.as_deref()))
}

/// Prometheus 0.0.4 text exposition endpoint for live cluster GPU, host, RDMA, inference,
/// KV/MTP/Engram, and UPS telemetry (`read` scope).
pub(super) async fn cluster_prometheus(State(app): State<Arc<App>>) -> Response {
    let live = app.store.live();
    let ups = app.ups.snapshot();
    let (stream_alive, _, _) = app.store.stream_counters();
    let body = crate::observability::render_cluster_prometheus(&live, Some(&ups), stream_alive);
    (
        [(
            header::CONTENT_TYPE,
            "text/plain; version=0.0.4; charset=utf-8",
        )],
        body,
    )
        .into_response()
}

/// Server-sent events: one `sample` event per second with the live view of every group and
/// node, the same object `GET /api/metrics` returns without the `series`.
pub(super) async fn stream(
    State(app): State<Arc<App>>,
    Extension(KeyName(key)): Extension<KeyName>,
    Extension(scope): Extension<KeyScope>,
) -> Result<Sse<impl Stream<Item = Result<Event, Infallible>>>, ApiError> {
    let slot = app.acquire_sse_slot(&key, scope == KeyScope::Admin)?;
    let rx = app.store.subscribe();
    let first = app.store.live().to_string();
    let later = BroadcastStream::new(rx)
        // A subscriber that fell behind skips the samples it missed.
        .filter_map(|tick| async move { tick.ok() })
        .map(|tick| tick.as_str().to_owned());
    let events = futures_util::stream::once(async move { first })
        .chain(later)
        .map(move |data| {
            let _hold = &slot;
            Ok(Event::default().event("sample").data(data))
        });
    Ok(Sse::new(events).keep_alive(KeepAlive::default()))
}

#[derive(Default, Deserialize)]
#[serde(default)]
pub(super) struct ToolsQuery {
    check_updates: Option<String>,
}

pub(super) async fn get_tools(
    State(app): State<Arc<App>>,
    Query(query): Query<ToolsQuery>,
) -> Json {
    let check_updates = query_flag(query.check_updates.as_deref());
    let list = tools::probe_all(&app.config, &app.tool_cache, check_updates).await;
    Json(json!({
        "check_updates": check_updates,
        "tools": list,
    }))
}

fn resolve_local_orca_upgrade_hint(app: &App) -> Option<tools::OrcaUpgradeHint> {
    let services = app.services.list_configs();
    let svc = services
        .iter()
        .find(|s| s.config.id.eq_ignore_ascii_case("orca-server"))
        .or_else(|| {
            services.iter().find(|s| {
                s.config
                    .unit
                    .as_deref()
                    .is_some_and(|u| u == "orca-server.service" || u == "orca-serve.service")
            })
        })?;
    // Only apply service hints when the service runs on the local controller host.
    let is_local = svc
        .config
        .node
        .as_deref()
        .map(str::trim)
        .filter(|n| !n.is_empty())
        .is_none_or(crate::sys::is_local_node);
    if !is_local {
        return None;
    }
    let parsed_url = reqwest::Url::parse(&svc.config.url).ok();
    let host = parsed_url
        .as_ref()
        .and_then(|u| u.host_str())
        .map(|h| h.trim_matches(|c| c == '[' || c == ']').to_owned());
    let port = parsed_url.as_ref().and_then(|u| u.port());
    Some(tools::OrcaUpgradeHint {
        unit: svc.config.unit.clone(),
        host,
        port,
    })
}

/// Trigger an allowlisted non-interactive companion-tool upgrade (`Admin` scope).
///
/// Runs inside a detached `tokio::spawn` task so a browser close or reverse-proxy read timeout
/// cannot drop `ProcessGroupGuard` and `SIGKILL` the updater mid-install or skip the audit log
/// entry.
async fn run_tool_upgrade(
    app: Arc<App>,
    key: String,
    name: &'static str,
    orca_hint: Option<tools::OrcaUpgradeHint>,
) -> Result<Json, ApiError> {
    let (tx, rx) = tokio::sync::oneshot::channel();
    tokio::spawn(async move {
        let res = tools::upgrade_tool(
            &app.config,
            &app.tool_cache,
            name,
            || app.catalog.active_hf_download(),
            orca_hint,
        )
        .await;
        if let Ok(ref result) = res {
            app.record_audit(
                "maintenance",
                json!({
                    "event": "tool_upgraded",
                    "tool": result.tool,
                    "key": key,
                    "previous_version": result.previous_version,
                    "new_version": result.new_version,
                }),
            )
            .await;
        }
        let _ = tx.send(res);
    });
    let result = rx
        .await
        .map_err(|_| {
            ApiError(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("{name} upgrade task terminated unexpectedly"),
            )
        })?
        .map_err(|(code, msg)| ApiError(code, msg))?;
    Ok(Json(json!(result)))
}

pub(super) async fn upgrade_orca_server(
    State(app): State<Arc<App>>,
    Extension(KeyName(key)): Extension<KeyName>,
) -> Result<Json, ApiError> {
    let hint = resolve_local_orca_upgrade_hint(&app);
    run_tool_upgrade(app, key, "orca-server", hint).await
}

pub(super) async fn upgrade_hf(
    State(app): State<Arc<App>>,
    Extension(KeyName(key)): Extension<KeyName>,
) -> Result<Json, ApiError> {
    run_tool_upgrade(app, key, "hf", None).await
}

pub(super) async fn upgrade_astrolabe(
    State(app): State<Arc<App>>,
    Extension(KeyName(key)): Extension<KeyName>,
) -> Result<Json, ApiError> {
    run_tool_upgrade(app, key, "astrolabe", None).await
}

#[derive(Default, Deserialize)]
#[serde(default)]
pub(super) struct AuditQuery {
    limit: Option<usize>,
    category: Option<String>,
    event: Option<String>,
    /// Pass `count_total=1` (or `true`) to scan all rotated archives for an exact `total`.
    count_total: Option<String>,
}

/// Recent operator actions across rotated archives (`audit.jsonl.N..1`) and active
/// `audit.jsonl`, newest first, with optional `category` and `event` substring filters.
pub(super) async fn get_audit(
    State(app): State<Arc<App>>,
    Query(query): Query<AuditQuery>,
) -> Json {
    let limit = query.limit.unwrap_or(100).clamp(1, 500);
    let include_total = query_flag(query.count_total.as_deref());
    let (entries, total, truncated) = audit::read_entries(
        &app.state_directory,
        app.config.retention.audit_keep_files,
        query.category.as_deref(),
        query.event.as_deref(),
        limit,
        include_total,
    )
    .await;
    Json(json!({
        "entries": entries,
        "total": total,
        "truncated": truncated,
    }))
}

/// Server-sent `entry` events streaming operator actions in real time, with optional
/// `category` and `event` filters.
pub(super) async fn stream_audit(
    State(app): State<Arc<App>>,
    Extension(KeyName(key)): Extension<KeyName>,
    Extension(scope): Extension<KeyScope>,
    Query(query): Query<AuditQuery>,
) -> Result<Sse<impl Stream<Item = Result<Event, Infallible>>>, ApiError> {
    let slot = app.acquire_sse_slot(&key, scope == KeyScope::Admin)?;
    let category = query.category;
    let event = query.event;
    let events = BroadcastStream::new(app.audit.subscribe())
        .filter_map(move |res| {
            let category = category.clone();
            let event = event.clone();
            async move {
                let entry = res.ok()?;
                audit::matches_filters(&entry, category.as_deref(), event.as_deref())
                    .then(|| Ok(Event::default().event("entry").data(entry.to_string())))
            }
        })
        .map(move |ev| {
            let _hold = &slot;
            ev
        });
    Ok(Sse::new(events).keep_alive(KeepAlive::default()))
}

#[derive(Default, Deserialize)]
#[serde(default)]
pub(super) struct DoctorQuery {
    ssh: Option<String>,
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(super) struct FabricProbeRequest {
    /// Read-only Orbit fabric probe mode: `ring` or `chain`, optionally combined with
    /// `proxy` and/or `switch-only` (comma-separated).
    mode: Option<String>,
}

/// Run Chaldea preflight diagnostics over HTTP (passes `ssh=1` to also test peer SSH reachability).
pub(super) async fn get_doctor(
    State(app): State<Arc<App>>,
    Query(query): Query<DoctorQuery>,
) -> Result<Json, ApiError> {
    let check_ssh = query_flag(query.ssh.as_deref());
    let config_dir = config_directory(&app);
    let state_dir = app.state_directory.clone();
    let report = tokio::task::spawn_blocking(move || {
        crate::init::collect_doctor_report(&config_dir, &state_dir, check_ssh, None)
    })
    .await
    .map_err(|e| {
        ApiError(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("doctor task failed: {e}"),
        )
    })?;
    Ok(Json(json!(report)))
}

/// Run the opt-in read-only Orbit fabric probe (`Control` scope, single-flight).
pub(super) async fn probe_fabric(
    State(app): State<Arc<App>>,
    bytes: axum::body::Bytes,
) -> Result<Json, ApiError> {
    let req: FabricProbeRequest = body(&bytes)?;
    let mode = req.mode.unwrap_or_else(|| "ring".to_owned());
    let probe_guard = app.fabric_probe.clone().try_lock_owned().map_err(|_| {
        ApiError(
            StatusCode::CONFLICT,
            "an Orbit fabric probe is already running; retry when it finishes".into(),
        )
    })?;
    let config_dir = config_directory(&app);
    let state_dir = app.state_directory.clone();
    let report = tokio::task::spawn_blocking(move || {
        let _probe = probe_guard;
        crate::init::collect_doctor_report(&config_dir, &state_dir, false, Some(mode.as_str()))
    })
    .await
    .map_err(|e| {
        ApiError(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("fabric probe task failed: {e}"),
        )
    })?;
    Ok(Json(json!(report)))
}

/// Active Uplink configuration with every secret redacted (`notify.token` -> `has_token`,
/// TLS private key omitted, API keys and Orbit controller key never read or returned).
pub(super) async fn get_config(State(app): State<Arc<App>>) -> Json {
    let cfg = &app.config;
    Json(json!({
        "schema_version": cfg.effective_schema_version(),
        "warnings": app.config_warnings,
        "listen": cfg.listen,
        "cluster": cfg.cluster,
        "orbit_backend": cfg.orbit_backend.as_str(),
        "orbit_protocol_version": cfg.orbit_protocol_version,
        "public_host": cfg.public_host,
        "flare": cfg.flare,
        "flare_metrics_url": cfg
            .flare_metrics_url
            .as_deref()
            .map(gateway::redact_url_credentials),
        "pre_start": cfg.pre_start,
        "pre_start_timeout_seconds": cfg.pre_start_timeout_seconds,
        "start_timeout_seconds": cfg.start_timeout_seconds,
        "tls": {
            "enabled": cfg.tls.is_some(),
            "cert": cfg.tls.as_ref().map(|t| &t.cert),
        },
        "ssh": {
            "enabled": cfg.ssh.enabled,
            "user": cfg.ssh.user,
            "interval_seconds": cfg.ssh.interval_seconds,
            "orbit_config": cfg.ssh.orbit_config,
            "nodes": cfg.ssh.nodes,
        },
        "notify": {
            "enabled": cfg.notify.ntfy_url.is_some(),
            "ntfy_url": cfg.notify.ntfy_url.as_deref().map(gateway::redact_secret_url),
            "has_token": cfg.notify.token.is_some() || cfg.notify.token_env.is_some(),
            "token_env": cfg
                .notify
                .token_env
                .as_deref()
                .map(crate::util::sanitize_env_var_display),
            "on_start_failure": cfg.notify.on_start_failure,
            "on_unexpected_exit": cfg.notify.on_unexpected_exit,
            "on_download_complete": cfg.notify.on_download_complete,
            "on_maintenance_ready": cfg.notify.on_maintenance_ready,
            "on_thermal_throttle": cfg.notify.on_thermal_throttle,
            "on_node_unreachable": cfg.notify.on_node_unreachable,
            "node_unreachable_after_seconds": cfg.notify.node_unreachable_after_seconds,
            "on_low_memory": cfg.notify.on_low_memory,
            "low_memory_gib": cfg.notify.low_memory_gib,
            "on_quiet_hours": cfg.notify.on_quiet_hours,
            "on_ups": cfg.notify.on_ups,
        },
        "astrolabe": {
            "program": cfg.astrolabe.program,
            "timeout_seconds": cfg.astrolabe.timeout_seconds,
            "output_dir": cfg.astrolabe.configured_output_dir(),
        },
        "comfy": cfg.comfy.as_ref().map(|c| json!({
            "url": gateway::redact_url_credentials(&c.url),
            "public_url": c.public_url.as_deref().map(gateway::redact_url_credentials),
            "default_group": c.default_group,
            "has_start": !c.start.is_empty(),
            "has_stop": !c.stop.is_empty(),
            "has_log": c.log.is_some(),
            "start_timeout_seconds": c.start_timeout_seconds,
            "stop_timeout_seconds": c.stop_timeout_seconds,
        })),
        "maintenance": {
            "nodes": cfg.maintenance.nodes,
            "timeout_seconds": cfg.maintenance.timeout_seconds,
            "upgrade_cmd": cfg.maintenance.upgrade_cmd,
            "reboot_cmd": cfg.maintenance.reboot_cmd,
            "shutdown_cmd": cfg.maintenance.shutdown_cmd,
        },
        "catalog": {
            "models_dir": cfg.catalog.models_dir,
            "cores_dir": cfg.catalog.effective_cores_dir(),
            "cores_dir_configured": cfg.catalog.cores_dir,
            "flare_core_cache": crate::config::CatalogConfig::flare_core_cache_dir(),
            "hf_program": cfg.catalog.hf_program,
            "cache_ttl_seconds": cfg.catalog.cache_ttl_seconds,
            "timeout_seconds": cfg.catalog.timeout_seconds,
            "recipes": cfg.catalog.recipes.iter().map(|r| json!({
                "name": r.name,
                "repo": r.repo,
                "branch": r.branch,
                "local_path": r.local_path,
            })).collect::<Vec<_>>(),
            "cores": cfg.catalog.cores.iter().map(|c| json!({
                "name": c.name,
                "org": c.org,
                "repo": c.repo,
            })).collect::<Vec<_>>(),
        },
        "topology": {
            "kind": cfg.topology.kind.as_str(),
            "nodes": cfg.topology.nodes,
            "shared_models_mount": cfg.topology.shared_models_mount,
        },
        "retention": {
            "audit_max_bytes": cfg.retention.audit_max_bytes,
            "audit_keep_files": cfg.retention.audit_keep_files,
            "audit_retention_days": cfg.retention.audit_retention_days,
            "benchmark_keep_files": cfg.retention.benchmark_keep_files,
            "benchmark_retention_days": cfg.retention.benchmark_retention_days,
            "log_max_bytes": cfg.retention.log_max_bytes,
            "log_keep_files": cfg.retention.log_keep_files,
        },
        "openai": {
            "enabled": cfg.openai.enabled,
            "listen": cfg.openai.listen,
            "public_url": cfg.openai.public_url,
            "require_auth": cfg.openai.require_auth,
            "api_keys_count": crate::openai::configured_key_count(&cfg.openai),
            "api_key_env": cfg
                .openai
                .api_key_env
                .as_deref()
                .map(crate::util::sanitize_env_var_display),
            "active_model_alias": cfg.openai.effective_active_model_alias(),
            "include_http_services": cfg.openai.include_http_services,
            "max_body_bytes": cfg.openai.max_body_bytes,
            "connect_timeout_seconds": cfg.openai.connect_timeout_seconds,
        },
        "ups": {
            "enabled": cfg.ups.enabled,
            "host": cfg.ups.host,
            "port": cfg.ups.port,
            "ups_name": cfg.ups.ups_name,
            "poll_interval_seconds": cfg.ups.poll_interval_seconds,
            "debounce_seconds": cfg.ups.debounce_seconds,
            "unload_on_battery": cfg.ups.unload_on_battery,
            "shutdown_after_seconds": cfg.ups.shutdown_after_seconds,
            "low_battery_pct": cfg.ups.low_battery_pct,
            "on_restore": cfg.ups.on_restore.as_str(),
            "restore_settle_seconds": cfg.ups.restore_settle_seconds,
        },
        "flare_update": app.flare_update.settings().redacted(),
        "gateway_hooks": cfg
            .gateway_hooks
            .iter()
            .zip(gateway::effective_hook_names(&cfg.gateway_hooks))
            .map(|(h, name)| json!({
                "name": name,
                "enabled": h.enabled,
                "kind": h.kind.as_str(),
                "url": h.url.as_deref().map(gateway::redact_secret_url),
                "method": h.method,
                "payload": h.payload.as_str(),
                "has_token": h.token.is_some()
                    || h.token_env.is_some()
                    || h.headers.keys().any(|k| k.eq_ignore_ascii_case("authorization"))
                    || h.header_envs.keys().any(|k| k.eq_ignore_ascii_case("authorization")),
                "token_env": h
                    .token_env
                    .as_deref()
                    .map(crate::util::sanitize_env_var_display),
                "header_names": h.headers.keys().collect::<Vec<_>>(),
                "header_envs": h
                    .header_envs
                    .iter()
                    .map(|(k, v)| (k.as_str(), crate::util::sanitize_env_var_display(v)))
                    .collect::<std::collections::BTreeMap<_, _>>(),
                "has_command": !h.command.is_empty(),
                "timeout_seconds": h.timeout_seconds,
            }))
            .collect::<Vec<_>>(),
        "services_count": app.services.list_configs().len(),
        "tools_overrides_count": cfg.tools.len(),
    }))
}

fn config_directory(app: &App) -> PathBuf {
    let keys = app.keys.lock().unwrap_or_else(|e| e.into_inner());
    keys.path()
        .parent()
        .map(PathBuf::from)
        .unwrap_or_else(crate::config::default_directory)
}

fn settings_api_error(error: crate::settings::SettingsError) -> ApiError {
    let status = match error.kind {
        crate::settings::SettingsErrorKind::BadRequest => StatusCode::BAD_REQUEST,
        crate::settings::SettingsErrorKind::Internal => StatusCode::INTERNAL_SERVER_ERROR,
    };
    ApiError(status, error.message)
}

/// Editable, validated settings whitelist with effective values from `uplink.toml` (Admin).
pub(super) async fn get_settings(State(app): State<Arc<App>>) -> Result<Json, ApiError> {
    let config_dir = config_directory(&app);
    let result = tokio::task::spawn_blocking(move || crate::settings::read_settings(&config_dir))
        .await
        .map_err(|error| {
            ApiError(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("settings task failed: {error}"),
            )
        })?;
    match result {
        Ok(view) => Ok(Json(view)),
        Err(error) => Err(settings_api_error(error)),
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct SettingsUpdateRequest {
    changes: std::collections::BTreeMap<String, Value>,
}

/// Validate and atomically write whitelisted `uplink.toml` settings (Admin).
pub(super) async fn update_settings(
    State(app): State<Arc<App>>,
    Extension(KeyName(key)): Extension<KeyName>,
    bytes: axum::body::Bytes,
) -> Result<Json, ApiError> {
    let request: SettingsUpdateRequest = required_body(&bytes)?;
    let config_dir = config_directory(&app);
    let write_guard = app.settings_write.clone().lock_owned().await;
    let result = tokio::task::spawn_blocking(move || {
        let _guard = write_guard;
        crate::settings::update_settings(&config_dir, &request.changes)
    })
    .await
    .map_err(|error| {
        ApiError(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("settings task failed: {error}"),
        )
    })?;
    match result {
        Ok(update) => {
            if !update.changed_keys.is_empty() {
                app.record_audit(
                    "settings",
                    json!({
                        "event": "settings_updated",
                        "key": key,
                        "changed_keys": update.changed_keys,
                        "restart_required": true,
                    }),
                )
                .await;
            }
            Ok(Json(json!({
                "changed_keys": update.changed_keys,
                "settings": update.view,
                "restart_required": true,
            })))
        }
        Err(error) => Err(settings_api_error(error)),
    }
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct GatewaySyncRequest {
    /// Optional hook name to target a single hook (fires all enabled hooks when absent).
    hook: Option<String>,
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct IdleUnloadRequest {
    /// Runtime override for `[openai.hotswap].idle_unload_minutes` (`0` disables).
    idle_unload_minutes: Option<u64>,
    /// Remove the runtime override and fall back to the `uplink.toml` value.
    reset: bool,
}

/// Resolve all currently serving endpoints' URLs using `[uplink].public_host` (for controller
/// rank-0) and cached `orbit.toml` peer IPs (for peer rank-0), so external gateways and Aurora
/// receive LAN-reachable URLs rather than raw hostnames or `127.0.0.1`.
pub(crate) async fn resolve_active_endpoints(
    app: &App,
) -> Vec<crate::metrics::ActiveModelEndpoint> {
    let mut active = app.store.active_model_endpoints();
    if active.is_empty() {
        return active;
    }
    let orbit_addrs = app.openai.orbit_addrs_snapshot(app).await;
    // Match the same controller-node rule as `infer_controller_node`: prefer the node matching
    // `local_host` (in live store or `[topology].nodes`), falling back to `topology.nodes.first()`
    // only when `local_host` is not present, so a peer listed first in cable order is never
    // misclassified as the controller.
    let local_host = crate::sys::hostname_short();
    let matches_local = |n: &str| {
        n.eq_ignore_ascii_case(&local_host)
            || n.split('.')
                .next()
                .is_some_and(|s| s.eq_ignore_ascii_case(local_host.split('.').next().unwrap_or("")))
    };
    let live_nodes = app.store.node_names();
    let controller_node: Option<String> = live_nodes
        .iter()
        .find(|n| matches_local(n))
        .or_else(|| app.config.topology.nodes.iter().find(|n| matches_local(n)))
        .or_else(|| app.config.topology.nodes.first())
        .cloned();
    for ep in &mut active {
        if let Some(raw_url) = ep.url.as_deref() {
            ep.url = Some(resolve_group_display_url(
                app,
                raw_url,
                ep.rank0_node.as_deref(),
                controller_node.as_deref(),
                &orbit_addrs,
            ));
        }
    }
    active
}

/// Inspect configured gateway sync hooks, OpenAI router status, and live serving model endpoints.
pub(super) async fn get_gateway(State(app): State<Arc<App>>) -> Json {
    crate::openai::ensure_saved_groups_fresh(&app).await;
    let active = resolve_active_endpoints(&app).await;
    let mut snap = app.gateway.snapshot(&app.config.gateway_hooks, &active);
    snap["openai"] = app.openai.snapshot(&app);
    Json(snap)
}

/// Persist or clear the live `[openai.hotswap].idle_unload_minutes` override.
pub(super) async fn set_idle_unload(
    State(app): State<Arc<App>>,
    Extension(KeyName(key)): Extension<KeyName>,
    bytes: axum::body::Bytes,
) -> Result<Json, ApiError> {
    let req: IdleUnloadRequest = body(&bytes)?;
    let configured = app.config.openai.hotswap.idle_unload_minutes;
    enum IdleOverrideAction {
        Set(u64),
        Clear,
    }
    let action = match (req.idle_unload_minutes, req.reset) {
        (Some(_), true) => {
            return Err(ApiError(
                StatusCode::BAD_REQUEST,
                "specify either idle_unload_minutes or reset, not both".into(),
            ));
        }
        (None, false) => {
            return Err(ApiError(
                StatusCode::BAD_REQUEST,
                "provide idle_unload_minutes or reset=true".into(),
            ));
        }
        (Some(minutes), false) => {
            if minutes > crate::openai::MAX_IDLE_UNLOAD_MINUTES {
                return Err(ApiError(
                    StatusCode::BAD_REQUEST,
                    format!(
                        "idle_unload_minutes must be between 0 and {}",
                        crate::openai::MAX_IDLE_UNLOAD_MINUTES
                    ),
                ));
            }
            IdleOverrideAction::Set(minutes)
        }
        (None, true) => IdleOverrideAction::Clear,
    };
    let app_for_write = app.clone();
    let updated = tokio::task::spawn_blocking(move || match action {
        IdleOverrideAction::Set(minutes) => app_for_write
            .idle_unload
            .set(minutes)
            .map(|_| Some(minutes)),
        IdleOverrideAction::Clear => app_for_write.idle_unload.clear().map(|_| None),
    })
    .await
    .map_err(|error| {
        ApiError(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("idle override task failed: {error}"),
        )
    })?
    .map_err(|error| ApiError(StatusCode::INTERNAL_SERVER_ERROR, error))?;
    let effective = app.idle_unload.effective(configured);
    app.record_audit(
        "gateway",
        json!({
            "event": "openai_idle_unload_updated",
            "key": key,
            "idle_unload_minutes": effective,
            "idle_unload_minutes_config": configured,
            "idle_unload_minutes_override": updated,
        }),
    )
    .await;
    Ok(Json(json!({
        "idle_unload_minutes": effective,
        "idle_unload_minutes_config": configured,
        "idle_unload_minutes_override": updated,
    })))
}

/// Manually trigger all enabled `[[gateway_hook]]` targets (or one named hook via `{"hook": "..."}`).
pub(super) async fn sync_gateway(
    State(app): State<Arc<App>>,
    Extension(KeyName(key)): Extension<KeyName>,
    bytes: axum::body::Bytes,
) -> Result<Json, ApiError> {
    let req: GatewaySyncRequest = body(&bytes)?;
    let filter = req.hook.as_deref().map(str::trim).filter(|s| !s.is_empty());
    if let Some(target) = filter {
        let names = gateway::effective_hook_names(&app.config.gateway_hooks);
        let found = app
            .config
            .gateway_hooks
            .iter()
            .zip(names)
            .find(|(_, name)| name == target);
        match found {
            None => {
                return Err(ApiError(
                    StatusCode::NOT_FOUND,
                    format!("unknown gateway hook '{target}'"),
                ));
            }
            Some((hook, _)) if !hook.enabled => {
                return Err(ApiError(
                    StatusCode::CONFLICT,
                    format!("gateway hook '{target}' is disabled"),
                ));
            }
            Some(_) => {}
        }
    }
    let active = resolve_active_endpoints(&app).await;
    let openai_url = app
        .config
        .openai
        .enabled
        .then_some(app.config.openai.public_url.as_deref())
        .flatten();
    let report = gateway::fire_hooks(
        &app.gateway,
        &app.config.gateway_hooks,
        filter,
        "manual_sync",
        Vec::new(),
        Vec::new(),
        active,
        openai_url,
    )
    .await;
    let ok_count = report.results.iter().filter(|r| r.ok).count();
    let fail_count = report.results.len().saturating_sub(ok_count);
    app.record_audit(
        "gateway",
        json!({
            "event": "manual_sync",
            "key": key,
            "hook": filter,
            "active_models": report.active_models,
            "ok_count": ok_count,
            "fail_count": fail_count,
        }),
    )
    .await;
    Ok(Json(json!(report)))
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct NotifyTestRequest {
    title: Option<String>,
    message: Option<String>,
}

/// Send a test `ntfy` notification using the configured `[notify]` section.
pub(super) async fn test_notify(
    State(app): State<Arc<App>>,
    Extension(KeyName(key)): Extension<KeyName>,
    bytes: axum::body::Bytes,
) -> Result<Json, ApiError> {
    let req: NotifyTestRequest = body(&bytes)?;
    let Some(url) = app
        .config
        .notify
        .ntfy_url
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    else {
        return Err(ApiError(
            StatusCode::NOT_FOUND,
            "notifications are not configured ([notify].ntfy_url is absent)".into(),
        ));
    };
    let title = req
        .title
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("Chaldea: test notification");
    let message = req
        .message
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("Test alert from Chaldea Uplink. Notifications are working.");
    match crate::notify::send(&app.config.notify, title, "default", "bell", message).await {
        Ok(()) => {
            let redacted_url = gateway::redact_secret_url(url);
            app.record_audit(
                "notify",
                json!({
                    "event": "notify_test_sent",
                    "key": key,
                    "ntfy_url": redacted_url,
                    "title": title,
                }),
            )
            .await;
            Ok(Json(json!({
                "ok": true,
                "ntfy_url": redacted_url,
                "title": title,
            })))
        }
        Err(err) => Err(ApiError(
            StatusCode::BAD_GATEWAY,
            format!("ntfy test failed: {err}"),
        )),
    }
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct SettingsNotifyTestRequest {
    source: Option<String>,
    ntfy_url: Option<String>,
    token: Option<String>,
    clear_token: bool,
    title: Option<String>,
    message: Option<String>,
}

fn validate_ntfy_url_input(raw: &str) -> Result<String, ApiError> {
    let trimmed = raw.trim();
    if trimmed.is_empty()
        || trimmed.len() > 512
        || trimmed
            .chars()
            .any(|ch| ch.is_control() || ch.is_whitespace())
    {
        return Err(ApiError(
            StatusCode::BAD_REQUEST,
            "ntfy_url must be an http:// or https:// URL without whitespace".into(),
        ));
    }
    crate::http::ensure_http_url(trimmed, "ntfy_url")
        .map_err(|msg| ApiError(StatusCode::BAD_REQUEST, msg))?;
    let parsed = reqwest::Url::parse(trimmed).map_err(|_| {
        ApiError(
            StatusCode::BAD_REQUEST,
            format!("invalid ntfy_url: {}", gateway::redact_secret_url(trimmed)),
        )
    })?;
    if parsed.host_str().is_none() {
        return Err(ApiError(
            StatusCode::BAD_REQUEST,
            format!("invalid ntfy_url: {}", gateway::redact_secret_url(trimmed)),
        ));
    }
    Ok(trimmed.to_owned())
}

/// Test `[notify]` delivery against `draft`, `saved`, or `runtime` settings (`Admin` scope).
pub(super) async fn test_settings_notify(
    State(app): State<Arc<App>>,
    Extension(KeyName(key)): Extension<KeyName>,
    bytes: axum::body::Bytes,
) -> Result<Json, ApiError> {
    let req: SettingsNotifyTestRequest = body(&bytes)?;
    let source: &'static str = match req.source.as_deref().map(str::trim) {
        Some(raw) if raw.eq_ignore_ascii_case("draft") => "draft",
        Some(raw) if raw.eq_ignore_ascii_case("saved") => "saved",
        Some(raw) if raw.eq_ignore_ascii_case("runtime") => "runtime",
        Some(other) => {
            return Err(ApiError(
                StatusCode::BAD_REQUEST,
                format!("invalid source '{other}' (expected 'draft', 'saved', or 'runtime')"),
            ));
        }
        None => {
            if req.ntfy_url.is_some() || req.token.is_some() || req.clear_token {
                "draft"
            } else {
                "saved"
            }
        }
    };

    let (mut notify_cfg, env_file_map) = if source == "runtime" {
        (app.config.notify.clone(), std::collections::BTreeMap::new())
    } else {
        let config_dir = config_directory(&app);
        tokio::task::spawn_blocking(move || {
            let report = crate::config::Config::load_with_report(&config_dir).map_err(|error| {
                ApiError(
                    StatusCode::BAD_REQUEST,
                    format!("cannot load uplink.toml: {error}"),
                )
            })?;
            let env_entries: std::collections::BTreeMap<String, String> =
                crate::cli::parse_uplink_env_file(&config_dir.join("uplink.env"))
                    .entries
                    .into_iter()
                    .collect();
            Ok::<_, ApiError>((report.config.notify, env_entries))
        })
        .await
        .map_err(|error| {
            ApiError(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("notify settings task failed: {error}"),
            )
        })??
    };

    if source == "draft" {
        if let Some(raw_url) = req.ntfy_url.as_deref() {
            let trimmed = raw_url.trim();
            if trimmed.is_empty() {
                notify_cfg.ntfy_url = None;
            } else {
                notify_cfg.ntfy_url = Some(validate_ntfy_url_input(trimmed)?);
            }
        }
        if req.clear_token {
            notify_cfg.token = None;
        } else if let Some(raw_token) = req.token.as_deref() {
            let trimmed = raw_token.trim();
            if !trimmed.is_empty() {
                if trimmed.len() > 512 || trimmed.chars().any(char::is_control) {
                    return Err(ApiError(
                        StatusCode::BAD_REQUEST,
                        "notify token must be at most 512 characters without control characters"
                            .into(),
                    ));
                }
                notify_cfg.token = Some(trimmed.to_owned());
            }
        }
    }

    let Some(raw_url) = notify_cfg
        .ntfy_url
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    else {
        return Err(ApiError(
            StatusCode::NOT_FOUND,
            "notifications are not configured ([notify].ntfy_url is absent)".into(),
        ));
    };
    let validated_url = validate_ntfy_url_input(raw_url)?;
    notify_cfg.ntfy_url = Some(validated_url.clone());

    let resolved_title = req
        .title
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(crate::notify::DEFAULT_TEST_TITLE);

    let send_res = if source == "runtime" {
        crate::notify::send_test(&notify_cfg, req.title.as_deref(), req.message.as_deref()).await
    } else {
        let env_lookup = |var: &str| crate::cli::lookup_env_file_first(&env_file_map, var);
        crate::notify::send_test_with_env_lookup(
            &notify_cfg,
            req.title.as_deref(),
            req.message.as_deref(),
            env_lookup,
        )
        .await
    };
    match send_res {
        Ok(outcome) => {
            app.record_audit(
                "notify",
                json!({
                    "event": "notify_test_sent",
                    "key": key,
                    "source": source,
                    "ntfy_url": outcome.ntfy_url_redacted,
                    "ok": true,
                    "latency_ms": outcome.latency_ms,
                }),
            )
            .await;
            Ok(Json(json!({
                "ok": true,
                "source": source,
                "ntfy_url": outcome.ntfy_url_redacted,
                "title": resolved_title,
                "latency_ms": outcome.latency_ms,
            })))
        }
        Err(err) => {
            app.record_audit(
                "notify",
                json!({
                    "event": "notify_test_sent",
                    "key": key,
                    "source": source,
                    "ntfy_url": gateway::redact_secret_url(&validated_url),
                    "ok": false,
                }),
            )
            .await;
            Err(ApiError(
                StatusCode::BAD_GATEWAY,
                format!("ntfy test failed: {err}"),
            ))
        }
    }
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct SystemRestartRequest {
    force: bool,
}

fn is_current_process_systemd_unit(
    my_pid: u32,
    main_pid: Option<u32>,
    env_invocation: Option<&str>,
    unit_invocation: Option<&str>,
) -> bool {
    if let Some(pid) = main_pid.filter(|&pid| pid > 0) {
        return pid == my_pid;
    }
    let Some(env_id) = env_invocation.map(str::trim).filter(|s| !s.is_empty()) else {
        return false;
    };
    let Some(unit_id) = unit_invocation.map(str::trim).filter(|s| !s.is_empty()) else {
        return false;
    };
    env_id == unit_id
}

fn systemctl_user_show_property(property: &str) -> Option<String> {
    let output = std::process::Command::new("systemctl")
        .args([
            "--user",
            "show",
            "-p",
            property,
            "--value",
            "chaldea-uplink.service",
        ])
        .stdin(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .output()
        .ok()?;
    if !output.status.success() {
        return None;
    }
    let value = String::from_utf8_lossy(&output.stdout).trim().to_owned();
    (!value.is_empty()).then_some(value)
}

fn detect_systemd_unit_for_current_process() -> bool {
    let my_pid = std::process::id();
    let main_pid = systemctl_user_show_property("MainPID").and_then(|s| s.parse::<u32>().ok());
    if main_pid.is_some_and(|pid| pid > 0) {
        return is_current_process_systemd_unit(my_pid, main_pid, None, None);
    }
    let env_invocation = std::env::var("INVOCATION_ID").ok();
    let unit_invocation = if env_invocation
        .as_deref()
        .is_some_and(|s| !s.trim().is_empty())
    {
        systemctl_user_show_property("InvocationID")
    } else {
        None
    };
    is_current_process_systemd_unit(
        my_pid,
        main_pid,
        env_invocation.as_deref(),
        unit_invocation.as_deref(),
    )
}

async fn detect_restart_mode(app: &App) -> RestartMode {
    #[cfg(test)]
    if let Some(mode) = app.restart_mode_override {
        return mode;
    }
    let is_systemd = tokio::task::spawn_blocking(detect_systemd_unit_for_current_process)
        .await
        .unwrap_or(false);
    if is_systemd {
        return RestartMode::Systemd;
    }
    if app.has_detached_restart() {
        let state_dir = app.state_directory.clone();
        let is_detached = tokio::task::spawn_blocking(move || {
            crate::daemon::running_pid(&state_dir) == Some(std::process::id() as i32)
        })
        .await
        .unwrap_or(false);
        if is_detached {
            return RestartMode::Detached;
        }
    }
    RestartMode::Foreground
}

/// Safely restart the Uplink process to apply saved `uplink.toml` settings (`Admin` scope).
pub(super) async fn restart_uplink(
    State(app): State<Arc<App>>,
    Extension(KeyName(key)): Extension<KeyName>,
    bytes: axum::body::Bytes,
) -> Response {
    let req: SystemRestartRequest = match body(&bytes) {
        Ok(req) => req,
        Err(err) => return err.into_response(),
    };

    if !req.force {
        let lease = app.fleet_lease.current();
        let (active_streams, _, _) = app.openai.counters();
        let active_video_jobs = app.openai.active_video_jobs_total();
        let (_, swap_active) = app.openai.in_flight_activity();
        if lease.is_some() || active_streams > 0 || active_video_jobs > 0 || swap_active {
            let mut reasons = Vec::new();
            if let Some(ref holder) = lease {
                reasons.push(format!(
                    "fleet lease held by {} ({})",
                    holder.owner, holder.reason
                ));
            }
            if active_streams > 0 {
                reasons.push(format!("{active_streams} active OpenAI stream(s)"));
            }
            if active_video_jobs > 0 {
                reasons.push(format!("{active_video_jobs} active video job(s)"));
            }
            if swap_active {
                reasons.push("on-demand hotswap in flight".to_owned());
            }
            return (
                StatusCode::CONFLICT,
                Json(json!({
                    "error": format!(
                        "cannot restart Uplink while work is active: {}; repeat with force to restart anyway",
                        reasons.join("; ")
                    ),
                    "busy": {
                        "lease": lease.map(|l| json!({
                            "owner": l.owner,
                            "reason": l.reason,
                        })),
                        "active_streams": active_streams,
                        "active_video_jobs": active_video_jobs,
                        "hotswap_active": swap_active,
                    },
                })),
            )
                .into_response();
        }
    }

    let mode = detect_restart_mode(&app).await;
    if mode == RestartMode::Foreground {
        return ApiError(
            StatusCode::CONFLICT,
            "Uplink is running in foreground mode; restart it manually (e.g. chaldea restart or Ctrl-C)."
                .into(),
        )
        .into_response();
    }

    #[cfg(test)]
    let test_dispatcher = app.restart_dispatcher.clone();
    #[cfg(not(test))]
    let test_dispatcher: Option<()> = None;

    let detached_tx = if mode == RestartMode::Detached && test_dispatcher.is_none() {
        let tx = app
            .detached_restart_tx
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take();
        let Some(tx) = tx else {
            return ApiError(
                StatusCode::CONFLICT,
                "Uplink restart is already in progress.".into(),
            )
            .into_response();
        };
        Some(tx)
    } else {
        None
    };

    app.record_audit(
        "system",
        json!({
            "event": "system_restart_requested",
            "key": key,
            "mode": mode.as_str(),
            "force": req.force,
        }),
    )
    .await;

    #[cfg(test)]
    if let Some(dispatcher) = test_dispatcher {
        dispatcher(mode);
        return (
            StatusCode::ACCEPTED,
            Json(json!({
                "ok": true,
                "mode": mode.as_str(),
                "previous_instance_id": app.instance_id,
            })),
        )
            .into_response();
    }

    match mode {
        RestartMode::Systemd => {
            tokio::spawn(async move {
                tokio::time::sleep(std::time::Duration::from_millis(250)).await;
                let _ = tokio::process::Command::new("systemctl")
                    .args(["--user", "restart", "--no-block", "chaldea-uplink.service"])
                    .stdin(std::process::Stdio::null())
                    .stdout(std::process::Stdio::null())
                    .stderr(std::process::Stdio::null())
                    .status()
                    .await;
            });
        }
        RestartMode::Detached => {
            if let Some(tx) = detached_tx {
                tokio::spawn(async move {
                    tokio::time::sleep(std::time::Duration::from_millis(250)).await;
                    let _ = tx.send(());
                });
            }
        }
        RestartMode::Foreground => unreachable!("handled above"),
    }

    (
        StatusCode::ACCEPTED,
        Json(json!({
            "ok": true,
            "mode": mode.as_str(),
            "previous_instance_id": app.instance_id,
        })),
    )
        .into_response()
}

/// Inspect the current fleet-wide exclusion lease holder, if any (`read` scope, H-1).
pub(super) async fn get_fleet_lease(State(app): State<Arc<App>>) -> Json {
    Json(json!({
        "lease": app.fleet_lease.current(),
    }))
}

/// Admin escape hatch to forcibly release a wedged fleet-wide exclusion lease (`admin` scope, H-1).
/// Always writes an audit entry naming the operator key and previous holder.
pub(super) async fn break_fleet_lease(
    State(app): State<Arc<App>>,
    Extension(KeyName(key)): Extension<KeyName>,
) -> Json {
    let previous = app.fleet_lease.force_break();
    if let Some(ref prev) = previous {
        tracing::warn!(
            key = %key,
            prev_owner = prev.owner,
            prev_reason = %prev.reason,
            "operator forcibly broke fleet lease"
        );
        app.record_audit(
            "control",
            json!({
                "event": "fleet_lease_broken",
                "key": key,
                "previous_owner": prev.owner,
                "previous_reason": prev.reason,
                "previous_acquired_at": prev.acquired_at,
            }),
        )
        .await;
    }
    Json(json!({
        "broken": previous.is_some(),
        "previous": previous,
    }))
}

#[cfg(test)]
mod tests {
    use super::is_current_process_systemd_unit;

    #[test]
    fn systemd_unit_detection_treats_nonzero_main_pid_as_authoritative_and_requires_exact_invocation_id()
     {
        // Authoritative MainPID match -> true even without InvocationID.
        assert!(is_current_process_systemd_unit(
            1234,
            Some(1234),
            None,
            None
        ));

        // Orca / unrelated systemd terminal case: another unit sets INVOCATION_ID while
        // chaldea-uplink.service has a different MainPID -> MUST return false.
        assert!(!is_current_process_systemd_unit(
            1234,
            Some(9999),
            Some("orca-terminal-invocation-id"),
            Some("chaldea-unit-invocation-id"),
        ));

        // Non-zero MainPID mismatch is authoritative even if InvocationID happened to match.
        assert!(!is_current_process_systemd_unit(
            1234,
            Some(9999),
            Some("same-id"),
            Some("same-id"),
        ));

        // MainPID == 0 or unavailable -> falls back to exact non-empty InvocationID match.
        assert!(is_current_process_systemd_unit(
            1234,
            Some(0),
            Some("inv-abc-123"),
            Some("inv-abc-123"),
        ));
        assert!(is_current_process_systemd_unit(
            1234,
            None,
            Some(" inv-abc-123 "),
            Some("inv-abc-123"),
        ));

        // Mismatched, missing, or empty InvocationID -> false.
        assert!(!is_current_process_systemd_unit(
            1234,
            Some(0),
            Some("orca-inv-1"),
            Some("unit-inv-2"),
        ));
        assert!(!is_current_process_systemd_unit(
            1234,
            None,
            Some("orca-inv-1"),
            None,
        ));
        assert!(!is_current_process_systemd_unit(
            1234,
            None,
            None,
            Some("unit-inv-2"),
        ));
        assert!(!is_current_process_systemd_unit(
            1234,
            Some(0),
            Some(""),
            Some(""),
        ));
        assert!(!is_current_process_systemd_unit(
            1234,
            None,
            Some("   "),
            Some("   "),
        ));
    }
}
