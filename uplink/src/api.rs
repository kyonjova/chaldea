//! The HTTP API.
//!
//! Every route but `GET /api/health` requires `Authorization: Bearer KEY` with a key created by
//! `chaldea key new`. Responses are JSON; an error is `{"error": "..."}` with a 4xx or 5xx
//! status.

use std::convert::Infallible;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::Router;
use axum::extract::{DefaultBodyLimit, Extension, MatchedPath, Path, Query, Request, State};
use axum::http::{Method, StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post};
use futures_util::Stream;
use futures_util::StreamExt;
use serde::Deserialize;
use serde_json::{Value, json};
use tokio_stream::wrappers::BroadcastStream;

use crate::audit::{self, AuditBus};
use crate::bench::{self, Bench, BenchError, BenchmarkRequest};
use crate::catalog::{
    self, CatalogError, CatalogState, CorePushRequest, DeleteModelRequest, DownloadRequest,
};
use crate::comfy;
use crate::config::{Config, ServiceConfig};
use crate::control::{self, Control, LaunchResult, Operation, OrbitRunSpec, Refusal, StopDrain};
use crate::flare::{Cores, Flare, FlareError, Ls, Status};
use crate::gateway::{self, GatewayState};
use crate::keys::{KeyScope, Keys};
use crate::maint::{self, MaintError, Maintenance, RebootRequest, UpdateRequest};
use crate::metrics::{HISTORY_POINTS, Store};
use crate::observability::{LiveSelfMetrics, SelfMetrics};
use crate::openai::OpenAiRouterState;
use crate::services::{self, LogSource, ServiceError, ServiceRegistry};
use crate::tools::{self, ToolCache};

/// How long a listing is reused. Each `flare orbit` query opens a session to every node.
const LS_TTL: Duration = Duration::from_secs(2);
const STATUS_TTL: Duration = Duration::from_secs(10);
const CORES_TTL: Duration = Duration::from_secs(10);
/// Seconds of history `GET /api/metrics` returns when the request names no window.
const DEFAULT_WINDOW: u64 = 600;
/// Minimum interval between `flare --version` re-probes when startup probing returned `None` (Q-3).
const FLARE_VERSION_REPROBE_COOLDOWN: Duration = Duration::from_secs(15);
/// Per-(key, matched_route) dedupe window for `auth_forbidden` audit writes so a `read` key
/// cannot flood `audit.jsonl` (even via distinct HTTP extension methods) and rotate out history.
const AUTH_FORBIDDEN_DEDUPE_WINDOW: Duration = Duration::from_secs(60);
const AUTH_FORBIDDEN_DEDUPE_CAP: usize = 512;

type Cached<T> = tokio::sync::Mutex<Option<(Instant, Arc<T>)>>;
type ForbiddenDedupeKey = (String, String);

pub struct App {
    pub config: Config,
    pub flare: Flare,
    pub store: Arc<Store>,
    pub keys: Mutex<Keys>,
    keys_reload_lock: tokio::sync::Mutex<()>,
    flare_version: tokio::sync::Mutex<(Option<String>, Option<Instant>)>,
    auth_forbidden_dedupe: Mutex<std::collections::HashMap<ForbiddenDedupeKey, (Instant, u64)>>,
    pub control: Control,
    pub bench: Bench,
    pub maint: Maintenance,
    pub tool_cache: ToolCache,
    pub catalog: CatalogState,
    pub services: Arc<ServiceRegistry>,
    pub gateway: GatewayState,
    pub openai: OpenAiRouterState,
    pub audit: AuditBus,
    pub self_metrics: Arc<SelfMetrics>,
    pub config_warnings: Vec<String>,
    /// Where the audit log is written.
    pub state_directory: PathBuf,
    ls: Cached<Ls>,
    status: Cached<Status>,
    cores: Cached<Cores>,
}

impl App {
    pub fn new(
        config: Config,
        flare: Flare,
        store: Arc<Store>,
        keys: Keys,
        flare_version: Option<String>,
        state_directory: PathBuf,
    ) -> Self {
        let services = Arc::new(ServiceRegistry::open(
            config.comfy.as_ref(),
            &config.services,
            state_directory.clone(),
        ));
        Self {
            config,
            flare,
            store,
            keys: Mutex::new(keys),
            keys_reload_lock: tokio::sync::Mutex::new(()),
            flare_version: tokio::sync::Mutex::new((flare_version, None)),
            auth_forbidden_dedupe: Mutex::new(std::collections::HashMap::new()),
            control: Control::open(&state_directory),
            bench: Bench::default(),
            maint: Maintenance::default(),
            tool_cache: ToolCache::default(),
            catalog: CatalogState::default(),
            services,
            gateway: GatewayState::default(),
            openai: OpenAiRouterState::default(),
            audit: AuditBus::default(),
            self_metrics: Arc::new(SelfMetrics::default()),
            config_warnings: Vec::new(),
            state_directory,
            ls: Cached::default(),
            status: Cached::default(),
            cores: Cached::default(),
        }
    }

    pub fn with_self_metrics(mut self, self_metrics: Arc<SelfMetrics>) -> Self {
        self.self_metrics = self_metrics;
        self
    }

    pub fn with_config_warnings(mut self, config_warnings: Vec<String>) -> Self {
        self.config_warnings = config_warnings;
        self
    }

    /// Dedupe `auth_forbidden` audit writes per `(key, matched_route)` within a 60 s window
    /// (intentionally omitting the attacker-controlled HTTP method from the bucket key) so a
    /// leaked `read` key cannot flood `audit.jsonl` with arbitrary extension methods.
    fn should_audit_forbidden(&self, key: &str, path: &str) -> Option<u64> {
        let now = Instant::now();
        let mut map = self
            .auth_forbidden_dedupe
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let bucket_key = (key.to_owned(), path.to_owned());
        if let Some((window_start, suppressed)) = map.get_mut(&bucket_key) {
            if now.duration_since(*window_start) < AUTH_FORBIDDEN_DEDUPE_WINDOW {
                *suppressed = suppressed.saturating_add(1);
                return None;
            }
            let prev = *suppressed;
            *window_start = now;
            *suppressed = 0;
            return Some(prev);
        }
        if map.len() >= AUTH_FORBIDDEN_DEDUPE_CAP {
            map.retain(|_, (ts, _)| now.duration_since(*ts) < AUTH_FORBIDDEN_DEDUPE_WINDOW);
            if map.len() >= AUTH_FORBIDDEN_DEDUPE_CAP
                && let Some(oldest) = map
                    .iter()
                    .min_by_key(|(_, (ts, _))| *ts)
                    .map(|(k, _)| k.clone())
            {
                map.remove(&oldest);
            }
        }
        map.insert(bucket_key, (now, 0));
        Some(0)
    }

    /// Return cached `flare --version`, re-probing with a cooldown when `None` so a transient
    /// startup failure never pins `/api/health` and `/api/ready` to `degraded` forever (Q-3).
    /// Releases the mutex before awaiting the subprocess so concurrent health/ready probes
    /// fail fast instead of queuing behind an in-flight probe (S-1).
    pub async fn resolve_flare_version(&self) -> Option<String> {
        {
            let mut guard = self.flare_version.lock().await;
            if let Some(ref v) = guard.0 {
                return Some(v.clone());
            }
            if let Some(last_probe) = guard.1
                && last_probe.elapsed() < FLARE_VERSION_REPROBE_COOLDOWN
            {
                return None;
            }
            guard.1 = Some(Instant::now());
        }
        let probed = self.flare.version().await;
        if let Some(ref v) = probed {
            self.flare_version.lock().await.0 = Some(v.clone());
        }
        probed
    }

    #[cfg(test)]
    pub async fn reset_flare_version_probe_cooldown(&self) {
        self.flare_version.lock().await.1 = None;
    }

    /// Forget the cached listing, so the next read shows what an operation changed.
    pub async fn invalidate(&self) {
        *self.ls.lock().await = None;
    }

    /// Forget cached core listings after a remove or GC operation.
    pub async fn invalidate_cores(&self) {
        *self.cores.lock().await = None;
    }

    /// Append an entry to `audit.jsonl` (rotating per `[retention]`) and broadcast to live SSE clients.
    pub async fn record_audit(&self, category: &str, entry: Value) {
        self.audit
            .record(
                &self.state_directory,
                &self.config.retention,
                category,
                entry,
            )
            .await;
    }

    pub async fn ls(&self) -> Result<Arc<Ls>, FlareError> {
        let mut cached = self.ls.lock().await;
        if let Some((at, ls)) = cached.as_ref()
            && at.elapsed() < LS_TTL
        {
            return Ok(ls.clone());
        }
        let ls = Arc::new(self.flare.ls().await?);
        *cached = Some((Instant::now(), ls.clone()));
        Ok(ls)
    }

    async fn status(&self) -> Result<Arc<Status>, FlareError> {
        let mut cached = self.status.lock().await;
        if let Some((at, status)) = cached.as_ref()
            && at.elapsed() < STATUS_TTL
        {
            return Ok(status.clone());
        }
        let status = Arc::new(self.flare.status().await?);
        *cached = Some((Instant::now(), status.clone()));
        Ok(status)
    }

    pub async fn cores(&self) -> Result<Arc<Cores>, FlareError> {
        let mut cached = self.cores.lock().await;
        if let Some((at, cores)) = cached.as_ref()
            && at.elapsed() < CORES_TTL
        {
            return Ok(cores.clone());
        }
        let cores = Arc::new(self.flare.cores().await?);
        *cached = Some((Instant::now(), cores.clone()));
        Ok(cores)
    }
}

/// A JSON body ending in a newline, so that a shell prompt after `curl` starts on its own
/// line.
struct Json(Value);

impl IntoResponse for Json {
    fn into_response(self) -> Response {
        let mut body = self.0.to_string();
        body.push('\n');
        ([(header::CONTENT_TYPE, "application/json")], body).into_response()
    }
}

struct ApiError(StatusCode, String);

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        (self.0, Json(json!({"error": self.1}))).into_response()
    }
}

impl From<FlareError> for ApiError {
    fn from(error: FlareError) -> Self {
        Self(StatusCode::BAD_GATEWAY, error.0)
    }
}

/// The name of the key a request presented.
#[derive(Clone)]
struct KeyName(String);

async fn refresh_keys(app: &App) {
    let _guard = app.keys_reload_lock.lock().await;
    let (path, cached_stamp) = {
        let keys = app.keys.lock().unwrap_or_else(|e| e.into_inner());
        (keys.path().to_path_buf(), keys.stamp())
    };
    let stamp = tokio::fs::metadata(&path)
        .await
        .ok()
        .map(|m| crate::keys::stamp_of(&m));
    if stamp == cached_stamp {
        return;
    }
    let text = match tokio::fs::read_to_string(&path).await {
        Ok(text) => Some(text),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
        Err(_) => return,
    };
    let mut keys = app.keys.lock().unwrap_or_else(|e| e.into_inner());
    keys.apply_text(text.as_deref(), stamp);
}

/// Explicit scope classification for every protected Uplink API `(method, path)` pair (CR-11).
/// Returns `None` for any unregistered/unclassified route so tests can verify 1-to-1 parity
/// with `api::router()` while [`required_scope`] fails closed to [`KeyScope::Admin`].
fn required_scope_explicit(method: &Method, path: &str) -> Option<KeyScope> {
    let is_get = *method == Method::GET || *method == Method::HEAD;
    match (is_get, method, path) {
        // Read-only cluster, telemetry, logs, catalog, audit, doctor, and redacted config routes.
        (true, _, "/api/cluster")
        | (true, _, "/api/cluster/placements")
        | (true, _, "/api/cores")
        | (true, _, "/api/cores/local")
        | (true, _, "/api/cores/inspect-trust")
        | (true, _, "/api/gateway")
        | (true, _, "/api/groups")
        | (true, _, "/api/groups/{name}/logs")
        | (true, _, "/api/audit")
        | (true, _, "/api/audit/stream")
        | (true, _, "/api/config")
        | (true, _, "/api/doctor")
        | (true, _, "/api/operation")
        | (true, _, "/api/operation/stream")
        | (true, _, "/api/benchmark")
        | (true, _, "/api/benchmark/stream")
        | (true, _, "/api/tools")
        | (true, _, "/api/maintenance")
        | (true, _, "/api/maintenance/stream")
        | (true, _, "/api/catalog/recipes")
        | (true, _, "/api/catalog/cores")
        | (true, _, "/api/catalog/cores/inspect")
        | (true, _, "/api/catalog/inventory")
        | (true, _, "/api/downloads")
        | (true, _, "/api/downloads/stream")
        | (true, _, "/api/comfy")
        | (true, _, "/api/comfy/logs")
        | (true, _, "/api/services")
        | (true, _, "/api/services/{id}")
        | (true, _, "/api/services/{id}/logs")
        | (true, _, "/api/metrics")
        | (true, _, "/api/metrics/stream")
        | (true, _, "/api/self-metrics")
        // Pure dry-run preview builder (zero side effects).
        | (false, &Method::POST, "/api/groups/build-command") => Some(KeyScope::Read),

        // Day-to-day serving lifecycle control (no destructive disk/OS/config mutations).
        (false, &Method::POST, "/api/cluster/purge")
        | (false, &Method::POST, "/api/notify/test")
        | (false, &Method::POST, "/api/gateway/sync")
        | (false, &Method::POST, "/api/groups/{name}/start")
        | (false, &Method::POST, "/api/groups/{name}/stop")
        | (false, &Method::POST, "/api/groups/{name}/ping")
        | (false, &Method::POST, "/api/switch")
        | (false, &Method::POST, "/api/operation/cancel")
        | (false, &Method::POST, "/api/benchmark")
        | (false, &Method::POST, "/api/benchmark/cancel")
        | (false, &Method::POST, "/api/comfy/start")
        | (false, &Method::POST, "/api/comfy/stop")
        | (false, &Method::POST, "/api/services/{id}/start")
        | (false, &Method::POST, "/api/services/{id}/stop")
        | (false, &Method::POST, "/api/full/start")
        | (false, &Method::POST, "/api/full/stop")
        | (false, &Method::POST, "/api/full/restart") => Some(KeyScope::Control),

        // Destructive, host-modifying, or persistent-definition mutations.
        (false, &Method::POST, "/api/cores/push")
        | (false, &Method::POST, "/api/cores/relocate")
        | (false, &Method::POST, "/api/cores/remove")
        | (false, &Method::POST, "/api/cores/gc")
        | (false, &Method::POST, "/api/groups/launch")
        | (false, &Method::DELETE, "/api/groups/{name}")
        | (false, &Method::POST, "/api/maintenance/update")
        | (false, &Method::POST, "/api/maintenance/reboot")
        | (false, &Method::POST, "/api/maintenance/dismiss")
        | (false, &Method::POST, "/api/maintenance/cancel")
        | (false, &Method::POST, "/api/downloads")
        | (false, &Method::POST, "/api/downloads/cancel")
        | (false, &Method::POST, "/api/models/delete")
        | (false, &Method::POST, "/api/services")
        | (false, &Method::DELETE, "/api/services/{id}") => Some(KeyScope::Admin),

        _ => None,
    }
}

/// Required privilege tier for every protected Uplink API route (CR-11).
///
/// Fails closed: any unrecognized method/path defaults to [`KeyScope::Admin`].
fn required_scope(method: &Method, path: &str) -> KeyScope {
    required_scope_explicit(method, path).unwrap_or(KeyScope::Admin)
}

/// Response-only extension attached by `authorize` so the outer HTTP observability middleware
/// can log the authenticated key name without exposing it in response headers.
#[derive(Clone)]
struct LogKeyName(String);

async fn authorize(State(app): State<Arc<App>>, mut request: Request, next: Next) -> Response {
    let presented = request
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| {
            let (scheme, token) = value.trim().split_once(|c: char| c.is_ascii_whitespace())?;
            scheme
                .eq_ignore_ascii_case("bearer")
                .then_some(token.trim())
                .filter(|t| !t.is_empty())
        });
    let verified = if let Some(key) = presented {
        refresh_keys(&app).await;
        let keys = app.keys.lock().unwrap_or_else(|e| e.into_inner());
        keys.verify_entry(key)
    } else {
        None
    };
    let Some(verified) = verified else {
        app.self_metrics.record_auth_unauthorized();
        let mut response = ApiError(
            StatusCode::UNAUTHORIZED,
            "missing or invalid API key".into(),
        )
        .into_response();
        response.headers_mut().insert(
            header::WWW_AUTHENTICATE,
            header::HeaderValue::from_static("Bearer"),
        );
        return response;
    };

    let matched_path = request
        .extensions()
        .get::<MatchedPath>()
        .map(MatchedPath::as_str);
    let required = matched_path
        .map(|p| required_scope(request.method(), p))
        .unwrap_or(KeyScope::Admin);
    if !verified.scope.satisfies(required) {
        app.self_metrics.record_auth_forbidden();
        let method = request.method().as_str().to_owned();
        let path = matched_path
            .unwrap_or_else(|| request.uri().path())
            .to_owned();
        if let Some(suppressed) = app.should_audit_forbidden(&verified.name, &path) {
            let mut ev = json!({
                "event": "auth_forbidden",
                "key": verified.name,
                "key_scope": verified.scope.as_str(),
                "required_scope": required.as_str(),
                "method": method,
                "path": path,
            });
            if suppressed > 0
                && let Some(obj) = ev.as_object_mut()
            {
                obj.insert("suppressed".to_owned(), json!(suppressed));
            }
            app.record_audit("auth", ev).await;
        }
        let mut response = ApiError(
            StatusCode::FORBIDDEN,
            format!(
                "key '{}' (scope: {}) lacks required scope '{}'",
                verified.name,
                verified.scope.as_str(),
                required.as_str()
            ),
        )
        .into_response();
        response.extensions_mut().insert(LogKeyName(verified.name));
        return response;
    }

    let key_name = verified.name.clone();
    request.extensions_mut().insert(KeyName(verified.name));
    let mut response = next.run(request).await;
    response.extensions_mut().insert(LogKeyName(key_name));
    response
}

async fn observe_http(State(app): State<Arc<App>>, request: Request, next: Next) -> Response {
    let started = Instant::now();
    let method = request.method().clone();
    let matched_route = request
        .extensions()
        .get::<MatchedPath>()
        .map(|p| p.as_str().to_owned());

    let response = next.run(request).await;
    let status = response.status().as_u16();
    let latency_ms = started.elapsed().as_millis() as u64;
    let key = response
        .extensions()
        .get::<LogKeyName>()
        .map(|k| k.0.as_str())
        .unwrap_or("-");
    let route_label = matched_route.as_deref().unwrap_or("<unmatched>");

    app.self_metrics
        .record_http_request(&method, matched_route.as_deref(), status, latency_ms);

    if status >= 500 {
        tracing::error!(
            method = %method,
            route = route_label,
            status,
            latency_ms,
            key,
            "http request"
        );
    } else if status == 401 || status == 403 {
        tracing::warn!(
            method = %method,
            route = route_label,
            status,
            latency_ms,
            key,
            "http request"
        );
    } else if matches!(route_label, "/api/health" | "/api/ready") && status < 400 {
        tracing::debug!(
            method = %method,
            route = route_label,
            status,
            latency_ms,
            "http request"
        );
    } else {
        tracing::info!(
            method = %method,
            route = route_label,
            status,
            latency_ms,
            key,
            "http request"
        );
    }
    response
}

async fn not_found(State(app): State<Arc<App>>, method: Method) -> Response {
    app.self_metrics
        .record_http_request(&method, None, StatusCode::NOT_FOUND.as_u16(), 0);
    // Log unmatched 404s at debug level so unauthenticated path scans cannot flood default INFO
    // logs; the bounded `route="<unmatched>"` counter still tracks volume for alerting.
    tracing::debug!(
        method = %method,
        route = "<unmatched>",
        status = 404u16,
        "http request"
    );
    ApiError(StatusCode::NOT_FOUND, "no such route".into()).into_response()
}

/// `url` with its host replaced: `http://spark-0:7777/v1` and `192.0.2.11` give
/// `http://192.0.2.11:7777/v1`. IPv6 hosts are bracketed automatically.
fn with_host(url: &str, host: &str) -> String {
    let Some((scheme, rest)) = url.split_once("://") else {
        return url.to_owned();
    };
    let (authority, suffix) = match rest.find(['/', '?', '#']) {
        Some(idx) => (&rest[..idx], &rest[idx..]),
        None => (rest, ""),
    };
    let port = if let Some(after_bracket) = authority.strip_prefix('[') {
        after_bracket
            .split_once("]:")
            .map(|(_, p)| p)
            .filter(|p| !p.is_empty() && p.bytes().all(|b| b.is_ascii_digit()))
    } else {
        authority
            .rsplit_once(':')
            .map(|(_, p)| p)
            .filter(|p| !p.is_empty() && p.bytes().all(|b| b.is_ascii_digit()))
    };
    let formatted_host = if host.contains(':') && !host.starts_with('[') {
        format!("[{host}]")
    } else {
        host.to_owned()
    };
    match port {
        Some(port) => format!("{scheme}://{formatted_host}:{port}{suffix}"),
        None => format!("{scheme}://{formatted_host}{suffix}"),
    }
}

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
    let body = json!({
        "status": if healthy { "ok" } else { "degraded" },
        "healthy": healthy,
        "degraded_reasons": degraded_reasons,
        "version": env!("CARGO_PKG_VERSION"),
        "tls": app.config.tls.is_some(),
        "flare": {
            "program": app.flare.program,
            "version": flare_version,
            "orbit_backend": app.config.orbit_backend.as_str(),
            "orbit_wire_available": wire_available,
        },
        "metrics_stream": app.store.stream(),
    });
    (healthy, body)
}

/// Liveness + honest subsystem health summary (`200 OK` with `"status": "ok" | "degraded"`).
async fn health(State(app): State<Arc<App>>) -> Json {
    let (_, body) = build_health_document(&app).await;
    Json(body)
}

/// Readiness probe: returns `200 OK` when metrics stream and Flare/Orbit backend are healthy,
/// or `503 Service Unavailable` when degraded (CR-1).
async fn ready(State(app): State<Arc<App>>) -> Response {
    let (healthy, body) = build_health_document(&app).await;
    let code = if healthy {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    (code, Json(body)).into_response()
}

#[derive(Deserialize)]
struct SelfMetricsQuery {
    format: Option<String>,
}

/// Auth-gated (`read` scope) self-metrics endpoint exposing Uplink's own operational counters
/// and gauges in Prometheus 0.0.4 text format (default) or JSON (`?format=json` /
/// `Accept: application/json`) (CR-12).
async fn get_self_metrics(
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
    sse_subscribers.insert("downloads", app.catalog.subscriber_count());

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

/// Nodes with their memory, GPUs and the groups holding them, from the metrics stream; the
/// free space of each node's core cache from `flare orbit status`.
async fn cluster(State(app): State<Arc<App>>) -> Json {
    let live = app.store.live();
    let (status, warning) = match app.status().await {
        Ok(status) => (Some(status), None),
        Err(error) => (None, Some(error.0)),
    };
    let nodes: Vec<Value> = live["nodes"]
        .as_object()
        .into_iter()
        .flatten()
        .map(|(name, node)| {
            let mut node = node.clone();
            node["name"] = name.clone().into();
            node["disk_free"] = status
                .as_ref()
                .and_then(|status| status.nodes.iter().find(|node| &node.name == name))
                .and_then(|node| node.free_bytes)
                .into();
            node
        })
        .collect();
    let mut out = json!({
        "cluster": live["cluster"],
        "at": live["at"],
        "nodes": nodes,
        "warning": warning,
        "metrics_stream": app.store.stream(),
    });
    if let Some(comfy) = app.store.comfy() {
        out["comfy"] = json!(comfy);
    }
    let services_list = app.services.all_statuses();
    if !services_list.is_empty() {
        out["services"] = json!(services_list);
    }
    Json(out)
}

/// Resolve a saved/running group's externally reachable serving URL.
///
/// Only substitutes `[uplink].public_host` when the group's rank-0 node IS the local controller;
/// when rank-0 is a peer node (e.g. a TP2 group on `spark-2,spark-3`), preserves that peer's
/// address from `orbit.toml` (falling back to the peer hostname) so clients do not get pointed at
/// the wrong host.
fn resolve_group_display_url(
    app: &App,
    raw_url: &str,
    rank0_node: Option<&str>,
    controller_node: Option<&str>,
    orbit_addrs: &std::collections::HashMap<String, String>,
) -> String {
    let local_host = crate::sys::hostname_short();
    let url_host = crate::prom::parse_http_url(raw_url).map(|(h, _)| h);
    let rank0 = rank0_node.or(url_host.as_deref());
    let matches_name = |a: &str, b: &str| {
        a.eq_ignore_ascii_case(b)
            || a.split('.')
                .next()
                .zip(b.split('.').next())
                .is_some_and(|(x, y)| !x.is_empty() && x.eq_ignore_ascii_case(y))
    };
    let is_controller = rank0.is_none_or(|n| {
        n == "127.0.0.1"
            || n == "localhost"
            || matches_name(n, &local_host)
            || controller_node.is_some_and(|c| matches_name(n, c))
    });
    if is_controller {
        if let Some(pub_host) = &app.config.public_host {
            return with_host(raw_url, pub_host);
        }
        return raw_url.to_owned();
    }
    if let Some(peer) = rank0
        && let Some(ip) = orbit_addrs.get(peer)
    {
        return with_host(raw_url, ip);
    }
    raw_url.to_owned()
}

fn infer_controller_node<'a>(app: &'a App, ls: &'a crate::flare::Ls) -> Option<&'a str> {
    let local_host = crate::sys::hostname_short();
    if let Some(n) = ls.nodes.iter().find(|n| {
        n.name.eq_ignore_ascii_case(&local_host)
            || n.name
                .split('.')
                .next()
                .is_some_and(|s| s.eq_ignore_ascii_case(local_host.split('.').next().unwrap_or("")))
    }) {
        return Some(n.name.as_str());
    }
    if let Some(first) = app.config.topology.nodes.first() {
        return Some(first.as_str());
    }
    ls.nodes.first().map(|n| n.name.as_str())
}

/// Reconstruct saved `flare orbit run ...` commands per group name by reading `orbit.toml`
/// read-only (for operator inspection in `chaldea top [i]` and Aurora).
fn load_saved_group_commands(
    orbit_config: Option<&std::path::Path>,
) -> std::collections::BTreeMap<String, String> {
    let mut out = std::collections::BTreeMap::new();
    let path = match orbit_config {
        Some(p) => p.to_path_buf(),
        None => {
            let Some(home) = std::env::var_os("HOME") else {
                return out;
            };
            std::path::PathBuf::from(home).join(".config/flare/orbit.toml")
        }
    };
    let Ok(raw) = std::fs::read_to_string(&path) else {
        return out;
    };
    let Ok(doc) = raw.parse::<toml::Table>() else {
        return out;
    };
    let Some(groups) = doc.get("group").and_then(toml::Value::as_array) else {
        return out;
    };
    for g in groups {
        let Some(tbl) = g.as_table() else { continue };
        let Some(name) = tbl.get("name").and_then(toml::Value::as_str) else {
            continue;
        };
        let core = tbl
            .get("core")
            .or_else(|| tbl.get("package"))
            .and_then(toml::Value::as_str)
            .unwrap_or("");
        let mut parts: Vec<String> = vec!["flare".into(), "orbit".into(), "run".into()];
        if !core.is_empty() {
            parts.push(core.to_owned());
        }
        if let Some(nodes) = tbl.get("nodes").and_then(toml::Value::as_array) {
            let ns: Vec<&str> = nodes.iter().filter_map(toml::Value::as_str).collect();
            if !ns.is_empty() {
                parts.push("--nodes".into());
                parts.push(ns.join(","));
            }
        }
        parts.push("--name".into());
        parts.push(name.to_owned());
        parts.push("--persistent".into());
        for key in ["serving", "rank_zero"] {
            if let Some(arr) = tbl.get(key).and_then(toml::Value::as_array) {
                for item in arr.iter().filter_map(toml::Value::as_str) {
                    parts.push(item.to_owned());
                }
            }
        }
        if let Some(pks) = tbl.get("publisher_keys").and_then(toml::Value::as_array) {
            for pk in pks.iter().filter_map(toml::Value::as_str) {
                parts.push("--publisher-keys".into());
                parts.push(pk.to_owned());
            }
        }
        out.insert(name.to_owned(), parts.join(" "));
    }
    out
}

/// Saved groups with their state, and the retained runs that are no longer running.
async fn groups(State(app): State<Arc<App>>) -> Result<Json, ApiError> {
    let ls = app.ls().await?;
    let orbit_addrs = crate::ssh::load_orbit_addresses(app.config.orbit_config.as_deref());
    let saved_cmds = load_saved_group_commands(app.config.orbit_config.as_deref());
    let controller_node = infer_controller_node(&app, &ls);
    let live = app.store.live();
    let url = |raw: &Option<String>, rank0: Option<&str>| {
        raw.as_deref()
            .map(|u| resolve_group_display_url(&app, u, rank0, controller_node, &orbit_addrs))
    };
    // The running launch of a group name: its identifier and its ranks' nodes.
    let launch = |name: &str| {
        let mut ranks: Vec<(u32, &str, &str, u64)> = ls
            .nodes
            .iter()
            .flat_map(|node| {
                node.groups
                    .iter()
                    .filter(|run| run.running && run.name == name)
                    .map(|run| {
                        (
                            run.rank,
                            node.name.as_str(),
                            run.id.as_str(),
                            run.uptime_seconds,
                        )
                    })
            })
            .collect();
        ranks.sort();
        ranks.first().map(|&(_, _, id, uptime)| {
            json!({
                "id": id,
                "uptime_seconds": uptime,
                "serving": app.store.serving(name, id),
                // Requests in progress and queued: what a stop would interrupt.
                "active": app.store.activity(name).map(|(active, _)| active),
                "pending": app.store.activity(name).map(|(_, pending)| pending),
                "ranks": ranks
                    .iter()
                    .filter(|rank| rank.2 == id)
                    .map(|(rank, node, _, _)| json!({"node": node, "rank": rank}))
                    .collect::<Vec<_>>(),
            })
        })
    };
    let mut groups: Vec<Value> = ls
        .saved
        .iter()
        .map(|saved| {
            let l = launch(&saved.name);
            let rank0 = l
                .as_ref()
                .and_then(|v| v["ranks"].as_array())
                .and_then(|arr| arr.first())
                .and_then(|r| r["node"].as_str())
                .or_else(|| saved.nodes.first().map(String::as_str));
            let model = saved.model.clone().or_else(|| {
                live["groups"][&saved.name]["model"]
                    .as_str()
                    .map(str::to_owned)
            });
            json!({
                "name": saved.name,
                "saved": true,
                "state": saved.state,
                "model": model,
                "url": url(&saved.url, rank0),
                "core": saved.core,
                "nodes": saved.nodes,
                "command": saved_cmds.get(&saved.name),
                "launch": l,
            })
        })
        .collect();
    // Groups started without a saved definition can be seen and stopped, not started.
    let mut unsaved: Vec<&str> = ls
        .nodes
        .iter()
        .flat_map(|node| &node.groups)
        .filter(|run| run.running && !ls.saved.iter().any(|saved| saved.name == run.name))
        .map(|run| run.name.as_str())
        .collect();
    unsaved.sort_unstable();
    unsaved.dedup();
    for name in unsaved {
        groups.push(json!({
            "name": name, "saved": false, "state": "running", "model": null, "url": null,
            "core": null, "nodes": [], "launch": launch(name),
        }));
    }
    let retained: Vec<Value> = ls
        .nodes
        .iter()
        .flat_map(|node| {
            node.groups.iter().filter(|run| !run.running).map(|run| {
                json!({
                    "id": run.id, "name": run.name, "node": node.name, "rank": run.rank,
                    "exit": run.exit, "model": run.model,
                })
            })
        })
        .collect();
    let unreachable: Vec<Value> = ls
        .nodes
        .iter()
        .filter(|node| !node.reachable)
        .map(|node| json!({"node": node.name, "error": node.error}))
        .collect();
    Ok(Json(json!({
        "cluster": ls.cluster,
        "groups": groups,
        "retained": retained,
        "unreachable": unreachable,
        "operation": app.control.snapshot(),
        "last_crash": app.store.last_crash(),
    })))
}

/// The operation in progress, or the last one; null before the first.
async fn operation(State(app): State<Arc<App>>) -> Json {
    Json(json!({"operation": app.control.snapshot()}))
}

/// Server-sent `state` and `line` events for active/recent control operations.
async fn stream_operation(
    State(app): State<Arc<App>>,
) -> Sse<impl Stream<Item = Result<Event, Infallible>>> {
    let rx = app.control.subscribe();
    let initial = app
        .control
        .snapshot()
        .map(|op| ("state", json!(op).to_string()));
    let later = BroadcastStream::new(rx)
        .filter_map(|res| async move { res.ok() })
        .map(|ev| {
            let (name, val) = control::operation_event_to_json(&ev);
            (name, val.to_string())
        });
    let events = futures_util::stream::iter(initial)
        .chain(later)
        .map(|(name, data)| Ok(Event::default().event(name).data(data)));
    Sse::new(events).keep_alive(KeepAlive::default())
}

/// Request cancellation of the operation currently in progress.
async fn cancel_operation(
    State(app): State<Arc<App>>,
    Extension(KeyName(key)): Extension<KeyName>,
) -> Response {
    match app.control.cancel(&key) {
        Ok(operation) => {
            (StatusCode::ACCEPTED, Json(json!({"operation": operation}))).into_response()
        }
        Err(error) => ApiError(StatusCode::CONFLICT, error).into_response(),
    }
}

/// Cached model cores and disk usage per node, from `flare orbit cores --json`.
async fn cores(State(app): State<Arc<App>>) -> Result<Json, ApiError> {
    let cores = app.cores().await?;
    let nodes: Vec<Value> = cores
        .nodes
        .iter()
        .map(|node| {
            let cache_bytes: u64 = node.cores.iter().map(|c| c.bytes).sum();
            json!({
                "name": node.name,
                "reachable": node.reachable,
                "error": node.error,
                "disk_free": node.free_bytes,
                "cache_bytes": cache_bytes,
                "cores": node.cores,
            })
        })
        .collect();
    Ok(Json(json!({
        "cluster": cores.cluster,
        "nodes": nodes,
    })))
}

async fn get_benchmark(State(app): State<Arc<App>>) -> Json {
    let astrolabe_version = bench::version(&app.config.astrolabe.program).await;
    let (current, history) = app.bench.snapshot();
    Json(json!({
        "available": astrolabe_version.is_some(),
        "version": astrolabe_version,
        "program": app.config.astrolabe.program,
        "catalog": bench::catalog_metadata(),
        "current": current,
        "history": history,
    }))
}

async fn start_benchmark(
    State(app): State<Arc<App>>,
    Extension(KeyName(key)): Extension<KeyName>,
    bytes: axum::body::Bytes,
) -> Response {
    let req = match body::<BenchmarkRequest>(&bytes) {
        Ok(r) => r,
        Err(err) => return err.into_response(),
    };
    match bench::start(&app, req, &key).await {
        Ok(run) => (StatusCode::ACCEPTED, Json(json!({"benchmark": run}))).into_response(),
        Err(BenchError::BadRequest(e)) => ApiError(StatusCode::BAD_REQUEST, e).into_response(),
        Err(BenchError::Conflict(e)) => ApiError(StatusCode::CONFLICT, e).into_response(),
        Err(BenchError::Unavailable(e)) => {
            ApiError(StatusCode::SERVICE_UNAVAILABLE, e).into_response()
        }
    }
}

async fn cancel_benchmark(
    State(app): State<Arc<App>>,
    Extension(KeyName(key)): Extension<KeyName>,
) -> Response {
    match app.bench.cancel(&key) {
        Ok(run) => (StatusCode::ACCEPTED, Json(json!({"benchmark": run}))).into_response(),
        Err(err) => ApiError(StatusCode::CONFLICT, err).into_response(),
    }
}

/// Server-sent `state` and `line` events for active/recent `astrolabe` benchmarks.
async fn stream_benchmark(
    State(app): State<Arc<App>>,
) -> Sse<impl Stream<Item = Result<Event, Infallible>>> {
    let rx = app.bench.subscribe();
    let (current, _) = app.bench.snapshot();
    let initial = current.map(|run| ("state", json!(run).to_string()));
    let later = BroadcastStream::new(rx)
        .filter_map(|res| async move { res.ok() })
        .map(|ev| {
            let (name, val) = bench::benchmark_event_to_json(&ev);
            (name, val.to_string())
        });
    let events = futures_util::stream::iter(initial)
        .chain(later)
        .map(|(name, data)| Ok(Event::default().event(name).data(data)));
    Sse::new(events).keep_alive(KeepAlive::default())
}

impl From<Refusal> for Response {
    fn from(refusal: Refusal) -> Self {
        let (status, body) = match refusal {
            Refusal::Unknown(name) => (
                StatusCode::NOT_FOUND,
                json!({"error": format!("no saved group named {name}")}),
            ),
            Refusal::State(error) => (StatusCode::CONFLICT, json!({"error": error})),
            Refusal::Held { group, holders } => (
                StatusCode::CONFLICT,
                json!({
                    "error": format!(
                        "{} holds the nodes of {group}; stop it first or switch",
                        holders.join(", ")
                    ),
                    "holders": holders,
                }),
            ),
            Refusal::Active {
                group,
                active,
                pending,
            } => (
                StatusCode::CONFLICT,
                json!({
                    "error": format!(
                        "{group} is working on {active} requests with {pending} queued; \
                         repeat with force to stop it anyway"
                    ),
                    "busy": {"group": group, "active": active, "pending": pending},
                }),
            ),
            Refusal::ComfyBusy { running, pending } => (
                StatusCode::CONFLICT,
                json!({
                    "error": format!(
                        "ComfyUI is running {running} job(s) with {pending} queued; \
                         repeat with force to stop it anyway"
                    ),
                    "busy": {"service": "comfy", "running": running, "pending": pending},
                }),
            ),
            Refusal::ServiceBusy {
                service,
                running,
                pending,
            } => (
                StatusCode::CONFLICT,
                json!({
                    "error": format!(
                        "service '{service}' is running {running} job(s) with {pending} queued; \
                         repeat with force to stop it anyway"
                    ),
                    "busy": {"service": service, "running": running, "pending": pending},
                }),
            ),
            Refusal::NotConfigured(error) => (StatusCode::NOT_FOUND, json!({"error": error})),
            Refusal::BadRequest(error) => (StatusCode::BAD_REQUEST, json!({"error": error})),
            Refusal::Busy(running) => (
                StatusCode::CONFLICT,
                json!({"error": "another operation is running", "operation": running}),
            ),
        };
        (status, Json(body)).into_response()
    }
}

fn accepted(result: Result<Operation, Refusal>) -> Response {
    match result {
        Ok(operation) => {
            let mut body = json!({"operation": operation});
            if let Some(w) = &operation.warning {
                body["warning"] = json!(w);
            }
            (StatusCode::ACCEPTED, Json(body)).into_response()
        }
        Err(refusal) => refusal.into(),
    }
}

/// Body of the requests that stop a group. All fields are optional, and so is the body.
#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct StopOptions {
    /// Stop a group even while it works on requests.
    force: bool,
    /// Wait for active/queued requests to finish before stopping (phase `"draining"`).
    drain: bool,
    /// Maximum seconds to wait while draining [default: `120`, clamped to `5..=1800`].
    drain_timeout_seconds: Option<u64>,
}

impl StopOptions {
    fn to_drain(&self) -> StopDrain {
        StopDrain {
            force: self.force,
            drain: self.drain,
            drain_timeout_seconds: self.drain_timeout_seconds,
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SwitchRequest {
    /// The saved group to start.
    to: String,
    #[serde(default)]
    force: bool,
    #[serde(default)]
    drain: bool,
    #[serde(default)]
    drain_timeout_seconds: Option<u64>,
}

/// An absent body is the defaults; a present one must be the expected JSON object.
fn body<T: Default + serde::de::DeserializeOwned>(bytes: &[u8]) -> Result<T, ApiError> {
    if bytes.iter().all(u8::is_ascii_whitespace) {
        return Ok(T::default());
    }
    serde_json::from_slice(bytes).map_err(|error| {
        ApiError(
            StatusCode::BAD_REQUEST,
            format!("invalid request body: {error}"),
        )
    })
}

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

async fn get_comfy(State(app): State<Arc<App>>) -> Result<Json, ApiError> {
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

async fn start_comfy(
    State(app): State<Arc<App>>,
    Extension(KeyName(key)): Extension<KeyName>,
) -> Response {
    accepted(control::comfy_start(&app, &key).await)
}

async fn stop_comfy(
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
fn spawn_child_logs_sse(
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
async fn comfy_logs(
    State(app): State<Arc<App>>,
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
    let (sender, receiver) = tokio::sync::mpsc::channel::<Event>(64);
    spawn_file_tail_sse(log_path, sender);
    let events = tokio_stream::wrappers::ReceiverStream::new(receiver).map(Ok);
    Ok(Sse::new(events).keep_alive(KeepAlive::default()))
}

async fn full_start(
    State(app): State<Arc<App>>,
    Extension(KeyName(key)): Extension<KeyName>,
    bytes: axum::body::Bytes,
) -> Response {
    match body::<FullStartRequest>(&bytes) {
        Ok(req) => accepted(control::full_start(&app, req.group, &key).await),
        Err(error) => error.into_response(),
    }
}

async fn full_stop(
    State(app): State<Arc<App>>,
    Extension(KeyName(key)): Extension<KeyName>,
    bytes: axum::body::Bytes,
) -> Response {
    match body::<StopOptions>(&bytes) {
        Ok(options) => accepted(control::full_stop(&app, &key, options.to_drain()).await),
        Err(error) => error.into_response(),
    }
}

async fn full_restart(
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

async fn purge_cluster(
    State(app): State<Arc<App>>,
    Extension(KeyName(key)): Extension<KeyName>,
) -> Response {
    accepted(control::purge_cluster(&app, &key).await)
}

async fn start_group(
    State(app): State<Arc<App>>,
    Extension(KeyName(key)): Extension<KeyName>,
    Path(name): Path<String>,
) -> Response {
    accepted(control::start(&app, &name, &key).await)
}

async fn stop_group(
    State(app): State<Arc<App>>,
    Extension(KeyName(key)): Extension<KeyName>,
    Path(name): Path<String>,
    bytes: axum::body::Bytes,
) -> Response {
    match body::<StopOptions>(&bytes) {
        Ok(options) => accepted(control::stop(&app, &name, &key, options.to_drain()).await),
        Err(error) => error.into_response(),
    }
}

async fn switch_group(
    State(app): State<Arc<App>>,
    Extension(KeyName(key)): Extension<KeyName>,
    bytes: axum::body::Bytes,
) -> Response {
    match serde_json::from_slice::<SwitchRequest>(&bytes) {
        Ok(request) => accepted(
            control::switch(
                &app,
                &request.to,
                &key,
                StopDrain {
                    force: request.force,
                    drain: request.drain,
                    drain_timeout_seconds: request.drain_timeout_seconds,
                },
            )
            .await,
        ),
        Err(error) => ApiError(
            StatusCode::BAD_REQUEST,
            format!("expected {{\"to\": \"GROUP\"}}: {error}"),
        )
        .into_response(),
    }
}

#[derive(Deserialize)]
struct LogsQuery {
    /// A launch identifier of the group; the running launch when absent.
    launch: Option<String>,
}

/// Server-sent events with the output of one launch: a `line` event per line of
/// `flare orbit attach LAUNCH`, retained output first, then `end` when the stream closes.
async fn logs(
    State(app): State<Arc<App>>,
    Path(name): Path<String>,
    Query(query): Query<LogsQuery>,
) -> Result<Sse<impl Stream<Item = Result<Event, Infallible>>>, ApiError> {
    let ls = app.ls().await?;
    // Only a launch the listing shows for this group is attached to; the identifier becomes a
    // command-line word.
    let launch = ls
        .nodes
        .iter()
        .flat_map(|node| &node.groups)
        .filter(|run| run.name == name)
        .filter(|run| match &query.launch {
            Some(wanted) => &run.id == wanted,
            None => run.running,
        })
        .map(|run| run.id.clone())
        .next()
        .ok_or_else(|| {
            ApiError(
                StatusCode::NOT_FOUND,
                match &query.launch {
                    Some(wanted) => format!("group {name} has no launch {wanted}"),
                    None => format!("group {name} is not running; name a retained launch"),
                },
            )
        })?;
    let child = app.flare.attach(&launch).spawn().map_err(|error| {
        ApiError(
            StatusCode::BAD_GATEWAY,
            format!("cannot run flare orbit attach: {error}"),
        )
    })?;
    let (sender, receiver) = tokio::sync::mpsc::channel::<Event>(64);
    spawn_child_logs_sse(child, launch, sender);
    let events = tokio_stream::wrappers::ReceiverStream::new(receiver).map(Ok);
    Ok(Sse::new(events).keep_alive(KeepAlive::default()))
}

#[derive(Deserialize)]
struct MetricsQuery {
    /// Seconds of history, at most the hour Uplink keeps.
    window: Option<u64>,
    /// Only this group's history.
    group: Option<String>,
}

async fn metrics(State(app): State<Arc<App>>, Query(query): Query<MetricsQuery>) -> Json {
    let window = query
        .window
        .unwrap_or(DEFAULT_WINDOW)
        .min(HISTORY_POINTS as u64);
    Json(app.store.history(window, query.group.as_deref()))
}

/// Server-sent events: one `sample` event per second with the live view of every group and
/// node, the same object `GET /api/metrics` returns without the `series`.
async fn stream(State(app): State<Arc<App>>) -> Sse<impl Stream<Item = Result<Event, Infallible>>> {
    let rx = app.store.subscribe();
    let first = app.store.live().to_string();
    let later = BroadcastStream::new(rx)
        // A subscriber that fell behind skips the samples it missed.
        .filter_map(|tick| async move { tick.ok() })
        .map(|tick| tick.as_str().to_owned());
    let events = futures_util::stream::once(async move { first })
        .chain(later)
        .map(|data| Ok(Event::default().event("sample").data(data)));
    Sse::new(events).keep_alive(KeepAlive::default())
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct ToolsQuery {
    check_updates: Option<String>,
}

async fn get_tools(State(app): State<Arc<App>>, Query(query): Query<ToolsQuery>) -> Json {
    let check_updates = matches!(query.check_updates.as_deref(), Some("1" | "true" | "yes"));
    let list = tools::probe_all(&app.config, &app.tool_cache, check_updates).await;
    Json(json!({
        "check_updates": check_updates,
        "tools": list,
    }))
}

impl From<MaintError> for ApiError {
    fn from(err: MaintError) -> Self {
        match err {
            MaintError::BadRequest(msg) => Self(StatusCode::BAD_REQUEST, msg),
            MaintError::Conflict(msg) => Self(StatusCode::CONFLICT, msg),
        }
    }
}

async fn get_maintenance(State(app): State<Arc<App>>) -> Json {
    Json(json!({ "job": app.maint.snapshot() }))
}

async fn start_maintenance_update(
    State(app): State<Arc<App>>,
    Extension(KeyName(key)): Extension<KeyName>,
    bytes: axum::body::Bytes,
) -> Result<(StatusCode, Json), ApiError> {
    let req: UpdateRequest = body(&bytes)?;
    let job = maint::start_update(&app, &key, req).await?;
    Ok((StatusCode::ACCEPTED, Json(json!({ "job": job }))))
}

async fn confirm_maintenance_reboot(
    State(app): State<Arc<App>>,
    Extension(KeyName(key)): Extension<KeyName>,
    bytes: axum::body::Bytes,
) -> Result<(StatusCode, Json), ApiError> {
    let req: RebootRequest = body(&bytes)?;
    let job = maint::confirm_reboot(&app, &key, req).await?;
    Ok((StatusCode::ACCEPTED, Json(json!({ "job": job }))))
}

async fn dismiss_maintenance_reboot(
    State(app): State<Arc<App>>,
    Extension(KeyName(key)): Extension<KeyName>,
) -> Result<Json, ApiError> {
    let job = app.maint.dismiss()?;
    app.record_audit(
        "maintenance",
        json!({
            "event": "maintenance_reboot_dismissed",
            "key": key,
            "job": job.id,
        }),
    )
    .await;
    Ok(Json(json!({ "job": job })))
}

async fn cancel_maintenance(
    State(app): State<Arc<App>>,
    Extension(KeyName(key)): Extension<KeyName>,
) -> Result<(StatusCode, Json), ApiError> {
    let job = app.maint.cancel(&key)?;
    Ok((StatusCode::ACCEPTED, Json(json!({ "job": job }))))
}

async fn stream_maintenance(
    State(app): State<Arc<App>>,
) -> Sse<impl Stream<Item = Result<Event, Infallible>>> {
    let rx = app.maint.subscribe();
    let initial = app
        .maint
        .snapshot()
        .map(|job| ("state", json!(job).to_string()));
    let later = BroadcastStream::new(rx)
        .filter_map(|res| async move { res.ok() })
        .map(|ev| {
            let (name, val) = maint::event_to_json(&ev);
            (name, val.to_string())
        });
    let events = futures_util::stream::iter(initial)
        .chain(later)
        .map(|(name, data)| Ok(Event::default().event(name).data(data)));
    Sse::new(events).keep_alive(KeepAlive::default())
}

impl From<CatalogError> for ApiError {
    fn from(err: CatalogError) -> Self {
        match err {
            CatalogError::BadRequest(msg) => Self(StatusCode::BAD_REQUEST, msg),
            CatalogError::Conflict(msg) => Self(StatusCode::CONFLICT, msg),
            CatalogError::NotFound(msg) => Self(StatusCode::NOT_FOUND, msg),
            CatalogError::Internal(msg) => Self(StatusCode::INTERNAL_SERVER_ERROR, msg),
        }
    }
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct CatalogQuery {
    refresh: Option<String>,
}

async fn get_catalog_recipes(
    State(app): State<Arc<App>>,
    Query(query): Query<CatalogQuery>,
) -> Json {
    let refresh = matches!(query.refresh.as_deref(), Some("1" | "true" | "yes"));
    Json(json!(catalog::get_recipe_catalog(&app, refresh).await))
}

#[derive(Deserialize)]
struct InspectCoreQuery {
    url: String,
}

async fn get_catalog_cores(State(app): State<Arc<App>>, Query(query): Query<CatalogQuery>) -> Json {
    let refresh = matches!(query.refresh.as_deref(), Some("1" | "true" | "yes"));
    Json(json!(catalog::get_core_catalog(&app, refresh).await))
}

async fn inspect_catalog_core(
    State(app): State<Arc<App>>,
    Query(query): Query<InspectCoreQuery>,
) -> Result<Json, ApiError> {
    Ok(Json(catalog::inspect_hf_core_repo(&app, &query.url).await?))
}

async fn get_downloads(State(app): State<Arc<App>>) -> Json {
    let (current, history) = app.catalog.download_snapshot();
    Json(json!({
        "models_dir": app.config.catalog.models_dir,
        "current": current,
        "history": history,
    }))
}

async fn start_download(
    State(app): State<Arc<App>>,
    Extension(KeyName(key)): Extension<KeyName>,
    bytes: axum::body::Bytes,
) -> Result<(StatusCode, Json), ApiError> {
    let req: DownloadRequest = serde_json::from_slice(&bytes).map_err(|e| {
        ApiError(
            StatusCode::BAD_REQUEST,
            format!("invalid request body: {e}"),
        )
    })?;
    let job = catalog::start_download(&app, &key, req).await?;
    Ok((StatusCode::ACCEPTED, Json(json!({ "job": job }))))
}

async fn cancel_download(
    State(app): State<Arc<App>>,
    Extension(KeyName(key)): Extension<KeyName>,
) -> Result<(StatusCode, Json), ApiError> {
    let job = app.catalog.cancel_download(&key)?;
    Ok((StatusCode::ACCEPTED, Json(json!({ "job": job }))))
}

async fn stream_downloads(
    State(app): State<Arc<App>>,
) -> Sse<impl Stream<Item = Result<Event, Infallible>>> {
    let rx = app.catalog.subscribe_downloads();
    let (current, _) = app.catalog.download_snapshot();
    let initial = current.map(|job| ("state", json!(job).to_string()));
    let later = BroadcastStream::new(rx)
        .filter_map(|res| async move { res.ok() })
        .map(|ev| {
            let (name, val) = catalog::download_event_to_json(&ev);
            (name, val.to_string())
        });
    let events = futures_util::stream::iter(initial)
        .chain(later)
        .map(|(name, data)| Ok(Event::default().event(name).data(data)));
    Sse::new(events).keep_alive(KeepAlive::default())
}

#[derive(Deserialize)]
struct InspectTrustQuery {
    core: String,
}

async fn inspect_core_trust(Query(query): Query<InspectTrustQuery>) -> Result<Json, ApiError> {
    Ok(Json(catalog::inspect_core_trust(&query.core).await?))
}

async fn relocate_core(
    State(app): State<Arc<App>>,
    Extension(KeyName(key)): Extension<KeyName>,
    bytes: axum::body::Bytes,
) -> Result<Json, ApiError> {
    let req: catalog::RelocateCoreRequest = serde_json::from_slice(&bytes).map_err(|e| {
        ApiError(
            StatusCode::BAD_REQUEST,
            format!("invalid request body: {e}"),
        )
    })?;
    Ok(Json(catalog::relocate_local_core(&app, &key, req).await?))
}

async fn delete_model(
    State(app): State<Arc<App>>,
    Extension(KeyName(key)): Extension<KeyName>,
    bytes: axum::body::Bytes,
) -> Result<Json, ApiError> {
    let req: DeleteModelRequest = serde_json::from_slice(&bytes).map_err(|e| {
        ApiError(
            StatusCode::BAD_REQUEST,
            format!("invalid request body: {e}"),
        )
    })?;
    Ok(Json(catalog::delete_local_model(&app, &key, req).await?))
}

async fn build_group_command(
    State(app): State<Arc<App>>,
    bytes: axum::body::Bytes,
) -> Result<Json, ApiError> {
    let spec: OrbitRunSpec = serde_json::from_slice(&bytes).map_err(|e| {
        ApiError(
            StatusCode::BAD_REQUEST,
            format!("invalid request body: {e}"),
        )
    })?;
    let mut built =
        control::build_orbit_run(&spec, app.flare.cluster.as_deref(), &app.config.topology)
            .map_err(|e| ApiError(StatusCode::BAD_REQUEST, e))?;
    built.warnings.extend(control::check_rdma_links_for_nodes(
        &app.store.live(),
        &built.nodes,
    ));
    Ok(Json(json!(built)))
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct PlacementsQuery {
    tp: Option<usize>,
}

/// Compute all physically valid free node placements for `tp` ranks given `[topology]`
/// (`ring`, `chain`, or `switched`), currently running groups, and currently used ports.
async fn cluster_placements(
    State(app): State<Arc<App>>,
    Query(query): Query<PlacementsQuery>,
) -> Result<Json, ApiError> {
    let tp = query.tp.unwrap_or(1);
    if tp == 0 || tp > 64 {
        return Err(ApiError(
            StatusCode::BAD_REQUEST,
            "tp must be between 1 and 64".into(),
        ));
    }
    let ls = app.ls().await.ok();
    let live = app.store.live();

    let mut cluster_nodes: Vec<String> = Vec::new();
    let mut busy_nodes: Vec<String> = Vec::new();
    let mut unreachable_nodes: Vec<String> = Vec::new();
    let mut used_ports: Vec<u16> = Vec::new();

    if let Some(ls) = &ls {
        for n in &ls.nodes {
            cluster_nodes.push(n.name.clone());
            if !n.reachable {
                unreachable_nodes.push(n.name.clone());
            } else if n.groups.iter().any(|g| g.running) {
                busy_nodes.push(n.name.clone());
            }
        }
        for s in &ls.saved {
            if s.state == "running"
                && let Some(u) = &s.url
                && let Some((_, port)) = crate::prom::parse_http_url(u)
            {
                used_ports.push(port);
            }
        }
    }
    if cluster_nodes.is_empty()
        && let Some(obj) = live["nodes"].as_object()
    {
        for (name, node) in obj {
            cluster_nodes.push(name.clone());
            let busy = node["gpus"]
                .as_array()
                .is_some_and(|gs| gs.iter().any(|g| !g["group"].is_null()));
            if busy {
                busy_nodes.push(name.clone());
            }
        }
        cluster_nodes.sort();
    }
    for u in app.store.all_url_hints().values() {
        if let Some((_, port)) = crate::prom::parse_http_url(u) {
            used_ports.push(port);
        }
    }
    busy_nodes.sort();
    busy_nodes.dedup();
    unreachable_nodes.sort();
    unreachable_nodes.dedup();
    used_ports.sort_unstable();
    used_ports.dedup();

    let mut unavailable_nodes = busy_nodes.clone();
    unavailable_nodes.extend(unreachable_nodes.iter().cloned());
    unavailable_nodes.sort();
    unavailable_nodes.dedup();

    let ordered = control::ordered_topology_nodes(&app.config.topology, &cluster_nodes);
    let free_nodes: Vec<String> = ordered
        .iter()
        .filter(|n| !unavailable_nodes.contains(n))
        .cloned()
        .collect();
    let placements = control::compute_placements(
        &app.config.topology,
        &cluster_nodes,
        &unavailable_nodes,
        tp,
        &used_ports,
    );

    let rdma_degraded_nodes = control::rdma_degraded_nodes(&live);
    Ok(Json(json!({
        "topology": {
            "kind": app.config.topology.kind.as_str(),
            "nodes": ordered,
            "shared_models_mount": app.config.topology.shared_models_mount,
        },
        "tp": tp,
        "free_nodes": free_nodes,
        "busy_nodes": busy_nodes,
        "unreachable_nodes": unreachable_nodes,
        "rdma_degraded_nodes": rdma_degraded_nodes,
        "used_ports": used_ports,
        "placements": placements,
    })))
}

async fn launch_group(
    State(app): State<Arc<App>>,
    Extension(KeyName(key)): Extension<KeyName>,
    bytes: axum::body::Bytes,
) -> Response {
    let spec: OrbitRunSpec = match serde_json::from_slice(&bytes) {
        Ok(s) => s,
        Err(e) => {
            return ApiError(
                StatusCode::BAD_REQUEST,
                format!("invalid request body: {e}"),
            )
            .into_response();
        }
    };
    match control::launch_custom(&app, spec, &key).await {
        Ok(LaunchResult::DryRun(val)) => (StatusCode::OK, Json(val)).into_response(),
        Ok(LaunchResult::Started(op)) => accepted(Ok(*op)),
        Err(refusal) => refusal.into(),
    }
}

async fn remove_group(
    State(app): State<Arc<App>>,
    Extension(KeyName(key)): Extension<KeyName>,
    Path(name): Path<String>,
) -> Response {
    match control::remove_group(&app, &name, &key).await {
        Ok(val) => (StatusCode::OK, Json(val)).into_response(),
        Err(refusal) => refusal.into(),
    }
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct PingRequest {
    prompt: Option<String>,
    max_tokens: Option<u32>,
    timeout_seconds: Option<u64>,
}

fn decode_http_chunked(mut data: &[u8]) -> Option<Vec<u8>> {
    let mut out = Vec::new();
    loop {
        let crlf = data.windows(2).position(|w| w == b"\r\n")?;
        let size_str = std::str::from_utf8(&data[..crlf])
            .ok()?
            .split(';')
            .next()?
            .trim();
        let size = usize::from_str_radix(size_str, 16).ok()?;
        data = &data[crlf + 2..];
        if size == 0 {
            break;
        }
        if data.len() < size {
            return None;
        }
        out.extend_from_slice(&data[..size]);
        data = &data[size..];
        if data.starts_with(b"\r\n") {
            data = &data[2..];
        }
    }
    Some(out)
}

async fn http_json_call(
    host: &str,
    port: u16,
    method: &str,
    path: &str,
    body_str: Option<&str>,
    timeout: Duration,
) -> Result<(u16, String), String> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    tokio::time::timeout(timeout, async {
        let mut stream = tokio::net::TcpStream::connect((host, port))
            .await
            .map_err(|e| format!("connect {host}:{port}: {e}"))?;
        let host_hdr = crate::prom::format_host_header(host, port);
        let req = match body_str {
            Some(b) => format!(
                "{method} {path} HTTP/1.1\r\nHost: {host_hdr}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nAccept: application/json\r\nConnection: close\r\n\r\n{b}",
                b.len()
            ),
            None => format!(
                "{method} {path} HTTP/1.1\r\nHost: {host_hdr}\r\nAccept: application/json\r\nConnection: close\r\n\r\n"
            ),
        };
        stream
            .write_all(req.as_bytes())
            .await
            .map_err(|e| format!("write {host_hdr}: {e}"))?;
        let mut raw = Vec::with_capacity(8 * 1024);
        stream
            .take(1024 * 1024)
            .read_to_end(&mut raw)
            .await
            .map_err(|e| format!("read {host_hdr}: {e}"))?;
        let split = raw
            .windows(4)
            .position(|w| w == b"\r\n\r\n")
            .ok_or_else(|| "malformed HTTP response".to_owned())?;
        let header_str = std::str::from_utf8(&raw[..split])
            .map_err(|_| "non-UTF-8 HTTP headers".to_owned())?;
        let status = header_str
            .lines()
            .next()
            .and_then(|l| l.split_whitespace().nth(1))
            .and_then(|c| c.parse::<u16>().ok())
            .ok_or_else(|| "missing HTTP status code".to_owned())?;
        let body_bytes = &raw[split + 4..];
        let is_chunked = header_str.lines().any(|l| {
            let lower = l.to_ascii_lowercase();
            lower.starts_with("transfer-encoding:") && lower.contains("chunked")
        });
        let text = if is_chunked {
            let decoded = decode_http_chunked(body_bytes)
                .ok_or_else(|| "malformed chunked HTTP body".to_owned())?;
            String::from_utf8_lossy(&decoded).into_owned()
        } else {
            String::from_utf8_lossy(body_bytes).into_owned()
        };
        Ok((status, text))
    })
    .await
    .map_err(|_| format!("request timed out after {} s", timeout.as_secs()))?
}

/// Live end-to-end inference ping against a running group's OpenAI-compatible server:
/// probes `GET /v1/models` and `POST /v1/chat/completions` (`max_tokens = 1`) and returns
/// HTTP status, model ID, elapsed latency, and reply snippet.
async fn ping_group(
    State(app): State<Arc<App>>,
    Path(name): Path<String>,
    bytes: axum::body::Bytes,
) -> Result<Json, ApiError> {
    let req: PingRequest = body(&bytes)?;
    let ls = app.ls().await?;
    let live = app.store.live();
    let running_in_ls = ls
        .nodes
        .iter()
        .flat_map(|n| &n.groups)
        .any(|g| g.running && g.name == name);
    let live_group = live["groups"].get(&name);
    let serving_in_store = live_group
        .and_then(|g| g.get("serving"))
        .and_then(Value::as_bool)
        .unwrap_or(false);
    if !running_in_ls && !serving_in_store {
        return Err(ApiError(
            StatusCode::CONFLICT,
            format!("group {name} is not currently running"),
        ));
    }

    let saved = ls.saved.iter().find(|s| s.name == name);
    let raw_url = app
        .config
        .flare_metrics_url
        .clone()
        .or_else(|| {
            live_group
                .and_then(|g| g.get("detail"))
                .and_then(|d| d.get("url"))
                .and_then(Value::as_str)
                .map(str::to_owned)
        })
        .or_else(|| saved.and_then(|s| s.url.clone()))
        .or_else(|| app.store.group_url_hint(&name))
        .ok_or_else(|| {
            ApiError(
                StatusCode::CONFLICT,
                format!("group {name} has no reachable serving URL yet"),
            )
        })?;

    let (mut host, port) = crate::prom::parse_http_url(&raw_url).ok_or_else(|| {
        ApiError(
            StatusCode::BAD_GATEWAY,
            format!("cannot parse group serving URL '{raw_url}'"),
        )
    })?;
    let addrs = crate::ssh::load_orbit_addresses(app.config.orbit_config.as_deref());
    let controller_node = infer_controller_node(&app, &ls);
    let rank0 = ls
        .saved
        .iter()
        .find(|s| s.name == name)
        .and_then(|s| s.nodes.first().map(String::as_str));
    let display_url = resolve_group_display_url(&app, &raw_url, rank0, controller_node, &addrs);

    // If `host` is a cluster node name listed in `orbit.toml`, prefer its configured IP when
    // connecting directly (mirrors `ssh.rs` fallback when LAN DNS does not resolve node names).
    if host != "127.0.0.1"
        && host != "localhost"
        && let Some(mapped) = addrs.get(&host)
    {
        host = mapped.clone();
    }

    let timeout = Duration::from_secs(req.timeout_seconds.unwrap_or(15).clamp(2, 60));
    let started = Instant::now();

    let model_id = match http_json_call(
        &host,
        port,
        "GET",
        "/v1/models",
        None,
        timeout.min(Duration::from_secs(5)),
    )
    .await
    {
        Ok((200, text)) => {
            let meta = crate::prom::parse_models_json(&text);
            if !meta.id.is_empty() {
                meta.id
            } else {
                saved
                    .and_then(|s| s.model.clone())
                    .unwrap_or_else(|| name.clone())
            }
        }
        Ok((code, text)) => {
            return Ok(Json(json!({
                "ok": false,
                "group": name,
                "url": display_url,
                "model": saved.and_then(|s| s.model.clone()),
                "status": code,
                "latency_ms": started.elapsed().as_millis() as u64,
                "reply": null,
                "error": format!("/v1/models returned HTTP {code}: {}", text.trim().chars().take(200).collect::<String>()),
            })));
        }
        Err(err) => {
            return Ok(Json(json!({
                "ok": false,
                "group": name,
                "url": display_url,
                "model": saved.and_then(|s| s.model.clone()),
                "status": null,
                "latency_ms": started.elapsed().as_millis() as u64,
                "reply": null,
                "error": err,
            })));
        }
    };

    let prompt = req
        .prompt
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("Reply with OK.");
    let max_tokens = req.max_tokens.unwrap_or(1).clamp(1, 32);
    let payload = json!({
        "model": model_id,
        "messages": [{"role": "user", "content": prompt}],
        "max_tokens": max_tokens,
        "temperature": 0,
        "stream": false,
    })
    .to_string();

    let call_started = Instant::now();
    match http_json_call(
        &host,
        port,
        "POST",
        "/v1/chat/completions",
        Some(&payload),
        timeout,
    )
    .await
    {
        Ok((status, text)) => {
            let latency_ms = call_started.elapsed().as_millis() as u64;
            if status == 200 {
                match serde_json::from_str::<Value>(&text) {
                    Ok(parsed) => {
                        let reply = parsed["choices"][0]["message"]["content"]
                            .as_str()
                            .or_else(|| {
                                parsed["choices"][0]["message"]["reasoning_content"].as_str()
                            })
                            .or_else(|| parsed["choices"][0]["text"].as_str())
                            .map(|s| s.trim().to_owned());
                        Ok(Json(json!({
                            "ok": true,
                            "group": name,
                            "url": display_url,
                            "model": model_id,
                            "status": status,
                            "latency_ms": latency_ms,
                            "reply": reply,
                            "error": null,
                        })))
                    }
                    Err(err) => Ok(Json(json!({
                        "ok": false,
                        "group": name,
                        "url": display_url,
                        "model": model_id,
                        "status": status,
                        "latency_ms": latency_ms,
                        "reply": null,
                        "error": format!("/v1/chat/completions returned invalid JSON: {err}"),
                    }))),
                }
            } else {
                Ok(Json(json!({
                    "ok": false,
                    "group": name,
                    "url": display_url,
                    "model": model_id,
                    "status": status,
                    "latency_ms": latency_ms,
                    "reply": null,
                    "error": format!("/v1/chat/completions returned HTTP {status}: {}", text.trim().chars().take(200).collect::<String>()),
                })))
            }
        }
        Err(err) => Ok(Json(json!({
            "ok": false,
            "group": name,
            "url": display_url,
            "model": model_id,
            "status": null,
            "latency_ms": call_started.elapsed().as_millis() as u64,
            "reply": null,
            "error": err,
        }))),
    }
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct AuditQuery {
    limit: Option<usize>,
    category: Option<String>,
    event: Option<String>,
    /// Pass `count_total=1` (or `true`) to scan all rotated archives for an exact `total`.
    count_total: Option<String>,
}

/// Recent operator actions across rotated archives (`audit.jsonl.N..1`) and active
/// `audit.jsonl`, newest first, with optional `category` and `event` substring filters.
async fn get_audit(State(app): State<Arc<App>>, Query(query): Query<AuditQuery>) -> Json {
    let limit = query.limit.unwrap_or(100).clamp(1, 500);
    let include_total = query
        .count_total
        .as_deref()
        .is_some_and(|v| matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes"));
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
async fn stream_audit(
    State(app): State<Arc<App>>,
    Query(query): Query<AuditQuery>,
) -> Sse<impl Stream<Item = Result<Event, Infallible>>> {
    let category = query.category;
    let event = query.event;
    let events = BroadcastStream::new(app.audit.subscribe()).filter_map(move |res| {
        let category = category.clone();
        let event = event.clone();
        async move {
            let entry = res.ok()?;
            audit::matches_filters(&entry, category.as_deref(), event.as_deref())
                .then(|| Ok(Event::default().event("entry").data(entry.to_string())))
        }
    });
    Sse::new(events).keep_alive(KeepAlive::default())
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct DoctorQuery {
    ssh: Option<String>,
}

/// Run Chaldea preflight diagnostics over HTTP (passes `ssh=1` to also test peer SSH reachability).
async fn get_doctor(
    State(app): State<Arc<App>>,
    Query(query): Query<DoctorQuery>,
) -> Result<Json, ApiError> {
    let check_ssh = matches!(query.ssh.as_deref(), Some("1" | "true" | "yes"));
    let config_dir = {
        let keys = app.keys.lock().unwrap();
        keys.path()
            .parent()
            .map(PathBuf::from)
            .unwrap_or_else(crate::config::default_directory)
    };
    let state_dir = app.state_directory.clone();
    let report = tokio::task::spawn_blocking(move || {
        crate::init::collect_doctor_report(&config_dir, &state_dir, check_ssh)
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

/// Active Uplink configuration with every secret redacted (`notify.token` -> `has_token`,
/// TLS private key omitted, API keys and Orbit controller key never read or returned).
async fn get_config(State(app): State<Arc<App>>) -> Json {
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
        "flare_metrics_url": cfg.flare_metrics_url,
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
            "has_token": cfg.notify.token.is_some(),
            "on_start_failure": cfg.notify.on_start_failure,
            "on_unexpected_exit": cfg.notify.on_unexpected_exit,
            "on_download_complete": cfg.notify.on_download_complete,
            "on_maintenance_ready": cfg.notify.on_maintenance_ready,
            "on_thermal_throttle": cfg.notify.on_thermal_throttle,
            "on_node_unreachable": cfg.notify.on_node_unreachable,
            "node_unreachable_after_seconds": cfg.notify.node_unreachable_after_seconds,
            "on_low_memory": cfg.notify.on_low_memory,
            "low_memory_gib": cfg.notify.low_memory_gib,
        },
        "astrolabe": {
            "program": cfg.astrolabe.program,
            "timeout_seconds": cfg.astrolabe.timeout_seconds,
        },
        "comfy": cfg.comfy.as_ref().map(|c| json!({
            "url": c.url,
            "public_url": c.public_url,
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
            "api_key_env": cfg.openai.api_key_env,
            "include_http_services": cfg.openai.include_http_services,
            "max_body_bytes": cfg.openai.max_body_bytes,
            "connect_timeout_seconds": cfg.openai.connect_timeout_seconds,
        },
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
                "has_token": h.token.is_some() || h.token_env.is_some(),
                "token_env": h.token_env,
                "header_names": h.headers.keys().collect::<Vec<_>>(),
                "has_command": !h.command.is_empty(),
                "timeout_seconds": h.timeout_seconds,
            }))
            .collect::<Vec<_>>(),
        "services_count": app.services.list_configs().len(),
        "tools_overrides_count": cfg.tools.len(),
    }))
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct GatewaySyncRequest {
    /// Optional hook name to target a single hook (fires all enabled hooks when absent).
    hook: Option<String>,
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
async fn get_gateway(State(app): State<Arc<App>>) -> Json {
    let active = resolve_active_endpoints(&app).await;
    let mut snap = app.gateway.snapshot(&app.config.gateway_hooks, &active);
    snap["openai"] = app.openai.snapshot(&app);
    Json(snap)
}

/// Manually trigger all enabled `[[gateway_hook]]` targets (or one named hook via `{"hook": "..."}`).
async fn sync_gateway(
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
async fn test_notify(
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

fn is_valid_node_name(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 128
        && !s.starts_with('-')
        && !s.contains("..")
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
}

fn is_valid_core_spec(spec: &str) -> bool {
    let Some((model, version)) = spec.rsplit_once('@') else {
        return false;
    };
    let ok_part = |p: &str| {
        !p.is_empty()
            && p.len() <= 192
            && !p.starts_with('-')
            && !p.contains("..")
            && p.bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"-_.+/".contains(&b))
    };
    ok_part(model) && ok_part(version)
}

pub(crate) fn is_local_node_name(n: &str) -> bool {
    let trimmed = n.trim();
    if trimmed.eq_ignore_ascii_case("localhost") || trimmed == "127.0.0.1" || trimmed == "::1" {
        return true;
    }
    let local_host = crate::sys::hostname_short();
    let short = trimmed.split('.').next().unwrap_or(trimmed);
    short.eq_ignore_ascii_case(&local_host)
}

/// Allowlist check for remote node targets: must be the local host or appear in `orbit.toml`,
/// `[ssh.nodes]`, `[topology].nodes`, or the live cluster store.
pub(crate) fn is_known_cluster_node(app: &App, node: &str) -> bool {
    if is_local_node_name(node) {
        return true;
    }
    let orbit_addrs = crate::ssh::load_orbit_addresses(
        app.config
            .ssh
            .orbit_config
            .as_deref()
            .or(app.config.orbit_config.as_deref()),
    );
    if orbit_addrs.keys().any(|k| k.eq_ignore_ascii_case(node)) {
        return true;
    }
    if app
        .config
        .ssh
        .nodes
        .keys()
        .any(|k| k.eq_ignore_ascii_case(node))
    {
        return true;
    }
    if app
        .config
        .topology
        .nodes
        .iter()
        .any(|k| k.eq_ignore_ascii_case(node))
    {
        return true;
    }
    app.store
        .node_names()
        .iter()
        .any(|k| k.eq_ignore_ascii_case(node))
}

fn validate_and_dedup_nodes(app: &App, nodes: &[String]) -> Result<Vec<String>, ApiError> {
    let mut out = Vec::with_capacity(nodes.len());
    for raw in nodes {
        let trimmed = raw.trim();
        if !is_valid_node_name(trimmed) {
            return Err(ApiError(
                StatusCode::BAD_REQUEST,
                format!("invalid node name '{raw}'"),
            ));
        }
        if !is_known_cluster_node(app, trimmed) {
            return Err(ApiError(
                StatusCode::BAD_REQUEST,
                format!("unknown cluster node '{trimmed}'"),
            ));
        }
        if !out
            .iter()
            .any(|existing: &String| existing.eq_ignore_ascii_case(trimmed))
        {
            out.push(trimmed.to_owned());
        }
        if out.len() > 64 {
            return Err(ApiError(
                StatusCode::BAD_REQUEST,
                "too many target nodes (maximum 64)".into(),
            ));
        }
    }
    Ok(out)
}

/// Run a `flare models ...` command either locally on the controller or over SSH on a peer node.
async fn run_flare_models_on_node(
    app: &App,
    node: Option<&str>,
    args: &[String],
    timeout: Duration,
) -> Result<(bool, String, String), String> {
    let is_local = match node {
        None => true,
        Some(n) => is_local_node_name(n),
    };

    if is_local {
        let mut cmd = app.flare.models_cmd(args);
        let out = tokio::time::timeout(timeout, cmd.output())
            .await
            .map_err(|_| format!("flare command timed out after {} s", timeout.as_secs()))?
            .map_err(|e| format!("cannot run flare: {e}"))?;
        return Ok((
            out.status.success(),
            String::from_utf8_lossy(&out.stdout).into_owned(),
            String::from_utf8_lossy(&out.stderr).into_owned(),
        ));
    }

    let node_name = node.unwrap();
    if !is_valid_node_name(node_name) {
        return Err(format!("invalid node name '{node_name}'"));
    }
    let orbit_addrs = crate::ssh::load_orbit_addresses(
        app.config
            .ssh
            .orbit_config
            .as_deref()
            .or(app.config.orbit_config.as_deref()),
    );
    let candidates = crate::ssh::candidate_targets(node_name, &app.config.ssh, &orbit_addrs);
    let mut remote_words = Vec::with_capacity(args.len() + 1);
    remote_words.push(app.flare.program.display().to_string());
    remote_words.extend(args.iter().cloned());
    let remote_cmd = crate::maint::shell_join(&remote_words);

    let mut last_err = format!("no SSH candidates for node {node_name}");
    for target in candidates {
        let mut cmd = tokio::process::Command::new("ssh");
        cmd.args([
            "-o",
            "BatchMode=yes",
            "-o",
            "ConnectTimeout=5",
            "-o",
            "StrictHostKeyChecking=accept-new",
            "--",
            &target,
            &remote_cmd,
        ])
        .stdin(std::process::Stdio::null())
        .kill_on_drop(true);
        match tokio::time::timeout(timeout, cmd.output()).await {
            Ok(Ok(out)) => {
                if out.status.code() == Some(255) {
                    last_err = format!(
                        "ssh {target} failed: {}",
                        crate::flare::last_line(&out.stderr)
                    );
                    continue;
                }
                return Ok((
                    out.status.success(),
                    String::from_utf8_lossy(&out.stdout).into_owned(),
                    String::from_utf8_lossy(&out.stderr).into_owned(),
                ));
            }
            Ok(Err(e)) => last_err = format!("cannot run ssh: {e}"),
            Err(_) => {
                return Err(format!(
                    "ssh {target} flare command timed out after {} s",
                    timeout.as_secs()
                ));
            }
        }
    }
    Err(last_err)
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct CoresLocalQuery {
    node: Option<String>,
}

/// List cached prepared FLARE models via `flare models list --json --offline` (controller or `?node=`).
async fn push_core(
    State(app): State<Arc<App>>,
    Extension(KeyName(key)): Extension<KeyName>,
    bytes: axum::body::Bytes,
) -> Result<(StatusCode, Json), ApiError> {
    let req: CorePushRequest = serde_json::from_slice(&bytes).map_err(|e| {
        ApiError(
            StatusCode::BAD_REQUEST,
            format!("invalid request body: {e}"),
        )
    })?;
    let job = catalog::start_core_push(&app, &key, req).await?;
    Ok((StatusCode::ACCEPTED, Json(json!({ "job": job }))))
}

async fn get_catalog_inventory(State(app): State<Arc<App>>) -> Json {
    Json(catalog::get_storage_inventory(&app).await)
}

async fn get_cores_local(
    State(app): State<Arc<App>>,
    Query(query): Query<CoresLocalQuery>,
) -> Result<Json, ApiError> {
    let target_node = query
        .node
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    if let Some(n) = target_node {
        if !is_valid_node_name(n) {
            return Err(ApiError(
                StatusCode::BAD_REQUEST,
                format!("invalid node name '{n}'"),
            ));
        }
        if !is_known_cluster_node(&app, n) {
            return Err(ApiError(
                StatusCode::BAD_REQUEST,
                format!("unknown cluster node '{n}'"),
            ));
        }
    }
    let args: Vec<String> = ["models", "list", "--json", "--offline"]
        .into_iter()
        .map(str::to_owned)
        .collect();
    let (ok, stdout, stderr) =
        run_flare_models_on_node(&app, target_node, &args, Duration::from_secs(20))
            .await
            .map_err(|e| ApiError(StatusCode::BAD_GATEWAY, e))?;
    if !ok {
        return Err(ApiError(
            StatusCode::BAD_GATEWAY,
            format!(
                "flare models list failed: {}",
                crate::flare::last_line(stderr.as_bytes())
            ),
        ));
    }
    let parsed: Value = serde_json::from_str(&stdout).map_err(|e| {
        ApiError(
            StatusCode::BAD_GATEWAY,
            format!("cannot parse flare models list JSON: {e}"),
        )
    })?;
    let label = target_node
        .map(str::to_owned)
        .unwrap_or_else(crate::sys::hostname_short);
    Ok(Json(json!({
        "node": label,
        "models": parsed,
    })))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RemoveCoreRequest {
    /// Prepared model version specifier (`MODEL@VERSION`), as shown by `GET /api/cores/local`.
    spec: String,
    #[serde(default = "default_true")]
    clear_default: bool,
    /// Target nodes (empty runs on the controller only).
    #[serde(default)]
    nodes: Vec<String>,
    /// Explicit confirmation required before deleting cached core files.
    confirm: bool,
}

fn default_true() -> bool {
    true
}

/// Remove a cached FLARE model version via `flare models remove MODEL@VERSION [--clear-default]`.
async fn remove_core(
    State(app): State<Arc<App>>,
    Extension(KeyName(key)): Extension<KeyName>,
    bytes: axum::body::Bytes,
) -> Result<Json, ApiError> {
    let req: RemoveCoreRequest = serde_json::from_slice(&bytes).map_err(|e| {
        ApiError(
            StatusCode::BAD_REQUEST,
            format!("invalid request body: {e}"),
        )
    })?;
    if !req.confirm {
        return Err(ApiError(
            StatusCode::BAD_REQUEST,
            "confirm=true is required to remove a cached FLARE core".into(),
        ));
    }
    let spec = req.spec.trim();
    if !is_valid_core_spec(spec) {
        return Err(ApiError(
            StatusCode::BAD_REQUEST,
            format!("invalid core spec '{spec}' (expected MODEL@VERSION)"),
        ));
    }
    let valid_nodes = validate_and_dedup_nodes(&app, &req.nodes)?;
    let mut args = vec!["models".into(), "remove".into(), spec.to_owned()];
    if req.clear_default {
        args.push("--clear-default".into());
    }
    let targets: Vec<Option<String>> = if valid_nodes.is_empty() {
        vec![None]
    } else {
        valid_nodes.into_iter().map(Some).collect()
    };
    let mut results = Vec::with_capacity(targets.len());
    let mut all_ok = true;
    for target in targets {
        let label = target.clone().unwrap_or_else(crate::sys::hostname_short);
        match run_flare_models_on_node(&app, target.as_deref(), &args, Duration::from_secs(60))
            .await
        {
            Ok((ok, stdout, stderr)) => {
                if !ok {
                    all_ok = false;
                }
                results.push(json!({
                    "node": label,
                    "ok": ok,
                    "stdout": stdout.trim(),
                    "stderr": stderr.trim(),
                }));
            }
            Err(err) => {
                all_ok = false;
                results.push(json!({
                    "node": label,
                    "ok": false,
                    "error": err,
                }));
            }
        }
    }
    app.invalidate_cores().await;
    app.record_audit(
        "cores",
        json!({
            "event": "cores_removed",
            "key": key,
            "spec": spec,
            "clear_default": req.clear_default,
            "ok": all_ok,
            "results": results,
        }),
    )
    .await;
    Ok(Json(json!({
        "spec": spec,
        "ok": all_ok,
        "results": results,
    })))
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct CoreGcRequest {
    prune: bool,
    downloads: bool,
    /// Target nodes (empty runs on the controller only).
    nodes: Vec<String>,
}

/// Reclaim unused FLARE core storage via `flare models gc [--prune] [--downloads] --json`.
async fn gc_cores(
    State(app): State<Arc<App>>,
    Extension(KeyName(key)): Extension<KeyName>,
    bytes: axum::body::Bytes,
) -> Result<Json, ApiError> {
    let req: CoreGcRequest = body(&bytes)?;
    let valid_nodes = validate_and_dedup_nodes(&app, &req.nodes)?;
    let mut args = vec!["models".into(), "gc".into(), "--json".into()];
    if req.prune {
        args.push("--prune".into());
    }
    if req.downloads {
        args.push("--downloads".into());
    }
    let targets: Vec<Option<String>> = if valid_nodes.is_empty() {
        vec![None]
    } else {
        valid_nodes.into_iter().map(Some).collect()
    };
    let mut results = Vec::with_capacity(targets.len());
    let mut all_ok = true;
    for target in targets {
        let label = target.clone().unwrap_or_else(crate::sys::hostname_short);
        match run_flare_models_on_node(&app, target.as_deref(), &args, Duration::from_secs(120))
            .await
        {
            Ok((ok, stdout, stderr)) => {
                if !ok {
                    all_ok = false;
                }
                let report: Value = serde_json::from_str(&stdout).unwrap_or(Value::Null);
                results.push(json!({
                    "node": label,
                    "ok": ok,
                    "report": report,
                    "stderr": stderr.trim(),
                }));
            }
            Err(err) => {
                all_ok = false;
                results.push(json!({
                    "node": label,
                    "ok": false,
                    "error": err,
                }));
            }
        }
    }
    app.invalidate_cores().await;
    app.record_audit(
        "cores",
        json!({
            "event": "cores_gc",
            "key": key,
            "prune": req.prune,
            "downloads": req.downloads,
            "ok": all_ok,
            "results": results,
        }),
    )
    .await;
    Ok(Json(json!({
        "prune": req.prune,
        "downloads": req.downloads,
        "ok": all_ok,
        "results": results,
    })))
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
struct ServicesQuery {
    refresh: Option<String>,
}

async fn list_services(State(app): State<Arc<App>>, Query(query): Query<ServicesQuery>) -> Json {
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

async fn get_service(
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

async fn register_service(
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

async fn deregister_service(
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

async fn start_service(
    State(app): State<Arc<App>>,
    Extension(KeyName(key)): Extension<KeyName>,
    Path(id): Path<String>,
) -> Response {
    accepted(control::service_start(&app, &id, &key).await)
}

async fn stop_service(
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
async fn service_logs(
    State(app): State<Arc<App>>,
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

    let (sender, receiver) = tokio::sync::mpsc::channel::<Event>(64);
    match source {
        LogSource::LocalFile(log_path) => {
            spawn_file_tail_sse(log_path, sender);
        }
        LogSource::Command(mut cmd) => {
            let child = cmd.spawn().map_err(|e| {
                ApiError(
                    StatusCode::BAD_GATEWAY,
                    format!("cannot stream logs for service '{id}': {e}"),
                )
            })?;
            spawn_child_logs_sse(child, id, sender);
        }
    }
    let events = tokio_stream::wrappers::ReceiverStream::new(receiver).map(Ok);
    Ok(Sse::new(events).keep_alive(KeepAlive::default()))
}

pub fn router(app: Arc<App>) -> Router {
    let protected = Router::new()
        .route("/api/cluster", get(cluster))
        .route("/api/cluster/placements", get(cluster_placements))
        .route("/api/cluster/purge", post(purge_cluster))
        .route("/api/cores", get(cores))
        .route("/api/cores/local", get(get_cores_local))
        .route("/api/cores/inspect-trust", get(inspect_core_trust))
        .route("/api/cores/push", post(push_core))
        .route("/api/cores/relocate", post(relocate_core))
        .route("/api/cores/remove", post(remove_core))
        .route("/api/cores/gc", post(gc_cores))
        .route("/api/notify/test", post(test_notify))
        .route("/api/gateway", get(get_gateway))
        .route("/api/gateway/sync", post(sync_gateway))
        .route("/api/groups", get(groups))
        .route("/api/groups/build-command", post(build_group_command))
        .route("/api/groups/launch", post(launch_group))
        .route("/api/groups/{name}", delete(remove_group))
        .route("/api/groups/{name}/start", post(start_group))
        .route("/api/groups/{name}/stop", post(stop_group))
        .route("/api/groups/{name}/ping", post(ping_group))
        .route("/api/groups/{name}/logs", get(logs))
        .route("/api/audit", get(get_audit))
        .route("/api/audit/stream", get(stream_audit))
        .route("/api/config", get(get_config))
        .route("/api/doctor", get(get_doctor))
        .route("/api/switch", post(switch_group))
        .route("/api/operation", get(operation))
        .route("/api/operation/stream", get(stream_operation))
        .route("/api/operation/cancel", post(cancel_operation))
        .route("/api/benchmark", get(get_benchmark).post(start_benchmark))
        .route("/api/benchmark/stream", get(stream_benchmark))
        .route("/api/benchmark/cancel", post(cancel_benchmark))
        .route("/api/tools", get(get_tools))
        .route("/api/maintenance", get(get_maintenance))
        .route("/api/maintenance/update", post(start_maintenance_update))
        .route("/api/maintenance/reboot", post(confirm_maintenance_reboot))
        .route("/api/maintenance/dismiss", post(dismiss_maintenance_reboot))
        .route("/api/maintenance/cancel", post(cancel_maintenance))
        .route("/api/maintenance/stream", get(stream_maintenance))
        .route("/api/catalog/recipes", get(get_catalog_recipes))
        .route("/api/catalog/cores", get(get_catalog_cores))
        .route("/api/catalog/cores/inspect", get(inspect_catalog_core))
        .route("/api/catalog/inventory", get(get_catalog_inventory))
        .route("/api/downloads", get(get_downloads).post(start_download))
        .route("/api/downloads/cancel", post(cancel_download))
        .route("/api/downloads/stream", get(stream_downloads))
        .route("/api/models/delete", post(delete_model))
        .route("/api/comfy", get(get_comfy))
        .route("/api/comfy/start", post(start_comfy))
        .route("/api/comfy/stop", post(stop_comfy))
        .route("/api/comfy/logs", get(comfy_logs))
        .route("/api/services", get(list_services).post(register_service))
        .route(
            "/api/services/{id}",
            get(get_service).delete(deregister_service),
        )
        .route("/api/services/{id}/start", post(start_service))
        .route("/api/services/{id}/stop", post(stop_service))
        .route("/api/services/{id}/logs", get(service_logs))
        .route("/api/full/start", post(full_start))
        .route("/api/full/stop", post(full_stop))
        .route("/api/full/restart", post(full_restart))
        .route("/api/metrics", get(metrics))
        .route("/api/metrics/stream", get(stream))
        .route("/api/self-metrics", get(get_self_metrics))
        .route_layer(middleware::from_fn_with_state(app.clone(), authorize));
    Router::new()
        .route("/api/health", get(health))
        .route("/api/ready", get(ready))
        .merge(protected)
        .route_layer(middleware::from_fn_with_state(app.clone(), observe_http))
        .fallback(not_found)
        .layer(DefaultBodyLimit::max(256 * 1024))
        .with_state(app)
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use http_body_util::BodyExt;
    use std::path::PathBuf;
    use tower::ServiceExt;

    /// An app over the recorded metrics and the fake `flare` that replays the recorded
    /// listings, with one key. Returns the app's router and the key's secret.
    fn app(name: &str, public_host: Option<&str>) -> (Router, String) {
        let directory =
            std::env::temp_dir().join(format!("chaldea-api-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&directory);
        let mut keys = Keys::open(&directory).unwrap();
        let secret = keys.create("test").unwrap();
        let flare = Flare::cli(
            PathBuf::from(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fake-flare")),
            Some("sparks".into()),
            Vec::new(),
        );
        let config = Config {
            public_host: public_host.map(str::to_owned),
            ..Config::default()
        };
        let store = Arc::new(crate::metrics::tests::recorded());
        let app = App::new(
            config,
            flare,
            store,
            keys,
            Some("flare fake".into()),
            directory.clone(),
        );
        (router(Arc::new(app)), secret)
    }

    async fn get_json(router: &Router, path: &str, key: Option<&str>) -> (StatusCode, Value) {
        let mut request = axum::http::Request::builder().uri(path);
        if let Some(key) = key {
            request = request.header("authorization", format!("Bearer {key}"));
        }
        let response = router
            .clone()
            .oneshot(request.body(Body::empty()).unwrap())
            .await
            .unwrap();
        let status = response.status();
        assert_eq!(
            response.headers()["content-type"],
            "application/json",
            "{path}"
        );
        let bytes = response.into_body().collect().await.unwrap().to_bytes();
        assert!(bytes.ends_with(b"}\n"), "{path}");
        (status, serde_json::from_slice(&bytes).unwrap())
    }

    /// An app over the fake cluster of `tests/fake-flare`: three saved groups sharing two
    /// nodes, none running. Its metrics stream is supervised as in the server.
    fn cluster_app(name: &str, extra: &[(&str, &str)], pre_start: &[&str]) -> (Router, String) {
        let directory =
            std::env::temp_dir().join(format!("chaldea-control-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&directory);
        let mut keys = Keys::open(&directory).unwrap();
        let secret = keys.create("aurora").unwrap();
        let mut environment = vec![
            (
                "FAKE_FLARE_STATE".to_owned(),
                directory.join("cluster").display().to_string(),
            ),
            ("FAKE_FLARE_PERIOD".to_owned(), "0.1".to_owned()),
            ("FAKE_FLARE_LOAD".to_owned(), "0.4".to_owned()),
        ];
        environment.extend(
            extra
                .iter()
                .map(|(k, v)| ((*k).to_owned(), (*v).to_owned())),
        );
        let flare = Flare::cli(
            PathBuf::from(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fake-flare")),
            Some("sparks".into()),
            environment,
        );
        let config = Config {
            pre_start: pre_start.iter().map(|word| (*word).to_owned()).collect(),
            start_timeout_seconds: 20,
            ..Config::default()
        };
        let store = Arc::new(Store::new());
        tokio::spawn(crate::metrics::supervise(flare.clone(), store.clone()));
        let app = App::new(config, flare, store, keys, None, directory.join("state"));
        (router(Arc::new(app)), secret)
    }

    async fn post_json(router: &Router, path: &str, key: &str, body: &str) -> (StatusCode, Value) {
        let request = axum::http::Request::builder()
            .method("POST")
            .uri(path)
            .header("authorization", format!("Bearer {key}"))
            .body(Body::from(body.to_owned()))
            .unwrap();
        let response = router.clone().oneshot(request).await.unwrap();
        let status = response.status();
        let bytes = response.into_body().collect().await.unwrap().to_bytes();
        (status, serde_json::from_slice(&bytes).unwrap())
    }

    /// The operation once it is no longer running.
    async fn finished(router: &Router, key: &str) -> Value {
        for _ in 0..200 {
            let (_, body) = get_json(router, "/api/operation", Some(key)).await;
            if body["operation"]["state"] != "running" {
                return body["operation"].clone();
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        panic!("the operation did not finish");
    }

    async fn states(router: &Router, key: &str) -> Vec<(String, String)> {
        let (_, body) = get_json(router, "/api/groups", Some(key)).await;
        body["groups"]
            .as_array()
            .unwrap()
            .iter()
            .map(|group| {
                (
                    group["name"].as_str().unwrap().to_owned(),
                    group["state"].as_str().unwrap().to_owned(),
                )
            })
            .collect()
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_group_is_started_switched_and_stopped() {
        let (router, key) = cluster_app("flow", &[], &[]);
        let (_, body) = get_json(&router, "/api/operation", Some(&key)).await;
        assert_eq!(body["operation"], Value::Null);

        let (status, body) = post_json(&router, "/api/groups/glm53f/start", &key, "").await;
        assert_eq!(status, StatusCode::ACCEPTED, "{body}");
        assert_eq!(body["operation"]["kind"], "start");
        assert_eq!(body["operation"]["state"], "running");
        assert_eq!(body["operation"]["requested_by"], "aurora");
        // A second request while it runs is refused immediately as busy, without re-listing.
        let (status, body) = post_json(&router, "/api/groups/mimo26f/start", &key, "").await;
        assert_eq!(status, StatusCode::CONFLICT);
        assert_eq!(body["error"], "another operation is running", "{body}");
        let operation = finished(&router, &key).await;
        assert_eq!(operation["state"], "succeeded", "{operation}");
        assert_eq!(operation["phase"], "serving");
        assert_eq!(operation["launch"], "glm53f-20260101T000000Z-0001");
        let log = operation["log"].as_array().unwrap();
        assert_eq!(log[0], "$ flare orbit run --name glm53f --detach");
        assert!(
            log.iter()
                .any(|line| line.as_str().unwrap().contains("started; once loaded"))
        );
        let (_, body) = get_json(&router, "/api/groups", Some(&key)).await;
        assert_eq!(body["groups"][2]["launch"]["serving"], true);
        assert_eq!(body["groups"][2]["launch"]["active"], 0);
        assert_eq!(body["operation"]["id"], 1);

        // Starting another group does not stop this one; switching does.
        let (status, body) = post_json(&router, "/api/groups/mimo26f/start", &key, "").await;
        assert_eq!(status, StatusCode::CONFLICT);
        assert_eq!(body["holders"], json!(["glm53f"]));
        let (status, body) = post_json(&router, "/api/groups/glm53f/start", &key, "").await;
        assert_eq!(status, StatusCode::CONFLICT);
        assert_eq!(body["error"], "group glm53f is already running");
        let (status, body) = post_json(&router, "/api/switch", &key, r#"{"to":"mimo26f"}"#).await;
        assert_eq!(status, StatusCode::ACCEPTED, "{body}");
        assert_eq!(body["operation"]["stops"], json!(["glm53f"]));
        assert_eq!(body["operation"]["phase"], "stopping");
        let operation = finished(&router, &key).await;
        assert_eq!(operation["state"], "succeeded", "{operation}");
        assert_eq!(operation["launch"], "mimo26f-20260101T000000Z-0002");
        assert_eq!(
            states(&router, &key).await,
            [
                ("mimo26f", "running"),
                ("dsv4f", "stopped"),
                ("glm53f", "stopped")
            ]
            .map(|(name, state)| (name.to_owned(), state.to_owned()))
        );

        let (status, _) = post_json(&router, "/api/groups/mimo26f/stop", &key, "").await;
        assert_eq!(status, StatusCode::ACCEPTED);
        let operation = finished(&router, &key).await;
        assert_eq!(operation["state"], "succeeded", "{operation}");
        assert_eq!(operation["phase"], "stopped");
        let (status, body) = post_json(&router, "/api/groups/mimo26f/stop", &key, "").await;
        assert_eq!(status, StatusCode::CONFLICT);
        assert_eq!(body["error"], "group mimo26f is not running");

        let (status, body) = post_json(&router, "/api/groups/absent/start", &key, "").await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_eq!(body["error"], "no saved group named absent");
        let (status, _) = post_json(&router, "/api/switch", &key, r#"{"group":"x"}"#).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_launch_that_exits_fails_the_start_with_its_output() {
        let (router, key) = cluster_app("fail", &[("FAKE_FLARE_FAIL", "dsv4f")], &[]);
        let (status, _) = post_json(&router, "/api/groups/dsv4f/start", &key, "").await;
        assert_eq!(status, StatusCode::ACCEPTED);
        let operation = finished(&router, &key).await;
        assert_eq!(operation["state"], "failed", "{operation}");
        assert_eq!(operation["phase"], "loading");
        assert_eq!(
            operation["error"],
            "launch dsv4f-20260101T000000Z-0001 exited with status 1 before serving"
        );
        let log: Vec<&str> = operation["log"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(Value::as_str)
            .collect();
        assert!(
            log.contains(&"[rank 0 spark-0] [  FAILED  ] Load weights.  0.1s"),
            "{log:?}"
        );
        // Nothing is restarted: the group is stopped and the failed launch is retained.
        let (_, body) = get_json(&router, "/api/groups", Some(&key)).await;
        assert_eq!(body["groups"][1]["state"], "stopped");
        assert_eq!(body["retained"][0]["exit"], 1);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_busy_group_is_stopped_only_with_force() {
        let (router, key) = cluster_app("busy", &[("FAKE_FLARE_ACTIVE", "3")], &[]);
        post_json(&router, "/api/groups/glm53f/start", &key, "").await;
        assert_eq!(finished(&router, &key).await["state"], "succeeded");
        // The serving group reports three requests in progress.
        tokio::time::sleep(Duration::from_millis(300)).await;
        let (status, body) = post_json(&router, "/api/groups/glm53f/stop", &key, "").await;
        assert_eq!(status, StatusCode::CONFLICT, "{body}");
        assert_eq!(
            body["busy"],
            json!({"group": "glm53f", "active": 3, "pending": 0})
        );
        let (status, body) = post_json(&router, "/api/switch", &key, r#"{"to":"dsv4f"}"#).await;
        assert_eq!(status, StatusCode::CONFLICT, "{body}");
        assert_eq!(body["busy"]["group"], "glm53f");
        let (status, body) = post_json(
            &router,
            "/api/groups/glm53f/stop",
            &key,
            r#"{"force":true}"#,
        )
        .await;
        assert_eq!(status, StatusCode::ACCEPTED, "{body}");
        assert_eq!(finished(&router, &key).await["state"], "succeeded");
        let (status, _) = post_json(&router, "/api/groups/glm53f/stop", &key, "{force}").await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn the_pre_start_command_runs_before_the_start_and_may_fail() {
        let script = "echo purged for $CHALDEA_GROUP on $CHALDEA_NODES; exit 3";
        let (router, key) = cluster_app("hook", &[], &["sh", "-c", script]);
        post_json(&router, "/api/groups/glm53f/start", &key, "").await;
        let operation = finished(&router, &key).await;
        assert_eq!(operation["state"], "succeeded", "{operation}");
        let log: Vec<&str> = operation["log"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(Value::as_str)
            .collect();
        assert_eq!(log[0], format!("$ sh -c {script}"));
        assert_eq!(log[1], "purged for glm53f on spark-0 spark-1");
        assert_eq!(
            log[2],
            "the pre-start command failed (exit status: 3); starting anyway"
        );
        assert_eq!(log[3], "$ flare orbit run --name glm53f --detach");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn the_log_stream_follows_one_launch() {
        let (router, key) = cluster_app("logs", &[], &[]);
        let (status, body) = get_json(&router, "/api/groups/glm53f/logs", Some(&key)).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_eq!(
            body["error"],
            "group glm53f is not running; name a retained launch"
        );
        post_json(&router, "/api/groups/glm53f/start", &key, "").await;
        assert_eq!(finished(&router, &key).await["state"], "succeeded");

        let request = axum::http::Request::builder()
            .uri("/api/groups/glm53f/logs")
            .header("authorization", format!("Bearer {key}"))
            .body(Body::empty())
            .unwrap();
        let response = router.clone().oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let mut body = response.into_body();
        let mut text = String::new();
        // The launch keeps running, so the stream stays open: read until the server line.
        while !text.contains("Start server") {
            let frame = tokio::time::timeout(Duration::from_secs(10), body.frame())
                .await
                .expect("a log event")
                .expect("an open stream")
                .unwrap();
            text.push_str(std::str::from_utf8(frame.data_ref().unwrap()).unwrap());
        }
        assert!(text.starts_with("event: line\ndata: [rank 0 spark-0] [ PENDING  ] Verify core."));
        drop(body);

        let (status, body) =
            get_json(&router, "/api/groups/glm53f/logs?launch=--help", Some(&key)).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_eq!(body["error"], "group glm53f has no launch --help");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn logs_open_immediately_while_a_launch_is_loading() {
        // Keep the launch in `loading` longer than LS_TTL (2s) so we verify the listing cache is
        // invalidated as soon as `operation.launch` appears.
        let (router, key) = cluster_app("loading-logs", &[("FAKE_FLARE_LOAD", "3.0")], &[]);
        let (status, _) = post_json(&router, "/api/groups/glm53f/start", &key, "").await;
        assert_eq!(status, StatusCode::ACCEPTED);

        let launch = {
            let mut found = None;
            for _ in 0..100 {
                let (_, body) = get_json(&router, "/api/operation", Some(&key)).await;
                if let Some(id) = body["operation"]["launch"].as_str() {
                    assert_eq!(body["operation"]["phase"], "loading");
                    found = Some(id.to_owned());
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            found.expect("operation.launch to be populated during loading")
        };

        let request = axum::http::Request::builder()
            .uri(format!("/api/groups/glm53f/logs?launch={launch}"))
            .header("authorization", format!("Bearer {key}"))
            .body(Body::empty())
            .unwrap();
        let response = router.clone().oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let mut body = response.into_body();
        let frame = tokio::time::timeout(Duration::from_secs(5), body.frame())
            .await
            .expect("a log event")
            .expect("an open stream")
            .unwrap();
        let text = std::str::from_utf8(frame.data_ref().unwrap()).unwrap();
        assert!(text.contains("Verify core."), "{text}");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn pre_start_timeout_cleans_up_and_continues() {
        let directory =
            std::env::temp_dir().join(format!("chaldea-control-timeout-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&directory);
        let mut keys = Keys::open(&directory).unwrap();
        let secret = keys.create("aurora").unwrap();
        let flare = Flare::cli(
            PathBuf::from(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fake-flare")),
            Some("sparks".into()),
            vec![
                (
                    "FAKE_FLARE_STATE".to_owned(),
                    directory.join("cluster").display().to_string(),
                ),
                ("FAKE_FLARE_PERIOD".to_owned(), "0.1".to_owned()),
                ("FAKE_FLARE_LOAD".to_owned(), "0.3".to_owned()),
            ],
        );
        let config = Config {
            pre_start: vec!["sh".into(), "-c".into(), "echo starting; sleep 30".into()],
            pre_start_timeout_seconds: 1,
            start_timeout_seconds: 20,
            ..Config::default()
        };
        let store = Arc::new(Store::new());
        tokio::spawn(crate::metrics::supervise(flare.clone(), store.clone()));
        let state_dir = directory.join("state");
        let app = App::new(config, flare, store, keys, None, state_dir.clone());
        let router = router(Arc::new(app));

        let (status, _) = post_json(&router, "/api/groups/glm53f/start", &secret, "").await;
        assert_eq!(status, StatusCode::ACCEPTED);
        let operation = finished(&router, &secret).await;
        assert_eq!(operation["state"], "succeeded", "{operation}");
        let log: Vec<&str> = operation["log"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(Value::as_str)
            .collect();
        assert!(
            log.contains(&"the pre-start command did not finish within 1 s; starting anyway"),
            "{log:?}"
        );
        // Audit log was written asynchronously for both requested and finished events.
        let audit = std::fs::read_to_string(state_dir.join("audit.jsonl")).unwrap();
        assert_eq!(audit.lines().count(), 2, "{audit}");
    }

    #[tokio::test]
    async fn health_is_open_and_everything_else_needs_a_key() {
        let (router, key) = app("auth", None);
        let (status, body) = get_json(&router, "/api/health", None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["status"], "ok");
        assert_eq!(body["healthy"], true);
        assert_eq!(body["flare"]["version"], "flare fake");
        assert_eq!(body["metrics_stream"]["samples"], 15);
        let (r_status, r_body) = get_json(&router, "/api/ready", None).await;
        assert_eq!(r_status, StatusCode::OK);
        assert_eq!(r_body["status"], "ok");

        // Degraded instance (no metrics samples, no flare version) reports "degraded" and 503 on /api/ready (CR-1).
        let deg_dir = std::env::temp_dir().join(format!("chaldea-deg-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&deg_dir);
        std::fs::create_dir_all(&deg_dir).unwrap();
        let mut deg_keys = Keys::open(&deg_dir).unwrap();
        let _ = deg_keys.create("ops").unwrap();
        let deg_app = Arc::new(App::new(
            Config::default(),
            Flare::cli(PathBuf::from("/nonexistent/flare"), None, Vec::new()),
            Arc::new(Store::new()),
            deg_keys,
            None,
            deg_dir.join("state"),
        ));
        let deg_router = super::router(deg_app);
        let (h_status, h_body) = get_json(&deg_router, "/api/health", None).await;
        assert_eq!(h_status, StatusCode::OK);
        assert_eq!(h_body["status"], "degraded");
        assert_eq!(h_body["healthy"], false);
        let (rd_status, rd_body) = get_json(&deg_router, "/api/ready", None).await;
        assert_eq!(rd_status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(rd_body["status"], "degraded");

        // Q-3: a transient `flare --version` failure at startup self-heals once flare becomes available.
        let heal_flare = deg_dir.join("transient-flare.sh");
        let heal_store = Arc::new(crate::metrics::tests::recorded());
        let heal_app = Arc::new(App::new(
            Config::default(),
            Flare::cli(heal_flare.clone(), None, Vec::new()),
            heal_store,
            Keys::open(&deg_dir).unwrap(),
            None,
            deg_dir.join("heal-state"),
        ));
        let heal_router = super::router(heal_app.clone());
        let (st1, b1) = get_json(&heal_router, "/api/ready", None).await;
        assert_eq!(st1, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(b1["degraded_reasons"], json!(["flare_unavailable"]));

        // Now materialize the flare script and clear cooldown -> /api/ready self-heals to 200 ok.
        std::fs::write(&heal_flare, "#!/bin/sh\necho 'flare 0.9.9-recovered'\n").unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&heal_flare, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
        heal_app.reset_flare_version_probe_cooldown().await;
        let (st2, b2) = get_json(&heal_router, "/api/ready", None).await;
        assert_eq!(st2, StatusCode::OK);
        assert_eq!(b2["status"], "ok");
        assert_eq!(b2["flare"]["version"], "flare 0.9.9-recovered");
        let _ = std::fs::remove_dir_all(&deg_dir);

        for path in [
            "/api/cluster",
            "/api/groups",
            "/api/metrics",
            "/api/metrics/stream",
        ] {
            let (status, body) = get_json(&router, path, None).await;
            assert_eq!(status, StatusCode::UNAUTHORIZED, "{path}");
            assert_eq!(body["error"], "missing or invalid API key");
            let (status, _) = get_json(&router, path, Some("chu_wrong")).await;
            assert_eq!(status, StatusCode::UNAUTHORIZED, "{path}");
        }
        let (status, _) = get_json(&router, "/api/groups", Some(&key)).await;
        assert_eq!(status, StatusCode::OK);
        let (status, body) = get_json(&router, "/api/nothing", Some(&key)).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_eq!(body["error"], "no such route");
    }

    #[tokio::test]
    async fn key_revocation_takes_effect_asynchronously() {
        let directory =
            std::env::temp_dir().join(format!("chaldea-api-revoke-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&directory);
        let mut keys = Keys::open(&directory).unwrap();
        let secret = keys.create("test").unwrap();
        let flare = Flare::cli(
            PathBuf::from(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fake-flare")),
            Some("sparks".into()),
            Vec::new(),
        );
        let app = Arc::new(App::new(
            Config::default(),
            flare,
            Arc::new(crate::metrics::tests::recorded()),
            keys,
            None,
            directory.join("state"),
        ));
        let router = router(app.clone());
        let (status, _) = get_json(&router, "/api/cluster", Some(&secret)).await;
        assert_eq!(status, StatusCode::OK);

        // Add a new key and revoke the old one via a separate handle (like `chaldea key`).
        let mut cli_keys = Keys::open(&directory).unwrap();
        let added = cli_keys.create("second").unwrap();
        cli_keys.revoke("test").unwrap();
        app.keys.lock().unwrap().clear_modified();

        let (status, _) = get_json(&router, "/api/cluster", Some(&secret)).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        let (status, _) = get_json(&router, "/api/cluster", Some(&added)).await;
        assert_eq!(status, StatusCode::OK);
        let _ = std::fs::remove_dir_all(&directory);
    }

    #[tokio::test]
    async fn groups_list_saved_definitions_with_the_running_launch() {
        let (router, key) = app("groups", Some("192.0.2.11"));
        let (status, body) = get_json(&router, "/api/groups", Some(&key)).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["cluster"], "sparks");
        let groups = body["groups"].as_array().unwrap();
        assert_eq!(groups.len(), 3);
        assert_eq!(groups[0]["name"], "mimo26f");
        assert_eq!(groups[0]["state"], "stopped");
        assert_eq!(groups[0]["launch"], Value::Null);
        assert_eq!(groups[0]["url"], "http://192.0.2.11:7777");
        let glm = &groups[2];
        assert_eq!(glm["state"], "running");
        assert_eq!(glm["model"], "GLM-5.3-Flash");
        assert_eq!(glm["launch"]["id"], "glm53f-20261118T044715Z-6014");
        assert_eq!(glm["launch"]["serving"], true);
        assert_eq!(
            glm["launch"]["ranks"],
            json!([{"node": "spark-0", "rank": 0}, {"node": "spark-1", "rank": 1}])
        );
        assert_eq!(body["retained"], json!([]));
        assert_eq!(body["unreachable"], json!([]));
    }

    #[tokio::test]
    async fn cluster_reports_memory_gpus_and_disk() {
        let (router, key) = app("cluster", None);
        let (status, body) = get_json(&router, "/api/cluster", Some(&key)).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["warning"], Value::Null);
        let node = &body["nodes"][0];
        assert_eq!(node["name"], "spark-0");
        assert_eq!(node["memory_kind"], "unified");
        assert_eq!(node["memory_total"], 130_661_068_800u64);
        assert_eq!(node["disk_free"], 1_395_673_260_032u64);
        assert_eq!(node["gpus"][0]["group"], "glm53f");
        assert_eq!(node["gpus"][0]["temperature"], 60);
    }

    #[tokio::test]
    async fn cores_reports_cached_cores_and_disk_usage() {
        let (router, key) = app("cores", None);
        let (status, body) = get_json(&router, "/api/cores", Some(&key)).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["cluster"], "sparks");
        assert_eq!(body["nodes"][0]["name"], "spark-0");
        assert_eq!(body["nodes"][0]["cache_bytes"], 180_528_123_904u64);
        assert_eq!(body["nodes"][0]["disk_free"], 1_395_673_260_032u64);
        assert_eq!(body["nodes"][0]["cores"].as_array().unwrap().len(), 1);
        assert_eq!(body["nodes"][1]["cache_bytes"], 0);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn start_succeeds_via_one_shot_metrics_when_stream_is_down() {
        let directory =
            std::env::temp_dir().join(format!("chaldea-control-fallback-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&directory);
        let mut keys = Keys::open(&directory).unwrap();
        let secret = keys.create("aurora").unwrap();
        let flare = Flare::cli(
            PathBuf::from(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fake-flare")),
            Some("sparks".into()),
            vec![
                (
                    "FAKE_FLARE_STATE".to_owned(),
                    directory.join("cluster").display().to_string(),
                ),
                ("FAKE_FLARE_LOAD".to_owned(), "0.2".to_owned()),
            ],
        );
        // Intentionally do NOT spawn `metrics::supervise`: `store.alive()` stays false until
        // one-shot `flare orbit metrics` delivers samples.
        let store = Arc::new(Store::new());
        let app = App::new(
            Config {
                start_timeout_seconds: 20,
                ..Config::default()
            },
            flare,
            store,
            keys,
            None,
            directory.join("state"),
        );
        let router = router(Arc::new(app));

        let (status, _) = post_json(&router, "/api/groups/glm53f/start", &secret, "").await;
        assert_eq!(status, StatusCode::ACCEPTED);
        let operation = finished(&router, &secret).await;
        assert_eq!(operation["state"], "succeeded", "{operation}");
        assert_eq!(operation["phase"], "serving");
        let _ = std::fs::remove_dir_all(&directory);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn running_operation_can_be_cancelled() {
        let directory =
            std::env::temp_dir().join(format!("chaldea-control-cancel-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&directory);
        let mut keys = Keys::open(&directory).unwrap();
        let secret = keys.create("aurora").unwrap();
        let flare = Flare::cli(
            PathBuf::from(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fake-flare")),
            Some("sparks".into()),
            vec![
                (
                    "FAKE_FLARE_STATE".to_owned(),
                    directory.join("cluster").display().to_string(),
                ),
                ("FAKE_FLARE_PERIOD".to_owned(), "0.1".to_owned()),
                ("FAKE_FLARE_LOAD".to_owned(), "0.3".to_owned()),
            ],
        );
        let state_dir = directory.join("state");
        let store = Arc::new(Store::new());
        tokio::spawn(crate::metrics::supervise(flare.clone(), store.clone()));
        let app = App::new(
            Config {
                pre_start: vec!["sh".into(), "-c".into(), "sleep 30".into()],
                pre_start_timeout_seconds: 60,
                start_timeout_seconds: 20,
                ..Config::default()
            },
            flare,
            store,
            keys,
            None,
            state_dir.clone(),
        );
        let router = router(Arc::new(app));

        // Cancelling when idle returns 409.
        let (status, _) = post_json(&router, "/api/operation/cancel", &secret, "").await;
        assert_eq!(status, StatusCode::CONFLICT);

        let (status, _) = post_json(&router, "/api/groups/glm53f/start", &secret, "").await;
        assert_eq!(status, StatusCode::ACCEPTED);
        tokio::time::sleep(Duration::from_millis(150)).await;

        let (status, _) = post_json(&router, "/api/operation/cancel", &secret, "").await;
        assert_eq!(status, StatusCode::ACCEPTED);

        let operation = finished(&router, &secret).await;
        assert_eq!(operation["state"], "cancelled", "{operation}");
        assert_eq!(operation["error"], "cancelled by aurora");
        let audit = std::fs::read_to_string(state_dir.join("audit.jsonl")).unwrap();
        assert!(audit.contains("\"event\":\"cancelled\""), "{audit}");
        let _ = std::fs::remove_dir_all(&directory);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn unexpected_exit_records_last_crash_and_notifies() {
        let alerts = Arc::new(Mutex::new(Vec::<(String, String)>::new()));
        let alerts_ref = alerts.clone();
        let ntfy_app = axum::Router::new().route(
            "/alerts",
            axum::routing::post(move |headers: axum::http::HeaderMap, body: String| {
                let alerts_ref = alerts_ref.clone();
                async move {
                    let title = headers
                        .get("title")
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("")
                        .to_owned();
                    alerts_ref.lock().unwrap().push((title, body));
                    "ok"
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let ntfy_addr = listener.local_addr().unwrap();
        let ntfy_server = tokio::spawn(async move {
            let _ = axum::serve(listener, ntfy_app).await;
        });

        let directory = std::env::temp_dir().join(format!("chaldea-crash-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&directory);
        let mut keys = Keys::open(&directory).unwrap();
        let secret = keys.create("aurora").unwrap();
        let flare = Flare::cli(
            PathBuf::from(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fake-flare")),
            Some("sparks".into()),
            Vec::new(),
        );
        let mut config = Config::default();
        config.notify.ntfy_url = Some(format!("http://{ntfy_addr}/alerts"));
        let store = Arc::new(crate::metrics::tests::recorded());
        let app = Arc::new(App::new(
            config,
            flare,
            store.clone(),
            keys,
            None,
            directory.join("state"),
        ));
        let watcher = control::spawn_exit_watcher(app.clone());

        // Simulate rank 0 dying with exit 137 (OOM kill) while no stop/switch operation ran.
        let mut crashed: Value = serde_json::from_str(
            include_str!("../tests/fixtures/metrics-watch.jsonl")
                .lines()
                .last()
                .unwrap(),
        )
        .unwrap();
        crashed["at"] = json!(crashed["at"].as_u64().unwrap() + 1000);
        for node in crashed["nodes"].as_array_mut().unwrap() {
            node["groups"][0]["running"] = json!(false);
            node["groups"][0]["exit"] = json!(137);
            node["groups"][0]["metrics"] = Value::Null;
            node["gpus"][0]["group"] = Value::Null;
        }
        store.ingest(&serde_json::from_value(crashed).unwrap());

        for _ in 0..40 {
            if !alerts.lock().unwrap().is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        let received = alerts.lock().unwrap().clone();
        assert_eq!(received.len(), 1, "{received:?}");
        assert!(received[0].0.contains("glm53f"));
        assert!(received[0].1.contains("137"));

        let router = router(app);
        let (status, body) = get_json(&router, "/api/groups", Some(&secret)).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["last_crash"]["group"], "glm53f");
        assert_eq!(body["last_crash"]["exit"], 137);
        assert_eq!(body["last_crash"]["likely_oom"], true);
        assert!(
            body["last_crash"]["reason"]
                .as_str()
                .unwrap_or("")
                .contains("OOM"),
            "{body}"
        );
        assert!(
            body["last_crash"]["node_memory_free"]["spark-0"].is_u64(),
            "{body}"
        );
        assert!(received[0].0.contains("OOM-killed"), "{received:?}");

        watcher.abort();
        ntfy_server.abort();
        let _ = std::fs::remove_dir_all(&directory);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn busy_group_drains_gracefully_and_stops_once_idle() {
        let directory = std::env::temp_dir().join(format!("chaldea-drain-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&directory);
        let mut keys = Keys::open(&directory).unwrap();
        let secret = keys.create("aurora").unwrap();
        let flare = Flare::cli(
            PathBuf::from(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fake-flare")),
            Some("sparks".into()),
            vec![
                (
                    "FAKE_FLARE_STATE".to_owned(),
                    directory.join("cluster").display().to_string(),
                ),
                ("FAKE_FLARE_PERIOD".to_owned(), "0.1".to_owned()),
                ("FAKE_FLARE_LOAD".to_owned(), "0.1".to_owned()),
            ],
        );
        let state_dir = directory.join("state");
        let store = Arc::new(Store::new());
        let app = Arc::new(App::new(
            Config {
                start_timeout_seconds: 20,
                ..Config::default()
            },
            flare.clone(),
            store.clone(),
            keys,
            None,
            state_dir,
        ));
        let router = router(app.clone());

        // Start glm53f on the fake cluster first.
        let (status, _) = post_json(&router, "/api/groups/glm53f/start", &secret, "").await;
        assert_eq!(status, StatusCode::ACCEPTED);
        let op = finished(&router, &secret).await;
        assert_eq!(op["state"], "succeeded", "{op}");

        // Inject a busy live sample (2 active requests) and keep the stream marked alive.
        let mut busy_sample = flare.metrics_once().await.unwrap();
        for node in &mut busy_sample.nodes {
            for g in &mut node.groups {
                if g.name == "glm53f"
                    && g.rank == 0
                    && let Some(m) = g.metrics.as_mut()
                {
                    g.metrics_at = Some(g.metrics_at.unwrap_or(busy_sample.at) + 1000);
                    m.active = 2;
                    m.pending = 1;
                }
            }
        }
        store.ingest(&busy_sample);

        // Plain stop is refused with 409 busy.
        let (status, body) = post_json(&router, "/api/groups/glm53f/stop", &secret, "{}").await;
        assert_eq!(status, StatusCode::CONFLICT, "{body}");
        assert_eq!(body["busy"]["active"], 2);

        // Drain stop accepts 202 in phase "draining".
        let (status, body) = post_json(
            &router,
            "/api/groups/glm53f/stop",
            &secret,
            r#"{"drain":true,"drain_timeout_seconds":10}"#,
        )
        .await;
        assert_eq!(status, StatusCode::ACCEPTED, "{body}");
        assert_eq!(body["operation"]["phase"], "draining");

        // Clear active/pending requests on the next sample; drain finishes and stops the group.
        tokio::time::sleep(Duration::from_millis(150)).await;
        let mut idle_sample = busy_sample.clone();
        idle_sample.at += 1000;
        for node in &mut idle_sample.nodes {
            for g in &mut node.groups {
                if g.name == "glm53f"
                    && g.rank == 0
                    && let Some(m) = g.metrics.as_mut()
                {
                    g.metrics_at = Some(g.metrics_at.unwrap_or(idle_sample.at) + 1000);
                    m.active = 0;
                    m.pending = 0;
                }
            }
        }
        store.ingest(&idle_sample);

        let op = finished(&router, &secret).await;
        assert_eq!(op["state"], "succeeded", "{op}");
        assert_eq!(op["phase"], "stopped", "{op}");
        let log_joined = op["log"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(Value::as_str)
            .collect::<Vec<_>>()
            .join("\n");
        assert!(log_joined.contains("draining glm53f"), "{log_joined}");
        assert!(log_joined.contains("drained glm53f"), "{log_joined}");

        let _ = std::fs::remove_dir_all(&directory);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn benchmark_runs_astrolabe_and_captures_report_and_discord_card() {
        use std::os::unix::fs::PermissionsExt;
        let directory = std::env::temp_dir().join(format!("chaldea-bench-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&directory);
        std::fs::create_dir_all(&directory).unwrap();
        let fake_astrolabe = directory.join("fake-astrolabe");
        std::fs::write(
            &fake_astrolabe,
            "#!/bin/sh\n\
             if [ \"$1\" = \"--version\" ]; then echo 'astrolabe 0.1.0'; exit 0; fi\n\
             if [ \"$1\" = \"discord\" ]; then echo '## Astrolabe Summary'; echo 'Smoke 15/15'; exit 0; fi\n\
             if [ \"$1\" = \"run\" ]; then\n\
               out=''\n\
               while [ $# -gt 0 ]; do\n\
                 if [ \"$1\" = \"--json\" ]; then shift; out=\"$1\"; fi\n\
                 shift\n\
               done\n\
               echo 'running smoke suite...'\n\
               printf '{\"smoke\":{\"passed\":15,\"total\":15}}' > \"$out\"\n\
               exit 0\n\
             fi\n\
             exit 1\n",
        )
        .unwrap();
        std::fs::set_permissions(&fake_astrolabe, std::fs::Permissions::from_mode(0o755)).unwrap();

        let mut keys = Keys::open(&directory).unwrap();
        let secret = keys.create("aurora").unwrap();
        let flare = Flare::cli(
            PathBuf::from(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fake-flare")),
            Some("sparks".into()),
            Vec::new(),
        );
        let mut config = Config::default();
        config.astrolabe.program = fake_astrolabe;
        let app = App::new(
            config,
            flare,
            Arc::new(crate::metrics::tests::recorded()),
            keys,
            None,
            directory.join("state"),
        );
        let router = router(Arc::new(app));

        let (status, body) = get_json(&router, "/api/benchmark", Some(&secret)).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["available"], true);
        assert_eq!(body["version"], "astrolabe 0.1.0");

        let (status, _) =
            post_json(&router, "/api/benchmark", &secret, r#"{"profile":"bogus"}"#).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);

        let (status, body) = post_json(
            &router,
            "/api/benchmark",
            &secret,
            r#"{"profile":"quick","suites":["smoke"]}"#,
        )
        .await;
        assert_eq!(status, StatusCode::ACCEPTED, "{body}");

        let mut finished_bench = Value::Null;
        for _ in 0..80 {
            let (_, body) = get_json(&router, "/api/benchmark", Some(&secret)).await;
            if body["current"]["state"] != "running" {
                finished_bench = body;
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert_eq!(
            finished_bench["current"]["state"], "succeeded",
            "{finished_bench}"
        );
        assert_eq!(finished_bench["current"]["report"]["smoke"]["passed"], 15);
        assert!(
            finished_bench["current"]["discord_card"]
                .as_str()
                .unwrap()
                .contains("Smoke 15/15")
        );
        assert_eq!(finished_bench["history"].as_array().unwrap().len(), 1);
        let _ = std::fs::remove_dir_all(&directory);
    }

    #[tokio::test]
    async fn comfy_routes_return_404_when_unconfigured() {
        let (router, key) = app("no-comfy", None);
        let (status, _) = get_json(&router, "/api/comfy", Some(&key)).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        let (status, _) = post_json(&router, "/api/full/start", &key, "").await;
        assert_eq!(status, StatusCode::NOT_FOUND);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn comfy_and_full_operations_enforce_order_busy_warnings_and_logs() {
        use std::os::unix::fs::PermissionsExt;
        use std::sync::atomic::{AtomicUsize, Ordering};

        let directory = std::env::temp_dir().join(format!("chaldea-comfy-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&directory);
        std::fs::create_dir_all(&directory).unwrap();
        let running_flag = directory.join("comfy.running");
        let comfy_log = directory.join("comfyui.log");
        let fake_comfy = directory.join("fake-comfy");
        std::fs::write(
            &fake_comfy,
            format!(
                "#!/bin/sh\n\
                 if [ \"$1\" = \"start\" ]; then\n\
                   touch \"{}\"\n\
                   echo 'ComfyUI started on :7676' >> \"{}\"\n\
                   echo 'comfy started'\n\
                   exit 0\n\
                 fi\n\
                 if [ \"$1\" = \"stop\" ]; then\n\
                   rm -f \"{}\"\n\
                   echo 'comfy stopped'\n\
                   exit 0\n\
                 fi\n\
                 exit 1\n",
                running_flag.display(),
                comfy_log.display(),
                running_flag.display()
            ),
        )
        .unwrap();
        std::fs::set_permissions(&fake_comfy, std::fs::Permissions::from_mode(0o755)).unwrap();

        let busy_jobs = Arc::new(AtomicUsize::new(0));
        let flag_stats = running_flag.clone();
        let flag_queue = running_flag.clone();
        let jobs_ref = busy_jobs.clone();
        let mock_comfy = axum::Router::new()
            .route(
                "/system_stats",
                axum::routing::get(move || {
                    let flag = flag_stats.clone();
                    async move {
                        if flag.exists() {
                            (
                                StatusCode::OK,
                                r#"{"system":{"comfyui_version":"0.3.21","ram_total":130000000000,"ram_free":15000000000},"devices":[{"vram_total":130000000000,"vram_free":15000000000}]}"#,
                            )
                        } else {
                            (StatusCode::SERVICE_UNAVAILABLE, "{}")
                        }
                    }
                }),
            )
            .route(
                "/queue",
                axum::routing::get(move || {
                    let flag = flag_queue.clone();
                    let jobs = jobs_ref.clone();
                    async move {
                        if !flag.exists() {
                            return (StatusCode::SERVICE_UNAVAILABLE, "{}".to_owned());
                        }
                        let n = jobs.load(Ordering::Relaxed);
                        let items: Vec<Value> = (0..n).map(|i| json!([i])).collect();
                        (
                            StatusCode::OK,
                            json!({"queue_running": items, "queue_pending": []}).to_string(),
                        )
                    }
                }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let comfy_addr = listener.local_addr().unwrap();
        let comfy_server = tokio::spawn(async move {
            let _ = axum::serve(listener, mock_comfy).await;
        });

        let mut keys = Keys::open(&directory).unwrap();
        let secret = keys.create("aurora").unwrap();
        let flare = Flare::cli(
            PathBuf::from(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fake-flare")),
            Some("sparks".into()),
            vec![
                (
                    "FAKE_FLARE_STATE".to_owned(),
                    directory.join("cluster").display().to_string(),
                ),
                ("FAKE_FLARE_PERIOD".to_owned(), "0.1".to_owned()),
                ("FAKE_FLARE_LOAD".to_owned(), "0.2".to_owned()),
            ],
        );
        let comfy_cfg = crate::config::ComfyConfig {
            url: format!("http://{comfy_addr}"),
            start: vec![fake_comfy.display().to_string(), "start".into()],
            stop: vec![fake_comfy.display().to_string(), "stop".into()],
            log: Some(comfy_log.clone()),
            default_group: Some("glm53f".into()),
            start_timeout_seconds: 15,
            stop_timeout_seconds: 15,
            ..crate::config::ComfyConfig::default()
        };
        let config = Config {
            start_timeout_seconds: 20,
            comfy: Some(comfy_cfg),
            ..Config::default()
        };
        let store = Arc::new(Store::new());
        tokio::spawn(crate::metrics::supervise(flare.clone(), store.clone()));
        let app = App::new(config, flare, store, keys, None, directory.join("state"));
        let router = router(Arc::new(app));

        // 1. Full start using default_group (`glm53f`): Flare first, then ComfyUI.
        let (status, _) = post_json(&router, "/api/full/start", &secret, "").await;
        assert_eq!(status, StatusCode::ACCEPTED);
        let op = finished(&router, &secret).await;
        assert_eq!(op["state"], "succeeded", "{op}");
        assert_eq!(op["phase"], "ready");
        let log: Vec<&str> = op["log"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(Value::as_str)
            .collect();
        let flare_pos = log
            .iter()
            .position(|l| l.contains("flare orbit run --name glm53f"))
            .unwrap();
        let comfy_pos = log
            .iter()
            .position(|l| l.contains("fake-comfy start"))
            .unwrap();
        assert!(
            flare_pos < comfy_pos,
            "Flare must start before ComfyUI: {log:?}"
        );

        // 2. GET /api/comfy and GET /api/comfy/logs both work.
        let (status, body) = get_json(&router, "/api/comfy", Some(&secret)).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["state"], "ready");
        assert_eq!(body["version"], "0.3.21");

        let log_req = axum::http::Request::builder()
            .uri("/api/comfy/logs")
            .header("authorization", format!("Bearer {secret}"))
            .body(Body::empty())
            .unwrap();
        let log_resp = router.clone().oneshot(log_req).await.unwrap();
        assert_eq!(log_resp.status(), StatusCode::OK);
        let mut log_body = log_resp.into_body();
        let frame = tokio::time::timeout(Duration::from_secs(3), log_body.frame())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let text = std::str::from_utf8(frame.data_ref().unwrap()).unwrap();
        assert!(text.contains("ComfyUI started on :7676"), "{text}");
        drop(log_body);

        // 3. Plain Flare switch while ComfyUI runs succeeds with a KV-cache warning.
        let (status, body) =
            post_json(&router, "/api/switch", &secret, r#"{"to":"mimo26f"}"#).await;
        assert_eq!(status, StatusCode::ACCEPTED, "{body}");
        assert!(
            body["warning"]
                .as_str()
                .unwrap_or("")
                .contains("ComfyUI is running"),
            "{body}"
        );
        assert_eq!(finished(&router, &secret).await["state"], "succeeded");

        // 4. Busy check blocks both /api/comfy/stop and /api/full/stop unless forced.
        busy_jobs.store(2, Ordering::Relaxed);
        let (status, body) = post_json(&router, "/api/comfy/stop", &secret, "").await;
        assert_eq!(status, StatusCode::CONFLICT, "{body}");
        assert_eq!(body["busy"]["service"], "comfy");
        assert_eq!(body["busy"]["running"], 2);
        let (status, body) = post_json(&router, "/api/full/stop", &secret, "").await;
        assert_eq!(status, StatusCode::CONFLICT, "{body}");
        assert_eq!(body["busy"]["service"], "comfy");

        // 5. Forced full stop stops ComfyUI FIRST, then Flare.
        let (status, _) = post_json(&router, "/api/full/stop", &secret, r#"{"force":true}"#).await;
        assert_eq!(status, StatusCode::ACCEPTED);
        let op = finished(&router, &secret).await;
        assert_eq!(op["state"], "succeeded", "{op}");
        let log: Vec<&str> = op["log"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(Value::as_str)
            .collect();
        let comfy_stop_pos = log
            .iter()
            .position(|l| l.contains("fake-comfy stop"))
            .unwrap();
        let flare_stop_pos = log
            .iter()
            .position(|l| l.contains("flare orbit stop mimo26f"))
            .unwrap();
        assert!(
            comfy_stop_pos < flare_stop_pos,
            "ComfyUI must stop before Flare: {log:?}"
        );

        // 6. Full restart brings both back cleanly.
        busy_jobs.store(0, Ordering::Relaxed);
        let (status, _) = post_json(
            &router,
            "/api/full/restart",
            &secret,
            r#"{"group":"glm53f"}"#,
        )
        .await;
        assert_eq!(status, StatusCode::ACCEPTED);
        let op = finished(&router, &secret).await;
        assert_eq!(op["state"], "succeeded", "{op}");
        assert_eq!(op["phase"], "ready");

        comfy_server.abort();
        let _ = std::fs::remove_dir_all(&directory);
    }

    #[tokio::test]
    async fn metrics_return_the_requested_window() {
        let (router, key) = app("metrics", None);
        let (_, body) = get_json(&router, "/api/metrics?window=5&group=glm53f", Some(&key)).await;
        assert_eq!(body["window_seconds"], 5);
        let group = &body["groups"]["glm53f"];
        // The window counts back from the controller's clock at the last sample; rank zero's
        // metrics were read half a second before it, so five of its reads fall inside.
        assert_eq!(group["series"]["at"].as_array().unwrap().len(), 5);
        assert_eq!(
            body["nodes"]["spark-0"]["series"]["at"]
                .as_array()
                .unwrap()
                .len(),
            6
        );
        assert!(group["peaks"]["generation_tps"]["value"].as_f64().unwrap() > 0.0);
        let (_, body) = get_json(&router, "/api/metrics?window=999999", Some(&key)).await;
        assert_eq!(body["window_seconds"], 3600);
        let (_, body) = get_json(&router, "/api/metrics?group=absent", Some(&key)).await;
        assert_eq!(body["groups"], json!({}));
        assert!(body["nodes"]["spark-1"]["series"]["at"].is_array());
    }

    #[test]
    fn a_public_host_replaces_the_node_name_in_urls() {
        assert_eq!(
            with_host("http://spark-0:7777", "192.0.2.11"),
            "http://192.0.2.11:7777"
        );
        assert_eq!(
            with_host("http://[::1]:8000", "sparks.lan"),
            "http://sparks.lan:8000"
        );
        assert_eq!(with_host("http://spark-0", "a"), "http://a");
        assert_eq!(with_host("spark-0", "a"), "spark-0");
    }

    #[tokio::test]
    async fn tools_endpoint_probes_builtin_and_custom_entries() {
        use std::os::unix::fs::PermissionsExt;

        let dir = std::env::temp_dir().join(format!("chaldea-tools-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let fake_tool = dir.join("my-tool");
        std::fs::write(&fake_tool, "#!/bin/sh\necho 'my-tool 1.2.3'\n").unwrap();
        std::fs::set_permissions(&fake_tool, std::fs::Permissions::from_mode(0o755)).unwrap();

        let mut keys = Keys::open(&dir).unwrap();
        let secret = keys.create("aurora").unwrap();
        let flare = Flare::cli(
            PathBuf::from(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fake-flare")),
            Some("sparks".into()),
            Vec::new(),
        );
        let config = Config {
            tools: vec![
                crate::config::ToolEntry {
                    name: "corona".into(),
                    program: None,
                    version_args: None,
                    description: None,
                    check: None,
                    repo: None,
                    package: None,
                    install_hint: None,
                    enabled: Some(false),
                },
                crate::config::ToolEntry {
                    name: "my-tool".into(),
                    program: Some(fake_tool),
                    version_args: Some(vec!["--version".into()]),
                    description: Some("Custom test tool".into()),
                    check: Some(crate::config::ToolCheckKind::None),
                    repo: None,
                    package: None,
                    install_hint: None,
                    enabled: None,
                },
            ],
            ..Config::default()
        };
        let app = Arc::new(App::new(
            config,
            flare,
            Arc::new(Store::new()),
            keys,
            None,
            dir.join("state"),
        ));
        let router = router(app);

        let (status, body) = get_json(&router, "/api/tools", Some(&secret)).await;
        assert_eq!(status, StatusCode::OK);
        let list = body["tools"].as_array().unwrap();
        assert!(!list.iter().any(|t| t["name"] == "corona"));
        let mine = list.iter().find(|t| t["name"] == "my-tool").unwrap();
        assert_eq!(mine["installed"], true);
        assert_eq!(mine["version"], "my-tool 1.2.3");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn maintenance_pauses_at_reboot_gate_and_reboots_only_after_confirm() {
        use std::os::unix::fs::PermissionsExt;

        let dir = std::env::temp_dir().join(format!("chaldea-maint-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let reboot_flag = dir.join("rebooted.flag");
        let fake_helper = dir.join("fake-spark-update");
        std::fs::write(
            &fake_helper,
            format!(
                "#!/bin/sh\n\
                 if [ \"$1\" = \"upgrade\" ]; then\n\
                   echo 'apt-get update ok'\n\
                   echo 'fwupdmgr upgrade ok'\n\
                   echo 'REBOOT_REQUIRED=1'\n\
                   exit 0\n\
                 fi\n\
                 if [ \"$1\" = \"reboot\" ]; then\n\
                   touch \"{}\"\n\
                   echo 'reboot scheduled'\n\
                   exit 0\n\
                 fi\n\
                 exit 2\n",
                reboot_flag.display()
            ),
        )
        .unwrap();
        std::fs::set_permissions(&fake_helper, std::fs::Permissions::from_mode(0o755)).unwrap();

        let mut keys = Keys::open(&dir).unwrap();
        let secret = keys.create("aurora").unwrap();
        let flare = Flare::cli(
            PathBuf::from(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fake-flare")),
            Some("sparks".into()),
            Vec::new(),
        );
        let local_node = crate::sys::hostname_short();
        let mut config = Config::default();
        config.maintenance.upgrade_cmd = vec![fake_helper.display().to_string(), "upgrade".into()];
        config.maintenance.reboot_cmd = vec![fake_helper.display().to_string(), "reboot".into()];
        config.maintenance.nodes = vec![local_node.clone()];

        // Store with a serving model verifies busy refusal unless `force=true`.
        let store = Arc::new(crate::metrics::tests::recorded());
        let app = Arc::new(App::new(
            config,
            flare,
            store,
            keys,
            None,
            dir.join("state"),
        ));
        let router = router(app);

        let (status, _) = post_json(&router, "/api/maintenance/update", &secret, "{}").await;
        assert_eq!(status, StatusCode::CONFLICT);

        let (status, body) = post_json(
            &router,
            "/api/maintenance/update",
            &secret,
            r#"{"force":true}"#,
        )
        .await;
        assert_eq!(status, StatusCode::ACCEPTED, "{body}");

        let mut job = Value::Null;
        for _ in 0..80 {
            let (_, body) = get_json(&router, "/api/maintenance", Some(&secret)).await;
            if body["job"]["state"] == "awaiting_reboot" {
                job = body["job"].clone();
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert_eq!(job["state"], "awaiting_reboot", "{job}");
        assert_eq!(job["any_needs_reboot"], true);
        assert_eq!(job["nodes"][&local_node]["status"], "upgraded");
        assert!(
            !reboot_flag.exists(),
            "upgrade must never reboot without explicit confirmation"
        );

        // Explicitly confirm reboot.
        let (status, body) = post_json(
            &router,
            "/api/maintenance/reboot",
            &secret,
            r#"{"force":true}"#,
        )
        .await;
        assert_eq!(status, StatusCode::ACCEPTED, "{body}");

        for _ in 0..80 {
            let (_, body) = get_json(&router, "/api/maintenance", Some(&secret)).await;
            if body["job"]["state"] == "succeeded" {
                job = body["job"].clone();
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert_eq!(job["state"], "succeeded", "{job}");
        assert_eq!(job["nodes"][&local_node]["status"], "rebooted");
        assert!(reboot_flag.exists());

        // Dismiss path check: start another update and dismiss without rebooting.
        let (status, _) = post_json(
            &router,
            "/api/maintenance/update",
            &secret,
            r#"{"force":true}"#,
        )
        .await;
        assert_eq!(status, StatusCode::ACCEPTED);
        for _ in 0..80 {
            let (_, body) = get_json(&router, "/api/maintenance", Some(&secret)).await;
            if body["job"]["state"] == "awaiting_reboot" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        let (status, body) = post_json(&router, "/api/maintenance/dismiss", &secret, "").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["job"]["state"], "completed_no_reboot");

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn catalog_diffs_forks_tracks_local_revisions_downloads_and_deletes_safely() {
        use std::os::unix::fs::PermissionsExt;

        let dir = std::env::temp_dir().join(format!("chaldea-catalog-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let models_dir = dir.join("models");
        let main_repo = dir.join("recipes-main");
        let fork_repo = dir.join("recipes-fork");
        std::fs::create_dir_all(&models_dir).unwrap();
        std::fs::create_dir_all(main_repo.join("hyperflare_recipes/recipes/glm53")).unwrap();
        std::fs::create_dir_all(fork_repo.join("hyperflare_recipes/recipes/glm53")).unwrap();
        std::fs::create_dir_all(fork_repo.join("hyperflare_recipes/recipes/custom_exp")).unwrap();

        std::fs::write(
            main_repo.join("hyperflare_recipes/recipes/glm53/recipe.py"),
            r#"
RECIPE = Recipe(
    name="glm53",
    served_model_name="GLM-5.3-Flash",
    checkpoints=(
        Checkpoint(
            alias="glm-5.3-flash",
            repository="nvidia/GLM-5.3-Flash-FP4-Local",
            revision="1111111111111111111111111111111111111111",
            stored_bytes=1024,
            device_bytes=1024,
        ),
    ),
    context=1048576,
    ranks={1: _c(), 2: _c(), 4: _c()},
)
"#,
        )
        .unwrap();
        // Fork overrides glm53 revision AND adds a brand-new recipe.
        std::fs::write(
            fork_repo.join("hyperflare_recipes/recipes/glm53/recipe.py"),
            r#"
RECIPE = Recipe(
    name="glm53",
    served_model_name="GLM-5.3-Flash",
    checkpoints=(
        Checkpoint(
            alias="glm-5.3-flash",
            repository="nvidia/GLM-5.3-Flash-FP4-Local",
            revision="2222222222222222222222222222222222222222",
            stored_bytes=1024,
            device_bytes=1024,
        ),
    ),
    context=1048576,
    ranks={2: _c(), 4: _c()},
)
"#,
        )
        .unwrap();
        std::fs::write(
            fork_repo.join("hyperflare_recipes/recipes/custom_exp/recipe.py"),
            r#"
RECIPE = Recipe(
    name="custom_exp",
    served_model_name="Custom-Exp",
    checkpoints=(
        Checkpoint(
            alias="custom-exp",
            repository="myorg/Custom-Exp-NVFP4",
            revision="3333333333333333333333333333333333333333",
            stored_bytes=2048,
            device_bytes=2048,
        ),
    ),
    context=262144,
    ranks={1: _c(), 2: _c()},
)
"#,
        )
        .unwrap();

        // Fake `hf` CLI that writes a dummy file into `--local-dir`.
        let fake_hf = dir.join("fake-hf");
        std::fs::write(
            &fake_hf,
            "#!/bin/sh\n\
             # hf download REPO --revision REV --local-dir DIR\n\
             echo \"downloading $2 @ $4 into $6\"\n\
             mkdir -p \"$6\"\n\
             echo '{\"arch\":\"glm\"}' > \"$6/config.json\"\n\
             exit 0\n",
        )
        .unwrap();
        std::fs::set_permissions(&fake_hf, std::fs::Permissions::from_mode(0o755)).unwrap();

        let mut keys = Keys::open(&dir).unwrap();
        let secret = keys.create("aurora").unwrap();
        let flare = Flare::cli(
            PathBuf::from(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fake-flare")),
            Some("sparks".into()),
            Vec::new(),
        );
        let mut config = Config::default();
        let cores_dir = dir.join("local-cores");
        std::fs::create_dir_all(&cores_dir).unwrap();
        config.catalog.models_dir = models_dir.clone();
        config.catalog.cores_dir = Some(cores_dir.clone());
        config.catalog.hf_program = fake_hf;
        config.catalog.recipes = vec![
            crate::config::RecipeSourceConfig {
                name: "main".into(),
                repo: None,
                branch: "main".into(),
                local_path: Some(main_repo),
            },
            crate::config::RecipeSourceConfig {
                name: "my-fork".into(),
                repo: None,
                branch: "main".into(),
                local_path: Some(fork_repo),
            },
        ];

        let app = Arc::new(App::new(
            config,
            flare,
            Arc::new(Store::new()),
            keys,
            None,
            dir.join("state"),
        ));
        let router = router(app);

        let (status, cat) =
            get_json(&router, "/api/catalog/recipes?refresh=1", Some(&secret)).await;
        assert_eq!(status, StatusCode::OK);
        let recipes = cat["recipes"].as_array().unwrap();
        assert_eq!(recipes.len(), 3, "{cat}");
        let main_glm = recipes
            .iter()
            .find(|r| r["source_kind"] == "main" && r["alias"] == "glm-5.3-flash")
            .unwrap();
        assert_eq!(main_glm["local_status"], "not_downloaded");
        assert!(
            main_glm["hf_command"]
                .as_str()
                .unwrap()
                .contains("hf download nvidia/GLM-5.3-Flash-FP4-Local --revision 1111111111111111111111111111111111111111 --local-dir")
        );
        let fork_glm = recipes
            .iter()
            .find(|r| r["source_kind"] == "fork_override" && r["alias"] == "glm-5.3-flash")
            .unwrap();
        assert_eq!(fork_glm["source_name"], "my-fork");
        assert_eq!(
            fork_glm["overrides_revision"],
            "1111111111111111111111111111111111111111"
        );
        let fork_custom = recipes
            .iter()
            .find(|r| r["source_kind"] == "fork_new" && r["alias"] == "custom-exp")
            .unwrap();
        assert_eq!(fork_custom["source_name"], "my-fork");

        // Download the main revision via POST /api/downloads.
        let (status, dl) = post_json(
            &router,
            "/api/downloads",
            &secret,
            r#"{"repository":"nvidia/GLM-5.3-Flash-FP4-Local","revision":"1111111111111111111111111111111111111111","source":"main"}"#,
        )
        .await;
        assert_eq!(status, StatusCode::ACCEPTED, "{dl}");

        for _ in 0..80 {
            let (_, st) = get_json(&router, "/api/downloads", Some(&secret)).await;
            if st["current"]["state"] == "succeeded" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }

        // Catalog now sees main as `up_to_date` and fork_override as `update_available`!
        let (_, cat2) = get_json(&router, "/api/catalog/recipes", Some(&secret)).await;
        let r2 = cat2["recipes"].as_array().unwrap();
        let main2 = r2
            .iter()
            .find(|r| r["source_kind"] == "main" && r["alias"] == "glm-5.3-flash")
            .unwrap();
        let fork2 = r2
            .iter()
            .find(|r| r["source_kind"] == "fork_override" && r["alias"] == "glm-5.3-flash")
            .unwrap();
        assert_eq!(main2["local_status"], "up_to_date", "{cat2}");
        assert_eq!(fork2["local_status"], "update_available", "{cat2}");
        assert_eq!(cat2["local_dirs"].as_array().unwrap().len(), 1);

        // Path traversal is rejected; missing confirm is rejected; confirm=true deletes cleanly.
        let (status, _) = post_json(
            &router,
            "/api/models/delete",
            &secret,
            r#"{"dir_name":"../escape","confirm":true}"#,
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);

        let (status, _) = post_json(
            &router,
            "/api/models/delete",
            &secret,
            r#"{"dir_name":"GLM-5.3-Flash-FP4-Local","confirm":false}"#,
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);

        let (status, del) = post_json(
            &router,
            "/api/models/delete",
            &secret,
            r#"{"dir_name":"GLM-5.3-Flash-FP4-Local","confirm":true}"#,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{del}");
        assert_eq!(del["deleted"], "GLM-5.3-Flash-FP4-Local");
        assert_eq!(del["target"], "models");
        assert!(!models_dir.join("GLM-5.3-Flash-FP4-Local").exists());

        // HF download of a FLARE core repo auto-routes to local `cores_dir` (never NFS `models_dir`)
        // and `POST /api/models/delete` with `target: "cores"` safely removes it.
        let (status, core_dl) = post_json(
            &router,
            "/api/downloads",
            &secret,
            r#"{"repository":"JMNI-Labs/Qwen3.8-Flash-Next-CSF-QAD-FLARE","revision":"gb10-tp2","mode":"hf"}"#,
        )
        .await;
        assert_eq!(status, StatusCode::ACCEPTED, "{core_dl}");
        assert_eq!(core_dl["job"]["target"], "cores");
        assert_eq!(
            core_dl["job"]["dir_name"],
            "Qwen3.8-Flash-Next-CSF-QAD-FLARE-gb10-tp2"
        );
        for _ in 0..80 {
            let (_, st) = get_json(&router, "/api/downloads", Some(&secret)).await;
            if st["current"]["state"] != "running" {
                assert_eq!(st["current"]["state"], "succeeded", "{st}");
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert!(
            cores_dir
                .join("Qwen3.8-Flash-Next-CSF-QAD-FLARE-gb10-tp2")
                .is_dir()
        );
        assert!(
            !models_dir
                .join("Qwen3.8-Flash-Next-CSF-QAD-FLARE-gb10-tp2")
                .exists()
        );

        let (status, del_core) = post_json(
            &router,
            "/api/models/delete",
            &secret,
            r#"{"dir_name":"Qwen3.8-Flash-Next-CSF-QAD-FLARE-gb10-tp2","target":"cores","confirm":true}"#,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{del_core}");
        assert_eq!(del_core["target"], "cores");
        assert!(
            !cores_dir
                .join("Qwen3.8-Flash-Next-CSF-QAD-FLARE-gb10-tp2")
                .exists()
        );

        // Inspect rejects invalid HF links with 400.
        let (status, _) = get_json(
            &router,
            "/api/catalog/cores/inspect?url=not-a-repo",
            Some(&secret),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);

        // Download mode "flare" runs `flare download <repo> --revision <rev>` cleanly.
        let fake_flare_dl = dir.join("fake-flare-dl");
        std::fs::write(
            &fake_flare_dl,
            "#!/bin/sh\n\
             if [ \"$1\" = \"download\" ]; then\n\
               echo \"downloading core $2 @ $4\" >&2\n\
               echo \"/cache/cores/$2-$4\"\n\
               exit 0\n\
             fi\n\
             exit 1\n",
        )
        .unwrap();
        std::fs::set_permissions(&fake_flare_dl, std::fs::Permissions::from_mode(0o755)).unwrap();
        let mut keys2 = Keys::open(&dir.join("k2")).unwrap();
        let secret2 = keys2.create("aurora").unwrap();
        let flare2 = Flare::cli(fake_flare_dl, Some("sparks".into()), Vec::new());
        let app2 = Arc::new(App::new(
            Config::default(),
            flare2,
            Arc::new(Store::new()),
            keys2,
            None,
            dir.join("state2"),
        ));
        let router2 = super::router(app2);
        let (status, dl2) = post_json(
            &router2,
            "/api/downloads",
            &secret2,
            r#"{"repository":"JMNI-Labs/Qwen3.8-Flash-Next-CSF-QAD-FLARE","revision":"gb10-tp2","mode":"flare"}"#,
        )
        .await;
        assert_eq!(status, StatusCode::ACCEPTED, "{dl2}");
        assert_eq!(dl2["job"]["mode"], "flare");
        assert_eq!(dl2["job"]["target"], "flare_cache");
        let mut finished_dl = Value::Null;
        for _ in 0..80 {
            let (_, st) = get_json(&router2, "/api/downloads", Some(&secret2)).await;
            if st["current"]["state"] != "running" {
                finished_dl = st["current"].clone();
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert_eq!(finished_dl["state"], "succeeded", "{finished_dl}");
        assert!(
            finished_dl["log"]
                .as_array()
                .unwrap()
                .iter()
                .any(|l| l.as_str().is_some_and(|s| s.contains("/cache/cores/")))
        );

        // `POST /api/cores/push` stages cores directly onto target Sparks' local NVMe caches
        // via `flare orbit push`, validating ring topology (rejects diagonal, auto-adds --roce-chain).
        let fake_push = dir.join("fake-flare-push");
        std::fs::write(
            &fake_push,
            "#!/bin/sh\n\
             if [ \"$1\" = \"orbit\" ] && [ \"$2\" = \"push\" ]; then\n\
               echo \"PUSH_ARGS: $*\"\n\
               exit 0\n\
             fi\n\
             if [ \"$1\" = \"orbit\" ] && [ \"$2\" = \"cores\" ]; then\n\
               cat \"$(dirname \"$0\")/cores.json\"\n\
               exit 0\n\
             fi\n\
             exit 1\n",
        )
        .unwrap();
        std::fs::set_permissions(&fake_push, std::fs::Permissions::from_mode(0o755)).unwrap();
        std::fs::write(
            dir.join("cores.json"),
            r#"{"cluster":"sparks","nodes":[{"name":"spark-0","reachable":true,"free_bytes":1000,"cores":[]},{"name":"spark-2","reachable":true,"free_bytes":2000,"cores":[{"name":"qwen38-gb10-tp2","files":[{"name":"qwen38-gb10-tp2.safetensors","size":500}],"verified":true,"bytes":500}]},{"name":"spark-3","reachable":true,"free_bytes":2000,"cores":[{"name":"qwen38-gb10-tp2","files":[{"name":"qwen38-gb10-tp2.safetensors","size":250}],"verified":true,"bytes":250}]}]}"#,
        )
        .unwrap();
        let cold_dir = dir.join("cold-nfs");
        let cold_ckpt = cold_dir.join("Qwen3-32B-Source");
        let cold_core = cold_dir.join("Qwen3-32B-FLARE");
        std::fs::create_dir_all(&cold_ckpt).unwrap();
        std::fs::create_dir_all(&cold_core).unwrap();
        std::fs::write(cold_ckpt.join("config.json"), "{}").unwrap();
        std::fs::write(cold_core.join("model.safetensors"), "fake-core").unwrap();
        std::fs::write(cold_core.join("publisher.json"), "{}").unwrap();

        let mut cfg3 = Config::default();
        cfg3.catalog.models_dir = cold_dir.clone();
        cfg3.catalog.cores_dir = Some(dir.join("hot-cores"));
        cfg3.topology.kind = crate::config::TopologyKind::Ring;
        cfg3.topology.nodes = vec![
            "spark-0".into(),
            "spark-1".into(),
            "spark-2".into(),
            "spark-3".into(),
        ];
        let mut keys3 = Keys::open(&dir.join("k3")).unwrap();
        let secret3 = keys3.create("aurora").unwrap();
        let flare3 = Flare::cli(fake_push, Some("sparks".into()), Vec::new());
        let app3 = Arc::new(App::new(
            cfg3,
            flare3,
            Arc::new(Store::new()),
            keys3,
            None,
            dir.join("state3"),
        ));
        let router3 = super::router(app3);

        // Diagonal TP2 push on ring is rejected.
        let (status, _) = post_json(
            &router3,
            "/api/cores/push",
            &secret3,
            r#"{"core":"JMNI-Labs/Qwen3.8-FLARE","nodes":["spark-0","spark-2"],"revision":"gb10-tp2"}"#,
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);

        // Valid TP2 push onto spark-2,spark-3 runs `flare orbit push` cleanly.
        let (status, pushed) = post_json(
            &router3,
            "/api/cores/push",
            &secret3,
            r#"{"core":"JMNI-Labs/Qwen3.8-FLARE","nodes":["spark-2","spark-3"],"revision":"gb10-tp2","transfer_streams":8}"#,
        )
        .await;
        assert_eq!(status, StatusCode::ACCEPTED, "{pushed}");
        assert_eq!(pushed["job"]["mode"], "orbit_push");
        assert_eq!(pushed["job"]["target"], "orbit_nodes");
        assert_eq!(pushed["job"]["target_nodes"], json!(["spark-2", "spark-3"]));
        let mut finished_push = Value::Null;
        for _ in 0..80 {
            let (_, st) = get_json(&router3, "/api/downloads", Some(&secret3)).await;
            if st["current"]["state"] != "running" {
                finished_push = st["current"].clone();
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert_eq!(finished_push["state"], "succeeded", "{finished_push}");
        let log_joined: String = finished_push["log"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(Value::as_str)
            .collect::<Vec<_>>()
            .join("\n");
        assert!(
            log_joined.contains("orbit push JMNI-Labs/Qwen3.8-FLARE --to spark-2,spark-3 --transfer-streams 8 --revision gb10-tp2"),
            "{log_joined}"
        );

        // `GET /api/catalog/inventory` returns cold storage classification + per-node NVMe caches + `by_core` matrix.
        let (status, inv) = get_json(&router3, "/api/catalog/inventory", Some(&secret3)).await;
        assert_eq!(status, StatusCode::OK, "{inv}");
        let cold_items = inv["cold_storage"]["items"].as_array().unwrap();
        assert_eq!(cold_items.len(), 2);
        let ckpt_item = cold_items
            .iter()
            .find(|i| i["dir_name"] == "Qwen3-32B-Source")
            .unwrap();
        assert_eq!(ckpt_item["kind"], "ignition_checkpoint");
        let core_item = cold_items
            .iter()
            .find(|i| i["dir_name"] == "Qwen3-32B-FLARE")
            .unwrap();
        assert_eq!(core_item["kind"], "flare_core");
        assert!(
            core_item["promotable_core_path"]
                .as_str()
                .unwrap()
                .ends_with("Qwen3-32B-FLARE/model.safetensors")
        );
        assert_eq!(inv["nodes"].as_array().unwrap().len(), 3);
        let by_core = inv["by_core"].as_array().unwrap();
        assert_eq!(by_core.len(), 1);
        assert_eq!(by_core[0]["name"], "qwen38-gb10-tp2");
        assert_eq!(by_core[0]["display_name"], "qwen38-gb10-tp2.safetensors");
        assert_eq!(by_core[0]["nodes"], json!(["spark-2", "spark-3"]));

        let _ = std::fs::remove_dir_all(&dir);
    }

    async fn delete_json(router: &Router, path: &str, key: &str) -> (StatusCode, Value) {
        let request = axum::http::Request::builder()
            .method("DELETE")
            .uri(path)
            .header("authorization", format!("Bearer {key}"))
            .body(Body::empty())
            .unwrap();
        let response = router.clone().oneshot(request).await.unwrap();
        let status = response.status();
        let bytes = response.into_body().collect().await.unwrap().to_bytes();
        (status, serde_json::from_slice(&bytes).unwrap())
    }

    #[tokio::test]
    async fn group_builder_launch_rm_ping_audit_and_config_routes() {
        use std::os::unix::fs::PermissionsExt;

        let dir = std::env::temp_dir().join(format!("chaldea-api-4b-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        // Spawn a local mock OpenAI server to test `POST /api/groups/{name}/ping`.
        let mock_openai = Router::new()
            .route(
                "/v1/models",
                get(|| async {
                    Json(json!({
                        "object": "list",
                        "data": [{"id": "GLM-5.3-Flash", "max_model_len": 262144}]
                    }))
                }),
            )
            .route(
                "/v1/chat/completions",
                post(|| async {
                    Json(json!({
                        "id": "chatcmpl-ping",
                        "choices": [{
                            "index": 0,
                            "message": {"role": "assistant", "content": "OK"},
                            "finish_reason": "length"
                        }]
                    }))
                }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mock_addr = listener.local_addr().unwrap();
        let mock_task = tokio::spawn(async move {
            let _ = axum::serve(listener, mock_openai).await;
        });

        // Fake `flare` script supporting `orbit ls --json`, `orbit run ... --dry-run`, and `orbit rm`.
        let fake_flare = dir.join("fake-flare");
        let ls_json = json!({
            "cluster": "sparks",
            "saved": [
                {
                    "name": "glm",
                    "state": "running",
                    "model": "GLM-5.3-Flash",
                    "url": format!("http://127.0.0.1:{}", mock_addr.port()),
                    "core": "/cores/glm",
                    "nodes": ["spark-0", "spark-1"]
                },
                {
                    "name": "qwen-old",
                    "state": "stopped",
                    "model": "Qwen3.8",
                    "url": null,
                    "core": "/cores/qwen",
                    "nodes": ["spark-2", "spark-3"]
                }
            ],
            "nodes": [
                {
                    "name": "spark-0",
                    "reachable": true,
                    "groups": [{
                        "id": "g-1", "name": "glm", "running": true, "rank": 0,
                        "uptime_seconds": 120, "model": "GLM-5.3-Flash"
                    }]
                },
                {
                    "name": "spark-1",
                    "reachable": true,
                    "groups": [{
                        "id": "g-1", "name": "glm", "running": true, "rank": 1,
                        "uptime_seconds": 120, "model": "GLM-5.3-Flash"
                    }]
                }
            ]
        })
        .to_string();
        std::fs::write(
            &fake_flare,
            format!(
                "#!/bin/sh\n\
                 shift\n\
                 case \"$1\" in\n\
                   ls) printf '%s\\n' '{ls_json}'; exit 0 ;;\n\
                   run) echo \"dry-run placement ok: $*\"; exit 0 ;;\n\
                   rm) echo \"removed group $2\"; exit 0 ;;\n\
                   *) exit 1 ;;\n\
                 esac\n"
            ),
        )
        .unwrap();
        std::fs::set_permissions(&fake_flare, std::fs::Permissions::from_mode(0o755)).unwrap();

        let state_dir = dir.join("state");
        std::fs::create_dir_all(&state_dir).unwrap();
        let mut keys = Keys::open(&state_dir).unwrap();
        let secret = keys.create("aurora").unwrap();
        let mut config = Config::default();
        config.notify.ntfy_url = Some("http://192.0.2.10:8080/chaldea".into());
        config.notify.token = Some("super-secret-ntfy-token-12345".into());
        config.tls = Some(crate::config::TlsConfig {
            cert: PathBuf::from("/etc/chaldea/cert.pem"),
            key: PathBuf::from("/etc/chaldea/key.pem"),
        });

        let flare = Flare::cli(fake_flare, Some("sparks".into()), Vec::new());
        let app = Arc::new(App::new(
            config,
            flare,
            Arc::new(Store::new()),
            keys,
            Some("flare fake".into()),
            state_dir.clone(),
        ));
        let router = super::router(app);

        // 1. Command builder: valid spec + injection rejection.
        let (status, built) = post_json(
            &router,
            "/api/groups/build-command",
            &secret,
            r#"{
                "core": "JMNI-Labs/Qwen3.8-Flash-Next-CSF-QAD-FLARE@gb10-tp2",
                "nodes": ["spark-2", "spark-3"],
                "name": "qwen38",
                "persistent": true,
                "embedding_table_storage": "disk",
                "embedding_table_cache_size": "32G",
                "embedding_table_resident_scales": true,
                "lossless_kv_compression": "gpu"
            }"#,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{built}");
        assert_eq!(built["persistent"], true);
        let cmd_str = built["command"].as_str().unwrap();
        assert!(cmd_str.contains("--nodes spark-2,spark-3"), "{cmd_str}");
        assert!(cmd_str.contains("--name qwen38"), "{cmd_str}");
        assert!(cmd_str.contains("--persistent"), "{cmd_str}");
        assert!(
            cmd_str.contains("--embedding-table-storage disk"),
            "{cmd_str}"
        );
        assert!(
            cmd_str.contains("--lossless-kv-compression gpu"),
            "{cmd_str}"
        );

        let (status, _) = post_json(
            &router,
            "/api/groups/build-command",
            &secret,
            r#"{"core": "foo;rm -rf /", "nodes": ["spark-2"]}"#,
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);

        // 2. Dry-run launch returns 200 with placement output.
        let (status, dry) = post_json(
            &router,
            "/api/groups/launch",
            &secret,
            r#"{
                "core": "JMNI-Labs/Qwen3.8-Flash-Next-CSF-QAD-FLARE@gb10-tp2",
                "nodes": ["spark-2", "spark-3"],
                "name": "qwen38",
                "persistent": true,
                "dry_run": true
            }"#,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{dry}");
        assert_eq!(dry["ok"], true);
        assert!(dry["output"].as_array().unwrap().iter().any(|l| {
            l.as_str()
                .is_some_and(|s| s.contains("dry-run placement ok"))
        }));

        // 3. DELETE /api/groups/{name}: refuses running group (409), removes stopped group (200).
        let (status, _) = delete_json(&router, "/api/groups/glm", &secret).await;
        assert_eq!(status, StatusCode::CONFLICT);
        let (status, removed) = delete_json(&router, "/api/groups/qwen-old", &secret).await;
        assert_eq!(status, StatusCode::OK, "{removed}");
        assert_eq!(removed["removed"], "qwen-old");

        // 4. POST /api/groups/{name}/ping: live OpenAI ping succeeds for running group, 409 for stopped.
        let (status, ping) = post_json(&router, "/api/groups/glm/ping", &secret, "{}").await;
        assert_eq!(status, StatusCode::OK, "{ping}");
        assert_eq!(ping["ok"], true);
        assert_eq!(ping["model"], "GLM-5.3-Flash");
        assert_eq!(ping["status"], 200);
        assert_eq!(ping["reply"], "OK");
        assert!(ping["latency_ms"].is_u64());

        let (status, _) = post_json(&router, "/api/groups/qwen-old/ping", &secret, "{}").await;
        assert_eq!(status, StatusCode::CONFLICT);

        // 5. GET /api/audit: returns newest-first entries including our remove action.
        let (status, audit) = get_json(&router, "/api/audit?limit=10", Some(&secret)).await;
        assert_eq!(status, StatusCode::OK, "{audit}");
        assert!(audit["total"].as_u64().unwrap() >= 1);
        assert_eq!(audit["entries"][0]["kind"], "remove");
        assert_eq!(audit["entries"][0]["group"], "qwen-old");
        assert_eq!(audit["entries"][0]["key"], "aurora");

        // 6. GET /api/config: exposes non-secret config and NEVER leaks tokens or key paths.
        let (status, cfg) = get_json(&router, "/api/config", Some(&secret)).await;
        assert_eq!(status, StatusCode::OK, "{cfg}");
        assert_eq!(cfg["notify"]["enabled"], true);
        assert_eq!(cfg["notify"]["has_token"], true);
        assert_eq!(cfg["tls"]["enabled"], true);
        let raw_cfg = cfg.to_string();
        assert!(!raw_cfg.contains("super-secret-ntfy-token-12345"));
        assert!(!raw_cfg.contains("key.pem"));

        // 7. GET /api/doctor: returns structured preflight checks over HTTP.
        let (status, doc) = get_json(&router, "/api/doctor", Some(&secret)).await;
        assert_eq!(status, StatusCode::OK, "{doc}");
        assert!(doc["checks"].as_array().unwrap().len() >= 6);
        assert!(
            doc["checks"]
                .as_array()
                .unwrap()
                .iter()
                .any(|c| c["name"] == "api_keys" && c["status"] == "pass")
        );

        mock_task.abort();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn purge_notify_test_cores_cleanup_and_live_sse_streams() {
        use std::os::unix::fs::PermissionsExt;
        use std::sync::atomic::{AtomicUsize, Ordering};

        let dir = std::env::temp_dir().join(format!("chaldea-api-iter5-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        // Mock ntfy server counting received alerts.
        let ntfy_hits = Arc::new(AtomicUsize::new(0));
        let hits_clone = ntfy_hits.clone();
        let mock_ntfy = Router::new().route(
            "/chaldea",
            post(move || {
                let hits = hits_clone.clone();
                async move {
                    hits.fetch_add(1, Ordering::Relaxed);
                    StatusCode::OK
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let ntfy_addr = listener.local_addr().unwrap();
        let ntfy_task = tokio::spawn(async move {
            let _ = axum::serve(listener, mock_ntfy).await;
        });

        // Fake `flare` script supporting `models list/remove/gc` and `orbit ls`.
        let fake_flare = dir.join("fake-flare");
        std::fs::write(
            &fake_flare,
            "#!/bin/sh\n\
             if [ \"$1\" = \"models\" ]; then\n\
               case \"$2\" in\n\
                 list) echo '[{\"model\":\"Qwen3.8\",\"version\":\"gb10-tp2\",\"logical_bytes\":1000}]'; exit 0 ;;\n\
                 remove) echo \"removed $3\"; exit 0 ;;\n\
                 gc) echo '{\"reclaimed_bytes\":42000,\"removed_entries\":2}'; exit 0 ;;\n\
               esac\n\
             fi\n\
             if [ \"$1\" = \"orbit\" ] && [ \"$2\" = \"ls\" ]; then\n\
               echo '{\"cluster\":\"sparks\",\"saved\":[],\"nodes\":[{\"name\":\"spark-0\",\"reachable\":true,\"groups\":[]}]}'\n\
               exit 0\n\
             fi\n\
             exit 1\n",
        )
        .unwrap();
        std::fs::set_permissions(&fake_flare, std::fs::Permissions::from_mode(0o755)).unwrap();

        // Fake purge script.
        let fake_purge = dir.join("fake-purge");
        std::fs::write(
            &fake_purge,
            "#!/bin/sh\necho \"purging $CHALDEA_NODES\"\nexit 0\n",
        )
        .unwrap();
        std::fs::set_permissions(&fake_purge, std::fs::Permissions::from_mode(0o755)).unwrap();

        let state_dir = dir.join("state");
        std::fs::create_dir_all(&state_dir).unwrap();
        let mut keys = Keys::open(&state_dir).unwrap();
        let secret = keys.create("aurora").unwrap();

        let mut config = Config {
            pre_start: vec![fake_purge.display().to_string()],
            ..Config::default()
        };
        config.notify.ntfy_url = Some(format!("http://127.0.0.1:{}/chaldea", ntfy_addr.port()));

        let app = Arc::new(App::new(
            config,
            Flare::cli(fake_flare, Some("sparks".into()), Vec::new()),
            Arc::new(Store::new()),
            keys,
            Some("flare fake".into()),
            state_dir.clone(),
        ));
        let router = super::router(app.clone());

        // Subscribe to audit & operation broadcast buses before triggering actions.
        let mut audit_rx = app.audit.subscribe();
        let mut op_rx = app.control.subscribe();

        // 1. POST /api/notify/test sends a real HTTP alert to mock ntfy and audits under "notify".
        let (status, ntfy_res) = post_json(&router, "/api/notify/test", &secret, "{}").await;
        assert_eq!(status, StatusCode::OK, "{ntfy_res}");
        assert_eq!(ntfy_res["ok"], true);
        assert_eq!(ntfy_hits.load(Ordering::Relaxed), 1);
        let ev = tokio::time::timeout(Duration::from_secs(2), audit_rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(ev["category"], "notify");
        assert_eq!(ev["event"], "notify_test_sent");

        // 2. GET /api/cores/local, POST /api/cores/remove, POST /api/cores/gc.
        let (status, local_cores) = get_json(&router, "/api/cores/local", Some(&secret)).await;
        assert_eq!(status, StatusCode::OK, "{local_cores}");
        assert_eq!(local_cores["models"][0]["model"], "Qwen3.8");

        let (status, _) = post_json(
            &router,
            "/api/cores/remove",
            &secret,
            r#"{"spec":"Qwen3.8@gb10-tp2","confirm":false}"#,
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);

        let (status, _) = post_json(
            &router,
            "/api/cores/remove",
            &secret,
            r#"{"spec":"bad;rm -rf /","confirm":true}"#,
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);

        let (status, rm_res) = post_json(
            &router,
            "/api/cores/remove",
            &secret,
            r#"{"spec":"Qwen3.8@gb10-tp2","confirm":true}"#,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{rm_res}");
        assert_eq!(rm_res["ok"], true);

        let (status, gc_res) = post_json(
            &router,
            "/api/cores/gc",
            &secret,
            r#"{"prune":true,"downloads":true}"#,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{gc_res}");
        assert_eq!(gc_res["ok"], true);
        assert_eq!(gc_res["results"][0]["report"]["reclaimed_bytes"], 42000);

        // 3. POST /api/cluster/purge runs through operation serializer & streams events.
        let (status, purge_res) = post_json(&router, "/api/cluster/purge", &secret, "{}").await;
        assert_eq!(status, StatusCode::ACCEPTED, "{purge_res}");
        assert_eq!(purge_res["operation"]["kind"], "purge");
        let first_op_ev = tokio::time::timeout(Duration::from_secs(2), op_rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(control::operation_event_to_json(&first_op_ev).0, "state");

        // Wait for purge to complete.
        let mut final_phase = String::new();
        for _ in 0..80 {
            let (_, op) = get_json(&router, "/api/operation", Some(&secret)).await;
            if op["operation"]["state"] != "running" {
                final_phase = op["operation"]["phase"].as_str().unwrap_or("").to_owned();
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert_eq!(final_phase, "purged");

        // 4. Category & event filters on GET /api/audit.
        let (status, cores_audit) =
            get_json(&router, "/api/audit?category=cores&limit=10", Some(&secret)).await;
        assert_eq!(status, StatusCode::OK, "{cores_audit}");
        assert_eq!(cores_audit["total"], 2);
        assert_eq!(cores_audit["entries"][0]["event"], "cores_gc");
        assert_eq!(cores_audit["entries"][1]["event"], "cores_removed");

        let (status, notify_audit) =
            get_json(&router, "/api/audit?category=notify", Some(&secret)).await;
        assert_eq!(status, StatusCode::OK, "{notify_audit}");
        assert_eq!(notify_audit["total"], 1);

        // 5. SSE routes return text/event-stream headers cleanly.
        for sse_path in [
            "/api/operation/stream",
            "/api/benchmark/stream",
            "/api/audit/stream?category=control",
        ] {
            let req = axum::http::Request::builder()
                .uri(sse_path)
                .header("authorization", format!("Bearer {secret}"))
                .body(Body::empty())
                .unwrap();
            let resp = router.clone().oneshot(req).await.unwrap();
            assert_eq!(resp.status(), StatusCode::OK, "{sse_path}");
            let ct = resp.headers()[header::CONTENT_TYPE].to_str().unwrap();
            assert!(ct.starts_with("text/event-stream"), "{sse_path}: {ct}");
        }

        ntfy_task.abort();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn topology_placements_ring_builder_and_multi_group_benchmark_targeting() {
        use std::os::unix::fs::PermissionsExt;

        let dir = std::env::temp_dir().join(format!("chaldea-api-topo-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        // Fake `flare` showing spark-0+spark-1 running `glm` and spark-2+spark-3 free.
        let fake_flare = dir.join("fake-flare");
        let ls_json = json!({
            "cluster": "ring",
            "saved": [
                {
                    "name": "glm",
                    "state": "running",
                    "model": "GLM-5.3-Flash",
                    "url": "http://spark-0:7777",
                    "core": "/cores/glm",
                    "nodes": ["spark-0", "spark-1"]
                },
                {
                    "name": "qwen38",
                    "state": "running",
                    "model": "Qwen3.8-Flash-Next",
                    "url": "http://spark-2:7778",
                    "core": "/cores/qwen",
                    "nodes": ["spark-2", "spark-3"]
                }
            ],
            "nodes": [
                {"name": "spark-0", "reachable": true, "groups": [{"id": "g1", "name": "glm", "running": true, "rank": 0}]},
                {"name": "spark-1", "reachable": true, "groups": [{"id": "g1", "name": "glm", "running": true, "rank": 1}]},
                {"name": "spark-2", "reachable": true, "groups": []},
                {"name": "spark-3", "reachable": true, "groups": []}
            ]
        })
        .to_string();
        std::fs::write(
            &fake_flare,
            format!(
                "#!/bin/sh\n\
                 if [ \"$1\" = \"orbit\" ] && [ \"$2\" = \"ls\" ]; then\n\
                   printf '%s\\n' '{ls_json}'\n\
                   exit 0\n\
                 fi\n\
                 exit 1\n"
            ),
        )
        .unwrap();
        std::fs::set_permissions(&fake_flare, std::fs::Permissions::from_mode(0o755)).unwrap();

        // Fake `astrolabe` script.
        let fake_astro = dir.join("fake-astrolabe");
        std::fs::write(
            &fake_astro,
            "#!/bin/sh\n\
             if [ \"$1\" = \"--version\" ]; then echo 'astrolabe 0.9.0'; exit 0; fi\n\
             if [ \"$1\" = \"run\" ]; then\n\
               while [ $# -gt 0 ]; do\n\
                 if [ \"$1\" = \"--json\" ]; then echo '{\"ok\":true}' > \"$2\"; fi\n\
                 shift\n\
               done\n\
               exit 0\n\
             fi\n\
             if [ \"$1\" = \"discord\" ]; then echo 'card'; exit 0; fi\n\
             exit 1\n",
        )
        .unwrap();
        std::fs::set_permissions(&fake_astro, std::fs::Permissions::from_mode(0o755)).unwrap();

        let state_dir = dir.join("state");
        std::fs::create_dir_all(&state_dir).unwrap();
        let mut keys = Keys::open(&state_dir).unwrap();
        let secret = keys.create("aurora").unwrap();

        let mut config = Config::default();
        config.topology = crate::config::TopologyConfig {
            kind: crate::config::TopologyKind::Ring,
            nodes: vec![
                "spark-0".into(),
                "spark-1".into(),
                "spark-2".into(),
                "spark-3".into(),
            ],
            shared_models_mount: Some(PathBuf::from("/mnt/models")),
        };
        config.astrolabe.program = fake_astro;

        // Seed store with TWO simultaneously serving groups (`glm` and `qwen38`).
        let store = Arc::new(Store::new());
        let two_groups: crate::flare::Sample = serde_json::from_value(json!({
            "at": 1_700_000_000_000u64,
            "cluster": "ring",
            "nodes": [
                {
                    "name": "spark-0",
                    "reachable": true,
                    "gpus": [{"index": 0, "group": "glm"}],
                    "groups": [{"id": "g1", "name": "glm", "running": true, "rank": 0, "metrics": {}}]
                },
                {
                    "name": "spark-1",
                    "reachable": true,
                    "gpus": [{"index": 0, "group": "glm"}],
                    "groups": [{"id": "g1", "name": "glm", "running": true, "rank": 1}]
                },
                {
                    "name": "spark-2",
                    "reachable": true,
                    "gpus": [{"index": 0, "group": "qwen38"}],
                    "groups": [{"id": "g2", "name": "qwen38", "running": true, "rank": 0, "metrics": {}}]
                },
                {
                    "name": "spark-3",
                    "reachable": true,
                    "gpus": [{"index": 0, "group": "qwen38"}],
                    "groups": [{"id": "g2", "name": "qwen38", "running": true, "rank": 1}]
                }
            ]
        }))
        .unwrap();
        store.ingest(&two_groups);

        let app = Arc::new(App::new(
            config,
            Flare::cli(fake_flare, Some("ring".into()), Vec::new()),
            store,
            keys,
            Some("flare fake".into()),
            state_dir,
        ));
        let router = super::router(app);

        // 1. GET /api/cluster/placements?tp=2 returns only `[spark-2, spark-3]` on next free port 7779.
        let (status, pl) = get_json(&router, "/api/cluster/placements?tp=2", Some(&secret)).await;
        assert_eq!(status, StatusCode::OK, "{pl}");
        assert_eq!(pl["topology"]["kind"], "ring");
        assert_eq!(pl["placements"].as_array().unwrap().len(), 1);
        assert_eq!(pl["placements"][0]["nodes"], json!(["spark-2", "spark-3"]));
        assert_eq!(pl["placements"][0]["port_suggestion"], 7779);

        // 2. Command builder auto-selects `--roce-chain` for TP3 arc; keeps cold-storage path
        //    unprefixed by default (stages to local NVMe) and prefixes `<rank0>:` when `read_in_place=true`.
        let (status, built_stage) = post_json(
            &router,
            "/api/groups/build-command",
            &secret,
            r#"{
                "core": "/mnt/models/qwen38/model.safetensors",
                "nodes": ["spark-1", "spark-2", "spark-3"],
                "name": "qwen38-tp3",
                "persistent": true
            }"#,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{built_stage}");
        assert_eq!(built_stage["roce_flag"], "--roce-chain");
        assert_eq!(
            built_stage["args"][0],
            "/mnt/models/qwen38/model.safetensors"
        );

        let (status, built) = post_json(
            &router,
            "/api/groups/build-command",
            &secret,
            r#"{
                "core": "/mnt/models/qwen38/model.safetensors",
                "nodes": ["spark-1", "spark-2", "spark-3"],
                "name": "qwen38-tp3",
                "persistent": true,
                "read_in_place": true
            }"#,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{built}");
        assert_eq!(built["roce_flag"], "--roce-chain");
        assert_eq!(
            built["args"][0],
            "spark-1:/mnt/models/qwen38/model.safetensors"
        );

        // Diagonal TP2 (`spark-0, spark-2`) is rejected on a ring.
        let (status, _) = post_json(
            &router,
            "/api/groups/build-command",
            &secret,
            r#"{"core": "org/model@gb10-tp2", "nodes": ["spark-0", "spark-2"]}"#,
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);

        // 3. Multi-group benchmark: omitted `group` returns 400 when 2 groups serve; explicit `group` succeeds!
        let (status, ambig) = post_json(&router, "/api/benchmark", &secret, "{}").await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{ambig}");
        assert!(ambig["error"].as_str().unwrap().contains("multiple groups"));

        let (status, targeted) = post_json(
            &router,
            "/api/benchmark",
            &secret,
            r#"{"group":"qwen38","profile":"quick","suites":["smoke"]}"#,
        )
        .await;
        assert_eq!(status, StatusCode::ACCEPTED, "{targeted}");
        assert_eq!(targeted["benchmark"]["group"], "qwen38");
        assert_eq!(targeted["benchmark"]["url"], "http://spark-2:7778");

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn services_register_probe_control_overlap_and_deregister() {
        use std::os::unix::fs::PermissionsExt;
        use std::sync::atomic::{AtomicBool, Ordering};

        let dir = std::env::temp_dir().join(format!("chaldea-api-svc-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        // Mock ComfyUI server toggled by a marker file created/deleted by fake start/stop scripts.
        let running_marker = dir.join("comfy.running");
        let busy_flag = Arc::new(AtomicBool::new(true));
        let marker_a = running_marker.clone();
        let marker_b = running_marker.clone();
        let busy_b = busy_flag.clone();
        let mock_comfy = Router::new()
            .route(
                "/system_stats",
                get(move || {
                    let m = marker_a.clone();
                    async move {
                        if m.exists() {
                            (
                                StatusCode::OK,
                                Json(json!({
                                    "system": {"comfyui_version": "0.3.20", "ram_total": 128, "ram_free": 64},
                                    "devices": [{"vram_total": 128, "vram_free": 64}]
                                })),
                            )
                                .into_response()
                        } else {
                            StatusCode::SERVICE_UNAVAILABLE.into_response()
                        }
                    }
                }),
            )
            .route(
                "/queue",
                get(move || {
                    let m = marker_b.clone();
                    let b = busy_b.clone();
                    async move {
                        if !m.exists() {
                            return StatusCode::SERVICE_UNAVAILABLE.into_response();
                        }
                        let running = if b.load(Ordering::Relaxed) {
                            json!([["job-1"]])
                        } else {
                            json!([])
                        };
                        (
                            StatusCode::OK,
                            Json(json!({"queue_running": running, "queue_pending": []})),
                        )
                            .into_response()
                    }
                }),
            );
        let comfy_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let comfy_addr = comfy_listener.local_addr().unwrap();
        let comfy_task = tokio::spawn(async move {
            let _ = axum::serve(comfy_listener, mock_comfy).await;
        });

        // Mock HTTP embedding server for dynamic docker service registration.
        let mock_embed = Router::new()
            .route("/health", get(|| async { "ok" }))
            .route(
                "/v1/models",
                get(|| async {
                    Json(json!({
                        "object": "list",
                        "data": [{"id": "nvidia/Nemotron-3.5-Embed-8B-NVFP4"}]
                    }))
                }),
            );
        let embed_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let embed_addr = embed_listener.local_addr().unwrap();
        let embed_task = tokio::spawn(async move {
            let _ = axum::serve(embed_listener, mock_embed).await;
        });

        let start_script = dir.join("svc-start");
        let stop_script = dir.join("svc-stop");
        let log_file = dir.join("comfy.log");
        std::fs::write(&log_file, "booting comfy\nready on 7676\n").unwrap();
        std::fs::write(
            &start_script,
            format!(
                "#!/bin/sh\ntouch '{}'\necho started\n",
                running_marker.display()
            ),
        )
        .unwrap();
        std::fs::write(
            &stop_script,
            format!(
                "#!/bin/sh\nrm -f '{}'\necho stopped\n",
                running_marker.display()
            ),
        )
        .unwrap();
        std::fs::set_permissions(&start_script, std::fs::Permissions::from_mode(0o755)).unwrap();
        std::fs::set_permissions(&stop_script, std::fs::Permissions::from_mode(0o755)).unwrap();

        let state_dir = dir.join("state");
        std::fs::create_dir_all(&state_dir).unwrap();
        let mut keys = Keys::open(&state_dir).unwrap();
        let secret = keys.create("aurora").unwrap();

        let config = Config {
            orbit_config: Some(dir.join("no-orbit.toml")),
            topology: crate::config::TopologyConfig {
                nodes: vec![
                    "spark-0".into(),
                    "spark-1".into(),
                    "spark-2".into(),
                    "spark-3".into(),
                ],
                ..crate::config::TopologyConfig::default()
            },
            services: vec![ServiceConfig {
                id: "comfy-0".into(),
                name: Some("ComfyUI Node 0".into()),
                kind: crate::config::ServiceKind::Comfy,
                category: Some("media".into()),
                driver: crate::config::ServiceDriver::Command,
                node: None,
                url: format!("http://127.0.0.1:{}", comfy_addr.port()),
                log: Some(log_file),
                start: vec![start_script.display().to_string()],
                stop: vec![stop_script.display().to_string()],
                warn_on_flare_overlap: true,
                start_timeout_seconds: 15,
                stop_timeout_seconds: 15,
                ..ServiceConfig::default()
            }],
            ..Config::default()
        };

        let flare = Flare::cli(
            PathBuf::from(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fake-flare")),
            Some("sparks".into()),
            Vec::new(),
        );
        let app = Arc::new(App::new(
            config,
            flare,
            Arc::new(Store::new()),
            keys,
            Some("flare fake".into()),
            state_dir.clone(),
        ));
        let router = super::router(app.clone());

        // 1. Start static command service, verify busy-refusal on stop, then force stop.
        let (status, started) =
            post_json(&router, "/api/services/comfy-0/start", &secret, "{}").await;
        assert_eq!(status, StatusCode::ACCEPTED, "{started}");
        for _ in 0..80 {
            let (_, op) = get_json(&router, "/api/operation", Some(&secret)).await;
            if op["operation"]["state"] != "running" {
                assert_eq!(op["operation"]["state"], "succeeded", "{op}");
                assert_eq!(op["operation"]["phase"], "ready");
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }

        // Busy ComfyUI service refuses plain stop with 409 + busy payload.
        let (status, busy_res) =
            post_json(&router, "/api/services/comfy-0/stop", &secret, "{}").await;
        assert_eq!(status, StatusCode::CONFLICT, "{busy_res}");
        assert_eq!(busy_res["busy"]["service"], "comfy-0");
        assert_eq!(busy_res["busy"]["running"], 1);

        // Logs SSE stream opens cleanly with text/event-stream.
        let log_req = axum::http::Request::builder()
            .uri("/api/services/comfy-0/logs")
            .header("authorization", format!("Bearer {secret}"))
            .body(Body::empty())
            .unwrap();
        let log_resp = router.clone().oneshot(log_req).await.unwrap();
        assert_eq!(log_resp.status(), StatusCode::OK);
        assert!(
            log_resp.headers()[header::CONTENT_TYPE]
                .to_str()
                .unwrap()
                .starts_with("text/event-stream")
        );

        // Force stop succeeds.
        let (status, stop_res) = post_json(
            &router,
            "/api/services/comfy-0/stop",
            &secret,
            r#"{"force":true}"#,
        )
        .await;
        assert_eq!(status, StatusCode::ACCEPTED, "{stop_res}");
        for _ in 0..80 {
            let (_, op) = get_json(&router, "/api/operation", Some(&secret)).await;
            if op["operation"]["state"] != "running" {
                assert_eq!(op["operation"]["phase"], "stopped", "{op}");
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }

        // Cannot deregister static uplink.toml service over HTTP.
        let (status, _) = delete_json(&router, "/api/services/comfy-0", &secret).await;
        assert_eq!(status, StatusCode::CONFLICT);

        // 2. Dynamic registration: rejects command driver over HTTP (400), accepts docker (201).
        let (status, _) = post_json(
            &router,
            "/api/services",
            &secret,
            r#"{"id":"evil","driver":"command","start":["/bin/sh"],"url":"http://127.0.0.1:9000"}"#,
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);

        let reg_body = json!({
            "id": "nemotron-embed",
            "name": "Nemotron Embed",
            "kind": "http",
            "category": "embeddings",
            "driver": "docker",
            "container": "nemotron-embed",
            "node": "spark-2",
            "url": format!("http://127.0.0.1:{}", embed_addr.port()),
            "warn_on_flare_overlap": true
        })
        .to_string();
        let (status, created) = post_json(&router, "/api/services", &secret, &reg_body).await;
        assert_eq!(status, StatusCode::CREATED, "{created}");
        assert_eq!(created["service"]["state"], "ready");
        assert_eq!(
            created["service"]["models"][0],
            "nvidia/Nemotron-3.5-Embed-8B-NVFP4"
        );
        assert!(state_dir.join("services.json").exists());

        // Node-aware overlap warning triggers for spark-2, NOT for spark-0 + spark-1.
        assert!(
            app.services
                .overlapping_warnings(&["spark-0".into(), "spark-1".into()])
                .is_empty()
        );
        assert_eq!(
            app.services
                .overlapping_warnings(&["spark-2".into(), "spark-3".into()]),
            vec![("Nemotron Embed".into(), "spark-2".into())]
        );

        // Dynamic service appears in GET /api/services and GET /api/cluster, then deregisters cleanly.
        let (status, list) = get_json(&router, "/api/services", Some(&secret)).await;
        assert_eq!(status, StatusCode::OK, "{list}");
        assert_eq!(list["services"].as_array().unwrap().len(), 2);

        let (status, del) = delete_json(&router, "/api/services/nemotron-embed", &secret).await;
        assert_eq!(status, StatusCode::OK, "{del}");
        assert_eq!(del["removed"], "nemotron-embed");

        let (status, svc_audit) =
            get_json(&router, "/api/audit?category=services", Some(&secret)).await;
        assert_eq!(status, StatusCode::OK, "{svc_audit}");
        assert_eq!(svc_audit["total"], 2);
        assert_eq!(svc_audit["entries"][0]["event"], "service_deregistered");
        assert_eq!(svc_audit["entries"][1]["event"], "service_registered");

        comfy_task.abort();
        embed_task.abort();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn gateway_routes_report_status_fire_sync_and_redact_config() {
        let received = Arc::new(Mutex::new(Vec::<Value>::new()));
        let rec = received.clone();
        let mock_gw = Router::new().route(
            "/sync",
            post(move |body: String| {
                let rec = rec.clone();
                async move {
                    let val: Value = serde_json::from_str(&body).unwrap_or(json!(null));
                    rec.lock().unwrap().push(val);
                    StatusCode::OK
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let gw_task = tokio::spawn(async move {
            let _ = axum::serve(listener, mock_gw).await;
        });

        let dir = std::env::temp_dir().join(format!("chaldea-api-gw-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let mut keys = Keys::open(&dir).unwrap();
        let secret = keys.create("ops").unwrap();
        let state_dir = dir.join("state");
        std::fs::create_dir_all(&state_dir).unwrap();

        let mut cfg = Config {
            flare: PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fake-flare"),
            ..Config::default()
        };
        let mut hdrs = std::collections::BTreeMap::new();
        hdrs.insert("X-Secret".into(), "do-not-expose".into());
        cfg.gateway_hooks = vec![
            crate::config::GatewayHookConfig {
                name: "dsh-push".into(),
                enabled: true,
                kind: crate::config::GatewayHookKind::Webhook,
                url: Some(format!("http://{addr}/sync")),
                method: "POST".into(),
                payload: crate::config::GatewayHookPayload::Chaldea,
                token: Some("top-secret-bearer".into()),
                headers: hdrs,
                ..crate::config::GatewayHookConfig::default()
            },
            crate::config::GatewayHookConfig {
                name: "disabled-gw".into(),
                enabled: false,
                kind: crate::config::GatewayHookKind::Webhook,
                url: Some(format!("http://{addr}/sync")),
                ..crate::config::GatewayHookConfig::default()
            },
        ];

        let store = Arc::new(Store::new());
        let flare = Flare::cli(cfg.flare.clone(), None, Vec::new());
        let app = Arc::new(App::new(cfg, flare, store, keys, None, state_dir));
        let router = router(app);

        // 1. GET /api/config redacts webhook token and header values.
        let (status, cfg_json) = get_json(&router, "/api/config", Some(&secret)).await;
        assert_eq!(status, StatusCode::OK, "{cfg_json}");
        let cfg_text = cfg_json.to_string();
        assert!(!cfg_text.contains("top-secret-bearer"));
        assert!(!cfg_text.contains("do-not-expose"));
        assert_eq!(cfg_json["gateway_hooks"][0]["name"], "dsh-push");
        assert_eq!(cfg_json["gateway_hooks"][0]["has_token"], true);
        assert_eq!(
            cfg_json["gateway_hooks"][0]["header_names"],
            json!(["X-Secret"])
        );

        // 2. GET /api/gateway before any sync.
        let (status, gw_before) = get_json(&router, "/api/gateway", Some(&secret)).await;
        assert_eq!(status, StatusCode::OK, "{gw_before}");
        assert_eq!(gw_before["hooks"][0]["deliveries"], 0);

        // 3. POST /api/gateway/sync with unknown hook returns 404; disabled hook returns 409.
        let (status, _) =
            post_json(&router, "/api/gateway/sync", &secret, r#"{"hook":"nope"}"#).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        let (status, _) = post_json(
            &router,
            "/api/gateway/sync",
            &secret,
            r#"{"hook":"disabled-gw"}"#,
        )
        .await;
        assert_eq!(status, StatusCode::CONFLICT);

        // 4. POST /api/gateway/sync fires configured hook and records audit.
        let (status, sync_res) = post_json(&router, "/api/gateway/sync", &secret, "{}").await;
        assert_eq!(status, StatusCode::OK, "{sync_res}");
        assert_eq!(sync_res["event"], "manual_sync");
        assert_eq!(sync_res["results"][0]["name"], "dsh-push");
        assert_eq!(sync_res["results"][0]["ok"], true);
        assert_eq!(received.lock().unwrap().len(), 1);
        assert_eq!(received.lock().unwrap()[0]["event"], "manual_sync");

        let (status, gw_after) = get_json(&router, "/api/gateway", Some(&secret)).await;
        assert_eq!(status, StatusCode::OK, "{gw_after}");
        assert_eq!(gw_after["hooks"][0]["deliveries"], 1);
        assert_eq!(gw_after["hooks"][0]["last_ok"], true);

        let (status, gw_audit) = get_json(
            &router,
            "/api/audit?category=gateway&event=manual_sync",
            Some(&secret),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{gw_audit}");
        assert_eq!(gw_audit["total"], 1);
        assert_eq!(gw_audit["entries"][0]["event"], "manual_sync");
        assert_eq!(gw_audit["entries"][0]["key"], "ops");

        gw_task.abort();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn concurrent_starts_allow_only_one_and_reject_the_racer() {
        let (router, secret) = cluster_app("race-start", &[], &[]);
        let (res_a, res_b) = tokio::join!(
            post_json(&router, "/api/groups/glm53f/start", &secret, ""),
            post_json(&router, "/api/groups/glm53f/start", &secret, ""),
        );
        let mut statuses = [res_a.0, res_b.0];
        statuses.sort_by_key(|s| s.as_u16());
        assert_eq!(
            statuses,
            [StatusCode::ACCEPTED, StatusCode::CONFLICT],
            "expected exactly one 202 and one 409, got {res_a:?} / {res_b:?}"
        );
        let op = finished(&router, &secret).await;
        assert_eq!(op["state"], "succeeded", "{op}");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn cancellation_during_graceful_drain_aborts_cleanly() {
        let directory =
            std::env::temp_dir().join(format!("chaldea-drain-cancel-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&directory);
        let mut keys = Keys::open(&directory).unwrap();
        let secret = keys.create("aurora").unwrap();
        let flare = Flare::cli(
            PathBuf::from(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fake-flare")),
            Some("sparks".into()),
            vec![
                (
                    "FAKE_FLARE_STATE".to_owned(),
                    directory.join("cluster").display().to_string(),
                ),
                ("FAKE_FLARE_PERIOD".to_owned(), "0.1".to_owned()),
                ("FAKE_FLARE_LOAD".to_owned(), "0.1".to_owned()),
            ],
        );
        let store = Arc::new(Store::new());
        let app = Arc::new(App::new(
            Config {
                start_timeout_seconds: 20,
                ..Config::default()
            },
            flare.clone(),
            store.clone(),
            keys,
            None,
            directory.join("state"),
        ));
        let router = router(app);

        let (status, _) = post_json(&router, "/api/groups/glm53f/start", &secret, "").await;
        assert_eq!(status, StatusCode::ACCEPTED);
        assert_eq!(finished(&router, &secret).await["state"], "succeeded");

        // Keep group busy so drain waits until cancelled.
        let mut busy_sample = flare.metrics_once().await.unwrap();
        for node in &mut busy_sample.nodes {
            for g in &mut node.groups {
                if g.name == "glm53f"
                    && g.rank == 0
                    && let Some(m) = g.metrics.as_mut()
                {
                    g.metrics_at = Some(g.metrics_at.unwrap_or(busy_sample.at) + 1000);
                    m.active = 3;
                    m.pending = 2;
                }
            }
        }
        store.ingest(&busy_sample);

        let (status, body) = post_json(
            &router,
            "/api/groups/glm53f/stop",
            &secret,
            r#"{"drain":true,"drain_timeout_seconds":30}"#,
        )
        .await;
        assert_eq!(status, StatusCode::ACCEPTED, "{body}");
        assert_eq!(body["operation"]["phase"], "draining");

        let (c_status, c_body) = post_json(&router, "/api/operation/cancel", &secret, "").await;
        assert_eq!(c_status, StatusCode::ACCEPTED, "{c_body}");

        let op = finished(&router, &secret).await;
        assert_eq!(op["state"], "cancelled", "{op}");
        let _ = std::fs::remove_dir_all(&directory);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn concurrent_key_reload_and_auth_requests_honor_revocation() {
        let dir = std::env::temp_dir().join(format!("chaldea-key-race-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let mut keys = Keys::open(&dir).unwrap();
        let keep_secret = keys.create("keep").unwrap();
        let revoke_secret = keys.create("ephemeral").unwrap();
        let app = Arc::new(App::new(
            Config::default(),
            Flare::cli(
                PathBuf::from(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fake-flare")),
                Some("sparks".into()),
                Vec::new(),
            ),
            Arc::new(crate::metrics::tests::recorded()),
            keys,
            Some("flare fake".into()),
            dir.join("state"),
        ));
        let router = router(app);

        // Concurrently fire authenticated requests while revoking `ephemeral` on disk.
        let dir_clone = dir.clone();
        let mutator = tokio::task::spawn_blocking(move || {
            let mut disk_keys = Keys::open(&dir_clone).unwrap();
            disk_keys.revoke("ephemeral").unwrap();
            disk_keys.create("fresh").unwrap()
        });
        let mut reqs = Vec::new();
        for i in 0..8 {
            let r = router.clone();
            let k = if i % 2 == 0 {
                keep_secret.clone()
            } else {
                revoke_secret.clone()
            };
            reqs.push(tokio::spawn(async move {
                get_json(&r, "/api/cluster", Some(&k)).await.0
            }));
        }
        let fresh_secret = mutator.await.unwrap();
        for (i, h) in reqs.into_iter().enumerate() {
            let status = h.await.unwrap();
            if i % 2 == 0 {
                assert_eq!(status, StatusCode::OK, "retained key must always succeed");
            } else {
                assert!(
                    matches!(status, StatusCode::OK | StatusCode::UNAUTHORIZED),
                    "unexpected status during concurrent revocation: {status}"
                );
            }
        }
        // After revocation completes on disk, old key is rejected and fresh key is accepted.
        assert_eq!(
            get_json(&router, "/api/cluster", Some(&revoke_secret))
                .await
                .0,
            StatusCode::UNAUTHORIZED
        );
        assert_eq!(
            get_json(&router, "/api/cluster", Some(&fresh_secret))
                .await
                .0,
            StatusCode::OK
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn api_key_scopes_and_expiry_enforce_least_privilege() {
        let dir = std::env::temp_dir().join(format!("chaldea-key-scopes-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let mut keys = Keys::open(&dir).unwrap();
        let ro_secret = keys
            .create_with_options("monitor", KeyScope::Read, None)
            .unwrap();
        let ctrl_secret = keys
            .create_with_options("operator", KeyScope::Control, None)
            .unwrap();
        let admin_secret = keys
            .create_with_options("admin", KeyScope::Admin, None)
            .unwrap();
        // Inject an already-expired key directly into keys.toml to verify 401 rejection.
        let expired_secret = crate::keys::generate().unwrap();
        let existing_toml = std::fs::read_to_string(keys.path()).unwrap();
        std::fs::write(
            keys.path(),
            format!(
                "{existing_toml}\n[[key]]\nname = \"expired\"\nsha256 = \"{}\"\ncreated = 1700000000\nscope = \"admin\"\nexpires_at = 1700000001\n",
                crate::keys::digest(&expired_secret)
            ),
        )
        .unwrap();
        let keys = Keys::open(&dir).unwrap();
        let state_dir = dir.join("state");
        let app = Arc::new(App::new(
            Config::default(),
            Flare::cli(
                PathBuf::from(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fake-flare")),
                Some("sparks".into()),
                Vec::new(),
            ),
            Arc::new(crate::metrics::tests::recorded()),
            keys,
            Some("flare fake".into()),
            state_dir.clone(),
        ));
        let router = router(app);

        // 1. Expired key is rejected with 401 even on read routes.
        assert_eq!(
            get_json(&router, "/api/cluster", Some(&expired_secret))
                .await
                .0,
            StatusCode::UNAUTHORIZED
        );

        // 2. Read-only key can read cluster/groups/services/audit, and dry-run build-command,
        //    but receives 403 on control and admin mutations (including shared-path POST/DELETE).
        for path in [
            "/api/cluster",
            "/api/groups",
            "/api/services",
            "/api/audit",
            "/api/config",
        ] {
            assert_eq!(
                get_json(&router, path, Some(&ro_secret)).await.0,
                StatusCode::OK,
                "read key should access {path}"
            );
        }
        // Also exercise the single read-tier POST route (dry-run command builder).
        let (bc_st, _) = post_json(&router, "/api/groups/build-command", &ro_secret, "{}").await;
        assert_ne!(bc_st, StatusCode::FORBIDDEN);
        assert_ne!(bc_st, StatusCode::UNAUTHORIZED);

        let (st, body) = post_json(&router, "/api/groups/glm53f/start", &ro_secret, "{}").await;
        assert_eq!(st, StatusCode::FORBIDDEN, "{body}");
        assert!(body["error"].as_str().unwrap_or("").contains("control"));
        assert_eq!(
            post_json(&router, "/api/services", &ro_secret, "{}")
                .await
                .0,
            StatusCode::FORBIDDEN
        );
        // Repeated identical 403s AND arbitrary HTTP extension methods from the same key within
        // 60s all collapse into a single deduped audit record per (key, matched_route).
        for _ in 0..10 {
            assert_eq!(
                post_json(&router, "/api/maintenance/reboot", &ro_secret, "{}")
                    .await
                    .0,
                StatusCode::FORBIDDEN
            );
        }
        for i in 0..20 {
            let ext_method = Method::from_bytes(format!("X_FLOOD_{i}").as_bytes()).unwrap();
            let req = axum::http::Request::builder()
                .method(ext_method)
                .uri("/api/maintenance/reboot")
                .header("authorization", format!("Bearer {ro_secret}"))
                .body(Body::empty())
                .unwrap();
            let res = router.clone().oneshot(req).await.unwrap();
            assert_eq!(res.status(), StatusCode::FORBIDDEN);
        }

        // 3. Control key passes auth+scope on control routes (409 idle on cancel proves handler ran)
        //    but receives 403 on admin routes (reboot, model delete, core relocate, service register, group rm).
        assert_eq!(
            get_json(&router, "/api/services", Some(&ctrl_secret))
                .await
                .0,
            StatusCode::OK
        );
        assert_eq!(
            post_json(&router, "/api/operation/cancel", &ctrl_secret, "{}")
                .await
                .0,
            StatusCode::CONFLICT
        );
        for admin_post in [
            "/api/maintenance/reboot",
            "/api/maintenance/update",
            "/api/models/delete",
            "/api/cores/relocate",
            "/api/cores/remove",
            "/api/services",
            "/api/groups/launch",
            "/api/downloads",
        ] {
            let (st, body) = post_json(&router, admin_post, &ctrl_secret, "{}").await;
            assert_eq!(
                st,
                StatusCode::FORBIDDEN,
                "control key must be refused on {admin_post}: {body}"
            );
            assert!(body["error"].as_str().unwrap_or("").contains("admin"));
        }
        // DELETE /api/groups/{name} and DELETE /api/services/{id} also require admin.
        let del_req = axum::http::Request::builder()
            .method(Method::DELETE)
            .uri("/api/groups/glm53f")
            .header("authorization", format!("Bearer {ctrl_secret}"))
            .body(Body::empty())
            .unwrap();
        let del_res = router.clone().oneshot(del_req).await.unwrap();
        assert_eq!(del_res.status(), StatusCode::FORBIDDEN);

        // 4. Admin key passes scope enforcement on admin routes (reaches handler validation, not 403).
        let (st, _) = post_json(&router, "/api/models/delete", &admin_secret, "{}").await;
        assert_ne!(st, StatusCode::FORBIDDEN);
        assert_ne!(st, StatusCode::UNAUTHORIZED);

        // 5. Forbidden attempts are recorded in audit.jsonl under category "auth" and deduplicated
        //    per (key, method, route) within the 60s window.
        let (st, audit_body) = get_json(
            &router,
            "/api/audit?category=auth&event=auth_forbidden",
            Some(&ro_secret),
        )
        .await;
        assert_eq!(st, StatusCode::OK, "{audit_body}");
        let entries = audit_body["entries"].as_array().unwrap();
        let reboot_403_count = entries
            .iter()
            .filter(|e| e["key"] == "monitor" && e["path"] == "/api/maintenance/reboot")
            .count();
        assert_eq!(
            reboot_403_count, 1,
            "10 identical 403s within 60s must dedupe to 1 audit record: {audit_body}"
        );

        // 6. Redacted URL helper strips secret ntfy/webhook paths and userinfo.
        assert_eq!(
            gateway::redact_secret_url("https://ntfy.sh/secret-topic-99"),
            "https://ntfy.sh/<redacted>"
        );
        assert_eq!(
            gateway::redact_secret_url("http://user:pass@127.0.0.1:8080/hook?token=xyz"),
            "http://127.0.0.1:8080/<redacted>"
        );
        assert_eq!(
            gateway::redact_secret_url("http://127.0.0.1:8080"),
            "http://127.0.0.1:8080"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn every_registered_route_has_explicit_scope_classification() {
        let src = include_str!("api.rs");
        let start = src
            .find("pub fn router(app: Arc<App>) -> Router {")
            .expect("router() definition not found");
        let body = &src[start..];
        let protected_end = body
            .find(".route_layer(middleware::from_fn_with_state(")
            .expect("protected router end not found");
        let protected_block = &body[..protected_end];

        let mut pairs: Vec<(Method, String)> = Vec::new();
        let mut cursor = protected_block;
        while let Some(idx) = cursor.find(".route(") {
            cursor = &cursor[idx + 7..];
            let Some(q1) = cursor.find('"') else {
                break;
            };
            let after_q1 = &cursor[q1 + 1..];
            let Some(q2) = after_q1.find('"') else {
                break;
            };
            let path = after_q1[..q2].to_owned();
            // Scan handler expression up to the next `.route(` or end of block.
            let expr_end = after_q1[q2 + 1..]
                .find(".route(")
                .unwrap_or(after_q1.len() - q2 - 1);
            let expr = &after_q1[q2 + 1..q2 + 1 + expr_end];
            if expr.contains("get(") {
                pairs.push((Method::GET, path.clone()));
            }
            if expr.contains("post(") || expr.contains(".post(") {
                pairs.push((Method::POST, path.clone()));
            }
            if expr.contains("delete(") || expr.contains(".delete(") {
                pairs.push((Method::DELETE, path));
            }
        }

        assert_eq!(
            pairs.len(),
            66,
            "expected 66 protected (method, path) pairs in api::router(), got {}: {pairs:?}",
            pairs.len()
        );
        let (mut read_n, mut ctrl_n, mut admin_n) = (0usize, 0usize, 0usize);
        for (method, path) in &pairs {
            let scope = required_scope_explicit(method, path).unwrap_or_else(|| {
                panic!("route {method} {path} is missing from required_scope_explicit")
            });
            match scope {
                KeyScope::Read => read_n += 1,
                KeyScope::Control => ctrl_n += 1,
                KeyScope::Admin => admin_n += 1,
            }
        }
        assert_eq!((read_n, ctrl_n, admin_n), (34, 17, 15));
        // Unclassified routes fail closed to Admin.
        assert_eq!(
            required_scope_explicit(&Method::POST, "/api/future-unclassified"),
            None
        );
        assert_eq!(
            required_scope(&Method::POST, "/api/future-unclassified"),
            KeyScope::Admin
        );
    }

    #[tokio::test]
    async fn self_metrics_exposes_prometheus_and_json_behind_read_auth() {
        let dir = std::env::temp_dir().join(format!("chaldea-self-metrics-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let mut keys = Keys::open(&dir).unwrap();
        let read_secret = keys
            .create_with_options("viewer", KeyScope::Read, None)
            .unwrap();
        let _admin_secret = keys
            .create_with_options("boss", KeyScope::Admin, None)
            .unwrap();
        let store = Arc::new(crate::metrics::tests::recorded());
        let app = Arc::new(App::new(
            Config::default(),
            Flare::cli(PathBuf::from("flare"), None, vec![]),
            store,
            keys,
            Some("0.22.0".into()),
            dir.clone(),
        ));
        let router = router(app);

        // 1. Unauthenticated /api/self-metrics is rejected with 401 and increments unauthorized.
        let res = router
            .clone()
            .oneshot(
                axum::http::Request::builder()
                    .uri("/api/self-metrics")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::UNAUTHORIZED);

        // 2. Unauthenticated /api/health succeeds and is tracked under its matched route.
        let res = router
            .clone()
            .oneshot(
                axum::http::Request::builder()
                    .uri("/api/health")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);

        // 3. Read key attempting a control mutation gets 403 and increments forbidden.
        let res = router
            .clone()
            .oneshot(
                axum::http::Request::builder()
                    .method(Method::POST)
                    .uri("/api/groups/g/start")
                    .header(header::AUTHORIZATION, format!("Bearer {read_secret}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::FORBIDDEN);

        // 4. Unmatched path and custom HTTP verb are bounded to "<unmatched>" and "OTHER".
        let res = router
            .clone()
            .oneshot(
                axum::http::Request::builder()
                    .uri("/api/does-not-exist-12345")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::NOT_FOUND);

        let custom_method = Method::from_bytes(b"PROPFIND").unwrap();
        let res = router
            .clone()
            .oneshot(
                axum::http::Request::builder()
                    .method(custom_method)
                    .uri("/api/health")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::METHOD_NOT_ALLOWED);

        // 5. Default format with read key returns Prometheus 0.0.4 text exposition.
        let res = router
            .clone()
            .oneshot(
                axum::http::Request::builder()
                    .uri("/api/self-metrics")
                    .header(header::AUTHORIZATION, format!("Bearer {read_secret}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        assert_eq!(
            res.headers()
                .get(header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok()),
            Some("text/plain; version=0.0.4; charset=utf-8")
        );
        let bytes = res.into_body().collect().await.unwrap().to_bytes();
        let prom = String::from_utf8(bytes.to_vec()).unwrap();
        assert!(prom.contains("# TYPE chaldea_http_requests_total counter"));
        assert!(prom.contains(
            "chaldea_http_requests_total{method=\"GET\",route=\"/api/health\",status_class=\"2xx\"} 1"
        ));
        assert!(prom.contains(
            "chaldea_http_requests_total{method=\"GET\",route=\"<unmatched>\",status_class=\"4xx\"} 1"
        ));
        assert!(prom.contains(
            "chaldea_http_requests_total{method=\"OTHER\",route=\"/api/health\",status_class=\"4xx\"} 1"
        ));
        assert!(prom.contains("chaldea_http_auth_failures_total{reason=\"unauthorized\"} 1"));
        assert!(prom.contains("chaldea_http_auth_failures_total{reason=\"forbidden\"} 1"));
        assert!(prom.contains("chaldea_api_keys_configured 2"));
        assert!(prom.contains("chaldea_api_keys_active 2"));
        // Secrets and key names must never appear in self-metrics output.
        assert!(!prom.contains(&read_secret));
        assert!(!prom.contains("viewer"));
        assert!(!prom.contains("boss"));

        // 6. ?format=json and Accept: application/json return structured JSON.
        for (uri, accept) in [
            ("/api/self-metrics?format=json", None),
            ("/api/self-metrics", Some("application/json")),
        ] {
            let mut req = axum::http::Request::builder()
                .uri(uri)
                .header(header::AUTHORIZATION, format!("Bearer {read_secret}"));
            if let Some(a) = accept {
                req = req.header(header::ACCEPT, a);
            }
            let res = router
                .clone()
                .oneshot(req.body(Body::empty()).unwrap())
                .await
                .unwrap();
            assert_eq!(res.status(), StatusCode::OK);
            let body: Value =
                serde_json::from_slice(&res.into_body().collect().await.unwrap().to_bytes())
                    .unwrap();
            assert_eq!(body["http"]["auth_failures"]["unauthorized"], 1);
            assert_eq!(body["http"]["auth_failures"]["forbidden"], 1);
            assert_eq!(body["api_keys"]["configured"], 2);
            assert_eq!(body["api_keys"]["active"], 2);
        }

        // 7. Unsupported ?format= returns 400 Bad Request.
        let res = router
            .oneshot(
                axum::http::Request::builder()
                    .uri("/api/self-metrics?format=xml")
                    .header(header::AUTHORIZATION, format!("Bearer {read_secret}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::BAD_REQUEST);

        let _ = std::fs::remove_dir_all(&dir);
    }
}
