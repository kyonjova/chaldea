//! Lightweight unified OpenAI-compatible pass-through router (`[openai]` in `uplink.toml`).
//!
//! Runs on its own dedicated listener (default `0.0.0.0:7979`) exposing *only* `/v1/*`, `/models`,
//! and `/health` with zero `/api/*` cluster-control routes. Routes inference requests dynamically
//! by `"model"` across all actively serving HyperFlare rank-0 endpoints (with least-loaded
//! replica selection for replicated `TP2 + TP2` launches) and streams SSE / chunked responses
//! straight through with zero response buffering and zero extra crate dependencies.

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::Router;
use axum::body::{Body, Bytes};
use axum::extract::rejection::BytesRejection;
use axum::extract::{DefaultBodyLimit, Path as AxumPath, Request, State};
use axum::http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use futures_util::stream;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use crate::api::App;
use crate::config::OpenAiRouterConfig;
use crate::prom::{format_host_header, parse_http_url};

const MAX_UPSTREAM_HEADER_BYTES: usize = 64 * 1024;
const MAX_CHUNK_LINE_BYTES: usize = 4096;
const STREAM_CHUNK_BYTES: usize = 16 * 1024;
const ORBIT_ADDR_CACHE_TTL: Duration = Duration::from_secs(60);

struct OrbitAddrCache {
    loaded_at: Option<Instant>,
    addrs: HashMap<String, String>,
}

/// Shared runtime counters and cached address map for the `[openai]` pass-through router.
pub struct OpenAiRouterState {
    requests_total: AtomicU64,
    errors_total: Arc<AtomicU64>,
    active_streams: Arc<AtomicU64>,
    rr_counter: AtomicUsize,
    orbit_cache: Mutex<OrbitAddrCache>,
    /// Per-group in-flight request counters so bursts between 1–2s metrics ticks spread evenly
    /// across replicated `TP2 + TP2` or `4× TP1` launches.
    inflight_by_group: Mutex<HashMap<String, Arc<AtomicU64>>>,
}

impl Default for OpenAiRouterState {
    fn default() -> Self {
        Self {
            requests_total: AtomicU64::new(0),
            errors_total: Arc::new(AtomicU64::new(0)),
            active_streams: Arc::new(AtomicU64::new(0)),
            rr_counter: AtomicUsize::new(0),
            orbit_cache: Mutex::new(OrbitAddrCache {
                loaded_at: None,
                addrs: HashMap::new(),
            }),
            inflight_by_group: Mutex::new(HashMap::new()),
        }
    }
}

impl OpenAiRouterState {
    /// Snapshot `(active_streams, requests_total, errors_total)` for self-metrics.
    pub fn counters(&self) -> (u64, u64, u64) {
        (
            self.active_streams.load(Ordering::Relaxed),
            self.requests_total.load(Ordering::Relaxed),
            self.errors_total.load(Ordering::Relaxed),
        )
    }
}

struct ActiveStreamGuard {
    active_streams: Arc<AtomicU64>,
    group_inflight: InflightGuard,
}
impl Drop for ActiveStreamGuard {
    fn drop(&mut self) {
        self.active_streams.fetch_sub(1, Ordering::Relaxed);
        let _ = &self.group_inflight;
    }
}

struct InflightGuard(Arc<AtomicU64>);
impl Drop for InflightGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

#[derive(Clone, Debug)]
struct RouteTarget {
    model: String,
    group: String,
    url: String,
    max_model_len: Option<u64>,
    load: u64,
    source: &'static str,
}

fn collect_targets(app: &App) -> Vec<RouteTarget> {
    let mut targets = Vec::new();
    for ep in app.store.active_model_endpoints() {
        let Some(url) = ep.url else { continue };
        let metrics_load = ep.active_requests.saturating_add(ep.pending_requests);
        let local_inflight = app.openai.inflight_count(&ep.group);
        targets.push(RouteTarget {
            model: ep.model,
            group: ep.group,
            url,
            max_model_len: ep.max_model_len,
            load: metrics_load.max(local_inflight),
            source: "flare",
        });
    }
    if app.config.openai.include_http_services {
        for svc in app.services.all_statuses() {
            if svc.kind != "http" || svc.state != "ready" {
                continue;
            }
            let local_inflight = app.openai.inflight_count(&svc.id);
            let metrics_load = svc.running.saturating_add(svc.pending);
            for model in svc.models {
                if model.trim().is_empty() {
                    continue;
                }
                targets.push(RouteTarget {
                    model,
                    group: svc.id.clone(),
                    url: svc.url.clone(),
                    max_model_len: None,
                    load: metrics_load.max(local_inflight),
                    source: "service",
                });
            }
        }
    }
    targets.sort_by(|a, b| a.model.cmp(&b.model).then_with(|| a.group.cmp(&b.group)));
    targets
}

impl OpenAiRouterState {
    fn inflight_count(&self, group: &str) -> u64 {
        self.inflight_by_group
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(group)
            .map_or(0, |c| c.load(Ordering::Relaxed))
    }

    fn acquire_inflight(&self, group: &str) -> InflightGuard {
        let counter = {
            let mut map = self
                .inflight_by_group
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            map.entry(group.to_owned())
                .or_insert_with(|| Arc::new(AtomicU64::new(0)))
                .clone()
        };
        counter.fetch_add(1, Ordering::Relaxed);
        InflightGuard(counter)
    }
    /// Return a cached `orbit.toml` node->IP map, refreshing off the async runtime thread when stale.
    pub(crate) async fn orbit_addrs_snapshot(&self, app: &App) -> HashMap<String, String> {
        {
            let cache = self.orbit_cache.lock().unwrap_or_else(|e| e.into_inner());
            if cache
                .loaded_at
                .is_some_and(|t| t.elapsed() < ORBIT_ADDR_CACHE_TTL)
            {
                return cache.addrs.clone();
            }
        }
        let orbit_cfg = app
            .config
            .ssh
            .orbit_config
            .clone()
            .or_else(|| app.config.orbit_config.clone());
        let fresh = tokio::task::spawn_blocking(move || {
            crate::ssh::load_orbit_addresses(orbit_cfg.as_deref())
        })
        .await
        .unwrap_or_default();
        let mut cache = self.orbit_cache.lock().unwrap_or_else(|e| e.into_inner());
        cache.addrs = fresh.clone();
        cache.loaded_at = Some(Instant::now());
        fresh
    }

    async fn resolve_orbit_host(&self, app: &App, raw_host: &str) -> String {
        if raw_host == "127.0.0.1" || raw_host == "localhost" || raw_host == "::1" {
            return raw_host.to_owned();
        }
        let addrs = self.orbit_addrs_snapshot(app).await;
        addrs
            .get(raw_host)
            .cloned()
            .unwrap_or_else(|| raw_host.to_owned())
    }

    /// Summary block included in `GET /api/gateway`.
    pub fn snapshot(&self, app: &App) -> Value {
        let cfg = &app.config.openai;
        let targets = collect_targets(app);
        let mut by_model: BTreeMap<String, Vec<&RouteTarget>> = BTreeMap::new();
        for t in &targets {
            by_model.entry(t.model.clone()).or_default().push(t);
        }
        let routes: Vec<Value> = by_model
            .into_iter()
            .map(|(model, list)| {
                let groups: Vec<&str> = list.iter().map(|t| t.group.as_str()).collect();
                let urls: Vec<&str> = list.iter().map(|t| t.url.as_str()).collect();
                let max_model_len = list.iter().find_map(|t| t.max_model_len);
                json!({
                    "model": model,
                    "replicas": list.len(),
                    "groups": groups,
                    "endpoints": urls,
                    "max_model_len": max_model_len,
                })
            })
            .collect();
        json!({
            "enabled": cfg.enabled,
            "listen": cfg.listen,
            "public_url": cfg.public_url,
            "require_auth": cfg.require_auth,
            "configured_keys": configured_key_count(cfg),
            "include_http_services": cfg.include_http_services,
            "active_streams": self.active_streams.load(Ordering::Relaxed),
            "requests_total": self.requests_total.load(Ordering::Relaxed),
            "errors_total": self.errors_total.load(Ordering::Relaxed),
            "routes": routes,
        })
    }
}

fn configured_keys(cfg: &OpenAiRouterConfig) -> Vec<String> {
    let mut keys: Vec<String> = cfg
        .api_keys
        .iter()
        .map(|k| k.trim())
        .filter(|k| !k.is_empty())
        .map(str::to_owned)
        .collect();
    if let Some(var) = cfg
        .api_key_env
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        && let Ok(val) = std::env::var(var)
    {
        let trimmed = val.trim();
        if !trimmed.is_empty() && !keys.iter().any(|k| k == trimmed) {
            keys.push(trimmed.to_owned());
        }
    }
    keys
}

pub fn configured_key_count(cfg: &OpenAiRouterConfig) -> usize {
    configured_keys(cfg).len()
}

fn constant_time_key_matches(presented: &str, valid_keys: &[String]) -> bool {
    let presented_digest = Sha256::digest(presented.as_bytes());
    let mut matched = false;
    for candidate in valid_keys {
        let cand_digest = Sha256::digest(candidate.as_bytes());
        let mut diff = 0u8;
        for (a, b) in presented_digest.iter().zip(cand_digest.iter()) {
            diff |= a ^ b;
        }
        if diff == 0 {
            matched = true;
        }
    }
    matched
}

fn openai_error(
    status: StatusCode,
    err_type: &str,
    code: &str,
    message: impl Into<String>,
) -> Response {
    let body = json!({
        "error": {
            "message": message.into(),
            "type": err_type,
            "code": code,
        }
    })
    .to_string();
    (status, [(header::CONTENT_TYPE, "application/json")], body).into_response()
}

async fn authorize_openai(State(app): State<Arc<App>>, request: Request, next: Next) -> Response {
    let cfg = &app.config.openai;
    if !cfg.require_auth {
        return next.run(request).await;
    }
    let valid_keys = configured_keys(cfg);
    if valid_keys.is_empty() {
        return openai_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "server_error",
            "openai_auth_unconfigured",
            "OpenAI router requires authentication ([openai].require_auth = true) but no api_keys or api_key_env is configured",
        );
    }
    let presented = request
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| {
            let (scheme, token) = v.trim().split_once(|c: char| c.is_ascii_whitespace())?;
            scheme
                .eq_ignore_ascii_case("bearer")
                .then_some(token.trim())
                .filter(|t| !t.is_empty())
        })
        .or_else(|| {
            request
                .headers()
                .get("x-api-key")
                .and_then(|v| v.to_str().ok())
                .map(str::trim)
                .filter(|s| !s.is_empty())
        });
    if let Some(tok) = presented
        && constant_time_key_matches(tok, &valid_keys)
    {
        return next.run(request).await;
    }
    let mut resp = openai_error(
        StatusCode::UNAUTHORIZED,
        "authentication_error",
        "invalid_api_key",
        "Invalid or missing API key for Chaldea OpenAI router",
    );
    resp.headers_mut()
        .insert(header::WWW_AUTHENTICATE, HeaderValue::from_static("Bearer"));
    resp
}

async fn health(State(app): State<Arc<App>>) -> Response {
    let targets = collect_targets(&app);
    let unique_models: std::collections::BTreeSet<&str> =
        targets.iter().map(|t| t.model.as_str()).collect();
    let body = json!({
        "status": "ok",
        "models": unique_models.len(),
        "endpoints": targets.len(),
    })
    .to_string();
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/json")],
        body,
    )
        .into_response()
}

fn build_model_object(id: &str, list: &[&RouteTarget]) -> Value {
    let mut obj = json!({
        "id": id,
        "object": "model",
        "owned_by": "chaldea",
    });
    if let Some(max_len) = list.iter().find_map(|t| t.max_model_len) {
        obj["max_model_len"] = json!(max_len);
    }
    obj["chaldea"] = json!({
        "replicas": list.len(),
        "groups": list.iter().map(|t| t.group.as_str()).collect::<Vec<_>>(),
        "source": list[0].source,
    });
    obj
}

async fn list_models(State(app): State<Arc<App>>) -> Response {
    let targets = collect_targets(&app);
    let mut by_model: BTreeMap<String, Vec<&RouteTarget>> = BTreeMap::new();
    for t in &targets {
        by_model.entry(t.model.clone()).or_default().push(t);
    }
    let data: Vec<Value> = by_model
        .into_iter()
        .map(|(id, list)| build_model_object(&id, &list))
        .collect();
    let body = json!({
        "object": "list",
        "data": data,
    })
    .to_string();
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/json")],
        body,
    )
        .into_response()
}

async fn retrieve_model(
    State(app): State<Arc<App>>,
    AxumPath(model_id): AxumPath<String>,
) -> Response {
    let targets = collect_targets(&app);
    let mut matches: Vec<&RouteTarget> = targets.iter().filter(|t| t.model == model_id).collect();
    if matches.is_empty() {
        matches = targets.iter().filter(|t| t.group == model_id).collect();
    }
    if matches.is_empty() {
        return openai_error(
            StatusCode::NOT_FOUND,
            "invalid_request_error",
            "model_not_found",
            format!("Model '{model_id}' is not currently served"),
        );
    }
    let body = build_model_object(&matches[0].model, &matches).to_string();
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/json")],
        body,
    )
        .into_response()
}

/// Rank all serving replicas for `requested_model` from best to worst.
///
/// Exact match on served `model` ID takes priority, with fallback to exact `group` name.
/// Replicas are ordered by ascending effective load (`max(metrics_load, local_inflight)`),
/// with equal-load tiers rotated via round-robin so both `TP2 + TP2` and `4× TP1` bursts
/// spread evenly and connect failures can fail over safely to the next healthy replica.
fn rank_targets<'a>(
    targets: &'a [RouteTarget],
    requested_model: &str,
    rr: &AtomicUsize,
) -> Vec<&'a RouteTarget> {
    let mut matches: Vec<&RouteTarget> = targets
        .iter()
        .filter(|t| t.model == requested_model)
        .collect();
    if matches.is_empty() {
        matches = targets
            .iter()
            .filter(|t| t.group == requested_model)
            .collect();
    }
    if matches.len() <= 1 {
        return matches;
    }
    let mut by_load: BTreeMap<u64, Vec<&RouteTarget>> = BTreeMap::new();
    for t in matches {
        by_load.entry(t.load).or_default().push(t);
    }
    let tick = rr.fetch_add(1, Ordering::Relaxed);
    let mut ordered = Vec::new();
    for (_, mut tier) in by_load {
        if tier.len() > 1 {
            let offset = tick % tier.len();
            tier.rotate_left(offset);
        }
        ordered.extend(tier);
    }
    ordered
}

fn is_hop_by_hop_or_stripped(name: &str) -> bool {
    matches!(
        name.to_ascii_lowercase().as_str(),
        "connection"
            | "keep-alive"
            | "proxy-authenticate"
            | "proxy-authorization"
            | "te"
            | "trailers"
            | "transfer-encoding"
            | "upgrade"
            | "host"
            | "content-length"
            | "authorization"
            | "x-api-key"
    )
}

fn is_hop_by_hop_response_header(name: &str) -> bool {
    matches!(
        name.to_ascii_lowercase().as_str(),
        "connection"
            | "keep-alive"
            | "proxy-authenticate"
            | "proxy-authorization"
            | "te"
            | "trailers"
            | "transfer-encoding"
            | "upgrade"
            | "content-length"
    )
}

/// Parse an upstream `http://` base URL into `(host, port, base_path)`.
/// Requires an explicit `http://` scheme so `https://` and scheme typos (e.g. `htp://`) fail clearly.
fn parse_upstream_http_url(raw: &str) -> Result<(String, u16, String), String> {
    let trimmed = raw.trim();
    if trimmed.starts_with("https://") {
        return Err(format!(
            "HTTPS upstream '{trimmed}' is not supported by the OpenAI pass-through router; use an http:// endpoint on the private LAN"
        ));
    }
    let Some(without_scheme) = trimmed.strip_prefix("http://") else {
        return Err(format!(
            "Upstream URL '{trimmed}' must start with 'http://'"
        ));
    };
    let without_frag = without_scheme
        .split_once('#')
        .map_or(without_scheme, |(b, _)| b);
    let without_query = without_frag
        .split_once('?')
        .map_or(without_frag, |(b, _)| b);
    let (authority, base_path) = match without_query.split_once('/') {
        Some((a, p)) => {
            let clean = p.trim_end_matches('/');
            if clean.is_empty() {
                (a, String::new())
            } else {
                (a, format!("/{clean}"))
            }
        }
        None => (without_query, String::new()),
    };
    let (host, port) = parse_http_url(&format!("http://{authority}"))
        .ok_or_else(|| format!("Cannot parse upstream URL '{trimmed}'"))?;
    Ok((host, port, base_path))
}

async fn proxy_v1_post(
    State(app): State<Arc<App>>,
    method: Method,
    uri: axum::http::Uri,
    headers: HeaderMap,
    body_res: Result<Bytes, BytesRejection>,
) -> Response {
    app.openai.requests_total.fetch_add(1, Ordering::Relaxed);

    let body = match body_res {
        Ok(b) => b,
        Err(rej) => {
            app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
            let code = if rej.status() == StatusCode::PAYLOAD_TOO_LARGE {
                "payload_too_large"
            } else {
                "invalid_body"
            };
            return openai_error(rej.status(), "invalid_request_error", code, rej.body_text());
        }
    };

    let mut parsed: Value = match serde_json::from_slice(&body) {
        Ok(v) => v,
        Err(err) => {
            app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
            return openai_error(
                StatusCode::BAD_REQUEST,
                "invalid_request_error",
                "invalid_json",
                format!("Request body must be valid JSON: {err}"),
            );
        }
    };
    let Some(requested_model) = parsed
        .get("model")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
    else {
        app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
        return openai_error(
            StatusCode::BAD_REQUEST,
            "invalid_request_error",
            "missing_model",
            "Request body must include a non-empty 'model' field",
        );
    };

    let targets = collect_targets(&app);
    let ranked = rank_targets(&targets, &requested_model, &app.openai.rr_counter);
    if ranked.is_empty() {
        app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
        let available: Vec<&str> = targets
            .iter()
            .map(|t| t.model.as_str())
            .collect::<std::collections::BTreeSet<_>>()
            .into_iter()
            .collect();
        let detail = if available.is_empty() {
            format!("Model '{requested_model}' is not currently served (no active models)")
        } else {
            format!(
                "Model '{requested_model}' is not currently served; active models: {}",
                available.join(", ")
            )
        };
        return openai_error(
            StatusCode::NOT_FOUND,
            "invalid_request_error",
            "model_not_found",
            detail,
        );
    }

    let connect_timeout =
        Duration::from_secs(app.config.openai.connect_timeout_seconds.clamp(1, 60));
    let mut connected: Option<(&RouteTarget, TcpStream, String, u16, String, InflightGuard)> = None;
    let mut last_connect_err: Option<(StatusCode, &'static str, String)> = None;

    for candidate in &ranked {
        let (raw_host, port, base_path) = match parse_upstream_http_url(&candidate.url) {
            Ok(parts) => parts,
            Err(msg) => {
                last_connect_err = Some((StatusCode::BAD_GATEWAY, "bad_upstream_url", msg));
                continue;
            }
        };
        let host = app.openai.resolve_orbit_host(&app, &raw_host).await;
        let inflight_guard = app.openai.acquire_inflight(&candidate.group);
        match tokio::time::timeout(connect_timeout, TcpStream::connect((host.as_str(), port))).await
        {
            Ok(Ok(s)) => {
                connected = Some((*candidate, s, host, port, base_path, inflight_guard));
                break;
            }
            Ok(Err(err)) => {
                last_connect_err = Some((
                    StatusCode::BAD_GATEWAY,
                    "upstream_unreachable",
                    format!(
                        "Cannot connect to upstream {} ({host}:{port}): {err}",
                        candidate.group
                    ),
                ));
            }
            Err(_) => {
                last_connect_err = Some((
                    StatusCode::GATEWAY_TIMEOUT,
                    "upstream_timeout",
                    format!(
                        "Timed out connecting to upstream {} ({host}:{port})",
                        candidate.group
                    ),
                ));
            }
        }
    }

    let Some((target, mut stream, host, port, base_path, inflight_guard)) = connected else {
        app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
        let (status, code, msg) = last_connect_err.unwrap_or_else(|| {
            (
                StatusCode::BAD_GATEWAY,
                "upstream_unreachable",
                "No reachable upstream replica".to_owned(),
            )
        });
        return openai_error(status, "server_error", code, msg);
    };
    let _ = stream.set_nodelay(true);

    // If routed via group-name fallback (e.g. "dsv4f" -> "Deepseek-V4.1-Flash-1017"),
    // rewrite `"model"` in the forwarded JSON so strict OpenAI upstreams accept it.
    let forward_body: Bytes = if requested_model != target.model {
        parsed["model"] = json!(target.model);
        Bytes::from(parsed.to_string())
    } else {
        body
    };

    let incoming_pq = uri
        .path_and_query()
        .map(|pq| pq.as_str())
        .unwrap_or("/v1/chat/completions");
    let path_and_query = if !base_path.is_empty() && !incoming_pq.starts_with(&base_path) {
        format!("{base_path}{incoming_pq}")
    } else {
        incoming_pq.to_owned()
    };
    let host_hdr = format_host_header(&host, port);

    let mut req_head = format!(
        "{} {} HTTP/1.1\r\nHost: {}\r\n",
        method.as_str(),
        path_and_query,
        host_hdr
    );
    let mut has_ct = false;
    for (k, v) in &headers {
        let name = k.as_str();
        if is_hop_by_hop_or_stripped(name) {
            continue;
        }
        let Ok(val) = v.to_str() else { continue };
        let clean_val: String = val.chars().filter(|&c| c != '\r' && c != '\n').collect();
        if name.eq_ignore_ascii_case("content-type") {
            has_ct = true;
        }
        req_head.push_str(&format!("{name}: {clean_val}\r\n"));
    }
    if !has_ct {
        req_head.push_str("Content-Type: application/json\r\n");
    }
    req_head.push_str(&format!(
        "Content-Length: {}\r\nConnection: close\r\n\r\n",
        forward_body.len()
    ));

    if let Err(err) = stream.write_all(req_head.as_bytes()).await {
        app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
        return openai_error(
            StatusCode::BAD_GATEWAY,
            "server_error",
            "upstream_write_failed",
            format!("Failed writing request headers to upstream: {err}"),
        );
    }
    if let Err(err) = stream.write_all(&forward_body).await {
        app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
        return openai_error(
            StatusCode::BAD_GATEWAY,
            "server_error",
            "upstream_write_failed",
            format!("Failed writing request body to upstream: {err}"),
        );
    }

    // Read only the upstream response header block before returning so streaming SSE begins immediately.
    let mut header_buf = Vec::with_capacity(2048);
    let mut tmp = [0u8; 4096];
    let header_end = loop {
        if let Some(pos) = header_buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos;
        }
        if header_buf.len() >= MAX_UPSTREAM_HEADER_BYTES {
            app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
            return openai_error(
                StatusCode::BAD_GATEWAY,
                "server_error",
                "upstream_headers_too_large",
                "Upstream response headers exceeded 64 KiB",
            );
        }
        match stream.read(&mut tmp).await {
            Ok(0) => {
                app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
                return openai_error(
                    StatusCode::BAD_GATEWAY,
                    "server_error",
                    "upstream_closed",
                    "Upstream closed connection before sending response headers",
                );
            }
            Ok(n) => header_buf.extend_from_slice(&tmp[..n]),
            Err(err) => {
                app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
                return openai_error(
                    StatusCode::BAD_GATEWAY,
                    "server_error",
                    "upstream_read_failed",
                    format!("Failed reading response headers from upstream: {err}"),
                );
            }
        }
    };

    let header_str = String::from_utf8_lossy(&header_buf[..header_end]);
    let mut lines = header_str.lines();
    let status_code = lines
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|c| c.parse::<u16>().ok())
        .and_then(|c| StatusCode::from_u16(c).ok())
        .unwrap_or(StatusCode::BAD_GATEWAY);

    let mut is_chunked = false;
    let mut content_length: Option<u64> = None;
    let mut resp_builder = Response::builder().status(status_code);
    for line in lines {
        let Some((k, v)) = line.split_once(':') else {
            continue;
        };
        let k_trim = k.trim();
        let v_trim = v.trim();
        if k_trim.eq_ignore_ascii_case("transfer-encoding")
            && v_trim.to_ascii_lowercase().contains("chunked")
        {
            is_chunked = true;
            continue;
        }
        if k_trim.eq_ignore_ascii_case("content-length") {
            if let Ok(n) = v_trim.parse::<u64>() {
                content_length = Some(n);
            }
            continue;
        }
        if is_hop_by_hop_response_header(k_trim) {
            continue;
        }
        if let (Ok(hn), Ok(hv)) = (
            HeaderName::from_bytes(k_trim.as_bytes()),
            HeaderValue::from_str(v_trim),
        ) {
            resp_builder = resp_builder.header(hn, hv);
        }
    }
    if !is_chunked && let Some(len) = content_length {
        resp_builder = resp_builder.header(header::CONTENT_LENGTH, len.to_string());
    }
    if let Ok(hv) = HeaderValue::from_str(&target.group) {
        resp_builder = resp_builder.header("x-chaldea-group", hv);
    }

    if status_code.is_server_error() {
        app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
    }

    let leftover = header_buf.split_off(header_end + 4);
    app.openai.active_streams.fetch_add(1, Ordering::Relaxed);
    let guard = ActiveStreamGuard {
        active_streams: app.openai.active_streams.clone(),
        group_inflight: inflight_guard,
    };
    let errors_total = app.openai.errors_total.clone();

    let body_stream: Body = if is_chunked {
        Body::from_stream(chunked_body_stream(stream, leftover, guard, errors_total))
    } else {
        Body::from_stream(raw_body_stream(
            stream,
            leftover,
            content_length,
            guard,
            errors_total,
        ))
    };

    resp_builder.body(body_stream).unwrap_or_else(|_| {
        openai_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "server_error",
            "response_build_failed",
            "Failed to build streaming response",
        )
    })
}

fn raw_body_stream(
    stream_conn: TcpStream,
    initial: Vec<u8>,
    content_length: Option<u64>,
    guard: ActiveStreamGuard,
    errors_total: Arc<AtomicU64>,
) -> impl futures_util::Stream<Item = Result<Bytes, std::io::Error>> + Send + 'static {
    struct State {
        conn: TcpStream,
        initial: Option<Vec<u8>>,
        remaining: Option<u64>,
        done: bool,
        errors_total: Arc<AtomicU64>,
        _guard: ActiveStreamGuard,
    }
    let state = State {
        conn: stream_conn,
        initial: (!initial.is_empty()).then_some(initial),
        remaining: content_length,
        done: false,
        errors_total,
        _guard: guard,
    };
    stream::unfold(state, |mut st| async move {
        if st.done {
            return None;
        }
        if let Some(mut buf) = st.initial.take() {
            if let Some(rem) = st.remaining.as_mut() {
                let take = (*rem as usize).min(buf.len());
                buf.truncate(take);
                *rem -= take as u64;
            }
            if !buf.is_empty() {
                return Some((Ok(Bytes::from(buf)), st));
            }
        }
        if st.remaining == Some(0) {
            return None;
        }
        let max_read = st
            .remaining
            .map_or(STREAM_CHUNK_BYTES, |r| (r as usize).min(STREAM_CHUNK_BYTES));
        let mut buf = vec![0u8; max_read];
        match st.conn.read(&mut buf).await {
            Ok(0) => {
                st.done = true;
                if st.remaining.is_some_and(|r| r > 0) {
                    st.errors_total.fetch_add(1, Ordering::Relaxed);
                    return Some((
                        Err(std::io::Error::new(
                            std::io::ErrorKind::UnexpectedEof,
                            "upstream closed connection before Content-Length completed",
                        )),
                        st,
                    ));
                }
                None
            }
            Ok(n) => {
                buf.truncate(n);
                if let Some(rem) = st.remaining.as_mut() {
                    *rem = rem.saturating_sub(n as u64);
                }
                Some((Ok(Bytes::from(buf)), st))
            }
            Err(err) => {
                st.done = true;
                st.errors_total.fetch_add(1, Ordering::Relaxed);
                Some((Err(err), st))
            }
        }
    })
}

/// Incremental HTTP/1.1 `Transfer-Encoding: chunked` streaming decoder.
/// Yields payload bytes immediately as they arrive without waiting for full response completion.
fn chunked_body_stream(
    stream_conn: TcpStream,
    initial: Vec<u8>,
    guard: ActiveStreamGuard,
    errors_total: Arc<AtomicU64>,
) -> impl futures_util::Stream<Item = Result<Bytes, std::io::Error>> + Send + 'static {
    enum Phase {
        SizeLine,
        Data(usize),
        TrailingCrlf,
        Done,
    }
    struct State {
        conn: TcpStream,
        buf: Vec<u8>,
        phase: Phase,
        errors_total: Arc<AtomicU64>,
        _guard: ActiveStreamGuard,
    }
    let state = State {
        conn: stream_conn,
        buf: initial,
        phase: Phase::SizeLine,
        errors_total,
        _guard: guard,
    };
    stream::unfold(state, |mut st| async move {
        let mut scratch = [0u8; STREAM_CHUNK_BYTES];
        loop {
            match st.phase {
                Phase::Done => return None,
                Phase::SizeLine => {
                    if let Some(pos) = st.buf.windows(2).position(|w| w == b"\r\n") {
                        let size_line = String::from_utf8_lossy(&st.buf[..pos]);
                        let hex = size_line.split(';').next().unwrap_or("").trim();
                        let Ok(size) = usize::from_str_radix(hex, 16) else {
                            st.phase = Phase::Done;
                            st.errors_total.fetch_add(1, Ordering::Relaxed);
                            return Some((
                                Err(std::io::Error::new(
                                    std::io::ErrorKind::InvalidData,
                                    "malformed upstream chunk size",
                                )),
                                st,
                            ));
                        };
                        st.buf.drain(..pos + 2);
                        if size == 0 {
                            return None;
                        }
                        st.phase = Phase::Data(size);
                        continue;
                    }
                    if st.buf.len() > MAX_CHUNK_LINE_BYTES {
                        st.phase = Phase::Done;
                        st.errors_total.fetch_add(1, Ordering::Relaxed);
                        return Some((
                            Err(std::io::Error::new(
                                std::io::ErrorKind::InvalidData,
                                "upstream chunk size line exceeded 4 KiB",
                            )),
                            st,
                        ));
                    }
                }
                Phase::Data(rem) => {
                    if !st.buf.is_empty() {
                        let take = rem.min(st.buf.len());
                        let out: Vec<u8> = st.buf.drain(..take).collect();
                        let next_rem = rem - take;
                        st.phase = if next_rem == 0 {
                            Phase::TrailingCrlf
                        } else {
                            Phase::Data(next_rem)
                        };
                        return Some((Ok(Bytes::from(out)), st));
                    }
                }
                Phase::TrailingCrlf => {
                    if st.buf.len() >= 2 {
                        if &st.buf[..2] != b"\r\n" {
                            st.phase = Phase::Done;
                            st.errors_total.fetch_add(1, Ordering::Relaxed);
                            return Some((
                                Err(std::io::Error::new(
                                    std::io::ErrorKind::InvalidData,
                                    "malformed chunk terminator (expected CRLF)",
                                )),
                                st,
                            ));
                        }
                        st.buf.drain(..2);
                        st.phase = Phase::SizeLine;
                        continue;
                    }
                }
            }
            match st.conn.read(&mut scratch).await {
                Ok(0) => {
                    st.phase = Phase::Done;
                    st.errors_total.fetch_add(1, Ordering::Relaxed);
                    return Some((
                        Err(std::io::Error::new(
                            std::io::ErrorKind::UnexpectedEof,
                            "upstream closed connection before chunked stream terminator",
                        )),
                        st,
                    ));
                }
                Ok(n) => st.buf.extend_from_slice(&scratch[..n]),
                Err(err) => {
                    st.phase = Phase::Done;
                    st.errors_total.fetch_add(1, Ordering::Relaxed);
                    return Some((Err(err), st));
                }
            }
        }
    })
}

/// Build the dedicated OpenAI-only Axum router (zero `/api/*` control routes).
pub fn router(app: Arc<App>) -> Router {
    let max_body = app.config.openai.max_body_bytes.max(64 * 1024);
    let protected = Router::new()
        .route("/v1/models", get(list_models))
        .route("/v1/models/{id}", get(retrieve_model))
        .route("/models", get(list_models))
        .route("/models/{id}", get(retrieve_model))
        .route("/v1/chat/completions", post(proxy_v1_post))
        .route("/v1/completions", post(proxy_v1_post))
        .route("/v1/embeddings", post(proxy_v1_post))
        .route("/v1/responses", post(proxy_v1_post))
        .route("/v1/{*path}", post(proxy_v1_post))
        .route_layer(middleware::from_fn_with_state(
            app.clone(),
            authorize_openai,
        ));

    Router::new()
        .route("/health", get(health))
        .merge(protected)
        .fallback(|| async {
            openai_error(
                StatusCode::NOT_FOUND,
                "invalid_request_error",
                "not_found",
                "No such route on Chaldea OpenAI router (use /v1/models or /v1/chat/completions)",
            )
        })
        .layer(DefaultBodyLimit::max(max_body))
        .with_state(app)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Config;
    use crate::flare::{Counters, Flare, Sample, SampleGroup, SampleNode};
    use crate::keys::Keys;
    use crate::metrics::Store;
    use crate::prom::{FlareDetail, ModelMetadata};
    use http_body_util::BodyExt;
    use tower::ServiceExt;

    fn make_test_app(name: &str, openai_cfg: OpenAiRouterConfig) -> (Arc<App>, std::path::PathBuf) {
        let dir =
            std::env::temp_dir().join(format!("chaldea-openai-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let mut keys = Keys::open(&dir).unwrap();
        let _admin_secret = keys.create("admin").unwrap();
        let state_dir = dir.join("state");
        std::fs::create_dir_all(&state_dir).unwrap();
        let cfg = Config {
            flare: std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fake-flare"),
            openai: openai_cfg,
            ..Config::default()
        };
        let store = Arc::new(Store::new());
        let flare = Flare::cli(cfg.flare.clone(), None, Vec::new());
        let app = Arc::new(App::new(cfg, flare, store, keys, None, state_dir));
        (app, dir)
    }

    fn make_sample_group(
        group: &str,
        launch: &str,
        model: &str,
        active: u64,
        pending: u64,
    ) -> SampleGroup {
        SampleGroup {
            id: launch.into(),
            name: group.into(),
            rank: 0,
            running: true,
            exit: None,
            uptime_seconds: 60,
            metrics_at: Some(1_796_785_000_000),
            metrics: Some(Counters {
                active,
                pending,
                completed: 10,
                ..Counters::default()
            }),
            model: Some(model.into()),
        }
    }

    fn seed_serving_group(
        store: &Store,
        group: &str,
        model: &str,
        url: &str,
        active: u64,
        pending: u64,
    ) {
        let launch = format!("{group}-20261208-0001");
        let sample = Sample {
            cluster: "sparks".into(),
            at: 1_796_785_000_000,
            nodes: vec![SampleNode {
                name: "spark-0".into(),
                reachable: true,
                error: None,
                gpus: vec![],
                groups: vec![make_sample_group(group, &launch, model, active, pending)],
            }],
        };
        store.ingest(&sample);
        store.set_group_detail(
            group,
            &launch,
            FlareDetail {
                url: url.into(),
                model: ModelMetadata {
                    id: model.into(),
                    max_model_len: Some(131_072),
                    max_concurrency: Some(8),
                    prefill_chunk_size: Some(4096),
                },
                ..FlareDetail::default()
            },
        );
    }

    #[tokio::test]
    async fn streams_chunked_sse_enforces_dedicated_auth_and_handles_missing_models() {
        let upstream = Router::new().route(
            "/v1/chat/completions",
            post(|body: String| async move {
                let parsed: Value = serde_json::from_str(&body).unwrap();
                let model = parsed["model"].as_str().unwrap_or("unknown").to_owned();
                let chunks = stream::iter(vec![
                    Ok::<_, std::io::Error>(Bytes::from(format!(
                        "data: {{\"model\":\"{model}\",\"delta\":\"hel\"}}\n\n"
                    ))),
                    Ok(Bytes::from("data: {\"delta\":\"lo\"}\n\n")),
                    Ok(Bytes::from("data: [DONE]\n\n")),
                ]);
                Response::builder()
                    .status(StatusCode::OK)
                    .header(header::CONTENT_TYPE, "text/event-stream")
                    .body(Body::from_stream(chunks))
                    .unwrap()
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let srv = tokio::spawn(async move {
            let _ = axum::serve(listener, upstream).await;
        });

        let (app, dir) = make_test_app(
            "sse",
            OpenAiRouterConfig {
                enabled: true,
                require_auth: true,
                api_keys: vec!["sk-chaldea-infer".into()],
                ..OpenAiRouterConfig::default()
            },
        );
        seed_serving_group(
            &app.store,
            "dsv4f",
            "Deepseek-V4.1-Flash-1017",
            &format!("http://{addr}"),
            0,
            0,
        );
        let router = router(app.clone());

        // 1. /health is open.
        let resp = router
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/health")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);

        // 2. /v1/models rejects missing/wrong key with 401.
        let resp = router
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/v1/models")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);

        // 3. /v1/models succeeds with dedicated inference key.
        let resp = router
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/v1/models")
                    .header(header::AUTHORIZATION, "Bearer sk-chaldea-infer")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let bytes = resp.into_body().collect().await.unwrap().to_bytes();
        let list: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(list["data"][0]["id"], "Deepseek-V4.1-Flash-1017");
        assert_eq!(list["data"][0]["max_model_len"], 131_072);

        // 4. Unknown model returns OpenAI-formatted 404.
        let resp = router
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/v1/chat/completions")
                    .header(header::AUTHORIZATION, "Bearer sk-chaldea-infer")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(r#"{"model":"nonexistent","messages":[]}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::NOT_FOUND);
        let err_bytes = resp.into_body().collect().await.unwrap().to_bytes();
        let err_json: Value = serde_json::from_slice(&err_bytes).unwrap();
        assert_eq!(err_json["error"]["code"], "model_not_found");

        // 5. Streaming SSE chat completion passes through chunked upstream cleanly.
        let resp = router
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/v1/chat/completions")
                    .header(header::AUTHORIZATION, "Bearer sk-chaldea-infer")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(
                        r#"{"model":"Deepseek-V4.1-Flash-1017","stream":true,"messages":[]}"#,
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(
            resp.headers()
                .get(header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok()),
            Some("text/event-stream")
        );
        assert_eq!(
            resp.headers()
                .get("x-chaldea-group")
                .and_then(|v| v.to_str().ok()),
            Some("dsv4f")
        );
        let sse_bytes = resp.into_body().collect().await.unwrap().to_bytes();
        let sse_text = String::from_utf8_lossy(&sse_bytes);
        assert!(sse_text.contains("Deepseek-V4.1-Flash-1017"));
        assert!(sse_text.contains("data: [DONE]"));
        assert_eq!(app.openai.active_streams.load(Ordering::Relaxed), 0);

        srv.abort();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn picks_least_loaded_replica_for_replicated_tp2_serving() {
        let make_upstream = |tag: &'static str| async move {
            let app = Router::new().route(
                "/v1/chat/completions",
                post(move || async move {
                    (
                        StatusCode::OK,
                        [(header::CONTENT_TYPE, "application/json")],
                        format!(r#"{{"replica":"{tag}"}}"#),
                    )
                }),
            );
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let handle = tokio::spawn(async move {
                let _ = axum::serve(listener, app).await;
            });
            (addr, handle)
        };
        let (addr_a, srv_a) = make_upstream("pair-a").await;
        let (addr_b, srv_b) = make_upstream("pair-b").await;

        let (app, dir) = make_test_app(
            "tp2",
            OpenAiRouterConfig {
                enabled: true,
                require_auth: false,
                ..OpenAiRouterConfig::default()
            },
        );
        // Seed both replicas in a single multi-group sample: pair-a is busy (3 active), pair-b is idle (0).
        let sample = Sample {
            cluster: "sparks".into(),
            at: 1_796_785_000_000,
            nodes: vec![
                SampleNode {
                    name: "spark-0".into(),
                    reachable: true,
                    error: None,
                    gpus: vec![],
                    groups: vec![make_sample_group("glm-a", "glm-a-1", "GLM-5.3-Flash", 3, 1)],
                },
                SampleNode {
                    name: "spark-2".into(),
                    reachable: true,
                    error: None,
                    gpus: vec![],
                    groups: vec![make_sample_group("glm-b", "glm-b-1", "GLM-5.3-Flash", 0, 0)],
                },
            ],
        };
        app.store.ingest(&sample);
        app.store.set_group_detail(
            "glm-a",
            "glm-a-1",
            FlareDetail {
                url: format!("http://{addr_a}"),
                model: ModelMetadata {
                    id: "GLM-5.3-Flash".into(),
                    ..ModelMetadata::default()
                },
                ..FlareDetail::default()
            },
        );
        app.store.set_group_detail(
            "glm-b",
            "glm-b-1",
            FlareDetail {
                url: format!("http://{addr_b}"),
                model: ModelMetadata {
                    id: "GLM-5.3-Flash".into(),
                    ..ModelMetadata::default()
                },
                ..FlareDetail::default()
            },
        );

        let router = router(app.clone());
        let resp = router
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/v1/chat/completions")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(r#"{"model":"GLM-5.3-Flash","messages":[]}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(
            resp.headers()
                .get("x-chaldea-group")
                .and_then(|v| v.to_str().ok()),
            Some("glm-b")
        );
        let body = resp.into_body().collect().await.unwrap().to_bytes();
        let val: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(val["replica"], "pair-b");

        // /v1/models deduplicates the two replicas into one entry with replicas = 2.
        let resp = router
            .oneshot(
                Request::builder()
                    .uri("/v1/models")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let list: Value =
            serde_json::from_slice(&resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
        assert_eq!(list["data"].as_array().unwrap().len(), 1);
        assert_eq!(list["data"][0]["chaldea"]["replicas"], 2);

        srv_a.abort();
        srv_b.abort();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn rewrites_group_alias_model_rejects_https_and_preserves_base_path() {
        // 1. parse_upstream_http_url rejects https://, missing scheme, and scheme typos,
        //    and preserves base paths.
        assert!(parse_upstream_http_url("https://192.0.2.10:8443/v1").is_err());
        assert!(parse_upstream_http_url("192.0.2.10:8080/v1").is_err());
        assert!(parse_upstream_http_url("htp://192.0.2.10:8080/v1").is_err());
        assert_eq!(
            parse_upstream_http_url("http://192.0.2.10:8080/openai/").unwrap(),
            ("192.0.2.10".into(), 8080, "/openai".into())
        );

        // 2. Routing by group alias ("dsv4f") rewrites `"model"` to served model ID.
        let seen_model = Arc::new(Mutex::new(None::<String>));
        let sm = seen_model.clone();
        let upstream = Router::new().route(
            "/v1/chat/completions",
            post(move |body: String| {
                let sm = sm.clone();
                async move {
                    let parsed: Value = serde_json::from_str(&body).unwrap();
                    let m = parsed["model"].as_str().unwrap_or("").to_owned();
                    *sm.lock().unwrap() = Some(m.clone());
                    (
                        StatusCode::OK,
                        [(header::CONTENT_TYPE, "application/json")],
                        format!(r#"{{"received_model":"{m}"}}"#),
                    )
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let srv = tokio::spawn(async move {
            let _ = axum::serve(listener, upstream).await;
        });

        let (app, dir) = make_test_app(
            "alias",
            OpenAiRouterConfig {
                enabled: true,
                require_auth: false,
                ..OpenAiRouterConfig::default()
            },
        );
        seed_serving_group(
            &app.store,
            "dsv4f",
            "Deepseek-V4.1-Flash-1017",
            &format!("http://{addr}"),
            0,
            0,
        );
        let resp = router(app.clone())
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/v1/chat/completions")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(r#"{"model":"dsv4f","messages":[]}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(
            seen_model.lock().unwrap().as_deref(),
            Some("Deepseek-V4.1-Flash-1017")
        );

        srv.abort();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn detects_unexpected_eof_on_truncated_chunked_and_content_length_streams() {
        // 1. Truncated chunked response (no terminating `0\r\n\r\n`).
        let chunk_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let chunk_addr = chunk_listener.local_addr().unwrap();
        let chunk_srv = tokio::spawn(async move {
            let (mut sock, _) = chunk_listener.accept().await.unwrap();
            let mut req = [0u8; 1024];
            let _ = sock.read(&mut req).await;
            let _ = sock
                .write_all(
                    b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nContent-Type: text/event-stream\r\n\r\n5\r\nhello\r\n",
                )
                .await;
            drop(sock);
        });

        let (app, dir) = make_test_app(
            "eof",
            OpenAiRouterConfig {
                enabled: true,
                require_auth: false,
                ..OpenAiRouterConfig::default()
            },
        );
        seed_serving_group(
            &app.store,
            "trunc-chunk",
            "TruncModel",
            &format!("http://{chunk_addr}"),
            0,
            0,
        );
        let resp = router(app.clone())
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/v1/chat/completions")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(r#"{"model":"TruncModel","messages":[]}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        assert!(
            resp.into_body().collect().await.is_err(),
            "truncated chunked stream must error instead of silently completing"
        );
        assert!(app.openai.errors_total.load(Ordering::Relaxed) >= 1);
        chunk_srv.abort();

        // 2. Truncated Content-Length response (claims 50 bytes, sends 5 then closes).
        let cl_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let cl_addr = cl_listener.local_addr().unwrap();
        let cl_srv = tokio::spawn(async move {
            let (mut sock, _) = cl_listener.accept().await.unwrap();
            let mut req = [0u8; 1024];
            let _ = sock.read(&mut req).await;
            let _ = sock
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 50\r\n\r\nshort")
                .await;
            drop(sock);
        });
        let before_errs = app.openai.errors_total.load(Ordering::Relaxed);
        seed_serving_group(
            &app.store,
            "trunc-cl",
            "TruncCL",
            &format!("http://{cl_addr}"),
            0,
            0,
        );
        let resp = router(app.clone())
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/v1/chat/completions")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(r#"{"model":"TruncCL","messages":[]}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        assert!(
            resp.into_body().collect().await.is_err(),
            "truncated Content-Length stream must error"
        );
        assert!(app.openai.errors_total.load(Ordering::Relaxed) > before_errs);

        cl_srv.abort();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn fails_over_on_connect_refused_balances_local_inflight_retrieves_model_and_formats_413()
    {
        // Reserve a port and immediately drop the listener so TCP connect fails with ECONNREFUSED.
        let dead_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let dead_addr = dead_listener.local_addr().unwrap();
        drop(dead_listener);

        let live_app = Router::new().route(
            "/v1/chat/completions",
            post(|| async {
                (
                    StatusCode::OK,
                    [(header::CONTENT_TYPE, "application/json")],
                    r#"{"replica":"live-b"}"#,
                )
            }),
        );
        let live_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let live_addr = live_listener.local_addr().unwrap();
        let live_srv = tokio::spawn(async move {
            let _ = axum::serve(live_listener, live_app).await;
        });

        let (app, dir) = make_test_app(
            "failover",
            OpenAiRouterConfig {
                enabled: true,
                require_auth: false,
                max_body_bytes: 64 * 1024,
                ..OpenAiRouterConfig::default()
            },
        );
        // Replica A has lower metrics load (0) so it is tried first, but its port is dead;
        // Replica B has higher load (2) and is live — failover must succeed seamlessly.
        let sample = Sample {
            cluster: "sparks".into(),
            at: 1_796_785_000_000,
            nodes: vec![
                SampleNode {
                    name: "spark-0".into(),
                    reachable: true,
                    error: None,
                    gpus: vec![],
                    groups: vec![make_sample_group("dead-a", "dead-a-1", "Qwen-TP1", 0, 0)],
                },
                SampleNode {
                    name: "spark-1".into(),
                    reachable: true,
                    error: None,
                    gpus: vec![],
                    groups: vec![make_sample_group("live-b", "live-b-1", "Qwen-TP1", 2, 0)],
                },
            ],
        };
        app.store.ingest(&sample);
        app.store.set_group_detail(
            "dead-a",
            "dead-a-1",
            FlareDetail {
                url: format!("http://{dead_addr}"),
                model: ModelMetadata {
                    id: "Qwen-TP1".into(),
                    ..ModelMetadata::default()
                },
                ..FlareDetail::default()
            },
        );
        app.store.set_group_detail(
            "live-b",
            "live-b-1",
            FlareDetail {
                url: format!("http://{live_addr}"),
                model: ModelMetadata {
                    id: "Qwen-TP1".into(),
                    ..ModelMetadata::default()
                },
                ..FlareDetail::default()
            },
        );

        let r = router(app.clone());

        // 1. Failover succeeds cleanly onto live-b without incrementing errors_total.
        let resp = r
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/v1/chat/completions")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(r#"{"model":"Qwen-TP1","messages":[]}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(
            resp.headers()
                .get("x-chaldea-group")
                .and_then(|v| v.to_str().ok()),
            Some("live-b")
        );
        assert_eq!(app.openai.errors_total.load(Ordering::Relaxed), 0);

        // 2. Local in-flight tracking raises dead-a's effective load above live-b when bursts hit.
        {
            let _g1 = app.openai.acquire_inflight("dead-a");
            let _g2 = app.openai.acquire_inflight("dead-a");
            let _g3 = app.openai.acquire_inflight("dead-a");
            let targets = collect_targets(&app);
            let ranked = rank_targets(&targets, "Qwen-TP1", &app.openai.rr_counter);
            assert_eq!(ranked[0].group, "live-b");
        }
        assert_eq!(app.openai.inflight_count("dead-a"), 0);

        // 3. GET /v1/models/{id} returns single model object or OpenAI 404.
        let resp = r
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/v1/models/Qwen-TP1")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let obj: Value =
            serde_json::from_slice(&resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
        assert_eq!(obj["id"], "Qwen-TP1");
        assert_eq!(obj["chaldea"]["replicas"], 2);

        let resp = r
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/v1/models/nope")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::NOT_FOUND);

        // 4. Exceeding max_body_bytes returns OpenAI JSON 413 error.
        let oversized = vec![b'a'; 70 * 1024];
        let resp = r
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/v1/chat/completions")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(oversized))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::PAYLOAD_TOO_LARGE);
        let err_json: Value =
            serde_json::from_slice(&resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
        assert_eq!(err_json["error"]["code"], "payload_too_large");

        live_srv.abort();
        let _ = std::fs::remove_dir_all(&dir);
    }
}
