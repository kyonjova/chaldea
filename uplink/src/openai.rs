//! Lightweight unified OpenAI-compatible pass-through router (`[openai]` in `uplink.toml`).
//!
//! Runs on its own dedicated listener (default `0.0.0.0:7979`) exposing *only* `/v1/*`, `/models`,
//! and `/health` with zero `/api/*` cluster-control routes. Routes inference requests dynamically
//! by `"model"` across all actively serving HyperFlare rank-0 endpoints (with least-loaded
//! replica selection for replicated `TP2 + TP2` launches) and streams SSE / chunked responses
//! straight through with zero response buffering and zero extra crate dependencies. Also owns the
//! opt-in single-flight on-demand model hotswap coordinator and `idle_return_group` watchdog
//! (`[openai.hotswap]`).

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use axum::Router;
use axum::body::{Body, Bytes};
use axum::extract::rejection::{BytesRejection, PathRejection};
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
use tokio::sync::watch;

use crate::api::App;
use crate::config::{OpenAiHotswapConfig, OpenAiRouterConfig};
use crate::control::{self, OperationEvent, OperationState, Refusal, StopDrain};
use crate::prom::{ModelMetadata, format_host_header, parse_http_url};

const MAX_UPSTREAM_HEADER_BYTES: usize = 64 * 1024;
const MAX_CHUNK_LINE_BYTES: usize = 4096;
const STREAM_CHUNK_BYTES: usize = 16 * 1024;
const ORBIT_ADDR_CACHE_TTL: Duration = Duration::from_secs(60);
/// Readiness wait after `control::switch` succeeds for URL propagation into `app.store` (exceeds
/// `prom::supervise`'s 10s `flare ls` refresh cadence plus one scrape when `orbit run` omits a URL).
const HOTSWAP_READY_GRACE: Duration = Duration::from_secs(15);
const IDLE_WATCHDOG_TICK: Duration = Duration::from_secs(15);
const MODEL_STATUS_ACTIVE: &str = "active";
const MODEL_STATUS_DORMANT: &str = "dormant";

fn now_millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum SwapOutcome {
    Ready,
    Busy { message: String, retry_after: u64 },
    TimedOut(String),
    Failed(String),
}

struct InFlightSwap {
    target_group: String,
    started_at_ms: u64,
    reason: &'static str,
    done_rx: watch::Receiver<Option<SwapOutcome>>,
    waiters: Arc<AtomicUsize>,
}

struct LastSwapRecord {
    group: String,
    /// Monotonic clock for `min_dwell_seconds` cooldown arithmetic (immune to wall-clock jumps).
    completed_at: Instant,
    /// Wall-clock Unix ms exposed in `GET /api/gateway` telemetry.
    completed_at_ms: u64,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct HotswapCounters {
    pub succeeded: u64,
    pub failed: u64,
    pub rejected: u64,
    pub coalesced: u64,
    pub timed_out: u64,
    pub late_succeeded: u64,
    pub idle_returns: u64,
}

struct OrbitAddrCache {
    loaded_at: Option<Instant>,
    addrs: HashMap<String, String>,
}

/// Shared runtime counters, hotswap coordinator, and cached address map for the `[openai]` router.
pub struct OpenAiRouterState {
    requests_total: AtomicU64,
    errors_total: Arc<AtomicU64>,
    active_streams: Arc<AtomicU64>,
    rr_counter: AtomicUsize,
    orbit_cache: Mutex<OrbitAddrCache>,
    /// Per-group in-flight request counters so bursts between 1–2s metrics ticks spread evenly
    /// across replicated `TP2 + TP2` or `4× TP1` launches.
    inflight_by_group: Mutex<HashMap<String, Arc<AtomicU64>>>,
    /// Single-flight on-demand hotswap slot (never locked across `.await`).
    in_flight_swap: Arc<Mutex<Option<InFlightSwap>>>,
    /// Most recent completed hotswap (for `min_dwell_seconds` anti-thrash cooldown & `/api/gateway`).
    last_swap: Arc<Mutex<Option<LastSwapRecord>>>,
    /// Epoch ms of last observed router or Flare inference activity (for `idle_return_group`).
    last_activity_ms: Arc<AtomicU64>,
    hotswaps_succeeded: AtomicU64,
    hotswaps_failed: AtomicU64,
    hotswaps_rejected: AtomicU64,
    hotswaps_coalesced: AtomicU64,
    hotswaps_timed_out: AtomicU64,
    hotswaps_late_succeeded: AtomicU64,
    idle_returns_total: AtomicU64,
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
            in_flight_swap: Arc::new(Mutex::new(None)),
            last_swap: Arc::new(Mutex::new(None)),
            last_activity_ms: Arc::new(AtomicU64::new(now_millis())),
            hotswaps_succeeded: AtomicU64::new(0),
            hotswaps_failed: AtomicU64::new(0),
            hotswaps_rejected: AtomicU64::new(0),
            hotswaps_coalesced: AtomicU64::new(0),
            hotswaps_timed_out: AtomicU64::new(0),
            hotswaps_late_succeeded: AtomicU64::new(0),
            idle_returns_total: AtomicU64::new(0),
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

    /// Snapshot on-demand hotswap counters for `/metrics` and `/api/gateway`.
    pub fn hotswap_counters(&self) -> HotswapCounters {
        HotswapCounters {
            succeeded: self.hotswaps_succeeded.load(Ordering::Relaxed),
            failed: self.hotswaps_failed.load(Ordering::Relaxed),
            rejected: self.hotswaps_rejected.load(Ordering::Relaxed),
            coalesced: self.hotswaps_coalesced.load(Ordering::Relaxed),
            timed_out: self.hotswaps_timed_out.load(Ordering::Relaxed),
            late_succeeded: self.hotswaps_late_succeeded.load(Ordering::Relaxed),
            idle_returns: self.idle_returns_total.load(Ordering::Relaxed),
        }
    }

    /// Snapshot `(in_flight_requests, swap_in_flight)` across pre-header per-group counters,
    /// active streaming responses, and any in-flight hotswap. Uses `per_group.max(streams)` rather
    /// than a sum because a streaming request holds its `InflightGuard` across the entire body and
    /// is therefore counted in both counters, whereas pre-header/non-streaming requests appear in
    /// only one. Used by `fleet_down` to refuse unloading while proxied requests or hotswaps run.
    pub fn in_flight_activity(&self) -> (u64, bool) {
        let streams = self.active_streams.load(Ordering::Relaxed);
        let per_group: u64 = self
            .inflight_by_group
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .values()
            .map(|c| c.load(Ordering::Relaxed))
            .sum();
        let swap_active = self
            .in_flight_swap
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_some();
        (per_group.max(streams), swap_active)
    }

    fn touch_activity(&self) {
        self.last_activity_ms.store(now_millis(), Ordering::Relaxed);
    }
}

struct ActiveStreamGuard {
    active_streams: Arc<AtomicU64>,
    last_activity_ms: Arc<AtomicU64>,
    group_inflight: InflightGuard,
}
impl Drop for ActiveStreamGuard {
    fn drop(&mut self) {
        self.active_streams.fetch_sub(1, Ordering::Relaxed);
        self.last_activity_ms.store(now_millis(), Ordering::Relaxed);
        let _ = &self.group_inflight;
    }
}

struct WaiterGuard(Arc<AtomicUsize>);
impl Drop for WaiterGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

struct InFlightSwapGuard {
    slot: Arc<Mutex<Option<InFlightSwap>>>,
    done_tx: watch::Sender<Option<SwapOutcome>>,
    finished: bool,
}
impl InFlightSwapGuard {
    fn complete(mut self, outcome: SwapOutcome) {
        self.finished = true;
        *self.slot.lock().unwrap_or_else(|e| e.into_inner()) = None;
        let _ = self.done_tx.send(Some(outcome));
    }
}
impl Drop for InFlightSwapGuard {
    fn drop(&mut self) {
        if !self.finished {
            *self.slot.lock().unwrap_or_else(|e| e.into_inner()) = None;
            let _ = self.done_tx.send(Some(SwapOutcome::Failed(
                "on-demand hotswap task aborted unexpectedly".to_owned(),
            )));
        }
    }
}

pub(crate) struct InflightGuard(Arc<AtomicU64>);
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
    model_meta: Option<ModelMetadata>,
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
            model_meta: ep.model_meta,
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
                    model_meta: None,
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

    pub(crate) fn acquire_inflight(&self, group: &str) -> InflightGuard {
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
                let modality = list
                    .iter()
                    .find_map(|t| t.model_meta.as_ref().and_then(|m| m.modality.as_deref()));
                json!({
                    "model": model,
                    "replicas": list.len(),
                    "groups": groups,
                    "endpoints": urls,
                    "max_model_len": max_model_len,
                    "modality": modality,
                })
            })
            .collect();
        let hs = &cfg.hotswap;
        let active_swap = self
            .in_flight_swap
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
            .map(|s| {
                json!({
                    "target_group": s.target_group,
                    "started_at": s.started_at_ms,
                    "reason": s.reason,
                    "waiters": s.waiters.load(Ordering::Acquire),
                })
            });
        let (last_swap_group, last_swap_at) = self
            .last_swap
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
            .map_or((None, None), |r| {
                (Some(r.group.clone()), Some(r.completed_at_ms))
            });
        let hc = self.hotswap_counters();
        let mut hotswap_json = hs.policy_snapshot();
        hotswap_json.insert("active_swap".into(), json!(active_swap));
        hotswap_json.insert("last_swap_group".into(), json!(last_swap_group));
        hotswap_json.insert("last_swap_at".into(), json!(last_swap_at));
        hotswap_json.insert(
            "counters".into(),
            json!({
                "succeeded": hc.succeeded,
                "failed": hc.failed,
                "rejected": hc.rejected,
                "coalesced": hc.coalesced,
                "timed_out": hc.timed_out,
                "late_succeeded": hc.late_succeeded,
                "idle_returns": hc.idle_returns,
            }),
        );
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
            "hotswap": Value::Object(hotswap_json),
        })
    }
}

/// Pre-normalized, non-empty allowlist and alias map resolved once per request.
struct HotswapPolicy {
    allowed: BTreeSet<String>,
    model_map: BTreeMap<String, String>,
}

impl HotswapPolicy {
    fn resolve(cfg: &OpenAiHotswapConfig) -> Option<Self> {
        if !cfg.enabled {
            return None;
        }
        let allowed = cfg.normalized_allowed_groups();
        if allowed.is_empty() {
            return None;
        }
        let model_map = cfg.normalized_model_map(&allowed);
        Some(Self { allowed, model_map })
    }

    /// Resolve `requested_model` via explicit `model_map` alias only.
    fn alias_target(&self, requested_model: &str) -> Option<&str> {
        let trimmed = requested_model.trim();
        (!trimmed.is_empty())
            .then(|| self.model_map.get(trimmed).map(String::as_str))
            .flatten()
    }

    /// Resolve `requested_model` via `model_map` alias, allowlisted group name, or last-seen model ID.
    fn resolve_target(&self, app: &App, requested_model: &str) -> Option<String> {
        let trimmed = requested_model.trim();
        if trimmed.is_empty() {
            return None;
        }
        if let Some(target) = self.model_map.get(trimmed) {
            return Some(target.clone());
        }
        if self.allowed.contains(trimmed) {
            return Some(trimmed.to_owned());
        }
        let known = app.store.known_group_models_for(&self.allowed);
        for group in &self.allowed {
            if let Some((known_model, _)) = known.get(group)
                && known_model == trimmed
            {
                return Some(group.clone());
            }
        }
        None
    }
}

#[derive(Clone, Debug)]
struct DormantHotswapEntry {
    id: String,
    group: String,
    model_meta: Option<ModelMetadata>,
}

/// Collect dormant hotswappable model IDs (not already live in `live_models`) for `/v1/models`
/// and `/model/info` discovery.
fn collect_dormant_hotswap_entries(
    app: &App,
    policy: &HotswapPolicy,
    targets: &[RouteTarget],
    live_models: &BTreeSet<String>,
) -> Vec<DormantHotswapEntry> {
    let live_groups: BTreeSet<&str> = targets.iter().map(|t| t.group.as_str()).collect();
    let known = app.store.known_group_models_for(&policy.allowed);

    let mut entries: BTreeMap<String, DormantHotswapEntry> = BTreeMap::new();
    let mut mapped_groups: BTreeSet<String> = BTreeSet::new();

    for (alias, group) in &policy.model_map {
        mapped_groups.insert(group.clone());
        if live_models.contains(alias) || live_groups.contains(group.as_str()) {
            continue;
        }
        let model_meta = known.get(group).and_then(|(_, m)| m.clone());
        entries.insert(
            alias.clone(),
            DormantHotswapEntry {
                id: alias.clone(),
                group: group.clone(),
                model_meta,
            },
        );
    }

    for group in &policy.allowed {
        if live_groups.contains(group.as_str()) {
            continue;
        }
        if let Some((known_model, meta)) = known.get(group) {
            if !live_models.contains(known_model) && !entries.contains_key(known_model) {
                entries.insert(
                    known_model.clone(),
                    DormantHotswapEntry {
                        id: known_model.clone(),
                        group: group.clone(),
                        model_meta: meta.clone(),
                    },
                );
            }
        } else if !mapped_groups.contains(group)
            && !live_models.contains(group)
            && !entries.contains_key(group)
        {
            entries.insert(
                group.clone(),
                DormantHotswapEntry {
                    id: group.clone(),
                    group: group.clone(),
                    model_meta: None,
                },
            );
        }
    }

    entries.into_values().collect()
}

fn openai_error_retry_after(
    status: StatusCode,
    err_type: &str,
    code: &str,
    message: impl Into<String>,
    retry_after_secs: u64,
) -> Response {
    let mut resp = openai_error(status, err_type, code, message);
    if let Ok(hv) = HeaderValue::from_str(&retry_after_secs.max(1).to_string()) {
        resp.headers_mut().insert(header::RETRY_AFTER, hv);
    }
    resp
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

/// Pick the most informative `ModelMetadata` across replicas deterministically so rolling updates
/// or replica group-name ordering never flip advertised capabilities (M3).
fn select_canonical_meta<'a>(list: &[&'a RouteTarget]) -> Option<&'a ModelMetadata> {
    list.iter()
        .filter_map(|t| t.model_meta.as_ref())
        .max_by_key(|m| {
            let has_explicit_mod = usize::from(
                m.modality.is_some()
                    || !m.input_modalities.is_empty()
                    || !m.output_modalities.is_empty(),
            );
            (
                has_explicit_mod,
                usize::from(m.produces_image()),
                m.supported_endpoints().len(),
                m.resolutions.len(),
                usize::from(m.image_editing),
                usize::from(m.steps.is_some()),
                usize::from(m.max_model_len.is_some()),
            )
        })
}

fn attach_meta_fields(obj: &mut Value, meta: &ModelMetadata) {
    let has_modality = meta.modality.is_some()
        || !meta.input_modalities.is_empty()
        || !meta.output_modalities.is_empty();
    if has_modality {
        let modality_str = meta.modality.clone().unwrap_or_else(|| {
            format!(
                "{}->{}",
                meta.input_modalities.join("+"),
                meta.output_modalities.join("+")
            )
        });
        obj["architecture"] = json!({
            "modality": modality_str,
            "input_modalities": meta.input_modalities,
            "output_modalities": meta.output_modalities,
        });
    }
    if has_modality || meta.produces_image() {
        let mut flare = serde_json::Map::new();
        if !meta.input_modalities.is_empty() {
            flare.insert("input_modalities".into(), json!(meta.input_modalities));
        }
        if !meta.output_modalities.is_empty() {
            flare.insert("output_modalities".into(), json!(meta.output_modalities));
        }
        if meta.produces_image() {
            flare.insert("resolutions".into(), json!(meta.resolutions));
            if let Some(ref def_res) = meta.default_resolution {
                flare.insert("default_resolution".into(), json!(def_res));
            }
            flare.insert("image_editing".into(), json!(meta.image_editing));
        }
        if let Some(ref steps) = meta.steps {
            flare.insert(
                "steps".into(),
                json!({
                    "default": steps.default,
                    "min": steps.min,
                    "max": steps.max,
                }),
            );
        }
        obj["flare"] = Value::Object(flare);
    }
}

fn build_model_object(id: &str, list: &[&RouteTarget], hotswap_enabled: bool) -> Value {
    let mut obj = json!({
        "id": id,
        "object": "model",
        "owned_by": "chaldea",
    });
    if let Some(max_len) = list.iter().filter_map(|t| t.max_model_len).max() {
        obj["max_model_len"] = json!(max_len);
    }
    if let Some(meta) = select_canonical_meta(list) {
        attach_meta_fields(&mut obj, meta);
    }
    let mut chaldea = serde_json::Map::new();
    chaldea.insert("replicas".into(), json!(list.len()));
    chaldea.insert(
        "groups".into(),
        json!(list.iter().map(|t| t.group.as_str()).collect::<Vec<_>>()),
    );
    chaldea.insert("source".into(), json!(list[0].source));
    if hotswap_enabled {
        chaldea.insert("status".into(), json!(MODEL_STATUS_ACTIVE));
    }
    obj["chaldea"] = Value::Object(chaldea);
    obj
}

fn build_dormant_model_object(entry: &DormantHotswapEntry) -> Value {
    let mut obj = json!({
        "id": entry.id,
        "object": "model",
        "owned_by": "chaldea",
    });
    if let Some(ref meta) = entry.model_meta {
        if let Some(max_len) = meta.max_model_len {
            obj["max_model_len"] = json!(max_len);
        }
        attach_meta_fields(&mut obj, meta);
    }
    obj["chaldea"] = json!({
        "replicas": 0,
        "groups": [entry.group],
        "source": "hotswap",
        "status": MODEL_STATUS_DORMANT,
        "hotswap": true,
    });
    obj
}

fn build_model_info_from_meta(
    id: &str,
    meta: Option<&ModelMetadata>,
    max_input_tokens: Option<u64>,
    status: Option<&'static str>,
) -> Value {
    let mode = meta.map_or("chat", ModelMetadata::litellm_mode);
    let supported_endpoints: Vec<&'static str> = match meta {
        Some(m) => m.supported_endpoints(),
        None => vec![
            "/v1/chat/completions",
            "/v1/responses",
            "/v1/messages",
            "/v1/completions",
        ],
    };
    let supports_vision = meta.is_some_and(ModelMetadata::accepts_image);
    let mut info = serde_json::Map::new();
    info.insert("mode".into(), json!(mode));
    info.insert("supported_endpoints".into(), json!(supported_endpoints));
    info.insert("supports_vision".into(), json!(supports_vision));
    if let Some(st) = status {
        info.insert("chaldea_status".into(), json!(st));
    }
    if meta.is_none_or(ModelMetadata::produces_text)
        && let Some(max_len) = max_input_tokens
    {
        info.insert("max_input_tokens".into(), json!(max_len));
    }
    if let Some(m) = meta
        && m.produces_image()
    {
        info.insert("supported_sizes".into(), json!(m.resolutions));
        if let Some(ref def_res) = m.default_resolution {
            info.insert("default_size".into(), json!(def_res));
        }
    }
    json!({
        "model_name": id,
        "model_info": Value::Object(info),
    })
}

fn build_model_info_object(id: &str, list: &[&RouteTarget], hotswap_enabled: bool) -> Value {
    let meta = select_canonical_meta(list);
    let max_len = list.iter().filter_map(|t| t.max_model_len).max();
    build_model_info_from_meta(
        id,
        meta,
        max_len,
        hotswap_enabled.then_some(MODEL_STATUS_ACTIVE),
    )
}

/// Include active `model_map` aliases pointing to currently live groups so `/v1/models` stays
/// stable across swaps even when the alias differs from the upstream served model ID.
fn collect_active_alias_targets<'a>(
    policy: &HotswapPolicy,
    targets: &'a [RouteTarget],
    by_model: &BTreeMap<String, Vec<&'a RouteTarget>>,
) -> BTreeMap<String, Vec<&'a RouteTarget>> {
    let mut extra = BTreeMap::new();
    for (alias, group) in &policy.model_map {
        if by_model.contains_key(alias) {
            continue;
        }
        let matching: Vec<&'a RouteTarget> = targets.iter().filter(|t| t.group == *group).collect();
        if !matching.is_empty() {
            extra.insert(alias.clone(), matching);
        }
    }
    extra
}

async fn list_model_info(State(app): State<Arc<App>>) -> Response {
    let targets = collect_targets(&app);
    let hotswap_enabled = app.config.openai.hotswap.enabled;
    let policy = HotswapPolicy::resolve(&app.config.openai.hotswap);
    let mut by_model: BTreeMap<String, Vec<&RouteTarget>> = BTreeMap::new();
    for t in &targets {
        by_model.entry(t.model.clone()).or_default().push(t);
    }
    if let Some(ref policy) = policy {
        for (alias, list) in collect_active_alias_targets(policy, &targets, &by_model) {
            by_model.insert(alias, list);
        }
    }
    let live_ids: BTreeSet<String> = by_model.keys().cloned().collect();
    let mut data: Vec<Value> = by_model
        .into_iter()
        .map(|(id, list)| build_model_info_object(&id, &list, hotswap_enabled))
        .collect();
    if let Some(ref policy) = policy {
        for dormant in collect_dormant_hotswap_entries(&app, policy, &targets, &live_ids) {
            let max_len = dormant.model_meta.as_ref().and_then(|m| m.max_model_len);
            data.push(build_model_info_from_meta(
                &dormant.id,
                dormant.model_meta.as_ref(),
                max_len,
                Some(MODEL_STATUS_DORMANT),
            ));
        }
    }
    let body = json!({ "data": data }).to_string();
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/json")],
        body,
    )
        .into_response()
}

async fn list_models(State(app): State<Arc<App>>) -> Response {
    let targets = collect_targets(&app);
    let hotswap_enabled = app.config.openai.hotswap.enabled;
    let policy = HotswapPolicy::resolve(&app.config.openai.hotswap);
    let mut by_model: BTreeMap<String, Vec<&RouteTarget>> = BTreeMap::new();
    for t in &targets {
        by_model.entry(t.model.clone()).or_default().push(t);
    }
    if let Some(ref policy) = policy {
        for (alias, list) in collect_active_alias_targets(policy, &targets, &by_model) {
            by_model.insert(alias, list);
        }
    }
    let live_ids: BTreeSet<String> = by_model.keys().cloned().collect();
    let mut data: Vec<Value> = by_model
        .into_iter()
        .map(|(id, list)| build_model_object(&id, &list, hotswap_enabled))
        .collect();
    if let Some(ref policy) = policy {
        for dormant in collect_dormant_hotswap_entries(&app, policy, &targets, &live_ids) {
            data.push(build_dormant_model_object(&dormant));
        }
    }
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
    path_res: Result<AxumPath<String>, PathRejection>,
) -> Response {
    let AxumPath(model_id) = match path_res {
        Ok(p) => p,
        Err(rej) => {
            return openai_error(
                StatusCode::BAD_REQUEST,
                "invalid_request_error",
                "invalid_path",
                rej.body_text(),
            );
        }
    };
    let targets = collect_targets(&app);
    let hotswap_enabled = app.config.openai.hotswap.enabled;
    let policy = HotswapPolicy::resolve(&app.config.openai.hotswap);
    let mapped_group = policy.as_ref().and_then(|p| p.alias_target(&model_id));
    let mut matched_by_alias = false;
    let mut matches: Vec<&RouteTarget> = targets.iter().filter(|t| t.model == model_id).collect();
    if matches.is_empty() {
        matches = targets.iter().filter(|t| t.group == model_id).collect();
    }
    if matches.is_empty()
        && let Some(g) = mapped_group
    {
        matches = targets.iter().filter(|t| t.group == g).collect();
        matched_by_alias = !matches.is_empty();
    }
    if !matches.is_empty() {
        let response_id = if matched_by_alias {
            model_id.trim()
        } else {
            matches[0].model.as_str()
        };
        let body = build_model_object(response_id, &matches, hotswap_enabled).to_string();
        return (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "application/json")],
            body,
        )
            .into_response();
    }
    if let Some(ref policy) = policy {
        let live_ids: BTreeSet<String> = targets.iter().map(|t| t.model.clone()).collect();
        if let Some(dormant) = collect_dormant_hotswap_entries(&app, policy, &targets, &live_ids)
            .into_iter()
            .find(|d| d.id == model_id.trim() || d.group == model_id.trim())
        {
            let body = build_dormant_model_object(&dormant).to_string();
            return (
                StatusCode::OK,
                [(header::CONTENT_TYPE, "application/json")],
                body,
            )
                .into_response();
        }
    }
    openai_error(
        StatusCode::NOT_FOUND,
        "invalid_request_error",
        "model_not_found",
        format!("Model '{model_id}' is not currently served"),
    )
}

/// Rank all serving replicas for `requested_model` from best to worst.
///
/// Exact match on served `model` ID takes priority, with fallback to exact `group` name and an
/// optional `model_map`-resolved target group. Replicas are ordered by ascending effective load
/// (`max(metrics_load, local_inflight)`), with equal-load tiers rotated via round-robin so both
/// `TP2 + TP2` and `4× TP1` bursts spread evenly and connect failures can fail over safely.
fn rank_targets<'a>(
    targets: &'a [RouteTarget],
    requested_model: &str,
    mapped_group: Option<&str>,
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
    if matches.is_empty()
        && let Some(g) = mapped_group
    {
        matches = targets.iter().filter(|t| t.group == g).collect();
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

fn is_multipart_form_data(headers: &HeaderMap) -> bool {
    headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .and_then(|ct| ct.split(';').next())
        .is_some_and(|mime| mime.trim().eq_ignore_ascii_case("multipart/form-data"))
}

fn extract_multipart_boundary(content_type: &str) -> Option<String> {
    let mut parts = content_type.split(';');
    let mime = parts.next()?.trim();
    if !mime.eq_ignore_ascii_case("multipart/form-data") {
        return None;
    }
    for param in parts {
        let Some((k, v)) = param.split_once('=') else {
            continue;
        };
        if !k.trim().eq_ignore_ascii_case("boundary") {
            continue;
        }
        let mut val = v.trim();
        if val.len() >= 2 && val.starts_with('"') && val.ends_with('"') {
            val = &val[1..val.len() - 1];
        }
        if val.is_empty() || val.len() > 256 || val.contains('\r') || val.contains('\n') {
            return None;
        }
        return Some(val.to_owned());
    }
    None
}

fn find_bytes(haystack: &[u8], needle: &[u8], start: usize) -> Option<usize> {
    if needle.is_empty() || start + needle.len() > haystack.len() {
        return None;
    }
    haystack[start..]
        .windows(needle.len())
        .position(|w| w == needle)
        .map(|off| start + off)
}

enum BoundaryKind {
    Part { headers_start: usize },
    Closing,
}

fn is_header_token_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric()
        || matches!(
            b,
            b'!' | b'#'
                | b'$'
                | b'%'
                | b'&'
                | b'\''
                | b'*'
                | b'+'
                | b'-'
                | b'.'
                | b'^'
                | b'_'
                | b'`'
                | b'|'
                | b'~'
        )
}

fn locate_part_headers(body: &[u8], pos: usize) -> Option<(usize, usize)> {
    const MAX_PART_HEADER_BYTES: usize = 16 * 1024;
    if body[pos..].starts_with(b"\r\n") {
        return Some((pos, pos + 2));
    }
    if body[pos..].starts_with(b"\n") {
        return Some((pos, pos + 1));
    }
    let search_end = (pos + MAX_PART_HEADER_BYTES).min(body.len());
    let slice = &body[..search_end];
    let crlf = find_bytes(slice, b"\r\n\r\n", pos).map(|p| (p, p + 4));
    let lf = find_bytes(slice, b"\n\n", pos).map(|p| (p, p + 2));
    let (headers_end, body_start) = match (crlf, lf) {
        (Some(a), Some(b)) => {
            if a.0 <= b.0 {
                a
            } else {
                b
            }
        }
        (Some(a), None) => a,
        (None, Some(b)) => b,
        (None, None) => return None,
    };
    // Validate that every header line inside this candidate block is plausible MIME header syntax,
    // preventing random binary image bytes following a `--boundary` lookalike from spoofing a part.
    let header_block = &body[pos..headers_end];
    let mut saw_header = false;
    for raw_line in header_block.split(|&b| b == b'\n') {
        let line = raw_line.strip_suffix(b"\r").unwrap_or(raw_line);
        if line.is_empty() {
            return None;
        }
        if matches!(line[0], b' ' | b'\t') {
            if !saw_header {
                return None;
            }
            continue;
        }
        let colon = line.iter().position(|&b| b == b':')?;
        if colon == 0 || !line[..colon].iter().all(|&b| is_header_token_byte(b)) {
            return None;
        }
        if line[colon + 1..].contains(&0) {
            return None;
        }
        saw_header = true;
    }
    saw_header.then_some((headers_end, body_start))
}

fn classify_boundary_after(body: &[u8], after_delim: usize) -> Option<BoundaryKind> {
    let rest = &body[after_delim..];
    if let Some(after_close) = rest.strip_prefix(b"--") {
        let mut i = 0;
        while i < after_close.len() && matches!(after_close[i], b' ' | b'\t') {
            i += 1;
        }
        let tail = &after_close[i..];
        if tail.is_empty() || tail.starts_with(b"\r\n") || tail.starts_with(b"\n") {
            return Some(BoundaryKind::Closing);
        }
        return None;
    }
    let mut pos = after_delim;
    while pos < body.len() && matches!(body[pos], b' ' | b'\t') {
        pos += 1;
    }
    if body[pos..].starts_with(b"\r\n") {
        pos += 2;
    } else if body[pos..].starts_with(b"\n") {
        pos += 1;
    } else {
        return None;
    }
    locate_part_headers(body, pos)?;
    Some(BoundaryKind::Part { headers_start: pos })
}

fn is_nonempty_rfc5987_value(raw: &str) -> bool {
    let trimmed = raw.trim();
    if let Some((_, rest)) = trimmed.split_once('\'')
        && let Some((_, encoded)) = rest.split_once('\'')
    {
        return !encoded.trim().is_empty();
    }
    !trimmed.is_empty()
}

fn parse_disposition_field_name(headers_bytes: &[u8]) -> Option<String> {
    let headers_text = String::from_utf8_lossy(headers_bytes);
    for line in headers_text.lines() {
        let Some((k, v)) = line.split_once(':') else {
            continue;
        };
        if !k.trim().eq_ignore_ascii_case("content-disposition") {
            continue;
        }
        let mut field_name: Option<String> = None;
        let mut has_nonempty_filename = false;
        for param in v.split(';').skip(1) {
            let Some((pk, pv)) = param.split_once('=') else {
                continue;
            };
            let pk = pk.trim();
            let mut pv = pv.trim();
            if pv.len() >= 2 && pv.starts_with('"') && pv.ends_with('"') {
                pv = &pv[1..pv.len() - 1];
            }
            if pk.eq_ignore_ascii_case("name") {
                field_name = Some(pv.to_owned());
            } else if (pk.eq_ignore_ascii_case("filename") && !pv.trim().is_empty())
                || (pk.eq_ignore_ascii_case("filename*") && is_nonempty_rfc5987_value(pv))
            {
                has_nonempty_filename = true;
            }
        }
        if !has_nonempty_filename {
            return field_name;
        }
    }
    None
}

const MAX_MULTIPART_PARTS: usize = 64;

struct MultipartScan {
    model: Option<String>,
    model_ranges: Vec<std::ops::Range<usize>>,
    first_boundary_offset: Option<usize>,
}

/// Byte-safe zero-copy scanner for `"model"` form fields in a `multipart/form-data` body.
///
/// Scans raw bytes without UTF-8 validating binary image parts (`image`, `image[]`, `mask`),
/// ignores `--<boundary>` lookalikes embedded inside image payloads (H2), treats `filename=""`
/// and `filename*=UTF-8''` as absent (M4/L1), caps part count to bound scan work (M1), errors
/// explicitly on non-UTF-8 or conflicting duplicate `"model"` fields (M4/L2), and returns all
/// `"model"` value byte ranges plus the first boundary offset so both alias rewrites and
/// omitted-model injections preserve every uploaded image byte bit-for-bit.
/// Per RFC 2046, a client is responsible for choosing a boundary absent from its payload; a
/// syntactically complete part inside a payload is indistinguishable from a real part, and the
/// router always rewrites the forwarded `"model"` to the selected serving target.
fn scan_multipart_model_fields(body: &[u8], boundary: &str) -> Result<MultipartScan, &'static str> {
    let delim = format!("--{boundary}");
    let delim_bytes = delim.as_bytes();

    // Locate the first valid boundary delimiter at start of body or after a line break.
    let first_match = if body.starts_with(delim_bytes) {
        classify_boundary_after(body, delim_bytes.len()).map(|kind| (0usize, kind))
    } else {
        None
    }
    .or_else(|| {
        let mut scan = 0usize;
        while let Some(idx) = find_bytes(body, delim_bytes, scan) {
            let after = idx + delim_bytes.len();
            if idx > 0
                && body[idx - 1] == b'\n'
                && let Some(kind) = classify_boundary_after(body, after)
            {
                return Some((idx, kind));
            }
            scan = idx + 1;
        }
        None
    });

    let Some((first_boundary_offset, mut current_kind)) = first_match else {
        return Ok(MultipartScan {
            model: None,
            model_ranges: Vec::new(),
            first_boundary_offset: None,
        });
    };

    let mut resolved_model: Option<String> = None;
    let mut model_ranges: Vec<std::ops::Range<usize>> = Vec::new();
    let mut parts_seen: usize = 0;

    loop {
        let headers_start = match current_kind {
            BoundaryKind::Closing => break,
            BoundaryKind::Part { headers_start } => headers_start,
        };
        parts_seen += 1;
        if parts_seen > MAX_MULTIPART_PARTS {
            return Err("Multipart body exceeds maximum allowed part count (64)");
        }
        let Some((headers_end, body_start)) = locate_part_headers(body, headers_start) else {
            break;
        };

        // Find the next valid boundary delimiter framing the end of this part,
        // skipping any `--<boundary>` lookalikes inside binary image payloads.
        let mut scan = body_start;
        let next_boundary = loop {
            let Some(idx) = find_bytes(body, delim_bytes, scan) else {
                break None;
            };
            let after = idx + delim_bytes.len();
            let preceded_by_crlf = idx >= body_start + 2 && &body[idx - 2..idx] == b"\r\n";
            let preceded_by_lf = idx > body_start && body[idx - 1] == b'\n';
            if (preceded_by_crlf || preceded_by_lf)
                && let Some(next_kind) = classify_boundary_after(body, after)
            {
                let end = if preceded_by_crlf { idx - 2 } else { idx - 1 };
                break Some((end, next_kind));
            }
            scan = idx + 1;
        };

        let Some((body_end, next_kind)) = next_boundary else {
            break;
        };

        let headers_bytes = &body[headers_start..headers_end];
        if parse_disposition_field_name(headers_bytes).as_deref() == Some("model") {
            let raw_val = std::str::from_utf8(&body[body_start..body_end])
                .map_err(|_| "Multipart 'model' field must be valid UTF-8")?;
            let trimmed = raw_val.trim();
            if !trimmed.is_empty() {
                if let Some(prev) = &resolved_model {
                    if prev != trimmed {
                        return Err("Multipart body contains conflicting 'model' fields");
                    }
                } else {
                    resolved_model = Some(trimmed.to_owned());
                }
                model_ranges.push(body_start..body_end);
            }
        }

        current_kind = next_kind;
    }

    Ok(MultipartScan {
        model: resolved_model,
        model_ranges,
        first_boundary_offset: Some(first_boundary_offset),
    })
}

enum ParsedRequestBody {
    Json(Value),
    Multipart {
        boundary: String,
        model_ranges: Vec<std::ops::Range<usize>>,
        first_boundary_offset: Option<usize>,
    },
}

async fn proxy_v1_post(
    State(app): State<Arc<App>>,
    method: Method,
    uri: axum::http::Uri,
    headers: HeaderMap,
    body_res: Result<Bytes, BytesRejection>,
) -> Response {
    app.openai.requests_total.fetch_add(1, Ordering::Relaxed);
    app.openai.touch_activity();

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

    let (parsed_body, explicit_model): (ParsedRequestBody, Option<String>) =
        if is_multipart_form_data(&headers) {
            let Some(boundary) = headers
                .get(header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok())
                .and_then(extract_multipart_boundary)
            else {
                app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
                return openai_error(
                    StatusCode::BAD_REQUEST,
                    "invalid_request_error",
                    "invalid_multipart",
                    "multipart/form-data Content-Type must include a valid boundary parameter",
                );
            };
            let body_for_scan = body.clone();
            let boundary_for_scan = boundary.clone();
            let scan_res = tokio::task::spawn_blocking(move || {
                scan_multipart_model_fields(&body_for_scan, &boundary_for_scan)
            })
            .await;
            let scan = match scan_res {
                Ok(Ok(s)) => s,
                Ok(Err(msg)) => {
                    app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
                    return openai_error(
                        StatusCode::BAD_REQUEST,
                        "invalid_request_error",
                        "invalid_multipart",
                        msg,
                    );
                }
                Err(_) => {
                    app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
                    return openai_error(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        "server_error",
                        "multipart_scan_failed",
                        "Failed to inspect multipart request body",
                    );
                }
            };
            let model = scan.model;
            (
                ParsedRequestBody::Multipart {
                    boundary,
                    model_ranges: scan.model_ranges,
                    first_boundary_offset: scan.first_boundary_offset,
                },
                model,
            )
        } else {
            let parsed: Value = match serde_json::from_slice::<Value>(&body) {
                Ok(v) if v.is_object() => v,
                Ok(_) => {
                    app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
                    return openai_error(
                        StatusCode::BAD_REQUEST,
                        "invalid_request_error",
                        "invalid_json",
                        "Request body must be a JSON object",
                    );
                }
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
            let model = parsed
                .get("model")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned);
            (ParsedRequestBody::Json(parsed), model)
        };

    let mut targets = collect_targets(&app);
    let model_was_explicit = explicit_model.is_some();
    let requested_model = match explicit_model {
        Some(m) => m,
        None if uri.path().starts_with("/v1/images/") => {
            let image_models: Vec<String> = targets
                .iter()
                .filter(|t| {
                    t.model_meta
                        .as_ref()
                        .is_some_and(ModelMetadata::produces_image)
                })
                .map(|t| t.model.clone())
                .collect::<BTreeSet<_>>()
                .into_iter()
                .collect();
            let policy = HotswapPolicy::resolve(&app.config.openai.hotswap);
            if image_models.len() == 1 {
                image_models.into_iter().next().unwrap()
            } else if image_models.is_empty()
                && let Some(ref policy) = policy
            {
                let live_ids: BTreeSet<String> = targets.iter().map(|t| t.model.clone()).collect();
                let dormant_images: Vec<String> =
                    collect_dormant_hotswap_entries(&app, policy, &targets, &live_ids)
                        .into_iter()
                        .filter(|d| {
                            d.model_meta
                                .as_ref()
                                .is_some_and(ModelMetadata::produces_image)
                        })
                        .map(|d| d.id)
                        .collect();
                if dormant_images.len() == 1 {
                    dormant_images.into_iter().next().unwrap()
                } else {
                    app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
                    return openai_error(
                        StatusCode::BAD_REQUEST,
                        "invalid_request_error",
                        "missing_model",
                        "Request omitted 'model' and no unambiguous active or dormant image-producing model is configured; specify 'model' explicitly",
                    );
                }
            } else {
                app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
                let msg = if image_models.is_empty() {
                    "Request omitted 'model' and no active image-producing model is currently served"
                        .to_owned()
                } else {
                    format!(
                        "Request omitted 'model' and multiple image-producing models are active ({}); specify 'model' explicitly",
                        image_models.join(", ")
                    )
                };
                return openai_error(
                    StatusCode::BAD_REQUEST,
                    "invalid_request_error",
                    "missing_model",
                    msg,
                );
            }
        }
        None => {
            app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
            return openai_error(
                StatusCode::BAD_REQUEST,
                "invalid_request_error",
                "missing_model",
                "Request body must include a non-empty 'model' field",
            );
        }
    };

    let policy = HotswapPolicy::resolve(&app.config.openai.hotswap);
    let mapped_group = policy
        .as_ref()
        .and_then(|p| p.alias_target(&requested_model))
        .map(str::to_owned);
    let mut ranked = rank_targets(
        &targets,
        &requested_model,
        mapped_group.as_deref(),
        &app.openai.rr_counter,
    );
    if ranked.is_empty()
        && let Some(target_group) = policy
            .as_ref()
            .and_then(|p| p.resolve_target(&app, &requested_model))
    {
        if let Err(err_resp) = ensure_hotswapped_group(&app, &target_group, &requested_model).await
        {
            app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
            return *err_resp;
        }
        targets = collect_targets(&app);
        ranked = rank_targets(
            &targets,
            &requested_model,
            Some(target_group.as_str()),
            &app.openai.rr_counter,
        );
    }
    if ranked.is_empty() {
        app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
        let available: Vec<&str> = targets
            .iter()
            .map(|t| t.model.as_str())
            .collect::<BTreeSet<_>>()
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

    // Rewrite `"model"` when routed via group-name alias OR when omitted on `/v1/images/*`
    // and auto-routed to the sole active image model (H1), so strict OpenAI/Helios upstreams
    // always receive the exact served model ID.
    let needs_model_write = !model_was_explicit || requested_model != target.model;
    let forward_body: Bytes = if needs_model_write {
        match parsed_body {
            ParsedRequestBody::Json(mut parsed) => {
                let Some(obj) = parsed.as_object_mut() else {
                    app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
                    return openai_error(
                        StatusCode::BAD_REQUEST,
                        "invalid_request_error",
                        "invalid_json",
                        "Request body must be a JSON object",
                    );
                };
                obj.insert("model".into(), json!(target.model));
                Bytes::from(parsed.to_string())
            }
            ParsedRequestBody::Multipart {
                boundary,
                model_ranges,
                first_boundary_offset,
            } => {
                let clean_model: String = target
                    .model
                    .chars()
                    .filter(|&c| c != '\r' && c != '\n')
                    .collect();
                if !model_ranges.is_empty() {
                    let mut rebuilt = Vec::with_capacity(body.len() + clean_model.len());
                    let mut cursor = 0usize;
                    for range in model_ranges {
                        rebuilt.extend_from_slice(&body[cursor..range.start]);
                        rebuilt.extend_from_slice(clean_model.as_bytes());
                        cursor = range.end;
                    }
                    rebuilt.extend_from_slice(&body[cursor..]);
                    Bytes::from(rebuilt)
                } else if let Some(offset) = first_boundary_offset {
                    let injected = format!(
                        "--{boundary}\r\nContent-Disposition: form-data; name=\"model\"\r\n\r\n{clean_model}\r\n"
                    );
                    let mut rebuilt = Vec::with_capacity(body.len() + injected.len());
                    rebuilt.extend_from_slice(&body[..offset]);
                    rebuilt.extend_from_slice(injected.as_bytes());
                    rebuilt.extend_from_slice(&body[offset..]);
                    Bytes::from(rebuilt)
                } else {
                    body
                }
            }
        }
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
        last_activity_ms: app.openai.last_activity_ms.clone(),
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
        .route("/v1/models/", get(list_models))
        .route("/v1/models/{*id}", get(retrieve_model))
        .route("/v1/model/info", get(list_model_info))
        .route("/models", get(list_models))
        .route("/models/", get(list_models))
        .route("/models/{*id}", get(retrieve_model))
        .route("/model/info", get(list_model_info))
        .route("/v1/chat/completions", post(proxy_v1_post))
        .route("/v1/completions", post(proxy_v1_post))
        .route("/v1/embeddings", post(proxy_v1_post))
        .route("/v1/responses", post(proxy_v1_post))
        .route("/v1/messages", post(proxy_v1_post))
        .route("/v1/images/generations", post(proxy_v1_post))
        .route("/v1/images/edits", post(proxy_v1_post))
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

async fn ensure_hotswapped_group(
    app: &Arc<App>,
    target_group: &str,
    requested_model: &str,
) -> Result<(), Box<Response>> {
    let cfg = &app.config.openai.hotswap;
    if app.ups.is_outage_blocking() {
        app.openai.hotswaps_rejected.fetch_add(1, Ordering::Relaxed);
        return Err(Box::new(openai_error_retry_after(
            StatusCode::SERVICE_UNAVAILABLE,
            "server_error",
            "hotswap_ups_outage",
            format!(
                "Cannot hotswap to '{target_group}' while UPS is on battery or an outage action is active"
            ),
            60,
        )));
    }
    if app.quiet_hours.is_blocking_launches() {
        app.openai.hotswaps_rejected.fetch_add(1, Ordering::Relaxed);
        return Err(Box::new(openai_error_retry_after(
            StatusCode::SERVICE_UNAVAILABLE,
            "server_error",
            "hotswap_quiet_hours",
            format!(
                "Cannot hotswap to '{target_group}' during an active Quiet Hours window (snooze Quiet Hours to override)"
            ),
            60,
        )));
    }

    let max_waiters = cfg.max_waiters.max(1);
    let swap_timeout = cfg.effective_swap_timeout();

    let (mut done_rx, _waiter_guard) = {
        let mut slot = app
            .openai
            .in_flight_swap
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some(active) = slot.as_ref() {
            if active.target_group == target_group {
                let reserved = active
                    .waiters
                    .try_update(Ordering::AcqRel, Ordering::Acquire, |cur| {
                        (cur < max_waiters).then_some(cur + 1)
                    })
                    .is_ok();
                if !reserved {
                    app.openai.hotswaps_rejected.fetch_add(1, Ordering::Relaxed);
                    return Err(Box::new(openai_error_retry_after(
                        StatusCode::SERVICE_UNAVAILABLE,
                        "server_error",
                        "hotswap_queue_full",
                        format!(
                            "Hotswap to '{target_group}' already has {max_waiters} waiting callers; retry shortly"
                        ),
                        10,
                    )));
                }
                app.openai
                    .hotswaps_coalesced
                    .fetch_add(1, Ordering::Relaxed);
                (
                    active.done_rx.clone(),
                    Some(WaiterGuard(active.waiters.clone())),
                )
            } else {
                let other = active.target_group.clone();
                app.openai.hotswaps_rejected.fetch_add(1, Ordering::Relaxed);
                return Err(Box::new(openai_error_retry_after(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "server_error",
                    "hotswap_conflict",
                    format!(
                        "Another on-demand hotswap to '{other}' is already in progress; retry after it completes"
                    ),
                    15,
                )));
            }
        } else {
            // Re-check live targets inside the lock in case a swap just finished moments ago.
            let fresh_targets = collect_targets(app);
            if fresh_targets.iter().any(|t| t.group == target_group) {
                return Ok(());
            }

            if cfg.min_dwell_seconds > 0
                && let Some(last) = app
                    .openai
                    .last_swap
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .as_ref()
                && last.group != target_group
                && fresh_targets.iter().any(|t| t.group == last.group)
            {
                let elapsed = last.completed_at.elapsed().as_secs();
                if elapsed < cfg.min_dwell_seconds {
                    let remaining = (cfg.min_dwell_seconds - elapsed).max(1);
                    app.openai.hotswaps_rejected.fetch_add(1, Ordering::Relaxed);
                    return Err(Box::new(openai_error_retry_after(
                        StatusCode::SERVICE_UNAVAILABLE,
                        "server_error",
                        "hotswap_cooldown",
                        format!(
                            "Group '{}' is within its {}s hotswap dwell cooldown ({remaining}s remaining)",
                            last.group, cfg.min_dwell_seconds
                        ),
                        remaining,
                    )));
                }
            }

            // FleetLease and running-operation enforcement lives in `control::switch`
            // (`begin_with_lease_inner`), so refusal classification is unified with no TOCTOU race.
            let (done_tx, done_rx) = watch::channel(None);
            let waiters = Arc::new(AtomicUsize::new(0));
            *slot = Some(InFlightSwap {
                target_group: target_group.to_owned(),
                started_at_ms: now_millis(),
                reason: "request",
                done_rx: done_rx.clone(),
                waiters,
            });
            let guard = InFlightSwapGuard {
                slot: app.openai.in_flight_swap.clone(),
                done_tx,
                finished: false,
            };
            let app_bg = app.clone();
            let group_bg = target_group.to_owned();
            let model_bg = requested_model.to_owned();
            tokio::spawn(async move {
                run_hotswap_task(
                    app_bg,
                    group_bg,
                    Some(model_bg),
                    "request",
                    "openai-hotswap",
                    guard,
                )
                .await;
            });
            (done_rx, None)
        }
    };

    match tokio::time::timeout(swap_timeout, done_rx.wait_for(|v| v.is_some())).await {
        Ok(Ok(val)) => match val.clone() {
            Some(SwapOutcome::Ready) => Ok(()),
            Some(SwapOutcome::Busy {
                message,
                retry_after,
            }) => Err(Box::new(openai_error_retry_after(
                StatusCode::SERVICE_UNAVAILABLE,
                "server_error",
                "hotswap_busy",
                message,
                retry_after,
            ))),
            Some(SwapOutcome::TimedOut(message)) => Err(Box::new(openai_error_retry_after(
                StatusCode::GATEWAY_TIMEOUT,
                "server_error",
                "hotswap_timeout",
                message,
                15,
            ))),
            Some(SwapOutcome::Failed(message)) => Err(Box::new(openai_error_retry_after(
                StatusCode::SERVICE_UNAVAILABLE,
                "server_error",
                "hotswap_failed",
                message,
                15,
            ))),
            None => Err(Box::new(openai_error_retry_after(
                StatusCode::SERVICE_UNAVAILABLE,
                "server_error",
                "hotswap_failed",
                format!("Hotswap to '{target_group}' ended without an outcome"),
                15,
            ))),
        },
        Ok(Err(_)) => Err(Box::new(openai_error_retry_after(
            StatusCode::SERVICE_UNAVAILABLE,
            "server_error",
            "hotswap_failed",
            format!("Hotswap coordinator channel closed for '{target_group}'"),
            15,
        ))),
        Err(_) => Err(Box::new(openai_error_retry_after(
            StatusCode::GATEWAY_TIMEOUT,
            "server_error",
            "hotswap_timeout",
            format!(
                "Timed out after {}s waiting for hotswap to '{target_group}'",
                swap_timeout.as_secs()
            ),
            15,
        ))),
    }
}

fn record_last_swap(app: &App, target_group: &str) {
    let completed_ms = now_millis();
    *app.openai
        .last_swap
        .lock()
        .unwrap_or_else(|e| e.into_inner()) = Some(LastSwapRecord {
        group: target_group.to_owned(),
        completed_at: Instant::now(),
        completed_at_ms: completed_ms,
    });
    app.openai.touch_activity();
}

async fn record_hotswap_audit(
    app: &App,
    trigger: &'static str,
    target_group: &str,
    requested_model: Option<&str>,
    operation_id: Option<u64>,
    outcome: &'static str,
    error: Option<&str>,
) {
    let mut entry = json!({
        "event": "openai_hotswap",
        "source": "openai-router",
        "trigger": trigger,
        "target_group": target_group,
        "requested_model": requested_model,
        "outcome": outcome,
    });
    if let Some(op_id) = operation_id {
        entry["operation_id"] = json!(op_id);
    }
    if let Some(err) = error {
        entry["error"] = json!(err);
    }
    app.record_audit("gateway", entry).await;
}

async fn wait_for_target_ready(app: &App, target_group: &str, ready_grace: Duration) -> bool {
    let ready_deadline = Instant::now() + ready_grace;
    loop {
        if collect_targets(app).iter().any(|t| t.group == target_group) {
            return true;
        }
        if Instant::now() >= ready_deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Follow a `control::switch` operation that outlived `swap_timeout_seconds` until it finishes
/// (bounded by `start_timeout_seconds`) so `last_swap`, `min_dwell_seconds`, and counters stay honest.
async fn watch_late_hotswap_completion(
    app: Arc<App>,
    op_id: u64,
    target_group: String,
    requested_model: Option<String>,
    trigger: &'static str,
    mut op_rx: tokio::sync::broadcast::Receiver<OperationEvent>,
) {
    let deadline = Instant::now() + Duration::from_secs(app.config.start_timeout_seconds.max(60));
    loop {
        let still_running = app.control.running().is_some_and(|op| op.id == op_id);
        if !still_running
            && let Some(snap) = app.control.snapshot()
            && snap.id == op_id
            && snap.state != OperationState::Running
        {
            finalize_late_hotswap(
                &app,
                op_id,
                &target_group,
                requested_model.as_deref(),
                trigger,
                snap.state,
                snap.error.as_deref(),
            )
            .await;
            return;
        }
        let now = Instant::now();
        if now >= deadline {
            return;
        }
        let step = Duration::from_secs(5).min(deadline - now);
        match tokio::time::timeout(step, op_rx.recv()).await {
            Ok(Ok(OperationEvent::State(ev)))
                if ev.id == op_id && ev.state != OperationState::Running =>
            {
                finalize_late_hotswap(
                    &app,
                    op_id,
                    &target_group,
                    requested_model.as_deref(),
                    trigger,
                    ev.state,
                    ev.error.as_deref(),
                )
                .await;
                return;
            }
            _ => {}
        }
    }
}

async fn finalize_late_hotswap(
    app: &App,
    op_id: u64,
    target_group: &str,
    requested_model: Option<&str>,
    trigger: &'static str,
    state: OperationState,
    error: Option<&str>,
) {
    if state == OperationState::Succeeded {
        record_last_swap(app, target_group);
        app.openai
            .hotswaps_late_succeeded
            .fetch_add(1, Ordering::Relaxed);
        record_hotswap_audit(
            app,
            trigger,
            target_group,
            requested_model,
            Some(op_id),
            "late_succeeded",
            None,
        )
        .await;
    } else {
        app.openai.hotswaps_failed.fetch_add(1, Ordering::Relaxed);
        record_hotswap_audit(
            app,
            trigger,
            target_group,
            requested_model,
            Some(op_id),
            "failed_after_timeout",
            error,
        )
        .await;
    }
}

async fn run_hotswap_task(
    app: Arc<App>,
    target_group: String,
    requested_model: Option<String>,
    trigger: &'static str,
    op_requested_by: &'static str,
    guard: InFlightSwapGuard,
) {
    run_hotswap_task_with_grace(
        app,
        target_group,
        requested_model,
        trigger,
        op_requested_by,
        HOTSWAP_READY_GRACE,
        guard,
    )
    .await;
}

async fn run_hotswap_task_with_grace(
    app: Arc<App>,
    target_group: String,
    requested_model: Option<String>,
    trigger: &'static str,
    op_requested_by: &'static str,
    ready_grace: Duration,
    guard: InFlightSwapGuard,
) {
    let cfg = &app.config.openai.hotswap;
    let swap_timeout = cfg.effective_swap_timeout();
    let opts = StopDrain {
        force: false,
        drain: cfg.drain_timeout_seconds > 0,
        drain_timeout_seconds: Some(cfg.drain_timeout_seconds),
    };

    let mut op_rx = app.control.subscribe();
    let op = match control::switch(&app, &target_group, op_requested_by, opts).await {
        Ok(op) => op,
        Err(Refusal::AlreadyRunning(_)) => {
            // Target group is already running (e.g. just started externally) but its URL had not
            // yet appeared in `collect_targets`: wait briefly for readiness instead of failing.
            if wait_for_target_ready(&app, &target_group, ready_grace).await {
                guard.complete(SwapOutcome::Ready);
            } else {
                let msg = format!(
                    "Group '{target_group}' is already running but no routable endpoint appeared within {}s; retry shortly",
                    ready_grace.as_secs()
                );
                app.openai.hotswaps_rejected.fetch_add(1, Ordering::Relaxed);
                record_hotswap_audit(
                    &app,
                    trigger,
                    &target_group,
                    requested_model.as_deref(),
                    None,
                    "busy",
                    Some(&msg),
                )
                .await;
                guard.complete(SwapOutcome::Busy {
                    message: msg,
                    retry_after: 5,
                });
            }
            return;
        }
        Err(refusal) => {
            let (outcome, outcome_label) = match refusal {
                Refusal::Busy(op) => (
                    SwapOutcome::Busy {
                        message: format!(
                            "Another cluster operation ('{}' on '{}') is already running",
                            op.kind, op.group
                        ),
                        retry_after: 15,
                    },
                    "busy",
                ),
                Refusal::Active {
                    group,
                    active,
                    pending,
                } => (
                    SwapOutcome::Busy {
                        message: format!(
                            "Conflicting group '{group}' still has {active} active and {pending} pending requests"
                        ),
                        retry_after: 10,
                    },
                    "busy",
                ),
                Refusal::ComfyBusy { running, pending } => (
                    SwapOutcome::Busy {
                        message: format!(
                            "ComfyUI still has {running} running and {pending} pending workflows"
                        ),
                        retry_after: 15,
                    },
                    "busy",
                ),
                Refusal::ServiceBusy {
                    service,
                    running,
                    pending,
                } => (
                    SwapOutcome::Busy {
                        message: format!(
                            "Service '{service}' still has {running} running and {pending} pending jobs"
                        ),
                        retry_after: 15,
                    },
                    "busy",
                ),
                Refusal::FleetBusy { owner, reason } => (
                    SwapOutcome::Busy {
                        message: format!(
                            "Cannot hotswap to '{target_group}': fleet is busy: {owner} ({reason})"
                        ),
                        retry_after: 30,
                    },
                    "busy",
                ),
                Refusal::FleetActive(active) => (
                    SwapOutcome::Busy {
                        message: format!(
                            "Cannot hotswap to '{target_group}': active workloads: {}",
                            active.join(", ")
                        ),
                        retry_after: 15,
                    },
                    "busy",
                ),
                Refusal::AlreadyRunning(_) => unreachable!("handled above"),
                Refusal::Unknown(msg)
                | Refusal::State(msg)
                | Refusal::NotConfigured(msg)
                | Refusal::BadRequest(msg) => (SwapOutcome::Failed(msg), "failed"),
                Refusal::Held { group, holders } => (
                    SwapOutcome::Failed(format!(
                        "Target group '{group}' nodes are held by {}",
                        holders.join(", ")
                    )),
                    "failed",
                ),
            };
            if outcome_label == "busy" {
                app.openai.hotswaps_rejected.fetch_add(1, Ordering::Relaxed);
            } else {
                app.openai.hotswaps_failed.fetch_add(1, Ordering::Relaxed);
            }
            record_hotswap_audit(
                &app,
                trigger,
                &target_group,
                requested_model.as_deref(),
                None,
                outcome_label,
                None,
            )
            .await;
            guard.complete(outcome);
            return;
        }
    };

    let op_id = op.id;
    let deadline = Instant::now() + swap_timeout;
    let final_state = loop {
        if let Some(snap) = app.control.snapshot()
            && snap.id == op_id
            && snap.state != OperationState::Running
        {
            break Ok(snap);
        }
        let now = Instant::now();
        if now >= deadline {
            break Err(format!(
                "hotswap operation #{op_id} for '{target_group}' did not finish within {}s",
                swap_timeout.as_secs()
            ));
        }
        let step = Duration::from_millis(250).min(deadline - now);
        match tokio::time::timeout(step, op_rx.recv()).await {
            Ok(Ok(OperationEvent::State(ev)))
                if ev.id == op_id && ev.state != OperationState::Running =>
            {
                break Ok(*ev);
            }
            _ => {}
        }
    };

    match final_state {
        Ok(done) if done.state == OperationState::Succeeded => {
            // The group is now loaded on the GPUs: record `last_swap` immediately so
            // `min_dwell_seconds` protects it even if URL discovery outlasts `ready_grace`.
            record_last_swap(&app, &target_group);
            if wait_for_target_ready(&app, &target_group, ready_grace).await {
                app.openai
                    .hotswaps_succeeded
                    .fetch_add(1, Ordering::Relaxed);
                record_hotswap_audit(
                    &app,
                    trigger,
                    &target_group,
                    requested_model.as_deref(),
                    Some(op_id),
                    "succeeded",
                    None,
                )
                .await;
                guard.complete(SwapOutcome::Ready);
            } else {
                let msg = format!(
                    "Hotswap operation #{op_id} succeeded for '{target_group}', but no routable endpoint appeared within {}s",
                    ready_grace.as_secs()
                );
                app.openai.hotswaps_failed.fetch_add(1, Ordering::Relaxed);
                record_hotswap_audit(
                    &app,
                    trigger,
                    &target_group,
                    requested_model.as_deref(),
                    Some(op_id),
                    "failed",
                    Some(&msg),
                )
                .await;
                guard.complete(SwapOutcome::Failed(msg));
            }
        }
        Ok(done) => {
            let msg = done.error.unwrap_or_else(|| {
                format!("hotswap operation #{op_id} ended with {:?}", done.state)
            });
            if done.drain_timed_out {
                app.openai.hotswaps_rejected.fetch_add(1, Ordering::Relaxed);
                record_hotswap_audit(
                    &app,
                    trigger,
                    &target_group,
                    requested_model.as_deref(),
                    Some(op_id),
                    "busy",
                    Some(&msg),
                )
                .await;
                guard.complete(SwapOutcome::Busy {
                    message: msg,
                    retry_after: 15,
                });
            } else {
                app.openai.hotswaps_failed.fetch_add(1, Ordering::Relaxed);
                record_hotswap_audit(
                    &app,
                    trigger,
                    &target_group,
                    requested_model.as_deref(),
                    Some(op_id),
                    "failed",
                    Some(&msg),
                )
                .await;
                guard.complete(SwapOutcome::Failed(msg));
            }
        }
        Err(msg) => {
            app.openai
                .hotswaps_timed_out
                .fetch_add(1, Ordering::Relaxed);
            record_hotswap_audit(
                &app,
                trigger,
                &target_group,
                requested_model.as_deref(),
                Some(op_id),
                "timeout",
                Some(&msg),
            )
            .await;
            let app_late = app.clone();
            let group_late = target_group.clone();
            let model_late = requested_model.clone();
            tokio::spawn(async move {
                watch_late_hotswap_completion(
                    app_late, op_id, group_late, model_late, trigger, op_rx,
                )
                .await;
            });
            guard.complete(SwapOutcome::TimedOut(msg));
        }
    }
}

/// Diagnostic / unit-test outcome of a single `idle_return_tick` evaluation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum IdleReturnTickOutcome {
    Disabled,
    AlreadyServing,
    ActiveTraffic,
    Blocked,
    SwapInFlight,
    NotIdleYet,
    Triggered,
}

/// Evaluate one tick of the `[openai.hotswap].idle_return_group` watchdog.
pub(crate) async fn idle_return_tick(app: &Arc<App>, now_ms: u64) -> IdleReturnTickOutcome {
    let cfg = &app.config.openai.hotswap;
    let Some(idle_group) = app
        .config
        .openai
        .enabled
        .then(|| cfg.effective_idle_return_group())
        .flatten()
    else {
        return IdleReturnTickOutcome::Disabled;
    };

    let targets = collect_targets(app);
    if targets.iter().any(|t| t.group == idle_group) {
        return IdleReturnTickOutcome::AlreadyServing;
    }

    if app.openai.active_streams.load(Ordering::Relaxed) > 0
        || app.store.total_active_requests() > 0
    {
        app.openai.last_activity_ms.store(now_ms, Ordering::Relaxed);
        return IdleReturnTickOutcome::ActiveTraffic;
    }

    if app.ups.is_outage_blocking()
        || app.quiet_hours.is_blocking_launches()
        || app.control.running().is_some()
        || app.fleet_lease.current().is_some()
    {
        return IdleReturnTickOutcome::Blocked;
    }

    let mut slot = app
        .openai
        .in_flight_swap
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    if slot.is_some() {
        return IdleReturnTickOutcome::SwapInFlight;
    }

    if cfg.min_dwell_seconds > 0
        && let Some(last) = app
            .openai
            .last_swap
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
        && last.group != idle_group
        && targets.iter().any(|t| t.group == last.group)
        && last.completed_at.elapsed().as_secs() < cfg.min_dwell_seconds
    {
        return IdleReturnTickOutcome::NotIdleYet;
    }

    let last_act = app.openai.last_activity_ms.load(Ordering::Relaxed);
    let idle_ms = now_ms.saturating_sub(last_act);
    if idle_ms < cfg.idle_return_seconds.saturating_mul(1000) {
        return IdleReturnTickOutcome::NotIdleYet;
    }

    // Stamp activity before launching so a failing `idle_return_group` backs off for another
    // `idle_return_seconds` instead of tight-looping every 15s.
    app.openai.last_activity_ms.store(now_ms, Ordering::Relaxed);

    let (done_tx, done_rx) = watch::channel(None);
    let waiters = Arc::new(AtomicUsize::new(0));
    *slot = Some(InFlightSwap {
        target_group: idle_group.to_owned(),
        started_at_ms: now_ms,
        reason: "idle_return",
        done_rx,
        waiters,
    });
    let guard = InFlightSwapGuard {
        slot: app.openai.in_flight_swap.clone(),
        done_tx,
        finished: false,
    };
    drop(slot);

    app.openai
        .idle_returns_total
        .fetch_add(1, Ordering::Relaxed);
    let app_bg = app.clone();
    let group_bg = idle_group.to_owned();
    tokio::spawn(async move {
        run_hotswap_task(
            app_bg,
            group_bg,
            None,
            "idle_return",
            "openai-hotswap-idle",
            guard,
        )
        .await;
    });
    IdleReturnTickOutcome::Triggered
}

/// Supervised background loop that restores `[openai.hotswap].idle_return_group` after
/// `idle_return_seconds` of zero router and Flare inference activity.
pub async fn run_idle_return_watchdog(app: Arc<App>) {
    loop {
        tokio::time::sleep(IDLE_WATCHDOG_TICK).await;
        let _ = idle_return_tick(&app, now_millis()).await;
    }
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
                    ..ModelMetadata::default()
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
            let ranked = rank_targets(&targets, "Qwen-TP1", None, &app.openai.rr_counter);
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

    #[tokio::test]
    async fn serves_diffusion_and_omni_model_info_images_json_sse_and_multipart_edits() {
        use crate::prom::DiffusionSteps;

        let seen_multipart = Arc::new(Mutex::new(Vec::<u8>::new()));
        let seen_gen_model = Arc::new(Mutex::new(None::<String>));
        let sm_mp = seen_multipart.clone();
        let sm_gen = seen_gen_model.clone();

        let upstream = Router::new()
            .route(
                "/v1/images/generations",
                post(move |body: String| {
                    let sm_gen = sm_gen.clone();
                    async move {
                        let parsed: Value = serde_json::from_str(&body).unwrap();
                        let model = parsed
                            .get("model")
                            .and_then(Value::as_str)
                            .unwrap_or("(omitted)")
                            .to_owned();
                        *sm_gen.lock().unwrap() = Some(model.clone());
                        if parsed.get("stream").and_then(Value::as_bool) == Some(true) {
                            let chunks = stream::iter(vec![
                                Ok::<_, std::io::Error>(Bytes::from(
                                    "event: image_generation.partial_image\ndata: {\"step\":1}\n\n",
                                )),
                                Ok(Bytes::from(format!(
                                    "event: image_generation.completed\ndata: {{\"model\":\"{model}\",\"b64_json\":\"AA==\"}}\n\n"
                                ))),
                            ]);
                            Response::builder()
                                .status(StatusCode::OK)
                                .header(header::CONTENT_TYPE, "text/event-stream")
                                .body(Body::from_stream(chunks))
                                .unwrap()
                        } else {
                            (
                                StatusCode::OK,
                                [(header::CONTENT_TYPE, "application/json")],
                                format!(r#"{{"model":"{model}","data":[{{"b64_json":"AA=="}}]}}"#),
                            )
                                .into_response()
                        }
                    }
                }),
            )
            .route(
                "/v1/images/edits",
                post(move |body: Bytes| {
                    let sm_mp = sm_mp.clone();
                    async move {
                        *sm_mp.lock().unwrap() = body.to_vec();
                        (
                            StatusCode::OK,
                            [(header::CONTENT_TYPE, "application/json")],
                            r#"{"data":[{"b64_json":"AQ=="}]}"#,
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
            "diffusion-omni",
            OpenAiRouterConfig {
                enabled: true,
                require_auth: false,
                ..OpenAiRouterConfig::default()
            },
        );
        let sample = Sample {
            cluster: "sparks".into(),
            at: 1_796_785_000_000,
            nodes: vec![
                SampleNode {
                    name: "spark-0".into(),
                    reachable: true,
                    error: None,
                    gpus: vec![],
                    groups: vec![make_sample_group(
                        "flux-img",
                        "flux-img-1",
                        "black-forest-labs/FLUX.2-klein",
                        0,
                        0,
                    )],
                },
                SampleNode {
                    name: "spark-1".into(),
                    reachable: true,
                    error: None,
                    gpus: vec![],
                    groups: vec![make_sample_group(
                        "omni-chat",
                        "omni-chat-1",
                        "Qwen-Omni-2.5",
                        0,
                        0,
                    )],
                },
            ],
        };
        app.store.ingest(&sample);
        app.store.set_group_detail(
            "flux-img",
            "flux-img-1",
            FlareDetail {
                url: format!("http://{addr}"),
                model: ModelMetadata {
                    id: "black-forest-labs/FLUX.2-klein".into(),
                    max_model_len: Some(512),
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
                ..FlareDetail::default()
            },
        );
        app.store.set_group_detail(
            "omni-chat",
            "omni-chat-1",
            FlareDetail {
                url: format!("http://{addr}"),
                model: ModelMetadata {
                    id: "Qwen-Omni-2.5".into(),
                    max_model_len: Some(65_536),
                    modality: Some("text+image->text+image".into()),
                    input_modalities: vec!["text".into(), "image".into()],
                    output_modalities: vec!["text".into(), "image".into()],
                    resolutions: vec!["1024x1024".into()],
                    default_resolution: Some("1024x1024".into()),
                    image_editing: true,
                    ..ModelMetadata::default()
                },
                ..FlareDetail::default()
            },
        );

        let r = router(app.clone());

        // 1. /v1/models advertises architecture + flare diffusion metadata, and /v1/models/{*id} handles org/model.
        let resp = r
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/v1/models/black-forest-labs/FLUX.2-klein")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let card: Value =
            serde_json::from_slice(&resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
        assert_eq!(card["architecture"]["modality"], "text+image->image");
        assert_eq!(card["flare"]["default_resolution"], "1024x1024");
        assert_eq!(card["flare"]["image_editing"], true);
        assert_eq!(card["flare"]["steps"]["default"], 4);

        // 2. /v1/model/info and /model/info expose LiteLLM mode + supported_endpoints + supported_sizes.
        let resp = r
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/v1/model/info")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let info: Value =
            serde_json::from_slice(&resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
        let entries = info["data"].as_array().unwrap();
        let flux_info = entries
            .iter()
            .find(|e| e["model_name"] == "black-forest-labs/FLUX.2-klein")
            .unwrap();
        assert_eq!(flux_info["model_info"]["mode"], "image_generation");
        assert_eq!(flux_info["model_info"]["supports_vision"], true);
        assert_eq!(flux_info["model_info"]["default_size"], "1024x1024");
        // L5: pure-diffusion cores omit max_input_tokens instead of reporting diffusion prompt length.
        assert!(flux_info["model_info"].get("max_input_tokens").is_none());
        assert_eq!(
            flux_info["model_info"]["supported_endpoints"],
            json!(["/v1/images/generations", "/v1/images/edits"])
        );
        let omni_info = entries
            .iter()
            .find(|e| e["model_name"] == "Qwen-Omni-2.5")
            .unwrap();
        assert_eq!(omni_info["model_info"]["mode"], "chat");
        assert_eq!(omni_info["model_info"]["max_input_tokens"], 65_536);

        // L1: trailing slash on /v1/models/ works and malformed percent-encoding returns OpenAI JSON 400.
        let resp = r
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/v1/models/")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let resp = r
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/v1/models/%FF")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
        let bad_path: Value =
            serde_json::from_slice(&resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
        assert_eq!(bad_path["error"]["code"], "invalid_path");
        assert!(
            omni_info["model_info"]["supported_endpoints"]
                .as_array()
                .unwrap()
                .contains(&json!("/v1/images/generations"))
        );

        // 3. POST /v1/images/generations streams SSE and rewrites group alias -> served model ID.
        let resp = r
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/v1/images/generations")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(
                        r#"{"model":"flux-img","prompt":"aurora borealis","stream":true}"#,
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let sse_text = String::from_utf8(
            resp.into_body()
                .collect()
                .await
                .unwrap()
                .to_bytes()
                .to_vec(),
        )
        .unwrap();
        assert!(sse_text.contains("image_generation.partial_image"));
        assert!(sse_text.contains("black-forest-labs/FLUX.2-klein"));
        assert_eq!(
            seen_gen_model.lock().unwrap().as_deref(),
            Some("black-forest-labs/FLUX.2-klein")
        );

        // 4. Omitting "model" on /v1/images/generations returns 400 when 2 image models are active.
        let resp = r
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/v1/images/generations")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(r#"{"prompt":"ambiguous"}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);

        // 5. POST /v1/images/edits with multipart/form-data preserves raw non-UTF-8 PNG bytes
        //    bit-for-bit while rewriting the group alias in the "model" part.
        let fake_png: Vec<u8> = vec![
            0x89, 0x50, 0x4E, 0x47, 0x0D, 0x0A, 0x1A, 0x0A, 0xFF, 0xFE, 0x00, 0x80,
        ];
        let boundary = "----ChaldeaTestBoundary7MA4YWxkTrZu0gW";
        let mut mp_body = Vec::new();
        mp_body.extend_from_slice(format!("--{boundary}\r\n").as_bytes());
        mp_body.extend_from_slice(
            b"Content-Disposition: form-data; name=\"image\"; filename=\"in.png\"\r\nContent-Type: image/png\r\n\r\n",
        );
        mp_body.extend_from_slice(&fake_png);
        mp_body.extend_from_slice(format!("\r\n--{boundary}\r\n").as_bytes());
        mp_body.extend_from_slice(b"Content-Disposition: form-data; name=\"model\"\r\n\r\n");
        mp_body.extend_from_slice(b"flux-img");
        mp_body.extend_from_slice(format!("\r\n--{boundary}\r\n").as_bytes());
        mp_body.extend_from_slice(b"Content-Disposition: form-data; name=\"prompt\"\r\n\r\n");
        mp_body.extend_from_slice(b"make the sky gold");
        mp_body.extend_from_slice(format!("\r\n--{boundary}--\r\n").as_bytes());

        let resp = r
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/v1/images/edits")
                    .header(
                        header::CONTENT_TYPE,
                        format!("multipart/form-data; boundary=\"{boundary}\""),
                    )
                    .body(Body::from(mp_body))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let forwarded = seen_multipart.lock().unwrap().clone();
        assert!(
            forwarded
                .windows(fake_png.len())
                .any(|w| w == fake_png.as_slice()),
            "binary PNG payload must pass through bit-for-bit untouched"
        );
        assert!(
            forwarded
                .windows(b"black-forest-labs/FLUX.2-klein".len())
                .any(|w| w == b"black-forest-labs/FLUX.2-klein"),
            "multipart group alias must be rewritten to served model ID"
        );

        // 6. H1: when strictly one image-producing model is active, omitted model auto-routes AND
        //    injects the resolved served model ID into both JSON and multipart bodies.
        let mut stopped_omni = make_sample_group("omni-chat", "omni-chat-1", "Qwen-Omni-2.5", 0, 0);
        stopped_omni.running = false;
        let single_sample = Sample {
            cluster: "sparks".into(),
            at: 1_796_785_001_000,
            nodes: vec![
                SampleNode {
                    name: "spark-0".into(),
                    reachable: true,
                    error: None,
                    gpus: vec![],
                    groups: vec![make_sample_group(
                        "flux-img",
                        "flux-img-1",
                        "black-forest-labs/FLUX.2-klein",
                        0,
                        0,
                    )],
                },
                SampleNode {
                    name: "spark-1".into(),
                    reachable: true,
                    error: None,
                    gpus: vec![],
                    groups: vec![stopped_omni],
                },
            ],
        };
        app.store.ingest(&single_sample);
        let resp = r
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/v1/images/generations")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(r#"{"prompt":"single active image model"}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(
            seen_gen_model.lock().unwrap().as_deref(),
            Some("black-forest-labs/FLUX.2-klein")
        );

        // Multipart omitted-model auto-route injects a valid model part while preserving image bytes.
        let mut mp_no_model = Vec::new();
        mp_no_model.extend_from_slice(format!("--{boundary}\r\n").as_bytes());
        mp_no_model.extend_from_slice(
            b"Content-Disposition: form-data; name=\"image\"; filename=\"in.png\"\r\n\r\n",
        );
        mp_no_model.extend_from_slice(&fake_png);
        mp_no_model.extend_from_slice(format!("\r\n--{boundary}--\r\n").as_bytes());
        let resp = r
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/v1/images/edits")
                    .header(
                        header::CONTENT_TYPE,
                        format!("multipart/form-data; boundary={boundary}"),
                    )
                    .body(Body::from(mp_no_model))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let forwarded_injected = seen_multipart.lock().unwrap().clone();
        let injected_scan = scan_multipart_model_fields(&forwarded_injected, boundary).unwrap();
        assert_eq!(
            injected_scan.model.as_deref(),
            Some("black-forest-labs/FLUX.2-klein")
        );
        assert!(
            forwarded_injected
                .windows(fake_png.len())
                .any(|w| w == fake_png.as_slice())
        );

        // 7. H2 + M4 + L2: adversarial multipart lookalikes, filename="", duplicates, and non-UTF-8.
        let b = "XYZ";
        let mut adversarial = Vec::new();
        adversarial.extend_from_slice(
            b"--XYZ\r\nContent-Disposition: form-data; name=\"image\"; filename=\"a.png\"\r\n\r\n",
        );
        adversarial.extend_from_slice(b"\x89PNG\r\n--XYZ is part of the pixels\r\n--XYZ--\x00\r\n--XYZ\tpixels\r\n--XYZ\r\n\x89not-a-header\x00");
        adversarial.extend_from_slice(b"\r\n--XYZ\r\nContent-Disposition: form-data; name=\"model\"; filename=\"\"\r\n\r\nflux-img");
        adversarial.extend_from_slice(b"\r\n--XYZ\r\nContent-Disposition: form-data; name=\"model\"\r\n\r\nflux-img\r\n--XYZ--\r\n");
        let scan = scan_multipart_model_fields(&adversarial, b).unwrap();
        assert_eq!(scan.model.as_deref(), Some("flux-img"));
        assert_eq!(
            scan.model_ranges.len(),
            2,
            "both identical model fields must be tracked for rewrite"
        );

        let resp = r
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/v1/images/edits")
                    .header(header::CONTENT_TYPE, "multipart/form-data; boundary=XYZ")
                    .body(Body::from(adversarial))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let forwarded_adv = seen_multipart.lock().unwrap().clone();
        let rescan = scan_multipart_model_fields(&forwarded_adv, b).unwrap();
        assert_eq!(
            rescan.model.as_deref(),
            Some("black-forest-labs/FLUX.2-klein")
        );
        assert_eq!(rescan.model_ranges.len(), 2);

        // Conflicting duplicate model parts -> 400 invalid_multipart.
        let conflict = b"--XYZ\r\nContent-Disposition: form-data; name=\"model\"\r\n\r\nflux-img\r\n--XYZ\r\nContent-Disposition: form-data; name=\"model\"\r\n\r\nother-model\r\n--XYZ--\r\n";
        assert!(scan_multipart_model_fields(conflict, b).is_err());

        // Non-UTF-8 model field -> 400 invalid_multipart (L2).
        let bad_utf8 = b"--XYZ\r\nContent-Disposition: form-data; name=\"model\"\r\n\r\n\xFF\xFE\r\n--XYZ--\r\n";
        let resp = r
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/v1/images/edits")
                    .header(header::CONTENT_TYPE, "multipart/form-data; boundary=XYZ")
                    .body(Body::from(bad_utf8.as_slice()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
        let bad_mp: Value =
            serde_json::from_slice(&resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
        assert_eq!(bad_mp["error"]["code"], "invalid_multipart");

        // 8. M3: canonical metadata selection prefers richer replica regardless of replica order.
        let bare = RouteTarget {
            model: "FLUX.2-klein".into(),
            group: "a-replica".into(),
            url: "http://127.0.0.1:7777".into(),
            max_model_len: None,
            model_meta: None,
            load: 0,
            source: "flare",
        };
        let rich = RouteTarget {
            model: "FLUX.2-klein".into(),
            group: "z-replica".into(),
            url: "http://127.0.0.1:7778".into(),
            max_model_len: Some(512),
            model_meta: Some(ModelMetadata {
                id: "FLUX.2-klein".into(),
                modality: Some("text->image".into()),
                output_modalities: vec!["image".into()],
                resolutions: vec!["1024x1024".into()],
                ..ModelMetadata::default()
            }),
            load: 0,
            source: "flare",
        };
        let info_ab = build_model_info_object("FLUX.2-klein", &[&bare, &rich], false);
        let info_ba = build_model_info_object("FLUX.2-klein", &[&rich, &bare], false);
        assert_eq!(info_ab["model_info"]["mode"], "image_generation");
        assert_eq!(info_ab, info_ba);

        srv.abort();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn rejects_non_object_json_bodies_on_images_auto_route_without_panicking() {
        let (app, dir) = make_test_app(
            "non-object-json",
            OpenAiRouterConfig {
                enabled: true,
                require_auth: false,
                ..OpenAiRouterConfig::default()
            },
        );
        let sample = Sample {
            cluster: "sparks".into(),
            at: 1_796_785_000_000,
            nodes: vec![SampleNode {
                name: "spark-0".into(),
                reachable: true,
                error: None,
                gpus: vec![],
                groups: vec![make_sample_group(
                    "flux-img",
                    "flux-img-1",
                    "FLUX.2-klein",
                    0,
                    0,
                )],
            }],
        };
        app.store.ingest(&sample);
        app.store.set_group_detail(
            "flux-img",
            "flux-img-1",
            FlareDetail {
                url: "http://127.0.0.1:1".into(),
                model: ModelMetadata {
                    id: "FLUX.2-klein".into(),
                    modality: Some("text->image".into()),
                    output_modalities: vec!["image".into()],
                    ..ModelMetadata::default()
                },
                ..FlareDetail::default()
            },
        );

        let r = router(app.clone());
        for payload in ["[1,2,3]", "\"hi\"", "42", "null"] {
            let before = app.openai.errors_total.load(Ordering::Relaxed);
            let resp = r
                .clone()
                .oneshot(
                    Request::builder()
                        .method(Method::POST)
                        .uri("/v1/images/generations")
                        .header(header::CONTENT_TYPE, "application/json")
                        .body(Body::from(payload))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(resp.status(), StatusCode::BAD_REQUEST, "payload={payload}");
            let body: Value =
                serde_json::from_slice(&resp.into_body().collect().await.unwrap().to_bytes())
                    .unwrap();
            assert_eq!(body["error"]["code"], "invalid_json", "payload={payload}");
            assert_eq!(app.openai.errors_total.load(Ordering::Relaxed), before + 1);
        }

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn multipart_scanner_enforces_part_cap_and_rfc5987_empty_filename() {
        // RFC 5987 empty filename*=UTF-8'' is treated as absent, while non-empty is skipped as a file.
        let rfc_empty = b"--B\r\nContent-Disposition: form-data; name=\"model\"; filename*=UTF-8''\r\n\r\nflux-img\r\n--B--\r\n";
        let scan = scan_multipart_model_fields(rfc_empty, "B").unwrap();
        assert_eq!(scan.model.as_deref(), Some("flux-img"));

        let rfc_file = b"--B\r\nContent-Disposition: form-data; name=\"model\"; filename*=UTF-8''img.png\r\n\r\nflux-img\r\n--B--\r\n";
        let scan_file = scan_multipart_model_fields(rfc_file, "B").unwrap();
        assert!(scan_file.model.is_none());

        // Exceeding MAX_MULTIPART_PARTS fails fast with an explicit error instead of scanning unboundedly.
        let mut many_parts = Vec::new();
        for i in 0..=MAX_MULTIPART_PARTS {
            many_parts.extend_from_slice(
                format!("--B\r\nContent-Disposition: form-data; name=\"f{i}\"\r\n\r\nv\r\n")
                    .as_bytes(),
            );
        }
        many_parts.extend_from_slice(b"--B--\r\n");
        assert!(scan_multipart_model_fields(&many_parts, "B").is_err());
    }

    #[tokio::test]
    async fn hotswap_advertises_dormant_models_and_keeps_aliases_stable_when_live() {
        let mut model_map = BTreeMap::new();
        // Deliberately include surrounding whitespace to verify canonical normalization (RC-4).
        model_map.insert(" z-image-turbo ".into(), " z-image-grp ".into());
        model_map.insert("unlisted-alias".into(), "not-allowed-grp".into());

        let (app, dir) = make_test_app(
            "hotswap-models",
            OpenAiRouterConfig {
                enabled: true,
                require_auth: false,
                hotswap: OpenAiHotswapConfig {
                    enabled: true,
                    allowed_groups: vec!["z-image-grp".into(), "llm-grp".into()],
                    model_map,
                    ..OpenAiHotswapConfig::default()
                },
                ..OpenAiRouterConfig::default()
            },
        );

        // Seed `z-image-grp` once so `known_group_models` remembers its diffusion metadata even
        // after it stops and becomes dormant.
        let running_z = Sample {
            cluster: "sparks".into(),
            at: 1_796_785_000_000,
            nodes: vec![SampleNode {
                name: "spark-0".into(),
                reachable: true,
                error: None,
                gpus: vec![],
                groups: vec![make_sample_group(
                    "z-image-grp",
                    "z-1",
                    "Z-Image-Turbo",
                    0,
                    0,
                )],
            }],
        };
        app.store.ingest(&running_z);
        app.store.set_group_detail(
            "z-image-grp",
            "z-1",
            FlareDetail {
                url: "http://127.0.0.1:7778".into(),
                model: ModelMetadata {
                    id: "Z-Image-Turbo".into(),
                    modality: Some("text->image".into()),
                    input_modalities: vec!["text".into()],
                    output_modalities: vec!["image".into()],
                    resolutions: vec!["1024x1024".into()],
                    default_resolution: Some("1024x1024".into()),
                    ..ModelMetadata::default()
                },
                ..FlareDetail::default()
            },
        );

        // Now only `llm-grp` is running (`z-image-grp` is dormant).
        let running_llm = Sample {
            cluster: "sparks".into(),
            at: 1_796_785_010_000,
            nodes: vec![SampleNode {
                name: "spark-0".into(),
                reachable: true,
                error: None,
                gpus: vec![],
                groups: vec![make_sample_group("llm-grp", "llm-1", "DeepSeek-V4.1", 0, 0)],
            }],
        };
        app.store.ingest(&running_llm);
        app.store.set_group_detail(
            "llm-grp",
            "llm-1",
            FlareDetail {
                url: "http://127.0.0.1:7777".into(),
                model: ModelMetadata {
                    id: "DeepSeek-V4.1".into(),
                    max_model_len: Some(131_072),
                    ..ModelMetadata::default()
                },
                ..FlareDetail::default()
            },
        );

        let r = router(app.clone());
        let resp = r
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::GET)
                    .uri("/v1/models")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body: Value =
            serde_json::from_slice(&resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
        let data = body["data"].as_array().unwrap();
        let ids: Vec<&str> = data.iter().filter_map(|m| m["id"].as_str()).collect();
        assert!(ids.contains(&"DeepSeek-V4.1"), "{ids:?}");
        assert!(ids.contains(&"z-image-turbo"), "{ids:?}");
        assert!(ids.contains(&"Z-Image-Turbo"), "{ids:?}");
        assert!(
            !ids.contains(&"unlisted-alias"),
            "non-allowlisted alias must stay hidden"
        );

        let dormant = data.iter().find(|m| m["id"] == "z-image-turbo").unwrap();
        assert_eq!(dormant["chaldea"]["status"], "dormant");
        assert_eq!(dormant["chaldea"]["hotswap"], true);
        assert_eq!(dormant["architecture"]["modality"], "text->image");

        // GET /v1/models/z-image-turbo resolves dormant models too.
        let one = r
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::GET)
                    .uri("/v1/models/z-image-turbo")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(one.status(), StatusCode::OK);
        let one_body: Value =
            serde_json::from_slice(&one.into_body().collect().await.unwrap().to_bytes()).unwrap();
        assert_eq!(one_body["chaldea"]["status"], "dormant");

        // GET /v1/model/info exposes dormant image capability metadata.
        let info = r
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::GET)
                    .uri("/v1/model/info")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(info.status(), StatusCode::OK);
        let info_body: Value =
            serde_json::from_slice(&info.into_body().collect().await.unwrap().to_bytes()).unwrap();
        let info_z = info_body["data"]
            .as_array()
            .unwrap()
            .iter()
            .find(|m| m["model_name"] == "z-image-turbo")
            .unwrap();
        assert_eq!(info_z["model_info"]["mode"], "image_generation");
        assert_eq!(info_z["model_info"]["chaldea_status"], "dormant");

        // Now bring `z-image-grp` live again and confirm `z-image-turbo` alias stays active.
        app.store.ingest(&running_z);
        app.store.set_group_detail(
            "z-image-grp",
            "z-1",
            FlareDetail {
                url: "http://127.0.0.1:7778".into(),
                model: ModelMetadata {
                    id: "Z-Image-Turbo".into(),
                    modality: Some("text->image".into()),
                    output_modalities: vec!["image".into()],
                    ..ModelMetadata::default()
                },
                ..FlareDetail::default()
            },
        );
        let resp2 = r
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::GET)
                    .uri("/v1/models")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let body2: Value =
            serde_json::from_slice(&resp2.into_body().collect().await.unwrap().to_bytes()).unwrap();
        let active_alias = body2["data"]
            .as_array()
            .unwrap()
            .iter()
            .find(|m| m["id"] == "z-image-turbo")
            .unwrap();
        assert_eq!(active_alias["chaldea"]["status"], "active");

        // GET /v1/models/{alias} preserves the requested alias id when live (RC-7).
        let live_one = r
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::GET)
                    .uri("/v1/models/z-image-turbo")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(live_one.status(), StatusCode::OK);
        let live_one_body: Value =
            serde_json::from_slice(&live_one.into_body().collect().await.unwrap().to_bytes())
                .unwrap();
        assert_eq!(live_one_body["id"], "z-image-turbo");
        assert_eq!(live_one_body["chaldea"]["status"], "active");

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn hotswap_coalesces_concurrent_callers_and_enforces_guards_and_idle_return() {
        use std::os::unix::fs::PermissionsExt;

        // Spawn a real mock upstream HTTP server representing the target diffusion Flare group.
        let upstream = Router::new().route(
            "/v1/images/generations",
            post(|body: Bytes| async move {
                let parsed: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
                let payload = json!({
                    "created": 1,
                    "model": parsed["model"],
                    "data": [{ "b64_json": "AA==" }],
                })
                .to_string();
                (
                    StatusCode::OK,
                    [(header::CONTENT_TYPE, "application/json")],
                    payload,
                )
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let upstream_task = tokio::spawn(async move {
            let _ = axum::serve(listener, upstream).await;
        });

        let dir =
            std::env::temp_dir().join(format!("chaldea-openai-hotswap-e2e-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        // Fake `flare` CLI returning saved groups (`z-image-grp`, `llm-grp`) and succeeding on
        // `orbit run` / `orbit stop`.
        let flare_script = dir.join("fake-flare.sh");
        let run_count_file = dir.join("run-count");
        let ls_json = serde_json::json!({
            "cluster": "sparks",
            "saved": [
                {
                    "name": "llm-grp",
                    "core": "spark-0:/cores/llm/model.safetensors",
                    "state": "stopped",
                    "model": "DeepSeek-V4.1",
                    "url": "http://spark-0:7777",
                    "nodes": ["spark-0"],
                    "gpus": []
                },
                {
                    "name": "z-image-grp",
                    "core": "spark-0:/cores/z-image/model.safetensors",
                    "state": "stopped",
                    "model": "Z-Image-Turbo",
                    "url": format!("http://{addr}"),
                    "nodes": ["spark-0"],
                    "gpus": []
                }
            ],
            "nodes": [
                {
                    "name": "spark-0",
                    "reachable": true,
                    "groups": []
                }
            ]
        })
        .to_string();
        std::fs::write(
            &flare_script,
            format!(
                r#"#!/usr/bin/env bash
set -euo pipefail
if [[ "${{1:-}}" == "orbit" && "${{2:-}}" == "ls" ]]; then
  cat <<'JSON'
{ls_json}
JSON
  exit 0
fi
if [[ "${{1:-}}" == "orbit" && "${{2:-}}" == "stop" ]]; then
  exit 0
fi
if [[ "${{1:-}}" == "orbit" && "${{2:-}}" == "run" ]]; then
  echo x >> "{}"
  sleep 0.15
  echo "group z-run-1 started; once loaded, rank zero on spark-0 serves http://{addr}" >&2
  exit 0
fi
exit 0
"#,
                run_count_file.display()
            ),
        )
        .unwrap();
        let mut perms = std::fs::metadata(&flare_script).unwrap().permissions();
        perms.set_mode(0o755);
        std::fs::set_permissions(&flare_script, perms).unwrap();

        let mut model_map = BTreeMap::new();
        model_map.insert("z-image-turbo".into(), "z-image-grp".into());
        let mut config = Config {
            flare: flare_script,
            orbit_backend: crate::config::OrbitBackend::Cli,
            openai: OpenAiRouterConfig {
                enabled: true,
                require_auth: false,
                hotswap: OpenAiHotswapConfig {
                    enabled: true,
                    allowed_groups: vec!["z-image-grp".into(), "llm-grp".into()],
                    model_map,
                    min_dwell_seconds: 60,
                    drain_timeout_seconds: 5,
                    swap_timeout_seconds: 15,
                    max_waiters: 4,
                    idle_return_group: Some("llm-grp".into()),
                    idle_return_seconds: 600,
                },
                ..OpenAiRouterConfig::default()
            },
            ..Config::default()
        };
        config.ups.enabled = false;
        let flare = Flare::cli(config.flare.clone(), None, Vec::new());
        let keys = Keys::open(&dir).unwrap();
        let state_dir = dir.join("state");
        std::fs::create_dir_all(&state_dir).unwrap();
        let app = Arc::new(App::new(
            config,
            flare,
            Arc::new(Store::new()),
            keys,
            None,
            state_dir,
        ));

        // Feed the metrics stream so `z-run-1` transitions to serving — do NOT call
        // `set_group_detail` here so the upstream URL must be genuinely discovered from
        // `control::start_group`'s `started_url` parsing of `orbit run` output (RC-2/RC-9).
        let app_ingest = app.clone();
        let ingest_task = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(250)).await;
            app_ingest.store.ingest(&Sample {
                cluster: "sparks".into(),
                at: 1_796_785_060_000,
                nodes: vec![SampleNode {
                    name: "spark-0".into(),
                    reachable: true,
                    error: None,
                    gpus: vec![],
                    groups: vec![make_sample_group(
                        "z-image-grp",
                        "z-run-1",
                        "Z-Image-Turbo",
                        0,
                        0,
                    )],
                }],
            });
        });

        let r = router(app.clone());
        let mk_req = || {
            Request::builder()
                .method(Method::POST)
                .uri("/v1/images/generations")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    r#"{"model":"z-image-turbo","prompt":"chaldea sunrise"}"#,
                ))
                .unwrap()
        };

        // Fire two concurrent requests for the same dormant model: single-flight coalescing.
        let (resp1, resp2) = tokio::join!(r.clone().oneshot(mk_req()), r.clone().oneshot(mk_req()));
        let resp1 = resp1.unwrap();
        let resp2 = resp2.unwrap();
        assert_eq!(resp1.status(), StatusCode::OK);
        assert_eq!(resp2.status(), StatusCode::OK);
        let b1: Value =
            serde_json::from_slice(&resp1.into_body().collect().await.unwrap().to_bytes()).unwrap();
        let b2: Value =
            serde_json::from_slice(&resp2.into_body().collect().await.unwrap().to_bytes()).unwrap();
        assert_eq!(b1["model"], "Z-Image-Turbo");
        assert_eq!(b2["model"], "Z-Image-Turbo");

        let run_lines = std::fs::read_to_string(&run_count_file).unwrap();
        assert_eq!(run_lines.lines().count(), 1, "only one switch must run");
        let hc = app.openai.hotswap_counters();
        assert_eq!(hc.succeeded, 1);
        assert_eq!(hc.coalesced, 1);

        // Verify `/api/gateway` `openai.hotswap` JSON snapshot reflects policy, last swap & counters.
        let snap = app.openai.snapshot(&app);
        assert_eq!(snap["hotswap"]["enabled"], true);
        assert_eq!(snap["hotswap"]["last_swap_group"], "z-image-grp");
        assert!(snap["hotswap"]["last_swap_at"].as_u64().is_some());
        assert_eq!(snap["hotswap"]["counters"]["succeeded"], 1);
        assert_eq!(snap["hotswap"]["counters"]["coalesced"], 1);

        // Anti-thrash dwell cooldown: immediately requesting `llm-grp` returns 503 + Retry-After.
        let cooldown_resp = r
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/v1/chat/completions")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(r#"{"model":"llm-grp","messages":[]}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(cooldown_resp.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert!(cooldown_resp.headers().get(header::RETRY_AFTER).is_some());
        let cooldown_body: Value = serde_json::from_slice(
            &cooldown_resp
                .into_body()
                .collect()
                .await
                .unwrap()
                .to_bytes(),
        )
        .unwrap();
        assert_eq!(cooldown_body["error"]["code"], "hotswap_cooldown");

        // Idle-return watchdog respects min_dwell_seconds while z-image-grp is within dwell.
        let now_ms = now_millis();
        assert_eq!(
            idle_return_tick(&app, now_ms + 900_000).await,
            IdleReturnTickOutcome::NotIdleYet
        );

        // Expire dwell cooldown and verify FleetLease blocks both request hotswap & idle return.
        {
            let mut last = app.openai.last_swap.lock().unwrap();
            *last = None;
        }
        let lease_guard = app
            .fleet_lease
            .try_acquire("maintenance", "OS update")
            .unwrap();
        assert_eq!(
            idle_return_tick(&app, now_ms + 900_000).await,
            IdleReturnTickOutcome::Blocked
        );
        let lease_resp = r
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/v1/chat/completions")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(r#"{"model":"llm-grp","messages":[]}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(lease_resp.status(), StatusCode::SERVICE_UNAVAILABLE);
        let lease_body: Value =
            serde_json::from_slice(&lease_resp.into_body().collect().await.unwrap().to_bytes())
                .unwrap();
        assert_eq!(lease_body["error"]["code"], "hotswap_busy");
        drop(lease_guard);

        // Conflicting in-flight swap & max_waiters queue-full guards.
        {
            let (_tx, rx) = watch::channel(None);
            let mut slot = app.openai.in_flight_swap.lock().unwrap();
            *slot = Some(InFlightSwap {
                target_group: "z-image-grp".into(),
                started_at_ms: now_ms,
                reason: "request",
                done_rx: rx,
                waiters: Arc::new(AtomicUsize::new(4)), // == max_waiters
            });
        }
        let conflict_resp = r
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/v1/chat/completions")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(r#"{"model":"llm-grp","messages":[]}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(conflict_resp.status(), StatusCode::SERVICE_UNAVAILABLE);
        let conflict_body: Value = serde_json::from_slice(
            &conflict_resp
                .into_body()
                .collect()
                .await
                .unwrap()
                .to_bytes(),
        )
        .unwrap();
        assert_eq!(conflict_body["error"]["code"], "hotswap_conflict");

        // Clear `z-image-grp` from live targets so a request for it hits the full queue guard.
        app.store.ingest(&Sample {
            cluster: "sparks".into(),
            at: 1_796_785_090_000,
            nodes: vec![SampleNode {
                name: "spark-0".into(),
                reachable: true,
                error: None,
                gpus: vec![],
                groups: vec![],
            }],
        });
        let full_resp = r.clone().oneshot(mk_req()).await.unwrap();
        assert_eq!(full_resp.status(), StatusCode::SERVICE_UNAVAILABLE);
        let full_body: Value =
            serde_json::from_slice(&full_resp.into_body().collect().await.unwrap().to_bytes())
                .unwrap();
        assert_eq!(full_body["error"]["code"], "hotswap_queue_full");
        *app.openai.in_flight_swap.lock().unwrap() = None;

        // Idle return triggers once idle >= idle_return_seconds and no guards block.
        assert_eq!(
            idle_return_tick(&app, now_ms + 900_000).await,
            IdleReturnTickOutcome::Triggered
        );
        assert_eq!(app.openai.hotswap_counters().idle_returns, 1);

        // Immediately ticking again at same timestamp sees SwapInFlight or NotIdleYet (backoff).
        let next_tick = idle_return_tick(&app, now_ms + 900_001).await;
        assert!(matches!(
            next_tick,
            IdleReturnTickOutcome::SwapInFlight | IdleReturnTickOutcome::NotIdleYet
        ));

        ingest_task.abort();
        upstream_task.abort();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn hotswap_refuses_during_ups_outage_and_active_quiet_hours() {
        let dir = std::env::temp_dir().join(format!(
            "chaldea-openai-hotswap-guards-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let now_min = crate::quiet_hours::local_clock_now().minutes_since_midnight();
        let start_min = (now_min + 1440 - 60) % 1440;
        let end_min = (now_min + 60) % 1440;
        let start_time = format!("{:02}:{:02}", start_min / 60, start_min % 60);
        let end_time = format!("{:02}:{:02}", end_min / 60, end_min % 60);

        let config = Config {
            openai: OpenAiRouterConfig {
                enabled: true,
                require_auth: false,
                hotswap: OpenAiHotswapConfig {
                    enabled: true,
                    allowed_groups: vec!["z-image-grp".into()],
                    ..OpenAiHotswapConfig::default()
                },
                ..OpenAiRouterConfig::default()
            },
            ups: crate::ups::UpsConfig {
                enabled: true,
                ..crate::ups::UpsConfig::default()
            },
            quiet_hours: crate::quiet_hours::QuietHoursConfig {
                enabled: true,
                start_time,
                end_time,
                ..crate::quiet_hours::QuietHoursConfig::default()
            },
            ..Config::default()
        };

        let flare = Flare::cli(config.flare.clone(), None, Vec::new());
        let keys = Keys::open(&dir).unwrap();
        let state_dir = dir.join("state");
        std::fs::create_dir_all(&state_dir).unwrap();
        let app = Arc::new(App::new(
            config,
            flare,
            Arc::new(Store::new()),
            keys,
            None,
            state_dir,
        ));

        let r = router(app.clone());
        let mk_req = || {
            Request::builder()
                .method(Method::POST)
                .uri("/v1/chat/completions")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(r#"{"model":"z-image-grp","messages":[]}"#))
                .unwrap()
        };

        // 1. Active Quiet Hours blocks hotswap with 503 + Retry-After.
        let qh_resp = r.clone().oneshot(mk_req()).await.unwrap();
        assert_eq!(qh_resp.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert!(qh_resp.headers().get(header::RETRY_AFTER).is_some());
        let qh_body: Value =
            serde_json::from_slice(&qh_resp.into_body().collect().await.unwrap().to_bytes())
                .unwrap();
        assert_eq!(qh_body["error"]["code"], "hotswap_quiet_hours");

        // 2. Snoozing Quiet Hours clears the Quiet Hours guard; UPS on-battery takes precedence.
        let _ = app.quiet_hours.set_snooze(true);
        let mut vars = BTreeMap::new();
        vars.insert("ups.status".into(), "OB DISCHRG".into());
        vars.insert("battery.charge".into(), "85".into());
        app.ups
            .set_reading_for_test(crate::ups::UpsReading::from_vars(&vars));
        let ups_resp = r.clone().oneshot(mk_req()).await.unwrap();
        assert_eq!(ups_resp.status(), StatusCode::SERVICE_UNAVAILABLE);
        let ups_body: Value =
            serde_json::from_slice(&ups_resp.into_body().collect().await.unwrap().to_bytes())
                .unwrap();
        assert_eq!(ups_body["error"]["code"], "hotswap_ups_outage");

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn hotswap_enforces_fail_closed_watchdog_disabled_shape_ready_grace_dwell_and_toml_config()
     {
        use std::os::unix::fs::PermissionsExt;

        // 1. TOML config deserialization for `[openai.hotswap]`.
        let parsed: Config = toml::from_str(
            r#"
[openai]
enabled = true
require_auth = false

[openai.hotswap]
enabled = true
allowed_groups = ["llm-grp", "z-image-grp"]
min_dwell_seconds = 90
drain_timeout_seconds = 20
swap_timeout_seconds = 300
max_waiters = 8
idle_return_group = "llm-grp"
idle_return_seconds = 420

[openai.hotswap.model_map]
z-image = "z-image-grp"
"#,
        )
        .unwrap();
        assert!(parsed.openai.hotswap.enabled);
        assert_eq!(parsed.openai.hotswap.min_dwell_seconds, 90);
        assert_eq!(
            parsed.openai.hotswap.effective_swap_timeout(),
            Duration::from_secs(300)
        );
        assert_eq!(
            parsed.openai.hotswap.effective_idle_return_group(),
            Some("llm-grp")
        );

        // 2. When `[openai.hotswap].enabled = false`, `/v1/models` and `/v1/model/info` omit
        //    hotswap status fields so disabled deployments keep their exact prior shape (N-6).
        let (disabled_app, disabled_dir) = make_test_app(
            "hotswap-disabled-shape",
            OpenAiRouterConfig {
                enabled: true,
                require_auth: false,
                hotswap: OpenAiHotswapConfig::default(),
                ..OpenAiRouterConfig::default()
            },
        );
        disabled_app.store.ingest(&Sample {
            cluster: "sparks".into(),
            at: 1_796_785_100_000,
            nodes: vec![SampleNode {
                name: "spark-0".into(),
                reachable: true,
                error: None,
                gpus: vec![],
                groups: vec![make_sample_group("llm-grp", "llm-1", "DeepSeek-V4.1", 0, 0)],
            }],
        });
        disabled_app
            .store
            .set_group_url_hint("llm-grp".into(), "http://127.0.0.1:7777".into());
        let dr = router(disabled_app.clone());
        let m_resp = dr
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::GET)
                    .uri("/v1/models")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let m_body: Value =
            serde_json::from_slice(&m_resp.into_body().collect().await.unwrap().to_bytes())
                .unwrap();
        assert!(m_body["data"][0]["chaldea"].get("status").is_none());
        let i_resp = dr
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::GET)
                    .uri("/v1/model/info")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let i_body: Value =
            serde_json::from_slice(&i_resp.into_body().collect().await.unwrap().to_bytes())
                .unwrap();
        assert!(
            i_body["data"][0]["model_info"]
                .get("chaldea_status")
                .is_none()
        );
        let _ = std::fs::remove_dir_all(&disabled_dir);

        // 3. Fail-closed watchdog allowlist (RC-1): empty `allowed_groups` OR `idle_return_group`
        //    outside `allowed_groups` must return `IdleReturnTickOutcome::Disabled`.
        let (empty_allow_app, empty_allow_dir) = make_test_app(
            "hotswap-watchdog-failclosed",
            OpenAiRouterConfig {
                enabled: true,
                require_auth: false,
                hotswap: OpenAiHotswapConfig {
                    enabled: true,
                    allowed_groups: vec![],
                    idle_return_group: Some("llm-grp".into()),
                    idle_return_seconds: 10,
                    ..OpenAiHotswapConfig::default()
                },
                ..OpenAiRouterConfig::default()
            },
        );
        assert_eq!(
            idle_return_tick(&empty_allow_app, now_millis() + 60_000).await,
            IdleReturnTickOutcome::Disabled
        );
        // `/api/gateway` snapshot must agree with the fail-closed watchdog (RC-3R).
        let empty_snap = empty_allow_app.openai.snapshot(&empty_allow_app);
        assert!(empty_snap["hotswap"]["idle_return_group"].is_null());
        let _ = std::fs::remove_dir_all(&empty_allow_dir);

        let (unlisted_idle_app, unlisted_idle_dir) = make_test_app(
            "hotswap-watchdog-unlisted",
            OpenAiRouterConfig {
                enabled: true,
                require_auth: false,
                hotswap: OpenAiHotswapConfig {
                    enabled: true,
                    allowed_groups: vec!["z-image-grp".into()],
                    idle_return_group: Some("llm-grp".into()),
                    idle_return_seconds: 10,
                    ..OpenAiHotswapConfig::default()
                },
                ..OpenAiRouterConfig::default()
            },
        );
        assert_eq!(
            idle_return_tick(&unlisted_idle_app, now_millis() + 60_000).await,
            IdleReturnTickOutcome::Disabled
        );
        let unlisted_snap = unlisted_idle_app.openai.snapshot(&unlisted_idle_app);
        assert!(unlisted_snap["hotswap"]["idle_return_group"].is_null());
        let _ = std::fs::remove_dir_all(&unlisted_idle_dir);

        // 4. Readiness grace expiry when `orbit run` omits a URL still records `last_swap` so
        //    `min_dwell_seconds` protects the freshly loaded group (RC-2 & RC-9).
        let dir = std::env::temp_dir().join(format!(
            "chaldea-openai-hotswap-grace-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let flare_script = dir.join("fake-flare-nourl.sh");
        let ls_json = serde_json::json!({
            "cluster": "sparks",
            "saved": [{
                "name": "z-image-grp",
                "core": "spark-0:/cores/z-image/model.safetensors",
                "state": "stopped",
                "model": "Z-Image-Turbo",
                "url": null,
                "nodes": ["spark-0"],
                "gpus": []
            }],
            "nodes": [{ "name": "spark-0", "reachable": true, "groups": [] }]
        })
        .to_string();
        std::fs::write(
            &flare_script,
            format!(
                r#"#!/usr/bin/env bash
set -euo pipefail
if [[ "${{1:-}}" == "orbit" && "${{2:-}}" == "ls" ]]; then
  cat <<'JSON'
{ls_json}
JSON
  exit 0
fi
if [[ "${{1:-}}" == "orbit" && "${{2:-}}" == "run" ]]; then
  echo "group z-nourl-1 started; once loaded, rank zero is ready" >&2
  exit 0
fi
exit 0
"#
            ),
        )
        .unwrap();
        let mut perms = std::fs::metadata(&flare_script).unwrap().permissions();
        perms.set_mode(0o755);
        std::fs::set_permissions(&flare_script, perms).unwrap();

        let mut cfg = Config {
            flare: flare_script,
            orbit_backend: crate::config::OrbitBackend::Cli,
            openai: OpenAiRouterConfig {
                enabled: true,
                require_auth: false,
                hotswap: OpenAiHotswapConfig {
                    enabled: true,
                    allowed_groups: vec!["z-image-grp".into()],
                    min_dwell_seconds: 120,
                    ..OpenAiHotswapConfig::default()
                },
                ..OpenAiRouterConfig::default()
            },
            ..Config::default()
        };
        cfg.ups.enabled = false;
        let flare = Flare::cli(cfg.flare.clone(), None, Vec::new());
        let keys = Keys::open(&dir).unwrap();
        let state_dir = dir.join("state");
        std::fs::create_dir_all(&state_dir).unwrap();
        let app = Arc::new(App::new(
            cfg,
            flare,
            Arc::new(Store::new()),
            keys,
            None,
            state_dir,
        ));
        let app_ing = app.clone();
        let ing = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(80)).await;
            app_ing.store.ingest(&Sample {
                cluster: "sparks".into(),
                at: 1_796_785_200_000,
                nodes: vec![SampleNode {
                    name: "spark-0".into(),
                    reachable: true,
                    error: None,
                    gpus: vec![],
                    groups: vec![make_sample_group(
                        "z-image-grp",
                        "z-nourl-1",
                        "Z-Image-Turbo",
                        0,
                        0,
                    )],
                }],
            });
        });
        let (done_tx, mut done_rx) = watch::channel(None);
        let guard = InFlightSwapGuard {
            slot: app.openai.in_flight_swap.clone(),
            done_tx,
            finished: false,
        };
        run_hotswap_task_with_grace(
            app.clone(),
            "z-image-grp".into(),
            Some("Z-Image-Turbo".into()),
            "request",
            "openai-hotswap",
            Duration::from_millis(150),
            guard,
        )
        .await;
        let outcome = done_rx.borrow_and_update().clone();
        assert!(matches!(outcome, Some(SwapOutcome::Failed(_))));
        {
            let last = app.openai.last_swap.lock().unwrap();
            assert_eq!(
                last.as_ref().map(|r| r.group.as_str()),
                Some("z-image-grp"),
                "last_swap must still be recorded when switch succeeded even if URL grace elapsed"
            );
        }
        ing.abort();

        // 5. Launch-scoped URL hints never leak across launches, and a new launch with a
        //    different model clears stale `last_model_meta` (RC-1R, N-20).
        app.store.set_launch_url_hint(
            "z-image-grp".into(),
            "z-stale-0".into(),
            "http://127.0.0.1:7777".into(),
        );
        assert_eq!(
            app.store.url_hint_for_launch("z-image-grp", "z-nourl-1"),
            None
        );
        assert!(
            app.store
                .active_model_endpoints()
                .iter()
                .find(|e| e.group == "z-image-grp")
                .and_then(|e| e.url.as_deref())
                .is_none(),
            "stale hint from a different launch must not populate active_model_endpoints"
        );
        app.store.set_group_detail(
            "z-image-grp",
            "z-nourl-1",
            FlareDetail {
                url: "http://127.0.0.1:8000".into(),
                model: ModelMetadata {
                    id: "Z-Image-Turbo".into(),
                    modality: Some("text->image".into()),
                    ..ModelMetadata::default()
                },
                ..FlareDetail::default()
            },
        );
        // Reload same group with a brand-new model ID -> stale `last_model_meta` must clear.
        app.store.ingest(&Sample {
            cluster: "sparks".into(),
            at: 1_796_785_210_000,
            nodes: vec![SampleNode {
                name: "spark-0".into(),
                reachable: true,
                error: None,
                gpus: vec![],
                groups: vec![make_sample_group(
                    "z-image-grp",
                    "z-new-2",
                    "Flux-2-Dev",
                    0,
                    0,
                )],
            }],
        });
        let allowed = app.config.openai.hotswap.normalized_allowed_groups();
        let known = app.store.known_group_models_for(&allowed);
        assert_eq!(
            known.get("z-image-grp").map(|(m, _)| m.as_str()),
            Some("Flux-2-Dev")
        );
        assert!(
            known
                .get("z-image-grp")
                .and_then(|(_, m)| m.as_ref())
                .is_none()
        );

        // 6. `Refusal::AlreadyRunning` waits on readiness and yields Busy (not Failed) when no
        //    URL arrives within grace, and Ready when a URL does appear (RC-2R).
        let ls_running = serde_json::json!({
            "cluster": "sparks",
            "saved": [{
                "name": "z-image-grp",
                "core": "spark-0:/cores/z-image/model.safetensors",
                "state": "running",
                "model": "Flux-2-Dev",
                "url": null,
                "nodes": ["spark-0"],
                "gpus": []
            }],
            "nodes": [{
                "name": "spark-0",
                "reachable": true,
                "groups": [{
                    "id": "z-new-2",
                    "name": "z-image-grp",
                    "rank": 0,
                    "core": "/cores/z-image/model.safetensors",
                    "gpus": ["GPU-0"],
                    "running": true,
                    "exit": null,
                    "uptime_seconds": 5,
                    "model": "Flux-2-Dev"
                }]
            }]
        })
        .to_string();
        let running_flare = dir.join("fake-flare-running.sh");
        std::fs::write(
            &running_flare,
            format!("#!/usr/bin/env bash\nset -euo pipefail\ncat <<'JSON'\n{ls_running}\nJSON\n"),
        )
        .unwrap();
        let mut rperms = std::fs::metadata(&running_flare).unwrap().permissions();
        rperms.set_mode(0o755);
        std::fs::set_permissions(&running_flare, rperms).unwrap();

        let mut cfg_running = app.config.clone();
        cfg_running.flare = running_flare;
        let flare_running = Flare::cli(cfg_running.flare.clone(), None, Vec::new());
        let keys_r = Keys::open(&dir).unwrap();
        let app_running = Arc::new(App::new(
            cfg_running,
            flare_running,
            app.store.clone(),
            keys_r,
            None,
            dir.join("state-running"),
        ));
        let (tx_busy, mut rx_busy) = watch::channel(None);
        let guard_busy = InFlightSwapGuard {
            slot: app_running.openai.in_flight_swap.clone(),
            done_tx: tx_busy,
            finished: false,
        };
        run_hotswap_task_with_grace(
            app_running.clone(),
            "z-image-grp".into(),
            Some("Flux-2-Dev".into()),
            "request",
            "openai-hotswap",
            Duration::from_millis(120),
            guard_busy,
        )
        .await;
        assert!(
            matches!(
                rx_busy.borrow_and_update().clone(),
                Some(SwapOutcome::Busy { .. })
            ),
            "AlreadyRunning without a scraped URL must return Busy, not Failed"
        );
        assert_eq!(app_running.openai.hotswap_counters().failed, 0);
        assert_eq!(app_running.openai.hotswap_counters().rejected, 1);

        let _ = std::fs::remove_dir_all(&dir);
    }
}
