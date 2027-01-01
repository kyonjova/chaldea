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
use std::time::{Duration, Instant};

use axum::Router;
use axum::body::{Body, Bytes};
use axum::extract::rejection::{BytesRejection, PathRejection, QueryRejection};
use axum::extract::{DefaultBodyLimit, Path as AxumPath, Query, Request, State};
use axum::http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post};
use futures_util::stream;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::watch;

use crate::api::App;
#[cfg(test)]
use crate::config::OpenAiHotswapConfig;
use crate::config::OpenAiRouterConfig;
use crate::control::{self, OperationEvent, OperationState, Refusal, StopDrain};
use crate::prom::{ModelMetadata, format_host_header, parse_http_url};

mod audio;
mod continuations;
mod hotswap;
mod idle_override;
mod models;
mod multipart;
mod proxy;
mod responses;
#[cfg(test)]
mod tests;
mod videos;

pub use self::continuations::serve_listener;
pub use self::hotswap::{ensure_saved_groups_fresh, run_idle_return_watchdog};
pub use self::idle_override::{IdleUnloadOverride, MAX_IDLE_UNLOAD_MINUTES};
pub use self::models::configured_key_count;

use self::audio::{create_audio_voice, delete_audio_voice, list_audio_voices};
use self::continuations::{
    ContinuationRegistry, GRPC_STATUS_UNAUTHENTICATED, GRPC_STATUS_UNAVAILABLE,
    GRPC_STATUS_UNIMPLEMENTED, grpc_error_response, is_grpc_content_type, is_grpc_request,
    proxy_continuations_grpc,
};

use self::hotswap::{
    DormantHotswapEntry, HotswapCaller, HotswapPolicy, WakeCoordinator,
    collect_dormant_hotswap_entries, ensure_group_awake, ensure_hotswapped_group,
    resolve_policy_warm,
};
#[cfg(test)]
use self::hotswap::{
    IdleReturnTickOutcome, IdleUnloadTickOutcome, idle_return_tick, idle_unload_tick,
    run_hotswap_task_with_grace, select_lru_victims,
};
#[cfg(test)]
use self::models::build_model_info_object;
use self::models::{
    authorize_openai, health, list_model_info, list_models, openai_error, retrieve_model,
};
#[cfg(test)]
use self::multipart::{MAX_MULTIPART_PARTS, extract_multipart_boundary};
use self::multipart::{is_multipart_form_data, scan_multipart_model_fields};
use self::proxy::proxy_v1_post;
#[cfg(test)]
use self::proxy::{parse_upstream_http_url, rank_targets, upstream_request_target};
use self::responses::{
    ResponseAffinityRegistry, create_response, delete_response, retrieve_response,
};
use self::videos::{
    VideoJobRegistry, delete_video, finish_video_create_response, list_videos, retrieve_video,
    stream_video_content,
};

const MAX_UPSTREAM_HEADER_BYTES: usize = 64 * 1024;
const MAX_CHUNK_LINE_BYTES: usize = 4096;
const STREAM_CHUNK_BYTES: usize = 16 * 1024;
const ORBIT_ADDR_CACHE_TTL: Duration = Duration::from_secs(60);
/// Global buffered initial-payload budget across concurrent gRPC requests (128 MiB in 64 KiB quanta).
pub(super) const GRPC_BUFFER_QUANTUM_BYTES: usize = 64 * 1024;
pub(super) const GRPC_BUFFER_BUDGET_PERMITS: usize =
    (128 * 1024 * 1024) / GRPC_BUFFER_QUANTUM_BYTES;
/// Readiness wait after `control::switch` succeeds for URL propagation into `app.store` (exceeds
/// `prom::supervise`'s 10s `flare ls` refresh cadence plus one scrape when `orbit run` omits a URL).
const HOTSWAP_READY_GRACE: Duration = Duration::from_secs(15);
const IDLE_WATCHDOG_TICK: Duration = Duration::from_secs(15);
const MODEL_STATUS_ACTIVE: &str = "active";
const MODEL_STATUS_DORMANT: &str = "dormant";
const MODEL_STATUS_IDLE: &str = "idle";

use crate::util::now_millis;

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
    pub idle_unloads: u64,
    pub lru_evictions: u64,
    pub wakes_succeeded: u64,
    pub wakes_failed: u64,
    pub wakes_coalesced: u64,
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
    /// Router-level count of gRPC requests currently reading their initial payload prior to
    /// target selection and per-group `InflightGuard` reservation.
    grpc_reading_inflight: Arc<AtomicU64>,
    /// Global semaphore capping buffered initial gRPC request payloads at 128 MiB (`64 KiB` quanta).
    pub(super) grpc_buffer_budget: Arc<tokio::sync::Semaphore>,
    #[cfg(test)]
    connect_timeout_override_ms: AtomicU64,
    #[cfg(test)]
    response_header_timeout_override_ms: AtomicU64,
    /// Sticky mapping from async `/v1/videos` job IDs to owning rank-0 endpoints.
    video_jobs: VideoJobRegistry,
    /// Bounded affinity map from stateful `/v1/responses` IDs to owning rank-0 endpoints.
    responses: Arc<ResponseAffinityRegistry>,
    /// Bounded affinity map from gRPC continuation IDs to owning rank-0 endpoints.
    continuations: Arc<ContinuationRegistry>,
    /// Single-flight per-group wake coordinator for `[openai.hotswap].wake_sleeping_groups`.
    wake_coordinator: WakeCoordinator,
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
    idle_unloads_total: AtomicU64,
    lru_evictions_total: AtomicU64,
    wakes_succeeded: AtomicU64,
    wakes_failed: AtomicU64,
    wakes_coalesced: AtomicU64,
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
            grpc_reading_inflight: Arc::new(AtomicU64::new(0)),
            grpc_buffer_budget: Arc::new(tokio::sync::Semaphore::new(GRPC_BUFFER_BUDGET_PERMITS)),
            #[cfg(test)]
            connect_timeout_override_ms: AtomicU64::new(0),
            #[cfg(test)]
            response_header_timeout_override_ms: AtomicU64::new(0),
            video_jobs: VideoJobRegistry::default(),
            responses: Arc::new(ResponseAffinityRegistry::default()),
            continuations: Arc::new(ContinuationRegistry::default()),
            wake_coordinator: WakeCoordinator::default(),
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
            idle_unloads_total: AtomicU64::new(0),
            lru_evictions_total: AtomicU64::new(0),
            wakes_succeeded: AtomicU64::new(0),
            wakes_failed: AtomicU64::new(0),
            wakes_coalesced: AtomicU64::new(0),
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
            idle_unloads: self.idle_unloads_total.load(Ordering::Relaxed),
            lru_evictions: self.lru_evictions_total.load(Ordering::Relaxed),
            wakes_succeeded: self.wakes_succeeded.load(Ordering::Relaxed),
            wakes_failed: self.wakes_failed.load(Ordering::Relaxed),
            wakes_coalesced: self.wakes_coalesced.load(Ordering::Relaxed),
        }
    }

    /// Snapshot `(in_flight_requests, swap_in_flight)` across pre-header per-group counters,
    /// active streaming responses, in-flight gRPC initial body reads, and any in-flight hotswap.
    /// Uses `per_group.max(streams)` rather than a sum because a streaming request holds its
    /// `InflightGuard` across the entire body and is therefore counted in both counters, whereas
    /// pre-header/non-streaming requests appear in only one. Used by `fleet_down` to refuse
    /// unloading while proxied requests or hotswaps run.
    pub fn in_flight_activity(&self) -> (u64, bool) {
        let streams = self.active_streams.load(Ordering::Relaxed);
        let per_group: u64 = self
            .inflight_by_group
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .values()
            .map(|c| c.load(Ordering::Relaxed))
            .sum();
        let grpc_reading = self.grpc_reading_inflight.load(Ordering::Relaxed);
        let swap_active = self
            .in_flight_swap
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_some()
            || self.wake_coordinator.has_in_flight();
        (
            per_group
                .max(streams)
                .saturating_add(grpc_reading)
                .saturating_add(self.active_video_jobs_total()),
            swap_active,
        )
    }

    pub(super) fn effective_connect_timeout(&self, app: &App) -> Duration {
        #[cfg(test)]
        {
            let override_ms = self.connect_timeout_override_ms.load(Ordering::Relaxed);
            if override_ms > 0 {
                return Duration::from_millis(override_ms);
            }
        }
        Duration::from_secs(app.config.openai.connect_timeout_seconds.clamp(1, 60))
    }

    pub(super) fn effective_response_header_timeout(&self, app: &App) -> Duration {
        #[cfg(test)]
        {
            let override_ms = self
                .response_header_timeout_override_ms
                .load(Ordering::Relaxed);
            if override_ms > 0 {
                return Duration::from_millis(override_ms);
            }
        }
        app.config.openai.effective_response_header_timeout()
    }

    #[cfg(test)]
    pub(super) fn set_connect_timeout_override_for_test(&self, timeout: Option<Duration>) {
        let ms = timeout.map_or(0, |d| d.as_millis().clamp(1, u64::MAX as u128) as u64);
        self.connect_timeout_override_ms
            .store(ms, Ordering::Relaxed);
    }

    #[cfg(test)]
    pub(super) fn set_response_header_timeout_override_for_test(&self, timeout: Option<Duration>) {
        let ms = timeout.map_or(0, |d| d.as_millis().clamp(1, u64::MAX as u128) as u64);
        self.response_header_timeout_override_ms
            .store(ms, Ordering::Relaxed);
    }

    pub(super) fn acquire_grpc_reading(&self) -> GrpcReadingGuard {
        self.grpc_reading_inflight.fetch_add(1, Ordering::Relaxed);
        GrpcReadingGuard(self.grpc_reading_inflight.clone())
    }

    pub(super) fn grpc_reading_inflight(&self) -> u64 {
        self.grpc_reading_inflight.load(Ordering::Relaxed)
    }

    fn touch_activity(&self) {
        self.last_activity_ms.store(now_millis(), Ordering::Relaxed);
    }
}

struct ActiveStreamGuard {
    active_streams: Arc<AtomicU64>,
    last_activity_ms: Arc<AtomicU64>,
    store: Arc<crate::metrics::Store>,
    group: String,
    touch_on_drop: bool,
    group_inflight: InflightGuard,
}
impl Drop for ActiveStreamGuard {
    fn drop(&mut self) {
        self.active_streams.fetch_sub(1, Ordering::Relaxed);
        if self.touch_on_drop {
            self.last_activity_ms.store(now_millis(), Ordering::Relaxed);
            self.store.touch_group_activity(&self.group);
        }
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

pub(super) struct GrpcReadingGuard(Arc<AtomicU64>);
impl Drop for GrpcReadingGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

#[derive(Clone, Debug)]
struct RouteTarget {
    model: String,
    group: String,
    launch: String,
    url: String,
    max_model_len: Option<u64>,
    model_meta: Option<ModelMetadata>,
    load: u64,
    sleeping: bool,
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
            launch: ep.launch,
            url,
            max_model_len: ep.max_model_len,
            model_meta: ep.model_meta,
            load: metrics_load.max(local_inflight),
            sleeping: ep.sleeping,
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
                    launch: String::new(),
                    url: svc.url.clone(),
                    max_model_len: None,
                    model_meta: None,
                    load: metrics_load.max(local_inflight),
                    sleeping: false,
                    source: "service",
                });
            }
        }
    }
    targets.sort_by(|a, b| a.model.cmp(&b.model).then_with(|| a.group.cmp(&b.group)));
    targets
}

impl OpenAiRouterState {
    pub(crate) fn inflight_count(&self, group: &str) -> u64 {
        let http_inflight = self
            .inflight_by_group
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(group)
            .map_or(0, |c| c.load(Ordering::Relaxed));
        http_inflight + self.video_jobs.active_count_for_group(group)
    }

    pub(crate) fn active_video_jobs_total(&self) -> u64 {
        self.video_jobs.active_count_total()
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
            .effective_orbit_config()
            .map(std::path::Path::to_path_buf);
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
        let saved_names = app.store.saved_group_names();
        let configured_idle_unload_minutes = hs.idle_unload_minutes;
        let effective_idle_unload_minutes =
            app.idle_unload.effective(configured_idle_unload_minutes);
        let idle_unload_override = app.idle_unload.override_value();
        let mut hotswap_json = hs.policy_snapshot(saved_names.as_ref());
        hotswap_json.insert(
            "idle_unload_minutes".into(),
            json!(effective_idle_unload_minutes),
        );
        hotswap_json.insert(
            "idle_unload_minutes_config".into(),
            json!(configured_idle_unload_minutes),
        );
        hotswap_json.insert(
            "idle_unload_minutes_override".into(),
            json!(idle_unload_override),
        );
        let group_idle_seconds: BTreeMap<String, u64> = app
            .store
            .running_groups_activity()
            .into_iter()
            .filter(|g| g.serving)
            .map(|g| (g.group, g.idle_elapsed.as_secs()))
            .collect();
        let persisted_models_count = app.store.persisted_models_snapshot().len();
        hotswap_json.insert("group_idle_seconds".into(), json!(group_idle_seconds));
        hotswap_json.insert(
            "persisted_models_count".into(),
            json!(persisted_models_count),
        );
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
                "idle_unloads": hc.idle_unloads,
                "lru_evictions": hc.lru_evictions,
                "wakes_succeeded": hc.wakes_succeeded,
                "wakes_failed": hc.wakes_failed,
                "wakes_coalesced": hc.wakes_coalesced,
            }),
        );
        json!({
            "enabled": cfg.enabled,
            "listen": cfg.listen,
            "public_url": cfg.public_url,
            "require_auth": cfg.require_auth,
            "configured_keys": configured_key_count(cfg),
            "active_model_alias": cfg.effective_active_model_alias(),
            "include_http_services": cfg.include_http_services,
            "active_streams": self.active_streams.load(Ordering::Relaxed),
            "active_video_jobs": self.active_video_jobs_total(),
            "requests_total": self.requests_total.load(Ordering::Relaxed),
            "errors_total": self.errors_total.load(Ordering::Relaxed),
            "routes": routes,
            "hotswap": Value::Object(hotswap_json),
        })
    }
}

fn has_forbidden_path_byte(s: &str) -> bool {
    s.bytes().any(|b| b == b'\\' || b < 0x20 || b == 0x7F)
}

fn percent_decode_path_segment(raw: &str) -> Option<String> {
    let bytes = raw.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0usize;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            if i + 2 >= bytes.len() {
                return None;
            }
            let hex = |b: u8| match b {
                b'0'..=b'9' => Some(b - b'0'),
                b'a'..=b'f' => Some(b - b'a' + 10),
                b'A'..=b'F' => Some(b - b'A' + 10),
                _ => None,
            };
            let hi = hex(bytes[i + 1])?;
            let lo = hex(bytes[i + 2])?;
            out.push((hi << 4) | lo);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).ok()
}

/// Validate that neither raw path segments nor percent-decoded path segments contain
/// `.`, `..`, `\`, or ASCII control bytes (`< 0x20` or `0x7F`).
pub(crate) fn validate_inference_request_path(path: &str) -> Result<(), &'static str> {
    if has_forbidden_path_byte(path) {
        return Err("Request path contains forbidden backslash or control characters");
    }
    for raw_seg in path.split('/') {
        if raw_seg == "." || raw_seg == ".." {
            return Err("Request path contains dot-segment traversal");
        }
        let Some(decoded_seg) = percent_decode_path_segment(raw_seg) else {
            return Err("Request path contains invalid percent-encoding");
        };
        if has_forbidden_path_byte(&decoded_seg) {
            return Err("Request path contains forbidden encoded characters");
        }
        for sub_seg in decoded_seg.split('/') {
            if sub_seg == "." || sub_seg == ".." {
                return Err("Request path contains encoded dot-segment traversal");
            }
        }
    }
    Ok(())
}

async fn reject_blocked_inference_paths(request: Request, next: Next) -> Response {
    let path = request.uri().path();
    if chaldea_prism::headers::is_blocked_inference_path(path) {
        return openai_error(
            StatusCode::NOT_FOUND,
            "invalid_request_error",
            "not_found",
            "No such route on Chaldea OpenAI router",
        );
    }
    if let Err(reason) = validate_inference_request_path(path) {
        return openai_error(
            StatusCode::BAD_REQUEST,
            "invalid_request_error",
            "invalid_path",
            reason,
        );
    }
    next.run(request).await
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
        .route("/v1/rerank", post(proxy_v1_post))
        .route("/rerank", post(proxy_v1_post))
        .route("/rerank/", post(proxy_v1_post))
        .route("/v1/responses", post(create_response))
        .route(
            "/v1/responses/{id}",
            get(retrieve_response).delete(delete_response),
        )
        .route("/v1/messages", post(proxy_v1_post))
        .route("/v1/images/generations", post(proxy_v1_post))
        .route("/v1/images/edits", post(proxy_v1_post))
        .route("/v1/audio/speech", post(proxy_v1_post))
        .route("/v1/audio/transcriptions", post(proxy_v1_post))
        .route("/v1/audio/translations", post(proxy_v1_post))
        .route(
            "/v1/audio/voices",
            get(list_audio_voices).post(create_audio_voice),
        )
        .route(
            "/v1/audio/voices/",
            get(list_audio_voices).post(create_audio_voice),
        )
        .route("/v1/audio/voices/{id}", delete(delete_audio_voice))
        .route("/v1/videos", post(proxy_v1_post).get(list_videos))
        .route("/v1/videos/", post(proxy_v1_post).get(list_videos))
        .route("/v1/videos/{id}", get(retrieve_video).delete(delete_video))
        .route("/v1/videos/{id}/content", get(stream_video_content))
        .route("/tokenize", post(proxy_v1_post))
        .route("/tokenize/", post(proxy_v1_post))
        .route("/v1/tokenize", post(proxy_v1_post))
        .route("/v1/tokenize/", post(proxy_v1_post))
        .route("/v1/{*path}", post(proxy_v1_post))
        .route(
            "/flare.continuations.v1.ContinuationService/{method}",
            post(proxy_continuations_grpc),
        )
        .route_layer(middleware::from_fn_with_state(
            app.clone(),
            authorize_openai,
        ));

    Router::new()
        .route("/health", get(health))
        .merge(protected)
        .fallback(|headers: HeaderMap| async move {
            if is_grpc_content_type(&headers) {
                return grpc_error_response(
                    GRPC_STATUS_UNIMPLEMENTED,
                    "No such gRPC service on Chaldea OpenAI router",
                );
            }
            openai_error(
                StatusCode::NOT_FOUND,
                "invalid_request_error",
                "not_found",
                "No such route on Chaldea OpenAI router (use /v1/models or /v1/chat/completions)",
            )
        })
        .layer(DefaultBodyLimit::max(max_body))
        .layer(middleware::from_fn(reject_blocked_inference_paths))
        .with_state(app)
}
