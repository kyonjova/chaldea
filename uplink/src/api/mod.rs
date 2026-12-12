//! The HTTP API.
//!
//! Every route but `GET /api/health` and `GET /api/ready` requires `Authorization: Bearer KEY`
//! with a key created by `chaldea key new`. Responses are JSON (except Prometheus text on
//! `/api/self-metrics` and SSE streams); errors are `{"error": "..."}` with a 4xx or 5xx status.

mod cores;
mod groups;
mod jobs;
mod schedule;
mod services;
mod system;
#[cfg(test)]
mod tests;

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use axum::Router;
use axum::extract::{DefaultBodyLimit, MatchedPath, Request, State};
use axum::http::{Method, StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::audit::AuditBus;
use crate::bench::Bench;
use crate::catalog::CatalogState;
use crate::config::Config;
use crate::control::{Control, Operation, Refusal, StopDrain};
use crate::flare::{Cores, Flare, FlareError, Ls, Status};
use crate::gateway::GatewayState;
pub(super) use crate::keys::KeyScope;
use crate::keys::Keys;
use crate::maint::Maintenance;
use crate::metrics::Store;
use crate::observability::SelfMetrics;
use crate::openai::OpenAiRouterState;
use crate::quiet_hours::QuietHoursManager;
use crate::services::ServiceRegistry;
use crate::tools::ToolCache;

pub(crate) use cores::{is_known_cluster_node, is_local_node_name};
pub(crate) use system::resolve_active_endpoints;

/// How long a listing is reused. Each `flare orbit` query opens a session to every node.
const LS_TTL: Duration = Duration::from_secs(2);
const STATUS_TTL: Duration = Duration::from_secs(10);
const CORES_TTL: Duration = Duration::from_secs(10);
/// Minimum interval between `flare --version` re-probes when startup probing returned `None`.
const FLARE_VERSION_REPROBE_COOLDOWN: Duration = Duration::from_secs(15);
/// Per-(key, matched_route) dedupe window for `auth_forbidden` audit writes so a `read` key
/// cannot flood `audit.jsonl` (even via distinct HTTP extension methods) and rotate out history.
const AUTH_FORBIDDEN_DEDUPE_WINDOW: Duration = Duration::from_secs(60);
const AUTH_FORBIDDEN_DEDUPE_CAP: usize = 512;
const AUTH_UNAUTH_GLOBAL_MAX_PER_MIN: usize = 60;
pub(crate) const MAX_SSE_STREAMS: usize = 32;
pub(crate) const MAX_SSE_STREAMS_PER_KEY: usize = 12;
pub(crate) const ADMIN_SSE_RESERVE: usize = 8;
pub(crate) const MAX_ATTACH_STREAMS: usize = 8;
pub(crate) const MAX_ATTACH_STREAMS_PER_KEY: usize = 4;
pub(crate) const ADMIN_ATTACH_RESERVE: usize = 2;

/// Single authoritative fleet-wide exclusion lease shared across all mutating subsystems
/// (`control`, `maintenance`, `flare_update`, `benchmark`, `download`, `relocate`, `delete`)
/// so no two mutating pipelines can interleave in either direction (H1 + M7).
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct FleetLeaseHolder {
    pub owner: &'static str,
    pub reason: String,
    pub acquired_at: u64,
    #[serde(skip)]
    token: u64,
}

#[derive(Default)]
pub struct FleetLease {
    next_token: std::sync::atomic::AtomicU64,
    holder: Mutex<Option<FleetLeaseHolder>>,
}

pub struct FleetLeaseGuard {
    lease: Arc<FleetLease>,
    token: u64,
}

impl Drop for FleetLeaseGuard {
    fn drop(&mut self) {
        let mut g = self.lease.holder.lock().unwrap_or_else(|e| e.into_inner());
        if g.as_ref().is_some_and(|h| h.token == self.token) {
            *g = None;
        }
    }
}

enum LeaseAcquireMode {
    Exclusive,
    PreemptAny,
    PreemptUnless(&'static str),
}

impl FleetLease {
    fn install(
        self: &Arc<Self>,
        mode: LeaseAcquireMode,
        owner: &'static str,
        reason: impl Into<String>,
    ) -> Result<(FleetLeaseGuard, Option<FleetLeaseHolder>), FleetLeaseHolder> {
        let mut g = self.holder.lock().unwrap_or_else(|e| e.into_inner());
        let prev = match mode {
            LeaseAcquireMode::Exclusive => {
                if let Some(existing) = g.as_ref() {
                    return Err(existing.clone());
                }
                None
            }
            LeaseAcquireMode::PreemptAny => g.take(),
            LeaseAcquireMode::PreemptUnless(protected_owner) => {
                if let Some(existing) = g.as_ref()
                    && existing.owner == protected_owner
                {
                    return Err(existing.clone());
                }
                g.take()
            }
        };
        let token = self
            .next_token
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
            + 1;
        let acquired_at = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_millis() as u64);
        *g = Some(FleetLeaseHolder {
            owner,
            reason: reason.into(),
            acquired_at,
            token,
        });
        Ok((
            FleetLeaseGuard {
                lease: self.clone(),
                token,
            },
            prev,
        ))
    }

    pub fn try_acquire(
        self: &Arc<Self>,
        owner: &'static str,
        reason: impl Into<String>,
    ) -> Result<FleetLeaseGuard, FleetLeaseHolder> {
        self.install(LeaseAcquireMode::Exclusive, owner, reason)
            .map(|(guard, _)| guard)
    }

    pub fn current(&self) -> Option<FleetLeaseHolder> {
        self.holder
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    /// Preempt any existing holder for safety-critical operations (e.g. UPS battery emergency
    /// shutdown). The new monotonic token ensures the preempted holder's old `Drop` guard
    /// will NOT clear the preemptor's lease when the preempted job later unwinds.
    pub fn preempt(
        self: &Arc<Self>,
        owner: &'static str,
        reason: impl Into<String>,
    ) -> (FleetLeaseGuard, Option<FleetLeaseHolder>) {
        self.install(LeaseAcquireMode::PreemptAny, owner, reason)
            .expect("PreemptAny never fails")
    }

    /// Preempt any existing holder UNLESS the current holder is `protected_owner` (e.g. an active
    /// UPS emergency unload may preempt normal work, but must NEVER preempt or clear an in-flight
    /// `"maintenance"` lease such as an OS upgrade or UPS emergency fleet shutdown — r-1).
    pub fn preempt_unless_owner(
        self: &Arc<Self>,
        protected_owner: &'static str,
        owner: &'static str,
        reason: impl Into<String>,
    ) -> Result<(FleetLeaseGuard, Option<FleetLeaseHolder>), FleetLeaseHolder> {
        self.install(
            LeaseAcquireMode::PreemptUnless(protected_owner),
            owner,
            reason,
        )
    }

    /// Explicitly clear the current lease (operator escape hatch behind admin auth, H-1).
    pub fn force_break(&self) -> Option<FleetLeaseHolder> {
        self.holder.lock().unwrap_or_else(|e| e.into_inner()).take()
    }
}

#[derive(Default)]
struct StreamLimiterState {
    total: usize,
    per_key: HashMap<String, usize>,
}

/// Global + per-key + admin-reserved concurrency limiter for SSE and log-attach streams.
pub(crate) struct StreamLimiter {
    global_cap: usize,
    per_key_cap: usize,
    admin_reserve: usize,
    state: Mutex<StreamLimiterState>,
}

impl StreamLimiter {
    fn new(global_cap: usize, per_key_cap: usize, admin_reserve: usize) -> Self {
        Self {
            global_cap,
            per_key_cap,
            admin_reserve,
            state: Mutex::new(StreamLimiterState::default()),
        }
    }

    fn try_acquire(
        self: &Arc<Self>,
        key: &str,
        is_admin: bool,
    ) -> Result<StreamSlotGuard, (usize, usize, &'static str)> {
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let effective_global = if is_admin {
            self.global_cap
        } else {
            self.global_cap.saturating_sub(self.admin_reserve)
        };
        if st.total >= effective_global {
            let reason = if is_admin {
                "global"
            } else {
                "non-admin pool (admin reserve protected)"
            };
            return Err((st.total, effective_global, reason));
        }
        let key_cur = st.per_key.get(key).copied().unwrap_or(0);
        if !is_admin && key_cur >= self.per_key_cap {
            return Err((key_cur, self.per_key_cap, "per-key"));
        }
        st.total += 1;
        *st.per_key.entry(key.to_owned()).or_insert(0) += 1;
        Ok(StreamSlotGuard {
            limiter: self.clone(),
            key: key.to_owned(),
        })
    }
}

/// Bounded concurrency guard for SSE subscriptions and `flare orbit attach` log streams.
pub(crate) struct StreamSlotGuard {
    limiter: Arc<StreamLimiter>,
    key: String,
}

impl Drop for StreamSlotGuard {
    fn drop(&mut self) {
        let mut st = self.limiter.state.lock().unwrap_or_else(|e| e.into_inner());
        st.total = st.total.saturating_sub(1);
        if let Some(count) = st.per_key.get_mut(&self.key) {
            if *count <= 1 {
                st.per_key.remove(&self.key);
            } else {
                *count -= 1;
            }
        }
    }
}

type Cached<T> = tokio::sync::Mutex<Option<(Instant, Arc<T>)>>;
type ForbiddenDedupeKey = (String, String);

pub struct App {
    pub config: Config,
    pub flare: Flare,
    pub store: Arc<Store>,
    pub keys: Mutex<Keys>,
    keys_reload_lock: tokio::sync::Mutex<()>,
    flare_version: tokio::sync::Mutex<(Option<String>, Option<Instant>)>,
    auth_forbidden_dedupe: Mutex<HashMap<ForbiddenDedupeKey, (Instant, u64)>>,
    auth_unauthorized_dedupe: Mutex<HashMap<ForbiddenDedupeKey, (Instant, u64)>>,
    auth_unauthorized_global: Mutex<(Instant, usize, u64)>,
    pub fleet_lease: Arc<FleetLease>,
    pub(crate) sse_limiter: Arc<StreamLimiter>,
    pub(crate) attach_limiter: Arc<StreamLimiter>,
    /// Tracks `core` path for unsaved (`persistent: false`) groups launched through Chaldea.
    ephemeral_cores: Mutex<HashMap<String, String>>,
    pub control: Control,
    pub bench: Bench,
    pub maint: Maintenance,
    pub tool_cache: ToolCache,
    pub catalog: CatalogState,
    pub services: Arc<ServiceRegistry>,
    pub gateway: GatewayState,
    pub openai: OpenAiRouterState,
    pub quiet_hours: QuietHoursManager,
    pub ups: crate::ups::UpsManager,
    pub flare_update: crate::flare_update::FlareUpdateManager,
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
        let quiet_hours = QuietHoursManager::open(&config.quiet_hours, &state_directory);
        let ups = crate::ups::UpsManager::new(config.ups.clone());
        let flare_update = crate::flare_update::FlareUpdateManager::open(
            &config.flare_update,
            state_directory.clone(),
        );
        Self {
            config,
            flare,
            store,
            keys: Mutex::new(keys),
            keys_reload_lock: tokio::sync::Mutex::new(()),
            flare_version: tokio::sync::Mutex::new((flare_version, None)),
            auth_forbidden_dedupe: Mutex::new(HashMap::new()),
            auth_unauthorized_dedupe: Mutex::new(HashMap::new()),
            auth_unauthorized_global: Mutex::new((Instant::now(), 0, 0)),
            fleet_lease: Arc::new(FleetLease::default()),
            sse_limiter: Arc::new(StreamLimiter::new(
                MAX_SSE_STREAMS,
                MAX_SSE_STREAMS_PER_KEY,
                ADMIN_SSE_RESERVE,
            )),
            attach_limiter: Arc::new(StreamLimiter::new(
                MAX_ATTACH_STREAMS,
                MAX_ATTACH_STREAMS_PER_KEY,
                ADMIN_ATTACH_RESERVE,
            )),
            ephemeral_cores: Mutex::new(HashMap::new()),
            control: Control::open(&state_directory),
            bench: Bench::default(),
            maint: Maintenance::open(&state_directory),
            tool_cache: ToolCache::default(),
            catalog: CatalogState::open(&state_directory),
            services,
            gateway: GatewayState::default(),
            openai: OpenAiRouterState::default(),
            quiet_hours,
            ups,
            flare_update,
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

    pub fn record_ephemeral_core(&self, group_name: &str, core: &str) {
        let mut map = self
            .ephemeral_cores
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if map.len() >= 128 && !map.contains_key(group_name) {
            map.clear();
        }
        map.insert(group_name.to_owned(), core.to_owned());
    }

    pub fn ephemeral_core_for(&self, group_name: &str) -> Option<String> {
        self.ephemeral_cores
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(group_name)
            .cloned()
    }

    pub(crate) fn acquire_sse_slot(
        &self,
        key: &str,
        is_admin: bool,
    ) -> Result<StreamSlotGuard, ApiError> {
        self.sse_limiter
            .try_acquire(key, is_admin)
            .map_err(|(active, limit, pool)| {
                ApiError(
                    StatusCode::TOO_MANY_REQUESTS,
                    format!(
                        "too many concurrent SSE streams (active {active}/{limit}, {pool} cap)"
                    ),
                )
            })
    }

    pub(crate) fn acquire_attach_slot(
        &self,
        key: &str,
        is_admin: bool,
    ) -> Result<StreamSlotGuard, ApiError> {
        self.attach_limiter
            .try_acquire(key, is_admin)
            .map_err(|(active, limit, pool)| {
                ApiError(
                    StatusCode::TOO_MANY_REQUESTS,
                    format!(
                        "too many concurrent launch log streams (active {active}/{limit}, {pool} cap)"
                    ),
                )
            })
    }

    fn dedupe_auth_event(
        bucket: &Mutex<HashMap<ForbiddenDedupeKey, (Instant, u64)>>,
        key: &str,
        path: &str,
    ) -> Option<u64> {
        let now = Instant::now();
        let mut map = bucket.lock().unwrap_or_else(|e| e.into_inner());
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

    /// Dedupe `auth_forbidden` audit writes per `(key, matched_route)` within a 60 s window
    /// (intentionally omitting the attacker-controlled HTTP method from the bucket key) so a
    /// leaked `read` key cannot flood `audit.jsonl` with arbitrary extension methods.
    fn should_audit_forbidden(&self, key: &str, path: &str) -> Option<u64> {
        Self::dedupe_auth_event(&self.auth_forbidden_dedupe, key, path)
    }

    /// Dedupe `auth_unauthorized` audit writes per `(key_fingerprint, matched_route)` within a
    /// 60 s window AND cap global 401 audit writes across rotating invalid tokens to
    /// `AUTH_UNAUTH_GLOBAL_MAX_PER_MIN` per 60 s so rotating guesses cannot flood `audit.jsonl`.
    fn should_audit_unauthorized(&self, fingerprint: &str, path: &str) -> Option<u64> {
        let per_fp = Self::dedupe_auth_event(&self.auth_unauthorized_dedupe, fingerprint, path)?;
        let now = Instant::now();
        let mut global = self
            .auth_unauthorized_global
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if now.duration_since(global.0) >= AUTH_FORBIDDEN_DEDUPE_WINDOW {
            let prev_suppressed = global.2;
            *global = (now, 1, 0);
            return Some(per_fp.saturating_add(prev_suppressed));
        }
        if global.1 >= AUTH_UNAUTH_GLOBAL_MAX_PER_MIN {
            global.2 = global.2.saturating_add(1);
            return None;
        }
        global.1 += 1;
        Some(per_fp)
    }

    /// Return cached `flare --version`, re-probing with a cooldown when `None` so a transient
    /// startup failure never pins `/api/health` and `/api/ready` to `degraded` forever.
    /// Releases the mutex before awaiting the subprocess so concurrent health/ready probes
    /// fail fast instead of queuing behind an in-flight probe.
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

    /// Forget cached `ls` and `status` listings so the next read reflects completed operations.
    pub async fn invalidate(&self) {
        *self.ls.lock().await = None;
        *self.status.lock().await = None;
    }

    /// Forget cached core listings after a remove, relocate, or GC operation.
    pub async fn invalidate_cores(&self) {
        *self.cores.lock().await = None;
    }

    #[cfg(test)]
    pub(crate) async fn cores_cache_is_populated(&self) -> bool {
        self.cores.lock().await.is_some()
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

    /// Cached `flare orbit ls` (`LS_TTL = 2 s`). Intentionally holds `self.ls` across
    /// `self.flare.ls().await` (bounded by `QUERY_TIMEOUT = 20 s`) to coalesce concurrent
    /// dashboard/API requests into one probe per window.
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

    pub(super) async fn status(&self) -> Result<Arc<Status>, FlareError> {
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
pub(super) struct Json(Value);

impl IntoResponse for Json {
    fn into_response(self) -> Response {
        let mut body = self.0.to_string();
        body.push('\n');
        ([(header::CONTENT_TYPE, "application/json")], body).into_response()
    }
}

#[derive(Debug)]
pub(super) struct ApiError(StatusCode, String);

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let mut resp = (self.0, Json(json!({"error": self.1}))).into_response();
        if self.0 == StatusCode::TOO_MANY_REQUESTS {
            resp.headers_mut()
                .insert(header::RETRY_AFTER, header::HeaderValue::from_static("5"));
        }
        resp
    }
}

impl From<FlareError> for ApiError {
    fn from(error: FlareError) -> Self {
        Self(StatusCode::BAD_GATEWAY, error.0)
    }
}

/// The name of the key a request presented.
#[derive(Clone)]
pub(super) struct KeyName(String);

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

/// Explicit scope classification for every protected Uplink API `(method, path)` pair.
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
        | (true, _, "/api/flare-update")
        | (true, _, "/api/flare-update/stream")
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
        | (true, _, "/api/metrics/prometheus")
        | (true, _, "/api/metrics/stream")
        | (true, _, "/api/self-metrics")
        | (true, _, "/api/fleet/lease")
        | (true, _, "/api/quiet-hours")
        | (true, _, "/api/ups")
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
        | (false, &Method::POST, "/api/full/restart")
        | (false, &Method::POST, "/api/fleet/down")
        | (false, &Method::POST, "/api/quiet-hours/snooze")
        | (false, &Method::POST, "/api/quiet-hours/run-now")
        | (false, &Method::POST, "/api/flare-update/verify") => Some(KeyScope::Control),

        // Destructive, host-modifying, or persistent-definition mutations.
        (false, &Method::POST, "/api/cores/push")
        | (false, &Method::POST, "/api/cores/relocate")
        | (false, &Method::POST, "/api/cores/remove")
        | (false, &Method::POST, "/api/cores/gc")
        | (false, &Method::POST, "/api/groups/launch")
        | (false, &Method::DELETE, "/api/groups/{name}")
        | (false, &Method::POST, "/api/maintenance/update")
        | (false, &Method::POST, "/api/maintenance/reboot")
        | (false, &Method::POST, "/api/maintenance/shutdown")
        | (false, &Method::POST, "/api/maintenance/dismiss")
        | (false, &Method::POST, "/api/maintenance/cancel")
        | (false, &Method::POST, "/api/flare-update/config")
        | (false, &Method::POST, "/api/flare-update/start")
        | (false, &Method::POST, "/api/flare-update/cancel")
        | (false, &Method::POST, "/api/downloads")
        | (false, &Method::POST, "/api/downloads/cancel")
        | (false, &Method::POST, "/api/models/delete")
        | (false, &Method::POST, "/api/services")
        | (false, &Method::DELETE, "/api/services/{id}")
        | (false, &Method::POST, "/api/fleet/lease/break")
        | (false, &Method::POST, "/api/quiet-hours") => Some(KeyScope::Admin),

        _ => None,
    }
}

/// Required privilege tier for every protected Uplink API route.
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
        let path = request
            .extensions()
            .get::<MatchedPath>()
            .map(MatchedPath::as_str)
            .unwrap_or_else(|| request.uri().path())
            .to_owned();
        let fingerprint = match presented {
            Some(tok) => {
                let digest = Sha256::digest(tok.as_bytes());
                format!(
                    "sha256:{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
                    digest[0], digest[1], digest[2], digest[3], digest[4], digest[5]
                )
            }
            None => "missing".to_owned(),
        };
        if let Some(suppressed) = app.should_audit_unauthorized(&fingerprint, &path) {
            let mut ev = json!({
                "event": "auth_unauthorized",
                "reason": if presented.is_some() { "invalid_key" } else { "missing_key" },
                "key_fingerprint": fingerprint,
                "method": request.method().as_str(),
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
    request.extensions_mut().insert(verified.scope);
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

impl From<Refusal> for Response {
    fn from(refusal: Refusal) -> Self {
        let (status, body) = match refusal {
            Refusal::Unknown(name) => (
                StatusCode::NOT_FOUND,
                json!({"error": format!("no saved group named {name}")}),
            ),
            Refusal::State(error) => (StatusCode::CONFLICT, json!({"error": error})),
            Refusal::AlreadyRunning(name) => (
                StatusCode::CONFLICT,
                json!({"error": format!("group {name} is already running")}),
            ),
            Refusal::FleetBusy { owner, reason } => (
                StatusCode::CONFLICT,
                json!({"error": format!("fleet is busy: {owner} ({reason})")}),
            ),
            Refusal::FleetActive(workloads) => (
                StatusCode::CONFLICT,
                json!({
                    "error": format!(
                        "cannot down fleet while workloads are active: {}",
                        workloads.join("; ")
                    ),
                    "active_workloads": workloads,
                }),
            ),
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

impl From<crate::control::FleetDownOutcome> for Response {
    fn from(outcome: crate::control::FleetDownOutcome) -> Self {
        match outcome {
            crate::control::FleetDownOutcome::AlreadyIdle => (
                StatusCode::OK,
                Json(json!({
                    "already_idle": true,
                    "message": "Fleet is already idle — no Flare groups or controllable services are running.",
                    "stopping_groups": [],
                    "stopping_services": [],
                })),
            )
                .into_response(),
            crate::control::FleetDownOutcome::Started(plan) => (
                StatusCode::ACCEPTED,
                Json(json!({
                    "already_idle": false,
                    "operation": plan.operation,
                    "stopping_groups": plan.stopping_groups,
                    "stopping_services": plan.stopping_services,
                })),
            )
                .into_response(),
        }
    }
}

pub(super) fn accepted(result: Result<Operation, Refusal>) -> Response {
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
pub(super) struct StopOptions {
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
pub(super) struct SwitchRequest {
    /// The saved group to start.
    to: String,
    #[serde(default)]
    force: bool,
    #[serde(default)]
    drain: bool,
    #[serde(default)]
    drain_timeout_seconds: Option<u64>,
}

pub(super) fn default_true() -> bool {
    true
}

/// An absent body is the defaults; a present one must be the expected JSON object.
pub(super) fn body<T: Default + serde::de::DeserializeOwned>(bytes: &[u8]) -> Result<T, ApiError> {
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

pub fn router(app: Arc<App>) -> Router {
    let protected = Router::new()
        .route("/api/cluster", get(groups::cluster))
        .route("/api/cluster/placements", get(groups::cluster_placements))
        .route("/api/cluster/purge", post(groups::purge_cluster))
        .route("/api/cores", get(cores::cores))
        .route("/api/cores/local", get(cores::get_cores_local))
        .route("/api/cores/inspect-trust", get(cores::inspect_core_trust))
        .route("/api/cores/push", post(cores::push_core))
        .route("/api/cores/relocate", post(cores::relocate_core))
        .route("/api/cores/remove", post(cores::remove_core))
        .route("/api/cores/gc", post(cores::gc_cores))
        .route("/api/notify/test", post(system::test_notify))
        .route("/api/gateway", get(system::get_gateway))
        .route("/api/gateway/sync", post(system::sync_gateway))
        .route("/api/groups", get(groups::groups))
        .route(
            "/api/groups/build-command",
            post(groups::build_group_command),
        )
        .route("/api/groups/launch", post(groups::launch_group))
        .route("/api/groups/{name}", delete(groups::remove_group))
        .route("/api/groups/{name}/start", post(groups::start_group))
        .route("/api/groups/{name}/stop", post(groups::stop_group))
        .route("/api/groups/{name}/ping", post(groups::ping_group))
        .route("/api/groups/{name}/logs", get(groups::logs))
        .route("/api/audit", get(system::get_audit))
        .route("/api/audit/stream", get(system::stream_audit))
        .route("/api/config", get(system::get_config))
        .route("/api/doctor", get(system::get_doctor))
        .route("/api/fleet/lease", get(system::get_fleet_lease))
        .route("/api/fleet/lease/break", post(system::break_fleet_lease))
        .route("/api/fleet/down", post(services::fleet_down))
        .route("/api/switch", post(groups::switch_group))
        .route("/api/operation", get(groups::operation))
        .route("/api/operation/stream", get(groups::stream_operation))
        .route("/api/operation/cancel", post(groups::cancel_operation))
        .route(
            "/api/benchmark",
            get(jobs::get_benchmark).post(jobs::start_benchmark),
        )
        .route("/api/benchmark/stream", get(jobs::stream_benchmark))
        .route("/api/benchmark/cancel", post(jobs::cancel_benchmark))
        .route("/api/tools", get(system::get_tools))
        .route("/api/maintenance", get(jobs::get_maintenance))
        .route(
            "/api/maintenance/update",
            post(jobs::start_maintenance_update),
        )
        .route(
            "/api/maintenance/reboot",
            post(jobs::confirm_maintenance_reboot),
        )
        .route(
            "/api/maintenance/shutdown",
            post(jobs::request_maintenance_shutdown),
        )
        .route(
            "/api/maintenance/dismiss",
            post(jobs::dismiss_maintenance_reboot),
        )
        .route("/api/maintenance/cancel", post(jobs::cancel_maintenance))
        .route("/api/maintenance/stream", get(jobs::stream_maintenance))
        .route("/api/flare-update", get(jobs::get_flare_update))
        .route(
            "/api/flare-update/config",
            post(jobs::update_flare_update_config),
        )
        .route("/api/flare-update/start", post(jobs::start_flare_update))
        .route("/api/flare-update/verify", post(jobs::verify_flare_update))
        .route("/api/flare-update/cancel", post(jobs::cancel_flare_update))
        .route("/api/flare-update/stream", get(jobs::stream_flare_update))
        .route("/api/catalog/recipes", get(cores::get_catalog_recipes))
        .route("/api/catalog/cores", get(cores::get_catalog_cores))
        .route(
            "/api/catalog/cores/inspect",
            get(cores::inspect_catalog_core),
        )
        .route("/api/catalog/inventory", get(cores::get_catalog_inventory))
        .route(
            "/api/downloads",
            get(cores::get_downloads).post(cores::start_download),
        )
        .route("/api/downloads/cancel", post(cores::cancel_download))
        .route("/api/downloads/stream", get(cores::stream_downloads))
        .route("/api/models/delete", post(cores::delete_model))
        .route("/api/comfy", get(services::get_comfy))
        .route("/api/comfy/start", post(services::start_comfy))
        .route("/api/comfy/stop", post(services::stop_comfy))
        .route("/api/comfy/logs", get(services::comfy_logs))
        .route(
            "/api/services",
            get(services::list_services).post(services::register_service),
        )
        .route(
            "/api/services/{id}",
            get(services::get_service).delete(services::deregister_service),
        )
        .route("/api/services/{id}/start", post(services::start_service))
        .route("/api/services/{id}/stop", post(services::stop_service))
        .route("/api/services/{id}/logs", get(services::service_logs))
        .route("/api/full/start", post(services::full_start))
        .route("/api/full/stop", post(services::full_stop))
        .route("/api/full/restart", post(services::full_restart))
        .route("/api/metrics", get(system::metrics))
        .route("/api/metrics/prometheus", get(system::cluster_prometheus))
        .route("/api/metrics/stream", get(system::stream))
        .route("/api/self-metrics", get(system::get_self_metrics))
        .route(
            "/api/quiet-hours",
            get(schedule::get_quiet_hours).post(schedule::update_quiet_hours),
        )
        .route(
            "/api/quiet-hours/snooze",
            post(schedule::snooze_quiet_hours),
        )
        .route(
            "/api/quiet-hours/run-now",
            post(schedule::run_quiet_hours_now),
        )
        .route("/api/ups", get(schedule::get_ups))
        .route_layer(middleware::from_fn_with_state(app.clone(), authorize));
    Router::new()
        .route("/api/health", get(system::health))
        .route("/api/ready", get(system::ready))
        .merge(protected)
        .route_layer(middleware::from_fn_with_state(app.clone(), observe_http))
        .fallback(not_found)
        .layer(DefaultBodyLimit::max(256 * 1024))
        .with_state(app)
}
