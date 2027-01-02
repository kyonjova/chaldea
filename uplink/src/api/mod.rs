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
use std::convert::Infallible;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use axum::Router;
use axum::extract::{DefaultBodyLimit, MatchedPath, Request, State};
use axum::http::{Method, StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use axum::routing::MethodRouter;
#[cfg(test)]
use axum::routing::get;
use futures_util::{Stream, StreamExt};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio_stream::wrappers::BroadcastStream;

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

pub(crate) use cores::is_known_cluster_node;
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
pub(super) const MAX_MODELS_SEARCH_CONCURRENCY: usize = 4;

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
    #[serde(skip)]
    preemptible_by_ups: bool,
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

impl FleetLeaseGuard {
    /// Update whether a safety-critical UPS emergency shutdown may preempt this lease
    /// (e.g., set `true` once a reboot job moves from active OS/power dispatch into
    /// passive post-reboot readiness polling).
    pub fn set_preemptible_by_ups(&self, preemptible: bool) {
        let mut g = self.lease.holder.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(h) = g.as_mut()
            && h.token == self.token
        {
            h.preemptible_by_ups = preemptible;
        }
    }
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
    PreemptPreemptible,
    PreemptUnless(&'static str),
}

impl FleetLease {
    fn install(
        self: &Arc<Self>,
        mode: LeaseAcquireMode,
        owner: &'static str,
        reason: impl Into<String>,
        preemptible_by_ups: bool,
    ) -> Result<(FleetLeaseGuard, Option<FleetLeaseHolder>), FleetLeaseHolder> {
        let mut g = self.holder.lock().unwrap_or_else(|e| e.into_inner());
        let prev = match mode {
            LeaseAcquireMode::Exclusive => {
                if let Some(existing) = g.as_ref() {
                    return Err(existing.clone());
                }
                None
            }
            LeaseAcquireMode::PreemptPreemptible => {
                if let Some(existing) = g.as_ref()
                    && !existing.preemptible_by_ups
                {
                    return Err(existing.clone());
                }
                g.take()
            }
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
            preemptible_by_ups,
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
        self.install(LeaseAcquireMode::Exclusive, owner, reason, true)
            .map(|(guard, _)| guard)
    }

    /// Acquire the fleet lease exclusively and mark it non-preemptible by UPS emergency
    /// shutdowns (used for in-flight `apt`/`fwupdmgr` upgrades and active power dispatches).
    pub fn try_acquire_non_preemptible(
        self: &Arc<Self>,
        owner: &'static str,
        reason: impl Into<String>,
    ) -> Result<FleetLeaseGuard, FleetLeaseHolder> {
        self.install(LeaseAcquireMode::Exclusive, owner, reason, false)
            .map(|(guard, _)| guard)
    }

    pub fn current(&self) -> Option<FleetLeaseHolder> {
        self.holder
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    /// Atomically preempt any preemptible holder for a safety-critical UPS emergency shutdown,
    /// refusing without disturbing the lease if a non-preemptible operation (such as an in-flight
    /// OS/firmware upgrade) holds it.
    pub fn preempt_for_ups_shutdown(
        self: &Arc<Self>,
        owner: &'static str,
        reason: impl Into<String>,
    ) -> Result<(FleetLeaseGuard, Option<FleetLeaseHolder>), FleetLeaseHolder> {
        self.install(LeaseAcquireMode::PreemptPreemptible, owner, reason, false)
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
            true,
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

/// Supervision mode detected when handling `POST /api/system/restart`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RestartMode {
    Systemd,
    Detached,
    Foreground,
}

impl RestartMode {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Systemd => "systemd",
            Self::Detached => "detached",
            Self::Foreground => "foreground",
        }
    }
}

#[cfg(test)]
pub(crate) type RestartDispatcher = Arc<dyn Fn(RestartMode) + Send + Sync>;

pub struct App {
    /// Process-unique startup identifier exposed in `GET /api/health` and `GET /api/ready`.
    pub instance_id: String,
    pub config: Config,
    pub flare: Flare,
    pub store: Arc<Store>,
    pub keys: Mutex<Keys>,
    keys_reload_lock: tokio::sync::Mutex<()>,
    pub(crate) settings_write: Arc<tokio::sync::Mutex<()>>,
    pub(crate) fabric_probe: Arc<tokio::sync::Mutex<()>>,
    flare_version: tokio::sync::Mutex<(Option<String>, Option<Instant>)>,
    auth_forbidden_dedupe: Mutex<HashMap<ForbiddenDedupeKey, (Instant, u64)>>,
    auth_unauthorized_dedupe: Mutex<HashMap<ForbiddenDedupeKey, (Instant, u64)>>,
    auth_unauthorized_global: Mutex<(Instant, usize, u64)>,
    pub fleet_lease: Arc<FleetLease>,
    pub(crate) sse_limiter: Arc<StreamLimiter>,
    pub(crate) attach_limiter: Arc<StreamLimiter>,
    pub(super) models_search_slots: Arc<tokio::sync::Semaphore>,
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
    pub idle_unload: crate::openai::IdleUnloadOverride,
    pub quiet_hours: QuietHoursManager,
    pub ups: crate::ups::UpsManager,
    pub flare_update: crate::flare_update::FlareUpdateManager,
    pub audit: AuditBus,
    pub self_metrics: Arc<SelfMetrics>,
    pub config_warnings: Vec<String>,
    /// Where the audit log is written.
    pub state_directory: PathBuf,
    pub(crate) detached_restart_tx: Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
    #[cfg(test)]
    pub(crate) restart_mode_override: Option<RestartMode>,
    #[cfg(test)]
    pub(crate) restart_dispatcher: Option<RestartDispatcher>,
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
        let idle_unload = crate::openai::IdleUnloadOverride::open(&state_directory);
        store.attach_model_registry(&state_directory);
        Self {
            instance_id: format!("{}-{}", std::process::id(), crate::util::now_millis()),
            config,
            flare,
            store,
            keys: Mutex::new(keys),
            keys_reload_lock: tokio::sync::Mutex::new(()),
            settings_write: Arc::new(tokio::sync::Mutex::new(())),
            fabric_probe: Arc::new(tokio::sync::Mutex::new(())),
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
            models_search_slots: Arc::new(tokio::sync::Semaphore::new(
                MAX_MODELS_SEARCH_CONCURRENCY,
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
            idle_unload,
            quiet_hours,
            ups,
            flare_update,
            audit: AuditBus::default(),
            self_metrics: Arc::new(SelfMetrics::default()),
            config_warnings: Vec::new(),
            state_directory,
            detached_restart_tx: Mutex::new(None),
            #[cfg(test)]
            restart_mode_override: None,
            #[cfg(test)]
            restart_dispatcher: None,
            ls: Cached::default(),
            status: Cached::default(),
            cores: Cached::default(),
        }
    }

    pub fn with_detached_restart(self, tx: tokio::sync::oneshot::Sender<()>) -> Self {
        *self
            .detached_restart_tx
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Some(tx);
        self
    }

    pub(crate) fn has_detached_restart(&self) -> bool {
        self.detached_restart_tx
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_some()
    }

    #[cfg(test)]
    pub(crate) fn with_restart_hook(
        mut self,
        mode: RestartMode,
        dispatcher: RestartDispatcher,
    ) -> Self {
        self.restart_mode_override = Some(mode);
        self.restart_dispatcher = Some(dispatcher);
        self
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

    /// Clear cached `flare --version` and immediately re-probe so `/api/health`, `/api/ready`,
    /// and `/api/tools` observe a freshly upgraded binary right after an install completes.
    pub async fn invalidate_flare_version(&self) {
        {
            let mut guard = self.flare_version.lock().await;
            *guard = (None, None);
        }
        let _ = self.resolve_flare_version().await;
    }

    #[cfg(test)]
    pub async fn reset_flare_version_probe_cooldown(&self) {
        self.flare_version.lock().await.1 = None;
    }

    /// Forget cached `ls`, `status`, and saved-group snapshots so the next read reflects completed
    /// operations.
    pub async fn invalidate(&self) {
        *self.ls.lock().await = None;
        *self.status.lock().await = None;
        self.store.invalidate_saved_groups();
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
        let ls = {
            let mut cached = self.ls.lock().await;
            if let Some((at, ls)) = cached.as_ref()
                && at.elapsed() < LS_TTL
            {
                return Ok(ls.clone());
            }
            let ls = Arc::new(self.flare.ls().await?);
            *cached = Some((Instant::now(), ls.clone()));
            ls
        };
        // Update Store saved-group snapshot, persisted models, and Orbit agent telemetry strictly
        // outside the `self.ls` mutex.
        self.store.set_saved_groups(&ls.saved);
        self.store.sync_node_agents_from_ls(&ls.nodes);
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

/// Explicit access classification for every route mounted on the Uplink API router.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RouteScope {
    Public,
    Required(KeyScope),
}

/// Single-source table for every Uplink API route and its explicit [`RouteScope`] (`Public`,
/// `Read`, `Control`, or `Admin`).
///
/// Generates:
/// - `build_public_router()` and `build_protected_router()` for [`router`] (so zero `/api/*`
///   routes are mounted outside this table)
/// - `route_scope_explicit(method, path)` and `required_scope_explicit(method, path)` for
///   [`required_scope`] (mapping `HEAD` → `GET`)
/// - `REGISTERED_ROUTES` under `#[cfg(test)]` for dynamic scope & unauthenticated-401 verification
///
/// Duplicate `(method, path)` entries fail compilation via `#[deny(unreachable_patterns)]`,
/// and it is structurally impossible for a registered route to lack an explicit classification.
macro_rules! define_protected_routes {
    (@add_method $mr:expr, GET, $handler:path) => {
        $mr.get($handler)
    };
    (@add_method $mr:expr, POST, $handler:path) => {
        $mr.post($handler)
    };
    (@add_method $mr:expr, DELETE, $handler:path) => {
        $mr.delete($handler)
    };
    (@route_scope Public) => {
        RouteScope::Public
    };
    (@route_scope $scope:ident) => {
        RouteScope::Required(KeyScope::$scope)
    };
    (@add_public_only $mr:expr, $method:ident, $handler:path, Public) => {{
        let mr: MethodRouter<Arc<App>> = $mr.unwrap_or_default();
        Some(define_protected_routes!(@add_method mr, $method, $handler))
    }};
    (@add_public_only $mr:expr, $method:ident, $handler:path, $scope:ident) => {
        $mr
    };
    (@add_protected_only $mr:expr, $method:ident, $handler:path, Public) => {
        $mr
    };
    (@add_protected_only $mr:expr, $method:ident, $handler:path, $scope:ident) => {{
        let mr: MethodRouter<Arc<App>> = $mr.unwrap_or_default();
        Some(define_protected_routes!(@add_method mr, $method, $handler))
    }};
    (
        $(
            $path:literal => {
                $( $method:ident : $handler:path => $scope:ident ),+ $(,)?
            }
        ),* $(,)?
    ) => {
        fn build_public_router() -> Router<Arc<App>> {
            let public = Router::new();
            $(
                let mr: Option<MethodRouter<Arc<App>>> = None;
                $(
                    let mr = define_protected_routes!(@add_public_only mr, $method, $handler, $scope);
                )+
                let public = if let Some(mr) = mr {
                    public.route($path, mr)
                } else {
                    public
                };
            )*
            public
        }

        fn build_protected_router() -> Router<Arc<App>> {
            let protected = Router::new();
            $(
                let mr: Option<MethodRouter<Arc<App>>> = None;
                $(
                    let mr = define_protected_routes!(@add_protected_only mr, $method, $handler, $scope);
                )+
                let protected = if let Some(mr) = mr {
                    protected.route($path, mr)
                } else {
                    protected
                };
            )*
            protected
        }

        /// Explicit classification for every registered Uplink API `(method, path)` pair.
        #[deny(unreachable_patterns)]
        fn route_scope_explicit(method: &Method, path: &str) -> Option<RouteScope> {
            let effective = if *method == Method::HEAD {
                &Method::GET
            } else {
                method
            };
            match (effective, path) {
                $(
                    $(
                        (&Method::$method, $path) => Some(define_protected_routes!(@route_scope $scope)),
                    )+
                )*
                _ => None,
            }
        }

        /// Explicit privilege tier for every protected Uplink API `(method, path)` pair.
        /// Returns `None` for public or unregistered routes so [`required_scope`] fails closed
        /// to [`KeyScope::Admin`].
        fn required_scope_explicit(method: &Method, path: &str) -> Option<KeyScope> {
            match route_scope_explicit(method, path) {
                Some(RouteScope::Required(scope)) => Some(scope),
                Some(RouteScope::Public) | None => None,
            }
        }

        #[cfg(test)]
        const REGISTERED_ROUTES: &[(&Method, &str, RouteScope)] = &[
            $(
                $(
                    (&Method::$method, $path, define_protected_routes!(@route_scope $scope)),
                )+
            )*
        ];
    };
}

define_protected_routes! {
    "/api/health" => { GET: system::health => Public },
    "/api/ready" => { GET: system::ready => Public },
    "/api/cluster" => { GET: groups::cluster => Read },
    "/api/cluster/placements" => { GET: groups::cluster_placements => Read },
    "/api/cluster/purge" => { POST: groups::purge_cluster => Control },
    "/api/cores" => { GET: cores::cores => Read },
    "/api/cores/local" => { GET: cores::get_cores_local => Read },
    "/api/cores/inspect-trust" => { GET: cores::inspect_core_trust => Read },
    "/api/cores/push" => { POST: cores::push_core => Admin },
    "/api/cores/relocate" => { POST: cores::relocate_core => Admin },
    "/api/cores/remove" => { POST: cores::remove_core => Admin },
    "/api/cores/gc" => { POST: cores::gc_cores => Admin },
    "/api/notify/test" => { POST: system::test_notify => Control },
    "/api/gateway" => { GET: system::get_gateway => Read },
    "/api/gateway/sync" => { POST: system::sync_gateway => Control },
    "/api/gateway/idle-unload" => { POST: system::set_idle_unload => Admin },
    "/api/groups" => { GET: groups::groups => Read },
    "/api/groups/crash/dismiss" => { POST: groups::dismiss_crash => Control },
    // Pure dry-run preview builders (zero side effects).
    "/api/groups/build-command" => { POST: groups::build_group_command => Read },
    "/api/groups/plan" => { POST: groups::plan_group => Read },
    "/api/groups/launch" => { POST: groups::launch_group => Admin },
    "/api/groups/{name}" => { DELETE: groups::remove_group => Admin },
    "/api/groups/{name}/start" => { POST: groups::start_group => Control },
    "/api/groups/{name}/stop" => { POST: groups::stop_group => Control },
    "/api/groups/{name}/sleep" => { POST: groups::sleep_group => Control },
    "/api/groups/{name}/wake" => { POST: groups::wake_group => Control },
    "/api/groups/{name}/ping" => { POST: groups::ping_group => Control },
    "/api/groups/{name}/logs" => { GET: groups::logs => Read },
    "/api/audit" => { GET: system::get_audit => Read },
    "/api/audit/stream" => { GET: system::stream_audit => Read },
    "/api/config" => { GET: system::get_config => Read },
    "/api/settings" => { GET: system::get_settings => Admin, POST: system::update_settings => Admin },
    "/api/settings/notify/test" => { POST: system::test_settings_notify => Admin },
    "/api/system/restart" => { POST: system::restart_uplink => Admin },
    "/api/doctor" => { GET: system::get_doctor => Read },
    "/api/doctor/fabric" => { POST: system::probe_fabric => Control },
    "/api/fleet/lease" => { GET: system::get_fleet_lease => Read },
    "/api/fleet/lease/break" => { POST: system::break_fleet_lease => Admin },
    "/api/fleet/down" => { POST: services::fleet_down => Control },
    "/api/switch" => { POST: groups::switch_group => Control },
    "/api/operation" => { GET: groups::operation => Read },
    "/api/operation/stream" => { GET: groups::stream_operation => Read },
    "/api/operation/cancel" => { POST: groups::cancel_operation => Control },
    "/api/benchmark" => {
        GET: jobs::get_benchmark => Read,
        POST: jobs::start_benchmark => Control,
    },
    "/api/benchmark/stream" => { GET: jobs::stream_benchmark => Read },
    "/api/benchmark/cancel" => { POST: jobs::cancel_benchmark => Control },
    "/api/benchmark/artifacts/{name}" => { GET: jobs::download_benchmark_artifact => Read },
    "/api/tools" => { GET: system::get_tools => Read },
    "/api/tools/orca-server/upgrade" => { POST: system::upgrade_orca_server => Admin },
    "/api/tools/hf/upgrade" => { POST: system::upgrade_hf => Admin },
    "/api/tools/astrolabe/upgrade" => { POST: system::upgrade_astrolabe => Admin },
    "/api/maintenance" => { GET: jobs::get_maintenance => Read },
    "/api/maintenance/update" => { POST: jobs::start_maintenance_update => Admin },
    "/api/maintenance/reboot" => { POST: jobs::confirm_maintenance_reboot => Admin },
    "/api/maintenance/shutdown" => { POST: jobs::request_maintenance_shutdown => Admin },
    "/api/maintenance/dismiss" => { POST: jobs::dismiss_maintenance_reboot => Admin },
    "/api/maintenance/clear" => { POST: jobs::clear_maintenance => Admin },
    "/api/maintenance/cancel" => { POST: jobs::cancel_maintenance => Admin },
    "/api/maintenance/stream" => { GET: jobs::stream_maintenance => Read },
    "/api/flare-update" => { GET: jobs::get_flare_update => Read },
    "/api/flare-update/config" => { POST: jobs::update_flare_update_config => Admin },
    "/api/flare-update/start" => { POST: jobs::start_flare_update => Admin },
    "/api/flare-update/verify" => { POST: jobs::verify_flare_update => Control },
    "/api/flare-update/cancel" => { POST: jobs::cancel_flare_update => Admin },
    "/api/flare-update/clear" => { POST: jobs::clear_flare_update => Admin },
    "/api/flare-update/stream" => { GET: jobs::stream_flare_update => Read },
    "/api/catalog/recipes" => { GET: cores::get_catalog_recipes => Read },
    "/api/catalog/cores" => { GET: cores::get_catalog_cores => Read },
    "/api/catalog/cores/inspect" => { GET: cores::inspect_catalog_core => Read },
    "/api/catalog/cores/describe" => { POST: cores::describe_catalog_core => Read },
    "/api/catalog/models/search" => { GET: cores::search_catalog_models => Read },
    "/api/catalog/ignition" => { GET: cores::get_ignition => Read },
    "/api/catalog/ignition/validate" => { POST: cores::validate_ignition => Read },
    "/api/catalog/ignition/help" => { GET: cores::get_ignition_help => Read },
    "/api/catalog/ignition/build" => { POST: cores::start_ignition_build => Admin },
    "/api/catalog/ignition/cancel" => { POST: cores::cancel_ignition_build => Admin },
    "/api/catalog/ignition/stream" => { GET: cores::stream_ignition => Read },
    "/api/catalog/inventory" => { GET: cores::get_catalog_inventory => Read },
    "/api/downloads" => {
        GET: cores::get_downloads => Read,
        POST: cores::start_download => Admin,
    },
    "/api/downloads/cancel" => { POST: cores::cancel_download => Admin },
    "/api/downloads/stream" => { GET: cores::stream_downloads => Read },
    "/api/models/delete" => { POST: cores::delete_model => Admin },
    "/api/comfy" => { GET: services::get_comfy => Read },
    "/api/comfy/start" => { POST: services::start_comfy => Control },
    "/api/comfy/stop" => { POST: services::stop_comfy => Control },
    "/api/comfy/logs" => { GET: services::comfy_logs => Read },
    "/api/services" => {
        GET: services::list_services => Read,
        POST: services::register_service => Admin,
    },
    "/api/services/{id}" => {
        GET: services::get_service => Read,
        DELETE: services::deregister_service => Admin,
    },
    "/api/services/{id}/start" => { POST: services::start_service => Control },
    "/api/services/{id}/stop" => { POST: services::stop_service => Control },
    "/api/services/{id}/logs" => { GET: services::service_logs => Read },
    "/api/full/start" => { POST: services::full_start => Control },
    "/api/full/stop" => { POST: services::full_stop => Control },
    "/api/full/restart" => { POST: services::full_restart => Control },
    "/api/metrics" => { GET: system::metrics => Read },
    "/api/metrics/prometheus" => { GET: system::cluster_prometheus => Read },
    "/api/metrics/stream" => { GET: system::stream => Read },
    "/api/self-metrics" => { GET: system::get_self_metrics => Read },
    "/api/quiet-hours" => {
        GET: schedule::get_quiet_hours => Read,
        POST: schedule::update_quiet_hours => Admin,
    },
    "/api/quiet-hours/snooze" => { POST: schedule::snooze_quiet_hours => Control },
    "/api/quiet-hours/run-now" => { POST: schedule::run_quiet_hours_now => Control },
    "/api/ups" => { GET: schedule::get_ups => Read },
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
    let presented = chaldea_prism::headers::extract_consistent_bearer_token(request.headers());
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
    } else if (method == Method::GET || matches!(route_label, "/api/health" | "/api/ready"))
        && status < 400
    {
        tracing::debug!(
            method = %method,
            route = route_label,
            status,
            latency_ms,
            key,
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

/// Parse a required JSON request body, returning `400 Bad Request` on malformed or empty input.
pub(super) fn required_body<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> Result<T, ApiError> {
    serde_json::from_slice(bytes).map_err(|error| {
        ApiError(
            StatusCode::BAD_REQUEST,
            format!("invalid request body: {error}"),
        )
    })
}

/// An absent body is the defaults; a present one must be the expected JSON object.
pub(super) fn body<T: Default + serde::de::DeserializeOwned>(bytes: &[u8]) -> Result<T, ApiError> {
    if bytes.iter().all(u8::is_ascii_whitespace) {
        return Ok(T::default());
    }
    required_body(bytes)
}

/// Parse a boolean query flag (`1`, `true`, `yes` — case-insensitive, trimmed).
pub(super) fn query_flag(raw: Option<&str>) -> bool {
    raw.is_some_and(|v| matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes"))
}

/// Shared SSE stream builder for broadcast-backed job managers: acquires an SSE slot, optionally
/// emits the current snapshot as an initial `state` event, and forwards subsequent broadcast
/// events while keeping the SSE slot alive until disconnect.
pub(super) fn sse_job_stream<S, E, I>(
    app: &App,
    key: &str,
    scope: KeyScope,
    initial: I,
    rx: tokio::sync::broadcast::Receiver<E>,
    to_json: fn(&E) -> (&'static str, Value),
) -> Result<Sse<impl Stream<Item = Result<Event, Infallible>> + use<S, E, I>>, ApiError>
where
    S: Serialize,
    I: IntoIterator<Item = S>,
    E: Clone + Send + 'static,
{
    let slot = app.acquire_sse_slot(key, scope == KeyScope::Admin)?;
    let initial: Vec<(&'static str, String)> = initial
        .into_iter()
        .map(|snap| ("state", json!(snap).to_string()))
        .collect();
    let later = BroadcastStream::new(rx)
        .filter_map(|res| async move { res.ok() })
        .map(move |ev| {
            let (name, val) = to_json(&ev);
            (name, val.to_string())
        });
    let events = futures_util::stream::iter(initial)
        .chain(later)
        .map(move |(name, data)| {
            let _hold = &slot;
            Ok(Event::default().event(name).data(data))
        });
    Ok(Sse::new(events).keep_alive(KeepAlive::default()))
}

pub fn router(app: Arc<App>) -> Router {
    let protected = build_protected_router()
        .route_layer(middleware::from_fn_with_state(app.clone(), authorize));
    build_public_router()
        .merge(protected)
        .route_layer(middleware::from_fn_with_state(app.clone(), observe_http))
        .fallback(not_found)
        .layer(DefaultBodyLimit::max(256 * 1024))
        .with_state(app)
}
