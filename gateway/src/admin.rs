//! Loopback-only admin HTTP API (`127.0.0.1:0` or optional `--admin-unix-socket`)
//! authenticated by constant-time `X-Chaldea-Admin-Token`.

use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;
use std::time::Instant;

use axum::Router;
use axum::extract::{Path as AxumPath, Query, Request, State};
use axum::http::{HeaderMap, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, patch, post};
use serde::{Deserialize, Serialize};
use serde_json::json;
use tokio::net::{TcpListener, UnixListener};

use crate::auth::verify_admin_token;
use crate::fs_sec::reject_symlink;
use crate::metrics::GatewayMetrics;
use crate::store::{
    AdminHandle, CreateKeyInput, LogHandle, LogsReadPool, RequestCursor, RequestLogFilter,
    StoreError, UpdateKeyInput, UsageBucket, UsageByModel, UsageFilter, UsageTotals, now_unix_ms,
};

const DEFAULT_USAGE_WINDOW_MS: i64 = 86_400_000;

/// Shared state for the loopback admin API router.
pub struct AdminApiState {
    pub admin_token: String,
    pub listen_addr: String,
    pub model_prefix: String,
    pub retention_days: u32,
    pub usage_retention_days: u32,
    pub started_at: Instant,
    pub admin: AdminHandle,
    pub logs: LogHandle,
    pub read_pool: LogsReadPool,
    pub metrics: Arc<GatewayMetrics>,
}

/// Build the loopback admin API Axum router.
pub fn build_admin_router(state: Arc<AdminApiState>) -> Router {
    Router::new()
        .route("/admin/status", get(handle_status))
        .route("/admin/keys", get(handle_list_keys).post(handle_create_key))
        .route(
            "/admin/keys/{id}",
            patch(handle_update_key).delete(handle_revoke_key),
        )
        .route("/admin/keys/{id}/rotate", post(handle_rotate_key))
        .route("/admin/requests", get(handle_list_requests))
        .route("/admin/usage", get(handle_usage))
        .layer(middleware::from_fn_with_state(
            Arc::clone(&state),
            require_admin_token,
        ))
        .with_state(state)
}

async fn require_admin_token(
    State(state): State<Arc<AdminApiState>>,
    headers: HeaderMap,
    req: Request,
    next: Next,
) -> Response {
    if !verify_admin_token(&headers, &state.admin_token) {
        return admin_error(StatusCode::UNAUTHORIZED, "unauthorized");
    }
    next.run(req).await
}

fn admin_error(status: StatusCode, message: impl Into<String>) -> Response {
    (status, axum::Json(json!({ "error": message.into() }))).into_response()
}

fn map_store_error(err: StoreError) -> Response {
    match err {
        StoreError::NotFound(msg) => admin_error(StatusCode::NOT_FOUND, msg),
        StoreError::Conflict(msg) => admin_error(StatusCode::CONFLICT, msg),
        StoreError::InvalidInput(msg) => admin_error(StatusCode::BAD_REQUEST, msg),
        other => {
            tracing::error!(error = %other, "gateway admin store error");
            admin_error(StatusCode::INTERNAL_SERVER_ERROR, "internal storage error")
        }
    }
}

#[derive(Serialize)]
struct StatusResponse {
    state: &'static str,
    listen_addr: String,
    model_prefix: String,
    active_streams: i64,
    active_keys: usize,
    total_keys: usize,
    log_dropped_total: u64,
    store_errors_total: u64,
    parse_fallbacks_total: u64,
    retention_days: u32,
    usage_retention_days: u32,
    uptime_secs: u64,
}

async fn handle_status(State(state): State<Arc<AdminApiState>>) -> Response {
    let keys = match state.admin.list_keys().await {
        Ok(k) => k,
        Err(err) => return map_store_error(err),
    };
    let total_keys = keys.len();
    let active_keys = keys
        .iter()
        .filter(|k| k.enabled && k.revoked_at_ms.is_none())
        .count();

    (
        StatusCode::OK,
        axum::Json(StatusResponse {
            state: "running",
            listen_addr: state.listen_addr.clone(),
            model_prefix: state.model_prefix.clone(),
            active_streams: state.metrics.active_streams(),
            active_keys,
            total_keys,
            log_dropped_total: state.logs.dropped_total(),
            store_errors_total: state.logs.store_errors_total(),
            parse_fallbacks_total: state.metrics.parse_fallbacks_total(),
            retention_days: state.retention_days,
            usage_retention_days: state.usage_retention_days,
            uptime_secs: state.started_at.elapsed().as_secs(),
        }),
    )
        .into_response()
}

async fn handle_list_keys(State(state): State<Arc<AdminApiState>>) -> Response {
    match state.admin.list_keys().await {
        Ok(keys) => (StatusCode::OK, axum::Json(json!({ "keys": keys }))).into_response(),
        Err(err) => map_store_error(err),
    }
}

#[derive(Deserialize)]
struct CreateKeyBody {
    name: String,
    notes: Option<String>,
}

async fn handle_create_key(
    State(state): State<Arc<AdminApiState>>,
    body: Result<axum::Json<CreateKeyBody>, axum::extract::rejection::JsonRejection>,
) -> Response {
    let axum::Json(payload) = match body {
        Ok(p) => p,
        Err(err) => return admin_error(StatusCode::BAD_REQUEST, err.body_text()),
    };
    match state
        .admin
        .create_key(CreateKeyInput {
            name: payload.name,
            notes: payload.notes,
        })
        .await
    {
        Ok(created) => (
            StatusCode::CREATED,
            axum::Json(json!({
                "key": created.key,
                "secret": created.secret,
            })),
        )
            .into_response(),
        Err(err) => map_store_error(err),
    }
}

#[derive(Deserialize)]
struct UpdateKeyBody {
    name: Option<String>,
    notes: Option<String>,
    enabled: Option<bool>,
}

async fn handle_update_key(
    State(state): State<Arc<AdminApiState>>,
    AxumPath(id): AxumPath<String>,
    body: Result<axum::Json<UpdateKeyBody>, axum::extract::rejection::JsonRejection>,
) -> Response {
    let axum::Json(payload) = match body {
        Ok(p) => p,
        Err(err) => return admin_error(StatusCode::BAD_REQUEST, err.body_text()),
    };
    match state
        .admin
        .update_key(
            id,
            UpdateKeyInput {
                name: payload.name,
                notes: payload.notes,
                enabled: payload.enabled,
            },
        )
        .await
    {
        Ok(key) => (StatusCode::OK, axum::Json(json!({ "key": key }))).into_response(),
        Err(err) => map_store_error(err),
    }
}

async fn handle_rotate_key(
    State(state): State<Arc<AdminApiState>>,
    AxumPath(id): AxumPath<String>,
) -> Response {
    match state.admin.rotate_key(id).await {
        Ok(rotated) => (
            StatusCode::OK,
            axum::Json(json!({
                "key": rotated.key,
                "secret": rotated.secret,
            })),
        )
            .into_response(),
        Err(err) => map_store_error(err),
    }
}

async fn handle_revoke_key(
    State(state): State<Arc<AdminApiState>>,
    AxumPath(id): AxumPath<String>,
) -> Response {
    match state.admin.revoke_key(id).await {
        Ok(key) => (StatusCode::OK, axum::Json(json!({ "key": key }))).into_response(),
        Err(err) => map_store_error(err),
    }
}

fn parse_cursor(raw: &str) -> Result<RequestCursor, &'static str> {
    let (ts_s, id_s) = raw
        .split_once(':')
        .ok_or("invalid cursor format; expected <started_at_ms>:<id>")?;
    if id_s.contains(':') {
        return Err("invalid cursor format; expected <started_at_ms>:<id>");
    }
    let started_at_ms = ts_s
        .parse::<i64>()
        .map_err(|_| "invalid cursor timestamp")?;
    let id = id_s.parse::<i64>().map_err(|_| "invalid cursor id")?;
    if started_at_ms < 0 || id < 0 {
        return Err("cursor values must be non-negative");
    }
    Ok(RequestCursor { started_at_ms, id })
}

fn parse_opt_num<T: std::str::FromStr>(
    params: &HashMap<String, String>,
    key: &str,
    label: &str,
) -> Result<Option<T>, String> {
    let Some(raw) = params.get(key) else {
        return Ok(None);
    };
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    trimmed
        .parse::<T>()
        .map(Some)
        .map_err(|_| format!("invalid {label} query parameter '{key}'"))
}

fn parse_opt_bool(params: &HashMap<String, String>, key: &str) -> Result<bool, String> {
    let Some(raw) = params.get(key) else {
        return Ok(false);
    };
    match raw.trim().to_ascii_lowercase().as_str() {
        "" | "false" | "0" => Ok(false),
        "true" | "1" => Ok(true),
        _ => Err(format!("invalid boolean query parameter '{key}'")),
    }
}

fn non_empty_param(params: &HashMap<String, String>, key: &str) -> Option<String> {
    params
        .get(key)
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
}

async fn handle_list_requests(
    State(state): State<Arc<AdminApiState>>,
    Query(params): Query<HashMap<String, String>>,
) -> Response {
    let limit = match parse_opt_num::<usize>(&params, "limit", "numeric") {
        Ok(Some(0)) => return admin_error(StatusCode::BAD_REQUEST, "limit must be >= 1"),
        Ok(Some(n)) => n.min(200),
        Ok(None) => 50,
        Err(msg) => return admin_error(StatusCode::BAD_REQUEST, msg),
    };
    let cursor = match non_empty_param(&params, "cursor") {
        Some(raw) => match parse_cursor(&raw) {
            Ok(c) => Some(c),
            Err(msg) => return admin_error(StatusCode::BAD_REQUEST, msg),
        },
        None => None,
    };
    let status = match parse_opt_num::<u16>(&params, "status", "status") {
        Ok(Some(code)) if !(100..=599).contains(&code) => {
            return admin_error(
                StatusCode::BAD_REQUEST,
                "status must be a valid HTTP status code (100-599)",
            );
        }
        Ok(v) => v,
        Err(msg) => return admin_error(StatusCode::BAD_REQUEST, msg),
    };
    let errors_only = match parse_opt_bool(&params, "errors_only") {
        Ok(v) => v,
        Err(msg) => return admin_error(StatusCode::BAD_REQUEST, msg),
    };
    let from_ms = match parse_opt_num::<i64>(&params, "from_ms", "integer") {
        Ok(v) => v,
        Err(msg) => return admin_error(StatusCode::BAD_REQUEST, msg),
    };
    let to_ms = match parse_opt_num::<i64>(&params, "to_ms", "integer") {
        Ok(v) => v,
        Err(msg) => return admin_error(StatusCode::BAD_REQUEST, msg),
    };

    let filter = RequestLogFilter {
        key_id: non_empty_param(&params, "key_id"),
        model: non_empty_param(&params, "model"),
        status,
        errors_only,
        protocol: non_empty_param(&params, "protocol"),
        endpoint: non_empty_param(&params, "endpoint"),
        from_ms,
        to_ms,
        cursor,
        limit,
    };

    match state.read_pool.query_requests(filter).await {
        Ok(page) => {
            let next_cursor = page
                .next_cursor
                .map(|c| format!("{}:{}", c.started_at_ms, c.id));
            (
                StatusCode::OK,
                axum::Json(json!({
                    "requests": page.items,
                    "next_cursor": next_cursor,
                })),
            )
                .into_response()
        }
        Err(err) => map_store_error(err),
    }
}

#[derive(Serialize)]
struct UsageByKeyEnriched {
    key_id: String,
    key_name: Option<String>,
    key_prefix: Option<String>,
    requests: i64,
    errors: i64,
    total_tokens: i64,
    cached_tokens: i64,
    bytes_out: i64,
    duration_sum_ms: i64,
}

#[derive(Serialize)]
struct UsageResponse {
    from_ms: i64,
    to_ms: i64,
    effective_from_ms: i64,
    effective_to_ms: i64,
    totals: UsageTotals,
    buckets: Vec<UsageBucket>,
    top_models: Vec<UsageByModel>,
    top_keys: Vec<UsageByKeyEnriched>,
}

async fn handle_usage(
    State(state): State<Arc<AdminApiState>>,
    Query(params): Query<HashMap<String, String>>,
) -> Response {
    let now = now_unix_ms();
    let to_ms = match parse_opt_num::<i64>(&params, "to_ms", "integer") {
        Ok(Some(v)) => v,
        Ok(None) => now,
        Err(msg) => return admin_error(StatusCode::BAD_REQUEST, msg),
    };
    let from_ms = match parse_opt_num::<i64>(&params, "from_ms", "integer") {
        Ok(Some(v)) => v,
        Ok(None) => to_ms.saturating_sub(DEFAULT_USAGE_WINDOW_MS),
        Err(msg) => return admin_error(StatusCode::BAD_REQUEST, msg),
    };
    if from_ms > to_ms {
        return admin_error(StatusCode::BAD_REQUEST, "from_ms must be <= to_ms");
    }

    let filter = UsageFilter {
        from_ms,
        to_ms,
        key_id: non_empty_param(&params, "key_id"),
        model: non_empty_param(&params, "model"),
        cluster_id: non_empty_param(&params, "cluster_id"),
    };

    let summary = match state.read_pool.query_usage(filter).await {
        Ok(s) => s,
        Err(err) => return map_store_error(err),
    };
    let keys = match state.admin.list_keys().await {
        Ok(k) => k,
        Err(err) => return map_store_error(err),
    };
    let key_lookup: HashMap<&str, (&str, &str)> = keys
        .iter()
        .map(|k| (k.id.as_str(), (k.name.as_str(), k.key_prefix.as_str())))
        .collect();

    let top_keys = summary
        .top_keys
        .into_iter()
        .map(|row| {
            let (key_name, key_prefix) = match key_lookup.get(row.key_id.as_str()) {
                Some(&(name, prefix)) => (Some(name.to_owned()), Some(prefix.to_owned())),
                None => (None, None),
            };
            UsageByKeyEnriched {
                key_id: row.key_id,
                key_name,
                key_prefix,
                requests: row.requests,
                errors: row.errors,
                total_tokens: row.total_tokens,
                cached_tokens: row.cached_tokens,
                bytes_out: row.bytes_out,
                duration_sum_ms: row.duration_sum_ms,
            }
        })
        .collect();

    (
        StatusCode::OK,
        axum::Json(UsageResponse {
            from_ms,
            to_ms,
            effective_from_ms: summary.effective_from_ms,
            effective_to_ms: summary.effective_to_ms,
            totals: summary.totals,
            buckets: summary.buckets,
            top_models: summary.top_models,
            top_keys,
        }),
    )
        .into_response()
}

/// Bind an ephemeral loopback TCP admin listener (`127.0.0.1:0`).
pub async fn bind_loopback_admin_tcp() -> std::io::Result<(TcpListener, String)> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    Ok((listener, format!("http://{addr}")))
}

/// RAII guard that serializes process-wide `umask` changes and restores the previous
/// mask unconditionally on drop (used on non-Linux Unix targets where `fchmod` before
/// `bind` does not govern the created socket inode mode).
#[cfg(not(target_os = "linux"))]
struct UmaskGuard {
    prev: libc::mode_t,
    _lock: std::sync::MutexGuard<'static, ()>,
}

#[cfg(not(target_os = "linux"))]
impl UmaskGuard {
    fn set(mask: libc::mode_t) -> Self {
        static UMASK_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
        let lock = UMASK_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let prev = unsafe { libc::umask(mask) };
        Self { prev, _lock: lock }
    }
}

#[cfg(not(target_os = "linux"))]
impl Drop for UmaskGuard {
    fn drop(&mut self) {
        unsafe {
            libc::umask(self.prev);
        }
    }
}

/// Bind a `std::os::unix::net::UnixListener` atomically with mode `0600`.
///
/// On Linux, `unix_bind_bsd()` initializes the created socket inode's permissions from
/// `SOCK_INODE(sock)->i_mode & ~current_umask()`, so calling `fchmod(sock_fd, 0o600)`
/// *before* `bind()` creates the socket atomically with mode `0600` without any
/// post-bind path `chmod` symlink TOCTOU and without mutating process-wide `umask(0o177)`
/// (which would race with concurrent `mkdir` calls on other threads).
#[cfg(target_os = "linux")]
fn bind_unix_listener_0600(path: &Path) -> std::io::Result<std::os::unix::net::UnixListener> {
    use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
    use std::os::unix::ffi::OsStrExt;

    let bytes = path.as_os_str().as_bytes();
    if bytes.is_empty() || bytes.contains(&0) {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "invalid unix socket path",
        ));
    }

    // SAFETY: `sockaddr_un` is a plain C struct; zero-initialization is valid.
    let mut addr: libc::sockaddr_un = unsafe { std::mem::zeroed() };
    if bytes.len() >= addr.sun_path.len() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!(
                "unix socket path exceeds {} bytes: {}",
                addr.sun_path.len() - 1,
                path.display()
            ),
        ));
    }
    addr.sun_family = libc::AF_UNIX as libc::sa_family_t;
    for (dst, &src) in addr.sun_path.iter_mut().zip(bytes.iter()) {
        *dst = src as libc::c_char;
    }
    let addr_len =
        (std::mem::offset_of!(libc::sockaddr_un, sun_path) + bytes.len() + 1) as libc::socklen_t;

    let raw_fd = unsafe {
        libc::socket(
            libc::AF_UNIX,
            libc::SOCK_STREAM | libc::SOCK_CLOEXEC | libc::SOCK_NONBLOCK,
            0,
        )
    };
    if raw_fd < 0 {
        return Err(std::io::Error::last_os_error());
    }
    // SAFETY: `raw_fd` was just returned by `socket()` and is exclusively owned here.
    let fd = unsafe { OwnedFd::from_raw_fd(raw_fd) };

    if unsafe { libc::fchmod(fd.as_raw_fd(), 0o600) } != 0 {
        return Err(std::io::Error::last_os_error());
    }
    if unsafe {
        libc::bind(
            fd.as_raw_fd(),
            (&raw const addr).cast::<libc::sockaddr>(),
            addr_len,
        )
    } != 0
    {
        return Err(std::io::Error::last_os_error());
    }
    if unsafe { libc::listen(fd.as_raw_fd(), 1024) } != 0 {
        let err = std::io::Error::last_os_error();
        let _ = std::fs::remove_file(path);
        return Err(err);
    }

    Ok(std::os::unix::net::UnixListener::from(fd))
}

#[cfg(not(target_os = "linux"))]
fn bind_unix_listener_0600(path: &Path) -> std::io::Result<std::os::unix::net::UnixListener> {
    let _umask = UmaskGuard::set(0o177);
    let listener = std::os::unix::net::UnixListener::bind(path)?;
    listener.set_nonblocking(true)?;
    Ok(listener)
}
pub fn bind_admin_unix_socket(path: &Path) -> std::io::Result<(UnixListener, String)> {
    use std::os::unix::fs::{FileTypeExt, MetadataExt, PermissionsExt};

    let parent = match path.parent() {
        Some(p) if !p.as_os_str().is_empty() => p,
        Some(_) => Path::new("."),
        None => {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!(
                    "admin unix socket path has no parent directory: {}",
                    path.display()
                ),
            ));
        }
    };
    let parent_meta = reject_symlink(parent)?.ok_or_else(|| {
        std::io::Error::new(
            std::io::ErrorKind::NotFound,
            format!(
                "admin unix socket parent directory does not exist: {}",
                parent.display()
            ),
        )
    })?;
    if !parent_meta.is_dir() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!(
                "admin unix socket parent is not a directory: {}",
                parent.display()
            ),
        ));
    }

    let euid = unsafe { libc::geteuid() };
    if parent_meta.uid() != euid {
        return Err(std::io::Error::new(
            std::io::ErrorKind::PermissionDenied,
            format!(
                "admin unix socket parent directory {} must be owned by current user (uid {euid}, found {})",
                parent.display(),
                parent_meta.uid()
            ),
        ));
    }
    if (parent_meta.mode() & 0o022) != 0 {
        return Err(std::io::Error::new(
            std::io::ErrorKind::PermissionDenied,
            format!(
                "admin unix socket parent directory {} must not be group- or world-writable (mode {:04o})",
                parent.display(),
                parent_meta.mode() & 0o7777
            ),
        ));
    }

    if let Some(meta) = reject_symlink(path)? {
        if !meta.file_type().is_socket() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::AlreadyExists,
                format!("refusing to replace non-socket path at {}", path.display()),
            ));
        }
        match std::os::unix::net::UnixStream::connect(path) {
            Ok(_) => {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::AddrInUse,
                    format!("admin unix socket is already active at {}", path.display()),
                ));
            }
            Err(err)
                if matches!(
                    err.kind(),
                    std::io::ErrorKind::ConnectionRefused | std::io::ErrorKind::NotFound
                ) =>
            {
                if let Err(rm_err) = std::fs::remove_file(path)
                    && rm_err.kind() != std::io::ErrorKind::NotFound
                {
                    return Err(rm_err);
                }
            }
            Err(err) => {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::AddrInUse,
                    format!(
                        "refusing to replace existing unix socket at {} (probe failed: {err})",
                        path.display()
                    ),
                ));
            }
        }
    }

    // Bind under umask(0o177) so the socket inode is created atomically with mode 0600
    // (0777 & !0177) without relying on a post-bind path chmod symlink race.
    let std_listener = bind_unix_listener_0600(path)?;
    std_listener.set_nonblocking(true)?;
    let listener = UnixListener::from_std(std_listener)?;
    let bound_meta = std::fs::symlink_metadata(path)?;
    if !bound_meta.file_type().is_socket() || (bound_meta.permissions().mode() & 0o777) != 0o600 {
        drop(listener);
        let _ = std::fs::remove_file(path);
        return Err(std::io::Error::new(
            std::io::ErrorKind::PermissionDenied,
            format!(
                "admin unix socket at {} did not bind with strict 0600 permissions",
                path.display()
            ),
        ));
    }
    Ok((listener, format!("unix://{}", path.display())))
}

#[cfg(test)]
mod tests {
    use super::*;
    use http_body_util::BodyExt;
    use std::fs;
    use std::os::unix::fs::{PermissionsExt, symlink};
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};

    struct TempDir(PathBuf);
    impl TempDir {
        fn new(prefix: &str) -> Self {
            static COUNTER: AtomicU64 = AtomicU64::new(0);
            let n = COUNTER.fetch_add(1, Ordering::Relaxed);
            let path = std::env::temp_dir().join(format!(
                "chaldea-gw-admin-{prefix}-{}-{n}",
                std::process::id()
            ));
            let _ = fs::remove_dir_all(&path);
            fs::create_dir_all(&path).expect("create temp dir");
            fs::set_permissions(&path, fs::Permissions::from_mode(0o700))
                .expect("set temp dir 0700");
            Self(path)
        }
    }
    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[tokio::test]
    async fn bind_admin_unix_socket_enforces_0600_recovers_stale_and_protects_active_listener() {
        let dir = TempDir::new("unix-sock");
        let sock = dir.0.join("admin.sock");

        // 1. Initial bind sets mode 0600.
        let (listener, url) = bind_admin_unix_socket(&sock).expect("initial bind");
        assert_eq!(url, format!("unix://{}", sock.display()));
        let mode = fs::symlink_metadata(&sock).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600);

        // 2. Second bind while listener is active fails with AddrInUse and preserves active socket.
        let err = bind_admin_unix_socket(&sock).expect_err("must refuse active socket");
        assert_eq!(err.kind(), std::io::ErrorKind::AddrInUse);
        assert!(
            std::os::unix::net::UnixStream::connect(&sock).is_ok(),
            "active socket must remain connectable after refused bind"
        );

        // 3. Dropping the active listener leaves a stale socket; rebinding recovers it cleanly.
        drop(listener);
        let (rebound, _) = bind_admin_unix_socket(&sock).expect("stale socket recovery");
        let mode2 = fs::symlink_metadata(&sock).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode2, 0o600);
        drop(rebound);
    }

    #[tokio::test]
    async fn bind_admin_unix_socket_rejects_symlinks_and_non_sockets() {
        let dir = TempDir::new("unix-reject");

        // Reject regular file at target.
        let regular = dir.0.join("not-a-socket");
        fs::write(&regular, b"hello").unwrap();
        let err = bind_admin_unix_socket(&regular).expect_err("must reject regular file");
        assert_eq!(err.kind(), std::io::ErrorKind::AlreadyExists);
        assert!(regular.exists());

        // Reject symlink at target.
        let sym = dir.0.join("sym.sock");
        symlink(&regular, &sym).unwrap();
        let err = bind_admin_unix_socket(&sym).expect_err("must reject symlink target");
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidInput);

        // Reject symlink parent directory.
        let real_sub = dir.0.join("real_sub");
        fs::create_dir(&real_sub).unwrap();
        let sym_dir = dir.0.join("sym_sub");
        symlink(&real_sub, &sym_dir).unwrap();
        let err = bind_admin_unix_socket(&sym_dir.join("admin.sock"))
            .expect_err("must reject symlink parent");
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidInput);

        // Reject nonexistent parent directory.
        let err = bind_admin_unix_socket(&dir.0.join("missing/admin.sock"))
            .expect_err("must reject missing parent");
        assert_eq!(err.kind(), std::io::ErrorKind::NotFound);

        // Reject group- and world-writable parent directories (0770, 0775, 0777).
        for (name, mode) in [
            ("group_writable_770", 0o770),
            ("group_writable_775", 0o775),
            ("world_writable", 0o777),
        ] {
            let bad_dir = dir.0.join(name);
            fs::create_dir(&bad_dir).unwrap();
            fs::set_permissions(&bad_dir, fs::Permissions::from_mode(mode)).unwrap();
            let err = bind_admin_unix_socket(&bad_dir.join("admin.sock"))
                .expect_err(&format!("must reject parent with mode {:04o}", mode));
            assert_eq!(err.kind(), std::io::ErrorKind::PermissionDenied);
            assert!(!bad_dir.join("admin.sock").exists());
        }
    }

    #[tokio::test]
    async fn map_store_error_uses_conflict_and_redacts_internal_errors() {
        let conflict = map_store_error(StoreError::Conflict(
            "cannot rotate a revoked virtual key".to_owned(),
        ));
        assert_eq!(conflict.status(), StatusCode::CONFLICT);

        // InvalidInput mentioning "revoked" must map to 400, not 409.
        let bad_req = map_store_error(StoreError::InvalidInput(
            "key name 'revoked' is invalid".to_owned(),
        ));
        assert_eq!(bad_req.status(), StatusCode::BAD_REQUEST);

        // Internal IO/SQLite errors must return generic 500 without leaking raw paths.
        let internal = map_store_error(StoreError::Io(std::io::Error::new(
            std::io::ErrorKind::PermissionDenied,
            "/var/lib/chaldea-gateway/secret-path/gateway.db",
        )));
        assert_eq!(internal.status(), StatusCode::INTERNAL_SERVER_ERROR);
        let body = internal.into_body().collect().await.unwrap().to_bytes();
        let text = String::from_utf8(body.to_vec()).unwrap();
        assert_eq!(text, r#"{"error":"internal storage error"}"#);
        assert!(!text.contains("secret-path"));
    }
}
