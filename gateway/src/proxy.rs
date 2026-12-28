//! `:3001` dual HTTP/1.1 + HTTP/2 (`h2c`) inference proxy router, request/response
//! sanitization, model-ID prefixing integration, and graceful connection draining.

use std::pin::pin;
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::Router;
use axum::body::{Body, Bytes};
use axum::extract::{DefaultBodyLimit, Request, State};
use axum::http::{HeaderMap, HeaderValue, Method, StatusCode, Uri, Version, header};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{any, get, post};
use bytes::BytesMut;
use chaldea_prism::grpc::{
    ContinuationRpc, GRPC_STATUS_DEADLINE_EXCEEDED, GRPC_STATUS_INTERNAL,
    GRPC_STATUS_INVALID_ARGUMENT, GRPC_STATUS_RESOURCE_EXHAUSTED, GRPC_STATUS_UNAVAILABLE,
    GRPC_STATUS_UNIMPLEMENTED, is_grpc_content_type,
};
use chaldea_prism::headers::{
    HEADER_CHALDEA_GROUP, HEADER_CHALDEA_MODEL, HEADER_CHALDEA_REQUEST_ID,
    is_browser_origin_header, is_hop_by_hop_header, is_request_framing_header,
    strip_hop_by_hop_headers,
};
use chaldea_prism::multipart::{
    MultipartPrefixRewrite, extract_multipart_boundary, is_multipart_form_data,
    rewrite_multipart_model_prefix, strip_model_prefix,
};
use http_body::{Body as HttpBody, Frame};
use http_body_util::BodyExt;
use hyper_util::rt::{TokioExecutor, TokioIo, TokioTimer};
use hyper_util::server::conn::auto::Builder as AutoServerBuilder;
use hyper_util::server::graceful::GracefulShutdown;
use hyper_util::service::TowerToHyperService;
use ring::rand::{SecureRandom, SystemRandom};
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::task::JoinSet;

use crate::auth::{
    ErrorFormat, error_response, extract_virtual_key_token, grpc_error_response,
    verify_bearer_token,
};
use crate::config::GatewayConfig;
use crate::metrics::GatewayMetrics;
use crate::prefix::{
    CatalogRewriteKind, JsonRequestRewrite, echo_prefix_in_json_response, percent_decode_utf8,
    rewrite_catalog_json, rewrite_json_request, rewrite_model_path_id, rewrite_query_model_param,
};
use crate::store::{KeyVerifier, LogHandle, now_unix_ms};
use crate::tap::{
    ActiveStreamGuard, BufferedOrSpilled, GrpcRequestTapBody, GrpcStreamShared, GrpcTapBody,
    MAX_CATALOG_JSON_BUFFER_BYTES, MAX_GRPC_FRAME_BYTES, MAX_JSON_BUFFER_BYTES, PassthroughTapBody,
    RequestLogFinalizer, SseProtocol, SseTransformBody, extract_grpc_status,
    extract_json_usage_and_model, extract_json_usage_and_model_bytes, read_bounded_or_spill,
};
use crate::upstream::{UPSTREAM_HTTP1_HEADER_TIMEOUT, UpstreamClients};

const HTTP1_HEADER_READ_TIMEOUT: Duration = Duration::from_secs(30);
const REQUEST_BODY_FRAME_TIMEOUT: Duration = Duration::from_secs(60);
const REQUEST_BODY_TOTAL_TIMEOUT: Duration = Duration::from_secs(300);
const HTTP2_MAX_CONCURRENT_STREAMS: u32 = 256;
const HTTP2_MAX_HEADER_LIST_SIZE: u32 = 64 * 1024;
const HTTP2_KEEPALIVE_INTERVAL: Duration = Duration::from_secs(30);
/// Offload multipart/JSON body scans at or above 64 KiB to Tokio's blocking pool so
/// multi-megabyte uploads never stall async worker threads.
const BODY_REWRITE_OFFLOAD_THRESHOLD: usize = 64 * 1024;
/// Granularity of global request-body memory-budget semaphore permits (64 KiB per permit).
pub const BODY_BUDGET_PERMIT_BYTES: usize = 64 * 1024;
/// Maximum time a request waits for global body-buffer or blocking-rewrite permits before failing closed.
const BODY_BUDGET_ACQUIRE_TIMEOUT: Duration = Duration::from_secs(5);
/// Maximum concurrent `spawn_blocking` body-rewrite tasks so SQLite read-pool work is never starved.
const MAX_CONCURRENT_BODY_REWRITES: usize = 16;

/// Error returned when the OS CSPRNG fails while minting a request correlation ID.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RequestIdError;

impl std::fmt::Display for RequestIdError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("failed to generate random request identifier")
    }
}

impl std::error::Error for RequestIdError {}

trait RandomFill: Send + Sync {
    fn fill_bytes(&self, dest: &mut [u8]) -> Result<(), RequestIdError>;
}

impl RandomFill for SystemRandom {
    fn fill_bytes(&self, dest: &mut [u8]) -> Result<(), RequestIdError> {
        self.fill(dest).map_err(|_| RequestIdError)
    }
}

/// Shared immutable state for the `:3001` inference proxy router.
pub struct ProxyState {
    pub config: Arc<GatewayConfig>,
    pub verifier: KeyVerifier,
    pub logs: LogHandle,
    pub upstream: Arc<UpstreamClients>,
    pub metrics: Arc<GatewayMetrics>,
    pub started_at: Instant,
    body_budget: Arc<Semaphore>,
    body_budget_total_permits: u32,
    body_budget_timeout: Duration,
    rewrite_permits: Arc<Semaphore>,
    rng: Arc<dyn RandomFill>,
}

impl ProxyState {
    pub fn new(
        config: Arc<GatewayConfig>,
        verifier: KeyVerifier,
        logs: LogHandle,
        upstream: Arc<UpstreamClients>,
        metrics: Arc<GatewayMetrics>,
        started_at: Instant,
    ) -> Self {
        let total_permits_usize = config
            .max_buffered_body_bytes
            .div_ceil(BODY_BUDGET_PERMIT_BYTES)
            .clamp(1, Semaphore::MAX_PERMITS);
        let total_permits_u32 = u32::try_from(total_permits_usize).unwrap_or(u32::MAX);
        Self {
            config,
            verifier,
            logs,
            upstream,
            metrics,
            started_at,
            body_budget: Arc::new(Semaphore::new(total_permits_usize)),
            body_budget_total_permits: total_permits_u32,
            body_budget_timeout: BODY_BUDGET_ACQUIRE_TIMEOUT,
            rewrite_permits: Arc::new(Semaphore::new(MAX_CONCURRENT_BODY_REWRITES)),
            rng: Arc::new(SystemRandom::new()),
        }
    }

    /// Override the bounded wait timeout for acquiring body-budget permits (useful for fast tests).
    pub fn with_body_budget_timeout(mut self, timeout: Duration) -> Self {
        self.body_budget_timeout = timeout;
        self
    }

    pub fn mint_request_id(&self) -> Result<String, RequestIdError> {
        let mut raw = [0u8; 8];
        self.rng.fill_bytes(&mut raw)?;
        let mut hex = String::with_capacity(16);
        const HEX: &[u8; 16] = b"0123456789abcdef";
        for b in raw {
            hex.push(HEX[(b >> 4) as usize] as char);
            hex.push(HEX[(b & 0x0f) as usize] as char);
        }
        Ok(format!("req_{}_{}", now_unix_ms(), hex))
    }
}

/// Build the strict `:3001` inference listener Axum router.
///
/// Serves ONLY `/health`, `/metrics` (when configured), `/v1/*`, `/models*`,
/// `/model/info`, `/tokenize`, `/v1/tokenize`, `/rerank`, and
/// `/flare.continuations.v1.ContinuationService/*`.
/// Every `/api/*` or unknown path returns `404` and is never written to SQLite.
pub fn build_proxy_router(state: Arc<ProxyState>) -> Router {
    Router::new()
        .route("/health", get(handle_health))
        .route("/metrics", get(handle_metrics))
        .route("/v1/models", get(handle_http_proxy))
        .route("/v1/models/", get(handle_http_proxy))
        .route("/v1/models/{*id}", get(handle_http_proxy))
        .route("/models", get(handle_http_proxy))
        .route("/models/", get(handle_http_proxy))
        .route("/models/{*id}", get(handle_http_proxy))
        .route("/v1/model/info", get(handle_http_proxy))
        .route("/model/info", get(handle_http_proxy))
        .route("/tokenize", post(handle_http_proxy))
        .route("/v1/tokenize", post(handle_http_proxy))
        .route("/rerank", post(handle_http_proxy))
        .route("/v1/{*path}", any(handle_http_proxy))
        .route(
            "/flare.continuations.v1.ContinuationService/{method}",
            post(handle_grpc_proxy),
        )
        .fallback(handle_not_found)
        .layer(middleware::from_fn_with_state(
            Arc::clone(&state),
            attach_request_id_if_missing,
        ))
        .layer(DefaultBodyLimit::disable())
        .with_state(state)
}

async fn attach_request_id_if_missing(
    State(state): State<Arc<ProxyState>>,
    req: Request,
    next: Next,
) -> Response {
    let mut resp = next.run(req).await;
    if !resp.headers().contains_key(HEADER_CHALDEA_REQUEST_ID)
        && let Ok(req_id) = state.mint_request_id()
        && let Ok(hv) = HeaderValue::from_str(&req_id)
    {
        resp.headers_mut().insert(HEADER_CHALDEA_REQUEST_ID, hv);
    }
    resp
}

async fn handle_health(State(state): State<Arc<ProxyState>>) -> Response {
    let body = json!({
        "status": "ok",
        "service": "chaldea-gateway",
        "uptime_secs": state.started_at.elapsed().as_secs(),
        "active_streams": state.metrics.active_streams(),
    })
    .to_string();
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/json")],
        body,
    )
        .into_response()
}

async fn handle_metrics(State(state): State<Arc<ProxyState>>, headers: HeaderMap) -> Response {
    let Some(expected) = state.config.metrics_token.as_deref() else {
        state
            .metrics
            .record_request("/metrics", "other", "4xx", "not_found");
        return error_response(
            ErrorFormat::OpenAi,
            StatusCode::NOT_FOUND,
            "not_found_error",
            "not_found",
            "Endpoint not found",
            None,
        );
    };

    if !verify_bearer_token(&headers, expected) {
        state
            .metrics
            .record_request("/metrics", "other", "4xx", "auth_rejected");
        return error_response(
            ErrorFormat::OpenAi,
            StatusCode::UNAUTHORIZED,
            "authentication_error",
            "invalid_metrics_token",
            "Invalid or missing metrics bearer token",
            None,
        );
    }

    let rendered = state
        .metrics
        .render_prometheus(state.logs.dropped_total(), state.logs.store_errors_total());
    (
        StatusCode::OK,
        [(
            header::CONTENT_TYPE,
            "text/plain; version=0.0.4; charset=utf-8",
        )],
        rendered,
    )
        .into_response()
}

async fn handle_not_found(
    State(state): State<Arc<ProxyState>>,
    uri: Uri,
    headers: HeaderMap,
) -> Response {
    let request_id = state.mint_request_id().ok();
    let path = uri.path();
    let is_api_path = path == "/api" || path.starts_with("/api/");
    if !is_api_path && is_grpc_content_type(&headers) {
        state
            .metrics
            .record_request("/not_found", "continuations", "grpc_err", "not_found");
        return grpc_error_response(
            GRPC_STATUS_UNIMPLEMENTED,
            "unknown gRPC service",
            request_id.as_deref(),
        );
    }
    state
        .metrics
        .record_request("/not_found", "other", "4xx", "not_found");
    error_response(
        ErrorFormat::OpenAi,
        StatusCode::NOT_FOUND,
        "not_found_error",
        "not_found",
        "Endpoint not found",
        request_id.as_deref(),
    )
}

#[derive(Debug, Clone, Copy)]
struct HttpRouteMeta {
    endpoint: &'static str,
    protocol: &'static str,
    media_kind: Option<&'static str>,
    catalog_kind: Option<CatalogRewriteKind>,
    sse_protocol: SseProtocol,
    inject_chat_stream_usage: bool,
    inspect_json_response: bool,
    strip_accept_encoding: bool,
    /// When `Some`, overrides the upstream path (e.g. `/v1/tokenize` -> `/tokenize`).
    upstream_path_override: Option<&'static str>,
    /// Model ID path rewrite metadata when path is `/v1/models/{*id}` or `/models/{*id}`.
    model_path_prefix_base: Option<&'static str>,
}

impl HttpRouteMeta {
    const fn json(endpoint: &'static str, protocol: &'static str) -> Self {
        Self {
            endpoint,
            protocol,
            media_kind: None,
            catalog_kind: None,
            sse_protocol: SseProtocol::Generic,
            inject_chat_stream_usage: false,
            inspect_json_response: true,
            strip_accept_encoding: true,
            upstream_path_override: None,
            model_path_prefix_base: None,
        }
    }

    const fn media(mut self, kind: &'static str) -> Self {
        self.media_kind = Some(kind);
        self
    }

    const fn catalog(mut self, kind: CatalogRewriteKind) -> Self {
        self.catalog_kind = Some(kind);
        self
    }

    const fn sse(mut self, proto: SseProtocol) -> Self {
        self.sse_protocol = proto;
        self
    }

    const fn inject_chat_usage(mut self) -> Self {
        self.inject_chat_stream_usage = true;
        self
    }

    const fn binary_passthrough(mut self) -> Self {
        self.inspect_json_response = false;
        self.strip_accept_encoding = false;
        self
    }

    const fn upstream_path(mut self, path: &'static str) -> Self {
        self.upstream_path_override = Some(path);
        self
    }

    const fn model_path_base(mut self, base: &'static str) -> Self {
        self.model_path_prefix_base = Some(base);
        self
    }
}

fn classify_http_route(path: &str) -> HttpRouteMeta {
    match path {
        "/v1/models" | "/v1/models/" => HttpRouteMeta::json("/v1/models", "openai")
            .catalog(CatalogRewriteKind::ModelsList)
            .upstream_path("/v1/models"),
        "/models" | "/models/" => HttpRouteMeta::json("/models", "openai")
            .catalog(CatalogRewriteKind::ModelsList)
            .upstream_path("/models"),
        "/v1/model/info" => {
            HttpRouteMeta::json("/v1/model/info", "openai").catalog(CatalogRewriteKind::ModelInfo)
        }
        "/model/info" => {
            HttpRouteMeta::json("/model/info", "openai").catalog(CatalogRewriteKind::ModelInfo)
        }
        "/tokenize" | "/v1/tokenize" => {
            HttpRouteMeta::json("/tokenize", "tokenize").upstream_path("/tokenize")
        }
        "/v1/chat/completions" => HttpRouteMeta::json("/v1/chat/completions", "openai")
            .sse(SseProtocol::OpenAiChat)
            .inject_chat_usage(),
        "/v1/completions" => {
            HttpRouteMeta::json("/v1/completions", "openai").sse(SseProtocol::OpenAiCompletions)
        }
        "/v1/embeddings" => HttpRouteMeta::json("/v1/embeddings", "openai"),
        "/v1/rerank" => HttpRouteMeta::json("/v1/rerank", "openai"),
        "/rerank" => HttpRouteMeta::json("/rerank", "openai"),
        "/v1/responses" => {
            HttpRouteMeta::json("/v1/responses", "responses").sse(SseProtocol::OpenAiResponses)
        }
        "/v1/messages" => {
            HttpRouteMeta::json("/v1/messages", "anthropic").sse(SseProtocol::AnthropicMessages)
        }
        "/v1/messages/count_tokens" => {
            HttpRouteMeta::json("/v1/messages/count_tokens", "anthropic")
        }
        "/v1/images/generations" => {
            HttpRouteMeta::json("/v1/images/generations", "media").media("image")
        }
        "/v1/images/edits" => HttpRouteMeta::json("/v1/images/edits", "media").media("image"),
        "/v1/images/variations" => {
            HttpRouteMeta::json("/v1/images/variations", "media").media("image")
        }
        "/v1/videos" | "/v1/videos/" => HttpRouteMeta::json("/v1/videos", "media")
            .media("video")
            .upstream_path("/v1/videos"),
        "/v1/audio/speech" => HttpRouteMeta::json("/v1/audio/speech", "media")
            .media("audio_speech")
            .binary_passthrough(),
        "/v1/audio/transcriptions" => {
            HttpRouteMeta::json("/v1/audio/transcriptions", "media").media("audio_speech")
        }
        "/v1/audio/translations" => {
            HttpRouteMeta::json("/v1/audio/translations", "media").media("audio_speech")
        }
        "/v1/audio/voices" | "/v1/audio/voices/" => {
            HttpRouteMeta::json("/v1/audio/voices", "media")
                .media("audio_voice")
                .upstream_path("/v1/audio/voices")
        }
        _ if path.starts_with("/v1/models/") => HttpRouteMeta::json("/v1/models/{id}", "openai")
            .catalog(CatalogRewriteKind::ModelRetrieve)
            .model_path_base("/v1/models/"),
        _ if path.starts_with("/models/") => HttpRouteMeta::json("/models/{id}", "openai")
            .catalog(CatalogRewriteKind::ModelRetrieve)
            .model_path_base("/models/"),
        _ if path.starts_with("/v1/videos/") => {
            let rest = &path["/v1/videos/".len()..];
            if rest.ends_with("/content") && rest.len() > "/content".len() {
                HttpRouteMeta::json("/v1/videos/{id}/content", "media")
                    .media("video")
                    .binary_passthrough()
            } else {
                HttpRouteMeta::json("/v1/videos/{id}", "media").media("video")
            }
        }
        _ if path.starts_with("/v1/responses/") => {
            HttpRouteMeta::json("/v1/responses/{id}", "responses").sse(SseProtocol::OpenAiResponses)
        }
        _ if path.starts_with("/v1/audio/voices/") => {
            HttpRouteMeta::json("/v1/audio/voices/{id}", "media").media("audio_voice")
        }
        _ if path.starts_with("/v1/messages/") => {
            HttpRouteMeta::json("/v1/*", "anthropic").sse(SseProtocol::AnthropicMessages)
        }
        _ => HttpRouteMeta::json("/v1/*", "openai"),
    }
}

#[derive(Debug, PartialEq, Eq)]
enum ReadBodyError {
    TooLarge,
    Timeout,
    BudgetExhausted,
    ReadFailed(String),
}

struct BufferedBody {
    bytes: Bytes,
    permit: Option<OwnedSemaphorePermit>,
}

impl BufferedBody {
    fn into_http_body(self) -> Body {
        if self.permit.is_some() {
            Body::new(PermittedBytesBody {
                data: if self.bytes.is_empty() {
                    None
                } else {
                    Some(self.bytes)
                },
                _permit: self.permit,
            })
        } else {
            Body::from(self.bytes)
        }
    }
}

/// Request body wrapper holding global memory-budget permits until Hyper finishes
/// transmitting the buffered payload to upstream and drops the body.
struct PermittedBytesBody {
    data: Option<Bytes>,
    _permit: Option<OwnedSemaphorePermit>,
}

impl HttpBody for PermittedBytesBody {
    type Data = Bytes;
    type Error = std::convert::Infallible;

    fn poll_frame(
        mut self: std::pin::Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        match self.data.take() {
            Some(bytes) => std::task::Poll::Ready(Some(Ok(Frame::data(bytes)))),
            None => std::task::Poll::Ready(None),
        }
    }

    fn is_end_stream(&self) -> bool {
        self.data.is_none()
    }

    fn size_hint(&self) -> http_body::SizeHint {
        let len = self.data.as_ref().map_or(0, Bytes::len) as u64;
        http_body::SizeHint::with_exact(len)
    }
}

/// Response body wrapper for buffered JSON payloads that also carry trailing HTTP trailers.
struct BufferedWithTrailersBody {
    data: Option<Bytes>,
    trailers: Option<HeaderMap>,
}

impl HttpBody for BufferedWithTrailersBody {
    type Data = Bytes;
    type Error = std::convert::Infallible;

    fn poll_frame(
        mut self: std::pin::Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        if let Some(bytes) = self.data.take() {
            return std::task::Poll::Ready(Some(Ok(Frame::data(bytes))));
        }
        if let Some(trailers) = self.trailers.take() {
            return std::task::Poll::Ready(Some(Ok(Frame::trailers(trailers))));
        }
        std::task::Poll::Ready(None)
    }

    fn is_end_stream(&self) -> bool {
        self.data.is_none() && self.trailers.is_none()
    }
}

fn permits_for_bytes(bytes: usize) -> u32 {
    if bytes == 0 {
        0
    } else {
        u32::try_from(bytes.div_ceil(BODY_BUDGET_PERMIT_BYTES)).unwrap_or(u32::MAX)
    }
}

async fn ensure_budget_permits(
    needed_total: u32,
    held_permits: &mut u32,
    permit_slot: &mut Option<OwnedSemaphorePermit>,
    budget: &Arc<Semaphore>,
    total_budget_permits: u32,
    wait_timeout: Duration,
) -> Result<(), ReadBodyError> {
    if needed_total <= *held_permits {
        return Ok(());
    }
    if needed_total > total_budget_permits {
        return Err(ReadBodyError::BudgetExhausted);
    }
    let delta = needed_total - *held_permits;
    let acquired = tokio::time::timeout(wait_timeout, Arc::clone(budget).acquire_many_owned(delta))
        .await
        .map_err(|_| ReadBodyError::BudgetExhausted)?
        .map_err(|_| ReadBodyError::BudgetExhausted)?;
    match permit_slot.as_mut() {
        Some(existing) => existing.merge(acquired),
        None => *permit_slot = Some(acquired),
    }
    *held_permits = needed_total;
    Ok(())
}

async fn read_body_limited(
    body: Body,
    max_bytes: usize,
    declared_len: Option<usize>,
    budget: &Arc<Semaphore>,
    total_budget_permits: u32,
    budget_timeout: Duration,
) -> Result<BufferedBody, ReadBodyError> {
    read_body_limited_with_timeouts(
        body,
        max_bytes,
        declared_len,
        budget,
        total_budget_permits,
        budget_timeout,
        REQUEST_BODY_FRAME_TIMEOUT,
        REQUEST_BODY_TOTAL_TIMEOUT,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn read_body_limited_with_timeouts(
    mut body: Body,
    max_bytes: usize,
    declared_len: Option<usize>,
    budget: &Arc<Semaphore>,
    total_budget_permits: u32,
    budget_timeout: Duration,
    frame_timeout: Duration,
    total_timeout: Duration,
) -> Result<BufferedBody, ReadBodyError> {
    let deadline = tokio::time::Instant::now() + total_timeout;
    let mut held_permits: u32 = 0;
    let mut permit_slot: Option<OwnedSemaphorePermit> = None;

    if let Some(decl) = declared_len
        && decl > 0
        && decl <= max_bytes
    {
        let upfront = permits_for_bytes(decl);
        ensure_budget_permits(
            upfront,
            &mut held_permits,
            &mut permit_slot,
            budget,
            total_budget_permits,
            budget_timeout.min(total_timeout),
        )
        .await?;
    }

    let mut first: Option<Bytes> = None;
    let mut merged: Option<BytesMut> = None;

    loop {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            return Err(ReadBodyError::Timeout);
        }
        let step_timeout = frame_timeout.min(remaining);
        let frame_opt = tokio::time::timeout(step_timeout, body.frame())
            .await
            .map_err(|_| ReadBodyError::Timeout)?;

        let Some(frame_res) = frame_opt else {
            break;
        };
        let frame = frame_res.map_err(|e| ReadBodyError::ReadFailed(e.to_string()))?;
        if let Ok(data) = frame.into_data() {
            if data.is_empty() {
                continue;
            }
            let new_total = if let Some(buf) = merged.as_ref() {
                buf.len().saturating_add(data.len())
            } else if let Some(prev) = first.as_ref() {
                prev.len().saturating_add(data.len())
            } else {
                data.len()
            };
            if new_total > max_bytes {
                return Err(ReadBodyError::TooLarge);
            }

            let needed = permits_for_bytes(new_total);
            if needed > held_permits {
                let remaining_after =
                    deadline.saturating_duration_since(tokio::time::Instant::now());
                ensure_budget_permits(
                    needed,
                    &mut held_permits,
                    &mut permit_slot,
                    budget,
                    total_budget_permits,
                    budget_timeout.min(remaining_after),
                )
                .await?;
            }

            if let Some(buf) = merged.as_mut() {
                buf.extend_from_slice(&data);
            } else if let Some(prev) = first.take() {
                let mut buf = BytesMut::with_capacity(new_total);
                buf.extend_from_slice(&prev);
                buf.extend_from_slice(&data);
                merged = Some(buf);
            } else {
                first = Some(data);
            }
        }
    }

    let bytes = if let Some(buf) = merged {
        buf.freeze()
    } else {
        first.unwrap_or_default()
    };
    Ok(BufferedBody {
        bytes,
        permit: permit_slot,
    })
}

fn is_identity_content_encoding(headers: &HeaderMap) -> bool {
    for val in headers.get_all(header::CONTENT_ENCODING) {
        let Ok(raw) = val.to_str() else {
            return false;
        };
        for coding in raw.split(',') {
            let trimmed = coding.trim();
            if !trimmed.is_empty() && !trimmed.eq_ignore_ascii_case("identity") {
                return false;
            }
        }
    }
    true
}

fn is_event_stream(headers: &HeaderMap) -> bool {
    let mut saw_any = false;
    for val in headers.get_all(header::CONTENT_TYPE) {
        saw_any = true;
        let matches = val
            .to_str()
            .ok()
            .and_then(|ct| ct.split(';').next())
            .is_some_and(|mime| mime.trim().eq_ignore_ascii_case("text/event-stream"));
        if !matches {
            return false;
        }
    }
    saw_any
}

fn is_json_content_type(headers: &HeaderMap) -> bool {
    let mut saw_any = false;
    for val in headers.get_all(header::CONTENT_TYPE) {
        saw_any = true;
        let matches = val
            .to_str()
            .ok()
            .and_then(|ct| ct.split(';').next())
            .is_some_and(|mime| {
                let m = mime.trim();
                m.eq_ignore_ascii_case("application/json")
                    || m.to_ascii_lowercase().ends_with("+json")
            });
        if !matches {
            return false;
        }
    }
    saw_any
}

fn is_forwarding_header(name: &str) -> bool {
    name.eq_ignore_ascii_case("x-forwarded-for")
        || name.eq_ignore_ascii_case("x-real-ip")
        || name.eq_ignore_ascii_case("forwarded")
}

fn is_chaldea_internal_header(name: &str) -> bool {
    name.as_bytes()
        .get(..10)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case(b"x-chaldea-"))
}

fn is_stripped_http_request_header(name: &str, strip_accept_encoding: bool) -> bool {
    is_hop_by_hop_header(name)
        || is_request_framing_header(name)
        || is_browser_origin_header(name)
        || is_forwarding_header(name)
        || is_chaldea_internal_header(name)
        || name.eq_ignore_ascii_case("authorization")
        || name.eq_ignore_ascii_case("x-api-key")
        || name.eq_ignore_ascii_case("cookie")
        || (strip_accept_encoding && name.eq_ignore_ascii_case("accept-encoding"))
}

fn is_stripped_grpc_request_header(name: &str) -> bool {
    is_hop_by_hop_header(name)
        || is_request_framing_header(name)
        || is_browser_origin_header(name)
        || is_forwarding_header(name)
        || is_chaldea_internal_header(name)
        || name.eq_ignore_ascii_case("authorization")
        || name.eq_ignore_ascii_case("x-api-key")
        || name.eq_ignore_ascii_case("cookie")
        || name.eq_ignore_ascii_case("grpc-accept-encoding")
}

fn has_forbidden_path_byte(s: &str) -> bool {
    s.bytes().any(|b| b == b'\\' || b <= 0x1F || b == 0x7F)
}

/// Validate that neither raw path segments nor percent-decoded path segments contain
/// `.`, `..`, `\`, or ASCII control characters (`0x00..=0x1F`, `0x7F`).
fn validate_proxy_request_path(path: &str) -> Result<(), &'static str> {
    if has_forbidden_path_byte(path) {
        return Err("Request path contains forbidden backslash or control characters");
    }
    for raw_seg in path.split('/') {
        if raw_seg == "." || raw_seg == ".." {
            return Err("Request path contains dot-segment traversal");
        }
        let Some(decoded_seg) = percent_decode_utf8(raw_seg) else {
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

enum MultipartOffloadError {
    Invalid(&'static str),
    Busy,
}

async fn rewrite_multipart_offloaded(
    body: Bytes,
    boundary: String,
    prefix: &str,
    rewrite_permits: &Arc<Semaphore>,
    acquire_timeout: Duration,
) -> Result<Option<MultipartPrefixRewrite>, MultipartOffloadError> {
    if body.len() >= BODY_REWRITE_OFFLOAD_THRESHOLD {
        let permit =
            tokio::time::timeout(acquire_timeout, Arc::clone(rewrite_permits).acquire_owned())
                .await
                .map_err(|_| MultipartOffloadError::Busy)?
                .map_err(|_| MultipartOffloadError::Busy)?;
        let prefix_owned = prefix.to_owned();
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            rewrite_multipart_model_prefix(&body, &boundary, &prefix_owned)
        })
        .await
        .map_err(|_| MultipartOffloadError::Invalid("Multipart body scanner failed"))?
        .map_err(MultipartOffloadError::Invalid)
    } else {
        rewrite_multipart_model_prefix(&body, &boundary, prefix)
            .map_err(MultipartOffloadError::Invalid)
    }
}

async fn rewrite_json_offloaded(
    body: Bytes,
    prefix: &str,
    inject_chat_stream_usage: bool,
    rewrite_permits: &Arc<Semaphore>,
    acquire_timeout: Duration,
) -> Result<Option<JsonRequestRewrite>, ()> {
    if body.len() >= BODY_REWRITE_OFFLOAD_THRESHOLD {
        let permit =
            tokio::time::timeout(acquire_timeout, Arc::clone(rewrite_permits).acquire_owned())
                .await
                .map_err(|_| ())?
                .map_err(|_| ())?;
        let prefix_owned = prefix.to_owned();
        let res = tokio::task::spawn_blocking(move || {
            let _permit = permit;
            rewrite_json_request(&body, &prefix_owned, inject_chat_stream_usage)
        })
        .await
        .ok()
        .flatten();
        Ok(res)
    } else {
        Ok(rewrite_json_request(
            &body,
            prefix,
            inject_chat_stream_usage,
        ))
    }
}

async fn handle_http_proxy(State(state): State<Arc<ProxyState>>, req: Request) -> Response {
    let started_at_ms = now_unix_ms();
    let started_instant = Instant::now();
    let (mut parts, body) = req.into_parts();
    let path = parts.uri.path().to_owned();
    let is_head = parts.method == Method::HEAD;
    let route = classify_http_route(&path);
    let err_fmt = ErrorFormat::for_path(&path);
    let Ok(request_id) = state.mint_request_id() else {
        state
            .metrics
            .record_request(route.endpoint, route.protocol, "5xx", "internal_error");
        return error_response(
            err_fmt,
            StatusCode::INTERNAL_SERVER_ERROR,
            "server_error",
            "request_id_generation_failed",
            "Failed to generate request identifier",
            None,
        );
    };

    let Some(token) = extract_virtual_key_token(&parts.headers) else {
        state
            .metrics
            .record_request(route.endpoint, route.protocol, "4xx", "auth_rejected");
        return error_response(
            err_fmt,
            StatusCode::UNAUTHORIZED,
            "authentication_error",
            "missing_api_key",
            "Missing or malformed virtual API key",
            Some(&request_id),
        );
    };
    let Some(verified) = state.verifier.verify(token) else {
        state
            .metrics
            .record_request(route.endpoint, route.protocol, "4xx", "auth_rejected");
        return error_response(
            err_fmt,
            StatusCode::UNAUTHORIZED,
            "authentication_error",
            "invalid_api_key",
            "Invalid, disabled, or revoked virtual API key",
            Some(&request_id),
        );
    };

    // Instantiate the RAII finalizer once immediately after authentication so every
    // post-auth rejection, upstream failure, or client disconnect is recorded reliably.
    let mut finalizer = RequestLogFinalizer::new(
        request_id.clone(),
        started_at_ms,
        started_instant,
        verified.id,
        verified.name,
        route.endpoint,
        route.protocol,
        route.media_kind,
        state.logs.clone(),
        Arc::clone(&state.metrics),
    );

    if let Err(reason) = validate_proxy_request_path(&path) {
        finalizer.fail(StatusCode::BAD_REQUEST.as_u16(), "invalid_path");
        return error_response(
            err_fmt,
            StatusCode::BAD_REQUEST,
            "invalid_request_error",
            "invalid_path",
            reason,
            Some(&request_id),
        );
    }

    let declared_len_u64 = parts
        .headers
        .get(header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.trim().parse::<u64>().ok());
    if let Some(declared_len) = declared_len_u64
        && declared_len > state.config.max_body_bytes as u64
    {
        finalizer.fail(StatusCode::PAYLOAD_TOO_LARGE.as_u16(), "payload_too_large");
        return error_response(
            err_fmt,
            StatusCode::PAYLOAD_TOO_LARGE,
            "invalid_request_error",
            "payload_too_large",
            &format!(
                "Request body exceeds maximum size of {} bytes",
                state.config.max_body_bytes
            ),
            Some(&request_id),
        );
    }
    let declared_len = declared_len_u64.and_then(|n| usize::try_from(n).ok());

    let mut buffered_body = match read_body_limited(
        body,
        state.config.max_body_bytes,
        declared_len,
        &state.body_budget,
        state.body_budget_total_permits,
        state.body_budget_timeout,
    )
    .await
    {
        Ok(b) => b,
        Err(ReadBodyError::TooLarge) => {
            finalizer.bytes_in = state.config.max_body_bytes as u64;
            finalizer.fail(StatusCode::PAYLOAD_TOO_LARGE.as_u16(), "payload_too_large");
            return error_response(
                err_fmt,
                StatusCode::PAYLOAD_TOO_LARGE,
                "invalid_request_error",
                "payload_too_large",
                &format!(
                    "Request body exceeds maximum size of {} bytes",
                    state.config.max_body_bytes
                ),
                Some(&request_id),
            );
        }
        Err(ReadBodyError::Timeout) => {
            finalizer.fail(StatusCode::REQUEST_TIMEOUT.as_u16(), "request_timeout");
            return error_response(
                err_fmt,
                StatusCode::REQUEST_TIMEOUT,
                "invalid_request_error",
                "request_timeout",
                "Timed out reading request body",
                Some(&request_id),
            );
        }
        Err(ReadBodyError::BudgetExhausted) => {
            finalizer.fail(
                StatusCode::SERVICE_UNAVAILABLE.as_u16(),
                "body_budget_exhausted",
            );
            return error_response(
                err_fmt,
                StatusCode::SERVICE_UNAVAILABLE,
                "server_error",
                "body_budget_exhausted",
                "Gateway request body memory budget temporarily exhausted",
                Some(&request_id),
            );
        }
        Err(ReadBodyError::ReadFailed(msg)) => {
            finalizer.fail(StatusCode::BAD_REQUEST.as_u16(), "body_read_error");
            return error_response(
                err_fmt,
                StatusCode::BAD_REQUEST,
                "invalid_request_error",
                "invalid_body",
                &format!("Failed to read request body: {msg}"),
                Some(&request_id),
            );
        }
    };

    finalizer.bytes_in = buffered_body.bytes.len() as u64;
    let prefix = &state.config.model_prefix;

    let mut client_sent_prefix = false;
    let mut is_streaming_req = false;
    let mut client_requested_include_usage = false;

    // 1. Model path rewriting on GET /v1/models/{*id} and GET /models/{*id}.
    let mut upstream_path = route
        .upstream_path_override
        .map(str::to_owned)
        .unwrap_or_else(|| path.clone());
    if let Some(base) = route.model_path_prefix_base
        && let Some(raw_tail) = path.strip_prefix(base)
    {
        match rewrite_model_path_id(raw_tail, prefix) {
            Ok(rw) => {
                finalizer.requested_model = Some(rw.stripped_model);
                client_sent_prefix |= rw.client_sent_prefix;
                upstream_path = format!("{base}{}", rw.encoded_upstream_path_tail);
            }
            Err(reason) => {
                finalizer.fail(StatusCode::BAD_REQUEST.as_u16(), "invalid_model_id");
                return error_response(
                    err_fmt,
                    StatusCode::BAD_REQUEST,
                    "invalid_request_error",
                    "invalid_model_id",
                    &reason,
                    Some(&request_id),
                );
            }
        }
    }

    // 2. Query string `?model=` percent-decode / strip / re-encode.
    let upstream_query = parts.uri.query().map(|q| {
        let rw = rewrite_query_model_param(q, prefix);
        if let Some(m) = rw.stripped_model {
            finalizer.requested_model.get_or_insert(m);
        }
        client_sent_prefix |= rw.client_sent_prefix;
        rw.rewritten_query
    });

    // 3. `x-chaldea-model` header prefix stripping (forwarded stripped to Uplink).
    let stripped_header_model = parts
        .headers
        .get(HEADER_CHALDEA_MODEL)
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|raw| {
            let (stripped, did_strip) = strip_model_prefix(raw, prefix);
            if finalizer.requested_model.is_none() {
                finalizer.requested_model = Some(stripped.clone());
            }
            client_sent_prefix |= did_strip;
            stripped
        });

    // 4. Request body rewriting (multipart or JSON), skipping non-identity Content-Encoding
    //    and offloading >= 64 KiB payloads under the bounded rewrite semaphore.
    let req_identity = is_identity_content_encoding(&parts.headers);
    if req_identity && is_multipart_form_data(&parts.headers) {
        let Some(boundary) = parts
            .headers
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .and_then(extract_multipart_boundary)
        else {
            finalizer.fail(StatusCode::BAD_REQUEST.as_u16(), "invalid_multipart");
            return error_response(
                err_fmt,
                StatusCode::BAD_REQUEST,
                "invalid_request_error",
                "invalid_multipart",
                "Missing or invalid multipart/form-data boundary parameter",
                Some(&request_id),
            );
        };
        if !buffered_body.bytes.is_empty() {
            match rewrite_multipart_offloaded(
                buffered_body.bytes.clone(),
                boundary,
                prefix,
                &state.rewrite_permits,
                state.body_budget_timeout,
            )
            .await
            {
                Ok(Some(rw)) => {
                    finalizer.requested_model = Some(rw.rewritten_model);
                    client_sent_prefix |= rw.stripped;
                    if let Some(new_bytes) = rw.rewritten_body {
                        buffered_body.bytes = Bytes::from(new_bytes);
                    }
                }
                Ok(None) => {}
                Err(MultipartOffloadError::Invalid(reason)) => {
                    finalizer.fail(StatusCode::BAD_REQUEST.as_u16(), "invalid_multipart");
                    return error_response(
                        err_fmt,
                        StatusCode::BAD_REQUEST,
                        "invalid_request_error",
                        "invalid_multipart",
                        reason,
                        Some(&request_id),
                    );
                }
                Err(MultipartOffloadError::Busy) => {
                    finalizer.fail(
                        StatusCode::SERVICE_UNAVAILABLE.as_u16(),
                        "body_budget_exhausted",
                    );
                    return error_response(
                        err_fmt,
                        StatusCode::SERVICE_UNAVAILABLE,
                        "server_error",
                        "body_budget_exhausted",
                        "Gateway request body rewrite capacity temporarily exhausted",
                        Some(&request_id),
                    );
                }
            }
        }
    } else if req_identity
        && !buffered_body.bytes.is_empty()
        && (is_json_content_type(&parts.headers)
            || buffered_body.bytes.trim_ascii_start().starts_with(b"{"))
    {
        match rewrite_json_offloaded(
            buffered_body.bytes.clone(),
            prefix,
            route.inject_chat_stream_usage,
            &state.rewrite_permits,
            state.body_budget_timeout,
        )
        .await
        {
            Ok(Some(rw)) => {
                if let Some(m) = rw.stripped_model {
                    finalizer.requested_model = Some(m);
                }
                client_sent_prefix |= rw.client_sent_prefix;
                is_streaming_req = rw.is_streaming;
                finalizer.streaming = is_streaming_req;
                client_requested_include_usage = rw.client_requested_include_usage;
                if let Some(new_bytes) = rw.rewritten_body {
                    buffered_body.bytes = Bytes::from(new_bytes);
                }
            }
            Ok(None) => {}
            Err(()) => {
                finalizer.fail(
                    StatusCode::SERVICE_UNAVAILABLE.as_u16(),
                    "body_budget_exhausted",
                );
                return error_response(
                    err_fmt,
                    StatusCode::SERVICE_UNAVAILABLE,
                    "server_error",
                    "body_budget_exhausted",
                    "Gateway request body rewrite capacity temporarily exhausted",
                    Some(&request_id),
                );
            }
        }
    }

    let path_and_query = match upstream_query {
        Some(q) if !q.is_empty() => format!("{upstream_path}?{q}"),
        _ => upstream_path,
    };

    let upstream_uri = match state.upstream.build_uri(&path_and_query) {
        Ok(u) => u,
        Err(err) => {
            finalizer.fail(StatusCode::BAD_REQUEST.as_u16(), "invalid_upstream_uri");
            return error_response(
                err_fmt,
                StatusCode::BAD_REQUEST,
                "invalid_request_error",
                "invalid_uri",
                &format!("Cannot construct upstream URI: {err}"),
                Some(&request_id),
            );
        }
    };

    // Strip RFC 9110 hop-by-hop headers (including Connection-nominated headers) before forwarding.
    strip_hop_by_hop_headers(&mut parts.headers);

    let mut upstream_req_builder = hyper::Request::builder()
        .method(parts.method)
        .uri(upstream_uri)
        .version(Version::HTTP_11);

    for (k, v) in &parts.headers {
        if is_stripped_http_request_header(k.as_str(), route.strip_accept_encoding) {
            continue;
        }
        upstream_req_builder = upstream_req_builder.header(k.clone(), v.clone());
    }

    upstream_req_builder = upstream_req_builder
        .header(header::AUTHORIZATION, state.upstream.auth_header())
        .header(HEADER_CHALDEA_REQUEST_ID, &request_id);

    if let Some(ref model_hdr) = stripped_header_model
        && let Ok(hv) = HeaderValue::from_str(model_hdr)
    {
        upstream_req_builder = upstream_req_builder.header(HEADER_CHALDEA_MODEL, hv);
    }

    let upstream_req = match upstream_req_builder.body(buffered_body.into_http_body()) {
        Ok(r) => r,
        Err(err) => {
            finalizer.fail(
                StatusCode::INTERNAL_SERVER_ERROR.as_u16(),
                "request_build_failed",
            );
            return error_response(
                err_fmt,
                StatusCode::INTERNAL_SERVER_ERROR,
                "server_error",
                "request_build_failed",
                &format!("Failed to build upstream request: {err}"),
                Some(&request_id),
            );
        }
    };

    let upstream_resp = match tokio::time::timeout(
        UPSTREAM_HTTP1_HEADER_TIMEOUT,
        state.upstream.http1().request(upstream_req),
    )
    .await
    {
        Ok(Ok(resp)) => resp,
        Ok(Err(err)) => {
            finalizer.fail(StatusCode::BAD_GATEWAY.as_u16(), "upstream_error");
            return error_response(
                err_fmt,
                StatusCode::BAD_GATEWAY,
                "server_error",
                "upstream_error",
                &format!("Upstream inference request failed: {err}"),
                Some(&request_id),
            );
        }
        Err(_) => {
            finalizer.fail(StatusCode::GATEWAY_TIMEOUT.as_u16(), "upstream_timeout");
            return error_response(
                err_fmt,
                StatusCode::GATEWAY_TIMEOUT,
                "server_error",
                "upstream_timeout",
                "Upstream inference request timed out waiting for response headers",
                Some(&request_id),
            );
        }
    };

    let (resp_parts, resp_body) = upstream_resp.into_parts();
    finalizer.status = resp_parts.status.as_u16();
    if resp_parts.status.is_client_error() || resp_parts.status.is_server_error() {
        finalizer.error_code = Some(format!("http_{}", resp_parts.status.as_u16()));
    }
    finalizer.chaldea_group = resp_parts
        .headers
        .get(HEADER_CHALDEA_GROUP)
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);

    let mut out_headers = resp_parts.headers.clone();
    strip_hop_by_hop_headers(&mut out_headers);
    if let Ok(hv) = HeaderValue::from_str(&request_id) {
        out_headers.insert(HEADER_CHALDEA_REQUEST_ID, hv);
    }

    let identity = is_identity_content_encoding(&resp_parts.headers);

    // Path A: 200 OK text/event-stream (identity encoding) -> SseTransformBody
    if resp_parts.status == StatusCode::OK && is_event_stream(&resp_parts.headers) && identity {
        out_headers.remove(header::CONTENT_LENGTH);
        finalizer.streaming = true;
        let sse_body = SseTransformBody::new(
            resp_body,
            route.sse_protocol,
            state.config.model_prefix.clone(),
            client_sent_prefix,
            client_requested_include_usage,
            finalizer,
            ActiveStreamGuard::new(Arc::clone(&state.metrics)),
        );
        return build_response(resp_parts.status, out_headers, Body::new(sse_body));
    }

    // Path B: 200 OK JSON (identity encoding, non-HEAD) on routes requiring usage/catalog/prefix inspection
    if !is_head
        && resp_parts.status == StatusCode::OK
        && route.inspect_json_response
        && is_json_content_type(&resp_parts.headers)
        && identity
    {
        let json_buffer_limit = if route.catalog_kind.is_some() {
            MAX_CATALOG_JSON_BUFFER_BYTES
        } else {
            MAX_JSON_BUFFER_BYTES
        };
        let fail_closed_catalog =
            route.catalog_kind.is_some() && !state.config.model_prefix.is_empty();

        let content_len_exceeds = resp_parts
            .headers
            .get(header::CONTENT_LENGTH)
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.trim().parse::<usize>().ok())
            .is_some_and(|n| n > json_buffer_limit);

        if content_len_exceeds {
            state.metrics.inc_parse_fallbacks();
            if fail_closed_catalog {
                finalizer.fail(StatusCode::BAD_GATEWAY.as_u16(), "catalog_too_large");
                return error_response(
                    err_fmt,
                    StatusCode::BAD_GATEWAY,
                    "server_error",
                    "catalog_too_large",
                    "Upstream catalog response exceeds maximum buffer size for model prefix rewriting",
                    Some(&request_id),
                );
            }
            let tap = PassthroughTapBody::new(
                resp_body,
                finalizer,
                false,
                Some(ActiveStreamGuard::new(Arc::clone(&state.metrics))),
            );
            return build_response(resp_parts.status, out_headers, Body::new(tap));
        }

        match read_bounded_or_spill(resp_body, json_buffer_limit).await {
            Ok(BufferedOrSpilled::Buffered {
                body: mut bytes,
                trailers,
            }) => {
                let mut mutated = false;
                let should_echo_prefix =
                    client_sent_prefix && !state.config.model_prefix.is_empty();
                if let Some(catalog_kind) = route.catalog_kind {
                    if let Some(rewritten) =
                        rewrite_catalog_json(&bytes, &state.config.model_prefix, catalog_kind)
                    {
                        bytes = Bytes::from(rewritten);
                        mutated = true;
                    }
                } else if !should_echo_prefix {
                    if let Some((served_model, usage)) =
                        extract_json_usage_and_model_bytes(&bytes, route.protocol)
                    {
                        if served_model.is_some() {
                            finalizer.served_model = served_model;
                        }
                        finalizer.usage = usage;
                    } else {
                        state.metrics.inc_parse_fallbacks();
                    }
                } else if let Ok(mut val) = serde_json::from_slice::<Value>(&bytes) {
                    let (served_model, usage) = extract_json_usage_and_model(&val, route.protocol);
                    if served_model.is_some() {
                        finalizer.served_model = served_model;
                    }
                    finalizer.usage = usage;
                    if echo_prefix_in_json_response(
                        &mut val,
                        &state.config.model_prefix,
                        client_sent_prefix,
                    ) && let Ok(encoded) = serde_json::to_vec(&val)
                    {
                        bytes = Bytes::from(encoded);
                        mutated = true;
                    }
                } else {
                    state.metrics.inc_parse_fallbacks();
                }

                if mutated {
                    out_headers.remove(header::TRANSFER_ENCODING);
                    if let Ok(hv) = HeaderValue::from_str(&bytes.len().to_string()) {
                        out_headers.insert(header::CONTENT_LENGTH, hv);
                    }
                }
                finalizer.bytes_out = bytes.len() as u64;
                finalizer.emit();
                let resp_body = match trailers {
                    Some(tr) => Body::new(BufferedWithTrailersBody {
                        data: Some(bytes),
                        trailers: Some(tr),
                    }),
                    None => Body::from(bytes),
                };
                return build_response(resp_parts.status, out_headers, resp_body);
            }
            Ok(BufferedOrSpilled::Spilled(spilled)) => {
                state.metrics.inc_parse_fallbacks();
                if fail_closed_catalog {
                    drop(spilled);
                    finalizer.fail(StatusCode::BAD_GATEWAY.as_u16(), "catalog_too_large");
                    return error_response(
                        err_fmt,
                        StatusCode::BAD_GATEWAY,
                        "server_error",
                        "catalog_too_large",
                        "Upstream catalog response exceeds maximum buffer size for model prefix rewriting",
                        Some(&request_id),
                    );
                }
                let tap = PassthroughTapBody::new(
                    spilled,
                    finalizer,
                    false,
                    Some(ActiveStreamGuard::new(Arc::clone(&state.metrics))),
                );
                return build_response(resp_parts.status, out_headers, Body::new(tap));
            }
            Err(err) => {
                finalizer.fail(StatusCode::BAD_GATEWAY.as_u16(), "upstream_read_error");
                return error_response(
                    err_fmt,
                    StatusCode::BAD_GATEWAY,
                    "server_error",
                    "upstream_read_error",
                    &format!("Upstream response read failed: {err}"),
                    Some(&request_id),
                );
            }
        }
    }

    // Path C: Zero-copy passthrough (media binary, 206 Range, errors, compressed responses).
    // Never attribute 4xx/5xx error latency as TTFT.
    let track_ttft = is_streaming_req && resp_parts.status.is_success();
    let tap = PassthroughTapBody::new(
        resp_body,
        finalizer,
        track_ttft,
        Some(ActiveStreamGuard::new(Arc::clone(&state.metrics))),
    );
    build_response(resp_parts.status, out_headers, Body::new(tap))
}

async fn handle_grpc_proxy(
    State(state): State<Arc<ProxyState>>,
    axum::extract::Path(method): axum::extract::Path<String>,
    req: Request,
) -> Response {
    let started_at_ms = now_unix_ms();
    let started_instant = Instant::now();
    let (mut parts, body) = req.into_parts();
    let Ok(request_id) = state.mint_request_id() else {
        state.metrics.record_request(
            "/flare.continuations.v1.ContinuationService/*",
            "continuations",
            "grpc_err",
            "internal_error",
        );
        return grpc_error_response(
            GRPC_STATUS_INTERNAL,
            "failed to generate request identifier",
            None,
        );
    };

    let Some(rpc) = ContinuationRpc::from_method(&method) else {
        state.metrics.record_request(
            "/flare.continuations.v1.ContinuationService/*",
            "continuations",
            "grpc_err",
            "not_found",
        );
        return grpc_error_response(
            GRPC_STATUS_UNIMPLEMENTED,
            &format!("unknown ContinuationService method '{method}'"),
            Some(&request_id),
        );
    };
    let endpoint = rpc.full_path();

    let Some(token) = extract_virtual_key_token(&parts.headers) else {
        state
            .metrics
            .record_request(endpoint, "continuations", "grpc_err", "auth_rejected");
        return error_response(
            ErrorFormat::Grpc,
            StatusCode::UNAUTHORIZED,
            "authentication_error",
            "missing_api_key",
            "Missing or malformed virtual API key",
            Some(&request_id),
        );
    };
    let Some(verified) = state.verifier.verify(token) else {
        state
            .metrics
            .record_request(endpoint, "continuations", "grpc_err", "auth_rejected");
        return error_response(
            ErrorFormat::Grpc,
            StatusCode::UNAUTHORIZED,
            "authentication_error",
            "invalid_api_key",
            "Invalid, disabled, or revoked virtual API key",
            Some(&request_id),
        );
    };

    let mut finalizer = RequestLogFinalizer::new(
        request_id.clone(),
        started_at_ms,
        started_instant,
        verified.id,
        verified.name,
        endpoint,
        "continuations",
        None,
        state.logs.clone(),
        Arc::clone(&state.metrics),
    );
    finalizer.streaming = rpc.is_streaming();

    if parts.version != Version::HTTP_2 {
        finalizer.fail(
            StatusCode::HTTP_VERSION_NOT_SUPPORTED.as_u16(),
            "http2_required",
        );
        return error_response(
            ErrorFormat::OpenAi,
            StatusCode::HTTP_VERSION_NOT_SUPPORTED,
            "invalid_request_error",
            "http2_required",
            "gRPC endpoints require HTTP/2",
            Some(&request_id),
        );
    }

    let prefix = &state.config.model_prefix;
    let stripped_header_model = parts
        .headers
        .get(HEADER_CHALDEA_MODEL)
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|raw| strip_model_prefix(raw, prefix).0);
    finalizer.requested_model = stripped_header_model.clone();

    let upstream_uri = match state.upstream.build_uri(endpoint) {
        Ok(u) => u,
        Err(err) => {
            finalizer.fail(
                StatusCode::OK.as_u16(),
                format!("grpc_{GRPC_STATUS_UNAVAILABLE}"),
            );
            return grpc_error_response(
                GRPC_STATUS_UNAVAILABLE,
                &format!("invalid upstream gRPC URI: {err}"),
                Some(&request_id),
            );
        }
    };

    // Strip RFC 9110 hop-by-hop headers (including Connection-nominated headers) before forwarding.
    strip_hop_by_hop_headers(&mut parts.headers);

    let mut req_builder = hyper::Request::builder()
        .method(Method::POST)
        .uri(upstream_uri)
        .version(Version::HTTP_2);

    let mut has_content_type = false;
    for (k, v) in &parts.headers {
        let name = k.as_str();
        if is_stripped_grpc_request_header(name) {
            continue;
        }
        if name.eq_ignore_ascii_case("content-type") {
            has_content_type = true;
        }
        req_builder = req_builder.header(k.clone(), v.clone());
    }
    if !has_content_type {
        req_builder = req_builder.header(header::CONTENT_TYPE, "application/grpc");
    }
    req_builder = req_builder
        .header(header::TE, "trailers")
        .header(header::AUTHORIZATION, state.upstream.auth_header())
        .header(HEADER_CHALDEA_REQUEST_ID, &request_id);

    if let Some(ref model_hdr) = stripped_header_model
        && let Ok(hv) = HeaderValue::from_str(model_hdr)
    {
        req_builder = req_builder.header(HEADER_CHALDEA_MODEL, hv);
    }

    let shared = Arc::new(GrpcStreamShared::new(0));
    let forward_body = if rpc.is_streaming() {
        Body::new(GrpcRequestTapBody::new(body, rpc, Arc::clone(&shared)))
    } else {
        let declared_len = parts
            .headers
            .get(header::CONTENT_LENGTH)
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.trim().parse::<usize>().ok());
        match read_body_limited(
            body,
            MAX_GRPC_FRAME_BYTES,
            declared_len,
            &state.body_budget,
            state.body_budget_total_permits,
            state.body_budget_timeout,
        )
        .await
        {
            Ok(b) => {
                let len = b.bytes.len() as u64;
                shared
                    .bytes_in
                    .store(len, std::sync::atomic::Ordering::Relaxed);
                finalizer.bytes_in = len;
                b.into_http_body()
            }
            Err(ReadBodyError::TooLarge) => {
                finalizer.bytes_in = MAX_GRPC_FRAME_BYTES as u64;
                finalizer.fail(
                    StatusCode::OK.as_u16(),
                    format!("grpc_{GRPC_STATUS_RESOURCE_EXHAUSTED}"),
                );
                return grpc_error_response(
                    GRPC_STATUS_RESOURCE_EXHAUSTED,
                    "gRPC request exceeds 64 MiB frame limit",
                    Some(&request_id),
                );
            }
            Err(ReadBodyError::BudgetExhausted) => {
                finalizer.fail(
                    StatusCode::OK.as_u16(),
                    format!("grpc_{GRPC_STATUS_RESOURCE_EXHAUSTED}"),
                );
                return grpc_error_response(
                    GRPC_STATUS_RESOURCE_EXHAUSTED,
                    "gateway request body memory budget temporarily exhausted",
                    Some(&request_id),
                );
            }
            Err(ReadBodyError::Timeout) => {
                finalizer.fail(
                    StatusCode::OK.as_u16(),
                    format!("grpc_{GRPC_STATUS_DEADLINE_EXCEEDED}"),
                );
                return grpc_error_response(
                    GRPC_STATUS_DEADLINE_EXCEEDED,
                    "timed out reading gRPC request body",
                    Some(&request_id),
                );
            }
            Err(ReadBodyError::ReadFailed(msg)) => {
                finalizer.fail(
                    StatusCode::OK.as_u16(),
                    format!("grpc_{GRPC_STATUS_INVALID_ARGUMENT}"),
                );
                return grpc_error_response(
                    GRPC_STATUS_INVALID_ARGUMENT,
                    &format!("failed reading gRPC request body: {msg}"),
                    Some(&request_id),
                );
            }
        }
    };

    let upstream_req = match req_builder.body(forward_body) {
        Ok(r) => r,
        Err(err) => {
            finalizer.fail(
                StatusCode::OK.as_u16(),
                format!("grpc_{GRPC_STATUS_UNAVAILABLE}"),
            );
            return grpc_error_response(
                GRPC_STATUS_UNAVAILABLE,
                &format!("failed building upstream gRPC request: {err}"),
                Some(&request_id),
            );
        }
    };

    let upstream_resp = match tokio::time::timeout(
        UPSTREAM_HTTP1_HEADER_TIMEOUT,
        state.upstream.http2_grpc().request(upstream_req),
    )
    .await
    {
        Ok(Ok(resp)) => resp,
        Ok(Err(err)) => {
            finalizer.fail(
                StatusCode::OK.as_u16(),
                format!("grpc_{GRPC_STATUS_UNAVAILABLE}"),
            );
            return grpc_error_response(
                GRPC_STATUS_UNAVAILABLE,
                &format!("upstream gRPC request failed: {err}"),
                Some(&request_id),
            );
        }
        Err(_) => {
            finalizer.fail(
                StatusCode::OK.as_u16(),
                format!("grpc_{GRPC_STATUS_DEADLINE_EXCEEDED}"),
            );
            return grpc_error_response(
                GRPC_STATUS_DEADLINE_EXCEEDED,
                "upstream gRPC request timed out waiting for response headers",
                Some(&request_id),
            );
        }
    };

    let (resp_parts, resp_body) = upstream_resp.into_parts();
    finalizer.status = resp_parts.status.as_u16();
    finalizer.chaldea_group = resp_parts
        .headers
        .get(HEADER_CHALDEA_GROUP)
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);
    let initial_grpc_status = extract_grpc_status(&resp_parts.headers);

    let mut out_headers = resp_parts.headers.clone();
    strip_hop_by_hop_headers(&mut out_headers);
    if let Ok(hv) = HeaderValue::from_str(&request_id) {
        out_headers.insert(HEADER_CHALDEA_REQUEST_ID, hv);
    }

    let tap = GrpcTapBody::new(
        resp_body,
        rpc,
        initial_grpc_status,
        shared,
        finalizer,
        ActiveStreamGuard::new(Arc::clone(&state.metrics)),
    );
    build_response(resp_parts.status, out_headers, Body::new(tap))
}

fn build_response(status: StatusCode, headers: HeaderMap, body: Body) -> Response {
    let mut resp = Response::new(body);
    *resp.status_mut() = status;
    *resp.headers_mut() = headers;
    resp
}

/// Serve the `:3001` inference proxy on `listener` with HTTP/1.1 + HTTP/2 (`h2c`)
/// auto-detection and bounded graceful shutdown draining.
///
/// On shutdown, waits up to `shutdown_grace` for active connections to finish, then
/// aborts and awaits all remaining connection tasks so every `RequestLogFinalizer`
/// `Drop` runs before the caller calls `GatewayStore::shutdown()`.
pub async fn serve_proxy_listener<F>(
    listener: TcpListener,
    router: Router,
    shutdown_grace: Duration,
    shutdown: F,
) -> std::io::Result<()>
where
    F: std::future::Future<Output = ()> + Send + 'static,
{
    let mut builder = AutoServerBuilder::new(TokioExecutor::new());
    builder
        .http1()
        .timer(TokioTimer::new())
        .header_read_timeout(HTTP1_HEADER_READ_TIMEOUT);
    builder
        .http2()
        .timer(TokioTimer::new())
        .adaptive_window(true)
        .max_concurrent_streams(HTTP2_MAX_CONCURRENT_STREAMS)
        .max_header_list_size(HTTP2_MAX_HEADER_LIST_SIZE)
        .keep_alive_interval(HTTP2_KEEPALIVE_INTERVAL);

    let graceful = GracefulShutdown::new();
    let mut conn_tasks: JoinSet<()> = JoinSet::new();
    let mut shutdown = pin!(shutdown);

    loop {
        tokio::select! {
            _ = conn_tasks.join_next(), if !conn_tasks.is_empty() => {}
            accepted = listener.accept() => {
                let (stream, _) = match accepted {
                    Ok(pair) => pair,
                    Err(err) => {
                        tracing::warn!(error = %err, "gateway proxy accept failed");
                        tokio::time::sleep(Duration::from_millis(50)).await;
                        continue;
                    }
                };
                let _ = stream.set_nodelay(true);
                let io = TokioIo::new(stream);
                let svc = TowerToHyperService::new(router.clone());
                let conn = builder.serve_connection_with_upgrades(io, svc).into_owned();
                let watched = graceful.watch(conn);
                conn_tasks.spawn(async move {
                    let _ = watched.await;
                });
            }
            _ = shutdown.as_mut() => {
                drop(listener);
                break;
            }
        }
    }

    let _ = tokio::time::timeout(shutdown_grace, graceful.shutdown()).await;
    conn_tasks.abort_all();
    while conn_tasks.join_next().await.is_some() {}
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn canonical_route_classification_bounds_cardinality() {
        assert_eq!(classify_http_route("/v1/models/").endpoint, "/v1/models");
        assert_eq!(
            classify_http_route("/v1/models/spark%2FQwen%2FQwen3-32B").endpoint,
            "/v1/models/{id}"
        );
        assert_eq!(classify_http_route("/models/foo").endpoint, "/models/{id}");
        assert_eq!(classify_http_route("/tokenize").endpoint, "/tokenize");
        assert_eq!(classify_http_route("/v1/tokenize").endpoint, "/tokenize");
        assert_eq!(classify_http_route("/v1/rerank").endpoint, "/v1/rerank");
        assert_eq!(classify_http_route("/rerank").endpoint, "/rerank");
        assert_eq!(
            classify_http_route("/v1/tokenize").upstream_path_override,
            Some("/tokenize")
        );
        assert_eq!(
            classify_http_route("/v1/videos/vid_123").endpoint,
            "/v1/videos/{id}"
        );
        assert_eq!(
            classify_http_route("/v1/videos/vid_123/content").endpoint,
            "/v1/videos/{id}/content"
        );
        assert_eq!(
            classify_http_route("/v1/responses/resp_abc").endpoint,
            "/v1/responses/{id}"
        );
        assert_eq!(
            classify_http_route("/v1/audio/voices/v_9").endpoint,
            "/v1/audio/voices/{id}"
        );
        assert_eq!(classify_http_route("/v1/custom/foo").endpoint, "/v1/*");
    }

    struct ChannelTestBody {
        rx: tokio::sync::mpsc::Receiver<Result<http_body::Frame<Bytes>, std::io::Error>>,
    }

    impl http_body::Body for ChannelTestBody {
        type Data = Bytes;
        type Error = std::io::Error;

        fn poll_frame(
            mut self: std::pin::Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Option<Result<http_body::Frame<Self::Data>, Self::Error>>> {
            std::pin::Pin::new(&mut self.rx).poll_recv(cx)
        }
    }

    #[tokio::test]
    async fn read_body_limited_preserves_single_frame_zero_copy_and_enforces_timeouts() {
        let budget = Arc::new(Semaphore::new(64));

        // 1. Single-frame body returns the exact backing buffer without copying.
        let payload = Bytes::from(vec![b'x'; 256]);
        let ptr = payload.as_ptr();
        let out = read_body_limited_with_timeouts(
            Body::from(payload),
            1024,
            None,
            &budget,
            64,
            Duration::from_secs(1),
            Duration::from_secs(5),
            Duration::from_secs(5),
        )
        .await
        .expect("single-frame body");
        assert_eq!(out.bytes.len(), 256);
        assert_eq!(out.bytes.as_ptr(), ptr);
        drop(out);

        // 2. Multi-frame body concatenates cleanly and enforces max_bytes.
        let (tx, rx) = tokio::sync::mpsc::channel(4);
        tx.send(Ok(http_body::Frame::data(Bytes::new())))
            .await
            .unwrap();
        tx.send(Ok(http_body::Frame::data(Bytes::from_static(b"hello "))))
            .await
            .unwrap();
        tx.send(Ok(http_body::Frame::data(Bytes::from_static(b"world"))))
            .await
            .unwrap();
        drop(tx);
        let joined = read_body_limited_with_timeouts(
            Body::new(ChannelTestBody { rx }),
            11,
            None,
            &budget,
            64,
            Duration::from_secs(1),
            Duration::from_secs(5),
            Duration::from_secs(5),
        )
        .await
        .expect("multi-frame body");
        assert_eq!(&joined.bytes[..], b"hello world");
        drop(joined);

        let (tx_big, rx_big) = tokio::sync::mpsc::channel(4);
        tx_big
            .send(Ok(http_body::Frame::data(Bytes::from_static(b"12345"))))
            .await
            .unwrap();
        tx_big
            .send(Ok(http_body::Frame::data(Bytes::from_static(b"67890"))))
            .await
            .unwrap();
        drop(tx_big);
        assert_eq!(
            read_body_limited_with_timeouts(
                Body::new(ChannelTestBody { rx: rx_big }),
                9,
                None,
                &budget,
                64,
                Duration::from_secs(1),
                Duration::from_secs(5),
                Duration::from_secs(5),
            )
            .await
            .err(),
            Some(ReadBodyError::TooLarge)
        );

        // 3. Per-frame idle timeout triggers ReadBodyError::Timeout.
        let (tx_idle, rx_idle) = tokio::sync::mpsc::channel(4);
        tx_idle
            .send(Ok(http_body::Frame::data(Bytes::from_static(b"part1"))))
            .await
            .unwrap();
        let idle_err = read_body_limited_with_timeouts(
            Body::new(ChannelTestBody { rx: rx_idle }),
            1024,
            None,
            &budget,
            64,
            Duration::from_secs(1),
            Duration::from_millis(30),
            Duration::from_secs(5),
        )
        .await
        .err();
        drop(tx_idle);
        assert_eq!(idle_err, Some(ReadBodyError::Timeout));

        // 4. Overall total timeout triggers even when frames keep arriving faster than frame_timeout.
        let (tx_trickle, rx_trickle) = tokio::sync::mpsc::channel(4);
        let trickle_task = tokio::spawn(async move {
            loop {
                if tx_trickle
                    .send(Ok(http_body::Frame::data(Bytes::from_static(b"a"))))
                    .await
                    .is_err()
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        });
        let total_err = read_body_limited_with_timeouts(
            Body::new(ChannelTestBody { rx: rx_trickle }),
            1024,
            None,
            &budget,
            64,
            Duration::from_secs(1),
            Duration::from_millis(200),
            Duration::from_millis(60),
        )
        .await
        .err();
        trickle_task.abort();
        assert_eq!(total_err, Some(ReadBodyError::Timeout));
    }

    #[tokio::test]
    async fn body_budget_semaphore_rejects_when_exhausted_and_releases_on_drop() {
        // 2 permits = 128 KiB total budget.
        let budget = Arc::new(Semaphore::new(2));

        let held = read_body_limited_with_timeouts(
            Body::from(Bytes::from(vec![b'a'; 128 * 1024])),
            256 * 1024,
            Some(128 * 1024),
            &budget,
            2,
            Duration::from_millis(50),
            Duration::from_secs(5),
            Duration::from_secs(5),
        )
        .await
        .expect("first body within budget");
        assert_eq!(budget.available_permits(), 0);

        // Concurrent second body fails cleanly with BudgetExhausted after bounded wait.
        let err = read_body_limited_with_timeouts(
            Body::from(Bytes::from(vec![b'b'; 1024])),
            256 * 1024,
            Some(1024),
            &budget,
            2,
            Duration::from_millis(40),
            Duration::from_secs(5),
            Duration::from_secs(5),
        )
        .await
        .err();
        assert_eq!(err, Some(ReadBodyError::BudgetExhausted));

        // Releasing the first body returns permits so subsequent requests succeed.
        drop(held);
        assert_eq!(budget.available_permits(), 2);
        let ok2 = read_body_limited_with_timeouts(
            Body::from(Bytes::from(vec![b'c'; 64 * 1024])),
            256 * 1024,
            None,
            &budget,
            2,
            Duration::from_millis(50),
            Duration::from_secs(5),
            Duration::from_secs(5),
        )
        .await
        .expect("second body succeeds once permits released");
        assert_eq!(ok2.bytes.len(), 64 * 1024);
    }

    #[test]
    fn content_encoding_and_request_id_rng_failure_checks() {
        let mut h = HeaderMap::new();
        assert!(is_identity_content_encoding(&h));

        h.append(
            header::CONTENT_ENCODING,
            HeaderValue::from_static("identity"),
        );
        h.append(
            header::CONTENT_ENCODING,
            HeaderValue::from_static(" identity , "),
        );
        assert!(is_identity_content_encoding(&h));

        h.append(header::CONTENT_ENCODING, HeaderValue::from_static("gzip"));
        assert!(!is_identity_content_encoding(&h));

        let mut h_comma = HeaderMap::new();
        h_comma.insert(
            header::CONTENT_ENCODING,
            HeaderValue::from_static("identity, br"),
        );
        assert!(!is_identity_content_encoding(&h_comma));

        // Failing RNG must return Err(RequestIdError), never a zeroed request ID.
        struct FailingRng;
        impl RandomFill for FailingRng {
            fn fill_bytes(&self, _dest: &mut [u8]) -> Result<(), RequestIdError> {
                Err(RequestIdError)
            }
        }
        let rng: Arc<dyn RandomFill> = Arc::new(FailingRng);
        let mut raw = [0u8; 8];
        assert_eq!(rng.fill_bytes(&mut raw), Err(RequestIdError));
    }
}
