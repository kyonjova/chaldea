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
    GRPC_STATUS_UNIMPLEMENTED, is_grpc_content_type, validate_grpc_identity_encoding,
};
use chaldea_prism::headers::{
    HEADER_CHALDEA_GROUP, HEADER_CHALDEA_MODEL, HEADER_CHALDEA_REQUEST_ID,
    HEADER_GRPC_ACCEPT_ENCODING, is_blocked_inference_path, is_browser_origin_header,
    is_hop_by_hop_header, is_request_framing_header, single_content_type, strip_hop_by_hop_headers,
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
use tokio::sync::Semaphore;
use tokio::task::JoinSet;

use crate::auth::{
    ErrorFormat, error_response, extract_virtual_key_token, grpc_error_response,
    verify_bearer_token,
};
use crate::config::GatewayConfig;
use crate::metrics::{AdmissionRejectionReason, GatewayMetrics, MalformedRequestReason};
use crate::prefix::{
    CatalogRewriteKind, JsonRequestRewrite, echo_prefix_in_json_response, percent_decode_utf8,
    rewrite_catalog_json, rewrite_json_request, rewrite_model_path_id, rewrite_query_model_param,
};
use crate::store::{KeyVerifier, LogHandle, now_unix_ms};
pub use crate::tap::BODY_BUDGET_PERMIT_BYTES;
use crate::tap::{
    ActiveStreamGuard, BodyBudget, BodyBudgetPermit, BufferedOrSpilled,
    GRPC_COMPRESSED_NOT_SUPPORTED_MSG, GrpcRequestTapBody, GrpcStreamShared, GrpcTapBody,
    MAX_CATALOG_JSON_BUFFER_BYTES, MAX_GRPC_FRAME_BYTES, MAX_JSON_BUFFER_BYTES, PassthroughTapBody,
    RESPONSE_BODY_FRAME_TIMEOUT, RESPONSE_BODY_TOTAL_TIMEOUT, ReadBoundedError,
    RequestLogFinalizer, RequestTapError, SpillReason, SseProtocol, SseTransformBody,
    extract_grpc_status, extract_json_usage_and_model, extract_json_usage_and_model_bytes,
    read_bounded_or_spill_with_timeouts, validate_unary_grpc_frames,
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
/// Maximum time a request waits for global body-buffer or blocking-rewrite permits before failing closed.
const BODY_BUDGET_ACQUIRE_TIMEOUT: Duration = Duration::from_secs(5);
/// Maximum concurrent `spawn_blocking` body-rewrite tasks so SQLite read-pool work is never starved.
const MAX_CONCURRENT_BODY_REWRITES: usize = 16;
/// Maximum frame size emitted per `poll_frame` from `PermittedBytesBody` (64 KiB).
const BUFFERED_RESPONSE_CHUNK_BYTES: usize = 64 * 1024;
/// Minimum interval between throttled connection-limit warning logs.
const CONNECTION_LIMIT_WARN_INTERVAL: Duration = Duration::from_secs(5);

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
    body_budget: BodyBudget,
    body_budget_timeout: Duration,
    response_body_frame_timeout: Duration,
    response_body_total_timeout: Duration,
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
        let body_budget = BodyBudget::new(config.max_buffered_body_bytes, Arc::clone(&metrics));
        Self {
            config,
            verifier,
            logs,
            upstream,
            metrics,
            started_at,
            body_budget,
            body_budget_timeout: BODY_BUDGET_ACQUIRE_TIMEOUT,
            response_body_frame_timeout: RESPONSE_BODY_FRAME_TIMEOUT,
            response_body_total_timeout: RESPONSE_BODY_TOTAL_TIMEOUT,
            rewrite_permits: Arc::new(Semaphore::new(MAX_CONCURRENT_BODY_REWRITES)),
            rng: Arc::new(SystemRandom::new()),
        }
    }

    /// Override the bounded wait timeout for acquiring body-budget permits (useful for fast tests).
    pub fn with_body_budget_timeout(mut self, timeout: Duration) -> Self {
        self.body_budget_timeout = timeout;
        self
    }

    /// Override per-frame and total read deadlines when buffering upstream JSON/catalog responses.
    pub fn with_response_body_timeouts(
        mut self,
        frame_timeout: Duration,
        total_timeout: Duration,
    ) -> Self {
        self.response_body_frame_timeout = frame_timeout;
        self.response_body_total_timeout = total_timeout;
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
/// Serves ONLY `/health`, `/metrics` (when configured), `/v1/*` (excluding blocked
/// Helios server-control/internal endpoints), `/models*`, `/model/info`, `/tokenize`,
/// `/v1/tokenize`, `/rerank`, and `/flare.continuations.v1.ContinuationService/*`.
/// Every `/api/*`, blocked Helios control route, or unknown path returns `404` and is
/// never written to SQLite.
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
    if !is_api_path && !is_blocked_inference_path(path) && is_grpc_content_type(&headers) {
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
    sse_protocol: Option<SseProtocol>,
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
            sse_protocol: None,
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
        self.sse_protocol = Some(proto);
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
            HttpRouteMeta::json("/v1/audio/transcriptions", "media").media("audio_transcription")
        }
        "/v1/audio/translations" => {
            HttpRouteMeta::json("/v1/audio/translations", "media").media("audio_transcription")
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
    permit: Option<BodyBudgetPermit>,
}

impl BufferedBody {
    fn into_http_body(self) -> Body {
        if self.permit.is_some() {
            Body::new(PermittedBytesBody {
                data: self.bytes,
                trailers: None,
                _permit: self.permit,
                finalizer: None,
                stream_guard: None,
            })
        } else {
            Body::from(self.bytes)
        }
    }
}

/// HTTP body wrapper holding [`BodyBudgetPermit`], optional trailers, and (for buffered
/// responses) send-phase finalization state until Hyper finishes transmitting the payload.
///
/// Slices buffered data into `64 KiB` frames so `bytes_out` tracks transmitted bytes and
/// early client disconnects drop the body before end-of-stream, recording `499
/// client_disconnected` via [`RequestLogFinalizer::drop`].
struct PermittedBytesBody {
    data: Bytes,
    trailers: Option<HeaderMap>,
    _permit: Option<BodyBudgetPermit>,
    finalizer: Option<RequestLogFinalizer>,
    stream_guard: Option<ActiveStreamGuard>,
}

impl Drop for PermittedBytesBody {
    fn drop(&mut self) {
        if self.is_end_stream() {
            if let Some(fin) = self.finalizer.as_mut() {
                fin.emit();
            }
            self.stream_guard.take();
        }
    }
}

impl HttpBody for PermittedBytesBody {
    type Data = Bytes;
    type Error = std::convert::Infallible;

    fn poll_frame(
        self: std::pin::Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        let this = self.get_mut();
        if !this.data.is_empty() {
            let take = this.data.len().min(BUFFERED_RESPONSE_CHUNK_BYTES);
            let chunk = this.data.split_to(take);
            if let Some(fin) = this.finalizer.as_mut() {
                fin.bytes_out = fin.bytes_out.saturating_add(chunk.len() as u64);
            }
            if this.data.is_empty() && this.trailers.is_none() {
                if let Some(fin) = this.finalizer.as_mut() {
                    fin.emit();
                }
                this.stream_guard.take();
            }
            return std::task::Poll::Ready(Some(Ok(Frame::data(chunk))));
        }
        if let Some(trailers) = this.trailers.take() {
            if let Some(fin) = this.finalizer.as_mut() {
                fin.emit();
            }
            this.stream_guard.take();
            return std::task::Poll::Ready(Some(Ok(Frame::trailers(trailers))));
        }
        if let Some(fin) = this.finalizer.as_mut() {
            fin.emit();
        }
        this.stream_guard.take();
        std::task::Poll::Ready(None)
    }

    fn is_end_stream(&self) -> bool {
        self.data.is_empty() && self.trailers.is_none()
    }

    fn size_hint(&self) -> http_body::SizeHint {
        if self.trailers.is_some() {
            http_body::SizeHint::default()
        } else {
            http_body::SizeHint::with_exact(self.data.len() as u64)
        }
    }
}

async fn read_body_limited(
    body: Body,
    max_bytes: usize,
    declared_len: Option<usize>,
    budget: &BodyBudget,
    budget_timeout: Duration,
) -> Result<BufferedBody, ReadBodyError> {
    read_body_limited_with_timeouts(
        body,
        max_bytes,
        declared_len,
        budget,
        budget_timeout,
        REQUEST_BODY_FRAME_TIMEOUT,
        REQUEST_BODY_TOTAL_TIMEOUT,
    )
    .await
}

async fn read_body_limited_with_timeouts(
    mut body: Body,
    max_bytes: usize,
    declared_len: Option<usize>,
    budget: &BodyBudget,
    budget_timeout: Duration,
    frame_timeout: Duration,
    total_timeout: Duration,
) -> Result<BufferedBody, ReadBodyError> {
    let deadline = tokio::time::Instant::now() + total_timeout;
    let mut permit_slot: Option<BodyBudgetPermit> = None;

    if let Some(decl) = declared_len
        && decl > 0
        && decl <= max_bytes
    {
        budget
            .acquire_grow_permit(&mut permit_slot, decl, budget_timeout.min(total_timeout))
            .await
            .map_err(|_| ReadBodyError::BudgetExhausted)?;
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

            let remaining_after = deadline.saturating_duration_since(tokio::time::Instant::now());
            budget
                .acquire_grow_permit(
                    &mut permit_slot,
                    new_total,
                    budget_timeout.min(remaining_after),
                )
                .await
                .map_err(|_| ReadBodyError::BudgetExhausted)?;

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
    if let Some(permit) = permit_slot.as_mut() {
        permit
            .set_reserved_bytes(bytes.len())
            .map_err(|_| ReadBodyError::BudgetExhausted)?;
    }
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
        || name.eq_ignore_ascii_case(HEADER_GRPC_ACCEPT_ENCODING)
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

struct RewriteInFlightGuard {
    metrics: Arc<GatewayMetrics>,
}

impl RewriteInFlightGuard {
    fn new(metrics: Arc<GatewayMetrics>) -> Self {
        metrics.inc_rewrite_in_flight();
        Self { metrics }
    }
}

impl Drop for RewriteInFlightGuard {
    fn drop(&mut self) {
        self.metrics.dec_rewrite_in_flight();
    }
}

struct ActiveConnectionGuard {
    metrics: Arc<GatewayMetrics>,
}

impl ActiveConnectionGuard {
    fn new(metrics: Arc<GatewayMetrics>) -> Self {
        metrics.inc_active_connections();
        Self { metrics }
    }
}

impl Drop for ActiveConnectionGuard {
    fn drop(&mut self) {
        self.metrics.dec_active_connections();
    }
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
    metrics: &Arc<GatewayMetrics>,
    acquire_timeout: Duration,
) -> Result<Option<MultipartPrefixRewrite>, MultipartOffloadError> {
    if body.len() >= BODY_REWRITE_OFFLOAD_THRESHOLD {
        let permit =
            tokio::time::timeout(acquire_timeout, Arc::clone(rewrite_permits).acquire_owned())
                .await
                .map_err(|_| MultipartOffloadError::Busy)?
                .map_err(|_| MultipartOffloadError::Busy)?;
        let guard = RewriteInFlightGuard::new(Arc::clone(metrics));
        let prefix_owned = prefix.to_owned();
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            let _guard = guard;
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

enum JsonOffloadOutcome {
    Parsed(JsonRequestRewrite),
    NotObject,
    InvalidJson,
}

fn classify_json_request(
    body: &[u8],
    prefix: &str,
    inject_chat_stream_usage: bool,
) -> JsonOffloadOutcome {
    if let Some(rw) = rewrite_json_request(body, prefix, inject_chat_stream_usage) {
        JsonOffloadOutcome::Parsed(rw)
    } else if serde_json::from_slice::<serde::de::IgnoredAny>(body).is_err() {
        JsonOffloadOutcome::InvalidJson
    } else {
        JsonOffloadOutcome::NotObject
    }
}

async fn rewrite_json_offloaded(
    body: Bytes,
    prefix: &str,
    inject_chat_stream_usage: bool,
    rewrite_permits: &Arc<Semaphore>,
    metrics: &Arc<GatewayMetrics>,
    acquire_timeout: Duration,
) -> Result<JsonOffloadOutcome, ()> {
    if body.len() >= BODY_REWRITE_OFFLOAD_THRESHOLD {
        let permit =
            tokio::time::timeout(acquire_timeout, Arc::clone(rewrite_permits).acquire_owned())
                .await
                .map_err(|_| ())?
                .map_err(|_| ())?;
        let guard = RewriteInFlightGuard::new(Arc::clone(metrics));
        let prefix_owned = prefix.to_owned();
        let res = tokio::task::spawn_blocking(move || {
            let _permit = permit;
            let _guard = guard;
            classify_json_request(&body, &prefix_owned, inject_chat_stream_usage)
        })
        .await
        .unwrap_or(JsonOffloadOutcome::InvalidJson);
        Ok(res)
    } else {
        Ok(classify_json_request(
            &body,
            prefix,
            inject_chat_stream_usage,
        ))
    }
}

async fn handle_http_proxy(State(state): State<Arc<ProxyState>>, req: Request) -> Response {
    if is_blocked_inference_path(req.uri().path()) {
        let request_id = state.mint_request_id().ok();
        state
            .metrics
            .record_request("/not_found", "other", "4xx", "not_found");
        return error_response(
            ErrorFormat::OpenAi,
            StatusCode::NOT_FOUND,
            "not_found_error",
            "not_found",
            "Endpoint not found",
            request_id.as_deref(),
        );
    }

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

    if let Err(reason) = single_content_type(&parts.headers) {
        finalizer.fail(StatusCode::BAD_REQUEST.as_u16(), "invalid_content_type");
        return error_response(
            err_fmt,
            StatusCode::BAD_REQUEST,
            "invalid_request_error",
            "invalid_content_type",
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
            state
                .metrics
                .inc_admission_rejected(AdmissionRejectionReason::BodyBudget);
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
            state
                .metrics
                .inc_malformed_requests(MalformedRequestReason::MultipartFraming);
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
                &state.metrics,
                state.body_budget_timeout,
            )
            .await
            {
                Ok(Some(rw)) => {
                    finalizer.requested_model = Some(rw.rewritten_model);
                    client_sent_prefix |= rw.stripped;
                    if let Some(new_bytes) = rw.rewritten_body {
                        if state
                            .body_budget
                            .update_reserved_bytes(&mut buffered_body.permit, new_bytes.len())
                            .is_err()
                        {
                            state
                                .metrics
                                .inc_admission_rejected(AdmissionRejectionReason::BodyBudget);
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
                        buffered_body.bytes = Bytes::from(new_bytes);
                    }
                }
                Ok(None) => {}
                Err(MultipartOffloadError::Invalid(reason)) => {
                    state
                        .metrics
                        .inc_malformed_requests(MalformedRequestReason::MultipartFraming);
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
                    state
                        .metrics
                        .inc_admission_rejected(AdmissionRejectionReason::RewriteBusy);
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
            &state.metrics,
            state.body_budget_timeout,
        )
        .await
        {
            Ok(JsonOffloadOutcome::Parsed(rw)) => {
                if let Some(m) = rw.stripped_model {
                    finalizer.requested_model = Some(m);
                }
                client_sent_prefix |= rw.client_sent_prefix;
                is_streaming_req = rw.is_streaming;
                finalizer.streaming = is_streaming_req;
                client_requested_include_usage = rw.client_requested_include_usage;
                if let Some(new_bytes) = rw.rewritten_body {
                    if state
                        .body_budget
                        .update_reserved_bytes(&mut buffered_body.permit, new_bytes.len())
                        .is_err()
                    {
                        state
                            .metrics
                            .inc_admission_rejected(AdmissionRejectionReason::BodyBudget);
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
                    buffered_body.bytes = Bytes::from(new_bytes);
                }
            }
            Ok(JsonOffloadOutcome::InvalidJson) => {
                state
                    .metrics
                    .inc_malformed_requests(MalformedRequestReason::JsonInvalid);
            }
            Ok(JsonOffloadOutcome::NotObject) => {}
            Err(()) => {
                state
                    .metrics
                    .inc_admission_rejected(AdmissionRejectionReason::RewriteBusy);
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

    // Preserve RFC 9110 trailer negotiation across the HTTP/1.1 proxy hop while still
    // stripping arbitrary hop-by-hop headers (including Connection-nominated headers).
    let client_accepts_trailers = parts.version == Version::HTTP_2
        || parts.headers.get_all(header::TE).iter().any(|v| {
            v.to_str().is_ok_and(|s| {
                s.split(',')
                    .any(|tok| tok.trim().eq_ignore_ascii_case("trailers"))
            })
        });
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

    if client_accepts_trailers {
        upstream_req_builder = upstream_req_builder.header(header::TE, "trailers");
    }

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

    // HEAD responses carry no body; finalize immediately so Hyper dropping the unused
    // response body never triggers the mid-stream disconnect (499) fallback.
    if is_head {
        drop(resp_body);
        finalizer.emit();
        return build_response(resp_parts.status, out_headers, Body::empty());
    }

    let identity = is_identity_content_encoding(&resp_parts.headers);

    // Path A: 200 OK text/event-stream (identity encoding)
    if resp_parts.status == StatusCode::OK && is_event_stream(&resp_parts.headers) && identity {
        finalizer.streaming = true;
        if let Some(sse_protocol) = route.sse_protocol {
            out_headers.remove(header::CONTENT_LENGTH);
            preserve_response_trailers(
                &mut out_headers,
                &resp_parts.headers,
                client_accepts_trailers,
            );
            let sse_body = SseTransformBody::new(
                resp_body,
                sse_protocol,
                state.config.model_prefix.clone(),
                client_sent_prefix,
                client_requested_include_usage,
                finalizer,
                ActiveStreamGuard::new(Arc::clone(&state.metrics)),
            );
            return build_response(resp_parts.status, out_headers, Body::new(sse_body));
        }
        // Passthrough SSE routes (e.g. image partial_images, audio transcriptions) do not
        // extract token usage or rewrite model prefixes and frequently carry >256 KiB
        // base64 payloads; bypass SseTransformBody's line-length limit and stream verbatim
        // through PassthroughTapBody with TTFT tracking.
        preserve_response_trailers(
            &mut out_headers,
            &resp_parts.headers,
            client_accepts_trailers,
        );
        let tap = PassthroughTapBody::new(
            resp_body,
            finalizer,
            true,
            Some(ActiveStreamGuard::new(Arc::clone(&state.metrics))),
        );
        return build_response(resp_parts.status, out_headers, Body::new(tap));
    }

    // Path B: 200 OK JSON (identity encoding) on routes requiring usage/catalog/prefix inspection
    if resp_parts.status == StatusCode::OK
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

        let declared_resp_len = resp_parts
            .headers
            .get(header::CONTENT_LENGTH)
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.trim().parse::<usize>().ok());

        if declared_resp_len.is_some_and(|n| n > json_buffer_limit) {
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

        if declared_resp_len.is_some_and(|n| n > state.body_budget.limit_bytes()) {
            if fail_closed_catalog {
                state
                    .metrics
                    .inc_admission_rejected(AdmissionRejectionReason::BodyBudget);
                finalizer.fail(
                    StatusCode::SERVICE_UNAVAILABLE.as_u16(),
                    "body_budget_exhausted",
                );
                return error_response(
                    err_fmt,
                    StatusCode::SERVICE_UNAVAILABLE,
                    "server_error",
                    "body_budget_exhausted",
                    "Gateway response body memory budget temporarily exhausted",
                    Some(&request_id),
                );
            }
            state.metrics.inc_parse_fallbacks();
            state
                .metrics
                .inc_admission_rejected(AdmissionRejectionReason::TapBudget);
            let tap = PassthroughTapBody::new(
                resp_body,
                finalizer,
                false,
                Some(ActiveStreamGuard::new(Arc::clone(&state.metrics))),
            );
            return build_response(resp_parts.status, out_headers, Body::new(tap));
        }

        let budget_wait = fail_closed_catalog.then_some(state.body_budget_timeout);
        match read_bounded_or_spill_with_timeouts(
            resp_body,
            json_buffer_limit,
            Some((&state.body_budget, budget_wait)),
            state.response_body_frame_timeout,
            state.response_body_total_timeout,
        )
        .await
        {
            Ok(BufferedOrSpilled::Buffered {
                body: mut bytes,
                trailers,
                mut permit,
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

                if let Some(ref tr) = trailers {
                    out_headers.remove(header::CONTENT_LENGTH);
                    out_headers.remove(header::TRANSFER_ENCODING);
                    // Announce trailer field names so HTTP/1.1 chunked encoding emits them.
                    let trailer_names: Vec<&str> =
                        tr.keys().map(header::HeaderName::as_str).collect();
                    if !trailer_names.is_empty()
                        && let Ok(hv) = HeaderValue::from_str(&trailer_names.join(", "))
                    {
                        out_headers.insert(header::TRAILER, hv);
                    }
                } else if mutated {
                    out_headers.remove(header::TRANSFER_ENCODING);
                    if let Ok(hv) = HeaderValue::from_str(&bytes.len().to_string()) {
                        out_headers.insert(header::CONTENT_LENGTH, hv);
                    }
                }
                if mutated
                    && state
                        .body_budget
                        .update_reserved_bytes(&mut permit, bytes.len())
                        .is_err()
                {
                    state
                        .metrics
                        .inc_admission_rejected(AdmissionRejectionReason::BodyBudget);
                    finalizer.fail(
                        StatusCode::SERVICE_UNAVAILABLE.as_u16(),
                        "body_budget_exhausted",
                    );
                    return error_response(
                        err_fmt,
                        StatusCode::SERVICE_UNAVAILABLE,
                        "server_error",
                        "body_budget_exhausted",
                        "Gateway response body memory budget temporarily exhausted",
                        Some(&request_id),
                    );
                }
                let resp_body = Body::new(PermittedBytesBody {
                    data: bytes,
                    trailers,
                    _permit: permit,
                    finalizer: Some(finalizer),
                    stream_guard: Some(ActiveStreamGuard::new(Arc::clone(&state.metrics))),
                });
                return build_response(resp_parts.status, out_headers, resp_body);
            }
            Ok(BufferedOrSpilled::Spilled {
                body: spilled,
                reason,
            }) => {
                if fail_closed_catalog {
                    drop(spilled);
                    match reason {
                        SpillReason::SizeLimit => {
                            state.metrics.inc_parse_fallbacks();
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
                        SpillReason::BudgetExhausted => {
                            state
                                .metrics
                                .inc_admission_rejected(AdmissionRejectionReason::BodyBudget);
                            finalizer.fail(
                                StatusCode::SERVICE_UNAVAILABLE.as_u16(),
                                "body_budget_exhausted",
                            );
                            return error_response(
                                err_fmt,
                                StatusCode::SERVICE_UNAVAILABLE,
                                "server_error",
                                "body_budget_exhausted",
                                "Gateway response body memory budget temporarily exhausted",
                                Some(&request_id),
                            );
                        }
                    }
                }
                state.metrics.inc_parse_fallbacks();
                if reason == SpillReason::BudgetExhausted {
                    state
                        .metrics
                        .inc_admission_rejected(AdmissionRejectionReason::TapBudget);
                }
                preserve_response_trailers(
                    &mut out_headers,
                    &resp_parts.headers,
                    client_accepts_trailers,
                );
                let tap = PassthroughTapBody::new(
                    spilled,
                    finalizer,
                    false,
                    Some(ActiveStreamGuard::new(Arc::clone(&state.metrics))),
                );
                return build_response(resp_parts.status, out_headers, Body::new(tap));
            }
            Err(ReadBoundedError::Timeout) => {
                finalizer.fail(StatusCode::GATEWAY_TIMEOUT.as_u16(), "upstream_timeout");
                return error_response(
                    err_fmt,
                    StatusCode::GATEWAY_TIMEOUT,
                    "server_error",
                    "upstream_timeout",
                    "Upstream response body read timed out",
                    Some(&request_id),
                );
            }
            Err(ReadBoundedError::Body(err)) => {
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
    preserve_response_trailers(
        &mut out_headers,
        &resp_parts.headers,
        client_accepts_trailers,
    );
    let track_ttft = is_streaming_req && resp_parts.status.is_success();
    let tap = PassthroughTapBody::new(
        resp_body,
        finalizer,
        track_ttft,
        Some(ActiveStreamGuard::new(Arc::clone(&state.metrics))),
    );
    build_response(resp_parts.status, out_headers, Body::new(tap))
}

fn preserve_response_trailers(
    out_headers: &mut HeaderMap,
    upstream_headers: &HeaderMap,
    client_accepts_trailers: bool,
) {
    if !client_accepts_trailers || out_headers.contains_key(header::CONTENT_LENGTH) {
        return;
    }
    let mut connection_tokens: Vec<http::header::HeaderName> = Vec::new();
    for val in upstream_headers.get_all(header::CONNECTION) {
        let Ok(raw) = val.to_str() else {
            continue;
        };
        for tok in raw.split(',').map(str::trim) {
            if let Ok(name) = http::header::HeaderName::from_bytes(tok.as_bytes()) {
                connection_tokens.push(name);
            }
        }
    }
    let mut names: Vec<http::header::HeaderName> = Vec::new();
    for val in upstream_headers.get_all(header::TRAILER) {
        let Ok(raw) = val.to_str() else {
            continue;
        };
        for tok in raw.split(',').map(str::trim) {
            let Ok(name) = http::header::HeaderName::from_bytes(tok.as_bytes()) else {
                continue;
            };
            if is_hop_by_hop_header(name.as_str())
                || is_request_framing_header(name.as_str())
                || connection_tokens.contains(&name)
                || names.contains(&name)
            {
                continue;
            }
            names.push(name);
        }
    }
    if !names.is_empty() {
        let joined = names
            .iter()
            .map(http::header::HeaderName::as_str)
            .collect::<Vec<_>>()
            .join(", ");
        if let Ok(hv) = HeaderValue::from_str(&joined) {
            out_headers.insert(header::TRAILER, hv);
        }
    }
}

fn grpc_unimplemented_encoding_response(message: &str, request_id: Option<&str>) -> Response {
    let mut resp = grpc_error_response(GRPC_STATUS_UNIMPLEMENTED, message, request_id);
    resp.headers_mut().insert(
        HEADER_GRPC_ACCEPT_ENCODING,
        HeaderValue::from_static("identity"),
    );
    resp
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

    // Authenticate before validating the RPC method name so unauthenticated callers
    // cannot enumerate supported methods and always receive UNAUTHENTICATED (16).
    let auth_endpoint = ContinuationRpc::from_method(&method).map_or(
        "/flare.continuations.v1.ContinuationService/*",
        ContinuationRpc::full_path,
    );
    let Some(token) = extract_virtual_key_token(&parts.headers) else {
        state
            .metrics
            .record_request(auth_endpoint, "continuations", "grpc_err", "auth_rejected");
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
            .record_request(auth_endpoint, "continuations", "grpc_err", "auth_rejected");
        return error_response(
            ErrorFormat::Grpc,
            StatusCode::UNAUTHORIZED,
            "authentication_error",
            "invalid_api_key",
            "Invalid, disabled, or revoked virtual API key",
            Some(&request_id),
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

    if let Err(reason) = single_content_type(&parts.headers) {
        finalizer.fail(
            StatusCode::OK.as_u16(),
            format!("grpc_{GRPC_STATUS_INVALID_ARGUMENT}"),
        );
        return grpc_error_response(GRPC_STATUS_INVALID_ARGUMENT, reason, Some(&request_id));
    }

    if let Err(reason) = validate_grpc_identity_encoding(&parts.headers) {
        finalizer.fail(
            StatusCode::OK.as_u16(),
            format!("grpc_{GRPC_STATUS_UNIMPLEMENTED}"),
        );
        return grpc_unimplemented_encoding_response(reason, Some(&request_id));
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
        Body::new(GrpcRequestTapBody::new(
            body,
            rpc,
            Arc::clone(&shared),
            Arc::clone(&state.metrics),
        ))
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
                match validate_unary_grpc_frames(&b.bytes) {
                    Ok(()) => {}
                    Err(RequestTapError::CompressedNotSupported) => {
                        finalizer.fail(
                            StatusCode::OK.as_u16(),
                            format!("grpc_{GRPC_STATUS_UNIMPLEMENTED}"),
                        );
                        return grpc_unimplemented_encoding_response(
                            GRPC_COMPRESSED_NOT_SUPPORTED_MSG,
                            Some(&request_id),
                        );
                    }
                    Err(RequestTapError::MalformedCompressionFlag(flag)) => {
                        state
                            .metrics
                            .inc_malformed_requests(MalformedRequestReason::ProtoInvalid);
                        finalizer.fail(
                            StatusCode::OK.as_u16(),
                            format!("grpc_{GRPC_STATUS_INVALID_ARGUMENT}"),
                        );
                        return grpc_error_response(
                            GRPC_STATUS_INVALID_ARGUMENT,
                            &format!("malformed gRPC compression flag ({flag})"),
                            Some(&request_id),
                        );
                    }
                    Err(RequestTapError::Oversized { .. }) => {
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
                }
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
                state
                    .metrics
                    .inc_admission_rejected(AdmissionRejectionReason::BodyBudget);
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
            if shared
                .rejected_compressed
                .load(std::sync::atomic::Ordering::Acquire)
            {
                finalizer.fail(
                    StatusCode::OK.as_u16(),
                    format!("grpc_{GRPC_STATUS_UNIMPLEMENTED}"),
                );
                return grpc_unimplemented_encoding_response(
                    GRPC_COMPRESSED_NOT_SUPPORTED_MSG,
                    Some(&request_id),
                );
            }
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
        state.body_budget.clone(),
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
/// auto-detection, a global connection cap (`max_connections`), and bounded graceful
/// shutdown draining.
///
/// On shutdown, waits up to `shutdown_grace` for active connections to finish, then
/// aborts and awaits all remaining connection tasks so every `RequestLogFinalizer`
/// `Drop` runs before the caller calls `GatewayStore::shutdown()`.
pub async fn serve_proxy_listener<F>(
    listener: TcpListener,
    router: Router,
    max_connections: usize,
    metrics: Arc<GatewayMetrics>,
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

    let conn_limit = max_connections.max(1);
    let conn_permits = Arc::new(Semaphore::new(conn_limit));
    let mut last_limit_warn: Option<Instant> = None;
    let mut suppressed_limit_warns: u64 = 0;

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
                let Ok(conn_permit) = Arc::clone(&conn_permits).try_acquire_owned() else {
                    drop(stream);
                    metrics.inc_admission_rejected(AdmissionRejectionReason::ConnectionLimit);
                    let now = Instant::now();
                    let should_warn = last_limit_warn
                        .is_none_or(|prev| now.duration_since(prev) >= CONNECTION_LIMIT_WARN_INTERVAL);
                    if should_warn {
                        tracing::warn!(
                            max_connections = conn_limit,
                            suppressed_since_last = suppressed_limit_warns,
                            "gateway proxy connection limit reached; dropping excess connection"
                        );
                        last_limit_warn = Some(now);
                        suppressed_limit_warns = 0;
                    } else {
                        suppressed_limit_warns = suppressed_limit_warns.saturating_add(1);
                    }
                    continue;
                };
                let _ = stream.set_nodelay(true);
                let io = TokioIo::new(stream);
                let svc = TowerToHyperService::new(router.clone());
                let conn = builder.serve_connection_with_upgrades(io, svc).into_owned();
                let watched = graceful.watch(conn);
                let conn_guard = ActiveConnectionGuard::new(Arc::clone(&metrics));
                conn_tasks.spawn(async move {
                    let _permit = conn_permit;
                    let _guard = conn_guard;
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
        assert_eq!(
            classify_http_route("/v1/audio/speech").media_kind,
            Some("audio_speech")
        );
        assert_eq!(
            classify_http_route("/v1/audio/transcriptions").endpoint,
            "/v1/audio/transcriptions"
        );
        assert_eq!(
            classify_http_route("/v1/audio/transcriptions").media_kind,
            Some("audio_transcription")
        );
        assert_eq!(
            classify_http_route("/v1/audio/translations").endpoint,
            "/v1/audio/translations"
        );
        assert_eq!(
            classify_http_route("/v1/audio/translations").media_kind,
            Some("audio_transcription")
        );
        assert_eq!(
            classify_http_route("/v1/images/generations").media_kind,
            Some("image")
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
        let metrics = Arc::new(GatewayMetrics::new());
        let budget = BodyBudget::new(4 * 1024 * 1024, Arc::clone(&metrics));

        // 1. Single-frame body returns the exact backing buffer without copying.
        let payload = Bytes::from(vec![b'x'; 256]);
        let ptr = payload.as_ptr();
        let out = read_body_limited_with_timeouts(
            Body::from(payload),
            1024,
            None,
            &budget,
            Duration::from_secs(1),
            Duration::from_secs(5),
            Duration::from_secs(5),
        )
        .await
        .expect("single-frame body");
        assert_eq!(out.bytes.len(), 256);
        assert_eq!(out.bytes.as_ptr(), ptr);
        assert_eq!(metrics.body_budget_used_bytes(), 256);
        drop(out);
        assert_eq!(metrics.body_budget_used_bytes(), 0);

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
            Duration::from_secs(1),
            Duration::from_millis(200),
            Duration::from_millis(60),
        )
        .await
        .err();
        trickle_task.abort();
        assert_eq!(total_err, Some(ReadBodyError::Timeout));
        assert_eq!(metrics.body_budget_used_bytes(), 0);
    }

    #[tokio::test]
    async fn body_budget_semaphore_rejects_when_exhausted_and_releases_on_drop() {
        // 2 permits = 128 KiB total budget.
        let metrics = Arc::new(GatewayMetrics::new());
        let budget = BodyBudget::new(128 * 1024, Arc::clone(&metrics));
        assert_eq!(metrics.body_budget_limit_bytes(), 128 * 1024);

        let held = read_body_limited_with_timeouts(
            Body::from(Bytes::from(vec![b'a'; 128 * 1024])),
            256 * 1024,
            Some(128 * 1024),
            &budget,
            Duration::from_millis(50),
            Duration::from_secs(5),
            Duration::from_secs(5),
        )
        .await
        .expect("first body within budget");
        assert_eq!(budget.available_permits(), 0);
        assert_eq!(metrics.body_budget_used_bytes(), 128 * 1024);

        // Concurrent second body fails cleanly with BudgetExhausted after bounded wait.
        let err = read_body_limited_with_timeouts(
            Body::from(Bytes::from(vec![b'b'; 1024])),
            256 * 1024,
            Some(1024),
            &budget,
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
        assert_eq!(metrics.body_budget_used_bytes(), 0);
        let ok2 = read_body_limited_with_timeouts(
            Body::from(Bytes::from(vec![b'c'; 64 * 1024])),
            256 * 1024,
            None,
            &budget,
            Duration::from_millis(50),
            Duration::from_secs(5),
            Duration::from_secs(5),
        )
        .await
        .expect("second body succeeds once permits released");
        assert_eq!(ok2.bytes.len(), 64 * 1024);
        assert_eq!(metrics.body_budget_used_bytes(), 64 * 1024);
        drop(ok2);
        assert_eq!(metrics.body_budget_used_bytes(), 0);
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

    #[tokio::test]
    async fn permitted_bytes_body_slices_64kib_finalizes_on_eos_and_logs_499_on_early_drop() {
        use crate::store::{CreateKeyInput, GatewayStore, RequestLogFilter};
        use std::sync::atomic::{AtomicU64, Ordering};

        static N: AtomicU64 = AtomicU64::new(0);
        let dir = std::env::temp_dir().join(format!(
            "chaldea-gw-pbb-{}-{}",
            std::process::id(),
            N.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let store = GatewayStore::open(&dir).unwrap();
        let key = store
            .admin()
            .create_key(CreateKeyInput {
                name: "pbb-key".to_owned(),
                notes: None,
            })
            .await
            .unwrap();
        let metrics = Arc::new(GatewayMetrics::new());

        let make_fin = |req_id: &str| {
            RequestLogFinalizer::new(
                req_id.to_owned(),
                now_unix_ms(),
                Instant::now(),
                key.key.id.clone(),
                "pbb-key".to_owned(),
                "/v1/chat/completions",
                "openai",
                None,
                store.logs().clone(),
                Arc::clone(&metrics),
            )
        };

        // 1. 192 KiB payload slices into 64 KiB chunks; early drop after chunk 1 logs 499.
        let mut early = PermittedBytesBody {
            data: Bytes::from(vec![b'a'; 3 * BUFFERED_RESPONSE_CHUNK_BYTES]),
            trailers: None,
            _permit: None,
            finalizer: Some(make_fin("req_pbb_early")),
            stream_guard: Some(ActiveStreamGuard::new(Arc::clone(&metrics))),
        };
        assert_eq!(metrics.active_streams(), 1);
        let f1 = early.frame().await.unwrap().unwrap().into_data().unwrap();
        assert_eq!(f1.len(), BUFFERED_RESPONSE_CHUNK_BYTES);
        assert!(!early.is_end_stream());
        assert_eq!(metrics.active_streams(), 1);
        drop(early);
        assert_eq!(metrics.active_streams(), 0);

        // 2. 192 KiB payload with trailers does not finalize until trailers frame is yielded.
        let mut tr = HeaderMap::new();
        tr.insert("x-digest", HeaderValue::from_static("ok"));
        let mut with_tr = PermittedBytesBody {
            data: Bytes::from(vec![b'b'; 3 * BUFFERED_RESPONSE_CHUNK_BYTES]),
            trailers: Some(tr),
            _permit: None,
            finalizer: Some(make_fin("req_pbb_trailers")),
            stream_guard: Some(ActiveStreamGuard::new(Arc::clone(&metrics))),
        };
        assert_eq!(metrics.active_streams(), 1);
        for _ in 0..3 {
            let chunk = with_tr.frame().await.unwrap().unwrap().into_data().unwrap();
            assert_eq!(chunk.len(), BUFFERED_RESPONSE_CHUNK_BYTES);
            assert!(!with_tr.is_end_stream());
            assert_eq!(metrics.active_streams(), 1);
        }
        let tr_frame = with_tr.frame().await.unwrap().unwrap();
        assert!(tr_frame.is_trailers());
        assert!(with_tr.is_end_stream());
        assert_eq!(metrics.active_streams(), 0);
        drop(with_tr);

        // 3. Empty buffered payload dropped without polling finalizes cleanly with 200.
        let empty = PermittedBytesBody {
            data: Bytes::new(),
            trailers: None,
            _permit: None,
            finalizer: Some(make_fin("req_pbb_empty")),
            stream_guard: Some(ActiveStreamGuard::new(Arc::clone(&metrics))),
        };
        assert!(empty.is_end_stream());
        assert_eq!(metrics.active_streams(), 1);
        drop(empty);
        assert_eq!(metrics.active_streams(), 0);

        store.logs().flush().await.unwrap();
        let page = store
            .read_pool()
            .query_requests(RequestLogFilter::default())
            .await
            .unwrap();
        assert_eq!(page.items.len(), 3);

        let r_early = page
            .items
            .iter()
            .find(|r| r.request_id == "req_pbb_early")
            .unwrap();
        assert_eq!(r_early.status, 499);
        assert_eq!(r_early.error_code.as_deref(), Some("client_disconnected"));
        assert_eq!(r_early.bytes_out, BUFFERED_RESPONSE_CHUNK_BYTES as u64);

        let r_tr = page
            .items
            .iter()
            .find(|r| r.request_id == "req_pbb_trailers")
            .unwrap();
        assert_eq!(r_tr.status, 200);
        assert_eq!(r_tr.error_code, None);
        assert_eq!(r_tr.bytes_out, (3 * BUFFERED_RESPONSE_CHUNK_BYTES) as u64);

        let r_empty = page
            .items
            .iter()
            .find(|r| r.request_id == "req_pbb_empty")
            .unwrap();
        assert_eq!(r_empty.status, 200);
        assert_eq!(r_empty.error_code, None);
        assert_eq!(r_empty.bytes_out, 0);

        store.shutdown().await.unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }
}
