//! `:3001` dual HTTP/1.1 + HTTP/2 (`h2c`) inference proxy router, request/response
//! sanitization, model-ID prefixing integration, and graceful connection draining.

use std::net::SocketAddr;
use std::pin::pin;
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::Router;
use axum::body::{Body, Bytes};
use axum::extract::{DefaultBodyLimit, Request, State};
use axum::http::{HeaderMap, HeaderValue, Method, StatusCode, Version, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{any, get, post};
use chaldea_prism::grpc::{
    ContinuationRpc, GRPC_CONTINUATIONS_PREFIX, GRPC_STATUS_RESOURCE_EXHAUSTED,
    GRPC_STATUS_UNAVAILABLE, GRPC_STATUS_UNIMPLEMENTED,
};
use chaldea_prism::headers::{
    HEADER_CHALDEA_GROUP, HEADER_CHALDEA_MODEL, HEADER_CHALDEA_REQUEST_ID,
    is_browser_origin_header, is_hop_by_hop_header, is_request_framing_header,
};
use chaldea_prism::multipart::{
    extract_multipart_boundary, is_multipart_form_data, rewrite_multipart_model_prefix,
    strip_model_prefix,
};
use http_body_util::BodyExt;
use hyper_util::rt::{TokioExecutor, TokioIo, TokioTimer};
use hyper_util::server::conn::auto::Builder as AutoServerBuilder;
use hyper_util::server::graceful::GracefulShutdown;
use hyper_util::service::TowerToHyperService;
use ring::rand::{SecureRandom, SystemRandom};
use serde_json::{Value, json};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinSet;

use crate::auth::{
    ErrorFormat, error_response, extract_virtual_key_token, grpc_error_response,
    verify_bearer_token,
};
use crate::config::GatewayConfig;
use crate::metrics::GatewayMetrics;
use crate::prefix::{
    CatalogRewriteKind, echo_prefix_in_json_response, percent_decode_utf8, rewrite_catalog_json,
    rewrite_json_request, rewrite_model_path_id, rewrite_query_model_param,
};
use crate::store::{KeyVerifier, LogHandle};
use crate::tap::{
    ActiveStreamGuard, BufferedOrSpilled, ExtractedUsage, GrpcRequestTapBody, GrpcStreamShared,
    GrpcTapBody, MAX_GRPC_FRAME_BYTES, MAX_JSON_BUFFER_BYTES, PassthroughTapBody,
    RequestLogFinalizer, SseProtocol, SseTransformBody, extract_grpc_status,
    extract_json_usage_and_model, now_unix_ms, read_bounded_or_spill,
};
use crate::upstream::{UPSTREAM_HTTP1_HEADER_TIMEOUT, UpstreamClients};

const HTTP1_HEADER_READ_TIMEOUT: Duration = Duration::from_secs(30);
const HTTP2_MAX_CONCURRENT_STREAMS: u32 = 256;
const HTTP2_MAX_HEADER_LIST_SIZE: u32 = 64 * 1024;
const HTTP2_KEEPALIVE_INTERVAL: Duration = Duration::from_secs(30);

/// Shared immutable state for the `:3001` inference proxy router.
pub struct ProxyState {
    pub config: Arc<GatewayConfig>,
    pub verifier: KeyVerifier,
    pub logs: LogHandle,
    pub upstream: Arc<UpstreamClients>,
    pub metrics: Arc<GatewayMetrics>,
    pub started_at: Instant,
    rng: SystemRandom,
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
        Self {
            config,
            verifier,
            logs,
            upstream,
            metrics,
            started_at,
            rng: SystemRandom::new(),
        }
    }

    pub fn mint_request_id(&self) -> String {
        let mut raw = [0u8; 8];
        let _ = self.rng.fill(&mut raw);
        let mut hex = String::with_capacity(16);
        const HEX: &[u8; 16] = b"0123456789abcdef";
        for b in raw {
            hex.push(HEX[(b >> 4) as usize] as char);
            hex.push(HEX[(b & 0x0f) as usize] as char);
        }
        format!("req_{}_{}", now_unix_ms(), hex)
    }
}

/// Build the strict `:3001` inference listener Axum router.
///
/// Serves ONLY `/health`, `/metrics` (when configured), `/v1/*`, `/models*`,
/// `/model/info`, `/tokenize`, `/v1/tokenize`, and `/flare.continuations.v1.ContinuationService/*`.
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
        .route("/v1/{*path}", any(handle_http_proxy))
        .route(
            "/flare.continuations.v1.ContinuationService/{method}",
            post(handle_grpc_proxy),
        )
        .fallback(handle_not_found)
        .layer(DefaultBodyLimit::disable())
        .with_state(state)
}

async fn handle_health(State(state): State<Arc<ProxyState>>) -> Response {
    let body = json!({
        "status": "ok",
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

async fn handle_not_found(State(state): State<Arc<ProxyState>>) -> Response {
    state
        .metrics
        .record_request("/not_found", "other", "4xx", "not_found");
    error_response(
        ErrorFormat::OpenAi,
        StatusCode::NOT_FOUND,
        "not_found_error",
        "not_found",
        "Endpoint not found",
        None,
    )
}

#[derive(Debug, Clone)]
struct HttpRouteMeta {
    endpoint: &'static str,
    protocol: &'static str,
    media_kind: Option<&'static str>,
    catalog_kind: Option<CatalogRewriteKind>,
    sse_protocol: SseProtocol,
    inject_chat_stream_usage: bool,
    inspect_json_response: bool,
    strip_accept_encoding: bool,
    /// When `Some`, overrides the upstream path (e.g. `/v1/tokenize` -> `/tokenize`,
    /// or trailing-slash / model-prefix rewritten path).
    upstream_path_override: Option<String>,
    /// Model ID path rewrite metadata when path is `/v1/models/{*id}` or `/models/{*id}`.
    model_path_prefix_base: Option<&'static str>,
}

fn classify_http_route(path: &str) -> HttpRouteMeta {
    match path {
        "/v1/models" | "/v1/models/" => HttpRouteMeta {
            endpoint: "/v1/models",
            protocol: "openai",
            media_kind: None,
            catalog_kind: Some(CatalogRewriteKind::ModelsList),
            sse_protocol: SseProtocol::Generic,
            inject_chat_stream_usage: false,
            inspect_json_response: true,
            strip_accept_encoding: true,
            upstream_path_override: Some("/v1/models".to_owned()),
            model_path_prefix_base: None,
        },
        "/models" | "/models/" => HttpRouteMeta {
            endpoint: "/models",
            protocol: "openai",
            media_kind: None,
            catalog_kind: Some(CatalogRewriteKind::ModelsList),
            sse_protocol: SseProtocol::Generic,
            inject_chat_stream_usage: false,
            inspect_json_response: true,
            strip_accept_encoding: true,
            upstream_path_override: Some("/models".to_owned()),
            model_path_prefix_base: None,
        },
        "/v1/model/info" => HttpRouteMeta {
            endpoint: "/v1/model/info",
            protocol: "openai",
            media_kind: None,
            catalog_kind: Some(CatalogRewriteKind::ModelInfo),
            sse_protocol: SseProtocol::Generic,
            inject_chat_stream_usage: false,
            inspect_json_response: true,
            strip_accept_encoding: true,
            upstream_path_override: None,
            model_path_prefix_base: None,
        },
        "/model/info" => HttpRouteMeta {
            endpoint: "/model/info",
            protocol: "openai",
            media_kind: None,
            catalog_kind: Some(CatalogRewriteKind::ModelInfo),
            sse_protocol: SseProtocol::Generic,
            inject_chat_stream_usage: false,
            inspect_json_response: true,
            strip_accept_encoding: true,
            upstream_path_override: None,
            model_path_prefix_base: None,
        },
        "/tokenize" | "/v1/tokenize" => HttpRouteMeta {
            endpoint: "/tokenize",
            protocol: "tokenize",
            media_kind: None,
            catalog_kind: None,
            sse_protocol: SseProtocol::Generic,
            inject_chat_stream_usage: false,
            inspect_json_response: true,
            strip_accept_encoding: true,
            upstream_path_override: Some("/tokenize".to_owned()),
            model_path_prefix_base: None,
        },
        "/v1/chat/completions" => HttpRouteMeta {
            endpoint: "/v1/chat/completions",
            protocol: "openai",
            media_kind: None,
            catalog_kind: None,
            sse_protocol: SseProtocol::OpenAiChat,
            inject_chat_stream_usage: true,
            inspect_json_response: true,
            strip_accept_encoding: true,
            upstream_path_override: None,
            model_path_prefix_base: None,
        },
        "/v1/completions" => HttpRouteMeta {
            endpoint: "/v1/completions",
            protocol: "openai",
            media_kind: None,
            catalog_kind: None,
            sse_protocol: SseProtocol::OpenAiCompletions,
            inject_chat_stream_usage: false,
            inspect_json_response: true,
            strip_accept_encoding: true,
            upstream_path_override: None,
            model_path_prefix_base: None,
        },
        "/v1/embeddings" => HttpRouteMeta {
            endpoint: "/v1/embeddings",
            protocol: "openai",
            media_kind: None,
            catalog_kind: None,
            sse_protocol: SseProtocol::Generic,
            inject_chat_stream_usage: false,
            inspect_json_response: true,
            strip_accept_encoding: true,
            upstream_path_override: None,
            model_path_prefix_base: None,
        },
        "/v1/responses" => HttpRouteMeta {
            endpoint: "/v1/responses",
            protocol: "responses",
            media_kind: None,
            catalog_kind: None,
            sse_protocol: SseProtocol::OpenAiResponses,
            inject_chat_stream_usage: false,
            inspect_json_response: true,
            strip_accept_encoding: true,
            upstream_path_override: None,
            model_path_prefix_base: None,
        },
        "/v1/messages" => HttpRouteMeta {
            endpoint: "/v1/messages",
            protocol: "anthropic",
            media_kind: None,
            catalog_kind: None,
            sse_protocol: SseProtocol::AnthropicMessages,
            inject_chat_stream_usage: false,
            inspect_json_response: true,
            strip_accept_encoding: true,
            upstream_path_override: None,
            model_path_prefix_base: None,
        },
        "/v1/messages/count_tokens" => HttpRouteMeta {
            endpoint: "/v1/messages/count_tokens",
            protocol: "anthropic",
            media_kind: None,
            catalog_kind: None,
            sse_protocol: SseProtocol::Generic,
            inject_chat_stream_usage: false,
            inspect_json_response: true,
            strip_accept_encoding: true,
            upstream_path_override: None,
            model_path_prefix_base: None,
        },
        "/v1/images/generations" => HttpRouteMeta {
            endpoint: "/v1/images/generations",
            protocol: "media",
            media_kind: Some("image"),
            catalog_kind: None,
            sse_protocol: SseProtocol::Generic,
            inject_chat_stream_usage: false,
            inspect_json_response: true,
            strip_accept_encoding: true,
            upstream_path_override: None,
            model_path_prefix_base: None,
        },
        "/v1/images/edits" => HttpRouteMeta {
            endpoint: "/v1/images/edits",
            protocol: "media",
            media_kind: Some("image"),
            catalog_kind: None,
            sse_protocol: SseProtocol::Generic,
            inject_chat_stream_usage: false,
            inspect_json_response: true,
            strip_accept_encoding: true,
            upstream_path_override: None,
            model_path_prefix_base: None,
        },
        "/v1/images/variations" => HttpRouteMeta {
            endpoint: "/v1/images/variations",
            protocol: "media",
            media_kind: Some("image"),
            catalog_kind: None,
            sse_protocol: SseProtocol::Generic,
            inject_chat_stream_usage: false,
            inspect_json_response: true,
            strip_accept_encoding: true,
            upstream_path_override: None,
            model_path_prefix_base: None,
        },
        "/v1/videos" | "/v1/videos/" => HttpRouteMeta {
            endpoint: "/v1/videos",
            protocol: "media",
            media_kind: Some("video"),
            catalog_kind: None,
            sse_protocol: SseProtocol::Generic,
            inject_chat_stream_usage: false,
            inspect_json_response: true,
            strip_accept_encoding: true,
            upstream_path_override: Some("/v1/videos".to_owned()),
            model_path_prefix_base: None,
        },
        "/v1/audio/speech" => HttpRouteMeta {
            endpoint: "/v1/audio/speech",
            protocol: "media",
            media_kind: Some("audio_speech"),
            catalog_kind: None,
            sse_protocol: SseProtocol::Generic,
            inject_chat_stream_usage: false,
            inspect_json_response: false,
            strip_accept_encoding: false,
            upstream_path_override: None,
            model_path_prefix_base: None,
        },
        "/v1/audio/transcriptions" => HttpRouteMeta {
            endpoint: "/v1/audio/transcriptions",
            protocol: "media",
            media_kind: Some("audio_speech"),
            catalog_kind: None,
            sse_protocol: SseProtocol::Generic,
            inject_chat_stream_usage: false,
            inspect_json_response: true,
            strip_accept_encoding: true,
            upstream_path_override: None,
            model_path_prefix_base: None,
        },
        "/v1/audio/translations" => HttpRouteMeta {
            endpoint: "/v1/audio/translations",
            protocol: "media",
            media_kind: Some("audio_speech"),
            catalog_kind: None,
            sse_protocol: SseProtocol::Generic,
            inject_chat_stream_usage: false,
            inspect_json_response: true,
            strip_accept_encoding: true,
            upstream_path_override: None,
            model_path_prefix_base: None,
        },
        "/v1/audio/voices" | "/v1/audio/voices/" => HttpRouteMeta {
            endpoint: "/v1/audio/voices",
            protocol: "media",
            media_kind: Some("audio_voice"),
            catalog_kind: None,
            sse_protocol: SseProtocol::Generic,
            inject_chat_stream_usage: false,
            inspect_json_response: true,
            strip_accept_encoding: true,
            upstream_path_override: Some("/v1/audio/voices".to_owned()),
            model_path_prefix_base: None,
        },
        _ => {
            if path.starts_with("/v1/models/") {
                HttpRouteMeta {
                    endpoint: "/v1/models/{id}",
                    protocol: "openai",
                    media_kind: None,
                    catalog_kind: Some(CatalogRewriteKind::ModelRetrieve),
                    sse_protocol: SseProtocol::Generic,
                    inject_chat_stream_usage: false,
                    inspect_json_response: true,
                    strip_accept_encoding: true,
                    upstream_path_override: None,
                    model_path_prefix_base: Some("/v1/models/"),
                }
            } else if path.starts_with("/models/") {
                HttpRouteMeta {
                    endpoint: "/models/{id}",
                    protocol: "openai",
                    media_kind: None,
                    catalog_kind: Some(CatalogRewriteKind::ModelRetrieve),
                    sse_protocol: SseProtocol::Generic,
                    inject_chat_stream_usage: false,
                    inspect_json_response: true,
                    strip_accept_encoding: true,
                    upstream_path_override: None,
                    model_path_prefix_base: Some("/models/"),
                }
            } else if let Some(rest) = path.strip_prefix("/v1/videos/") {
                if rest.ends_with("/content")
                    && !rest.strip_suffix("/content").unwrap_or("").is_empty()
                {
                    HttpRouteMeta {
                        endpoint: "/v1/videos/{id}/content",
                        protocol: "media",
                        media_kind: Some("video"),
                        catalog_kind: None,
                        sse_protocol: SseProtocol::Generic,
                        inject_chat_stream_usage: false,
                        inspect_json_response: false,
                        strip_accept_encoding: false,
                        upstream_path_override: None,
                        model_path_prefix_base: None,
                    }
                } else {
                    HttpRouteMeta {
                        endpoint: "/v1/videos/{id}",
                        protocol: "media",
                        media_kind: Some("video"),
                        catalog_kind: None,
                        sse_protocol: SseProtocol::Generic,
                        inject_chat_stream_usage: false,
                        inspect_json_response: true,
                        strip_accept_encoding: true,
                        upstream_path_override: None,
                        model_path_prefix_base: None,
                    }
                }
            } else if path.starts_with("/v1/responses/") {
                HttpRouteMeta {
                    endpoint: "/v1/responses/{id}",
                    protocol: "responses",
                    media_kind: None,
                    catalog_kind: None,
                    sse_protocol: SseProtocol::OpenAiResponses,
                    inject_chat_stream_usage: false,
                    inspect_json_response: true,
                    strip_accept_encoding: true,
                    upstream_path_override: None,
                    model_path_prefix_base: None,
                }
            } else if path.starts_with("/v1/audio/voices/") {
                HttpRouteMeta {
                    endpoint: "/v1/audio/voices/{id}",
                    protocol: "media",
                    media_kind: Some("audio_voice"),
                    catalog_kind: None,
                    sse_protocol: SseProtocol::Generic,
                    inject_chat_stream_usage: false,
                    inspect_json_response: true,
                    strip_accept_encoding: true,
                    upstream_path_override: None,
                    model_path_prefix_base: None,
                }
            } else if path.starts_with("/v1/messages/") {
                HttpRouteMeta {
                    endpoint: "/v1/*",
                    protocol: "anthropic",
                    media_kind: None,
                    catalog_kind: None,
                    sse_protocol: SseProtocol::AnthropicMessages,
                    inject_chat_stream_usage: false,
                    inspect_json_response: true,
                    strip_accept_encoding: true,
                    upstream_path_override: None,
                    model_path_prefix_base: None,
                }
            } else {
                HttpRouteMeta {
                    endpoint: "/v1/*",
                    protocol: "openai",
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
        }
    }
}

enum ReadBodyError {
    TooLarge,
    ReadFailed(String),
}

async fn read_body_limited(mut body: Body, max_bytes: usize) -> Result<Bytes, ReadBodyError> {
    let mut buf = Vec::new();
    while let Some(frame_res) = body.frame().await {
        let frame = frame_res.map_err(|e| ReadBodyError::ReadFailed(e.to_string()))?;
        if let Ok(data) = frame.into_data() {
            if buf.len().saturating_add(data.len()) > max_bytes {
                return Err(ReadBodyError::TooLarge);
            }
            buf.extend_from_slice(&data);
        }
    }
    Ok(Bytes::from(buf))
}

fn is_identity_content_encoding(headers: &HeaderMap) -> bool {
    match headers
        .get(header::CONTENT_ENCODING)
        .and_then(|v| v.to_str().ok())
    {
        None => true,
        Some(raw) => {
            let trimmed = raw.trim();
            trimmed.is_empty() || trimmed.eq_ignore_ascii_case("identity")
        }
    }
}

fn is_event_stream(headers: &HeaderMap) -> bool {
    headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .and_then(|ct| ct.split(';').next())
        .is_some_and(|mime| mime.trim().eq_ignore_ascii_case("text/event-stream"))
}

fn is_json_content_type(headers: &HeaderMap) -> bool {
    headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .and_then(|ct| ct.split(';').next())
        .is_some_and(|mime| {
            let m = mime.trim();
            m.eq_ignore_ascii_case("application/json") || m.to_ascii_lowercase().ends_with("+json")
        })
}

fn is_stripped_http_request_header(name: &str, strip_accept_encoding: bool) -> bool {
    is_hop_by_hop_header(name)
        || is_request_framing_header(name)
        || is_browser_origin_header(name)
        || name.eq_ignore_ascii_case("authorization")
        || name.eq_ignore_ascii_case("x-api-key")
        || name.eq_ignore_ascii_case("cookie")
        || name.eq_ignore_ascii_case(HEADER_CHALDEA_MODEL)
        || name.eq_ignore_ascii_case(HEADER_CHALDEA_REQUEST_ID)
        || (strip_accept_encoding && name.eq_ignore_ascii_case("accept-encoding"))
}

fn is_stripped_grpc_request_header(name: &str) -> bool {
    is_hop_by_hop_header(name)
        || is_request_framing_header(name)
        || is_browser_origin_header(name)
        || name.eq_ignore_ascii_case("authorization")
        || name.eq_ignore_ascii_case("x-api-key")
        || name.eq_ignore_ascii_case("cookie")
        || name.eq_ignore_ascii_case("grpc-accept-encoding")
        || name.eq_ignore_ascii_case(HEADER_CHALDEA_MODEL)
        || name.eq_ignore_ascii_case(HEADER_CHALDEA_REQUEST_ID)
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

async fn handle_http_proxy(State(state): State<Arc<ProxyState>>, req: Request) -> Response {
    let started_at_ms = now_unix_ms();
    let started_instant = Instant::now();
    let (parts, body) = req.into_parts();
    let path = parts.uri.path().to_owned();
    let route = classify_http_route(&path);
    let err_fmt = ErrorFormat::for_path(&path);
    let request_id = state.mint_request_id();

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

    if let Err(reason) = validate_proxy_request_path(&path) {
        let mut fin = RequestLogFinalizer {
            request_id: request_id.clone(),
            cluster_id: "default".to_owned(),
            started_at_ms,
            started_instant,
            key_id: verified.id,
            key_name_snapshot: Some(verified.name),
            endpoint: route.endpoint.to_owned(),
            protocol: route.protocol.to_owned(),
            requested_model: None,
            served_model: None,
            chaldea_group: None,
            streaming: false,
            status: StatusCode::BAD_REQUEST.as_u16(),
            error_code: Some("invalid_path".to_owned()),
            ttft_ms: None,
            usage: ExtractedUsage::default(),
            bytes_in: 0,
            bytes_out: 0,
            media_kind: route.media_kind.map(str::to_owned),
            media_meta_json: None,
            logs: state.logs.clone(),
            metrics: Arc::clone(&state.metrics),
            emitted: false,
        };
        fin.emit();
        return error_response(
            err_fmt,
            StatusCode::BAD_REQUEST,
            "invalid_request_error",
            "invalid_path",
            reason,
            Some(&request_id),
        );
    }

    if let Some(declared_len) = parts
        .headers
        .get(header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.trim().parse::<u64>().ok())
        && declared_len > state.config.max_body_bytes as u64
    {
        let mut fin = RequestLogFinalizer {
            request_id: request_id.clone(),
            cluster_id: "default".to_owned(),
            started_at_ms,
            started_instant,
            key_id: verified.id,
            key_name_snapshot: Some(verified.name),
            endpoint: route.endpoint.to_owned(),
            protocol: route.protocol.to_owned(),
            requested_model: None,
            served_model: None,
            chaldea_group: None,
            streaming: false,
            status: StatusCode::PAYLOAD_TOO_LARGE.as_u16(),
            error_code: Some("payload_too_large".to_owned()),
            ttft_ms: None,
            usage: ExtractedUsage::default(),
            bytes_in: 0,
            bytes_out: 0,
            media_kind: route.media_kind.map(str::to_owned),
            media_meta_json: None,
            logs: state.logs.clone(),
            metrics: Arc::clone(&state.metrics),
            emitted: false,
        };
        fin.emit();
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

    let raw_body = match read_body_limited(body, state.config.max_body_bytes).await {
        Ok(b) => b,
        Err(ReadBodyError::TooLarge) => {
            let mut fin = RequestLogFinalizer {
                request_id: request_id.clone(),
                cluster_id: "default".to_owned(),
                started_at_ms,
                started_instant,
                key_id: verified.id,
                key_name_snapshot: Some(verified.name),
                endpoint: route.endpoint.to_owned(),
                protocol: route.protocol.to_owned(),
                requested_model: None,
                served_model: None,
                chaldea_group: None,
                streaming: false,
                status: StatusCode::PAYLOAD_TOO_LARGE.as_u16(),
                error_code: Some("payload_too_large".to_owned()),
                ttft_ms: None,
                usage: ExtractedUsage::default(),
                bytes_in: state.config.max_body_bytes as u64,
                bytes_out: 0,
                media_kind: route.media_kind.map(str::to_owned),
                media_meta_json: None,
                logs: state.logs.clone(),
                metrics: Arc::clone(&state.metrics),
                emitted: false,
            };
            fin.emit();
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
        Err(ReadBodyError::ReadFailed(msg)) => {
            let mut fin = RequestLogFinalizer {
                request_id: request_id.clone(),
                cluster_id: "default".to_owned(),
                started_at_ms,
                started_instant,
                key_id: verified.id,
                key_name_snapshot: Some(verified.name),
                endpoint: route.endpoint.to_owned(),
                protocol: route.protocol.to_owned(),
                requested_model: None,
                served_model: None,
                chaldea_group: None,
                streaming: false,
                status: StatusCode::BAD_REQUEST.as_u16(),
                error_code: Some("body_read_error".to_owned()),
                ttft_ms: None,
                usage: ExtractedUsage::default(),
                bytes_in: 0,
                bytes_out: 0,
                media_kind: route.media_kind.map(str::to_owned),
                media_meta_json: None,
                logs: state.logs.clone(),
                metrics: Arc::clone(&state.metrics),
                emitted: false,
            };
            fin.emit();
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

    let bytes_in = raw_body.len() as u64;
    let prefix = &state.config.model_prefix;

    let mut requested_model: Option<String> = None;
    let mut client_sent_prefix = false;
    let mut is_streaming_req = false;
    let mut client_requested_include_usage = false;

    // 1. Model path rewriting on GET /v1/models/{*id} and GET /models/{*id}.
    let mut upstream_path = route
        .upstream_path_override
        .clone()
        .unwrap_or_else(|| path.clone());
    if let Some(base) = route.model_path_prefix_base
        && let Some(raw_tail) = path.strip_prefix(base)
    {
        match rewrite_model_path_id(raw_tail, prefix) {
            Ok(rw) => {
                requested_model = Some(rw.stripped_model);
                client_sent_prefix |= rw.client_sent_prefix;
                upstream_path = format!("{base}{}", rw.encoded_upstream_path_tail);
            }
            Err(reason) => {
                let mut fin = RequestLogFinalizer {
                    request_id: request_id.clone(),
                    cluster_id: "default".to_owned(),
                    started_at_ms,
                    started_instant,
                    key_id: verified.id,
                    key_name_snapshot: Some(verified.name),
                    endpoint: route.endpoint.to_owned(),
                    protocol: route.protocol.to_owned(),
                    requested_model: None,
                    served_model: None,
                    chaldea_group: None,
                    streaming: false,
                    status: StatusCode::BAD_REQUEST.as_u16(),
                    error_code: Some("invalid_model_id".to_owned()),
                    ttft_ms: None,
                    usage: ExtractedUsage::default(),
                    bytes_in,
                    bytes_out: 0,
                    media_kind: route.media_kind.map(str::to_owned),
                    media_meta_json: None,
                    logs: state.logs.clone(),
                    metrics: Arc::clone(&state.metrics),
                    emitted: false,
                };
                fin.emit();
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
            requested_model.get_or_insert(m);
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
            if requested_model.is_none() {
                requested_model = Some(stripped.clone());
            }
            client_sent_prefix |= did_strip;
            stripped
        });

    // 4. Request body rewriting (multipart or JSON).
    let mut forward_body = raw_body;
    if !forward_body.is_empty() {
        if is_multipart_form_data(&parts.headers) {
            if let Some(boundary) = parts
                .headers
                .get(header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok())
                .and_then(extract_multipart_boundary)
                && let Ok(Some(rw)) =
                    rewrite_multipart_model_prefix(&forward_body, &boundary, prefix)
            {
                requested_model = Some(rw.rewritten_model);
                client_sent_prefix |= rw.stripped;
                if let Some(new_bytes) = rw.rewritten_body {
                    forward_body = Bytes::from(new_bytes);
                }
            }
        } else if (is_json_content_type(&parts.headers) || forward_body.first() == Some(&b'{'))
            && let Some(rw) =
                rewrite_json_request(&forward_body, prefix, route.inject_chat_stream_usage)
        {
            if let Some(m) = rw.stripped_model {
                requested_model = Some(m);
            }
            client_sent_prefix |= rw.client_sent_prefix;
            is_streaming_req = rw.is_streaming;
            client_requested_include_usage = rw.client_requested_include_usage;
            if let Some(new_bytes) = rw.rewritten_body {
                forward_body = Bytes::from(new_bytes);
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
            let mut fin = RequestLogFinalizer {
                request_id: request_id.clone(),
                cluster_id: "default".to_owned(),
                started_at_ms,
                started_instant,
                key_id: verified.id,
                key_name_snapshot: Some(verified.name),
                endpoint: route.endpoint.to_owned(),
                protocol: route.protocol.to_owned(),
                requested_model,
                served_model: None,
                chaldea_group: None,
                streaming: is_streaming_req,
                status: StatusCode::BAD_REQUEST.as_u16(),
                error_code: Some("invalid_upstream_uri".to_owned()),
                ttft_ms: None,
                usage: ExtractedUsage::default(),
                bytes_in,
                bytes_out: 0,
                media_kind: route.media_kind.map(str::to_owned),
                media_meta_json: None,
                logs: state.logs.clone(),
                metrics: Arc::clone(&state.metrics),
                emitted: false,
            };
            fin.emit();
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
        .header(
            header::AUTHORIZATION,
            format!("Bearer {}", state.upstream.inference_key()),
        )
        .header(HEADER_CHALDEA_REQUEST_ID, &request_id);

    if let Some(ref model_hdr) = stripped_header_model
        && let Ok(hv) = HeaderValue::from_str(model_hdr)
    {
        upstream_req_builder = upstream_req_builder.header(HEADER_CHALDEA_MODEL, hv);
    }

    let upstream_req = match upstream_req_builder.body(Body::from(forward_body)) {
        Ok(r) => r,
        Err(err) => {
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

    let mut finalizer = RequestLogFinalizer {
        request_id: request_id.clone(),
        cluster_id: "default".to_owned(),
        started_at_ms,
        started_instant,
        key_id: verified.id,
        key_name_snapshot: Some(verified.name),
        endpoint: route.endpoint.to_owned(),
        protocol: route.protocol.to_owned(),
        requested_model,
        served_model: None,
        chaldea_group: None,
        streaming: is_streaming_req,
        status: StatusCode::BAD_GATEWAY.as_u16(),
        error_code: None,
        ttft_ms: None,
        usage: ExtractedUsage::default(),
        bytes_in,
        bytes_out: 0,
        media_kind: route.media_kind.map(str::to_owned),
        media_meta_json: None,
        logs: state.logs.clone(),
        metrics: Arc::clone(&state.metrics),
        emitted: false,
    };

    let upstream_resp = match tokio::time::timeout(
        UPSTREAM_HTTP1_HEADER_TIMEOUT,
        state.upstream.http1().request(upstream_req),
    )
    .await
    {
        Ok(Ok(resp)) => resp,
        Ok(Err(err)) => {
            finalizer.status = StatusCode::BAD_GATEWAY.as_u16();
            finalizer.error_code = Some("upstream_error".to_owned());
            finalizer.emit();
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
            finalizer.status = StatusCode::GATEWAY_TIMEOUT.as_u16();
            finalizer.error_code = Some("upstream_timeout".to_owned());
            finalizer.emit();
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

    let mut out_headers = HeaderMap::new();
    for (k, v) in &resp_parts.headers {
        if is_hop_by_hop_header(k.as_str()) {
            continue;
        }
        out_headers.append(k.clone(), v.clone());
    }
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

    // Path B: 200 OK JSON (identity encoding) on routes requiring usage/catalog/prefix inspection
    if resp_parts.status == StatusCode::OK
        && route.inspect_json_response
        && is_json_content_type(&resp_parts.headers)
        && identity
    {
        let content_len_exceeds = resp_parts
            .headers
            .get(header::CONTENT_LENGTH)
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.trim().parse::<usize>().ok())
            .is_some_and(|n| n > MAX_JSON_BUFFER_BYTES);

        if content_len_exceeds {
            state.metrics.inc_parse_fallbacks();
            let tap = PassthroughTapBody::new(
                resp_body,
                finalizer,
                false,
                Some(ActiveStreamGuard::new(Arc::clone(&state.metrics))),
            );
            return build_response(resp_parts.status, out_headers, Body::new(tap));
        }

        match read_bounded_or_spill(resp_body, MAX_JSON_BUFFER_BYTES).await {
            Ok(BufferedOrSpilled::Buffered(mut bytes)) => {
                let mut mutated = false;
                if let Some(catalog_kind) = route.catalog_kind {
                    if let Some(rewritten) =
                        rewrite_catalog_json(&bytes, &state.config.model_prefix, catalog_kind)
                    {
                        bytes = Bytes::from(rewritten);
                        mutated = true;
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
                return build_response(resp_parts.status, out_headers, Body::from(bytes));
            }
            Ok(BufferedOrSpilled::Spilled(spilled)) => {
                state.metrics.inc_parse_fallbacks();
                let tap = PassthroughTapBody::new(
                    spilled,
                    finalizer,
                    false,
                    Some(ActiveStreamGuard::new(Arc::clone(&state.metrics))),
                );
                return build_response(resp_parts.status, out_headers, Body::new(tap));
            }
            Err(err) => {
                finalizer.status = StatusCode::BAD_GATEWAY.as_u16();
                finalizer.error_code = Some("upstream_read_error".to_owned());
                finalizer.emit();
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
    let tap = PassthroughTapBody::new(
        resp_body,
        finalizer,
        is_streaming_req,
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
    let (parts, body) = req.into_parts();
    let request_id = state.mint_request_id();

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
    let endpoint = format!("{GRPC_CONTINUATIONS_PREFIX}{}", rpc.method_name());

    let Some(token) = extract_virtual_key_token(&parts.headers) else {
        state
            .metrics
            .record_request(&endpoint, "continuations", "grpc_err", "auth_rejected");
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
            .record_request(&endpoint, "continuations", "grpc_err", "auth_rejected");
        return error_response(
            ErrorFormat::Grpc,
            StatusCode::UNAUTHORIZED,
            "authentication_error",
            "invalid_api_key",
            "Invalid, disabled, or revoked virtual API key",
            Some(&request_id),
        );
    };

    let prefix = &state.config.model_prefix;
    let stripped_header_model = parts
        .headers
        .get(HEADER_CHALDEA_MODEL)
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|raw| strip_model_prefix(raw, prefix).0);

    let upstream_uri = match state.upstream.build_uri(&endpoint) {
        Ok(u) => u,
        Err(err) => {
            return grpc_error_response(
                GRPC_STATUS_UNAVAILABLE,
                &format!("invalid upstream gRPC URI: {err}"),
                Some(&request_id),
            );
        }
    };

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
        .header(
            header::AUTHORIZATION,
            format!("Bearer {}", state.upstream.inference_key()),
        )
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
        match read_body_limited(body, MAX_GRPC_FRAME_BYTES).await {
            Ok(b) => {
                shared
                    .bytes_in
                    .store(b.len() as u64, std::sync::atomic::Ordering::Relaxed);
                Body::from(b)
            }
            Err(ReadBodyError::TooLarge) => {
                let mut fin = RequestLogFinalizer {
                    request_id: request_id.clone(),
                    cluster_id: "default".to_owned(),
                    started_at_ms,
                    started_instant,
                    key_id: verified.id,
                    key_name_snapshot: Some(verified.name),
                    endpoint: endpoint.clone(),
                    protocol: "continuations".to_owned(),
                    requested_model: stripped_header_model,
                    served_model: None,
                    chaldea_group: None,
                    streaming: false,
                    status: 200,
                    error_code: Some(format!("grpc_{GRPC_STATUS_RESOURCE_EXHAUSTED}")),
                    ttft_ms: None,
                    usage: ExtractedUsage::default(),
                    bytes_in: MAX_GRPC_FRAME_BYTES as u64,
                    bytes_out: 0,
                    media_kind: None,
                    media_meta_json: None,
                    logs: state.logs.clone(),
                    metrics: Arc::clone(&state.metrics),
                    emitted: false,
                };
                fin.emit();
                return grpc_error_response(
                    GRPC_STATUS_RESOURCE_EXHAUSTED,
                    "gRPC request exceeds 64 MiB frame limit",
                    Some(&request_id),
                );
            }
            Err(ReadBodyError::ReadFailed(msg)) => {
                return grpc_error_response(
                    GRPC_STATUS_UNAVAILABLE,
                    &format!("failed reading gRPC request body: {msg}"),
                    Some(&request_id),
                );
            }
        }
    };

    let upstream_req = match req_builder.body(forward_body) {
        Ok(r) => r,
        Err(err) => {
            return grpc_error_response(
                GRPC_STATUS_UNAVAILABLE,
                &format!("failed building upstream gRPC request: {err}"),
                Some(&request_id),
            );
        }
    };

    let mut finalizer = RequestLogFinalizer {
        request_id: request_id.clone(),
        cluster_id: "default".to_owned(),
        started_at_ms,
        started_instant,
        key_id: verified.id,
        key_name_snapshot: Some(verified.name),
        endpoint,
        protocol: "continuations".to_owned(),
        requested_model: stripped_header_model,
        served_model: None,
        chaldea_group: None,
        streaming: rpc.is_streaming(),
        status: 200,
        error_code: None,
        ttft_ms: None,
        usage: ExtractedUsage::default(),
        bytes_in: shared.bytes_in.load(std::sync::atomic::Ordering::Relaxed),
        bytes_out: 0,
        media_kind: None,
        media_meta_json: None,
        logs: state.logs.clone(),
        metrics: Arc::clone(&state.metrics),
        emitted: false,
    };

    let upstream_resp = match state.upstream.http2_grpc().request(upstream_req).await {
        Ok(resp) => resp,
        Err(err) => {
            finalizer.error_code = Some(format!("grpc_{GRPC_STATUS_UNAVAILABLE}"));
            finalizer.emit();
            return grpc_error_response(
                GRPC_STATUS_UNAVAILABLE,
                &format!("upstream gRPC request failed: {err}"),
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

    let mut out_headers = HeaderMap::new();
    for (k, v) in &resp_parts.headers {
        if is_hop_by_hop_header(k.as_str()) {
            continue;
        }
        out_headers.append(k.clone(), v.clone());
    }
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
        while conn_tasks.try_join_next().is_some() {}
        tokio::select! {
            accepted = listener.accept() => {
                let (stream, peer_addr): (TcpStream, SocketAddr) = match accepted {
                    Ok(pair) => pair,
                    Err(err) => {
                        tracing::warn!(error = %err, "gateway proxy accept failed");
                        tokio::time::sleep(Duration::from_millis(50)).await;
                        continue;
                    }
                };
                let _ = stream.set_nodelay(true);
                let io = TokioIo::new(Box::pin(stream));
                let svc = TowerToHyperService::new(
                    router
                        .clone()
                        .layer(axum::Extension(axum::extract::ConnectInfo(peer_addr))),
                );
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
        assert_eq!(
            classify_http_route("/v1/tokenize")
                .upstream_path_override
                .as_deref(),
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
}
