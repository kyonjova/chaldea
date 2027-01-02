//! End-to-end integration tests for `chaldea-gateway` `:3001` dual HTTP/1.1 + HTTP/2 (`h2c`)
//! proxy, virtual-key auth, model-ID prefixing, SSE/JSON/media/gRPC tapping, Prometheus `/metrics`,
//! and loopback Admin API.

use std::fs;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use axum::Router;
use axum::body::{Body, Bytes};
use axum::extract::{Extension, Path as AxumPath, Request};
use axum::http::{HeaderMap, HeaderValue, Method, StatusCode, Version, header};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{any, get, post};
use chaldea_gateway::admin::{AdminApiState, bind_loopback_admin_tcp, build_admin_router};
use chaldea_gateway::config::{
    DEFAULT_MAX_BUFFERED_BODY_BYTES, DEFAULT_MAX_CONNECTIONS, DEFAULT_USAGE_RETENTION_DAYS,
    GatewayConfig, UpstreamBaseUrl,
};
use chaldea_gateway::metrics::GatewayMetrics;
use chaldea_gateway::proxy::{ProxyState, build_proxy_router, serve_proxy_listener};
use chaldea_gateway::store::{CreateKeyInput, GatewayStore, RequestLogFilter};
use chaldea_gateway::upstream::UpstreamClients;
use http_body::{Body as HttpBody, Frame};
use http_body_util::{BodyExt, StreamBody};
use hyper_util::client::legacy::Client;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::{TokioExecutor, TokioIo, TokioTimer};
use hyper_util::server::conn::auto::Builder as AutoServerBuilder;
use hyper_util::service::TowerToHyperService;
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::sync::{Notify, mpsc, oneshot};

const UPLINK_INF_KEY: &str = "sk-uplink-inference-only";
const ADMIN_TOKEN: &str = "test-loopback-admin-token";
const METRICS_TOKEN: &str = "test-metrics-bearer-token";

struct TempDir(PathBuf);
impl TempDir {
    fn new(name: &str) -> Self {
        static N: AtomicU64 = AtomicU64::new(0);
        let p = std::env::temp_dir().join(format!(
            "chaldea-gw-it-{name}-{}-{}",
            std::process::id(),
            N.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = fs::remove_dir_all(&p);
        Self(p)
    }
}
impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

// ---- Protobuf & gRPC test frame encoders ----

fn encode_varint(mut v: u64, out: &mut Vec<u8>) {
    loop {
        let mut byte = (v & 0x7f) as u8;
        v >>= 7;
        if v != 0 {
            byte |= 0x80;
        }
        out.push(byte);
        if v == 0 {
            break;
        }
    }
}

fn encode_varint_field(field_num: u32, val: u64, out: &mut Vec<u8>) {
    encode_varint(u64::from(field_num) << 3, out);
    encode_varint(val, out);
}

fn encode_len_field(field_num: u32, payload: &[u8], out: &mut Vec<u8>) {
    encode_varint((u64::from(field_num) << 3) | 2, out);
    encode_varint(payload.len() as u64, out);
    out.extend_from_slice(payload);
}

fn grpc_frame(payload: &[u8]) -> Bytes {
    let mut out = Vec::with_capacity(5 + payload.len());
    out.push(0);
    out.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    out.extend_from_slice(payload);
    Bytes::from(out)
}

fn build_continuation_info(id: &str, model_id: &str) -> Vec<u8> {
    let mut out = Vec::new();
    encode_len_field(1, id.as_bytes(), &mut out);
    encode_len_field(6, model_id.as_bytes(), &mut out);
    out
}

fn build_append_response(cont_id: &str, model_id: &str, prompt: u64, reused: u64) -> Vec<u8> {
    let info = build_continuation_info(cont_id, model_id);
    let mut out = Vec::new();
    encode_len_field(1, &info, &mut out);
    encode_varint_field(2, prompt, &mut out);
    encode_varint_field(3, reused, &mut out);
    encode_varint_field(4, 22, &mut out);
    out
}

fn build_session_start_turn(parent_id: &str) -> Vec<u8> {
    let mut start = Vec::new();
    if !parent_id.is_empty() {
        encode_len_field(1, parent_id.as_bytes(), &mut start);
    }
    let mut ev = Vec::new();
    encode_len_field(1, &start, &mut ev);
    ev
}

fn build_session_started(seq: u64) -> Vec<u8> {
    let mut ev = Vec::new();
    encode_varint_field(1, seq, &mut ev);
    encode_len_field(2, b"", &mut ev);
    ev
}

fn build_session_text_delta(seq: u64, text: &str) -> Vec<u8> {
    let mut ev = Vec::new();
    encode_varint_field(1, seq, &mut ev);
    encode_len_field(3, text.as_bytes(), &mut ev);
    ev
}

fn build_session_completed(
    seq: u64,
    cont_id: &str,
    model_id: &str,
    prompt: u64,
    reused: u64,
    output: u64,
) -> Vec<u8> {
    let info = build_continuation_info(cont_id, model_id);
    let mut tc = Vec::new();
    encode_len_field(1, &info, &mut tc);
    encode_len_field(2, b"stop", &mut tc);
    encode_varint_field(3, prompt, &mut tc);
    encode_varint_field(4, reused, &mut tc);
    encode_varint_field(5, output, &mut tc);
    encode_varint_field(6, 15, &mut tc);
    encode_varint_field(7, 80, &mut tc);

    let mut ev = Vec::new();
    encode_varint_field(1, seq, &mut ev);
    encode_len_field(6, &tc, &mut ev);
    ev
}

/// Helper Body emitting frames from an mpsc channel (supporting both DATA and TRAILERS).
struct ChannelBody {
    rx: mpsc::Receiver<Result<Frame<Bytes>, std::io::Error>>,
}

impl HttpBody for ChannelBody {
    type Data = Bytes;
    type Error = std::io::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        Pin::new(&mut self.rx).poll_recv(cx)
    }
}

// ---- Mock Dual HTTP/1.1 + HTTP/2 h2c Uplink ----

async fn start_mock_uplink() -> (
    String,
    Arc<AtomicU64>,
    Arc<Notify>,
    tokio::task::JoinHandle<()>,
) {
    let uplink_hits = Arc::new(AtomicU64::new(0));
    let stream_gate = Arc::new(Notify::new());
    let hits_for_mw = Arc::clone(&uplink_hits);
    let app = Router::new()
        .route("/v1/models", get(mock_list_models))
        .route("/v1/models/{*id}", get(mock_retrieve_model))
        .route("/model/info", get(mock_model_info))
        .route("/tokenize", post(mock_tokenize))
        .route("/rerank", post(mock_rerank))
        .route("/v1/rerank", post(mock_rerank))
        .route("/v1/chat/completions", post(mock_chat_completions))
        .route("/v1/messages", post(mock_anthropic_messages))
        .route("/v1/responses", post(mock_responses))
        .route("/v1/audio/voices", get(mock_audio_voices))
        .route("/v1/audio/transcriptions", post(mock_audio_transcriptions))
        .route("/v1/audio/translations", post(mock_audio_translations))
        .route("/v1/images/generations", post(mock_images_generations))
        .route("/v1/images/edits", post(mock_multipart_echo))
        .route("/v1/videos", post(mock_multipart_echo))
        .route("/v1/videos/{id}/content", get(mock_video_content))
        .route("/v1/large-json", get(mock_large_json))
        .route("/v1/budget-json", get(mock_budget_json))
        .route("/v1/stalled-json", get(mock_stalled_json))
        .route("/v1/trickle-json", get(mock_trickle_json))
        .route("/v1/spilled-cl-json", get(mock_spilled_cl_json))
        .route("/v1/chunked-trailer-json", get(mock_chunked_trailer_json))
        .route("/v1/chunked-trailer-text", get(mock_chunked_trailer_text))
        .route("/v1/no-content", post(mock_no_content))
        .route("/v1/echo-headers", post(mock_echo_headers))
        .route("/v1/stream-error-429", post(mock_stream_error_429))
        .route("/v1/stream-error-503", post(mock_stream_error_503))
        .route(
            "/flare.continuations.v1.ContinuationService/{method}",
            post(mock_grpc_continuations),
        )
        .fallback(any(|| async { (StatusCode::NOT_FOUND, "mock uplink 404") }))
        .layer(Extension(Arc::clone(&stream_gate)))
        .layer(middleware::from_fn(move |req: Request, next: Next| {
            let hits = Arc::clone(&hits_for_mw);
            async move {
                hits.fetch_add(1, Ordering::Relaxed);
                next.run(req).await
            }
        }));

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let task = tokio::spawn(async move {
        let mut builder = AutoServerBuilder::new(TokioExecutor::new());
        builder.http1().timer(TokioTimer::new());
        builder.http2().timer(TokioTimer::new());
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            let _ = stream.set_nodelay(true);
            let io = TokioIo::new(Box::pin(stream));
            let svc = TowerToHyperService::new(app.clone());
            let b = builder.clone();
            tokio::spawn(async move {
                let _ = b.serve_connection_with_upgrades(io, svc).await;
            });
        }
    });
    (format!("http://{addr}/v1"), uplink_hits, stream_gate, task)
}

fn assert_uplink_auth(headers: &HeaderMap) -> Result<(), Box<Response>> {
    let expected = format!("Bearer {UPLINK_INF_KEY}");
    if headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        != Some(expected.as_str())
    {
        return Err(Box::new(
            (StatusCode::UNAUTHORIZED, "missing uplink inference key").into_response(),
        ));
    }
    assert!(headers.get("cookie").is_none(), "cookie must be stripped");
    assert!(headers.get("origin").is_none(), "origin must be stripped");
    assert!(
        headers.get("x-api-key").is_none(),
        "x-api-key must be stripped"
    );
    assert!(
        headers.get("x-chaldea-request-id").is_some(),
        "x-chaldea-request-id must be forwarded"
    );
    Ok(())
}

async fn mock_list_models(req: Request) -> Response {
    let query = req.uri().query().unwrap_or("").to_owned();
    let headers = req.headers();
    if let Err(r) = assert_uplink_auth(headers) {
        return *r;
    }
    assert!(
        headers.get(header::ACCEPT_ENCODING).is_none(),
        "accept-encoding must be stripped on catalog"
    );
    if query == "mode=medium" {
        // 3 MiB catalog (above 2 MiB inference cap, within 16 MiB catalog cap) -> must be prefixed!
        let pad = "p".repeat(3 * 1024 * 1024);
        let body = json!({
            "object": "list",
            "data": [
                { "id": "Qwen/Qwen3-32B", "object": "model", "pad": pad }
            ]
        })
        .to_string();
        return (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "application/json")],
            body,
        )
            .into_response();
    }
    if query == "mode=rewrite_grow" {
        // Fits within 1 x 64 KiB budget permit unprefixed, but adding `"spark/"` grows the
        // rewritten catalog payload past 64 KiB into a second permit.
        let base_overhead =
            br#"{"object":"list","data":[{"id":"m","object":"model","pad":""}]}"#.len();
        let pad_len = 65_536 - base_overhead - 2;
        let body = format!(
            r#"{{"object":"list","data":[{{"id":"m","object":"model","pad":"{}"}}]}}"#,
            "p".repeat(pad_len)
        );
        assert_eq!(body.len(), 65_534);
        return (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "application/json")],
            body,
        )
            .into_response();
    }
    if query == "mode=sparkle" {
        let body = json!({
            "object": "list",
            "data": [
                { "id": "sparkle-7b", "object": "model" }
            ]
        })
        .to_string();
        return (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "application/json")],
            body,
        )
            .into_response();
    }
    if query == "mode=trailer" {
        let (tx, rx) = mpsc::channel::<Result<Frame<Bytes>, std::io::Error>>(4);
        tokio::spawn(async move {
            let _ = tx
                .send(Ok(Frame::data(Bytes::from_static(
                    b"{\"object\":\"list\",\"data\":[{\"id\":\"Qwen/Qwen3-32B\",\"object\":\"model\"}]}",
                ))))
                .await;
            let mut tr = HeaderMap::new();
            tr.insert(
                "x-upstream-trailer",
                HeaderValue::from_static("catalog-trailer-ok"),
            );
            let _ = tx.send(Ok(Frame::trailers(tr))).await;
        });
        return Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, "application/json")
            .header(header::TRAILER, "x-upstream-trailer")
            .body(Body::new(ChannelBody { rx }))
            .unwrap();
    }
    if query == "mode=budget_chunked" {
        // Chunked 256 KiB catalog (within 16 MiB catalog cap, above a tight 128 KiB budget).
        let (tx, rx) = mpsc::channel::<Result<Frame<Bytes>, std::io::Error>>(8);
        tokio::spawn(async move {
            let _ = tx
                .send(Ok(Frame::data(Bytes::from_static(
                    b"{\"object\":\"list\",\"data\":[{\"id\":\"bare-budget-id\",\"pad\":\"",
                ))))
                .await;
            let chunk = Bytes::from(vec![b'b'; 64 * 1024]);
            for _ in 0..4 {
                if tx.send(Ok(Frame::data(chunk.clone()))).await.is_err() {
                    return;
                }
            }
            let _ = tx.send(Ok(Frame::data(Bytes::from_static(b"\"}]}")))).await;
        });
        return Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::new(ChannelBody { rx }))
            .unwrap();
    }
    if query == "mode=oversized_cl" {
        // Declared Content-Length > 16 MiB using an unbounded streaming body so Hyper
        // accepts the explicit Content-Length header -> gateway must fail closed with 502!
        let (tx, rx) = mpsc::channel::<Result<Frame<Bytes>, std::io::Error>>(4);
        tokio::spawn(async move {
            let _ = tx
                .send(Ok(Frame::data(Bytes::from_static(
                    b"{\"object\":\"list\",\"data\":[{\"id\":\"bare-id\"}]}",
                ))))
                .await;
        });
        let declared = (17 * 1024 * 1024usize).to_string();
        return Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, "application/json")
            .header(header::CONTENT_LENGTH, declared)
            .body(Body::new(ChannelBody { rx }))
            .unwrap();
    }
    if query == "mode=oversized_chunked" {
        // Chunked catalog > 16 MiB without Content-Length -> spills and must fail closed with 502!
        let (tx, rx) = mpsc::channel::<Result<Frame<Bytes>, std::io::Error>>(8);
        tokio::spawn(async move {
            let _ = tx
                .send(Ok(Frame::data(Bytes::from_static(
                    b"{\"object\":\"list\",\"data\":[{\"id\":\"bare-id\",\"pad\":\"",
                ))))
                .await;
            let chunk = Bytes::from(vec![b'a'; 1024 * 1024]);
            for _ in 0..17 {
                if tx.send(Ok(Frame::data(chunk.clone()))).await.is_err() {
                    return;
                }
            }
            let _ = tx.send(Ok(Frame::data(Bytes::from_static(b"\"}]}")))).await;
        });
        return Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::new(ChannelBody { rx }))
            .unwrap();
    }
    let body = json!({
        "object": "list",
        "data": [
            { "id": "Qwen/Qwen3-32B", "object": "model" },
            { "id": "spark/already-prefixed", "object": "model" }
        ]
    })
    .to_string();
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/json")],
        body,
    )
        .into_response()
}

async fn mock_retrieve_model(AxumPath(id): AxumPath<String>, headers: HeaderMap) -> Response {
    if let Err(r) = assert_uplink_auth(&headers) {
        return *r;
    }
    if id != "Qwen/Qwen3-32B" && id != "sparkle-7b" {
        return (StatusCode::NOT_FOUND, format!("unexpected model id '{id}'")).into_response();
    }
    let body = json!({
        "id": id,
        "object": "model"
    })
    .to_string();
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/json")],
        body,
    )
        .into_response()
}

async fn mock_model_info(headers: HeaderMap) -> Response {
    if let Err(r) = assert_uplink_auth(&headers) {
        return *r;
    }
    let body = json!({
        "data": [
            { "model_name": "Qwen/Qwen3-32B" }
        ]
    })
    .to_string();
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/json")],
        body,
    )
        .into_response()
}

async fn mock_tokenize(headers: HeaderMap, body: Bytes) -> Response {
    if let Err(r) = assert_uplink_auth(&headers) {
        return *r;
    }
    let val: Value = serde_json::from_slice(&body).unwrap();
    let resp = json!({
        "model": val["model"],
        "count": 4,
        "tokens": [1, 2, 3, 4]
    })
    .to_string();
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/json")],
        resp,
    )
        .into_response()
}

async fn mock_rerank(req: Request) -> Response {
    let path = req.uri().path().to_owned();
    let (parts, body) = req.into_parts();
    if let Err(r) = assert_uplink_auth(&parts.headers) {
        return *r;
    }
    let raw = body.collect().await.unwrap().to_bytes();
    let val: Value = serde_json::from_slice(&raw).unwrap();
    let model = val["model"].as_str().unwrap_or_default().to_owned();
    assert!(
        !model.starts_with("spark/"),
        "gateway must strip model prefix before forwarding to uplink {path}, got '{model}'"
    );
    let resp = json!({
        "id": "rerank_1",
        "model": model,
        "upstream_path": path,
        "results": [
            { "index": 0, "relevance_score": 0.98 }
        ],
        "usage": {
            "prompt_tokens": 42,
            "total_tokens": 42
        }
    })
    .to_string();
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/json")],
        resp,
    )
        .into_response()
}

async fn mock_chat_completions(req: Request) -> Response {
    assert_eq!(
        req.version(),
        Version::HTTP_11,
        "Pool #1 must force HTTP/1.1 even for incoming h2c clients"
    );
    let (parts, body) = req.into_parts();
    if let Err(r) = assert_uplink_auth(&parts.headers) {
        return *r;
    }
    let raw = body.collect().await.unwrap().to_bytes();
    let val: Value = serde_json::from_slice(&raw).unwrap();
    let model = val["model"].as_str().unwrap_or("qwen3-32b").to_owned();
    let stream = val["stream"].as_bool().unwrap_or(false);

    if !stream {
        let resp = json!({
            "id": "chatcmpl_1",
            "model": model,
            "choices": [{ "index": 0, "message": { "role": "assistant", "content": "ok" } }],
            "usage": {
                "prompt_tokens": 20,
                "completion_tokens": 10,
                "total_tokens": 30,
                "prompt_tokens_details": { "cached_tokens": 15 },
                "completion_tokens_details": { "reasoning_tokens": 4 }
            }
        })
        .to_string();
        return (
            StatusCode::OK,
            [
                (header::CONTENT_TYPE, "application/json"),
                (
                    header::HeaderName::from_static("x-chaldea-group"),
                    "gpu-group-0",
                ),
            ],
            resp,
        )
            .into_response();
    }

    // Verify gateway injected stream_options.include_usage = true!
    assert_eq!(
        val["stream_options"]["include_usage"],
        Value::Bool(true),
        "gateway must inject stream_options.include_usage=true"
    );

    let use_crlf = val
        .get("test_crlf")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let eol = if use_crlf { "\r\n" } else { "\n" };

    let payload = format!(
        ": keep-alive{eol}{eol}data:{{\"id\":\"c1\",\"model\":\"{model}\",\"choices\":[{{\"delta\":{{\"content\":\"hi\"}}}}]}}{eol}{eol}data: {{\"id\":\"c1\",\"model\":\"{model}\",\"choices\":[],\"usage\":{{\"prompt_tokens\":100,\"completion_tokens\":25,\"total_tokens\":125,\"prompt_cache_hit_tokens\":80}}}}{eol}{eol}data: [DONE]{eol}{eol}"
    );

    // Stream 1 byte at a time via channel so Poll::Pending occurs on every byte!
    let (tx, rx) = mpsc::channel::<Result<Frame<Bytes>, std::io::Error>>(8);
    tokio::spawn(async move {
        for b in payload.into_bytes() {
            if tx
                .send(Ok(Frame::data(Bytes::copy_from_slice(&[b]))))
                .await
                .is_err()
            {
                break;
            }
        }
    });
    let stream = futures_util::stream::unfold(rx, |mut rx| async move {
        rx.recv().await.map(|item| (item, rx))
    });
    let mut resp = Response::new(Body::new(StreamBody::new(Box::pin(stream))));
    *resp.status_mut() = StatusCode::OK;
    resp.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/event-stream"),
    );
    resp.headers_mut().insert(
        header::HeaderName::from_static("x-chaldea-group"),
        HeaderValue::from_static("gpu-group-0"),
    );
    resp
}

async fn mock_anthropic_messages(headers: HeaderMap, body: Bytes) -> Response {
    if let Err(r) = assert_uplink_auth(&headers) {
        return *r;
    }
    let val: Value = serde_json::from_slice(&body).unwrap();
    let model = val["model"].as_str().unwrap_or("claude-local").to_owned();
    let sse = format!(
        "event: message_start\ndata: {{\"type\":\"message_start\",\"message\":{{\"id\":\"m1\",\"model\":\"{model}\",\"usage\":{{\"input_tokens\":100,\"cache_read_input_tokens\":300,\"cache_creation_input_tokens\":50,\"output_tokens\":2}}}}}}\n\nevent: message_delta\ndata: {{\"type\":\"message_delta\",\"delta\":{{\"stop_reason\":\"end_turn\"}},\"usage\":{{\"output_tokens\":20}}}}\n\nevent: message_delta\ndata: {{\"type\":\"message_delta\",\"delta\":{{\"stop_reason\":\"end_turn\"}},\"usage\":{{\"output_tokens\":35}}}}\n\n"
    );
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "text/event-stream")],
        sse,
    )
        .into_response()
}

async fn mock_responses(headers: HeaderMap, body: Bytes) -> Response {
    if let Err(r) = assert_uplink_auth(&headers) {
        return *r;
    }
    let val: Value = serde_json::from_slice(&body).unwrap();
    let model = val["model"].as_str().unwrap_or("qwen3-32b").to_owned();
    let sse = format!(
        "event: response.created\ndata: {{\"type\":\"response.created\",\"response\":{{\"id\":\"r1\",\"model\":\"{model}\"}}}}\n\nevent: response.completed\ndata: {{\"type\":\"response.completed\",\"response\":{{\"id\":\"r1\",\"model\":\"{model}\",\"usage\":{{\"input_tokens\":50,\"output_tokens\":12,\"total_tokens\":62,\"input_tokens_details\":{{\"cached_tokens\":30}},\"output_tokens_details\":{{\"reasoning_tokens\":5}}}}}}}}\n\n"
    );
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "text/event-stream")],
        sse,
    )
        .into_response()
}

async fn mock_audio_voices(req: Request) -> Response {
    if let Err(r) = assert_uplink_auth(req.headers()) {
        return *r;
    }
    let query = req.uri().query().unwrap_or("").to_owned();
    let hdr_model = req
        .headers()
        .get("x-chaldea-model")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_owned();
    let body = json!({
        "query": query,
        "x_chaldea_model": hdr_model,
        "voices": ["narrator"]
    })
    .to_string();
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/json")],
        body,
    )
        .into_response()
}

async fn mock_multipart_echo(headers: HeaderMap, body: Bytes) -> Response {
    if let Err(r) = assert_uplink_auth(&headers) {
        return *r;
    }
    let ct = headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    let boundary = chaldea_prism::multipart::extract_multipart_boundary(ct).unwrap();
    let scan = chaldea_prism::multipart::scan_multipart_model_fields(&body, &boundary).unwrap();
    let has_png_sig = body.windows(4).any(|w| w == [0x89, b'P', b'N', b'G']);
    let resp = json!({
        "model": scan.model.unwrap_or_default(),
        "has_binary": has_png_sig
    })
    .to_string();
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/json")],
        resp,
    )
        .into_response()
}

async fn mock_video_content(headers: HeaderMap) -> Response {
    if let Err(r) = assert_uplink_auth(&headers) {
        return *r;
    }
    assert_eq!(
        headers.get(header::RANGE).and_then(|v| v.to_str().ok()),
        Some("bytes=0-15")
    );
    let payload = b"0123456789ABCDEF";
    Response::builder()
        .status(StatusCode::PARTIAL_CONTENT)
        .header(header::CONTENT_TYPE, "video/mp4")
        .header(header::CONTENT_RANGE, "bytes 0-15/100")
        .header(header::CONTENT_LENGTH, payload.len().to_string())
        .body(Body::from(&payload[..]))
        .unwrap()
}

async fn mock_stream_error_429(headers: HeaderMap) -> Response {
    if let Err(r) = assert_uplink_auth(&headers) {
        return *r;
    }
    (
        StatusCode::TOO_MANY_REQUESTS,
        [(header::CONTENT_TYPE, "application/json")],
        r#"{"error":{"message":"rate limited","type":"rate_limit_error"}}"#,
    )
        .into_response()
}

async fn mock_stream_error_503(headers: HeaderMap) -> Response {
    if let Err(r) = assert_uplink_auth(&headers) {
        return *r;
    }
    (
        StatusCode::SERVICE_UNAVAILABLE,
        [(header::CONTENT_TYPE, "application/json")],
        r#"{"error":{"message":"backend busy","type":"server_error"}}"#,
    )
        .into_response()
}

async fn mock_echo_headers(headers: HeaderMap, body: Bytes) -> Response {
    if let Err(r) = assert_uplink_auth(&headers) {
        return *r;
    }
    let mut seen = serde_json::Map::new();
    for (k, v) in &headers {
        seen.insert(
            k.as_str().to_owned(),
            Value::String(v.to_str().unwrap_or("<non-utf8>").to_owned()),
        );
    }
    let resp = json!({
        "headers": seen,
        "raw_body": String::from_utf8_lossy(&body),
    })
    .to_string();
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/json")],
        resp,
    )
        .into_response()
}

async fn mock_budget_json(headers: HeaderMap) -> Response {
    if let Err(r) = assert_uplink_auth(&headers) {
        return *r;
    }
    // Stream a 256 KiB JSON payload (well under 2 MiB JSON cap, above a tight 128 KiB budget).
    let (tx, rx) = mpsc::channel::<Result<Frame<Bytes>, std::io::Error>>(8);
    tokio::spawn(async move {
        let _ = tx
            .send(Ok(Frame::data(Bytes::from_static(b"{\"blob\":\""))))
            .await;
        let chunk = Bytes::from(vec![b'x'; 64 * 1024]);
        for _ in 0..4 {
            let _ = tx.send(Ok(Frame::data(chunk.clone()))).await;
        }
        let _ = tx.send(Ok(Frame::data(Bytes::from_static(b"\"}")))).await;
    });
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::new(ChannelBody { rx }))
        .unwrap()
}

async fn mock_large_json(headers: HeaderMap) -> Response {
    if let Err(r) = assert_uplink_auth(&headers) {
        return *r;
    }
    // Stream a > 2 MiB JSON object in chunks (no Content-Length) to exercise BufferedOrSpilled::Spilled!
    let (tx, rx) = mpsc::channel::<Result<Frame<Bytes>, std::io::Error>>(8);
    tokio::spawn(async move {
        let _ = tx
            .send(Ok(Frame::data(Bytes::from_static(b"{\"blob\":\""))))
            .await;
        let chunk = Bytes::from(vec![b'a'; 256 * 1024]);
        for _ in 0..10 {
            let _ = tx.send(Ok(Frame::data(chunk.clone()))).await;
        }
        let _ = tx.send(Ok(Frame::data(Bytes::from_static(b"\"}")))).await;
    });
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::new(ChannelBody { rx }))
        .unwrap()
}

async fn mock_grpc_continuations(AxumPath(method): AxumPath<String>, req: Request) -> Response {
    assert_eq!(req.version(), Version::HTTP_2);
    let (parts, mut body) = req.into_parts();
    if let Err(r) = assert_uplink_auth(&parts.headers) {
        return *r;
    }
    assert!(
        parts.headers.get("grpc-accept-encoding").is_none(),
        "grpc-accept-encoding must be stripped upstream"
    );

    let hdr_model = parts
        .headers
        .get("x-chaldea-model")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("qwen3-coder-30b")
        .to_owned();

    // Test Trailers-Only error path when client passes x-test-trailers-only header.
    if parts.headers.get("x-test-trailers-only").is_some() {
        return Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, "application/grpc")
            .header("grpc-status", "14")
            .header("grpc-message", "backend%20unavailable")
            .body(Body::empty())
            .unwrap();
    }

    match method.as_str() {
        "GetCapabilities" => {
            let (tx, rx) = mpsc::channel(4);
            tokio::spawn(async move {
                let _ = tx.send(Ok(Frame::data(grpc_frame(b"")))).await;
                let mut tr = HeaderMap::new();
                tr.insert("grpc-status", HeaderValue::from_static("0"));
                let _ = tx.send(Ok(Frame::trailers(tr))).await;
            });
            Response::builder()
                .status(StatusCode::OK)
                .header(header::CONTENT_TYPE, "application/grpc")
                .header("x-chaldea-seen-model", hdr_model)
                .body(Body::new(ChannelBody { rx }))
                .unwrap()
        }
        "CreateContinuation" => {
            let info = build_continuation_info("cont_root_1", &hdr_model);
            let (tx, rx) = mpsc::channel(4);
            tokio::spawn(async move {
                let _ = tx.send(Ok(Frame::data(grpc_frame(&info)))).await;
                let mut tr = HeaderMap::new();
                tr.insert("grpc-status", HeaderValue::from_static("0"));
                let _ = tx.send(Ok(Frame::trailers(tr))).await;
            });
            Response::builder()
                .status(StatusCode::OK)
                .header(header::CONTENT_TYPE, "application/grpc")
                .body(Body::new(ChannelBody { rx }))
                .unwrap()
        }
        "Append" => {
            // Drain incoming request stream.
            while let Some(Ok(_)) = body.frame().await {}
            let resp_bytes = build_append_response("cont_app_2", &hdr_model, 1200, 950);
            let (tx, rx) = mpsc::channel(4);
            tokio::spawn(async move {
                let _ = tx.send(Ok(Frame::data(grpc_frame(&resp_bytes)))).await;
                let mut tr = HeaderMap::new();
                tr.insert("grpc-status", HeaderValue::from_static("0"));
                let _ = tx.send(Ok(Frame::trailers(tr))).await;
            });
            Response::builder()
                .status(StatusCode::OK)
                .header(header::CONTENT_TYPE, "application/grpc")
                .body(Body::new(ChannelBody { rx }))
                .unwrap()
        }
        "Session" => {
            let abort_mid_turn = parts.headers.get("x-test-abort-mid-turn").is_some();
            let (tx, rx) = mpsc::channel(16);
            tokio::spawn(async move {
                let mut tap = chaldea_prism::grpc::GrpcFrameTap::new();
                let mut turn_num: u64 = 0;
                while let Some(Ok(frame)) = body.frame().await {
                    let Some(data) = frame.data_ref() else {
                        continue;
                    };
                    let mut start_count = 0usize;
                    tap.feed(data, |ev| {
                        if let chaldea_prism::grpc::TapFrameEvent::Uncompressed(msg) = ev
                            && chaldea_prism::proto::is_session_start_turn(msg)
                        {
                            start_count += 1;
                        }
                    });
                    for _ in 0..start_count {
                        turn_num += 1;
                        let _ = tx
                            .send(Ok(Frame::data(grpc_frame(&build_session_started(
                                turn_num * 10 + 1,
                            )))))
                            .await;
                        let _ = tx
                            .send(Ok(Frame::data(grpc_frame(&build_session_text_delta(
                                turn_num * 10 + 2,
                                "hello",
                            )))))
                            .await;
                        if abort_mid_turn {
                            // Terminate stream mid-turn without Completed or grpc-status: 0!
                            return;
                        }
                        let completed = build_session_completed(
                            turn_num * 10 + 3,
                            &format!("cont_turn_{turn_num}"),
                            &hdr_model,
                            1000 * turn_num,
                            800 * turn_num,
                            100 * turn_num,
                        );
                        let _ = tx.send(Ok(Frame::data(grpc_frame(&completed)))).await;
                    }
                }
                let mut tr = HeaderMap::new();
                tr.insert("grpc-status", HeaderValue::from_static("0"));
                let _ = tx.send(Ok(Frame::trailers(tr))).await;
            });
            Response::builder()
                .status(StatusCode::OK)
                .header(header::CONTENT_TYPE, "application/grpc")
                .body(Body::new(ChannelBody { rx }))
                .unwrap()
        }
        _ => Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, "application/grpc")
            .header("grpc-status", "12")
            .body(Body::empty())
            .unwrap(),
    }
}

// ---- Test harness spawning real :3001 + loopback admin ----

struct GatewayHarness {
    _dir: TempDir,
    proxy_base: String,
    admin_base: String,
    store: Option<GatewayStore>,
    proxy_shutdown_tx: Option<oneshot::Sender<()>>,
    admin_shutdown_tx: Option<oneshot::Sender<()>>,
    proxy_task: tokio::task::JoinHandle<()>,
    admin_task: tokio::task::JoinHandle<()>,
    uplink_task: tokio::task::JoinHandle<()>,
    uplink_hits: Arc<AtomicU64>,
    stream_gate: Arc<Notify>,
    h1_client: Client<HttpConnector, Body>,
    h2_client: Client<HttpConnector, Body>,
}

impl GatewayHarness {
    async fn start(max_body_bytes: usize) -> Self {
        Self::start_with_budget(
            max_body_bytes,
            DEFAULT_MAX_BUFFERED_BODY_BYTES.max(max_body_bytes),
            Duration::from_secs(5),
        )
        .await
    }

    async fn start_with_budget(
        max_body_bytes: usize,
        max_buffered_body_bytes: usize,
        budget_timeout: Duration,
    ) -> Self {
        Self::start_with_options(
            max_body_bytes,
            max_buffered_body_bytes,
            DEFAULT_MAX_CONNECTIONS,
            budget_timeout,
        )
        .await
    }

    async fn start_with_options(
        max_body_bytes: usize,
        max_buffered_body_bytes: usize,
        max_connections: usize,
        budget_timeout: Duration,
    ) -> Self {
        Self::start_full(
            max_body_bytes,
            max_buffered_body_bytes,
            max_connections,
            budget_timeout,
            Duration::from_secs(60),
            Duration::from_secs(300),
        )
        .await
    }

    async fn start_with_response_timeouts(
        frame_timeout: Duration,
        total_timeout: Duration,
    ) -> Self {
        Self::start_full(
            1024 * 1024,
            DEFAULT_MAX_BUFFERED_BODY_BYTES,
            DEFAULT_MAX_CONNECTIONS,
            Duration::from_secs(5),
            frame_timeout,
            total_timeout,
        )
        .await
    }

    async fn start_full(
        max_body_bytes: usize,
        max_buffered_body_bytes: usize,
        max_connections: usize,
        budget_timeout: Duration,
        response_frame_timeout: Duration,
        response_total_timeout: Duration,
    ) -> Self {
        let dir = TempDir::new("harness");
        let (uplink_url, uplink_hits, stream_gate, uplink_task) = start_mock_uplink().await;

        let config = Arc::new(GatewayConfig {
            data_dir: dir.0.clone(),
            bind: "127.0.0.1".to_owned(),
            port: 0,
            uplink_inference_url: UpstreamBaseUrl::parse(&uplink_url).unwrap(),
            uplink_inference_key: UPLINK_INF_KEY.to_owned(),
            metrics_token: Some(METRICS_TOKEN.to_owned()),
            model_prefix: "spark/".to_owned(),
            max_body_bytes,
            max_buffered_body_bytes,
            max_connections,
            request_retention_days: 30,
            usage_retention_days: DEFAULT_USAGE_RETENTION_DAYS,
            shutdown_grace_secs: 5,
            admin_token: ADMIN_TOKEN.to_owned(),
            ca_cert: None,
        });

        let store = GatewayStore::open(&dir.0).unwrap();
        let upstream = Arc::new(UpstreamClients::new(&config).unwrap());
        let metrics = Arc::new(GatewayMetrics::new());
        let started_at = Instant::now();

        let proxy_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy_addr = proxy_listener.local_addr().unwrap();
        let proxy_base = format!("http://{proxy_addr}");

        let (admin_listener, admin_base) = bind_loopback_admin_tcp().await.unwrap();

        let proxy_state = Arc::new(
            ProxyState::new(
                Arc::clone(&config),
                store.verifier(),
                store.logs().clone(),
                upstream,
                Arc::clone(&metrics),
                started_at,
            )
            .with_body_budget_timeout(budget_timeout)
            .with_response_body_timeouts(response_frame_timeout, response_total_timeout),
        );
        let proxy_router = build_proxy_router(proxy_state);

        let admin_state = Arc::new(AdminApiState {
            admin_token: ADMIN_TOKEN.to_owned(),
            listen_addr: proxy_addr.to_string(),
            model_prefix: "spark/".to_owned(),
            retention_days: 30,
            usage_retention_days: DEFAULT_USAGE_RETENTION_DAYS,
            started_at,
            admin: store.admin().clone(),
            logs: store.logs().clone(),
            read_pool: store.read_pool().clone(),
            metrics: Arc::clone(&metrics),
        });
        let admin_router = build_admin_router(admin_state);

        let (proxy_sd_tx, proxy_sd_rx) = oneshot::channel::<()>();
        let proxy_metrics = Arc::clone(&metrics);
        let proxy_task = tokio::spawn(async move {
            let _ = serve_proxy_listener(
                proxy_listener,
                proxy_router,
                max_connections,
                proxy_metrics,
                Duration::from_secs(5),
                async {
                    let _ = proxy_sd_rx.await;
                },
            )
            .await;
        });

        let (admin_sd_tx, admin_sd_rx) = oneshot::channel::<()>();
        let admin_task = tokio::spawn(async move {
            let _ = axum::serve(admin_listener, admin_router)
                .with_graceful_shutdown(async {
                    let _ = admin_sd_rx.await;
                })
                .await;
        });

        let h1_client = Client::builder(TokioExecutor::new())
            .timer(TokioTimer::new())
            .pool_timer(TokioTimer::new())
            .build_http();
        let h2_client = Client::builder(TokioExecutor::new())
            .timer(TokioTimer::new())
            .pool_timer(TokioTimer::new())
            .http2_only(true)
            .build_http();

        Self {
            _dir: dir,
            proxy_base,
            admin_base,
            store: Some(store),
            proxy_shutdown_tx: Some(proxy_sd_tx),
            admin_shutdown_tx: Some(admin_sd_tx),
            proxy_task,
            admin_task,
            uplink_task,
            uplink_hits,
            stream_gate,
            h1_client,
            h2_client,
        }
    }

    fn store(&self) -> &GatewayStore {
        self.store.as_ref().unwrap()
    }

    fn uplink_hits(&self) -> u64 {
        self.uplink_hits.load(Ordering::Relaxed)
    }

    fn release_stream_gate(&self) {
        self.stream_gate.notify_one();
    }

    async fn shutdown(mut self) {
        if let Some(tx) = self.proxy_shutdown_tx.take() {
            let _ = tx.send(());
        }
        if let Some(tx) = self.admin_shutdown_tx.take() {
            let _ = tx.send(());
        }
        let _ = self.proxy_task.await;
        let _ = self.admin_task.await;
        self.uplink_task.abort();
        if let Some(store) = self.store.take() {
            store.shutdown().await.unwrap();
        }
    }
}

#[tokio::test]
async fn listener_isolation_auth_precedence_and_zero_db_rows_on_rejects() {
    let gw = GatewayHarness::start(1024 * 1024).await;
    let key = gw
        .store()
        .admin()
        .create_key(CreateKeyInput {
            name: "auth-test".to_owned(),
            notes: None,
        })
        .await
        .unwrap();

    // 1. /api/* returns 404 and logs 0 rows.
    let api_resp = gw
        .h1_client
        .request(
            hyper::Request::builder()
                .uri(format!("{}/api/groups", gw.proxy_base))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(api_resp.status(), StatusCode::NOT_FOUND);

    // 2. /health returns 200 with service identifier and logs 0 rows.
    let health = gw
        .h1_client
        .request(
            hyper::Request::builder()
                .uri(format!("{}/health", gw.proxy_base))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(health.status(), StatusCode::OK);
    let health_json: Value =
        serde_json::from_slice(&health.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(health_json["status"], "ok");
    assert_eq!(health_json["service"], "chaldea-gateway");

    // 3. Static uplink key rejected on OpenAI (401), Anthropic (401 Anthropic envelope), gRPC (200 + grpc-status: 16).
    let bad_openai = gw
        .h1_client
        .request(
            hyper::Request::builder()
                .method(Method::POST)
                .uri(format!("{}/v1/chat/completions", gw.proxy_base))
                .header(header::AUTHORIZATION, format!("Bearer {UPLINK_INF_KEY}"))
                .body(Body::from("{}"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(bad_openai.status(), StatusCode::UNAUTHORIZED);
    assert!(bad_openai.headers().get("x-chaldea-request-id").is_some());
    let openai_json: Value =
        serde_json::from_slice(&bad_openai.into_body().collect().await.unwrap().to_bytes())
            .unwrap();
    assert_eq!(openai_json["error"]["code"], "invalid_api_key");

    let bad_anthropic = gw
        .h1_client
        .request(
            hyper::Request::builder()
                .method(Method::POST)
                .uri(format!("{}/v1/messages", gw.proxy_base))
                .header("x-api-key", "wrong-key")
                .body(Body::from("{}"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(bad_anthropic.status(), StatusCode::UNAUTHORIZED);
    let anth_json: Value = serde_json::from_slice(
        &bad_anthropic
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes(),
    )
    .unwrap();
    assert_eq!(anth_json["type"], "error");
    assert_eq!(anth_json["error"]["type"], "authentication_error");

    let bad_grpc = gw
        .h2_client
        .request(
            hyper::Request::builder()
                .method(Method::POST)
                .version(Version::HTTP_2)
                .uri(format!(
                    "{}/flare.continuations.v1.ContinuationService/GetCapabilities",
                    gw.proxy_base
                ))
                .header(header::CONTENT_TYPE, "application/grpc")
                .header(header::AUTHORIZATION, "Bearer bad-key")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(bad_grpc.status(), StatusCode::OK);
    assert_eq!(bad_grpc.headers().get("grpc-status").unwrap(), "16");

    // 4. Strict Authorization precedence: bad Bearer + valid x-api-key MUST still be 401!
    let precedence = gw
        .h1_client
        .request(
            hyper::Request::builder()
                .method(Method::GET)
                .uri(format!("{}/v1/models", gw.proxy_base))
                .header(header::AUTHORIZATION, "Bearer invalid")
                .header("x-api-key", &key.secret)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(precedence.status(), StatusCode::UNAUTHORIZED);

    // 5. /metrics rejects bad token and serves Prometheus text on valid token (0 DB rows).
    let bad_metrics = gw
        .h1_client
        .request(
            hyper::Request::builder()
                .uri(format!("{}/metrics", gw.proxy_base))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(bad_metrics.status(), StatusCode::UNAUTHORIZED);

    let ok_metrics = gw
        .h1_client
        .request(
            hyper::Request::builder()
                .uri(format!("{}/metrics", gw.proxy_base))
                .header(header::AUTHORIZATION, format!("Bearer {METRICS_TOKEN}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ok_metrics.status(), StatusCode::OK);
    let prom_text = String::from_utf8(
        ok_metrics
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap();
    assert!(prom_text.contains("outcome=\"auth_rejected\""));
    assert!(prom_text.contains("outcome=\"not_found\""));

    // Confirm 0 rows entered SQLite!
    gw.store().logs().flush().await.unwrap();
    let page = gw
        .store()
        .read_pool()
        .query_requests(RequestLogFilter::default())
        .await
        .unwrap();
    assert_eq!(page.items.len(), 0);

    gw.shutdown().await;
}

#[tokio::test]
async fn incoming_h2c_http_proxy_sse_anthropic_responses_and_max_body() {
    let gw = GatewayHarness::start(2048).await;
    let key = gw
        .store()
        .admin()
        .create_key(CreateKeyInput {
            name: "stream-key".to_owned(),
            notes: None,
        })
        .await
        .unwrap();

    // 1. Incoming h2c client hitting /v1/chat/completions succeeds via Pool #1 (HTTP/1.1).
    let h2_chat = gw
        .h2_client
        .request(
            hyper::Request::builder()
                .method(Method::POST)
                .version(Version::HTTP_2)
                .uri(format!("{}/v1/chat/completions", gw.proxy_base))
                .header(header::AUTHORIZATION, format!("Bearer {}", key.secret))
                .header(header::CONTENT_TYPE, "application/json")
                .header("cookie", "session=secret")
                .header("origin", "https://evil.example")
                .body(Body::from(
                    json!({
                        "model": "spark/qwen3-32b",
                        "stream": false,
                        "messages": [{"role": "user", "content": "hi"}]
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(h2_chat.status(), StatusCode::OK);
    let h2_cl: usize = h2_chat
        .headers()
        .get(header::CONTENT_LENGTH)
        .unwrap()
        .to_str()
        .unwrap()
        .parse()
        .unwrap();
    let h2_bytes = h2_chat.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(
        h2_bytes.len(),
        h2_cl,
        "mutated JSON Content-Length must be exact"
    );
    let h2_json: Value = serde_json::from_slice(&h2_bytes).unwrap();
    assert_eq!(h2_json["model"], "spark/qwen3-32b");

    // 2. Chat SSE with stream_options: null, CRLF, 1-byte chunks -> strips synthetic usage frame!
    let sse_null = gw
        .h1_client
        .request(
            hyper::Request::builder()
                .method(Method::POST)
                .uri(format!("{}/v1/chat/completions", gw.proxy_base))
                .header(header::AUTHORIZATION, format!("Bearer {}", key.secret))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({
                        "model": "spark/qwen3-32b",
                        "stream": true,
                        "stream_options": null,
                        "test_crlf": true
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(sse_null.status(), StatusCode::OK);
    let sse_text = String::from_utf8(
        sse_null
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap();
    assert!(sse_text.contains("\"model\":\"spark/qwen3-32b\""));
    assert!(!sse_text.contains("\"choices\":[]"));
    assert!(sse_text.contains("data: [DONE]"));

    // 3. Chat SSE with stream_options: {include_usage: true} -> preserves usage frame!
    let sse_keep = gw
        .h1_client
        .request(
            hyper::Request::builder()
                .method(Method::POST)
                .uri(format!("{}/v1/chat/completions", gw.proxy_base))
                .header(header::AUTHORIZATION, format!("Bearer {}", key.secret))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({
                        "model": "spark/qwen3-32b",
                        "stream": true,
                        "stream_options": { "include_usage": true }
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    let sse_keep_text = String::from_utf8(
        sse_keep
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap();
    assert!(sse_keep_text.contains("\"choices\":[]"));
    assert!(sse_keep_text.contains("\"prompt_cache_hit_tokens\":80"));

    // 4. Anthropic /v1/messages SSE: cumulative output_tokens overwritten + KV reuse normalized + model echoed.
    let anth = gw
        .h1_client
        .request(
            hyper::Request::builder()
                .method(Method::POST)
                .uri(format!("{}/v1/messages", gw.proxy_base))
                .header("x-api-key", &key.secret)
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({ "model": "spark/claude-local", "stream": true }).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(anth.status(), StatusCode::OK);
    let anth_text = String::from_utf8(
        anth.into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap();
    assert!(anth_text.contains("\"model\":\"spark/claude-local\""));

    // 5. OpenAI /v1/responses SSE: echoes response.model on both response.created and response.completed.
    let resps = gw
        .h1_client
        .request(
            hyper::Request::builder()
                .method(Method::POST)
                .uri(format!("{}/v1/responses", gw.proxy_base))
                .header(header::AUTHORIZATION, format!("Bearer {}", key.secret))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({ "model": "spark/qwen3-32b", "stream": true }).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resps.status(), StatusCode::OK);
    let resps_text = String::from_utf8(
        resps
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap();
    assert_eq!(
        resps_text.matches("\"model\":\"spark/qwen3-32b\"").count(),
        2
    );

    // 6. Oversized body (> 2048 bytes) returns protocol-accurate 413 on Anthropic.
    let big = gw
        .h1_client
        .request(
            hyper::Request::builder()
                .method(Method::POST)
                .uri(format!("{}/v1/messages", gw.proxy_base))
                .header("x-api-key", &key.secret)
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(vec![b'x'; 4096]))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(big.status(), StatusCode::PAYLOAD_TOO_LARGE);
    let big_json: Value =
        serde_json::from_slice(&big.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(big_json["type"], "error");

    gw.store().logs().flush().await.unwrap();
    let page = gw
        .store()
        .read_pool()
        .query_requests(RequestLogFilter::default())
        .await
        .unwrap();
    assert_eq!(page.items.len(), 6);

    let anth_row = page
        .items
        .iter()
        .find(|r| r.protocol == "anthropic" && r.status == 200)
        .unwrap();
    assert_eq!(anth_row.prompt_tokens, Some(450)); // 100 + 300 + 50
    assert_eq!(anth_row.cached_tokens, Some(300));
    assert_eq!(anth_row.completion_tokens, Some(35)); // overwritten, NOT summed
    assert_eq!(anth_row.total_tokens, Some(485));

    let resp_row = page
        .items
        .iter()
        .find(|r| r.protocol == "responses")
        .unwrap();
    assert_eq!(resp_row.prompt_tokens, Some(50));
    assert_eq!(resp_row.completion_tokens, Some(12));
    assert_eq!(resp_row.cached_tokens, Some(30));
    assert_eq!(resp_row.reasoning_tokens, Some(5));

    gw.shutdown().await;
}

#[tokio::test]
async fn catalog_query_multipart_tokenize_range_and_large_json_spill() {
    let gw = GatewayHarness::start(4 * 1024 * 1024).await;
    let key = gw
        .store()
        .admin()
        .create_key(CreateKeyInput {
            name: "catalog-key".to_owned(),
            notes: None,
        })
        .await
        .unwrap();

    // 1. GET /v1/models rewrites data[*].id with double-prefix guard + exact Content-Length.
    let models = gw
        .h1_client
        .request(
            hyper::Request::builder()
                .uri(format!("{}/v1/models", gw.proxy_base))
                .header(header::AUTHORIZATION, format!("Bearer {}", key.secret))
                .header(header::ACCEPT_ENCODING, "gzip")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(models.status(), StatusCode::OK);
    let cl: usize = models
        .headers()
        .get(header::CONTENT_LENGTH)
        .unwrap()
        .to_str()
        .unwrap()
        .parse()
        .unwrap();
    let m_bytes = models.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(m_bytes.len(), cl);
    let m_json: Value = serde_json::from_slice(&m_bytes).unwrap();
    assert_eq!(m_json["data"][0]["id"], "spark/Qwen/Qwen3-32B");
    assert_eq!(m_json["data"][1]["id"], "spark/already-prefixed");

    // 2. GET /v1/models/spark%2FQwen%2FQwen3-32B decodes, strips prefix, forwards, re-prefixes id.
    let single = gw
        .h1_client
        .request(
            hyper::Request::builder()
                .uri(format!(
                    "{}/v1/models/spark%2FQwen%2FQwen3-32B",
                    gw.proxy_base
                ))
                .header(header::AUTHORIZATION, format!("Bearer {}", key.secret))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(single.status(), StatusCode::OK);
    let s_json: Value =
        serde_json::from_slice(&single.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(s_json["id"], "spark/Qwen/Qwen3-32B");

    // 3. GET /model/info rewrites data[*].model_name.
    let info = gw
        .h1_client
        .request(
            hyper::Request::builder()
                .uri(format!("{}/model/info", gw.proxy_base))
                .header(header::AUTHORIZATION, format!("Bearer {}", key.secret))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let info_json: Value =
        serde_json::from_slice(&info.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(info_json["data"][0]["model_name"], "spark/Qwen/Qwen3-32B");

    // 4. GET /v1/audio/voices?model=spark%2FQwen3-TTS + x-chaldea-model prefix stripping.
    let voices = gw
        .h1_client
        .request(
            hyper::Request::builder()
                .uri(format!(
                    "{}/v1/audio/voices?model=spark%2FQwen3-TTS",
                    gw.proxy_base
                ))
                .header(header::AUTHORIZATION, format!("Bearer {}", key.secret))
                .header("x-chaldea-model", "spark/Qwen3-TTS")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(voices.status(), StatusCode::OK);
    let v_json: Value =
        serde_json::from_slice(&voices.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(v_json["query"], "model=Qwen3-TTS");
    assert_eq!(v_json["x_chaldea_model"], "Qwen3-TTS");

    // 5. POST /tokenize and POST /v1/tokenize both route to upstream /tokenize & log "/tokenize".
    for path in ["/tokenize", "/v1/tokenize"] {
        let tok = gw
            .h1_client
            .request(
                hyper::Request::builder()
                    .method(Method::POST)
                    .uri(format!("{}{path}", gw.proxy_base))
                    .header(header::AUTHORIZATION, format!("Bearer {}", key.secret))
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(
                        json!({"model": "spark/Qwen/Qwen3-32B", "prompt": "hello"}).to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(tok.status(), StatusCode::OK);
        let t_json: Value =
            serde_json::from_slice(&tok.into_body().collect().await.unwrap().to_bytes()).unwrap();
        assert_eq!(t_json["model"], "spark/Qwen/Qwen3-32B");
    }

    // 6. Multipart /v1/images/edits and /v1/videos strip prefix preserving binary bytes.
    let mut mp = Vec::new();
    mp.extend_from_slice(
        b"--B77\r\nContent-Disposition: form-data; name=\"model\"\r\n\r\nspark/flux-dev\r\n",
    );
    mp.extend_from_slice(
        b"--B77\r\nContent-Disposition: form-data; name=\"image\"; filename=\"a.png\"\r\nContent-Type: image/png\r\n\r\n",
    );
    mp.extend_from_slice(&[0x89, b'P', b'N', b'G', 0xff, 0x00, 0xde, 0xad]);
    mp.extend_from_slice(b"\r\n--B77--\r\n");

    for path in ["/v1/images/edits", "/v1/videos"] {
        let resp = gw
            .h1_client
            .request(
                hyper::Request::builder()
                    .method(Method::POST)
                    .uri(format!("{}{path}", gw.proxy_base))
                    .header(header::AUTHORIZATION, format!("Bearer {}", key.secret))
                    .header(header::CONTENT_TYPE, "multipart/form-data; boundary=B77")
                    .body(Body::from(mp.clone()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let r_json: Value =
            serde_json::from_slice(&resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
        assert_eq!(r_json["model"], "spark/flux-dev");
        assert_eq!(r_json["has_binary"], true);
    }

    // 7. Range/206 video streaming preserves Content-Length verbatim.
    let range_resp = gw
        .h1_client
        .request(
            hyper::Request::builder()
                .uri(format!("{}/v1/videos/vid_1/content", gw.proxy_base))
                .header(header::AUTHORIZATION, format!("Bearer {}", key.secret))
                .header(header::RANGE, "bytes=0-15")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(range_resp.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(
        range_resp.headers().get(header::CONTENT_LENGTH).unwrap(),
        "16"
    );
    let range_bytes = range_resp.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(&range_bytes[..], b"0123456789ABCDEF");

    // 8. > 2 MiB JSON spills zero-copy without truncation and increments parse_fallbacks_total.
    let large = gw
        .h1_client
        .request(
            hyper::Request::builder()
                .uri(format!("{}/v1/large-json", gw.proxy_base))
                .header(header::AUTHORIZATION, format!("Bearer {}", key.secret))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(large.status(), StatusCode::OK);
    let large_bytes = large.into_body().collect().await.unwrap().to_bytes();
    let expected_len = b"{\"blob\":\"".len() + 10 * 256 * 1024 + b"\"}".len();
    assert_eq!(large_bytes.len(), expected_len);

    // Check /metrics shows parse_fallbacks_total >= 1.
    let prom = gw
        .h1_client
        .request(
            hyper::Request::builder()
                .uri(format!("{}/metrics", gw.proxy_base))
                .header(header::AUTHORIZATION, format!("Bearer {METRICS_TOKEN}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let prom_text = String::from_utf8(
        prom.into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap();
    assert!(prom_text.contains("chaldea_gateway_parse_fallbacks_total 1"));

    gw.shutdown().await;
}

#[tokio::test]
async fn grpc_continuations_append_live_session_turns_clean_close_mid_turn_abort_and_trailers_only()
{
    let gw = GatewayHarness::start(1024 * 1024).await;
    let key = gw
        .store()
        .admin()
        .create_key(CreateKeyInput {
            name: "grpc-key".to_owned(),
            notes: None,
        })
        .await
        .unwrap();

    // 1. GetCapabilities + x-chaldea-model prefix stripping.
    let caps = gw
        .h2_client
        .request(
            hyper::Request::builder()
                .method(Method::POST)
                .version(Version::HTTP_2)
                .uri(format!(
                    "{}/flare.continuations.v1.ContinuationService/GetCapabilities",
                    gw.proxy_base
                ))
                .header(header::AUTHORIZATION, format!("Bearer {}", key.secret))
                .header(header::CONTENT_TYPE, "application/grpc")
                .header("x-chaldea-model", "spark/qwen3-coder-30b")
                .header("grpc-accept-encoding", "gzip")
                .body(Body::from(grpc_frame(b"")))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(caps.status(), StatusCode::OK);
    assert_eq!(
        caps.headers().get("x-chaldea-seen-model").unwrap(),
        "qwen3-coder-30b"
    );
    let _ = caps.into_body().collect().await.unwrap();

    // 2. Append streaming RPC: reused_tokens -> cached_tokens.
    let app_resp = gw
        .h2_client
        .request(
            hyper::Request::builder()
                .method(Method::POST)
                .version(Version::HTTP_2)
                .uri(format!(
                    "{}/flare.continuations.v1.ContinuationService/Append",
                    gw.proxy_base
                ))
                .header(header::AUTHORIZATION, format!("Bearer {}", key.secret))
                .header(header::CONTENT_TYPE, "application/grpc")
                .header("x-chaldea-model", "spark/qwen3-coder-30b")
                .body(Body::from(grpc_frame(b"")))
                .unwrap(),
        )
        .await
        .unwrap();
    let app_collected = app_resp.into_body().collect().await.unwrap();
    assert_eq!(
        app_collected
            .trailers()
            .and_then(|t| t.get("grpc-status"))
            .unwrap(),
        "0"
    );

    // 3. Bidirectional Session: live per-turn emission BEFORE stream close + clean idle between-turn close!
    let (req_tx, req_rx) = mpsc::channel::<Result<Frame<Bytes>, std::io::Error>>(8);
    let session_req = hyper::Request::builder()
        .method(Method::POST)
        .version(Version::HTTP_2)
        .uri(format!(
            "{}/flare.continuations.v1.ContinuationService/Session",
            gw.proxy_base
        ))
        .header(header::AUTHORIZATION, format!("Bearer {}", key.secret))
        .header(header::CONTENT_TYPE, "application/grpc")
        .header("x-chaldea-model", "spark/qwen3-coder-30b")
        .body(Body::new(ChannelBody { rx: req_rx }))
        .unwrap();

    // Send Turn 1 StartTurn while keeping request stream OPEN.
    req_tx
        .send(Ok(Frame::data(grpc_frame(&build_session_start_turn("")))))
        .await
        .unwrap();
    let session_resp = gw.h2_client.request(session_req).await.unwrap();
    assert_eq!(session_resp.status(), StatusCode::OK);
    let session_req_id = session_resp
        .headers()
        .get("x-chaldea-request-id")
        .unwrap()
        .to_str()
        .unwrap()
        .to_owned();
    let mut resp_body = session_resp.into_body();

    // Read frames until Turn 1 Completed (3 frames: Started, TextDelta, Completed).
    let mut tap = chaldea_prism::grpc::GrpcFrameTap::new();
    let mut saw_t1 = false;
    while !saw_t1 {
        let frame = resp_body.frame().await.unwrap().unwrap();
        if let Some(data) = frame.data_ref() {
            tap.feed(data, |ev| {
                if let chaldea_prism::grpc::TapFrameEvent::Uncompressed(msg) = ev
                    && matches!(
                        chaldea_prism::proto::parse_session_server_event_kind(msg),
                        Some(chaldea_prism::proto::SessionServerEventKind::Completed(_))
                    )
                {
                    saw_t1 = true;
                }
            });
        }
    }

    // Stream is STILL OPEN — flush logs and verify `{session_req_id}:t0` is ALREADY persisted live!
    gw.store().logs().flush().await.unwrap();
    let live_page = gw
        .store()
        .read_pool()
        .query_requests(RequestLogFilter::default())
        .await
        .unwrap();
    let t0_row = live_page
        .items
        .iter()
        .find(|r| r.request_id == format!("{session_req_id}:t0"))
        .expect("Turn 0 must be persisted live before Session closes");
    assert_eq!(t0_row.prompt_tokens, Some(1000));
    assert_eq!(t0_row.cached_tokens, Some(800));
    assert_eq!(t0_row.completion_tokens, Some(100));
    assert_eq!(t0_row.error_code, None);

    // Send Turn 2 StartTurn, read Completed, then close cleanly between turns!
    req_tx
        .send(Ok(Frame::data(grpc_frame(&build_session_start_turn(
            "cont_turn_1",
        )))))
        .await
        .unwrap();
    let mut saw_t2 = false;
    while !saw_t2 {
        let frame = resp_body.frame().await.unwrap().unwrap();
        if let Some(data) = frame.data_ref() {
            tap.feed(data, |ev| {
                if let chaldea_prism::grpc::TapFrameEvent::Uncompressed(msg) = ev
                    && matches!(
                        chaldea_prism::proto::parse_session_server_event_kind(msg),
                        Some(chaldea_prism::proto::SessionServerEventKind::Completed(_))
                    )
                {
                    saw_t2 = true;
                }
            });
        }
    }
    // Close request stream cleanly between turns and drain trailers.
    drop(req_tx);
    while let Some(Ok(_)) = resp_body.frame().await {}

    // 4. Mid-turn abort: emits an abnormal-termination error row!
    let (abort_tx, abort_rx) = mpsc::channel::<Result<Frame<Bytes>, std::io::Error>>(4);
    abort_tx
        .send(Ok(Frame::data(grpc_frame(&build_session_start_turn("")))))
        .await
        .unwrap();
    let abort_resp = gw
        .h2_client
        .request(
            hyper::Request::builder()
                .method(Method::POST)
                .version(Version::HTTP_2)
                .uri(format!(
                    "{}/flare.continuations.v1.ContinuationService/Session",
                    gw.proxy_base
                ))
                .header(header::AUTHORIZATION, format!("Bearer {}", key.secret))
                .header(header::CONTENT_TYPE, "application/grpc")
                .header("x-test-abort-mid-turn", "1")
                .body(Body::new(ChannelBody { rx: abort_rx }))
                .unwrap(),
        )
        .await
        .unwrap();
    let abort_req_id = abort_resp
        .headers()
        .get("x-chaldea-request-id")
        .unwrap()
        .to_str()
        .unwrap()
        .to_owned();
    let _ = abort_resp.into_body().collect().await;
    drop(abort_tx);

    // 5. Trailers-Only gRPC error (grpc-status: 14 in initial headers) -> error_code = "grpc_14".
    let to_resp = gw
        .h2_client
        .request(
            hyper::Request::builder()
                .method(Method::POST)
                .version(Version::HTTP_2)
                .uri(format!(
                    "{}/flare.continuations.v1.ContinuationService/Session",
                    gw.proxy_base
                ))
                .header(header::AUTHORIZATION, format!("Bearer {}", key.secret))
                .header(header::CONTENT_TYPE, "application/grpc")
                .header("x-test-trailers-only", "1")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(to_resp.headers().get("grpc-status").unwrap(), "14");
    let to_req_id = to_resp
        .headers()
        .get("x-chaldea-request-id")
        .unwrap()
        .to_str()
        .unwrap()
        .to_owned();
    let _ = to_resp.into_body().collect().await;

    gw.store().logs().flush().await.unwrap();
    let all = gw
        .store()
        .read_pool()
        .query_requests(RequestLogFilter::default())
        .await
        .unwrap();

    // Verify clean Session produced EXACTLY 2 rows (t0, t1) and ZERO spurious t2 error row!
    let clean_session_rows: Vec<_> = all
        .items
        .iter()
        .filter(|r| r.request_id.starts_with(&session_req_id))
        .collect();
    assert_eq!(clean_session_rows.len(), 2);
    assert!(clean_session_rows.iter().all(|r| r.error_code.is_none()));

    // Verify Append cached_tokens = 950.
    let append_row = all
        .items
        .iter()
        .find(|r| r.endpoint.ends_with("/Append"))
        .unwrap();
    assert_eq!(append_row.prompt_tokens, Some(1200));
    assert_eq!(append_row.cached_tokens, Some(950));
    assert_eq!(append_row.served_model.as_deref(), Some("qwen3-coder-30b"));

    // Verify mid-turn abort recorded an error row.
    let abort_row = all
        .items
        .iter()
        .find(|r| r.request_id.starts_with(&abort_req_id))
        .expect("mid-turn abort must emit error row");
    assert!(abort_row.error_code.is_some());

    // Verify Trailers-Only error recorded error_code = "grpc_14".
    let to_row = all
        .items
        .iter()
        .find(|r| r.request_id.starts_with(&to_req_id))
        .expect("Trailers-Only gRPC error must emit row");
    assert_eq!(to_row.error_code.as_deref(), Some("grpc_14"));

    gw.shutdown().await;
}

#[tokio::test]
async fn loopback_admin_api_crud_cursor_pagination_and_usage_key_enrichment() {
    let gw = GatewayHarness::start(1024 * 1024).await;

    // 1. Unauthorized without X-Chaldea-Admin-Token.
    let unauth = gw
        .h1_client
        .request(
            hyper::Request::builder()
                .uri(format!("{}/admin/status", gw.admin_base))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(unauth.status(), StatusCode::UNAUTHORIZED);

    // 2. POST /admin/keys creates a key (201) with one-time secret.
    let create = gw
        .h1_client
        .request(
            hyper::Request::builder()
                .method(Method::POST)
                .uri(format!("{}/admin/keys", gw.admin_base))
                .header("x-chaldea-admin-token", ADMIN_TOKEN)
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({ "name": "ci-bot", "notes": "automated" }).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(create.status(), StatusCode::CREATED);
    let created_json: Value =
        serde_json::from_slice(&create.into_body().collect().await.unwrap().to_bytes()).unwrap();
    let key_id = created_json["key"]["id"].as_str().unwrap().to_owned();
    let key_prefix = created_json["key"]["key_prefix"]
        .as_str()
        .unwrap()
        .to_owned();
    let key_secret = created_json["secret"].as_str().unwrap().to_owned();

    // 3. Make 3 inference requests using the newly minted key.
    for _ in 0..3 {
        let resp = gw
            .h1_client
            .request(
                hyper::Request::builder()
                    .method(Method::POST)
                    .uri(format!("{}/v1/chat/completions", gw.proxy_base))
                    .header(header::AUTHORIZATION, format!("Bearer {key_secret}"))
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(
                        json!({"model": "spark/qwen3-32b", "stream": false}).to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let _ = resp.into_body().collect().await.unwrap();
    }
    gw.store().logs().flush().await.unwrap();

    // 4. GET /admin/requests with limit=2 & ?cursor=<started_at_ms>:<id> pagination.
    let page1 = gw
        .h1_client
        .request(
            hyper::Request::builder()
                .uri(format!("{}/admin/requests?limit=2", gw.admin_base))
                .header("x-chaldea-admin-token", ADMIN_TOKEN)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(page1.status(), StatusCode::OK);
    let p1_json: Value =
        serde_json::from_slice(&page1.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(p1_json["requests"].as_array().unwrap().len(), 2);
    let cursor = p1_json["next_cursor"].as_str().unwrap();
    assert!(cursor.contains(':'));

    let page2 = gw
        .h1_client
        .request(
            hyper::Request::builder()
                .uri(format!(
                    "{}/admin/requests?limit=2&cursor={cursor}",
                    gw.admin_base
                ))
                .header("x-chaldea-admin-token", ADMIN_TOKEN)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(page2.status(), StatusCode::OK);
    let p2_json: Value =
        serde_json::from_slice(&page2.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(p2_json["requests"].as_array().unwrap().len(), 1);
    assert!(p2_json["next_cursor"].is_null());

    // Invalid cursor, out-of-range status, invalid errors_only, and zero limit return 400;
    // oversized limit clamps to 200.
    for bad_query in [
        "cursor=not-a-cursor",
        "status=999",
        "status=99",
        "errors_only=maybe",
        "limit=0",
    ] {
        let bad_resp = gw
            .h1_client
            .request(
                hyper::Request::builder()
                    .uri(format!("{}/admin/requests?{bad_query}", gw.admin_base))
                    .header("x-chaldea-admin-token", ADMIN_TOKEN)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            bad_resp.status(),
            StatusCode::BAD_REQUEST,
            "expected 400 for query '{bad_query}'"
        );
    }

    let clamped_limit = gw
        .h1_client
        .request(
            hyper::Request::builder()
                .uri(format!("{}/admin/requests?limit=500", gw.admin_base))
                .header("x-chaldea-admin-token", ADMIN_TOKEN)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(clamped_limit.status(), StatusCode::OK);

    // 5. GET /admin/usage enriches top_keys with key_name and key_prefix!
    let usage = gw
        .h1_client
        .request(
            hyper::Request::builder()
                .uri(format!("{}/admin/usage", gw.admin_base))
                .header("x-chaldea-admin-token", ADMIN_TOKEN)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(usage.status(), StatusCode::OK);
    let u_json: Value =
        serde_json::from_slice(&usage.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(u_json["totals"]["requests"], 3);
    assert_eq!(u_json["totals"]["total_tokens"], 90);
    assert_eq!(u_json["top_keys"][0]["key_id"], key_id);
    assert_eq!(u_json["top_keys"][0]["key_name"], "ci-bot");
    assert_eq!(u_json["top_keys"][0]["key_prefix"], key_prefix);

    // 6. Rotate, PATCH, DELETE (revoke), and verify 409 on subsequent PATCH/rotate!
    let rot = gw
        .h1_client
        .request(
            hyper::Request::builder()
                .method(Method::POST)
                .uri(format!("{}/admin/keys/{key_id}/rotate", gw.admin_base))
                .header("x-chaldea-admin-token", ADMIN_TOKEN)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(rot.status(), StatusCode::OK);

    let patch = gw
        .h1_client
        .request(
            hyper::Request::builder()
                .method(Method::PATCH)
                .uri(format!("{}/admin/keys/{key_id}", gw.admin_base))
                .header("x-chaldea-admin-token", ADMIN_TOKEN)
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(json!({ "enabled": false }).to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(patch.status(), StatusCode::OK);

    let rev = gw
        .h1_client
        .request(
            hyper::Request::builder()
                .method(Method::DELETE)
                .uri(format!("{}/admin/keys/{key_id}", gw.admin_base))
                .header("x-chaldea-admin-token", ADMIN_TOKEN)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(rev.status(), StatusCode::OK);

    let patch_revoked = gw
        .h1_client
        .request(
            hyper::Request::builder()
                .method(Method::PATCH)
                .uri(format!("{}/admin/keys/{key_id}", gw.admin_base))
                .header("x-chaldea-admin-token", ADMIN_TOKEN)
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(json!({ "name": "nope" }).to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(patch_revoked.status(), StatusCode::CONFLICT);

    let rot_revoked = gw
        .h1_client
        .request(
            hyper::Request::builder()
                .method(Method::POST)
                .uri(format!("{}/admin/keys/{key_id}/rotate", gw.admin_base))
                .header("x-chaldea-admin-token", ADMIN_TOKEN)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(rot_revoked.status(), StatusCode::CONFLICT);

    // 7. GET /admin/status matches exact wire contract.
    let status = gw
        .h1_client
        .request(
            hyper::Request::builder()
                .uri(format!("{}/admin/status", gw.admin_base))
                .header("x-chaldea-admin-token", ADMIN_TOKEN)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(status.status(), StatusCode::OK);
    let st_json: Value =
        serde_json::from_slice(&status.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(st_json["state"], "running");
    assert_eq!(st_json["model_prefix"], "spark/");
    assert_eq!(st_json["total_keys"], 1);
    assert_eq!(st_json["active_keys"], 0);
    assert_eq!(st_json["retention_days"], 30);
    assert_eq!(st_json["usage_retention_days"], 365);

    gw.shutdown().await;
}

#[tokio::test]
async fn path_traversal_and_malformed_model_id_rejected_with_400() {
    let gw = GatewayHarness::start(1024 * 1024).await;
    let key = gw
        .store()
        .admin()
        .create_key(CreateKeyInput {
            name: "path-guard-key".to_owned(),
            notes: None,
        })
        .await
        .unwrap();

    let bad_paths = [
        "/v1/models/spark%2F..%2F..%2Fhealth",
        "/v1/models/..%2F..%2Fvideos%2Fvid123%2Fcontent",
        "/v1/a/../../health",
        "/v1/models/spark%2F%2FQwen3-32B",
        "/v1/models/%2FQwen3-32B",
        "/v1/models/Qwen3-32B%2F",
        "/v1/models/spark%2Fmodel%5Cevil",
        "/v1/models/spark%2Fmodel%00id",
    ];

    for bad_path in bad_paths {
        let resp = gw
            .h1_client
            .request(
                hyper::Request::builder()
                    .method(Method::GET)
                    .uri(format!("{}{bad_path}", gw.proxy_base))
                    .header(header::AUTHORIZATION, format!("Bearer {}", key.secret))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            resp.status(),
            StatusCode::BAD_REQUEST,
            "expected 400 Bad Request for '{bad_path}'"
        );
        let body = resp.into_body().collect().await.unwrap().to_bytes();
        let val: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(val["error"]["type"], "invalid_request_error");
    }

    gw.shutdown().await;
}

#[tokio::test]
async fn oversized_declared_content_length_rejected_immediately_without_buffering_body() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let gw = GatewayHarness::start(2048).await;
    let key = gw
        .store()
        .admin()
        .create_key(CreateKeyInput {
            name: "cl-precheck-key".to_owned(),
            notes: None,
        })
        .await
        .unwrap();

    let addr = gw.proxy_base.strip_prefix("http://").unwrap();
    let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();

    // Send only HTTP/1.1 headers declaring a 100 MiB body and intentionally send 0 body bytes.
    // The proxy must reject with 413 immediately without waiting to read the body.
    let raw_req = format!(
        "POST /v1/messages HTTP/1.1\r\nHost: {addr}\r\nx-api-key: {}\r\nContent-Type: application/json\r\nContent-Length: 104857600\r\nConnection: close\r\n\r\n",
        key.secret
    );
    stream.write_all(raw_req.as_bytes()).await.unwrap();
    stream.flush().await.unwrap();

    let mut resp_buf = Vec::new();
    let mut chunk = [0u8; 4096];
    let header_and_body = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let n = stream.read(&mut chunk).await.unwrap();
            if n == 0 {
                break;
            }
            resp_buf.extend_from_slice(&chunk[..n]);
            if resp_buf.windows(4).any(|w| w == b"\r\n\r\n") && resp_buf.ends_with(b"}") {
                break;
            }
        }
        String::from_utf8_lossy(&resp_buf).into_owned()
    })
    .await
    .expect("oversized Content-Length must return 413 immediately without reading body");

    assert!(
        header_and_body.starts_with("HTTP/1.1 413 "),
        "expected HTTP/1.1 413, got: {header_and_body}"
    );
    let body_str = header_and_body.split_once("\r\n\r\n").unwrap().1;
    let body_json: Value = serde_json::from_str(body_str).unwrap();
    assert_eq!(body_json["type"], "error");
    assert_eq!(body_json["error"]["type"], "invalid_request_error");

    gw.store().logs().flush().await.unwrap();
    let page = gw
        .store()
        .read_pool()
        .query_requests(RequestLogFilter::default())
        .await
        .unwrap();
    assert_eq!(page.items.len(), 1);
    assert_eq!(page.items[0].status, 413);
    assert_eq!(
        page.items[0].error_code.as_deref(),
        Some("payload_too_large")
    );
    assert_eq!(page.items[0].bytes_in, 0);

    gw.shutdown().await;
}

#[tokio::test]
async fn malformed_multipart_returns_400_and_large_multipart_offloads_cleanly() {
    let gw = GatewayHarness::start(4 * 1024 * 1024).await;
    let key = gw
        .store()
        .admin()
        .create_key(CreateKeyInput {
            name: "mp-guard-key".to_owned(),
            notes: None,
        })
        .await
        .unwrap();

    // 1. Missing boundary -> 400 invalid_multipart.
    let no_boundary = gw
        .h1_client
        .request(
            hyper::Request::builder()
                .method(Method::POST)
                .uri(format!("{}/v1/images/edits", gw.proxy_base))
                .header(header::AUTHORIZATION, format!("Bearer {}", key.secret))
                .header(header::CONTENT_TYPE, "multipart/form-data")
                .body(Body::from("--B\r\n--B--\r\n"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(no_boundary.status(), StatusCode::BAD_REQUEST);
    let nb_json: Value =
        serde_json::from_slice(&no_boundary.into_body().collect().await.unwrap().to_bytes())
            .unwrap();
    assert_eq!(nb_json["error"]["code"], "invalid_multipart");

    // 2. Conflicting "model" fields -> 400 invalid_multipart.
    let conflict_body = b"--B\r\nContent-Disposition: form-data; name=\"model\"\r\n\r\nspark/m1\r\n--B\r\nContent-Disposition: form-data; name=\"model\"\r\n\r\nspark/m2\r\n--B--\r\n";
    // 3. > 64 parts -> 400 invalid_multipart.
    let mut many_parts = Vec::new();
    for i in 0..=chaldea_prism::multipart::MAX_MULTIPART_PARTS {
        many_parts.extend_from_slice(
            format!("--B\r\nContent-Disposition: form-data; name=\"f{i}\"\r\n\r\nv{i}\r\n")
                .as_bytes(),
        );
    }
    many_parts.extend_from_slice(b"--B--\r\n");
    // 4. obs-fold header -> 400 invalid_multipart.
    let obs_fold =
        b"--B\r\nContent-Disposition: form-data;\r\n name=\"model\"\r\n\r\nspark/m1\r\n--B--\r\n";
    // 5. Duplicate Content-Disposition -> 400 invalid_multipart.
    let dup_cd = b"--B\r\nContent-Disposition: form-data; name=\"other\"\r\nContent-Disposition: form-data; name=\"model\"\r\n\r\nspark/m1\r\n--B--\r\n";

    for (label, payload) in [
        ("conflict", conflict_body.as_slice()),
        ("many_parts", many_parts.as_slice()),
        ("obs_fold", obs_fold.as_slice()),
        ("dup_cd", dup_cd.as_slice()),
    ] {
        let resp = gw
            .h1_client
            .request(
                hyper::Request::builder()
                    .method(Method::POST)
                    .uri(format!("{}/v1/images/edits", gw.proxy_base))
                    .header(header::AUTHORIZATION, format!("Bearer {}", key.secret))
                    .header(header::CONTENT_TYPE, "multipart/form-data; boundary=B")
                    .body(Body::from(payload.to_vec()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            resp.status(),
            StatusCode::BAD_REQUEST,
            "expected 400 invalid_multipart for case '{label}'"
        );
        let j: Value =
            serde_json::from_slice(&resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
        assert_eq!(j["error"]["code"], "invalid_multipart");
    }

    // 6. Valid >= 64 KiB multipart body takes the spawn_blocking offload path cleanly.
    let mut big_mp = Vec::new();
    big_mp.extend_from_slice(
        b"--B\r\nContent-Disposition: form-data; name=\"model\"\r\n\r\nspark/flux-large\r\n",
    );
    big_mp.extend_from_slice(
        b"--B\r\nContent-Disposition: form-data; name=\"image\"; filename=\"big.png\"\r\nContent-Type: image/png\r\n\r\n",
    );
    big_mp.extend_from_slice(&[0x89, b'P', b'N', b'G']);
    big_mp.extend(std::iter::repeat_n(0xABu8, 80 * 1024));
    big_mp.extend_from_slice(b"\r\n--B--\r\n");

    let ok_big = gw
        .h1_client
        .request(
            hyper::Request::builder()
                .method(Method::POST)
                .uri(format!("{}/v1/images/edits", gw.proxy_base))
                .header(header::AUTHORIZATION, format!("Bearer {}", key.secret))
                .header(header::CONTENT_TYPE, "multipart/form-data; boundary=B")
                .body(Body::from(big_mp))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ok_big.status(), StatusCode::OK);
    let ok_json: Value =
        serde_json::from_slice(&ok_big.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(ok_json["model"], "spark/flux-large");
    assert_eq!(ok_json["has_binary"], true);

    gw.shutdown().await;
}

#[tokio::test]
async fn grpc_unknown_service_unimplemented_and_http1_grpc_rejected() {
    let gw = GatewayHarness::start(1024 * 1024).await;
    let key = gw
        .store()
        .admin()
        .create_key(CreateKeyInput {
            name: "grpc-harden-key".to_owned(),
            notes: None,
        })
        .await
        .unwrap();

    // 1. Unknown gRPC service path returns HTTP 200 with grpc-status: 12 (UNIMPLEMENTED).
    let unknown_grpc = gw
        .h2_client
        .request(
            hyper::Request::builder()
                .method(Method::POST)
                .version(Version::HTTP_2)
                .uri(format!("{}/other.pkg.UnknownService/Ping", gw.proxy_base))
                .header(header::CONTENT_TYPE, "application/grpc+proto")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(unknown_grpc.status(), StatusCode::OK);
    assert_eq!(
        unknown_grpc.headers().get(header::CONTENT_TYPE).unwrap(),
        "application/grpc"
    );
    assert_eq!(unknown_grpc.headers().get("grpc-status").unwrap(), "12");

    // 2. HTTP/1.1 request to gRPC ContinuationService is cleanly rejected with 505 and logged.
    let h1_grpc = gw
        .h1_client
        .request(
            hyper::Request::builder()
                .method(Method::POST)
                .uri(format!(
                    "{}/flare.continuations.v1.ContinuationService/GetCapabilities",
                    gw.proxy_base
                ))
                .header(header::AUTHORIZATION, format!("Bearer {}", key.secret))
                .header(header::CONTENT_TYPE, "application/grpc")
                .body(Body::from(grpc_frame(b"")))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(h1_grpc.status(), StatusCode::HTTP_VERSION_NOT_SUPPORTED);
    let h1_json: Value =
        serde_json::from_slice(&h1_grpc.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(h1_json["error"]["code"], "http2_required");

    gw.store().logs().flush().await.unwrap();
    let page = gw
        .store()
        .read_pool()
        .query_requests(RequestLogFilter::default())
        .await
        .unwrap();
    assert_eq!(page.items.len(), 1);
    assert_eq!(page.items[0].status, 505);
    assert_eq!(page.items[0].error_code.as_deref(), Some("http2_required"));

    gw.shutdown().await;
}

#[tokio::test]
async fn streaming_4xx_5xx_errors_do_not_record_ttft_and_head_json_skips_parse_fallback() {
    let gw = GatewayHarness::start(1024 * 1024).await;
    let key = gw
        .store()
        .admin()
        .create_key(CreateKeyInput {
            name: "ttft-err-key".to_owned(),
            notes: None,
        })
        .await
        .unwrap();

    // 1. 429 and 503 responses to "stream": true must record ttft_ms == None.
    for (path, expected_status) in [
        ("/v1/stream-error-429", StatusCode::TOO_MANY_REQUESTS),
        ("/v1/stream-error-503", StatusCode::SERVICE_UNAVAILABLE),
    ] {
        let resp = gw
            .h1_client
            .request(
                hyper::Request::builder()
                    .method(Method::POST)
                    .uri(format!("{}{path}", gw.proxy_base))
                    .header(header::AUTHORIZATION, format!("Bearer {}", key.secret))
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(
                        json!({"model": "qwen3-32b", "stream": true}).to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), expected_status);
        let _ = resp.into_body().collect().await.unwrap();
    }

    // 2. HEAD /v1/models (empty JSON response body) must not bump parse_fallbacks_total.
    let head_resp = gw
        .h1_client
        .request(
            hyper::Request::builder()
                .method(Method::HEAD)
                .uri(format!("{}/v1/models", gw.proxy_base))
                .header(header::AUTHORIZATION, format!("Bearer {}", key.secret))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(head_resp.status(), StatusCode::OK);
    let _ = head_resp.into_body().collect().await.unwrap();

    gw.store().logs().flush().await.unwrap();
    let page = gw
        .store()
        .read_pool()
        .query_requests(RequestLogFilter::default())
        .await
        .unwrap();
    let err_429 = page.items.iter().find(|r| r.status == 429).unwrap();
    assert_eq!(err_429.ttft_ms, None);
    assert!(err_429.streaming);
    let err_503 = page.items.iter().find(|r| r.status == 503).unwrap();
    assert_eq!(err_503.ttft_ms, None);
    assert!(err_503.streaming);

    let prom = gw
        .h1_client
        .request(
            hyper::Request::builder()
                .uri(format!("{}/metrics", gw.proxy_base))
                .header(header::AUTHORIZATION, format!("Bearer {METRICS_TOKEN}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let prom_text = String::from_utf8(
        prom.into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap();
    assert!(prom_text.contains("chaldea_gateway_parse_fallbacks_total 0"));

    gw.shutdown().await;
}

#[tokio::test]
async fn rerank_endpoints_strip_echo_prefix_and_log_exact_endpoints() {
    let gw = GatewayHarness::start(1024 * 1024).await;
    let key = gw
        .store()
        .admin()
        .create_key(CreateKeyInput {
            name: "rerank-key".to_owned(),
            notes: None,
        })
        .await
        .unwrap();

    // Verify both `/rerank` and `/v1/rerank` work against a `/v1`-suffixed UPLINK_INFERENCE_URL,
    // strip & echo the `spark/` model prefix (including leading-whitespace JSON without a
    // Content-Type header), and record exact `request_logs.endpoint` values.
    for (idx, path) in ["/rerank", "/v1/rerank"].into_iter().enumerate() {
        let mut req_builder = hyper::Request::builder()
            .method(Method::POST)
            .uri(format!("{}{path}", gw.proxy_base))
            .header(header::AUTHORIZATION, format!("Bearer {}", key.secret));
        let payload = if idx == 0 {
            // Exercise leading-whitespace JSON detection without explicit Content-Type.
            format!(
                "  \n\t{}",
                json!({
                    "model": "spark/BAAI/bge-reranker-v2-m3",
                    "query": "rust gateway",
                    "documents": ["a", "b"]
                })
            )
        } else {
            req_builder = req_builder.header(header::CONTENT_TYPE, "application/json");
            json!({
                "model": "spark/BAAI/bge-reranker-v2-m3",
                "query": "rust gateway",
                "documents": ["a", "b"]
            })
            .to_string()
        };

        let resp = gw
            .h1_client
            .request(req_builder.body(Body::from(payload)).unwrap())
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK, "expected 200 for {path}");
        let j: Value =
            serde_json::from_slice(&resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
        assert_eq!(j["upstream_path"], path);
        assert_eq!(j["model"], "spark/BAAI/bge-reranker-v2-m3");
    }

    gw.store().logs().flush().await.unwrap();
    let page = gw
        .store()
        .read_pool()
        .query_requests(RequestLogFilter::default())
        .await
        .unwrap();
    assert_eq!(page.items.len(), 2);

    for expected_ep in ["/rerank", "/v1/rerank"] {
        let row = page
            .items
            .iter()
            .find(|r| r.endpoint == expected_ep)
            .unwrap_or_else(|| panic!("expected request_logs row for endpoint {expected_ep}"));
        assert_eq!(row.status, 200);
        assert_eq!(row.protocol, "openai");
        assert_eq!(
            row.requested_model.as_deref(),
            Some("BAAI/bge-reranker-v2-m3")
        );
        assert_eq!(row.served_model.as_deref(), Some("BAAI/bge-reranker-v2-m3"));
        assert_eq!(row.prompt_tokens, Some(42));
        assert_eq!(row.total_tokens, Some(42));
    }

    gw.shutdown().await;
}

#[tokio::test]
async fn dual_and_duplicate_credential_headers_fail_closed_on_http_and_grpc() {
    let gw = GatewayHarness::start(1024 * 1024).await;
    let key1 = gw
        .store()
        .admin()
        .create_key(CreateKeyInput {
            name: "cred-key-1".to_owned(),
            notes: None,
        })
        .await
        .unwrap();
    let key2 = gw
        .store()
        .admin()
        .create_key(CreateKeyInput {
            name: "cred-key-2".to_owned(),
            notes: None,
        })
        .await
        .unwrap();

    // --- HTTP rejection cases (401) ---
    let http_reject_cases = [
        (
            "mismatched auth + x-api-key",
            vec![
                (
                    header::AUTHORIZATION.as_str(),
                    format!("Bearer {}", key1.secret),
                ),
                ("x-api-key", key2.secret.clone()),
            ],
        ),
        (
            "duplicate conflicting Authorization",
            vec![
                (
                    header::AUTHORIZATION.as_str(),
                    format!("Bearer {}", key1.secret),
                ),
                (
                    header::AUTHORIZATION.as_str(),
                    format!("Bearer {}", key2.secret),
                ),
            ],
        ),
        (
            "duplicate conflicting x-api-key",
            vec![
                ("x-api-key", key1.secret.clone()),
                ("x-api-key", key2.secret.clone()),
            ],
        ),
    ];

    for (label, hdrs) in &http_reject_cases {
        let mut req = hyper::Request::builder()
            .method(Method::GET)
            .uri(format!("{}/v1/models", gw.proxy_base));
        for (k, v) in hdrs {
            req = req.header(*k, v.as_str());
        }
        let resp = gw
            .h1_client
            .request(req.body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(
            resp.status(),
            StatusCode::UNAUTHORIZED,
            "HTTP must reject '{label}' with 401"
        );
        let j: Value =
            serde_json::from_slice(&resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
        assert_eq!(j["error"]["code"], "missing_api_key");
    }

    // Matching Authorization + x-api-key succeeds on HTTP.
    let http_match = gw
        .h1_client
        .request(
            hyper::Request::builder()
                .method(Method::GET)
                .uri(format!("{}/v1/models", gw.proxy_base))
                .header(header::AUTHORIZATION, format!("Bearer {}", key1.secret))
                .header("x-api-key", key1.secret.as_str())
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(http_match.status(), StatusCode::OK);
    let _ = http_match.into_body().collect().await.unwrap();

    // --- h2c gRPC rejection cases (grpc-status: 16 UNAUTHENTICATED) ---
    let grpc_uri = format!(
        "{}/flare.continuations.v1.ContinuationService/GetCapabilities",
        gw.proxy_base
    );
    for (label, hdrs) in &http_reject_cases {
        let mut req = hyper::Request::builder()
            .method(Method::POST)
            .version(Version::HTTP_2)
            .uri(&grpc_uri)
            .header(header::CONTENT_TYPE, "application/grpc");
        for (k, v) in hdrs {
            req = req.header(*k, v.as_str());
        }
        let resp = gw
            .h2_client
            .request(req.body(Body::from(grpc_frame(b""))).unwrap())
            .await
            .unwrap();
        assert_eq!(
            resp.status(),
            StatusCode::OK,
            "gRPC rejection '{label}' must use HTTP 200 Trailers-Only"
        );
        assert_eq!(
            resp.headers()
                .get("grpc-status")
                .and_then(|v| v.to_str().ok()),
            Some("16"),
            "gRPC must reject '{label}' with grpc-status: 16"
        );
        let _ = resp.into_body().collect().await.unwrap();
    }

    // Matching Authorization + x-api-key succeeds on h2c gRPC.
    let grpc_match = gw
        .h2_client
        .request(
            hyper::Request::builder()
                .method(Method::POST)
                .version(Version::HTTP_2)
                .uri(&grpc_uri)
                .header(header::CONTENT_TYPE, "application/grpc")
                .header(header::AUTHORIZATION, format!("Bearer {}", key1.secret))
                .header("x-api-key", key1.secret.as_str())
                .body(Body::from(grpc_frame(b"")))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(grpc_match.status(), StatusCode::OK);
    let collected = grpc_match.into_body().collect().await.unwrap();
    let trailers = collected.trailers().expect("gRPC trailers");
    assert_eq!(
        trailers.get("grpc-status").and_then(|v| v.to_str().ok()),
        Some("0")
    );

    // Only the 2 authenticated requests (1 HTTP + 1 gRPC) are written to SQLite.
    gw.store().logs().flush().await.unwrap();
    let page = gw
        .store()
        .read_pool()
        .query_requests(RequestLogFilter::default())
        .await
        .unwrap();
    assert_eq!(page.items.len(), 2);

    gw.shutdown().await;
}

#[tokio::test]
async fn api_grpc_returns_404_and_404_405_attach_request_id() {
    let gw = GatewayHarness::start(1024 * 1024).await;

    // POST /api/anything with content-type: application/grpc MUST return HTTP 404 (not 200 gRPC!).
    for path in ["/api", "/api/anything", "/api/inference/keys"] {
        let resp = gw
            .h2_client
            .request(
                hyper::Request::builder()
                    .method(Method::POST)
                    .version(Version::HTTP_2)
                    .uri(format!("{}{path}", gw.proxy_base))
                    .header(header::CONTENT_TYPE, "application/grpc")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            resp.status(),
            StatusCode::NOT_FOUND,
            "expected HTTP 404 for gRPC-typed {path}"
        );
        assert!(resp.headers().get("grpc-status").is_none());
        assert!(
            resp.headers().get("x-chaldea-request-id").is_some(),
            "404 response must carry x-chaldea-request-id"
        );
    }

    // 405 Method Not Allowed also carries x-chaldea-request-id.
    let mna = gw
        .h1_client
        .request(
            hyper::Request::builder()
                .method(Method::DELETE)
                .uri(format!("{}/v1/models", gw.proxy_base))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(mna.status(), StatusCode::METHOD_NOT_ALLOWED);
    assert!(
        mna.headers().get("x-chaldea-request-id").is_some(),
        "405 response must carry x-chaldea-request-id"
    );

    gw.shutdown().await;
}

#[tokio::test]
async fn proxy_strips_forwarding_internal_chaldea_and_connection_nominated_headers_and_skips_compressed_rewrite()
 {
    let gw = GatewayHarness::start(1024 * 1024).await;
    let key = gw
        .store()
        .admin()
        .create_key(CreateKeyInput {
            name: "hygiene-key".to_owned(),
            notes: None,
        })
        .await
        .unwrap();

    // 1. Strip x-forwarded-for, x-real-ip, forwarded, x-chaldea-group, x-chaldea-admin-token,
    //    and Connection-nominated x-hop-secret; keep rewritten x-chaldea-model and minted request id.
    let resp = gw
        .h1_client
        .request(
            hyper::Request::builder()
                .method(Method::POST)
                .uri(format!("{}/v1/echo-headers", gw.proxy_base))
                .header(header::AUTHORIZATION, format!("Bearer {}", key.secret))
                .header(header::CONTENT_TYPE, "application/json")
                .header("x-forwarded-for", "198.51.100.99")
                .header("x-real-ip", "198.51.100.88")
                .header("forwarded", "for=198.51.100.77")
                .header("x-chaldea-group", "forged-group")
                .header("x-chaldea-admin-token", "forged-admin")
                .header("x-chaldea-custom", "forged-custom")
                .header("x-chaldea-model", "spark/qwen3-32b")
                .header("x-chaldea-request-id", "client-spoofed-id")
                .header(header::CONNECTION, "x-hop-secret, keep-alive")
                .header("x-hop-secret", "must-not-reach-uplink")
                .header("x-safe-pass", "keep-me")
                .body(Body::from(r#"{"model":"spark/qwen3-32b"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body: Value =
        serde_json::from_slice(&resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
    let seen = body["headers"].as_object().unwrap();
    for forbidden in [
        "x-forwarded-for",
        "x-real-ip",
        "forwarded",
        "x-chaldea-group",
        "x-chaldea-admin-token",
        "x-chaldea-custom",
        "x-hop-secret",
    ] {
        assert!(
            !seen.contains_key(forbidden),
            "header '{forbidden}' must be stripped before reaching Uplink (saw {seen:?})"
        );
    }
    assert_eq!(
        seen.get("x-chaldea-model").and_then(Value::as_str),
        Some("qwen3-32b")
    );
    assert_ne!(
        seen.get("x-chaldea-request-id").and_then(Value::as_str),
        Some("client-spoofed-id")
    );
    assert_eq!(
        seen.get("x-safe-pass").and_then(Value::as_str),
        Some("keep-me")
    );

    // 2. Non-identity Content-Encoding on JSON request skips body rewriting and passes raw bytes through.
    let raw_payload = r#"{"model":"spark/qwen3-32b","stream":true}"#;
    let gzip_resp = gw
        .h1_client
        .request(
            hyper::Request::builder()
                .method(Method::POST)
                .uri(format!("{}/v1/echo-headers", gw.proxy_base))
                .header(header::AUTHORIZATION, format!("Bearer {}", key.secret))
                .header(header::CONTENT_TYPE, "application/json")
                .header(header::CONTENT_ENCODING, "identity, gzip")
                .body(Body::from(raw_payload))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(gzip_resp.status(), StatusCode::OK);
    let gzip_body: Value =
        serde_json::from_slice(&gzip_resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(
        gzip_body["raw_body"].as_str(),
        Some(raw_payload),
        "non-identity Content-Encoding request body must not be rewritten"
    );

    gw.shutdown().await;
}

#[tokio::test]
async fn large_catalog_rewrites_up_to_16mib_and_fails_closed_502_when_oversized_with_prefix() {
    let gw = GatewayHarness::start(1024 * 1024).await;
    let key = gw
        .store()
        .admin()
        .create_key(CreateKeyInput {
            name: "catalog-cap-key".to_owned(),
            notes: None,
        })
        .await
        .unwrap();

    // 1. 3 MiB catalog (between 2 MiB inference cap and 16 MiB catalog cap) IS rewritten with prefix.
    let med = gw
        .h1_client
        .request(
            hyper::Request::builder()
                .uri(format!("{}/v1/models?mode=medium", gw.proxy_base))
                .header(header::AUTHORIZATION, format!("Bearer {}", key.secret))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(med.status(), StatusCode::OK);
    let med_json: Value =
        serde_json::from_slice(&med.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(med_json["data"][0]["id"], "spark/Qwen/Qwen3-32B");

    // 2. Oversized catalog (> 16 MiB) fails closed with 502 Bad Gateway (NEVER leaks bare IDs)
    //    for both declared Content-Length and chunked/spilled responses.
    for mode in ["oversized_cl", "oversized_chunked"] {
        let resp = gw
            .h1_client
            .request(
                hyper::Request::builder()
                    .uri(format!("{}/v1/models?mode={mode}", gw.proxy_base))
                    .header(header::AUTHORIZATION, format!("Bearer {}", key.secret))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            resp.status(),
            StatusCode::BAD_GATEWAY,
            "oversized catalog ({mode}) with prefix must fail closed with 502"
        );
        let bytes = resp.into_body().collect().await.unwrap().to_bytes();
        let text = String::from_utf8(bytes.to_vec()).unwrap();
        assert!(
            !text.contains("bare-id"),
            "failed catalog response must never leak bare model IDs"
        );
        let err_json: Value = serde_json::from_str(&text).unwrap();
        assert_eq!(err_json["error"]["code"], "catalog_too_large");
    }

    // Confirm parse_fallbacks_total incremented for both oversized catalogs.
    let prom = gw
        .h1_client
        .request(
            hyper::Request::builder()
                .uri(format!("{}/metrics", gw.proxy_base))
                .header(header::AUTHORIZATION, format!("Bearer {METRICS_TOKEN}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let prom_text = String::from_utf8(
        prom.into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap();
    assert!(prom_text.contains("chaldea_gateway_parse_fallbacks_total 2"));

    gw.shutdown().await;
}

#[tokio::test]
async fn global_body_budget_exhaustion_returns_503_http_and_resource_exhausted_grpc() {
    // Configure tight 128 KiB global body buffer budget (2 permits of 64 KiB) and 50 ms wait timeout.
    let gw =
        GatewayHarness::start_with_budget(512 * 1024, 128 * 1024, Duration::from_millis(50)).await;
    let key = gw
        .store()
        .admin()
        .create_key(CreateKeyInput {
            name: "budget-key".to_owned(),
            notes: None,
        })
        .await
        .unwrap();

    // 1. HTTP request needing 192 KiB (> 128 KiB global budget, within 512 KiB per-request max) -> 503.
    let http_over = gw
        .h1_client
        .request(
            hyper::Request::builder()
                .method(Method::POST)
                .uri(format!("{}/v1/echo-headers", gw.proxy_base))
                .header(header::AUTHORIZATION, format!("Bearer {}", key.secret))
                .header(header::CONTENT_TYPE, "application/octet-stream")
                .body(Body::from(vec![b'a'; 192 * 1024]))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(http_over.status(), StatusCode::SERVICE_UNAVAILABLE);
    let j: Value =
        serde_json::from_slice(&http_over.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(j["error"]["code"], "body_budget_exhausted");

    // 2. Unary gRPC request exceeding global budget -> grpc-status: 8 (RESOURCE_EXHAUSTED).
    let grpc_over = gw
        .h2_client
        .request(
            hyper::Request::builder()
                .method(Method::POST)
                .version(Version::HTTP_2)
                .uri(format!(
                    "{}/flare.continuations.v1.ContinuationService/GetCapabilities",
                    gw.proxy_base
                ))
                .header(header::AUTHORIZATION, format!("Bearer {}", key.secret))
                .header(header::CONTENT_TYPE, "application/grpc")
                .body(Body::from(grpc_frame(&vec![0u8; 192 * 1024])))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(grpc_over.status(), StatusCode::OK);
    assert_eq!(
        grpc_over
            .headers()
            .get("grpc-status")
            .and_then(|v| v.to_str().ok()),
        Some("8")
    );

    gw.shutdown().await;
}

#[tokio::test]
async fn head_requests_log_upstream_status_not_499_client_disconnected() {
    let gw = GatewayHarness::start(1024 * 1024).await;
    let key = gw
        .store()
        .admin()
        .create_key(CreateKeyInput {
            name: "head-key".to_owned(),
            notes: None,
        })
        .await
        .unwrap();

    // 1. HEAD /v1/models -> 200 OK logged cleanly with status=200 and error_code=None.
    let head_ok = gw
        .h1_client
        .request(
            hyper::Request::builder()
                .method(Method::HEAD)
                .uri(format!("{}/v1/models", gw.proxy_base))
                .header(header::AUTHORIZATION, format!("Bearer {}", key.secret))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(head_ok.status(), StatusCode::OK);
    let _ = head_ok.into_body().collect().await.unwrap();

    // 2. HEAD /v1/models/nonexistent -> 404 Not Found logged cleanly with status=404 (not 499).
    let head_404 = gw
        .h1_client
        .request(
            hyper::Request::builder()
                .method(Method::HEAD)
                .uri(format!("{}/v1/models/nonexistent", gw.proxy_base))
                .header(header::AUTHORIZATION, format!("Bearer {}", key.secret))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(head_404.status(), StatusCode::NOT_FOUND);
    let _ = head_404.into_body().collect().await.unwrap();

    gw.store().logs().flush().await.unwrap();
    let page = gw
        .store()
        .read_pool()
        .query_requests(RequestLogFilter::default())
        .await
        .unwrap();
    assert_eq!(page.items.len(), 2);

    let ok_row = page
        .items
        .iter()
        .find(|r| r.endpoint == "/v1/models")
        .expect("HEAD /v1/models row");
    assert_eq!(ok_row.status, 200);
    assert_eq!(ok_row.error_code, None);

    let err_row = page
        .items
        .iter()
        .find(|r| r.endpoint == "/v1/models/{id}")
        .expect("HEAD /v1/models/nonexistent row");
    assert_eq!(err_row.status, 404);
    assert_eq!(err_row.error_code.as_deref(), Some("http_404"));

    gw.shutdown().await;
}

#[tokio::test]
async fn streaming_grpc_and_response_budget_enforcement_and_prometheus_metrics() {
    // Tight 128 KiB global body budget (2 x 64 KiB permits).
    let gw =
        GatewayHarness::start_with_budget(512 * 1024, 128 * 1024, Duration::from_millis(50)).await;
    let key = gw
        .store()
        .admin()
        .create_key(CreateKeyInput {
            name: "g1-budget-key".to_owned(),
            notes: None,
        })
        .await
        .unwrap();

    // 1. Streaming gRPC Append carrying a 256 KiB payload (> 128 KiB budget) succeeds cleanly
    //    because Append request tap allocates zero payload buffers.
    let big_append_payload = vec![0x42u8; 256 * 1024];
    let append_resp = gw
        .h2_client
        .request(
            hyper::Request::builder()
                .method(Method::POST)
                .version(Version::HTTP_2)
                .uri(format!(
                    "{}/flare.continuations.v1.ContinuationService/Append",
                    gw.proxy_base
                ))
                .header(header::AUTHORIZATION, format!("Bearer {}", key.secret))
                .header(header::CONTENT_TYPE, "application/grpc")
                .header("x-chaldea-model", "spark/qwen3-coder-30b")
                .body(Body::from(grpc_frame(&big_append_payload)))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(append_resp.status(), StatusCode::OK);
    let append_collected = append_resp.into_body().collect().await.unwrap();
    assert_eq!(
        append_collected
            .trailers()
            .and_then(|t| t.get("grpc-status"))
            .and_then(|v| v.to_str().ok()),
        Some("0")
    );

    // 2. Streaming gRPC Session carrying a 256 KiB StartTurn frame (> 128 KiB budget) succeeds
    //    cleanly because Session request tap uses a constant-memory leading-tag state machine.
    let mut big_start_inner = Vec::new();
    encode_len_field(1, b"cont_parent", &mut big_start_inner);
    encode_len_field(99, &vec![b'z'; 256 * 1024], &mut big_start_inner);
    let mut big_start_ev = Vec::new();
    encode_len_field(1, &big_start_inner, &mut big_start_ev);

    let session_resp = gw
        .h2_client
        .request(
            hyper::Request::builder()
                .method(Method::POST)
                .version(Version::HTTP_2)
                .uri(format!(
                    "{}/flare.continuations.v1.ContinuationService/Session",
                    gw.proxy_base
                ))
                .header(header::AUTHORIZATION, format!("Bearer {}", key.secret))
                .header(header::CONTENT_TYPE, "application/grpc")
                .header("x-chaldea-model", "spark/qwen3-coder-30b")
                .body(Body::from(grpc_frame(&big_start_ev)))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(session_resp.status(), StatusCode::OK);
    let session_collected = session_resp.into_body().collect().await.unwrap();
    assert_eq!(
        session_collected
            .trailers()
            .and_then(|t| t.get("grpc-status"))
            .and_then(|v| v.to_str().ok()),
        Some("0")
    );

    // 3. Prefixed catalog responses exceeding the 128 KiB budget fail closed with 503
    //    `body_budget_exhausted` (both declared Content-Length and chunked) and NEVER leak bare IDs.
    for mode in ["medium", "budget_chunked"] {
        let cat = gw
            .h1_client
            .request(
                hyper::Request::builder()
                    .uri(format!("{}/v1/models?mode={mode}", gw.proxy_base))
                    .header(header::AUTHORIZATION, format!("Bearer {}", key.secret))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            cat.status(),
            StatusCode::SERVICE_UNAVAILABLE,
            "prefixed catalog ({mode}) over body budget must fail closed with 503"
        );
        let text = String::from_utf8(cat.into_body().collect().await.unwrap().to_bytes().to_vec())
            .unwrap();
        assert!(
            !text.contains("bare-budget-id") && !text.contains("Qwen3-32B"),
            "failed catalog response must never leak bare model IDs: {text}"
        );
        let j: Value = serde_json::from_str(&text).unwrap();
        assert_eq!(j["error"]["code"], "body_budget_exhausted");
    }

    // 4. Non-prefixed JSON response (256 KiB > 128 KiB budget, < 2 MiB JSON cap) spills cleanly
    //    to passthrough streaming with 200 OK and zero byte loss.
    let spill = gw
        .h1_client
        .request(
            hyper::Request::builder()
                .uri(format!("{}/v1/budget-json", gw.proxy_base))
                .header(header::AUTHORIZATION, format!("Bearer {}", key.secret))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(spill.status(), StatusCode::OK);
    let spill_bytes = spill.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(
        spill_bytes.len(),
        b"{\"blob\":\"".len() + 4 * 64 * 1024 + b"\"}".len()
    );

    // 5. Invalid JSON request increments malformed_requests_total{reason="json_invalid"}.
    let bad_json = gw
        .h1_client
        .request(
            hyper::Request::builder()
                .method(Method::POST)
                .uri(format!("{}/v1/echo-headers", gw.proxy_base))
                .header(header::AUTHORIZATION, format!("Bearer {}", key.secret))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from("{broken-json"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(bad_json.status(), StatusCode::OK);
    let _ = bad_json.into_body().collect().await.unwrap();

    // 6. Verify all new Prometheus gauges & counters render cleanly on /metrics.
    let prom = gw
        .h1_client
        .request(
            hyper::Request::builder()
                .uri(format!("{}/metrics", gw.proxy_base))
                .header(header::AUTHORIZATION, format!("Bearer {METRICS_TOKEN}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(prom.status(), StatusCode::OK);
    let prom_text = String::from_utf8(
        prom.into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap();
    assert!(prom_text.contains("chaldea_gateway_body_budget_used_bytes 0"));
    assert!(prom_text.contains("chaldea_gateway_body_budget_limit_bytes 131072"));
    assert!(prom_text.contains("chaldea_gateway_active_connections "));
    assert!(prom_text.contains("chaldea_gateway_active_streams 0"));
    assert!(prom_text.contains("chaldea_gateway_rewrite_in_flight 0"));
    assert!(
        prom_text.contains("chaldea_gateway_admission_rejected_total{reason=\"body_budget\"} 2")
    );
    assert!(
        prom_text.contains("chaldea_gateway_admission_rejected_total{reason=\"tap_budget\"} 1")
    );
    assert!(
        prom_text.contains("chaldea_gateway_malformed_requests_total{reason=\"json_invalid\"} 1")
    );

    gw.shutdown().await;
}

#[tokio::test]
async fn global_max_connections_cap_rejects_excess_and_tracks_metrics() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let gw = GatewayHarness::start_with_options(
        1024 * 1024,
        DEFAULT_MAX_BUFFERED_BODY_BYTES,
        2,
        Duration::from_secs(1),
    )
    .await;

    let addr = gw.proxy_base.strip_prefix("http://").unwrap();

    // Occupy both connection slots with two idle keep-alive TCP connections.
    let mut c1 = tokio::net::TcpStream::connect(addr).await.unwrap();
    let mut c2 = tokio::net::TcpStream::connect(addr).await.unwrap();
    for c in [&mut c1, &mut c2] {
        c.write_all(b"GET /health HTTP/1.1\r\nHost: localhost\r\n\r\n")
            .await
            .unwrap();
        let mut buf = [0u8; 1024];
        let n = c.read(&mut buf).await.unwrap();
        assert!(
            String::from_utf8_lossy(&buf[..n]).starts_with("HTTP/1.1 200 "),
            "initial health check on held connection must succeed"
        );
    }

    // Third concurrent TCP connection must be dropped cleanly by the listener cap.
    let mut c3 = tokio::net::TcpStream::connect(addr).await.unwrap();
    let _ = c3
        .write_all(b"GET /health HTTP/1.1\r\nHost: localhost\r\n\r\n")
        .await;
    let mut buf = [0u8; 256];
    let read_res = tokio::time::timeout(Duration::from_secs(2), c3.read(&mut buf))
        .await
        .expect("excess connection must close promptly");
    assert!(
        matches!(read_res, Ok(0) | Err(_)),
        "excess connection must be closed/reset, got: {read_res:?}"
    );
    drop(c3);

    // Release one held connection; /metrics must now succeed and report connection_limit rejection.
    drop(c1);
    let prom_text = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if let Ok(resp) = gw
                .h1_client
                .request(
                    hyper::Request::builder()
                        .uri(format!("{}/metrics", gw.proxy_base))
                        .header(header::AUTHORIZATION, format!("Bearer {METRICS_TOKEN}"))
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                && resp.status() == StatusCode::OK
            {
                break String::from_utf8(
                    resp.into_body()
                        .collect()
                        .await
                        .unwrap()
                        .to_bytes()
                        .to_vec(),
                )
                .unwrap();
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("metrics request must succeed after releasing a connection slot");
    assert!(
        prom_text
            .contains("chaldea_gateway_admission_rejected_total{reason=\"connection_limit\"} 1"),
        "expected connection_limit rejection counter in /metrics:\n{prom_text}"
    );

    drop(c2);
    gw.shutdown().await;
}

#[tokio::test]
async fn sparkle_model_round_trips_cleanly_under_slash_delimited_spark_prefix() {
    let gw = GatewayHarness::start(1024 * 1024).await;
    let key = gw
        .store()
        .admin()
        .create_key(CreateKeyInput {
            name: "sparkle-key".to_owned(),
            notes: None,
        })
        .await
        .unwrap();

    // 1. Catalog publishes `sparkle-7b` as `spark/sparkle-7b`.
    let list = gw
        .h1_client
        .request(
            hyper::Request::builder()
                .uri(format!("{}/v1/models?mode=sparkle", gw.proxy_base))
                .header(header::AUTHORIZATION, format!("Bearer {}", key.secret))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(list.status(), StatusCode::OK);
    let list_json: Value =
        serde_json::from_slice(&list.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(list_json["data"][0]["id"], "spark/sparkle-7b");

    // 2. Retrieve `spark/sparkle-7b` strips to `sparkle-7b` upstream and re-prefixes in response.
    let single = gw
        .h1_client
        .request(
            hyper::Request::builder()
                .uri(format!("{}/v1/models/spark%2Fsparkle-7b", gw.proxy_base))
                .header(header::AUTHORIZATION, format!("Bearer {}", key.secret))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(single.status(), StatusCode::OK);
    let single_json: Value =
        serde_json::from_slice(&single.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(single_json["id"], "spark/sparkle-7b");

    // 3. Chat completion with `spark/sparkle-7b` echoes `spark/sparkle-7b`; bare `sparkle-7b`
    //    is NOT mis-stripped and returns `sparkle-7b`.
    let prefixed_chat = gw
        .h1_client
        .request(
            hyper::Request::builder()
                .method(Method::POST)
                .uri(format!("{}/v1/chat/completions", gw.proxy_base))
                .header(header::AUTHORIZATION, format!("Bearer {}", key.secret))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({ "model": "spark/sparkle-7b", "stream": false }).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(prefixed_chat.status(), StatusCode::OK);
    let pc_json: Value = serde_json::from_slice(
        &prefixed_chat
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes(),
    )
    .unwrap();
    assert_eq!(pc_json["model"], "spark/sparkle-7b");

    let bare_chat = gw
        .h1_client
        .request(
            hyper::Request::builder()
                .method(Method::POST)
                .uri(format!("{}/v1/chat/completions", gw.proxy_base))
                .header(header::AUTHORIZATION, format!("Bearer {}", key.secret))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({ "model": "sparkle-7b", "stream": false }).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(bare_chat.status(), StatusCode::OK);
    let bc_json: Value =
        serde_json::from_slice(&bare_chat.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(bc_json["model"], "sparkle-7b");

    gw.store().logs().flush().await.unwrap();
    let page = gw
        .store()
        .read_pool()
        .query_requests(RequestLogFilter::default())
        .await
        .unwrap();
    let chats: Vec<_> = page
        .items
        .iter()
        .filter(|r| r.endpoint == "/v1/chat/completions")
        .collect();
    assert_eq!(chats.len(), 2);
    assert!(
        chats
            .iter()
            .all(|r| r.requested_model.as_deref() == Some("sparkle-7b"))
    );
    assert!(
        chats
            .iter()
            .all(|r| r.served_model.as_deref() == Some("sparkle-7b"))
    );

    gw.shutdown().await;
}

async fn mock_chunked_trailer_json(req: Request) -> Response {
    if let Err(r) = assert_uplink_auth(req.headers()) {
        return *r;
    }
    let (tx, rx) = mpsc::channel::<Result<Frame<Bytes>, std::io::Error>>(4);
    tokio::spawn(async move {
        let _ = tx
            .send(Ok(Frame::data(Bytes::from_static(
                b"{\"model\":\"Qwen/Qwen3-32B\",\"usage\":{\"prompt_tokens\":3,\"completion_tokens\":4}}",
            ))))
            .await;
        let mut tr = HeaderMap::new();
        tr.insert("x-trailer-digest", HeaderValue::from_static("sha256=ok"));
        let _ = tx.send(Ok(Frame::trailers(tr))).await;
    });
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::TRAILER, "x-trailer-digest")
        .body(Body::new(ChannelBody { rx }))
        .unwrap()
}

#[tokio::test]
async fn http1_chunked_json_response_preserves_trailers_through_proxy() {
    let gw = GatewayHarness::start(1024 * 1024).await;
    let key = gw
        .store()
        .admin()
        .create_key(CreateKeyInput {
            name: "h1-trailers".to_owned(),
            notes: None,
        })
        .await
        .unwrap();

    // 1. Unmutated buffered JSON response carrying an HTTP/1.1 trailer header.
    let resp = gw
        .h1_client
        .request(
            hyper::Request::builder()
                .uri(format!("{}/v1/chunked-trailer-json", gw.proxy_base))
                .header(header::AUTHORIZATION, format!("Bearer {}", key.secret))
                .header(header::TE, "trailers")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert!(
        resp.headers().get(header::CONTENT_LENGTH).is_none(),
        "HTTP/1.1 trailer response must use chunked transfer encoding without Content-Length"
    );
    let collected = resp.into_body().collect().await.unwrap();
    let trailer_val = collected
        .trailers()
        .and_then(|t| t.get("x-trailer-digest"))
        .and_then(|v| v.to_str().ok());
    assert_eq!(
        trailer_val,
        Some("sha256=ok"),
        "HTTP/1.1 trailer header must be preserved through handle_http_proxy"
    );
    let body_json: Value = serde_json::from_slice(&collected.to_bytes()).unwrap();
    assert_eq!(body_json["model"], "Qwen/Qwen3-32B");

    // 2. Mutated (prefix-rewritten) catalog JSON response carrying an HTTP/1.1 trailer header:
    //    must omit Content-Length, deliver rewritten JSON, and preserve the trailer header.
    let cat_resp = gw
        .h1_client
        .request(
            hyper::Request::builder()
                .uri(format!("{}/v1/models?mode=trailer", gw.proxy_base))
                .header(header::AUTHORIZATION, format!("Bearer {}", key.secret))
                .header(header::TE, "trailers")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(cat_resp.status(), StatusCode::OK);
    assert!(
        cat_resp.headers().get(header::CONTENT_LENGTH).is_none(),
        "mutated HTTP/1.1 trailer response must remove Content-Length to deliver trailers"
    );
    let cat_collected = cat_resp.into_body().collect().await.unwrap();
    let cat_trailer = cat_collected
        .trailers()
        .and_then(|t| t.get("x-upstream-trailer"))
        .and_then(|v| v.to_str().ok());
    assert_eq!(
        cat_trailer,
        Some("catalog-trailer-ok"),
        "mutated catalog HTTP/1.1 trailer header must be preserved"
    );
    let cat_json: Value = serde_json::from_slice(&cat_collected.to_bytes()).unwrap();
    assert_eq!(cat_json["data"][0]["id"], "spark/Qwen/Qwen3-32B");

    gw.shutdown().await;
}

async fn mock_audio_transcriptions(
    Extension(stream_gate): Extension<Arc<Notify>>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    if let Err(r) = assert_uplink_auth(&headers) {
        return *r;
    }
    let ct = headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    let boundary = chaldea_prism::multipart::extract_multipart_boundary(ct).unwrap();
    let scan = chaldea_prism::multipart::scan_multipart_model_fields(&body, &boundary).unwrap();
    let model = scan.model.unwrap_or_default();
    assert!(
        !model.starts_with("spark/"),
        "gateway must strip model prefix on /v1/audio/transcriptions, got '{model}'"
    );
    assert!(
        body.windows(4).any(|w| w == b"RIFF") && body.windows(8).any(|w| w == b"WAVEfmt "),
        "binary audio part must remain intact after multipart model rewrite"
    );

    let wants_stream = body
        .windows(b"name=\"stream\"".len())
        .any(|w| w == b"name=\"stream\"")
        && body.windows(4).any(|w| w == b"true");
    if !wants_stream {
        let resp = json!({
            "model": model,
            "text": "hello world"
        })
        .to_string();
        return (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "application/json")],
            resp,
        )
            .into_response();
    }

    let gated = headers.get("x-test-gated-stream").is_some();
    let (tx, rx) = mpsc::channel::<Result<Frame<Bytes>, std::io::Error>>(8);
    tokio::spawn(async move {
        let ev1 = format!(
            "event: transcript.text.delta\ndata: {{\"type\":\"transcript.text.delta\",\"model\":\"{model}\",\"delta\":\"hello \"}}\n\n"
        );
        if tx.send(Ok(Frame::data(Bytes::from(ev1)))).await.is_err() {
            return;
        }
        if gated {
            stream_gate.notified().await;
        }
        let ev2 = "event: transcript.text.delta\ndata: {\"type\":\"transcript.text.delta\",\"delta\":\"world\"}\n\n";
        if tx
            .send(Ok(Frame::data(Bytes::from_static(ev2.as_bytes()))))
            .await
            .is_err()
        {
            return;
        }
        let ev3 = "event: transcript.text.done\ndata: {\"type\":\"transcript.text.done\",\"text\":\"hello world\"}\n\n";
        let _ = tx
            .send(Ok(Frame::data(Bytes::from_static(ev3.as_bytes()))))
            .await;
    });
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "text/event-stream")
        .header("x-chaldea-group", "asr-group-0")
        .body(Body::new(ChannelBody { rx }))
        .unwrap()
}

async fn mock_audio_translations(headers: HeaderMap, body: Bytes) -> Response {
    if let Err(r) = assert_uplink_auth(&headers) {
        return *r;
    }
    let ct = headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    let boundary = chaldea_prism::multipart::extract_multipart_boundary(ct).unwrap();
    let scan = chaldea_prism::multipart::scan_multipart_model_fields(&body, &boundary).unwrap();
    let model = scan.model.unwrap_or_default();
    assert!(
        !model.starts_with("spark/"),
        "gateway must strip model prefix on /v1/audio/translations, got '{model}'"
    );
    if headers.get("x-test-empty-translation").is_some() {
        return Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, "text/plain; charset=utf-8")
            .header(header::CONTENT_LENGTH, "0")
            .body(Body::empty())
            .unwrap();
    }
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "text/plain; charset=utf-8")],
        format!("translated by {model}\n"),
    )
        .into_response()
}

async fn mock_no_content(headers: HeaderMap) -> Response {
    if let Err(r) = assert_uplink_auth(&headers) {
        return *r;
    }
    StatusCode::NO_CONTENT.into_response()
}

async fn mock_chunked_trailer_text(headers: HeaderMap) -> Response {
    if let Err(r) = assert_uplink_auth(&headers) {
        return *r;
    }
    let (tx, rx) = mpsc::channel::<Result<Frame<Bytes>, std::io::Error>>(4);
    tokio::spawn(async move {
        let _ = tx
            .send(Ok(Frame::data(Bytes::from_static(
                b"plain chunked payload",
            ))))
            .await;
        let mut tr = HeaderMap::new();
        tr.insert(
            "x-stream-trailer",
            HeaderValue::from_static("passthrough-ok"),
        );
        let _ = tx.send(Ok(Frame::trailers(tr))).await;
    });
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "text/plain; charset=utf-8")
        .header(header::TRAILER, "x-stream-trailer")
        .body(Body::new(ChannelBody { rx }))
        .unwrap()
}

async fn mock_spilled_cl_json(headers: HeaderMap) -> Response {
    if let Err(r) = assert_uplink_auth(&headers) {
        return *r;
    }
    // Exact 128 KiB JSON payload delivered in two 64 KiB chunks with explicit Content-Length.
    const TOTAL: usize = 128 * 1024;
    let prefix = b"{\"blob\":\"";
    let suffix = b"\"}";
    let second_pad = TOTAL - 64 * 1024 - suffix.len();

    let mut chunk1 = Vec::with_capacity(64 * 1024);
    chunk1.extend_from_slice(prefix);
    chunk1.resize(64 * 1024, b's');
    let mut chunk2 = Vec::with_capacity(64 * 1024);
    chunk2.resize(second_pad, b's');
    chunk2.extend_from_slice(suffix);
    assert_eq!(chunk1.len() + chunk2.len(), TOTAL);

    let (tx, rx) = mpsc::channel::<Result<Frame<Bytes>, std::io::Error>>(4);
    tokio::spawn(async move {
        if tx.send(Ok(Frame::data(Bytes::from(chunk1)))).await.is_err() {
            return;
        }
        let _ = tx.send(Ok(Frame::data(Bytes::from(chunk2)))).await;
    });
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::CONTENT_LENGTH, TOTAL.to_string())
        .body(Body::new(ChannelBody { rx }))
        .unwrap()
}

async fn mock_images_generations(
    Extension(stream_gate): Extension<Arc<Notify>>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    if let Err(r) = assert_uplink_auth(&headers) {
        return *r;
    }
    let val: Value = serde_json::from_slice(&body).unwrap();
    let model = val["model"].as_str().unwrap_or_default().to_owned();
    assert!(
        !model.starts_with("spark/"),
        "gateway must strip model prefix on /v1/images/generations, got '{model}'"
    );
    assert_eq!(val["stream"], Value::Bool(true));
    assert_eq!(val["partial_images"], json!(2));

    let gated = headers.get("x-test-gated-stream").is_some();
    let oversized_first = val
        .get("test_oversized_first")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let include_oversized = val
        .get("test_oversized_final")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let (tx, rx) = mpsc::channel::<Result<Frame<Bytes>, std::io::Error>>(8);
    tokio::spawn(async move {
        let first_b64 = if oversized_first {
            "B".repeat(300 * 1024)
        } else {
            "iVBORw0KGgoAAAANSUhEUgAAAAE=".to_owned()
        };
        let ev1 = format!(
            "event: image_generation.partial_image\ndata: {{\"type\":\"image_generation.partial_image\",\"model\":\"{model}\",\"partial_image_index\":0,\"b64_json\":\"{first_b64}\"}}\n\n"
        );
        if tx.send(Ok(Frame::data(Bytes::from(ev1)))).await.is_err() {
            return;
        }
        if gated {
            stream_gate.notified().await;
        }
        let ev2 = "event: image_generation.partial_image\ndata: {\"type\":\"image_generation.partial_image\",\"partial_image_index\":1,\"b64_json\":\"iVBORw0KGgoAAAANSUhEUgAAAAI=\"}\n\n";
        if tx
            .send(Ok(Frame::data(Bytes::from_static(ev2.as_bytes()))))
            .await
            .is_err()
        {
            return;
        }
        let final_b64 = if include_oversized {
            "A".repeat(300 * 1024)
        } else {
            "iVBORw0KGgoAAAANSUhEUgAAAAM=".to_owned()
        };
        let ev3 = format!(
            "event: image_generation.completed\ndata: {{\"type\":\"image_generation.completed\",\"b64_json\":\"{final_b64}\"}}\n\n"
        );
        let _ = tx.send(Ok(Frame::data(Bytes::from(ev3)))).await;
    });
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "text/event-stream")
        .header("x-chaldea-group", "img-group-0")
        .body(Body::new(ChannelBody { rx }))
        .unwrap()
}

#[tokio::test]
async fn blocked_helios_control_routes_return_404_without_upstream_or_db_rows() {
    let gw = GatewayHarness::start(1024 * 1024).await;
    let key = gw
        .store()
        .admin()
        .create_key(CreateKeyInput {
            name: "blocked-routes-key".to_owned(),
            notes: None,
        })
        .await
        .unwrap();

    let cases: &[(Method, &str, &str)] = &[
        (Method::GET, "/v1/cache/capacity", ""),
        (
            Method::POST,
            "/v1/cache/capacity",
            r#"{"target_pages":128}"#,
        ),
        (Method::POST, "/v1/cache/reset", ""),
        (Method::GET, "/v1/sleep", ""),
        (Method::POST, "/v1/sleep", r#"{"level":2}"#),
        (Method::POST, "/v1/wake_up", ""),
        (Method::GET, "/v1/is_sleeping", ""),
        (Method::GET, "/v1/worker", ""),
        (Method::POST, "/v1/%73leep", r#"{"level":1}"#),
        (
            Method::POST,
            "/v1/cache%2fcapacity",
            r#"{"target_pages":64}"#,
        ),
        (Method::POST, "/v1/CACHE/RESET/", ""),
        (Method::GET, "/v1/./worker", ""),
        (Method::POST, "/v1/sleep?level=2", ""),
        (Method::POST, "/v1/chat/../sleep", r#"{"level":1}"#),
        (Method::GET, "/v1/models/../cache/capacity", ""),
        (Method::POST, "/v1/chat/%2e%2e/sleep", r#"{"level":1}"#),
        (Method::POST, "/v1/../v1/sleep", r#"{"level":1}"#),
        (Method::POST, "/v1%5csleep", r#"{"level":1}"#),
    ];

    for authenticated in [false, true] {
        for (method, path, payload) in cases {
            let mut req_builder = hyper::Request::builder()
                .method(method.clone())
                .uri(format!("{}{path}", gw.proxy_base));
            if authenticated {
                req_builder =
                    req_builder.header(header::AUTHORIZATION, format!("Bearer {}", key.secret));
            }
            if !payload.is_empty() {
                req_builder = req_builder.header(header::CONTENT_TYPE, "application/json");
            }
            let resp = gw
                .h1_client
                .request(req_builder.body(Body::from(*payload)).unwrap())
                .await
                .unwrap();
            assert_eq!(
                resp.status(),
                StatusCode::NOT_FOUND,
                "expected 404 for {method} {path} (authenticated={authenticated})"
            );
            assert!(
                resp.headers().get("x-chaldea-request-id").is_some(),
                "404 on blocked route {method} {path} must still include x-chaldea-request-id"
            );
            let body_json: Value =
                serde_json::from_slice(&resp.into_body().collect().await.unwrap().to_bytes())
                    .unwrap();
            assert_eq!(body_json["error"]["type"], "not_found_error");
            assert_eq!(body_json["error"]["code"], "not_found");
        }
    }

    // Blocked paths with gRPC content-type (including fallback variants like //v1/sleep and
    // /V1/sleep) must return HTTP 404 JSON consistently rather than HTTP 200 gRPC UNIMPLEMENTED.
    let grpc_blocked_paths = ["//v1/sleep", "/V1/sleep", "/v1/sleep", "/v1%5csleep"];
    for path in grpc_blocked_paths {
        let resp = gw
            .h2_client
            .request(
                hyper::Request::builder()
                    .method(Method::POST)
                    .version(Version::HTTP_2)
                    .uri(format!("{}{path}", gw.proxy_base))
                    .header(header::CONTENT_TYPE, "application/grpc")
                    .header(header::AUTHORIZATION, format!("Bearer {}", key.secret))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            resp.status(),
            StatusCode::NOT_FOUND,
            "expected HTTP 404 for gRPC-typed blocked route {path}"
        );
        assert!(
            resp.headers().get("grpc-status").is_none(),
            "blocked route {path} must not emit gRPC status headers"
        );
        assert!(
            resp.headers().get("x-chaldea-request-id").is_some(),
            "404 on gRPC-typed blocked route {path} must carry x-chaldea-request-id"
        );
        let body_json: Value =
            serde_json::from_slice(&resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
        assert_eq!(body_json["error"]["type"], "not_found_error");
        assert_eq!(body_json["error"]["code"], "not_found");
    }

    assert_eq!(
        gw.uplink_hits(),
        0,
        "blocked Helios control/internal routes must never hit upstream"
    );

    gw.store().logs().flush().await.unwrap();
    let page = gw
        .store()
        .read_pool()
        .query_requests(RequestLogFilter::default())
        .await
        .unwrap();
    assert_eq!(
        page.items.len(),
        0,
        "blocked Helios control/internal routes must never insert SQLite request_logs rows"
    );

    let expected_not_found = cases.len() * 2 + grpc_blocked_paths.len();
    let metrics_resp = gw
        .h1_client
        .request(
            hyper::Request::builder()
                .uri(format!("{}/metrics", gw.proxy_base))
                .header(header::AUTHORIZATION, format!("Bearer {METRICS_TOKEN}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(metrics_resp.status(), StatusCode::OK);
    let prom_text = String::from_utf8(
        metrics_resp
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap();
    assert!(
        prom_text.contains(&format!(
            "chaldea_gateway_requests_total{{endpoint=\"/not_found\",protocol=\"other\",status_class=\"4xx\",outcome=\"not_found\"}} {expected_not_found}"
        )),
        "expected {expected_not_found} blocked requests recorded in Prometheus not_found counter:\n{prom_text}"
    );

    // Sanity check: an allowed authenticated inference route still reaches upstream.
    let ok_models = gw
        .h1_client
        .request(
            hyper::Request::builder()
                .uri(format!("{}/v1/models", gw.proxy_base))
                .header(header::AUTHORIZATION, format!("Bearer {}", key.secret))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ok_models.status(), StatusCode::OK);
    let _ = ok_models.into_body().collect().await.unwrap();
    assert_eq!(gw.uplink_hits(), 1);

    gw.shutdown().await;
}

#[tokio::test]
async fn audio_transcriptions_multipart_prefix_rewrite_and_streaming_sse_passthrough() {
    let gw = GatewayHarness::start(4 * 1024 * 1024).await;
    let key = gw
        .store()
        .admin()
        .create_key(CreateKeyInput {
            name: "asr-key".to_owned(),
            notes: None,
        })
        .await
        .unwrap();

    // 1. Streaming SSE POST /v1/audio/transcriptions with multipart model prefix rewriting.
    let mut mp = Vec::new();
    mp.extend_from_slice(
        b"--AudioB77\r\nContent-Disposition: form-data; name=\"file\"; filename=\"clip.wav\"\r\nContent-Type: audio/wav\r\n\r\n",
    );
    mp.extend_from_slice(b"RIFF\x24\x00\x00\x00WAVEfmt \x10\x00\x00\x00\x01\x00\x01\x00");
    mp.extend_from_slice(
        b"\r\n--AudioB77\r\nContent-Disposition: form-data; name=\"model\"\r\n\r\nspark/Fun-ASR-Nano-2512\r\n",
    );
    mp.extend_from_slice(
        b"--AudioB77\r\nContent-Disposition: form-data; name=\"stream\"\r\n\r\ntrue\r\n--AudioB77--\r\n",
    );

    let resp = gw
        .h1_client
        .request(
            hyper::Request::builder()
                .method(Method::POST)
                .uri(format!("{}/v1/audio/transcriptions", gw.proxy_base))
                .header(header::AUTHORIZATION, format!("Bearer {}", key.secret))
                .header(
                    header::CONTENT_TYPE,
                    "multipart/form-data; boundary=AudioB77",
                )
                .header("x-test-gated-stream", "1")
                .body(Body::from(mp))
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

    // Read first SSE event BEFORE releasing the mock uplink gate to prove zero-delay streaming.
    let mut body = resp.into_body();
    let mut received = String::new();
    while !received.contains("\"delta\":\"hello \"") {
        let frame = tokio::time::timeout(Duration::from_secs(2), body.frame())
            .await
            .expect("first transcription SSE event must arrive before upstream closes")
            .expect("stream must not end early")
            .expect("frame ok");
        if let Ok(data) = frame.into_data() {
            received.push_str(std::str::from_utf8(&data).unwrap());
        }
    }
    assert!(received.contains("event: transcript.text.delta\n"));
    assert!(
        received.contains("\"model\":\"Fun-ASR-Nano-2512\""),
        "upstream must receive stripped model name, got:\n{received}"
    );

    // Release remaining SSE events and drain to EOF.
    gw.release_stream_gate();
    while let Some(frame_res) = tokio::time::timeout(Duration::from_secs(2), body.frame())
        .await
        .expect("remaining transcription SSE frames must finish promptly")
    {
        let frame = frame_res.unwrap();
        if let Ok(data) = frame.into_data() {
            received.push_str(std::str::from_utf8(&data).unwrap());
        }
    }
    assert!(received.contains("\"delta\":\"world\""));
    assert!(received.contains("event: transcript.text.done\n"));
    assert!(received.contains("\"text\":\"hello world\""));

    // 2. Non-streaming text/plain POST /v1/audio/translations with multipart prefix rewriting.
    let mp_trans = concat!(
        "--AudioB77\r\n",
        "Content-Disposition: form-data; name=\"file\"; filename=\"clip.wav\"\r\n",
        "Content-Type: audio/wav\r\n\r\n",
        "RIFF0000WAVEfmt ",
        "\r\n--AudioB77\r\n",
        "Content-Disposition: form-data; name=\"model\"\r\n\r\n",
        "spark/Fun-ASR-Nano-2512\r\n",
        "--AudioB77--\r\n",
    );
    let trans_resp = gw
        .h1_client
        .request(
            hyper::Request::builder()
                .method(Method::POST)
                .uri(format!("{}/v1/audio/translations", gw.proxy_base))
                .header(header::AUTHORIZATION, format!("Bearer {}", key.secret))
                .header(
                    header::CONTENT_TYPE,
                    "multipart/form-data; boundary=AudioB77",
                )
                .body(Body::from(mp_trans))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(trans_resp.status(), StatusCode::OK);
    let trans_text = String::from_utf8(
        trans_resp
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap();
    assert_eq!(trans_text, "translated by Fun-ASR-Nano-2512\n");

    // 3. Non-streaming JSON POST /v1/audio/transcriptions (stream=false) strips prefix upstream,
    //    echoes prefix in the JSON response, and records media_kind="audio_transcription".
    let mut mp_json = Vec::new();
    mp_json.extend_from_slice(
        b"--AudioB77\r\nContent-Disposition: form-data; name=\"file\"; filename=\"clip.wav\"\r\nContent-Type: audio/wav\r\n\r\n",
    );
    mp_json.extend_from_slice(b"RIFF\x24\x00\x00\x00WAVEfmt \x10\x00\x00\x00\x01\x00\x01\x00");
    mp_json.extend_from_slice(
        b"\r\n--AudioB77\r\nContent-Disposition: form-data; name=\"model\"\r\n\r\nspark/Fun-ASR-Nano-2512\r\n",
    );
    mp_json.extend_from_slice(
        b"--AudioB77\r\nContent-Disposition: form-data; name=\"stream\"\r\n\r\nfalse\r\n--AudioB77--\r\n",
    );
    let json_resp = gw
        .h1_client
        .request(
            hyper::Request::builder()
                .method(Method::POST)
                .uri(format!("{}/v1/audio/transcriptions", gw.proxy_base))
                .header(header::AUTHORIZATION, format!("Bearer {}", key.secret))
                .header(
                    header::CONTENT_TYPE,
                    "multipart/form-data; boundary=AudioB77",
                )
                .body(Body::from(mp_json))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(json_resp.status(), StatusCode::OK);
    let json_body: Value =
        serde_json::from_slice(&json_resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(json_body["model"], "spark/Fun-ASR-Nano-2512");
    assert_eq!(json_body["text"], "hello world");

    gw.store().logs().flush().await.unwrap();
    let page = gw
        .store()
        .read_pool()
        .query_requests(RequestLogFilter::default())
        .await
        .unwrap();
    assert_eq!(page.items.len(), 3);

    let asr_row = page
        .items
        .iter()
        .find(|r| r.endpoint == "/v1/audio/transcriptions" && r.streaming)
        .expect("streaming transcription request must be logged");
    assert_eq!(asr_row.protocol, "media");
    assert_eq!(asr_row.media_kind.as_deref(), Some("audio_transcription"));
    assert_eq!(
        asr_row.requested_model.as_deref(),
        Some("Fun-ASR-Nano-2512")
    );
    assert_eq!(asr_row.chaldea_group.as_deref(), Some("asr-group-0"));
    assert!(asr_row.streaming);
    assert_eq!(asr_row.status, 200);
    assert!(asr_row.ttft_ms.is_some());

    let asr_json_row = page
        .items
        .iter()
        .find(|r| r.endpoint == "/v1/audio/transcriptions" && !r.streaming)
        .expect("non-streaming JSON transcription request must be logged");
    assert_eq!(asr_json_row.protocol, "media");
    assert_eq!(
        asr_json_row.media_kind.as_deref(),
        Some("audio_transcription")
    );
    assert_eq!(
        asr_json_row.requested_model.as_deref(),
        Some("Fun-ASR-Nano-2512")
    );
    assert_eq!(
        asr_json_row.served_model.as_deref(),
        Some("Fun-ASR-Nano-2512")
    );
    assert_eq!(asr_json_row.status, 200);
    assert_eq!(asr_json_row.error_code, None);

    let trans_row = page
        .items
        .iter()
        .find(|r| r.endpoint == "/v1/audio/translations")
        .expect("translation request must be logged");
    assert_eq!(trans_row.protocol, "media");
    assert_eq!(trans_row.media_kind.as_deref(), Some("audio_transcription"));
    assert_eq!(
        trans_row.requested_model.as_deref(),
        Some("Fun-ASR-Nano-2512")
    );
    assert_eq!(trans_row.status, 200);

    let metrics_resp = gw
        .h1_client
        .request(
            hyper::Request::builder()
                .uri(format!("{}/metrics", gw.proxy_base))
                .header(header::AUTHORIZATION, format!("Bearer {METRICS_TOKEN}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let prom_text = String::from_utf8(
        metrics_resp
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap();
    assert!(
        prom_text.contains(
            "chaldea_gateway_media_requests_total{media_kind=\"audio_transcription\",status_class=\"2xx\"} 3"
        ),
        "expected audio_transcription media counter in /metrics:\n{prom_text}"
    );
    assert!(
        prom_text.contains("chaldea_gateway_parse_fallbacks_total 0"),
        "audio transcription SSE passthrough must not increment parse_fallbacks_total:\n{prom_text}"
    );

    gw.shutdown().await;
}

#[tokio::test]
async fn images_generations_partial_images_streaming_sse_passthrough() {
    let gw = GatewayHarness::start(4 * 1024 * 1024).await;
    let key = gw
        .store()
        .admin()
        .create_key(CreateKeyInput {
            name: "image-stream-key".to_owned(),
            notes: None,
        })
        .await
        .unwrap();

    let resp = gw
        .h1_client
        .request(
            hyper::Request::builder()
                .method(Method::POST)
                .uri(format!("{}/v1/images/generations", gw.proxy_base))
                .header(header::AUTHORIZATION, format!("Bearer {}", key.secret))
                .header(header::CONTENT_TYPE, "application/json")
                .header("x-test-gated-stream", "1")
                .body(Body::from(
                    json!({
                        "model": "spark/FLUX.1-schnell",
                        "prompt": "a red fox in snow",
                        "stream": true,
                        "partial_images": 2,
                        "test_oversized_first": true,
                        "test_oversized_final": true
                    })
                    .to_string(),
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

    // Oversized (>256 KiB) first partial_image SSE event must arrive immediately before
    // upstream sends subsequent events and without triggering SseTransformBody line spill.
    let expected_first_b64 = "B".repeat(300 * 1024);
    let mut body = resp.into_body();
    let mut received = String::new();
    while !received.contains(&expected_first_b64) {
        let frame = tokio::time::timeout(Duration::from_secs(2), body.frame())
            .await
            .expect("first partial_image SSE event must arrive without waiting for EOF")
            .expect("stream must not end early")
            .expect("frame ok");
        if let Ok(data) = frame.into_data() {
            received.push_str(std::str::from_utf8(&data).unwrap());
        }
    }
    assert!(received.contains("event: image_generation.partial_image\n"));
    assert!(received.contains("\"model\":\"FLUX.1-schnell\""));
    assert!(received.contains("\"partial_image_index\":0"));

    // Release second (small) partial image + >256 KiB completed image event and confirm lossless delivery.
    gw.release_stream_gate();
    while let Some(frame_res) = tokio::time::timeout(Duration::from_secs(2), body.frame())
        .await
        .expect("remaining image SSE frames must complete promptly")
    {
        let frame = frame_res.unwrap();
        if let Ok(data) = frame.into_data() {
            received.push_str(std::str::from_utf8(&data).unwrap());
        }
    }
    assert!(received.contains("\"partial_image_index\":1"));
    assert!(received.contains("event: image_generation.completed\n"));
    let expected_big_b64 = "A".repeat(300 * 1024);
    assert!(
        received.contains(&expected_big_b64),
        "oversized (>256 KiB) completed image SSE event must pass through intact"
    );

    gw.store().logs().flush().await.unwrap();
    let page = gw
        .store()
        .read_pool()
        .query_requests(RequestLogFilter::default())
        .await
        .unwrap();
    assert_eq!(page.items.len(), 1);
    let img_row = &page.items[0];
    assert_eq!(img_row.endpoint, "/v1/images/generations");
    assert_eq!(img_row.protocol, "media");
    assert_eq!(img_row.media_kind.as_deref(), Some("image"));
    assert_eq!(img_row.requested_model.as_deref(), Some("FLUX.1-schnell"));
    assert_eq!(img_row.chaldea_group.as_deref(), Some("img-group-0"));
    assert!(img_row.streaming);
    assert_eq!(img_row.status, 200);
    assert_eq!(img_row.error_code, None);
    assert!(img_row.ttft_ms.is_some());

    let metrics_resp = gw
        .h1_client
        .request(
            hyper::Request::builder()
                .uri(format!("{}/metrics", gw.proxy_base))
                .header(header::AUTHORIZATION, format!("Bearer {METRICS_TOKEN}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let prom_text = String::from_utf8(
        metrics_resp
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap();
    assert!(
        prom_text.contains("chaldea_gateway_parse_fallbacks_total 0"),
        "passthrough SSE bypass must not increment parse_fallbacks_total on >256 KiB SSE frames:\n{prom_text}"
    );

    gw.shutdown().await;
}

#[tokio::test]
async fn passthrough_empty_204_trailers_and_spilled_cl_log_true_status_not_499() {
    // 128 KiB global body budget (2 x 64 KiB permits) lets us deterministically trigger
    // BufferedOrSpilled::Spilled on a 128 KiB Content-Length JSON response while one permit is held.
    let gw =
        GatewayHarness::start_with_budget(512 * 1024, 128 * 1024, Duration::from_secs(2)).await;
    let key = gw
        .store()
        .admin()
        .create_key(CreateKeyInput {
            name: "passthrough-eos-key".to_owned(),
            notes: None,
        })
        .await
        .unwrap();

    // 1. Silent POST /v1/audio/translations returning 200 OK with Content-Length: 0.
    let mp_empty = concat!(
        "--EmptyB1\r\n",
        "Content-Disposition: form-data; name=\"file\"; filename=\"silence.wav\"\r\n",
        "Content-Type: audio/wav\r\n\r\n",
        "RIFF0000WAVEfmt ",
        "\r\n--EmptyB1\r\n",
        "Content-Disposition: form-data; name=\"model\"\r\n\r\n",
        "spark/Fun-ASR-Nano-2512\r\n",
        "--EmptyB1--\r\n",
    );
    let empty_resp = gw
        .h1_client
        .request(
            hyper::Request::builder()
                .method(Method::POST)
                .uri(format!("{}/v1/audio/translations", gw.proxy_base))
                .header(header::AUTHORIZATION, format!("Bearer {}", key.secret))
                .header(
                    header::CONTENT_TYPE,
                    "multipart/form-data; boundary=EmptyB1",
                )
                .header("x-test-empty-translation", "1")
                .body(Body::from(mp_empty))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(empty_resp.status(), StatusCode::OK);
    let empty_bytes = empty_resp.into_body().collect().await.unwrap().to_bytes();
    assert!(empty_bytes.is_empty());

    // 2. 204 No Content response dropped immediately by Hyper without polling body frames.
    let no_content_resp = gw
        .h1_client
        .request(
            hyper::Request::builder()
                .method(Method::POST)
                .uri(format!("{}/v1/no-content", gw.proxy_base))
                .header(header::AUTHORIZATION, format!("Bearer {}", key.secret))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(no_content_resp.status(), StatusCode::NO_CONTENT);
    let nc_bytes = no_content_resp
        .into_body()
        .collect()
        .await
        .unwrap()
        .to_bytes();
    assert!(nc_bytes.is_empty());

    // 3. Chunked non-JSON response carrying HTTP/1.1 trailers through PassthroughTapBody.
    let trailer_resp = gw
        .h1_client
        .request(
            hyper::Request::builder()
                .uri(format!("{}/v1/chunked-trailer-text", gw.proxy_base))
                .header(header::AUTHORIZATION, format!("Bearer {}", key.secret))
                .header(header::TE, "trailers")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(trailer_resp.status(), StatusCode::OK);
    let trailer_collected = trailer_resp.into_body().collect().await.unwrap();
    assert_eq!(
        trailer_collected
            .trailers()
            .and_then(|t| t.get("x-stream-trailer"))
            .and_then(|v| v.to_str().ok()),
        Some("passthrough-ok")
    );
    assert_eq!(&trailer_collected.to_bytes()[..], b"plain chunked payload");

    // 4. Spilled Content-Length JSON response through PassthroughTapBody<SpilledBody<_>>.
    //    Hold 1 of 2 budget permits (64 KiB) with an in-flight request body so a 128 KiB
    //    Content-Length JSON response enters read_bounded_or_spill and spills on chunk 2.
    let (slow_tx, slow_rx) = mpsc::channel::<Result<Frame<Bytes>, std::io::Error>>(4);
    slow_tx
        .send(Ok(Frame::data(Bytes::from_static(b"p"))))
        .await
        .unwrap();
    let slow_client = gw.h1_client.clone();
    let slow_uri = format!("{}/v1/echo-headers", gw.proxy_base);
    let slow_auth = format!("Bearer {}", key.secret);
    let slow_task = tokio::spawn(async move {
        let resp = slow_client
            .request(
                hyper::Request::builder()
                    .method(Method::POST)
                    .uri(slow_uri)
                    .header(header::AUTHORIZATION, slow_auth)
                    .header(header::CONTENT_TYPE, "application/octet-stream")
                    .header(header::CONTENT_LENGTH, "65536")
                    .body(Body::new(ChannelBody { rx: slow_rx }))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let _ = resp.into_body().collect().await.unwrap();
    });

    // Wait until the slow request holds its 64 KiB budget permit.
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let prom = gw
                .h1_client
                .request(
                    hyper::Request::builder()
                        .uri(format!("{}/metrics", gw.proxy_base))
                        .header(header::AUTHORIZATION, format!("Bearer {METRICS_TOKEN}"))
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            let text = String::from_utf8(
                prom.into_body()
                    .collect()
                    .await
                    .unwrap()
                    .to_bytes()
                    .to_vec(),
            )
            .unwrap();
            if text.contains("chaldea_gateway_body_budget_used_bytes 65536") {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("in-flight request must reserve 64 KiB budget permit");

    let spilled_resp = gw
        .h1_client
        .request(
            hyper::Request::builder()
                .uri(format!("{}/v1/spilled-cl-json", gw.proxy_base))
                .header(header::AUTHORIZATION, format!("Bearer {}", key.secret))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(spilled_resp.status(), StatusCode::OK);
    assert_eq!(
        spilled_resp
            .headers()
            .get(header::CONTENT_LENGTH)
            .and_then(|v| v.to_str().ok()),
        Some("131072")
    );
    let spilled_bytes = spilled_resp.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(spilled_bytes.len(), 128 * 1024);

    // Finish the slow request and release its permit.
    slow_tx
        .send(Ok(Frame::data(Bytes::from(vec![b'p'; 65535]))))
        .await
        .unwrap();
    drop(slow_tx);
    slow_task.await.unwrap();

    // Confirm SpilledBody ran (tap_budget incremented) and active_streams returned to 0.
    let metrics_resp = gw
        .h1_client
        .request(
            hyper::Request::builder()
                .uri(format!("{}/metrics", gw.proxy_base))
                .header(header::AUTHORIZATION, format!("Bearer {METRICS_TOKEN}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let prom_text = String::from_utf8(
        metrics_resp
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap();
    assert!(
        prom_text.contains("chaldea_gateway_admission_rejected_total{reason=\"tap_budget\"} 1"),
        "expected spilled Content-Length JSON to exercise SpilledBody tap_budget path:\n{prom_text}"
    );
    assert!(
        prom_text.contains("chaldea_gateway_active_streams 0"),
        "active_streams must return to 0 after all responses finish:\n{prom_text}"
    );

    gw.store().logs().flush().await.unwrap();
    let page = gw
        .store()
        .read_pool()
        .query_requests(RequestLogFilter::default())
        .await
        .unwrap();
    assert_eq!(page.items.len(), 5);
    assert!(
        page.items
            .iter()
            .all(|r| r.status != 499 && r.error_code.is_none()),
        "none of the clean passthrough responses may log 499 client_disconnected: {:?}",
        page.items
    );

    let empty_row = page
        .items
        .iter()
        .find(|r| r.endpoint == "/v1/audio/translations")
        .expect("empty Content-Length: 0 translation row");
    assert_eq!(empty_row.status, 200);
    assert_eq!(empty_row.bytes_out, 0);

    let nc_row = page
        .items
        .iter()
        .find(|r| r.status == 204)
        .expect("204 No Content row");
    assert_eq!(nc_row.bytes_out, 0);

    let trailer_row = page
        .items
        .iter()
        .find(|r| r.bytes_out == b"plain chunked payload".len() as u64)
        .expect("chunked trailer text row");
    assert_eq!(trailer_row.status, 200);

    let spilled_row = page
        .items
        .iter()
        .find(|r| r.bytes_out == (128 * 1024) as u64)
        .expect("spilled Content-Length JSON row");
    assert_eq!(spilled_row.status, 200);

    gw.shutdown().await;
}

async fn mock_stalled_json(headers: HeaderMap) -> Response {
    if let Err(r) = assert_uplink_auth(&headers) {
        return *r;
    }
    let (tx, rx) = mpsc::channel::<Result<Frame<Bytes>, std::io::Error>>(4);
    tokio::spawn(async move {
        let _ = tx
            .send(Ok(Frame::data(Bytes::from_static(b"{\"partial\":"))))
            .await;
        // Hold the channel open without sending further bytes so frame timeout expires.
        tokio::time::sleep(Duration::from_secs(10)).await;
        drop(tx);
    });
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::new(ChannelBody { rx }))
        .unwrap()
}

async fn mock_trickle_json(headers: HeaderMap) -> Response {
    if let Err(r) = assert_uplink_auth(&headers) {
        return *r;
    }
    let (tx, rx) = mpsc::channel::<Result<Frame<Bytes>, std::io::Error>>(4);
    tokio::spawn(async move {
        if tx
            .send(Ok(Frame::data(Bytes::from_static(b"{\"data\":\""))))
            .await
            .is_err()
        {
            return;
        }
        loop {
            tokio::time::sleep(Duration::from_millis(15)).await;
            if tx
                .send(Ok(Frame::data(Bytes::from_static(b"a"))))
                .await
                .is_err()
            {
                break;
            }
        }
    });
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::new(ChannelBody { rx }))
        .unwrap()
}

#[tokio::test]
async fn grpc_pre_method_auth_duplicate_content_type_and_identity_only_encoding() {
    let gw = GatewayHarness::start(1024 * 1024).await;
    let key = gw
        .store()
        .admin()
        .create_key(CreateKeyInput {
            name: "grpc-hardening".to_owned(),
            notes: None,
        })
        .await
        .unwrap();

    // 1. Unauthenticated probe to unknown ContinuationService method returns UNAUTHENTICATED (16)
    //    and increments auth_rejected without inserting a SQLite row.
    let unauth_unknown = gw
        .h2_client
        .request(
            hyper::Request::builder()
                .method(Method::POST)
                .version(Version::HTTP_2)
                .uri(format!(
                    "{}/flare.continuations.v1.ContinuationService/NoSuchMethod",
                    gw.proxy_base
                ))
                .header(header::CONTENT_TYPE, "application/grpc")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(unauth_unknown.status(), StatusCode::OK);
    assert_eq!(unauth_unknown.headers().get("grpc-status").unwrap(), "16");

    // 2. Authenticated call to unknown ContinuationService method returns UNIMPLEMENTED (12).
    let auth_unknown = gw
        .h2_client
        .request(
            hyper::Request::builder()
                .method(Method::POST)
                .version(Version::HTTP_2)
                .uri(format!(
                    "{}/flare.continuations.v1.ContinuationService/NoSuchMethod",
                    gw.proxy_base
                ))
                .header(header::AUTHORIZATION, format!("Bearer {}", key.secret))
                .header(header::CONTENT_TYPE, "application/grpc")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(auth_unknown.status(), StatusCode::OK);
    assert_eq!(auth_unknown.headers().get("grpc-status").unwrap(), "12");

    // 3. Duplicate Content-Type headers are rejected with 400 on HTTP (OpenAI & Anthropic)
    //    and INVALID_ARGUMENT (3) on gRPC without hitting upstream.
    let dup_http = gw
        .h1_client
        .request(
            hyper::Request::builder()
                .method(Method::POST)
                .uri(format!("{}/v1/chat/completions", gw.proxy_base))
                .header(header::AUTHORIZATION, format!("Bearer {}", key.secret))
                .header(header::CONTENT_TYPE, "application/json")
                .header(header::CONTENT_TYPE, "multipart/form-data; boundary=B")
                .body(Body::from("{}"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(dup_http.status(), StatusCode::BAD_REQUEST);
    let dup_http_json: Value =
        serde_json::from_slice(&dup_http.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(dup_http_json["error"]["code"], "invalid_content_type");

    let dup_anth = gw
        .h1_client
        .request(
            hyper::Request::builder()
                .method(Method::POST)
                .uri(format!("{}/v1/messages", gw.proxy_base))
                .header("x-api-key", &key.secret)
                .header(header::CONTENT_TYPE, "application/json")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from("{}"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(dup_anth.status(), StatusCode::BAD_REQUEST);
    let dup_anth_json: Value =
        serde_json::from_slice(&dup_anth.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(dup_anth_json["type"], "error");
    assert_eq!(dup_anth_json["error"]["type"], "invalid_request_error");

    let dup_grpc = gw
        .h2_client
        .request(
            hyper::Request::builder()
                .method(Method::POST)
                .version(Version::HTTP_2)
                .uri(format!(
                    "{}/flare.continuations.v1.ContinuationService/GetCapabilities",
                    gw.proxy_base
                ))
                .header(header::AUTHORIZATION, format!("Bearer {}", key.secret))
                .header(header::CONTENT_TYPE, "application/grpc")
                .header(header::CONTENT_TYPE, "application/grpc")
                .body(Body::from(grpc_frame(b"")))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(dup_grpc.status(), StatusCode::OK);
    assert_eq!(dup_grpc.headers().get("grpc-status").unwrap(), "3");

    // 4. Non-identity grpc-encoding header returns UNIMPLEMENTED (12) + grpc-accept-encoding: identity.
    for method in ["GetCapabilities", "Session"] {
        let comp_hdr = gw
            .h2_client
            .request(
                hyper::Request::builder()
                    .method(Method::POST)
                    .version(Version::HTTP_2)
                    .uri(format!(
                        "{}/flare.continuations.v1.ContinuationService/{method}",
                        gw.proxy_base
                    ))
                    .header(header::AUTHORIZATION, format!("Bearer {}", key.secret))
                    .header(header::CONTENT_TYPE, "application/grpc")
                    .header("grpc-encoding", "gzip")
                    .body(Body::from(grpc_frame(b"")))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(comp_hdr.status(), StatusCode::OK);
        assert_eq!(comp_hdr.headers().get("grpc-status").unwrap(), "12");
        assert_eq!(
            comp_hdr.headers().get("grpc-accept-encoding").unwrap(),
            "identity"
        );
    }

    // 5. Compressed gRPC frame (`compressed == 1`) with absent grpc-encoding header fails closed
    //    on unary GetCapabilities (before contacting upstream) with UNIMPLEMENTED (12) + identity header.
    let mut compressed_wire = vec![1u8, 0, 0, 0, 4];
    compressed_wire.extend_from_slice(b"gzip");
    let comp_unary = gw
        .h2_client
        .request(
            hyper::Request::builder()
                .method(Method::POST)
                .version(Version::HTTP_2)
                .uri(format!(
                    "{}/flare.continuations.v1.ContinuationService/GetCapabilities",
                    gw.proxy_base
                ))
                .header(header::AUTHORIZATION, format!("Bearer {}", key.secret))
                .header(header::CONTENT_TYPE, "application/grpc")
                .body(Body::from(compressed_wire.clone()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(comp_unary.status(), StatusCode::OK);
    assert_eq!(comp_unary.headers().get("grpc-status").unwrap(), "12");
    assert_eq!(
        comp_unary.headers().get("grpc-accept-encoding").unwrap(),
        "identity"
    );

    assert_eq!(
        gw.uplink_hits(),
        0,
        "header and unary pre-upstream rejections must not reach uplink"
    );

    // 6. Compressed gRPC frame on streaming Append is rejected by RequestHeaderTap with
    //    UNIMPLEMENTED (12) + grpc-accept-encoding: identity.
    let comp_stream = gw
        .h2_client
        .request(
            hyper::Request::builder()
                .method(Method::POST)
                .version(Version::HTTP_2)
                .uri(format!(
                    "{}/flare.continuations.v1.ContinuationService/Append",
                    gw.proxy_base
                ))
                .header(header::AUTHORIZATION, format!("Bearer {}", key.secret))
                .header(header::CONTENT_TYPE, "application/grpc")
                .body(Body::from(compressed_wire))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(comp_stream.status(), StatusCode::OK);
    assert_eq!(comp_stream.headers().get("grpc-status").unwrap(), "12");
    assert_eq!(
        comp_stream.headers().get("grpc-accept-encoding").unwrap(),
        "identity"
    );

    // 7. Explicit `grpc-encoding: identity` succeeds normally.
    let ok_identity = gw
        .h2_client
        .request(
            hyper::Request::builder()
                .method(Method::POST)
                .version(Version::HTTP_2)
                .uri(format!(
                    "{}/flare.continuations.v1.ContinuationService/GetCapabilities",
                    gw.proxy_base
                ))
                .header(header::AUTHORIZATION, format!("Bearer {}", key.secret))
                .header(header::CONTENT_TYPE, "application/grpc")
                .header("grpc-encoding", "identity")
                .body(Body::from(grpc_frame(b"")))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ok_identity.status(), StatusCode::OK);
    let ok_collected = ok_identity.into_body().collect().await.unwrap();
    assert_eq!(
        ok_collected
            .trailers()
            .and_then(|t| t.get("grpc-status"))
            .and_then(|v| v.to_str().ok()),
        Some("0")
    );

    // Verify Prometheus recorded auth_rejected for the unauthenticated unknown method probe.
    let prom = gw
        .h1_client
        .request(
            hyper::Request::builder()
                .uri(format!("{}/metrics", gw.proxy_base))
                .header(header::AUTHORIZATION, format!("Bearer {METRICS_TOKEN}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let prom_text = String::from_utf8(
        prom.into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap();
    assert!(
        prom_text.contains(
            "chaldea_gateway_requests_total{endpoint=\"/flare.continuations.v1.ContinuationService/*\",protocol=\"continuations\",status_class=\"grpc_err\",outcome=\"auth_rejected\"} 1"
        ),
        "expected auth_rejected counter for unauthenticated unknown method:\n{prom_text}"
    );

    gw.shutdown().await;
}

#[tokio::test]
async fn buffered_json_response_deadlines_return_504_upstream_timeout() {
    let gw = GatewayHarness::start_with_response_timeouts(
        Duration::from_millis(60),
        Duration::from_millis(160),
    )
    .await;
    let key = gw
        .store()
        .admin()
        .create_key(CreateKeyInput {
            name: "resp-timeout-key".to_owned(),
            notes: None,
        })
        .await
        .unwrap();

    for path in ["/v1/stalled-json", "/v1/trickle-json"] {
        let resp = gw
            .h1_client
            .request(
                hyper::Request::builder()
                    .uri(format!("{}{path}", gw.proxy_base))
                    .header(header::AUTHORIZATION, format!("Bearer {}", key.secret))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            resp.status(),
            StatusCode::GATEWAY_TIMEOUT,
            "expected 504 on {path}"
        );
        let j: Value =
            serde_json::from_slice(&resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
        assert_eq!(j["error"]["code"], "upstream_timeout");
    }

    gw.store().logs().flush().await.unwrap();
    let page = gw
        .store()
        .read_pool()
        .query_requests(RequestLogFilter::default())
        .await
        .unwrap();
    assert_eq!(page.items.len(), 2);
    for row in &page.items {
        assert_eq!(row.status, 504);
        assert_eq!(row.error_code.as_deref(), Some("upstream_timeout"));
    }

    gw.shutdown().await;
}

#[tokio::test]
async fn body_budget_post_rewrite_growth_fails_closed_with_503() {
    // 128 KiB total budget (2 x 64 KiB permits).
    let gw =
        GatewayHarness::start_with_budget(512 * 1024, 128 * 1024, Duration::from_millis(50)).await;
    let key = gw
        .store()
        .admin()
        .create_key(CreateKeyInput {
            name: "rewrite-grow-key".to_owned(),
            notes: None,
        })
        .await
        .unwrap();

    // Hold 1 of 2 permits (64 KiB) with an in-flight request body so only 1 permit remains free.
    let (slow_tx, slow_rx) = mpsc::channel::<Result<Frame<Bytes>, std::io::Error>>(4);
    slow_tx
        .send(Ok(Frame::data(Bytes::from_static(b"p"))))
        .await
        .unwrap();
    let slow_client = gw.h1_client.clone();
    let slow_uri = format!("{}/v1/echo-headers", gw.proxy_base);
    let slow_auth = format!("Bearer {}", key.secret);
    let slow_task = tokio::spawn(async move {
        let resp = slow_client
            .request(
                hyper::Request::builder()
                    .method(Method::POST)
                    .uri(slow_uri)
                    .header(header::AUTHORIZATION, slow_auth)
                    .header(header::CONTENT_TYPE, "application/octet-stream")
                    .header(header::CONTENT_LENGTH, "65536")
                    .body(Body::new(ChannelBody { rx: slow_rx }))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let _ = resp.into_body().collect().await.unwrap();
    });

    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let prom = gw
                .h1_client
                .request(
                    hyper::Request::builder()
                        .uri(format!("{}/metrics", gw.proxy_base))
                        .header(header::AUTHORIZATION, format!("Bearer {METRICS_TOKEN}"))
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            let text = String::from_utf8(
                prom.into_body()
                    .collect()
                    .await
                    .unwrap()
                    .to_bytes()
                    .to_vec(),
            )
            .unwrap();
            if text.contains("chaldea_gateway_body_budget_used_bytes 65536") {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("in-flight request must hold 64 KiB budget permit");

    // 1. JSON request body (65,530 bytes <= 64 KiB) grows past 64 KiB after injecting
    //    `stream_options.include_usage: true` -> fails closed with 503 body_budget_exhausted.
    let req_template = r#"{"model":"qwen3-32b","stream":true,"pad":""}"#;
    let req_pad = 65_530 - req_template.len();
    let grow_req_json = format!(
        r#"{{"model":"qwen3-32b","stream":true,"pad":"{}"}}"#,
        "x".repeat(req_pad)
    );
    assert_eq!(grow_req_json.len(), 65_530);

    let req_grow_resp = gw
        .h1_client
        .request(
            hyper::Request::builder()
                .method(Method::POST)
                .uri(format!("{}/v1/chat/completions", gw.proxy_base))
                .header(header::AUTHORIZATION, format!("Bearer {}", key.secret))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(grow_req_json))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(req_grow_resp.status(), StatusCode::SERVICE_UNAVAILABLE);
    let rj: Value = serde_json::from_slice(
        &req_grow_resp
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes(),
    )
    .unwrap();
    assert_eq!(rj["error"]["code"], "body_budget_exhausted");

    // 2. Catalog response (65,534 bytes <= 64 KiB) grows past 64 KiB after prefixing
    //    `spark/` -> fails closed with 503 body_budget_exhausted and never leaks bare IDs.
    let cat_grow_resp = gw
        .h1_client
        .request(
            hyper::Request::builder()
                .uri(format!("{}/v1/models?mode=rewrite_grow", gw.proxy_base))
                .header(header::AUTHORIZATION, format!("Bearer {}", key.secret))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(cat_grow_resp.status(), StatusCode::SERVICE_UNAVAILABLE);
    let cat_text = String::from_utf8(
        cat_grow_resp
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap();
    assert!(!cat_text.contains("\"id\":\"m\""));
    let cj: Value = serde_json::from_str(&cat_text).unwrap();
    assert_eq!(cj["error"]["code"], "body_budget_exhausted");

    // Finish slow request and verify budget gauge returns to 0 with 2 body_budget rejections.
    slow_tx
        .send(Ok(Frame::data(Bytes::from(vec![b'p'; 65535]))))
        .await
        .unwrap();
    drop(slow_tx);
    slow_task.await.unwrap();

    let prom = gw
        .h1_client
        .request(
            hyper::Request::builder()
                .uri(format!("{}/metrics", gw.proxy_base))
                .header(header::AUTHORIZATION, format!("Bearer {METRICS_TOKEN}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let prom_text = String::from_utf8(
        prom.into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap();
    assert!(prom_text.contains("chaldea_gateway_body_budget_used_bytes 0"));
    assert!(
        prom_text.contains("chaldea_gateway_admission_rejected_total{reason=\"body_budget\"} 2")
    );

    gw.shutdown().await;
}

#[tokio::test]
async fn admin_usage_coalesces_unrouted_errors_and_reconciles_unknown_filter() {
    let gw = GatewayHarness::start(1024 * 1024).await;
    let key = gw
        .store()
        .admin()
        .create_key(CreateKeyInput {
            name: "admin-rollup".to_owned(),
            notes: None,
        })
        .await
        .unwrap();

    for bogus in ["bogus-a", "bogus-b", "bogus-c"] {
        let resp = gw
            .h1_client
            .request(
                hyper::Request::builder()
                    .uri(format!("{}/v1/models/{bogus}", gw.proxy_base))
                    .header(header::AUTHORIZATION, format!("Bearer {}", key.secret))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::NOT_FOUND);
        let _ = resp.into_body().collect().await.unwrap();
    }

    gw.store().logs().flush().await.unwrap();

    let usage_resp = gw
        .h1_client
        .request(
            hyper::Request::builder()
                .uri(format!("{}/admin/usage", gw.admin_base))
                .header("x-chaldea-admin-token", ADMIN_TOKEN)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(usage_resp.status(), StatusCode::OK);
    let usage_json: Value =
        serde_json::from_slice(&usage_resp.into_body().collect().await.unwrap().to_bytes())
            .unwrap();
    let top_models = usage_json["top_models"].as_array().unwrap();
    assert_eq!(top_models.len(), 1);
    assert_eq!(top_models[0]["model"], "_unknown");
    assert_eq!(top_models[0]["requests"], 3);
    assert_eq!(top_models[0]["errors"], 3);

    let reqs_resp = gw
        .h1_client
        .request(
            hyper::Request::builder()
                .uri(format!("{}/admin/requests?model=_unknown", gw.admin_base))
                .header("x-chaldea-admin-token", ADMIN_TOKEN)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(reqs_resp.status(), StatusCode::OK);
    let reqs_json: Value =
        serde_json::from_slice(&reqs_resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(reqs_json["requests"].as_array().unwrap().len(), 3);

    gw.shutdown().await;
}
