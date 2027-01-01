//! End-to-end integration test spanning real `chaldea-gateway` and `chaldea uplink`
//! subprocesses over ephemeral loopback ports against an in-process dual HTTP/1.1 + HTTP/2
//! (`h2c`) stub rank-0 Helios server.
//!
//! Verifies virtual-key enforcement, model-ID prefixing and stripping, `/v1/tokenize` ->
//! `/tokenize` rewriting, logical `Host` / `:authority` preservation across `orbit.toml`
//! address resolution, streaming SSE usage extraction, multipart `model` field excision on
//! `/v1/audio/voices`, blocked control-path rejection (raw and double-encoded), HTTP/2
//! `ContinuationService` RPCs (`CreateContinuation`, pinned `GetContinuation`, unpinned root
//! `Append`, and fail-closed `grpc-encoding: gzip` rejection), `request_logs` vs `usage_hourly`
//! `_unknown` error bucketing, and clean process shutdown with SQLite WAL truncation.

use std::fs::{self, File};
use std::io::Read;
use std::net::TcpListener as StdTcpListener;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::os::unix::fs::PermissionsExt;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Once};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use axum::Router;
use axum::body::{Body, Bytes};
use axum::extract::{Path as AxumPath, Request, State};
use axum::http::{HeaderMap, HeaderValue, Method, StatusCode, Version, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{any, get, post};
use chaldea_prism::grpc::{
    ContinuationRpc, GRPC_STATUS_INVALID_ARGUMENT, GRPC_STATUS_NOT_FOUND,
    GRPC_STATUS_UNIMPLEMENTED, GrpcFramePeek, peek_grpc_frame,
};
use chaldea_prism::headers::{
    HEADER_CHALDEA_MODEL, HEADER_GRPC_ACCEPT_ENCODING, HEADER_GRPC_ENCODING,
};
use chaldea_prism::multipart::{extract_multipart_boundary_from_headers, scan_multipart_field};
use chaldea_prism::proto::{
    ContinuationIdPeek, classify_request_continuation_id, parse_append_response,
    parse_continuation_response, peek_continuation_id,
};
use http_body::{Body as HttpBody, Frame};
use http_body_util::BodyExt;
use hyper_util::client::legacy::Client;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::{TokioExecutor, TokioIo, TokioTimer};
use hyper_util::server::conn::auto::Builder as AutoServerBuilder;
use hyper_util::service::TowerToHyperService;
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::sync::mpsc;

const UPLINK_INFER_KEY: &str = "sk-uplink-infer-seam";
const GATEWAY_ADMIN_TOKEN: &str = "seam-test-admin-token";
const MODEL_PREFIX: &str = "spark/";
const SERVED_MODEL: &str = "DeepSeek-V4";
const CONTINUATION_ID: &str = "cont-seam-1";
const ROOT_APPEND_CONT_ID: &str = "cont-seam-root-2";
const MULTIPART_BOUNDARY: &str = "----chaldea-seam-boundary";

/// Minimal valid 44-byte RIFF/WAVE header followed by 8 bytes of silent PCM samples.
const SAMPLE_WAV_BYTES: &[u8] = b"RIFF\x2c\x00\x00\x00WAVEfmt \x10\x00\x00\x00\x01\x00\x01\x00\x80\x3e\x00\x00\x00\x7d\x00\x00\x02\x00\x10\x00data\x08\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00";

// ---- RAII temp directory, child process, and server guards ----

struct TempDir(PathBuf);

impl TempDir {
    fn new(name: &str) -> Self {
        static N: AtomicU64 = AtomicU64::new(0);
        let p = std::env::temp_dir().join(format!(
            "chaldea-seam-{name}-{}-{}",
            std::process::id(),
            N.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = fs::remove_dir_all(&p);
        fs::create_dir_all(&p).expect("create temp dir");
        fs::set_permissions(&p, fs::Permissions::from_mode(0o700)).expect("chmod 0700 temp dir");
        Self(p)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

/// RAII wrapper ensuring spawned subprocesses (and, when configured, their process group) are
/// killed and reaped on panic or early return so no child process leaks.
struct ChildGuard {
    label: &'static str,
    child: Option<Child>,
    kill_process_group: bool,
}

impl ChildGuard {
    fn new(label: &'static str, child: Child, kill_process_group: bool) -> Self {
        Self {
            label,
            child: Some(child),
            kill_process_group,
        }
    }

    fn try_wait(&mut self) -> Option<ExitStatus> {
        self.child
            .as_mut()
            .and_then(|c| c.try_wait().expect("try_wait child"))
    }

    /// Trigger graceful shutdown on a child started with `--lifecycle-stdin` by closing stdin.
    async fn shutdown_stdin_eof(mut self, timeout: Duration) -> ExitStatus {
        let mut child = self.child.take().expect("child already reaped");
        drop(child.stdin.take());
        let label = self.label;
        let wait_res = tokio::time::timeout(
            timeout,
            tokio::task::spawn_blocking(move || child.wait().expect("wait child")),
        )
        .await;
        match wait_res {
            Ok(Ok(status)) => status,
            Ok(Err(join_err)) => panic!("{label} wait task panicked: {join_err}"),
            Err(_) => panic!("{label} did not shut down within {timeout:?} after stdin EOF"),
        }
    }

    /// Trigger graceful shutdown via `SIGTERM` and wait for clean exit.
    async fn shutdown_sigterm(mut self, timeout: Duration) -> ExitStatus {
        let mut child = self.child.take().expect("child already reaped");
        let pid = child.id() as libc::pid_t;
        let kill_pg = self.kill_process_group;
        let label = self.label;
        unsafe {
            libc::kill(pid, libc::SIGTERM);
        }
        let wait_res = tokio::time::timeout(
            timeout,
            tokio::task::spawn_blocking(move || child.wait().expect("wait child")),
        )
        .await;
        if kill_pg {
            // Reap any lingering process-group children (for example, fake-flare).
            unsafe {
                libc::kill(-pid, libc::SIGKILL);
            }
        }
        match wait_res {
            Ok(Ok(status)) => status,
            Ok(Err(join_err)) => panic!("{label} wait task panicked: {join_err}"),
            Err(_) => {
                unsafe {
                    if kill_pg {
                        libc::kill(-pid, libc::SIGKILL);
                    } else {
                        libc::kill(pid, libc::SIGKILL);
                    }
                }
                panic!("{label} did not exit within {timeout:?} after SIGTERM");
            }
        }
    }
}

impl Drop for ChildGuard {
    fn drop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let pid = child.id() as libc::pid_t;
            if self.kill_process_group {
                unsafe {
                    libc::kill(-pid, libc::SIGKILL);
                }
            }
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

struct ServerGuard(tokio::task::JoinHandle<()>);

impl Drop for ServerGuard {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Create a pipe with `O_CLOEXEC` set on both ends so only `dup2(write_fd, 3)` survives exec.
fn make_cloexec_pipe() -> (OwnedFd, OwnedFd) {
    let mut fds = [0i32; 2];
    let rc = unsafe { libc::pipe2(fds.as_mut_ptr(), libc::O_CLOEXEC) };
    assert_eq!(rc, 0, "pipe2(O_CLOEXEC) failed");
    unsafe { (OwnedFd::from_raw_fd(fds[0]), OwnedFd::from_raw_fd(fds[1])) }
}

/// Allocate `N` distinct ephemeral loopback TCP ports simultaneously before releasing them.
fn allocate_free_ports<const N: usize>() -> [u16; N] {
    let listeners: Vec<StdTcpListener> = (0..N)
        .map(|_| StdTcpListener::bind("127.0.0.1:0").expect("bind ephemeral loopback port"))
        .collect();
    let mut ports = [0u16; N];
    for (slot, listener) in ports.iter_mut().zip(&listeners) {
        *slot = listener.local_addr().expect("local_addr").port();
    }
    drop(listeners);
    ports
}

/// Locate the workspace `chaldea` binary (`chaldea-uplink`), building it once if absent.
fn resolve_chaldea_bin() -> PathBuf {
    static BUILD_ONCE: Once = Once::new();
    let workspace_root = Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("gateway manifest must sit inside workspace root");
    let target_dir = std::env::var_os("CARGO_TARGET_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| workspace_root.join("target"));
    let bin = target_dir.join("debug").join("chaldea");
    if !bin.exists() {
        let root = workspace_root.to_path_buf();
        BUILD_ONCE.call_once(|| {
            let status = Command::new("cargo")
                .args(["build", "-p", "chaldea-uplink", "--locked"])
                .current_dir(&root)
                .status()
                .expect("run cargo build -p chaldea-uplink");
            assert!(
                status.success(),
                "cargo build -p chaldea-uplink --locked failed with {status}"
            );
        });
    }
    assert!(
        bin.is_file(),
        "expected chaldea binary at {}",
        bin.display()
    );
    bin
}

// ---- Protobuf & gRPC framing helpers ----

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

fn build_get_continuation_request(id: &str) -> Vec<u8> {
    let mut out = Vec::new();
    encode_len_field(1, id.as_bytes(), &mut out);
    out
}

/// Build an unpinned root `AppendRequest` carrying `AppendHeader` (field 1) with an explicit
/// empty `parent_continuation_id` (nested field 1).
fn build_root_append_request() -> Vec<u8> {
    let mut header_msg = Vec::new();
    encode_len_field(1, b"", &mut header_msg);
    let mut req = Vec::new();
    encode_len_field(1, &header_msg, &mut req);
    req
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

fn header_str(headers: &HeaderMap, name: &str) -> Option<String> {
    headers
        .get(name)
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned)
}

fn grpc_status_of(headers: &HeaderMap, trailers: Option<&HeaderMap>) -> Option<String> {
    trailers
        .and_then(|t| header_str(t, "grpc-status"))
        .or_else(|| header_str(headers, "grpc-status"))
}

// ---- In-process dual HTTP/1.1 + HTTP/2 (h2c) stub rank-0 Helios server ----

#[derive(Clone, Debug)]
struct RecordedRequest {
    method: Method,
    path: String,
    version: Version,
    host: Option<String>,
    authority: Option<String>,
    authorization: Option<String>,
    x_chaldea_model: Option<String>,
    grpc_accept_encoding: Option<String>,
    content_type: Option<String>,
    body: Bytes,
}

#[derive(Default)]
struct StubRank0State {
    recorded: Mutex<Vec<RecordedRequest>>,
    models_scrapes: AtomicU64,
    metrics_scrapes: AtomicU64,
}

impl StubRank0State {
    fn record(&self, req: RecordedRequest) {
        self.recorded
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(req);
    }

    fn snapshot(&self) -> Vec<RecordedRequest> {
        self.recorded
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    fn recorded_len(&self) -> usize {
        self.recorded
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .len()
    }
}

async fn capture_request(req: Request) -> (RecordedRequest, HeaderMap, Bytes) {
    let (parts, body) = req.into_parts();
    let bytes = body
        .collect()
        .await
        .expect("collect rank-0 request body")
        .to_bytes();
    let rec = RecordedRequest {
        method: parts.method,
        path: parts.uri.path().to_owned(),
        version: parts.version,
        host: header_str(&parts.headers, header::HOST.as_str()),
        authority: parts.uri.authority().map(|a| a.as_str().to_owned()),
        authorization: header_str(&parts.headers, header::AUTHORIZATION.as_str()),
        x_chaldea_model: header_str(&parts.headers, HEADER_CHALDEA_MODEL),
        grpc_accept_encoding: header_str(&parts.headers, HEADER_GRPC_ACCEPT_ENCODING),
        content_type: header_str(&parts.headers, header::CONTENT_TYPE.as_str()),
        body: bytes.clone(),
    };
    (rec, parts.headers, bytes)
}

async fn stub_models(State(state): State<Arc<StubRank0State>>) -> Response {
    state.models_scrapes.fetch_add(1, Ordering::Relaxed);
    let body = json!({
        "object": "list",
        "data": [
            {
                "id": SERVED_MODEL,
                "object": "model",
                "max_model_len": 131072,
                "input_modalities": ["text", "audio"],
                "output_modalities": ["text", "audio"],
                "architecture": {
                    "modality": "text+audio->text+audio",
                    "input_modalities": ["text", "audio"],
                    "output_modalities": ["text", "audio"]
                },
                "flare": {
                    "input_modalities": ["text", "audio"],
                    "output_modalities": ["text", "audio"]
                }
            }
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

async fn stub_metrics(State(state): State<Arc<StubRank0State>>) -> Response {
    state.metrics_scrapes.fetch_add(1, Ordering::Relaxed);
    (
        StatusCode::OK,
        [(
            header::CONTENT_TYPE,
            "text/plain; version=0.0.4; charset=utf-8",
        )],
        "flare_active_requests 0\n",
    )
        .into_response()
}

async fn stub_tokenize(State(state): State<Arc<StubRank0State>>, req: Request) -> Response {
    let (rec, _headers, body) = capture_request(req).await;
    state.record(rec);

    let Ok(parsed) = serde_json::from_slice::<Value>(&body) else {
        return (StatusCode::BAD_REQUEST, "invalid JSON").into_response();
    };
    if parsed.get("model").and_then(Value::as_str) != Some(SERVED_MODEL) {
        return (
            StatusCode::BAD_REQUEST,
            format!("unexpected model in /tokenize: {:?}", parsed.get("model")),
        )
            .into_response();
    }
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/json")],
        json!({
            "count": 7,
            "tokens": [1, 2, 3, 4, 5, 6, 7],
            "max_model_len": 131072
        })
        .to_string(),
    )
        .into_response()
}

async fn stub_chat_completions(State(state): State<Arc<StubRank0State>>, req: Request) -> Response {
    let (rec, _headers, body) = capture_request(req).await;
    state.record(rec);

    let Ok(parsed) = serde_json::from_slice::<Value>(&body) else {
        return (StatusCode::BAD_REQUEST, "invalid JSON").into_response();
    };
    if parsed.get("model").and_then(Value::as_str) != Some(SERVED_MODEL) {
        return (
            StatusCode::BAD_REQUEST,
            format!(
                "unexpected model in /v1/chat/completions: {:?}",
                parsed.get("model")
            ),
        )
            .into_response();
    }

    let (tx, rx) = mpsc::channel::<Result<Frame<Bytes>, std::io::Error>>(8);
    tokio::spawn(async move {
        let chunks = [
            format!(
                "data: {}\n\n",
                json!({
                    "id": "chatcmpl-seam-1",
                    "object": "chat.completion.chunk",
                    "created": 1_700_000_000u64,
                    "model": SERVED_MODEL,
                    "choices": [{
                        "index": 0,
                        "delta": { "role": "assistant", "content": "hello " },
                        "finish_reason": null
                    }]
                })
            ),
            format!(
                "data: {}\n\n",
                json!({
                    "id": "chatcmpl-seam-1",
                    "object": "chat.completion.chunk",
                    "created": 1_700_000_000u64,
                    "model": SERVED_MODEL,
                    "choices": [{
                        "index": 0,
                        "delta": { "content": "seam" },
                        "finish_reason": "stop"
                    }]
                })
            ),
            format!(
                "data: {}\n\n",
                json!({
                    "id": "chatcmpl-seam-1",
                    "object": "chat.completion.chunk",
                    "created": 1_700_000_000u64,
                    "model": SERVED_MODEL,
                    "choices": [],
                    "usage": {
                        "prompt_tokens": 20,
                        "completion_tokens": 5,
                        "total_tokens": 25,
                        "prompt_tokens_details": {
                            "cached_tokens": 12
                        }
                    }
                })
            ),
            "data: [DONE]\n\n".to_owned(),
        ];
        for chunk in chunks {
            if tx.send(Ok(Frame::data(Bytes::from(chunk)))).await.is_err() {
                return;
            }
        }
    });

    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "text/event-stream; charset=utf-8")
        .header(header::CACHE_CONTROL, "no-cache")
        .body(Body::new(ChannelBody { rx }))
        .expect("build SSE response")
}

/// Split a valid `multipart/form-data` payload into `(field_name, raw_bytes)` entries without
/// requiring binary parts (such as WAV audio) to be UTF-8.
fn parse_multipart_parts(body: &[u8], boundary: &str) -> Option<Vec<(String, Vec<u8>)>> {
    let delim = format!("--{boundary}").into_bytes();
    let mut parts = Vec::new();
    let mut pos = body
        .windows(delim.len())
        .position(|w| w == delim.as_slice())?;
    loop {
        pos += delim.len();
        if body.get(pos..pos + 2) == Some(b"--") {
            return Some(parts);
        }
        if body.get(pos..pos + 2) == Some(b"\r\n") {
            pos += 2;
        } else if body.get(pos..pos + 1) == Some(b"\n") {
            pos += 1;
        } else {
            return None;
        }
        let rest = &body[pos..];
        let (header_end, sep_len) =
            if let Some(idx) = rest.windows(4).position(|w| w == b"\r\n\r\n") {
                (idx, 4)
            } else {
                let idx = rest.windows(2).position(|w| w == b"\n\n")?;
                (idx, 2)
            };
        let header_text = String::from_utf8_lossy(&rest[..header_end]);
        let mut field_name = None;
        for line in header_text.lines() {
            if let Some((k, v)) = line.split_once(':')
                && k.trim().eq_ignore_ascii_case("content-disposition")
            {
                for param in v.split(';').map(str::trim) {
                    if let Some(raw_val) = param.strip_prefix("name=") {
                        field_name = Some(raw_val.trim_matches('"').to_owned());
                    }
                }
            }
        }
        let body_start = pos + header_end + sep_len;
        let next_rel = body[body_start..]
            .windows(delim.len())
            .position(|w| w == delim.as_slice())?;
        let mut body_end = body_start + next_rel;
        if body_end >= body_start + 2 && &body[body_end - 2..body_end] == b"\r\n" {
            body_end -= 2;
        } else if body_end > body_start && body[body_end - 1] == b'\n' {
            body_end -= 1;
        }
        let name = field_name?;
        parts.push((name, body[body_start..body_end].to_vec()));
        pos = body_start + next_rel;
    }
}

async fn stub_audio_voices(State(state): State<Arc<StubRank0State>>, req: Request) -> Response {
    let (rec, headers, body) = capture_request(req).await;
    state.record(rec);

    let Some(boundary) = extract_multipart_boundary_from_headers(&headers) else {
        return (StatusCode::BAD_REQUEST, "missing multipart boundary").into_response();
    };
    let Ok(model_scan) = scan_multipart_field(&body, &boundary, "model") else {
        return (StatusCode::BAD_REQUEST, "malformed multipart payload").into_response();
    };
    if model_scan.model.is_some() || !model_scan.part_ranges.is_empty() {
        return (
            StatusCode::UNPROCESSABLE_ENTITY,
            [(header::CONTENT_TYPE, "application/json")],
            json!({ "error": "unexpected unknown multipart field: model" }).to_string(),
        )
            .into_response();
    }
    let Some(parts) = parse_multipart_parts(&body, &boundary) else {
        return (StatusCode::BAD_REQUEST, "unparseable multipart body").into_response();
    };
    if parts.iter().any(|(name, _)| name == "model") {
        return (
            StatusCode::UNPROCESSABLE_ENTITY,
            [(header::CONTENT_TYPE, "application/json")],
            json!({ "error": "unexpected unknown multipart field: model" }).to_string(),
        )
            .into_response();
    }
    let has_name = parts
        .iter()
        .any(|(name, bytes)| name == "name" && bytes.as_slice() == b"narrator");
    if !has_name {
        return (StatusCode::BAD_REQUEST, "missing or unexpected voice name").into_response();
    }
    let has_audio = parts
        .iter()
        .any(|(name, bytes)| name == "audio" && bytes.as_slice() == SAMPLE_WAV_BYTES);
    if !has_audio {
        return (StatusCode::BAD_REQUEST, "missing or corrupted audio part").into_response();
    }

    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/json")],
        json!({ "voice_id": "narrator" }).to_string(),
    )
        .into_response()
}

fn grpc_unary_response(payload: Vec<u8>, status: &'static str) -> Response {
    let (tx, rx) = mpsc::channel::<Result<Frame<Bytes>, std::io::Error>>(4);
    tokio::spawn(async move {
        let _ = tx.send(Ok(Frame::data(grpc_frame(&payload)))).await;
        let mut tr = HeaderMap::new();
        tr.insert("grpc-status", HeaderValue::from_static(status));
        let _ = tx.send(Ok(Frame::trailers(tr))).await;
    });
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/grpc")
        .body(Body::new(ChannelBody { rx }))
        .expect("build gRPC response")
}

fn grpc_trailers_only_status(status: u8, message: &str) -> Response {
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/grpc")
        .header("grpc-status", status.to_string())
        .header("grpc-message", message)
        .body(Body::empty())
        .expect("build gRPC trailers-only response")
}

async fn stub_grpc_continuations(
    State(state): State<Arc<StubRank0State>>,
    AxumPath(method): AxumPath<String>,
    req: Request,
) -> Response {
    let (rec, _headers, body) = capture_request(req).await;
    let version = rec.version;
    state.record(rec);

    if version != Version::HTTP_2 {
        return (StatusCode::HTTP_VERSION_NOT_SUPPORTED, "HTTP/2 required").into_response();
    }

    let Some(GrpcFramePeek::Uncompressed(msg)) = peek_grpc_frame(&body) else {
        return grpc_trailers_only_status(
            GRPC_STATUS_INVALID_ARGUMENT,
            "expected uncompressed gRPC frame",
        );
    };

    match method.as_str() {
        "CreateContinuation" => {
            grpc_unary_response(build_continuation_info(CONTINUATION_ID, SERVED_MODEL), "0")
        }
        "GetContinuation" => {
            if peek_continuation_id(msg).as_deref() == Some(CONTINUATION_ID) {
                grpc_unary_response(build_continuation_info(CONTINUATION_ID, SERVED_MODEL), "0")
            } else {
                grpc_trailers_only_status(GRPC_STATUS_NOT_FOUND, "unknown continuation id")
            }
        }
        "Append" => {
            if classify_request_continuation_id(ContinuationRpc::Append, msg)
                != ContinuationIdPeek::AbsentOrEmpty
            {
                return grpc_trailers_only_status(
                    GRPC_STATUS_INVALID_ARGUMENT,
                    "expected unpinned root AppendHeader",
                );
            }
            grpc_unary_response(
                build_append_response(ROOT_APPEND_CONT_ID, SERVED_MODEL, 18, 10),
                "0",
            )
        }
        _ => grpc_trailers_only_status(GRPC_STATUS_UNIMPLEMENTED, "unsupported method"),
    }
}

async fn stub_fallback(State(state): State<Arc<StubRank0State>>, req: Request) -> Response {
    let (rec, _headers, _body) = capture_request(req).await;
    state.record(rec);
    (StatusCode::NOT_FOUND, "stub rank-0 404").into_response()
}

async fn start_stub_rank0() -> (u16, Arc<StubRank0State>, ServerGuard) {
    let state = Arc::new(StubRank0State::default());
    let app = Router::new()
        .route("/v1/models", get(stub_models))
        .route("/metrics", get(stub_metrics))
        .route("/tokenize", post(stub_tokenize))
        .route("/v1/chat/completions", post(stub_chat_completions))
        .route("/v1/audio/voices", post(stub_audio_voices))
        .route(
            "/flare.continuations.v1.ContinuationService/{method}",
            post(stub_grpc_continuations),
        )
        .fallback(any(stub_fallback))
        .with_state(Arc::clone(&state));

    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind stub rank-0");
    let port = listener.local_addr().expect("rank-0 local_addr").port();
    let handle = tokio::spawn(async move {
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
    (port, state, ServerGuard(handle))
}

// ---- Fake `flare` script and process launchers ----

fn write_fake_flare_script(path: &Path, rank0_port: u16) {
    let script = format!(
        r#"#!/usr/bin/env python3
import json
import signal
import sys
import time

signal.signal(signal.SIGTERM, lambda *_: sys.exit(0))

RANK0_URL = "http://spark-0:{rank0_port}"
MODEL = "{SERVED_MODEL}"
GROUP = "dsv4"
LAUNCH = "dsv4-20260101T000000Z-0001"
GPU_UUID = "GPU-75889e02-0b4d-9fb1-ecd7-dc31620c8965"


def ls_doc():
    return {{
        "cluster": "sparks",
        "saved": [
            {{
                "name": GROUP,
                "core": "spark-0:/cores/dsv4/model.safetensors",
                "state": "running",
                "model": MODEL,
                "url": RANK0_URL,
                "nodes": ["spark-0"],
                "gpus": [],
            }}
        ],
        "nodes": [
            {{
                "name": "spark-0",
                "reachable": True,
                "groups": [
                    {{
                        "id": LAUNCH,
                        "name": GROUP,
                        "rank": 0,
                        "core": "/cores/dsv4/model.safetensors",
                        "gpus": [GPU_UUID],
                        "running": True,
                        "exit": None,
                        "uptime_seconds": 120,
                        "model": MODEL,
                    }}
                ],
            }}
        ],
    }}


def metrics_sample():
    now = int(time.time() * 1000)
    return {{
        "cluster": "sparks",
        "at": now,
        "nodes": [
            {{
                "name": "spark-0",
                "reachable": True,
                "at": now,
                "gpus_at": now,
                "gpus": [
                    {{
                        "index": 0,
                        "uuid": GPU_UUID,
                        "name": "NVIDIA GB10",
                        "revision": "gb10",
                        "memory_total": 130661068800,
                        "memory_free": 12000000000,
                        "utilization": 0,
                        "memory_utilization": 0,
                        "temperature": 50,
                        "clock_mhz": 2333,
                        "group": LAUNCH,
                    }}
                ],
                "groups": [
                    {{
                        "id": LAUNCH,
                        "name": GROUP,
                        "rank": 0,
                        "gpus": [GPU_UUID],
                        "running": True,
                        "exit": None,
                        "uptime_seconds": 120,
                        "metrics_at": now,
                        "metrics": {{
                            "prefill_tokens": 100,
                            "generated_tokens": 50,
                            "active": 0,
                            "total_pages": 5957,
                            "free_pages": 5957,
                            "page_tokens": 256,
                        }},
                        "model": MODEL,
                    }}
                ],
            }}
        ],
    }}


def main():
    args = sys.argv[1:]
    if args == ["--version"]:
        print("flare 0.7.11")
        return
    if not args or args[0] != "orbit" or len(args) < 2:
        print(f"unsupported fake-flare command: {{' '.join(args)}}", file=sys.stderr)
        sys.exit(2)
    idx = 1
    while idx < len(args) and args[idx] in ("--orbit-file", "--key-file"):
        idx += 2
    if idx >= len(args):
        sys.exit(2)
    cmd = args[idx]
    rest = args[idx + 1 :]
    if cmd == "ls":
        print(json.dumps(ls_doc()), flush=True)
    elif cmd == "status":
        print(
            json.dumps({{"cluster": "sparks", "nodes": [{{"name": "spark-0", "free_bytes": 1000000000000}}]}}),
            flush=True,
        )
    elif cmd == "cores":
        print(
            json.dumps({{"cluster": "sparks", "nodes": [{{"name": "spark-0", "reachable": True, "free_bytes": 1000000000000, "cores": []}}]}}),
            flush=True,
        )
    elif cmd == "metrics":
        while True:
            print(json.dumps(metrics_sample()), flush=True)
            if "--watch" not in rest:
                break
            time.sleep(0.5)
    else:
        print(f"unsupported fake-flare orbit subcommand: {{cmd}}", file=sys.stderr)
        sys.exit(2)


if __name__ == "__main__":
    try:
        main()
    except (BrokenPipeError, KeyboardInterrupt):
        pass
"#
    );
    fs::write(path, script).expect("write fake-flare script");
    fs::set_permissions(path, fs::Permissions::from_mode(0o755)).expect("chmod fake-flare 0755");
}

fn write_uplink_environment(
    root: &Path,
    rank0_port: u16,
    uplink_api_port: u16,
    uplink_openai_port: u16,
    chaldea_bin: &Path,
) -> (PathBuf, PathBuf) {
    let home_dir = root.join("home");
    let flare_cfg_dir = home_dir.join(".config/flare");
    let uplink_cfg_dir = root.join("uplink-cfg");
    let bin_dir = root.join("bin");
    fs::create_dir_all(&flare_cfg_dir).expect("create flare config dir");
    fs::create_dir_all(&uplink_cfg_dir).expect("create uplink config dir");
    fs::create_dir_all(&bin_dir).expect("create bin dir");

    // Map logical node hostname `spark-0` to loopback while preserving `Host: spark-0:<port>`
    // and HTTP/2 `:authority` on forwarded requests.
    fs::write(
        flare_cfg_dir.join("orbit.toml"),
        "[[node]]\nname = \"spark-0\"\naddress = \"127.0.0.1:9900\"\n",
    )
    .expect("write orbit.toml");

    let fake_flare_path = bin_dir.join("fake-flare");
    write_fake_flare_script(&fake_flare_path, rank0_port);

    // Mint an isolated Uplink control key in `<uplink_cfg_dir>/keys.toml`.
    let key_out = Command::new(chaldea_bin)
        .arg("--config-dir")
        .arg(&uplink_cfg_dir)
        .args(["key", "new", "seam-test", "--scope", "admin"])
        .env("HOME", &home_dir)
        .output()
        .expect("run chaldea key new");
    assert!(
        key_out.status.success(),
        "chaldea key new failed: {}",
        String::from_utf8_lossy(&key_out.stderr)
    );
    let minted_key = String::from_utf8_lossy(&key_out.stdout).trim().to_owned();
    assert!(!minted_key.is_empty(), "expected non-empty control key");

    let uplink_toml = format!(
        "schema_version = 1\n\
         listen = \"127.0.0.1:{uplink_api_port}\"\n\
         orbit_backend = \"cli\"\n\
         flare = \"{}\"\n\
         \n\
         [openai]\n\
         enabled = true\n\
         listen = \"127.0.0.1:{uplink_openai_port}\"\n\
         require_auth = true\n\
         api_keys = [\"{UPLINK_INFER_KEY}\"]\n",
        fake_flare_path.display()
    );
    fs::write(uplink_cfg_dir.join("uplink.toml"), uplink_toml).expect("write uplink.toml");

    (home_dir, uplink_cfg_dir)
}

fn spawn_uplink(chaldea_bin: &Path, home_dir: &Path, uplink_cfg_dir: &Path) -> ChildGuard {
    let mut cmd = Command::new(chaldea_bin);
    cmd.arg("--config-dir")
        .arg(uplink_cfg_dir)
        .args(["uplink", "--strict-config"])
        .env("HOME", home_dir)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::inherit());
    // Place `chaldea uplink` in its own process group so panic cleanup also reaps `fake-flare`.
    unsafe {
        cmd.pre_exec(|| {
            if libc::setpgid(0, 0) == -1 {
                return Err(std::io::Error::last_os_error());
            }
            Ok(())
        });
    }
    let child = cmd.spawn().expect("spawn chaldea uplink");
    ChildGuard::new("chaldea uplink", child, true)
}

async fn wait_for_uplink_ready(
    client: &Client<HttpConnector, Body>,
    uplink_openai_port: u16,
    rank0_state: &StubRank0State,
    uplink_child: &mut ChildGuard,
) {
    let health_uri = format!("http://127.0.0.1:{uplink_openai_port}/health");
    let models_uri = format!("http://127.0.0.1:{uplink_openai_port}/v1/models");
    let deadline = Instant::now() + Duration::from_secs(20);
    let mut last_status = String::from("not yet polled");

    while Instant::now() < deadline {
        if let Some(status) = uplink_child.try_wait() {
            panic!("chaldea uplink exited prematurely during startup with {status}");
        }

        let health_ok = match client
            .request(
                hyper::Request::builder()
                    .uri(&health_uri)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
        {
            Ok(resp) if resp.status() == StatusCode::OK => {
                let _ = resp.into_body().collect().await;
                true
            }
            Ok(resp) => {
                last_status = format!("/health -> {}", resp.status());
                let _ = resp.into_body().collect().await;
                false
            }
            Err(err) => {
                last_status = format!("/health connect error: {err}");
                false
            }
        };

        if health_ok {
            let models_res = client
                .request(
                    hyper::Request::builder()
                        .uri(&models_uri)
                        .header(header::AUTHORIZATION, format!("Bearer {UPLINK_INFER_KEY}"))
                        .body(Body::empty())
                        .unwrap(),
                )
                .await;
            match models_res {
                Ok(resp) if resp.status() == StatusCode::OK => {
                    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
                    if let Ok(val) = serde_json::from_slice::<Value>(&bytes) {
                        let model_ready = val["data"].as_array().is_some_and(|arr| {
                            arr.iter().any(|item| {
                                item["id"] == SERVED_MODEL
                                    && item["max_model_len"] == 131072
                                    && item["flare"]["audio_speech"] == true
                            })
                        });
                        if model_ready
                            && rank0_state.models_scrapes.load(Ordering::Relaxed) >= 1
                            && rank0_state.metrics_scrapes.load(Ordering::Relaxed) >= 1
                        {
                            return;
                        }
                        last_status = format!("/v1/models body not yet populated: {val}");
                    }
                }
                Ok(resp) => {
                    last_status = format!("/v1/models -> {}", resp.status());
                    let _ = resp.into_body().collect().await;
                }
                Err(err) => {
                    last_status = format!("/v1/models error: {err}");
                }
            }
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    panic!("timed out waiting for chaldea uplink :7979 readiness (last state: {last_status})");
}

async fn spawn_gateway(data_dir: &Path, uplink_openai_port: u16) -> (ChildGuard, String, String) {
    let (read_fd, write_fd) = make_cloexec_pipe();
    let write_raw = write_fd.as_raw_fd();

    let mut cmd = Command::new(env!("CARGO_BIN_EXE_chaldea-gateway"));
    cmd.args(["serve", "--ready-fd", "3", "--lifecycle-stdin"])
        .env("CHALDEA_GATEWAY_DATA_DIR", data_dir)
        .env("CHALDEA_GATEWAY_BIND", "127.0.0.1")
        .env("CHALDEA_GATEWAY_PORT", "0")
        .env(
            "UPLINK_INFERENCE_URL",
            format!("http://127.0.0.1:{uplink_openai_port}"),
        )
        .env("UPLINK_INFERENCE_KEY", UPLINK_INFER_KEY)
        .env_remove("UPLINK_API_KEY")
        .env("CHALDEA_GATEWAY_MODEL_PREFIX", MODEL_PREFIX)
        .env("CHALDEA_GATEWAY_ADMIN_TOKEN", GATEWAY_ADMIN_TOKEN)
        .env("CHALDEA_GATEWAY_SHUTDOWN_GRACE_SECS", "5")
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::inherit());

    unsafe {
        cmd.pre_exec(move || {
            if write_raw != 3 && libc::dup2(write_raw, 3) == -1 {
                return Err(std::io::Error::last_os_error());
            }
            let flags = libc::fcntl(3, libc::F_GETFD);
            if flags == -1 {
                return Err(std::io::Error::last_os_error());
            }
            if libc::fcntl(3, libc::F_SETFD, flags & !libc::FD_CLOEXEC) == -1 {
                return Err(std::io::Error::last_os_error());
            }
            Ok(())
        });
    }

    let child = cmd.spawn().expect("spawn chaldea-gateway");
    let guard = ChildGuard::new("chaldea-gateway", child, false);
    drop(write_fd);

    let ready_line = tokio::time::timeout(
        Duration::from_secs(10),
        tokio::task::spawn_blocking(move || {
            let mut reader = File::from(read_fd);
            let mut s = String::new();
            reader
                .read_to_string(&mut s)
                .expect("read --ready-fd 3 output");
            s
        }),
    )
    .await
    .expect("timed out waiting for chaldea-gateway --ready-fd 3 handshake")
    .expect("join ready-fd reader");

    let ready: Value =
        serde_json::from_str(ready_line.trim()).expect("valid readiness JSON on --ready-fd 3");
    assert_eq!(ready["ready"], true);
    let listen_addr = ready["listen_addr"]
        .as_str()
        .expect("listen_addr")
        .to_owned();
    let admin_url = ready["admin_url"].as_str().expect("admin_url").to_owned();
    (guard, listen_addr, admin_url)
}

fn build_audio_voices_multipart_body(model: &str, voice_name: &str, wav_bytes: &[u8]) -> Vec<u8> {
    let mut body = Vec::new();
    body.extend_from_slice(
        format!(
            "--{MULTIPART_BOUNDARY}\r\n\
             Content-Disposition: form-data; name=\"model\"\r\n\
             \r\n\
             {model}\r\n\
             --{MULTIPART_BOUNDARY}\r\n\
             Content-Disposition: form-data; name=\"name\"\r\n\
             \r\n\
             {voice_name}\r\n\
             --{MULTIPART_BOUNDARY}\r\n\
             Content-Disposition: form-data; name=\"audio\"; filename=\"ref.wav\"\r\n\
             Content-Type: audio/wav\r\n\
             \r\n"
        )
        .as_bytes(),
    );
    body.extend_from_slice(wav_bytes);
    body.extend_from_slice(format!("\r\n--{MULTIPART_BOUNDARY}--\r\n").as_bytes());
    body
}

async fn admin_get_json(client: &Client<HttpConnector, Body>, url: &str) -> Value {
    let resp = client
        .request(
            hyper::Request::builder()
                .uri(url)
                .header("x-chaldea-admin-token", GATEWAY_ADMIN_TOKEN)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .expect("admin GET request");
    assert_eq!(resp.status(), StatusCode::OK, "admin GET {url} failed");
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    serde_json::from_slice(&bytes).expect("parse admin GET JSON")
}

async fn wait_for_logged_requests(
    client: &Client<HttpConnector, Body>,
    admin_url: &str,
    expected_count: usize,
) -> Vec<Value> {
    let url = format!("{admin_url}/admin/requests?limit=50");
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut last_rows = Vec::new();
    while Instant::now() < deadline {
        let json = admin_get_json(client, &url).await;
        let rows = json["requests"].as_array().expect("requests array").clone();
        if rows.len() >= expected_count {
            return rows;
        }
        last_rows = rows;
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!(
        "timed out waiting for {expected_count} logged requests (observed {}): {last_rows:?}",
        last_rows.len()
    );
}

#[tokio::test]
async fn gateway_and_uplink_end_to_end_seam() {
    let chaldea_bin = resolve_chaldea_bin();

    // Declare TempDir before child guards so children are killed and reaped before directory cleanup.
    let dir = TempDir::new("e2e");
    let gateway_data_dir = dir.0.join("gateway-data");

    let (rank0_port, rank0_state, _rank0_guard) = start_stub_rank0().await;
    let expected_logical_host = format!("spark-0:{rank0_port}");
    let [uplink_api_port, uplink_openai_port] = allocate_free_ports::<2>();

    let (home_dir, uplink_cfg_dir) = write_uplink_environment(
        &dir.0,
        rank0_port,
        uplink_api_port,
        uplink_openai_port,
        &chaldea_bin,
    );
    let mut uplink_child = spawn_uplink(&chaldea_bin, &home_dir, &uplink_cfg_dir);

    let h1_client = Client::builder(TokioExecutor::new())
        .timer(TokioTimer::new())
        .pool_timer(TokioTimer::new())
        .build_http();
    let h2_client = Client::builder(TokioExecutor::new())
        .timer(TokioTimer::new())
        .pool_timer(TokioTimer::new())
        .http2_only(true)
        .build_http();

    wait_for_uplink_ready(
        &h1_client,
        uplink_openai_port,
        &rank0_state,
        &mut uplink_child,
    )
    .await;

    let (gateway_child, gw_listen, admin_url) =
        spawn_gateway(&gateway_data_dir, uplink_openai_port).await;
    let gw_base = format!("http://{gw_listen}");
    let uplink_base = format!("http://127.0.0.1:{uplink_openai_port}");

    // 1. Mint a virtual key via the loopback admin API and reject invalid virtual keys before Uplink.
    let create_key_resp = h1_client
        .request(
            hyper::Request::builder()
                .method(Method::POST)
                .uri(format!("{admin_url}/admin/keys"))
                .header("x-chaldea-admin-token", GATEWAY_ADMIN_TOKEN)
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({ "name": "seam-client", "notes": "gateway-uplink-e2e" }).to_string(),
                ))
                .unwrap(),
        )
        .await
        .expect("POST /admin/keys");
    assert_eq!(create_key_resp.status(), StatusCode::CREATED);
    let created_key: Value = serde_json::from_slice(
        &create_key_resp
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes(),
    )
    .expect("parse create key response");
    let vk_secret = created_key["secret"]
        .as_str()
        .expect("virtual key secret")
        .to_owned();
    let vk_id = created_key["key"]["id"]
        .as_str()
        .expect("virtual key id")
        .to_owned();
    assert!(vk_secret.starts_with("sk-chaldea-vk_"));

    let bad_auth_resp = h1_client
        .request(
            hyper::Request::builder()
                .uri(format!("{gw_base}/v1/models"))
                .header(
                    header::AUTHORIZATION,
                    "Bearer sk-chaldea-vk_invalid_rejected_secret",
                )
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .expect("bad auth request");
    assert_eq!(bad_auth_resp.status(), StatusCode::UNAUTHORIZED);
    let _ = bad_auth_resp.into_body().collect().await.unwrap();
    assert_eq!(
        rank0_state.recorded_len(),
        0,
        "rejected virtual key must never reach rank-0"
    );

    // 2. GET /v1/models through Gateway adds the configured `spark/` prefix.
    let models_resp = h1_client
        .request(
            hyper::Request::builder()
                .uri(format!("{gw_base}/v1/models"))
                .header(header::AUTHORIZATION, format!("Bearer {vk_secret}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .expect("GET /v1/models");
    assert_eq!(models_resp.status(), StatusCode::OK);
    let models_json: Value =
        serde_json::from_slice(&models_resp.into_body().collect().await.unwrap().to_bytes())
            .expect("parse /v1/models JSON");
    assert_eq!(models_json["data"][0]["id"], "spark/DeepSeek-V4");
    assert_eq!(models_json["data"][0]["max_model_len"], 131072);

    // 3. POST /v1/tokenize rewrites to rank-0 POST /tokenize, strips `spark/`, and preserves Host.
    let tokenize_resp = h1_client
        .request(
            hyper::Request::builder()
                .method(Method::POST)
                .uri(format!("{gw_base}/v1/tokenize"))
                .header(header::AUTHORIZATION, format!("Bearer {vk_secret}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({
                        "model": "spark/DeepSeek-V4",
                        "prompt": "tokenize end-to-end"
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .expect("POST /v1/tokenize");
    assert_eq!(tokenize_resp.status(), StatusCode::OK);
    let tokenize_json: Value = serde_json::from_slice(
        &tokenize_resp
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes(),
    )
    .expect("parse /v1/tokenize JSON");
    assert_eq!(tokenize_json["count"], 7);
    assert_eq!(tokenize_json["tokens"], json!([1, 2, 3, 4, 5, 6, 7]));

    let tok_rec = rank0_state
        .snapshot()
        .pop()
        .expect("rank-0 recorded /tokenize");
    assert_eq!(tok_rec.method, Method::POST);
    assert_eq!(tok_rec.path, "/tokenize");
    assert_eq!(
        tok_rec.host.as_deref(),
        Some(expected_logical_host.as_str())
    );
    assert!(
        tok_rec.authorization.is_none(),
        "Uplink inference key must be stripped before rank-0"
    );
    let tok_body: Value = serde_json::from_slice(&tok_rec.body).expect("parse rank-0 /tokenize");
    assert_eq!(tok_body["model"], SERVED_MODEL);

    // Direct Uplink POST /v1/tokenize also rewrites to rank-0 POST /tokenize (whereas hitting
    // rank-0 POST /v1/tokenize directly returns 404).
    let uplink_tok_resp = h1_client
        .request(
            hyper::Request::builder()
                .method(Method::POST)
                .uri(format!("{uplink_base}/v1/tokenize"))
                .header(header::AUTHORIZATION, format!("Bearer {UPLINK_INFER_KEY}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({ "model": SERVED_MODEL, "prompt": "uplink direct" }).to_string(),
                ))
                .unwrap(),
        )
        .await
        .expect("direct Uplink POST /v1/tokenize");
    assert_eq!(uplink_tok_resp.status(), StatusCode::OK);
    let _ = uplink_tok_resp.into_body().collect().await.unwrap();
    let uplink_tok_rec = rank0_state
        .snapshot()
        .pop()
        .expect("rank-0 recorded direct Uplink /tokenize");
    assert_eq!(uplink_tok_rec.path, "/tokenize");
    assert_eq!(
        uplink_tok_rec.host.as_deref(),
        Some(expected_logical_host.as_str())
    );

    let rank0_v1_tok_resp = h1_client
        .request(
            hyper::Request::builder()
                .method(Method::POST)
                .uri(format!("http://127.0.0.1:{rank0_port}/v1/tokenize"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({ "model": SERVED_MODEL, "prompt": "unrewritten" }).to_string(),
                ))
                .unwrap(),
        )
        .await
        .expect("direct rank-0 POST /v1/tokenize");
    assert_eq!(rank0_v1_tok_resp.status(), StatusCode::NOT_FOUND);
    let _ = rank0_v1_tok_resp.into_body().collect().await.unwrap();

    // 4. Streaming POST /v1/chat/completions echoes `spark/DeepSeek-V4` downstream while rank-0
    //    receives bare `DeepSeek-V4` plus injected `stream_options.include_usage: true`.
    let chat_resp = h1_client
        .request(
            hyper::Request::builder()
                .method(Method::POST)
                .uri(format!("{gw_base}/v1/chat/completions"))
                .header(header::AUTHORIZATION, format!("Bearer {vk_secret}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({
                        "model": "spark/DeepSeek-V4",
                        "messages": [{ "role": "user", "content": "ping" }],
                        "stream": true
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .expect("POST /v1/chat/completions");
    assert_eq!(chat_resp.status(), StatusCode::OK);
    let chat_ct =
        header_str(chat_resp.headers(), header::CONTENT_TYPE.as_str()).expect("SSE content-type");
    assert!(
        chat_ct.starts_with("text/event-stream"),
        "unexpected chat content-type: {chat_ct}"
    );
    let sse_bytes = chat_resp.into_body().collect().await.unwrap().to_bytes();
    let sse_text = String::from_utf8(sse_bytes.to_vec()).expect("UTF-8 SSE stream");
    let mut saw_done = false;
    let mut echoed_content = String::new();
    let mut data_frames = 0usize;
    for line in sse_text.lines() {
        let Some(payload) = line.strip_prefix("data: ") else {
            continue;
        };
        if payload == "[DONE]" {
            saw_done = true;
            continue;
        }
        let chunk: Value = serde_json::from_str(payload).expect("parse SSE JSON chunk");
        assert_eq!(chunk["model"], "spark/DeepSeek-V4");
        if let Some(content) = chunk["choices"][0]["delta"]["content"].as_str() {
            echoed_content.push_str(content);
        }
        data_frames += 1;
    }
    assert!(saw_done, "SSE stream must terminate with data: [DONE]");
    assert_eq!(
        data_frames, 2,
        "synthetic usage-only frame must be stripped"
    );
    assert_eq!(echoed_content, "hello seam");

    let chat_rec = rank0_state
        .snapshot()
        .pop()
        .expect("rank-0 recorded /v1/chat/completions");
    assert_eq!(chat_rec.path, "/v1/chat/completions");
    assert_eq!(
        chat_rec.host.as_deref(),
        Some(expected_logical_host.as_str())
    );
    let chat_body: Value = serde_json::from_slice(&chat_rec.body).expect("parse rank-0 chat body");
    assert_eq!(chat_body["model"], SERVED_MODEL);
    assert_eq!(chat_body["stream_options"]["include_usage"], true);

    // 5. Multipart POST /v1/audio/voices strips `spark/` at Gateway and excises `name="model"` at
    //    Uplink while delivering `name` and `audio` intact to rank-0.
    let multipart_body =
        build_audio_voices_multipart_body("spark/DeepSeek-V4", "narrator", SAMPLE_WAV_BYTES);
    let voice_resp = h1_client
        .request(
            hyper::Request::builder()
                .method(Method::POST)
                .uri(format!("{gw_base}/v1/audio/voices"))
                .header(header::AUTHORIZATION, format!("Bearer {vk_secret}"))
                .header(
                    header::CONTENT_TYPE,
                    format!("multipart/form-data; boundary={MULTIPART_BOUNDARY}"),
                )
                .body(Body::from(multipart_body))
                .unwrap(),
        )
        .await
        .expect("POST /v1/audio/voices");
    assert_eq!(voice_resp.status(), StatusCode::OK);
    let voice_json: Value =
        serde_json::from_slice(&voice_resp.into_body().collect().await.unwrap().to_bytes())
            .expect("parse /v1/audio/voices JSON");
    assert_eq!(voice_json["voice_id"], "narrator");

    let voice_rec = rank0_state
        .snapshot()
        .pop()
        .expect("rank-0 recorded /v1/audio/voices");
    assert_eq!(voice_rec.path, "/v1/audio/voices");
    assert_eq!(
        voice_rec.host.as_deref(),
        Some(expected_logical_host.as_str())
    );
    assert!(
        voice_rec
            .content_type
            .as_deref()
            .is_some_and(|ct| ct.starts_with("multipart/form-data")),
        "expected multipart/form-data content-type at rank-0, got {:?}",
        voice_rec.content_type
    );
    let voice_model_scan = scan_multipart_field(&voice_rec.body, MULTIPART_BOUNDARY, "model")
        .expect("valid multipart body at rank-0");
    assert!(
        voice_model_scan.model.is_none() && voice_model_scan.part_ranges.is_empty(),
        "Uplink must excise the multipart model part before rank-0"
    );

    // 6. Blocked Helios control paths (raw and double-encoded) fail closed with 404 before rank-0.
    let recorded_before_blocked = rank0_state.recorded_len();
    for blocked_path in ["/v1/cache/reset", "/v1/cache%252freset"] {
        let resp = h1_client
            .request(
                hyper::Request::builder()
                    .method(Method::POST)
                    .uri(format!("{gw_base}{blocked_path}"))
                    .header(header::AUTHORIZATION, format!("Bearer {vk_secret}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .expect("blocked path via gateway");
        assert_eq!(
            resp.status(),
            StatusCode::NOT_FOUND,
            "gateway must reject blocked path {blocked_path}"
        );
        let _ = resp.into_body().collect().await.unwrap();
    }
    let uplink_blocked_resp = h1_client
        .request(
            hyper::Request::builder()
                .method(Method::POST)
                .uri(format!("{uplink_base}/v1/cache%252freset"))
                .header(header::AUTHORIZATION, format!("Bearer {UPLINK_INFER_KEY}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .expect("double-encoded blocked path direct to uplink");
    assert_eq!(uplink_blocked_resp.status(), StatusCode::NOT_FOUND);
    let _ = uplink_blocked_resp.into_body().collect().await.unwrap();
    assert_eq!(
        rank0_state.recorded_len(),
        recorded_before_blocked,
        "blocked control paths must never reach rank-0"
    );

    // 7a. HTTP/2 (h2c) ContinuationService/CreateContinuation through Gateway + Uplink -> rank-0.
    let create_cont_resp = h2_client
        .request(
            hyper::Request::builder()
                .method(Method::POST)
                .uri(format!(
                    "{gw_base}/flare.continuations.v1.ContinuationService/CreateContinuation"
                ))
                .version(Version::HTTP_2)
                .header(header::AUTHORIZATION, format!("Bearer {vk_secret}"))
                .header(header::CONTENT_TYPE, "application/grpc")
                .header(header::TE, "trailers")
                .header(HEADER_CHALDEA_MODEL, "spark/DeepSeek-V4")
                .header(HEADER_GRPC_ACCEPT_ENCODING, "gzip, identity")
                .body(Body::from(grpc_frame(b"")))
                .unwrap(),
        )
        .await
        .expect("gRPC CreateContinuation");
    assert_eq!(create_cont_resp.status(), StatusCode::OK);
    let create_headers = create_cont_resp.headers().clone();
    let create_collected = create_cont_resp.into_body().collect().await.unwrap();
    assert_eq!(
        grpc_status_of(&create_headers, create_collected.trailers()).as_deref(),
        Some("0")
    );
    let create_bytes = create_collected.to_bytes();
    let Some(GrpcFramePeek::Uncompressed(create_msg)) = peek_grpc_frame(&create_bytes) else {
        panic!("expected uncompressed gRPC response from CreateContinuation");
    };
    let created_meta =
        parse_continuation_response(create_msg).expect("parse CreateContinuation response");
    assert_eq!(created_meta.id.as_deref(), Some(CONTINUATION_ID));
    assert_eq!(created_meta.model_id.as_deref(), Some(SERVED_MODEL));

    let create_rec = rank0_state
        .snapshot()
        .pop()
        .expect("rank-0 recorded CreateContinuation");
    assert_eq!(create_rec.version, Version::HTTP_2);
    assert_eq!(
        create_rec.path,
        "/flare.continuations.v1.ContinuationService/CreateContinuation"
    );
    assert_eq!(
        create_rec.authority.as_deref(),
        Some(expected_logical_host.as_str())
    );
    assert!(
        create_rec.grpc_accept_encoding.is_none(),
        "grpc-accept-encoding must be stripped before rank-0"
    );
    assert!(
        create_rec.x_chaldea_model.is_none(),
        "Uplink must strip x-chaldea-model before rank-0"
    );

    // 7b. Pinned GetContinuation without x-chaldea-model routes via Uplink's ContinuationRegistry.
    let get_cont_resp = h2_client
        .request(
            hyper::Request::builder()
                .method(Method::POST)
                .uri(format!(
                    "{gw_base}/flare.continuations.v1.ContinuationService/GetContinuation"
                ))
                .version(Version::HTTP_2)
                .header(header::AUTHORIZATION, format!("Bearer {vk_secret}"))
                .header(header::CONTENT_TYPE, "application/grpc")
                .header(header::TE, "trailers")
                .header(HEADER_GRPC_ACCEPT_ENCODING, "gzip")
                .body(Body::from(grpc_frame(&build_get_continuation_request(
                    CONTINUATION_ID,
                ))))
                .unwrap(),
        )
        .await
        .expect("gRPC GetContinuation");
    assert_eq!(get_cont_resp.status(), StatusCode::OK);
    let get_headers = get_cont_resp.headers().clone();
    let get_collected = get_cont_resp.into_body().collect().await.unwrap();
    assert_eq!(
        grpc_status_of(&get_headers, get_collected.trailers()).as_deref(),
        Some("0")
    );
    let get_bytes = get_collected.to_bytes();
    let Some(GrpcFramePeek::Uncompressed(get_msg)) = peek_grpc_frame(&get_bytes) else {
        panic!("expected uncompressed gRPC response from GetContinuation");
    };
    let get_meta = parse_continuation_response(get_msg).expect("parse GetContinuation response");
    assert_eq!(get_meta.id.as_deref(), Some(CONTINUATION_ID));

    let get_rec = rank0_state
        .snapshot()
        .pop()
        .expect("rank-0 recorded GetContinuation");
    assert_eq!(get_rec.version, Version::HTTP_2);
    assert_eq!(
        get_rec.path,
        "/flare.continuations.v1.ContinuationService/GetContinuation"
    );
    assert_eq!(
        get_rec.authority.as_deref(),
        Some(expected_logical_host.as_str())
    );
    assert!(get_rec.grpc_accept_encoding.is_none());

    // 7c. Unpinned root Append (empty parent_continuation_id) routes cleanly and returns usage.
    let append_resp = h2_client
        .request(
            hyper::Request::builder()
                .method(Method::POST)
                .uri(format!(
                    "{gw_base}/flare.continuations.v1.ContinuationService/Append"
                ))
                .version(Version::HTTP_2)
                .header(header::AUTHORIZATION, format!("Bearer {vk_secret}"))
                .header(header::CONTENT_TYPE, "application/grpc")
                .header(header::TE, "trailers")
                .header(HEADER_CHALDEA_MODEL, "spark/DeepSeek-V4")
                .header(HEADER_GRPC_ACCEPT_ENCODING, "gzip")
                .body(Body::from(grpc_frame(&build_root_append_request())))
                .unwrap(),
        )
        .await
        .expect("gRPC root Append");
    assert_eq!(append_resp.status(), StatusCode::OK);
    let append_headers = append_resp.headers().clone();
    let append_collected = append_resp.into_body().collect().await.unwrap();
    assert_eq!(
        grpc_status_of(&append_headers, append_collected.trailers()).as_deref(),
        Some("0")
    );
    let append_bytes = append_collected.to_bytes();
    let Some(GrpcFramePeek::Uncompressed(append_msg)) = peek_grpc_frame(&append_bytes) else {
        panic!("expected uncompressed gRPC response from Append");
    };
    let parsed_append = parse_append_response(append_msg).expect("parse AppendResponse");
    assert_eq!(
        parsed_append
            .continuation
            .as_ref()
            .map(|c| c.continuation_id.as_str()),
        Some(ROOT_APPEND_CONT_ID)
    );
    assert_eq!(parsed_append.prompt_tokens, 18);
    assert_eq!(parsed_append.reused_tokens, 10);

    let append_rec = rank0_state
        .snapshot()
        .pop()
        .expect("rank-0 recorded Append");
    assert_eq!(append_rec.version, Version::HTTP_2);
    assert_eq!(
        append_rec.path,
        "/flare.continuations.v1.ContinuationService/Append"
    );
    assert_eq!(
        append_rec.authority.as_deref(),
        Some(expected_logical_host.as_str())
    );
    assert!(append_rec.grpc_accept_encoding.is_none());

    // 7d. Compressed gRPC request (`grpc-encoding: gzip`) fails closed with grpc-status 12 and
    //     grpc-accept-encoding: identity on both Gateway and Uplink without hitting rank-0.
    let recorded_before_gzip = rank0_state.recorded_len();
    for (target_label, base_url, bearer) in [
        ("gateway", gw_base.as_str(), vk_secret.as_str()),
        ("uplink", uplink_base.as_str(), UPLINK_INFER_KEY),
    ] {
        let gzip_resp = h2_client
            .request(
                hyper::Request::builder()
                    .method(Method::POST)
                    .uri(format!(
                        "{base_url}/flare.continuations.v1.ContinuationService/CreateContinuation"
                    ))
                    .version(Version::HTTP_2)
                    .header(header::AUTHORIZATION, format!("Bearer {bearer}"))
                    .header(header::CONTENT_TYPE, "application/grpc")
                    .header(header::TE, "trailers")
                    .header(HEADER_GRPC_ENCODING, "gzip")
                    .header(HEADER_CHALDEA_MODEL, "spark/DeepSeek-V4")
                    .body(Body::from(grpc_frame(b"")))
                    .unwrap(),
            )
            .await
            .expect("gRPC compressed request");
        assert_eq!(
            gzip_resp.status(),
            StatusCode::OK,
            "{target_label} must return HTTP 200 gRPC status frame"
        );
        let hdrs = gzip_resp.headers().clone();
        let collected = gzip_resp.into_body().collect().await.unwrap();
        assert_eq!(
            grpc_status_of(&hdrs, collected.trailers()).as_deref(),
            Some("12"),
            "{target_label} must fail closed with grpc-status 12 (UNIMPLEMENTED)"
        );
        let accept_enc = header_str(&hdrs, HEADER_GRPC_ACCEPT_ENCODING).or_else(|| {
            collected
                .trailers()
                .and_then(|t| header_str(t, HEADER_GRPC_ACCEPT_ENCODING))
        });
        assert_eq!(
            accept_enc.as_deref(),
            Some("identity"),
            "{target_label} must advertise grpc-accept-encoding: identity"
        );
    }
    assert_eq!(
        rank0_state.recorded_len(),
        recorded_before_gzip,
        "compressed gRPC requests must never reach rank-0"
    );

    // 8. Unrouted bogus-model 404 request records the requested model in request_logs while
    //    usage_hourly coalesces unrouted errors into `_unknown`.
    let recorded_before_bogus = rank0_state.recorded_len();
    let bogus_resp = h1_client
        .request(
            hyper::Request::builder()
                .method(Method::POST)
                .uri(format!("{gw_base}/v1/chat/completions"))
                .header(header::AUTHORIZATION, format!("Bearer {vk_secret}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({
                        "model": "spark/nonexistent-xyz",
                        "messages": [{ "role": "user", "content": "hello" }]
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .expect("POST bogus model");
    assert_eq!(bogus_resp.status(), StatusCode::NOT_FOUND);
    let _ = bogus_resp.into_body().collect().await.unwrap();
    assert_eq!(
        rank0_state.recorded_len(),
        recorded_before_bogus,
        "unrouted bogus model must fail at Uplink before reaching rank-0"
    );

    // Verify all 9 authenticated gateway requests committed to SQLite (`request_logs` and
    // `usage_hourly`):
    // 1. GET /v1/models
    // 2. POST /v1/tokenize (logged under endpoint `/tokenize`)
    // 3. POST /v1/chat/completions (streaming, DeepSeek-V4)
    // 4. POST /v1/audio/voices
    // 5. gRPC CreateContinuation
    // 6. gRPC GetContinuation
    // 7. gRPC Append (root)
    // 8. gRPC CreateContinuation (grpc-encoding: gzip -> grpc_12)
    // 9. POST /v1/chat/completions (spark/nonexistent-xyz -> 404)
    let logged_rows = wait_for_logged_requests(&h1_client, &admin_url, 9).await;
    assert_eq!(logged_rows.len(), 9);

    let chat_row = logged_rows
        .iter()
        .find(|r| r["endpoint"] == "/v1/chat/completions" && r["status"] == 200)
        .expect("logged streaming chat row");
    assert_eq!(chat_row["key_id"], vk_id);
    assert_eq!(chat_row["streaming"], true);
    assert_eq!(chat_row["requested_model"], SERVED_MODEL);
    assert_eq!(chat_row["served_model"], SERVED_MODEL);
    assert_eq!(chat_row["prompt_tokens"], 20);
    assert_eq!(chat_row["completion_tokens"], 5);
    assert_eq!(chat_row["total_tokens"], 25);
    assert_eq!(chat_row["cached_tokens"], 12);

    let tokenize_row = logged_rows
        .iter()
        .find(|r| r["endpoint"] == "/tokenize")
        .expect("logged tokenize row");
    assert_eq!(tokenize_row["status"], 200);
    assert_eq!(tokenize_row["requested_model"], SERVED_MODEL);

    let voice_row = logged_rows
        .iter()
        .find(|r| r["endpoint"] == "/v1/audio/voices")
        .expect("logged audio voices row");
    assert_eq!(voice_row["status"], 200);
    assert_eq!(voice_row["requested_model"], SERVED_MODEL);

    let append_row = logged_rows
        .iter()
        .find(|r| r["endpoint"] == "/flare.continuations.v1.ContinuationService/Append")
        .expect("logged Append row");
    assert_eq!(append_row["status"], 200);
    assert_eq!(append_row["served_model"], SERVED_MODEL);
    assert_eq!(append_row["prompt_tokens"], 18);
    assert_eq!(append_row["cached_tokens"], 10);

    let gzip_row = logged_rows
        .iter()
        .find(|r| r["error_code"] == "grpc_12")
        .expect("logged compressed gRPC rejection row");
    assert_eq!(
        gzip_row["endpoint"],
        "/flare.continuations.v1.ContinuationService/CreateContinuation"
    );

    let bogus_row = logged_rows
        .iter()
        .find(|r| r["endpoint"] == "/v1/chat/completions" && r["status"] == 404)
        .expect("logged bogus-model 404 row");
    // Gateway strips the configured `spark/` prefix into canonical cluster model names when
    // recording `requested_model` in `request_logs`.
    assert_eq!(bogus_row["requested_model"], "nonexistent-xyz");
    assert!(bogus_row["served_model"].is_null());

    // Filtering `/admin/requests?model=_unknown` reconciles unrouted errors with `usage_hourly`.
    let unknown_reqs = admin_get_json(
        &h1_client,
        &format!("{admin_url}/admin/requests?model=_unknown"),
    )
    .await;
    let unknown_items = unknown_reqs["requests"]
        .as_array()
        .expect("_unknown requests array");
    assert_eq!(
        unknown_items.len(),
        3,
        "expected /v1/models, grpc_12, and 404 nonexistent-xyz under model=_unknown"
    );
    assert!(
        unknown_items
            .iter()
            .any(|r| r["status"] == 404 && r["requested_model"] == "nonexistent-xyz")
    );

    let usage_json = admin_get_json(&h1_client, &format!("{admin_url}/admin/usage")).await;
    assert_eq!(usage_json["totals"]["requests"], 9);
    assert_eq!(usage_json["totals"]["errors"], 2);
    assert_eq!(usage_json["totals"]["prompt_tokens"], 38);
    assert_eq!(usage_json["totals"]["completion_tokens"], 5);
    assert_eq!(usage_json["totals"]["total_tokens"], 43);
    assert_eq!(usage_json["totals"]["cached_tokens"], 22);

    let top_models = usage_json["top_models"]
        .as_array()
        .expect("top_models array");
    assert_eq!(
        top_models.len(),
        2,
        "usage_hourly must contain only DeepSeek-V4 and _unknown, got {top_models:?}"
    );
    assert!(
        !top_models
            .iter()
            .any(|m| m["model"] == "nonexistent-xyz" || m["model"] == "spark/nonexistent-xyz"),
        "unrouted bogus model must not create a standalone usage_hourly row"
    );
    let served_bucket = top_models
        .iter()
        .find(|m| m["model"] == SERVED_MODEL)
        .expect("DeepSeek-V4 usage bucket");
    assert_eq!(served_bucket["requests"], 6);
    assert_eq!(served_bucket["errors"], 0);
    assert_eq!(served_bucket["total_tokens"], 43);
    assert_eq!(served_bucket["cached_tokens"], 22);

    let unknown_bucket = top_models
        .iter()
        .find(|m| m["model"] == "_unknown")
        .expect("_unknown usage bucket");
    assert_eq!(unknown_bucket["requests"], 3);
    assert_eq!(unknown_bucket["errors"], 2);

    // 9. Clean shutdown of both real binaries and 0-byte SQLite WAL verification on Gateway.
    let gw_exit = gateway_child
        .shutdown_stdin_eof(Duration::from_secs(10))
        .await;
    assert!(
        gw_exit.success(),
        "expected clean chaldea-gateway exit on stdin EOF, got {gw_exit}"
    );
    for db in ["gateway.db", "gateway-logs.db"] {
        let wal = gateway_data_dir.join(format!("{db}-wal"));
        if wal.exists() {
            assert_eq!(
                fs::metadata(&wal).expect("stat wal").len(),
                0,
                "expected 0-byte WAL after graceful shutdown for {db}"
            );
        }
    }

    let uplink_exit = uplink_child.shutdown_sigterm(Duration::from_secs(10)).await;
    assert!(
        uplink_exit.success(),
        "expected clean chaldea uplink exit on SIGTERM, got {uplink_exit}"
    );
}
