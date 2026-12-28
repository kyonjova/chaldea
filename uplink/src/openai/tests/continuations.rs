use super::*;
use crate::openai::continuations::{
    CONTINUATION_IDLE_TTL, ContinuationEntry, ContinuationRegistry, GrpcFramePeek,
    MAX_CONTINUATION_ENTRIES, is_grpc_content_type, peek_append_parent_id, peek_append_response_id,
    peek_continuation_id, peek_grpc_frame, peek_session_start_parent_id,
    peek_session_turn_completed_id, read_body_bounded_with_timeout,
    read_first_grpc_frame_with_timeout,
};
use http_body::Frame;
use http_body_util::{BodyExt, Full, StreamBody};
use hyper::service::service_fn;
use hyper_util::rt::{TokioExecutor, TokioIo};
use std::net::SocketAddr;
use std::pin::Pin;
use std::task::{Context, Poll};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Notify, mpsc};

// ---- Minimal protobuf & gRPC test encoders ----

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

fn encode_len_field(field_num: u32, payload: &[u8], out: &mut Vec<u8>) {
    encode_varint(((field_num as u64) << 3) | 2, out);
    encode_varint(payload.len() as u64, out);
    out.extend_from_slice(payload);
}

fn encode_varint_field(field_num: u32, val: u64, out: &mut Vec<u8>) {
    encode_varint((field_num as u64) << 3, out);
    encode_varint(val, out);
}

fn encode_i64_field(field_num: u32, val: u64, out: &mut Vec<u8>) {
    encode_varint(((field_num as u64) << 3) | 1, out);
    out.extend_from_slice(&val.to_le_bytes());
}

fn encode_i32_field(field_num: u32, val: u32, out: &mut Vec<u8>) {
    encode_varint(((field_num as u64) << 3) | 5, out);
    out.extend_from_slice(&val.to_le_bytes());
}

fn grpc_frame(compressed: u8, payload: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(5 + payload.len());
    out.push(compressed);
    out.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    out.extend_from_slice(payload);
    out
}

fn encode_continuation_info(id: &str) -> Vec<u8> {
    let mut out = Vec::new();
    encode_len_field(1, id.as_bytes(), &mut out);
    encode_varint_field(2, 42, &mut out); // extra metadata field
    out
}

fn encode_append_header_req(parent_id: &str) -> Vec<u8> {
    let mut header = Vec::new();
    encode_len_field(1, parent_id.as_bytes(), &mut header);
    let mut req = Vec::new();
    encode_len_field(1, &header, &mut req);
    req
}

fn encode_append_chunk_req(chunk: &[u8]) -> Vec<u8> {
    let mut req = Vec::new();
    encode_len_field(2, chunk, &mut req);
    req
}

fn encode_append_resp(cont_id: &str) -> Vec<u8> {
    let info = encode_continuation_info(cont_id);
    let mut resp = Vec::new();
    encode_len_field(1, &info, &mut resp);
    resp
}

fn encode_session_start_turn(parent_id: &str) -> Vec<u8> {
    let mut start = Vec::new();
    if !parent_id.is_empty() {
        encode_len_field(1, parent_id.as_bytes(), &mut start);
    }
    encode_len_field(2, b"hello", &mut start);
    let mut event = Vec::new();
    encode_len_field(1, &start, &mut event);
    event
}

fn encode_session_turn_completed(cont_id: &str) -> Vec<u8> {
    let info = encode_continuation_info(cont_id);
    let mut completed = Vec::new();
    encode_len_field(1, &info, &mut completed);
    let mut event = Vec::new();
    encode_len_field(6, &completed, &mut event);
    event
}

fn decode_grpc_frames(mut raw: &[u8]) -> Vec<(u8, Vec<u8>)> {
    let mut frames = Vec::new();
    while raw.len() >= 5 {
        let compressed = raw[0];
        let len = u32::from_be_bytes([raw[1], raw[2], raw[3], raw[4]]) as usize;
        assert!(raw.len() >= 5 + len, "truncated gRPC frame in test");
        frames.push((compressed, raw[5..5 + len].to_vec()));
        raw = &raw[5 + len..];
    }
    assert!(raw.is_empty(), "trailing bytes after gRPC frames");
    frames
}

// ---- Test HTTP/2 gRPC client & server helpers ----

struct ChannelBody {
    rx: mpsc::Receiver<Result<Frame<Bytes>, std::io::Error>>,
}

impl http_body::Body for ChannelBody {
    type Data = Bytes;
    type Error = std::io::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        self.rx.poll_recv(cx)
    }
}

struct GrpcCallResult {
    status: StatusCode,
    headers: HeaderMap,
    data: Vec<u8>,
    trailers: Option<HeaderMap>,
}

impl GrpcCallResult {
    fn grpc_status(&self) -> Option<&str> {
        self.trailers
            .as_ref()
            .and_then(|t| t.get("grpc-status"))
            .or_else(|| self.headers.get("grpc-status"))
            .and_then(|v| v.to_str().ok())
    }

    fn grpc_message(&self) -> Option<&str> {
        self.trailers
            .as_ref()
            .and_then(|t| t.get("grpc-message"))
            .or_else(|| self.headers.get("grpc-message"))
            .and_then(|v| v.to_str().ok())
    }
}

async fn h2c_unary_grpc(
    addr: SocketAddr,
    path: &str,
    extra_headers: &[(&str, &str)],
    payload: Vec<u8>,
) -> GrpcCallResult {
    let tcp = TcpStream::connect(addr).await.unwrap();
    let (mut sender, conn) = hyper::client::conn::http2::Builder::new(TokioExecutor::new())
        .handshake(TokioIo::new(tcp))
        .await
        .unwrap();
    let driver = tokio::spawn(async move {
        let _ = conn.await;
    });

    let mut req = hyper::Request::builder()
        .method(Method::POST)
        .uri(format!("http://{addr}{path}"))
        .version(hyper::Version::HTTP_2)
        .header(header::CONTENT_TYPE, "application/grpc")
        .header(header::TE, "trailers");
    for (k, v) in extra_headers {
        req = req.header(*k, *v);
    }
    let req = req.body(Full::new(Bytes::from(payload))).unwrap();
    let resp = sender.send_request(req).await.unwrap();
    let status = resp.status();
    let headers = resp.headers().clone();
    let mut body = resp.into_body();
    let mut data = Vec::new();
    let mut trailers = None;
    while let Some(frame) = body.frame().await {
        let frame = frame.unwrap();
        if let Some(d) = frame.data_ref() {
            data.extend_from_slice(d);
        }
        if let Some(t) = frame.trailers_ref() {
            trailers = Some(t.clone());
        }
    }
    drop(sender);
    let _ = driver.await;
    GrpcCallResult {
        status,
        headers,
        data,
        trailers,
    }
}

#[derive(Clone, Debug)]
struct CapturedGrpcCall {
    replica: String,
    _path: String,
    headers: HashMap<String, String>,
    frames: Vec<(u8, Vec<u8>)>,
}

#[derive(Default)]
struct MockHeliosGrpcHooks {
    /// Optional pause gate for `Append` or `Session` so tests can observe open streams.
    stream_entered: Option<Arc<Notify>>,
    stream_release: Option<Arc<Notify>>,
}

async fn spawn_mock_helios_grpc(
    replica: &'static str,
    hits: Arc<Mutex<Vec<CapturedGrpcCall>>>,
    hooks: MockHeliosGrpcHooks,
) -> (String, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let seq = Arc::new(AtomicU64::new(0));
    let hooks = Arc::new(hooks);

    let handle = tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let hits = hits.clone();
            let seq = seq.clone();
            let hooks = hooks.clone();
            tokio::spawn(async move {
                let svc = service_fn(move |req: hyper::Request<hyper::body::Incoming>| {
                    let hits = hits.clone();
                    let seq = seq.clone();
                    let hooks = hooks.clone();
                    async move {
                        let path = req.uri().path().to_owned();
                        let mut hdrs = HashMap::new();
                        for (k, v) in req.headers() {
                            if let Ok(s) = v.to_str() {
                                hdrs.insert(k.as_str().to_owned(), s.to_owned());
                            }
                        }

                        if path.ends_with("/Session") {
                            let (tx, rx) = mpsc::channel(16);
                            let mut in_body = req.into_body();
                            tokio::spawn(async move {
                                let mut buf = Vec::new();
                                let mut frames = Vec::new();
                                let mut entered = false;
                                while let Some(frame_res) = in_body.frame().await {
                                    let Ok(frame) = frame_res else {
                                        return;
                                    };
                                    if let Some(d) = frame.data_ref() {
                                        buf.extend_from_slice(d);
                                        while buf.len() >= 5 {
                                            let comp = buf[0];
                                            let len = u32::from_be_bytes([
                                                buf[1], buf[2], buf[3], buf[4],
                                            ])
                                                as usize;
                                            if buf.len() < 5 + len {
                                                break;
                                            }
                                            let payload = buf[5..5 + len].to_vec();
                                            buf.drain(..5 + len);
                                            frames.push((comp, payload));
                                            if !entered {
                                                entered = true;
                                                if let Some(ref notify) = hooks.stream_entered {
                                                    notify.notify_waiters();
                                                }
                                                if let Some(ref release) = hooks.stream_release {
                                                    release.notified().await;
                                                }
                                            }
                                            let n = seq.fetch_add(1, Ordering::Relaxed) + 1;
                                            let cid = format!("{replica}_sess_{n}");
                                            let ev =
                                                grpc_frame(0, &encode_session_turn_completed(&cid));
                                            if tx
                                                .send(Ok(Frame::data(Bytes::from(ev))))
                                                .await
                                                .is_err()
                                            {
                                                return;
                                            }
                                        }
                                    }
                                }
                                hits.lock().unwrap().push(CapturedGrpcCall {
                                    replica: replica.to_owned(),
                                    _path: path,
                                    headers: hdrs,
                                    frames,
                                });
                                let mut trailers = HeaderMap::new();
                                trailers.insert("grpc-status", HeaderValue::from_static("0"));
                                trailers.insert(
                                    "x-mock-trailer",
                                    HeaderValue::from_static("session-done"),
                                );
                                let _ = tx.send(Ok(Frame::trailers(trailers))).await;
                            });
                            let resp = hyper::Response::builder()
                                .status(StatusCode::OK)
                                .header(header::CONTENT_TYPE, "application/grpc")
                                .body(ChannelBody { rx })
                                .unwrap();
                            return Ok::<_, std::convert::Infallible>(resp);
                        }

                        // Buffer full client stream for unary / Append.
                        let mut in_body = req.into_body();
                        let mut raw = Vec::new();
                        let mut notified_append = false;
                        while let Some(frame_res) = in_body.frame().await {
                            let Ok(frame) = frame_res else {
                                let (tx, rx) = mpsc::channel(1);
                                drop(tx);
                                return Ok(hyper::Response::builder()
                                    .status(StatusCode::OK)
                                    .body(ChannelBody { rx })
                                    .unwrap());
                            };
                            if let Some(d) = frame.data_ref() {
                                raw.extend_from_slice(d);
                                if path.ends_with("/Append") && !notified_append && raw.len() >= 5 {
                                    notified_append = true;
                                    if let Some(ref notify) = hooks.stream_entered {
                                        notify.notify_waiters();
                                    }
                                    if let Some(ref release) = hooks.stream_release {
                                        release.notified().await;
                                    }
                                }
                            }
                        }
                        let frames = decode_grpc_frames(&raw);
                        hits.lock().unwrap().push(CapturedGrpcCall {
                            replica: replica.to_owned(),
                            _path: path.clone(),
                            headers: hdrs.clone(),
                            frames: frames.clone(),
                        });

                        let (tx, rx) = mpsc::channel(4);
                        if hdrs
                            .get("x-test-force-not-found-trailers")
                            .map(String::as_str)
                            == Some("1")
                        {
                            let mut trailers = HeaderMap::new();
                            trailers.insert("grpc-status", HeaderValue::from_static("5"));
                            trailers
                                .insert("grpc-message", HeaderValue::from_static("already%20gone"));
                            let _ = tx.send(Ok(Frame::trailers(trailers))).await;
                            return Ok(hyper::Response::builder()
                                .status(StatusCode::OK)
                                .header(header::CONTENT_TYPE, "application/grpc")
                                .body(ChannelBody { rx })
                                .unwrap());
                        }
                        if hdrs.get("x-test-force-not-found-only").map(String::as_str) == Some("1")
                        {
                            drop(tx);
                            return Ok(hyper::Response::builder()
                                .status(StatusCode::OK)
                                .header(header::CONTENT_TYPE, "application/grpc")
                                .header("grpc-status", "5")
                                .header("grpc-message", "already%20gone")
                                .body(ChannelBody { rx })
                                .unwrap());
                        }
                        if hdrs.get("x-test-force-trailers-only").map(String::as_str) == Some("1") {
                            drop(tx);
                            return Ok(hyper::Response::builder()
                                .status(StatusCode::OK)
                                .header(header::CONTENT_TYPE, "application/grpc")
                                .header("grpc-status", "3")
                                .header("grpc-message", "bad%20input")
                                .body(ChannelBody { rx })
                                .unwrap());
                        }
                        if hdrs.get("x-test-force-data-error").map(String::as_str) == Some("1") {
                            let _ = tx
                                .send(Ok(Frame::data(Bytes::from(grpc_frame(
                                    0,
                                    &encode_continuation_info("should_not_register"),
                                )))))
                                .await;
                            let mut trailers = HeaderMap::new();
                            trailers.insert("grpc-status", HeaderValue::from_static("13"));
                            trailers.insert("grpc-message", HeaderValue::from_static("boom%21"));
                            let _ = tx.send(Ok(Frame::trailers(trailers))).await;
                            return Ok(hyper::Response::builder()
                                .status(StatusCode::OK)
                                .header(header::CONTENT_TYPE, "application/grpc")
                                .body(ChannelBody { rx })
                                .unwrap());
                        }

                        let reply_frame = if path.ends_with("/GetCapabilities") {
                            let mut cap = Vec::new();
                            encode_len_field(1, replica.as_bytes(), &mut cap);
                            grpc_frame(0, &cap)
                        } else if path.ends_with("/CreateContinuation") {
                            let n = seq.fetch_add(1, Ordering::Relaxed) + 1;
                            let cid = format!("{replica}_cont_{n}");
                            grpc_frame(0, &encode_continuation_info(&cid))
                        } else if path.ends_with("/Append") {
                            let n = seq.fetch_add(1, Ordering::Relaxed) + 1;
                            let cid = format!("{replica}_appended_{n}");
                            grpc_frame(0, &encode_append_resp(&cid))
                        } else if path.ends_with("/GetContinuation") {
                            let id = frames
                                .first()
                                .and_then(|(_, p)| peek_continuation_id(p))
                                .unwrap_or_else(|| "unknown".into());
                            grpc_frame(0, &encode_continuation_info(&id))
                        } else if path.ends_with("/DeleteContinuation") {
                            grpc_frame(0, &[])
                        } else {
                            let mut trailers = HeaderMap::new();
                            trailers.insert("grpc-status", HeaderValue::from_static("12"));
                            let _ = tx.send(Ok(Frame::trailers(trailers))).await;
                            return Ok(hyper::Response::builder()
                                .status(StatusCode::OK)
                                .header(header::CONTENT_TYPE, "application/grpc")
                                .body(ChannelBody { rx })
                                .unwrap());
                        };

                        let _ = tx.send(Ok(Frame::data(Bytes::from(reply_frame)))).await;
                        let mut trailers = HeaderMap::new();
                        trailers.insert("grpc-status", HeaderValue::from_static("0"));
                        trailers.insert("x-mock-replica", HeaderValue::from_static(replica));
                        let _ = tx.send(Ok(Frame::trailers(trailers))).await;

                        let mut resp_builder = hyper::Response::builder()
                            .status(StatusCode::OK)
                            .header(header::CONTENT_TYPE, "application/grpc");
                        if hdrs.get("x-test-upstream-group-hdr").map(String::as_str) == Some("1") {
                            resp_builder = resp_builder.header("x-chaldea-group", "spoofed-group");
                        }
                        Ok(resp_builder.body(ChannelBody { rx }).unwrap())
                    }
                });
                let _ = hyper::server::conn::http2::Builder::new(TokioExecutor::new())
                    .serve_connection(TokioIo::new(stream), svc)
                    .await;
            });
        }
    });
    (format!("http://{addr}"), handle)
}

async fn spawn_chaldea_openai_server(
    app: Arc<App>,
) -> (
    SocketAddr,
    tokio::sync::oneshot::Sender<()>,
    tokio::task::JoinHandle<()>,
) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
    let r = router(app);
    let handle = tokio::spawn(async move {
        let _ = serve_listener(listener, r, async move {
            let _ = shutdown_rx.await;
        })
        .await;
    });
    (addr, shutdown_tx, handle)
}

// ---- Unit tests: Protobuf wire-tag peeker & ContinuationRegistry ----

#[test]
fn protobuf_wire_tag_peeker_handles_valid_nested_unknown_compressed_and_malformed() {
    // 1. Direct string field 1 with unknown future fields (varint, i64, len, i32) before & after.
    let mut msg = Vec::new();
    encode_varint_field(99, 123_456, &mut msg);
    encode_i64_field(98, 0x0102_0304_0506_0708, &mut msg);
    encode_len_field(97, b"future-field", &mut msg);
    encode_len_field(1, b"cont_first", &mut msg);
    encode_i32_field(96, 0xdead_beef, &mut msg);
    // Protobuf last-wins merge semantics.
    encode_len_field(1, b"cont_final_42", &mut msg);
    assert_eq!(peek_continuation_id(&msg).as_deref(), Some("cont_final_42"));

    // 2. AppendRequest field 1 -> field 1 and AppendResponse field 1 -> field 1.
    let append_req = encode_append_header_req("cont_parent_7");
    assert_eq!(
        peek_append_parent_id(&append_req).as_deref(),
        Some("cont_parent_7")
    );
    let append_resp = encode_append_resp("cont_child_8");
    assert_eq!(
        peek_append_response_id(&append_resp).as_deref(),
        Some("cont_child_8")
    );

    // 3. SessionClientEvent StartTurn (1 -> 1) both pinned and empty root turn.
    let pinned_start = encode_session_start_turn("cont_root_9");
    assert_eq!(
        peek_session_start_parent_id(&pinned_start).as_deref(),
        Some("cont_root_9")
    );
    let root_start = encode_session_start_turn("");
    assert_eq!(peek_session_start_parent_id(&root_start), None);

    // 4. SessionServerEvent TurnCompleted (6 -> 1 -> 1).
    let mut turn_done = Vec::new();
    encode_varint_field(2, 1, &mut turn_done); // non-matching event field
    turn_done.extend_from_slice(&encode_session_turn_completed("cont_turn_99"));
    assert_eq!(
        peek_session_turn_completed_id(&turn_done).as_deref(),
        Some("cont_turn_99")
    );

    // 5. gRPC 5-byte frame peeker: uncompressed vs compressed vs truncated.
    let raw_uncomp = grpc_frame(0, &msg);
    assert_eq!(
        peek_grpc_frame(&raw_uncomp),
        Some(GrpcFramePeek::Uncompressed(&msg))
    );
    let raw_comp = grpc_frame(1, &[0x1f, 0x8b, 0x08, 0x00]);
    assert_eq!(peek_grpc_frame(&raw_comp), Some(GrpcFramePeek::Compressed));
    assert_eq!(peek_grpc_frame(&[0, 0, 0, 0]), None); // < 5 bytes
    assert_eq!(peek_grpc_frame(&[0, 0, 0, 0, 10, 1, 2]), None); // truncated payload
    assert_eq!(peek_grpc_frame(&[2, 0, 0, 0, 0]), None); // invalid compression flag

    // 6. Malformed / truncated / oversized varint inputs never panic.
    let oversized_varint = vec![0x80; 12];
    assert_eq!(peek_continuation_id(&oversized_varint), None);
    // Out-of-bounds length-delimited field.
    assert_eq!(peek_continuation_id(&[0x0a, 0x7f, b'a', b'b']), None);
    // Truncated i64 / i32.
    assert_eq!(peek_continuation_id(&[0x09, 1, 2, 3]), None);
    assert_eq!(peek_continuation_id(&[0x0d, 1, 2]), None);
    // Invalid wire type 3 (SGROUP) and 6.
    assert_eq!(peek_continuation_id(&[0x0b, 0x0a, 1, b'x']), None);
    assert_eq!(peek_continuation_id(&[0x0e, 0x0a, 1, b'x']), None);
    // Invalid UTF-8 string.
    assert_eq!(peek_continuation_id(&[0x0a, 2, 0xff, 0xfe]), None);
}

#[test]
fn continuation_registry_enforces_lru_bound_and_idle_ttl() {
    let reg = ContinuationRegistry::default();
    let base = Instant::now();
    {
        let mut map = reg.entries_for_test();
        for i in 0..MAX_CONTINUATION_ENTRIES {
            map.insert(
                format!("cont_{i}"),
                ContinuationEntry {
                    group: "g1".into(),
                    rank0_url: "http://127.0.0.1:8001".into(),
                    instance_epoch: "l1".into(),
                    last_seen: base
                        .checked_sub(Duration::from_secs((MAX_CONTINUATION_ENTRIES - i) as u64))
                        .unwrap_or(base),
                },
            );
        }
    }
    // Lookup refreshes `cont_0` so `cont_1` becomes the oldest LRU victim.
    assert!(reg.lookup("cont_0").is_some());
    reg.record(
        "cont_new".into(),
        "g1".into(),
        "http://127.0.0.1:8001".into(),
        "l1".into(),
    );
    assert_eq!(reg.entries_for_test().len(), MAX_CONTINUATION_ENTRIES);
    assert!(reg.lookup("cont_0").is_some());
    assert!(reg.lookup("cont_new").is_some());
    assert!(reg.lookup("cont_1").is_none());

    // Simulate expired entry past `CONTINUATION_IDLE_TTL`.
    {
        let mut map = reg.entries_for_test();
        map.get_mut("cont_new").unwrap().last_seen = Instant::now()
            .checked_sub(CONTINUATION_IDLE_TTL + Duration::from_secs(5))
            .unwrap();
    }
    assert!(reg.lookup("cont_new").is_none());
    assert!(!reg.entries_for_test().contains_key("cont_new"));
}

// ---- Integration tests: HTTP/1.1 + HTTP/2 h2c coexistence, auth, routing ----

#[tokio::test]
async fn h2c_grpc_coexists_with_http1_enforces_grpc_auth_and_routes_get_capabilities() {
    let hits = Arc::new(Mutex::new(Vec::new()));
    let (url_a, srv_a) =
        spawn_mock_helios_grpc("grp-a", hits.clone(), MockHeliosGrpcHooks::default()).await;
    let (url_b, srv_b) =
        spawn_mock_helios_grpc("grp-b", hits.clone(), MockHeliosGrpcHooks::default()).await;

    let (app, dir) = make_test_app(
        "grpc-coexist",
        OpenAiRouterConfig {
            enabled: true,
            require_auth: true,
            api_keys: vec!["sk-grpc-secret".into()],
            active_model_alias: Some("active".into()),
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
            groups: vec![
                make_sample_group("grp-a", "la-1", "Qwen3-Coder", 0, 0),
                make_sample_group("grp-b", "lb-1", "DeepSeek-Coder", 2, 0),
            ],
            agent: None,
        }],
    };
    app.store.ingest(&sample);
    app.store.set_group_detail(
        "grp-a",
        "la-1",
        FlareDetail {
            url: url_a,
            model: ModelMetadata {
                id: "Qwen3-Coder".into(),
                ..ModelMetadata::default()
            },
            ..FlareDetail::default()
        },
    );
    app.store.set_group_detail(
        "grp-b",
        "lb-1",
        FlareDetail {
            url: url_b,
            model: ModelMetadata {
                id: "DeepSeek-Coder".into(),
                ..ModelMetadata::default()
            },
            ..FlareDetail::default()
        },
    );

    let (addr, shutdown_tx, server_handle) = spawn_chaldea_openai_server(app.clone()).await;

    // 1. HTTP/1.1 GET /v1/models without key returns 401 JSON; with key returns 200 JSON.
    let client = reqwest::Client::builder().http1_only().build().unwrap();
    let unauth_http = client
        .get(format!("http://{addr}/v1/models"))
        .send()
        .await
        .unwrap();
    assert_eq!(unauth_http.status(), StatusCode::UNAUTHORIZED);

    let ok_http = client
        .get(format!("http://{addr}/v1/models"))
        .header(header::AUTHORIZATION, "Bearer sk-grpc-secret")
        .send()
        .await
        .unwrap();
    assert_eq!(ok_http.status(), StatusCode::OK);
    let models_bytes = ok_http.bytes().await.unwrap();
    let models_json: Value = serde_json::from_slice(&models_bytes).unwrap();
    assert!(models_json["data"].as_array().unwrap().len() >= 2);

    // 2. gRPC GetCapabilities with bad Bearer key returns HTTP 200 + grpc-status: 16.
    let bad_auth = h2c_unary_grpc(
        addr,
        "/flare.continuations.v1.ContinuationService/GetCapabilities",
        &[("authorization", "Bearer wrong-key")],
        grpc_frame(0, &[]),
    )
    .await;
    assert_eq!(bad_auth.status, StatusCode::OK);
    assert!(
        bad_auth
            .headers
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .is_some_and(|ct| ct.starts_with("application/grpc"))
    );
    assert_eq!(bad_auth.grpc_status(), Some("16"));
    assert!(bad_auth.grpc_message().is_some_and(|m| !m.is_empty()));

    // 3. Unknown RPC method returns grpc-status: 12 (UNIMPLEMENTED).
    let unimpl = h2c_unary_grpc(
        addr,
        "/flare.continuations.v1.ContinuationService/NoSuchRpc",
        &[("authorization", "Bearer sk-grpc-secret")],
        grpc_frame(0, &[]),
    )
    .await;
    assert_eq!(unimpl.status, StatusCode::OK);
    assert_eq!(unimpl.grpc_status(), Some("12"));

    // 4. GetCapabilities with x-chaldea-model routes to grp-b, strips auth/browser/routing headers,
    //    preserves grpc-timeout, attaches x-chaldea-group, and forwards upstream trailers.
    let cap_b = h2c_unary_grpc(
        addr,
        "/flare.continuations.v1.ContinuationService/GetCapabilities",
        &[
            ("authorization", "Bearer sk-grpc-secret"),
            ("x-api-key", "sk-grpc-secret"),
            ("x-chaldea-model", " DeepSeek-Coder "),
            ("origin", "https://browser.example.com"),
            ("sec-fetch-site", "cross-site"),
            ("grpc-timeout", "15S"),
        ],
        grpc_frame(0, &[]),
    )
    .await;
    assert_eq!(cap_b.status, StatusCode::OK);
    assert_eq!(cap_b.grpc_status(), Some("0"));
    assert_eq!(
        cap_b
            .headers
            .get("x-chaldea-group")
            .and_then(|v| v.to_str().ok()),
        Some("grp-b")
    );
    assert_eq!(
        cap_b
            .trailers
            .as_ref()
            .and_then(|t| t.get("x-mock-replica"))
            .and_then(|v| v.to_str().ok()),
        Some("grp-b")
    );
    {
        let log = hits.lock().unwrap();
        let last = log.last().unwrap();
        assert_eq!(last.replica, "grp-b");
        assert!(!last.headers.contains_key("authorization"));
        assert!(!last.headers.contains_key("x-api-key"));
        assert!(!last.headers.contains_key("x-chaldea-model"));
        assert!(!last.headers.contains_key("origin"));
        assert!(!last.headers.contains_key("sec-fetch-site"));
        assert_eq!(
            last.headers.get("grpc-timeout").map(String::as_str),
            Some("15S")
        );
        assert_eq!(
            last.headers.get("te").map(String::as_str),
            Some("trailers"),
            "outgoing upstream gRPC requests must carry te: trailers"
        );
    }

    // 5. Omitted x-chaldea-model falls back to active_model_alias (lowest-load grp-a).
    let cap_default = h2c_unary_grpc(
        addr,
        "/flare.continuations.v1.ContinuationService/GetCapabilities",
        &[("authorization", "Bearer sk-grpc-secret")],
        grpc_frame(0, &[]),
    )
    .await;
    assert_eq!(cap_default.grpc_status(), Some("0"));
    assert_eq!(
        cap_default
            .headers
            .get("x-chaldea-group")
            .and_then(|v| v.to_str().ok()),
        Some("grp-a")
    );

    // 6. Upstream Trailers-Only and Data+Trailers error propagation verbatim.
    let to_err = h2c_unary_grpc(
        addr,
        "/flare.continuations.v1.ContinuationService/GetCapabilities",
        &[
            ("authorization", "Bearer sk-grpc-secret"),
            ("x-test-force-trailers-only", "1"),
        ],
        grpc_frame(0, &[]),
    )
    .await;
    assert_eq!(to_err.status, StatusCode::OK);
    assert_eq!(to_err.grpc_status(), Some("3"));
    assert_eq!(to_err.grpc_message(), Some("bad%20input"));

    let data_err = h2c_unary_grpc(
        addr,
        "/flare.continuations.v1.ContinuationService/CreateContinuation",
        &[
            ("authorization", "Bearer sk-grpc-secret"),
            ("x-test-force-data-error", "1"),
        ],
        grpc_frame(0, &[]),
    )
    .await;
    assert_eq!(data_err.status, StatusCode::OK);
    assert_eq!(data_err.grpc_status(), Some("13"));
    assert_eq!(data_err.grpc_message(), Some("boom%21"));
    assert!(
        app.openai
            .continuations
            .lookup("should_not_register")
            .is_none(),
        "failed CreateContinuation must not register a continuation ID"
    );

    // 7. Compressed gRPC frame (compressed == 1) forwards opaquely without failing.
    let compressed_res = h2c_unary_grpc(
        addr,
        "/flare.continuations.v1.ContinuationService/GetCapabilities",
        &[
            ("authorization", "Bearer sk-grpc-secret"),
            ("grpc-encoding", "gzip"),
        ],
        grpc_frame(1, &[0x1f, 0x8b, 0x08, 0x00, 0x01, 0x02]),
    )
    .await;
    assert_eq!(compressed_res.status, StatusCode::OK);
    assert_eq!(compressed_res.grpc_status(), Some("0"));
    {
        let log = hits.lock().unwrap();
        let last = log.last().unwrap();
        assert_eq!(last.frames.len(), 1);
        assert_eq!(last.frames[0].0, 1);
        assert_eq!(last.frames[0].1, vec![0x1f, 0x8b, 0x08, 0x00, 0x01, 0x02]);
    }

    let _ = shutdown_tx.send(());
    let _ = server_handle.await;
    srv_a.abort();
    srv_b.abort();
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn sticky_pinning_across_two_replicas_for_create_append_session_get_delete() {
    let hits = Arc::new(Mutex::new(Vec::new()));
    let (url_a, srv_a) =
        spawn_mock_helios_grpc("rep-a", hits.clone(), MockHeliosGrpcHooks::default()).await;
    let (url_b, srv_b) =
        spawn_mock_helios_grpc("rep-b", hits.clone(), MockHeliosGrpcHooks::default()).await;

    // No active_model_alias configured: sole active text model across 2 replicas still works out of the box!
    let (app, dir) = make_test_app(
        "grpc-sticky",
        OpenAiRouterConfig {
            enabled: true,
            require_auth: false,
            active_model_alias: None,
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
            groups: vec![
                make_sample_group("rep-a", "launch-a-1", "Qwen3-Coder", 0, 0),
                make_sample_group("rep-b", "launch-b-1", "Qwen3-Coder", 0, 0),
            ],
            agent: None,
        }],
    };
    app.store.ingest(&sample);
    app.store.set_group_detail(
        "rep-a",
        "launch-a-1",
        FlareDetail {
            url: url_a,
            model: ModelMetadata {
                id: "Qwen3-Coder".into(),
                ..ModelMetadata::default()
            },
            ..FlareDetail::default()
        },
    );
    app.store.set_group_detail(
        "rep-b",
        "launch-b-1",
        FlareDetail {
            url: url_b,
            model: ModelMetadata {
                id: "Qwen3-Coder".into(),
                ..ModelMetadata::default()
            },
            ..FlareDetail::default()
        },
    );

    let (addr, shutdown_tx, server_handle) = spawn_chaldea_openai_server(app.clone()).await;

    // 1. CreateContinuation -> registers continuation ID on owning replica.
    let created = h2c_unary_grpc(
        addr,
        "/flare.continuations.v1.ContinuationService/CreateContinuation",
        &[],
        grpc_frame(0, &[]),
    )
    .await;
    assert_eq!(created.grpc_status(), Some("0"));
    let owner = created
        .headers
        .get("x-chaldea-group")
        .unwrap()
        .to_str()
        .unwrap()
        .to_owned();
    let created_frames = decode_grpc_frames(&created.data);
    let cont_id = peek_continuation_id(&created_frames[0].1).unwrap();
    assert!(
        cont_id.starts_with(&owner),
        "cont_id={cont_id} owner={owner}"
    );

    // 2. Multi-frame client-streaming Append pinned to `owner` -> registers `cont_appended`.
    let append_stream_frames = vec![
        Ok::<_, std::io::Error>(Frame::data(Bytes::from(grpc_frame(
            0,
            &encode_append_header_req(&cont_id),
        )))),
        Ok(Frame::data(Bytes::from(grpc_frame(
            0,
            &encode_append_chunk_req(b"chunk-1"),
        )))),
        Ok(Frame::data(Bytes::from(grpc_frame(
            0,
            &encode_append_chunk_req(b"chunk-2"),
        )))),
    ];
    let tcp = TcpStream::connect(addr).await.unwrap();
    let (mut sender, conn) = hyper::client::conn::http2::Builder::new(TokioExecutor::new())
        .handshake(TokioIo::new(tcp))
        .await
        .unwrap();
    let driver = tokio::spawn(async move {
        let _ = conn.await;
    });
    let append_req = hyper::Request::builder()
        .method(Method::POST)
        .uri(format!(
            "http://{addr}/flare.continuations.v1.ContinuationService/Append"
        ))
        .version(hyper::Version::HTTP_2)
        .header(header::CONTENT_TYPE, "application/grpc")
        .header(header::TE, "trailers")
        .body(StreamBody::new(stream::iter(append_stream_frames)))
        .unwrap();
    let append_resp = sender.send_request(append_req).await.unwrap();
    assert_eq!(
        append_resp
            .headers()
            .get("x-chaldea-group")
            .and_then(|v| v.to_str().ok()),
        Some(owner.as_str())
    );
    let mut append_body = append_resp.into_body();
    let mut append_data = Vec::new();
    let mut append_trailers = None;
    while let Some(f) = append_body.frame().await {
        let f = f.unwrap();
        if let Some(d) = f.data_ref() {
            append_data.extend_from_slice(d);
        }
        if let Some(t) = f.trailers_ref() {
            append_trailers = Some(t.clone());
        }
    }
    assert_eq!(
        append_trailers
            .as_ref()
            .and_then(|t| t.get("grpc-status"))
            .and_then(|v| v.to_str().ok()),
        Some("0")
    );
    let appended_frames = decode_grpc_frames(&append_data);
    let appended_id = peek_append_response_id(&appended_frames[0].1).unwrap();
    assert!(appended_id.starts_with(&owner));
    // Verify mock received all 3 frames!
    assert_eq!(hits.lock().unwrap().last().unwrap().frames.len(), 3);
    drop(sender);
    let _ = driver.await;

    // 3. Multi-frame bidi-streaming Session pinned to `appended_id` -> streams 2 turns concurrently
    //    and registers each TurnCompleted continuation ID mid-stream!
    let tcp = TcpStream::connect(addr).await.unwrap();
    let (mut sender, conn) = hyper::client::conn::http2::Builder::new(TokioExecutor::new())
        .handshake(TokioIo::new(tcp))
        .await
        .unwrap();
    let driver = tokio::spawn(async move {
        let _ = conn.await;
    });
    let (req_tx, req_rx) = mpsc::channel::<Result<Frame<Bytes>, std::io::Error>>(8);
    // Send turn 1 StartTurn pinned to appended_id.
    req_tx
        .send(Ok(Frame::data(Bytes::from(grpc_frame(
            0,
            &encode_session_start_turn(&appended_id),
        )))))
        .await
        .unwrap();
    let sess_req = hyper::Request::builder()
        .method(Method::POST)
        .uri(format!(
            "http://{addr}/flare.continuations.v1.ContinuationService/Session"
        ))
        .version(hyper::Version::HTTP_2)
        .header(header::CONTENT_TYPE, "application/grpc")
        .header(header::TE, "trailers")
        .body(ChannelBody { rx: req_rx })
        .unwrap();
    let sess_resp = sender.send_request(sess_req).await.unwrap();
    assert_eq!(
        sess_resp
            .headers()
            .get("x-chaldea-group")
            .and_then(|v| v.to_str().ok()),
        Some(owner.as_str())
    );
    let mut sess_body = sess_resp.into_body();
    // Read turn 1 response BEFORE sending turn 2 (proves true concurrent bidi streaming!).
    let mut turn1_bytes = Vec::new();
    while turn1_bytes.len() < 5 {
        let f = sess_body.frame().await.unwrap().unwrap();
        turn1_bytes.extend_from_slice(f.data_ref().unwrap());
    }
    let turn1_frames = decode_grpc_frames(&turn1_bytes);
    let turn1_id = peek_session_turn_completed_id(&turn1_frames[0].1).unwrap();
    assert!(turn1_id.starts_with(&owner));
    // Must ALREADY be registered mid-stream!
    assert_eq!(
        app.openai.continuations.lookup(&turn1_id).map(|e| e.group),
        Some(owner.clone())
    );

    // Send turn 2 on the same open Session, then close client stream.
    req_tx
        .send(Ok(Frame::data(Bytes::from(grpc_frame(
            0,
            &encode_session_start_turn(&turn1_id),
        )))))
        .await
        .unwrap();
    drop(req_tx);

    let mut turn2_bytes = Vec::new();
    let mut sess_trailers = None;
    while let Some(f) = sess_body.frame().await {
        let f = f.unwrap();
        if let Some(d) = f.data_ref() {
            turn2_bytes.extend_from_slice(d);
        }
        if let Some(t) = f.trailers_ref() {
            sess_trailers = Some(t.clone());
        }
    }
    assert_eq!(
        sess_trailers
            .as_ref()
            .and_then(|t| t.get("grpc-status"))
            .and_then(|v| v.to_str().ok()),
        Some("0")
    );
    assert_eq!(
        sess_trailers
            .as_ref()
            .and_then(|t| t.get("x-mock-trailer"))
            .and_then(|v| v.to_str().ok()),
        Some("session-done")
    );
    let turn2_frames = decode_grpc_frames(&turn2_bytes);
    let turn2_id = peek_session_turn_completed_id(&turn2_frames[0].1).unwrap();
    assert!(turn2_id.starts_with(&owner));
    drop(sender);
    let _ = driver.await;

    // 4. GetContinuation pinned to `owner` for `turn2_id`.
    let mut get_msg = Vec::new();
    encode_len_field(1, turn2_id.as_bytes(), &mut get_msg);
    let got = h2c_unary_grpc(
        addr,
        "/flare.continuations.v1.ContinuationService/GetContinuation",
        &[],
        grpc_frame(0, &get_msg),
    )
    .await;
    assert_eq!(got.grpc_status(), Some("0"));
    assert_eq!(
        got.headers
            .get("x-chaldea-group")
            .and_then(|v| v.to_str().ok()),
        Some(owner.as_str())
    );

    // 5. DeleteContinuation removes entry so follow-up GetContinuation returns NOT_FOUND (5).
    let deleted = h2c_unary_grpc(
        addr,
        "/flare.continuations.v1.ContinuationService/DeleteContinuation",
        &[],
        grpc_frame(0, &get_msg),
    )
    .await;
    assert_eq!(deleted.grpc_status(), Some("0"));
    assert!(app.openai.continuations.lookup(&turn2_id).is_none());

    let hits_before = hits.lock().unwrap().len();
    let after_delete = h2c_unary_grpc(
        addr,
        "/flare.continuations.v1.ContinuationService/GetContinuation",
        &[],
        grpc_frame(0, &get_msg),
    )
    .await;
    assert_eq!(after_delete.grpc_status(), Some("5"));
    assert_eq!(
        hits.lock().unwrap().len(),
        hits_before,
        "deleted continuation must fail locally with NOT_FOUND without hitting upstream"
    );

    // 6. Root Session (empty parent_continuation_id) routes cleanly and registers its child ID.
    let root_sess = h2c_unary_grpc(
        addr,
        "/flare.continuations.v1.ContinuationService/Session",
        &[],
        grpc_frame(0, &encode_session_start_turn("")),
    )
    .await;
    assert_eq!(root_sess.grpc_status(), Some("0"));
    let root_frames = decode_grpc_frames(&root_sess.data);
    let root_child = peek_session_turn_completed_id(&root_frames[0].1).unwrap();
    assert!(app.openai.continuations.lookup(&root_child).is_some());

    let _ = shutdown_tx.send(());
    let _ = server_handle.await;
    srv_a.abort();
    srv_b.abort();
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn stale_continuation_after_group_restart_returns_not_found_and_evicts() {
    let hits = Arc::new(Mutex::new(Vec::new()));
    let (url_a, srv_a) =
        spawn_mock_helios_grpc("rep-a", hits.clone(), MockHeliosGrpcHooks::default()).await;

    let (app, dir) = make_test_app(
        "grpc-stale",
        OpenAiRouterConfig {
            enabled: true,
            require_auth: false,
            ..OpenAiRouterConfig::default()
        },
    );
    seed_serving_group(&app.store, "rep-a", "Qwen3-Coder", &url_a, 0, 0);

    let (addr, shutdown_tx, server_handle) = spawn_chaldea_openai_server(app.clone()).await;

    let created = h2c_unary_grpc(
        addr,
        "/flare.continuations.v1.ContinuationService/CreateContinuation",
        &[],
        grpc_frame(0, &[]),
    )
    .await;
    assert_eq!(created.grpc_status(), Some("0"));
    let cont_id = peek_continuation_id(&decode_grpc_frames(&created.data)[0].1).unwrap();
    assert!(app.openai.continuations.lookup(&cont_id).is_some());

    // Simulate group restart on the exact same group & URL with a new launch ID (instance_epoch).
    let restarted = Sample {
        cluster: "sparks".into(),
        at: 1_796_785_100_000,
        nodes: vec![SampleNode {
            name: "spark-0".into(),
            reachable: true,
            error: None,
            gpus: vec![],
            groups: vec![make_sample_group(
                "rep-a",
                "rep-a-restarted-launch-2",
                "Qwen3-Coder",
                0,
                0,
            )],
            agent: None,
        }],
    };
    app.store.ingest(&restarted);
    app.store.set_group_detail(
        "rep-a",
        "rep-a-restarted-launch-2",
        FlareDetail {
            url: url_a,
            model: ModelMetadata {
                id: "Qwen3-Coder".into(),
                ..ModelMetadata::default()
            },
            ..FlareDetail::default()
        },
    );

    let hits_before = hits.lock().unwrap().len();
    let mut get_msg = Vec::new();
    encode_len_field(1, cont_id.as_bytes(), &mut get_msg);
    let resp = h2c_unary_grpc(
        addr,
        "/flare.continuations.v1.ContinuationService/GetContinuation",
        &[],
        grpc_frame(0, &get_msg),
    )
    .await;
    assert_eq!(resp.status, StatusCode::OK);
    assert_eq!(resp.grpc_status(), Some("5"));
    assert_eq!(hits.lock().unwrap().len(), hits_before);
    assert!(
        app.openai.continuations.lookup(&cont_id).is_none(),
        "stale continuation entry must be evicted"
    );

    let _ = shutdown_tx.send(());
    let _ = server_handle.await;
    srv_a.abort();
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn open_session_and_append_streams_hold_guards_block_idle_unload_and_release_on_disconnect() {
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let hits = Arc::new(Mutex::new(Vec::new()));
    let (url_a, srv_a) = spawn_mock_helios_grpc(
        "stream-grp",
        hits.clone(),
        MockHeliosGrpcHooks {
            stream_entered: Some(entered.clone()),
            stream_release: Some(release.clone()),
        },
    )
    .await;

    let (app, dir) = make_test_app(
        "grpc-guards",
        OpenAiRouterConfig {
            enabled: true,
            require_auth: false,
            hotswap: OpenAiHotswapConfig {
                idle_unload_minutes: 1,
                min_dwell_seconds: 0,
                ..OpenAiHotswapConfig::default()
            },
            ..OpenAiRouterConfig::default()
        },
    );
    seed_serving_group(&app.store, "stream-grp", "Qwen3-Coder", &url_a, 0, 0);

    let (addr, shutdown_tx, server_handle) = spawn_chaldea_openai_server(app.clone()).await;

    // 1. Open Session stream and pause upstream until we verify active_streams + inflight guards.
    let tcp = TcpStream::connect(addr).await.unwrap();
    let (mut sender, conn) = hyper::client::conn::http2::Builder::new(TokioExecutor::new())
        .handshake(TokioIo::new(tcp))
        .await
        .unwrap();
    let driver = tokio::spawn(async move {
        let _ = conn.await;
    });
    let (req_tx, req_rx) = mpsc::channel::<Result<Frame<Bytes>, std::io::Error>>(4);
    req_tx
        .send(Ok(Frame::data(Bytes::from(grpc_frame(
            0,
            &encode_session_start_turn(""),
        )))))
        .await
        .unwrap();
    let req = hyper::Request::builder()
        .method(Method::POST)
        .uri(format!(
            "http://{addr}/flare.continuations.v1.ContinuationService/Session"
        ))
        .version(hyper::Version::HTTP_2)
        .header(header::CONTENT_TYPE, "application/grpc")
        .header(header::TE, "trailers")
        .body(ChannelBody { rx: req_rx })
        .unwrap();
    let resp_fut = tokio::spawn(async move { sender.send_request(req).await.unwrap() });

    tokio::time::timeout(Duration::from_secs(3), entered.notified())
        .await
        .expect("upstream Session received first frame");

    // Verify ActiveStreamGuard + InflightGuard are active while Session is open AND block
    // standalone `idle_unload_tick` even when group idle elapsed time exceeds the threshold.
    assert_eq!(app.openai.counters().0, 1);
    assert_eq!(app.openai.inflight_count("stream-grp"), 1);
    assert!(app.openai.in_flight_activity().0 >= 1);
    app.store.set_group_activity_age_for_test(
        "stream-grp",
        Duration::from_secs(600),
        Duration::from_secs(600),
    );
    assert_eq!(
        idle_unload_tick(&app).await,
        IdleUnloadTickOutcome::ActiveTraffic
    );

    // Release upstream and finish Session cleanly.
    release.notify_waiters();
    drop(req_tx);
    let resp = resp_fut.await.unwrap();
    let mut body = resp.into_body();
    while body.frame().await.is_some() {}
    let _ = driver.await;

    // Guards must drop back to 0 cleanly.
    let deadline = Instant::now() + Duration::from_secs(2);
    while (app.openai.counters().0 != 0 || app.openai.inflight_count("stream-grp") != 0)
        && Instant::now() < deadline
    {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(app.openai.counters().0, 0);
    assert_eq!(app.openai.inflight_count("stream-grp"), 0);
    assert_eq!(app.openai.in_flight_activity().0, 0);

    // 2. Now verify abrupt client disconnect during an open Append stream also releases guards!
    let created = h2c_unary_grpc(
        addr,
        "/flare.continuations.v1.ContinuationService/CreateContinuation",
        &[],
        grpc_frame(0, &[]),
    )
    .await;
    let cont_id = peek_continuation_id(&decode_grpc_frames(&created.data)[0].1).unwrap();

    let tcp = TcpStream::connect(addr).await.unwrap();
    let (mut sender, conn) = hyper::client::conn::http2::Builder::new(TokioExecutor::new())
        .handshake(TokioIo::new(tcp))
        .await
        .unwrap();
    let driver = tokio::spawn(async move {
        let _ = conn.await;
    });
    let (req_tx, req_rx) = mpsc::channel::<Result<Frame<Bytes>, std::io::Error>>(4);
    req_tx
        .send(Ok(Frame::data(Bytes::from(grpc_frame(
            0,
            &encode_append_header_req(&cont_id),
        )))))
        .await
        .unwrap();
    let req = hyper::Request::builder()
        .method(Method::POST)
        .uri(format!(
            "http://{addr}/flare.continuations.v1.ContinuationService/Append"
        ))
        .version(hyper::Version::HTTP_2)
        .header(header::CONTENT_TYPE, "application/grpc")
        .header(header::TE, "trailers")
        .body(ChannelBody { rx: req_rx })
        .unwrap();
    let append_fut = sender.send_request(req);
    let append_task = tokio::spawn(async move {
        let _ = append_fut.await;
    });

    tokio::time::timeout(Duration::from_secs(3), entered.notified())
        .await
        .expect("upstream Append received frame 1");
    assert_eq!(app.openai.counters().0, 1);
    assert_eq!(app.openai.inflight_count("stream-grp"), 1);

    // Abruptly disconnect client without closing Append cleanly.
    append_task.abort();
    driver.abort();
    drop(req_tx);
    drop(sender);
    release.notify_waiters();

    let deadline = Instant::now() + Duration::from_secs(2);
    while (app.openai.counters().0 != 0 || app.openai.inflight_count("stream-grp") != 0)
        && Instant::now() < deadline
    {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(app.openai.counters().0, 0);
    assert_eq!(app.openai.inflight_count("stream-grp"), 0);

    let _ = shutdown_tx.send(());
    let _ = server_handle.await;
    srv_a.abort();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn grpc_content_type_matching_rejects_grpc_web_and_prefix_lookalikes() {
    let check = |ct: &str| {
        let mut headers = HeaderMap::new();
        headers.insert(header::CONTENT_TYPE, HeaderValue::from_str(ct).unwrap());
        is_grpc_content_type(&headers)
    };
    assert!(check("application/grpc"));
    assert!(check("application/grpc+proto"));
    assert!(check("application/grpc+json"));
    assert!(check("application/grpc; charset=utf-8"));
    assert!(check("APPLICATION/GRPC+PROTO"));
    assert!(!check("application/grpc-web"));
    assert!(!check("application/grpc-web+proto"));
    assert!(!check("application/grpcfoo"));
    assert!(!check("application/json"));
}

#[tokio::test]
async fn stalled_grpc_client_body_and_first_frame_return_deadline_exceeded() {
    // 1. Stalled unary body returns gRPC status 4 (DEADLINE_EXCEEDED).
    let (tx_unary, rx_unary) = mpsc::channel::<Result<Frame<Bytes>, std::io::Error>>(2);
    // Keep `tx_unary` open without sending FIN or full payload.
    tx_unary
        .send(Ok(Frame::data(Bytes::from_static(&[0, 0, 0, 0, 10]))))
        .await
        .unwrap();
    let err = read_body_bounded_with_timeout(
        Body::new(ChannelBody { rx: rx_unary }),
        1024,
        Duration::from_millis(50),
    )
    .await
    .unwrap_err();
    assert_eq!(err.status(), StatusCode::OK);
    assert_eq!(
        err.headers()
            .get("grpc-status")
            .and_then(|v| v.to_str().ok()),
        Some("4")
    );
    drop(tx_unary);

    // 2. Stalled streaming frame 1 (header says 100 bytes, only 4 arrive) returns status 4.
    let (tx_stream, rx_stream) = mpsc::channel::<Result<Frame<Bytes>, std::io::Error>>(2);
    tx_stream
        .send(Ok(Frame::data(Bytes::from_static(&[
            0, 0, 0, 0, 100, 1, 2, 3, 4,
        ]))))
        .await
        .unwrap();
    let err = read_first_grpc_frame_with_timeout(
        Body::new(ChannelBody { rx: rx_stream }),
        1024,
        Duration::from_millis(50),
    )
    .await
    .err()
    .expect("stalled frame 1 must time out");
    assert_eq!(err.status(), StatusCode::OK);
    assert_eq!(
        err.headers()
            .get("grpc-status")
            .and_then(|v| v.to_str().ok()),
        Some("4")
    );
    drop(tx_stream);
}

#[tokio::test]
async fn delete_continuation_evicts_on_upstream_not_found_and_replaces_upstream_group_header() {
    let hits = Arc::new(Mutex::new(Vec::new()));
    let (url_a, srv_a) =
        spawn_mock_helios_grpc("rep-a", hits.clone(), MockHeliosGrpcHooks::default()).await;

    let (app, dir) = make_test_app(
        "grpc-nits",
        OpenAiRouterConfig {
            enabled: true,
            require_auth: false,
            ..OpenAiRouterConfig::default()
        },
    );
    seed_serving_group(&app.store, "rep-a", "Qwen3-Coder", &url_a, 0, 0);

    let (addr, shutdown_tx, server_handle) = spawn_chaldea_openai_server(app.clone()).await;

    // 1. Upstream `x-chaldea-group: spoofed-group` is replaced (not duplicated) with `rep-a`.
    let cap = h2c_unary_grpc(
        addr,
        "/flare.continuations.v1.ContinuationService/GetCapabilities",
        &[("x-test-upstream-group-hdr", "1")],
        grpc_frame(0, &[]),
    )
    .await;
    assert_eq!(cap.grpc_status(), Some("0"));
    let group_vals: Vec<&str> = cap
        .headers
        .get_all("x-chaldea-group")
        .iter()
        .filter_map(|v| v.to_str().ok())
        .collect();
    assert_eq!(group_vals, vec!["rep-a"]);

    // 2. DeleteContinuation evicts from ContinuationRegistry when upstream returns NOT_FOUND (5)
    //    in trailing HEADERS.
    let c1 = h2c_unary_grpc(
        addr,
        "/flare.continuations.v1.ContinuationService/CreateContinuation",
        &[],
        grpc_frame(0, &[]),
    )
    .await;
    let id1 = peek_continuation_id(&decode_grpc_frames(&c1.data)[0].1).unwrap();
    assert!(app.openai.continuations.lookup(&id1).is_some());

    let mut del1 = Vec::new();
    encode_len_field(1, id1.as_bytes(), &mut del1);
    let r1 = h2c_unary_grpc(
        addr,
        "/flare.continuations.v1.ContinuationService/DeleteContinuation",
        &[("x-test-force-not-found-trailers", "1")],
        grpc_frame(0, &del1),
    )
    .await;
    assert_eq!(r1.grpc_status(), Some("5"));
    assert!(
        app.openai.continuations.lookup(&id1).is_none(),
        "DeleteContinuation receiving upstream NOT_FOUND trailers must evict entry"
    );

    // 3. DeleteContinuation also evicts when upstream returns Trailers-Only NOT_FOUND (5).
    let c2 = h2c_unary_grpc(
        addr,
        "/flare.continuations.v1.ContinuationService/CreateContinuation",
        &[],
        grpc_frame(0, &[]),
    )
    .await;
    let id2 = peek_continuation_id(&decode_grpc_frames(&c2.data)[0].1).unwrap();
    assert!(app.openai.continuations.lookup(&id2).is_some());

    let mut del2 = Vec::new();
    encode_len_field(1, id2.as_bytes(), &mut del2);
    let r2 = h2c_unary_grpc(
        addr,
        "/flare.continuations.v1.ContinuationService/DeleteContinuation",
        &[("x-test-force-not-found-only", "1")],
        grpc_frame(0, &del2),
    )
    .await;
    assert_eq!(r2.grpc_status(), Some("5"));
    assert!(
        app.openai.continuations.lookup(&id2).is_none(),
        "DeleteContinuation receiving Trailers-Only NOT_FOUND must evict entry"
    );

    let _ = shutdown_tx.send(());
    let _ = server_handle.await;
    srv_a.abort();
    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(unix)]
#[tokio::test]
async fn create_continuation_wakes_sleeping_group_when_opt_in_enabled() {
    use std::os::unix::fs::PermissionsExt;

    let hits = Arc::new(Mutex::new(Vec::new()));
    let (url, srv) =
        spawn_mock_helios_grpc("sleepy-coder", hits.clone(), MockHeliosGrpcHooks::default()).await;

    let id = NEXT_TEST_DIR.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!("chaldea-grpc-wake-{}-{id}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let state_dir = dir.join("state");
    std::fs::create_dir_all(&state_dir).unwrap();

    let marker = dir.join("sleeping");
    let count_file = dir.join("wake-count");
    std::fs::write(&marker, "2\n").unwrap();
    std::fs::write(&count_file, "0").unwrap();
    let script_path = dir.join("fake-flare-grpc-wake");
    let script = format!(
        r#"#!/bin/sh
set -eu
case "$1 $2" in
  "orbit ls")
    if [ -f "{marker}" ]; then sleeping=true; level=2; else sleeping=false; level=null; fi
    printf '{{"cluster":"sparks","saved":[{{"name":"sleepy-coder","core":"/cores/coder","state":"running","model":"Qwen3-Coder","url":"{url}","nodes":["spark-0"]}}],"nodes":[{{"name":"spark-0","reachable":true,"error":null,"groups":[{{"id":"launch-w1","name":"sleepy-coder","rank":0,"running":true,"sleeping":%s,"sleep_level":%s,"exit":null,"uptime_seconds":60,"model":"Qwen3-Coder"}}]}} ]}}\n' "$sleeping" "$level"
    ;;
  "orbit wake")
    n=$(cat "{count_file}" 2>/dev/null || echo 0)
    echo $((n + 1)) > "{count_file}"
    rm -f "{marker}"
    echo "group launch-w1 awake" >&2
    ;;
  "orbit metrics")
    if [ -f "{marker}" ]; then sleeping=true; level=2; else sleeping=false; level=null; fi
    printf '{{"cluster":"sparks","at":1796785900000,"nodes":[{{"name":"spark-0","reachable":true,"error":null,"gpus":[],"groups":[{{"id":"launch-w1","name":"sleepy-coder","rank":0,"running":true,"sleeping":%s,"sleep_level":%s,"exit":null,"uptime_seconds":60,"metrics_at":1796785900000,"metrics":{{"active":0,"pending":0,"completed":10}},"model":"Qwen3-Coder"}}]}} ]}}\n' "$sleeping" "$level"
    ;;
  *)
    echo "unexpected args: $*" >&2
    exit 1
    ;;
esac
"#,
        marker = marker.display(),
        count_file = count_file.display(),
        url = url,
    );
    std::fs::write(&script_path, script).unwrap();
    let mut perms = std::fs::metadata(&script_path).unwrap().permissions();
    perms.set_mode(0o755);
    std::fs::set_permissions(&script_path, perms).unwrap();

    let mut keys = Keys::open(&dir).unwrap();
    let _ = keys.create("admin").unwrap();
    let cfg = Config {
        flare: script_path,
        openai: OpenAiRouterConfig {
            enabled: true,
            require_auth: false,
            hotswap: OpenAiHotswapConfig {
                wake_sleeping_groups: true,
                swap_timeout_seconds: 10,
                ..OpenAiHotswapConfig::default()
            },
            ..OpenAiRouterConfig::default()
        },
        ..Config::default()
    };
    let store = Arc::new(Store::new());
    let flare = Flare::cli(cfg.flare.clone(), None, Vec::new());
    let app = Arc::new(App::new(cfg, flare, store, keys, None, state_dir));

    let mut sg = make_sample_group("sleepy-coder", "launch-w1", "Qwen3-Coder", 0, 0);
    sg.sleeping = true;
    sg.sleep_level = Some(2);
    app.store.ingest(&Sample {
        cluster: "sparks".into(),
        at: 1_796_785_500_000,
        nodes: vec![SampleNode {
            name: "spark-0".into(),
            reachable: true,
            error: None,
            gpus: vec![],
            groups: vec![sg],
            agent: None,
        }],
    });
    app.store.set_group_detail(
        "sleepy-coder",
        "launch-w1",
        FlareDetail {
            url,
            sleeping: true,
            model: ModelMetadata {
                id: "Qwen3-Coder".into(),
                ..ModelMetadata::default()
            },
            ..FlareDetail::default()
        },
    );

    let (addr, shutdown_tx, server_handle) = spawn_chaldea_openai_server(app.clone()).await;

    let created = h2c_unary_grpc(
        addr,
        "/flare.continuations.v1.ContinuationService/CreateContinuation",
        &[("x-chaldea-model", "Qwen3-Coder")],
        grpc_frame(0, &[]),
    )
    .await;
    assert_eq!(created.grpc_status(), Some("0"));
    assert_eq!(
        std::fs::read_to_string(&count_file).unwrap().trim(),
        "1",
        "CreateContinuation must wake sleeping group when wake_sleeping_groups = true"
    );
    assert_eq!(app.openai.hotswap_counters().wakes_succeeded, 1);

    let _ = shutdown_tx.send(());
    let _ = server_handle.await;
    srv.abort();
    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(unix)]
#[tokio::test]
async fn get_capabilities_triggers_dormant_hotswap_on_x_chaldea_model() {
    use std::os::unix::fs::PermissionsExt;

    let hits = Arc::new(Mutex::new(Vec::new()));
    let (url, srv) = spawn_mock_helios_grpc(
        "dormant-coder",
        hits.clone(),
        MockHeliosGrpcHooks::default(),
    )
    .await;

    let id = NEXT_TEST_DIR.fetch_add(1, Ordering::Relaxed);
    let dir =
        std::env::temp_dir().join(format!("chaldea-grpc-hotswap-{}-{id}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let state_dir = dir.join("state");
    std::fs::create_dir_all(&state_dir).unwrap();

    let running_marker = dir.join("running");
    let script_path = dir.join("fake-flare-grpc-hotswap");
    let script = format!(
        r#"#!/bin/sh
set -eu
case "$1 $2" in
  "orbit ls")
    if [ -f "{marker}" ]; then
      printf '{{"cluster":"sparks","saved":[{{"name":"dormant-coder","core":"/cores/coder","state":"running","model":"Qwen3-Coder","url":"{url}","nodes":["spark-0"]}}],"nodes":[{{"name":"spark-0","reachable":true,"error":null,"groups":[{{"id":"launch-h1","name":"dormant-coder","rank":0,"running":true,"sleeping":false,"sleep_level":null,"exit":null,"uptime_seconds":5,"model":"Qwen3-Coder"}}]}} ]}}\n'
    else
      printf '{{"cluster":"sparks","saved":[{{"name":"dormant-coder","core":"/cores/coder","state":"stopped","model":"Qwen3-Coder","url":null,"nodes":["spark-0"]}}],"nodes":[{{"name":"spark-0","reachable":true,"error":null,"groups":[]}}]}}\n'
    fi
    ;;
  "orbit run")
    touch "{marker}"
    echo "group launch-h1 started; once loaded, rank zero on spark-0 serves {url}" >&2
    ;;
  "orbit metrics")
    if [ -f "{marker}" ]; then
      printf '{{"cluster":"sparks","at":1796785900000,"nodes":[{{"name":"spark-0","reachable":true,"error":null,"gpus":[],"groups":[{{"id":"launch-h1","name":"dormant-coder","rank":0,"running":true,"sleeping":false,"sleep_level":null,"exit":null,"uptime_seconds":5,"metrics_at":1796785900000,"metrics":{{"active":0,"pending":0,"completed":0}},"model":"Qwen3-Coder"}}]}} ]}}\n'
    else
      printf '{{"cluster":"sparks","at":1796785900000,"nodes":[{{"name":"spark-0","reachable":true,"error":null,"gpus":[],"groups":[]}}]}}\n'
    fi
    ;;
  *)
    echo "unexpected args: $*" >&2
    exit 1
    ;;
esac
"#,
        marker = running_marker.display(),
        url = url,
    );
    std::fs::write(&script_path, script).unwrap();
    let mut perms = std::fs::metadata(&script_path).unwrap().permissions();
    perms.set_mode(0o755);
    std::fs::set_permissions(&script_path, perms).unwrap();

    let mut model_map = BTreeMap::new();
    model_map.insert("qwen-coder".into(), "dormant-coder".into());
    let mut keys = Keys::open(&dir).unwrap();
    let _ = keys.create("admin").unwrap();
    let cfg = Config {
        flare: script_path,
        openai: OpenAiRouterConfig {
            enabled: true,
            require_auth: false,
            hotswap: OpenAiHotswapConfig {
                enabled: true,
                allowed_groups: vec!["dormant-coder".into()],
                model_map,
                swap_timeout_seconds: 15,
                ..OpenAiHotswapConfig::default()
            },
            ..OpenAiRouterConfig::default()
        },
        ..Config::default()
    };
    let store = Arc::new(Store::new());
    let flare = Flare::cli(cfg.flare.clone(), None, Vec::new());
    let app = Arc::new(App::new(cfg, flare, store, keys, None, state_dir));

    let (addr, shutdown_tx, server_handle) = spawn_chaldea_openai_server(app.clone()).await;

    // Feed metrics sample once `orbit run` starts `dormant-coder`, mirroring `metrics::supervise`.
    let app_ingest = app.clone();
    let marker_watch = running_marker.clone();
    let ingest_task = tokio::spawn(async move {
        let deadline = Instant::now() + Duration::from_secs(5);
        while !marker_watch.exists() && Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        app_ingest.store.ingest(&Sample {
            cluster: "sparks".into(),
            at: 1_796_785_900_000,
            nodes: vec![SampleNode {
                name: "spark-0".into(),
                reachable: true,
                error: None,
                gpus: vec![],
                groups: vec![make_sample_group(
                    "dormant-coder",
                    "launch-h1",
                    "Qwen3-Coder",
                    0,
                    0,
                )],
                agent: None,
            }],
        });
    });

    let cap = h2c_unary_grpc(
        addr,
        "/flare.continuations.v1.ContinuationService/GetCapabilities",
        &[("x-chaldea-model", "qwen-coder")],
        grpc_frame(0, &[]),
    )
    .await;
    let _ = ingest_task.await;
    assert_eq!(cap.grpc_status(), Some("0"));
    assert_eq!(
        cap.headers
            .get("x-chaldea-group")
            .and_then(|v| v.to_str().ok()),
        Some("dormant-coder")
    );
    assert_eq!(app.openai.hotswap_counters().succeeded, 1);

    let _ = shutdown_tx.send(());
    let _ = server_handle.await;
    srv.abort();
    let _ = std::fs::remove_dir_all(&dir);
}
