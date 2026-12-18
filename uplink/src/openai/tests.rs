use super::*;
use crate::config::Config;
use crate::flare::{Counters, Flare, Sample, SampleGroup, SampleNode};
use crate::keys::Keys;
use crate::metrics::Store;
use crate::prom::{FlareDetail, ModelMetadata};
use http_body_util::BodyExt;
use tower::ServiceExt;

fn make_test_app(name: &str, openai_cfg: OpenAiRouterConfig) -> (Arc<App>, std::path::PathBuf) {
    let dir = std::env::temp_dir().join(format!("chaldea-openai-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let mut keys = Keys::open(&dir).unwrap();
    let _admin_secret = keys.create("admin").unwrap();
    let state_dir = dir.join("state");
    std::fs::create_dir_all(&state_dir).unwrap();
    let cfg = Config {
        flare: std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fake-flare"),
        openai: openai_cfg,
        ..Config::default()
    };
    let store = Arc::new(Store::new());
    let flare = Flare::cli(cfg.flare.clone(), None, Vec::new());
    let app = Arc::new(App::new(cfg, flare, store, keys, None, state_dir));
    (app, dir)
}

fn make_sample_group(
    group: &str,
    launch: &str,
    model: &str,
    active: u64,
    pending: u64,
) -> SampleGroup {
    SampleGroup {
        id: launch.into(),
        name: group.into(),
        rank: 0,
        running: true,
        sleeping: false,
        sleep_level: None,
        exit: None,
        uptime_seconds: 60,
        metrics_at: Some(1_796_785_000_000),
        metrics: Some(Counters {
            active,
            pending,
            completed: 10,
            ..Counters::default()
        }),
        model: Some(model.into()),
    }
}

#[tokio::test]
async fn idle_unload_effective_override_applies_live_and_reports_source_fields() {
    let mut cfg = OpenAiRouterConfig::default();
    cfg.hotswap.idle_unload_minutes = 15;
    let (app, dir) = make_test_app("idle-unload-override", cfg);
    assert_eq!(app.idle_unload.effective(15), 15);
    assert_eq!(
        idle_unload_tick(&app).await,
        IdleUnloadTickOutcome::StaleMetrics
    );

    // A runtime override of 0 disables the configured watchdog immediately.
    app.idle_unload.set(0).unwrap();
    assert_eq!(
        idle_unload_tick(&app).await,
        IdleUnloadTickOutcome::Disabled
    );
    let snap = app.openai.snapshot(&app);
    assert_eq!(snap["hotswap"]["idle_unload_minutes"], 0);
    assert_eq!(snap["hotswap"]["idle_unload_minutes_config"], 15);
    assert_eq!(snap["hotswap"]["idle_unload_minutes_override"], 0);

    // ...and a positive override enables it even when the configured value is 0.
    app.idle_unload.set(5).unwrap();
    assert_eq!(app.idle_unload.effective(0), 5);
    assert_eq!(
        idle_unload_tick(&app).await,
        IdleUnloadTickOutcome::StaleMetrics
    );
    app.idle_unload.clear().unwrap();
    let snap = app.openai.snapshot(&app);
    assert_eq!(snap["hotswap"]["idle_unload_minutes"], 15);
    assert!(snap["hotswap"]["idle_unload_minutes_override"].is_null());
    let _ = std::fs::remove_dir_all(&dir);
}

fn seed_serving_group(
    store: &Store,
    group: &str,
    model: &str,
    url: &str,
    active: u64,
    pending: u64,
) {
    let launch = format!("{group}-20261208-0001");
    let sample = Sample {
        cluster: "sparks".into(),
        at: 1_796_785_000_000,
        nodes: vec![SampleNode {
            name: "spark-0".into(),
            reachable: true,
            error: None,
            gpus: vec![],
            groups: vec![make_sample_group(group, &launch, model, active, pending)],
        }],
    };
    store.ingest(&sample);
    store.set_group_detail(
        group,
        &launch,
        FlareDetail {
            url: url.into(),
            model: ModelMetadata {
                id: model.into(),
                max_model_len: Some(131_072),
                max_concurrency: Some(8),
                prefill_chunk_size: Some(4096),
                ..ModelMetadata::default()
            },
            ..FlareDetail::default()
        },
    );
}

#[tokio::test]
async fn streams_chunked_sse_enforces_dedicated_auth_and_handles_missing_models() {
    let upstream = Router::new().route(
        "/v1/chat/completions",
        post(|body: String| async move {
            let parsed: Value = serde_json::from_str(&body).unwrap();
            let model = parsed["model"].as_str().unwrap_or("unknown").to_owned();
            let chunks = stream::iter(vec![
                Ok::<_, std::io::Error>(Bytes::from(format!(
                    "data: {{\"model\":\"{model}\",\"delta\":\"hel\"}}\n\n"
                ))),
                Ok(Bytes::from("data: {\"delta\":\"lo\"}\n\n")),
                Ok(Bytes::from("data: [DONE]\n\n")),
            ]);
            Response::builder()
                .status(StatusCode::OK)
                .header(header::CONTENT_TYPE, "text/event-stream")
                .body(Body::from_stream(chunks))
                .unwrap()
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let srv = tokio::spawn(async move {
        let _ = axum::serve(listener, upstream).await;
    });

    let (app, dir) = make_test_app(
        "sse",
        OpenAiRouterConfig {
            enabled: true,
            require_auth: true,
            api_keys: vec!["sk-chaldea-infer".into()],
            ..OpenAiRouterConfig::default()
        },
    );
    seed_serving_group(
        &app.store,
        "dsv4f",
        "Deepseek-V4.1-Flash-1017",
        &format!("http://{addr}"),
        0,
        0,
    );
    let router = router(app.clone());

    // 1. /health is open.
    let resp = router
        .clone()
        .oneshot(
            Request::builder()
                .uri("/health")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    // 2. /v1/models rejects missing/wrong key with 401.
    let resp = router
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/models")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);

    // 3. /v1/models succeeds with dedicated inference key.
    let resp = router
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/models")
                .header(header::AUTHORIZATION, "Bearer sk-chaldea-infer")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    let list: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(list["data"][0]["id"], "Deepseek-V4.1-Flash-1017");
    assert_eq!(list["data"][0]["max_model_len"], 131_072);

    // 4. Unknown model returns OpenAI-formatted 404.
    let resp = router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/chat/completions")
                .header(header::AUTHORIZATION, "Bearer sk-chaldea-infer")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(r#"{"model":"nonexistent","messages":[]}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);
    let err_bytes = resp.into_body().collect().await.unwrap().to_bytes();
    let err_json: Value = serde_json::from_slice(&err_bytes).unwrap();
    assert_eq!(err_json["error"]["code"], "model_not_found");

    // 5. Streaming SSE chat completion passes through chunked upstream cleanly.
    let resp = router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/chat/completions")
                .header(header::AUTHORIZATION, "Bearer sk-chaldea-infer")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    r#"{"model":"Deepseek-V4.1-Flash-1017","stream":true,"messages":[]}"#,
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
    assert_eq!(
        resp.headers()
            .get("x-chaldea-group")
            .and_then(|v| v.to_str().ok()),
        Some("dsv4f")
    );
    let sse_bytes = resp.into_body().collect().await.unwrap().to_bytes();
    let sse_text = String::from_utf8_lossy(&sse_bytes);
    assert!(sse_text.contains("Deepseek-V4.1-Flash-1017"));
    assert!(sse_text.contains("data: [DONE]"));
    assert_eq!(app.openai.active_streams.load(Ordering::Relaxed), 0);

    srv.abort();
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn picks_least_loaded_replica_for_replicated_tp2_serving() {
    let make_upstream = |tag: &'static str| async move {
        let app = Router::new().route(
            "/v1/chat/completions",
            post(move || async move {
                (
                    StatusCode::OK,
                    [(header::CONTENT_TYPE, "application/json")],
                    format!(
                        r#"{{"replica":"{tag}","timings":{{"prefill_ms":1.25,"decode_ms":2.5}}}}"#
                    ),
                )
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        (addr, handle)
    };
    let (addr_a, srv_a) = make_upstream("pair-a").await;
    let (addr_b, srv_b) = make_upstream("pair-b").await;

    let (app, dir) = make_test_app(
        "tp2",
        OpenAiRouterConfig {
            enabled: true,
            require_auth: false,
            ..OpenAiRouterConfig::default()
        },
    );
    // Seed both replicas in a single multi-group sample: pair-a is busy (3 active), pair-b is idle (0).
    let sample = Sample {
        cluster: "sparks".into(),
        at: 1_796_785_000_000,
        nodes: vec![
            SampleNode {
                name: "spark-0".into(),
                reachable: true,
                error: None,
                gpus: vec![],
                groups: vec![make_sample_group("glm-a", "glm-a-1", "GLM-5.3-Flash", 3, 1)],
            },
            SampleNode {
                name: "spark-2".into(),
                reachable: true,
                error: None,
                gpus: vec![],
                groups: vec![make_sample_group("glm-b", "glm-b-1", "GLM-5.3-Flash", 0, 0)],
            },
        ],
    };
    app.store.ingest(&sample);
    app.store.set_group_detail(
        "glm-a",
        "glm-a-1",
        FlareDetail {
            url: format!("http://{addr_a}"),
            model: ModelMetadata {
                id: "GLM-5.3-Flash".into(),
                ..ModelMetadata::default()
            },
            ..FlareDetail::default()
        },
    );
    app.store.set_group_detail(
        "glm-b",
        "glm-b-1",
        FlareDetail {
            url: format!("http://{addr_b}"),
            model: ModelMetadata {
                id: "GLM-5.3-Flash".into(),
                ..ModelMetadata::default()
            },
            ..FlareDetail::default()
        },
    );

    let router = router(app.clone());
    let resp = router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/chat/completions")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(r#"{"model":"GLM-5.3-Flash","messages":[]}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(
        resp.headers()
            .get("x-chaldea-group")
            .and_then(|v| v.to_str().ok()),
        Some("glm-b")
    );
    let body = resp.into_body().collect().await.unwrap().to_bytes();
    let val: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(val["replica"], "pair-b");
    assert_eq!(val["timings"]["prefill_ms"], 1.25);
    assert_eq!(val["timings"]["decode_ms"], 2.5);

    // /v1/models deduplicates the two replicas into one entry with replicas = 2.
    let resp = router
        .oneshot(
            Request::builder()
                .uri("/v1/models")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let list: Value =
        serde_json::from_slice(&resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(list["data"].as_array().unwrap().len(), 1);
    assert_eq!(list["data"][0]["chaldea"]["replicas"], 2);

    srv_a.abort();
    srv_b.abort();
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn rewrites_group_alias_model_rejects_https_and_preserves_base_path() {
    // 1. parse_upstream_http_url rejects https://, missing scheme, and scheme typos,
    //    and preserves base paths.
    assert!(parse_upstream_http_url("https://192.0.2.10:8443/v1").is_err());
    assert!(parse_upstream_http_url("192.0.2.10:8080/v1").is_err());
    assert!(parse_upstream_http_url("htp://192.0.2.10:8080/v1").is_err());
    assert_eq!(
        parse_upstream_http_url("http://192.0.2.10:8080/openai/").unwrap(),
        ("192.0.2.10".into(), 8080, "/openai".into())
    );

    // 2. Routing by group alias ("dsv4f") rewrites `"model"` to served model ID.
    let seen_model = Arc::new(Mutex::new(None::<String>));
    let sm = seen_model.clone();
    let upstream = Router::new().route(
        "/v1/chat/completions",
        post(move |body: String| {
            let sm = sm.clone();
            async move {
                let parsed: Value = serde_json::from_str(&body).unwrap();
                let m = parsed["model"].as_str().unwrap_or("").to_owned();
                *sm.lock().unwrap() = Some(m.clone());
                (
                    StatusCode::OK,
                    [(header::CONTENT_TYPE, "application/json")],
                    format!(r#"{{"received_model":"{m}"}}"#),
                )
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let srv = tokio::spawn(async move {
        let _ = axum::serve(listener, upstream).await;
    });

    let (app, dir) = make_test_app(
        "alias",
        OpenAiRouterConfig {
            enabled: true,
            require_auth: false,
            ..OpenAiRouterConfig::default()
        },
    );
    seed_serving_group(
        &app.store,
        "dsv4f",
        "Deepseek-V4.1-Flash-1017",
        &format!("http://{addr}"),
        0,
        0,
    );
    let resp = router(app.clone())
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/chat/completions")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(r#"{"model":"dsv4f","messages":[]}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(
        seen_model.lock().unwrap().as_deref(),
        Some("Deepseek-V4.1-Flash-1017")
    );

    srv.abort();
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn detects_unexpected_eof_on_truncated_chunked_and_content_length_streams() {
    // 1. Truncated chunked response (no terminating `0\r\n\r\n`).
    let chunk_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let chunk_addr = chunk_listener.local_addr().unwrap();
    let chunk_srv = tokio::spawn(async move {
        let (mut sock, _) = chunk_listener.accept().await.unwrap();
        let mut req = [0u8; 1024];
        let _ = sock.read(&mut req).await;
        let _ = sock
            .write_all(
                b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nContent-Type: text/event-stream\r\n\r\n5\r\nhello\r\n",
            )
            .await;
        drop(sock);
    });

    let (app, dir) = make_test_app(
        "eof",
        OpenAiRouterConfig {
            enabled: true,
            require_auth: false,
            ..OpenAiRouterConfig::default()
        },
    );
    seed_serving_group(
        &app.store,
        "trunc-chunk",
        "TruncModel",
        &format!("http://{chunk_addr}"),
        0,
        0,
    );
    let resp = router(app.clone())
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/chat/completions")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(r#"{"model":"TruncModel","messages":[]}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert!(
        resp.into_body().collect().await.is_err(),
        "truncated chunked stream must error instead of silently completing"
    );
    assert!(app.openai.errors_total.load(Ordering::Relaxed) >= 1);
    chunk_srv.abort();

    // 2. Truncated Content-Length response (claims 50 bytes, sends 5 then closes).
    let cl_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let cl_addr = cl_listener.local_addr().unwrap();
    let cl_srv = tokio::spawn(async move {
        let (mut sock, _) = cl_listener.accept().await.unwrap();
        let mut req = [0u8; 1024];
        let _ = sock.read(&mut req).await;
        let _ = sock
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 50\r\n\r\nshort")
            .await;
        drop(sock);
    });
    let before_errs = app.openai.errors_total.load(Ordering::Relaxed);
    seed_serving_group(
        &app.store,
        "trunc-cl",
        "TruncCL",
        &format!("http://{cl_addr}"),
        0,
        0,
    );
    let resp = router(app.clone())
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/chat/completions")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(r#"{"model":"TruncCL","messages":[]}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert!(
        resp.into_body().collect().await.is_err(),
        "truncated Content-Length stream must error"
    );
    assert!(app.openai.errors_total.load(Ordering::Relaxed) > before_errs);

    cl_srv.abort();
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn fails_over_on_connect_refused_balances_local_inflight_retrieves_model_and_formats_413() {
    // Reserve a port and immediately drop the listener so TCP connect fails with ECONNREFUSED.
    let dead_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dead_addr = dead_listener.local_addr().unwrap();
    drop(dead_listener);

    let live_app = Router::new().route(
        "/v1/chat/completions",
        post(|| async {
            (
                StatusCode::OK,
                [(header::CONTENT_TYPE, "application/json")],
                r#"{"replica":"live-b"}"#,
            )
        }),
    );
    let live_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let live_addr = live_listener.local_addr().unwrap();
    let live_srv = tokio::spawn(async move {
        let _ = axum::serve(live_listener, live_app).await;
    });

    let (app, dir) = make_test_app(
        "failover",
        OpenAiRouterConfig {
            enabled: true,
            require_auth: false,
            max_body_bytes: 64 * 1024,
            ..OpenAiRouterConfig::default()
        },
    );
    // Replica A has lower metrics load (0) so it is tried first, but its port is dead;
    // Replica B has higher load (2) and is live — failover must succeed seamlessly.
    let sample = Sample {
        cluster: "sparks".into(),
        at: 1_796_785_000_000,
        nodes: vec![
            SampleNode {
                name: "spark-0".into(),
                reachable: true,
                error: None,
                gpus: vec![],
                groups: vec![make_sample_group("dead-a", "dead-a-1", "Qwen-TP1", 0, 0)],
            },
            SampleNode {
                name: "spark-1".into(),
                reachable: true,
                error: None,
                gpus: vec![],
                groups: vec![make_sample_group("live-b", "live-b-1", "Qwen-TP1", 2, 0)],
            },
        ],
    };
    app.store.ingest(&sample);
    app.store.set_group_detail(
        "dead-a",
        "dead-a-1",
        FlareDetail {
            url: format!("http://{dead_addr}"),
            model: ModelMetadata {
                id: "Qwen-TP1".into(),
                ..ModelMetadata::default()
            },
            ..FlareDetail::default()
        },
    );
    app.store.set_group_detail(
        "live-b",
        "live-b-1",
        FlareDetail {
            url: format!("http://{live_addr}"),
            model: ModelMetadata {
                id: "Qwen-TP1".into(),
                ..ModelMetadata::default()
            },
            ..FlareDetail::default()
        },
    );

    let r = router(app.clone());

    // 1. Failover succeeds cleanly onto live-b without incrementing errors_total.
    let resp = r
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/chat/completions")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(r#"{"model":"Qwen-TP1","messages":[]}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(
        resp.headers()
            .get("x-chaldea-group")
            .and_then(|v| v.to_str().ok()),
        Some("live-b")
    );
    assert_eq!(app.openai.errors_total.load(Ordering::Relaxed), 0);

    // 2. Local in-flight tracking raises dead-a's effective load above live-b when bursts hit.
    {
        let _g1 = app.openai.acquire_inflight("dead-a");
        let _g2 = app.openai.acquire_inflight("dead-a");
        let _g3 = app.openai.acquire_inflight("dead-a");
        let targets = collect_targets(&app);
        let ranked = rank_targets(&targets, "Qwen-TP1", None, &app.openai.rr_counter);
        assert_eq!(ranked[0].group, "live-b");
    }
    assert_eq!(app.openai.inflight_count("dead-a"), 0);

    // 3. GET /v1/models/{id} returns single model object or OpenAI 404.
    let resp = r
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/models/Qwen-TP1")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let obj: Value =
        serde_json::from_slice(&resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(obj["id"], "Qwen-TP1");
    assert_eq!(obj["chaldea"]["replicas"], 2);

    let resp = r
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/models/nope")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);

    // 4. Exceeding max_body_bytes returns OpenAI JSON 413 error.
    let oversized = vec![b'a'; 70 * 1024];
    let resp = r
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/chat/completions")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(oversized))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::PAYLOAD_TOO_LARGE);
    let err_json: Value =
        serde_json::from_slice(&resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(err_json["error"]["code"], "payload_too_large");

    live_srv.abort();
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn serves_diffusion_and_omni_model_info_images_json_sse_and_multipart_edits() {
    use crate::prom::DiffusionSteps;

    let seen_multipart = Arc::new(Mutex::new(Vec::<u8>::new()));
    let seen_gen_model = Arc::new(Mutex::new(None::<String>));
    let sm_mp = seen_multipart.clone();
    let sm_gen = seen_gen_model.clone();

    let upstream = Router::new()
        .route(
            "/v1/images/generations",
            post(move |body: String| {
                let sm_gen = sm_gen.clone();
                async move {
                    let parsed: Value = serde_json::from_str(&body).unwrap();
                    let model = parsed
                        .get("model")
                        .and_then(Value::as_str)
                        .unwrap_or("(omitted)")
                        .to_owned();
                    *sm_gen.lock().unwrap() = Some(model.clone());
                    if parsed.get("stream").and_then(Value::as_bool) == Some(true) {
                        let chunks = stream::iter(vec![
                            Ok::<_, std::io::Error>(Bytes::from(
                                "event: image_generation.partial_image\ndata: {\"step\":1}\n\n",
                            )),
                            Ok(Bytes::from(format!(
                                "event: image_generation.completed\ndata: {{\"model\":\"{model}\",\"b64_json\":\"AA==\"}}\n\n"
                            ))),
                        ]);
                        Response::builder()
                            .status(StatusCode::OK)
                            .header(header::CONTENT_TYPE, "text/event-stream")
                            .body(Body::from_stream(chunks))
                            .unwrap()
                    } else {
                        (
                            StatusCode::OK,
                            [(header::CONTENT_TYPE, "application/json")],
                            format!(r#"{{"model":"{model}","data":[{{"b64_json":"AA=="}}]}}"#),
                        )
                            .into_response()
                    }
                }
            }),
        )
        .route(
            "/v1/images/edits",
            post(move |body: Bytes| {
                let sm_mp = sm_mp.clone();
                async move {
                    *sm_mp.lock().unwrap() = body.to_vec();
                    (
                        StatusCode::OK,
                        [(header::CONTENT_TYPE, "application/json")],
                        r#"{"data":[{"b64_json":"AQ=="}]}"#,
                    )
                }
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let srv = tokio::spawn(async move {
        let _ = axum::serve(listener, upstream).await;
    });

    let (app, dir) = make_test_app(
        "diffusion-omni",
        OpenAiRouterConfig {
            enabled: true,
            require_auth: false,
            ..OpenAiRouterConfig::default()
        },
    );
    let sample = Sample {
        cluster: "sparks".into(),
        at: 1_796_785_000_000,
        nodes: vec![
            SampleNode {
                name: "spark-0".into(),
                reachable: true,
                error: None,
                gpus: vec![],
                groups: vec![make_sample_group(
                    "flux-img",
                    "flux-img-1",
                    "black-forest-labs/FLUX.2-klein",
                    0,
                    0,
                )],
            },
            SampleNode {
                name: "spark-1".into(),
                reachable: true,
                error: None,
                gpus: vec![],
                groups: vec![make_sample_group(
                    "omni-chat",
                    "omni-chat-1",
                    "Qwen-Omni-2.5",
                    0,
                    0,
                )],
            },
        ],
    };
    app.store.ingest(&sample);
    app.store.set_group_detail(
        "flux-img",
        "flux-img-1",
        FlareDetail {
            url: format!("http://{addr}"),
            model: ModelMetadata {
                id: "black-forest-labs/FLUX.2-klein".into(),
                max_model_len: Some(512),
                modality: Some("text+image->image".into()),
                input_modalities: vec!["text".into(), "image".into()],
                output_modalities: vec!["image".into()],
                resolutions: vec!["1024x1024".into(), "1280x720".into()],
                default_resolution: Some("1024x1024".into()),
                image_editing: true,
                steps: Some(DiffusionSteps {
                    default: 4,
                    min: 1,
                    max: 8,
                }),
                ..ModelMetadata::default()
            },
            ..FlareDetail::default()
        },
    );
    app.store.set_group_detail(
        "omni-chat",
        "omni-chat-1",
        FlareDetail {
            url: format!("http://{addr}"),
            model: ModelMetadata {
                id: "Qwen-Omni-2.5".into(),
                max_model_len: Some(65_536),
                modality: Some("text+image->text+image".into()),
                input_modalities: vec!["text".into(), "image".into()],
                output_modalities: vec!["text".into(), "image".into()],
                resolutions: vec!["1024x1024".into()],
                default_resolution: Some("1024x1024".into()),
                image_editing: true,
                ..ModelMetadata::default()
            },
            ..FlareDetail::default()
        },
    );

    let r = router(app.clone());

    // 1. /v1/models advertises architecture + flare diffusion metadata, and /v1/models/{*id} handles org/model.
    let resp = r
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/models/black-forest-labs/FLUX.2-klein")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let card: Value =
        serde_json::from_slice(&resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(card["architecture"]["modality"], "text+image->image");
    assert_eq!(card["flare"]["default_resolution"], "1024x1024");
    assert_eq!(card["flare"]["image_editing"], true);
    assert_eq!(card["flare"]["steps"]["default"], 4);

    // 2. /v1/model/info and /model/info expose LiteLLM mode + supported_endpoints + supported_sizes.
    let resp = r
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/model/info")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let info: Value =
        serde_json::from_slice(&resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
    let entries = info["data"].as_array().unwrap();
    let flux_info = entries
        .iter()
        .find(|e| e["model_name"] == "black-forest-labs/FLUX.2-klein")
        .unwrap();
    assert_eq!(flux_info["model_info"]["mode"], "image_generation");
    assert_eq!(flux_info["model_info"]["supports_vision"], true);
    assert_eq!(flux_info["model_info"]["default_size"], "1024x1024");
    // L5: pure-diffusion cores omit max_input_tokens instead of reporting diffusion prompt length.
    assert!(flux_info["model_info"].get("max_input_tokens").is_none());
    assert_eq!(
        flux_info["model_info"]["supported_endpoints"],
        json!(["/v1/images/generations", "/v1/images/edits"])
    );
    let omni_info = entries
        .iter()
        .find(|e| e["model_name"] == "Qwen-Omni-2.5")
        .unwrap();
    assert_eq!(omni_info["model_info"]["mode"], "chat");
    assert_eq!(omni_info["model_info"]["max_input_tokens"], 65_536);

    // L1: trailing slash on /v1/models/ works and malformed percent-encoding returns OpenAI JSON 400.
    let resp = r
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/models/")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let resp = r
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/models/%FF")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    let bad_path: Value =
        serde_json::from_slice(&resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(bad_path["error"]["code"], "invalid_path");
    assert!(
        omni_info["model_info"]["supported_endpoints"]
            .as_array()
            .unwrap()
            .contains(&json!("/v1/images/generations"))
    );

    // 3. POST /v1/images/generations streams SSE and rewrites group alias -> served model ID.
    let resp = r
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/images/generations")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    r#"{"model":"flux-img","prompt":"aurora borealis","stream":true}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let sse_text = String::from_utf8(
        resp.into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap();
    assert!(sse_text.contains("image_generation.partial_image"));
    assert!(sse_text.contains("black-forest-labs/FLUX.2-klein"));
    assert_eq!(
        seen_gen_model.lock().unwrap().as_deref(),
        Some("black-forest-labs/FLUX.2-klein")
    );

    // 4. Omitting "model" on /v1/images/generations returns 400 when 2 image models are active.
    let resp = r
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/images/generations")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(r#"{"prompt":"ambiguous"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);

    // 5. POST /v1/images/edits with multipart/form-data preserves raw non-UTF-8 PNG bytes
    //    bit-for-bit while rewriting the group alias in the "model" part.
    let fake_png: Vec<u8> = vec![
        0x89, 0x50, 0x4E, 0x47, 0x0D, 0x0A, 0x1A, 0x0A, 0xFF, 0xFE, 0x00, 0x80,
    ];
    let boundary = "----ChaldeaTestBoundary7MA4YWxkTrZu0gW";
    let mut mp_body = Vec::new();
    mp_body.extend_from_slice(format!("--{boundary}\r\n").as_bytes());
    mp_body.extend_from_slice(
        b"Content-Disposition: form-data; name=\"image\"; filename=\"in.png\"\r\nContent-Type: image/png\r\n\r\n",
    );
    mp_body.extend_from_slice(&fake_png);
    mp_body.extend_from_slice(format!("\r\n--{boundary}\r\n").as_bytes());
    mp_body.extend_from_slice(b"Content-Disposition: form-data; name=\"model\"\r\n\r\n");
    mp_body.extend_from_slice(b"flux-img");
    mp_body.extend_from_slice(format!("\r\n--{boundary}\r\n").as_bytes());
    mp_body.extend_from_slice(b"Content-Disposition: form-data; name=\"prompt\"\r\n\r\n");
    mp_body.extend_from_slice(b"make the sky gold");
    mp_body.extend_from_slice(format!("\r\n--{boundary}--\r\n").as_bytes());

    let resp = r
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/images/edits")
                .header(
                    header::CONTENT_TYPE,
                    format!("multipart/form-data; boundary=\"{boundary}\""),
                )
                .body(Body::from(mp_body))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let forwarded = seen_multipart.lock().unwrap().clone();
    assert!(
        forwarded
            .windows(fake_png.len())
            .any(|w| w == fake_png.as_slice()),
        "binary PNG payload must pass through bit-for-bit untouched"
    );
    assert!(
        forwarded
            .windows(b"black-forest-labs/FLUX.2-klein".len())
            .any(|w| w == b"black-forest-labs/FLUX.2-klein"),
        "multipart group alias must be rewritten to served model ID"
    );

    // 6. H1: when strictly one image-producing model is active, omitted model auto-routes AND
    //    injects the resolved served model ID into both JSON and multipart bodies.
    let mut stopped_omni = make_sample_group("omni-chat", "omni-chat-1", "Qwen-Omni-2.5", 0, 0);
    stopped_omni.running = false;
    let single_sample = Sample {
        cluster: "sparks".into(),
        at: 1_796_785_001_000,
        nodes: vec![
            SampleNode {
                name: "spark-0".into(),
                reachable: true,
                error: None,
                gpus: vec![],
                groups: vec![make_sample_group(
                    "flux-img",
                    "flux-img-1",
                    "black-forest-labs/FLUX.2-klein",
                    0,
                    0,
                )],
            },
            SampleNode {
                name: "spark-1".into(),
                reachable: true,
                error: None,
                gpus: vec![],
                groups: vec![stopped_omni],
            },
        ],
    };
    app.store.ingest(&single_sample);
    let resp = r
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/images/generations")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(r#"{"prompt":"single active image model"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(
        seen_gen_model.lock().unwrap().as_deref(),
        Some("black-forest-labs/FLUX.2-klein")
    );

    // Multipart omitted-model auto-route injects a valid model part while preserving image bytes.
    let mut mp_no_model = Vec::new();
    mp_no_model.extend_from_slice(format!("--{boundary}\r\n").as_bytes());
    mp_no_model.extend_from_slice(
        b"Content-Disposition: form-data; name=\"image\"; filename=\"in.png\"\r\n\r\n",
    );
    mp_no_model.extend_from_slice(&fake_png);
    mp_no_model.extend_from_slice(format!("\r\n--{boundary}--\r\n").as_bytes());
    let resp = r
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/images/edits")
                .header(
                    header::CONTENT_TYPE,
                    format!("multipart/form-data; boundary={boundary}"),
                )
                .body(Body::from(mp_no_model))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let forwarded_injected = seen_multipart.lock().unwrap().clone();
    let injected_scan = scan_multipart_model_fields(&forwarded_injected, boundary).unwrap();
    assert_eq!(
        injected_scan.model.as_deref(),
        Some("black-forest-labs/FLUX.2-klein")
    );
    assert!(
        forwarded_injected
            .windows(fake_png.len())
            .any(|w| w == fake_png.as_slice())
    );

    // 7. H2 + M4 + L2: adversarial multipart lookalikes, filename="", duplicates, and non-UTF-8.
    let b = "XYZ";
    let mut adversarial = Vec::new();
    adversarial.extend_from_slice(
        b"--XYZ\r\nContent-Disposition: form-data; name=\"image\"; filename=\"a.png\"\r\n\r\n",
    );
    adversarial.extend_from_slice(b"\x89PNG\r\n--XYZ is part of the pixels\r\n--XYZ--\x00\r\n--XYZ\tpixels\r\n--XYZ\r\n\x89not-a-header\x00");
    adversarial.extend_from_slice(b"\r\n--XYZ\r\nContent-Disposition: form-data; name=\"model\"; filename=\"\"\r\n\r\nflux-img");
    adversarial.extend_from_slice(b"\r\n--XYZ\r\nContent-Disposition: form-data; name=\"model\"\r\n\r\nflux-img\r\n--XYZ--\r\n");
    let scan = scan_multipart_model_fields(&adversarial, b).unwrap();
    assert_eq!(scan.model.as_deref(), Some("flux-img"));
    assert_eq!(
        scan.model_ranges.len(),
        2,
        "both identical model fields must be tracked for rewrite"
    );

    let resp = r
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/images/edits")
                .header(header::CONTENT_TYPE, "multipart/form-data; boundary=XYZ")
                .body(Body::from(adversarial))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let forwarded_adv = seen_multipart.lock().unwrap().clone();
    let rescan = scan_multipart_model_fields(&forwarded_adv, b).unwrap();
    assert_eq!(
        rescan.model.as_deref(),
        Some("black-forest-labs/FLUX.2-klein")
    );
    assert_eq!(rescan.model_ranges.len(), 2);

    // Conflicting duplicate model parts -> 400 invalid_multipart.
    let conflict = b"--XYZ\r\nContent-Disposition: form-data; name=\"model\"\r\n\r\nflux-img\r\n--XYZ\r\nContent-Disposition: form-data; name=\"model\"\r\n\r\nother-model\r\n--XYZ--\r\n";
    assert!(scan_multipart_model_fields(conflict, b).is_err());

    // Non-UTF-8 model field -> 400 invalid_multipart.
    let bad_utf8 =
        b"--XYZ\r\nContent-Disposition: form-data; name=\"model\"\r\n\r\n\xFF\xFE\r\n--XYZ--\r\n";
    let resp = r
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/images/edits")
                .header(header::CONTENT_TYPE, "multipart/form-data; boundary=XYZ")
                .body(Body::from(bad_utf8.as_slice()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    let bad_mp: Value =
        serde_json::from_slice(&resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(bad_mp["error"]["code"], "invalid_multipart");

    // 8. M3: canonical metadata selection prefers richer replica regardless of replica order.
    let bare = RouteTarget {
        model: "FLUX.2-klein".into(),
        group: "a-replica".into(),
        url: "http://127.0.0.1:7777".into(),
        max_model_len: None,
        model_meta: None,
        load: 0,
        source: "flare",
    };
    let rich = RouteTarget {
        model: "FLUX.2-klein".into(),
        group: "z-replica".into(),
        url: "http://127.0.0.1:7778".into(),
        max_model_len: Some(512),
        model_meta: Some(ModelMetadata {
            id: "FLUX.2-klein".into(),
            modality: Some("text->image".into()),
            output_modalities: vec!["image".into()],
            resolutions: vec!["1024x1024".into()],
            ..ModelMetadata::default()
        }),
        load: 0,
        source: "flare",
    };
    let info_ab = build_model_info_object("FLUX.2-klein", &[&bare, &rich], false);
    let info_ba = build_model_info_object("FLUX.2-klein", &[&rich, &bare], false);
    assert_eq!(info_ab["model_info"]["mode"], "image_generation");
    assert_eq!(info_ab, info_ba);

    srv.abort();
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn rejects_non_object_json_bodies_on_images_auto_route_without_panicking() {
    let (app, dir) = make_test_app(
        "non-object-json",
        OpenAiRouterConfig {
            enabled: true,
            require_auth: false,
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
            groups: vec![make_sample_group(
                "flux-img",
                "flux-img-1",
                "FLUX.2-klein",
                0,
                0,
            )],
        }],
    };
    app.store.ingest(&sample);
    app.store.set_group_detail(
        "flux-img",
        "flux-img-1",
        FlareDetail {
            url: "http://127.0.0.1:1".into(),
            model: ModelMetadata {
                id: "FLUX.2-klein".into(),
                modality: Some("text->image".into()),
                output_modalities: vec!["image".into()],
                ..ModelMetadata::default()
            },
            ..FlareDetail::default()
        },
    );

    let r = router(app.clone());
    for payload in ["[1,2,3]", "\"hi\"", "42", "null"] {
        let before = app.openai.errors_total.load(Ordering::Relaxed);
        let resp = r
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/v1/images/generations")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(payload))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST, "payload={payload}");
        let body: Value =
            serde_json::from_slice(&resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
        assert_eq!(body["error"]["code"], "invalid_json", "payload={payload}");
        assert_eq!(app.openai.errors_total.load(Ordering::Relaxed), before + 1);
    }

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn multipart_scanner_enforces_part_cap_and_rfc5987_empty_filename() {
    // RFC 5987 empty filename*=UTF-8'' is treated as absent, while non-empty is skipped as a file.
    let rfc_empty = b"--B\r\nContent-Disposition: form-data; name=\"model\"; filename*=UTF-8''\r\n\r\nflux-img\r\n--B--\r\n";
    let scan = scan_multipart_model_fields(rfc_empty, "B").unwrap();
    assert_eq!(scan.model.as_deref(), Some("flux-img"));

    let rfc_file = b"--B\r\nContent-Disposition: form-data; name=\"model\"; filename*=UTF-8''img.png\r\n\r\nflux-img\r\n--B--\r\n";
    let scan_file = scan_multipart_model_fields(rfc_file, "B").unwrap();
    assert!(scan_file.model.is_none());

    // Exceeding MAX_MULTIPART_PARTS fails fast with an explicit error instead of scanning unboundedly.
    let mut many_parts = Vec::new();
    for i in 0..=MAX_MULTIPART_PARTS {
        many_parts.extend_from_slice(
            format!("--B\r\nContent-Disposition: form-data; name=\"f{i}\"\r\n\r\nv\r\n").as_bytes(),
        );
    }
    many_parts.extend_from_slice(b"--B--\r\n");
    assert!(scan_multipart_model_fields(&many_parts, "B").is_err());
}

#[tokio::test]
async fn hotswap_advertises_dormant_models_and_keeps_aliases_stable_when_live() {
    let mut model_map = BTreeMap::new();
    // Deliberately include surrounding whitespace to verify canonical normalization (RC-4).
    model_map.insert(" z-image-turbo ".into(), " z-image-grp ".into());
    model_map.insert("unlisted-alias".into(), "not-allowed-grp".into());

    let (app, dir) = make_test_app(
        "hotswap-models",
        OpenAiRouterConfig {
            enabled: true,
            require_auth: false,
            hotswap: OpenAiHotswapConfig {
                enabled: true,
                allowed_groups: vec!["z-image-grp".into(), "llm-grp".into()],
                model_map,
                ..OpenAiHotswapConfig::default()
            },
            ..OpenAiRouterConfig::default()
        },
    );

    // Seed `z-image-grp` once so `known_group_models` remembers its diffusion metadata even
    // after it stops and becomes dormant.
    let running_z = Sample {
        cluster: "sparks".into(),
        at: 1_796_785_000_000,
        nodes: vec![SampleNode {
            name: "spark-0".into(),
            reachable: true,
            error: None,
            gpus: vec![],
            groups: vec![make_sample_group(
                "z-image-grp",
                "z-1",
                "Z-Image-Turbo",
                0,
                0,
            )],
        }],
    };
    app.store.ingest(&running_z);
    app.store.set_group_detail(
        "z-image-grp",
        "z-1",
        FlareDetail {
            url: "http://127.0.0.1:7778".into(),
            model: ModelMetadata {
                id: "Z-Image-Turbo".into(),
                modality: Some("text->image".into()),
                input_modalities: vec!["text".into()],
                output_modalities: vec!["image".into()],
                resolutions: vec!["1024x1024".into()],
                default_resolution: Some("1024x1024".into()),
                ..ModelMetadata::default()
            },
            ..FlareDetail::default()
        },
    );

    // Now only `llm-grp` is running (`z-image-grp` is dormant).
    let running_llm = Sample {
        cluster: "sparks".into(),
        at: 1_796_785_010_000,
        nodes: vec![SampleNode {
            name: "spark-0".into(),
            reachable: true,
            error: None,
            gpus: vec![],
            groups: vec![make_sample_group("llm-grp", "llm-1", "DeepSeek-V4.1", 0, 0)],
        }],
    };
    app.store.ingest(&running_llm);
    app.store.set_group_detail(
        "llm-grp",
        "llm-1",
        FlareDetail {
            url: "http://127.0.0.1:7777".into(),
            model: ModelMetadata {
                id: "DeepSeek-V4.1".into(),
                max_model_len: Some(131_072),
                ..ModelMetadata::default()
            },
            ..FlareDetail::default()
        },
    );

    let r = router(app.clone());
    let resp = r
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/v1/models")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body: Value =
        serde_json::from_slice(&resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
    let data = body["data"].as_array().unwrap();
    let ids: Vec<&str> = data.iter().filter_map(|m| m["id"].as_str()).collect();
    assert!(ids.contains(&"DeepSeek-V4.1"), "{ids:?}");
    assert!(ids.contains(&"z-image-turbo"), "{ids:?}");
    assert!(ids.contains(&"Z-Image-Turbo"), "{ids:?}");
    assert!(
        !ids.contains(&"unlisted-alias"),
        "non-allowlisted alias must stay hidden"
    );

    let dormant = data.iter().find(|m| m["id"] == "z-image-turbo").unwrap();
    assert_eq!(dormant["chaldea"]["status"], "dormant");
    assert_eq!(dormant["chaldea"]["hotswap"], true);
    assert_eq!(dormant["architecture"]["modality"], "text->image");

    // GET /v1/models/z-image-turbo resolves dormant models too.
    let one = r
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/v1/models/z-image-turbo")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(one.status(), StatusCode::OK);
    let one_body: Value =
        serde_json::from_slice(&one.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(one_body["chaldea"]["status"], "dormant");

    // GET /v1/model/info exposes dormant image capability metadata.
    let info = r
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/v1/model/info")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(info.status(), StatusCode::OK);
    let info_body: Value =
        serde_json::from_slice(&info.into_body().collect().await.unwrap().to_bytes()).unwrap();
    let info_z = info_body["data"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["model_name"] == "z-image-turbo")
        .unwrap();
    assert_eq!(info_z["model_info"]["mode"], "image_generation");
    assert_eq!(info_z["model_info"]["chaldea_status"], "dormant");

    // Now bring `z-image-grp` live again and confirm `z-image-turbo` alias stays active.
    app.store.ingest(&running_z);
    app.store.set_group_detail(
        "z-image-grp",
        "z-1",
        FlareDetail {
            url: "http://127.0.0.1:7778".into(),
            model: ModelMetadata {
                id: "Z-Image-Turbo".into(),
                modality: Some("text->image".into()),
                output_modalities: vec!["image".into()],
                ..ModelMetadata::default()
            },
            ..FlareDetail::default()
        },
    );
    let resp2 = r
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/v1/models")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let body2: Value =
        serde_json::from_slice(&resp2.into_body().collect().await.unwrap().to_bytes()).unwrap();
    let active_alias = body2["data"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["id"] == "z-image-turbo")
        .unwrap();
    assert_eq!(active_alias["chaldea"]["status"], "active");

    // GET /v1/models/{alias} preserves the requested alias id when live (RC-7).
    let live_one = r
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/v1/models/z-image-turbo")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(live_one.status(), StatusCode::OK);
    let live_one_body: Value =
        serde_json::from_slice(&live_one.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(live_one_body["id"], "z-image-turbo");
    assert_eq!(live_one_body["chaldea"]["status"], "active");

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn hotswap_coalesces_concurrent_callers_and_enforces_guards_and_idle_return() {
    use std::os::unix::fs::PermissionsExt;

    // Spawn a real mock upstream HTTP server representing the target diffusion Flare group.
    let upstream = Router::new().route(
        "/v1/images/generations",
        post(|body: Bytes| async move {
            let parsed: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
            let payload = json!({
                "created": 1,
                "model": parsed["model"],
                "data": [{ "b64_json": "AA==" }],
            })
            .to_string();
            (
                StatusCode::OK,
                [(header::CONTENT_TYPE, "application/json")],
                payload,
            )
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let upstream_task = tokio::spawn(async move {
        let _ = axum::serve(listener, upstream).await;
    });

    let dir =
        std::env::temp_dir().join(format!("chaldea-openai-hotswap-e2e-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();

    // Fake `flare` CLI returning saved groups (`z-image-grp`, `llm-grp`) and succeeding on
    // `orbit run` / `orbit stop`.
    let flare_script = dir.join("fake-flare.sh");
    let run_count_file = dir.join("run-count");
    let ls_json = serde_json::json!({
        "cluster": "sparks",
        "saved": [
            {
                "name": "llm-grp",
                "core": "spark-0:/cores/llm/model.safetensors",
                "state": "stopped",
                "model": "DeepSeek-V4.1",
                "url": "http://spark-0:7777",
                "nodes": ["spark-0"],
                "gpus": []
            },
            {
                "name": "z-image-grp",
                "core": "spark-0:/cores/z-image/model.safetensors",
                "state": "stopped",
                "model": "Z-Image-Turbo",
                "url": format!("http://{addr}"),
                "nodes": ["spark-0"],
                "gpus": []
            }
        ],
        "nodes": [
            {
                "name": "spark-0",
                "reachable": true,
                "groups": []
            }
        ]
    })
    .to_string();
    std::fs::write(
        &flare_script,
        format!(
            r#"#!/usr/bin/env bash
set -euo pipefail
if [[ "${{1:-}}" == "orbit" && "${{2:-}}" == "ls" ]]; then
  cat <<'JSON'
{ls_json}
JSON
  exit 0
fi
if [[ "${{1:-}}" == "orbit" && "${{2:-}}" == "stop" ]]; then
  exit 0
fi
if [[ "${{1:-}}" == "orbit" && "${{2:-}}" == "run" ]]; then
  echo x >> "{}"
  sleep 0.15
  echo "group z-run-1 started; once loaded, rank zero on spark-0 serves http://{addr}" >&2
  exit 0
fi
exit 0
"#,
            run_count_file.display()
        ),
    )
    .unwrap();
    let mut perms = std::fs::metadata(&flare_script).unwrap().permissions();
    perms.set_mode(0o755);
    std::fs::set_permissions(&flare_script, perms).unwrap();

    let mut model_map = BTreeMap::new();
    model_map.insert("z-image-turbo".into(), "z-image-grp".into());
    let mut config = Config {
        flare: flare_script,
        orbit_backend: crate::config::OrbitBackend::Cli,
        openai: OpenAiRouterConfig {
            enabled: true,
            require_auth: false,
            hotswap: OpenAiHotswapConfig {
                enabled: true,
                allowed_groups: vec!["z-image-grp".into(), "llm-grp".into()],
                model_map,
                min_dwell_seconds: 60,
                drain_timeout_seconds: 5,
                swap_timeout_seconds: 15,
                max_waiters: 4,
                idle_return_group: Some("llm-grp".into()),
                idle_return_seconds: 600,
                ..OpenAiHotswapConfig::default()
            },
            ..OpenAiRouterConfig::default()
        },
        ..Config::default()
    };
    config.ups.enabled = false;
    let flare = Flare::cli(config.flare.clone(), None, Vec::new());
    let keys = Keys::open(&dir).unwrap();
    let state_dir = dir.join("state");
    std::fs::create_dir_all(&state_dir).unwrap();
    let app = Arc::new(App::new(
        config,
        flare,
        Arc::new(Store::new()),
        keys,
        None,
        state_dir,
    ));

    // Feed the metrics stream so `z-run-1` transitions to serving — do NOT call
    // `set_group_detail` here so the upstream URL must be genuinely discovered from
    // `control::start_group`'s `started_url` parsing of `orbit run` output (RC-2/RC-9).
    let app_ingest = app.clone();
    let ingest_task = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(250)).await;
        app_ingest.store.ingest(&Sample {
            cluster: "sparks".into(),
            at: 1_796_785_060_000,
            nodes: vec![SampleNode {
                name: "spark-0".into(),
                reachable: true,
                error: None,
                gpus: vec![],
                groups: vec![make_sample_group(
                    "z-image-grp",
                    "z-run-1",
                    "Z-Image-Turbo",
                    0,
                    0,
                )],
            }],
        });
    });

    let r = router(app.clone());
    let mk_req = || {
        Request::builder()
            .method(Method::POST)
            .uri("/v1/images/generations")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                r#"{"model":"z-image-turbo","prompt":"chaldea sunrise"}"#,
            ))
            .unwrap()
    };

    // Fire two concurrent requests for the same dormant model: single-flight coalescing.
    let (resp1, resp2) = tokio::join!(r.clone().oneshot(mk_req()), r.clone().oneshot(mk_req()));
    let resp1 = resp1.unwrap();
    let resp2 = resp2.unwrap();
    assert_eq!(resp1.status(), StatusCode::OK);
    assert_eq!(resp2.status(), StatusCode::OK);
    let b1: Value =
        serde_json::from_slice(&resp1.into_body().collect().await.unwrap().to_bytes()).unwrap();
    let b2: Value =
        serde_json::from_slice(&resp2.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(b1["model"], "Z-Image-Turbo");
    assert_eq!(b2["model"], "Z-Image-Turbo");

    let run_lines = std::fs::read_to_string(&run_count_file).unwrap();
    assert_eq!(run_lines.lines().count(), 1, "only one switch must run");
    let hc = app.openai.hotswap_counters();
    assert_eq!(hc.succeeded, 1);
    assert_eq!(hc.coalesced, 1);

    // Verify `/api/gateway` `openai.hotswap` JSON snapshot reflects policy, last swap & counters.
    let snap = app.openai.snapshot(&app);
    assert_eq!(snap["hotswap"]["enabled"], true);
    assert_eq!(snap["hotswap"]["last_swap_group"], "z-image-grp");
    assert!(snap["hotswap"]["last_swap_at"].as_u64().is_some());
    assert_eq!(snap["hotswap"]["counters"]["succeeded"], 1);
    assert_eq!(snap["hotswap"]["counters"]["coalesced"], 1);

    // Anti-thrash dwell cooldown: immediately requesting `llm-grp` returns 503 + Retry-After.
    let cooldown_resp = r
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/chat/completions")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(r#"{"model":"llm-grp","messages":[]}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(cooldown_resp.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert!(cooldown_resp.headers().get(header::RETRY_AFTER).is_some());
    let cooldown_body: Value = serde_json::from_slice(
        &cooldown_resp
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes(),
    )
    .unwrap();
    assert_eq!(cooldown_body["error"]["code"], "hotswap_cooldown");

    // Idle-return watchdog respects min_dwell_seconds while z-image-grp is within dwell.
    let now_ms = now_millis();
    assert_eq!(
        idle_return_tick(&app, now_ms + 900_000).await,
        IdleReturnTickOutcome::NotIdleYet
    );

    // Expire dwell cooldown and verify FleetLease blocks both request hotswap & idle return.
    {
        let mut last = app.openai.last_swap.lock().unwrap();
        *last = None;
    }
    let lease_guard = app
        .fleet_lease
        .try_acquire("maintenance", "OS update")
        .unwrap();
    assert_eq!(
        idle_return_tick(&app, now_ms + 900_000).await,
        IdleReturnTickOutcome::Blocked
    );
    let lease_resp = r
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/chat/completions")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(r#"{"model":"llm-grp","messages":[]}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(lease_resp.status(), StatusCode::SERVICE_UNAVAILABLE);
    let lease_body: Value =
        serde_json::from_slice(&lease_resp.into_body().collect().await.unwrap().to_bytes())
            .unwrap();
    assert_eq!(lease_body["error"]["code"], "hotswap_busy");
    drop(lease_guard);

    // Conflicting in-flight swap & max_waiters queue-full guards.
    {
        let (_tx, rx) = watch::channel(None);
        let mut slot = app.openai.in_flight_swap.lock().unwrap();
        *slot = Some(InFlightSwap {
            target_group: "z-image-grp".into(),
            started_at_ms: now_ms,
            reason: "request",
            done_rx: rx,
            waiters: Arc::new(AtomicUsize::new(4)), // == max_waiters
        });
    }
    let conflict_resp = r
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/chat/completions")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(r#"{"model":"llm-grp","messages":[]}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(conflict_resp.status(), StatusCode::SERVICE_UNAVAILABLE);
    let conflict_body: Value = serde_json::from_slice(
        &conflict_resp
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes(),
    )
    .unwrap();
    assert_eq!(conflict_body["error"]["code"], "hotswap_conflict");

    // Clear `z-image-grp` from live targets so a request for it hits the full queue guard.
    app.store.ingest(&Sample {
        cluster: "sparks".into(),
        at: 1_796_785_090_000,
        nodes: vec![SampleNode {
            name: "spark-0".into(),
            reachable: true,
            error: None,
            gpus: vec![],
            groups: vec![],
        }],
    });
    let full_resp = r.clone().oneshot(mk_req()).await.unwrap();
    assert_eq!(full_resp.status(), StatusCode::SERVICE_UNAVAILABLE);
    let full_body: Value =
        serde_json::from_slice(&full_resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(full_body["error"]["code"], "hotswap_queue_full");
    *app.openai.in_flight_swap.lock().unwrap() = None;

    // Idle return triggers once idle >= idle_return_seconds and no guards block.
    assert_eq!(
        idle_return_tick(&app, now_ms + 900_000).await,
        IdleReturnTickOutcome::Triggered
    );
    assert_eq!(app.openai.hotswap_counters().idle_returns, 1);

    // Immediately ticking again at same timestamp sees SwapInFlight or NotIdleYet (backoff).
    let next_tick = idle_return_tick(&app, now_ms + 900_001).await;
    assert!(matches!(
        next_tick,
        IdleReturnTickOutcome::SwapInFlight | IdleReturnTickOutcome::NotIdleYet
    ));

    ingest_task.abort();
    upstream_task.abort();
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn hotswap_refuses_during_ups_outage_and_active_quiet_hours() {
    let dir = std::env::temp_dir().join(format!(
        "chaldea-openai-hotswap-guards-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();

    let now_min = crate::quiet_hours::local_clock_now().minutes_since_midnight();
    let start_min = (now_min + 1440 - 60) % 1440;
    let end_min = (now_min + 60) % 1440;
    let start_time = format!("{:02}:{:02}", start_min / 60, start_min % 60);
    let end_time = format!("{:02}:{:02}", end_min / 60, end_min % 60);

    let config = Config {
        openai: OpenAiRouterConfig {
            enabled: true,
            require_auth: false,
            hotswap: OpenAiHotswapConfig {
                enabled: true,
                allowed_groups: vec!["z-image-grp".into()],
                ..OpenAiHotswapConfig::default()
            },
            ..OpenAiRouterConfig::default()
        },
        ups: crate::ups::UpsConfig {
            enabled: true,
            ..crate::ups::UpsConfig::default()
        },
        quiet_hours: crate::quiet_hours::QuietHoursConfig {
            enabled: true,
            start_time,
            end_time,
            ..crate::quiet_hours::QuietHoursConfig::default()
        },
        ..Config::default()
    };

    let flare = Flare::cli(config.flare.clone(), None, Vec::new());
    let keys = Keys::open(&dir).unwrap();
    let state_dir = dir.join("state");
    std::fs::create_dir_all(&state_dir).unwrap();
    let app = Arc::new(App::new(
        config,
        flare,
        Arc::new(Store::new()),
        keys,
        None,
        state_dir,
    ));

    let r = router(app.clone());
    let mk_req = || {
        Request::builder()
            .method(Method::POST)
            .uri("/v1/chat/completions")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(r#"{"model":"z-image-grp","messages":[]}"#))
            .unwrap()
    };

    // 1. Active Quiet Hours blocks hotswap with 503 + Retry-After.
    let qh_resp = r.clone().oneshot(mk_req()).await.unwrap();
    assert_eq!(qh_resp.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert!(qh_resp.headers().get(header::RETRY_AFTER).is_some());
    let qh_body: Value =
        serde_json::from_slice(&qh_resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(qh_body["error"]["code"], "hotswap_quiet_hours");

    // 2. Snoozing Quiet Hours clears the Quiet Hours guard; UPS on-battery takes precedence.
    let _ = app.quiet_hours.set_snooze(true);
    let mut vars = BTreeMap::new();
    vars.insert("ups.status".into(), "OB DISCHRG".into());
    vars.insert("battery.charge".into(), "85".into());
    app.ups
        .set_reading_for_test(crate::ups::UpsReading::from_vars(&vars));
    let ups_resp = r.clone().oneshot(mk_req()).await.unwrap();
    assert_eq!(ups_resp.status(), StatusCode::SERVICE_UNAVAILABLE);
    let ups_body: Value =
        serde_json::from_slice(&ups_resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(ups_body["error"]["code"], "hotswap_ups_outage");

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn hotswap_enforces_fail_closed_watchdog_disabled_shape_ready_grace_dwell_and_toml_config() {
    use std::os::unix::fs::PermissionsExt;

    // 1. TOML config deserialization for `[openai.hotswap]`.
    let parsed: Config = toml::from_str(
        r#"
[openai]
enabled = true
require_auth = false

[openai.hotswap]
enabled = true
allowed_groups = ["llm-grp", "z-image-grp"]
min_dwell_seconds = 90
drain_timeout_seconds = 20
swap_timeout_seconds = 300
max_waiters = 8
idle_return_group = "llm-grp"
idle_return_seconds = 420

[openai.hotswap.model_map]
z-image = "z-image-grp"
"#,
    )
    .unwrap();
    assert!(parsed.openai.hotswap.enabled);
    assert_eq!(parsed.openai.hotswap.min_dwell_seconds, 90);
    assert_eq!(
        parsed.openai.hotswap.effective_swap_timeout(),
        Duration::from_secs(300)
    );
    assert_eq!(
        parsed.openai.hotswap.effective_idle_return_group(None),
        Some("llm-grp")
    );

    // 2. When `[openai.hotswap].enabled = false`, `/v1/models` and `/v1/model/info` omit
    //    hotswap status fields so disabled deployments keep their exact prior shape.
    let (disabled_app, disabled_dir) = make_test_app(
        "hotswap-disabled-shape",
        OpenAiRouterConfig {
            enabled: true,
            require_auth: false,
            hotswap: OpenAiHotswapConfig::default(),
            ..OpenAiRouterConfig::default()
        },
    );
    disabled_app.store.ingest(&Sample {
        cluster: "sparks".into(),
        at: 1_796_785_100_000,
        nodes: vec![SampleNode {
            name: "spark-0".into(),
            reachable: true,
            error: None,
            gpus: vec![],
            groups: vec![make_sample_group("llm-grp", "llm-1", "DeepSeek-V4.1", 0, 0)],
        }],
    });
    disabled_app
        .store
        .set_group_url_hint("llm-grp".into(), "http://127.0.0.1:7777".into());
    let dr = router(disabled_app.clone());
    let m_resp = dr
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/v1/models")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let m_body: Value =
        serde_json::from_slice(&m_resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert!(m_body["data"][0]["chaldea"].get("status").is_none());
    let i_resp = dr
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/v1/model/info")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let i_body: Value =
        serde_json::from_slice(&i_resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert!(
        i_body["data"][0]["model_info"]
            .get("chaldea_status")
            .is_none()
    );
    let _ = std::fs::remove_dir_all(&disabled_dir);

    // 3. Fail-closed watchdog allowlist (RC-1): empty `allowed_groups` OR `idle_return_group`
    //    outside `allowed_groups` must return `IdleReturnTickOutcome::Disabled`.
    let (empty_allow_app, empty_allow_dir) = make_test_app(
        "hotswap-watchdog-failclosed",
        OpenAiRouterConfig {
            enabled: true,
            require_auth: false,
            hotswap: OpenAiHotswapConfig {
                enabled: true,
                allowed_groups: vec![],
                idle_return_group: Some("llm-grp".into()),
                idle_return_seconds: 10,
                ..OpenAiHotswapConfig::default()
            },
            ..OpenAiRouterConfig::default()
        },
    );
    assert_eq!(
        idle_return_tick(&empty_allow_app, now_millis() + 60_000).await,
        IdleReturnTickOutcome::Disabled
    );
    // `/api/gateway` snapshot must agree with the fail-closed watchdog (RC-3R).
    let empty_snap = empty_allow_app.openai.snapshot(&empty_allow_app);
    assert!(empty_snap["hotswap"]["idle_return_group"].is_null());
    let _ = std::fs::remove_dir_all(&empty_allow_dir);

    let (unlisted_idle_app, unlisted_idle_dir) = make_test_app(
        "hotswap-watchdog-unlisted",
        OpenAiRouterConfig {
            enabled: true,
            require_auth: false,
            hotswap: OpenAiHotswapConfig {
                enabled: true,
                allowed_groups: vec!["z-image-grp".into()],
                idle_return_group: Some("llm-grp".into()),
                idle_return_seconds: 10,
                ..OpenAiHotswapConfig::default()
            },
            ..OpenAiRouterConfig::default()
        },
    );
    assert_eq!(
        idle_return_tick(&unlisted_idle_app, now_millis() + 60_000).await,
        IdleReturnTickOutcome::Disabled
    );
    let unlisted_snap = unlisted_idle_app.openai.snapshot(&unlisted_idle_app);
    assert!(unlisted_snap["hotswap"]["idle_return_group"].is_null());
    let _ = std::fs::remove_dir_all(&unlisted_idle_dir);

    // 4. Readiness grace expiry when `orbit run` omits a URL still records `last_swap` so
    //    `min_dwell_seconds` protects the freshly loaded group (RC-2 & RC-9).
    let dir = std::env::temp_dir().join(format!(
        "chaldea-openai-hotswap-grace-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let flare_script = dir.join("fake-flare-nourl.sh");
    let ls_json = serde_json::json!({
        "cluster": "sparks",
        "saved": [{
            "name": "z-image-grp",
            "core": "spark-0:/cores/z-image/model.safetensors",
            "state": "stopped",
            "model": "Z-Image-Turbo",
            "url": null,
            "nodes": ["spark-0"],
            "gpus": []
        }],
        "nodes": [{ "name": "spark-0", "reachable": true, "groups": [] }]
    })
    .to_string();
    std::fs::write(
        &flare_script,
        format!(
            r#"#!/usr/bin/env bash
set -euo pipefail
if [[ "${{1:-}}" == "orbit" && "${{2:-}}" == "ls" ]]; then
  cat <<'JSON'
{ls_json}
JSON
  exit 0
fi
if [[ "${{1:-}}" == "orbit" && "${{2:-}}" == "run" ]]; then
  echo "group z-nourl-1 started; once loaded, rank zero is ready" >&2
  exit 0
fi
exit 0
"#
        ),
    )
    .unwrap();
    let mut perms = std::fs::metadata(&flare_script).unwrap().permissions();
    perms.set_mode(0o755);
    std::fs::set_permissions(&flare_script, perms).unwrap();

    let mut cfg = Config {
        flare: flare_script,
        orbit_backend: crate::config::OrbitBackend::Cli,
        openai: OpenAiRouterConfig {
            enabled: true,
            require_auth: false,
            hotswap: OpenAiHotswapConfig {
                enabled: true,
                allowed_groups: vec!["z-image-grp".into()],
                min_dwell_seconds: 120,
                ..OpenAiHotswapConfig::default()
            },
            ..OpenAiRouterConfig::default()
        },
        ..Config::default()
    };
    cfg.ups.enabled = false;
    let flare = Flare::cli(cfg.flare.clone(), None, Vec::new());
    let keys = Keys::open(&dir).unwrap();
    let state_dir = dir.join("state");
    std::fs::create_dir_all(&state_dir).unwrap();
    let app = Arc::new(App::new(
        cfg,
        flare,
        Arc::new(Store::new()),
        keys,
        None,
        state_dir,
    ));
    let app_ing = app.clone();
    let ing = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(80)).await;
        app_ing.store.ingest(&Sample {
            cluster: "sparks".into(),
            at: 1_796_785_200_000,
            nodes: vec![SampleNode {
                name: "spark-0".into(),
                reachable: true,
                error: None,
                gpus: vec![],
                groups: vec![make_sample_group(
                    "z-image-grp",
                    "z-nourl-1",
                    "Z-Image-Turbo",
                    0,
                    0,
                )],
            }],
        });
    });
    let (done_tx, mut done_rx) = watch::channel(None);
    let guard = InFlightSwapGuard {
        slot: app.openai.in_flight_swap.clone(),
        done_tx,
        finished: false,
    };
    run_hotswap_task_with_grace(
        app.clone(),
        "z-image-grp".into(),
        Some("Z-Image-Turbo".into()),
        "request",
        "openai-hotswap",
        Duration::from_millis(150),
        None,
        guard,
    )
    .await;
    let outcome = done_rx.borrow_and_update().clone();
    assert!(matches!(outcome, Some(SwapOutcome::Failed(_))));
    {
        let last = app.openai.last_swap.lock().unwrap();
        assert_eq!(
            last.as_ref().map(|r| r.group.as_str()),
            Some("z-image-grp"),
            "last_swap must still be recorded when switch succeeded even if URL grace elapsed"
        );
    }
    ing.abort();

    // 5. Launch-scoped URL hints never leak across launches, and a new launch with a
    //    different model clears stale `last_model_meta` (RC-1R, N-20).
    app.store.set_launch_url_hint(
        "z-image-grp".into(),
        "z-stale-0".into(),
        "http://127.0.0.1:7777".into(),
    );
    assert_eq!(
        app.store.url_hint_for_launch("z-image-grp", "z-nourl-1"),
        None
    );
    assert!(
        app.store
            .active_model_endpoints()
            .iter()
            .find(|e| e.group == "z-image-grp")
            .and_then(|e| e.url.as_deref())
            .is_none(),
        "stale hint from a different launch must not populate active_model_endpoints"
    );
    app.store.set_group_detail(
        "z-image-grp",
        "z-nourl-1",
        FlareDetail {
            url: "http://127.0.0.1:8000".into(),
            model: ModelMetadata {
                id: "Z-Image-Turbo".into(),
                modality: Some("text->image".into()),
                ..ModelMetadata::default()
            },
            ..FlareDetail::default()
        },
    );
    // Reload same group with a brand-new model ID -> stale `last_model_meta` must clear.
    app.store.ingest(&Sample {
        cluster: "sparks".into(),
        at: 1_796_785_210_000,
        nodes: vec![SampleNode {
            name: "spark-0".into(),
            reachable: true,
            error: None,
            gpus: vec![],
            groups: vec![make_sample_group(
                "z-image-grp",
                "z-new-2",
                "Flux-2-Dev",
                0,
                0,
            )],
        }],
    });
    let allowed = app.config.openai.hotswap.normalized_allowed_groups();
    let known = app.store.known_group_models_for(&allowed);
    assert_eq!(
        known.get("z-image-grp").map(|(m, _)| m.as_str()),
        Some("Flux-2-Dev")
    );
    assert!(
        known
            .get("z-image-grp")
            .and_then(|(_, m)| m.as_ref())
            .is_none()
    );

    // 6. `Refusal::AlreadyRunning` waits on readiness and yields Busy (not Failed) when no
    //    URL arrives within grace, and Ready when a URL does appear (RC-2R).
    let ls_running = serde_json::json!({
        "cluster": "sparks",
        "saved": [{
            "name": "z-image-grp",
            "core": "spark-0:/cores/z-image/model.safetensors",
            "state": "running",
            "model": "Flux-2-Dev",
            "url": null,
            "nodes": ["spark-0"],
            "gpus": []
        }],
        "nodes": [{
            "name": "spark-0",
            "reachable": true,
            "groups": [{
                "id": "z-new-2",
                "name": "z-image-grp",
                "rank": 0,
                "core": "/cores/z-image/model.safetensors",
                "gpus": ["GPU-0"],
                "running": true,
                "exit": null,
                "uptime_seconds": 5,
                "model": "Flux-2-Dev"
            }]
        }]
    })
    .to_string();
    let running_flare = dir.join("fake-flare-running.sh");
    std::fs::write(
        &running_flare,
        format!("#!/usr/bin/env bash\nset -euo pipefail\ncat <<'JSON'\n{ls_running}\nJSON\n"),
    )
    .unwrap();
    let mut rperms = std::fs::metadata(&running_flare).unwrap().permissions();
    rperms.set_mode(0o755);
    std::fs::set_permissions(&running_flare, rperms).unwrap();

    let mut cfg_running = app.config.clone();
    cfg_running.flare = running_flare;
    let flare_running = Flare::cli(cfg_running.flare.clone(), None, Vec::new());
    let keys_r = Keys::open(&dir).unwrap();
    let app_running = Arc::new(App::new(
        cfg_running,
        flare_running,
        app.store.clone(),
        keys_r,
        None,
        dir.join("state-running"),
    ));
    let (tx_busy, mut rx_busy) = watch::channel(None);
    let guard_busy = InFlightSwapGuard {
        slot: app_running.openai.in_flight_swap.clone(),
        done_tx: tx_busy,
        finished: false,
    };
    run_hotswap_task_with_grace(
        app_running.clone(),
        "z-image-grp".into(),
        Some("Flux-2-Dev".into()),
        "request",
        "openai-hotswap",
        Duration::from_millis(120),
        None,
        guard_busy,
    )
    .await;
    assert!(
        matches!(
            rx_busy.borrow_and_update().clone(),
            Some(SwapOutcome::Busy { .. })
        ),
        "AlreadyRunning without a scraped URL must return Busy, not Failed"
    );
    assert_eq!(app_running.openai.hotswap_counters().failed, 0);
    assert_eq!(app_running.openai.hotswap_counters().rejected, 1);

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn include_saved_groups_discovers_persisted_models_and_honors_exclude_groups() {
    use std::os::unix::fs::PermissionsExt;

    let dir = std::env::temp_dir().join(format!(
        "chaldea-saved-groups-test-{}-{}",
        std::process::id(),
        now_millis()
    ));
    let state_dir = dir.join("state");
    std::fs::create_dir_all(&state_dir).unwrap();

    // Pre-populate persisted state/group-models.json simulating a prior Uplink run.
    let persisted = serde_json::json!({
        "schema_version": 1,
        "groups": {
            "qwen38": {
                "model_id": "Qwen/Qwen3-Coder-Next",
                "metadata": {
                    "id": "Qwen/Qwen3-Coder-Next",
                    "max_model_len": 262144,
                    "modality": "text->text"
                },
                "updated_at": 1_796_785_000_000u64
            },
            "bench-only": {
                "model_id": "Internal/Bench-Model",
                "metadata": null,
                "updated_at": 1_796_785_000_000u64
            }
        }
    });
    std::fs::write(
        state_dir.join("group-models.json"),
        serde_json::to_vec_pretty(&persisted).unwrap(),
    )
    .unwrap();

    let ls_json = serde_json::json!({
        "cluster": "sparks",
        "saved": [
            { "name": "qwen38", "core": "/cores/qwen38", "state": "stopped", "model": null, "url": null, "nodes": ["spark-0"] },
            { "name": "bench-only", "core": "/cores/bench", "state": "stopped", "model": null, "url": null, "nodes": ["spark-0"] },
            { "name": "ds41f", "core": "/cores/ds41f", "state": "stopped", "model": "deepseek-ai/DeepSeek-V3.2", "url": null, "nodes": ["spark-0"] }
        ],
        "nodes": []
    })
    .to_string();
    let fake_flare = dir.join("fake-flare-ls.sh");
    std::fs::write(
        &fake_flare,
        format!("#!/usr/bin/env bash\nset -euo pipefail\ncat <<'JSON'\n{ls_json}\nJSON\n"),
    )
    .unwrap();
    let mut perms = std::fs::metadata(&fake_flare).unwrap().permissions();
    perms.set_mode(0o755);
    std::fs::set_permissions(&fake_flare, perms).unwrap();

    let cfg = Config {
        flare: fake_flare,
        openai: OpenAiRouterConfig {
            enabled: true,
            require_auth: false,
            hotswap: OpenAiHotswapConfig {
                enabled: true,
                include_saved_groups: true,
                exclude_groups: vec!["bench-only".into()],
                ..OpenAiHotswapConfig::default()
            },
            ..OpenAiRouterConfig::default()
        },
        ..Config::default()
    };

    let flare = Flare::cli(cfg.flare.clone(), None, Vec::new());
    let store = Arc::new(Store::new());
    let keys = Keys::open(&dir).unwrap();
    let app = Arc::new(App::new(cfg, flare, store, keys, None, state_dir));

    // /v1/models warms saved_groups via app.ls(), includes qwen38 (with persisted metadata) &
    // ds41f (seeded from ls.saved.model), and excludes bench-only.
    let router = router(app.clone());
    let resp = router
        .clone()
        .oneshot(
            axum::http::Request::builder()
                .uri("/v1/models")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let bytes = axum::body::to_bytes(resp.into_body(), 1024 * 1024)
        .await
        .unwrap();
    let body: Value = serde_json::from_slice(&bytes).unwrap();
    let items = body["data"].as_array().unwrap();
    let ids: Vec<&str> = items.iter().filter_map(|m| m["id"].as_str()).collect();
    assert!(ids.contains(&"Qwen/Qwen3-Coder-Next"), "ids={ids:?}");
    assert!(ids.contains(&"deepseek-ai/DeepSeek-V3.2"), "ids={ids:?}");
    assert!(
        !ids.contains(&"Internal/Bench-Model"),
        "excluded group leaked: {ids:?}"
    );
    assert!(
        !ids.contains(&"bench-only"),
        "excluded group name leaked: {ids:?}"
    );

    let qwen_obj = items
        .iter()
        .find(|m| m["id"] == "Qwen/Qwen3-Coder-Next")
        .unwrap();
    assert_eq!(qwen_obj["max_model_len"], 262_144);
    assert_eq!(qwen_obj["chaldea"]["status"], "dormant");

    // Excluded group cannot be retrieved via GET /v1/models/{id} or hotswapped via POST.
    let get_excluded = router
        .clone()
        .oneshot(
            axum::http::Request::builder()
                .uri("/v1/models/Internal/Bench-Model")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(get_excluded.status(), StatusCode::NOT_FOUND);

    let req = axum::http::Request::builder()
        .method("POST")
        .uri("/v1/chat/completions")
        .header("content-type", "application/json")
        .body(Body::from(
            serde_json::json!({
                "model": "Internal/Bench-Model",
                "messages": [{"role": "user", "content": "hi"}]
            })
            .to_string(),
        ))
        .unwrap();
    let excluded_resp = router.oneshot(req).await.unwrap();
    assert_eq!(excluded_resp.status(), StatusCode::NOT_FOUND);

    // Excluded group is also refused as idle_return_group even with include_saved_groups = true.
    let mut ex_cfg = app.config.openai.hotswap.clone();
    ex_cfg.idle_return_group = Some("bench-only".into());
    assert_eq!(
        ex_cfg.effective_idle_return_group(app.store.saved_group_names().as_ref()),
        None
    );

    // Gateway snapshot exposes include_saved_groups and effective_allowed_groups.
    let snap = app.openai.snapshot(&app);
    assert_eq!(snap["hotswap"]["include_saved_groups"], true);
    let eff: Vec<&str> = snap["hotswap"]["effective_allowed_groups"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(Value::as_str)
        .collect();
    assert_eq!(eff, vec!["ds41f", "qwen38"]);

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn standalone_idle_unload_respects_dwell_excludes_and_unloads_only_idle_group() {
    use std::os::unix::fs::PermissionsExt;

    let dir = std::env::temp_dir().join(format!(
        "chaldea-idle-unload-test-{}-{}",
        std::process::id(),
        now_millis()
    ));
    let state_dir = dir.join("state");
    std::fs::create_dir_all(&state_dir).unwrap();
    let cmd_log = dir.join("flare.log");

    let ls_json = serde_json::json!({
        "cluster": "sparks",
        "saved": [
            { "name": "active-tp2", "core": "/cores/a", "state": "running", "model": "Model-A", "url": "http://127.0.0.1:8001", "nodes": ["spark-0"] },
            { "name": "idle-tp2", "core": "/cores/b", "state": "running", "model": "Model-B", "url": "http://127.0.0.1:8002", "nodes": ["spark-1"] },
            { "name": "pinned-grp", "core": "/cores/c", "state": "running", "model": "Model-C", "url": "http://127.0.0.1:8003", "nodes": ["spark-2"] }
        ],
        "nodes": [
            { "name": "spark-0", "reachable": true, "groups": [{ "id": "l-a", "name": "active-tp2", "rank": 0, "running": true, "uptime_seconds": 600, "model": "Model-A" }] },
            { "name": "spark-1", "reachable": true, "groups": [{ "id": "l-b", "name": "idle-tp2", "rank": 0, "running": true, "uptime_seconds": 600, "model": "Model-B" }] },
            { "name": "spark-2", "reachable": true, "groups": [{ "id": "l-c", "name": "pinned-grp", "rank": 0, "running": true, "uptime_seconds": 600, "model": "Model-C" }] }
        ]
    })
    .to_string();

    let fake_flare = dir.join("fake-flare-unload.sh");
    std::fs::write(
        &fake_flare,
        format!(
            "#!/usr/bin/env bash\nset -euo pipefail\necho \"$*\" >> '{}'\nif [[ \"$*\" == *\" ls\"* ]]; then\ncat <<'JSON'\n{ls_json}\nJSON\nfi\n",
            cmd_log.display()
        ),
    )
    .unwrap();
    let mut perms = std::fs::metadata(&fake_flare).unwrap().permissions();
    perms.set_mode(0o755);
    std::fs::set_permissions(&fake_flare, perms).unwrap();

    // Standalone: BOTH openai.enabled and hotswap.enabled are false, only idle_unload_minutes is set.
    let cfg = Config {
        flare: fake_flare,
        openai: OpenAiRouterConfig {
            enabled: false,
            hotswap: OpenAiHotswapConfig {
                enabled: false,
                idle_unload_minutes: 15,
                min_dwell_seconds: 60,
                exclude_groups: vec!["pinned-grp".into()],
                ..OpenAiHotswapConfig::default()
            },
            ..OpenAiRouterConfig::default()
        },
        ..Config::default()
    };

    let flare = Flare::cli(cfg.flare.clone(), None, Vec::new());
    let store = Arc::new(Store::new());
    let keys = Keys::open(&dir).unwrap();
    let app = Arc::new(App::new(cfg, flare, store, keys, None, state_dir));

    let now_ms = 2_000_000_000u64;
    app.store.ingest(&Sample {
        cluster: "sparks".into(),
        at: now_ms,
        nodes: vec![
            SampleNode {
                name: "spark-0".into(),
                reachable: true,
                error: None,
                gpus: vec![],
                groups: vec![make_sample_group("active-tp2", "l-a", "Model-A", 0, 0)],
            },
            SampleNode {
                name: "spark-1".into(),
                reachable: true,
                error: None,
                gpus: vec![],
                groups: vec![make_sample_group("idle-tp2", "l-b", "Model-B", 0, 0)],
            },
            SampleNode {
                name: "spark-2".into(),
                reachable: true,
                error: None,
                gpus: vec![],
                groups: vec![make_sample_group("pinned-grp", "l-c", "Model-C", 0, 0)],
            },
        ],
    });

    // While all groups are recently started (within min_dwell_seconds), returns NotIdleYet.
    app.store.set_group_activity_age_for_test(
        "active-tp2",
        Duration::from_secs(10),
        Duration::from_secs(10),
    );
    app.store.set_group_activity_age_for_test(
        "idle-tp2",
        Duration::from_secs(30),
        Duration::from_secs(20 * 60),
    );
    app.store.set_group_activity_age_for_test(
        "pinned-grp",
        Duration::from_secs(30 * 60),
        Duration::from_secs(30 * 60),
    );
    assert_eq!(
        idle_unload_tick(&app).await,
        IdleUnloadTickOutcome::NotIdleYet
    );

    // Once idle-tp2 is past dwell AND >= 15m idle, ONLY idle-tp2 is unloaded (pinned-grp excluded,
    // active-tp2 still fresh).
    app.store.set_group_activity_age_for_test(
        "idle-tp2",
        Duration::from_secs(25 * 60),
        Duration::from_secs(20 * 60),
    );
    assert_eq!(
        idle_unload_tick(&app).await,
        IdleUnloadTickOutcome::Triggered("idle-tp2".into())
    );
    assert_eq!(app.openai.hotswap_counters().idle_unloads, 1);

    // Wait briefly for the spawned control::stop task to invoke fake-flare.
    for _ in 0..40 {
        if app.control.running().is_none() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let log_text = std::fs::read_to_string(&cmd_log).unwrap_or_default();
    assert!(
        log_text.contains("stop idle-tp2"),
        "expected stop idle-tp2 in log: {log_text}"
    );
    assert!(
        !log_text.contains("stop active-tp2") && !log_text.contains("stop pinned-grp"),
        "unexpected stops in log: {log_text}"
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn max_loaded_groups_evicts_least_recently_used_disjoint_group_before_switch() {
    use std::os::unix::fs::PermissionsExt;

    let dir = std::env::temp_dir().join(format!(
        "chaldea-lru-evict-test-{}-{}",
        std::process::id(),
        now_millis()
    ));
    let state_dir = dir.join("state");
    std::fs::create_dir_all(&state_dir).unwrap();
    let cmd_log = dir.join("flare.log");
    let stopped_marker = dir.join("grp-old.stopped");

    let ls_before = serde_json::json!({
        "cluster": "sparks",
        "saved": [
            { "name": "grp-old", "core": "/cores/old", "state": "running", "model": "Model-Old", "url": "http://127.0.0.1:8001", "nodes": ["spark-0"] },
            { "name": "grp-fresh", "core": "/cores/fresh", "state": "running", "model": "Model-Fresh", "url": "http://127.0.0.1:8002", "nodes": ["spark-1"] },
            { "name": "grp-new", "core": "/cores/new", "state": "stopped", "model": "Model-New", "url": "http://127.0.0.1:8003", "nodes": ["spark-2"] }
        ],
        "nodes": [
            { "name": "spark-0", "reachable": true, "groups": [{ "id": "l-old", "name": "grp-old", "rank": 0, "running": true, "uptime_seconds": 500, "model": "Model-Old" }] },
            { "name": "spark-1", "reachable": true, "groups": [{ "id": "l-fresh", "name": "grp-fresh", "rank": 0, "running": true, "uptime_seconds": 500, "model": "Model-Fresh" }] },
            { "name": "spark-2", "reachable": true, "groups": [] }
        ]
    })
    .to_string();
    let ls_after_stop = serde_json::json!({
        "cluster": "sparks",
        "saved": [
            { "name": "grp-old", "core": "/cores/old", "state": "stopped", "model": "Model-Old", "url": "http://127.0.0.1:8001", "nodes": ["spark-0"] },
            { "name": "grp-fresh", "core": "/cores/fresh", "state": "running", "model": "Model-Fresh", "url": "http://127.0.0.1:8002", "nodes": ["spark-1"] },
            { "name": "grp-new", "core": "/cores/new", "state": "stopped", "model": "Model-New", "url": "http://127.0.0.1:8003", "nodes": ["spark-2"] }
        ],
        "nodes": [
            { "name": "spark-0", "reachable": true, "groups": [] },
            { "name": "spark-1", "reachable": true, "groups": [{ "id": "l-fresh", "name": "grp-fresh", "rank": 0, "running": true, "uptime_seconds": 500, "model": "Model-Fresh" }] },
            { "name": "spark-2", "reachable": true, "groups": [] }
        ]
    })
    .to_string();

    let fake_flare = dir.join("fake-flare-lru.sh");
    std::fs::write(
        &fake_flare,
        format!(
            "#!/usr/bin/env bash\nset -euo pipefail\necho \"$*\" >> '{}'\nif [[ \"$*\" == *\" stop grp-old\"* ]]; then\n  touch '{}'\n  exit 0\nfi\nif [[ \"$*\" == *\" ls\"* ]]; then\n  if [[ -f '{}' ]]; then\n    cat <<'JSON'\n{ls_after_stop}\nJSON\n  else\n    cat <<'JSON'\n{ls_before}\nJSON\n  fi\n  exit 0\nfi\nif [[ \"$*\" == *\" run \"* ]]; then\n  echo \"group l-new started; once loaded, rank zero on spark-2 serves http://127.0.0.1:8003\" >&2\n  exit 0\nfi\n",
            cmd_log.display(),
            stopped_marker.display(),
            stopped_marker.display(),
        ),
    )
    .unwrap();
    let mut perms = std::fs::metadata(&fake_flare).unwrap().permissions();
    perms.set_mode(0o755);
    std::fs::set_permissions(&fake_flare, perms).unwrap();

    let cfg = Config {
        flare: fake_flare,
        openai: OpenAiRouterConfig {
            enabled: true,
            hotswap: OpenAiHotswapConfig {
                enabled: true,
                include_saved_groups: true,
                max_loaded_groups: 2,
                min_dwell_seconds: 0,
                drain_timeout_seconds: 0,
                swap_timeout_seconds: 15,
                ..OpenAiHotswapConfig::default()
            },
            ..OpenAiRouterConfig::default()
        },
        ..Config::default()
    };

    let flare = Flare::cli(cfg.flare.clone(), None, Vec::new());
    let store = Arc::new(Store::new());
    let keys = Keys::open(&dir).unwrap();
    let app = Arc::new(App::new(cfg, flare, store, keys, None, state_dir));

    let now_ms = now_millis();
    app.store.ingest(&Sample {
        cluster: "sparks".into(),
        at: now_ms,
        nodes: vec![
            SampleNode {
                name: "spark-0".into(),
                reachable: true,
                error: None,
                gpus: vec![],
                groups: vec![make_sample_group("grp-old", "l-old", "Model-Old", 0, 0)],
            },
            SampleNode {
                name: "spark-1".into(),
                reachable: true,
                error: None,
                gpus: vec![],
                groups: vec![make_sample_group(
                    "grp-fresh",
                    "l-fresh",
                    "Model-Fresh",
                    0,
                    0,
                )],
            },
        ],
    });
    app.store.set_group_activity_age_for_test(
        "grp-old",
        Duration::from_secs(600),
        Duration::from_secs(300),
    );
    app.store.set_group_activity_age_for_test(
        "grp-fresh",
        Duration::from_secs(600),
        Duration::from_secs(5),
    );

    // Background watcher: when grp-old stops, ingest a sample reflecting grp-old stopped and grp-new serving.
    let store_bg = app.store.clone();
    let marker_bg = stopped_marker.clone();
    let bg = tokio::spawn(async move {
        for _ in 0..80 {
            if marker_bg.exists() {
                let t = now_millis();
                store_bg.ingest(&Sample {
                    cluster: "sparks".into(),
                    at: t,
                    nodes: vec![
                        SampleNode {
                            name: "spark-0".into(),
                            reachable: true,
                            error: None,
                            gpus: vec![],
                            groups: vec![],
                        },
                        SampleNode {
                            name: "spark-1".into(),
                            reachable: true,
                            error: None,
                            gpus: vec![],
                            groups: vec![make_sample_group(
                                "grp-fresh",
                                "l-fresh",
                                "Model-Fresh",
                                0,
                                0,
                            )],
                        },
                        SampleNode {
                            name: "spark-2".into(),
                            reachable: true,
                            error: None,
                            gpus: vec![],
                            groups: vec![make_sample_group("grp-new", "l-new", "Model-New", 0, 0)],
                        },
                    ],
                });
                store_bg.set_group_url_hint("grp-new".into(), "http://127.0.0.1:8003".into());
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    });

    let (tx, mut rx) = watch::channel(None);
    let guard = InFlightSwapGuard {
        slot: app.openai.in_flight_swap.clone(),
        done_tx: tx,
        finished: false,
    };
    run_hotswap_task_with_grace(
        app.clone(),
        "grp-new".into(),
        Some("Model-New".into()),
        "request",
        "openai-hotswap",
        Duration::from_secs(2),
        None,
        guard,
    )
    .await;
    let _ = bg.await;

    assert_eq!(rx.borrow_and_update().clone(), Some(SwapOutcome::Ready));
    assert_eq!(app.openai.hotswap_counters().lru_evictions, 1);
    let log_text = std::fs::read_to_string(&cmd_log).unwrap_or_default();
    assert!(
        log_text.contains("stop grp-old"),
        "expected LRU stop of grp-old in log: {log_text}"
    );
    assert!(
        !log_text.contains("stop grp-fresh"),
        "must not evict fresher grp-fresh: {log_text}"
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn idle_unload_exempts_idle_return_group_checks_liveness_and_fleet_guards() {
    let dir = std::env::temp_dir().join(format!(
        "chaldea-idle-unload-guards-{}-{}",
        std::process::id(),
        now_millis()
    ));
    let state_dir = dir.join("state");
    std::fs::create_dir_all(&state_dir).unwrap();

    let now_min = crate::quiet_hours::local_clock_now().minutes_since_midnight();
    let start_min = (now_min + 1440 - 60) % 1440;
    let end_min = (now_min + 60) % 1440;
    let start_time = format!("{:02}:{:02}", start_min / 60, start_min % 60);
    let end_time = format!("{:02}:{:02}", end_min / 60, end_min % 60);

    let cfg = Config {
        openai: OpenAiRouterConfig {
            enabled: true,
            require_auth: false,
            hotswap: OpenAiHotswapConfig {
                enabled: true,
                allowed_groups: vec!["baseline".into(), "aux".into()],
                idle_return_group: Some("baseline".into()),
                idle_return_seconds: 600,
                idle_unload_minutes: 15,
                min_dwell_seconds: 60,
                ..OpenAiHotswapConfig::default()
            },
            ..OpenAiRouterConfig::default()
        },
        ups: crate::ups::UpsConfig {
            enabled: true,
            ..crate::ups::UpsConfig::default()
        },
        quiet_hours: crate::quiet_hours::QuietHoursConfig {
            enabled: true,
            start_time,
            end_time,
            ..crate::quiet_hours::QuietHoursConfig::default()
        },
        ..Config::default()
    };
    let flare = Flare::cli(cfg.flare.clone(), None, Vec::new());
    let keys = Keys::open(&dir).unwrap();
    let app = Arc::new(App::new(
        cfg,
        flare,
        Arc::new(Store::new()),
        keys,
        None,
        state_dir,
    ));

    let sample = Sample {
        cluster: "sparks".into(),
        at: now_millis(),
        nodes: vec![SampleNode {
            name: "spark-0".into(),
            reachable: true,
            error: None,
            gpus: vec![],
            groups: vec![make_sample_group("baseline", "l-base", "Base-Model", 0, 0)],
        }],
    };
    // 1. Fallback sample does NOT mark the watch stream alive -> StaleMetrics.
    app.store.ingest_fallback(&sample);
    app.store.set_group_activity_age_for_test(
        "baseline",
        Duration::from_secs(3600),
        Duration::from_secs(3600),
    );
    assert_eq!(
        idle_unload_tick(&app).await,
        IdleUnloadTickOutcome::StaleMetrics
    );

    // 2. Live watch sample with active Quiet Hours -> Blocked.
    app.store.ingest(&sample);
    app.store.set_group_activity_age_for_test(
        "baseline",
        Duration::from_secs(3600),
        Duration::from_secs(3600),
    );
    assert_eq!(idle_unload_tick(&app).await, IdleUnloadTickOutcome::Blocked);

    // 3. Snooze Quiet Hours, simulate UPS on-battery -> Blocked.
    let _ = app.quiet_hours.set_snooze(true);
    let mut ob_vars = BTreeMap::new();
    ob_vars.insert("ups.status".into(), "OB DISCHRG".into());
    ob_vars.insert("battery.charge".into(), "80".into());
    app.ups
        .set_reading_for_test(crate::ups::UpsReading::from_vars(&ob_vars));
    assert_eq!(idle_unload_tick(&app).await, IdleUnloadTickOutcome::Blocked);

    // 4. Restore mains power, hold FleetLease -> Blocked.
    let mut ol_vars = BTreeMap::new();
    ol_vars.insert("ups.status".into(), "OL".into());
    ol_vars.insert("battery.charge".into(), "100".into());
    app.ups
        .set_reading_for_test(crate::ups::UpsReading::from_vars(&ol_vars));
    let _lease = app
        .fleet_lease
        .try_acquire("maintenance", "test-lease")
        .unwrap();
    assert_eq!(idle_unload_tick(&app).await, IdleUnloadTickOutcome::Blocked);
    drop(_lease);

    // 5. All guards clear with only idle_return_group running -> idle_return_group is exempt
    //    from idle_unload_minutes so it never thrash-loops against idle_return_tick.
    assert_eq!(
        idle_unload_tick(&app).await,
        IdleUnloadTickOutcome::NoRunningGroups
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn select_lru_victims_filters_dwell_prioritizes_idle_and_protects_unknown_groups() {
    use crate::flare::{Ls, LsNode, Run, Saved};
    use crate::metrics::RunningGroupActivity;

    let ls = Ls {
        cluster: "sparks".into(),
        saved: vec![
            Saved {
                name: "grp-a".into(),
                core: "/cores/a".into(),
                state: "running".into(),
                model: None,
                url: None,
                nodes: vec!["spark-0".into()],
            },
            Saved {
                name: "grp-b".into(),
                core: "/cores/b".into(),
                state: "running".into(),
                model: None,
                url: None,
                nodes: vec!["spark-1".into()],
            },
            Saved {
                name: "grp-c".into(),
                core: "/cores/c".into(),
                state: "stopped".into(),
                model: None,
                url: None,
                nodes: vec!["spark-2".into()],
            },
            Saved {
                name: "grp-all-nodes".into(),
                core: "/cores/all".into(),
                state: "stopped".into(),
                model: None,
                url: None,
                nodes: vec![],
            },
        ],
        nodes: vec![
            LsNode {
                name: "spark-0".into(),
                reachable: true,
                error: None,
                groups: vec![Run {
                    id: "l-a".into(),
                    name: "grp-a".into(),
                    rank: 0,
                    running: true,
                    sleeping: false,
                    sleep_level: None,
                    exit: None,
                    uptime_seconds: 10,
                    model: None,
                }],
            },
            LsNode {
                name: "spark-1".into(),
                reachable: true,
                error: None,
                groups: vec![Run {
                    id: "l-b".into(),
                    name: "grp-b".into(),
                    rank: 0,
                    running: true,
                    sleeping: false,
                    sleep_level: None,
                    exit: None,
                    uptime_seconds: 600,
                    model: None,
                }],
            },
        ],
    };

    let empty_ex = BTreeSet::new();
    // 1. grp-a is inside min_dwell (10s < 60s), grp-b is past dwell (600s) -> must skip grp-a and
    //    evict grp-b instead of failing with 503.
    let activity = vec![
        RunningGroupActivity {
            group: "grp-a".into(),
            serving: true,
            sleeping: false,
            active_requests: 0,
            pending_requests: 0,
            started_elapsed: Duration::from_secs(10),
            idle_elapsed: Duration::from_secs(10),
        },
        RunningGroupActivity {
            group: "grp-b".into(),
            serving: true,
            sleeping: false,
            active_requests: 0,
            pending_requests: 0,
            started_elapsed: Duration::from_secs(600),
            idle_elapsed: Duration::from_secs(5),
        },
    ];
    let picked = select_lru_victims(
        &ls,
        "grp-c",
        2,
        Duration::from_secs(60),
        &empty_ex,
        &activity,
        None,
        |_| 0,
    )
    .expect("must skip in-dwell grp-a and pick grp-b");
    assert_eq!(picked, vec!["grp-b"]);

    // 2. When grp-a is missing from Store (unknown externally launched group), treat as just-started
    //    so dwell protects it and grp-b is selected instead.
    let only_b = vec![activity[1].clone()];
    let picked_unknown = select_lru_victims(
        &ls,
        "grp-c",
        2,
        Duration::from_secs(60),
        &empty_ex,
        &only_b,
        None,
        |_| 0,
    )
    .expect("unknown grp-a protected by dwell");
    assert_eq!(picked_unknown, vec!["grp-b"]);

    // 3. Idle survivor is evicted ahead of busy survivor even if the busy survivor is older.
    let busy_vs_idle = vec![
        RunningGroupActivity {
            group: "grp-a".into(),
            serving: true,
            sleeping: false,
            active_requests: 1,
            pending_requests: 0,
            started_elapsed: Duration::from_secs(1000),
            idle_elapsed: Duration::from_secs(500),
        },
        RunningGroupActivity {
            group: "grp-b".into(),
            serving: true,
            sleeping: false,
            active_requests: 0,
            pending_requests: 0,
            started_elapsed: Duration::from_secs(1000),
            idle_elapsed: Duration::from_secs(10),
        },
    ];
    let picked_idle = select_lru_victims(
        &ls,
        "grp-c",
        2,
        Duration::from_secs(60),
        &empty_ex,
        &busy_vs_idle,
        None,
        |_| 0,
    )
    .expect("idle victim preferred over busy");
    assert_eq!(picked_idle, vec!["grp-b"]);

    // 4. All candidates excluded -> returns clean refusal.
    let all_ex = BTreeSet::from(["grp-a".to_owned(), "grp-b".to_owned()]);
    assert!(
        select_lru_victims(
            &ls,
            "grp-c",
            2,
            Duration::from_secs(60),
            &all_ex,
            &activity,
            None,
            |_| 0,
        )
        .is_err()
    );

    // 5. Target with empty `nodes` overlaps all running groups (matching `control::holders`), so
    //    zero extra LRU stops are needed.
    let empty_nodes_picked = select_lru_victims(
        &ls,
        "grp-all-nodes",
        1,
        Duration::from_secs(60),
        &empty_ex,
        &activity,
        None,
        |_| 0,
    )
    .expect("empty target nodes overlaps all holders");
    assert!(empty_nodes_picked.is_empty());
}

#[tokio::test]
async fn saved_groups_invalidate_refreshes_effective_allowed_groups_and_prunes_deleted() {
    use std::os::unix::fs::PermissionsExt;

    let dir = std::env::temp_dir().join(format!(
        "chaldea-saved-refresh-{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::create_dir_all(&dir);
    let ls_file = dir.join("ls.json");
    std::fs::write(
        &ls_file,
        serde_json::json!({
            "cluster": "sparks",
            "saved": [
                { "name": "grp-old", "core": "c1", "state": "stopped", "nodes": ["spark-0"], "gpus": [] }
            ],
            "nodes": [{ "name": "spark-0", "reachable": true, "groups": [] }]
        })
        .to_string(),
    )
    .unwrap();

    let flare_script = dir.join("fake-flare.sh");
    std::fs::write(
        &flare_script,
        format!(
            "#!/bin/sh\n\
             if [ \"$1\" = \"orbit\" ] && [ \"$2\" = \"ls\" ]; then cat '{}'; exit 0; fi\n\
             exit 0\n",
            ls_file.display()
        ),
    )
    .unwrap();
    let mut perms = std::fs::metadata(&flare_script).unwrap().permissions();
    perms.set_mode(0o755);
    std::fs::set_permissions(&flare_script, perms).unwrap();

    let cfg = Config {
        flare: flare_script,
        orbit_backend: crate::config::OrbitBackend::Cli,
        openai: OpenAiRouterConfig {
            enabled: true,
            hotswap: OpenAiHotswapConfig {
                enabled: true,
                include_saved_groups: true,
                ..OpenAiHotswapConfig::default()
            },
            ..OpenAiRouterConfig::default()
        },
        ..Config::default()
    };
    let flare = Flare::cli(cfg.flare.clone(), None, Vec::new());
    let keys = Keys::open(&dir).unwrap();
    let state_dir = dir.join("state");
    std::fs::create_dir_all(&state_dir).unwrap();
    let store = Arc::new(Store::new());
    store.attach_model_registry(&state_dir);
    // Seed a persisted model for `grp-old` so we also verify pruning when `grp-old` is deleted.
    store.ingest(&Sample {
        cluster: "sparks".into(),
        at: 1_796_785_200_000,
        nodes: vec![SampleNode {
            name: "spark-0".into(),
            reachable: true,
            error: None,
            gpus: vec![],
            groups: vec![make_sample_group("grp-old", "l-1", "Model-Old", 0, 0)],
        }],
    });
    // Mark `grp-old` stopped so pruning can remove it once gone from `ls.saved`.
    store.ingest(&Sample {
        cluster: "sparks".into(),
        at: 1_796_785_210_000,
        nodes: vec![SampleNode {
            name: "spark-0".into(),
            reachable: true,
            error: None,
            gpus: vec![],
            groups: vec![],
        }],
    });

    let app = Arc::new(App::new(cfg, flare, store, keys, None, state_dir));
    let first = resolve_policy_warm(&app)
        .await
        .expect("hotswap policy enabled");
    assert_eq!(first.allowed, BTreeSet::from(["grp-old".to_owned()]));
    assert_eq!(app.store.persisted_models_snapshot().len(), 1);

    // Mutate saved groups (delete `grp-old`, add `grp-new`) and invalidate cache.
    std::fs::write(
        &ls_file,
        serde_json::json!({
            "cluster": "sparks",
            "saved": [
                { "name": "grp-new", "core": "c2", "state": "stopped", "nodes": ["spark-0"], "gpus": [] }
            ],
            "nodes": [{ "name": "spark-0", "reachable": true, "groups": [] }]
        })
        .to_string(),
    )
    .unwrap();
    app.invalidate().await;

    let refreshed = resolve_policy_warm(&app)
        .await
        .expect("hotswap policy enabled");
    assert_eq!(refreshed.allowed, BTreeSet::from(["grp-new".to_owned()]));
    assert_eq!(
        app.store.persisted_models_snapshot().len(),
        0,
        "deleted stopped group must be pruned from persisted model registry"
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn router_inflight_blocks_stop_drains_cleanly_and_preserves_stale_store_liveness() {
    use std::os::unix::fs::PermissionsExt;

    let dir = std::env::temp_dir().join(format!(
        "chaldea-inflight-drain-{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::create_dir_all(&dir);
    let stopped_marker = dir.join("stopped");
    let flare_script = dir.join("fake-flare.sh");
    let ls_json = serde_json::json!({
        "cluster": "sparks",
        "saved": [{
            "name": "grp-live",
            "core": "c1",
            "state": "running",
            "nodes": ["spark-0"],
            "gpus": []
        }],
        "nodes": [{
            "name": "spark-0",
            "reachable": true,
            "groups": [{
                "id": "l-1",
                "name": "grp-live",
                "rank": 0,
                "running": true,
                "state": "Serving"
            }]
        }]
    })
    .to_string();
    let sample_json = serde_json::json!({
        "cluster": "sparks",
        "at": 1_796_785_200_000_u64,
        "nodes": [{
            "name": "spark-0",
            "reachable": true,
            "error": null,
            "gpus": [],
            "groups": [{
                "id": "l-1",
                "name": "grp-live",
                "rank": 0,
                "state": "Serving",
                "model": "Model-Live",
                "active": 0,
                "pending": 0,
                "completed": 0,
                "failed": 0
            }]
        }]
    })
    .to_string();
    std::fs::write(
        &flare_script,
        format!(
            "#!/bin/sh\n\
             if [ \"$1\" = \"orbit\" ] && [ \"$2\" = \"ls\" ]; then printf '%s\\n' '{ls_json}'; exit 0; fi\n\
             if [ \"$1\" = \"orbit\" ] && [ \"$2\" = \"metrics\" ]; then printf '%s\\n' '{sample_json}'; exit 0; fi\n\
             if [ \"$1\" = \"orbit\" ] && [ \"$2\" = \"stop\" ]; then touch '{}'; exit 0; fi\n\
             exit 0\n",
            stopped_marker.display()
        ),
    )
    .unwrap();
    let mut perms = std::fs::metadata(&flare_script).unwrap().permissions();
    perms.set_mode(0o755);
    std::fs::set_permissions(&flare_script, perms).unwrap();

    let cfg = Config {
        flare: flare_script,
        orbit_backend: crate::config::OrbitBackend::Cli,
        ..Config::default()
    };
    let flare = Flare::cli(cfg.flare.clone(), None, Vec::new());
    let keys = Keys::open(&dir).unwrap();
    let state_dir = dir.join("state");
    std::fs::create_dir_all(&state_dir).unwrap();
    let app = Arc::new(App::new(
        cfg,
        flare,
        Arc::new(Store::new()),
        keys,
        None,
        state_dir,
    ));
    // Leave `--watch` unstarted so `app.store.alive()` is false and `store.activity("grp-live")` is None.
    assert!(!app.store.alive());

    // 1. Holding a `:7979` inflight guard must trigger `Refusal::Active` on non-draining stop.
    let guard = app.openai.acquire_inflight("grp-live");
    let err = crate::control::stop(
        &app,
        "grp-live",
        "test",
        crate::control::StopDrain::default(),
    )
    .await
    .expect_err("active :7979 stream must refuse non-draining stop");
    assert!(
        matches!(
            err,
            crate::control::Refusal::Active {
                ref group,
                active: 1,
                pending: 0
            } if group == "grp-live"
        ),
        "expected Refusal::Active for grp-live, got {err:?}"
    );
    assert!(!stopped_marker.exists());

    // 2. Draining stop must wait for the `:7979` inflight guard rather than stopping in 0 ms,
    //    and its fallback `metrics_once()` poll must NOT spoof `app.store.alive()`.
    let mut op_rx = app.control.subscribe();
    let op = crate::control::stop(
        &app,
        "grp-live",
        "test",
        crate::control::StopDrain {
            force: false,
            drain: true,
            drain_timeout_seconds: Some(5),
        },
    )
    .await
    .expect("draining stop starts operation");
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert!(
        !stopped_marker.exists(),
        "stop must not execute while :7979 inflight guard is still held"
    );
    assert!(
        !app.store.alive(),
        "drain_group_step fallback poll must use ingest_fallback and not mark --watch alive"
    );

    drop(guard);
    let done = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Ok(crate::control::OperationEvent::State(ev)) = op_rx.recv().await
                && ev.id == op.id
                && ev.state != crate::control::OperationState::Running
            {
                break ev.state;
            }
        }
    })
    .await
    .expect("draining stop finishes after inflight guard drops");
    assert_eq!(done, crate::control::OperationState::Succeeded);
    assert!(stopped_marker.exists());
    assert!(
        !app.store.alive(),
        "Store::alive() must remain false after drain fallback polls"
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn late_hotswap_completion_records_lru_evictions_and_swap_dwell_retry_after() {
    use crate::flare::{Ls, LsNode, Run, Saved};
    use crate::metrics::RunningGroupActivity;

    let dir = std::env::temp_dir().join(format!(
        "chaldea-late-lru-{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::create_dir_all(&dir);
    let cfg = Config::default();
    let flare = Flare::cli(cfg.flare.clone(), None, Vec::new());
    let keys = Keys::open(&dir).unwrap();
    let state_dir = dir.join("state");
    std::fs::create_dir_all(&state_dir).unwrap();
    let app = Arc::new(App::new(
        cfg,
        flare,
        Arc::new(Store::new()),
        keys,
        None,
        state_dir,
    ));

    // 1. Late completion records both `lru_evictions_total` and `openai_lru_evict` audit entries.
    let mut audit_rx = app.audit.subscribe();
    let evicted = vec!["grp-victim-a".to_owned(), "grp-victim-b".to_owned()];
    super::hotswap::finalize_late_hotswap(
        &app,
        42,
        "grp-target",
        Some("Target-Model"),
        "request",
        &evicted,
        crate::control::OperationState::Succeeded,
        None,
        None,
    )
    .await;
    assert_eq!(
        app.openai.lru_evictions_total.load(Ordering::Relaxed),
        2,
        "late_succeeded must credit all evicted LRU victims"
    );
    assert_eq!(
        app.openai.hotswaps_late_succeeded.load(Ordering::Relaxed),
        1
    );
    let mut evict_events = Vec::new();
    while let Ok(entry) = audit_rx.try_recv() {
        if entry.get("event").and_then(|v| v.as_str()) == Some("openai_lru_evict")
            && let Some(victim) = entry.get("evicted_group").and_then(|v| v.as_str())
        {
            evict_events.push(victim.to_owned());
        }
    }
    assert_eq!(evict_events, vec!["grp-victim-a", "grp-victim-b"]);

    // 2. When `started_elapsed >= min_dwell` (e.g. a 70 s cold load with 60 s dwell) but
    //    `last_swap` still has 42 s remaining, `select_lru_victims` reports Retry-After = 42.
    let ls = Ls {
        cluster: "sparks".into(),
        saved: vec![
            Saved {
                name: "grp-a".into(),
                core: "c1".into(),
                state: "running".into(),
                model: None,
                url: None,
                nodes: vec!["spark-0".into()],
            },
            Saved {
                name: "grp-b".into(),
                core: "c2".into(),
                state: "stopped".into(),
                model: None,
                url: None,
                nodes: vec!["spark-1".into()],
            },
        ],
        nodes: vec![LsNode {
            name: "spark-0".into(),
            reachable: true,
            error: None,
            groups: vec![Run {
                id: "l-a".into(),
                name: "grp-a".into(),
                rank: 0,
                running: true,
                sleeping: false,
                sleep_level: None,
                exit: None,
                uptime_seconds: 75,
                model: None,
            }],
        }],
    };
    let activity = vec![RunningGroupActivity {
        group: "grp-a".into(),
        serving: true,
        sleeping: false,
        active_requests: 0,
        pending_requests: 0,
        started_elapsed: Duration::from_secs(75),
        idle_elapsed: Duration::from_secs(5),
    }];
    let empty_ex = BTreeSet::new();
    let (_, retry_after) = select_lru_victims(
        &ls,
        "grp-b",
        1,
        Duration::from_secs(60),
        &empty_ex,
        &activity,
        Some(("grp-a", 42)),
        |_| 0,
    )
    .expect_err("last_swap dwell must still protect grp-a");
    assert_eq!(
        retry_after, 42,
        "Retry-After must reflect remaining last_swap dwell rather than clamping to 1s"
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn videos_sticky_routing_range_streaming_multipart_and_idle_guard() {
    use crate::prom::VideoVariant;
    use tokio::net::TcpListener;

    async fn spawn_mock_video_rank0(
        tag: &'static str,
        created_at: u64,
        mp4_payload: &'static [u8],
    ) -> (std::net::SocketAddr, Arc<Mutex<Vec<String>>>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let hits: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let hits_bg = hits.clone();
        let job_id = format!("vid_{tag}_1");
        let job_state = Arc::new(Mutex::new((true, "in_progress".to_owned())));
        let job_state_bg = job_state.clone();

        tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let hits_c = hits_bg.clone();
                let job_id_c = job_id.clone();
                let state_c = job_state_bg.clone();
                tokio::spawn(async move {
                    let mut buf = Vec::new();
                    let mut tmp = [0u8; 4096];
                    let header_end = loop {
                        let Ok(n) = sock.read(&mut tmp).await else {
                            return;
                        };
                        if n == 0 {
                            return;
                        }
                        buf.extend_from_slice(&tmp[..n]);
                        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                            break pos;
                        }
                    };
                    let head = String::from_utf8_lossy(&buf[..header_end]).to_string();
                    let mut lines = head.lines();
                    let req_line = lines.next().unwrap_or("");
                    let mut parts = req_line.split_whitespace();
                    let method = parts.next().unwrap_or("");
                    let path = parts.next().unwrap_or("");
                    let mut content_len = 0usize;
                    let mut range_hdr: Option<String> = None;
                    for l in lines {
                        if let Some((k, v)) = l.split_once(':') {
                            if k.eq_ignore_ascii_case("content-length") {
                                content_len = v.trim().parse().unwrap_or(0);
                            } else if k.eq_ignore_ascii_case("range") {
                                range_hdr = Some(v.trim().to_owned());
                            }
                        }
                    }
                    let mut body = buf[header_end + 4..].to_vec();
                    while body.len() < content_len {
                        let Ok(n) = sock.read(&mut tmp).await else {
                            break;
                        };
                        if n == 0 {
                            break;
                        }
                        body.extend_from_slice(&tmp[..n]);
                    }
                    hits_c.lock().unwrap().push(format!("{method} {path}"));

                    if method == "POST" && path == "/v1/videos" {
                        let body_s = String::from_utf8_lossy(&body);
                        assert!(
                            body_s.contains("LTX-2-Video"),
                            "expected injected model LTX-2-Video in body: {body_s}"
                        );
                        let resp_json = json!({
                            "id": job_id_c,
                            "object": "video",
                            "model": "LTX-2-Video",
                            "status": "in_progress",
                            "progress": 10,
                            "size": "1280x720",
                            "seconds": "5",
                            "created_at": created_at,
                        })
                        .to_string();
                        let raw = format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                            resp_json.len(),
                            resp_json
                        );
                        let _ = sock.write_all(raw.as_bytes()).await;
                    } else if method == "GET"
                        && (path == "/v1/videos" || path.starts_with("/v1/videos?"))
                    {
                        let (exists, st) = state_c.lock().unwrap().clone();
                        let data = if exists {
                            vec![json!({
                                "id": job_id_c,
                                "object": "video",
                                "model": "LTX-2-Video",
                                "status": st,
                                "progress": if st == "completed" { 100 } else { 50 },
                                "size": "1280x720",
                                "seconds": "5",
                                "created_at": created_at,
                            })]
                        } else {
                            vec![]
                        };
                        let resp_json = json!({ "object": "list", "data": data }).to_string();
                        let raw = format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                            resp_json.len(),
                            resp_json
                        );
                        let _ = sock.write_all(raw.as_bytes()).await;
                    } else if method == "GET" && path == format!("/v1/videos/{job_id_c}") {
                        let existed = {
                            let mut guard = state_c.lock().unwrap();
                            if !guard.0 {
                                false
                            } else {
                                // Transition to completed on poll so tests verify terminal status tracking.
                                guard.1 = "completed".to_owned();
                                true
                            }
                        };
                        if !existed {
                            let resp_json = json!({"error":{"message":"not found"}}).to_string();
                            let raw = format!(
                                "HTTP/1.1 404 Not Found\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                                resp_json.len(),
                                resp_json
                            );
                            let _ = sock.write_all(raw.as_bytes()).await;
                            return;
                        }
                        let resp_json = json!({
                            "id": job_id_c,
                            "object": "video",
                            "model": "LTX-2-Video",
                            "status": "completed",
                            "progress": 100,
                            "size": "1280x720",
                            "seconds": "5",
                            "created_at": created_at,
                        })
                        .to_string();
                        let raw = format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                            resp_json.len(),
                            resp_json
                        );
                        let _ = sock.write_all(raw.as_bytes()).await;
                    } else if method == "GET" && path == format!("/v1/videos/{job_id_c}/content") {
                        let total = mp4_payload.len();
                        if let Some(ref rh) = range_hdr {
                            if rh == "bytes=0-9" {
                                let slice = &mp4_payload[..10];
                                let head = format!(
                                    "HTTP/1.1 206 Partial Content\r\nContent-Type: video/mp4\r\nAccept-Ranges: bytes\r\nContent-Range: bytes 0-9/{total}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                                    slice.len()
                                );
                                let _ = sock.write_all(head.as_bytes()).await;
                                let _ = sock.write_all(slice).await;
                            } else {
                                let head = format!(
                                    "HTTP/1.1 416 Range Not Satisfiable\r\nAccept-Ranges: bytes\r\nContent-Range: bytes */{total}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                                );
                                let _ = sock.write_all(head.as_bytes()).await;
                            }
                        } else {
                            let head = format!(
                                "HTTP/1.1 200 OK\r\nContent-Type: video/mp4\r\nAccept-Ranges: bytes\r\nContent-Length: {total}\r\nConnection: close\r\n\r\n"
                            );
                            let _ = sock.write_all(head.as_bytes()).await;
                            let _ = sock.write_all(mp4_payload).await;
                        }
                    } else if method == "DELETE" && path == format!("/v1/videos/{job_id_c}") {
                        let existed = {
                            let mut guard = state_c.lock().unwrap();
                            if !guard.0 {
                                false
                            } else {
                                guard.0 = false;
                                true
                            }
                        };
                        if !existed {
                            let resp_json = json!({"error":{"message":"not found"}}).to_string();
                            let raw = format!(
                                "HTTP/1.1 404 Not Found\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                                resp_json.len(),
                                resp_json
                            );
                            let _ = sock.write_all(raw.as_bytes()).await;
                            return;
                        }
                        let resp_json = json!({
                            "id": job_id_c,
                            "object": "video.deleted",
                            "deleted": true,
                        })
                        .to_string();
                        let raw = format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                            resp_json.len(),
                            resp_json
                        );
                        let _ = sock.write_all(raw.as_bytes()).await;
                    } else {
                        let resp_json = json!({"error":{"message":"not found"}}).to_string();
                        let raw = format!(
                            "HTTP/1.1 404 Not Found\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                            resp_json.len(),
                            resp_json
                        );
                        let _ = sock.write_all(raw.as_bytes()).await;
                    }
                });
            }
        });
        (addr, hits)
    }

    let mp4_a: &'static [u8] = b"\x00\x00\x00\x18ftypmp42VIDEO_A!";
    let mp4_b: &'static [u8] = b"\x00\x00\x00\x18ftypmp42VIDEO_B!";
    let (addr_a, hits_a) = spawn_mock_video_rank0("a", 1_797_000_100, mp4_a).await;
    let (addr_b, hits_b) = spawn_mock_video_rank0("b", 1_797_000_200, mp4_b).await;

    let (app, dir) = make_test_app(
        "videos",
        OpenAiRouterConfig {
            enabled: true,
            require_auth: false,
            ..OpenAiRouterConfig::default()
        },
    );
    app.store.ingest(&Sample {
        cluster: "sparks".into(),
        at: 1_797_000_000_000,
        nodes: vec![
            SampleNode {
                name: "spark-0".into(),
                reachable: true,
                error: None,
                gpus: vec![],
                groups: vec![make_sample_group("vid-a", "la", "LTX-2-Video", 0, 0)],
            },
            SampleNode {
                name: "spark-2".into(),
                reachable: true,
                error: None,
                gpus: vec![],
                groups: vec![make_sample_group("vid-b", "lb", "LTX-2-Video", 0, 0)],
            },
        ],
    });
    let video_meta = ModelMetadata {
        id: "LTX-2-Video".into(),
        max_model_len: Some(512),
        modality: Some("text+image->video+audio".into()),
        input_modalities: vec!["text".into(), "image".into()],
        output_modalities: vec!["video".into(), "audio".into()],
        video_variants: vec![
            VideoVariant {
                size: "1280x720".into(),
                width: 1280,
                height: 720,
                frames: 120,
                fps: 24,
                seconds: "5".into(),
                has_audio: true,
                default: true,
            },
            VideoVariant {
                size: "640x360".into(),
                width: 640,
                height: 360,
                frames: 48,
                fps: 24,
                seconds: "2".into(),
                has_audio: false,
                default: false,
            },
        ],
        default_video_size: Some("1280x720".into()),
        default_video_seconds: Some("5".into()),
        video_i2v: true,
        ..ModelMetadata::default()
    };
    app.store.set_group_detail(
        "vid-a",
        "la",
        FlareDetail {
            url: format!("http://{addr_a}"),
            model: video_meta.clone(),
            ..FlareDetail::default()
        },
    );
    app.store.set_group_detail(
        "vid-b",
        "lb",
        FlareDetail {
            url: format!("http://{addr_b}"),
            model: video_meta,
            ..FlareDetail::default()
        },
    );

    let r = router(app.clone());

    // 1. Discovery parity on `/v1/models` and `/v1/model/info`.
    let models_resp = r
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/models")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(models_resp.status(), StatusCode::OK);
    let models_json: Value = serde_json::from_slice(
        &axum::body::to_bytes(models_resp.into_body(), 1024 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    let card = &models_json["data"][0];
    assert_eq!(card["flare"]["default_video_size"], "1280x720");
    assert_eq!(card["flare"]["default_video_seconds"], "5");
    assert_eq!(card["flare"]["video_i2v"], true);
    assert_eq!(card["flare"]["video_variants"].as_array().unwrap().len(), 2);

    let info_resp = r
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/model/info")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(info_resp.status(), StatusCode::OK);
    let info_json: Value = serde_json::from_slice(
        &axum::body::to_bytes(info_resp.into_body(), 1024 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    let mi = &info_json["data"][0]["model_info"];
    assert_eq!(mi["mode"], "video_generation");
    assert_eq!(mi["supported_endpoints"], json!(["/v1/videos"]));
    assert_eq!(mi["supported_video_sizes"], json!(["1280x720", "640x360"]));
    assert_eq!(mi["default_video_size"], "1280x720");

    // 2. Model-less JSON `POST /v1/videos` hits first replica and marks it active/sticky.
    let create1 = r
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/videos")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(r#"{"prompt":"ocean waves at sunset"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(create1.status(), StatusCode::OK);
    let owner1 = create1
        .headers()
        .get("x-chaldea-group")
        .unwrap()
        .to_str()
        .unwrap()
        .to_owned();
    let create1_json: Value = serde_json::from_slice(
        &axum::body::to_bytes(create1.into_body(), 1024 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    let id1 = create1_json["id"].as_str().unwrap().to_owned();
    assert_eq!(app.openai.active_video_jobs_total(), 1);
    assert_eq!(app.openai.inflight_count(&owner1), 1);

    // 3. Model-less multipart I2V `POST /v1/videos` spreads onto the other replica because
    //    `inflight_count(&owner1) == 1` raises replica 1's load above replica 2's load (0).
    let boundary = "----ChaldeaVidTest";
    let mp_body = format!(
        "--{boundary}\r\nContent-Disposition: form-data; name=\"prompt\"\r\n\r\nanimate this\r\n--{boundary}\r\nContent-Disposition: form-data; name=\"input_reference\"; filename=\"ref.png\"\r\nContent-Type: image/png\r\n\r\nPNGDATA\r\n--{boundary}--\r\n"
    );
    let create2 = r
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/videos")
                .header(
                    header::CONTENT_TYPE,
                    format!("multipart/form-data; boundary={boundary}"),
                )
                .body(Body::from(mp_body))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(create2.status(), StatusCode::OK);
    let owner2 = create2
        .headers()
        .get("x-chaldea-group")
        .unwrap()
        .to_str()
        .unwrap()
        .to_owned();
    assert_ne!(
        owner1, owner2,
        "second video job must spread to idle replica"
    );
    let create2_json: Value = serde_json::from_slice(
        &axum::body::to_bytes(create2.into_body(), 1024 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    let id2 = create2_json["id"].as_str().unwrap().to_owned();
    assert_eq!(app.openai.active_video_jobs_total(), 2);

    // 4. `GET /v1/videos` merges both replicas newest-first (`vid_b_1` created_at 200 > `vid_a_1` 100).
    let list_resp = r
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/videos")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(list_resp.status(), StatusCode::OK);
    let list_json: Value = serde_json::from_slice(
        &axum::body::to_bytes(list_resp.into_body(), 1024 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    let ids: Vec<&str> = list_json["data"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v["id"].as_str().unwrap())
        .collect();
    assert_eq!(ids, vec!["vid_b_1", "vid_a_1"]);

    // 5. Sticky `GET /v1/videos/{id}` transitions `id1` to completed and clears its active guard.
    let get1 = r
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!("/v1/videos/{id1}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(get1.status(), StatusCode::OK);
    assert_eq!(
        get1.headers().get("x-chaldea-group").unwrap(),
        owner1.as_str()
    );
    assert_eq!(app.openai.inflight_count(&owner1), 0);
    assert_eq!(app.openai.active_video_jobs_total(), 1);

    // 6. Post-restart fallback: clear sticky map, verify `GET /v1/videos/{id1}` still locates it.
    app.openai.video_jobs.remove(&id1);
    let get1_fallback = r
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!("/v1/videos/{id1}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(get1_fallback.status(), StatusCode::OK);
    assert_eq!(
        get1_fallback.headers().get("x-chaldea-group").unwrap(),
        owner1.as_str()
    );

    // 7. Streaming `GET /v1/videos/{id}/content`: full 200, Range 206, and bad Range 416.
    let expected_mp4 = if id1 == "vid_a_1" { mp4_a } else { mp4_b };
    let full = r
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!("/v1/videos/{id1}/content"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(full.status(), StatusCode::OK);
    assert_eq!(
        full.headers().get(header::CONTENT_TYPE).unwrap(),
        "video/mp4"
    );
    assert_eq!(full.headers().get(header::ACCEPT_RANGES).unwrap(), "bytes");
    let full_bytes = axum::body::to_bytes(full.into_body(), 1024 * 1024)
        .await
        .unwrap();
    assert_eq!(full_bytes.as_ref(), expected_mp4);

    let partial = r
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!("/v1/videos/{id1}/content"))
                .header(header::RANGE, "bytes=0-9")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(partial.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(
        partial.headers().get(header::CONTENT_RANGE).unwrap(),
        &format!("bytes 0-9/{}", expected_mp4.len())
    );
    let partial_bytes = axum::body::to_bytes(partial.into_body(), 1024 * 1024)
        .await
        .unwrap();
    assert_eq!(partial_bytes.as_ref(), &expected_mp4[..10]);

    let bad_range = r
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!("/v1/videos/{id1}/content"))
                .header(header::RANGE, "bytes=999-")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(bad_range.status(), StatusCode::RANGE_NOT_SATISFIABLE);

    // 8. `DELETE /v1/videos/{id2}` cancels/deletes on owning replica and removes sticky entry.
    let del2 = r
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::DELETE)
                .uri(format!("/v1/videos/{id2}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(del2.status(), StatusCode::OK);
    assert_eq!(
        del2.headers().get("x-chaldea-group").unwrap(),
        owner2.as_str()
    );
    assert_eq!(app.openai.active_video_jobs_total(), 0);

    let after_del = r
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!("/v1/videos/{id2}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(after_del.status(), StatusCode::NOT_FOUND);

    // 9. Malformed video IDs are rejected with 400 Bad Request before hitting upstreams.
    let bad_id = r
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/videos/bad%20id")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(bad_id.status(), StatusCode::BAD_REQUEST);

    assert!(!hits_a.lock().unwrap().is_empty());
    assert!(!hits_b.lock().unwrap().is_empty());

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn videos_r1_fixes_100_continue_304_meta_fallback_pagination_and_eviction() {
    use crate::prom::VideoVariant;
    use tokio::net::TcpListener;

    // 1. Spawn a mock rank-0 that emits `100 Continue` ahead of `200 OK` on `POST /v1/videos`,
    //    asserts `Expect` and `Accept-Encoding` were stripped, returns 3 items on `GET /v1/videos`,
    //    and returns `304 Not Modified` with representation `Content-Length: 52428800` on `/content`.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let Ok((mut sock, _)) = listener.accept().await else {
                break;
            };
            tokio::spawn(async move {
                let mut buf = Vec::new();
                let mut tmp = [0u8; 4096];
                let header_end = loop {
                    let Ok(n) = sock.read(&mut tmp).await else {
                        return;
                    };
                    if n == 0 {
                        return;
                    }
                    buf.extend_from_slice(&tmp[..n]);
                    if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                        break pos;
                    }
                };
                let head = String::from_utf8_lossy(&buf[..header_end]).to_string();
                let lower = head.to_ascii_lowercase();
                let req_line = head.lines().next().unwrap_or("");
                let mut parts = req_line.split_whitespace();
                let method = parts.next().unwrap_or("");
                let path = parts.next().unwrap_or("");

                if method == "POST" && path == "/v1/videos" {
                    assert!(
                        !lower.contains("\nexpect:"),
                        "Expect header must be stripped: {head}"
                    );
                    assert!(
                        !lower.contains("\naccept-encoding:"),
                        "Accept-Encoding must be stripped on JSON inspect: {head}"
                    );
                    let resp_json = json!({
                        "id": "vid_cont_1",
                        "object": "video",
                        "model": "LTX-2-Video",
                        "status": "queued",
                        "progress": 0,
                        "size": "1280x720",
                        "seconds": "5",
                        "created_at": 1_797_000_100u64,
                    })
                    .to_string();
                    let raw = format!(
                        "HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        resp_json.len(),
                        resp_json
                    );
                    let _ = sock.write_all(raw.as_bytes()).await;
                } else if method == "GET"
                    && (path == "/v1/videos" || path.starts_with("/v1/videos?"))
                {
                    let mut items = vec![
                        json!({"id": "vid_1", "object": "video", "model": "LTX-2-Video", "status": "completed", "progress": 100, "size": "1280x720", "seconds": "5", "created_at": 100}),
                        json!({"id": "vid_2", "object": "video", "model": "LTX-2-Video", "status": "completed", "progress": 100, "size": "1280x720", "seconds": "5", "created_at": 200}),
                        json!({"id": "vid_3", "object": "video", "model": "LTX-2-Video", "status": "completed", "progress": 100, "size": "1280x720", "seconds": "5", "created_at": 300}),
                    ];
                    let qstr = path.split_once('?').map(|(_, q)| q).unwrap_or("");
                    let mut asc = false;
                    let mut lim: Option<usize> = None;
                    let mut after: Option<&str> = None;
                    for kv in qstr.split('&').filter(|s| !s.is_empty()) {
                        if let Some((k, v)) = kv.split_once('=') {
                            match k {
                                "order" => asc = v == "asc",
                                "limit" => lim = v.parse::<usize>().ok(),
                                "after" => after = Some(v),
                                _ => {}
                            }
                        }
                    }
                    if !asc {
                        items.reverse();
                    }
                    let mut not_found = false;
                    if let Some(cursor) = after {
                        if let Some(pos) = items.iter().position(|v| v["id"] == cursor) {
                            items.drain(..=pos);
                        } else {
                            not_found = true;
                        }
                    }
                    if not_found {
                        let resp_json =
                            json!({"error": {"message": "not found", "code": "video_not_found"}})
                                .to_string();
                        let raw = format!(
                            "HTTP/1.1 404 Not Found\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                            resp_json.len(),
                            resp_json
                        );
                        let _ = sock.write_all(raw.as_bytes()).await;
                    } else {
                        let mut has_more = false;
                        if let Some(l) = lim
                            && items.len() > l
                        {
                            items.truncate(l);
                            has_more = true;
                        }
                        let resp_json = json!({
                            "object": "list",
                            "data": items,
                            "has_more": has_more,
                        })
                        .to_string();
                        let raw = format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                            resp_json.len(),
                            resp_json
                        );
                        let _ = sock.write_all(raw.as_bytes()).await;
                    }
                } else if method == "GET" && path == "/v1/videos/vid_cont_1" {
                    let resp_json = json!({
                        "id": "vid_cont_1",
                        "object": "video",
                        "model": "LTX-2-Video",
                        "status": "completed",
                        "progress": 100,
                        "size": "1280x720",
                        "seconds": "5",
                        "created_at": 1_797_000_100u64,
                    })
                    .to_string();
                    let raw = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        resp_json.len(),
                        resp_json
                    );
                    let _ = sock.write_all(raw.as_bytes()).await;
                } else if method == "GET" && path == "/v1/videos/vid_cont_1/content" {
                    let raw = "HTTP/1.1 304 Not Modified\r\nETag: \"v1\"\r\nContent-Length: 52428800\r\nConnection: close\r\n\r\n";
                    let _ = sock.write_all(raw.as_bytes()).await;
                } else {
                    let raw =
                        "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
                    let _ = sock.write_all(raw.as_bytes()).await;
                }
            });
        }
    });

    let (app, dir) = make_test_app(
        "videos-r1",
        OpenAiRouterConfig {
            enabled: true,
            require_auth: false,
            ..OpenAiRouterConfig::default()
        },
    );
    let video_meta = ModelMetadata {
        id: "LTX-2-Video".into(),
        modality: Some("text->video".into()),
        input_modalities: vec!["text".into()],
        output_modalities: vec!["video".into()],
        video_variants: vec![VideoVariant {
            size: "1280x720".into(),
            width: 1280,
            height: 720,
            frames: 120,
            fps: 24,
            seconds: "5".into(),
            has_audio: false,
            default: true,
        }],
        default_video_size: Some("1280x720".into()),
        default_video_seconds: Some("5".into()),
        ..ModelMetadata::default()
    };
    // Simulate a real hotswap lifecycle: `"prev-launch"` was scraped once (populating
    // `last_model_meta` + `persisted_models`), then restarted as `"new-launch"` with only a
    // `url_hint` and `group.detail == None` — verifying HIGH-2 fallback before first `/v1/models`.
    app.store.ingest(&Sample {
        cluster: "sparks".into(),
        at: 1_796_999_000_000,
        nodes: vec![SampleNode {
            name: "spark-0".into(),
            reachable: true,
            error: None,
            gpus: vec![],
            groups: vec![make_sample_group(
                "vid-r1",
                "prev-launch",
                "LTX-2-Video",
                0,
                0,
            )],
        }],
    });
    app.store.set_group_detail(
        "vid-r1",
        "prev-launch",
        FlareDetail {
            url: format!("http://{addr}"),
            model: video_meta,
            ..FlareDetail::default()
        },
    );
    app.store.set_launch_url_hint(
        "vid-r1".into(),
        "new-launch".into(),
        format!("http://{addr}"),
    );
    app.store.ingest(&Sample {
        cluster: "sparks".into(),
        at: 1_797_000_000_000,
        nodes: vec![SampleNode {
            name: "spark-0".into(),
            reachable: true,
            error: None,
            gpus: vec![],
            groups: vec![make_sample_group(
                "vid-r1",
                "new-launch",
                "LTX-2-Video",
                0,
                0,
            )],
        }],
    });

    let endpoints = app.store.active_model_endpoints();
    assert!(
        endpoints[0]
            .model_meta
            .as_ref()
            .is_some_and(ModelMetadata::produces_video),
        "active_model_endpoints must retain cached video metadata before first /v1/models scrape"
    );

    let r = router(app.clone());

    // HIGH-1 + MEDIUM-1 + MEDIUM-5: trailing-slash POST /v1/videos/ with Expect: 100-continue and
    // Accept-Encoding: gzip succeeds cleanly, skips 100 Continue, registers sticky job, and updates
    // `in_flight_activity()` (HIGH-4).
    let post_resp = r
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/videos/")
                .header(header::CONTENT_TYPE, "application/json")
                .header(header::EXPECT, "100-continue")
                .header(header::ACCEPT_ENCODING, "gzip")
                .body(Body::from(r#"{"prompt":"aurora borealis"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(post_resp.status(), StatusCode::OK);
    let post_json: Value = serde_json::from_slice(
        &axum::body::to_bytes(post_resp.into_body(), 1024 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(post_json["id"], "vid_cont_1");
    assert_eq!(app.openai.in_flight_activity().0, 1);

    // Sticky GET /v1/videos/vid_cont_1 works immediately even without fresh group.detail.
    let get_resp = r
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/videos/vid_cont_1")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(get_resp.status(), StatusCode::OK);
    assert_eq!(app.openai.in_flight_activity().0, 0);

    // MEDIUM-5: 304 Not Modified with large Content-Length returns cleanly with empty body and 0 errors.
    let errs_before = app.openai.counters().2;
    let not_mod = r
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/videos/vid_cont_1/content")
                .header(header::IF_NONE_MATCH, "\"v1\"")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(not_mod.status(), StatusCode::NOT_MODIFIED);
    let not_mod_body = axum::body::to_bytes(not_mod.into_body(), 1024)
        .await
        .unwrap();
    assert!(not_mod_body.is_empty());
    assert_eq!(app.openai.counters().2, errs_before);

    // NIT-1: `GET /v1/videos` order=asc, limit=1, after cursor pagination.
    let page1 = r
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/videos?order=asc&limit=1")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(page1.status(), StatusCode::OK);
    let p1: Value = serde_json::from_slice(
        &axum::body::to_bytes(page1.into_body(), 1024 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(p1["first_id"], "vid_1");
    assert_eq!(p1["last_id"], "vid_1");
    assert_eq!(p1["has_more"], true);

    let page2 = r
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/videos?order=asc&after=vid_1&limit=1")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(page2.status(), StatusCode::OK);
    let p2: Value = serde_json::from_slice(
        &axum::body::to_bytes(page2.into_body(), 1024 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(p2["first_id"], "vid_2");
    assert_eq!(p2["has_more"], true);

    // MEDIUM-R2-1: missing/expired `after` cursor returns 404 (never Page 1), and malformed
    // `limit` returns OpenAI JSON 400 (never plain-text Axum rejection).
    let missing_after = r
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/videos?after=vid_does_not_exist&limit=1")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(missing_after.status(), StatusCode::NOT_FOUND);

    let bad_limit = r
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/videos?limit=abc")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(bad_limit.status(), StatusCode::BAD_REQUEST);
    assert_eq!(
        bad_limit.headers().get(header::CONTENT_TYPE).unwrap(),
        "application/json"
    );
    let bad_limit_json: Value = serde_json::from_slice(
        &axum::body::to_bytes(bad_limit.into_body(), 1024 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(bad_limit_json["error"]["code"], "invalid_query");

    // MEDIUM-R2-2: 404 on `/content` must NOT reset group idle timer via ActiveStreamGuard::drop.
    tokio::time::sleep(Duration::from_millis(25)).await;
    let idle_before = app
        .store
        .running_groups_activity()
        .into_iter()
        .find(|g| g.group == "vid-r1")
        .unwrap()
        .idle_elapsed;
    let missing_content = r
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/videos/vid_missing/content")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(missing_content.status(), StatusCode::NOT_FOUND);
    let _ = axum::body::to_bytes(missing_content.into_body(), 1024)
        .await
        .unwrap();
    let idle_after = app
        .store
        .running_groups_activity()
        .into_iter()
        .find(|g| g.group == "vid-r1")
        .unwrap()
        .idle_elapsed;
    assert!(
        idle_after >= idle_before,
        "404 /content response must not reset idle timer (before={idle_before:?}, after={idle_after:?})"
    );

    // MEDIUM-4: VideoJobRegistry evicts aged-out unpolled entries ahead of freshly completed clips.
    let reg = super::videos::VideoJobRegistry::default();
    for i in 0..511 {
        reg.record(
            format!("vid_old_{i}"),
            "g".into(),
            "http://127.0.0.1:7778".into(),
            true,
        );
    }
    // Age out all 511 `in_progress` entries past `VIDEO_UNPOLLED_GRACE`, then insert 1 fresh completed clip.
    {
        let past = Instant::now() - Duration::from_secs(120);
        let mut map = reg.entries_for_test();
        for v in map.values_mut() {
            v.last_polled_at = past;
        }
    }
    reg.record(
        "vid_fresh_done".into(),
        "g".into(),
        "http://127.0.0.1:7778".into(),
        false,
    );
    reg.record(
        "vid_newest".into(),
        "g".into(),
        "http://127.0.0.1:7778".into(),
        true,
    );
    assert!(
        reg.lookup("vid_fresh_done").is_some(),
        "freshly completed clip must not be evicted ahead of aged-out unpolled entries"
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn active_model_alias_routes_without_hotswap_and_orders_before_dormant() {
    let (upstream_url, seen_body_rx) = {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (tx, rx) = tokio::sync::oneshot::channel::<String>();
        tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = vec![0u8; 4096];
            let n = sock.read(&mut buf).await.unwrap_or(0);
            let req = String::from_utf8_lossy(&buf[..n]).into_owned();
            let _ = tx.send(req);
            let body = r#"{"id":"chatcmpl-1","object":"chat.completion","model":"Loaded-Model","choices":[]}"#;
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = sock.write_all(resp.as_bytes()).await;
        });
        (format!("http://{addr}"), rx)
    };

    let mut oa_cfg = OpenAiRouterConfig {
        enabled: true,
        require_auth: false,
        active_model_alias: Some("active".into()),
        ..OpenAiRouterConfig::default()
    };
    oa_cfg.hotswap.enabled = true;
    oa_cfg.hotswap.allowed_groups = vec!["dormant-grp".into()];
    let (app, dir) = make_test_app("active-alias", oa_cfg);

    // 1. When nothing is serving, GET /v1/models lists "active" (idle) BEFORE dormant entries,
    //    GET /v1/models/active returns 200 idle, and POST with model="active" returns 503 no_active_model
    //    WITHOUT triggering a hotswap.
    let app_router = router(app.clone());
    let list_idle = app_router
        .clone()
        .oneshot(
            axum::http::Request::builder()
                .uri("/v1/models")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(list_idle.status(), StatusCode::OK);
    let list_idle_json: Value = serde_json::from_slice(
        &axum::body::to_bytes(list_idle.into_body(), 16 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    let ids: Vec<&str> = list_idle_json["data"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|m| m["id"].as_str())
        .collect();
    assert_eq!(ids, vec!["active", "dormant-grp"]);
    assert_eq!(list_idle_json["data"][0]["chaldea"]["status"], "idle");
    assert_eq!(list_idle_json["data"][0]["chaldea"]["hotswap"], false);

    let post_idle = app_router
        .clone()
        .oneshot(
            axum::http::Request::builder()
                .method(Method::POST)
                .uri("/v1/chat/completions")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(r#"{"model":"active","messages":[]}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(post_idle.status(), StatusCode::SERVICE_UNAVAILABLE);
    let err_json: Value = serde_json::from_slice(
        &axum::body::to_bytes(post_idle.into_body(), 16 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(err_json["error"]["code"], "no_active_model");
    assert_eq!(app.openai.hotswap_counters().succeeded, 0);
    assert_eq!(app.openai.hotswap_counters().failed, 0);

    // 2. Once a real model is serving, /v1/models lists active real model first, then "active"
    //    pointing to it, then dormant entries; POST with model="active" proxies directly and
    //    rewrites `"model"` to "Loaded-Model".
    seed_serving_group(&app.store, "live-grp", "Loaded-Model", &upstream_url, 0, 0);

    let list_live = app_router
        .clone()
        .oneshot(
            axum::http::Request::builder()
                .uri("/v1/models")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let list_live_json: Value = serde_json::from_slice(
        &axum::body::to_bytes(list_live.into_body(), 16 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    let live_ids: Vec<&str> = list_live_json["data"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|m| m["id"].as_str())
        .collect();
    assert_eq!(live_ids, vec!["Loaded-Model", "active", "dormant-grp"]);
    assert_eq!(list_live_json["data"][1]["chaldea"]["status"], "active");
    assert_eq!(
        list_live_json["data"][1]["chaldea"]["active_target"],
        "Loaded-Model"
    );

    let retrieve_alias = app_router
        .clone()
        .oneshot(
            axum::http::Request::builder()
                .uri("/v1/models/active")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(retrieve_alias.status(), StatusCode::OK);

    let post_live = app_router
        .oneshot(
            axum::http::Request::builder()
                .method(Method::POST)
                .uri("/v1/chat/completions")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    r#"{"model":"active","messages":[{"role":"user","content":"hi"}]}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(post_live.status(), StatusCode::OK);
    let upstream_req = seen_body_rx.await.unwrap();
    assert!(
        upstream_req.contains(r#""model":"Loaded-Model""#),
        "expected rewritten model in upstream request: {upstream_req}"
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn hotswap_caller_extracts_peer_ip_forwarded_and_user_agent() {
    let mut ext = axum::http::Extensions::new();
    let addr: std::net::SocketAddr = "192.0.2.42:54321".parse().unwrap();
    ext.insert(axum::extract::ConnectInfo(addr));
    let mut headers = HeaderMap::new();
    headers.insert("x-forwarded-for", HeaderValue::from_static("198.51.100.7"));
    headers.insert(
        "user-agent",
        HeaderValue::from_static("bifrost/1.2\tclient"),
    );
    let uri: axum::http::Uri = "/v1/chat/completions".parse().unwrap();
    let caller = super::proxy::extract_hotswap_caller(&ext, &headers, &uri);
    assert_eq!(caller.client_ip.as_deref(), Some("192.0.2.42"));
    assert_eq!(caller.forwarded_for.as_deref(), Some("198.51.100.7"));
    assert_eq!(caller.user_agent.as_deref(), Some("bifrost/1.2client"));
    assert_eq!(caller.path.as_deref(), Some("/v1/chat/completions"));
}

#[test]
fn active_model_alias_prefers_text_llm_metadata_over_concurrent_media_model() {
    use super::models::{build_active_alias_model_info, build_active_alias_model_object};
    let targets = vec![
        RouteTarget {
            model: "Diffusion-Image".into(),
            group: "img-grp".into(),
            url: "http://127.0.0.1:7778".into(),
            max_model_len: Some(262_144),
            model_meta: Some(crate::prom::ModelMetadata {
                modality: Some("text->image".into()),
                input_modalities: vec!["text".into()],
                output_modalities: vec!["image".into()],
                ..Default::default()
            }),
            load: 0,
            source: "flare",
        },
        RouteTarget {
            model: "Text-LLM-32B".into(),
            group: "llm-grp".into(),
            url: "http://127.0.0.1:7777".into(),
            max_model_len: Some(65_536),
            model_meta: Some(crate::prom::ModelMetadata {
                modality: Some("text->text".into()),
                input_modalities: vec!["text".into()],
                output_modalities: vec!["text".into()],
                ..Default::default()
            }),
            load: 1,
            source: "flare",
        },
    ];

    let obj = build_active_alias_model_object("active", &targets);
    assert_eq!(obj["chaldea"]["active_target"], "Text-LLM-32B");
    assert_eq!(obj["max_model_len"], 65_536);
    assert_eq!(obj["architecture"]["modality"], "text->text");

    let info = build_active_alias_model_info("active", &targets);
    assert_eq!(info["model_info"]["mode"], "chat");
    assert_eq!(info["model_info"]["max_input_tokens"], 65_536);
    assert_eq!(info["model_info"]["chaldea_status"], "active");
}

#[tokio::test]
async fn audio_speech_routes_stream_aliases_voices_and_discovery() {
    use tokio::net::TcpListener;

    fn json_response(value: Value) -> Response {
        Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(value.to_string()))
            .unwrap()
    }

    async fn call(
        router: &Router,
        method: Method,
        uri: &str,
        auth: Option<&str>,
        content_type: Option<&str>,
        body: Body,
    ) -> Response {
        let mut builder = Request::builder().method(method).uri(uri);
        if let Some(auth) = auth {
            builder = builder.header(header::AUTHORIZATION, auth);
        }
        if let Some(content_type) = content_type {
            builder = builder.header(header::CONTENT_TYPE, content_type);
        }
        router
            .clone()
            .oneshot(builder.body(body).unwrap())
            .await
            .unwrap()
    }

    let speech_hits: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
    let speech_hits_bg = speech_hits.clone();
    let voice_hits: Arc<Mutex<Vec<(String, String, String)>>> = Arc::new(Mutex::new(Vec::new()));
    let list_hits = voice_hits.clone();
    let create_hits = voice_hits.clone();
    let delete_hits = voice_hits.clone();

    let mock = Router::new()
        .route(
            "/v1/audio/speech",
            post(move |body: Bytes| {
                let hits = speech_hits_bg.clone();
                async move {
                    let parsed: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
                    hits.lock().unwrap().push(parsed);
                    let chunks = stream::iter(vec![
                        Ok::<_, std::io::Error>(Bytes::from_static(b"RIFF")),
                        Ok(Bytes::from_static(b"DATA")),
                    ]);
                    Response::builder()
                        .status(StatusCode::OK)
                        .header(header::CONTENT_TYPE, "audio/wav")
                        .header("x-audio-sample-rate", "24000")
                        .header("x-audio-channels", "1")
                        .body(Body::from_stream(chunks))
                        .unwrap()
                }
            }),
        )
        .route(
            "/v1/audio/voices",
            get(move |headers: HeaderMap| {
                let hits = list_hits.clone();
                async move {
                    hits.lock().unwrap().push((
                        "GET".into(),
                        headers
                            .get(header::CONTENT_TYPE)
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or("")
                            .into(),
                        String::new(),
                    ));
                    json_response(json!({
                        "object": "list",
                        "voices": [],
                        "languages": ["en"],
                        "default_language": "en",
                        "supports_instructions": true,
                        "supports_ref_text": false,
                        "voice_cloning": true
                    }))
                }
            })
            .post(move |headers: HeaderMap, body: Bytes| {
                let hits = create_hits.clone();
                async move {
                    hits.lock().unwrap().push((
                        "POST".into(),
                        headers
                            .get(header::CONTENT_TYPE)
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or("")
                            .into(),
                        String::from_utf8_lossy(&body).into_owned(),
                    ));
                    json_response(json!({
                        "id": "voice_1",
                        "object": "audio.voice",
                        "name": "narrator"
                    }))
                }
            }),
        )
        .route(
            "/v1/audio/voices/{id}",
            delete(move |AxumPath(id): AxumPath<String>| {
                let hits = delete_hits.clone();
                async move {
                    hits.lock()
                        .unwrap()
                        .push(("DELETE".into(), id.clone(), String::new()));
                    json_response(json!({
                        "id": id,
                        "object": "audio.voice.deleted",
                        "deleted": true
                    }))
                }
            }),
        );

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let srv = tokio::spawn(async move {
        let _ = axum::serve(listener, mock).await;
    });

    let (app, dir) = make_test_app(
        "audio-speech",
        OpenAiRouterConfig {
            enabled: true,
            require_auth: true,
            api_keys: vec!["sk-audio".into()],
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
                make_sample_group("tts-grp", "tts-1", "Qwen3-TTS", 0, 0),
                make_sample_group("llm-grp", "llm-1", "Text-Chat", 0, 0),
            ],
        }],
    };
    app.store.ingest(&sample);
    app.store.set_group_detail(
        "tts-grp",
        "tts-1",
        FlareDetail {
            url: format!("http://{addr}"),
            model: ModelMetadata {
                id: "Qwen3-TTS".into(),
                max_model_len: Some(8192),
                modality: Some("text->audio".into()),
                input_modalities: vec!["text".into()],
                output_modalities: vec!["audio".into()],
                ..ModelMetadata::default()
            },
            ..FlareDetail::default()
        },
    );
    app.store.set_group_detail(
        "llm-grp",
        "llm-1",
        FlareDetail {
            url: format!("http://{addr}"),
            model: ModelMetadata {
                id: "Text-Chat".into(),
                max_model_len: Some(131_072),
                ..ModelMetadata::default()
            },
            ..FlareDetail::default()
        },
    );

    let r = router(app.clone());
    let auth = "Bearer sk-audio";

    // Discovery advertises audio speech on /v1/models and /v1/model/info.
    let models_resp = call(
        &r,
        Method::GET,
        "/v1/models",
        Some(auth),
        None,
        Body::empty(),
    )
    .await;
    assert_eq!(models_resp.status(), StatusCode::OK);
    let models_json: Value = serde_json::from_slice(
        &axum::body::to_bytes(models_resp.into_body(), 1024 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    let tts_card = models_json["data"]
        .as_array()
        .unwrap()
        .iter()
        .find(|card| card["id"] == "Qwen3-TTS")
        .expect("TTS model card");
    assert_eq!(tts_card["architecture"]["modality"], "text->audio");
    assert_eq!(tts_card["flare"]["audio_speech"], true);

    let info_resp = call(
        &r,
        Method::GET,
        "/v1/model/info",
        Some(auth),
        None,
        Body::empty(),
    )
    .await;
    assert_eq!(info_resp.status(), StatusCode::OK);
    let info_json: Value = serde_json::from_slice(
        &axum::body::to_bytes(info_resp.into_body(), 1024 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    let tts_info = info_json["data"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["model_name"] == "Qwen3-TTS")
        .expect("TTS model info");
    assert_eq!(tts_info["model_info"]["mode"], "audio_speech");
    assert_eq!(
        tts_info["model_info"]["supported_endpoints"],
        json!(["/v1/audio/speech", "/v1/audio/voices"])
    );

    // Auth is enforced on the new routes.
    let unauth = call(
        &r,
        Method::POST,
        "/v1/audio/speech",
        None,
        Some("application/json"),
        Body::from(r#"{"input":"hello"}"#),
    )
    .await;
    assert_eq!(unauth.status(), StatusCode::UNAUTHORIZED);

    // Omitted model auto-routes to the sole audio-speech group and streams binary audio.
    let speech = call(
        &r,
        Method::POST,
        "/v1/audio/speech",
        Some(auth),
        Some("application/json"),
        Body::from(r#"{"input":"hello","voice":"narrator","response_format":"wav","stream":true}"#),
    )
    .await;
    assert_eq!(speech.status(), StatusCode::OK);
    assert_eq!(
        speech.headers().get("x-audio-sample-rate").unwrap(),
        "24000"
    );
    assert_eq!(speech.headers().get("x-audio-channels").unwrap(), "1");
    assert_eq!(speech.headers().get("x-chaldea-group").unwrap(), "tts-grp");
    assert_eq!(
        speech.headers().get(header::CONTENT_TYPE).unwrap(),
        "audio/wav"
    );
    let speech_bytes = axum::body::to_bytes(speech.into_body(), 1024 * 1024)
        .await
        .unwrap();
    assert_eq!(speech_bytes.as_ref(), b"RIFFDATA");
    let speech_hit = speech_hits.lock().unwrap().last().unwrap().clone();
    assert_eq!(speech_hit["model"], "Qwen3-TTS");
    assert_eq!(speech_hit["input"], "hello");
    assert_eq!(speech_hit["voice"], "narrator");

    // The active alias prefers the audio-speech core over a concurrent text model.
    let alias = call(
        &r,
        Method::POST,
        "/v1/audio/speech",
        Some(auth),
        Some("application/json"),
        Body::from(r#"{"model":"active","input":"alias"}"#),
    )
    .await;
    assert_eq!(alias.status(), StatusCode::OK);
    assert_eq!(alias.headers().get("x-chaldea-group").unwrap(), "tts-grp");
    assert_eq!(
        speech_hits.lock().unwrap().last().unwrap()["model"],
        "Qwen3-TTS"
    );

    // Group-name aliases are rewritten to the served model ID.
    let alias = call(
        &r,
        Method::POST,
        "/v1/audio/speech",
        Some(auth),
        Some("application/json"),
        Body::from(r#"{"model":"tts-grp","input":"group"}"#),
    )
    .await;
    assert_eq!(alias.status(), StatusCode::OK);
    assert_eq!(
        speech_hits.lock().unwrap().last().unwrap()["model"],
        "Qwen3-TTS"
    );

    // Voice list, multipart upload pass-through, and delete route to the sole TTS owner.
    let voices = call(
        &r,
        Method::GET,
        "/v1/audio/voices",
        Some(auth),
        None,
        Body::empty(),
    )
    .await;
    assert_eq!(voices.status(), StatusCode::OK);
    assert_eq!(voices.headers().get("x-chaldea-group").unwrap(), "tts-grp");
    let voices_json: Value = serde_json::from_slice(
        &axum::body::to_bytes(voices.into_body(), 1024 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(voices_json["languages"], json!(["en"]));
    assert_eq!(voices_json["voice_cloning"], true);
    assert_eq!(voice_hits.lock().unwrap().last().unwrap().0, "GET");

    let multipart = "--BOUND\r\nContent-Disposition: form-data; name=\"name\"\r\n\r\nnarrator\r\n--BOUND\r\nContent-Disposition: form-data; name=\"audio\"; filename=\"ref.wav\"\r\nContent-Type: audio/wav\r\n\r\nRIFFwavdata\r\n--BOUND--\r\n";
    let upload = call(
        &r,
        Method::POST,
        "/v1/audio/voices",
        Some(auth),
        Some("multipart/form-data; boundary=BOUND"),
        Body::from(multipart),
    )
    .await;
    assert_eq!(upload.status(), StatusCode::OK);
    let upload_json: Value = serde_json::from_slice(
        &axum::body::to_bytes(upload.into_body(), 1024 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(upload_json["id"], "voice_1");
    let upload_hit = voice_hits.lock().unwrap().last().unwrap().clone();
    assert_eq!(upload_hit.0, "POST");
    assert!(upload_hit.1.contains("multipart/form-data; boundary=BOUND"));
    assert_eq!(upload_hit.2, multipart);
    assert!(!upload_hit.2.contains("name=\"model\""));

    let deleted = call(
        &r,
        Method::DELETE,
        "/v1/audio/voices/My%20Voice",
        Some(auth),
        None,
        Body::empty(),
    )
    .await;
    assert_eq!(deleted.status(), StatusCode::OK);
    let deleted_json: Value = serde_json::from_slice(
        &axum::body::to_bytes(deleted.into_body(), 1024 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(deleted_json["id"], "My Voice");
    let delete_hit = voice_hits.lock().unwrap().last().unwrap().clone();
    assert_eq!(delete_hit.0, "DELETE");
    assert_eq!(delete_hit.1, "My Voice");

    srv.abort();
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn audio_speech_auto_route_rejects_missing_and_ambiguous_audio_models() {
    async fn call(router: &Router, method: Method, uri: &str, body: Body) -> Response {
        router
            .clone()
            .oneshot(
                Request::builder()
                    .method(method)
                    .uri(uri)
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(body)
                    .unwrap(),
            )
            .await
            .unwrap()
    }

    fn tts_meta(id: &str) -> ModelMetadata {
        ModelMetadata {
            id: id.into(),
            modality: Some("text->audio".into()),
            input_modalities: vec!["text".into()],
            output_modalities: vec!["audio".into()],
            ..ModelMetadata::default()
        }
    }

    let (app, dir) = make_test_app(
        "audio-ambiguous",
        OpenAiRouterConfig {
            enabled: true,
            require_auth: false,
            ..OpenAiRouterConfig::default()
        },
    );
    let r = router(app.clone());

    let speech = call(
        &r,
        Method::POST,
        "/v1/audio/speech",
        Body::from(r#"{"input":"hello"}"#),
    )
    .await;
    assert_eq!(speech.status(), StatusCode::BAD_REQUEST);
    let speech_json: Value = serde_json::from_slice(
        &axum::body::to_bytes(speech.into_body(), 1024 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(speech_json["error"]["code"], "missing_model");
    let voices = call(&r, Method::GET, "/v1/audio/voices", Body::empty()).await;
    assert_eq!(voices.status(), StatusCode::BAD_REQUEST);
    let voices_json: Value = serde_json::from_slice(
        &axum::body::to_bytes(voices.into_body(), 1024 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(voices_json["error"]["code"], "missing_model");

    let sample = Sample {
        cluster: "sparks".into(),
        at: 1_796_785_010_000,
        nodes: vec![SampleNode {
            name: "spark-0".into(),
            reachable: true,
            error: None,
            gpus: vec![],
            groups: vec![
                make_sample_group("tts-a", "a-1", "TTS-A", 0, 0),
                make_sample_group("tts-b", "b-1", "TTS-B", 0, 0),
            ],
        }],
    };
    app.store.ingest(&sample);
    app.store.set_group_detail(
        "tts-a",
        "a-1",
        FlareDetail {
            url: "http://127.0.0.1:9".into(),
            model: tts_meta("TTS-A"),
            ..FlareDetail::default()
        },
    );
    app.store.set_group_detail(
        "tts-b",
        "b-1",
        FlareDetail {
            url: "http://127.0.0.1:9".into(),
            model: tts_meta("TTS-B"),
            ..FlareDetail::default()
        },
    );

    let speech = call(
        &r,
        Method::POST,
        "/v1/audio/speech",
        Body::from(r#"{"input":"hello"}"#),
    )
    .await;
    assert_eq!(speech.status(), StatusCode::BAD_REQUEST);
    let speech_json: Value = serde_json::from_slice(
        &axum::body::to_bytes(speech.into_body(), 1024 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(speech_json["error"]["code"], "missing_model");
    let message = speech_json["error"]["message"].as_str().unwrap();
    assert!(
        message.contains("multiple audio-speech-producing models are active"),
        "{message}"
    );

    let voices = call(&r, Method::GET, "/v1/audio/voices", Body::empty()).await;
    assert_eq!(voices.status(), StatusCode::BAD_REQUEST);
    let voices_json: Value = serde_json::from_slice(
        &axum::body::to_bytes(voices.into_body(), 1024 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(voices_json["error"]["code"], "ambiguous_model");
    assert!(
        voices_json["error"]["message"]
            .as_str()
            .unwrap()
            .contains("exactly one active audio-speech endpoint")
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn audio_speech_dormant_hotswap_is_listed_and_blocked_by_quiet_hours() {
    let dir = std::env::temp_dir().join(format!(
        "chaldea-openai-audio-dormant-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();

    let now_min = crate::quiet_hours::local_clock_now().minutes_since_midnight();
    let start_min = (now_min + 1440 - 60) % 1440;
    let end_min = (now_min + 60) % 1440;
    let start_time = format!("{:02}:{:02}", start_min / 60, start_min % 60);
    let end_time = format!("{:02}:{:02}", end_min / 60, end_min % 60);
    let cfg = Config {
        openai: OpenAiRouterConfig {
            enabled: true,
            require_auth: false,
            hotswap: OpenAiHotswapConfig {
                enabled: true,
                allowed_groups: vec!["tts-grp".into()],
                ..OpenAiHotswapConfig::default()
            },
            ..OpenAiRouterConfig::default()
        },
        quiet_hours: crate::quiet_hours::QuietHoursConfig {
            enabled: true,
            start_time,
            end_time,
            ..crate::quiet_hours::QuietHoursConfig::default()
        },
        ..Config::default()
    };
    let state_dir = dir.join("state");
    std::fs::create_dir_all(&state_dir).unwrap();
    let keys = Keys::open(&dir).unwrap();
    let flare = Flare::cli(cfg.flare.clone(), None, Vec::new());
    let store = Arc::new(Store::new());
    let app = Arc::new(App::new(cfg, flare, store, keys, None, state_dir));

    let tts_meta = ModelMetadata {
        id: "Qwen3-TTS".into(),
        modality: Some("text->audio".into()),
        input_modalities: vec!["text".into()],
        output_modalities: vec!["audio".into()],
        ..ModelMetadata::default()
    };
    let running_tts = Sample {
        cluster: "sparks".into(),
        at: 1_796_785_000_000,
        nodes: vec![SampleNode {
            name: "spark-0".into(),
            reachable: true,
            error: None,
            gpus: vec![],
            groups: vec![make_sample_group("tts-grp", "tts-1", "Qwen3-TTS", 0, 0)],
        }],
    };
    app.store.ingest(&running_tts);
    app.store.set_group_detail(
        "tts-grp",
        "tts-1",
        FlareDetail {
            url: "http://127.0.0.1:7779".into(),
            model: tts_meta,
            ..FlareDetail::default()
        },
    );
    // Stop the TTS group while another group runs; stale model metadata remains persisted.
    let running_llm = Sample {
        cluster: "sparks".into(),
        at: 1_796_785_010_000,
        nodes: vec![SampleNode {
            name: "spark-0".into(),
            reachable: true,
            error: None,
            gpus: vec![],
            groups: vec![make_sample_group("llm-grp", "llm-1", "Text-Chat", 0, 0)],
        }],
    };
    app.store.ingest(&running_llm);

    let r = router(app.clone());
    let models = r
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/models")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(models.status(), StatusCode::OK);
    let models_json: Value = serde_json::from_slice(
        &axum::body::to_bytes(models.into_body(), 1024 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    let dormant = models_json["data"]
        .as_array()
        .unwrap()
        .iter()
        .find(|card| card["id"] == "Qwen3-TTS")
        .expect("dormant TTS model");
    assert_eq!(dormant["chaldea"]["status"], "dormant");
    assert_eq!(dormant["flare"]["audio_speech"], true);

    // Omitted-model audio speech auto-selects the dormant TTS model and reaches the hotswap
    // guard rather than failing with missing_model.
    let speech = r
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/audio/speech")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(r#"{"input":"hello"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(speech.status(), StatusCode::SERVICE_UNAVAILABLE);
    let speech_json: Value = serde_json::from_slice(
        &axum::body::to_bytes(speech.into_body(), 1024 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(speech_json["error"]["code"], "hotswap_quiet_hours");

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn tokenize_routes_active_models_aliases_and_preserves_prompt_options() {
    use tokio::net::TcpListener;

    async fn call(
        router: &Router,
        method: Method,
        uri: &str,
        auth: Option<&str>,
        body: Body,
    ) -> Response {
        let mut builder = Request::builder()
            .method(method)
            .uri(uri)
            .header(header::CONTENT_TYPE, "application/json");
        if let Some(auth) = auth {
            builder = builder.header(header::AUTHORIZATION, auth);
        }
        router
            .clone()
            .oneshot(builder.body(body).unwrap())
            .await
            .unwrap()
    }

    let hits: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
    let hits_bg = hits.clone();
    let mock = Router::new().route(
        "/tokenize",
        post(move |body: Bytes| {
            let hits = hits_bg.clone();
            async move {
                let parsed: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
                hits.lock().unwrap().push(parsed);
                Response::builder()
                    .status(StatusCode::OK)
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(
                        json!({
                            "tokens": [1, 2, 3],
                            "count": 3,
                            "max_model_len": 8192,
                            "token_strs": ["a", "b", "c"]
                        })
                        .to_string(),
                    ))
                    .unwrap()
            }
        }),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let srv = tokio::spawn(async move {
        let _ = axum::serve(listener, mock).await;
    });

    let (app, dir) = make_test_app(
        "tokenize",
        OpenAiRouterConfig {
            enabled: true,
            require_auth: true,
            api_keys: vec!["sk-token".into()],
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
                make_sample_group("llm-grp", "llm-1", "Text-Chat", 0, 0),
                make_sample_group("tts-grp", "tts-1", "Qwen3-TTS", 0, 0),
            ],
        }],
    };
    app.store.ingest(&sample);
    app.store.set_group_detail(
        "llm-grp",
        "llm-1",
        FlareDetail {
            url: format!("http://{addr}"),
            model: ModelMetadata {
                id: "Text-Chat".into(),
                max_model_len: Some(8192),
                ..ModelMetadata::default()
            },
            ..FlareDetail::default()
        },
    );
    app.store.set_group_detail(
        "tts-grp",
        "tts-1",
        FlareDetail {
            url: format!("http://{addr}"),
            model: ModelMetadata {
                id: "Qwen3-TTS".into(),
                modality: Some("text->audio".into()),
                input_modalities: vec!["text".into()],
                output_modalities: vec!["audio".into()],
                ..ModelMetadata::default()
            },
            ..FlareDetail::default()
        },
    );
    let r = router(app.clone());
    let auth = "Bearer sk-token";

    let unauth = call(
        &r,
        Method::POST,
        "/tokenize",
        None,
        Body::from(r#"{"prompt":"hello"}"#),
    )
    .await;
    assert_eq!(unauth.status(), StatusCode::UNAUTHORIZED);

    // Explicit group alias routes to the active text model and rewrites the model ID.
    let explicit = call(
        &r,
        Method::POST,
        "/tokenize",
        Some(auth),
        Body::from(
            r#"{"model":"llm-grp","prompt":"hello world","return_token_strs":true,"add_special_tokens":false}"#,
        ),
    )
    .await;
    assert_eq!(explicit.status(), StatusCode::OK);
    assert_eq!(
        explicit.headers().get("x-chaldea-group").unwrap(),
        "llm-grp"
    );
    let explicit_json: Value = serde_json::from_slice(
        &axum::body::to_bytes(explicit.into_body(), 1024 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(explicit_json["tokens"], json!([1, 2, 3]));
    assert_eq!(explicit_json["count"], 3);
    assert_eq!(explicit_json["max_model_len"], 8192);
    assert_eq!(explicit_json["token_strs"], json!(["a", "b", "c"]));
    let hit = hits.lock().unwrap().last().unwrap().clone();
    assert_eq!(hit["model"], "Text-Chat");
    assert_eq!(hit["prompt"], "hello world");
    assert_eq!(hit["return_token_strs"], true);
    assert_eq!(hit["add_special_tokens"], false);

    // Omitting model selects the sole active text-capable model, not the concurrent TTS model.
    let omitted = call(
        &r,
        Method::POST,
        "/tokenize",
        Some(auth),
        Body::from(r#"{"prompt":"raw text"}"#),
    )
    .await;
    assert_eq!(omitted.status(), StatusCode::OK);
    assert_eq!(omitted.headers().get("x-chaldea-group").unwrap(), "llm-grp");
    assert_eq!(hits.lock().unwrap().last().unwrap()["model"], "Text-Chat");

    // The active alias prefers a text-capable active model.
    let alias = call(
        &r,
        Method::POST,
        "/tokenize",
        Some(auth),
        Body::from(
            r#"{"model":"active","messages":[{"role":"user","content":"hi"}],"max_tokens":8}"#,
        ),
    )
    .await;
    assert_eq!(alias.status(), StatusCode::OK);
    assert_eq!(alias.headers().get("x-chaldea-group").unwrap(), "llm-grp");
    let alias_hit = hits.lock().unwrap().last().unwrap().clone();
    assert_eq!(alias_hit["model"], "Text-Chat");
    assert_eq!(alias_hit["messages"][0]["content"], "hi");
    assert_eq!(alias_hit["max_tokens"], 8);

    // Unknown active model is still a standard 404 without touching the upstream.
    let before = hits.lock().unwrap().len();
    let unknown = call(
        &r,
        Method::POST,
        "/tokenize",
        Some(auth),
        Body::from(r#"{"model":"missing-model","prompt":"hi"}"#),
    )
    .await;
    assert_eq!(unknown.status(), StatusCode::NOT_FOUND);
    let unknown_json: Value = serde_json::from_slice(
        &axum::body::to_bytes(unknown.into_body(), 1024 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(unknown_json["error"]["code"], "model_not_found");
    assert_eq!(hits.lock().unwrap().len(), before);

    srv.abort();
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn tokenize_omitted_model_requires_a_unique_active_text_model() {
    async fn call(router: &Router, body: Body) -> Response {
        router
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/tokenize")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(body)
                    .unwrap(),
            )
            .await
            .unwrap()
    }

    let (app, dir) = make_test_app(
        "tokenize-auto",
        OpenAiRouterConfig {
            enabled: true,
            require_auth: false,
            ..OpenAiRouterConfig::default()
        },
    );
    let r = router(app.clone());

    let empty = call(&r, Body::from(r#"{"prompt":"hi"}"#)).await;
    assert_eq!(empty.status(), StatusCode::BAD_REQUEST);
    let empty_json: Value = serde_json::from_slice(
        &axum::body::to_bytes(empty.into_body(), 1024 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(empty_json["error"]["code"], "missing_model");
    assert!(
        empty_json["error"]["message"]
            .as_str()
            .unwrap()
            .contains("no active text-capable model")
    );

    // A TTS-only active set does not satisfy omitted-model text tokenization.
    let tts_only = Sample {
        cluster: "sparks".into(),
        at: 1_796_785_000_000,
        nodes: vec![SampleNode {
            name: "spark-0".into(),
            reachable: true,
            error: None,
            gpus: vec![],
            groups: vec![make_sample_group("tts-grp", "tts-1", "Qwen3-TTS", 0, 0)],
        }],
    };
    app.store.ingest(&tts_only);
    app.store.set_group_detail(
        "tts-grp",
        "tts-1",
        FlareDetail {
            url: "http://127.0.0.1:9".into(),
            model: ModelMetadata {
                id: "Qwen3-TTS".into(),
                modality: Some("text->audio".into()),
                input_modalities: vec!["text".into()],
                output_modalities: vec!["audio".into()],
                ..ModelMetadata::default()
            },
            ..FlareDetail::default()
        },
    );
    let tts = call(&r, Body::from(r#"{"prompt":"hi"}"#)).await;
    assert_eq!(tts.status(), StatusCode::BAD_REQUEST);
    let tts_json: Value = serde_json::from_slice(
        &axum::body::to_bytes(tts.into_body(), 1024 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(tts_json["error"]["code"], "missing_model");

    let two_text = Sample {
        cluster: "sparks".into(),
        at: 1_796_785_010_000,
        nodes: vec![SampleNode {
            name: "spark-0".into(),
            reachable: true,
            error: None,
            gpus: vec![],
            groups: vec![
                make_sample_group("llm-a", "a-1", "Text-A", 0, 0),
                make_sample_group("llm-b", "b-1", "Text-B", 0, 0),
            ],
        }],
    };
    app.store.ingest(&two_text);
    for (group, launch, model) in [("llm-a", "a-1", "Text-A"), ("llm-b", "b-1", "Text-B")] {
        app.store.set_group_detail(
            group,
            launch,
            FlareDetail {
                url: "http://127.0.0.1:9".into(),
                model: ModelMetadata {
                    id: model.into(),
                    ..ModelMetadata::default()
                },
                ..FlareDetail::default()
            },
        );
    }
    let ambiguous = call(&r, Body::from(r#"{"prompt":"hi"}"#)).await;
    assert_eq!(ambiguous.status(), StatusCode::BAD_REQUEST);
    let ambiguous_json: Value = serde_json::from_slice(
        &axum::body::to_bytes(ambiguous.into_body(), 1024 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(ambiguous_json["error"]["code"], "missing_model");
    let message = ambiguous_json["error"]["message"].as_str().unwrap();
    assert!(
        message.contains("multiple text-capable models are active"),
        "{message}"
    );
    assert!(
        message.contains("Text-A") && message.contains("Text-B"),
        "{message}"
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn tokenize_does_not_cold_start_dormant_hotswap_models() {
    async fn call(router: &Router, body: Body) -> Response {
        router
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/tokenize")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(body)
                    .unwrap(),
            )
            .await
            .unwrap()
    }

    let (app, dir) = make_test_app(
        "tokenize-hotswap",
        OpenAiRouterConfig {
            enabled: true,
            require_auth: false,
            hotswap: OpenAiHotswapConfig {
                enabled: true,
                allowed_groups: vec!["dormant-grp".into()],
                ..OpenAiHotswapConfig::default()
            },
            ..OpenAiRouterConfig::default()
        },
    );
    let r = router(app.clone());

    let dormant = call(&r, Body::from(r#"{"model":"dormant-grp","prompt":"hi"}"#)).await;
    assert_eq!(dormant.status(), StatusCode::SERVICE_UNAVAILABLE);
    let dormant_json: Value = serde_json::from_slice(
        &axum::body::to_bytes(dormant.into_body(), 1024 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(dormant_json["error"]["code"], "model_not_loaded");
    assert!(
        dormant_json["error"]["message"]
            .as_str()
            .unwrap()
            .contains("does not trigger cold hotswap")
    );

    let unknown = call(&r, Body::from(r#"{"model":"unknown-model","prompt":"hi"}"#)).await;
    assert_eq!(unknown.status(), StatusCode::NOT_FOUND);
    let unknown_json: Value = serde_json::from_slice(
        &axum::body::to_bytes(unknown.into_body(), 1024 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(unknown_json["error"]["code"], "model_not_found");

    let omitted = call(&r, Body::from(r#"{"prompt":"hi"}"#)).await;
    assert_eq!(omitted.status(), StatusCode::BAD_REQUEST);
    let omitted_json: Value = serde_json::from_slice(
        &axum::body::to_bytes(omitted.into_body(), 1024 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(omitted_json["error"]["code"], "missing_model");

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn standalone_idle_unload_sleep_action_sleeps_idle_group_with_auto_level() {
    use std::os::unix::fs::PermissionsExt;

    let dir = std::env::temp_dir().join(format!(
        "chaldea-idle-sleep-test-{}-{}",
        std::process::id(),
        now_millis()
    ));
    let state_dir = dir.join("state");
    std::fs::create_dir_all(&state_dir).unwrap();
    let cmd_log = dir.join("flare.log");
    let ls_json = serde_json::json!({
        "cluster": "sparks",
        "saved": [{ "name": "sleepy", "core": "/cores/a", "state": "running", "model": "Model-A", "url": "http://127.0.0.1:8001", "nodes": ["spark-0"] }],
        "nodes": [{ "name": "spark-0", "reachable": true, "groups": [{ "id": "l-a", "name": "sleepy", "rank": 0, "running": true, "sleeping": false, "uptime_seconds": 600, "model": "Model-A" }] }]
    })
    .to_string();
    let fake_flare = dir.join("fake-flare-sleep.sh");
    std::fs::write(
        &fake_flare,
        format!(
            "#!/usr/bin/env bash\nset -euo pipefail\necho \"$*\" >> '{}'\nif [[ \"$*\" == *\" ls\"* ]]; then\ncat <<'JSON'\n{ls_json}\nJSON\nfi\n",
            cmd_log.display()
        ),
    )
    .unwrap();
    let mut perms = std::fs::metadata(&fake_flare).unwrap().permissions();
    perms.set_mode(0o755);
    std::fs::set_permissions(&fake_flare, perms).unwrap();

    let cfg = Config {
        flare: fake_flare,
        openai: OpenAiRouterConfig {
            enabled: false,
            hotswap: OpenAiHotswapConfig {
                enabled: false,
                idle_unload_minutes: 15,
                idle_unload_action: crate::config::IdleUnloadAction::Sleep,
                idle_unload_sleep_level: crate::control::SleepLevel::Auto,
                ..OpenAiHotswapConfig::default()
            },
            ..OpenAiRouterConfig::default()
        },
        ..Config::default()
    };
    let flare = Flare::cli(cfg.flare.clone(), None, Vec::new());
    let store = Arc::new(Store::new());
    let keys = Keys::open(&dir).unwrap();
    let app = Arc::new(App::new(cfg, flare, store, keys, None, state_dir));
    app.store.ingest(&Sample {
        cluster: "sparks".into(),
        at: 2_000_000_000u64,
        nodes: vec![SampleNode {
            name: "spark-0".into(),
            reachable: true,
            error: None,
            gpus: vec![crate::flare::Gpu {
                index: 0,
                name: "NVIDIA GB10".into(),
                revision: "gb10".into(),
                memory_total: 1,
                memory_free: 1,
                utilization: None,
                memory_utilization: None,
                temperature: None,
                clock_mhz: None,
                group: Some("sleepy".into()),
                integrated: Some(true),
            }],
            groups: vec![make_sample_group("sleepy", "l-a", "Model-A", 0, 0)],
        }],
    });
    app.store.set_group_activity_age_for_test(
        "sleepy",
        Duration::from_secs(20 * 60),
        Duration::from_secs(20 * 60),
    );
    assert_eq!(
        idle_unload_tick(&app).await,
        IdleUnloadTickOutcome::Triggered("sleepy".into())
    );
    assert_eq!(app.openai.hotswap_counters().idle_unloads, 1);
    for _ in 0..40 {
        if app.control.running().is_none() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let log_text = std::fs::read_to_string(&cmd_log).unwrap_or_default();
    assert!(
        log_text.contains("sleep --level 2 --timeout 30 sleepy"),
        "expected auto sleep at level 2 in log: {log_text}"
    );
    assert!(
        !log_text.contains("stop sleepy"),
        "unexpected stop: {log_text}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}
