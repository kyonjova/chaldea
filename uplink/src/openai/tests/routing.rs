use super::*;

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
                agent: None,
            },
            SampleNode {
                name: "spark-2".into(),
                reachable: true,
                error: None,
                gpus: vec![],
                groups: vec![make_sample_group("glm-b", "glm-b-1", "GLM-5.3-Flash", 0, 0)],
                agent: None,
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
    assert_eq!(
        upstream_request_target("/openai", "/v1/chat/completions"),
        "/openai/v1/chat/completions"
    );
    assert_eq!(
        upstream_request_target("/openai", "/tokenize"),
        "/openai/tokenize"
    );
    assert_eq!(
        upstream_request_target("/openai/v1", "/tokenize"),
        "/openai/tokenize"
    );
    assert_eq!(upstream_request_target("/v1", "/tokenize"), "/tokenize");
    assert_eq!(
        upstream_request_target("/v1", "/v1/chat/completions"),
        "/v1/chat/completions"
    );
    assert_eq!(
        upstream_request_target("/proxy", "/proxyfoo/bar"),
        "/proxy/proxyfoo/bar"
    );
    assert_eq!(
        upstream_request_target("/proxy", "/proxy/bar"),
        "/proxy/bar"
    );
    assert_eq!(
        upstream_request_target("/proxy", "/proxy?x=1"),
        "/proxy?x=1"
    );
    assert_eq!(
        upstream_request_target("/proxy/", "/proxyfoo/bar?x=1"),
        "/proxy/proxyfoo/bar?x=1"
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
                agent: None,
            },
            SampleNode {
                name: "spark-1".into(),
                reachable: true,
                error: None,
                gpus: vec![],
                groups: vec![make_sample_group("live-b", "live-b-1", "Qwen-TP1", 2, 0)],
                agent: None,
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
                agent: None,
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
                agent: None,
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
                agent: None,
            },
            SampleNode {
                name: "spark-1".into(),
                reachable: true,
                error: None,
                gpus: vec![],
                groups: vec![stopped_omni],
                agent: None,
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
        launch: "a-replica-1".into(),
        url: "http://127.0.0.1:7777".into(),
        max_model_len: None,
        model_meta: None,
        load: 0,
        sleeping: false,
        source: "flare",
    };
    let rich = RouteTarget {
        model: "FLUX.2-klein".into(),
        group: "z-replica".into(),
        launch: "z-replica-1".into(),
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
        sleeping: false,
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
            agent: None,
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
            agent: None,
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
            agent: None,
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
            launch: "img-grp-1".into(),
            url: "http://127.0.0.1:7778".into(),
            max_model_len: Some(262_144),
            model_meta: Some(crate::prom::ModelMetadata {
                modality: Some("text->image".into()),
                input_modalities: vec!["text".into()],
                output_modalities: vec!["image".into()],
                ..Default::default()
            }),
            load: 0,
            sleeping: false,
            source: "flare",
        },
        RouteTarget {
            model: "Text-LLM-32B".into(),
            group: "llm-grp".into(),
            launch: "llm-grp-1".into(),
            url: "http://127.0.0.1:7777".into(),
            max_model_len: Some(65_536),
            model_meta: Some(crate::prom::ModelMetadata {
                modality: Some("text->text".into()),
                input_modalities: vec!["text".into()],
                output_modalities: vec!["text".into()],
                ..Default::default()
            }),
            load: 1,
            sleeping: false,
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
async fn strips_browser_origin_and_sec_fetch_headers_across_v1_endpoints() {
    let seen = Arc::new(Mutex::new(Vec::<(String, String)>::new()));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let seen_bg = seen.clone();
    let server = tokio::spawn(async move {
        for _ in 0..4 {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = vec![0u8; 8192];
            let n = sock.read(&mut buf).await.unwrap_or(0);
            let raw = String::from_utf8_lossy(&buf[..n]).into_owned();
            let first_line = raw.lines().next().unwrap_or("").to_owned();
            seen_bg.lock().unwrap().push((first_line, raw));
            let body = r#"{"id":"resp_1","object":"response","model":"Test-Model","choices":[]}"#;
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = sock.write_all(resp.as_bytes()).await;
        }
    });
    let upstream_url = format!("http://{addr}");

    let oa_cfg = OpenAiRouterConfig {
        enabled: true,
        require_auth: false,
        ..OpenAiRouterConfig::default()
    };
    let (app, dir) = make_test_app("strip-origin", oa_cfg);
    seed_serving_group(&app.store, "llm-grp", "Test-LLM", &upstream_url, 0, 0);
    // Also seed a TTS group pointing to the same mock upstream so `/v1/audio/speech` routes cleanly.
    let tts_launch = "tts-grp-20261208-0001";
    let sample = Sample {
        cluster: "sparks".into(),
        at: 1_796_785_001_000,
        nodes: vec![SampleNode {
            name: "spark-0".into(),
            reachable: true,
            error: None,
            gpus: vec![],
            groups: vec![
                make_sample_group("llm-grp", "llm-grp-20261208-0001", "Test-LLM", 0, 0),
                make_sample_group("tts-grp", tts_launch, "Test-TTS", 0, 0),
            ],
            agent: None,
        }],
    };
    app.store.ingest(&sample);
    app.store.set_group_detail(
        "tts-grp",
        tts_launch,
        FlareDetail {
            url: upstream_url.clone(),
            model: ModelMetadata {
                id: "Test-TTS".into(),
                modality: Some("text->audio".into()),
                input_modalities: vec!["text".into()],
                output_modalities: vec!["audio".into()],
                ..ModelMetadata::default()
            },
            ..FlareDetail::default()
        },
    );

    let app_router = router(app.clone());
    let cases = [
        (
            "/v1/chat/completions",
            r#"{"model":"Test-LLM","messages":[{"role":"user","content":"hi"}]}"#,
        ),
        ("/v1/responses", r#"{"model":"Test-LLM","input":"hi"}"#),
        (
            "/v1/messages",
            r#"{"model":"Test-LLM","max_tokens":16,"messages":[{"role":"user","content":"hi"}]}"#,
        ),
        (
            "/v1/audio/speech",
            r#"{"model":"Test-TTS","input":"hello","voice":"alloy"}"#,
        ),
    ];

    for (path, payload) in cases {
        let resp = app_router
            .clone()
            .oneshot(
                axum::http::Request::builder()
                    .method(Method::POST)
                    .uri(path)
                    .header(header::CONTENT_TYPE, "application/json")
                    .header("origin", "https://webui.example.com")
                    .header("sec-fetch-site", "cross-site")
                    .header("sec-fetch-mode", "cors")
                    .header("sec-fetch-dest", "empty")
                    .header("cache-control", "no-cache")
                    .header("anthropic-version", "2023-06-01")
                    .header("anthropic-beta", "prompt-caching-2024-07-31")
                    .body(Body::from(payload))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK, "endpoint {path} failed");
    }

    server.await.unwrap();
    let captured = seen.lock().unwrap();
    assert_eq!(captured.len(), 4);
    for (first_line, raw) in captured.iter() {
        let head = raw.split("\r\n\r\n").next().unwrap_or("");
        let lower = head.to_ascii_lowercase();
        for forbidden in [
            "\r\norigin:",
            "\r\nsec-fetch-site:",
            "\r\nsec-fetch-mode:",
            "\r\nsec-fetch-dest:",
        ] {
            assert!(
                !lower.contains(forbidden),
                "upstream request '{first_line}' leaked header {forbidden}: {head}"
            );
        }
        assert!(
            lower.contains("\r\ncache-control: no-cache"),
            "upstream request '{first_line}' dropped cache-control: {head}"
        );
        assert!(
            lower.contains("\r\nanthropic-version: 2023-06-01"),
            "upstream request '{first_line}' dropped anthropic-version: {head}"
        );
        assert!(
            lower.contains("\r\nanthropic-beta: prompt-caching-2024-07-31"),
            "upstream request '{first_line}' dropped anthropic-beta: {head}"
        );
    }

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn model_info_exposes_supports_video_input_without_video_generation_confusion() {
    let oa_cfg = OpenAiRouterConfig {
        enabled: true,
        require_auth: false,
        ..OpenAiRouterConfig::default()
    };
    let (app, dir) = make_test_app("video-input-info", oa_cfg);
    let sample = Sample {
        cluster: "sparks".into(),
        at: 1_796_785_002_000,
        nodes: vec![SampleNode {
            name: "spark-0".into(),
            reachable: true,
            error: None,
            gpus: vec![],
            groups: vec![
                make_sample_group("vlm-grp", "vlm-grp-1", "Qwen3-VL-32B", 0, 0),
                make_sample_group("vid-grp", "vid-grp-1", "LTX-2.3", 0, 0),
                make_sample_group("llm-grp", "llm-grp-1", "Text-LLM", 0, 0),
            ],
            agent: None,
        }],
    };
    app.store.ingest(&sample);
    app.store.set_group_detail(
        "vlm-grp",
        "vlm-grp-1",
        FlareDetail {
            url: "http://127.0.0.1:7777".into(),
            model: ModelMetadata {
                id: "Qwen3-VL-32B".into(),
                max_model_len: Some(131_072),
                modality: Some("text+image+video->text".into()),
                input_modalities: vec!["text".into(), "image".into(), "video".into()],
                output_modalities: vec!["text".into()],
                ..ModelMetadata::default()
            },
            ..FlareDetail::default()
        },
    );
    app.store.set_group_detail(
        "vid-grp",
        "vid-grp-1",
        FlareDetail {
            url: "http://127.0.0.1:7778".into(),
            model: ModelMetadata {
                id: "LTX-2.3".into(),
                modality: Some("text->video".into()),
                input_modalities: vec!["text".into()],
                output_modalities: vec!["video".into()],
                ..ModelMetadata::default()
            },
            ..FlareDetail::default()
        },
    );
    app.store.set_group_detail(
        "llm-grp",
        "llm-grp-1",
        FlareDetail {
            url: "http://127.0.0.1:7779".into(),
            model: ModelMetadata {
                id: "Text-LLM".into(),
                max_model_len: Some(65_536),
                modality: Some("text->text".into()),
                input_modalities: vec!["text".into()],
                output_modalities: vec!["text".into()],
                ..ModelMetadata::default()
            },
            ..FlareDetail::default()
        },
    );

    let resp = router(app)
        .oneshot(
            axum::http::Request::builder()
                .uri("/v1/model/info")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body: Value = serde_json::from_slice(
        &axum::body::to_bytes(resp.into_body(), 64 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    let entries = body["data"].as_array().unwrap();
    let find = |name: &str| {
        entries
            .iter()
            .find(|e| e["model_name"] == name)
            .expect("model entry")
    };

    let vlm = find("Qwen3-VL-32B");
    assert_eq!(vlm["model_info"]["mode"], "chat");
    assert_eq!(vlm["model_info"]["supports_vision"], true);
    assert_eq!(vlm["model_info"]["supports_video_input"], true);
    assert!(
        !vlm["model_info"]["supported_endpoints"]
            .as_array()
            .unwrap()
            .iter()
            .any(|e| e == "/v1/videos")
    );

    let vid = find("LTX-2.3");
    assert_eq!(vid["model_info"]["mode"], "video_generation");
    assert_eq!(vid["model_info"]["supports_video_input"], false);

    let llm = find("Text-LLM");
    assert_eq!(llm["model_info"]["mode"], "chat");
    assert_eq!(llm["model_info"]["supports_vision"], false);
    assert_eq!(llm["model_info"]["supports_video_input"], false);

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn encode_models_advertise_capabilities_and_route_rerank_endpoints() {
    let seen = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
    let seen_a = seen.clone();
    let seen_b = seen.clone();
    let upstream = Router::new()
        .route(
            "/v1/rerank",
            post(move || {
                let seen_a = seen_a.clone();
                async move {
                    seen_a.lock().unwrap().push("/v1/rerank".into());
                    Response::builder()
                        .status(StatusCode::OK)
                        .header(header::CONTENT_TYPE, "application/json")
                        .body(Body::from(
                            r#"{"results":[{"index":0,"relevance_score":0.97}]}"#,
                        ))
                        .unwrap()
                }
            }),
        )
        .route(
            "/rerank",
            post(move || {
                let seen_b = seen_b.clone();
                async move {
                    seen_b.lock().unwrap().push("/rerank".into());
                    Response::builder()
                        .status(StatusCode::OK)
                        .header(header::CONTENT_TYPE, "application/json")
                        .body(Body::from(
                            r#"{"results":[{"index":0,"relevance_score":0.97}]}"#,
                        ))
                        .unwrap()
                }
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let srv = tokio::spawn(async move {
        let _ = axum::serve(listener, upstream).await;
    });
    let mock_url = format!("http://{addr}");

    let (app, dir) = make_test_app(
        "encode-rt",
        OpenAiRouterConfig {
            enabled: true,
            require_auth: false,
            ..OpenAiRouterConfig::default()
        },
    );
    let sample = Sample {
        cluster: "sparks".into(),
        at: 1_796_785_002_000,
        nodes: vec![SampleNode {
            name: "spark-0".into(),
            reachable: true,
            error: None,
            gpus: vec![],
            groups: vec![
                make_sample_group("embed-grp", "embed-1", "BAAI/bge-m3", 0, 0),
                make_sample_group("rerank-grp", "rerank-1", "BAAI/bge-reranker-v2-m3", 0, 0),
            ],
            agent: None,
        }],
    };
    app.store.ingest(&sample);
    app.store.set_group_detail(
        "embed-grp",
        "embed-1",
        FlareDetail {
            url: mock_url.clone(),
            model: ModelMetadata {
                id: "BAAI/bge-m3".into(),
                max_model_len: Some(8192),
                embedding_dim: Some(1024),
                ..ModelMetadata::default()
            },
            ..FlareDetail::default()
        },
    );
    app.store.set_group_detail(
        "rerank-grp",
        "rerank-1",
        FlareDetail {
            url: mock_url,
            model: ModelMetadata {
                id: "BAAI/bge-reranker-v2-m3".into(),
                max_model_len: Some(8192),
                score_dim: Some(1),
                ..ModelMetadata::default()
            },
            ..FlareDetail::default()
        },
    );

    assert_eq!(upstream_request_target("/v1", "/rerank"), "/rerank");
    assert_eq!(
        upstream_request_target("/proxy/v1", "/rerank?top_n=3"),
        "/proxy/rerank?top_n=3"
    );
    assert_eq!(
        upstream_request_target("/proxy/v1", "/rerank"),
        "/proxy/rerank"
    );
    assert_eq!(
        upstream_request_target("/proxy/v1", "/rerank/"),
        "/proxy/rerank/"
    );
    assert_eq!(
        upstream_request_target("/proxy/v1", "/v1/rerank"),
        "/proxy/v1/rerank"
    );
    assert_eq!(
        upstream_request_target("/proxy/v1", "/v1/chat/completions"),
        "/proxy/v1/chat/completions"
    );
    assert_eq!(
        upstream_request_target("/proxy/v1", "/v1/chat/completions?stream=true"),
        "/proxy/v1/chat/completions?stream=true"
    );
    assert_eq!(
        upstream_request_target("/proxy/v1", "/v10/other"),
        "/proxy/v1/v10/other"
    );

    // 1. /v1/models emits flare.embedding_dim and flare.score_dim.
    let models_resp = router(app.clone())
        .oneshot(
            axum::http::Request::builder()
                .uri("/v1/models")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(models_resp.status(), StatusCode::OK);
    let models_body: Value = serde_json::from_slice(
        &axum::body::to_bytes(models_resp.into_body(), 64 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    let models = models_body["data"].as_array().unwrap();
    let emb_m = models.iter().find(|m| m["id"] == "BAAI/bge-m3").unwrap();
    assert_eq!(emb_m["flare"]["embedding_dim"], 1024);
    let rrk_m = models
        .iter()
        .find(|m| m["id"] == "BAAI/bge-reranker-v2-m3")
        .unwrap();
    assert_eq!(rrk_m["flare"]["score_dim"], 1);

    // 2. /v1/model/info advertises embedding / rerank modes and endpoints.
    let info_resp = router(app.clone())
        .oneshot(
            axum::http::Request::builder()
                .uri("/v1/model/info")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(info_resp.status(), StatusCode::OK);
    let info_body: Value = serde_json::from_slice(
        &axum::body::to_bytes(info_resp.into_body(), 64 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    let entries = info_body["data"].as_array().unwrap();
    let emb_info = entries
        .iter()
        .find(|e| e["model_name"] == "BAAI/bge-m3")
        .unwrap();
    assert_eq!(emb_info["model_info"]["mode"], "embedding");
    assert_eq!(emb_info["model_info"]["embedding_dim"], 1024);
    assert_eq!(emb_info["model_info"]["max_input_tokens"], 8192);
    assert_eq!(
        emb_info["model_info"]["supported_endpoints"],
        json!(["/v1/embeddings"])
    );
    let rrk_info = entries
        .iter()
        .find(|e| e["model_name"] == "BAAI/bge-reranker-v2-m3")
        .unwrap();
    assert_eq!(rrk_info["model_info"]["mode"], "rerank");
    assert_eq!(rrk_info["model_info"]["score_dim"], 1);
    assert_eq!(
        rrk_info["model_info"]["supported_endpoints"],
        json!(["/v1/rerank", "/rerank"])
    );

    // 3. Both POST /v1/rerank and POST /rerank forward cleanly to the owning group.
    for path in ["/v1/rerank", "/rerank"] {
        let resp = router(app.clone())
            .oneshot(
                axum::http::Request::builder()
                    .method("POST")
                    .uri(path)
                    .header("content-type", "application/json")
                    .body(Body::from(
                        r#"{"model":"BAAI/bge-reranker-v2-m3","query":"q","documents":["a","b"]}"#,
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK, "path={path}");
    }
    let captured = seen.lock().unwrap();
    assert_eq!(captured.as_slice(), &["/v1/rerank", "/rerank"]);

    srv.abort();
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn openai_router_dual_and_duplicate_credential_headers_fail_closed() {
    let (app, dir) = make_test_app(
        "auth-1384",
        OpenAiRouterConfig {
            enabled: true,
            require_auth: true,
            api_keys: vec!["sk-secret-key".into()],
            ..OpenAiRouterConfig::default()
        },
    );

    // Matching Authorization + x-api-key succeeds.
    let ok = router(app.clone())
        .oneshot(
            axum::http::Request::builder()
                .uri("/v1/models")
                .header("authorization", "Bearer sk-secret-key")
                .header("x-api-key", "sk-secret-key")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ok.status(), StatusCode::OK);

    // Mismatched Authorization + x-api-key fails closed with 401.
    let mismatch = router(app.clone())
        .oneshot(
            axum::http::Request::builder()
                .uri("/v1/models")
                .header("authorization", "Bearer sk-secret-key")
                .header("x-api-key", "sk-wrong")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(mismatch.status(), StatusCode::UNAUTHORIZED);

    // Malformed Authorization with valid x-api-key fails closed with 401.
    let bad_auth = router(app.clone())
        .oneshot(
            axum::http::Request::builder()
                .uri("/v1/models")
                .header("authorization", "Basic dXNlcjpwYXNz")
                .header("x-api-key", "sk-secret-key")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(bad_auth.status(), StatusCode::UNAUTHORIZED);

    // Duplicate conflicting x-api-key headers fail closed with 401.
    let dup_xkey = router(app.clone())
        .oneshot(
            axum::http::Request::builder()
                .uri("/v1/models")
                .header("x-api-key", "sk-secret-key")
                .header("x-api-key", "sk-other")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(dup_xkey.status(), StatusCode::UNAUTHORIZED);

    // Duplicate conflicting Authorization headers fail closed with 401.
    let dup_auth = router(app)
        .oneshot(
            axum::http::Request::builder()
                .uri("/v1/models")
                .header("authorization", "Bearer sk-secret-key")
                .header("authorization", "Bearer sk-other")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(dup_auth.status(), StatusCode::UNAUTHORIZED);

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn encode_and_rerank_route_active_alias_and_omitted_model_alongside_chat_llm() {
    let hits = Arc::new(std::sync::Mutex::new(Vec::<(String, String, String)>::new()));
    let mk_upstream =
        |tag: &'static str, hits: Arc<std::sync::Mutex<Vec<(String, String, String)>>>| {
            let handler = move |uri: axum::http::Uri, body: Bytes| {
                let hits = hits.clone();
                async move {
                    let parsed: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
                    let model = parsed
                        .get("model")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_owned();
                    hits.lock()
                        .unwrap()
                        .push((tag.to_owned(), uri.path().to_owned(), model));
                    Response::builder()
                        .status(StatusCode::OK)
                        .header(header::CONTENT_TYPE, "application/json")
                        .body(Body::from(format!(r#"{{"backend":"{tag}"}}"#)))
                        .unwrap()
                }
            };
            Router::new()
                .route("/v1/chat/completions", post(handler.clone()))
                .route("/v1/embeddings", post(handler.clone()))
                .route("/v1/embeddings/", post(handler.clone()))
                .route("/v1/rerank", post(handler.clone()))
                .route("/v1/rerank/", post(handler.clone()))
                .route("/rerank", post(handler.clone()))
                .route("/rerank/", post(handler))
        };

    let mut urls = Vec::new();
    let mut servers = Vec::new();
    for tag in ["chat", "embed", "rerank"] {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let app_srv = mk_upstream(tag, hits.clone());
        servers.push(tokio::spawn(async move {
            let _ = axum::serve(listener, app_srv).await;
        }));
        urls.push(format!("http://{addr}"));
    }

    let (app, dir) = make_test_app(
        "encode-alias-omitted",
        OpenAiRouterConfig {
            enabled: true,
            require_auth: false,
            active_model_alias: Some("active".into()),
            ..OpenAiRouterConfig::default()
        },
    );
    let sample = Sample {
        cluster: "sparks".into(),
        at: 1_796_785_003_000,
        nodes: vec![SampleNode {
            name: "spark-0".into(),
            reachable: true,
            error: None,
            gpus: vec![],
            groups: vec![
                make_sample_group("chat-grp", "chat-1", "Qwen3-32B", 0, 0),
                make_sample_group("embed-grp", "embed-1", "BAAI/bge-m3", 0, 0),
                make_sample_group("rerank-grp", "rerank-1", "BAAI/bge-reranker-v2-m3", 0, 0),
            ],
            agent: None,
        }],
    };
    app.store.ingest(&sample);
    app.store.set_group_detail(
        "chat-grp",
        "chat-1",
        FlareDetail {
            url: urls[0].clone(),
            model: ModelMetadata {
                id: "Qwen3-32B".into(),
                max_model_len: Some(65_536),
                ..ModelMetadata::default()
            },
            ..FlareDetail::default()
        },
    );
    app.store.set_group_detail(
        "embed-grp",
        "embed-1",
        FlareDetail {
            url: urls[1].clone(),
            model: ModelMetadata {
                id: "BAAI/bge-m3".into(),
                max_model_len: Some(8192),
                embedding_dim: Some(1024),
                ..ModelMetadata::default()
            },
            ..FlareDetail::default()
        },
    );
    app.store.set_group_detail(
        "rerank-grp",
        "rerank-1",
        FlareDetail {
            url: urls[2].clone(),
            model: ModelMetadata {
                id: "BAAI/bge-reranker-v2-m3".into(),
                max_model_len: Some(8192),
                score_dim: Some(1),
                ..ModelMetadata::default()
            },
            ..FlareDetail::default()
        },
    );

    let r = router(app);
    let cases = [
        // Active model alias picks capability-matching backend (never the chat LLM for embed/rerank).
        (
            "/v1/chat/completions",
            r#"{"model":"active","messages":[{"role":"user","content":"hi"}]}"#,
            "chat",
            "Qwen3-32B",
        ),
        (
            "/v1/embeddings",
            r#"{"model":"active","input":"hello"}"#,
            "embed",
            "BAAI/bge-m3",
        ),
        (
            "/v1/rerank",
            r#"{"model":"active","query":"q","documents":["a"]}"#,
            "rerank",
            "BAAI/bge-reranker-v2-m3",
        ),
        (
            "/rerank",
            r#"{"model":"active","query":"q","documents":["a"]}"#,
            "rerank",
            "BAAI/bge-reranker-v2-m3",
        ),
        // Omitted `model` resolves by capability and injects the served model ID into the body.
        (
            "/v1/embeddings",
            r#"{"input":"hello without model"}"#,
            "embed",
            "BAAI/bge-m3",
        ),
        (
            "/v1/rerank",
            r#"{"query":"q","documents":["a","b"]}"#,
            "rerank",
            "BAAI/bge-reranker-v2-m3",
        ),
        (
            "/rerank",
            r#"{"query":"q","documents":["a","b"]}"#,
            "rerank",
            "BAAI/bge-reranker-v2-m3",
        ),
        // Trailing-slash encode/rerank paths classify identically instead of falling through to Chat.
        (
            "/v1/rerank/",
            r#"{"query":"q","documents":["a","b"]}"#,
            "rerank",
            "BAAI/bge-reranker-v2-m3",
        ),
        (
            "/v1/rerank/",
            r#"{"model":"active","query":"q","documents":["a"]}"#,
            "rerank",
            "BAAI/bge-reranker-v2-m3",
        ),
        (
            "/rerank/",
            r#"{"query":"q","documents":["a","b"]}"#,
            "rerank",
            "BAAI/bge-reranker-v2-m3",
        ),
        (
            "/v1/embeddings/",
            r#"{"input":"hello trailing slash"}"#,
            "embed",
            "BAAI/bge-m3",
        ),
    ];

    for (path, payload, expected_backend, expected_model) in cases {
        hits.lock().unwrap().clear();
        let resp = r
            .clone()
            .oneshot(
                axum::http::Request::builder()
                    .method(Method::POST)
                    .uri(path)
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(payload))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            resp.status(),
            StatusCode::OK,
            "path={path} payload={payload}"
        );
        let captured = hits.lock().unwrap().clone();
        assert_eq!(
            captured,
            vec![(
                expected_backend.to_owned(),
                path.to_owned(),
                expected_model.to_owned()
            )],
            "path={path} payload={payload}"
        );
    }

    // Omitted `model` on chat still requires an explicit model (400 missing_model).
    let chat_no_model = r
        .oneshot(
            axum::http::Request::builder()
                .method(Method::POST)
                .uri("/v1/chat/completions")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    r#"{"messages":[{"role":"user","content":"hi"}]}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(chat_no_model.status(), StatusCode::BAD_REQUEST);

    for s in servers {
        s.abort();
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn proxy_strips_connection_nominated_hop_by_hop_headers_on_request_and_response() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let seen_req_headers = Arc::new(std::sync::Mutex::new(String::new()));
    let seen_bg = seen_req_headers.clone();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let srv = tokio::spawn(async move {
        let Ok((mut sock, _)) = listener.accept().await else {
            return;
        };
        let mut buf = vec![0u8; 4096];
        let n = sock.read(&mut buf).await.unwrap_or(0);
        *seen_bg.lock().unwrap() = String::from_utf8_lossy(&buf[..n]).into_owned();
        let body = r#"{"id":"ok"}"#;
        let resp = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: x-upstream-hop, keep-alive\r\nX-Upstream-Hop: secret-hop\r\nX-Keep-Me: preserved\r\nContent-Length: {}\r\n\r\n{}",
            body.len(),
            body
        );
        let _ = sock.write_all(resp.as_bytes()).await;
    });

    let (app, dir) = make_test_app(
        "hop-by-hop",
        OpenAiRouterConfig {
            enabled: true,
            require_auth: false,
            ..OpenAiRouterConfig::default()
        },
    );
    app.store.ingest(&Sample {
        cluster: "sparks".into(),
        at: 1_796_785_004_000,
        nodes: vec![SampleNode {
            name: "spark-0".into(),
            reachable: true,
            error: None,
            gpus: vec![],
            groups: vec![make_sample_group("chat-grp", "chat-1", "Qwen3-32B", 0, 0)],
            agent: None,
        }],
    });
    app.store.set_group_detail(
        "chat-grp",
        "chat-1",
        FlareDetail {
            url: format!("http://{addr}"),
            model: ModelMetadata {
                id: "Qwen3-32B".into(),
                ..ModelMetadata::default()
            },
            ..FlareDetail::default()
        },
    );

    let resp = router(app)
        .oneshot(
            axum::http::Request::builder()
                .method(Method::POST)
                .uri("/v1/chat/completions")
                .header(header::CONTENT_TYPE, "application/json")
                .header(header::CONNECTION, "x-client-hop")
                .header("x-client-hop", "should-not-forward")
                .header("x-client-end-to-end", "keep-me")
                .body(Body::from(
                    r#"{"model":"Qwen3-32B","messages":[{"role":"user","content":"hi"}]}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert!(
        resp.headers().get("x-upstream-hop").is_none(),
        "Connection-nominated response header must be stripped"
    );
    assert_eq!(
        resp.headers()
            .get("x-keep-me")
            .and_then(|v| v.to_str().ok()),
        Some("preserved")
    );

    let raw_req = seen_req_headers.lock().unwrap().to_ascii_lowercase();
    assert!(
        !raw_req.contains("x-client-hop"),
        "Connection-nominated request header must be stripped: {raw_req}"
    );
    assert!(
        raw_req.contains("x-client-end-to-end: keep-me"),
        "End-to-end request header must be preserved: {raw_req}"
    );

    srv.abort();
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn blocks_helios_control_and_internal_endpoints_with_404_before_upstream_hotswap_or_wake() {
    let upstream_hits = Arc::new(AtomicUsize::new(0));
    let hits_bg = upstream_hits.clone();
    let upstream = Router::new().fallback(move || {
        let hits_bg = hits_bg.clone();
        async move {
            hits_bg.fetch_add(1, Ordering::SeqCst);
            (StatusCode::OK, r#"{"unexpected":true}"#)
        }
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let srv = tokio::spawn(async move {
        let _ = axum::serve(listener, upstream).await;
    });

    let (app, dir) = make_test_app(
        "block-helios-control",
        OpenAiRouterConfig {
            enabled: true,
            require_auth: false,
            active_model_alias: Some("active".into()),
            hotswap: OpenAiHotswapConfig {
                enabled: true,
                wake_sleeping_groups: true,
                ..OpenAiHotswapConfig::default()
            },
            ..OpenAiRouterConfig::default()
        },
    );

    // Seed a sleeping group AND a live model named "sleep" so we prove neither wake nor upstream
    // routing is triggered by blocked paths while `/v1/models/sleep` remains allowed.
    let mut sleeping_grp = make_sample_group("sleep-grp", "sleep-1", "sleep", 0, 0);
    sleeping_grp.sleeping = true;
    app.store.ingest(&Sample {
        cluster: "sparks".into(),
        at: 1_796_785_100_000,
        nodes: vec![SampleNode {
            name: "spark-0".into(),
            reachable: true,
            error: None,
            gpus: vec![],
            groups: vec![sleeping_grp],
            agent: None,
        }],
    });
    app.store.set_group_detail(
        "sleep-grp",
        "sleep-1",
        FlareDetail {
            url: format!("http://{addr}"),
            sleeping: true,
            model: ModelMetadata {
                id: "sleep".into(),
                ..ModelMetadata::default()
            },
            ..FlareDetail::default()
        },
    );

    let r = router(app.clone());
    let blocked_cases = [
        (
            Method::POST,
            "/v1/cache/capacity",
            r#"{"model":"sleep","pages":64}"#,
        ),
        (Method::GET, "/v1/cache/capacity", ""),
        (Method::PUT, "/v1/cache/capacity", r#"{"pages":64}"#),
        (Method::DELETE, "/v1/cache/reset", ""),
        (Method::POST, "/v1/cache/reset", r#"{"model":"sleep"}"#),
        (Method::POST, "/v1/sleep", r#"{"model":"sleep"}"#),
        (Method::GET, "/v1/sleep", ""),
        (Method::POST, "/v1/wake_up", r#"{"model":"sleep"}"#),
        (Method::GET, "/v1/is_sleeping", ""),
        (Method::GET, "/v1/worker", ""),
        (Method::POST, "/v1/cache%2fcapacity", r#"{"model":"sleep"}"#),
        (Method::GET, "/v1/cache%2Fcapacity", ""),
        (Method::POST, "/v1/%73leep", r#"{"model":"sleep"}"#),
        (Method::POST, "//v1//cache//reset", r#"{"model":"sleep"}"#),
        (Method::POST, "/V1/WAKE_UP/", r#"{"model":"active"}"#),
        // Traversal and backslash obfuscations targeting blocked Helios paths.
        (Method::POST, "/v1/x/../sleep", r#"{"model":"sleep"}"#),
        (Method::PUT, "/v1/../v1/cache/reset", r#"{"model":"sleep"}"#),
        (
            Method::POST,
            "/v1/x/%2e%2e/cache/capacity",
            r#"{"model":"sleep"}"#,
        ),
        (Method::GET, "/v1/models/../sleep", ""),
        (Method::DELETE, "/x/../v1/worker", ""),
        (Method::POST, "/v1/cache/../foo", r#"{"model":"sleep"}"#),
        (Method::POST, "/v1%5csleep", r#"{"model":"sleep"}"#),
    ];

    for (method, path, payload) in blocked_cases {
        let mut builder = axum::http::Request::builder()
            .method(method.clone())
            .uri(path);
        if !payload.is_empty() {
            builder = builder.header(header::CONTENT_TYPE, "application/json");
        }
        let resp = r
            .clone()
            .oneshot(builder.body(Body::from(payload)).unwrap())
            .await
            .unwrap();
        assert_eq!(
            resp.status(),
            StatusCode::NOT_FOUND,
            "expected 404 for {method} {path}"
        );
        let body_bytes = resp.into_body().collect().await.unwrap().to_bytes();
        let err: Value = serde_json::from_slice(&body_bytes).unwrap();
        assert_eq!(
            err["error"]["type"], "invalid_request_error",
            "{method} {path}"
        );
        assert_eq!(err["error"]["code"], "not_found", "{method} {path}");
    }

    // Non-blocked traversal, backslash, and control-character paths return 400 invalid_path
    // before routing/hotswap/wake/upstream.
    let invalid_path_cases = [
        (
            Method::POST,
            "/v1/chat/../completions",
            r#"{"model":"sleep","messages":[]}"#,
        ),
        (
            Method::POST,
            "/v1/x/%00/y",
            r#"{"model":"sleep","messages":[]}"#,
        ),
        (
            Method::POST,
            "/v1/chat%5ccompletions",
            r#"{"model":"sleep","messages":[]}"#,
        ),
        (
            Method::POST,
            "/v1/x/%2e%2e/completions",
            r#"{"model":"sleep","messages":[]}"#,
        ),
        (Method::GET, "/v1/models/%7f", ""),
        (Method::POST, "/v1/x/%ZZ/y", r#"{"model":"sleep"}"#),
    ];
    for (method, path, payload) in invalid_path_cases {
        let mut builder = axum::http::Request::builder()
            .method(method.clone())
            .uri(path);
        if !payload.is_empty() {
            builder = builder.header(header::CONTENT_TYPE, "application/json");
        }
        let resp = r
            .clone()
            .oneshot(builder.body(Body::from(payload)).unwrap())
            .await
            .unwrap();
        assert_eq!(
            resp.status(),
            StatusCode::BAD_REQUEST,
            "expected 400 for {method} {path}"
        );
        let body_bytes = resp.into_body().collect().await.unwrap().to_bytes();
        let err: Value = serde_json::from_slice(&body_bytes).unwrap();
        assert_eq!(
            err["error"]["type"], "invalid_request_error",
            "{method} {path}"
        );
        assert_eq!(err["error"]["code"], "invalid_path", "{method} {path}");
    }

    assert_eq!(
        upstream_hits.load(Ordering::SeqCst),
        0,
        "blocked and invalid paths must never contact upstream"
    );
    let hc = app.openai.hotswap_counters();
    assert_eq!(hc.wakes_succeeded + hc.wakes_failed, 0);
    assert_eq!(hc.succeeded + hc.failed + hc.rejected, 0);

    // Non-blocked lookalike `/v1/models/sleep` still succeeds.
    let model_resp = r
        .oneshot(
            axum::http::Request::builder()
                .method(Method::GET)
                .uri("/v1/models/sleep")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(model_resp.status(), StatusCode::OK);

    // With `require_auth: true`, blocked paths (including traversals and PUT/DELETE) return 404
    // BEFORE authentication (never 401) and trigger zero upstream/wake/hotswap activity.
    let (auth_app, auth_dir) = make_test_app(
        "block-helios-control-auth",
        OpenAiRouterConfig {
            enabled: true,
            require_auth: true,
            api_keys: vec!["sk-secret-key".into()],
            hotswap: OpenAiHotswapConfig {
                enabled: true,
                wake_sleeping_groups: true,
                ..OpenAiHotswapConfig::default()
            },
            ..OpenAiRouterConfig::default()
        },
    );
    let mut auth_sleeping = make_sample_group("sleep-grp", "sleep-1", "sleep", 0, 0);
    auth_sleeping.sleeping = true;
    auth_app.store.ingest(&Sample {
        cluster: "sparks".into(),
        at: 1_796_785_100_000,
        nodes: vec![SampleNode {
            name: "spark-0".into(),
            reachable: true,
            error: None,
            gpus: vec![],
            groups: vec![auth_sleeping],
            agent: None,
        }],
    });
    auth_app.store.set_group_detail(
        "sleep-grp",
        "sleep-1",
        FlareDetail {
            url: format!("http://{addr}"),
            sleeping: true,
            model: ModelMetadata {
                id: "sleep".into(),
                ..ModelMetadata::default()
            },
            ..FlareDetail::default()
        },
    );
    let auth_r = router(auth_app.clone());
    for (method, path) in [
        (Method::POST, "/v1/x/../sleep"),
        (Method::PUT, "/v1/../v1/cache/reset"),
        (Method::POST, "/v1/x/%2e%2e/cache/capacity"),
        (Method::GET, "/v1/models/../sleep"),
        (Method::DELETE, "/x/../v1/worker"),
        (Method::POST, "/v1/cache/../foo"),
        (Method::POST, "/v1%5csleep"),
    ] {
        let resp = auth_r
            .clone()
            .oneshot(
                axum::http::Request::builder()
                    .method(method.clone())
                    .uri(path)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            resp.status(),
            StatusCode::NOT_FOUND,
            "expected 404 (not 401) for unauthenticated {method} {path}"
        );
    }
    assert_eq!(upstream_hits.load(Ordering::SeqCst), 0);
    let auth_hc = auth_app.openai.hotswap_counters();
    assert_eq!(auth_hc.wakes_succeeded + auth_hc.wakes_failed, 0);
    assert_eq!(auth_hc.succeeded + auth_hc.failed + auth_hc.rejected, 0);

    srv.abort();
    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_dir_all(&auth_dir);
}

#[tokio::test]
async fn routes_audio_transcriptions_translations_distinguishes_asr_from_chat_and_propagates_preview_images()
 {
    let hits: Arc<Mutex<Vec<(String, String, String)>>> = Arc::new(Mutex::new(Vec::new()));
    let spawn_backend = |tag: &'static str| {
        let hits = hits.clone();
        async move {
            let h1 = hits.clone();
            let h2 = hits.clone();
            let h3 = hits.clone();
            let h4 = hits.clone();
            let app = Router::new()
                .route(
                    "/v1/chat/completions",
                    post(move |body: String| {
                        let h1 = h1.clone();
                        async move {
                            let parsed: Value = serde_json::from_str(&body).unwrap();
                            let model = parsed["model"].as_str().unwrap_or("").to_owned();
                            h1.lock().unwrap().push((
                                tag.to_owned(),
                                "/v1/chat/completions".to_owned(),
                                model.clone(),
                            ));
                            (
                                StatusCode::OK,
                                [(header::CONTENT_TYPE, "application/json")],
                                json!({"backend": tag, "model": model}).to_string(),
                            )
                        }
                    }),
                )
                .route(
                    "/v1/audio/transcriptions",
                    post(move |headers: HeaderMap, body: Bytes| {
                        let h2 = h2.clone();
                        async move {
                            let boundary = headers
                                .get(header::CONTENT_TYPE)
                                .and_then(|v| v.to_str().ok())
                                .and_then(extract_multipart_boundary)
                                .expect("multipart boundary");
                            let scan = scan_multipart_model_fields(&body, &boundary).unwrap();
                            let model = scan.model.unwrap_or_default();
                            let raw_str = String::from_utf8_lossy(&body);
                            h2.lock().unwrap().push((
                                tag.to_owned(),
                                "/v1/audio/transcriptions".to_owned(),
                                model.clone(),
                            ));
                            if raw_str.contains("name=\"stream\"\r\n\r\ntrue") {
                                let chunks = stream::iter(vec![
                                    Ok::<_, std::io::Error>(Bytes::from(
                                        "event: transcript.text.delta\ndata: {\"delta\":\"hello \"}\n\n",
                                    )),
                                    Ok(Bytes::from(format!(
                                        "event: transcript.text.done\ndata: {{\"text\":\"hello world\",\"model\":\"{model}\"}}\n\n"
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
                                    json!({"text": "hello", "backend": tag, "model": model})
                                        .to_string(),
                                )
                                    .into_response()
                            }
                        }
                    }),
                )
                .route(
                    "/v1/audio/translations",
                    post(move |headers: HeaderMap, body: Bytes| {
                        let h3 = h3.clone();
                        async move {
                            let boundary = headers
                                .get(header::CONTENT_TYPE)
                                .and_then(|v| v.to_str().ok())
                                .and_then(extract_multipart_boundary)
                                .expect("multipart boundary");
                            let scan = scan_multipart_model_fields(&body, &boundary).unwrap();
                            let model = scan.model.unwrap_or_default();
                            h3.lock().unwrap().push((
                                tag.to_owned(),
                                "/v1/audio/translations".to_owned(),
                                model.clone(),
                            ));
                            let chunks = stream::iter(vec![
                                Ok::<_, std::io::Error>(Bytes::from(
                                    "event: transcript.text.delta\ndata: {\"delta\":\"translated\"}\n\n",
                                )),
                            ]);
                            Response::builder()
                                .status(StatusCode::OK)
                                .header(header::CONTENT_TYPE, "text/event-stream")
                                .body(Body::from_stream(chunks))
                                .unwrap()
                        }
                    }),
                )
                .route(
                    "/v1/images/generations",
                    post(move |body: String| {
                        let h4 = h4.clone();
                        async move {
                            let parsed: Value = serde_json::from_str(&body).unwrap();
                            let model = parsed["model"].as_str().unwrap_or("").to_owned();
                            h4.lock().unwrap().push((
                                tag.to_owned(),
                                "/v1/images/generations".to_owned(),
                                model.clone(),
                            ));
                            let chunks = stream::iter(vec![
                                Ok::<_, std::io::Error>(Bytes::from(
                                    "event: image_generation.partial_image\ndata: {\"partial_image_index\":0,\"b64_json\":\"AA==\"}\n\n",
                                )),
                                Ok(Bytes::from(
                                    "event: image_generation.completed\ndata: {\"b64_json\":\"AQ==\"}\n\n",
                                )),
                            ]);
                            Response::builder()
                                .status(StatusCode::OK)
                                .header(header::CONTENT_TYPE, "text/event-stream")
                                .body(Body::from_stream(chunks))
                                .unwrap()
                        }
                    }),
                );
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let srv = tokio::spawn(async move {
                let _ = axum::serve(listener, app).await;
            });
            (format!("http://{addr}"), srv)
        }
    };

    let (asr_url, asr_srv) = spawn_backend("asr").await;
    let (chat_url, chat_srv) = spawn_backend("chat").await;
    let (img_url, img_srv) = spawn_backend("img").await;

    let (app, dir) = make_test_app(
        "asr-audio-routing",
        OpenAiRouterConfig {
            enabled: true,
            require_auth: false,
            active_model_alias: Some("active".into()),
            ..OpenAiRouterConfig::default()
        },
    );

    // Seed dedicated ASR (load 0, lowest alphabetically so naive text routing would pick it!),
    // chat LLM (load 1), and preview-capable image diffusion core.
    app.store.ingest(&Sample {
        cluster: "sparks".into(),
        at: 1_796_785_200_000,
        nodes: vec![
            SampleNode {
                name: "spark-0".into(),
                reachable: true,
                error: None,
                gpus: vec![],
                groups: vec![make_sample_group(
                    "aaa-asr",
                    "asr-1",
                    "Fun-ASR-Nano-2512",
                    0,
                    0,
                )],
                agent: None,
            },
            SampleNode {
                name: "spark-1".into(),
                reachable: true,
                error: None,
                gpus: vec![],
                groups: vec![make_sample_group("zzz-chat", "chat-1", "Qwen3-32B", 1, 0)],
                agent: None,
            },
            SampleNode {
                name: "spark-2".into(),
                reachable: true,
                error: None,
                gpus: vec![],
                groups: vec![make_sample_group("flux-img", "img-1", "FLUX.2-klein", 0, 0)],
                agent: None,
            },
        ],
    });
    app.store.set_group_detail(
        "aaa-asr",
        "asr-1",
        FlareDetail {
            url: asr_url.clone(),
            model: ModelMetadata {
                id: "Fun-ASR-Nano-2512".into(),
                max_model_len: Some(4096),
                modality: Some("audio->text".into()),
                input_modalities: vec!["audio".into()],
                output_modalities: vec!["text".into()],
                ..ModelMetadata::default()
            },
            ..FlareDetail::default()
        },
    );
    app.store.set_group_detail(
        "zzz-chat",
        "chat-1",
        FlareDetail {
            url: chat_url.clone(),
            model: ModelMetadata {
                id: "Qwen3-32B".into(),
                max_model_len: Some(131_072),
                modality: Some("text->text".into()),
                input_modalities: vec!["text".into()],
                output_modalities: vec!["text".into()],
                ..ModelMetadata::default()
            },
            ..FlareDetail::default()
        },
    );
    app.store.set_group_detail(
        "flux-img",
        "img-1",
        FlareDetail {
            url: img_url.clone(),
            model: ModelMetadata {
                id: "FLUX.2-klein".into(),
                modality: Some("text->image".into()),
                input_modalities: vec!["text".into()],
                output_modalities: vec!["image".into()],
                resolutions: vec!["1024x1024".into()],
                default_resolution: Some("1024x1024".into()),
                preview_images: Some(true),
                ..ModelMetadata::default()
            },
            ..FlareDetail::default()
        },
    );

    let r = router(app.clone());

    // 1. `/v1/models` propagates `flare.preview_images`, and `/v1/model/info` classifies ASR properly.
    let models_resp = r
        .clone()
        .oneshot(
            axum::http::Request::builder()
                .uri("/v1/models")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let models_json: Value =
        serde_json::from_slice(&models_resp.into_body().collect().await.unwrap().to_bytes())
            .unwrap();
    let flux_entry = models_json["data"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["id"] == "FLUX.2-klein")
        .unwrap();
    assert_eq!(flux_entry["flare"]["preview_images"], true);
    let active_entry = models_json["data"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["id"] == "active")
        .unwrap();
    assert_eq!(active_entry["chaldea"]["active_target"], "Qwen3-32B");

    let info_resp = r
        .clone()
        .oneshot(
            axum::http::Request::builder()
                .uri("/v1/model/info")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let info_json: Value =
        serde_json::from_slice(&info_resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
    let asr_info = info_json["data"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["model_name"] == "Fun-ASR-Nano-2512")
        .unwrap();
    assert_eq!(asr_info["model_info"]["mode"], "audio_transcription");
    assert_eq!(asr_info["model_info"]["supports_audio_input"], true);
    assert_eq!(
        asr_info["model_info"]["supported_endpoints"],
        json!(["/v1/audio/transcriptions", "/v1/audio/translations"])
    );

    // 2. `active` alias on `/v1/chat/completions` routes to Qwen3-32B, NEVER dedicated ASR.
    hits.lock().unwrap().clear();
    let chat_resp = r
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
    assert_eq!(chat_resp.status(), StatusCode::OK);
    assert_eq!(
        hits.lock().unwrap().clone(),
        vec![(
            "chat".to_owned(),
            "/v1/chat/completions".to_owned(),
            "Qwen3-32B".to_owned()
        )]
    );

    // 3. Omitted-model multipart `/v1/audio/transcriptions` with SSE streaming routes to ASR
    //    and injects the served ASR model ID.
    let boundary = "----chaldeaAsrBoundary";
    let mp_omitted = format!(
        "--{boundary}\r\n\
         Content-Disposition: form-data; name=\"file\"; filename=\"clip.wav\"\r\n\
         Content-Type: audio/wav\r\n\r\nRIFFDATA\r\n\
         --{boundary}\r\n\
         Content-Disposition: form-data; name=\"stream\"\r\n\r\ntrue\r\n\
         --{boundary}--\r\n"
    );
    hits.lock().unwrap().clear();
    let asr_resp = r
        .clone()
        .oneshot(
            axum::http::Request::builder()
                .method(Method::POST)
                .uri("/v1/audio/transcriptions")
                .header(
                    header::CONTENT_TYPE,
                    format!("multipart/form-data; boundary={boundary}"),
                )
                .body(Body::from(mp_omitted))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(asr_resp.status(), StatusCode::OK);
    assert_eq!(
        asr_resp
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok()),
        Some("text/event-stream")
    );
    let asr_sse =
        String::from_utf8_lossy(&asr_resp.into_body().collect().await.unwrap().to_bytes())
            .into_owned();
    assert!(asr_sse.contains("transcript.text.delta"), "{asr_sse}");
    assert!(asr_sse.contains("Fun-ASR-Nano-2512"), "{asr_sse}");
    assert_eq!(
        hits.lock().unwrap().clone(),
        vec![(
            "asr".to_owned(),
            "/v1/audio/transcriptions".to_owned(),
            "Fun-ASR-Nano-2512".to_owned()
        )]
    );

    // 4. `active` alias multipart `/v1/audio/translations` routes to ASR with SSE passthrough.
    let mp_active = format!(
        "--{boundary}\r\n\
         Content-Disposition: form-data; name=\"model\"\r\n\r\nactive\r\n\
         --{boundary}\r\n\
         Content-Disposition: form-data; name=\"file\"; filename=\"clip.wav\"\r\n\
         Content-Type: audio/wav\r\n\r\nRIFFDATA\r\n\
         --{boundary}--\r\n"
    );
    hits.lock().unwrap().clear();
    let trans_resp = r
        .clone()
        .oneshot(
            axum::http::Request::builder()
                .method(Method::POST)
                .uri("/v1/audio/translations")
                .header(
                    header::CONTENT_TYPE,
                    format!("multipart/form-data; boundary={boundary}"),
                )
                .body(Body::from(mp_active))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(trans_resp.status(), StatusCode::OK);
    assert_eq!(
        trans_resp
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok()),
        Some("text/event-stream")
    );
    assert_eq!(
        hits.lock().unwrap().clone(),
        vec![(
            "asr".to_owned(),
            "/v1/audio/translations".to_owned(),
            "Fun-ASR-Nano-2512".to_owned()
        )]
    );

    // 5. `/v1/images/generations` with `partial_images` SSE passes through cleanly.
    hits.lock().unwrap().clear();
    let img_resp = r
        .clone()
        .oneshot(
            axum::http::Request::builder()
                .method(Method::POST)
                .uri("/v1/images/generations")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    r#"{"model":"FLUX.2-klein","prompt":"aurora","stream":true,"partial_images":1}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(img_resp.status(), StatusCode::OK);
    let img_sse =
        String::from_utf8_lossy(&img_resp.into_body().collect().await.unwrap().to_bytes())
            .into_owned();
    assert!(
        img_sse.contains("image_generation.partial_image"),
        "{img_sse}"
    );
    assert!(img_sse.contains("image_generation.completed"), "{img_sse}");

    // 6. Hybrid multimodal (`text+image+audio->text`, e.g. Gemma 4 E2B) serves BOTH chat AND ASR.
    let (hybrid_url, hybrid_srv) = spawn_backend("hybrid").await;
    let (app2, dir2) = make_test_app(
        "hybrid-audio-routing",
        OpenAiRouterConfig {
            enabled: true,
            require_auth: false,
            active_model_alias: Some("active".into()),
            ..OpenAiRouterConfig::default()
        },
    );
    app2.store.ingest(&Sample {
        cluster: "sparks".into(),
        at: 1_796_785_300_000,
        nodes: vec![SampleNode {
            name: "spark-0".into(),
            reachable: true,
            error: None,
            gpus: vec![],
            groups: vec![make_sample_group("gemma4", "gemma4-1", "Gemma-4-E2B", 0, 0)],
            agent: None,
        }],
    });
    app2.store.set_group_detail(
        "gemma4",
        "gemma4-1",
        FlareDetail {
            url: hybrid_url,
            model: ModelMetadata {
                id: "Gemma-4-E2B".into(),
                max_model_len: Some(131_072),
                modality: Some("text+image+audio->text".into()),
                input_modalities: vec!["text".into(), "image".into(), "audio".into()],
                output_modalities: vec!["text".into()],
                ..ModelMetadata::default()
            },
            ..FlareDetail::default()
        },
    );
    let r2 = router(app2);
    hits.lock().unwrap().clear();
    let h_chat = r2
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
    assert_eq!(h_chat.status(), StatusCode::OK);
    let mp_hybrid = format!(
        "--{boundary}\r\n\
         Content-Disposition: form-data; name=\"file\"; filename=\"clip.wav\"\r\n\
         Content-Type: audio/wav\r\n\r\nRIFFDATA\r\n\
         --{boundary}--\r\n"
    );
    let h_asr = r2
        .oneshot(
            axum::http::Request::builder()
                .method(Method::POST)
                .uri("/v1/audio/transcriptions")
                .header(
                    header::CONTENT_TYPE,
                    format!("multipart/form-data; boundary={boundary}"),
                )
                .body(Body::from(mp_hybrid))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(h_asr.status(), StatusCode::OK);
    assert_eq!(
        hits.lock().unwrap().clone(),
        vec![
            (
                "hybrid".to_owned(),
                "/v1/chat/completions".to_owned(),
                "Gemma-4-E2B".to_owned()
            ),
            (
                "hybrid".to_owned(),
                "/v1/audio/transcriptions".to_owned(),
                "Gemma-4-E2B".to_owned()
            ),
        ]
    );

    asr_srv.abort();
    chat_srv.abort();
    img_srv.abort();
    hybrid_srv.abort();
    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_dir_all(&dir2);
}

#[tokio::test]
async fn dormant_asr_hotswap_on_omitted_model_audio_transcriptions() {
    use std::os::unix::fs::PermissionsExt;

    let seen_model: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
    let sm = seen_model.clone();
    let upstream = Router::new().route(
        "/v1/audio/transcriptions",
        post(move |headers: HeaderMap, body: Bytes| {
            let sm = sm.clone();
            async move {
                let boundary = headers
                    .get(header::CONTENT_TYPE)
                    .and_then(|v| v.to_str().ok())
                    .and_then(extract_multipart_boundary)
                    .expect("multipart boundary");
                let scan = scan_multipart_model_fields(&body, &boundary).unwrap();
                let model = scan.model.unwrap_or_default();
                *sm.lock().unwrap() = Some(model.clone());
                (
                    StatusCode::OK,
                    [(header::CONTENT_TYPE, "application/json")],
                    json!({"text": "hotswapped transcription", "model": model}).to_string(),
                )
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let srv = tokio::spawn(async move {
        let _ = axum::serve(listener, upstream).await;
    });

    let dir = std::env::temp_dir().join(format!(
        "chaldea-openai-asr-hotswap-{}-{}",
        std::process::id(),
        now_millis()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();

    let flare_script = dir.join("fake-flare.sh");
    let ls_json = json!({
        "cluster": "sparks",
        "saved": [
            {
                "name": "asr-grp",
                "core": "spark-0:/cores/asr/model.safetensors",
                "state": "stopped",
                "model": "Fun-ASR-Nano-2512",
                "url": format!("http://{addr}"),
                "nodes": ["spark-0"],
                "gpus": []
            }
        ],
        "nodes": [
            { "name": "spark-0", "reachable": true, "groups": [] }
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
if [[ "${{1:-}}" == "orbit" && "${{2:-}}" == "run" ]]; then
  sleep 0.1
  echo "group asr-run-1 started; once loaded, rank zero on spark-0 serves http://{addr}" >&2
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

    let mut config = Config {
        flare: flare_script,
        orbit_backend: crate::config::OrbitBackend::Cli,
        openai: OpenAiRouterConfig {
            enabled: true,
            require_auth: false,
            hotswap: OpenAiHotswapConfig {
                enabled: true,
                allowed_groups: vec!["asr-grp".into()],
                swap_timeout_seconds: 15,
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

    // Seed `asr-grp` once so `known_group_models` records its `audio->text` capability metadata,
    // then clear running groups so `asr-grp` is dormant.
    app.store.ingest(&Sample {
        cluster: "sparks".into(),
        at: 1_796_786_000_000,
        nodes: vec![SampleNode {
            name: "spark-0".into(),
            reachable: true,
            error: None,
            gpus: vec![],
            groups: vec![make_sample_group(
                "asr-grp",
                "asr-seed",
                "Fun-ASR-Nano-2512",
                0,
                0,
            )],
            agent: None,
        }],
    });
    app.store.set_group_detail(
        "asr-grp",
        "asr-seed",
        FlareDetail {
            url: format!("http://{addr}"),
            model: ModelMetadata {
                id: "Fun-ASR-Nano-2512".into(),
                modality: Some("audio->text".into()),
                input_modalities: vec!["audio".into()],
                output_modalities: vec!["text".into()],
                ..ModelMetadata::default()
            },
            ..FlareDetail::default()
        },
    );
    app.store.ingest(&Sample {
        cluster: "sparks".into(),
        at: 1_796_786_010_000,
        nodes: vec![SampleNode {
            name: "spark-0".into(),
            reachable: true,
            error: None,
            gpus: vec![],
            groups: vec![],
            agent: None,
        }],
    });

    // Bring `asr-run-1` live shortly after the hotswap starts.
    let app_ingest = app.clone();
    let ingest_task = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(200)).await;
        app_ingest.store.ingest(&Sample {
            cluster: "sparks".into(),
            at: 1_796_786_020_000,
            nodes: vec![SampleNode {
                name: "spark-0".into(),
                reachable: true,
                error: None,
                gpus: vec![],
                groups: vec![make_sample_group(
                    "asr-grp",
                    "asr-run-1",
                    "Fun-ASR-Nano-2512",
                    0,
                    0,
                )],
                agent: None,
            }],
        });
    });

    let boundary = "----chaldeaAsrHotswapBoundary";
    let mp_omitted = format!(
        "--{boundary}\r\n\
         Content-Disposition: form-data; name=\"file\"; filename=\"clip.wav\"\r\n\
         Content-Type: audio/wav\r\n\r\nRIFFDATA\r\n\
         --{boundary}--\r\n"
    );
    let resp = router(app.clone())
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/audio/transcriptions")
                .header(
                    header::CONTENT_TYPE,
                    format!("multipart/form-data; boundary={boundary}"),
                )
                .body(Body::from(mp_omitted))
                .unwrap(),
        )
        .await
        .unwrap();
    ingest_task.await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body: Value =
        serde_json::from_slice(&resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(body["text"], "hotswapped transcription");
    assert_eq!(body["model"], "Fun-ASR-Nano-2512");
    assert_eq!(
        seen_model.lock().unwrap().as_deref(),
        Some("Fun-ASR-Nano-2512")
    );
    assert_eq!(app.openai.hotswap_counters().succeeded, 1);

    srv.abort();
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn responses_and_tokenize_exclude_dedicated_asr_and_route_to_legacy_empty_modality_cores() {
    let hits: Arc<Mutex<Vec<(String, String)>>> = Arc::new(Mutex::new(Vec::new()));
    let spawn_backend = |tag: &'static str| {
        let hits = hits.clone();
        async move {
            let h1 = hits.clone();
            let h2 = hits.clone();
            let h3 = hits.clone();
            let app = Router::new()
                .route(
                    "/v1/responses",
                    post(move |body: String| {
                        let h1 = h1.clone();
                        async move {
                            let parsed: Value = serde_json::from_str(&body).unwrap();
                            let model = parsed["model"].as_str().unwrap_or("").to_owned();
                            h1.lock()
                                .unwrap()
                                .push((tag.to_owned(), format!("POST /v1/responses:{model}")));
                            (
                                StatusCode::OK,
                                [(header::CONTENT_TYPE, "application/json")],
                                json!({"id": format!("resp_{tag}"), "model": model}).to_string(),
                            )
                        }
                    }),
                )
                .route(
                    "/v1/responses/{id}",
                    get(move |AxumPath(id): AxumPath<String>| {
                        let h2 = h2.clone();
                        async move {
                            h2.lock()
                                .unwrap()
                                .push((tag.to_owned(), format!("GET /v1/responses/{id}")));
                            (
                                StatusCode::OK,
                                [(header::CONTENT_TYPE, "application/json")],
                                json!({"id": id, "backend": tag}).to_string(),
                            )
                        }
                    }),
                )
                .route(
                    "/tokenize",
                    post(move |body: String| {
                        let h3 = h3.clone();
                        async move {
                            let parsed: Value = serde_json::from_str(&body).unwrap();
                            let model = parsed["model"].as_str().unwrap_or("").to_owned();
                            h3.lock()
                                .unwrap()
                                .push((tag.to_owned(), format!("POST /tokenize:{model}")));
                            (
                                StatusCode::OK,
                                [(header::CONTENT_TYPE, "application/json")],
                                json!({"tokens": [1, 2, 3], "model": model}).to_string(),
                            )
                        }
                    }),
                );
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let srv = tokio::spawn(async move {
                let _ = axum::serve(listener, app).await;
            });
            (format!("http://{addr}"), srv)
        }
    };

    let (asr_url, asr_srv) = spawn_backend("asr").await;
    let (legacy_url, legacy_srv) = spawn_backend("legacy").await;

    let (app, dir) = make_test_app(
        "asr-excludes-responses-tokenize",
        OpenAiRouterConfig {
            enabled: true,
            require_auth: false,
            active_model_alias: Some("active".into()),
            ..OpenAiRouterConfig::default()
        },
    );

    // 1. Only dedicated ASR (`audio->text`) is active: omitted-model `/tokenize` rejects with 400
    //    and unrecorded `GET /v1/responses/{id}` rejects with 404 (never falls back to ASR).
    app.store.ingest(&Sample {
        cluster: "sparks".into(),
        at: 1_796_787_000_000,
        nodes: vec![SampleNode {
            name: "spark-0".into(),
            reachable: true,
            error: None,
            gpus: vec![],
            groups: vec![make_sample_group(
                "aaa-asr",
                "asr-1",
                "Fun-ASR-Nano-2512",
                0,
                0,
            )],
            agent: None,
        }],
    });
    app.store.set_group_detail(
        "aaa-asr",
        "asr-1",
        FlareDetail {
            url: asr_url.clone(),
            model: ModelMetadata {
                id: "Fun-ASR-Nano-2512".into(),
                max_model_len: Some(4096),
                modality: Some("audio->text".into()),
                input_modalities: vec!["audio".into()],
                output_modalities: vec!["text".into()],
                ..ModelMetadata::default()
            },
            ..FlareDetail::default()
        },
    );

    let r = router(app.clone());
    let tok_asr_only = r
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/tokenize")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(r#"{"prompt":"hello"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(tok_asr_only.status(), StatusCode::BAD_REQUEST);

    let get_resp_asr_only = r
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/v1/responses/resp_orphan")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(get_resp_asr_only.status(), StatusCode::NOT_FOUND);
    assert!(
        hits.lock().unwrap().is_empty(),
        "dedicated ASR must never receive /tokenize or /v1/responses fallback"
    );

    // 2. Add a legacy empty-modality LLM core (higher load + alphabetically later than ASR):
    //    `/v1/responses` (POST `active` and GET fallback) and `/tokenize` (omitted & `active`)
    //    must route exclusively to the legacy empty-modality core and NEVER to ASR.
    app.store.ingest(&Sample {
        cluster: "sparks".into(),
        at: 1_796_787_100_000,
        nodes: vec![
            SampleNode {
                name: "spark-0".into(),
                reachable: true,
                error: None,
                gpus: vec![],
                groups: vec![make_sample_group(
                    "aaa-asr",
                    "asr-1",
                    "Fun-ASR-Nano-2512",
                    0,
                    0,
                )],
                agent: None,
            },
            SampleNode {
                name: "spark-1".into(),
                reachable: true,
                error: None,
                gpus: vec![],
                groups: vec![make_sample_group(
                    "zzz-legacy",
                    "legacy-1",
                    "Legacy-LLM-70B",
                    2,
                    0,
                )],
                agent: None,
            },
        ],
    });
    app.store.set_group_detail(
        "aaa-asr",
        "asr-1",
        FlareDetail {
            url: asr_url,
            model: ModelMetadata {
                id: "Fun-ASR-Nano-2512".into(),
                max_model_len: Some(4096),
                modality: Some("audio->text".into()),
                input_modalities: vec!["audio".into()],
                output_modalities: vec!["text".into()],
                ..ModelMetadata::default()
            },
            ..FlareDetail::default()
        },
    );
    app.store.set_group_detail(
        "zzz-legacy",
        "legacy-1",
        FlareDetail {
            url: legacy_url,
            model: ModelMetadata {
                id: "Legacy-LLM-70B".into(),
                max_model_len: Some(131_072),
                ..ModelMetadata::default()
            },
            ..FlareDetail::default()
        },
    );

    let post_resp = r
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/responses")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(r#"{"model":"active","input":"hi"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(post_resp.status(), StatusCode::OK);

    let get_resp = r
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/v1/responses/resp_unrecorded")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(get_resp.status(), StatusCode::OK);

    let tok_omitted = r
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/tokenize")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(r#"{"prompt":"hello"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(tok_omitted.status(), StatusCode::OK);

    let tok_active = r
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/tokenize")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(r#"{"model":"active","prompt":"hello"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(tok_active.status(), StatusCode::OK);

    assert_eq!(
        hits.lock().unwrap().clone(),
        vec![
            (
                "legacy".to_owned(),
                "POST /v1/responses:Legacy-LLM-70B".to_owned()
            ),
            (
                "legacy".to_owned(),
                "GET /v1/responses/resp_unrecorded".to_owned()
            ),
            (
                "legacy".to_owned(),
                "POST /tokenize:Legacy-LLM-70B".to_owned()
            ),
            (
                "legacy".to_owned(),
                "POST /tokenize:Legacy-LLM-70B".to_owned()
            ),
        ]
    );

    asr_srv.abort();
    legacy_srv.abort();
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn upstream_response_header_timeout_returns_504_and_releases_inflight_guard() {
    use tokio::net::TcpListener;
    use tokio::sync::Notify;

    let accepted = Arc::new(Notify::new());
    let accepted_bg = accepted.clone();
    let release = Arc::new(Notify::new());
    let release_bg = release.clone();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let stalled_srv = tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                break;
            };
            let accepted = accepted_bg.clone();
            let release = release_bg.clone();
            tokio::spawn(async move {
                let mut sink = [0u8; 1024];
                let _ = stream.read(&mut sink).await;
                accepted.notify_waiters();
                release.notified().await;
            });
        }
    });

    let (app, dir) = make_test_app(
        "http-header-timeout",
        OpenAiRouterConfig {
            enabled: true,
            require_auth: false,
            ..OpenAiRouterConfig::default()
        },
    );
    app.openai
        .set_response_header_timeout_override_for_test(Some(Duration::from_millis(120)));
    seed_serving_group(
        &app.store,
        "slow-grp",
        "Slow-LLM",
        &format!("http://{addr}"),
        0,
        0,
    );
    let r = router(app.clone());

    // 1. POST /v1/chat/completions times out waiting for response headers with 504 and drops guard.
    let err_before = app.openai.counters().2;
    let resp = r
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/chat/completions")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(r#"{"model":"Slow-LLM","messages":[]}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::GATEWAY_TIMEOUT);
    let body: Value = serde_json::from_slice(
        &axum::body::to_bytes(resp.into_body(), 64 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(body["error"]["code"], "upstream_timeout");
    assert_eq!(app.openai.counters().2, err_before + 1);
    assert_eq!(app.openai.inflight_count("slow-grp"), 0);
    assert_eq!(app.openai.in_flight_activity().0, 0);

    // 2. GET /v1/responses/{id} (`send_upstream_http` path) also returns 504 and releases guard.
    let resp2 = r
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/v1/responses/resp_timeout_1")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp2.status(), StatusCode::GATEWAY_TIMEOUT);
    let body2: Value = serde_json::from_slice(
        &axum::body::to_bytes(resp2.into_body(), 64 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(body2["error"]["code"], "upstream_timeout");
    assert_eq!(app.openai.inflight_count("slow-grp"), 0);
    assert_eq!(app.openai.in_flight_activity().0, 0);

    release.notify_waiters();
    stalled_srv.abort();
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn upstream_malformed_status_line_and_101_upgrade_return_502_without_leaking_peer_data() {
    use tokio::net::TcpListener;

    let raw_responses: Vec<&'static [u8]> = vec![
        b"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nX-Peer-Secret: leaked\r\n\r\nraw-upgrade-payload",
        b"GARBAGE-PROTOCOL\r\nX-Peer-Secret: leaked\r\n\r\nleaked-body",
        b"HTTP/2 200 OK\r\nX-Peer-Secret: leaked\r\n\r\nleaked-body",
        b"HTTP/1.1 2000 OK\r\nX-Peer-Secret: leaked\r\n\r\nleaked-body",
        b"HTTP/1.1 200OK\r\nX-Peer-Secret: leaked\r\n\r\nleaked-body",
    ];

    let idx = Arc::new(AtomicUsize::new(0));
    let idx_bg = idx.clone();
    let responses_bg = raw_responses.clone();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let srv = tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let i = idx_bg.fetch_add(1, Ordering::Relaxed);
            let payload = responses_bg[i % responses_bg.len()];
            tokio::spawn(async move {
                let mut sink = [0u8; 1024];
                let _ = stream.read(&mut sink).await;
                let _ = stream.write_all(payload).await;
                let _ = stream.shutdown().await;
            });
        }
    });

    let (app, dir) = make_test_app(
        "http-strict-status",
        OpenAiRouterConfig {
            enabled: true,
            require_auth: false,
            ..OpenAiRouterConfig::default()
        },
    );
    seed_serving_group(
        &app.store,
        "bad-proto-grp",
        "Bad-Proto",
        &format!("http://{addr}"),
        0,
        0,
    );
    let r = router(app.clone());

    for case_idx in 0..raw_responses.len() {
        let err_before = app.openai.counters().2;
        let resp = r
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/v1/chat/completions")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(r#"{"model":"Bad-Proto","messages":[]}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            resp.status(),
            StatusCode::BAD_GATEWAY,
            "case {case_idx} must return 502"
        );
        assert!(
            resp.headers().get("x-peer-secret").is_none(),
            "case {case_idx} must not forward peer headers"
        );
        assert!(
            resp.headers().get(header::UPGRADE).is_none(),
            "case {case_idx} must not forward Upgrade header"
        );
        let bytes = axum::body::to_bytes(resp.into_body(), 64 * 1024)
            .await
            .unwrap();
        let text = String::from_utf8_lossy(&bytes);
        assert!(!text.contains("leaked-body"), "case {case_idx}: {text}");
        assert!(
            !text.contains("raw-upgrade-payload"),
            "case {case_idx}: {text}"
        );
        let parsed: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(
            parsed["error"]["code"], "upstream_protocol_error",
            "case {case_idx}: {parsed}"
        );
        assert_eq!(app.openai.counters().2, err_before + 1);
        assert_eq!(app.openai.inflight_count("bad-proto-grp"), 0);
    }

    srv.abort();
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn chunked_upstream_consumes_valid_trailers_and_rejects_oversized_or_truncated_trailers() {
    use tokio::net::TcpListener;

    let oversized_trailer = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nTransfer-Encoding: chunked\r\n\r\n\
         2\r\n{{}}\r\n0\r\nX-Huge: {}\r\n\r\n",
        "a".repeat(20 * 1024)
    );
    let cases: Vec<Vec<u8>> = vec![
        // 0: Valid streaming chunked response with HTTP trailers.
        b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\n\r\n\
          a\r\ndata: ok\n\n\r\n0\r\nX-Trailer-Digest: sha256=abc\r\nX-Second: 1\r\n\r\n"
            .to_vec(),
        // 1: Valid buffered JSON response on /v1/responses with HTTP trailers.
        b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nTransfer-Encoding: chunked\r\n\r\n\
          19\r\n{\"id\":\"resp_tr_1\",\"ok\":1}\r\n0\r\nX-Trailer: done\r\n\r\n"
            .to_vec(),
        // 2: Streaming chunked response with oversized (> 16 KiB) trailer fails cleanly.
        oversized_trailer.into_bytes(),
        // 3: Streaming chunked response ending after `0\r\n` without terminating `\r\n` fails cleanly.
        b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\n\r\n\
          5\r\nhello\r\n0\r\n"
            .to_vec(),
    ];

    let idx = Arc::new(AtomicUsize::new(0));
    let idx_bg = idx.clone();
    let cases_bg = cases.clone();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let srv = tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let i = idx_bg.fetch_add(1, Ordering::Relaxed);
            let payload = cases_bg[i].clone();
            tokio::spawn(async move {
                let mut sink = [0u8; 2048];
                let _ = stream.read(&mut sink).await;
                let _ = stream.write_all(&payload).await;
                let _ = stream.shutdown().await;
            });
        }
    });

    let (app, dir) = make_test_app(
        "chunked-trailers",
        OpenAiRouterConfig {
            enabled: true,
            require_auth: false,
            ..OpenAiRouterConfig::default()
        },
    );
    seed_serving_group(
        &app.store,
        "tr-grp",
        "Trailer-LLM",
        &format!("http://{addr}"),
        0,
        0,
    );
    let r = router(app.clone());

    // Case 0: streaming with valid trailers succeeds and leaves zero errors.
    let resp0 = r
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/chat/completions")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(r#"{"model":"Trailer-LLM","stream":true}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp0.status(), StatusCode::OK);
    let bytes0 = resp0.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(bytes0.as_ref(), b"data: ok\n\n");
    assert_eq!(app.openai.counters().2, 0);

    // Case 1: buffered JSON `/v1/responses` with valid trailers succeeds and records affinity ID.
    let resp1 = r
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/responses")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(r#"{"model":"Trailer-LLM","input":"hi"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp1.status(), StatusCode::OK);
    let bytes1 = resp1.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(bytes1.as_ref(), br#"{"id":"resp_tr_1","ok":1}"#);
    assert!(app.openai.responses.lookup("resp_tr_1").is_some());
    assert_eq!(app.openai.counters().2, 0);

    // Case 2: oversized (> 16 KiB) chunked trailer errors out the stream and increments errors_total.
    let resp2 = r
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/chat/completions")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(r#"{"model":"Trailer-LLM","stream":true}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert!(resp2.into_body().collect().await.is_err());
    assert_eq!(app.openai.counters().2, 1);

    // Case 3: truncated chunked trailer (missing final CRLF) errors out and increments errors_total.
    let resp3 = r
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/chat/completions")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(r#"{"model":"Trailer-LLM","stream":true}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert!(resp3.into_body().collect().await.is_err());
    assert_eq!(app.openai.counters().2, 2);

    srv.abort();
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn http_proxy_preserves_logical_orbit_host_header_and_rejects_duplicate_ct_and_empty_multipart()
 {
    use tokio::net::TcpListener;

    let seen_hosts: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let seen_hosts_bg = seen_hosts.clone();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let srv = tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let seen = seen_hosts_bg.clone();
            tokio::spawn(async move {
                let mut buf = vec![0u8; 4096];
                let n = stream.read(&mut buf).await.unwrap_or(0);
                let head = String::from_utf8_lossy(&buf[..n]);
                for line in head.split("\r\n") {
                    if let Some((k, v)) = line.split_once(':')
                        && k.trim().eq_ignore_ascii_case("host")
                    {
                        seen.lock().unwrap().push(v.trim().to_owned());
                    }
                }
                let body = r#"{"id":"cmpl-1","choices":[]}"#;
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = stream.write_all(resp.as_bytes()).await;
            });
        }
    });

    // Write a temporary orbit.toml mapping logical node name `spark-2` -> `127.0.0.1`.
    let id = NEXT_TEST_DIR.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!(
        "chaldea-openai-logical-host-{}-{id}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let orbit_toml = dir.join("orbit.toml");
    std::fs::write(
        &orbit_toml,
        "[[node]]\nname = \"spark-2\"\naddress = \"127.0.0.1:9000\"\n",
    )
    .unwrap();

    let mut keys = Keys::open(&dir).unwrap();
    let _ = keys.create("admin").unwrap();
    let state_dir = dir.join("state");
    std::fs::create_dir_all(&state_dir).unwrap();
    let cfg = Config {
        flare: std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fake-flare"),
        orbit_config: Some(orbit_toml),
        openai: OpenAiRouterConfig {
            enabled: true,
            require_auth: false,
            ..OpenAiRouterConfig::default()
        },
        ..Config::default()
    };
    let store = Arc::new(Store::new());
    let flare = Flare::cli(cfg.flare.clone(), None, Vec::new());
    let app = Arc::new(App::new(cfg, flare, store, keys, None, state_dir));

    seed_serving_group(
        &app.store,
        "orbit-grp",
        "Orbit-LLM",
        &format!("http://spark-2:{}", addr.port()),
        0,
        0,
    );
    let r = router(app.clone());

    // 1. TCP connects to 127.0.0.1:<port> while HTTP Host header preserves logical `spark-2:<port>`.
    let ok_resp = r
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/chat/completions")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(r#"{"model":"Orbit-LLM","messages":[]}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ok_resp.status(), StatusCode::OK);
    let expected_host = format!("spark-2:{}", addr.port());
    assert_eq!(seen_hosts.lock().unwrap().clone(), vec![expected_host]);

    // 2. Duplicate Content-Type headers are rejected with 400 across HTTP routes without hitting upstream.
    let hits_before = seen_hosts.lock().unwrap().len();
    for (method, uri, body) in [
        (
            Method::POST,
            "/v1/chat/completions",
            r#"{"model":"Orbit-LLM","messages":[]}"#,
        ),
        (
            Method::POST,
            "/v1/responses",
            r#"{"model":"Orbit-LLM","input":"hi"}"#,
        ),
        (Method::GET, "/v1/videos", ""),
        (Method::GET, "/v1/audio/voices", ""),
    ] {
        let dup = r
            .clone()
            .oneshot(
                Request::builder()
                    .method(method)
                    .uri(uri)
                    .header(header::CONTENT_TYPE, "application/json")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(body))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(dup.status(), StatusCode::BAD_REQUEST, "uri={uri}");
        let j: Value = serde_json::from_slice(
            &axum::body::to_bytes(dup.into_body(), 64 * 1024)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(j["error"]["code"], "invalid_content_type", "uri={uri}");
    }

    // 3. Empty multipart body fails closed with 400 invalid_multipart instead of forwarding.
    let empty_mp = r
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/images/edits")
                .header(header::CONTENT_TYPE, "multipart/form-data; boundary=EMPTY")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(empty_mp.status(), StatusCode::BAD_REQUEST);
    let emp_json: Value = serde_json::from_slice(
        &axum::body::to_bytes(empty_mp.into_body(), 64 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(emp_json["error"]["code"], "invalid_multipart");

    assert_eq!(
        seen_hosts.lock().unwrap().len(),
        hits_before,
        "rejected requests must never hit upstream"
    );

    srv.abort();
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn http_failover_reserves_next_replica_inflight_guard_and_releases_on_completion() {
    use tokio::net::TcpListener;
    use tokio::sync::Notify;

    // Bind and immediately drop a TCP listener to obtain a guaranteed connect-refused port for replica 0.
    let dead_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dead_addr = dead_listener.local_addr().unwrap();
    drop(dead_listener);

    let live_entered = Arc::new(Notify::new());
    let live_entered_bg = live_entered.clone();
    let live_release = Arc::new(Notify::new());
    let live_release_bg = live_release.clone();
    let live_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let live_addr = live_listener.local_addr().unwrap();
    let live_srv = tokio::spawn(async move {
        if let Ok((mut stream, _)) = live_listener.accept().await {
            let mut sink = [0u8; 2048];
            let _ = stream.read(&mut sink).await;
            live_entered_bg.notify_waiters();
            live_release_bg.notified().await;
            let body = r#"{"id":"cmpl-failover","choices":[]}"#;
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = stream.write_all(resp.as_bytes()).await;
        }
    });

    let (app, dir) = make_test_app(
        "http-failover-guard",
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
            groups: vec![
                // Replica 0 has lower reported load so it is ranked first and fails connect.
                make_sample_group("rep-dead", "l-dead", "Failover-LLM", 0, 0),
                make_sample_group("rep-live", "l-live", "Failover-LLM", 1, 0),
            ],
            agent: None,
        }],
    };
    app.store.ingest(&sample);
    app.store.set_group_detail(
        "rep-dead",
        "l-dead",
        FlareDetail {
            url: format!("http://{dead_addr}"),
            model: ModelMetadata {
                id: "Failover-LLM".into(),
                ..ModelMetadata::default()
            },
            ..FlareDetail::default()
        },
    );
    app.store.set_group_detail(
        "rep-live",
        "l-live",
        FlareDetail {
            url: format!("http://{live_addr}"),
            model: ModelMetadata {
                id: "Failover-LLM".into(),
                ..ModelMetadata::default()
            },
            ..FlareDetail::default()
        },
    );

    let r = router(app.clone());
    let req_task = tokio::spawn(async move {
        r.oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/chat/completions")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(r#"{"model":"Failover-LLM","messages":[]}"#))
                .unwrap(),
        )
        .await
        .unwrap()
    });

    tokio::time::timeout(Duration::from_secs(3), live_entered.notified())
        .await
        .expect("failover must reach rep-live");
    assert_eq!(app.openai.inflight_count("rep-dead"), 0);
    assert_eq!(app.openai.inflight_count("rep-live"), 1);
    assert_eq!(app.openai.in_flight_activity().0, 1);

    live_release.notify_waiters();
    let resp = req_task.await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(resp.headers().get("x-chaldea-group").unwrap(), "rep-live");
    let _ = resp.into_body().collect().await.unwrap();

    assert_eq!(app.openai.inflight_count("rep-dead"), 0);
    assert_eq!(app.openai.inflight_count("rep-live"), 0);
    assert_eq!(app.openai.in_flight_activity().0, 0);

    live_srv.abort();
    let _ = std::fs::remove_dir_all(&dir);
}
