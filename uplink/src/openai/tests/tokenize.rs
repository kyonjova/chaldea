use super::*;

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
            agent: None,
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
            agent: None,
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
            agent: None,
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

    // `/v1/tokenize` applies the exact same no-cold-hotswap policy as `/tokenize`.
    let v1_dormant = r
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/tokenize")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(r#"{"model":"dormant-grp","prompt":"hi"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(v1_dormant.status(), StatusCode::SERVICE_UNAVAILABLE);
    let v1_dormant_json: Value = serde_json::from_slice(
        &axum::body::to_bytes(v1_dormant.into_body(), 1024 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(v1_dormant_json["error"]["code"], "model_not_loaded");

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn v1_tokenize_rewrites_upstream_path_to_root_tokenize_and_matches_tokenize_routing() {
    use tokio::net::TcpListener;

    // Verify path-rewriting helper across plain, /v1, and reverse-proxy base paths.
    assert_eq!(upstream_request_target("", "/v1/tokenize"), "/tokenize");
    assert_eq!(upstream_request_target("", "/v1/tokenize/"), "/tokenize");
    assert_eq!(
        upstream_request_target("", "/v1/tokenize?foo=1"),
        "/tokenize?foo=1"
    );
    assert_eq!(upstream_request_target("/v1", "/v1/tokenize"), "/tokenize");
    assert_eq!(
        upstream_request_target("/openai/v1", "/v1/tokenize?x=2"),
        "/openai/tokenize?x=2"
    );
    assert_eq!(
        upstream_request_target("/openai", "/v1/tokenize"),
        "/openai/tokenize"
    );

    let seen_paths: Arc<Mutex<Vec<(String, Value)>>> = Arc::new(Mutex::new(Vec::new()));
    let seen_bg = seen_paths.clone();
    let mock = Router::new().route(
        "/tokenize",
        post(move |uri: axum::http::Uri, body: Bytes| {
            let seen = seen_bg.clone();
            async move {
                let parsed: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
                seen.lock().unwrap().push((uri.to_string(), parsed));
                Response::builder()
                    .status(StatusCode::OK)
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(
                        json!({"tokens": [4, 5], "count": 2}).to_string(),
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
        "v1-tokenize",
        OpenAiRouterConfig {
            enabled: true,
            require_auth: false,
            active_model_alias: Some("active".into()),
            ..OpenAiRouterConfig::default()
        },
    );
    seed_serving_group(
        &app.store,
        "llm-grp",
        "Text-Chat",
        &format!("http://{addr}"),
        0,
        0,
    );
    let r = router(app.clone());

    // Omitted model on `/v1/tokenize` routes to sole active text model and rewrites path to `/tokenize`.
    let resp = r
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/tokenize")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(r#"{"prompt":"hello"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(resp.headers().get("x-chaldea-group").unwrap(), "llm-grp");

    // Trailing slash + query string + active alias also rewrite cleanly to `/tokenize?...`.
    let resp2 = r
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/tokenize/?raw=1")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(r#"{"model":"active","prompt":"world"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp2.status(), StatusCode::OK);

    let hits = seen_paths.lock().unwrap().clone();
    assert_eq!(hits.len(), 2);
    assert_eq!(hits[0].0, "/tokenize");
    assert_eq!(hits[0].1["model"], "Text-Chat");
    assert_eq!(hits[1].0, "/tokenize?raw=1");
    assert_eq!(hits[1].1["model"], "Text-Chat");

    srv.abort();
    let _ = std::fs::remove_dir_all(&dir);
}
