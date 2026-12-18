use super::*;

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

async fn audio_fixture() -> (
    Router,
    Arc<App>,
    std::path::PathBuf,
    tokio::task::JoinHandle<()>,
    Arc<Mutex<Vec<Value>>>,
    Arc<Mutex<Vec<(String, String, String)>>>,
) {
    use tokio::net::TcpListener;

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
    (r, app, dir, srv, speech_hits, voice_hits)
}

#[tokio::test]
async fn audio_speech_discovery_reports_audio_capabilities_and_enforces_auth() {
    let (r, _app, dir, srv, _speech_hits, _voice_hits) = audio_fixture().await;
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

    srv.abort();
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn audio_speech_routes_stream_auto_routes_and_rewrites_aliases() {
    let (r, _app, dir, srv, speech_hits, _voice_hits) = audio_fixture().await;
    let auth = "Bearer sk-audio";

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

    srv.abort();
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn audio_voice_routes_list_upload_passthrough_and_delete() {
    let (r, _app, dir, srv, _speech_hits, voice_hits) = audio_fixture().await;
    let auth = "Bearer sk-audio";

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
