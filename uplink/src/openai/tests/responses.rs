use super::*;
use crate::openai::responses::{
    MAX_RESPONSE_AFFINITY_ENTRIES, RESPONSE_AFFINITY_TTL, ResponseAffinityEntry,
    SseResponseIdInspector, finish_create_response_json, is_valid_response_id,
};
use tokio::net::TcpListener;

#[derive(Clone, Debug)]
struct CapturedUpstream {
    replica: String,
    method: String,
    path: String,
    cache_control: Option<String>,
    body: Value,
}

async fn spawn_mock_responses_replica(
    replica: &'static str,
    next_id_prefix: &'static str,
    hits: Arc<Mutex<Vec<CapturedUpstream>>>,
) -> (String, tokio::task::JoinHandle<()>) {
    let seq = Arc::new(AtomicU64::new(0));
    let stored: Arc<Mutex<HashMap<String, Value>>> = Arc::new(Mutex::new(HashMap::new()));

    let hits_post = hits.clone();
    let seq_post = seq.clone();
    let stored_post = stored.clone();

    let hits_chat = hits.clone();

    let hits_get = hits.clone();
    let stored_get = stored.clone();

    let hits_del = hits.clone();
    let stored_del = stored.clone();

    let mock = Router::new()
        .route(
            "/v1/responses",
            post(move |headers: HeaderMap, body: Bytes| {
                let hits = hits_post.clone();
                let seq = seq_post.clone();
                let stored = stored_post.clone();
                async move {
                    let parsed: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
                    let cc = headers
                        .get(header::CACHE_CONTROL)
                        .and_then(|v| v.to_str().ok())
                        .map(str::to_owned);
                    hits.lock().unwrap().push(CapturedUpstream {
                        replica: replica.to_owned(),
                        method: "POST".into(),
                        path: "/v1/responses".into(),
                        cache_control: cc,
                        body: parsed.clone(),
                    });
                    let n = seq.fetch_add(1, Ordering::Relaxed) + 1;
                    let id = format!("{next_id_prefix}_{n}");
                    let prev = parsed.get("previous_response_id").cloned();
                    let model = parsed
                        .get("model")
                        .and_then(Value::as_str)
                        .unwrap_or("inherited")
                        .to_owned();
                    let record = json!({
                        "id": id,
                        "object": "response",
                        "status": "completed",
                        "model": model,
                        "replica": replica,
                        "previous_response_id": prev,
                    });
                    stored.lock().unwrap().insert(id.clone(), record.clone());

                    if parsed.get("stream").and_then(Value::as_bool) == Some(true) {
                        let ev1 = format!(
                            "event: response.created\ndata: {}\n\n",
                            json!({
                                "type": "response.created",
                                "response": { "id": id, "status": "in_progress", "replica": replica }
                            })
                        );
                        let ev2 = format!(
                            "event: response.completed\ndata: {}\n\n",
                            json!({
                                "type": "response.completed",
                                "response": record
                            })
                        );
                        // Split the first event across two byte chunks to exercise line assembly.
                        let split = ev1.len() / 2;
                        let part1 = Bytes::from(ev1[..split].to_owned());
                        let part2 = Bytes::from(ev1[split..].to_owned());
                        let part3 = Bytes::from(ev2);
                        let chunks = stream::iter(vec![
                            Ok::<_, std::io::Error>(part1),
                            Ok(part2),
                            Ok(part3),
                        ]);
                        return Response::builder()
                            .status(StatusCode::OK)
                            .header(header::CONTENT_TYPE, "text/event-stream")
                            .body(Body::from_stream(chunks))
                            .unwrap();
                    }

                    Response::builder()
                        .status(StatusCode::OK)
                        .header(header::CONTENT_TYPE, "application/json")
                        .body(Body::from(record.to_string()))
                        .unwrap()
                }
            }),
        )
        .route(
            "/v1/responses/{id}",
            get(move |AxumPath(id): AxumPath<String>, headers: HeaderMap| {
                let hits = hits_get.clone();
                let stored = stored_get.clone();
                async move {
                    let cc = headers
                        .get(header::CACHE_CONTROL)
                        .and_then(|v| v.to_str().ok())
                        .map(str::to_owned);
                    hits.lock().unwrap().push(CapturedUpstream {
                        replica: replica.to_owned(),
                        method: "GET".into(),
                        path: format!("/v1/responses/{id}"),
                        cache_control: cc,
                        body: Value::Null,
                    });
                    if let Some(rec) = stored.lock().unwrap().get(&id).cloned() {
                        Response::builder()
                            .status(StatusCode::OK)
                            .header(header::CONTENT_TYPE, "application/json")
                            .body(Body::from(rec.to_string()))
                            .unwrap()
                    } else {
                        Response::builder()
                            .status(StatusCode::NOT_FOUND)
                            .header(header::CONTENT_TYPE, "application/json")
                            .body(Body::from(
                                json!({"error":{"message":"not found"}}).to_string(),
                            ))
                            .unwrap()
                    }
                }
            })
            .delete(move |AxumPath(id): AxumPath<String>, headers: HeaderMap| {
                let hits = hits_del.clone();
                let stored = stored_del.clone();
                async move {
                    let cc = headers
                        .get(header::CACHE_CONTROL)
                        .and_then(|v| v.to_str().ok())
                        .map(str::to_owned);
                    hits.lock().unwrap().push(CapturedUpstream {
                        replica: replica.to_owned(),
                        method: "DELETE".into(),
                        path: format!("/v1/responses/{id}"),
                        cache_control: cc,
                        body: Value::Null,
                    });
                    if stored.lock().unwrap().remove(&id).is_some() {
                        Response::builder()
                            .status(StatusCode::OK)
                            .header(header::CONTENT_TYPE, "application/json")
                            .body(Body::from(
                                json!({"id": id, "object": "response.deleted", "deleted": true})
                                    .to_string(),
                            ))
                            .unwrap()
                    } else {
                        Response::builder()
                            .status(StatusCode::NOT_FOUND)
                            .header(header::CONTENT_TYPE, "application/json")
                            .body(Body::from(
                                json!({"error":{"message":"not found"}}).to_string(),
                            ))
                            .unwrap()
                    }
                }
            }),
        )
        .route(
            "/v1/chat/completions",
            post(move |headers: HeaderMap, body: Bytes| {
                let hits = hits_chat.clone();
                async move {
                    let parsed: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
                    let cc = headers
                        .get(header::CACHE_CONTROL)
                        .and_then(|v| v.to_str().ok())
                        .map(str::to_owned);
                    hits.lock().unwrap().push(CapturedUpstream {
                        replica: replica.to_owned(),
                        method: "POST".into(),
                        path: "/v1/chat/completions".into(),
                        cache_control: cc,
                        body: parsed,
                    });
                    Response::builder()
                        .status(StatusCode::OK)
                        .header(header::CONTENT_TYPE, "application/json")
                        .body(Body::from(
                            json!({"id":"chatcmpl_1","object":"chat.completion","choices":[]})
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
    (format!("http://{addr}"), srv)
}

fn seed_two_replicas(
    store: &Store,
    group_a: &str,
    model_a: &str,
    url_a: &str,
    group_b: &str,
    model_b: &str,
    url_b: &str,
) {
    let sample = Sample {
        cluster: "sparks".into(),
        at: 1_796_785_100_000,
        nodes: vec![
            SampleNode {
                name: "spark-0".into(),
                reachable: true,
                error: None,
                gpus: vec![],
                groups: vec![make_sample_group(group_a, "la-1", model_a, 0, 0)],
                agent: None,
            },
            SampleNode {
                name: "spark-1".into(),
                reachable: true,
                error: None,
                gpus: vec![],
                groups: vec![make_sample_group(group_b, "lb-1", model_b, 0, 0)],
                agent: None,
            },
        ],
    };
    store.ingest(&sample);
    store.set_group_detail(
        group_a,
        "la-1",
        FlareDetail {
            url: url_a.into(),
            model: ModelMetadata {
                id: model_a.into(),
                max_model_len: Some(131_072),
                ..ModelMetadata::default()
            },
            ..FlareDetail::default()
        },
    );
    store.set_group_detail(
        group_b,
        "lb-1",
        FlareDetail {
            url: url_b.into(),
            model: ModelMetadata {
                id: model_b.into(),
                max_model_len: Some(131_072),
                ..ModelMetadata::default()
            },
            ..FlareDetail::default()
        },
    );
}

#[test]
fn response_id_validation_and_affinity_lru_ttl_eviction() {
    assert!(is_valid_response_id("resp_01abc-DEF.9"));
    assert!(!is_valid_response_id(""));
    assert!(!is_valid_response_id("."));
    assert!(!is_valid_response_id(".."));
    assert!(!is_valid_response_id("resp/1"));
    assert!(!is_valid_response_id("resp\\1"));
    assert!(!is_valid_response_id("resp 1"));
    assert!(!is_valid_response_id("resp\n1"));
    assert!(!is_valid_response_id(&"a".repeat(129)));
    assert!(is_valid_response_id(&"a".repeat(128)));

    // LRU eviction at MAX_RESPONSE_AFFINITY_ENTRIES keeps recently-used entries.
    let reg = ResponseAffinityRegistry::default();
    let now = Instant::now();
    {
        let mut map = reg.entries_for_test();
        for i in 0..MAX_RESPONSE_AFFINITY_ENTRIES {
            let age = Duration::from_secs((MAX_RESPONSE_AFFINITY_ENTRIES - i) as u64);
            let ts = now.checked_sub(age).unwrap_or(now);
            map.insert(
                format!("resp_{i}"),
                ResponseAffinityEntry {
                    group: "grp-a".into(),
                    launch: "la-1".into(),
                    url: "http://192.0.2.10:7777".into(),
                    model: "Model-X".into(),
                    recorded_at: ts,
                    last_used_at: ts,
                },
            );
        }
    }
    // Touch `resp_0` (previously oldest) so `resp_1` becomes the LRU victim.
    assert!(reg.lookup("resp_0").is_some());
    reg.record(
        "resp_overflow".into(),
        "grp-a".into(),
        "la-1".into(),
        "http://192.0.2.10:7777".into(),
        "Model-X".into(),
    );
    assert_eq!(reg.entries_for_test().len(), MAX_RESPONSE_AFFINITY_ENTRIES);
    assert!(
        reg.lookup("resp_0").is_some(),
        "recently looked-up entry must survive"
    );
    assert!(
        reg.lookup("resp_1").is_none(),
        "oldest unused entry must be evicted"
    );
    assert!(reg.lookup("resp_overflow").is_some());

    // TTL expiry drops idle entries on lookup.
    {
        let mut map = reg.entries_for_test();
        let entry = map.get_mut("resp_overflow").unwrap();
        entry.last_used_at = Instant::now() - RESPONSE_AFFINITY_TTL - Duration::from_secs(1);
    }
    assert!(reg.lookup("resp_overflow").is_none());
}

#[test]
fn sse_inspector_handles_split_chunks_top_level_id_and_line_cap() {
    let reg = Arc::new(ResponseAffinityRegistry::default());
    let mut insp = SseResponseIdInspector::new(
        reg.clone(),
        "grp-a".into(),
        "la-1".into(),
        "http://192.0.2.10:7777".into(),
        "Model-X".into(),
    );
    // Oversized >256 KiB line is safely discarded without panicking or breaking subsequent lines.
    let mut big = b"data: {\"delta\":\"".to_vec();
    big.extend(std::iter::repeat_n(b'x', 260 * 1024));
    big.extend_from_slice(b"\"}\n");
    insp.feed(&big);
    assert!(reg.lookup("resp_top_1").is_none());

    // Top-level `"id"` split across chunks is captured on newline.
    insp.feed(b"data: {\"id\":\"resp_");
    insp.feed(b"top_1\",\"status\":\"ok\"}\n");
    let entry = reg.lookup("resp_top_1").expect("captured top-level id");
    assert_eq!(entry.group, "grp-a");
    assert_eq!(entry.launch, "la-1");
    assert_eq!(entry.url, "http://192.0.2.10:7777");

    // A large (~100 KiB) `response.created` event with echoed tool schemas fits inside 256 KiB.
    let mut large_created = b"data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_big_schema\",\"instructions\":\"".to_vec();
    large_created.extend(std::iter::repeat_n(b'a', 100 * 1024));
    large_created.extend_from_slice(b"\"}}\n");
    let mut insp2 = SseResponseIdInspector::new(
        reg.clone(),
        "grp-a".into(),
        "la-1".into(),
        "http://192.0.2.10:7777".into(),
        "Model-X".into(),
    );
    insp2.feed(&large_created);
    assert!(
        reg.lookup("resp_big_schema").is_some(),
        "100 KiB response.created line must be captured within 256 KiB line cap"
    );
}

#[tokio::test]
async fn responses_stateful_affinity_chaining_sse_get_delete_and_cache_control() {
    let hits = Arc::new(Mutex::new(Vec::new()));
    let (url_a, srv_a) = spawn_mock_responses_replica("rep-a", "resp_a", hits.clone()).await;
    let (url_b, srv_b) = spawn_mock_responses_replica("rep-b", "resp_b", hits.clone()).await;

    let (app, dir) = make_test_app(
        "responses-affinity",
        OpenAiRouterConfig {
            enabled: true,
            require_auth: true,
            api_keys: vec!["sk-resp".into()],
            active_model_alias: Some("active".into()),
            ..OpenAiRouterConfig::default()
        },
    );
    seed_two_replicas(
        &app.store,
        "rep-a",
        "Qwen3-32B",
        &url_a,
        "rep-b",
        "Qwen3-32B",
        &url_b,
    );
    let r = router(app.clone());
    let auth = "Bearer sk-resp";

    // 1. Auth is enforced on POST /v1/responses and GET/DELETE /v1/responses/{id}.
    for (method, uri) in [
        (Method::POST, "/v1/responses"),
        (Method::GET, "/v1/responses/resp_a_1"),
        (Method::DELETE, "/v1/responses/resp_a_1"),
    ] {
        let unauth = r
            .clone()
            .oneshot(
                Request::builder()
                    .method(method)
                    .uri(uri)
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(r#"{"model":"Qwen3-32B","input":"hi"}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(unauth.status(), StatusCode::UNAUTHORIZED);
    }

    // 2. Buffered JSON POST /v1/responses captures ID and preserves Cache-Control: no-store (#1198).
    let r1 = r
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/responses")
                .header(header::AUTHORIZATION, auth)
                .header(header::CONTENT_TYPE, "application/json")
                .header(header::CACHE_CONTROL, "no-store")
                .body(Body::from(r#"{"model":"Qwen3-32B","input":"turn 1"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r1.status(), StatusCode::OK);
    let grp1 = r1
        .headers()
        .get("x-chaldea-group")
        .unwrap()
        .to_str()
        .unwrap()
        .to_owned();
    let j1: Value =
        serde_json::from_slice(&r1.into_body().collect().await.unwrap().to_bytes()).unwrap();
    let id1 = j1["id"].as_str().unwrap().to_owned();
    assert_eq!(j1["replica"], grp1);
    let last = hits.lock().unwrap().last().unwrap().clone();
    assert_eq!(last.method, "POST");
    assert_eq!(last.path, "/v1/responses");
    assert_eq!(
        last.cache_control.as_deref(),
        Some("no-store"),
        "POST /v1/responses must pass Cache-Control: no-store upstream (#1198)"
    );

    // 3. Cache-Control: no-store also passes through on POST /v1/chat/completions (#1198).
    let chat = r
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/chat/completions")
                .header(header::AUTHORIZATION, auth)
                .header(header::CONTENT_TYPE, "application/json")
                .header(header::CACHE_CONTROL, "no-store")
                .body(Body::from(
                    r#"{"model":"Qwen3-32B","messages":[{"role":"user","content":"hi"}]}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(chat.status(), StatusCode::OK);
    let last = hits.lock().unwrap().last().unwrap().clone();
    assert_eq!(last.method, "POST");
    assert_eq!(last.path, "/v1/chat/completions");
    assert_eq!(
        last.cache_control.as_deref(),
        Some("no-store"),
        "POST /v1/chat/completions must pass Cache-Control: no-store upstream (#1198)"
    );

    // 4. Create a second response via SSE streaming on the OTHER replica (forced via group alias).
    let other_grp = if grp1 == "rep-a" { "rep-b" } else { "rep-a" };
    let sse_resp = r
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/responses")
                .header(header::AUTHORIZATION, auth)
                .header(header::CONTENT_TYPE, "application/json")
                .header(header::CACHE_CONTROL, "no-store")
                .body(Body::from(
                    json!({"model": other_grp, "input": "stream turn", "stream": true}).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(sse_resp.status(), StatusCode::OK);
    assert_eq!(
        sse_resp.headers().get("x-chaldea-group").unwrap(),
        other_grp
    );
    let sse_bytes = sse_resp.into_body().collect().await.unwrap().to_bytes();
    let sse_text = String::from_utf8_lossy(&sse_bytes);
    assert!(sse_text.contains("response.created"), "{sse_text}");
    let sse_id = if other_grp == "rep-a" {
        "resp_a_1"
    } else {
        "resp_b_1"
    };
    assert_eq!(
        hits.lock()
            .unwrap()
            .last()
            .unwrap()
            .cache_control
            .as_deref(),
        Some("no-store")
    );
    // Group alias was rewritten to served model ID.
    assert_eq!(
        hits.lock().unwrap().last().unwrap().body["model"],
        "Qwen3-32B"
    );

    // 5. Repeated previous_response_id follow-ups pin strictly to owning replicas across 2 replicas,
    // including model-less chaining AND active_model_alias rewriting!
    for i in 0..4 {
        let (target_id, expected_grp, req_body) = if i % 2 == 0 {
            // Model-less chaining to id1!
            (
                id1.as_str(),
                grp1.as_str(),
                json!({"previous_response_id": id1, "input": format!("follow {i}")}),
            )
        } else {
            // Active model alias chaining to sse_id!
            (
                sse_id,
                other_grp,
                json!({"model": "active", "previous_response_id": sse_id, "input": format!("follow {i}")}),
            )
        };
        let resp = r
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/v1/responses")
                    .header(header::AUTHORIZATION, auth)
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(req_body.to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK, "chain {target_id}");
        assert_eq!(
            resp.headers().get("x-chaldea-group").unwrap(),
            expected_grp,
            "previous_response_id must pin to owning replica"
        );
        let last_hit = hits.lock().unwrap().last().unwrap().clone();
        assert_eq!(last_hit.replica, expected_grp);
        if i % 2 == 0 {
            assert!(
                last_hit.body.get("model").is_none(),
                "model-less chaining should not fail or inject unwanted model"
            );
        } else {
            assert_eq!(
                last_hit.body["model"], "Qwen3-32B",
                "active_model_alias must rewrite to owning target model ID"
            );
        }
    }

    // 6. Explicit conflicting model with previous_response_id returns 400 model_mismatch.
    let mismatch = r
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/responses")
                .header(header::AUTHORIZATION, auth)
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({"model": "Other-Model", "previous_response_id": id1, "input": "bad"})
                        .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(mismatch.status(), StatusCode::BAD_REQUEST);
    let mismatch_json: Value =
        serde_json::from_slice(&mismatch.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(mismatch_json["error"]["code"], "model_mismatch");

    // 7. GET /v1/responses/{id} routes to the exact owning replica for both JSON and SSE IDs.
    for (id, expected_grp) in [(&id1[..], &grp1[..]), (sse_id, other_grp)] {
        let get_resp = r
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::GET)
                    .uri(format!("/v1/responses/{id}"))
                    .header(header::AUTHORIZATION, auth)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(get_resp.status(), StatusCode::OK);
        assert_eq!(
            get_resp.headers().get("x-chaldea-group").unwrap(),
            expected_grp
        );
        let j: Value =
            serde_json::from_slice(&get_resp.into_body().collect().await.unwrap().to_bytes())
                .unwrap();
        assert_eq!(j["id"], id);
        assert_eq!(j["replica"], expected_grp);
    }

    // 8. DELETE /v1/responses/{id} routes to owning replica and prunes affinity on 2xx.
    let del_resp = r
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::DELETE)
                .uri(format!("/v1/responses/{sse_id}"))
                .header(header::AUTHORIZATION, auth)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(del_resp.status(), StatusCode::OK);
    assert_eq!(
        del_resp.headers().get("x-chaldea-group").unwrap(),
        other_grp
    );
    // Subsequent GET across 2 replicas fails closed with 404 response_not_found.
    let after_del = r
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri(format!("/v1/responses/{sse_id}"))
                .header(header::AUTHORIZATION, auth)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(after_del.status(), StatusCode::NOT_FOUND);
    let after_del_json: Value =
        serde_json::from_slice(&after_del.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(after_del_json["error"]["code"], "response_not_found");

    // 9. Malformed response IDs fail closed with 400 invalid_response_id.
    let bad_prev = r
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/responses")
                .header(header::AUTHORIZATION, auth)
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    r#"{"previous_response_id":"../etc/passwd","input":"x"}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(bad_prev.status(), StatusCode::BAD_REQUEST);
    let bad_prev_json: Value =
        serde_json::from_slice(&bad_prev.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(bad_prev_json["error"]["code"], "invalid_response_id");

    let bad_get = r
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/v1/responses/bad%20id")
                .header(header::AUTHORIZATION, auth)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(bad_get.status(), StatusCode::BAD_REQUEST);
    let bad_get_json: Value =
        serde_json::from_slice(&bad_get.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(bad_get_json["error"]["code"], "invalid_response_id");

    // 10. Stopped owner removes stale affinity entry and returns 404 response_not_found;
    // unrecorded ID with sole remaining active replica falls back to that replica (restart case).
    let surviving_grp = other_grp;
    let surviving_url = if surviving_grp == "rep-a" {
        &url_a
    } else {
        &url_b
    };
    let single_sample = Sample {
        cluster: "sparks".into(),
        at: 1_796_785_200_000,
        nodes: vec![
            SampleNode {
                name: "spark-0".into(),
                reachable: true,
                error: None,
                gpus: vec![],
                groups: if surviving_grp == "rep-a" {
                    vec![make_sample_group(surviving_grp, "la-1", "Qwen3-32B", 0, 0)]
                } else {
                    vec![]
                },
                agent: None,
            },
            SampleNode {
                name: "spark-1".into(),
                reachable: true,
                error: None,
                gpus: vec![],
                groups: if surviving_grp == "rep-b" {
                    vec![make_sample_group(surviving_grp, "lb-1", "Qwen3-32B", 0, 0)]
                } else {
                    vec![]
                },
                agent: None,
            },
        ],
    };
    let surviving_launch = if surviving_grp == "rep-a" {
        "la-1"
    } else {
        "lb-1"
    };
    app.store.ingest(&single_sample);
    app.store.set_group_detail(
        surviving_grp,
        surviving_launch,
        FlareDetail {
            url: surviving_url.clone(),
            model: ModelMetadata {
                id: "Qwen3-32B".into(),
                max_model_len: Some(131_072),
                ..ModelMetadata::default()
            },
            ..FlareDetail::default()
        },
    );

    // `id1` belonged to stopped `grp1` -> 404 response_not_found and stale entry pruned.
    let stale_get = r
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri(format!("/v1/responses/{id1}"))
                .header(header::AUTHORIZATION, auth)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(stale_get.status(), StatusCode::NOT_FOUND);
    let stale_json: Value =
        serde_json::from_slice(&stale_get.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(stale_json["error"]["code"], "response_not_found");
    assert!(
        stale_json["error"]["message"]
            .as_str()
            .unwrap()
            .contains(&grp1)
    );

    // Sole active replica fallback when no affinity exists (e.g. after Uplink restart):
    // Create a response on surviving_grp, then clear the affinity map to simulate restart.
    let fresh = r
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/responses")
                .header(header::AUTHORIZATION, auth)
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    r#"{"model":"Qwen3-32B","input":"after restart"}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(fresh.status(), StatusCode::OK);
    let fresh_json: Value =
        serde_json::from_slice(&fresh.into_body().collect().await.unwrap().to_bytes()).unwrap();
    let fresh_id = fresh_json["id"].as_str().unwrap().to_owned();
    app.openai.responses.remove(&fresh_id);

    let fallback_get = r
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri(format!("/v1/responses/{fresh_id}"))
                .header(header::AUTHORIZATION, auth)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(fallback_get.status(), StatusCode::OK);
    assert_eq!(
        fallback_get.headers().get("x-chaldea-group").unwrap(),
        surviving_grp
    );

    srv_a.abort();
    srv_b.abort();
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn responses_affinity_keys_on_launch_id_and_survives_model_enrichment() {
    let hits = Arc::new(Mutex::new(Vec::new()));
    let (url_a, srv_a) = spawn_mock_responses_replica("rep-a", "resp_a", hits.clone()).await;
    let (url_b, srv_b) = spawn_mock_responses_replica("rep-b", "resp_b", hits.clone()).await;

    let (app, dir) = make_test_app(
        "responses-launch-key",
        OpenAiRouterConfig {
            enabled: true,
            require_auth: false,
            include_http_services: true,
            ..OpenAiRouterConfig::default()
        },
    );

    // 1. Seed rep-a BEFORE `/v1/models` enrichment: model is None so `active_model_endpoints()`
    //    falls back to group name `"rep-a"`. Use a URL hint so rep-a is routable immediately.
    let mut sg_a = make_sample_group("rep-a", "la-1", "rep-a", 0, 0);
    sg_a.model = None;
    let sg_b = make_sample_group("rep-b", "lb-1", "Other-Model", 0, 0);
    app.store
        .set_launch_url_hint("rep-a".into(), "la-1".into(), url_a.clone());
    app.store.ingest(&Sample {
        cluster: "sparks".into(),
        at: 1_796_785_100_000,
        nodes: vec![
            SampleNode {
                name: "spark-0".into(),
                reachable: true,
                error: None,
                gpus: vec![],
                groups: vec![sg_a],
                agent: None,
            },
            SampleNode {
                name: "spark-1".into(),
                reachable: true,
                error: None,
                gpus: vec![],
                groups: vec![sg_b],
                agent: None,
            },
        ],
    });
    app.store.set_group_detail(
        "rep-b",
        "lb-1",
        FlareDetail {
            url: url_b.clone(),
            model: ModelMetadata {
                id: "Other-Model".into(),
                ..ModelMetadata::default()
            },
            ..FlareDetail::default()
        },
    );

    let r = router(app.clone());
    let created = r
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/responses")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(r#"{"model":"rep-a","input":"early"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(created.status(), StatusCode::OK);
    let created_json: Value =
        serde_json::from_slice(&created.into_body().collect().await.unwrap().to_bytes()).unwrap();
    let resp_id = created_json["id"].as_str().unwrap().to_owned();
    let recorded = app
        .openai
        .responses
        .lookup(&resp_id)
        .expect("affinity recorded");
    assert_eq!(recorded.launch, "la-1");
    assert_eq!(recorded.model, "rep-a");

    // 2. `/v1/models` scrape enriches rep-a's model ID from fallback `"rep-a"` to `"Qwen3-32B"`
    //    under the SAME launch `"la-1"`. Both GET and previous_response_id chaining must succeed.
    app.store.set_group_detail(
        "rep-a",
        "la-1",
        FlareDetail {
            url: url_a.clone(),
            model: ModelMetadata {
                id: "Qwen3-32B".into(),
                max_model_len: Some(131_072),
                ..ModelMetadata::default()
            },
            ..FlareDetail::default()
        },
    );

    let get_after_enrich = r
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri(format!("/v1/responses/{resp_id}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        get_after_enrich.status(),
        StatusCode::OK,
        "GET must remain live when /v1/models enriches model ID under the same launch"
    );

    let chain_after_enrich = r
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/responses")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({
                        "model": "Qwen3-32B",
                        "previous_response_id": resp_id,
                        "input": "follow-up"
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        chain_after_enrich.status(),
        StatusCode::OK,
        "previous_response_id chaining must succeed after model ID enrichment under same launch"
    );
    assert_eq!(
        chain_after_enrich.headers().get("x-chaldea-group").unwrap(),
        "rep-a"
    );

    // 3. Restart rep-a with the SAME (group, url, model) but a NEW launch ID `"la-2"`.
    //    The stale affinity entry for `"la-1"` must be pruned and fail closed with 404.
    let restart_sample = Sample {
        cluster: "sparks".into(),
        at: 1_796_785_200_000,
        nodes: vec![
            SampleNode {
                name: "spark-0".into(),
                reachable: true,
                error: None,
                gpus: vec![],
                groups: vec![make_sample_group("rep-a", "la-2", "Qwen3-32B", 0, 0)],
                agent: None,
            },
            SampleNode {
                name: "spark-1".into(),
                reachable: true,
                error: None,
                gpus: vec![],
                groups: vec![make_sample_group("rep-b", "lb-1", "Other-Model", 0, 0)],
                agent: None,
            },
        ],
    };
    app.store.ingest(&restart_sample);
    app.store.set_group_detail(
        "rep-a",
        "la-2",
        FlareDetail {
            url: url_a.clone(),
            model: ModelMetadata {
                id: "Qwen3-32B".into(),
                max_model_len: Some(131_072),
                ..ModelMetadata::default()
            },
            ..FlareDetail::default()
        },
    );

    let stale_chain = r
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/responses")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({
                        "model": "Qwen3-32B",
                        "previous_response_id": resp_id,
                        "input": "after restart"
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(stale_chain.status(), StatusCode::NOT_FOUND);
    let stale_json: Value =
        serde_json::from_slice(&stale_chain.into_body().collect().await.unwrap().to_bytes())
            .unwrap();
    assert_eq!(stale_json["error"]["code"], "response_not_found");
    assert!(
        app.openai.responses.lookup(&resp_id).is_none(),
        "restarted launch must prune stale affinity entry"
    );

    // 4. Multi-model HTTP service: chaining with a second model served by the same
    //    (group, url, launch="") validates and forwards that model cleanly.
    let (svc_url, srv_svc) =
        spawn_mock_responses_replica("svc-multi", "resp_svc", hits.clone()).await;
    let svc_cfg = crate::config::ServiceConfig {
        id: "svc-multi".into(),
        name: Some("Multi Model HTTP".into()),
        kind: crate::config::ServiceKind::Http,
        driver: crate::config::ServiceDriver::Monitor,
        url: svc_url.clone(),
        ..crate::config::ServiceConfig::default()
    };
    app.services.register_dynamic(svc_cfg, false).unwrap();
    app.services.set_status(crate::services::ServiceStatus {
        id: "svc-multi".into(),
        name: "Multi Model HTTP".into(),
        kind: "http".into(),
        category: None,
        driver: "monitor".into(),
        node: "spark-0".into(),
        url: svc_url.clone(),
        source: "dynamic".into(),
        warn_on_flare_overlap: false,
        stop_on_quiet_hours: false,
        state: "ready".into(),
        latency_ms: Some(1),
        http_status: Some(200),
        version: None,
        running: 0,
        pending: 0,
        busy: false,
        models: vec!["Svc-Model-A".into(), "Svc-Model-B".into()],
        ram_total: None,
        ram_free: None,
        vram_total: None,
        vram_free: None,
        torch_vram_total: None,
        torch_vram_free: None,
        last_error: None,
        checked_at: 1_796_785_250_000,
    });
    let svc_create = r
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/responses")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(r#"{"model":"Svc-Model-A","input":"first"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(svc_create.status(), StatusCode::OK);
    let svc_json: Value =
        serde_json::from_slice(&svc_create.into_body().collect().await.unwrap().to_bytes())
            .unwrap();
    let svc_id = svc_json["id"].as_str().unwrap().to_owned();

    let svc_chain = r
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/responses")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({
                        "model": "Svc-Model-B",
                        "previous_response_id": svc_id,
                        "input": "switch model on same service"
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(svc_chain.status(), StatusCode::OK);
    assert_eq!(
        hits.lock().unwrap().last().unwrap().body["model"],
        "Svc-Model-B",
        "multi-model HTTP service chaining must preserve matching requested model"
    );

    srv_svc.abort();
    srv_a.abort();
    srv_b.abort();
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn responses_oversized_chunked_json_spills_non_destructively_and_strips_accept_encoding() {
    use super::proxy::send_upstream_http;

    // 1. Raw chunked HTTP/1.1 upstream serving a 3-chunk 200 OK JSON body larger than our
    //    test inspection threshold (256 bytes). Must spill cleanly and stream the EXACT body
    //    with 200 OK instead of returning 502 Bad Gateway.
    let chunk1 = format!(r#"{{"id":"resp_huge_1","pad1":"{}"#, "a".repeat(120));
    let chunk2 = format!(r#"","pad2":"{}"#, "b".repeat(260));
    let chunk3 = r#"","status":"completed"}"#.to_owned();
    let expected_body = format!("{chunk1}{chunk2}{chunk3}");
    assert!(expected_body.len() > 256);

    let chunk_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let chunk_addr = chunk_listener.local_addr().unwrap();
    let (c1, c2, c3) = (chunk1.clone(), chunk2.clone(), chunk3.clone());
    let chunk_srv = tokio::spawn(async move {
        let (mut sock, _) = chunk_listener.accept().await.unwrap();
        let mut req_buf = [0u8; 2048];
        let _ = sock.read(&mut req_buf).await;
        let wire = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nTransfer-Encoding: chunked\r\n\r\n\
             {:x}\r\n{c1}\r\n{:x}\r\n{c2}\r\n{:x}\r\n{c3}\r\n0\r\n\r\n",
            c1.len(),
            c2.len(),
            c3.len(),
        );
        let _ = sock.write_all(wire.as_bytes()).await;
    });

    let (app, dir) = make_test_app(
        "responses-spill",
        OpenAiRouterConfig {
            enabled: true,
            require_auth: false,
            ..OpenAiRouterConfig::default()
        },
    );
    let url = format!("http://{chunk_addr}");
    let target = RouteTarget {
        model: "Big-Model".into(),
        group: "big-grp".into(),
        launch: "big-l1".into(),
        url: url.clone(),
        max_model_len: None,
        model_meta: None,
        load: 0,
        sleeping: false,
        source: "flare",
    };
    let initial_guard = app.openai.acquire_inflight("big-grp");
    let (upstream, inflight_guard) = send_upstream_http(
        &app,
        &url,
        "big-grp",
        &Method::POST,
        "/v1/responses",
        &HeaderMap::new(),
        br#"{"model":"Big-Model","input":"big"}"#,
        true,
        initial_guard,
    )
    .await
    .unwrap();
    let spilled_resp =
        finish_create_response_json(&app, &target, upstream, inflight_guard, 256).await;
    assert_eq!(spilled_resp.status(), StatusCode::OK);
    assert_eq!(
        spilled_resp.headers().get("x-chaldea-group").unwrap(),
        "big-grp"
    );
    let got_bytes = spilled_resp.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(
        got_bytes.as_ref(),
        expected_body.as_bytes(),
        "oversized chunked JSON must stream intact with zero lost or duplicated bytes"
    );
    assert_eq!(app.openai.errors_total.load(Ordering::Relaxed), 0);
    assert_eq!(app.openai.active_streams.load(Ordering::Relaxed), 0);
    chunk_srv.abort();

    // 2. Streaming POST /v1/responses strips Accept-Encoding upstream while keeping Cache-Control,
    //    and skips SSE inspection if upstream still sends non-identity Content-Encoding.
    struct SeenSseHeaders {
        accept_encoding: Option<String>,
        cache_control: Option<String>,
    }
    let seen_headers: Arc<Mutex<Vec<SeenSseHeaders>>> = Arc::new(Mutex::new(Vec::new()));
    let sh = seen_headers.clone();
    let sse_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let sse_addr = sse_listener.local_addr().unwrap();
    let sse_srv = tokio::spawn(async move {
        let (mut sock, _) = sse_listener.accept().await.unwrap();
        let mut req_buf = [0u8; 4096];
        let n = sock.read(&mut req_buf).await.unwrap_or(0);
        let req_str = String::from_utf8_lossy(&req_buf[..n]);
        let mut ae = None;
        let mut cc = None;
        for line in req_str.lines() {
            if let Some((k, v)) = line.split_once(':') {
                if k.eq_ignore_ascii_case("accept-encoding") {
                    ae = Some(v.trim().to_owned());
                } else if k.eq_ignore_ascii_case("cache-control") {
                    cc = Some(v.trim().to_owned());
                }
            }
        }
        sh.lock().unwrap().push(SeenSseHeaders {
            accept_encoding: ae,
            cache_control: cc,
        });
        // Simulate an upstream ignoring Accept-Encoding and returning Content-Encoding: gzip.
        let body = "data: {\"id\":\"resp_compressed_skip\"}\n\n";
        let wire = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Encoding: gzip\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        let _ = sock.write_all(wire.as_bytes()).await;
    });
    seed_serving_group(
        &app.store,
        "sse-grp",
        "Stream-Model",
        &format!("http://{sse_addr}"),
        0,
        0,
    );
    let sse_res = router(app.clone())
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/responses")
                .header(header::CONTENT_TYPE, "application/json")
                .header(header::ACCEPT_ENCODING, "gzip, br")
                .header(header::CACHE_CONTROL, "no-store")
                .body(Body::from(
                    r#"{"model":"Stream-Model","input":"stream","stream":true}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(sse_res.status(), StatusCode::OK);
    let _ = sse_res.into_body().collect().await.unwrap();
    let captured = seen_headers.lock().unwrap();
    assert_eq!(captured.len(), 1);
    assert_eq!(
        captured[0].accept_encoding, None,
        "Accept-Encoding must be stripped on streaming POST /v1/responses"
    );
    assert_eq!(
        captured[0].cache_control.as_deref(),
        Some("no-store"),
        "Cache-Control must be preserved on streaming POST /v1/responses"
    );
    assert!(
        app.openai
            .responses
            .lookup("resp_compressed_skip")
            .is_none(),
        "SSE inspector must be skipped when upstream sends non-identity Content-Encoding"
    );

    sse_srv.abort();
    let _ = std::fs::remove_dir_all(&dir);
}
