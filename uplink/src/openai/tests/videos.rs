use super::*;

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
                agent: None,
            },
            SampleNode {
                name: "spark-2".into(),
                reachable: true,
                error: None,
                gpus: vec![],
                groups: vec![make_sample_group("vid-b", "lb", "LTX-2-Video", 0, 0)],
                agent: None,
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
    assert_eq!(
        partial.headers().get(header::CONTENT_LENGTH).unwrap(),
        "10",
        "206 Partial Content Range passthrough must preserve Content-Length"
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
            agent: None,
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
            agent: None,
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
