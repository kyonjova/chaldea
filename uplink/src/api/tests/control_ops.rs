use super::*;

#[tokio::test(flavor = "multi_thread")]
async fn a_group_is_started_switched_and_stopped() {
    let (router, key) = cluster_app("flow", &[], &[]);
    let (_, body) = get_json(&router, "/api/operation", Some(&key)).await;
    assert_eq!(body["operation"], Value::Null);

    let (status, body) = post_json(&router, "/api/groups/glm53f/start", &key, "").await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    assert_eq!(body["operation"]["kind"], "start");
    assert_eq!(body["operation"]["state"], "running");
    assert_eq!(body["operation"]["requested_by"], "aurora");
    // A second request while it runs is refused immediately as busy, without re-listing.
    let (status, body) = post_json(&router, "/api/groups/mimo26f/start", &key, "").await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(body["error"], "another operation is running", "{body}");
    let operation = finished(&router, &key).await;
    assert_eq!(operation["state"], "succeeded", "{operation}");
    assert_eq!(operation["phase"], "serving");
    assert_eq!(operation["launch"], "glm53f-20260101T000000Z-0001");
    let log = operation["log"].as_array().unwrap();
    assert_eq!(log[0], "$ flare orbit run --name glm53f --detach");
    assert!(
        log.iter()
            .any(|line| line.as_str().unwrap().contains("started; once loaded"))
    );
    let (_, body) = get_json(&router, "/api/groups", Some(&key)).await;
    assert_eq!(body["groups"][2]["launch"]["serving"], true);
    assert_eq!(body["groups"][2]["launch"]["active"], 0);
    assert_eq!(body["operation"]["id"], 1);

    // Starting another group does not stop this one; switching does.
    let (status, body) = post_json(&router, "/api/groups/mimo26f/start", &key, "").await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(body["holders"], json!(["glm53f"]));
    let (status, body) = post_json(&router, "/api/groups/glm53f/start", &key, "").await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(body["error"], "group glm53f is already running");
    let (status, body) = post_json(&router, "/api/switch", &key, r#"{"to":"mimo26f"}"#).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    assert_eq!(body["operation"]["stops"], json!(["glm53f"]));
    assert_eq!(body["operation"]["phase"], "stopping");
    let operation = finished(&router, &key).await;
    assert_eq!(operation["state"], "succeeded", "{operation}");
    assert_eq!(operation["launch"], "mimo26f-20260101T000000Z-0002");
    assert_eq!(
        states(&router, &key).await,
        [
            ("mimo26f", "running"),
            ("dsv4f", "stopped"),
            ("glm53f", "stopped")
        ]
        .map(|(name, state)| (name.to_owned(), state.to_owned()))
    );

    let (status, _) = post_json(&router, "/api/groups/mimo26f/stop", &key, "").await;
    assert_eq!(status, StatusCode::ACCEPTED);
    let operation = finished(&router, &key).await;
    assert_eq!(operation["state"], "succeeded", "{operation}");
    assert_eq!(operation["phase"], "stopped");
    let (status, body) = post_json(&router, "/api/groups/mimo26f/stop", &key, "").await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(body["error"], "group mimo26f is not running");

    let (status, body) = post_json(&router, "/api/groups/absent/start", &key, "").await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(body["error"], "no saved group named absent");
    let (status, _) = post_json(&router, "/api/switch", &key, r#"{"group":"x"}"#).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_launch_that_exits_fails_the_start_with_its_output() {
    let (router, key) = cluster_app("fail", &[("FAKE_FLARE_FAIL", "dsv4f")], &[]);
    let (status, _) = post_json(&router, "/api/groups/dsv4f/start", &key, "").await;
    assert_eq!(status, StatusCode::ACCEPTED);
    let operation = finished(&router, &key).await;
    assert_eq!(operation["state"], "failed", "{operation}");
    assert_eq!(operation["phase"], "loading");
    assert_eq!(
        operation["error"],
        "launch dsv4f-20260101T000000Z-0001 exited with status 1 before serving"
    );
    let log: Vec<&str> = operation["log"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(Value::as_str)
        .collect();
    assert!(
        log.contains(&"[rank 0 spark-0] [  FAILED  ] Load weights.  0.1s"),
        "{log:?}"
    );
    // Nothing is restarted: the group is stopped and the failed launch is retained.
    let (_, body) = get_json(&router, "/api/groups", Some(&key)).await;
    assert_eq!(body["groups"][1]["state"], "stopped");
    assert_eq!(body["retained"][0]["exit"], 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_busy_group_is_stopped_only_with_force() {
    let (router, key) = cluster_app("busy", &[("FAKE_FLARE_ACTIVE", "3")], &[]);
    post_json(&router, "/api/groups/glm53f/start", &key, "").await;
    assert_eq!(finished(&router, &key).await["state"], "succeeded");
    // The serving group reports three requests in progress.
    tokio::time::sleep(Duration::from_millis(300)).await;
    let (status, body) = post_json(&router, "/api/groups/glm53f/stop", &key, "").await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(
        body["busy"],
        json!({"group": "glm53f", "active": 3, "pending": 0})
    );
    let (status, body) = post_json(&router, "/api/switch", &key, r#"{"to":"dsv4f"}"#).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["busy"]["group"], "glm53f");
    let (status, body) = post_json(
        &router,
        "/api/groups/glm53f/stop",
        &key,
        r#"{"force":true}"#,
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    assert_eq!(finished(&router, &key).await["state"], "succeeded");
    let (status, _) = post_json(&router, "/api/groups/glm53f/stop", &key, "{force}").await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
}

#[tokio::test(flavor = "multi_thread")]
async fn the_pre_start_command_runs_before_the_start_and_may_fail() {
    let script = "echo purged for $CHALDEA_GROUP on $CHALDEA_NODES; exit 3";
    let (router, key) = cluster_app("hook", &[], &["sh", "-c", script]);
    post_json(&router, "/api/groups/glm53f/start", &key, "").await;
    let operation = finished(&router, &key).await;
    assert_eq!(operation["state"], "succeeded", "{operation}");
    let log: Vec<&str> = operation["log"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(Value::as_str)
        .collect();
    assert_eq!(log[0], format!("$ sh -c {script}"));
    assert_eq!(log[1], "purged for glm53f on spark-0 spark-1");
    assert_eq!(
        log[2],
        "the pre-start command failed (exit status: 3); starting anyway"
    );
    assert_eq!(log[3], "$ flare orbit run --name glm53f --detach");
}

#[tokio::test(flavor = "multi_thread")]
async fn the_log_stream_follows_one_launch() {
    let (router, key) = cluster_app("logs", &[], &[]);
    let (status, body) = get_json(&router, "/api/groups/glm53f/logs", Some(&key)).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(
        body["error"],
        "group glm53f is not running; name a retained launch"
    );
    post_json(&router, "/api/groups/glm53f/start", &key, "").await;
    assert_eq!(finished(&router, &key).await["state"], "succeeded");

    let request = axum::http::Request::builder()
        .uri("/api/groups/glm53f/logs")
        .header("authorization", format!("Bearer {key}"))
        .body(Body::empty())
        .unwrap();
    let response = router.clone().oneshot(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let mut body = response.into_body();
    let mut text = String::new();
    // The launch keeps running, so the stream stays open: read until the server line.
    while !text.contains("Start server") {
        let frame = tokio::time::timeout(Duration::from_secs(10), body.frame())
            .await
            .expect("a log event")
            .expect("an open stream")
            .unwrap();
        text.push_str(std::str::from_utf8(frame.data_ref().unwrap()).unwrap());
    }
    assert!(text.starts_with("event: line\ndata: [rank 0 spark-0] [ PENDING  ] Verify core."));
    drop(body);

    let (status, body) =
        get_json(&router, "/api/groups/glm53f/logs?launch=--help", Some(&key)).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(body["error"], "group glm53f has no launch --help");
}

#[tokio::test(flavor = "multi_thread")]
async fn logs_open_immediately_while_a_launch_is_loading() {
    // Keep the launch in `loading` longer than LS_TTL (2s) so we verify the listing cache is
    // invalidated as soon as `operation.launch` appears.
    let (router, key) = cluster_app("loading-logs", &[("FAKE_FLARE_LOAD", "3.0")], &[]);
    let (status, _) = post_json(&router, "/api/groups/glm53f/start", &key, "").await;
    assert_eq!(status, StatusCode::ACCEPTED);

    let launch = {
        let mut found = None;
        for _ in 0..100 {
            let (_, body) = get_json(&router, "/api/operation", Some(&key)).await;
            if let Some(id) = body["operation"]["launch"].as_str() {
                assert_eq!(body["operation"]["phase"], "loading");
                found = Some(id.to_owned());
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        found.expect("operation.launch to be populated during loading")
    };

    let request = axum::http::Request::builder()
        .uri(format!("/api/groups/glm53f/logs?launch={launch}"))
        .header("authorization", format!("Bearer {key}"))
        .body(Body::empty())
        .unwrap();
    let response = router.clone().oneshot(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let mut body = response.into_body();
    let frame = tokio::time::timeout(Duration::from_secs(5), body.frame())
        .await
        .expect("a log event")
        .expect("an open stream")
        .unwrap();
    let text = std::str::from_utf8(frame.data_ref().unwrap()).unwrap();
    assert!(text.contains("Verify core."), "{text}");
}

#[tokio::test(flavor = "multi_thread")]
async fn pre_start_timeout_cleans_up_and_continues() {
    let directory =
        std::env::temp_dir().join(format!("chaldea-control-timeout-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&directory);
    let mut keys = Keys::open(&directory).unwrap();
    let secret = keys.create("aurora").unwrap();
    let flare = Flare::cli(
        PathBuf::from(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fake-flare")),
        Some("sparks".into()),
        vec![
            (
                "FAKE_FLARE_STATE".to_owned(),
                directory.join("cluster").display().to_string(),
            ),
            ("FAKE_FLARE_PERIOD".to_owned(), "0.1".to_owned()),
            ("FAKE_FLARE_LOAD".to_owned(), "0.3".to_owned()),
        ],
    );
    let config = Config {
        pre_start: vec!["sh".into(), "-c".into(), "echo starting; sleep 30".into()],
        pre_start_timeout_seconds: 1,
        start_timeout_seconds: 20,
        ..Config::default()
    };
    let store = Arc::new(Store::new());
    tokio::spawn(crate::metrics::supervise(flare.clone(), store.clone()));
    let state_dir = directory.join("state");
    let app = App::new(config, flare, store, keys, None, state_dir.clone());
    let router = router(Arc::new(app));

    let (status, _) = post_json(&router, "/api/groups/glm53f/start", &secret, "").await;
    assert_eq!(status, StatusCode::ACCEPTED);
    let operation = finished(&router, &secret).await;
    assert_eq!(operation["state"], "succeeded", "{operation}");
    let log: Vec<&str> = operation["log"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(Value::as_str)
        .collect();
    assert!(
        log.contains(&"the pre-start command did not finish within 1 s; starting anyway"),
        "{log:?}"
    );
    // Audit log was written asynchronously for both requested and finished events.
    let audit = std::fs::read_to_string(state_dir.join("audit.jsonl")).unwrap();
    assert_eq!(audit.lines().count(), 2, "{audit}");
}

#[tokio::test(flavor = "multi_thread")]
async fn start_succeeds_via_one_shot_metrics_when_stream_is_down() {
    let directory =
        std::env::temp_dir().join(format!("chaldea-control-fallback-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&directory);
    let mut keys = Keys::open(&directory).unwrap();
    let secret = keys.create("aurora").unwrap();
    let flare = Flare::cli(
        PathBuf::from(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fake-flare")),
        Some("sparks".into()),
        vec![
            (
                "FAKE_FLARE_STATE".to_owned(),
                directory.join("cluster").display().to_string(),
            ),
            ("FAKE_FLARE_LOAD".to_owned(), "0.2".to_owned()),
        ],
    );
    // Intentionally do NOT spawn `metrics::supervise`: `store.alive()` stays false until
    // one-shot `flare orbit metrics` delivers samples.
    let store = Arc::new(Store::new());
    let app = App::new(
        Config {
            start_timeout_seconds: 20,
            ..Config::default()
        },
        flare,
        store,
        keys,
        None,
        directory.join("state"),
    );
    let router = router(Arc::new(app));

    let (status, _) = post_json(&router, "/api/groups/glm53f/start", &secret, "").await;
    assert_eq!(status, StatusCode::ACCEPTED);
    let operation = finished(&router, &secret).await;
    assert_eq!(operation["state"], "succeeded", "{operation}");
    assert_eq!(operation["phase"], "serving");
    let _ = std::fs::remove_dir_all(&directory);
}

#[tokio::test(flavor = "multi_thread")]
async fn running_operation_can_be_cancelled() {
    let directory =
        std::env::temp_dir().join(format!("chaldea-control-cancel-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&directory);
    let mut keys = Keys::open(&directory).unwrap();
    let secret = keys.create("aurora").unwrap();
    let flare = Flare::cli(
        PathBuf::from(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fake-flare")),
        Some("sparks".into()),
        vec![
            (
                "FAKE_FLARE_STATE".to_owned(),
                directory.join("cluster").display().to_string(),
            ),
            ("FAKE_FLARE_PERIOD".to_owned(), "0.1".to_owned()),
            ("FAKE_FLARE_LOAD".to_owned(), "0.3".to_owned()),
        ],
    );
    let state_dir = directory.join("state");
    let store = Arc::new(Store::new());
    tokio::spawn(crate::metrics::supervise(flare.clone(), store.clone()));
    let app = App::new(
        Config {
            pre_start: vec!["sh".into(), "-c".into(), "sleep 30".into()],
            pre_start_timeout_seconds: 60,
            start_timeout_seconds: 20,
            ..Config::default()
        },
        flare,
        store,
        keys,
        None,
        state_dir.clone(),
    );
    let router = router(Arc::new(app));

    // Cancelling when idle returns 409.
    let (status, _) = post_json(&router, "/api/operation/cancel", &secret, "").await;
    assert_eq!(status, StatusCode::CONFLICT);

    let (status, _) = post_json(&router, "/api/groups/glm53f/start", &secret, "").await;
    assert_eq!(status, StatusCode::ACCEPTED);
    tokio::time::sleep(Duration::from_millis(150)).await;

    let (status, _) = post_json(&router, "/api/operation/cancel", &secret, "").await;
    assert_eq!(status, StatusCode::ACCEPTED);

    let operation = finished(&router, &secret).await;
    assert_eq!(operation["state"], "cancelled", "{operation}");
    assert_eq!(operation["error"], "cancelled by aurora");
    let audit = std::fs::read_to_string(state_dir.join("audit.jsonl")).unwrap();
    assert!(audit.contains("\"event\":\"cancelled\""), "{audit}");
    let _ = std::fs::remove_dir_all(&directory);
}

#[tokio::test(flavor = "multi_thread")]
async fn unexpected_exit_records_last_crash_and_notifies() {
    let alerts = Arc::new(Mutex::new(Vec::<(String, String)>::new()));
    let alerts_ref = alerts.clone();
    let ntfy_app = axum::Router::new().route(
        "/alerts",
        axum::routing::post(move |headers: axum::http::HeaderMap, body: String| {
            let alerts_ref = alerts_ref.clone();
            async move {
                let title = headers
                    .get("title")
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or("")
                    .to_owned();
                alerts_ref.lock().unwrap().push((title, body));
                "ok"
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ntfy_addr = listener.local_addr().unwrap();
    let ntfy_server = tokio::spawn(async move {
        let _ = axum::serve(listener, ntfy_app).await;
    });

    let directory = std::env::temp_dir().join(format!("chaldea-crash-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&directory);
    let mut keys = Keys::open(&directory).unwrap();
    let secret = keys.create("aurora").unwrap();
    let flare = Flare::cli(
        PathBuf::from(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fake-flare")),
        Some("sparks".into()),
        Vec::new(),
    );
    let mut config = Config::default();
    config.notify.ntfy_url = Some(format!("http://{ntfy_addr}/alerts"));
    let store = Arc::new(crate::metrics::tests::recorded());
    let app = Arc::new(App::new(
        config,
        flare,
        store.clone(),
        keys,
        None,
        directory.join("state"),
    ));
    let watcher = control::spawn_exit_watcher(app.clone());

    // Simulate rank 0 dying with exit 137 (OOM kill) while no stop/switch operation ran.
    let mut crashed: Value = serde_json::from_str(
        include_str!("../../../tests/fixtures/metrics-watch.jsonl")
            .lines()
            .last()
            .unwrap(),
    )
    .unwrap();
    crashed["at"] = json!(crashed["at"].as_u64().unwrap() + 1000);
    for node in crashed["nodes"].as_array_mut().unwrap() {
        node["groups"][0]["running"] = json!(false);
        node["groups"][0]["exit"] = json!(137);
        node["groups"][0]["metrics"] = Value::Null;
        node["gpus"][0]["group"] = Value::Null;
    }
    store.ingest(&serde_json::from_value(crashed).unwrap());

    for _ in 0..40 {
        if !alerts.lock().unwrap().is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let received = alerts.lock().unwrap().clone();
    assert_eq!(received.len(), 1, "{received:?}");
    assert!(received[0].0.contains("glm53f"));
    assert!(received[0].1.contains("137"));

    let router = router(app);
    let (status, body) = get_json(&router, "/api/groups", Some(&secret)).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["last_crash"]["group"], "glm53f");
    assert_eq!(body["last_crash"]["exit"], 137);
    assert_eq!(body["last_crash"]["likely_oom"], true);
    assert!(
        body["last_crash"]["reason"]
            .as_str()
            .unwrap_or("")
            .contains("OOM"),
        "{body}"
    );
    assert!(
        body["last_crash"]["node_memory_free"]["spark-0"].is_u64(),
        "{body}"
    );
    assert!(received[0].0.contains("OOM-killed"), "{received:?}");

    watcher.abort();
    ntfy_server.abort();
    let _ = std::fs::remove_dir_all(&directory);
}

#[tokio::test(flavor = "multi_thread")]
async fn busy_group_drains_gracefully_and_stops_once_idle() {
    let directory = std::env::temp_dir().join(format!("chaldea-drain-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&directory);
    let mut keys = Keys::open(&directory).unwrap();
    let secret = keys.create("aurora").unwrap();
    let flare = Flare::cli(
        PathBuf::from(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fake-flare")),
        Some("sparks".into()),
        vec![
            (
                "FAKE_FLARE_STATE".to_owned(),
                directory.join("cluster").display().to_string(),
            ),
            ("FAKE_FLARE_PERIOD".to_owned(), "0.1".to_owned()),
            ("FAKE_FLARE_LOAD".to_owned(), "0.1".to_owned()),
        ],
    );
    let state_dir = directory.join("state");
    let store = Arc::new(Store::new());
    let app = Arc::new(App::new(
        Config {
            start_timeout_seconds: 20,
            ..Config::default()
        },
        flare.clone(),
        store.clone(),
        keys,
        None,
        state_dir,
    ));
    let router = router(app.clone());

    // Start glm53f on the fake cluster first.
    let (status, _) = post_json(&router, "/api/groups/glm53f/start", &secret, "").await;
    assert_eq!(status, StatusCode::ACCEPTED);
    let op = finished(&router, &secret).await;
    assert_eq!(op["state"], "succeeded", "{op}");

    // Inject a busy live sample (2 active requests) and keep the stream marked alive.
    let mut busy_sample = flare.metrics_once().await.unwrap();
    for node in &mut busy_sample.nodes {
        for g in &mut node.groups {
            if g.name == "glm53f"
                && g.rank == 0
                && let Some(m) = g.metrics.as_mut()
            {
                g.metrics_at = Some(g.metrics_at.unwrap_or(busy_sample.at) + 1000);
                m.active = 2;
                m.pending = 1;
            }
        }
    }
    store.ingest(&busy_sample);

    // Plain stop is refused with 409 busy.
    let (status, body) = post_json(&router, "/api/groups/glm53f/stop", &secret, "{}").await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["busy"]["active"], 2);

    // Drain stop accepts 202 in phase "draining".
    let (status, body) = post_json(
        &router,
        "/api/groups/glm53f/stop",
        &secret,
        r#"{"drain":true,"drain_timeout_seconds":10}"#,
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    assert_eq!(body["operation"]["phase"], "draining");

    // Clear active/pending requests on the next sample; drain finishes and stops the group.
    tokio::time::sleep(Duration::from_millis(150)).await;
    let mut idle_sample = busy_sample.clone();
    idle_sample.at += 1000;
    for node in &mut idle_sample.nodes {
        for g in &mut node.groups {
            if g.name == "glm53f"
                && g.rank == 0
                && let Some(m) = g.metrics.as_mut()
            {
                g.metrics_at = Some(g.metrics_at.unwrap_or(idle_sample.at) + 1000);
                m.active = 0;
                m.pending = 0;
            }
        }
    }
    store.ingest(&idle_sample);

    let op = finished(&router, &secret).await;
    assert_eq!(op["state"], "succeeded", "{op}");
    assert_eq!(op["phase"], "stopped", "{op}");
    let log_joined = op["log"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(Value::as_str)
        .collect::<Vec<_>>()
        .join("\n");
    assert!(log_joined.contains("draining glm53f"), "{log_joined}");
    assert!(log_joined.contains("drained glm53f"), "{log_joined}");

    let _ = std::fs::remove_dir_all(&directory);
}

#[tokio::test(flavor = "multi_thread")]
async fn benchmark_runs_astrolabe_and_captures_report_and_discord_card() {
    use std::os::unix::fs::PermissionsExt;
    let directory = std::env::temp_dir().join(format!("chaldea-bench-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&directory);
    std::fs::create_dir_all(&directory).unwrap();
    let fake_astrolabe = directory.join("fake-astrolabe");
    std::fs::write(
            &fake_astrolabe,
            "#!/bin/sh\n\
             if [ \"$1\" = \"--version\" ]; then echo 'astrolabe 0.1.0'; exit 0; fi\n\
             if [ \"$1\" = \"discord\" ]; then echo '## Astrolabe Summary'; echo 'Smoke 15/15'; exit 0; fi\n\
             if [ \"$1\" = \"run\" ]; then\n\
               out=''\n\
               while [ $# -gt 0 ]; do\n\
                 if [ \"$1\" = \"--json\" ]; then shift; out=\"$1\"; fi\n\
                 shift\n\
               done\n\
               echo 'running smoke suite...'\n\
               printf '{\"smoke\":{\"passed\":15,\"total\":15}}' > \"$out\"\n\
               exit 0\n\
             fi\n\
             exit 1\n",
        )
        .unwrap();
    std::fs::set_permissions(&fake_astrolabe, std::fs::Permissions::from_mode(0o755)).unwrap();

    let mut keys = Keys::open(&directory).unwrap();
    let secret = keys.create("aurora").unwrap();
    let flare = Flare::cli(
        PathBuf::from(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fake-flare")),
        Some("sparks".into()),
        Vec::new(),
    );
    let mut config = Config::default();
    config.astrolabe.program = fake_astrolabe;
    let app = App::new(
        config,
        flare,
        Arc::new(crate::metrics::tests::recorded()),
        keys,
        None,
        directory.join("state"),
    );
    let router = router(Arc::new(app));

    let (status, body) = get_json(&router, "/api/benchmark", Some(&secret)).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["available"], true);
    assert_eq!(body["version"], "astrolabe 0.1.0");

    let (status, _) = post_json(&router, "/api/benchmark", &secret, r#"{"profile":"bogus"}"#).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    let (status, body) = post_json(
        &router,
        "/api/benchmark",
        &secret,
        r#"{"profile":"quick","suites":["smoke"]}"#,
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");

    let mut finished_bench = Value::Null;
    for _ in 0..80 {
        let (_, body) = get_json(&router, "/api/benchmark", Some(&secret)).await;
        if body["current"]["state"] != "running" {
            finished_bench = body;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(
        finished_bench["current"]["state"], "succeeded",
        "{finished_bench}"
    );
    assert_eq!(finished_bench["current"]["report"]["smoke"]["passed"], 15);
    assert!(
        finished_bench["current"]["discord_card"]
            .as_str()
            .unwrap()
            .contains("Smoke 15/15")
    );
    assert_eq!(finished_bench["history"].as_array().unwrap().len(), 1);
    let _ = std::fs::remove_dir_all(&directory);
}

#[tokio::test(flavor = "multi_thread")]
async fn concurrent_starts_allow_only_one_and_reject_the_racer() {
    let (router, secret) = cluster_app("race-start", &[], &[]);
    let (res_a, res_b) = tokio::join!(
        post_json(&router, "/api/groups/glm53f/start", &secret, ""),
        post_json(&router, "/api/groups/glm53f/start", &secret, ""),
    );
    let mut statuses = [res_a.0, res_b.0];
    statuses.sort_by_key(|s| s.as_u16());
    assert_eq!(
        statuses,
        [StatusCode::ACCEPTED, StatusCode::CONFLICT],
        "expected exactly one 202 and one 409, got {res_a:?} / {res_b:?}"
    );
    let op = finished(&router, &secret).await;
    assert_eq!(op["state"], "succeeded", "{op}");
}

#[tokio::test(flavor = "multi_thread")]
async fn cancellation_during_graceful_drain_aborts_cleanly() {
    let directory =
        std::env::temp_dir().join(format!("chaldea-drain-cancel-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&directory);
    let mut keys = Keys::open(&directory).unwrap();
    let secret = keys.create("aurora").unwrap();
    let flare = Flare::cli(
        PathBuf::from(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fake-flare")),
        Some("sparks".into()),
        vec![
            (
                "FAKE_FLARE_STATE".to_owned(),
                directory.join("cluster").display().to_string(),
            ),
            ("FAKE_FLARE_PERIOD".to_owned(), "0.1".to_owned()),
            ("FAKE_FLARE_LOAD".to_owned(), "0.1".to_owned()),
        ],
    );
    let store = Arc::new(Store::new());
    let app = Arc::new(App::new(
        Config {
            start_timeout_seconds: 20,
            ..Config::default()
        },
        flare.clone(),
        store.clone(),
        keys,
        None,
        directory.join("state"),
    ));
    let router = router(app);

    let (status, _) = post_json(&router, "/api/groups/glm53f/start", &secret, "").await;
    assert_eq!(status, StatusCode::ACCEPTED);
    assert_eq!(finished(&router, &secret).await["state"], "succeeded");

    // Keep group busy so drain waits until cancelled.
    let mut busy_sample = flare.metrics_once().await.unwrap();
    for node in &mut busy_sample.nodes {
        for g in &mut node.groups {
            if g.name == "glm53f"
                && g.rank == 0
                && let Some(m) = g.metrics.as_mut()
            {
                g.metrics_at = Some(g.metrics_at.unwrap_or(busy_sample.at) + 1000);
                m.active = 3;
                m.pending = 2;
            }
        }
    }
    store.ingest(&busy_sample);

    let (status, body) = post_json(
        &router,
        "/api/groups/glm53f/stop",
        &secret,
        r#"{"drain":true,"drain_timeout_seconds":30}"#,
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    assert_eq!(body["operation"]["phase"], "draining");

    let (c_status, c_body) = post_json(&router, "/api/operation/cancel", &secret, "").await;
    assert_eq!(c_status, StatusCode::ACCEPTED, "{c_body}");

    let op = finished(&router, &secret).await;
    assert_eq!(op["state"], "cancelled", "{op}");
    let _ = std::fs::remove_dir_all(&directory);
}

#[tokio::test(flavor = "multi_thread")]
async fn fleet_down_enforces_scope_reports_active_workloads_and_unloads_idle_fleet() {
    let dir = std::env::temp_dir().join(format!("chaldea-fleet-down-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let state = dir.join("cluster");
    std::fs::create_dir_all(&state).unwrap();

    let mut cfg = Config {
        flare: PathBuf::from(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fake-flare")),
        orbit_backend: crate::config::OrbitBackend::Cli,
        start_timeout_seconds: 20,
        ..Config::default()
    };
    cfg.ups.enabled = false;
    let flare = Flare::cli(
        cfg.flare.clone(),
        Some("sparks".into()),
        vec![
            ("FAKE_FLARE_STATE".into(), state.display().to_string()),
            ("FAKE_FLARE_LOAD".into(), "0.1".into()),
            ("FAKE_FLARE_PERIOD".into(), "0.05".into()),
        ],
    );
    let store = Arc::new(Store::new());
    let mut keys = Keys::open(&dir).unwrap();
    let read_key = keys
        .create_with_options("reader", KeyScope::Read, None)
        .unwrap();
    let ctrl_key = keys
        .create_with_options("operator", KeyScope::Control, None)
        .unwrap();
    let app = Arc::new(App::new(
        cfg,
        flare.clone(),
        store.clone(),
        keys,
        None,
        dir.join("uplink-state"),
    ));
    let watcher = tokio::spawn(crate::metrics::supervise(flare, store.clone()));
    let router = router(app.clone());

    // 1. Read-scoped key is forbidden (`POST /api/fleet/down` requires `control`).
    let (st, _) = post_json(&router, "/api/fleet/down", &read_key, "{}").await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    // 2. Idle cluster returns 200 with `already_idle: true` and releases its pre-acquired lease.
    let (st, body) = post_json(&router, "/api/fleet/down", &ctrl_key, "{}").await;
    assert_eq!(st, StatusCode::OK, "{body}");
    assert_eq!(body["already_idle"], true);
    assert!(
        app.fleet_lease.current().is_none(),
        "already_idle must release FleetLease"
    );

    // 2b. External FleetLease holder blocks `fleet_down` with 409 `fleet is busy` BEFORE probing,
    //     and dropping the external holder leaves no wedged lease behind (C-2).
    {
        let held = app
            .fleet_lease
            .try_acquire("maintenance", "test-upgrade")
            .unwrap();
        let (st, busy_lease) = post_json(&router, "/api/fleet/down", &ctrl_key, "{}").await;
        assert_eq!(st, StatusCode::CONFLICT, "{busy_lease}");
        assert!(
            busy_lease["error"]
                .as_str()
                .unwrap_or("")
                .contains("fleet is busy"),
            "{busy_lease}"
        );
        drop(held);
    }
    assert!(app.fleet_lease.current().is_none());
    let (st, after_drop) = post_json(&router, "/api/fleet/down", &ctrl_key, "{}").await;
    assert_eq!(st, StatusCode::OK, "{after_drop}");
    assert_eq!(after_drop["already_idle"], true);
    assert!(app.fleet_lease.current().is_none());

    // 3. Start a group so the fleet has a running workload.
    let (st, start_body) = post_json(&router, "/api/groups/glm53f/start", &ctrl_key, "{}").await;
    assert_eq!(st, StatusCode::ACCEPTED, "{start_body}");
    let op = finished(&router, &ctrl_key).await;
    assert_eq!(op["state"], "succeeded", "{op}");

    // Stop the synthetic watcher before injecting deterministic active/idle samples.
    watcher.abort();

    // 4. Inject active requests on `glm53f` -> `POST /api/fleet/down` refuses with 409 and lists it.
    let live_launch = op["launch"].as_str().unwrap().to_owned();
    store.ingest(&crate::flare::Sample {
        cluster: "sparks".into(),
        at: 1_900_000_000_000,
        nodes: vec![crate::flare::SampleNode {
            name: "spark-0".into(),
            reachable: true,
            error: None,
            gpus: vec![],
            groups: vec![crate::flare::SampleGroup {
                id: live_launch.clone(),
                name: "glm53f".into(),
                rank: 0,
                running: true,
                exit: None,
                uptime_seconds: 10,
                metrics_at: Some(1_900_000_000_000),
                metrics: Some(crate::flare::Counters {
                    prefill_tokens: 100,
                    generated_tokens: 50,
                    active: 2,
                    pending: 1,
                    ..crate::flare::Counters::default()
                }),
                model: Some("GLM-5.3".into()),
            }],
        }],
    });
    let (st, busy_body) = post_json(&router, "/api/fleet/down", &ctrl_key, "{}").await;
    assert_eq!(st, StatusCode::CONFLICT, "{busy_body}");
    let active_list = busy_body["active_workloads"].as_array().unwrap();
    assert!(
        active_list
            .iter()
            .any(|v| v.as_str().unwrap_or("").contains("glm53f")),
        "{busy_body}"
    );
    assert!(
        app.fleet_lease.current().is_none(),
        "409 FleetActive must release FleetLease"
    );

    // 4b. Pre-header in-flight OpenAI router request blocks `fleet_down` with 409 naming
    //     `OpenAI router`, and releases FleetLease on refusal (C-2).
    {
        let _inflight = app.openai.acquire_inflight("glm53f");
        let (st, oai_busy) = post_json(&router, "/api/fleet/down", &ctrl_key, "{}").await;
        assert_eq!(st, StatusCode::CONFLICT, "{oai_busy}");
        assert!(
            oai_busy["active_workloads"]
                .as_array()
                .is_some_and(|arr| arr
                    .iter()
                    .any(|v| v.as_str().unwrap_or("").contains("OpenAI router"))),
            "{oai_busy}"
        );
    }
    assert!(app.fleet_lease.current().is_none());

    // 5. Register:
    //    - one controllable `command` service (mock `/health` = 200, stop sleeps briefly & touches marker),
    //    - one `monitor` service (mock `/health` = 200), and
    //    - a start-only legacy `[comfy]` (non-empty `start`, empty `stop`, mock endpoints = 200).
    //    `POST /api/fleet/down` stops ONLY `embed-svc` + idle `glm53f`, holds FleetLease while
    //    Running, ignores both `obs-mon` and start-only `comfy` (C-1, C-2), and `GET /api/metrics`
    //    includes `services` so Aurora never clobbers the Down Fleet bar (#3, #4, #5).
    let svc_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let svc_addr = svc_listener.local_addr().unwrap();
    let svc_router = axum::Router::new()
        .route(
            "/health",
            axum::routing::get(|| async { (StatusCode::OK, "ok") }),
        )
        .route(
            "/system_stats",
            axum::routing::get(|| async { (StatusCode::OK, r#"{"devices":[]}"#) }),
        )
        .route(
            "/queue",
            axum::routing::get(|| async {
                (StatusCode::OK, r#"{"queue_running":[],"queue_pending":[]}"#)
            }),
        );
    let svc_srv = tokio::spawn(async move {
        let _ = axum::serve(svc_listener, svc_router).await;
    });
    let stop_marker = dir.join("svc-stopped");
    let mut cfg_svc = app.config.clone();
    cfg_svc.comfy = Some(crate::config::ComfyConfig {
        url: format!("http://{svc_addr}"),
        start: vec!["true".into()],
        stop: vec![],
        ..crate::config::ComfyConfig::default()
    });
    cfg_svc.services = vec![
        ServiceConfig {
            id: "embed-svc".into(),
            name: Some("Embedder".into()),
            kind: crate::config::ServiceKind::Http,
            driver: crate::config::ServiceDriver::Command,
            node: Some("localhost".into()),
            url: format!("http://{svc_addr}"),
            health_path: Some("/health".into()),
            start: vec!["true".into()],
            stop: vec![
                "sh".into(),
                "-c".into(),
                format!("sleep 0.25 && touch '{}'", stop_marker.display()),
            ],
            ..ServiceConfig::default()
        },
        ServiceConfig {
            id: "obs-mon".into(),
            name: Some("Observer".into()),
            kind: crate::config::ServiceKind::Http,
            driver: crate::config::ServiceDriver::Monitor,
            node: Some("localhost".into()),
            url: format!("http://{svc_addr}"),
            health_path: Some("/health".into()),
            ..ServiceConfig::default()
        },
    ];
    let flare2 = Flare::cli(
        cfg_svc.flare.clone(),
        Some("sparks".into()),
        vec![
            ("FAKE_FLARE_STATE".into(), state.display().to_string()),
            ("FAKE_FLARE_LOAD".into(), "0.1".into()),
            ("FAKE_FLARE_PERIOD".into(), "0.05".into()),
        ],
    );
    let keys2 = Keys::open(&dir).unwrap();
    let app2 = Arc::new(App::new(
        cfg_svc,
        flare2,
        store.clone(),
        keys2,
        None,
        dir.join("uplink-state-2"),
    ));
    let router2 = super::router(app2.clone());

    // Clear active requests on `glm53f` -> `POST /api/fleet/down` returns 202 and stops both
    // `embed-svc` and `glm53f` while leaving `obs-mon` untouched.
    store.ingest(&crate::flare::Sample {
        cluster: "sparks".into(),
        at: 1_900_000_005_000,
        nodes: vec![crate::flare::SampleNode {
            name: "spark-0".into(),
            reachable: true,
            error: None,
            gpus: vec![],
            groups: vec![crate::flare::SampleGroup {
                id: live_launch,
                name: "glm53f".into(),
                rank: 0,
                running: true,
                exit: None,
                uptime_seconds: 15,
                metrics_at: Some(1_900_000_005_000),
                metrics: Some(crate::flare::Counters {
                    prefill_tokens: 100,
                    generated_tokens: 50,
                    active: 0,
                    pending: 0,
                    ..crate::flare::Counters::default()
                }),
                model: Some("GLM-5.3".into()),
            }],
        }],
    });
    let (st, down_body) = post_json(&router2, "/api/fleet/down", &ctrl_key, "{}").await;
    assert_eq!(st, StatusCode::ACCEPTED, "{down_body}");
    assert_eq!(down_body["already_idle"], false);
    assert_eq!(down_body["stopping_groups"], json!(["glm53f"]));
    assert_eq!(down_body["stopping_services"], json!(["embed-svc"]));
    assert_eq!(
        app2.fleet_lease.current().map(|h| h.owner),
        Some("control"),
        "FleetLease must remain held by control while the Down Fleet operation is Running"
    );
    let done = finished(&router2, &ctrl_key).await;
    assert_eq!(done["state"], "succeeded", "{done}");
    assert!(
        app2.fleet_lease.current().is_none(),
        "FleetLease must release once Down Fleet finishes"
    );
    assert!(
        stop_marker.exists(),
        "controllable service stop command must have executed"
    );

    // `GET /api/metrics` includes `services` so Aurora history refresh never clobbers service state.
    let (st, metrics_body) = get_json(&router2, "/api/metrics?window=60", Some(&read_key)).await;
    assert_eq!(st, StatusCode::OK, "{metrics_body}");
    assert!(
        metrics_body["services"]
            .as_array()
            .is_some_and(|arr| arr.iter().any(|s| s["id"] == "embed-svc")),
        "{metrics_body}"
    );

    // 5b. A controllable service whose `stop` command exits non-zero marks the operation `failed` (#5).
    let mut cfg_fail = app.config.clone();
    cfg_fail.services = vec![ServiceConfig {
        id: "broken-svc".into(),
        name: Some("Broken".into()),
        kind: crate::config::ServiceKind::Http,
        driver: crate::config::ServiceDriver::Command,
        node: Some("localhost".into()),
        url: format!("http://{svc_addr}"),
        health_path: Some("/health".into()),
        start: vec!["true".into()],
        stop: vec!["false".into()],
        ..ServiceConfig::default()
    }];
    let flare_fail = Flare::cli(
        cfg_fail.flare.clone(),
        Some("sparks".into()),
        vec![("FAKE_FLARE_STATE".into(), state.display().to_string())],
    );
    let keys_fail = Keys::open(&dir).unwrap();
    let app_fail = Arc::new(App::new(
        cfg_fail,
        flare_fail,
        Arc::new(Store::new()),
        keys_fail,
        None,
        dir.join("uplink-state-fail"),
    ));
    let router_fail = super::router(app_fail);
    let (st, fail_body) = post_json(&router_fail, "/api/fleet/down", &ctrl_key, "{}").await;
    assert_eq!(st, StatusCode::ACCEPTED, "{fail_body}");
    assert_eq!(fail_body["stopping_services"], json!(["broken-svc"]));
    let failed_done = finished(&router_fail, &ctrl_key).await;
    assert_eq!(failed_done["state"], "failed", "{failed_done}");
    svc_srv.abort();

    // 6. Unreachable node in `flare orbit ls` must refuse with 409 rather than claim `already_idle` (#1).
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let bad_flare = dir.join("fake-flare-unreach.sh");
        let unreach_ls = json!({
            "cluster": "sparks",
            "saved": [],
            "nodes": [
                {"name": "spark-0", "reachable": true, "groups": []},
                {"name": "spark-3", "reachable": false, "groups": []}
            ]
        })
        .to_string();
        std::fs::write(
            &bad_flare,
            format!("#!/usr/bin/env bash\ncat <<'JSON'\n{unreach_ls}\nJSON\n"),
        )
        .unwrap();
        let mut perms = std::fs::metadata(&bad_flare).unwrap().permissions();
        perms.set_mode(0o755);
        std::fs::set_permissions(&bad_flare, perms).unwrap();
        let mut cfg_unreach = app.config.clone();
        cfg_unreach.flare = bad_flare;
        let flare_u = Flare::cli(cfg_unreach.flare.clone(), Some("sparks".into()), Vec::new());
        let keys_u = Keys::open(&dir).unwrap();
        let app_u = Arc::new(App::new(
            cfg_unreach,
            flare_u,
            Arc::new(Store::new()),
            keys_u,
            None,
            dir.join("uplink-state-u"),
        ));
        let router_u = super::router(app_u);
        let (st, u_body) = post_json(&router_u, "/api/fleet/down", &ctrl_key, "{}").await;
        assert_eq!(st, StatusCode::CONFLICT, "{u_body}");
        assert!(
            u_body["error"].as_str().unwrap_or("").contains("spark-3"),
            "{u_body}"
        );
    }

    let _ = std::fs::remove_dir_all(&dir);
}
