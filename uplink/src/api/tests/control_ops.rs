use super::*;

#[tokio::test(flavor = "multi_thread")]
async fn a_group_is_started_switched_and_stopped() {
    let ta = cluster_app("flow", &[], &[]);
    let (router, key) = (ta.router.clone(), ta.key.clone());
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
    let ta = cluster_app("fail", &[("FAKE_FLARE_FAIL", "dsv4f")], &[]);
    let (router, key) = (ta.router.clone(), ta.key.clone());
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
    let ta = cluster_app("busy", &[("FAKE_FLARE_ACTIVE", "3")], &[]);
    let (router, key) = (ta.router.clone(), ta.key.clone());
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
    let ta = cluster_app("hook", &[], &["sh", "-c", script]);
    let (router, key) = (ta.router.clone(), ta.key.clone());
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
    let ta = cluster_app("logs", &[], &[]);
    let (router, key) = (ta.router.clone(), ta.key.clone());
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
    let ta = cluster_app("loading-logs", &[("FAKE_FLARE_LOAD", "3.0")], &[]);
    let (router, key) = (ta.router.clone(), ta.key.clone());
    let (status, _) = post_json(&router, "/api/groups/glm53f/start", &key, "").await;
    assert_eq!(status, StatusCode::ACCEPTED);

    let body = wait_for_json(&router, "/api/operation", Some(&key), |b| {
        b["operation"]["launch"].is_string()
    })
    .await;
    assert_eq!(body["operation"]["phase"], "loading");
    let launch = body["operation"]["launch"].as_str().unwrap().to_owned();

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
    let ta = TestApp::builder("control-timeout")
        .supervised_cluster(&[("FAKE_FLARE_LOAD", "0.3")])
        .with_config(|c| {
            c.pre_start = vec!["sh".into(), "-c".into(), "echo starting; sleep 30".into()];
            c.pre_start_timeout_seconds = 1;
        })
        .build();

    let (status, _) = post_json(&ta.router, "/api/groups/glm53f/start", &ta.key, "").await;
    assert_eq!(status, StatusCode::ACCEPTED);
    let operation = finished(&ta.router, &ta.key).await;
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
    let audit = std::fs::read_to_string(ta.state_dir.join("audit.jsonl")).unwrap();
    assert_eq!(audit.lines().count(), 2, "{audit}");
    ta.cleanup();
}

#[tokio::test(flavor = "multi_thread")]
async fn start_succeeds_via_one_shot_metrics_when_stream_is_down() {
    let dir = temp_test_dir("control-fallback");
    let flare = fake_flare(vec![
        (
            "FAKE_FLARE_STATE".to_owned(),
            dir.join("cluster").display().to_string(),
        ),
        ("FAKE_FLARE_LOAD".to_owned(), "0.2".to_owned()),
    ]);
    // Intentionally do NOT spawn `metrics::supervise`: `store.alive()` stays false until
    // one-shot `flare orbit metrics` delivers samples.
    let ta = TestApp::builder("control-fallback")
        .dir(dir)
        .flare(flare)
        .with_config(|c| c.start_timeout_seconds = 20)
        .build();

    let (status, _) = post_json(&ta.router, "/api/groups/glm53f/start", &ta.key, "").await;
    assert_eq!(status, StatusCode::ACCEPTED);
    let operation = finished(&ta.router, &ta.key).await;
    assert_eq!(operation["state"], "succeeded", "{operation}");
    assert_eq!(operation["phase"], "serving");
    ta.cleanup();
}

#[tokio::test(flavor = "multi_thread")]
async fn running_operation_can_be_cancelled() {
    let ta = TestApp::builder("control-cancel")
        .supervised_cluster(&[("FAKE_FLARE_LOAD", "0.3")])
        .with_config(|c| {
            c.pre_start = vec!["sh".into(), "-c".into(), "sleep 30".into()];
            c.pre_start_timeout_seconds = 60;
        })
        .build();

    // Cancelling when idle returns 409.
    let (status, _) = post_json(&ta.router, "/api/operation/cancel", &ta.key, "").await;
    assert_eq!(status, StatusCode::CONFLICT);

    let (status, _) = post_json(&ta.router, "/api/groups/glm53f/start", &ta.key, "").await;
    assert_eq!(status, StatusCode::ACCEPTED);
    tokio::time::sleep(Duration::from_millis(150)).await;

    let (status, _) = post_json(&ta.router, "/api/operation/cancel", &ta.key, "").await;
    assert_eq!(status, StatusCode::ACCEPTED);

    let operation = finished(&ta.router, &ta.key).await;
    assert_eq!(operation["state"], "cancelled", "{operation}");
    assert_eq!(operation["error"], "cancelled by aurora");
    let audit = std::fs::read_to_string(ta.state_dir.join("audit.jsonl")).unwrap();
    assert!(audit.contains("\"event\":\"cancelled\""), "{audit}");
    ta.cleanup();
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

    let store = Arc::new(crate::metrics::tests::recorded());
    let ta = TestApp::builder("crash")
        .with_config(|c| c.notify.ntfy_url = Some(format!("http://{ntfy_addr}/alerts")))
        .store(store.clone())
        .build();
    let watcher = control::spawn_exit_watcher(ta.app.clone());

    // Simulate rank 0 dying with exit 137 (OOM kill) while no stop/switch operation ran.
    let mut crashed: Value = serde_json::from_str(
        include_str!("../../../tests/fixtures/metrics-watch.jsonl")
            .lines()
            .last()
            .unwrap(),
    )
    .unwrap();
    crashed["at"] = json!(crate::util::now_millis());
    for node in crashed["nodes"].as_array_mut().unwrap() {
        node["groups"][0]["running"] = json!(false);
        node["groups"][0]["exit"] = json!(137);
        node["groups"][0]["metrics"] = Value::Null;
        node["gpus"][0]["group"] = Value::Null;
    }
    store.ingest(&serde_json::from_value(crashed).unwrap());

    let received = wait_for(
        Duration::from_secs(2),
        DEFAULT_POLL_INTERVAL,
        "crash notification alert",
        || async {
            let got = alerts.lock().unwrap().clone();
            (!got.is_empty()).then_some(got)
        },
    )
    .await;
    assert_eq!(received.len(), 1, "{received:?}");
    assert!(received[0].0.contains("glm53f"));
    assert!(received[0].1.contains("137"));

    let (status, body) = get_json(&ta.router, "/api/groups", Some(&ta.key)).await;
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
    ta.cleanup();
}

#[tokio::test(flavor = "multi_thread")]
async fn busy_group_drains_gracefully_and_stops_once_idle() {
    let dir = temp_test_dir("drain");
    let flare = fake_flare(vec![
        (
            "FAKE_FLARE_STATE".to_owned(),
            dir.join("cluster").display().to_string(),
        ),
        ("FAKE_FLARE_PERIOD".to_owned(), "0.1".to_owned()),
        ("FAKE_FLARE_LOAD".to_owned(), "0.1".to_owned()),
    ]);
    let store = Arc::new(Store::new());
    let ta = TestApp::builder("drain")
        .dir(dir)
        .flare(flare.clone())
        .store(store.clone())
        .with_config(|c| c.start_timeout_seconds = 20)
        .build();

    // Start glm53f on the fake cluster first.
    let (status, _) = post_json(&ta.router, "/api/groups/glm53f/start", &ta.key, "").await;
    assert_eq!(status, StatusCode::ACCEPTED);
    let op = finished(&ta.router, &ta.key).await;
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
    let (status, body) = post_json(&ta.router, "/api/groups/glm53f/stop", &ta.key, "{}").await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["busy"]["active"], 2);

    // Drain stop accepts 202 in phase "draining".
    let (status, body) = post_json(
        &ta.router,
        "/api/groups/glm53f/stop",
        &ta.key,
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

    let op = finished(&ta.router, &ta.key).await;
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

    ta.cleanup();
}

#[tokio::test(flavor = "multi_thread")]
async fn benchmark_runs_astrolabe_and_captures_report_and_discord_card() {
    use std::os::unix::fs::PermissionsExt;
    let dir = temp_test_dir("bench");
    let fake_astrolabe = dir.join("fake-astrolabe");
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

    let ta = TestApp::builder("bench")
        .dir(dir)
        .with_config(|c| c.astrolabe.program = fake_astrolabe)
        .recorded_metrics()
        .build();

    let (status, body) = get_json(&ta.router, "/api/benchmark", Some(&ta.key)).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["available"], true);
    assert_eq!(body["version"], "astrolabe 0.1.0");

    let (status, _) = post_json(
        &ta.router,
        "/api/benchmark",
        &ta.key,
        r#"{"profile":"bogus"}"#,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    let (status, body) = post_json(
        &ta.router,
        "/api/benchmark",
        &ta.key,
        r#"{"profile":"quick","suites":["smoke"]}"#,
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");

    let finished_bench = wait_for_json(&ta.router, "/api/benchmark", Some(&ta.key), |body| {
        body["current"]["state"] != "running"
    })
    .await;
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
    ta.cleanup();
}

#[tokio::test(flavor = "multi_thread")]
async fn concurrent_starts_allow_only_one_and_reject_the_racer() {
    let ta = cluster_app("race-start", &[], &[]);
    let (router, secret) = (ta.router.clone(), ta.key.clone());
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
    let dir = temp_test_dir("drain-cancel");
    let flare = fake_flare(vec![
        (
            "FAKE_FLARE_STATE".to_owned(),
            dir.join("cluster").display().to_string(),
        ),
        ("FAKE_FLARE_PERIOD".to_owned(), "0.1".to_owned()),
        ("FAKE_FLARE_LOAD".to_owned(), "0.1".to_owned()),
    ]);
    let store = Arc::new(Store::new());
    let ta = TestApp::builder("drain-cancel")
        .dir(dir)
        .flare(flare.clone())
        .store(store.clone())
        .with_config(|c| c.start_timeout_seconds = 20)
        .build();

    let (status, _) = post_json(&ta.router, "/api/groups/glm53f/start", &ta.key, "").await;
    assert_eq!(status, StatusCode::ACCEPTED);
    assert_eq!(finished(&ta.router, &ta.key).await["state"], "succeeded");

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
        &ta.router,
        "/api/groups/glm53f/stop",
        &ta.key,
        r#"{"drain":true,"drain_timeout_seconds":30}"#,
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    assert_eq!(body["operation"]["phase"], "draining");

    let (c_status, c_body) = post_json(&ta.router, "/api/operation/cancel", &ta.key, "").await;
    assert_eq!(c_status, StatusCode::ACCEPTED, "{c_body}");

    let op = finished(&ta.router, &ta.key).await;
    assert_eq!(op["state"], "cancelled", "{op}");
    ta.cleanup();
}

#[tokio::test(flavor = "multi_thread")]
async fn fleet_down_enforces_scope_reports_active_workloads_and_unloads_idle_fleet() {
    let dir = temp_test_dir("fleet-down");
    let state = dir.join("cluster");
    std::fs::create_dir_all(&state).unwrap();

    let store = Arc::new(Store::new());
    let mut ta = TestApp::builder("fleet-down")
        .dir(dir.clone())
        .state_dir(dir.join("uplink-state"))
        .with_config(|cfg| {
            cfg.flare = fake_flare_path();
            cfg.orbit_backend = crate::config::OrbitBackend::Cli;
            cfg.start_timeout_seconds = 20;
            cfg.ups.enabled = false;
        })
        .supervised_cluster(&[("FAKE_FLARE_LOAD", "0.1"), ("FAKE_FLARE_PERIOD", "0.05")])
        .store(store.clone())
        .scoped_key("reader", KeyScope::Read)
        .scoped_key("operator", KeyScope::Control)
        .build();
    let read_key = ta.key("reader").to_owned();
    let ctrl_key = ta.key("operator").to_owned();

    // 1. Read-scoped key is forbidden (`POST /api/fleet/down` requires `control`).
    let (st, _) = post_json(&ta.router, "/api/fleet/down", &read_key, "{}").await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    // 2. Idle cluster returns 200 with `already_idle: true` and releases its pre-acquired lease.
    let (st, body) = post_json(&ta.router, "/api/fleet/down", &ctrl_key, "{}").await;
    assert_eq!(st, StatusCode::OK, "{body}");
    assert_eq!(body["already_idle"], true);
    assert!(
        ta.app.fleet_lease.current().is_none(),
        "already_idle must release FleetLease"
    );

    // 2b. External FleetLease holder blocks `fleet_down` with 409 `fleet is busy` BEFORE probing,
    //     and dropping the external holder leaves no wedged lease behind (C-2).
    {
        let held = ta
            .app
            .fleet_lease
            .try_acquire("maintenance", "test-upgrade")
            .unwrap();
        let (st, busy_lease) = post_json(&ta.router, "/api/fleet/down", &ctrl_key, "{}").await;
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
    assert!(ta.app.fleet_lease.current().is_none());
    let (st, after_drop) = post_json(&ta.router, "/api/fleet/down", &ctrl_key, "{}").await;
    assert_eq!(st, StatusCode::OK, "{after_drop}");
    assert_eq!(after_drop["already_idle"], true);
    assert!(ta.app.fleet_lease.current().is_none());

    // 3. Start a group so the fleet has a running workload.
    let (st, start_body) = post_json(&ta.router, "/api/groups/glm53f/start", &ctrl_key, "{}").await;
    assert_eq!(st, StatusCode::ACCEPTED, "{start_body}");
    let op = finished(&ta.router, &ctrl_key).await;
    assert_eq!(op["state"], "succeeded", "{op}");

    // Stop the synthetic watcher before injecting deterministic active/idle samples.
    ta.metrics_task.take().unwrap().abort();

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
                sleeping: false,
                sleep_level: None,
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
            agent: None,
        }],
    });
    let (st, busy_body) = post_json(&ta.router, "/api/fleet/down", &ctrl_key, "{}").await;
    assert_eq!(st, StatusCode::CONFLICT, "{busy_body}");
    let active_list = busy_body["active_workloads"].as_array().unwrap();
    assert!(
        active_list
            .iter()
            .any(|v| v.as_str().unwrap_or("").contains("glm53f")),
        "{busy_body}"
    );
    assert!(
        ta.app.fleet_lease.current().is_none(),
        "409 FleetActive must release FleetLease"
    );

    // 4b. Pre-header in-flight OpenAI router request blocks `fleet_down` with 409 naming
    //     `OpenAI router`, and releases FleetLease on refusal (C-2).
    {
        let _inflight = ta.app.openai.acquire_inflight("glm53f");
        let (st, oai_busy) = post_json(&ta.router, "/api/fleet/down", &ctrl_key, "{}").await;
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
    assert!(ta.app.fleet_lease.current().is_none());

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
    let mut cfg_svc = ta.app.config.clone();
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
    let ta2 = TestApp::builder("fleet-down-2")
        .dir(dir.clone())
        .state_dir(dir.join("uplink-state-2"))
        .config(cfg_svc)
        .flare(fake_flare(vec![
            ("FAKE_FLARE_STATE".into(), state.display().to_string()),
            ("FAKE_FLARE_LOAD".into(), "0.1".into()),
            ("FAKE_FLARE_PERIOD".into(), "0.05".into()),
        ]))
        .store(store.clone())
        .build();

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
                sleeping: false,
                sleep_level: None,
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
            agent: None,
        }],
    });
    let (st, down_body) = post_json(&ta2.router, "/api/fleet/down", &ctrl_key, "{}").await;
    assert_eq!(st, StatusCode::ACCEPTED, "{down_body}");
    assert_eq!(down_body["already_idle"], false);
    assert_eq!(down_body["stopping_groups"], json!(["glm53f"]));
    assert_eq!(down_body["stopping_services"], json!(["embed-svc"]));
    assert_eq!(
        ta2.app.fleet_lease.current().map(|h| h.owner),
        Some("control"),
        "FleetLease must remain held by control while the Down Fleet operation is Running"
    );
    let done = finished(&ta2.router, &ctrl_key).await;
    assert_eq!(done["state"], "succeeded", "{done}");
    assert!(
        ta2.app.fleet_lease.current().is_none(),
        "FleetLease must release once Down Fleet finishes"
    );
    assert!(
        stop_marker.exists(),
        "controllable service stop command must have executed"
    );

    // `GET /api/metrics` includes `services` so Aurora history refresh never clobbers service state.
    let (st, metrics_body) = get_json(&ta2.router, "/api/metrics?window=60", Some(&read_key)).await;
    assert_eq!(st, StatusCode::OK, "{metrics_body}");
    assert!(
        metrics_body["services"]
            .as_array()
            .is_some_and(|arr| arr.iter().any(|s| s["id"] == "embed-svc")),
        "{metrics_body}"
    );

    // 5b. A controllable service whose `stop` command exits non-zero marks the operation `failed` (#5).
    let mut cfg_fail = ta.app.config.clone();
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
    let ta_fail = TestApp::builder("fleet-down-fail")
        .dir(dir.clone())
        .state_dir(dir.join("uplink-state-fail"))
        .config(cfg_fail)
        .flare(fake_flare(vec![(
            "FAKE_FLARE_STATE".into(),
            state.display().to_string(),
        )]))
        .build();
    let (st, fail_body) = post_json(&ta_fail.router, "/api/fleet/down", &ctrl_key, "{}").await;
    assert_eq!(st, StatusCode::ACCEPTED, "{fail_body}");
    assert_eq!(fail_body["stopping_services"], json!(["broken-svc"]));
    let failed_done = finished(&ta_fail.router, &ctrl_key).await;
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
        let mut cfg_unreach = ta.app.config.clone();
        cfg_unreach.flare = bad_flare.clone();
        let ta_u = TestApp::builder("fleet-down-unreach")
            .dir(dir.clone())
            .state_dir(dir.join("uplink-state-u"))
            .config(cfg_unreach)
            .flare(Flare::cli(bad_flare, Some("sparks".into()), Vec::new()))
            .build();
        let (st, u_body) = post_json(&ta_u.router, "/api/fleet/down", &ctrl_key, "{}").await;
        assert_eq!(st, StatusCode::CONFLICT, "{u_body}");
        assert!(
            u_body["error"].as_str().unwrap_or("").contains("spark-3"),
            "{u_body}"
        );
    }

    ta.cleanup();
}

#[tokio::test(flavor = "multi_thread")]
async fn sleep_and_wake_routes_drive_orbit_commands_and_refresh_telemetry() {
    use std::os::unix::fs::PermissionsExt;

    let dir = temp_test_dir("sleep-wake-api");
    let marker = dir.join("sleeping");
    let script = dir.join("fake-flare-sleep.sh");
    let script_text = r#"#!/bin/sh
set -u
if [ "${1:-}" = "orbit" ]; then shift; fi
case "${1:-}" in
  ls)
    if [ -f "__MARKER__" ]; then level=$(cat "__MARKER__"); sleeping=true; else level=null; sleeping=false; fi
    cat <<JSON
{"cluster":"sparks","saved":[{"name":"glm53f","core":"/cores/glm53f","state":"running","model":"GLM-5.3","url":"http://192.0.2.10:7777","nodes":["spark-0"]}],"nodes":[{"name":"spark-0","reachable":true,"error":null,"groups":[{"id":"launch-1","name":"glm53f","rank":0,"running":true,"sleeping":$sleeping,"sleep_level":$level,"exit":null,"uptime_seconds":10,"model":"GLM-5.3"}]}]}
JSON
    ;;
  sleep)
    shift
    level=""
    while [ $# -gt 0 ]; do
      case "$1" in
        --level) level="$2"; shift 2 ;;
        --timeout) shift 2 ;;
        *) shift ;;
      esac
    done
    printf '%s' "$level" > "__MARKER__"
    echo "group launch-1 sleeping (level $level): reclaimed 10.0 GiB (25 ms)" >&2
    exit 0
    ;;
  wake)
    rm -f "__MARKER__"
    echo "group launch-1 awake: restored 10.0 GiB (20 ms)" >&2
    exit 0
    ;;
  metrics)
    if [ -f "__MARKER__" ]; then level=$(cat "__MARKER__"); sleeping=true; else level=null; sleeping=false; fi
    printf '{"cluster":"sparks","at":1,"nodes":[{"name":"spark-0","reachable":true,"error":null,"gpus":[],"groups":[{"id":"launch-1","name":"glm53f","rank":0,"running":true,"sleeping":%s,"sleep_level":%s,"exit":null,"uptime_seconds":10,"metrics_at":1,"metrics":{},"model":"GLM-5.3"}]}]}\n' "$sleeping" "$level"
    ;;
  *) exit 0 ;;
esac
"#
    .replace("__MARKER__", &marker.display().to_string());
    std::fs::write(&script, script_text).unwrap();
    let mut perms = std::fs::metadata(&script).unwrap().permissions();
    perms.set_mode(0o755);
    std::fs::set_permissions(&script, perms).unwrap();
    let state_dir = dir.join("state");
    std::fs::create_dir_all(&state_dir).unwrap();
    let ta = TestApp::builder("sleep-wake-api")
        .dir(dir.clone())
        .state_dir(state_dir)
        .with_config(|cfg| {
            cfg.flare = script.clone();
            cfg.orbit_backend = crate::config::OrbitBackend::Cli;
        })
        .flare(crate::flare::Flare::cli(script, None, Vec::new()))
        .scoped_key("reader", KeyScope::Read)
        .scoped_key("operator", KeyScope::Control)
        .build();
    let read_key = ta.key("reader").to_owned();
    let ctrl_key = ta.key("operator").to_owned();
    let router = ta.router.clone();

    let (status, _) = post_json(&router, "/api/groups/glm53f/sleep", &read_key, "{}").await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (status, _) = post_json(
        &router,
        "/api/groups/glm53f/sleep",
        &ctrl_key,
        r#"{"level":"3"}"#,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let (status, _) = post_json(
        &router,
        "/api/groups/glm53f/sleep",
        &ctrl_key,
        r#"{"timeout_seconds":0}"#,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    // No telemetry at all is the same unknown memory fact as `gpus: []`; explicit level 1 fails
    // closed even before the node's first sample.
    let (status, body) = post_json(
        &router,
        "/api/groups/glm53f/sleep",
        &ctrl_key,
        r#"{"level":1}"#,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");

    // A node with an empty GPU sample has unknown memory kind; explicit level-1 sleep must fail
    // closed instead of assuming discrete memory.
    let sample = serde_json::from_str(
        r#"{"cluster":"sparks","at":1,"nodes":[{"name":"spark-0","reachable":true,"error":null,"gpus":[],"groups":[]}]}"#,
    )
    .unwrap();
    ta.app.store.ingest(&sample);
    let (_, live) = get_json(&router, "/api/metrics", Some(&ctrl_key)).await;
    assert_eq!(live["nodes"]["spark-0"]["memory_kind"], "unknown", "{live}");
    let (status, body) = post_json(
        &router,
        "/api/groups/glm53f/sleep",
        &ctrl_key,
        r#"{"level":1}"#,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");

    // Auto resolves to level 2 without node telemetry, invokes `flare orbit sleep`, and refreshes
    // the live snapshot with sleeping=true and sleep_level=2.
    let (status, accepted) = post_json(
        &router,
        "/api/groups/glm53f/sleep",
        &ctrl_key,
        r#"{"level":"auto","timeout_seconds":30}"#,
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{accepted}");
    assert_eq!(accepted["operation"]["kind"], "sleep");
    let op = finished(&router, &ctrl_key).await;
    assert_eq!(op["state"], "succeeded", "{op}");
    assert_eq!(op["phase"], "sleeping", "{op}");
    let log = op["log"].as_array().unwrap();
    assert!(
        log.iter().any(|line| line
            .as_str()
            .unwrap_or("")
            .contains("flare orbit sleep --level 2 --timeout 30 glm53f")),
        "{op}"
    );
    assert_eq!(std::fs::read_to_string(&marker).unwrap(), "2");
    let (_, groups) = get_json(&router, "/api/groups", Some(&ctrl_key)).await;
    let launch = &groups["groups"][0]["launch"];
    assert_eq!(launch["sleeping"], true, "{groups}");
    assert_eq!(launch["sleep_level"], 2, "{groups}");
    let (_, live) = get_json(&router, "/api/metrics", Some(&ctrl_key)).await;
    assert_eq!(live["groups"]["glm53f"]["sleeping"], true, "{live}");
    assert_eq!(live["groups"]["glm53f"]["sleep_level"], 2, "{live}");

    // Sleeping again is refused; waking runs the wake command and clears sleep state.
    let (status, _) = post_json(&router, "/api/groups/glm53f/sleep", &ctrl_key, "{}").await;
    assert_eq!(status, StatusCode::CONFLICT);
    let (status, accepted) = post_json(&router, "/api/groups/glm53f/wake", &ctrl_key, "").await;
    assert_eq!(status, StatusCode::ACCEPTED, "{accepted}");
    assert_eq!(accepted["operation"]["kind"], "wake");
    let op = finished(&router, &ctrl_key).await;
    assert_eq!(op["state"], "succeeded", "{op}");
    assert!(
        op["log"].as_array().unwrap().iter().any(|line| line
            .as_str()
            .unwrap_or("")
            .contains("flare orbit wake glm53f")),
        "{op}"
    );
    assert!(!marker.exists());
    let (_, groups) = get_json(&router, "/api/groups", Some(&ctrl_key)).await;
    let launch = &groups["groups"][0]["launch"];
    assert_eq!(launch["sleeping"], false, "{groups}");
    assert!(launch["sleep_level"].is_null(), "{groups}");
    let (status, _) = post_json(&router, "/api/groups/glm53f/wake", &ctrl_key, "").await;
    assert_eq!(status, StatusCode::CONFLICT);

    // Explicit null is accepted as auto (the default missing-field behavior).
    let (status, accepted) = post_json(
        &router,
        "/api/groups/glm53f/sleep",
        &ctrl_key,
        r#"{"level":null}"#,
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{accepted}");
    let op = finished(&router, &ctrl_key).await;
    assert_eq!(op["state"], "succeeded", "{op}");

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread")]
async fn benchmark_writes_artifacts_to_output_dir_and_serves_sandboxed_downloads() {
    use std::os::unix::fs::PermissionsExt;

    let dir = temp_test_dir("bench-artifacts");
    let custom_out = dir.join("custom-astrolabe-artifacts");
    std::fs::create_dir_all(&custom_out).unwrap();
    // Pre-existing artifact in custom user output_dir must NOT be auto-pruned even with keep_files = 1.
    std::fs::write(custom_out.join("preexisting-old.html"), "<html>old</html>").unwrap();

    let fake_astrolabe = dir.join("fake-astrolabe-tetris");
    std::fs::write(
        &fake_astrolabe,
        "#!/bin/sh\n\
         if [ \"$1\" = \"--version\" ]; then echo 'astrolabe 0.1.7'; exit 0; fi\n\
         if [ \"$1\" = \"discord\" ]; then echo 'Tetris PASS'; exit 0; fi\n\
         if [ \"$1\" = \"run\" ]; then\n\
           out=''\n\
           while [ $# -gt 0 ]; do\n\
             if [ \"$1\" = \"--json\" ]; then shift; out=\"$1\"; fi\n\
             shift\n\
           done\n\
           printf '<!doctype html><html><body>Tetris</body></html>' > tetris.html\n\
           printf '<svg></svg>' > chart.svg\n\
           cat <<'JSON' > \"$out\"\n\
{\"provenance\":{\"astrolabe_version\":\"0.1.7\",\"model\":{\"id\":\"test-model\"}},\"tetris\":{\"ok\":true,\"wall_s\":10.0,\"completion_tokens\":512,\"has_html_doc\":true,\"has_canvas_or_svg\":true,\"has_web_audio\":false,\"has_game_loop\":true,\"html_bytes\":46,\"saved_html_path\":\"tetris.html\",\"hygiene_clean\":true,\"timings\":{\"prompt_ms\":42.0,\"predicted_ms\":310.0,\"prompt_per_second\":1200.0,\"predicted_per_second\":75.0}}}\n\
JSON\n\
           exit 0\n\
         fi\n\
         exit 1\n",
    )
    .unwrap();
    std::fs::set_permissions(&fake_astrolabe, std::fs::Permissions::from_mode(0o755)).unwrap();

    let process_cwd = std::env::current_dir().unwrap();
    let cwd_tetris_before = process_cwd.join("tetris.html").exists();

    let ta = TestApp::builder("bench-artifacts")
        .dir(dir.clone())
        .with_config(|c| {
            c.astrolabe.program = fake_astrolabe;
            c.astrolabe.output_dir = Some(custom_out.clone());
            c.retention.benchmark_keep_files = 1;
        })
        .recorded_metrics()
        .with_rbac_keys()
        .build();
    let read_key = ta.key("read").to_owned();
    let ctrl_key = ta.key("control").to_owned();

    let (status, body) = post_json(
        &ta.router,
        "/api/benchmark",
        &ctrl_key,
        r#"{"profile":"quick","suites":["tetris"]}"#,
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");

    let done = wait_for_json(&ta.router, "/api/benchmark", Some(&read_key), |b| {
        b["current"]["state"] != "running"
    })
    .await;
    assert_eq!(done["current"]["state"], "succeeded", "{done}");

    // Relative tetris.html was written inside output_dir, NOT the process CWD.
    assert!(custom_out.join("tetris.html").is_file());
    assert!(custom_out.join("chart.svg").is_file());
    assert_eq!(process_cwd.join("tetris.html").exists(), cwd_tetris_before);
    // Custom output_dir is never auto-pruned.
    assert!(custom_out.join("preexisting-old.html").is_file());

    // Artifacts and parsed timings appear on both current and history.
    let artifacts = done["current"]["artifacts"].as_array().unwrap();
    assert_eq!(artifacts.len(), 2, "{done}");
    assert_eq!(artifacts[0]["name"], "tetris.html");
    assert_eq!(artifacts[0]["kind"], "html");
    assert_eq!(artifacts[0]["bytes"], 47);
    assert_eq!(artifacts[1]["name"], "chart.svg");
    assert_eq!(
        done["history"][0]["artifacts"][0]["name"],
        json!("tetris.html")
    );
    assert_eq!(done["current"]["parsed"]["timings"]["samples"], 1);
    assert_eq!(done["current"]["parsed"]["timings"]["prompt_ms_p50"], 42.0);
    assert_eq!(
        done["current"]["parsed"]["timings"]["predicted_ms_p50"],
        310.0
    );

    // Read-scoped download returns sandboxed attachment headers and exact file contents.
    let dl_req = axum::http::Request::builder()
        .uri("/api/benchmark/artifacts/tetris.html")
        .header("authorization", format!("Bearer {read_key}"))
        .body(Body::empty())
        .unwrap();
    let dl_resp = ta.router.clone().oneshot(dl_req).await.unwrap();
    assert_eq!(dl_resp.status(), StatusCode::OK);
    assert_eq!(
        dl_resp.headers()[axum::http::header::CONTENT_TYPE],
        "application/octet-stream"
    );
    assert_eq!(
        dl_resp.headers()[axum::http::header::CONTENT_DISPOSITION],
        "attachment; filename=\"tetris.html\""
    );
    assert_eq!(
        dl_resp.headers()[axum::http::header::X_CONTENT_TYPE_OPTIONS],
        "nosniff"
    );
    assert_eq!(
        dl_resp.headers()[axum::http::header::CONTENT_SECURITY_POLICY],
        "sandbox"
    );
    let dl_bytes = dl_resp.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(
        &dl_bytes[..],
        b"<!doctype html><html><body>Tetris</body></html>"
    );

    // Invalid names / traversal return 400.
    for uri in [
        "/api/benchmark/artifacts/..",
        "/api/benchmark/artifacts/..%2Fetc%2Fpasswd",
        "/api/benchmark/artifacts/bad..name.html",
    ] {
        let (st, _) = get_json(&ta.router, uri, Some(&read_key)).await;
        assert_eq!(st, StatusCode::BAD_REQUEST, "expected 400 for {uri}");
    }

    // Missing artifact and symlink escape return 404.
    let (st, _) = get_json(
        &ta.router,
        "/api/benchmark/artifacts/missing.html",
        Some(&read_key),
    )
    .await;
    assert_eq!(st, StatusCode::NOT_FOUND);

    let secret_outside = dir.join("outside-secret.txt");
    std::fs::write(&secret_outside, "top-secret").unwrap();
    std::os::unix::fs::symlink(&secret_outside, custom_out.join("escape.html")).unwrap();
    let (st, _) = get_json(
        &ta.router,
        "/api/benchmark/artifacts/escape.html",
        Some(&read_key),
    )
    .await;
    assert_eq!(st, StatusCode::NOT_FOUND);

    // Oversized artifact (> 32 MiB) returns 413.
    let big_file = custom_out.join("too-big.html");
    let f = std::fs::File::create(&big_file).unwrap();
    f.set_len(crate::bench::MAX_ARTIFACT_BYTES + 1).unwrap();
    drop(f);
    let (st, _) = get_json(
        &ta.router,
        "/api/benchmark/artifacts/too-big.html",
        Some(&read_key),
    )
    .await;
    assert_eq!(st, StatusCode::PAYLOAD_TOO_LARGE);

    ta.cleanup();
}

#[tokio::test(flavor = "multi_thread")]
async fn last_crash_dismiss_enforces_scope_and_auto_clears_on_group_start() {
    let ta = TestApp::builder("crash-lifecycle")
        .supervised_cluster(&[])
        .with_rbac_keys()
        .build();
    let read_key = ta.key("read").to_owned();
    let ctrl_key = ta.key("control").to_owned();

    let make_crash = || crate::metrics::GroupExit {
        group: "glm53f".into(),
        launch: "glm53f-old".into(),
        model: Some("GLM-5.3-Flash".into()),
        exit: Some(137),
        likely_oom: true,
        reason: Some("SIGKILL (exit 137) — likely unified-memory OOM killer".into()),
        node_memory_free: std::collections::BTreeMap::new(),
        at: crate::util::now_millis(),
    };

    // Seed crash -> visible in GET /api/groups.
    ta.app.store.record_crash(make_crash());
    let (st, body) = get_json(&ta.router, "/api/groups", Some(&read_key)).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(body["last_crash"]["group"], "glm53f");

    // Read key cannot dismiss crash (Control scope required).
    let (st, _) = post_json(&ta.router, "/api/groups/crash/dismiss", &read_key, "").await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    // Control key dismisses crash and returns cleared=true, then cleared=false.
    let (st, body) = post_json(&ta.router, "/api/groups/crash/dismiss", &ctrl_key, "").await;
    assert_eq!(st, StatusCode::OK, "{body}");
    assert_eq!(body["cleared"], true);
    let (st, body) = post_json(&ta.router, "/api/groups/crash/dismiss", &ctrl_key, "").await;
    assert_eq!(st, StatusCode::OK, "{body}");
    assert_eq!(body["cleared"], false);
    let (_, groups) = get_json(&ta.router, "/api/groups", Some(&read_key)).await;
    assert!(groups["last_crash"].is_null(), "{groups}");

    // Seed crash again and start glm53f -> auto-cleared once the group starts/serves.
    ta.app.store.record_crash(make_crash());
    let (st, _) = post_json(&ta.router, "/api/groups/glm53f/start", &ctrl_key, "").await;
    assert_eq!(st, StatusCode::ACCEPTED);
    let op = finished(&ta.router, &ctrl_key).await;
    assert_eq!(op["state"], "succeeded", "{op}");

    let (_, groups) = get_json(&ta.router, "/api/groups", Some(&read_key)).await;
    assert!(
        groups["last_crash"].is_null(),
        "successful start of crashed group must auto-clear last_crash: {groups}"
    );

    ta.cleanup();
}

#[tokio::test(flavor = "multi_thread")]
async fn groups_endpoint_selects_sleep_state_strictly_from_selected_launch_id() {
    use std::os::unix::fs::PermissionsExt;

    let dir = temp_test_dir("same-name-sleep-select");
    let ls_file = dir.join("ls.json");
    let fake_flare = dir.join("fake-flare");
    std::fs::write(
        &fake_flare,
        format!(
            "#!/bin/sh\n\
             if [ \"$1\" = \"orbit\" ] && [ \"$2\" = \"ls\" ]; then\n\
               cat '{}'\n\
               exit 0\n\
             fi\n\
             exit 1\n",
            ls_file.display()
        ),
    )
    .unwrap();
    std::fs::set_permissions(&fake_flare, std::fs::Permissions::from_mode(0o755)).unwrap();

    let make_ls = |a_sleeping: bool, a_level: Value, b_sleeping: bool, b_level: Value| {
        json!({
            "cluster": "sparks",
            "saved": [
                {
                    "name": "glm53f",
                    "model": "GLM-5.3-Flash",
                    "url": "http://192.0.2.10:7777",
                    "nodes": ["spark-0", "spark-1"]
                }
            ],
            "nodes": [
                {
                    "name": "spark-0",
                    "reachable": true,
                    "groups": [
                        {
                            "id": "launch-b",
                            "name": "glm53f",
                            "rank": 0,
                            "running": true,
                            "sleeping": b_sleeping,
                            "sleep_level": b_level,
                            "uptime_seconds": 120
                        },
                        {
                            "id": "launch-a",
                            "name": "glm53f",
                            "rank": 0,
                            "running": true,
                            "sleeping": a_sleeping,
                            "sleep_level": a_level,
                            "uptime_seconds": 60
                        }
                    ]
                },
                {
                    "name": "spark-1",
                    "reachable": true,
                    "groups": [
                        {
                            "id": "launch-b",
                            "name": "glm53f",
                            "rank": 1,
                            "running": true,
                            "sleeping": b_sleeping,
                            "sleep_level": b_level,
                            "uptime_seconds": 120
                        },
                        {
                            "id": "launch-a",
                            "name": "glm53f",
                            "rank": 1,
                            "running": true,
                            "sleeping": a_sleeping,
                            "sleep_level": a_level,
                            "uptime_seconds": 60
                        }
                    ]
                }
            ]
        })
    };

    let ta = TestApp::builder("same-name-sleep-select")
        .dir(dir.clone())
        .flare(Flare::cli(fake_flare, Some("sparks".into()), Vec::new()))
        .build();

    // Case 1: selected launch (`launch-a`) is awake while sibling (`launch-b`) is sleeping level 2.
    std::fs::write(
        &ls_file,
        serde_json::to_string(&make_ls(false, Value::Null, true, json!(2))).unwrap(),
    )
    .unwrap();
    let (status, body) = get_json(&ta.router, "/api/groups", Some(&ta.key)).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let launch = &body["groups"][0]["launch"];
    assert_eq!(launch["id"], "launch-a", "{body}");
    assert_eq!(launch["sleeping"], false, "{body}");
    assert!(launch["sleep_level"].is_null(), "{body}");
    assert_eq!(launch["ranks"].as_array().unwrap().len(), 2, "{body}");

    // Case 2 (inverse): selected launch (`launch-a`) is sleeping level 2 while sibling (`launch-b`) is awake.
    std::fs::write(
        &ls_file,
        serde_json::to_string(&make_ls(true, json!(2), false, Value::Null)).unwrap(),
    )
    .unwrap();
    *ta.app.ls.lock().await = None;
    let (status, body) = get_json(&ta.router, "/api/groups", Some(&ta.key)).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let launch = &body["groups"][0]["launch"];
    assert_eq!(launch["id"], "launch-a", "{body}");
    assert_eq!(launch["sleeping"], true, "{body}");
    assert_eq!(launch["sleep_level"], 2, "{body}");
    assert_eq!(launch["ranks"].as_array().unwrap().len(), 2, "{body}");

    ta.cleanup();
}

#[tokio::test]
async fn groups_plan_endpoint_enforces_read_scope_parses_plan_and_maps_errors() {
    use std::os::unix::fs::PermissionsExt;

    let dir = temp_test_dir("groups-plan");
    let mode_file = dir.join("mode.txt");
    let argv_file = dir.join("argv.txt");
    let fake_flare = dir.join("fake-flare-plan.sh");
    let local_node = crate::sys::hostname_short();

    std::fs::write(
        &fake_flare,
        format!(
            "#!/bin/sh\n\
             if [ \"$1\" = \"orbit\" ] && [ \"$2\" = \"ls\" ]; then\n\
               echo '{{\"cluster\":\"sparks\",\"nodes\":[{{\"name\":\"{local}\",\"reachable\":true,\"groups\":[]}},{{\"name\":\"spark-1\",\"reachable\":true,\"groups\":[]}}],\"saved\":[]}}'\n\
               exit 0\n\
             fi\n\
             if [ \"$1\" = \"plan\" ]; then\n\
               echo \"$@\" > \"{argv}\"\n\
               mode=$(cat \"{mode}\" 2>/dev/null || echo ok)\n\
               if [ \"$mode\" = \"unsupported\" ]; then\n\
                 echo \"error: unrecognized subcommand 'plan'\" >&2\n\
                 exit 2\n\
               fi\n\
               if [ \"$mode\" = \"capacity\" ]; then\n\
                 echo \"error: no deployment fits within 16.00 GiB unified budget\" >&2\n\
                 exit 1\n\
               fi\n\
               cat <<'EOF'\n\
{{\"deployment\":\"gb10-tp1-pool\",\"candidates\":[{{\"id\":\"gb10-tp1-resident\",\"selected\":false,\"reason\":\"needs 71.02 GiB > 64.00 GiB unified budget\"}},{{\"id\":\"gb10-tp1-pool\",\"selected\":true,\"reason\":\"fits within 64.00 GiB budget\"}}],\"estimates\":{{\"pool_bytes\":43698356224,\"concurrency\":32,\"device_kv_tokens\":262144,\"host_kv_tokens\":0}}}}\n\
EOF\n\
               exit 0\n\
             fi\n\
             exit 0\n",
            local = local_node,
            argv = argv_file.display(),
            mode = mode_file.display(),
        ),
    )
    .unwrap();
    std::fs::set_permissions(&fake_flare, std::fs::Permissions::from_mode(0o755)).unwrap();

    let ta = TestApp::builder("groups-plan")
        .dir(dir.clone())
        .flare(Flare::cli(fake_flare, Some("sparks".into()), Vec::new()))
        .scoped_key("reader", KeyScope::Read)
        .with_config(|cfg| {
            cfg.topology.nodes = vec![local_node.clone(), "spark-1".into()];
        })
        .build();
    let read_key = ta.key("reader").to_owned();

    // 1. Happy path with Read-scoped key returns structured 200 JSON and strips launch-only flags.
    std::fs::write(&mode_file, "ok").unwrap();
    let (st, body) = post_json(
        &ta.router,
        "/api/groups/plan",
        &read_key,
        r#"{"core":"nvidia/Qwen3.8-Flash-Next-FP4-Local","memory_limit":"64G","persistent":true,"name":"qwen38","host":"0.0.0.0","port":7777,"allow_origins":["https://webui.example.com"],"gpus":"0"}"#,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{body}");
    assert_eq!(body["node"], local_node);
    assert_eq!(body["deployment"], "gb10-tp1-pool");
    assert_eq!(body["candidates"].as_array().unwrap().len(), 2);
    assert_eq!(body["candidates"][1]["selected"], true);
    assert_eq!(body["estimates"]["pool_bytes"], 43_698_356_224u64);
    assert_eq!(body["estimates"]["concurrency"], 32);
    assert_eq!(body["estimates"]["device_kv_tokens"], 262_144);
    assert_eq!(body["estimates"]["host_kv_tokens"], 0);
    assert!(body["raw"].is_object());
    let seen_argv = std::fs::read_to_string(&argv_file).unwrap();
    assert!(seen_argv.contains("--offline") && seen_argv.contains("--json"));
    assert!(!seen_argv.contains("--persistent") && !seen_argv.contains("--allow-origin"));

    // 2. Multi-node request rejected with 400.
    let (st, multi_err) = post_json(
        &ta.router,
        "/api/groups/plan",
        &read_key,
        r#"{"core":"nvidia/Qwen3.8-Flash-Next-FP4-Local","nodes":["spark-0","spark-1"]}"#,
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "{multi_err}");
    assert!(
        multi_err["error"]
            .as_str()
            .unwrap_or("")
            .contains("single-host")
    );

    // 3. Capacity / pool failure maps to 422 with sanitized stderr reason.
    std::fs::write(&mode_file, "capacity").unwrap();
    let (st, cap_err) = post_json(
        &ta.router,
        "/api/groups/plan",
        &read_key,
        r#"{"core":"nvidia/Qwen3.8-Flash-Next-FP4-Local","memory_limit":"16G"}"#,
    )
    .await;
    assert_eq!(st, StatusCode::UNPROCESSABLE_ENTITY, "{cap_err}");
    assert!(
        cap_err["error"]
            .as_str()
            .unwrap_or("")
            .contains("16.00 GiB unified budget")
    );

    // 4. Pre-v0.7.10 flare lacking `plan` subcommand maps to 501 Not Implemented.
    std::fs::write(&mode_file, "unsupported").unwrap();
    let (st, unsup_err) = post_json(
        &ta.router,
        "/api/groups/plan",
        &read_key,
        r#"{"core":"nvidia/Qwen3.8-Flash-Next-FP4-Local"}"#,
    )
    .await;
    assert_eq!(st, StatusCode::NOT_IMPLEMENTED, "{unsup_err}");
    assert!(
        unsup_err["error"]
            .as_str()
            .unwrap_or("")
            .contains("flare plan")
    );

    ta.cleanup();
}

#[tokio::test]
async fn groups_plan_enforces_core_path_containment_and_resolves_local_dir_async() {
    use std::os::unix::fs::PermissionsExt;

    let dir = temp_test_dir("groups-plan-contain");
    let cores_dir = dir.join("cores");
    let local_core_dir = cores_dir.join("qwen-local");
    let outside_dir = dir.join("outside");
    std::fs::create_dir_all(&local_core_dir).unwrap();
    std::fs::create_dir_all(&outside_dir).unwrap();
    std::fs::write(local_core_dir.join("model.safetensors"), b"stub").unwrap();
    std::fs::write(outside_dir.join("secret.safetensors"), b"secret").unwrap();
    let escape_link = cores_dir.join("escape-link");
    std::os::unix::fs::symlink(&outside_dir, &escape_link).unwrap();

    let argv_file = dir.join("argv.txt");
    let fake_flare = dir.join("fake-flare-plan-contain.sh");
    let local_node = crate::sys::hostname_short();
    std::fs::write(
        &fake_flare,
        format!(
            "#!/bin/sh\n\
             if [ \"$1\" = \"plan\" ]; then\n\
               echo \"$@\" > \"{argv}\"\n\
               echo '{{\"deployment\":\"gb10-tp1\",\"candidates\":[],\"estimates\":{{}}}}'\n\
               exit 0\n\
             fi\n\
             exit 0\n",
            argv = argv_file.display(),
        ),
    )
    .unwrap();
    std::fs::set_permissions(&fake_flare, std::fs::Permissions::from_mode(0o755)).unwrap();

    let ta = TestApp::builder("groups-plan-contain")
        .dir(dir.clone())
        .flare(Flare::cli(fake_flare, Some("sparks".into()), Vec::new()))
        .scoped_key("reader", KeyScope::Read)
        .with_config(|cfg| {
            cfg.catalog.cores_dir = Some(cores_dir.clone());
            cfg.topology.nodes = vec![local_node.clone(), "spark-1".into()];
        })
        .build();
    let read_key = ta.key("reader").to_owned();

    // 1. Arbitrary local or peer-prefixed paths outside allowed storage roots fail closed with 400.
    for bad_core in [
        "/etc/shadow".to_owned(),
        "spark-1:/etc/shadow".to_owned(),
        outside_dir.display().to_string(),
        format!("spark-1:{}", outside_dir.display()),
        escape_link.display().to_string(),
        format!("{}/../outside", cores_dir.display()),
        "relative/path/too/deep".to_owned(),
    ] {
        let (st, err) = post_json(
            &ta.router,
            "/api/groups/plan",
            &read_key,
            &json!({"core": bad_core}).to_string(),
        )
        .await;
        assert_eq!(
            st,
            StatusCode::BAD_REQUEST,
            "expected 400 for core {bad_core:?}, got {st} {err}"
        );
    }
    // Also reject peer-targeted `/etc/shadow` before attempting SSH.
    let (st, peer_err) = post_json(
        &ta.router,
        "/api/groups/plan",
        &read_key,
        r#"{"core":"/etc/shadow","node":"spark-1"}"#,
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "{peer_err}");

    // 2. Contained local core directory resolves asynchronously to `model.safetensors` on local runs.
    let (st, ok_body) = post_json(
        &ta.router,
        "/api/groups/plan",
        &read_key,
        &json!({"core": local_core_dir.display().to_string()}).to_string(),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{ok_body}");
    let seen_argv = std::fs::read_to_string(&argv_file).unwrap();
    assert!(
        seen_argv.contains(
            &local_core_dir
                .join("model.safetensors")
                .display()
                .to_string()
        ),
        "expected async local dir resolution to model.safetensors, got: {seen_argv}"
    );

    ta.cleanup();
}

#[tokio::test]
async fn groups_plan_parses_upstream_v0_7_10_deployment_candidates_ranks_and_device_pools() {
    use std::os::unix::fs::PermissionsExt;

    let dir = temp_test_dir("groups-plan-upstream-schema");
    let fixture_file = dir.join("plan-output.json");
    let argv_file = dir.join("argv.txt");
    let fake_flare = dir.join("fake-flare-plan-upstream.sh");
    let local_node = crate::sys::hostname_short();

    std::fs::write(
        &fake_flare,
        format!(
            "#!/bin/sh\n\
             if [ \"$1\" = \"plan\" ]; then\n\
               echo \"$@\" > \"{argv}\"\n\
               cat \"{fixture}\"\n\
               exit 0\n\
             fi\n\
             exit 0\n",
            argv = argv_file.display(),
            fixture = fixture_file.display(),
        ),
    )
    .unwrap();
    std::fs::set_permissions(&fake_flare, std::fs::Permissions::from_mode(0o755)).unwrap();

    let ta = TestApp::builder("groups-plan-upstream-schema")
        .dir(dir.clone())
        .flare(Flare::cli(fake_flare, Some("sparks".into()), Vec::new()))
        .scoped_key("reader", KeyScope::Read)
        .with_config(|cfg| {
            cfg.topology.nodes = vec![local_node.clone()];
        })
        .build();
    let read_key = ta.key("reader").to_owned();

    // Case 1: Realistic HyperFlare v0.7.10+ `flare plan --offline --json` payload with
    // `deployment_candidates` (`deployment` + `outcome`), `ranks[].estimated_cache_and_pool_bytes`,
    // `ranks[].memory_class`, and `estimates.concurrency_reason`.
    let upstream_payload = json!({
        "deployment_candidates": [
            {
                "deployment": "gb10-tp1-resident",
                "tensor_parallel": 1,
                "mode": "resident",
                "outcome": "rejected",
                "reason": "needs 71.02 GiB > 64.00 GiB unified budget"
            },
            {
                "deployment": "gb10-tp1-pool",
                "tensor_parallel": 1,
                "mode": "pool",
                "outcome": "selected",
                "reason": null
            }
        ],
        "ranks": [
            {
                "rank": 0,
                "memory_class": "unified",
                "fixed_device_bytes": 24_159_191_040u64,
                "occupied_limit_bytes": 68_719_476_736u64,
                "estimated_cache_and_pool_bytes": 44_560_285_696u64
            }
        ],
        "estimates": {
            "concurrency": 24,
            "concurrency_reason": "capped by KV cache budget",
            "device_kv_tokens": 196_608,
            "host_kv_tokens": 65_536,
            "cache": {
                "device_pools": [
                    {"name": "kv_and_weight_pool", "bytes": 40_000_000_000u64}
                ]
            }
        }
    });
    std::fs::write(
        &fixture_file,
        serde_json::to_string(&upstream_payload).unwrap(),
    )
    .unwrap();

    let (st, body) = post_json(
        &ta.router,
        "/api/groups/plan",
        &read_key,
        r#"{"core":"nvidia/Qwen3.8-Flash-Next-FP4-Local","memory_limit":"greedy"}"#,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{body}");
    assert_eq!(body["deployment"], "gb10-tp1-pool", "{body}");
    assert_eq!(body["candidates"].as_array().unwrap().len(), 2, "{body}");
    assert_eq!(body["candidates"][0]["id"], "gb10-tp1-resident");
    assert_eq!(body["candidates"][0]["selected"], false);
    assert_eq!(
        body["candidates"][0]["reason"],
        "needs 71.02 GiB > 64.00 GiB unified budget"
    );
    assert_eq!(body["candidates"][1]["id"], "gb10-tp1-pool");
    assert_eq!(body["candidates"][1]["selected"], true);
    assert!(body["candidates"][1]["reason"].is_null());
    assert_eq!(body["estimates"]["pool_bytes"], 44_560_285_696u64);
    assert_eq!(body["estimates"]["concurrency"], 24);
    assert_eq!(body["estimates"]["device_kv_tokens"], 196_608);
    assert_eq!(body["estimates"]["host_kv_tokens"], 65_536);
    assert_eq!(body["concurrency_reason"], "capped by KV cache budget");
    assert_eq!(body["memory_class"], "unified");
    let seen_argv = std::fs::read_to_string(&argv_file).unwrap();
    assert!(seen_argv.contains("--memory-limit=greedy"), "{seen_argv}");

    // Case 2: Fallback to `estimates.cache.device_pools[].bytes` when `ranks` is absent, and
    // omit `concurrency_reason` / `memory_class` when absent.
    let device_pool_payload = json!({
        "deployment_candidates": [
            {
                "deployment": "gb10-tp1-resident",
                "tensor_parallel": 1,
                "mode": "resident",
                "outcome": "selected"
            }
        ],
        "estimates": {
            "concurrency": 64,
            "device_kv_tokens": 524_288,
            "host_kv_tokens": 0,
            "cache": {
                "device_pools": [
                    {"name": "kv_cache", "bytes": 10_737_418_240u64},
                    {"name": "weight_pool", "bytes": 5_368_709_120u64}
                ]
            }
        }
    });
    std::fs::write(
        &fixture_file,
        serde_json::to_string(&device_pool_payload).unwrap(),
    )
    .unwrap();

    let (st, body2) = post_json(
        &ta.router,
        "/api/groups/plan",
        &read_key,
        r#"{"core":"nvidia/Qwen3.8-Flash-Next-FP4-Local"}"#,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{body2}");
    assert_eq!(body2["deployment"], "gb10-tp1-resident");
    assert_eq!(body2["estimates"]["pool_bytes"], 16_106_127_360u64);
    assert!(
        !body2
            .as_object()
            .unwrap()
            .contains_key("concurrency_reason"),
        "absent concurrency_reason must be omitted: {body2}"
    );
    assert!(
        !body2.as_object().unwrap().contains_key("memory_class"),
        "absent memory_class must be omitted: {body2}"
    );

    ta.cleanup();
}

#[tokio::test]
async fn groups_plan_supports_opt_in_allow_remote_and_selects_timeout() {
    use std::os::unix::fs::PermissionsExt;

    assert_eq!(
        crate::api::groups::flare_plan_timeout(false),
        std::time::Duration::from_secs(15)
    );
    assert_eq!(
        crate::api::groups::flare_plan_timeout(true),
        std::time::Duration::from_secs(30)
    );

    let dir = temp_test_dir("groups-plan-remote");
    let cores_dir = dir.join("cores");
    let local_core_dir = cores_dir.join("local-core");
    std::fs::create_dir_all(&local_core_dir).unwrap();
    std::fs::write(local_core_dir.join("model.safetensors"), b"stub").unwrap();

    let argv_file = dir.join("argv.txt");
    let fake_flare = dir.join("fake-flare-plan-remote.sh");
    let local_node = crate::sys::hostname_short();
    std::fs::write(
        &fake_flare,
        format!(
            "#!/bin/sh\n\
             if [ \"$1\" = \"plan\" ]; then\n\
               echo \"$@\" > \"{argv}\"\n\
               echo '{{\"deployment\":\"gb10-tp1\",\"candidates\":[],\"estimates\":{{\"concurrency\":16}}}}'\n\
               exit 0\n\
             fi\n\
             exit 0\n",
            argv = argv_file.display(),
        ),
    )
    .unwrap();
    std::fs::set_permissions(&fake_flare, std::fs::Permissions::from_mode(0o755)).unwrap();

    let ta = TestApp::builder("groups-plan-remote")
        .dir(dir.clone())
        .flare(Flare::cli(fake_flare, Some("sparks".into()), Vec::new()))
        .scoped_key("reader", KeyScope::Read)
        .with_config(|cfg| {
            cfg.catalog.cores_dir = Some(cores_dir.clone());
            cfg.topology.nodes = vec![local_node.clone()];
        })
        .build();
    let read_key = ta.key("reader").to_owned();

    // 1. Default (`allow_remote` omitted) keeps `--offline` for HF refs.
    let (st, body) = post_json(
        &ta.router,
        "/api/groups/plan",
        &read_key,
        r#"{"core":"nvidia/Qwen3.8-Flash-Next-FP4-Local"}"#,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{body}");
    let argv_default = std::fs::read_to_string(&argv_file).unwrap();
    assert!(argv_default.contains("--offline"), "{argv_default}");

    // 2. `allow_remote: true` on HF ref omits `--offline`.
    let (st, body) = post_json(
        &ta.router,
        "/api/groups/plan",
        &read_key,
        r#"{"core":"nvidia/Qwen3.8-Flash-Next-FP4-Local","allow_remote":true}"#,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{body}");
    let argv_remote = std::fs::read_to_string(&argv_file).unwrap();
    assert!(
        !argv_remote.contains("--offline"),
        "expected --offline omitted for allow_remote=true HF ref: {argv_remote}"
    );
    assert!(argv_remote.contains("--json"), "{argv_remote}");

    // 3. `allow_remote: true` on local path STILL includes `--offline`.
    let (st, body) = post_json(
        &ta.router,
        "/api/groups/plan",
        &read_key,
        &json!({
            "core": local_core_dir.display().to_string(),
            "allow_remote": true
        })
        .to_string(),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{body}");
    let argv_local = std::fs::read_to_string(&argv_file).unwrap();
    assert!(
        argv_local.contains("--offline"),
        "local path must retain --offline even when allow_remote=true: {argv_local}"
    );

    // 4. Uncontained paths, relative/non-HF strings, URL schemes, and shell metacharacters are
    //    rejected with 400 even when `allow_remote: true`.
    for bad_core in [
        "/etc/passwd",
        "./local",
        "a/b/c",
        "local_dir",
        "file:relative",
        "file:///mnt/models/core",
        "https://huggingface.co/org/repo",
        "org/repo;id",
        "org/repo$(whoami)",
    ] {
        let (st, err) = post_json(
            &ta.router,
            "/api/groups/plan",
            &read_key,
            &json!({"core": bad_core, "allow_remote": true}).to_string(),
        )
        .await;
        assert_eq!(
            st,
            StatusCode::BAD_REQUEST,
            "expected 400 for core={bad_core:?} with allow_remote=true, got {st} {err}"
        );
    }

    // 5. Typed `download_bytes` and `download_files` parsed from `source.*` (including `0` when
    //    already cached, and omitted when absent).
    let fixture_file = dir.join("source-plan.json");
    let fake_flare_src = dir.join("fake-flare-plan-source.sh");
    std::fs::write(
        &fake_flare_src,
        format!(
            "#!/bin/sh\n\
             if [ \"$1\" = \"plan\" ]; then\n\
               cat \"{fixture}\"\n\
               exit 0\n\
             fi\n\
             exit 0\n",
            fixture = fixture_file.display(),
        ),
    )
    .unwrap();
    std::fs::set_permissions(&fake_flare_src, std::fs::Permissions::from_mode(0o755)).unwrap();

    let src_dir = dir.join("src-app");
    std::fs::create_dir_all(&src_dir).unwrap();
    let ta_src = TestApp::builder("groups-plan-source-downloads")
        .dir(src_dir.clone())
        .state_dir(src_dir.join("state"))
        .flare(Flare::cli(
            fake_flare_src,
            Some("sparks".into()),
            Vec::new(),
        ))
        .scoped_key("reader", KeyScope::Read)
        .with_config(|cfg| {
            cfg.topology.nodes = vec![local_node.clone()];
        })
        .build();
    let src_key = ta_src.key("reader").to_owned();

    // 5a. Cached remote core with `source.download_bytes: 0` and `source.download_files: 0`
    //     preserves `0` explicitly in JSON.
    std::fs::write(
        &fixture_file,
        json!({
            "deployment": "gb10-tp1",
            "source": {
                "download_bytes": 0,
                "download_files": 0
            },
            "candidates": [],
            "estimates": {"concurrency": 16}
        })
        .to_string(),
    )
    .unwrap();
    let (st, cached_body) = post_json(
        &ta_src.router,
        "/api/groups/plan",
        &src_key,
        r#"{"core":"nvidia/Qwen3.8-Flash-Next-FP4-Local","allow_remote":true}"#,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{cached_body}");
    assert_eq!(cached_body["download_bytes"], 0, "{cached_body}");
    assert_eq!(cached_body["download_files"], 0, "{cached_body}");

    // 5b. Uncached remote core with non-zero `source.download_bytes` / `source.download_files`.
    std::fs::write(
        &fixture_file,
        json!({
            "deployment": "gb10-tp1",
            "source": {
                "download_bytes": 42_949_672_960u64,
                "download_files": 12
            },
            "candidates": [],
            "estimates": {"concurrency": 16}
        })
        .to_string(),
    )
    .unwrap();
    let (st, uncached_body) = post_json(
        &ta_src.router,
        "/api/groups/plan",
        &src_key,
        r#"{"core":"nvidia/Qwen3.8-Flash-Next-FP4-Local","allow_remote":true}"#,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{uncached_body}");
    assert_eq!(
        uncached_body["download_bytes"], 42_949_672_960u64,
        "{uncached_body}"
    );
    assert_eq!(uncached_body["download_files"], 12, "{uncached_body}");

    // 5c. Older `flare plan` omitting `source.download_*` omits both keys from response JSON.
    std::fs::write(
        &fixture_file,
        json!({
            "deployment": "gb10-tp1",
            "candidates": [],
            "estimates": {"concurrency": 16}
        })
        .to_string(),
    )
    .unwrap();
    let (st, omitted_body) = post_json(
        &ta_src.router,
        "/api/groups/plan",
        &src_key,
        r#"{"core":"nvidia/Qwen3.8-Flash-Next-FP4-Local"}"#,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{omitted_body}");
    assert!(
        !omitted_body
            .as_object()
            .unwrap()
            .contains_key("download_bytes"),
        "{omitted_body}"
    );
    assert!(
        !omitted_body
            .as_object()
            .unwrap()
            .contains_key("download_files"),
        "{omitted_body}"
    );

    ta.cleanup();
}
