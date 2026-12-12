use super::groups::with_host;
use super::*;
use crate::config::ServiceConfig;
use crate::{control, gateway};
use axum::body::Body;
use http_body_util::BodyExt;
use std::path::PathBuf;
use tower::ServiceExt;

/// An app over the recorded metrics and the fake `flare` that replays the recorded
/// listings, with one key. Returns the app's router and the key's secret.
fn app(name: &str, public_host: Option<&str>) -> (Router, String) {
    let directory = std::env::temp_dir().join(format!("chaldea-api-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&directory);
    let mut keys = Keys::open(&directory).unwrap();
    let secret = keys.create("test").unwrap();
    let flare = Flare::cli(
        PathBuf::from(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fake-flare")),
        Some("sparks".into()),
        Vec::new(),
    );
    let config = Config {
        public_host: public_host.map(str::to_owned),
        ..Config::default()
    };
    let store = Arc::new(crate::metrics::tests::recorded());
    let app = App::new(
        config,
        flare,
        store,
        keys,
        Some("flare fake".into()),
        directory.clone(),
    );
    (router(Arc::new(app)), secret)
}

async fn get_json(router: &Router, path: &str, key: Option<&str>) -> (StatusCode, Value) {
    let mut request = axum::http::Request::builder().uri(path);
    if let Some(key) = key {
        request = request.header("authorization", format!("Bearer {key}"));
    }
    let response = router
        .clone()
        .oneshot(request.body(Body::empty()).unwrap())
        .await
        .unwrap();
    let status = response.status();
    assert_eq!(
        response.headers()["content-type"],
        "application/json",
        "{path}"
    );
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    assert!(bytes.ends_with(b"}\n"), "{path}");
    (status, serde_json::from_slice(&bytes).unwrap())
}

/// An app over the fake cluster of `tests/fake-flare`: three saved groups sharing two
/// nodes, none running. Its metrics stream is supervised as in the server.
fn cluster_app(name: &str, extra: &[(&str, &str)], pre_start: &[&str]) -> (Router, String) {
    let directory =
        std::env::temp_dir().join(format!("chaldea-control-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&directory);
    let mut keys = Keys::open(&directory).unwrap();
    let secret = keys.create("aurora").unwrap();
    let mut environment = vec![
        (
            "FAKE_FLARE_STATE".to_owned(),
            directory.join("cluster").display().to_string(),
        ),
        ("FAKE_FLARE_PERIOD".to_owned(), "0.1".to_owned()),
        ("FAKE_FLARE_LOAD".to_owned(), "0.4".to_owned()),
    ];
    environment.extend(
        extra
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned())),
    );
    let flare = Flare::cli(
        PathBuf::from(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fake-flare")),
        Some("sparks".into()),
        environment,
    );
    let config = Config {
        pre_start: pre_start.iter().map(|word| (*word).to_owned()).collect(),
        start_timeout_seconds: 20,
        ..Config::default()
    };
    let store = Arc::new(Store::new());
    tokio::spawn(crate::metrics::supervise(flare.clone(), store.clone()));
    let app = App::new(config, flare, store, keys, None, directory.join("state"));
    (router(Arc::new(app)), secret)
}

async fn post_json(router: &Router, path: &str, key: &str, body: &str) -> (StatusCode, Value) {
    let request = axum::http::Request::builder()
        .method("POST")
        .uri(path)
        .header("authorization", format!("Bearer {key}"))
        .body(Body::from(body.to_owned()))
        .unwrap();
    let response = router.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    (status, serde_json::from_slice(&bytes).unwrap())
}

/// The operation once it is no longer running.
async fn finished(router: &Router, key: &str) -> Value {
    for _ in 0..200 {
        let (_, body) = get_json(router, "/api/operation", Some(key)).await;
        if body["operation"]["state"] != "running" {
            return body["operation"].clone();
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("the operation did not finish");
}

async fn states(router: &Router, key: &str) -> Vec<(String, String)> {
    let (_, body) = get_json(router, "/api/groups", Some(key)).await;
    body["groups"]
        .as_array()
        .unwrap()
        .iter()
        .map(|group| {
            (
                group["name"].as_str().unwrap().to_owned(),
                group["state"].as_str().unwrap().to_owned(),
            )
        })
        .collect()
}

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

#[tokio::test]
async fn health_is_open_and_everything_else_needs_a_key() {
    let (router, key) = app("auth", None);
    let (status, body) = get_json(&router, "/api/health", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["status"], "ok");
    assert_eq!(body["healthy"], true);
    assert_eq!(body["flare"]["version"], "flare fake");
    assert_eq!(body["metrics_stream"]["samples"], 15);
    let (r_status, r_body) = get_json(&router, "/api/ready", None).await;
    assert_eq!(r_status, StatusCode::OK);
    assert_eq!(r_body["status"], "ok");

    // Degraded instance (no metrics samples, no flare version) reports "degraded" and 503 on /api/ready (CR-1).
    let deg_dir = std::env::temp_dir().join(format!("chaldea-deg-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&deg_dir);
    std::fs::create_dir_all(&deg_dir).unwrap();
    let mut deg_keys = Keys::open(&deg_dir).unwrap();
    let _ = deg_keys.create("ops").unwrap();
    let deg_app = Arc::new(App::new(
        Config::default(),
        Flare::cli(PathBuf::from("/nonexistent/flare"), None, Vec::new()),
        Arc::new(Store::new()),
        deg_keys,
        None,
        deg_dir.join("state"),
    ));
    let deg_router = super::router(deg_app);
    let (h_status, h_body) = get_json(&deg_router, "/api/health", None).await;
    assert_eq!(h_status, StatusCode::OK);
    assert_eq!(h_body["status"], "degraded");
    assert_eq!(h_body["healthy"], false);
    let (rd_status, rd_body) = get_json(&deg_router, "/api/ready", None).await;
    assert_eq!(rd_status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(rd_body["status"], "degraded");

    // Q-3: a transient `flare --version` failure at startup self-heals once flare becomes available.
    let heal_flare = deg_dir.join("transient-flare.sh");
    let heal_store = Arc::new(crate::metrics::tests::recorded());
    let heal_app = Arc::new(App::new(
        Config::default(),
        Flare::cli(heal_flare.clone(), None, Vec::new()),
        heal_store,
        Keys::open(&deg_dir).unwrap(),
        None,
        deg_dir.join("heal-state"),
    ));
    let heal_router = super::router(heal_app.clone());
    let (st1, b1) = get_json(&heal_router, "/api/ready", None).await;
    assert_eq!(st1, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(b1["degraded_reasons"], json!(["flare_unavailable"]));

    // Now materialize the flare script and clear cooldown -> /api/ready self-heals to 200 ok.
    std::fs::write(&heal_flare, "#!/bin/sh\necho 'flare 0.9.9-recovered'\n").unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&heal_flare, std::fs::Permissions::from_mode(0o755)).unwrap();
    }
    heal_app.reset_flare_version_probe_cooldown().await;
    let (st2, b2) = get_json(&heal_router, "/api/ready", None).await;
    assert_eq!(st2, StatusCode::OK);
    assert_eq!(b2["status"], "ok");
    assert_eq!(b2["flare"]["version"], "flare 0.9.9-recovered");
    let _ = std::fs::remove_dir_all(&deg_dir);

    for path in [
        "/api/cluster",
        "/api/groups",
        "/api/metrics",
        "/api/metrics/stream",
    ] {
        let (status, body) = get_json(&router, path, None).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED, "{path}");
        assert_eq!(body["error"], "missing or invalid API key");
        let (status, _) = get_json(&router, path, Some("chu_wrong")).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED, "{path}");
    }
    let (status, _) = get_json(&router, "/api/groups", Some(&key)).await;
    assert_eq!(status, StatusCode::OK);
    let (status, body) = get_json(&router, "/api/nothing", Some(&key)).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(body["error"], "no such route");
}

#[tokio::test]
async fn key_revocation_takes_effect_asynchronously() {
    let directory = std::env::temp_dir().join(format!("chaldea-api-revoke-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&directory);
    let mut keys = Keys::open(&directory).unwrap();
    let secret = keys.create("test").unwrap();
    let flare = Flare::cli(
        PathBuf::from(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fake-flare")),
        Some("sparks".into()),
        Vec::new(),
    );
    let app = Arc::new(App::new(
        Config::default(),
        flare,
        Arc::new(crate::metrics::tests::recorded()),
        keys,
        None,
        directory.join("state"),
    ));
    let router = router(app.clone());
    let (status, _) = get_json(&router, "/api/cluster", Some(&secret)).await;
    assert_eq!(status, StatusCode::OK);

    // Add a new key and revoke the old one via a separate handle (like `chaldea key`).
    let mut cli_keys = Keys::open(&directory).unwrap();
    let added = cli_keys.create("second").unwrap();
    cli_keys.revoke("test").unwrap();
    app.keys.lock().unwrap().clear_modified();

    let (status, _) = get_json(&router, "/api/cluster", Some(&secret)).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    let (status, _) = get_json(&router, "/api/cluster", Some(&added)).await;
    assert_eq!(status, StatusCode::OK);
    let _ = std::fs::remove_dir_all(&directory);
}

#[tokio::test]
async fn groups_list_saved_definitions_with_the_running_launch() {
    let (router, key) = app("groups", Some("192.0.2.11"));
    let (status, body) = get_json(&router, "/api/groups", Some(&key)).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["cluster"], "sparks");
    let groups = body["groups"].as_array().unwrap();
    assert_eq!(groups.len(), 3);
    assert_eq!(groups[0]["name"], "mimo26f");
    assert_eq!(groups[0]["state"], "stopped");
    assert_eq!(groups[0]["launch"], Value::Null);
    assert_eq!(groups[0]["url"], "http://192.0.2.11:7777");
    let glm = &groups[2];
    assert_eq!(glm["state"], "running");
    assert_eq!(glm["model"], "GLM-5.3-Flash");
    assert_eq!(glm["launch"]["id"], "glm53f-20261118T044715Z-6014");
    assert_eq!(glm["launch"]["serving"], true);
    assert_eq!(
        glm["launch"]["ranks"],
        json!([{"node": "spark-0", "rank": 0}, {"node": "spark-1", "rank": 1}])
    );
    assert_eq!(body["retained"], json!([]));
    assert_eq!(body["unreachable"], json!([]));
}

#[tokio::test]
async fn cluster_reports_memory_gpus_and_disk() {
    let (router, key) = app("cluster", None);
    let (status, body) = get_json(&router, "/api/cluster", Some(&key)).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["warning"], Value::Null);
    let node = &body["nodes"][0];
    assert_eq!(node["name"], "spark-0");
    assert_eq!(node["memory_kind"], "unified");
    assert_eq!(node["memory_total"], 130_661_068_800u64);
    assert_eq!(node["disk_free"], 1_395_673_260_032u64);
    assert_eq!(node["gpus"][0]["group"], "glm53f");
    assert_eq!(node["gpus"][0]["temperature"], 60);
}

#[tokio::test]
async fn cores_reports_cached_cores_and_disk_usage() {
    let (router, key) = app("cores", None);
    let (status, body) = get_json(&router, "/api/cores", Some(&key)).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["cluster"], "sparks");
    assert_eq!(body["nodes"][0]["name"], "spark-0");
    assert_eq!(body["nodes"][0]["cache_bytes"], 180_528_123_904u64);
    assert_eq!(body["nodes"][0]["disk_free"], 1_395_673_260_032u64);
    assert_eq!(body["nodes"][0]["cores"].as_array().unwrap().len(), 1);
    assert_eq!(body["nodes"][1]["cache_bytes"], 0);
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
        include_str!("../../tests/fixtures/metrics-watch.jsonl")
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

#[tokio::test]
async fn comfy_routes_return_404_when_unconfigured() {
    let (router, key) = app("no-comfy", None);
    let (status, _) = get_json(&router, "/api/comfy", Some(&key)).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (status, _) = post_json(&router, "/api/full/start", &key, "").await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[tokio::test(flavor = "multi_thread")]
async fn comfy_and_full_operations_enforce_order_busy_warnings_and_logs() {
    use std::os::unix::fs::PermissionsExt;
    use std::sync::atomic::{AtomicUsize, Ordering};

    let directory = std::env::temp_dir().join(format!("chaldea-comfy-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&directory);
    std::fs::create_dir_all(&directory).unwrap();
    let running_flag = directory.join("comfy.running");
    let comfy_log = directory.join("comfyui.log");
    let fake_comfy = directory.join("fake-comfy");
    std::fs::write(
        &fake_comfy,
        format!(
            "#!/bin/sh\n\
                 if [ \"$1\" = \"start\" ]; then\n\
                   touch \"{}\"\n\
                   echo 'ComfyUI started on :7676' >> \"{}\"\n\
                   echo 'comfy started'\n\
                   exit 0\n\
                 fi\n\
                 if [ \"$1\" = \"stop\" ]; then\n\
                   rm -f \"{}\"\n\
                   echo 'comfy stopped'\n\
                   exit 0\n\
                 fi\n\
                 exit 1\n",
            running_flag.display(),
            comfy_log.display(),
            running_flag.display()
        ),
    )
    .unwrap();
    std::fs::set_permissions(&fake_comfy, std::fs::Permissions::from_mode(0o755)).unwrap();

    let busy_jobs = Arc::new(AtomicUsize::new(0));
    let flag_stats = running_flag.clone();
    let flag_queue = running_flag.clone();
    let jobs_ref = busy_jobs.clone();
    let mock_comfy = axum::Router::new()
            .route(
                "/system_stats",
                axum::routing::get(move || {
                    let flag = flag_stats.clone();
                    async move {
                        if flag.exists() {
                            (
                                StatusCode::OK,
                                r#"{"system":{"comfyui_version":"0.3.21","ram_total":130000000000,"ram_free":15000000000},"devices":[{"vram_total":130000000000,"vram_free":15000000000}]}"#,
                            )
                        } else {
                            (StatusCode::SERVICE_UNAVAILABLE, "{}")
                        }
                    }
                }),
            )
            .route(
                "/queue",
                axum::routing::get(move || {
                    let flag = flag_queue.clone();
                    let jobs = jobs_ref.clone();
                    async move {
                        if !flag.exists() {
                            return (StatusCode::SERVICE_UNAVAILABLE, "{}".to_owned());
                        }
                        let n = jobs.load(Ordering::Relaxed);
                        let items: Vec<Value> = (0..n).map(|i| json!([i])).collect();
                        (
                            StatusCode::OK,
                            json!({"queue_running": items, "queue_pending": []}).to_string(),
                        )
                    }
                }),
            );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let comfy_addr = listener.local_addr().unwrap();
    let comfy_server = tokio::spawn(async move {
        let _ = axum::serve(listener, mock_comfy).await;
    });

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
            ("FAKE_FLARE_LOAD".to_owned(), "0.2".to_owned()),
        ],
    );
    let comfy_cfg = crate::config::ComfyConfig {
        url: format!("http://{comfy_addr}"),
        start: vec![fake_comfy.display().to_string(), "start".into()],
        stop: vec![fake_comfy.display().to_string(), "stop".into()],
        log: Some(comfy_log.clone()),
        default_group: Some("glm53f".into()),
        start_timeout_seconds: 15,
        stop_timeout_seconds: 15,
        ..crate::config::ComfyConfig::default()
    };
    let config = Config {
        start_timeout_seconds: 20,
        comfy: Some(comfy_cfg),
        ..Config::default()
    };
    let store = Arc::new(Store::new());
    tokio::spawn(crate::metrics::supervise(flare.clone(), store.clone()));
    let app = App::new(config, flare, store, keys, None, directory.join("state"));
    let router = router(Arc::new(app));

    // 1. Full start using default_group (`glm53f`): Flare first, then ComfyUI.
    let (status, _) = post_json(&router, "/api/full/start", &secret, "").await;
    assert_eq!(status, StatusCode::ACCEPTED);
    let op = finished(&router, &secret).await;
    assert_eq!(op["state"], "succeeded", "{op}");
    assert_eq!(op["phase"], "ready");
    let log: Vec<&str> = op["log"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(Value::as_str)
        .collect();
    let flare_pos = log
        .iter()
        .position(|l| l.contains("flare orbit run --name glm53f"))
        .unwrap();
    let comfy_pos = log
        .iter()
        .position(|l| l.contains("fake-comfy start"))
        .unwrap();
    assert!(
        flare_pos < comfy_pos,
        "Flare must start before ComfyUI: {log:?}"
    );

    // 2. GET /api/comfy and GET /api/comfy/logs both work.
    let (status, body) = get_json(&router, "/api/comfy", Some(&secret)).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["state"], "ready");
    assert_eq!(body["version"], "0.3.21");

    let log_req = axum::http::Request::builder()
        .uri("/api/comfy/logs")
        .header("authorization", format!("Bearer {secret}"))
        .body(Body::empty())
        .unwrap();
    let log_resp = router.clone().oneshot(log_req).await.unwrap();
    assert_eq!(log_resp.status(), StatusCode::OK);
    let mut log_body = log_resp.into_body();
    let frame = tokio::time::timeout(Duration::from_secs(3), log_body.frame())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let text = std::str::from_utf8(frame.data_ref().unwrap()).unwrap();
    assert!(text.contains("ComfyUI started on :7676"), "{text}");
    drop(log_body);

    // 3. Plain Flare switch while ComfyUI runs succeeds with a KV-cache warning.
    let (status, body) = post_json(&router, "/api/switch", &secret, r#"{"to":"mimo26f"}"#).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    assert!(
        body["warning"]
            .as_str()
            .unwrap_or("")
            .contains("ComfyUI is running"),
        "{body}"
    );
    assert_eq!(finished(&router, &secret).await["state"], "succeeded");

    // 4. Busy check blocks both /api/comfy/stop and /api/full/stop unless forced.
    busy_jobs.store(2, Ordering::Relaxed);
    let (status, body) = post_json(&router, "/api/comfy/stop", &secret, "").await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["busy"]["service"], "comfy");
    assert_eq!(body["busy"]["running"], 2);
    let (status, body) = post_json(&router, "/api/full/stop", &secret, "").await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["busy"]["service"], "comfy");

    // 5. Forced full stop stops ComfyUI FIRST, then Flare.
    let (status, _) = post_json(&router, "/api/full/stop", &secret, r#"{"force":true}"#).await;
    assert_eq!(status, StatusCode::ACCEPTED);
    let op = finished(&router, &secret).await;
    assert_eq!(op["state"], "succeeded", "{op}");
    let log: Vec<&str> = op["log"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(Value::as_str)
        .collect();
    let comfy_stop_pos = log
        .iter()
        .position(|l| l.contains("fake-comfy stop"))
        .unwrap();
    let flare_stop_pos = log
        .iter()
        .position(|l| l.contains("flare orbit stop mimo26f"))
        .unwrap();
    assert!(
        comfy_stop_pos < flare_stop_pos,
        "ComfyUI must stop before Flare: {log:?}"
    );

    // 6. Full restart brings both back cleanly.
    busy_jobs.store(0, Ordering::Relaxed);
    let (status, _) = post_json(
        &router,
        "/api/full/restart",
        &secret,
        r#"{"group":"glm53f"}"#,
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    let op = finished(&router, &secret).await;
    assert_eq!(op["state"], "succeeded", "{op}");
    assert_eq!(op["phase"], "ready");

    comfy_server.abort();
    let _ = std::fs::remove_dir_all(&directory);
}

#[tokio::test]
async fn metrics_return_the_requested_window() {
    let (router, key) = app("metrics", None);
    let (_, body) = get_json(&router, "/api/metrics?window=5&group=glm53f", Some(&key)).await;
    assert_eq!(body["window_seconds"], 5);
    let group = &body["groups"]["glm53f"];
    // The window counts back from the controller's clock at the last sample; rank zero's
    // metrics were read half a second before it, so five of its reads fall inside.
    assert_eq!(group["series"]["at"].as_array().unwrap().len(), 5);
    assert_eq!(
        body["nodes"]["spark-0"]["series"]["at"]
            .as_array()
            .unwrap()
            .len(),
        6
    );
    assert!(group["peaks"]["generation_tps"]["value"].as_f64().unwrap() > 0.0);
    let (_, body) = get_json(&router, "/api/metrics?window=999999", Some(&key)).await;
    assert_eq!(body["window_seconds"], 3600);
    let (_, body) = get_json(&router, "/api/metrics?group=absent", Some(&key)).await;
    assert_eq!(body["groups"], json!({}));
    assert!(body["nodes"]["spark-1"]["series"]["at"].is_array());
}

#[test]
fn a_public_host_replaces_the_node_name_in_urls() {
    assert_eq!(
        with_host("http://spark-0:7777", "192.0.2.11"),
        "http://192.0.2.11:7777"
    );
    assert_eq!(
        with_host("http://[::1]:8000", "sparks.lan"),
        "http://sparks.lan:8000"
    );
    assert_eq!(with_host("http://spark-0", "a"), "http://a");
    assert_eq!(with_host("spark-0", "a"), "spark-0");
}

#[tokio::test]
async fn tools_endpoint_probes_builtin_and_custom_entries() {
    use std::os::unix::fs::PermissionsExt;

    let dir = std::env::temp_dir().join(format!("chaldea-tools-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let fake_tool = dir.join("my-tool");
    std::fs::write(&fake_tool, "#!/bin/sh\necho 'my-tool 1.2.3'\n").unwrap();
    std::fs::set_permissions(&fake_tool, std::fs::Permissions::from_mode(0o755)).unwrap();

    let mut keys = Keys::open(&dir).unwrap();
    let secret = keys.create("aurora").unwrap();
    let flare = Flare::cli(
        PathBuf::from(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fake-flare")),
        Some("sparks".into()),
        Vec::new(),
    );
    let config = Config {
        tools: vec![
            crate::config::ToolEntry {
                name: "corona".into(),
                program: None,
                version_args: None,
                description: None,
                check: None,
                repo: None,
                package: None,
                install_hint: None,
                enabled: Some(false),
            },
            crate::config::ToolEntry {
                name: "my-tool".into(),
                program: Some(fake_tool),
                version_args: Some(vec!["--version".into()]),
                description: Some("Custom test tool".into()),
                check: Some(crate::config::ToolCheckKind::None),
                repo: None,
                package: None,
                install_hint: None,
                enabled: None,
            },
        ],
        ..Config::default()
    };
    let app = Arc::new(App::new(
        config,
        flare,
        Arc::new(Store::new()),
        keys,
        None,
        dir.join("state"),
    ));
    let router = router(app);

    let (status, body) = get_json(&router, "/api/tools", Some(&secret)).await;
    assert_eq!(status, StatusCode::OK);
    let list = body["tools"].as_array().unwrap();
    assert!(!list.iter().any(|t| t["name"] == "corona"));
    let mine = list.iter().find(|t| t["name"] == "my-tool").unwrap();
    assert_eq!(mine["installed"], true);
    assert_eq!(mine["version"], "my-tool 1.2.3");
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread")]
async fn maintenance_pauses_at_reboot_gate_and_reboots_only_after_confirm() {
    use std::os::unix::fs::PermissionsExt;

    let dir = std::env::temp_dir().join(format!("chaldea-maint-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let reboot_flag = dir.join("rebooted.flag");
    let fake_helper = dir.join("fake-spark-update");
    std::fs::write(
        &fake_helper,
        format!(
            "#!/bin/sh\n\
                 if [ \"$1\" = \"upgrade\" ]; then\n\
                   echo 'apt-get update ok'\n\
                   echo 'fwupdmgr upgrade ok'\n\
                   echo 'REBOOT_REQUIRED=1'\n\
                   exit 0\n\
                 fi\n\
                 if [ \"$1\" = \"reboot\" ]; then\n\
                   touch \"{}\"\n\
                   echo 'reboot scheduled'\n\
                   exit 0\n\
                 fi\n\
                 exit 2\n",
            reboot_flag.display()
        ),
    )
    .unwrap();
    std::fs::set_permissions(&fake_helper, std::fs::Permissions::from_mode(0o755)).unwrap();

    let mut keys = Keys::open(&dir).unwrap();
    let secret = keys.create("aurora").unwrap();
    let flare = Flare::cli(
        PathBuf::from(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fake-flare")),
        Some("sparks".into()),
        Vec::new(),
    );
    let local_node = crate::sys::hostname_short();
    let mut config = Config::default();
    config.maintenance.upgrade_cmd = vec![fake_helper.display().to_string(), "upgrade".into()];
    config.maintenance.reboot_cmd = vec![fake_helper.display().to_string(), "reboot".into()];
    config.maintenance.verify_reboot_timeout_seconds = 0;
    config.maintenance.nodes = vec![local_node.clone()];

    // Store with a serving model verifies busy refusal unless `force=true`.
    let store = Arc::new(crate::metrics::tests::recorded());
    let app = Arc::new(App::new(
        config,
        flare,
        store,
        keys,
        None,
        dir.join("state"),
    ));
    let router = router(app);

    let (status, _) = post_json(&router, "/api/maintenance/update", &secret, "{}").await;
    assert_eq!(status, StatusCode::CONFLICT);

    let (status, body) = post_json(
        &router,
        "/api/maintenance/update",
        &secret,
        r#"{"force":true}"#,
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");

    let mut job = Value::Null;
    for _ in 0..80 {
        let (_, body) = get_json(&router, "/api/maintenance", Some(&secret)).await;
        if body["job"]["state"] == "awaiting_reboot" {
            job = body["job"].clone();
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(job["state"], "awaiting_reboot", "{job}");
    assert_eq!(job["any_needs_reboot"], true);
    assert_eq!(job["nodes"][&local_node]["status"], "upgraded");
    assert!(
        !reboot_flag.exists(),
        "upgrade must never reboot without explicit confirmation"
    );

    // Explicitly confirm reboot.
    let (status, body) = post_json(
        &router,
        "/api/maintenance/reboot",
        &secret,
        r#"{"force":true}"#,
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");

    for _ in 0..80 {
        let (_, body) = get_json(&router, "/api/maintenance", Some(&secret)).await;
        if body["job"]["state"] == "succeeded" {
            job = body["job"].clone();
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(job["state"], "succeeded", "{job}");
    assert_eq!(job["kind"], "reboot", "{job}");
    assert_eq!(job["nodes"][&local_node]["status"], "rebooted");
    assert!(reboot_flag.exists());

    // Dismiss path check: start another update and dismiss without rebooting.
    let (status, _) = post_json(
        &router,
        "/api/maintenance/update",
        &secret,
        r#"{"force":true}"#,
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    for _ in 0..80 {
        let (_, body) = get_json(&router, "/api/maintenance", Some(&secret)).await;
        if body["job"]["state"] == "awaiting_reboot" {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let (status, body) = post_json(&router, "/api/maintenance/dismiss", &secret, "").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["job"]["state"], "completed_no_reboot");

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread")]
async fn standalone_reboot_and_shutdown_enforce_scopes_busy_guard_and_post_upgrade_shutdown() {
    use std::os::unix::fs::PermissionsExt;

    let dir = std::env::temp_dir().join(format!("chaldea-power-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let reboot_flag = dir.join("rebooted");
    let shutdown_flag = dir.join("shutdown");
    let fake_helper = dir.join("fake-spark-update");
    std::fs::write(
        &fake_helper,
        format!(
            "#!/bin/sh\n\
             if [ \"$1\" = \"upgrade\" ]; then\n\
               echo \"REBOOT_REQUIRED=1\"\n\
             elif [ \"$1\" = \"reboot\" ]; then\n\
               touch \"{}\"\n\
               echo \"reboot scheduled\"\n\
             elif [ \"$1\" = \"shutdown\" ]; then\n\
               touch \"{}\"\n\
               echo \"shutdown scheduled\"\n\
             fi\n",
            reboot_flag.display(),
            shutdown_flag.display()
        ),
    )
    .unwrap();
    std::fs::set_permissions(&fake_helper, std::fs::Permissions::from_mode(0o755)).unwrap();

    let mut keys = Keys::open(&dir).unwrap();
    let ctrl_secret = keys
        .create_with_options("ops", KeyScope::Control, None)
        .unwrap();
    let admin_secret = keys
        .create_with_options("boss", KeyScope::Admin, None)
        .unwrap();
    let flare = Flare::cli(
        PathBuf::from(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fake-flare")),
        Some("sparks".into()),
        Vec::new(),
    );
    let local_node = crate::sys::hostname_short();
    let mut config = Config::default();
    config.maintenance.upgrade_cmd = vec![fake_helper.display().to_string(), "upgrade".into()];
    config.maintenance.reboot_cmd = vec![fake_helper.display().to_string(), "reboot".into()];
    config.maintenance.shutdown_cmd = vec![fake_helper.display().to_string(), "shutdown".into()];
    config.maintenance.verify_reboot_timeout_seconds = 0;
    config.maintenance.nodes = vec![local_node.clone()];

    // Recorded store has an active serving model to verify busy guards.
    let store = Arc::new(crate::metrics::tests::recorded());
    let app = Arc::new(App::new(
        config,
        flare,
        store,
        keys,
        None,
        dir.join("state"),
    ));
    let router = router(app);

    // 1. Control scope is forbidden on shutdown and reboot.
    let (status, _) = post_json(&router, "/api/maintenance/shutdown", &ctrl_secret, "{}").await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (status, _) = post_json(&router, "/api/maintenance/reboot", &ctrl_secret, "{}").await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    // 2. Standalone reboot & shutdown refuse while a model is serving unless `force: true`.
    let (status, _) = post_json(&router, "/api/maintenance/reboot", &admin_secret, "{}").await;
    assert_eq!(status, StatusCode::CONFLICT);
    let (status, _) = post_json(&router, "/api/maintenance/shutdown", &admin_secret, "{}").await;
    assert_eq!(status, StatusCode::CONFLICT);

    // 3. Standalone reboot works directly without any prior upgrade job.
    let (status, body) = post_json(
        &router,
        "/api/maintenance/reboot",
        &admin_secret,
        r#"{"force":true}"#,
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    assert_eq!(body["job"]["kind"], "reboot");
    let mut job = Value::Null;
    for _ in 0..80 {
        let (_, b) = get_json(&router, "/api/maintenance", Some(&admin_secret)).await;
        if b["job"]["state"] == "succeeded" {
            job = b["job"].clone();
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(job["state"], "succeeded", "{job}");
    assert_eq!(job["kind"], "reboot", "{job}");
    assert_eq!(job["nodes"][&local_node]["status"], "rebooted");
    assert!(reboot_flag.exists());

    // 4. Standalone shutdown works directly and marks node `shutdown`.
    let (status, body) = post_json(
        &router,
        "/api/maintenance/shutdown",
        &admin_secret,
        r#"{"force":true}"#,
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    assert_eq!(body["job"]["kind"], "shutdown");
    for _ in 0..80 {
        let (_, b) = get_json(&router, "/api/maintenance", Some(&admin_secret)).await;
        if b["job"]["state"] == "succeeded" {
            job = b["job"].clone();
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(job["state"], "succeeded", "{job}");
    assert_eq!(job["nodes"][&local_node]["status"], "shutdown");
    assert!(shutdown_flag.exists());

    // 5. Post-upgrade shutdown works cleanly from `awaiting_reboot` gate too.
    let _ = std::fs::remove_file(&shutdown_flag);
    let (status, _) = post_json(
        &router,
        "/api/maintenance/update",
        &admin_secret,
        r#"{"force":true}"#,
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    for _ in 0..80 {
        let (_, b) = get_json(&router, "/api/maintenance", Some(&admin_secret)).await;
        if b["job"]["state"] == "awaiting_reboot" {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let (status, body) = post_json(
        &router,
        "/api/maintenance/shutdown",
        &admin_secret,
        r#"{"force":true}"#,
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    assert_eq!(body["job"]["kind"], "shutdown", "{body}");
    for _ in 0..80 {
        let (_, b) = get_json(&router, "/api/maintenance", Some(&admin_secret)).await;
        if b["job"]["state"] == "succeeded" {
            job = b["job"].clone();
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(job["state"], "succeeded", "{job}");
    assert_eq!(job["kind"], "shutdown", "{job}");
    assert_eq!(job["nodes"][&local_node]["status"], "shutdown");
    assert!(shutdown_flag.exists());

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread")]
async fn catalog_diffs_forks_tracks_local_revisions_downloads_and_deletes_safely() {
    use std::os::unix::fs::PermissionsExt;

    let dir = std::env::temp_dir().join(format!("chaldea-catalog-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let models_dir = dir.join("models");
    let main_repo = dir.join("recipes-main");
    let fork_repo = dir.join("recipes-fork");
    std::fs::create_dir_all(&models_dir).unwrap();
    std::fs::create_dir_all(main_repo.join("hyperflare_recipes/recipes/glm53")).unwrap();
    std::fs::create_dir_all(fork_repo.join("hyperflare_recipes/recipes/glm53")).unwrap();
    std::fs::create_dir_all(fork_repo.join("hyperflare_recipes/recipes/custom_exp")).unwrap();

    std::fs::write(
        main_repo.join("hyperflare_recipes/recipes/glm53/recipe.py"),
        r#"
RECIPE = Recipe(
    name="glm53",
    served_model_name="GLM-5.3-Flash",
    checkpoints=(
        Checkpoint(
            alias="glm-5.3-flash",
            repository="nvidia/GLM-5.3-Flash-FP4-Local",
            revision="1111111111111111111111111111111111111111",
            stored_bytes=1024,
            device_bytes=1024,
        ),
    ),
    context=1048576,
    ranks={1: _c(), 2: _c(), 4: _c()},
)
"#,
    )
    .unwrap();
    // Fork overrides glm53 revision AND adds a brand-new recipe.
    std::fs::write(
        fork_repo.join("hyperflare_recipes/recipes/glm53/recipe.py"),
        r#"
RECIPE = Recipe(
    name="glm53",
    served_model_name="GLM-5.3-Flash",
    checkpoints=(
        Checkpoint(
            alias="glm-5.3-flash",
            repository="nvidia/GLM-5.3-Flash-FP4-Local",
            revision="2222222222222222222222222222222222222222",
            stored_bytes=1024,
            device_bytes=1024,
        ),
    ),
    context=1048576,
    ranks={2: _c(), 4: _c()},
)
"#,
    )
    .unwrap();
    std::fs::write(
        fork_repo.join("hyperflare_recipes/recipes/custom_exp/recipe.py"),
        r#"
RECIPE = Recipe(
    name="custom_exp",
    served_model_name="Custom-Exp",
    checkpoints=(
        Checkpoint(
            alias="custom-exp",
            repository="myorg/Custom-Exp-NVFP4",
            revision="3333333333333333333333333333333333333333",
            stored_bytes=2048,
            device_bytes=2048,
        ),
    ),
    context=262144,
    ranks={1: _c(), 2: _c()},
)
"#,
    )
    .unwrap();

    // Fake `hf` CLI that writes a dummy file into `--local-dir`.
    let fake_hf = dir.join("fake-hf");
    std::fs::write(
        &fake_hf,
        "#!/bin/sh\n\
             # hf download REPO --revision REV --local-dir DIR\n\
             echo \"downloading $2 @ $4 into $6\"\n\
             mkdir -p \"$6\"\n\
             echo '{\"arch\":\"glm\"}' > \"$6/config.json\"\n\
             exit 0\n",
    )
    .unwrap();
    std::fs::set_permissions(&fake_hf, std::fs::Permissions::from_mode(0o755)).unwrap();

    let mut keys = Keys::open(&dir).unwrap();
    let secret = keys.create("aurora").unwrap();
    let flare = Flare::cli(
        PathBuf::from(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fake-flare")),
        Some("sparks".into()),
        Vec::new(),
    );
    let mut config = Config::default();
    let cores_dir = dir.join("local-cores");
    std::fs::create_dir_all(&cores_dir).unwrap();
    config.catalog.models_dir = models_dir.clone();
    config.catalog.cores_dir = Some(cores_dir.clone());
    config.catalog.hf_program = fake_hf;
    config.catalog.recipes = vec![
        crate::config::RecipeSourceConfig {
            name: "main".into(),
            repo: None,
            branch: "main".into(),
            local_path: Some(main_repo),
            baseline: Some(true),
        },
        crate::config::RecipeSourceConfig {
            name: "my-fork".into(),
            repo: None,
            branch: "main".into(),
            local_path: Some(fork_repo),
            baseline: None,
        },
    ];

    let app = Arc::new(App::new(
        config,
        flare,
        Arc::new(Store::new()),
        keys,
        None,
        dir.join("state"),
    ));
    let router = router(app);

    let (status, cat) = get_json(&router, "/api/catalog/recipes?refresh=1", Some(&secret)).await;
    assert_eq!(status, StatusCode::OK);
    let recipes = cat["recipes"].as_array().unwrap();
    assert_eq!(recipes.len(), 3, "{cat}");
    let main_glm = recipes
        .iter()
        .find(|r| r["source_kind"] == "main" && r["alias"] == "glm-5.3-flash")
        .unwrap();
    assert_eq!(main_glm["local_status"], "not_downloaded");
    assert!(
            main_glm["hf_command"]
                .as_str()
                .unwrap()
                .contains("hf download nvidia/GLM-5.3-Flash-FP4-Local --revision 1111111111111111111111111111111111111111 --local-dir")
        );
    let fork_glm = recipes
        .iter()
        .find(|r| r["source_kind"] == "fork_override" && r["alias"] == "glm-5.3-flash")
        .unwrap();
    assert_eq!(fork_glm["source_name"], "my-fork");
    assert_eq!(
        fork_glm["overrides_revision"],
        "1111111111111111111111111111111111111111"
    );
    let fork_custom = recipes
        .iter()
        .find(|r| r["source_kind"] == "fork_new" && r["alias"] == "custom-exp")
        .unwrap();
    assert_eq!(fork_custom["source_name"], "my-fork");

    // Download the main revision via POST /api/downloads.
    let (status, dl) = post_json(
            &router,
            "/api/downloads",
            &secret,
            r#"{"repository":"nvidia/GLM-5.3-Flash-FP4-Local","revision":"1111111111111111111111111111111111111111","source":"main"}"#,
        )
        .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{dl}");

    for _ in 0..80 {
        let (_, st) = get_json(&router, "/api/downloads", Some(&secret)).await;
        if st["current"]["state"] == "succeeded" {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    // Catalog now sees main as `up_to_date` and fork_override as `update_available`!
    let (_, cat2) = get_json(&router, "/api/catalog/recipes", Some(&secret)).await;
    let r2 = cat2["recipes"].as_array().unwrap();
    let main2 = r2
        .iter()
        .find(|r| r["source_kind"] == "main" && r["alias"] == "glm-5.3-flash")
        .unwrap();
    let fork2 = r2
        .iter()
        .find(|r| r["source_kind"] == "fork_override" && r["alias"] == "glm-5.3-flash")
        .unwrap();
    assert_eq!(main2["local_status"], "up_to_date", "{cat2}");
    assert_eq!(fork2["local_status"], "update_available", "{cat2}");
    assert_eq!(cat2["local_dirs"].as_array().unwrap().len(), 1);

    // Path traversal is rejected; missing confirm is rejected; confirm=true deletes cleanly.
    let (status, _) = post_json(
        &router,
        "/api/models/delete",
        &secret,
        r#"{"dir_name":"../escape","confirm":true}"#,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    let (status, _) = post_json(
        &router,
        "/api/models/delete",
        &secret,
        r#"{"dir_name":"GLM-5.3-Flash-FP4-Local","confirm":false}"#,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    let (status, del) = post_json(
        &router,
        "/api/models/delete",
        &secret,
        r#"{"dir_name":"GLM-5.3-Flash-FP4-Local","confirm":true}"#,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{del}");
    assert_eq!(del["deleted"], "GLM-5.3-Flash-FP4-Local");
    assert_eq!(del["target"], "models");
    assert!(!models_dir.join("GLM-5.3-Flash-FP4-Local").exists());

    // HF download of a FLARE core repo auto-routes to local `cores_dir` (never NFS `models_dir`)
    // and `POST /api/models/delete` with `target: "cores"` safely removes it.
    let (status, core_dl) = post_json(
            &router,
            "/api/downloads",
            &secret,
            r#"{"repository":"JMNI-Labs/Qwen3.8-Flash-Next-CSF-QAD-FLARE","revision":"gb10-tp2","mode":"hf"}"#,
        )
        .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{core_dl}");
    assert_eq!(core_dl["job"]["target"], "cores");
    assert_eq!(
        core_dl["job"]["dir_name"],
        "Qwen3.8-Flash-Next-CSF-QAD-FLARE-gb10-tp2"
    );
    for _ in 0..80 {
        let (_, st) = get_json(&router, "/api/downloads", Some(&secret)).await;
        if st["current"]["state"] != "running" {
            assert_eq!(st["current"]["state"], "succeeded", "{st}");
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(
        cores_dir
            .join("Qwen3.8-Flash-Next-CSF-QAD-FLARE-gb10-tp2")
            .is_dir()
    );
    assert!(
        !models_dir
            .join("Qwen3.8-Flash-Next-CSF-QAD-FLARE-gb10-tp2")
            .exists()
    );

    let (status, del_core) = post_json(
            &router,
            "/api/models/delete",
            &secret,
            r#"{"dir_name":"Qwen3.8-Flash-Next-CSF-QAD-FLARE-gb10-tp2","target":"cores","confirm":true}"#,
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{del_core}");
    assert_eq!(del_core["target"], "cores");
    assert!(
        !cores_dir
            .join("Qwen3.8-Flash-Next-CSF-QAD-FLARE-gb10-tp2")
            .exists()
    );

    // Inspect rejects invalid HF links with 400.
    let (status, _) = get_json(
        &router,
        "/api/catalog/cores/inspect?url=not-a-repo",
        Some(&secret),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    // Download mode "flare" runs `flare download <repo> --revision <rev>` cleanly.
    let fake_flare_dl = dir.join("fake-flare-dl");
    std::fs::write(
        &fake_flare_dl,
        "#!/bin/sh\n\
             if [ \"$1\" = \"download\" ]; then\n\
               echo \"downloading core $2 @ $4\" >&2\n\
               echo \"/cache/cores/$2-$4\"\n\
               exit 0\n\
             fi\n\
             exit 1\n",
    )
    .unwrap();
    std::fs::set_permissions(&fake_flare_dl, std::fs::Permissions::from_mode(0o755)).unwrap();
    let mut keys2 = Keys::open(&dir.join("k2")).unwrap();
    let secret2 = keys2.create("aurora").unwrap();
    let flare2 = Flare::cli(fake_flare_dl, Some("sparks".into()), Vec::new());
    let app2 = Arc::new(App::new(
        Config::default(),
        flare2,
        Arc::new(Store::new()),
        keys2,
        None,
        dir.join("state2"),
    ));
    let router2 = super::router(app2);
    let (status, dl2) = post_json(
            &router2,
            "/api/downloads",
            &secret2,
            r#"{"repository":"JMNI-Labs/Qwen3.8-Flash-Next-CSF-QAD-FLARE","revision":"gb10-tp2","mode":"flare"}"#,
        )
        .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{dl2}");
    assert_eq!(dl2["job"]["mode"], "flare");
    assert_eq!(dl2["job"]["target"], "flare_cache");
    let mut finished_dl = Value::Null;
    for _ in 0..80 {
        let (_, st) = get_json(&router2, "/api/downloads", Some(&secret2)).await;
        if st["current"]["state"] != "running" {
            finished_dl = st["current"].clone();
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(finished_dl["state"], "succeeded", "{finished_dl}");
    assert!(
        finished_dl["log"]
            .as_array()
            .unwrap()
            .iter()
            .any(|l| l.as_str().is_some_and(|s| s.contains("/cache/cores/")))
    );

    // `POST /api/cores/push` stages cores directly onto target Sparks' local NVMe caches
    // via `flare orbit push`, validating ring topology (rejects diagonal, auto-adds --roce-chain).
    let fake_push = dir.join("fake-flare-push");
    std::fs::write(
        &fake_push,
        "#!/bin/sh\n\
             if [ \"$1\" = \"orbit\" ] && [ \"$2\" = \"push\" ]; then\n\
               echo \"PUSH_ARGS: $*\"\n\
               exit 0\n\
             fi\n\
             if [ \"$1\" = \"orbit\" ] && [ \"$2\" = \"cores\" ]; then\n\
               cat \"$(dirname \"$0\")/cores.json\"\n\
               exit 0\n\
             fi\n\
             exit 1\n",
    )
    .unwrap();
    std::fs::set_permissions(&fake_push, std::fs::Permissions::from_mode(0o755)).unwrap();
    std::fs::write(
            dir.join("cores.json"),
            r#"{"cluster":"sparks","nodes":[{"name":"spark-0","reachable":true,"free_bytes":1000,"cores":[]},{"name":"spark-2","reachable":true,"free_bytes":2000,"cores":[{"name":"qwen38-gb10-tp2","files":[{"name":"qwen38-gb10-tp2.safetensors","size":500}],"verified":true,"bytes":500}]},{"name":"spark-3","reachable":true,"free_bytes":2000,"cores":[{"name":"qwen38-gb10-tp2","files":[{"name":"qwen38-gb10-tp2.safetensors","size":250}],"verified":true,"bytes":250}]}]}"#,
        )
        .unwrap();
    let cold_dir = dir.join("cold-nfs");
    let cold_ckpt = cold_dir.join("Qwen3-32B-Source");
    let cold_core = cold_dir.join("Qwen3-32B-FLARE");
    std::fs::create_dir_all(&cold_ckpt).unwrap();
    std::fs::create_dir_all(&cold_core).unwrap();
    std::fs::write(cold_ckpt.join("config.json"), "{}").unwrap();
    std::fs::write(cold_core.join("model.safetensors"), "fake-core").unwrap();
    std::fs::write(cold_core.join("publisher.json"), "{}").unwrap();

    let mut cfg3 = Config::default();
    cfg3.catalog.models_dir = cold_dir.clone();
    cfg3.catalog.cores_dir = Some(dir.join("hot-cores"));
    cfg3.topology.kind = crate::config::TopologyKind::Ring;
    cfg3.topology.nodes = vec![
        "spark-0".into(),
        "spark-1".into(),
        "spark-2".into(),
        "spark-3".into(),
    ];
    let mut keys3 = Keys::open(&dir.join("k3")).unwrap();
    let secret3 = keys3.create("aurora").unwrap();
    let flare3 = Flare::cli(fake_push, Some("sparks".into()), Vec::new());
    let app3 = Arc::new(App::new(
        cfg3,
        flare3,
        Arc::new(Store::new()),
        keys3,
        None,
        dir.join("state3"),
    ));
    let router3 = super::router(app3);

    // Diagonal TP2 push on ring is rejected.
    let (status, _) = post_json(
        &router3,
        "/api/cores/push",
        &secret3,
        r#"{"core":"JMNI-Labs/Qwen3.8-FLARE","nodes":["spark-0","spark-2"],"revision":"gb10-tp2"}"#,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    // Valid TP2 push onto spark-2,spark-3 runs `flare orbit push` cleanly.
    let (status, pushed) = post_json(
            &router3,
            "/api/cores/push",
            &secret3,
            r#"{"core":"JMNI-Labs/Qwen3.8-FLARE","nodes":["spark-2","spark-3"],"revision":"gb10-tp2","transfer_streams":8}"#,
        )
        .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{pushed}");
    assert_eq!(pushed["job"]["mode"], "orbit_push");
    assert_eq!(pushed["job"]["target"], "orbit_nodes");
    assert_eq!(pushed["job"]["target_nodes"], json!(["spark-2", "spark-3"]));
    let mut finished_push = Value::Null;
    for _ in 0..80 {
        let (_, st) = get_json(&router3, "/api/downloads", Some(&secret3)).await;
        if st["current"]["state"] != "running" {
            finished_push = st["current"].clone();
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(finished_push["state"], "succeeded", "{finished_push}");
    let log_joined: String = finished_push["log"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(Value::as_str)
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
            log_joined.contains("orbit push JMNI-Labs/Qwen3.8-FLARE --to spark-2,spark-3 --transfer-streams 8 --revision gb10-tp2"),
            "{log_joined}"
        );

    // `GET /api/catalog/inventory` returns cold storage classification + per-node NVMe caches + `by_core` matrix.
    let (status, inv) = get_json(&router3, "/api/catalog/inventory", Some(&secret3)).await;
    assert_eq!(status, StatusCode::OK, "{inv}");
    let cold_items = inv["cold_storage"]["items"].as_array().unwrap();
    assert_eq!(cold_items.len(), 2);
    let ckpt_item = cold_items
        .iter()
        .find(|i| i["dir_name"] == "Qwen3-32B-Source")
        .unwrap();
    assert_eq!(ckpt_item["kind"], "ignition_checkpoint");
    let core_item = cold_items
        .iter()
        .find(|i| i["dir_name"] == "Qwen3-32B-FLARE")
        .unwrap();
    assert_eq!(core_item["kind"], "flare_core");
    assert!(
        core_item["promotable_core_path"]
            .as_str()
            .unwrap()
            .ends_with("Qwen3-32B-FLARE/model.safetensors")
    );
    assert_eq!(inv["nodes"].as_array().unwrap().len(), 3);
    let by_core = inv["by_core"].as_array().unwrap();
    assert_eq!(by_core.len(), 1);
    assert_eq!(by_core[0]["name"], "qwen38-gb10-tp2");
    assert_eq!(by_core[0]["display_name"], "qwen38-gb10-tp2.safetensors");
    assert_eq!(by_core[0]["nodes"], json!(["spark-2", "spark-3"]));

    let _ = std::fs::remove_dir_all(&dir);
}

async fn delete_json(router: &Router, path: &str, key: &str) -> (StatusCode, Value) {
    let request = axum::http::Request::builder()
        .method("DELETE")
        .uri(path)
        .header("authorization", format!("Bearer {key}"))
        .body(Body::empty())
        .unwrap();
    let response = router.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    (status, serde_json::from_slice(&bytes).unwrap())
}

#[tokio::test]
async fn group_builder_launch_rm_ping_audit_and_config_routes() {
    use std::os::unix::fs::PermissionsExt;

    let dir = std::env::temp_dir().join(format!("chaldea-api-4b-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();

    // Spawn a local mock OpenAI server to test `POST /api/groups/{name}/ping`.
    let mock_openai = Router::new()
        .route(
            "/v1/models",
            get(|| async {
                Json(json!({
                    "object": "list",
                    "data": [{"id": "GLM-5.3-Flash", "max_model_len": 262144}]
                }))
            }),
        )
        .route(
            "/v1/chat/completions",
            post(|| async {
                Json(json!({
                    "id": "chatcmpl-ping",
                    "choices": [{
                        "index": 0,
                        "message": {"role": "assistant", "content": "OK"},
                        "finish_reason": "length"
                    }]
                }))
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mock_addr = listener.local_addr().unwrap();
    let mock_task = tokio::spawn(async move {
        let _ = axum::serve(listener, mock_openai).await;
    });

    // Fake `flare` script supporting `orbit ls --json`, `orbit run ... --dry-run`, and `orbit rm`.
    let fake_flare = dir.join("fake-flare");
    let ls_json = json!({
        "cluster": "sparks",
        "saved": [
            {
                "name": "glm",
                "state": "running",
                "model": "GLM-5.3-Flash",
                "url": format!("http://127.0.0.1:{}", mock_addr.port()),
                "core": "/cores/glm",
                "nodes": ["spark-0", "spark-1"]
            },
            {
                "name": "qwen-old",
                "state": "stopped",
                "model": "Qwen3.8",
                "url": null,
                "core": "/cores/qwen",
                "nodes": ["spark-2", "spark-3"]
            }
        ],
        "nodes": [
            {
                "name": "spark-0",
                "reachable": true,
                "groups": [{
                    "id": "g-1", "name": "glm", "running": true, "rank": 0,
                    "uptime_seconds": 120, "model": "GLM-5.3-Flash"
                }]
            },
            {
                "name": "spark-1",
                "reachable": true,
                "groups": [{
                    "id": "g-1", "name": "glm", "running": true, "rank": 1,
                    "uptime_seconds": 120, "model": "GLM-5.3-Flash"
                }]
            }
        ]
    })
    .to_string();
    std::fs::write(
        &fake_flare,
        format!(
            "#!/bin/sh\n\
                 shift\n\
                 case \"$1\" in\n\
                   ls) printf '%s\\n' '{ls_json}'; exit 0 ;;\n\
                   run) echo \"dry-run placement ok: $*\"; exit 0 ;;\n\
                   rm) echo \"removed group $2\"; exit 0 ;;\n\
                   *) exit 1 ;;\n\
                 esac\n"
        ),
    )
    .unwrap();
    std::fs::set_permissions(&fake_flare, std::fs::Permissions::from_mode(0o755)).unwrap();

    let state_dir = dir.join("state");
    std::fs::create_dir_all(&state_dir).unwrap();
    let mut keys = Keys::open(&state_dir).unwrap();
    let secret = keys.create("aurora").unwrap();
    let mut config = Config::default();
    config.notify.ntfy_url = Some("http://192.0.2.10:8080/chaldea".into());
    config.notify.token = Some("super-secret-ntfy-token-12345".into());
    config.tls = Some(crate::config::TlsConfig {
        cert: PathBuf::from("/etc/chaldea/cert.pem"),
        key: PathBuf::from("/etc/chaldea/key.pem"),
    });

    let flare = Flare::cli(fake_flare, Some("sparks".into()), Vec::new());
    let app = Arc::new(App::new(
        config,
        flare,
        Arc::new(Store::new()),
        keys,
        Some("flare fake".into()),
        state_dir.clone(),
    ));
    let router = super::router(app);

    // 1. Command builder: valid spec + injection rejection.
    let (status, built) = post_json(
        &router,
        "/api/groups/build-command",
        &secret,
        r#"{
                "core": "JMNI-Labs/Qwen3.8-Flash-Next-CSF-QAD-FLARE@gb10-tp2",
                "nodes": ["spark-2", "spark-3"],
                "name": "qwen38",
                "persistent": true,
                "embedding_table_storage": "disk",
                "embedding_table_cache_size": "32G",
                "embedding_table_resident_scales": true,
                "lossless_kv_compression": "gpu"
            }"#,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{built}");
    assert_eq!(built["persistent"], true);
    let cmd_str = built["command"].as_str().unwrap();
    assert!(cmd_str.contains("--nodes spark-2,spark-3"), "{cmd_str}");
    assert!(cmd_str.contains("--name qwen38"), "{cmd_str}");
    assert!(cmd_str.contains("--persistent"), "{cmd_str}");
    assert!(
        cmd_str.contains("--embedding-table-storage disk"),
        "{cmd_str}"
    );
    assert!(
        cmd_str.contains("--lossless-kv-compression gpu"),
        "{cmd_str}"
    );

    let (status, _) = post_json(
        &router,
        "/api/groups/build-command",
        &secret,
        r#"{"core": "foo;rm -rf /", "nodes": ["spark-2"]}"#,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    // 2. Dry-run launch returns 200 with placement output.
    let (status, dry) = post_json(
        &router,
        "/api/groups/launch",
        &secret,
        r#"{
                "core": "JMNI-Labs/Qwen3.8-Flash-Next-CSF-QAD-FLARE@gb10-tp2",
                "nodes": ["spark-2", "spark-3"],
                "name": "qwen38",
                "persistent": true,
                "dry_run": true
            }"#,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{dry}");
    assert_eq!(dry["ok"], true);
    assert!(dry["output"].as_array().unwrap().iter().any(|l| {
        l.as_str()
            .is_some_and(|s| s.contains("dry-run placement ok"))
    }));

    // 3. DELETE /api/groups/{name}: refuses running group (409), removes stopped group (200).
    let (status, _) = delete_json(&router, "/api/groups/glm", &secret).await;
    assert_eq!(status, StatusCode::CONFLICT);
    let (status, removed) = delete_json(&router, "/api/groups/qwen-old", &secret).await;
    assert_eq!(status, StatusCode::OK, "{removed}");
    assert_eq!(removed["removed"], "qwen-old");

    // 4. POST /api/groups/{name}/ping: live OpenAI ping succeeds for running group, 409 for stopped.
    let (status, ping) = post_json(&router, "/api/groups/glm/ping", &secret, "{}").await;
    assert_eq!(status, StatusCode::OK, "{ping}");
    assert_eq!(ping["ok"], true);
    assert_eq!(ping["model"], "GLM-5.3-Flash");
    assert_eq!(ping["status"], 200);
    assert_eq!(ping["reply"], "OK");
    assert!(ping["latency_ms"].is_u64());

    let (status, _) = post_json(&router, "/api/groups/qwen-old/ping", &secret, "{}").await;
    assert_eq!(status, StatusCode::CONFLICT);

    // 5. GET /api/audit: returns newest-first entries including our remove action.
    let (status, audit) = get_json(&router, "/api/audit?limit=10", Some(&secret)).await;
    assert_eq!(status, StatusCode::OK, "{audit}");
    assert!(audit["total"].as_u64().unwrap() >= 1);
    assert_eq!(audit["entries"][0]["kind"], "remove");
    assert_eq!(audit["entries"][0]["group"], "qwen-old");
    assert_eq!(audit["entries"][0]["key"], "aurora");

    // 6. GET /api/config: exposes non-secret config and NEVER leaks tokens or key paths.
    let (status, cfg) = get_json(&router, "/api/config", Some(&secret)).await;
    assert_eq!(status, StatusCode::OK, "{cfg}");
    assert_eq!(cfg["notify"]["enabled"], true);
    assert_eq!(cfg["notify"]["has_token"], true);
    assert_eq!(cfg["tls"]["enabled"], true);
    let raw_cfg = cfg.to_string();
    assert!(!raw_cfg.contains("super-secret-ntfy-token-12345"));
    assert!(!raw_cfg.contains("key.pem"));

    // 7. GET /api/doctor: returns structured preflight checks over HTTP.
    let (status, doc) = get_json(&router, "/api/doctor", Some(&secret)).await;
    assert_eq!(status, StatusCode::OK, "{doc}");
    assert!(doc["checks"].as_array().unwrap().len() >= 6);
    assert!(
        doc["checks"]
            .as_array()
            .unwrap()
            .iter()
            .any(|c| c["name"] == "api_keys" && c["status"] == "pass")
    );

    mock_task.abort();
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn purge_notify_test_cores_cleanup_and_live_sse_streams() {
    use std::os::unix::fs::PermissionsExt;
    use std::sync::atomic::{AtomicUsize, Ordering};

    let dir = std::env::temp_dir().join(format!("chaldea-api-iter5-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();

    // Mock ntfy server counting received alerts.
    let ntfy_hits = Arc::new(AtomicUsize::new(0));
    let hits_clone = ntfy_hits.clone();
    let mock_ntfy = Router::new().route(
        "/chaldea",
        post(move || {
            let hits = hits_clone.clone();
            async move {
                hits.fetch_add(1, Ordering::Relaxed);
                StatusCode::OK
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ntfy_addr = listener.local_addr().unwrap();
    let ntfy_task = tokio::spawn(async move {
        let _ = axum::serve(listener, mock_ntfy).await;
    });

    // Fake `flare` script supporting `models list/remove/gc` and `orbit ls`.
    let fake_flare = dir.join("fake-flare");
    std::fs::write(
            &fake_flare,
            "#!/bin/sh\n\
             if [ \"$1\" = \"models\" ]; then\n\
               case \"$2\" in\n\
                 list) echo '[{\"model\":\"Qwen3.8\",\"version\":\"gb10-tp2\",\"logical_bytes\":1000}]'; exit 0 ;;\n\
                 remove) echo \"removed $3\"; exit 0 ;;\n\
                 gc) echo '{\"reclaimed_bytes\":42000,\"removed_entries\":2}'; exit 0 ;;\n\
               esac\n\
             fi\n\
             if [ \"$1\" = \"orbit\" ] && [ \"$2\" = \"ls\" ]; then\n\
               echo '{\"cluster\":\"sparks\",\"saved\":[],\"nodes\":[{\"name\":\"spark-0\",\"reachable\":true,\"groups\":[]}]}'\n\
               exit 0\n\
             fi\n\
             exit 1\n",
        )
        .unwrap();
    std::fs::set_permissions(&fake_flare, std::fs::Permissions::from_mode(0o755)).unwrap();

    // Fake purge script.
    let fake_purge = dir.join("fake-purge");
    std::fs::write(
        &fake_purge,
        "#!/bin/sh\necho \"purging $CHALDEA_NODES\"\nexit 0\n",
    )
    .unwrap();
    std::fs::set_permissions(&fake_purge, std::fs::Permissions::from_mode(0o755)).unwrap();

    let state_dir = dir.join("state");
    std::fs::create_dir_all(&state_dir).unwrap();
    let mut keys = Keys::open(&state_dir).unwrap();
    let secret = keys.create("aurora").unwrap();

    let mut config = Config {
        pre_start: vec![fake_purge.display().to_string()],
        ..Config::default()
    };
    config.notify.ntfy_url = Some(format!("http://127.0.0.1:{}/chaldea", ntfy_addr.port()));

    let app = Arc::new(App::new(
        config,
        Flare::cli(fake_flare, Some("sparks".into()), Vec::new()),
        Arc::new(Store::new()),
        keys,
        Some("flare fake".into()),
        state_dir.clone(),
    ));
    let router = super::router(app.clone());

    // Subscribe to audit & operation broadcast buses before triggering actions.
    let mut audit_rx = app.audit.subscribe();
    let mut op_rx = app.control.subscribe();

    // 1. POST /api/notify/test sends a real HTTP alert to mock ntfy and audits under "notify".
    let (status, ntfy_res) = post_json(&router, "/api/notify/test", &secret, "{}").await;
    assert_eq!(status, StatusCode::OK, "{ntfy_res}");
    assert_eq!(ntfy_res["ok"], true);
    assert_eq!(ntfy_hits.load(Ordering::Relaxed), 1);
    let ev = tokio::time::timeout(Duration::from_secs(2), audit_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(ev["category"], "notify");
    assert_eq!(ev["event"], "notify_test_sent");

    // 2. GET /api/cores/local, POST /api/cores/remove, POST /api/cores/gc.
    let (status, local_cores) = get_json(&router, "/api/cores/local", Some(&secret)).await;
    assert_eq!(status, StatusCode::OK, "{local_cores}");
    assert_eq!(local_cores["models"][0]["model"], "Qwen3.8");

    let (status, _) = post_json(
        &router,
        "/api/cores/remove",
        &secret,
        r#"{"spec":"Qwen3.8@gb10-tp2","confirm":false}"#,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    let (status, _) = post_json(
        &router,
        "/api/cores/remove",
        &secret,
        r#"{"spec":"bad;rm -rf /","confirm":true}"#,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    let (status, rm_res) = post_json(
        &router,
        "/api/cores/remove",
        &secret,
        r#"{"spec":"Qwen3.8@gb10-tp2","confirm":true}"#,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{rm_res}");
    assert_eq!(rm_res["ok"], true);

    let (status, gc_res) = post_json(
        &router,
        "/api/cores/gc",
        &secret,
        r#"{"prune":true,"downloads":true}"#,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{gc_res}");
    assert_eq!(gc_res["ok"], true);
    assert_eq!(gc_res["results"][0]["report"]["reclaimed_bytes"], 42000);

    // 3. POST /api/cluster/purge runs through operation serializer & streams events.
    let (status, purge_res) = post_json(&router, "/api/cluster/purge", &secret, "{}").await;
    assert_eq!(status, StatusCode::ACCEPTED, "{purge_res}");
    assert_eq!(purge_res["operation"]["kind"], "purge");
    let first_op_ev = tokio::time::timeout(Duration::from_secs(2), op_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(control::operation_event_to_json(&first_op_ev).0, "state");

    // Wait for purge to complete.
    let mut final_phase = String::new();
    for _ in 0..80 {
        let (_, op) = get_json(&router, "/api/operation", Some(&secret)).await;
        if op["operation"]["state"] != "running" {
            final_phase = op["operation"]["phase"].as_str().unwrap_or("").to_owned();
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(final_phase, "purged");

    // 4. Category & event filters on GET /api/audit.
    let (status, cores_audit) =
        get_json(&router, "/api/audit?category=cores&limit=10", Some(&secret)).await;
    assert_eq!(status, StatusCode::OK, "{cores_audit}");
    assert_eq!(cores_audit["total"], 2);
    assert_eq!(cores_audit["entries"][0]["event"], "cores_gc");
    assert_eq!(cores_audit["entries"][1]["event"], "cores_removed");

    let (status, notify_audit) =
        get_json(&router, "/api/audit?category=notify", Some(&secret)).await;
    assert_eq!(status, StatusCode::OK, "{notify_audit}");
    assert_eq!(notify_audit["total"], 1);

    // 5. SSE routes return text/event-stream headers cleanly.
    for sse_path in [
        "/api/operation/stream",
        "/api/benchmark/stream",
        "/api/audit/stream?category=control",
    ] {
        let req = axum::http::Request::builder()
            .uri(sse_path)
            .header("authorization", format!("Bearer {secret}"))
            .body(Body::empty())
            .unwrap();
        let resp = router.clone().oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK, "{sse_path}");
        let ct = resp.headers()[header::CONTENT_TYPE].to_str().unwrap();
        assert!(ct.starts_with("text/event-stream"), "{sse_path}: {ct}");
    }

    ntfy_task.abort();
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn topology_placements_ring_builder_and_multi_group_benchmark_targeting() {
    use std::os::unix::fs::PermissionsExt;

    let dir = std::env::temp_dir().join(format!("chaldea-api-topo-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();

    // Fake `flare` showing spark-0+spark-1 running `glm` and spark-2+spark-3 free.
    let fake_flare = dir.join("fake-flare");
    let ls_json = json!({
            "cluster": "ring",
            "saved": [
                {
                    "name": "glm",
                    "state": "running",
                    "model": "GLM-5.3-Flash",
                    "url": "http://spark-0:7777",
                    "core": "/cores/glm",
                    "nodes": ["spark-0", "spark-1"]
                },
                {
                    "name": "qwen38",
                    "state": "running",
                    "model": "Qwen3.8-Flash-Next",
                    "url": "http://spark-2:7778",
                    "core": "/cores/qwen",
                    "nodes": ["spark-2", "spark-3"]
                }
            ],
            "nodes": [
                {"name": "spark-0", "reachable": true, "groups": [{"id": "g1", "name": "glm", "running": true, "rank": 0}]},
                {"name": "spark-1", "reachable": true, "groups": [{"id": "g1", "name": "glm", "running": true, "rank": 1}]},
                {"name": "spark-2", "reachable": true, "groups": []},
                {"name": "spark-3", "reachable": true, "groups": []}
            ]
        })
        .to_string();
    std::fs::write(
        &fake_flare,
        format!(
            "#!/bin/sh\n\
                 if [ \"$1\" = \"orbit\" ] && [ \"$2\" = \"ls\" ]; then\n\
                   printf '%s\\n' '{ls_json}'\n\
                   exit 0\n\
                 fi\n\
                 exit 1\n"
        ),
    )
    .unwrap();
    std::fs::set_permissions(&fake_flare, std::fs::Permissions::from_mode(0o755)).unwrap();

    // Fake `astrolabe` script.
    let fake_astro = dir.join("fake-astrolabe");
    std::fs::write(
        &fake_astro,
        "#!/bin/sh\n\
             if [ \"$1\" = \"--version\" ]; then echo 'astrolabe 0.9.0'; exit 0; fi\n\
             if [ \"$1\" = \"run\" ]; then\n\
               while [ $# -gt 0 ]; do\n\
                 if [ \"$1\" = \"--json\" ]; then echo '{\"ok\":true}' > \"$2\"; fi\n\
                 shift\n\
               done\n\
               exit 0\n\
             fi\n\
             if [ \"$1\" = \"discord\" ]; then echo 'card'; exit 0; fi\n\
             exit 1\n",
    )
    .unwrap();
    std::fs::set_permissions(&fake_astro, std::fs::Permissions::from_mode(0o755)).unwrap();

    let state_dir = dir.join("state");
    std::fs::create_dir_all(&state_dir).unwrap();
    let mut keys = Keys::open(&state_dir).unwrap();
    let secret = keys.create("aurora").unwrap();

    let mut config = Config::default();
    config.topology = crate::config::TopologyConfig {
        kind: crate::config::TopologyKind::Ring,
        nodes: vec![
            "spark-0".into(),
            "spark-1".into(),
            "spark-2".into(),
            "spark-3".into(),
        ],
        shared_models_mount: Some(PathBuf::from("/mnt/models")),
    };
    config.astrolabe.program = fake_astro;

    // Seed store with TWO simultaneously serving groups (`glm` and `qwen38`).
    let store = Arc::new(Store::new());
    let two_groups: crate::flare::Sample = serde_json::from_value(json!({
            "at": 1_700_000_000_000u64,
            "cluster": "ring",
            "nodes": [
                {
                    "name": "spark-0",
                    "reachable": true,
                    "gpus": [{"index": 0, "group": "glm"}],
                    "groups": [{"id": "g1", "name": "glm", "running": true, "rank": 0, "metrics": {}}]
                },
                {
                    "name": "spark-1",
                    "reachable": true,
                    "gpus": [{"index": 0, "group": "glm"}],
                    "groups": [{"id": "g1", "name": "glm", "running": true, "rank": 1}]
                },
                {
                    "name": "spark-2",
                    "reachable": true,
                    "gpus": [{"index": 0, "group": "qwen38"}],
                    "groups": [{"id": "g2", "name": "qwen38", "running": true, "rank": 0, "metrics": {}}]
                },
                {
                    "name": "spark-3",
                    "reachable": true,
                    "gpus": [{"index": 0, "group": "qwen38"}],
                    "groups": [{"id": "g2", "name": "qwen38", "running": true, "rank": 1}]
                }
            ]
        }))
        .unwrap();
    store.ingest(&two_groups);

    let app = Arc::new(App::new(
        config,
        Flare::cli(fake_flare, Some("ring".into()), Vec::new()),
        store,
        keys,
        Some("flare fake".into()),
        state_dir,
    ));
    let router = super::router(app);

    // 1. GET /api/cluster/placements?tp=2 returns only `[spark-2, spark-3]` on next free port 7779.
    let (status, pl) = get_json(&router, "/api/cluster/placements?tp=2", Some(&secret)).await;
    assert_eq!(status, StatusCode::OK, "{pl}");
    assert_eq!(pl["topology"]["kind"], "ring");
    assert_eq!(pl["placements"].as_array().unwrap().len(), 1);
    assert_eq!(pl["placements"][0]["nodes"], json!(["spark-2", "spark-3"]));
    assert_eq!(pl["placements"][0]["port_suggestion"], 7779);

    // 2. Command builder auto-selects `--roce-chain` for TP3 arc; keeps cold-storage path
    //    unprefixed by default (stages to local NVMe) and prefixes `<rank0>:` when `read_in_place=true`.
    let (status, built_stage) = post_json(
        &router,
        "/api/groups/build-command",
        &secret,
        r#"{
                "core": "/mnt/models/qwen38/model.safetensors",
                "nodes": ["spark-1", "spark-2", "spark-3"],
                "name": "qwen38-tp3",
                "persistent": true
            }"#,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{built_stage}");
    assert_eq!(built_stage["roce_flag"], "--roce-chain");
    assert_eq!(
        built_stage["args"][0],
        "/mnt/models/qwen38/model.safetensors"
    );

    let (status, built) = post_json(
        &router,
        "/api/groups/build-command",
        &secret,
        r#"{
                "core": "/mnt/models/qwen38/model.safetensors",
                "nodes": ["spark-1", "spark-2", "spark-3"],
                "name": "qwen38-tp3",
                "persistent": true,
                "read_in_place": true
            }"#,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{built}");
    assert_eq!(built["roce_flag"], "--roce-chain");
    assert_eq!(
        built["args"][0],
        "spark-1:/mnt/models/qwen38/model.safetensors"
    );

    // Diagonal TP2 (`spark-0, spark-2`) is rejected on a ring.
    let (status, _) = post_json(
        &router,
        "/api/groups/build-command",
        &secret,
        r#"{"core": "org/model@gb10-tp2", "nodes": ["spark-0", "spark-2"]}"#,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    // 3. Multi-group benchmark: omitted `group` returns 400 when 2 groups serve; explicit `group` succeeds!
    let (status, ambig) = post_json(&router, "/api/benchmark", &secret, "{}").await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{ambig}");
    assert!(ambig["error"].as_str().unwrap().contains("multiple groups"));

    let (status, targeted) = post_json(
        &router,
        "/api/benchmark",
        &secret,
        r#"{"group":"qwen38","profile":"quick","suites":["smoke"]}"#,
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{targeted}");
    assert_eq!(targeted["benchmark"]["group"], "qwen38");
    assert_eq!(targeted["benchmark"]["url"], "http://spark-2:7778");

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn services_register_probe_control_overlap_and_deregister() {
    use std::os::unix::fs::PermissionsExt;
    use std::sync::atomic::{AtomicBool, Ordering};

    let dir = std::env::temp_dir().join(format!("chaldea-api-svc-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();

    // Mock ComfyUI server toggled by a marker file created/deleted by fake start/stop scripts.
    let running_marker = dir.join("comfy.running");
    let busy_flag = Arc::new(AtomicBool::new(true));
    let marker_a = running_marker.clone();
    let marker_b = running_marker.clone();
    let busy_b = busy_flag.clone();
    let mock_comfy = Router::new()
            .route(
                "/system_stats",
                get(move || {
                    let m = marker_a.clone();
                    async move {
                        if m.exists() {
                            (
                                StatusCode::OK,
                                Json(json!({
                                    "system": {"comfyui_version": "0.3.20", "ram_total": 128, "ram_free": 64},
                                    "devices": [{"vram_total": 128, "vram_free": 64}]
                                })),
                            )
                                .into_response()
                        } else {
                            StatusCode::SERVICE_UNAVAILABLE.into_response()
                        }
                    }
                }),
            )
            .route(
                "/queue",
                get(move || {
                    let m = marker_b.clone();
                    let b = busy_b.clone();
                    async move {
                        if !m.exists() {
                            return StatusCode::SERVICE_UNAVAILABLE.into_response();
                        }
                        let running = if b.load(Ordering::Relaxed) {
                            json!([["job-1"]])
                        } else {
                            json!([])
                        };
                        (
                            StatusCode::OK,
                            Json(json!({"queue_running": running, "queue_pending": []})),
                        )
                            .into_response()
                    }
                }),
            );
    let comfy_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let comfy_addr = comfy_listener.local_addr().unwrap();
    let comfy_task = tokio::spawn(async move {
        let _ = axum::serve(comfy_listener, mock_comfy).await;
    });

    // Mock HTTP embedding server for dynamic docker service registration.
    let mock_embed = Router::new()
        .route("/health", get(|| async { "ok" }))
        .route(
            "/v1/models",
            get(|| async {
                Json(json!({
                    "object": "list",
                    "data": [{"id": "nvidia/Nemotron-3.5-Embed-8B-NVFP4"}]
                }))
            }),
        );
    let embed_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let embed_addr = embed_listener.local_addr().unwrap();
    let embed_task = tokio::spawn(async move {
        let _ = axum::serve(embed_listener, mock_embed).await;
    });

    let start_script = dir.join("svc-start");
    let stop_script = dir.join("svc-stop");
    let log_file = dir.join("comfy.log");
    std::fs::write(&log_file, "booting comfy\nready on 7676\n").unwrap();
    std::fs::write(
        &start_script,
        format!(
            "#!/bin/sh\ntouch '{}'\necho started\n",
            running_marker.display()
        ),
    )
    .unwrap();
    std::fs::write(
        &stop_script,
        format!(
            "#!/bin/sh\nrm -f '{}'\necho stopped\n",
            running_marker.display()
        ),
    )
    .unwrap();
    std::fs::set_permissions(&start_script, std::fs::Permissions::from_mode(0o755)).unwrap();
    std::fs::set_permissions(&stop_script, std::fs::Permissions::from_mode(0o755)).unwrap();

    let state_dir = dir.join("state");
    std::fs::create_dir_all(&state_dir).unwrap();
    let mut keys = Keys::open(&state_dir).unwrap();
    let secret = keys.create("aurora").unwrap();

    let config = Config {
        orbit_config: Some(dir.join("no-orbit.toml")),
        topology: crate::config::TopologyConfig {
            nodes: vec![
                "spark-0".into(),
                "spark-1".into(),
                "spark-2".into(),
                "spark-3".into(),
            ],
            ..crate::config::TopologyConfig::default()
        },
        services: vec![ServiceConfig {
            id: "comfy-0".into(),
            name: Some("ComfyUI Node 0".into()),
            kind: crate::config::ServiceKind::Comfy,
            category: Some("media".into()),
            driver: crate::config::ServiceDriver::Command,
            node: None,
            url: format!("http://127.0.0.1:{}", comfy_addr.port()),
            log: Some(log_file),
            start: vec![start_script.display().to_string()],
            stop: vec![stop_script.display().to_string()],
            warn_on_flare_overlap: true,
            start_timeout_seconds: 15,
            stop_timeout_seconds: 15,
            ..ServiceConfig::default()
        }],
        ..Config::default()
    };

    let flare = Flare::cli(
        PathBuf::from(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fake-flare")),
        Some("sparks".into()),
        Vec::new(),
    );
    let app = Arc::new(App::new(
        config,
        flare,
        Arc::new(Store::new()),
        keys,
        Some("flare fake".into()),
        state_dir.clone(),
    ));
    let router = super::router(app.clone());

    // 1. Start static command service, verify busy-refusal on stop, then force stop.
    let (status, started) = post_json(&router, "/api/services/comfy-0/start", &secret, "{}").await;
    assert_eq!(status, StatusCode::ACCEPTED, "{started}");
    for _ in 0..80 {
        let (_, op) = get_json(&router, "/api/operation", Some(&secret)).await;
        if op["operation"]["state"] != "running" {
            assert_eq!(op["operation"]["state"], "succeeded", "{op}");
            assert_eq!(op["operation"]["phase"], "ready");
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    // Busy ComfyUI service refuses plain stop with 409 + busy payload.
    let (status, busy_res) = post_json(&router, "/api/services/comfy-0/stop", &secret, "{}").await;
    assert_eq!(status, StatusCode::CONFLICT, "{busy_res}");
    assert_eq!(busy_res["busy"]["service"], "comfy-0");
    assert_eq!(busy_res["busy"]["running"], 1);

    // Logs SSE stream opens cleanly with text/event-stream.
    let log_req = axum::http::Request::builder()
        .uri("/api/services/comfy-0/logs")
        .header("authorization", format!("Bearer {secret}"))
        .body(Body::empty())
        .unwrap();
    let log_resp = router.clone().oneshot(log_req).await.unwrap();
    assert_eq!(log_resp.status(), StatusCode::OK);
    assert!(
        log_resp.headers()[header::CONTENT_TYPE]
            .to_str()
            .unwrap()
            .starts_with("text/event-stream")
    );

    // Force stop succeeds.
    let (status, stop_res) = post_json(
        &router,
        "/api/services/comfy-0/stop",
        &secret,
        r#"{"force":true}"#,
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{stop_res}");
    for _ in 0..80 {
        let (_, op) = get_json(&router, "/api/operation", Some(&secret)).await;
        if op["operation"]["state"] != "running" {
            assert_eq!(op["operation"]["phase"], "stopped", "{op}");
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    // Cannot deregister static uplink.toml service over HTTP.
    let (status, _) = delete_json(&router, "/api/services/comfy-0", &secret).await;
    assert_eq!(status, StatusCode::CONFLICT);

    // 2. Dynamic registration: rejects command driver over HTTP (400), accepts docker (201).
    let (status, _) = post_json(
        &router,
        "/api/services",
        &secret,
        r#"{"id":"evil","driver":"command","start":["/bin/sh"],"url":"http://127.0.0.1:9000"}"#,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    let reg_body = json!({
        "id": "nemotron-embed",
        "name": "Nemotron Embed",
        "kind": "http",
        "category": "embeddings",
        "driver": "docker",
        "container": "nemotron-embed",
        "node": "spark-2",
        "url": format!("http://127.0.0.1:{}", embed_addr.port()),
        "warn_on_flare_overlap": true
    })
    .to_string();
    let (status, created) = post_json(&router, "/api/services", &secret, &reg_body).await;
    assert_eq!(status, StatusCode::CREATED, "{created}");
    assert_eq!(created["service"]["state"], "ready");
    assert_eq!(
        created["service"]["models"][0],
        "nvidia/Nemotron-3.5-Embed-8B-NVFP4"
    );
    assert!(state_dir.join("services.json").exists());

    // Node-aware overlap warning triggers for spark-2, NOT for spark-0 + spark-1.
    assert!(
        app.services
            .overlapping_warnings(&["spark-0".into(), "spark-1".into()])
            .is_empty()
    );
    assert_eq!(
        app.services
            .overlapping_warnings(&["spark-2".into(), "spark-3".into()]),
        vec![("Nemotron Embed".into(), "spark-2".into())]
    );

    // Dynamic service appears in GET /api/services and GET /api/cluster, then deregisters cleanly.
    let (status, list) = get_json(&router, "/api/services", Some(&secret)).await;
    assert_eq!(status, StatusCode::OK, "{list}");
    assert_eq!(list["services"].as_array().unwrap().len(), 2);

    let (status, del) = delete_json(&router, "/api/services/nemotron-embed", &secret).await;
    assert_eq!(status, StatusCode::OK, "{del}");
    assert_eq!(del["removed"], "nemotron-embed");

    let (status, svc_audit) =
        get_json(&router, "/api/audit?category=services", Some(&secret)).await;
    assert_eq!(status, StatusCode::OK, "{svc_audit}");
    assert_eq!(svc_audit["total"], 2);
    assert_eq!(svc_audit["entries"][0]["event"], "service_deregistered");
    assert_eq!(svc_audit["entries"][1]["event"], "service_registered");

    comfy_task.abort();
    embed_task.abort();
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn gateway_routes_report_status_fire_sync_and_redact_config() {
    let received = Arc::new(Mutex::new(Vec::<Value>::new()));
    let rec = received.clone();
    let mock_gw = Router::new().route(
        "/sync",
        post(move |body: String| {
            let rec = rec.clone();
            async move {
                let val: Value = serde_json::from_str(&body).unwrap_or(json!(null));
                rec.lock().unwrap().push(val);
                StatusCode::OK
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let gw_task = tokio::spawn(async move {
        let _ = axum::serve(listener, mock_gw).await;
    });

    let dir = std::env::temp_dir().join(format!("chaldea-api-gw-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let mut keys = Keys::open(&dir).unwrap();
    let secret = keys.create("ops").unwrap();
    let state_dir = dir.join("state");
    std::fs::create_dir_all(&state_dir).unwrap();

    let mut cfg = Config {
        flare: PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fake-flare"),
        ..Config::default()
    };
    let mut hdrs = std::collections::BTreeMap::new();
    hdrs.insert("X-Secret".into(), "do-not-expose".into());
    cfg.gateway_hooks = vec![
        crate::config::GatewayHookConfig {
            name: "dsh-push".into(),
            enabled: true,
            kind: crate::config::GatewayHookKind::Webhook,
            url: Some(format!("http://{addr}/sync")),
            method: "POST".into(),
            payload: crate::config::GatewayHookPayload::Chaldea,
            token: Some("top-secret-bearer".into()),
            headers: hdrs,
            ..crate::config::GatewayHookConfig::default()
        },
        crate::config::GatewayHookConfig {
            name: "disabled-gw".into(),
            enabled: false,
            kind: crate::config::GatewayHookKind::Webhook,
            url: Some(format!("http://{addr}/sync")),
            ..crate::config::GatewayHookConfig::default()
        },
    ];

    let store = Arc::new(Store::new());
    let flare = Flare::cli(cfg.flare.clone(), None, Vec::new());
    let app = Arc::new(App::new(cfg, flare, store, keys, None, state_dir));
    let router = router(app);

    // 1. GET /api/config redacts webhook token and header values.
    let (status, cfg_json) = get_json(&router, "/api/config", Some(&secret)).await;
    assert_eq!(status, StatusCode::OK, "{cfg_json}");
    let cfg_text = cfg_json.to_string();
    assert!(!cfg_text.contains("top-secret-bearer"));
    assert!(!cfg_text.contains("do-not-expose"));
    assert_eq!(cfg_json["gateway_hooks"][0]["name"], "dsh-push");
    assert_eq!(cfg_json["gateway_hooks"][0]["has_token"], true);
    assert_eq!(
        cfg_json["gateway_hooks"][0]["header_names"],
        json!(["X-Secret"])
    );

    // 2. GET /api/gateway before any sync.
    let (status, gw_before) = get_json(&router, "/api/gateway", Some(&secret)).await;
    assert_eq!(status, StatusCode::OK, "{gw_before}");
    assert_eq!(gw_before["hooks"][0]["deliveries"], 0);

    // 3. POST /api/gateway/sync with unknown hook returns 404; disabled hook returns 409.
    let (status, _) = post_json(&router, "/api/gateway/sync", &secret, r#"{"hook":"nope"}"#).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (status, _) = post_json(
        &router,
        "/api/gateway/sync",
        &secret,
        r#"{"hook":"disabled-gw"}"#,
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);

    // 4. POST /api/gateway/sync fires configured hook and records audit.
    let (status, sync_res) = post_json(&router, "/api/gateway/sync", &secret, "{}").await;
    assert_eq!(status, StatusCode::OK, "{sync_res}");
    assert_eq!(sync_res["event"], "manual_sync");
    assert_eq!(sync_res["results"][0]["name"], "dsh-push");
    assert_eq!(sync_res["results"][0]["ok"], true);
    assert_eq!(received.lock().unwrap().len(), 1);
    assert_eq!(received.lock().unwrap()[0]["event"], "manual_sync");

    let (status, gw_after) = get_json(&router, "/api/gateway", Some(&secret)).await;
    assert_eq!(status, StatusCode::OK, "{gw_after}");
    assert_eq!(gw_after["hooks"][0]["deliveries"], 1);
    assert_eq!(gw_after["hooks"][0]["last_ok"], true);

    let (status, gw_audit) = get_json(
        &router,
        "/api/audit?category=gateway&event=manual_sync",
        Some(&secret),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{gw_audit}");
    assert_eq!(gw_audit["total"], 1);
    assert_eq!(gw_audit["entries"][0]["event"], "manual_sync");
    assert_eq!(gw_audit["entries"][0]["key"], "ops");

    gw_task.abort();
    let _ = std::fs::remove_dir_all(&dir);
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
async fn concurrent_key_reload_and_auth_requests_honor_revocation() {
    let dir = std::env::temp_dir().join(format!("chaldea-key-race-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let mut keys = Keys::open(&dir).unwrap();
    let keep_secret = keys.create("keep").unwrap();
    let revoke_secret = keys.create("ephemeral").unwrap();
    let app = Arc::new(App::new(
        Config::default(),
        Flare::cli(
            PathBuf::from(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fake-flare")),
            Some("sparks".into()),
            Vec::new(),
        ),
        Arc::new(crate::metrics::tests::recorded()),
        keys,
        Some("flare fake".into()),
        dir.join("state"),
    ));
    let router = router(app);

    // Concurrently fire authenticated requests while revoking `ephemeral` on disk.
    let dir_clone = dir.clone();
    let mutator = tokio::task::spawn_blocking(move || {
        let mut disk_keys = Keys::open(&dir_clone).unwrap();
        disk_keys.revoke("ephemeral").unwrap();
        disk_keys.create("fresh").unwrap()
    });
    let mut reqs = Vec::new();
    for i in 0..8 {
        let r = router.clone();
        let k = if i % 2 == 0 {
            keep_secret.clone()
        } else {
            revoke_secret.clone()
        };
        reqs.push(tokio::spawn(async move {
            get_json(&r, "/api/cluster", Some(&k)).await.0
        }));
    }
    let fresh_secret = mutator.await.unwrap();
    for (i, h) in reqs.into_iter().enumerate() {
        let status = h.await.unwrap();
        if i % 2 == 0 {
            assert_eq!(status, StatusCode::OK, "retained key must always succeed");
        } else {
            assert!(
                matches!(status, StatusCode::OK | StatusCode::UNAUTHORIZED),
                "unexpected status during concurrent revocation: {status}"
            );
        }
    }
    // After revocation completes on disk, old key is rejected and fresh key is accepted.
    assert_eq!(
        get_json(&router, "/api/cluster", Some(&revoke_secret))
            .await
            .0,
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        get_json(&router, "/api/cluster", Some(&fresh_secret))
            .await
            .0,
        StatusCode::OK
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn api_key_scopes_and_expiry_enforce_least_privilege() {
    let dir = std::env::temp_dir().join(format!("chaldea-key-scopes-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let mut keys = Keys::open(&dir).unwrap();
    let ro_secret = keys
        .create_with_options("monitor", KeyScope::Read, None)
        .unwrap();
    let ctrl_secret = keys
        .create_with_options("operator", KeyScope::Control, None)
        .unwrap();
    let admin_secret = keys
        .create_with_options("admin", KeyScope::Admin, None)
        .unwrap();
    // Inject an already-expired key directly into keys.toml to verify 401 rejection.
    let expired_secret = crate::keys::generate().unwrap();
    let existing_toml = std::fs::read_to_string(keys.path()).unwrap();
    std::fs::write(
            keys.path(),
            format!(
                "{existing_toml}\n[[key]]\nname = \"expired\"\nsha256 = \"{}\"\ncreated = 1700000000\nscope = \"admin\"\nexpires_at = 1700000001\n",
                crate::keys::digest(&expired_secret)
            ),
        )
        .unwrap();
    let keys = Keys::open(&dir).unwrap();
    let state_dir = dir.join("state");
    let app = Arc::new(App::new(
        Config::default(),
        Flare::cli(
            PathBuf::from(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fake-flare")),
            Some("sparks".into()),
            Vec::new(),
        ),
        Arc::new(crate::metrics::tests::recorded()),
        keys,
        Some("flare fake".into()),
        state_dir.clone(),
    ));
    let router = router(app);

    // 1. Expired key is rejected with 401 even on read routes.
    assert_eq!(
        get_json(&router, "/api/cluster", Some(&expired_secret))
            .await
            .0,
        StatusCode::UNAUTHORIZED
    );

    // 2. Read-only key can read cluster/groups/services/audit, and dry-run build-command,
    //    but receives 403 on control and admin mutations (including shared-path POST/DELETE).
    for path in [
        "/api/cluster",
        "/api/groups",
        "/api/services",
        "/api/audit",
        "/api/config",
    ] {
        assert_eq!(
            get_json(&router, path, Some(&ro_secret)).await.0,
            StatusCode::OK,
            "read key should access {path}"
        );
    }
    // Also exercise the single read-tier POST route (dry-run command builder).
    let (bc_st, _) = post_json(&router, "/api/groups/build-command", &ro_secret, "{}").await;
    assert_ne!(bc_st, StatusCode::FORBIDDEN);
    assert_ne!(bc_st, StatusCode::UNAUTHORIZED);

    let (st, body) = post_json(&router, "/api/groups/glm53f/start", &ro_secret, "{}").await;
    assert_eq!(st, StatusCode::FORBIDDEN, "{body}");
    assert!(body["error"].as_str().unwrap_or("").contains("control"));
    assert_eq!(
        post_json(&router, "/api/services", &ro_secret, "{}")
            .await
            .0,
        StatusCode::FORBIDDEN
    );
    // Repeated identical 403s AND arbitrary HTTP extension methods from the same key within
    // 60s all collapse into a single deduped audit record per (key, matched_route).
    for _ in 0..10 {
        assert_eq!(
            post_json(&router, "/api/maintenance/reboot", &ro_secret, "{}")
                .await
                .0,
            StatusCode::FORBIDDEN
        );
    }
    for i in 0..20 {
        let ext_method = Method::from_bytes(format!("X_FLOOD_{i}").as_bytes()).unwrap();
        let req = axum::http::Request::builder()
            .method(ext_method)
            .uri("/api/maintenance/reboot")
            .header("authorization", format!("Bearer {ro_secret}"))
            .body(Body::empty())
            .unwrap();
        let res = router.clone().oneshot(req).await.unwrap();
        assert_eq!(res.status(), StatusCode::FORBIDDEN);
    }

    // 3. Control key passes auth+scope on control routes (409 idle on cancel proves handler ran)
    //    but receives 403 on admin routes (reboot, model delete, core relocate, service register, group rm).
    assert_eq!(
        get_json(&router, "/api/services", Some(&ctrl_secret))
            .await
            .0,
        StatusCode::OK
    );
    assert_eq!(
        post_json(&router, "/api/operation/cancel", &ctrl_secret, "{}")
            .await
            .0,
        StatusCode::CONFLICT
    );
    for admin_post in [
        "/api/maintenance/reboot",
        "/api/maintenance/update",
        "/api/models/delete",
        "/api/cores/relocate",
        "/api/cores/remove",
        "/api/services",
        "/api/groups/launch",
        "/api/downloads",
    ] {
        let (st, body) = post_json(&router, admin_post, &ctrl_secret, "{}").await;
        assert_eq!(
            st,
            StatusCode::FORBIDDEN,
            "control key must be refused on {admin_post}: {body}"
        );
        assert!(body["error"].as_str().unwrap_or("").contains("admin"));
    }
    // DELETE /api/groups/{name} and DELETE /api/services/{id} also require admin.
    let del_req = axum::http::Request::builder()
        .method(Method::DELETE)
        .uri("/api/groups/glm53f")
        .header("authorization", format!("Bearer {ctrl_secret}"))
        .body(Body::empty())
        .unwrap();
    let del_res = router.clone().oneshot(del_req).await.unwrap();
    assert_eq!(del_res.status(), StatusCode::FORBIDDEN);

    // 4. Admin key passes scope enforcement on admin routes (reaches handler validation, not 403).
    let (st, _) = post_json(&router, "/api/models/delete", &admin_secret, "{}").await;
    assert_ne!(st, StatusCode::FORBIDDEN);
    assert_ne!(st, StatusCode::UNAUTHORIZED);

    // 5. Forbidden attempts are recorded in audit.jsonl under category "auth" and deduplicated
    //    per (key, method, route) within the 60s window.
    let (st, audit_body) = get_json(
        &router,
        "/api/audit?category=auth&event=auth_forbidden",
        Some(&ro_secret),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{audit_body}");
    let entries = audit_body["entries"].as_array().unwrap();
    let reboot_403_count = entries
        .iter()
        .filter(|e| e["key"] == "monitor" && e["path"] == "/api/maintenance/reboot")
        .count();
    assert_eq!(
        reboot_403_count, 1,
        "10 identical 403s within 60s must dedupe to 1 audit record: {audit_body}"
    );

    // 6. Redacted URL helper strips secret ntfy/webhook paths and userinfo.
    assert_eq!(
        gateway::redact_secret_url("https://ntfy.sh/secret-topic-99"),
        "https://ntfy.sh/<redacted>"
    );
    assert_eq!(
        gateway::redact_secret_url("http://user:pass@127.0.0.1:8080/hook?token=xyz"),
        "http://127.0.0.1:8080/<redacted>"
    );
    assert_eq!(
        gateway::redact_secret_url("http://127.0.0.1:8080"),
        "http://127.0.0.1:8080"
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn every_registered_route_has_explicit_scope_classification() {
    let src = include_str!("mod.rs");
    let start = src
        .find("pub fn router(app: Arc<App>) -> Router {")
        .expect("router() definition not found");
    let body = &src[start..];
    let protected_end = body
        .find(".route_layer(middleware::from_fn_with_state(")
        .expect("protected router end not found");
    let protected_block = &body[..protected_end];

    let mut pairs: Vec<(Method, String)> = Vec::new();
    let mut cursor = protected_block;
    while let Some(idx) = cursor.find(".route(") {
        cursor = &cursor[idx + 7..];
        let Some(q1) = cursor.find('"') else {
            break;
        };
        let after_q1 = &cursor[q1 + 1..];
        let Some(q2) = after_q1.find('"') else {
            break;
        };
        let path = after_q1[..q2].to_owned();
        // Scan handler expression up to the next `.route(` or end of block.
        let expr_end = after_q1[q2 + 1..]
            .find(".route(")
            .unwrap_or(after_q1.len() - q2 - 1);
        let expr = &after_q1[q2 + 1..q2 + 1 + expr_end];
        if expr.contains("get(") {
            pairs.push((Method::GET, path.clone()));
        }
        if expr.contains("post(") || expr.contains(".post(") {
            pairs.push((Method::POST, path.clone()));
        }
        if expr.contains("delete(") || expr.contains(".delete(") {
            pairs.push((Method::DELETE, path));
        }
    }

    assert_eq!(
        pairs.len(),
        82,
        "expected 82 protected (method, path) pairs in api::router(), got {}: {pairs:?}",
        pairs.len()
    );
    let (mut read_n, mut ctrl_n, mut admin_n) = (0usize, 0usize, 0usize);
    for (method, path) in &pairs {
        let scope = required_scope_explicit(method, path).unwrap_or_else(|| {
            panic!("route {method} {path} is missing from required_scope_explicit")
        });
        match scope {
            KeyScope::Read => read_n += 1,
            KeyScope::Control => ctrl_n += 1,
            KeyScope::Admin => admin_n += 1,
        }
    }
    assert_eq!((read_n, ctrl_n, admin_n), (40, 21, 21));
    // Unclassified routes fail closed to Admin.
    assert_eq!(
        required_scope_explicit(&Method::POST, "/api/future-unclassified"),
        None
    );
    assert_eq!(
        required_scope(&Method::POST, "/api/future-unclassified"),
        KeyScope::Admin
    );
}

#[tokio::test]
async fn self_metrics_exposes_prometheus_and_json_behind_read_auth() {
    let dir = std::env::temp_dir().join(format!("chaldea-self-metrics-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();

    let mut keys = Keys::open(&dir).unwrap();
    let read_secret = keys
        .create_with_options("viewer", KeyScope::Read, None)
        .unwrap();
    let _admin_secret = keys
        .create_with_options("boss", KeyScope::Admin, None)
        .unwrap();
    let store = Arc::new(crate::metrics::tests::recorded());
    let app = Arc::new(App::new(
        Config::default(),
        Flare::cli(PathBuf::from("flare"), None, vec![]),
        store,
        keys,
        Some("0.22.0".into()),
        dir.clone(),
    ));
    let router = router(app);

    // 1. Unauthenticated /api/self-metrics is rejected with 401 and increments unauthorized.
    let res = router
        .clone()
        .oneshot(
            axum::http::Request::builder()
                .uri("/api/self-metrics")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::UNAUTHORIZED);

    // 2. Unauthenticated /api/health succeeds and is tracked under its matched route.
    let res = router
        .clone()
        .oneshot(
            axum::http::Request::builder()
                .uri("/api/health")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);

    // 3. Read key attempting a control mutation gets 403 and increments forbidden.
    let res = router
        .clone()
        .oneshot(
            axum::http::Request::builder()
                .method(Method::POST)
                .uri("/api/groups/g/start")
                .header(header::AUTHORIZATION, format!("Bearer {read_secret}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::FORBIDDEN);

    // 4. Unmatched path and custom HTTP verb are bounded to "<unmatched>" and "OTHER".
    let res = router
        .clone()
        .oneshot(
            axum::http::Request::builder()
                .uri("/api/does-not-exist-12345")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::NOT_FOUND);

    let custom_method = Method::from_bytes(b"PROPFIND").unwrap();
    let res = router
        .clone()
        .oneshot(
            axum::http::Request::builder()
                .method(custom_method)
                .uri("/api/health")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::METHOD_NOT_ALLOWED);

    // 5. Default format with read key returns Prometheus 0.0.4 text exposition.
    let res = router
        .clone()
        .oneshot(
            axum::http::Request::builder()
                .uri("/api/self-metrics")
                .header(header::AUTHORIZATION, format!("Bearer {read_secret}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    assert_eq!(
        res.headers()
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok()),
        Some("text/plain; version=0.0.4; charset=utf-8")
    );
    let bytes = res.into_body().collect().await.unwrap().to_bytes();
    let prom = String::from_utf8(bytes.to_vec()).unwrap();
    assert!(prom.contains("# TYPE chaldea_http_requests_total counter"));
    assert!(prom.contains(
        "chaldea_http_requests_total{method=\"GET\",route=\"/api/health\",status_class=\"2xx\"} 1"
    ));
    assert!(prom.contains(
        "chaldea_http_requests_total{method=\"GET\",route=\"<unmatched>\",status_class=\"4xx\"} 1"
    ));
    assert!(prom.contains(
        "chaldea_http_requests_total{method=\"OTHER\",route=\"/api/health\",status_class=\"4xx\"} 1"
    ));
    assert!(prom.contains("chaldea_http_auth_failures_total{reason=\"unauthorized\"} 1"));
    assert!(prom.contains("chaldea_http_auth_failures_total{reason=\"forbidden\"} 1"));
    assert!(prom.contains("chaldea_api_keys_configured 2"));
    assert!(prom.contains("chaldea_api_keys_active 2"));
    // Secrets and key names must never appear in self-metrics output.
    assert!(!prom.contains(&read_secret));
    assert!(!prom.contains("viewer"));
    assert!(!prom.contains("boss"));

    // 6. ?format=json and Accept: application/json return structured JSON.
    for (uri, accept) in [
        ("/api/self-metrics?format=json", None),
        ("/api/self-metrics", Some("application/json")),
    ] {
        let mut req = axum::http::Request::builder()
            .uri(uri)
            .header(header::AUTHORIZATION, format!("Bearer {read_secret}"));
        if let Some(a) = accept {
            req = req.header(header::ACCEPT, a);
        }
        let res = router
            .clone()
            .oneshot(req.body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let body: Value =
            serde_json::from_slice(&res.into_body().collect().await.unwrap().to_bytes()).unwrap();
        assert_eq!(body["http"]["auth_failures"]["unauthorized"], 1);
        assert_eq!(body["http"]["auth_failures"]["forbidden"], 1);
        assert_eq!(body["api_keys"]["configured"], 2);
        assert_eq!(body["api_keys"]["active"], 2);
    }

    // 7. Unsupported ?format= returns 400 Bad Request.
    let res = router
        .oneshot(
            axum::http::Request::builder()
                .uri("/api/self-metrics?format=xml")
                .header(header::AUTHORIZATION, format!("Bearer {read_secret}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::BAD_REQUEST);

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn cluster_prometheus_exporter_requires_read_auth_and_emits_valid_metrics() {
    let dir = std::env::temp_dir().join(format!("chaldea-cluster-prom-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();

    let mut keys = Keys::open(&dir).unwrap();
    let read_secret = keys
        .create_with_options("grafana", KeyScope::Read, None)
        .unwrap();
    let flare = Flare::cli(
        PathBuf::from(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fake-flare")),
        Some("sparks".into()),
        Vec::new(),
    );
    let store = Arc::new(crate::metrics::tests::recorded());
    let app = Arc::new(App::new(
        Config::default(),
        flare,
        store,
        keys,
        Some("0.22.0".into()),
        dir.clone(),
    ));
    let router = router(app);

    // Unauthenticated request is rejected with 401.
    let res = router
        .clone()
        .oneshot(
            axum::http::Request::builder()
                .uri("/api/metrics/prometheus")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::UNAUTHORIZED);

    // Read-scoped key receives Prometheus 0.0.4 cluster telemetry without leaking secrets.
    let res = router
        .oneshot(
            axum::http::Request::builder()
                .uri("/api/metrics/prometheus")
                .header(header::AUTHORIZATION, format!("Bearer {read_secret}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    assert_eq!(
        res.headers()
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok()),
        Some("text/plain; version=0.0.4; charset=utf-8")
    );
    let bytes = axum::body::to_bytes(res.into_body(), 2 * 1024 * 1024)
        .await
        .unwrap();
    let text = String::from_utf8(bytes.to_vec()).unwrap();
    assert!(text.contains("# TYPE chaldea_cluster_nodes_total gauge"));
    assert!(text.contains("chaldea_cluster_nodes_total "));
    assert!(text.contains("chaldea_cluster_group_running{"));
    assert!(!text.contains(&read_secret));
    assert!(!text.contains("grafana"));

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn quiet_hours_routes_enforce_scopes_persist_snooze_and_unload_running_group() {
    let dir = std::env::temp_dir().join(format!("chaldea-qh-api-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();

    let mut keys = Keys::open(&dir).unwrap();
    let read_secret = keys
        .create_with_options("viewer", KeyScope::Read, None)
        .unwrap();
    let ctrl_secret = keys
        .create_with_options("ops", KeyScope::Control, None)
        .unwrap();
    let admin_secret = keys
        .create_with_options("boss", KeyScope::Admin, None)
        .unwrap();

    let flare = Flare::cli(
        PathBuf::from(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fake-flare")),
        Some("sparks".into()),
        vec![
            (
                "FAKE_FLARE_STATE".to_owned(),
                dir.join("cluster").display().to_string(),
            ),
            ("FAKE_FLARE_PERIOD".to_owned(), "0.1".to_owned()),
            ("FAKE_FLARE_LOAD".to_owned(), "0.2".to_owned()),
        ],
    );
    let store = Arc::new(Store::new());
    let metrics_task = tokio::spawn(crate::metrics::supervise(flare.clone(), store.clone()));
    let state_dir = dir.join("state");
    let app = Arc::new(App::new(
        Config {
            start_timeout_seconds: 20,
            ..Config::default()
        },
        flare,
        store,
        keys,
        Some("0.22.0".into()),
        state_dir.clone(),
    ));
    let router = router(app.clone());

    // 1. GET /api/quiet-hours succeeds at read scope with default disabled config.
    let (status, body) = get_json(&router, "/api/quiet-hours", Some(&read_secret)).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["config"]["enabled"], false);
    assert_eq!(body["config"]["resume_mode"], "none");

    // 2. POST /api/quiet-hours requires admin scope; control key gets 403.
    let valid_payload = serde_json::json!({
        "enabled": true,
        "days": ["mon", "tue", "wed", "thu", "fri"],
        "start_time": "02:00",
        "end_time": "08:00",
        "stop_services": true,
        "purge_caches": false,
        "drain_timeout_seconds": 30,
        "force_after_drain": false,
        "resume_mode": "last_running",
        "resume_groups": [],
        "resume_services": false
    })
    .to_string();
    let (status, _) = post_json(&router, "/api/quiet-hours", &ctrl_secret, &valid_payload).await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    // 3. Invalid payloads (unknown field, empty saved_groups) return 400.
    let (status, _) = post_json(
        &router,
        "/api/quiet-hours",
        &admin_secret,
        r#"{"enabled":true,"days":["mon"],"start_time":"02:00","end_time":"08:00","bogus":1}"#,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let (status, _) = post_json(
        &router,
        "/api/quiet-hours",
        &admin_secret,
        r#"{"enabled":true,"days":["mon"],"start_time":"02:00","end_time":"08:00","resume_mode":"saved_groups","resume_groups":[]}"#,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    // 4. Admin updates and persists schedule.
    let (status, updated) =
        post_json(&router, "/api/quiet-hours", &admin_secret, &valid_payload).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(updated["config"]["enabled"], true);
    assert_eq!(updated["config"]["resume_mode"], "last_running");
    assert!(state_dir.join("quiet-hours.json").is_file());

    // 5. Snooze requires control scope (read -> 403, control -> 200) and toggles cleanly.
    let (status, _) = post_json(&router, "/api/quiet-hours/snooze", &read_secret, "{}").await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (status, snoozed) = post_json(&router, "/api/quiet-hours/snooze", &ctrl_secret, "{}").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(snoozed["snoozed"], true);
    let (status, cleared) = post_json(
        &router,
        "/api/quiet-hours/snooze",
        &ctrl_secret,
        r#"{"action":"clear"}"#,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(cleared["snoozed"], false);

    // 6. Start a saved group (`glm53f`), then run Quiet Hours unload on demand (`run-now`).
    let (status, _) = post_json(&router, "/api/groups/glm53f/start", &ctrl_secret, "").await;
    assert_eq!(status, StatusCode::ACCEPTED);
    let started_op = finished(&router, &ctrl_secret).await;
    assert_eq!(started_op["state"], "succeeded");

    let (status, _) = post_json(&router, "/api/quiet-hours/run-now", &ctrl_secret, "").await;
    assert_eq!(status, StatusCode::ACCEPTED);

    // Wait for quiet-hours unload to finish stopping `glm53f` and record `last_unloaded_groups`.
    let mut final_qh = Value::Null;
    for _ in 0..100 {
        let (_, snap) = get_json(&router, "/api/quiet-hours", Some(&read_secret)).await;
        if snap["running"] == false && snap["last_unloaded_at"].is_u64() {
            final_qh = snap;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(
        final_qh["last_unloaded_groups"],
        serde_json::json!(["glm53f"]),
        "quiet hours should record stopped saved group: {final_qh}"
    );
    assert!(final_qh["last_error"].is_null(), "{final_qh}");

    // Verify `glm53f` is stopped (unloaded) AND still present in saved groups (never deleted!).
    let (_, groups_body) = get_json(&router, "/api/groups", Some(&read_secret)).await;
    let glm = groups_body["groups"]
        .as_array()
        .unwrap()
        .iter()
        .find(|g| g["name"] == "glm53f")
        .expect("saved group must NEVER be deleted by Quiet Hours");
    assert_eq!(glm["state"], "stopped");

    // 7. Auto-resume in `last_running` mode brings `glm53f` back up cleanly.
    crate::quiet_hours::execute_resume(app.clone(), "2026-12-09@02:00-08:00".to_owned()).await;
    let (_, after_resume) = get_json(&router, "/api/quiet-hours", Some(&read_secret)).await;
    assert_eq!(
        after_resume["last_resumed_window_id"],
        "2026-12-09@02:00-08:00"
    );
    assert!(after_resume["last_error"].is_null(), "{after_resume}");

    let (_, groups_after) = get_json(&router, "/api/groups", Some(&read_secret)).await;
    let glm_after = groups_after["groups"]
        .as_array()
        .unwrap()
        .iter()
        .find(|g| g["name"] == "glm53f")
        .unwrap();
    assert_eq!(glm_after["state"], "running", "{groups_after}");

    // 8. Auto-resume in `saved_groups` mode skips occupied nodes without clobbering `glm53f`.
    let saved_payload = serde_json::json!({
        "enabled": true,
        "days": ["mon", "tue", "wed", "thu", "fri"],
        "start_time": "02:00",
        "end_time": "08:00",
        "stop_services": true,
        "purge_caches": false,
        "drain_timeout_seconds": 30,
        "force_after_drain": false,
        "resume_mode": "saved_groups",
        "resume_groups": ["glm53f"],
        "resume_services": false
    })
    .to_string();
    let (status, _) = post_json(&router, "/api/quiet-hours", &admin_secret, &saved_payload).await;
    assert_eq!(status, StatusCode::OK);
    crate::quiet_hours::execute_resume(app.clone(), "2026-12-10@02:00-08:00".to_owned()).await;
    let (_, after_skip) = get_json(&router, "/api/quiet-hours", Some(&read_secret)).await;
    assert_eq!(
        after_skip["last_resumed_window_id"],
        "2026-12-10@02:00-08:00"
    );
    assert!(
        after_skip["last_event"]
            .as_str()
            .unwrap_or_default()
            .contains("skipped occupied: glm53f"),
        "expected occupied skip summary: {after_skip}"
    );
    assert!(after_skip["last_error"].is_null(), "{after_skip}");

    // 9. Partial deferral that outlasts the window is promoted by `supervise_tick` once `!in_window`
    //    and immediately auto-resumes the partially unloaded group (`glm53f`).
    let (status, _) = post_json(&router, "/api/groups/glm53f/stop", &ctrl_secret, "").await;
    assert_eq!(status, StatusCode::ACCEPTED);
    assert_eq!(finished(&router, &ctrl_secret).await["state"], "succeeded");

    let (status, _) = post_json(&router, "/api/quiet-hours", &admin_secret, &valid_payload).await;
    assert_eq!(status, StatusCode::OK);
    // Simulate pass 1 stopping `glm53f` then deferring on another busy workload until window end.
    let end_ts = 1_800_000_000i64;
    app.quiet_hours.record_pending_deferral(
        "2026-12-11@02:00-08:00".to_owned(),
        Some(end_ts),
        &["glm53f".to_owned()],
        &[],
    );
    app.quiet_hours
        .mark_deferred("active inference in progress");

    let after_end = crate::quiet_hours::LocalClock {
        year: 2026,
        month: 12,
        day: 11,
        weekday: crate::quiet_hours::Weekday::Fri,
        hour: 8,
        minute: 1,
        unix_secs: end_ts + 60,
        utc_offset_secs: -5 * 3600,
        tz_name: "EST".to_owned(),
    };
    crate::quiet_hours::supervise_tick(&app, &after_end).await;

    let (_, promoted_snap) = get_json(&router, "/api/quiet-hours", Some(&read_secret)).await;
    assert_eq!(
        promoted_snap["last_unloaded_window_id"], "2026-12-11@02:00-08:00",
        "{promoted_snap}"
    );
    assert_eq!(
        promoted_snap["last_resumed_window_id"], "2026-12-11@02:00-08:00",
        "{promoted_snap}"
    );
    assert!(promoted_snap["last_error"].is_null(), "{promoted_snap}");

    let (_, groups_resumed) = get_json(&router, "/api/groups", Some(&read_secret)).await;
    let glm_resumed = groups_resumed["groups"]
        .as_array()
        .unwrap()
        .iter()
        .find(|g| g["name"] == "glm53f")
        .unwrap();
    assert_eq!(glm_resumed["state"], "running", "{groups_resumed}");

    metrics_task.abort();
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn ups_route_and_outage_actions_unload_resume_and_shutdown_cleanly() {
    use std::os::unix::fs::PermissionsExt;

    let dir = std::env::temp_dir().join(format!("chaldea-ups-api-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();

    let shutdown_flag = dir.join("ups-shutdown");
    let fake_helper = dir.join("fake-spark-update");
    std::fs::write(
        &fake_helper,
        format!(
            "#!/bin/sh\nif [ \"$1\" = \"shutdown\" ]; then touch \"{}\"; echo \"shutdown scheduled\"; fi\n",
            shutdown_flag.display()
        ),
    )
    .unwrap();
    std::fs::set_permissions(&fake_helper, std::fs::Permissions::from_mode(0o755)).unwrap();

    let mut keys = Keys::open(&dir).unwrap();
    let read_secret = keys
        .create_with_options("viewer", KeyScope::Read, None)
        .unwrap();
    let ctrl_secret = keys
        .create_with_options("ops", KeyScope::Control, None)
        .unwrap();

    let flare = Flare::cli(
        PathBuf::from(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fake-flare")),
        Some("sparks".into()),
        vec![
            (
                "FAKE_FLARE_STATE".to_owned(),
                dir.join("cluster").display().to_string(),
            ),
            ("FAKE_FLARE_PERIOD".to_owned(), "0.1".to_owned()),
            ("FAKE_FLARE_LOAD".to_owned(), "0.2".to_owned()),
        ],
    );
    let store = Arc::new(Store::new());
    let metrics_task = tokio::spawn(crate::metrics::supervise(flare.clone(), store.clone()));
    let local_node = crate::sys::hostname_short();
    let mut cfg = Config {
        start_timeout_seconds: 20,
        ..Config::default()
    };
    cfg.ups.enabled = true;
    cfg.ups.ups_name = "cyberpower".into();
    cfg.maintenance.shutdown_cmd = vec![fake_helper.display().to_string(), "shutdown".into()];
    cfg.maintenance.nodes = vec![local_node.clone()];

    let app = Arc::new(App::new(
        cfg,
        flare,
        store,
        keys,
        Some("0.22.0".into()),
        dir.join("state"),
    ));
    let router = router(app.clone());

    // 1. GET /api/ups succeeds at read scope and reports policy.
    let (status, ups_snap) = get_json(&router, "/api/ups", Some(&read_secret)).await;
    assert_eq!(status, StatusCode::OK, "{ups_snap}");
    assert_eq!(ups_snap["enabled"], true);
    assert_eq!(ups_snap["ups_name"], "cyberpower");
    assert_eq!(ups_snap["policy"]["on_restore"], "stay_idle");

    // 2. Start `glm53f`, then simulate UPS UnloadAndNotify -> stops `glm53f` (disk untouched!).
    let (status, _) = post_json(&router, "/api/groups/glm53f/start", &ctrl_secret, "").await;
    assert_eq!(status, StatusCode::ACCEPTED);
    assert_eq!(finished(&router, &ctrl_secret).await["state"], "succeeded");

    crate::ups::dispatch_and_wait(
        &app,
        crate::ups::UpsAction::UnloadAndNotify {
            announce: true,
            battery_charge: Some(90),
            runtime_secs: Some(900),
            load_pct: Some(45),
        },
    )
    .await;
    let (_, after_unload) = get_json(&router, "/api/ups", Some(&read_secret)).await;
    assert_eq!(
        after_unload["unloaded_groups"],
        serde_json::json!(["glm53f"]),
        "{after_unload}"
    );
    let (_, groups_stopped) = get_json(&router, "/api/groups", Some(&read_secret)).await;
    let glm = groups_stopped["groups"]
        .as_array()
        .unwrap()
        .iter()
        .find(|g| g["name"] == "glm53f")
        .unwrap();
    assert_eq!(glm["state"], "stopped");

    // 3. Simulate UPS ResumeUnloaded -> restarts `glm53f` cleanly.
    crate::ups::dispatch_and_wait(
        &app,
        crate::ups::UpsAction::ResumeUnloaded {
            groups: vec!["glm53f".to_owned()],
            services: vec![],
        },
    )
    .await;
    let (_, groups_resumed) = get_json(&router, "/api/groups", Some(&read_secret)).await;
    let glm_resumed = groups_resumed["groups"]
        .as_array()
        .unwrap()
        .iter()
        .find(|g| g["name"] == "glm53f")
        .unwrap();
    assert_eq!(glm_resumed["state"], "running");

    // 4. Simulate UPS ShutdownAndNotify -> dispatches fleet shutdown helper.
    crate::ups::dispatch_and_wait(
        &app,
        crate::ups::UpsAction::ShutdownAndNotify {
            announce: true,
            reason: "on battery for 300s".to_owned(),
            battery_charge: Some(40),
            runtime_secs: Some(300),
        },
    )
    .await;
    for _ in 0..80 {
        if shutdown_flag.exists() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(
        shutdown_flag.exists(),
        "UPS ShutdownAndNotify must invoke shutdown_cmd"
    );

    metrics_task.abort();
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn fleet_flare_update_routes_enforce_scopes_atomic_rollback_and_parity() {
    use std::os::unix::fs::PermissionsExt;

    let dir = std::env::temp_dir().join(format!("chaldea-flare-update-api-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let state_dir = dir.join("state");
    std::fs::create_dir_all(&state_dir).unwrap();
    let installed_flag = dir.join("installed.flag");
    let fail_build_flag = dir.join("fail-build.flag");

    let helper_script = dir.join("fake-flare-update.sh");
    std::fs::write(
        &helper_script,
        format!(
            "#!/usr/bin/env bash\n\
             set -euo pipefail\n\
             phase=\"${{1:-}}\"\n\
             case \"$phase\" in\n\
               build)\n\
                 echo \"[fake] building $*\"\n\
                 if [ -f \"{}\" ]; then\n\
                   echo \"[fake] simulated compile error\" >&2\n\
                   exit 1\n\
                 fi\n\
                 echo \"CHALDEA_FLARE_BUILD_CORE_SHA=abc1234\"\n\
                 echo \"CHALDEA_FLARE_BUILD_RECIPES_SHA=def5678\"\n\
                 ;;\n\
               install)\n\
                 echo \"[fake] installing $*\"\n\
                 touch \"{}\"\n\
                 ;;\n\
               verify)\n\
                 echo \"CHALDEA_VERIFY_CORE_SHA=abc1234\"\n\
                 echo \"CHALDEA_VERIFY_CORE_BRANCH=develop\"\n\
                 echo \"CHALDEA_VERIFY_RECIPES_SHA=def5678\"\n\
                 echo \"CHALDEA_VERIFY_FLARE_VERSION=flare 0.4.0 (abc1234)\"\n\
                 echo \"CHALDEA_VERIFY_SELENE=installed\"\n\
                 echo \"CHALDEA_VERIFY_AGENT_STATE=active\"\n\
                 ;;\n\
               *) exit 2 ;;\n\
             esac\n",
            fail_build_flag.display(),
            installed_flag.display(),
        ),
    )
    .unwrap();
    std::fs::set_permissions(&helper_script, std::fs::Permissions::from_mode(0o755)).unwrap();

    let mut keys = Keys::open(&dir).unwrap();
    let read_secret = keys
        .create_with_options("ro", KeyScope::Read, None)
        .unwrap();
    let ctrl_secret = keys
        .create_with_options("ctl", KeyScope::Control, None)
        .unwrap();
    let admin_secret = keys
        .create_with_options("adm", KeyScope::Admin, None)
        .unwrap();

    let local = crate::sys::hostname_short();
    let mut config = Config::default();
    config.maintenance.nodes = vec![local.clone()];
    config.flare_update = crate::flare_update::FlareUpdateConfig {
        enabled: true,
        helper_cmd: vec![helper_script.to_string_lossy().into_owned()],
        core_repo_url: "https://github.com/kyonjova/flare-local-inference.git".into(),
        core_branch: "develop".into(),
        skip_ls_remote: true,
        ..crate::flare_update::FlareUpdateConfig::default()
    };

    let flare = Flare {
        program: PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fake-flare"),
        cluster: None,
        environment: vec![("FAKE_FLARE_STATE".into(), state_dir.display().to_string())],
        backend: crate::config::OrbitBackend::Cli,
        wire: None,
    };
    let app = Arc::new(App::new(
        config,
        flare,
        Arc::new(Store::new()),
        keys,
        Some("flare 0.4.0".into()),
        state_dir.clone(),
    ));
    let router = router(app.clone());

    // 1. Scope checks: GET allowed at read; config/start require admin; verify requires control.
    let (st, snap) = get_json(&router, "/api/flare-update", Some(&read_secret)).await;
    assert_eq!(st, StatusCode::OK, "{snap}");
    assert_eq!(snap["config"]["core_branch"], "develop");
    assert_eq!(snap["helper_installed"], true);

    let (st, _) = post_json(&router, "/api/flare-update/start", &ctrl_secret, "{}").await;
    assert_eq!(st, StatusCode::FORBIDDEN);
    let (st, _) = post_json(&router, "/api/flare-update/verify", &read_secret, "{}").await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    // 2. Config validation rejects helper_cmd injection (strict unknown-field rejection) and file:// URLs.
    let (st, _) = post_json(
        &router,
        "/api/flare-update/config",
        &admin_secret,
        r#"{"enabled":true,"helper_cmd":["/bin/sh"],"core_dir":"~/data/projects/hyperflare-inference","core_repo_url":"https://github.com/NVIDIA/hyperflare-inference.git","core_branch":"main","build_selene":true,"install_agent":true,"update_recipes":true,"recipes_nodes":"all","recipes_dir":"~/data/projects/hyperflare-recipes","recipes_repo_url":"https://github.com/local-inference-lab/hyperflare-recipes.git","recipes_branch":"main","build_timeout_seconds":1800}"#,
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST);

    let (st, _) = post_json(
        &router,
        "/api/flare-update/config",
        &admin_secret,
        r#"{"enabled":true,"core_dir":"~/data/projects/hyperflare-inference","core_repo_url":"file:///etc/passwd","core_branch":"main","build_selene":true,"install_agent":true,"update_recipes":true,"recipes_nodes":"all","recipes_dir":"~/data/projects/hyperflare-recipes","recipes_repo_url":"https://github.com/local-inference-lab/hyperflare-recipes.git","recipes_branch":"main","build_timeout_seconds":1800}"#,
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST);

    // Disabling via config enforces enabled=false gate (409 on start).
    let (st, disabled_cfg) = post_json(
        &router,
        "/api/flare-update/config",
        &admin_secret,
        r#"{"enabled":false,"core_dir":"~/data/projects/hyperflare-inference","core_repo_url":"https://github.com/kyonjova/flare-local-inference.git","core_branch":"develop","build_selene":true,"install_agent":true,"update_recipes":true,"recipes_nodes":"all","recipes_dir":"~/data/projects/hyperflare-recipes","recipes_repo_url":"https://github.com/local-inference-lab/hyperflare-recipes.git","recipes_branch":"main","build_timeout_seconds":900}"#,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{disabled_cfg}");
    assert_eq!(disabled_cfg["config"]["enabled"], false);
    let (st, refused) = post_json(&router, "/api/flare-update/start", &admin_secret, "{}").await;
    assert_eq!(st, StatusCode::CONFLICT, "{refused}");

    // Valid enabled config update persists cleanly and unlocks start.
    let (st, saved) = post_json(
        &router,
        "/api/flare-update/config",
        &admin_secret,
        r#"{"enabled":true,"core_dir":"~/data/projects/hyperflare-inference","core_repo_url":"https://github.com/kyonjova/flare-local-inference.git","core_branch":"develop","build_selene":true,"install_agent":true,"update_recipes":true,"recipes_nodes":"all","recipes_dir":"~/data/projects/hyperflare-recipes","recipes_repo_url":"https://github.com/local-inference-lab/hyperflare-recipes.git","recipes_branch":"main","build_timeout_seconds":900}"#,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{saved}");
    assert_eq!(saved["config"]["build_timeout_seconds"], 900);
    assert!(state_dir.join("flare-update.json").is_file());

    // 3. Atomic Stage-1 failure: when build fails, install NEVER runs and agents_untouched stays true.
    std::fs::write(&fail_build_flag, "1").unwrap();
    let (st, started) = post_json(&router, "/api/flare-update/start", &admin_secret, "{}").await;
    assert_eq!(st, StatusCode::ACCEPTED, "{started}");

    let mut final_fail = serde_json::Value::Null;
    for _ in 0..80 {
        let (_, cur) = get_json(&router, "/api/flare-update", Some(&read_secret)).await;
        if cur["job"]["state"] == "failed" {
            final_fail = cur["job"].clone();
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(final_fail["state"], "failed", "{final_fail}");
    assert_eq!(final_fail["agents_untouched"], true);
    assert!(
        !installed_flag.exists(),
        "install stage must NOT run when build stage fails"
    );

    // 4. Happy path: build -> install -> verify succeeds with parity_ok = true.
    std::fs::remove_file(&fail_build_flag).unwrap();
    let (st, started2) = post_json(&router, "/api/flare-update/start", &admin_secret, "{}").await;
    assert_eq!(st, StatusCode::ACCEPTED, "{started2}");

    let mut final_ok = serde_json::Value::Null;
    for _ in 0..80 {
        let (_, cur) = get_json(&router, "/api/flare-update", Some(&read_secret)).await;
        if cur["job"]["state"] == "succeeded" || cur["job"]["state"] == "failed" {
            final_ok = cur["job"].clone();
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(final_ok["state"], "succeeded", "{final_ok}");
    assert_eq!(final_ok["agents_untouched"], false);
    assert_eq!(final_ok["parity_ok"], true);
    assert!(
        installed_flag.exists(),
        "install stage must run after build succeeds"
    );
    assert_eq!(final_ok["nodes"][&local]["parity"]["core_sha"], "abc1234");
    assert_eq!(
        final_ok["nodes"][&local]["parity"]["recipes_sha"],
        "def5678"
    );
    assert_eq!(final_ok["nodes"][&local]["parity"]["agent_state"], "active");

    // 5. Standalone parity verify succeeds at control scope (settings-only), rejects remote
    //    overrides at control scope (403 Forbidden), and validates overrides at admin scope.
    let (st, ver) = post_json(&router, "/api/flare-update/verify", &ctrl_secret, "{}").await;
    assert_eq!(st, StatusCode::OK, "{ver}");
    assert_eq!(ver["parity"]["parity_ok"], true);
    assert_eq!(ver["parity"]["nodes"][&local]["core_sha"], "abc1234");
    for override_body in [
        r#"{"core_repo_url":"https://github.com/NVIDIA/hyperflare-inference.git"}"#,
        r#"{"core_branch":"main"}"#,
        r#"{"recipes_repo_url":"https://github.com/local-inference-lab/hyperflare-recipes.git"}"#,
        r#"{"recipes_branch":"main"}"#,
    ] {
        let (st, denied) = post_json(
            &router,
            "/api/flare-update/verify",
            &ctrl_secret,
            override_body,
        )
        .await;
        assert_eq!(
            st,
            StatusCode::FORBIDDEN,
            "control key must not override verify target ({override_body}): {denied}"
        );
    }
    let (st, admin_ok) = post_json(
        &router,
        "/api/flare-update/verify",
        &admin_secret,
        r#"{"core_repo_url":"https://github.com/NVIDIA/hyperflare-inference.git","core_branch":"main","recipes_branch":"main"}"#,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{admin_ok}");
    let (st, bad_ver) = post_json(
        &router,
        "/api/flare-update/verify",
        &admin_secret,
        r#"{"core_repo_url":"file:///etc/passwd"}"#,
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "{bad_ver}");
    let (st, bad_br) = post_json(
        &router,
        "/api/flare-update/verify",
        &admin_secret,
        r#"{"core_branch":"main;rm -rf /"}"#,
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "{bad_br}");
    let (st, bad_rec) = post_json(
        &router,
        "/api/flare-update/verify",
        &admin_secret,
        r#"{"recipes_repo_url":"file:///etc/passwd"}"#,
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "{bad_rec}");

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn audit_hardening_fleet_lease_blocks_cross_subsystem_races() {
    let dir = std::env::temp_dir().join(format!("chaldea-api-lease-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let cores_dir = dir.join("cores");
    let models_dir = dir.join("models");
    std::fs::create_dir_all(cores_dir.join("alpha-core")).unwrap();
    std::fs::create_dir_all(&models_dir).unwrap();
    std::fs::write(cores_dir.join("alpha-core/model.safetensors"), "ok").unwrap();

    let mut keys = Keys::open(&dir).unwrap();
    let secret = keys.create("admin").unwrap();
    let flare = Flare::cli(
        PathBuf::from(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fake-flare")),
        Some("sparks".into()),
        vec![(
            "FAKE_FLARE_STATE".to_owned(),
            dir.join("cluster").display().to_string(),
        )],
    );
    let mut config = Config {
        pre_start: vec!["/bin/true".into()],
        ..Config::default()
    };
    config.catalog.cores_dir = Some(cores_dir.clone());
    config.catalog.models_dir = models_dir.clone();
    config.flare_update.enabled = true;

    let app_arc = Arc::new(App::new(
        config,
        flare,
        Arc::new(Store::new()),
        keys,
        None,
        dir.join("state"),
    ));
    let r = router(app_arc.clone());

    // Hold the FleetLease from a simulated maintenance job: all competing mutators MUST return 409.
    let lease = app_arc
        .fleet_lease
        .try_acquire("maintenance", "test upgrade")
        .unwrap();

    let (st, body) = post_json(&r, "/api/cluster/purge", &secret, "{}").await;
    assert_eq!(
        st,
        StatusCode::CONFLICT,
        "control purge while lease held: {body}"
    );

    let (st, body) = post_json(&r, "/api/maintenance/update", &secret, "{}").await;
    assert_eq!(st, StatusCode::CONFLICT, "maint while lease held: {body}");

    let (st, body) = post_json(&r, "/api/flare-update/start", &secret, "{}").await;
    assert_eq!(
        st,
        StatusCode::CONFLICT,
        "flare_update while lease held: {body}"
    );

    let (st, body) = post_json(
        &r,
        "/api/models/delete",
        &secret,
        r#"{"dir_name":"alpha-core","target":"cores","confirm":true}"#,
    )
    .await;
    assert_eq!(st, StatusCode::CONFLICT, "delete while lease held: {body}");

    let (st, body) = post_json(
        &r,
        "/api/cores/relocate",
        &secret,
        r#"{"dir_name":"alpha-core","destination":"cold_storage","delete_source":false}"#,
    )
    .await;
    assert_eq!(
        st,
        StatusCode::CONFLICT,
        "relocate while lease held: {body}"
    );

    // Dropping the lease immediately unblocks control operations.
    drop(lease);
    let (st, body) = post_json(&r, "/api/cluster/purge", &secret, "{}").await;
    assert_eq!(
        st,
        StatusCode::ACCEPTED,
        "control purge after lease drop: {body}"
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn audit_hardening_run_logged_does_not_wedge_on_detached_stdout_descendant() {
    use std::os::unix::fs::PermissionsExt;

    let dir = std::env::temp_dir().join(format!("chaldea-api-h3-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();

    // Script prints a line, spawns a detached background child that keeps stdout/stderr open for 20s,
    // and exits 0 immediately. Without bounded reader drain (H3), Control would wedge for 20s!
    let script = dir.join("spawn-holder.sh");
    std::fs::write(
        &script,
        "#!/bin/sh\necho parent-starting\n(sleep 20) &\necho parent-done\nexit 0\n",
    )
    .unwrap();
    let mut perms = std::fs::metadata(&script).unwrap().permissions();
    perms.set_mode(0o755);
    std::fs::set_permissions(&script, perms).unwrap();

    let (r, secret) = cluster_app("h3-detached", &[], &[script.to_str().unwrap()]);
    let started = std::time::Instant::now();
    let (st, body) = post_json(&r, "/api/cluster/purge", &secret, "{}").await;
    assert_eq!(st, StatusCode::ACCEPTED, "{body}");

    let mut final_state = String::new();
    for _ in 0..120 {
        let (_, op) = get_json(&r, "/api/operation", Some(&secret)).await;
        let state = op["operation"]["state"].as_str().unwrap_or("").to_owned();
        if state != "running" {
            final_state = state;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let elapsed = started.elapsed();
    assert_eq!(final_state, "succeeded");
    assert!(
        elapsed < Duration::from_secs(6),
        "run_logged wedged waiting on detached descendant stdout ({elapsed:?})"
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn audit_hardening_ephemeral_running_group_blocks_delete_and_relocate() {
    use std::os::unix::fs::PermissionsExt;

    let dir = std::env::temp_dir().join(format!("chaldea-api-h4-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let cores_dir = dir.join("cores");
    let models_dir = dir.join("models");
    let core_path = cores_dir.join("ephemeral-model");
    std::fs::create_dir_all(&core_path).unwrap();
    std::fs::create_dir_all(&models_dir).unwrap();
    std::fs::write(core_path.join("model.safetensors"), "weights").unwrap();

    // Fake flare reporting an UNSAVED (ephemeral) running group `adhoc-run` on spark-0.
    let fake_flare = dir.join("fake-flare");
    let ls_json = json!({
        "cluster": "sparks",
        "saved": [],
        "nodes": [
            {
                "name": "spark-0",
                "reachable": true,
                "groups": [{"id": "g-eph", "name": "adhoc-run", "running": true, "rank": 0}]
            }
        ]
    });
    std::fs::write(
        &fake_flare,
        format!("#!/bin/sh\nif [ \"$2\" = \"ls\" ]; then\n  cat <<'EOF'\n{ls_json}\nEOF\n  exit 0\nfi\nexit 0\n"),
    )
    .unwrap();
    let mut perms = std::fs::metadata(&fake_flare).unwrap().permissions();
    perms.set_mode(0o755);
    std::fs::set_permissions(&fake_flare, perms).unwrap();

    let mut keys = Keys::open(&dir).unwrap();
    let secret = keys.create("admin").unwrap();
    let mut config = Config::default();
    config.catalog.cores_dir = Some(cores_dir.clone());
    config.catalog.models_dir = models_dir.clone();
    let app_arc = Arc::new(App::new(
        config,
        Flare::cli(fake_flare, Some("sparks".into()), Vec::new()),
        Arc::new(Store::new()),
        keys,
        None,
        dir.join("state"),
    ));
    let r = router(app_arc.clone());

    // Case 1: externally launched unsaved group (unknown core path) -> fails closed with 409!
    let (st, body) = post_json(
        &r,
        "/api/models/delete",
        &secret,
        r#"{"dir_name":"ephemeral-model","target":"cores","confirm":true}"#,
    )
    .await;
    assert_eq!(
        st,
        StatusCode::CONFLICT,
        "external unsaved group must fail closed: {body}"
    );
    assert!(core_path.exists());

    // Case 2: tracked ephemeral launch pointing at this exact core -> also blocked with 409.
    app_arc.record_ephemeral_core(
        "adhoc-run",
        &core_path.join("model.safetensors").display().to_string(),
    );
    let (st, body) = post_json(
        &r,
        "/api/cores/relocate",
        &secret,
        r#"{"dir_name":"ephemeral-model","destination":"cold_storage","delete_source":true}"#,
    )
    .await;
    assert_eq!(
        st,
        StatusCode::CONFLICT,
        "tracked ephemeral core must block relocate: {body}"
    );
    assert!(core_path.exists());

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn audit_hardening_inspect_trust_containment_and_relocate_existing_dest_guard() {
    let dir = std::env::temp_dir().join(format!("chaldea-api-m1m2-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let cores_dir = dir.join("cores");
    let models_dir = dir.join("models");
    let outside_dir = dir.join("outside");
    let src_core = cores_dir.join("qwen-core");
    let existing_dest = models_dir.join("qwen-core");
    std::fs::create_dir_all(&src_core).unwrap();
    std::fs::create_dir_all(&existing_dest).unwrap();
    std::fs::create_dir_all(&outside_dir).unwrap();
    std::fs::write(src_core.join("model.safetensors"), "hot-copy").unwrap();
    std::fs::write(
        src_core.join("publisher.json"),
        r#"{"publisher":"lab","signature_status":"verified"}"#,
    )
    .unwrap();
    std::fs::write(src_core.join("publisher.keys.json"), r#"{"keys":[]}"#).unwrap();
    std::fs::write(existing_dest.join("marker.txt"), "pre-existing-cold-copy").unwrap();
    std::fs::write(outside_dir.join("secret.txt"), "top-secret").unwrap();

    let mut keys = Keys::open(&dir).unwrap();
    let secret = keys.create("admin").unwrap();
    let flare = Flare::cli(
        PathBuf::from(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fake-flare")),
        Some("sparks".into()),
        vec![(
            "FAKE_FLARE_STATE".to_owned(),
            dir.join("cluster").display().to_string(),
        )],
    );
    let mut config = Config::default();
    config.catalog.cores_dir = Some(cores_dir.clone());
    config.catalog.models_dir = models_dir.clone();
    let app_arc = Arc::new(App::new(
        config,
        flare,
        Arc::new(Store::new()),
        keys,
        None,
        dir.join("state"),
    ));
    let r = router(app_arc);

    // M1: paths outside configured storage roots (and `..` traversal) are rejected with 400.
    let outside_q = format!(
        "/api/cores/inspect-trust?core={}",
        outside_dir.join("secret.txt").display()
    );
    let (st, body) = get_json(&r, &outside_q, Some(&secret)).await;
    assert_eq!(
        st,
        StatusCode::BAD_REQUEST,
        "outside path must be rejected: {body}"
    );

    let (st, body) = get_json(
        &r,
        "/api/cores/inspect-trust?core=/etc/passwd",
        Some(&secret),
    )
    .await;
    assert_eq!(
        st,
        StatusCode::BAD_REQUEST,
        "/etc/passwd must be rejected: {body}"
    );

    let trav_q = format!(
        "/api/cores/inspect-trust?core={}/../outside/secret.txt",
        cores_dir.display()
    );
    let (st, body) = get_json(&r, &trav_q, Some(&secret)).await;
    assert_eq!(
        st,
        StatusCode::BAD_REQUEST,
        "traversal must be rejected: {body}"
    );

    // M1: legitimate in-root core succeeds and exposes its publisher_keys_path for CommandBuilderModal.
    let valid_q = format!(
        "/api/cores/inspect-trust?core={}",
        src_core.join("model.safetensors").display()
    );
    let (st, body) = get_json(&r, &valid_q, Some(&secret)).await;
    assert_eq!(st, StatusCode::OK, "in-root core should succeed: {body}");
    assert!(
        body["publisher_keys_path"]
            .as_str()
            .unwrap_or("")
            .ends_with("publisher.json"),
        "expected publisher.json path: {body}"
    );

    // M2: relocate to an already-existing cold-storage destination refuses with 409 and deletes nothing.
    let (st, body) = post_json(
        &r,
        "/api/cores/relocate",
        &secret,
        r#"{"dir_name":"qwen-core","destination":"cold_storage","delete_source":true}"#,
    )
    .await;
    assert_eq!(
        st,
        StatusCode::CONFLICT,
        "existing dest must refuse with 409: {body}"
    );
    assert!(
        src_core.join("model.safetensors").exists(),
        "source must remain untouched"
    );
    assert!(
        !existing_dest.join("qwen-core").exists(),
        "must not nest qwen-core inside existing dest"
    );
    assert_eq!(
        std::fs::read_to_string(existing_dest.join("marker.txt")).unwrap(),
        "pre-existing-cold-copy"
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn audit_hardening_health_redaction_401_audit_and_stream_caps() {
    let dir = std::env::temp_dir().join(format!("chaldea-api-m3m4m5-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let mut keys = Keys::open(&dir).unwrap();
    let secret = keys.create("admin").unwrap();
    let flare = Flare::cli(
        PathBuf::from(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fake-flare")),
        Some("sparks".into()),
        Vec::new(),
    );
    let store = Arc::new(crate::metrics::tests::recorded());
    store.set_stream_error_for_test("sensitive-internal-stderr-path".into());
    let app_arc = Arc::new(App::new(
        Config::default(),
        flare,
        store,
        keys,
        Some("flare fake".into()),
        dir.join("state"),
    ));
    let r = router(app_arc.clone());

    // M3: unauthenticated /api/health & /api/ready redact flare.program and metrics_stream.last_error.
    let (st, health) = get_json(&r, "/api/health", None).await;
    assert_eq!(st, StatusCode::OK, "{health}");
    assert!(
        health["flare"].get("program").is_none(),
        "program leaked: {health}"
    );
    assert!(
        health["metrics_stream"].get("last_error").is_none(),
        "last_error leaked: {health}"
    );

    // M4: 401 unauthorized request records a hashed auth audit entry (never raw secret) and deduplicates bursts.
    let wrong_secret = "super-secret-wrong-bearer-token-99999";
    let (st, _) = get_json(&r, "/api/cluster", Some(wrong_secret)).await;
    assert_eq!(st, StatusCode::UNAUTHORIZED);
    let (st, _) = get_json(&r, "/api/cluster", Some(wrong_secret)).await;
    assert_eq!(st, StatusCode::UNAUTHORIZED);

    let (st, audit) = get_json(&r, "/api/audit?category=auth&limit=20", Some(&secret)).await;
    assert_eq!(st, StatusCode::OK, "{audit}");
    let entries = audit["entries"].as_array().unwrap();
    let unauth: Vec<&Value> = entries
        .iter()
        .filter(|e| e["event"] == "auth_unauthorized")
        .collect();
    assert_eq!(
        unauth.len(),
        1,
        "burst should dedupe to 1 audit entry: {entries:?}"
    );
    let serialized = serde_json::to_string(&unauth[0]).unwrap();
    assert!(
        !serialized.contains(wrong_secret),
        "raw invalid secret must NEVER appear in audit log"
    );
    let fp = unauth[0]["key_fingerprint"].as_str().unwrap();
    assert!(
        fp.starts_with("sha256:") && fp.len() == "sha256:".len() + 12,
        "{fp}"
    );

    // M5 + M-3: non-admin keys hit per-key cap AND cannot exhaust the admin SSE reserve!
    let mut non_admin_guards = Vec::new();
    for _ in 0..MAX_SSE_STREAMS_PER_KEY {
        non_admin_guards.push(app_arc.acquire_sse_slot("viewer-a", false).unwrap());
    }
    // viewer-a is now capped at MAX_SSE_STREAMS_PER_KEY (12).
    assert!(app_arc.acquire_sse_slot("viewer-a", false).is_err());
    // Fill remaining non-admin pool (24 total) using a second viewer key.
    for _ in 0..(MAX_SSE_STREAMS - ADMIN_SSE_RESERVE - MAX_SSE_STREAMS_PER_KEY) {
        non_admin_guards.push(app_arc.acquire_sse_slot("viewer-b", false).unwrap());
    }
    // Non-admin pool is full, so viewer-c is rejected...
    assert!(app_arc.acquire_sse_slot("viewer-c", false).is_err());
    // ...while an admin key STILL opens /api/metrics/stream cleanly via ADMIN_SSE_RESERVE!
    let req_admin_ok = axum::http::Request::builder()
        .uri("/api/metrics/stream")
        .header("authorization", format!("Bearer {secret}"))
        .body(Body::empty())
        .unwrap();
    let resp_admin_ok = r.clone().oneshot(req_admin_ok).await.unwrap();
    assert_eq!(resp_admin_ok.status(), StatusCode::OK);
    drop(resp_admin_ok);
    drop(non_admin_guards);

    // Holding all MAX_SSE_STREAMS slots forces 429 Too Many Requests + Retry-After on SSE endpoints.
    let mut sse_guards = Vec::new();
    for _ in 0..MAX_SSE_STREAMS {
        sse_guards.push(app_arc.acquire_sse_slot("admin", true).unwrap());
    }
    let req = axum::http::Request::builder()
        .uri("/api/metrics/stream")
        .header("authorization", format!("Bearer {secret}"))
        .body(Body::empty())
        .unwrap();
    let resp = r.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::TOO_MANY_REQUESTS);
    assert!(resp.headers().contains_key(header::RETRY_AFTER));
    drop(sse_guards);

    // After freeing SSE slots, stream opens cleanly again.
    let req_ok = axum::http::Request::builder()
        .uri("/api/metrics/stream")
        .header("authorization", format!("Bearer {secret}"))
        .body(Body::empty())
        .unwrap();
    let resp_ok = r.clone().oneshot(req_ok).await.unwrap();
    assert_eq!(resp_ok.status(), StatusCode::OK);

    // M5 + M-3: attach stream cap protects ADMIN_ATTACH_RESERVE from non-admin keys too.
    let mut attach_guards = Vec::new();
    for _ in 0..MAX_ATTACH_STREAMS_PER_KEY {
        attach_guards.push(app_arc.acquire_attach_slot("viewer-a", false).unwrap());
    }
    assert!(app_arc.acquire_attach_slot("viewer-a", false).is_err());
    for _ in 0..(MAX_ATTACH_STREAMS - ADMIN_ATTACH_RESERVE - MAX_ATTACH_STREAMS_PER_KEY) {
        attach_guards.push(app_arc.acquire_attach_slot("viewer-b", false).unwrap());
    }
    assert!(app_arc.acquire_attach_slot("viewer-c", false).is_err());
    // Admin still gets reserved attach slots.
    let admin_attach = app_arc.acquire_attach_slot("admin", true).unwrap();
    drop(admin_attach);
    drop(attach_guards);

    // L-1: rotating invalid Bearer tokens are capped globally per 60 s window so audit.jsonl cannot flood.
    for i in 0..75 {
        let tok = format!("rotating-bad-secret-{i}");
        let (st, _) = get_json(&r, "/api/cluster", Some(&tok)).await;
        assert_eq!(st, StatusCode::UNAUTHORIZED);
    }
    let (st, audit_after) = get_json(&r, "/api/audit?category=auth&limit=200", Some(&secret)).await;
    assert_eq!(st, StatusCode::OK);
    let unauth_count = audit_after["entries"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|e| e["event"] == "auth_unauthorized")
        .count();
    assert!(
        unauth_count <= AUTH_UNAUTH_GLOBAL_MAX_PER_MIN,
        "rotating 401 audit flood must be capped at {AUTH_UNAUTH_GLOBAL_MAX_PER_MIN}, got {unauth_count}"
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn audit_hardening_round2_ups_preemption_bench_drain_m1_m2_and_lease_break() {
    use std::os::unix::fs::PermissionsExt;

    let dir = std::env::temp_dir().join(format!("chaldea-api-r2-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let cores_dir = dir.join("cores");
    let models_dir = dir.join("models");
    let live_core = cores_dir.join("live-core");
    let saved_core = cores_dir.join("saved-core");
    std::fs::create_dir_all(&live_core).unwrap();
    std::fs::create_dir_all(&saved_core).unwrap();
    std::fs::create_dir_all(&models_dir).unwrap();
    std::fs::write(live_core.join("model.safetensors"), "live").unwrap();
    std::fs::write(saved_core.join("model.safetensors"), "saved").unwrap();

    // Fake flare: stopped saved group `glm53f` -> `saved-core`, while local host reports a LIVE
    // group named `glm53f` (M-1 name-shadowing repro!). Also handles `models remove`/`gc` and
    // an optional `fail-ls` flag file so we can verify fail-closed behavior when Orbit is unreachable.
    let local_host = crate::sys::hostname_short();
    let fail_ls_flag = dir.join("fail-ls");
    let fake_flare = dir.join("fake-flare");
    let ls_json = json!({
        "cluster": "sparks",
        "saved": [
            {
                "name": "glm53f",
                "state": "stopped",
                "model": "GLM",
                "url": format!("http://{local_host}:7777"),
                "core": saved_core.join("model.safetensors").display().to_string(),
                "nodes": [local_host]
            }
        ],
        "nodes": [
            {
                "name": local_host,
                "reachable": true,
                "groups": [{"id": "g-live", "name": "glm53f", "running": true, "rank": 0}]
            }
        ]
    });
    std::fs::write(
        &fake_flare,
        format!(
            "#!/bin/sh\nif [ \"$2\" = \"ls\" ]; then\n  if [ -f '{}' ]; then echo 'orbit unreachable' >&2; exit 1; fi\n  cat <<'EOF'\n{ls_json}\nEOF\n  exit 0\nfi\nexit 0\n",
            fail_ls_flag.display()
        ),
    )
    .unwrap();
    let mut perms = std::fs::metadata(&fake_flare).unwrap().permissions();
    perms.set_mode(0o755);
    std::fs::set_permissions(&fake_flare, perms).unwrap();

    // Stub astrolabe that answers `--version` fast, then on real runs spawns a detached child
    // holding stdout open for 20s and exits 0 immediately (H-1).
    let fake_astrolabe = dir.join("fake-astrolabe");
    std::fs::write(
        &fake_astrolabe,
        "#!/bin/sh\nif [ \"$1\" = \"--version\" ]; then echo \"astrolabe 0.1.6\"; exit 0; fi\necho bench-start\n(sleep 20) &\necho bench-done\nexit 0\n",
    )
    .unwrap();
    let mut perms = std::fs::metadata(&fake_astrolabe).unwrap().permissions();
    perms.set_mode(0o755);
    std::fs::set_permissions(&fake_astrolabe, perms).unwrap();

    // Stub shutdown helper that succeeds immediately.
    let fake_maint = dir.join("fake-maint");
    std::fs::write(&fake_maint, "#!/bin/sh\necho ok\nexit 0\n").unwrap();
    let mut perms = std::fs::metadata(&fake_maint).unwrap().permissions();
    perms.set_mode(0o755);
    std::fs::set_permissions(&fake_maint, perms).unwrap();

    let mut keys = Keys::open(&dir).unwrap();
    let read_secret = keys
        .create_with_options("viewer", KeyScope::Read, None)
        .unwrap();
    // Round 2 H-2: an operator-minted control key literally named `ups-monitor` MUST NOT
    // gain UPS emergency preemption privileges over HTTP!
    let spoof_ups_secret = keys
        .create_with_options("ups-monitor", KeyScope::Control, None)
        .unwrap();
    let admin_secret = keys
        .create_with_options("admin", KeyScope::Admin, None)
        .unwrap();

    let mut config = Config::default();
    config.catalog.cores_dir = Some(cores_dir.clone());
    config.catalog.models_dir = models_dir.clone();
    config.astrolabe.program = fake_astrolabe;
    config.maintenance.shutdown_cmd = vec![fake_maint.display().to_string()];

    let store = Arc::new(crate::metrics::tests::recorded());
    let app_arc = Arc::new(App::new(
        config,
        Flare::cli(fake_flare, Some("sparks".into()), Vec::new()),
        store,
        keys,
        Some("flare fake".into()),
        dir.join("state"),
    ));
    let r = router(app_arc.clone());

    // 1. M-1: stopped saved group `glm53f` must NOT mask live running `glm53f`; deleting `live-core` returns 409!
    let (st, body) = post_json(
        &r,
        "/api/models/delete",
        &admin_secret,
        r#"{"dir_name":"live-core","target":"cores","confirm":true}"#,
    )
    .await;
    assert_eq!(
        st,
        StatusCode::CONFLICT,
        "M-1 name-shadowed live core must fail closed: {body}"
    );
    assert!(live_core.exists());

    // 2. M-2: holding FleetLease blocks POST /api/cores/remove and POST /api/cores/gc with 409.
    let dl_lease = app_arc
        .fleet_lease
        .try_acquire("download", "download org/big")
        .unwrap();
    let (st, body) = post_json(
        &r,
        "/api/cores/remove",
        &admin_secret,
        r#"{"spec":"Qwen3.8@gb10-tp2","confirm":true}"#,
    )
    .await;
    assert_eq!(
        st,
        StatusCode::CONFLICT,
        "M-2 cores/remove while leased: {body}"
    );
    let (st, body) = post_json(&r, "/api/cores/gc", &admin_secret, r#"{"prune":true}"#).await;
    assert_eq!(
        st,
        StatusCode::CONFLICT,
        "M-2 cores/gc while leased: {body}"
    );

    // 2b. Round 2 H-2: a control-scope key literally named `ups-monitor` CANNOT preempt FleetLease!
    let (st, spoof_body) = post_json(
        &r,
        "/api/groups/glm53f/stop",
        &spoof_ups_secret,
        r#"{"force":true}"#,
    )
    .await;
    assert_eq!(
        st,
        StatusCode::CONFLICT,
        "H-2: key named 'ups-monitor' must NOT preempt FleetLease: {spoof_body}"
    );
    assert_eq!(
        app_arc.fleet_lease.current().unwrap().owner,
        "download",
        "spoofed ups-monitor key must leave active download lease untouched"
    );

    // 3. H-1: GET /api/fleet/lease (read) inspects holder; POST /api/fleet/lease/break (admin) clears & audits.
    let (st, lease_snap) = get_json(&r, "/api/fleet/lease", Some(&read_secret)).await;
    assert_eq!(st, StatusCode::OK, "{lease_snap}");
    assert_eq!(lease_snap["lease"]["owner"], "download");
    let (st, _) = post_json(&r, "/api/fleet/lease/break", &read_secret, "{}").await;
    assert_eq!(
        st,
        StatusCode::FORBIDDEN,
        "read key cannot break fleet lease"
    );
    let (st, broken) = post_json(&r, "/api/fleet/lease/break", &admin_secret, "{}").await;
    assert_eq!(st, StatusCode::OK, "{broken}");
    assert_eq!(broken["broken"], true);
    assert_eq!(broken["previous"]["owner"], "download");
    assert!(app_arc.fleet_lease.current().is_none());
    drop(dl_lease);

    // 4. C1: UPS emergency shutdown preempts an active download lease AND old guard drop does NOT clear UPS lease!
    let dl_lease2 = app_arc
        .fleet_lease
        .try_acquire("download", "long 4h download")
        .unwrap();
    let (ups_guard, prev) = app_arc
        .fleet_lease
        .preempt("maintenance", "fleet shutdown (UPS)");
    assert_eq!(prev.unwrap().owner, "download");
    drop(dl_lease2);
    assert_eq!(
        app_arc.fleet_lease.current().unwrap().owner,
        "maintenance",
        "dropping preempted guard must NOT release preemptor's lease"
    );
    drop(ups_guard);

    // Live internal UPS emergency shutdown dispatch while a download holds FleetLease succeeds
    // via `request_ups_emergency_shutdown` (never reachable via HTTP key names — H-1 / H-2)!
    let dl_lease3 = app_arc
        .fleet_lease
        .try_acquire("download", "long 4h download")
        .unwrap();
    let job = crate::maint::request_ups_emergency_shutdown(&app_arc)
        .await
        .expect("C1/H-1: internal UPS emergency shutdown must preempt active download lease");
    assert_eq!(job.kind, crate::maint::MaintJobKind::Shutdown);
    drop(dl_lease3);
    // Wait on the maintenance job reaching a terminal state (runs locally on `local_host` in ms).
    let mut maint_done = false;
    for _ in 0..200 {
        if app_arc
            .maint
            .snapshot()
            .is_some_and(|j| j.id == job.id && !j.state.is_active())
            && app_arc.fleet_lease.current().is_none()
        {
            maint_done = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(
        maint_done,
        "local stub shutdown job did not reach terminal state and release lease"
    );

    // 4b. Round 2 M-1: cores/remove and cores/gc (prune) fail CLOSED with 409 when Orbit `ls` fails!
    std::fs::write(&fail_ls_flag, "1").unwrap();
    app_arc.invalidate().await;
    let (st, rm_fail) = post_json(
        &r,
        "/api/cores/remove",
        &admin_secret,
        r#"{"spec":"Qwen3.8@gb10-tp2","confirm":true}"#,
    )
    .await;
    assert_eq!(
        st,
        StatusCode::CONFLICT,
        "M-1: cores/remove must fail closed when Orbit ls fails: {rm_fail}"
    );
    let (st, gc_fail) = post_json(&r, "/api/cores/gc", &admin_secret, r#"{"prune":true}"#).await;
    assert_eq!(
        st,
        StatusCode::CONFLICT,
        "M-1: cores/gc --prune must fail closed when Orbit ls fails: {gc_fail}"
    );
    std::fs::remove_file(&fail_ls_flag).unwrap();
    app_arc.invalidate().await;

    // C1 second-order latch check: schedule_unload_retry clears unloaded_for_outage so unload retries.
    let mut ups_st = crate::ups::UpsRuntimeState::default();
    let ups_cfg = crate::ups::UpsConfig {
        enabled: true,
        debounce_seconds: 0,
        ..crate::ups::UpsConfig::default()
    };
    let t0 = Instant::now();
    let ob_reading = crate::ups::UpsReading {
        raw_status: "OB DISCHRG".into(),
        status_label: "On Battery".into(),
        on_line: false,
        on_battery: true,
        low_battery: false,
        forced_shutdown: false,
        charging: false,
        discharging: true,
        battery_charge: Some(90),
        battery_runtime_secs: Some(600),
        load_pct: Some(25),
        realpower_nominal_w: Some(1000),
        estimated_load_w: Some(250),
        input_voltage: Some(0.0),
        output_voltage: Some(120.0),
        model: Some("CP1500".into()),
    };
    let acts1 = crate::ups::process_poll(
        &mut ups_st,
        &ups_cfg,
        crate::ups::NutPollOutcome::Ok(ob_reading.clone()),
        t0,
        1000,
    );
    assert!(
        acts1
            .iter()
            .any(|a| matches!(a, crate::ups::UpsAction::UnloadAndNotify { .. }))
    );
    // Simulate failed unload -> resets latch with 15s cooldown.
    ups_st.unloaded_for_outage = false;
    ups_st.unload_retry_after = Some(t0 + Duration::from_secs(15));
    let acts_early = crate::ups::process_poll(
        &mut ups_st,
        &ups_cfg,
        crate::ups::NutPollOutcome::Ok(ob_reading.clone()),
        t0 + Duration::from_secs(5),
        6000,
    );
    assert!(acts_early.is_empty(), "must respect unload retry cooldown");
    let acts_retry = crate::ups::process_poll(
        &mut ups_st,
        &ups_cfg,
        crate::ups::NutPollOutcome::Ok(ob_reading),
        t0 + Duration::from_secs(16),
        17000,
    );
    assert!(
        acts_retry
            .iter()
            .any(|a| matches!(a, crate::ups::UpsAction::UnloadAndNotify { .. })),
        "must retry unload after cooldown expires"
    );

    // 5. H-1: Astrolabe stub spawning detached stdout holder must finish within ~3s and release FleetLease!
    let bench_started = std::time::Instant::now();
    let (st, bstart) = post_json(
        &r,
        "/api/benchmark",
        &admin_secret,
        r#"{"profile":"quick","suites":["smoke"]}"#,
    )
    .await;
    assert_eq!(st, StatusCode::ACCEPTED, "{bstart}");
    let mut bench_done = false;
    for _ in 0..120 {
        let (_, bsnap) = get_json(&r, "/api/benchmark", Some(&read_secret)).await;
        if bsnap["current"]["state"] != "running" {
            bench_done = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(bench_done, "benchmark wedged on detached stdout descendant");
    assert!(
        bench_started.elapsed() < Duration::from_secs(6),
        "benchmark took too long ({:?})",
        bench_started.elapsed()
    );
    assert!(
        app_arc.fleet_lease.current().is_none(),
        "FleetLease must be released after benchmark finishes"
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread")]
async fn durable_job_state_reconciles_interrupted_jobs_and_preserves_awaiting_reboot() {
    use std::os::unix::fs::PermissionsExt;

    let dir = std::env::temp_dir().join(format!("chaldea-durable-jobs-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let state_dir = dir.join("state");
    std::fs::create_dir_all(&state_dir).unwrap();
    let local_node = crate::sys::hostname_short();

    // 1. Seed active jobs in all three state files (simulating crash/restart mid-job).
    let active_maint = serde_json::json!({
        "id": 7,
        "kind": "upgrade",
        "state": "upgrading_peers",
        "requested_by": "ops",
        "started_at": 1000,
        "finished_at": null,
        "any_needs_reboot": false,
        "any_failed": false,
        "error": null,
        "order": [local_node],
        "nodes": {
            local_node.clone(): {
                "name": local_node,
                "role": "controller",
                "order": 0,
                "status": "upgrading",
                "exit_code": null,
                "needs_reboot": false,
                "error": null,
                "log": ["apt-get dist-upgrade..."]
            }
        }
    });
    crate::config::write_atomic_json_0600(&state_dir.join("maintenance.json"), &active_maint)
        .unwrap();

    let active_flare = serde_json::json!({
        "next_id": 5,
        "job": {
            "id": 4,
            "state": "building",
            "requested_by": "ops",
            "started_at": 2000,
            "finished_at": null,
            "target": {
                "core_dir": "~/data/projects/hyperflare-inference",
                "core_repo_url": "https://github.com/NVIDIA/hyperflare-inference.git",
                "core_branch": "main",
                "pinned_core_sha": "abc1234",
                "build_selene": true,
                "install_agent": true,
                "update_recipes": false,
                "recipes_nodes": "all",
                "recipes_dir": "~/data/projects/hyperflare-recipes",
                "recipes_repo_url": "https://github.com/local-inference-lab/hyperflare-recipes.git",
                "recipes_branch": "main",
                "pinned_recipes_sha": null,
                "clean_dirty": false
            },
            "agents_untouched": true,
            "parity_ok": null,
            "parity_mismatches": [],
            "any_failed": false,
            "error": null,
            "order": [local_node],
            "nodes": {
                local_node.clone(): {
                    "name": local_node,
                    "role": "controller",
                    "order": 0,
                    "status": "building",
                    "exit_code": null,
                    "error": null,
                    "parity": {},
                    "log": ["cargo build..."]
                }
            }
        },
        "last_parity": null
    });
    crate::config::write_atomic_json_0600(&state_dir.join("flare-update-job.json"), &active_flare)
        .unwrap();

    let active_dl = serde_json::json!({
        "next_id": 9,
        "current": {
            "id": 9,
            "state": "running",
            "mode": "hf",
            "target": "models",
            "repository": "nvidia/example-model",
            "revision": "main",
            "dir_name": "example-model",
            "target_dir": "/tmp/models/example-model",
            "requested_by": "ops",
            "started_at": 3000,
            "finished_at": null,
            "error": null,
            "log": ["downloading shard 1..."]
        },
        "history": []
    });
    crate::config::write_atomic_json_0600(&state_dir.join("download-job.json"), &active_dl)
        .unwrap();

    // Verify 0600 mode on persisted job files.
    for file in [
        "maintenance.json",
        "flare-update-job.json",
        "download-job.json",
    ] {
        let mode = std::fs::metadata(state_dir.join(file))
            .unwrap()
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(mode, 0o600, "{file} must be mode 0600");
    }

    // 2. Opening managers reconciles all three running jobs cleanly to failed/interrupted.
    let maint = crate::maint::Maintenance::open(&state_dir);
    let mjob = maint.snapshot().expect("reconciled maint job");
    assert_eq!(mjob.id, 7);
    assert_eq!(mjob.state, crate::maint::MaintState::Failed);
    assert!(mjob.error.as_deref().unwrap_or("").contains("interrupted"));
    assert_eq!(
        mjob.nodes[&local_node].status,
        crate::maint::MaintNodeStatus::Failed
    );

    let flare_mgr = crate::flare_update::FlareUpdateManager::open(
        &crate::flare_update::FlareUpdateConfig::default(),
        state_dir.clone(),
    );
    let (_, fjob, _) = flare_mgr.snapshot();
    let fjob = fjob.expect("reconciled flare job");
    assert_eq!(fjob.id, 4);
    assert_eq!(fjob.state, crate::flare_update::FlareUpdateState::Failed);
    assert!(fjob.error.as_deref().unwrap_or("").contains("interrupted"));
    assert_eq!(
        fjob.nodes[&local_node].status,
        crate::flare_update::FlareNodeStatus::Failed
    );

    let cat = crate::catalog::CatalogState::open(&state_dir);
    let (dcur, dhist) = cat.download_snapshot();
    let dcur = dcur.expect("reconciled download job");
    assert_eq!(dcur.id, 9);
    assert_eq!(dcur.state, crate::catalog::DownloadState::Failed);
    assert!(dcur.error.as_deref().unwrap_or("").contains("interrupted"));
    assert_eq!(dhist.len(), 1);
    assert_eq!(dhist[0].id, 9);

    // 3. `awaiting_reboot` is preserved intact across restart and can still be dismissed.
    let awaiting = serde_json::json!({
        "id": 12,
        "kind": "upgrade",
        "state": "awaiting_reboot",
        "requested_by": "ops",
        "started_at": 4000,
        "finished_at": null,
        "any_needs_reboot": true,
        "any_failed": false,
        "error": null,
        "order": [local_node],
        "nodes": {
            local_node.clone(): {
                "name": local_node,
                "role": "controller",
                "order": 0,
                "status": "upgraded",
                "exit_code": 0,
                "needs_reboot": true,
                "error": null,
                "log": ["REBOOT_REQUIRED=1"]
            }
        }
    });
    crate::config::write_atomic_json_0600(&state_dir.join("maintenance.json"), &awaiting).unwrap();
    let maint2 = crate::maint::Maintenance::open(&state_dir);
    assert_eq!(
        maint2.snapshot().unwrap().state,
        crate::maint::MaintState::AwaitingReboot
    );
    let dismissed = maint2.dismiss().unwrap();
    assert_eq!(dismissed.state, crate::maint::MaintState::CompletedNoReboot);

    // 4. `shutting_down_controller` reconciles to `succeeded` on next boot.
    let shutting = serde_json::json!({
        "id": 15,
        "kind": "shutdown",
        "state": "shutting_down_controller",
        "requested_by": "ups-monitor",
        "started_at": 5000,
        "finished_at": null,
        "any_needs_reboot": false,
        "any_failed": false,
        "error": null,
        "order": [local_node],
        "nodes": {
            local_node.clone(): {
                "name": local_node,
                "role": "controller",
                "order": 0,
                "status": "shutting_down",
                "exit_code": null,
                "needs_reboot": false,
                "error": null,
                "log": []
            }
        }
    });
    crate::config::write_atomic_json_0600(&state_dir.join("maintenance.json"), &shutting).unwrap();
    let maint3 = crate::maint::Maintenance::open(&state_dir);
    let sjob = maint3.snapshot().unwrap();
    assert_eq!(sjob.state, crate::maint::MaintState::Succeeded);
    assert_eq!(
        sjob.nodes[&local_node].status,
        crate::maint::MaintNodeStatus::Shutdown
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread")]
async fn post_reboot_verification_polls_boot_id_resumes_after_restart_and_times_out_cleanly() {
    use std::os::unix::fs::PermissionsExt;

    let dir = std::env::temp_dir().join(format!("chaldea-reboot-verify-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let state_dir = dir.join("state");
    std::fs::create_dir_all(&state_dir).unwrap();
    let local_node = crate::sys::hostname_short();

    // Stateful boot probe script: reads boot ID from a file so tests can simulate a fresh boot.
    let boot_id_file = dir.join("boot_id.txt");
    let probe_count_file = dir.join("probe_count.txt");
    let probe_script = dir.join("fake-boot-probe");
    std::fs::write(&boot_id_file, "boot-uuid-1\n").unwrap();
    std::fs::write(
        &probe_script,
        format!(
            "#!/bin/sh\n\
             c=0\n\
             if [ -f \"{cnt}\" ]; then c=$(cat \"{cnt}\"); fi\n\
             c=$((c + 1))\n\
             echo \"$c\" > \"{cnt}\"\n\
             # Flip boot_id on 3rd probe when auto-flip file exists\n\
             if [ -f \"{dir}/autoflip\" ] && [ \"$c\" -ge 3 ]; then\n\
               echo \"boot-uuid-2\" > \"{bid}\"\n\
             fi\n\
             cat \"{bid}\"\n\
             echo \"12.5\"\n",
            cnt = probe_count_file.display(),
            dir = dir.display(),
            bid = boot_id_file.display(),
        ),
    )
    .unwrap();
    std::fs::set_permissions(&probe_script, std::fs::Permissions::from_mode(0o755)).unwrap();

    let reboot_script = dir.join("fake-reboot");
    std::fs::write(&reboot_script, "#!/bin/sh\necho 'reboot scheduled'\n").unwrap();
    std::fs::set_permissions(&reboot_script, std::fs::Permissions::from_mode(0o755)).unwrap();

    let shutdown_script = dir.join("fake-shutdown");
    std::fs::write(&shutdown_script, "#!/bin/sh\necho 'shutdown scheduled'\n").unwrap();
    std::fs::set_permissions(&shutdown_script, std::fs::Permissions::from_mode(0o755)).unwrap();

    // 1. Live in-process reboot -> verifying_reboot -> fresh boot ID -> succeeded + verified.
    std::fs::write(dir.join("autoflip"), "1").unwrap();
    let mut keys = Keys::open(&dir).unwrap();
    let secret = keys.create("admin").unwrap();
    let flare = Flare::cli(
        PathBuf::from(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fake-flare")),
        Some("sparks".into()),
        Vec::new(),
    );
    let mut config = Config::default();
    config.maintenance.reboot_cmd = vec![reboot_script.display().to_string()];
    config.maintenance.shutdown_cmd = vec![shutdown_script.display().to_string()];
    config.maintenance.verify_boot_cmd = vec![probe_script.display().to_string()];
    config.maintenance.verify_reboot_timeout_seconds = 10;
    config.maintenance.verify_reboot_poll_seconds = 1;
    config.maintenance.nodes = vec![local_node.clone()];

    let app = Arc::new(App::new(
        config.clone(),
        flare.clone(),
        Arc::new(Store::new()),
        keys,
        None,
        state_dir.clone(),
    ));
    let r = router(app.clone());
    let (st, started) = post_json(&r, "/api/maintenance/reboot", &secret, "{}").await;
    assert_eq!(st, StatusCode::ACCEPTED, "{started}");

    let mut done_job = Value::Null;
    for _ in 0..80 {
        let (_, body) = get_json(&r, "/api/maintenance", Some(&secret)).await;
        if body["job"]["state"] == "succeeded" || body["job"]["state"] == "failed" {
            done_job = body["job"].clone();
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(done_job["state"], "succeeded", "{done_job}");
    assert_eq!(done_job["nodes"][&local_node]["status"], "verified");
    assert_eq!(done_job["nodes"][&local_node]["pre_boot_id"], "boot-uuid-1");
    assert_eq!(
        done_job["nodes"][&local_node]["verified_boot_id"],
        "boot-uuid-2"
    );
    assert!(app.fleet_lease.current().is_none());

    // 2. Simulated controller restart while persisted state is `rebooting_controller` ->
    //    automatically resumes in `verifying_reboot` and completes once fresh boot ID is observed.
    let _ = std::fs::remove_file(dir.join("autoflip"));
    std::fs::write(&boot_id_file, "boot-uuid-3\n").unwrap();
    let rebooting_snap = serde_json::json!({
        "id": 20,
        "kind": "reboot",
        "state": "rebooting_controller",
        "requested_by": "admin",
        "started_at": 6000,
        "finished_at": null,
        "any_needs_reboot": false,
        "any_failed": false,
        "error": null,
        "order": [local_node],
        "nodes": {
            local_node.clone(): {
                "name": local_node,
                "role": "controller",
                "order": 0,
                "status": "rebooting",
                "exit_code": null,
                "needs_reboot": false,
                "error": null,
                "pre_boot_id": "boot-uuid-2",
                "log": ["[spark-update] reboot scheduled"]
            }
        }
    });
    crate::config::write_atomic_json_0600(&state_dir.join("maintenance.json"), &rebooting_snap)
        .unwrap();

    let keys2 = Keys::open(&dir).unwrap();
    let app2 = Arc::new(App::new(
        config.clone(),
        flare.clone(),
        Arc::new(Store::new()),
        keys2,
        None,
        state_dir.clone(),
    ));
    assert_eq!(
        app2.maint.snapshot().unwrap().state,
        crate::maint::MaintState::VerifyingReboot
    );
    crate::maint::resume_pending_verification(app2.clone());
    let mut resumed = None;
    for _ in 0..60 {
        let snap = app2.maint.snapshot().unwrap();
        if !snap.state.is_active() {
            resumed = Some(snap);
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let resumed = resumed.expect("resumed verification must finish");
    assert_eq!(resumed.state, crate::maint::MaintState::Succeeded);
    assert_eq!(
        resumed.nodes[&local_node].status,
        crate::maint::MaintNodeStatus::Verified
    );
    assert_eq!(
        resumed.nodes[&local_node].verified_boot_id.as_deref(),
        Some("boot-uuid-3")
    );
    assert!(app2.fleet_lease.current().is_none());

    // 3. Timeout path when boot ID never changes.
    std::fs::write(&boot_id_file, "boot-stuck\n").unwrap();
    let mut cfg_timeout = config.clone();
    cfg_timeout.maintenance.verify_reboot_timeout_seconds = 1;
    cfg_timeout.maintenance.verify_reboot_poll_seconds = 1;
    let keys3 = Keys::open(&dir).unwrap();
    let app3 = Arc::new(App::new(
        cfg_timeout.clone(),
        flare.clone(),
        Arc::new(Store::new()),
        keys3,
        None,
        dir.join("state-timeout"),
    ));
    let r3 = router(app3.clone());
    let (st, _) = post_json(&r3, "/api/maintenance/reboot", &secret, "{}").await;
    assert_eq!(st, StatusCode::ACCEPTED);
    let mut timed_out = Value::Null;
    for _ in 0..60 {
        let (_, body) = get_json(&r3, "/api/maintenance", Some(&secret)).await;
        if body["job"]["state"] == "failed" || body["job"]["state"] == "succeeded" {
            timed_out = body["job"].clone();
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(timed_out["state"], "failed", "{timed_out}");
    assert_eq!(timed_out["nodes"][&local_node]["status"], "failed");
    assert!(
        timed_out["nodes"][&local_node]["error"]
            .as_str()
            .unwrap_or("")
            .contains("timed out"),
        "{timed_out}"
    );
    assert!(app3.fleet_lease.current().is_none());

    // 4. H-1 / M-2 regression: missing `pre_boot_id` + probe emitting NO uptime MUST fail closed
    //    (never false-positive `succeeded`) and surface the missing-baseline diagnostic.
    let one_line_probe = dir.join("one-line-probe");
    std::fs::write(&one_line_probe, "#!/bin/sh\necho 'some-boot-id-only'\n").unwrap();
    std::fs::set_permissions(&one_line_probe, std::fs::Permissions::from_mode(0o755)).unwrap();
    let state_no_ev = dir.join("state-no-evidence");
    std::fs::create_dir_all(&state_no_ev).unwrap();
    let no_baseline_snap = serde_json::json!({
        "id": 30,
        "kind": "reboot",
        "state": "verifying_reboot",
        "requested_by": "admin",
        "started_at": 7000,
        "finished_at": null,
        "any_needs_reboot": false,
        "any_failed": false,
        "error": null,
        "order": [local_node],
        "nodes": {
            local_node.clone(): {
                "name": local_node,
                "role": "controller",
                "order": 0,
                "status": "verifying",
                "exit_code": 0,
                "needs_reboot": false,
                "error": null,
                "log": []
            }
        }
    });
    crate::config::write_atomic_json_0600(&state_no_ev.join("maintenance.json"), &no_baseline_snap)
        .unwrap();
    let mut cfg_no_ev = cfg_timeout.clone();
    cfg_no_ev.maintenance.verify_boot_cmd = vec![one_line_probe.display().to_string()];
    let keys4 = Keys::open(&dir).unwrap();
    let app4 = Arc::new(App::new(
        cfg_no_ev,
        flare.clone(),
        Arc::new(Store::new()),
        keys4,
        None,
        state_no_ev,
    ));
    let pre_snap = app4.maint.snapshot().unwrap();
    assert!(
        pre_snap.nodes[&local_node]
            .error
            .as_deref()
            .unwrap_or("")
            .contains("no pre-reboot boot_id baseline"),
        "missing baseline must be surfaced to operator: {pre_snap:?}"
    );
    crate::maint::resume_pending_verification(app4.clone());
    let mut no_ev_final = None;
    for _ in 0..60 {
        let snap = app4.maint.snapshot().unwrap();
        if !snap.state.is_active() {
            no_ev_final = Some(snap);
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let no_ev_final = no_ev_final.expect("no-evidence verification must finish");
    assert_eq!(
        no_ev_final.state,
        crate::maint::MaintState::Failed,
        "must NEVER claim succeeded without boot_id change or bounded uptime: {no_ev_final:?}"
    );
    assert!(
        no_ev_final.nodes[&local_node]
            .error
            .as_deref()
            .unwrap_or("")
            .contains("no pre-reboot boot_id baseline"),
        "{no_ev_final:?}"
    );

    // 5. M-1 regression: truncated corrupt maintenance.json (`{"id": 42, ...`) still salvages
    //    monotonicity so the next issued maintenance job gets id 43.
    let state_corrupt = dir.join("state-corrupt");
    std::fs::create_dir_all(&state_corrupt).unwrap();
    std::fs::write(
        state_corrupt.join("maintenance.json"),
        r#"{"id": 42, "kind": "upgrade", "br"#,
    )
    .unwrap();
    let mut cfg_corrupt = cfg_timeout;
    cfg_corrupt.maintenance.verify_reboot_timeout_seconds = 0;
    let keys5 = Keys::open(&dir).unwrap();
    let app5 = Arc::new(App::new(
        cfg_corrupt,
        flare,
        Arc::new(Store::new()),
        keys5,
        None,
        state_corrupt,
    ));
    let r5 = router(app5);
    let (st, next_job) = post_json(&r5, "/api/maintenance/reboot", &secret, "{}").await;
    assert_eq!(st, StatusCode::ACCEPTED, "{next_job}");
    assert_eq!(
        next_job["job"]["id"], 43,
        "truncated maintenance.json with id 42 must issue id 43 next: {next_job}"
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn inventory_fingerprints_detect_duplicates_cold_hot_mirrors_incomplete_and_cross_node_mismatches()
 {
    use std::os::unix::fs::PermissionsExt;

    let dir = std::env::temp_dir().join(format!("chaldea-inv-fp-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let cold = dir.join("cold");
    let local_cores = dir.join("cores");
    std::fs::create_dir_all(&cold).unwrap();
    std::fs::create_dir_all(&local_cores).unwrap();

    // 1. Identical model present in both cold_storage and local_cores_dir -> redundant_local + cold_hot_mirror (no double-count!).
    let cold_ds4 = cold.join("ds4-cold");
    let local_ds4 = local_cores.join("ds4-staged");
    for d in [&cold_ds4, &local_ds4] {
        std::fs::create_dir_all(d).unwrap();
        std::fs::write(d.join("config.json"), r#"{"model":"ds4"}"#).unwrap();
        std::fs::write(d.join("ds4.safetensors"), vec![0u8; 4096]).unwrap();
    }

    // 2. Staged-only core in local_cores_dir that matches Orbit's verified hot cache -> staged_also_in_orbit.
    let local_qwen = local_cores.join("qwen-staged");
    std::fs::create_dir_all(&local_qwen).unwrap();
    std::fs::write(local_qwen.join("config.json"), r#"{"model":"qwen"}"#).unwrap();
    std::fs::write(local_qwen.join("qwen.safetensors"), vec![0u8; 2048]).unwrap();

    // 3. Incomplete download in cold_storage.
    let cold_broken = cold.join("broken-dl");
    std::fs::create_dir_all(&cold_broken).unwrap();
    std::fs::write(cold_broken.join("partial.safetensors"), vec![0u8; 1024]).unwrap();
    std::fs::write(cold_broken.join("partial.safetensors.incomplete"), b"wip").unwrap();

    // Fake flare CLI emitting:
    // - `ds4-core`: consistent & verified on spark-0 and spark-1 (matches cold_ds4 & local_ds4)
    // - `qwen-core`: consistent & verified on spark-0 and spark-1 (matches local_qwen)
    // - `drift-core`: MISMATCH between spark-0 (4096B verified) and spark-1 (2048B unverified)
    let fake_bin = dir.join("fake-flare-inv");
    let script = r#"#!/bin/sh
if [ "$1" = "orbit" ] && [ "$2" = "cores" ]; then
  cat <<'EOF'
{
  "cluster": "sparks",
  "nodes": [
    {
      "name": "spark-0",
      "reachable": true,
      "free_bytes": 1000000,
      "cores": [
        {"name": "ds4-core", "files": [{"name": "ds4.safetensors", "size": 4096}], "verified": true, "bytes": 4096},
        {"name": "qwen-core", "files": [{"name": "qwen.safetensors", "size": 2048}], "verified": true, "bytes": 2048},
        {"name": "drift-core", "files": [{"name": "drift.safetensors", "size": 4096}], "verified": true, "bytes": 4096}
      ]
    },
    {
      "name": "spark-1",
      "reachable": true,
      "free_bytes": 1000000,
      "cores": [
        {"name": "ds4-core", "files": [{"name": "ds4.safetensors", "size": 4096}], "verified": true, "bytes": 4096},
        {"name": "qwen-core", "files": [{"name": "qwen.safetensors", "size": 2048}], "verified": true, "bytes": 2048},
        {"name": "drift-core", "files": [{"name": "drift.safetensors", "size": 2048}], "verified": false, "bytes": 2048}
      ]
    }
  ]
}
EOF
  exit 0
fi
if [ "$1" = "orbit" ] && [ "$2" = "ls" ]; then
  echo '{"cluster":"sparks","saved":[],"nodes":[]}'
  exit 0
fi
exit 1
"#;
    std::fs::write(&fake_bin, script).unwrap();
    let mut perms = std::fs::metadata(&fake_bin).unwrap().permissions();
    perms.set_mode(0o755);
    std::fs::set_permissions(&fake_bin, perms).unwrap();

    let mut cfg = Config::default();
    cfg.catalog.models_dir = cold.clone();
    cfg.catalog.cores_dir = Some(local_cores.clone());

    let mut keys = Keys::open(&dir).unwrap();
    let read_secret = keys
        .create_with_options("reader", KeyScope::Read, None)
        .unwrap();
    let flare = Flare::cli(fake_bin, Some("sparks".into()), Vec::new());
    let app = Arc::new(App::new(
        cfg,
        flare,
        Arc::new(Store::new()),
        keys,
        None,
        dir.clone(),
    ));
    let r = router(app);

    let (st, inv) = get_json(&r, "/api/catalog/inventory", Some(&read_secret)).await;
    assert_eq!(st, StatusCode::OK, "{inv}");

    let diag = &inv["diagnostics"];
    // 1 cross-node mismatch (`drift-core`).
    assert_eq!(diag["summary"]["cross_node_mismatches"], 1, "{diag}");
    assert_eq!(diag["cross_node_mismatches"][0]["core"], "drift-core");

    // 2 redundant duplicates (`ds4` cold+local AND `qwen` local+orbit) and 1 cold_hot_mirror (`ds4`).
    assert_eq!(diag["summary"]["redundant_duplicates"], 2, "{diag}");
    assert_eq!(diag["summary"]["cold_hot_mirrors"], 1, "{diag}");
    // Reclaimable bytes = local_ds4 (4096 + config) + local_qwen (2048 + config), NOT double-counting local_ds4!
    let expected_reclaim =
        (4096 + r#"{"model":"ds4"}"#.len() as u64) + (2048 + r#"{"model":"qwen"}"#.len() as u64);
    assert_eq!(
        diag["reclaimable_bytes"].as_u64(),
        Some(expected_reclaim),
        "{diag}"
    );

    // 2 incomplete items: `broken-dl` in cold_storage AND unverified `drift-core` on spark-1.
    assert_eq!(diag["summary"]["incomplete_items"], 2, "{diag}");
    let incomplete = diag["incomplete"].as_array().unwrap();
    assert!(
        incomplete
            .iter()
            .any(|it| it["tier"] == "cold_storage" && it["dir_name"] == "broken-dl")
    );
    assert!(incomplete.iter().any(|it| it["tier"] == "orbit_cache"
        && it["node"] == "spark-1"
        && it["core"] == "drift-core"));

    // `by_core` marks `ds4-core` consistent with consensus shard_fingerprint, and `drift-core` inconsistent.
    let by_core = inv["by_core"].as_array().unwrap();
    let ds4_row = by_core.iter().find(|c| c["name"] == "ds4-core").unwrap();
    assert_eq!(ds4_row["consistent"], true);
    assert!(ds4_row["shard_fingerprint"].as_str().is_some());
    let drift_row = by_core.iter().find(|c| c["name"] == "drift-core").unwrap();
    assert_eq!(drift_row["consistent"], false);
    assert!(drift_row["shard_fingerprint"].is_null());

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn storage_dry_run_previews_enforce_guards_without_mutating_disk_or_holding_lease() {
    use std::os::unix::fs::PermissionsExt;

    let dir = std::env::temp_dir().join(format!("chaldea-dry-run-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let cold = dir.join("cold");
    let local_cores = dir.join("cores");
    let state_dir = dir.join("state");
    let exec_marker = dir.join("mutated.marker");
    std::fs::create_dir_all(&cold).unwrap();
    std::fs::create_dir_all(&local_cores).unwrap();
    std::fs::create_dir_all(&state_dir).unwrap();

    // Seed a cold model directory and a local core directory.
    let cold_model = cold.join("alpha-model");
    std::fs::create_dir_all(&cold_model).unwrap();
    std::fs::write(cold_model.join("config.json"), r#"{"arch":"test"}"#).unwrap();
    std::fs::write(cold_model.join("model.safetensors"), vec![7u8; 4096]).unwrap();

    let local_core = local_cores.join("beta-core");
    std::fs::create_dir_all(&local_core).unwrap();
    std::fs::write(local_core.join("config.json"), r#"{"arch":"beta"}"#).unwrap();
    std::fs::write(local_core.join("beta.safetensors"), vec![9u8; 2048]).unwrap();

    // Fake flare CLI that writes `mutated.marker` if `models remove` or `models gc` is ever executed!
    let fake_bin = dir.join("fake-flare-dry");
    let running_flag = dir.join("running.flag");
    let script = format!(
        r#"#!/bin/sh
if [ "$1" = "orbit" ] && [ "$2" = "ls" ]; then
  if [ -f "{running_flag}" ]; then
    echo '{{"cluster":"sparks","saved":[],"nodes":[{{"name":"spark-0","reachable":true,"groups":[{{"id":"g1","name":"ds4","rank":0,"core":"{cold_core}","gpus":[],"running":true,"exit":null,"uptime_seconds":10,"model":"ds4"}}]}}]}}'
  else
    echo '{{"cluster":"sparks","saved":[],"nodes":[{{"name":"spark-0","reachable":true,"groups":[]}},{{"name":"spark-1","reachable":true,"groups":[]}}]}}'
  fi
  exit 0
fi
if [ "$1" = "orbit" ] && [ "$2" = "cores" ]; then
  echo '{{"cluster":"sparks","nodes":[{{"name":"spark-0","reachable":true,"free_bytes":900000,"cores":[{{"name":"Qwen3.8-gb10-tp2","files":[{{"name":"qwen.safetensors","size":8192}}],"verified":true,"bytes":8192}}]}},{{"name":"spark-1","reachable":true,"free_bytes":800000,"cores":[{{"name":"Qwen3.8-gb10-tp2","files":[{{"name":"qwen.safetensors","size":8192}}],"verified":false,"bytes":8192}}]}}]}}'
  exit 0
fi
if [ "$1" = "models" ] && ( [ "$2" = "remove" ] || [ "$2" = "gc" ] ); then
  echo "CALLED:$*" > "{exec_marker}"
  exit 0
fi
exit 1
"#,
        running_flag = running_flag.display(),
        cold_core = cold_model.join("model.safetensors").display(),
        exec_marker = exec_marker.display(),
    );
    std::fs::write(&fake_bin, script).unwrap();
    let mut perms = std::fs::metadata(&fake_bin).unwrap().permissions();
    perms.set_mode(0o755);
    std::fs::set_permissions(&fake_bin, perms).unwrap();

    let mut cfg = Config::default();
    cfg.catalog.models_dir = cold.clone();
    cfg.catalog.cores_dir = Some(local_cores.clone());
    cfg.topology.nodes = vec!["spark-0".into(), "spark-1".into()];
    cfg.ssh.nodes.insert("spark-1".into(), "192.0.2.11".into());

    let mut keys = Keys::open(&state_dir).unwrap();
    let read_secret = keys
        .create_with_options("reader", KeyScope::Read, None)
        .unwrap();
    let admin_secret = keys
        .create_with_options("admin", KeyScope::Admin, None)
        .unwrap();

    let store = Arc::new(Store::new());
    store.ingest(&crate::flare::Sample {
        cluster: "sparks".into(),
        at: 1000,
        nodes: vec![
            crate::flare::SampleNode {
                name: "spark-0".into(),
                reachable: true,
                error: None,
                gpus: Vec::new(),
                groups: Vec::new(),
            },
            crate::flare::SampleNode {
                name: "spark-1".into(),
                reachable: true,
                error: None,
                gpus: Vec::new(),
                groups: Vec::new(),
            },
        ],
    });
    let flare = Flare::cli(fake_bin, Some("sparks".into()), Vec::new());
    let app = Arc::new(App::new(cfg, flare, store, keys, None, state_dir.clone()));
    let r = router(app.clone());

    // 1. Auth scope stays Admin even with `dry_run: true`.
    let (st, _) = post_json(
        &r,
        "/api/models/delete",
        &read_secret,
        r#"{"dir_name":"alpha-model","dry_run":true}"#,
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    // 2. Hold a FleetLease externally: dry-run previews MUST succeed with a fleet-busy warning
    //    (without taking/stealing the lease or failing 409).
    let held_lease = app.fleet_lease.try_acquire("test", "external op").unwrap();

    // 2a. POST /api/models/delete dry_run: succeeds without confirm=true, preserves directory, no audit.
    let (st, del_prev) = post_json(
        &r,
        "/api/models/delete",
        &admin_secret,
        r#"{"dir_name":"alpha-model","target":"models","dry_run":true}"#,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{del_prev}");
    assert_eq!(del_prev["dry_run"], true);
    assert_eq!(del_prev["action"], "models_delete");
    assert_eq!(del_prev["file_count"], 2);
    assert_eq!(del_prev["weight_files"], 1);
    assert_eq!(
        del_prev["would_free_bytes"],
        4096 + r#"{"arch":"test"}"#.len() as u64
    );
    assert!(del_prev["fingerprint"].as_str().is_some());
    assert!(
        del_prev["warnings"]
            .as_array()
            .unwrap()
            .iter()
            .any(|w| w.as_str().unwrap_or("").contains("fleet is currently busy"))
    );
    assert!(cold_model.exists(), "dry_run delete must not remove files");

    // 2b. POST /api/cores/relocate dry_run (cold_storage & node): previews commands without copying/deleting.
    let (st, rel_cold) = post_json(
        &r,
        "/api/cores/relocate",
        &admin_secret,
        r#"{"dir_name":"beta-core","destination":"cold_storage","delete_source":true,"dry_run":true}"#,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{rel_cold}");
    assert_eq!(rel_cold["dry_run"], true);
    assert_eq!(rel_cold["action"], "cores_relocate");
    assert_eq!(rel_cold["destination"], "cold_storage");
    assert_eq!(
        rel_cold["would_free_source_bytes"],
        2048 + r#"{"arch":"beta"}"#.len() as u64
    );
    assert_eq!(rel_cold["commands"].as_array().unwrap().len(), 2);
    assert!(
        !cold.join("beta-core").exists(),
        "dry_run relocate must not copy"
    );
    assert!(
        local_core.exists(),
        "dry_run relocate must not delete source"
    );

    let (st, rel_node) = post_json(
        &r,
        "/api/cores/relocate",
        &admin_secret,
        r#"{"dir_name":"beta-core","destination":"node","target_node":"spark-1","delete_source":false,"dry_run":true}"#,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{rel_node}");
    assert_eq!(rel_node["dry_run"], true);
    assert_eq!(rel_node["target_node"], "spark-1");
    assert_eq!(rel_node["would_free_source_bytes"], 0);
    assert!(
        rel_node["commands"].as_array().unwrap()[1]
            .as_str()
            .unwrap()
            .contains("rsync")
    );

    // 2c. POST /api/cores/remove dry_run: succeeds without confirm=true, does not invoke flare CLI.
    let (st, rm_prev) = post_json(
        &r,
        "/api/cores/remove",
        &admin_secret,
        r#"{"spec":"Qwen3.8@gb10-tp2","nodes":["spark-0","spark-1"],"dry_run":true}"#,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{rm_prev}");
    assert_eq!(rm_prev["dry_run"], true);
    assert_eq!(rm_prev["action"], "cores_remove");
    assert_eq!(rm_prev["would_free_bytes"], 16384);
    assert_eq!(rm_prev["targets"].as_array().unwrap().len(), 2);

    // 2d. POST /api/cores/gc dry_run: does not invoke flare CLI, reports per-node cache summary.
    let (st, gc_prev) = post_json(
        &r,
        "/api/cores/gc",
        &admin_secret,
        r#"{"prune":true,"downloads":true,"nodes":["spark-0","spark-1"],"dry_run":true}"#,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{gc_prev}");
    assert_eq!(gc_prev["dry_run"], true);
    assert_eq!(gc_prev["action"], "cores_gc");
    assert_eq!(gc_prev["targets"][0]["cached_bytes"], 8192);
    assert_eq!(gc_prev["targets"][1]["unverified_cores"], 1);
    assert!(
        gc_prev["targets"][0]["command"]
            .as_str()
            .unwrap()
            .contains("--prune")
    );

    assert!(
        !exec_marker.exists(),
        "dry_run must NEVER invoke flare models remove/gc"
    );
    let audit_text = std::fs::read_to_string(state_dir.join("audit.jsonl")).unwrap_or_default();
    for forbidden in [
        "model_deleted",
        "core_relocated",
        "cores_removed",
        "cores_gc",
    ] {
        assert!(
            !audit_text.contains(forbidden),
            "dry_run must not write destructive audit event '{forbidden}': {audit_text}"
        );
    }

    drop(held_lease);

    // 3. Safety guards STILL reject on `dry_run: true`:
    // 3a. Existing cold-storage destination rejects with 409.
    std::fs::create_dir_all(cold.join("beta-core")).unwrap();
    let (st, _) = post_json(
        &r,
        "/api/cores/relocate",
        &admin_secret,
        r#"{"dir_name":"beta-core","destination":"cold_storage","dry_run":true}"#,
    )
    .await;
    assert_eq!(st, StatusCode::CONFLICT);
    let _ = std::fs::remove_dir_all(cold.join("beta-core"));

    // 3b. Running group using the model/fleet rejects delete, remove, and gc --prune with 409!
    std::fs::write(&running_flag, "1").unwrap();
    app.invalidate().await;
    let (st, _) = post_json(
        &r,
        "/api/models/delete",
        &admin_secret,
        r#"{"dir_name":"alpha-model","target":"models","dry_run":true}"#,
    )
    .await;
    assert_eq!(st, StatusCode::CONFLICT);
    let (st, _) = post_json(
        &r,
        "/api/cores/remove",
        &admin_secret,
        r#"{"spec":"Qwen3.8@gb10-tp2","dry_run":true}"#,
    )
    .await;
    assert_eq!(st, StatusCode::CONFLICT);
    let (st, _) = post_json(
        &r,
        "/api/cores/gc",
        &admin_secret,
        r#"{"prune":true,"dry_run":true}"#,
    )
    .await;
    assert_eq!(st, StatusCode::CONFLICT);

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn ups_supervise_dispatches_emergency_shutdown_without_waiting_on_slow_unload() {
    use std::os::unix::fs::PermissionsExt;
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

    let dir = std::env::temp_dir().join(format!("chaldea-ups-r1-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let state_dir = dir.join("state");
    std::fs::create_dir_all(&state_dir).unwrap();

    // Mock NUT TCP server reporting `OB DISCHRG` on every poll.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let nut_port = listener.local_addr().unwrap().port();
    let nut_srv = tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            tokio::spawn(async move {
                let (r, mut w) = stream.into_split();
                let mut lines = BufReader::new(r).lines();
                while let Ok(Some(line)) = lines.next_line().await {
                    if line.starts_with("LIST VAR ") {
                        let resp = concat!(
                            "BEGIN LIST VAR cyberpower\n",
                            "VAR cyberpower ups.status \"OB DISCHRG\"\n",
                            "VAR cyberpower battery.charge \"50\"\n",
                            "VAR cyberpower battery.runtime \"180\"\n",
                            "VAR cyberpower ups.load \"40\"\n",
                            "END LIST VAR cyberpower\n"
                        );
                        let _ = w.write_all(resp.as_bytes()).await;
                    } else if line == "LOGOUT" {
                        let _ = w.write_all(b"OK Goodbye\n").await;
                        break;
                    }
                }
            });
        }
    });

    // Fake flare binary whose `orbit stop` blocks for 15 seconds to simulate a slow/wedged stop,
    // writing `stop.done` only after the sleep finishes so the test asserts the ordering invariant
    // directly (`shutdown.dispatched` exists while `stop.done` does NOT yet exist — r-7).
    let fake_flare = dir.join("slow-flare");
    let stop_done_marker = dir.join("stop.done");
    let local_node = crate::sys::hostname_short();
    let flare_script = format!(
        r#"#!/bin/sh
if [ "$1" = "orbit" ] && [ "$2" = "ls" ]; then
  echo '{{"cluster":"sparks","saved":[{{"name":"slow-g","core":"/cores/s.safetensors","state":"running","model":"m","url":"http://127.0.0.1:7777","nodes":["{local_node}"],"gpus":[]}}],"nodes":[{{"name":"{local_node}","reachable":true,"groups":[{{"id":"l1","name":"slow-g","rank":0,"core":"/cores/s.safetensors","gpus":[],"running":true,"exit":null,"uptime_seconds":10,"model":"m"}}]}}]}}'
  exit 0
fi
if [ "$1" = "orbit" ] && [ "$2" = "stop" ]; then
  sleep 15
  echo done > "{stop_done}"
  exit 0
fi
exit 0
"#,
        stop_done = stop_done_marker.display()
    );
    std::fs::write(&fake_flare, flare_script).unwrap();
    let mut perms = std::fs::metadata(&fake_flare).unwrap().permissions();
    perms.set_mode(0o755);
    std::fs::set_permissions(&fake_flare, perms).unwrap();

    // Shutdown marker script (records immediate dispatch without shutting down the test host).
    let sd_marker = dir.join("shutdown.dispatched");
    let sd_cmd = dir.join("fake-shutdown");
    std::fs::write(
        &sd_cmd,
        format!(
            "#!/bin/sh\necho dispatched > \"{}\"\nexit 0\n",
            sd_marker.display()
        ),
    )
    .unwrap();
    let mut sd_perms = std::fs::metadata(&sd_cmd).unwrap().permissions();
    sd_perms.set_mode(0o755);
    std::fs::set_permissions(&sd_cmd, sd_perms).unwrap();

    let mut cfg = Config::default();
    cfg.ups.enabled = true;
    cfg.ups.host = "127.0.0.1".into();
    cfg.ups.port = nut_port;
    cfg.ups.ups_name = "cyberpower".into();
    cfg.ups.poll_interval_seconds = 1;
    cfg.ups.debounce_seconds = 0;
    cfg.ups.unload_on_battery = true;
    cfg.ups.shutdown_after_seconds = 2;
    cfg.ups.low_battery_pct = 0;
    cfg.maintenance.nodes = vec![local_node.clone()];
    cfg.maintenance.shutdown_cmd = vec![sd_cmd.display().to_string()];

    let keys = Keys::open(&state_dir).unwrap();
    let flare = Flare::cli(fake_flare, Some("sparks".into()), Vec::new());
    let app = Arc::new(App::new(
        cfg,
        flare,
        Arc::new(Store::new()),
        keys,
        None,
        state_dir.clone(),
    ));

    let started = Instant::now();
    let sup = tokio::spawn(crate::ups::supervise(app.clone()));

    let mut dispatched_while_stop_blocked = None;
    for _ in 0..80 {
        if sd_marker.exists() {
            dispatched_while_stop_blocked = Some((started.elapsed(), !stop_done_marker.exists()));
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    sup.abort();
    nut_srv.abort();
    let _ = app.control.cancel("test-cleanup");

    let (elapsed, stop_still_in_flight) = dispatched_while_stop_blocked.expect(
        "R-1: UPS emergency shutdown must dispatch while a 15s unload stop is still blocked",
    );
    assert!(
        stop_still_in_flight,
        "r-7: shutdown.dispatched must appear before stop.done (elapsed={elapsed:?})"
    );
    assert!(
        elapsed < Duration::from_secs(10),
        "UPS emergency shutdown took {:?} (must NOT wait for 15s unload stop)",
        elapsed
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn state_directory_and_persisted_state_files_enforce_private_0700_0600_modes() {
    use std::os::unix::fs::PermissionsExt;

    let dir = std::env::temp_dir().join(format!("chaldea-state-perms-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let cfg_dir = dir.join("cfg");
    let state_dir = cfg_dir.join("state");
    std::fs::create_dir_all(&cfg_dir).unwrap();

    let mut keys = Keys::open(&cfg_dir).unwrap();
    let admin = keys
        .create_with_options("admin", KeyScope::Admin, None)
        .unwrap();
    let flare = Flare::cli(
        PathBuf::from(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fake-flare")),
        Some("sparks".into()),
        Vec::new(),
    );
    let cfg = Config {
        pre_start: vec!["true".into()],
        ..Config::default()
    };
    let app = Arc::new(App::new(
        cfg,
        flare,
        Arc::new(Store::new()),
        keys,
        None,
        state_dir.clone(),
    ));
    let r = router(app.clone());

    // Trigger writers for audit.jsonl, quiet-hours.json, last-operation.json, flare-update.json, and uplink.pid.
    app.record_audit("test", json!({"event": "perm_check"}))
        .await;
    let (st, _) = post_json(
        &r,
        "/api/quiet-hours",
        &admin,
        r#"{"enabled":false,"days":["mon"],"start_time":"02:00","end_time":"06:00"}"#,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let (st, _) = post_json(
        &r,
        "/api/flare-update/config",
        &admin,
        r#"{"enabled":true,"core_dir":"~/data/projects/hyperflare-inference","core_repo_url":"https://github.com/NVIDIA/hyperflare-inference.git","core_branch":"main","build_selene":true,"install_agent":true,"update_recipes":true,"recipes_nodes":"all","recipes_dir":"~/data/projects/hyperflare-recipes","recipes_repo_url":"https://github.com/local-inference-lab/hyperflare-recipes.git","recipes_branch":"main","build_timeout_seconds":1800}"#,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    // Exercise the real `control.rs` persistence writer (`last-operation.json`) via `/api/cluster/purge`.
    let (st, _) = post_json(&r, "/api/cluster/purge", &admin, "{}").await;
    assert_eq!(st, StatusCode::ACCEPTED);
    crate::write_pid_file(&state_dir).unwrap();

    // Verify state_dir is 0700 and every persisted state file has zero group/other bits (0600).
    let dir_mode = std::fs::metadata(&state_dir).unwrap().permissions().mode() & 0o777;
    assert_eq!(
        dir_mode & 0o077,
        0,
        "state_dir must be owner-only (0700), got {dir_mode:o}"
    );
    for fname in [
        "audit.jsonl",
        "quiet-hours.json",
        "flare-update.json",
        "last-operation.json",
        "uplink.pid",
    ] {
        let p = state_dir.join(fname);
        let mode = std::fs::metadata(&p).unwrap().permissions().mode() & 0o777;
        assert_eq!(
            mode & 0o077,
            0,
            "{fname} must be owner-only (0600), got {mode:o}"
        );
    }

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn ups_unload_never_preempts_or_clears_emergency_shutdown_fleet_lease() {
    use std::os::unix::fs::PermissionsExt;
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

    let dir = std::env::temp_dir().join(format!("chaldea-ups-r1-lease-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let state_dir = dir.join("state");
    let models_dir = dir.join("models");
    let keep_dir = models_dir.join("keepme");
    std::fs::create_dir_all(&state_dir).unwrap();
    std::fs::create_dir_all(&keep_dir).unwrap();
    std::fs::write(keep_dir.join("weights.bin"), vec![7u8; 4096]).unwrap();

    // Mock NUT reporting `OB DISCHRG` continuously.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let nut_port = listener.local_addr().unwrap().port();
    let nut_srv = tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            tokio::spawn(async move {
                let (r, mut w) = stream.into_split();
                let mut lines = BufReader::new(r).lines();
                while let Ok(Some(line)) = lines.next_line().await {
                    if line.starts_with("LIST VAR ") {
                        let resp = concat!(
                            "BEGIN LIST VAR cyberpower\n",
                            "VAR cyberpower ups.status \"OB DISCHRG\"\n",
                            "VAR cyberpower battery.charge \"50\"\n",
                            "VAR cyberpower battery.runtime \"180\"\n",
                            "VAR cyberpower ups.load \"40\"\n",
                            "END LIST VAR cyberpower\n"
                        );
                        let _ = w.write_all(resp.as_bytes()).await;
                    } else if line == "LOGOUT" {
                        let _ = w.write_all(b"OK Goodbye\n").await;
                        break;
                    }
                }
            });
        }
    });

    // Two groups (`g1` running, `g2` running): `orbit stop` takes 1 s so unload is mid-flight
    // when emergency shutdown dispatches at t=1s, and cannot preempt or clear the shutdown lease.
    let fake_flare = dir.join("fake-flare");
    let local_node = crate::sys::hostname_short();
    let ls_json = serde_json::json!({
        "cluster": "sparks",
        "saved": [
            {"name": "g1", "core": "/cores/a.safetensors", "state": "running", "model": "m1", "url": "http://127.0.0.1:7777", "nodes": [local_node], "gpus": []},
            {"name": "g2", "core": "/cores/b.safetensors", "state": "stopped", "model": "m2", "url": "http://127.0.0.1:7778", "nodes": [local_node], "gpus": []}
        ],
        "nodes": [{
            "name": local_node,
            "reachable": true,
            "groups": [
                {"id": "l1", "name": "g1", "rank": 0, "core": "/cores/a.safetensors", "gpus": [], "running": true, "exit": null, "uptime_seconds": 10, "model": "m1"},
                {"id": "l2", "name": "g2", "rank": 0, "core": "/cores/b.safetensors", "gpus": [], "running": true, "exit": null, "uptime_seconds": 10, "model": "m2"}
            ]
        }]
    });
    let flare_script = format!(
        "#!/bin/sh\nif [ \"$1\" = \"orbit\" ] && [ \"$2\" = \"ls\" ]; then\n  cat <<'EOF'\n{ls_json}\nEOF\n  exit 0\nfi\nif [ \"$1\" = \"orbit\" ] && [ \"$2\" = \"stop\" ]; then\n  sleep 1\n  exit 0\nfi\nexit 0\n"
    );
    std::fs::write(&fake_flare, flare_script).unwrap();
    let mut perms = std::fs::metadata(&fake_flare).unwrap().permissions();
    perms.set_mode(0o755);
    std::fs::set_permissions(&fake_flare, perms).unwrap();

    // Shutdown command stays alive for 3.5 s so we verify FleetLease stays owned by `maintenance`
    // long after the 1 s `orbit stop` finishes and even if `stop_for_ups` is called directly.
    let sd_started = dir.join("shutdown.started");
    let sd_done = dir.join("shutdown.done");
    let sd_cmd = dir.join("slow-shutdown");
    std::fs::write(
        &sd_cmd,
        format!(
            "#!/bin/sh\necho started > \"{}\"\nsleep 3.5\necho done > \"{}\"\nexit 0\n",
            sd_started.display(),
            sd_done.display(),
        ),
    )
    .unwrap();
    let mut sd_perms = std::fs::metadata(&sd_cmd).unwrap().permissions();
    sd_perms.set_mode(0o755);
    std::fs::set_permissions(&sd_cmd, sd_perms).unwrap();

    let mut cfg = Config::default();
    cfg.ups.enabled = true;
    cfg.ups.host = "127.0.0.1".into();
    cfg.ups.port = nut_port;
    cfg.ups.ups_name = "cyberpower".into();
    cfg.ups.poll_interval_seconds = 1;
    cfg.ups.debounce_seconds = 0;
    cfg.ups.unload_on_battery = true;
    cfg.ups.shutdown_after_seconds = 1;
    cfg.ups.low_battery_pct = 0;
    cfg.catalog.models_dir = models_dir.clone();
    cfg.maintenance.nodes = vec![local_node.clone()];
    cfg.maintenance.shutdown_cmd = vec![sd_cmd.display().to_string()];

    let mut keys = Keys::open(&state_dir).unwrap();
    let admin_key = keys
        .create_with_options("admin", KeyScope::Admin, None)
        .unwrap();
    let flare = Flare::cli(fake_flare, Some("sparks".into()), Vec::new());
    let app = Arc::new(App::new(
        cfg,
        flare,
        Arc::new(Store::new()),
        keys,
        None,
        state_dir.clone(),
    ));
    let router = router(app.clone());

    let sup = tokio::spawn(crate::ups::supervise(app.clone()));

    // Wait for emergency shutdown command to start running.
    for _ in 0..80 {
        if sd_started.exists() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(sd_started.exists(), "emergency shutdown must start");

    // Even if a retrying unload stop fires right now, it MUST refuse rather than preempting
    // `maintenance`, and `FleetLease` MUST stay owned by `maintenance` across the 1s stop window.
    let late_stop = crate::control::stop_for_ups(
        &app,
        "g2",
        crate::control::StopDrain {
            force: true,
            drain: false,
            drain_timeout_seconds: None,
        },
    )
    .await;
    assert!(
        late_stop.is_err(),
        "r-1: stop_for_ups must refuse while UPS emergency shutdown holds maintenance lease"
    );

    // Wait past the 1 s `orbit stop` completion while shutdown (3.5 s) is still running.
    for _ in 0..15 {
        if sd_done.exists() {
            break;
        }
        let (st, lease_body) = get_json(&router, "/api/fleet/lease", Some(&admin_key)).await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(
            lease_body["lease"]["owner"], "maintenance",
            "r-1: maintenance lease must remain held throughout shutdown: {lease_body}"
        );
        tokio::time::sleep(Duration::from_millis(120)).await;
    }
    assert!(
        !sd_done.exists(),
        "shutdown should still be running during destructive probe"
    );

    // Destructive model delete MUST be rejected with 409 Conflict and keep `keepme` intact.
    let (del_st, del_body) = post_json(
        &router,
        "/api/models/delete",
        &admin_key,
        r#"{"dir_name":"keepme","confirm":true}"#,
    )
    .await;
    assert_eq!(
        del_st,
        StatusCode::CONFLICT,
        "r-1: models/delete must be refused while emergency shutdown runs: {del_body}"
    );
    assert!(
        keep_dir.exists(),
        "r-1: model directory must remain untouched during emergency shutdown"
    );

    sup.abort();
    nut_srv.abort();
    let _ = app.control.cancel("test-cleanup");
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn models_delete_reports_exact_freed_bytes_past_preview_depth_cap() {
    let dir = std::env::temp_dir().join(format!("chaldea-r2-exact-bytes-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let models_dir = dir.join("models");
    let state_dir = dir.join("state");
    std::fs::create_dir_all(&models_dir).unwrap();
    std::fs::create_dir_all(&state_dir).unwrap();

    // Create a 12-level nested directory with 10,000 bytes at each level (120,000 bytes total).
    // Preview caps at depth 8 (< 120,000 + truncated=true), whereas confirm delete must
    // report the exact 120,000 bytes with truncated=false in both HTTP response and audit.jsonl.
    let mut cur = models_dir.join("deeponly");
    for level in 0..12 {
        std::fs::create_dir_all(&cur).unwrap();
        std::fs::write(cur.join(format!("f{level}.bin")), vec![1u8; 10_000]).unwrap();
        cur = cur.join(format!("d{level}"));
    }

    let mut cfg = Config::default();
    cfg.catalog.models_dir = models_dir.clone();
    let mut keys = Keys::open(&state_dir).unwrap();
    let admin_key = keys
        .create_with_options("admin", KeyScope::Admin, None)
        .unwrap();
    let flare = Flare::cli(
        PathBuf::from(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fake-flare")),
        Some("sparks".into()),
        Vec::new(),
    );
    let app = Arc::new(App::new(
        cfg,
        flare,
        Arc::new(Store::new()),
        keys,
        None,
        state_dir.clone(),
    ));
    let router = router(app.clone());

    let (dry_st, dry_body) = post_json(
        &router,
        "/api/models/delete",
        &admin_key,
        r#"{"dir_name":"deeponly","dry_run":true}"#,
    )
    .await;
    assert_eq!(dry_st, StatusCode::OK, "{dry_body}");
    assert_eq!(dry_body["truncated"], true);
    assert!(
        dry_body["would_free_bytes"].as_u64().unwrap_or(0) < 120_000,
        "preview should be depth-capped lower bound: {dry_body}"
    );

    let (del_st, del_body) = post_json(
        &router,
        "/api/models/delete",
        &admin_key,
        r#"{"dir_name":"deeponly","confirm":true}"#,
    )
    .await;
    assert_eq!(del_st, StatusCode::OK, "{del_body}");
    assert_eq!(
        del_body["freed_bytes"], 120_000,
        "r-2: confirm delete must report exact freed_bytes: {del_body}"
    );
    assert_eq!(del_body["truncated"], false);

    let audit_text = std::fs::read_to_string(state_dir.join("audit.jsonl")).unwrap();
    assert!(
        audit_text.contains("\"freed_bytes\":120000"),
        "r-2: audit.jsonl must record exact freed_bytes: {audit_text}"
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn ups_unload_retries_after_non_shutdown_maintenance_lease_releases() {
    let dir = std::env::temp_dir().join(format!("chaldea-u1-retry-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let state_dir = dir.join("state");
    let flare_state = dir.join("flare-state");
    std::fs::create_dir_all(&state_dir).unwrap();
    std::fs::create_dir_all(&flare_state).unwrap();

    let mut cfg = Config::default();
    cfg.ups.enabled = true;
    cfg.ups.unload_on_battery = true;
    cfg.ups.debounce_seconds = 0;
    cfg.ups.shutdown_after_seconds = 0;
    cfg.ups.low_battery_pct = 0;

    let mut keys = Keys::open(&state_dir).unwrap();
    let admin = keys
        .create_with_options("admin", KeyScope::Admin, None)
        .unwrap();
    let flare = Flare::cli(
        PathBuf::from(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fake-flare")),
        Some("sparks".into()),
        vec![("FAKE_FLARE_STATE".into(), flare_state.display().to_string())],
    );
    let app = Arc::new(App::new(
        cfg,
        flare,
        Arc::new(Store::new()),
        keys,
        None,
        state_dir.clone(),
    ));
    let router = router(app.clone());

    // Start `glm53f` so there is a live GPU workload to unload.
    let (st, _) = post_json(&router, "/api/groups/glm53f/start", &admin, "").await;
    assert_eq!(st, StatusCode::ACCEPTED);
    assert_eq!(finished(&router, &admin).await["state"], "succeeded");

    // Simulate an in-progress OS upgrade holding the `maintenance` lease AND a pending
    // shutdown retry cooldown (not an executing shutdown!).
    let maint_guard = app
        .fleet_lease
        .try_acquire("maintenance", "fleet upgrade")
        .expect("acquire maintenance upgrade lease");
    let t0 = Instant::now();
    app.ups.schedule_shutdown_retry(
        t0 + Duration::from_secs(60),
        "upgrade still running".to_owned(),
    );

    let mut vars = std::collections::BTreeMap::new();
    vars.insert("ups.status".to_owned(), "OB DISCHRG".to_owned());
    vars.insert("battery.charge".to_owned(), "80".to_owned());
    vars.insert("battery.runtime".to_owned(), "900".to_owned());
    vars.insert("ups.load".to_owned(), "40".to_owned());
    let ob = crate::ups::UpsReading::from_vars(&vars);

    // 1. Outage poll while upgrade holds `maintenance`: unload MUST NOT preempt maintenance,
    //    and MUST schedule a retry rather than suppressing unload for the whole outage (u-1).
    let acts = app
        .ups
        .apply_poll(crate::ups::NutPollOutcome::Ok(ob.clone()), t0, 1000);
    assert_eq!(acts.len(), 1);
    for a in acts {
        crate::ups::dispatch_and_wait(&app, a).await;
    }
    assert_eq!(
        app.fleet_lease.current().map(|h| h.owner),
        Some("maintenance"),
        "u-1: unload must not preempt active maintenance upgrade lease"
    );
    let snap1 = app.ups.snapshot();
    assert_eq!(
        snap1["unloaded_for_outage"], false,
        "u-1: deferred unload must clear unloaded_for_outage so it retries: {snap1}"
    );
    assert!(
        snap1["last_event"]
            .as_str()
            .unwrap_or("")
            .contains("retrying"),
        "u-1: deferred unload must report retrying: {snap1}"
    );

    // 2. Release the upgrade lease and advance past the 15 s retry cooldown -> second poll
    //    emits UnloadAndNotify even though `shutdown_retry_after` is still armed, and stops `glm53f`.
    drop(maint_guard);
    let acts_retry = app.ups.apply_poll(
        crate::ups::NutPollOutcome::Ok(ob),
        t0 + Duration::from_secs(20),
        21_000,
    );
    assert!(
        matches!(
            acts_retry.as_slice(),
            [crate::ups::UpsAction::UnloadAndNotify {
                announce: false,
                ..
            }]
        ),
        "u-1: unload must re-trigger once maintenance lease releases: {acts_retry:?}"
    );
    for a in acts_retry {
        crate::ups::dispatch_and_wait(&app, a).await;
    }
    let snap2 = app.ups.snapshot();
    assert_eq!(snap2["unloaded_for_outage"], true, "{snap2}");
    assert_eq!(
        snap2["unloaded_groups"],
        serde_json::json!(["glm53f"]),
        "{snap2}"
    );
    let (_, groups_after) = get_json(&router, "/api/groups", Some(&admin)).await;
    let glm = groups_after["groups"]
        .as_array()
        .unwrap()
        .iter()
        .find(|g| g["name"] == "glm53f")
        .unwrap();
    assert_eq!(glm["state"], "stopped");

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn catalog_local_dirs_and_inventory_report_exact_bytes_past_preview_cap() {
    let dir = std::env::temp_dir().join(format!("chaldea-u2-catalog-bytes-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let models_dir = dir.join("models");
    let cores_dir = dir.join("cores");
    let state_dir = dir.join("state");
    std::fs::create_dir_all(&models_dir).unwrap();
    std::fs::create_dir_all(&cores_dir).unwrap();
    std::fs::create_dir_all(&state_dir).unwrap();

    // Create a visible core directory whose bytes live across 12 nested levels (past preview
    // depth cap 8) inside a `.git` subtree (which fingerprint walker skips). Both
    // `/api/catalog/cores` local_dirs[].bytes and `/api/catalog/inventory` bytes must report
    // the exact 120,000 bytes (u-2).
    let mut cur = cores_dir.join("vis").join(".git");
    for level in 0..12 {
        std::fs::create_dir_all(&cur).unwrap();
        std::fs::write(cur.join(format!("obj{level}.bin")), vec![2u8; 10_000]).unwrap();
        cur = cur.join(format!("d{level}"));
    }

    let mut cfg = Config::default();
    cfg.catalog.models_dir = models_dir.clone();
    cfg.catalog.cores_dir = Some(cores_dir.clone());
    let mut keys = Keys::open(&state_dir).unwrap();
    let admin = keys
        .create_with_options("admin", KeyScope::Admin, None)
        .unwrap();
    let flare = Flare::cli(
        PathBuf::from(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fake-flare")),
        Some("sparks".into()),
        Vec::new(),
    );
    let app = Arc::new(App::new(
        cfg,
        flare,
        Arc::new(Store::new()),
        keys,
        None,
        state_dir.clone(),
    ));
    let router = router(app.clone());

    let (cores_st, cores_body) = get_json(&router, "/api/catalog/cores", Some(&admin)).await;
    assert_eq!(cores_st, StatusCode::OK, "{cores_body}");
    let vis_local = cores_body["local_dirs"]
        .as_array()
        .unwrap()
        .iter()
        .find(|d| d["dir_name"] == "vis")
        .expect("vis listed in local_dirs");
    assert_eq!(
        vis_local["bytes"], 120_000,
        "u-2: local_dirs[].bytes must be exact past preview depth cap: {vis_local}"
    );

    let (inv_st, inv_body) = get_json(&router, "/api/catalog/inventory", Some(&admin)).await;
    assert_eq!(inv_st, StatusCode::OK, "{inv_body}");
    let vis_inv = inv_body["local_cores_dir"]["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|d| d["dir_name"] == "vis")
        .expect("vis listed in inventory local_cores_dir");
    assert_eq!(
        vis_inv["bytes"], 120_000,
        "u-2: inventory bytes must be exact past preview depth cap: {vis_inv}"
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn ups_supervise_populates_metrics_ups_live_and_history_series() {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

    let dir = std::env::temp_dir().join(format!("chaldea-ups-metrics-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let state_dir = dir.join("state");
    std::fs::create_dir_all(&state_dir).unwrap();

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let nut_port = listener.local_addr().unwrap().port();
    let nut_srv = tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            tokio::spawn(async move {
                let (r, mut w) = stream.into_split();
                let mut lines = BufReader::new(r).lines();
                while let Ok(Some(line)) = lines.next_line().await {
                    if line.starts_with("LIST VAR ") {
                        let resp = concat!(
                            "BEGIN LIST VAR cyberpower\n",
                            "VAR cyberpower ups.status \"OL\"\n",
                            "VAR cyberpower ups.model \"CP1500PFCLCDa\"\n",
                            "VAR cyberpower battery.charge \"100\"\n",
                            "VAR cyberpower battery.runtime \"2800\"\n",
                            "VAR cyberpower ups.load \"42\"\n",
                            "VAR cyberpower ups.realpower.nominal \"1000\"\n",
                            "END LIST VAR cyberpower\n"
                        );
                        let _ = w.write_all(resp.as_bytes()).await;
                    } else if line == "LOGOUT" {
                        let _ = w.write_all(b"OK Goodbye\n").await;
                        break;
                    }
                }
            });
        }
    });

    let mut cfg = Config::default();
    cfg.ups.enabled = true;
    cfg.ups.host = "127.0.0.1".into();
    cfg.ups.port = nut_port;
    cfg.ups.ups_name = "cyberpower".into();
    cfg.ups.poll_interval_seconds = 1;

    let mut keys = Keys::open(&state_dir).unwrap();
    let read_key = keys
        .create_with_options("read", KeyScope::Read, None)
        .unwrap();
    let flare = Flare::cli(
        PathBuf::from(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fake-flare")),
        Some("sparks".into()),
        Vec::new(),
    );
    let app = Arc::new(App::new(
        cfg,
        flare,
        Arc::new(Store::new()),
        keys,
        None,
        state_dir.clone(),
    ));
    let router = router(app.clone());

    let sup = tokio::spawn(crate::ups::supervise(app.clone()));
    let mut metrics_body = Value::Null;
    for _ in 0..40 {
        let (st, body) = get_json(&router, "/api/metrics?window=300", Some(&read_key)).await;
        assert_eq!(st, StatusCode::OK);
        if body
            .pointer("/ups/series/at")
            .and_then(Value::as_array)
            .is_some_and(|a| !a.is_empty())
        {
            metrics_body = body;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    sup.abort();
    nut_srv.abort();

    assert_eq!(
        metrics_body["ups"]["live"]["model"], "CP1500PFCLCDa",
        "{metrics_body}"
    );
    assert_eq!(metrics_body["ups"]["live"]["load_pct"], 42);
    assert_eq!(metrics_body["ups"]["live"]["estimated_load_w"], 420.0);
    assert_eq!(metrics_body["ups"]["series"]["load_w"][0], 420.0);
    assert_eq!(metrics_body["ups"]["series"]["load_pct"][0], 42);
    assert_eq!(metrics_body["ups"]["series"]["on_battery"][0], false);

    // R3 / N12: Live SSE `/api/metrics/stream` emits the identical `ups: { live }` envelope on its
    // initial `event: sample` frame (without `series`), so no client needs shape sniffing.
    let sse_resp = router
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/metrics/stream")
                .header(header::AUTHORIZATION, format!("Bearer {read_key}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(sse_resp.status(), StatusCode::OK);
    let mut sse_body = sse_resp.into_body();
    let frame = tokio::time::timeout(Duration::from_secs(2), sse_body.frame())
        .await
        .expect("initial SSE frame arrives promptly")
        .expect("stream yields frame")
        .expect("frame ok")
        .into_data()
        .unwrap();
    let frame_text = String::from_utf8(frame.to_vec()).unwrap();
    let data_line = frame_text
        .lines()
        .find_map(|l| l.strip_prefix("data: "))
        .expect("SSE sample data line");
    let sse_json: Value = serde_json::from_str(data_line).unwrap();
    assert_eq!(sse_json["ups"]["live"]["estimated_load_w"], 420.0);
    assert_eq!(sse_json["ups"]["live"]["connection_state"], "ok");
    assert!(sse_json["ups"].get("series").is_none());

    let _ = std::fs::remove_dir_all(&dir);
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

#[tokio::test(flavor = "multi_thread")]
async fn phase35_start_only_service_does_not_block_maintenance_and_relocate_returns_202_job() {
    let dir = std::env::temp_dir().join(format!("chaldea-phase35-reg-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let cores_dir = dir.join("cores");
    let cold_dir = dir.join("cold");
    std::fs::create_dir_all(cores_dir.join("demo-core")).unwrap();
    std::fs::write(cores_dir.join("demo-core/weights.bin"), b"weights").unwrap();
    std::fs::create_dir_all(&cold_dir).unwrap();

    let svc_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let svc_addr = svc_listener.local_addr().unwrap();
    let svc_router = axum::Router::new().route(
        "/health",
        axum::routing::get(|| async { (StatusCode::OK, "ok") }),
    );
    let svc_srv = tokio::spawn(async move {
        let _ = axum::serve(svc_listener, svc_router).await;
    });

    let mut cfg = Config {
        flare: PathBuf::from(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fake-flare")),
        orbit_backend: crate::config::OrbitBackend::Cli,
        ..Config::default()
    };
    cfg.ups.enabled = false;
    cfg.catalog.cores_dir = Some(cores_dir.clone());
    cfg.catalog.models_dir = cold_dir.clone();
    cfg.services = vec![ServiceConfig {
        id: "start-only-svc".into(),
        name: Some("Start Only".into()),
        kind: crate::config::ServiceKind::Http,
        driver: crate::config::ServiceDriver::Command,
        node: Some("localhost".into()),
        url: format!("http://{svc_addr}"),
        health_path: Some("/health".into()),
        start: vec!["true".into()],
        stop: vec![],
        ..ServiceConfig::default()
    }];

    let flare = Flare::cli(
        cfg.flare.clone(),
        Some("sparks".into()),
        vec![(
            "FAKE_FLARE_STATE".into(),
            dir.join("cluster").display().to_string(),
        )],
    );
    std::fs::create_dir_all(dir.join("cluster")).unwrap();
    let mut keys = Keys::open(&dir).unwrap();
    let admin_key = keys.create("admin").unwrap();
    let app = Arc::new(App::new(
        cfg,
        flare,
        Arc::new(Store::new()),
        keys,
        None,
        dir.join("state"),
    ));

    // Probe the start-only command service so its status is `ready`.
    let svc = app.services.list_configs().into_iter().next().unwrap();
    let st = crate::services::probe_once(&svc, &std::collections::HashMap::new()).await;
    assert_eq!(st.state, "ready");
    app.services.set_status(st);

    // 1. Unified workload walker classifies start-only service as unmanageable, NOT stoppable,
    //    so maintenance idle check succeeds rather than telling the operator to stop it.
    let cached = crate::workload::snapshot_cached(&app);
    assert!(cached.stoppable_services.is_empty());
    assert_eq!(cached.unmanageable_services, vec!["start-only-svc"]);
    assert!(
        crate::maint::check_cluster_idle(&app, false, "running OS/firmware maintenance").is_ok()
    );

    // 2. POST /api/cores/relocate (dry_run: false) returns 202 Accepted with an async DownloadJob.
    let r = super::router(app.clone());
    let (status, body) = post_json(
        &r,
        "/api/cores/relocate",
        &admin_key,
        r#"{"dir_name":"demo-core","destination":"cold_storage","delete_source":true,"dry_run":false}"#,
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    assert_eq!(body["ok"], true);
    assert_eq!(body["job"]["mode"], "relocate");
    let job_id = body["job"]["id"].as_u64().unwrap();
    for _ in 0..100 {
        let (cur, _) = app.catalog.download_snapshot();
        if let Some(j) = cur
            && j.id == job_id
            && j.state != crate::catalog::DownloadState::Running
        {
            assert_eq!(j.state, crate::catalog::DownloadState::Succeeded, "{j:?}");
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(app.fleet_lease.current().is_none());
    assert!(!cores_dir.join("demo-core").exists());
    assert_eq!(
        std::fs::read(cold_dir.join("demo-core/weights.bin")).unwrap(),
        b"weights"
    );

    svc_srv.abort();
    let _ = std::fs::remove_dir_all(&dir);
}
