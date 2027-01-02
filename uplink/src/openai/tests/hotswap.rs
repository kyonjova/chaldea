use super::*;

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
            agent: None,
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
            agent: None,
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
                agent: None,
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
            agent: None,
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
            agent: None,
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
                agent: None,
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
            agent: None,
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
    crate::openai::hotswap::finalize_late_hotswap(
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
            agent: None,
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

#[cfg(unix)]
fn write_wake_fake_flare(
    dir: &std::path::Path,
    group: &str,
    model: &str,
    url: &str,
    wake_delay_s: &str,
) -> (std::path::PathBuf, std::path::PathBuf, std::path::PathBuf) {
    use std::os::unix::fs::PermissionsExt;

    let marker = dir.join("sleeping");
    let count_file = dir.join("wake-count");
    std::fs::write(&marker, "2\n").unwrap();
    std::fs::write(&count_file, "0").unwrap();
    let script_path = dir.join("fake-flare-wake");
    let script = format!(
        r#"#!/bin/sh
set -eu
case "$1 $2" in
  "orbit ls")
    if [ -f "{marker}" ]; then sleeping=true; level=2; else sleeping=false; level=null; fi
    printf '{{"cluster":"sparks","saved":[{{"name":"{group}","core":"/cores/{group}","state":"running","model":"{model}","url":"{url}","nodes":["spark-0"]}}],"nodes":[{{"name":"spark-0","reachable":true,"error":null,"groups":[{{"id":"launch-1","name":"{group}","rank":0,"running":true,"sleeping":%s,"sleep_level":%s,"exit":null,"uptime_seconds":60,"model":"{model}"}}]}}]}}\n' "$sleeping" "$level"
    ;;
  "orbit wake")
    sleep {wake_delay_s}
    n=$(cat "{count_file}" 2>/dev/null || echo 0)
    echo $((n + 1)) > "{count_file}"
    rm -f "{marker}"
    echo "group launch-1 awake" >&2
    ;;
  "orbit metrics")
    if [ -f "{marker}" ]; then sleeping=true; level=2; else sleeping=false; level=null; fi
    printf '{{"cluster":"sparks","at":1796785900000,"nodes":[{{"name":"spark-0","reachable":true,"error":null,"gpus":[],"groups":[{{"id":"launch-1","name":"{group}","rank":0,"running":true,"sleeping":%s,"sleep_level":%s,"exit":null,"uptime_seconds":60,"metrics_at":1796785900000,"metrics":{{"active":0,"pending":0,"completed":10}},"model":"{model}"}}]}}]}}\n' "$sleeping" "$level"
    ;;
  *)
    echo "unexpected args: $*" >&2
    exit 1
    ;;
esac
"#,
        marker = marker.display(),
        count_file = count_file.display(),
        group = group,
        model = model,
        url = url,
        wake_delay_s = wake_delay_s,
    );
    std::fs::write(&script_path, script).unwrap();
    let mut perms = std::fs::metadata(&script_path).unwrap().permissions();
    perms.set_mode(0o755);
    std::fs::set_permissions(&script_path, perms).unwrap();
    (script_path, marker, count_file)
}

fn seed_sleeping_group(
    store: &Store,
    group: &str,
    launch: &str,
    model: &str,
    url: &str,
    sleeping: bool,
    active: u64,
) {
    let mut sg = make_sample_group(group, launch, model, active, 0);
    sg.sleeping = sleeping;
    sg.sleep_level = sleeping.then_some(2);
    let sample = Sample {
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
    };
    store.ingest(&sample);
    store.set_group_detail(
        group,
        launch,
        FlareDetail {
            url: url.into(),
            sleeping,
            model: ModelMetadata {
                id: model.into(),
                max_model_len: Some(131_072),
                ..ModelMetadata::default()
            },
            ..FlareDetail::default()
        },
    );
}

#[cfg(unix)]
#[tokio::test]
async fn wake_sleeping_groups_opt_in_coalesces_callers_and_skips_tokenize() {
    use tokio::net::TcpListener;

    let upstream_hits = Arc::new(AtomicU64::new(0));
    let hits_chat = upstream_hits.clone();
    let hits_tok = upstream_hits.clone();
    let hits_resp = upstream_hits.clone();
    let mock = Router::new()
        .route(
            "/v1/chat/completions",
            post(move || {
                let hits = hits_chat.clone();
                async move {
                    hits.fetch_add(1, Ordering::Relaxed);
                    (
                        StatusCode::OK,
                        [(header::CONTENT_TYPE, "application/json")],
                        r#"{"id":"cmpl-1","object":"chat.completion","choices":[]}"#,
                    )
                }
            }),
        )
        .route(
            "/v1/responses",
            post(move || {
                let hits = hits_resp.clone();
                async move {
                    hits.fetch_add(1, Ordering::Relaxed);
                    (
                        StatusCode::OK,
                        [(header::CONTENT_TYPE, "application/json")],
                        r#"{"id":"resp_wake_1","object":"response","status":"completed"}"#,
                    )
                }
            }),
        )
        .route(
            "/tokenize",
            post(move || {
                let hits = hits_tok.clone();
                async move {
                    hits.fetch_add(1, Ordering::Relaxed);
                    (
                        StatusCode::OK,
                        [(header::CONTENT_TYPE, "application/json")],
                        r#"{"count":3,"tokens":[1,2,3]}"#,
                    )
                }
            }),
        );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let url = format!("http://{addr}");
    let srv = tokio::spawn(async move {
        let _ = axum::serve(listener, mock).await;
    });

    // 1. Default `wake_sleeping_groups = false` passes straight through without calling wake.
    let dir_off = std::env::temp_dir().join(format!("chaldea-wake-off-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir_off);
    std::fs::create_dir_all(dir_off.join("state")).unwrap();
    let (flare_off, _marker_off, count_off) =
        write_wake_fake_flare(&dir_off, "sleepy", "Model-S", &url, "0.05");
    let cfg_off = Config {
        flare: flare_off,
        openai: OpenAiRouterConfig {
            enabled: true,
            require_auth: false,
            hotswap: OpenAiHotswapConfig {
                wake_sleeping_groups: false,
                ..OpenAiHotswapConfig::default()
            },
            ..OpenAiRouterConfig::default()
        },
        ..Config::default()
    };
    let app_off = Arc::new(App::new(
        cfg_off.clone(),
        Flare::cli(cfg_off.flare.clone(), None, Vec::new()),
        Arc::new(Store::new()),
        Keys::open(&dir_off).unwrap(),
        None,
        dir_off.join("state"),
    ));
    seed_sleeping_group(
        &app_off.store,
        "sleepy",
        "launch-1",
        "Model-S",
        &url,
        true,
        0,
    );
    let r_off = router(app_off.clone());
    let resp_off = r_off
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/chat/completions")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    r#"{"model":"Model-S","messages":[{"role":"user","content":"hi"}]}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp_off.status(), StatusCode::OK);
    assert_eq!(std::fs::read_to_string(&count_off).unwrap().trim(), "0");
    assert_eq!(app_off.openai.hotswap_counters().wakes_succeeded, 0);
    let _ = std::fs::remove_dir_all(&dir_off);

    // 2. `wake_sleeping_groups = true`: /tokenize does NOT wake; 3 concurrent chat callers
    //    coalesce onto ONE `flare orbit wake` invocation and all succeed.
    let dir_on = std::env::temp_dir().join(format!("chaldea-wake-on-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir_on);
    std::fs::create_dir_all(dir_on.join("state")).unwrap();
    let (flare_on, _marker_on, count_on) =
        write_wake_fake_flare(&dir_on, "sleepy", "Model-S", &url, "0.2");
    let cfg_on = Config {
        flare: flare_on,
        openai: OpenAiRouterConfig {
            enabled: true,
            require_auth: false,
            hotswap: OpenAiHotswapConfig {
                wake_sleeping_groups: true,
                max_waiters: 4,
                ..OpenAiHotswapConfig::default()
            },
            ..OpenAiRouterConfig::default()
        },
        ..Config::default()
    };
    let app_on = Arc::new(App::new(
        cfg_on.clone(),
        Flare::cli(cfg_on.flare.clone(), None, Vec::new()),
        Arc::new(Store::new()),
        Keys::open(&dir_on).unwrap(),
        None,
        dir_on.join("state"),
    ));
    seed_sleeping_group(
        &app_on.store,
        "sleepy",
        "launch-1",
        "Model-S",
        &url,
        true,
        0,
    );
    let r_on = router(app_on.clone());

    // /tokenize must NOT trigger wake even when wake_sleeping_groups = true.
    let tok_resp = r_on
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/tokenize")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(r#"{"model":"Model-S","prompt":"hello"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(tok_resp.status(), StatusCode::OK);
    assert_eq!(std::fs::read_to_string(&count_on).unwrap().trim(), "0");
    assert_eq!(app_on.openai.hotswap_counters().wakes_succeeded, 0);

    // Fire 3 concurrent chat requests against the sleeping group.
    let futs = (0..3).map(|_| {
        let router = r_on.clone();
        async move {
            router
                .oneshot(
                    Request::builder()
                        .method(Method::POST)
                        .uri("/v1/chat/completions")
                        .header(header::CONTENT_TYPE, "application/json")
                        .body(Body::from(
                            r#"{"model":"Model-S","messages":[{"role":"user","content":"wake"}]}"#,
                        ))
                        .unwrap(),
                )
                .await
                .unwrap()
        }
    });
    let resps = futures_util::future::join_all(futs).await;
    for resp in resps {
        assert_eq!(resp.status(), StatusCode::OK);
    }
    assert_eq!(
        std::fs::read_to_string(&count_on).unwrap().trim(),
        "1",
        "concurrent callers must coalesce onto a single flare orbit wake"
    );
    let hc = app_on.openai.hotswap_counters();
    assert_eq!(hc.wakes_succeeded, 1);
    assert_eq!(hc.wakes_coalesced, 2);
    assert_eq!(hc.wakes_failed, 0);

    let snap = app_on.openai.snapshot(&app_on);
    assert_eq!(snap["hotswap"]["wake_sleeping_groups"], true);
    assert_eq!(snap["hotswap"]["counters"]["wakes_succeeded"], 1);
    assert_eq!(snap["hotswap"]["counters"]["wakes_coalesced"], 2);
    assert_eq!(snap["hotswap"]["counters"]["wakes_failed"], 0);

    // 3. Re-sleep the group and verify POST /v1/responses also wakes before routing.
    std::fs::write(&_marker_on, "2\n").unwrap();
    seed_sleeping_group(
        &app_on.store,
        "sleepy",
        "launch-1",
        "Model-S",
        &url,
        true,
        0,
    );
    let resp_wake = r_on
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/responses")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    r#"{"model":"Model-S","input":"wake via responses"}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp_wake.status(), StatusCode::OK);
    assert_eq!(app_on.openai.hotswap_counters().wakes_succeeded, 2);

    srv.abort();
    let _ = std::fs::remove_dir_all(&dir_on);
}

#[cfg(unix)]
#[tokio::test]
async fn wake_prefers_awake_replica_and_enforces_quiet_hours_ups_lease_and_max_waiters() {
    use tokio::net::TcpListener;

    // 1. Awake-replica preference: even when sleeping replica has load=0 and awake replica has load=5,
    //    routing selects the awake replica without waking the sleeping peer.
    let hits_awake = Arc::new(AtomicU64::new(0));
    let hits_sleep = Arc::new(AtomicU64::new(0));
    let ha = hits_awake.clone();
    let hs = hits_sleep.clone();
    let l_awake = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr_awake = l_awake.local_addr().unwrap();
    let srv_awake = tokio::spawn(async move {
        let _ = axum::serve(
            l_awake,
            Router::new().route(
                "/v1/chat/completions",
                post(move || {
                    let h = ha.clone();
                    async move {
                        h.fetch_add(1, Ordering::Relaxed);
                        (
                            StatusCode::OK,
                            [(header::CONTENT_TYPE, "application/json")],
                            r#"{"id":"awake","choices":[]}"#,
                        )
                    }
                }),
            ),
        )
        .await;
    });
    let l_sleep = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr_sleep = l_sleep.local_addr().unwrap();
    let srv_sleep = tokio::spawn(async move {
        let _ = axum::serve(
            l_sleep,
            Router::new().route(
                "/v1/chat/completions",
                post(move || {
                    let h = hs.clone();
                    async move {
                        h.fetch_add(1, Ordering::Relaxed);
                        (
                            StatusCode::OK,
                            [(header::CONTENT_TYPE, "application/json")],
                            r#"{"id":"sleep","choices":[]}"#,
                        )
                    }
                }),
            ),
        )
        .await;
    });

    let dir = std::env::temp_dir().join(format!("chaldea-wake-guards-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(dir.join("state")).unwrap();
    let url_sleep = format!("http://{addr_sleep}");
    let url_awake = format!("http://{addr_awake}");
    let (flare_bin, _marker, count_file) =
        write_wake_fake_flare(&dir, "rep-sleep", "Model-Rep", &url_sleep, "0.3");

    let cfg = Config {
        flare: flare_bin.clone(),
        openai: OpenAiRouterConfig {
            enabled: true,
            require_auth: false,
            hotswap: OpenAiHotswapConfig {
                wake_sleeping_groups: true,
                max_waiters: 1,
                ..OpenAiHotswapConfig::default()
            },
            ..OpenAiRouterConfig::default()
        },
        ups: crate::ups::UpsConfig {
            enabled: true,
            ..crate::ups::UpsConfig::default()
        },
        ..Config::default()
    };
    let app = Arc::new(App::new(
        cfg.clone(),
        Flare::cli(cfg.flare.clone(), None, Vec::new()),
        Arc::new(Store::new()),
        Keys::open(&dir).unwrap(),
        None,
        dir.join("state"),
    ));

    let mut sg_sleep = make_sample_group("rep-sleep", "launch-1", "Model-Rep", 0, 0);
    sg_sleep.sleeping = true;
    sg_sleep.sleep_level = Some(2);
    let sg_awake = make_sample_group("rep-awake", "la-1", "Model-Rep", 5, 0);
    app.store.ingest(&Sample {
        cluster: "sparks".into(),
        at: 1_796_785_600_000,
        nodes: vec![
            SampleNode {
                name: "spark-0".into(),
                reachable: true,
                error: None,
                gpus: vec![],
                groups: vec![sg_sleep],
                agent: None,
            },
            SampleNode {
                name: "spark-1".into(),
                reachable: true,
                error: None,
                gpus: vec![],
                groups: vec![sg_awake],
                agent: None,
            },
        ],
    });
    app.store.set_group_detail(
        "rep-sleep",
        "launch-1",
        FlareDetail {
            url: url_sleep.clone(),
            sleeping: true,
            model: ModelMetadata {
                id: "Model-Rep".into(),
                ..ModelMetadata::default()
            },
            ..FlareDetail::default()
        },
    );
    app.store.set_group_detail(
        "rep-awake",
        "la-1",
        FlareDetail {
            url: url_awake.clone(),
            sleeping: false,
            model: ModelMetadata {
                id: "Model-Rep".into(),
                ..ModelMetadata::default()
            },
            ..FlareDetail::default()
        },
    );

    let r = router(app.clone());
    let pref = r
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/chat/completions")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    r#"{"model":"Model-Rep","messages":[{"role":"user","content":"hi"}]}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(pref.status(), StatusCode::OK);
    assert_eq!(pref.headers().get("x-chaldea-group").unwrap(), "rep-awake");
    assert_eq!(hits_awake.load(Ordering::Relaxed), 1);
    assert_eq!(hits_sleep.load(Ordering::Relaxed), 0);
    assert_eq!(app.openai.hotswap_counters().wakes_succeeded, 0);

    // Remove the awake replica on spark-1 so subsequent requests target sleeping `rep-sleep`.
    let mut sg_sleep_only = make_sample_group("rep-sleep", "launch-1", "Model-Rep", 0, 0);
    sg_sleep_only.sleeping = true;
    sg_sleep_only.sleep_level = Some(2);
    app.store.ingest(&Sample {
        cluster: "sparks".into(),
        at: 1_796_785_700_000,
        nodes: vec![
            SampleNode {
                name: "spark-0".into(),
                reachable: true,
                error: None,
                gpus: vec![],
                groups: vec![sg_sleep_only],
                agent: None,
            },
            SampleNode {
                name: "spark-1".into(),
                reachable: true,
                error: None,
                gpus: vec![],
                groups: vec![],
                agent: None,
            },
        ],
    });
    app.store.set_group_detail(
        "rep-sleep",
        "launch-1",
        FlareDetail {
            url: url_sleep.clone(),
            sleeping: true,
            model: ModelMetadata {
                id: "Model-Rep".into(),
                ..ModelMetadata::default()
            },
            ..FlareDetail::default()
        },
    );

    // 2. UPS outage guard -> 503 hotswap_ups_outage (Retry-After: 60).
    let mut ob_vars = BTreeMap::new();
    ob_vars.insert("ups.status".into(), "OB DISCHRG".into());
    app.ups
        .set_reading_for_test(crate::ups::UpsReading::from_vars(&ob_vars));
    let ups_resp = r
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/chat/completions")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    r#"{"model":"Model-Rep","messages":[{"role":"user","content":"ups"}]}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ups_resp.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(ups_resp.headers().get(header::RETRY_AFTER).unwrap(), "60");
    let ups_json: Value =
        serde_json::from_slice(&ups_resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(ups_json["error"]["code"], "hotswap_ups_outage");

    // Restore mains power.
    let mut ol_vars = BTreeMap::new();
    ol_vars.insert("ups.status".into(), "OL".into());
    app.ups
        .set_reading_for_test(crate::ups::UpsReading::from_vars(&ol_vars));

    // 3. FleetLease held -> 503 hotswap_busy.
    let lease = app.fleet_lease.try_acquire("test", "maintenance").unwrap();
    let busy_resp = r
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/chat/completions")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    r#"{"model":"Model-Rep","messages":[{"role":"user","content":"busy"}]}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(busy_resp.status(), StatusCode::SERVICE_UNAVAILABLE);
    let busy_json: Value =
        serde_json::from_slice(&busy_resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(busy_json["error"]["code"], "hotswap_busy");
    drop(lease);

    // 4. `max_waiters = 1`: 3 concurrent callers -> leader + 1 waiter succeed, 3rd gets 503 hotswap_queue_full (Retry-After: 5).
    let futs = (0..3).map(|_| {
        let router = r.clone();
        async move {
            let resp = router
                .oneshot(
                    Request::builder()
                        .method(Method::POST)
                        .uri("/v1/chat/completions")
                        .header(header::CONTENT_TYPE, "application/json")
                        .body(Body::from(
                            r#"{"model":"Model-Rep","messages":[{"role":"user","content":"queue"}]}"#,
                        ))
                        .unwrap(),
                )
                .await
                .unwrap();
            let status = resp.status();
            let retry_after = resp
                .headers()
                .get(header::RETRY_AFTER)
                .and_then(|v| v.to_str().ok())
                .map(str::to_owned);
            let body: Value =
                serde_json::from_slice(&resp.into_body().collect().await.unwrap().to_bytes())
                    .unwrap();
            (status, retry_after, body)
        }
    });
    let results = futures_util::future::join_all(futs).await;
    let ok_count = results
        .iter()
        .filter(|(s, _, _)| *s == StatusCode::OK)
        .count();
    let full: Vec<_> = results
        .iter()
        .filter(|(s, _, b)| {
            *s == StatusCode::SERVICE_UNAVAILABLE && b["error"]["code"] == "hotswap_queue_full"
        })
        .collect();
    assert_eq!(ok_count, 2, "leader + 1 waiter must succeed: {results:?}");
    assert_eq!(
        full.len(),
        1,
        "3rd caller must get hotswap_queue_full: {results:?}"
    );
    assert_eq!(full[0].1.as_deref(), Some("5"));
    assert_eq!(std::fs::read_to_string(&count_file).unwrap().trim(), "1");

    // 5. Quiet Hours guard -> 503 hotswap_quiet_hours (Retry-After: 60).
    let dir_qh = std::env::temp_dir().join(format!("chaldea-wake-qh-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir_qh);
    std::fs::create_dir_all(dir_qh.join("state")).unwrap();
    let now_min = crate::quiet_hours::local_clock_now().minutes_since_midnight();
    let start_min = (now_min + 1440 - 60) % 1440;
    let end_min = (now_min + 60) % 1440;
    let cfg_qh = Config {
        flare: flare_bin,
        openai: OpenAiRouterConfig {
            enabled: true,
            require_auth: false,
            hotswap: OpenAiHotswapConfig {
                wake_sleeping_groups: true,
                ..OpenAiHotswapConfig::default()
            },
            ..OpenAiRouterConfig::default()
        },
        quiet_hours: crate::quiet_hours::QuietHoursConfig {
            enabled: true,
            start_time: format!("{:02}:{:02}", start_min / 60, start_min % 60),
            end_time: format!("{:02}:{:02}", end_min / 60, end_min % 60),
            ..crate::quiet_hours::QuietHoursConfig::default()
        },
        ..Config::default()
    };
    let app_qh = Arc::new(App::new(
        cfg_qh.clone(),
        Flare::cli(cfg_qh.flare.clone(), None, Vec::new()),
        Arc::new(Store::new()),
        Keys::open(&dir_qh).unwrap(),
        None,
        dir_qh.join("state"),
    ));
    seed_sleeping_group(
        &app_qh.store,
        "rep-sleep",
        "launch-1",
        "Model-Rep",
        &url_sleep,
        true,
        0,
    );
    let r_qh = router(app_qh.clone());
    let qh_resp = r_qh
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/chat/completions")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    r#"{"model":"Model-Rep","messages":[{"role":"user","content":"qh"}]}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(qh_resp.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(qh_resp.headers().get(header::RETRY_AFTER).unwrap(), "60");
    let qh_json: Value =
        serde_json::from_slice(&qh_resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(qh_json["error"]["code"], "hotswap_quiet_hours");

    srv_awake.abort();
    srv_sleep.abort();
    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_dir_all(&dir_qh);
}

#[cfg(unix)]
#[tokio::test]
async fn wake_pins_freshly_woken_replica_across_two_sleeping_siblings() {
    use std::os::unix::fs::PermissionsExt;
    use tokio::net::TcpListener;

    let hits_a = Arc::new(AtomicU64::new(0));
    let hits_b = Arc::new(AtomicU64::new(0));
    let spawn_replica = |tag: &'static str, hits: Arc<AtomicU64>| async move {
        let h_chat = hits.clone();
        let h_resp = hits.clone();
        let app = Router::new()
            .route(
                "/v1/chat/completions",
                post(move || {
                    let h = h_chat.clone();
                    async move {
                        h.fetch_add(1, Ordering::Relaxed);
                        (
                            StatusCode::OK,
                            [(header::CONTENT_TYPE, "application/json")],
                            format!(r#"{{"id":"cmpl-{tag}","replica":"{tag}","choices":[]}}"#),
                        )
                    }
                }),
            )
            .route(
                "/v1/responses",
                post(move || {
                    let h = h_resp.clone();
                    async move {
                        h.fetch_add(1, Ordering::Relaxed);
                        (
                            StatusCode::OK,
                            [(header::CONTENT_TYPE, "application/json")],
                            format!(
                                r#"{{"id":"resp_{tag}_1","object":"response","replica":"{tag}"}}"#
                            ),
                        )
                    }
                }),
            );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        (format!("http://{addr}"), handle)
    };
    let (url_a, srv_a) = spawn_replica("rep-a", hits_a.clone()).await;
    let (url_b, srv_b) = spawn_replica("rep-b", hits_b.clone()).await;

    let dir = std::env::temp_dir().join(format!(
        "chaldea-wake-two-sleep-{}-{}",
        std::process::id(),
        NEXT_TEST_DIR.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(dir.join("state")).unwrap();

    let marker_a = dir.join("sleep-a");
    let marker_b = dir.join("sleep-b");
    let wake_log = dir.join("woken.log");
    std::fs::write(&marker_a, "2\n").unwrap();
    std::fs::write(&marker_b, "2\n").unwrap();
    std::fs::write(&wake_log, "").unwrap();
    let flare_bin = dir.join("fake-flare-two-sleep");
    let script = format!(
        r#"#!/bin/sh
set -eu
case "$1 $2" in
  "orbit ls")
    if [ -f "{marker_a}" ]; then sa=true; la=2; else sa=false; la=null; fi
    if [ -f "{marker_b}" ]; then sb=true; lb=2; else sb=false; lb=null; fi
    printf '{{"cluster":"sparks","saved":[{{"name":"rep-a","core":"/cores/m","state":"running","model":"Model-Twin","url":"{url_a}","nodes":["spark-0"]}},{{"name":"rep-b","core":"/cores/m","state":"running","model":"Model-Twin","url":"{url_b}","nodes":["spark-1"]}}],"nodes":[{{"name":"spark-0","reachable":true,"error":null,"groups":[{{"id":"la-1","name":"rep-a","rank":0,"running":true,"sleeping":%s,"sleep_level":%s,"exit":null,"uptime_seconds":60,"model":"Model-Twin"}}]}},{{"name":"spark-1","reachable":true,"error":null,"groups":[{{"id":"lb-1","name":"rep-b","rank":0,"running":true,"sleeping":%s,"sleep_level":%s,"exit":null,"uptime_seconds":60,"model":"Model-Twin"}}]}}]}}\n' "$sa" "$la" "$sb" "$lb"
    ;;
  "orbit wake")
    grp="$3"
    echo "$grp" >> "{wake_log}"
    if [ "$grp" = "rep-a" ]; then rm -f "{marker_a}"; fi
    if [ "$grp" = "rep-b" ]; then rm -f "{marker_b}"; fi
    echo "group $grp awake" >&2
    ;;
  *)
    echo "unexpected args: $*" >&2
    exit 1
    ;;
esac
"#,
        marker_a = marker_a.display(),
        marker_b = marker_b.display(),
        wake_log = wake_log.display(),
        url_a = url_a,
        url_b = url_b,
    );
    std::fs::write(&flare_bin, script).unwrap();
    let mut perms = std::fs::metadata(&flare_bin).unwrap().permissions();
    perms.set_mode(0o755);
    std::fs::set_permissions(&flare_bin, perms).unwrap();

    let cfg = Config {
        flare: flare_bin,
        openai: OpenAiRouterConfig {
            enabled: true,
            require_auth: false,
            hotswap: OpenAiHotswapConfig {
                wake_sleeping_groups: true,
                ..OpenAiHotswapConfig::default()
            },
            ..OpenAiRouterConfig::default()
        },
        ..Config::default()
    };
    let app = Arc::new(App::new(
        cfg.clone(),
        Flare::cli(cfg.flare.clone(), None, Vec::new()),
        Arc::new(Store::new()),
        Keys::open(&dir).unwrap(),
        None,
        dir.join("state"),
    ));

    let seed_both_sleeping = |store: &Store| {
        let mut sg_a = make_sample_group("rep-a", "la-1", "Model-Twin", 0, 0);
        sg_a.sleeping = true;
        sg_a.sleep_level = Some(2);
        let mut sg_b = make_sample_group("rep-b", "lb-1", "Model-Twin", 0, 0);
        sg_b.sleeping = true;
        sg_b.sleep_level = Some(2);
        store.ingest(&Sample {
            cluster: "sparks".into(),
            at: 1_796_785_600_000,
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
        store.set_group_detail(
            "rep-a",
            "la-1",
            FlareDetail {
                url: url_a.clone(),
                sleeping: true,
                model: ModelMetadata {
                    id: "Model-Twin".into(),
                    ..ModelMetadata::default()
                },
                ..FlareDetail::default()
            },
        );
        store.set_group_detail(
            "rep-b",
            "lb-1",
            FlareDetail {
                url: url_b.clone(),
                sleeping: true,
                model: ModelMetadata {
                    id: "Model-Twin".into(),
                    ..ModelMetadata::default()
                },
                ..FlareDetail::default()
            },
        );
    };

    // 1. POST /v1/chat/completions with rr_counter = 0 selects rep-a, wakes rep-a, and MUST
    //    route strictly to freshly woken rep-a (never rotating to still-sleeping rep-b).
    seed_both_sleeping(&app.store);
    app.openai.rr_counter.store(0, Ordering::Relaxed);
    let r = router(app.clone());
    let chat_resp = r
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/chat/completions")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    r#"{"model":"Model-Twin","messages":[{"role":"user","content":"hi"}]}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(chat_resp.status(), StatusCode::OK);
    assert_eq!(chat_resp.headers().get("x-chaldea-group").unwrap(), "rep-a");
    let _ = chat_resp.into_body().collect().await.unwrap();
    assert_eq!(hits_a.load(Ordering::Relaxed), 1);
    assert_eq!(hits_b.load(Ordering::Relaxed), 0);
    assert_eq!(std::fs::read_to_string(&wake_log).unwrap().trim(), "rep-a");
    assert_eq!(
        app.openai.rr_counter.load(Ordering::Relaxed),
        1,
        "post-wake re-rank must not burn a second rr_counter tick"
    );

    // 2. Same check for POST /v1/responses: reset both to sleeping and rr_counter = 0.
    std::fs::write(&marker_a, "2\n").unwrap();
    std::fs::write(&marker_b, "2\n").unwrap();
    std::fs::write(&wake_log, "").unwrap();
    seed_both_sleeping(&app.store);
    app.openai.rr_counter.store(0, Ordering::Relaxed);
    let resp_res = r
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/responses")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(r#"{"model":"Model-Twin","input":"hello"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp_res.status(), StatusCode::OK);
    assert_eq!(resp_res.headers().get("x-chaldea-group").unwrap(), "rep-a");
    let _ = resp_res.into_body().collect().await.unwrap();
    assert_eq!(hits_a.load(Ordering::Relaxed), 2);
    assert_eq!(hits_b.load(Ordering::Relaxed), 0);
    assert_eq!(std::fs::read_to_string(&wake_log).unwrap().trim(), "rep-a");
    assert_eq!(app.openai.rr_counter.load(Ordering::Relaxed), 1);

    srv_a.abort();
    srv_b.abort();
    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(unix)]
#[tokio::test]
async fn wake_joins_existing_wake_operation_and_blocks_idle_return_tick() {
    use tokio::net::TcpListener;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let url = format!("http://{addr}");
    let srv = tokio::spawn(async move {
        let _ = axum::serve(
            listener,
            Router::new().route(
                "/v1/chat/completions",
                post(|| async {
                    (
                        StatusCode::OK,
                        [(header::CONTENT_TYPE, "application/json")],
                        r#"{"id":"cmpl-joined","choices":[]}"#,
                    )
                }),
            ),
        )
        .await;
    });

    let dir = std::env::temp_dir().join(format!(
        "chaldea-wake-join-{}-{}",
        std::process::id(),
        NEXT_TEST_DIR.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(dir.join("state")).unwrap();
    let (flare_bin, _marker, count_file) =
        write_wake_fake_flare(&dir, "sleepy", "Model-S", &url, "0.25");

    let cfg = Config {
        flare: flare_bin,
        openai: OpenAiRouterConfig {
            enabled: true,
            require_auth: false,
            hotswap: OpenAiHotswapConfig {
                enabled: true,
                allowed_groups: vec!["sleepy".into(), "baseline".into()],
                idle_return_group: Some("baseline".into()),
                idle_return_seconds: 1,
                wake_sleeping_groups: true,
                ..OpenAiHotswapConfig::default()
            },
            ..OpenAiRouterConfig::default()
        },
        ..Config::default()
    };
    let app = Arc::new(App::new(
        cfg.clone(),
        Flare::cli(cfg.flare.clone(), None, Vec::new()),
        Arc::new(Store::new()),
        Keys::open(&dir).unwrap(),
        None,
        dir.join("state"),
    ));
    seed_sleeping_group(&app.store, "sleepy", "launch-1", "Model-S", &url, true, 0);

    // 1. Start an external `control::wake` for `sleepy`, then immediately send a chat request:
    //    `run_wake_task` must join the running `Wake` op instead of returning `503 hotswap_busy`.
    let external_op = crate::control::wake(&app, "sleepy", "operator")
        .await
        .expect("external wake starts");
    assert_eq!(external_op.kind, crate::control::OperationKind::Wake);
    assert_eq!(external_op.group, "sleepy");

    let resp = router(app.clone())
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/chat/completions")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    r#"{"model":"Model-S","messages":[{"role":"user","content":"join"}]}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        resp.status(),
        StatusCode::OK,
        "chat request must join in-progress wake instead of failing with 503 hotswap_busy"
    );
    let _ = resp.into_body().collect().await.unwrap();
    assert_eq!(std::fs::read_to_string(&count_file).unwrap().trim(), "1");

    // 2. While `wake_coordinator` has an in-flight entry (even with no `control::Operation`
    //    yet acquired), `idle_return_tick` must return `SwapInFlight`.
    app.openai
        .wake_coordinator
        .insert_pending_for_test("sleepy");
    let outcome = idle_return_tick(&app, now_millis() + 60_000).await;
    assert_eq!(outcome, IdleReturnTickOutcome::SwapInFlight);
    app.openai.wake_coordinator.remove_for_test("sleepy");

    srv.abort();
    let _ = std::fs::remove_dir_all(&dir);
}
