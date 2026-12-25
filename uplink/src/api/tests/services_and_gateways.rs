use axum::routing::post;

use super::*;

#[tokio::test]
async fn comfy_routes_return_404_when_unconfigured() {
    let ta = app("no-comfy", None);
    let (router, key) = (ta.router.clone(), ta.key.clone());
    let (status, _) = get_json(&router, "/api/comfy", Some(&key)).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (status, _) = post_json(&router, "/api/full/start", &key, "").await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[tokio::test(flavor = "multi_thread")]
async fn comfy_and_full_operations_enforce_order_busy_warnings_and_logs() {
    use std::os::unix::fs::PermissionsExt;
    use std::sync::atomic::{AtomicUsize, Ordering};

    let directory = temp_test_dir("comfy");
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
    let ta = TestApp::builder("comfy")
        .dir(directory)
        .supervised_cluster(&[])
        .with_config(|c| c.comfy = Some(comfy_cfg))
        .build();
    let (router, secret) = (ta.router.clone(), ta.key.clone());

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
    ta.cleanup();
}

#[tokio::test]
async fn doctor_fabric_probe_requires_control_scope_and_is_single_flight() {
    use std::os::unix::fs::PermissionsExt;

    let dir = temp_test_dir("fabric-probe");
    let script = dir.join("fake-flare-fabric.sh");
    std::fs::write(
        &script,
        "#!/bin/sh\nif [ \"${1:-}\" = \"orbit\" ]; then sleep 1; echo 'fabric ok'; exit 0; fi\necho 'flare 0.0.0'\n",
    )
    .unwrap();
    let mut perms = std::fs::metadata(&script).unwrap().permissions();
    perms.set_mode(0o755);
    std::fs::set_permissions(&script, perms).unwrap();
    let state_dir = dir.join("state");
    std::fs::create_dir_all(&state_dir).unwrap();
    std::fs::write(
        dir.join("uplink.toml"),
        format!("schema_version = 1\nflare = \"{}\"\n", script.display()),
    )
    .unwrap();
    let ta = TestApp::builder("fabric-probe")
        .dir(dir.clone())
        .state_dir(state_dir)
        .scoped_key("reader", KeyScope::Read)
        .scoped_key("operator", KeyScope::Control)
        .flare(Flare::cli(script.clone(), None, Vec::new()))
        .with_config(|cfg| cfg.flare = script)
        .build();
    let router = ta.router.clone();
    let reader = ta.key("reader").to_owned();
    let operator = ta.key("operator").to_owned();

    let (status, _) = post_json(&router, "/api/doctor/fabric", &reader, r#"{"mode":"ring"}"#).await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    let first_router = router.clone();
    let first_key = operator.clone();
    let first = tokio::spawn(async move {
        post_json(
            &first_router,
            "/api/doctor/fabric",
            &first_key,
            r#"{"mode":"ring"}"#,
        )
        .await
    });
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    let (status, body) = post_json(
        &router,
        "/api/doctor/fabric",
        &operator,
        r#"{"mode":"ring"}"#,
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    let (first_status, first_body) = first.await.unwrap();
    assert_eq!(first_status, StatusCode::OK, "{first_body}");

    // Dropping the HTTP request future must not release the single-flight guard while the
    // detached blocking probe (and its child processes) is still running.
    let cancel_router = router.clone();
    let cancel_key = operator.clone();
    let cancelled = tokio::spawn(async move {
        post_json(
            &cancel_router,
            "/api/doctor/fabric",
            &cancel_key,
            r#"{"mode":"ring"}"#,
        )
        .await
    });
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    cancelled.abort();
    let (status, body) = post_json(
        &router,
        "/api/doctor/fabric",
        &operator,
        r#"{"mode":"ring"}"#,
    )
    .await;
    assert_eq!(
        status,
        StatusCode::CONFLICT,
        "a cancelled request must keep the probe single-flight: {body}"
    );
    let mut released = false;
    for _ in 0..40 {
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        let (status, body) = post_json(
            &router,
            "/api/doctor/fabric",
            &operator,
            r#"{"mode":"ring"}"#,
        )
        .await;
        if status == StatusCode::OK {
            released = true;
            break;
        }
        assert_eq!(status, StatusCode::CONFLICT, "{body}");
    }
    assert!(
        released,
        "probe lock must release after the blocking probe finishes"
    );

    ta.cleanup();
}

#[tokio::test]
async fn tools_endpoint_probes_builtin_and_custom_entries() {
    use std::os::unix::fs::PermissionsExt;

    let dir = temp_test_dir("tools");
    let fake_tool = dir.join("my-tool");
    std::fs::write(&fake_tool, "#!/bin/sh\necho 'my-tool 1.2.3'\n").unwrap();
    std::fs::set_permissions(&fake_tool, std::fs::Permissions::from_mode(0o755)).unwrap();

    let ta = TestApp::builder("tools")
        .dir(dir)
        .with_config(|c| {
            c.tools = vec![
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
            ];
        })
        .build();

    let (status, body) = get_json(&ta.router, "/api/tools", Some(&ta.key)).await;
    assert_eq!(status, StatusCode::OK);
    let list = body["tools"].as_array().unwrap();
    assert!(!list.iter().any(|t| t["name"] == "corona"));
    let mine = list.iter().find(|t| t["name"] == "my-tool").unwrap();
    assert_eq!(mine["installed"], true);
    assert_eq!(mine["version"], "my-tool 1.2.3");
    ta.cleanup();
}

#[tokio::test]
async fn group_builder_launch_rm_ping_audit_and_config_routes() {
    use std::os::unix::fs::PermissionsExt;

    let dir = temp_test_dir("api-4b");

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

    let ta = TestApp::builder("api-4b")
        .dir(dir)
        .flare(Flare::cli(fake_flare, Some("sparks".into()), Vec::new()))
        .with_config(|c| {
            c.notify.ntfy_url = Some("http://192.0.2.10:8080/chaldea".into());
            c.notify.token = Some("super-secret-ntfy-token-12345".into());
            c.tls = Some(crate::config::TlsConfig {
                cert: PathBuf::from("/etc/chaldea/cert.pem"),
                key: PathBuf::from("/etc/chaldea/key.pem"),
            });
        })
        .flare_version("flare fake")
        .build();
    let (router, secret) = (ta.router.clone(), ta.key.clone());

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
    ta.cleanup();
}

#[tokio::test]
async fn purge_notify_test_cores_cleanup_and_live_sse_streams() {
    use std::os::unix::fs::PermissionsExt;
    use std::sync::atomic::{AtomicUsize, Ordering};

    let dir = temp_test_dir("api-iter5");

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

    let ta = TestApp::builder("api-iter5")
        .dir(dir)
        .flare(Flare::cli(fake_flare, Some("sparks".into()), Vec::new()))
        .with_config(|c| {
            c.pre_start = vec![fake_purge.display().to_string()];
            c.notify.ntfy_url = Some(format!("http://127.0.0.1:{}/chaldea", ntfy_addr.port()));
        })
        .flare_version("flare fake")
        .build();
    let (router, secret) = (ta.router.clone(), ta.key.clone());

    // Subscribe to audit & operation broadcast buses before triggering actions.
    let mut audit_rx = ta.app.audit.subscribe();
    let mut op_rx = ta.app.control.subscribe();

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
    let op = finished(&router, &secret).await;
    assert_eq!(op["phase"], "purged");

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
    ta.cleanup();
}

#[tokio::test]
async fn topology_placements_ring_builder_and_multi_group_benchmark_targeting() {
    use std::os::unix::fs::PermissionsExt;

    let dir = temp_test_dir("api-topo");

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

    let ta = TestApp::builder("api-topo")
        .dir(dir)
        .flare(Flare::cli(fake_flare, Some("ring".into()), Vec::new()))
        .store(store)
        .with_config(|c| {
            c.topology = crate::config::TopologyConfig {
                kind: crate::config::TopologyKind::Ring,
                nodes: vec![
                    "spark-0".into(),
                    "spark-1".into(),
                    "spark-2".into(),
                    "spark-3".into(),
                ],
                shared_models_mount: Some(PathBuf::from("/mnt/models")),
            };
            c.astrolabe.program = fake_astro;
        })
        .flare_version("flare fake")
        .build();
    let (router, secret) = (ta.router.clone(), ta.key.clone());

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

    ta.cleanup();
}

#[tokio::test]
async fn services_register_probe_control_overlap_and_deregister() {
    use std::os::unix::fs::PermissionsExt;
    use std::sync::atomic::{AtomicBool, Ordering};

    let dir = temp_test_dir("api-svc");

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

    let ta = TestApp::builder("api-svc")
        .dir(dir.clone())
        .with_config(|c| {
            c.orbit_config = Some(dir.join("no-orbit.toml"));
            c.topology = crate::config::TopologyConfig {
                nodes: vec![
                    "spark-0".into(),
                    "spark-1".into(),
                    "spark-2".into(),
                    "spark-3".into(),
                ],
                ..crate::config::TopologyConfig::default()
            };
            c.services = vec![ServiceConfig {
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
            }];
        })
        .flare_version("flare fake")
        .build();
    let (router, secret) = (ta.router.clone(), ta.key.clone());

    // 1. Start static command service, verify busy-refusal on stop, then force stop.
    let (status, started) = post_json(&router, "/api/services/comfy-0/start", &secret, "{}").await;
    assert_eq!(status, StatusCode::ACCEPTED, "{started}");
    let op = finished(&router, &secret).await;
    assert_eq!(op["state"], "succeeded", "{op}");
    assert_eq!(op["phase"], "ready");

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
    let op = finished(&router, &secret).await;
    assert_eq!(op["phase"], "stopped", "{op}");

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
    assert!(ta.state_dir.join("services.json").exists());

    // Node-aware overlap warning triggers for spark-2, NOT for spark-0 + spark-1.
    assert!(
        ta.app
            .services
            .overlapping_warnings(&["spark-0".into(), "spark-1".into()])
            .is_empty()
    );
    assert_eq!(
        ta.app
            .services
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
    ta.cleanup();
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

    let mut hdrs = std::collections::BTreeMap::new();
    hdrs.insert("X-Secret".into(), "do-not-expose".into());
    let ta = TestApp::builder("api-gw")
        .flare(Flare::cli(fake_flare_path(), None, Vec::new()))
        .with_config(|cfg| {
            cfg.flare = fake_flare_path();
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
        })
        .scoped_key("ops", KeyScope::Admin)
        .build();
    let (router, secret) = (ta.router.clone(), ta.key.clone());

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
    ta.cleanup();
}

#[tokio::test]
async fn gateway_idle_unload_override_requires_admin_persists_and_resets() {
    use std::os::unix::fs::PermissionsExt;

    let dir = temp_test_dir("gateway-idle-override");
    let state_dir = dir.join("state");
    std::fs::create_dir_all(&state_dir).unwrap();
    std::fs::set_permissions(&state_dir, std::fs::Permissions::from_mode(0o700)).unwrap();
    let ta = TestApp::builder("gateway-idle-override")
        .dir(dir.clone())
        .state_dir(state_dir.clone())
        .with_rbac_keys()
        .with_config(|cfg| {
            cfg.openai.hotswap.idle_unload_minutes = 30;
        })
        .build();
    let read_secret = ta.key("read").to_owned();
    let control_secret = ta.key("control").to_owned();
    let admin_secret = ta.key("admin").to_owned();
    let router = ta.router.clone();

    let (status, before) = get_json(&router, "/api/gateway", Some(&read_secret)).await;
    assert_eq!(status, StatusCode::OK, "{before}");
    assert_eq!(before["openai"]["hotswap"]["idle_unload_minutes"], 30);
    assert_eq!(
        before["openai"]["hotswap"]["idle_unload_minutes_config"],
        30
    );
    assert!(before["openai"]["hotswap"]["idle_unload_minutes_override"].is_null());

    for secret in [&read_secret, &control_secret] {
        let (status, _) = post_json(
            &router,
            "/api/gateway/idle-unload",
            secret,
            r#"{"idle_unload_minutes":45}"#,
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN);
    }
    for bad in [
        r#"{}"#,
        r#"{"idle_unload_minutes":15,"reset":true}"#,
        r#"{"idle_unload_minutes":10081}"#,
        r#"{"idle_unload_minutes":"15"}"#,
        r#"{"idle_unload_minutes":15,"extra":true}"#,
    ] {
        let (status, body) =
            post_json(&router, "/api/gateway/idle-unload", &admin_secret, bad).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{bad}: {body}");
    }

    let (status, updated) = post_json(
        &router,
        "/api/gateway/idle-unload",
        &admin_secret,
        r#"{"idle_unload_minutes":45}"#,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{updated}");
    assert_eq!(updated["idle_unload_minutes"], 45);
    assert_eq!(updated["idle_unload_minutes_config"], 30);
    assert_eq!(updated["idle_unload_minutes_override"], 45);
    let state_path = state_dir.join("openai-idle-unload.json");
    let mode = std::fs::metadata(&state_path).unwrap().permissions().mode() & 0o777;
    assert_eq!(mode, 0o600);
    let persisted: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&state_path).unwrap()).unwrap();
    assert_eq!(persisted["idle_unload_minutes"], 45);

    let (_, gateway) = get_json(&router, "/api/gateway", Some(&read_secret)).await;
    assert_eq!(gateway["openai"]["hotswap"]["idle_unload_minutes"], 45);
    assert_eq!(
        gateway["openai"]["hotswap"]["idle_unload_minutes_override"],
        45
    );

    // The override also disables idle unload when set to 0 and survives a manager reopen.
    let (status, disabled) = post_json(
        &router,
        "/api/gateway/idle-unload",
        &admin_secret,
        r#"{"idle_unload_minutes":0}"#,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{disabled}");
    assert_eq!(disabled["idle_unload_minutes"], 0);
    let reopened = crate::openai::IdleUnloadOverride::open(&state_dir);
    assert_eq!(reopened.override_value(), Some(0));

    let (status, reset) = post_json(
        &router,
        "/api/gateway/idle-unload",
        &admin_secret,
        r#"{"reset":true}"#,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{reset}");
    assert_eq!(reset["idle_unload_minutes"], 30);
    assert_eq!(
        reset["idle_unload_minutes_override"],
        serde_json::Value::Null
    );
    assert!(!state_path.exists());

    let (status, audit) = get_json(
        &router,
        "/api/audit?category=gateway&event=openai_idle_unload_updated",
        Some(&admin_secret),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{audit}");
    assert_eq!(audit["total"], 3);
    assert_eq!(
        audit["entries"][0]["idle_unload_minutes_override"],
        serde_json::Value::Null
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread")]
async fn tcp_service_dynamic_registration_legacy_deser_and_start_stop_lifecycle() {
    use std::os::unix::fs::PermissionsExt;

    let dir = temp_test_dir("api-tcp-svc");
    let state_dir = dir.join("state");
    std::fs::create_dir_all(&state_dir).unwrap();

    // Pre-seed legacy services.json without `stop_on_quiet_hours` to verify backward-compatible default `true`.
    std::fs::write(
        state_dir.join("services.json"),
        serde_json::to_string_pretty(&json!([{
            "id": "legacy-http",
            "name": "Legacy HTTP",
            "kind": "http",
            "driver": "monitor",
            "node": "spark-0",
            "url": "http://127.0.0.1:1"
        }]))
        .unwrap(),
    )
    .unwrap();

    // Reserve an ephemeral port and drop the probe listener so our test driver can toggle it via flag files.
    let probe_bind = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let tcp_port = probe_bind.local_addr().unwrap().port();
    drop(probe_bind);

    let running_flag = dir.join("tcp-svc.running");
    let bound_flag = dir.join("tcp-svc.bound");
    let fake_tcp_ctl = dir.join("fake-tcp-ctl");
    std::fs::write(
        &fake_tcp_ctl,
        format!(
            "#!/bin/sh\n\
             if [ \"$1\" = \"start\" ]; then\n\
               touch \"{}\"\n\
               echo 'tcp daemon started'\n\
               exit 0\n\
             fi\n\
             if [ \"$1\" = \"stop\" ]; then\n\
               rm -f \"{}\"\n\
               i=0\n\
               while [ -f \"{}\" ] && [ $i -lt 50 ]; do\n\
                 sleep 0.02\n\
                 i=$((i + 1))\n\
               done\n\
               echo 'tcp daemon stopped'\n\
               exit 0\n\
             fi\n\
             exit 1\n",
            running_flag.display(),
            running_flag.display(),
            bound_flag.display(),
        ),
    )
    .unwrap();
    std::fs::set_permissions(&fake_tcp_ctl, std::fs::Permissions::from_mode(0o755)).unwrap();

    // Background mock daemon task that binds/drops `127.0.0.1:{tcp_port}` following `running_flag`
    // and mirrors socket state into `bound_flag` so `stop` waits synchronously like `systemctl stop`.
    let flag_watcher = running_flag.clone();
    let bound_watcher = bound_flag.clone();
    let daemon_task = tokio::spawn(async move {
        let mut active_listener: Option<tokio::net::TcpListener> = None;
        loop {
            let want_up = flag_watcher.exists();
            if want_up && active_listener.is_none() {
                if let Ok(l) = tokio::net::TcpListener::bind(("127.0.0.1", tcp_port)).await {
                    active_listener = Some(l);
                    let _ = std::fs::write(&bound_watcher, "1");
                }
            } else if !want_up && active_listener.is_some() {
                drop(active_listener.take());
                let _ = std::fs::remove_file(&bound_watcher);
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    });

    let ta = TestApp::builder("api-tcp-svc")
        .dir(dir.clone())
        .supervised_cluster(&[])
        .with_config(|cfg| {
            cfg.orbit_config = Some(dir.join("no-orbit.toml"));
            cfg.topology = crate::config::TopologyConfig {
                nodes: vec!["spark-0".into(), "spark-1".into()],
                ..crate::config::TopologyConfig::default()
            };
            cfg.services.push(crate::config::ServiceConfig {
                id: "tcp-demo".into(),
                name: Some("TCP Demo".into()),
                kind: crate::config::ServiceKind::Tcp,
                category: Some("dev".into()),
                driver: crate::config::ServiceDriver::Command,
                start: vec![fake_tcp_ctl.display().to_string(), "start".into()],
                stop: vec![fake_tcp_ctl.display().to_string(), "stop".into()],
                url: format!("tcp://127.0.0.1:{tcp_port}"),
                start_timeout_seconds: 15,
                stop_timeout_seconds: 15,
                stop_on_quiet_hours: false,
                ..crate::config::ServiceConfig::default()
            });
        })
        .build();
    let (router, secret) = (ta.router.clone(), ta.key.clone());

    // 1. Legacy services.json entry defaults stop_on_quiet_hours to true.
    let (status, legacy) = get_json(&router, "/api/services/legacy-http", Some(&secret)).await;
    assert_eq!(status, StatusCode::OK, "{legacy}");
    assert_eq!(legacy["service"]["stop_on_quiet_hours"], true);
    assert_eq!(legacy["config"]["stop_on_quiet_hours"], true);

    // 2. POST /api/services registers dynamic kind="tcp", driver="systemd", stop_on_quiet_hours=false.
    let (status, created) = post_json(
        &router,
        "/api/services",
        &secret,
        r#"{
            "id": "orca-server",
            "name": "Orca Server",
            "kind": "tcp",
            "category": "dev",
            "driver": "systemd",
            "unit": "orca-server.service",
            "node": "spark-0",
            "url": "tcp://127.0.0.1:6768",
            "stop_on_quiet_hours": false
        }"#,
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{created}");
    assert_eq!(created["service"]["kind"], "tcp");
    assert_eq!(created["service"]["driver"], "systemd");
    assert_eq!(created["service"]["stop_on_quiet_hours"], false);

    // Persisted into services.json with stop_on_quiet_hours = false.
    let persisted: Value =
        serde_json::from_str(&std::fs::read_to_string(state_dir.join("services.json")).unwrap())
            .unwrap();
    let saved_orca = persisted
        .as_array()
        .unwrap()
        .iter()
        .find(|e| e["id"] == "orca-server")
        .expect("orca-server must be persisted in services.json");
    assert_eq!(saved_orca["kind"], "tcp");
    assert_eq!(saved_orca["stop_on_quiet_hours"], false);

    // 3. Rejects invalid TCP payloads over HTTP (non-empty health_path, http:// URL, systemd_user=false).
    let (status, _) = post_json(
        &router,
        "/api/services",
        &secret,
        r#"{
            "id": "bad-hp",
            "kind": "tcp",
            "driver": "monitor",
            "url": "tcp://127.0.0.1:6768",
            "health_path": "/health"
        }"#,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    let (status, _) = post_json(
        &router,
        "/api/services",
        &secret,
        r#"{
            "id": "bad-scheme",
            "kind": "tcp",
            "driver": "monitor",
            "url": "http://127.0.0.1:6768"
        }"#,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    let (status, _) = post_json(
        &router,
        "/api/services",
        &secret,
        r#"{
            "id": "bad-sys",
            "kind": "tcp",
            "driver": "systemd",
            "unit": "orca-server.service",
            "systemd_user": false,
            "url": "tcp://127.0.0.1:6768"
        }"#,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    // 4. Start/stop lifecycle against live TCP listener transitions stopped -> ready -> stopped.
    let (status, _) = post_json(&router, "/api/services/tcp-demo/start", &secret, "{}").await;
    assert_eq!(status, StatusCode::ACCEPTED);
    let op = finished(&router, &secret).await;
    assert_eq!(op["state"], "succeeded", "{op}");

    let (status, detail) =
        get_json(&router, "/api/services/tcp-demo?refresh=1", Some(&secret)).await;
    assert_eq!(status, StatusCode::OK, "{detail}");
    assert_eq!(detail["service"]["state"], "ready");
    assert!(detail["service"]["latency_ms"].is_u64());
    assert!(detail["service"]["http_status"].is_null());

    let (status, _) = post_json(&router, "/api/services/tcp-demo/stop", &secret, "{}").await;
    assert_eq!(status, StatusCode::ACCEPTED);
    let op = finished(&router, &secret).await;
    assert_eq!(op["state"], "succeeded", "{op}");

    let (status, detail) =
        get_json(&router, "/api/services/tcp-demo?refresh=1", Some(&secret)).await;
    assert_eq!(status, StatusCode::OK, "{detail}");
    assert_eq!(detail["service"]["state"], "stopped");
    // GET /api/services/{id} returns redacted config view (no raw start/stop/log/pid_file).
    assert_eq!(detail["config"]["has_start"], true);
    assert_eq!(detail["config"]["has_stop"], true);
    assert_eq!(detail["config"]["has_pid_file"], false);
    assert_eq!(detail["config"]["has_log"], false);
    assert!(detail["config"].get("start").is_none());
    assert!(detail["config"].get("stop").is_none());
    assert!(detail["config"].get("log").is_none());
    assert!(detail["config"].get("pid_file").is_none());

    daemon_task.abort();
    ta.cleanup();
}

#[tokio::test]
async fn companion_tool_upgrade_routes_enforce_admin_and_allowlisted_errors() {
    let dir = temp_test_dir("api-tool-upgrade");
    let ta = TestApp::builder("api-tool-upgrade")
        .dir(dir)
        .with_rbac_keys()
        .with_config(|c| {
            c.tools = vec![
                crate::config::ToolEntry {
                    name: "hf".into(),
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
                    name: "astrolabe".into(),
                    program: None,
                    version_args: None,
                    description: None,
                    check: None,
                    repo: None,
                    package: None,
                    install_hint: None,
                    enabled: Some(false),
                },
            ];
        })
        .build();
    let (read_secret, ctrl_secret, admin_secret) = (
        ta.key("read").to_owned(),
        ta.key("control").to_owned(),
        ta.key("admin").to_owned(),
    );

    let (st, _) = post_json(&ta.router, "/api/tools/hf/upgrade", &read_secret, "").await;
    assert_eq!(st, StatusCode::FORBIDDEN);
    let (st, _) = post_json(&ta.router, "/api/tools/astrolabe/upgrade", &ctrl_secret, "").await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    // Tools outside the allowlisted upgrade endpoints have no route.
    let (st, body) = post_json(&ta.router, "/api/tools/flare/upgrade", &admin_secret, "").await;
    assert_eq!(st, StatusCode::NOT_FOUND, "{body}");

    // Admin calls reach the handlers and return documented errors (disabled tool -> 400).
    for path in ["/api/tools/hf/upgrade", "/api/tools/astrolabe/upgrade"] {
        let (st, body) = post_json(&ta.router, path, &admin_secret, "").await;
        assert_eq!(st, StatusCode::BAD_REQUEST, "{path}: {body}");
        assert!(
            body["error"]
                .as_str()
                .is_some_and(|e| e.contains("disabled or unknown")),
            "{path}: {body}"
        );
    }

    ta.cleanup();
}

#[tokio::test]
async fn settings_notify_test_supports_draft_saved_and_runtime_with_admin_scope() {
    let received = Arc::new(std::sync::Mutex::new(Vec::<(String, String, String)>::new()));
    let cap = received.clone();
    let mock_ntfy = axum::Router::new().route(
        "/{topic}",
        post(
            move |axum::extract::Path(topic): axum::extract::Path<String>,
                  headers: axum::http::HeaderMap,
                  body: String| {
                let cap = cap.clone();
                async move {
                    let auth = headers
                        .get("authorization")
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("")
                        .to_owned();
                    cap.lock().unwrap().push((topic, auth, body));
                    StatusCode::OK
                }
            },
        ),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, mock_ntfy).await;
    });

    let ta = TestApp::builder("settings-notify-test")
        .with_rbac_keys()
        .with_config(|c| {
            c.notify.ntfy_url = Some(format!("http://{addr}/runtime-topic"));
            c.notify.token = Some("runtime-token".into());
        })
        .build();
    let (ctrl_secret, admin_secret) = (ta.key("control").to_owned(), ta.key("admin").to_owned());

    // Write a different saved [notify] in uplink.toml + uplink.env.
    std::fs::write(
        ta.dir.join("uplink.toml"),
        format!(
            "schema_version = 1\n[notify]\nntfy_url = \"http://{addr}/saved-topic\"\ntoken = \"saved-token\"\n"
        ),
    )
    .unwrap();

    // 1. Control key gets 403 Forbidden (Admin-only route).
    let (st, _) = post_json(&ta.router, "/api/settings/notify/test", &ctrl_secret, "{}").await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    // 2. source = "runtime" uses startup app.config.notify.
    let (st, body) = post_json(
        &ta.router,
        "/api/settings/notify/test",
        &admin_secret,
        r#"{"source":"runtime","title":"Runtime Check"}"#,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{body}");
    assert_eq!(body["ok"], true);
    assert_eq!(body["source"], "runtime");
    assert_eq!(body["ntfy_url"], format!("http://{addr}/<redacted>"));
    assert!(body["latency_ms"].is_u64());

    // 3. Default (no draft overrides) uses saved uplink.toml.
    let (st, body) = post_json(&ta.router, "/api/settings/notify/test", &admin_secret, "{}").await;
    assert_eq!(st, StatusCode::OK, "{body}");
    assert_eq!(body["source"], "saved");

    // 4. Draft overrides ntfy_url & clear_token without touching uplink.toml.
    let (st, body) = post_json(
        &ta.router,
        "/api/settings/notify/test",
        &admin_secret,
        &json!({
            "ntfy_url": format!("http://{addr}/draft-topic"),
            "clear_token": true,
            "message": "Draft push"
        })
        .to_string(),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{body}");
    assert_eq!(body["source"], "draft");
    assert_eq!(body["ntfy_url"], format!("http://{addr}/<redacted>"));

    // 5. Invalid URL (bad scheme, bare host, trailing slash) or Bearer-prefixed token -> 400;
    //    cleared URL -> 404 Not Found.
    for bad_body in [
        r#"{"ntfy_url":"ftp://192.0.2.10/bad"}"#,
        r#"{"ntfy_url":"http://192.0.2.10"}"#,
        r#"{"ntfy_url":"http://192.0.2.10/chaldea/"}"#,
        r#"{"token":"Bearer tk_prefixed"}"#,
    ] {
        let (st, _) = post_json(
            &ta.router,
            "/api/settings/notify/test",
            &admin_secret,
            bad_body,
        )
        .await;
        assert_eq!(st, StatusCode::BAD_REQUEST, "{bad_body}");
    }
    let (st, _) = post_json(
        &ta.router,
        "/api/settings/notify/test",
        &admin_secret,
        r#"{"ntfy_url":""}"#,
    )
    .await;
    assert_eq!(st, StatusCode::NOT_FOUND);

    // 6. When token_env is configured in uplink.toml, both `saved` and `draft` prefer a fresh
    //    value in `uplink.env` over a stale value already present in the process environment.
    let env_var = "CHALDEA_TEST_SETTINGS_NOTIFY_ENV_PRECEDENCE";
    struct EnvReset(&'static str);
    impl Drop for EnvReset {
        fn drop(&mut self) {
            // SAFETY: unique test-only environment variable name.
            unsafe { std::env::remove_var(self.0) };
        }
    }
    // SAFETY: unique test-only environment variable name.
    unsafe { std::env::set_var(env_var, "stale-proc-env-token") };
    let _reset = EnvReset(env_var);

    std::fs::write(
        ta.dir.join("uplink.toml"),
        format!(
            "schema_version = 1\n[notify]\nntfy_url = \"http://{addr}/env-saved-topic\"\ntoken_env = \"{env_var}\"\n"
        ),
    )
    .unwrap();
    std::fs::write(
        ta.dir.join("uplink.env"),
        format!("{env_var}=fresh-uplink-env-token\n"),
    )
    .unwrap();

    let (st, body) = post_json(&ta.router, "/api/settings/notify/test", &admin_secret, "{}").await;
    assert_eq!(st, StatusCode::OK, "{body}");
    assert_eq!(body["source"], "saved");

    let (st, body) = post_json(
        &ta.router,
        "/api/settings/notify/test",
        &admin_secret,
        &json!({
            "ntfy_url": format!("http://{addr}/env-draft-topic"),
            "message": "Draft env push"
        })
        .to_string(),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{body}");
    assert_eq!(body["source"], "draft");

    let hits = received.lock().unwrap().clone();
    assert_eq!(hits.len(), 5);
    assert_eq!(hits[0].0, "runtime-topic");
    assert_eq!(hits[0].1, "Bearer runtime-token");
    assert_eq!(hits[1].0, "saved-topic");
    assert_eq!(hits[1].1, "Bearer saved-token");
    assert_eq!(hits[2].0, "draft-topic");
    assert_eq!(hits[2].1, "");
    assert_eq!(hits[2].2, "Draft push");
    assert_eq!(hits[3].0, "env-saved-topic");
    assert_eq!(hits[3].1, "Bearer fresh-uplink-env-token");
    assert_eq!(hits[4].0, "env-draft-topic");
    assert_eq!(hits[4].1, "Bearer fresh-uplink-env-token");
    assert_eq!(hits[4].2, "Draft env push");

    // Audit records never leak topic path or tokens.
    let (st, audit) = get_json(
        &ta.router,
        "/api/audit?category=notify&event=notify_test_sent",
        Some(&admin_secret),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{audit}");
    let audit_str = serde_json::to_string(&audit).unwrap();
    for secret in [
        "runtime-topic",
        "saved-topic",
        "draft-topic",
        "env-saved-topic",
        "env-draft-topic",
        "runtime-token",
        "saved-token",
        "fresh-uplink-env-token",
        "stale-proc-env-token",
    ] {
        assert!(
            !audit_str.contains(secret),
            "secret '{secret}' leaked: {audit_str}"
        );
    }

    server.abort();
    ta.cleanup();
}

#[tokio::test]
async fn system_restart_enforces_admin_scope_busy_gates_foreground_and_dispatches() {
    let dispatched = Arc::new(std::sync::Mutex::new(Vec::<RestartMode>::new()));
    let cap = dispatched.clone();
    let ta = TestApp::builder("system-restart")
        .with_rbac_keys()
        .recorded_metrics()
        .flare_version("flare fake")
        .restart_hook(
            RestartMode::Systemd,
            Arc::new(move |mode| {
                cap.lock().unwrap().push(mode);
            }),
        )
        .build();
    let (ctrl_secret, admin_secret) = (ta.key("control").to_owned(), ta.key("admin").to_owned());

    let (_, health) = get_json(&ta.router, "/api/health", None).await;
    let instance_id = health["instance_id"].as_str().unwrap().to_owned();

    // 1. Control key gets 403 Forbidden.
    let (st, _) = post_json(&ta.router, "/api/system/restart", &ctrl_secret, "{}").await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    // 2. Active FleetLease blocks non-forced restart with 409 Conflict + busy summary.
    let lease_guard = ta
        .app
        .fleet_lease
        .try_acquire("control", "starting glm53f")
        .unwrap();
    let (st, body) = post_json(&ta.router, "/api/system/restart", &admin_secret, "{}").await;
    assert_eq!(st, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["busy"]["lease"]["owner"], "control");
    assert_eq!(body["busy"]["lease"]["reason"], "starting glm53f");
    assert_eq!(body["busy"]["hotswap_active"], false);
    assert!(dispatched.lock().unwrap().is_empty());

    // 3. force: true bypasses the busy gate and returns 202 Accepted.
    let (st, body) = post_json(
        &ta.router,
        "/api/system/restart",
        &admin_secret,
        r#"{"force":true}"#,
    )
    .await;
    assert_eq!(st, StatusCode::ACCEPTED, "{body}");
    assert_eq!(body["ok"], true);
    assert_eq!(body["mode"], "systemd");
    assert_eq!(body["previous_instance_id"], instance_id);
    assert_eq!(*dispatched.lock().unwrap(), vec![RestartMode::Systemd]);
    drop(lease_guard);

    // 4. Audit entry recorded under category "system".
    let (st, audit) = get_json(
        &ta.router,
        "/api/audit?category=system&event=system_restart_requested",
        Some(&admin_secret),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{audit}");
    let entries = audit["entries"].as_array().unwrap();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0]["mode"], "systemd");
    assert_eq!(entries[0]["force"], true);
    ta.cleanup();

    // 5. Foreground mode returns 409 Conflict instructing manual restart.
    let fg = TestApp::builder("system-restart-fg")
        .with_rbac_keys()
        .restart_hook(
            RestartMode::Foreground,
            Arc::new(|_| panic!("must not dispatch")),
        )
        .build();
    let fg_admin = fg.key("admin").to_owned();
    let (st, body) = post_json(&fg.router, "/api/system/restart", &fg_admin, "{}").await;
    assert_eq!(st, StatusCode::CONFLICT, "{body}");
    assert!(
        body["error"]
            .as_str()
            .is_some_and(|e| e.contains("foreground")),
        "{body}"
    );
    fg.cleanup();
}
