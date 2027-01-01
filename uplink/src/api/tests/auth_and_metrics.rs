use super::*;

#[test]
fn query_flag_parses_trimmed_case_insensitive_booleans() {
    assert!(!query_flag(None));
    assert!(!query_flag(Some("")));
    assert!(!query_flag(Some("0")));
    assert!(!query_flag(Some("no")));
    assert!(!query_flag(Some("false")));
    assert!(query_flag(Some("1")));
    assert!(query_flag(Some(" 1 ")));
    assert!(query_flag(Some("true")));
    assert!(query_flag(Some(" TRUE ")));
    assert!(query_flag(Some("Yes")));
}

#[tokio::test]
async fn health_is_open_and_everything_else_needs_a_key() {
    let ta = app("auth", None);
    let (router, key) = (ta.router.clone(), ta.key.clone());
    let (status, body) = get_json(&router, "/api/health", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["status"], "ok");
    assert_eq!(body["healthy"], true);
    assert!(
        body["instance_id"]
            .as_str()
            .is_some_and(|id| !id.trim().is_empty()),
        "health must include instance_id: {body}"
    );
    assert_eq!(body["flare"]["version"], "flare fake");
    assert_eq!(body["metrics_stream"]["samples"], 15);
    let (r_status, r_body) = get_json(&router, "/api/ready", None).await;
    assert_eq!(r_status, StatusCode::OK);
    assert_eq!(r_body["status"], "ok");
    assert_eq!(r_body["instance_id"], body["instance_id"]);

    // Degraded instance (no metrics samples, no flare version) reports "degraded" and 503 on /api/ready (CR-1).
    let deg = TestApp::builder("deg")
        .flare(Flare::cli(
            PathBuf::from("/nonexistent/flare"),
            None,
            Vec::new(),
        ))
        .build();
    let (h_status, h_body) = get_json(&deg.router, "/api/health", None).await;
    assert_eq!(h_status, StatusCode::OK);
    assert_eq!(h_body["status"], "degraded");
    assert_eq!(h_body["healthy"], false);
    let (rd_status, rd_body) = get_json(&deg.router, "/api/ready", None).await;
    assert_eq!(rd_status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(rd_body["status"], "degraded");

    // Q-3: a transient `flare --version` failure at startup self-heals once flare becomes available.
    let heal_flare = deg.dir.join("transient-flare.sh");
    let heal = TestApp::builder("heal")
        .dir(deg.dir.clone())
        .state_dir(deg.dir.join("heal-state"))
        .flare(Flare::cli(heal_flare.clone(), None, Vec::new()))
        .recorded_metrics()
        .build();
    let (st1, b1) = get_json(&heal.router, "/api/ready", None).await;
    assert_eq!(st1, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(b1["degraded_reasons"], json!(["flare_unavailable"]));

    // Now materialize the flare script and clear cooldown -> /api/ready self-heals to 200 ok.
    std::fs::write(&heal_flare, "#!/bin/sh\necho 'flare 0.9.9-recovered'\n").unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&heal_flare, std::fs::Permissions::from_mode(0o755)).unwrap();
    }
    heal.app.reset_flare_version_probe_cooldown().await;
    let (st2, b2) = get_json(&heal.router, "/api/ready", None).await;
    assert_eq!(st2, StatusCode::OK);
    assert_eq!(b2["status"], "ok");
    assert_eq!(b2["flare"]["version"], "flare 0.9.9-recovered");
    deg.cleanup();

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
async fn control_api_fails_closed_on_conflicting_or_malformed_authorization_headers() {
    let ta = app("auth-dup", None);
    let (router, key) = (ta.router.clone(), ta.key.clone());

    // Identical duplicate Authorization: Bearer headers succeed.
    let dup_same = router
        .clone()
        .oneshot(
            axum::http::Request::builder()
                .uri("/api/groups")
                .header(header::AUTHORIZATION, format!("Bearer {key}"))
                .header(header::AUTHORIZATION, format!("Bearer {key}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(dup_same.status(), StatusCode::OK);

    // Conflicting duplicate Authorization: Bearer headers fail closed with 401.
    let dup_conflict = router
        .clone()
        .oneshot(
            axum::http::Request::builder()
                .uri("/api/groups")
                .header(header::AUTHORIZATION, format!("Bearer {key}"))
                .header(header::AUTHORIZATION, "Bearer chu_wrong_second")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(dup_conflict.status(), StatusCode::UNAUTHORIZED);

    // Valid Bearer paired with a malformed second Authorization header fails closed with 401.
    let dup_malformed = router
        .clone()
        .oneshot(
            axum::http::Request::builder()
                .uri("/api/groups")
                .header(header::AUTHORIZATION, format!("Bearer {key}"))
                .header(header::AUTHORIZATION, "Basic dXNlcjpwYXNz")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(dup_malformed.status(), StatusCode::UNAUTHORIZED);

    // Control plane :7575 remains strictly Bearer-only: x-api-key alone must return 401.
    let x_api_key_only = router
        .oneshot(
            axum::http::Request::builder()
                .uri("/api/groups")
                .header("x-api-key", key)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(x_api_key_only.status(), StatusCode::UNAUTHORIZED);
    ta.cleanup();
}

#[tokio::test]
async fn key_revocation_takes_effect_asynchronously() {
    let ta = TestApp::builder("api-revoke")
        .scoped_key("test", KeyScope::Admin)
        .recorded_metrics()
        .build();
    let secret = ta.key("test").to_owned();
    let (status, _) = get_json(&ta.router, "/api/cluster", Some(&secret)).await;
    assert_eq!(status, StatusCode::OK);

    // Add a new key and revoke the old one via a separate handle (like `chaldea key`).
    let mut cli_keys = Keys::open(&ta.dir).unwrap();
    let added = cli_keys.create("second").unwrap();
    cli_keys.revoke("test").unwrap();
    ta.app.keys.lock().unwrap().clear_modified();

    let (status, _) = get_json(&ta.router, "/api/cluster", Some(&secret)).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    let (status, _) = get_json(&ta.router, "/api/cluster", Some(&added)).await;
    assert_eq!(status, StatusCode::OK);
    ta.cleanup();
}

#[tokio::test]
async fn groups_list_saved_definitions_with_the_running_launch() {
    let ta = app("groups", Some("192.0.2.11"));
    let (router, key) = (ta.router.clone(), ta.key.clone());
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
    let ta = app("cluster", None);
    let (router, key) = (ta.router.clone(), ta.key.clone());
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
    let ta = app("cores", None);
    let (router, key) = (ta.router.clone(), ta.key.clone());
    let (status, body) = get_json(&router, "/api/cores", Some(&key)).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["cluster"], "sparks");
    assert_eq!(body["nodes"][0]["name"], "spark-0");
    assert_eq!(body["nodes"][0]["cache_bytes"], 180_528_123_904u64);
    assert_eq!(body["nodes"][0]["disk_free"], 1_395_673_260_032u64);
    assert_eq!(body["nodes"][0]["cores"].as_array().unwrap().len(), 1);
    assert_eq!(body["nodes"][1]["cache_bytes"], 0);
}

#[tokio::test]
async fn metrics_return_the_requested_window() {
    let ta = app("metrics", None);
    let (router, key) = (ta.router.clone(), ta.key.clone());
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

#[tokio::test(flavor = "multi_thread")]
async fn concurrent_key_reload_and_auth_requests_honor_revocation() {
    let ta = TestApp::builder("key-race")
        .scoped_key("keep", KeyScope::Admin)
        .scoped_key("ephemeral", KeyScope::Admin)
        .recorded_metrics()
        .flare_version("flare fake")
        .build();
    let keep_secret = ta.key("keep").to_owned();
    let revoke_secret = ta.key("ephemeral").to_owned();
    let (dir, router) = (ta.dir.clone(), ta.router.clone());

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

#[tokio::test]
async fn every_registered_route_has_explicit_scope_classification() {
    assert!(
        !REGISTERED_ROUTES.is_empty(),
        "REGISTERED_ROUTES must not be empty"
    );

    let ta = TestApp::builder("route-scope-inventory")
        .recorded_metrics()
        .flare(Flare::cli(PathBuf::from("flare"), None, vec![]))
        .flare_version("0.8.0")
        .build();
    let router = ta.router.clone();

    let mut seen = std::collections::HashSet::new();
    let mut public_routes = std::collections::BTreeSet::new();
    let mut protected_count = 0usize;

    for &(method, path, expected_scope) in REGISTERED_ROUTES {
        assert!(
            seen.insert((method.clone(), path)),
            "duplicate registered route entry: {method} {path}"
        );
        assert_eq!(
            route_scope_explicit(method, path),
            Some(expected_scope),
            "route_scope_explicit mismatch for {method} {path}"
        );
        if *method == Method::GET {
            assert_eq!(
                route_scope_explicit(&Method::HEAD, path),
                Some(expected_scope),
                "HEAD scope mismatch for {path}"
            );
        }

        // Substitute path templates (`{name}`, `{id}`) with concrete values to exercise live routing.
        let concrete_uri = path
            .replace("{name}", "test-group")
            .replace("{id}", "test-id");
        let resp = router
            .clone()
            .oneshot(
                axum::http::Request::builder()
                    .method(method.clone())
                    .uri(&concrete_uri)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        match expected_scope {
            RouteScope::Public => {
                public_routes.insert((method.as_str(), path));
                assert_eq!(
                    required_scope_explicit(method, path),
                    None,
                    "public route {method} {path} must not have a KeyScope"
                );
                assert_ne!(
                    resp.status(),
                    StatusCode::UNAUTHORIZED,
                    "public route {method} {path} must allow unauthenticated requests"
                );
                assert_ne!(
                    resp.status(),
                    StatusCode::NOT_FOUND,
                    "public route {method} {path} must be mounted on api::router()"
                );
            }
            RouteScope::Required(key_scope) => {
                protected_count += 1;
                assert_eq!(
                    required_scope_explicit(method, path),
                    Some(key_scope),
                    "protected scope mismatch for {method} {path}"
                );
                assert_eq!(
                    resp.status(),
                    StatusCode::UNAUTHORIZED,
                    "protected route {method} {path} ({concrete_uri}) must reject unauthenticated calls with 401"
                );
            }
        }
    }

    let expected_public =
        std::collections::BTreeSet::from([("GET", "/api/health"), ("GET", "/api/ready")]);
    assert_eq!(
        public_routes, expected_public,
        "public route allowlist must stay strictly {{/api/health, /api/ready}}"
    );
    assert!(
        protected_count > 0,
        "expected protected routes in REGISTERED_ROUTES"
    );

    // Unclassified routes and mismatched methods fail closed to Admin.
    assert_eq!(
        required_scope_explicit(&Method::POST, "/api/future-unclassified"),
        None
    );
    assert_eq!(
        required_scope(&Method::POST, "/api/future-unclassified"),
        KeyScope::Admin
    );
    assert_eq!(
        required_scope_explicit(&Method::HEAD, "/api/groups/build-command"),
        None
    );
    assert_eq!(
        required_scope(&Method::HEAD, "/api/groups/build-command"),
        KeyScope::Admin
    );
    let _ = std::fs::remove_dir_all(&ta.dir);
}

#[tokio::test]
async fn self_metrics_exposes_prometheus_and_json_behind_read_auth() {
    let ta = TestApp::builder("self-metrics")
        .scoped_key("viewer", KeyScope::Read)
        .scoped_key("boss", KeyScope::Admin)
        .recorded_metrics()
        .flare(Flare::cli(PathBuf::from("flare"), None, vec![]))
        .flare_version("0.22.0")
        .build();
    let read_secret = ta.key("viewer").to_owned();
    let (dir, router) = (ta.dir.clone(), ta.router.clone());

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
    let ta = TestApp::builder("cluster-prom")
        .scoped_key("grafana", KeyScope::Read)
        .recorded_metrics()
        .flare_version("0.22.0")
        .build();
    let read_secret = ta.key("grafana").to_owned();
    let (dir, router) = (ta.dir.clone(), ta.router.clone());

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
async fn audit_hardening_health_redaction_401_audit_and_stream_caps() {
    let store = Arc::new(crate::metrics::tests::recorded());
    store.set_stream_error_for_test("sensitive-internal-stderr-path".into());
    let ta = TestApp::builder("api-m3m4m5")
        .store(store)
        .flare_version("flare fake")
        .build();
    let (dir, app_arc, r, secret) = (
        ta.dir.clone(),
        ta.app.clone(),
        ta.router.clone(),
        ta.key.clone(),
    );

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
async fn state_directory_and_persisted_state_files_enforce_private_0700_0600_modes() {
    use std::os::unix::fs::PermissionsExt;

    let dir = temp_test_dir("state-perms");
    let cfg_dir = dir.join("cfg");
    let state_dir = cfg_dir.join("state");
    let ta = TestApp::builder("state-perms")
        .dir(cfg_dir)
        .state_dir(state_dir.clone())
        .with_config(|cfg| cfg.pre_start = vec!["true".into()])
        .build();
    let (app, r, admin) = (ta.app.clone(), ta.router.clone(), ta.key.clone());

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
        r#"{"enabled":true,"core_dir":"~/hyperflare/repos/hyperflare-inference","core_repo_url":"https://github.com/NVIDIA/hyperflare-inference.git","core_branch":"main","build_selene":true,"install_agent":true,"update_recipes":true,"recipes_nodes":"all","recipes_dir":"~/hyperflare/repos/hyperflare-recipes","recipes_repo_url":"https://github.com/local-inference-lab/hyperflare-recipes.git","recipes_branch":"main","build_timeout_seconds":1800}"#,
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
async fn cluster_and_metrics_endpoints_surface_and_clear_node_agent_info() {
    let store = Arc::new(crate::metrics::Store::new());
    store.ingest(&crate::flare::Sample {
        cluster: "sparks".into(),
        at: 10_000,
        nodes: vec![crate::flare::SampleNode {
            name: "spark-0".into(),
            reachable: true,
            error: None,
            gpus: vec![],
            groups: vec![],
            agent: Some(crate::flare::NodeAgentInfo {
                cli_version: Some("0.7.11".into()),
                os: Some("linux".into()),
                arch: Some("aarch64".into()),
                instance_id: Some("inst-xyz".into()),
                self_update: true,
                roce_transport: true,
            }),
        }],
    });
    let ta = TestApp::builder("agent-endpoints")
        .store(store.clone())
        .build();

    let (st, cluster) = get_json(&ta.router, "/api/cluster", Some(&ta.key)).await;
    assert_eq!(st, StatusCode::OK, "{cluster}");
    assert_eq!(cluster["nodes"][0]["agent"]["cli_version"], "0.7.11");
    assert_eq!(cluster["nodes"][0]["agent"]["roce_transport"], true);

    let (st, metrics) = get_json(&ta.router, "/api/metrics?window=60", Some(&ta.key)).await;
    assert_eq!(st, StatusCode::OK, "{metrics}");
    assert_eq!(
        metrics["nodes"]["spark-0"]["agent"]["instance_id"],
        "inst-xyz"
    );

    // Node becomes unreachable -> agent disappears from both endpoints.
    store.ingest(&crate::flare::Sample {
        cluster: "sparks".into(),
        at: 11_000,
        nodes: vec![crate::flare::SampleNode {
            name: "spark-0".into(),
            reachable: false,
            error: Some("timeout".into()),
            gpus: vec![],
            groups: vec![],
            agent: None,
        }],
    });
    let (_, cluster2) = get_json(&ta.router, "/api/cluster", Some(&ta.key)).await;
    assert!(cluster2["nodes"][0].get("agent").is_none(), "{cluster2}");
    let (_, metrics2) = get_json(&ta.router, "/api/metrics?window=60", Some(&ta.key)).await;
    assert!(
        metrics2["nodes"]["spark-0"].get("agent").is_none(),
        "{metrics2}"
    );
    ta.cleanup();
}
