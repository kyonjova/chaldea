use super::*;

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
