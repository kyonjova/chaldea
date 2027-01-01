use super::*;

#[tokio::test]
async fn idle_unload_effective_override_applies_live_and_reports_source_fields() {
    let mut cfg = OpenAiRouterConfig::default();
    cfg.hotswap.idle_unload_minutes = 15;
    let (app, dir) = make_test_app("idle-unload-override", cfg);
    assert_eq!(app.idle_unload.effective(15), 15);
    assert_eq!(
        idle_unload_tick(&app).await,
        IdleUnloadTickOutcome::StaleMetrics
    );

    // A runtime override of 0 disables the configured watchdog immediately.
    app.idle_unload.set(0).unwrap();
    assert_eq!(
        idle_unload_tick(&app).await,
        IdleUnloadTickOutcome::Disabled
    );
    let snap = app.openai.snapshot(&app);
    assert_eq!(snap["hotswap"]["idle_unload_minutes"], 0);
    assert_eq!(snap["hotswap"]["idle_unload_minutes_config"], 15);
    assert_eq!(snap["hotswap"]["idle_unload_minutes_override"], 0);

    // ...and a positive override enables it even when the configured value is 0.
    app.idle_unload.set(5).unwrap();
    assert_eq!(app.idle_unload.effective(0), 5);
    assert_eq!(
        idle_unload_tick(&app).await,
        IdleUnloadTickOutcome::StaleMetrics
    );
    app.idle_unload.clear().unwrap();
    let snap = app.openai.snapshot(&app);
    assert_eq!(snap["hotswap"]["idle_unload_minutes"], 15);
    assert!(snap["hotswap"]["idle_unload_minutes_override"].is_null());
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn standalone_idle_unload_respects_dwell_excludes_and_unloads_only_idle_group() {
    use std::os::unix::fs::PermissionsExt;

    let dir = std::env::temp_dir().join(format!(
        "chaldea-idle-unload-test-{}-{}",
        std::process::id(),
        now_millis()
    ));
    let state_dir = dir.join("state");
    std::fs::create_dir_all(&state_dir).unwrap();
    let cmd_log = dir.join("flare.log");

    let ls_json = serde_json::json!({
        "cluster": "sparks",
        "saved": [
            { "name": "active-tp2", "core": "/cores/a", "state": "running", "model": "Model-A", "url": "http://127.0.0.1:8001", "nodes": ["spark-0"] },
            { "name": "idle-tp2", "core": "/cores/b", "state": "running", "model": "Model-B", "url": "http://127.0.0.1:8002", "nodes": ["spark-1"] },
            { "name": "pinned-grp", "core": "/cores/c", "state": "running", "model": "Model-C", "url": "http://127.0.0.1:8003", "nodes": ["spark-2"] }
        ],
        "nodes": [
            { "name": "spark-0", "reachable": true, "groups": [{ "id": "l-a", "name": "active-tp2", "rank": 0, "running": true, "uptime_seconds": 600, "model": "Model-A" }] },
            { "name": "spark-1", "reachable": true, "groups": [{ "id": "l-b", "name": "idle-tp2", "rank": 0, "running": true, "uptime_seconds": 600, "model": "Model-B" }] },
            { "name": "spark-2", "reachable": true, "groups": [{ "id": "l-c", "name": "pinned-grp", "rank": 0, "running": true, "uptime_seconds": 600, "model": "Model-C" }] }
        ]
    })
    .to_string();

    let fake_flare = dir.join("fake-flare-unload.sh");
    std::fs::write(
        &fake_flare,
        format!(
            "#!/usr/bin/env bash\nset -euo pipefail\necho \"$*\" >> '{}'\nif [[ \"$*\" == *\" ls\"* ]]; then\ncat <<'JSON'\n{ls_json}\nJSON\nfi\n",
            cmd_log.display()
        ),
    )
    .unwrap();
    let mut perms = std::fs::metadata(&fake_flare).unwrap().permissions();
    perms.set_mode(0o755);
    std::fs::set_permissions(&fake_flare, perms).unwrap();

    // Standalone: BOTH openai.enabled and hotswap.enabled are false, only idle_unload_minutes is set.
    let cfg = Config {
        flare: fake_flare,
        openai: OpenAiRouterConfig {
            enabled: false,
            hotswap: OpenAiHotswapConfig {
                enabled: false,
                idle_unload_minutes: 15,
                min_dwell_seconds: 60,
                exclude_groups: vec!["pinned-grp".into()],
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

    let now_ms = 2_000_000_000u64;
    app.store.ingest(&Sample {
        cluster: "sparks".into(),
        at: now_ms,
        nodes: vec![
            SampleNode {
                name: "spark-0".into(),
                reachable: true,
                error: None,
                gpus: vec![],
                groups: vec![make_sample_group("active-tp2", "l-a", "Model-A", 0, 0)],
                agent: None,
            },
            SampleNode {
                name: "spark-1".into(),
                reachable: true,
                error: None,
                gpus: vec![],
                groups: vec![make_sample_group("idle-tp2", "l-b", "Model-B", 0, 0)],
                agent: None,
            },
            SampleNode {
                name: "spark-2".into(),
                reachable: true,
                error: None,
                gpus: vec![],
                groups: vec![make_sample_group("pinned-grp", "l-c", "Model-C", 0, 0)],
                agent: None,
            },
        ],
    });

    // While all groups are recently started (within min_dwell_seconds), returns NotIdleYet.
    app.store.set_group_activity_age_for_test(
        "active-tp2",
        Duration::from_secs(10),
        Duration::from_secs(10),
    );
    app.store.set_group_activity_age_for_test(
        "idle-tp2",
        Duration::from_secs(30),
        Duration::from_secs(20 * 60),
    );
    app.store.set_group_activity_age_for_test(
        "pinned-grp",
        Duration::from_secs(30 * 60),
        Duration::from_secs(30 * 60),
    );
    assert_eq!(
        idle_unload_tick(&app).await,
        IdleUnloadTickOutcome::NotIdleYet
    );

    // Once idle-tp2 is past dwell AND >= 15m idle, ONLY idle-tp2 is unloaded (pinned-grp excluded,
    // active-tp2 still fresh).
    app.store.set_group_activity_age_for_test(
        "idle-tp2",
        Duration::from_secs(25 * 60),
        Duration::from_secs(20 * 60),
    );
    assert_eq!(
        idle_unload_tick(&app).await,
        IdleUnloadTickOutcome::Triggered("idle-tp2".into())
    );
    assert_eq!(app.openai.hotswap_counters().idle_unloads, 1);

    // Wait briefly for the spawned control::stop task to invoke fake-flare.
    for _ in 0..40 {
        if app.control.running().is_none() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let log_text = std::fs::read_to_string(&cmd_log).unwrap_or_default();
    assert!(
        log_text.contains("stop idle-tp2"),
        "expected stop idle-tp2 in log: {log_text}"
    );
    assert!(
        !log_text.contains("stop active-tp2") && !log_text.contains("stop pinned-grp"),
        "unexpected stops in log: {log_text}"
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn max_loaded_groups_evicts_least_recently_used_disjoint_group_before_switch() {
    use std::os::unix::fs::PermissionsExt;

    let dir = std::env::temp_dir().join(format!(
        "chaldea-lru-evict-test-{}-{}",
        std::process::id(),
        now_millis()
    ));
    let state_dir = dir.join("state");
    std::fs::create_dir_all(&state_dir).unwrap();
    let cmd_log = dir.join("flare.log");
    let stopped_marker = dir.join("grp-old.stopped");

    let ls_before = serde_json::json!({
        "cluster": "sparks",
        "saved": [
            { "name": "grp-old", "core": "/cores/old", "state": "running", "model": "Model-Old", "url": "http://127.0.0.1:8001", "nodes": ["spark-0"] },
            { "name": "grp-fresh", "core": "/cores/fresh", "state": "running", "model": "Model-Fresh", "url": "http://127.0.0.1:8002", "nodes": ["spark-1"] },
            { "name": "grp-new", "core": "/cores/new", "state": "stopped", "model": "Model-New", "url": "http://127.0.0.1:8003", "nodes": ["spark-2"] }
        ],
        "nodes": [
            { "name": "spark-0", "reachable": true, "groups": [{ "id": "l-old", "name": "grp-old", "rank": 0, "running": true, "uptime_seconds": 500, "model": "Model-Old" }] },
            { "name": "spark-1", "reachable": true, "groups": [{ "id": "l-fresh", "name": "grp-fresh", "rank": 0, "running": true, "uptime_seconds": 500, "model": "Model-Fresh" }] },
            { "name": "spark-2", "reachable": true, "groups": [] }
        ]
    })
    .to_string();
    let ls_after_stop = serde_json::json!({
        "cluster": "sparks",
        "saved": [
            { "name": "grp-old", "core": "/cores/old", "state": "stopped", "model": "Model-Old", "url": "http://127.0.0.1:8001", "nodes": ["spark-0"] },
            { "name": "grp-fresh", "core": "/cores/fresh", "state": "running", "model": "Model-Fresh", "url": "http://127.0.0.1:8002", "nodes": ["spark-1"] },
            { "name": "grp-new", "core": "/cores/new", "state": "stopped", "model": "Model-New", "url": "http://127.0.0.1:8003", "nodes": ["spark-2"] }
        ],
        "nodes": [
            { "name": "spark-0", "reachable": true, "groups": [] },
            { "name": "spark-1", "reachable": true, "groups": [{ "id": "l-fresh", "name": "grp-fresh", "rank": 0, "running": true, "uptime_seconds": 500, "model": "Model-Fresh" }] },
            { "name": "spark-2", "reachable": true, "groups": [] }
        ]
    })
    .to_string();

    let fake_flare = dir.join("fake-flare-lru.sh");
    std::fs::write(
        &fake_flare,
        format!(
            "#!/usr/bin/env bash\nset -euo pipefail\necho \"$*\" >> '{}'\nif [[ \"$*\" == *\" stop grp-old\"* ]]; then\n  touch '{}'\n  exit 0\nfi\nif [[ \"$*\" == *\" ls\"* ]]; then\n  if [[ -f '{}' ]]; then\n    cat <<'JSON'\n{ls_after_stop}\nJSON\n  else\n    cat <<'JSON'\n{ls_before}\nJSON\n  fi\n  exit 0\nfi\nif [[ \"$*\" == *\" run \"* ]]; then\n  echo \"group l-new started; once loaded, rank zero on spark-2 serves http://127.0.0.1:8003\" >&2\n  exit 0\nfi\n",
            cmd_log.display(),
            stopped_marker.display(),
            stopped_marker.display(),
        ),
    )
    .unwrap();
    let mut perms = std::fs::metadata(&fake_flare).unwrap().permissions();
    perms.set_mode(0o755);
    std::fs::set_permissions(&fake_flare, perms).unwrap();

    let cfg = Config {
        flare: fake_flare,
        openai: OpenAiRouterConfig {
            enabled: true,
            hotswap: OpenAiHotswapConfig {
                enabled: true,
                include_saved_groups: true,
                max_loaded_groups: 2,
                min_dwell_seconds: 0,
                drain_timeout_seconds: 0,
                swap_timeout_seconds: 15,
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

    let now_ms = now_millis();
    app.store.ingest(&Sample {
        cluster: "sparks".into(),
        at: now_ms,
        nodes: vec![
            SampleNode {
                name: "spark-0".into(),
                reachable: true,
                error: None,
                gpus: vec![],
                groups: vec![make_sample_group("grp-old", "l-old", "Model-Old", 0, 0)],
                agent: None,
            },
            SampleNode {
                name: "spark-1".into(),
                reachable: true,
                error: None,
                gpus: vec![],
                groups: vec![make_sample_group(
                    "grp-fresh",
                    "l-fresh",
                    "Model-Fresh",
                    0,
                    0,
                )],
                agent: None,
            },
        ],
    });
    app.store.set_group_activity_age_for_test(
        "grp-old",
        Duration::from_secs(600),
        Duration::from_secs(300),
    );
    app.store.set_group_activity_age_for_test(
        "grp-fresh",
        Duration::from_secs(600),
        Duration::from_secs(5),
    );

    // Background watcher: when grp-old stops, ingest a sample reflecting grp-old stopped and grp-new serving.
    let store_bg = app.store.clone();
    let marker_bg = stopped_marker.clone();
    let bg = tokio::spawn(async move {
        for _ in 0..80 {
            if marker_bg.exists() {
                let t = now_millis();
                store_bg.ingest(&Sample {
                    cluster: "sparks".into(),
                    at: t,
                    nodes: vec![
                        SampleNode {
                            name: "spark-0".into(),
                            reachable: true,
                            error: None,
                            gpus: vec![],
                            groups: vec![],
                            agent: None,
                        },
                        SampleNode {
                            name: "spark-1".into(),
                            reachable: true,
                            error: None,
                            gpus: vec![],
                            groups: vec![make_sample_group(
                                "grp-fresh",
                                "l-fresh",
                                "Model-Fresh",
                                0,
                                0,
                            )],
                            agent: None,
                        },
                        SampleNode {
                            name: "spark-2".into(),
                            reachable: true,
                            error: None,
                            gpus: vec![],
                            groups: vec![make_sample_group("grp-new", "l-new", "Model-New", 0, 0)],
                            agent: None,
                        },
                    ],
                });
                store_bg.set_group_url_hint("grp-new".into(), "http://127.0.0.1:8003".into());
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    });

    let (tx, mut rx) = watch::channel(None);
    let guard = InFlightSwapGuard {
        slot: app.openai.in_flight_swap.clone(),
        done_tx: tx,
        finished: false,
    };
    run_hotswap_task_with_grace(
        app.clone(),
        "grp-new".into(),
        Some("Model-New".into()),
        "request",
        "openai-hotswap",
        Duration::from_secs(2),
        None,
        guard,
    )
    .await;
    let _ = bg.await;

    assert_eq!(rx.borrow_and_update().clone(), Some(SwapOutcome::Ready));
    assert_eq!(app.openai.hotswap_counters().lru_evictions, 1);
    let log_text = std::fs::read_to_string(&cmd_log).unwrap_or_default();
    assert!(
        log_text.contains("stop grp-old"),
        "expected LRU stop of grp-old in log: {log_text}"
    );
    assert!(
        !log_text.contains("stop grp-fresh"),
        "must not evict fresher grp-fresh: {log_text}"
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn idle_unload_exempts_idle_return_group_checks_liveness_and_fleet_guards() {
    let dir = std::env::temp_dir().join(format!(
        "chaldea-idle-unload-guards-{}-{}",
        std::process::id(),
        now_millis()
    ));
    let state_dir = dir.join("state");
    std::fs::create_dir_all(&state_dir).unwrap();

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
                allowed_groups: vec!["baseline".into(), "aux".into()],
                idle_return_group: Some("baseline".into()),
                idle_return_seconds: 600,
                idle_unload_minutes: 15,
                min_dwell_seconds: 60,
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
    let flare = Flare::cli(cfg.flare.clone(), None, Vec::new());
    let keys = Keys::open(&dir).unwrap();
    let app = Arc::new(App::new(
        cfg,
        flare,
        Arc::new(Store::new()),
        keys,
        None,
        state_dir,
    ));

    let sample = Sample {
        cluster: "sparks".into(),
        at: now_millis(),
        nodes: vec![SampleNode {
            name: "spark-0".into(),
            reachable: true,
            error: None,
            gpus: vec![],
            groups: vec![make_sample_group("baseline", "l-base", "Base-Model", 0, 0)],
            agent: None,
        }],
    };
    // 1. Fallback sample does NOT mark the watch stream alive -> StaleMetrics.
    app.store.ingest_fallback(&sample);
    app.store.set_group_activity_age_for_test(
        "baseline",
        Duration::from_secs(3600),
        Duration::from_secs(3600),
    );
    assert_eq!(
        idle_unload_tick(&app).await,
        IdleUnloadTickOutcome::StaleMetrics
    );

    // 2. Live watch sample with active Quiet Hours -> Blocked.
    app.store.ingest(&sample);
    app.store.set_group_activity_age_for_test(
        "baseline",
        Duration::from_secs(3600),
        Duration::from_secs(3600),
    );
    assert_eq!(idle_unload_tick(&app).await, IdleUnloadTickOutcome::Blocked);

    // 3. Snooze Quiet Hours, simulate UPS on-battery -> Blocked.
    let _ = app.quiet_hours.set_snooze(true);
    let mut ob_vars = BTreeMap::new();
    ob_vars.insert("ups.status".into(), "OB DISCHRG".into());
    ob_vars.insert("battery.charge".into(), "80".into());
    app.ups
        .set_reading_for_test(crate::ups::UpsReading::from_vars(&ob_vars));
    assert_eq!(idle_unload_tick(&app).await, IdleUnloadTickOutcome::Blocked);

    // 4. Restore mains power, hold FleetLease -> Blocked.
    let mut ol_vars = BTreeMap::new();
    ol_vars.insert("ups.status".into(), "OL".into());
    ol_vars.insert("battery.charge".into(), "100".into());
    app.ups
        .set_reading_for_test(crate::ups::UpsReading::from_vars(&ol_vars));
    let _lease = app
        .fleet_lease
        .try_acquire("maintenance", "test-lease")
        .unwrap();
    assert_eq!(idle_unload_tick(&app).await, IdleUnloadTickOutcome::Blocked);
    drop(_lease);

    // 5. All guards clear with only idle_return_group running -> idle_return_group is exempt
    //    from idle_unload_minutes so it never thrash-loops against idle_return_tick.
    assert_eq!(
        idle_unload_tick(&app).await,
        IdleUnloadTickOutcome::NoRunningGroups
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn select_lru_victims_filters_dwell_prioritizes_idle_and_protects_unknown_groups() {
    use crate::flare::{Ls, LsNode, Run, Saved};
    use crate::metrics::RunningGroupActivity;

    let ls = Ls {
        cluster: "sparks".into(),
        saved: vec![
            Saved {
                name: "grp-a".into(),
                core: "/cores/a".into(),
                state: "running".into(),
                model: None,
                url: None,
                nodes: vec!["spark-0".into()],
            },
            Saved {
                name: "grp-b".into(),
                core: "/cores/b".into(),
                state: "running".into(),
                model: None,
                url: None,
                nodes: vec!["spark-1".into()],
            },
            Saved {
                name: "grp-c".into(),
                core: "/cores/c".into(),
                state: "stopped".into(),
                model: None,
                url: None,
                nodes: vec!["spark-2".into()],
            },
            Saved {
                name: "grp-all-nodes".into(),
                core: "/cores/all".into(),
                state: "stopped".into(),
                model: None,
                url: None,
                nodes: vec![],
            },
        ],
        nodes: vec![
            LsNode {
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
                    uptime_seconds: 10,
                    model: None,
                }],
                agent: None,
            },
            LsNode {
                name: "spark-1".into(),
                reachable: true,
                error: None,
                groups: vec![Run {
                    id: "l-b".into(),
                    name: "grp-b".into(),
                    rank: 0,
                    running: true,
                    sleeping: false,
                    sleep_level: None,
                    exit: None,
                    uptime_seconds: 600,
                    model: None,
                }],
                agent: None,
            },
        ],
    };

    let empty_ex = BTreeSet::new();
    // 1. grp-a is inside min_dwell (10s < 60s), grp-b is past dwell (600s) -> must skip grp-a and
    //    evict grp-b instead of failing with 503.
    let activity = vec![
        RunningGroupActivity {
            group: "grp-a".into(),
            serving: true,
            sleeping: false,
            active_requests: 0,
            pending_requests: 0,
            started_elapsed: Duration::from_secs(10),
            idle_elapsed: Duration::from_secs(10),
        },
        RunningGroupActivity {
            group: "grp-b".into(),
            serving: true,
            sleeping: false,
            active_requests: 0,
            pending_requests: 0,
            started_elapsed: Duration::from_secs(600),
            idle_elapsed: Duration::from_secs(5),
        },
    ];
    let picked = select_lru_victims(
        &ls,
        "grp-c",
        2,
        Duration::from_secs(60),
        &empty_ex,
        &activity,
        None,
        |_| 0,
    )
    .expect("must skip in-dwell grp-a and pick grp-b");
    assert_eq!(picked, vec!["grp-b"]);

    // 2. When grp-a is missing from Store (unknown externally launched group), treat as just-started
    //    so dwell protects it and grp-b is selected instead.
    let only_b = vec![activity[1].clone()];
    let picked_unknown = select_lru_victims(
        &ls,
        "grp-c",
        2,
        Duration::from_secs(60),
        &empty_ex,
        &only_b,
        None,
        |_| 0,
    )
    .expect("unknown grp-a protected by dwell");
    assert_eq!(picked_unknown, vec!["grp-b"]);

    // 3. Idle survivor is evicted ahead of busy survivor even if the busy survivor is older.
    let busy_vs_idle = vec![
        RunningGroupActivity {
            group: "grp-a".into(),
            serving: true,
            sleeping: false,
            active_requests: 1,
            pending_requests: 0,
            started_elapsed: Duration::from_secs(1000),
            idle_elapsed: Duration::from_secs(500),
        },
        RunningGroupActivity {
            group: "grp-b".into(),
            serving: true,
            sleeping: false,
            active_requests: 0,
            pending_requests: 0,
            started_elapsed: Duration::from_secs(1000),
            idle_elapsed: Duration::from_secs(10),
        },
    ];
    let picked_idle = select_lru_victims(
        &ls,
        "grp-c",
        2,
        Duration::from_secs(60),
        &empty_ex,
        &busy_vs_idle,
        None,
        |_| 0,
    )
    .expect("idle victim preferred over busy");
    assert_eq!(picked_idle, vec!["grp-b"]);

    // 4. All candidates excluded -> returns clean refusal.
    let all_ex = BTreeSet::from(["grp-a".to_owned(), "grp-b".to_owned()]);
    assert!(
        select_lru_victims(
            &ls,
            "grp-c",
            2,
            Duration::from_secs(60),
            &all_ex,
            &activity,
            None,
            |_| 0,
        )
        .is_err()
    );

    // 5. Target with empty `nodes` overlaps all running groups (matching `control::holders`), so
    //    zero extra LRU stops are needed.
    let empty_nodes_picked = select_lru_victims(
        &ls,
        "grp-all-nodes",
        1,
        Duration::from_secs(60),
        &empty_ex,
        &activity,
        None,
        |_| 0,
    )
    .expect("empty target nodes overlaps all holders");
    assert!(empty_nodes_picked.is_empty());
}

#[tokio::test]
async fn standalone_idle_unload_sleep_action_sleeps_idle_group_with_auto_level() {
    use std::os::unix::fs::PermissionsExt;

    let dir = std::env::temp_dir().join(format!(
        "chaldea-idle-sleep-test-{}-{}",
        std::process::id(),
        now_millis()
    ));
    let state_dir = dir.join("state");
    std::fs::create_dir_all(&state_dir).unwrap();
    let cmd_log = dir.join("flare.log");
    let ls_json = serde_json::json!({
        "cluster": "sparks",
        "saved": [{ "name": "sleepy", "core": "/cores/a", "state": "running", "model": "Model-A", "url": "http://127.0.0.1:8001", "nodes": ["spark-0"] }],
        "nodes": [{ "name": "spark-0", "reachable": true, "groups": [{ "id": "l-a", "name": "sleepy", "rank": 0, "running": true, "sleeping": false, "uptime_seconds": 600, "model": "Model-A" }] }]
    })
    .to_string();
    let fake_flare = dir.join("fake-flare-sleep.sh");
    std::fs::write(
        &fake_flare,
        format!(
            "#!/usr/bin/env bash\nset -euo pipefail\necho \"$*\" >> '{}'\nif [[ \"$*\" == *\" ls\"* ]]; then\ncat <<'JSON'\n{ls_json}\nJSON\nfi\n",
            cmd_log.display()
        ),
    )
    .unwrap();
    let mut perms = std::fs::metadata(&fake_flare).unwrap().permissions();
    perms.set_mode(0o755);
    std::fs::set_permissions(&fake_flare, perms).unwrap();

    let cfg = Config {
        flare: fake_flare,
        openai: OpenAiRouterConfig {
            enabled: false,
            hotswap: OpenAiHotswapConfig {
                enabled: false,
                idle_unload_minutes: 15,
                idle_unload_action: crate::config::IdleUnloadAction::Sleep,
                idle_unload_sleep_level: crate::control::SleepLevel::Auto,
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
    app.store.ingest(&Sample {
        cluster: "sparks".into(),
        at: 2_000_000_000u64,
        nodes: vec![SampleNode {
            name: "spark-0".into(),
            reachable: true,
            error: None,
            gpus: vec![crate::flare::Gpu {
                index: 0,
                name: "NVIDIA GB10".into(),
                revision: "gb10".into(),
                memory_total: 1,
                memory_free: 1,
                utilization: None,
                memory_utilization: None,
                temperature: None,
                clock_mhz: None,
                group: Some("sleepy".into()),
                integrated: Some(true),
            }],
            groups: vec![make_sample_group("sleepy", "l-a", "Model-A", 0, 0)],
            agent: None,
        }],
    });
    app.store.set_group_activity_age_for_test(
        "sleepy",
        Duration::from_secs(20 * 60),
        Duration::from_secs(20 * 60),
    );
    assert_eq!(
        idle_unload_tick(&app).await,
        IdleUnloadTickOutcome::Triggered("sleepy".into())
    );
    assert_eq!(app.openai.hotswap_counters().idle_unloads, 1);
    for _ in 0..40 {
        if app.control.running().is_none() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let log_text = std::fs::read_to_string(&cmd_log).unwrap_or_default();
    assert!(
        log_text.contains("sleep --level 2 --timeout 30 sleepy"),
        "expected auto sleep at level 2 in log: {log_text}"
    );
    assert!(
        !log_text.contains("stop sleepy"),
        "unexpected stop: {log_text}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn idle_watchdogs_defer_for_inflight_and_grpc_reading_guards() {
    use crate::flare::Saved;

    let mut cfg = OpenAiRouterConfig {
        enabled: true,
        require_auth: false,
        ..OpenAiRouterConfig::default()
    };
    cfg.hotswap.enabled = true;
    cfg.hotswap.allowed_groups = vec!["baseline".into(), "worker".into()];
    cfg.hotswap.idle_return_group = Some("baseline".into());
    cfg.hotswap.idle_return_seconds = 10;
    cfg.hotswap.idle_unload_minutes = 5;
    cfg.hotswap.min_dwell_seconds = 0;

    let (app, dir) = make_test_app("idle-watchdogs-inflight-guards", cfg);
    app.store.set_saved_groups(&[
        Saved {
            name: "baseline".into(),
            core: "/cores/base".into(),
            state: "stopped".into(),
            model: Some("Base-Model".into()),
            url: None,
            nodes: vec!["spark-0".into()],
        },
        Saved {
            name: "worker".into(),
            core: "/cores/worker".into(),
            state: "running".into(),
            model: Some("Worker-Model".into()),
            url: Some("http://127.0.0.1:9".into()),
            nodes: vec!["spark-0".into()],
        },
    ]);
    seed_serving_group(
        &app.store,
        "worker",
        "Worker-Model",
        "http://127.0.0.1:9",
        0,
        0,
    );
    app.store.set_group_activity_age_for_test(
        "worker",
        Duration::from_secs(600),
        Duration::from_secs(600),
    );

    let future_now_ms = now_millis() + 600_000;

    // 1. Pre-header / non-streaming HTTP request holding `InflightGuard` (with `active_streams == 0`
    //    and `store.total_active_requests() == 0`) must block `idle_return_tick` with `ActiveTraffic`.
    {
        let _inflight = app.openai.acquire_inflight("worker");
        assert_eq!(
            idle_return_tick(&app, future_now_ms).await,
            IdleReturnTickOutcome::ActiveTraffic
        );
    }

    // 2. Unary / server-streaming gRPC request still reading its initial request frame
    //    (`GrpcReadingGuard` held prior to group resolution) must block BOTH `idle_return_tick`
    //    and `idle_unload_tick` with `ActiveTraffic`.
    {
        let _grpc_reading = app.openai.acquire_grpc_reading();
        assert_eq!(
            idle_return_tick(&app, future_now_ms).await,
            IdleReturnTickOutcome::ActiveTraffic
        );
        assert_eq!(
            idle_unload_tick(&app).await,
            IdleUnloadTickOutcome::ActiveTraffic
        );
    }

    let _ = std::fs::remove_dir_all(&dir);
}
