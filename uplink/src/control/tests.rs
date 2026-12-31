use super::*;

#[test]
fn the_launch_is_read_from_the_started_line() {
    let lines: Vec<String> = [
        "placement of glm53f (gb10, 2 hosts):",
        "group glm53f-20261119T035303Z-f95d: 2 ranks, rendezvous 198.51.100.10:29800",
        "group glm53f-20261119T035303Z-f95d started; once loaded, rank zero on spark-0 serves http://spark-0:7777",
    ]
    .iter()
    .map(|line| (*line).to_owned())
    .collect();
    assert_eq!(
        started_launch(&lines).as_deref(),
        Some("glm53f-20261119T035303Z-f95d")
    );
    assert_eq!(started_url(&lines).as_deref(), Some("http://spark-0:7777"));
    assert_eq!(
        started_url(&[
            "group x-1 started; once loaded, rank zero on spark-0 serves spark-0:7777".into()
        ]),
        None,
        "bare host:port without http:// scheme must be rejected"
    );
    assert_eq!(started_launch(&lines[..2]), None);
    assert_eq!(
        last_error(&lines[..1]),
        "placement of glm53f (gb10, 2 hosts):"
    );
}

#[test]
fn holders_are_the_running_groups_on_the_targets_nodes() {
    let ls: Ls = serde_json::from_str(include_str!(
        "../../tests/fixtures/captures/flare-20261119T035209Z/ls.json"
    ))
    .unwrap();
    assert_eq!(holders(&ls, &[]), ["glm53f"]);
    assert_eq!(holders(&ls, &["spark-1".to_owned()]), ["glm53f"]);
    assert!(holders(&ls, &["elsewhere".to_owned()]).is_empty());
    assert!(running(&ls, "glm53f"));
    assert!(!running(&ls, "mimo26f"));
    let stopped: Ls = serde_json::from_str(include_str!(
        "../../tests/fixtures/captures/flare-20261119T035209Z/ls-stopped.json"
    ))
    .unwrap();
    assert!(holders(&stopped, &[]).is_empty());
}

#[test]
fn one_operation_runs_at_a_time() {
    let control = Control::default();
    let (first, _rx) = control
        .begin(
            OperationKind::Switch,
            "mimo26f",
            vec!["glm53f".into()],
            OperationPhase::Stopping,
            None,
            "aurora",
        )
        .unwrap();
    assert_eq!(
        (first.id, first.state, first.phase),
        (1, OperationState::Running, OperationPhase::Stopping)
    );
    let busy = control
        .begin(
            OperationKind::Stop,
            "glm53f",
            Vec::new(),
            OperationPhase::Stopping,
            None,
            "aurora",
        )
        .unwrap_err();
    assert_eq!(busy.id, 1);
    control.update(1, |operation| operation.state = OperationState::Failed);
    let (second, _rx2) = control
        .begin(
            OperationKind::Start,
            "glm53f",
            Vec::new(),
            OperationPhase::Preparing,
            None,
            "aurora",
        )
        .unwrap();
    assert_eq!((second.id, second.phase), (2, OperationPhase::Preparing));
    for n in 0..LOG_LINES + 5 {
        control.log(2, format!("line {n}"));
    }
    let snapshot = control.snapshot().unwrap();
    assert_eq!(snapshot.log_seq, (LOG_LINES + 5) as u64);
    let log = snapshot.log;
    assert_eq!(log.len(), LOG_LINES);
    assert_eq!(log[0], "line 5");
}

#[test]
fn builds_validated_flare_orbit_run_commands_with_nodes_and_persistence() {
    let spec = OrbitRunSpec {
        core: "JMNI-Labs/Qwen3.8-Flash-Next-CSF-QAD-FLARE@gb10-tp2".into(),
        nodes: vec!["spark-2".into(), "spark-3".into()],
        name: Some("qwen38".into()),
        persistent: true,
        port: Some(7778),
        served_model_name: Some("Qwen3.8-Flash-Next".into()),
        embedding_table_storage: Some("ram".into()),
        mtp_draft_tokens: Some(7),
        mtp_adaptive_verification: Some(true),
        mtp_adaptive_verification_alpha: Some(0.5),
        lossless_kv_compression: Some("gpu".into()),
        audio_voices_dir: Some("/home/operator/flare-voices".into()),
        sleep_on_idle: Some("30m".into()),
        sleep_on_idle_level: Some("auto".into()),
        wake_on_request: true,
        ..OrbitRunSpec::default()
    };
    let built = build_orbit_run(&spec, Some("sparks"), &TopologyConfig::default()).unwrap();
    assert!(built.command.contains("--nodes spark-2,spark-3"));
    assert!(!built.command.contains("--cluster"));
    assert!(
        built
            .command
            .contains("--name qwen38 --persistent --detach")
    );
    assert!(built.command.contains("--embedding-table-storage ram"));
    assert!(built.command.contains("--mtp-draft-tokens 7"));
    assert!(built.command.contains("--lossless-kv-compression gpu"));
    assert!(
        built
            .command
            .contains("--audio-voices-dir /home/operator/flare-voices")
    );
    assert!(built.command.contains("--sleep-on-idle 30m"));
    assert!(built.command.contains("--sleep-on-idle-level auto"));
    assert!(built.command.contains("--wake-on-request"));
    assert!(built.warnings.is_empty());

    for bad_dir in [
        "relative/voices",
        "/tmp/../voices",
        "/tmp/with space",
        "-bad",
    ] {
        let bad = OrbitRunSpec {
            core: "org/model@gb10".into(),
            audio_voices_dir: Some(bad_dir.into()),
            ..OrbitRunSpec::default()
        };
        assert!(
            build_orbit_run(&bad, None, &TopologyConfig::default()).is_err(),
            "invalid audio_voices_dir must be rejected: {bad_dir}"
        );
    }

    for bad_duration in ["0s", "soon", "5x", "-5m", "1.5h", ""] {
        let bad = OrbitRunSpec {
            core: "org/model@gb10".into(),
            sleep_on_idle: Some(bad_duration.into()),
            ..OrbitRunSpec::default()
        };
        let result = build_orbit_run(&bad, None, &TopologyConfig::default());
        if bad_duration.is_empty() {
            assert!(result.is_ok(), "empty sleep_on_idle is ignored");
        } else {
            assert!(
                result.is_err(),
                "invalid sleep_on_idle must be rejected: {bad_duration}"
            );
        }
    }
    let bad_level = OrbitRunSpec {
        core: "org/model@gb10".into(),
        sleep_on_idle_level: Some("level3".into()),
        ..OrbitRunSpec::default()
    };
    assert!(build_orbit_run(&bad_level, None, &TopologyConfig::default()).is_err());

    // Validated `allow_origins` emits repeatable `--allow-origin <origin>` and rejects invalid inputs.
    let with_origins = OrbitRunSpec {
        core: "org/model@gb10".into(),
        allow_origins: vec![
            "https://webui.example.com".into(),
            "http://192.0.2.10:3000".into(),
            "http://[::1]:8080".into(),
            "https://localhost".into(),
        ],
        ..OrbitRunSpec::default()
    };
    let built_origins = build_orbit_run(&with_origins, None, &TopologyConfig::default()).unwrap();
    assert!(
        built_origins
            .command
            .contains("--allow-origin https://webui.example.com --allow-origin http://192.0.2.10:3000 --allow-origin http://[::1]:8080 --allow-origin https://localhost"),
        "expected repeatable --allow-origin flags, got: {}",
        built_origins.command
    );

    // Exactly 16 unique origins succeed; 17 fails.
    let sixteen: Vec<String> = (1..=16)
        .map(|i| format!("https://app-{i}.example.com"))
        .collect();
    assert!(
        build_orbit_run(
            &OrbitRunSpec {
                core: "org/model@gb10".into(),
                allow_origins: sixteen,
                ..OrbitRunSpec::default()
            },
            None,
            &TopologyConfig::default()
        )
        .is_ok()
    );
    let seventeen: Vec<String> = (1..=17)
        .map(|i| format!("https://app-{i}.example.com"))
        .collect();
    assert!(
        build_orbit_run(
            &OrbitRunSpec {
                core: "org/model@gb10".into(),
                allow_origins: seventeen,
                ..OrbitRunSpec::default()
            },
            None,
            &TopologyConfig::default()
        )
        .is_err()
    );

    // Duplicates (including case differences in scheme/host) are rejected.
    assert!(
        build_orbit_run(
            &OrbitRunSpec {
                core: "org/model@gb10".into(),
                allow_origins: vec![
                    "https://webui.example.com".into(),
                    "HTTPS://WEBUI.EXAMPLE.COM".into(),
                ],
                ..OrbitRunSpec::default()
            },
            None,
            &TopologyConfig::default()
        )
        .is_err()
    );

    // Invalid origins are rejected.
    for bad_origin in [
        "",
        "null",
        "*",
        "https://*",
        "https://*.example.com",
        "ftp://example.com",
        "webui.example.com",
        "https://webui.example.com/",
        "https://webui.example.com/api",
        "https://webui.example.com?a=1",
        "https://webui.example.com#frag",
        "https://user:pass@webui.example.com",
        "https://webui.example.com:0",
        "https://webui.example.com:99999",
        "https://webui.example.com:",
        "https://webui .example.com",
        "https://webui.example.com\n",
        "http://::1:8080",
        "http://[not-ipv6]:8080",
    ] {
        let res = build_orbit_run(
            &OrbitRunSpec {
                core: "org/model@gb10".into(),
                allow_origins: vec![bad_origin.into()],
                ..OrbitRunSpec::default()
            },
            None,
            &TopologyConfig::default(),
        );
        assert!(
            res.is_err(),
            "invalid allow_origin must be rejected: {bad_origin:?}"
        );
    }

    // Raw `--allow-origin` in `extra_args` is blocked in favor of `allow_origins`.
    for raw in ["--allow-origin", "--allow-origin=https://webui.example.com"] {
        assert!(
            build_orbit_run(
                &OrbitRunSpec {
                    core: "org/model@gb10".into(),
                    extra_args: vec![raw.into()],
                    ..OrbitRunSpec::default()
                },
                None,
                &TopologyConfig::default()
            )
            .is_err(),
            "expected extra_args '{raw}' to be blocked"
        );
    }

    // `persistent = true` requires a group name.
    let bad = OrbitRunSpec {
        core: "org/model@gb10".into(),
        persistent: true,
        ..OrbitRunSpec::default()
    };
    assert!(build_orbit_run(&bad, None, &TopologyConfig::default()).is_err());

    // Rejects shell injection in core/node names.
    let inject = OrbitRunSpec {
        core: "org/model;rm -rf /".into(),
        ..OrbitRunSpec::default()
    };
    assert!(build_orbit_run(&inject, None, &TopologyConfig::default()).is_err());

    // Closed 4-Spark ring topology (`0 - 1 - 2 - 3 - 0`) + shared `/mnt/models` mount.
    let ring = TopologyConfig {
        kind: TopologyKind::Ring,
        nodes: vec![
            "spark-0".into(),
            "spark-1".into(),
            "spark-2".into(),
            "spark-3".into(),
        ],
        shared_models_mount: Some(std::path::PathBuf::from("/mnt/models")),
    };
    // TP2 adjacent pair (including wrap-around 3 -> 0) uses direct mode;
    // default `read_in_place = false` keeps the path unprefixed so Orbit stages to local NVMe,
    // while `read_in_place = true` prefixes `<rank0>:`.
    let tp2_stage = build_orbit_run(
        &OrbitRunSpec {
            core: "/mnt/models/qwen/model.safetensors".into(),
            nodes: vec!["spark-3".into(), "spark-0".into()],
            ..OrbitRunSpec::default()
        },
        None,
        &ring,
    )
    .unwrap();
    assert_eq!(tp2_stage.roce_flag, None);
    assert_eq!(tp2_stage.transport, "direct");
    assert_eq!(tp2_stage.args[0], "/mnt/models/qwen/model.safetensors");
    assert!(
        tp2_stage
            .warnings
            .iter()
            .any(|w| w.contains("cold storage"))
    );

    let tp2 = build_orbit_run(
        &OrbitRunSpec {
            core: "/mnt/models/qwen/model.safetensors".into(),
            nodes: vec!["spark-3".into(), "spark-0".into()],
            read_in_place: true,
            ..OrbitRunSpec::default()
        },
        None,
        &ring,
    )
    .unwrap();
    assert_eq!(tp2.roce_flag, None);
    assert_eq!(tp2.transport, "direct");
    assert_eq!(tp2.args[0], "spark-3:/mnt/models/qwen/model.safetensors");

    // Diagonal pair (0 <-> 2) has no direct CX-7 cable and is rejected in auto mode.
    assert!(
        build_orbit_run(
            &OrbitRunSpec {
                core: "org/model@gb10-tp2".into(),
                nodes: vec!["spark-0".into(), "spark-2".into()],
                ..OrbitRunSpec::default()
            },
            None,
            &ring,
        )
        .is_err()
    );

    // TP3 contiguous arc (3 -> 0 -> 1) on a 4-node ring selects `--roce-chain` automatically
    // and rejects explicit `--roce-ring`.
    let tp3 = build_orbit_run(
        &OrbitRunSpec {
            core: "org/model@gb10-tp3".into(),
            nodes: vec!["spark-3".into(), "spark-0".into(), "spark-1".into()],
            ..OrbitRunSpec::default()
        },
        None,
        &ring,
    )
    .unwrap();
    assert_eq!(tp3.roce_flag.as_deref(), Some("--roce-chain"));
    assert!(tp3.command.contains("--roce-chain"));
    assert!(
        build_orbit_run(
            &OrbitRunSpec {
                core: "org/model@gb10-tp3".into(),
                nodes: vec!["spark-0".into(), "spark-1".into(), "spark-2".into()],
                roce_topology: Some("ring".into()),
                ..OrbitRunSpec::default()
            },
            None,
            &ring,
        )
        .is_err()
    );

    // Full TP4 ring selects `--roce-ring` automatically.
    let tp4 = build_orbit_run(
        &OrbitRunSpec {
            core: "org/model@gb10-tp4".into(),
            nodes: ring.nodes.clone(),
            ..OrbitRunSpec::default()
        },
        None,
        &ring,
    )
    .unwrap();
    assert_eq!(tp4.roce_flag.as_deref(), Some("--roce-ring"));
    assert!(tp4.command.contains("--roce-ring"));

    // Placement solver: with spark-0 & spark-1 busy, only `spark-2, spark-3` is a valid TP2 slice;
    // with only spark-3 busy, `spark-0-spark-1-spark-2` is the sole valid TP3 chain slice.
    let tp2_free = compute_placements(
        &ring,
        &ring.nodes,
        &["spark-0".into(), "spark-1".into()],
        2,
        &[7777],
    );
    assert_eq!(tp2_free.len(), 1);
    assert_eq!(tp2_free[0].nodes, vec!["spark-2", "spark-3"]);
    assert_eq!(tp2_free[0].port_suggestion, 7778);

    let tp3_free = compute_placements(&ring, &ring.nodes, &["spark-3".into()], 3, &[]);
    assert_eq!(tp3_free.len(), 1);
    assert_eq!(tp3_free[0].nodes, vec!["spark-0", "spark-1", "spark-2"]);
    assert_eq!(tp3_free[0].roce_flag.as_deref(), Some("--roce-chain"));

    // Thermal throttle detection picks up HW-THERM/SW-THERM and ignores PWR-CAP.
    let live = json!({
        "nodes": {
            "spark-0": {
                "gpus": [
                    {"index": 0, "temperature": 84, "throttle_reasons": ["PWR-CAP", "HW-THERM"]}
                ]
            },
            "spark-1": {
                "gpus": [
                    {"index": 0, "temperature": 62, "throttle_reasons": ["PWR-CAP"]}
                ]
            }
        }
    });
    let throttles = detect_thermal_throttles(&live);
    assert_eq!(throttles.len(), 1);
    assert_eq!(throttles[0].0, "spark-0");
    assert_eq!(throttles[0].2, Some(84));
    assert_eq!(throttles[0].3, vec!["HW-THERM"]);
}

#[test]
fn rdma_preflight_and_cluster_health_detectors_work() {
    let gib = 1024u64 * 1024 * 1024;
    let live = json!({
        "nodes": {
            "spark-0": {
                "reachable": true,
                "memory_kind": "unified",
                "memory_total": 122 * gib,
                "memory_free": 4 * gib,
                "host": {
                    "rdma_links": [
                        {"port": "rocep1s0f0:1", "state": "ACTIVE", "active": true, "rate": "200 Gb/sec", "rate_gbps": 200.0},
                        {"port": "rocep1s0f1:1", "state": "ACTIVE", "active": true, "rate": "200 Gb/sec", "rate_gbps": 200.0}
                    ]
                }
            },
            "spark-1": {
                "reachable": true,
                "memory_kind": "unified",
                "memory_total": 122 * gib,
                "memory_free": 20 * gib,
                "host": {
                    "rdma_links": [
                        {"port": "rocep1s0f0:1", "state": "ACTIVE", "active": true, "rate": "200 Gb/sec", "rate_gbps": 200.0},
                        {"port": "rocep1s0f1:1", "state": "DOWN", "active": false, "rate": "", "rate_gbps": 0.0}
                    ]
                }
            },
            "spark-2": {
                "reachable": false,
                "error": "connection refused",
                "memory_kind": "unified",
                "memory_total": 122 * gib,
                "memory_free": gib,
                "host": {
                    "rdma_links": [
                        {"port": "rocep1s0f0:1", "state": "DOWN", "active": false, "rate": "", "rate_gbps": 0.0}
                    ]
                }
            }
        }
    });

    // Single-node launch skips RDMA link warnings.
    assert!(check_rdma_links_for_nodes(&live, &["spark-2".into()]).is_empty());
    // Multi-node ring flags both partial (1/2) and all-down links.
    let warns = check_rdma_links_for_nodes(
        &live,
        &["spark-0".into(), "spark-1".into(), "spark-2".into()],
    );
    assert_eq!(warns.len(), 2, "{warns:?}");
    assert!(warns[0].contains("spark-1") && warns[0].contains("degraded"));
    assert!(
        warns[1].contains("spark-2") && warns[1].contains("all ConnectX-7 RDMA ports are down")
    );
    assert_eq!(
        rdma_degraded_nodes(&live),
        vec!["spark-1".to_owned(), "spark-2".to_owned()]
    );

    // Stale cumulative errors with 0 delta must NOT warn; active physical and congestion
    // deltas produce distinct, accurate diagnostics (xmit_disc is never blamed on cabling).
    let err_live = json!({
        "nodes": {
            "spark-0": {
                "reachable": true,
                "host": {
                    "rdma_links": [
                        {
                            "port": "rocep1s0f0:1",
                            "state": "ACTIVE",
                            "active": true,
                            "rate": "200 Gb/sec",
                            "rate_gbps": 200.0,
                            "errors": { "port_rcv_errors": 12, "link_downed": 2 },
                            "errors_delta": { "port_rcv_errors": 0, "link_downed": 0 }
                        }
                    ]
                }
            },
            "spark-1": {
                "reachable": true,
                "host": {
                    "rdma_links": [
                        {
                            "port": "rocep1s0f0:1",
                            "state": "ACTIVE",
                            "active": true,
                            "rate": "200 Gb/sec",
                            "rate_gbps": 200.0,
                            "errors": { "port_rcv_errors": 4, "port_xmit_discards": 500, "roce_adp_retrans": 9 },
                            "errors_delta": { "port_rcv_errors": 4, "port_xmit_discards": 500, "roce_adp_retrans": 9 }
                        }
                    ]
                }
            },
            "spark-2": {
                "reachable": true,
                "host": {
                    "rdma_links": [
                        {
                            "port": "rocep1s0f0:1",
                            "state": "ACTIVE",
                            "active": true,
                            "rate": "200 Gb/sec",
                            "rate_gbps": 200.0,
                            "errors": { "port_xmit_discards": 250 },
                            "errors_delta": { "port_xmit_discards": 250 }
                        }
                    ]
                }
            }
        }
    });
    let err_warns = check_rdma_links_for_nodes(
        &err_live,
        &["spark-0".into(), "spark-1".into(), "spark-2".into()],
    );
    assert_eq!(err_warns.len(), 3, "{err_warns:?}");
    assert!(err_warns.iter().all(|w| !w.contains("spark-0")));
    assert!(
        err_warns[0].contains("spark-1")
            && err_warns[0].contains("rcv_err=4")
            && err_warns[0].contains("QSFP")
    );
    assert!(
        err_warns[1].contains("spark-1")
            && err_warns[1].contains("xmit_disc=500")
            && err_warns[1].contains("PFC/ECN")
    );
    assert!(
        err_warns[2].contains("spark-2")
            && err_warns[2].contains("xmit_disc=250")
            && !err_warns[2].contains("QSFP")
    );

    // Unreachable & low-memory detectors ignore unreachable nodes for low-RAM alerts.
    let down = detect_unreachable_nodes(&live);
    assert_eq!(down.len(), 1);
    assert_eq!(down[0].0, "spark-2");
    let low = detect_low_memory_nodes(&live, 6 * gib);
    assert_eq!(low.len(), 1);
    assert_eq!(low[0].0, "spark-0");
    assert_eq!(low[0].1, 4 * gib);
}

#[test]
fn persisted_running_operation_reconciles_to_interrupted_on_restart() {
    let dir = std::env::temp_dir().join(format!("chaldea-ctrl-rec-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();

    let ctrl = Control::open(&dir);
    let (op, _rx) = ctrl
        .begin(
            OperationKind::Stop,
            "glm53f",
            vec![],
            OperationPhase::Stopping,
            None,
            "ops",
        )
        .unwrap();
    assert_eq!(op.id, 1);
    assert_eq!(op.state, OperationState::Running);

    // Simulate crash/restart before finish: reopening reconciles running -> failed/interrupted
    // while keeping `was_expected_stop` intact for 30s and preserving the operation ID counter.
    let reloaded = Control::open(&dir);
    let snap = reloaded.snapshot().unwrap();
    assert_eq!(snap.id, 1);
    assert_eq!(snap.state, OperationState::Failed);
    assert_eq!(snap.phase, OperationPhase::Interrupted);
    assert!(snap.error.as_deref().unwrap_or("").contains("restart"));
    assert!(reloaded.was_expected_stop("glm53f"));

    let (op2, _rx2) = reloaded
        .begin(
            OperationKind::Start,
            "dsv4f",
            vec![],
            OperationPhase::Preparing,
            None,
            "ops",
        )
        .unwrap();
    assert_eq!(op2.id, 2);
    reloaded.mark_shutdown_interrupted();
    let snap2 = reloaded.snapshot().unwrap();
    assert_eq!(snap2.state, OperationState::Failed);
    assert_eq!(snap2.phase, OperationPhase::Interrupted);

    // Legacy pre-CR-16 fallback strings ("operation", "unknown", "cancelled", "failed") in
    // last-operation.json are recovered intact with their logs rather than silently discarded.
    std::fs::write(
        dir.join("last-operation.json"),
        r#"{"id":42,"kind":"operation","group":"g","state":"failed","phase":"unknown","started_at":1,"requested_by":"ops","log":["line 1","line 2"]}"#,
    )
    .unwrap();
    let recovered = Control::open(&dir);
    let rec_snap = recovered
        .snapshot()
        .expect("legacy persisted record should be recovered");
    assert_eq!(rec_snap.id, 42);
    assert_eq!(rec_snap.kind, OperationKind::Launch);
    assert_eq!(rec_snap.state, OperationState::Failed);
    assert_eq!(rec_snap.phase, OperationPhase::Interrupted);
    assert_eq!(rec_snap.log, vec!["line 1", "line 2"]);
    let (op43, _rx43) = recovered
        .begin(
            OperationKind::Start,
            "g",
            vec![],
            OperationPhase::Preparing,
            None,
            "ops",
        )
        .unwrap();
    assert_eq!(op43.id, 43);

    // Legacy cluster purge ("kind": "operation", "group": "cluster") and legacy "cancelled"/
    // "failed" phases also recover cleanly without dropping logs.
    std::fs::write(
        dir.join("last-operation.json"),
        r#"{"id":50,"kind":"operation","group":"cluster","state":"cancelled","phase":"cancelled","started_at":1,"requested_by":"ops","log":["purging"]}"#,
    )
    .unwrap();
    let rec_purge = Control::open(&dir).snapshot().unwrap();
    assert_eq!(rec_purge.id, 50);
    assert_eq!(rec_purge.kind, OperationKind::Purge);
    assert_eq!(rec_purge.state, OperationState::Cancelled);
    assert_eq!(rec_purge.phase, OperationPhase::Interrupted);
    assert_eq!(rec_purge.log, vec!["purging"]);

    // Structurally unreadable records still salvage monotonic IDs when present.
    std::fs::write(dir.join("last-operation.json"), r#"{"id":99}"#).unwrap();
    let salvaged = Control::open(&dir);
    assert!(salvaged.snapshot().is_none());
    let (op100, _rx100) = salvaged
        .begin(
            OperationKind::Start,
            "g",
            vec![],
            OperationPhase::Preparing,
            None,
            "ops",
        )
        .unwrap();
    assert_eq!(op100.id, 100);

    // Pin exact `on_start_failure` notification policy across all 13 OperationKind variants.
    for (kind, notifies) in [
        (OperationKind::Start, true),
        (OperationKind::Switch, true),
        (OperationKind::ComfyStart, true),
        (OperationKind::FullStart, true),
        (OperationKind::FullRestart, true),
        (OperationKind::Stop, false),
        (OperationKind::Launch, false),
        (OperationKind::Remove, false),
        (OperationKind::Purge, false),
        (OperationKind::ComfyStop, false),
        (OperationKind::ServiceStart, false),
        (OperationKind::ServiceStop, false),
        (OperationKind::FullStop, false),
    ] {
        assert_eq!(
            kind.triggers_start_failure_notify(),
            notifies,
            "unexpected notify policy for {kind}"
        );
    }

    // Wire-format serialization round-trip pins every closed enum string.
    for (kind, expected) in [
        (OperationKind::Start, "\"start\""),
        (OperationKind::Stop, "\"stop\""),
        (OperationKind::Switch, "\"switch\""),
        (OperationKind::Launch, "\"launch\""),
        (OperationKind::Remove, "\"remove\""),
        (OperationKind::Purge, "\"purge\""),
        (OperationKind::ComfyStart, "\"comfy_start\""),
        (OperationKind::ComfyStop, "\"comfy_stop\""),
        (OperationKind::ServiceStart, "\"service_start\""),
        (OperationKind::ServiceStop, "\"service_stop\""),
        (OperationKind::FullStart, "\"full_start\""),
        (OperationKind::FullStop, "\"full_stop\""),
        (OperationKind::FullRestart, "\"full_restart\""),
    ] {
        assert_eq!(serde_json::to_string(&kind).unwrap(), expected);
        assert_eq!(format!("\"{kind}\""), expected);
        assert_eq!(
            serde_json::from_str::<OperationKind>(expected).unwrap(),
            kind
        );
    }
    for (state, expected) in [
        (OperationState::Running, "\"running\""),
        (OperationState::Succeeded, "\"succeeded\""),
        (OperationState::Failed, "\"failed\""),
        (OperationState::Cancelled, "\"cancelled\""),
    ] {
        assert_eq!(serde_json::to_string(&state).unwrap(), expected);
        assert_eq!(format!("\"{state}\""), expected);
        assert_eq!(
            serde_json::from_str::<OperationState>(expected).unwrap(),
            state
        );
    }
    for (phase, expected) in [
        (OperationPhase::Draining, "\"draining\""),
        (OperationPhase::StoppingComfy, "\"stopping_comfy\""),
        (OperationPhase::StoppingService, "\"stopping_service\""),
        (OperationPhase::Stopping, "\"stopping\""),
        (OperationPhase::Preparing, "\"preparing\""),
        (OperationPhase::Starting, "\"starting\""),
        (OperationPhase::Loading, "\"loading\""),
        (OperationPhase::StartingComfy, "\"starting_comfy\""),
        (OperationPhase::StartingService, "\"starting_service\""),
        (OperationPhase::Serving, "\"serving\""),
        (OperationPhase::Ready, "\"ready\""),
        (OperationPhase::Stopped, "\"stopped\""),
        (OperationPhase::Removed, "\"removed\""),
        (OperationPhase::Purged, "\"purged\""),
        (OperationPhase::Interrupted, "\"interrupted\""),
    ] {
        assert_eq!(serde_json::to_string(&phase).unwrap(), expected);
        assert_eq!(format!("\"{phase}\""), expected);
        assert_eq!(
            serde_json::from_str::<OperationPhase>(expected).unwrap(),
            phase
        );
    }

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn sleep_level_parses_auto_and_explicit_overrides() {
    use crate::control::SleepLevel;

    assert_eq!(
        serde_json::from_str::<SleepLevel>("\"auto\"").unwrap(),
        SleepLevel::Auto
    );
    assert_eq!(
        serde_json::from_str::<SleepLevel>("1").unwrap(),
        SleepLevel::Level1
    );
    assert_eq!(
        serde_json::from_str::<SleepLevel>("2").unwrap(),
        SleepLevel::Level2
    );
    assert_eq!(
        serde_json::from_str::<SleepLevel>("\"2\"").unwrap(),
        SleepLevel::Level2
    );
    assert!(serde_json::from_str::<SleepLevel>("3").is_err());
    assert_eq!(SleepLevel::Auto.resolve(true), 2);
    assert_eq!(SleepLevel::Auto.resolve(false), 1);
    assert_eq!(SleepLevel::Level1.resolve(true), 1);
    assert_eq!(SleepLevel::Level2.resolve(false), 2);
}

#[test]
fn build_orbit_run_validates_deduplicates_and_emits_core_parameters() {
    let spec = OrbitRunSpec {
        core: "org/model@gb10".into(),
        core_parameters: vec![
            CoreParameterSpec {
                name: " temperature_scale ".into(),
                value: 0.75,
            },
            CoreParameterSpec {
                name: "layer_0.alpha-1".into(),
                value: -1.5,
            },
            CoreParameterSpec {
                name: "temperature_scale".into(),
                value: 1.25,
            },
            CoreParameterSpec {
                name: "_zero".into(),
                value: -0.0,
            },
        ],
        ..OrbitRunSpec::default()
    };
    let built = build_orbit_run(&spec, None, &TopologyConfig::default()).unwrap();
    // Sorted deterministically by name, last-wins deduplicated.
    let pairs: Vec<(&str, &str)> = built
        .args
        .windows(2)
        .filter(|w| w[0] == "--core-parameter")
        .map(|w| (w[0].as_str(), w[1].as_str()))
        .collect();
    assert_eq!(
        pairs,
        vec![
            ("--core-parameter", "_zero=0"),
            ("--core-parameter", "layer_0.alpha-1=-1.5"),
            ("--core-parameter", "temperature_scale=1.25"),
        ]
    );

    // Invalid names rejected.
    let too_long = "a".repeat(65);
    for bad_name in [
        "",
        "   ",
        "-leading",
        ".leading_dot",
        "bad=eq",
        "bad space",
        "bad;semi",
        "bad/slash",
        "bad\nctrl",
        too_long.as_str(),
    ] {
        let bad = OrbitRunSpec {
            core: "org/model@gb10".into(),
            core_parameters: vec![CoreParameterSpec {
                name: bad_name.into(),
                value: 1.0,
            }],
            ..OrbitRunSpec::default()
        };
        assert!(
            build_orbit_run(&bad, None, &TopologyConfig::default()).is_err(),
            "expected invalid core_parameter name '{bad_name}' to be rejected"
        );
    }

    // Non-finite and FP32-overflowing values rejected.
    for bad_val in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY, 1e39, -1e39] {
        let bad = OrbitRunSpec {
            core: "org/model@gb10".into(),
            core_parameters: vec![CoreParameterSpec {
                name: "valid_name".into(),
                value: bad_val,
            }],
            ..OrbitRunSpec::default()
        };
        assert!(
            build_orbit_run(&bad, None, &TopologyConfig::default()).is_err(),
            "expected invalid core_parameter value '{bad_val}' to be rejected"
        );
    }

    // >64 entries rejected; 64 entries accepted.
    let ok_64 = OrbitRunSpec {
        core: "org/model@gb10".into(),
        core_parameters: (0..64)
            .map(|i| CoreParameterSpec {
                name: format!("p_{i}"),
                value: i as f64,
            })
            .collect(),
        ..OrbitRunSpec::default()
    };
    assert!(build_orbit_run(&ok_64, None, &TopologyConfig::default()).is_ok());

    let too_many = OrbitRunSpec {
        core: "org/model@gb10".into(),
        core_parameters: (0..65)
            .map(|i| CoreParameterSpec {
                name: format!("p_{i}"),
                value: i as f64,
            })
            .collect(),
        ..OrbitRunSpec::default()
    };
    assert!(build_orbit_run(&too_many, None, &TopologyConfig::default()).is_err());

    // `deny_unknown_fields` enforced on wire deserialization.
    assert!(
        serde_json::from_str::<CoreParameterSpec>(r#"{"name":"a","value":1.0,"extra":true}"#)
            .is_err()
    );
}

#[test]
fn build_flare_plan_args_filters_launch_only_flags_and_rejects_multi_node() {
    let spec = OrbitRunSpec {
        core: "nvidia/Qwen3.8-Flash-Next-FP4-Local".into(),
        nodes: vec!["spark-0".into()],
        name: Some("qwen38".into()),
        persistent: true,
        dry_run: true,
        host: Some("0.0.0.0".into()),
        port: Some(7778),
        served_model_name: Some("Qwen3.8".into()),
        embedding_table_storage: Some("ram".into()),
        embedding_table_cache_size: Some("8G".into()),
        embedding_table_workers: Some(4),
        embedding_table_resident_scales: Some(false),
        mtp_draft_tokens: Some(4),
        mtp_adaptive_verification: Some(true),
        mtp_adaptive_verification_alpha: Some(0.5),
        lossless_kv_compression: Some("gpu".into()),
        memory_limit: Some("64G".into()),
        audio_voices_dir: Some("/home/operator/voices".into()),
        sleep_on_idle: Some("15m".into()),
        sleep_on_idle_level: Some("auto".into()),
        wake_on_request: true,
        publisher_keys: Some("/etc/flare/publisher.json".into()),
        approve_publisher: Some("acme".into()),
        approve_key_fingerprint: Some("sha256:abcd".into()),
        core_parameters: vec![CoreParameterSpec {
            name: "temperature".into(),
            value: 0.75,
        }],
        allow_origins: vec!["https://webui.example.com".into()],
        extra_args: vec!["--max-concurrency".into(), "16".into()],
        ..OrbitRunSpec::default()
    };

    let plan = build_flare_plan_args(&spec, None, Some("0"), false).unwrap();
    assert!(!plan.remote);
    assert_eq!(plan.node.as_deref(), Some("spark-0"));
    assert_eq!(plan.args[0], "plan");
    assert_eq!(plan.args[1], "nvidia/Qwen3.8-Flash-Next-FP4-Local");
    assert!(plan.args.contains(&"--offline".to_owned()));
    assert!(plan.args.contains(&"--json".to_owned()));
    assert!(plan.command.contains("--gpus 0"));
    assert!(plan.command.contains("--memory-limit=64G"));
    assert!(plan.command.contains("--embedding-table-storage ram"));
    assert!(plan.command.contains("--embedding-table-cache-size 8G"));
    assert!(plan.command.contains("--embedding-table-workers 4"));
    assert!(
        plan.command
            .contains("--no-embedding-table-resident-scales")
    );
    assert!(plan.command.contains("--mtp-draft-tokens 4"));
    assert!(plan.command.contains("--mtp-adaptive-verification"));
    assert!(
        plan.command
            .contains("--mtp-adaptive-verification-alpha 0.5")
    );
    assert!(plan.command.contains("--lossless-kv-compression gpu"));
    assert!(plan.command.contains("--sleep-on-idle 15m"));
    assert!(plan.command.contains("--sleep-on-idle-level auto"));
    assert!(plan.command.contains("--wake-on-request"));
    assert!(plan.command.contains("--core-parameter temperature=0.75"));

    // Launch-only, peer, and trust flags must NEVER be emitted to `flare plan`.
    for forbidden in [
        "--persistent",
        "--detach",
        "--dry-run",
        "--nodes",
        "--cluster",
        "--name",
        "--host",
        "--port",
        "--served-model-name",
        "--audio-voices-dir",
        "--publisher-keys",
        "--dangerously-accept-publisher",
        "--dangerously-approve-key",
        "--allow-origin",
        "--max-concurrency",
        "--roce-ring",
        "--roce-chain",
    ] {
        assert!(
            !plan
                .args
                .iter()
                .any(|a| a == forbidden || a.starts_with(&format!("{forbidden}="))),
            "flare plan args must not include {forbidden}: {:?}",
            plan.args
        );
    }

    // Multi-node requests are rejected cleanly with a message pointing to Dry Run.
    let multi = OrbitRunSpec {
        core: "nvidia/Qwen3.8-Flash-Next-FP4-Local".into(),
        nodes: vec!["spark-0".into(), "spark-1".into()],
        ..OrbitRunSpec::default()
    };
    let err = build_flare_plan_args(&multi, None, None, false).unwrap_err();
    assert!(
        err.contains("single-host") && err.contains("Dry Run"),
        "unexpected multi-node error: {err}"
    );

    // Invalid `--gpus` and conflicting node selectors are rejected.
    assert!(build_flare_plan_args(&spec, None, Some("0;rm -rf /"), false).is_err());
    assert!(build_flare_plan_args(&spec, Some("spark-1"), None, false).is_err());

    // `build_flare_plan_args` must remain pure (never probe controller FS for bare core dirs).
    let dir = std::env::temp_dir().join(format!(
        "chaldea-plan-pure-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("model.safetensors"), b"weights").unwrap();
    let dir_spec = OrbitRunSpec {
        core: dir.display().to_string(),
        nodes: vec!["spark-1".into()],
        ..OrbitRunSpec::default()
    };
    let pure_plan = build_flare_plan_args(&dir_spec, None, None, false).unwrap();
    assert_eq!(
        pure_plan.args[1],
        dir.display().to_string(),
        "build_flare_plan_args must not probe local controller FS"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn build_flare_plan_args_omits_offline_only_for_opt_in_remote_hf_refs() {
    let hf_spec = OrbitRunSpec {
        core: "nvidia/Qwen3.8-Flash-Next-FP4-Local@gb10".into(),
        nodes: vec!["spark-0".into()],
        memory_limit: Some("30G".into()),
        ..OrbitRunSpec::default()
    };
    // 1. allow_remote = false on HF ref keeps --offline.
    let offline_hf = build_flare_plan_args(&hf_spec, None, None, false).unwrap();
    assert!(offline_hf.args.contains(&"--offline".to_owned()));
    assert!(!offline_hf.remote);

    // 2. allow_remote = true on HF ref omits --offline.
    let remote_hf = build_flare_plan_args(&hf_spec, None, None, true).unwrap();
    assert!(
        !remote_hf.args.contains(&"--offline".to_owned()),
        "expected --offline to be omitted for allow_remote=true HF ref: {:?}",
        remote_hf.args
    );
    assert!(remote_hf.remote);
    assert!(remote_hf.args.contains(&"--json".to_owned()));
    assert!(remote_hf.args.contains(&"--memory-limit=30G".to_owned()));

    // 3. allow_remote = true on local absolute path STILL enforces --offline.
    let local_spec = OrbitRunSpec {
        core: "/mnt/models/qwen-core".into(),
        nodes: vec!["spark-0".into()],
        ..OrbitRunSpec::default()
    };
    let local_plan = build_flare_plan_args(&local_spec, None, None, true).unwrap();
    assert!(
        local_plan.args.contains(&"--offline".to_owned()),
        "local path must always keep --offline: {:?}",
        local_plan.args
    );
    assert!(!local_plan.remote);

    // 4. allow_remote = true on node-prefixed local path STILL enforces --offline.
    let node_local_spec = OrbitRunSpec {
        core: "spark-1:/mnt/models/qwen-core".into(),
        nodes: vec!["spark-1".into()],
        ..OrbitRunSpec::default()
    };
    let node_local_plan = build_flare_plan_args(&node_local_spec, None, None, true).unwrap();
    assert!(node_local_plan.args.contains(&"--offline".to_owned()));
    assert!(!node_local_plan.remote);
    assert_eq!(node_local_plan.args[1], "/mnt/models/qwen-core");

    // 5. Non-HF relative/arbitrary strings and URL schemes NEVER omit --offline even when
    //    `allow_remote = true`, and URL schemes are NEVER stripped as `<node>:` prefixes.
    for non_hf in [
        "./local",
        "./local/core",
        "a/b/c",
        "local_dir",
        "file:relative",
        "file:///mnt/models/core",
        "https://huggingface.co/org/repo",
    ] {
        let non_hf_spec = OrbitRunSpec {
            core: non_hf.into(),
            nodes: vec!["spark-0".into()],
            ..OrbitRunSpec::default()
        };
        let plan = build_flare_plan_args(&non_hf_spec, None, None, true).unwrap();
        assert!(
            plan.args.contains(&"--offline".to_owned()),
            "non-HF ref {non_hf:?} must keep --offline: {:?}",
            plan.args
        );
        assert!(!plan.remote, "non-HF ref {non_hf:?} must have remote=false");
        assert_eq!(
            plan.args[1], non_hf,
            "URL scheme or non-HF ref {non_hf:?} must not be stripped"
        );
    }

    // 6. Shell metacharacters are rejected even when `allow_remote = true`.
    for bad_shell in [
        "org/repo;id",
        "org/repo$(whoami)",
        "org/repo|cat",
        "org/repo&echo",
        "org/repo`id`",
    ] {
        let bad_spec = OrbitRunSpec {
            core: bad_shell.into(),
            nodes: vec!["spark-0".into()],
            ..OrbitRunSpec::default()
        };
        assert!(
            build_flare_plan_args(&bad_spec, None, None, true).is_err(),
            "expected shell metacharacter ref {bad_shell:?} to be rejected"
        );
    }
}
