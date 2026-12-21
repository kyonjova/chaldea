use std::time::Duration;

use super::*;

#[test]
fn prunes_oldest_benchmark_reports_to_keep_cap() {
    let dir = std::env::temp_dir().join(format!("chaldea-bench-prune-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();

    for i in 1..=5 {
        std::fs::write(dir.join(format!("bench-100000{i}-{i}.json")), "{}").unwrap();
        std::thread::sleep(Duration::from_millis(5));
    }
    // Unrelated file is untouched.
    std::fs::write(dir.join("notes.txt"), "keep").unwrap();

    prune_benchmark_reports(&dir, 2, 0);

    let mut remaining: Vec<String> = std::fs::read_dir(&dir)
        .unwrap()
        .filter_map(|e| e.ok())
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .collect();
    remaining.sort();
    assert_eq!(
        remaining,
        vec!["bench-1000004-4.json", "bench-1000005-5.json", "notes.txt"]
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn validates_v015_suites_aliases_and_eval_options() {
    let req = BenchmarkRequest {
        group: None,
        profile: "standard".into(),
        suites: vec![
            "tetris".into(),
            "hotel-lights".into(),
            "lavd-test".into(),
            "estonia-v2".into(),
            "estonia-long".into(),
            "needle".into(),
            "tool-eval-bench".into(),
            "hotel".into(), // duplicate after canonicalization
        ],
        thinking: Some("uncap".into()),
        agg_mode: Some("sustained".into()),
        eval_runs: Some(10),
        eval_concurrency: Some(4),
        eval_max_tokens: Some(0),
        tool_eval_parallel: Some(4),
        tool_eval_hardmode: Some(false),
        tool_eval_max_turns: Some(25),
        tool_eval_timeout: Some(300),
        tool_eval_temperature: Some(0.0),
        ..Default::default()
    };
    let v = validate_request(&req).unwrap();
    assert_eq!(
        v.suites,
        vec![
            "tetris",
            "hotel",
            "lavd",
            "estonia",
            "estonia-long",
            "needle-checksum",
            "tool-eval"
        ]
    );
    assert_eq!(v.agg_mode.as_deref(), Some("sustained"));
    assert_eq!(v.eval_options.eval_runs, Some(10));
    assert_eq!(v.eval_options.tool_eval_hardmode, Some(false));

    // Reject unknown suite and out-of-range options.
    let bad_suite = BenchmarkRequest {
        suites: vec!["not-a-suite".into()],
        ..Default::default()
    };
    assert!(validate_request(&bad_suite).is_err());

    let bad_runs = BenchmarkRequest {
        eval_runs: Some(0),
        ..Default::default()
    };
    assert!(validate_request(&bad_runs).is_err());

    let bad_temp = BenchmarkRequest {
        tool_eval_temperature: Some(3.5),
        ..Default::default()
    };
    assert!(validate_request(&bad_temp).is_err());
}

#[test]
fn parses_v015_tetris_evals_and_tool_eval_report() {
    let raw = json!({
        "provenance": {
            "astrolabe_version": "0.1.5",
            "cancelled_early": false,
            "model": { "id": "test-model-fp4" }
        },
        "smoke": {
            "ok": true,
            "checks": [
                {"name": "models", "ok": true},
                {"name": "stream", "ok": true}
            ]
        },
        "tetris": {
            "ok": true,
            "finish_reason": "stop",
            "wall_s": 42.5,
            "completion_tokens": 3120,
            "ttft_ms": 145.0,
            "ttfa_ms": 620.0,
            "decode_tok_s": 73.4,
            "peak_1s_tok_s": 88.2,
            "answer_decode_tok_s": 71.0,
            "mtp_acceptance_rate": 0.78,
            "has_html_doc": true,
            "has_canvas_or_svg": true,
            "has_web_audio": true,
            "has_game_loop": true,
            "html_bytes": 12800,
            "saved_html_path": "/tmp/tetris.html",
            "hygiene_clean": true
        },
        "evals": [
            {
                "profile_id": "hotel",
                "label": "Hotel Lights (100 rooms)",
                "requested_runs": 10,
                "completed_runs": 10,
                "ok_runs": 10,
                "failed_runs": 0,
                "correct_count": 9,
                "finished_count": 10,
                "pass_rate_pct": 90.0,
                "finished_pass_rate_pct": 90.0,
                "wilson_ci_95": [59.6, 98.2],
                "aggregate_tok_s": 58.2,
                "decode_tok_s": { "p50": 57.5 },
                "ttft_ms": { "p50": 120.0 },
                "mtp_acceptance_rate": 0.72,
                "wall_s": 31.4,
                "expected_summary": "48",
                "label_counts": { "exact": 9, "wrong": 1 }
            },
            {
                "profile_id": "lavd",
                "label": "LAVD Ticket Ledger",
                "requested_runs": 8,
                "completed_runs": 8,
                "ok_runs": 8,
                "failed_runs": 0,
                "correct_count": 8,
                "finished_count": 8,
                "pass_rate_pct": 100.0,
                "aggregate_tok_s": 61.0,
                "wall_s": 24.1,
                "expected_summary": "72, 46.0",
                "label_counts": { "exact": 8 }
            },
            {
                "profile_id": "estonia",
                "label": "Estonia Vendor Chain",
                "requested_runs": 4,
                "completed_runs": 4,
                "ok_runs": 4,
                "failed_runs": 0,
                "correct_count": 3,
                "finished_count": 4,
                "pass_rate_pct": 75.0,
                "aggregate_tok_s": 40.5,
                "wall_s": 95.0,
                "expected_summary": "chain",
                "label_counts": { "exact": 3, "partial": 1 }
            }
        ],
        "tool_eval": {
            "ok": true,
            "status": "completed",
            "final_score": 86.4,
            "rating": "A",
            "total_points": 432,
            "max_points": 500,
            "scenarios_total": 92,
            "pass_count": 78,
            "partial_count": 6,
            "fail_count": 8,
            "graded_count": 92,
            "pass_rate_pct": 84.8,
            "completion_rate_pct": 100.0,
            "deployability": 89.2,
            "responsiveness": 91.0,
            "median_turn_ms": 480.0,
            "total_tokens": 185000,
            "wall_s": 410.0,
            "hardmode": true,
            "parallel": 4,
            "leaderboard_settings": true,
            "safety_warnings": [],
            "categories": [
                {
                    "category": "tool_use",
                    "label": "Tool Use",
                    "earned": 200,
                    "max": 220,
                    "percent": 90.9,
                    "pass_count": 40,
                    "partial_count": 2,
                    "fail_count": 2
                }
            ],
            "capabilities": [
                {
                    "capability": "multi_turn",
                    "label": "Multi-Turn",
                    "earned": 150,
                    "max": 170,
                    "percent": 88.2,
                    "scenarios": 30
                }
            ],
            "not_passed": [
                {
                    "scenario_id": "TC-42",
                    "status": "fail",
                    "points": 0,
                    "summary": "missed retry parameter",
                    "failure_kind": "wrong_args",
                    "safety_violation": false
                }
            ]
        }
    });

    let parsed = parse_astrolabe_report(&raw);
    assert_eq!(parsed.astrolabe_version.as_deref(), Some("0.1.5"));
    assert_eq!(parsed.model_id.as_deref(), Some("test-model-fp4"));
    assert!(parsed.smoke.as_ref().unwrap().ok);

    let tetris = parsed.tetris.as_ref().unwrap();
    assert!(tetris.ok && tetris.has_web_audio && tetris.has_game_loop);
    assert_eq!(tetris.completion_tokens, 3120);

    assert_eq!(parsed.evals.len(), 3);
    assert_eq!(parsed.evals[0].profile_id, "hotel");
    assert_eq!(parsed.evals[0].wilson_ci_95, Some((59.6, 98.2)));
    assert_eq!(parsed.evals[1].profile_id, "lavd");
    assert_eq!(parsed.evals[2].profile_id, "estonia");

    let te = parsed.tool_eval.as_ref().unwrap();
    assert!(te.ok);
    assert_eq!(te.final_score, Some(86.4));
    assert_eq!(te.rating.as_deref(), Some("A"));
    assert_eq!(te.categories.len(), 1);
    assert_eq!(te.not_passed_count, 1);
    assert_eq!(te.not_passed[0].scenario_id, "TC-42");

    // Verify headlines include every completed suite.
    let joined = parsed.headline.join("\n");
    assert!(joined.contains("smoke: PASS"));
    assert!(joined.contains("tetris: PASS"));
    assert!(joined.contains("hotel: 9/10 (90.0%, 95% CI 59.6–98.2%)"));
    assert!(joined.contains("lavd: 8/8 (100.0%)"));
    assert!(joined.contains("estonia: 3/4 (75.0%)"));
    assert!(joined.contains("tool-eval: 86.4 (A) · 78/92 pass"));
}

#[test]
fn validates_and_parses_v016_speed_bench_suites() {
    let req = BenchmarkRequest {
        profile: "standard".into(),
        suites: vec!["speed-qual".into(), "speed-tp".into()],
        speed_bench_per_category: Some(5),
        speed_bench_categories: Some(vec!["Coding".into(), "math".into(), "rag".into()]),
        speed_bench_isls: Some(vec!["1K".into(), "8k".into(), "32k".into()]),
        speed_bench_entropies: Some(vec!["low".into(), "mixed".into(), "high_entropy".into()]),
        speed_bench_concurrency: Some(2),
        speed_bench_max_tokens: Some(1024),
        speed_bench_skip_gated: Some(true),
        ..Default::default()
    };
    let v = validate_request(&req).unwrap();
    assert_eq!(v.suites, vec!["speed-bench", "speed-bench-throughput"]);
    assert_eq!(v.eval_options.speed_bench_per_category, Some(5));
    assert_eq!(
        v.eval_options.speed_bench_categories,
        vec!["coding", "math", "rag"]
    );
    assert_eq!(v.eval_options.speed_bench_isls, vec!["1k", "8k", "32k"]);
    assert_eq!(
        v.eval_options.speed_bench_entropies,
        vec!["low_entropy", "mixed", "high_entropy"]
    );
    assert_eq!(v.eval_options.speed_bench_concurrency, Some(2));
    assert_eq!(v.eval_options.speed_bench_max_tokens, Some(1024));
    assert_eq!(v.eval_options.speed_bench_skip_gated, Some(true));

    // Reject invalid ISL, entropy, and category characters.
    assert!(
        validate_request(&BenchmarkRequest {
            speed_bench_isls: Some(vec!["999k".into()]),
            ..Default::default()
        })
        .is_err()
    );
    assert!(
        validate_request(&BenchmarkRequest {
            speed_bench_entropies: Some(vec!["random".into()]),
            ..Default::default()
        })
        .is_err()
    );
    assert!(
        validate_request(&BenchmarkRequest {
            speed_bench_categories: Some(vec!["bad;cat".into()]),
            ..Default::default()
        })
        .is_err()
    );

    let raw = json!({
        "provenance": {
            "astrolabe_version": "0.1.6",
            "cancelled_early": false,
            "model": { "id": "test-model-mtp" }
        },
        "smoke": {
            "checks": [
                { "name": "models_endpoint", "passed": true, "latency_ms": 12.1 },
                { "name": "streaming_sse", "passed": true, "latency_ms": 48.0 },
                { "name": "hygiene_clean", "passed": true, "latency_ms": 60.2 }
            ]
        },
        "speed_bench": {
            "ok": true,
            "dataset_source": "nvidia/SPEED-Bench",
            "learned_drafter": true,
            "max_tokens_per_turn": 1024,
            "per_category_cap": 5,
            "skipped_placeholder_count": 2,
            "skipped_isls": ["100k"],
            "wall_s": 182.4,
            "macro_acceptance_len": 2.84,
            "macro_mtp_acceptance_rate": 0.642,
            "macro_decode_tok_s": 118.4,
            "qualitative": [
                {
                    "category": "coding",
                    "prompts_total": 5,
                    "prompts_ok": 5,
                    "prompts_failed": 0,
                    "turns_completed": 10,
                    "concurrency": 1,
                    "wall_s": 24.0,
                    "aggregate_tok_s": 142.5,
                    "request_decode_tok_s": { "p50": 141.0 },
                    "ttft_ms": { "p50": 95.0 },
                    "itl_ms": { "p50": 7.1 },
                    "mean_acceptance_len": 3.45,
                    "mtp_acceptance_rate": 0.81,
                    "verify_steps_per_sec": 41.2,
                    "effective_weight_bandwidth_gb_s": 740.0
                }
            ],
            "throughput": [
                {
                    "isl_label": "8k",
                    "isl_target_tokens": 8192,
                    "entropy_tier": "low_entropy",
                    "concurrency": 8,
                    "prompts_total": 8,
                    "prompts_ok": 8,
                    "prompts_failed": 0,
                    "wall_s": 19.5,
                    "aggregate_tok_s": 412.5,
                    "sustained_agg_tok_s": 390.0,
                    "request_decode_tok_s": { "p50": 51.4 },
                    "ttft_ms": { "p50": 620.0 },
                    "itl_ms": { "p50": 19.4 },
                    "mean_acceptance_len": 2.65,
                    "mtp_acceptance_rate": 0.55,
                    "verify_steps_per_sec": 19.4,
                    "effective_weight_bandwidth_gb_s": 890.0
                }
            ]
        }
    });

    let parsed = parse_astrolabe_report(&raw);
    let sm = parsed.smoke.as_ref().unwrap();
    assert!(sm.ok && sm.passed == 3 && sm.total == 3);
    let sb = parsed.speed_bench.as_ref().unwrap();
    assert!(sb.ok && sb.learned_drafter);
    assert_eq!(sb.macro_acceptance_len, Some(2.84));
    assert_eq!(sb.qualitative.len(), 1);
    assert_eq!(sb.qualitative[0].category, "coding");
    assert_eq!(sb.qualitative[0].mean_acceptance_len, Some(3.45));
    assert_eq!(sb.throughput.len(), 1);
    assert_eq!(sb.throughput[0].isl_label, "8k");
    assert_eq!(sb.peak_throughput_agg_tok_s, Some(412.5));
    assert_eq!(sb.peak_effective_bw_gb_s, Some(890.0));
    assert_eq!(sb.skipped_isls, vec!["100k"]);

    let joined = parsed.headline.join("\n");
    assert!(joined.contains("speed-bench: 1 domains · macro τ=2.84 · MTP 64.2% · 118.4 tok/s"));
    assert!(
        joined
            .contains("speed-bench-throughput: 1 cells · peak 412.5 tok/s · peak 890 GB/s eff BW")
    );

    for (state, expected) in [
        (BenchmarkState::Running, "\"running\""),
        (BenchmarkState::Succeeded, "\"succeeded\""),
        (BenchmarkState::Failed, "\"failed\""),
        (BenchmarkState::Cancelled, "\"cancelled\""),
    ] {
        assert_eq!(serde_json::to_string(&state).unwrap(), expected);
        assert_eq!(
            serde_json::from_str::<BenchmarkState>(expected).unwrap(),
            state
        );
    }
}

#[test]
fn parses_optional_per_request_timings_and_omits_when_absent() {
    // Report without timings omits the field completely.
    let without = json!({
        "smoke": { "ok": true, "passed": 2, "total": 2 }
    });
    let parsed_without = parse_astrolabe_report(&without);
    assert!(parsed_without.timings.is_none());
    assert!(
        !parsed_without
            .headline
            .iter()
            .any(|h| h.starts_with("timings:"))
    );
    let serialized = serde_json::to_value(&parsed_without).unwrap();
    assert!(serialized.get("timings").is_none());

    // Report with per-request timings across multiple sections and alias keys.
    let with_timings = json!({
        "prefill": {
            "points": [
                {
                    "ok": true,
                    "prefill_tok_s": 2000.0,
                    "timings": {
                        "prompt_ms": 20.0,
                        "predicted_ms": 100.0,
                        "prompt_per_second": 2000.0,
                        "predicted_per_second": 80.0
                    }
                },
                {
                    "ok": true,
                    "prefill_tok_s": 1800.0,
                    "timings": {
                        "prefill_ms": 40.0,
                        "decode_ms": 200.0,
                        "prompt_per_second": 1800.0,
                        "predicted_per_second": 70.0
                    }
                }
            ]
        },
        "decode": {
            "cells": [
                {
                    "concurrency": 1,
                    "aggregate_tok_s": 75.0,
                    "timings": {
                        "prompt_ms": 60.0,
                        "predicted_ms": 300.0,
                        "predicted_per_second": 90.0
                    }
                }
            ]
        },
        "mixed": {
            "concurrency": 2,
            "requests_ok": 1,
            "requests_failed": 0,
            "aggregate_tok_s": 120.0,
            "requests": [
                {
                    "timings": {
                        "prompt_ms": 80.0,
                        "predicted_ms": 400.0
                    }
                }
            ]
        },
        "tetris": {
            "ok": true,
            "wall_s": 12.0,
            "completion_tokens": 1000,
            "timings": {
                "prompt_ms": 100.0,
                "predicted_ms": 500.0
            }
        },
        "evals": [
            {
                "profile_id": "hotel",
                "completed_runs": 1,
                "correct_count": 1,
                "pass_rate_pct": 100.0,
                "aggregate_tok_s": 60.0,
                "runs": [
                    {
                        "timings": {
                            "prefill_ms": 120.0,
                            "decode_ms": 600.0
                        }
                    }
                ]
            }
        ]
    });

    let parsed = parse_astrolabe_report(&with_timings);
    let timings = parsed.timings.as_ref().expect("timings should be parsed");
    assert_eq!(timings.samples, 6);
    assert!((timings.prompt_ms_mean.unwrap() - 70.0).abs() < 1e-6);
    assert_eq!(timings.prompt_ms_p50, Some(60.0));
    assert_eq!(timings.prompt_ms_p95, Some(120.0));
    assert!((timings.predicted_ms_mean.unwrap() - 350.0).abs() < 1e-6);
    assert_eq!(timings.predicted_ms_p50, Some(300.0));
    assert_eq!(timings.predicted_ms_p95, Some(600.0));
    assert!((timings.prompt_per_second_mean.unwrap() - 1900.0).abs() < 1e-6);
    assert!((timings.predicted_per_second_mean.unwrap() - 80.0).abs() < 1e-6);
    assert!(
        parsed
            .headline
            .iter()
            .any(|h| h == "timings: prefill p50 60ms · decode p50 300ms (6 req)"),
        "unexpected headlines: {:?}",
        parsed.headline
    );
}

#[test]
fn prunes_oldest_benchmark_artifacts_and_validates_artifact_paths() {
    let dir = std::env::temp_dir().join(format!("chaldea-bench-art-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let art_dir = dir.join("artifacts");
    std::fs::create_dir_all(&art_dir).unwrap();

    for i in 1..=4 {
        std::fs::write(art_dir.join(format!("tetris-{i}.html")), "<html></html>").unwrap();
        std::thread::sleep(Duration::from_millis(5));
    }
    // Non-artifact extension is untouched by artifact pruning.
    std::fs::write(art_dir.join("keep.json"), "{}").unwrap();

    prune_benchmark_artifacts(&art_dir, 2, 0);

    let mut remaining: Vec<String> = std::fs::read_dir(&art_dir)
        .unwrap()
        .filter_map(|e| e.ok())
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .collect();
    remaining.sort();
    assert_eq!(
        remaining,
        vec!["keep.json", "tetris-3.html", "tetris-4.html"]
    );

    // Valid open returns an open regular file descriptor and exact byte count.
    let (mut file, bytes) = open_artifact_file(&art_dir, "tetris-4.html").unwrap();
    assert_eq!(bytes, 13);
    let mut contents = String::new();
    std::io::Read::read_to_string(&mut file, &mut contents).unwrap();
    assert_eq!(contents, "<html></html>");

    // Invalid names are rejected with InvalidName.
    for bad in [
        "",
        ".",
        "..",
        "../secret.txt",
        "sub/file.html",
        "sub\\file.html",
        "bad\0name.html",
        "foo..bar.html",
        &"a".repeat(129),
    ] {
        assert!(
            matches!(
                open_artifact_file(&art_dir, bad),
                Err(ArtifactError::InvalidName(_))
            ),
            "expected InvalidName for {bad:?}"
        );
    }

    // Non-regular files (directories) are rejected with NotFound.
    std::fs::create_dir(art_dir.join("subdir.html")).unwrap();
    assert!(matches!(
        open_artifact_file(&art_dir, "subdir.html"),
        Err(ArtifactError::NotFound(_))
    ));

    // Symlink escape is atomically rejected via O_NOFOLLOW with NotFound.
    let outside = dir.join("outside.txt");
    std::fs::write(&outside, "secret").unwrap();
    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(&outside, art_dir.join("escape.html")).unwrap();
        assert!(matches!(
            open_artifact_file(&art_dir, "escape.html"),
            Err(ArtifactError::NotFound(_))
        ));
    }

    // Oversized file (> 32 MiB) is rejected via fstat with TooLarge.
    let big = art_dir.join("huge.html");
    let f = std::fs::File::create(&big).unwrap();
    f.set_len(MAX_ARTIFACT_BYTES + 1).unwrap();
    drop(f);
    assert!(matches!(
        open_artifact_file(&art_dir, "huge.html"),
        Err(ArtifactError::TooLarge { .. })
    ));

    let _ = std::fs::remove_dir_all(&dir);
}
