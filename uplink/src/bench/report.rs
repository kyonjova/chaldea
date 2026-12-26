use serde_json::Value;

use super::types::{
    ParsedBenchmarkResults, ParsedDecode, ParsedEvalProfile, ParsedMixed, ParsedPrefill,
    ParsedSmoke, ParsedSpeedBench, ParsedSpeedBenchCategory, ParsedSpeedBenchThroughputCell,
    ParsedTetris, ParsedTimings, ParsedToolEval, ParsedToolEvalCapability, ParsedToolEvalCategory,
    ParsedToolEvalNotPassed,
};

/// Extract a typed, UI-ready summary from a raw `AstrolabeReport` JSON document (v0.1.0–v0.1.6+).
pub fn parse_astrolabe_report(report: &Value) -> ParsedBenchmarkResults {
    let mut out = ParsedBenchmarkResults {
        astrolabe_version: report
            .pointer("/provenance/astrolabe_version")
            .and_then(Value::as_str)
            .map(str::to_owned),
        model_id: report
            .pointer("/provenance/model/id")
            .and_then(Value::as_str)
            .map(str::to_owned),
        cancelled_early: report
            .pointer("/provenance/cancelled_early")
            .and_then(Value::as_bool)
            .unwrap_or(false),
        ..Default::default()
    };

    let sustained_mode = report
        .pointer("/provenance/config/agg_mode")
        .and_then(Value::as_str)
        .is_some_and(|m| m.eq_ignore_ascii_case("sustained"));

    if let Some(smoke) = report.get("smoke").filter(|v| v.is_object()) {
        out.smoke = Some(parse_smoke_section(smoke, &mut out.headline));
    }
    if let Some(prefill) = report.get("prefill").filter(|v| v.is_object()) {
        out.prefill = Some(parse_prefill_section(prefill, &mut out.headline));
    }
    if let Some(decode) = report.get("decode").filter(|v| v.is_object()) {
        out.decode = Some(parse_decode_section(
            decode,
            sustained_mode,
            &mut out.headline,
        ));
    }
    if let Some(mixed) = report.get("mixed").filter(|v| v.is_object()) {
        out.mixed = Some(parse_mixed_section(mixed, &mut out.headline));
    }
    if let Some(tetris) = report.get("tetris").filter(|v| v.is_object()) {
        out.tetris = Some(parse_tetris_section(tetris, &mut out.headline));
    }
    if let Some(evals) = report.get("evals").and_then(Value::as_array) {
        out.evals = parse_eval_profiles_section(evals, &mut out.headline);
    }
    if let Some(te) = report.get("tool_eval").filter(|v| v.is_object()) {
        out.tool_eval = Some(parse_tool_eval_section(te, &mut out.headline));
    }
    if let Some(sb) = report.get("speed_bench").filter(|v| v.is_object()) {
        out.speed_bench = Some(parse_speed_bench_section(
            sb,
            sustained_mode,
            &mut out.headline,
        ));
    }
    out.timings = parse_timings_section(report, &mut out.headline);

    out
}

fn parse_smoke_section(smoke: &Value, headline: &mut Vec<String>) -> ParsedSmoke {
    let checks = smoke
        .get("checks")
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or(&[]);
    let (passed, total) = if !checks.is_empty() {
        let p = checks
            .iter()
            .filter(|c| {
                c.get("passed")
                    .or_else(|| c.get("ok"))
                    .and_then(Value::as_bool)
                    .unwrap_or(false)
            })
            .count();
        (p, checks.len())
    } else {
        let p = smoke
            .get("passed")
            .or_else(|| smoke.get("passed_count"))
            .and_then(Value::as_u64)
            .unwrap_or(0) as usize;
        let t = smoke.get("total").and_then(Value::as_u64).unwrap_or(0) as usize;
        (p, t)
    };
    let ok = smoke
        .get("ok")
        .or_else(|| smoke.get("all_passed"))
        .and_then(Value::as_bool)
        .unwrap_or(total > 0 && passed == total);
    headline.push(format!(
        "smoke: {} ({passed}/{total} checks)",
        if ok { "PASS" } else { "FAIL" }
    ));
    ParsedSmoke { ok, passed, total }
}

fn parse_prefill_section(prefill: &Value, headline: &mut Vec<String>) -> ParsedPrefill {
    let points = prefill
        .get("points")
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or(&[]);
    let points_total = points.len();
    let points_ok = points
        .iter()
        .filter(|p| p.get("ok").and_then(Value::as_bool).unwrap_or(false))
        .count();
    let peak_prefill_tok_s = points
        .iter()
        .filter_map(|p| p.get("prefill_tok_s").and_then(Value::as_f64))
        .fold(None::<f64>, |acc, v| Some(acc.map_or(v, |a| a.max(v))));
    let max_context_tokens = points
        .iter()
        .filter(|p| p.get("ok").and_then(Value::as_bool).unwrap_or(false))
        .filter_map(|p| {
            p.get("actual_prompt_tokens")
                .and_then(Value::as_u64)
                .or_else(|| p.get("target_tokens").and_then(Value::as_u64))
        })
        .max();
    let prefix_cache_speedup_x = prefill
        .pointer("/prefix_cache_check/speedup_x")
        .and_then(Value::as_f64);
    let mut summary = format!("prefill: {points_ok}/{points_total} pts");
    if let Some(pk) = peak_prefill_tok_s {
        summary.push_str(&format!(" · peak {pk:.0} tok/s"));
    }
    if let Some(sp) = prefix_cache_speedup_x {
        summary.push_str(&format!(" · cache {sp:.1}x"));
    }
    headline.push(summary);
    ParsedPrefill {
        points_ok,
        points_total,
        peak_prefill_tok_s,
        max_context_tokens,
        prefix_cache_speedup_x,
    }
}

fn parse_decode_section(
    decode: &Value,
    sustained_mode: bool,
    headline: &mut Vec<String>,
) -> ParsedDecode {
    let cells = decode
        .get("cells")
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or(&[]);
    let cells_count = cells.len();
    let pick_agg = |c: &Value| -> Option<f64> {
        if sustained_mode {
            c.get("sustained_agg_tok_s")
                .and_then(Value::as_f64)
                .or_else(|| c.get("aggregate_tok_s").and_then(Value::as_f64))
        } else {
            c.get("overlap_agg_tok_s")
                .and_then(Value::as_f64)
                .or_else(|| c.get("sustained_agg_tok_s").and_then(Value::as_f64))
                .or_else(|| c.get("aggregate_tok_s").and_then(Value::as_f64))
        }
    };
    let c1_tok_s = cells
        .iter()
        .filter(|c| c.get("concurrency").and_then(Value::as_u64) == Some(1))
        .filter_map(pick_agg)
        .fold(None::<f64>, |acc, v| Some(acc.map_or(v, |a| a.max(v))));
    let mut peak_agg_tok_s = None::<f64>;
    let mut peak_concurrency = None::<usize>;
    let mut peak_1s_tok_s = None::<f64>;
    let mut mtp_sum = 0.0f64;
    let mut mtp_n = 0usize;
    let mut tps_sum = 0.0f64;
    let mut tps_n = 0usize;
    for c in cells {
        let agg = pick_agg(c);
        if let Some(v) = agg
            && peak_agg_tok_s.is_none_or(|cur| v > cur)
        {
            peak_agg_tok_s = Some(v);
            peak_concurrency = c
                .get("concurrency")
                .and_then(Value::as_u64)
                .map(|u| u as usize);
        }
        if let Some(p1) = c.get("peak_1s_agg_tok_s").and_then(Value::as_f64) {
            peak_1s_tok_s = Some(peak_1s_tok_s.map_or(p1, |a| a.max(p1)));
        }
        if let Some(m) = c.get("mtp_acceptance_rate").and_then(Value::as_f64) {
            mtp_sum += m;
            mtp_n += 1;
        }
        if let Some(t) = c.get("tokens_per_verify_step").and_then(Value::as_f64) {
            tps_sum += t;
            tps_n += 1;
        }
    }
    let mtp_acceptance_rate = (mtp_n > 0).then_some(mtp_sum / mtp_n as f64);
    let tokens_per_verify_step = (tps_n > 0).then_some(tps_sum / tps_n as f64);
    let mut summary = format!("decode: {cells_count} cells");
    if let Some(c1) = c1_tok_s {
        summary.push_str(&format!(" · C1 {c1:.1} tok/s"));
    }
    if let (Some(pk), Some(cc)) = (peak_agg_tok_s, peak_concurrency)
        && cc > 1
    {
        summary.push_str(&format!(" · C{cc} {pk:.1} tok/s"));
    }
    if let Some(m) = mtp_acceptance_rate {
        summary.push_str(&format!(" · MTP {:.0}%", m * 100.0));
    }
    headline.push(summary);
    ParsedDecode {
        cells_count,
        c1_tok_s,
        peak_agg_tok_s,
        peak_concurrency,
        peak_1s_tok_s,
        mtp_acceptance_rate,
        tokens_per_verify_step,
    }
}

fn parse_mixed_section(mixed: &Value, headline: &mut Vec<String>) -> ParsedMixed {
    let pm = ParsedMixed {
        concurrency: mixed
            .get("concurrency")
            .and_then(Value::as_u64)
            .unwrap_or(0) as usize,
        requests_ok: mixed
            .get("requests_ok")
            .and_then(Value::as_u64)
            .unwrap_or(0) as usize,
        requests_failed: mixed
            .get("requests_failed")
            .and_then(Value::as_u64)
            .unwrap_or(0) as usize,
        aggregate_tok_s: mixed
            .get("aggregate_tok_s")
            .and_then(Value::as_f64)
            .unwrap_or(0.0),
        peak_1s_agg_tok_s: mixed.get("peak_1s_agg_tok_s").and_then(Value::as_f64),
        needle_checks_passed: mixed
            .get("needle_checks_passed")
            .and_then(Value::as_u64)
            .unwrap_or(0) as usize,
        needle_checks_total: mixed
            .get("needle_checks_total")
            .and_then(Value::as_u64)
            .unwrap_or(0) as usize,
        hygiene_issues: mixed
            .get("hygiene_issues")
            .and_then(Value::as_u64)
            .unwrap_or(0) as usize,
        wall_s: mixed.get("wall_s").and_then(Value::as_f64).unwrap_or(0.0),
    };
    headline.push(format!(
        "mixed (C{}): {}/{} ok · {:.1} tok/s · needles {}/{}",
        pm.concurrency,
        pm.requests_ok,
        pm.requests_ok + pm.requests_failed,
        pm.aggregate_tok_s,
        pm.needle_checks_passed,
        pm.needle_checks_total
    ));
    pm
}

fn parse_tetris_section(tetris: &Value, headline: &mut Vec<String>) -> ParsedTetris {
    let pt = ParsedTetris {
        ok: tetris.get("ok").and_then(Value::as_bool).unwrap_or(false),
        error: tetris
            .get("error")
            .and_then(Value::as_str)
            .map(str::to_owned),
        finish_reason: tetris
            .get("finish_reason")
            .and_then(Value::as_str)
            .map(str::to_owned),
        wall_s: tetris.get("wall_s").and_then(Value::as_f64).unwrap_or(0.0),
        completion_tokens: tetris
            .get("completion_tokens")
            .and_then(Value::as_u64)
            .unwrap_or(0),
        ttft_ms: tetris.get("ttft_ms").and_then(Value::as_f64),
        ttfa_ms: tetris.get("ttfa_ms").and_then(Value::as_f64),
        decode_tok_s: tetris.get("decode_tok_s").and_then(Value::as_f64),
        peak_1s_tok_s: tetris.get("peak_1s_tok_s").and_then(Value::as_f64),
        answer_decode_tok_s: tetris.get("answer_decode_tok_s").and_then(Value::as_f64),
        mtp_acceptance_rate: tetris.get("mtp_acceptance_rate").and_then(Value::as_f64),
        has_html_doc: tetris
            .get("has_html_doc")
            .and_then(Value::as_bool)
            .unwrap_or(false),
        has_canvas_or_svg: tetris
            .get("has_canvas_or_svg")
            .and_then(Value::as_bool)
            .unwrap_or(false),
        has_web_audio: tetris
            .get("has_web_audio")
            .and_then(Value::as_bool)
            .unwrap_or(false),
        has_game_loop: tetris
            .get("has_game_loop")
            .and_then(Value::as_bool)
            .unwrap_or(false),
        html_bytes: tetris
            .get("html_bytes")
            .and_then(Value::as_u64)
            .unwrap_or(0) as usize,
        saved_html_path: tetris
            .get("saved_html_path")
            .and_then(Value::as_str)
            .map(str::to_owned),
        hygiene_clean: tetris
            .get("hygiene_clean")
            .and_then(Value::as_bool)
            .unwrap_or(false),
    };
    let checks = [
        pt.has_html_doc,
        pt.has_canvas_or_svg,
        pt.has_web_audio,
        pt.has_game_loop,
    ]
    .into_iter()
    .filter(|&b| b)
    .count();
    let rate = pt
        .decode_tok_s
        .map(|v| format!(" · {v:.1} tok/s"))
        .unwrap_or_default();
    headline.push(format!(
        "tetris: {}{} · {} tok · {checks}/4 features (html/canvas/audio/loop)",
        if pt.ok { "PASS" } else { "FAIL" },
        rate,
        pt.completion_tokens
    ));
    pt
}

fn parse_eval_profiles_section(
    evals: &[Value],
    headline: &mut Vec<String>,
) -> Vec<ParsedEvalProfile> {
    let mut out = Vec::new();
    for ev in evals {
        if !ev.is_object() {
            continue;
        }
        let wilson_ci_95 = ev
            .get("wilson_ci_95")
            .and_then(Value::as_array)
            .and_then(|arr| {
                if arr.len() == 2 {
                    Some((arr[0].as_f64()?, arr[1].as_f64()?))
                } else {
                    None
                }
            });
        let mut label_counts = std::collections::BTreeMap::new();
        if let Some(obj) = ev.get("label_counts").and_then(Value::as_object) {
            for (k, v) in obj {
                if let Some(n) = v.as_u64() {
                    label_counts.insert(k.clone(), n as usize);
                }
            }
        }
        let pe = ParsedEvalProfile {
            profile_id: ev
                .get("profile_id")
                .and_then(Value::as_str)
                .unwrap_or("eval")
                .to_owned(),
            label: ev
                .get("label")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_owned(),
            requested_runs: ev
                .get("requested_runs")
                .and_then(Value::as_u64)
                .unwrap_or(0) as usize,
            completed_runs: ev
                .get("completed_runs")
                .and_then(Value::as_u64)
                .unwrap_or(0) as usize,
            ok_runs: ev.get("ok_runs").and_then(Value::as_u64).unwrap_or(0) as usize,
            failed_runs: ev.get("failed_runs").and_then(Value::as_u64).unwrap_or(0) as usize,
            correct_count: ev.get("correct_count").and_then(Value::as_u64).unwrap_or(0) as usize,
            finished_count: ev
                .get("finished_count")
                .and_then(Value::as_u64)
                .unwrap_or(0) as usize,
            pass_rate_pct: ev
                .get("pass_rate_pct")
                .and_then(Value::as_f64)
                .unwrap_or(0.0),
            finished_pass_rate_pct: ev.get("finished_pass_rate_pct").and_then(Value::as_f64),
            wilson_ci_95,
            aggregate_tok_s: ev
                .get("aggregate_tok_s")
                .and_then(Value::as_f64)
                .unwrap_or(0.0),
            median_decode_tok_s: ev.pointer("/decode_tok_s/p50").and_then(Value::as_f64),
            median_ttft_ms: ev.pointer("/ttft_ms/p50").and_then(Value::as_f64),
            mtp_acceptance_rate: ev.get("mtp_acceptance_rate").and_then(Value::as_f64),
            wall_s: ev.get("wall_s").and_then(Value::as_f64).unwrap_or(0.0),
            expected_summary: ev
                .get("expected_summary")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_owned(),
            label_counts,
        };
        let ci = pe
            .wilson_ci_95
            .map(|(lo, hi)| format!(", 95% CI {lo:.1}–{hi:.1}%"))
            .unwrap_or_default();
        headline.push(format!(
            "{}: {}/{} ({:.1}%{ci}) · {:.1} tok/s",
            pe.profile_id,
            pe.correct_count,
            pe.completed_runs,
            pe.pass_rate_pct,
            pe.aggregate_tok_s
        ));
        out.push(pe);
    }
    out
}

fn parse_tool_eval_section(te: &Value, headline: &mut Vec<String>) -> ParsedToolEval {
    let categories = te
        .get("categories")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter(|c| c.is_object())
                .map(|c| ParsedToolEvalCategory {
                    category: c
                        .get("category")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_owned(),
                    label: c
                        .get("label")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_owned(),
                    earned: c.get("earned").and_then(Value::as_u64).unwrap_or(0),
                    max: c.get("max").and_then(Value::as_u64).unwrap_or(0),
                    percent: c.get("percent").and_then(Value::as_f64).unwrap_or(0.0),
                    pass_count: c.get("pass_count").and_then(Value::as_u64).unwrap_or(0) as usize,
                    partial_count: c.get("partial_count").and_then(Value::as_u64).unwrap_or(0)
                        as usize,
                    fail_count: c.get("fail_count").and_then(Value::as_u64).unwrap_or(0) as usize,
                })
                .collect()
        })
        .unwrap_or_default();
    let capabilities = te
        .get("capabilities")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter(|c| c.is_object())
                .map(|c| ParsedToolEvalCapability {
                    capability: c
                        .get("capability")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_owned(),
                    label: c
                        .get("label")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_owned(),
                    earned: c.get("earned").and_then(Value::as_u64).unwrap_or(0),
                    max: c.get("max").and_then(Value::as_u64).unwrap_or(0),
                    percent: c.get("percent").and_then(Value::as_f64).unwrap_or(0.0),
                    scenarios: c.get("scenarios").and_then(Value::as_u64).unwrap_or(0) as usize,
                })
                .collect()
        })
        .unwrap_or_default();
    let all_not_passed: Vec<ParsedToolEvalNotPassed> = te
        .get("not_passed")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter(|n| n.is_object())
                .map(|n| ParsedToolEvalNotPassed {
                    scenario_id: n
                        .get("scenario_id")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_owned(),
                    status: n
                        .get("status")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_owned(),
                    points: n.get("points").and_then(Value::as_u64).unwrap_or(0),
                    summary: n
                        .get("summary")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_owned(),
                    failure_kind: n
                        .get("failure_kind")
                        .and_then(Value::as_str)
                        .map(str::to_owned),
                    safety_violation: n
                        .get("safety_violation")
                        .and_then(Value::as_bool)
                        .unwrap_or(false),
                })
                .collect()
        })
        .unwrap_or_default();
    let not_passed_count = all_not_passed.len();
    let safety_warnings = te
        .get("safety_warnings")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(Value::as_str)
                .map(str::to_owned)
                .collect()
        })
        .unwrap_or_default();
    let pte = ParsedToolEval {
        ok: te.get("ok").and_then(Value::as_bool).unwrap_or(false),
        status: te
            .get("status")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned(),
        error: te.get("error").and_then(Value::as_str).map(str::to_owned),
        final_score: te.get("final_score").and_then(Value::as_f64),
        rating: te.get("rating").and_then(Value::as_str).map(str::to_owned),
        total_points: te.get("total_points").and_then(Value::as_u64),
        max_points: te.get("max_points").and_then(Value::as_u64),
        scenarios_total: te
            .get("scenarios_total")
            .and_then(Value::as_u64)
            .unwrap_or(0) as usize,
        pass_count: te.get("pass_count").and_then(Value::as_u64).unwrap_or(0) as usize,
        partial_count: te.get("partial_count").and_then(Value::as_u64).unwrap_or(0) as usize,
        fail_count: te.get("fail_count").and_then(Value::as_u64).unwrap_or(0) as usize,
        graded_count: te.get("graded_count").and_then(Value::as_u64).unwrap_or(0) as usize,
        pass_rate_pct: te.get("pass_rate_pct").and_then(Value::as_f64),
        completion_rate_pct: te.get("completion_rate_pct").and_then(Value::as_f64),
        deployability: te.get("deployability").and_then(Value::as_f64),
        responsiveness: te.get("responsiveness").and_then(Value::as_f64),
        median_turn_ms: te.get("median_turn_ms").and_then(Value::as_f64),
        total_tokens: te.get("total_tokens").and_then(Value::as_u64),
        wall_s: te.get("wall_s").and_then(Value::as_f64).unwrap_or(0.0),
        hardmode: te.get("hardmode").and_then(Value::as_bool).unwrap_or(false),
        parallel: te.get("parallel").and_then(Value::as_u64).unwrap_or(0) as usize,
        leaderboard_settings: te
            .get("leaderboard_settings")
            .and_then(Value::as_bool)
            .unwrap_or(false),
        safety_warnings,
        categories,
        capabilities,
        not_passed_count,
        not_passed: all_not_passed,
    };
    let score_part = match (pte.final_score, pte.rating.as_deref()) {
        (Some(sc), Some(r)) => format!("{sc:.1} ({r})"),
        (Some(sc), None) => format!("{sc:.1}"),
        _ => {
            if pte.ok {
                "PASS".into()
            } else {
                "FAIL".into()
            }
        }
    };
    headline.push(format!(
        "tool-eval: {score_part} · {}/{} pass ({} partial, {} fail)",
        pte.pass_count, pte.scenarios_total, pte.partial_count, pte.fail_count
    ));
    pte
}

fn parse_speed_bench_section(
    sb: &Value,
    sustained_mode: bool,
    headline: &mut Vec<String>,
) -> ParsedSpeedBench {
    let qualitative: Vec<ParsedSpeedBenchCategory> = sb
        .get("qualitative")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter(|c| c.is_object())
                .map(|c| ParsedSpeedBenchCategory {
                    category: c
                        .get("category")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_owned(),
                    prompts_total: c.get("prompts_total").and_then(Value::as_u64).unwrap_or(0)
                        as usize,
                    prompts_ok: c.get("prompts_ok").and_then(Value::as_u64).unwrap_or(0) as usize,
                    prompts_failed: c.get("prompts_failed").and_then(Value::as_u64).unwrap_or(0)
                        as usize,
                    turns_completed: c
                        .get("turns_completed")
                        .and_then(Value::as_u64)
                        .unwrap_or(0) as usize,
                    concurrency: c.get("concurrency").and_then(Value::as_u64).unwrap_or(1) as usize,
                    wall_s: c.get("wall_s").and_then(Value::as_f64).unwrap_or(0.0),
                    aggregate_tok_s: c
                        .get("aggregate_tok_s")
                        .and_then(Value::as_f64)
                        .unwrap_or(0.0),
                    median_decode_tok_s: c
                        .pointer("/request_decode_tok_s/p50")
                        .and_then(Value::as_f64),
                    median_ttft_ms: c.pointer("/ttft_ms/p50").and_then(Value::as_f64),
                    median_itl_ms: c.pointer("/itl_ms/p50").and_then(Value::as_f64),
                    mean_acceptance_len: c.get("mean_acceptance_len").and_then(Value::as_f64),
                    mtp_acceptance_rate: c.get("mtp_acceptance_rate").and_then(Value::as_f64),
                    verify_steps_per_sec: c.get("verify_steps_per_sec").and_then(Value::as_f64),
                    effective_weight_bandwidth_gb_s: c
                        .get("effective_weight_bandwidth_gb_s")
                        .and_then(Value::as_f64),
                })
                .collect()
        })
        .unwrap_or_default();

    let throughput: Vec<ParsedSpeedBenchThroughputCell> = sb
        .get("throughput")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter(|c| c.is_object())
                .map(|c| ParsedSpeedBenchThroughputCell {
                    isl_label: c
                        .get("isl_label")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_owned(),
                    isl_target_tokens: c
                        .get("isl_target_tokens")
                        .and_then(Value::as_u64)
                        .unwrap_or(0) as usize,
                    entropy_tier: c
                        .get("entropy_tier")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_owned(),
                    concurrency: c.get("concurrency").and_then(Value::as_u64).unwrap_or(1) as usize,
                    prompts_total: c.get("prompts_total").and_then(Value::as_u64).unwrap_or(0)
                        as usize,
                    prompts_ok: c.get("prompts_ok").and_then(Value::as_u64).unwrap_or(0) as usize,
                    prompts_failed: c.get("prompts_failed").and_then(Value::as_u64).unwrap_or(0)
                        as usize,
                    wall_s: c.get("wall_s").and_then(Value::as_f64).unwrap_or(0.0),
                    aggregate_tok_s: c
                        .get("aggregate_tok_s")
                        .and_then(Value::as_f64)
                        .unwrap_or(0.0),
                    sustained_agg_tok_s: c
                        .get("sustained_agg_tok_s")
                        .and_then(Value::as_f64)
                        .unwrap_or(0.0),
                    median_decode_tok_s: c
                        .pointer("/request_decode_tok_s/p50")
                        .and_then(Value::as_f64),
                    median_ttft_ms: c.pointer("/ttft_ms/p50").and_then(Value::as_f64),
                    median_itl_ms: c.pointer("/itl_ms/p50").and_then(Value::as_f64),
                    mean_acceptance_len: c.get("mean_acceptance_len").and_then(Value::as_f64),
                    mtp_acceptance_rate: c.get("mtp_acceptance_rate").and_then(Value::as_f64),
                    verify_steps_per_sec: c.get("verify_steps_per_sec").and_then(Value::as_f64),
                    effective_weight_bandwidth_gb_s: c
                        .get("effective_weight_bandwidth_gb_s")
                        .and_then(Value::as_f64),
                })
                .collect()
        })
        .unwrap_or_default();

    let peak_throughput_agg_tok_s = throughput
        .iter()
        .map(|c| {
            if sustained_mode && c.sustained_agg_tok_s > 0.0 {
                c.sustained_agg_tok_s
            } else {
                c.aggregate_tok_s
            }
        })
        .filter(|v| *v > 0.0)
        .fold(None::<f64>, |acc, v| Some(acc.map_or(v, |a| a.max(v))));

    let peak_effective_bw_gb_s = qualitative
        .iter()
        .filter_map(|c| c.effective_weight_bandwidth_gb_s)
        .chain(
            throughput
                .iter()
                .filter_map(|c| c.effective_weight_bandwidth_gb_s),
        )
        .fold(None::<f64>, |acc, v| Some(acc.map_or(v, |a| a.max(v))));

    let skipped_isls = sb
        .get("skipped_isls")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(Value::as_str)
                .map(str::to_owned)
                .collect()
        })
        .unwrap_or_default();

    let psb = ParsedSpeedBench {
        ok: sb.get("ok").and_then(Value::as_bool).unwrap_or(false),
        error: sb.get("error").and_then(Value::as_str).map(str::to_owned),
        dataset_source: sb
            .get("dataset_source")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned(),
        learned_drafter: sb
            .get("learned_drafter")
            .and_then(Value::as_bool)
            .unwrap_or(false),
        max_tokens_per_turn: sb
            .get("max_tokens_per_turn")
            .and_then(Value::as_u64)
            .unwrap_or(0) as usize,
        per_category_cap: sb
            .get("per_category_cap")
            .and_then(Value::as_u64)
            .map(|v| v as usize),
        skipped_placeholder_count: sb
            .get("skipped_placeholder_count")
            .and_then(Value::as_u64)
            .unwrap_or(0) as usize,
        skipped_isls,
        wall_s: sb.get("wall_s").and_then(Value::as_f64).unwrap_or(0.0),
        macro_acceptance_len: sb.get("macro_acceptance_len").and_then(Value::as_f64),
        macro_mtp_acceptance_rate: sb.get("macro_mtp_acceptance_rate").and_then(Value::as_f64),
        macro_decode_tok_s: sb.get("macro_decode_tok_s").and_then(Value::as_f64),
        peak_throughput_agg_tok_s,
        peak_effective_bw_gb_s,
        qualitative,
        throughput,
    };

    if !psb.qualitative.is_empty() {
        let mut line = format!("speed-bench: {} domains", psb.qualitative.len());
        if let Some(tau) = psb.macro_acceptance_len {
            line.push_str(&format!(" · macro τ={tau:.2}"));
        }
        if let Some(mtp) = psb.macro_mtp_acceptance_rate {
            line.push_str(&format!(" · MTP {:.1}%", mtp * 100.0));
        }
        if let Some(tok_s) = psb.macro_decode_tok_s {
            line.push_str(&format!(" · {tok_s:.1} tok/s"));
        }
        headline.push(line);
    }
    if !psb.throughput.is_empty() {
        let mut line = format!("speed-bench-throughput: {} cells", psb.throughput.len());
        if let Some(pk) = psb.peak_throughput_agg_tok_s {
            line.push_str(&format!(" · peak {pk:.1} tok/s"));
        }
        if let Some(bw) = psb.peak_effective_bw_gb_s {
            line.push_str(&format!(" · peak {bw:.0} GB/s eff BW"));
        }
        headline.push(line);
    }
    if psb.qualitative.is_empty() && psb.throughput.is_empty() {
        let status = if psb.ok { "PASS" } else { "FAIL" };
        headline.push(format!("speed-bench: {status}"));
    }
    psb
}

#[derive(Default)]
struct TimingsAcc {
    samples: usize,
    prompt_ms: Vec<f64>,
    predicted_ms: Vec<f64>,
    prompt_per_second: Vec<f64>,
    predicted_per_second: Vec<f64>,
}

impl TimingsAcc {
    fn push_obj(&mut self, obj: &serde_json::Map<String, Value>) {
        let finite = |k: &str| obj.get(k).and_then(Value::as_f64).filter(|v| v.is_finite());
        let prompt_ms = finite("prompt_ms").or_else(|| finite("prefill_ms"));
        let predicted_ms = finite("predicted_ms").or_else(|| finite("decode_ms"));
        let prompt_tps = finite("prompt_per_second");
        let predicted_tps = finite("predicted_per_second");
        if prompt_ms.is_none()
            && predicted_ms.is_none()
            && prompt_tps.is_none()
            && predicted_tps.is_none()
        {
            return;
        }
        self.samples += 1;
        if let Some(v) = prompt_ms {
            self.prompt_ms.push(v);
        }
        if let Some(v) = predicted_ms {
            self.predicted_ms.push(v);
        }
        if let Some(v) = prompt_tps {
            self.prompt_per_second.push(v);
        }
        if let Some(v) = predicted_tps {
            self.predicted_per_second.push(v);
        }
    }

    fn push_value(&mut self, val: &Value) {
        if let Some(obj) = val.as_object() {
            self.push_obj(obj);
        } else if let Some(arr) = val.as_array() {
            for item in arr {
                if let Some(obj) = item.as_object() {
                    self.push_obj(obj);
                }
            }
        }
    }

    fn collect_from_item(&mut self, item: &Value) {
        if let Some(timings) = item.get("timings") {
            self.push_value(timings);
        }
    }
}

fn mean(vals: &[f64]) -> Option<f64> {
    (!vals.is_empty()).then(|| vals.iter().sum::<f64>() / vals.len() as f64)
}

fn percentile_nearest_rank(vals: &mut [f64], pct: f64) -> Option<f64> {
    if vals.is_empty() {
        return None;
    }
    vals.sort_by(f64::total_cmp);
    let rank = ((pct / 100.0) * vals.len() as f64).ceil() as usize;
    let idx = rank.saturating_sub(1).min(vals.len() - 1);
    Some(vals[idx])
}

fn parse_timings_section(report: &Value, headline: &mut Vec<String>) -> Option<ParsedTimings> {
    let mut acc = TimingsAcc::default();

    if let Some(top) = report.get("timings") {
        acc.push_value(top);
    }
    if let Some(points) = report.pointer("/prefill/points").and_then(Value::as_array) {
        for pt in points {
            acc.collect_from_item(pt);
        }
    }
    if let Some(cells) = report.pointer("/decode/cells").and_then(Value::as_array) {
        for cell in cells {
            acc.collect_from_item(cell);
            if let Some(reqs) = cell.get("requests").and_then(Value::as_array) {
                for req in reqs {
                    acc.collect_from_item(req);
                }
            }
        }
    }
    if let Some(reqs) = report.pointer("/mixed/requests").and_then(Value::as_array) {
        for req in reqs {
            acc.collect_from_item(req);
        }
    }
    if let Some(tetris) = report.get("tetris") {
        acc.collect_from_item(tetris);
    }
    if let Some(evals) = report.get("evals").and_then(Value::as_array) {
        for ev in evals {
            acc.collect_from_item(ev);
            if let Some(runs) = ev.get("runs").and_then(Value::as_array) {
                for run in runs {
                    acc.collect_from_item(run);
                }
            }
        }
    }

    if acc.samples == 0 {
        return None;
    }

    let prompt_ms_mean = mean(&acc.prompt_ms);
    let prompt_ms_p50 = percentile_nearest_rank(&mut acc.prompt_ms, 50.0);
    let prompt_ms_p95 = percentile_nearest_rank(&mut acc.prompt_ms, 95.0);
    let predicted_ms_mean = mean(&acc.predicted_ms);
    let predicted_ms_p50 = percentile_nearest_rank(&mut acc.predicted_ms, 50.0);
    let predicted_ms_p95 = percentile_nearest_rank(&mut acc.predicted_ms, 95.0);
    let prompt_per_second_mean = mean(&acc.prompt_per_second);
    let predicted_per_second_mean = mean(&acc.predicted_per_second);

    let out = ParsedTimings {
        samples: acc.samples,
        prompt_ms_mean,
        prompt_ms_p50,
        prompt_ms_p95,
        predicted_ms_mean,
        predicted_ms_p50,
        predicted_ms_p95,
        prompt_per_second_mean,
        predicted_per_second_mean,
    };

    let mut parts = Vec::new();
    if let Some(p50) = out.prompt_ms_p50 {
        parts.push(format!("prefill p50 {p50:.0}ms"));
    }
    if let Some(p50) = out.predicted_ms_p50 {
        parts.push(format!("decode p50 {p50:.0}ms"));
    }
    if parts.is_empty() {
        if let Some(pps) = out.prompt_per_second_mean {
            parts.push(format!("prefill {pps:.1} tok/s"));
        }
        if let Some(dps) = out.predicted_per_second_mean {
            parts.push(format!("decode {dps:.1} tok/s"));
        }
    }
    if !parts.is_empty() {
        headline.push(format!(
            "timings: {} ({} req)",
            parts.join(" · "),
            out.samples
        ));
    }

    Some(out)
}
