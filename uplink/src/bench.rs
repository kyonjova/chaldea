//! Optional `astrolabe` benchmark & smoke-test runner.
//!
//! Hands off on-demand smoke checks and benchmark sweeps to an installed `astrolabe` binary
//! targeting the currently serving Flare group (resolved by Uplink; clients can only choose
//! allowlisted profiles, suites, and thinking modes). Captures the JSON report and generates a
//! Discord-ready summary card via `astrolabe discord` for `chaldea top` and Aurora.

use std::collections::VecDeque;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncRead, BufReader};
use tokio::process::Command;
use tokio::sync::{broadcast, watch};

use crate::api::App;

const LOG_LINES: usize = 400;
const HISTORY_LIMIT: usize = 10;
const PROFILES: &[&str] = &["quick", "c1", "standard", "full"];
const THINKING_MODES: &[&str] = &["auto64", "uncap", "no-think"];
const AGG_MODES: &[&str] = &["overlap", "sustained"];

#[derive(Clone, Copy, Debug, Serialize)]
pub struct SuiteDescriptor {
    pub id: &'static str,
    pub category: &'static str,
    pub description: &'static str,
    pub aliases: &'static [&'static str],
}

pub const SUITE_CATALOG: &[SuiteDescriptor] = &[
    SuiteDescriptor {
        id: "all",
        category: "perf",
        description: "Core performance sweep (smoke, prefill, decode, and mixed except on c1)",
        aliases: &[],
    },
    SuiteDescriptor {
        id: "smoke",
        category: "perf",
        description: "Fast endpoint, streaming, hygiene, and protocol sanity check",
        aliases: &[],
    },
    SuiteDescriptor {
        id: "prefill",
        category: "perf",
        description: "Cold-prefill scaling, prefix-cache speedup, and deep-context decode",
        aliases: &[],
    },
    SuiteDescriptor {
        id: "decode",
        category: "perf",
        description: "Multi-domain (prose/STEM/business/coding) concurrency decode sweep",
        aliases: &[],
    },
    SuiteDescriptor {
        id: "mixed",
        category: "perf",
        description: "Deterministic replayable mixed-traffic session benchmark",
        aliases: &[],
    },
    SuiteDescriptor {
        id: "tetris",
        category: "coding",
        description: "One-shot unbounded Tetris coding benchmark (HTML/Canvas/Web Audio/game loop)",
        aliases: &[],
    },
    SuiteDescriptor {
        id: "hotel",
        category: "eval",
        description: "100-room RGB cycling lights reasoning consistency eval (expected: 48)",
        aliases: &["hotel-lights", "lights"],
    },
    SuiteDescriptor {
        id: "estonia",
        category: "eval",
        description: "Long-context (~700K char) Estonia vendor-chain reasoning consistency eval",
        aliases: &["estonia-v2"],
    },
    SuiteDescriptor {
        id: "estonia-long",
        category: "eval",
        description: "Estonia long-context reasoning eval with high-reasoning-effort instructions",
        aliases: &[],
    },
    SuiteDescriptor {
        id: "lavd",
        category: "eval",
        description: "167-row CSV ticket ledger context-consistency & arithmetic eval (72, 46.0)",
        aliases: &["lavd-test", "ledger-lavd"],
    },
    SuiteDescriptor {
        id: "needle-checksum",
        category: "eval",
        description: "8K-token synthetic needle dataset submitted via tool call (expected: 3332)",
        aliases: &["needle", "checksum", "checksum-3332"],
    },
    SuiteDescriptor {
        id: "tool-eval",
        category: "agentic",
        description: "SeraphimSerapis tool-eval-bench (92 multi-turn tool-calling scenarios)",
        aliases: &["tool-eval-bench"],
    },
    SuiteDescriptor {
        id: "speed-bench",
        category: "specdec",
        description: "NVIDIA SPEED-Bench Qualitative (11 domains, multi-turn; per-domain & macro acceptance length τ, MTP%, decode tok/s)",
        aliases: &["speedbench", "speed-qual"],
    },
    SuiteDescriptor {
        id: "speed-bench-throughput",
        category: "specdec",
        description: "NVIDIA SPEED-Bench Throughput (ISL 1K–100K × low/mixed/high entropy × concurrency sweep)",
        aliases: &["speed-tp", "speedbench-throughput"],
    },
];

pub fn catalog_metadata() -> Value {
    json!({
        "profiles": PROFILES,
        "thinking_modes": THINKING_MODES,
        "agg_modes": AGG_MODES,
        "suites": SUITE_CATALOG,
    })
}

fn canonicalize_suite(raw: &str) -> Option<&'static str> {
    let norm = raw.trim().to_ascii_lowercase();
    for entry in SUITE_CATALOG {
        if entry.id == norm || entry.aliases.contains(&norm.as_str()) {
            return Some(entry.id);
        }
    }
    None
}

fn now_millis() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct BenchmarkEvalOptions {
    /// Override measured run count for eval suites (`hotel`, `estonia`, `estonia-long`, `lavd`, `needle-checksum`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub eval_runs: Option<usize>,
    /// Override concurrency for eval suites.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub eval_concurrency: Option<usize>,
    /// Override max_tokens for eval suites (`0` = unbounded).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub eval_max_tokens: Option<usize>,
    /// Scenarios run in parallel for `tool-eval`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tool_eval_parallel: Option<usize>,
    /// Include Hard Mode scenarios in `tool-eval`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tool_eval_hardmode: Option<bool>,
    /// Maximum turns per scenario for `tool-eval`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tool_eval_max_turns: Option<usize>,
    /// Per-request timeout in seconds for `tool-eval`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tool_eval_timeout: Option<u64>,
    /// Sampling temperature passed to `tool-eval`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tool_eval_temperature: Option<f64>,
    /// Stratified prompts per domain (Qualitative) or per (ISL, entropy) bucket (Throughput); `0` = full split.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub speed_bench_per_category: Option<usize>,
    /// Qualitative domains subset for `speed-bench` (empty = all 11 domains).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub speed_bench_categories: Vec<String>,
    /// Throughput ISL buckets for `speed-bench-throughput` (e.g. `1k`, `8k`, `32k`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub speed_bench_isls: Vec<String>,
    /// Throughput entropy tiers (`low_entropy`, `mixed`, `high_entropy`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub speed_bench_entropies: Vec<String>,
    /// Override concurrency for SPEED-Bench Qualitative track (default: 1 for canonical τ).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub speed_bench_concurrency: Option<usize>,
    /// Max output tokens per turn for SPEED-Bench.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub speed_bench_max_tokens: Option<usize>,
    /// Skip gated upstream rows (e.g. `cais/hle`) when HF auth is unavailable.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub speed_bench_skip_gated: Option<bool>,
}

impl BenchmarkEvalOptions {
    fn is_empty(&self) -> bool {
        self.eval_runs.is_none()
            && self.eval_concurrency.is_none()
            && self.eval_max_tokens.is_none()
            && self.tool_eval_parallel.is_none()
            && self.tool_eval_hardmode.is_none()
            && self.tool_eval_max_turns.is_none()
            && self.tool_eval_timeout.is_none()
            && self.tool_eval_temperature.is_none()
            && self.speed_bench_per_category.is_none()
            && self.speed_bench_categories.is_empty()
            && self.speed_bench_isls.is_empty()
            && self.speed_bench_entropies.is_empty()
            && self.speed_bench_concurrency.is_none()
            && self.speed_bench_max_tokens.is_none()
            && self.speed_bench_skip_gated.is_none()
    }
}

#[derive(Clone, Debug, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct BenchmarkRequest {
    /// Target serving group name; optional when only one group is serving.
    pub group: Option<String>,
    /// `quick` (default), `c1`, `standard` or `full`.
    pub profile: String,
    /// Subset of perf (`all`, `smoke`, `prefill`, `decode`, `mixed`), coding (`tetris`),
    /// reasoning evals (`hotel`, `estonia`, `estonia-long`, `lavd`, `needle-checksum`),
    /// `tool-eval`, and NVIDIA SPEED-Bench (`speed-bench`, `speed-bench-throughput`) (default: `["smoke"]`).
    pub suites: Vec<String>,
    /// `auto64` (default), `uncap` or `no-think`.
    pub thinking: Option<String>,
    /// Aggregate decode tok/s windowing mode: `overlap` or `sustained`.
    pub agg_mode: Option<String>,
    /// Override measured run count for opt-in eval profiles.
    pub eval_runs: Option<usize>,
    /// Override concurrency for opt-in eval profiles.
    pub eval_concurrency: Option<usize>,
    /// Override max_tokens for opt-in eval profiles (`0` = unbounded).
    pub eval_max_tokens: Option<usize>,
    /// Scenarios run in parallel for `tool-eval` (1..=64).
    pub tool_eval_parallel: Option<usize>,
    /// Include Hard Mode scenarios in `tool-eval`.
    pub tool_eval_hardmode: Option<bool>,
    /// Maximum turns per scenario for `tool-eval` (1..=200).
    pub tool_eval_max_turns: Option<usize>,
    /// Per-request timeout in seconds for `tool-eval` (30..=3600).
    pub tool_eval_timeout: Option<u64>,
    /// Sampling temperature for `tool-eval` (0.0..=2.0).
    pub tool_eval_temperature: Option<f64>,
    /// Stratified prompts per domain/bucket for SPEED-Bench (`0` = all 880).
    pub speed_bench_per_category: Option<usize>,
    /// Qualitative domains for `speed-bench` (e.g. `["coding", "math", "rag"]`).
    pub speed_bench_categories: Option<Vec<String>>,
    /// Throughput ISL buckets for `speed-bench-throughput` (e.g. `["1k", "8k", "32k"]`).
    pub speed_bench_isls: Option<Vec<String>>,
    /// Throughput entropy tiers (`["low_entropy", "mixed", "high_entropy"]`).
    pub speed_bench_entropies: Option<Vec<String>>,
    /// Override concurrency for SPEED-Bench Qualitative track (1..=256).
    pub speed_bench_concurrency: Option<usize>,
    /// Max output tokens per turn for SPEED-Bench (64..=32768).
    pub speed_bench_max_tokens: Option<usize>,
    /// Skip gated upstream rows (e.g. `cais/hle`) when HF auth is absent.
    pub speed_bench_skip_gated: Option<bool>,
}

impl Default for BenchmarkRequest {
    fn default() -> Self {
        Self {
            group: None,
            profile: "quick".to_owned(),
            suites: vec!["smoke".to_owned()],
            thinking: None,
            agg_mode: None,
            eval_runs: None,
            eval_concurrency: None,
            eval_max_tokens: None,
            tool_eval_parallel: None,
            tool_eval_hardmode: None,
            tool_eval_max_turns: None,
            tool_eval_timeout: None,
            tool_eval_temperature: None,
            speed_bench_per_category: None,
            speed_bench_categories: None,
            speed_bench_isls: None,
            speed_bench_entropies: None,
            speed_bench_concurrency: None,
            speed_bench_max_tokens: None,
            speed_bench_skip_gated: None,
        }
    }
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct ParsedSmoke {
    pub ok: bool,
    pub passed: usize,
    pub total: usize,
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct ParsedPrefill {
    pub points_ok: usize,
    pub points_total: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub peak_prefill_tok_s: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_context_tokens: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub prefix_cache_speedup_x: Option<f64>,
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct ParsedDecode {
    pub cells_count: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub c1_tok_s: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub peak_agg_tok_s: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub peak_concurrency: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub peak_1s_tok_s: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mtp_acceptance_rate: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tokens_per_verify_step: Option<f64>,
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct ParsedMixed {
    pub concurrency: usize,
    pub requests_ok: usize,
    pub requests_failed: usize,
    pub aggregate_tok_s: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub peak_1s_agg_tok_s: Option<f64>,
    pub needle_checks_passed: usize,
    pub needle_checks_total: usize,
    pub hygiene_issues: usize,
    pub wall_s: f64,
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct ParsedTetris {
    pub ok: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub finish_reason: Option<String>,
    pub wall_s: f64,
    pub completion_tokens: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ttft_ms: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ttfa_ms: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub decode_tok_s: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub peak_1s_tok_s: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub answer_decode_tok_s: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mtp_acceptance_rate: Option<f64>,
    pub has_html_doc: bool,
    pub has_canvas_or_svg: bool,
    pub has_web_audio: bool,
    pub has_game_loop: bool,
    pub html_bytes: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub saved_html_path: Option<String>,
    pub hygiene_clean: bool,
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct ParsedEvalProfile {
    pub profile_id: String,
    pub label: String,
    pub requested_runs: usize,
    pub completed_runs: usize,
    pub ok_runs: usize,
    pub failed_runs: usize,
    pub correct_count: usize,
    pub finished_count: usize,
    pub pass_rate_pct: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub finished_pass_rate_pct: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub wilson_ci_95: Option<(f64, f64)>,
    pub aggregate_tok_s: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub median_decode_tok_s: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub median_ttft_ms: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mtp_acceptance_rate: Option<f64>,
    pub wall_s: f64,
    pub expected_summary: String,
    pub label_counts: std::collections::BTreeMap<String, usize>,
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct ParsedToolEvalCategory {
    pub category: String,
    pub label: String,
    pub earned: u64,
    pub max: u64,
    pub percent: f64,
    pub pass_count: usize,
    pub partial_count: usize,
    pub fail_count: usize,
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct ParsedToolEvalCapability {
    pub capability: String,
    pub label: String,
    pub earned: u64,
    pub max: u64,
    pub percent: f64,
    pub scenarios: usize,
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct ParsedToolEvalNotPassed {
    pub scenario_id: String,
    pub status: String,
    pub points: u64,
    pub summary: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub failure_kind: Option<String>,
    pub safety_violation: bool,
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct ParsedToolEval {
    pub ok: bool,
    pub status: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub final_score: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rating: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub total_points: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_points: Option<u64>,
    pub scenarios_total: usize,
    pub pass_count: usize,
    pub partial_count: usize,
    pub fail_count: usize,
    pub graded_count: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pass_rate_pct: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub completion_rate_pct: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub deployability: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub responsiveness: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub median_turn_ms: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub total_tokens: Option<u64>,
    pub wall_s: f64,
    pub hardmode: bool,
    pub parallel: usize,
    pub leaderboard_settings: bool,
    pub safety_warnings: Vec<String>,
    pub categories: Vec<ParsedToolEvalCategory>,
    pub capabilities: Vec<ParsedToolEvalCapability>,
    pub not_passed_count: usize,
    pub not_passed: Vec<ParsedToolEvalNotPassed>,
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct ParsedSpeedBenchCategory {
    pub category: String,
    pub prompts_total: usize,
    pub prompts_ok: usize,
    pub prompts_failed: usize,
    pub turns_completed: usize,
    pub concurrency: usize,
    pub wall_s: f64,
    pub aggregate_tok_s: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub median_decode_tok_s: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub median_ttft_ms: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub median_itl_ms: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mean_acceptance_len: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mtp_acceptance_rate: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub verify_steps_per_sec: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub effective_weight_bandwidth_gb_s: Option<f64>,
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct ParsedSpeedBenchThroughputCell {
    pub isl_label: String,
    pub isl_target_tokens: usize,
    pub entropy_tier: String,
    pub concurrency: usize,
    pub prompts_total: usize,
    pub prompts_ok: usize,
    pub prompts_failed: usize,
    pub wall_s: f64,
    pub aggregate_tok_s: f64,
    pub sustained_agg_tok_s: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub median_decode_tok_s: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub median_ttft_ms: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub median_itl_ms: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mean_acceptance_len: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mtp_acceptance_rate: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub verify_steps_per_sec: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub effective_weight_bandwidth_gb_s: Option<f64>,
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct ParsedSpeedBench {
    pub ok: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    pub dataset_source: String,
    pub learned_drafter: bool,
    pub max_tokens_per_turn: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub per_category_cap: Option<usize>,
    pub skipped_placeholder_count: usize,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub skipped_isls: Vec<String>,
    pub wall_s: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub macro_acceptance_len: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub macro_mtp_acceptance_rate: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub macro_decode_tok_s: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub peak_throughput_agg_tok_s: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub peak_effective_bw_gb_s: Option<f64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub qualitative: Vec<ParsedSpeedBenchCategory>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub throughput: Vec<ParsedSpeedBenchThroughputCell>,
}

/// Structured, UI-ready digest parsed from an Astrolabe JSON report (v0.1.0–v0.1.6+).
#[derive(Clone, Debug, Default, Serialize)]
pub struct ParsedBenchmarkResults {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub astrolabe_version: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub model_id: Option<String>,
    pub cancelled_early: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub smoke: Option<ParsedSmoke>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub prefill: Option<ParsedPrefill>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub decode: Option<ParsedDecode>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mixed: Option<ParsedMixed>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tetris: Option<ParsedTetris>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub evals: Vec<ParsedEvalProfile>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tool_eval: Option<ParsedToolEval>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub speed_bench: Option<ParsedSpeedBench>,
    /// Compact 1-line human-readable summary bullets per completed suite.
    pub headline: Vec<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BenchmarkState {
    Running,
    Succeeded,
    Failed,
    Cancelled,
}

impl BenchmarkState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Running => "running",
            Self::Succeeded => "succeeded",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
        }
    }
}

impl std::fmt::Display for BenchmarkState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct BenchmarkRun {
    pub id: u64,
    pub state: BenchmarkState,
    pub group: String,
    pub launch: String,
    pub model: Option<String>,
    pub url: String,
    pub profile: String,
    pub suites: Vec<String>,
    pub thinking: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub agg_mode: Option<String>,
    #[serde(skip_serializing_if = "BenchmarkEvalOptions::is_empty")]
    pub eval_options: BenchmarkEvalOptions,
    pub started_at: u64,
    pub finished_at: Option<u64>,
    pub requested_by: String,
    pub error: Option<String>,
    pub log: Vec<String>,
    pub report: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub parsed: Option<ParsedBenchmarkResults>,
    pub discord_card: Option<String>,
}

#[derive(Clone, Debug, Serialize)]
pub struct BenchmarkSummary {
    pub id: u64,
    pub state: BenchmarkState,
    pub group: String,
    pub model: Option<String>,
    pub profile: String,
    pub suites: Vec<String>,
    pub started_at: u64,
    pub finished_at: Option<u64>,
    pub error: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub parsed: Option<ParsedBenchmarkResults>,
    pub discord_card: Option<String>,
}

impl From<&BenchmarkRun> for BenchmarkSummary {
    fn from(run: &BenchmarkRun) -> Self {
        Self {
            id: run.id,
            state: run.state,
            group: run.group.clone(),
            model: run.model.clone(),
            profile: run.profile.clone(),
            suites: run.suites.clone(),
            started_at: run.started_at,
            finished_at: run.finished_at,
            error: run.error.clone(),
            parsed: run.parsed.clone(),
            discord_card: run.discord_card.clone(),
        }
    }
}

#[derive(Clone, Debug)]
pub enum BenchmarkEvent {
    State(Box<BenchmarkRun>),
    Line { id: u64, line: String },
}

pub fn benchmark_event_to_json(ev: &BenchmarkEvent) -> (&'static str, Value) {
    match ev {
        BenchmarkEvent::State(run) => {
            // Keep SSE state broadcasts lean: omit multi-MiB raw `report` blob (clients can read
            // `parsed` + `discord_card` immediately or fetch full `report` via `GET /api/benchmark`).
            let mut v = json!(run);
            if let Some(obj) = v.as_object_mut() {
                obj.insert("report".into(), Value::Null);
            }
            ("state", v)
        }
        BenchmarkEvent::Line { id, line } => ("line", json!({ "id": id, "line": line })),
    }
}

#[derive(Default)]
struct BenchState {
    current: Option<BenchmarkRun>,
    history: VecDeque<BenchmarkSummary>,
    cancel: Option<(u64, watch::Sender<Option<String>>)>,
    lease: Option<crate::api::FleetLeaseGuard>,
}

pub struct Bench {
    state: Mutex<BenchState>,
    next: AtomicU64,
    events: broadcast::Sender<BenchmarkEvent>,
}

impl Default for Bench {
    fn default() -> Self {
        let (events, _) = broadcast::channel(256);
        Self {
            state: Mutex::default(),
            next: AtomicU64::new(0),
            events,
        }
    }
}

#[derive(Debug)]
pub enum BenchError {
    BadRequest(String),
    Conflict(String),
    Unavailable(String),
}

impl Bench {
    pub fn snapshot(&self) -> (Option<BenchmarkRun>, Vec<BenchmarkSummary>) {
        let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        (
            state.current.clone(),
            state.history.iter().cloned().collect(),
        )
    }

    pub fn subscribe(&self) -> broadcast::Receiver<BenchmarkEvent> {
        self.events.subscribe()
    }

    pub fn subscriber_count(&self) -> usize {
        self.events.receiver_count()
    }

    pub fn cancel(&self, key: &str) -> Result<BenchmarkRun, String> {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let BenchState {
            current, cancel, ..
        } = &mut *state;
        let Some(run) = current
            .as_mut()
            .filter(|r| r.state == BenchmarkState::Running)
        else {
            return Err("no benchmark is running".into());
        };
        let id = run.id;
        let already = cancel
            .as_ref()
            .is_some_and(|(cid, tx)| *cid == id && tx.borrow().is_some());
        let mut cancel_line = None;
        if !already {
            let line = format!("cancellation requested by {key}");
            if run.log.len() == LOG_LINES {
                run.log.remove(0);
            }
            run.log.push(line.clone());
            cancel_line = Some(line);
            if let Some((_, tx)) = cancel.as_ref().filter(|(cid, _)| *cid == id) {
                let _ = tx.send(Some(key.to_owned()));
            }
        }
        let snap = run.clone();
        drop(state);
        if let Some(line) = cancel_line {
            let _ = self.events.send(BenchmarkEvent::Line { id, line });
        }
        let _ = self
            .events
            .send(BenchmarkEvent::State(Box::new(snap.clone())));
        Ok(snap)
    }

    fn log(&self, id: u64, line: String) {
        let appended = {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(run) = state.current.as_mut().filter(|r| r.id == id) {
                if run.log.len() == LOG_LINES {
                    run.log.remove(0);
                }
                run.log.push(line.clone());
                true
            } else {
                false
            }
        };
        if appended {
            let _ = self.events.send(BenchmarkEvent::Line { id, line });
        }
    }

    fn finish(
        &self,
        id: u64,
        status: BenchmarkState,
        error: Option<String>,
        report: Option<Value>,
        parsed: Option<ParsedBenchmarkResults>,
        discord_card: Option<String>,
    ) -> Option<BenchmarkRun> {
        let finished = {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if state.cancel.as_ref().is_some_and(|(cid, _)| *cid == id) {
                state.cancel = None;
            }
            if status != BenchmarkState::Running {
                state.lease = None;
            }
            let finished = {
                let run = state.current.as_mut().filter(|r| r.id == id)?;
                run.state = status;
                run.finished_at = Some(now_millis());
                run.error = error;
                run.report = report;
                run.parsed = parsed;
                run.discord_card = discord_card;
                run.clone()
            };
            if state.history.len() == HISTORY_LIMIT {
                state.history.pop_front();
            }
            state.history.push_back(BenchmarkSummary::from(&finished));
            finished
        };
        let _ = self
            .events
            .send(BenchmarkEvent::State(Box::new(finished.clone())));
        Some(finished)
    }
}

/// Check whether `program` (`astrolabe` or an explicit path) is executable on this machine.
pub async fn version(program: &Path) -> Option<String> {
    let mut cmd = Command::new(program);
    cmd.arg("--version")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true);
    let out = tokio::time::timeout(Duration::from_secs(3), cmd.output())
        .await
        .ok()?
        .ok()?;
    out.status
        .success()
        .then(|| String::from_utf8_lossy(&out.stdout).trim().to_owned())
        .filter(|s| !s.is_empty())
}

struct ValidatedRequest {
    profile: String,
    suites: Vec<String>,
    thinking: String,
    agg_mode: Option<String>,
    eval_options: BenchmarkEvalOptions,
}

fn validate_request(req: &BenchmarkRequest) -> Result<ValidatedRequest, BenchError> {
    let profile = req.profile.trim().to_ascii_lowercase();
    if !PROFILES.contains(&profile.as_str()) {
        return Err(BenchError::BadRequest(format!(
            "profile must be one of: {}",
            PROFILES.join(", ")
        )));
    }
    let raw_suites: Vec<String> = if req.suites.is_empty() {
        vec!["smoke".to_owned()]
    } else {
        req.suites.clone()
    };
    let mut suites = Vec::with_capacity(raw_suites.len());
    for raw in &raw_suites {
        let Some(canonical) = canonicalize_suite(raw) else {
            let allowed: Vec<&str> = SUITE_CATALOG.iter().map(|s| s.id).collect();
            return Err(BenchError::BadRequest(format!(
                "suite '{}' must be one of: {}",
                raw.trim(),
                allowed.join(", ")
            )));
        };
        if !suites.iter().any(|s: &String| s == canonical) {
            suites.push(canonical.to_owned());
        }
    }
    // Astrolabe treats `--suites all,foo` as just the `all` perf bundle, silently dropping `foo`.
    // When `"all"` is combined with other suites, expand it explicitly so all selected suites run.
    if suites.len() > 1 && suites.iter().any(|s| s == "all") {
        let mut expanded = Vec::with_capacity(suites.len() + 3);
        for s in suites {
            if s == "all" {
                let bundle: &[&str] = if profile == "c1" {
                    &["smoke", "prefill", "decode"]
                } else {
                    &["smoke", "prefill", "decode", "mixed"]
                };
                for b in bundle {
                    if !expanded.iter().any(|x: &String| x == b) {
                        expanded.push((*b).to_owned());
                    }
                }
            } else if !expanded.iter().any(|x| x == &s) {
                expanded.push(s);
            }
        }
        suites = expanded;
    }
    let thinking = req
        .thinking
        .as_deref()
        .map(|s| s.trim().to_ascii_lowercase())
        .unwrap_or_else(|| "auto64".to_owned());
    if !THINKING_MODES.contains(&thinking.as_str()) {
        return Err(BenchError::BadRequest(format!(
            "thinking must be one of: {}",
            THINKING_MODES.join(", ")
        )));
    }
    let agg_mode = match req
        .agg_mode
        .as_deref()
        .map(|s| s.trim().to_ascii_lowercase())
    {
        Some(m) if !m.is_empty() => {
            if !AGG_MODES.contains(&m.as_str()) {
                return Err(BenchError::BadRequest(format!(
                    "agg_mode must be one of: {}",
                    AGG_MODES.join(", ")
                )));
            }
            Some(m)
        }
        _ => None,
    };

    if let Some(n) = req.eval_runs
        && !(1..=1000).contains(&n)
    {
        return Err(BenchError::BadRequest(
            "eval_runs must be in 1..=1000".into(),
        ));
    }
    if let Some(n) = req.eval_concurrency
        && !(1..=256).contains(&n)
    {
        return Err(BenchError::BadRequest(
            "eval_concurrency must be in 1..=256".into(),
        ));
    }
    if let Some(n) = req.eval_max_tokens
        && n > 262_144
    {
        return Err(BenchError::BadRequest(
            "eval_max_tokens must be in 0..=262144".into(),
        ));
    }
    if let Some(n) = req.tool_eval_parallel
        && !(1..=64).contains(&n)
    {
        return Err(BenchError::BadRequest(
            "tool_eval_parallel must be in 1..=64".into(),
        ));
    }
    if let Some(n) = req.tool_eval_max_turns
        && !(1..=200).contains(&n)
    {
        return Err(BenchError::BadRequest(
            "tool_eval_max_turns must be in 1..=200".into(),
        ));
    }
    if let Some(n) = req.tool_eval_timeout
        && !(30..=3600).contains(&n)
    {
        return Err(BenchError::BadRequest(
            "tool_eval_timeout must be in 30..=3600".into(),
        ));
    }
    if let Some(t) = req.tool_eval_temperature
        && (!t.is_finite() || !(0.0..=2.0).contains(&t))
    {
        return Err(BenchError::BadRequest(
            "tool_eval_temperature must be in 0.0..=2.0".into(),
        ));
    }
    if let Some(n) = req.speed_bench_per_category
        && n > 1000
    {
        return Err(BenchError::BadRequest(
            "speed_bench_per_category must be in 0..=1000 (0 = full split)".into(),
        ));
    }
    let mut speed_bench_categories = Vec::new();
    if let Some(cats) = &req.speed_bench_categories {
        if cats.len() > 16 {
            return Err(BenchError::BadRequest(
                "speed_bench_categories may contain at most 16 items".into(),
            ));
        }
        for raw in cats {
            let norm = raw.trim().to_ascii_lowercase();
            if norm.is_empty()
                || norm.len() > 32
                || !norm
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'_')
            {
                return Err(BenchError::BadRequest(format!(
                    "invalid speed_bench_categories entry '{}'",
                    raw.trim()
                )));
            }
            if !speed_bench_categories.contains(&norm) {
                speed_bench_categories.push(norm);
            }
        }
    }
    const ALLOWED_ISLS: &[&str] = &["1k", "2k", "4k", "8k", "16k", "32k", "64k", "100k", "128k"];
    let mut speed_bench_isls = Vec::new();
    if let Some(isls) = &req.speed_bench_isls {
        for raw in isls {
            let norm = raw.trim().to_ascii_lowercase();
            if !ALLOWED_ISLS.contains(&norm.as_str()) {
                return Err(BenchError::BadRequest(format!(
                    "invalid speed_bench_isls entry '{}' (allowed: {})",
                    raw.trim(),
                    ALLOWED_ISLS.join(", ")
                )));
            }
            if !speed_bench_isls.contains(&norm) {
                speed_bench_isls.push(norm);
            }
        }
    }
    let mut speed_bench_entropies = Vec::new();
    if let Some(ents) = &req.speed_bench_entropies {
        for raw in ents {
            let norm = match raw.trim().to_ascii_lowercase().as_str() {
                "low" | "low_entropy" | "low-entropy" => "low_entropy",
                "mixed" => "mixed",
                "high" | "high_entropy" | "high-entropy" => "high_entropy",
                other => {
                    return Err(BenchError::BadRequest(format!(
                        "invalid speed_bench_entropies entry '{other}' (expected low_entropy, mixed, or high_entropy)"
                    )));
                }
            };
            if !speed_bench_entropies.iter().any(|e| e == norm) {
                speed_bench_entropies.push(norm.to_owned());
            }
        }
    }
    if let Some(n) = req.speed_bench_concurrency
        && !(1..=256).contains(&n)
    {
        return Err(BenchError::BadRequest(
            "speed_bench_concurrency must be in 1..=256".into(),
        ));
    }
    if let Some(n) = req.speed_bench_max_tokens
        && !(64..=32_768).contains(&n)
    {
        return Err(BenchError::BadRequest(
            "speed_bench_max_tokens must be in 64..=32768".into(),
        ));
    }

    Ok(ValidatedRequest {
        profile,
        suites,
        thinking,
        agg_mode,
        eval_options: BenchmarkEvalOptions {
            eval_runs: req.eval_runs,
            eval_concurrency: req.eval_concurrency,
            eval_max_tokens: req.eval_max_tokens,
            tool_eval_parallel: req.tool_eval_parallel,
            tool_eval_hardmode: req.tool_eval_hardmode,
            tool_eval_max_turns: req.tool_eval_max_turns,
            tool_eval_timeout: req.tool_eval_timeout,
            tool_eval_temperature: req.tool_eval_temperature,
            speed_bench_per_category: req.speed_bench_per_category,
            speed_bench_categories,
            speed_bench_isls,
            speed_bench_entropies,
            speed_bench_concurrency: req.speed_bench_concurrency,
            speed_bench_max_tokens: req.speed_bench_max_tokens,
            speed_bench_skip_gated: req.speed_bench_skip_gated,
        },
    })
}

/// Extract a typed, UI-ready summary from a raw `AstrolabeReport` JSON document (v0.1.0–v0.1.5+).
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

    // 1. Smoke suite
    if let Some(smoke) = report.get("smoke").filter(|v| v.is_object()) {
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
        out.headline.push(format!(
            "smoke: {} ({passed}/{total} checks)",
            if ok { "PASS" } else { "FAIL" }
        ));
        out.smoke = Some(ParsedSmoke { ok, passed, total });
    }

    // 2. Prefill suite
    if let Some(prefill) = report.get("prefill").filter(|v| v.is_object()) {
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
        out.headline.push(summary);
        out.prefill = Some(ParsedPrefill {
            points_ok,
            points_total,
            peak_prefill_tok_s,
            max_context_tokens,
            prefix_cache_speedup_x,
        });
    }

    // 3. Decode suite
    let sustained_mode = report
        .pointer("/provenance/config/agg_mode")
        .and_then(Value::as_str)
        .is_some_and(|m| m.eq_ignore_ascii_case("sustained"));
    if let Some(decode) = report.get("decode").filter(|v| v.is_object()) {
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
        let mtp_acceptance_rate = (mtp_n > 0).then(|| mtp_sum / mtp_n as f64);
        let tokens_per_verify_step = (tps_n > 0).then(|| tps_sum / tps_n as f64);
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
        out.headline.push(summary);
        out.decode = Some(ParsedDecode {
            cells_count,
            c1_tok_s,
            peak_agg_tok_s,
            peak_concurrency,
            peak_1s_tok_s,
            mtp_acceptance_rate,
            tokens_per_verify_step,
        });
    }

    // 4. Mixed suite
    if let Some(mixed) = report.get("mixed").filter(|v| v.is_object()) {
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
        out.headline.push(format!(
            "mixed (C{}): {}/{} ok · {:.1} tok/s · needles {}/{}",
            pm.concurrency,
            pm.requests_ok,
            pm.requests_ok + pm.requests_failed,
            pm.aggregate_tok_s,
            pm.needle_checks_passed,
            pm.needle_checks_total
        ));
        out.mixed = Some(pm);
    }

    // 5. Tetris one-shot coding suite
    if let Some(tetris) = report.get("tetris").filter(|v| v.is_object()) {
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
        out.headline.push(format!(
            "tetris: {}{} · {} tok · {checks}/4 features (html/canvas/audio/loop)",
            if pt.ok { "PASS" } else { "FAIL" },
            rate,
            pt.completion_tokens
        ));
        out.tetris = Some(pt);
    }

    // 6. Reasoning & consistency eval profiles (`hotel`, `estonia`, `estonia-long`, `lavd`, `needle-checksum`)
    if let Some(evals) = report.get("evals").and_then(Value::as_array) {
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
                correct_count: ev.get("correct_count").and_then(Value::as_u64).unwrap_or(0)
                    as usize,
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
            out.headline.push(format!(
                "{}: {}/{} ({:.1}%{ci}) · {:.1} tok/s",
                pe.profile_id,
                pe.correct_count,
                pe.completed_runs,
                pe.pass_rate_pct,
                pe.aggregate_tok_s
            ));
            out.evals.push(pe);
        }
    }

    // 7. External `tool-eval-bench` suite
    if let Some(te) = report.get("tool_eval").filter(|v| v.is_object()) {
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
                        pass_count: c.get("pass_count").and_then(Value::as_u64).unwrap_or(0)
                            as usize,
                        partial_count: c.get("partial_count").and_then(Value::as_u64).unwrap_or(0)
                            as usize,
                        fail_count: c.get("fail_count").and_then(Value::as_u64).unwrap_or(0)
                            as usize,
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
        out.headline.push(format!(
            "tool-eval: {score_part} · {}/{} pass ({} partial, {} fail)",
            pte.pass_count, pte.scenarios_total, pte.partial_count, pte.fail_count
        ));
        out.tool_eval = Some(pte);
    }

    // 8. NVIDIA SPEED-Bench (Qualitative and/or Throughput tracks, Astrolabe v0.1.6+)
    if let Some(sb) = report.get("speed_bench").filter(|v| v.is_object()) {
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
                        prompts_ok: c.get("prompts_ok").and_then(Value::as_u64).unwrap_or(0)
                            as usize,
                        prompts_failed: c.get("prompts_failed").and_then(Value::as_u64).unwrap_or(0)
                            as usize,
                        turns_completed: c
                            .get("turns_completed")
                            .and_then(Value::as_u64)
                            .unwrap_or(0) as usize,
                        concurrency: c.get("concurrency").and_then(Value::as_u64).unwrap_or(1)
                            as usize,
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
                        concurrency: c.get("concurrency").and_then(Value::as_u64).unwrap_or(1)
                            as usize,
                        prompts_total: c.get("prompts_total").and_then(Value::as_u64).unwrap_or(0)
                            as usize,
                        prompts_ok: c.get("prompts_ok").and_then(Value::as_u64).unwrap_or(0)
                            as usize,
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
            out.headline.push(line);
        }
        if !psb.throughput.is_empty() {
            let mut line = format!("speed-bench-throughput: {} cells", psb.throughput.len());
            if let Some(pk) = psb.peak_throughput_agg_tok_s {
                line.push_str(&format!(" · peak {pk:.1} tok/s"));
            }
            if let Some(bw) = psb.peak_effective_bw_gb_s {
                line.push_str(&format!(" · peak {bw:.0} GB/s eff BW"));
            }
            out.headline.push(line);
        }
        if psb.qualitative.is_empty() && psb.throughput.is_empty() {
            let status = if psb.ok { "PASS" } else { "FAIL" };
            out.headline.push(format!("speed-bench: {status}"));
        }
        out.speed_bench = Some(psb);
    }

    out
}

async fn audit_bench(app: &App, run: &BenchmarkRun, event: &str) {
    let line = json!({
        "at": now_millis(),
        "event": event,
        "benchmark": run.id,
        "group": run.group,
        "launch": run.launch,
        "profile": run.profile,
        "suites": run.suites,
        "key": run.requested_by,
        "state": run.state,
        "error": run.error,
    });
    app.record_audit("benchmarks", line).await;
}

async fn forward(app: Arc<App>, id: u64, stream: impl AsyncRead + Unpin) {
    let mut reader = BufReader::new(stream).lines();
    while let Ok(Some(line)) = reader.next_line().await {
        app.bench.log(id, line);
    }
}

pub async fn start(
    app: &Arc<App>,
    req: BenchmarkRequest,
    key: &str,
) -> Result<BenchmarkRun, BenchError> {
    let ValidatedRequest {
        profile,
        suites,
        thinking,
        agg_mode,
        eval_options,
    } = validate_request(&req)?;
    if app.control.running().is_some() {
        return Err(BenchError::Conflict(
            "a cluster operation is currently running; wait for it to finish".into(),
        ));
    }
    if version(&app.config.astrolabe.program).await.is_none() {
        return Err(BenchError::Unavailable(format!(
            "astrolabe executable `{}` is not installed or not runnable",
            app.config.astrolabe.program.display()
        )));
    }

    let serving = app.store.serving_launches();
    let (group, launch) = if let Some(wanted) = req
        .group
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        match serving.into_iter().find(|(name, _)| name == wanted) {
            Some(pair) => pair,
            None => {
                return Err(BenchError::Conflict(format!(
                    "group '{wanted}' is not currently serving"
                )));
            }
        }
    } else {
        match serving.len() {
            0 => {
                return Err(BenchError::Conflict(
                    "no model group is currently serving to benchmark".into(),
                ));
            }
            1 => serving.into_iter().next().unwrap(),
            _ => {
                let names: Vec<&str> = serving.iter().map(|(n, _)| n.as_str()).collect();
                return Err(BenchError::BadRequest(format!(
                    "multiple groups are serving ({}); specify {{\"group\": \"NAME\"}}",
                    names.join(", ")
                )));
            }
        }
    };

    // Resolve rank-zero URL from config override, live detail, `flare orbit ls --json`, or hint.
    let ls = app.ls().await.ok();
    let saved_entry = ls
        .as_ref()
        .and_then(|l| l.saved.iter().find(|s| s.name == group));
    let model = saved_entry.and_then(|s| s.model.clone());
    let live = app.store.live();
    let raw_url = app
        .config
        .flare_metrics_url
        .clone()
        .or_else(|| {
            live["groups"][&group]["detail"]["url"]
                .as_str()
                .map(str::to_owned)
        })
        .or_else(|| saved_entry.and_then(|s| s.url.clone()))
        .or_else(|| app.store.group_url_hint(&group));
    let Some(mut url) = raw_url else {
        return Err(BenchError::Conflict(format!(
            "cannot determine serving URL for group {group}"
        )));
    };
    // Map peer rank-0 hostnames via `orbit.toml` so `astrolabe` on the controller can reach them.
    if let Some((host, port)) = crate::prom::parse_http_url(&url)
        && host != "127.0.0.1"
        && host != "localhost"
    {
        let addrs = crate::ssh::load_orbit_addresses(app.config.orbit_config.as_deref());
        if let Some(ip) = addrs.get(&host) {
            url = format!("http://{ip}:{port}");
        }
    }

    let (run, cancel_rx) = {
        if app.control.running().is_some() {
            return Err(BenchError::Conflict(
                "a cluster operation is currently running; wait for it to finish".into(),
            ));
        }
        let mut state = app.bench.state.lock().unwrap_or_else(|e| e.into_inner());
        if state
            .current
            .as_ref()
            .is_some_and(|r| r.state == BenchmarkState::Running)
        {
            return Err(BenchError::Conflict(
                "a benchmark is already running".into(),
            ));
        }
        let lease = app
            .fleet_lease
            .try_acquire("benchmark", format!("astrolabe on {group}"))
            .map_err(|h| {
                BenchError::Conflict(format!("fleet is busy: {} ({})", h.owner, h.reason))
            })?;
        let id = app.bench.next.fetch_add(1, Ordering::Relaxed) + 1;
        let run = BenchmarkRun {
            id,
            state: BenchmarkState::Running,
            group,
            launch,
            model,
            url,
            profile,
            suites,
            thinking,
            agg_mode,
            eval_options,
            started_at: now_millis(),
            finished_at: None,
            requested_by: key.to_owned(),
            error: None,
            log: Vec::new(),
            report: None,
            parsed: None,
            discord_card: None,
        };
        let (tx, rx) = watch::channel(None);
        state.current = Some(run.clone());
        state.cancel = Some((id, tx));
        state.lease = Some(lease);
        (run, rx)
    };
    let _ = app
        .bench
        .events
        .send(BenchmarkEvent::State(Box::new(run.clone())));

    tokio::spawn(execute(app.clone(), run.clone(), cancel_rx));
    Ok(run)
}

async fn execute(app: Arc<App>, run: BenchmarkRun, mut cancel: watch::Receiver<Option<String>>) {
    let id = run.id;
    audit_bench(&app, &run, "benchmark_requested").await;

    let report_dir = app.state_directory.join("benchmarks");
    let _ = tokio::fs::create_dir_all(&report_dir).await;
    let report_path: PathBuf = report_dir.join(format!("bench-{}-{id}.json", run.started_at));
    let prune_dir = report_dir.clone();
    let keep_files = app.config.retention.benchmark_keep_files;
    let retention_days = app.config.retention.benchmark_retention_days;
    let _ = tokio::task::spawn_blocking(move || {
        prune_benchmark_reports(&prune_dir, keep_files, retention_days);
    })
    .await;

    let mut args = vec![
        "run".to_owned(),
        "--url".to_owned(),
        run.url.clone(),
        "--profile".to_owned(),
        run.profile.clone(),
        "--suites".to_owned(),
        run.suites.join(","),
        "--json".to_owned(),
        report_path.display().to_string(),
    ];
    match run.thinking.as_str() {
        "uncap" => {
            args.push("--thinking-budget".to_owned());
            args.push("0".to_owned());
        }
        "no-think" => {
            args.push("--no-thinking".to_owned());
        }
        _ => {}
    }
    if let Some(mode) = &run.agg_mode {
        args.push("--agg-mode".to_owned());
        args.push(mode.clone());
    }
    if let Some(n) = run.eval_options.eval_runs {
        args.push("--eval-runs".to_owned());
        args.push(n.to_string());
    }
    if let Some(n) = run.eval_options.eval_concurrency {
        args.push("--eval-concurrency".to_owned());
        args.push(n.to_string());
    }
    if let Some(n) = run.eval_options.eval_max_tokens {
        args.push("--eval-max-tokens".to_owned());
        args.push(n.to_string());
    }
    if let Some(n) = run.eval_options.tool_eval_parallel {
        args.push("--tool-eval-parallel".to_owned());
        args.push(n.to_string());
    }
    if let Some(hard) = run.eval_options.tool_eval_hardmode {
        args.push("--tool-eval-hardmode".to_owned());
        args.push(if hard { "true".into() } else { "false".into() });
    }
    if let Some(n) = run.eval_options.tool_eval_max_turns {
        args.push("--tool-eval-max-turns".to_owned());
        args.push(n.to_string());
    }
    if let Some(n) = run.eval_options.tool_eval_timeout {
        args.push("--tool-eval-timeout".to_owned());
        args.push(n.to_string());
    }
    if let Some(temp) = run.eval_options.tool_eval_temperature {
        args.push("--tool-eval-temperature".to_owned());
        args.push(format!("{temp}"));
    }
    if let Some(n) = run.eval_options.speed_bench_per_category {
        args.push("--speed-bench-per-category".to_owned());
        args.push(n.to_string());
    }
    if !run.eval_options.speed_bench_categories.is_empty() {
        args.push("--speed-bench-categories".to_owned());
        args.push(run.eval_options.speed_bench_categories.join(","));
    }
    if !run.eval_options.speed_bench_isls.is_empty() {
        args.push("--speed-bench-isls".to_owned());
        args.push(run.eval_options.speed_bench_isls.join(","));
    }
    if !run.eval_options.speed_bench_entropies.is_empty() {
        args.push("--speed-bench-entropies".to_owned());
        args.push(run.eval_options.speed_bench_entropies.join(","));
    }
    if let Some(n) = run.eval_options.speed_bench_concurrency {
        args.push("--speed-bench-concurrency".to_owned());
        args.push(n.to_string());
    }
    if let Some(n) = run.eval_options.speed_bench_max_tokens {
        args.push("--speed-bench-max-tokens".to_owned());
        args.push(n.to_string());
    }
    if run.eval_options.speed_bench_skip_gated == Some(true) {
        args.push("--speed-bench-skip-gated".to_owned());
    }

    app.bench.log(
        id,
        format!(
            "$ {} {}",
            app.config.astrolabe.program.display(),
            args.join(" ")
        ),
    );

    let mut cmd = Command::new(&app.config.astrolabe.program);
    cmd.args(&args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    // Isolate Astrolabe in its own process group so timeout/cancel can SIGKILL descendants
    // without leaving runaway workers or wedging the FleetLease (H-1 / L-3).
    #[cfg(unix)]
    #[allow(unsafe_code)]
    unsafe {
        cmd.pre_exec(|| {
            libc::setpgid(0, 0);
            Ok(())
        });
    }
    let mut child = match cmd.spawn() {
        Ok(c) => c,
        Err(err) => {
            if let Some(done) = app.bench.finish(
                id,
                BenchmarkState::Failed,
                Some(format!("cannot run astrolabe: {err}")),
                None,
                None,
                None,
            ) {
                audit_bench(&app, &done, "benchmark_finished").await;
            }
            return;
        }
    };
    #[cfg(unix)]
    let child_pgid = child.id().and_then(|p| i32::try_from(p).ok());

    let readers = [
        tokio::spawn(forward(
            app.clone(),
            id,
            child.stdout.take().expect("piped"),
        )),
        tokio::spawn(forward(
            app.clone(),
            id,
            child.stderr.take().expect("piped"),
        )),
    ];

    let timeout = Duration::from_secs(app.config.astrolabe.timeout_seconds.max(10));
    enum Outcome {
        Exited(std::io::Result<std::process::ExitStatus>),
        TimedOut,
        Cancelled(String),
    }
    let outcome = tokio::select! {
        res = tokio::time::timeout(timeout, child.wait()) => match res {
            Ok(st) => Outcome::Exited(st),
            Err(_) => Outcome::TimedOut,
        },
        val = cancel.wait_for(Option::is_some) => {
            let by = val
                .ok()
                .and_then(|v| v.clone())
                .unwrap_or_else(|| "operator".to_owned());
            Outcome::Cancelled(by)
        }
    };

    const READER_DRAIN_GRACE: Duration = Duration::from_secs(2);
    match outcome {
        Outcome::Cancelled(by) => {
            #[cfg(unix)]
            if let Some(pgid) = child_pgid {
                #[allow(unsafe_code)]
                unsafe {
                    libc::kill(-pgid, libc::SIGKILL);
                }
            }
            let _ = child.start_kill();
            let _ = tokio::time::timeout(Duration::from_secs(2), child.wait()).await;
            for r in &readers {
                r.abort();
            }
            if let Some(done) = app.bench.finish(
                id,
                BenchmarkState::Cancelled,
                Some(format!("cancelled by {by}")),
                None,
                None,
                None,
            ) {
                audit_bench(&app, &done, "benchmark_cancelled").await;
            }
        }
        Outcome::TimedOut => {
            #[cfg(unix)]
            if let Some(pgid) = child_pgid {
                #[allow(unsafe_code)]
                unsafe {
                    libc::kill(-pgid, libc::SIGKILL);
                }
            }
            let _ = child.start_kill();
            let _ = tokio::time::timeout(Duration::from_secs(2), child.wait()).await;
            for r in &readers {
                r.abort();
            }
            if let Some(done) = app.bench.finish(
                id,
                BenchmarkState::Failed,
                Some(format!(
                    "astrolabe did not finish within {} s",
                    timeout.as_secs()
                )),
                None,
                None,
                None,
            ) {
                audit_bench(&app, &done, "benchmark_finished").await;
            }
        }
        Outcome::Exited(res) => {
            // Bound post-exit pipe drain so a detached descendant inheriting stdout/stderr
            // cannot wedge bench::finish or hold FleetLease indefinitely (H-1 / L-3).
            let deadline = tokio::time::Instant::now() + READER_DRAIN_GRACE;
            for mut r in readers {
                if tokio::time::timeout_at(deadline, &mut r).await.is_err() {
                    r.abort();
                }
            }
            match res {
                Ok(status) if status.success() => {
                    let report = tokio::fs::read_to_string(&report_path)
                        .await
                        .ok()
                        .and_then(|s| serde_json::from_str::<Value>(&s).ok());
                    let parsed = report.as_ref().map(parse_astrolabe_report);
                    let discord_card =
                        render_discord_card(&app.config.astrolabe.program, &report_path).await;
                    if let Some(done) = app.bench.finish(
                        id,
                        BenchmarkState::Succeeded,
                        None,
                        report,
                        parsed,
                        discord_card,
                    ) {
                        audit_bench(&app, &done, "benchmark_finished").await;
                    }
                }
                Ok(status) => {
                    // Even on non-zero exit (e.g. a failing eval or smoke check), capture any JSON
                    // report Astrolabe wrote so the operator can inspect failure details.
                    let report = tokio::fs::read_to_string(&report_path)
                        .await
                        .ok()
                        .and_then(|s| serde_json::from_str::<Value>(&s).ok());
                    let parsed = report.as_ref().map(parse_astrolabe_report);
                    if let Some(done) = app.bench.finish(
                        id,
                        BenchmarkState::Failed,
                        Some(format!("astrolabe failed ({status})")),
                        report,
                        parsed,
                        None,
                    ) {
                        audit_bench(&app, &done, "benchmark_finished").await;
                    }
                }
                Err(err) => {
                    if let Some(done) = app.bench.finish(
                        id,
                        BenchmarkState::Failed,
                        Some(format!("astrolabe error: {err}")),
                        None,
                        None,
                        None,
                    ) {
                        audit_bench(&app, &done, "benchmark_finished").await;
                    }
                }
            }
        }
    }
}

async fn render_discord_card(program: &Path, report_path: &Path) -> Option<String> {
    if !report_path.is_file() {
        return None;
    }
    let mut cmd = Command::new(program);
    cmd.args(["discord", &report_path.display().to_string()])
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true);
    let out = tokio::time::timeout(Duration::from_secs(10), cmd.output())
        .await
        .ok()?
        .ok()?;
    out.status
        .success()
        .then(|| String::from_utf8_lossy(&out.stdout).trim().to_owned())
        .filter(|s| !s.is_empty())
}

/// Remove `bench-*.json` reports older than `retention_days` (when > 0) and keep at most
/// `keep_files` newest files in `report_dir`.
pub fn prune_benchmark_reports(report_dir: &Path, keep_files: usize, retention_days: u64) {
    let Ok(entries) = std::fs::read_dir(report_dir) else {
        return;
    };
    let cutoff = (retention_days > 0)
        .then(|| {
            std::time::SystemTime::now()
                .checked_sub(Duration::from_secs(retention_days.saturating_mul(86_400)))
        })
        .flatten();

    let mut files: Vec<(std::time::SystemTime, PathBuf)> = Vec::new();
    for entry in entries.flatten() {
        let path = entry.path();
        let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        if !name.starts_with("bench-") || !name.ends_with(".json") {
            continue;
        }
        let Ok(meta) = entry.metadata() else {
            continue;
        };
        if !meta.is_file() {
            continue;
        }
        let modified = meta.modified().unwrap_or(std::time::UNIX_EPOCH);
        if let Some(c) = cutoff
            && modified < c
        {
            let _ = std::fs::remove_file(&path);
            continue;
        }
        files.push((modified, path));
    }

    if files.len() > keep_files {
        files.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
        let drop_count = files.len() - keep_files;
        for (_, path) in files.into_iter().take(drop_count) {
            let _ = std::fs::remove_file(&path);
        }
    }
}

#[cfg(test)]
mod tests {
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
            joined.contains(
                "speed-bench-throughput: 1 cells · peak 412.5 tok/s · peak 890 GB/s eff BW"
            )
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
}
