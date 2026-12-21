use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use super::{AGG_MODES, PROFILES, SUITE_CATALOG, THINKING_MODES, canonicalize_suite};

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

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct BenchmarkArtifact {
    pub name: String,
    pub kind: String,
    pub bytes: u64,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq)]
pub struct ParsedTimings {
    pub samples: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub prompt_ms_mean: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub prompt_ms_p50: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub prompt_ms_p95: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub predicted_ms_mean: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub predicted_ms_p50: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub predicted_ms_p95: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub prompt_per_second_mean: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub predicted_per_second_mean: Option<f64>,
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
    #[serde(skip_serializing_if = "Option::is_none")]
    pub timings: Option<ParsedTimings>,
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
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub artifacts: Vec<BenchmarkArtifact>,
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
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub artifacts: Vec<BenchmarkArtifact>,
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
            artifacts: run.artifacts.clone(),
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

#[derive(Debug)]
pub enum BenchError {
    BadRequest(String),
    Conflict(String),
    Unavailable(String),
}

pub(super) struct ValidatedRequest {
    pub(super) profile: String,
    pub(super) suites: Vec<String>,
    pub(super) thinking: String,
    pub(super) agg_mode: Option<String>,
    pub(super) eval_options: BenchmarkEvalOptions,
}

pub(super) fn validate_request(req: &BenchmarkRequest) -> Result<ValidatedRequest, BenchError> {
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
