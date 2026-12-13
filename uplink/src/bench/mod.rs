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
use tokio::process::Command;
use tokio::sync::{broadcast, watch};

use crate::api::App;
use crate::proc_runner::{RunOutcome, run_streaming};
use crate::util::now_millis;

mod report;
mod runner;
#[cfg(test)]
mod tests;
mod types;

pub use self::report::parse_astrolabe_report;
pub use self::runner::{Bench, start, version};
pub use self::types::{BenchError, BenchmarkRequest, BenchmarkState, benchmark_event_to_json};

#[cfg(test)]
use self::runner::prune_benchmark_reports;
use self::types::{
    BenchmarkEvent, BenchmarkRun, BenchmarkSummary, ParsedBenchmarkResults, ParsedDecode,
    ParsedEvalProfile, ParsedMixed, ParsedPrefill, ParsedSmoke, ParsedSpeedBench,
    ParsedSpeedBenchCategory, ParsedSpeedBenchThroughputCell, ParsedTetris, ParsedToolEval,
    ParsedToolEvalCapability, ParsedToolEvalCategory, ParsedToolEvalNotPassed, ValidatedRequest,
    validate_request,
};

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
