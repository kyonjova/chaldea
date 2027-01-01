//! Live metrics: one `flare orbit metrics --watch` child, an hour of history, and the rates
//! derived from successive samples.
//!
//! The rates follow the Flare terminal dashboard (`flare_helios::server::view::History`):
//! each is the change of a counter over the most recent window of up to two seconds, divided by
//! the elapsed time. Acceptance is accepted drafts per draft-offering request round and depth
//! is draft positions per progressing request round, both over the same window.

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::sync::broadcast;

use crate::comfy::ComfyState;
use crate::config::OrbitBackend;
use crate::flare::{Counters, Flare, NodeAgentInfo, Sample, SampleGroup, Saved};
use crate::nvml::{GpuProcess, NvmlGpuExtra, NvmlReader};
use crate::prom::FlareDetail;
use crate::services::ServiceStatus;
use crate::sys::{HostReader, HostSample, hostname_short};
use crate::util::now_millis;

/// Points kept per group and per node: one hour at one sample per second.
pub const HISTORY_POINTS: usize = 3600;
/// The span a rate is measured over.
const RATE_WINDOW_MS: u64 = 2000;
/// A sample older than this means the watch child has stalled.
const STALE: Duration = Duration::from_secs(10);
/// Maximum age for `Store::last_crash` before it automatically expires (24 hours).
pub const LAST_CRASH_TTL_MS: u64 = 24 * 60 * 60 * 1000;

/// What one group was doing at one sample of rank zero's serving metrics.
#[derive(Clone, Debug, Serialize, PartialEq)]
pub struct GroupPoint {
    /// When the agent read the metrics, Unix milliseconds.
    pub at: u64,
    /// Prompt tokens prefilled per second.
    pub prefill_tps: f64,
    /// Generated tokens per second.
    pub generation_tps: f64,
    /// Speculative or verification graphs completed per second.
    pub verify_per_second: f64,
    /// Tokens served from the GPU prefix cache per second.
    pub reused_tps: f64,
    /// Accepted draft tokens per draft-offering request round (`τ - 1`); null without such rounds.
    pub acceptance: Option<f64>,
    /// Mean accepted tokens per draft-offering step (`τ = 1 + accepted_drafts / draft_rounds`);
    /// null without draft-offering rounds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mean_toks_per_step: Option<f64>,
    /// Fraction of offered draft tokens accepted (`accepted_drafts / verification_drafts`, clamped
    /// to `0.0..=1.0`); null without offered draft tokens.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub accept_rate: Option<f64>,
    /// Planned draft positions per progressing verification round; null without such rounds.
    pub depth: Option<f64>,
    pub active: u64,
    pub pending: u64,
    pub completed: u64,
    pub failed: u64,
    pub kv_total_tokens: u64,
    pub kv_free_tokens: u64,
    pub kv_cached_tokens: u64,
    pub first_response_median_seconds: Option<f64>,
}

#[derive(Clone, Copy, Debug, Serialize, PartialEq)]
pub struct Peak {
    pub value: f64,
    /// Unix milliseconds.
    pub at: u64,
}

/// The highest rates seen for one launch while Uplink has been watching it.
#[derive(Clone, Copy, Debug, Default, Serialize, PartialEq)]
pub struct Peaks {
    pub prefill_tps: Option<Peak>,
    /// Peak aggregate decode throughput (`generated_tokens / s`) across any concurrency.
    pub generation_tps: Option<Peak>,
    /// Peak single-stream (`c=1`) decode throughput (`generated_tokens / s`) across rate
    /// windows where at most one request ran and zero requests queued.
    pub c1_generation_tps: Option<Peak>,
}

#[derive(Clone, Debug, Serialize, PartialEq)]
pub struct RankState {
    pub node: String,
    pub rank: u32,
}

struct GroupHistory {
    launch: String,
    model: Option<String>,
    running: bool,
    /// Rank zero's server answers its metrics endpoint.
    serving: bool,
    /// Rank zero's Helios server is in GPU sleep.
    sleeping: bool,
    sleep_level: Option<u8>,
    uptime_seconds: u64,
    ranks: Vec<RankState>,
    /// Recent counters with their read times, for the rate window.
    window: VecDeque<(u64, Counters)>,
    points: VecDeque<GroupPoint>,
    peaks: Peaks,
    /// Enriched telemetry scraped directly from rank zero's `/v1/models` and `/metrics`.
    detail: Option<FlareDetail>,
    /// Last observed `ModelMetadata` for this group, retained after the group stops so dormant
    /// hotswap discovery can continue advertising accurate modality/context metadata.
    last_model_meta: Option<crate::prom::ModelMetadata>,
    /// Monotonic timestamp when this launch was first observed running.
    started_at: Instant,
    /// Monotonic timestamp when this group last served router or Flare traffic.
    last_activity: Instant,
    /// Monotonic timestamp of the last explicit `clear_group_sleeping` call, used to suppress
    /// stale pre-wake `FlareDetail { sleeping: true }` scrapes arriving shortly after wake.
    woken_at: Option<Instant>,
}

/// Persisted `group -> (model_id, ModelMetadata)` entry written to `state/group-models.json`
/// so dormant saved groups retain accurate model IDs and capabilities across Uplink restarts.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct PersistedGroupModel {
    pub model_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub core: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metadata: Option<crate::prom::ModelMetadata>,
    #[serde(default)]
    pub updated_at: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct PersistedGroupModelsFile {
    #[serde(default = "default_group_models_schema")]
    schema_version: u32,
    #[serde(default)]
    groups: BTreeMap<String, PersistedGroupModel>,
}

fn default_group_models_schema() -> u32 {
    1
}

/// Per-group runtime activity snapshot for a currently running group (used by idle auto-unload
/// and LRU eviction).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RunningGroupActivity {
    pub group: String,
    pub serving: bool,
    pub sleeping: bool,
    pub active_requests: u64,
    pub pending_requests: u64,
    pub started_elapsed: Duration,
    pub idle_elapsed: Duration,
}

#[derive(Clone, Debug, Serialize, PartialEq)]
pub struct GpuReading {
    pub index: u32,
    pub name: String,
    pub revision: String,
    pub memory_total: u64,
    pub memory_free: u64,
    pub utilization: Option<u32>,
    pub memory_utilization: Option<u32>,
    pub temperature: Option<u32>,
    pub clock_mhz: Option<u32>,
    /// Launch identifier of the running group holding the GPU.
    pub launch: Option<String>,
    /// That group's name.
    pub group: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub power_w: Option<f32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub power_limit_w: Option<f32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sm_max_mhz: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mem_clk_mhz: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mem_max_mhz: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pstate: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fan_pct: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pcie_tx_kbs: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pcie_rx_kbs: Option<u32>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub throttle: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub procs: Vec<GpuProcess>,
}

/// A node at one sample.
#[derive(Clone, Debug, Serialize, PartialEq)]
pub struct NodePoint {
    /// The controller's clock when it printed the sample, Unix milliseconds.
    pub at: u64,
    pub memory_total: u64,
    pub memory_free: u64,
    /// Mean utilization of the node's GPUs, percent.
    pub utilization: Option<f64>,
    /// Hottest GPU, degrees Celsius.
    pub temperature: Option<u32>,
}

/// Memory model reported for a node. `Unknown` is used until a GPU sample is observed
/// (including reachable nodes with `gpus: []`); sleep guards must treat it conservatively.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum MemoryKind {
    #[default]
    Unknown,
    Unified,
    Device,
}

/// Detected live cluster GPU hardware summary (platform revision, total reachable GPUs,
/// count of reachable GPU-bearing nodes, and maximum GPUs on any single reachable node).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ClusterHardware {
    pub platform: Option<String>,
    pub gpus: usize,
    pub reachable_gpu_nodes: usize,
    pub max_node_gpus: u32,
}

struct NodeHistory {
    reachable: bool,
    error: Option<String>,
    /// `unified` when the node's GPUs share host memory (GB10): `memory_total` and
    /// `memory_free` are then the host's RAM. Otherwise `device`: the GPUs' own memory, summed.
    /// `unknown` until a GPU sample establishes the memory model.
    memory_kind: MemoryKind,
    gpus: Vec<GpuReading>,
    points: VecDeque<NodePoint>,
}

/// Classify a process exit code into `(likely_oom, human_reason)`.
pub fn classify_exit(code: Option<i32>) -> (bool, Option<String>) {
    match code {
        Some(137) | Some(-9) => (
            true,
            Some("SIGKILL (exit 137) — likely unified-memory OOM killer".to_owned()),
        ),
        Some(139) | Some(-11) => (
            false,
            Some("SIGSEGV (exit 139) — segmentation fault".to_owned()),
        ),
        Some(134) | Some(-6) => (
            false,
            Some("SIGABRT (exit 134) — process aborted".to_owned()),
        ),
        Some(143) | Some(-15) => (
            false,
            Some("SIGTERM (exit 143) — terminated externally".to_owned()),
        ),
        Some(c) if c != 0 => (false, Some(format!("exited with status {c}"))),
        _ => (false, None),
    }
}

/// One actively serving model endpoint observed in the live metrics store.
#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
pub struct ActiveModelEndpoint {
    pub group: String,
    pub launch: String,
    pub model: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rank0_node: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_model_len: Option<u64>,
    #[serde(skip_serializing)]
    pub model_meta: Option<crate::prom::ModelMetadata>,
    pub active_requests: u64,
    pub pending_requests: u64,
    #[serde(skip_serializing)]
    pub sleeping: bool,
}

/// A serving group that stopped running (used to detect unexpected exits / OOM kills).
#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
pub struct GroupExit {
    pub group: String,
    pub launch: String,
    pub model: Option<String>,
    pub exit: Option<i32>,
    /// True when the exit status matches SIGKILL (137 / -9), strongly indicating unified-RAM OOM.
    pub likely_oom: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    /// Last known free memory (bytes) on each rank node at the moment the exit was observed.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub node_memory_free: BTreeMap<String, u64>,
    /// Controller clock when the exit was observed, Unix milliseconds.
    pub at: u64,
}

/// One UPS wall-power & battery sample recorded by the NUT supervisor.
#[derive(Clone, Debug, Serialize, PartialEq)]
pub struct UpsPoint {
    /// Controller clock when the NUT poll completed, Unix milliseconds.
    pub at: u64,
    /// Estimated AC wall load in watts (`ups.load % * ups.realpower.nominal`), if available.
    pub load_w: Option<f64>,
    /// UPS load percentage (`0..=100`), if reported.
    pub load_pct: Option<u8>,
    /// Battery charge percentage (`0..=100`), if reported.
    pub battery_charge: Option<u8>,
    /// True while UPS is discharging on battery (`OB`).
    pub on_battery: bool,
}

/// Compact live UPS summary mirrored into `/api/metrics/stream` SSE ticks (`ups.live`) and
/// `/api/metrics` (`ups.live` + `ups.series`) so Aurora Overview and `chaldea top` display real
/// fleet wall draw without extra polling. Present only when `[ups]` is enabled.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct UpsLiveSummary {
    pub connection_state: String,
    pub status_label: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    pub on_battery: Option<bool>,
    pub low_battery: Option<bool>,
    pub load_pct: Option<u8>,
    pub realpower_nominal_w: Option<u32>,
    pub estimated_load_w: Option<f64>,
    pub battery_charge: Option<u8>,
    pub last_poll_at: Option<u64>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum NodeAgentSource {
    /// Direct Orbit wire `HELLO` probe or 1 Hz metrics stream.
    WireOrStream,
    /// `flare orbit ls` listing (may omit `agent` when running an older CLI binary).
    Ls,
}

#[derive(Default)]
struct Inner {
    cluster: String,
    /// The controller clock of the latest sample.
    at: u64,
    received: Option<Instant>,
    samples: u64,
    restarts: u64,
    last_error: Option<String>,
    groups: BTreeMap<String, GroupHistory>,
    nodes: BTreeMap<String, NodeHistory>,
    /// Every launch the latest sample lists, running or retained after its exit.
    launches: BTreeMap<String, Launch>,
    /// Per-node extra telemetry (local host/NVML on controller, optional SSH on peer nodes).
    node_extras: BTreeMap<String, (HostSample, Vec<NvmlGpuExtra>)>,
    /// Per-node Orbit `HELLO` agent telemetry with monotonic observation timestamp and source
    /// precedence (kept separate from `nodes` so agent-only probes never fabricate placeholder
    /// `reachable: true` empty-GPU `NodeHistory` entries).
    node_agents: BTreeMap<String, (Option<NodeAgentInfo>, Instant, NodeAgentSource)>,
    /// Most recent unexpected exit of a serving group.
    last_crash: Option<GroupExit>,
    /// Latest ComfyUI state when `[comfy]` is configured.
    comfy: Option<ComfyState>,
    /// Latest live statuses of all registered auxiliary services (`[[service]]` + `services.json`).
    services: Vec<ServiceStatus>,
    /// Rank-zero HTTP URL hints (`group -> (Option<launch_id>, url)`) recorded for ephemeral
    /// `launch_custom` groups (`None`) or parsed from `flare orbit run` output (`Some(launch)`).
    /// Launch-scoped hints are ignored by any subsequent launch of the same group name.
    url_hints: BTreeMap<String, (Option<String>, String)>,
    /// Compact live UPS status mirrored from `UpsManager` when `[ups]` is enabled.
    ups_live: Option<UpsLiveSummary>,
    /// Bounded 1-hour ring buffer of UPS wall-power & battery samples (`HISTORY_POINTS = 3600`).
    ups_points: VecDeque<UpsPoint>,
    /// Last-seen saved Orbit group names from `flare orbit ls` (`None` until first listing).
    saved_groups: Option<BTreeSet<String>>,
    /// Monotonic timestamp of the latest `saved_groups` refresh (`None` when invalidated or cold).
    saved_groups_at: Option<Instant>,
    /// Persisted `group -> model_id + metadata` registry backed by `state/group-models.json`.
    persisted_models: BTreeMap<String, PersistedGroupModel>,
}

/// One launch as the latest sample shows it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Launch {
    /// At least one of its ranks runs.
    pub running: bool,
    /// Rank zero's server answers its metrics endpoint.
    pub serving: bool,
    /// The exit status once no rank runs: the first that is not zero, else zero.
    pub exit: Option<i32>,
}

/// Everything Uplink remembers from the metrics stream.
pub struct Store {
    inner: Arc<Mutex<Inner>>,
    ticks: broadcast::Sender<Arc<String>>,
    exits: broadcast::Sender<GroupExit>,
    model_registry_path: Mutex<Option<PathBuf>>,
    model_registry_persist_lock: Arc<Mutex<()>>,
}

fn push<T>(points: &mut VecDeque<T>, point: T) {
    if points.len() == HISTORY_POINTS {
        points.pop_front();
    }
    points.push_back(point);
}

impl GroupHistory {
    fn new(launch: &str, now_inst: Instant) -> Self {
        Self {
            launch: launch.to_owned(),
            model: None,
            running: true,
            serving: false,
            sleeping: false,
            sleep_level: None,
            uptime_seconds: 0,
            ranks: Vec::new(),
            window: VecDeque::new(),
            points: VecDeque::new(),
            peaks: Peaks::default(),
            detail: None,
            last_model_meta: None,
            started_at: now_inst,
            last_activity: now_inst,
            woken_at: None,
        }
    }

    fn note_activity(&mut self, now_inst: Instant) {
        if now_inst > self.last_activity {
            self.last_activity = now_inst;
        }
    }

    fn is_sleeping(&self) -> bool {
        self.sleeping || self.detail.as_ref().is_some_and(|detail| detail.sleeping)
    }

    fn clear_stale_meta_if_model_changed(&mut self) {
        if let (Some(cur_model), Some(prev_meta)) = (
            self.model
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty()),
            self.last_model_meta.as_ref(),
        ) && !prev_meta.id.trim().is_empty()
            && prev_meta.id.trim() != cur_model
        {
            self.last_model_meta = None;
        }
    }

    /// Record rank zero's counters read at `at` and append the point they give.
    fn sample(&mut self, at: u64, counters: Counters) {
        if self.window.back().is_some_and(|(last, _)| at <= *last) {
            // The agent has not read the endpoint again since the previous sample.
            return;
        }
        while self.window.len() > 1 && at - self.window[1].0 >= RATE_WINDOW_MS {
            self.window.pop_front();
        }
        let (then, before) = self.window.front().copied().unwrap_or((at, counters));
        let elapsed = (at - then) as f64 / 1000.0;
        let per_second = |after: u64, before: u64| {
            if elapsed > 0.0 {
                after.saturating_sub(before) as f64 / elapsed
            } else {
                0.0
            }
        };
        let draft_rounds = counters.draft_rounds.saturating_sub(before.draft_rounds);
        let accepted_drafts = counters
            .accepted_drafts
            .saturating_sub(before.accepted_drafts);
        let verification_drafts = counters
            .verification_drafts
            .saturating_sub(before.verification_drafts);
        let rounds = counters
            .verification_rounds
            .saturating_sub(before.verification_rounds);
        let acceptance = (draft_rounds > 0).then_some(accepted_drafts as f64 / draft_rounds as f64);
        let point = GroupPoint {
            at,
            prefill_tps: per_second(counters.prefill_tokens, before.prefill_tokens),
            generation_tps: per_second(counters.generated_tokens, before.generated_tokens),
            verify_per_second: per_second(counters.verify_steps, before.verify_steps),
            reused_tps: per_second(counters.reused_tokens, before.reused_tokens),
            acceptance,
            mean_toks_per_step: acceptance.map(|acc| 1.0 + acc),
            accept_rate: (verification_drafts > 0)
                .then_some((accepted_drafts as f64 / verification_drafts as f64).clamp(0.0, 1.0)),
            depth: (rounds > 0).then_some(verification_drafts as f64 / rounds as f64),
            active: counters.active,
            pending: counters.pending,
            completed: counters.completed,
            failed: counters.failed,
            kv_total_tokens: counters.total_pages.saturating_mul(counters.page_tokens),
            kv_free_tokens: counters.free_pages.saturating_mul(counters.page_tokens),
            kv_cached_tokens: counters.cached_pages.saturating_mul(counters.page_tokens),
            first_response_median_seconds: counters.first_response.median_seconds,
        };
        let finished_delta = counters
            .completed
            .saturating_sub(before.completed)
            .saturating_add(counters.failed.saturating_sub(before.failed));
        let requests_touched = counters.active.saturating_add(finished_delta);
        let is_c1_window = elapsed > 0.0
            && counters.active <= 1
            && counters.pending == 0
            && requests_touched == 1
            && self
                .window
                .iter()
                .all(|(_, c)| c.active <= 1 && c.pending == 0)
            && !(before.active == 1
                && counters.active == 1
                && self.window.iter().any(|(_, c)| c.active != 1));
        for (peak, value) in [
            (&mut self.peaks.prefill_tps, point.prefill_tps),
            (&mut self.peaks.generation_tps, point.generation_tps),
            (
                &mut self.peaks.c1_generation_tps,
                if is_c1_window {
                    point.generation_tps
                } else {
                    0.0
                },
            ),
        ] {
            if value > 0.0 && peak.is_none_or(|peak| value > peak.value) {
                *peak = Some(Peak { value, at });
            }
        }
        self.window.push_back((at, counters));
        push(&mut self.points, point);
    }

    fn live(&self) -> Value {
        json!({
            "launch": self.launch,
            "model": self.model,
            "running": self.running,
            "serving": self.serving,
            "sleeping": self.is_sleeping(),
            "sleep_level": self.sleep_level,
            "uptime_seconds": self.uptime_seconds,
            "ranks": self.ranks,
            "latest": self.points.back(),
            "peaks": self.peaks,
            "detail": self.detail,
        })
    }
}

fn matches_local_host(node_name: &str, local_name: &str) -> bool {
    let left = node_name.split('.').next().unwrap_or(node_name);
    let right = local_name.split('.').next().unwrap_or(local_name);
    !left.is_empty() && left.eq_ignore_ascii_case(right)
}

impl NodeHistory {
    fn live(
        &self,
        host: Option<&HostSample>,
        nvml: &[NvmlGpuExtra],
        agent: Option<&NodeAgentInfo>,
    ) -> Value {
        let latest = self.points.back();
        let gpus: Vec<GpuReading> = self
            .gpus
            .iter()
            .map(|gpu| {
                let mut enriched = gpu.clone();
                if let Some(extra) = nvml.iter().find(|e| e.index == gpu.index) {
                    enriched.power_w = extra.power_w;
                    enriched.power_limit_w = extra.power_limit_w;
                    enriched.sm_max_mhz = extra.sm_max_mhz;
                    enriched.mem_clk_mhz = extra.mem_clk_mhz;
                    enriched.mem_max_mhz = extra.mem_max_mhz;
                    enriched.pstate = extra.pstate.clone();
                    enriched.fan_pct = extra.fan_pct;
                    enriched.pcie_tx_kbs = extra.pcie_tx_kbs;
                    enriched.pcie_rx_kbs = extra.pcie_rx_kbs;
                    enriched.throttle = extra.throttle.clone();
                    enriched.procs = extra.procs.clone();
                }
                enriched
            })
            .collect();
        let mut obj = json!({
            "reachable": self.reachable,
            "error": self.error,
            "memory_kind": self.memory_kind,
            "memory_total": latest.map(|point| point.memory_total),
            "memory_free": latest.map(|point| point.memory_free),
            "utilization": latest.and_then(|point| point.utilization),
            "temperature": latest.and_then(|point| point.temperature),
            "host": host,
            "gpus": gpus,
        });
        if self.reachable
            && let Some(agent) = agent
        {
            obj["agent"] = json!(agent);
        }
        obj
    }
}

/// Columns of the pre-filtered points, oldest first.
fn group_series(points: &[GroupPoint]) -> Value {
    macro_rules! column {
        ($field:ident) => {
            points
                .iter()
                .map(|point| json!(point.$field))
                .collect::<Vec<Value>>()
        };
    }
    json!({
        "at": column!(at),
        "prefill_tps": column!(prefill_tps),
        "generation_tps": column!(generation_tps),
        "verify_per_second": column!(verify_per_second),
        "reused_tps": column!(reused_tps),
        "acceptance": column!(acceptance),
        "mean_toks_per_step": column!(mean_toks_per_step),
        "accept_rate": column!(accept_rate),
        "depth": column!(depth),
        "active": column!(active),
        "pending": column!(pending),
        "kv_free_tokens": column!(kv_free_tokens),
        "kv_cached_tokens": column!(kv_cached_tokens),
        "first_response_median_seconds": column!(first_response_median_seconds),
    })
}

fn node_series(points: &[NodePoint]) -> Value {
    macro_rules! column {
        ($field:ident) => {
            points
                .iter()
                .map(|point| json!(point.$field))
                .collect::<Vec<Value>>()
        };
    }
    json!({
        "at": column!(at),
        "memory_free": column!(memory_free),
        "utilization": column!(utilization),
        "temperature": column!(temperature),
    })
}

fn ups_series(points: &[UpsPoint]) -> Value {
    macro_rules! column {
        ($field:ident) => {
            points
                .iter()
                .map(|point| json!(point.$field))
                .collect::<Vec<Value>>()
        };
    }
    json!({
        "at": column!(at),
        "load_w": column!(load_w),
        "load_pct": column!(load_pct),
        "battery_charge": column!(battery_charge),
        "on_battery": column!(on_battery),
    })
}

impl Inner {
    /// Update `persisted_models` for `group` when `model_id`, `core`, or `meta` carries new
    /// information. Returns `true` when the on-disk `state/group-models.json` snapshot should be
    /// rewritten.
    fn record_persisted_model(
        &mut self,
        group: &str,
        model_id: &str,
        core: Option<&str>,
        meta: Option<&crate::prom::ModelMetadata>,
        now_ms: u64,
    ) -> bool {
        let group = group.trim();
        let model_id = model_id.trim();
        if group.is_empty() || model_id.is_empty() {
            return false;
        }
        let clean_core = core.map(str::trim).filter(|s| !s.is_empty());
        if let Some(existing) = self.persisted_models.get(group)
            && existing.model_id == model_id
            && (clean_core.is_none() || existing.core.as_deref() == clean_core)
            && (meta.is_none() || existing.metadata.as_ref() == meta)
        {
            return false;
        }
        let next_core = clean_core.map(str::to_owned).or_else(|| {
            self.persisted_models
                .get(group)
                .and_then(|p| p.core.clone())
        });
        let next_meta = match (meta, self.persisted_models.get(group)) {
            (Some(m), _) => Some(m.clone()),
            (None, Some(prev)) if prev.model_id == model_id => prev.metadata.clone(),
            (None, _) => None,
        };
        self.persisted_models.insert(
            group.to_owned(),
            PersistedGroupModel {
                model_id: model_id.to_owned(),
                core: next_core,
                metadata: next_meta,
                updated_at: now_ms,
            },
        );
        true
    }

    fn ingest(&mut self, sample: &Sample, from_stream: bool) -> (Vec<GroupExit>, bool) {
        self.cluster.clone_from(&sample.cluster);
        self.at = sample.at;
        if from_stream {
            self.received = Some(Instant::now());
        }
        self.samples += 1;
        let now_inst = Instant::now();
        let now_ms = now_millis();
        let mut registry_changed = false;

        // The running launch of every group name, with its ranks and rank zero's entry.
        let mut running: BTreeMap<&str, (&SampleGroup, Vec<RankState>, Option<&SampleGroup>)> =
            BTreeMap::new();
        for node in &sample.nodes {
            for group in node.groups.iter().filter(|group| group.running) {
                let entry = running
                    .entry(group.name.as_str())
                    .or_insert((group, Vec::new(), None));
                if entry.0.id != group.id {
                    continue;
                }
                entry.1.push(RankState {
                    node: node.name.clone(),
                    rank: group.rank,
                });
                if group.rank == 0 {
                    entry.2 = Some(group);
                }
            }
        }
        // A node that did not answer says nothing about its ranks: a group is stopped only when
        // every node that held one of its ranks answered without it.
        let answered = |name: &str| {
            sample
                .nodes
                .iter()
                .any(|node| node.name == name && node.reachable)
        };
        let mut stopped_serving: Vec<(String, String, Option<String>, Vec<String>)> = Vec::new();
        let mut stopped_names: Vec<String> = Vec::new();
        for (name, history) in &mut self.groups {
            if !running.contains_key(name.as_str())
                && history.ranks.iter().all(|rank| answered(&rank.node))
            {
                if history.running && history.serving {
                    let rank_nodes = history.ranks.iter().map(|r| r.node.clone()).collect();
                    stopped_serving.push((
                        name.clone(),
                        history.launch.clone(),
                        history.model.clone(),
                        rank_nodes,
                    ));
                }
                if history.running {
                    stopped_names.push(name.clone());
                }
                history.running = false;
                history.serving = false;
                history.sleeping = false;
                history.sleep_level = None;
                history.woken_at = None;
                history.ranks.clear();
                history.detail = None;
            }
        }
        for name in &stopped_names {
            self.url_hints.remove(name);
        }
        let complete = sample.nodes.iter().all(|node| node.reachable);
        let mut observed_models: Vec<(String, String)> = Vec::new();
        let mut became_serving: Vec<String> = Vec::new();
        for (name, (any, mut ranks, rank_zero)) in running {
            let history = self
                .groups
                .entry(name.to_owned())
                .or_insert_with(|| GroupHistory::new(&any.id, now_inst));
            let prev_rank0_node = history
                .ranks
                .iter()
                .find(|r| r.rank == 0)
                .map(|r| r.node.clone());
            if history.launch != any.id || !history.running {
                // A new launch (or freshly observed start): reset launch counters, peaks, and dwell/idle clocks.
                if history.launch != any.id {
                    history.launch.clone_from(&any.id);
                    history.window.clear();
                    history.peaks = Peaks::default();
                    history.detail = None;
                    history.woken_at = None;
                }
                history.started_at = now_inst;
                history.last_activity = now_inst;
            }
            ranks.sort_by_key(|rank| rank.rank);
            history.running = true;
            let (sleeping, sleep_level) = rank_zero
                .map(|group| (group.sleeping, group.sleep_level))
                .unwrap_or((any.sleeping, any.sleep_level));
            let was_sleeping = history.is_sleeping();
            history.sleeping = sleeping;
            history.sleep_level = sleep_level;
            if sleeping {
                history.woken_at = None;
            } else if was_sleeping && let Some(detail) = history.detail.as_mut() {
                detail.sleeping = false;
            }
            if let Some(rz) = rank_zero {
                history.model = rz.model.clone().or_else(|| any.model.clone());
                history.clear_stale_meta_if_model_changed();
                history.uptime_seconds = rz.uptime_seconds;
                let was_serving = history.serving;
                history.serving = rz.metrics.is_some();
                if history.serving && !was_serving {
                    history.note_activity(now_inst);
                    became_serving.push(name.to_owned());
                }
                if let (Some(at), Some(counters)) = (rz.metrics_at, rz.metrics) {
                    // Track both live in-flight queue depth and monotonic counter progress so
                    // sub-second direct Flare requests between 1 Hz samples count as activity.
                    let progressed = history.window.back().is_some_and(|&(prev_at, prev)| {
                        at > prev_at
                            && (counters.completed > prev.completed
                                || counters.failed > prev.failed
                                || counters.prefill_tokens > prev.prefill_tokens
                                || counters.generated_tokens > prev.generated_tokens)
                    });
                    if counters.active > 0 || counters.pending > 0 || progressed {
                        history.note_activity(now_inst);
                    }
                    history.sample(at, counters);
                }
            } else {
                history.model = any.model.clone().or(history.model.clone());
                history.clear_stale_meta_if_model_changed();
                history.uptime_seconds = any.uptime_seconds;
                if complete || prev_rank0_node.as_deref().is_some_and(answered) {
                    history.serving = false;
                    history.detail = None;
                }
            }
            if let Some(m) = history
                .model
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                observed_models.push((name.to_owned(), m.to_owned()));
            }
            if complete || ranks.len() >= history.ranks.len() {
                history.ranks = ranks;
            }
        }
        for (group_name, model_id) in observed_models {
            if self.record_persisted_model(&group_name, &model_id, None, None, now_ms) {
                registry_changed = true;
            }
        }
        if let Some(ref crash) = self.last_crash
            && became_serving.iter().any(|g| g == &crash.group)
        {
            self.last_crash = None;
        }

        let mut launches: BTreeMap<String, Launch> = BTreeMap::new();
        for group in sample.nodes.iter().flat_map(|node| &node.groups) {
            let launch = launches.entry(group.id.clone()).or_insert(Launch {
                running: false,
                serving: false,
                exit: None,
            });
            launch.running |= group.running;
            launch.serving |= group.running && group.rank == 0 && group.metrics.is_some();
            if !group.running && launch.exit.is_none_or(|exit| exit == 0) {
                launch.exit = Some(group.exit.unwrap_or(0));
            }
        }
        for launch in launches.values_mut() {
            if launch.running {
                launch.exit = None;
            }
        }
        // A node that did not answer leaves the previous picture of its launches in place,
        // bounded so a flapping unreachable node cannot grow the launch map unboundedly.
        if complete {
            self.launches = launches;
        } else {
            self.launches.extend(launches);
            if self.launches.len() > 256 {
                self.launches.retain(|_, l| l.running);
            }
        }

        let names: BTreeMap<&str, &str> = sample
            .nodes
            .iter()
            .flat_map(|node| &node.groups)
            .map(|group| (group.id.as_str(), group.name.as_str()))
            .collect();
        for node in &sample.nodes {
            let history = self.nodes.entry(node.name.clone()).or_insert(NodeHistory {
                reachable: false,
                error: None,
                memory_kind: MemoryKind::Unknown,
                gpus: Vec::new(),
                points: VecDeque::new(),
            });
            history.reachable = node.reachable;
            history.error.clone_from(&node.error);
            if !node.reachable {
                self.node_agents.insert(
                    node.name.clone(),
                    (None, now_inst, NodeAgentSource::WireOrStream),
                );
                continue;
            }
            self.node_agents.insert(
                node.name.clone(),
                (
                    node.agent.clone().and_then(NodeAgentInfo::sanitized),
                    now_inst,
                    NodeAgentSource::WireOrStream,
                ),
            );
            history.gpus = node
                .gpus
                .iter()
                .map(|gpu| GpuReading {
                    index: gpu.index,
                    name: gpu.name.clone(),
                    revision: gpu.revision.clone(),
                    memory_total: gpu.memory_total,
                    memory_free: gpu.memory_free,
                    utilization: gpu.utilization,
                    memory_utilization: gpu.memory_utilization,
                    temperature: gpu.temperature,
                    clock_mhz: gpu.clock_mhz,
                    launch: gpu.group.clone(),
                    group: gpu
                        .group
                        .as_deref()
                        .and_then(|launch| names.get(launch))
                        .map(|name| (*name).to_owned()),
                    power_w: None,
                    power_limit_w: None,
                    sm_max_mhz: None,
                    mem_clk_mhz: None,
                    mem_max_mhz: None,
                    pstate: None,
                    fan_pct: None,
                    pcie_tx_kbs: None,
                    pcie_rx_kbs: None,
                    throttle: Vec::new(),
                    procs: Vec::new(),
                })
                .collect();
            if node.gpus.is_empty() {
                continue;
            }
            let unified = node.gpus.iter().all(|gpu| {
                gpu.integrated
                    .unwrap_or(matches!(gpu.revision.as_str(), "gb10" | "gb10b" | "ga10b"))
            });
            history.memory_kind = if unified {
                MemoryKind::Unified
            } else {
                MemoryKind::Device
            };
            let (memory_total, memory_free) = if unified {
                // Every GPU of the node reports the same host memory.
                (node.gpus[0].memory_total, node.gpus[0].memory_free)
            } else {
                node.gpus.iter().fold((0, 0), |(total, free), gpu| {
                    (total + gpu.memory_total, free + gpu.memory_free)
                })
            };
            let utilizations: Vec<f64> = node
                .gpus
                .iter()
                .filter_map(|gpu| gpu.utilization.map(f64::from))
                .collect();
            push(
                &mut history.points,
                NodePoint {
                    at: sample.at,
                    memory_total,
                    memory_free,
                    utilization: (!utilizations.is_empty())
                        .then(|| utilizations.iter().sum::<f64>() / utilizations.len() as f64),
                    temperature: node.gpus.iter().filter_map(|gpu| gpu.temperature).max(),
                },
            );
        }
        let exits = stopped_serving
            .into_iter()
            .map(|(group, launch, model, rank_nodes)| {
                let exit = self.launches.get(&launch).and_then(|l| l.exit);
                let (likely_oom, reason) = classify_exit(exit);
                let mut node_memory_free = BTreeMap::new();
                for node_name in rank_nodes {
                    if let Some(nh) = self.nodes.get(&node_name)
                        && let Some(pt) = nh.points.back()
                    {
                        node_memory_free.insert(node_name, pt.memory_free);
                    }
                }
                GroupExit {
                    group,
                    launch,
                    model,
                    exit,
                    likely_oom,
                    reason,
                    node_memory_free,
                    at: sample.at,
                }
            })
            .collect();
        (exits, registry_changed)
    }

    fn stream(&self) -> Value {
        json!({
            "alive": self.received.is_some_and(|received| received.elapsed() < STALE),
            "last_sample_at": (self.at > 0).then_some(self.at),
            "samples": self.samples,
            "restarts": self.restarts,
            "last_error": self.last_error,
        })
    }

    fn upsert_node_agent(
        &mut self,
        name: &str,
        agent: Option<NodeAgentInfo>,
        now: Instant,
        source: NodeAgentSource,
        preserve_fresh_wire_when_none: bool,
    ) {
        let sanitized = agent.and_then(NodeAgentInfo::sanitized);
        if preserve_fresh_wire_when_none
            && sanitized.is_none()
            && let Some((Some(_), prev_at, NodeAgentSource::WireOrStream)) =
                self.node_agents.get(name)
            && now.saturating_duration_since(*prev_at) < STALE
        {
            return;
        }
        match sanitized {
            Some(info) => {
                self.node_agents
                    .insert(name.to_owned(), (Some(info), now, source));
            }
            None => {
                if let Some(slot) = self.node_agents.get_mut(name) {
                    *slot = (None, now, source);
                }
            }
        }
    }

    fn node_live(&self, name: &str, node: &NodeHistory) -> Value {
        let extra = self.node_extras.get(name).or_else(|| {
            self.node_extras
                .iter()
                .find(|(k, _)| matches_local_host(name, k))
                .map(|(_, v)| v)
        });
        let agent = self.node_agents.get(name).and_then(|(a, _, _)| a.as_ref());
        match extra {
            Some((host, nvml)) => node.live(Some(host), nvml, agent),
            None => node.live(None, &[], agent),
        }
    }

    fn live(&self) -> Value {
        let mut obj = json!({
            "cluster": self.cluster,
            "at": self.at,
            "groups": self.groups.iter().map(|(name, group)| (name.clone(), group.live()))
                .collect::<serde_json::Map<_, _>>(),
            "nodes": self.nodes.iter().map(|(name, node)| (name.clone(), self.node_live(name, node)))
                .collect::<serde_json::Map<_, _>>(),
        });
        if let Some(comfy) = &self.comfy {
            obj["comfy"] = json!(comfy);
        }
        if !self.services.is_empty() {
            obj["services"] = json!(self.services);
        }
        if let Some(ups) = &self.ups_live {
            // Same top-level `ups: { live }` envelope as `GET /api/metrics` (without `series`),
            // so SSE and history consumers parse one uniform shape.
            obj["ups"] = json!({ "live": ups });
        }
        obj
    }
}

fn write_model_registry_sync(path: &Path, persist_lock: &Mutex<()>, inner: &Mutex<Inner>) {
    let _io_guard = persist_lock.lock().unwrap_or_else(|e| e.into_inner());
    let payload = {
        let guard = inner.lock().unwrap_or_else(|e| e.into_inner());
        PersistedGroupModelsFile {
            schema_version: 1,
            groups: guard.persisted_models.clone(),
        }
    };
    if let Err(err) = crate::config::write_atomic_json_0600(path, &payload) {
        tracing::warn!(
            path = %path.display(),
            error = %err,
            "cannot persist group-models registry"
        );
    }
}

impl Store {
    pub fn new() -> Self {
        Self {
            inner: Arc::new(Mutex::new(Inner::default())),
            ticks: broadcast::channel(16).0,
            exits: broadcast::channel(16).0,
            model_registry_path: Mutex::new(None),
            model_registry_persist_lock: Arc::new(Mutex::new(())),
        }
    }

    /// Attach `state_dir/group-models.json` persistence to this store, loading any previously
    /// observed `group -> (model_id, ModelMetadata)` mappings so dormant hotswap discovery works
    /// immediately across Uplink restarts.
    pub fn attach_model_registry(&self, state_dir: &Path) {
        let path = state_dir.join("group-models.json");
        let loaded = match std::fs::read_to_string(&path) {
            Ok(raw) => match serde_json::from_str::<PersistedGroupModelsFile>(&raw) {
                Ok(parsed) => parsed.groups,
                Err(err) => {
                    tracing::warn!(
                        path = %path.display(),
                        error = %err,
                        "ignoring corrupt persisted group-models registry; starting fresh"
                    );
                    BTreeMap::new()
                }
            },
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => BTreeMap::new(),
            Err(err) => {
                tracing::warn!(
                    path = %path.display(),
                    error = %err,
                    "cannot read persisted group-models registry"
                );
                BTreeMap::new()
            }
        };
        *self
            .model_registry_path
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Some(path);
        if !loaded.is_empty() {
            let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            for (group, entry) in loaded {
                inner.persisted_models.entry(group).or_insert(entry);
            }
        }
    }

    fn persist_model_registry(&self) {
        let Some(path) = self
            .model_registry_path
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
        else {
            return;
        };
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            let persist_lock = self.model_registry_persist_lock.clone();
            let inner = self.inner.clone();
            handle.spawn_blocking(move || {
                write_model_registry_sync(&path, &persist_lock, &inner);
            });
        } else {
            write_model_registry_sync(&path, &self.model_registry_persist_lock, &self.inner);
        }
    }

    /// Remove a deleted saved group from the persisted model registry, cached saved-group list,
    /// and stopped in-memory history so stale model identities cannot linger.
    pub fn prune_persisted_group(&self, name: &str) {
        let changed = {
            let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(saved) = inner.saved_groups.as_mut() {
                saved.remove(name);
            }
            if inner.groups.get(name).is_some_and(|g| !g.running) {
                inner.groups.remove(name);
            }
            inner.persisted_models.remove(name).is_some()
        };
        if changed {
            self.persist_model_registry();
        }
    }

    /// Snapshot persisted `group -> PersistedGroupModel` entries for telemetry and tests.
    pub fn persisted_models_snapshot(&self) -> BTreeMap<String, PersistedGroupModel> {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .persisted_models
            .clone()
    }

    /// Cache the latest saved Orbit group names from `flare orbit ls`, seed persisted models
    /// when `ls` already knows a saved group's model ID, and prune persisted entries for
    /// stopped groups that no longer exist in `orbit.toml`.
    pub fn set_saved_groups(&self, saved: &[Saved]) {
        let now_ms = now_millis();
        let names: BTreeSet<String> = saved
            .iter()
            .map(|g| g.name.trim())
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .collect();
        let registry_changed = {
            let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            inner.saved_groups = Some(names.clone());
            inner.saved_groups_at = Some(Instant::now());
            let mut changed = false;
            for g in saved {
                let core = Some(g.core.as_str()).filter(|s| !s.trim().is_empty());
                if let Some(model) = g.model.as_deref() {
                    if inner.record_persisted_model(&g.name, model, core, None, now_ms) {
                        changed = true;
                    }
                } else if let Some(core_id) = core.map(str::trim)
                    && let Some(existing) = inner.persisted_models.get_mut(g.name.trim())
                    && existing.core.as_deref() != Some(core_id)
                {
                    existing.core = Some(core_id.to_owned());
                    existing.updated_at = now_ms;
                    changed = true;
                }
            }
            let running_names: BTreeSet<String> = inner
                .groups
                .iter()
                .filter(|(_, h)| h.running)
                .map(|(k, _)| k.clone())
                .collect();
            let before_len = inner.persisted_models.len();
            inner
                .persisted_models
                .retain(|k, _| names.contains(k) || running_names.contains(k));
            if inner.persisted_models.len() != before_len {
                changed = true;
            }
            changed
        };
        if registry_changed {
            self.persist_model_registry();
        }
    }

    /// Mark the cached saved-group set stale so the next router or gateway check refreshes it
    /// from `flare orbit ls`.
    pub fn invalidate_saved_groups(&self) {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .saved_groups_at = None;
    }

    /// Age of the cached saved-group listing (`None` if cold or invalidated).
    pub fn saved_groups_age(&self) -> Option<Duration> {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .saved_groups_at
            .map(|t| t.elapsed())
    }

    /// Last-seen saved Orbit group names (`None` if no `flare orbit ls` listing has run yet).
    pub fn saved_group_names(&self) -> Option<BTreeSet<String>> {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .saved_groups
            .clone()
    }

    /// Record router or operator inference activity for `group` (monotonic clock, used by idle
    /// auto-unload and LRU eviction).
    pub fn touch_group_activity(&self, group: &str) {
        let now_inst = Instant::now();
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(history) = inner.groups.get_mut(group) {
            history.note_activity(now_inst);
        }
    }

    #[cfg(test)]
    pub(crate) fn set_group_activity_age_for_test(
        &self,
        group: &str,
        started_ago: Duration,
        idle_ago: Duration,
    ) {
        let now_inst = Instant::now();
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(history) = inner.groups.get_mut(group) {
            history.started_at = now_inst.checked_sub(started_ago).unwrap_or(now_inst);
            history.last_activity = now_inst.checked_sub(idle_ago).unwrap_or(now_inst);
        }
    }

    /// Clear cached sleeping flags for `group` after an explicit `flare orbit wake` succeeds so
    /// subsequent router requests immediately observe the awake state even before the next scrape.
    pub fn clear_group_sleeping(&self, group: &str) {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(history) = inner.groups.get_mut(group) {
            history.sleeping = false;
            history.sleep_level = None;
            history.woken_at = Some(Instant::now());
            if let Some(detail) = history.detail.as_mut() {
                detail.sleeping = false;
            }
        }
    }

    /// Per-group runtime activity snapshot for every currently running group.
    pub fn running_groups_activity(&self) -> Vec<RunningGroupActivity> {
        let now_inst = Instant::now();
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner
            .groups
            .iter()
            .filter(|(_, g)| g.running)
            .map(|(name, g)| {
                let (active_requests, pending_requests) =
                    g.points.back().map_or((0, 0), |p| (p.active, p.pending));
                RunningGroupActivity {
                    group: name.clone(),
                    serving: g.serving,
                    sleeping: g.is_sleeping(),
                    active_requests,
                    pending_requests,
                    started_elapsed: now_inst.saturating_duration_since(g.started_at),
                    idle_elapsed: now_inst.saturating_duration_since(g.last_activity),
                }
            })
            .collect()
    }

    /// Record one sample from the `--watch` stream and publish the live view to subscribers.
    pub fn ingest(&self, sample: &Sample) {
        self.ingest_with_source(sample, true);
    }

    /// Record one sample from a one-shot fallback poll without marking the `--watch` stream alive.
    pub fn ingest_fallback(&self, sample: &Sample) {
        self.ingest_with_source(sample, false);
    }

    fn ingest_with_source(&self, sample: &Sample, from_stream: bool) {
        let has_listeners = self.ticks.receiver_count() > 0;
        let (live, exits, registry_changed) = {
            let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            let (exits, registry_changed) = inner.ingest(sample, from_stream);
            let live = has_listeners.then(|| inner.live().to_string());
            (live, exits, registry_changed)
        };
        if registry_changed {
            self.persist_model_registry();
        }
        if let Some(text) = live {
            let _ = self.ticks.send(Arc::new(text));
        }
        for ev in exits {
            let _ = self.exits.send(ev);
        }
    }

    /// Subscribe to serving-group stop transitions (for unexpected-exit detection).
    pub fn subscribe_exits(&self) -> broadcast::Receiver<GroupExit> {
        self.exits.subscribe()
    }

    pub fn record_crash(&self, event: GroupExit) {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .last_crash = Some(event);
    }

    /// Clear `last_crash` unconditionally (`None`) or when it matches `group_filter` (`Some(group)`).
    /// Returns `true` if a non-expired crash record was cleared.
    pub fn clear_crash(&self, group_filter: Option<&str>) -> bool {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let now_ms = now_millis();
        if inner
            .last_crash
            .as_ref()
            .is_some_and(|ev| now_ms.saturating_sub(ev.at) > LAST_CRASH_TTL_MS)
        {
            inner.last_crash = None;
            return false;
        }
        let matches = match (inner.last_crash.as_ref(), group_filter) {
            (Some(_), None) => true,
            (Some(ev), Some(group)) => ev.group == group,
            (None, _) => false,
        };
        if matches {
            inner.last_crash = None;
        }
        matches
    }

    pub fn last_crash(&self) -> Option<GroupExit> {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if inner
            .last_crash
            .as_ref()
            .is_some_and(|ev| now_millis().saturating_sub(ev.at) > LAST_CRASH_TTL_MS)
        {
            inner.last_crash = None;
        }
        inner.last_crash.clone()
    }

    pub fn set_comfy(&self, state: ComfyState) {
        self.inner.lock().unwrap_or_else(|e| e.into_inner()).comfy = Some(state);
    }

    pub fn comfy(&self) -> Option<ComfyState> {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .comfy
            .clone()
    }

    pub fn set_services(&self, list: Vec<ServiceStatus>) {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .services = list;
    }

    /// Record the latest live UPS summary and, when a healthy NUT poll returned a reading,
    /// append one point to the 1-hour wall-power ring buffer.
    pub fn record_ups_sample(&self, live: UpsLiveSummary, point: Option<UpsPoint>) {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner.ups_live = Some(live);
        if let Some(pt) = point {
            push(&mut inner.ups_points, pt);
        }
    }

    /// The live view as JSON text, once per ingested sample.
    pub fn subscribe(&self) -> broadcast::Receiver<Arc<String>> {
        self.ticks.subscribe()
    }

    pub fn subscriber_count(&self) -> usize {
        self.ticks.receiver_count()
    }

    /// Snapshot `(alive, samples, restarts)` for self-metrics.
    pub fn stream_counters(&self) -> (bool, u64, u64) {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        (
            inner
                .received
                .is_some_and(|received| received.elapsed() < STALE),
            inner.samples,
            inner.restarts,
        )
    }

    /// State of the watch child for the health route.
    pub fn stream(&self) -> Value {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .stream()
    }

    /// The latest reading of every group and node.
    pub fn live(&self) -> Value {
        self.inner.lock().unwrap_or_else(|e| e.into_inner()).live()
    }

    /// The live view plus the columns of the last `window` seconds, for one group or for all.
    ///
    /// Holds the ingest mutex only long enough to snapshot the filtered point vectors plus the
    /// small `comfy`/`services` status snapshots, then builds the columnar JSON outside the
    /// critical section so `/api/metrics` refreshes never stall 1 Hz ingestion, control-plane busy
    /// checks, or OpenAI router lookups.
    pub fn history(&self, window: u64, group: Option<&str>) -> Value {
        let (cluster, at, group_snaps, node_snaps, comfy, services, ups_live, ups_pts) = {
            let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            let since = inner.at.saturating_sub(window.saturating_mul(1000));
            let mut g_snaps = Vec::with_capacity(inner.groups.len());
            for (name, history) in &inner.groups {
                if group.is_some_and(|wanted| wanted != name) {
                    continue;
                }
                let pts: Vec<GroupPoint> = history
                    .points
                    .iter()
                    .filter(|p| p.at >= since)
                    .cloned()
                    .collect();
                g_snaps.push((name.clone(), history.live(), pts));
            }
            let mut n_snaps = Vec::with_capacity(inner.nodes.len());
            for (name, history) in &inner.nodes {
                let pts: Vec<NodePoint> = history
                    .points
                    .iter()
                    .filter(|p| p.at >= since)
                    .cloned()
                    .collect();
                n_snaps.push((name.clone(), inner.node_live(name, history), pts));
            }
            // Anchor the UPS history window to the latest available clock (max of the newest UPS
            // poll and the newest Flare watch sample) so `/api/metrics` works even before the first
            // Flare tick arrives (`inner.at == 0`); when `inner.at == 0` a stalled UPS returns its
            // last recorded window relative to its final poll timestamp.
            let ups_now = inner
                .ups_points
                .back()
                .map_or(inner.at, |p| p.at.max(inner.at));
            let ups_since = ups_now.saturating_sub(window.saturating_mul(1000));
            let ups_pts: Vec<UpsPoint> = inner
                .ups_points
                .iter()
                .filter(|p| p.at >= ups_since)
                .cloned()
                .collect();
            (
                inner.cluster.clone(),
                inner.at,
                g_snaps,
                n_snaps,
                inner.comfy.clone(),
                inner.services.clone(),
                inner.ups_live.clone(),
                ups_pts,
            )
        };

        let mut groups = serde_json::Map::with_capacity(group_snaps.len());
        for (name, mut value, pts) in group_snaps {
            value["series"] = group_series(&pts);
            groups.insert(name, value);
        }
        let mut nodes = serde_json::Map::with_capacity(node_snaps.len());
        for (name, mut value, pts) in node_snaps {
            value["series"] = node_series(&pts);
            nodes.insert(name, value);
        }
        let mut obj = json!({
            "cluster": cluster,
            "at": at,
            "window_seconds": window,
            "groups": groups,
            "nodes": nodes,
        });
        if let Some(c) = comfy {
            obj["comfy"] = json!(c);
        }
        if !services.is_empty() {
            obj["services"] = json!(services);
        }
        if ups_live.is_some() || !ups_pts.is_empty() {
            obj["ups"] = json!({
                "live": ups_live,
                "series": ups_series(&ups_pts),
            });
        }
        obj
    }

    /// Whether the launch `id` of group `name` is running with rank zero serving.
    pub fn serving(&self, name: &str, id: &str) -> bool {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner
            .groups
            .get(name)
            .is_some_and(|group| group.launch == id && group.running && group.serving)
    }

    /// Requests the running launch of group `name` is working on and holding in its queue, as
    /// rank zero last reported; None when the group does not serve.
    pub fn activity(&self, name: &str) -> Option<(u64, u64)> {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let group = inner
            .groups
            .get(name)
            .filter(|group| group.running && group.serving)?;
        let latest = group.points.back()?;
        Some((latest.active, latest.pending))
    }

    /// The launch `id` as the latest sample shows it; None when no sample lists it.
    pub fn launch(&self, id: &str) -> Option<Launch> {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .launches
            .get(id)
            .copied()
    }

    /// Whether the watch child delivered a sample recently.
    pub fn alive(&self) -> bool {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner
            .received
            .is_some_and(|received| received.elapsed() < STALE)
    }

    /// `(group_name, launch_id)` for every group currently running and serving.
    pub fn serving_launches(&self) -> Vec<(String, String)> {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner
            .groups
            .iter()
            .filter(|(_, group)| group.running && group.serving)
            .map(|(name, group)| (name.clone(), group.launch.clone()))
            .collect()
    }

    /// `(group_name, launch_id, serving)` for every group currently running (both loading and serving).
    pub fn running_launches(&self) -> Vec<(String, String, bool)> {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner
            .groups
            .iter()
            .filter(|(_, group)| group.running)
            .map(|(name, group)| (name.clone(), group.launch.clone(), group.serving))
            .collect()
    }

    /// Snapshot of all currently serving groups with their resolved model IDs and rank-0 URLs,
    /// sorted deterministically by `(model, group)`.
    pub fn active_model_endpoints(&self) -> Vec<ActiveModelEndpoint> {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let mut out: Vec<ActiveModelEndpoint> = inner
            .groups
            .iter()
            .filter(|(_, group)| group.running && group.serving)
            .map(|(name, group)| {
                let model = group
                    .detail
                    .as_ref()
                    .map(|d| d.model.id.trim())
                    .filter(|s| !s.is_empty())
                    .or_else(|| {
                        group
                            .model
                            .as_deref()
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                    })
                    .unwrap_or(name.as_str())
                    .to_owned();
                let url = group
                    .detail
                    .as_ref()
                    .map(|d| d.url.trim())
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned)
                    .or_else(|| {
                        inner.url_hints.get(name).and_then(|(hint_launch, url)| {
                            (hint_launch.is_none()
                                || hint_launch.as_deref() == Some(group.launch.as_str()))
                            .then(|| url.clone())
                        })
                    });
                let rank0_node = group
                    .ranks
                    .iter()
                    .find(|r| r.rank == 0)
                    .map(|r| r.node.clone());
                let model_meta = group
                    .detail
                    .as_ref()
                    .map(|d| d.model.clone())
                    .or_else(|| group.last_model_meta.clone())
                    .or_else(|| {
                        inner
                            .persisted_models
                            .get(name)
                            .filter(|p| p.model_id == model || group.model.is_none())
                            .and_then(|p| p.metadata.clone())
                    });
                let max_model_len = model_meta.as_ref().and_then(|m| m.max_model_len);
                let (active_requests, pending_requests) = group
                    .points
                    .back()
                    .map_or((0, 0), |p| (p.active, p.pending));
                ActiveModelEndpoint {
                    group: name.clone(),
                    launch: group.launch.clone(),
                    model,
                    url,
                    rank0_node,
                    max_model_len,
                    model_meta,
                    active_requests,
                    pending_requests,
                    sleeping: group.is_sleeping(),
                }
            })
            .collect();
        out.sort_by(|a, b| a.model.cmp(&b.model).then_with(|| a.group.cmp(&b.group)));
        out
    }

    /// Memory model reported for a node (`unified` for GB10-style shared DRAM, `device` for
    /// discrete GPU memory, `unknown` before a GPU sample establishes it).
    pub fn node_memory_kind(&self, node: &str) -> MemoryKind {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner
            .nodes
            .iter()
            .find(|(name, _)| name.eq_ignore_ascii_case(node))
            .map(|(_, history)| history.memory_kind)
            .unwrap_or(MemoryKind::Unknown)
    }

    /// Last-seen `(model_id, Option<ModelMetadata>)` for groups in `allowed` that this store or
    /// its persisted `state/group-models.json` registry has observed (including dormant groups
    /// across Uplink restarts). Filtering by `allowed` avoids cloning metadata for non-hotswappable
    /// groups on every model-listing request.
    pub fn known_group_models_for(
        &self,
        allowed: &std::collections::BTreeSet<String>,
    ) -> HashMap<String, (String, Option<crate::prom::ModelMetadata>)> {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let mut out = HashMap::new();
        for name in allowed {
            if let Some(group) = inner.groups.get(name)
                && group.running
            {
                let meta = group
                    .detail
                    .as_ref()
                    .map(|d| &d.model)
                    .or(group.last_model_meta.as_ref());
                let model = meta
                    .map(|m| m.id.trim())
                    .filter(|s| !s.is_empty())
                    .or_else(|| {
                        group
                            .model
                            .as_deref()
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                    });
                if let Some(m) = model {
                    let resolved_meta = meta.cloned().or_else(|| {
                        inner
                            .persisted_models
                            .get(name)
                            .filter(|p| p.model_id == m)
                            .and_then(|p| p.metadata.clone())
                    });
                    out.insert(name.clone(), (m.to_owned(), resolved_meta));
                    continue;
                }
            }
            if let Some(persisted) = inner.persisted_models.get(name)
                && !persisted.model_id.trim().is_empty()
            {
                out.insert(
                    name.clone(),
                    (persisted.model_id.clone(), persisted.metadata.clone()),
                );
            }
        }
        out
    }

    /// Total active + queued requests across all currently running/serving groups.
    pub fn total_active_requests(&self) -> u64 {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner
            .groups
            .values()
            .filter(|g| g.running && g.serving)
            .map(|g| {
                g.points
                    .back()
                    .map_or(0, |p| p.active.saturating_add(p.pending))
            })
            .sum()
    }

    /// Whether the metrics stream has delivered at least one sample since startup.
    pub fn has_samples(&self) -> bool {
        self.inner.lock().unwrap_or_else(|e| e.into_inner()).samples > 0
    }

    /// Attach enriched Flare Prometheus telemetry to `name` when `launch` is still active.
    pub fn set_group_detail(&self, name: &str, launch: &str, mut detail: FlareDetail) {
        let now_ms = now_millis();
        let registry_changed = {
            let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            let mut updated_meta = None;
            if let Some(group) = inner
                .groups
                .get_mut(name)
                .filter(|group| group.running && group.launch == launch)
            {
                if !group.sleeping
                    && group
                        .woken_at
                        .is_some_and(|t| t.elapsed() < Duration::from_secs(5))
                {
                    detail.sleeping = false;
                }
                group.last_model_meta = Some(detail.model.clone());
                if !detail.model.id.trim().is_empty() {
                    updated_meta = Some(detail.model.clone());
                }
                group.detail = Some(detail);
            }
            if let Some(meta) = updated_meta {
                inner.record_persisted_model(name, &meta.id, None, Some(&meta), now_ms)
            } else {
                false
            }
        };
        if registry_changed {
            self.persist_model_registry();
        }
    }

    /// Names of all cluster nodes currently known from the metrics stream.
    pub fn node_names(&self) -> Vec<String> {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .nodes
            .keys()
            .cloned()
            .collect()
    }

    /// Read the cluster's GPU hardware revision (e.g. `"gb10"`), total reachable GPU count,
    /// reachable GPU-bearing node count, and maximum GPUs on any single reachable node directly
    /// from `inner.nodes` without JSON serialization. Unreachable nodes are excluded so stale
    /// offline GPU history never determines cluster platform or capacity.
    pub fn cluster_hardware(&self) -> ClusterHardware {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let mut platform: Option<String> = None;
        let mut gpus = 0usize;
        let mut reachable_gpu_nodes = 0usize;
        let mut max_node_gpus = 0u32;
        for node in inner.nodes.values() {
            if !node.reachable || node.gpus.is_empty() {
                continue;
            }
            gpus += node.gpus.len();
            reachable_gpu_nodes += 1;
            max_node_gpus = max_node_gpus.max(u32::try_from(node.gpus.len()).unwrap_or(u32::MAX));
            if platform.is_none() {
                for g in &node.gpus {
                    if !g.revision.is_empty() {
                        platform = Some(g.revision.to_ascii_lowercase());
                        break;
                    }
                }
            }
        }
        ClusterHardware {
            platform,
            gpus,
            reachable_gpu_nodes,
            max_node_gpus,
        }
    }

    /// Names of reachable cluster nodes with fresh observed GPU samples whose GPUs are not
    /// currently held by any running launch or group. Returns empty when the metrics stream is
    /// absent or stale (`>= STALE`), and never advertises nodes without GPU telemetry as free.
    pub fn free_node_names(&self) -> Vec<String> {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if inner.received.is_none_or(|r| r.elapsed() >= STALE) {
            return Vec::new();
        }
        inner
            .nodes
            .iter()
            .filter(|(_, node)| {
                node.reachable
                    && !node.gpus.is_empty()
                    && node.gpus.iter().all(|g| {
                        g.launch.as_deref().is_none_or(str::is_empty)
                            && g.group.as_deref().is_none_or(str::is_empty)
                    })
            })
            .map(|(name, _)| name.clone())
            .collect()
    }

    #[cfg(test)]
    pub(crate) fn set_received_at(&self, received: Option<Instant>) {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .received = received;
    }

    /// Cached Orbit `HELLO` agent telemetry per node name (cleared when a node goes unreachable).
    #[allow(dead_code)]
    pub fn node_agents(&self) -> BTreeMap<String, Option<NodeAgentInfo>> {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .node_agents
            .iter()
            .map(|(name, (agent, _, _))| (name.clone(), agent.clone()))
            .collect()
    }

    /// Cached Orbit `HELLO` agent telemetry observed within `max_age`.
    /// Entries older than `max_age` are omitted so callers fail closed or refresh.
    pub fn fresh_node_agents(&self, max_age: Duration) -> BTreeMap<String, Option<NodeAgentInfo>> {
        let now = Instant::now();
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .node_agents
            .iter()
            .filter(|(_, (_, observed_at, _))| {
                now.saturating_duration_since(*observed_at) <= max_age
            })
            .map(|(name, (agent, _, _))| (name.clone(), agent.clone()))
            .collect()
    }

    #[cfg(test)]
    pub(crate) fn set_node_agent_observed_at(&self, name: &str, observed_at: Instant) {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if let Some((_, ts, _)) = inner.node_agents.get_mut(name) {
            *ts = observed_at;
        }
    }

    /// Update cached Orbit `HELLO` agent metadata from a direct peer probe.
    /// Clears stale cached agent info when a peer is unreachable or omits v0.7.11+ telemetry,
    /// without creating placeholder `NodeHistory` entries for unsampled nodes.
    pub fn sync_node_agents(&self, agents: &[(String, Option<NodeAgentInfo>)]) {
        let now = Instant::now();
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        for (name, agent) in agents {
            inner.upsert_node_agent(
                name,
                agent.clone(),
                now,
                NodeAgentSource::WireOrStream,
                false,
            );
        }
    }

    /// Merge Orbit `HELLO` agent metadata observed on `flare orbit ls` (`LsNode.agent`) into the
    /// agent side map so `/api/cluster` and `/api/metrics` reflect fresh peer identity even before
    /// the next 1 Hz metrics sample. Clears stale cached info when a node is unreachable, while
    /// preserving fresh (`< STALE`) wire/stream agent metadata when a reachable `ls` entry omits
    /// `agent`.
    pub fn sync_node_agents_from_ls(&self, nodes: &[crate::flare::LsNode]) {
        let now = Instant::now();
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        for node in nodes {
            if node.reachable {
                inner.upsert_node_agent(
                    &node.name,
                    node.agent.clone(),
                    now,
                    NodeAgentSource::Ls,
                    true,
                );
            } else {
                inner.upsert_node_agent(&node.name, None, now, NodeAgentSource::Ls, false);
            }
        }
    }

    pub fn set_group_url_hint(&self, group: String, url: String) {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .url_hints
            .insert(group, (None, url));
    }

    /// Record a rank-zero HTTP URL hint bound strictly to `launch` so a later launch of `group`
    /// never inherits a stale port.
    pub fn set_launch_url_hint(&self, group: String, launch: String, url: String) {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .url_hints
            .insert(group, (Some(launch), url));
    }

    pub fn group_url_hint(&self, group: &str) -> Option<String> {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let (hint_launch, url) = inner.url_hints.get(group)?;
        if let Some(hl) = hint_launch
            && let Some(g) = inner.groups.get(group)
            && g.running
            && g.launch != *hl
        {
            return None;
        }
        Some(url.clone())
    }

    /// Return the URL hint for `(group, launch)` when present and matching `launch` (or unscoped).
    pub fn url_hint_for_launch(&self, group: &str, launch: &str) -> Option<String> {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let (hint_launch, url) = inner.url_hints.get(group)?;
        (hint_launch.is_none() || hint_launch.as_deref() == Some(launch)).then(|| url.clone())
    }

    pub fn all_url_hints(&self) -> BTreeMap<String, String> {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner
            .url_hints
            .iter()
            .filter_map(|(name, (hint_launch, url))| {
                if let Some(hl) = hint_launch
                    && let Some(g) = inner.groups.get(name)
                    && g.running
                    && g.launch != *hl
                {
                    return None;
                }
                Some((name.clone(), url.clone()))
            })
            .collect()
    }

    /// Record host and extra NVML telemetry for `node_name` (used by both the local controller
    /// sampler and optional SSH peer-node probes).
    pub fn set_node_telemetry(&self, node_name: String, host: HostSample, nvml: Vec<NvmlGpuExtra>) {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .node_extras
            .insert(node_name, (host, nvml));
    }

    fn stopped(&self, reason: String) {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner.restarts += 1;
        inner.last_error = Some(reason);
    }

    #[cfg(test)]
    pub(crate) fn set_stream_error_for_test(&self, reason: String) {
        self.stopped(reason);
    }
}

/// Run the watch child once. Returns how many samples it delivered and why it ended.
async fn watch_once(flare: &Flare, store: &Store) -> (u64, String) {
    let mut child = match flare.watch().spawn() {
        Ok(child) => child,
        Err(error) => {
            return (
                0,
                format!("cannot run {}: {error}", flare.program.display()),
            );
        }
    };
    let stdout = child.stdout.take().expect("piped stdout");
    let stderr = child.stderr.take().expect("piped stderr");
    let errors = tokio::spawn(async move {
        let mut last = String::new();
        let mut reader = BufReader::new(stderr);
        let mut buf = Vec::new();
        while let Ok(n) = reader.read_until(b'\n', &mut buf).await {
            if n == 0 {
                break;
            }
            let s = String::from_utf8_lossy(&buf);
            let t = s.trim();
            if !t.is_empty() {
                last = t.to_owned();
            }
            buf.clear();
        }
        last
    });
    let mut lines = BufReader::new(stdout).lines();
    let mut delivered = 0u64;
    let reason = loop {
        match tokio::time::timeout(STALE, lines.next_line()).await {
            Err(_) => break format!("no sample for {STALE:?}"),
            Ok(Err(error)) => break format!("cannot read its output: {error}"),
            Ok(Ok(None)) => break String::new(),
            Ok(Ok(Some(line))) => match serde_json::from_str::<Sample>(&line) {
                Ok(sample) => {
                    store.ingest(&sample);
                    delivered += 1;
                }
                Err(error) => break format!("unexpected output: {error}"),
            },
        }
    };
    let _ = child.start_kill();
    let status = child.wait().await;
    if !reason.is_empty() {
        return (delivered, reason);
    }
    let errors = errors.await.unwrap_or_default();
    let status = status.map_or_else(|error| error.to_string(), |status| status.to_string());
    (delivered, format!("ended ({status}): {errors}"))
}

/// Sample local host (`/proc`, `/sys/class/hwmon`) and NVML GPU telemetry once per second on
/// a dedicated thread so raw NVML handles stay thread-local and file I/O stays off Tokio.
pub fn spawn_local_sampler(
    store: Arc<Store>,
    stop: Arc<AtomicBool>,
) -> std::thread::JoinHandle<()> {
    std::thread::spawn(move || {
        let host_name = hostname_short();
        let mut host_reader = HostReader::new();
        let nvml_reader = NvmlReader::new();
        while !stop.load(Ordering::Relaxed) {
            let host = host_reader.sample();
            let nvml = nvml_reader.sample();
            store.set_node_telemetry(host_name.clone(), host, nvml);
            for _ in 0..10 {
                if stop.load(Ordering::Relaxed) {
                    break;
                }
                std::thread::sleep(Duration::from_millis(100));
            }
        }
    })
}

/// Keep live metrics flowing for the life of the server, either from `flare orbit metrics --watch`
/// or directly over the native encrypted Orbit wire protocol (`orbit_backend = "wire"` or `"auto"`
/// fallback when stock upstream `flare` has no `metrics --watch` subcommand).
pub async fn supervise(flare: Flare, store: Arc<Store>) {
    let mut delay = Duration::from_secs(1);
    loop {
        let (delivered, reason) = match flare.backend {
            OrbitBackend::Wire => match &flare.wire {
                Some(wire) => {
                    let (n, why) = wire.watch_once(&store).await;
                    (n, format!("orbit wire metrics {why}"))
                }
                None => (0, "orbit wire backend is not configured".to_owned()),
            },
            OrbitBackend::Cli => {
                let (n, why) = watch_once(&flare, &store).await;
                (n, format!("flare orbit metrics --watch {why}"))
            }
            OrbitBackend::Auto => {
                let (n, why) = watch_once(&flare, &store).await;
                if n == 0
                    && let Some(wire) = flare.wire.as_ref().filter(|w| w.is_available())
                {
                    tracing::info!(
                        reason = %why,
                        "flare orbit metrics --watch unavailable; switching to native Orbit wire protocol"
                    );
                    let (wn, wwhy) = wire.watch_once(&store).await;
                    (wn, format!("orbit wire metrics {wwhy}"))
                } else {
                    (n, format!("flare orbit metrics --watch {why}"))
                }
            }
        };
        tracing::warn!(
            reason = %reason,
            restart_delay_ms = delay.as_millis() as u64,
            "metrics stream stopped; restarting"
        );
        store.stopped(reason);
        tokio::time::sleep(delay).await;
        delay = if delivered > 0 {
            Duration::from_secs(1)
        } else {
            (delay * 2).min(Duration::from_secs(30))
        };
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    /// A store that has ingested the recorded watch output.
    pub(crate) fn recorded() -> Store {
        let store = Store::new();
        for line in include_str!("../tests/fixtures/metrics-watch.jsonl").lines() {
            store.ingest(&serde_json::from_str(line).unwrap());
        }
        store
    }

    #[test]
    fn rates_follow_the_two_second_window_of_the_recorded_run() {
        let history = recorded().history(3600, Some("glm53f"));
        let group = &history["groups"]["glm53f"];
        assert_eq!(group["launch"], "glm53f-20261118T044715Z-6014");
        assert_eq!(group["model"], "GLM-5.3-Flash");
        assert_eq!(group["running"], true);
        assert_eq!(group["serving"], true);
        assert_eq!(
            group["ranks"],
            json!([{"node": "spark-0", "rank": 0}, {"node": "spark-1", "rank": 1}])
        );
        let series = &group["series"];
        assert_eq!(series["at"].as_array().unwrap().len(), 15);
        // Idle at the start.
        assert_eq!(series["prefill_tps"][0], 0.0);
        assert_eq!(series["generation_tps"][1], 0.0);
        assert_eq!(series["acceptance"][1], Value::Null);
        // Sample 6 (read at ...30580): 780434 - 773158 prompt tokens since the sample read at
        // ...28578, the oldest one within two seconds.
        let prefill = series["prefill_tps"][5].as_f64().unwrap();
        assert!((prefill - 7276.0 / 2.002).abs() < 1e-6, "{prefill}");
        // Last sample (read at ...39592) against the one read at ...37589.
        let latest = &group["latest"];
        let generation = latest["generation_tps"].as_f64().unwrap();
        assert!(
            (generation - (133_982.0 - 133_889.0) / 2.003).abs() < 1e-6,
            "{generation}"
        );
        let acceptance = latest["acceptance"].as_f64().unwrap();
        assert!((acceptance - (72_371.0 - 72_313.0) / (49_315.0 - 49_281.0)).abs() < 1e-9);
        let mean_toks_per_step = latest["mean_toks_per_step"].as_f64().unwrap();
        assert!((mean_toks_per_step - (1.0 + acceptance)).abs() < 1e-9);
        let accept_rate = latest["accept_rate"].as_f64().unwrap();
        assert!((accept_rate - (72_371.0 - 72_313.0) / (100_465.0 - 100_395.0)).abs() < 1e-9);
        assert!((0.0..=1.0).contains(&accept_rate));
        let depth = latest["depth"].as_f64().unwrap();
        assert!((depth - (100_465.0 - 100_395.0) / (61_447.0 - 61_413.0)).abs() < 1e-9);
        assert_eq!(latest["active"], 1);
        assert_eq!(latest["completed"], 64);
        assert_eq!(latest["kv_total_tokens"], 1_524_992);
        assert_eq!(latest["kv_free_tokens"], 192 * 256);
        assert_eq!(latest["kv_cached_tokens"], 1286 * 256);
        assert_eq!(latest["first_response_median_seconds"], 5.8360944485);
        // The peaks are the largest points of the series.
        let largest = |column: &str| {
            series[column]
                .as_array()
                .unwrap()
                .iter()
                .filter_map(Value::as_f64)
                .fold(0.0, f64::max)
        };
        assert_eq!(
            group["peaks"]["prefill_tps"]["value"],
            largest("prefill_tps")
        );
        assert_eq!(
            group["peaks"]["generation_tps"]["value"],
            largest("generation_tps")
        );
        assert!(group["peaks"]["prefill_tps"]["at"].as_u64().unwrap() > 0);
    }

    #[test]
    fn node_without_gpu_samples_reports_unknown_memory_kind() {
        let store = Store::new();
        let sample = serde_json::from_str(
            r#"{"cluster":"sparks","at":1,"nodes":[{"name":"spark-0","reachable":true,"error":null,"gpus":[],"groups":[]}]}"#,
        )
        .unwrap();
        store.ingest(&sample);
        assert_eq!(store.live()["nodes"]["spark-0"]["memory_kind"], "unknown");
        assert_eq!(store.node_memory_kind("spark-0"), MemoryKind::Unknown);
        assert_eq!(store.node_memory_kind("never-sampled"), MemoryKind::Unknown);
    }

    #[test]
    fn a_gb10_node_reports_host_memory_and_its_gpu_readings() {
        let store = recorded();
        let live = store.live();
        let node = &live["nodes"]["spark-0"];
        assert_eq!(node["reachable"], true);
        assert_eq!(node["memory_kind"], "unified");
        assert_eq!(node["memory_total"], 130_661_068_800u64);
        assert_eq!(node["memory_free"], 11_186_102_272u64);
        assert_eq!(node["utilization"], 96.0);
        assert_eq!(node["temperature"], 60);
        assert_eq!(node["gpus"][0]["group"], "glm53f");
        assert_eq!(node["gpus"][0]["launch"], "glm53f-20261118T044715Z-6014");
        assert_eq!(node["gpus"][0]["clock_mhz"], 2340);
        let history = store.history(5, None);
        // Five seconds back from the last sample, inclusive: six points.
        assert_eq!(
            history["nodes"]["spark-1"]["series"]["at"]
                .as_array()
                .unwrap()
                .len(),
            6
        );
        assert!(store.serving("glm53f", "glm53f-20261118T044715Z-6014"));
        assert!(!store.serving("glm53f", "glm53f-other"));
    }

    #[test]
    fn a_stopped_group_keeps_its_history_and_a_new_launch_resets_peaks() {
        let store = recorded();
        let last: Value = serde_json::from_str(
            include_str!("../tests/fixtures/metrics-watch.jsonl")
                .lines()
                .last()
                .unwrap(),
        )
        .unwrap();

        // The group stops: no node lists it any more.
        let mut stopped = last.clone();
        stopped["at"] = json!(last["at"].as_u64().unwrap() + 1000);
        for node in stopped["nodes"].as_array_mut().unwrap() {
            node["groups"] = json!([]);
            node["gpus"][0]["group"] = Value::Null;
        }
        store.ingest(&serde_json::from_value(stopped).unwrap());
        let live = store.live();
        assert_eq!(live["groups"]["glm53f"]["running"], false);
        assert_eq!(live["groups"]["glm53f"]["serving"], false);
        assert!(
            live["groups"]["glm53f"]["peaks"]["prefill_tps"]["value"]
                .as_f64()
                .unwrap()
                > 0.0
        );
        assert_eq!(live["nodes"]["spark-0"]["gpus"][0]["group"], Value::Null);

        // It starts again under a new launch identifier and is still loading.
        let mut loading = last.clone();
        loading["at"] = json!(last["at"].as_u64().unwrap() + 2000);
        for node in loading["nodes"].as_array_mut().unwrap() {
            node["groups"][0]["id"] = json!("glm53f-next");
            node["groups"][0]["metrics"] = Value::Null;
            node["groups"][0]["metrics_at"] = Value::Null;
            node["gpus"][0]["group"] = json!("glm53f-next");
        }
        store.ingest(&serde_json::from_value(loading).unwrap());
        let live = store.live();
        let group = &live["groups"]["glm53f"];
        assert_eq!(group["launch"], "glm53f-next");
        assert_eq!(group["running"], true);
        assert_eq!(group["serving"], false);
        assert_eq!(group["peaks"]["prefill_tps"], Value::Null);
        assert!(!store.serving("glm53f", "glm53f-next"));
        // The hour of history spans both launches.
        let history = store.history(3600, None);
        assert_eq!(
            history["groups"]["glm53f"]["series"]["at"]
                .as_array()
                .unwrap()
                .len(),
            15
        );
    }

    /// The capture of 2026-11-19: a launch serving, its stop, twenty seconds stopped, and the
    /// next launch from its start until it serves.
    #[test]
    fn a_recorded_stop_and_start_move_the_group_through_its_states() {
        macro_rules! capture {
            ($name:literal) => {
                include_str!(concat!(
                    "../tests/fixtures/captures/flare-20261119T035209Z/",
                    $name
                ))
            };
        }
        let store = Store::new();
        let ingest = |text: &str| {
            for line in text.lines() {
                store.ingest(&serde_json::from_str(line).unwrap());
            }
        };
        let group = |store: &Store| store.live()["groups"]["glm53f"].clone();

        ingest(capture!("metrics-watch.jsonl"));
        let before = group(&store);
        assert_eq!(before["launch"], "glm53f-20261119T034821Z-41b1");
        assert_eq!(before["serving"], true);
        assert_eq!(before["latest"]["kv_total_tokens"], 2_172_416);

        ingest(capture!("metrics-watch-after-stop.jsonl"));
        let stopped = group(&store);
        assert_eq!(stopped["running"], false);
        assert_eq!(stopped["serving"], false);
        assert_eq!(stopped["ranks"], json!([]));
        let live = store.live();
        assert_eq!(live["nodes"]["spark-0"]["gpus"][0]["group"], Value::Null);
        // The whole of the stopped model's memory is free again in the first sample.
        assert!(live["nodes"]["spark-0"]["memory_free"].as_u64().unwrap() > 116 << 30);

        // The first seconds of the next launch: ranks hold the GPUs, rank zero does not answer.
        let start = capture!("metrics-watch-start.jsonl");
        let loading: Vec<&str> = start.lines().take(10).collect();
        ingest(&loading.join("\n"));
        let loading = group(&store);
        assert_eq!(loading["launch"], "glm53f-20261119T035303Z-f95d");
        assert_eq!(loading["running"], true);
        assert_eq!(loading["serving"], false);
        assert!(!store.serving("glm53f", "glm53f-20261119T035303Z-f95d"));

        ingest(start);
        let serving = group(&store);
        assert_eq!(serving["serving"], true);
        assert_eq!(serving["latest"]["kv_total_tokens"], 1_366_272);
        assert!(store.serving("glm53f", "glm53f-20261119T035303Z-f95d"));
        assert!(!store.serving("glm53f", "glm53f-20261119T034821Z-41b1"));
        // The stopped launch is still listed, with its exit status.
        assert_eq!(
            store.launch("glm53f-20261119T034821Z-41b1"),
            Some(Launch {
                running: false,
                serving: false,
                exit: Some(0)
            })
        );
        assert_eq!(
            store.launch("glm53f-20261119T035303Z-f95d"),
            Some(Launch {
                running: true,
                serving: true,
                exit: None
            })
        );
        assert_eq!(store.launch("glm53f-unknown"), None);
        assert_eq!(store.activity("glm53f"), Some((0, 0)));
        assert_eq!(store.activity("mimo26f"), None);
    }

    /// The load comparison of 2026-11-19: four requests against the serving group.
    #[test]
    fn rates_of_a_recorded_load_match_the_counters() {
        let text =
            include_str!("../tests/fixtures/captures/compare-20261119T035745Z/flare-metrics.jsonl");
        let store = Store::new();
        for line in text.lines() {
            store.ingest(&serde_json::from_str(line).unwrap());
        }
        let history = store.history(3600, Some("glm53f"));
        let group = &history["groups"]["glm53f"];
        assert_eq!(group["latest"]["completed"], 4);
        let peak = group["peaks"]["prefill_tps"]["value"].as_f64().unwrap();
        assert!((peak - 3578.6).abs() < 0.1, "{peak}");
        let peak = group["peaks"]["generation_tps"]["value"].as_f64().unwrap();
        assert!((peak - 78.4).abs() < 0.1, "{peak}");
    }

    #[test]
    fn an_unreachable_node_keeps_its_last_readings() {
        let store = recorded();
        let sample: Sample = serde_json::from_value(json!({
            "cluster": "sparks", "at": 1795048041000u64,
            "nodes": [{"name": "spark-0", "reachable": false, "error": "connection refused"}],
        }))
        .unwrap();
        store.ingest(&sample);
        let live = store.live();
        assert_eq!(live["nodes"]["spark-0"]["reachable"], false);
        assert_eq!(live["nodes"]["spark-0"]["error"], "connection refused");
        assert_eq!(live["nodes"]["spark-0"]["memory_total"], 130_661_068_800u64);
        // Rank zero's node did not answer, so the group is not declared stopped.
        assert_eq!(live["groups"]["glm53f"]["running"], true);
        assert_eq!(store.stream()["alive"], true);
        assert_eq!(store.stream()["samples"], 16);
    }

    #[test]
    fn local_host_nvml_and_prometheus_detail_enrich_live_view() {
        let store = recorded();
        store.set_node_telemetry(
            "spark-0".into(),
            HostSample {
                cpu_pct: 22.5,
                mem_used_bytes: 90 << 30,
                mem_total_bytes: 122 << 30,
                cpu_temp_c: Some(53.0),
                host_power_w: Some(41.0),
                ..HostSample::default()
            },
            vec![NvmlGpuExtra {
                index: 0,
                power_w: Some(88.5),
                power_limit_w: Some(140.0),
                sm_max_mhz: Some(2415),
                mem_clk_mhz: Some(4266),
                mem_max_mhz: Some(4266),
                pstate: Some("P0".into()),
                fan_pct: None,
                pcie_tx_kbs: None,
                pcie_rx_kbs: None,
                throttle: Vec::new(),
                procs: vec![GpuProcess {
                    pid: 4120,
                    name: "flare".into(),
                    used_bytes: 108 << 30,
                }],
            }],
        );
        store.set_group_detail(
            "glm53f",
            "glm53f-20261118T044715Z-6014",
            FlareDetail {
                url: "http://spark-0:7777".into(),
                step_ms: Some(9.4),
                cache_hit_rate: Some(0.84),
                ..FlareDetail::default()
            },
        );
        let live = store.live();
        assert_eq!(live["nodes"]["spark-0"]["host"]["cpu_pct"], 22.5);
        assert_eq!(live["nodes"]["spark-0"]["host"]["host_power_w"], 41.0);
        assert_eq!(live["nodes"]["spark-0"]["gpus"][0]["power_w"], 88.5);
        assert_eq!(live["nodes"]["spark-0"]["gpus"][0]["pstate"], "P0");
        assert_eq!(
            live["nodes"]["spark-0"]["gpus"][0]["procs"][0]["name"],
            "flare"
        );
        // Peer node does not get local controller host/NVML data.
        assert_eq!(live["nodes"]["spark-1"]["host"], Value::Null);
        assert!(live["nodes"]["spark-1"]["gpus"][0].get("power_w").is_none());
        assert_eq!(live["groups"]["glm53f"]["detail"]["step_ms"], 9.4);
        assert_eq!(
            store.serving_launches(),
            vec![(
                "glm53f".to_owned(),
                "glm53f-20261118T044715Z-6014".to_owned()
            )]
        );
    }

    #[test]
    fn ups_power_history_records_filters_window_and_exposes_live_summary() {
        let store = Store::new();
        // Disabled / no samples -> `ups` key omitted from live and history.
        assert!(store.live().get("ups").is_none());
        assert!(store.history(300, None).get("ups").is_none());

        let live_summary = |at: u64, load_w: f64, load_pct: u8, on_battery: bool| UpsLiveSummary {
            connection_state: "ok".into(),
            status_label: if on_battery {
                "On Battery (OB)".into()
            } else {
                "On Mains (OL)".into()
            },
            model: Some("CP1500PFCLCDa".into()),
            on_battery: Some(on_battery),
            low_battery: Some(false),
            load_pct: Some(load_pct),
            realpower_nominal_w: Some(1000),
            estimated_load_w: Some(load_w),
            battery_charge: Some(100),
            last_poll_at: Some(at),
        };

        // Record points at t=100s, t=500s, t=600s, plus a stale poll (no point pushed).
        store.record_ups_sample(
            live_summary(100_000, 120.0, 12, false),
            Some(UpsPoint {
                at: 100_000,
                load_w: Some(120.0),
                load_pct: Some(12),
                battery_charge: Some(100),
                on_battery: false,
            }),
        );
        store.record_ups_sample(
            live_summary(500_000, 420.0, 42, false),
            Some(UpsPoint {
                at: 500_000,
                load_w: Some(420.0),
                load_pct: Some(42),
                battery_charge: Some(100),
                on_battery: false,
            }),
        );
        store.record_ups_sample(
            live_summary(600_000, 450.0, 45, true),
            Some(UpsPoint {
                at: 600_000,
                load_w: Some(450.0),
                load_pct: Some(45),
                battery_charge: Some(98),
                on_battery: true,
            }),
        );
        // Stale blip updates live summary status without appending a bogus point.
        let mut stale = live_summary(602_000, 450.0, 45, true);
        stale.connection_state = "stale".into();
        stale.status_label = "Reconnecting (Data Stale)".into();
        store.record_ups_sample(stale, None);

        let live = store.live();
        assert_eq!(live["ups"]["live"]["connection_state"], "stale");
        assert_eq!(live["ups"]["live"]["estimated_load_w"], 450.0);

        // 300s window from t=600s includes only t=500s and t=600s (excludes t=100s).
        let hist_5m = store.history(300, None);
        assert_eq!(hist_5m["ups"]["series"]["at"], json!([500_000, 600_000]));
        assert_eq!(hist_5m["ups"]["series"]["load_w"], json!([420.0, 450.0]));
        assert_eq!(hist_5m["ups"]["series"]["load_pct"], json!([42, 45]));
        assert_eq!(hist_5m["ups"]["series"]["on_battery"], json!([false, true]));

        // 3600s window includes all three healthy samples.
        let hist_1h = store.history(3600, None);
        assert_eq!(
            hist_1h["ups"]["series"]["at"],
            json!([100_000, 500_000, 600_000])
        );
    }

    #[test]
    fn persisted_group_models_round_trip_and_prune() {
        let dir = std::env::temp_dir().join(format!(
            "chaldea-group-models-test-{}-{}",
            std::process::id(),
            now_millis()
        ));
        std::fs::create_dir_all(&dir).unwrap();

        let store = Store::new();
        store.attach_model_registry(&dir);

        let sample = Sample {
            cluster: "spark".into(),
            at: 10_000,
            nodes: vec![crate::flare::SampleNode {
                name: "spark-0".into(),
                reachable: true,
                error: None,
                gpus: Vec::new(),
                groups: vec![SampleGroup {
                    id: "launch-1".into(),
                    name: "qwen38".into(),
                    rank: 0,
                    running: true,
                    sleeping: false,
                    sleep_level: None,
                    exit: None,
                    uptime_seconds: 12,
                    metrics_at: Some(10_000),
                    metrics: Some(Counters::default()),
                    model: Some("Qwen/Qwen3-Coder-Next".into()),
                }],
                agent: None,
            }],
        };
        store.ingest(&sample);

        let detail = FlareDetail {
            model: crate::prom::ModelMetadata {
                id: "Qwen/Qwen3-Coder-Next".into(),
                max_model_len: Some(262_144),
                modality: Some("text->text".into()),
                ..Default::default()
            },
            ..FlareDetail::default()
        };
        store.set_group_detail("qwen38", "launch-1", detail);

        // Subsequent sample without detail must NOT clobber persisted metadata.
        store.ingest(&sample);

        // Fresh Store after restart immediately recalls persisted model_id + metadata.
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(dir.join("group-models.json"))
                .unwrap()
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(mode, 0o600, "group-models.json must be mode 0600");
        }
        let restarted = Store::new();
        restarted.attach_model_registry(&dir);
        let allowed = BTreeSet::from(["qwen38".to_owned()]);
        let known = restarted.known_group_models_for(&allowed);
        let (model_id, meta) = known.get("qwen38").expect("persisted entry");
        assert_eq!(model_id, "Qwen/Qwen3-Coder-Next");
        assert_eq!(meta.as_ref().and_then(|m| m.max_model_len), Some(262_144));

        // Pruning removes both in-memory stopped history and on-disk entries.
        store.ingest(&Sample {
            cluster: "spark".into(),
            at: 11_000,
            nodes: vec![crate::flare::SampleNode {
                name: "spark-0".into(),
                reachable: true,
                error: None,
                gpus: Vec::new(),
                groups: Vec::new(),
                agent: None,
            }],
        });
        store.prune_persisted_group("qwen38");
        assert!(store.known_group_models_for(&allowed).is_empty());

        let after_prune = Store::new();
        after_prune.attach_model_registry(&dir);
        assert!(after_prune.known_group_models_for(&allowed).is_empty());

        // Corrupt group-models.json warns and starts cleanly without panicking.
        std::fs::write(dir.join("group-models.json"), "{not-valid-json").unwrap();
        let corrupt = Store::new();
        corrupt.attach_model_registry(&dir);
        assert!(corrupt.persisted_models_snapshot().is_empty());

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn persisted_group_models_records_core_id_and_loads_legacy_files_without_core() {
        let dir = std::env::temp_dir().join(format!(
            "chaldea-metrics-core-id-{}-{}",
            std::process::id(),
            now_millis()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        // 1. Legacy `group-models.json` lacking `"core"` loads cleanly with `core: None`.
        let legacy_json = json!({
            "schema_version": 1,
            "groups": {
                "legacy": {
                    "model_id": "Legacy-LLM",
                    "updated_at": 1000
                }
            }
        });
        std::fs::write(
            dir.join("group-models.json"),
            serde_json::to_string(&legacy_json).unwrap(),
        )
        .unwrap();

        let store = Store::new();
        store.attach_model_registry(&dir);
        let initial = store.persisted_models_snapshot();
        assert_eq!(initial["legacy"].model_id, "Legacy-LLM");
        assert_eq!(initial["legacy"].core, None);

        // 2. `set_saved_groups` populates `core` both for a dormant entry without `Saved::model`
        //    and for a saved group carrying both `model` and `core`.
        store.set_saved_groups(&[
            Saved {
                name: "legacy".into(),
                core: "nvidia/Legacy-LLM@gb10".into(),
                state: "stopped".into(),
                model: None,
                url: None,
                nodes: vec!["spark-0".into()],
            },
            Saved {
                name: "qwen38".into(),
                core: "nvidia/Qwen3.8-Flash-Next@gb10-tp2".into(),
                state: "running".into(),
                model: Some("Qwen3.8-Flash-Next".into()),
                url: Some("http://spark-0:7777".into()),
                nodes: vec!["spark-0".into(), "spark-1".into()],
            },
            Saved {
                name: "nocore".into(),
                core: String::new(),
                state: "stopped".into(),
                model: Some("NoCore-Model".into()),
                url: None,
                nodes: vec!["spark-0".into()],
            },
        ]);

        // 3. Subsequent `set_group_detail` enriches metadata without clobbering persisted `core`.
        store.ingest(&Sample {
            cluster: "spark".into(),
            at: 20_000,
            nodes: vec![crate::flare::SampleNode {
                name: "spark-0".into(),
                reachable: true,
                error: None,
                gpus: Vec::new(),
                groups: vec![SampleGroup {
                    id: "launch-qwen".into(),
                    name: "qwen38".into(),
                    rank: 0,
                    running: true,
                    sleeping: false,
                    sleep_level: None,
                    exit: None,
                    uptime_seconds: 5,
                    metrics_at: Some(20_000),
                    metrics: Some(Counters::default()),
                    model: Some("Qwen3.8-Flash-Next".into()),
                }],
                agent: None,
            }],
        });
        store.set_group_detail(
            "qwen38",
            "launch-qwen",
            FlareDetail {
                model: crate::prom::ModelMetadata {
                    id: "Qwen3.8-Flash-Next".into(),
                    max_model_len: Some(131_072),
                    ..Default::default()
                },
                ..FlareDetail::default()
            },
        );

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(dir.join("group-models.json"))
                .unwrap()
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(mode, 0o600, "group-models.json must be mode 0600");
        }

        // Verify `core: None` is omitted from serialized JSON (`skip_serializing_if`).
        let on_disk: Value =
            serde_json::from_str(&std::fs::read_to_string(dir.join("group-models.json")).unwrap())
                .unwrap();
        assert!(
            !on_disk["groups"]["nocore"]
                .as_object()
                .unwrap()
                .contains_key("core"),
            "core: None must be omitted from group-models.json: {on_disk}"
        );

        // 4. Fresh Store after restart recovers persisted `core` IDs and metadata intact.
        let restarted = Store::new();
        restarted.attach_model_registry(&dir);
        let reloaded = restarted.persisted_models_snapshot();
        assert_eq!(
            reloaded["legacy"].core.as_deref(),
            Some("nvidia/Legacy-LLM@gb10")
        );
        assert_eq!(
            reloaded["qwen38"].core.as_deref(),
            Some("nvidia/Qwen3.8-Flash-Next@gb10-tp2")
        );
        assert_eq!(
            reloaded["qwen38"]
                .metadata
                .as_ref()
                .and_then(|m| m.max_model_len),
            Some(131_072)
        );
        assert_eq!(reloaded["nocore"].core, None);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn direct_counter_deltas_refresh_idle_and_delayed_model_clears_stale_meta() {
        let store = Store::new();
        let mk_sample = |at: u64, launch: &str, model: Option<&str>, completed: u64| Sample {
            cluster: "spark".into(),
            at,
            nodes: vec![crate::flare::SampleNode {
                name: "spark-0".into(),
                reachable: true,
                error: None,
                gpus: Vec::new(),
                groups: vec![SampleGroup {
                    id: launch.into(),
                    name: "grp".into(),
                    rank: 0,
                    running: true,
                    sleeping: false,
                    sleep_level: None,
                    exit: None,
                    uptime_seconds: 10,
                    metrics_at: Some(at),
                    metrics: Some(Counters {
                        completed,
                        ..Counters::default()
                    }),
                    model: model.map(str::to_owned),
                }],
                agent: None,
            }],
        };

        store.ingest(&mk_sample(10_000, "l-1", Some("Model-A"), 1));
        store.set_group_detail(
            "grp",
            "l-1",
            FlareDetail {
                model: crate::prom::ModelMetadata {
                    id: "Model-A".into(),
                    max_model_len: Some(65_536),
                    ..Default::default()
                },
                ..FlareDetail::default()
            },
        );
        // Backdate idle clock to 20 minutes ago, then ingest a sample where active==0 & pending==0
        // but `completed` incremented (sub-second direct :7777 request between 1 Hz ticks).
        store.set_group_activity_age_for_test(
            "grp",
            Duration::from_secs(1800),
            Duration::from_secs(1200),
        );
        store.ingest(&mk_sample(11_000, "l-1", Some("Model-A"), 2));
        let act = store.running_groups_activity();
        assert_eq!(act.len(), 1);
        assert!(
            act[0].idle_elapsed < Duration::from_secs(5),
            "sub-second completed delta must refresh idle_elapsed, got {:?}",
            act[0].idle_elapsed
        );

        // New launch initially reports model=None, then Model-B on sample 2 -> stale Model-A meta must clear.
        store.ingest(&mk_sample(12_000, "l-2", None, 0));
        store.ingest(&mk_sample(13_000, "l-2", Some("Model-B"), 0));
        let allowed = BTreeSet::from(["grp".to_owned()]);
        let known = store.known_group_models_for(&allowed);
        assert_eq!(known.get("grp").map(|(m, _)| m.as_str()), Some("Model-B"));
        assert!(known.get("grp").and_then(|(_, m)| m.as_ref()).is_none());
    }

    #[test]
    fn last_crash_respects_24h_ttl_filter_and_auto_clears_when_serving() {
        let store = Store::new();
        let fresh_at = now_millis();
        let make_exit = |group: &str, at: u64| GroupExit {
            group: group.to_owned(),
            launch: format!("{group}-l1"),
            model: Some("Test-Model".to_owned()),
            exit: Some(137),
            likely_oom: true,
            reason: Some("SIGKILL (exit 137)".to_owned()),
            node_memory_free: BTreeMap::new(),
            at,
        };

        // Expired crash (> 24h) is automatically hidden and clear_crash returns false.
        store.record_crash(make_exit(
            "glm53f",
            fresh_at.saturating_sub(LAST_CRASH_TTL_MS + 1000),
        ));
        assert!(store.last_crash().is_none());
        assert!(!store.clear_crash(None));

        // Fresh crash is visible; mismatched group filter keeps it; matching filter clears it.
        store.record_crash(make_exit("glm53f", fresh_at));
        assert_eq!(
            store.last_crash().as_ref().map(|c| c.group.as_str()),
            Some("glm53f")
        );
        assert!(!store.clear_crash(Some("mimo26f")));
        assert!(store.last_crash().is_some());
        assert!(store.clear_crash(Some("glm53f")));
        assert!(store.last_crash().is_none());
        assert!(!store.clear_crash(None));

        // Ingesting another group serving does NOT clear glm53f's crash, while glm53f transitioning
        // to serving auto-clears it.
        store.record_crash(make_exit("glm53f", fresh_at));
        let serving_sample = |group: &str, launch: &str, at: u64| Sample {
            cluster: "sparks".into(),
            at,
            nodes: vec![crate::flare::SampleNode {
                name: "spark-0".into(),
                reachable: true,
                error: None,
                gpus: Vec::new(),
                groups: vec![SampleGroup {
                    id: launch.into(),
                    name: group.into(),
                    rank: 0,
                    running: true,
                    sleeping: false,
                    sleep_level: None,
                    exit: None,
                    uptime_seconds: 5,
                    metrics_at: Some(at),
                    metrics: Some(Counters::default()),
                    model: Some("Test-Model".into()),
                }],
                agent: None,
            }],
        };
        store.ingest(&serving_sample("mimo26f", "mimo26f-l2", fresh_at + 1000));
        assert_eq!(
            store.last_crash().as_ref().map(|c| c.group.as_str()),
            Some("glm53f")
        );

        store.ingest(&serving_sample("glm53f", "glm53f-l2", fresh_at + 2000));
        assert!(
            store.last_crash().is_none(),
            "glm53f returning to serving must auto-clear last_crash"
        );
    }

    #[test]
    fn clear_group_sleeping_suppresses_late_detail_and_awake_ingest_clears_stale_detail() {
        let store = Store::new();
        let mk_sample = |at: u64, sleeping: bool| Sample {
            cluster: "sparks".into(),
            at,
            nodes: vec![crate::flare::SampleNode {
                name: "spark-0".into(),
                reachable: true,
                error: None,
                gpus: Vec::new(),
                groups: vec![SampleGroup {
                    id: "launch-1".into(),
                    name: "sleepy".into(),
                    rank: 0,
                    running: true,
                    sleeping,
                    sleep_level: sleeping.then_some(2),
                    exit: None,
                    uptime_seconds: 30,
                    metrics_at: Some(at),
                    metrics: Some(Counters::default()),
                    model: Some("Test-Model".into()),
                }],
                agent: None,
            }],
        };

        // 1. Group starts sleeping with sleeping detail.
        store.ingest(&mk_sample(10_000, true));
        store.set_group_detail(
            "sleepy",
            "launch-1",
            FlareDetail {
                url: "http://192.0.2.10:7777".into(),
                sleeping: true,
                model: crate::prom::ModelMetadata {
                    id: "Test-Model".into(),
                    ..Default::default()
                },
                ..FlareDetail::default()
            },
        );
        assert_eq!(store.live()["groups"]["sleepy"]["sleeping"], true);
        assert!(store.active_model_endpoints()[0].sleeping);

        // 2. Wake clears sleeping; a late in-flight Prometheus scrape with `sleeping: true`
        //    arriving within 5s must be suppressed so `is_sleeping()` stays false.
        store.clear_group_sleeping("sleepy");
        assert_eq!(store.live()["groups"]["sleepy"]["sleeping"], false);
        store.set_group_detail(
            "sleepy",
            "launch-1",
            FlareDetail {
                url: "http://192.0.2.10:7777".into(),
                sleeping: true,
                model: crate::prom::ModelMetadata {
                    id: "Test-Model".into(),
                    ..Default::default()
                },
                ..FlareDetail::default()
            },
        );
        assert_eq!(store.live()["groups"]["sleepy"]["sleeping"], false);
        assert_eq!(
            store.live()["groups"]["sleepy"]["detail"]["sleeping"],
            false
        );
        assert!(!store.active_model_endpoints()[0].sleeping);

        // 3. Even when `history.sleeping` is already false and `woken_at` is not active,
        //    a stale `detail.sleeping = true` is cleared on the next awake `ingest` tick.
        let store2 = Store::new();
        store2.ingest(&mk_sample(20_000, false));
        store2.set_group_detail(
            "sleepy",
            "launch-1",
            FlareDetail {
                url: "http://192.0.2.10:7777".into(),
                sleeping: true,
                model: crate::prom::ModelMetadata {
                    id: "Test-Model".into(),
                    ..Default::default()
                },
                ..FlareDetail::default()
            },
        );
        assert_eq!(store2.live()["groups"]["sleepy"]["sleeping"], true);
        store2.ingest(&mk_sample(21_000, false));
        assert_eq!(store2.live()["groups"]["sleepy"]["sleeping"], false);
        assert_eq!(
            store2.live()["groups"]["sleepy"]["detail"]["sleeping"],
            false
        );
        assert!(!store2.active_model_endpoints()[0].sleeping);
    }

    #[test]
    fn node_agent_info_propagates_to_live_and_history_and_clears_when_unreachable() {
        let store = Store::new();
        let agent = crate::flare::NodeAgentInfo {
            cli_version: Some("0.7.11".into()),
            os: Some("linux".into()),
            arch: Some("aarch64".into()),
            instance_id: Some("inst-42".into()),
            self_update: true,
            roce_transport: true,
        };
        let online = Sample {
            cluster: "sparks".into(),
            at: 1000,
            nodes: vec![crate::flare::SampleNode {
                name: "spark-0".into(),
                reachable: true,
                error: None,
                gpus: vec![],
                groups: vec![],
                agent: Some(agent.clone()),
            }],
        };
        store.ingest(&online);
        assert_eq!(
            store.live()["nodes"]["spark-0"]["agent"]["cli_version"],
            "0.7.11"
        );
        assert_eq!(
            store.live()["nodes"]["spark-0"]["agent"]["roce_transport"],
            true
        );
        assert_eq!(
            store.history(60, None)["nodes"]["spark-0"]["agent"]["instance_id"],
            "inst-42"
        );
        assert_eq!(store.node_agents().get("spark-0"), Some(&Some(agent)));

        // Transitioning unreachable must clear stale agent metadata cleanly.
        let offline = Sample {
            cluster: "sparks".into(),
            at: 2000,
            nodes: vec![crate::flare::SampleNode {
                name: "spark-0".into(),
                reachable: false,
                error: Some("connection refused".into()),
                gpus: vec![],
                groups: vec![],
                agent: None,
            }],
        };
        store.ingest(&offline);
        assert!(
            store.live()["nodes"]["spark-0"].get("agent").is_none(),
            "unreachable node must clear stale agent metadata: {}",
            store.live()
        );
        assert!(
            store.history(60, None)["nodes"]["spark-0"]
                .get("agent")
                .is_none()
        );
        assert_eq!(store.node_agents().get("spark-0"), Some(&None));
    }

    #[test]
    fn agent_only_sync_does_not_create_free_node_and_ls_sync_clears_stale_agent() {
        let store = Store::new();
        let agent = crate::flare::NodeAgentInfo {
            cli_version: Some("0.7.11".into()),
            os: Some("linux".into()),
            arch: Some("aarch64".into()),
            instance_id: Some("inst-1".into()),
            self_update: true,
            roce_transport: false,
        };

        // Agent-only sync on a cold store must populate node_agents without fabricating a
        // placeholder reachable node or advertising an unsampled node as free.
        store.sync_node_agents(&[("spark-0".into(), Some(agent.clone()))]);
        assert_eq!(
            store.node_agents().get("spark-0"),
            Some(&Some(agent.clone()))
        );
        assert!(
            store.free_node_names().is_empty(),
            "unsampled agent-only node must never appear in free_node_names()"
        );
        assert!(
            store.node_names().is_empty(),
            "agent-only sync must not fabricate placeholder NodeHistory entries"
        );

        // `sync_node_agents_from_ls` likewise avoids fabricating free nodes and updates metadata.
        store.sync_node_agents_from_ls(&[crate::flare::LsNode {
            name: "spark-1".into(),
            reachable: true,
            error: None,
            groups: vec![],
            agent: Some(agent.clone()),
        }]);
        assert_eq!(
            store.node_agents().get("spark-1"),
            Some(&Some(agent.clone()))
        );
        assert!(store.free_node_names().is_empty());

        // When a reachable node stops reporting agent metadata (e.g. downgraded agent),
        // `sync_node_agents_from_ls` must clear the stale cached agent.
        store.sync_node_agents_from_ls(&[crate::flare::LsNode {
            name: "spark-1".into(),
            reachable: true,
            error: None,
            groups: vec![],
            agent: None,
        }]);
        assert_eq!(store.node_agents().get("spark-1"), Some(&None));

        // Once a real metrics sample with an idle GPU arrives, the node appears in free_node_names
        // and merges its cached agent telemetry onto the live snapshot.
        store.ingest(&Sample {
            cluster: "sparks".into(),
            at: 5_000,
            nodes: vec![crate::flare::SampleNode {
                name: "spark-0".into(),
                reachable: true,
                error: None,
                gpus: vec![crate::flare::Gpu {
                    index: 0,
                    name: "NVIDIA GB10".into(),
                    revision: "gb10".into(),
                    integrated: Some(true),
                    memory_total: 128 * 1024 * 1024 * 1024,
                    memory_free: 120 * 1024 * 1024 * 1024,
                    utilization: Some(0),
                    memory_utilization: Some(0),
                    temperature: Some(40),
                    clock_mhz: Some(2000),
                    group: None,
                }],
                groups: vec![],
                agent: Some(agent.clone()),
            }],
        });
        assert_eq!(store.free_node_names(), vec!["spark-0".to_owned()]);
        assert_eq!(
            store.live()["nodes"]["spark-0"]["agent"]["cli_version"],
            "0.7.11"
        );

        // `fresh_node_agents` returns recently observed entries and omits stale ones while
        // `node_agents` retains them for display.
        assert_eq!(
            store
                .fresh_node_agents(Duration::from_secs(60))
                .get("spark-0"),
            Some(&Some(agent.clone()))
        );
        store.set_node_agent_observed_at(
            "spark-0",
            Instant::now()
                .checked_sub(Duration::from_secs(120))
                .unwrap_or_else(Instant::now),
        );
        if Instant::now()
            .checked_sub(Duration::from_secs(120))
            .is_some()
        {
            assert!(
                !store
                    .fresh_node_agents(Duration::from_secs(60))
                    .contains_key("spark-0"),
                "stale node_agents entry must be excluded from fresh_node_agents"
            );
            assert_eq!(
                store.node_agents().get("spark-0"),
                Some(&Some(agent)),
                "node_agents() should still retain display telemetry"
            );
        }
    }

    #[test]
    fn cluster_hardware_ignores_unreachable_stale_gpu_and_computes_max_node_gpus() {
        let mk_gpu = |idx: u32, rev: &str| crate::flare::Gpu {
            index: idx,
            name: "NVIDIA GPU".into(),
            revision: rev.into(),
            integrated: Some(false),
            memory_total: 128 << 30,
            memory_free: 120 << 30,
            utilization: Some(0),
            memory_utilization: Some(0),
            temperature: Some(40),
            clock_mhz: Some(2000),
            group: None,
        };

        let store = Store::new();
        // Both nodes online initially: spark-0 (gb10, 1 GPU) and spark-1 (gb202, 4 GPUs).
        store.ingest(&Sample {
            cluster: "sparks".into(),
            at: 1000,
            nodes: vec![
                crate::flare::SampleNode {
                    name: "spark-0".into(),
                    reachable: true,
                    error: None,
                    gpus: vec![mk_gpu(0, "gb10")],
                    groups: vec![],
                    agent: None,
                },
                crate::flare::SampleNode {
                    name: "spark-1".into(),
                    reachable: true,
                    error: None,
                    gpus: (0..4).map(|i| mk_gpu(i, "gb202")).collect(),
                    groups: vec![],
                    agent: None,
                },
            ],
        });
        let hw_both = store.cluster_hardware();
        assert_eq!(hw_both.gpus, 5);
        assert_eq!(hw_both.reachable_gpu_nodes, 2);
        assert_eq!(hw_both.max_node_gpus, 4);

        // spark-0 goes offline while retaining historical GPU reading: platform MUST come from
        // reachable spark-1 (`gb202`), never offline spark-0 (`gb10`).
        store.ingest(&Sample {
            cluster: "sparks".into(),
            at: 2000,
            nodes: vec![
                crate::flare::SampleNode {
                    name: "spark-0".into(),
                    reachable: false,
                    error: Some("connection refused".into()),
                    gpus: vec![],
                    groups: vec![],
                    agent: None,
                },
                crate::flare::SampleNode {
                    name: "spark-1".into(),
                    reachable: true,
                    error: None,
                    gpus: (0..4).map(|i| mk_gpu(i, "gb202")).collect(),
                    groups: vec![],
                    agent: None,
                },
            ],
        });
        let hw_one = store.cluster_hardware();
        assert_eq!(hw_one.platform.as_deref(), Some("gb202"));
        assert_eq!(hw_one.gpus, 4);
        assert_eq!(hw_one.reachable_gpu_nodes, 1);
        assert_eq!(hw_one.max_node_gpus, 4);

        // When all GPU nodes go offline, platform must be None and gpus/max_node_gpus == 0.
        store.ingest(&Sample {
            cluster: "sparks".into(),
            at: 3000,
            nodes: vec![
                crate::flare::SampleNode {
                    name: "spark-0".into(),
                    reachable: false,
                    error: Some("offline".into()),
                    gpus: vec![],
                    groups: vec![],
                    agent: None,
                },
                crate::flare::SampleNode {
                    name: "spark-1".into(),
                    reachable: false,
                    error: Some("offline".into()),
                    gpus: vec![],
                    groups: vec![],
                    agent: None,
                },
            ],
        });
        let hw_none = store.cluster_hardware();
        assert_eq!(hw_none.platform, None);
        assert_eq!(hw_none.gpus, 0);
        assert_eq!(hw_none.reachable_gpu_nodes, 0);
        assert_eq!(hw_none.max_node_gpus, 0);
    }

    #[test]
    fn ls_sync_preserves_fresh_wire_agent_and_unreachable_node_hides_agent_in_live() {
        let store = Store::new();
        let wire_agent = crate::flare::NodeAgentInfo {
            cli_version: Some("0.8.0".into()),
            os: Some("linux".into()),
            arch: Some("aarch64".into()),
            instance_id: Some("wire-inst".into()),
            self_update: true,
            roce_transport: true,
        };
        store.ingest(&Sample {
            cluster: "sparks".into(),
            at: 1000,
            nodes: vec![crate::flare::SampleNode {
                name: "spark-0".into(),
                reachable: true,
                error: None,
                gpus: vec![],
                groups: vec![],
                agent: Some(wire_agent.clone()),
            }],
        });

        // A reachable `flare orbit ls` entry without `agent` must NOT wipe a fresh (<10s) wire agent.
        store.sync_node_agents_from_ls(&[crate::flare::LsNode {
            name: "spark-0".into(),
            reachable: true,
            error: None,
            groups: vec![],
            agent: None,
        }]);
        assert_eq!(
            store.node_agents().get("spark-0"),
            Some(&Some(wire_agent.clone())),
            "reachable ls without agent must preserve fresh wire agent"
        );

        // An unreachable `ls` entry DOES clear it.
        store.sync_node_agents_from_ls(&[crate::flare::LsNode {
            name: "spark-0".into(),
            reachable: false,
            error: Some("offline".into()),
            groups: vec![],
            agent: None,
        }]);
        assert_eq!(store.node_agents().get("spark-0"), Some(&None));

        // Even if a side-map agent entry exists while NodeHistory.reachable == false, `live()`
        // must omit `"agent"`.
        store.ingest(&Sample {
            cluster: "sparks".into(),
            at: 2000,
            nodes: vec![crate::flare::SampleNode {
                name: "spark-0".into(),
                reachable: false,
                error: Some("offline".into()),
                gpus: vec![],
                groups: vec![],
                agent: None,
            }],
        });
        store.sync_node_agents(&[("spark-0".into(), Some(wire_agent))]);
        assert!(
            store.live()["nodes"]["spark-0"].get("agent").is_none(),
            "unreachable node must never emit agent in live(): {}",
            store.live()
        );
    }

    #[test]
    fn free_node_names_checks_raw_launch_occupancy_and_sample_freshness() {
        let mk_gpu = |launch: Option<&str>| crate::flare::Gpu {
            index: 0,
            name: "NVIDIA GB10".into(),
            revision: "gb10".into(),
            integrated: Some(true),
            memory_total: 128 << 30,
            memory_free: 120 << 30,
            utilization: Some(0),
            memory_utilization: Some(0),
            temperature: Some(40),
            clock_mhz: Some(2000),
            group: launch.map(str::to_owned),
        };

        let store = Store::new();
        // GPU holds an unmapped launch ID (absent from `groups` so derived `group` is None),
        // while spark-1 is truly idle.
        store.ingest(&Sample {
            cluster: "sparks".into(),
            at: 1000,
            nodes: vec![
                crate::flare::SampleNode {
                    name: "spark-0".into(),
                    reachable: true,
                    error: None,
                    gpus: vec![mk_gpu(Some("orphan-launch-99"))],
                    groups: vec![],
                    agent: None,
                },
                crate::flare::SampleNode {
                    name: "spark-1".into(),
                    reachable: true,
                    error: None,
                    gpus: vec![mk_gpu(None)],
                    groups: vec![],
                    agent: None,
                },
            ],
        });
        assert_eq!(
            store.free_node_names(),
            vec!["spark-1".to_owned()],
            "node with non-empty raw gpu.launch must not be advertised as free"
        );

        // Once the metrics stream becomes stale (>= STALE) or absent, no node is advertised free.
        if let Some(stale) = Instant::now().checked_sub(STALE + Duration::from_secs(1)) {
            store.set_received_at(Some(stale));
            assert!(
                store.free_node_names().is_empty(),
                "stale metrics store must return no free nodes"
            );
        }
        store.set_received_at(None);
        assert!(store.free_node_names().is_empty());
    }

    #[test]
    fn c1_generation_peak_tracks_single_stream_and_ignores_batched_drain_tails() {
        let mk_sample =
            |at: u64, gen_toks: u64, active: u64, pending: u64, completed: u64| Sample {
                cluster: "sparks".into(),
                at,
                nodes: vec![crate::flare::SampleNode {
                    name: "spark-0".into(),
                    reachable: true,
                    error: None,
                    gpus: vec![],
                    groups: vec![crate::flare::SampleGroup {
                        id: "ds41f-1".into(),
                        name: "ds41f".into(),
                        rank: 0,
                        running: true,
                        sleeping: false,
                        sleep_level: None,
                        exit: None,
                        uptime_seconds: at / 1000,
                        metrics_at: Some(at),
                        metrics: Some(Counters {
                            generated_tokens: gen_toks,
                            active,
                            pending,
                            completed,
                            ..Counters::default()
                        }),
                        model: Some("deepseek-v4".into()),
                    }],
                    agent: None,
                }],
            };

        let store = Store::new();
        // t=1s..3s: pure c=1 request generating 70 tok/s.
        store.ingest(&mk_sample(1000, 0, 1, 0, 0));
        store.ingest(&mk_sample(2000, 70, 1, 0, 0));
        store.ingest(&mk_sample(3000, 140, 1, 0, 0));

        // t=4s..5s: c=4 batched burst generating 240 tok/s, then 3 streams finish at t=6s
        // leaving active=1 while the 2-second rate window still spans the batched burst.
        store.ingest(&mk_sample(4000, 380, 4, 0, 0));
        store.ingest(&mk_sample(5000, 620, 4, 0, 0));
        store.ingest(&mk_sample(6000, 730, 1, 0, 3));

        let live = store.history(60, None);
        let peaks = &live["groups"]["ds41f"]["peaks"];
        let total_peak = peaks["generation_tps"]["value"].as_f64().unwrap();
        let c1_peak = peaks["c1_generation_tps"]["value"].as_f64().unwrap();
        assert!(
            (total_peak - 240.0).abs() < 0.01,
            "expected total peak 240.0 tok/s, got {total_peak}"
        );
        assert!(
            (c1_peak - 70.0).abs() < 0.01,
            "batched drain tail must not contaminate c=1 peak (expected 70.0, got {c1_peak})"
        );

        // Once the batched samples age out of the 2s rate window (t=7s..8s) at steady c=1 75 tok/s,
        // c1_generation_tps advances to 75.0 while total remains 240.0.
        store.ingest(&mk_sample(7000, 805, 1, 0, 3));
        store.ingest(&mk_sample(8000, 880, 1, 0, 3));
        let live2 = store.history(60, None);
        let peaks2 = &live2["groups"]["ds41f"]["peaks"];
        assert!(
            (peaks2["c1_generation_tps"]["value"].as_f64().unwrap() - 75.0).abs() < 0.01,
            "steady post-burst c=1 window should update c1 peak to 75.0"
        );
        assert!((peaks2["generation_tps"]["value"].as_f64().unwrap() - 240.0).abs() < 0.01);
    }
}
