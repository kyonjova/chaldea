//! Client-side view models for `chaldea top` parsed from Uplink's JSON API and SSE streams.

use std::collections::{BTreeMap, HashMap, VecDeque};

use serde::Deserialize;
use serde_json::Value;

use crate::metrics::UpsLiveSummary;
use crate::nvml::{GpuProcess, short_gpu_name};
use crate::prom::{FlareDetail, ModelMetadata, MtpDepthStat};
use crate::services::ServiceStatus;
use crate::sys::HostSample;

/// Sparkline ring-buffer capacity (columns). Sized at 512 so ultrawide terminals (200-500 cols)
/// fill both per-node `HIST` and full-width `TOK/S` sparklines edge-to-edge without stopping early.
pub const WAVE_HISTORY: usize = 512;

#[derive(Clone, Debug, Default)]
pub struct ClusterState {
    pub cluster: String,
    pub connected: bool,
    pub connection_error: Option<String>,
    pub nodes: Vec<NodeView>,
    pub groups: BTreeMap<String, LiveGroupView>,
    pub saved_groups: Vec<SavedGroupView>,
    pub operation: Option<OperationView>,
    pub last_crash: Option<CrashView>,
    pub benchmark_available: bool,
    pub benchmark: Option<BenchmarkView>,
    pub comfy: Option<ComfyView>,
    pub services: Vec<ServiceStatus>,
    /// Live UPS wall-power / battery summary when `[ups]` is enabled on Uplink.
    pub ups: Option<UpsLiveSummary>,
    /// Keyed by `(node_name, gpu_index)`.
    pub gpu_util_hist: HashMap<(String, u32), VecDeque<f32>>,
    /// Keyed by group name.
    pub decode_hist: HashMap<String, VecDeque<f64>>,
    pub disk_free: HashMap<String, u64>,
    pub group_urls: HashMap<String, String>,
    /// Name of the selected group in `active_groups()` for the Flare Engine panel when multiple
    /// groups run at once (keyed by name so adding/removing another group never jumps focus).
    pub selected_group: Option<String>,
}

#[derive(Clone, Debug, Default)]
pub struct NodeView {
    pub name: String,
    pub reachable: bool,
    pub error: Option<String>,
    pub memory_kind: String,
    pub memory_total: Option<u64>,
    pub memory_free: Option<u64>,
    pub disk_free: Option<u64>,
    pub host: Option<HostSample>,
    pub gpus: Vec<GpuView>,
}

#[derive(Clone, Debug, Default, Deserialize)]
pub struct GpuView {
    #[serde(default)]
    pub index: u32,
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub memory_total: u64,
    #[serde(default)]
    pub memory_free: u64,
    #[serde(default)]
    pub utilization: Option<u32>,
    #[serde(default)]
    pub memory_utilization: Option<u32>,
    #[serde(default)]
    pub temperature: Option<u32>,
    #[serde(default)]
    pub clock_mhz: Option<u32>,
    #[serde(default)]
    pub group: Option<String>,
    #[serde(default)]
    pub sm_max_mhz: Option<u32>,
    #[serde(default)]
    pub mem_clk_mhz: Option<u32>,
    #[serde(default)]
    pub mem_max_mhz: Option<u32>,
    #[serde(default)]
    pub pstate: Option<String>,
    #[serde(default)]
    pub fan_pct: Option<u32>,
    #[serde(default)]
    pub pcie_tx_kbs: Option<u32>,
    #[serde(default)]
    pub pcie_rx_kbs: Option<u32>,
    #[serde(default)]
    pub throttle: Vec<String>,
    #[serde(default)]
    pub procs: Vec<GpuProcess>,
}

impl GpuView {
    pub fn short_name(&self) -> String {
        short_gpu_name(&self.name, self.index)
    }
}

#[derive(Clone, Debug, Default, Deserialize)]
pub struct RankView {
    pub node: String,
    pub rank: u32,
}

#[derive(Clone, Debug, Default, Deserialize)]
pub struct GroupPointView {
    #[serde(default)]
    pub prefill_tps: f64,
    #[serde(default)]
    pub generation_tps: f64,
    #[serde(default)]
    pub verify_per_second: f64,
    #[serde(default)]
    pub reused_tps: f64,
    #[serde(default)]
    pub acceptance: Option<f64>,
    #[serde(default)]
    pub mean_toks_per_step: Option<f64>,
    #[serde(default)]
    pub accept_rate: Option<f64>,
    #[serde(default)]
    pub depth: Option<f64>,
    #[serde(default)]
    pub active: u64,
    #[serde(default)]
    pub pending: u64,
    #[serde(default)]
    pub completed: u64,
    #[serde(default)]
    pub failed: u64,
    #[serde(default)]
    pub kv_total_tokens: u64,
    #[serde(default)]
    pub kv_free_tokens: u64,
    #[serde(default)]
    pub kv_cached_tokens: u64,
    #[serde(default)]
    pub first_response_median_seconds: Option<f64>,
}

#[derive(Clone, Copy, Debug, Default, Deserialize)]
pub struct PeakView {
    pub value: f64,
}

#[derive(Clone, Copy, Debug, Default, Deserialize)]
pub struct PeaksView {
    pub prefill_tps: Option<PeakView>,
    pub generation_tps: Option<PeakView>,
}

#[derive(Clone, Debug, Default, Deserialize)]
pub struct LiveGroupView {
    #[serde(default)]
    pub launch: String,
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default)]
    pub running: bool,
    #[serde(default)]
    pub serving: bool,
    #[serde(default)]
    pub sleeping: bool,
    #[serde(default)]
    pub sleep_level: Option<u8>,
    #[serde(default)]
    pub uptime_seconds: u64,
    #[serde(default)]
    pub ranks: Vec<RankView>,
    #[serde(default)]
    pub latest: Option<GroupPointView>,
    #[serde(default)]
    pub peaks: PeaksView,
    #[serde(default)]
    pub detail: Option<FlareDetail>,
}

#[derive(Clone, Debug, Default, Deserialize)]
pub struct SavedLaunchView {
    pub id: String,
    #[serde(default)]
    pub serving: bool,
    #[serde(default)]
    pub active: Option<u64>,
    #[serde(default)]
    pub pending: Option<u64>,
}

#[derive(Clone, Debug, Default, Deserialize)]
pub struct SavedGroupView {
    pub name: String,
    #[serde(default)]
    pub state: String,
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default)]
    pub url: Option<String>,
    #[serde(default)]
    pub core: Option<String>,
    #[serde(default)]
    pub nodes: Vec<String>,
    #[serde(default)]
    pub command: Option<String>,
    #[serde(default)]
    pub launch: Option<SavedLaunchView>,
}

#[derive(Clone, Debug, Default, Deserialize)]
pub struct OperationView {
    pub kind: String,
    pub group: String,
    pub state: String,
    pub phase: String,
    #[serde(default)]
    pub launch: Option<String>,
    #[serde(default)]
    pub error: Option<String>,
    #[serde(default)]
    pub log: Vec<String>,
}

#[derive(Clone, Debug, Default, Deserialize)]
pub struct CrashView {
    pub group: String,
    #[serde(default)]
    pub exit: Option<i32>,
    #[serde(default)]
    pub likely_oom: bool,
    #[serde(default)]
    pub reason: Option<String>,
}

#[derive(Clone, Debug, Default, Deserialize)]
pub struct ComfyView {
    pub state: String,
    #[serde(default)]
    pub running: u64,
    #[serde(default)]
    pub pending: u64,
    #[serde(default)]
    pub busy: bool,
}

#[derive(Clone, Debug, Default, Deserialize)]
pub struct BenchmarkParsedView {
    #[serde(default)]
    pub headline: Vec<String>,
    #[serde(default)]
    pub timings: Option<crate::bench::ParsedTimings>,
}

#[derive(Clone, Debug, Default, Deserialize)]
pub struct BenchmarkView {
    pub state: String,
    pub group: String,
    pub profile: String,
    #[serde(default)]
    pub suites: Vec<String>,
    #[serde(default)]
    pub error: Option<String>,
    #[serde(default)]
    pub log: Vec<String>,
    #[serde(default)]
    pub parsed: Option<BenchmarkParsedView>,
    #[serde(default)]
    pub discord_card: Option<String>,
}

/// Interactive overlay mode.
#[derive(Clone, Debug)]
pub struct LogsPane {
    pub stream_id: u64,
    pub group: String,
    pub launch: Option<String>,
    pub lines: Vec<String>,
    pub scroll: usize,
    pub follow: bool,
    pub wrap: bool,
    pub ended: bool,
}

#[derive(Clone, Debug)]
pub enum Modal {
    Models {
        selected: usize,
    },
    ModelInfo {
        selected: usize,
    },
    Services {
        node_tab: usize,
        selected: usize,
    },
    Benchmark {
        scroll: usize,
    },
    Help,
    Themes {
        selected: usize,
        original: String,
    },
    Confirm {
        action: ConfirmAction,
        title: String,
        message: String,
        danger: bool,
        can_drain: bool,
    },
}

#[derive(Clone, Debug)]
pub enum ConfirmAction {
    Switch { to: String, force: bool },
    Stop { group: String, force: bool },
    ServiceStop { id: String, force: bool },
}

impl ClusterState {
    /// Group auxiliary services by node in cluster-node order, appending any extra node names
    /// referenced by services not currently in `self.nodes`.
    pub fn service_node_groups(&self) -> Vec<(String, Vec<&ServiceStatus>)> {
        let mut order: Vec<String> = self.nodes.iter().map(|n| n.name.clone()).collect();
        for s in &self.services {
            if !s.node.is_empty() && !order.iter().any(|n| n == &s.node) {
                order.push(s.node.clone());
            }
        }
        if order.is_empty() && !self.services.is_empty() {
            order.push("local".to_owned());
        }
        order
            .into_iter()
            .map(|node_name| {
                let svcs: Vec<&ServiceStatus> = self
                    .services
                    .iter()
                    .filter(|s| s.node == node_name || (s.node.is_empty() && node_name == "local"))
                    .collect();
                (node_name, svcs)
            })
            .collect()
    }
    /// Hydrate sparkline history buffers from a `/api/metrics?window=N` response (`series`),
    /// then apply the latest snapshot so `HIST` and `TOK/S` fill edge-to-edge immediately on open.
    pub fn apply_history(&mut self, value: &Value) {
        if let Some(nodes_obj) = value.get("nodes").and_then(Value::as_object) {
            for (name, v) in nodes_obj {
                let Some(utils) = v
                    .get("series")
                    .and_then(|s| s.get("utilization"))
                    .and_then(Value::as_array)
                else {
                    continue;
                };
                let gpus: Vec<u32> = v
                    .get("gpus")
                    .and_then(Value::as_array)
                    .map(|arr| {
                        arr.iter()
                            .filter_map(|g| g.get("index").and_then(Value::as_u64))
                            .map(|i| i as u32)
                            .collect()
                    })
                    .unwrap_or_default();
                let indices = if gpus.is_empty() { vec![0u32] } else { gpus };
                let skip = utils.len().saturating_sub(WAVE_HISTORY);
                for idx in indices {
                    let hist = self
                        .gpu_util_hist
                        .entry((name.clone(), idx))
                        .or_insert_with(|| VecDeque::with_capacity(WAVE_HISTORY));
                    if hist.is_empty() {
                        for pt in &utils[skip..] {
                            if let Some(u) = pt.as_f64() {
                                if hist.len() >= WAVE_HISTORY {
                                    hist.pop_front();
                                }
                                hist.push_back(u as f32);
                            }
                        }
                    }
                }
            }
        }
        if let Some(groups_obj) = value.get("groups").and_then(Value::as_object) {
            for (name, v) in groups_obj {
                let Some(tps_arr) = v
                    .get("series")
                    .and_then(|s| s.get("generation_tps"))
                    .and_then(Value::as_array)
                else {
                    continue;
                };
                let skip = tps_arr.len().saturating_sub(WAVE_HISTORY);
                let hist = self
                    .decode_hist
                    .entry(name.clone())
                    .or_insert_with(|| VecDeque::with_capacity(WAVE_HISTORY));
                if hist.is_empty() {
                    for pt in &tps_arr[skip..] {
                        if let Some(tps) = pt.as_f64() {
                            if hist.len() >= WAVE_HISTORY {
                                hist.pop_front();
                            }
                            hist.push_back(tps);
                        }
                    }
                }
            }
        }
        self.apply_live(value);
    }

    /// Merge a live sample payload (from `/api/metrics/stream` or `/api/metrics`).
    pub fn apply_live(&mut self, value: &Value) {
        if let Some(cluster) = value.get("cluster").and_then(Value::as_str)
            && !cluster.is_empty()
        {
            self.cluster = cluster.to_owned();
        }
        self.connected = true;
        self.connection_error = None;
        if let Some(c) = value.get("comfy") {
            self.comfy = serde_json::from_value::<ComfyView>(c.clone()).ok();
        }
        if let Some(svcs) = value
            .get("services")
            .and_then(|s| serde_json::from_value::<Vec<ServiceStatus>>(s.clone()).ok())
        {
            self.services = svcs;
        }
        if let Some(live_val) = value.get("ups").and_then(|u| u.get("live"))
            && let Ok(ups) = serde_json::from_value::<UpsLiveSummary>(live_val.clone())
        {
            self.ups = Some(ups);
        }

        if let Some(nodes_obj) = value.get("nodes").and_then(Value::as_object) {
            let mut nodes = Vec::with_capacity(nodes_obj.len());
            for (name, v) in nodes_obj {
                let gpus: Vec<GpuView> = v
                    .get("gpus")
                    .and_then(|g| serde_json::from_value(g.clone()).ok())
                    .unwrap_or_default();
                for g in &gpus {
                    let hist = self
                        .gpu_util_hist
                        .entry((name.clone(), g.index))
                        .or_insert_with(|| VecDeque::with_capacity(WAVE_HISTORY));
                    if hist.len() >= WAVE_HISTORY {
                        hist.pop_front();
                    }
                    hist.push_back(g.utilization.unwrap_or(0) as f32);
                }
                let host = v
                    .get("host")
                    .and_then(|h| serde_json::from_value::<HostSample>(h.clone()).ok());
                nodes.push(NodeView {
                    name: name.clone(),
                    reachable: v.get("reachable").and_then(Value::as_bool).unwrap_or(false),
                    error: v.get("error").and_then(Value::as_str).map(str::to_owned),
                    memory_kind: v
                        .get("memory_kind")
                        .and_then(Value::as_str)
                        .unwrap_or("device")
                        .to_owned(),
                    memory_total: v.get("memory_total").and_then(Value::as_u64),
                    memory_free: v.get("memory_free").and_then(Value::as_u64),
                    disk_free: self.disk_free.get(name).copied(),
                    host,
                    gpus,
                });
            }
            nodes.sort_by(|a, b| a.name.cmp(&b.name));
            self.nodes = nodes;
        }

        if let Some(groups_obj) = value.get("groups").and_then(Value::as_object) {
            let prev_launches: HashMap<String, String> = self
                .groups
                .iter()
                .map(|(k, g)| (k.clone(), g.launch.clone()))
                .collect();
            self.groups.clear();
            for (name, v) in groups_obj {
                if let Ok(group) = serde_json::from_value::<LiveGroupView>(v.clone()) {
                    if prev_launches
                        .get(name)
                        .is_some_and(|prev| prev != &group.launch)
                    {
                        self.decode_hist.remove(name);
                    }
                    if group.running
                        && let Some(latest) = &group.latest
                    {
                        let hist = self
                            .decode_hist
                            .entry(name.clone())
                            .or_insert_with(|| VecDeque::with_capacity(WAVE_HISTORY));
                        if hist.len() >= WAVE_HISTORY {
                            hist.pop_front();
                        }
                        hist.push_back(latest.generation_tps);
                    }
                    self.groups.insert(name.clone(), group);
                }
            }
        }
    }

    /// Merge `/api/cluster` response (provides per-node `disk_free`, `services`, and fallback node state).
    pub fn apply_cluster(&mut self, value: &Value) {
        if let Some(svcs) = value
            .get("services")
            .and_then(|s| serde_json::from_value::<Vec<ServiceStatus>>(s.clone()).ok())
        {
            self.services = svcs;
        }
        if let Some(nodes) = value.get("nodes").and_then(Value::as_array) {
            for node in nodes {
                if let (Some(name), Some(free)) = (
                    node.get("name").and_then(Value::as_str),
                    node.get("disk_free").and_then(Value::as_u64),
                ) {
                    self.disk_free.insert(name.to_owned(), free);
                    if let Some(existing) = self.nodes.iter_mut().find(|n| n.name == name) {
                        existing.disk_free = Some(free);
                    }
                }
            }
        }
    }

    /// Merge `/api/groups` response (saved definitions, URLs, and current operation).
    pub fn apply_groups(&mut self, value: &Value) {
        if let Some(cluster) = value.get("cluster").and_then(Value::as_str)
            && !cluster.is_empty()
        {
            self.cluster = cluster.to_owned();
        }
        if let Some(groups) = value
            .get("groups")
            .and_then(|g| serde_json::from_value::<Vec<SavedGroupView>>(g.clone()).ok())
        {
            self.group_urls.clear();
            for g in &groups {
                if let Some(url) = &g.url {
                    self.group_urls.insert(g.name.clone(), url.clone());
                }
            }
            self.saved_groups = groups;
        }
        if let Some(op_val) = value.get("operation") {
            self.operation = serde_json::from_value::<OperationView>(op_val.clone()).ok();
        }
        if let Some(crash_val) = value.get("last_crash") {
            self.last_crash = serde_json::from_value::<CrashView>(crash_val.clone()).ok();
        }
    }

    /// Merge `/api/benchmark` response.
    pub fn apply_benchmark(&mut self, value: &Value) {
        self.benchmark_available = value
            .get("available")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        self.benchmark = value
            .get("current")
            .and_then(|c| serde_json::from_value::<BenchmarkView>(c.clone()).ok());
    }

    /// Merge `/api/operation` response.
    pub fn apply_operation(&mut self, value: &Value) {
        if let Some(op_val) = value.get("operation") {
            self.operation = serde_json::from_value::<OperationView>(op_val.clone()).ok();
        }
    }

    /// All currently active groups (serving first, then loading/running).
    pub fn active_groups(&self) -> Vec<(&str, &LiveGroupView)> {
        let mut out: Vec<(&str, &LiveGroupView)> = self
            .groups
            .iter()
            .filter(|(_, g)| g.running && g.serving)
            .map(|(name, g)| (name.as_str(), g))
            .collect();
        for (name, g) in &self.groups {
            if g.running && !g.serving {
                out.push((name.as_str(), g));
            }
        }
        out
    }

    pub fn select_next_group(&mut self) {
        let active: Vec<String> = self
            .active_groups()
            .into_iter()
            .map(|(n, _)| n.to_owned())
            .collect();
        if active.len() > 1 {
            let cur = self
                .selected_group
                .as_deref()
                .and_then(|sel| active.iter().position(|n| n == sel))
                .unwrap_or(0);
            self.selected_group = Some(active[(cur + 1) % active.len()].clone());
        }
    }

    pub fn select_prev_group(&mut self) {
        let active: Vec<String> = self
            .active_groups()
            .into_iter()
            .map(|(n, _)| n.to_owned())
            .collect();
        if active.len() > 1 {
            let cur = self
                .selected_group
                .as_deref()
                .and_then(|sel| active.iter().position(|n| n == sel))
                .unwrap_or(0);
            self.selected_group = Some(active[(cur + active.len() - 1) % active.len()].clone());
        }
    }

    /// Primary active group to feature in the Flare panel (respects `selected_group` by name when
    /// multiple groups run simultaneously).
    pub fn featured_group(&self) -> Option<(&str, &LiveGroupView)> {
        let active = self.active_groups();
        if active.is_empty() {
            return None;
        }
        if let Some(sel) = self.selected_group.as_deref()
            && let Some(&found) = active.iter().find(|(n, _)| *n == sel)
        {
            return Some(found);
        }
        Some(active[0])
    }

    pub fn reset_history(&mut self) {
        self.gpu_util_hist.clear();
        self.decode_hist.clear();
    }
}

/// Build a synthetic 2-node Spark GB10 + GLM-5.3-Flash state for `chaldea top --demo`.
pub fn demo_state() -> ClusterState {
    let gib: u64 = 1024 * 1024 * 1024;
    let mut state = ClusterState {
        cluster: "sparks".into(),
        connected: true,
        connection_error: None,
        nodes: vec![
            NodeView {
                name: "spark-0".into(),
                reachable: true,
                error: None,
                memory_kind: "unified".into(),
                memory_total: Some(122 * gib),
                memory_free: Some(11 * gib),
                disk_free: Some(1_395_673_260_032),
                host: Some(HostSample {
                    cpu_pct: 14.2,
                    mem_used_bytes: 111 * gib,
                    mem_total_bytes: 122 * gib,
                    cpu_temp_c: Some(54.0),
                    host_power_w: Some(42.0),
                    net_rx_bps: Some(18.5 * 1024.0 * 1024.0),
                    net_tx_bps: Some(6.2 * 1024.0 * 1024.0),
                    rdma_rx_bps: Some(4.2 * 1024.0 * 1024.0 * 1024.0),
                    rdma_tx_bps: Some(4.1 * 1024.0 * 1024.0 * 1024.0),
                    disk_read_bps: Some(320.0 * 1024.0 * 1024.0),
                    disk_write_bps: Some(12.0 * 1024.0 * 1024.0),
                    rdma_links: Vec::new(),
                }),
                gpus: vec![GpuView {
                    index: 0,
                    name: "NVIDIA GB10".into(),
                    memory_total: 122 * gib,
                    memory_free: 11 * gib,
                    utilization: Some(94),
                    memory_utilization: Some(86),
                    temperature: Some(61),
                    clock_mhz: Some(2340),
                    group: Some("glm53f".into()),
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
                        used_bytes: 108 * gib,
                    }],
                }],
            },
            NodeView {
                name: "spark-1".into(),
                reachable: true,
                error: None,
                memory_kind: "unified".into(),
                memory_total: Some(122 * gib),
                memory_free: Some(13 * gib),
                disk_free: Some(1_412_000_000_000),
                host: None,
                gpus: vec![GpuView {
                    index: 0,
                    name: "NVIDIA GB10".into(),
                    memory_total: 122 * gib,
                    memory_free: 13 * gib,
                    utilization: Some(91),
                    memory_utilization: Some(82),
                    temperature: Some(58),
                    clock_mhz: Some(2327),
                    group: Some("glm53f".into()),
                    ..GpuView::default()
                }],
            },
        ],
        groups: BTreeMap::new(),
        saved_groups: vec![
            SavedGroupView {
                name: "mimo26f".into(),
                state: "stopped".into(),
                model: Some("MiMo-V2.6-Flash-RL".into()),
                url: Some("http://192.0.2.11:7777".into()),
                nodes: vec!["spark-0".into(), "spark-1".into()],
                launch: None,
                ..SavedGroupView::default()
            },
            SavedGroupView {
                name: "dsv4f".into(),
                state: "stopped".into(),
                model: Some("DeepSeek-V4-Flash-Vision".into()),
                url: Some("http://192.0.2.11:7777".into()),
                nodes: vec!["spark-0".into(), "spark-1".into()],
                launch: None,
                ..SavedGroupView::default()
            },
            SavedGroupView {
                name: "glm53f".into(),
                state: "running".into(),
                model: Some("GLM-5.3-Flash".into()),
                url: Some("http://192.0.2.11:7777".into()),
                nodes: vec!["spark-0".into(), "spark-1".into()],
                launch: Some(SavedLaunchView {
                    id: "glm53f-20261203T220000Z-6014".into(),
                    serving: true,
                    active: Some(2),
                    pending: Some(0),
                }),
                ..SavedGroupView::default()
            },
        ],
        operation: None,
        last_crash: None,
        benchmark_available: true,
        benchmark: None,
        comfy: None,
        services: Vec::new(),
        ups: Some(UpsLiveSummary {
            connection_state: "ok".into(),
            status_label: "On Mains (OL)".into(),
            model: Some("CP1500PFCLCDa".into()),
            on_battery: Some(false),
            low_battery: Some(false),
            load_pct: Some(42),
            realpower_nominal_w: Some(1000),
            estimated_load_w: Some(420.0),
            battery_charge: Some(100),
            last_poll_at: Some(1_764_800_000_000),
        }),
        gpu_util_hist: HashMap::new(),
        decode_hist: HashMap::new(),
        disk_free: HashMap::new(),
        group_urls: HashMap::from([("glm53f".into(), "http://192.0.2.11:7777".into())]),
        selected_group: None,
    };

    state.groups.insert(
        "glm53f".into(),
        LiveGroupView {
            launch: "glm53f-20261203T220000Z-6014".into(),
            model: Some("GLM-5.3-Flash".into()),
            running: true,
            serving: true,
            sleeping: false,
            sleep_level: None,
            uptime_seconds: 15_420,
            ranks: vec![
                RankView {
                    node: "spark-0".into(),
                    rank: 0,
                },
                RankView {
                    node: "spark-1".into(),
                    rank: 1,
                },
            ],
            latest: Some(GroupPointView {
                prefill_tps: 3578.6,
                generation_tps: 78.4,
                verify_per_second: 31.6,
                reused_tps: 1240.0,
                acceptance: Some(1.48),
                mean_toks_per_step: Some(2.48),
                accept_rate: Some(0.716),
                depth: Some(2.06),
                active: 2,
                pending: 0,
                completed: 64,
                failed: 0,
                kv_total_tokens: 1_524_992,
                kv_free_tokens: 49_152,
                kv_cached_tokens: 329_216,
                first_response_median_seconds: Some(0.184),
            }),
            peaks: PeaksView {
                prefill_tps: Some(PeakView { value: 4120.0 }),
                generation_tps: Some(PeakView { value: 89.2 }),
            },
            detail: Some(FlareDetail {
                url: "http://spark-0:7777".into(),
                model: ModelMetadata {
                    id: "GLM-5.3-Flash".into(),
                    max_model_len: Some(262_144),
                    max_concurrency: Some(8),
                    prefill_chunk_size: Some(4096),
                    ..ModelMetadata::default()
                },
                max_concurrency: Some(8),
                cancelled: 0,
                tps_1m: 71.2,
                step_ms: Some(11.6),
                cache_hit_rate: Some(0.84),
                checkpoints: 12,
                host_cache_mem_bytes: 0,
                host_cache_disk_bytes: 0,
                host_cache_in_bps: 0.0,
                host_cache_out_bps: 0.0,
                sleeping: false,
                request_kv_pages: None,
                request_kv_tokens: None,
                reserved_kv_pages: None,
                kv_cache_usage_ratio: None,
                cached_kv_pages_pinned: None,
                cached_kv_pages_idle: None,
                process_resident_memory_bytes: None,
                process_virtual_memory_bytes: None,
                process_cpu_seconds_total: None,
                process_open_fds: None,
                process_max_fds: None,
                mtp_depths: vec![
                    MtpDepthStat {
                        depth: 1,
                        rate: 0.89,
                        live: true,
                    },
                    MtpDepthStat {
                        depth: 2,
                        rate: 0.72,
                        live: true,
                    },
                    MtpDepthStat {
                        depth: 3,
                        rate: 0.54,
                        live: true,
                    },
                ],
                mtp_accept_rate: Some(0.716),
                mean_toks_per_step: Some(2.48),
                draft_rounds: 49_315,
                speculative_draft_tokens: Some(5),
                swapped_requests: 0,
                finish_reasons: std::collections::BTreeMap::from([
                    ("stop".into(), 118),
                    ("tool_calls".into(), 24),
                ]),
                sampling_clamps: std::collections::BTreeMap::new(),
                graphs: vec![("decode_b2".into(), 38_400), ("prefill".into(), 2_190)],
                engram: None,
                kv_codec: None,
                diffusion: None,
                encode: None,
                request_metrics: None,
            }),
        },
    );

    for (node_idx, node_name) in ["spark-0", "spark-1"].iter().enumerate() {
        let wave: VecDeque<f32> = (0..160)
            .map(|i| {
                let t = i as f32;
                let ramp = (t / 14.0).min(1.0);
                let phase = if node_idx == 0 { 0.0 } else { 0.8 };
                let ripple = 5.5 * (t * 0.42 + phase).sin() + 3.0 * (t * 0.91).cos();
                (22.0 + 70.0 * ramp + ripple).clamp(15.0, 99.0)
            })
            .collect();
        state
            .gpu_util_hist
            .insert(((*node_name).to_owned(), 0), wave);
    }
    state.decode_hist.insert(
        "glm53f".into(),
        (0..220)
            .map(|i| {
                let t = i as f64;
                let ramp = (t / 18.0).min(1.0);
                let wave = 8.0 * (t * 0.31).sin() + 5.0 * (t * 0.77).cos();
                (18.0 + 62.0 * ramp + wave).clamp(10.0, 89.2)
            })
            .collect(),
    );
    state
}
