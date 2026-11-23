//! Live metrics: one `flare orbit metrics --watch` child, an hour of history, and the rates
//! derived from successive samples.
//!
//! The rates follow the Flare terminal dashboard (`flare_helios::server::view::History`):
//! each is the change of a counter over the most recent window of up to two seconds, divided by
//! the elapsed time. Acceptance is accepted drafts per draft-offering request round and depth
//! is draft positions per progressing request round, both over the same window.

use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde::Serialize;
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, BufReader};
use tokio::sync::broadcast;

use crate::flare::{Counters, Flare, Sample, SampleGroup, last_line};

/// Points kept per group and per node: one hour at one sample per second.
pub const HISTORY_POINTS: usize = 3600;
/// The span a rate is measured over.
const RATE_WINDOW_MS: u64 = 2000;
/// A sample older than this means the watch child has stalled.
const STALE: Duration = Duration::from_secs(10);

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
    /// Accepted draft tokens per draft-offering request round; null without such rounds.
    pub acceptance: Option<f64>,
    /// Draft positions per progressing request round; null without such rounds.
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
    pub generation_tps: Option<Peak>,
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
    uptime_seconds: u64,
    ranks: Vec<RankState>,
    /// Recent counters with their read times, for the rate window.
    window: VecDeque<(u64, Counters)>,
    points: VecDeque<GroupPoint>,
    peaks: Peaks,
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

struct NodeHistory {
    reachable: bool,
    error: Option<String>,
    /// `unified` when the node's GPUs share host memory (GB10): `memory_total` and
    /// `memory_free` are then the host's RAM. Otherwise `device`: the GPUs' own memory, summed.
    memory_kind: &'static str,
    gpus: Vec<GpuReading>,
    points: VecDeque<NodePoint>,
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
    inner: Mutex<Inner>,
    ticks: broadcast::Sender<Arc<String>>,
}

fn push<T>(points: &mut VecDeque<T>, point: T) {
    if points.len() == HISTORY_POINTS {
        points.pop_front();
    }
    points.push_back(point);
}

impl GroupHistory {
    fn new(launch: &str) -> Self {
        Self {
            launch: launch.to_owned(),
            model: None,
            running: true,
            serving: false,
            uptime_seconds: 0,
            ranks: Vec::new(),
            window: VecDeque::new(),
            points: VecDeque::new(),
            peaks: Peaks::default(),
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
        let rounds = counters
            .verification_rounds
            .saturating_sub(before.verification_rounds);
        let point = GroupPoint {
            at,
            prefill_tps: per_second(counters.prefill_tokens, before.prefill_tokens),
            generation_tps: per_second(counters.generated_tokens, before.generated_tokens),
            verify_per_second: per_second(counters.verify_steps, before.verify_steps),
            reused_tps: per_second(counters.reused_tokens, before.reused_tokens),
            acceptance: (draft_rounds > 0).then(|| {
                counters
                    .accepted_drafts
                    .saturating_sub(before.accepted_drafts) as f64
                    / draft_rounds as f64
            }),
            depth: (rounds > 0).then(|| {
                counters
                    .verification_drafts
                    .saturating_sub(before.verification_drafts) as f64
                    / rounds as f64
            }),
            active: counters.active,
            pending: counters.pending,
            completed: counters.completed,
            failed: counters.failed,
            kv_total_tokens: counters.total_pages.saturating_mul(counters.page_tokens),
            kv_free_tokens: counters.free_pages.saturating_mul(counters.page_tokens),
            kv_cached_tokens: counters.cached_pages.saturating_mul(counters.page_tokens),
            first_response_median_seconds: counters.first_response.median_seconds,
        };
        for (peak, value) in [
            (&mut self.peaks.prefill_tps, point.prefill_tps),
            (&mut self.peaks.generation_tps, point.generation_tps),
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
            "uptime_seconds": self.uptime_seconds,
            "ranks": self.ranks,
            "latest": self.points.back(),
            "peaks": self.peaks,
        })
    }
}

impl NodeHistory {
    fn live(&self) -> Value {
        let latest = self.points.back();
        json!({
            "reachable": self.reachable,
            "error": self.error,
            "memory_kind": self.memory_kind,
            "memory_total": latest.map(|point| point.memory_total),
            "memory_free": latest.map(|point| point.memory_free),
            "utilization": latest.and_then(|point| point.utilization),
            "temperature": latest.and_then(|point| point.temperature),
            "gpus": self.gpus,
        })
    }
}

/// Columns of the points at or after `since`, oldest first.
fn group_series(points: &VecDeque<GroupPoint>, since: u64) -> Value {
    let points: Vec<&GroupPoint> = points.iter().filter(|point| point.at >= since).collect();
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
        "depth": column!(depth),
        "active": column!(active),
        "pending": column!(pending),
        "kv_free_tokens": column!(kv_free_tokens),
        "kv_cached_tokens": column!(kv_cached_tokens),
        "first_response_median_seconds": column!(first_response_median_seconds),
    })
}

fn node_series(points: &VecDeque<NodePoint>, since: u64) -> Value {
    let points: Vec<&NodePoint> = points.iter().filter(|point| point.at >= since).collect();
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

impl Inner {
    fn ingest(&mut self, sample: &Sample) {
        self.cluster.clone_from(&sample.cluster);
        self.at = sample.at;
        self.received = Some(Instant::now());
        self.samples += 1;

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
        for (name, history) in &mut self.groups {
            if !running.contains_key(name.as_str())
                && history.ranks.iter().all(|rank| answered(&rank.node))
            {
                history.running = false;
                history.serving = false;
                history.ranks.clear();
            }
        }
        let complete = sample.nodes.iter().all(|node| node.reachable);
        for (name, (any, mut ranks, rank_zero)) in running {
            let history = self
                .groups
                .entry(name.to_owned())
                .or_insert_with(|| GroupHistory::new(&any.id));
            if history.launch != any.id {
                // A new launch: its counters start from zero and its peaks are its own.
                history.launch.clone_from(&any.id);
                history.window.clear();
                history.peaks = Peaks::default();
            }
            ranks.sort_by_key(|rank| rank.rank);
            history.running = true;
            history.model.clone_from(&any.model);
            history.uptime_seconds = any.uptime_seconds;
            if complete || ranks.len() >= history.ranks.len() {
                history.ranks = ranks;
            }
            if let Some(rank_zero) = rank_zero {
                history.serving = rank_zero.metrics.is_some();
                if let (Some(at), Some(counters)) = (rank_zero.metrics_at, rank_zero.metrics) {
                    history.sample(at, counters);
                }
            }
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
        // A node that did not answer leaves the previous picture of its launches in place.
        if complete {
            self.launches = launches;
        } else {
            self.launches.extend(launches);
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
                memory_kind: "device",
                gpus: Vec::new(),
                points: VecDeque::new(),
            });
            history.reachable = node.reachable;
            history.error.clone_from(&node.error);
            if !node.reachable {
                continue;
            }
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
                })
                .collect();
            if node.gpus.is_empty() {
                continue;
            }
            let unified = node.gpus.iter().all(|gpu| gpu.revision == "gb10");
            history.memory_kind = if unified { "unified" } else { "device" };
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

    fn live(&self) -> Value {
        json!({
            "cluster": self.cluster,
            "at": self.at,
            "groups": self.groups.iter().map(|(name, group)| (name.clone(), group.live()))
                .collect::<serde_json::Map<_, _>>(),
            "nodes": self.nodes.iter().map(|(name, node)| (name.clone(), node.live()))
                .collect::<serde_json::Map<_, _>>(),
        })
    }
}

impl Store {
    pub fn new() -> Self {
        Self {
            inner: Mutex::new(Inner::default()),
            ticks: broadcast::channel(16).0,
        }
    }

    /// Record one sample and publish the live view to the stream's subscribers.
    pub fn ingest(&self, sample: &Sample) {
        let live = {
            let mut inner = self.inner.lock().unwrap();
            inner.ingest(sample);
            inner.live()
        };
        // Nobody listening is not an error.
        let _ = self.ticks.send(Arc::new(live.to_string()));
    }

    /// The live view as JSON text, once per ingested sample.
    pub fn subscribe(&self) -> broadcast::Receiver<Arc<String>> {
        self.ticks.subscribe()
    }

    /// State of the watch child for the health route.
    pub fn stream(&self) -> Value {
        self.inner.lock().unwrap().stream()
    }

    /// The latest reading of every group and node.
    pub fn live(&self) -> Value {
        self.inner.lock().unwrap().live()
    }

    /// The live view plus the columns of the last `window` seconds, for one group or for all.
    pub fn history(&self, window: u64, group: Option<&str>) -> Value {
        let inner = self.inner.lock().unwrap();
        let since = inner.at.saturating_sub(window.saturating_mul(1000));
        let mut groups = serde_json::Map::new();
        for (name, history) in &inner.groups {
            if group.is_some_and(|wanted| wanted != name) {
                continue;
            }
            let mut value = history.live();
            value["series"] = group_series(&history.points, since);
            groups.insert(name.clone(), value);
        }
        let mut nodes = serde_json::Map::new();
        for (name, history) in &inner.nodes {
            let mut value = history.live();
            value["series"] = node_series(&history.points, since);
            nodes.insert(name.clone(), value);
        }
        json!({
            "cluster": inner.cluster,
            "at": inner.at,
            "window_seconds": window,
            "groups": groups,
            "nodes": nodes,
        })
    }

    /// Whether the launch `id` of group `name` is running with rank zero serving.
    pub fn serving(&self, name: &str, id: &str) -> bool {
        let inner = self.inner.lock().unwrap();
        inner
            .groups
            .get(name)
            .is_some_and(|group| group.launch == id && group.running && group.serving)
    }

    /// Requests the running launch of group `name` is working on and holding in its queue, as
    /// rank zero last reported; None when the group does not serve.
    pub fn activity(&self, name: &str) -> Option<(u64, u64)> {
        let inner = self.inner.lock().unwrap();
        let group = inner
            .groups
            .get(name)
            .filter(|group| group.running && group.serving)?;
        let latest = group.points.back()?;
        Some((latest.active, latest.pending))
    }

    /// The launch `id` as the latest sample shows it; None when no sample lists it.
    pub fn launch(&self, id: &str) -> Option<Launch> {
        self.inner.lock().unwrap().launches.get(id).copied()
    }

    /// Whether the watch child delivered a sample recently.
    pub fn alive(&self) -> bool {
        let inner = self.inner.lock().unwrap();
        inner
            .received
            .is_some_and(|received| received.elapsed() < STALE)
    }

    fn stopped(&self, reason: String) {
        let mut inner = self.inner.lock().unwrap();
        inner.restarts += 1;
        inner.last_error = Some(reason);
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
    let mut stderr = child.stderr.take().expect("piped stderr");
    let errors = tokio::spawn(async move {
        let mut bytes = Vec::new();
        let _ = stderr.read_to_end(&mut bytes).await;
        bytes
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
    (
        delivered,
        format!("ended ({status}): {}", last_line(&errors)),
    )
}

/// Keep a `flare orbit metrics --watch` child running for the life of the server, restarting
/// it with a growing delay while it fails to deliver samples.
pub async fn supervise(flare: Flare, store: Arc<Store>) {
    let mut delay = Duration::from_secs(1);
    loop {
        let (delivered, reason) = watch_once(&flare, &store).await;
        let reason = format!("flare orbit metrics --watch {reason}");
        eprintln!("uplink: {reason}; restarting in {delay:?}");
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
            json!([{"node": "spark-ky00", "rank": 0}, {"node": "spark-ky01", "rank": 1}])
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
    fn a_gb10_node_reports_host_memory_and_its_gpu_readings() {
        let store = recorded();
        let live = store.live();
        let node = &live["nodes"]["spark-ky00"];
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
            history["nodes"]["spark-ky01"]["series"]["at"]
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
        assert_eq!(live["nodes"]["spark-ky00"]["gpus"][0]["group"], Value::Null);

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
        assert_eq!(live["nodes"]["spark-ky00"]["gpus"][0]["group"], Value::Null);
        // The whole of the stopped model's memory is free again in the first sample.
        assert!(live["nodes"]["spark-ky00"]["memory_free"].as_u64().unwrap() > 116 << 30);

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
            "nodes": [{"name": "spark-ky00", "reachable": false, "error": "connection refused"}],
        }))
        .unwrap();
        store.ingest(&sample);
        let live = store.live();
        assert_eq!(live["nodes"]["spark-ky00"]["reachable"], false);
        assert_eq!(live["nodes"]["spark-ky00"]["error"], "connection refused");
        assert_eq!(
            live["nodes"]["spark-ky00"]["memory_total"],
            130_661_068_800u64
        );
        // Rank zero's node did not answer, so the group is not declared stopped.
        assert_eq!(live["groups"]["glm53f"]["running"], true);
        assert_eq!(store.stream()["alive"], true);
        assert_eq!(store.stream()["samples"], 16);
    }
}
