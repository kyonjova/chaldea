//! The `flare orbit` CLI as Uplink uses it: run a command, read its JSON.
//!
//! The shapes follow `flare orbit status|ls|cores --json` and `flare orbit metrics`. Every
//! field Uplink does not need is ignored, and absent fields take defaults, so a newer `flare`
//! that adds fields keeps working.

use std::path::PathBuf;
use std::process::Stdio;
use std::time::Duration;

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use tokio::process::Command;

use crate::config::OrbitBackend;
use crate::orbit::OrbitWire;

/// How long a one-shot `flare orbit` query may take before Uplink gives up on it.
const QUERY_TIMEOUT: Duration = Duration::from_secs(20);

/// A `flare` invocation that did not produce its document.
#[derive(Debug)]
pub struct FlareError(pub String);

impl std::fmt::Display for FlareError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl std::error::Error for FlareError {}

#[derive(Clone, Debug)]
pub struct Flare {
    pub program: PathBuf,
    pub cluster: Option<String>,
    /// Extra environment for every invocation. The tests point the fake `flare` at its state
    /// with it; the server leaves it empty.
    pub environment: Vec<(String, String)>,
    /// Read backend for cluster state and metrics (`auto`, `cli`, or `wire`).
    pub backend: OrbitBackend,
    /// Native encrypted Orbit wire client used in `wire` mode or `auto` fallback.
    pub wire: Option<OrbitWire>,
}

// ---- `flare orbit ls --json` -------------------------------------------------------------------

#[derive(Clone, Debug, Deserialize)]
pub struct Ls {
    pub cluster: String,
    #[serde(default)]
    pub saved: Vec<Saved>,
    #[serde(default)]
    pub nodes: Vec<LsNode>,
}

/// A saved group definition.
#[derive(Clone, Debug, Deserialize)]
pub struct Saved {
    pub name: String,
    #[serde(default)]
    pub core: String,
    /// `running`, `stopped` or `unknown`.
    #[serde(default)]
    pub state: String,
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default)]
    pub url: Option<String>,
    #[serde(default)]
    pub nodes: Vec<String>,
}

/// Maximum Unicode scalar values retained for each string metadata field in [`NodeAgentInfo`].
pub const MAX_NODE_AGENT_FIELD_CHARS: usize = 128;

fn sanitize_agent_field(raw: Option<String>) -> Option<String> {
    let s = raw?;
    let cleaned: String = s
        .chars()
        .filter(|c| !c.is_control())
        .skip_while(|c| c.is_whitespace())
        .take(MAX_NODE_AGENT_FIELD_CHARS)
        .collect();
    let trimmed = cleaned.trim_end();
    (!trimmed.is_empty()).then(|| trimmed.to_owned())
}

/// Agent identity and capabilities advertised in the Orbit `HELLO` handshake (HyperFlare v0.7.11+).
#[derive(Clone, Debug, Default, Serialize, PartialEq, Eq)]
pub struct NodeAgentInfo {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cli_version: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub os: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub arch: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instance_id: Option<String>,
    #[serde(default)]
    pub self_update: bool,
    #[serde(default)]
    pub roce_transport: bool,
}

#[derive(Deserialize)]
struct RawNodeAgentInfo {
    #[serde(default)]
    cli_version: Option<String>,
    #[serde(default)]
    os: Option<String>,
    #[serde(default)]
    arch: Option<String>,
    #[serde(default)]
    instance_id: Option<String>,
    #[serde(default)]
    self_update: bool,
    #[serde(default)]
    roce_transport: bool,
}

impl NodeAgentInfo {
    /// Strip control characters, trim whitespace, and cap each string field to
    /// [`MAX_NODE_AGENT_FIELD_CHARS`]. Returns `None` if all fields are empty and both
    /// capability flags are `false`.
    pub fn sanitized(self) -> Option<Self> {
        let cli_version = sanitize_agent_field(self.cli_version);
        let os = sanitize_agent_field(self.os);
        let arch = sanitize_agent_field(self.arch);
        let instance_id = sanitize_agent_field(self.instance_id);
        let has_any = cli_version.is_some()
            || os.is_some()
            || arch.is_some()
            || instance_id.is_some()
            || self.self_update
            || self.roce_transport;
        has_any.then_some(Self {
            cli_version,
            os,
            arch,
            instance_id,
            self_update: self.self_update,
            roce_transport: self.roce_transport,
        })
    }
}

impl<'de> Deserialize<'de> for NodeAgentInfo {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let raw = RawNodeAgentInfo::deserialize(deserializer)?;
        Ok(Self {
            cli_version: sanitize_agent_field(raw.cli_version),
            os: sanitize_agent_field(raw.os),
            arch: sanitize_agent_field(raw.arch),
            instance_id: sanitize_agent_field(raw.instance_id),
            self_update: raw.self_update,
            roce_transport: raw.roce_transport,
        })
    }
}

fn deserialize_sanitized_agent<'de, D>(deserializer: D) -> Result<Option<NodeAgentInfo>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    Ok(Option::<NodeAgentInfo>::deserialize(deserializer)?.and_then(NodeAgentInfo::sanitized))
}

#[derive(Clone, Debug, Default, Deserialize)]
pub struct LsNode {
    pub name: String,
    #[serde(default)]
    pub reachable: bool,
    #[serde(default)]
    pub error: Option<String>,
    #[serde(default)]
    pub groups: Vec<Run>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_sanitized_agent"
    )]
    pub agent: Option<NodeAgentInfo>,
}

/// One rank of one launch, running or retained after its exit.
#[derive(Clone, Debug, Deserialize)]
pub struct Run {
    pub id: String,
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub rank: u32,
    #[serde(default)]
    pub running: bool,
    #[serde(default)]
    pub sleeping: bool,
    #[serde(default)]
    pub sleep_level: Option<u8>,
    #[serde(default)]
    pub exit: Option<i32>,
    #[serde(default)]
    pub uptime_seconds: u64,
    #[serde(default)]
    pub model: Option<String>,
}

// ---- `flare orbit status --json` ---------------------------------------------------------------

#[derive(Clone, Debug, Deserialize)]
pub struct Status {
    #[serde(default)]
    pub nodes: Vec<StatusNode>,
}

#[derive(Clone, Debug, Deserialize)]
pub struct StatusNode {
    pub name: String,
    /// Free bytes on the filesystem of the node's core cache.
    #[serde(default)]
    pub free_bytes: Option<u64>,
}

// ---- `flare orbit cores --json` ----------------------------------------------------------------

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct Cores {
    #[serde(default)]
    pub cluster: String,
    #[serde(default)]
    pub nodes: Vec<CoresNode>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct CoresNode {
    pub name: String,
    #[serde(default)]
    pub reachable: bool,
    #[serde(default)]
    pub error: Option<String>,
    #[serde(default)]
    pub free_bytes: Option<u64>,
    #[serde(default)]
    pub cores: Vec<CoreEntry>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct CoreEntry {
    pub name: String,
    #[serde(default)]
    pub files: Vec<CoreFile>,
    #[serde(default)]
    pub verified: bool,
    #[serde(default)]
    pub bytes: u64,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct CoreFile {
    pub name: String,
    #[serde(default)]
    pub size: u64,
}

// ---- `flare orbit metrics` ---------------------------------------------------------------------

/// One line of `flare orbit metrics`.
#[derive(Clone, Debug, Deserialize)]
pub struct Sample {
    #[serde(default)]
    pub cluster: String,
    /// The controller's clock, Unix milliseconds.
    #[serde(default)]
    pub at: u64,
    #[serde(default)]
    pub nodes: Vec<SampleNode>,
}

#[derive(Clone, Debug, Default, Deserialize)]
pub struct SampleNode {
    pub name: String,
    #[serde(default)]
    pub reachable: bool,
    #[serde(default)]
    pub error: Option<String>,
    #[serde(default)]
    pub gpus: Vec<Gpu>,
    #[serde(default)]
    pub groups: Vec<SampleGroup>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_sanitized_agent"
    )]
    pub agent: Option<NodeAgentInfo>,
}

#[derive(Clone, Debug, Deserialize)]
pub struct Gpu {
    #[serde(default)]
    pub index: u32,
    #[serde(default)]
    pub name: String,
    /// Flare hardware revision, such as `gb10`.
    #[serde(default)]
    pub revision: String,
    /// Device memory in bytes; on a GB10, whose GPU shares host memory, the host's total.
    #[serde(default)]
    pub memory_total: u64,
    /// Unallocated device memory; on a GB10 the host's available memory.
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
    /// Launch identifier of the running group holding the GPU.
    #[serde(default)]
    pub group: Option<String>,
    /// Unified-memory / integrated GPU flag reported by HyperFlare agents.
    #[serde(default)]
    pub integrated: Option<bool>,
}

#[derive(Clone, Debug, Deserialize)]
pub struct SampleGroup {
    pub id: String,
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub rank: u32,
    #[serde(default)]
    pub running: bool,
    #[serde(default)]
    pub sleeping: bool,
    #[serde(default)]
    pub sleep_level: Option<u8>,
    #[serde(default)]
    pub exit: Option<i32>,
    #[serde(default)]
    pub uptime_seconds: u64,
    /// When the agent read `metrics`, Unix milliseconds; null on peer ranks and before rank
    /// zero's server answers.
    #[serde(default)]
    pub metrics_at: Option<u64>,
    #[serde(default)]
    pub metrics: Option<Counters>,
    #[serde(default)]
    pub model: Option<String>,
}

/// The fields Uplink reads from the document rank zero serves at `/metrics?format=json`.
/// Totals count from the start of the serving process.
#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq)]
#[serde(default)]
pub struct Counters {
    pub prefill_tokens: u64,
    pub generated_tokens: u64,
    pub verify_steps: u64,
    pub verification_drafts: u64,
    pub verification_rounds: u64,
    pub accepted_drafts: u64,
    pub draft_rounds: u64,
    pub active: u64,
    pub pending: u64,
    pub completed: u64,
    pub failed: u64,
    pub reused_tokens: u64,
    pub cached_pages: u64,
    pub free_pages: u64,
    pub total_pages: u64,
    pub page_tokens: u64,
    pub first_response: FirstResponse,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq)]
#[serde(default)]
pub struct FirstResponse {
    pub median_seconds: Option<f64>,
    pub samples: u64,
}

impl Flare {
    #[cfg(test)]
    pub fn cli(
        program: PathBuf,
        cluster: Option<String>,
        environment: Vec<(String, String)>,
    ) -> Self {
        Self {
            program,
            cluster,
            environment,
            backend: OrbitBackend::Cli,
            wire: None,
        }
    }

    fn orbit_base(&self, arguments: &[&str], include_cluster: bool) -> Command {
        let mut command = Command::new(&self.program);
        command.arg("orbit");
        if let Some(wire) = &self.wire {
            if let Some(path) = &wire.orbit_config {
                command.arg("--orbit-file").arg(path);
            }
            if let Some(key) = &wire.controller_key {
                command.arg("--key-file").arg(key);
            }
        }
        command.args(arguments);
        if include_cluster && let Some(cluster) = &self.cluster {
            command.args(["--cluster", cluster]);
        }
        command.envs(self.environment.iter().cloned());
        command.stdin(Stdio::null());
        command
    }

    fn orbit(&self, arguments: &[&str]) -> Command {
        self.orbit_base(arguments, true)
    }

    fn piped(mut command: Command) -> Command {
        command
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        command
    }

    /// `flare orbit run --name NAME --detach`: start a saved group. It returns once the ranks
    /// are launched, with `group LAUNCH started; ...` on standard error.
    pub fn run(&self, name: &str) -> Command {
        Self::piped(self.orbit(&["run", "--name", name, "--detach"]))
    }

    /// `flare orbit run <args...>`: launch or dry-run a structured `flare orbit run` command
    /// built from validated allowlisted flags (does not append `--cluster` when `--nodes` is set).
    pub fn run_args(&self, args: &[String]) -> Command {
        let mut command = Command::new(&self.program);
        command.arg("orbit");
        if let Some(wire) = &self.wire {
            if let Some(path) = &wire.orbit_config {
                command.arg("--orbit-file").arg(path);
            }
            if let Some(key) = &wire.controller_key {
                command.arg("--key-file").arg(key);
            }
        }
        command.arg("run").args(args);
        let has_nodes = args.iter().any(|a| a == "--nodes");
        let has_cluster = args.iter().any(|a| a == "--cluster");
        if !has_nodes
            && !has_cluster
            && let Some(cluster) = &self.cluster
        {
            command.args(["--cluster", cluster]);
        }
        command.envs(self.environment.iter().cloned());
        command.stdin(Stdio::null());
        Self::piped(command)
    }

    /// `flare orbit rm GROUP`: remove a stopped saved group definition via Flare itself.
    /// Note: HyperFlare's `orbit rm` queries all paired nodes and does not accept `--cluster`.
    pub fn rm(&self, group: &str) -> Command {
        Self::piped(self.orbit_base(&["rm", group], false))
    }

    /// `flare orbit stop GROUP`, by name or launch identifier. It returns once the ranks exited.
    pub fn stop(&self, group: &str) -> Command {
        Self::piped(self.orbit(&["stop", group]))
    }

    /// `flare orbit sleep --level LEVEL --timeout SECONDS GROUP`.
    pub fn sleep(&self, group: &str, level: u8, timeout_seconds: u64) -> Command {
        let level = level.to_string();
        let timeout = timeout_seconds.to_string();
        Self::piped(self.orbit(&["sleep", "--level", &level, "--timeout", &timeout, group]))
    }

    /// `flare orbit wake GROUP`.
    pub fn wake(&self, group: &str) -> Command {
        Self::piped(self.orbit(&["wake", group]))
    }

    /// `flare orbit attach LAUNCH`: the launch's retained output, then its live output.
    pub fn attach(&self, launch: &str) -> Command {
        Self::piped(self.orbit(&["attach", launch]))
    }

    /// `flare orbit update [--version TAG]`: cluster-wide release binary upgrade.
    pub fn orbit_update(&self, target_version: Option<&str>) -> Command {
        let mut args = vec!["update"];
        if let Some(ver) = target_version {
            args.push("--version");
            args.push(ver);
        }
        Self::piped(self.orbit_base(&args, true))
    }

    /// Run `flare orbit ARGUMENTS` and parse its standard output as one JSON document.
    async fn query<T: DeserializeOwned>(&self, arguments: &[&str]) -> Result<T, FlareError> {
        let name = format!("flare orbit {}", arguments.join(" "));
        let mut command = self.orbit(arguments);
        command
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        let output = tokio::time::timeout(QUERY_TIMEOUT, command.output())
            .await
            .map_err(|_| FlareError(format!("{name} did not finish in {QUERY_TIMEOUT:?}")))?
            .map_err(|error| {
                FlareError(format!("cannot run {}: {error}", self.program.display()))
            })?;
        if !output.status.success() {
            return Err(FlareError(format!(
                "{name} failed ({}): {}",
                output.status,
                last_line(&output.stderr)
            )));
        }
        serde_json::from_slice(&output.stdout)
            .map_err(|error| FlareError(format!("{name} printed unexpected output: {error}")))
    }

    fn wire_client(&self) -> Result<&OrbitWire, FlareError> {
        self.wire
            .as_ref()
            .ok_or_else(|| FlareError("orbit wire backend is not configured".into()))
    }

    pub async fn ls(&self) -> Result<Ls, FlareError> {
        match self.backend {
            OrbitBackend::Cli => self.query(&["ls", "--json"]).await,
            OrbitBackend::Wire => self.wire_client()?.ls().await,
            OrbitBackend::Auto => match self.query(&["ls", "--json"]).await {
                Ok(ls) => Ok(ls),
                Err(cli_err) => match self.wire.as_ref().filter(|w| w.is_available()) {
                    Some(wire) => wire.ls().await.map_err(|wire_err| {
                        FlareError(format!("{cli_err}; orbit wire fallback failed: {wire_err}"))
                    }),
                    None => Err(cli_err),
                },
            },
        }
    }

    pub async fn status(&self) -> Result<Status, FlareError> {
        match self.backend {
            OrbitBackend::Cli => self.query(&["status", "--json"]).await,
            OrbitBackend::Wire => self.wire_client()?.status().await,
            OrbitBackend::Auto => match self.query(&["status", "--json"]).await {
                Ok(status) => Ok(status),
                Err(cli_err) => match self.wire.as_ref().filter(|w| w.is_available()) {
                    Some(wire) => wire.status().await.map_err(|wire_err| {
                        FlareError(format!("{cli_err}; orbit wire fallback failed: {wire_err}"))
                    }),
                    None => Err(cli_err),
                },
            },
        }
    }

    pub async fn cores(&self) -> Result<Cores, FlareError> {
        match self.backend {
            OrbitBackend::Cli => self.query(&["cores", "--json"]).await,
            OrbitBackend::Wire => self.wire_client()?.cores().await,
            OrbitBackend::Auto => match self.query(&["cores", "--json"]).await {
                Ok(cores) => Ok(cores),
                Err(cli_err) => match self.wire.as_ref().filter(|w| w.is_available()) {
                    Some(wire) => wire.cores().await.map_err(|wire_err| {
                        FlareError(format!("{cli_err}; orbit wire fallback failed: {wire_err}"))
                    }),
                    None => Err(cli_err),
                },
            },
        }
    }

    /// One-shot `flare orbit metrics` (or native Orbit wire `FRAME_METRICS`) when `--watch` is down.
    pub async fn metrics_once(&self) -> Result<Sample, FlareError> {
        match self.backend {
            OrbitBackend::Cli => self.query(&["metrics"]).await,
            OrbitBackend::Wire => self.wire_client()?.metrics_once().await,
            OrbitBackend::Auto => match self.query(&["metrics"]).await {
                Ok(sample) => Ok(sample),
                Err(cli_err) => match self.wire.as_ref().filter(|w| w.is_available()) {
                    Some(wire) => wire.metrics_once().await.map_err(|wire_err| {
                        FlareError(format!("{cli_err}; orbit wire fallback failed: {wire_err}"))
                    }),
                    None => Err(cli_err),
                },
            },
        }
    }

    /// `flare orbit metrics --watch`: one [`Sample`] per line on its standard output.
    pub fn watch(&self) -> Command {
        let mut command = self.orbit(&["metrics", "--watch"]);
        command
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        command
    }

    /// `flare models ...`: execute an allowlisted prepared-core cache command (`list`/`remove`/`gc`).
    pub fn models_cmd(&self, args: &[String]) -> Command {
        let mut command = Command::new(&self.program);
        command
            .args(args)
            .envs(self.environment.iter().cloned())
            .stdin(Stdio::null())
            .kill_on_drop(true);
        command
    }

    /// What `flare --version` prints, or None when it cannot be run.
    pub async fn version(&self) -> Option<String> {
        let mut command = Command::new(&self.program);
        command
            .arg("--version")
            .envs(self.environment.iter().cloned())
            .stdin(Stdio::null())
            .kill_on_drop(true);
        let output = tokio::time::timeout(Duration::from_secs(5), command.output())
            .await
            .ok()?
            .ok()?;
        output
            .status
            .success()
            .then(|| String::from_utf8_lossy(&output.stdout).trim().to_owned())
            .filter(|version| !version.is_empty())
    }
}

/// The last non-empty line of a command's error output, which is where `flare` puts its error.
pub fn last_line(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes)
        .lines()
        .rev()
        .map(str::trim)
        .find(|line| !line.is_empty())
        .unwrap_or("no error output")
        .to_owned()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn recorded_documents_parse() {
        let ls: Ls = serde_json::from_str(include_str!("../tests/fixtures/ls.json")).unwrap();
        assert_eq!(ls.cluster, "sparks");
        assert_eq!(ls.saved.len(), 3);
        assert_eq!(ls.saved[2].name, "glm53f");
        assert_eq!(ls.saved[2].state, "running");
        assert_eq!(ls.saved[2].model.as_deref(), Some("GLM-5.3-Flash"));
        assert_eq!(ls.saved[2].url.as_deref(), Some("http://spark-0:7777"));
        assert_eq!(ls.nodes[1].groups[0].rank, 1);
        assert!(ls.nodes[1].groups[0].running);

        let status: Status =
            serde_json::from_str(include_str!("../tests/fixtures/status.json")).unwrap();
        assert_eq!(status.nodes[0].free_bytes, Some(1_395_673_260_032));

        let cores: Cores =
            serde_json::from_str(include_str!("../tests/fixtures/cores.json")).unwrap();
        assert_eq!(cores.cluster, "sparks");
        assert_eq!(cores.nodes.len(), 2);
        assert_eq!(cores.nodes[0].cores.len(), 1);
        assert_eq!(cores.nodes[0].cores[0].bytes, 180_528_123_904);
        assert!(cores.nodes[1].cores.is_empty());

        let lines = include_str!("../tests/fixtures/metrics-watch.jsonl");
        let samples: Vec<Sample> = lines
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert!(samples.len() >= 10);
        let rank_zero = &samples[0].nodes[0].groups[0];
        assert_eq!(rank_zero.rank, 0);
        let counters = rank_zero.metrics.unwrap();
        assert_eq!(counters.total_pages * counters.page_tokens, 1_524_992);
        assert!(samples[0].nodes[1].groups[0].metrics.is_none());
        assert_eq!(samples[0].nodes[0].gpus[0].revision, "gb10");
    }

    #[test]
    fn byte_exact_captures_parse() {
        macro_rules! capture {
            ($name:literal) => {
                include_str!(concat!(
                    "../tests/fixtures/captures/flare-20261119T035209Z/",
                    $name
                ))
            };
        }
        for text in [capture!("ls.json"), capture!("ls-stopped.json")] {
            let ls: Ls = serde_json::from_str(text).unwrap();
            assert_eq!(ls.saved.len(), 3);
            assert_eq!(ls.nodes.len(), 2);
        }
        let stopped: Ls = serde_json::from_str(capture!("ls-stopped.json")).unwrap();
        assert!(stopped.saved.iter().all(|saved| saved.state == "stopped"));
        // A stopped launch stays listed with its exit status.
        let retained = &stopped.nodes[0].groups;
        assert_eq!(retained.len(), 2);
        assert!(
            retained
                .iter()
                .all(|run| !run.running && run.exit == Some(0))
        );
        let status: Status = serde_json::from_str(capture!("status.json")).unwrap();
        assert!(status.nodes.iter().all(|node| node.free_bytes.is_some()));
        for text in [
            capture!("metrics-watch.jsonl"),
            capture!("metrics-watch-after-stop.jsonl"),
            capture!("metrics-watch-start.jsonl"),
            include_str!("../tests/fixtures/captures/compare-20261119T035745Z/flare-metrics.jsonl"),
        ] {
            for line in text.lines() {
                let sample: Sample = serde_json::from_str(line).unwrap();
                assert_eq!(sample.nodes.len(), 2);
            }
        }
    }

    #[test]
    fn the_last_error_line_is_reported() {
        assert_eq!(
            last_line(b"banner\n\nError: \"boom\"\n\n"),
            "Error: \"boom\""
        );
        assert_eq!(last_line(b""), "no error output");
    }

    #[test]
    fn node_agent_info_sanitizes_control_chars_caps_length_and_drops_empty_objects() {
        let huge = "x".repeat(256 * 1024);
        let raw = serde_json::json!({
            "name": "spark-0",
            "reachable": true,
            "agent": {
                "cli_version": "  0.8.0\n\x00\x1b[31m  ",
                "os": "linux\r\t",
                "arch": "\x07aarch64",
                "instance_id": huge,
                "self_update": true,
                "roce_transport": false
            }
        });
        let node: LsNode = serde_json::from_value(raw).unwrap();
        let agent = node.agent.expect("non-empty agent must remain Some");
        assert_eq!(agent.cli_version.as_deref(), Some("0.8.0[31m"));
        assert_eq!(agent.os.as_deref(), Some("linux"));
        assert_eq!(agent.arch.as_deref(), Some("aarch64"));
        assert_eq!(
            agent.instance_id.as_deref().map(|s| s.chars().count()),
            Some(MAX_NODE_AGENT_FIELD_CHARS)
        );
        assert!(agent.self_update);

        // An agent object whose fields are all control/whitespace with both bools false becomes None.
        let empty_raw = serde_json::json!({
            "name": "spark-1",
            "reachable": true,
            "agent": {
                "cli_version": "\n\t\x00   ",
                "os": "",
                "arch": "\x1b",
                "instance_id": "   ",
                "self_update": false,
                "roce_transport": false
            }
        });
        let empty_node: SampleNode = serde_json::from_value(empty_raw).unwrap();
        assert!(
            empty_node.agent.is_none(),
            "all-empty sanitized agent must deserialize as None"
        );

        // Direct OrbitHello conversion applies the exact same sanitization.
        let hello = crate::orbit::OrbitHello {
            version: 7,
            kind: "agent".into(),
            name: "spark-0".into(),
            public_key: String::new(),
            controllers_revision: 0,
            free_bytes: 0,
            download_progress: false,
            roce_hairpin: false,
            cli_version: Some(" 0.8.1\r\n".into()),
            os: Some("linux".into()),
            arch: Some("aarch64".into()),
            instance_id: Some("y".repeat(500)),
            self_update: true,
            roce_transport: true,
        };
        let from_hello = NodeAgentInfo::from_orbit_hello(&hello).unwrap();
        assert_eq!(from_hello.cli_version.as_deref(), Some("0.8.1"));
        assert_eq!(
            from_hello.instance_id.as_deref().map(|s| s.chars().count()),
            Some(MAX_NODE_AGENT_FIELD_CHARS)
        );
    }
}
