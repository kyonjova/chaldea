//! The `flare orbit` CLI as Uplink uses it: run a command, read its JSON.
//!
//! The shapes follow `flare orbit status|ls|cores --json` and `flare orbit metrics`. Every
//! field Uplink does not need is ignored, and absent fields take defaults, so a newer `flare`
//! that adds fields keeps working.

use std::path::PathBuf;
use std::process::Stdio;
use std::time::Duration;

use serde::Deserialize;
use serde::de::DeserializeOwned;
use tokio::process::Command;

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

#[derive(Clone, Debug, Deserialize)]
pub struct LsNode {
    pub name: String,
    #[serde(default)]
    pub reachable: bool,
    #[serde(default)]
    pub error: Option<String>,
    #[serde(default)]
    pub groups: Vec<Run>,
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

#[derive(Clone, Debug, Deserialize)]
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
    fn orbit(&self, arguments: &[&str]) -> Command {
        let mut command = Command::new(&self.program);
        command.arg("orbit").args(arguments);
        if let Some(cluster) = &self.cluster {
            command.args(["--cluster", cluster]);
        }
        command.envs(self.environment.iter().cloned());
        command.stdin(Stdio::null());
        command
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

    /// `flare orbit stop GROUP`, by name or launch identifier. It returns once the ranks exited.
    pub fn stop(&self, group: &str) -> Command {
        Self::piped(self.orbit(&["stop", group]))
    }

    /// `flare orbit attach LAUNCH`: the launch's retained output, then its live output.
    pub fn attach(&self, launch: &str) -> Command {
        Self::piped(self.orbit(&["attach", launch]))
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

    pub async fn ls(&self) -> Result<Ls, FlareError> {
        self.query(&["ls", "--json"]).await
    }

    pub async fn status(&self) -> Result<Status, FlareError> {
        self.query(&["status", "--json"]).await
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
        assert_eq!(ls.saved[2].url.as_deref(), Some("http://spark-ky00:7777"));
        assert_eq!(ls.nodes[1].groups[0].rank, 1);
        assert!(ls.nodes[1].groups[0].running);

        let status: Status =
            serde_json::from_str(include_str!("../tests/fixtures/status.json")).unwrap();
        assert_eq!(status.nodes[0].free_bytes, Some(1_395_673_260_032));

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
}
