use super::*;

fn is_false(b: &bool) -> bool {
    !*b
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OperationKind {
    Start,
    Stop,
    Switch,
    Launch,
    Remove,
    Purge,
    ComfyStart,
    ComfyStop,
    ServiceStart,
    ServiceStop,
    FullStart,
    FullStop,
    FullRestart,
    Sleep,
    Wake,
}

impl OperationKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Start => "start",
            Self::Stop => "stop",
            Self::Switch => "switch",
            Self::Launch => "launch",
            Self::Remove => "remove",
            Self::Purge => "purge",
            Self::ComfyStart => "comfy_start",
            Self::ComfyStop => "comfy_stop",
            Self::ServiceStart => "service_start",
            Self::ServiceStop => "service_stop",
            Self::FullStart => "full_start",
            Self::FullStop => "full_stop",
            Self::FullRestart => "full_restart",
            Self::Sleep => "sleep",
            Self::Wake => "wake",
        }
    }

    /// Whether a failed operation of this kind fires `notify.on_start_failure`.
    /// Uses an exhaustive match so adding a new `OperationKind` requires an explicit decision.
    pub(super) fn triggers_start_failure_notify(self) -> bool {
        match self {
            Self::Start | Self::Switch | Self::ComfyStart | Self::FullStart | Self::FullRestart => {
                true
            }
            Self::Stop
            | Self::Launch
            | Self::Remove
            | Self::Purge
            | Self::ComfyStop
            | Self::ServiceStart
            | Self::ServiceStop
            | Self::FullStop
            | Self::Sleep
            | Self::Wake => false,
        }
    }
}

impl std::fmt::Display for OperationKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Sleep level choice for a group sleep request. `Auto` resolves to level 2 on unified-memory
/// nodes and level 1 on discrete GPUs; `Level1`/`Level2` are explicit overrides.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
pub enum SleepLevel {
    #[default]
    #[serde(rename = "auto")]
    Auto,
    #[serde(rename = "1")]
    Level1,
    #[serde(rename = "2")]
    Level2,
}

impl SleepLevel {
    pub fn resolve(self, unified_memory: bool) -> u8 {
        match self {
            Self::Auto => {
                if unified_memory {
                    2
                } else {
                    1
                }
            }
            Self::Level1 => 1,
            Self::Level2 => 2,
        }
    }
}

impl<'de> Deserialize<'de> for SleepLevel {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        struct SleepLevelVisitor;

        impl<'de> serde::de::Visitor<'de> for SleepLevelVisitor {
            type Value = SleepLevel;

            fn expecting(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
                formatter.write_str("\"auto\", \"1\", \"2\", 1, or 2")
            }

            fn visit_str<E: serde::de::Error>(self, value: &str) -> Result<Self::Value, E> {
                match value.trim().to_ascii_lowercase().as_str() {
                    "auto" => Ok(SleepLevel::Auto),
                    "1" => Ok(SleepLevel::Level1),
                    "2" => Ok(SleepLevel::Level2),
                    other => Err(E::unknown_variant(other, &["auto", "1", "2"])),
                }
            }

            fn visit_u64<E: serde::de::Error>(self, value: u64) -> Result<Self::Value, E> {
                match value {
                    1 => Ok(SleepLevel::Level1),
                    2 => Ok(SleepLevel::Level2),
                    other => Err(E::invalid_value(
                        serde::de::Unexpected::Unsigned(other),
                        &self,
                    )),
                }
            }

            fn visit_i64<E: serde::de::Error>(self, value: i64) -> Result<Self::Value, E> {
                match value {
                    1 => Ok(SleepLevel::Level1),
                    2 => Ok(SleepLevel::Level2),
                    other => Err(E::invalid_value(
                        serde::de::Unexpected::Signed(other),
                        &self,
                    )),
                }
            }

            fn visit_unit<E: serde::de::Error>(self) -> Result<Self::Value, E> {
                Ok(SleepLevel::Auto)
            }
        }

        deserializer.deserialize_any(SleepLevelVisitor)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OperationState {
    Running,
    Succeeded,
    Failed,
    Cancelled,
}

impl OperationState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Running => "running",
            Self::Succeeded => "succeeded",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
        }
    }
}

impl std::fmt::Display for OperationState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OperationPhase {
    Draining,
    StoppingComfy,
    StoppingService,
    Stopping,
    Preparing,
    Starting,
    Loading,
    StartingComfy,
    StartingService,
    Serving,
    Ready,
    Stopped,
    Removed,
    Purged,
    Sleeping,
    Waking,
    Interrupted,
}

impl OperationPhase {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Draining => "draining",
            Self::StoppingComfy => "stopping_comfy",
            Self::StoppingService => "stopping_service",
            Self::Stopping => "stopping",
            Self::Preparing => "preparing",
            Self::Starting => "starting",
            Self::Loading => "loading",
            Self::StartingComfy => "starting_comfy",
            Self::StartingService => "starting_service",
            Self::Serving => "serving",
            Self::Ready => "ready",
            Self::Stopped => "stopped",
            Self::Removed => "removed",
            Self::Purged => "purged",
            Self::Sleeping => "sleeping",
            Self::Waking => "waking",
            Self::Interrupted => "interrupted",
        }
    }
}

impl std::fmt::Display for OperationPhase {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Operation {
    pub id: u64,
    pub kind: OperationKind,
    /// The group to start/stop, or `"comfy"` for ComfyUI-only operations.
    pub group: String,
    /// Groups a switch or full stop/restart stops first.
    #[serde(default)]
    pub stops: Vec<String>,
    pub state: OperationState,
    pub phase: OperationPhase,
    /// The launch a start created.
    pub launch: Option<String>,
    pub error: Option<String>,
    /// True when the operation failed specifically because a non-forced graceful drain timed out.
    #[serde(default, skip_serializing_if = "is_false")]
    pub drain_timed_out: bool,
    /// Optional non-blocking warning (e.g. starting Flare while ComfyUI is running).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub warning: Option<String>,
    /// Unix milliseconds.
    pub started_at: u64,
    pub finished_at: Option<u64>,
    /// Name of the API key that asked.
    pub requested_by: String,
    /// Output of the commands the operation ran, oldest first.
    #[serde(default)]
    pub log: Vec<String>,
}

#[derive(Clone, Debug)]
pub enum OperationEvent {
    State(Box<Operation>),
    Line { id: u64, line: String },
}

pub fn operation_event_to_json(ev: &OperationEvent) -> (&'static str, Value) {
    match ev {
        OperationEvent::State(op) => ("state", json!(op)),
        OperationEvent::Line { id, line } => ("line", json!({ "id": id, "line": line })),
    }
}

/// Why a request cannot become an operation.
#[derive(Debug)]
pub enum Refusal {
    /// No saved group has the name.
    Unknown(String),
    /// The group already runs (start, switch) or does not run (stop).
    State(String),
    /// The target group is already running when a start or switch was requested.
    AlreadyRunning(String),
    /// The fleet lease is currently held by another subsystem (maintenance, benchmark, etc.).
    FleetBusy { owner: String, reason: String },
    /// One or more Flare groups, services, or in-flight OpenAI router requests/hotswaps are active.
    FleetActive(Vec<String>),
    /// Other running groups hold the target's nodes; a start does not stop them.
    Held { group: String, holders: Vec<String> },
    /// A group that would be stopped is working on requests, and the request did not force it.
    Active {
        group: String,
        active: u64,
        pending: u64,
    },
    /// ComfyUI is running or queueing workflows, and the request did not force it.
    ComfyBusy { running: u64, pending: u64 },
    /// A managed service is busy with active/queued jobs and the request did not force it.
    ServiceBusy {
        service: String,
        running: u64,
        pending: u64,
    },
    /// ComfyUI is not configured in `uplink.toml`.
    NotConfigured(String),
    /// Missing or invalid input for the requested operation.
    BadRequest(String),
    /// Another operation is running.
    Busy(Box<Operation>),
}
