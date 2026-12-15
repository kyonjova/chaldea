use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MaintRole {
    Peer,
    Controller,
}

impl MaintRole {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Peer => "peer",
            Self::Controller => "controller",
        }
    }
}

impl std::fmt::Display for MaintRole {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MaintJobKind {
    Upgrade,
    Reboot,
    Shutdown,
}

impl MaintJobKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Upgrade => "upgrade",
            Self::Reboot => "reboot",
            Self::Shutdown => "shutdown",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MaintNodeStatus {
    Pending,
    Upgrading,
    Upgraded,
    Rebooting,
    Rebooted,
    Verifying,
    Verified,
    ShuttingDown,
    Shutdown,
    Failed,
    Skipped,
}

impl MaintNodeStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Upgrading => "upgrading",
            Self::Upgraded => "upgraded",
            Self::Rebooting => "rebooting",
            Self::Rebooted => "rebooted",
            Self::Verifying => "verifying",
            Self::Verified => "verified",
            Self::ShuttingDown => "shutting_down",
            Self::Shutdown => "shutdown",
            Self::Failed => "failed",
            Self::Skipped => "skipped",
        }
    }

    /// Node-level counterpart to [`MaintState::is_active`]: true for every transient per-node
    /// phase (`Upgrading`, `Rebooting`, `Verifying`, `ShuttingDown`) that must be reconciled on an
    /// unexpected restart or shutdown.
    pub(super) fn is_in_progress(self) -> bool {
        matches!(
            self,
            Self::Upgrading | Self::Rebooting | Self::Verifying | Self::ShuttingDown
        )
    }
}

impl std::fmt::Display for MaintNodeStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MaintState {
    UpgradingPeers,
    UpgradingController,
    AwaitingReboot,
    RebootingPeers,
    RebootingController,
    VerifyingReboot,
    ShuttingDownPeers,
    ShuttingDownController,
    Succeeded,
    CompletedNoReboot,
    Failed,
    Cancelled,
}

impl MaintState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::UpgradingPeers => "upgrading_peers",
            Self::UpgradingController => "upgrading_controller",
            Self::AwaitingReboot => "awaiting_reboot",
            Self::RebootingPeers => "rebooting_peers",
            Self::RebootingController => "rebooting_controller",
            Self::VerifyingReboot => "verifying_reboot",
            Self::ShuttingDownPeers => "shutting_down_peers",
            Self::ShuttingDownController => "shutting_down_controller",
            Self::Succeeded => "succeeded",
            Self::CompletedNoReboot => "completed_no_reboot",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
        }
    }

    pub fn is_active(self) -> bool {
        matches!(
            self,
            Self::UpgradingPeers
                | Self::UpgradingController
                | Self::RebootingPeers
                | Self::RebootingController
                | Self::VerifyingReboot
                | Self::ShuttingDownPeers
                | Self::ShuttingDownController
        )
    }
}

impl std::fmt::Display for MaintState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct NodeMaintState {
    pub name: String,
    pub role: MaintRole,
    pub order: usize,
    pub status: MaintNodeStatus,
    pub exit_code: Option<i32>,
    pub needs_reboot: bool,
    pub error: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pre_boot_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verified_boot_id: Option<String>,
    #[serde(default)]
    pub log: Vec<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct MaintenanceJob {
    pub id: u64,
    pub kind: MaintJobKind,
    pub state: MaintState,
    pub requested_by: String,
    pub started_at: u64,
    pub finished_at: Option<u64>,
    pub any_needs_reboot: bool,
    pub any_failed: bool,
    pub error: Option<String>,
    /// Ordered node list (`[peers..., controller]`) for deterministic UI layout.
    pub order: Vec<String>,
    pub nodes: BTreeMap<String, NodeMaintState>,
}

#[derive(Clone, Debug)]
pub enum MaintEvent {
    Line {
        job: u64,
        node: String,
        line: String,
    },
    State(MaintenanceJob),
    Cleared,
}

#[derive(Debug)]
pub enum MaintError {
    BadRequest(String),
    Conflict(String),
    TooManyRequests(String),
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct UpdateRequest {
    /// Optional subset of node names; empty updates all cluster nodes for parity.
    pub nodes: Vec<String>,
    /// Allow updating even while a Flare model or ComfyUI is running.
    pub force: bool,
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct PowerRequest {
    /// Optional subset of nodes; empty targets the full fleet (or all upgraded nodes after an update),
    /// always ordered peers first (`N..1`), controller (`0`) last.
    pub nodes: Vec<String>,
    /// Proceed even while a model/service is running or if a prior upgrade step failed.
    pub force: bool,
}

pub type RebootRequest = PowerRequest;

pub fn event_to_json(ev: &MaintEvent) -> (&'static str, Value) {
    match ev {
        MaintEvent::Line { job, node, line } => {
            ("line", json!({ "job": job, "node": node, "line": line }))
        }
        MaintEvent::State(job) => ("state", json!(job)),
        MaintEvent::Cleared => ("cleared", json!({ "job": Value::Null })),
    }
}
