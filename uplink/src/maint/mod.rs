//! DGX Spark fleet OS & firmware maintenance (`apt` + `fwupdmgr` + explicit reboot gate).
//!
//! Runs non-rebooting upgrades across all peer Sparks in parallel (`3, 2, 1` order) with
//! independent per-node live SSE log streams, then upgrades the controller node (`0`) last.
//! After upgrades finish, the job pauses in `awaiting_reboot` so the operator can inspect
//! every node's log before explicitly confirming `POST /api/maintenance/reboot` (or
//! `POST /api/maintenance/dismiss` to skip rebooting).

use std::collections::BTreeMap;
use std::path::Path;
use std::process::Stdio;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::io::AsyncReadExt;
use tokio::process::Command;
use tokio::sync::{broadcast, watch};

use crate::api::App;
use crate::config::salvage_json_u64_field;
use crate::ssh::{candidate_targets, load_orbit_addresses};
use crate::sys::hostname_short;
use crate::util::{JobShell, now_millis};

mod runner;
mod state;
mod types;

pub(crate) use self::runner::{
    check_cluster_idle, request_ups_emergency_shutdown, resolve_target_nodes,
};
pub use self::runner::{
    confirm_reboot, request_shutdown, resume_pending_verification, start_update,
};
pub use self::state::Maintenance;
pub use self::types::{
    MaintError, MaintEvent, MaintJobKind, MaintNodeStatus, MaintRole, MaintState, MaintenanceJob,
    NodeMaintState, PowerRequest, RebootRequest, UpdateRequest, event_to_json,
};

#[cfg(test)]
use self::runner::plan_node_order;

const MAX_NODE_LOG_LINES: usize = 2000;
const BOOT_PROBE_TIMEOUT: Duration = Duration::from_secs(8);

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn plans_peers_in_descending_order_and_controller_last() {
        let nodes = vec![
            "spark-0".into(),
            "spark-1".into(),
            "spark-2".into(),
            "spark-3".into(),
        ];
        let (peers, ctrl) = plan_node_order(&nodes, "spark-0");
        assert_eq!(peers, vec!["spark-3", "spark-2", "spark-1"]);
        assert_eq!(ctrl.as_deref(), Some("spark-0"));
    }

    #[test]
    fn maint_enums_match_wire_format() {
        for (role, expected) in [
            (MaintRole::Peer, "\"peer\""),
            (MaintRole::Controller, "\"controller\""),
        ] {
            assert_eq!(serde_json::to_string(&role).unwrap(), expected);
            assert_eq!(serde_json::from_str::<MaintRole>(expected).unwrap(), role);
        }
        for (kind, expected) in [
            (MaintJobKind::Upgrade, "\"upgrade\""),
            (MaintJobKind::Reboot, "\"reboot\""),
            (MaintJobKind::Shutdown, "\"shutdown\""),
        ] {
            assert_eq!(serde_json::to_string(&kind).unwrap(), expected);
            assert_eq!(
                serde_json::from_str::<MaintJobKind>(expected).unwrap(),
                kind
            );
        }
        for (status, expected) in [
            (MaintNodeStatus::Pending, "\"pending\""),
            (MaintNodeStatus::Upgrading, "\"upgrading\""),
            (MaintNodeStatus::Upgraded, "\"upgraded\""),
            (MaintNodeStatus::Rebooting, "\"rebooting\""),
            (MaintNodeStatus::Rebooted, "\"rebooted\""),
            (MaintNodeStatus::ShuttingDown, "\"shutting_down\""),
            (MaintNodeStatus::Shutdown, "\"shutdown\""),
            (MaintNodeStatus::Failed, "\"failed\""),
            (MaintNodeStatus::Skipped, "\"skipped\""),
        ] {
            assert_eq!(serde_json::to_string(&status).unwrap(), expected);
            assert_eq!(
                serde_json::from_str::<MaintNodeStatus>(expected).unwrap(),
                status
            );
        }
        for (state, expected) in [
            (MaintState::UpgradingPeers, "\"upgrading_peers\""),
            (MaintState::UpgradingController, "\"upgrading_controller\""),
            (MaintState::AwaitingReboot, "\"awaiting_reboot\""),
            (MaintState::RebootingPeers, "\"rebooting_peers\""),
            (MaintState::RebootingController, "\"rebooting_controller\""),
            (MaintState::ShuttingDownPeers, "\"shutting_down_peers\""),
            (
                MaintState::ShuttingDownController,
                "\"shutting_down_controller\"",
            ),
            (MaintState::Succeeded, "\"succeeded\""),
            (MaintState::CompletedNoReboot, "\"completed_no_reboot\""),
            (MaintState::Failed, "\"failed\""),
            (MaintState::Cancelled, "\"cancelled\""),
        ] {
            assert_eq!(serde_json::to_string(&state).unwrap(), expected);
            assert_eq!(serde_json::from_str::<MaintState>(expected).unwrap(), state);
        }
    }
}
