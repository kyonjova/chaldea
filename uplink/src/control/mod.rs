//! Starting, stopping and switching groups.
//!
//! One operation runs at a time. A request returns at once with the operation, which a task
//! then carries through its phases; `GET /api/operation` shows it while it runs and after it
//! ended. Uplink never restarts anything by itself: a failed start stays failed, with the
//! launch's output in the operation's log.
//!
//! The phases of a start are `preparing` (the configured `pre_start` command), `starting`
//! (`flare orbit run --name NAME --detach`) and `loading` (until rank zero's metrics appear in
//! the metrics stream). A switch stops the groups holding the target's nodes first.

use std::collections::VecDeque;
use std::process::ExitStatus;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::process::Command;
use tokio::sync::{broadcast, watch};

use crate::api::App;
use crate::comfy;
use crate::config::{ComfyConfig, ServiceConfig, TopologyConfig, TopologyKind};
use crate::flare::Ls;
use crate::notify;
use crate::services::{self, RegisteredService};
use crate::util::now_millis;

mod exec;
mod ops;
mod state;
#[cfg(test)]
mod tests;
mod topology;
mod types;
mod watchdog;

pub use self::exec::StopDrain;
pub(crate) use self::exec::holders as running_holders;
pub use self::ops::{
    FleetDownOutcome, LaunchResult, comfy_start, comfy_stop, fleet_down, full_restart, full_start,
    full_stop, launch_custom, purge_cluster, remove_group, service_start, service_stop, sleep,
    start, stop, switch, wake,
};
pub(crate) use self::ops::{
    SwitchWithExtraError, comfy_stop_for_ups, service_stop_for_ups, stop_for_ups,
    switch_with_extra_stops,
};
pub use self::state::Control;
#[cfg(test)]
use self::topology::CoreParameterSpec;
pub use self::topology::{
    OrbitRunSpec, build_flare_plan_args, build_orbit_run, compute_placements,
    ordered_topology_nodes, suggest_serving_port,
};
pub(crate) use self::topology::{is_safe_token, resolve_roce_transport};
pub use self::types::{
    Operation, OperationEvent, OperationKind, OperationState, Refusal, SleepLevel,
    operation_event_to_json,
};
#[cfg(test)]
pub use self::watchdog::spawn_exit_watcher;
pub use self::watchdog::{check_rdma_links_for_nodes, rdma_degraded_nodes, run_exit_watcher};

use self::exec::{
    DrainPolicy, Plan, PlannedStop, StartSpec, active, audit, carry, holders, running,
};
#[cfg(test)]
use self::exec::{last_error, started_launch, started_url};
use self::state::{BeginLease, IgnitionGuard};
use self::types::OperationPhase;
use self::watchdog::combine_warnings;
#[cfg(test)]
use self::watchdog::{detect_low_memory_nodes, detect_thermal_throttles, detect_unreachable_nodes};

/// Lines of command output an operation keeps.
const LOG_LINES: usize = 400;
/// How often a start looks for its launch in the metrics stream.
const POLL: Duration = Duration::from_millis(250);
/// How often a start falls back to one-shot `flare orbit metrics` when `--watch` is down.
const FALLBACK_POLL: Duration = Duration::from_secs(2);
/// How long `flare orbit stop` may take; it waits for the ranks to drain.
const STOP_TIMEOUT: Duration = Duration::from_secs(600);
/// How long the retained output of a failed launch is read for.
const TAIL_TIMEOUT: Duration = Duration::from_secs(3);

type CancelRx = watch::Receiver<Option<String>>;

enum StepError {
    Failed(String),
    DrainTimeout(String),
    Cancelled(String),
}
