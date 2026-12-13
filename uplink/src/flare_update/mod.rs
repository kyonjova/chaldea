//! Fleet-wide HyperFlare update orchestrator (`flare` + `selene` + `hyperflare-recipes`).
//!
//! Executes a two-stage atomic rollout across all Sparks:
//! 1. **Resolving:** Resolves exact commit SHA(s) once on the controller via `git ls-remote`
//!    so every Spark checks out the exact same revision (zero mid-rollout drift).
//! 2. **Building (parallel):** Runs `chaldea-flare-update build` across all target Sparks
//!    simultaneously (`cargo build --locked --release` for `flare` + optional `selene`, plus
//!    optional `hyperflare-recipes` `uv sync` + `heliopause`/`ignition` overlay). If *any*
//!    Spark fails, the rollout halts before Stage 3 so zero `flare-agent` services are touched.
//! 3. **Installing (peers first, controller last):** Atomically updates `~/.local/bin/flare`
//!    (and `selene`) symlinks and runs `flare agent install`.
//! 4. **Verifying (parallel):** Queries every Spark for `core_sha`, `recipes_sha`,
//!    `flare --version`, `selene` status, and `flare-agent.service` active status, producing a
//!    structured Fleet Parity Summary.

use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, BufReader};
use tokio::process::Command;
use tokio::sync::{Semaphore, broadcast, watch};

use crate::api::App;
use crate::config::write_atomic_json_0600;
use crate::maint::{MaintError, MaintRole, check_cluster_idle, resolve_target_nodes, shell_join};
use crate::ssh::{candidate_targets, load_orbit_addresses};
use crate::sys::hostname_short;
use crate::util::{home_dir, now_millis};

mod parity;
mod runner;
mod state;
#[cfg(test)]
mod tests;
mod types;

pub use self::runner::{start_update, verify_fleet_parity};
pub use self::state::FlareUpdateManager;
pub use self::types::{
    DEFAULT_BUILD_TIMEOUT_SECS, DEFAULT_CORE_BRANCH, DEFAULT_CORE_DIR, DEFAULT_CORE_REPO_URL,
    DEFAULT_RECIPES_BRANCH, DEFAULT_RECIPES_DIR, DEFAULT_RECIPES_REPO_URL, FlareUpdateConfig,
    FlareUpdateSettings, RecipesNodeScope, StartFlareUpdateRequest, VerifyFlareRequest,
    event_to_json, validate_branch_name, validate_repo_url, validate_safe_dir, validate_settings,
};
#[cfg(test)]
pub use self::types::{FlareNodeStatus, FlareUpdateState};

#[cfg(test)]
use self::parity::short_sha;
use self::parity::{
    RemoteRepoProbe, build_remote_revision_status, compute_fleet_parity, parse_verify_output,
    resolve_remote_sha, resolve_remote_sha_with_timeout,
};
#[cfg(test)]
use self::runner::{VerifyPhaseSpec, build_phase_args, install_phase_args, verify_phase_args};
#[cfg(test)]
use self::types::default_diffusion_recipes_repo_url;
use self::types::{
    FlareNodeParity, FlareUpdateEvent, FlareUpdateJob, FlareUpdateTarget, MAX_CONCURRENT_VERIFIES,
    NodeFlareState, ParityReport, PersistedFlareState, REMOTE_CHECK_TIMEOUT, RemoteRevisionStatus,
    UPSTREAM_CORE_BRANCH, UPSTREAM_CORE_REPO_URL,
};
#[cfg(not(test))]
use self::types::{FlareNodeStatus, FlareUpdateState};

const MAX_NODE_LOG_LINES: usize = 2000;
const LS_REMOTE_TIMEOUT: Duration = Duration::from_secs(20);
const INSTALL_TIMEOUT: Duration = Duration::from_secs(180);
const VERIFY_TIMEOUT: Duration = Duration::from_secs(30);
