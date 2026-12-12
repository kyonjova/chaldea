//! Interactive onboarding wizard (`chaldea init`) and preflight diagnostics (`chaldea doctor`).
//!
//! Discovers `flare`, `orbit.toml`, cluster nodes, LAN IP, companion tools, ConnectX-7 RDMA
//! links, `/mnt/models` storage, and auxiliary services, then writes a clean `uplink.toml`,
//! creates an initial API key, optionally initializes native TLS and a systemd user unit, and
//! verifies cluster readiness.

use std::collections::BTreeMap;
use std::fs;
use std::io::{self, IsTerminal, Write};
use std::net::UdpSocket;
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

use serde::{Deserialize, Serialize};

use crate::Failure;
use crate::config::{Config, TopologyKind};
use crate::keys::Keys;
use crate::services::{self, ServiceRegistry};
use crate::sys::{self, RdmaLink};
use crate::tls;
use crate::util::{home_dir, shell_quote as shell_single_quote};

const DROP_CACHES_SCRIPT: &str = include_str!("../../examples/purge/chaldea-drop-caches");
const PURGE_ALL_SCRIPT: &str = include_str!("../../examples/purge/chaldea-purge-all");
const PURGE_CLI_SCRIPT: &str = include_str!("../../examples/purge/purge");
const SPARK_UPDATE_SCRIPT: &str = include_str!("../../examples/spark-update/chaldea-spark-update");
const COMFY_CLI_SCRIPT: &str = include_str!("../../examples/comfyui/comfy");
const COMFY_SETUP_SCRIPT: &str = include_str!("../../examples/comfyui/comfy-setup.sh");
const FLARE_UPDATE_SCRIPT: &str = include_str!("../../examples/flare-update/chaldea-flare-update");

#[derive(Clone, Debug, Default)]
pub struct InitOptions {
    pub yes: bool,
    pub force: bool,
    pub tls: bool,
    pub install_systemd: bool,
    pub install_purge: bool,
    pub install_spark_update: bool,
    pub install_comfy: bool,
    pub comfy_nodes: Option<String>,
    pub notify_url: Option<String>,
    pub listen: Option<String>,
    pub cluster: Option<String>,
    pub topology: Option<String>,
    pub models_dir: Option<PathBuf>,
    pub cores_dir: Option<PathBuf>,
    pub public_host: Option<String>,
}

mod discover;
mod doctor;
mod helpers;
#[cfg(test)]
mod tests;
mod wizard;

pub use self::discover::{
    EnvironmentDiscovery, RenderedComfyParams, RenderedConfigParams, RenderedServiceParams,
    detect_lan_ip, discover_environment, render_uplink_toml,
};
pub use self::doctor::{UninstallOptions, collect_doctor_report, run_doctor, run_uninstall};
pub use self::wizard::{inspect_config_upgrade, run_init};

use self::discover::{find_executable, probe_version};
#[cfg(test)]
use self::doctor::check_mode_0600;
use self::doctor::sync_flare_update_peers;
use self::helpers::{
    detect_comfy_defaults, encode_base64, install_comfy_on_peer, install_comfy_stack,
    install_root_helpers_batch, install_systemd_user_unit, offer_install_missing_tools,
    orbit_host_for_node, parse_node_selection, peer_ssh_candidates, prompt_line, prompt_yes_no,
    write_executable,
};
#[cfg(test)]
use self::helpers::{render_drop_caches_sudoers, render_spark_update_sudoers};
