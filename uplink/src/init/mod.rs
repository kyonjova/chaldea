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
use std::os::unix::fs::PermissionsExt;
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

pub(crate) mod config_doc;
mod discover;
mod doctor;
mod features;
mod helpers;
#[cfg(test)]
mod tests;
mod wizard;

pub use self::discover::detect_lan_ip;
pub use self::doctor::{UninstallOptions, collect_doctor_report, run_doctor, run_uninstall};
pub use self::wizard::run_init;
