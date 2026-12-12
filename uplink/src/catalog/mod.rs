//! Ignition recipe catalog (`local-inference-lab/hyperflare-recipes` + community forks),
//! local `/mnt/models` revision/`CONFIG_SHA256` detection, `hf download` runner, and safe
//! model directory deletion.
//!
//! All recipe files are parsed statically in Rust — untrusted Python code from third-party
//! forks is never executed.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::ffi::CString;
use std::fs;
use std::io::Read;
use std::os::unix::ffi::OsStrExt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::process::Command;
use tokio::sync::{Semaphore, broadcast, watch};

use crate::api::App;
use crate::config::{CatalogConfig, RecipeSourceConfig};
use crate::metrics::Store;

const FETCH_TIMEOUT: Duration = Duration::from_secs(12);
const MAX_DOWNLOAD_LOG_LINES: usize = 500;
const MAX_HISTORY: usize = 10;
const SIDECAR_FILE: &str = ".chaldea-source.json";

use crate::util::now_millis;

mod cores;
mod downloads;
mod inventory;
mod recipes;
mod relocate;
#[cfg(test)]
mod tests;
mod trust;

pub use self::cores::{get_core_catalog, inspect_hf_core_repo};
pub use self::downloads::{
    delete_local_model, download_event_to_json, start_core_push, start_download,
};
pub use self::inventory::{get_storage_inventory, is_network_fs, statvfs_bytes};
pub use self::recipes::get_recipe_catalog;
pub use self::relocate::{RelocateCoreRequest, RelocateOutcome, relocate_local_core};
pub use self::trust::inspect_core_trust;

use self::cores::{classify_core_branch, core_dir_name, format_diffusion_export_command};
use self::downloads::{audit_catalog, is_valid_dir_name, is_valid_hf_repo, is_valid_revision};
use self::inventory::{
    DirWalkCap, DirWalkStats, compute_dir_fingerprint, default_dir_name, file_sha256_hex,
    looks_like_flare_core_repo, read_sidecar, scan_dir_stats, scan_local_dirs,
};
use self::recipes::{fetch_text, format_hf_command, recipe_modality_index};
use self::trust::{check_dir_unused_by_running_groups, parse_publisher_json};

#[cfg(test)]
use self::cores::{
    apply_recipe_modality, detect_cluster_hardware, evaluate_branch_compat,
    extract_per_node_mem_bytes, extract_readme_run_recommendations, infer_core_repo_modality,
    infer_recommended_tp, parse_hf_link,
};
#[cfg(test)]
use self::inventory::{OrbitMatrixRow, analyze_orbit_consistency, compute_orbit_shard_fingerprint};
#[cfg(test)]
use self::recipes::{
    build_recipe_modality_index, diff_sources, eval_py_int, find_recipes_roots, load_source_local,
    parse_recipe_folder,
};
#[cfg(test)]
use self::relocate::{
    RelocateTaskPlan, build_remote_mkdir_cmd, relocate_local_core_with_bins, run_relocate_job,
};
#[cfg(test)]
use self::trust::{
    inspect_core_manifest_capabilities, normalize_sha256_fingerprint, trust_toml_mentions,
};

// ---- Data structures ---------------------------------------------------------------------------

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct DraftCheckpoint {
    pub name: String,
    pub repository: String,
    pub revision: String,
    pub hf_command: String,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct RawRecipeEntry {
    pub recipe: String,
    pub alias: String,
    pub served_model_name: String,
    pub repository: String,
    pub revision: String,
    pub architecture: Option<String>,
    pub context: Option<u64>,
    pub stored_bytes: Option<u64>,
    pub device_bytes: Option<u64>,
    pub tp_sizes: Vec<u32>,
    pub has_engram: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub modality: Option<String>,
    pub config_sha256: Option<String>,
    pub draft_repos: Vec<(String, String, String)>,
}

#[derive(Clone, Debug, Serialize)]
pub struct SourceStatus {
    pub name: String,
    pub repo: Option<String>,
    pub branch: String,
    pub local_path: Option<PathBuf>,
    pub ok: bool,
    pub recipe_count: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

#[derive(Clone, Debug, Serialize)]
pub struct RecipeCatalogItem {
    pub recipe: String,
    pub alias: String,
    pub served_model_name: String,
    pub repository: String,
    pub revision: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub architecture: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub context: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stored_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub device_bytes: Option<u64>,
    pub tp_sizes: Vec<u32>,
    pub has_engram: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub modality: Option<String>,
    /// Ready-to-run `ignition-diffusion export` command for diffusion/omni recipes.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub export_command: Option<String>,
    /// Origin badge: `"main"`, `"fork_new"`, or `"fork_override"`.
    pub source_kind: &'static str,
    pub source_name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub overrides_repository: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub overrides_revision: Option<String>,
    pub local_only: bool,
    pub dir_name: String,
    pub target_dir: PathBuf,
    pub hf_command: String,
    pub draft_checkpoints: Vec<DraftCheckpoint>,
    /// `up_to_date`, `update_available`, `present_unverified`, `not_downloaded`, or `local_only`.
    pub local_status: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub installed_revision: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub local_bytes: Option<u64>,
}

#[derive(Clone, Debug, Serialize)]
pub struct LocalModelDir {
    pub dir_name: String,
    pub path: PathBuf,
    pub bytes: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub repository: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub revision: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source: Option<String>,
}

#[derive(Clone, Debug, Serialize)]
pub struct CatalogResponse {
    pub models_dir: PathBuf,
    pub disk_total_bytes: Option<u64>,
    pub disk_free_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub is_network_fs: Option<bool>,
    pub fetched_at: u64,
    pub sources: Vec<SourceStatus>,
    pub recipes: Vec<RecipeCatalogItem>,
    pub local_dirs: Vec<LocalModelDir>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct DownloadSidecar {
    repository: String,
    revision: String,
    #[serde(default)]
    source: Option<String>,
    downloaded_at: u64,
}

#[derive(Clone)]
struct CachedFetch {
    at: Instant,
    fetched_at: u64,
    sources: Vec<SourceStatus>,
    diffed: Vec<DiffedEntry>,
}

#[derive(Clone)]
struct DiffedEntry {
    entry: RawRecipeEntry,
    source_name: String,
    source_kind: &'static str,
    overrides_repository: Option<String>,
    overrides_revision: Option<String>,
}

#[derive(Clone, Debug, Serialize)]
pub struct CoreBranchVariant {
    pub revision: String,
    pub platform: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tp_size: Option<u32>,
    pub archive: bool,
    pub target_commit: String,
    pub matches_cluster: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub compat_note: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub total_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub file_count: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub has_engram: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub has_publisher_json: Option<bool>,
    pub dir_name: String,
    pub flare_command: String,
    pub hf_command: String,
    pub local_status: &'static str,
    /// Cluster Spark nodes that currently hold a matching core in their local Orbit NVMe cache.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub cached_on_nodes: Vec<String>,
}

#[derive(Clone, Debug, Serialize)]
pub struct CoreRepoEntry {
    pub repository: String,
    pub source_name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub requested_revision: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub base_model: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub license: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_modified: Option<String>,
    pub likes: u64,
    pub gated: bool,
    pub tags: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub modality: Option<String>,
    pub platforms: Vec<String>,
    pub variants: Vec<CoreBranchVariant>,
}

#[derive(Clone, Debug, Serialize)]
pub struct CoreSourceStatus {
    pub name: String,
    pub org: Option<String>,
    pub repo: Option<String>,
    pub ok: bool,
    pub repo_count: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

#[derive(Clone, Debug, Serialize)]
pub struct CoreCatalogResponse {
    pub cluster_platform: Option<String>,
    pub cluster_gpus: usize,
    pub cores_dir: PathBuf,
    pub flare_core_cache: PathBuf,
    pub disk_total_bytes: Option<u64>,
    pub disk_free_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub is_network_fs: Option<bool>,
    pub fetched_at: u64,
    pub sources: Vec<CoreSourceStatus>,
    pub repos: Vec<CoreRepoEntry>,
    pub local_dirs: Vec<LocalModelDir>,
}

#[derive(Clone)]
struct CachedCoreCatalog {
    at: Instant,
    fetched_at: u64,
    sources: Vec<CoreSourceStatus>,
    repos: Vec<CoreRepoEntry>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DownloadState {
    Running,
    Succeeded,
    Failed,
    Cancelled,
}

impl DownloadState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Running => "running",
            Self::Succeeded => "succeeded",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
        }
    }
}

impl std::fmt::Display for DownloadState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DownloadMode {
    Hf,
    Flare,
    OrbitPush,
    Relocate,
}

impl DownloadMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Hf => "hf",
            Self::Flare => "flare",
            Self::OrbitPush => "orbit_push",
            Self::Relocate => "relocate",
        }
    }
}

impl std::fmt::Display for DownloadMode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DownloadTarget {
    Models,
    Cores,
    FlareCache,
    OrbitNodes,
}

impl DownloadTarget {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Models => "models",
            Self::Cores => "cores",
            Self::FlareCache => "flare_cache",
            Self::OrbitNodes => "orbit_nodes",
        }
    }
}

impl std::fmt::Display for DownloadTarget {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct DownloadJob {
    pub id: u64,
    pub state: DownloadState,
    /// Transfer backend: [`DownloadMode::Hf`] (`hf download --local-dir`),
    /// [`DownloadMode::Flare`] (`flare download --revision`), or
    /// [`DownloadMode::OrbitPush`] (`flare orbit push --to ...`).
    pub mode: DownloadMode,
    /// Storage destination tier ([`DownloadTarget::Models`], [`DownloadTarget::Cores`],
    /// [`DownloadTarget::FlareCache`], or [`DownloadTarget::OrbitNodes`]).
    pub target: DownloadTarget,
    pub repository: String,
    pub revision: String,
    pub dir_name: String,
    pub target_dir: PathBuf,
    /// Ordered target Spark nodes when `mode == DownloadMode::OrbitPush`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub target_nodes: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub roce_flag: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub roce_proxy: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub transfer_streams: Option<u8>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub warnings: Vec<String>,
    pub requested_by: String,
    pub started_at: u64,
    pub finished_at: Option<u64>,
    pub error: Option<String>,
    #[serde(default)]
    pub log: Vec<String>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
struct PersistedDownloads {
    #[serde(default)]
    next_id: u64,
    #[serde(default)]
    current: Option<DownloadJob>,
    #[serde(default)]
    history: Vec<DownloadJob>,
}

#[derive(Clone, Debug)]
pub enum DownloadEvent {
    Line { job: u64, line: String },
    State(Box<DownloadJob>),
}

#[derive(Default)]
struct DownloadInner {
    next_id: u64,
    current: Option<DownloadJob>,
    history: Vec<DownloadJob>,
    cancel_tx: Option<watch::Sender<Option<String>>>,
    lease: Option<crate::api::FleetLeaseGuard>,
}

pub struct CatalogState {
    cache: tokio::sync::Mutex<Option<CachedFetch>>,
    core_cache: tokio::sync::Mutex<Option<CachedCoreCatalog>>,
    downloads: Mutex<DownloadInner>,
    events: broadcast::Sender<DownloadEvent>,
    persist_path: Option<PathBuf>,
    persist_lock: Mutex<()>,
}

impl Default for CatalogState {
    fn default() -> Self {
        Self {
            cache: tokio::sync::Mutex::new(None),
            core_cache: tokio::sync::Mutex::new(None),
            downloads: Mutex::new(DownloadInner::default()),
            events: broadcast::channel(256).0,
            persist_path: None,
            persist_lock: Mutex::new(()),
        }
    }
}

#[derive(Debug)]
pub enum CatalogError {
    BadRequest(String),
    Conflict(String),
    NotFound(String),
    Internal(String),
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DownloadRequest {
    pub repository: String,
    pub revision: String,
    /// `"hf"` (default, downloads into `models_dir` / `cores_dir`) or `"flare"` (`flare download`
    /// locally, or `flare orbit push` directly to target Sparks when `nodes` is non-empty).
    #[serde(default)]
    pub mode: Option<String>,
    /// `"models"` (cold storage / Ignition) or `"cores"` (local NVMe) when `mode == "hf"`.
    /// Omitted auto-routes `*-FLARE` repos / hardware branches to `"cores"`.
    #[serde(default)]
    pub target: Option<String>,
    /// Optional target Spark nodes (e.g. `["spark-2", "spark-3"]`) when `mode == "flare"`.
    /// Stages directly into those nodes' local NVMe caches over CX-7 via `flare orbit push`.
    #[serde(default)]
    pub nodes: Vec<String>,
    /// Optional RoCE fabric mode (`"auto"`, `"direct"`, `"ring"`, `"chain"`) when staging to `nodes`.
    #[serde(default)]
    pub roce_topology: Option<String>,
    /// Enable `--roce-proxy` (CPU relay) alongside `--roce-ring` / `--roce-chain`.
    #[serde(default)]
    pub roce_proxy: Option<bool>,
    /// Optional parallel fabric transfer streams (`1..=64`) when staging to `nodes`.
    #[serde(default)]
    pub transfer_streams: Option<u8>,
    #[serde(default)]
    pub dir_name: Option<String>,
    #[serde(default)]
    pub source: Option<String>,
    #[serde(default)]
    pub expected_bytes: Option<u64>,
    #[serde(default)]
    pub force: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CorePushRequest {
    /// HF repo (`ORG/MODEL[@REV]`), controller-local/NFS core path (`/mnt/models/.../model.safetensors`),
    /// or `NODE:/absolute/path`.
    pub core: String,
    /// Ordered target Spark nodes (e.g. `["spark-2", "spark-3"]`; node 0 gets the complete core,
    /// peers get sparse rank slices over CX-7 when count matches TP).
    pub nodes: Vec<String>,
    /// Optional HF branch/revision (`--revision REV`) when `core` is a Hugging Face repository.
    #[serde(default)]
    pub revision: Option<String>,
    /// Fabric mode: `"auto"` (default, uses `[topology]`), `"direct"`, `"ring"`, or `"chain"`.
    #[serde(default)]
    pub roce_topology: Option<String>,
    /// Enable `--roce-proxy` (CPU relay) alongside `--roce-ring` / `--roce-chain`.
    #[serde(default)]
    pub roce_proxy: Option<bool>,
    /// Optional parallel TCP transfer streams per file over CX-7 (`1..=64`, Flare default 8).
    #[serde(default)]
    pub transfer_streams: Option<u8>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeleteModelRequest {
    pub dir_name: String,
    /// `"models"` (default, deletes inside `catalog.models_dir`) or `"cores"` (`catalog.cores_dir`).
    #[serde(default)]
    pub target: Option<String>,
    /// Explicit confirmation required before deleting files (not required when `dry_run: true`).
    #[serde(default)]
    pub confirm: bool,
    /// When true, validate all safety/running-group checks and return an exact preview of what
    /// would be deleted without acquiring the fleet lease, mutating disk, or auditing.
    #[serde(default)]
    pub dry_run: bool,
}
