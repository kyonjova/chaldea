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
use crate::util::now_millis;

const FETCH_TIMEOUT: Duration = Duration::from_secs(12);
const MAX_DOWNLOAD_LOG_LINES: usize = 500;
const MAX_HISTORY: usize = 10;
const SIDECAR_FILE: &str = ".chaldea-source.json";

mod cores;
mod downloads;
mod ignition;
mod ignition_runner;
mod inventory;
mod recipes;
pub(crate) mod relocate;
#[cfg(test)]
mod tests;
mod trust;
mod types;

pub use self::cores::{get_core_catalog, inspect_hf_core_repo};
pub use self::downloads::{
    delete_local_model, download_event_to_json, start_core_push, start_download,
};
#[cfg(test)]
pub use self::ignition::{HfProbeSummary, IgnitionCommandSpec};
pub use self::ignition::{
    IgnitionValidateRequest, collect_node_candidates, compute_ignition_placements,
    validate_ignition_model,
};
#[cfg(test)]
pub use self::ignition_runner::IgnitionStateKind;
pub use self::ignition_runner::{
    IgnitionBuildRequest, IgnitionCancelRequest, IgnitionHelpQuery, ignition_event_to_json,
    probe_ignition_recipe_help, start_ignition_build,
};
pub use self::inventory::{get_storage_inventory, is_network_fs, statvfs_bytes};
pub use self::recipes::get_recipe_catalog;
pub use self::relocate::{RelocateCoreRequest, RelocateOutcome, relocate_local_core};
pub use self::trust::inspect_core_trust;
pub use self::types::{
    CatalogError, CatalogState, CorePushRequest, DeleteModelRequest, DownloadMode, DownloadRequest,
    DownloadState,
};

use self::cores::{classify_core_branch, core_dir_name, format_diffusion_export_command};
use self::downloads::{audit_catalog, is_valid_dir_name, is_valid_hf_repo, is_valid_revision};
use self::inventory::{
    DirWalkCap, DirWalkStats, compute_dir_fingerprint, default_dir_name, file_sha256_hex,
    looks_like_flare_core_repo, read_local_hf_commit, read_sidecar, scan_dir_stats,
    scan_local_dirs,
};
use self::recipes::{fetch_text, format_hf_command, recipe_modality_index};
use self::trust::{check_dir_unused_by_running_groups, parse_publisher_json};
use self::types::{
    CachedCoreCatalog, CachedFetch, CatalogResponse, CoreBranchVariant, CoreCatalogResponse,
    CoreRepoEntry, CoreSourceStatus, DiffedEntry, DownloadEvent, DownloadJob, DownloadSidecar,
    DownloadTarget, DraftCheckpoint, JobSlotEvent, LocalModelDir, PersistedJobSlot, RawRecipeEntry,
    RecipeCatalogItem, SourceStatus, job_slot_event_to_json,
};

#[cfg(test)]
use self::cores::{
    apply_recipe_modality, classify_core_local_status, core_variant_local_status,
    detect_cluster_hardware, evaluate_branch_compat, extract_per_node_mem_bytes,
    extract_readme_run_recommendations, infer_core_repo_modality, infer_recommended_tp,
    parse_hf_link,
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

/// True when `model` is the target directory or nested beneath it, comparing both lexical and
/// canonical paths so symlinked checkpoint directories are detected.
pub(super) async fn paths_overlap(model: &Path, target: &Path) -> bool {
    if model.starts_with(target) {
        return true;
    }
    let canon_model = tokio::fs::canonicalize(model).await.ok();
    let canon_target = tokio::fs::canonicalize(target).await.ok();
    match (canon_model, canon_target) {
        (Some(m), Some(t)) => m.starts_with(&t) || m.starts_with(target),
        (Some(m), None) => m.starts_with(target),
        _ => false,
    }
}
