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

pub use self::cores::{get_core_catalog, inspect_hf_core_repo, search_flare_models};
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
    CapturedDraftDepthSpec, CatalogError, CatalogModelsSearchResponse, CatalogState,
    CoreDescribeRequest, CoreDescribeResponse, CorePushRequest, DeleteModelRequest, DownloadMode,
    DownloadRequest, DownloadState, ReasoningEffortSpec,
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
    RecipeCatalogItem, SourceStatus, UpstreamModelsSearchOutput, job_slot_event_to_json,
};

#[cfg(test)]
use self::cores::{
    apply_recipe_modality, classify_core_local_status, core_variant_local_status,
    detect_cluster_hardware, detect_cluster_hardware_detail, evaluate_branch_compat,
    extract_per_node_mem_bytes, extract_readme_run_recommendations, infer_core_repo_modality,
    infer_recommended_tp, parse_hf_link, search_flare_models_with_timeout,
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

// ---- Offline Local Core Inspection (`flare inspect <CORE> --frontend --json`) ------------------

const CORE_DESCRIBE_TIMEOUT: Duration = Duration::from_secs(15);
const MAX_CORE_DESCRIBE_BYTES: usize = 2 * 1024 * 1024;
pub(crate) const REMOTE_CONTAINMENT_EXIT_CODE: i32 = 40;

fn is_valid_deployment_id(raw: &str) -> bool {
    !raw.is_empty()
        && raw.len() <= 128
        && !raw.starts_with('-')
        && !raw.contains("..")
        && raw
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b':'))
}

pub(crate) fn allowed_core_inspection_roots(app: &App) -> Vec<PathBuf> {
    let mut roots = vec![
        app.config.catalog.effective_cores_dir(),
        CatalogConfig::flare_core_cache_dir(),
    ];
    if let Some(ref mount) = app.config.topology.shared_models_mount {
        roots.push(mount.clone());
    }
    roots
}

pub(crate) fn remote_core_inspection_roots(app: &App) -> Vec<PathBuf> {
    let mut roots = allowed_core_inspection_roots(app);
    let tilde_cache = PathBuf::from("~/.cache/flare/cores");
    if !roots.contains(&tilde_cache) {
        roots.push(tilde_cache);
    }
    roots
}

/// Return `true` when `raw` is a valid Hugging Face core reference `owner/repo[@revision]`
/// (`<= 256` bytes, no `..`, no control characters, valid repo and optional revision).
pub(crate) fn is_valid_hf_core_ref(raw: &str) -> bool {
    if raw.is_empty()
        || raw.len() > 256
        || raw.starts_with('-')
        || raw.starts_with('/')
        || raw.contains("..")
        || raw.contains('\\')
        || raw.chars().any(char::is_control)
    {
        return false;
    }
    let (repo, rev_opt) = match raw.split_once('@') {
        Some((r, rev)) => (r, Some(rev)),
        None => (raw, None),
    };
    if !is_valid_hf_repo(repo) {
        return false;
    }
    if let Some(rev) = rev_opt
        && !is_valid_revision(rev)
    {
        return false;
    }
    true
}

/// Validate a core reference for read-scoped offline inspection (`flare inspect`, `flare plan`).
/// Accepts `ORG/MODEL[@REV]` or an absolute path contained under `[catalog].cores_dir`,
/// `~/.cache/flare/cores`, or `[topology].shared_models_mount` (verifying canonical symlink
/// containment when `run_locally` is true). When `strip_node_prefix` is true, strips an optional
/// `<node>:` prefix before validating the resulting absolute path against allowed roots.
pub(crate) async fn validate_contained_core_ref(
    app: &App,
    raw: &str,
    run_locally: bool,
    strip_node_prefix: bool,
) -> Result<String, CatalogError> {
    let mut trimmed = raw.trim();
    if strip_node_prefix
        && let Some((prefix, rest)) = trimmed.split_once(':')
        && rest.starts_with('/')
        && !rest.starts_with("//")
        && crate::control::is_safe_token(prefix, false)
    {
        trimmed = rest;
    }
    if trimmed.is_empty()
        || trimmed.len() > 256
        || trimmed.starts_with('-')
        || trimmed.contains("..")
        || trimmed.contains('\\')
        || raw.chars().any(char::is_control)
        || !trimmed
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'/' | b'@'))
    {
        return Err(CatalogError::BadRequest(format!(
            "invalid core reference '{raw}'"
        )));
    }

    if trimmed.starts_with('/') {
        let allowed_roots = allowed_core_inspection_roots(app);
        let target = Path::new(trimmed);
        let lex_ok = allowed_roots
            .iter()
            .any(|root| !root.as_os_str().is_empty() && target.starts_with(root));
        if !lex_ok {
            return Err(CatalogError::BadRequest(
                "absolute core path must reside under configured cores_dir, Flare core cache, or shared_models_mount"
                    .into(),
            ));
        }
        if run_locally && tokio::fs::metadata(target).await.is_ok() {
            let mut canon_roots = Vec::new();
            for root in &allowed_roots {
                if let Ok(c) = tokio::fs::canonicalize(root).await {
                    canon_roots.push(c);
                }
            }
            let canon_target = tokio::fs::canonicalize(target)
                .await
                .map_err(|_| CatalogError::BadRequest("cannot resolve local core path".into()))?;
            if !canon_roots.iter().any(|r| canon_target.starts_with(r)) {
                return Err(CatalogError::BadRequest(
                    "absolute core path escapes configured storage roots".into(),
                ));
            }
        }
        return Ok(trimmed.to_owned());
    }

    // Must be `ORG/MODEL[@REV]`.
    let (repo, rev_opt) = match trimmed.split_once('@') {
        Some((r, rev)) => (r, Some(rev)),
        None => (trimmed, None),
    };
    if !is_valid_hf_repo(repo) {
        return Err(CatalogError::BadRequest(format!(
            "invalid core reference '{trimmed}' (expected ORG/MODEL[@REV] or contained absolute path)"
        )));
    }
    if let Some(rev) = rev_opt
        && !is_valid_revision(rev)
    {
        return Err(CatalogError::BadRequest(format!(
            "invalid revision '{rev}' in core reference '{trimmed}'"
        )));
    }
    Ok(trimmed.to_owned())
}

/// Build a shell-safe remote `flare` command using a constant script and positional parameters.
/// When `core_path` is `Some(abs_path)`, resolves `realpath -e -- "$core"` on the remote peer and
/// verifies the canonical target stays within `allowed_roots` before `exec "$BIN" "$@"`, exiting
/// with status `40` on symlink escape or unresolvable path.
pub(crate) fn build_remote_flare_cmdline_with_containment(
    args: &[String],
    core_path: Option<&str>,
    allowed_roots: &[PathBuf],
) -> String {
    const SCRIPT: &str = r#"core="$1"; nroots="$2"; shift 2;
if [ -n "$core" ]; then
  real_core="$(realpath -e -- "$core")" || { echo "cannot resolve remote core path" >&2; exit 40; };
  ok=0; i=0;
  while [ "$i" -lt "$nroots" ]; do
    r="$1"; shift; i=$((i + 1));
    case "$r" in
      "~") r="$HOME" ;;
      "~/"*) r="$HOME/${r#\~/}" ;;
    esac;
    real_r="$(realpath -m -- "$r" 2>/dev/null || printf '%s' "$r")";
    real_r="${real_r%/}";
    if [ -n "$real_r" ]; then
      case "$real_core" in
        "$real_r"|"$real_r"/*) ok=1 ;;
      esac;
    fi;
  done;
  if [ "$ok" -ne 1 ]; then
    echo "remote core path escapes allowed storage roots" >&2;
    exit 40;
  fi;
else
  shift "$nroots";
fi;
if [ -x "$HOME/.local/bin/flare" ]; then BIN="$HOME/.local/bin/flare";
elif command -v flare >/dev/null 2>&1; then BIN="flare";
else echo "flare binary not found on peer" >&2; exit 127; fi;
exec "$BIN" "$@""#;

    let mut argv = Vec::with_capacity(args.len() + allowed_roots.len() + 6);
    argv.push("bash".to_owned());
    argv.push("-lc".to_owned());
    argv.push(SCRIPT.to_owned());
    argv.push("_".to_owned());
    argv.push(core_path.unwrap_or("").to_owned());
    argv.push(allowed_roots.len().to_string());
    for root in allowed_roots {
        argv.push(root.to_string_lossy().into_owned());
    }
    argv.extend(args.iter().cloned());
    crate::util::shell_join(&argv)
}

async fn run_flare_inspect_cmd(
    app: &App,
    target_node: &str,
    run_locally: bool,
    core: &str,
    args: &[String],
) -> Result<crate::proc_runner::BoundedOutput, CatalogError> {
    if run_locally {
        let mut cmd = Command::new(&app.flare.program);
        cmd.args(args);
        cmd.envs(app.flare.environment.iter().cloned());
        return match crate::proc_runner::run_bounded_output(
            cmd,
            CORE_DESCRIBE_TIMEOUT,
            MAX_CORE_DESCRIBE_BYTES,
        )
        .await
        {
            Ok(crate::proc_runner::BoundedOutcome::Exited(out)) => Ok(out),
            Ok(crate::proc_runner::BoundedOutcome::TimedOut) => {
                Err(CatalogError::GatewayTimeout(format!(
                    "flare inspect timed out after {}s",
                    CORE_DESCRIBE_TIMEOUT.as_secs()
                )))
            }
            Err(err) => Err(CatalogError::Internal(format!(
                "cannot run flare inspect: {err}"
            ))),
        };
    }

    let orbit_cfg = app.config.effective_orbit_config().map(Path::to_path_buf);
    let orbit_addrs =
        tokio::task::spawn_blocking(move || crate::ssh::load_orbit_addresses(orbit_cfg.as_deref()))
            .await
            .unwrap_or_default();
    let targets = crate::ssh::candidate_targets(target_node, &app.config.ssh, &orbit_addrs);
    let remote_roots = remote_core_inspection_roots(app);
    let remote_cmd = build_remote_flare_cmdline_with_containment(
        args,
        core.starts_with('/').then_some(core),
        &remote_roots,
    );
    let mut last_err = format!("cannot reach peer Spark '{target_node}' over SSH");
    for (idx, target) in targets.iter().enumerate() {
        let cmd = crate::ssh::build_peer_ssh_command(target, &remote_cmd, 10, false);
        match crate::proc_runner::run_bounded_output(
            cmd,
            CORE_DESCRIBE_TIMEOUT,
            MAX_CORE_DESCRIBE_BYTES,
        )
        .await
        {
            Ok(crate::proc_runner::BoundedOutcome::Exited(out)) => {
                if out.status.code() == Some(255) && idx + 1 < targets.len() {
                    last_err = format!("SSH transport to {target} failed (exit 255)");
                    continue;
                }
                return Ok(out);
            }
            Ok(crate::proc_runner::BoundedOutcome::TimedOut) => {
                return Err(CatalogError::GatewayTimeout(format!(
                    "flare inspect on '{target_node}' timed out after {}s",
                    CORE_DESCRIBE_TIMEOUT.as_secs()
                )));
            }
            Err(crate::proc_runner::RunError::Spawn(msg)) if idx + 1 < targets.len() => {
                last_err = format!("cannot spawn ssh to {target}: {msg}");
                continue;
            }
            Err(err) => {
                return Err(CatalogError::Internal(format!(
                    "cannot run flare inspect on '{target_node}': {err}"
                )));
            }
        }
    }
    Err(CatalogError::Internal(last_err))
}

fn extract_deployments_list(val: &Value) -> Vec<String> {
    let mut out = Vec::new();
    let Some(arr) = val.get("deployments").and_then(Value::as_array) else {
        return out;
    };
    for item in arr {
        let id = item
            .as_str()
            .or_else(|| item.get("id").and_then(Value::as_str))
            .or_else(|| item.get("name").and_then(Value::as_str));
        if let Some(s) = id.map(str::trim).filter(|s| !s.is_empty())
            && !out.iter().any(|existing| existing == s)
        {
            out.push(s.to_owned());
        }
    }
    out
}

fn parse_reasoning_effort(
    frontend: &Value,
    raw: &Value,
    reasoning: Option<&Value>,
) -> Option<ReasoningEffortSpec> {
    let candidate = frontend
        .get("reasoning_effort")
        .or_else(|| raw.get("reasoning_effort"))
        .or_else(|| {
            reasoning.and_then(|r| r.get("reasoning_effort").or_else(|| r.get("effort")))
        })?;
    let obj = candidate.as_object()?;
    let values: Vec<String> = obj
        .get("values")
        .and_then(Value::as_array)?
        .iter()
        .filter_map(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .collect();
    let default_value = obj
        .get("default_value")
        .or_else(|| obj.get("default"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);
    Some(ReasoningEffortSpec {
        values,
        default_value,
    })
}

fn parse_captured_draft_depths(raw: &Value, frontend: &Value) -> Vec<CapturedDraftDepthSpec> {
    let Some(arr) = raw
        .get("speculation")
        .and_then(|s| s.get("captured_draft_depths"))
        .and_then(Value::as_array)
        .or_else(|| {
            frontend
                .get("speculation")
                .and_then(|s| s.get("captured_draft_depths"))
                .and_then(Value::as_array)
        })
    else {
        return Vec::new();
    };
    let mut merged: BTreeMap<u32, BTreeSet<u64>> = BTreeMap::new();
    for item in arr {
        let Some(draft_tokens) = item
            .get("draft_tokens")
            .and_then(Value::as_u64)
            .and_then(|n| u32::try_from(n).ok())
            .filter(|&n| n > 0)
        else {
            continue;
        };
        let caps = merged.entry(draft_tokens).or_default();
        if let Some(arr_caps) = item.get("batch_capacities").and_then(Value::as_array) {
            for cap in arr_caps {
                if let Some(b) = cap.as_u64().filter(|&b| b > 0) {
                    caps.insert(b);
                }
            }
        }
    }
    merged
        .into_iter()
        .map(|(draft_tokens, caps)| CapturedDraftDepthSpec {
            draft_tokens,
            batch_capacities: caps.into_iter().collect(),
        })
        .collect()
}

/// Inspect a local/cached core offline via `flare inspect <CORE> --frontend --json` (and optional
/// `--deployment <ID>`), surfacing declared `reasoning_effort`, reasoning parser, and speech
/// frontend metadata without touching GPU/CUDA or trust stores.
pub async fn describe_local_core(
    app: &App,
    req: CoreDescribeRequest,
) -> Result<CoreDescribeResponse, CatalogError> {
    let local_node = app
        .config
        .topology
        .nodes
        .iter()
        .find(|n| crate::sys::is_local_node(n))
        .cloned()
        .unwrap_or_else(crate::sys::hostname_short);

    let (target_node, run_locally) =
        match req.node.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
            None => (local_node, true),
            Some(n) => {
                if !crate::control::is_safe_token(n, false) {
                    return Err(CatalogError::BadRequest(format!("invalid node name '{n}'")));
                }
                if crate::sys::is_local_node(n) {
                    (n.to_owned(), true)
                } else {
                    if !crate::api::is_known_cluster_node(app, n) {
                        return Err(CatalogError::BadRequest(format!(
                            "unknown cluster node '{n}'"
                        )));
                    }
                    (n.to_owned(), false)
                }
            }
        };

    let core = validate_contained_core_ref(app, &req.core, run_locally, false).await?;
    let mut selected_deployment = match req
        .deployment
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        Some(dep) => {
            if !is_valid_deployment_id(dep) {
                return Err(CatalogError::BadRequest(format!(
                    "invalid deployment '{dep}'"
                )));
            }
            Some(dep.to_owned())
        }
        None => None,
    };

    let mut args = vec![
        "inspect".to_owned(),
        core.clone(),
        "--frontend".to_owned(),
        "--json".to_owned(),
    ];
    if let Some(ref dep) = selected_deployment {
        args.push("--deployment".to_owned());
        args.push(dep.clone());
    }

    let mut out = run_flare_inspect_cmd(app, &target_node, run_locally, &core, &args).await?;
    let mut discovered_deployments: Vec<String> = Vec::new();

    if !out.status.success()
        && out.status.code() != Some(REMOTE_CONTAINMENT_EXIT_CODE)
        && selected_deployment.is_none()
    {
        let stderr = String::from_utf8_lossy(&out.stderr);
        if stderr.to_ascii_lowercase().contains("--deployment") {
            // Multi-deployment core: query deployment list via `--unverified` first (upstream
            // `ModelStore::inspect` requires `--unverified` to emit `deployments[].id` without
            // failing on the same `--deployment` ambiguity), then inspect the first deployment.
            let list_args = vec![
                "inspect".to_owned(),
                core.clone(),
                "--unverified".to_owned(),
                "--json".to_owned(),
            ];
            let list_out =
                run_flare_inspect_cmd(app, &target_node, run_locally, &core, &list_args).await?;
            if list_out.status.success()
                && let Ok(list_json) = serde_json::from_slice::<Value>(&list_out.stdout)
            {
                discovered_deployments = extract_deployments_list(&list_json);
                if let Some(first_dep) = discovered_deployments
                    .iter()
                    .find(|d| is_valid_deployment_id(d))
                    .cloned()
                {
                    selected_deployment = Some(first_dep.clone());
                    let retry_args = vec![
                        "inspect".to_owned(),
                        core.clone(),
                        "--frontend".to_owned(),
                        "--json".to_owned(),
                        "--deployment".to_owned(),
                        first_dep,
                    ];
                    out = run_flare_inspect_cmd(app, &target_node, run_locally, &core, &retry_args)
                        .await?;
                }
            }
        }
    }

    if !out.status.success() {
        let err_text = String::from_utf8_lossy(&out.stderr);
        let msg = err_text.trim();
        let detail = if msg.is_empty() {
            format!(
                "flare inspect exited with status {}",
                out.status
                    .code()
                    .map(|c| c.to_string())
                    .unwrap_or_else(|| "signal".into())
            )
        } else {
            msg.chars()
                .filter(|c| *c == '\n' || !c.is_control())
                .take(1024)
                .collect()
        };
        return Err(CatalogError::BadRequest(detail));
    }

    let raw: Value = serde_json::from_slice(&out.stdout)
        .map_err(|e| CatalogError::Internal(format!("flare inspect returned invalid JSON: {e}")))?;

    let frontend = raw.get("frontend").unwrap_or(&raw);
    let deployment = selected_deployment.or_else(|| {
        raw.get("deployment")
            .or_else(|| frontend.get("deployment"))
            .and_then(|v| {
                v.as_str()
                    .map(str::to_owned)
                    .or_else(|| v.get("id").and_then(Value::as_str).map(str::to_owned))
            })
    });
    let mut deployments = extract_deployments_list(&raw);
    if deployments.is_empty() {
        deployments = discovered_deployments;
    }
    if deployments.is_empty()
        && let Some(ref dep) = deployment
    {
        deployments.push(dep.clone());
    }

    let reasoning = frontend
        .get("reasoning")
        .or_else(|| raw.get("reasoning"))
        .filter(|v| !v.is_null())
        .cloned();
    let reasoning_effort = parse_reasoning_effort(frontend, &raw, reasoning.as_ref());
    let speech = frontend
        .get("speech")
        .or_else(|| raw.get("speech"))
        .filter(|v| !v.is_null())
        .cloned();
    let captured_draft_depths = parse_captured_draft_depths(&raw, frontend);

    Ok(CoreDescribeResponse {
        core,
        node: target_node,
        deployment,
        deployments,
        reasoning,
        reasoning_effort,
        speech,
        captured_draft_depths,
        raw,
    })
}
