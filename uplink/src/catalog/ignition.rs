//! Ignition core builder pipeline: model compatibility validation against configured recipe
//! sources (`main`, `diffusion`, and community forks), rough VRAM/disk/TP placement estimation,
//! structured `ignition` / `ignition-diffusion` command synthesis, and managed single-node or
//! multi-node (`TP > 1`) execution across cluster Sparks.

use std::collections::{BTreeSet, HashMap};
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::cores::{
    detect_cluster_hardware, encode_hf_revision, extract_node_mem_bytes, parse_hf_link,
};
use super::recipes::{build_draft_checkpoints, evaluate_local_checkpoint_status};
use super::*;

pub const DEFAULT_IGNITION_RENDEZVOUS_PORT: u16 = 29500;

/// Which Ignition CLI flavor compiles this recipe (`ignition` vs `ignition-diffusion`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum IgnitionKind {
    Llm,
    Diffusion,
}

impl IgnitionKind {
    pub fn binary_name(self) -> &'static str {
        match self {
            Self::Llm => "ignition",
            Self::Diffusion => "ignition-diffusion",
        }
    }

    pub fn from_modality(modality: Option<&str>) -> Self {
        match modality {
            Some("diffusion" | "omni") => Self::Diffusion,
            _ => Self::Llm,
        }
    }
}

// ---- Recipe Matching, Rough VRAM/Node Estimator & Command Builder ------------------------------

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IgnitionValidateRequest {
    /// Recipe alias (e.g. `qwen3.8-27b`), HF `org/repo`, `org/repo@sha`, or full HF URL.
    pub model: String,
    /// Optional explicit revision/SHA override (takes precedence over `@rev` in `model`).
    #[serde(default)]
    pub revision: Option<String>,
    /// Force a fresh recipe catalog fetch before validating.
    #[serde(default)]
    pub refresh: bool,
}

#[derive(Clone, Debug, Serialize)]
pub struct IgnitionRecipeMatch {
    #[serde(flatten)]
    pub entry: RawRecipeEntry,
    pub source_kind: &'static str,
    pub source_name: String,
    pub kind: IgnitionKind,
    pub revision_matches: bool,
    pub supports_single_node: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub draft_checkpoints: Vec<DraftCheckpoint>,
}

impl IgnitionRecipeMatch {
    fn from_diffed(diff: &DiffedEntry, rev_ok: bool, models_dir: &Path) -> Self {
        let e = &diff.entry;
        let kind = IgnitionKind::from_modality(e.modality.as_deref());
        let draft_checkpoints = build_draft_checkpoints(models_dir, &e.draft_repos);
        Self {
            entry: e.clone(),
            source_kind: diff.source_kind,
            source_name: diff.source_name.clone(),
            kind,
            revision_matches: rev_ok,
            supports_single_node: e.tp_sizes.is_empty() || e.tp_sizes.contains(&1),
            draft_checkpoints,
        }
    }
}

#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
pub struct IgnitionTpEstimate {
    pub tp_size: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub device_bytes_per_rank: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub estimated_peak_per_rank: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub usable_node_mem_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub headroom_bytes_per_rank: Option<i64>,
    /// `"fits"`, `"tight"`, `"exceeds_node_mem"`, `"exceeds_cluster"`, or `"unknown"`.
    pub verdict: &'static str,
    pub supported_by_recipe: bool,
    pub single_node_managed: bool,
}

#[derive(Clone, Debug, Serialize)]
pub struct IgnitionNodeCandidate {
    pub name: String,
    pub is_controller: bool,
    pub reachable: bool,
    pub idle: bool,
    pub ignition_busy: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub active_job_id: Option<u64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub busy_groups: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mem_total_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mem_free_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub disk_free_bytes: Option<u64>,
    pub recommended: bool,
}

#[derive(Clone, Debug, Serialize)]
pub struct MultiNodePreview {
    pub tp_size: u32,
    pub rank0_node: String,
    pub peer_nodes: Vec<String>,
    pub rendezvous: String,
    pub rank0_command: String,
    pub peer_commands: Vec<PeerJoinCommand>,
}

#[derive(Clone, Debug, Serialize)]
pub struct PeerJoinCommand {
    pub node: String,
    pub rank: u32,
    pub command: String,
}

#[derive(Clone, Debug, Serialize)]
pub struct HfProbeSummary {
    pub repository: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub resolved_sha: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub model_type: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub architectures: Vec<String>,
    /// Top-level Diffusers `model_index.json` `_class_name` (for native Diffusers checkpoints).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pipeline_class: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub weight_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

#[derive(Clone, Debug, Serialize)]
pub struct IgnitionValidateResponse {
    pub query: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub repository: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub requested_revision: Option<String>,
    /// `"ready"`, `"revision_mismatch"`, `"architecture_match"`,
    /// `"ambiguous_architecture"`, or `"unsupported"`.
    pub status: &'static str,
    pub summary: String,
    pub ignitable: bool,
    pub single_node_managed: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub primary_match: Option<IgnitionRecipeMatch>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub matches: Vec<IgnitionRecipeMatch>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub hf_probe: Option<HfProbeSummary>,
    /// `"recipe_device"`, `"recipe_stored"`, `"hf_weights"`, or `"unknown"`.
    pub memory_source: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub estimated_device_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub estimated_stored_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub per_node_mem_bytes: Option<u64>,
    pub cluster_nodes: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cluster_platform: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub recommended_tp: Option<u32>,
    /// `"fits_single_node"`, `"fits_multi_node"`, `"tight"`, `"exceeds_cluster"`, or `"unknown"`.
    pub fit_verdict: &'static str,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tp_estimates: Vec<IgnitionTpEstimate>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub local_checkpoint_dir: Option<PathBuf>,
    pub models_dir_shared: bool,
    pub local_status: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub installed_revision: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub local_config_sha256_match: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub default_single_node_command: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub multi_node_preview: Option<MultiNodePreview>,
    pub nodes: Vec<IgnitionNodeCandidate>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub warnings: Vec<String>,
}

// ---- Structured `ignition export` Command Builder ----------------------------------------------

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct IgnitionCommandSpec {
    /// Recipe alias (e.g. `qwen3.8-27b`), HF `org/repo[@rev]`, or local checkpoint dir under `models_dir`.
    pub model: String,
    /// `"llm"` (`ignition`) or `"diffusion"` (`ignition-diffusion`).
    pub kind: Option<IgnitionKind>,
    /// Target GPU indices passed to `--gpus` (default `"0"`).
    pub gpus: Option<String>,
    /// `--repo-id NAMESPACE/REPOSITORY` (optional local export namespace).
    pub repo_id: Option<String>,
    /// `--max-concurrency N`.
    pub max_concurrency: Option<u32>,
    /// `--prefill-chunk-size N` (must be a positive multiple of 64).
    pub prefill_chunk_size: Option<u32>,
    /// `--autotune-effort {off,default,audit}`.
    pub autotune_effort: Option<String>,
    /// `--compile-workers N` (>= 1).
    pub compile_workers: Option<u32>,
    /// `--lock-gpu-clocks`.
    pub lock_gpu_clocks: bool,
    /// `--reuse-weights`.
    pub reuse_weights: bool,
    /// `--no-weights`.
    pub no_weights: bool,
    /// `--verbose` (recommended on so SSE logs show per-phase progress).
    pub verbose: bool,
    /// `--transfer-streams N` (1..=64; checkpoint & export fabric TCP streams per peer on TP > 1).
    pub transfer_streams: Option<u32>,
    /// `--tp N[,N...]` (optional unified multi-TP sizes to export into one shared core).
    pub tp: Vec<u32>,
    /// `--fail-on-divergence` (fail unified multi-TP export if tensors diverge across deployments).
    pub fail_on_divergence: bool,
    /// Validated recipe-specific extra `--flag [value]` tokens (e.g. `--mtp-draft-tokens 7`).
    pub extra_args: Vec<String>,
}

#[derive(Clone, Debug, Serialize)]
pub struct BuiltIgnitionCommand {
    pub binary: &'static str,
    pub args: Vec<String>,
    pub display: String,
}

#[derive(Clone, Debug)]
pub(super) struct MultiNodeLaunchArgs<'a> {
    pub nodes: &'a [String],
    pub rendezvous: &'a str,
    pub roce_flag: Option<&'a str>,
    pub checkpoint_token_file: Option<&'a str>,
}

#[derive(Clone, Debug)]
pub(super) struct BuiltPeerCommand {
    pub node: String,
    pub rank: u32,
    pub args: Vec<String>,
    pub display: String,
}

#[derive(Clone, Debug)]
pub(super) struct BuiltMultiNodeIgnition {
    pub rank0: BuiltIgnitionCommand,
    pub peers: Vec<BuiltPeerCommand>,
}

#[derive(Clone, Debug, Serialize)]
pub struct IgnitionPlacementOption {
    pub tp_size: u32,
    pub nodes: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub roce_flag: Option<String>,
    pub transport_label: String,
}

fn is_safe_ignition_token(tok: &str) -> bool {
    !tok.is_empty()
        && tok.len() <= 256
        && tok.bytes().all(|b| {
            b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'/' | b':' | b',' | b'@')
        })
}

fn validate_gpus_list(raw: &str) -> Result<String, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty()
        || trimmed.len() > 32
        || !trimmed
            .bytes()
            .all(|b| b.is_ascii_digit() || b == b',' || b == b'-')
    {
        return Err(format!(
            "invalid --gpus value '{trimmed}' (expected indices like 0 or 0,1)"
        ));
    }
    if trimmed.starts_with(',')
        || trimmed.ends_with(',')
        || trimmed.starts_with('-')
        || trimmed.ends_with('-')
    {
        return Err(format!("invalid --gpus value '{trimmed}'"));
    }
    Ok(trimmed.to_owned())
}

pub(crate) fn validate_ignition_model_arg(
    raw: &str,
    allowed_models_dir: Option<&Path>,
) -> Result<String, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.len() > 256 {
        return Err("model must be 1..=256 characters".into());
    }
    if trimmed.starts_with('-') || trimmed.contains("..") {
        return Err(format!("invalid model '{trimmed}'"));
    }

    // Form 1: absolute local checkpoint path strictly inside `models_dir`.
    if trimmed.starts_with('/') {
        if !is_safe_ignition_token(trimmed) {
            return Err(format!("model '{trimmed}' contains disallowed characters"));
        }
        let Some(models_dir) = allowed_models_dir else {
            return Err("local checkpoint paths require a configured models_dir".into());
        };
        let target = Path::new(trimmed);
        if !target.starts_with(models_dir) || target == models_dir {
            return Err(format!(
                "local checkpoint path must be inside {}",
                models_dir.display()
            ));
        }
        if target.exists()
            && let (Ok(canon_root), Ok(canon_target)) = (
                std::fs::canonicalize(models_dir),
                std::fs::canonicalize(target),
            )
            && (!canon_target.starts_with(&canon_root) || canon_target == canon_root)
        {
            return Err(format!(
                "local checkpoint path escapes {}",
                models_dir.display()
            ));
        }
        return Ok(trimmed.to_owned());
    }

    // Form 2: Hugging Face repository `owner/repo[@rev]` (rejects relative filesystem paths like
    // `./dir`, `.ssh/authorized_keys`, or `a/b/c`).
    if trimmed.contains('/') {
        let (repo, rev_opt) = match trimmed.split_once('@') {
            Some((r, rev)) => (r, Some(rev)),
            None => (trimmed, None),
        };
        if !is_valid_hf_repo(repo) {
            return Err(format!(
                "invalid model repository '{trimmed}' (expected recipe alias, owner/repo[@rev], or path inside models_dir)"
            ));
        }
        if let Some(rev) = rev_opt
            && !is_valid_revision(rev)
        {
            return Err(format!("invalid revision '{rev}' in model '{trimmed}'"));
        }
        return Ok(trimmed.to_owned());
    }

    // Form 3: recipe alias (no `/`, must start with ASCII alphanumeric).
    let first_ok = trimmed
        .bytes()
        .next()
        .is_some_and(|b| b.is_ascii_alphanumeric());
    let chars_ok = trimmed
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'@'));
    if !first_ok || !chars_ok {
        return Err(format!("invalid recipe alias '{trimmed}'"));
    }
    Ok(trimmed.to_owned())
}

pub(crate) fn validate_ignition_extra_args(
    extra: &[String],
    args: &mut Vec<String>,
) -> Result<(), String> {
    if extra.len() > 48 {
        return Err("too many extra_args (max 48 tokens)".into());
    }
    // Block config/trust/output/multi-host/dedicated-field/no-op overrides in free-form extra_args.
    const BLOCKED_FLAGS: &[&str] = &[
        "--help",
        "--version",
        "--config",
        "--publisher-key",
        "--publisher-keys",
        "--official-source",
        "--repo-id",
        "--output",
        "--output-dir",
        "--cache-dir",
        "--core-dir",
        "--gpus",
        "--tuning-gpus",
        "--tp",
        "--fail-on-divergence",
        "--ranks",
        "--rendezvous",
        "--checkpoint-token-file",
        "--roce-ring",
        "--roce-chain",
        "--transfer-streams",
        "--max-concurrency",
        "--prefill-chunk-size",
        "--autotune-effort",
        "--compile-workers",
        "--lock-gpu-clocks",
        "--reuse-weights",
        "--no-weights",
        "--verbose",
    ];
    let mut expect_value_allowed = false;
    for raw in extra {
        let tok = raw.trim();
        if tok.is_empty() {
            continue;
        }
        if let Some(rest) = tok.strip_prefix("--") {
            let (flag_name, inline_val) = match rest.split_once('=') {
                Some((k, v)) => (k, Some(v)),
                None => (rest, None),
            };
            if flag_name.is_empty()
                || flag_name.len() > 64
                || !flag_name
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
            {
                return Err(format!("invalid custom flag '{tok}'"));
            }
            let full_flag = format!("--{flag_name}");
            if BLOCKED_FLAGS.contains(&full_flag.as_str()) || flag_name.starts_with("dangerously-")
            {
                return Err(format!(
                    "flag '{full_flag}' cannot be passed via extra_args (use its dedicated field)"
                ));
            }
            if let Some(val) = inline_val {
                if val.is_empty() || val.contains("..") || !is_safe_ignition_token(val) {
                    return Err(format!("invalid value in custom flag '{tok}'"));
                }
                expect_value_allowed = false;
            } else {
                expect_value_allowed = true;
            }
            args.push(tok.to_owned());
        } else {
            if !expect_value_allowed {
                return Err(format!(
                    "unexpected positional token '{tok}' in extra_args (custom args must start with --flag)"
                ));
            }
            let is_neg_number = tok.strip_prefix('-').is_some_and(|rest| {
                !rest.is_empty()
                    && rest.bytes().filter(|&b| b == b'.').count() <= 1
                    && rest.bytes().all(|b| b.is_ascii_digit() || b == b'.')
                    && rest.bytes().any(|b| b.is_ascii_digit())
            });
            if tok.contains("..")
                || (tok.starts_with('-') && !is_neg_number)
                || !is_safe_ignition_token(tok)
            {
                return Err(format!("invalid custom flag value '{tok}'"));
            }
            args.push(tok.to_owned());
            expect_value_allowed = false;
        }
    }
    Ok(())
}

/// Build validated `ignition export ...` or `ignition-diffusion export ...` argv for single-node
/// execution (never invokes a shell for argument parsing).
pub fn build_ignition_command(
    spec: &IgnitionCommandSpec,
    allowed_models_dir: Option<&Path>,
) -> Result<BuiltIgnitionCommand, String> {
    if spec.reuse_weights && spec.no_weights {
        return Err("reuse_weights and no_weights are mutually exclusive".into());
    }
    let kind = spec.kind.unwrap_or(IgnitionKind::Llm);
    let binary = kind.binary_name();
    let model = validate_ignition_model_arg(&spec.model, allowed_models_dir)?;

    let mut args = vec!["export".to_owned(), model];
    let gpus = match spec
        .gpus
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        Some(raw) => validate_gpus_list(raw)?,
        None => "0".to_owned(),
    };
    args.push("--gpus".to_owned());
    args.push(gpus);

    if let Some(repo_id) = spec
        .repo_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        if !is_valid_hf_repo(repo_id) {
            return Err(format!(
                "invalid --repo-id '{repo_id}' (expected namespace/repository)"
            ));
        }
        args.push("--repo-id".to_owned());
        args.push(repo_id.to_owned());
    }
    if let Some(mc) = spec.max_concurrency {
        if mc == 0 || mc > 4096 {
            return Err("max_concurrency must be between 1 and 4096".into());
        }
        args.push("--max-concurrency".to_owned());
        args.push(mc.to_string());
    }
    if let Some(chunk) = spec.prefill_chunk_size {
        if chunk == 0 || chunk % 64 != 0 || chunk > 1_048_576 {
            return Err("prefill_chunk_size must be a positive multiple of 64".into());
        }
        args.push("--prefill-chunk-size".to_owned());
        args.push(chunk.to_string());
    }
    if let Some(effort) = spec
        .autotune_effort
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        if !matches!(effort, "off" | "default" | "audit") {
            return Err(format!(
                "invalid autotune_effort '{effort}' (expected off, default, or audit)"
            ));
        }
        if effort != "default" {
            args.push("--autotune-effort".to_owned());
            args.push(effort.to_owned());
        }
    }
    if let Some(workers) = spec.compile_workers {
        if workers == 0 || workers > 256 {
            return Err("compile_workers must be between 1 and 256".into());
        }
        args.push("--compile-workers".to_owned());
        args.push(workers.to_string());
    }
    if spec.lock_gpu_clocks {
        args.push("--lock-gpu-clocks".to_owned());
    }
    if spec.reuse_weights {
        args.push("--reuse-weights".to_owned());
    }
    if spec.no_weights {
        args.push("--no-weights".to_owned());
    }
    if spec.verbose {
        args.push("--verbose".to_owned());
    }
    let mut distinct_tp_count = 0usize;
    if !spec.tp.is_empty() {
        let mut sizes = spec.tp.clone();
        sizes.sort_unstable();
        sizes.dedup();
        if sizes.iter().any(|&t| t == 0 || t > 64) {
            return Err("tp sizes must each be between 1 and 64".into());
        }
        distinct_tp_count = sizes.len();
        let csv = sizes
            .iter()
            .map(u32::to_string)
            .collect::<Vec<_>>()
            .join(",");
        args.push("--tp".to_owned());
        args.push(csv);
    }
    if spec.fail_on_divergence {
        if distinct_tp_count < 2 {
            return Err(
                "fail_on_divergence requires at least two distinct --tp sizes for unified multi-TP export"
                    .into(),
            );
        }
        args.push("--fail-on-divergence".to_owned());
    }
    if let Some(streams) = spec.transfer_streams {
        if !(1..=64).contains(&streams) {
            return Err("transfer_streams must be between 1 and 64".into());
        }
        args.push("--transfer-streams".to_owned());
        args.push(streams.to_string());
    }
    validate_ignition_extra_args(&spec.extra_args, &mut args)?;

    let mut full = Vec::with_capacity(args.len() + 1);
    full.push(binary.to_owned());
    full.extend(args.iter().cloned());
    let display = crate::util::shell_join(&full);

    Ok(BuiltIgnitionCommand {
        binary,
        args,
        display,
    })
}

fn validate_rendezvous_addr(raw: &str) -> Result<&str, String> {
    let trimmed = raw.trim();
    let Some((host, port_str)) = trimmed.rsplit_once(':') else {
        return Err(format!(
            "invalid rendezvous address '{raw}' (expected ADDR:PORT)"
        ));
    };
    let port: u16 = port_str
        .parse()
        .map_err(|_| format!("invalid rendezvous port in '{raw}'"))?;
    if port == 0 {
        return Err(format!("rendezvous port must be > 0 in '{raw}'"));
    }
    if host.is_empty()
        || host.len() > 128
        || !host
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-'))
    {
        return Err(format!("invalid rendezvous host in '{raw}'"));
    }
    Ok(trimmed)
}

pub(super) fn validate_checkpoint_token_path(raw: &str) -> Result<String, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty()
        || trimmed.len() > 256
        || !trimmed.starts_with('/')
        || trimmed.contains("..")
        || raw.chars().any(char::is_control)
        || !is_safe_ignition_token(trimmed)
    {
        return Err(format!("invalid checkpoint_token_file path '{raw}'"));
    }
    Ok(trimmed.to_owned())
}

pub(super) fn append_checkpoint_token_to_export_args(
    args: &mut Vec<String>,
    token_path: &str,
) -> Result<(), String> {
    let valid = validate_checkpoint_token_path(token_path)?;
    args.push("--checkpoint-token-file".to_owned());
    args.push(valid);
    Ok(())
}

pub(super) fn insert_checkpoint_token_in_join_args(
    args: &mut Vec<String>,
    token_path: &str,
) -> Result<(), String> {
    let valid = validate_checkpoint_token_path(token_path)?;
    // Place `--checkpoint-token-file PATH` immediately before the trailing positional `ADDR:PORT`.
    let insert_at = args.len().saturating_sub(1);
    args.insert(insert_at, valid);
    args.insert(insert_at, "--checkpoint-token-file".to_owned());
    Ok(())
}

/// Build validated Rank 0 `export` argv plus peer `join` argvs for single- or multi-node runs.
/// Matches `.venv/bin/ignition join --help` and `.venv/bin/ignition-diffusion join --help`:
///   `<bin> join --rank R --ranks N [--gpu INDEX] [--checkpoint-token-file PATH] ADDR:PORT`
pub(super) fn build_ignition_rank0_and_peer_commands(
    spec: &IgnitionCommandSpec,
    allowed_models_dir: Option<&Path>,
    multi: Option<MultiNodeLaunchArgs<'_>>,
) -> Result<BuiltMultiNodeIgnition, String> {
    let mut rank0 = build_ignition_command(spec, allowed_models_dir)?;
    let Some(m) = multi else {
        return Ok(BuiltMultiNodeIgnition {
            rank0,
            peers: Vec::new(),
        });
    };
    if m.nodes.len() < 2 {
        return Err("multi-node Ignition requires at least 2 target nodes".into());
    }
    let rendezvous = validate_rendezvous_addr(m.rendezvous)?;
    let validated_token_path = match m.checkpoint_token_file {
        Some(raw) => Some(validate_checkpoint_token_path(raw)?),
        None => None,
    };
    let ranks_str = m.nodes.len().to_string();

    // Insert multi-host flags before any trailing custom `extra_args`? Appending after base
    // options works for argparse on `ignition export`, and keeping them explicit keeps argv clean.
    rank0.args.push("--ranks".to_owned());
    rank0.args.push(ranks_str.clone());
    rank0.args.push("--rendezvous".to_owned());
    rank0.args.push(rendezvous.to_owned());
    if let Some(flag) = m.roce_flag {
        if !matches!(flag, "--roce-ring" | "--roce-chain") {
            return Err(format!("unsupported RoCE flag '{flag}'"));
        }
        rank0.args.push(flag.to_owned());
    }
    if let Some(ref tok) = validated_token_path {
        rank0.args.push("--checkpoint-token-file".to_owned());
        rank0.args.push(tok.clone());
    }
    let mut full_r0 = Vec::with_capacity(rank0.args.len() + 1);
    full_r0.push(rank0.binary.to_owned());
    full_r0.extend(rank0.args.iter().cloned());
    rank0.display = crate::util::shell_join(&full_r0);

    // Peer `join` accepts `--gpu INDEX` (single GPU index, defaulting to 0 on DGX Spark).
    let peer_gpu = spec
        .gpus
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit()))
        .unwrap_or("0");

    let mut peers = Vec::with_capacity(m.nodes.len() - 1);
    for (idx, peer_node) in m.nodes[1..].iter().enumerate() {
        let rank = (idx + 1) as u32;
        let mut p_args = vec![
            "join".to_owned(),
            "--rank".to_owned(),
            rank.to_string(),
            "--ranks".to_owned(),
            ranks_str.clone(),
        ];
        if peer_gpu != "0" {
            p_args.push("--gpu".to_owned());
            p_args.push(peer_gpu.to_owned());
        }
        if let Some(ref tok) = validated_token_path {
            p_args.push("--checkpoint-token-file".to_owned());
            p_args.push(tok.clone());
        }
        p_args.push(rendezvous.to_owned());
        let mut full_p = Vec::with_capacity(p_args.len() + 1);
        full_p.push(rank0.binary.to_owned());
        full_p.extend(p_args.iter().cloned());
        peers.push(BuiltPeerCommand {
            node: peer_node.clone(),
            rank,
            display: crate::util::shell_join(&full_p),
            args: p_args,
        });
    }

    Ok(BuiltMultiNodeIgnition { rank0, peers })
}

fn is_loopback_or_unspecified_host(raw: &str) -> bool {
    let trimmed = raw
        .trim()
        .trim_start_matches('[')
        .trim_end_matches(']')
        .trim_end_matches('.');
    if trimmed.eq_ignore_ascii_case("localhost")
        || trimmed.to_ascii_lowercase().ends_with(".localhost")
    {
        return true;
    }
    trimmed
        .parse::<std::net::IpAddr>()
        .is_ok_and(|ip| ip.is_loopback() || ip.is_unspecified())
}

fn is_routable_rendezvous_host(raw: &str) -> bool {
    let host = raw.trim();
    !host.is_empty()
        && !host.contains(':')
        && !host
            .chars()
            .any(|c| c.is_whitespace() || c == '/' || c == '\\')
        && !is_loopback_or_unspecified_host(host)
}

/// Resolve a routable IPv4 or hostname rendezvous address for Rank 0 so remote peer ranks can
/// connect to `ADDR:PORT`. Skips loopback (`127.0.0.0/8`, `::1`, `localhost`), unspecified
/// (`0.0.0.0`, `::`), and IPv6 literals from `orbit.toml`, falling back to `public_host` and
/// the controller's LAN IP when Rank 0 is the local controller.
pub(super) fn resolve_rank0_rendezvous_host(
    rank0_node: &str,
    rank0_is_controller: bool,
    orbit_addrs: &HashMap<String, String>,
    public_host: Option<&str>,
    lan_ip: Option<&str>,
) -> Result<String, String> {
    if let Some((_, addr)) = orbit_addrs
        .iter()
        .find(|(k, v)| k.eq_ignore_ascii_case(rank0_node) && is_routable_rendezvous_host(v))
    {
        return Ok(addr.trim().to_owned());
    }
    if rank0_is_controller
        && let Some((_, addr)) = orbit_addrs
            .iter()
            .find(|(k, v)| crate::sys::is_local_node(k) && is_routable_rendezvous_host(v))
    {
        return Ok(addr.trim().to_owned());
    }
    if rank0_is_controller {
        if let Some(host) = public_host.filter(|h| is_routable_rendezvous_host(h)) {
            return Ok(host.trim().to_owned());
        }
        if let Some(ip) = lan_ip.filter(|ip| is_routable_rendezvous_host(ip)) {
            return Ok(ip.trim().to_owned());
        }
    }
    if is_routable_rendezvous_host(rank0_node) {
        return Ok(rank0_node.trim().to_owned());
    }
    Err(format!(
        "cannot resolve a non-loopback IPv4/hostname rendezvous address for Rank 0 node '{rank0_node}'; configure a routable address in orbit.toml or public_host in uplink.toml"
    ))
}

/// Build copyable Rank 0 + peer `ignition join` commands for multi-node recipes (`TP > 1`).
fn build_multi_node_preview(
    kind: IgnitionKind,
    model: &str,
    tp_size: u32,
    ordered_nodes: &[String],
    rank0_addr: &str,
    roce_flag: Option<&str>,
) -> Option<MultiNodePreview> {
    if tp_size <= 1 || ordered_nodes.len() < tp_size as usize {
        return None;
    }
    let binary = kind.binary_name();
    let rank0_node = ordered_nodes[0].clone();
    let peer_nodes: Vec<String> = ordered_nodes[1..tp_size as usize].to_vec();
    let rendezvous = format!("{rank0_addr}:{DEFAULT_IGNITION_RENDEZVOUS_PORT}");

    let mut r0 = vec![
        binary.to_owned(),
        "export".to_owned(),
        model.to_owned(),
        "--ranks".to_owned(),
        tp_size.to_string(),
        "--rendezvous".to_owned(),
        rendezvous.clone(),
        "--gpus".to_owned(),
        "0".to_owned(),
    ];
    if let Some(flag) = roce_flag
        && matches!(flag, "--roce-ring" | "--roce-chain")
    {
        r0.push(flag.to_owned());
    }
    r0.push("--verbose".to_owned());

    let peer_commands = peer_nodes
        .iter()
        .enumerate()
        .map(|(idx, node)| {
            let rank = (idx + 1) as u32;
            let cmd = crate::util::shell_join(&[
                binary.to_owned(),
                "join".to_owned(),
                "--rank".to_owned(),
                rank.to_string(),
                "--ranks".to_owned(),
                tp_size.to_string(),
                rendezvous.clone(),
            ]);
            PeerJoinCommand {
                node: node.clone(),
                rank,
                command: cmd,
            }
        })
        .collect();

    Some(MultiNodePreview {
        tp_size,
        rank0_node,
        peer_nodes,
        rendezvous,
        rank0_command: crate::util::shell_join(&r0),
        peer_commands,
    })
}

// ---- Pure Recipe Matching & Rough VRAM Estimation ----------------------------------------------

#[derive(Clone)]
pub(super) struct RecipeMatchResult {
    pub parsed_repo: Option<String>,
    pub requested_revision: Option<String>,
    pub matches: Vec<(DiffedEntry, bool)>,
}

pub(super) fn match_recipes(
    model_input: &str,
    explicit_rev: Option<&str>,
    diffed: &[DiffedEntry],
) -> RecipeMatchResult {
    let trimmed = model_input.trim();
    let explicit_clean = explicit_rev
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);

    // 1. Direct recipe alias match (case-insensitive) when input has no `/`.
    if !trimmed.contains('/') {
        let (alias_part, at_rev) = match trimmed.split_once('@') {
            Some((a, r)) if !r.is_empty() => (a.trim(), Some(r.trim().to_owned())),
            _ => (trimmed, None),
        };
        let req_rev = explicit_clean.or(at_rev);
        let mut hits: Vec<(DiffedEntry, bool)> = diffed
            .iter()
            .filter(|d| {
                d.entry.alias.eq_ignore_ascii_case(alias_part)
                    || d.entry.recipe.eq_ignore_ascii_case(alias_part)
            })
            .map(|d| {
                let rev_ok = req_rev
                    .as_deref()
                    .is_none_or(|r| r.eq_ignore_ascii_case(&d.entry.revision));
                (d.clone(), rev_ok)
            })
            .collect();
        sort_recipe_matches(&mut hits);
        let parsed_repo = hits.first().map(|(d, _)| d.entry.repository.clone());
        return RecipeMatchResult {
            parsed_repo,
            requested_revision: req_rev,
            matches: hits,
        };
    }

    // 2. Hugging Face URL / `org/repo[@rev]` match.
    let parsed = parse_hf_link(trimmed);
    let (parsed_repo, url_rev) = match parsed {
        Some((repo, rev)) => (Some(repo), rev),
        None => (None, None),
    };
    let req_rev = explicit_clean.or(url_rev);
    let Some(ref repo) = parsed_repo else {
        return RecipeMatchResult {
            parsed_repo: None,
            requested_revision: req_rev,
            matches: Vec::new(),
        };
    };

    let mut hits: Vec<(DiffedEntry, bool)> = diffed
        .iter()
        .filter(|d| d.entry.repository.eq_ignore_ascii_case(repo))
        .map(|d| {
            let rev_ok = req_rev
                .as_deref()
                .is_none_or(|r| r.eq_ignore_ascii_case(&d.entry.revision));
            (d.clone(), rev_ok)
        })
        .collect();
    sort_recipe_matches(&mut hits);
    RecipeMatchResult {
        parsed_repo,
        requested_revision: req_rev,
        matches: hits,
    }
}

fn sort_recipe_matches(hits: &mut [(DiffedEntry, bool)]) {
    // Prefer exact revision matches, then fork_override / fork_new over main, then TP1 support.
    hits.sort_by(|(a, a_rev), (b, b_rev)| {
        b_rev
            .cmp(a_rev)
            .then_with(|| source_priority(b.source_kind).cmp(&source_priority(a.source_kind)))
            .then_with(|| {
                b.entry
                    .tp_sizes
                    .contains(&1)
                    .cmp(&a.entry.tp_sizes.contains(&1))
            })
            .then_with(|| a.entry.alias.cmp(&b.entry.alias))
    });
}

/// Match a native Diffusers repository against recipe checkpoints strictly by its
/// `model_index.json` pipeline class. Text-model architecture families are not sufficient to
/// identify a recipe (the same family covers many sizes and fine-tunes).
fn match_recipes_by_architecture(
    probe: &HfProbeSummary,
    requested_revision: Option<&str>,
    diffed: &[DiffedEntry],
    models_dir: &Path,
) -> Vec<IgnitionRecipeMatch> {
    let Some(pipeline_class) = probe.pipeline_class.as_deref() else {
        return Vec::new();
    };
    let mut hits: Vec<(DiffedEntry, bool)> = diffed
        .iter()
        .filter(|diff| {
            diff.entry
                .architecture
                .as_deref()
                .is_some_and(|architecture| architecture.eq_ignore_ascii_case(pipeline_class))
        })
        .map(|diff| {
            let rev_ok = requested_revision
                .is_none_or(|revision| revision.eq_ignore_ascii_case(&diff.entry.revision));
            (diff.clone(), rev_ok)
        })
        .collect();
    sort_recipe_matches(&mut hits);
    hits.into_iter()
        .map(|(diff, rev_ok)| IgnitionRecipeMatch::from_diffed(&diff, rev_ok, models_dir))
        .collect()
}

fn source_priority(kind: &str) -> u8 {
    match kind {
        "fork_override" => 3,
        "fork_new" => 2,
        _ => 1,
    }
}

/// Compute rough per-TP VRAM & cluster fit estimates.
///
/// Accounts for Engram disk-offloaded layers (~70% memory-resident, matching `cores.rs`),
/// ~15% activation/CUDA-graph/KV-cache overhead during Ignition & serving, and an 85% usable
/// unified-RAM ceiling on GB10 nodes so the OS and driver stay healthy.
pub fn estimate_tp_placements(
    device_bytes: Option<u64>,
    stored_bytes: Option<u64>,
    has_engram: bool,
    recipe_tp_sizes: &[u32],
    per_node_mem_bytes: Option<u64>,
    cluster_node_count: usize,
) -> (Vec<IgnitionTpEstimate>, Option<u32>, &'static str) {
    let base_bytes = device_bytes.or(stored_bytes);
    let usable_per_node = per_node_mem_bytes.map(|m| m.saturating_mul(85) / 100);

    let candidate_tps: Vec<u32> = if !recipe_tp_sizes.is_empty() {
        let mut s: Vec<u32> = recipe_tp_sizes
            .iter()
            .copied()
            .filter(|tp| (1..=64).contains(tp))
            .collect();
        s.sort_unstable();
        s.dedup();
        s
    } else {
        vec![1, 2, 4]
    };
    let recipe_set: BTreeSet<u32> = recipe_tp_sizes.iter().copied().collect();

    let mut estimates = Vec::with_capacity(candidate_tps.len());
    for tp in candidate_tps {
        let supported_by_recipe = recipe_set.is_empty() || recipe_set.contains(&tp);
        let resident_total = base_bytes.map(|total| {
            if has_engram && device_bytes.is_none() {
                total.saturating_mul(7) / 10
            } else {
                total
            }
        });
        let device_per_rank = resident_total.map(|t| t.div_ceil(u64::from(tp)));
        let peak_per_rank = device_per_rank.map(|d| d.saturating_mul(115) / 100);
        let headroom = match (usable_per_node, peak_per_rank) {
            (Some(usable), Some(peak)) => Some(usable as i64 - peak as i64),
            _ => None,
        };
        let verdict = if cluster_node_count > 0 && (tp as usize) > cluster_node_count {
            "exceeds_cluster"
        } else if let (Some(usable), Some(peak)) = (usable_per_node, peak_per_rank) {
            if peak > usable {
                "exceeds_node_mem"
            } else if peak.saturating_mul(100) <= usable.saturating_mul(80) {
                "fits"
            } else {
                "tight"
            }
        } else {
            "unknown"
        };
        estimates.push(IgnitionTpEstimate {
            tp_size: tp,
            device_bytes_per_rank: device_per_rank,
            estimated_peak_per_rank: peak_per_rank,
            usable_node_mem_bytes: usable_per_node,
            headroom_bytes_per_rank: headroom,
            verdict,
            supported_by_recipe,
            single_node_managed: tp == 1,
        });
    }

    let recommended = estimates
        .iter()
        .find(|e| e.verdict == "fits")
        .or_else(|| estimates.iter().find(|e| e.verdict == "tight"))
        .or_else(|| {
            estimates
                .iter()
                .find(|e| e.verdict == "unknown" && e.tp_size as usize <= cluster_node_count.max(1))
        })
        .map(|e| e.tp_size);

    let fit_verdict = match estimates
        .iter()
        .find(|e| Some(e.tp_size) == recommended)
        .map(|e| (e.tp_size, e.verdict))
    {
        Some((1, "fits")) => "fits_single_node",
        Some((tp, "fits")) if tp > 1 => "fits_multi_node",
        Some((_, "tight")) => "tight",
        Some((_, "unknown")) => "unknown",
        _ if estimates.is_empty() => "unknown",
        _ => "exceeds_cluster",
    };

    (estimates, recommended, fit_verdict)
}

async fn probe_hf_model_metadata_for_app(
    app: &App,
    repo: &str,
    rev: Option<&str>,
) -> HfProbeSummary {
    #[cfg(test)]
    {
        let hook = app
            .catalog
            .hf_probe_override
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        if let Some(hook) = hook {
            return hook(repo, rev);
        }
    }
    #[cfg(not(test))]
    let _ = app;
    probe_hf_model_metadata(repo, rev).await
}

async fn probe_hf_model_metadata(repo: &str, rev: Option<&str>) -> HfProbeSummary {
    let rev_seg = rev
        .filter(|r| is_valid_revision(r))
        .map(|r| format!("/revision/{}", encode_hf_revision(r)))
        .unwrap_or_default();
    let api_url = format!("https://huggingface.co/api/models/{repo}{rev_seg}?blobs=true");
    let text = match fetch_text(&api_url).await {
        Ok(t) => t,
        Err(err) => return HfProbeSummary::failed(repo, err),
    };
    let val: Value = match serde_json::from_str(&text) {
        Ok(v) => v,
        Err(err) => {
            return HfProbeSummary::failed(repo, format!("invalid HF API JSON: {err}"));
        }
    };
    parse_hf_probe_json(repo, &val)
}

impl HfProbeSummary {
    fn failed(repo: &str, error: String) -> Self {
        Self {
            repository: repo.to_owned(),
            resolved_sha: None,
            model_type: None,
            architectures: Vec::new(),
            pipeline_class: None,
            weight_bytes: None,
            error: Some(error),
        }
    }
}

fn parse_hf_probe_json(repo: &str, val: &Value) -> HfProbeSummary {
    let resolved_sha = val["sha"].as_str().map(str::to_owned);
    let model_type = val["config"]["model_type"].as_str().map(str::to_owned);
    let architectures: Vec<String> = val["config"]["architectures"]
        .as_array()
        .map(|arr| {
            arr.iter()
                .filter_map(|v| v.as_str().map(str::to_owned))
                .collect()
        })
        .unwrap_or_default();
    let pipeline_class = val["config"]["_class_name"]
        .as_str()
        .filter(|value| !value.trim().is_empty())
        .map(str::to_owned);

    // Sum `.safetensors` (or `.bin` fallback) sizes from `siblings` when present.
    let mut safetensor_bytes: u64 = 0;
    let mut bin_bytes: u64 = 0;
    if let Some(siblings) = val["siblings"].as_array() {
        for s in siblings {
            let fname = s["rfilename"].as_str().unwrap_or("");
            let size = s["lfs"]["size"]
                .as_u64()
                .or_else(|| s["size"].as_u64())
                .unwrap_or(0);
            if fname.ends_with(".safetensors") {
                safetensor_bytes = safetensor_bytes.saturating_add(size);
            } else if fname.ends_with(".bin") {
                bin_bytes = bin_bytes.saturating_add(size);
            }
        }
    }
    let weight_bytes = if safetensor_bytes > 0 {
        Some(safetensor_bytes)
    } else if bin_bytes > 0 {
        Some(bin_bytes)
    } else {
        None
    };

    HfProbeSummary {
        repository: repo.to_owned(),
        resolved_sha,
        model_type,
        architectures,
        pipeline_class,
        weight_bytes,
        error: None,
    }
}

pub async fn collect_node_candidates(app: &App) -> Vec<IgnitionNodeCandidate> {
    let live = app.store.live();
    let ls = app.ls().await.ok();
    let status = app.status().await.ok();
    let active_ign_map = app.catalog.ignition.active_node_job_map();
    let local_host = crate::sys::hostname_short();
    let mut names: BTreeSet<String> = BTreeSet::new();
    if let Some(map) = live["nodes"].as_object() {
        names.extend(map.keys().cloned());
    }
    if let Some(ref ls) = ls {
        for n in &ls.nodes {
            names.insert(n.name.clone());
        }
    }
    if names.is_empty() {
        names.insert(local_host.clone());
    }

    let ordered = crate::control::ordered_topology_nodes(
        &app.config.topology,
        &names.into_iter().collect::<Vec<_>>(),
    );

    let mut out = Vec::with_capacity(ordered.len());
    let mut picked_recommended = false;
    for name in ordered {
        let is_controller = crate::sys::is_local_node(&name);
        let live_node = live["nodes"].get(&name);
        // Prefer authoritative Orbit `ls` reachability when present; default unknown non-local
        // nodes conservatively to `false` so unverified peers aren't marked idle/recommended.
        let reachable = ls
            .as_ref()
            .and_then(|l| l.nodes.iter().find(|n| n.name == name))
            .map(|n| n.reachable)
            .or_else(|| live_node.and_then(|n| n["reachable"].as_bool()))
            .unwrap_or(is_controller);
        let mut busy_groups: Vec<String> = ls
            .as_ref()
            .and_then(|l| l.nodes.iter().find(|n| n.name == name))
            .map(|n| {
                n.groups
                    .iter()
                    .filter(|g| g.running && !g.name.is_empty())
                    .map(|g| g.name.clone())
                    .collect()
            })
            .unwrap_or_default();
        busy_groups.sort();
        busy_groups.dedup();

        let mem_total_bytes = live_node.and_then(extract_node_mem_bytes);
        let mem_free_bytes = live_node.and_then(|n| {
            n["memory_free"]
                .as_u64()
                .or_else(|| n["host"]["mem_available_bytes"].as_u64())
                .or_else(|| {
                    let tot = n["memory_total"].as_u64()?;
                    let used = n["memory_used"].as_u64()?;
                    Some(tot.saturating_sub(used))
                })
        });
        let disk_free_bytes = status
            .as_ref()
            .and_then(|st| st.nodes.iter().find(|n| n.name == name))
            .and_then(|n| n.free_bytes);

        let active_job_id = active_ign_map
            .iter()
            .find(|(k, _)| crate::sys::same_spark_node(k, &name))
            .map(|(_, &id)| id);
        let ignition_busy = active_job_id.is_some();
        let idle = reachable && busy_groups.is_empty() && !ignition_busy;
        let recommended = idle && !picked_recommended;
        if recommended {
            picked_recommended = true;
        }
        out.push(IgnitionNodeCandidate {
            name,
            is_controller,
            reachable,
            idle,
            ignition_busy,
            active_job_id,
            busy_groups,
            mem_total_bytes,
            mem_free_bytes,
            disk_free_bytes,
            recommended,
        });
    }
    out
}

/// Compute all valid contiguous idle placements for every feasible TP size (`1..=nodes.len()`)
/// given the current cluster node candidates. Used by Aurora's stacked Ignition slot UI so
/// operators pick valid contiguous multi-Spark subsets with accurate RoCE transport labels.
pub fn compute_ignition_placements(
    topology: &crate::config::TopologyConfig,
    nodes: &[IgnitionNodeCandidate],
) -> Vec<IgnitionPlacementOption> {
    let all_names: Vec<String> = nodes.iter().map(|n| n.name.clone()).collect();
    let busy_names: Vec<String> = nodes
        .iter()
        .filter(|n| !n.idle)
        .map(|n| n.name.clone())
        .collect();
    let idle_count = nodes.iter().filter(|n| n.idle).count();
    let mut out = Vec::new();
    for tp in 1..=idle_count {
        let placements =
            crate::control::compute_placements(topology, &all_names, &busy_names, tp, &[]);
        for p in placements {
            let transport_label = match p.roce_flag.as_deref() {
                Some("--roce-ring") => "RoCE ring (--roce-ring)".to_owned(),
                Some("--roce-chain") => "RoCE chain (--roce-chain)".to_owned(),
                _ if tp == 1 => "Single Spark".to_owned(),
                _ => "Direct CX-7".to_owned(),
            };
            out.push(IgnitionPlacementOption {
                tp_size: tp as u32,
                nodes: p.nodes,
                roce_flag: p.roce_flag,
                transport_label,
            });
        }
    }
    out
}

pub(super) fn is_models_dir_shared(
    topology: &crate::config::TopologyConfig,
    models_dir: &Path,
) -> bool {
    let under_shared_mount = topology.shared_models_mount.as_ref().is_some_and(|mount| {
        models_dir.starts_with(mount)
            || fs::canonicalize(models_dir)
                .ok()
                .zip(fs::canonicalize(mount).ok())
                .is_some_and(|(m, sh)| m.starts_with(sh))
    });
    under_shared_mount || is_network_fs(models_dir) == Some(true)
}

/// Validate whether a model (by recipe alias, HF `org/repo[@sha]`, or URL) can be ignited in
/// configured upstream/fork recipes, estimate VRAM/TP fit, and build ready-to-run command previews.
pub async fn validate_ignition_model(
    app: &App,
    req: IgnitionValidateRequest,
) -> Result<IgnitionValidateResponse, CatalogError> {
    let query = req.model.trim().to_owned();
    if query.is_empty() || query.len() > 256 {
        return Err(CatalogError::BadRequest(
            "model must be a non-empty recipe alias, org/repo[@sha], or Hugging Face URL".into(),
        ));
    }
    if let Some(ref rev) = req.revision {
        let r = rev.trim();
        if !r.is_empty() && !is_valid_revision(r) {
            return Err(CatalogError::BadRequest(format!("invalid revision '{r}'")));
        }
    }

    let fetched = recipes::fetch_or_cached_recipes(app, req.refresh).await;
    let matched = match_recipes(&query, req.revision.as_deref(), &fetched.diffed);

    let cfg = app.config.catalog.clone();
    let mut recipe_matches: Vec<IgnitionRecipeMatch> = matched
        .matches
        .iter()
        .map(|(diff, rev_ok)| IgnitionRecipeMatch::from_diffed(diff, *rev_ok, &cfg.models_dir))
        .collect();

    let primary = recipe_matches.first().cloned();
    let effective_repo = primary
        .as_ref()
        .map(|m| m.entry.repository.clone())
        .or_else(|| matched.parsed_repo.clone());

    // Probe HF metadata when there is no recipe match (or when recipe omits byte sizes).
    let needs_hf_probe = match (&primary, &effective_repo) {
        (None, Some(_)) => true,
        (Some(p), Some(_)) => p.entry.device_bytes.is_none() && p.entry.stored_bytes.is_none(),
        _ => false,
    };
    let hf_probe = if needs_hf_probe && let Some(ref repo) = effective_repo {
        Some(
            probe_hf_model_metadata_for_app(app, repo, matched.requested_revision.as_deref()).await,
        )
    } else {
        None
    };
    // Native Diffusers checkpoints are resolved by `model_index.json` `_class_name`; match that
    // against recipe checkpoint architectures when the repository itself is not named in a
    // recipe. A family/pipeline match is presented for confirmation, never treated as ready.
    let mut architecture_candidates = Vec::new();
    if primary.is_none()
        && let Some(probe) = hf_probe.as_ref()
    {
        architecture_candidates = match_recipes_by_architecture(
            probe,
            matched.requested_revision.as_deref(),
            &fetched.diffed,
            &cfg.models_dir,
        );
        if !architecture_candidates.is_empty() {
            recipe_matches = architecture_candidates.clone();
        }
    }

    let (status, ignitable, summary) = match &primary {
        Some(p) if p.revision_matches => (
            "ready",
            true,
            format!(
                "Matched recipe '{}' ({}) from {} at revision {}",
                p.entry.alias, p.entry.served_model_name, p.source_name, p.entry.revision
            ),
        ),
        Some(p) => (
            "revision_mismatch",
            true,
            format!(
                "Repository {} matches recipe '{}' ({}), but recipe pins revision {} (requested {})",
                p.entry.repository,
                p.entry.alias,
                p.source_name,
                p.entry.revision,
                matched
                    .requested_revision
                    .as_deref()
                    .unwrap_or("unspecified")
            ),
        ),
        None if architecture_candidates.len() == 1 => {
            let candidate = &architecture_candidates[0];
            (
                "architecture_match",
                false,
                format!(
                    "Repository {} has native Diffusers pipeline class '{}', matching recipe '{}' ({}). Confirm an exact recipe or repository match before igniting.",
                    effective_repo.as_deref().unwrap_or(&query),
                    hf_probe
                        .as_ref()
                        .and_then(|probe| probe.pipeline_class.as_deref())
                        .unwrap_or("unknown"),
                    candidate.entry.alias,
                    candidate.source_name
                ),
            )
        }
        None if !architecture_candidates.is_empty() => {
            let aliases: Vec<String> = architecture_candidates
                .iter()
                .map(|candidate| format!("'{}' ({})", candidate.entry.alias, candidate.source_name))
                .collect();
            (
                "ambiguous_architecture",
                false,
                format!(
                    "Repository {} matches multiple recipes by native Diffusers pipeline class: {}. Add an explicit recipe or select one before igniting.",
                    effective_repo.as_deref().unwrap_or(&query),
                    aliases.join(", ")
                ),
            )
        }
        None => {
            let arch_hint = hf_probe
                .as_ref()
                .and_then(|h| {
                    h.architectures
                        .first()
                        .or(h.pipeline_class.as_ref())
                        .or(h.model_type.as_ref())
                })
                .map(|a| format!(" (HF architecture: {a})"))
                .unwrap_or_default();
            (
                "unsupported",
                false,
                format!(
                    "No recipe in configured sources matches '{query}'{arch_hint}. Add a recipe or fork in [[catalog.recipes]] before igniting."
                ),
            )
        }
    };

    let (memory_source, est_device, est_stored) = match &primary {
        Some(p) if p.entry.device_bytes.is_some() => {
            ("recipe_device", p.entry.device_bytes, p.entry.stored_bytes)
        }
        Some(p) if p.entry.stored_bytes.is_some() => {
            ("recipe_stored", p.entry.stored_bytes, p.entry.stored_bytes)
        }
        _ => match hf_probe.as_ref().and_then(|h| h.weight_bytes) {
            Some(bytes) => ("hf_weights", Some(bytes), Some(bytes)),
            None => ("unknown", None, None),
        },
    };

    let live = app.store.live();
    let (cluster_platform, _) = detect_cluster_hardware(&app.store);
    let per_node_mem_bytes = cores::extract_per_node_mem_bytes(&live);
    let nodes = collect_node_candidates(app).await;
    let cluster_nodes = nodes.len();

    let recipe_tps: Vec<u32> = primary
        .as_ref()
        .map(|p| p.entry.tp_sizes.clone())
        .unwrap_or_default();
    let has_engram = primary.as_ref().is_some_and(|p| p.entry.has_engram);
    let (tp_estimates, recommended_tp, fit_verdict) = estimate_tp_placements(
        est_device,
        est_stored,
        has_engram,
        &recipe_tps,
        per_node_mem_bytes,
        cluster_nodes,
    );

    // Evaluate local `models_dir` checkpoint status, `CONFIG_SHA256`, and NFS/shared status
    // strictly inside `spawn_blocking` so async workers never block on disk/NFS I/O.
    // Compare against the recipe's pinned revision whenever a recipe matched (not a mismatched
    // user-requested SHA).
    let expected_local_rev = primary
        .as_ref()
        .map(|p| p.entry.revision.clone())
        .or_else(|| matched.requested_revision.clone());
    let expected_cfg_sha = primary.as_ref().and_then(|p| p.entry.config_sha256.clone());
    let repo_for_scan = effective_repo.clone();
    let models_dir_for_scan = cfg.models_dir.clone();
    let topology_for_scan = app.config.topology.clone();
    let fallback_shared = topology_for_scan
        .shared_models_mount
        .as_ref()
        .is_some_and(|mount| models_dir_for_scan.starts_with(mount));
    let (
        local_checkpoint_dir,
        local_status,
        installed_revision,
        local_config_sha256_match,
        models_dir_shared,
    ) = tokio::task::spawn_blocking(move || {
        let shared = is_models_dir_shared(&topology_for_scan, &models_dir_for_scan);
        let Some(ref repo) = repo_for_scan else {
            return (None, "not_downloaded", None, None, shared);
        };
        let local_dirs = scan_local_dirs(&models_dir_for_scan);
        let dir_name = default_dir_name(repo);
        if let Some(local) = local_dirs.iter().find(|d| d.dir_name == dir_name) {
            let (st, sidecar_rev, cfg_match) = evaluate_local_checkpoint_status(
                local,
                expected_local_rev.as_deref(),
                expected_cfg_sha.as_deref(),
            );
            (Some(local.path.clone()), st, sidecar_rev, cfg_match, shared)
        } else {
            (None, "not_downloaded", None, None, shared)
        }
    })
    .await
    .unwrap_or((None, "not_downloaded", None, None, fallback_shared));

    let single_node_managed = primary.as_ref().is_some_and(|p| p.supports_single_node)
        && tp_estimates
            .iter()
            .find(|e| e.tp_size == 1)
            .is_none_or(|e| e.verdict != "exceeds_node_mem");

    let mut warnings = Vec::new();
    if status == "revision_mismatch" {
        warnings.push(
            "Requested revision differs from the recipe's pinned SHA; weight layout or config.json schema may differ."
                .to_owned(),
        );
    }
    if let Some(ref p) = primary
        && !p.supports_single_node
        && let Some(min_tp) = p.entry.tp_sizes.iter().copied().min()
        && (nodes.len() as u32) < min_tp
    {
        warnings.push(format!(
            "Recipe '{}' requires at least {min_tp} GPUs (supported TP: {}), but this cluster only has {} Spark node(s).",
            p.entry.alias,
            p.entry
                .tp_sizes
                .iter()
                .map(u32::to_string)
                .collect::<Vec<_>>()
                .join("/"),
            nodes.len(),
        ));
    }
    if fit_verdict == "tight" {
        warnings.push(
            "Estimated peak memory is above 80% of usable node RAM; close other GPU workloads before igniting."
                .to_owned(),
        );
    } else if fit_verdict == "exceeds_cluster" {
        warnings
            .push("Estimated footprint exceeds current cluster memory or GPU count.".to_owned());
    }

    let recommended_can_use_local = models_dir_shared
        || nodes
            .iter()
            .find(|n| n.recommended)
            .is_none_or(|n| n.is_controller);
    let default_single_node_command = if let Some(ref p) = primary
        && p.supports_single_node
    {
        let model_arg = if local_status == "up_to_date"
            && recommended_can_use_local
            && let Some(ref dir) = local_checkpoint_dir
        {
            dir.display().to_string()
        } else {
            p.entry.alias.clone()
        };
        let models_dir = cfg.models_dir.clone();
        let kind = p.kind;
        tokio::task::spawn_blocking(move || {
            build_ignition_command(
                &IgnitionCommandSpec {
                    model: model_arg,
                    kind: Some(kind),
                    verbose: true,
                    ..IgnitionCommandSpec::default()
                },
                Some(&models_dir),
            )
            .ok()
            .map(|b| b.display)
        })
        .await
        .ok()
        .flatten()
    } else {
        None
    };

    let multi_node_preview = if let Some(ref p) = primary
        && let Some(multi_tp) = recommended_tp
            .filter(|&t| t > 1)
            .or_else(|| p.entry.tp_sizes.iter().copied().find(|&t| t > 1))
    {
        let all_names: Vec<String> = nodes.iter().map(|n| n.name.clone()).collect();
        let busy_names: Vec<String> = nodes
            .iter()
            .filter(|n| !n.idle)
            .map(|n| n.name.clone())
            .collect();
        let placements = crate::control::compute_placements(
            &app.config.topology,
            &all_names,
            &busy_names,
            multi_tp as usize,
            &[],
        );
        let (chosen_nodes, roce_flag) = if let Some(best) = placements.first() {
            (best.nodes.clone(), best.roce_flag.clone())
        } else {
            let ordered = crate::control::ordered_topology_nodes(&app.config.topology, &all_names);
            let slice: Vec<String> = ordered.into_iter().take(multi_tp as usize).collect();
            let flag = crate::control::resolve_roce_transport(&app.config.topology, &slice, None)
                .ok()
                .and_then(|(f, _, _)| f.map(str::to_owned));
            if slice.len() == multi_tp as usize && !single_node_managed {
                warnings.push(format!(
                    "No {multi_tp} idle contiguous Sparks are currently free; multi-node preview uses default topology order ({}) — stop conflicting groups first.",
                    slice.join(", ")
                ));
            }
            (slice, flag)
        };
        let orbit_cfg = app.config.effective_orbit_config().map(Path::to_path_buf);
        let public_host = app.config.public_host.clone();
        let rank0_opt = chosen_nodes.first().cloned();
        let rank0_is_controller = rank0_opt.as_deref().is_some_and(|r0| {
            nodes
                .iter()
                .find(|n| crate::sys::same_spark_node(&n.name, r0))
                .map(|n| n.is_controller)
                .unwrap_or_else(|| crate::sys::is_local_node(r0))
        });
        let resolved_rank0_addr = if let Some(rank0) = rank0_opt {
            tokio::task::spawn_blocking(move || {
                let orbit_addrs = crate::ssh::load_orbit_addresses(orbit_cfg.as_deref());
                let lan_ip = if rank0_is_controller {
                    crate::init::detect_lan_ip()
                } else {
                    None
                };
                resolve_rank0_rendezvous_host(
                    &rank0,
                    rank0_is_controller,
                    &orbit_addrs,
                    public_host.as_deref(),
                    lan_ip.as_deref(),
                )
                .unwrap_or(rank0)
            })
            .await
            .ok()
        } else {
            None
        };
        resolved_rank0_addr.and_then(|rank0_addr| {
            build_multi_node_preview(
                p.kind,
                &p.entry.alias,
                multi_tp,
                &chosen_nodes,
                &rank0_addr,
                roce_flag.as_deref(),
            )
        })
    } else {
        None
    };

    Ok(IgnitionValidateResponse {
        query,
        repository: effective_repo,
        requested_revision: matched.requested_revision,
        status,
        summary,
        ignitable,
        single_node_managed,
        primary_match: primary,
        matches: recipe_matches,
        hf_probe,
        memory_source,
        estimated_device_bytes: est_device,
        estimated_stored_bytes: est_stored,
        per_node_mem_bytes,
        cluster_nodes,
        cluster_platform,
        recommended_tp,
        fit_verdict,
        tp_estimates,
        local_checkpoint_dir,
        models_dir_shared,
        local_status,
        installed_revision,
        local_config_sha256_match,
        default_single_node_command,
        multi_node_preview,
        nodes,
        warnings,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_diffed() -> Vec<DiffedEntry> {
        vec![
            DiffedEntry {
                entry: RawRecipeEntry {
                    recipe: "qwen3.8-27b".into(),
                    alias: "qwen3.8-27b".into(),
                    served_model_name: "Qwen3.8-27B".into(),
                    repository: "Qwen/Qwen3.8-27B".into(),
                    revision: "abc1234567".into(),
                    architecture: Some("Qwen3ForCausalLM".into()),
                    context: Some(131_072),
                    stored_bytes: Some(18 << 30),
                    device_bytes: Some(20 << 30),
                    tp_sizes: vec![1],
                    has_engram: false,
                    modality: None,
                    config_sha256: None,
                    draft_repos: vec![],
                },
                source_name: "main".into(),
                source_kind: "main",
                overrides_repository: None,
                overrides_revision: None,
            },
            DiffedEntry {
                entry: RawRecipeEntry {
                    recipe: "deepseek-v4".into(),
                    alias: "deepseek-v4-flash".into(),
                    served_model_name: "DeepSeek-V4-Flash".into(),
                    repository: "deepseek-ai/DeepSeek-V4-Flash".into(),
                    revision: "def9876543".into(),
                    architecture: Some("DeepseekV4ForCausalLM".into()),
                    context: Some(131_072),
                    stored_bytes: Some(260 << 30),
                    device_bytes: Some(240 << 30),
                    tp_sizes: vec![2, 4],
                    has_engram: true,
                    modality: None,
                    config_sha256: None,
                    draft_repos: vec![],
                },
                source_name: "fork-lab".into(),
                source_kind: "fork_new",
                overrides_repository: None,
                overrides_revision: None,
            },
            DiffedEntry {
                entry: RawRecipeEntry {
                    recipe: "z-image".into(),
                    alias: "z-image-turbo".into(),
                    served_model_name: "Z-Image-Turbo".into(),
                    repository: "Tongyi-MAI/Z-Image-Turbo".into(),
                    revision: "1112223334".into(),
                    architecture: Some("ZImagePipeline".into()),
                    context: None,
                    stored_bytes: Some(14 << 30),
                    device_bytes: Some(16 << 30),
                    tp_sizes: vec![1],
                    has_engram: false,
                    modality: Some("diffusion".into()),
                    config_sha256: None,
                    draft_repos: vec![],
                },
                source_name: "diffusion".into(),
                source_kind: "main",
                overrides_repository: None,
                overrides_revision: None,
            },
        ]
    }

    #[test]
    fn match_recipes_handles_alias_hf_url_and_revision_mismatch() {
        let diffed = sample_diffed();

        // 1. Alias match (case-insensitive)
        let by_alias = match_recipes("QWEN3.8-27B", None, &diffed);
        assert_eq!(by_alias.matches.len(), 1);
        assert!(by_alias.matches[0].1);
        assert_eq!(by_alias.matches[0].0.entry.alias, "qwen3.8-27b");

        // 2. Full HF URL with exact pinned SHA
        let by_url = match_recipes(
            "https://huggingface.co/deepseek-ai/DeepSeek-V4-Flash/tree/def9876543",
            None,
            &diffed,
        );
        assert_eq!(by_url.matches.len(), 1);
        assert!(by_url.matches[0].1);
        assert_eq!(by_url.matches[0].0.source_kind, "fork_new");

        // 3. Repo matches, SHA mismatches
        let mismatch = match_recipes("Qwen/Qwen3.8-27B@deadbeef", None, &diffed);
        assert_eq!(mismatch.matches.len(), 1);
        assert!(!mismatch.matches[0].1);
        assert_eq!(mismatch.requested_revision.as_deref(), Some("deadbeef"));

        // 4. Unsupported model
        let none = match_recipes("someone/unknown-model", None, &diffed);
        assert!(none.matches.is_empty());
        assert_eq!(none.parsed_repo.as_deref(), Some("someone/unknown-model"));
    }

    #[test]
    fn estimate_tp_placements_computes_single_multi_and_exceeds_cluster() {
        let gb10_ram = 128u64 << 30; // 128 GiB unified RAM -> 108.8 GiB usable

        // 20 GiB TP1 model fits comfortably on 1 Spark
        let (est, rec, fit) = estimate_tp_placements(
            Some(20 << 30),
            Some(18 << 30),
            false,
            &[1],
            Some(gb10_ram),
            4,
        );
        assert_eq!(rec, Some(1));
        assert_eq!(fit, "fits_single_node");
        assert_eq!(est[0].verdict, "fits");

        // 240 GiB TP2/TP4 model exceeds 1 node and 2 nodes (240/2*1.15 = 138 GiB > 108.8 GiB), fits TP4 (69 GiB)
        let (est2, rec2, fit2) = estimate_tp_placements(
            Some(240 << 30),
            Some(260 << 30),
            true,
            &[2, 4],
            Some(gb10_ram),
            4,
        );
        assert_eq!(rec2, Some(4));
        assert_eq!(fit2, "fits_multi_node");
        assert_eq!(est2[0].verdict, "exceeds_node_mem");
        assert_eq!(est2[1].verdict, "fits");

        // TP16 recipe on a 4-node cluster exceeds cluster
        let (est3, rec3, fit3) =
            estimate_tp_placements(Some(500 << 30), None, false, &[16], Some(gb10_ram), 4);
        assert_eq!(rec3, None);
        assert_eq!(fit3, "exceeds_cluster");
        assert_eq!(est3[0].verdict, "exceeds_cluster");
    }

    #[test]
    fn build_ignition_command_validates_flags_local_paths_and_blocks_injection() {
        let models_dir = Path::new("/mnt/models");

        // Valid LLM build with recipe-specific extra_args
        let ok = build_ignition_command(
            &IgnitionCommandSpec {
                model: "qwen3.8-27b".into(),
                kind: Some(IgnitionKind::Llm),
                max_concurrency: Some(8),
                prefill_chunk_size: Some(4096),
                autotune_effort: Some("audit".into()),
                compile_workers: Some(4),
                lock_gpu_clocks: true,
                reuse_weights: true,
                verbose: true,
                extra_args: vec![
                    "--mtp-draft-tokens".into(),
                    "7".into(),
                    "--kv-cache-dtype=fp8".into(),
                ],
                ..IgnitionCommandSpec::default()
            },
            Some(models_dir),
        )
        .expect("valid command");
        assert_eq!(ok.binary, "ignition");
        assert!(ok.args.contains(&"--max-concurrency".to_owned()));
        assert!(ok.args.contains(&"--mtp-draft-tokens".to_owned()));
        assert!(ok.args.contains(&"--kv-cache-dtype=fp8".to_owned()));

        // Valid diffusion build using local checkpoint under models_dir
        let diff = build_ignition_command(
            &IgnitionCommandSpec {
                model: "/mnt/models/Z-Image-Turbo".into(),
                kind: Some(IgnitionKind::Diffusion),
                ..IgnitionCommandSpec::default()
            },
            Some(models_dir),
        )
        .expect("valid diffusion local checkpoint");
        assert_eq!(diff.binary, "ignition-diffusion");
        assert_eq!(diff.args[1], "/mnt/models/Z-Image-Turbo");

        // Blocks path outside models_dir & traversal
        assert!(
            build_ignition_command(
                &IgnitionCommandSpec {
                    model: "/etc/passwd".into(),
                    ..IgnitionCommandSpec::default()
                },
                Some(models_dir)
            )
            .is_err()
        );
        assert!(
            build_ignition_command(
                &IgnitionCommandSpec {
                    model: "/mnt/models/../etc/passwd".into(),
                    ..IgnitionCommandSpec::default()
                },
                Some(models_dir)
            )
            .is_err()
        );

        // Blocks mutually exclusive flags, non-multiple-of-64 chunk, and blocked/injected extra_args
        assert!(
            build_ignition_command(
                &IgnitionCommandSpec {
                    model: "qwen3.8-27b".into(),
                    reuse_weights: true,
                    no_weights: true,
                    ..IgnitionCommandSpec::default()
                },
                Some(models_dir)
            )
            .is_err()
        );
        assert!(
            build_ignition_command(
                &IgnitionCommandSpec {
                    model: "qwen3.8-27b".into(),
                    prefill_chunk_size: Some(100),
                    ..IgnitionCommandSpec::default()
                },
                Some(models_dir)
            )
            .is_err()
        );
        assert!(
            build_ignition_command(
                &IgnitionCommandSpec {
                    model: "qwen3.8-27b".into(),
                    extra_args: vec!["--config".into(), "/tmp/evil.toml".into()],
                    ..IgnitionCommandSpec::default()
                },
                Some(models_dir)
            )
            .is_err()
        );
        assert!(
            build_ignition_command(
                &IgnitionCommandSpec {
                    model: "qwen3.8-27b".into(),
                    extra_args: vec!["--mtp-draft-tokens".into(), "7;rm -rf /".into()],
                    ..IgnitionCommandSpec::default()
                },
                Some(models_dir)
            )
            .is_err()
        );

        // Strict 3-form model validation: accepts org/repo[@rev], rejects relative/traversal paths
        assert!(
            build_ignition_command(
                &IgnitionCommandSpec {
                    model: "Qwen/Qwen3.8-27B@abc12345".into(),
                    ..IgnitionCommandSpec::default()
                },
                Some(models_dir)
            )
            .is_ok()
        );
        for bad_model in [
            "./local-dir",
            ".ssh/authorized_keys",
            "data/nested/checkpoint",
            "-leading-dash",
            "org/repo@bad..rev",
        ] {
            assert!(
                build_ignition_command(
                    &IgnitionCommandSpec {
                        model: bad_model.into(),
                        ..IgnitionCommandSpec::default()
                    },
                    Some(models_dir)
                )
                .is_err(),
                "expected bad model '{bad_model}' to be rejected"
            );
        }

        // Newly blocked flags in `extra_args`
        for blocked in [
            "--help",
            "--version",
            "--publisher-keys",
            "--output",
            "--output-dir",
            "--cache-dir",
            "--core-dir",
            "--dangerously-skip-verify",
        ] {
            assert!(
                build_ignition_command(
                    &IgnitionCommandSpec {
                        model: "qwen3.8-27b".into(),
                        extra_args: vec![blocked.into()],
                        ..IgnitionCommandSpec::default()
                    },
                    Some(models_dir)
                )
                .is_err(),
                "expected blocked flag '{blocked}' to be rejected"
            );
        }

        // Short-flag bypasses and `..` traversal in custom flag values must be rejected,
        // while negative numeric literals remain allowed.
        for bad_pair in [
            vec!["--some-bool-flag".into(), "-h".into()],
            vec!["--some-bool-flag".into(), "-c/tmp/evil.toml".into()],
            vec!["--some-flag".into(), "../escape".into()],
            vec!["--some-flag=../escape".into()],
        ] {
            assert!(
                build_ignition_command(
                    &IgnitionCommandSpec {
                        model: "qwen3.8-27b".into(),
                        extra_args: bad_pair.clone(),
                        ..IgnitionCommandSpec::default()
                    },
                    Some(models_dir)
                )
                .is_err(),
                "expected bad extra_args {bad_pair:?} to be rejected"
            );
        }
        assert!(
            build_ignition_command(
                &IgnitionCommandSpec {
                    model: "qwen3.8-27b".into(),
                    extra_args: vec![
                        "--seed".into(),
                        "-1".into(),
                        "--penalty".into(),
                        "-0.5".into(),
                    ],
                    ..IgnitionCommandSpec::default()
                },
                Some(models_dir)
            )
            .is_ok()
        );

        // `IgnitionRecipeMatch` serialization omits internal `draft_repos` and `None` options.
        let diffed = sample_diffed();
        let m = IgnitionRecipeMatch::from_diffed(&diffed[0], true, models_dir);
        let serialized = serde_json::to_value(&m).unwrap();
        assert!(
            serialized.get("draft_repos").is_none(),
            "internal draft_repos must not leak onto wire JSON: {serialized}"
        );
        assert!(serialized.get("config_sha256").is_none());
        assert!(serialized.get("modality").is_none());
    }

    #[test]
    fn build_multi_node_preview_generates_rank0_and_peer_join_commands() {
        let nodes = vec![
            "spark-0".into(),
            "spark-1".into(),
            "spark-2".into(),
            "spark-3".into(),
        ];
        let prev = build_multi_node_preview(
            IgnitionKind::Llm,
            "deepseek-v4-flash",
            4,
            &nodes,
            "192.0.2.10",
            Some("--roce-ring"),
        )
        .expect("multi-node preview");
        assert_eq!(prev.rank0_node, "spark-0");
        assert_eq!(prev.peer_commands.len(), 3);
        assert!(prev.rank0_command.contains("--ranks 4"));
        assert!(prev.rank0_command.contains("--rendezvous 192.0.2.10:29500"));
        assert!(prev.rank0_command.contains("--roce-ring"));
        assert_eq!(
            prev.peer_commands[0].command,
            "ignition join --rank 1 --ranks 4 192.0.2.10:29500"
        );
        assert_eq!(
            prev.peer_commands[2].command,
            "ignition join --rank 3 --ranks 4 192.0.2.10:29500"
        );

        // Multi-node rank0 + peer command builder for both LLM & diffusion + transfer_streams/tp
        let built = build_ignition_rank0_and_peer_commands(
            &IgnitionCommandSpec {
                model: "minimax-h3-image".into(),
                kind: Some(IgnitionKind::Diffusion),
                transfer_streams: Some(16),
                tp: vec![4, 2],
                fail_on_divergence: true,
                verbose: true,
                ..IgnitionCommandSpec::default()
            },
            None,
            Some(MultiNodeLaunchArgs {
                nodes: &nodes[..2],
                rendezvous: "192.0.2.10:29501",
                roce_flag: None,
                checkpoint_token_file: None,
            }),
        )
        .expect("multi-node diffusion commands");
        assert_eq!(built.rank0.binary, "ignition-diffusion");
        assert!(built.rank0.display.contains("--tp 2,4"));
        assert!(built.rank0.display.contains("--fail-on-divergence"));
        assert!(built.rank0.display.contains("--transfer-streams 16"));
        assert!(built.rank0.display.contains("--ranks 2"));
        assert!(
            built
                .rank0
                .display
                .contains("--rendezvous 192.0.2.10:29501")
        );
        assert_eq!(built.peers.len(), 1);
        assert_eq!(
            built.peers[0].display,
            "ignition-diffusion join --rank 1 --ranks 2 192.0.2.10:29501"
        );

        // Invalid transfer_streams and single-tp fail_on_divergence are rejected
        assert!(
            build_ignition_command(
                &IgnitionCommandSpec {
                    model: "qwen3.8-27b".into(),
                    transfer_streams: Some(65),
                    ..IgnitionCommandSpec::default()
                },
                None
            )
            .is_err()
        );
        assert!(
            build_ignition_command(
                &IgnitionCommandSpec {
                    model: "qwen3.8-27b".into(),
                    tp: vec![1],
                    fail_on_divergence: true,
                    ..IgnitionCommandSpec::default()
                },
                None
            )
            .is_err()
        );
        // Duplicate --tp sizes collapse to one distinct size and must reject fail_on_divergence
        assert!(
            build_ignition_command(
                &IgnitionCommandSpec {
                    model: "qwen3.8-27b".into(),
                    tp: vec![2, 2],
                    fail_on_divergence: true,
                    ..IgnitionCommandSpec::default()
                },
                None
            )
            .is_err()
        );
    }

    #[test]
    fn resolve_rank0_rendezvous_host_skips_loopback_and_falls_back_cleanly() {
        let mut addrs = HashMap::new();
        addrs.insert("PEER-NODE-1".to_owned(), "203.0.113.11".to_owned());
        addrs.insert("ctrl-node-0".to_owned(), "127.0.0.1".to_owned());
        addrs.insert("ctrl-node-v6".to_owned(), "::1".to_owned());
        addrs.insert("localhost".to_owned(), "127.0.0.1".to_owned());

        // Case-insensitive routable address from orbit.toml wins immediately.
        assert_eq!(
            resolve_rank0_rendezvous_host("peer-node-1", false, &addrs, None, None).unwrap(),
            "203.0.113.11"
        );

        // Controller paired at 127.0.0.1 skips loopback and uses public_host first.
        assert_eq!(
            resolve_rank0_rendezvous_host(
                "ctrl-node-0",
                true,
                &addrs,
                Some("203.0.113.10"),
                Some("198.51.100.10")
            )
            .unwrap(),
            "203.0.113.10"
        );

        // Controller paired at IPv6 ::1 without public_host falls back to detected LAN IP.
        assert_eq!(
            resolve_rank0_rendezvous_host(
                "ctrl-node-v6",
                true,
                &addrs,
                None,
                Some("198.51.100.10")
            )
            .unwrap(),
            "198.51.100.10"
        );

        // Controller with no public_host or LAN IP falls back to non-loopback hostname.
        assert_eq!(
            resolve_rank0_rendezvous_host("ctrl-node-0", true, &addrs, None, None).unwrap(),
            "ctrl-node-0"
        );

        // Unroutable loopback node with no public_host or LAN IP fails closed.
        assert!(
            resolve_rank0_rendezvous_host("localhost", true, &addrs, Some("127.0.0.1"), None)
                .is_err()
        );
        assert!(resolve_rank0_rendezvous_host("127.0.0.1", false, &addrs, None, None).is_err());
    }
    #[test]
    fn parses_diffusers_model_index_hf_probe_and_matches_recipe_by_pipeline_class() {
        let probe = parse_hf_probe_json(
            "Tongyi-MAI/Z-Image-Turbo",
            &serde_json::json!({
                "sha": "1112223334",
                "config": { "_class_name": "ZImagePipeline", "_diffusers_version": "0.36.0" },
                "siblings": [
                    { "rfilename": "model_index.json", "size": 512 },
                    { "rfilename": "transformer/diffusion_pytorch_model.safetensors", "lfs": { "size": 4096 } },
                    { "rfilename": "vae/diffusion_pytorch_model.safetensors", "size": 2048 }
                ]
            }),
        );
        assert_eq!(probe.pipeline_class.as_deref(), Some("ZImagePipeline"));
        assert_eq!(probe.resolved_sha.as_deref(), Some("1112223334"));
        assert_eq!(probe.weight_bytes, Some(6144));
        assert!(probe.error.is_none());

        let diffed = sample_diffed();
        let matches =
            match_recipes_by_architecture(&probe, None, &diffed, Path::new("/tmp/chaldea-models"));
        assert_eq!(matches.len(), 1);
        assert_eq!(matches[0].entry.alias, "z-image-turbo");
        assert_eq!(matches[0].kind, IgnitionKind::Diffusion);
        assert!(matches[0].revision_matches);

        let mismatched = match_recipes_by_architecture(
            &probe,
            Some("deadbeef"),
            &diffed,
            Path::new("/tmp/chaldea-models"),
        );
        assert!(!mismatched[0].revision_matches);

        // Text `architectures` alone never substitutes for the Diffusers pipeline class.
        let text_only = HfProbeSummary {
            repository: "Tongyi-MAI/Z-Image-Turbo".into(),
            resolved_sha: Some("1112223334".into()),
            model_type: None,
            architectures: vec!["ZImagePipeline".into()],
            pipeline_class: None,
            weight_bytes: None,
            error: None,
        };
        assert!(
            match_recipes_by_architecture(
                &text_only,
                None,
                &diffed,
                Path::new("/tmp/chaldea-models")
            )
            .is_empty()
        );

        // Two recipes declaring the same pipeline class are ambiguous candidates, not ready.
        let mut ambiguous = sample_diffed();
        let mut duplicate = ambiguous[2].clone();
        duplicate.entry.recipe = "z-image-fork".into();
        duplicate.entry.alias = "z-image-fork".into();
        duplicate.entry.repository = "Example-Org/Z-Image-Fork".into();
        ambiguous.push(duplicate);
        assert_eq!(
            match_recipes_by_architecture(
                &probe,
                None,
                &ambiguous,
                Path::new("/tmp/chaldea-models")
            )
            .len(),
            2
        );
    }

    #[test]
    fn multi_node_commands_accept_validated_checkpoint_token_file_and_block_extra_args() {
        let spec = IgnitionCommandSpec {
            model: "qwen3.8-27b".into(),
            ..IgnitionCommandSpec::default()
        };
        let nodes = vec!["spark-0".to_owned(), "spark-1".to_owned()];
        let built = build_ignition_rank0_and_peer_commands(
            &spec,
            None,
            Some(MultiNodeLaunchArgs {
                nodes: &nodes,
                rendezvous: "192.0.2.10:29500",
                roce_flag: None,
                checkpoint_token_file: Some("/var/lib/chaldea/ignition/tokens/job-7.token"),
            }),
        )
        .unwrap();
        assert!(
            built.rank0.args.windows(2).any(|w| {
                w == [
                    "--checkpoint-token-file",
                    "/var/lib/chaldea/ignition/tokens/job-7.token",
                ]
            }),
            "rank0 args missing --checkpoint-token-file: {:?}",
            built.rank0.args
        );
        assert_eq!(built.peers.len(), 1);
        assert_eq!(
            built.peers[0].args,
            vec![
                "join",
                "--rank",
                "1",
                "--ranks",
                "2",
                "--checkpoint-token-file",
                "/var/lib/chaldea/ignition/tokens/job-7.token",
                "192.0.2.10:29500",
            ]
        );

        for bad_path in [
            "relative/job.token",
            "/tmp/../etc/passwd",
            "/tmp/has space.token",
            "-flag",
            "/tmp/ctrl\n.token",
            "",
        ] {
            let res = build_ignition_rank0_and_peer_commands(
                &spec,
                None,
                Some(MultiNodeLaunchArgs {
                    nodes: &nodes,
                    rendezvous: "192.0.2.10:29500",
                    roce_flag: None,
                    checkpoint_token_file: Some(bad_path),
                }),
            );
            assert!(
                res.is_err(),
                "expected invalid checkpoint_token_file {bad_path:?} to be rejected"
            );
        }

        // `--checkpoint-token-file` is blocked in user-supplied extra_args.
        for raw in [
            "--checkpoint-token-file",
            "--checkpoint-token-file=/etc/shadow",
        ] {
            let mut out = Vec::new();
            assert!(
                validate_ignition_extra_args(&[raw.to_owned()], &mut out).is_err(),
                "expected {raw} to be blocked in extra_args"
            );
        }
    }
}
