use super::*;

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
pub(super) struct CoreBranchClass {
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

/// Detected live cluster GPU hardware summary (platform revision, total reachable GPUs, and
/// count of reachable GPU-bearing nodes so 1-node multi-GPU hosts infer `single-host`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct ClusterHardware {
    pub platform: Option<String>,
    pub gpus: usize,
    pub reachable_gpu_nodes: usize,
}

/// Read the cluster's GPU hardware revision (e.g. `"gb10"`), total GPU count, and reachable GPU
/// node count from live metrics.
pub(crate) fn detect_cluster_hardware_detail(store: &Store) -> ClusterHardware {
    let live = store.live();
    let Some(nodes) = live["nodes"].as_object() else {
        return ClusterHardware::default();
    };
    let mut platform: Option<String> = None;
    let mut gpus = 0usize;
    let mut reachable_gpu_nodes = 0usize;
    for node in nodes.values() {
        let reachable = node["reachable"].as_bool().unwrap_or(false);
        if let Some(arr) = node["gpus"].as_array()
            && !arr.is_empty()
        {
            if reachable {
                gpus += arr.len();
                reachable_gpu_nodes += 1;
            }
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
    ClusterHardware {
        platform,
        gpus,
        reachable_gpu_nodes,
    }
}

/// Read the cluster's GPU hardware revision (e.g. `"gb10"`) and total GPU count from live metrics.
pub(crate) fn detect_cluster_hardware(store: &Store) -> (Option<String>, usize) {
    let hw = detect_cluster_hardware_detail(store);
    (hw.platform, hw.gpus)
}

const MODELS_SEARCH_TIMEOUT: Duration = Duration::from_secs(15);
const MAX_MODELS_SEARCH_BYTES: usize = 2 * 1024 * 1024;

fn is_valid_search_platform(raw: &str) -> bool {
    !raw.is_empty()
        && raw.len() <= 32
        && !raw.starts_with('-')
        && raw
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
}

fn is_missing_models_search_subcommand(stderr: &str) -> bool {
    let lower = stderr.to_ascii_lowercase();
    lower.contains("unrecognized subcommand 'search'")
        || lower.contains("unknown subcommand 'search'")
        || lower.contains("unrecognized subcommand 'models'")
        || lower.contains("unknown subcommand 'models'")
        || lower.contains("no such subcommand")
        || lower.contains("invalid choice: 'search'")
        || lower.contains("unexpected argument 'search'")
        || (lower.contains("unknown command")
            && (lower.contains("search") || lower.contains("models")))
}

fn sanitize_search_stderr(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes)
        .chars()
        .filter(|c| *c == '\n' || *c == '\t' || !c.is_control())
        .take(1024)
        .collect::<String>()
        .trim()
        .to_owned()
}

/// Search Hugging Face FLARE models via local `flare models search --json` (HyperFlare v0.7.11+)
/// with automatic cluster hardware/TP/topology defaults and strict flag-injection isolation.
pub async fn search_flare_models(
    app: &App,
    q: Option<&str>,
    platform: Option<&str>,
    tp: Option<u32>,
    topology: Option<&str>,
    all: bool,
) -> Result<CatalogModelsSearchResponse, CatalogError> {
    search_flare_models_with_timeout(app, q, platform, tp, topology, all, MODELS_SEARCH_TIMEOUT)
        .await
}

pub(super) async fn search_flare_models_with_timeout(
    app: &App,
    q: Option<&str>,
    platform: Option<&str>,
    tp: Option<u32>,
    topology: Option<&str>,
    all: bool,
    timeout: Duration,
) -> Result<CatalogModelsSearchResponse, CatalogError> {
    let q_trimmed = match q {
        Some(raw) => {
            if raw.chars().any(char::is_control) {
                return Err(CatalogError::BadRequest(
                    "search query must not contain control characters".into(),
                ));
            }
            let t = raw.trim();
            if t.chars().count() > 128 {
                return Err(CatalogError::BadRequest(
                    "search query must be at most 128 characters".into(),
                ));
            }
            t
        }
        None => "",
    };

    let explicit_platform = match platform.map(str::trim).filter(|s| !s.is_empty()) {
        Some(p) => {
            if !is_valid_search_platform(p) {
                return Err(CatalogError::BadRequest(format!(
                    "invalid platform '{p}' (expected 1..=32 chars matching [A-Za-z0-9._-])"
                )));
            }
            Some(p.to_owned())
        }
        None => None,
    };

    if let Some(t) = tp
        && !(1..=64).contains(&t)
    {
        return Err(CatalogError::BadRequest(
            "tp must be between 1 and 64".into(),
        ));
    }

    let explicit_topology = match topology.map(str::trim).filter(|s| !s.is_empty()) {
        Some("single-host") => Some("single-host".to_owned()),
        Some("multi-host") => Some("multi-host".to_owned()),
        Some(other) => {
            return Err(CatalogError::BadRequest(format!(
                "invalid topology '{other}' (expected 'single-host' or 'multi-host')"
            )));
        }
        None => None,
    };

    let hw = detect_cluster_hardware_detail(&app.store);
    let effective_platform =
        explicit_platform.or_else(|| hw.platform.filter(|p| is_valid_search_platform(p)));
    let effective_tp = tp.or_else(|| (hw.gpus > 0).then(|| (hw.gpus as u32).min(64)));

    if effective_tp == Some(1) && explicit_topology.as_deref() == Some("multi-host") {
        return Err(CatalogError::BadRequest(
            "topology 'multi-host' is invalid when effective tp is 1".into(),
        ));
    }

    let effective_topology = match explicit_topology {
        Some(t) => Some(t),
        None => match effective_tp {
            Some(t) if t > 1 && hw.reachable_gpu_nodes > 1 => Some("multi-host".to_owned()),
            Some(_) => Some("single-host".to_owned()),
            None => None,
        },
    };

    let mut args = vec![
        "models".to_owned(),
        "search".to_owned(),
        "--json".to_owned(),
    ];
    if let Some(ref plat) = effective_platform {
        args.push("--platform".to_owned());
        args.push(plat.clone());
    }
    if let Some(t) = effective_tp {
        args.push("--tp".to_owned());
        args.push(t.to_string());
    }
    if let Some(ref topo) = effective_topology {
        args.push("--topology".to_owned());
        args.push(topo.clone());
    }
    if all {
        args.push("--all".to_owned());
    }
    if !q_trimmed.is_empty() {
        args.push("--".to_owned());
        args.push(q_trimmed.to_owned());
    }

    let mut cmd = Command::new(&app.flare.program);
    cmd.args(&args);
    cmd.envs(app.flare.environment.iter().cloned());

    let out =
        match crate::proc_runner::run_bounded_output(cmd, timeout, MAX_MODELS_SEARCH_BYTES).await {
            Ok(crate::proc_runner::BoundedOutcome::Exited(out)) => out,
            Ok(crate::proc_runner::BoundedOutcome::TimedOut) => {
                return Err(CatalogError::GatewayTimeout(format!(
                    "flare models search timed out after {}s",
                    timeout.as_secs()
                )));
            }
            Err(err) => {
                return Err(CatalogError::BadGateway(format!(
                    "cannot run flare models search: {err}"
                )));
            }
        };

    if !out.status.success() {
        let stderr = sanitize_search_stderr(&out.stderr);
        let fallback = if stderr.is_empty() {
            sanitize_search_stderr(&out.stdout)
        } else {
            stderr
        };
        if is_missing_models_search_subcommand(&fallback) {
            return Ok(CatalogModelsSearchResponse::unsupported());
        }
        let detail = if fallback.is_empty() {
            format!(
                "flare models search failed with exit status {}",
                out.status
                    .code()
                    .map(|c| c.to_string())
                    .unwrap_or_else(|| "signal".into())
            )
        } else {
            fallback
        };
        return Err(CatalogError::BadGateway(detail));
    }

    let parsed: UpstreamModelsSearchOutput =
        serde_json::from_slice(&out.stdout).map_err(|err| {
            CatalogError::BadGateway(format!("flare models search returned invalid JSON: {err}"))
        })?;

    Ok(CatalogModelsSearchResponse {
        supported: true,
        reason: None,
        query: parsed.query,
        platform: parsed.platform,
        single_gpu_only: parsed.single_gpu_only,
        tensor_parallel: parsed.tensor_parallel,
        topology: parsed.topology,
        filtered: Some(parsed.filtered),
        metadata: parsed.metadata,
        hidden: parsed.hidden,
        models: parsed.models,
    })
}

pub(super) fn evaluate_branch_compat(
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

pub(super) fn core_dir_name(repo: &str, revision: &str) -> String {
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

pub(super) fn format_flare_download_cmd(repo: &str, revision: &str) -> String {
    format!("flare download {repo} --revision {revision}")
}

pub(super) fn encode_hf_revision(rev: &str) -> String {
    rev.replace('%', "%25").replace('/', "%2F")
}

/// Classify a downloaded FLARE core variant against the remote branch commit and report whether
/// the result came from a commit comparison. `local_commit` must already be resolved from the
/// sidecar or HF metadata; without one, a sidecar that only names the branch falls back to
/// revision-name matching.
pub(super) fn classify_core_local_status(
    sidecar: Option<&DownloadSidecar>,
    branch: &str,
    remote_commit: &str,
    local_commit: Option<&str>,
) -> (&'static str, bool) {
    let Some(sc) = sidecar else {
        return ("present_unverified", false);
    };
    let local_known = local_commit.map(str::trim).filter(|s| !s.is_empty());
    if let Some(local) = local_known
        && !remote_commit.is_empty()
    {
        return if local.eq_ignore_ascii_case(remote_commit) {
            ("up_to_date", true)
        } else {
            ("update_available", true)
        };
    }
    if sc.revision == branch
        || (!remote_commit.is_empty() && sc.revision.eq_ignore_ascii_case(remote_commit))
    {
        ("up_to_date", false)
    } else {
        ("update_available", false)
    }
}

/// Compute `local_status` for a core variant directory, reading the sidecar and (for
/// downloads recorded before `commit` was stored there) HF's local-dir metadata.
pub(super) fn core_variant_local_status(
    target_dir: &Path,
    branch: &str,
    remote_commit: &str,
) -> &'static str {
    core_variant_local_state(target_dir, branch, remote_commit).0
}

/// Like [`core_variant_local_status`], also returning whether the status is commit-verified and
/// the resolved local commit (when known).
pub(super) fn core_variant_local_state(
    target_dir: &Path,
    branch: &str,
    remote_commit: &str,
) -> (&'static str, bool, Option<String>) {
    if !target_dir.is_dir() {
        return ("not_downloaded", false, None);
    }
    let sidecar = read_sidecar(target_dir);
    let local_commit = match sidecar.as_ref() {
        Some(sc) if sc.commit.as_deref().is_some_and(|c| !c.trim().is_empty()) => sc.commit.clone(),
        Some(_) | None => read_local_hf_commit(target_dir),
    };
    let (status, verified) = classify_core_local_status(
        sidecar.as_ref(),
        branch,
        remote_commit,
        local_commit.as_deref(),
    );
    (status, verified, local_commit)
}

pub(super) async fn fetch_hf_branch_tree(
    repo: &str,
    branch: &str,
) -> Option<(u64, usize, bool, bool)> {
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

pub(super) async fn fetch_core_repo_entry(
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
        let (local_status, local_status_verified, local_commit) =
            core_variant_local_state(&target_dir, &rev, &commit);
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
            local_status_verified,
            local_commit,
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

pub(super) fn infer_core_repo_modality(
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

pub(super) fn format_diffusion_export_command(e: &RawRecipeEntry) -> Option<String> {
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
    Some(crate::util::shell_join(&[
        "ignition-diffusion".to_owned(),
        "export".to_owned(),
        alias.to_owned(),
        "--gpus".to_owned(),
        "0".to_owned(),
    ]))
}

/// Prefer the recipe catalog's modality when a FLARE core repo (or its `base_model`) matches a
/// known recipe's source `repository` (case-insensitive), keeping Recipes and Cores consistent.
pub(super) fn apply_recipe_modality(entry: &mut CoreRepoEntry, index: &HashMap<String, String>) {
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
pub(super) struct RecommendedRunFlags {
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

pub(super) fn parse_flags_from_command(text: &str, flags: &mut RecommendedRunFlags) {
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
fn free_cluster_nodes(store: &Store) -> Vec<String> {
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
    let active_ign = app.catalog.ignition.active_nodes();
    let free_nodes: Vec<String> = free_cluster_nodes(&app.store)
        .into_iter()
        .filter(|n| !active_ign.iter().any(|a| crate::sys::same_spark_node(a, n)))
        .collect();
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

pub(super) fn extract_node_mem_bytes(n: &Value) -> Option<u64> {
    n["memory_total"]
        .as_u64()
        .or_else(|| n["gpus"][0]["memory_total"].as_u64())
        .or_else(|| n["host"]["mem_total_bytes"].as_u64())
        .or_else(|| n["memory"]["total"].as_u64())
        .or_else(|| n["gpus"][0]["memory"]["total"].as_u64())
        .filter(|&b| b > 0)
}

pub(super) fn extract_per_node_mem_bytes(live: &Value) -> Option<u64> {
    live["nodes"]
        .as_object()
        .and_then(|nodes| nodes.values().filter_map(extract_node_mem_bytes).min())
}

/// Infer recommended tensor-parallel rank count for a FLARE core variant when the branch name
/// omits `-tpN` (e.g. a 483 GiB `gb10` core on a 4×122 GiB Spark cluster).
pub(super) fn infer_recommended_tp(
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

pub(super) async fn discover_org_flare_repos(org: &str) -> Result<Vec<String>, String> {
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
                        v.local_status =
                            core_variant_local_status(&target_dir, &v.revision, &v.target_commit);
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
pub(super) fn annotate_cached_nodes(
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
