use super::*;

/// Parsed representation of `.chaldea-flare-built-sha` reported by `chaldea-flare-update verify`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum BuiltCoreMarker<'a> {
    CommitSha(&'a str),
    Release(&'a str),
    BinaryModified,
    Missing,
}

/// Returns true if `raw` is a git commit SHA prefix/hash of at least 7 ASCII hex digits.
pub(super) fn is_hex_sha(raw: &str) -> bool {
    let s = raw.trim();
    s.len() >= 7 && s.bytes().all(|c| c.is_ascii_hexdigit())
}

/// Classify a node's `built_core_sha` marker into a typed sentinel or commit SHA.
pub(super) fn parse_built_core_marker(raw: Option<&str>) -> BuiltCoreMarker<'_> {
    let Some(s) = raw.map(str::trim).filter(|s| !s.is_empty() && *s != "-") else {
        return BuiltCoreMarker::Missing;
    };
    if s == "binary-modified" {
        return BuiltCoreMarker::BinaryModified;
    }
    if let Some(ver) = s.strip_prefix("release:") {
        return BuiltCoreMarker::Release(ver);
    }
    if is_hex_sha(s) {
        return BuiltCoreMarker::CommitSha(s);
    }
    BuiltCoreMarker::Missing
}

/// Resolve the git commit SHA representing a node's core build for remote revision comparison.
/// Uses a `CommitSha` built-binary marker when present, otherwise falls back to a valid hex
/// `core_sha` checkout revision — never passing `release:<ver>` or `binary-modified` sentinels
/// into SHA comparison.
pub(super) fn effective_node_core_sha(p: &FlareNodeParity) -> Option<&str> {
    match parse_built_core_marker(p.built_core_sha.as_deref()) {
        BuiltCoreMarker::CommitSha(sha) => Some(sha),
        BuiltCoreMarker::Release(_)
        | BuiltCoreMarker::BinaryModified
        | BuiltCoreMarker::Missing => p
            .core_sha
            .as_deref()
            .map(str::trim)
            .filter(|s| is_hex_sha(s)),
    }
}

/// Parse `CHALDEA_VERIFY_*=value` markers emitted by `chaldea-flare-update verify`.
pub(super) fn parse_verify_output(lines: &[String]) -> FlareNodeParity {
    let mut p = FlareNodeParity::default();
    for line in lines {
        let trimmed = line.trim();
        let Some((k, v)) = trimmed.split_once('=') else {
            continue;
        };
        let val = v.trim();
        let opt = (!val.is_empty() && val != "-").then(|| val.to_owned());
        match k {
            "CHALDEA_VERIFY_CORE_SHA" => p.core_sha = opt,
            "CHALDEA_VERIFY_BUILT_CORE_SHA" => p.built_core_sha = opt,
            "CHALDEA_VERIFY_CORE_BRANCH" => p.core_branch = opt,
            "CHALDEA_VERIFY_RECIPES_SHA" => p.recipes_sha = opt,
            "CHALDEA_VERIFY_DIFFUSION_RECIPES_SHA" => p.diffusion_recipes_sha = opt,
            "CHALDEA_VERIFY_FLARE_VERSION" => p.flare_version = opt,
            "CHALDEA_VERIFY_SELENE" => p.selene_status = opt,
            "CHALDEA_VERIFY_AGENT_STATE" => p.agent_state = opt,
            _ => {}
        }
    }
    p
}

/// Evaluate fleet-wide revision & binary parity across all participating Sparks.
pub(super) fn compute_fleet_parity(
    nodes: &[(String, MaintRole, FlareNodeParity)],
    update_recipes: bool,
    update_diffusion_recipes: bool,
    recipes_nodes: RecipesNodeScope,
    build_selene: bool,
    install_agent: bool,
) -> (bool, Vec<String>) {
    let mut mismatches = Vec::new();
    if nodes.is_empty() {
        return (false, vec!["no nodes checked".into()]);
    }

    // 1. Core SHA parity (and built-binary vs checkout SHA consistency when marker exists)
    let mut core_shas: BTreeMap<String, Vec<String>> = BTreeMap::new();
    let mut missing_core_nodes: Vec<String> = Vec::new();
    for (name, _, p) in nodes {
        match p.core_sha.as_deref() {
            Some(sha) if !sha.is_empty() => {
                core_shas
                    .entry(sha.to_owned())
                    .or_default()
                    .push(name.clone());
                match parse_built_core_marker(p.built_core_sha.as_deref()) {
                    BuiltCoreMarker::BinaryModified => {
                        mismatches.push(format!(
                            "{name}: installed flare binary changed outside Chaldea (binary-modified; repo at {sha}) — re-run `chaldea-flare-update install` or trigger a Fleet Flare Update to refresh"
                        ));
                    }
                    BuiltCoreMarker::CommitSha(built) if !shas_match(built, sha) => {
                        mismatches.push(format!(
                            "{name}: installed flare binary ({built}) differs from checked-out repo ({sha}) — rebuild needed"
                        ));
                    }
                    BuiltCoreMarker::CommitSha(_)
                    | BuiltCoreMarker::Release(_)
                    | BuiltCoreMarker::Missing => {}
                }
            }
            _ => missing_core_nodes.push(name.clone()),
        }
    }
    if !missing_core_nodes.is_empty() {
        let scope_desc = if missing_core_nodes.len() == nodes.len() {
            format!(
                "all {} node(s) ({})",
                nodes.len(),
                missing_core_nodes.join(", ")
            )
        } else {
            missing_core_nodes.join(", ")
        };
        mismatches.push(format!(
            "missing core git SHA on {scope_desc} — check core_dir in Fork & Branch Settings or run `chaldea doctor --fix`"
        ));
    }
    if core_shas.len() > 1 {
        let detail = core_shas
            .iter()
            .map(|(sha, ns)| format!("{sha} ({})", ns.join(",")))
            .collect::<Vec<_>>()
            .join(" vs ");
        mismatches.push(format!("core SHA mismatch across fleet: {detail}"));
    }

    // 2. Flare binary version parity
    let mut flare_vers: BTreeMap<String, Vec<String>> = BTreeMap::new();
    let mut missing_flare_nodes: Vec<String> = Vec::new();
    for (name, _, p) in nodes {
        match p.flare_version.as_deref() {
            Some(ver) if !ver.is_empty() => {
                flare_vers
                    .entry(ver.to_owned())
                    .or_default()
                    .push(name.clone());
            }
            _ => missing_flare_nodes.push(name.clone()),
        }
    }
    if !missing_flare_nodes.is_empty() {
        mismatches.push(format!(
            "flare binary not found or --version failed on {}",
            missing_flare_nodes.join(", ")
        ));
    }
    if flare_vers.len() > 1 {
        let detail = flare_vers
            .iter()
            .map(|(ver, ns)| format!("'{ver}' ({})", ns.join(",")))
            .collect::<Vec<_>>()
            .join(" vs ");
        mismatches.push(format!("flare --version mismatch across fleet: {detail}"));
    }

    // 3. Recipes & diffusion recipes SHA parity (when enabled)
    if update_recipes {
        check_repo_sha_parity(
            nodes,
            recipes_nodes,
            "hyperflare-recipes",
            "recipes",
            |p| p.recipes_sha.as_deref(),
            &mut mismatches,
        );
    }
    if update_diffusion_recipes {
        check_repo_sha_parity(
            nodes,
            recipes_nodes,
            "hyperflare-diffusion-recipes",
            "diffusion recipes",
            |p| p.diffusion_recipes_sha.as_deref(),
            &mut mismatches,
        );
    }

    // 4. Selene availability (when enabled): accepts standalone `~/.local/bin/selene`
    //    ("installed", HyperFlare < v0.8.0) or built-in `flare selene` ("builtin", v0.8.0+).
    if build_selene {
        for (name, _, p) in nodes {
            if !matches!(p.selene_status.as_deref(), Some("installed" | "builtin")) {
                mismatches.push(format!(
                    "{name}: selene {}",
                    p.selene_status.as_deref().unwrap_or("missing")
                ));
            }
        }
    }

    // 5. flare-agent active status (when enabled)
    if install_agent {
        for (name, _, p) in nodes {
            if p.agent_state.as_deref() != Some("active") {
                mismatches.push(format!(
                    "{name}: flare-agent is {}",
                    p.agent_state.as_deref().unwrap_or("unknown")
                ));
            }
        }
    }

    (mismatches.is_empty(), mismatches)
}

/// Normalize a reported `flare --version` / Orbit `cli_version` / release tag into its
/// bare semver token using the same strict grammar as [`validate_target_version`] (stripping
/// an optional leading `"flare "` prefix, trailing commit parenthetical, and optional leading
/// lowercase `'v'`).
pub(super) fn normalize_release_version(raw: &str) -> Option<String> {
    let mut s = raw.trim();
    if s.is_empty() || s == "-" {
        return None;
    }
    if let Some(rest) = s
        .strip_prefix("flare ")
        .or_else(|| s.strip_prefix("FLARE "))
    {
        s = rest.trim();
    }
    let tok = s.split_whitespace().next().unwrap_or("").trim();
    types::parse_semver_tag(tok).map(str::to_owned)
}

/// Validate a single node's release parity (`agent_state == "active"`, non-empty normalized
/// version, matching `expected_norm` when specified). Returns `Ok(normalized_version)` or
/// `Err(reason)` describing the per-node failure.
pub(super) fn check_release_node_parity(
    p: &FlareNodeParity,
    expected_norm: Option<&str>,
) -> Result<String, String> {
    if p.agent_state.as_deref() != Some("active") {
        return Err(format!(
            "flare-agent is {}",
            p.agent_state.as_deref().unwrap_or("unknown")
        ));
    }
    let Some(ver) = p
        .flare_version
        .as_deref()
        .and_then(normalize_release_version)
    else {
        return Err("flare version missing or unreadable".to_owned());
    };
    if let Some(exp) = expected_norm
        && !ver.eq_ignore_ascii_case(exp)
    {
        return Err(format!(
            "installed flare version '{ver}' does not match target '{exp}'"
        ));
    }
    Ok(ver)
}

/// Evaluate fleet-wide parity for the `release` channel (binary-only Spark installs):
/// skips git `core_sha` / `built_core_sha` / `selene` / recipes checks and verifies every target
/// node reports a non-empty, matching `flare_version` (matching `target_version` when specified)
/// and `agent_state == "active"`.
pub(super) fn compute_release_fleet_parity(
    nodes: &[(String, MaintRole, FlareNodeParity)],
    target_version: Option<&str>,
) -> (bool, Vec<String>) {
    let mut mismatches = Vec::new();
    if nodes.is_empty() {
        return (false, vec!["no nodes checked".into()]);
    }

    let expected_norm = target_version.and_then(normalize_release_version);
    let mut normalized_vers: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for (name, _, p) in nodes {
        match check_release_node_parity(p, expected_norm.as_deref()) {
            Ok(ver) => {
                normalized_vers.entry(ver).or_default().push(name.clone());
            }
            Err(err) => {
                mismatches.push(format!("{name}: {err}"));
            }
        }
    }
    if normalized_vers.len() > 1 {
        let detail = normalized_vers
            .iter()
            .map(|(ver, ns)| format!("'{ver}' ({})", ns.join(",")))
            .collect::<Vec<_>>()
            .join(" vs ");
        mismatches.push(format!("flare version mismatch across fleet: {detail}"));
    }

    (mismatches.is_empty(), mismatches)
}

fn check_repo_sha_parity(
    nodes: &[(String, MaintRole, FlareNodeParity)],
    scope: RecipesNodeScope,
    repo_label: &str,
    mismatch_label: &str,
    extract_sha: impl Fn(&FlareNodeParity) -> Option<&str>,
    mismatches: &mut Vec<String>,
) {
    let mut shas: BTreeMap<String, Vec<String>> = BTreeMap::new();
    let mut missing_nodes: Vec<String> = Vec::new();
    let mut checked_count = 0usize;
    for (name, role, p) in nodes {
        if scope == RecipesNodeScope::Controller && *role != MaintRole::Controller {
            continue;
        }
        checked_count += 1;
        match extract_sha(p) {
            Some(sha) if !sha.is_empty() && sha != "missing" && sha != "skipped" => {
                shas.entry(sha.to_owned()).or_default().push(name.clone());
            }
            _ => missing_nodes.push(name.clone()),
        }
    }
    if !missing_nodes.is_empty() {
        let scope_desc = if missing_nodes.len() == checked_count && checked_count > 1 {
            format!(
                "all {} node(s) ({})",
                checked_count,
                missing_nodes.join(", ")
            )
        } else {
            missing_nodes.join(", ")
        };
        mismatches.push(format!(
            "missing {repo_label} git SHA on {scope_desc} — check repo path in Fork & Branch Settings"
        ));
    }
    if shas.len() > 1 {
        let detail = shas
            .iter()
            .map(|(sha, ns)| format!("{sha} ({})", ns.join(",")))
            .collect::<Vec<_>>()
            .join(" vs ");
        mismatches.push(format!(
            "{mismatch_label} SHA mismatch across fleet: {detail}"
        ));
    }
}

pub(super) fn short_sha(sha: &str) -> String {
    sha.trim()
        .chars()
        .take(7)
        .collect::<String>()
        .to_ascii_lowercase()
}

/// Prefix-safe, case-insensitive git SHA match (requires at least 7 hex chars on both sides).
fn shas_match(a: &str, b: &str) -> bool {
    let a = a.trim();
    let b = b.trim();
    if !is_hex_sha(a) || !is_hex_sha(b) {
        return false;
    }
    let min_len = a.len().min(b.len());
    a[..min_len].eq_ignore_ascii_case(&b[..min_len])
}

pub(super) struct RemoteRepoProbe<'a> {
    pub url: &'a str,
    pub branch: &'a str,
    pub scope: RecipesNodeScope,
    pub result: Result<String, String>,
}

struct RemoteRepoOutcome {
    url: String,
    branch: String,
    remote_sha: Option<String>,
    update_available: Option<bool>,
    remote_error: Option<String>,
}

impl RemoteRepoProbe<'_> {
    fn evaluate(
        self,
        nodes: &[(String, MaintRole, FlareNodeParity)],
        extract_sha: impl Fn(&FlareNodeParity) -> Option<&str>,
    ) -> RemoteRepoOutcome {
        let url = self.url.to_owned();
        let branch = self.branch.to_owned();
        match self.result {
            Ok(full_sha) => {
                let short = short_sha(&full_sha);
                let relevant: Vec<Option<&str>> = nodes
                    .iter()
                    .filter(|(_, role, _)| {
                        self.scope == RecipesNodeScope::All || *role == MaintRole::Controller
                    })
                    .map(|(_, _, p)| extract_sha(p).filter(|s| *s != "skipped" && *s != "missing"))
                    .collect();
                let update_available =
                    if !relevant.is_empty() && relevant.iter().all(|s| s.is_some()) {
                        let all_match = relevant
                            .iter()
                            .all(|s| s.is_some_and(|local| shas_match(local, &full_sha)));
                        Some(!all_match)
                    } else {
                        None
                    };
                RemoteRepoOutcome {
                    url,
                    branch,
                    remote_sha: Some(short),
                    update_available,
                    remote_error: None,
                }
            }
            Err(err) => RemoteRepoOutcome {
                url,
                branch,
                remote_sha: None,
                update_available: None,
                remote_error: Some(err),
            },
        }
    }
}

/// Compare per-node installed/checked-out SHAs against remote branch heads and upstream NVIDIA `main`.
pub(super) fn build_remote_revision_status(
    nodes: &[(String, MaintRole, FlareNodeParity)],
    core_repo_url: &str,
    core_branch: &str,
    remote_core: Result<String, String>,
    upstream_main: Result<String, String>,
    recipes_target: Option<RemoteRepoProbe<'_>>,
    diffusion_recipes_target: Option<RemoteRepoProbe<'_>>,
) -> RemoteRevisionStatus {
    let mut st = RemoteRevisionStatus {
        core_repo_url: core_repo_url.to_owned(),
        core_branch: core_branch.to_owned(),
        upstream_core_url: UPSTREAM_CORE_REPO_URL.to_owned(),
        upstream_core_branch: UPSTREAM_CORE_BRANCH.to_owned(),
        ..RemoteRevisionStatus::default()
    };

    // Effective fleet core SHA per node: prefer a hex `CommitSha` built-binary marker when
    // present, falling back to a valid hex `core_sha` checkout revision. Non-SHA markers
    // (`release:<ver>`, `binary-modified`) are never compared as git commits.
    let node_core_shas: Vec<Option<&str>> = nodes
        .iter()
        .map(|(_, _, p)| effective_node_core_sha(p))
        .collect();

    match remote_core {
        Ok(full_sha) => {
            let short = short_sha(&full_sha);
            if !node_core_shas.is_empty() && node_core_shas.iter().all(|s| s.is_some()) {
                let all_match = node_core_shas
                    .iter()
                    .all(|s| s.is_some_and(|local| shas_match(local, &full_sha)));
                st.core_update_available = Some(!all_match);
            }
            st.remote_core_sha = Some(short);
        }
        Err(err) => {
            st.core_remote_error = Some(err);
        }
    }

    match upstream_main {
        Ok(full_sha) => {
            let short = short_sha(&full_sha);
            if !node_core_shas.is_empty() && node_core_shas.iter().all(|s| s.is_some()) {
                let all_match = node_core_shas
                    .iter()
                    .all(|s| s.is_some_and(|local| shas_match(local, &full_sha)));
                st.upstream_differs = Some(!all_match);
            }
            st.upstream_main_sha = Some(short);
        }
        Err(err) => {
            st.upstream_error = Some(err);
        }
    }

    if let Some(probe) = recipes_target {
        let out = probe.evaluate(nodes, |p| p.recipes_sha.as_deref());
        st.recipes_checked = true;
        st.recipes_repo_url = Some(out.url);
        st.recipes_branch = Some(out.branch);
        st.remote_recipes_sha = out.remote_sha;
        st.recipes_update_available = out.update_available;
        st.recipes_remote_error = out.remote_error;
    }

    if let Some(probe) = diffusion_recipes_target {
        let out = probe.evaluate(nodes, |p| p.diffusion_recipes_sha.as_deref());
        st.diffusion_recipes_checked = true;
        st.diffusion_recipes_repo_url = Some(out.url);
        st.diffusion_recipes_branch = Some(out.branch);
        st.remote_diffusion_recipes_sha = out.remote_sha;
        st.diffusion_recipes_update_available = out.update_available;
        st.diffusion_recipes_remote_error = out.remote_error;
    }

    st
}

pub(super) async fn resolve_remote_sha_with_timeout(
    url: &str,
    branch: &str,
    timeout: Duration,
) -> Result<String, String> {
    let safe_url = crate::gateway::redact_url_credentials(url);
    let ref_spec = format!("refs/heads/{branch}");
    let mut cmd = Command::new("git");
    cmd.args(["ls-remote", "--heads", "--", url, &ref_spec])
        .env("GIT_TERMINAL_PROMPT", "0")
        .env("GIT_ASKPASS", "true")
        .env(
            "GIT_SSH_COMMAND",
            "ssh -o BatchMode=yes -o ConnectTimeout=5 -o StrictHostKeyChecking=yes",
        );

    const MAX_LS_REMOTE_BYTES: usize = 64 * 1024;
    let out = match crate::proc_runner::run_bounded_output(cmd, timeout, MAX_LS_REMOTE_BYTES).await
    {
        Ok(crate::proc_runner::BoundedOutcome::Exited(out)) => out,
        Ok(crate::proc_runner::BoundedOutcome::TimedOut) => {
            return Err(format!(
                "git ls-remote {safe_url} timed out after {}s",
                timeout.as_secs()
            ));
        }
        Err(e) => return Err(format!("failed to run git ls-remote: {e}")),
    };
    if !out.status.success() {
        let stderr = String::from_utf8_lossy(&out.stderr).trim().to_owned();
        return Err(format!(
            "git ls-remote {safe_url} {branch} failed: {stderr}"
        ));
    }
    let stdout = String::from_utf8_lossy(&out.stdout);
    let sha = stdout
        .lines()
        .next()
        .and_then(|l| l.split_whitespace().next())
        .unwrap_or("")
        .trim();
    if sha.len() < 7 || !sha.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(format!(
            "branch '{branch}' not found on remote {safe_url} (git ls-remote returned no commit SHA)"
        ));
    }
    Ok(sha.to_owned())
}

pub(super) async fn resolve_remote_sha(url: &str, branch: &str) -> Result<String, String> {
    resolve_remote_sha_with_timeout(url, branch, LS_REMOTE_TIMEOUT).await
}
