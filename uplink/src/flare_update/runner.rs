use super::*;
use std::sync::atomic::{AtomicBool, Ordering};
use tokio::time::Instant;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct NodePhaseError {
    pub(super) code: Option<i32>,
    pub(super) message: String,
    pub(super) local_spawn_not_found: bool,
}

impl NodePhaseError {
    fn new(code: Option<i32>, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            local_spawn_not_found: false,
        }
    }
}

/// Return `true` when an SSH exit code `255` indicates an OpenSSH transport failure rather than
/// a remote helper exiting `255` for its own reason.
pub(super) fn is_ssh_transport_255(stdout_non_empty: bool, stderr_lines: &[String]) -> bool {
    let mut saw_flare_update = false;
    for line in stderr_lines {
        let lower = line.to_ascii_lowercase();
        if lower.contains("[flare-update]") {
            saw_flare_update = true;
            continue;
        }
        if lower.contains("ssh:")
            || lower.contains("connection ")
            || lower.contains("could not resolve")
            || lower.contains("no route to host")
            || lower.contains("operation timed out")
            || lower.contains("kex_exchange")
            || lower.contains("permission denied")
            || lower.contains("host key verification failed")
            || lower.contains("broken pipe")
        {
            return true;
        }
    }
    !stdout_non_empty && !saw_flare_update
}

fn is_spawn_enoent(msg: &str) -> bool {
    let lower = msg.to_ascii_lowercase();
    lower.contains("no such file or directory") || lower.contains("os error 2")
}

/// Execute per-item async tasks in parallel, retaining each item outside `tokio::spawn` so a
/// task panic or cancellation (`JoinError`) is always returned paired with its item.
pub(super) async fn fan_out_items<I, T, F, Fut>(
    items: &[I],
    make_future: F,
) -> Vec<(I, Result<T, tokio::task::JoinError>)>
where
    I: Clone,
    T: Send + 'static,
    F: Fn(&I) -> Fut,
    Fut: std::future::Future<Output = T> + Send + 'static,
{
    let mut handles = Vec::with_capacity(items.len());
    for item in items {
        let fut = make_future(item);
        handles.push((item.clone(), tokio::spawn(fut)));
    }
    let mut out = Vec::with_capacity(handles.len());
    for (item, handle) in handles {
        out.push((item, handle.await));
    }
    out
}

/// Execute per-node phase futures in parallel and map any task panic/cancellation (`JoinError`)
/// to an explicit [`NodePhaseError`] so callers always fail closed.
pub(super) async fn fan_out_node_phases<F, Fut>(
    nodes: &[(String, MaintRole)],
    run: F,
) -> Vec<(String, MaintRole, Result<Vec<String>, NodePhaseError>)>
where
    F: Fn(String, MaintRole) -> Fut,
    Fut: std::future::Future<Output = Result<Vec<String>, NodePhaseError>> + Send + 'static,
{
    let results = fan_out_items(nodes, |(node, role)| run(node.clone(), *role)).await;
    results
        .into_iter()
        .map(|((node, role), joined)| {
            let res = match joined {
                Ok(res) => res,
                Err(join_err) => Err(NodePhaseError::new(
                    None,
                    format!("task panicked or cancelled: {join_err}"),
                )),
            };
            (node, role, res)
        })
        .collect()
}

fn is_cancelled(cancel_rx: Option<&watch::Receiver<Option<String>>>) -> bool {
    cancel_rx.is_some_and(|rx| rx.borrow().is_some())
}

async fn wait_for_cancel(cancel_rx: &mut watch::Receiver<Option<String>>) {
    loop {
        if cancel_rx.borrow().is_some() {
            return;
        }
        if cancel_rx.changed().await.is_err() {
            std::future::pending::<()>().await;
        }
    }
}

/// Sleep for `dur`, returning `true` immediately if `cancel_rx` signals cancellation.
async fn sleep_or_cancel(
    dur: Duration,
    cancel_rx: Option<&mut watch::Receiver<Option<String>>>,
) -> bool {
    match cancel_rx {
        Some(rx) => {
            if rx.borrow().is_some() {
                return true;
            }
            tokio::select! {
                _ = tokio::time::sleep(dur) => false,
                _ = wait_for_cancel(rx) => true,
            }
        }
        None => {
            tokio::time::sleep(dur).await;
            false
        }
    }
}

fn build_helper_command(
    app: &App,
    role: MaintRole,
    ssh_target: Option<&str>,
    phase_args: &[String],
) -> Result<Command, String> {
    let helper_cmd = &app.flare_update.helper_cmd;
    if role == MaintRole::Controller {
        let (prog, mut args) = if helper_cmd.is_empty() {
            (
                home_dir()
                    .join(".local/bin/chaldea-flare-update")
                    .to_string_lossy()
                    .into_owned(),
                Vec::new(),
            )
        } else {
            (helper_cmd[0].clone(), helper_cmd[1..].to_vec())
        };
        args.extend(phase_args.iter().cloned());
        let mut cmd = Command::new(&prog);
        cmd.args(&args);
        return Ok(cmd);
    }

    let target = ssh_target.ok_or_else(|| "missing SSH target for peer node".to_owned())?;
    let remote_script = if helper_cmd.is_empty() {
        format!(
            "\"$HOME/.local/bin/chaldea-flare-update\" {}",
            shell_join(phase_args)
        )
    } else {
        let mut full = helper_cmd.clone();
        full.extend(phase_args.iter().cloned());
        shell_join(&full)
    };
    let remote_cmdline = format!("bash -lc {}", crate::util::shell_quote(&remote_script));
    Ok(crate::ssh::build_peer_ssh_command(
        target,
        &remote_cmdline,
        10,
        false,
    ))
}

#[allow(clippy::too_many_arguments)]
async fn run_node_phase(
    app: Arc<App>,
    job_id: Option<u64>,
    node: &str,
    role: MaintRole,
    phase_args: &[String],
    timeout: Duration,
    cancel_rx: Option<watch::Receiver<Option<String>>>,
    orbit_addrs: &HashMap<String, String>,
) -> Result<Vec<String>, NodePhaseError> {
    let targets: Vec<Option<String>> = if role == MaintRole::Controller {
        vec![None]
    } else {
        let cands = candidate_targets(node, &app.config.ssh, orbit_addrs);
        if cands.is_empty() {
            return Err(NodePhaseError::new(
                None,
                format!("no SSH target resolved for peer {node}"),
            ));
        }
        cands.into_iter().map(Some).collect()
    };

    let mut last_err = String::new();
    for (idx, target) in targets.iter().enumerate() {
        if cancel_rx.as_ref().is_some_and(|rx| rx.borrow().is_some()) {
            return Err(NodePhaseError::new(None, "cancelled"));
        }
        if let (Some(id), Some(tgt)) = (job_id, target.as_deref()) {
            if idx == 0 {
                app.flare_update.append_line(
                    id,
                    node,
                    "stdout",
                    format!(
                        "[chaldea] running `chaldea-flare-update {}` on {node} via ssh {tgt}",
                        phase_args.first().map_or("", String::as_str)
                    ),
                );
            } else {
                app.flare_update.append_line(
                    id,
                    node,
                    "stderr",
                    format!("[chaldea] retrying {node} via fallback ssh target {tgt}"),
                );
            }
        }
        let cmd = match build_helper_command(&app, role, target.as_deref(), phase_args) {
            Ok(c) => c,
            Err(e) => {
                last_err = e;
                continue;
            }
        };

        let collected = Arc::new(Mutex::new(Vec::<String>::new()));
        let stderr_lines = Arc::new(Mutex::new(Vec::<String>::new()));
        let stdout_non_empty = Arc::new(AtomicBool::new(false));
        let make_sink = |stream: &'static str| {
            let app_s = app.clone();
            let node_s = node.to_owned();
            let col = collected.clone();
            let err_col = stderr_lines.clone();
            let out_seen = stdout_non_empty.clone();
            move |line: String| {
                if stream == "stdout" && !line.trim().is_empty() {
                    out_seen.store(true, Ordering::Relaxed);
                } else if stream == "stderr"
                    && let Ok(mut ebuf) = err_col.lock()
                {
                    ebuf.push(line.clone());
                }
                if let Ok(mut buf) = col.lock() {
                    buf.push(line.clone());
                }
                if let Some(id) = job_id {
                    app_s.flare_update.append_line(id, &node_s, stream, line);
                }
            }
        };
        let mut cancel_clone = cancel_rx.clone();
        let outcome = run_streaming_split(
            cmd,
            timeout,
            cancel_clone.as_mut(),
            make_sink("stdout"),
            make_sink("stderr"),
        )
        .await;
        let lines = collected.lock().map(|g| g.clone()).unwrap_or_default();
        let stderr_buf = stderr_lines.lock().map(|g| g.clone()).unwrap_or_default();

        match outcome {
            Ok(RunOutcome::Exited(status)) if status.success() => return Ok(lines),
            Ok(RunOutcome::Exited(status)) => {
                let code = status.code();
                // Retry next SSH candidate only when exit 255 looks like an OpenSSH transport failure.
                if role == MaintRole::Peer
                    && code == Some(255)
                    && idx + 1 < targets.len()
                    && is_ssh_transport_255(stdout_non_empty.load(Ordering::Relaxed), &stderr_buf)
                {
                    last_err = format!("ssh to {} exited 255", target.as_deref().unwrap_or(""));
                    continue;
                }
                let tail = lines
                    .iter()
                    .rev()
                    .find(|l| !l.trim().is_empty())
                    .cloned()
                    .unwrap_or_else(|| format!("exited with status {:?}", code));
                return Err(NodePhaseError::new(code, tail));
            }
            Ok(RunOutcome::TimedOut) => {
                return Err(NodePhaseError::new(
                    None,
                    format!("timed out after {}s", timeout.as_secs()),
                ));
            }
            Ok(RunOutcome::Cancelled(_)) => return Err(NodePhaseError::new(None, "cancelled")),
            Err(RunError::Spawn(msg)) if idx + 1 < targets.len() => {
                last_err = format!("cannot start command: {msg}");
                continue;
            }
            Err(RunError::Spawn(msg)) => {
                return Err(NodePhaseError {
                    code: None,
                    local_spawn_not_found: role == MaintRole::Controller && is_spawn_enoent(&msg),
                    message: format!("cannot start command: {msg}"),
                });
            }
            Err(err) => return Err(NodePhaseError::new(None, err.to_string())),
        }
    }
    Err(NodePhaseError::new(None, last_err))
}

fn node_recipe_tasks(
    update_recipes: bool,
    update_diffusion_recipes: bool,
    scope: RecipesNodeScope,
    role: MaintRole,
) -> (bool, bool) {
    let in_scope = scope == RecipesNodeScope::All || role == MaintRole::Controller;
    (
        update_recipes && in_scope,
        update_diffusion_recipes && in_scope,
    )
}

pub(super) fn build_phase_args(target: &FlareUpdateTarget, role: MaintRole) -> Vec<String> {
    let (node_updates_recipes, node_updates_diffusion) = node_recipe_tasks(
        target.update_recipes,
        target.update_diffusion_recipes,
        target.recipes_nodes,
        role,
    );
    let mut args = vec![
        "build".to_owned(),
        "--core-dir".to_owned(),
        target.core_dir.clone(),
        "--core-url".to_owned(),
        target.core_repo_url.clone(),
        "--core-branch".to_owned(),
        target.core_branch.clone(),
        "--build-selene".to_owned(),
        if target.build_selene { "1" } else { "0" }.to_owned(),
        "--update-recipes".to_owned(),
        if node_updates_recipes { "1" } else { "0" }.to_owned(),
        "--update-diffusion-recipes".to_owned(),
        if node_updates_diffusion { "1" } else { "0" }.to_owned(),
        "--clean-dirty".to_owned(),
        if target.clean_dirty { "1" } else { "0" }.to_owned(),
    ];
    if let Some(ref sha) = target.pinned_core_sha {
        args.push("--core-sha".to_owned());
        args.push(sha.clone());
    }
    if node_updates_recipes {
        args.push("--recipes-dir".to_owned());
        args.push(target.recipes_dir.clone());
        args.push("--recipes-url".to_owned());
        args.push(target.recipes_repo_url.clone());
        args.push("--recipes-branch".to_owned());
        args.push(target.recipes_branch.clone());
        if let Some(ref sha) = target.pinned_recipes_sha {
            args.push("--recipes-sha".to_owned());
            args.push(sha.clone());
        }
    }
    if node_updates_diffusion {
        args.push("--diffusion-recipes-dir".to_owned());
        args.push(target.diffusion_recipes_dir.clone());
        args.push("--diffusion-recipes-url".to_owned());
        args.push(target.diffusion_recipes_repo_url.clone());
        args.push("--diffusion-recipes-branch".to_owned());
        args.push(target.diffusion_recipes_branch.clone());
        if let Some(ref sha) = target.pinned_diffusion_recipes_sha {
            args.push("--diffusion-recipes-sha".to_owned());
            args.push(sha.clone());
        }
    }
    args
}

pub(super) fn install_phase_args(target: &FlareUpdateTarget, role: MaintRole) -> Vec<String> {
    let (node_updates_recipes, node_updates_diffusion) = node_recipe_tasks(
        target.update_recipes,
        target.update_diffusion_recipes,
        target.recipes_nodes,
        role,
    );
    let mut args = vec![
        "install".to_owned(),
        "--core-dir".to_owned(),
        target.core_dir.clone(),
        "--build-selene".to_owned(),
        if target.build_selene { "1" } else { "0" }.to_owned(),
        "--install-agent".to_owned(),
        if target.install_agent { "1" } else { "0" }.to_owned(),
        "--update-recipes".to_owned(),
        if node_updates_recipes { "1" } else { "0" }.to_owned(),
        "--update-diffusion-recipes".to_owned(),
        if node_updates_diffusion { "1" } else { "0" }.to_owned(),
    ];
    if node_updates_recipes {
        args.push("--recipes-dir".to_owned());
        args.push(target.recipes_dir.clone());
    }
    if node_updates_diffusion {
        args.push("--diffusion-recipes-dir".to_owned());
        args.push(target.diffusion_recipes_dir.clone());
    }
    args
}

pub(super) struct VerifyPhaseSpec<'a> {
    pub(super) core_dir: &'a str,
    pub(super) recipes_dir: &'a str,
    pub(super) diffusion_recipes_dir: &'a str,
    pub(super) update_recipes: bool,
    pub(super) update_diffusion_recipes: bool,
    pub(super) recipes_nodes: RecipesNodeScope,
    pub(super) build_selene: bool,
}

impl<'a> VerifyPhaseSpec<'a> {
    fn from_target(t: &'a FlareUpdateTarget) -> Self {
        Self {
            core_dir: &t.core_dir,
            recipes_dir: &t.recipes_dir,
            diffusion_recipes_dir: &t.diffusion_recipes_dir,
            update_recipes: t.update_recipes,
            update_diffusion_recipes: t.update_diffusion_recipes,
            recipes_nodes: t.recipes_nodes,
            build_selene: t.build_selene,
        }
    }

    fn from_settings(s: &'a FlareUpdateSettings) -> Self {
        Self {
            core_dir: &s.core_dir,
            recipes_dir: &s.recipes_dir,
            diffusion_recipes_dir: &s.diffusion_recipes_dir,
            update_recipes: s.update_recipes,
            update_diffusion_recipes: s.update_diffusion_recipes,
            recipes_nodes: s.recipes_nodes,
            build_selene: s.build_selene,
        }
    }
}

pub(super) fn verify_phase_args(spec: &VerifyPhaseSpec<'_>, role: MaintRole) -> Vec<String> {
    let (node_updates_recipes, node_updates_diffusion) = node_recipe_tasks(
        spec.update_recipes,
        spec.update_diffusion_recipes,
        spec.recipes_nodes,
        role,
    );
    vec![
        "verify".to_owned(),
        "--core-dir".to_owned(),
        spec.core_dir.to_owned(),
        "--recipes-dir".to_owned(),
        spec.recipes_dir.to_owned(),
        "--update-recipes".to_owned(),
        if node_updates_recipes { "1" } else { "0" }.to_owned(),
        "--diffusion-recipes-dir".to_owned(),
        spec.diffusion_recipes_dir.to_owned(),
        "--update-diffusion-recipes".to_owned(),
        if node_updates_diffusion { "1" } else { "0" }.to_owned(),
        "--build-selene".to_owned(),
        if spec.build_selene { "1" } else { "0" }.to_owned(),
    ]
}

async fn audit_flare_update(app: &App, job: &FlareUpdateJob, event: &str) {
    let redacted_core_url = crate::gateway::redact_url_credentials(&job.target.core_repo_url);
    app.record_audit(
        "maintenance",
        json!({
            "at": now_millis(),
            "event": event,
            "flare_update_job": job.id,
            "state": job.state,
            "key": job.requested_by,
            "channel": job.target.channel.as_str(),
            "target_version": job.target.target_version,
            "nodes": job.order,
            "core_repo_url": redacted_core_url,
            "core_branch": job.target.core_branch,
            "pinned_core_sha": job.target.pinned_core_sha,
            "recipes_branch": job.target.recipes_branch,
            "pinned_recipes_sha": job.target.pinned_recipes_sha,
            "update_diffusion_recipes": job.target.update_diffusion_recipes,
            "diffusion_recipes_branch": job.target.diffusion_recipes_branch,
            "pinned_diffusion_recipes_sha": job.target.pinned_diffusion_recipes_sha,
            "agents_untouched": job.agents_untouched,
            "parity_ok": job.parity_ok,
            "error": job.error,
        }),
    )
    .await;
}

fn find_node_entry<'a, T>(map: &'a BTreeMap<String, T>, node: &str) -> Option<&'a T> {
    map.get(node).or_else(|| {
        map.iter()
            .find(|(k, _)| crate::sys::same_spark_node(k, node))
            .map(|(_, v)| v)
    })
}

fn reject_overrides_when_disabled(
    enabled: bool,
    overrides: &[Option<&str>],
    err_msg: &str,
) -> Result<(), MaintError> {
    if !enabled
        && overrides
            .iter()
            .any(|o| o.is_some_and(|s| !s.trim().is_empty()))
    {
        return Err(MaintError::BadRequest(err_msg.to_owned()));
    }
    Ok(())
}

fn resolve_validated_override(
    field: &str,
    raw: Option<&str>,
    fallback: &str,
    validate: fn(&str, &str) -> Result<String, String>,
) -> Result<String, MaintError> {
    match raw.map(str::trim).filter(|s| !s.is_empty()) {
        Some(val) => validate(field, val).map_err(MaintError::BadRequest),
        None => Ok(fallback.to_owned()),
    }
}

fn record_parity_report(app: &App, report: ParityReport) -> ParityReport {
    {
        let mut guard = app
            .flare_update
            .inner
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        guard.last_parity = Some(report.clone());
    }
    app.flare_update.persist_latest();
    report
}

#[allow(clippy::too_many_arguments)]
async fn finalize_verified_job(
    app: &App,
    job_id: u64,
    channel: FlareUpdateChannel,
    order: Vec<String>,
    parity_map: BTreeMap<String, FlareNodeParity>,
    parity_ok: bool,
    mismatches: Vec<String>,
    extra_failures: Vec<String>,
    warnings: Vec<String>,
) {
    record_parity_report(
        app,
        ParityReport {
            checked_at: now_millis(),
            channel,
            parity_ok,
            mismatches: mismatches.clone(),
            order,
            nodes: parity_map,
            remote: None,
        },
    );
    if !extra_failures.is_empty() || !parity_ok {
        let mut reasons = extra_failures;
        if !parity_ok {
            reasons.extend(mismatches.clone());
        }
        for warn in warnings {
            reasons.push(format!("warning: {warn}"));
        }
        let err = reasons.join("; ");
        if let Some(snap) = app.flare_update.update_job(job_id, |j| {
            j.state = FlareUpdateState::Failed;
            j.any_failed = true;
            j.parity_ok = Some(parity_ok);
            j.parity_mismatches = mismatches;
            j.error = Some(err.clone());
            j.finished_at = Some(now_millis());
        }) {
            audit_flare_update(app, &snap, "flare_update_failed").await;
            notify_flare_update(app, &snap).await;
        }
    } else if let Some(snap) = app.flare_update.update_job(job_id, |j| {
        j.state = FlareUpdateState::Succeeded;
        j.parity_ok = Some(true);
        j.parity_mismatches.clear();
        j.error = if warnings.is_empty() {
            None
        } else {
            Some(format!("warning: {}", warnings.join("; ")))
        };
        j.finished_at = Some(now_millis());
    }) {
        audit_flare_update(app, &snap, "flare_update_finished").await;
        notify_flare_update(app, &snap).await;
    }
}

/// Compute lowercase hex SHA-256 of a file using streaming reads (bounded memory).
fn file_sha256_hex(path: &std::path::Path) -> Option<String> {
    use sha2::{Digest, Sha256};
    use std::io::Read;

    let mut file = fs::File::open(path).ok()?;
    let mut hasher = Sha256::new();
    let mut buf = [0u8; 16 * 1024];
    loop {
        let n = file.read(&mut buf).ok()?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    let digest = hasher.finalize();
    let mut hex = String::with_capacity(digest.len() * 2);
    for b in digest {
        use std::fmt::Write;
        let _ = write!(&mut hex, "{b:02x}");
    }
    Some(hex)
}

/// Record a `release:<normalized_version> <bin_sha256>` marker in
/// `<home>/.local/bin/.chaldea-flare-built-sha` after a verified `release` upgrade, or unlink
/// any stale source-build marker when `version` is `None` or `~/.local/bin/flare` is absent.
///
/// This prevents a subsequent source-mode `chaldea-flare-update verify` from emitting false
/// `binary-modified` drift against an old source checkout while still detecting unexpected
/// post-install binary modifications.
pub(super) fn write_release_built_sha_marker(
    home: &std::path::Path,
    version: Option<&str>,
) -> Result<(), String> {
    let bin_dir = home.join(".local/bin");
    let marker = bin_dir.join(".chaldea-flare-built-sha");
    let flare_bin = bin_dir.join("flare");
    if let Some(norm) = version.and_then(parity::normalize_release_version)
        && flare_bin.is_file()
    {
        let hash = file_sha256_hex(&flare_bin)
            .ok_or_else(|| format!("failed to hash {} for release marker", flare_bin.display()))?;
        let content = format!("release:{norm} {hash}\n");
        return crate::config::write_atomic_bytes_0600(&marker, content.as_bytes())
            .map_err(|e| format!("failed to write {}: {e}", marker.display()));
    }
    match fs::remove_file(&marker) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(format!("failed to remove stale {}: {e}", marker.display())),
    }
}

fn effective_flare_home(app: &App) -> Option<PathBuf> {
    app.flare
        .environment
        .iter()
        .rev()
        .find(|(k, _)| k == "HOME")
        .map(|(_, v)| PathBuf::from(v))
        .or_else(crate::util::home_dir_opt)
}

/// Fixed POSIX script executed on peer nodes via SSH with the validated release version passed as
/// positional argument `$1` (never interpolated). Delegates to `chaldea-flare-update mark-release`
/// when present and up-to-date (falling back to the inline writer only when an older helper exits
/// `2`), otherwise writes `release:<ver> <bin_sha256>` (or unlinks a stale source marker) directly.
const REMOTE_MARK_RELEASE_SCRIPT: &str = "\
ver=\"$1\"; \
if [ -x \"$HOME/.local/bin/chaldea-flare-update\" ]; then \
  rc=0; \
  if [ -n \"$ver\" ]; then \
    \"$HOME/.local/bin/chaldea-flare-update\" mark-release --version \"$ver\" >/dev/null || rc=$?; \
  else \
    \"$HOME/.local/bin/chaldea-flare-update\" mark-release >/dev/null || rc=$?; \
  fi; \
  if [ \"$rc\" -eq 0 ]; then exit 0; fi; \
  if [ \"$rc\" -ne 2 ] && [ \"$rc\" -ne 64 ]; then exit \"$rc\"; fi; \
fi; \
bin=\"$HOME/.local/bin/flare\"; \
marker=\"$HOME/.local/bin/.chaldea-flare-built-sha\"; \
if [ -n \"$ver\" ] && [ -f \"$bin\" ]; then \
  if [ -d \"$marker\" ]; then \
    echo \"failed to write $marker: path is a directory\" >&2; \
    exit 1; \
  fi; \
  hash=''; \
  if command -v sha256sum >/dev/null 2>&1; then \
    hash=\"$(sha256sum \"$bin\" 2>/dev/null | awk '{print $1}')\"; \
  elif command -v shasum >/dev/null 2>&1; then \
    hash=\"$(shasum -a 256 \"$bin\" 2>/dev/null | awk '{print $1}')\"; \
  fi; \
  if [ -z \"$hash\" ]; then \
    echo \"failed to compute sha256 for $bin\" >&2; \
    exit 1; \
  fi; \
  if ! mkdir -p \"$HOME/.local/bin\"; then \
    echo \"failed to create $HOME/.local/bin\" >&2; \
    exit 1; \
  fi; \
  tmp=\"$(mktemp \"$HOME/.local/bin/.chaldea-flare-built-sha.XXXXXX\")\" || { \
    echo \"failed to create temporary release marker\" >&2; \
    exit 1; \
  }; \
  if ! printf 'release:%s %s\\n' \"$ver\" \"$hash\" > \"$tmp\" || ! mv -f \"$tmp\" \"$marker\"; then \
    rm -f \"$tmp\"; \
    echo \"failed to write $marker\" >&2; \
    exit 1; \
  fi; \
else \
  if [ -d \"$marker\" ]; then \
    echo \"failed to remove stale $marker: path is a directory\" >&2; \
    exit 1; \
  fi; \
  rm -f \"$marker\" || { \
    echo \"failed to remove stale $marker\" >&2; \
    exit 1; \
  }; \
fi";

pub(super) fn build_remote_mark_release_cmdline(version: Option<&str>) -> String {
    let safe_ver = version
        .and_then(parity::normalize_release_version)
        .unwrap_or_default();
    format!(
        "sh -c {} _ {}",
        crate::util::shell_quote(REMOTE_MARK_RELEASE_SCRIPT),
        crate::util::shell_quote(&safe_ver)
    )
}

#[allow(clippy::too_many_arguments)]
async fn record_release_marker_on_node(
    app: &Arc<App>,
    job_id: u64,
    node: &str,
    role: MaintRole,
    version: &str,
    orbit_addrs: &HashMap<String, String>,
    cancel_rx: Option<watch::Receiver<Option<String>>>,
) -> Result<(), String> {
    if is_cancelled(cancel_rx.as_ref()) {
        return Err("cancelled".to_owned());
    }
    let norm = parity::normalize_release_version(version)
        .ok_or_else(|| format!("invalid observed release version '{version}'"))?;
    if !app.flare_update.helper_cmd.is_empty() {
        let args = vec!["mark-release".to_owned(), "--version".to_owned(), norm];
        return run_node_phase(
            app.clone(),
            Some(job_id),
            node,
            role,
            &args,
            VERIFY_TIMEOUT,
            cancel_rx,
            orbit_addrs,
        )
        .await
        .map(|_| ())
        .map_err(|err| match err.code {
            Some(c) => format!("mark-release helper exited {c}: {}", err.message),
            None => format!("mark-release helper failed: {}", err.message),
        });
    }

    if role == MaintRole::Controller {
        let Some(home) = effective_flare_home(app) else {
            return Err("cannot determine controller HOME directory".to_owned());
        };
        return tokio::task::spawn_blocking(move || {
            write_release_built_sha_marker(&home, Some(&norm))
        })
        .await
        .map_err(|e| format!("marker write task failed: {e}"))?;
    }

    let remote_cmdline = build_remote_mark_release_cmdline(Some(&norm));
    let cands = candidate_targets(node, &app.config.ssh, orbit_addrs);
    if cands.is_empty() {
        return Err(format!("no SSH target resolved for peer {node}"));
    }
    let mut last_err = String::new();
    for target in cands {
        if is_cancelled(cancel_rx.as_ref()) {
            return Err("cancelled".to_owned());
        }
        let cmd = crate::ssh::build_peer_ssh_command(&target, &remote_cmdline, 5, false);
        let stderr_buf = Arc::new(Mutex::new(Vec::<String>::new()));
        let err_sink_buf = stderr_buf.clone();
        let mut cancel_clone = cancel_rx.clone();
        match run_streaming_split(
            cmd,
            VERIFY_TIMEOUT,
            cancel_clone.as_mut(),
            |_| {},
            move |line| {
                if let Ok(mut buf) = err_sink_buf.lock()
                    && buf.len() < 32
                {
                    buf.push(line);
                }
            },
        )
        .await
        {
            Ok(RunOutcome::Exited(status)) if status.success() => {
                return Ok(());
            }
            Ok(RunOutcome::Exited(status)) => {
                let stderr = stderr_buf.lock().map(|g| g.join("; ")).unwrap_or_default();
                let stderr = stderr.trim();
                last_err = if stderr.is_empty() {
                    format!("ssh {target} exited with status {:?}", status.code())
                } else {
                    format!("ssh {target} exited {:?}: {stderr}", status.code())
                };
            }
            Ok(RunOutcome::TimedOut) => {
                last_err = format!("ssh {target} timed out after {}s", VERIFY_TIMEOUT.as_secs());
            }
            Ok(RunOutcome::Cancelled(_)) => {
                return Err("cancelled".to_owned());
            }
            Err(err) => {
                last_err = format!("ssh {target} failed: {err}");
            }
        }
    }
    Err(last_err)
}

async fn record_release_markers_across_nodes(
    app: &Arc<App>,
    job_id: u64,
    verified_nodes: &[(String, MaintRole, String)],
    orbit_addrs: &HashMap<String, String>,
    cancel_rx: Option<watch::Receiver<Option<String>>>,
) -> Vec<(String, String)> {
    let outcomes = fan_out_items(verified_nodes, |(node, role, observed_ver)| {
        let app_c = app.clone();
        let node_c = node.clone();
        let role_c = *role;
        let ver_c = observed_ver.clone();
        let orbit_c = orbit_addrs.clone();
        let cancel_c = cancel_rx.clone();
        async move {
            record_release_marker_on_node(
                &app_c, job_id, &node_c, role_c, &ver_c, &orbit_c, cancel_c,
            )
            .await
        }
    })
    .await;
    let mut failures = Vec::new();
    for ((node, _, _), joined) in outcomes {
        match joined {
            Ok(Ok(())) => {}
            Ok(Err(err)) => failures.push((node, err)),
            Err(join_err) => {
                failures.push((
                    node,
                    format!("marker task panicked or cancelled: {join_err}"),
                ));
            }
        }
    }
    failures
}

/// Result of verifying a single target node inside [`verify_fanout`].
pub(super) struct NodeVerifyOutcome {
    pub(super) node: String,
    pub(super) role: MaintRole,
    pub(super) parity: FlareNodeParity,
    pub(super) error: Option<(Option<i32>, String)>,
}

/// Execute per-node verify tasks in parallel across `all_nodes`, ALWAYS returning exactly one
/// [`NodeVerifyOutcome`] per requested node in `all_nodes` order. If a spawned task panics or is
/// cancelled (`JoinError`), synthesizes an explicit failure entry (`agent_state: Some("error")`)
/// so partial probes can never silently report `parity_ok = true`.
pub(super) async fn verify_fanout<F, Fut>(
    all_nodes: &[(String, MaintRole)],
    probe: F,
) -> Vec<NodeVerifyOutcome>
where
    F: Fn(String, MaintRole) -> Fut,
    Fut: std::future::Future<Output = (FlareNodeParity, Option<(Option<i32>, String)>)>
        + Send
        + 'static,
{
    let joined = fan_out_items(all_nodes, |(node, role)| probe(node.clone(), *role)).await;
    let mut out = Vec::with_capacity(joined.len());
    for ((node, role), res) in joined {
        match res {
            Ok((parity, error)) => out.push(NodeVerifyOutcome {
                node,
                role,
                parity,
                error,
            }),
            Err(join_err) => {
                let parity = FlareNodeParity {
                    agent_state: Some("error".to_owned()),
                    ..FlareNodeParity::default()
                };
                out.push(NodeVerifyOutcome {
                    node,
                    role,
                    parity,
                    error: Some((
                        None,
                        format!("verify task panicked or cancelled: {join_err}"),
                    )),
                });
            }
        }
    }
    out
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ReleaseNodeScope {
    Start,
    Verify,
}

/// Resolve target nodes for `release` channel operations.
///
/// When `OrbitWire` is available:
/// - For [`ReleaseNodeScope::Verify`], always inspects the full `orbit.toml` cluster node list
///   even if `[maintenance].nodes` restricts OS maintenance to a subset.
/// - For [`ReleaseNodeScope::Start`], derives nodes from `orbit.toml` when `[maintenance].nodes`
///   is empty, and rejects any `[maintenance].nodes` subset that omits an Orbit cluster node
///   because `flare orbit update` upgrades the entire cluster.
fn resolve_release_target_nodes(
    app: &App,
    requested: &[String],
    local_short: &str,
    scope: ReleaseNodeScope,
) -> Result<(Vec<String>, Option<String>), MaintError> {
    if requested.is_empty()
        && let Some(wire) = app.flare.wire.as_ref().filter(|w| w.is_available())
    {
        let orbit_nodes = wire.cluster_node_names().map_err(|e| {
            MaintError::Conflict(format!(
                "cannot read Orbit cluster nodes from orbit.toml: {e}"
            ))
        })?;
        if orbit_nodes.is_empty() {
            return Err(MaintError::BadRequest(
                "no cluster nodes configured in orbit.toml".into(),
            ));
        }
        if scope == ReleaseNodeScope::Verify || app.config.maintenance.nodes.is_empty() {
            let (peers, controller) = plan_node_order(&orbit_nodes, local_short);
            if peers.is_empty() && controller.is_none() {
                return Err(MaintError::BadRequest("no cluster nodes selected".into()));
            }
            return Ok((peers, controller));
        }
        let missing: Vec<&str> = orbit_nodes
            .iter()
            .filter(|on| {
                !app.config
                    .maintenance
                    .nodes
                    .iter()
                    .any(|mn| crate::sys::same_spark_node(on, mn))
            })
            .map(String::as_str)
            .collect();
        if !missing.is_empty() {
            return Err(MaintError::BadRequest(format!(
                "release channel updates the entire Orbit cluster via `flare orbit update`, but [maintenance].nodes omits cluster node(s) {}; clear [maintenance].nodes or list all Orbit cluster nodes",
                missing.join(", ")
            )));
        }
    }
    if requested.is_empty() && scope == ReleaseNodeScope::Verify {
        let store_nodes = app.store.node_names();
        if !app.config.maintenance.nodes.is_empty() && !store_nodes.is_empty() {
            let mut combined = app.config.maintenance.nodes.clone();
            for sn in store_nodes {
                if !combined
                    .iter()
                    .any(|existing| crate::sys::same_spark_node(existing, &sn))
                {
                    combined.push(sn);
                }
            }
            let (peers, controller) = plan_node_order(&combined, local_short);
            if peers.is_empty() && controller.is_none() {
                return Err(MaintError::BadRequest("no cluster nodes selected".into()));
            }
            return Ok((peers, controller));
        }
    }
    resolve_target_nodes(app, requested, local_short)
}

/// Maximum age of cached `Store` `NodeAgentInfo` accepted by CLI-only release prechecks before
/// forcing a live `flare orbit ls` refresh.
pub(super) const RELEASE_PRECHECK_CACHE_MAX_AGE: Duration = Duration::from_secs(60);

/// Precheck `self_update == true` across all target nodes before starting a `release` upgrade.
///
/// When `OrbitWire` is available, always performs a fresh `HELLO` probe at operation time so
/// cached telemetry never bypasses capability verification for a cluster-wide upgrade. In
/// CLI-only mode (no `OrbitWire`), requires fresh `Store` telemetry within
/// [`RELEASE_PRECHECK_CACHE_MAX_AGE`] and refreshes via `flare orbit ls` when any target is
/// missing or stale. Fails closed (`409 Conflict`) whenever any target lacks positive
/// `self_update == true` confirmation.
async fn precheck_release_self_update(
    app: &App,
    target_nodes: &[String],
) -> Result<(), MaintError> {
    let mut unsupported = Vec::new();
    let mut unreachable = Vec::new();
    let mut unverified = Vec::new();

    if let Some(wire) = app.flare.wire.as_ref().filter(|w| w.is_available()) {
        let probed = wire.probe_all_hellos().await.map_err(|err| {
            MaintError::Conflict(format!(
                "cannot probe Orbit agents before release-channel update: {err}"
            ))
        })?;

        let mut synced = Vec::with_capacity(probed.len());
        for (node, res) in &probed {
            match res {
                Ok(hello) => synced.push((
                    node.clone(),
                    crate::flare::NodeAgentInfo::from_orbit_hello(hello),
                )),
                Err(_) => synced.push((node.clone(), None)),
            }
        }
        if !synced.is_empty() {
            app.store.sync_node_agents(&synced);
        }

        for node in target_nodes {
            match find_node_entry(&probed, node) {
                Some(Ok(hello)) => {
                    if !hello.self_update {
                        unsupported.push(node.clone());
                    }
                }
                Some(Err(err)) => unreachable.push(format!("{node} ({err})")),
                None => unverified.push(format!("{node} (not listed in orbit.toml)")),
            }
        }
    } else {
        let mut cached = app.store.fresh_node_agents(RELEASE_PRECHECK_CACHE_MAX_AGE);
        let needs_refresh = target_nodes
            .iter()
            .any(|n| !find_node_entry(&cached, n).is_some_and(Option::is_some));
        if needs_refresh && let Ok(ls) = app.flare.ls().await {
            app.store.sync_node_agents_from_ls(&ls.nodes);
            cached = app.store.fresh_node_agents(RELEASE_PRECHECK_CACHE_MAX_AGE);
        }

        for node in target_nodes {
            match find_node_entry(&cached, node) {
                Some(Some(agent)) => {
                    if !agent.self_update {
                        unsupported.push(node.clone());
                    }
                }
                Some(None) | None => {
                    unverified.push(format!("{node} (no Orbit agent telemetry available)"));
                }
            }
        }
    }

    if !unsupported.is_empty() {
        return Err(MaintError::Conflict(format!(
            "cannot run release-channel update: node(s) {} report self_update=false (pre-v0.7.11 flare-agent) — run a one-time `flare agent install` on those nodes or switch the update channel to `source`",
            unsupported.join(", ")
        )));
    }
    if !unreachable.is_empty() {
        return Err(MaintError::Conflict(format!(
            "cannot verify self_update support on unreachable node(s): {}",
            unreachable.join("; ")
        )));
    }
    if !unverified.is_empty() {
        return Err(MaintError::Conflict(format!(
            "cannot verify self_update support on node(s): {} — ensure Orbit wire telemetry is available or switch the update channel to `source`",
            unverified.join("; ")
        )));
    }
    Ok(())
}

const REMOTE_VERSION_AND_AGENT_CMD: &str = "ver=''; \
    if [ -x \"$HOME/.local/bin/flare\" ]; then ver=\"$(\"$HOME/.local/bin/flare\" --version 2>/dev/null | head -n 1)\"; \
    elif command -v flare >/dev/null 2>&1; then ver=\"$(flare --version 2>/dev/null | head -n 1)\"; fi; \
    st='unknown'; \
    if command -v systemctl >/dev/null 2>&1; then \
      if systemctl --user is-active --quiet flare-agent.service 2>/dev/null; then st='active'; \
      elif systemctl --user list-unit-files flare-agent.service 2>/dev/null | grep -q flare-agent; then \
        st=\"$(systemctl --user is-active flare-agent.service 2>/dev/null || true)\"; \
        [ -z \"$st\" ] && st='inactive'; \
      fi; \
    fi; \
    printf 'VER=%s\\nAGENT=%s\\n' \"$ver\" \"$st\"";

fn normalize_agent_state(raw: &str) -> String {
    match raw.trim() {
        "active" => "active".to_owned(),
        "inactive" => "inactive".to_owned(),
        "failed" => "failed".to_owned(),
        "activating" => "activating".to_owned(),
        "deactivating" => "deactivating".to_owned(),
        _ => "unknown".to_owned(),
    }
}

pub(super) fn parse_fallback_probe_output(stdout: &str) -> FlareNodeParity {
    let mut flare_version = None;
    let mut agent_state = "unknown".to_owned();
    for line in stdout.lines() {
        let trimmed = line.trim();
        if let Some(v) = trimmed.strip_prefix("VER=") {
            let clean = v.trim();
            if !clean.is_empty() {
                flare_version = Some(clean.to_owned());
            }
        } else if let Some(st) = trimmed.strip_prefix("AGENT=") {
            agent_state = normalize_agent_state(st);
        }
    }
    FlareNodeParity {
        flare_version,
        agent_state: Some(agent_state),
        ..FlareNodeParity::default()
    }
}

async fn probe_local_systemd_agent_state() -> String {
    let mut cmd = Command::new("systemctl");
    cmd.args(["--user", "is-active", "flare-agent.service"]);
    if let Ok(crate::proc_runner::BoundedOutcome::Exited(out)) =
        crate::proc_runner::run_bounded_output(cmd, Duration::from_secs(5), 4096).await
    {
        let stdout = String::from_utf8_lossy(&out.stdout);
        let state = stdout.lines().next().map(str::trim).unwrap_or("");
        if matches!(state, "active" | "failed" | "activating" | "deactivating") {
            return state.to_owned();
        }
        if state == "inactive" {
            let mut list_cmd = Command::new("systemctl");
            list_cmd.args(["--user", "list-unit-files", "flare-agent.service"]);
            if let Ok(crate::proc_runner::BoundedOutcome::Exited(lout)) =
                crate::proc_runner::run_bounded_output(list_cmd, Duration::from_secs(5), 4096).await
                && String::from_utf8_lossy(&lout.stdout).contains("flare-agent")
            {
                return "inactive".to_owned();
            }
        }
    }
    "unknown".to_owned()
}

async fn probe_node_flare_version_fallback(
    app: &App,
    node: &str,
    role: MaintRole,
    orbit_addrs: &HashMap<String, String>,
) -> FlareNodeParity {
    if role == MaintRole::Controller {
        let ver = app.flare.version().await;
        let agent_state = if ver.is_none() {
            "unknown".to_owned()
        } else if let Ok(ls) = app.flare.ls().await
            && let Some(ls_node) = ls
                .nodes
                .iter()
                .find(|n| crate::sys::same_spark_node(&n.name, node))
        {
            // `ls_node.reachable` verifies live Orbit RPC connectivity to `flare-agent`.
            if ls_node.reachable {
                "active".to_owned()
            } else {
                "unreachable".to_owned()
            }
        } else {
            probe_local_systemd_agent_state().await
        };
        return FlareNodeParity {
            flare_version: ver,
            agent_state: Some(agent_state),
            ..FlareNodeParity::default()
        };
    }
    let cands = candidate_targets(node, &app.config.ssh, orbit_addrs);
    for target in cands {
        let cmd =
            crate::ssh::build_peer_ssh_command(&target, REMOTE_VERSION_AND_AGENT_CMD, 5, false);
        if let Ok(crate::proc_runner::BoundedOutcome::Exited(out)) =
            crate::proc_runner::run_bounded_output(cmd, VERIFY_TIMEOUT, 16 * 1024).await
            && out.status.success()
        {
            return parse_fallback_probe_output(&String::from_utf8_lossy(&out.stdout));
        }
    }
    FlareNodeParity {
        agent_state: Some("unreachable".to_owned()),
        ..FlareNodeParity::default()
    }
}

/// Return `true` only when `chaldea-flare-update verify` failed because the helper script is
/// absent or does not support the `verify` subcommand (binary-only peer install). Transport
/// failures (e.g. SSH exit 255), timeouts, signal terminations, missing `ssh`, and helper
/// runtime/validation errors return `false` so callers surface the root error instead of burning
/// another full `VERIFY_TIMEOUT` in fallback probing.
pub(super) fn should_fallback_from_verify_helper(
    code: Option<i32>,
    msg: &str,
    local_spawn_not_found: bool,
) -> bool {
    if code == Some(255) {
        return false;
    }
    if code == Some(64) || code == Some(127) {
        return true;
    }
    if code.is_none() {
        return local_spawn_not_found;
    }
    if code == Some(2) && msg.to_ascii_lowercase().contains("usage:") {
        return true;
    }
    false
}

/// Collected parity data and probe errors for a `release` channel verification pass.
pub(super) struct ReleaseParityResult {
    pub(super) inputs: Vec<(String, MaintRole, FlareNodeParity)>,
    pub(super) nodes: BTreeMap<String, FlareNodeParity>,
    /// Fleet-wide probe error (for example, `OrbitWire::probe_all_hellos()` failing globally).
    pub(super) fleet_probe_error: Option<String>,
    /// Per-node helper or task probe errors recorded when fallback probing is skipped.
    pub(super) node_probe_errors: BTreeMap<String, String>,
}

/// Evaluate fleet-wide release parity while preserving explicit fleet-level and per-node probe
/// errors in the mismatch list.
fn evaluate_release_parity_result(
    res: &ReleaseParityResult,
    target_version: Option<&str>,
) -> (bool, Vec<String>) {
    if let Some(ref err) = res.fleet_probe_error {
        return (false, vec![err.clone()]);
    }
    let (mut ok, mut mismatches) = compute_release_fleet_parity(&res.inputs, target_version);
    for (node, err) in &res.node_probe_errors {
        ok = false;
        let prefix = format!("{node}: ");
        if let Some(existing) = mismatches.iter_mut().find(|m| m.starts_with(&prefix)) {
            *existing = format!("{node}: {err}");
        } else {
            mismatches.push(format!("{node}: {err}"));
        }
    }
    (ok, mismatches)
}

fn wire_probe_is_ready(
    all_nodes: &[(String, MaintRole)],
    map: &BTreeMap<String, Result<crate::orbit::OrbitHello, String>>,
    expected_norm: Option<&str>,
) -> bool {
    let mut observed: Option<String> = None;
    for (node, _) in all_nodes {
        let Some(Ok(hello)) = find_node_entry(map, node) else {
            return false;
        };
        let Some(ver) = hello
            .cli_version
            .as_deref()
            .and_then(parity::normalize_release_version)
        else {
            return false;
        };
        if let Some(exp) = expected_norm {
            if !ver.eq_ignore_ascii_case(exp) {
                return false;
            }
        } else if let Some(ref first) = observed {
            if !ver.eq_ignore_ascii_case(first) {
                return false;
            }
        } else {
            observed = Some(ver);
        }
    }
    !all_nodes.is_empty()
}

/// Collect `FlareNodeParity` across `all_nodes` in `release` mode.
/// Prefers a fresh Orbit wire `HELLO` probe (zero SSH or `chaldea-flare-update` helper required),
/// falling back to `chaldea-flare-update verify` or `flare --version` only when `OrbitWire` is inactive.
///
/// When `retry_policy` is `Some(policy)` (post-restart verification), retries across both wire
/// and non-wire paths using bounded exponential backoff up to `policy.deadline`, aborting
/// promptly if `cancel_rx` fires.
///
/// When `wire.probe_all_hellos()` fails at the probe level on every attempt (e.g. unreadable
/// controller key or malformed `orbit.toml`), preserves existing cached `NodeAgentInfo` in
/// `app.store` and sets `fleet_probe_error = Some(...)` instead of misreporting every peer as
/// unreachable.
#[allow(clippy::too_many_arguments)]
async fn collect_release_parity(
    app: &Arc<App>,
    job_id: Option<u64>,
    all_nodes: &[(String, MaintRole)],
    orbit_addrs: &HashMap<String, String>,
    retry_policy: Option<types::RestartRetryPolicy>,
    expected_norm: Option<&str>,
    mut cancel_rx: Option<watch::Receiver<Option<String>>>,
) -> ReleaseParityResult {
    if let Some(wire) = app.flare.wire.as_ref().filter(|w| w.is_available()) {
        let deadline = retry_policy.map(|p| Instant::now() + p.deadline);
        let mut backoff = retry_policy.map(|p| p.initial_backoff).unwrap_or_default();
        let max_backoff = retry_policy.map(|p| p.max_backoff).unwrap_or_default();
        let mut last_probe: Option<BTreeMap<String, Result<crate::orbit::OrbitHello, String>>> =
            None;
        let mut last_err: Option<String> = None;

        loop {
            if is_cancelled(cancel_rx.as_ref()) {
                break;
            }
            let probe_res = match cancel_rx.as_mut() {
                Some(rx) => {
                    tokio::select! {
                        res = wire.probe_all_hellos() => Some(res),
                        _ = wait_for_cancel(rx) => None,
                    }
                }
                None => Some(wire.probe_all_hellos().await),
            };
            let Some(probe_res) = probe_res else {
                break;
            };
            match probe_res {
                Ok(map) => {
                    let all_ready = retry_policy.is_none()
                        || wire_probe_is_ready(all_nodes, &map, expected_norm);
                    last_probe = Some(map);
                    last_err = None;
                    if all_ready {
                        break;
                    }
                }
                Err(err) => {
                    last_err = Some(err.to_string());
                }
            }
            let Some(dl) = deadline else {
                break;
            };
            let now = Instant::now();
            if now >= dl {
                break;
            }
            let wait = backoff.min(dl.saturating_duration_since(now));
            if sleep_or_cancel(wait, cancel_rx.as_mut()).await {
                break;
            }
            backoff = backoff.saturating_mul(2).min(max_backoff);
        }

        let Some(probed) = last_probe else {
            // Probe-level error: do NOT wipe cached `NodeAgentInfo` and do NOT label peers
            // unreachable — surface the explicit probe failure instead.
            let probe_msg = format!(
                "Orbit HELLO probe failed: {}",
                last_err.unwrap_or_else(|| "unknown error".to_owned())
            );
            let mut inputs = Vec::with_capacity(all_nodes.len());
            let mut map = BTreeMap::new();
            for (node, role) in all_nodes {
                let parity = FlareNodeParity {
                    agent_state: Some("probe_error".to_owned()),
                    ..FlareNodeParity::default()
                };
                inputs.push((node.clone(), *role, parity.clone()));
                map.insert(node.clone(), parity);
            }
            return ReleaseParityResult {
                inputs,
                nodes: map,
                fleet_probe_error: Some(probe_msg),
                node_probe_errors: BTreeMap::new(),
            };
        };

        let mut probed_agents: Vec<(String, Option<crate::flare::NodeAgentInfo>)> = Vec::new();
        let mut inputs = Vec::with_capacity(all_nodes.len());
        let mut map = BTreeMap::new();
        for (node, role) in all_nodes {
            let parity = match find_node_entry(&probed, node) {
                Some(Ok(hello)) => {
                    probed_agents.push((
                        node.clone(),
                        crate::flare::NodeAgentInfo::from_orbit_hello(hello),
                    ));
                    FlareNodeParity {
                        flare_version: hello
                            .cli_version
                            .as_deref()
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                            .map(str::to_owned),
                        agent_state: Some("active".to_owned()),
                        ..FlareNodeParity::default()
                    }
                }
                Some(Err(_)) => {
                    probed_agents.push((node.clone(), None));
                    FlareNodeParity {
                        agent_state: Some("unreachable".to_owned()),
                        ..FlareNodeParity::default()
                    }
                }
                None => FlareNodeParity {
                    agent_state: Some("unreachable".to_owned()),
                    ..FlareNodeParity::default()
                },
            };
            inputs.push((node.clone(), *role, parity.clone()));
            map.insert(node.clone(), parity);
        }
        if !probed_agents.is_empty() {
            app.store.sync_node_agents(&probed_agents);
        }
        return ReleaseParityResult {
            inputs,
            nodes: map,
            fleet_probe_error: None,
            node_probe_errors: BTreeMap::new(),
        };
    }

    let settings = app.flare_update.settings();
    let use_helper = app.flare_update.helper_installed();
    let verify_spec = VerifyPhaseSpec {
        core_dir: &settings.core_dir,
        recipes_dir: &settings.recipes_dir,
        diffusion_recipes_dir: &settings.diffusion_recipes_dir,
        update_recipes: false,
        update_diffusion_recipes: false,
        recipes_nodes: settings.recipes_nodes,
        build_selene: false,
    };

    let deadline = retry_policy.map(|p| Instant::now() + p.deadline);
    let mut backoff = retry_policy.map(|p| p.initial_backoff).unwrap_or_default();
    let max_backoff = retry_policy.map(|p| p.max_backoff).unwrap_or_default();

    loop {
        let outcomes = verify_fanout(all_nodes, |node_c, role_c| {
            let app_c = app.clone();
            let args = verify_phase_args(&verify_spec, role_c);
            let orbit_c = orbit_addrs.clone();
            let cancel_c = cancel_rx.clone();
            async move {
                if is_cancelled(cancel_c.as_ref()) {
                    return (
                        FlareNodeParity::default(),
                        Some((None, "cancelled".to_owned())),
                    );
                }
                if use_helper {
                    match run_node_phase(
                        app_c.clone(),
                        job_id,
                        &node_c,
                        role_c,
                        &args,
                        VERIFY_TIMEOUT,
                        cancel_c.clone(),
                        &orbit_c,
                    )
                    .await
                    {
                        Ok(lines) => (parse_verify_output(&lines), None),
                        Err(err) => {
                            if is_cancelled(cancel_c.as_ref()) {
                                return (
                                    FlareNodeParity::default(),
                                    Some((None, "cancelled".to_owned())),
                                );
                            }
                            let err_detail = match err.code {
                                Some(c) => format!("verify helper exited {c}: {}", err.message),
                                None => format!("verify helper failed: {}", err.message),
                            };
                            tracing::warn!(
                                node = %node_c,
                                exit_code = ?err.code,
                                error = %err.message,
                                "release verify helper failed"
                            );
                            if let Some(id) = job_id {
                                app_c.flare_update.append_line(
                                    id,
                                    &node_c,
                                    "stderr",
                                    format!("[chaldea] warning: {err_detail}"),
                                );
                            }
                            if should_fallback_from_verify_helper(
                                err.code,
                                &err.message,
                                err.local_spawn_not_found,
                            ) {
                                let parity = match cancel_c {
                                    Some(mut rx) => {
                                        tokio::select! {
                                            p = probe_node_flare_version_fallback(&app_c, &node_c, role_c, &orbit_c) => p,
                                            _ = wait_for_cancel(&mut rx) => FlareNodeParity::default(),
                                        }
                                    }
                                    None => {
                                        probe_node_flare_version_fallback(
                                            &app_c, &node_c, role_c, &orbit_c,
                                        )
                                        .await
                                    }
                                };
                                (parity, None)
                            } else {
                                (
                                    FlareNodeParity {
                                        agent_state: Some("probe_error".to_owned()),
                                        ..FlareNodeParity::default()
                                    },
                                    Some((err.code, err_detail)),
                                )
                            }
                        }
                    }
                } else {
                    let parity = match cancel_c {
                        Some(mut rx) => {
                            tokio::select! {
                                p = probe_node_flare_version_fallback(&app_c, &node_c, role_c, &orbit_c) => p,
                                _ = wait_for_cancel(&mut rx) => FlareNodeParity::default(),
                            }
                        }
                        None => {
                            probe_node_flare_version_fallback(&app_c, &node_c, role_c, &orbit_c)
                                .await
                        }
                    };
                    (parity, None)
                }
            }
        })
        .await;

        let mut inputs = Vec::with_capacity(outcomes.len());
        let mut map = BTreeMap::new();
        let mut node_probe_errors = BTreeMap::new();
        for outcome in outcomes {
            inputs.push((outcome.node.clone(), outcome.role, outcome.parity.clone()));
            map.insert(outcome.node.clone(), outcome.parity);
            if let Some((_, err)) = outcome.error {
                node_probe_errors.insert(outcome.node, err);
            }
        }
        let result = ReleaseParityResult {
            inputs,
            nodes: map,
            fleet_probe_error: None,
            node_probe_errors,
        };

        if is_cancelled(cancel_rx.as_ref()) {
            return result;
        }
        let Some(dl) = deadline else {
            return result;
        };
        if evaluate_release_parity_result(&result, expected_norm).0 {
            return result;
        }
        let now = Instant::now();
        if now >= dl {
            return result;
        }
        let wait = backoff.min(dl.saturating_duration_since(now));
        if sleep_or_cancel(wait, cancel_rx.as_mut()).await {
            return result;
        }
        backoff = backoff.saturating_mul(2).min(max_backoff);
    }
}

/// Start a two-stage atomic fleet HyperFlare update (`202 Accepted`).
pub async fn start_update(
    app: &Arc<App>,
    requested_by: &str,
    req: StartFlareUpdateRequest,
) -> Result<FlareUpdateJob, MaintError> {
    if app.maint.is_active() {
        return Err(MaintError::Conflict(
            "a fleet OS maintenance or power job is already active".into(),
        ));
    }
    if app.flare_update.is_active() {
        return Err(MaintError::Conflict(
            "a fleet HyperFlare update job is already active".into(),
        ));
    }
    crate::maint::check_flare_update_idle(app, req.force, "fleet HyperFlare update")?;

    let saved = app.flare_update.settings();
    if !saved.enabled {
        return Err(MaintError::Conflict(
            "fleet HyperFlare update is disabled ([flare_update].enabled = false); enable it in settings or uplink.toml first"
                .into(),
        ));
    }
    let effective_channel = req.channel.unwrap_or(saved.channel);
    if effective_channel == FlareUpdateChannel::Release && !req.nodes.is_empty() {
        return Err(MaintError::BadRequest(
            "release channel updates the cluster atomically via `flare orbit update`; omit `nodes` (or pass an empty list) instead of selecting a subset"
                .into(),
        ));
    }
    let effective_target_version = req.target_version.resolve(saved.target_version.as_deref());
    let effective_update_recipes = req.update_recipes.unwrap_or(saved.update_recipes);
    reject_overrides_when_disabled(
        effective_update_recipes,
        &[
            req.recipes_repo_url.as_deref(),
            req.recipes_branch.as_deref(),
            req.recipes_dir.as_deref(),
        ],
        "recipes_repo_url/recipes_branch/recipes_dir overrides require update_recipes = true",
    )?;
    let effective_update_diffusion = req
        .update_diffusion_recipes
        .unwrap_or(saved.update_diffusion_recipes);
    reject_overrides_when_disabled(
        effective_update_diffusion,
        &[
            req.diffusion_recipes_repo_url.as_deref(),
            req.diffusion_recipes_branch.as_deref(),
            req.diffusion_recipes_dir.as_deref(),
        ],
        "diffusion_recipes_repo_url/diffusion_recipes_branch/diffusion_recipes_dir overrides require update_diffusion_recipes = true",
    )?;
    let merged = FlareUpdateSettings {
        enabled: saved.enabled,
        channel: effective_channel,
        target_version: effective_target_version,
        core_dir: req.core_dir.unwrap_or(saved.core_dir),
        core_repo_url: req.core_repo_url.unwrap_or(saved.core_repo_url),
        core_branch: req.core_branch.unwrap_or(saved.core_branch),
        build_selene: req.build_selene.unwrap_or(saved.build_selene),
        install_agent: req.install_agent.unwrap_or(saved.install_agent),
        update_recipes: effective_update_recipes,
        recipes_nodes: req.recipes_nodes.unwrap_or(saved.recipes_nodes),
        recipes_dir: req.recipes_dir.unwrap_or(saved.recipes_dir),
        recipes_repo_url: req.recipes_repo_url.unwrap_or(saved.recipes_repo_url),
        recipes_branch: req.recipes_branch.unwrap_or(saved.recipes_branch),
        update_diffusion_recipes: effective_update_diffusion,
        diffusion_recipes_dir: req
            .diffusion_recipes_dir
            .unwrap_or(saved.diffusion_recipes_dir),
        diffusion_recipes_repo_url: req
            .diffusion_recipes_repo_url
            .unwrap_or(saved.diffusion_recipes_repo_url),
        diffusion_recipes_branch: req
            .diffusion_recipes_branch
            .unwrap_or(saved.diffusion_recipes_branch),
        build_timeout_seconds: saved.build_timeout_seconds,
    };
    let valid = validate_settings(&merged).map_err(MaintError::BadRequest)?;

    let local_short = hostname_short();
    let (peers, controller) = if valid.channel == FlareUpdateChannel::Release {
        resolve_release_target_nodes(app, &req.nodes, &local_short, ReleaseNodeScope::Start)?
    } else {
        resolve_target_nodes(app, &req.nodes, &local_short)?
    };

    let mut order = Vec::new();
    let mut nodes = BTreeMap::new();
    for (idx, name) in peers.iter().enumerate() {
        order.push(name.clone());
        nodes.insert(
            name.clone(),
            NodeFlareState {
                name: name.clone(),
                role: MaintRole::Peer,
                order: idx,
                status: FlareNodeStatus::Pending,
                exit_code: None,
                error: None,
                parity: FlareNodeParity::default(),
                log: Vec::new(),
            },
        );
    }
    if let Some(ctrl) = controller.as_ref() {
        let idx = order.len();
        order.push(ctrl.clone());
        nodes.insert(
            ctrl.clone(),
            NodeFlareState {
                name: ctrl.clone(),
                role: MaintRole::Controller,
                order: idx,
                status: FlareNodeStatus::Pending,
                exit_code: None,
                error: None,
                parity: FlareNodeParity::default(),
                log: Vec::new(),
            },
        );
    }

    if valid.channel == FlareUpdateChannel::Release {
        precheck_release_self_update(app, &order).await?;
    }

    let target = FlareUpdateTarget {
        channel: valid.channel,
        target_version: valid.target_version.clone(),
        core_dir: valid.core_dir.clone(),
        core_repo_url: valid.core_repo_url.clone(),
        core_branch: valid.core_branch.clone(),
        pinned_core_sha: None,
        build_selene: valid.build_selene,
        install_agent: valid.install_agent,
        update_recipes: valid.update_recipes,
        recipes_nodes: valid.recipes_nodes,
        recipes_dir: valid.recipes_dir.clone(),
        recipes_repo_url: valid.recipes_repo_url.clone(),
        recipes_branch: valid.recipes_branch.clone(),
        pinned_recipes_sha: None,
        update_diffusion_recipes: valid.update_diffusion_recipes,
        diffusion_recipes_dir: valid.diffusion_recipes_dir.clone(),
        diffusion_recipes_repo_url: valid.diffusion_recipes_repo_url.clone(),
        diffusion_recipes_branch: valid.diffusion_recipes_branch.clone(),
        pinned_diffusion_recipes_sha: None,
        clean_dirty: req.clean_dirty,
    };

    let (cancel_tx, cancel_rx) = watch::channel(None);
    // Acquire FleetLease before locking `flare_update.inner` (Invariant 1 lock hierarchy).
    let lease_reason = match target.channel {
        FlareUpdateChannel::Release => format!(
            "HyperFlare release update ({})",
            target.target_version.as_deref().unwrap_or("latest")
        ),
        FlareUpdateChannel::Source => format!("HyperFlare update ({})", target.core_branch),
    };
    let lease = app
        .fleet_lease
        .try_acquire("flare_update", lease_reason)
        .map_err(|h| MaintError::Conflict(format!("fleet is busy: {} ({})", h.owner, h.reason)))?;
    crate::maint::ensure_no_active_ignition(app, req.force, "updating HyperFlare")?;
    crate::maint::ensure_no_active_flare_download(app, req.force, "updating HyperFlare")?;
    let job = {
        let mut guard = app
            .flare_update
            .inner
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if guard.job.as_ref().is_some_and(|j| j.state.is_active()) {
            return Err(MaintError::Conflict(
                "a fleet HyperFlare update job is already active".into(),
            ));
        }
        let id = guard.next_id;
        guard.next_id += 1;
        let job = FlareUpdateJob {
            id,
            state: FlareUpdateState::Resolving,
            requested_by: requested_by.to_owned(),
            started_at: now_millis(),
            finished_at: None,
            target,
            agents_untouched: true,
            parity_ok: None,
            parity_mismatches: Vec::new(),
            any_failed: false,
            error: None,
            order,
            nodes,
        };
        guard.job = Some(job.clone());
        guard.cancel_tx = Some(cancel_tx);
        guard.lease = Some(lease);
        job
    };
    app.flare_update.persist_latest();
    app.flare_update.emit_state(&job);
    audit_flare_update(app, &job, "flare_update_started").await;

    let app_bg = app.clone();
    let job_id = job.id;
    let build_timeout = Duration::from_secs(valid.build_timeout_seconds);
    let channel = valid.channel;
    tokio::spawn(async move {
        match channel {
            FlareUpdateChannel::Release => {
                run_fleet_flare_release_update(app_bg, job_id, peers, controller, cancel_rx).await;
            }
            FlareUpdateChannel::Source => {
                run_fleet_flare_update(app_bg, job_id, peers, controller, build_timeout, cancel_rx)
                    .await;
            }
        }
    });

    Ok(job)
}

async fn run_fleet_flare_release_update(
    app: Arc<App>,
    job_id: u64,
    peers: Vec<String>,
    controller: Option<String>,
    mut cancel_rx: watch::Receiver<Option<String>>,
) {
    let orbit_addrs = load_orbit_addresses(app.config.effective_orbit_config());
    let target = match app.flare_update.snapshot().1 {
        Some(j) if j.id == job_id => j.target,
        _ => return,
    };

    let mut all_nodes: Vec<(String, MaintRole)> =
        peers.iter().map(|n| (n.clone(), MaintRole::Peer)).collect();
    if let Some(ref ctrl) = controller {
        all_nodes.push((ctrl.clone(), MaintRole::Controller));
    }

    if cancel_rx.borrow().is_some() {
        finish_cancelled(&app, job_id).await;
        return;
    }

    app.flare_update.update_job(job_id, |j| {
        j.state = FlareUpdateState::Installing;
        j.agents_untouched = false;
        for ns in j.nodes.values_mut() {
            ns.status = FlareNodeStatus::Installing;
        }
    });

    let log_anchor = controller
        .clone()
        .or_else(|| all_nodes.first().map(|(n, _)| n.clone()))
        .unwrap_or_else(hostname_short);
    let cmd_label = match target.target_version.as_deref() {
        Some(v) => format!("flare orbit update --version {v}"),
        None => "flare orbit update".to_owned(),
    };
    app.flare_update.append_line(
        job_id,
        &log_anchor,
        "stdout",
        format!("[chaldea] running `{cmd_label}` across cluster"),
    );
    for (node, _) in &all_nodes {
        if node != &log_anchor {
            app.flare_update.append_line(
                job_id,
                node,
                "stdout",
                format!("[chaldea] upgrading via controller `{cmd_label}`"),
            );
        }
    }

    let cmd = app.flare.orbit_update(target.target_version.as_deref());
    let last_non_empty = Arc::new(Mutex::new(None::<String>));
    let make_sink = |stream: &'static str| {
        let app_s = app.clone();
        let node_s = log_anchor.clone();
        let last = last_non_empty.clone();
        move |line: String| {
            if !line.trim().is_empty()
                && let Ok(mut slot) = last.lock()
            {
                *slot = Some(line.clone());
            }
            app_s
                .flare_update
                .append_line(job_id, &node_s, stream, line);
        }
    };
    let outcome = run_streaming_split(
        cmd,
        INSTALL_TIMEOUT,
        Some(&mut cancel_rx),
        make_sink("stdout"),
        make_sink("stderr"),
    )
    .await;

    match outcome {
        Ok(RunOutcome::Exited(status)) if status.success() => {
            app.flare_update.update_job(job_id, |j| {
                for ns in j.nodes.values_mut() {
                    ns.status = FlareNodeStatus::Installed;
                    ns.exit_code = Some(0);
                }
            });
        }
        Ok(RunOutcome::Cancelled(_)) => {
            finish_cancelled(&app, job_id).await;
            return;
        }
        Ok(RunOutcome::TimedOut) => {
            let msg = format!("{cmd_label} timed out after {}s", INSTALL_TIMEOUT.as_secs());
            app.flare_update.update_job(job_id, |j| {
                for ns in j.nodes.values_mut() {
                    ns.status = FlareNodeStatus::Failed;
                    ns.error = Some(msg.clone());
                }
            });
            finish_failed(&app, job_id, msg).await;
            return;
        }
        Ok(RunOutcome::Exited(status)) => {
            let code = status.code();
            let tail = last_non_empty
                .lock()
                .ok()
                .and_then(|mut slot| slot.take())
                .unwrap_or_else(|| format!("{cmd_label} exited with status {code:?}"));
            app.flare_update.update_job(job_id, |j| {
                for ns in j.nodes.values_mut() {
                    ns.status = FlareNodeStatus::Failed;
                    ns.exit_code = code;
                    ns.error = Some(tail.clone());
                }
            });
            finish_failed(&app, job_id, tail).await;
            return;
        }
        Err(err) => {
            let msg = err.to_string();
            app.flare_update.update_job(job_id, |j| {
                for ns in j.nodes.values_mut() {
                    ns.status = FlareNodeStatus::Failed;
                    ns.error = Some(msg.clone());
                }
            });
            finish_failed(&app, job_id, msg).await;
            return;
        }
    }

    if cancel_rx.borrow().is_some() {
        finish_cancelled(&app, job_id).await;
        return;
    }

    // Verify fleet release parity across all Sparks (retrying with bounded backoff while agents
    // restart), then refresh cached flare version, tool cache, and Orbit listings once peers settle.
    app.flare_update.update_job(job_id, |j| {
        j.state = FlareUpdateState::Verifying;
        for ns in j.nodes.values_mut() {
            ns.status = FlareNodeStatus::Verifying;
        }
    });

    let expected_norm = target
        .target_version
        .as_deref()
        .and_then(parity::normalize_release_version);

    let parity_res = collect_release_parity(
        &app,
        Some(job_id),
        &all_nodes,
        &orbit_addrs,
        Some(app.flare_update.restart_retry_policy()),
        expected_norm.as_deref(),
        Some(cancel_rx.clone()),
    )
    .await;

    if cancel_rx.borrow().is_some() {
        finish_cancelled(&app, job_id).await;
        return;
    }

    let (parity_ok, mismatches) =
        evaluate_release_parity_result(&parity_res, target.target_version.as_deref());

    // Record release built-sha markers ONLY for nodes that passed release parity verification,
    // using each node's observed normalized version. When `target_version` is unpinned
    // (`expected_norm.is_none()`), fail closed unless fleet-wide `parity_ok` holds so lagging
    // nodes never have prior source-build markers overwritten with `release:<old_ver>`.
    // Failed or unreachable nodes are never written or unlinked.
    let mut verified_for_markers: Vec<(String, MaintRole, String)> = Vec::new();
    for (node, role) in &all_nodes {
        let Some(parity) = parity_res.nodes.get(node) else {
            continue;
        };
        let (node_err, observed_ver) = match parity_res
            .fleet_probe_error
            .clone()
            .or_else(|| parity_res.node_probe_errors.get(node).cloned())
        {
            Some(err) => (Some(err), None),
            None => match parity::check_release_node_parity(parity, expected_norm.as_deref()) {
                Ok(ver) => (None, Some(ver)),
                Err(err) => (Some(err), None),
            },
        };
        if let Some(ver) = observed_ver
            && (expected_norm.is_some() || parity_ok)
        {
            verified_for_markers.push((node.clone(), *role, ver));
        }
        let p = parity.clone();
        app.flare_update.update_job(job_id, |j| {
            if let Some(ns) = j.nodes.get_mut(node) {
                ns.parity = p;
                if let Some(err) = node_err {
                    ns.status = FlareNodeStatus::Failed;
                    ns.error = Some(err);
                } else {
                    ns.status = FlareNodeStatus::Verified;
                }
            }
        });
    }

    let mut marker_warnings = Vec::new();
    if !verified_for_markers.is_empty() {
        let marker_failures = record_release_markers_across_nodes(
            &app,
            job_id,
            &verified_for_markers,
            &orbit_addrs,
            Some(cancel_rx.clone()),
        )
        .await;
        if cancel_rx.borrow().is_some() {
            finish_cancelled(&app, job_id).await;
            return;
        }
        for (node, err) in marker_failures {
            tracing::warn!(
                job_id,
                node = %node,
                error = %err,
                "failed to persist release built-sha marker after verified release update"
            );
            app.flare_update.append_line(
                job_id,
                &node,
                "stderr",
                format!("[chaldea] warning: failed to persist release marker on {node}: {err}"),
            );
            marker_warnings.push(format!("failed to persist release marker on {node}: {err}"));
        }
    }

    app.invalidate_flare_version().await;
    app.tool_cache.invalidate("flare").await;
    app.invalidate().await;

    if cancel_rx.borrow().is_some() {
        finish_cancelled(&app, job_id).await;
        return;
    }

    finalize_verified_job(
        &app,
        job_id,
        FlareUpdateChannel::Release,
        all_nodes.iter().map(|(n, _)| n.clone()).collect(),
        parity_res.nodes,
        parity_ok,
        mismatches,
        Vec::new(),
        marker_warnings,
    )
    .await;
}

async fn run_fleet_flare_update(
    app: Arc<App>,
    job_id: u64,
    peers: Vec<String>,
    controller: Option<String>,
    build_timeout: Duration,
    cancel_rx: watch::Receiver<Option<String>>,
) {
    let orbit_addrs = load_orbit_addresses(app.config.effective_orbit_config());
    let mut target = match app.flare_update.snapshot().1 {
        Some(j) if j.id == job_id => j.target,
        _ => return,
    };

    // Stage 0: Resolve exact pinned commit SHA(s) once on controller so zero drift can occur.
    if !app.flare_update.skip_ls_remote {
        if cancel_rx.borrow().is_some() {
            finish_cancelled(&app, job_id).await;
            return;
        }
        match resolve_remote_sha(&target.core_repo_url, &target.core_branch).await {
            Ok(sha) => {
                target.pinned_core_sha = Some(sha.clone());
                app.flare_update.update_job(job_id, |j| {
                    j.target.pinned_core_sha = Some(sha);
                });
            }
            Err(err) => {
                finish_failed(&app, job_id, format!("failed to resolve core SHA: {err}")).await;
                return;
            }
        }
        if target.update_recipes {
            match resolve_remote_sha(&target.recipes_repo_url, &target.recipes_branch).await {
                Ok(sha) => {
                    target.pinned_recipes_sha = Some(sha.clone());
                    app.flare_update.update_job(job_id, |j| {
                        j.target.pinned_recipes_sha = Some(sha);
                    });
                }
                Err(err) => {
                    finish_failed(
                        &app,
                        job_id,
                        format!("failed to resolve recipes SHA: {err}"),
                    )
                    .await;
                    return;
                }
            }
        }
        if target.update_diffusion_recipes {
            match resolve_remote_sha(
                &target.diffusion_recipes_repo_url,
                &target.diffusion_recipes_branch,
            )
            .await
            {
                Ok(sha) => {
                    target.pinned_diffusion_recipes_sha = Some(sha.clone());
                    app.flare_update.update_job(job_id, |j| {
                        j.target.pinned_diffusion_recipes_sha = Some(sha);
                    });
                }
                Err(err) => {
                    finish_failed(
                        &app,
                        job_id,
                        format!("failed to resolve diffusion recipes SHA: {err}"),
                    )
                    .await;
                    return;
                }
            }
        }
    }

    if cancel_rx.borrow().is_some() {
        finish_cancelled(&app, job_id).await;
        return;
    }

    // Stage 1: Build ALL Sparks in parallel (peers + controller).
    app.flare_update.update_job(job_id, |j| {
        j.state = FlareUpdateState::Building;
        for ns in j.nodes.values_mut() {
            ns.status = FlareNodeStatus::Building;
        }
    });

    let mut all_nodes: Vec<(String, MaintRole)> =
        peers.iter().map(|n| (n.clone(), MaintRole::Peer)).collect();
    if let Some(ref ctrl) = controller {
        all_nodes.push((ctrl.clone(), MaintRole::Controller));
    }

    let build_outcomes = fan_out_node_phases(&all_nodes, |node_c, role_c| {
        let app_c = app.clone();
        let args = build_phase_args(&target, role_c);
        let cancel_c = cancel_rx.clone();
        let orbit_c = orbit_addrs.clone();
        async move {
            run_node_phase(
                app_c,
                Some(job_id),
                &node_c,
                role_c,
                &args,
                build_timeout,
                Some(cancel_c),
                &orbit_c,
            )
            .await
        }
    })
    .await;

    let mut build_failed = Vec::new();
    for (node, _role, res) in build_outcomes {
        match res {
            Ok(_) => {
                app.flare_update.update_job(job_id, |j| {
                    if let Some(ns) = j.nodes.get_mut(&node) {
                        ns.status = FlareNodeStatus::Built;
                        ns.exit_code = Some(0);
                    }
                });
            }
            Err(err) => {
                build_failed.push(format!("{node}: {}", err.message));
                app.flare_update.update_job(job_id, |j| {
                    j.any_failed = true;
                    if let Some(ns) = j.nodes.get_mut(&node) {
                        ns.status = FlareNodeStatus::Failed;
                        ns.exit_code = err.code;
                        ns.error = Some(err.message);
                    }
                });
            }
        }
    }

    if cancel_rx.borrow().is_some() {
        finish_cancelled(&app, job_id).await;
        return;
    }
    if !build_failed.is_empty() {
        finish_failed(
            &app,
            job_id,
            format!(
                "build stage failed on {} node(s); install skipped so flare-agent services remain untouched ({})",
                build_failed.len(),
                build_failed.join("; ")
            ),
        )
        .await;
        return;
    }

    // Stage 2: Install binaries & restart flare-agent (peers in parallel, then controller last).
    app.flare_update.update_job(job_id, |j| {
        j.state = FlareUpdateState::Installing;
        j.agents_untouched = false;
    });

    let peer_install_args = install_phase_args(&target, MaintRole::Peer);
    let ctrl_install_args = install_phase_args(&target, MaintRole::Controller);
    let mut install_failed = Vec::new();
    if !peers.is_empty() {
        app.flare_update.update_job(job_id, |j| {
            for p in &peers {
                if let Some(ns) = j.nodes.get_mut(p) {
                    ns.status = FlareNodeStatus::Installing;
                }
            }
        });
        let peer_nodes: Vec<(String, MaintRole)> =
            peers.iter().map(|p| (p.clone(), MaintRole::Peer)).collect();
        let peer_outcomes = fan_out_node_phases(&peer_nodes, |node_c, role_c| {
            let app_c = app.clone();
            let args_c = peer_install_args.clone();
            let cancel_c = cancel_rx.clone();
            let orbit_c = orbit_addrs.clone();
            async move {
                run_node_phase(
                    app_c,
                    Some(job_id),
                    &node_c,
                    role_c,
                    &args_c,
                    INSTALL_TIMEOUT,
                    Some(cancel_c),
                    &orbit_c,
                )
                .await
            }
        })
        .await;
        for (node, _role, res) in peer_outcomes {
            match res {
                Ok(_) => {
                    app.flare_update.update_job(job_id, |j| {
                        if let Some(ns) = j.nodes.get_mut(&node) {
                            ns.status = FlareNodeStatus::Installed;
                            ns.exit_code = Some(0);
                        }
                    });
                }
                Err(err) => {
                    install_failed.push(format!("{node}: {}", err.message));
                    app.flare_update.update_job(job_id, |j| {
                        j.any_failed = true;
                        if let Some(ns) = j.nodes.get_mut(&node) {
                            ns.status = FlareNodeStatus::Failed;
                            ns.exit_code = err.code;
                            ns.error = Some(err.message);
                        }
                    });
                }
            }
        }
    }

    if cancel_rx.borrow().is_some() {
        finish_cancelled(&app, job_id).await;
        return;
    }

    if let Some(ref ctrl) = controller {
        app.flare_update.update_job(job_id, |j| {
            if let Some(ns) = j.nodes.get_mut(ctrl) {
                ns.status = FlareNodeStatus::Installing;
            }
        });
        match run_node_phase(
            app.clone(),
            Some(job_id),
            ctrl,
            MaintRole::Controller,
            &ctrl_install_args,
            INSTALL_TIMEOUT,
            Some(cancel_rx.clone()),
            &orbit_addrs,
        )
        .await
        {
            Ok(_) => {
                app.flare_update.update_job(job_id, |j| {
                    if let Some(ns) = j.nodes.get_mut(ctrl) {
                        ns.status = FlareNodeStatus::Installed;
                        ns.exit_code = Some(0);
                    }
                });
            }
            Err(err) => {
                install_failed.push(format!("{ctrl}: {}", err.message));
                app.flare_update.update_job(job_id, |j| {
                    j.any_failed = true;
                    if let Some(ns) = j.nodes.get_mut(ctrl) {
                        ns.status = FlareNodeStatus::Failed;
                        ns.exit_code = err.code;
                        ns.error = Some(err.message);
                    }
                });
            }
        }
    }

    // Refresh cached flare version, tool version cache, and Orbit listings after source install.
    app.invalidate_flare_version().await;
    app.tool_cache.invalidate("flare").await;
    app.invalidate().await;

    if cancel_rx.borrow().is_some() {
        finish_cancelled(&app, job_id).await;
        return;
    }

    // Stage 3: Verify fleet parity across all Sparks even if an install step warned/failed
    // so the operator sees exact installed SHAs and agent states on every Spark.
    app.flare_update.update_job(job_id, |j| {
        j.state = FlareUpdateState::Verifying;
        for ns in j.nodes.values_mut() {
            if ns.status != FlareNodeStatus::Failed {
                ns.status = FlareNodeStatus::Verifying;
            }
        }
    });

    let verify_spec = VerifyPhaseSpec::from_target(&target);
    let outcomes = verify_fanout(&all_nodes, |node_c, role_c| {
        let app_c = app.clone();
        let args = verify_phase_args(&verify_spec, role_c);
        let orbit_c = orbit_addrs.clone();
        let cancel_c = cancel_rx.clone();
        async move {
            match run_node_phase(
                app_c,
                Some(job_id),
                &node_c,
                role_c,
                &args,
                VERIFY_TIMEOUT,
                Some(cancel_c),
                &orbit_c,
            )
            .await
            {
                Ok(lines) => (parse_verify_output(&lines), None),
                Err(err) => (FlareNodeParity::default(), Some((err.code, err.message))),
            }
        }
    })
    .await;

    if cancel_rx.borrow().is_some() {
        finish_cancelled(&app, job_id).await;
        return;
    }

    let mut parity_inputs = Vec::with_capacity(outcomes.len());
    let mut parity_map = BTreeMap::new();
    for outcome in outcomes {
        let node = outcome.node;
        let role = outcome.role;
        let parity = outcome.parity;
        parity_inputs.push((node.clone(), role, parity.clone()));
        parity_map.insert(node.clone(), parity.clone());
        match outcome.error {
            None => {
                app.flare_update.update_job(job_id, |j| {
                    if let Some(ns) = j.nodes.get_mut(&node) {
                        ns.parity = parity;
                        if ns.status != FlareNodeStatus::Failed {
                            ns.status = FlareNodeStatus::Verified;
                        }
                    }
                });
            }
            Some((code, msg)) => {
                app.flare_update.update_job(job_id, |j| {
                    j.any_failed = true;
                    if let Some(ns) = j.nodes.get_mut(&node) {
                        ns.parity = parity;
                        ns.status = FlareNodeStatus::Failed;
                        if ns.exit_code.is_none() {
                            ns.exit_code = code;
                        }
                        if ns.error.is_none() {
                            ns.error = Some(format!("verify failed: {msg}"));
                        }
                    }
                });
            }
        }
    }

    let (parity_ok, mismatches) = compute_fleet_parity(
        &parity_inputs,
        target.update_recipes,
        target.update_diffusion_recipes,
        target.recipes_nodes,
        target.build_selene,
        target.install_agent,
    );
    finalize_verified_job(
        &app,
        job_id,
        FlareUpdateChannel::Source,
        all_nodes.iter().map(|(n, _)| n.clone()).collect(),
        parity_map,
        parity_ok,
        mismatches,
        install_failed,
        Vec::new(),
    )
    .await;
}

async fn finish_failed(app: &App, job_id: u64, err: String) {
    if let Some(snap) = app.flare_update.update_job(job_id, |j| {
        j.state = FlareUpdateState::Failed;
        j.any_failed = true;
        j.error = Some(err);
        j.finished_at = Some(now_millis());
    }) {
        audit_flare_update(app, &snap, "flare_update_failed").await;
        notify_flare_update(app, &snap).await;
    }
}

async fn finish_cancelled(app: &App, job_id: u64) {
    if let Some(snap) = app.flare_update.update_job(job_id, |j| {
        j.state = FlareUpdateState::Cancelled;
        j.finished_at = Some(now_millis());
        for ns in j.nodes.values_mut() {
            if matches!(
                ns.status,
                FlareNodeStatus::Pending
                    | FlareNodeStatus::Building
                    | FlareNodeStatus::Installing
                    | FlareNodeStatus::Verifying
            ) {
                ns.status = FlareNodeStatus::Skipped;
            }
        }
    }) {
        audit_flare_update(app, &snap, "flare_update_cancelled").await;
    }
}

async fn notify_flare_update(app: &App, job: &FlareUpdateJob) {
    if !app.config.notify.on_maintenance_ready {
        return;
    }
    let (title, priority, tags, body) = if job.state == FlareUpdateState::Succeeded {
        if job.target.channel == FlareUpdateChannel::Release {
            let ver = job
                .nodes
                .values()
                .find_map(|n| n.parity.flare_version.as_deref())
                .unwrap_or("unknown");
            (
                "Chaldea: Fleet HyperFlare Updated",
                "default",
                "rocket,white_check_mark",
                format!(
                    "All {} Spark(s) verified in parity on release {ver}.",
                    job.order.len(),
                ),
            )
        } else {
            let sha = job
                .nodes
                .values()
                .find_map(|n| n.parity.core_sha.as_deref())
                .unwrap_or("unknown");
            (
                "Chaldea: Fleet HyperFlare Updated",
                "default",
                "rocket,white_check_mark",
                format!(
                    "All {} Spark(s) verified in parity on {} ({sha}).",
                    job.order.len(),
                    job.target.core_branch
                ),
            )
        }
    } else {
        (
            "Chaldea: Fleet HyperFlare Update Failed",
            "high",
            "warning,rotating_light",
            job.error
                .clone()
                .unwrap_or_else(|| "Fleet HyperFlare update failed".to_owned()),
        )
    };
    let _ = crate::notify::send(&app.config.notify, title, priority, tags, &body).await;
}

/// Run a standalone read-only parity probe across all target Sparks without modifying any repo or service.
/// When `req.check_remote` is true (default), also runs non-blocking `git ls-remote` probes against
/// the configured/overridden core branch, upstream `NVIDIA/hyperflare-inference@main`, and recipes branch.
pub async fn verify_fleet_parity(
    app: &Arc<App>,
    req: VerifyFlareRequest,
) -> Result<ParityReport, MaintError> {
    let _verify_permit = app
        .flare_update
        .verify_slots
        .clone()
        .try_acquire_owned()
        .map_err(|_| {
            MaintError::TooManyRequests(
                "too many concurrent fleet parity checks in progress; retry shortly".to_owned(),
            )
        })?;

    let settings = app.flare_update.settings();
    let effective_channel = req.channel.unwrap_or(settings.channel);
    if effective_channel == FlareUpdateChannel::Release {
        if !req.nodes.is_empty() {
            return Err(MaintError::BadRequest(
                "release channel verifies the entire Orbit cluster; omit `nodes` (or pass an empty list) instead of selecting a subset"
                    .into(),
            ));
        }
        let effective_target_version = match req
            .target_version
            .resolve(settings.target_version.as_deref())
        {
            Some(v) => Some(validate_target_version(&v).map_err(MaintError::BadRequest)?),
            None => None,
        };
        let local_short = hostname_short();
        let (peers, controller) =
            resolve_release_target_nodes(app, &req.nodes, &local_short, ReleaseNodeScope::Verify)?;
        let orbit_addrs = load_orbit_addresses(app.config.effective_orbit_config());
        let mut all_nodes: Vec<(String, MaintRole)> =
            peers.into_iter().map(|n| (n, MaintRole::Peer)).collect();
        if let Some(ctrl) = controller {
            all_nodes.push((ctrl, MaintRole::Controller));
        }
        let expected_norm = effective_target_version
            .as_deref()
            .and_then(parity::normalize_release_version);
        let parity_res = collect_release_parity(
            app,
            None,
            &all_nodes,
            &orbit_addrs,
            None,
            expected_norm.as_deref(),
            None,
        )
        .await;
        let (parity_ok, mismatches) =
            evaluate_release_parity_result(&parity_res, effective_target_version.as_deref());
        let report = record_parity_report(
            app,
            ParityReport {
                checked_at: now_millis(),
                channel: FlareUpdateChannel::Release,
                parity_ok,
                mismatches,
                order: all_nodes.into_iter().map(|(n, _)| n).collect(),
                nodes: parity_res.nodes,
                remote: None,
            },
        );
        return Ok(report);
    }

    reject_overrides_when_disabled(
        settings.update_recipes,
        &[
            req.recipes_repo_url.as_deref(),
            req.recipes_branch.as_deref(),
        ],
        "recipes_repo_url/recipes_branch overrides require update_recipes = true",
    )?;
    reject_overrides_when_disabled(
        settings.update_diffusion_recipes,
        &[
            req.diffusion_recipes_repo_url.as_deref(),
            req.diffusion_recipes_branch.as_deref(),
        ],
        "diffusion_recipes_repo_url/diffusion_recipes_branch overrides require update_diffusion_recipes = true",
    )?;

    let core_repo_url = resolve_validated_override(
        "core_repo_url",
        req.core_repo_url.as_deref(),
        &settings.core_repo_url,
        validate_repo_url,
    )?;
    let core_branch = resolve_validated_override(
        "core_branch",
        req.core_branch.as_deref(),
        &settings.core_branch,
        validate_branch_name,
    )?;
    let recipes_repo_url = resolve_validated_override(
        "recipes_repo_url",
        req.recipes_repo_url.as_deref(),
        &settings.recipes_repo_url,
        validate_repo_url,
    )?;
    let recipes_branch = resolve_validated_override(
        "recipes_branch",
        req.recipes_branch.as_deref(),
        &settings.recipes_branch,
        validate_branch_name,
    )?;
    let diffusion_recipes_repo_url = resolve_validated_override(
        "diffusion_recipes_repo_url",
        req.diffusion_recipes_repo_url.as_deref(),
        &settings.diffusion_recipes_repo_url,
        validate_repo_url,
    )?;
    let diffusion_recipes_branch = resolve_validated_override(
        "diffusion_recipes_branch",
        req.diffusion_recipes_branch.as_deref(),
        &settings.diffusion_recipes_branch,
        validate_branch_name,
    )?;

    let local_short = hostname_short();
    let (peers, controller) = resolve_target_nodes(app, &req.nodes, &local_short)?;
    let orbit_addrs = load_orbit_addresses(app.config.effective_orbit_config());

    let mut all_nodes: Vec<(String, MaintRole)> =
        peers.into_iter().map(|n| (n, MaintRole::Peer)).collect();
    if let Some(ctrl) = controller {
        all_nodes.push((ctrl, MaintRole::Controller));
    }

    // Launch read-only remote SHA probes in parallel with Spark verify probes (best-effort; never
    // fails the parity check if offline).
    let do_remote = req.check_remote && !app.flare_update.skip_ls_remote;
    let same_as_upstream =
        core_repo_url == UPSTREAM_CORE_REPO_URL && core_branch == UPSTREAM_CORE_BRANCH;
    let remote_task = if do_remote {
        let core_u = core_repo_url.clone();
        let core_b = core_branch.clone();
        let rec_info = settings
            .update_recipes
            .then(|| (recipes_repo_url.clone(), recipes_branch.clone()));
        let diff_info = settings.update_diffusion_recipes.then(|| {
            (
                diffusion_recipes_repo_url.clone(),
                diffusion_recipes_branch.clone(),
            )
        });
        Some(tokio::spawn(async move {
            let core_fut = resolve_remote_sha_with_timeout(&core_u, &core_b, REMOTE_CHECK_TIMEOUT);
            let upstream_fut = async {
                if same_as_upstream {
                    None
                } else {
                    Some(
                        resolve_remote_sha_with_timeout(
                            UPSTREAM_CORE_REPO_URL,
                            UPSTREAM_CORE_BRANCH,
                            REMOTE_CHECK_TIMEOUT,
                        )
                        .await,
                    )
                }
            };
            let recipes_fut = async {
                if let Some((ru, rb)) = rec_info {
                    Some(resolve_remote_sha_with_timeout(&ru, &rb, REMOTE_CHECK_TIMEOUT).await)
                } else {
                    None
                }
            };
            let diff_recipes_fut = async {
                if let Some((du, db)) = diff_info {
                    Some(resolve_remote_sha_with_timeout(&du, &db, REMOTE_CHECK_TIMEOUT).await)
                } else {
                    None
                }
            };
            let (core_res, up_opt, rec_opt, diff_opt) =
                tokio::join!(core_fut, upstream_fut, recipes_fut, diff_recipes_fut);
            let up_res = up_opt.unwrap_or_else(|| core_res.clone());
            (core_res, up_res, rec_opt, diff_opt)
        }))
    } else {
        None
    };

    let verify_spec = VerifyPhaseSpec::from_settings(&settings);
    let outcomes = verify_fanout(&all_nodes, |node_c, role_c| {
        let app_c = app.clone();
        let args = verify_phase_args(&verify_spec, role_c);
        let orbit_c = orbit_addrs.clone();
        async move {
            match run_node_phase(
                app_c,
                None,
                &node_c,
                role_c,
                &args,
                VERIFY_TIMEOUT,
                None,
                &orbit_c,
            )
            .await
            {
                Ok(lines) => (parse_verify_output(&lines), None),
                Err(err) => (FlareNodeParity::default(), Some((err.code, err.message))),
            }
        }
    })
    .await;

    let mut inputs = Vec::with_capacity(outcomes.len());
    let mut nodes_map = BTreeMap::new();
    for outcome in outcomes {
        inputs.push((outcome.node.clone(), outcome.role, outcome.parity.clone()));
        nodes_map.insert(outcome.node, outcome.parity);
    }

    let (parity_ok, mismatches) = compute_fleet_parity(
        &inputs,
        settings.update_recipes,
        settings.update_diffusion_recipes,
        settings.recipes_nodes,
        settings.build_selene,
        settings.install_agent,
    );

    let remote = if let Some(rt) = remote_task {
        match rt.await {
            Ok((core_res, up_res, rec_opt, diff_opt)) => {
                let rec_target = rec_opt.map(|result| RemoteRepoProbe {
                    url: recipes_repo_url.as_str(),
                    branch: recipes_branch.as_str(),
                    scope: settings.recipes_nodes,
                    result,
                });
                let diff_target = diff_opt.map(|result| RemoteRepoProbe {
                    url: diffusion_recipes_repo_url.as_str(),
                    branch: diffusion_recipes_branch.as_str(),
                    scope: settings.recipes_nodes,
                    result,
                });
                Some(build_remote_revision_status(
                    &inputs,
                    &core_repo_url,
                    &core_branch,
                    core_res,
                    up_res,
                    rec_target,
                    diff_target,
                ))
            }
            Err(_) => None,
        }
    } else {
        None
    };

    let report = record_parity_report(
        app,
        ParityReport {
            checked_at: now_millis(),
            channel: FlareUpdateChannel::Source,
            parity_ok,
            mismatches,
            order: all_nodes.into_iter().map(|(n, _)| n).collect(),
            nodes: nodes_map,
            remote,
        },
    );
    Ok(report)
}

#[cfg(test)]
mod release_verify_tests {
    use super::*;

    #[test]
    fn check_release_node_parity_flags_unreachable_missing_and_mismatched_nodes() {
        let ok_node = FlareNodeParity {
            flare_version: Some("v0.7.11".into()),
            agent_state: Some("active".into()),
            ..Default::default()
        };
        assert_eq!(
            parity::check_release_node_parity(&ok_node, Some("0.7.11")).as_deref(),
            Ok("0.7.11")
        );

        let unreachable = FlareNodeParity {
            flare_version: None,
            agent_state: Some("unreachable".into()),
            ..Default::default()
        };
        assert!(
            parity::check_release_node_parity(&unreachable, Some("0.7.11"))
                .expect_err("unreachable must fail")
                .contains("unreachable")
        );

        let missing_ver = FlareNodeParity {
            flare_version: None,
            agent_state: Some("active".into()),
            ..Default::default()
        };
        assert!(
            parity::check_release_node_parity(&missing_ver, None)
                .expect_err("missing version must fail")
                .contains("missing")
        );

        let wrong_ver = FlareNodeParity {
            flare_version: Some("0.7.10".into()),
            agent_state: Some("active".into()),
            ..Default::default()
        };
        assert!(
            parity::check_release_node_parity(&wrong_ver, Some("0.7.11"))
                .expect_err("mismatched version must fail")
                .contains("does not match target")
        );
    }

    #[test]
    fn parse_fallback_probe_output_reports_honest_agent_states() {
        let active = parse_fallback_probe_output("VER=flare 0.7.11\nAGENT=active\n");
        assert_eq!(active.flare_version.as_deref(), Some("flare 0.7.11"));
        assert_eq!(active.agent_state.as_deref(), Some("active"));

        let inactive = parse_fallback_probe_output("VER=flare 0.7.11\nAGENT=inactive\n");
        assert_eq!(inactive.flare_version.as_deref(), Some("flare 0.7.11"));
        assert_eq!(inactive.agent_state.as_deref(), Some("inactive"));

        let failed = parse_fallback_probe_output("VER=flare 0.7.11\nAGENT=failed\n");
        assert_eq!(failed.agent_state.as_deref(), Some("failed"));

        let unknown = parse_fallback_probe_output("VER=\nAGENT=garbage\n");
        assert_eq!(unknown.flare_version, None);
        assert_eq!(unknown.agent_state.as_deref(), Some("unknown"));
    }
}
