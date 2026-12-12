use super::*;

fn spawn_helper_command(
    app: &App,
    role: MaintRole,
    ssh_target: Option<&str>,
    phase_args: &[String],
) -> Result<tokio::process::Child, String> {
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
        cmd.args(&args)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        #[cfg(unix)]
        #[allow(unsafe_code)]
        unsafe {
            cmd.pre_exec(|| {
                libc::setpgid(0, 0);
                Ok(())
            });
        }
        return cmd
            .spawn()
            .map_err(|e| format!("failed to spawn {prog}: {e}"));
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
    let mut cmd = crate::ssh::build_peer_ssh_command(target, &remote_cmdline, 10, false);
    cmd.stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    #[cfg(unix)]
    #[allow(unsafe_code)]
    unsafe {
        cmd.pre_exec(|| {
            libc::setpgid(0, 0);
            Ok(())
        });
    }
    cmd.spawn()
        .map_err(|e| format!("failed to spawn ssh to {target}: {e}"))
}

async fn pump_lines<R: AsyncRead + Unpin>(
    reader: R,
    app: Arc<App>,
    job_id: Option<u64>,
    node: String,
    stream: &'static str,
    collected: Arc<Mutex<Vec<String>>>,
) {
    let mut lines = BufReader::new(reader).lines();
    while let Ok(Some(line)) = lines.next_line().await {
        if let Ok(mut buf) = collected.lock() {
            buf.push(line.clone());
        }
        if let Some(id) = job_id {
            app.flare_update.append_line(id, &node, stream, line);
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_node_phase(
    app: Arc<App>,
    job_id: Option<u64>,
    node: &str,
    role: MaintRole,
    phase_args: &[String],
    timeout: Duration,
    cancel_rx: Option<watch::Receiver<bool>>,
    orbit_addrs: &HashMap<String, String>,
) -> Result<Vec<String>, (Option<i32>, String)> {
    let targets: Vec<Option<String>> = if role == MaintRole::Controller {
        vec![None]
    } else {
        let cands = candidate_targets(node, &app.config.ssh, orbit_addrs);
        if cands.is_empty() {
            return Err((None, format!("no SSH target resolved for peer {node}")));
        }
        cands.into_iter().map(Some).collect()
    };

    let mut last_err = String::new();
    for (idx, target) in targets.iter().enumerate() {
        if cancel_rx.as_ref().is_some_and(|rx| *rx.borrow()) {
            return Err((None, "cancelled".into()));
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
        let mut child = match spawn_helper_command(&app, role, target.as_deref(), phase_args) {
            Ok(c) => c,
            Err(e) => {
                last_err = e;
                continue;
            }
        };
        #[cfg(unix)]
        let child_pgid = child.id().and_then(|p| i32::try_from(p).ok());
        let collected = Arc::new(Mutex::new(Vec::<String>::new()));
        let out_task = child.stdout.take().map(|r| {
            tokio::spawn(pump_lines(
                r,
                app.clone(),
                job_id,
                node.to_owned(),
                "stdout",
                collected.clone(),
            ))
        });
        let err_task = child.stderr.take().map(|r| {
            tokio::spawn(pump_lines(
                r,
                app.clone(),
                job_id,
                node.to_owned(),
                "stderr",
                collected.clone(),
            ))
        });

        let mut cancel_clone = cancel_rx.clone();
        let wait_res = tokio::select! {
            status = tokio::time::timeout(timeout, child.wait()) => {
                match status {
                    Ok(Ok(s)) => Ok(s),
                    Ok(Err(e)) => Err(format!("wait failed: {e}")),
                    Err(_) => {
                        #[cfg(unix)]
                        if let Some(pgid) = child_pgid {
                            #[allow(unsafe_code)]
                            unsafe {
                                libc::kill(-pgid, libc::SIGKILL);
                            }
                        }
                        let _ = child.kill().await;
                        Err(format!("timed out after {}s", timeout.as_secs()))
                    }
                }
            }
            _ = async {
                if let Some(ref mut rx) = cancel_clone {
                    let _ = rx.wait_for(|&c| c).await;
                } else {
                    std::future::pending::<()>().await;
                }
            } => {
                #[cfg(unix)]
                if let Some(pgid) = child_pgid {
                    #[allow(unsafe_code)]
                    unsafe {
                        libc::kill(-pgid, libc::SIGKILL);
                    }
                }
                let _ = child.kill().await;
                Err("cancelled".into())
            }
        };

        const READER_DRAIN_GRACE: Duration = Duration::from_secs(2);
        let drain_deadline = tokio::time::Instant::now() + READER_DRAIN_GRACE;
        if let Some(mut t) = out_task
            && tokio::time::timeout_at(drain_deadline, &mut t)
                .await
                .is_err()
        {
            t.abort();
        }
        if let Some(mut t) = err_task
            && tokio::time::timeout_at(drain_deadline, &mut t)
                .await
                .is_err()
        {
            t.abort();
        }
        let lines = collected.lock().map(|g| g.clone()).unwrap_or_default();

        match wait_res {
            Ok(status) if status.success() => return Ok(lines),
            Ok(status) => {
                let code = status.code();
                // SSH transport failure (exit 255): retry next SSH candidate if available.
                if role == MaintRole::Peer && code == Some(255) && idx + 1 < targets.len() {
                    last_err = format!("ssh to {} exited 255", target.as_deref().unwrap_or(""));
                    continue;
                }
                let tail = lines
                    .iter()
                    .rev()
                    .find(|l| !l.trim().is_empty())
                    .cloned()
                    .unwrap_or_else(|| format!("exited with status {:?}", code));
                return Err((code, tail));
            }
            Err(msg) => return Err((None, msg)),
        }
    }
    Err((None, last_err))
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
    let (_, node_updates_diffusion) = node_recipe_tasks(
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
        "--update-diffusion-recipes".to_owned(),
        if node_updates_diffusion { "1" } else { "0" }.to_owned(),
    ];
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
    app.record_audit(
        "maintenance",
        json!({
            "at": now_millis(),
            "event": event,
            "flare_update_job": job.id,
            "state": job.state,
            "key": job.requested_by,
            "nodes": job.order,
            "core_repo_url": job.target.core_repo_url,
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
    check_cluster_idle(app, req.force, "fleet HyperFlare update")?;

    let saved = app.flare_update.settings();
    if !saved.enabled {
        return Err(MaintError::Conflict(
            "fleet HyperFlare update is disabled ([flare_update].enabled = false); enable it in settings or uplink.toml first"
                .into(),
        ));
    }
    let effective_update_recipes = req.update_recipes.unwrap_or(saved.update_recipes);
    if !effective_update_recipes
        && (req
            .recipes_repo_url
            .as_deref()
            .is_some_and(|s| !s.trim().is_empty())
            || req
                .recipes_branch
                .as_deref()
                .is_some_and(|s| !s.trim().is_empty())
            || req
                .recipes_dir
                .as_deref()
                .is_some_and(|s| !s.trim().is_empty()))
    {
        return Err(MaintError::BadRequest(
            "recipes_repo_url/recipes_branch/recipes_dir overrides require update_recipes = true"
                .into(),
        ));
    }
    let effective_update_diffusion = req
        .update_diffusion_recipes
        .unwrap_or(saved.update_diffusion_recipes);
    if !effective_update_diffusion
        && (req
            .diffusion_recipes_repo_url
            .as_deref()
            .is_some_and(|s| !s.trim().is_empty())
            || req
                .diffusion_recipes_branch
                .as_deref()
                .is_some_and(|s| !s.trim().is_empty())
            || req
                .diffusion_recipes_dir
                .as_deref()
                .is_some_and(|s| !s.trim().is_empty()))
    {
        return Err(MaintError::BadRequest(
            "diffusion_recipes_repo_url/diffusion_recipes_branch/diffusion_recipes_dir overrides require update_diffusion_recipes = true"
                .into(),
        ));
    }
    let merged = FlareUpdateSettings {
        enabled: saved.enabled,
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
    let (peers, controller) = resolve_target_nodes(app, &req.nodes, &local_short)?;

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

    let target = FlareUpdateTarget {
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

    let (cancel_tx, cancel_rx) = watch::channel(false);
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
        let lease = app
            .fleet_lease
            .try_acquire(
                "flare_update",
                format!("HyperFlare update ({})", target.core_branch),
            )
            .map_err(|h| {
                MaintError::Conflict(format!("fleet is busy: {} ({})", h.owner, h.reason))
            })?;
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
    tokio::spawn(async move {
        run_fleet_flare_update(app_bg, job_id, peers, controller, build_timeout, cancel_rx).await;
    });

    Ok(job)
}

async fn run_fleet_flare_update(
    app: Arc<App>,
    job_id: u64,
    peers: Vec<String>,
    controller: Option<String>,
    build_timeout: Duration,
    cancel_rx: watch::Receiver<bool>,
) {
    let orbit_addrs = load_orbit_addresses(app.config.effective_orbit_config());
    let mut target = match app.flare_update.snapshot().1 {
        Some(j) if j.id == job_id => j.target,
        _ => return,
    };

    // Stage 0: Resolve exact pinned commit SHA(s) once on controller so zero drift can occur.
    if !app.flare_update.skip_ls_remote {
        if *cancel_rx.borrow() {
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

    if *cancel_rx.borrow() {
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

    let mut build_handles = Vec::with_capacity(all_nodes.len());
    for (node, role) in &all_nodes {
        let app_c = app.clone();
        let node_c = node.clone();
        let role_c = *role;
        let args = build_phase_args(&target, role_c);
        let cancel_c = cancel_rx.clone();
        let orbit_c = orbit_addrs.clone();
        build_handles.push(tokio::spawn(async move {
            let res = run_node_phase(
                app_c.clone(),
                Some(job_id),
                &node_c,
                role_c,
                &args,
                build_timeout,
                Some(cancel_c),
                &orbit_c,
            )
            .await;
            (node_c, res)
        }));
    }

    let mut build_failed = Vec::new();
    for handle in build_handles {
        if let Ok((node, res)) = handle.await {
            match res {
                Ok(_) => {
                    app.flare_update.update_job(job_id, |j| {
                        if let Some(ns) = j.nodes.get_mut(&node) {
                            ns.status = FlareNodeStatus::Built;
                            ns.exit_code = Some(0);
                        }
                    });
                }
                Err((code, msg)) => {
                    build_failed.push(format!("{node}: {msg}"));
                    app.flare_update.update_job(job_id, |j| {
                        j.any_failed = true;
                        if let Some(ns) = j.nodes.get_mut(&node) {
                            ns.status = FlareNodeStatus::Failed;
                            ns.exit_code = code;
                            ns.error = Some(msg);
                        }
                    });
                }
            }
        }
    }

    if *cancel_rx.borrow() {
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
        let mut handles = Vec::with_capacity(peers.len());
        for peer in &peers {
            let app_c = app.clone();
            let node_c = peer.clone();
            let args_c = peer_install_args.clone();
            let cancel_c = cancel_rx.clone();
            let orbit_c = orbit_addrs.clone();
            handles.push(tokio::spawn(async move {
                let res = run_node_phase(
                    app_c,
                    Some(job_id),
                    &node_c,
                    MaintRole::Peer,
                    &args_c,
                    INSTALL_TIMEOUT,
                    Some(cancel_c),
                    &orbit_c,
                )
                .await;
                (node_c, res)
            }));
        }
        for h in handles {
            if let Ok((node, res)) = h.await {
                match res {
                    Ok(_) => {
                        app.flare_update.update_job(job_id, |j| {
                            if let Some(ns) = j.nodes.get_mut(&node) {
                                ns.status = FlareNodeStatus::Installed;
                                ns.exit_code = Some(0);
                            }
                        });
                    }
                    Err((code, msg)) => {
                        install_failed.push(format!("{node}: {msg}"));
                        app.flare_update.update_job(job_id, |j| {
                            j.any_failed = true;
                            if let Some(ns) = j.nodes.get_mut(&node) {
                                ns.status = FlareNodeStatus::Failed;
                                ns.exit_code = code;
                                ns.error = Some(msg);
                            }
                        });
                    }
                }
            }
        }
    }

    if *cancel_rx.borrow() {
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
            Err((code, msg)) => {
                install_failed.push(format!("{ctrl}: {msg}"));
                app.flare_update.update_job(job_id, |j| {
                    j.any_failed = true;
                    if let Some(ns) = j.nodes.get_mut(ctrl) {
                        ns.status = FlareNodeStatus::Failed;
                        ns.exit_code = code;
                        ns.error = Some(msg);
                    }
                });
            }
        }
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
    let mut verify_handles = Vec::with_capacity(all_nodes.len());
    for (node, role) in &all_nodes {
        let app_c = app.clone();
        let node_c = node.clone();
        let role_c = *role;
        let args = verify_phase_args(&verify_spec, role_c);
        let orbit_c = orbit_addrs.clone();
        verify_handles.push(tokio::spawn(async move {
            let res = run_node_phase(
                app_c,
                Some(job_id),
                &node_c,
                role_c,
                &args,
                VERIFY_TIMEOUT,
                None,
                &orbit_c,
            )
            .await;
            (node_c, role_c, res)
        }));
    }

    let mut parity_inputs = Vec::new();
    let mut parity_map = BTreeMap::new();
    for h in verify_handles {
        if let Ok((node, role, res)) = h.await {
            match res {
                Ok(lines) => {
                    let parity = parse_verify_output(&lines);
                    parity_inputs.push((node.clone(), role, parity.clone()));
                    parity_map.insert(node.clone(), parity.clone());
                    app.flare_update.update_job(job_id, |j| {
                        if let Some(ns) = j.nodes.get_mut(&node) {
                            ns.parity = parity;
                            if ns.status != FlareNodeStatus::Failed {
                                ns.status = FlareNodeStatus::Verified;
                            }
                        }
                    });
                }
                Err((code, msg)) => {
                    let empty = FlareNodeParity::default();
                    parity_inputs.push((node.clone(), role, empty.clone()));
                    parity_map.insert(node.clone(), empty);
                    app.flare_update.update_job(job_id, |j| {
                        j.any_failed = true;
                        if let Some(ns) = j.nodes.get_mut(&node) {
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
    }

    let (parity_ok, mismatches) = compute_fleet_parity(
        &parity_inputs,
        target.update_recipes,
        target.update_diffusion_recipes,
        target.recipes_nodes,
        target.build_selene,
        target.install_agent,
    );
    let report = ParityReport {
        checked_at: now_millis(),
        parity_ok,
        mismatches: mismatches.clone(),
        order: all_nodes.iter().map(|(n, _)| n.clone()).collect(),
        nodes: parity_map,
        remote: None,
    };
    {
        let mut guard = app
            .flare_update
            .inner
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        guard.last_parity = Some(report);
    }
    app.flare_update.persist_latest();

    if !install_failed.is_empty() || !parity_ok {
        let mut reasons = install_failed;
        if !parity_ok {
            reasons.extend(mismatches.clone());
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
            audit_flare_update(&app, &snap, "flare_update_failed").await;
            notify_flare_update(&app, &snap).await;
        }
    } else if let Some(snap) = app.flare_update.update_job(job_id, |j| {
        j.state = FlareUpdateState::Succeeded;
        j.parity_ok = Some(true);
        j.parity_mismatches.clear();
        j.finished_at = Some(now_millis());
    }) {
        audit_flare_update(&app, &snap, "flare_update_finished").await;
        notify_flare_update(&app, &snap).await;
    }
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
                FlareNodeStatus::Pending | FlareNodeStatus::Building | FlareNodeStatus::Installing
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
    let core_repo_url = match req
        .core_repo_url
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        Some(url) => {
            validate_repo_url("core_repo_url", url).map_err(MaintError::BadRequest)?;
            url.to_owned()
        }
        None => settings.core_repo_url.clone(),
    };
    let core_branch = match req
        .core_branch
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        Some(br) => {
            validate_branch_name("core_branch", br).map_err(MaintError::BadRequest)?;
            br.to_owned()
        }
        None => settings.core_branch.clone(),
    };
    let recipes_repo_url = match req
        .recipes_repo_url
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        Some(url) => {
            validate_repo_url("recipes_repo_url", url).map_err(MaintError::BadRequest)?;
            url.to_owned()
        }
        None => settings.recipes_repo_url.clone(),
    };
    if !settings.update_recipes
        && (req
            .recipes_repo_url
            .as_deref()
            .is_some_and(|s| !s.trim().is_empty())
            || req
                .recipes_branch
                .as_deref()
                .is_some_and(|s| !s.trim().is_empty()))
    {
        return Err(MaintError::BadRequest(
            "recipes_repo_url/recipes_branch overrides require update_recipes = true".into(),
        ));
    }
    let recipes_branch = match req
        .recipes_branch
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        Some(br) => {
            validate_branch_name("recipes_branch", br).map_err(MaintError::BadRequest)?;
            br.to_owned()
        }
        None => settings.recipes_branch.clone(),
    };
    if !settings.update_diffusion_recipes
        && (req
            .diffusion_recipes_repo_url
            .as_deref()
            .is_some_and(|s| !s.trim().is_empty())
            || req
                .diffusion_recipes_branch
                .as_deref()
                .is_some_and(|s| !s.trim().is_empty()))
    {
        return Err(MaintError::BadRequest(
            "diffusion_recipes_repo_url/diffusion_recipes_branch overrides require update_diffusion_recipes = true"
                .into(),
        ));
    }
    let diffusion_recipes_repo_url = match req
        .diffusion_recipes_repo_url
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        Some(url) => {
            validate_repo_url("diffusion_recipes_repo_url", url).map_err(MaintError::BadRequest)?;
            url.to_owned()
        }
        None => settings.diffusion_recipes_repo_url.clone(),
    };
    let diffusion_recipes_branch = match req
        .diffusion_recipes_branch
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        Some(br) => {
            validate_branch_name("diffusion_recipes_branch", br).map_err(MaintError::BadRequest)?;
            br.to_owned()
        }
        None => settings.diffusion_recipes_branch.clone(),
    };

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
    let mut handles = Vec::with_capacity(all_nodes.len());
    for (node, role) in &all_nodes {
        let app_c = app.clone();
        let node_c = node.clone();
        let role_c = *role;
        let args = verify_phase_args(&verify_spec, role_c);
        let orbit_c = orbit_addrs.clone();
        handles.push(tokio::spawn(async move {
            let res = run_node_phase(
                app_c,
                None,
                &node_c,
                role_c,
                &args,
                VERIFY_TIMEOUT,
                None,
                &orbit_c,
            )
            .await;
            (node_c, role_c, res)
        }));
    }

    let mut inputs = Vec::new();
    let mut nodes_map = BTreeMap::new();
    for h in handles {
        if let Ok((node, role, res)) = h.await {
            let parity = match res {
                Ok(lines) => parse_verify_output(&lines),
                Err(_) => FlareNodeParity::default(),
            };
            inputs.push((node.clone(), role, parity.clone()));
            nodes_map.insert(node, parity);
        }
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

    let report = ParityReport {
        checked_at: now_millis(),
        parity_ok,
        mismatches,
        order: all_nodes.into_iter().map(|(n, _)| n).collect(),
        nodes: nodes_map,
        remote,
    };
    {
        let mut guard = app
            .flare_update
            .inner
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        guard.last_parity = Some(report.clone());
    }
    app.flare_update.persist_latest();
    Ok(report)
}
