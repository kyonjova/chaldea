use super::*;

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

pub(super) fn build_remote_mkdir_cmd(remote_parent: &str) -> String {
    crate::util::shell_join(&[
        "mkdir".to_owned(),
        "-p".to_owned(),
        "--".to_owned(),
        remote_parent.to_owned(),
    ])
}

/// Format an `rsync` remote destination (`[user@]host:path/`), bracketing IPv6 host literals so
/// `rsync` does not misparse `::` as the unencrypted rsync-daemon protocol.
pub(crate) fn format_rsync_remote_dest(ssh_host: &str, remote_parent: &str) -> String {
    let (user_prefix, host_part) = match ssh_host.rsplit_once('@') {
        Some((user, host)) => (format!("{user}@"), host),
        None => (String::new(), ssh_host),
    };
    if host_part.contains(':') && !host_part.starts_with('[') {
        format!("{user_prefix}[{host_part}]:{remote_parent}/")
    } else {
        format!("{user_prefix}{host_part}:{remote_parent}/")
    }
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

pub(super) enum RelocateTaskPlan {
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

pub(super) async fn run_relocate_job(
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
                let remote_dest = format_rsync_remote_dest(&ssh_host, &remote_parent);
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

pub(super) async fn relocate_local_core_with_bins(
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
    // Relocate uses the single download/push job slot, so any active job blocks a confirm.
    if !req.dry_run
        && let Some(active) = app.catalog.active_download()
    {
        return Err(CatalogError::Conflict(format!(
            "cannot relocate '{}': download/push job {} ({}) is currently running",
            req.dir_name, active.id, active.repository
        )));
    }
    // Pre-check FleetLease before running Orbit `ls` when confirming (final atomic acquisition
    // happens before spawning the background task, preserving FleetLease -> downloads lock order).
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
                    if let Some(job) = app.catalog.active_download() {
                        warnings.push(format!(
                            "download/push job {} ({}) is currently running; confirm will be blocked until it finishes",
                            job.id, job.repository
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
                    let mut commands = vec![crate::util::shell_join(&[
                        "cp".to_owned(),
                        "-a".to_owned(),
                        "--".to_owned(),
                        src.display().to_string(),
                        dest.display().to_string(),
                    ])];
                    if req.delete_source {
                        commands.push(crate::util::shell_join(&[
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
                if crate::sys::is_local_node(target_node) {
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
                    if let Some(job) = app.catalog.active_download() {
                        warnings.push(format!(
                            "download/push job {} ({}) is currently running; confirm will be blocked until it finishes",
                            job.id, job.repository
                        ));
                    }
                    if preview.truncated {
                        warnings.push("directory walk hit preview entry/depth cap; transfer size is a lower bound".to_owned());
                    }
                    let primary_host = candidates[0].clone();
                    let remote_dest = format_rsync_remote_dest(&primary_host, &remote_parent);
                    let mut commands = vec![
                        crate::util::shell_join(&[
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
                        crate::util::shell_join(&[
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
                        commands.push(crate::util::shell_join(&[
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

    let lease = app
        .fleet_lease
        .try_acquire("relocate", format!("relocate {}", req.dir_name))
        .map_err(|h| {
            CatalogError::Conflict(format!("fleet is busy: {} ({})", h.owner, h.reason))
        })?;
    let (job, cancel_rx) = app.catalog.downloads.begin(
        |cur| {
            format!(
                "download/stage job {} ({}) is already running",
                cur.id, cur.repository
            )
        },
        |id| {
            for ign in app.catalog.ignition.active_jobs() {
                let ign_path = Path::new(&ign.model);
                let hits_controller = ign
                    .effective_nodes()
                    .iter()
                    .any(|n| crate::sys::is_local_node(n));
                let hits_target_node = target_nodes.iter().any(|t| {
                    ign.effective_nodes()
                        .iter()
                        .any(|n| crate::sys::same_spark_node(t, n))
                });
                let hits_target_dir = ign_path == target_dir || ign_path.starts_with(&target_dir);
                if hits_controller || hits_target_node || hits_target_dir {
                    return Err(CatalogError::Conflict(format!(
                        "cannot relocate '{}' while Ignition build #{} is active on [{}]",
                        req.dir_name,
                        ign.id,
                        ign.effective_nodes().join(", ")
                    )));
                }
            }
            Ok((
                DownloadJob {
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
                },
                Some(lease),
            ))
        },
    )?;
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
