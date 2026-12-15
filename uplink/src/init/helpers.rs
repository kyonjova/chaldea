use super::discover::{
    EnvironmentDiscovery, RenderedComfyParams, RenderedServiceParams, find_executable,
};
use super::*;

pub(super) fn valid_unix_user(user: &str) -> bool {
    !user.is_empty()
        && user.len() <= 64
        && !user.starts_with('-')
        && !user.eq_ignore_ascii_case("ALL")
        && user
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.'))
}

pub(super) fn current_username() -> Option<String> {
    if let Ok(out) = Command::new("id").arg("-un").stdin(Stdio::null()).output()
        && out.status.success()
    {
        let u = String::from_utf8_lossy(&out.stdout).trim().to_owned();
        if valid_unix_user(&u) {
            return Some(u);
        }
    }
    std::env::var("USER")
        .ok()
        .map(|u| u.trim().to_owned())
        .filter(|u| valid_unix_user(u))
}

pub(super) fn make_private_temp_dir(prefix: &str) -> Result<PathBuf, Failure> {
    use std::os::unix::fs::DirBuilderExt;
    let mut nonce = [0u8; 8];
    getrandom::fill(&mut nonce).map_err(|e| format!("cannot generate random nonce: {e}"))?;
    let hex: String = nonce.iter().map(|b| format!("{b:02x}")).collect();
    let dir = std::env::temp_dir().join(format!("{prefix}-{}-{hex}", std::process::id()));
    let mut builder = fs::DirBuilder::new();
    builder.mode(0o700);
    builder.create(&dir)?;
    Ok(dir)
}

pub(super) fn write_private_file(path: &Path, content: &str, mode: u32) -> Result<(), Failure> {
    use std::os::unix::fs::OpenOptionsExt;
    let mut file = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(mode)
        .open(path)?;
    file.write_all(content.as_bytes())?;
    Ok(())
}

pub(super) fn format_url_host(host: &str) -> String {
    if host.contains(':') && !host.starts_with('[') {
        format!("[{host}]")
    } else {
        host.to_owned()
    }
}

pub(super) fn encode_base64(input: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
    for chunk in input.chunks(3) {
        let b0 = chunk[0] as u32;
        let b1 = chunk.get(1).copied().unwrap_or(0) as u32;
        let b2 = chunk.get(2).copied().unwrap_or(0) as u32;
        let triple = (b0 << 16) | (b1 << 8) | b2;
        out.push(TABLE[((triple >> 18) & 0x3f) as usize] as char);
        out.push(TABLE[((triple >> 12) & 0x3f) as usize] as char);
        if chunk.len() > 1 {
            out.push(TABLE[((triple >> 6) & 0x3f) as usize] as char);
        } else {
            out.push('=');
        }
        if chunk.len() > 2 {
            out.push(TABLE[(triple & 0x3f) as usize] as char);
        } else {
            out.push('=');
        }
    }
    out
}

pub(super) fn render_drop_caches_sudoers(user: &str) -> Result<String, Failure> {
    if !valid_unix_user(user) {
        return Err(format!("invalid Unix username '{user}' for sudoers rule").into());
    }
    Ok(format!(
        "# Installed by chaldea init (mode 0440).\n\
         {user} ALL=(root) NOPASSWD: /usr/local/sbin/chaldea-drop-caches \"\"\n"
    ))
}

pub(super) fn render_spark_update_sudoers(user: &str) -> Result<String, Failure> {
    if !valid_unix_user(user) {
        return Err(format!("invalid Unix username '{user}' for sudoers rule").into());
    }
    Ok(format!(
        "# Installed by chaldea init (mode 0440).\n\
         {user} ALL=(root) NOPASSWD: /usr/local/bin/chaldea-spark-update check, /usr/local/bin/chaldea-spark-update upgrade, /usr/local/bin/chaldea-spark-update reboot, /usr/local/bin/chaldea-spark-update shutdown\n"
    ))
}

pub(super) fn write_executable(path: &Path, content: &str) -> Result<(), Failure> {
    crate::config::write_atomic_bytes_mode(path, content.as_bytes(), 0o755, false)?;
    Ok(())
}

pub(super) struct RootHelperSpec {
    pub(super) label: &'static str,
    pub(super) script_dst: &'static str,
    pub(super) script_content: &'static str,
    pub(super) sudoers_dst: &'static str,
    pub(super) render_sudoers: fn(&str) -> Result<String, Failure>,
}

/// Install one or more root-owned helper scripts + `visudo`-verified sudoers drop-ins locally
/// in a single `sudo` session (so the user only enters their sudo password once).
pub(super) fn install_root_helpers_local(
    helpers: &[RootHelperSpec],
    user: &str,
) -> Result<(), Failure> {
    if helpers.is_empty() {
        return Ok(());
    }
    let tmp_dir = make_private_temp_dir("chaldea-helpers")?;

    let result = (|| -> Result<(), Failure> {
        let mut staged: Vec<(PathBuf, PathBuf, &RootHelperSpec)> =
            Vec::with_capacity(helpers.len());
        for (idx, h) in helpers.iter().enumerate() {
            let sudoers_content = (h.render_sudoers)(user)?;
            let tmp_script = tmp_dir.join(format!("helper-{idx}.sh"));
            let tmp_sudoers = tmp_dir.join(format!("sudoers-{idx}"));
            write_private_file(&tmp_script, h.script_content, 0o600)?;
            write_private_file(&tmp_sudoers, &sudoers_content, 0o440)?;
            staged.push((tmp_script, tmp_sudoers, h));
        }

        // Prompt for sudo password once up front so every subsequent install reuses the timestamp.
        let auth = Command::new("sudo").arg("-v").status()?;
        if !auth.success() {
            return Err("sudo authentication failed".into());
        }

        for (tmp_script, tmp_sudoers, h) in &staged {
            let visudo = Command::new("sudo")
                .args(["visudo", "-cf"])
                .arg(tmp_sudoers)
                .status()?;
            if !visudo.success() {
                return Err(
                    format!("visudo rejected generated sudoers for {}", h.sudoers_dst).into(),
                );
            }
            let s_rc = Command::new("sudo")
                .args(["install", "-o", "root", "-g", "root", "-m", "0755"])
                .arg(tmp_script)
                .arg(h.script_dst)
                .status()?;
            if !s_rc.success() {
                return Err(format!("failed to install {}", h.script_dst).into());
            }
            let su_rc = Command::new("sudo")
                .args(["install", "-o", "root", "-g", "root", "-m", "0440"])
                .arg(tmp_sudoers)
                .arg(h.sudoers_dst)
                .status()?;
            if !su_rc.success() {
                return Err(format!("failed to install {}", h.sudoers_dst).into());
            }
        }
        Ok(())
    })();

    let _ = fs::remove_dir_all(&tmp_dir);
    result
}

pub(super) fn peer_ssh_candidates_with_config(
    peer: &str,
    orbit_nodes: &[(String, String)],
    ssh_cfg: Option<&crate::config::SshConfig>,
) -> Vec<String> {
    let mut orbit_addrs = std::collections::HashMap::new();
    for (name, addr) in orbit_nodes {
        if let Some(host) = crate::ssh::extract_host(addr) {
            orbit_addrs.insert(name.clone(), host);
        }
    }
    let default_cfg = crate::config::SshConfig::default();
    let cfg = ssh_cfg.unwrap_or(&default_cfg);
    crate::ssh::candidate_targets(peer.trim(), cfg, &orbit_addrs)
        .into_iter()
        .filter(|t| !t.is_empty() && !t.starts_with('-'))
        .collect()
}

pub(super) fn peer_ssh_candidates(peer: &str, orbit_nodes: &[(String, String)]) -> Vec<String> {
    peer_ssh_candidates_with_config(peer, orbit_nodes, None)
}

/// Install one or more root-owned helpers + `visudo`-verified sudoers drop-ins on a peer Spark
/// in a single SSH + `sudo` session (1 password prompt per peer total).
pub(super) fn install_root_helpers_peer(
    peer: &str,
    orbit_nodes: &[(String, String)],
    helpers: &[RootHelperSpec],
    fallback_user: &str,
    ssh_cfg: Option<&crate::config::SshConfig>,
) -> Result<(), Failure> {
    if helpers.is_empty() {
        return Ok(());
    }
    let candidates = peer_ssh_candidates_with_config(peer, orbit_nodes, ssh_cfg);
    if candidates.is_empty() {
        return Err(format!("invalid peer SSH target '{peer}'").into());
    }
    let mut last_err = format!("SSH install failed on peer '{peer}'");
    for target in candidates {
        let remote_user = Command::new("ssh")
            .args([
                "-o",
                "BatchMode=yes",
                "-o",
                "ConnectTimeout=8",
                "--",
                &target,
                "id -un",
            ])
            .stdin(Stdio::null())
            .output()
            .ok()
            .filter(|o| o.status.success())
            .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_owned())
            .filter(|u| valid_unix_user(u))
            .unwrap_or_else(|| fallback_user.to_owned());

        let mut steps = String::from(
            "set -euo pipefail; td=$(mktemp -d); trap 'rm -rf \"$td\"' EXIT; sudo -v;",
        );
        for (idx, h) in helpers.iter().enumerate() {
            let script_b64 = encode_base64(h.script_content.as_bytes());
            let sudoers_content = (h.render_sudoers)(&remote_user)?;
            let sudoers_b64 = encode_base64(sudoers_content.as_bytes());
            steps.push_str(&format!(
                " printf '%s' '{script_b64}' | base64 -d > \"$td/s{idx}\"; \
                  printf '%s' '{sudoers_b64}' | base64 -d > \"$td/u{idx}\"; \
                  chmod 0440 \"$td/u{idx}\"; \
                  sudo visudo -cf \"$td/u{idx}\"; \
                  sudo install -o root -g root -m 0755 \"$td/s{idx}\" '{}'; \
                  sudo install -o root -g root -m 0440 \"$td/u{idx}\" '{}';",
                h.script_dst, h.sudoers_dst
            ));
        }

        let remote_cmd = format!("bash -c {}", shell_single_quote(&steps));
        let status = Command::new("ssh")
            .args(["-t", "-o", "ConnectTimeout=8", "--", &target, &remote_cmd])
            .status()?;
        if status.success() {
            return Ok(());
        }
        last_err = format!("SSH install failed on peer '{peer}' via {target} ({status})");
        if status.code() != Some(255) {
            break;
        }
    }
    Err(last_err.into())
}

/// Batch-install selected root helpers (`chaldea-drop-caches` and/or `chaldea-spark-update`)
/// locally and across peers with a single `sudo` password prompt per host.
pub(super) fn install_root_helpers_batch(
    want_purge: bool,
    want_spark_update: bool,
    peers: &[String],
    orbit_nodes: &[(String, String)],
    interactive: bool,
    ssh_cfg: Option<&crate::config::SshConfig>,
) -> Result<Option<PathBuf>, Failure> {
    if !want_purge && !want_spark_update {
        return Ok(None);
    }
    let user = current_username().ok_or("could not determine current Unix username")?;
    let mut helpers = Vec::new();
    let mut purge_all_path = None;

    if want_purge {
        let local_bin = home_dir().join(".local/bin");
        let purge_all = local_bin.join("chaldea-purge-all");
        let purge_cli = local_bin.join("purge");
        write_executable(&purge_all, PURGE_ALL_SCRIPT)?;
        write_executable(&purge_cli, PURGE_CLI_SCRIPT)?;
        println!(
            "  Installed {} and {}",
            purge_all.display(),
            purge_cli.display()
        );
        purge_all_path = Some(purge_all);
        helpers.push(RootHelperSpec {
            label: "chaldea-drop-caches",
            script_dst: "/usr/local/sbin/chaldea-drop-caches",
            script_content: DROP_CACHES_SCRIPT,
            sudoers_dst: "/etc/sudoers.d/chaldea-drop-caches",
            render_sudoers: render_drop_caches_sudoers,
        });
    }
    if want_spark_update {
        helpers.push(RootHelperSpec {
            label: "chaldea-spark-update",
            script_dst: "/usr/local/bin/chaldea-spark-update",
            script_content: SPARK_UPDATE_SCRIPT,
            sudoers_dst: "/etc/sudoers.d/chaldea-spark-update",
            render_sudoers: render_spark_update_sudoers,
        });
    }

    let names: Vec<&str> = helpers.iter().map(|h| h.label).collect();
    println!(
        "  Installing [{}] + passwordless sudoers on this host (sudo required once)...",
        names.join(", ")
    );
    install_root_helpers_local(&helpers, &user)?;

    if want_purge {
        let verify = Command::new("sudo")
            .args(["-n", "/usr/local/sbin/chaldea-drop-caches"])
            .stdin(Stdio::null())
            .output();
        if let Ok(out) = verify
            && out.status.success()
        {
            let line = String::from_utf8_lossy(&out.stdout).trim().to_owned();
            println!("  Verified passwordless purge locally: {line}");
        }
    }

    if !peers.is_empty() {
        let do_peers = if interactive {
            prompt_yes_no(
                &format!(
                    "  Also install [{}] + passwordless sudoers on peer node(s) [{}] via SSH (1 sudo prompt per peer)?",
                    names.join(", "),
                    peers.join(", ")
                ),
                true,
            )?
        } else {
            true
        };
        if do_peers {
            for peer in peers {
                println!("  Installing [{}] on peer '{peer}'...", names.join(", "));
                match install_root_helpers_peer(peer, orbit_nodes, &helpers, &user, ssh_cfg) {
                    Ok(()) => println!("    OK on {peer}"),
                    Err(e) => eprintln!("    Warning: {e} (install manually on {peer} later)"),
                }
            }
        }
    }
    Ok(purge_all_path)
}

pub(super) fn offer_install_missing_tools(disc: &mut EnvironmentDiscovery) {
    let mut missing: Vec<(&'static str, String, bool)> = Vec::new();
    if disc.astrolabe_path.is_none() {
        missing.push((
            "astrolabe",
            "HyperFlare benchmark & eval runner (cargo install from GitHub)".into(),
            true,
        ));
    }
    if disc.hf_path.is_none() {
        missing.push((
            "hf",
            "Hugging Face Hub CLI for model & core downloads".into(),
            true,
        ));
    }
    if disc.corona_path.is_none() {
        missing.push((
            "corona",
            "Standalone GPU/Flare TUI (optional — chaldea top already includes it)".into(),
            false,
        ));
    }
    if missing.is_empty() {
        return;
    }
    let items: Vec<(String, String, bool)> = missing
        .iter()
        .map(|(name, desc, checked)| ((*name).to_owned(), desc.clone(), *checked))
        .collect();
    let Ok(selected) = crate::prompt::prompt_checkboxes(
        "Install missing companion tools? (Space toggles, Enter confirms — uncheck all to skip)",
        &items,
    ) else {
        return;
    };
    for idx in selected {
        let name = missing[idx].0;
        println!("  Installing {name}...");
        let status = match name {
            "astrolabe" => Command::new("cargo")
                .args([
                    "install",
                    "--git",
                    "https://github.com/original-el8/astrolabe",
                ])
                .status(),
            "hf" => Command::new("bash")
                .args(["-c", "curl -LsSf https://hf.co/cli/install.sh | bash -s"])
                .status(),
            "corona" => Command::new("cargo")
                .args(["install", "--git", "https://github.com/original-el8/corona"])
                .status(),
            _ => continue,
        };
        match status {
            Ok(st) if st.success() => {
                println!("  Installed {name}.");
                match name {
                    "astrolabe" => disc.astrolabe_path = find_executable("astrolabe"),
                    "hf" => disc.hf_path = find_executable("hf"),
                    "corona" => disc.corona_path = find_executable("corona"),
                    _ => {}
                }
            }
            Ok(st) => eprintln!("  Warning: {name} install exited with {st}; continuing."),
            Err(e) => eprintln!("  Warning: could not run installer for {name}: {e}; continuing."),
        }
    }
}

pub(super) fn detect_comfy_defaults() -> (PathBuf, u16) {
    let home = home_dir();
    let mut dir = home.join("ComfyUI");
    let mut port: u16 = 7676;

    let env_file = home.join(".config/comfy/env");
    if let Ok(text) = fs::read_to_string(&env_file) {
        for line in text.lines() {
            let trimmed = line.trim();
            if trimmed.starts_with('#') || !trimmed.contains('=') {
                continue;
            }
            if let Some((k, v)) = trimmed.split_once('=') {
                let val = v.trim().trim_matches('"').trim_matches('\'');
                match k.trim() {
                    "COMFY_DIR" if !val.is_empty() => dir = PathBuf::from(val),
                    "COMFY_PORT" => {
                        if let Ok(p) = val.parse::<u16>() {
                            port = p;
                        }
                    }
                    _ => {}
                }
            }
        }
    } else if !dir.join("main.py").is_file() {
        let alt = home.join("data/projects/ComfyUI");
        if alt.join("main.py").is_file() {
            dir = alt;
        }
    }
    (dir, port)
}

pub(super) fn sanitize_service_id(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    for ch in raw.chars() {
        let c = ch.to_ascii_lowercase();
        if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
            out.push(c);
        } else {
            out.push('-');
        }
    }
    out.trim_matches('-').to_owned()
}

pub(super) fn parse_node_selection(
    input: &str,
    available: &[String],
    local_host: &str,
) -> Vec<String> {
    let trimmed = input.trim();
    if trimmed.is_empty() {
        return vec![local_host.to_owned()];
    }
    if trimmed.eq_ignore_ascii_case("all") || trimmed == "*" {
        return if available.is_empty() {
            vec![local_host.to_owned()]
        } else {
            available.to_vec()
        };
    }
    let mut selected = Vec::new();
    for part in trimmed.split(|c: char| c == ',' || c.is_whitespace()) {
        let name = part.trim();
        if !name.is_empty() && !selected.iter().any(|existing| existing == name) {
            selected.push(name.to_owned());
        }
    }
    if selected.is_empty() {
        selected.push(local_host.to_owned());
    }
    selected
}

pub(super) fn orbit_host_for_node(nodes: &[(String, String)], node: &str) -> String {
    if let Some((_, addr)) = nodes.iter().find(|(n, _)| n == node)
        && let Some(host) = crate::ssh::extract_host(addr)
    {
        return host;
    }
    node.to_owned()
}

pub(super) fn install_comfy_on_peer(
    peer: &str,
    peer_host: &str,
    orbit_nodes: &[(String, String)],
    local_comfy_dir: &Path,
    storage_dir: Option<&Path>,
    port: u16,
) -> Result<RenderedServiceParams, Failure> {
    let candidates = peer_ssh_candidates(peer, orbit_nodes);
    if candidates.is_empty() {
        return Err(format!("invalid peer SSH target '{peer}'").into());
    }
    // Query peer's $HOME (trying hostname then orbit.toml IP fallback) so relative ~/ComfyUI paths map accurately.
    let mut ssh_target: Option<String> = None;
    let mut remote_home = String::new();
    for target in &candidates {
        let home_out = Command::new("ssh")
            .args([
                "-o",
                "BatchMode=yes",
                "-o",
                "ConnectTimeout=8",
                "--",
                target,
                "printf '%s' \"$HOME\"",
            ])
            .stdin(Stdio::null())
            .output()?;
        if home_out.status.success() {
            let h = String::from_utf8_lossy(&home_out.stdout).trim().to_owned();
            if !h.is_empty() {
                ssh_target = Some(target.clone());
                remote_home = h;
                break;
            }
        }
    }
    let Some(target) = ssh_target else {
        return Err(format!("could not connect to peer '{peer}' over SSH").into());
    };

    let local_home = home_dir();
    let remote_comfy_dir = if let Ok(rel) = local_comfy_dir.strip_prefix(&local_home) {
        PathBuf::from(&remote_home).join(rel)
    } else {
        local_comfy_dir.to_path_buf()
    };
    let remote_comfy_cli = PathBuf::from(&remote_home).join(".local/bin/comfy");

    let cli_b64 = encode_base64(COMFY_CLI_SCRIPT.as_bytes());
    let setup_b64 = encode_base64(COMFY_SETUP_SCRIPT.as_bytes());
    let dir_q = shell_single_quote(&remote_comfy_dir.display().to_string());
    let storage_arg = storage_dir
        .map(|s| {
            format!(
                " --storage-dir {}",
                shell_single_quote(&s.display().to_string())
            )
        })
        .unwrap_or_default();

    let remote = format!(
        "set -euo pipefail; \
         mkdir -p \"$HOME/.local/bin\"; \
         printf '%s' '{cli_b64}' | base64 -d > \"$HOME/.local/bin/comfy\"; \
         chmod 0755 \"$HOME/.local/bin/comfy\"; \
         ts=$(mktemp); \
         trap 'rm -f \"$ts\"' EXIT; \
         printf '%s' '{setup_b64}' | base64 -d > \"$ts\"; \
         chmod 0755 \"$ts\"; \
         bash \"$ts\" --dir {dir_q}{storage_arg} --port {port}"
    );
    let remote_cmd = format!("bash -c {}", shell_single_quote(&remote));
    let status = Command::new("ssh")
        .args(["-t", "-o", "ConnectTimeout=8", "--", &target, &remote_cmd])
        .status()?;
    if !status.success() {
        return Err(format!("ComfyUI setup failed on peer '{peer}' ({status})").into());
    }

    let id = sanitize_service_id(&format!("comfy-{peer}"));
    Ok(RenderedServiceParams {
        id,
        name: format!("ComfyUI ({peer})"),
        kind: "comfy".into(),
        category: "media".into(),
        driver: "command".into(),
        node: peer.to_owned(),
        url: format!("http://{}:{port}", format_url_host(peer_host)),
        start: vec![remote_comfy_cli.display().to_string(), "start".into()],
        stop: vec![
            remote_comfy_cli.display().to_string(),
            "-y".into(),
            "stop".into(),
        ],
        log: remote_comfy_dir.join("comfyui.log"),
        pid_file: remote_comfy_dir.join("comfyui.pid"),
        warn_on_flare_overlap: true,
    })
}

pub(super) fn install_comfy_stack(
    comfy_dir: &Path,
    storage_dir: Option<&Path>,
    port: u16,
    public_host: Option<&str>,
) -> Result<RenderedComfyParams, Failure> {
    let comfy_cli = home_dir().join(".local/bin/comfy");
    write_executable(&comfy_cli, COMFY_CLI_SCRIPT)?;
    println!("  Installed {}", comfy_cli.display());

    let tmp_dir = make_private_temp_dir("chaldea-comfy-setup")?;
    let tmp_setup = tmp_dir.join("comfy-setup.sh");
    let status = (|| -> Result<std::process::ExitStatus, Failure> {
        write_private_file(&tmp_setup, COMFY_SETUP_SCRIPT, 0o700)?;
        let mut cmd = Command::new("bash");
        cmd.arg(&tmp_setup)
            .arg("--dir")
            .arg(comfy_dir)
            .arg("--port")
            .arg(port.to_string());
        if let Some(storage) = storage_dir {
            cmd.arg("--storage-dir").arg(storage);
        }
        Ok(cmd.status()?)
    })();
    let _ = fs::remove_dir_all(&tmp_dir);

    let status = status?;
    if !status.success() {
        return Err(format!("comfy-setup.sh exited with {status}").into());
    }

    Ok(RenderedComfyParams {
        url: format!("http://127.0.0.1:{port}"),
        public_url: public_host.map(|h| format!("http://{}:{port}", format_url_host(h))),
        start: vec![comfy_cli.display().to_string(), "start".into()],
        stop: vec![comfy_cli.display().to_string(), "-y".into(), "stop".into()],
        log: comfy_dir.join("comfyui.log"),
        pid_file: comfy_dir.join("comfyui.pid"),
    })
}

pub(super) fn prompt_line(question: &str, default: &str) -> io::Result<String> {
    if default.is_empty() {
        print!("{question}: ");
    } else {
        print!("{question} [{default}]: ");
    }
    io::stdout().flush()?;
    let mut input = String::new();
    io::stdin().read_line(&mut input)?;
    let trimmed = input.trim();
    if trimmed.is_empty() {
        Ok(default.to_owned())
    } else {
        Ok(trimmed.to_owned())
    }
}

pub(super) fn prompt_yes_no(question: &str, default_yes: bool) -> io::Result<bool> {
    let hint = if default_yes { "Y/n" } else { "y/N" };
    print!("{question} [{hint}]: ");
    io::stdout().flush()?;
    let mut input = String::new();
    io::stdin().read_line(&mut input)?;
    let trimmed = input.trim().to_ascii_lowercase();
    if trimmed.is_empty() {
        Ok(default_yes)
    } else {
        Ok(matches!(trimmed.as_str(), "y" | "yes"))
    }
}

pub(super) fn install_systemd_user_unit(config_dir: &Path) -> Result<PathBuf, Failure> {
    let unit_dir = home_dir().join(".config/systemd/user");
    fs::create_dir_all(&unit_dir)?;
    let unit_path = unit_dir.join("chaldea-uplink.service");
    let exe = std::env::current_exe().unwrap_or_else(|_| home_dir().join(".local/bin/chaldea"));
    let default_dir = crate::config::default_directory();
    let config_flag = if config_dir != default_dir {
        format!(" --config-dir {}", config_dir.display())
    } else {
        String::new()
    };
    let env_file = if config_dir != default_dir {
        format!("-{}/uplink.env", config_dir.display())
    } else {
        "-%h/.config/chaldea/uplink.env".to_owned()
    };
    let unit = format!(
        "[Unit]\n\
         Description=Chaldea Uplink (HyperFlare Orbit operator API)\n\
         After=network-online.target\n\
         Wants=network-online.target\n\
         \n\
         [Service]\n\
         Type=simple\n\
         ExecStart={}{config_flag} uplink\n\
         Restart=on-failure\n\
         RestartSec=3\n\
         Environment=PATH=%h/.local/bin:/usr/local/bin:/usr/bin:/bin\n\
         EnvironmentFile={env_file}\n\
         \n\
         [Install]\n\
         WantedBy=default.target\n",
        exe.display()
    );
    fs::write(&unit_path, unit)?;
    let _ = Command::new("systemctl")
        .args(["--user", "daemon-reload"])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status();
    if let Some(user) = current_username() {
        let linger = Command::new("loginctl")
            .args(["enable-linger", &user])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
        if let Ok(st) = linger
            && st.success()
        {
            println!("Enabled systemd user lingering for '{user}' (starts at boot without login).");
        }
    }
    Ok(unit_path)
}
