//! Interactive onboarding wizard (`chaldea init`) and preflight diagnostics (`chaldea doctor`).
//!
//! Discovers `flare`, `orbit.toml`, cluster nodes, LAN IP, companion tools, ConnectX-7 RDMA
//! links, `/mnt/models` storage, and auxiliary services, then writes a clean `uplink.toml`,
//! creates an initial API key, optionally initializes native TLS and a systemd user unit, and
//! verifies cluster readiness.

use std::collections::BTreeMap;
use std::fs;
use std::io::{self, IsTerminal, Write};
use std::net::UdpSocket;
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

use serde::{Deserialize, Serialize};

use crate::Failure;
use crate::config::{Config, TopologyKind};
use crate::keys::Keys;
use crate::services::{self, ServiceRegistry};
use crate::sys::{self, RdmaLink};
use crate::tls;

const DROP_CACHES_SCRIPT: &str = include_str!("../examples/purge/chaldea-drop-caches");
const PURGE_ALL_SCRIPT: &str = include_str!("../examples/purge/chaldea-purge-all");
const PURGE_CLI_SCRIPT: &str = include_str!("../examples/purge/purge");
const SPARK_UPDATE_SCRIPT: &str = include_str!("../examples/spark-update/chaldea-spark-update");
const COMFY_CLI_SCRIPT: &str = include_str!("../examples/comfyui/comfy");
const COMFY_SETUP_SCRIPT: &str = include_str!("../examples/comfyui/comfy-setup.sh");
const FLARE_UPDATE_SCRIPT: &str = include_str!("../examples/flare-update/chaldea-flare-update");

#[derive(Clone, Debug, Default)]
pub struct InitOptions {
    pub yes: bool,
    pub force: bool,
    pub tls: bool,
    pub install_systemd: bool,
    pub install_purge: bool,
    pub install_spark_update: bool,
    pub install_comfy: bool,
    pub comfy_nodes: Option<String>,
    pub notify_url: Option<String>,
    pub listen: Option<String>,
    pub cluster: Option<String>,
    pub topology: Option<String>,
    pub models_dir: Option<PathBuf>,
    pub cores_dir: Option<PathBuf>,
    pub public_host: Option<String>,
}

#[derive(Clone, Debug, Default, Deserialize)]
struct OrbitSummaryFile {
    #[serde(default)]
    node: Vec<OrbitNodeSummary>,
    #[serde(default)]
    cluster: BTreeMap<String, OrbitClusterSummary>,
}

#[derive(Clone, Debug, Deserialize)]
struct OrbitNodeSummary {
    name: String,
    #[serde(default)]
    address: String,
}

#[derive(Clone, Debug, Deserialize)]
struct OrbitClusterSummary {
    #[serde(default)]
    nodes: Vec<String>,
}

#[derive(Clone, Debug)]
pub struct EnvironmentDiscovery {
    pub hostname: String,
    pub lan_ip: Option<String>,
    pub flare_path: Option<PathBuf>,
    pub flare_version: Option<String>,
    pub orbit_config: PathBuf,
    pub orbit_config_exists: bool,
    pub orbit_key: PathBuf,
    pub orbit_key_exists: bool,
    pub clusters: BTreeMap<String, Vec<String>>,
    pub nodes: Vec<(String, String)>,
    pub astrolabe_path: Option<PathBuf>,
    pub hf_path: Option<PathBuf>,
    pub corona_path: Option<PathBuf>,
    pub comfy_script: Option<PathBuf>,
    pub docker_path: Option<PathBuf>,
    pub purge_script: Option<PathBuf>,
    pub spark_update_helper: bool,
    pub flare_update_helper: bool,
    pub rdma_links: Vec<RdmaLink>,
}

fn home_dir() -> PathBuf {
    std::env::var_os("HOME").map_or_else(|| PathBuf::from("."), PathBuf::from)
}

fn find_executable(name: &str) -> Option<PathBuf> {
    if let Some(path_var) = std::env::var_os("PATH") {
        for dir in std::env::split_paths(&path_var) {
            let candidate = dir.join(name);
            if candidate.is_file() {
                return Some(candidate);
            }
        }
    }
    let local = home_dir().join(".local/bin").join(name);
    if local.is_file() {
        return Some(local);
    }
    let cargo_bin = home_dir().join(".cargo/bin").join(name);
    if cargo_bin.is_file() {
        return Some(cargo_bin);
    }
    None
}

fn probe_version(program: &Path, arg: &str) -> Option<String> {
    let mut child = Command::new(program)
        .arg(arg)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .ok()?;
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(3);
    loop {
        match child.try_wait().ok()? {
            Some(_) => break,
            None if std::time::Instant::now() >= deadline => {
                let _ = child.kill();
                let _ = child.wait();
                return None;
            }
            None => std::thread::sleep(std::time::Duration::from_millis(25)),
        }
    }
    let out = child.wait_with_output().ok()?;
    if !out.status.success() {
        return None;
    }
    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);
    stdout
        .lines()
        .chain(stderr.lines())
        .map(str::trim)
        .find(|l| !l.is_empty())
        .map(str::to_owned)
}

/// Discover primary outbound IPv4 address without sending any network packets.
pub fn detect_lan_ip() -> Option<String> {
    let sock = UdpSocket::bind("0.0.0.0:0").ok()?;
    sock.connect("192.0.2.1:80").ok()?;
    let ip = sock.local_addr().ok()?.ip();
    if ip.is_loopback() || ip.is_unspecified() {
        None
    } else {
        Some(ip.to_string())
    }
}

struct OrbitDiscovery {
    clusters: BTreeMap<String, Vec<String>>,
    nodes: Vec<(String, String)>,
}

fn parse_orbit_summary(path: &Path) -> OrbitDiscovery {
    let Ok(text) = fs::read_to_string(path) else {
        return OrbitDiscovery {
            clusters: BTreeMap::new(),
            nodes: Vec::new(),
        };
    };
    let Ok(parsed) = toml::from_str::<OrbitSummaryFile>(&text) else {
        return OrbitDiscovery {
            clusters: BTreeMap::new(),
            nodes: Vec::new(),
        };
    };
    let clusters = parsed
        .cluster
        .into_iter()
        .map(|(name, c)| (name, c.nodes))
        .collect();
    let nodes = parsed
        .node
        .into_iter()
        .map(|n| (n.name, n.address))
        .collect();
    OrbitDiscovery { clusters, nodes }
}

pub fn discover_environment(
    orbit_config_override: Option<&Path>,
    orbit_key_override: Option<&Path>,
) -> EnvironmentDiscovery {
    let home = home_dir();
    let orbit_config = orbit_config_override
        .map(Path::to_path_buf)
        .unwrap_or_else(|| home.join(".config/flare/orbit.toml"));
    let orbit_key = orbit_key_override
        .map(Path::to_path_buf)
        .unwrap_or_else(|| home.join(".config/flare/orbit/controller.key"));
    let orbit_config_exists = orbit_config.is_file();
    let orbit_key_exists = orbit_key.is_file();
    let orbit_disc = if orbit_config_exists {
        parse_orbit_summary(&orbit_config)
    } else {
        OrbitDiscovery {
            clusters: BTreeMap::new(),
            nodes: Vec::new(),
        }
    };
    let flare_path = find_executable("flare");
    let flare_version = flare_path
        .as_deref()
        .and_then(|p| probe_version(p, "--version"));

    EnvironmentDiscovery {
        hostname: sys::hostname_short(),
        lan_ip: detect_lan_ip(),
        flare_path,
        flare_version,
        orbit_config,
        orbit_config_exists,
        orbit_key,
        orbit_key_exists,
        clusters: orbit_disc.clusters,
        nodes: orbit_disc.nodes,
        astrolabe_path: find_executable("astrolabe"),
        hf_path: find_executable("hf"),
        corona_path: find_executable("corona"),
        comfy_script: find_executable("comfy"),
        docker_path: find_executable("docker"),
        purge_script: find_executable("chaldea-purge-all"),
        spark_update_helper: Path::new("/usr/local/bin/chaldea-spark-update").is_file(),
        flare_update_helper: home_dir().join(".local/bin/chaldea-flare-update").is_file(),
        rdma_links: sys::read_rdma_links(),
    }
}

#[derive(Clone, Debug)]
pub struct RenderedComfyParams {
    pub url: String,
    pub public_url: Option<String>,
    pub start: Vec<String>,
    pub stop: Vec<String>,
    pub log: PathBuf,
    pub pid_file: PathBuf,
}

#[derive(Clone, Debug)]
pub struct RenderedServiceParams {
    pub id: String,
    pub name: String,
    pub kind: String,
    pub category: String,
    pub driver: String,
    pub node: String,
    pub url: String,
    pub start: Vec<String>,
    pub stop: Vec<String>,
    pub log: PathBuf,
    pub pid_file: PathBuf,
    pub warn_on_flare_overlap: bool,
}

#[derive(Clone, Debug)]
pub struct RenderedConfigParams {
    pub flare: String,
    pub cluster: Option<String>,
    pub listen: String,
    pub public_host: Option<String>,
    pub pre_start: Vec<String>,
    pub ssh_enabled: bool,
    pub topology_kind: TopologyKind,
    pub topology_nodes: Vec<String>,
    pub models_dir: PathBuf,
    pub cores_dir: Option<PathBuf>,
    pub shared_models_mount: Option<PathBuf>,
    pub tls_cert: Option<PathBuf>,
    pub tls_key: Option<PathBuf>,
    pub astrolabe: Option<String>,
    pub hf: Option<String>,
    pub notify_url: Option<String>,
    pub comfy: Option<RenderedComfyParams>,
    pub services: Vec<RenderedServiceParams>,
}

fn toml_quote(s: &str) -> String {
    serde_json::to_string(s).unwrap_or_else(|_| format!("\"{s}\""))
}

/// Render a clean, commented `uplink.toml` guaranteed to parse cleanly with `Config::load`.
pub fn render_uplink_toml(p: &RenderedConfigParams) -> String {
    let mut out = String::new();
    out.push_str("# Chaldea Uplink configuration (generated by `chaldea init`).\n");
    out.push_str("# All fields are optional; restart Uplink after editing.\n\n");
    out.push_str(&format!(
        "schema_version = {}\n",
        crate::config::CURRENT_SCHEMA_VERSION
    ));
    out.push_str(&format!("flare = {}\n", toml_quote(&p.flare)));
    if let Some(cluster) = &p.cluster {
        out.push_str(&format!("cluster = {}\n", toml_quote(cluster)));
    }
    out.push_str("orbit_backend = \"auto\"\n");
    out.push_str(&format!("listen = {}\n", toml_quote(&p.listen)));
    if let Some(host) = &p.public_host {
        out.push_str(&format!("public_host = {}\n", toml_quote(host)));
    }
    if !p.pre_start.is_empty() {
        let words: Vec<String> = p.pre_start.iter().map(|w| toml_quote(w)).collect();
        out.push_str(&format!("pre_start = [{}]\n", words.join(", ")));
    }

    if let (Some(cert), Some(key)) = (&p.tls_cert, &p.tls_key) {
        out.push_str("\n[tls]\n");
        out.push_str(&format!(
            "cert = {}\n",
            toml_quote(&cert.display().to_string())
        ));
        out.push_str(&format!(
            "key = {}\n",
            toml_quote(&key.display().to_string())
        ));
    }

    out.push_str("\n[topology]\n");
    out.push_str(&format!(
        "kind = {}\n",
        toml_quote(p.topology_kind.as_str())
    ));
    if !p.topology_nodes.is_empty() {
        let nodes: Vec<String> = p.topology_nodes.iter().map(|n| toml_quote(n)).collect();
        out.push_str(&format!("nodes = [{}]\n", nodes.join(", ")));
    }
    if let Some(mount) = &p.shared_models_mount {
        out.push_str(&format!(
            "shared_models_mount = {}\n",
            toml_quote(&mount.display().to_string())
        ));
    }

    out.push_str("\n[ssh]\n");
    out.push_str(&format!("enabled = {}\n", p.ssh_enabled));

    out.push_str("\n[catalog]\n");
    out.push_str("# Source checkpoints for Ignition (often shared NFS/NAS storage).\n");
    out.push_str(&format!(
        "models_dir = {}\n",
        toml_quote(&p.models_dir.display().to_string())
    ));
    if let Some(cores) = &p.cores_dir {
        out.push_str("# Local NVMe directory for downloaded Hugging Face FLARE cores (avoids streaming over NFS).\n");
        out.push_str(&format!(
            "cores_dir = {}\n",
            toml_quote(&cores.display().to_string())
        ));
    }
    if let Some(hf) = &p.hf {
        out.push_str(&format!("hf_program = {}\n", toml_quote(hf)));
    }

    if let Some(astro) = &p.astrolabe {
        out.push_str("\n[astrolabe]\n");
        out.push_str(&format!("program = {}\n", toml_quote(astro)));
    }

    if let Some(ntfy) = &p.notify_url {
        out.push_str("\n[notify]\n");
        out.push_str(&format!("ntfy_url = {}\n", toml_quote(ntfy)));
    }

    if let Some(comfy) = &p.comfy {
        out.push_str("\n[comfy]\n");
        out.push_str(&format!("url = {}\n", toml_quote(&comfy.url)));
        if let Some(pub_url) = &comfy.public_url {
            out.push_str(&format!("public_url = {}\n", toml_quote(pub_url)));
        }
        let start_words: Vec<String> = comfy.start.iter().map(|w| toml_quote(w)).collect();
        let stop_words: Vec<String> = comfy.stop.iter().map(|w| toml_quote(w)).collect();
        out.push_str(&format!("start = [{}]\n", start_words.join(", ")));
        out.push_str(&format!("stop = [{}]\n", stop_words.join(", ")));
        out.push_str(&format!(
            "log = {}\n",
            toml_quote(&comfy.log.display().to_string())
        ));
        out.push_str(&format!(
            "pid_file = {}\n",
            toml_quote(&comfy.pid_file.display().to_string())
        ));
    }

    for svc in &p.services {
        out.push_str("\n[[service]]\n");
        out.push_str(&format!("id = {}\n", toml_quote(&svc.id)));
        out.push_str(&format!("name = {}\n", toml_quote(&svc.name)));
        out.push_str(&format!("kind = {}\n", toml_quote(&svc.kind)));
        out.push_str(&format!("category = {}\n", toml_quote(&svc.category)));
        out.push_str(&format!("driver = {}\n", toml_quote(&svc.driver)));
        out.push_str(&format!("node = {}\n", toml_quote(&svc.node)));
        out.push_str(&format!("url = {}\n", toml_quote(&svc.url)));
        let start_words: Vec<String> = svc.start.iter().map(|w| toml_quote(w)).collect();
        let stop_words: Vec<String> = svc.stop.iter().map(|w| toml_quote(w)).collect();
        out.push_str(&format!("start = [{}]\n", start_words.join(", ")));
        out.push_str(&format!("stop = [{}]\n", stop_words.join(", ")));
        out.push_str(&format!(
            "log = {}\n",
            toml_quote(&svc.log.display().to_string())
        ));
        out.push_str(&format!(
            "pid_file = {}\n",
            toml_quote(&svc.pid_file.display().to_string())
        ));
        out.push_str(&format!(
            "warn_on_flare_overlap = {}\n",
            svc.warn_on_flare_overlap
        ));
    }

    out.push_str("\n# Optional: add `[[service]]` or `[[tools]]` blocks below.\n");
    out
}

fn valid_unix_user(user: &str) -> bool {
    !user.is_empty()
        && user.len() <= 64
        && !user.starts_with('-')
        && !user.eq_ignore_ascii_case("ALL")
        && user
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.'))
}

fn current_username() -> Option<String> {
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

fn make_private_temp_dir(prefix: &str) -> Result<PathBuf, Failure> {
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

fn write_private_file(path: &Path, content: &str, mode: u32) -> Result<(), Failure> {
    use std::os::unix::fs::OpenOptionsExt;
    let mut file = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(mode)
        .open(path)?;
    file.write_all(content.as_bytes())?;
    Ok(())
}

fn format_url_host(host: &str) -> String {
    if host.contains(':') && !host.starts_with('[') {
        format!("[{host}]")
    } else {
        host.to_owned()
    }
}

fn encode_base64(input: &[u8]) -> String {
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

fn render_drop_caches_sudoers(user: &str) -> Result<String, Failure> {
    if !valid_unix_user(user) {
        return Err(format!("invalid Unix username '{user}' for sudoers rule").into());
    }
    Ok(format!(
        "# Installed by chaldea init (mode 0440).\n\
         {user} ALL=(root) NOPASSWD: /usr/local/sbin/chaldea-drop-caches \"\"\n"
    ))
}

fn render_spark_update_sudoers(user: &str) -> Result<String, Failure> {
    if !valid_unix_user(user) {
        return Err(format!("invalid Unix username '{user}' for sudoers rule").into());
    }
    Ok(format!(
        "# Installed by chaldea init (mode 0440).\n\
         {user} ALL=(root) NOPASSWD: /usr/local/bin/chaldea-spark-update check, /usr/local/bin/chaldea-spark-update upgrade, /usr/local/bin/chaldea-spark-update reboot, /usr/local/bin/chaldea-spark-update shutdown\n"
    ))
}

fn write_executable(path: &Path, content: &str) -> Result<(), Failure> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    fs::write(path, content)?;
    fs::set_permissions(path, fs::Permissions::from_mode(0o755))?;
    Ok(())
}

struct RootHelperSpec {
    label: &'static str,
    script_dst: &'static str,
    script_content: &'static str,
    sudoers_dst: &'static str,
    render_sudoers: fn(&str) -> Result<String, Failure>,
}

/// Install one or more root-owned helper scripts + `visudo`-verified sudoers drop-ins locally
/// in a single `sudo` session (so the user only enters their sudo password once).
fn install_root_helpers_local(helpers: &[RootHelperSpec], user: &str) -> Result<(), Failure> {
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

fn peer_ssh_candidates(peer: &str, orbit_nodes: &[(String, String)]) -> Vec<String> {
    let mut out = Vec::new();
    let trimmed = peer.trim();
    if !trimmed.is_empty() && !trimmed.starts_with('-') {
        out.push(trimmed.to_owned());
    }
    let mapped = orbit_host_for_node(orbit_nodes, trimmed);
    if !mapped.is_empty() && !mapped.starts_with('-') && !out.contains(&mapped) {
        out.push(mapped);
    }
    out
}

/// Install one or more root-owned helpers + `visudo`-verified sudoers drop-ins on a peer Spark
/// in a single SSH + `sudo` session (1 password prompt per peer total).
fn install_root_helpers_peer(
    peer: &str,
    orbit_nodes: &[(String, String)],
    helpers: &[RootHelperSpec],
    fallback_user: &str,
) -> Result<(), Failure> {
    if helpers.is_empty() {
        return Ok(());
    }
    let candidates = peer_ssh_candidates(peer, orbit_nodes);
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
fn install_root_helpers_batch(
    want_purge: bool,
    want_spark_update: bool,
    peers: &[String],
    orbit_nodes: &[(String, String)],
    interactive: bool,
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
                match install_root_helpers_peer(peer, orbit_nodes, &helpers, &user) {
                    Ok(()) => println!("    OK on {peer}"),
                    Err(e) => eprintln!("    Warning: {e} (install manually on {peer} later)"),
                }
            }
        }
    }
    Ok(purge_all_path)
}

fn offer_install_missing_tools(disc: &mut EnvironmentDiscovery) {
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

fn detect_comfy_defaults() -> (PathBuf, u16) {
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

fn sanitize_service_id(raw: &str) -> String {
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

fn parse_node_selection(input: &str, available: &[String], local_host: &str) -> Vec<String> {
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

fn orbit_host_for_node(nodes: &[(String, String)], node: &str) -> String {
    if let Some((_, addr)) = nodes.iter().find(|(n, _)| n == node) {
        let trimmed = addr.trim();
        if !trimmed.is_empty() {
            // Strip `:port` from IPv4/hostname addresses like `198.51.100.12:7770`.
            if let Some((host, port)) = trimmed.rsplit_once(':')
                && !host.is_empty()
                && port.bytes().all(|b| b.is_ascii_digit())
            {
                return host.trim_matches(|c| c == '[' || c == ']').to_owned();
            }
            return trimmed.to_owned();
        }
    }
    node.to_owned()
}

fn shell_single_quote(s: &str) -> String {
    format!("'{}'", s.replace('\'', "'\\''"))
}

fn install_comfy_on_peer(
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

fn install_comfy_stack(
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

fn prompt_line(question: &str, default: &str) -> io::Result<String> {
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

fn prompt_yes_no(question: &str, default_yes: bool) -> io::Result<bool> {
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

fn install_systemd_user_unit(config_dir: &Path) -> Result<PathBuf, Failure> {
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

/// Optional feature sections that can be added non-destructively when upgrading an existing `uplink.toml`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum UnsetFeature {
    Topology,
    Tls,
    Notify,
    OpenAi,
    QuietHours,
    Ups,
    FlareUpdate,
    Retention,
}

impl UnsetFeature {
    pub const fn section_name(self) -> &'static str {
        match self {
            Self::Topology => "[topology]",
            Self::Tls => "[tls]",
            Self::Notify => "[notify]",
            Self::OpenAi => "[openai]",
            Self::QuietHours => "[quiet_hours]",
            Self::Ups => "[ups]",
            Self::FlareUpdate => "[flare_update]",
            Self::Retention => "[retention]",
        }
    }

    pub const fn summary(self) -> &'static str {
        match self {
            Self::Topology => "multi-Spark CX-7 fabric topology & placement rules",
            Self::Tls => "native HTTPS TLS certificate for Uplink",
            Self::Notify => "ntfy push notifications (crashes, OOM, Quiet Hours, UPS, maintenance)",
            Self::OpenAi => "unified OpenAI pass-through router (:7979)",
            Self::QuietHours => "scheduled off-hours runtime unload & optional auto-resume",
            Self::Ups => "read-only NUT UPS monitor (unload on battery + auto-shutdown)",
            Self::FlareUpdate => {
                "fleet-wide HyperFlare build, install & parity check (fork/branch)"
            }
            Self::Retention => "audit log, benchmark, and detach log disk caps",
        }
    }
}

/// Summary of an existing `uplink.toml` table for non-destructive upgrades and `chaldea doctor`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConfigUpgradeReport {
    pub existing_schema_version: Option<u32>,
    pub needs_schema_bump: bool,
    pub configured_sections: Vec<&'static str>,
    pub unset_features: Vec<UnsetFeature>,
}

impl ConfigUpgradeReport {
    pub fn needs_upgrade(&self) -> bool {
        self.needs_schema_bump || !self.unset_features.is_empty()
    }
}

/// Inspect an existing parsed `uplink.toml` table to determine whether `schema_version` should be
/// bumped and which optional feature blocks are not yet configured.
pub fn inspect_config_upgrade(table: &toml::Table) -> ConfigUpgradeReport {
    let existing_schema_version = table
        .get("schema_version")
        .and_then(toml::Value::as_integer)
        .and_then(|v| u32::try_from(v).ok());
    let needs_schema_bump =
        existing_schema_version.is_none_or(|v| v < crate::config::CURRENT_SCHEMA_VERSION);

    let known_sections = [
        ("topology", "[topology]"),
        ("tls", "[tls]"),
        ("notify", "[notify]"),
        ("openai", "[openai]"),
        ("quiet_hours", "[quiet_hours]"),
        ("ups", "[ups]"),
        ("flare_update", "[flare_update]"),
        ("retention", "[retention]"),
        ("catalog", "[catalog]"),
        ("comfy", "[comfy]"),
        ("service", "[[service]]"),
        ("gateway_hook", "[[gateway_hook]]"),
        ("maintenance", "[maintenance]"),
        ("ssh", "[ssh]"),
    ];
    let configured_sections = known_sections
        .iter()
        .filter(|(key, _)| table.contains_key(*key))
        .map(|(_, label)| *label)
        .collect();

    let mut unset_features = Vec::new();
    for (key, feat) in [
        ("topology", UnsetFeature::Topology),
        ("tls", UnsetFeature::Tls),
        ("notify", UnsetFeature::Notify),
        ("openai", UnsetFeature::OpenAi),
        ("quiet_hours", UnsetFeature::QuietHours),
        ("ups", UnsetFeature::Ups),
        ("flare_update", UnsetFeature::FlareUpdate),
        ("retention", UnsetFeature::Retention),
    ] {
        if !table.contains_key(key) {
            unset_features.push(feat);
        }
    }

    ConfigUpgradeReport {
        existing_schema_version,
        needs_schema_bump,
        configured_sections,
        unset_features,
    }
}

fn config_has_secrets(cfg: &Config) -> bool {
    cfg.notify
        .token
        .as_deref()
        .is_some_and(|t| !t.trim().is_empty())
        || cfg.openai.api_keys.iter().any(|k| !k.trim().is_empty())
        || cfg.gateway_hooks.iter().any(|h| {
            h.token.as_deref().is_some_and(|t| !t.trim().is_empty()) || !h.headers.is_empty()
        })
}

fn write_file_with_mode(path: &Path, bytes: &[u8], mode: u32) -> io::Result<()> {
    let mut file = fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .mode(mode)
        .open(path)?;
    file.write_all(bytes)?;
    let _ = fs::set_permissions(path, fs::Permissions::from_mode(mode));
    Ok(())
}

/// Atomically persist an upgraded `toml::Table` to `uplink.toml`, creating a permission-preserving
/// `.bak` backup and never loosening an existing `0600` file or exposing embedded secrets.
fn save_upgraded_table(config_dir: &Path, table: &toml::Table) -> Result<Config, Failure> {
    let rendered = toml::to_string_pretty(table)
        .map_err(|e| format!("cannot serialize upgraded uplink.toml: {e}"))?;
    let report = Config::parse_str(&rendered)
        .map_err(|e| format!("upgraded uplink.toml failed validation: {e}"))?;
    let cfg = report.config;

    fs::create_dir_all(config_dir)?;
    let path = config_dir.join("uplink.toml");
    let existing_private = fs::metadata(&path)
        .ok()
        .is_some_and(|m| (m.permissions().mode() & 0o077) == 0);
    let mode = if config_has_secrets(&cfg) || existing_private {
        0o600
    } else {
        0o644
    };

    if path.exists() {
        let backup = config_dir.join("uplink.toml.bak");
        if let Ok(old_bytes) = fs::read(&path) {
            let _ = write_file_with_mode(&backup, &old_bytes, mode);
        }
        println!("Backed up previous config to {}", backup.display());
    }

    let tmp = path.with_extension(format!("toml.tmp.{}", std::process::id()));
    write_file_with_mode(&tmp, rendered.as_bytes(), mode)?;
    fs::rename(&tmp, &path)?;
    Ok(cfg)
}

fn parse_topology_kind(raw: &str) -> Result<TopologyKind, Failure> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "ring" => Ok(TopologyKind::Ring),
        "chain" => Ok(TopologyKind::Chain),
        "switched" => Ok(TopologyKind::Switched),
        other => {
            Err(format!("invalid topology '{other}' (expected ring, chain, or switched)").into())
        }
    }
}

/// Non-destructively upgrade an existing `uplink.toml`: preserve every configured setting,
/// custom section, and unknown future key, bump `schema_version` if needed, and walk only
/// through unset optional features.
fn run_init_upgrade(
    config_dir: &Path,
    disc: &EnvironmentDiscovery,
    opts: &InitOptions,
    interactive: bool,
    mut table: toml::Table,
    report: &ConfigUpgradeReport,
    existing_cfg: &Config,
) -> Result<(), Failure> {
    // Reject fresh-setup / installer flags that are not executed by non-destructive in-place
    // upgrade, BEFORE performing any side effects (TLS generation, systemd install, file writes).
    let mut unsupported_flags = Vec::new();
    if opts.listen.is_some() {
        unsupported_flags.push("--listen");
    }
    if opts.models_dir.is_some() {
        unsupported_flags.push("--models-dir");
    }
    if opts.cores_dir.is_some() {
        unsupported_flags.push("--cores-dir");
    }
    if opts.install_purge {
        unsupported_flags.push("--install-purge");
    }
    if opts.install_spark_update {
        unsupported_flags.push("--install-spark-update");
    }
    if opts.install_comfy {
        unsupported_flags.push("--install-comfy");
    }
    if opts.comfy_nodes.is_some() {
        unsupported_flags.push("--comfy-nodes");
    }
    if !unsupported_flags.is_empty() {
        return Err(format!(
            "{} cannot be combined with in-place upgrade of an existing uplink.toml; use `chaldea config` to edit settings, `chaldea doctor --fix` to sync helpers, or pass `--force` to regenerate from scratch",
            unsupported_flags.join(", ")
        )
        .into());
    }
    // Validate `--topology` upfront before any side effects (e.g. TLS cert generation).
    if let Some(t) = opts.topology.as_deref() {
        let _ = parse_topology_kind(t)?;
    }

    let mut changed = false;
    let mut added: Vec<String> = Vec::new();

    if report.needs_schema_bump {
        table.insert(
            "schema_version".into(),
            toml::Value::Integer(i64::from(crate::config::CURRENT_SCHEMA_VERSION)),
        );
        changed = true;
        added.push(format!(
            "schema_version = {}",
            crate::config::CURRENT_SCHEMA_VERSION
        ));
    }

    let cluster_nodes: Vec<String> = existing_cfg
        .cluster
        .as_deref()
        .and_then(|c| disc.clusters.get(c).cloned())
        .or_else(|| {
            opts.cluster
                .as_deref()
                .and_then(|c| disc.clusters.get(c).cloned())
        })
        .unwrap_or_else(|| disc.nodes.iter().map(|(n, _)| n.clone()).collect());

    for feat in &report.unset_features {
        match feat {
            UnsetFeature::Topology => {
                let chosen = if interactive {
                    if prompt_yes_no(
                        &format!("Configure {} ({})?", feat.section_name(), feat.summary()),
                        cluster_nodes.len() > 1,
                    )? {
                        let default_topo =
                            if cluster_nodes.len() >= 3 && !disc.rdma_links.is_empty() {
                                0
                            } else {
                                2
                            };
                        let choices = vec![
                            (
                                "ring".to_owned(),
                                "direct CX-7 cables wired in a closed loop (e.g. 4 Sparks)"
                                    .to_owned(),
                            ),
                            (
                                "chain".to_owned(),
                                "direct CX-7 cables wired in an open daisy-chain".to_owned(),
                            ),
                            (
                                "switched".to_owned(),
                                "all nodes connected via a RoCE/InfiniBand switch".to_owned(),
                            ),
                        ];
                        let pick = crate::prompt::prompt_select(
                            "  CX-7 fabric topology",
                            &choices,
                            default_topo,
                        )?;
                        let kind = parse_topology_kind(&pick.map_or_else(
                            || choices[default_topo].0.clone(),
                            |i| choices[i].0.clone(),
                        ))?;
                        Some(kind)
                    } else {
                        None
                    }
                } else if let Some(t) = opts.topology.as_deref() {
                    Some(parse_topology_kind(t)?)
                } else {
                    None
                };

                if let Some(kind) = chosen {
                    let mut topo = toml::Table::new();
                    topo.insert("kind".into(), toml::Value::String(kind.as_str().into()));
                    if !cluster_nodes.is_empty() {
                        topo.insert(
                            "nodes".into(),
                            toml::Value::Array(
                                cluster_nodes
                                    .iter()
                                    .cloned()
                                    .map(toml::Value::String)
                                    .collect(),
                            ),
                        );
                    }
                    if cluster_nodes.len() > 1 && existing_cfg.catalog.models_dir.is_dir() {
                        topo.insert(
                            "shared_models_mount".into(),
                            toml::Value::String(
                                existing_cfg.catalog.models_dir.display().to_string(),
                            ),
                        );
                    }
                    table.insert("topology".into(), toml::Value::Table(topo));
                    changed = true;
                    added.push(format!("[topology] (kind={})", kind.as_str()));
                }
            }
            UnsetFeature::Tls => {
                let enable_tls = if interactive {
                    prompt_yes_no(
                        &format!("Configure {} ({})?", feat.section_name(), feat.summary()),
                        true,
                    )?
                } else {
                    opts.tls
                };
                if enable_tls {
                    let mut sans = vec![disc.hostname.clone()];
                    if let Some(ip) = &disc.lan_ip {
                        sans.push(ip.clone());
                    }
                    if let Some(pub_h) = existing_cfg
                        .public_host
                        .as_deref()
                        .or(opts.public_host.as_deref())
                        && !sans.iter().any(|s| s == pub_h)
                    {
                        sans.push(pub_h.to_owned());
                    }
                    // Non-destructive upgrade must never silently overwrite existing cert/key files.
                    let cert = tls::generate_self_signed(config_dir, &sans, 825, false)?;
                    let mut tls_tbl = toml::Table::new();
                    tls_tbl.insert(
                        "cert".into(),
                        toml::Value::String(cert.cert_path.display().to_string()),
                    );
                    tls_tbl.insert(
                        "key".into(),
                        toml::Value::String(cert.key_path.display().to_string()),
                    );
                    table.insert("tls".into(), toml::Value::Table(tls_tbl));
                    changed = true;
                    added.push(format!("[tls] (SANs: {})", cert.sans.join(", ")));
                }
            }
            UnsetFeature::Notify => {
                let url_opt = if interactive {
                    let ans = prompt_line(
                        "Optional ntfy topic URL for [notify] (leave blank to skip)",
                        opts.notify_url.as_deref().unwrap_or(""),
                    )?;
                    (!ans.trim().is_empty()).then(|| ans.trim().to_owned())
                } else {
                    opts.notify_url
                        .as_deref()
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(str::to_owned)
                };
                if let Some(url) = url_opt {
                    let mut notify_tbl = toml::Table::new();
                    notify_tbl.insert("ntfy_url".into(), toml::Value::String(url));
                    notify_tbl.insert("on_start_failure".into(), toml::Value::Boolean(true));
                    notify_tbl.insert("on_unexpected_exit".into(), toml::Value::Boolean(true));
                    notify_tbl.insert("on_download_complete".into(), toml::Value::Boolean(true));
                    notify_tbl.insert("on_maintenance_ready".into(), toml::Value::Boolean(true));
                    notify_tbl.insert("on_thermal_throttle".into(), toml::Value::Boolean(true));
                    notify_tbl.insert("on_node_unreachable".into(), toml::Value::Boolean(true));
                    notify_tbl.insert("on_low_memory".into(), toml::Value::Boolean(true));
                    notify_tbl.insert("on_quiet_hours".into(), toml::Value::Boolean(true));
                    table.insert("notify".into(), toml::Value::Table(notify_tbl));
                    changed = true;
                    added.push("[notify]".to_owned());
                }
            }
            UnsetFeature::OpenAi => {
                if interactive
                    && prompt_yes_no(
                        &format!("Configure {} ({})?", feat.section_name(), feat.summary()),
                        false,
                    )?
                {
                    let listen = prompt_line("  OpenAI router listen address", "0.0.0.0:7979")?;
                    let require_auth =
                        prompt_yes_no("  Require API key auth on OpenAI router?", true)?;
                    let mut openai_tbl = toml::Table::new();
                    openai_tbl.insert("enabled".into(), toml::Value::Boolean(true));
                    openai_tbl.insert(
                        "listen".into(),
                        toml::Value::String(if listen.trim().is_empty() {
                            "0.0.0.0:7979".to_owned()
                        } else {
                            listen.trim().to_owned()
                        }),
                    );
                    openai_tbl.insert("require_auth".into(), toml::Value::Boolean(require_auth));
                    table.insert("openai".into(), toml::Value::Table(openai_tbl));
                    changed = true;
                    added.push("[openai]".to_owned());
                    if require_auth {
                        println!(
                            "  Note: set [openai].api_key_env or [openai].api_keys via `chaldea config` before starting clients."
                        );
                    }
                }
            }
            UnsetFeature::QuietHours => {
                if interactive
                    && prompt_yes_no(
                        &format!(
                            "Configure {} ({} — also editable live in Aurora)?",
                            feat.section_name(),
                            feat.summary()
                        ),
                        false,
                    )?
                {
                    let start_time = prompt_line("  Quiet Hours start time (24h HH:MM)", "02:00")?;
                    let end_time = prompt_line("  Quiet Hours end time (24h HH:MM)", "08:00")?;
                    let resume_choices = vec![
                        (
                            "none".to_owned(),
                            "stay unloaded until manually started".to_owned(),
                        ),
                        (
                            "last_running".to_owned(),
                            "resume whichever saved group(s) were running before unload".to_owned(),
                        ),
                        (
                            "saved_groups".to_owned(),
                            "start specific saved group(s) at end_time".to_owned(),
                        ),
                    ];
                    let pick = crate::prompt::prompt_select(
                        "  Auto-resume mode at window end",
                        &resume_choices,
                        0,
                    )?;
                    let resume_mode_str =
                        pick.map(|i| resume_choices[i].0.as_str()).unwrap_or("none");
                    let resume_groups: Vec<String> = if resume_mode_str == "saved_groups" {
                        let raw = prompt_line(
                            "  Comma-separated saved group name(s) to start at end_time",
                            "",
                        )?;
                        raw.split(',')
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                            .map(str::to_owned)
                            .collect()
                    } else {
                        Vec::new()
                    };
                    let resume_mode = match resume_mode_str {
                        "last_running" => crate::quiet_hours::ResumeMode::LastRunning,
                        "saved_groups" => crate::quiet_hours::ResumeMode::SavedGroups,
                        _ => crate::quiet_hours::ResumeMode::None,
                    };
                    let qh_cfg = crate::quiet_hours::QuietHoursConfig {
                        enabled: true,
                        start_time: start_time.trim().to_owned(),
                        end_time: end_time.trim().to_owned(),
                        resume_mode,
                        resume_groups,
                        ..crate::quiet_hours::QuietHoursConfig::default()
                    }
                    .normalize_and_validate()
                    .map_err(|e| format!("invalid Quiet Hours settings: {e}"))?;
                    let qh_val = toml::Value::try_from(&qh_cfg)
                        .map_err(|e| format!("cannot serialize [quiet_hours]: {e}"))?;
                    table.insert("quiet_hours".into(), qh_val);
                    changed = true;
                    added.push(format!(
                        "[quiet_hours] ({}–{}, resume={})",
                        qh_cfg.start_time,
                        qh_cfg.end_time,
                        qh_cfg.resume_mode.as_str()
                    ));
                }
            }
            UnsetFeature::Ups => {
                if interactive
                    && prompt_yes_no(
                        &format!("Configure {} ({})?", feat.section_name(), feat.summary()),
                        false,
                    )?
                {
                    let host = prompt_line("  NUT upsd host/IP (e.g. 192.0.2.50)", "127.0.0.1")?;
                    let port: u16 = prompt_line("  NUT upsd port", "3493")?
                        .trim()
                        .parse()
                        .unwrap_or(3493);
                    let ups_name = prompt_line("  NUT UPS name (from ups.conf)", "cyberpower")?;
                    let shutdown_after: u64 = prompt_line(
                        "  Seconds on battery before auto-shutdown (0 = unload only)",
                        "300",
                    )?
                    .trim()
                    .parse()
                    .unwrap_or(300);
                    let ups_cfg = crate::ups::UpsConfig {
                        enabled: true,
                        host: host.trim().to_owned(),
                        port,
                        ups_name: ups_name.trim().to_owned(),
                        shutdown_after_seconds: shutdown_after,
                        ..crate::ups::UpsConfig::default()
                    };
                    if !crate::ups::UpsConfig::is_valid_ups_name(&ups_cfg.ups_name) {
                        return Err(format!("invalid NUT ups_name '{}'", ups_cfg.ups_name).into());
                    }
                    let ups_val = toml::Value::try_from(&ups_cfg)
                        .map_err(|e| format!("cannot serialize [ups]: {e}"))?;
                    table.insert("ups".into(), ups_val);
                    changed = true;
                    added.push(format!(
                        "[ups] ({}@{}:{})",
                        ups_cfg.ups_name, ups_cfg.host, ups_cfg.port
                    ));
                }
            }
            UnsetFeature::FlareUpdate => {
                if interactive
                    && prompt_yes_no(
                        &format!("Configure {} ({})?", feat.section_name(), feat.summary()),
                        false,
                    )?
                {
                    let core_url = prompt_line(
                        "  HyperFlare core git URL (upstream or your fork)",
                        crate::flare_update::DEFAULT_CORE_REPO_URL,
                    )?;
                    let core_branch = prompt_line(
                        "  Default core branch (e.g. main or develop)",
                        crate::flare_update::DEFAULT_CORE_BRANCH,
                    )?;
                    let core_dir = prompt_line(
                        "  Core checkout directory on Sparks",
                        crate::flare_update::DEFAULT_CORE_DIR,
                    )?;
                    let build_selene =
                        prompt_yes_no("  Also build & install selene-manager?", true)?;
                    let install_agent = prompt_yes_no(
                        "  Run `flare agent install` after all builds succeed?",
                        true,
                    )?;
                    let update_recipes = prompt_yes_no(
                        "  Also update hyperflare-recipes + uv sync (heliopause/ignition)?",
                        true,
                    )?;
                    let (recipes_nodes, recipes_url, recipes_branch, recipes_dir) =
                        if update_recipes {
                            let scope_raw = prompt_line(
                                "  Recipes nodes (`all` for multi-node Ignition, or `controller`)",
                                "all",
                            )?;
                            let scope = crate::flare_update::RecipesNodeScope::parse(&scope_raw)?;
                            let r_url = prompt_line(
                                "  hyperflare-recipes git URL",
                                crate::flare_update::DEFAULT_RECIPES_REPO_URL,
                            )?;
                            let r_branch = prompt_line(
                                "  hyperflare-recipes branch",
                                crate::flare_update::DEFAULT_RECIPES_BRANCH,
                            )?;
                            let r_dir = prompt_line(
                                "  hyperflare-recipes checkout directory",
                                crate::flare_update::DEFAULT_RECIPES_DIR,
                            )?;
                            (scope, r_url, r_branch, r_dir)
                        } else {
                            (
                                crate::flare_update::RecipesNodeScope::All,
                                crate::flare_update::DEFAULT_RECIPES_REPO_URL.to_owned(),
                                crate::flare_update::DEFAULT_RECIPES_BRANCH.to_owned(),
                                crate::flare_update::DEFAULT_RECIPES_DIR.to_owned(),
                            )
                        };
                    let settings = crate::flare_update::validate_settings(
                        &crate::flare_update::FlareUpdateSettings {
                            enabled: true,
                            core_dir,
                            core_repo_url: core_url,
                            core_branch,
                            build_selene,
                            install_agent,
                            update_recipes,
                            recipes_nodes,
                            recipes_dir,
                            recipes_repo_url: recipes_url,
                            recipes_branch,
                            build_timeout_seconds: crate::flare_update::DEFAULT_BUILD_TIMEOUT_SECS,
                            ..crate::flare_update::FlareUpdateSettings::default()
                        },
                    )?;
                    let val = toml::Value::try_from(&settings)
                        .map_err(|e| format!("cannot serialize [flare_update]: {e}"))?;
                    table.insert("flare_update".into(), val);
                    changed = true;
                    added.push(format!(
                        "[flare_update] ({} @ {})",
                        settings.core_repo_url, settings.core_branch
                    ));
                    let peers: Vec<String> = disc
                        .nodes
                        .iter()
                        .map(|(n, _)| n.clone())
                        .filter(|n| !services::is_local_node(n))
                        .collect();
                    sync_flare_update_peers(&peers, &disc.nodes);
                }
            }
            UnsetFeature::Retention => {
                if interactive
                    && prompt_yes_no(
                        &format!(
                            "Write explicit {} ({})?",
                            feat.section_name(),
                            feat.summary()
                        ),
                        false,
                    )?
                {
                    let ret_val = toml::Value::try_from(crate::config::RetentionConfig::default())
                        .map_err(|e| format!("cannot serialize [retention]: {e}"))?;
                    table.insert("retention".into(), ret_val);
                    changed = true;
                    added.push("[retention]".to_owned());
                }
            }
        }
    }

    if changed {
        save_upgraded_table(config_dir, &table)?;
        println!(
            "Upgraded {} (added: {}).",
            config_dir.join("uplink.toml").display(),
            added.join(", ")
        );
    } else {
        println!(
            "Existing {} is already up to date — no changes written.",
            config_dir.join("uplink.toml").display()
        );
    }

    let mut keys = Keys::open(config_dir)?;
    let created_secret = if keys.entries().is_empty() {
        Some(keys.create("aurora")?)
    } else {
        None
    };
    let _ = crate::keys::ensure_local_top_key(config_dir)?;

    if opts.install_systemd {
        let p = install_systemd_user_unit(config_dir)?;
        println!("Installed systemd user unit at {}", p.display());
    }
    if let Some(secret) = created_secret {
        println!(
            "\nCreated API key `aurora` (shown ONCE — save it now for remote/Aurora clients):"
        );
        println!("  CHALDEA_API_KEY={secret}");
    }
    println!("\nNext step: run `chaldea doctor` to verify your upgraded configuration.");
    Ok(())
}

/// Run the interactive (or `--yes` non-interactive) setup & config-upgrade wizard.
pub fn run_init(config_dir: &Path, opts: InitOptions) -> Result<(), Failure> {
    let default_models = opts
        .models_dir
        .clone()
        .unwrap_or_else(|| PathBuf::from("/mnt/models"));
    let default_cores = opts
        .cores_dir
        .clone()
        .unwrap_or_else(|| home_dir().join("flare-cores"));
    let mut disc = discover_environment(None, None);
    if !opts.yes && !io::stdin().is_terminal() {
        return Err("non-interactive init requires --yes".into());
    }
    let interactive = !opts.yes && io::stdin().is_terminal();

    println!("Chaldea Uplink Setup Wizard");
    println!("---------------------------");
    println!(
        "  Host:       {}{}",
        disc.hostname,
        disc.lan_ip
            .as_deref()
            .map(|ip| format!(" ({ip})"))
            .unwrap_or_default()
    );
    println!(
        "  Flare:      {}",
        disc.flare_version
            .as_deref()
            .unwrap_or(if disc.flare_path.is_some() {
                "found"
            } else {
                "not found on PATH"
            })
    );
    println!(
        "  Orbit:      {} ({} cluster(s), {} node(s))",
        if disc.orbit_config_exists {
            disc.orbit_config.display().to_string()
        } else {
            "not found".into()
        },
        disc.clusters.len(),
        disc.nodes.len()
    );
    println!(
        "  Tools:      astrolabe={}  hf={}  corona={}  docker={}",
        if disc.astrolabe_path.is_some() {
            "yes"
        } else {
            "no"
        },
        if disc.hf_path.is_some() { "yes" } else { "no" },
        if disc.corona_path.is_some() {
            "yes"
        } else {
            "no"
        },
        if disc.docker_path.is_some() {
            "yes"
        } else {
            "no"
        }
    );
    println!();

    if interactive {
        offer_install_missing_tools(&mut disc);
    }

    let config_path = config_dir.join("uplink.toml");
    if config_path.exists() && !opts.force {
        let existing_text = fs::read_to_string(&config_path)
            .map_err(|e| format!("cannot read {}: {e}", config_path.display()))?;
        let existing_table = toml::from_str::<toml::Table>(&existing_text).map_err(|e| {
            format!(
                "existing {} is invalid TOML ({e}); fix it or pass --force to regenerate from scratch",
                config_path.display()
            )
        })?;
        let existing_cfg = Config::parse_str(&existing_text)
            .map_err(|e| {
                format!(
                    "existing {} failed validation ({e}); fix it or pass --force to regenerate from scratch",
                    config_path.display()
                )
            })?
            .config;
        let report = inspect_config_upgrade(&existing_table);

        println!("Existing configuration detected: {}", config_path.display());
        println!(
            "  Schema:     {}",
            report
                .existing_schema_version
                .map_or_else(|| "unset (defaults to v1)".to_owned(), |v| format!("v{v}"))
        );
        if !report.configured_sections.is_empty() {
            println!("  Configured: {}", report.configured_sections.join(", "));
        }
        if !report.unset_features.is_empty() {
            let names: Vec<&str> = report
                .unset_features
                .iter()
                .map(|f| f.section_name())
                .collect();
            println!(
                "  Unset:      {} (using built-in defaults)",
                names.join(", ")
            );
        }
        println!();

        if interactive {
            let choices = if report.needs_upgrade() {
                vec![
                    (
                        "upgrade".to_owned(),
                        "preserve existing settings & configure unset features".to_owned(),
                    ),
                    (
                        "fresh".to_owned(),
                        "overwrite uplink.toml from scratch (saves .bak first)".to_owned(),
                    ),
                    (
                        "keep".to_owned(),
                        "keep existing uplink.toml unchanged and exit".to_owned(),
                    ),
                ]
            } else {
                vec![
                    (
                        "keep".to_owned(),
                        "keep existing uplink.toml unchanged (already up to date)".to_owned(),
                    ),
                    (
                        "fresh".to_owned(),
                        "overwrite uplink.toml from scratch (saves .bak first)".to_owned(),
                    ),
                ]
            };
            let pick =
                crate::prompt::prompt_select("How should `chaldea init` proceed?", &choices, 0)?;
            let action = pick.map_or(choices[0].0.as_str(), |i| choices[i].0.as_str());
            match action {
                "upgrade" => {
                    return run_init_upgrade(
                        config_dir,
                        &disc,
                        &opts,
                        true,
                        existing_table,
                        &report,
                        &existing_cfg,
                    );
                }
                "keep" => {
                    println!("Keeping existing {}.", config_path.display());
                    return Ok(());
                }
                _ => {
                    // Fall through to fresh setup (which backs up uplink.toml.bak before writing).
                }
            }
        } else {
            return run_init_upgrade(
                config_dir,
                &disc,
                &opts,
                false,
                existing_table,
                &report,
                &existing_cfg,
            );
        }
    }

    let default_cluster = opts
        .cluster
        .clone()
        .or_else(|| disc.clusters.keys().next().cloned());
    let cluster = if interactive {
        let ans = prompt_line(
            "Orbit cluster name (leave blank for Orbit default)",
            default_cluster.as_deref().unwrap_or(""),
        )?;
        (!ans.is_empty()).then_some(ans)
    } else {
        default_cluster
    };

    let cluster_nodes: Vec<String> = cluster
        .as_deref()
        .and_then(|c| disc.clusters.get(c).cloned())
        .unwrap_or_else(|| disc.nodes.iter().map(|(n, _)| n.clone()).collect());

    let default_topo = if let Some(t) = &opts.topology {
        t.clone()
    } else if cluster_nodes.len() >= 3 && !disc.rdma_links.is_empty() {
        "ring".into()
    } else {
        "switched".into()
    };
    let topo_str = if interactive {
        let choices = vec![
            (
                "ring".to_owned(),
                "direct CX-7 cables wired in a closed loop (e.g. 4 Sparks)".to_owned(),
            ),
            (
                "chain".to_owned(),
                "direct CX-7 cables wired in an open daisy-chain".to_owned(),
            ),
            (
                "switched".to_owned(),
                "all nodes connected via a RoCE/InfiniBand switch".to_owned(),
            ),
        ];
        let initial = match default_topo.as_str() {
            "ring" => 0,
            "chain" => 1,
            _ => 2,
        };
        match crate::prompt::prompt_select("CX-7 fabric topology", &choices, initial)? {
            Some(idx) => choices[idx].0.clone(),
            None => default_topo,
        }
    } else {
        default_topo
    };
    let topology_kind = match topo_str.trim().to_ascii_lowercase().as_str() {
        "ring" => TopologyKind::Ring,
        "chain" => TopologyKind::Chain,
        "switched" => TopologyKind::Switched,
        other => {
            return Err(
                format!("invalid topology '{other}' (expected ring, chain, or switched)").into(),
            );
        }
    };

    let enable_tls = if opts.tls {
        true
    } else if interactive {
        prompt_yes_no(
            "Generate native TLS certificate for remote LAN / Aurora clients?",
            disc.lan_ip.is_some(),
        )?
    } else {
        false
    };

    let default_listen = opts.listen.clone().unwrap_or_else(|| {
        if enable_tls {
            "0.0.0.0:7575".into()
        } else {
            "127.0.0.1:7575".into()
        }
    });
    let listen = if interactive {
        prompt_line("Uplink listen address", &default_listen)?
    } else {
        default_listen
    };

    let default_public = opts.public_host.clone().or_else(|| disc.lan_ip.clone());
    let public_host = if interactive {
        let ans = prompt_line(
            "Public host/IP for model URLs (blank to use Orbit node names)",
            default_public.as_deref().unwrap_or(""),
        )?;
        (!ans.is_empty()).then_some(ans)
    } else {
        default_public
    };

    let models_dir = if interactive {
        let ans = crate::prompt::prompt_path(
            "Ignition source models directory (e.g. shared NFS /mnt/models)",
            &default_models.display().to_string(),
        )?;
        PathBuf::from(ans)
    } else {
        default_models
    };

    let cores_dir = if interactive {
        let ans = crate::prompt::prompt_path(
            "Local FLARE cores directory for HF core downloads (fast local NVMe, separate from NFS)",
            &default_cores.display().to_string(),
        )?;
        let p = PathBuf::from(ans);
        if crate::catalog::is_network_fs(&p) == Some(true) {
            eprintln!(
                "  Warning: {} appears to be on a network filesystem (NFS/SMB); local NVMe is recommended for FLARE cores.",
                p.display()
            );
        }
        p
    } else {
        default_cores
    };
    if !cores_dir.exists() {
        let _ = fs::create_dir_all(&cores_dir);
    }

    let ssh_enabled = if interactive {
        prompt_yes_no(
            "Enable SSH peer-node telemetry (CPU/RAM/NVML/RDMA on peer Sparks)?",
            cluster_nodes.len() > 1,
        )?
    } else {
        cluster_nodes.len() > 1
    };

    let install_systemd = if opts.install_systemd {
        true
    } else if interactive {
        prompt_yes_no(
            "Install systemd user unit (~/.config/systemd/user/chaldea-uplink.service)?",
            false,
        )?
    } else {
        false
    };

    let peers: Vec<String> = cluster_nodes
        .iter()
        .filter(|n| n.as_str() != disc.hostname)
        .cloned()
        .collect();

    let mut pre_start: Vec<String> = disc
        .purge_script
        .as_ref()
        .map(|p| vec![p.display().to_string()])
        .unwrap_or_default();

    let want_purge = if opts.install_purge {
        true
    } else if interactive
        && (disc.purge_script.is_none()
            || !Path::new("/usr/local/sbin/chaldea-drop-caches").is_file())
    {
        prompt_yes_no(
            "Install cluster cache-purge helpers (chaldea-drop-caches + chaldea-purge-all + passwordless sudoers)?",
            true,
        )?
    } else {
        false
    };

    let want_spark_update = if opts.install_spark_update {
        true
    } else if interactive && !disc.spark_update_helper {
        prompt_yes_no(
            "Install Spark OS/firmware update helper (chaldea-spark-update + passwordless sudoers)?",
            false,
        )?
    } else {
        false
    };

    if want_purge || want_spark_update {
        match install_root_helpers_batch(
            want_purge,
            want_spark_update,
            &peers,
            &disc.nodes,
            interactive,
        ) {
            Ok(Some(purge_path)) => pre_start = vec![purge_path.display().to_string()],
            Ok(None) => {}
            Err(e) => eprintln!("Warning: root helper install skipped: {e}"),
        }
    }

    let notify_url = if opts.notify_url.is_some() {
        opts.notify_url.clone()
    } else if interactive {
        let ans = prompt_line(
            "Optional ntfy topic URL for alerts (blank to skip — configure anytime via `chaldea config`)",
            "",
        )?;
        (!ans.is_empty()).then_some(ans)
    } else {
        None
    };

    let (detected_comfy_dir, detected_comfy_port) = detect_comfy_defaults();
    let comfy_exists = detected_comfy_dir.join("main.py").is_file();
    let mut comfy_cfg: Option<RenderedComfyParams> = None;
    let mut rendered_services: Vec<RenderedServiceParams> = Vec::new();

    let want_install_comfy = if opts.install_comfy {
        true
    } else if interactive {
        prompt_yes_no(
            if comfy_exists {
                "Install/update ComfyUI on cluster node(s) (uv + CUDA PyTorch + SageAttention + custom nodes + `comfy` CLI)?"
            } else {
                "Install ComfyUI (uv + CUDA PyTorch + SageAttention + custom nodes + `comfy` CLI)?"
            },
            false,
        )?
    } else {
        false
    };

    if want_install_comfy {
        let target_nodes = if let Some(spec) = &opts.comfy_nodes {
            parse_node_selection(spec, &cluster_nodes, &disc.hostname)
        } else if interactive && cluster_nodes.len() > 1 {
            let items: Vec<(String, String, bool)> = cluster_nodes
                .iter()
                .map(|n| {
                    let is_local = n == &disc.hostname;
                    let note = if is_local {
                        "controller (local)".to_owned()
                    } else {
                        "peer (via SSH)".to_owned()
                    };
                    (n.clone(), note, is_local)
                })
                .collect();
            let picked = crate::prompt::prompt_checkboxes(
                "Select cluster node(s) for ComfyUI installation:",
                &items,
            )?;
            picked
                .into_iter()
                .map(|i| cluster_nodes[i].clone())
                .collect()
        } else {
            vec![disc.hostname.clone()]
        };

        if target_nodes.is_empty() {
            println!("  No nodes selected — skipping ComfyUI installation.");
        } else {
            let comfy_dir = if interactive {
                PathBuf::from(crate::prompt::prompt_path(
                    "  ComfyUI install directory",
                    &detected_comfy_dir.display().to_string(),
                )?)
            } else {
                detected_comfy_dir.clone()
            };
            let storage_dir = if interactive {
                if prompt_yes_no(
                    &format!(
                        "  Store ComfyUI models/input/output on a separate drive or NAS instead of inside {}?",
                        comfy_dir.display()
                    ),
                    false,
                )? {
                    let ans = crate::prompt::prompt_path(
                        "  Parent folder containing models/, input/, output/ (e.g. /mnt/comfyui)",
                        "",
                    )?;
                    (!ans.is_empty()).then(|| PathBuf::from(ans))
                } else {
                    None
                }
            } else {
                None
            };
            let comfy_port = if interactive {
                prompt_line("  ComfyUI port", &detected_comfy_port.to_string())?
                    .parse::<u16>()
                    .unwrap_or(detected_comfy_port)
            } else {
                detected_comfy_port
            };

            for node in &target_nodes {
                if node == &disc.hostname || node == "localhost" {
                    println!("  Installing ComfyUI locally on '{node}'...");
                    match install_comfy_stack(
                        &comfy_dir,
                        storage_dir.as_deref(),
                        comfy_port,
                        public_host.as_deref(),
                    ) {
                        Ok(cfg) => comfy_cfg = Some(cfg),
                        Err(e) => eprintln!("Warning: local ComfyUI setup did not finish: {e}"),
                    }
                } else {
                    println!("  Installing ComfyUI on peer '{node}' via SSH...");
                    let peer_host = orbit_host_for_node(&disc.nodes, node);
                    match install_comfy_on_peer(
                        node,
                        &peer_host,
                        &disc.nodes,
                        &comfy_dir,
                        storage_dir.as_deref(),
                        comfy_port,
                    ) {
                        Ok(svc) => {
                            println!(
                                "  Registered [[service]] '{}' on {node} ({})",
                                svc.id, svc.url
                            );
                            rendered_services.push(svc);
                        }
                        Err(e) => eprintln!("Warning: ComfyUI setup failed on peer '{node}': {e}"),
                    }
                }
            }
        }
    } else if interactive
        && (comfy_exists || disc.comfy_script.is_some())
        && prompt_yes_no(
            &format!(
                "Configure [comfy] in uplink.toml for existing ComfyUI at {}?",
                detected_comfy_dir.display()
            ),
            true,
        )?
    {
        let comfy_cli = if let Some(existing) = &disc.comfy_script {
            existing.clone()
        } else {
            let dst = home_dir().join(".local/bin/comfy");
            write_executable(&dst, COMFY_CLI_SCRIPT)?;
            println!("  Installed {}", dst.display());
            dst
        };
        comfy_cfg = Some(RenderedComfyParams {
            url: format!("http://127.0.0.1:{detected_comfy_port}"),
            public_url: public_host
                .as_deref()
                .map(|h| format!("http://{h}:{detected_comfy_port}")),
            start: vec![comfy_cli.display().to_string(), "start".into()],
            stop: vec![comfy_cli.display().to_string(), "-y".into(), "stop".into()],
            log: detected_comfy_dir.join("comfyui.log"),
            pid_file: detected_comfy_dir.join("comfyui.pid"),
        });
    }

    fs::create_dir_all(config_dir)?;
    if config_path.exists() {
        let backup = config_dir.join("uplink.toml.bak");
        let existing_private = fs::metadata(&config_path)
            .ok()
            .is_some_and(|m| (m.permissions().mode() & 0o077) == 0);
        let _ = fs::copy(&config_path, &backup);
        if existing_private {
            let _ = fs::set_permissions(&backup, fs::Permissions::from_mode(0o600));
        }
        println!("Backed up previous config to {}", backup.display());
    }

    let mut tls_cert = None;
    let mut tls_key = None;
    let mut ca_path = None;
    if enable_tls {
        let mut sans = vec![disc.hostname.clone()];
        if let Some(ip) = &disc.lan_ip {
            sans.push(ip.clone());
        }
        if let Some(pub_h) = &public_host
            && !sans.contains(pub_h)
        {
            sans.push(pub_h.clone());
        }
        let cert = tls::generate_self_signed(config_dir, &sans, 825, true)?;
        println!(
            "Generated TLS CA + leaf certificate in {}/tls/ (SANs: {})",
            config_dir.display(),
            cert.sans.join(", ")
        );
        tls_cert = Some(cert.cert_path);
        tls_key = Some(cert.key_path);
        ca_path = Some(cert.ca_path);
    }

    let shared_models_mount =
        (cluster_nodes.len() > 1 && models_dir.is_dir()).then(|| models_dir.clone());
    let rendered = render_uplink_toml(&RenderedConfigParams {
        flare: disc
            .flare_path
            .as_ref()
            .map(|p| p.display().to_string())
            .unwrap_or_else(|| "flare".into()),
        cluster,
        listen: listen.clone(),
        public_host: public_host.clone(),
        pre_start,
        ssh_enabled,
        topology_kind,
        topology_nodes: cluster_nodes,
        models_dir,
        cores_dir: Some(cores_dir),
        shared_models_mount,
        tls_cert,
        tls_key,
        astrolabe: disc
            .astrolabe_path
            .as_ref()
            .map(|p| p.display().to_string()),
        hf: disc.hf_path.as_ref().map(|p| p.display().to_string()),
        notify_url,
        comfy: comfy_cfg,
        services: rendered_services,
    });
    fs::write(&config_path, rendered)?;
    // Verify the generated TOML parses cleanly with zero unknown fields or warnings.
    Config::load_strict(config_dir)?;
    println!("Wrote {}", config_path.display());

    let mut keys = Keys::open(config_dir)?;
    let created_secret = if keys.entries().is_empty() {
        Some(keys.create("aurora")?)
    } else {
        None
    };
    let _ = crate::keys::ensure_local_top_key(config_dir)?;

    let unit_path = if install_systemd {
        let p = install_systemd_user_unit(config_dir)?;
        println!("Installed systemd user unit at {}", p.display());
        Some(p)
    } else {
        None
    };

    let scheme = if enable_tls { "https" } else { "http" };
    let connect_host = public_host
        .as_deref()
        .or(disc.lan_ip.as_deref())
        .unwrap_or("127.0.0.1");
    let port = listen.rsplit_once(':').map(|(_, p)| p).unwrap_or("7575");
    let connect_url = format!("{scheme}://{connect_host}:{port}");

    println!("\nSetup complete!");
    if let Some(secret) = &created_secret {
        println!(
            "\nCreated API key `aurora` (shown ONCE — save it now for remote/Aurora clients):"
        );
        println!("  CHALDEA_API_KEY={secret}");
    } else {
        println!(
            "\nExisting API keys kept in {} ({} key(s)).",
            keys.path().display(),
            keys.entries().len()
        );
    }
    println!(
        "Saved local TUI key in {} (mode 0600 — `chaldea top` works automatically on this host).",
        crate::keys::local_top_key_path(config_dir).display()
    );

    println!("\nNext steps:");
    println!("  1. Verify environment:  chaldea doctor");
    if unit_path.is_some() {
        println!("  2. Start Uplink:        systemctl --user enable --now chaldea-uplink");
    } else {
        println!("  2. Start Uplink:        chaldea uplink --detach");
    }
    println!("  3. Open terminal UI:    chaldea top");
    println!("  4. Edit settings later: chaldea config");
    if let Some(ca) = &ca_path {
        println!("\nRemote / Aurora client environment variables (only needed from another host):");
        println!("  UPLINK_URL={connect_url}");
        if let Some(secret) = &created_secret {
            println!("  UPLINK_API_KEY={secret}");
        }
        println!(
            "  NODE_EXTRA_CA_CERTS={}   # copy this ca.pem to the Aurora host so Node.js trusts Chaldea's self-signed HTTPS cert",
            ca.display()
        );
    } else {
        println!("\nRemote / Aurora client environment variables:");
        println!("  UPLINK_URL={connect_url}");
        if let Some(secret) = &created_secret {
            println!("  UPLINK_API_KEY={secret}");
        }
    }
    Ok(())
}

#[derive(Clone, Debug, Serialize)]
pub struct DoctorCheck {
    pub name: String,
    /// `"pass"`, `"warn"`, `"fail"`, or `"info"`.
    pub status: &'static str,
    pub detail: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub hint: Option<String>,
}

#[derive(Clone, Debug, Serialize)]
pub struct DoctorReport {
    pub ok: bool,
    pub host: String,
    pub config_dir: PathBuf,
    pub state_dir: PathBuf,
    pub checks: Vec<DoctorCheck>,
}

fn check_mode_0600(path: &Path) -> Option<u32> {
    let meta = fs::metadata(path).ok()?;
    Some(meta.permissions().mode() & 0o777)
}

fn test_ssh_target(target: &str) -> bool {
    if target.is_empty() || target.starts_with('-') {
        return false;
    }
    Command::new("ssh")
        .args([
            "-o",
            "BatchMode=yes",
            "-o",
            "ConnectTimeout=3",
            "-o",
            "StrictHostKeyChecking=accept-new",
            "--",
            target,
            "true",
        ])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .is_ok_and(|s| s.success())
}

/// Evaluate all Chaldea Uplink & cluster preflight checks.
pub fn collect_doctor_report(config_dir: &Path, state_dir: &Path, check_ssh: bool) -> DoctorReport {
    let mut checks = Vec::new();
    let host = sys::hostname_short();

    // 1. uplink.toml
    let config_path = config_dir.join("uplink.toml");
    let config = match Config::load_with_report(config_dir) {
        Ok(report) => {
            let cfg = report.config;
            if config_path.exists() {
                if report.warnings.is_empty() {
                    checks.push(DoctorCheck {
                        name: "config".into(),
                        status: "pass",
                        detail: format!(
                            "{} loaded (schema=v{}, listen={}, backend={}, topology={})",
                            config_path.display(),
                            cfg.effective_schema_version(),
                            cfg.listen,
                            cfg.orbit_backend.as_str(),
                            cfg.topology.kind.as_str()
                        ),
                        hint: None,
                    });
                } else {
                    checks.push(DoctorCheck {
                        name: "config".into(),
                        status: "warn",
                        detail: format!(
                            "{} loaded with warnings: {}",
                            config_path.display(),
                            report.warnings.join("; ")
                        ),
                        hint: Some(
                            "Check uplink.toml for typos, or upgrade Uplink if this config was written for a newer schema version."
                                .into(),
                        ),
                    });
                }
                if let Ok(raw_text) = fs::read_to_string(&config_path)
                    && let Ok(table) = toml::from_str::<toml::Table>(&raw_text)
                {
                    let up = inspect_config_upgrade(&table);
                    if up.needs_upgrade() {
                        let mut parts = Vec::new();
                        if up.needs_schema_bump {
                            parts.push(format!(
                                "schema_version missing/older (current is v{})",
                                crate::config::CURRENT_SCHEMA_VERSION
                            ));
                        }
                        if !up.unset_features.is_empty() {
                            let names: Vec<&str> =
                                up.unset_features.iter().map(|f| f.section_name()).collect();
                            parts.push(format!(
                                "optional features using built-in defaults: {}",
                                names.join(", ")
                            ));
                        }
                        checks.push(DoctorCheck {
                            name: "config_features".into(),
                            status: "info",
                            detail: parts.join("; "),
                            hint: Some(
                                "Run `chaldea init` to upgrade uplink.toml without overwriting existing settings, or edit via `chaldea config`."
                                    .into(),
                            ),
                        });
                    } else {
                        let ver = up
                            .existing_schema_version
                            .unwrap_or(crate::config::CURRENT_SCHEMA_VERSION);
                        let detail = if ver > crate::config::CURRENT_SCHEMA_VERSION {
                            format!(
                                "schema v{ver} (newer than supported v{}); all known optional feature blocks configured",
                                crate::config::CURRENT_SCHEMA_VERSION
                            )
                        } else {
                            format!("schema v{ver} current; all optional feature blocks configured")
                        };
                        checks.push(DoctorCheck {
                            name: "config_features".into(),
                            status: "pass",
                            detail,
                            hint: None,
                        });
                    }
                }
            } else {
                checks.push(DoctorCheck {
                    name: "config".into(),
                    status: "warn",
                    detail: format!(
                        "{} not found (using built-in defaults)",
                        config_path.display()
                    ),
                    hint: Some("Run `chaldea init` to generate uplink.toml.".into()),
                });
            }
            cfg
        }
        Err(err) => {
            checks.push(DoctorCheck {
                name: "config".into(),
                status: "fail",
                detail: format!("cannot load {}: {err}", config_path.display()),
                hint: Some(
                    "Fix syntax or value errors in uplink.toml or re-run `chaldea init --force`."
                        .into(),
                ),
            });
            Config::default()
        }
    };

    // 2. API keys
    match Keys::open(config_dir) {
        Ok(keys) => {
            let count = keys.entries().len();
            if count == 0 {
                checks.push(DoctorCheck {
                    name: "api_keys".into(),
                    status: "warn",
                    detail: "no API keys exist yet".into(),
                    hint: Some("Create one with `chaldea key new aurora`.".into()),
                });
            } else {
                match check_mode_0600(keys.path()) {
                    Some(mode) => {
                        let bad_perm = (mode & 0o077) != 0;
                        checks.push(DoctorCheck {
                            name: "api_keys".into(),
                            status: if bad_perm { "warn" } else { "pass" },
                            detail: format!(
                                "{count} key(s) in {} (mode {:04o})",
                                keys.path().display(),
                                mode
                            ),
                            hint: bad_perm
                                .then(|| format!("Run `chmod 600 {}`.", keys.path().display())),
                        });
                    }
                    None => checks.push(DoctorCheck {
                        name: "api_keys".into(),
                        status: "warn",
                        detail: format!(
                            "{count} key(s) in {} (could not stat permissions)",
                            keys.path().display()
                        ),
                        hint: Some(format!("Run `chmod 600 {}`.", keys.path().display())),
                    }),
                }
            }
        }
        Err(err) => checks.push(DoctorCheck {
            name: "api_keys".into(),
            status: "fail",
            detail: format!("cannot open keys.toml: {err}"),
            hint: None,
        }),
    }

    // 3. TLS cert & key permissions
    if let Some(tls_cfg) = &config.tls {
        let cert_ok = tls_cfg.cert.is_file();
        let key_ok = tls_cfg.key.is_file();
        let key_mode = check_mode_0600(&tls_cfg.key);
        if !cert_ok || !key_ok {
            checks.push(DoctorCheck {
                name: "tls".into(),
                status: "fail",
                detail: format!(
                    "TLS configured but missing file(s): cert={} key={}",
                    cert_ok, key_ok
                ),
                hint: Some("Run `chaldea tls init --san <LAN_IP>`.".into()),
            });
        } else if key_mode.is_none_or(|m| (m & 0o077) != 0) {
            checks.push(DoctorCheck {
                name: "tls".into(),
                status: "warn",
                detail: match key_mode {
                    Some(m) => format!(
                        "TLS key {} has permissive mode {:04o}",
                        tls_cfg.key.display(),
                        m
                    ),
                    None => format!(
                        "TLS key {} permissions could not be verified",
                        tls_cfg.key.display()
                    ),
                },
                hint: Some(format!("Run `chmod 600 {}`.", tls_cfg.key.display())),
            });
        } else {
            checks.push(DoctorCheck {
                name: "tls".into(),
                status: "pass",
                detail: format!(
                    "TLS enabled ({}, key mode {:04o})",
                    tls_cfg.cert.display(),
                    key_mode.unwrap()
                ),
                hint: None,
            });
        }
    } else if !config.listen.starts_with("127.0.0.1:") && !config.listen.starts_with("[::1]:") {
        checks.push(DoctorCheck {
            name: "tls".into(),
            status: "warn",
            detail: format!("listening on {} without native [tls]", config.listen),
            hint: Some(
                "Run `chaldea tls init --san <LAN_IP>` or front with a TLS reverse proxy.".into(),
            ),
        });
    } else {
        checks.push(DoctorCheck {
            name: "tls".into(),
            status: "info",
            detail: "TLS disabled (loopback-only listen)".into(),
            hint: None,
        });
    }

    let disc = discover_environment(config.orbit_config.as_deref(), config.orbit_key.as_deref());

    // 4. Flare binary
    let flare_ver =
        probe_version(&config.flare, "--version").or_else(|| disc.flare_version.clone());
    if let Some(ver) = flare_ver {
        checks.push(DoctorCheck {
            name: "flare".into(),
            status: "pass",
            detail: format!("{} ({ver})", config.flare.display()),
            hint: None,
        });
    } else {
        checks.push(DoctorCheck {
            name: "flare".into(),
            status: "fail",
            detail: format!("cannot execute `{}`", config.flare.display()),
            hint: Some(
                "Install HyperFlare or set `flare = \"/path/to/flare\"` in uplink.toml.".into(),
            ),
        });
    }

    // 5. Orbit config & controller key
    if disc.orbit_config_exists && disc.orbit_key_exists {
        let key_mode = check_mode_0600(&disc.orbit_key).unwrap_or(0);
        let warn_perm = (key_mode & 0o077) != 0;
        checks.push(DoctorCheck {
            name: "orbit".into(),
            status: if warn_perm { "warn" } else { "pass" },
            detail: format!(
                "{} ({} cluster(s), {} paired node(s)); controller.key mode {:04o}",
                disc.orbit_config.display(),
                disc.clusters.len(),
                disc.nodes.len(),
                key_mode
            ),
            hint: warn_perm.then(|| format!("Run `chmod 600 {}`.", disc.orbit_key.display())),
        });
    } else {
        checks.push(DoctorCheck {
            name: "orbit".into(),
            status: "warn",
            detail: format!(
                "orbit.toml={} controller.key={}",
                disc.orbit_config_exists, disc.orbit_key_exists
            ),
            hint: Some("Pair Spark nodes with `flare orbit pair <HOST>...`.".into()),
        });
    }

    // 6. ConnectX-7 RDMA links
    if disc.rdma_links.is_empty() {
        checks.push(DoctorCheck {
            name: "rdma".into(),
            status: "info",
            detail: "no /sys/class/infiniband ports detected on this host".into(),
            hint: None,
        });
    } else {
        let down: Vec<String> = disc
            .rdma_links
            .iter()
            .filter(|l| !l.active)
            .map(|l| format!("{} ({})", l.port, l.state))
            .collect();
        let active: Vec<String> = disc
            .rdma_links
            .iter()
            .filter(|l| l.active)
            .map(|l| format!("{} ({})", l.port, l.rate))
            .collect();
        if down.is_empty() {
            checks.push(DoctorCheck {
                name: "rdma".into(),
                status: "pass",
                detail: format!("all {} port(s) ACTIVE: {}", active.len(), active.join(", ")),
                hint: None,
            });
        } else {
            checks.push(DoctorCheck {
                name: "rdma".into(),
                status: "warn",
                detail: format!(
                    "{} active, {} non-active: {}",
                    active.len(),
                    down.len(),
                    down.join(", ")
                ),
                hint: Some(
                    "Inspect cables and `ethtool`/`ibdev2netdev` before multi-node TP runs.".into(),
                ),
            });
        }
    }

    // 7. Peer SSH reachability
    let orbit_addrs = crate::ssh::load_orbit_addresses(
        config
            .ssh
            .orbit_config
            .as_deref()
            .or(config.orbit_config.as_deref()),
    );
    let peer_nodes: Vec<String> = disc
        .nodes
        .iter()
        .map(|(n, _)| n.clone())
        .filter(|n| !services::is_local_node(n))
        .collect();
    if check_ssh && !peer_nodes.is_empty() {
        let mut reachable = Vec::new();
        let mut unreachable = Vec::new();
        for node in &peer_nodes {
            let candidates = crate::ssh::candidate_targets(node, &config.ssh, &orbit_addrs);
            if candidates.iter().any(|t| test_ssh_target(t)) {
                reachable.push(node.clone());
            } else {
                unreachable.push(node.clone());
            }
        }
        if unreachable.is_empty() {
            checks.push(DoctorCheck {
                name: "ssh_peers".into(),
                status: "pass",
                detail: format!("passwordless SSH OK to {}", reachable.join(", ")),
                hint: None,
            });
        } else {
            checks.push(DoctorCheck {
                name: "ssh_peers".into(),
                status: "warn",
                detail: format!(
                    "{} reachable, {} failed: {}",
                    reachable.len(),
                    unreachable.len(),
                    unreachable.join(", ")
                ),
                hint: Some("Verify `~/.ssh/config` and passwordless keys on peer nodes.".into()),
            });
        }
    }

    // 8. Storage directories (Ignition source models_dir + local NVMe cores_dir)
    let fmt_gib = |bytes: u64| format!("{:.1} GiB", bytes as f64 / (1024.0 * 1024.0 * 1024.0));
    let models_net = crate::catalog::is_network_fs(&config.catalog.models_dir);
    let (_, models_free) = crate::catalog::statvfs_bytes(&config.catalog.models_dir);
    if config.catalog.models_dir.is_dir() {
        let fs_kind = match models_net {
            Some(true) => "network/NFS",
            Some(false) => "local",
            None => "unknown fs",
        };
        let free_str = models_free
            .map(|b| format!(", {} free", fmt_gib(b)))
            .unwrap_or_default();
        checks.push(DoctorCheck {
            name: "models_dir".into(),
            status: "pass",
            detail: format!(
                "{} ({fs_kind}{free_str})",
                config.catalog.models_dir.display()
            ),
            hint: None,
        });
    } else {
        checks.push(DoctorCheck {
            name: "models_dir".into(),
            status: "warn",
            detail: format!("{} does not exist", config.catalog.models_dir.display()),
            hint: Some("Mount your Ignition models directory or set `[catalog].models_dir` in uplink.toml.".into()),
        });
    }

    let cores_dir = config.catalog.effective_cores_dir();
    let cores_net = crate::catalog::is_network_fs(&cores_dir);
    let (_, cores_free) = crate::catalog::statvfs_bytes(&cores_dir);
    let same_as_models = cores_dir == config.catalog.models_dir;
    if cores_net == Some(true) {
        let free_str = cores_free
            .map(|b| format!(", {} free", fmt_gib(b)))
            .unwrap_or_default();
        checks.push(DoctorCheck {
            name: "cores_dir".into(),
            status: "warn",
            detail: format!("{} is on a network filesystem (NFS/SMB{free_str})", cores_dir.display()),
            hint: Some("Set `[catalog].cores_dir` to fast local NVMe so Flare does not stream prepared cores over NFS.".into()),
        });
    } else if same_as_models {
        checks.push(DoctorCheck {
            name: "cores_dir".into(),
            status: "warn",
            detail: format!("{} is the same path as models_dir", cores_dir.display()),
            hint: Some("Point `[catalog].cores_dir` at a dedicated local folder to separate FLARE cores from Ignition checkpoints.".into()),
        });
    } else if cores_dir.is_dir() {
        let free_str = cores_free
            .map(|b| format!(", {} free", fmt_gib(b)))
            .unwrap_or_default();
        checks.push(DoctorCheck {
            name: "cores_dir".into(),
            status: "pass",
            detail: format!("{} (local{free_str})", cores_dir.display()),
            hint: None,
        });
    } else {
        let free_str = cores_free
            .map(|b| format!(" ({} free on parent)", fmt_gib(b)))
            .unwrap_or_default();
        checks.push(DoctorCheck {
            name: "cores_dir".into(),
            status: "info",
            detail: format!(
                "{} will be created on first core download{free_str}",
                cores_dir.display()
            ),
            hint: None,
        });
    }

    // 9. Companion tools & maintenance helpers
    let present: Vec<&str> = [
        disc.astrolabe_path.as_ref().map(|_| "astrolabe"),
        disc.hf_path.as_ref().map(|_| "hf"),
        disc.corona_path.as_ref().map(|_| "corona"),
        disc.docker_path.as_ref().map(|_| "docker"),
        disc.comfy_script.as_ref().map(|_| "comfy"),
        disc.purge_script.as_ref().map(|_| "chaldea-purge-all"),
        disc.spark_update_helper.then_some("chaldea-spark-update"),
        disc.flare_update_helper.then_some("chaldea-flare-update"),
    ]
    .into_iter()
    .flatten()
    .collect();
    checks.push(DoctorCheck {
        name: "tools".into(),
        status: "info",
        detail: if present.is_empty() {
            "no optional companion tools found".into()
        } else {
            format!("detected: {}", present.join(", "))
        },
        hint: None,
    });

    // 10. Registered auxiliary services
    let reg = ServiceRegistry::open(
        config.comfy.as_ref(),
        &config.services,
        state_dir.to_path_buf(),
    );
    let svcs = reg.list_configs();
    checks.push(DoctorCheck {
        name: "services".into(),
        status: "info",
        detail: if svcs.is_empty() {
            "0 auxiliary GPU services registered".into()
        } else {
            let names: Vec<String> = svcs
                .iter()
                .map(|s| {
                    format!(
                        "{} ({}/{})",
                        s.config.id,
                        s.config.driver.as_str(),
                        services::effective_node(&s.config)
                    )
                })
                .collect();
            format!("{} registered: {}", svcs.len(), names.join(", "))
        },
        hint: None,
    });

    // 11. Installed helper script parity against this `chaldea` binary
    let drift = detect_helper_drift();
    if drift.installed_count > 0 {
        if drift.outdated.is_empty() {
            checks.push(DoctorCheck {
                name: "helpers".into(),
                status: "pass",
                detail: format!(
                    "all {} installed helper script(s) match this chaldea binary",
                    drift.installed_count
                ),
                hint: None,
            });
        } else {
            checks.push(DoctorCheck {
                name: "helpers".into(),
                status: "warn",
                detail: format!("outdated helper(s): {}", drift.outdated.join(", ")),
                hint: Some(
                    "Run `chaldea doctor --fix` to sync updated scripts & sudoers across local and peer Sparks."
                        .into(),
                ),
            });
        }
    }

    let ok = !checks.iter().any(|c| c.status == "fail");
    DoctorReport {
        ok,
        host,
        config_dir: config_dir.to_path_buf(),
        state_dir: state_dir.to_path_buf(),
        checks,
    }
}

struct HelperDrift {
    installed_count: usize,
    outdated: Vec<String>,
    purge_installed: bool,
    purge_outdated: bool,
    spark_update_installed: bool,
    spark_update_outdated: bool,
    comfy_installed: bool,
    comfy_outdated: bool,
    flare_update_installed: bool,
    flare_update_outdated: bool,
}

fn file_matches_embedded(path: &Path, expected: &str) -> Option<bool> {
    if !path.is_file() {
        return None;
    }
    let current = fs::read_to_string(path).ok()?;
    Some(current == expected)
}

fn detect_helper_drift() -> HelperDrift {
    let home = home_dir();
    let local_bin = home.join(".local/bin");
    let mut d = HelperDrift {
        installed_count: 0,
        outdated: Vec::new(),
        purge_installed: false,
        purge_outdated: false,
        spark_update_installed: false,
        spark_update_outdated: false,
        comfy_installed: false,
        comfy_outdated: false,
        flare_update_installed: false,
        flare_update_outdated: false,
    };

    // Cache-purge helpers
    let drop_caches = file_matches_embedded(
        Path::new("/usr/local/sbin/chaldea-drop-caches"),
        DROP_CACHES_SCRIPT,
    );
    let purge_all = file_matches_embedded(&local_bin.join("chaldea-purge-all"), PURGE_ALL_SCRIPT);
    let purge_cli = file_matches_embedded(&local_bin.join("purge"), PURGE_CLI_SCRIPT);
    if drop_caches.is_some() || purge_all.is_some() {
        d.purge_installed = true;
        d.installed_count += 1;
        let drop_ok = drop_caches.unwrap_or(false);
        let all_ok = purge_all.unwrap_or(false);
        let cli_ok = purge_cli.unwrap_or(true);
        if !(drop_ok && all_ok && cli_ok) {
            d.purge_outdated = true;
            d.outdated
                .push("chaldea-drop-caches / chaldea-purge-all".into());
        }
    }

    // Spark OS/firmware update helper + sudoers `check` capability
    let spark_upd = file_matches_embedded(
        Path::new("/usr/local/bin/chaldea-spark-update"),
        SPARK_UPDATE_SCRIPT,
    );
    if let Some(script_ok) = spark_upd {
        d.spark_update_installed = true;
        d.installed_count += 1;
        let check_sudo_ok = Command::new("sudo")
            .args(["-n", "/usr/local/bin/chaldea-spark-update", "check"])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .is_ok_and(|s| s.success());
        if !script_ok || !check_sudo_ok {
            d.spark_update_outdated = true;
            if !script_ok {
                d.outdated.push("chaldea-spark-update".into());
            } else {
                d.outdated
                    .push("chaldea-spark-update (sudoers missing `check`)".into());
            }
        }
    }

    // ComfyUI manager CLI
    if let Some(comfy_ok) = file_matches_embedded(&local_bin.join("comfy"), COMFY_CLI_SCRIPT) {
        d.comfy_installed = true;
        d.installed_count += 1;
        if !comfy_ok {
            d.comfy_outdated = true;
            d.outdated.push("comfy".into());
        }
    }

    // Fleet HyperFlare update helper (no sudo required)
    if let Some(fu_ok) =
        file_matches_embedded(&local_bin.join("chaldea-flare-update"), FLARE_UPDATE_SCRIPT)
    {
        d.flare_update_installed = true;
        d.installed_count += 1;
        if !fu_ok {
            d.flare_update_outdated = true;
            d.outdated.push("chaldea-flare-update".into());
        }
    }

    d
}

fn sync_flare_update_peers(peers: &[String], orbit_nodes: &[(String, String)]) {
    let local_helper = home_dir().join(".local/bin/chaldea-flare-update");
    if let Err(e) = write_executable(&local_helper, FLARE_UPDATE_SCRIPT) {
        eprintln!(
            "  Warning: failed to install {}: {e}",
            local_helper.display()
        );
    } else {
        println!("  Installed {} locally.", local_helper.display());
    }
    let b64 = encode_base64(FLARE_UPDATE_SCRIPT.as_bytes());
    let script = format!(
        "set -euo pipefail; \
         mkdir -p \"$HOME/.local/bin\"; \
         printf '%s' {b64} | base64 -d > \"$HOME/.local/bin/chaldea-flare-update.tmp\" && \
         chmod 755 \"$HOME/.local/bin/chaldea-flare-update.tmp\" && \
         mv \"$HOME/.local/bin/chaldea-flare-update.tmp\" \"$HOME/.local/bin/chaldea-flare-update\"",
        b64 = shell_single_quote(&b64)
    );
    for peer in peers {
        let mut ok = false;
        for target in peer_ssh_candidates(peer, orbit_nodes) {
            let out = Command::new("ssh")
                .args([
                    "-o",
                    "BatchMode=yes",
                    "-o",
                    "ConnectTimeout=5",
                    "--",
                    &target,
                    "bash",
                    "-c",
                    &script,
                ])
                .stdin(Stdio::null())
                .output();
            if let Ok(o) = out
                && o.status.success()
            {
                println!("  Installed ~/.local/bin/chaldea-flare-update on peer '{peer}'.");
                ok = true;
                break;
            }
        }
        if !ok {
            eprintln!("  Warning: could not install chaldea-flare-update on peer '{peer}'.");
        }
    }
}

fn sync_comfy_cli_peers(peers: &[String], orbit_nodes: &[(String, String)]) {
    let local_comfy = home_dir().join(".local/bin/comfy");
    if let Err(e) = write_executable(&local_comfy, COMFY_CLI_SCRIPT) {
        eprintln!("  Warning: failed to update {}: {e}", local_comfy.display());
    } else {
        println!("  Updated {} locally.", local_comfy.display());
    }
    let b64 = encode_base64(COMFY_CLI_SCRIPT.as_bytes());
    let script = format!(
        "set -euo pipefail; \
         if [ -f \"$HOME/.local/bin/comfy\" ]; then \
           printf '%s' {b64} | base64 -d > \"$HOME/.local/bin/comfy.tmp\" && \
           chmod 755 \"$HOME/.local/bin/comfy.tmp\" && \
           mv \"$HOME/.local/bin/comfy.tmp\" \"$HOME/.local/bin/comfy\" && \
           echo updated; \
         else \
           echo skipped; \
         fi",
        b64 = shell_single_quote(&b64)
    );
    for peer in peers {
        let mut ok = false;
        for target in peer_ssh_candidates(peer, orbit_nodes) {
            let out = Command::new("ssh")
                .args([
                    "-o",
                    "BatchMode=yes",
                    "-o",
                    "ConnectTimeout=5",
                    "--",
                    &target,
                    "bash",
                    "-c",
                    &script,
                ])
                .stdin(Stdio::null())
                .output();
            if let Ok(o) = out
                && o.status.success()
            {
                let msg = String::from_utf8_lossy(&o.stdout).trim().to_owned();
                if msg == "updated" {
                    println!("  Updated ~/.local/bin/comfy on peer '{peer}'.");
                }
                ok = true;
                break;
            }
        }
        if !ok {
            eprintln!("  Warning: could not check/update comfy CLI on peer '{peer}'.");
        }
    }
}

fn run_doctor_fix(config_dir: &Path) -> Result<(), Failure> {
    let cfg = Config::load(config_dir).unwrap_or_default();
    let disc = discover_environment(cfg.orbit_config.as_deref(), cfg.orbit_key.as_deref());
    let drift = detect_helper_drift();
    let peers: Vec<String> = disc
        .nodes
        .iter()
        .map(|(n, _)| n.clone())
        .filter(|n| !services::is_local_node(n))
        .collect();
    let interactive = io::stdin().is_terminal() && io::stdout().is_terminal();

    let mut choices: Vec<(&str, String, String, bool)> = Vec::new();
    choices.push((
        "purge",
        "Cache-purge helpers".into(),
        if drift.purge_outdated {
            "chaldea-drop-caches + chaldea-purge-all + sudoers (OUTDATED)".into()
        } else if drift.purge_installed {
            "chaldea-drop-caches + chaldea-purge-all + sudoers (installed)".into()
        } else {
            "chaldea-drop-caches + chaldea-purge-all + sudoers (not installed)".into()
        },
        drift.purge_outdated || (drift.purge_installed && drift.outdated.is_empty()),
    ));
    choices.push((
        "spark-update",
        "Spark update helper".into(),
        if drift.spark_update_outdated {
            "chaldea-spark-update (with `check`) + sudoers (OUTDATED)".into()
        } else if drift.spark_update_installed {
            "chaldea-spark-update (with `check`) + sudoers (installed)".into()
        } else {
            "chaldea-spark-update (with `check`) + sudoers (not installed)".into()
        },
        drift.spark_update_outdated || (drift.spark_update_installed && drift.outdated.is_empty()),
    ));
    choices.push((
        "flare-update",
        "Fleet HyperFlare update helper".into(),
        if drift.flare_update_outdated {
            "~/.local/bin/chaldea-flare-update on local + peers (OUTDATED)".into()
        } else if drift.flare_update_installed {
            "~/.local/bin/chaldea-flare-update on local + peers (installed)".into()
        } else {
            "~/.local/bin/chaldea-flare-update on local + peers (not installed, no sudo)".into()
        },
        drift.flare_update_outdated || (drift.flare_update_installed && drift.outdated.is_empty()),
    ));
    if drift.comfy_installed {
        choices.push((
            "comfy",
            "ComfyUI CLI (`comfy`)".into(),
            if drift.comfy_outdated {
                "~/.local/bin/comfy on local + peers (OUTDATED)".into()
            } else {
                "~/.local/bin/comfy on local + peers (installed)".into()
            },
            drift.comfy_outdated,
        ));
    }

    let selected_ids: Vec<&str> = if interactive {
        let items: Vec<(String, String, bool)> = choices
            .iter()
            .map(|(_, label, desc, checked)| (label.clone(), desc.clone(), *checked))
            .collect();
        let picked = crate::prompt::prompt_checkboxes(
            "Select helper scripts to sync across local and peer Sparks:",
            &items,
        )?;
        picked.into_iter().map(|i| choices[i].0).collect()
    } else {
        choices
            .iter()
            .filter(|(_, _, _, checked)| *checked)
            .map(|(id, _, _, _)| *id)
            .collect()
    };

    if selected_ids.is_empty() {
        println!("No helpers selected.");
        return Ok(());
    }

    let want_purge = selected_ids.contains(&"purge");
    let want_spark_update = selected_ids.contains(&"spark-update");
    let want_flare_update = selected_ids.contains(&"flare-update");
    let want_comfy = selected_ids.contains(&"comfy");

    if want_purge || want_spark_update {
        let _ = install_root_helpers_batch(
            want_purge,
            want_spark_update,
            &peers,
            &disc.nodes,
            interactive,
        )?;
    }
    if want_flare_update {
        sync_flare_update_peers(&peers, &disc.nodes);
    }
    if want_comfy {
        sync_comfy_cli_peers(&peers, &disc.nodes);
    }
    if want_spark_update {
        let out = Command::new("sudo")
            .args(["-n", "/usr/local/bin/chaldea-spark-update", "check"])
            .output();
        if let Ok(o) = out
            && o.status.success()
        {
            println!(
                "  Verified local check: {}",
                String::from_utf8_lossy(&o.stdout).trim()
            );
        }
    }
    println!();
    Ok(())
}

#[derive(Clone, Debug, Default)]
pub struct UninstallOptions {
    pub purge_config: bool,
    pub yes: bool,
}

fn stop_running_uplink(state_dir: &Path) -> bool {
    let pid_path = state_dir.join("uplink.pid");
    let Ok(text) = fs::read_to_string(&pid_path) else {
        return false;
    };
    let Ok(pid) = text.trim().parse::<i32>() else {
        return false;
    };
    if pid <= 0 || pid == std::process::id() as i32 {
        return false;
    }
    let Ok(comm) = fs::read_to_string(format!("/proc/{pid}/comm")) else {
        return false;
    };
    if comm.trim() != "chaldea" {
        return false;
    }
    // SAFETY: sends SIGTERM only to the verified `chaldea` PID recorded in `uplink.pid`.
    if unsafe { libc::kill(pid, libc::SIGTERM) } == 0 {
        for _ in 0..30 {
            if fs::read_to_string(format!("/proc/{pid}/comm"))
                .map(|s| s.trim() != "chaldea")
                .unwrap_or(true)
            {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(100));
        }
        return true;
    }
    false
}

/// Stop Uplink, disable/remove the user systemd unit (if installed), remove runtime state,
/// and optionally purge `<config_dir>` when `purge_config` is set. Never touches Orbit config,
/// `/mnt/models`, or Docker containers.
pub fn run_uninstall(
    config_dir: &Path,
    state_dir: &Path,
    opts: UninstallOptions,
) -> Result<(), Failure> {
    if !opts.yes && !io::stdin().is_terminal() {
        return Err("non-interactive uninstall requires --yes".into());
    }
    let interactive = !opts.yes && io::stdin().is_terminal();
    let unit_path = home_dir().join(".config/systemd/user/chaldea-uplink.service");

    println!("Chaldea Uplink Uninstall");
    println!("------------------------");
    println!("  Will stop any running Uplink process");
    if unit_path.is_file() {
        println!("  Will disable & remove {}", unit_path.display());
    }
    if state_dir.exists() {
        println!("  Will remove state directory: {}", state_dir.display());
    }
    println!("  Will NOT touch ~/.config/flare/orbit.toml, models directories, or containers.");

    let mut purge_config = opts.purge_config;
    if config_dir.exists() {
        if interactive && !purge_config {
            println!();
            purge_config = prompt_yes_no(
                &format!(
                    "Also purge config directory {} (uplink.toml, keys.toml, tls/)?",
                    config_dir.display()
                ),
                false,
            )?;
        }
        if purge_config {
            println!(
                "  Will PURGE config directory: {} (uplink.toml, keys.toml, tls/)",
                config_dir.display()
            );
        } else {
            println!("  Will KEEP config directory:  {}", config_dir.display());
        }
    }

    if interactive && !prompt_yes_no("Proceed with uninstall?", false)? {
        println!("Aborted.");
        return Ok(());
    }

    if unit_path.is_file() {
        let _ = Command::new("systemctl")
            .args(["--user", "disable", "--now", "chaldea-uplink.service"])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
        let _ = fs::remove_file(&unit_path);
        let _ = Command::new("systemctl")
            .args(["--user", "daemon-reload"])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
        println!("Removed systemd unit {}", unit_path.display());
    }

    if stop_running_uplink(state_dir) {
        println!("Stopped running Uplink daemon.");
    }

    if state_dir.exists() {
        fs::remove_dir_all(state_dir)?;
        println!("Removed state directory {}", state_dir.display());
    }

    if purge_config && config_dir.exists() {
        fs::remove_dir_all(config_dir)?;
        println!("Purged config directory {}", config_dir.display());
    }

    println!("\nOptional manual cleanup (if you installed them):");
    if let Ok(exe) = std::env::current_exe() {
        println!("  Remove binary:       rm -f {}", exe.display());
    }
    if Path::new("/usr/local/sbin/chaldea-drop-caches").exists()
        || Path::new("/etc/sudoers.d/chaldea-drop-caches").exists()
    {
        println!(
            "  Remove purge helper: sudo rm -f /usr/local/sbin/chaldea-drop-caches /etc/sudoers.d/chaldea-drop-caches"
        );
    }
    if Path::new("/usr/local/bin/chaldea-spark-update").exists()
        || Path::new("/etc/sudoers.d/chaldea-spark-update").exists()
    {
        println!(
            "  Remove update tool:  sudo rm -f /usr/local/bin/chaldea-spark-update /etc/sudoers.d/chaldea-spark-update"
        );
    }
    Ok(())
}

pub fn run_doctor(
    config_dir: &Path,
    state_dir: &Path,
    as_json: bool,
    fix: bool,
) -> Result<bool, Failure> {
    if fix {
        run_doctor_fix(config_dir)?;
    }
    let report = collect_doctor_report(config_dir, state_dir, true);
    if as_json {
        println!("{}", serde_json::to_string_pretty(&report)?);
        return Ok(report.ok);
    }
    println!("Chaldea Doctor ({})", report.host);
    println!("Config: {}", report.config_dir.display());
    println!("State:  {}\n", report.state_dir.display());
    for check in &report.checks {
        let tag = match check.status {
            "pass" => "[PASS]",
            "warn" => "[WARN]",
            "fail" => "[FAIL]",
            _ => "[INFO]",
        };
        println!("  {tag} {:<12} {}", check.name, check.detail);
        if let Some(hint) = &check.hint {
            println!("                   -> {hint}");
        }
    }
    println!(
        "\nResult: {}",
        if report.ok {
            "OK (no failing checks)"
        } else {
            "FAILED (fix [FAIL] items above)"
        }
    );
    Ok(report.ok)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn renders_valid_uplink_toml_and_runs_noninteractive_init_and_doctor() {
        let dir = std::env::temp_dir().join(format!("chaldea-init-test-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let cfg_dir = dir.join("config");
        let state_dir = dir.join("state");
        let models_dir = dir.join("models");
        let cores_dir = dir.join("flare-cores");
        fs::create_dir_all(&models_dir).unwrap();
        fs::create_dir_all(&cores_dir).unwrap();

        // 1. Rendered TOML parses cleanly under strict validation with zero warnings.
        let rendered = render_uplink_toml(&RenderedConfigParams {
            flare: "/usr/local/bin/flare".into(),
            cluster: Some("sparks".into()),
            listen: "0.0.0.0:7575".into(),
            public_host: Some("192.0.2.10".into()),
            pre_start: vec!["/usr/local/bin/chaldea-purge-all".into()],
            ssh_enabled: true,
            topology_kind: TopologyKind::Ring,
            topology_nodes: vec![
                "spark-0".into(),
                "spark-1".into(),
                "spark-2".into(),
                "spark-3".into(),
            ],
            models_dir: models_dir.clone(),
            cores_dir: Some(cores_dir.clone()),
            shared_models_mount: Some(models_dir.clone()),
            tls_cert: Some(cfg_dir.join("tls/cert.pem")),
            tls_key: Some(cfg_dir.join("tls/key.pem")),
            astrolabe: Some("astrolabe".into()),
            hf: Some("hf".into()),
            notify_url: Some("https://ntfy.sh/example-chaldea".into()),
            comfy: Some(RenderedComfyParams {
                url: "http://127.0.0.1:7676".into(),
                public_url: Some("http://192.0.2.10:7676".into()),
                start: vec!["/home/operator/.local/bin/comfy".into(), "start".into()],
                stop: vec![
                    "/home/operator/.local/bin/comfy".into(),
                    "-y".into(),
                    "stop".into(),
                ],
                log: PathBuf::from("/home/operator/ComfyUI/comfyui.log"),
                pid_file: PathBuf::from("/home/operator/ComfyUI/comfyui.pid"),
            }),
            services: vec![RenderedServiceParams {
                id: "comfy-spark-1".into(),
                name: "ComfyUI (spark-1)".into(),
                kind: "comfy".into(),
                category: "media".into(),
                driver: "command".into(),
                node: "spark-1".into(),
                url: "http://198.51.100.12:7676".into(),
                start: vec!["/home/operator/.local/bin/comfy".into(), "start".into()],
                stop: vec![
                    "/home/operator/.local/bin/comfy".into(),
                    "-y".into(),
                    "stop".into(),
                ],
                log: PathBuf::from("/home/operator/ComfyUI/comfyui.log"),
                pid_file: PathBuf::from("/home/operator/ComfyUI/comfyui.pid"),
                warn_on_flare_overlap: true,
            }],
        });
        fs::create_dir_all(&cfg_dir).unwrap();
        fs::write(cfg_dir.join("uplink.toml"), &rendered).unwrap();
        let parsed = Config::load_strict(&cfg_dir).unwrap();
        assert_eq!(
            parsed.schema_version,
            Some(crate::config::CURRENT_SCHEMA_VERSION)
        );
        assert_eq!(parsed.cluster.as_deref(), Some("sparks"));
        assert_eq!(parsed.topology.kind, TopologyKind::Ring);
        assert_eq!(parsed.topology.nodes.len(), 4);
        assert_eq!(
            parsed.topology.shared_models_mount,
            Some(models_dir.clone())
        );
        assert_eq!(parsed.catalog.cores_dir, Some(cores_dir.clone()));
        assert!(parsed.ssh.enabled);
        assert!(parsed.tls.is_some());
        assert_eq!(
            parsed.notify.ntfy_url.as_deref(),
            Some("https://ntfy.sh/example-chaldea")
        );
        assert_eq!(parsed.comfy.as_ref().unwrap().url, "http://127.0.0.1:7676");
        assert_eq!(parsed.services.len(), 1);
        assert_eq!(parsed.services[0].id, "comfy-spark-1");
        assert!(parsed.services[0].warn_on_flare_overlap);

        // Verify node selector, Orbit host extractor, sudoers generator & base64 encoder.
        let all_nodes = vec![
            "spark-0".into(),
            "spark-1".into(),
            "spark-2".into(),
            "spark-3".into(),
        ];
        assert_eq!(
            parse_node_selection("all", &all_nodes, "spark-0"),
            all_nodes
        );
        assert_eq!(
            parse_node_selection("spark-0, spark-2 spark-0", &all_nodes, "spark-0"),
            vec!["spark-0", "spark-2"]
        );
        assert_eq!(
            orbit_host_for_node(
                &[("spark-1".into(), "198.51.100.12:7770".into())],
                "spark-1"
            ),
            "198.51.100.12"
        );
        assert!(
            render_drop_caches_sudoers("operator")
                .unwrap()
                .contains("NOPASSWD: /usr/local/sbin/chaldea-drop-caches")
        );
        let sudoers = render_spark_update_sudoers("operator").unwrap();
        assert!(sudoers.contains("/usr/local/bin/chaldea-spark-update reboot"));
        assert!(sudoers.contains("/usr/local/bin/chaldea-spark-update shutdown"));
        assert!(render_drop_caches_sudoers("bad user; rm -rf /").is_err());
        assert_eq!(encode_base64(b"hello"), "aGVsbG8=");
        assert_eq!(encode_base64(b"hi"), "aGk=");

        // 2. Non-interactive `chaldea init --yes --force --tls` writes config, key, and TLS certs.
        run_init(
            &cfg_dir,
            InitOptions {
                yes: true,
                force: true,
                tls: true,
                install_systemd: false,
                install_purge: false,
                install_spark_update: false,
                install_comfy: false,
                comfy_nodes: None,
                notify_url: None,
                listen: Some("0.0.0.0:7575".into()),
                cluster: Some("ring".into()),
                topology: Some("ring".into()),
                models_dir: Some(models_dir.clone()),
                cores_dir: Some(cores_dir.clone()),
                public_host: Some("192.0.2.10".into()),
            },
        )
        .unwrap();
        assert!(cfg_dir.join("uplink.toml").is_file());
        assert!(cfg_dir.join("keys.toml").is_file());
        assert!(cfg_dir.join("tls/ca.pem").is_file());
        assert!(cfg_dir.join("tls/cert.pem").is_file());
        assert!(cfg_dir.join("tls/key.pem").is_file());

        // 3. `collect_doctor_report` validates config, keys, TLS, and models_dir cleanly.
        let report = collect_doctor_report(&cfg_dir, &state_dir, false);
        assert_eq!(
            report
                .checks
                .iter()
                .find(|c| c.name == "config")
                .unwrap()
                .status,
            "pass"
        );
        assert_eq!(
            report
                .checks
                .iter()
                .find(|c| c.name == "api_keys")
                .unwrap()
                .status,
            "pass"
        );
        assert_eq!(
            report
                .checks
                .iter()
                .find(|c| c.name == "tls")
                .unwrap()
                .status,
            "pass"
        );
        assert_eq!(
            report
                .checks
                .iter()
                .find(|c| c.name == "models_dir")
                .unwrap()
                .status,
            "pass"
        );
        assert_eq!(
            report
                .checks
                .iter()
                .find(|c| c.name == "cores_dir")
                .unwrap()
                .status,
            "pass"
        );

        // 3b. Unknown fields or newer schema_version surface as a doctor `warn` (not `fail`).
        let mut with_unknown = fs::read_to_string(cfg_dir.join("uplink.toml")).unwrap();
        with_unknown.push_str("\n[future_section]\nenabled = true\n");
        fs::write(cfg_dir.join("uplink.toml"), with_unknown).unwrap();
        let warn_report = collect_doctor_report(&cfg_dir, &state_dir, false);
        let cfg_check = warn_report
            .checks
            .iter()
            .find(|c| c.name == "config")
            .unwrap();
        assert_eq!(cfg_check.status, "warn");
        assert!(cfg_check.detail.contains("future_section"));

        // 4. Uninstall without `--purge-config` removes state_dir while preserving config_dir;
        //    with `--purge-config`, removes config_dir too.
        fs::create_dir_all(&state_dir).unwrap();
        fs::write(state_dir.join("audit.jsonl"), "{}\n").unwrap();
        run_uninstall(
            &cfg_dir,
            &state_dir,
            UninstallOptions {
                purge_config: false,
                yes: true,
            },
        )
        .unwrap();
        assert!(!state_dir.exists());
        assert!(cfg_dir.join("uplink.toml").is_file());

        run_uninstall(
            &cfg_dir,
            &state_dir,
            UninstallOptions {
                purge_config: true,
                yes: true,
            },
        )
        .unwrap();
        assert!(!cfg_dir.exists());

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn init_auto_upgrades_existing_config_preserving_secrets_and_doctor_reports_unset_features() {
        let dir = std::env::temp_dir().join(format!("chaldea-init-upgrade-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let cfg_dir = dir.join("config");
        let state_dir = dir.join("state");
        fs::create_dir_all(&cfg_dir).unwrap();

        // 1. Legacy uplink.toml missing `schema_version` and optional sections, but containing
        //    secrets (`[openai].api_keys`, `[[gateway_hook]].token`) and an unknown `[future_section]`.
        let legacy = r#"
listen = "127.0.0.1:7575"
cluster = "sparks"

[openai]
enabled = true
listen = "127.0.0.1:7979"
api_keys = ["sk-keep-me-secret"]

[[gateway_hook]]
name = "bifrost"
url = "http://127.0.0.1:8080/refresh"
token = "gw-secret-token"

[future_section]
keep_unknown = true
"#;
        let cfg_path = cfg_dir.join("uplink.toml");
        fs::write(&cfg_path, legacy).unwrap();
        fs::set_permissions(&cfg_path, fs::Permissions::from_mode(0o600)).unwrap();

        // Doctor reports `config_features` as `info` (never failing) listing missing schema_version & unset blocks.
        let before_doc = collect_doctor_report(&cfg_dir, &state_dir, false);
        let feat_chk = before_doc
            .checks
            .iter()
            .find(|c| c.name == "config_features")
            .expect("config_features doctor check missing");
        assert_eq!(feat_chk.status, "info");
        assert!(feat_chk.detail.contains("schema_version"));
        assert!(feat_chk.detail.contains("[quiet_hours]"));
        assert!(feat_chk.detail.contains("[retention]"));

        // 2. Running `chaldea init --yes` WITHOUT `--force` auto-detects the existing file,
        //    upgrades it non-destructively (bumping schema_version + applying unset --notify-url & --topology),
        //    and preserves every existing setting, secret, and `[future_section]`.
        run_init(
            &cfg_dir,
            InitOptions {
                yes: true,
                force: false,
                tls: false,
                notify_url: Some("https://ntfy.sh/chaldea-upgrade-test".into()),
                topology: Some("ring".into()),
                ..InitOptions::default()
            },
        )
        .unwrap();

        let upgraded_text = fs::read_to_string(&cfg_path).unwrap();
        assert!(
            upgraded_text.contains("schema_version = 1"),
            "{upgraded_text}"
        );
        assert!(
            upgraded_text.contains("sk-keep-me-secret"),
            "{upgraded_text}"
        );
        assert!(upgraded_text.contains("gw-secret-token"), "{upgraded_text}");
        assert!(
            upgraded_text.contains("keep_unknown = true"),
            "{upgraded_text}"
        );
        assert!(
            upgraded_text.contains("https://ntfy.sh/chaldea-upgrade-test"),
            "{upgraded_text}"
        );

        let parsed = Config::load_with_report(&cfg_dir).unwrap().config;
        assert_eq!(
            parsed.schema_version,
            Some(crate::config::CURRENT_SCHEMA_VERSION)
        );
        assert_eq!(parsed.listen, "127.0.0.1:7575");
        assert_eq!(parsed.cluster.as_deref(), Some("sparks"));
        assert_eq!(parsed.topology.kind, TopologyKind::Ring);
        assert_eq!(parsed.openai.api_keys, vec!["sk-keep-me-secret"]);
        assert_eq!(
            parsed.notify.ntfy_url.as_deref(),
            Some("https://ntfy.sh/chaldea-upgrade-test")
        );

        // Both uplink.toml and uplink.toml.bak must remain mode 0600 because secrets exist.
        assert_eq!(check_mode_0600(&cfg_path), Some(0o600));
        assert_eq!(
            check_mode_0600(&cfg_dir.join("uplink.toml.bak")),
            Some(0o600)
        );

        // 3. Re-running `init --yes --notify-url https://other` must NOT overwrite the already-set `[notify]`.
        run_init(
            &cfg_dir,
            InitOptions {
                yes: true,
                force: false,
                notify_url: Some("https://ntfy.sh/should-not-clobber".into()),
                ..InitOptions::default()
            },
        )
        .unwrap();
        let after_second = Config::load_with_report(&cfg_dir).unwrap().config;
        assert_eq!(
            after_second.notify.ntfy_url.as_deref(),
            Some("https://ntfy.sh/chaldea-upgrade-test")
        );

        // 4. Unsupported fresh-setup/installer flags are rejected explicitly (not silently ignored)
        //    before any file or TLS side effects occur.
        let before_err_text = fs::read_to_string(&cfg_path).unwrap();
        let err = run_init(
            &cfg_dir,
            InitOptions {
                yes: true,
                force: false,
                listen: Some("0.0.0.0:9999".into()),
                install_purge: true,
                ..InitOptions::default()
            },
        )
        .unwrap_err();
        assert!(err.to_string().contains("--listen"), "{err}");
        assert!(err.to_string().contains("--install-purge"), "{err}");
        assert_eq!(fs::read_to_string(&cfg_path).unwrap(), before_err_text);

        // 4b. Non-destructive upgrade with `--tls` refuses to overwrite pre-existing cert files.
        fs::create_dir_all(cfg_dir.join("tls")).unwrap();
        fs::write(cfg_dir.join("tls/cert.pem"), "existing-cert").unwrap();
        fs::write(cfg_dir.join("tls/key.pem"), "existing-key").unwrap();
        let tls_err = run_init(
            &cfg_dir,
            InitOptions {
                yes: true,
                force: false,
                tls: true,
                ..InitOptions::default()
            },
        )
        .unwrap_err();
        assert!(
            tls_err.to_string().contains("already exist"),
            "unexpected tls error: {tls_err}"
        );
        assert_eq!(
            fs::read_to_string(cfg_dir.join("tls/cert.pem")).unwrap(),
            "existing-cert"
        );

        // 5. Future `schema_version = 99` is NEVER downgraded by `inspect_config_upgrade`,
        //    and doctor reports "newer than supported" rather than claiming "current".
        let future_tbl: toml::Table =
            toml::from_str("schema_version = 99\nlisten = \"127.0.0.1:7575\"\n").unwrap();
        let future_rep = inspect_config_upgrade(&future_tbl);
        assert_eq!(future_rep.existing_schema_version, Some(99));
        assert!(!future_rep.needs_schema_bump);

        let complete_future = r#"
schema_version = 99
listen = "127.0.0.1:7575"
[topology]
kind = "ring"
[tls]
cert = "/tmp/cert.pem"
key = "/tmp/key.pem"
[notify]
ntfy_url = "https://ntfy.sh/test"
[openai]
enabled = false
[quiet_hours]
enabled = false
[ups]
enabled = false
[flare_update]
enabled = false
[retention]
audit_keep_files = 3
"#;
        fs::write(&cfg_path, complete_future).unwrap();
        let future_doc = collect_doctor_report(&cfg_dir, &state_dir, false);
        let future_chk = future_doc
            .checks
            .iter()
            .find(|c| c.name == "config_features")
            .unwrap();
        assert_eq!(future_chk.status, "pass");
        assert!(
            future_chk.detail.contains("newer than supported"),
            "{}",
            future_chk.detail
        );
        assert!(!future_chk.detail.contains("current"));

        // 6. When all optional blocks are present and schema_version is current, doctor reports `pass`.
        let complete = r#"
schema_version = 1
listen = "127.0.0.1:7575"
[topology]
kind = "ring"
[tls]
cert = "/tmp/cert.pem"
key = "/tmp/key.pem"
[notify]
ntfy_url = "https://ntfy.sh/test"
[openai]
enabled = false
[quiet_hours]
enabled = false
[ups]
enabled = false
[flare_update]
enabled = false
[retention]
audit_keep_files = 3
"#;
        fs::write(&cfg_path, complete).unwrap();
        let full_doc = collect_doctor_report(&cfg_dir, &state_dir, false);
        let full_chk = full_doc
            .checks
            .iter()
            .find(|c| c.name == "config_features")
            .unwrap();
        assert_eq!(full_chk.status, "pass");

        let _ = fs::remove_dir_all(&dir);
    }
}
