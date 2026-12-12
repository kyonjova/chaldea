use super::*;

#[derive(Clone, Debug, Default, Deserialize)]
pub(super) struct OrbitSummaryFile {
    #[serde(default)]
    node: Vec<OrbitNodeSummary>,
    #[serde(default)]
    cluster: BTreeMap<String, OrbitClusterSummary>,
}

#[derive(Clone, Debug, Deserialize)]
pub(super) struct OrbitNodeSummary {
    name: String,
    #[serde(default)]
    address: String,
}

#[derive(Clone, Debug, Deserialize)]
pub(super) struct OrbitClusterSummary {
    #[serde(default)]
    nodes: Vec<String>,
}

#[derive(Clone, Debug)]
pub(super) struct EnvironmentDiscovery {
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

pub(super) fn find_executable(name: &str) -> Option<PathBuf> {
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

pub(super) fn probe_version(program: &Path, arg: &str) -> Option<String> {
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

pub(super) struct OrbitDiscovery {
    clusters: BTreeMap<String, Vec<String>>,
    nodes: Vec<(String, String)>,
}

pub(super) fn parse_orbit_summary(path: &Path) -> OrbitDiscovery {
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

pub(super) fn discover_environment(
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
pub(super) struct RenderedComfyParams {
    pub url: String,
    pub public_url: Option<String>,
    pub start: Vec<String>,
    pub stop: Vec<String>,
    pub log: PathBuf,
    pub pid_file: PathBuf,
}

#[derive(Clone, Debug)]
pub(super) struct RenderedServiceParams {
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
pub(super) struct RenderedConfigParams {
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

pub(super) fn toml_quote(s: &str) -> String {
    serde_json::to_string(s).unwrap_or_else(|_| format!("\"{s}\""))
}

/// Render a clean, commented `uplink.toml` guaranteed to parse cleanly with `Config::load`.
pub(super) fn render_uplink_toml(p: &RenderedConfigParams) -> String {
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
