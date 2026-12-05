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
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

use serde::{Deserialize, Serialize};

use crate::Failure;
use crate::config::{Config, TopologyKind};
use crate::keys::Keys;
use crate::services::{self, ServiceRegistry};
use crate::sys::{self, RdmaLink};
use crate::tls;

#[derive(Clone, Debug, Default)]
pub struct InitOptions {
    pub yes: bool,
    pub force: bool,
    pub tls: bool,
    pub install_systemd: bool,
    pub listen: Option<String>,
    pub cluster: Option<String>,
    pub topology: Option<String>,
    pub models_dir: Option<PathBuf>,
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
    None
}

fn probe_version(program: &Path, arg: &str) -> Option<String> {
    let out = Command::new(program)
        .arg(arg)
        .stdin(Stdio::null())
        .output()
        .ok()?;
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
    let flare_version = flare_path.as_deref().and_then(|p| probe_version(p, "--version"));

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
        rdma_links: sys::read_rdma_links(),
    }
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
    pub shared_models_mount: Option<PathBuf>,
    pub tls_cert: Option<PathBuf>,
    pub tls_key: Option<PathBuf>,
    pub astrolabe: Option<String>,
    pub hf: Option<String>,
}

fn toml_quote(s: &str) -> String {
    serde_json::to_string(s).unwrap_or_else(|_| format!("\"{s}\""))
}

/// Render a clean, commented `uplink.toml` guaranteed to parse cleanly with `Config::load`.
pub fn render_uplink_toml(p: &RenderedConfigParams) -> String {
    let mut out = String::new();
    out.push_str("# Chaldea Uplink configuration (generated by `chaldea init`).\n");
    out.push_str("# All fields are optional; restart Uplink after editing.\n\n");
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
        out.push_str(&format!("cert = {}\n", toml_quote(&cert.display().to_string())));
        out.push_str(&format!("key = {}\n", toml_quote(&key.display().to_string())));
    }

    out.push_str("\n[topology]\n");
    out.push_str(&format!("kind = {}\n", toml_quote(p.topology_kind.as_str())));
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
    out.push_str(&format!(
        "models_dir = {}\n",
        toml_quote(&p.models_dir.display().to_string())
    ));
    if let Some(hf) = &p.hf {
        out.push_str(&format!("hf_program = {}\n", toml_quote(hf)));
    }

    if let Some(astro) = &p.astrolabe {
        out.push_str("\n[astrolabe]\n");
        out.push_str(&format!("program = {}\n", toml_quote(astro)));
    }

    out.push_str("\n# Optional: add `[notify]`, `[comfy]`, `[[service]]`, or `[[tools]]` blocks below.\n");
    out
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
    Ok(unit_path)
}

/// Run the interactive (or `--yes` non-interactive) first-run setup wizard.
pub fn run_init(config_dir: &Path, opts: InitOptions) -> Result<(), Failure> {
    let default_models = opts
        .models_dir
        .clone()
        .unwrap_or_else(|| PathBuf::from("/mnt/models"));
    let disc = discover_environment(None, None);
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
        if disc.astrolabe_path.is_some() { "yes" } else { "no" },
        if disc.hf_path.is_some() { "yes" } else { "no" },
        if disc.corona_path.is_some() { "yes" } else { "no" },
        if disc.docker_path.is_some() { "yes" } else { "no" }
    );
    println!();

    let config_path = config_dir.join("uplink.toml");
    if config_path.exists() && !opts.force {
        if interactive {
            if !prompt_yes_no(
                &format!("{} already exists. Overwrite (backing up old file)?", config_path.display()),
                false,
            )? {
                println!("Keeping existing {}.", config_path.display());
                return Ok(());
            }
        } else {
            return Err(format!(
                "{} already exists; pass --force to overwrite",
                config_path.display()
            )
            .into());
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
        prompt_line(
            "CX-7 fabric topology (ring / chain / switched)",
            &default_topo,
        )?
    } else {
        default_topo
    };
    let topology_kind = match topo_str.trim().to_ascii_lowercase().as_str() {
        "ring" => TopologyKind::Ring,
        "chain" => TopologyKind::Chain,
        "switched" => TopologyKind::Switched,
        other => {
            return Err(format!(
                "invalid topology '{other}' (expected ring, chain, or switched)"
            )
            .into());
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
        let ans = prompt_line(
            "Models directory (shared NAS or local checkpoint storage)",
            &default_models.display().to_string(),
        )?;
        PathBuf::from(ans)
    } else {
        default_models
    };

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
        prompt_yes_no("Install systemd user unit (~/.config/systemd/user/chaldea-uplink.service)?", false)?
    } else {
        false
    };

    fs::create_dir_all(config_dir)?;
    if config_path.exists() {
        let backup = config_dir.join("uplink.toml.bak");
        let _ = fs::copy(&config_path, &backup);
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

    let shared_models_mount = (cluster_nodes.len() > 1 && models_dir.is_dir()).then(|| models_dir.clone());
    let rendered = render_uplink_toml(&RenderedConfigParams {
        flare: disc
            .flare_path
            .as_ref()
            .map(|p| p.display().to_string())
            .unwrap_or_else(|| "flare".into()),
        cluster,
        listen: listen.clone(),
        public_host: public_host.clone(),
        pre_start: disc
            .purge_script
            .as_ref()
            .map(|p| vec![p.display().to_string()])
            .unwrap_or_default(),
        ssh_enabled,
        topology_kind,
        topology_nodes: cluster_nodes,
        models_dir,
        shared_models_mount,
        tls_cert,
        tls_key,
        astrolabe: disc.astrolabe_path.as_ref().map(|p| p.display().to_string()),
        hf: disc.hf_path.as_ref().map(|p| p.display().to_string()),
    });
    fs::write(&config_path, rendered)?;
    // Verify the generated TOML parses cleanly with strict `deny_unknown_fields`.
    Config::load(config_dir)?;
    println!("Wrote {}", config_path.display());

    let mut keys = Keys::open(config_dir)?;
    let created_secret = if keys.entries().is_empty() {
        Some(keys.create("aurora")?)
    } else {
        None
    };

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
        println!("\nCreated API key `aurora` (shown ONCE — save it now):");
        println!("  CHALDEA_API_KEY={secret}");
    } else {
        println!(
            "\nExisting API keys kept in {} ({} key(s)).",
            keys.path().display(),
            keys.entries().len()
        );
    }

    println!("\nNext steps:");
    println!("  1. Verify environment:  chaldea doctor");
    if unit_path.is_some() {
        println!("  2. Start Uplink:        systemctl --user enable --now chaldea-uplink");
    } else {
        println!("  2. Start Uplink:        chaldea uplink --detach");
    }
    if let Some(ca) = &ca_path {
        println!(
            "  3. Open terminal UI:    chaldea top --url {connect_url} --ca-cert {}",
            ca.display()
        );
        println!("\nAurora environment variables (copy ca.pem to your Aurora host):");
        println!("  UPLINK_URL={connect_url}");
        if let Some(secret) = &created_secret {
            println!("  UPLINK_API_KEY={secret}");
        }
        println!("  NODE_EXTRA_CA_CERTS=/path/to/ca.pem");
    } else {
        println!("  3. Open terminal UI:    chaldea top --url {connect_url}");
        println!("\nAurora environment variables:");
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
    Command::new("ssh")
        .args([
            "-o",
            "BatchMode=yes",
            "-o",
            "ConnectTimeout=3",
            "-o",
            "StrictHostKeyChecking=accept-new",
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
pub fn collect_doctor_report(
    config_dir: &Path,
    state_dir: &Path,
    check_ssh: bool,
) -> DoctorReport {
    let mut checks = Vec::new();
    let host = sys::hostname_short();

    // 1. uplink.toml
    let config_path = config_dir.join("uplink.toml");
    let config = match Config::load(config_dir) {
        Ok(cfg) => {
            if config_path.exists() {
                checks.push(DoctorCheck {
                    name: "config".into(),
                    status: "pass",
                    detail: format!(
                        "{} loaded (listen={}, backend={}, topology={})",
                        config_path.display(),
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
                    detail: format!("{} not found (using built-in defaults)", config_path.display()),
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
                hint: Some("Fix syntax/unknown fields in uplink.toml or re-run `chaldea init --force`.".into()),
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
                let mode = check_mode_0600(keys.path()).unwrap_or(0);
                let bad_perm = (mode & 0o077) != 0;
                checks.push(DoctorCheck {
                    name: "api_keys".into(),
                    status: if bad_perm { "warn" } else { "pass" },
                    detail: format!("{count} key(s) in {} (mode {:04o})", keys.path().display(), mode),
                    hint: bad_perm.then(|| format!("Run `chmod 600 {}`.", keys.path().display())),
                });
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
        let key_mode = check_mode_0600(&tls_cfg.key).unwrap_or(0);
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
        } else if (key_mode & 0o077) != 0 {
            checks.push(DoctorCheck {
                name: "tls".into(),
                status: "warn",
                detail: format!(
                    "TLS key {} has permissive mode {:04o}",
                    tls_cfg.key.display(),
                    key_mode
                ),
                hint: Some(format!("Run `chmod 600 {}`.", tls_cfg.key.display())),
            });
        } else {
            checks.push(DoctorCheck {
                name: "tls".into(),
                status: "pass",
                detail: format!("TLS enabled ({}, key mode {:04o})", tls_cfg.cert.display(), key_mode),
                hint: None,
            });
        }
    } else if !config.listen.starts_with("127.0.0.1:") && !config.listen.starts_with("[::1]:") {
        checks.push(DoctorCheck {
            name: "tls".into(),
            status: "warn",
            detail: format!("listening on {} without native [tls]", config.listen),
            hint: Some("Run `chaldea tls init --san <LAN_IP>` or front with a TLS reverse proxy.".into()),
        });
    } else {
        checks.push(DoctorCheck {
            name: "tls".into(),
            status: "info",
            detail: "TLS disabled (loopback-only listen)".into(),
            hint: None,
        });
    }

    let disc = discover_environment(
        config.orbit_config.as_deref(),
        config.orbit_key.as_deref(),
    );

    // 4. Flare binary
    let flare_ver = probe_version(&config.flare, "--version")
        .or_else(|| disc.flare_version.clone());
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
            hint: Some("Install HyperFlare or set `flare = \"/path/to/flare\"` in uplink.toml.".into()),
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
                hint: Some("Inspect cables and `ethtool`/`ibdev2netdev` before multi-node TP runs.".into()),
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

    // 8. Models directory
    if config.catalog.models_dir.is_dir() {
        checks.push(DoctorCheck {
            name: "models_dir".into(),
            status: "pass",
            detail: format!("{} exists", config.catalog.models_dir.display()),
            hint: None,
        });
    } else {
        checks.push(DoctorCheck {
            name: "models_dir".into(),
            status: "warn",
            detail: format!("{} does not exist", config.catalog.models_dir.display()),
            hint: Some("Mount your models directory or set `[catalog].models_dir` in uplink.toml.".into()),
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
                .map(|s| format!("{} ({}/{})", s.config.id, s.config.driver.as_str(), services::effective_node(&s.config)))
                .collect();
            format!("{} registered: {}", svcs.len(), names.join(", "))
        },
        hint: None,
    });

    let ok = !checks.iter().any(|c| c.status == "fail");
    DoctorReport {
        ok,
        host,
        config_dir: config_dir.to_path_buf(),
        state_dir: state_dir.to_path_buf(),
        checks,
    }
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
    if opts.purge_config && config_dir.exists() {
        println!(
            "  Will PURGE config directory: {} (uplink.toml, keys.toml, tls/)",
            config_dir.display()
        );
    } else if config_dir.exists() {
        println!(
            "  Will KEEP config directory:  {} (pass --purge-config to delete)",
            config_dir.display()
        );
    }
    println!("  Will NOT touch ~/.config/flare/orbit.toml, models directories, or containers.");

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

    if opts.purge_config && config_dir.exists() {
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
        println!("  Remove purge helper: sudo rm -f /usr/local/sbin/chaldea-drop-caches /etc/sudoers.d/chaldea-drop-caches");
    }
    if Path::new("/usr/local/bin/chaldea-spark-update").exists()
        || Path::new("/etc/sudoers.d/chaldea-spark-update").exists()
    {
        println!("  Remove update tool:  sudo rm -f /usr/local/bin/chaldea-spark-update /etc/sudoers.d/chaldea-spark-update");
    }
    Ok(())
}

pub fn run_doctor(config_dir: &Path, state_dir: &Path, as_json: bool) -> Result<bool, Failure> {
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
        fs::create_dir_all(&models_dir).unwrap();

        // 1. Rendered TOML parses cleanly under `deny_unknown_fields`.
        let rendered = render_uplink_toml(&RenderedConfigParams {
            flare: "/usr/local/bin/flare".into(),
            cluster: Some("sparks".into()),
            listen: "0.0.0.0:7575".into(),
            public_host: Some("192.0.2.10".into()),
            pre_start: vec!["/usr/local/bin/chaldea-purge-all".into()],
            ssh_enabled: true,
            topology_kind: TopologyKind::Ring,
            topology_nodes: vec!["spark-0".into(), "spark-1".into(), "spark-2".into(), "spark-3".into()],
            models_dir: models_dir.clone(),
            shared_models_mount: Some(models_dir.clone()),
            tls_cert: Some(cfg_dir.join("tls/cert.pem")),
            tls_key: Some(cfg_dir.join("tls/key.pem")),
            astrolabe: Some("astrolabe".into()),
            hf: Some("hf".into()),
        });
        fs::create_dir_all(&cfg_dir).unwrap();
        fs::write(cfg_dir.join("uplink.toml"), &rendered).unwrap();
        let parsed = Config::load(&cfg_dir).unwrap();
        assert_eq!(parsed.cluster.as_deref(), Some("sparks"));
        assert_eq!(parsed.topology.kind, TopologyKind::Ring);
        assert_eq!(parsed.topology.nodes.len(), 4);
        assert_eq!(parsed.topology.shared_models_mount, Some(models_dir.clone()));
        assert!(parsed.ssh.enabled);
        assert!(parsed.tls.is_some());

        // 2. Non-interactive `chaldea init --yes --force --tls` writes config, key, and TLS certs.
        run_init(
            &cfg_dir,
            InitOptions {
                yes: true,
                force: true,
                tls: true,
                install_systemd: false,
                listen: Some("0.0.0.0:7575".into()),
                cluster: Some("ring".into()),
                topology: Some("ring".into()),
                models_dir: Some(models_dir.clone()),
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
            report.checks.iter().find(|c| c.name == "config").unwrap().status,
            "pass"
        );
        assert_eq!(
            report.checks.iter().find(|c| c.name == "api_keys").unwrap().status,
            "pass"
        );
        assert_eq!(
            report.checks.iter().find(|c| c.name == "tls").unwrap().status,
            "pass"
        );
        assert_eq!(
            report.checks.iter().find(|c| c.name == "models_dir").unwrap().status,
            "pass"
        );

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
}
