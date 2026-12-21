use super::config_doc;
use super::discover::{EnvironmentDiscovery, discover_environment, probe_version};
use super::features::send_notify_test_sync;
use super::helpers::{
    encode_base64, install_root_helpers_batch, peer_ssh_candidates_with_config, prompt_yes_no,
    write_executable,
};
use super::wizard::inspect_config_upgrade;
use super::*;
use std::io::Read;
use std::time::Duration;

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

pub(super) fn check_mode_0600(path: &Path) -> Option<u32> {
    let meta = fs::metadata(path).ok()?;
    Some(meta.permissions().mode() & 0o777)
}

pub(super) fn test_ssh_target(target: &str) -> bool {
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

pub(super) fn check_config_and_features(
    config_dir: &Path,
    checks: &mut Vec<DoctorCheck>,
) -> Config {
    let config_path = config_dir.join("uplink.toml");
    match Config::load_with_report(config_dir) {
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
    }
}

pub(super) fn check_api_keys(config_dir: &Path, checks: &mut Vec<DoctorCheck>) {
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
}

pub(super) fn check_tls(config: &Config, checks: &mut Vec<DoctorCheck>) {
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
}

fn check_flare_and_orbit(
    config: &Config,
    disc: &EnvironmentDiscovery,
    checks: &mut Vec<DoctorCheck>,
) {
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
}

fn check_rdma_links(disc: &EnvironmentDiscovery, checks: &mut Vec<DoctorCheck>) {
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
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct FabricSelection {
    chain: bool,
    proxy: bool,
    switch_only: bool,
}

impl FabricSelection {
    fn parse(raw: &str) -> Result<Self, String> {
        let mut ring = false;
        let mut chain = false;
        let mut proxy = false;
        let mut switch_only = false;
        for token in raw.split(|ch: char| ch == ',' || ch == '+' || ch.is_whitespace()) {
            if token.is_empty() {
                continue;
            }
            match token.to_ascii_lowercase().as_str() {
                "1" | "true" | "ring" => ring = true,
                "chain" => chain = true,
                "proxy" | "roce-proxy" => proxy = true,
                "switch" | "switch-only" | "switch_only" | "roce-switch-only" => switch_only = true,
                other => {
                    return Err(format!(
                        "unknown fabric mode '{other}' (use ring or chain, optionally with proxy and/or switch-only)"
                    ));
                }
            }
        }
        if ring && chain {
            return Err("ring and chain are mutually exclusive".into());
        }
        Ok(Self {
            chain,
            proxy,
            switch_only,
        })
    }

    fn args(self) -> Vec<&'static str> {
        let mut args = vec![if self.chain {
            "--roce-chain"
        } else {
            "--roce-ring"
        }];
        if self.proxy {
            args.push("--roce-proxy");
        }
        if self.switch_only {
            args.push("--roce-switch-only");
        }
        args
    }

    fn label(self) -> String {
        let mut parts = vec![if self.chain { "chain" } else { "ring" }];
        if self.proxy {
            parts.push("proxy");
        }
        if self.switch_only {
            parts.push("switch-only");
        }
        parts.join("+")
    }
}

fn summarize_fabric_output(output: &str) -> String {
    let joined = output
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .take(12)
        .collect::<Vec<_>>()
        .join(" | ");
    if joined.chars().count() > 1200 {
        let mut short: String = joined.chars().take(1197).collect();
        short.push_str("...");
        short
    } else if joined.is_empty() {
        "(no output)".into()
    } else {
        joined
    }
}

/// Run a fabric probe command in an isolated process group. Must not be called from an async
/// task; API callers use `spawn_blocking`.
fn run_fabric_command(command: Command, timeout: Duration) -> Result<String, String> {
    const MAX_FABRIC_OUTPUT_BYTES: usize = 64 * 1024;
    let program = command.get_program().to_string_lossy().into_owned();
    let tokio_command = tokio::process::Command::from(command);
    let run = async move {
        crate::proc_runner::run_bounded_output(tokio_command, timeout, MAX_FABRIC_OUTPUT_BYTES)
            .await
    };
    let outcome = if let Ok(handle) = tokio::runtime::Handle::try_current() {
        handle.block_on(run)
    } else {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|error| format!("cannot start fabric probe runtime: {error}"))?;
        runtime.block_on(run)
    };
    let output = match outcome {
        Ok(crate::proc_runner::BoundedOutcome::Exited(output)) => output,
        Ok(crate::proc_runner::BoundedOutcome::TimedOut) => {
            return Err(format!("timed out after {} s", timeout.as_secs()));
        }
        Err(error) => return Err(format!("{program}: {error}")),
    };
    let mut combined = String::from_utf8_lossy(&output.stdout).into_owned();
    let stderr = String::from_utf8_lossy(&output.stderr);
    if !stderr.trim().is_empty() {
        if !combined.trim().is_empty() {
            combined.push('\n');
        }
        combined.push_str(&stderr);
    }
    if output.status.success() {
        Ok(combined)
    } else if combined.trim().is_empty() {
        Err(format!("command failed ({})", output.status))
    } else {
        Err(combined)
    }
}

fn check_orbit_fabric(
    config: &Config,
    disc: &EnvironmentDiscovery,
    raw_mode: &str,
    checks: &mut Vec<DoctorCheck>,
) {
    let selection = match FabricSelection::parse(raw_mode) {
        Ok(selection) => selection,
        Err(error) => {
            checks.push(DoctorCheck {
                name: "fabric".into(),
                status: "warn",
                detail: format!("invalid fabric mode '{raw_mode}': {error}"),
                hint: Some(
                    "Use ring or chain, optionally combining proxy and/or switch-only.".into(),
                ),
            });
            return;
        }
    };
    let orbit_command = || {
        let mut command = Command::new(&config.flare);
        command.arg("orbit");
        if disc.orbit_config_exists {
            command.arg("--orbit-file").arg(&disc.orbit_config);
        }
        if disc.orbit_key_exists {
            command.arg("--key-file").arg(&disc.orbit_key);
        }
        command
    };
    let mut discover = orbit_command();
    discover.args(["discover", "--timeout", "3"]);
    match run_fabric_command(discover, Duration::from_secs(10)) {
        Ok(output) => checks.push(DoctorCheck {
            name: "fabric-discover".into(),
            status: "pass",
            detail: summarize_fabric_output(&output),
            hint: None,
        }),
        Err(error) => checks.push(DoctorCheck {
            name: "fabric-discover".into(),
            status: "warn",
            detail: summarize_fabric_output(&error),
            hint: Some("mDNS discovery is optional; run `flare orbit discover --timeout 3` directly for details.".into()),
        }),
    }

    let mut check = orbit_command();
    check.arg("check");
    check.args(selection.args());
    if let Some(cluster) = config
        .cluster
        .as_deref()
        .map(str::trim)
        .filter(|c| !c.is_empty())
    {
        if cluster.starts_with('-') || cluster.chars().any(char::is_control) {
            checks.push(DoctorCheck {
                name: "fabric".into(),
                status: "warn",
                detail: "invalid [cluster] value; refusing to pass it to `flare orbit check`".into(),
                hint: Some(
                    "Set a cluster name without control characters or a leading '-' in uplink.toml."
                        .into(),
                ),
            });
            return;
        }
        check.arg(format!("--cluster={cluster}"));
    }
    match run_fabric_command(check, Duration::from_secs(45)) {
        Ok(output) => checks.push(DoctorCheck {
            name: "fabric-check".into(),
            status: "pass",
            detail: format!("{}: {}", selection.label(), summarize_fabric_output(&output)),
            hint: None,
        }),
        Err(error) => checks.push(DoctorCheck {
            name: "fabric-check".into(),
            status: "warn",
            detail: format!("{}: {}", selection.label(), summarize_fabric_output(&error)),
            hint: Some(
                "Fabric checks are read-only (Chaldea never passes --write). Run `flare orbit check --roce-ring` or `--roce-chain` directly for full output."
                    .into(),
            ),
        }),
    }
}

fn check_ssh_peers(
    config: &Config,
    disc: &EnvironmentDiscovery,
    check_ssh: bool,
    checks: &mut Vec<DoctorCheck>,
) {
    let orbit_addrs = crate::ssh::load_orbit_addresses(config.effective_orbit_config());
    let peer_nodes: Vec<String> = disc
        .nodes
        .iter()
        .map(|(n, _)| n.clone())
        .filter(|n| !crate::sys::is_local_node(n))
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
}

pub(super) fn check_storage_dirs(config: &Config, checks: &mut Vec<DoctorCheck>) {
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
            hint: Some(
                "Mount your Ignition models directory or set `[catalog].models_dir` in uplink.toml."
                    .into(),
            ),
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
            detail: format!(
                "{} is on a network filesystem (NFS/SMB{free_str})",
                cores_dir.display()
            ),
            hint: Some(
                "Set `[catalog].cores_dir` to fast local NVMe so Flare does not stream prepared cores over NFS."
                    .into(),
            ),
        });
    } else if same_as_models {
        checks.push(DoctorCheck {
            name: "cores_dir".into(),
            status: "warn",
            detail: format!("{} is the same path as models_dir", cores_dir.display()),
            hint: Some(
                "Point `[catalog].cores_dir` at a dedicated local folder to separate FLARE cores from Ignition checkpoints."
                    .into(),
            ),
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
}

pub(super) fn check_path_migration_with_home(
    config_dir: &Path,
    state_dir: &Path,
    home: &Path,
    checks: &mut Vec<DoctorCheck>,
) {
    let legacy_paths =
        crate::self_update::legacy_path_migration_detected(config_dir, state_dir, home);
    let helper_outdated = crate::self_update::flare_update_helper_outdated(home);
    if legacy_paths || helper_outdated {
        checks.push(DoctorCheck {
            name: "path_migration".into(),
            status: "warn",
            detail: "pre-v1.2.0 default paths detected (HyperFlare repos, FLARE cores, ComfyUI, or chaldea-flare-update helper)".into(),
            hint: Some(
                "Move checkouts or set explicit `[flare_update]` / `[catalog]` / `[comfy]` paths to `~/hyperflare/...` and `~/ComfyUI`, then run `chaldea doctor --fix` to refresh helper scripts."
                    .into(),
            ),
        });
    } else {
        checks.push(DoctorCheck {
            name: "path_migration".into(),
            status: "pass",
            detail: "HyperFlare, FLARE-core, and ComfyUI default paths are current".into(),
            hint: None,
        });
    }
}

fn check_path_migration(config_dir: &Path, state_dir: &Path, checks: &mut Vec<DoctorCheck>) {
    check_path_migration_with_home(config_dir, state_dir, &home_dir(), checks);
}

const TETRIS_HTML_SNIFF_BYTES: usize = 4096;

/// Scan only the top level of `home` for regular files matching Astrolabe's Tetris HTML pattern
/// (`tetris*.html` or `astrolabe*tetris*.html`, case-insensitive) whose first 4 KiB contains
/// an HTML document marker (`<html` or `<!doctype html`).
pub(super) fn detect_home_tetris_artifacts(home: &Path) -> Vec<PathBuf> {
    let Ok(entries) = fs::read_dir(home) else {
        return Vec::new();
    };
    let mut found = Vec::new();
    for entry in entries.flatten() {
        let path = entry.path();
        let Ok(meta) = fs::symlink_metadata(&path) else {
            continue;
        };
        if !meta.is_file() {
            continue;
        }
        let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        let lower = name.to_ascii_lowercase();
        let matches_name = lower.ends_with(".html")
            && (lower.starts_with("tetris")
                || (lower.starts_with("astrolabe") && lower.contains("tetris")));
        if !matches_name {
            continue;
        }
        let Ok(mut file) = fs::File::open(&path) else {
            continue;
        };
        let mut buf = vec![0u8; TETRIS_HTML_SNIFF_BYTES];
        let Ok(read) = file.read(&mut buf) else {
            continue;
        };
        buf.truncate(read);
        let head = String::from_utf8_lossy(&buf).to_ascii_lowercase();
        if head.contains("<html") || head.contains("<!doctype html") {
            found.push(path);
        }
    }
    found.sort();
    found
}

pub(super) fn check_home_tetris_artifacts_with_home(
    config: &Config,
    state_dir: &Path,
    home: &Path,
    checks: &mut Vec<DoctorCheck>,
) {
    let detected = detect_home_tetris_artifacts(home);
    if detected.is_empty() {
        return;
    }
    let names: Vec<String> = detected
        .iter()
        .filter_map(|p| p.file_name().and_then(|n| n.to_str()).map(str::to_owned))
        .collect();
    let target = config.astrolabe.effective_output_dir(state_dir);
    checks.push(DoctorCheck {
        name: "astrolabe_artifacts".into(),
        status: "warn",
        detail: format!(
            "{} Astrolabe Tetris HTML file(s) found in {}: {} (target: {})",
            names.len(),
            home.display(),
            names.join(", "),
            target.display()
        ),
        hint: Some(
            "Run `chaldea doctor --fix` interactively to move them into the Astrolabe artifact directory, or configure [astrolabe].output_dir."
                .into(),
        ),
    });
}

/// Move one detected Astrolabe artifact into `dst_dir` without ever overwriting an existing file,
/// falling back to a `create_new` copy + sync + unlink across filesystems (`EXDEV`).
pub(super) fn move_tetris_artifact(
    src: &Path,
    dst_dir: &Path,
    inside_state_dir: bool,
) -> Result<PathBuf, String> {
    let file_name = src
        .file_name()
        .ok_or_else(|| format!("invalid artifact path: {}", src.display()))?;
    let dst = dst_dir.join(file_name);
    if fs::symlink_metadata(&dst).is_ok() {
        return Err(format!(
            "refusing to overwrite existing destination {}",
            dst.display()
        ));
    }
    if inside_state_dir {
        crate::config::ensure_private_dir_0700(dst_dir)
            .map_err(|e| format!("cannot create {}: {e}", dst_dir.display()))?;
    } else {
        fs::create_dir_all(dst_dir)
            .map_err(|e| format!("cannot create {}: {e}", dst_dir.display()))?;
    }
    match fs::rename(src, &dst) {
        Ok(()) => Ok(dst),
        Err(err)
            if err.raw_os_error() == Some(libc::EXDEV)
                || err.kind() == io::ErrorKind::CrossesDevices =>
        {
            let mut reader =
                fs::File::open(src).map_err(|e| format!("cannot read {}: {e}", src.display()))?;
            let mut writer = fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&dst)
                .map_err(|e| format!("cannot create {}: {e}", dst.display()))?;
            if let Err(copy_err) =
                io::copy(&mut reader, &mut writer).and_then(|_| writer.sync_all())
            {
                drop(writer);
                let _ = fs::remove_file(&dst);
                return Err(format!(
                    "cannot copy {} -> {}: {copy_err}",
                    src.display(),
                    dst.display()
                ));
            }
            drop(writer);
            fs::remove_file(src).map_err(|e| {
                format!(
                    "copied to {} but failed to remove {}: {e}",
                    dst.display(),
                    src.display()
                )
            })?;
            Ok(dst)
        }
        Err(err) => Err(format!(
            "cannot move {} -> {}: {err}",
            src.display(),
            dst.display()
        )),
    }
}

/// Run an explicit end-to-end `ntfy` test push for `chaldea doctor --test-notify`.
pub(super) fn check_notify_test(config_dir: &Path, config: &Config, checks: &mut Vec<DoctorCheck>) {
    if config
        .notify
        .ntfy_url
        .as_deref()
        .map(str::trim)
        .is_none_or(str::is_empty)
    {
        checks.push(DoctorCheck {
            name: "notify_test".into(),
            status: "warn",
            detail: "notifications are not configured ([notify].ntfy_url is absent)".into(),
            hint: Some(
                "Configure [notify].ntfy_url via `chaldea config` or `chaldea init`.".into(),
            ),
        });
        return;
    }
    match send_notify_test_sync(config_dir, &config.notify) {
        Ok(outcome) => checks.push(DoctorCheck {
            name: "notify_test".into(),
            status: "pass",
            detail: format!(
                "test notification delivered to {} ({} ms)",
                outcome.ntfy_url_redacted, outcome.latency_ms
            ),
            hint: None,
        }),
        Err(err) => checks.push(DoctorCheck {
            name: "notify_test".into(),
            status: "fail",
            detail: format!("ntfy test failed: {err}"),
            hint: Some(
                "Verify [notify].ntfy_url and token/token_env in uplink.toml and uplink.env."
                    .into(),
            ),
        }),
    }
}

/// Non-default path and service overrides surfaced before `chaldea doctor --fix` prompts.
pub(super) fn doctor_fix_config_overrides(config_dir: &Path) -> Vec<config_doc::ConfiguredSetting> {
    let config_path = config_dir.join("uplink.toml");
    let Ok(text) = fs::read_to_string(&config_path) else {
        return Vec::new();
    };
    let Ok(table) = toml::from_str::<toml::Table>(&text) else {
        return Vec::new();
    };
    const RELEVANT_SECTIONS: &[&str] = &[
        "[catalog]",
        "[comfy]",
        "[flare_update]",
        "[astrolabe]",
        "[ssh]",
        "[[service]]",
        "[[gateway_hook]]",
    ];
    config_doc::describe_configured_settings(&table)
        .into_iter()
        .filter(|item| RELEVANT_SECTIONS.contains(&item.section.as_str()))
        .collect()
}

fn check_tools_services_and_helpers(
    config: &Config,
    disc: &EnvironmentDiscovery,
    state_dir: &Path,
    checks: &mut Vec<DoctorCheck>,
) {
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
}

pub(super) fn check_openai_and_gateways(
    config_dir: &Path,
    config: &Config,
    checks: &mut Vec<DoctorCheck>,
) {
    let env_path = config_dir.join("uplink.env");
    let parsed_env = crate::cli::parse_uplink_env_file(&env_path);
    let env_keys: std::collections::BTreeSet<String> =
        parsed_env.entries.iter().map(|(k, _)| k.clone()).collect();
    let has_env_var = |var: &str| {
        crate::util::is_valid_env_var_name(var)
            && (std::env::var(var)
                .ok()
                .is_some_and(|v| !v.trim().is_empty())
                || env_keys.contains(var))
    };

    if env_path.is_file() {
        let mode = check_mode_0600(&env_path);
        let bad_perm = mode.is_none_or(|m| (m & 0o077) != 0);
        let unit_path = home_dir().join(".config/systemd/user/chaldea-uplink.service");
        let unit_installed = unit_path.is_file();
        let unit_missing_env = unit_installed
            && fs::read_to_string(&unit_path)
                .ok()
                .is_some_and(|text| !text.contains("EnvironmentFile="));
        if bad_perm {
            checks.push(DoctorCheck {
                name: "uplink_env".into(),
                status: "warn",
                detail: format!(
                    "{} has permissive mode {:04o}",
                    env_path.display(),
                    mode.unwrap_or(0)
                ),
                hint: Some(format!("Run `chmod 600 {}`.", env_path.display())),
            });
        } else if unit_installed && parsed_env.has_export_prefix {
            checks.push(DoctorCheck {
                name: "uplink_env".into(),
                status: "warn",
                detail: format!(
                    "{} contains `export ` prefixes, which systemd EnvironmentFile= ignores",
                    env_path.display()
                ),
                hint: Some(format!(
                    "Remove leading `export ` from lines in {} (use plain `KEY=VALUE`) and run `chaldea restart`.",
                    env_path.display()
                )),
            });
        } else if unit_missing_env {
            checks.push(DoctorCheck {
                name: "uplink_env".into(),
                status: "warn",
                detail: format!(
                    "{} exists ({} var(s)), but chaldea-uplink.service has no EnvironmentFile= line",
                    env_path.display(),
                    env_keys.len()
                ),
                hint: Some(
                    "Add `EnvironmentFile=-%h/.config/chaldea/uplink.env` under `[Service]` (or run `chaldea init --install-systemd`) and run `chaldea restart`."
                        .into(),
                ),
            });
        } else {
            checks.push(DoctorCheck {
                name: "uplink_env".into(),
                status: "pass",
                detail: format!(
                    "{} ({} var(s), mode {:04o})",
                    env_path.display(),
                    env_keys.len(),
                    mode.unwrap_or(0o600)
                ),
                hint: None,
            });
        }
    }

    if config.openai.enabled {
        let static_keys = config
            .openai
            .api_keys
            .iter()
            .filter(|k| !k.trim().is_empty())
            .count();
        let env_var = config
            .openai
            .api_key_env
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let env_ok = env_var.is_some_and(has_env_var);
        let hotswap_note = if config.openai.hotswap.enabled {
            format!(
                ", hotswap=on (auto={}, idle_unload={}m)",
                config.openai.hotswap.include_saved_groups,
                config.openai.hotswap.idle_unload_minutes
            )
        } else if config.openai.hotswap.idle_unload_minutes > 0 {
            format!(
                ", idle_unload={}m",
                config.openai.hotswap.idle_unload_minutes
            )
        } else {
            String::new()
        };
        if config.openai.require_auth && static_keys == 0 && !env_ok {
            let detail = match env_var {
                Some(var) if !crate::util::is_valid_env_var_name(var) => format!(
                    "OpenAI router ({}) has an invalid api_key_env identifier (use an env var name like CHALDEA_OPENAI_API_KEY, not a literal key)",
                    config.openai.listen
                ),
                Some(var) => format!(
                    "OpenAI router ({}) requires auth, but api_key_env '{var}' is not set in env or {}",
                    config.openai.listen,
                    env_path.display()
                ),
                None => format!(
                    "OpenAI router ({}) requires auth, but neither api_keys nor api_key_env is configured",
                    config.openai.listen
                ),
            };
            checks.push(DoctorCheck {
                name: "openai_router".into(),
                status: "fail",
                detail,
                hint: Some(
                    "Run `chaldea openai keygen --write-env` and ensure `[openai].api_key_env = \"CHALDEA_OPENAI_API_KEY\"`."
                        .into(),
                ),
            });
        } else {
            let auth_desc = if !config.openai.require_auth {
                "open (no auth)".to_owned()
            } else if env_ok {
                format!(
                    "env {}",
                    env_var
                        .map(crate::util::sanitize_env_var_display)
                        .unwrap_or("CHALDEA_OPENAI_API_KEY")
                )
            } else {
                format!("{static_keys} static key(s)")
            };
            checks.push(DoctorCheck {
                name: "openai_router".into(),
                status: "pass",
                detail: format!(
                    "enabled on {} (auth: {auth_desc}{hotswap_note})",
                    config.openai.listen
                ),
                hint: None,
            });
        }
    }

    if !config.gateway_hooks.is_empty() {
        let mut missing_vars = Vec::new();
        for (hook, name) in config
            .gateway_hooks
            .iter()
            .zip(crate::gateway::effective_hook_names(&config.gateway_hooks))
        {
            if !hook.enabled {
                continue;
            }
            if hook.token.as_deref().is_none_or(|t| t.trim().is_empty())
                && let Some(var) = hook
                    .token_env
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
            {
                if !crate::util::is_valid_env_var_name(var) {
                    missing_vars.push(format!("{name}: invalid token_env identifier"));
                } else if !has_env_var(var) {
                    missing_vars.push(format!("{name}: token_env '{var}'"));
                }
            }
            for (hdr, var) in &hook.header_envs {
                let var_t = var.trim();
                if !var_t.is_empty() {
                    if !crate::util::is_valid_env_var_name(var_t) {
                        missing_vars.push(format!("{name}: invalid header_envs.{hdr} identifier"));
                    } else if !has_env_var(var_t) {
                        missing_vars.push(format!("{name}: header_envs.{hdr} '{var_t}'"));
                    }
                }
            }
        }
        let enabled_count = config.gateway_hooks.iter().filter(|h| h.enabled).count();
        if missing_vars.is_empty() {
            checks.push(DoctorCheck {
                name: "gateway_hooks".into(),
                status: "pass",
                detail: format!(
                    "{enabled_count}/{} hook(s) enabled; all referenced env vars present",
                    config.gateway_hooks.len()
                ),
                hint: None,
            });
        } else {
            checks.push(DoctorCheck {
                name: "gateway_hooks".into(),
                status: "warn",
                detail: format!(
                    "missing gateway hook env var(s): {}",
                    missing_vars.join(", ")
                ),
                hint: Some(format!(
                    "Add the missing variable(s) to {} (mode 0600) and run `chaldea restart`.",
                    env_path.display()
                )),
            });
        }
    }

    if config.ups.enabled {
        if crate::ups::UpsConfig::is_valid_ups_name(&config.ups.ups_name)
            && !config.ups.host.trim().is_empty()
        {
            checks.push(DoctorCheck {
                name: "ups".into(),
                status: "pass",
                detail: format!(
                    "NUT monitor enabled ({}@{}:{}, shutdown_after={}s)",
                    config.ups.ups_name,
                    config.ups.host,
                    config.ups.port,
                    config.ups.shutdown_after_seconds
                ),
                hint: None,
            });
        } else {
            checks.push(DoctorCheck {
                name: "ups".into(),
                status: "fail",
                detail: format!(
                    "invalid [ups] config: host='{}' ups_name='{}'",
                    config.ups.host, config.ups.ups_name
                ),
                hint: Some("Fix [ups] settings in uplink.toml or via `chaldea config`.".into()),
            });
        }
    }

    if config.quiet_hours.enabled {
        match config.quiet_hours.clone().normalize_and_validate() {
            Ok(qh) => checks.push(DoctorCheck {
                name: "quiet_hours".into(),
                status: "pass",
                detail: format!(
                    "enabled ({}–{}, resume={})",
                    qh.start_time,
                    qh.end_time,
                    qh.resume_mode.as_str()
                ),
                hint: None,
            }),
            Err(err) => checks.push(DoctorCheck {
                name: "quiet_hours".into(),
                status: "fail",
                detail: format!("invalid [quiet_hours]: {err}"),
                hint: Some(
                    "Fix [quiet_hours] in uplink.toml or Aurora System → Quiet Hours.".into(),
                ),
            }),
        }
    }
}

/// Evaluate all Chaldea Uplink & cluster preflight checks.
pub fn collect_doctor_report(
    config_dir: &Path,
    state_dir: &Path,
    check_ssh: bool,
    fabric_mode: Option<&str>,
) -> DoctorReport {
    let mut checks = Vec::new();
    let host = sys::hostname_short();

    // 1. uplink.toml & feature coverage
    let config = check_config_and_features(config_dir, &mut checks);
    // 2. API keys
    check_api_keys(config_dir, &mut checks);
    // 3. TLS cert & key permissions
    check_tls(&config, &mut checks);
    // 3b. OpenAI router, uplink.env, gateway hooks, UPS, Quiet Hours
    check_openai_and_gateways(config_dir, &config, &mut checks);

    let disc = discover_environment(config.effective_orbit_config(), config.orbit_key.as_deref());

    // 4-5. Flare binary & Orbit config
    check_flare_and_orbit(&config, &disc, &mut checks);
    // 6. ConnectX-7 RDMA links
    check_rdma_links(&disc, &mut checks);
    // 6b. Opt-in read-only Orbit fabric discovery/check (never --write)
    if let Some(mode) = fabric_mode {
        check_orbit_fabric(&config, &disc, mode, &mut checks);
    }
    // 7. Peer SSH reachability
    check_ssh_peers(&config, &disc, check_ssh, &mut checks);
    // 8. Storage directories
    check_storage_dirs(&config, &mut checks);
    // 8b. v1.2.0 default path migration (legacy config/state/checkouts/helper)
    check_path_migration(config_dir, state_dir, &mut checks);
    // 8c. Legacy Astrolabe Tetris HTML artifacts in $HOME
    check_home_tetris_artifacts_with_home(&config, state_dir, &home_dir(), &mut checks);
    // 9-11. Companion tools, services & helper drift
    check_tools_services_and_helpers(&config, &disc, state_dir, &mut checks);

    let ok = !checks.iter().any(|c| c.status == "fail");
    DoctorReport {
        ok,
        host,
        config_dir: config_dir.to_path_buf(),
        state_dir: state_dir.to_path_buf(),
        checks,
    }
}

pub(super) struct HelperDrift {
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

pub(super) fn file_matches_embedded(path: &Path, expected: &str) -> Option<bool> {
    if !path.is_file() {
        return None;
    }
    let current = fs::read_to_string(path).ok()?;
    Some(current == expected)
}

pub(super) fn detect_helper_drift() -> HelperDrift {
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

pub(super) fn sync_flare_update_peers(
    peers: &[String],
    orbit_nodes: &[(String, String)],
    ssh_cfg: Option<&crate::config::SshConfig>,
) {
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
    let remote_cmd = format!("bash -c {}", shell_single_quote(&script));
    for peer in peers {
        let mut ok = false;
        for target in peer_ssh_candidates_with_config(peer, orbit_nodes, ssh_cfg) {
            let out = crate::ssh::build_peer_ssh_command(&target, &remote_cmd, 5, false)
                .into_std()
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

pub(super) fn sync_comfy_cli_peers(
    peers: &[String],
    orbit_nodes: &[(String, String)],
    ssh_cfg: Option<&crate::config::SshConfig>,
) {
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
    let remote_cmd = format!("bash -c {}", shell_single_quote(&script));
    for peer in peers {
        let mut ok = false;
        for target in peer_ssh_candidates_with_config(peer, orbit_nodes, ssh_cfg) {
            let out = crate::ssh::build_peer_ssh_command(&target, &remote_cmd, 5, false)
                .into_std()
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

pub(super) fn run_doctor_fix(config_dir: &Path, state_dir: &Path) -> Result<(), Failure> {
    let cfg = Config::load(config_dir).unwrap_or_default();
    let overrides = doctor_fix_config_overrides(config_dir);
    if !overrides.is_empty() {
        println!(
            "Detected non-default configuration overrides in {}:",
            config_dir.join("uplink.toml").display()
        );
        println!("{}", config_doc::format_configured_settings(&overrides));
        println!();
    }
    let disc = discover_environment(cfg.effective_orbit_config(), cfg.orbit_key.as_deref());
    let drift = detect_helper_drift();
    let peers: Vec<String> = disc
        .nodes
        .iter()
        .map(|(n, _)| n.clone())
        .filter(|n| !crate::sys::is_local_node(n))
        .collect();
    let interactive = io::stdin().is_terminal() && io::stdout().is_terminal();
    let home = home_dir();
    let tetris_artifacts = detect_home_tetris_artifacts(&home);
    let artifact_target_dir = cfg.astrolabe.effective_output_dir(state_dir);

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
    if interactive && !tetris_artifacts.is_empty() {
        choices.push((
            "tetris-artifacts",
            "Astrolabe Tetris HTML artifacts".into(),
            format!(
                "Move {} detected file(s) from {} to {}",
                tetris_artifacts.len(),
                home.display(),
                artifact_target_dir.display()
            ),
            false,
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
    let want_tetris = selected_ids.contains(&"tetris-artifacts");

    if want_purge || want_spark_update {
        let _ = install_root_helpers_batch(
            want_purge,
            want_spark_update,
            &peers,
            &disc.nodes,
            interactive,
            Some(&cfg.ssh),
        )?;
    }
    if want_flare_update {
        sync_flare_update_peers(&peers, &disc.nodes, Some(&cfg.ssh));
    }
    if want_comfy {
        sync_comfy_cli_peers(&peers, &disc.nodes, Some(&cfg.ssh));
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
    if want_tetris && interactive && !tetris_artifacts.is_empty() {
        println!("\nPlanned Astrolabe Tetris HTML moves:");
        for src in &tetris_artifacts {
            let dst = artifact_target_dir.join(src.file_name().unwrap_or_default());
            println!("  {} -> {}", src.display(), dst.display());
        }
        if prompt_yes_no("Move these Astrolabe Tetris HTML files now?", false)? {
            let inside_state_dir = cfg.astrolabe.configured_output_dir().is_none();
            for src in &tetris_artifacts {
                match move_tetris_artifact(src, &artifact_target_dir, inside_state_dir) {
                    Ok(dst) => println!("  Moved {} -> {}", src.display(), dst.display()),
                    Err(err) => eprintln!("  Skipped {}: {err}", src.display()),
                }
            }
        } else {
            println!("  Skipped moving Astrolabe Tetris HTML files.");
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

pub(super) fn stop_running_uplink(state_dir: &Path) -> bool {
    crate::daemon::stop_running_daemon(state_dir, std::time::Duration::from_secs(5))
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
    fabric_mode: Option<&str>,
    test_notify: bool,
) -> Result<bool, Failure> {
    if fix {
        run_doctor_fix(config_dir, state_dir)?;
    }
    let mut report = collect_doctor_report(config_dir, state_dir, true, fabric_mode);
    if test_notify {
        let cfg = Config::load(config_dir).unwrap_or_default();
        check_notify_test(config_dir, &cfg, &mut report.checks);
        report.ok = !report.checks.iter().any(|c| c.status == "fail");
    }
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
mod fabric_tests {
    use super::*;

    #[test]
    fn fabric_selection_is_read_only_and_validates_modes() {
        let ring = FabricSelection::parse("ring").unwrap();
        assert_eq!(ring.args(), vec!["--roce-ring"]);
        let chain_proxy = FabricSelection::parse("chain,proxy").unwrap();
        assert_eq!(chain_proxy.args(), vec!["--roce-chain", "--roce-proxy"]);
        assert_eq!(chain_proxy.label(), "chain+proxy");
        let switch_only = FabricSelection::parse("switch-only").unwrap();
        assert_eq!(
            switch_only.args(),
            vec!["--roce-ring", "--roce-switch-only"]
        );
        assert_eq!(FabricSelection::parse("1").unwrap(), ring);
        assert!(FabricSelection::parse("ring,chain").is_err());
        assert!(FabricSelection::parse("bogus").is_err());
        for raw in ["ring", "chain", "ring,proxy", "chain,switch-only"] {
            let args = FabricSelection::parse(raw).unwrap().args();
            assert!(!args.contains(&"--write"));
            assert!(
                args.iter()
                    .any(|a| *a == "--roce-ring" || *a == "--roce-chain")
            );
        }
    }

    #[test]
    fn path_migration_check_warns_for_legacy_paths_and_passes_when_current() {
        let root =
            std::env::temp_dir().join(format!("chaldea-doctor-migration-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let config_dir = root.join("config");
        let state_dir = root.join("state");
        let home = root.join("home");
        std::fs::create_dir_all(&config_dir).unwrap();
        std::fs::create_dir_all(&state_dir).unwrap();
        std::fs::create_dir_all(&home).unwrap();

        std::fs::write(
            config_dir.join("uplink.toml"),
            "[flare_update]\ncore_dir = \"~/data/projects/hyperflare-inference\"\n",
        )
        .unwrap();
        let mut checks = Vec::new();
        check_path_migration_with_home(&config_dir, &state_dir, &home, &mut checks);
        assert_eq!(checks.last().unwrap().name, "path_migration");
        assert_eq!(checks.last().unwrap().status, "warn");
        assert!(
            checks
                .last()
                .unwrap()
                .hint
                .as_deref()
                .is_some_and(|hint| hint.contains("chaldea doctor --fix"))
        );

        std::fs::write(
            config_dir.join("uplink.toml"),
            "[flare_update]\ncore_dir = \"~/hyperflare/repos/hyperflare-inference\"\n",
        )
        .unwrap();
        checks.clear();
        check_path_migration_with_home(&config_dir, &state_dir, &home, &mut checks);
        assert_eq!(checks.last().unwrap().status, "pass");

        std::fs::create_dir_all(home.join(".local/bin")).unwrap();
        std::fs::write(
            home.join(".local/bin/chaldea-flare-update"),
            "CORE_DIR=\"~/data/projects/hyperflare-inference\"\n",
        )
        .unwrap();
        checks.clear();
        check_path_migration_with_home(&config_dir, &state_dir, &home, &mut checks);
        assert_eq!(checks.last().unwrap().status, "warn");

        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn fabric_runner_times_out_when_a_descendant_holds_the_output_pipes() {
        let mut command = Command::new("sh");
        command.args(["-c", "sleep 6 & echo ok"]);
        let started = std::time::Instant::now();
        let error = run_fabric_command(command, Duration::from_secs(1)).unwrap_err();
        assert!(error.contains("timed out"), "{error}");
        assert!(
            started.elapsed() < Duration::from_secs(3),
            "fabric runner waited for a descendant: {:?}",
            started.elapsed()
        );
    }
}
