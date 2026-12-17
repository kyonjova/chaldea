use super::discover::{
    EnvironmentDiscovery, RenderedComfyParams, RenderedConfigParams, RenderedServiceParams,
    discover_environment, render_uplink_toml,
};
use super::doctor::sync_flare_update_peers;
use super::helpers::{
    detect_comfy_defaults, install_comfy_on_peer, install_comfy_stack, install_root_helpers_batch,
    install_systemd_user_unit, offer_install_missing_tools, orbit_host_for_node,
    parse_node_selection, prompt_line, prompt_yes_no, write_executable,
};
use super::*;

/// Optional feature sections that can be added non-destructively when upgrading an existing `uplink.toml`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum UnsetFeature {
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
pub(super) struct ConfigUpgradeReport {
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
pub(super) fn inspect_config_upgrade(table: &toml::Table) -> ConfigUpgradeReport {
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

/// Atomically persist an upgraded `toml::Table` to `uplink.toml` with owner-only `0600`
/// permissions inside a `0700` config directory, creating a `0600` `.bak` backup of any prior file.
pub(super) fn save_upgraded_table(
    config_dir: &Path,
    table: &toml::Table,
) -> Result<Config, Failure> {
    let rendered = toml::to_string_pretty(table)
        .map_err(|e| format!("cannot serialize upgraded uplink.toml: {e}"))?;
    let report = Config::parse_str(&rendered)
        .map_err(|e| format!("upgraded uplink.toml failed validation: {e}"))?;
    let cfg = report.config;

    crate::config::ensure_private_dir_0700(config_dir)?;
    let path = config_dir.join("uplink.toml");

    if path.exists() {
        let backup = config_dir.join("uplink.toml.bak");
        if let Ok(old_bytes) = fs::read(&path) {
            let _ = crate::config::write_atomic_bytes_0600(&backup, &old_bytes);
        }
        println!("Backed up previous config to {}", backup.display());
    }

    crate::config::write_atomic_bytes_0600(&path, rendered.as_bytes())?;
    Ok(cfg)
}

pub(super) fn parse_topology_kind(raw: &str) -> Result<TopologyKind, Failure> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "ring" => Ok(TopologyKind::Ring),
        "chain" => Ok(TopologyKind::Chain),
        "switched" => Ok(TopologyKind::Switched),
        other => {
            Err(format!("invalid topology '{other}' (expected ring, chain, or switched)").into())
        }
    }
}

/// Reject fresh-setup / installer flags that are not executed by non-destructive in-place
/// upgrade, and validate `--topology` upfront BEFORE performing any side effects.
pub(super) fn validate_upgrade_flags(opts: &InitOptions) -> Result<(), Failure> {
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
    if let Some(t) = opts.topology.as_deref() {
        let _ = parse_topology_kind(t)?;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn upgrade_topology_section(
    feat: UnsetFeature,
    disc: &EnvironmentDiscovery,
    opts: &InitOptions,
    interactive: bool,
    existing_cfg: &Config,
    cluster_nodes: &[String],
    table: &mut toml::Table,
    added: &mut Vec<String>,
) -> Result<bool, Failure> {
    let chosen = if interactive {
        if prompt_yes_no(
            &format!("Configure {} ({})?", feat.section_name(), feat.summary()),
            cluster_nodes.len() > 1,
        )? {
            let default_topo = if cluster_nodes.len() >= 3 && !disc.rdma_links.is_empty() {
                0
            } else {
                2
            };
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
            let pick =
                crate::prompt::prompt_select("  CX-7 fabric topology", &choices, default_topo)?;
            let kind = parse_topology_kind(
                &pick.map_or_else(|| choices[default_topo].0.clone(), |i| choices[i].0.clone()),
            )?;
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
                toml::Value::String(existing_cfg.catalog.models_dir.display().to_string()),
            );
        }
        table.insert("topology".into(), toml::Value::Table(topo));
        added.push(format!("[topology] (kind={})", kind.as_str()));
        return Ok(true);
    }
    Ok(false)
}

#[allow(clippy::too_many_arguments)]
fn upgrade_tls_section(
    feat: UnsetFeature,
    config_dir: &Path,
    disc: &EnvironmentDiscovery,
    opts: &InitOptions,
    interactive: bool,
    existing_cfg: &Config,
    table: &mut toml::Table,
    added: &mut Vec<String>,
) -> Result<bool, Failure> {
    let enable_tls = if interactive {
        prompt_yes_no(
            &format!("Configure {} ({})?", feat.section_name(), feat.summary()),
            true,
        )?
    } else {
        opts.tls
    };
    if enable_tls {
        let tls_dir = config_dir.join("tls");
        let existing_cert = tls_dir.join("cert.pem");
        let existing_key = tls_dir.join("key.pem");
        let existing_ca = tls_dir.join("ca.pem");
        let valid_existing = existing_cert.is_file()
            && existing_key.is_file()
            && existing_ca.is_file()
            && tls::load_acceptor(&crate::config::TlsConfig {
                cert: existing_cert.clone(),
                key: existing_key.clone(),
            })
            .is_ok();
        let (cert_path, key_path, detail) = if valid_existing {
            (
                existing_cert,
                existing_key,
                format!("[tls] (reused existing certs in {})", tls_dir.display()),
            )
        } else {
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
            (
                cert.cert_path,
                cert.key_path,
                format!("[tls] (SANs: {})", cert.sans.join(", ")),
            )
        };
        let mut tls_tbl = toml::Table::new();
        tls_tbl.insert(
            "cert".into(),
            toml::Value::String(cert_path.display().to_string()),
        );
        tls_tbl.insert(
            "key".into(),
            toml::Value::String(key_path.display().to_string()),
        );
        table.insert("tls".into(), toml::Value::Table(tls_tbl));
        added.push(detail);
        return Ok(true);
    }
    Ok(false)
}

fn upgrade_notify_section(
    opts: &InitOptions,
    interactive: bool,
    table: &mut toml::Table,
    added: &mut Vec<String>,
) -> Result<bool, Failure> {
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
        added.push("[notify]".to_owned());
        return Ok(true);
    }
    Ok(false)
}

#[allow(clippy::too_many_arguments)]
fn upgrade_openai_section(
    feat: UnsetFeature,
    config_dir: &Path,
    disc: &EnvironmentDiscovery,
    existing_cfg: &Config,
    interactive: bool,
    table: &mut toml::Table,
    added: &mut Vec<String>,
) -> Result<bool, Failure> {
    if interactive
        && prompt_yes_no(
            &format!("Configure {} ({})?", feat.section_name(), feat.summary()),
            false,
        )?
    {
        let listen_raw = prompt_line("  OpenAI router listen address", "0.0.0.0:7979")?;
        let listen = if listen_raw.trim().is_empty() {
            "0.0.0.0:7979".to_owned()
        } else {
            listen_raw.trim().to_owned()
        };
        let port = listen.rsplit_once(':').map(|(_, p)| p).unwrap_or("7979");
        let default_host = existing_cfg
            .public_host
            .as_deref()
            .or(disc.lan_ip.as_deref())
            .unwrap_or("127.0.0.1");
        let default_public_url = format!("http://{default_host}:{port}/v1");
        let public_url = prompt_line("  Operator-facing public URL", &default_public_url)?;
        let require_auth = prompt_yes_no("  Require API key auth on OpenAI router?", true)?;
        let mut openai_tbl = toml::Table::new();
        openai_tbl.insert("enabled".into(), toml::Value::Boolean(true));
        openai_tbl.insert("listen".into(), toml::Value::String(listen));
        if !public_url.trim().is_empty() {
            openai_tbl.insert(
                "public_url".into(),
                toml::Value::String(public_url.trim().to_owned()),
            );
        }
        openai_tbl.insert("require_auth".into(), toml::Value::Boolean(require_auth));
        if require_auth {
            openai_tbl.insert(
                "api_key_env".into(),
                toml::Value::String("CHALDEA_OPENAI_API_KEY".into()),
            );
            let env_path = config_dir.join("uplink.env");
            if prompt_yes_no(
                &format!(
                    "  Generate CHALDEA_OPENAI_API_KEY and write to {} (mode 0600)?",
                    env_path.display()
                ),
                true,
            )? {
                let key = crate::cli::generate_openai_key()?;
                match crate::cli::upsert_env_file(&env_path, "CHALDEA_OPENAI_API_KEY", &key, false)
                {
                    Ok(_) => {
                        println!(
                            "  Wrote CHALDEA_OPENAI_API_KEY to {} (save for clients):",
                            env_path.display()
                        );
                        println!("    CHALDEA_OPENAI_API_KEY={key}");
                    }
                    Err(err) => {
                        println!("  Kept existing CHALDEA_OPENAI_API_KEY ({err}).");
                    }
                }
            }
        }
        let alias = prompt_line(
            "  Optional active-model alias that never triggers hotswap (e.g. 'active', blank to skip)",
            "",
        )?;
        if !alias.trim().is_empty() {
            openai_tbl.insert(
                "active_model_alias".into(),
                toml::Value::String(alias.trim().to_owned()),
            );
        }
        if prompt_yes_no(
            "  Enable on-demand model hotswap ([openai.hotswap]) across saved groups?",
            true,
        )? {
            let include_saved = prompt_yes_no(
                "  Auto-discover all saved Orbit groups (include_saved_groups = true)?",
                true,
            )?;
            let idle_unload: u64 =
                prompt_line("  Idle auto-unload timeout in minutes (0 disables)", "30")?
                    .trim()
                    .parse()
                    .unwrap_or(30);
            let mut hs_tbl = toml::Table::new();
            hs_tbl.insert("enabled".into(), toml::Value::Boolean(true));
            hs_tbl.insert(
                "include_saved_groups".into(),
                toml::Value::Boolean(include_saved),
            );
            hs_tbl.insert("min_dwell_seconds".into(), toml::Value::Integer(60));
            hs_tbl.insert("drain_timeout_seconds".into(), toml::Value::Integer(30));
            hs_tbl.insert("swap_timeout_seconds".into(), toml::Value::Integer(180));
            hs_tbl.insert(
                "idle_unload_minutes".into(),
                toml::Value::Integer(idle_unload as i64),
            );
            openai_tbl.insert("hotswap".into(), toml::Value::Table(hs_tbl));
            added.push("[openai] + [openai.hotswap]".to_owned());
        } else {
            added.push("[openai]".to_owned());
        }
        table.insert("openai".into(), toml::Value::Table(openai_tbl));
        return Ok(true);
    }
    Ok(false)
}

fn upgrade_quiet_hours_section(
    feat: UnsetFeature,
    interactive: bool,
    table: &mut toml::Table,
    added: &mut Vec<String>,
) -> Result<bool, Failure> {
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
        let pick =
            crate::prompt::prompt_select("  Auto-resume mode at window end", &resume_choices, 0)?;
        let resume_mode_str = pick.map(|i| resume_choices[i].0.as_str()).unwrap_or("none");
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
        added.push(format!(
            "[quiet_hours] ({}–{}, resume={})",
            qh_cfg.start_time,
            qh_cfg.end_time,
            qh_cfg.resume_mode.as_str()
        ));
        return Ok(true);
    }
    Ok(false)
}

fn upgrade_ups_section(
    feat: UnsetFeature,
    interactive: bool,
    table: &mut toml::Table,
    added: &mut Vec<String>,
) -> Result<bool, Failure> {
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
        let ups_val =
            toml::Value::try_from(&ups_cfg).map_err(|e| format!("cannot serialize [ups]: {e}"))?;
        table.insert("ups".into(), ups_val);
        added.push(format!(
            "[ups] ({}@{}:{})",
            ups_cfg.ups_name, ups_cfg.host, ups_cfg.port
        ));
        return Ok(true);
    }
    Ok(false)
}

fn upgrade_flare_update_section(
    feat: UnsetFeature,
    disc: &EnvironmentDiscovery,
    interactive: bool,
    table: &mut toml::Table,
    added: &mut Vec<String>,
) -> Result<bool, Failure> {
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
        let build_selene = prompt_yes_no("  Also build & install selene-manager?", true)?;
        let install_agent = prompt_yes_no(
            "  Run `flare agent install` after all builds succeed?",
            true,
        )?;
        let update_recipes = prompt_yes_no(
            "  Also update hyperflare-recipes + uv sync (heliopause/ignition)?",
            true,
        )?;
        let (recipes_nodes, recipes_url, recipes_branch, recipes_dir) = if update_recipes {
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
        let settings =
            crate::flare_update::validate_settings(&crate::flare_update::FlareUpdateSettings {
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
            })?;
        let val = toml::Value::try_from(&settings)
            .map_err(|e| format!("cannot serialize [flare_update]: {e}"))?;
        table.insert("flare_update".into(), val);
        added.push(format!(
            "[flare_update] ({} @ {})",
            settings.core_repo_url, settings.core_branch
        ));
        let peers: Vec<String> = disc
            .nodes
            .iter()
            .map(|(n, _)| n.clone())
            .filter(|n| !crate::sys::is_local_node(n))
            .collect();
        let ssh_cfg: Option<crate::config::SshConfig> =
            table.get("ssh").and_then(|v| v.clone().try_into().ok());
        sync_flare_update_peers(&peers, &disc.nodes, ssh_cfg.as_ref());
        return Ok(true);
    }
    Ok(false)
}

fn upgrade_retention_section(
    feat: UnsetFeature,
    interactive: bool,
    table: &mut toml::Table,
    added: &mut Vec<String>,
) -> Result<bool, Failure> {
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
        added.push("[retention]".to_owned());
        return Ok(true);
    }
    Ok(false)
}

/// Non-destructively upgrade an existing `uplink.toml`: preserve every configured setting,
/// custom section, and unknown future key, bump `schema_version` if needed, and walk only
/// through unset optional features.
pub(super) fn run_init_upgrade(
    config_dir: &Path,
    disc: &EnvironmentDiscovery,
    opts: &InitOptions,
    interactive: bool,
    mut table: toml::Table,
    report: &ConfigUpgradeReport,
    existing_cfg: &Config,
) -> Result<(), Failure> {
    validate_upgrade_flags(opts)?;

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

    for &feat in &report.unset_features {
        changed |= match feat {
            UnsetFeature::Topology => upgrade_topology_section(
                feat,
                disc,
                opts,
                interactive,
                existing_cfg,
                &cluster_nodes,
                &mut table,
                &mut added,
            )?,
            UnsetFeature::Tls => upgrade_tls_section(
                feat,
                config_dir,
                disc,
                opts,
                interactive,
                existing_cfg,
                &mut table,
                &mut added,
            )?,
            UnsetFeature::Notify => {
                upgrade_notify_section(opts, interactive, &mut table, &mut added)?
            }
            UnsetFeature::OpenAi => upgrade_openai_section(
                feat,
                config_dir,
                disc,
                existing_cfg,
                interactive,
                &mut table,
                &mut added,
            )?,
            UnsetFeature::QuietHours => {
                upgrade_quiet_hours_section(feat, interactive, &mut table, &mut added)?
            }
            UnsetFeature::Ups => upgrade_ups_section(feat, interactive, &mut table, &mut added)?,
            UnsetFeature::FlareUpdate => {
                upgrade_flare_update_section(feat, disc, interactive, &mut table, &mut added)?
            }
            UnsetFeature::Retention => {
                upgrade_retention_section(feat, interactive, &mut table, &mut added)?
            }
        };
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
    println!("\nNext steps:");
    println!("  1. Verify environment:  chaldea doctor");
    if changed || opts.install_systemd {
        println!("  2. Apply changes:       chaldea restart");
    }
    Ok(())
}

fn print_init_banner(disc: &EnvironmentDiscovery) {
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
}

/// Inspect an existing `uplink.toml` when `--force` is not set. Returns `Ok(true)` if handled
/// (upgraded or kept unchanged), or `Ok(false)` to continue with fresh setup.
fn maybe_handle_existing_config(
    config_dir: &Path,
    config_path: &Path,
    disc: &EnvironmentDiscovery,
    opts: &InitOptions,
    interactive: bool,
) -> Result<bool, Failure> {
    if !config_path.exists() || opts.force {
        return Ok(false);
    }
    let existing_text = fs::read_to_string(config_path)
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
        let pick = crate::prompt::prompt_select("How should `chaldea init` proceed?", &choices, 0)?;
        let action = pick.map_or(choices[0].0.as_str(), |i| choices[i].0.as_str());
        match action {
            "upgrade" => {
                run_init_upgrade(
                    config_dir,
                    disc,
                    opts,
                    true,
                    existing_table,
                    &report,
                    &existing_cfg,
                )?;
                Ok(true)
            }
            "keep" => {
                println!("Keeping existing {}.", config_path.display());
                Ok(true)
            }
            _ => Ok(false),
        }
    } else {
        run_init_upgrade(
            config_dir,
            disc,
            opts,
            false,
            existing_table,
            &report,
            &existing_cfg,
        )?;
        Ok(true)
    }
}

struct FreshInitAnswers {
    cluster: Option<String>,
    cluster_nodes: Vec<String>,
    topology_kind: TopologyKind,
    enable_tls: bool,
    listen: String,
    public_host: Option<String>,
    models_dir: PathBuf,
    cores_dir: PathBuf,
    ssh_enabled: bool,
    install_systemd: bool,
    pre_start: Vec<String>,
    notify_url: Option<String>,
}

fn collect_fresh_init_answers(
    disc: &EnvironmentDiscovery,
    opts: &InitOptions,
    interactive: bool,
    default_models: PathBuf,
    default_cores: PathBuf,
) -> Result<FreshInitAnswers, Failure> {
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
    let topology_kind = parse_topology_kind(&topo_str)?;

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
        .filter(|n| !crate::sys::is_local_node_with_host(n, &disc.hostname))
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
            None,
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

    Ok(FreshInitAnswers {
        cluster,
        cluster_nodes,
        topology_kind,
        enable_tls,
        listen,
        public_host,
        models_dir,
        cores_dir,
        ssh_enabled,
        install_systemd,
        pre_start,
        notify_url,
    })
}

fn configure_comfy_during_init(
    disc: &EnvironmentDiscovery,
    opts: &InitOptions,
    interactive: bool,
    cluster_nodes: &[String],
    public_host: Option<&str>,
) -> Result<(Option<RenderedComfyParams>, Vec<RenderedServiceParams>), Failure> {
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
            parse_node_selection(spec, cluster_nodes, &disc.hostname)
        } else if interactive && cluster_nodes.len() > 1 {
            let items: Vec<(String, String, bool)> = cluster_nodes
                .iter()
                .map(|n| {
                    let is_local = crate::sys::is_local_node_with_host(n, &disc.hostname);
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
                if crate::sys::is_local_node_with_host(node, &disc.hostname) {
                    println!("  Installing ComfyUI locally on '{node}'...");
                    match install_comfy_stack(
                        &comfy_dir,
                        storage_dir.as_deref(),
                        comfy_port,
                        public_host,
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
            public_url: public_host.map(|h| format!("http://{h}:{detected_comfy_port}")),
            start: vec![comfy_cli.display().to_string(), "start".into()],
            stop: vec![comfy_cli.display().to_string(), "-y".into(), "stop".into()],
            log: detected_comfy_dir.join("comfyui.log"),
            pid_file: detected_comfy_dir.join("comfyui.pid"),
        });
    }

    Ok((comfy_cfg, rendered_services))
}

fn write_fresh_config_and_tls(
    config_dir: &Path,
    config_path: &Path,
    disc: &EnvironmentDiscovery,
    answers: &FreshInitAnswers,
    interactive: bool,
    comfy_cfg: Option<RenderedComfyParams>,
    rendered_services: Vec<RenderedServiceParams>,
) -> Result<(Option<PathBuf>, bool), Failure> {
    crate::config::ensure_private_dir_0700(config_dir)?;
    if config_path.exists() {
        let backup = config_dir.join("uplink.toml.bak");
        if let Ok(old_bytes) = fs::read(config_path) {
            let _ = crate::config::write_atomic_bytes_0600(&backup, &old_bytes);
        }
        println!("Backed up previous config to {}", backup.display());
    }

    let mut tls_cert = None;
    let mut tls_key = None;
    let mut ca_path = None;
    let mut tls_generated = false;
    if answers.enable_tls {
        let tls_dir = config_dir.join("tls");
        let existing_cert = tls_dir.join("cert.pem");
        let existing_key = tls_dir.join("key.pem");
        let existing_ca = tls_dir.join("ca.pem");
        let has_valid_existing_tls = existing_cert.is_file()
            && existing_key.is_file()
            && existing_ca.is_file()
            && tls::load_acceptor(&crate::config::TlsConfig {
                cert: existing_cert.clone(),
                key: existing_key.clone(),
            })
            .is_ok();
        let regenerate = if has_valid_existing_tls {
            if interactive {
                !prompt_yes_no(
                    &format!(
                        "Existing TLS certificates found in {}. Keep existing certs (recommended so Aurora & `chaldea top` stay trusted)?",
                        tls_dir.display()
                    ),
                    true,
                )?
            } else {
                false
            }
        } else {
            true
        };
        if regenerate {
            let mut sans = vec![disc.hostname.clone()];
            if let Some(ip) = &disc.lan_ip {
                sans.push(ip.clone());
            }
            if let Some(pub_h) = &answers.public_host
                && !sans.contains(pub_h)
            {
                sans.push(pub_h.clone());
            }
            // Pass `force = true` whenever regenerating so partial/corrupt `tls/` directories
            // are cleanly replaced instead of failing mid-init.
            let cert = tls::generate_self_signed(config_dir, &sans, 825, true)?;
            println!(
                "Generated TLS CA + leaf certificate in {}/tls/ (SANs: {})",
                config_dir.display(),
                cert.sans.join(", ")
            );
            tls_cert = Some(cert.cert_path);
            tls_key = Some(cert.key_path);
            ca_path = Some(cert.ca_path);
            tls_generated = true;
        } else {
            println!(
                "Preserved existing TLS certificates in {} (use `chaldea tls init --force` to rotate).",
                tls_dir.display()
            );
            tls_cert = Some(existing_cert);
            tls_key = Some(existing_key);
            ca_path = Some(existing_ca);
        }
    }

    let shared_models_mount = (answers.cluster_nodes.len() > 1 && answers.models_dir.is_dir())
        .then(|| answers.models_dir.clone());
    let rendered = render_uplink_toml(&RenderedConfigParams {
        flare: disc
            .flare_path
            .as_ref()
            .map(|p| p.display().to_string())
            .unwrap_or_else(|| "flare".into()),
        cluster: answers.cluster.clone(),
        listen: answers.listen.clone(),
        public_host: answers.public_host.clone(),
        pre_start: answers.pre_start.clone(),
        ssh_enabled: answers.ssh_enabled,
        topology_kind: answers.topology_kind,
        topology_nodes: answers.cluster_nodes.clone(),
        models_dir: answers.models_dir.clone(),
        cores_dir: Some(answers.cores_dir.clone()),
        shared_models_mount,
        tls_cert,
        tls_key,
        astrolabe: disc
            .astrolabe_path
            .as_ref()
            .map(|p| p.display().to_string()),
        hf: disc.hf_path.as_ref().map(|p| p.display().to_string()),
        notify_url: answers.notify_url.clone(),
        comfy: comfy_cfg,
        services: rendered_services,
    });
    crate::config::write_atomic_bytes_0600(config_path, rendered.as_bytes())?;
    // Verify the generated TOML parses cleanly with zero unknown fields or warnings.
    Config::load_strict(config_dir)?;
    println!("Wrote {}", config_path.display());

    Ok((ca_path, tls_generated))
}

#[allow(clippy::too_many_arguments)]
fn print_init_summary(
    config_dir: &Path,
    disc: &EnvironmentDiscovery,
    listen: &str,
    public_host: Option<&str>,
    enable_tls: bool,
    tls_generated: bool,
    keys: &Keys,
    created_secret: Option<&str>,
    unit_path: Option<&Path>,
    ca_path: Option<&Path>,
) {
    let scheme = if enable_tls { "https" } else { "http" };
    let connect_host = public_host
        .or(disc.lan_ip.as_deref())
        .unwrap_or("127.0.0.1");
    let port = listen.rsplit_once(':').map(|(_, p)| p).unwrap_or("7575");
    let connect_url = format!("{scheme}://{connect_host}:{port}");

    let service_active = Command::new("systemctl")
        .args(["--user", "is-active", "--quiet", "chaldea-uplink.service"])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .is_ok_and(|s| s.success());

    println!("\nSetup complete!");
    if let Some(secret) = created_secret {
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
    if service_active {
        println!(
            "  2. Restart Uplink:      chaldea restart   (already running — restart loads updated config/TLS)"
        );
    } else if unit_path.is_some() {
        println!("  2. Start Uplink:        systemctl --user enable --now chaldea-uplink");
    } else {
        println!("  2. Start Uplink:        chaldea uplink --detach");
    }
    println!("  3. Open terminal UI:    chaldea top");
    println!("  4. Edit settings later: chaldea config");
    if let Some(ca) = ca_path {
        if tls_generated && service_active {
            println!(
                "\nIMPORTANT: TLS certificates were regenerated. Restart Uplink (`chaldea restart`) and re-copy {} to any remote Aurora host.",
                ca.display()
            );
        }
        println!("\nRemote / Aurora client environment variables (only needed from another host):");
        println!("  UPLINK_URL={connect_url}");
        if let Some(secret) = created_secret {
            println!("  UPLINK_API_KEY={secret}");
        }
        println!(
            "  NODE_EXTRA_CA_CERTS={}   # copy this ca.pem to the Aurora host so Node.js trusts Chaldea's self-signed HTTPS cert",
            ca.display()
        );
    } else {
        println!("\nRemote / Aurora client environment variables:");
        println!("  UPLINK_URL={connect_url}");
        if let Some(secret) = created_secret {
            println!("  UPLINK_API_KEY={secret}");
        }
    }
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
        .unwrap_or_else(|| home_dir().join("hyperflare/flare-cores"));
    let mut disc = discover_environment(None, None);
    if !opts.yes && !io::stdin().is_terminal() {
        return Err("non-interactive init requires --yes".into());
    }
    let interactive = !opts.yes && io::stdin().is_terminal();

    print_init_banner(&disc);
    if interactive {
        offer_install_missing_tools(&mut disc);
    }

    let config_path = config_dir.join("uplink.toml");
    if maybe_handle_existing_config(config_dir, &config_path, &disc, &opts, interactive)? {
        return Ok(());
    }

    let answers =
        collect_fresh_init_answers(&disc, &opts, interactive, default_models, default_cores)?;
    let (comfy_cfg, rendered_services) = configure_comfy_during_init(
        &disc,
        &opts,
        interactive,
        &answers.cluster_nodes,
        answers.public_host.as_deref(),
    )?;
    let (ca_path, tls_generated) = write_fresh_config_and_tls(
        config_dir,
        &config_path,
        &disc,
        &answers,
        interactive,
        comfy_cfg,
        rendered_services,
    )?;

    let mut keys = Keys::open(config_dir)?;
    let created_secret = if keys.entries().is_empty() {
        Some(keys.create("aurora")?)
    } else {
        None
    };
    let _ = crate::keys::ensure_local_top_key(config_dir)?;

    let unit_path = if answers.install_systemd {
        let p = install_systemd_user_unit(config_dir)?;
        println!("Installed systemd user unit at {}", p.display());
        Some(p)
    } else {
        None
    };

    print_init_summary(
        config_dir,
        &disc,
        &answers.listen,
        answers.public_host.as_deref(),
        answers.enable_tls,
        tls_generated,
        &keys,
        created_secret.as_deref(),
        unit_path.as_deref(),
        ca_path.as_deref(),
    );
    Ok(())
}
