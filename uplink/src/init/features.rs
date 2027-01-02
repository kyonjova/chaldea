//! Optional feature-group prompts for `chaldea init` and non-destructive config upgrades.
//!
//! Fresh onboarding and re-running init share these groups. Each group offers recommended
//! defaults first; declining opens the detailed prompts. Prompt code only builds plain
//! `toml::Table` values; the caller merges the result with `config_doc::save_with_comments` so
//! existing comments and formatting survive.

use super::discover::EnvironmentDiscovery;
use super::helpers::{prompt_line, prompt_yes_no};
use super::wizard::UnsetFeature;
use super::*;
use crate::config::{Config, NotifyConfig, RetentionConfig};
use crate::prompt::{prompt_checkboxes, prompt_secret, prompt_select};

pub(super) const OPENAI_KEY_ENV: &str = "CHALDEA_OPENAI_API_KEY";
pub(super) const NTFY_TOKEN_ENV: &str = "CHALDEA_NTFY_TOKEN";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum FeatureGroup {
    OpenAi,
    Notify,
    QuietHours,
    Ups,
    FlareUpdate,
    Retention,
}

impl FeatureGroup {
    pub(super) const ALL: [Self; 6] = [
        Self::OpenAi,
        Self::Notify,
        Self::QuietHours,
        Self::Ups,
        Self::FlareUpdate,
        Self::Retention,
    ];

    pub(super) fn label(self) -> &'static str {
        match self {
            Self::OpenAi => "OpenAI Router & Hotswap",
            Self::Notify => "Notifications",
            Self::QuietHours => "Quiet Hours",
            Self::Ups => "UPS",
            Self::FlareUpdate => "Flare Update",
            Self::Retention => "Retention",
        }
    }

    fn summary(self) -> &'static str {
        match self {
            Self::OpenAi => {
                "OpenAI-compatible :7979 router, auth key, active alias, hotswap and idle policies"
            }
            Self::Notify => "ntfy topic, env-backed token, event toggles and alert thresholds",
            Self::QuietHours => {
                "scheduled unload window, service handling, drain and resume policy"
            }
            Self::Ups => "NUT host/device, debounce, shutdown and restore policy",
            Self::FlareUpdate => "fleet HyperFlare, recipes and diffusion-recipes update policy",
            Self::Retention => "audit, benchmark, and detached log rotation/retention",
        }
    }

    pub(super) fn from_unset(feature: UnsetFeature) -> Option<Self> {
        match feature {
            UnsetFeature::OpenAi => Some(Self::OpenAi),
            UnsetFeature::Notify => Some(Self::Notify),
            UnsetFeature::QuietHours => Some(Self::QuietHours),
            UnsetFeature::Ups => Some(Self::Ups),
            UnsetFeature::FlareUpdate => Some(Self::FlareUpdate),
            UnsetFeature::Retention => Some(Self::Retention),
            UnsetFeature::Topology | UnsetFeature::Tls => None,
        }
    }
}

/// Show the optional-group checklist. The caller passes already-available groups and whether
/// each starts checked.
pub(super) fn prompt_feature_groups(
    available: &[(FeatureGroup, bool)],
) -> Result<Vec<FeatureGroup>, Failure> {
    if available.is_empty() {
        return Ok(Vec::new());
    }
    let items: Vec<(String, String, bool)> = available
        .iter()
        .map(|(group, checked)| {
            (
                group.label().to_owned(),
                group.summary().to_owned(),
                *checked,
            )
        })
        .collect();
    let picked = prompt_checkboxes(
        "Configure optional groups? (Space toggles, Enter confirms)",
        &items,
    )?;
    Ok(picked
        .into_iter()
        .filter_map(|index| available.get(index).map(|(group, _)| *group))
        .collect())
}

/// Prompt and apply every selected group, returning whether the table changed.
pub(super) fn configure_feature_groups(
    config_dir: &Path,
    disc: &EnvironmentDiscovery,
    opts: &InitOptions,
    existing_cfg: &Config,
    groups: &[FeatureGroup],
    table: &mut toml::Table,
    added: &mut Vec<String>,
) -> Result<bool, Failure> {
    let mut changed = false;
    for group in groups {
        let applied = match group {
            FeatureGroup::OpenAi => configure_openai(config_dir, disc, opts, existing_cfg, table)?,
            FeatureGroup::Notify => configure_notify(config_dir, opts, existing_cfg, table)?,
            FeatureGroup::QuietHours => configure_quiet_hours(existing_cfg, table)?,
            FeatureGroup::Ups => configure_ups(existing_cfg, table)?,
            FeatureGroup::FlareUpdate => configure_flare_update(disc, existing_cfg, table)?,
            FeatureGroup::Retention => configure_retention(existing_cfg, table)?,
        };
        if applied {
            added.push(group.label().to_owned());
            changed = true;
        }
    }
    Ok(changed)
}

fn print_defaults(group: FeatureGroup, lines: &[String]) {
    println!("\n{} — recommended defaults:", group.label());
    for line in lines {
        println!("  {line}");
    }
}

fn ask_defaults(group: FeatureGroup, lines: &[String]) -> Result<bool, Failure> {
    print_defaults(group, lines);
    Ok(prompt_yes_no("Use recommended defaults?", true)?)
}

fn parse_u64(raw: &str, fallback: u64) -> u64 {
    raw.trim().parse().unwrap_or(fallback)
}

fn parse_u16(raw: &str, fallback: u16) -> u16 {
    raw.trim().parse().unwrap_or(fallback)
}

fn ensure_openai_key(config_dir: &Path, ask: bool) -> Result<bool, Failure> {
    ensure_openai_key_with_env(config_dir, ask, std::env::var(OPENAI_KEY_ENV).ok())
}

fn ensure_openai_key_with_env(
    config_dir: &Path,
    ask: bool,
    env_key: Option<String>,
) -> Result<bool, Failure> {
    let env_path = config_dir.join("uplink.env");
    let existing = crate::cli::parse_uplink_env_file(&env_path)
        .entries
        .iter()
        .any(|(key, value)| key == OPENAI_KEY_ENV && !value.is_empty())
        || env_key.is_some_and(|value| !value.trim().is_empty());
    if existing {
        println!("  Keeping existing {OPENAI_KEY_ENV} from uplink.env/environment.");
        return Ok(false);
    }
    if ask
        && !prompt_yes_no(
            &format!(
                "  Generate {OPENAI_KEY_ENV} and write it to {} (mode 0600)?",
                env_path.display()
            ),
            true,
        )?
    {
        return Ok(false);
    }
    let key = crate::cli::generate_openai_key()?;
    match crate::cli::upsert_env_file(&env_path, OPENAI_KEY_ENV, &key, false) {
        Ok(_) => {
            println!(
                "  Wrote {OPENAI_KEY_ENV} to {} (save it for clients):",
                env_path.display()
            );
            println!("    {OPENAI_KEY_ENV}={key}");
            Ok(true)
        }
        Err(error) => {
            println!("  Kept existing {OPENAI_KEY_ENV} ({error}).");
            Ok(false)
        }
    }
}

fn openai_public_url(existing_cfg: &Config, disc: &EnvironmentDiscovery, listen: &str) -> String {
    let port = listen
        .rsplit_once(':')
        .map(|(_, port)| port)
        .unwrap_or("7979");
    let host = existing_cfg
        .public_host
        .as_deref()
        .or(disc.lan_ip.as_deref())
        .unwrap_or("127.0.0.1");
    format!("http://{host}:{port}/v1")
}

fn openai_recommended_table(
    config_dir: &Path,
    disc: &EnvironmentDiscovery,
    existing_cfg: &Config,
) -> Result<toml::Table, Failure> {
    openai_recommended_table_with_env(
        config_dir,
        disc,
        existing_cfg,
        std::env::var(OPENAI_KEY_ENV).ok(),
    )
}

fn openai_recommended_table_with_env(
    config_dir: &Path,
    disc: &EnvironmentDiscovery,
    existing_cfg: &Config,
    env_key: Option<String>,
) -> Result<toml::Table, Failure> {
    ensure_openai_key_with_env(config_dir, false, env_key)?;
    let listen = "0.0.0.0:7979";
    let mut openai = toml::Table::new();
    openai.insert("enabled".into(), toml::Value::Boolean(true));
    openai.insert("listen".into(), toml::Value::String(listen.to_owned()));
    openai.insert(
        "public_url".into(),
        toml::Value::String(openai_public_url(existing_cfg, disc, listen)),
    );
    openai.insert("require_auth".into(), toml::Value::Boolean(true));
    openai.insert(
        "api_key_env".into(),
        toml::Value::String(OPENAI_KEY_ENV.to_owned()),
    );
    openai.insert(
        "active_model_alias".into(),
        toml::Value::String("active".to_owned()),
    );
    openai.insert("include_http_services".into(), toml::Value::Boolean(false));
    openai.insert(
        "max_body_bytes".into(),
        toml::Value::Integer(i64::from(
            crate::config::DEFAULT_OPENAI_MAX_BODY_BYTES as u32,
        )),
    );
    openai.insert("connect_timeout_seconds".into(), toml::Value::Integer(10));

    let mut hotswap = toml::Table::new();
    hotswap.insert("enabled".into(), toml::Value::Boolean(true));
    hotswap.insert("include_saved_groups".into(), toml::Value::Boolean(true));
    hotswap.insert("min_dwell_seconds".into(), toml::Value::Integer(60));
    hotswap.insert("drain_timeout_seconds".into(), toml::Value::Integer(30));
    hotswap.insert("swap_timeout_seconds".into(), toml::Value::Integer(180));
    hotswap.insert("max_waiters".into(), toml::Value::Integer(16));
    hotswap.insert("idle_return_seconds".into(), toml::Value::Integer(600));
    hotswap.insert("idle_unload_minutes".into(), toml::Value::Integer(30));
    hotswap.insert(
        "idle_unload_action".into(),
        toml::Value::String("stop".to_owned()),
    );
    hotswap.insert(
        "idle_unload_sleep_level".into(),
        toml::Value::String("auto".to_owned()),
    );
    hotswap.insert("max_loaded_groups".into(), toml::Value::Integer(0));
    openai.insert("hotswap".into(), toml::Value::Table(hotswap));
    Ok(openai)
}

fn prompt_openai_custom(
    config_dir: &Path,
    disc: &EnvironmentDiscovery,
    existing_cfg: &Config,
) -> Result<toml::Table, Failure> {
    let listen = prompt_line("  OpenAI router listen address", "0.0.0.0:7979")?;
    let listen = if listen.trim().is_empty() {
        "0.0.0.0:7979".to_owned()
    } else {
        listen.trim().to_owned()
    };
    let public_url = prompt_line(
        "  Operator-facing public URL",
        &openai_public_url(existing_cfg, disc, &listen),
    )?;
    let require_auth = prompt_yes_no("  Require API key auth on OpenAI router?", true)?;
    let mut openai = toml::Table::new();
    openai.insert("enabled".into(), toml::Value::Boolean(true));
    openai.insert("listen".into(), toml::Value::String(listen));
    if !public_url.trim().is_empty() {
        openai.insert(
            "public_url".into(),
            toml::Value::String(public_url.trim().to_owned()),
        );
    }
    openai.insert("require_auth".into(), toml::Value::Boolean(require_auth));
    if require_auth {
        openai.insert(
            "api_key_env".into(),
            toml::Value::String(OPENAI_KEY_ENV.to_owned()),
        );
        ensure_openai_key(config_dir, true)?;
    }
    let alias = prompt_line(
        "  Optional active-model alias that never triggers hotswap (blank to skip)",
        "active",
    )?;
    if !alias.trim().is_empty() {
        openai.insert(
            "active_model_alias".into(),
            toml::Value::String(alias.trim().to_owned()),
        );
    }
    if prompt_yes_no(
        "  Include kind=http auxiliary services in the router?",
        false,
    )? {
        openai.insert("include_http_services".into(), toml::Value::Boolean(true));
    }
    let max_body: u64 = parse_u64(
        &prompt_line("  Maximum request body in bytes", "33554432")?,
        33_554_432,
    );
    openai.insert(
        "max_body_bytes".into(),
        toml::Value::Integer(max_body as i64),
    );
    let connect_timeout: u64 = parse_u64(
        &prompt_line("  Upstream connect timeout in seconds", "10")?,
        10,
    );
    openai.insert(
        "connect_timeout_seconds".into(),
        toml::Value::Integer(connect_timeout as i64),
    );

    if prompt_yes_no("  Enable on-demand model hotswap ([openai.hotswap])?", true)? {
        let include_saved = prompt_yes_no(
            "  Auto-discover all saved Orbit groups (include_saved_groups = true)?",
            true,
        )?;
        let mut hotswap = toml::Table::new();
        hotswap.insert("enabled".into(), toml::Value::Boolean(true));
        hotswap.insert(
            "include_saved_groups".into(),
            toml::Value::Boolean(include_saved),
        );
        if !include_saved {
            let raw = prompt_line(
                "  Comma-separated saved group names allowed for hotswap (blank for none)",
                "",
            )?;
            let groups: Vec<toml::Value> = raw
                .split(',')
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(|s| toml::Value::String(s.to_owned()))
                .collect();
            if !groups.is_empty() {
                hotswap.insert("allowed_groups".into(), toml::Value::Array(groups));
            }
        }
        let raw = prompt_line(
            "  Comma-separated saved group names excluded from hotswap/idle unload (optional)",
            "",
        )?;
        let excluded: Vec<toml::Value> = raw
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|s| toml::Value::String(s.to_owned()))
            .collect();
        if !excluded.is_empty() {
            hotswap.insert("exclude_groups".into(), toml::Value::Array(excluded));
        }
        let raw = prompt_line(
            "  Requested-model to saved-group aliases as name=group pairs, comma-separated (optional)",
            "",
        )?;
        let mut model_map = toml::Table::new();
        for item in raw.split(',') {
            if let Some((key, value)) = item.split_once('=') {
                let key = key.trim();
                let value = value.trim();
                if !key.is_empty() && !value.is_empty() {
                    model_map.insert(key.to_owned(), toml::Value::String(value.to_owned()));
                }
            }
        }
        if !model_map.is_empty() {
            hotswap.insert("model_map".into(), toml::Value::Table(model_map));
        }
        hotswap.insert(
            "min_dwell_seconds".into(),
            toml::Value::Integer(
                parse_u64(&prompt_line("  Minimum dwell seconds", "60")?, 60) as i64,
            ),
        );
        hotswap.insert(
            "drain_timeout_seconds".into(),
            toml::Value::Integer(parse_u64(
                &prompt_line("  Drain timeout seconds (0 disables draining)", "30")?,
                30,
            ) as i64),
        );
        hotswap.insert(
            "swap_timeout_seconds".into(),
            toml::Value::Integer(
                parse_u64(&prompt_line("  Swap timeout seconds", "180")?, 180) as i64,
            ),
        );
        hotswap.insert(
            "max_waiters".into(),
            toml::Value::Integer(
                parse_u64(&prompt_line("  Maximum coalesced waiters", "16")?, 16) as i64,
            ),
        );
        let idle_return_group = prompt_line(
            "  Idle-return saved group (blank to disable idle return)",
            "",
        )?;
        if !idle_return_group.trim().is_empty() {
            hotswap.insert(
                "idle_return_group".into(),
                toml::Value::String(idle_return_group.trim().to_owned()),
            );
        }
        hotswap.insert(
            "idle_return_seconds".into(),
            toml::Value::Integer(parse_u64(
                &prompt_line("  Idle-return delay seconds (0 disables)", "600")?,
                600,
            ) as i64),
        );
        hotswap.insert(
            "idle_unload_minutes".into(),
            toml::Value::Integer(parse_u64(
                &prompt_line("  Idle unload timeout minutes (0 disables)", "30")?,
                30,
            ) as i64),
        );
        let action_choices = vec![
            ("stop".to_owned(), "stop the idle group".to_owned()),
            (
                "sleep".to_owned(),
                "put the idle group into Helios GPU sleep (groups need --wake-on-request)"
                    .to_owned(),
            ),
        ];
        let action_pick = prompt_select("  Idle unload action", &action_choices, 0)?;
        let action = action_choices
            .get(action_pick.unwrap_or(0))
            .map_or("stop", |(value, _)| value.as_str());
        hotswap.insert(
            "idle_unload_action".into(),
            toml::Value::String(action.to_owned()),
        );
        let level_choices = vec![
            (
                "auto".to_owned(),
                "level 2 on unified memory, level 1 otherwise".to_owned(),
            ),
            (
                "1".to_owned(),
                "host-RAM backed sleep (discrete GPUs only)".to_owned(),
            ),
            (
                "2".to_owned(),
                "unmap VMM backing and reload from local core on wake".to_owned(),
            ),
        ];
        let level_pick = prompt_select("  Idle sleep level", &level_choices, 0)?;
        let level = level_choices
            .get(level_pick.unwrap_or(0))
            .map_or("auto", |(value, _)| value.as_str());
        hotswap.insert(
            "idle_unload_sleep_level".into(),
            toml::Value::String(level.to_owned()),
        );
        hotswap.insert(
            "max_loaded_groups".into(),
            toml::Value::Integer(parse_u64(
                &prompt_line("  Maximum loaded groups (0 = unlimited)", "0")?,
                0,
            ) as i64),
        );
        openai.insert("hotswap".into(), toml::Value::Table(hotswap));
    }
    Ok(openai)
}

fn configure_openai(
    config_dir: &Path,
    disc: &EnvironmentDiscovery,
    _opts: &InitOptions,
    existing_cfg: &Config,
    table: &mut toml::Table,
) -> Result<bool, Failure> {
    let defaults = vec![
        "listen = 0.0.0.0:7979; public_url derived from public_host/LAN IP".to_owned(),
        format!("require_auth = true; API key env = {OPENAI_KEY_ENV}"),
        "active alias = active; include_http_services = false; body limit 32 MiB".to_owned(),
        "hotswap enabled; all saved groups included; idle unload 30m action=stop level=auto"
            .to_owned(),
        "dwell 60s; drain 30s; swap 180s; max waiters 16; max loaded groups unlimited".to_owned(),
    ];
    let openai = if ask_defaults(FeatureGroup::OpenAi, &defaults)? {
        openai_recommended_table(config_dir, disc, existing_cfg)?
    } else {
        prompt_openai_custom(config_dir, disc, existing_cfg)?
    };
    table.insert("openai".into(), toml::Value::Table(openai));
    Ok(true)
}

fn notify_recommended_events() -> [bool; 9] {
    [true, true, true, true, true, true, true, true, true]
}

fn configure_notify(
    config_dir: &Path,
    opts: &InitOptions,
    existing_cfg: &Config,
    table: &mut toml::Table,
) -> Result<bool, Failure> {
    let default_url = existing_cfg
        .notify
        .ntfy_url
        .as_deref()
        .or(opts.notify_url.as_deref())
        .unwrap_or("");
    let url = prompt_line(
        "  ntfy topic URL (e.g. https://ntfy.example/chaldea; blank leaves notifications unchanged/disabled)",
        default_url,
    )?;
    let url = url.trim();
    if url.is_empty() {
        println!("  Notifications left disabled (no ntfy_url).");
        return Ok(false);
    }
    let url = crate::notify::validate_ntfy_topic_url(url)?;
    let env_path = config_dir.join("uplink.env");
    let has_env_token = crate::cli::parse_uplink_env_file(&env_path)
        .entries
        .iter()
        .any(|(key, value)| key == NTFY_TOKEN_ENV && !value.is_empty());
    if let Some(raw_token) = prompt_secret(
        "  ntfy Bearer token (raw token, without 'Bearer ' prefix)",
        has_env_token,
    )? {
        if crate::notify::has_bearer_prefix(&raw_token) {
            println!("  Stripped redundant 'Bearer ' prefix from ntfy token.");
        }
        let token = crate::notify::normalize_bearer_token(&raw_token);
        if !token.is_empty() {
            crate::cli::upsert_env_file(&env_path, NTFY_TOKEN_ENV, token, true)?;
            println!("  Wrote {NTFY_TOKEN_ENV} to {}.", env_path.display());
        }
    }
    let defaults = vec![
        format!("ntfy_url = {url}; token env = {NTFY_TOKEN_ENV} (stored in uplink.env)"),
        "all event toggles enabled; node unreachable threshold 30s; low-memory threshold 6 GiB"
            .to_owned(),
    ];
    let (events, unreachable, low_memory) = if ask_defaults(FeatureGroup::Notify, &defaults)? {
        (notify_recommended_events(), 30, 6)
    } else {
        let events = [
            prompt_yes_no("  Alert on start/switch failure?", true)?,
            prompt_yes_no("  Alert on unexpected serving exit?", true)?,
            prompt_yes_no("  Alert on download completion?", true)?,
            prompt_yes_no(
                "  Alert when maintenance needs reboot review / fails?",
                true,
            )?,
            prompt_yes_no("  Alert on GPU thermal throttling?", true)?,
            prompt_yes_no("  Alert on node unreachable?", true)?,
            prompt_yes_no("  Alert on low unified memory?", true)?,
            prompt_yes_no("  Alert on Quiet Hours unload/resume?", true)?,
            prompt_yes_no("  Alert on UPS events?", true)?,
        ];
        let unreachable = parse_u64(
            &prompt_line("  Node unreachable threshold in seconds", "30")?,
            30,
        );
        let low_memory = parse_u64(&prompt_line("  Low-memory threshold in GiB", "6")?, 6);
        (events, unreachable, low_memory)
    };
    let mut notify = toml::Table::new();
    notify.insert("ntfy_url".into(), toml::Value::String(url.to_owned()));
    notify.insert(
        "token_env".into(),
        toml::Value::String(NTFY_TOKEN_ENV.to_owned()),
    );
    for (key, value) in [
        ("on_start_failure", events[0]),
        ("on_unexpected_exit", events[1]),
        ("on_download_complete", events[2]),
        ("on_maintenance_ready", events[3]),
        ("on_thermal_throttle", events[4]),
        ("on_node_unreachable", events[5]),
        ("on_low_memory", events[6]),
        ("on_quiet_hours", events[7]),
        ("on_ups", events[8]),
    ] {
        notify.insert(key.into(), toml::Value::Boolean(value));
    }
    notify.insert(
        "node_unreachable_after_seconds".into(),
        toml::Value::Integer(unreachable as i64),
    );
    notify.insert(
        "low_memory_gib".into(),
        toml::Value::Integer(low_memory as i64),
    );
    table.insert("notify".into(), toml::Value::Table(notify));

    let preview_cfg = NotifyConfig {
        ntfy_url: Some(url.to_owned()),
        token_env: Some(NTFY_TOKEN_ENV.to_owned()),
        ..NotifyConfig::default()
    };
    offer_notify_test(config_dir, &preview_cfg)?;
    Ok(true)
}

/// Synchronously run `notify::send_test` while resolving `token_env` from `<config_dir>/uplink.env`
/// first and falling back to the current process environment.
pub(super) fn send_notify_test_sync(
    config_dir: &Path,
    notify_cfg: &NotifyConfig,
) -> Result<crate::notify::NotifyTestOutcome, String> {
    let env_map: BTreeMap<String, String> =
        crate::cli::parse_uplink_env_file(&config_dir.join("uplink.env"))
            .entries
            .into_iter()
            .collect();
    let run = || async {
        crate::notify::send_test_with_env_lookup(notify_cfg, None, None, |var| {
            crate::cli::lookup_env_file_first(&env_map, var)
        })
        .await
    };
    match tokio::runtime::Handle::try_current() {
        Ok(handle) if handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread => {
            tokio::task::block_in_place(|| handle.block_on(run()))
        }
        Ok(_) => std::thread::scope(|scope| {
            scope
                .spawn(|| {
                    let runtime = tokio::runtime::Builder::new_current_thread()
                        .enable_all()
                        .build()
                        .map_err(|err| format!("cannot start notify test runtime: {err}"))?;
                    runtime.block_on(run())
                })
                .join()
                .map_err(|_| "notify test thread panicked".to_owned())?
        }),
        Err(_) => {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .map_err(|err| format!("cannot start notify test runtime: {err}"))?;
            runtime.block_on(run())
        }
    }
}

/// Interactively offer to send a test `ntfy` push immediately after configuring `[notify]`.
pub(super) fn offer_notify_test(
    config_dir: &Path,
    notify_cfg: &NotifyConfig,
) -> Result<(), Failure> {
    if prompt_yes_no("  Send a test ntfy notification now?", true)? {
        match send_notify_test_sync(config_dir, notify_cfg) {
            Ok(outcome) => {
                println!(
                    "  Test notification sent to {} ({} ms).",
                    outcome.ntfy_url_redacted, outcome.latency_ms
                );
            }
            Err(err) => {
                eprintln!(
                    "  Warning: test notification failed ({err}); you can retry later with `chaldea doctor --test-notify`."
                );
            }
        }
    }
    Ok(())
}

fn recommended_quiet_hours() -> crate::quiet_hours::QuietHoursConfig {
    crate::quiet_hours::QuietHoursConfig {
        enabled: true,
        ..crate::quiet_hours::QuietHoursConfig::default()
    }
}

fn configure_quiet_hours(existing_cfg: &Config, table: &mut toml::Table) -> Result<bool, Failure> {
    let current = &existing_cfg.quiet_hours;
    let defaults = vec![
        format!(
            "window {}–{} local, all days; enabled = true",
            current.start_time, current.end_time
        ),
        "stop services = true; purge caches = false; drain 120s; force after drain = false"
            .to_owned(),
        "resume mode = none; resume services = false".to_owned(),
    ];
    let qh_cfg = if ask_defaults(FeatureGroup::QuietHours, &defaults)? {
        recommended_quiet_hours()
    } else {
        let day_labels = crate::quiet_hours::Weekday::ALL
            .iter()
            .map(|day| {
                (
                    day.label().to_owned(),
                    "quiet hours active".to_owned(),
                    true,
                )
            })
            .collect::<Vec<_>>();
        let picked = prompt_checkboxes("  Quiet Hours days", &day_labels)?;
        let days: Vec<_> = picked
            .into_iter()
            .filter_map(|index| crate::quiet_hours::Weekday::ALL.get(index).copied())
            .collect();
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
        let pick = prompt_select("  Auto-resume mode at window end", &resume_choices, 0)?;
        let resume_mode_str = resume_choices
            .get(pick.unwrap_or(0))
            .map_or("none", |(value, _)| value.as_str());
        let resume_mode = match resume_mode_str {
            "last_running" => crate::quiet_hours::ResumeMode::LastRunning,
            "saved_groups" => crate::quiet_hours::ResumeMode::SavedGroups,
            _ => crate::quiet_hours::ResumeMode::None,
        };
        let resume_groups = if resume_mode_str == "saved_groups" {
            prompt_line(
                "  Comma-separated saved group name(s) to start at end_time",
                "",
            )?
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .collect()
        } else {
            Vec::new()
        };
        crate::quiet_hours::QuietHoursConfig {
            enabled: true,
            days,
            start_time: start_time.trim().to_owned(),
            end_time: end_time.trim().to_owned(),
            stop_services: prompt_yes_no("  Stop services during Quiet Hours?", true)?,
            purge_caches: prompt_yes_no(
                "  Run pre_start cache purge helper after unloading?",
                false,
            )?,
            drain_timeout_seconds: parse_u64(&prompt_line("  Drain timeout seconds", "120")?, 120),
            force_after_drain: prompt_yes_no(
                "  Force-stop after drain timeout if requests remain?",
                false,
            )?,
            resume_mode,
            resume_groups,
            resume_services: prompt_yes_no("  Restart services at window end?", false)?,
        }
    }
    .normalize_and_validate()
    .map_err(|error| format!("invalid Quiet Hours settings: {error}"))?;
    let value = toml::Value::try_from(&qh_cfg)
        .map_err(|error| format!("cannot serialize [quiet_hours]: {error}"))?;
    if let toml::Value::Table(qh) = value {
        table.insert("quiet_hours".into(), toml::Value::Table(qh));
        return Ok(true);
    }
    Err("cannot serialize [quiet_hours] as a table".into())
}

fn recommended_ups() -> crate::ups::UpsConfig {
    crate::ups::UpsConfig {
        enabled: true,
        ..crate::ups::UpsConfig::default()
    }
}

fn configure_ups(existing_cfg: &Config, table: &mut toml::Table) -> Result<bool, Failure> {
    let current = &existing_cfg.ups;
    let defaults = vec![
        format!(
            "enabled = true; host {}; port {}; device {}",
            current.host, current.port, current.ups_name
        ),
        "poll every 5s; debounce 10s; unload on battery = true".to_owned(),
        "shutdown after 300s; low battery 20%; restore mode stay_idle; settle 60s".to_owned(),
    ];
    let ups_cfg = if ask_defaults(FeatureGroup::Ups, &defaults)? {
        recommended_ups()
    } else {
        let host = prompt_line("  NUT upsd host/IP (e.g. 192.0.2.50)", "127.0.0.1")?;
        let port = parse_u16(&prompt_line("  NUT upsd port", "3493")?, 3493);
        let ups_name = prompt_line("  NUT UPS name (from ups.conf)", "cyberpower")?;
        let restore_choices = vec![
            (
                "stay_idle".to_owned(),
                "cancel shutdown countdown and stay unloaded".to_owned(),
            ),
            (
                "resume_last".to_owned(),
                "restore groups unloaded during the outage after stable mains".to_owned(),
            ),
        ];
        let pick = prompt_select("  On mains restore", &restore_choices, 0)?;
        let on_restore = match restore_choices
            .get(pick.unwrap_or(0))
            .map_or("stay_idle", |(value, _)| value.as_str())
        {
            "resume_last" => crate::ups::UpsRestoreMode::ResumeLast,
            _ => crate::ups::UpsRestoreMode::StayIdle,
        };
        crate::ups::UpsConfig {
            enabled: true,
            host: host.trim().to_owned(),
            port,
            ups_name: ups_name.trim().to_owned(),
            poll_interval_seconds: parse_u64(
                &prompt_line("  Poll interval seconds (2..=60)", "5")?,
                5,
            ),
            debounce_seconds: parse_u64(&prompt_line("  Battery debounce seconds", "10")?, 10),
            unload_on_battery: prompt_yes_no("  Unload on battery after debounce?", true)?,
            shutdown_after_seconds: parse_u64(
                &prompt_line(
                    "  Seconds on battery before auto-shutdown (0 = unload only)",
                    "300",
                )?,
                300,
            ),
            low_battery_pct: parse_u64(
                &prompt_line("  Low battery % (0 disables immediate shutdown)", "20")?,
                20,
            ) as u8,
            on_restore,
            restore_settle_seconds: parse_u64(
                &prompt_line("  Mains restore settle seconds", "60")?,
                60,
            ),
        }
    };
    if !crate::ups::UpsConfig::is_valid_ups_name(&ups_cfg.ups_name) {
        return Err(format!("invalid NUT ups_name '{}'", ups_cfg.ups_name).into());
    }
    let value = toml::Value::try_from(&ups_cfg)
        .map_err(|error| format!("cannot serialize [ups]: {error}"))?;
    if let toml::Value::Table(ups) = value {
        table.insert("ups".into(), toml::Value::Table(ups));
        return Ok(true);
    }
    Err("cannot serialize [ups] as a table".into())
}

fn recommended_flare_update() -> Result<crate::flare_update::FlareUpdateSettings, Failure> {
    let settings = crate::flare_update::FlareUpdateSettings {
        enabled: true,
        ..crate::flare_update::FlareUpdateSettings::default()
    };
    crate::flare_update::validate_settings(&settings)?;
    Ok(settings)
}

fn configure_flare_update(
    disc: &EnvironmentDiscovery,
    existing_cfg: &Config,
    table: &mut toml::Table,
) -> Result<bool, Failure> {
    let base = crate::flare_update::FlareUpdateSettings::default();
    let defaults = vec![
        format!(
            "core {} @ {} in {}",
            base.core_repo_url, base.core_branch, base.core_dir
        ),
        "flare selene verification and flare-agent install = true".to_owned(),
        format!(
            "recipes {} @ {} in {} (nodes={}); diffusion recipes = disabled",
            base.recipes_repo_url,
            base.recipes_branch,
            base.recipes_dir,
            base.recipes_nodes.as_str()
        ),
    ];
    let settings = if ask_defaults(FeatureGroup::FlareUpdate, &defaults)? {
        recommended_flare_update()?
    } else {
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
        let build_selene = prompt_yes_no(
            "  Verify/build Selene (built into `flare selene` on v0.8.0+; standalone on older checkouts)?",
            true,
        )?;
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
            let url = prompt_line(
                "  hyperflare-recipes git URL",
                crate::flare_update::DEFAULT_RECIPES_REPO_URL,
            )?;
            let branch = prompt_line(
                "  hyperflare-recipes branch",
                crate::flare_update::DEFAULT_RECIPES_BRANCH,
            )?;
            let dir = prompt_line(
                "  hyperflare-recipes checkout directory",
                crate::flare_update::DEFAULT_RECIPES_DIR,
            )?;
            (scope, url, branch, dir)
        } else {
            (
                crate::flare_update::RecipesNodeScope::All,
                crate::flare_update::DEFAULT_RECIPES_REPO_URL.to_owned(),
                crate::flare_update::DEFAULT_RECIPES_BRANCH.to_owned(),
                crate::flare_update::DEFAULT_RECIPES_DIR.to_owned(),
            )
        };
        let update_diffusion = prompt_yes_no("  Also update hyperflare-diffusion-recipes?", false)?;
        let (diffusion_url, diffusion_branch, diffusion_dir) = if update_diffusion {
            (
                prompt_line(
                    "  hyperflare-diffusion-recipes git URL",
                    &base.diffusion_recipes_repo_url,
                )?,
                prompt_line(
                    "  hyperflare-diffusion-recipes branch",
                    &base.diffusion_recipes_branch,
                )?,
                prompt_line(
                    "  hyperflare-diffusion-recipes checkout directory",
                    &base.diffusion_recipes_dir,
                )?,
            )
        } else {
            (
                base.diffusion_recipes_repo_url.clone(),
                base.diffusion_recipes_branch.clone(),
                base.diffusion_recipes_dir.clone(),
            )
        };
        let timeout = parse_u64(
            &prompt_line("  Per-node build timeout seconds (60..=7200)", "1800")?,
            1800,
        );
        let settings = crate::flare_update::FlareUpdateSettings {
            enabled: true,
            channel: crate::flare_update::FlareUpdateChannel::Source,
            target_version: None,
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
            update_diffusion_recipes: update_diffusion,
            diffusion_recipes_dir: diffusion_dir,
            diffusion_recipes_repo_url: diffusion_url,
            diffusion_recipes_branch: diffusion_branch,
            build_timeout_seconds: timeout,
        };
        crate::flare_update::validate_settings(&settings)?;
        settings
    };
    let value = toml::Value::try_from(&settings)
        .map_err(|error| format!("cannot serialize [flare_update]: {error}"))?;
    if let toml::Value::Table(flare_update) = value {
        table.insert("flare_update".into(), toml::Value::Table(flare_update));
    } else {
        return Err("cannot serialize [flare_update] as a table".into());
    }
    let peers: Vec<String> = disc
        .nodes
        .iter()
        .map(|(name, _)| name.clone())
        .filter(|name| !crate::sys::is_local_node(name))
        .collect();
    let ssh_cfg: Option<crate::config::SshConfig> = table
        .get("ssh")
        .and_then(|value| value.clone().try_into().ok());
    super::doctor::sync_flare_update_peers(&peers, &disc.nodes, ssh_cfg.as_ref());
    let _ = existing_cfg;
    Ok(true)
}

fn recommended_retention() -> RetentionConfig {
    RetentionConfig::default()
}

fn configure_retention(existing_cfg: &Config, table: &mut toml::Table) -> Result<bool, Failure> {
    let base = RetentionConfig::default();
    let defaults = vec![
        format!(
            "audit max {} bytes / keep {} / retain {} days",
            base.audit_max_bytes, base.audit_keep_files, base.audit_retention_days
        ),
        format!(
            "benchmark keep {} / retain {} days; log max {} bytes / keep {}",
            base.benchmark_keep_files,
            base.benchmark_retention_days,
            base.log_max_bytes,
            base.log_keep_files
        ),
    ];
    let retention = if ask_defaults(FeatureGroup::Retention, &defaults)? {
        recommended_retention()
    } else {
        let current = &existing_cfg.retention;
        RetentionConfig {
            audit_max_bytes: parse_u64(
                &prompt_line("  Audit max bytes", &current.audit_max_bytes.to_string())?,
                current.audit_max_bytes,
            ),
            audit_keep_files: parse_u64(
                &prompt_line("  Audit keep files", &current.audit_keep_files.to_string())?,
                current.audit_keep_files as u64,
            ) as usize,
            audit_retention_days: parse_u64(
                &prompt_line(
                    "  Audit retention days (0 keeps archives by size/count only)",
                    &current.audit_retention_days.to_string(),
                )?,
                current.audit_retention_days,
            ),
            benchmark_keep_files: parse_u64(
                &prompt_line(
                    "  Benchmark keep files",
                    &current.benchmark_keep_files.to_string(),
                )?,
                current.benchmark_keep_files as u64,
            ) as usize,
            benchmark_retention_days: parse_u64(
                &prompt_line(
                    "  Benchmark retention days",
                    &current.benchmark_retention_days.to_string(),
                )?,
                current.benchmark_retention_days,
            ),
            log_max_bytes: parse_u64(
                &prompt_line(
                    "  Detached log max bytes",
                    &current.log_max_bytes.to_string(),
                )?,
                current.log_max_bytes,
            ),
            log_keep_files: parse_u64(
                &prompt_line(
                    "  Detached log keep files",
                    &current.log_keep_files.to_string(),
                )?,
                current.log_keep_files as u64,
            ) as usize,
        }
    };
    let value = toml::Value::try_from(&retention)
        .map_err(|error| format!("cannot serialize [retention]: {error}"))?;
    if let toml::Value::Table(retention) = value {
        table.insert("retention".into(), toml::Value::Table(retention));
        return Ok(true);
    }
    Err("cannot serialize [retention] as a table".into())
}

/// Non-interactive upgrade compatibility: write `[notify]` with the supplied URL and defaults.
pub(super) fn apply_notify_url(url: &str, table: &mut toml::Table) -> Result<bool, Failure> {
    if url.trim().is_empty() {
        return Ok(false);
    }
    let url = crate::notify::validate_ntfy_topic_url(url)?;
    let notify = NotifyConfig {
        ntfy_url: Some(url.clone()),
        ..NotifyConfig::default()
    };
    let mut out = toml::Table::new();
    out.insert("ntfy_url".into(), toml::Value::String(url));
    for (key, value) in [
        ("on_start_failure", notify.on_start_failure),
        ("on_unexpected_exit", notify.on_unexpected_exit),
        ("on_download_complete", notify.on_download_complete),
        ("on_maintenance_ready", notify.on_maintenance_ready),
        ("on_thermal_throttle", notify.on_thermal_throttle),
        ("on_node_unreachable", notify.on_node_unreachable),
        ("on_low_memory", notify.on_low_memory),
        ("on_quiet_hours", notify.on_quiet_hours),
        ("on_ups", notify.on_ups),
    ] {
        out.insert(key.into(), toml::Value::Boolean(value));
    }
    out.insert(
        "node_unreachable_after_seconds".into(),
        toml::Value::Integer(notify.node_unreachable_after_seconds as i64),
    );
    out.insert(
        "low_memory_gib".into(),
        toml::Value::Integer(notify.low_memory_gib as i64),
    );
    table.insert("notify".into(), toml::Value::Table(out));
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn recommended_group_tables_validate_together() {
        let dir = std::env::temp_dir().join(format!(
            "chaldea-init-features-{}-{}",
            std::process::id(),
            crate::util::now_millis()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let disc = super::super::discover::discover_environment(None, None);
        let existing = Config::default();
        let openai = openai_recommended_table_with_env(&dir, &disc, &existing, None).unwrap();
        let quiet = recommended_quiet_hours().normalize_and_validate().unwrap();
        let ups = recommended_ups();
        assert!(crate::ups::UpsConfig::is_valid_ups_name(&ups.ups_name));
        let flare = recommended_flare_update().unwrap();
        let retention = recommended_retention();
        let mut table = toml::Table::new();
        table.insert(
            "schema_version".into(),
            toml::Value::Integer(i64::from(crate::config::CURRENT_SCHEMA_VERSION)),
        );
        table.insert("openai".into(), toml::Value::Table(openai));
        table.insert("quiet_hours".into(), toml::Value::try_from(&quiet).unwrap());
        table.insert("ups".into(), toml::Value::try_from(&ups).unwrap());
        table.insert(
            "flare_update".into(),
            toml::Value::try_from(&flare).unwrap(),
        );
        table.insert(
            "retention".into(),
            toml::Value::try_from(&retention).unwrap(),
        );
        apply_notify_url("https://ntfy.sh/chaldea-init-test", &mut table).unwrap();
        let rendered = toml::to_string(&table).unwrap();
        let parsed = Config::parse_str(&rendered).unwrap().config;
        assert!(parsed.openai.enabled);
        assert!(parsed.openai.hotswap.enabled);
        assert_eq!(parsed.openai.active_model_alias.as_deref(), Some("active"));
        assert!(parsed.openai.public_url.is_some());
        assert!(parsed.quiet_hours.enabled);
        assert!(parsed.ups.enabled);
        assert!(parsed.flare_update.enabled);
        assert_eq!(
            parsed.notify.ntfy_url.as_deref(),
            Some("https://ntfy.sh/chaldea-init-test")
        );
        assert!(dir.join("uplink.env").is_file());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn send_notify_test_sync_safe_on_current_thread_runtime_and_prefers_env_file() {
        use axum::Router;
        use axum::http::HeaderMap;
        use axum::routing::post;
        use std::sync::{Arc, Mutex};

        let captured = Arc::new(Mutex::new(Vec::<String>::new()));
        let cap = captured.clone();
        let app = Router::new().route(
            "/topic",
            post(move |headers: HeaderMap| {
                let cap = cap.clone();
                async move {
                    let auth = headers
                        .get(axum::http::header::AUTHORIZATION)
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("")
                        .to_owned();
                    cap.lock().unwrap().push(auth);
                    axum::http::StatusCode::OK
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let srv = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let dir = std::env::temp_dir().join(format!(
            "chaldea-notify-sync-ct-{}-{}",
            std::process::id(),
            crate::util::now_millis()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let var_name = "CHALDEA_TEST_SYNC_NOTIFY_ENV_PRECEDENCE";
        struct EnvReset(&'static str);
        impl Drop for EnvReset {
            fn drop(&mut self) {
                // SAFETY: unique test-only environment variable name.
                unsafe { std::env::remove_var(self.0) };
            }
        }
        // SAFETY: unique test-only environment variable name.
        unsafe { std::env::set_var(var_name, "stale-process-token") };
        let _reset = EnvReset(var_name);

        std::fs::write(
            dir.join("uplink.env"),
            format!("{var_name}=fresh-file-token\n"),
        )
        .unwrap();
        let cfg = NotifyConfig {
            ntfy_url: Some(format!("http://{addr}/topic")),
            token_env: Some(var_name.to_owned()),
            ..NotifyConfig::default()
        };

        // Must run cleanly on a CurrentThread Tokio runtime without panicking in block_in_place.
        let dir_for_call = dir.clone();
        let outcome = tokio::task::spawn_blocking(move || {
            // Also verify direct invocation from a CurrentThread runtime (below).
            send_notify_test_sync(&dir_for_call, &cfg)
        })
        .await
        .unwrap()
        .unwrap();
        assert_eq!(
            outcome.ntfy_url_redacted,
            format!("http://{addr}/<redacted>")
        );

        // Direct call right on the #[tokio::test] CurrentThread worker thread must also succeed
        // (via the scoped thread fallback) without panicking!
        let cfg2 = NotifyConfig {
            ntfy_url: Some(format!("http://{addr}/topic")),
            token_env: Some(var_name.to_owned()),
            ..NotifyConfig::default()
        };
        // Drive mock server on a background thread so blocking the current_thread worker won't
        // starve the server task in this single-threaded test runtime.
        srv.abort();
        let captured2 = Arc::new(Mutex::new(Vec::<String>::new()));
        let cap2 = captured2.clone();
        let (addr_tx, addr_rx) = std::sync::mpsc::channel();
        let (stop_tx, stop_rx) = std::sync::mpsc::channel::<()>();
        let bg_srv = std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(async move {
                let app = Router::new().route(
                    "/topic",
                    post(move |headers: HeaderMap| {
                        let cap2 = cap2.clone();
                        async move {
                            let auth = headers
                                .get(axum::http::header::AUTHORIZATION)
                                .and_then(|v| v.to_str().ok())
                                .unwrap_or("")
                                .to_owned();
                            cap2.lock().unwrap().push(auth);
                            axum::http::StatusCode::OK
                        }
                    }),
                );
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                addr_tx.send(listener.local_addr().unwrap()).unwrap();
                let _ = axum::serve(listener, app)
                    .with_graceful_shutdown(async move {
                        let _ = tokio::task::spawn_blocking(move || stop_rx.recv()).await;
                    })
                    .await;
            });
        });
        let bg_addr = addr_rx.recv().unwrap();
        let cfg2 = NotifyConfig {
            ntfy_url: Some(format!("http://{bg_addr}/topic")),
            ..cfg2
        };
        let outcome2 = send_notify_test_sync(&dir, &cfg2).unwrap();
        assert_eq!(
            outcome2.ntfy_url_redacted,
            format!("http://{bg_addr}/<redacted>")
        );
        let _ = stop_tx.send(());
        let _ = bg_srv.join();

        assert_eq!(*captured.lock().unwrap(), vec!["Bearer fresh-file-token"]);
        assert_eq!(*captured2.lock().unwrap(), vec!["Bearer fresh-file-token"]);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn apply_notify_url_validates_topic_path() {
        let mut table = toml::Table::new();
        assert!(apply_notify_url("https://ntfy.example.com", &mut table).is_err());
        assert!(apply_notify_url("https://ntfy.example.com/chaldea/", &mut table).is_err());
        assert!(!table.contains_key("notify"));
        assert!(apply_notify_url("https://proxy.example.com/ntfy/chaldea", &mut table).unwrap());
        assert!(table.contains_key("notify"));
    }
}
