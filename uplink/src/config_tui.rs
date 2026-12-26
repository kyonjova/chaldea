//! Interactive TUI and scriptable CLI for viewing and editing `uplink.toml` (`chaldea config`).
//!
//! Mutates the existing `uplink.toml` as a `toml::Table` so unrelated sections (`[tls]`,
//! `[comfy]`, `[[service]]`, `[[catalog.recipes]]`, `[[catalog.cores]]`, `[retention]`,
//! `[maintenance]`) and any forward-compatible unknown fields are preserved intact, then
//! validates against `Config::parse_str` before writing atomically.

use std::fs;
use std::io::{self, IsTerminal, Write};
use std::path::{Path, PathBuf};
use std::process::Command;

use crate::Failure;
use crate::config::Config;
use crate::prompt::{prompt_checkboxes, prompt_path, prompt_select};

const RESET: &str = "\x1b[0m";
const BOLD: &str = "\x1b[1m";
const DIM: &str = "\x1b[2m";
const CYAN: &str = "\x1b[36m";
const GREEN: &str = "\x1b[32m";
const YELLOW: &str = "\x1b[33m";
const RED: &str = "\x1b[31m";

struct ConfigDoc {
    path: PathBuf,
    table: toml::Table,
    dirty: bool,
}

impl ConfigDoc {
    fn load(config_dir: &Path) -> Result<Self, Failure> {
        let path = config_dir.join("uplink.toml");
        let table = if path.exists() {
            let text = fs::read_to_string(&path)
                .map_err(|e| format!("cannot read {}: {e}", path.display()))?;
            toml::from_str::<toml::Table>(&text)
                .map_err(|e| format!("cannot parse {}: {e}", path.display()))?
        } else {
            toml::Table::new()
        };
        // Ensure any existing file is schema-valid before editing.
        let doc = Self {
            path,
            table,
            dirty: false,
        };
        let _ = doc.effective_config()?;
        Ok(doc)
    }

    fn effective_report(&self) -> Result<crate::config::ConfigLoadReport, Failure> {
        let rendered = toml::to_string_pretty(&self.table)
            .map_err(|e| format!("cannot serialize config: {e}"))?;
        Config::parse_str(&rendered)
            .map_err(|e| format!("invalid uplink.toml after edit: {e}").into())
    }

    fn effective_config(&self) -> Result<Config, Failure> {
        Ok(self.effective_report()?.config)
    }

    fn save(&mut self) -> Result<(), Failure> {
        let _cfg = self.effective_config()?;
        let rendered = toml::to_string_pretty(&self.table)
            .map_err(|e| format!("cannot serialize config: {e}"))?;
        // Always persist `uplink.toml` atomically with `0600` inside a `0700` parent directory
        // so secrets never have a world-readable window.
        crate::config::write_atomic_bytes_0600(&self.path, rendered.as_bytes())
            .map_err(|e| format!("cannot write {}: {e}", self.path.display()))?;
        self.dirty = false;
        Ok(())
    }
}

fn ensure_subtable<'a>(
    root: &'a mut toml::Table,
    section: &str,
) -> Result<&'a mut toml::Table, Failure> {
    let entry = root
        .entry(section.to_owned())
        .or_insert_with(|| toml::Value::Table(toml::Table::new()));
    entry
        .as_table_mut()
        .ok_or_else(|| format!("'{section}' in uplink.toml is not a table").into())
}

fn remove_key_and_prune(root: &mut toml::Table, section: &str, key: &str) {
    if let Some(toml::Value::Table(sub)) = root.get_mut(section) {
        sub.remove(key);
        if sub.is_empty() {
            root.remove(section);
        }
    }
}

fn is_clear_sentinel(raw: &str) -> bool {
    let t = raw.trim();
    t.is_empty() || t == "-" || t.eq_ignore_ascii_case("none") || t.eq_ignore_ascii_case("unset")
}

fn parse_bool(raw: &str) -> Result<bool, Failure> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "true" | "1" | "yes" | "y" | "on" => Ok(true),
        "false" | "0" | "no" | "n" | "off" => Ok(false),
        other => {
            Err(format!("invalid boolean '{other}' (expected true/false, yes/no, on/off)").into())
        }
    }
}

fn parse_u64(raw: &str, key: &str, min: u64) -> Result<u64, Failure> {
    let v: u64 = raw
        .trim()
        .parse()
        .map_err(|_| format!("invalid integer for {key}: '{raw}'"))?;
    if v < min {
        return Err(format!("{key} must be at least {min}").into());
    }
    Ok(v)
}

fn set_optional_string(
    root: &mut toml::Table,
    section: Option<&str>,
    key: &str,
    raw: &str,
) -> Result<(), Failure> {
    if is_clear_sentinel(raw) {
        match section {
            Some(sec) => remove_key_and_prune(root, sec, key),
            None => {
                root.remove(key);
            }
        }
        return Ok(());
    }
    let val = toml::Value::String(raw.trim().to_owned());
    match section {
        Some(sec) => {
            ensure_subtable(root, sec)?.insert(key.to_owned(), val);
        }
        None => {
            root.insert(key.to_owned(), val);
        }
    }
    Ok(())
}

fn ensure_nested_subtable<'a>(
    root: &'a mut toml::Table,
    section: &str,
    sub: &str,
) -> Result<&'a mut toml::Table, Failure> {
    let outer = ensure_subtable(root, section)?;
    let entry = outer
        .entry(sub.to_owned())
        .or_insert_with(|| toml::Value::Table(toml::Table::new()));
    entry
        .as_table_mut()
        .ok_or_else(|| format!("'{section}.{sub}' in uplink.toml is not a table").into())
}

fn set_optional_nested_string(
    root: &mut toml::Table,
    section: &str,
    sub: &str,
    key: &str,
    raw: &str,
) -> Result<(), Failure> {
    if is_clear_sentinel(raw) {
        if let Some(toml::Value::Table(outer)) = root.get_mut(section) {
            if let Some(toml::Value::Table(inner)) = outer.get_mut(sub) {
                inner.remove(key);
                if inner.is_empty() {
                    outer.remove(sub);
                }
            }
            if outer.is_empty() {
                root.remove(section);
            }
        }
        return Ok(());
    }
    ensure_nested_subtable(root, section, sub)?
        .insert(key.to_owned(), toml::Value::String(raw.trim().to_owned()));
    Ok(())
}

/// Apply one dotted key/value update (e.g. `notify.ntfy_url`, `catalog.cores_dir`) to a TOML table.
pub fn set_config_key(table: &mut toml::Table, key: &str, raw_value: &str) -> Result<(), Failure> {
    let trimmed = raw_value.trim();
    match key {
        // Top-level
        "cluster" => set_optional_string(table, None, "cluster", trimmed),
        "public_host" => set_optional_string(table, None, "public_host", trimmed),
        "flare_metrics_url" => set_optional_string(table, None, "flare_metrics_url", trimmed),
        "listen" => {
            if trimmed.is_empty() {
                return Err("listen address cannot be empty".into());
            }
            table.insert("listen".into(), toml::Value::String(trimmed.to_owned()));
            Ok(())
        }
        "flare" => {
            if trimmed.is_empty() {
                return Err("flare executable path cannot be empty".into());
            }
            table.insert("flare".into(), toml::Value::String(trimmed.to_owned()));
            Ok(())
        }
        "orbit_backend" => {
            let v = trimmed.to_ascii_lowercase();
            if !matches!(v.as_str(), "auto" | "cli" | "wire") {
                return Err(format!("invalid orbit_backend '{trimmed}' (expected auto, cli, or wire)").into());
            }
            table.insert("orbit_backend".into(), toml::Value::String(v));
            Ok(())
        }
        "start_timeout_seconds" => {
            let n = parse_u64(trimmed, key, 10)?;
            table.insert("start_timeout_seconds".into(), toml::Value::Integer(n as i64));
            Ok(())
        }

        // [notify]
        "notify.ntfy_url" => {
            if is_clear_sentinel(trimmed) {
                set_optional_string(table, Some("notify"), "ntfy_url", "none")
            } else {
                let validated = crate::notify::validate_ntfy_topic_url(trimmed)?;
                set_optional_string(table, Some("notify"), "ntfy_url", &validated)
            }
        }
        "notify.token" => {
            if is_clear_sentinel(trimmed) {
                set_optional_string(table, Some("notify"), "token", "none")
            } else {
                if crate::notify::has_bearer_prefix(trimmed) {
                    return Err(crate::notify::BEARER_PREFIX_ERROR.into());
                }
                set_optional_string(table, Some("notify"), "token", trimmed)
            }
        }
        "notify.token_env" => {
            if is_clear_sentinel(trimmed) {
                set_optional_string(table, Some("notify"), "token_env", "none")
            } else if crate::util::is_valid_env_var_name(trimmed) {
                set_optional_string(table, Some("notify"), "token_env", trimmed)
            } else {
                Err("notify.token_env must be a valid environment variable name (or 'none' to clear)".into())
            }
        }
        "notify.on_start_failure"
        | "notify.on_unexpected_exit"
        | "notify.on_download_complete"
        | "notify.on_maintenance_ready"
        | "notify.on_thermal_throttle"
        | "notify.on_node_unreachable"
        | "notify.on_low_memory"
        | "notify.on_quiet_hours"
        | "notify.on_ups" => {
            let field = key.strip_prefix("notify.").unwrap();
            let b = parse_bool(trimmed)?;
            ensure_subtable(table, "notify")?.insert(field.into(), toml::Value::Boolean(b));
            Ok(())
        }
        "notify.node_unreachable_after_seconds" => {
            let n = parse_u64(trimmed, key, 5)?;
            ensure_subtable(table, "notify")?
                .insert("node_unreachable_after_seconds".into(), toml::Value::Integer(n as i64));
            Ok(())
        }
        "notify.low_memory_gib" => {
            let n = parse_u64(trimmed, key, 1)?;
            ensure_subtable(table, "notify")?
                .insert("low_memory_gib".into(), toml::Value::Integer(n as i64));
            Ok(())
        }

        // [catalog]
        "catalog.models_dir" => {
            if trimmed.is_empty() {
                return Err("catalog.models_dir cannot be empty".into());
            }
            ensure_subtable(table, "catalog")?
                .insert("models_dir".into(), toml::Value::String(trimmed.to_owned()));
            Ok(())
        }
        "catalog.cores_dir" => set_optional_string(table, Some("catalog"), "cores_dir", trimmed),
        "catalog.hf_program" => {
            if trimmed.is_empty() {
                return Err("catalog.hf_program cannot be empty".into());
            }
            ensure_subtable(table, "catalog")?
                .insert("hf_program".into(), toml::Value::String(trimmed.to_owned()));
            Ok(())
        }
        "catalog.cache_ttl_seconds" => {
            let n = parse_u64(trimmed, key, 60)?;
            ensure_subtable(table, "catalog")?
                .insert("cache_ttl_seconds".into(), toml::Value::Integer(n as i64));
            Ok(())
        }
        "catalog.timeout_seconds" => {
            let n = parse_u64(trimmed, key, 60)?;
            ensure_subtable(table, "catalog")?
                .insert("timeout_seconds".into(), toml::Value::Integer(n as i64));
            Ok(())
        }

        // [topology]
        "topology.kind" => {
            let v = trimmed.to_ascii_lowercase();
            if !matches!(v.as_str(), "ring" | "chain" | "switched") {
                return Err(format!("invalid topology.kind '{trimmed}' (expected ring, chain, or switched)").into());
            }
            ensure_subtable(table, "topology")?
                .insert("kind".into(), toml::Value::String(v));
            Ok(())
        }
        "topology.shared_models_mount" => {
            set_optional_string(table, Some("topology"), "shared_models_mount", trimmed)
        }

        // [ssh]
        "ssh.enabled" => {
            let b = parse_bool(trimmed)?;
            ensure_subtable(table, "ssh")?.insert("enabled".into(), toml::Value::Boolean(b));
            Ok(())
        }
        "ssh.user" => set_optional_string(table, Some("ssh"), "user", trimmed),
        "ssh.interval_seconds" => {
            let n = parse_u64(trimmed, key, 1)?;
            ensure_subtable(table, "ssh")?
                .insert("interval_seconds".into(), toml::Value::Integer(n as i64));
            Ok(())
        }

        // [astrolabe]
        "astrolabe.program" => {
            if trimmed.is_empty() {
                return Err("astrolabe.program cannot be empty".into());
            }
            ensure_subtable(table, "astrolabe")?
                .insert("program".into(), toml::Value::String(trimmed.to_owned()));
            Ok(())
        }
        "astrolabe.timeout_seconds" => {
            let n = parse_u64(trimmed, key, 10)?;
            ensure_subtable(table, "astrolabe")?
                .insert("timeout_seconds".into(), toml::Value::Integer(n as i64));
            Ok(())
        }
        "astrolabe.output_dir" => {
            if !is_clear_sentinel(trimmed) && !Path::new(trimmed).is_absolute() {
                return Err("astrolabe.output_dir must be an absolute path (or 'none' to clear)".into());
            }
            set_optional_string(table, Some("astrolabe"), "output_dir", trimmed)
        }

        // [openai] & [openai.hotswap]
        "openai.enabled" | "openai.require_auth" | "openai.include_http_services" => {
            let field = key.strip_prefix("openai.").unwrap();
            let b = parse_bool(trimmed)?;
            ensure_subtable(table, "openai")?.insert(field.into(), toml::Value::Boolean(b));
            Ok(())
        }
        "openai.listen" => {
            if trimmed.is_empty() {
                return Err("openai.listen cannot be empty".into());
            }
            ensure_subtable(table, "openai")?
                .insert("listen".into(), toml::Value::String(trimmed.to_owned()));
            Ok(())
        }
        "openai.public_url" => {
            if !is_clear_sentinel(trimmed)
                && !trimmed.starts_with("http://")
                && !trimmed.starts_with("https://")
            {
                return Err("openai.public_url must start with http:// or https:// (or pass 'none' to clear)".into());
            }
            set_optional_string(table, Some("openai"), "public_url", trimmed)
        }
        "openai.api_key_env" => {
            if !is_clear_sentinel(trimmed) && !crate::util::is_valid_env_var_name(trimmed) {
                return Err(
                    "openai.api_key_env must be a valid environment variable identifier like CHALDEA_OPENAI_API_KEY (not a literal key; pass 'none' to clear)".into(),
                );
            }
            set_optional_string(table, Some("openai"), "api_key_env", trimmed)
        }
        "openai.active_model_alias" => {
            set_optional_string(table, Some("openai"), "active_model_alias", trimmed)
        }
        "openai.connect_timeout_seconds" => {
            let n = parse_u64(trimmed, key, 1)?;
            if n > 60 {
                return Err("openai.connect_timeout_seconds must be <= 60".into());
            }
            ensure_subtable(table, "openai")?
                .insert("connect_timeout_seconds".into(), toml::Value::Integer(n as i64));
            Ok(())
        }
        "openai.hotswap.enabled" | "openai.hotswap.include_saved_groups" => {
            let field = key.strip_prefix("openai.hotswap.").unwrap();
            let b = parse_bool(trimmed)?;
            ensure_nested_subtable(table, "openai", "hotswap")?
                .insert(field.into(), toml::Value::Boolean(b));
            Ok(())
        }
        "openai.hotswap.min_dwell_seconds"
        | "openai.hotswap.drain_timeout_seconds"
        | "openai.hotswap.idle_unload_minutes"
        | "openai.hotswap.max_loaded_groups"
        | "openai.hotswap.idle_return_seconds" => {
            let field = key.strip_prefix("openai.hotswap.").unwrap();
            let n = parse_u64(trimmed, key, 0)?;
            ensure_nested_subtable(table, "openai", "hotswap")?
                .insert(field.into(), toml::Value::Integer(n as i64));
            Ok(())
        }
        "openai.hotswap.swap_timeout_seconds" => {
            let n = parse_u64(trimmed, key, 10)?;
            if n > 1800 {
                return Err("openai.hotswap.swap_timeout_seconds must be <= 1800".into());
            }
            ensure_nested_subtable(table, "openai", "hotswap")?
                .insert("swap_timeout_seconds".into(), toml::Value::Integer(n as i64));
            Ok(())
        }
        "openai.hotswap.idle_return_group" => {
            set_optional_nested_string(table, "openai", "hotswap", "idle_return_group", trimmed)
        }

        // [quiet_hours]
        "quiet_hours.enabled" => {
            let b = parse_bool(trimmed)?;
            ensure_subtable(table, "quiet_hours")?.insert("enabled".into(), toml::Value::Boolean(b));
            Ok(())
        }
        "quiet_hours.start_time" | "quiet_hours.end_time" => {
            let field = key.strip_prefix("quiet_hours.").unwrap();
            let new_min = crate::quiet_hours::parse_hhmm(trimmed)
                .map_err(|e| format!("invalid {key}: {e}"))?;
            let normalized = format!("{:02}:{:02}", new_min / 60, new_min % 60);
            let sibling_field = if field == "start_time" {
                "end_time"
            } else {
                "start_time"
            };
            let sibling_default = if field == "start_time" {
                "08:00"
            } else {
                "02:00"
            };
            let sibling_raw = table
                .get("quiet_hours")
                .and_then(toml::Value::as_table)
                .and_then(|qh| qh.get(sibling_field))
                .and_then(toml::Value::as_str)
                .unwrap_or(sibling_default);
            if let Ok(sibling_min) = crate::quiet_hours::parse_hhmm(sibling_raw)
                && new_min == sibling_min
            {
                return Err(format!(
                    "invalid {key}: start_time and end_time cannot be identical ({normalized})"
                )
                .into());
            }
            ensure_subtable(table, "quiet_hours")?
                .insert(field.into(), toml::Value::String(normalized));
            Ok(())
        }
        "quiet_hours.resume_mode" => {
            let v = trimmed.to_ascii_lowercase();
            if !matches!(v.as_str(), "none" | "last_running" | "saved_groups") {
                return Err(format!(
                    "invalid quiet_hours.resume_mode '{trimmed}' (expected none, last_running, or saved_groups)"
                )
                .into());
            }
            ensure_subtable(table, "quiet_hours")?
                .insert("resume_mode".into(), toml::Value::String(v));
            Ok(())
        }

        // [ups]
        "ups.enabled" | "ups.unload_on_battery" => {
            let field = key.strip_prefix("ups.").unwrap();
            let b = parse_bool(trimmed)?;
            ensure_subtable(table, "ups")?.insert(field.into(), toml::Value::Boolean(b));
            Ok(())
        }
        "ups.host" => {
            if trimmed.is_empty() {
                return Err("ups.host cannot be empty".into());
            }
            ensure_subtable(table, "ups")?
                .insert("host".into(), toml::Value::String(trimmed.to_owned()));
            Ok(())
        }
        "ups.ups_name" => {
            if !crate::ups::UpsConfig::is_valid_ups_name(trimmed) {
                return Err(format!("invalid ups.ups_name '{trimmed}'").into());
            }
            ensure_subtable(table, "ups")?
                .insert("ups_name".into(), toml::Value::String(trimmed.to_owned()));
            Ok(())
        }
        "ups.port" => {
            let n = parse_u64(trimmed, key, 1)?;
            if n > 65535 {
                return Err("ups.port must be <= 65535".into());
            }
            ensure_subtable(table, "ups")?.insert("port".into(), toml::Value::Integer(n as i64));
            Ok(())
        }
        "ups.shutdown_after_seconds" | "ups.low_battery_pct" => {
            let field = key.strip_prefix("ups.").unwrap();
            let n = parse_u64(trimmed, key, 0)?;
            if field == "low_battery_pct" && n > 100 {
                return Err("ups.low_battery_pct must be <= 100".into());
            }
            ensure_subtable(table, "ups")?.insert(field.into(), toml::Value::Integer(n as i64));
            Ok(())
        }

        // [flare_update]
        "flare_update.channel" => {
            let ch = crate::flare_update::FlareUpdateChannel::parse(trimmed)?;
            ensure_subtable(table, "flare_update")?
                .insert("channel".into(), toml::Value::String(ch.as_str().to_owned()));
            Ok(())
        }
        "flare_update.target_version" => {
            let sub = ensure_subtable(table, "flare_update")?;
            if trimmed.is_empty() || trimmed == "-" {
                sub.remove("target_version");
            } else {
                let valid = crate::flare_update::validate_target_version(trimmed)?;
                sub.insert("target_version".into(), toml::Value::String(valid));
            }
            Ok(())
        }
        "flare_update.enabled"
        | "flare_update.build_selene"
        | "flare_update.install_agent"
        | "flare_update.update_recipes"
        | "flare_update.update_diffusion_recipes" => {
            let b = parse_bool(trimmed)?;
            let field = key.strip_prefix("flare_update.").unwrap();
            ensure_subtable(table, "flare_update")?.insert(field.into(), toml::Value::Boolean(b));
            Ok(())
        }
        "flare_update.core_repo_url"
        | "flare_update.recipes_repo_url"
        | "flare_update.diffusion_recipes_repo_url" => {
            let field = key.strip_prefix("flare_update.").unwrap();
            let valid = crate::flare_update::validate_repo_url(field, trimmed)?;
            ensure_subtable(table, "flare_update")?.insert(field.into(), toml::Value::String(valid));
            Ok(())
        }
        "flare_update.core_branch"
        | "flare_update.recipes_branch"
        | "flare_update.diffusion_recipes_branch" => {
            let field = key.strip_prefix("flare_update.").unwrap();
            let valid = crate::flare_update::validate_branch_name(field, trimmed)?;
            ensure_subtable(table, "flare_update")?.insert(field.into(), toml::Value::String(valid));
            Ok(())
        }
        "flare_update.core_dir"
        | "flare_update.recipes_dir"
        | "flare_update.diffusion_recipes_dir" => {
            let field = key.strip_prefix("flare_update.").unwrap();
            let valid = crate::flare_update::validate_safe_dir(field, trimmed)?;
            ensure_subtable(table, "flare_update")?.insert(field.into(), toml::Value::String(valid));
            Ok(())
        }
        "flare_update.recipes_nodes" => {
            let scope = crate::flare_update::RecipesNodeScope::parse(trimmed)?;
            ensure_subtable(table, "flare_update")?
                .insert("recipes_nodes".into(), toml::Value::String(scope.as_str().to_owned()));
            Ok(())
        }
        "flare_update.build_timeout_seconds" => {
            let n = parse_u64(trimmed, key, 60)?;
            if n > 7200 {
                return Err("flare_update.build_timeout_seconds must be <= 7200".into());
            }
            ensure_subtable(table, "flare_update")?
                .insert("build_timeout_seconds".into(), toml::Value::Integer(n as i64));
            Ok(())
        }

        other => Err(format!(
            "unknown config key '{other}'. Run `chaldea config show` to inspect supported keys or `chaldea config` for the interactive menu."
        )
        .into()),
    }
}

pub fn run_path(config_dir: &Path) -> Result<(), Failure> {
    println!("{}", config_dir.join("uplink.toml").display());
    Ok(())
}

pub fn run_show(config_dir: &Path) -> Result<(), Failure> {
    let doc = ConfigDoc::load(config_dir)?;
    let report = doc.effective_report()?;
    let cfg = report.config;
    for warn in &report.warnings {
        eprintln!("Warning: {warn}");
    }
    let exists_tag = if doc.path.exists() {
        ""
    } else {
        " (not created yet — showing defaults)"
    };
    println!("Config file: {}{exists_tag}\n", doc.path.display());

    println!("[general]");
    println!(
        "  schema_version             = {}",
        cfg.effective_schema_version()
    );
    println!(
        "  cluster                    = {}",
        opt_display(cfg.cluster.as_deref(), "(Orbit default)")
    );
    println!(
        "  orbit_backend              = {}",
        cfg.orbit_backend.as_str()
    );
    println!("  listen                     = {}", cfg.listen);
    println!(
        "  public_host                = {}",
        opt_display(cfg.public_host.as_deref(), "(auto)")
    );
    println!("  flare                      = {}", cfg.flare.display());
    println!(
        "  tls                        = {}",
        if cfg.tls.is_some() {
            "enabled"
        } else {
            "disabled"
        }
    );
    println!(
        "  start_timeout_seconds      = {}",
        cfg.start_timeout_seconds
    );

    println!("\n[topology]");
    println!(
        "  topology.kind              = {}",
        cfg.topology.kind.as_str()
    );
    println!(
        "  topology.shared_models_mount = {}",
        cfg.topology
            .shared_models_mount
            .as_deref()
            .map(|p| p.display().to_string())
            .unwrap_or_else(|| "(unset)".into())
    );

    println!("\n[catalog]");
    println!(
        "  catalog.models_dir         = {}",
        cfg.catalog.models_dir.display()
    );
    println!(
        "  catalog.cores_dir          = {}",
        cfg.catalog
            .cores_dir
            .as_deref()
            .map(|p| p.display().to_string())
            .unwrap_or_else(|| format!(
                "{} (default)",
                cfg.catalog.effective_cores_dir().display()
            ))
    );
    println!(
        "  catalog.hf_program         = {}",
        cfg.catalog.hf_program.display()
    );
    println!(
        "  catalog.cache_ttl_seconds  = {}",
        cfg.catalog.cache_ttl_seconds
    );
    println!(
        "  catalog.timeout_seconds    = {}",
        cfg.catalog.timeout_seconds
    );

    println!("\n[notify]");
    println!(
        "  notify.ntfy_url            = {}",
        opt_display(cfg.notify.ntfy_url.as_deref(), "(disabled)")
    );
    println!(
        "  notify.token               = {}",
        if cfg
            .notify
            .token
            .as_deref()
            .is_some_and(|t| !t.trim().is_empty())
        {
            "[set]"
        } else {
            "(unset)"
        }
    );
    println!(
        "  notify.token_env           = {}",
        opt_display(cfg.notify.token_env.as_deref(), "(unset)")
    );
    println!(
        "  notify.on_start_failure    = {}",
        cfg.notify.on_start_failure
    );
    println!(
        "  notify.on_unexpected_exit  = {}",
        cfg.notify.on_unexpected_exit
    );
    println!(
        "  notify.on_download_complete = {}",
        cfg.notify.on_download_complete
    );
    println!(
        "  notify.on_maintenance_ready = {}",
        cfg.notify.on_maintenance_ready
    );
    println!(
        "  notify.on_thermal_throttle = {}",
        cfg.notify.on_thermal_throttle
    );
    println!(
        "  notify.on_node_unreachable = {}",
        cfg.notify.on_node_unreachable
    );
    println!(
        "  notify.node_unreachable_after_seconds = {}",
        cfg.notify.node_unreachable_after_seconds
    );
    println!(
        "  notify.on_low_memory       = {}",
        cfg.notify.on_low_memory
    );
    println!(
        "  notify.low_memory_gib      = {}",
        cfg.notify.low_memory_gib
    );
    println!(
        "  notify.on_quiet_hours      = {}",
        cfg.notify.on_quiet_hours
    );
    println!("  notify.on_ups              = {}", cfg.notify.on_ups);

    println!("\n[ssh]");
    println!("  ssh.enabled                = {}", cfg.ssh.enabled);
    println!(
        "  ssh.user                   = {}",
        opt_display(cfg.ssh.user.as_deref(), "(current user)")
    );
    println!(
        "  ssh.interval_seconds       = {}",
        cfg.ssh.interval_seconds
    );

    println!("\n[astrolabe]");
    println!(
        "  astrolabe.program          = {}",
        cfg.astrolabe.program.display()
    );
    println!(
        "  astrolabe.timeout_seconds  = {}",
        cfg.astrolabe.timeout_seconds
    );

    println!("\n[flare_update]");
    println!(
        "  flare_update.enabled       = {}",
        cfg.flare_update.enabled
    );
    println!(
        "  flare_update.channel       = {}",
        cfg.flare_update.channel.as_str()
    );
    println!(
        "  flare_update.target_version = {}",
        opt_display(cfg.flare_update.target_version.as_deref(), "(latest)")
    );
    println!(
        "  flare_update.core_repo_url = {}",
        crate::gateway::redact_url_credentials(&cfg.flare_update.core_repo_url)
    );
    println!(
        "  flare_update.core_branch   = {}",
        cfg.flare_update.core_branch
    );
    println!(
        "  flare_update.core_dir      = {}",
        cfg.flare_update.core_dir
    );
    println!(
        "  flare_update.build_selene  = {}",
        cfg.flare_update.build_selene
    );
    println!(
        "  flare_update.install_agent = {}",
        cfg.flare_update.install_agent
    );
    println!(
        "  flare_update.update_recipes = {}",
        cfg.flare_update.update_recipes
    );
    println!(
        "  flare_update.recipes_nodes = {}",
        cfg.flare_update.recipes_nodes.as_str()
    );
    println!(
        "  flare_update.recipes_repo_url = {}",
        crate::gateway::redact_url_credentials(&cfg.flare_update.recipes_repo_url)
    );
    println!(
        "  flare_update.recipes_branch = {}",
        cfg.flare_update.recipes_branch
    );
    println!(
        "  flare_update.recipes_dir   = {}",
        cfg.flare_update.recipes_dir
    );
    println!(
        "  flare_update.update_diffusion_recipes = {}",
        cfg.flare_update.update_diffusion_recipes
    );
    println!(
        "  flare_update.diffusion_recipes_dir    = {}",
        cfg.flare_update.diffusion_recipes_dir
    );

    println!("\n[openai]");
    println!("  openai.enabled             = {}", cfg.openai.enabled);
    println!("  openai.listen              = {}", cfg.openai.listen);
    println!(
        "  openai.public_url          = {}",
        opt_display(cfg.openai.public_url.as_deref(), "(unset)")
    );
    println!("  openai.require_auth        = {}", cfg.openai.require_auth);
    println!(
        "  openai.api_key_env         = {}",
        opt_display(
            cfg.openai
                .api_key_env
                .as_deref()
                .map(crate::util::sanitize_env_var_display),
            "(unset)"
        )
    );
    println!(
        "  openai.active_model_alias  = {}",
        opt_display(cfg.openai.active_model_alias.as_deref(), "(disabled)")
    );
    println!(
        "  openai.hotswap.enabled     = {}",
        cfg.openai.hotswap.enabled
    );
    println!(
        "  openai.hotswap.include_saved_groups = {}",
        cfg.openai.hotswap.include_saved_groups
    );
    println!(
        "  openai.hotswap.idle_unload_minutes  = {}",
        cfg.openai.hotswap.idle_unload_minutes
    );
    println!(
        "  openai.hotswap.max_loaded_groups    = {}",
        cfg.openai.hotswap.max_loaded_groups
    );
    println!(
        "  openai.hotswap.idle_return_group    = {}",
        opt_display(cfg.openai.hotswap.idle_return_group.as_deref(), "(unset)")
    );

    println!("\n[quiet_hours]");
    println!("  quiet_hours.enabled        = {}", cfg.quiet_hours.enabled);
    println!(
        "  quiet_hours.window         = {}–{} (resume={})",
        cfg.quiet_hours.start_time,
        cfg.quiet_hours.end_time,
        cfg.quiet_hours.resume_mode.as_str()
    );

    println!("\n[ups]");
    println!("  ups.enabled                = {}", cfg.ups.enabled);
    println!(
        "  ups.target                 = {}@{}:{} (shutdown_after={}s)",
        cfg.ups.ups_name, cfg.ups.host, cfg.ups.port, cfg.ups.shutdown_after_seconds
    );

    if !cfg.gateway_hooks.is_empty() {
        println!("\n[[gateway_hook]]");
        for (h, name) in cfg
            .gateway_hooks
            .iter()
            .zip(crate::gateway::effective_hook_names(&cfg.gateway_hooks))
        {
            println!(
                "  {name} ({}, enabled={}, header_envs={})",
                h.kind.as_str(),
                h.enabled,
                h.header_envs.len()
            );
        }
    }

    if cfg.comfy.is_some() || !cfg.services.is_empty() {
        println!("\n[services]");
        println!("  [comfy] configured         = {}", cfg.comfy.is_some());
        println!("  [[service]] entries        = {}", cfg.services.len());
    }
    Ok(())
}

pub fn run_set(config_dir: &Path, key: &str, value: &str) -> Result<(), Failure> {
    let mut doc = ConfigDoc::load(config_dir)?;
    let pre_warnings = doc.effective_report()?.warnings;
    set_config_key(&mut doc.table, key, value)?;
    doc.dirty = true;
    doc.save()?;
    for warn in &pre_warnings {
        eprintln!("Warning: {warn}");
    }
    let shown = if key == "notify.token" && !is_clear_sentinel(value) {
        "[REDACTED]"
    } else if is_clear_sentinel(value) {
        "(unset)"
    } else {
        value.trim()
    };
    println!("Updated {key} = {shown} in {}", doc.path.display());
    if systemd_uplink_active() {
        println!("Note: chaldea-uplink.service is running; run `chaldea restart` to apply.");
    }
    Ok(())
}

fn opt_display<'a>(v: Option<&'a str>, fallback: &'a str) -> &'a str {
    v.map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(fallback)
}

fn clear_screen(doc: &ConfigDoc, subtitle: &str) {
    print!("\x1b[2J\x1b[H");
    let badge = if doc.dirty {
        format!("  {YELLOW}[unsaved changes]{RESET}")
    } else {
        format!("  {DIM}[saved]{RESET}")
    };
    println!(
        "{BOLD}{CYAN}Chaldea Config{RESET}  {DIM}{}{RESET}{badge}",
        doc.path.display()
    );
    if !subtitle.is_empty() {
        println!("{DIM}{subtitle}{RESET}");
    }
    println!();
    let _ = io::stdout().flush();
}

fn prompt_line_keep(label: &str, current: &str, allow_clear: bool) -> io::Result<Option<String>> {
    let clear_hint = if allow_clear { ", '-' to clear" } else { "" };
    print!("{label} [{current}] {DIM}(Enter to keep{clear_hint}){RESET}: ");
    io::stdout().flush()?;
    let mut line = String::new();
    io::stdin().read_line(&mut line)?;
    let trimmed = line.trim();
    if trimmed.is_empty() {
        Ok(None)
    } else {
        Ok(Some(trimmed.to_owned()))
    }
}

fn prompt_secret_keep(label: &str, is_set: bool) -> io::Result<Option<String>> {
    let state = if is_set { "currently set" } else { "unset" };
    print!("{label} [{state}] {DIM}(hidden input; Enter to keep, '-' to clear){RESET}: ");
    io::stdout().flush()?;

    // Temporarily disable terminal ECHO while reading the bearer token.
    let mut orig = std::mem::MaybeUninit::<libc::termios>::zeroed();
    let mut restored = false;
    let orig_termios = if unsafe { libc::tcgetattr(libc::STDIN_FILENO, orig.as_mut_ptr()) } == 0 {
        let orig = unsafe { orig.assume_init() };
        let mut no_echo = orig;
        no_echo.c_lflag &= !libc::ECHO;
        if unsafe { libc::tcsetattr(libc::STDIN_FILENO, libc::TCSANOW, &no_echo) } == 0 {
            restored = true;
            Some(orig)
        } else {
            None
        }
    } else {
        None
    };

    let mut line = String::new();
    let read_res = io::stdin().read_line(&mut line);

    if restored && let Some(orig) = orig_termios {
        unsafe {
            let _ = libc::tcsetattr(libc::STDIN_FILENO, libc::TCSADRAIN, &orig);
        }
    }
    println!();

    read_res?;
    let trimmed = line.trim();
    if trimmed.is_empty() {
        Ok(None)
    } else {
        Ok(Some(trimmed.to_owned()))
    }
}

fn pause_message(msg: &str) {
    println!("\n{msg}");
    print!("{DIM}Press Enter to continue...{RESET}");
    let _ = io::stdout().flush();
    let mut buf = String::new();
    let _ = io::stdin().read_line(&mut buf);
}

fn systemd_uplink_active() -> bool {
    Command::new("systemctl")
        .args(["--user", "is-active", "--quiet", "chaldea-uplink.service"])
        .status()
        .is_ok_and(|s| s.success())
}

fn prompt_yes_no_inline(question: &str, default: bool) -> io::Result<bool> {
    let hint = if default { "[Y/n]" } else { "[y/N]" };
    print!("{question} {hint}: ");
    io::stdout().flush()?;
    let mut line = String::new();
    io::stdin().read_line(&mut line)?;
    let t = line.trim().to_ascii_lowercase();
    if t.is_empty() {
        Ok(default)
    } else {
        Ok(t == "y" || t == "yes")
    }
}

pub fn run_interactive(config_dir: &Path) -> Result<(), Failure> {
    if !io::stdin().is_terminal() || !io::stdout().is_terminal() {
        return Err(
            "interactive `chaldea config` requires a TTY; use `chaldea config show` or `chaldea config set <key> <value>`"
                .into(),
        );
    }

    let mut doc = ConfigDoc::load(config_dir)?;
    let mut main_cursor = 0usize;

    loop {
        let cfg = doc.effective_config()?;
        clear_screen(
            &doc,
            "Use ↑/↓ and Enter to edit settings. Save before exiting.",
        );

        let notify_enabled_count = [
            cfg.notify.on_start_failure,
            cfg.notify.on_unexpected_exit,
            cfg.notify.on_download_complete,
            cfg.notify.on_maintenance_ready,
            cfg.notify.on_thermal_throttle,
            cfg.notify.on_node_unreachable,
            cfg.notify.on_low_memory,
            cfg.notify.on_quiet_hours,
            cfg.notify.on_ups,
        ]
        .into_iter()
        .filter(|&b| b)
        .count();
        let notify_summary = match cfg
            .notify
            .ntfy_url
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            Some(url) => format!("{url} ({notify_enabled_count}/9 alerts on)"),
            None => "disabled (set ntfy URL + test)".to_owned(),
        };
        let storage_summary = format!(
            "models={}  cores={}",
            cfg.catalog.models_dir.display(),
            cfg.catalog.effective_cores_dir().display()
        );
        let cluster_summary = format!(
            "cluster={}  topology={}  backend={}",
            opt_display(cfg.cluster.as_deref(), "auto"),
            cfg.topology.kind.as_str(),
            cfg.orbit_backend.as_str()
        );
        let net_summary = format!(
            "listen={}  ssh={}",
            cfg.listen,
            if cfg.ssh.enabled { "on" } else { "off" }
        );
        let bench_summary = format!(
            "program={}  timeout={}s",
            cfg.astrolabe.program.display(),
            cfg.astrolabe.timeout_seconds
        );
        let openai_summary = if cfg.openai.enabled {
            format!(
                "{}  hotswap={}  idle={}m",
                cfg.openai.listen,
                if cfg.openai.hotswap.enabled {
                    "on"
                } else {
                    "off"
                },
                cfg.openai.hotswap.idle_unload_minutes
            )
        } else {
            "disabled (:7979 router & hotswap)".to_owned()
        };
        let save_desc = if doc.dirty {
            "write changes to uplink.toml".to_owned()
        } else {
            "no pending changes".to_owned()
        };

        let items = vec![
            (
                "OpenAI Router & Hotswap ([openai])".to_owned(),
                openai_summary,
            ),
            ("Notifications ([notify])".to_owned(), notify_summary),
            ("Storage & Catalog ([catalog])".to_owned(), storage_summary),
            ("Cluster & Topology".to_owned(), cluster_summary),
            ("Network & SSH".to_owned(), net_summary),
            ("Benchmarks ([astrolabe])".to_owned(), bench_summary),
            ("Save & Exit".to_owned(), save_desc),
            (
                "Discard & Exit".to_owned(),
                "exit without saving".to_owned(),
            ),
        ];

        match prompt_select("Select a configuration section:", &items, main_cursor)? {
            Some(0) => {
                main_cursor = 0;
                edit_openai_menu(&mut doc)?;
            }
            Some(1) => {
                main_cursor = 1;
                edit_notify_menu(&mut doc)?;
            }
            Some(2) => {
                main_cursor = 2;
                edit_catalog_menu(&mut doc)?;
            }
            Some(3) => {
                main_cursor = 3;
                edit_cluster_menu(&mut doc)?;
            }
            Some(4) => {
                main_cursor = 4;
                edit_network_menu(&mut doc)?;
            }
            Some(5) => {
                main_cursor = 5;
                edit_astrolabe_menu(&mut doc)?;
            }
            Some(6) => {
                if doc.dirty {
                    doc.save()?;
                    println!("\n{GREEN}Saved {}{RESET}", doc.path.display());
                    if systemd_uplink_active() {
                        if prompt_yes_no_inline(
                            "Restart chaldea-uplink.service now to apply changes?",
                            true,
                        )? {
                            let st = Command::new("systemctl")
                                .args(["--user", "restart", "chaldea-uplink.service"])
                                .status();
                            match st {
                                Ok(s) if s.success() => {
                                    println!("{GREEN}Restarted chaldea-uplink.service.{RESET}");
                                }
                                _ => {
                                    println!(
                                        "{YELLOW}Could not restart chaldea-uplink.service automatically; run `systemctl --user restart chaldea-uplink.service`.{RESET}"
                                    );
                                }
                            }
                        }
                    } else {
                        println!(
                            "{DIM}If Uplink is already running, run `chaldea restart` to apply.{RESET}"
                        );
                    }
                } else {
                    println!("\nNo changes made.");
                }
                return Ok(());
            }
            Some(7) | None => {
                if doc.dirty
                    && !prompt_yes_no_inline(
                        "\nYou have unsaved changes. Discard and exit?",
                        false,
                    )?
                {
                    continue;
                }
                println!("\nExited without saving.");
                return Ok(());
            }
            _ => {}
        }
    }
}

fn edit_notify_menu(doc: &mut ConfigDoc) -> Result<(), Failure> {
    let mut cursor = 0usize;
    loop {
        let cfg = doc.effective_config()?;
        let n = &cfg.notify;
        clear_screen(doc, "Notifications ([notify]) — ntfy push alerts");

        let triggers_on = [
            n.on_start_failure,
            n.on_unexpected_exit,
            n.on_download_complete,
            n.on_maintenance_ready,
            n.on_thermal_throttle,
            n.on_node_unreachable,
            n.on_low_memory,
            n.on_quiet_hours,
            n.on_ups,
        ]
        .into_iter()
        .filter(|&b| b)
        .count();

        let items = vec![
            (
                "ntfy_url".to_owned(),
                opt_display(n.ntfy_url.as_deref(), "(disabled)").to_owned(),
            ),
            (
                "token (Bearer)".to_owned(),
                if n.token.as_deref().is_some_and(|t| !t.trim().is_empty()) {
                    "[set]".to_owned()
                } else {
                    "(unset)".to_owned()
                },
            ),
            (
                "Alert triggers (checkboxes)".to_owned(),
                format!("{triggers_on}/9 enabled"),
            ),
            (
                "node_unreachable_after_seconds".to_owned(),
                format!("{} s", n.node_unreachable_after_seconds),
            ),
            (
                "low_memory_gib".to_owned(),
                format!("{} GiB", n.low_memory_gib),
            ),
            (
                "Send test ntfy alert now".to_owned(),
                if n.ntfy_url.is_some() {
                    "POST a test message to ntfy_url".to_owned()
                } else {
                    "set ntfy_url first".to_owned()
                },
            ),
            ("← Back".to_owned(), String::new()),
        ];

        match prompt_select("Notifications settings:", &items, cursor)? {
            Some(0) => {
                cursor = 0;
                println!();
                let cur = opt_display(n.ntfy_url.as_deref(), "disabled");
                if let Some(val) = prompt_line_keep(
                    "ntfy topic URL (e.g. https://ntfy.sh/my-cluster)",
                    cur,
                    true,
                )? {
                    if let Err(e) = set_config_key(&mut doc.table, "notify.ntfy_url", &val) {
                        pause_message(&format!("{RED}Error: {e}{RESET}"));
                    } else {
                        doc.dirty = true;
                    }
                }
            }
            Some(1) => {
                cursor = 1;
                println!();
                let is_set = n.token.as_deref().is_some_and(|t| !t.trim().is_empty());
                if let Some(val) = prompt_secret_keep(
                    "ntfy Bearer token (raw token, without 'Bearer ' prefix)",
                    is_set,
                )? {
                    if let Err(e) = set_config_key(&mut doc.table, "notify.token", &val) {
                        pause_message(&format!("{RED}Error: {e}{RESET}"));
                    } else {
                        doc.dirty = true;
                    }
                }
            }
            Some(2) => {
                cursor = 2;
                println!();
                let toggles: [(&str, &str, bool); 9] = [
                    (
                        "notify.on_start_failure",
                        "model start / switch failures",
                        n.on_start_failure,
                    ),
                    (
                        "notify.on_unexpected_exit",
                        "serving group crash or OOM exit 137",
                        n.on_unexpected_exit,
                    ),
                    (
                        "notify.on_download_complete",
                        "HF model / core download finished",
                        n.on_download_complete,
                    ),
                    (
                        "notify.on_maintenance_ready",
                        "Spark OS/firmware update ready or failed",
                        n.on_maintenance_ready,
                    ),
                    (
                        "notify.on_thermal_throttle",
                        "GPU HW/SW thermal throttling",
                        n.on_thermal_throttle,
                    ),
                    (
                        "notify.on_node_unreachable",
                        "Spark node offline & recovery",
                        n.on_node_unreachable,
                    ),
                    (
                        "notify.on_low_memory",
                        "unified RAM below low_memory_gib",
                        n.on_low_memory,
                    ),
                    (
                        "notify.on_quiet_hours",
                        "scheduled quiet-hours unload / resume",
                        n.on_quiet_hours,
                    ),
                    (
                        "notify.on_ups",
                        "UPS mains outage / battery shutdown / restore",
                        n.on_ups,
                    ),
                ];
                let box_items: Vec<(String, String, bool)> = toggles
                    .iter()
                    .map(|(k, desc, on)| {
                        (
                            k.strip_prefix("notify.").unwrap_or(k).to_owned(),
                            (*desc).to_owned(),
                            *on,
                        )
                    })
                    .collect();
                let selected = prompt_checkboxes("Enable ntfy alerts for:", &box_items)?;
                for (idx, (key, _, prev)) in toggles.iter().enumerate() {
                    let next = selected.contains(&idx);
                    if next != *prev {
                        set_config_key(&mut doc.table, key, if next { "true" } else { "false" })?;
                        doc.dirty = true;
                    }
                }
            }
            Some(3) => {
                cursor = 3;
                println!();
                if let Some(val) = prompt_line_keep(
                    "Seconds offline before alerting",
                    &n.node_unreachable_after_seconds.to_string(),
                    false,
                )? {
                    if let Err(e) = set_config_key(
                        &mut doc.table,
                        "notify.node_unreachable_after_seconds",
                        &val,
                    ) {
                        pause_message(&format!("{RED}Error: {e}{RESET}"));
                    } else {
                        doc.dirty = true;
                    }
                }
            }
            Some(4) => {
                cursor = 4;
                println!();
                if let Some(val) = prompt_line_keep(
                    "Low unified-RAM threshold (GiB)",
                    &n.low_memory_gib.to_string(),
                    false,
                )? {
                    if let Err(e) = set_config_key(&mut doc.table, "notify.low_memory_gib", &val) {
                        pause_message(&format!("{RED}Error: {e}{RESET}"));
                    } else {
                        doc.dirty = true;
                    }
                }
            }
            Some(5) => {
                cursor = 5;
                if n.ntfy_url
                    .as_deref()
                    .map(str::trim)
                    .is_none_or(str::is_empty)
                {
                    pause_message(&format!("{YELLOW}Set notify.ntfy_url first.{RESET}"));
                    continue;
                }
                println!("\nSending test notification...");
                let env_map: std::collections::BTreeMap<String, String> = doc
                    .path
                    .parent()
                    .map(|dir| {
                        crate::cli::parse_uplink_env_file(&dir.join("uplink.env"))
                            .entries
                            .into_iter()
                            .collect()
                    })
                    .unwrap_or_default();
                let rt = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()?;
                let res = rt.block_on(crate::notify::send_test_with_env_lookup(
                    n,
                    Some("Chaldea test notification"),
                    Some("Test alert sent from `chaldea config`."),
                    |var| crate::cli::lookup_env_file_first(&env_map, var),
                ));
                match res {
                    Ok(outcome) => pause_message(&format!(
                        "{GREEN}Test alert delivered to {} ({} ms). Remember to Save & Exit!{RESET}",
                        outcome.ntfy_url_redacted, outcome.latency_ms
                    )),
                    Err(err) => pause_message(&format!("{RED}Delivery failed: {err}{RESET}")),
                }
            }
            Some(6) | None => return Ok(()),
            _ => {}
        }
    }
}

fn edit_catalog_menu(doc: &mut ConfigDoc) -> Result<(), Failure> {
    let mut cursor = 0usize;
    loop {
        let cfg = doc.effective_config()?;
        let c = &cfg.catalog;
        clear_screen(
            doc,
            "Storage & Catalog ([catalog]) — cold storage vs local NVMe cores",
        );

        let cores_shown = c
            .cores_dir
            .as_deref()
            .map(|p| p.display().to_string())
            .unwrap_or_else(|| format!("{} (default)", c.effective_cores_dir().display()));

        let items = vec![
            (
                "models_dir (Ignition / NFS)".to_owned(),
                c.models_dir.display().to_string(),
            ),
            ("cores_dir (local NVMe cores)".to_owned(), cores_shown),
            ("hf_program".to_owned(), c.hf_program.display().to_string()),
            (
                "cache_ttl_seconds".to_owned(),
                format!("{} s", c.cache_ttl_seconds),
            ),
            (
                "timeout_seconds".to_owned(),
                format!("{} s", c.timeout_seconds),
            ),
            ("← Back".to_owned(), String::new()),
        ];

        match prompt_select("Storage & Catalog settings:", &items, cursor)? {
            Some(0) => {
                cursor = 0;
                println!();
                let cur = c.models_dir.display().to_string();
                let next = prompt_path("Ignition source models directory", &cur)?;
                if next != cur {
                    set_config_key(&mut doc.table, "catalog.models_dir", &next)?;
                    doc.dirty = true;
                }
            }
            Some(1) => {
                cursor = 1;
                println!();
                let cur = c
                    .cores_dir
                    .as_deref()
                    .map(|p| p.display().to_string())
                    .unwrap_or_else(|| c.effective_cores_dir().display().to_string());
                let next = prompt_path(
                    "Local FLARE cores directory ('-' to reset to ~/hyperflare/flare-cores)",
                    &cur,
                )?;
                if next != cur {
                    set_config_key(&mut doc.table, "catalog.cores_dir", &next)?;
                    doc.dirty = true;
                }
            }
            Some(2) => {
                cursor = 2;
                println!();
                let cur = c.hf_program.display().to_string();
                let next = prompt_path("hf CLI executable path", &cur)?;
                if next != cur {
                    set_config_key(&mut doc.table, "catalog.hf_program", &next)?;
                    doc.dirty = true;
                }
            }
            Some(3) => {
                cursor = 3;
                println!();
                if let Some(val) = prompt_line_keep(
                    "Catalog cache TTL (seconds)",
                    &c.cache_ttl_seconds.to_string(),
                    false,
                )? {
                    if let Err(e) =
                        set_config_key(&mut doc.table, "catalog.cache_ttl_seconds", &val)
                    {
                        pause_message(&format!("{RED}Error: {e}{RESET}"));
                    } else {
                        doc.dirty = true;
                    }
                }
            }
            Some(4) => {
                cursor = 4;
                println!();
                if let Some(val) = prompt_line_keep(
                    "Download timeout (seconds)",
                    &c.timeout_seconds.to_string(),
                    false,
                )? {
                    if let Err(e) = set_config_key(&mut doc.table, "catalog.timeout_seconds", &val)
                    {
                        pause_message(&format!("{RED}Error: {e}{RESET}"));
                    } else {
                        doc.dirty = true;
                    }
                }
            }
            Some(5) | None => return Ok(()),
            _ => {}
        }
    }
}

fn edit_cluster_menu(doc: &mut ConfigDoc) -> Result<(), Failure> {
    let mut cursor = 0usize;
    loop {
        let cfg = doc.effective_config()?;
        clear_screen(doc, "Cluster & Topology — Orbit cluster and CX-7 fabric");

        let mount = cfg
            .topology
            .shared_models_mount
            .as_deref()
            .map(|p| p.display().to_string())
            .unwrap_or_else(|| "(unset)".into());

        let items = vec![
            (
                "cluster".to_owned(),
                opt_display(cfg.cluster.as_deref(), "(Orbit default)").to_owned(),
            ),
            (
                "orbit_backend".to_owned(),
                cfg.orbit_backend.as_str().to_owned(),
            ),
            (
                "topology.kind".to_owned(),
                cfg.topology.kind.as_str().to_owned(),
            ),
            ("topology.shared_models_mount".to_owned(), mount),
            ("← Back".to_owned(), String::new()),
        ];

        match prompt_select("Cluster & Topology settings:", &items, cursor)? {
            Some(0) => {
                cursor = 0;
                println!();
                let cur = opt_display(cfg.cluster.as_deref(), "Orbit default");
                if let Some(val) = prompt_line_keep("Orbit cluster name", cur, true)? {
                    set_config_key(&mut doc.table, "cluster", &val)?;
                    doc.dirty = true;
                }
            }
            Some(1) => {
                cursor = 1;
                println!();
                let opts = vec![
                    (
                        "auto".to_owned(),
                        "try CLI --json, fall back to native wire".to_owned(),
                    ),
                    (
                        "cli".to_owned(),
                        "always shell out to `flare orbit`".to_owned(),
                    ),
                    (
                        "wire".to_owned(),
                        "speak encrypted Orbit wire protocol directly".to_owned(),
                    ),
                ];
                let init = match cfg.orbit_backend.as_str() {
                    "cli" => 1,
                    "wire" => 2,
                    _ => 0,
                };
                if let Some(idx) = prompt_select("Select orbit_backend:", &opts, init)? {
                    set_config_key(&mut doc.table, "orbit_backend", &opts[idx].0)?;
                    doc.dirty = true;
                }
            }
            Some(2) => {
                cursor = 2;
                println!();
                let opts = vec![
                    ("ring".to_owned(), "switchless closed CX-7 ring".to_owned()),
                    (
                        "chain".to_owned(),
                        "switchless open CX-7 daisy chain".to_owned(),
                    ),
                    (
                        "switched".to_owned(),
                        "switched RoCE fabric (any subset)".to_owned(),
                    ),
                ];
                let init = match cfg.topology.kind.as_str() {
                    "chain" => 1,
                    "switched" => 2,
                    _ => 0,
                };
                if let Some(idx) = prompt_select("Select CX-7 topology.kind:", &opts, init)? {
                    set_config_key(&mut doc.table, "topology.kind", &opts[idx].0)?;
                    doc.dirty = true;
                }
            }
            Some(3) => {
                cursor = 3;
                println!();
                let cur = cfg
                    .topology
                    .shared_models_mount
                    .as_deref()
                    .map(|p| p.display().to_string())
                    .unwrap_or_default();
                let next = prompt_path(
                    "Shared network models mount (e.g. /mnt/models, '-' to clear)",
                    &cur,
                )?;
                if next != cur {
                    set_config_key(&mut doc.table, "topology.shared_models_mount", &next)?;
                    doc.dirty = true;
                }
            }
            Some(4) | None => return Ok(()),
            _ => {}
        }
    }
}

fn edit_network_menu(doc: &mut ConfigDoc) -> Result<(), Failure> {
    let mut cursor = 0usize;
    loop {
        let cfg = doc.effective_config()?;
        clear_screen(
            doc,
            "Network & SSH — Uplink listener and peer-node telemetry",
        );

        let items = vec![
            ("listen".to_owned(), cfg.listen.clone()),
            (
                "public_host".to_owned(),
                opt_display(cfg.public_host.as_deref(), "(auto)").to_owned(),
            ),
            (
                "ssh.enabled (Enter to toggle)".to_owned(),
                if cfg.ssh.enabled {
                    "true".to_owned()
                } else {
                    "false".to_owned()
                },
            ),
            (
                "ssh.user".to_owned(),
                opt_display(cfg.ssh.user.as_deref(), "(current user)").to_owned(),
            ),
            (
                "ssh.interval_seconds".to_owned(),
                format!("{} s", cfg.ssh.interval_seconds),
            ),
            ("← Back".to_owned(), String::new()),
        ];

        match prompt_select("Network & SSH settings:", &items, cursor)? {
            Some(0) => {
                cursor = 0;
                println!();
                if let Some(val) = prompt_line_keep("Uplink listen address", &cfg.listen, false)? {
                    if let Err(e) = set_config_key(&mut doc.table, "listen", &val) {
                        pause_message(&format!("{RED}Error: {e}{RESET}"));
                    } else {
                        doc.dirty = true;
                    }
                }
            }
            Some(1) => {
                cursor = 1;
                println!();
                let cur = opt_display(cfg.public_host.as_deref(), "auto");
                if let Some(val) = prompt_line_keep("Public host/IP for model URLs", cur, true)? {
                    set_config_key(&mut doc.table, "public_host", &val)?;
                    doc.dirty = true;
                }
            }
            Some(2) => {
                cursor = 2;
                let next = !cfg.ssh.enabled;
                set_config_key(
                    &mut doc.table,
                    "ssh.enabled",
                    if next { "true" } else { "false" },
                )?;
                doc.dirty = true;
            }
            Some(3) => {
                cursor = 3;
                println!();
                let cur = opt_display(cfg.ssh.user.as_deref(), "current user");
                if let Some(val) = prompt_line_keep("SSH username for peer nodes", cur, true)? {
                    set_config_key(&mut doc.table, "ssh.user", &val)?;
                    doc.dirty = true;
                }
            }
            Some(4) => {
                cursor = 4;
                println!();
                if let Some(val) = prompt_line_keep(
                    "SSH telemetry poll interval (seconds)",
                    &cfg.ssh.interval_seconds.to_string(),
                    false,
                )? {
                    if let Err(e) = set_config_key(&mut doc.table, "ssh.interval_seconds", &val) {
                        pause_message(&format!("{RED}Error: {e}{RESET}"));
                    } else {
                        doc.dirty = true;
                    }
                }
            }
            Some(5) | None => return Ok(()),
            _ => {}
        }
    }
}

fn edit_openai_menu(doc: &mut ConfigDoc) -> Result<(), Failure> {
    let mut cursor = 0usize;
    loop {
        let cfg = doc.effective_config()?;
        let oa = &cfg.openai;
        let hs = &oa.hotswap;
        clear_screen(
            doc,
            "OpenAI Router & Hotswap ([openai] / [openai.hotswap]) — dedicated :7979 inference router",
        );

        let items = vec![
            (
                "openai.enabled (Enter to toggle)".to_owned(),
                oa.enabled.to_string(),
            ),
            ("openai.listen".to_owned(), oa.listen.clone()),
            (
                "openai.public_url".to_owned(),
                opt_display(oa.public_url.as_deref(), "(unset)").to_owned(),
            ),
            (
                "openai.require_auth (Enter to toggle)".to_owned(),
                oa.require_auth.to_string(),
            ),
            (
                "openai.api_key_env".to_owned(),
                opt_display(
                    oa.api_key_env
                        .as_deref()
                        .map(crate::util::sanitize_env_var_display),
                    "(unset)",
                )
                .to_owned(),
            ),
            (
                "openai.active_model_alias".to_owned(),
                opt_display(oa.active_model_alias.as_deref(), "(disabled)").to_owned(),
            ),
            (
                "openai.hotswap.enabled (Enter to toggle)".to_owned(),
                hs.enabled.to_string(),
            ),
            (
                "openai.hotswap.include_saved_groups (Enter to toggle)".to_owned(),
                hs.include_saved_groups.to_string(),
            ),
            (
                "openai.hotswap.idle_unload_minutes".to_owned(),
                format!("{} min (0 = off)", hs.idle_unload_minutes),
            ),
            (
                "openai.hotswap.min_dwell_seconds".to_owned(),
                format!("{} s", hs.min_dwell_seconds),
            ),
            (
                "openai.hotswap.swap_timeout_seconds".to_owned(),
                format!("{} s", hs.swap_timeout_seconds),
            ),
            ("← Back".to_owned(), String::new()),
        ];

        match prompt_select("OpenAI Router & Hotswap settings:", &items, cursor)? {
            Some(0) => {
                cursor = 0;
                set_config_key(&mut doc.table, "openai.enabled", &(!oa.enabled).to_string())?;
                doc.dirty = true;
            }
            Some(1) => {
                cursor = 1;
                println!();
                if let Some(val) = prompt_line_keep("OpenAI listen address", &oa.listen, false)? {
                    if let Err(e) = set_config_key(&mut doc.table, "openai.listen", &val) {
                        pause_message(&format!("{RED}Error: {e}{RESET}"));
                    } else {
                        doc.dirty = true;
                    }
                }
            }
            Some(2) => {
                cursor = 2;
                println!();
                let cur = opt_display(oa.public_url.as_deref(), "unset");
                if let Some(val) = prompt_line_keep("OpenAI public URL", cur, true)? {
                    if let Err(e) = set_config_key(&mut doc.table, "openai.public_url", &val) {
                        pause_message(&format!("{RED}Error: {e}{RESET}"));
                    } else {
                        doc.dirty = true;
                    }
                }
            }
            Some(3) => {
                cursor = 3;
                set_config_key(
                    &mut doc.table,
                    "openai.require_auth",
                    &(!oa.require_auth).to_string(),
                )?;
                doc.dirty = true;
            }
            Some(4) => {
                cursor = 4;
                println!();
                let cur = opt_display(
                    oa.api_key_env
                        .as_deref()
                        .map(crate::util::sanitize_env_var_display),
                    "CHALDEA_OPENAI_API_KEY",
                );
                if let Some(val) = prompt_line_keep("OpenAI API key env var", cur, true)? {
                    if let Err(e) = set_config_key(&mut doc.table, "openai.api_key_env", &val) {
                        pause_message(&format!("{RED}Error: {e}{RESET}"));
                    } else {
                        doc.dirty = true;
                    }
                }
            }
            Some(5) => {
                cursor = 5;
                println!();
                let cur = opt_display(oa.active_model_alias.as_deref(), "disabled");
                if let Some(val) = prompt_line_keep(
                    "Active-model alias (e.g. 'active', never triggers hotswap)",
                    cur,
                    true,
                )? {
                    set_config_key(&mut doc.table, "openai.active_model_alias", &val)?;
                    doc.dirty = true;
                }
            }
            Some(6) => {
                cursor = 6;
                set_config_key(
                    &mut doc.table,
                    "openai.hotswap.enabled",
                    &(!hs.enabled).to_string(),
                )?;
                doc.dirty = true;
            }
            Some(7) => {
                cursor = 7;
                set_config_key(
                    &mut doc.table,
                    "openai.hotswap.include_saved_groups",
                    &(!hs.include_saved_groups).to_string(),
                )?;
                doc.dirty = true;
            }
            Some(8) => {
                cursor = 8;
                println!();
                if let Some(val) = prompt_line_keep(
                    "Idle auto-unload timeout (minutes, 0 disables)",
                    &hs.idle_unload_minutes.to_string(),
                    false,
                )? {
                    if let Err(e) =
                        set_config_key(&mut doc.table, "openai.hotswap.idle_unload_minutes", &val)
                    {
                        pause_message(&format!("{RED}Error: {e}{RESET}"));
                    } else {
                        doc.dirty = true;
                    }
                }
            }
            Some(9) => {
                cursor = 9;
                println!();
                if let Some(val) = prompt_line_keep(
                    "Minimum dwell cooldown (seconds)",
                    &hs.min_dwell_seconds.to_string(),
                    false,
                )? {
                    if let Err(e) =
                        set_config_key(&mut doc.table, "openai.hotswap.min_dwell_seconds", &val)
                    {
                        pause_message(&format!("{RED}Error: {e}{RESET}"));
                    } else {
                        doc.dirty = true;
                    }
                }
            }
            Some(10) => {
                cursor = 10;
                println!();
                if let Some(val) = prompt_line_keep(
                    "Hotswap cold-load wait timeout (seconds, 10..=1800)",
                    &hs.swap_timeout_seconds.to_string(),
                    false,
                )? {
                    if let Err(e) =
                        set_config_key(&mut doc.table, "openai.hotswap.swap_timeout_seconds", &val)
                    {
                        pause_message(&format!("{RED}Error: {e}{RESET}"));
                    } else {
                        doc.dirty = true;
                    }
                }
            }
            Some(11) | None => return Ok(()),
            _ => {}
        }
    }
}

fn edit_astrolabe_menu(doc: &mut ConfigDoc) -> Result<(), Failure> {
    let mut cursor = 0usize;
    loop {
        let cfg = doc.effective_config()?;
        clear_screen(doc, "Benchmarks ([astrolabe]) — astrolabe runner settings");

        let items = vec![
            (
                "astrolabe.program".to_owned(),
                cfg.astrolabe.program.display().to_string(),
            ),
            (
                "astrolabe.timeout_seconds".to_owned(),
                format!("{} s", cfg.astrolabe.timeout_seconds),
            ),
            ("← Back".to_owned(), String::new()),
        ];

        match prompt_select("Benchmarks settings:", &items, cursor)? {
            Some(0) => {
                cursor = 0;
                println!();
                let cur = cfg.astrolabe.program.display().to_string();
                let next = prompt_path("astrolabe executable path", &cur)?;
                if next != cur {
                    set_config_key(&mut doc.table, "astrolabe.program", &next)?;
                    doc.dirty = true;
                }
            }
            Some(1) => {
                cursor = 1;
                println!();
                if let Some(val) = prompt_line_keep(
                    "Benchmark timeout (seconds)",
                    &cfg.astrolabe.timeout_seconds.to_string(),
                    false,
                )? {
                    if let Err(e) =
                        set_config_key(&mut doc.table, "astrolabe.timeout_seconds", &val)
                    {
                        pause_message(&format!("{RED}Error: {e}{RESET}"));
                    } else {
                        doc.dirty = true;
                    }
                }
            }
            Some(2) | None => return Ok(()),
            _ => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    #[test]
    fn set_config_key_preserves_unrelated_sections_and_validates() {
        let dir = std::env::temp_dir().join(format!("chaldea-cfgtui-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();

        fs::write(
            dir.join("uplink.toml"),
            r#"
cluster = "ring"
listen = "0.0.0.0:7575"

[tls]
cert = "/tmp/cert.pem"
key = "/tmp/key.pem"

[[service]]
id = "comfy-0"
kind = "comfy"
driver = "command"
url = "http://127.0.0.1:7676"
"#,
        )
        .unwrap();

        let mut doc = ConfigDoc::load(&dir).unwrap();
        set_config_key(
            &mut doc.table,
            "notify.ntfy_url",
            "https://ntfy.sh/test-topic",
        )
        .unwrap();
        set_config_key(&mut doc.table, "notify.token", "tk_secret").unwrap();
        set_config_key(&mut doc.table, "notify.on_low_memory", "false").unwrap();
        set_config_key(&mut doc.table, "notify.on_quiet_hours", "false").unwrap();
        set_config_key(&mut doc.table, "notify.on_ups", "false").unwrap();
        set_config_key(&mut doc.table, "notify.low_memory_gib", "8").unwrap();
        set_config_key(&mut doc.table, "catalog.cores_dir", "/var/lib/flare-cores").unwrap();
        set_config_key(&mut doc.table, "topology.kind", "ring").unwrap();
        set_config_key(&mut doc.table, "ssh.enabled", "true").unwrap();
        doc.save().unwrap();

        let reloaded = Config::load(&dir).unwrap();
        assert_eq!(
            reloaded.notify.ntfy_url.as_deref(),
            Some("https://ntfy.sh/test-topic")
        );
        assert_eq!(reloaded.notify.token.as_deref(), Some("tk_secret"));
        assert!(!reloaded.notify.on_low_memory);
        assert!(!reloaded.notify.on_quiet_hours);
        assert!(!reloaded.notify.on_ups);
        assert_eq!(reloaded.notify.low_memory_gib, 8);
        assert_eq!(
            reloaded.catalog.cores_dir.as_deref(),
            Some(Path::new("/var/lib/flare-cores"))
        );
        assert_eq!(reloaded.topology.kind.as_str(), "ring");
        assert!(reloaded.ssh.enabled);
        // Unrelated sections preserved intact:
        assert!(reloaded.tls.is_some());
        assert_eq!(reloaded.services.len(), 1);
        assert_eq!(reloaded.services[0].id, "comfy-0");

        // File mode should be 0600 because notify.token is set:
        let mode = fs::metadata(dir.join("uplink.toml"))
            .unwrap()
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(mode, 0o600);

        // Clearing optional fields works cleanly:
        let mut doc2 = ConfigDoc::load(&dir).unwrap();
        set_config_key(&mut doc2.table, "notify.token", "none").unwrap();
        set_config_key(&mut doc2.table, "notify.ntfy_url", "-").unwrap();
        doc2.save().unwrap();
        let reloaded2 = Config::load(&dir).unwrap();
        assert!(reloaded2.notify.ntfy_url.is_none());
        assert!(reloaded2.notify.token.is_none());

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn set_config_key_supports_openai_hotswap_quiet_hours_ups_and_diffusion() {
        let mut table = toml::Table::new();
        set_config_key(&mut table, "openai.enabled", "true").unwrap();
        set_config_key(&mut table, "openai.public_url", "http://192.0.2.10:7979/v1").unwrap();
        set_config_key(&mut table, "openai.api_key_env", "CHALDEA_OPENAI_API_KEY").unwrap();
        set_config_key(&mut table, "openai.active_model_alias", "active").unwrap();
        set_config_key(&mut table, "openai.hotswap.enabled", "true").unwrap();
        set_config_key(&mut table, "openai.hotswap.include_saved_groups", "true").unwrap();
        set_config_key(&mut table, "openai.hotswap.idle_unload_minutes", "30").unwrap();
        set_config_key(&mut table, "openai.hotswap.swap_timeout_seconds", "240").unwrap();
        set_config_key(&mut table, "quiet_hours.enabled", "true").unwrap();
        set_config_key(&mut table, "quiet_hours.start_time", "02:00").unwrap();
        set_config_key(&mut table, "quiet_hours.end_time", "08:00").unwrap();
        set_config_key(&mut table, "quiet_hours.resume_mode", "last_running").unwrap();
        set_config_key(&mut table, "ups.enabled", "true").unwrap();
        set_config_key(&mut table, "ups.host", "192.0.2.50").unwrap();
        set_config_key(&mut table, "ups.ups_name", "rackups").unwrap();
        set_config_key(&mut table, "ups.low_battery_pct", "20").unwrap();
        set_config_key(&mut table, "flare_update.update_diffusion_recipes", "true").unwrap();

        let rendered = toml::to_string_pretty(&table).unwrap();
        let cfg = Config::parse_str(&rendered).unwrap().config;
        assert!(cfg.openai.enabled);
        assert_eq!(cfg.openai.active_model_alias.as_deref(), Some("active"));
        assert!(cfg.openai.hotswap.enabled);
        assert!(cfg.openai.hotswap.include_saved_groups);
        assert_eq!(cfg.openai.hotswap.idle_unload_minutes, 30);
        assert_eq!(cfg.openai.hotswap.swap_timeout_seconds, 240);
        assert!(cfg.quiet_hours.enabled);
        assert_eq!(cfg.quiet_hours.resume_mode.as_str(), "last_running");
        assert!(cfg.ups.enabled);
        assert_eq!(cfg.ups.ups_name, "rackups");
        assert_eq!(cfg.ups.low_battery_pct, 20);
        assert!(cfg.flare_update.update_diffusion_recipes);

        assert!(set_config_key(&mut table, "openai.public_url", "ftp://bad").is_err());
        assert!(set_config_key(&mut table, "openai.hotswap.swap_timeout_seconds", "5").is_err());
        assert!(set_config_key(&mut table, "ups.low_battery_pct", "101").is_err());
        assert!(set_config_key(&mut table, "quiet_hours.resume_mode", "bogus").is_err());
    }

    #[test]
    fn set_config_key_rejects_invalid_keys_and_values() {
        let mut table = toml::Table::new();
        assert!(set_config_key(&mut table, "notify.ntfy_url", "ftp://bad").is_err());
        assert!(set_config_key(&mut table, "topology.kind", "mesh").is_err());
        assert!(set_config_key(&mut table, "orbit_backend", "grpc").is_err());
        assert!(set_config_key(&mut table, "ssh.interval_seconds", "0").is_err());
        assert!(set_config_key(&mut table, "nonexistent.key", "1").is_err());
    }

    #[test]
    fn set_config_key_validates_ntfy_topic_url_and_bearer_token_prefix() {
        let mut table = toml::Table::new();
        for bad_url in [
            "https://ntfy.example.com",
            "https://ntfy.example.com/",
            "https://ntfy.example.com/chaldea/",
            "https:///ntfy.example.com/chaldea",
            "https://ntfy.example.com/a/%2e%2e/chaldea",
        ] {
            let err = set_config_key(&mut table, "notify.ntfy_url", bad_url)
                .expect_err(&format!("expected error for {bad_url}"));
            assert!(err.to_string().contains("topic path"), "{bad_url}: {err}");
        }
        for bad_tok in ["Bearer tk_123", "bearer tk_123", "  BEARER   tk_123"] {
            let err = set_config_key(&mut table, "notify.token", bad_tok)
                .expect_err(&format!("expected error for {bad_tok}"));
            assert!(
                err.to_string()
                    .contains("without a leading 'Bearer ' prefix"),
                "{bad_tok}: {err}"
            );
        }

        set_config_key(
            &mut table,
            "notify.ntfy_url",
            "https://proxy.example.com/ntfy/chaldea",
        )
        .unwrap();
        set_config_key(&mut table, "notify.token", "tk_raw_valid").unwrap();
        set_config_key(&mut table, "notify.ntfy_url", "none").unwrap();
        set_config_key(&mut table, "notify.token", "none").unwrap();
    }

    #[test]
    fn save_keeps_0600_when_openai_or_gateway_secrets_exist() {
        let dir = std::env::temp_dir().join(format!("chaldea-cfg-perm-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        fs::write(
            dir.join("uplink.toml"),
            r#"
[openai]
enabled = true
api_keys = ["sk-secret-key"]
"#,
        )
        .unwrap();

        let mut doc = ConfigDoc::load(&dir).unwrap();
        set_config_key(&mut doc.table, "public_host", "192.0.2.10").unwrap();
        doc.save().unwrap();
        let mode = fs::metadata(dir.join("uplink.toml"))
            .unwrap()
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(
            mode, 0o600,
            "uplink.toml with [openai].api_keys must stay 0600"
        );

        // Also check [[gateway_hook]] token without notify.token or openai.api_keys.
        fs::write(
            dir.join("uplink.toml"),
            r#"
[[gateway_hook]]
name = "dsh"
url = "http://198.51.100.20:7117/sync"
token = "gw-secret"
"#,
        )
        .unwrap();
        let mut doc2 = ConfigDoc::load(&dir).unwrap();
        set_config_key(&mut doc2.table, "public_host", "192.0.2.11").unwrap();
        doc2.save().unwrap();
        let mode2 = fs::metadata(dir.join("uplink.toml"))
            .unwrap()
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(
            mode2, 0o600,
            "uplink.toml with [[gateway_hook]].token must stay 0600"
        );

        // Editing a forward-compatible config preserves unknown future sections and existing 0600.
        let future_path = dir.join("uplink.toml");
        fs::write(
            &future_path,
            "schema_version = 2\nlisten = \"127.0.0.1:7575\"\n\n[future_section]\nenabled = true\nstart = \"02:00\"\n",
        )
        .unwrap();
        fs::set_permissions(&future_path, fs::Permissions::from_mode(0o600)).unwrap();
        let mut doc3 = ConfigDoc::load(&dir).unwrap();
        set_config_key(&mut doc3.table, "listen", "0.0.0.0:7575").unwrap();
        doc3.save().unwrap();
        let saved_text = fs::read_to_string(&future_path).unwrap();
        assert!(saved_text.contains("schema_version = 2"));
        assert!(saved_text.contains("[future_section]"));
        assert!(saved_text.contains("start = \"02:00\""));
        assert_eq!(
            fs::metadata(&future_path).unwrap().permissions().mode() & 0o777,
            0o600,
            "existing 0600 permissions must never be loosened on save"
        );

        // quiet_hours.start_time / end_time validate against the actual sibling value in table.
        let mut qh_table = toml::Table::new();
        set_config_key(&mut qh_table, "quiet_hours.end_time", "18:00").unwrap();
        set_config_key(&mut qh_table, "quiet_hours.start_time", "08:00").unwrap();
        assert!(
            set_config_key(&mut qh_table, "quiet_hours.start_time", "18:00").is_err(),
            "start_time equal to table end_time must be rejected"
        );
        set_config_key(&mut qh_table, "quiet_hours.end_time", "02:00").unwrap();

        let _ = fs::remove_dir_all(&dir);
    }
}
