//! Comment-preserving edits for `uplink.toml`.
//!
//! Prompt code still builds plain `toml::Table` values. This module merges the difference
//! between the original and updated tables into a `toml_edit` document, so untouched keys,
//! comments, whitespace, and tables keep their original formatting.

use std::fmt;
use std::fs;
use std::path::Path;

use toml_edit::{Array, ArrayOfTables, DocumentMut, InlineTable, Item, Table, Value as EditValue};

use super::*;
use crate::config::{Config, ConfigLoadReport, ensure_private_dir_0700, write_atomic_bytes_0600};

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum ConfigDocError {
    Validation(String),
    Io(String),
}

impl fmt::Display for ConfigDocError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Validation(msg) | Self::Io(msg) => f.write_str(msg),
        }
    }
}

impl std::error::Error for ConfigDocError {}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ConfiguredSetting {
    pub section: String,
    pub key: String,
    pub display_value: String,
}

fn edit_value(value: &toml::Value) -> EditValue {
    match value {
        toml::Value::String(value) => EditValue::from(value.clone()),
        toml::Value::Integer(value) => EditValue::from(*value),
        toml::Value::Float(value) => EditValue::from(*value),
        toml::Value::Boolean(value) => EditValue::from(*value),
        toml::Value::Datetime(value) => EditValue::from(value.to_string()),
        toml::Value::Array(items) => {
            let mut array = Array::new();
            for item in items {
                array.push(edit_value(item));
            }
            EditValue::Array(array)
        }
        toml::Value::Table(table) => {
            let mut inline = InlineTable::new();
            for (key, value) in table {
                inline.insert(key, edit_value(value));
            }
            EditValue::InlineTable(inline)
        }
    }
}

fn edit_table(table: &toml::Table) -> Table {
    let mut out = Table::new();
    for (key, value) in table {
        out.insert(key, edit_item(value));
    }
    out
}

fn is_array_of_tables(items: &[toml::Value]) -> bool {
    !items.is_empty()
        && items
            .iter()
            .all(|item| matches!(item, toml::Value::Table(_)))
}

fn edit_array_of_tables(items: &[toml::Value]) -> ArrayOfTables {
    let mut tables = ArrayOfTables::new();
    for item in items {
        if let toml::Value::Table(table) = item {
            tables.push(edit_table(table));
        }
    }
    tables
}

fn edit_item(value: &toml::Value) -> Item {
    match value {
        toml::Value::Table(table) => Item::Table(edit_table(table)),
        toml::Value::Array(items) if is_array_of_tables(items) => {
            Item::ArrayOfTables(edit_array_of_tables(items))
        }
        _ => Item::Value(edit_value(value)),
    }
}

fn row_name(table: &toml::Table) -> Option<&str> {
    table.get("name").and_then(toml::Value::as_str)
}

fn edit_row_name(table: &Table) -> Option<&str> {
    table.get("name").and_then(Item::as_str)
}

fn copy_unpositioned(table: &Table) -> Table {
    let mut copy = Table::new();
    *copy.decor_mut() = table.decor().clone();
    for (key, item) in table.iter() {
        let Some((formatted, _)) = table.get_key_value(key) else {
            continue;
        };
        let item = match item {
            Item::Table(nested) => Item::Table(copy_unpositioned(nested)),
            Item::ArrayOfTables(nested) => {
                let mut copy = ArrayOfTables::new();
                for table in nested.iter() {
                    copy.push(copy_unpositioned(table));
                }
                Item::ArrayOfTables(copy)
            }
            other => other.clone(),
        };
        copy.insert_formatted(formatted, item);
    }
    copy
}

fn merge_array_of_tables(
    existing: &mut ArrayOfTables,
    original: &[toml::Value],
    updated: &[toml::Value],
) {
    let mut next = ArrayOfTables::new();
    for new_row in updated.iter().filter_map(toml::Value::as_table) {
        let reused = row_name(new_row).and_then(|name| {
            let old = original
                .iter()
                .filter_map(toml::Value::as_table)
                .find(|old| row_name(old) == Some(name))?;
            let doc = existing
                .iter()
                .find(|row| edit_row_name(row) == Some(name))?;
            Some((old, doc))
        });
        let table = match reused {
            Some((old, doc)) => {
                // Copy decor and formatted keys but not the document position, so rows render in
                // array order rather than in the old document's position order.
                let mut table = copy_unpositioned(doc);
                merge_table(&mut table, old, new_row);
                table
            }
            None => edit_table(new_row),
        };
        next.push(table);
    }
    *existing = next;
}

fn merge_table(table: &mut Table, original: &toml::Table, updated: &toml::Table) {
    for key in original.keys() {
        if !updated.contains_key(key) {
            table.remove(key);
        }
    }
    for (key, new_value) in updated {
        match (original.get(key), new_value) {
            (Some(toml::Value::Table(old_table)), toml::Value::Table(new_table)) => {
                if table.get(key).and_then(Item::as_table).is_some() {
                    let entry = table
                        .get_mut(key)
                        .and_then(Item::as_table_mut)
                        .expect("checked table above");
                    merge_table(entry, old_table, new_table);
                } else {
                    table.insert(key, Item::Table(edit_table(new_table)));
                }
            }
            (Some(toml::Value::Array(old_items)), toml::Value::Array(new_items))
                if old_items != new_items
                    && is_array_of_tables(old_items)
                    && is_array_of_tables(new_items) =>
            {
                if let Some(tables) = table.get_mut(key).and_then(Item::as_array_of_tables_mut) {
                    merge_array_of_tables(tables, old_items, new_items);
                } else {
                    table.insert(key, Item::ArrayOfTables(edit_array_of_tables(new_items)));
                }
            }
            (previous, _next) if previous == Some(new_value) => {}
            _ => {
                table.insert(key, edit_item(new_value));
            }
        }
    }
}

/// Parse the current `uplink.toml` into a plain table (for diffing against prompt mutations).
pub(crate) fn load_table(config_dir: &Path) -> Result<toml::Table, Failure> {
    let path = config_dir.join("uplink.toml");
    let text = fs::read_to_string(&path)
        .map_err(|error| format!("cannot read {}: {error}", path.display()))?;
    text.parse::<toml::Table>()
        .map_err(|error| format!("cannot parse {}: {error}", path.display()).into())
}

/// Apply `original -> updated` to the existing document while preserving comments and formatting,
/// validate the rendered result in a single pass, back up the previous file, and write the result
/// atomically with mode `0600`.
pub(crate) fn save_with_comments(
    config_dir: &Path,
    original: &toml::Table,
    updated: &toml::Table,
    backup_existing: bool,
) -> Result<ConfigLoadReport, ConfigDocError> {
    let path = config_dir.join("uplink.toml");
    let old_text = match fs::read_to_string(&path) {
        Ok(text) => text,
        Err(error) if error.kind() == io::ErrorKind::NotFound => String::new(),
        Err(error) => {
            return Err(ConfigDocError::Io(format!(
                "cannot read {}: {error}",
                path.display()
            )));
        }
    };
    let mut document = if old_text.trim().is_empty() {
        DocumentMut::new()
    } else {
        old_text.parse::<DocumentMut>().map_err(|error| {
            ConfigDocError::Validation(format!("cannot parse {}: {error}", path.display()))
        })?
    };
    merge_table(document.as_table_mut(), original, updated);
    let rendered = document.to_string();
    let report = Config::parse_str(&rendered).map_err(|error| {
        ConfigDocError::Validation(format!("updated uplink.toml failed validation: {error}"))
    })?;
    ensure_private_dir_0700(config_dir).map_err(|error| {
        ConfigDocError::Io(format!("cannot prepare {}: {error}", config_dir.display()))
    })?;
    if backup_existing && path.exists() {
        let backup = config_dir.join("uplink.toml.bak");
        write_atomic_bytes_0600(&backup, old_text.as_bytes()).map_err(|error| {
            ConfigDocError::Io(format!("cannot back up {}: {error}", backup.display()))
        })?;
    }
    write_atomic_bytes_0600(&path, rendered.as_bytes())
        .map_err(|error| ConfigDocError::Io(format!("cannot write {}: {error}", path.display())))?;
    Ok(report)
}

fn push_setting(
    out: &mut Vec<ConfiguredSetting>,
    section: &str,
    key: &str,
    display_value: impl Into<String>,
) {
    out.push(ConfiguredSetting {
        section: section.to_owned(),
        key: key.to_owned(),
        display_value: display_value.into(),
    });
}

fn format_list(items: &[String]) -> String {
    format!("[{}]", items.join(", "))
}

fn format_map_keys(map: &BTreeMap<String, String>) -> String {
    let keys: Vec<&str> = map.keys().map(String::as_str).collect();
    format!("[{}]", keys.join(", "))
}

fn format_string_map(map: &BTreeMap<String, String>) -> String {
    let pairs: Vec<String> = map.iter().map(|(k, v)| format!("{k}={v}")).collect();
    format!("{{{}}}", pairs.join(", "))
}

/// Summarize every non-default setting and configured section in a parsed `uplink.toml` table
/// with all secrets, tokens, and secret URLs strictly redacted.
pub(crate) fn describe_configured_settings(table: &toml::Table) -> Vec<ConfiguredSetting> {
    let mut out = Vec::new();
    let rendered = match toml::to_string(table) {
        Ok(text) => text,
        Err(_) => return out,
    };
    let report = match Config::parse_str(&rendered) {
        Ok(report) => report,
        Err(_) => {
            // Fallback for invalid/partial configs (e.g. before `--force`): surface top-level keys only.
            for key in table.keys() {
                let display = match key.as_str() {
                    "orbit_key" => "configured".to_owned(),
                    _ => "present (invalid config)".to_owned(),
                };
                push_setting(&mut out, "general", key, display);
            }
            return out;
        }
    };
    let cfg = &report.config;
    let def = Config::default();

    // Top-level settings
    if cfg.listen != def.listen {
        push_setting(&mut out, "general", "listen", &cfg.listen);
    }
    if let Some(ref host) = cfg.public_host {
        push_setting(&mut out, "general", "public_host", host);
    }
    if let Some(ref cluster) = cfg.cluster {
        push_setting(&mut out, "general", "cluster", cluster);
    }
    if cfg.flare != def.flare {
        push_setting(
            &mut out,
            "general",
            "flare",
            cfg.flare.display().to_string(),
        );
    }
    if cfg.orbit_backend != def.orbit_backend {
        push_setting(
            &mut out,
            "general",
            "orbit_backend",
            cfg.orbit_backend.as_str(),
        );
    }
    if let Some(ref p) = cfg.orbit_config {
        push_setting(&mut out, "general", "orbit_config", p.display().to_string());
    }
    if cfg.orbit_key.is_some() {
        push_setting(&mut out, "general", "orbit_key", "configured");
    }
    if let Some(ver) = cfg.orbit_protocol_version {
        push_setting(
            &mut out,
            "general",
            "orbit_protocol_version",
            ver.to_string(),
        );
    }
    if let Some(ref url) = cfg.flare_metrics_url {
        push_setting(
            &mut out,
            "general",
            "flare_metrics_url",
            crate::gateway::redact_url_credentials(url),
        );
    }
    if !cfg.pre_start.is_empty() {
        push_setting(
            &mut out,
            "general",
            "pre_start",
            format_list(&cfg.pre_start),
        );
    }
    if cfg.pre_start_timeout_seconds != def.pre_start_timeout_seconds {
        push_setting(
            &mut out,
            "general",
            "pre_start_timeout_seconds",
            format!("{}s", cfg.pre_start_timeout_seconds),
        );
    }
    if cfg.start_timeout_seconds != def.start_timeout_seconds {
        push_setting(
            &mut out,
            "general",
            "start_timeout_seconds",
            format!("{}s", cfg.start_timeout_seconds),
        );
    }

    // [tls]
    if let Some(ref tls_cfg) = cfg.tls {
        push_setting(
            &mut out,
            "[tls]",
            "cert",
            tls_cfg.cert.display().to_string(),
        );
        push_setting(&mut out, "[tls]", "key", "configured");
    }

    // [ssh]
    if cfg.ssh.enabled != def.ssh.enabled {
        push_setting(&mut out, "[ssh]", "enabled", cfg.ssh.enabled.to_string());
    }
    if let Some(ref user) = cfg.ssh.user {
        push_setting(&mut out, "[ssh]", "user", user);
    }
    if cfg.ssh.interval_seconds != def.ssh.interval_seconds {
        push_setting(
            &mut out,
            "[ssh]",
            "interval_seconds",
            format!("{}s", cfg.ssh.interval_seconds),
        );
    }
    if let Some(ref p) = cfg.ssh.orbit_config {
        push_setting(&mut out, "[ssh]", "orbit_config", p.display().to_string());
    }
    if !cfg.ssh.nodes.is_empty() {
        push_setting(
            &mut out,
            "[ssh]",
            "nodes",
            format_string_map(&cfg.ssh.nodes),
        );
    }

    // [notify]
    if let Some(ref url) = cfg.notify.ntfy_url
        && !url.trim().is_empty()
    {
        push_setting(
            &mut out,
            "[notify]",
            "ntfy_url",
            crate::gateway::redact_secret_url(url),
        );
    }
    if cfg
        .notify
        .token
        .as_deref()
        .is_some_and(|t| !t.trim().is_empty())
    {
        push_setting(&mut out, "[notify]", "token", "configured");
    }
    if let Some(ref env_var) = cfg.notify.token_env
        && !env_var.trim().is_empty()
    {
        push_setting(
            &mut out,
            "[notify]",
            "token_env",
            crate::util::sanitize_env_var_display(env_var),
        );
    }
    for (name, current, default_val) in [
        (
            "on_start_failure",
            cfg.notify.on_start_failure,
            def.notify.on_start_failure,
        ),
        (
            "on_unexpected_exit",
            cfg.notify.on_unexpected_exit,
            def.notify.on_unexpected_exit,
        ),
        (
            "on_download_complete",
            cfg.notify.on_download_complete,
            def.notify.on_download_complete,
        ),
        (
            "on_maintenance_ready",
            cfg.notify.on_maintenance_ready,
            def.notify.on_maintenance_ready,
        ),
        (
            "on_thermal_throttle",
            cfg.notify.on_thermal_throttle,
            def.notify.on_thermal_throttle,
        ),
        (
            "on_node_unreachable",
            cfg.notify.on_node_unreachable,
            def.notify.on_node_unreachable,
        ),
        (
            "on_low_memory",
            cfg.notify.on_low_memory,
            def.notify.on_low_memory,
        ),
        (
            "on_quiet_hours",
            cfg.notify.on_quiet_hours,
            def.notify.on_quiet_hours,
        ),
        ("on_ups", cfg.notify.on_ups, def.notify.on_ups),
    ] {
        if current != default_val {
            push_setting(&mut out, "[notify]", name, current.to_string());
        }
    }
    if cfg.notify.node_unreachable_after_seconds != def.notify.node_unreachable_after_seconds {
        push_setting(
            &mut out,
            "[notify]",
            "node_unreachable_after_seconds",
            format!("{}s", cfg.notify.node_unreachable_after_seconds),
        );
    }
    if cfg.notify.low_memory_gib != def.notify.low_memory_gib {
        push_setting(
            &mut out,
            "[notify]",
            "low_memory_gib",
            format!("{} GiB", cfg.notify.low_memory_gib),
        );
    }

    // [astrolabe]
    if cfg.astrolabe.program != def.astrolabe.program {
        push_setting(
            &mut out,
            "[astrolabe]",
            "program",
            cfg.astrolabe.program.display().to_string(),
        );
    }
    if cfg.astrolabe.timeout_seconds != def.astrolabe.timeout_seconds {
        push_setting(
            &mut out,
            "[astrolabe]",
            "timeout_seconds",
            format!("{}s", cfg.astrolabe.timeout_seconds),
        );
    }
    if let Some(ref dir) = cfg.astrolabe.configured_output_dir() {
        push_setting(
            &mut out,
            "[astrolabe]",
            "output_dir",
            dir.display().to_string(),
        );
    }

    // [comfy]
    if let Some(ref comfy) = cfg.comfy {
        push_setting(
            &mut out,
            "[comfy]",
            "url",
            crate::gateway::redact_url_credentials(&comfy.url),
        );
        if let Some(ref pub_url) = comfy.public_url {
            push_setting(
                &mut out,
                "[comfy]",
                "public_url",
                crate::gateway::redact_url_credentials(pub_url),
            );
        }
        if let Some(ref group) = comfy.default_group {
            push_setting(&mut out, "[comfy]", "default_group", group);
        }
        if !comfy.start.is_empty() {
            push_setting(&mut out, "[comfy]", "start", format_list(&comfy.start));
        }
        if let Some(ref log) = comfy.log {
            push_setting(&mut out, "[comfy]", "log", log.display().to_string());
        }
    }

    // [maintenance]
    if cfg.maintenance.upgrade_cmd != def.maintenance.upgrade_cmd {
        push_setting(
            &mut out,
            "[maintenance]",
            "upgrade_cmd",
            format_list(&cfg.maintenance.upgrade_cmd),
        );
    }
    if cfg.maintenance.reboot_cmd != def.maintenance.reboot_cmd {
        push_setting(
            &mut out,
            "[maintenance]",
            "reboot_cmd",
            format_list(&cfg.maintenance.reboot_cmd),
        );
    }
    if cfg.maintenance.shutdown_cmd != def.maintenance.shutdown_cmd {
        push_setting(
            &mut out,
            "[maintenance]",
            "shutdown_cmd",
            format_list(&cfg.maintenance.shutdown_cmd),
        );
    }
    if cfg.maintenance.timeout_seconds != def.maintenance.timeout_seconds {
        push_setting(
            &mut out,
            "[maintenance]",
            "timeout_seconds",
            format!("{}s", cfg.maintenance.timeout_seconds),
        );
    }
    if !cfg.maintenance.nodes.is_empty() {
        push_setting(
            &mut out,
            "[maintenance]",
            "nodes",
            format_list(&cfg.maintenance.nodes),
        );
    }

    // [catalog]
    if cfg.catalog.models_dir != def.catalog.models_dir {
        push_setting(
            &mut out,
            "[catalog]",
            "models_dir",
            cfg.catalog.models_dir.display().to_string(),
        );
    }
    if let Some(ref dir) = cfg.catalog.cores_dir {
        push_setting(
            &mut out,
            "[catalog]",
            "cores_dir",
            dir.display().to_string(),
        );
    }
    if cfg.catalog.hf_program != def.catalog.hf_program {
        push_setting(
            &mut out,
            "[catalog]",
            "hf_program",
            cfg.catalog.hf_program.display().to_string(),
        );
    }
    if cfg.catalog.cache_ttl_seconds != def.catalog.cache_ttl_seconds {
        push_setting(
            &mut out,
            "[catalog]",
            "cache_ttl_seconds",
            format!("{}s", cfg.catalog.cache_ttl_seconds),
        );
    }
    if cfg.catalog.timeout_seconds != def.catalog.timeout_seconds {
        push_setting(
            &mut out,
            "[catalog]",
            "timeout_seconds",
            format!("{}s", cfg.catalog.timeout_seconds),
        );
    }
    if cfg.catalog.recipes != def.catalog.recipes {
        let names: Vec<String> = cfg
            .catalog
            .recipes
            .iter()
            .map(|r| {
                if let Some(ref local) = r.local_path {
                    format!("{} (local:{})", r.name, local.display())
                } else {
                    let repo = r
                        .repo
                        .as_deref()
                        .map(crate::gateway::redact_url_credentials)
                        .unwrap_or_else(|| "-".to_owned());
                    format!("{} ({repo}@{})", r.name, r.branch)
                }
            })
            .collect();
        push_setting(&mut out, "[catalog]", "recipes", format_list(&names));
    }
    if cfg.catalog.cores != def.catalog.cores {
        let names: Vec<String> = cfg
            .catalog
            .cores
            .iter()
            .map(|c| {
                let target = c.org.as_deref().or(c.repo.as_deref()).unwrap_or("-");
                format!("{} ({target})", c.name)
            })
            .collect();
        push_setting(&mut out, "[catalog]", "cores", format_list(&names));
    }

    // [topology]
    if cfg.topology.kind != def.topology.kind {
        push_setting(&mut out, "[topology]", "kind", cfg.topology.kind.as_str());
    }
    if !cfg.topology.nodes.is_empty() {
        push_setting(
            &mut out,
            "[topology]",
            "nodes",
            format_list(&cfg.topology.nodes),
        );
    }
    if let Some(ref mount) = cfg.topology.shared_models_mount {
        push_setting(
            &mut out,
            "[topology]",
            "shared_models_mount",
            mount.display().to_string(),
        );
    }

    // [retention]
    if cfg.retention.audit_max_bytes != def.retention.audit_max_bytes {
        push_setting(
            &mut out,
            "[retention]",
            "audit_max_bytes",
            cfg.retention.audit_max_bytes.to_string(),
        );
    }
    if cfg.retention.audit_keep_files != def.retention.audit_keep_files {
        push_setting(
            &mut out,
            "[retention]",
            "audit_keep_files",
            cfg.retention.audit_keep_files.to_string(),
        );
    }
    if cfg.retention.audit_retention_days != def.retention.audit_retention_days {
        push_setting(
            &mut out,
            "[retention]",
            "audit_retention_days",
            format!("{}d", cfg.retention.audit_retention_days),
        );
    }
    if cfg.retention.benchmark_keep_files != def.retention.benchmark_keep_files {
        push_setting(
            &mut out,
            "[retention]",
            "benchmark_keep_files",
            cfg.retention.benchmark_keep_files.to_string(),
        );
    }
    if cfg.retention.benchmark_retention_days != def.retention.benchmark_retention_days {
        push_setting(
            &mut out,
            "[retention]",
            "benchmark_retention_days",
            format!("{}d", cfg.retention.benchmark_retention_days),
        );
    }
    if cfg.retention.log_max_bytes != def.retention.log_max_bytes {
        push_setting(
            &mut out,
            "[retention]",
            "log_max_bytes",
            cfg.retention.log_max_bytes.to_string(),
        );
    }
    if cfg.retention.log_keep_files != def.retention.log_keep_files {
        push_setting(
            &mut out,
            "[retention]",
            "log_keep_files",
            cfg.retention.log_keep_files.to_string(),
        );
    }

    // [openai]
    if cfg.openai.enabled != def.openai.enabled {
        push_setting(
            &mut out,
            "[openai]",
            "enabled",
            cfg.openai.enabled.to_string(),
        );
    }
    if cfg.openai.listen != def.openai.listen {
        push_setting(&mut out, "[openai]", "listen", &cfg.openai.listen);
    }
    if let Some(ref url) = cfg.openai.public_url {
        push_setting(
            &mut out,
            "[openai]",
            "public_url",
            crate::gateway::redact_url_credentials(url),
        );
    }
    if cfg.openai.require_auth != def.openai.require_auth {
        push_setting(
            &mut out,
            "[openai]",
            "require_auth",
            cfg.openai.require_auth.to_string(),
        );
    }
    let key_count = cfg
        .openai
        .api_keys
        .iter()
        .filter(|k| !k.trim().is_empty())
        .count();
    if key_count > 0 {
        push_setting(
            &mut out,
            "[openai]",
            "api_keys",
            format!("{key_count} key(s) configured"),
        );
    }
    if let Some(ref env_var) = cfg.openai.api_key_env
        && !env_var.trim().is_empty()
    {
        push_setting(
            &mut out,
            "[openai]",
            "api_key_env",
            crate::util::sanitize_env_var_display(env_var),
        );
    }
    if let Some(ref alias) = cfg.openai.active_model_alias {
        push_setting(&mut out, "[openai]", "active_model_alias", alias);
    }
    if cfg.openai.include_http_services != def.openai.include_http_services {
        push_setting(
            &mut out,
            "[openai]",
            "include_http_services",
            cfg.openai.include_http_services.to_string(),
        );
    }
    if cfg.openai.max_body_bytes != def.openai.max_body_bytes {
        push_setting(
            &mut out,
            "[openai]",
            "max_body_bytes",
            cfg.openai.max_body_bytes.to_string(),
        );
    }
    if cfg.openai.connect_timeout_seconds != def.openai.connect_timeout_seconds {
        push_setting(
            &mut out,
            "[openai]",
            "connect_timeout_seconds",
            format!("{}s", cfg.openai.connect_timeout_seconds),
        );
    }

    // [openai.hotswap]
    let hs = &cfg.openai.hotswap;
    let dhs = &def.openai.hotswap;
    if hs.enabled != dhs.enabled {
        push_setting(
            &mut out,
            "[openai.hotswap]",
            "enabled",
            hs.enabled.to_string(),
        );
    }
    if hs.include_saved_groups != dhs.include_saved_groups {
        push_setting(
            &mut out,
            "[openai.hotswap]",
            "include_saved_groups",
            hs.include_saved_groups.to_string(),
        );
    }
    if !hs.allowed_groups.is_empty() {
        push_setting(
            &mut out,
            "[openai.hotswap]",
            "allowed_groups",
            format_list(&hs.allowed_groups),
        );
    }
    if !hs.exclude_groups.is_empty() {
        push_setting(
            &mut out,
            "[openai.hotswap]",
            "exclude_groups",
            format_list(&hs.exclude_groups),
        );
    }
    if !hs.model_map.is_empty() {
        push_setting(
            &mut out,
            "[openai.hotswap]",
            "model_map",
            format_string_map(&hs.model_map),
        );
    }
    if hs.min_dwell_seconds != dhs.min_dwell_seconds {
        push_setting(
            &mut out,
            "[openai.hotswap]",
            "min_dwell_seconds",
            format!("{}s", hs.min_dwell_seconds),
        );
    }
    if hs.drain_timeout_seconds != dhs.drain_timeout_seconds {
        push_setting(
            &mut out,
            "[openai.hotswap]",
            "drain_timeout_seconds",
            format!("{}s", hs.drain_timeout_seconds),
        );
    }
    if hs.swap_timeout_seconds != dhs.swap_timeout_seconds {
        push_setting(
            &mut out,
            "[openai.hotswap]",
            "swap_timeout_seconds",
            format!("{}s", hs.swap_timeout_seconds),
        );
    }
    if hs.max_waiters != dhs.max_waiters {
        push_setting(
            &mut out,
            "[openai.hotswap]",
            "max_waiters",
            hs.max_waiters.to_string(),
        );
    }
    if let Some(ref group) = hs.idle_return_group {
        push_setting(&mut out, "[openai.hotswap]", "idle_return_group", group);
    }
    if hs.idle_return_seconds != dhs.idle_return_seconds {
        push_setting(
            &mut out,
            "[openai.hotswap]",
            "idle_return_seconds",
            format!("{}s", hs.idle_return_seconds),
        );
    }
    if hs.idle_unload_minutes != dhs.idle_unload_minutes {
        push_setting(
            &mut out,
            "[openai.hotswap]",
            "idle_unload_minutes",
            format!("{}m", hs.idle_unload_minutes),
        );
    }
    if hs.idle_unload_action != dhs.idle_unload_action {
        push_setting(
            &mut out,
            "[openai.hotswap]",
            "idle_unload_action",
            hs.idle_unload_action.as_str(),
        );
    }
    if hs.idle_unload_sleep_level != dhs.idle_unload_sleep_level {
        push_setting(
            &mut out,
            "[openai.hotswap]",
            "idle_unload_sleep_level",
            format!("{:?}", hs.idle_unload_sleep_level).to_ascii_lowercase(),
        );
    }
    if hs.max_loaded_groups != dhs.max_loaded_groups {
        push_setting(
            &mut out,
            "[openai.hotswap]",
            "max_loaded_groups",
            hs.max_loaded_groups.to_string(),
        );
    }

    // [quiet_hours]
    let qh = &cfg.quiet_hours;
    let dqh = &def.quiet_hours;
    if qh.enabled != dqh.enabled {
        push_setting(&mut out, "[quiet_hours]", "enabled", qh.enabled.to_string());
    }
    if qh.start_time != dqh.start_time || qh.end_time != dqh.end_time {
        push_setting(
            &mut out,
            "[quiet_hours]",
            "window",
            format!("{}–{}", qh.start_time, qh.end_time),
        );
    }
    if qh.resume_mode != dqh.resume_mode {
        push_setting(
            &mut out,
            "[quiet_hours]",
            "resume_mode",
            qh.resume_mode.as_str(),
        );
    }
    if !qh.resume_groups.is_empty() {
        push_setting(
            &mut out,
            "[quiet_hours]",
            "resume_groups",
            format_list(&qh.resume_groups),
        );
    }
    if qh.stop_services != dqh.stop_services {
        push_setting(
            &mut out,
            "[quiet_hours]",
            "stop_services",
            qh.stop_services.to_string(),
        );
    }
    if qh.purge_caches != dqh.purge_caches {
        push_setting(
            &mut out,
            "[quiet_hours]",
            "purge_caches",
            qh.purge_caches.to_string(),
        );
    }

    // [ups]
    let ups = &cfg.ups;
    let dups = &def.ups;
    if ups.enabled != dups.enabled {
        push_setting(&mut out, "[ups]", "enabled", ups.enabled.to_string());
    }
    if ups.host != dups.host || ups.port != dups.port || ups.ups_name != dups.ups_name {
        push_setting(
            &mut out,
            "[ups]",
            "target",
            format!("{}@{}:{}", ups.ups_name, ups.host, ups.port),
        );
    }
    if ups.shutdown_after_seconds != dups.shutdown_after_seconds {
        push_setting(
            &mut out,
            "[ups]",
            "shutdown_after_seconds",
            format!("{}s", ups.shutdown_after_seconds),
        );
    }
    if ups.low_battery_pct != dups.low_battery_pct {
        push_setting(
            &mut out,
            "[ups]",
            "low_battery_pct",
            format!("{}%", ups.low_battery_pct),
        );
    }
    if ups.on_restore != dups.on_restore {
        push_setting(&mut out, "[ups]", "on_restore", ups.on_restore.as_str());
    }

    // [flare_update]
    let fu = &cfg.flare_update;
    let dfu = &def.flare_update;
    if fu.enabled != dfu.enabled {
        push_setting(
            &mut out,
            "[flare_update]",
            "enabled",
            fu.enabled.to_string(),
        );
    }
    if fu.channel != dfu.channel {
        push_setting(&mut out, "[flare_update]", "channel", fu.channel.as_str());
    }
    if let Some(ref ver) = fu.target_version {
        push_setting(&mut out, "[flare_update]", "target_version", ver);
    }
    if fu.core_repo_url != dfu.core_repo_url {
        push_setting(
            &mut out,
            "[flare_update]",
            "core_repo_url",
            crate::gateway::redact_url_credentials(&fu.core_repo_url),
        );
    }
    if fu.core_branch != dfu.core_branch {
        push_setting(&mut out, "[flare_update]", "core_branch", &fu.core_branch);
    }
    if fu.core_dir != dfu.core_dir {
        push_setting(&mut out, "[flare_update]", "core_dir", &fu.core_dir);
    }
    if fu.recipes_repo_url != dfu.recipes_repo_url {
        push_setting(
            &mut out,
            "[flare_update]",
            "recipes_repo_url",
            crate::gateway::redact_url_credentials(&fu.recipes_repo_url),
        );
    }
    if fu.recipes_branch != dfu.recipes_branch {
        push_setting(
            &mut out,
            "[flare_update]",
            "recipes_branch",
            &fu.recipes_branch,
        );
    }
    if fu.recipes_dir != dfu.recipes_dir {
        push_setting(&mut out, "[flare_update]", "recipes_dir", &fu.recipes_dir);
    }
    if fu.diffusion_recipes_repo_url != dfu.diffusion_recipes_repo_url {
        push_setting(
            &mut out,
            "[flare_update]",
            "diffusion_recipes_repo_url",
            crate::gateway::redact_url_credentials(&fu.diffusion_recipes_repo_url),
        );
    }
    if fu.diffusion_recipes_branch != dfu.diffusion_recipes_branch {
        push_setting(
            &mut out,
            "[flare_update]",
            "diffusion_recipes_branch",
            &fu.diffusion_recipes_branch,
        );
    }
    if fu.diffusion_recipes_dir != dfu.diffusion_recipes_dir {
        push_setting(
            &mut out,
            "[flare_update]",
            "diffusion_recipes_dir",
            &fu.diffusion_recipes_dir,
        );
    }

    // [[service]]
    for svc in &cfg.services {
        let node = svc.node.as_deref().unwrap_or("local");
        push_setting(
            &mut out,
            "[[service]]",
            &svc.id,
            format!(
                "kind={}, driver={}, node={node}",
                svc.kind.as_str(),
                svc.driver.as_str()
            ),
        );
    }

    // [[gateway_hook]]
    for (hook, name) in cfg
        .gateway_hooks
        .iter()
        .zip(crate::gateway::effective_hook_names(&cfg.gateway_hooks))
    {
        let mut details = vec![
            format!("kind={}", hook.kind.as_str()),
            format!("enabled={}", hook.enabled),
        ];
        if let Some(ref url) = hook.url
            && !url.trim().is_empty()
        {
            details.push(format!("url={}", crate::gateway::redact_secret_url(url)));
        }
        if hook.token.as_deref().is_some_and(|t| !t.trim().is_empty()) {
            details.push("token=configured".to_owned());
        }
        if let Some(ref env_var) = hook.token_env
            && !env_var.trim().is_empty()
        {
            details.push(format!(
                "token_env={}",
                crate::util::sanitize_env_var_display(env_var)
            ));
        }
        if !hook.headers.is_empty() {
            details.push(format!("headers={}", format_map_keys(&hook.headers)));
        }
        if !hook.header_envs.is_empty() {
            let pairs: Vec<String> = hook
                .header_envs
                .iter()
                .map(|(h, v)| format!("{h}={}", crate::util::sanitize_env_var_display(v)))
                .collect();
            details.push(format!("header_envs=[{}]", pairs.join(", ")));
        }
        push_setting(&mut out, "[[gateway_hook]]", &name, details.join(", "));
    }

    // [[tools]]
    for tool in &cfg.tools {
        let prog = tool
            .program
            .as_deref()
            .map(|p| p.display().to_string())
            .unwrap_or_else(|| "default".to_owned());
        push_setting(
            &mut out,
            "[[tools]]",
            &tool.name,
            format!("program={prog}, enabled={}", tool.enabled.unwrap_or(true)),
        );
    }

    out
}

/// Format configured settings as an indented multi-line display block grouped by section.
pub(crate) fn format_configured_settings(settings: &[ConfiguredSetting]) -> String {
    let mut lines = Vec::with_capacity(settings.len());
    for item in settings {
        if item.section == "general" {
            lines.push(format!("  {} = {}", item.key, item.display_value));
        } else {
            lines.push(format!(
                "  {} {} = {}",
                item.section, item.key, item.display_value
            ));
        }
    }
    lines.join("\n")
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    #[test]
    fn merges_changes_while_preserving_comments_backup_and_mode() {
        let dir = std::env::temp_dir().join(format!(
            "chaldea-config-doc-{}-{}",
            std::process::id(),
            crate::util::now_millis()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("uplink.toml");
        let original_text = "# top-level comment\ncluster = \"sparks\"\n\n# notify table comment\n[notify]\nntfy_url = \"http://192.0.2.10:8080/chaldea\"\non_start_failure = true\n";
        std::fs::write(&path, original_text).unwrap();
        let original: toml::Table = original_text.parse().unwrap();
        let mut updated = original.clone();
        updated.insert(
            "schema_version".into(),
            toml::Value::Integer(i64::from(crate::config::CURRENT_SCHEMA_VERSION)),
        );
        updated
            .get_mut("notify")
            .and_then(toml::Value::as_table_mut)
            .unwrap()
            .insert("on_start_failure".into(), toml::Value::Boolean(false));
        updated.insert(
            "notification_test".into(),
            toml::Value::String("value".into()),
        );
        save_with_comments(&dir, &original, &updated, true).unwrap();
        let rendered = std::fs::read_to_string(&path).unwrap();
        assert!(rendered.contains("# top-level comment"), "{rendered}");
        assert!(rendered.contains("# notify table comment"), "{rendered}");
        assert!(rendered.contains("schema_version = 1"), "{rendered}");
        assert!(rendered.contains("on_start_failure = false"), "{rendered}");
        assert!(
            rendered.contains("notification_test = \"value\""),
            "{rendered}"
        );
        assert!(
            rendered.contains("ntfy_url = \"http://192.0.2.10:8080/chaldea\""),
            "{rendered}"
        );
        let backup = dir.join("uplink.toml.bak");
        assert_eq!(std::fs::read_to_string(&backup).unwrap(), original_text);
        assert_eq!(
            std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            0o600
        );
        assert_eq!(
            std::fs::metadata(&backup).unwrap().permissions().mode() & 0o777,
            0o600
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn preserves_commented_arrays_of_tables_when_one_row_changes() {
        let dir = std::env::temp_dir().join(format!(
            "chaldea-config-doc-aot-{}-{}",
            std::process::id(),
            crate::util::now_millis()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("uplink.toml");
        let original_text = "# top-level comment\n\
            schema_version = 1\n\
            \n\
            # recipe sources\n\
            [[catalog.recipes]]\n\
            # main source comment\n\
            name = \"main\"\n\
            repo = \"local-inference-lab/hyperflare-recipes\"\n\
            branch = \"main\"\n\
            \n\
            [[catalog.recipes]]\n\
            # fork row comment\n\
            name = \"fork\"\n\
            local_path = \"/srv/recipes\"\n\
            branch = \"main\"\n";
        std::fs::write(&path, original_text).unwrap();
        let original: toml::Table = original_text.parse().unwrap();
        let mut updated = original.clone();
        let recipes = updated
            .get_mut("catalog")
            .and_then(toml::Value::as_table_mut)
            .and_then(|catalog| catalog.get_mut("recipes"))
            .and_then(toml::Value::as_array_mut)
            .unwrap();
        recipes[1]
            .as_table_mut()
            .unwrap()
            .insert("branch".into(), toml::Value::String("dev".into()));
        save_with_comments(&dir, &original, &updated, true).unwrap();
        let rendered = std::fs::read_to_string(&path).unwrap();
        assert!(rendered.contains("# top-level comment"), "{rendered}");
        assert!(rendered.contains("# recipe sources"), "{rendered}");
        assert!(rendered.contains("# main source comment"), "{rendered}");
        assert!(rendered.contains("# fork row comment"), "{rendered}");
        assert!(
            rendered.matches("[[catalog.recipes]]").count() == 2,
            "{rendered}"
        );
        assert!(!rendered.contains("recipes = ["), "{rendered}");
        let parsed = Config::parse_str(&rendered).unwrap();
        assert_eq!(parsed.config.catalog.recipes[0].branch, "main");
        assert_eq!(parsed.config.catalog.recipes[1].branch, "dev");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn copied_reused_rows_drop_nested_table_positions() {
        let text = "[[thing]]\nname = \"a\"\n[thing.sub]\nv = 1\n\n\
                    [[thing]]\nname = \"b\"\n[thing.sub]\nv = 2\n";
        let document: DocumentMut = text.parse().unwrap();
        let tables = document
            .as_table()
            .get("thing")
            .and_then(Item::as_array_of_tables)
            .unwrap();
        let first = copy_unpositioned(tables.get(0).unwrap());
        let second = copy_unpositioned(tables.get(1).unwrap());
        let mut reordered = ArrayOfTables::new();
        reordered.push(second);
        reordered.push(first);
        let mut output = DocumentMut::new();
        output
            .as_table_mut()
            .insert("thing", Item::ArrayOfTables(reordered));
        let rendered = output.to_string();
        let parsed: toml::Table = rendered.parse().unwrap_or_else(|error| {
            panic!("duplicate/misplaced nested table:\n{rendered}\n{error}")
        });
        let rows = parsed["thing"].as_array().unwrap();
        assert_eq!(rows[0]["name"].as_str(), Some("b"));
        assert_eq!(rows[0]["sub"]["v"].as_integer(), Some(2));
        assert_eq!(rows[1]["name"].as_str(), Some("a"));
        assert_eq!(rows[1]["sub"]["v"].as_integer(), Some(1));
    }

    #[test]
    fn save_with_comments_distinguishes_validation_and_io_errors() {
        let dir = std::env::temp_dir().join(format!(
            "chaldea-config-doc-err-{}-{}",
            std::process::id(),
            crate::util::now_millis()
        ));
        std::fs::create_dir_all(&dir).unwrap();

        let original = toml::Table::new();
        let mut invalid = toml::Table::new();
        invalid.insert("schema_version".into(), toml::Value::Integer(0));
        let err = save_with_comments(&dir, &original, &invalid, false).unwrap_err();
        assert!(
            matches!(err, ConfigDocError::Validation(_)),
            "expected Validation error, got {err:?}"
        );

        let not_a_dir = dir.join("file-not-dir");
        std::fs::write(&not_a_dir, "blocking file").unwrap();
        let mut valid = toml::Table::new();
        valid.insert("schema_version".into(), toml::Value::Integer(1));
        let err = save_with_comments(&not_a_dir, &original, &valid, false).unwrap_err();
        assert!(
            matches!(err, ConfigDocError::Io(_)),
            "expected Io error, got {err:?}"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn describe_configured_settings_redacts_secrets_and_reports_non_defaults() {
        let raw = r#"
schema_version = 1
listen = "0.0.0.0:7575"
public_host = "192.0.2.10"
cluster = "sparks"
orbit_key = "/home/operator/.config/flare/orbit/secret.key"

[tls]
cert = "/etc/chaldea/cert.pem"
key = "/etc/chaldea/private-key-secret.pem"

[notify]
ntfy_url = "https://ntfy.example.com/super-secret-topic-xyz"
token = "tk_super_secret_ntfy_token"
token_env = "CHALDEA_NTFY_TOKEN"
on_ups = false

[astrolabe]
output_dir = "/var/lib/chaldea/bench"
timeout_seconds = 900

[openai]
enabled = true
api_keys = ["sk-secret-alpha-1", "sk-secret-beta-2"]
api_key_env = "CHALDEA_OPENAI_API_KEY"

[openai.hotswap]
enabled = true
idle_unload_minutes = 45

[catalog]
cores_dir = "/mnt/nvme/cores"

[[catalog.recipes]]
name = "private-fork"
repo = "https://ghuser:ghp_recipe_secret_token@github.example.com/org/recipes.git?ref=dev"
branch = "dev"

[[service]]
id = "comfy-0"
kind = "comfy"
driver = "systemd"
node = "spark-0"
url = "http://192.0.2.10:7676"

[[gateway_hook]]
name = "bifrost-refresh"
enabled = true
kind = "webhook"
url = "http://user:pass@192.0.2.20:8080/secret-refresh-path?token=abc"
token = "hook_bearer_secret_99"
token_env = "BIFROST_TOKEN"
[gateway_hook.headers]
X-Api-Secret = "inline_header_secret_value"
[gateway_hook.header_envs]
Authorization = "BIFROST_AUTH_HEADER"

[[tools]]
name = "astrolabe"
program = "/opt/bin/astrolabe"
"#;
        let table: toml::Table = raw.parse().unwrap();
        let items = describe_configured_settings(&table);
        let formatted = format_configured_settings(&items);

        // Secrets must never appear anywhere in output.
        for secret in [
            "super-secret-topic-xyz",
            "tk_super_secret_ntfy_token",
            "sk-secret-alpha-1",
            "sk-secret-beta-2",
            "hook_bearer_secret_99",
            "inline_header_secret_value",
            "secret-refresh-path",
            "user:pass",
            "ghuser:ghp_recipe_secret_token",
            "ghp_recipe_secret_token",
            "private-key-secret.pem",
            "/home/operator/.config/flare/orbit/secret.key",
        ] {
            assert!(
                !formatted.contains(secret),
                "secret '{secret}' leaked in summary:\n{formatted}"
            );
        }

        // Non-defaults and safe redacted summaries must appear.
        assert!(formatted.contains("listen = 0.0.0.0:7575"), "{formatted}");
        assert!(formatted.contains("orbit_key = configured"), "{formatted}");
        assert!(
            formatted.contains("[notify] ntfy_url = https://ntfy.example.com/<redacted>"),
            "{formatted}"
        );
        assert!(
            formatted.contains("[notify] token = configured"),
            "{formatted}"
        );
        assert!(
            formatted.contains("[notify] token_env = CHALDEA_NTFY_TOKEN"),
            "{formatted}"
        );
        assert!(
            formatted.contains("[openai] api_keys = 2 key(s) configured"),
            "{formatted}"
        );
        assert!(
            formatted.contains("[astrolabe] output_dir = /var/lib/chaldea/bench"),
            "{formatted}"
        );
        assert!(
            formatted.contains("[[service]] comfy-0 = kind=comfy, driver=systemd, node=spark-0"),
            "{formatted}"
        );
        assert!(
            formatted.contains("[[gateway_hook]] bifrost-refresh =")
                && formatted.contains("url=http://192.0.2.20:8080/<redacted>")
                && formatted.contains("token=configured")
                && formatted.contains("Authorization=BIFROST_AUTH_HEADER"),
            "{formatted}"
        );
        assert!(
            formatted.contains("[[tools]] astrolabe = program=/opt/bin/astrolabe, enabled=true"),
            "{formatted}"
        );
        assert!(
            formatted.contains(
                "[catalog] recipes = [private-fork (https://<redacted>@github.example.com/org/recipes.git?<redacted>@dev)]"
            ),
            "{formatted}"
        );
    }
}
